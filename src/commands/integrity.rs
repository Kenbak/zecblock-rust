use crate::config::Config;
use clap::ValueEnum;
use sqlx::{PgPool, Postgres, Row, Transaction};

const BLOCK_WRITE_LOCK: i64 = 0x4349_5048_4552;

/// Movement rows in the range whose transaction is gone, or stored at
/// another position. Older reorg rollbacks left both behind: a removed
/// transaction kept its rows, and a transaction mined again at another
/// height kept its old row beside the new one, counting it twice.
macro_rules! orphan_activity_filter {
    () => {
        r#"
        FROM address_transactions activity
        LEFT JOIN transactions chain_tx ON chain_tx.txid=activity.txid
        WHERE activity.block_height BETWEEN $1 AND $2
          AND (chain_tx.txid IS NULL
            OR chain_tx.block_height <> activity.block_height
            OR chain_tx.tx_index <> activity.tx_index)
        "#
    };
}
const ORPHAN_ACTIVITY_COUNT: &str = concat!("SELECT COUNT(*)", orphan_activity_filter!());
const ORPHAN_ACTIVITY_ROWS: &str = concat!(
    "INSERT INTO integrity_orphan_activity \
     SELECT activity.address, activity.txid, activity.block_height, activity.tx_index, \
            chain_tx.txid IS NOT NULL",
    orphan_activity_filter!()
);

/// Movement rows this far below the indexed tip are settled: reorg rollbacks
/// never reach them, so between the summary snapshot and the block-write lock
/// only the repair itself changes them.
const SETTLED_DEPTH_BLOCKS: i64 = 1_000;

/// Each touched address's settled history ($1 = settled height), leaving out
/// the movement rows this repair removes or rebuilds. A busy address can hold
/// millions of rows, so this runs before the block-write lock.
const SETTLED_HISTORY: &str = r#"
    INSERT INTO integrity_settled_history
    SELECT touched.address,history.received,history.sent,history.tx_count,
           history.first_seen,history.last_seen
    FROM integrity_touched_addresses touched
    CROSS JOIN LATERAL (
      SELECT COALESCE(SUM(value_out),0) received,COALESCE(SUM(value_in),0) sent,
             COUNT(DISTINCT txid)::bigint tx_count,
             MIN(block_time) first_seen,MAX(block_time) last_seen
      FROM address_transactions activity
      WHERE activity.address=touched.address AND activity.block_height <= $1
        AND NOT EXISTS (
          SELECT 1 FROM integrity_affected_txids affected WHERE affected.txid=activity.txid
        )
        AND NOT EXISTS (
          SELECT 1 FROM integrity_orphan_activity orphan
          WHERE NOT orphan.transaction_exists
            AND orphan.address=activity.address AND orphan.txid=activity.txid
            AND orphan.block_height=activity.block_height
            AND orphan.tx_index=activity.tx_index
        )
    ) history
"#;

/// Summary of each touched address: its settled history plus the rows above
/// the settled height ($1) and the rows this repair rebuilt at or below it.
/// An address without a settled history is summed in full.
const EXPECTED_SUMMARIES: &str = r#"
    SELECT touched.address,
           COALESCE(settled.received,0)+recent.received+COALESCE(rebuilt.received,0)
             -(COALESCE(settled.sent,0)+recent.sent+COALESCE(rebuilt.sent,0)) balance,
           COALESCE(settled.received,0)+recent.received+COALESCE(rebuilt.received,0) received,
           COALESCE(settled.sent,0)+recent.sent+COALESCE(rebuilt.sent,0) sent,
           COALESCE(settled.tx_count,0)+recent.tx_count+COALESCE(rebuilt.tx_count,0) tx_count,
           LEAST(settled.first_seen,recent.first_seen,rebuilt.first_seen) first_seen,
           GREATEST(settled.last_seen,recent.last_seen,rebuilt.last_seen) last_seen
    FROM integrity_touched_addresses touched
    LEFT JOIN integrity_settled_history settled ON settled.address=touched.address
    LEFT JOIN (
      SELECT activity.address,SUM(value_out) received,SUM(value_in) sent,
             COUNT(DISTINCT activity.txid)::bigint tx_count,
             MIN(block_time) first_seen,MAX(block_time) last_seen
      FROM address_transactions activity
      WHERE activity.txid IN (SELECT txid FROM integrity_affected_txids)
        AND activity.block_height <= $1
      GROUP BY activity.address
    ) rebuilt ON rebuilt.address=touched.address AND settled.address IS NOT NULL
    CROSS JOIN LATERAL (
      SELECT COALESCE(SUM(value_out),0) received,COALESCE(SUM(value_in),0) sent,
             COUNT(DISTINCT txid)::bigint tx_count,
             MIN(block_time) first_seen,MAX(block_time) last_seen
      FROM address_transactions activity
      WHERE activity.address=touched.address
        AND activity.block_height > CASE WHEN settled.address IS NULL THEN -1 ELSE $1 END
    ) recent
"#;

/// Committed summaries of the given addresses ($1) that differ from their
/// full movement history, or remain without any movement.
const FULL_SUMMARY_MISMATCHES: &str = r#"
    SELECT COUNT(*) FROM unnest($1::text[]) touched(address)
    CROSS JOIN LATERAL (
      SELECT SUM(value_out)-SUM(value_in) balance,
             SUM(value_out) received,SUM(value_in) sent,
             COUNT(DISTINCT txid)::bigint tx_count,
             MIN(block_time) first_seen,MAX(block_time) last_seen
      FROM address_transactions activity
      WHERE activity.address=touched.address
    ) expected
    LEFT JOIN addresses summary ON summary.address=touched.address
    WHERE CASE WHEN expected.tx_count = 0 THEN summary.address IS NOT NULL
          ELSE summary.address IS NULL
            OR summary.balance IS DISTINCT FROM expected.balance
            OR summary.total_received IS DISTINCT FROM expected.received
            OR summary.total_sent IS DISTINCT FROM expected.sent
            OR summary.tx_count::bigint IS DISTINCT FROM expected.tx_count
            OR summary.first_seen IS DISTINCT FROM expected.first_seen
            OR summary.last_seen IS DISTINCT FROM expected.last_seen
          END
"#;

/// Summaries of addresses with movement in the range ($1..=$2) that differ
/// from their full movement history. A block applied twice through the
/// relative delta writer keeps `balance = total_received - total_sent`, so
/// only this comparison sees it: the 2026-07-16 mainnet rebuild resumed from
/// 100-block checkpoints and applied heights 13,601-13,606 and 14,301-14,367
/// twice through that writer, inflating 9,096 summaries; the 2026-08-14
/// cutover window recomputed 6,540 of them and 2,555 stayed inflated by a net
/// 756.757 ZEC. The full history of each touched address is read, so wide
/// ranges with busy addresses take longer.
const RANGE_LEDGER_MISMATCHES: &str = r#"
    SELECT COUNT(*) FROM (
      SELECT DISTINCT address FROM address_transactions
      WHERE block_height BETWEEN $1 AND $2
    ) touched
    CROSS JOIN LATERAL (
      SELECT SUM(value_out)-SUM(value_in) balance,
             SUM(value_out) received,SUM(value_in) sent,
             COUNT(DISTINCT txid)::bigint tx_count,
             MIN(block_time) first_seen,MAX(block_time) last_seen
      FROM address_transactions activity
      WHERE activity.address=touched.address
    ) expected
    LEFT JOIN addresses summary ON summary.address=touched.address
    WHERE summary.address IS NULL
       OR summary.balance IS DISTINCT FROM expected.balance
       OR summary.total_received IS DISTINCT FROM expected.received
       OR summary.total_sent IS DISTINCT FROM expected.sent
       OR summary.tx_count::bigint IS DISTINCT FROM expected.tx_count
       OR summary.first_seen IS DISTINCT FROM expected.first_seen
       OR summary.last_seen IS DISTINCT FROM expected.last_seen
"#;

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub(crate) enum IntegrityPhase {
    Audit,
    Repair,
}

#[derive(Debug, Default, Clone, Copy)]
pub(crate) struct AuditReport {
    missing_exposures: i64,
    addressed_direct_scripts: i64,
    unresolved_prevouts: i64,
    prevout_mismatches: i64,
    spent_mismatches: i64,
    negative_summaries: i64,
    algebra_mismatches: i64,
    pub(crate) orphan_activity: i64,
    pub(crate) ledger_mismatches: i64,
}

impl AuditReport {
    fn total(self) -> i64 {
        self.missing_exposures
            + self.addressed_direct_scripts
            + self.unresolved_prevouts
            + self.prevout_mismatches
            + self.spent_mismatches
            + self.negative_summaries
            + self.algebra_mismatches
            + self.orphan_activity
            + self.ledger_mismatches
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn run(
    config: &Config,
    phase: IntegrityPhase,
    from: u32,
    to: u32,
    repair_range_summaries: bool,
    dry_run: bool,
    lock_timeout_ms: u64,
    statement_timeout_ms: u64,
    locked_statement_timeout_ms: Option<u64>,
) -> Result<(), String> {
    let locked_statement_timeout_ms = locked_statement_timeout_ms.unwrap_or(statement_timeout_ms);
    if config.database_url.is_empty() {
        return Err("DATABASE_URL not configured".into());
    }
    if from > to {
        return Err("invalid height range".into());
    }

    let writer = crate::db::PostgresWriter::connect(&config.database_url)
        .await
        .map_err(|error| format!("PostgreSQL error: {error}"))?;
    let pool = writer.pool();

    match phase {
        IntegrityPhase::Audit => {
            let report = audit(pool, from, to, lock_timeout_ms, statement_timeout_ms).await?;
            print_report(from, to, report);
            if report.total() != 0 {
                return Err(format!(
                    "address integrity audit found {} mismatches",
                    report.total()
                ));
            }
            Ok(())
        }
        IntegrityPhase::Repair => {
            if dry_run {
                let report = audit(pool, from, to, lock_timeout_ms, statement_timeout_ms).await?;
                print_report(from, to, report);
                println!(
                    "dry-run: would repair direct scripts, mismatched prevouts, spent metadata, \
                     misplaced activity rows, negative summaries{}",
                    if repair_range_summaries {
                        ", and summaries touched by the selected range"
                    } else {
                        ""
                    }
                );
                return Ok(());
            }

            // An error here means nothing was committed.
            let outcome = repair(
                pool,
                from,
                to,
                repair_range_summaries,
                lock_timeout_ms,
                statement_timeout_ms,
                locked_statement_timeout_ms,
            )
            .await?;
            let committed_failure = outcome.failure();
            if committed_failure.is_none() {
                println!(
                    "repair run {} committed and verified ({} touched addresses)",
                    outcome.run_id, outcome.touched
                );
            }

            // The audit runs even when the summary check failed, so the
            // committed state of the range is always reported.
            let audit_failure =
                match audit(pool, from, to, lock_timeout_ms, statement_timeout_ms).await {
                    Ok(report) => {
                        print_report(from, to, report);
                        (report.total() != 0).then(|| {
                            format!(
                                "post-repair integrity audit found {} mismatches",
                                report.total()
                            )
                        })
                    }
                    Err(error) => Some(format!("post-repair integrity audit failed: {error}")),
                };
            let failures: Vec<String> =
                committed_failure.into_iter().chain(audit_failure).collect();
            if failures.is_empty() {
                Ok(())
            } else {
                Err(failures.join("; "))
            }
        }
    }
}

pub(crate) async fn audit(
    pool: &PgPool,
    from: u32,
    to: u32,
    lock_timeout_ms: u64,
    statement_timeout_ms: u64,
) -> Result<AuditReport, String> {
    let mut tx = pool.begin().await.map_err(|error| error.to_string())?;
    sqlx::query("SET TRANSACTION READ ONLY")
        .execute(&mut *tx)
        .await
        .map_err(|error| format!("read-only audit setup failed: {error}"))?;
    set_timeouts(&mut tx, lock_timeout_ms, statement_timeout_ms).await?;

    let script = sqlx::query(
        r#"
        SELECT
          COUNT(*) FILTER (
            WHERE NOT EXISTS (
              SELECT 1 FROM transparent_key_exposures exposure
              WHERE exposure.txid=output.txid AND exposure.vout_index=output.vout_index
            )
          ) AS missing_exposures,
          COUNT(*) FILTER (WHERE output.address IS NOT NULL) AS addressed_direct_scripts
        FROM transaction_outputs output
        WHERE output.script_type IN ('pubkey','multisig')
        "#,
    )
    .fetch_one(&mut *tx)
    .await
    .map_err(|error| format!("script audit failed: {error}"))?;

    let prevouts = sqlx::query(
        r#"
        SELECT
          COUNT(*) FILTER (WHERE previous.txid IS NULL OR input.value IS NULL)
            AS unresolved_prevouts,
          COUNT(*) FILTER (
            WHERE previous.txid IS NOT NULL
              AND (input.value IS DISTINCT FROM previous.value
                OR input.address IS DISTINCT FROM previous.address)
          ) AS prevout_mismatches,
          COUNT(*) FILTER (
            WHERE previous.txid IS NOT NULL
              AND (previous.spent IS DISTINCT FROM TRUE
                OR previous.spent_txid IS DISTINCT FROM input.txid
                OR previous.spent_at IS DISTINCT FROM
                   (to_timestamp(spender.block_time) AT TIME ZONE 'UTC'))
          ) AS spent_mismatches
        FROM transactions spender
        JOIN transaction_inputs input ON input.txid=spender.txid
        LEFT JOIN transaction_outputs previous
          ON previous.txid=input.prev_txid AND previous.vout_index=input.prev_vout
        WHERE spender.block_height BETWEEN $1 AND $2
        "#,
    )
    .bind(from as i64)
    .bind(to as i64)
    .fetch_one(&mut *tx)
    .await
    .map_err(|error| format!("prevout audit failed: {error}"))?;

    let orphan_activity: i64 = sqlx::query_scalar(ORPHAN_ACTIVITY_COUNT)
        .bind(from as i32)
        .bind(to as i32)
        .fetch_one(&mut *tx)
        .await
        .map_err(|error| format!("activity position audit failed: {error}"))?;

    let summaries = sqlx::query(
        r#"
        SELECT
          COUNT(*) FILTER (WHERE balance < 0) AS negative_summaries,
          COUNT(*) FILTER (
            WHERE balance IS DISTINCT FROM total_received-total_sent
          ) AS algebra_mismatches
        FROM addresses
        "#,
    )
    .fetch_one(&mut *tx)
    .await
    .map_err(|error| format!("summary audit failed: {error}"))?;

    let ledger_mismatches: i64 = sqlx::query_scalar(RANGE_LEDGER_MISMATCHES)
        .bind(from as i32)
        .bind(to as i32)
        .fetch_one(&mut *tx)
        .await
        .map_err(|error| format!("summary ledger audit failed: {error}"))?;

    let report = AuditReport {
        missing_exposures: script.get("missing_exposures"),
        addressed_direct_scripts: script.get("addressed_direct_scripts"),
        unresolved_prevouts: prevouts.get("unresolved_prevouts"),
        prevout_mismatches: prevouts.get("prevout_mismatches"),
        spent_mismatches: prevouts.get("spent_mismatches"),
        negative_summaries: summaries.get("negative_summaries"),
        algebra_mismatches: summaries.get("algebra_mismatches"),
        orphan_activity,
        ledger_mismatches,
    };
    tx.commit().await.map_err(|error| error.to_string())?;
    Ok(report)
}

fn print_report(from: u32, to: u32, report: AuditReport) {
    println!(
        "integrity range={from}..={to} missing_exposures={} addressed_direct_scripts={} \
         unresolved_prevouts={} prevout_mismatches={} spent_mismatches={} \
         negative_summaries={} algebra_mismatches={} orphan_activity={} \
         ledger_mismatches={}",
        report.missing_exposures,
        report.addressed_direct_scripts,
        report.unresolved_prevouts,
        report.prevout_mismatches,
        report.spent_mismatches,
        report.negative_summaries,
        report.algebra_mismatches,
        report.orphan_activity,
        report.ledger_mismatches,
    );
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn repair(
    pool: &PgPool,
    from: u32,
    to: u32,
    repair_range_summaries: bool,
    lock_timeout_ms: u64,
    statement_timeout_ms: u64,
    locked_statement_timeout_ms: u64,
) -> Result<RepairOutcome, String> {
    let mut tx = pool.begin().await.map_err(|error| error.to_string())?;
    set_timeouts(&mut tx, lock_timeout_ms, statement_timeout_ms).await?;

    // Everything up to the block-write lock touches only historical rows the
    // live writer never rewrites (scans, spent metadata, prevout values), so
    // the live writer is not held up by them.
    let missing_exposures: i64 = sqlx::query_scalar(
        r#"
        SELECT COUNT(*) FROM transaction_outputs output
        WHERE output.script_type IN ('pubkey','multisig')
          AND NOT EXISTS (
            SELECT 1 FROM transparent_key_exposures exposure
            WHERE exposure.txid=output.txid AND exposure.vout_index=output.vout_index
          )
        "#,
    )
    .fetch_one(&mut *tx)
    .await
    .map_err(|error| format!("exposure preflight failed: {error}"))?;
    if missing_exposures != 0 {
        return Err(format!(
            "{missing_exposures} direct-script outputs require backfill-scripts first"
        ));
    }
    // Direct-script ownership is rebuilt table-wide, so only when some row
    // still attributes a direct script to an address.
    let direct_scripts_dirty: bool = sqlx::query_scalar(
        r#"
        SELECT EXISTS (
          SELECT 1 FROM transaction_outputs
          WHERE script_type IN ('pubkey','multisig') AND address IS NOT NULL
        ) OR EXISTS (
          SELECT 1 FROM transaction_inputs input
          JOIN transaction_outputs previous
            ON previous.txid=input.prev_txid AND previous.vout_index=input.prev_vout
          WHERE previous.script_type IN ('pubkey','multisig') AND input.address IS NOT NULL
        )
        "#,
    )
    .fetch_one(&mut *tx)
    .await
    .map_err(|error| format!("direct-script preflight failed: {error}"))?;

    sqlx::query(
        r#"CREATE TEMP TABLE integrity_affected_txids(
          txid text PRIMARY KEY
        ) ON COMMIT DROP"#,
    )
    .execute(&mut *tx)
    .await
    .map_err(|error| format!("affected transaction table failed: {error}"))?;
    sqlx::query(
        r#"CREATE TEMP TABLE integrity_value_mismatch_txids(
          txid text PRIMARY KEY
        ) ON COMMIT DROP"#,
    )
    .execute(&mut *tx)
    .await
    .map_err(|error| format!("value mismatch table failed: {error}"))?;
    sqlx::query(
        r#"CREATE TEMP TABLE integrity_touched_addresses(
          address text PRIMARY KEY
        ) ON COMMIT DROP"#,
    )
    .execute(&mut *tx)
    .await
    .map_err(|error| format!("touched address table failed: {error}"))?;

    // Direct scripts need canonical addressless ownership on both receive and
    // spend sides. Exact-value mismatches are limited to the requested range.
    sqlx::query(
        r#"
        INSERT INTO integrity_value_mismatch_txids
        SELECT DISTINCT input.txid
        FROM transaction_inputs input
        JOIN transactions spender ON spender.txid=input.txid
        JOIN transaction_outputs previous
          ON previous.txid=input.prev_txid AND previous.vout_index=input.prev_vout
        WHERE spender.block_height BETWEEN $1 AND $2
          AND (input.value IS DISTINCT FROM previous.value
            OR input.address IS DISTINCT FROM previous.address)
        "#,
    )
    .bind(from as i64)
    .bind(to as i64)
    .execute(&mut *tx)
    .await
    .map_err(|error| format!("value mismatch scan failed: {error}"))?;

    sqlx::query(
        r#"
        INSERT INTO integrity_affected_txids
        SELECT txid FROM transaction_outputs
        WHERE $1 AND script_type IN ('pubkey','multisig')
        UNION
        SELECT input.txid
        FROM transaction_inputs input
        JOIN transaction_outputs previous
          ON previous.txid=input.prev_txid AND previous.vout_index=input.prev_vout
        WHERE $1 AND previous.script_type IN ('pubkey','multisig')
        UNION
        SELECT txid FROM integrity_value_mismatch_txids
        ON CONFLICT DO NOTHING
        "#,
    )
    .bind(direct_scripts_dirty)
    .execute(&mut *tx)
    .await
    .map_err(|error| format!("affected transaction scan failed: {error}"))?;

    // Misplaced movement rows: drop rows of transactions that are gone, and
    // rebuild the rows of transactions stored at another position with the
    // other affected transactions below. Their owners' summaries are
    // recomputed either way.
    sqlx::query(
        r#"CREATE TEMP TABLE integrity_orphan_activity(
          address text NOT NULL,
          txid text NOT NULL,
          block_height integer NOT NULL,
          tx_index integer NOT NULL,
          transaction_exists boolean NOT NULL
        ) ON COMMIT DROP"#,
    )
    .execute(&mut *tx)
    .await
    .map_err(|error| format!("misplaced activity table failed: {error}"))?;
    sqlx::query(ORPHAN_ACTIVITY_ROWS)
        .bind(from as i32)
        .bind(to as i32)
        .execute(&mut *tx)
        .await
        .map_err(|error| format!("misplaced activity scan failed: {error}"))?;
    sqlx::query(
        r#"
        INSERT INTO integrity_touched_addresses
        SELECT DISTINCT address FROM integrity_orphan_activity
        ON CONFLICT DO NOTHING
        "#,
    )
    .execute(&mut *tx)
    .await
    .map_err(|error| format!("misplaced activity owners failed: {error}"))?;
    sqlx::query(
        r#"
        INSERT INTO integrity_affected_txids
        SELECT DISTINCT txid FROM integrity_orphan_activity WHERE transaction_exists
        ON CONFLICT DO NOTHING
        "#,
    )
    .execute(&mut *tx)
    .await
    .map_err(|error| format!("misplaced activity transactions failed: {error}"))?;

    sqlx::query(
        r#"
        INSERT INTO integrity_touched_addresses
        SELECT address FROM address_transactions
        WHERE txid IN (SELECT txid FROM integrity_affected_txids)
        UNION
        SELECT address FROM transaction_outputs
        WHERE $1 AND script_type IN ('pubkey','multisig') AND address IS NOT NULL
        UNION
        SELECT address FROM addresses WHERE balance < 0
        ON CONFLICT DO NOTHING
        "#,
    )
    .bind(direct_scripts_dirty)
    .execute(&mut *tx)
    .await
    .map_err(|error| format!("affected address scan failed: {error}"))?;

    if repair_range_summaries {
        sqlx::query(
            r#"
            INSERT INTO integrity_touched_addresses
            SELECT DISTINCT address FROM address_transactions
            WHERE block_height BETWEEN $1 AND $2
            ON CONFLICT DO NOTHING
            "#,
        )
        .bind(from as i32)
        .bind(to as i32)
        .execute(&mut *tx)
        .await
        .map_err(|error| format!("summary range scan failed: {error}"))?;
    }

    // Spent metadata of historical outputs needs no block-write lock: a new
    // block cannot spend an output that is already spent, so the live writer
    // never updates these rows. Only rows that are wrong are rewritten.
    sqlx::query(
        r#"
        UPDATE transaction_outputs previous
        SET spent=TRUE,spent_txid=input.txid,
            spent_at=to_timestamp(spender.block_time) AT TIME ZONE 'UTC'
        FROM transaction_inputs input
        JOIN transactions spender ON spender.txid=input.txid
        WHERE spender.block_height BETWEEN $1 AND $2
          AND previous.txid=input.prev_txid AND previous.vout_index=input.prev_vout
          AND (previous.spent IS DISTINCT FROM TRUE
            OR previous.spent_txid IS DISTINCT FROM input.txid
            OR previous.spent_at IS DISTINCT FROM
               (to_timestamp(spender.block_time) AT TIME ZONE 'UTC'))
        "#,
    )
    .bind(from as i64)
    .bind(to as i64)
    .execute(&mut *tx)
    .await
    .map_err(|error| format!("spent metadata correction failed: {error}"))?;

    sqlx::query(
        "UPDATE transaction_outputs SET address=NULL \
         WHERE $1 AND script_type IN ('pubkey','multisig') AND address IS NOT NULL",
    )
    .bind(direct_scripts_dirty)
    .execute(&mut *tx)
    .await
    .map_err(|error| format!("direct-script correction failed: {error}"))?;

    // Historical inputs and transaction totals need no block-write lock
    // either: the live writer never rewrites a stored transaction. Only
    // inputs whose value or owner differs from their prevout are rewritten.
    sqlx::query(
        r#"
        UPDATE transaction_inputs input
        SET value=previous.value, address=previous.address
        FROM transaction_outputs previous
        WHERE input.txid IN (SELECT txid FROM integrity_affected_txids)
          AND previous.txid=input.prev_txid AND previous.vout_index=input.prev_vout
          AND (input.value IS DISTINCT FROM previous.value
            OR input.address IS DISTINCT FROM previous.address)
        "#,
    )
    .execute(&mut *tx)
    .await
    .map_err(|error| format!("prevout correction failed: {error}"))?;

    sqlx::query(
        r#"
        UPDATE transactions chain_tx
        SET total_input=totals.total_input,
            -- value_balance excludes Sprout; an unknown Sprout balance or a
            -- negative result leaves the fee unknown (NULL), never zero.
            fee=CASE WHEN totals.total_input + chain_tx.value_balance
                          + chain_tx.value_balance_sprout - chain_tx.total_output >= 0
                     THEN totals.total_input + chain_tx.value_balance
                          + chain_tx.value_balance_sprout - chain_tx.total_output
                END
        FROM (
          SELECT input.txid,SUM(input.value) total_input
          FROM transaction_inputs input
          WHERE input.txid IN (SELECT txid FROM integrity_value_mismatch_txids)
          GROUP BY input.txid
        ) totals
        WHERE chain_tx.txid=totals.txid AND chain_tx.is_coinbase=FALSE
        "#,
    )
    .execute(&mut *tx)
    .await
    .map_err(|error| format!("transaction total correction failed: {error}"))?;

    // Owners of the rows rebuilt below, from the corrected inputs and outputs,
    // so their settled history is summed before the lock too.
    sqlx::query(
        r#"
        INSERT INTO integrity_touched_addresses
        SELECT input.address FROM transaction_inputs input
        WHERE input.txid IN (SELECT txid FROM integrity_affected_txids)
          AND input.address IS NOT NULL
        UNION
        SELECT output.address FROM transaction_outputs output
        WHERE output.txid IN (SELECT txid FROM integrity_affected_txids)
          AND output.address IS NOT NULL
        ON CONFLICT DO NOTHING
        "#,
    )
    .execute(&mut *tx)
    .await
    .map_err(|error| format!("rebuilt owner scan failed: {error}"))?;

    for table in [
        "integrity_affected_txids",
        "integrity_touched_addresses",
        "integrity_value_mismatch_txids",
        "integrity_orphan_activity",
    ] {
        sqlx::query(&format!("ANALYZE {table}"))
            .execute(&mut *tx)
            .await
            .map_err(|error| format!("analyze {table} failed: {error}"))?;
    }

    let settled_height: i32 = sqlx::query_scalar(
        "SELECT GREATEST(COALESCE(MAX(height),0)::bigint - $1, -1)::integer FROM blocks",
    )
    .bind(SETTLED_DEPTH_BLOCKS)
    .fetch_one(&mut *tx)
    .await
    .map_err(|error| format!("settled height query failed: {error}"))?;
    sqlx::query(
        r#"CREATE TEMP TABLE integrity_settled_history(
          address text PRIMARY KEY,
          received numeric NOT NULL,
          sent numeric NOT NULL,
          tx_count bigint NOT NULL,
          first_seen bigint,
          last_seen bigint
        ) ON COMMIT DROP"#,
    )
    .execute(&mut *tx)
    .await
    .map_err(|error| format!("settled history table failed: {error}"))?;
    sqlx::query(SETTLED_HISTORY)
        .bind(settled_height)
        .execute(&mut *tx)
        .await
        .map_err(|error| format!("settled history scan failed: {error}"))?;
    sqlx::query("ANALYZE integrity_settled_history")
        .execute(&mut *tx)
        .await
        .map_err(|error| format!("analyze integrity_settled_history failed: {error}"))?;

    // Movement rows and summaries are shared with the live writer, so they
    // change under the lock. Statements under it get their own bound so a
    // repair cannot hold the live writer for long.
    sqlx::query("SELECT pg_advisory_xact_lock($1)")
        .bind(BLOCK_WRITE_LOCK)
        .execute(&mut *tx)
        .await
        .map_err(|error| format!("indexer lock failed: {error}"))?;
    set_timeouts(&mut tx, lock_timeout_ms, locked_statement_timeout_ms).await?;
    sqlx::query(
        r#"
        DELETE FROM address_transactions activity
        USING integrity_orphan_activity orphan
        WHERE NOT orphan.transaction_exists
          AND activity.address=orphan.address AND activity.txid=orphan.txid
          AND activity.block_height=orphan.block_height
          AND activity.tx_index=orphan.tx_index
        "#,
    )
    .execute(&mut *tx)
    .await
    .map_err(|error| format!("orphan activity removal failed: {error}"))?;

    sqlx::query(
        "DELETE FROM address_transactions \
         WHERE txid IN (SELECT txid FROM integrity_affected_txids)",
    )
    .execute(&mut *tx)
    .await
    .map_err(|error| format!("activity reset failed: {error}"))?;

    sqlx::query(
        r#"
        INSERT INTO address_transactions
          (address,txid,block_height,tx_index,block_time,is_input,is_output,value_in,value_out)
        SELECT address,txid,block_height,tx_index,block_time,
               SUM(value_in)>0,SUM(value_out)>0,SUM(value_in),SUM(value_out)
        FROM (
          SELECT input.address,input.txid,chain_tx.block_height,chain_tx.tx_index,
                 chain_tx.block_time,input.value value_in,0::bigint value_out
          FROM transaction_inputs input
          JOIN transactions chain_tx ON chain_tx.txid=input.txid
          WHERE input.txid IN (SELECT txid FROM integrity_affected_txids)
            AND input.address IS NOT NULL
          UNION ALL
          SELECT output.address,output.txid,chain_tx.block_height,chain_tx.tx_index,
                 chain_tx.block_time,0::bigint,output.value
          FROM transaction_outputs output
          JOIN transactions chain_tx ON chain_tx.txid=output.txid
          WHERE output.txid IN (SELECT txid FROM integrity_affected_txids)
            AND output.address IS NOT NULL
        ) movement
        GROUP BY address,txid,block_height,tx_index,block_time
        "#,
    )
    .execute(&mut *tx)
    .await
    .map_err(|error| format!("activity rebuild failed: {error}"))?;

    sqlx::query(
        r#"
        INSERT INTO integrity_touched_addresses
        SELECT DISTINCT address FROM address_transactions
        WHERE txid IN (SELECT txid FROM integrity_affected_txids)
        ON CONFLICT DO NOTHING
        "#,
    )
    .execute(&mut *tx)
    .await
    .map_err(|error| format!("rebuilt address scan failed: {error}"))?;

    let address_type = crate::db::postgres::address_type_sql("address");
    // Under the lock, only rows above the settled height and the rebuilt rows
    // are read; a full history read of a busy address (1.4 million rows on
    // testnet) held the live writer for seconds.
    sqlx::query(&format!(
        r#"
        INSERT INTO addresses
          (address,balance,total_received,total_sent,tx_count,first_seen,last_seen,address_type,updated_at)
        SELECT address,balance,received,sent,tx_count,first_seen,last_seen,{address_type},NOW()
        FROM ({EXPECTED_SUMMARIES}) expected
        WHERE tx_count > 0
        ON CONFLICT(address) DO UPDATE SET
          balance=EXCLUDED.balance,total_received=EXCLUDED.total_received,
          total_sent=EXCLUDED.total_sent,tx_count=EXCLUDED.tx_count,
          first_seen=EXCLUDED.first_seen,last_seen=EXCLUDED.last_seen,updated_at=NOW()
        "#
    ))
    .bind(settled_height)
    .execute(&mut *tx)
    .await
    .map_err(|error| format!("summary recompute failed: {error}"))?;

    sqlx::query(
        r#"
        DELETE FROM addresses summary
        USING integrity_touched_addresses touched
        WHERE summary.address=touched.address
          AND NOT EXISTS (
            SELECT 1 FROM address_transactions activity
            WHERE activity.address=summary.address
          )
        "#,
    )
    .execute(&mut *tx)
    .await
    .map_err(|error| format!("removed summary cleanup failed: {error}"))?;

    let activity_mismatches: i64 = sqlx::query_scalar(
        r#"
        WITH expected AS (
          SELECT address,txid,SUM(value_in) value_in,SUM(value_out) value_out
          FROM (
            SELECT input.address,input.txid,input.value value_in,0::bigint value_out
            FROM transaction_inputs input
            WHERE input.txid IN (SELECT txid FROM integrity_affected_txids)
              AND input.address IS NOT NULL
            UNION ALL
            SELECT output.address,output.txid,0::bigint,output.value
            FROM transaction_outputs output
            WHERE output.txid IN (SELECT txid FROM integrity_affected_txids)
              AND output.address IS NOT NULL
          ) movement GROUP BY address,txid
        ), actual AS (
          SELECT address,txid,value_in,value_out FROM address_transactions
          WHERE txid IN (SELECT txid FROM integrity_affected_txids)
        )
        SELECT
          (SELECT COUNT(*) FROM (SELECT * FROM expected EXCEPT SELECT * FROM actual) missing)
          + (SELECT COUNT(*) FROM (SELECT * FROM actual EXCEPT SELECT * FROM expected) extra)
        "#,
    )
    .fetch_one(&mut *tx)
    .await
    .map_err(|error| format!("activity verification failed: {error}"))?;

    if activity_mismatches != 0 {
        return Err(format!(
            "targeted repair verification failed: activity={activity_mismatches}"
        ));
    }

    let touched: Vec<String> =
        sqlx::query_scalar("SELECT address FROM integrity_touched_addresses ORDER BY address")
            .fetch_all(&mut *tx)
            .await
            .map_err(|error| format!("touched address list failed: {error}"))?;
    // Written in the repair transaction, so the record exists exactly when the
    // writes do; it stays 'committed_unverified' until the full check settles.
    let run_id: i64 = sqlx::query_scalar(
        r#"
        INSERT INTO integrity_repair_runs
          (from_height,to_height,range_summaries,touched_addresses)
        VALUES ($1,$2,$3,$4)
        RETURNING id
        "#,
    )
    .bind(i64::from(from))
    .bind(i64::from(to))
    .bind(repair_range_summaries)
    .bind(i32::try_from(touched.len()).map_err(|_| "too many touched addresses".to_string())?)
    .fetch_one(&mut *tx)
    .await
    .map_err(|error| format!("repair run record failed (is migration 053 applied?): {error}"))?;
    tx.commit().await.map_err(|error| error.to_string())?;

    // From here on the writes are committed: every failure is reported as
    // "committed, not verified", never as a repair that did not happen.
    let check =
        full_summary_mismatches(pool, &touched, lock_timeout_ms, statement_timeout_ms).await;
    let record_error = record_check(pool, run_id, &check).await.err();
    Ok(RepairOutcome {
        run_id,
        touched: touched.len(),
        check,
        record_error,
    })
}

/// Full histories are compared after the lock is released, in one snapshot:
/// the live writer commits movement rows and summaries together, so any
/// committed state is consistent.
pub(crate) async fn full_summary_mismatches(
    pool: &PgPool,
    touched: &[String],
    lock_timeout_ms: u64,
    statement_timeout_ms: u64,
) -> Result<i64, String> {
    let mut check = pool.begin().await.map_err(|error| error.to_string())?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        .execute(&mut *check)
        .await
        .map_err(|error| format!("verification snapshot failed: {error}"))?;
    set_timeouts(&mut check, lock_timeout_ms, statement_timeout_ms).await?;
    let mismatches: i64 = sqlx::query_scalar(FULL_SUMMARY_MISMATCHES)
        .bind(touched)
        .fetch_one(&mut *check)
        .await
        .map_err(|error| format!("summary verification failed: {error}"))?;
    check.rollback().await.map_err(|error| error.to_string())?;
    Ok(mismatches)
}

/// Settles the run record. A check that errored leaves the status at
/// 'committed_unverified' and keeps the reason.
pub(crate) async fn record_check(
    pool: &PgPool,
    run_id: i64,
    check: &Result<i64, String>,
) -> Result<(), String> {
    let query = match check {
        Ok(mismatches) => sqlx::query(
            r#"
            UPDATE integrity_repair_runs
            SET status=CASE WHEN $2=0 THEN 'verified' ELSE 'summary_mismatch' END,
                summary_mismatches=$2,verification_error=NULL,checked_at=NOW()
            WHERE id=$1
            "#,
        )
        .bind(run_id)
        .bind(*mismatches),
        Err(error) => sqlx::query(
            r#"
            UPDATE integrity_repair_runs
            SET verification_error=$2,checked_at=NOW()
            WHERE id=$1 AND status='committed_unverified'
            "#,
        )
        .bind(run_id)
        .bind(error.as_str()),
    };
    query
        .execute(pool)
        .await
        .map_err(|error| format!("run status update failed: {error}"))?;
    Ok(())
}

/// Result of a repair whose writes are committed.
#[derive(Debug)]
pub(crate) struct RepairOutcome {
    pub(crate) run_id: i64,
    pub(crate) touched: usize,
    /// Touched summaries differing from full history, or why that is unknown.
    pub(crate) check: Result<i64, String>,
    /// Set when the run record could not be moved off 'committed_unverified'.
    pub(crate) record_error: Option<String>,
}

impl RepairOutcome {
    /// Why the committed repair is not a verified success, if it is not.
    pub(crate) fn failure(&self) -> Option<String> {
        let id = self.run_id;
        let mut message = match &self.check {
            Ok(0) => None,
            Ok(mismatches) => Some(format!(
                "repair run {id} committed, not verified: {mismatches} of {} touched address \
                 summaries differ from full history",
                self.touched
            )),
            Err(error) => Some(format!("repair run {id} committed, not verified: {error}")),
        };
        if let Some(error) = &self.record_error {
            let note = format!("run {id} status left at committed_unverified: {error}");
            message = Some(match message {
                Some(message) => format!("{message}; {note}"),
                None => format!("repair run {id} committed and verified, but {note}"),
            });
        }
        message
    }
}

async fn set_timeouts(
    tx: &mut Transaction<'_, Postgres>,
    lock_timeout_ms: u64,
    statement_timeout_ms: u64,
) -> Result<(), String> {
    sqlx::query(
        "SELECT set_config('lock_timeout',$1,true),set_config('statement_timeout',$2,true)",
    )
    .bind(format!("{lock_timeout_ms}ms"))
    .bind(format!("{statement_timeout_ms}ms"))
    .execute(&mut **tx)
    .await
    .map_err(|error| format!("timeout setup failed: {error}"))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{AuditReport, IntegrityPhase, RepairOutcome};

    fn outcome(check: Result<i64, String>, record_error: Option<&str>) -> RepairOutcome {
        RepairOutcome {
            run_id: 7,
            touched: 3,
            check,
            record_error: record_error.map(str::to_string),
        }
    }

    #[test]
    fn only_a_clean_recorded_check_is_success() {
        assert_eq!(outcome(Ok(0), None).failure(), None);
        assert_eq!(
            outcome(Ok(2), None).failure().unwrap(),
            "repair run 7 committed, not verified: 2 of 3 touched address summaries \
             differ from full history"
        );
        assert_eq!(
            outcome(Err("summary verification failed: timeout".into()), None)
                .failure()
                .unwrap(),
            "repair run 7 committed, not verified: summary verification failed: timeout"
        );
    }

    #[test]
    fn an_unrecorded_check_is_reported_as_unverified_status() {
        assert_eq!(
            outcome(Ok(0), Some("closed")).failure().unwrap(),
            "repair run 7 committed and verified, but run 7 status left at \
             committed_unverified: closed"
        );
        assert!(outcome(Err("snapshot".into()), Some("closed"))
            .failure()
            .unwrap()
            .starts_with("repair run 7 committed, not verified: snapshot; run 7 status"));
    }

    #[test]
    fn any_mismatch_fails_the_audit() {
        assert_eq!(AuditReport::default().total(), 0);
        assert_eq!(
            AuditReport {
                prevout_mismatches: 1,
                ..AuditReport::default()
            }
            .total(),
            1
        );
    }

    #[test]
    fn only_targeted_phases_are_exposed() {
        assert_ne!(IntegrityPhase::Audit, IntegrityPhase::Repair);
    }
}
