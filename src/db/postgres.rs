//! PostgreSQL writer for indexed data
//!
//! Writes processed blockchain data to PostgreSQL for querying.
//! Uses UPSERT (INSERT ON CONFLICT) to allow parallel backfill and live indexing.

use crate::models::{ShieldedFlow, Transaction};
use sqlx::{postgres::PgPoolOptions, PgPool, Postgres, QueryBuilder};
use std::collections::HashMap;
use std::time::Instant;

/// Transparent coinbase recipients that are never a miner identity: ZIP-214
/// funding streams and the one-time NU6.1 lockbox disbursement, on mainnet and
/// testnet. The node reports the funding-stream addresses in
/// `getblocksubsidy` (mainnet Major Grants moved from `t3cFfPt1…` to
/// `t1MkHnkx…` at height 3,612,390); the disbursement addresses are the
/// recipients of mainnet 3,146,400 and testnet 3,536,500.
pub(crate) const NON_MINER_COINBASE_RECIPIENTS: &[&str] = &[
    "t3cFfPt1Bcvgez9ZbMBFWeZsskxTkPzGCow", // mainnet FPF/ZCG, Major Grants
    "t1MkHnkxVjNpNbCrSs3AJ8J7ZSp6NTYiUcG", // mainnet Major Grants from 3,612,390
    "t3ev37Q2uL1sfTsiJQJiWJoFzQpDhmnUwYo", // mainnet NU6.1 lockbox disbursement
    "t2HifwjUj9uyxr9bknR8LFuQbc98c3vkXtu", // testnet FPF/ZCG, Major Grants
    "t2RnBRiqrN1nW4ecZs1Fj3WWjNdnSs4kiX8", // testnet NU6.1 lockbox disbursement
];

/// Miner payout address of a coinbase transaction, or `None` when unknown.
///
/// The miner chooses every coinbase output, so the output order and the
/// coinbase text prove nothing. The miner is the largest transparent output
/// that is not a known funding-stream or lockbox recipient (ties go to the
/// lower output index), and only when that output carries at least half of
/// the value the coinbase distributes outside those recipients: transparent
/// outputs plus value sent into shielded pools, and never less than the
/// block's total fees when they are known. A miner can therefore credit a
/// block to someone else's address only by paying them the majority of the
/// reward (or forfeiting it). Shielded payouts, split payouts and
/// unaddressed scripts stay unknown rather than being credited to a small
/// output.
pub(crate) fn coinbase_miner_address(
    coinbase: &Transaction,
    total_fees: Option<i64>,
) -> Option<String> {
    if !coinbase.vin.first().is_some_and(|input| input.is_coinbase) {
        return None;
    }
    let is_miner_output = |out: &&crate::models::TransparentOutput| {
        !out.address
            .as_deref()
            .is_some_and(|address| NON_MINER_COINBASE_RECIPIENTS.contains(&address))
    };
    let mut transparent: i128 = 0;
    let mut best: Option<&crate::models::TransparentOutput> = None;
    for out in coinbase.vout.iter().filter(is_miner_output) {
        transparent += i128::from(out.value.max(0));
        if out.value > 0 && best.is_none_or(|b| out.value > b.value) {
            best = Some(out);
        }
    }
    let shielded_out = coinbase
        .shielded_value_balance()
        .map_or(0, |balance| -i128::from(balance.min(0)));
    let distributed = (transparent + shielded_out).max(i128::from(total_fees.unwrap_or(0).max(0)));
    let best = best?;
    if i128::from(best.value) * 2 < distributed {
        return None;
    }
    best.address.clone()
}

/// Block writes at or above this duration log their phase breakdown at info
/// level (2 s, under a tenth of the 25-second block interval).
const SLOW_BLOCK_WRITE_US: u64 = 2_000_000;

/// Blocks below an address's newest surviving row that `last_seen` is read
/// from first. Header times are not ordered by height, so the result is used
/// only when no older block can be later (see [`MAX_TIME_ABOVE_MEDIAN_SECS`]).
const LAST_SEEN_WINDOW_BLOCKS: i32 = 5_000;

/// Consensus: a header is later than the median of the 11 before it, by at
/// most this much. The median never decreases, so no block at or below a
/// height can be this much later than the block at that height.
const MAX_TIME_ABOVE_MEDIAN_SECS: i64 = 90 * 60;

/// Testnet enforces the upper bound from this height, mainnet from the start.
const MEDIAN_TIME_RULE_HEIGHT: i32 = 653_606;

/// Upper bound on address-summary advisory locks one transaction takes.
/// It must stay a power of two (the bucket is a bit mask) and well below
/// PostgreSQL's shared lock table, which is about
/// `max_locks_per_transaction × (max_connections + max_prepared_transactions)`
/// entries (6,400 on testnet and 12,800 on mainnet at the default of 64),
/// with room for several concurrent writers and ordinary relation locks.
pub(crate) const ADDRESS_LOCK_BUCKETS: u32 = 1024;
const _: () = assert!(ADDRESS_LOCK_BUCKETS.is_power_of_two());

/// Stable bucket for one address: the first four bytes of SHA-256(address),
/// masked to `ADDRESS_LOCK_BUCKETS`. It is independent of the PostgreSQL and
/// Rust versions, so every writer binary maps an address to the same bucket.
/// The `addresses.address_type` for a transparent-protocol address. NU8
/// post-quantum (Bonsai) addresses (`tu1`, `tutest1`, `turegtest1`) are
/// stored as `post_quantum`; every other address the indexer writes is a
/// legacy transparent one. Keep in step with [`ADDRESS_TYPE_SQL_CASE`].
pub fn address_type_for(address: &str) -> &'static str {
    if address.starts_with("tu1")
        || address.starts_with("tutest1")
        || address.starts_with("turegtest1")
    {
        "post_quantum"
    } else {
        "transparent"
    }
}

/// SQL form of [`address_type_for`], with `{col}` replaced by the address column.
pub const ADDRESS_TYPE_SQL_CASE: &str = "CASE WHEN {col} LIKE 'tu1%' OR {col} LIKE 'tutest1%' OR {col} LIKE 'turegtest1%' THEN 'post_quantum' ELSE 'transparent' END";

pub fn address_type_sql(col: &str) -> String {
    ADDRESS_TYPE_SQL_CASE.replace("{col}", col)
}

pub(crate) fn address_lock_bucket(address: &str) -> i32 {
    use sha2::{Digest, Sha256};
    let digest = Sha256::digest(address.as_bytes());
    let prefix = u32::from_be_bytes([digest[0], digest[1], digest[2], digest[3]]);
    // Masked to < ADDRESS_LOCK_BUCKETS (1024), so it always fits in i32.
    (prefix & (ADDRESS_LOCK_BUCKETS - 1)) as i32
}

/// Distinct lock buckets for `addresses`, sorted ascending. The result has at
/// most `ADDRESS_LOCK_BUCKETS` entries for any input, so the lock count never
/// grows with block size.
pub(crate) fn address_lock_buckets(addresses: &[&str]) -> Vec<i32> {
    let mut seen = [false; ADDRESS_LOCK_BUCKETS as usize];
    for address in addresses {
        // address_lock_bucket returns 0..ADDRESS_LOCK_BUCKETS.
        seen[address_lock_bucket(address) as usize] = true;
    }
    seen.iter()
        .enumerate()
        .filter_map(|(bucket, used)| used.then_some(bucket as i32))
        .collect()
}

/// Sum of non-coinbase fees for one block. `Ok(None)` when any non-coinbase
/// fee is unknown: a partial sum would be published as a false total.
pub fn block_total_fees(transactions: &[Transaction]) -> Result<Option<i64>, &'static str> {
    let mut total = 0i64;
    for tx in transactions.iter().filter(|tx| !tx.is_coinbase()) {
        let Some(fee) = tx.fee else {
            return Ok(None);
        };
        total = total.checked_add(fee).ok_or("block fee total overflow")?;
    }
    Ok(Some(total))
}

#[derive(Debug, Clone, Default)]
pub struct BlockWriteMetrics {
    pub metadata_us: u64,
    pub transaction_data_us: u64,
    pub pubkey_exposures_us: u64,
    pub spent_marking_us: u64,
    pub flows_us: u64,
    pub address_summaries_us: u64,
    pub commit_us: u64,
    pub total_us: u64,
    pub replay: bool,
}

/// What `evict_stale_block` removed.
#[derive(Debug, Clone, Copy, Default)]
pub struct StaleBlockEviction {
    /// Transactions stored at the evicted height.
    pub removed_transactions: u64,
    /// Replacement-block transactions that were stored at another height.
    pub moved_transactions: u64,
    pub touched_addresses: i64,
}

#[derive(Debug, Clone)]
pub struct BlockWriteResult {
    pub transaction_count: u64,
    pub flow_count: u64,
    pub metrics: BlockWriteMetrics,
}

/// Serialized size of a mainnet/testnet block header: 140 fixed bytes plus a
/// 3-byte length prefix and the 1344-byte Equihash (200, 9) solution.
const BLOCK_HEADER_BYTES: i32 = 1487;

/// Bytes used by the CompactSize transaction count that sits between the
/// header and the transactions.
fn compact_size_len(count: usize) -> i32 {
    match count {
        0..=252 => 1,
        253..=0xffff => 3,
        0x1_0000..=0xffff_ffff => 5,
        _ => 9,
    }
}

/// Exact serialized block size: header, transaction-count prefix, then every
/// transaction. `None` on overflow.
pub(crate) fn serialized_block_size(
    transaction_bytes: i32,
    transaction_count: usize,
) -> Option<i32> {
    BLOCK_HEADER_BYTES
        .checked_add(compact_size_len(transaction_count))?
        .checked_add(transaction_bytes)
}

/// Roots stored for one canonical block, read for repair.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredBlockRoots {
    pub height: u32,
    pub hash: String,
    pub final_sapling_root: Option<String>,
    pub final_orchard_root: Option<String>,
    pub final_ironwood_root: Option<String>,
}

/// `(height, hash, sapling, orchard, ironwood)` as selected from `blocks`.
type BlockRootsRow = (i64, String, Option<String>, Option<String>, Option<String>);

/// Result of one block-size repair window.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct BlockSizeRepair {
    /// Rows whose stored size differed from the exact size.
    pub incorrect: u64,
    /// Blocks skipped because their transaction rows are incomplete.
    pub incomplete: u64,
}

/// Outcome of writing a block at the live tip.
#[derive(Debug)]
pub enum LiveBlockWrite {
    Written(BlockWriteResult),
    /// The stored block below is not this block's parent, so the node changed
    /// branch between the two fetches. Nothing was written.
    ParentMismatch {
        stored_parent: String,
    },
    /// Another block is already stored at this height, above the indexed
    /// position. Nothing was written: overwriting it would leave its
    /// transactions behind, so it has to be rolled back first.
    HeightConflict {
        stored_hash: String,
    },
}

/// PostgreSQL connection and writer
#[derive(Clone)]
pub struct PostgresWriter {
    pool: PgPool,
}

impl PostgresWriter {
    pub(crate) const BLOCK_WRITE_LOCK: i64 = 0x4349_5048_4552;
    // Namespace for the bounded address-bucket advisory locks taken in
    // lock_addresses_for_write. Serializes concurrent writers (e.g. parallel
    // backfill workers at different heights) whose addresses share a bucket.
    // See lock_addresses_for_write for the full rationale.
    const ADDRESS_LOCK_NAMESPACE: i32 = 0x4144_4452; // 'ADDR'
    /// Connect to PostgreSQL
    pub async fn connect(database_url: &str) -> Result<Self, sqlx::Error> {
        let pool = PgPoolOptions::new()
            .max_connections(10)
            .connect(database_url)
            .await?;

        tracing::info!("Connected to PostgreSQL");

        Ok(Self { pool })
    }

    /// Access the underlying connection pool
    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    pub async fn get_prev_outputs(
        &self,
        references: &[(String, u32)],
    ) -> Result<HashMap<(String, u32), (i64, Option<String>)>, sqlx::Error> {
        if references.is_empty() {
            return Ok(HashMap::new());
        }
        let txids: Vec<&str> = references.iter().map(|(txid, _)| txid.as_str()).collect();
        let vouts: Vec<i32> = references.iter().map(|(_, vout)| *vout as i32).collect();
        let rows: Vec<(String, i32, Option<i64>, Option<String>)> = sqlx::query_as(
            r#"SELECT requested.txid,requested.vout,output.value,output.address
               FROM UNNEST($1::text[],$2::int[]) requested(txid,vout)
               JOIN transaction_outputs output
                 ON output.txid=requested.txid AND output.vout_index=requested.vout"#,
        )
        .bind(&txids)
        .bind(&vouts)
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter()
            .map(|(txid, vout, value, address)| {
                let value = value.ok_or_else(|| {
                    sqlx::Error::Protocol(format!("null prevout value for {txid}:{vout}"))
                })?;
                Ok(((txid, vout as u32), (value, address)))
            })
            .collect()
    }

    /// Update indexer state (checkpoint)
    pub async fn update_checkpoint(&self, key: &str, value: &str) -> Result<(), sqlx::Error> {
        sqlx::query(
            r#"
            INSERT INTO indexer_state (key, value, updated_at)
            VALUES ($1, $2, NOW())
            ON CONFLICT (key) DO UPDATE SET
                value = EXCLUDED.value,
                updated_at = NOW()
            "#,
        )
        .bind(key)
        .bind(value)
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    /// Publish polling liveness and the beginning of outstanding work atomically.
    /// Repeated polls preserve the first pending-work time. Only a confirmed
    /// successful idle/reorg check clears it (`Some(false)`); `None` preserves it.
    pub async fn update_live_tip(
        &self,
        rpc_tip: u32,
        has_pending_work: Option<bool>,
    ) -> Result<(), sqlx::Error> {
        let now = crate::util::unix_timestamp_secs().to_string();
        sqlx::query(
            r#"
            WITH heartbeat AS (
                INSERT INTO indexer_state (key, value, updated_at)
                SELECT key, value, NOW()
                FROM UNNEST($1::text[], $2::text[]) AS heartbeat(key, value)
                ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = NOW()
            ), pending AS (
                INSERT INTO indexer_state (key, value, updated_at)
                SELECT 'pending_work_since', $3, NOW() WHERE $4 IS TRUE
                ON CONFLICT (key) DO NOTHING
            )
            DELETE FROM indexer_state WHERE key = 'pending_work_since' AND $4 IS FALSE
            "#,
        )
        .bind(["last_seen_rpc_tip", "last_tip_check_at"])
        .bind([rpc_tip.to_string(), now.clone()])
        .bind(now)
        .bind(has_pending_work)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Read related status values from one PostgreSQL statement snapshot.
    pub async fn get_states(&self, keys: &[&str]) -> Result<HashMap<String, String>, sqlx::Error> {
        let rows: Vec<(String, String)> =
            sqlx::query_as("SELECT key, value FROM indexer_state WHERE key = ANY($1)")
                .bind(keys)
                .fetch_all(&self.pool)
                .await?;
        Ok(rows.into_iter().collect())
    }

    /// Get indexer state value
    pub async fn get_state(&self, key: &str) -> Result<Option<String>, sqlx::Error> {
        let result: Option<(String,)> =
            sqlx::query_as("SELECT value FROM indexer_state WHERE key = $1")
                .bind(key)
                .fetch_optional(&self.pool)
                .await?;

        Ok(result.map(|(v,)| v))
    }

    /// Delete an indexer state value when it no longer applies.
    pub async fn delete_state(&self, key: &str) -> Result<(), sqlx::Error> {
        sqlx::query("DELETE FROM indexer_state WHERE key = $1")
            .bind(key)
            .execute(&self.pool)
            .await?;

        Ok(())
    }

    /// Get checkpoint (convenience method)
    pub async fn get_checkpoint(&self) -> Result<Option<u32>, sqlx::Error> {
        match self.get_state("last_indexed_height").await? {
            Some(v) => Ok(v.parse().ok()),
            None => Ok(None),
        }
    }

    /// Highest stored block of the unbroken chain that starts at `height` and
    /// extends the stored block below it. `None` when a block is missing or
    /// unlinked, or the chain is longer than `max_blocks`. Used to roll back
    /// blocks above the indexed position.
    pub async fn stored_chain_end(
        &self,
        height: u32,
        max_blocks: u32,
    ) -> Result<Option<u32>, sqlx::Error> {
        let Some(parent_height) = height.checked_sub(1) else {
            return Ok(None);
        };
        let blocks: Vec<(i64, String, Option<String>)> = sqlx::query_as(
            "SELECT height, hash, previous_block_hash FROM blocks WHERE height >= $1 ORDER BY height LIMIT $2",
        )
        .bind(i64::from(parent_height))
        .bind(i64::from(max_blocks) + 2)
        .fetch_all(&self.pool)
        .await?;
        let has_parent = blocks
            .first()
            .is_some_and(|block| block.0 == i64::from(parent_height));
        let linked = blocks.windows(2).all(|pair| {
            pair[1].0 == pair[0].0 + 1 && pair[1].2.as_deref() == Some(pair[0].1.as_str())
        });
        let above = blocks.len().saturating_sub(1);
        if !has_parent || !linked || above == 0 || above > max_blocks as usize {
            return Ok(None);
        }
        Ok(blocks.last().and_then(|block| u32::try_from(block.0).ok()))
    }

    /// Persist the final heartbeat and privacy-safe ingest metrics of a
    /// committed live block. Its height was stored with the block.
    #[allow(clippy::too_many_arguments)]
    pub async fn update_live_progress(
        &self,
        height: u32,
        rpc_tip: u32,
        source: &str,
        elapsed_ms: u64,
        source_ms: u64,
        processing_ms: u64,
        transaction_count: u32,
        flow_count: u32,
        backlog_blocks: u32,
        queue_depth: usize,
    ) -> Result<(), sqlx::Error> {
        let now = crate::util::unix_timestamp_secs().to_string();
        let metrics = serde_json::json!({
            "height": height,
            "rpc_tip": rpc_tip,
            "source": source,
            "elapsed_ms": elapsed_ms,
            "source_ms": source_ms,
            "processing_ms": processing_ms,
            "transaction_count": transaction_count,
            "flow_count": flow_count,
            "backlog_blocks": backlog_blocks,
            "queue_depth": queue_depth,
        })
        .to_string();
        let keys = ["last_success_at", "last_live_metrics"];
        let values = [now, metrics];

        sqlx::query(
            r#"
            INSERT INTO indexer_state (key, value, updated_at)
            SELECT key, value, NOW()
            FROM UNNEST($1::text[], $2::text[]) AS progress(key, value)
            ON CONFLICT (key) DO UPDATE SET
                value = EXCLUDED.value,
                updated_at = NOW()
            "#,
        )
        .bind(keys)
        .bind(values)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Get checkpoint by specific key
    pub async fn get_checkpoint_key(&self, key: &str) -> Result<Option<u32>, sqlx::Error> {
        match self.get_state(key).await? {
            Some(v) => Ok(v.parse().ok()),
            None => Ok(None),
        }
    }

    /// Batch insert with full block header info and optional flows in one DB transaction.
    pub async fn batch_insert_with_header_and_flows(
        &self,
        height: u32,
        hash: &str,
        timestamp: u64,
        transactions: &[Transaction],
        flows: &[ShieldedFlow],
        header: &crate::db::ParsedBlockHeader,
    ) -> Result<(u64, u64), sqlx::Error> {
        let result = self
            .batch_insert_with_header_and_flows_measured(
                height,
                hash,
                timestamp,
                transactions,
                flows,
                header,
            )
            .await?;
        Ok((result.transaction_count, result.flow_count))
    }

    pub async fn batch_insert_with_header_and_flows_measured(
        &self,
        height: u32,
        hash: &str,
        timestamp: u64,
        transactions: &[Transaction],
        flows: &[ShieldedFlow],
        header: &crate::db::ParsedBlockHeader,
    ) -> Result<BlockWriteResult, sqlx::Error> {
        match self
            .write_block(height, hash, timestamp, transactions, flows, header, false)
            .await?
        {
            LiveBlockWrite::Written(result) => Ok(result),
            LiveBlockWrite::ParentMismatch { .. } | LiveBlockWrite::HeightConflict { .. } => Err(
                sqlx::Error::Protocol("live check reported for an unchecked write".to_string()),
            ),
        }
    }

    /// Write a block that must extend the stored block below it. Reorg
    /// detection compares only the indexed tip, so without this check a branch
    /// switch during catch-up would leave a stale block under a canonical one.
    /// A missing block below is allowed: that is where indexing started.
    ///
    /// The indexed position and heartbeat move in the same transaction, so a
    /// crash can never leave a block above the position.
    pub async fn insert_live_block(
        &self,
        height: u32,
        hash: &str,
        timestamp: u64,
        transactions: &[Transaction],
        flows: &[ShieldedFlow],
        header: &crate::db::ParsedBlockHeader,
    ) -> Result<LiveBlockWrite, sqlx::Error> {
        self.write_block(height, hash, timestamp, transactions, flows, header, true)
            .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn write_block(
        &self,
        height: u32,
        hash: &str,
        timestamp: u64,
        transactions: &[Transaction],
        flows: &[ShieldedFlow],
        header: &crate::db::ParsedBlockHeader,
        live: bool,
    ) -> Result<LiveBlockWrite, sqlx::Error> {
        let total_start = Instant::now();
        let mut metrics = BlockWriteMetrics::default();
        for tx in transactions {
            if !tx.is_coinbase() && tx.vin.iter().any(|input| input.value.is_none()) {
                return Err(sqlx::Error::Protocol(format!(
                    "transaction {} contains an unresolved transparent input",
                    tx.txid
                )));
            }
            tx.shielded_value_balance().ok_or_else(|| {
                sqlx::Error::Protocol(format!("shielded value balance overflow for {}", tx.txid))
            })?;
        }
        let mut db_tx = self.pool.begin().await?;
        // Block writers cooperate through a shared lock; integrity cutover and
        // reorg rollback take the exclusive form without serializing backfills.
        sqlx::query("SELECT pg_advisory_xact_lock_shared($1)")
            .bind(Self::BLOCK_WRITE_LOCK)
            .execute(&mut *db_tx)
            .await?;
        // Rollback takes the exclusive form of the lock above, so the block
        // below cannot change between this check and the commit.
        if live {
            if let Some(parent_height) = height.checked_sub(1) {
                let stored_parent: Option<String> =
                    sqlx::query_scalar("SELECT hash FROM blocks WHERE height = $1")
                        .bind(parent_height as i64)
                        .fetch_optional(&mut *db_tx)
                        .await?;
                if let Some(stored_parent) =
                    stored_parent.filter(|stored| *stored != header.previous_block_hash)
                {
                    db_tx.rollback().await?;
                    return Ok(LiveBlockWrite::ParentMismatch { stored_parent });
                }
            }
        }
        // Serialize only duplicate writers for the same height. Distinct
        // backfill heights remain parallel, while replay detection is atomic.
        sqlx::query("SELECT pg_advisory_xact_lock($1, $2)")
            .bind(0x424c_4f43_i32)
            .bind(height as i32)
            .execute(&mut *db_tx)
            .await?;
        let stored_hash: Option<String> =
            sqlx::query_scalar("SELECT hash FROM blocks WHERE height=$1")
                .bind(height as i64)
                .fetch_optional(&mut *db_tx)
                .await?;
        let is_replay = stored_hash.is_some();
        if live {
            if let Some(stored_hash) = stored_hash.filter(|stored| stored != hash) {
                db_tx.rollback().await?;
                return Ok(LiveBlockWrite::HeightConflict { stored_hash });
            }
        }
        let mut count = 0u64;

        // Calculate block-level aggregates. One unknown non-coinbase fee makes
        // the block total unknown (NULL), never a silent undercount.
        let total_fees = block_total_fees(transactions)
            .map_err(|error| sqlx::Error::Protocol(error.to_string()))?;

        // Block size = header + CompactSize transaction count + transactions.
        let tx_sizes = transactions
            .iter()
            .try_fold(0i32, |total, tx| {
                total.checked_add(i32::try_from(tx.size).ok()?)
            })
            .ok_or_else(|| sqlx::Error::Protocol("block size overflow".to_string()))?;
        let block_size = serialized_block_size(tx_sizes, transactions.len())
            .ok_or_else(|| sqlx::Error::Protocol("block size overflow".to_string()))?;

        // Miner address: see coinbase_miner_address. Output order and
        // coinbase text are miner-chosen and never decide attribution.
        let miner_address: Option<String> = transactions
            .first()
            .and_then(|coinbase| coinbase_miner_address(coinbase, total_fees));

        // Coinbase hex = script_sig of the coinbase input (miner's embedded data)
        let coinbase_hex: Option<String> = transactions.first().and_then(|coinbase| {
            coinbase.vin.first().and_then(|input| {
                if input.is_coinbase {
                    input.script_sig.clone()
                } else {
                    None
                }
            })
        });

        // Insert block with all header fields
        sqlx::query(
            r#"
            INSERT INTO blocks (
                height, hash, timestamp, transaction_count, total_fees,
                version, merkle_root, final_sapling_root, final_orchard_root,
                bits, nonce, solution,
                difficulty, previous_block_hash, size, miner_address, coinbase_hex,
                final_ironwood_root
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18)
            ON CONFLICT (height) DO UPDATE SET
                hash = EXCLUDED.hash,
                transaction_count = EXCLUDED.transaction_count,
                total_fees = EXCLUDED.total_fees,
                version = EXCLUDED.version,
                merkle_root = EXCLUDED.merkle_root,
                -- Roots come only from the node. A replay of the same block
                -- that has no root to offer (RocksDB backfill, or the Ironwood
                -- root that is filled after commit) must not erase a known one.
                final_sapling_root = CASE WHEN blocks.hash = EXCLUDED.hash
                    THEN COALESCE(EXCLUDED.final_sapling_root, blocks.final_sapling_root)
                    ELSE EXCLUDED.final_sapling_root END,
                final_orchard_root = CASE WHEN blocks.hash = EXCLUDED.hash
                    THEN COALESCE(EXCLUDED.final_orchard_root, blocks.final_orchard_root)
                    ELSE EXCLUDED.final_orchard_root END,
                bits = EXCLUDED.bits,
                nonce = EXCLUDED.nonce,
                solution = EXCLUDED.solution,
                difficulty = EXCLUDED.difficulty,
                previous_block_hash = EXCLUDED.previous_block_hash,
                size = EXCLUDED.size,
                miner_address = EXCLUDED.miner_address,
                coinbase_hex = EXCLUDED.coinbase_hex,
                final_ironwood_root = CASE WHEN blocks.hash = EXCLUDED.hash
                    THEN COALESCE(EXCLUDED.final_ironwood_root, blocks.final_ironwood_root)
                    ELSE EXCLUDED.final_ironwood_root END
            "#,
        )
        .bind(height as i64)
        .bind(hash)
        .bind(timestamp as i64)
        .bind(transactions.len() as i32)
        .bind(total_fees)
        .bind(header.version)
        .bind(&header.merkle_root)
        .bind(&header.final_sapling_root)
        .bind(&header.final_orchard_root)
        .bind(&header.bits)
        .bind(&header.nonce)
        .bind(&header.solution)
        .bind(header.difficulty)
        .bind(&header.previous_block_hash)
        .bind(block_size)
        .bind(&miner_address)
        .bind(&coinbase_hex)
        .bind(&header.final_ironwood_root)
        .execute(&mut *db_tx)
        .await?;
        metrics.metadata_us = total_start.elapsed().as_micros() as u64;
        metrics.replay = is_replay;

        let transaction_data_start = Instant::now();
        let old_activity_addresses = if is_replay {
            self.reset_address_activity(&mut db_tx, transactions)
                .await?
        } else {
            Vec::new()
        };
        let use_rowwise_writes = std::env::var_os("CIPHERSCAN_ROWWISE_WRITES").is_some();
        if !use_rowwise_writes {
            // Collapse the transaction, input, output, and address-activity writes
            // into chunked multi-row UPSERTs. The previous row-wise path incurred
            // thousands of local client/server round trips for transparent blocks.
            self.bulk_insert_transaction_data(&mut db_tx, transactions, timestamp)
                .await?;
            count = transactions.len() as u64;
        }

        // Keep an emergency rollback path while the bulk implementation is being
        // introduced. Setting CIPHERSCAN_ROWWISE_WRITES restores the old behavior.
        if use_rowwise_writes {
            count = 0;
            for (tx_idx, tx) in transactions.iter().enumerate() {
                // Insert transaction
                let has_sapling = tx.sapling_spends > 0 || tx.sapling_outputs > 0;
                let has_orchard = tx.orchard_actions > 0;
                let has_ironwood = tx.ironwood_actions > 0;
                let is_coinbase = tx.vin.first().map(|v| v.is_coinbase).unwrap_or(false);

                let has_sprout = tx.joinsplit_count > 0;
                let has_shielded_data = has_sapling || has_orchard || has_ironwood || has_sprout;

                sqlx::query(
                    r#"
                INSERT INTO transactions (
                    txid, block_height, block_hash, version, locktime,
                    size, fee, total_input, total_output,
                    orchard_actions,
                    value_balance_sapling, value_balance_orchard,
                    is_coinbase, has_sapling, has_orchard,
                    vin_count, vout_count, block_time, tx_index,
                    ironwood_actions, value_balance_ironwood, has_ironwood, value_balance,
                    expiry_height, sapling_spend_count, sapling_output_count,
                    sprout_joinsplit_count, has_sprout,
                    orchard_anchor, ironwood_anchor, has_shielded_data,
                    value_balance_sprout, has_bonsai, zip233_amount
                ) VALUES (
                    $1, $2, $3, $4, $5, $6, $7, $8, $9,
                    $10, $11, $12, $13, $14, $15, $16, $17, $18, $19,
                    $20, $21, $22, $23,
                    $24, $25, $26, $27, $28,
                    $29, $30, $31, $32, $33, $34
                )
                ON CONFLICT (txid) DO UPDATE SET
                    block_height = EXCLUDED.block_height,
                    block_hash = EXCLUDED.block_hash,
                    fee = EXCLUDED.fee,
                    total_input = EXCLUDED.total_input,
                    total_output = EXCLUDED.total_output,
                    is_coinbase = EXCLUDED.is_coinbase,
                    tx_index = EXCLUDED.tx_index,
                    ironwood_actions = EXCLUDED.ironwood_actions,
                    value_balance_ironwood = EXCLUDED.value_balance_ironwood,
                    has_ironwood = EXCLUDED.has_ironwood,
                    value_balance = EXCLUDED.value_balance,
                    locktime = EXCLUDED.locktime,
                    expiry_height = EXCLUDED.expiry_height,
                    sapling_spend_count = EXCLUDED.sapling_spend_count,
                    sapling_output_count = EXCLUDED.sapling_output_count,
                    sprout_joinsplit_count = EXCLUDED.sprout_joinsplit_count,
                    has_sprout = EXCLUDED.has_sprout,
                    orchard_anchor = EXCLUDED.orchard_anchor,
                    ironwood_anchor = EXCLUDED.ironwood_anchor,
                    has_shielded_data = EXCLUDED.has_shielded_data,
                    value_balance_sprout = EXCLUDED.value_balance_sprout,
                    has_bonsai = EXCLUDED.has_bonsai,
                    zip233_amount = EXCLUDED.zip233_amount
                "#,
                )
                .bind(&tx.txid) // $1
                .bind(tx.block_height as i64) // $2
                .bind(&tx.block_hash) // $3
                .bind(tx.version) // $4
                .bind(tx.lock_time as i64) // $5
                .bind(tx.size as i32) // $6
                .bind(tx.fee) // $7 (NULL when unknown, never 0)
                .bind(tx.transparent_value_in) // $8
                .bind(tx.transparent_value_out) // $9
                .bind(tx.orchard_actions as i32) // $10
                .bind(tx.sapling_value_balance) // $11
                .bind(tx.orchard_value_balance) // $12
                .bind(is_coinbase) // $13
                .bind(has_sapling) // $14
                .bind(has_orchard) // $15
                .bind(tx.vin_count as i32) // $16
                .bind(tx.vout_count as i32) // $17
                .bind(timestamp as i64) // $18
                .bind(tx_idx as i32) // $19
                .bind(tx.ironwood_actions as i32) // $20
                .bind(tx.ironwood_value_balance) // $21
                .bind(has_ironwood) // $22
                .bind(
                    tx.sapling_value_balance + tx.orchard_value_balance + tx.ironwood_value_balance,
                ) // $23
                .bind(tx.expiry_height.map(|h| h as i32)) // $24
                .bind(tx.sapling_spends as i32) // $25
                .bind(tx.sapling_outputs as i32) // $26
                .bind(tx.joinsplit_count as i32) // $27
                .bind(has_sprout) // $28
                .bind(&tx.orchard_anchor) // $29
                .bind(&tx.ironwood_anchor) // $30
                .bind(has_shielded_data) // $31
                .bind(tx.sprout_value_balance) // $32
                .bind(tx.has_bonsai()) // $33
                .bind(tx.zip233_amount) // $34 (NULL before v7)
                .execute(&mut *db_tx)
                .await?;

                // Insert outputs
                for output in &tx.vout {
                    sqlx::query(
                        r#"
                    INSERT INTO transaction_outputs (txid, vout_index, value, address, script_type, script_pubkey)
                    VALUES ($1, $2, $3, $4, $5, $6)
                    ON CONFLICT (txid, vout_index) DO UPDATE SET
                        value = EXCLUDED.value,
                        address = EXCLUDED.address,
                        script_type = EXCLUDED.script_type,
                        script_pubkey = EXCLUDED.script_pubkey
                    "#,
                    )
                    .bind(&tx.txid)
                    .bind(output.n as i32)
                    .bind(output.value)
                    .bind(&output.address)
                    .bind(&output.script_type)
                    .bind(&output.script_pub_key)
                    .execute(&mut *db_tx)
                    .await?;
                }

                // Insert inputs (skip coinbase)
                for (i, input) in tx.vin.iter().enumerate() {
                    if input.is_coinbase {
                        continue;
                    }

                    sqlx::query(
                    r#"
                    INSERT INTO transaction_inputs (txid, vout_index, prev_txid, prev_vout, address, value)
                    VALUES ($1, $2, $3, $4, $5, $6)
                    ON CONFLICT (txid, vout_index) DO UPDATE SET
                        prev_txid = EXCLUDED.prev_txid,
                        prev_vout = EXCLUDED.prev_vout,
                        address = EXCLUDED.address,
                        value = EXCLUDED.value
                    "#
                )
                .bind(&tx.txid)
                .bind(i as i32)
                .bind(&input.txid)
                .bind(input.vout as i32)
                .bind(&input.address)
                .bind(input.value)
                .execute(&mut *db_tx)
                .await?;
                }

                // Insert into address_transactions (denormalized lookup table)
                {
                    use std::collections::HashMap;
                    let mut addr_map: HashMap<&str, (i64, i64)> = HashMap::new();

                    for output in &tx.vout {
                        if let Some(ref addr) = output.address {
                            let entry = addr_map.entry(addr.as_str()).or_insert((0, 0));
                            entry.1 = entry.1.checked_add(output.value).ok_or_else(|| {
                                sqlx::Error::Protocol(format!(
                                    "address output total overflow for {}",
                                    tx.txid
                                ))
                            })?;
                        }
                    }
                    for input in &tx.vin {
                        if input.is_coinbase {
                            continue;
                        }
                        if let Some(ref addr) = input.address {
                            let entry = addr_map.entry(addr.as_str()).or_insert((0, 0));
                            entry.0 =
                                entry
                                    .0
                                    .checked_add(input.value.unwrap_or(0))
                                    .ok_or_else(|| {
                                        sqlx::Error::Protocol(format!(
                                            "address input total overflow for {}",
                                            tx.txid
                                        ))
                                    })?;
                        }
                    }

                    for (addr, (val_in, val_out)) in &addr_map {
                        sqlx::query(
                        r#"
                        INSERT INTO address_transactions (address, txid, block_height, tx_index, block_time, is_input, is_output, value_in, value_out)
                        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
                        ON CONFLICT (address, block_height, tx_index, txid)
                        DO UPDATE SET is_input = EXCLUDED.is_input OR address_transactions.is_input,
                                      is_output = EXCLUDED.is_output OR address_transactions.is_output,
                                      value_in = EXCLUDED.value_in,
                                      value_out = EXCLUDED.value_out
                        "#
                    )
                    .bind(addr)
                    .bind(&tx.txid)
                    .bind(tx.block_height as i32)
                    .bind(tx_idx as i32)
                    .bind(timestamp as i64)
                    .bind(*val_in > 0)
                    .bind(*val_out > 0)
                    .bind(*val_in)
                    .bind(*val_out)
                    .execute(&mut *db_tx)
                    .await?;
                    }
                }

                count += 1;
            }
        }
        metrics.transaction_data_us = transaction_data_start.elapsed().as_micros() as u64;

        let pubkey_start = Instant::now();
        self.insert_pubkey_exposures(&mut db_tx, transactions)
            .await?;
        metrics.pubkey_exposures_us = pubkey_start.elapsed().as_micros() as u64;

        let spent_start = Instant::now();
        self.mark_spent_outputs(&mut db_tx, transactions).await?;
        metrics.spent_marking_us = spent_start.elapsed().as_micros() as u64;

        let flows_start = Instant::now();
        let flow_count = self.insert_flows_tx(&mut db_tx, flows, timestamp).await?;
        metrics.flows_us = flows_start.elapsed().as_micros() as u64;

        let addresses_start = Instant::now();
        if is_replay {
            // Replay or corrective reprocessing: derive exact summaries from
            // the idempotent activity ledger, including removed owners. Full
            // recompute is O(that address's total history), so this path is
            // intentionally reserved for the rare replay/backfill-overlap
            // case rather than every new block (see 2026-08-15 incident:
            // routing all new blocks through recompute made ordinary blocks
            // that touch a high-volume address take 10-20s each).
            self.update_addresses_for_block(&mut db_tx, transactions, &old_activity_addresses)
                .await?;
        } else {
            // New block: apply its delta once. This is a plain relative
            // `UPDATE ... SET balance = addresses.balance + delta`, which
            // Postgres row-locking already makes safe against other
            // concurrent deltas on the same address (the second UPDATE
            // blocks on the row lock and sees the first's committed value —
            // no lost update). The per-address advisory lock taken inside
            // apply_address_deltas_for_new_block exists only to serialize
            // against a concurrent REPLAY on the same address, whose
            // absolute-recompute write is not safe to interleave with.
            self.apply_address_deltas_for_new_block(&mut db_tx, transactions, timestamp)
                .await?;
        }
        metrics.address_summaries_us = addresses_start.elapsed().as_micros() as u64;

        if live {
            sqlx::query(
                r#"INSERT INTO indexer_state (key, value, updated_at)
                   VALUES ('last_indexed_height', $1, NOW()), ('last_success_at', $2, NOW())
                   ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = NOW()"#,
            )
            .bind(height.to_string())
            .bind(crate::util::unix_timestamp_secs().to_string())
            .execute(&mut *db_tx)
            .await?;
        }
        let commit_start = Instant::now();
        db_tx.commit().await?;
        metrics.commit_us = commit_start.elapsed().as_micros() as u64;
        metrics.total_us = total_start.elapsed().as_micros() as u64;

        // Slow blocks log their phase breakdown at info level so production
        // shows where the time went without enabling debug logging. With
        // 25-second block spacing, a write that approaches the interval is
        // an early warning that the indexer could fall behind.
        macro_rules! log_block_write {
            ($level:ident, $message:literal) => {
                tracing::$level!(
                    height,
                    transactions = count,
                    flows = flow_count,
                    replay = metrics.replay,
                    metadata_us = metrics.metadata_us,
                    transaction_data_us = metrics.transaction_data_us,
                    pubkey_exposures_us = metrics.pubkey_exposures_us,
                    spent_marking_us = metrics.spent_marking_us,
                    flows_us = metrics.flows_us,
                    address_summaries_us = metrics.address_summaries_us,
                    commit_us = metrics.commit_us,
                    total_us = metrics.total_us,
                    $message
                )
            };
        }
        if metrics.total_us >= SLOW_BLOCK_WRITE_US {
            log_block_write!(info, "slow indexed block write");
        } else {
            log_block_write!(debug, "committed indexed block");
        }

        Ok(LiveBlockWrite::Written(BlockWriteResult {
            transaction_count: count,
            flow_count,
            metrics,
        }))
    }

    async fn reset_address_activity(
        &self,
        db_tx: &mut sqlx::Transaction<'_, Postgres>,
        transactions: &[Transaction],
    ) -> Result<Vec<String>, sqlx::Error> {
        let txids: Vec<&str> = transactions.iter().map(|tx| tx.txid.as_str()).collect();
        if txids.is_empty() {
            return Ok(Vec::new());
        }
        let old_addresses = sqlx::query_scalar::<_, String>(
            "SELECT DISTINCT address FROM address_transactions WHERE txid = ANY($1)",
        )
        .bind(&txids)
        .fetch_all(&mut **db_tx)
        .await?;
        sqlx::query("DELETE FROM address_transactions WHERE txid = ANY($1)")
            .bind(&txids)
            .execute(&mut **db_tx)
            .await?;
        Ok(old_addresses)
    }

    async fn mark_spent_outputs(
        &self,
        db_tx: &mut sqlx::Transaction<'_, Postgres>,
        transactions: &[Transaction],
    ) -> Result<(), sqlx::Error> {
        let txids: Vec<&str> = transactions.iter().map(|tx| tx.txid.as_str()).collect();
        if txids.is_empty() {
            return Ok(());
        }
        sqlx::query(
            r#"
            UPDATE transaction_outputs output
            SET spent = TRUE, spent_txid = input.txid,
                spent_at = to_timestamp(spender.block_time) AT TIME ZONE 'UTC'
            FROM transaction_inputs input
            JOIN transactions spender ON spender.txid = input.txid
            WHERE input.txid = ANY($1)
              AND output.txid = input.prev_txid
              AND output.vout_index = input.prev_vout
            "#,
        )
        .bind(&txids)
        .execute(&mut **db_tx)
        .await?;
        Ok(())
    }

    async fn insert_pubkey_exposures(
        &self,
        db_tx: &mut sqlx::Transaction<'_, Postgres>,
        transactions: &[Transaction],
    ) -> Result<(), sqlx::Error> {
        let rows: Vec<_> = transactions
            .iter()
            .flat_map(|transaction| {
                transaction.vout.iter().flat_map(move |output| {
                    output.pubkey_exposures.iter().map(move |exposure| {
                        (
                            transaction.txid.as_str(),
                            output.n,
                            output.script_type.as_str(),
                            exposure,
                        )
                    })
                })
            })
            .collect();

        const EXPOSURE_CHUNK_SIZE: usize = 8_000;
        for chunk in rows.chunks(EXPOSURE_CHUNK_SIZE) {
            let mut query = QueryBuilder::<Postgres>::new(
                "INSERT INTO transparent_key_exposures \
                 (txid, vout_index, key_index, pubkey_hex, script_type, derived_address) ",
            );
            query.push_values(
                chunk,
                |mut row, (txid, output_index, script_type, exposure)| {
                    row.push_bind(*txid)
                        .push_bind(*output_index as i32)
                        .push_bind(exposure.pubkey_index as i32)
                        .push_bind(&exposure.pubkey_hex)
                        .push_bind(*script_type)
                        .push_bind(&exposure.derived_p2pkh);
                },
            );
            query.push(
                " ON CONFLICT (txid, vout_index, key_index) DO UPDATE SET \
                  pubkey_hex = EXCLUDED.pubkey_hex, \
                  script_type = EXCLUDED.script_type, \
                  derived_address = EXCLUDED.derived_address",
            );
            query.build().execute(&mut **db_tx).await?;
        }
        Ok(())
    }

    async fn bulk_insert_transaction_data(
        &self,
        db_tx: &mut sqlx::Transaction<'_, Postgres>,
        transactions: &[Transaction],
        timestamp: u64,
    ) -> Result<(), sqlx::Error> {
        // 33 binds per row; PostgreSQL allows at most 65,535 per statement.
        const TX_CHUNK_SIZE: usize = 1_900;
        for (chunk_index, chunk) in transactions.chunks(TX_CHUNK_SIZE).enumerate() {
            let tx_index_offset = chunk_index * TX_CHUNK_SIZE;
            let mut query = QueryBuilder::<Postgres>::new(
                r#"
                INSERT INTO transactions (
                    txid, block_height, block_hash, version, locktime,
                    size, fee, total_input, total_output,
                    orchard_actions,
                    value_balance_sapling, value_balance_orchard,
                    is_coinbase, has_sapling, has_orchard,
                    vin_count, vout_count, block_time, tx_index,
                    ironwood_actions, value_balance_ironwood, has_ironwood, value_balance,
                    expiry_height, sapling_spend_count, sapling_output_count,
                    sprout_joinsplit_count, has_sprout,
                    orchard_anchor, ironwood_anchor, has_shielded_data,
                    value_balance_sprout, has_bonsai, zip233_amount
                ) "#,
            );
            query.push_values(chunk.iter().enumerate(), |mut row, (index, tx)| {
                let has_sapling = tx.sapling_spends > 0 || tx.sapling_outputs > 0;
                let has_orchard = tx.orchard_actions > 0;
                let has_ironwood = tx.ironwood_actions > 0;
                let has_sprout = tx.joinsplit_count > 0;
                let has_shielded_data = has_sapling || has_orchard || has_ironwood || has_sprout;
                let is_coinbase = tx.vin.first().map(|vin| vin.is_coinbase).unwrap_or(false);
                let value_balance =
                    tx.sapling_value_balance + tx.orchard_value_balance + tx.ironwood_value_balance;

                row.push_bind(&tx.txid)
                    .push_bind(tx.block_height as i64)
                    .push_bind(&tx.block_hash)
                    .push_bind(tx.version)
                    .push_bind(tx.lock_time as i64)
                    .push_bind(tx.size as i32)
                    .push_bind(tx.fee)
                    .push_bind(tx.transparent_value_in)
                    .push_bind(tx.transparent_value_out)
                    .push_bind(tx.orchard_actions as i32)
                    .push_bind(tx.sapling_value_balance)
                    .push_bind(tx.orchard_value_balance)
                    .push_bind(is_coinbase)
                    .push_bind(has_sapling)
                    .push_bind(has_orchard)
                    .push_bind(tx.vin_count as i32)
                    .push_bind(tx.vout_count as i32)
                    .push_bind(timestamp as i64)
                    .push_bind((tx_index_offset + index) as i32)
                    .push_bind(tx.ironwood_actions as i32)
                    .push_bind(tx.ironwood_value_balance)
                    .push_bind(has_ironwood)
                    .push_bind(value_balance)
                    .push_bind(tx.expiry_height.map(|height| height as i32))
                    .push_bind(tx.sapling_spends as i32)
                    .push_bind(tx.sapling_outputs as i32)
                    .push_bind(tx.joinsplit_count as i32)
                    .push_bind(has_sprout)
                    .push_bind(&tx.orchard_anchor)
                    .push_bind(&tx.ironwood_anchor)
                    .push_bind(has_shielded_data)
                    .push_bind(tx.sprout_value_balance)
                    .push_bind(tx.has_bonsai())
                    .push_bind(tx.zip233_amount);
            });
            query.push(
                r#"
                ON CONFLICT (txid) DO UPDATE SET
                    block_height = EXCLUDED.block_height,
                    block_hash = EXCLUDED.block_hash,
                    fee = EXCLUDED.fee,
                    total_input = EXCLUDED.total_input,
                    total_output = EXCLUDED.total_output,
                    is_coinbase = EXCLUDED.is_coinbase,
                    tx_index = EXCLUDED.tx_index,
                    ironwood_actions = EXCLUDED.ironwood_actions,
                    value_balance_ironwood = EXCLUDED.value_balance_ironwood,
                    has_ironwood = EXCLUDED.has_ironwood,
                    value_balance = EXCLUDED.value_balance,
                    locktime = EXCLUDED.locktime,
                    expiry_height = EXCLUDED.expiry_height,
                    sapling_spend_count = EXCLUDED.sapling_spend_count,
                    sapling_output_count = EXCLUDED.sapling_output_count,
                    sprout_joinsplit_count = EXCLUDED.sprout_joinsplit_count,
                    has_sprout = EXCLUDED.has_sprout,
                    orchard_anchor = EXCLUDED.orchard_anchor,
                    ironwood_anchor = EXCLUDED.ironwood_anchor,
                    has_shielded_data = EXCLUDED.has_shielded_data,
                    value_balance_sprout = EXCLUDED.value_balance_sprout,
                    has_bonsai = EXCLUDED.has_bonsai,
                    zip233_amount = EXCLUDED.zip233_amount
                "#,
            );
            query.build().execute(&mut **db_tx).await?;
        }

        let outputs: Vec<_> = transactions
            .iter()
            .flat_map(|tx| tx.vout.iter().map(move |output| (&tx.txid, output)))
            .collect();
        const OUTPUT_CHUNK_SIZE: usize = 10_000;
        for chunk in outputs.chunks(OUTPUT_CHUNK_SIZE) {
            let mut query = QueryBuilder::<Postgres>::new(
                "INSERT INTO transaction_outputs (txid, vout_index, value, address, script_type, script_pubkey) ",
            );
            query.push_values(chunk, |mut row, (txid, output)| {
                row.push_bind(*txid)
                    .push_bind(output.n as i32)
                    .push_bind(output.value)
                    .push_bind(&output.address)
                    .push_bind(&output.script_type)
                    .push_bind(&output.script_pub_key);
            });
            query.push(
                r#"
                ON CONFLICT (txid, vout_index) DO UPDATE SET
                    value = EXCLUDED.value,
                    address = EXCLUDED.address,
                    script_type = EXCLUDED.script_type,
                    script_pubkey = EXCLUDED.script_pubkey
                "#,
            );
            query.build().execute(&mut **db_tx).await?;
        }

        let inputs: Vec<_> = transactions
            .iter()
            .flat_map(|tx| {
                tx.vin
                    .iter()
                    .enumerate()
                    .filter(|(_, input)| !input.is_coinbase)
                    .map(move |(index, input)| (&tx.txid, index, input))
            })
            .collect();
        const INPUT_CHUNK_SIZE: usize = 10_000;
        for chunk in inputs.chunks(INPUT_CHUNK_SIZE) {
            let mut query = QueryBuilder::<Postgres>::new(
                "INSERT INTO transaction_inputs (txid, vout_index, prev_txid, prev_vout, address, value) ",
            );
            query.push_values(chunk, |mut row, (txid, index, input)| {
                row.push_bind(*txid)
                    .push_bind(*index as i32)
                    .push_bind(&input.txid)
                    .push_bind(input.vout as i32)
                    .push_bind(&input.address)
                    .push_bind(input.value);
            });
            query.push(
                r#"
                ON CONFLICT (txid, vout_index) DO UPDATE SET
                    prev_txid = EXCLUDED.prev_txid,
                    prev_vout = EXCLUDED.prev_vout,
                    address = EXCLUDED.address,
                    value = EXCLUDED.value
                "#,
            );
            query.build().execute(&mut **db_tx).await?;
        }

        struct AddressTransactionRow<'a> {
            address: &'a str,
            txid: &'a str,
            block_height: i32,
            tx_index: i32,
            value_in: i64,
            value_out: i64,
        }

        let mut address_transactions = Vec::new();
        for (tx_index, tx) in transactions.iter().enumerate() {
            use std::collections::HashMap;
            let mut addresses: HashMap<&str, (i64, i64)> = HashMap::new();

            for output in &tx.vout {
                if let Some(address) = output.address.as_deref() {
                    let e = addresses.entry(address).or_insert((0, 0));
                    e.1 = e.1.checked_add(output.value).ok_or_else(|| {
                        sqlx::Error::Protocol(format!(
                            "address output total overflow for {}",
                            tx.txid
                        ))
                    })?;
                }
            }
            for input in &tx.vin {
                if !input.is_coinbase {
                    if let Some(address) = input.address.as_deref() {
                        let e = addresses.entry(address).or_insert((0, 0));
                        e.0 = e.0.checked_add(input.value.unwrap_or(0)).ok_or_else(|| {
                            sqlx::Error::Protocol(format!(
                                "address input total overflow for {}",
                                tx.txid
                            ))
                        })?;
                    }
                }
            }

            address_transactions.extend(addresses.into_iter().map(
                |(address, (value_in, value_out))| AddressTransactionRow {
                    address,
                    txid: &tx.txid,
                    block_height: tx.block_height as i32,
                    tx_index: tx_index as i32,
                    value_in,
                    value_out,
                },
            ));
        }

        const ADDRESS_TX_CHUNK_SIZE: usize = 7_000;
        for chunk in address_transactions.chunks(ADDRESS_TX_CHUNK_SIZE) {
            let mut query = QueryBuilder::<Postgres>::new(
                r#"
                INSERT INTO address_transactions (
                    address, txid, block_height, tx_index, block_time,
                    is_input, is_output, value_in, value_out
                ) "#,
            );
            query.push_values(chunk, |mut row, item| {
                row.push_bind(item.address)
                    .push_bind(item.txid)
                    .push_bind(item.block_height)
                    .push_bind(item.tx_index)
                    .push_bind(timestamp as i64)
                    .push_bind(item.value_in > 0)
                    .push_bind(item.value_out > 0)
                    .push_bind(item.value_in)
                    .push_bind(item.value_out);
            });
            query.push(
                r#"
                ON CONFLICT (address, block_height, tx_index, txid)
                DO UPDATE SET
                    is_input = EXCLUDED.is_input OR address_transactions.is_input,
                    is_output = EXCLUDED.is_output OR address_transactions.is_output,
                    value_in = EXCLUDED.value_in,
                    value_out = EXCLUDED.value_out
                "#,
            );
            query.build().execute(&mut **db_tx).await?;
        }

        Ok(())
    }

    /// Applies each touched address's net delta for a genuinely new block via
    /// a single relative `UPDATE ... SET balance = addresses.balance +
    /// EXCLUDED.balance`. This is O(1) per address regardless of that
    /// address's total history (unlike update_addresses_for_block's full
    /// recompute), which matters for high-volume addresses (exchange hot
    /// wallets) that appear in many blocks. The relative UPDATE is already
    /// safe against another concurrent delta on the same address — Postgres
    /// serializes it via the row lock, so the second UPDATE always sees the
    /// first's committed value — but is NOT safe to interleave with a
    /// concurrent REPLAY's absolute overwrite on the same address, hence the
    /// per-address advisory lock before writing.
    async fn apply_address_deltas_for_new_block(
        &self,
        db_tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        transactions: &[Transaction],
        block_time: u64,
    ) -> Result<(), sqlx::Error> {
        struct Delta {
            received: i64,
            sent: i64,
            txids: std::collections::HashSet<String>,
        }

        let mut deltas: HashMap<String, Delta> = HashMap::new();
        for tx in transactions {
            for output in &tx.vout {
                if let Some(address) = &output.address {
                    let delta = deltas.entry(address.clone()).or_insert_with(|| Delta {
                        received: 0,
                        sent: 0,
                        txids: std::collections::HashSet::new(),
                    });
                    delta.received = delta.received.checked_add(output.value).ok_or_else(|| {
                        sqlx::Error::Protocol(format!(
                            "address receive delta overflow for {}",
                            tx.txid
                        ))
                    })?;
                    delta.txids.insert(tx.txid.clone());
                }
            }
            for input in &tx.vin {
                if input.is_coinbase {
                    continue;
                }
                if let (Some(address), Some(value)) = (&input.address, input.value) {
                    let delta = deltas.entry(address.clone()).or_insert_with(|| Delta {
                        received: 0,
                        sent: 0,
                        txids: std::collections::HashSet::new(),
                    });
                    delta.sent = delta.sent.checked_add(value).ok_or_else(|| {
                        sqlx::Error::Protocol(format!(
                            "address send delta overflow for {}",
                            tx.txid
                        ))
                    })?;
                    delta.txids.insert(tx.txid.clone());
                }
            }
        }

        let mut rows: Vec<_> = deltas.iter().collect();
        rows.sort_unstable_by_key(|(left, _)| *left);
        if rows.is_empty() {
            return Ok(());
        }

        let lock_addresses: Vec<&str> = rows.iter().map(|(addr, _)| addr.as_str()).collect();
        self.lock_addresses_for_write(db_tx, &lock_addresses)
            .await?;

        const CHUNK_SIZE: usize = 8_000;
        for chunk in rows.chunks(CHUNK_SIZE) {
            let mut query = QueryBuilder::<Postgres>::new(
                "INSERT INTO addresses \
                 (address,balance,total_received,total_sent,tx_count,first_seen,last_seen,address_type) ",
            );
            query.push_values(chunk, |mut row, (address, delta)| {
                row.push_bind(*address)
                    .push_bind(delta.received - delta.sent)
                    .push_bind(delta.received)
                    .push_bind(delta.sent)
                    .push_bind(delta.txids.len() as i32)
                    .push_bind(block_time as i64)
                    .push_bind(block_time as i64)
                    .push_bind(address_type_for(address));
            });
            query.push(
                " ON CONFLICT(address) DO UPDATE SET \
                 balance=addresses.balance+EXCLUDED.balance, \
                 total_received=addresses.total_received+EXCLUDED.total_received, \
                 total_sent=addresses.total_sent+EXCLUDED.total_sent, \
                 tx_count=addresses.tx_count+EXCLUDED.tx_count, \
                 first_seen=LEAST(addresses.first_seen,EXCLUDED.first_seen), \
                 last_seen=GREATEST(addresses.last_seen,EXCLUDED.last_seen), \
                 updated_at=NOW()",
            );
            query.build().execute(&mut **db_tx).await?;
        }
        Ok(())
    }

    /// Serializes address-summary writers that touch the same address.
    ///
    /// Every address maps to one of [`ADDRESS_LOCK_BUCKETS`] fixed buckets, and
    /// the transaction takes one xact-scoped advisory lock per distinct bucket,
    /// in ascending bucket order. Two writers touching the same address always
    /// share that address's bucket, so the second waits until the first
    /// commits or rolls back and then sees its committed summary. Ascending
    /// order on a single key space means overlapping writers cannot deadlock
    /// on these locks.
    ///
    /// The lock count per transaction is at most `ADDRESS_LOCK_BUCKETS`,
    /// whatever the block contains. The previous one-lock-per-address design
    /// needed 23,401 locks for testnet block 4,668,279 and exhausted
    /// PostgreSQL's shared lock table (`out of shared memory`), stalling the
    /// indexer on that block. The price of the bound is false sharing:
    /// unrelated addresses in one bucket also serialize, which only matters
    /// for concurrent writers (parallel backfill) and is visible only on
    /// address-heavy blocks.
    ///
    /// This does not replace the relative `UPDATE balance = balance + delta`
    /// pattern's own row-lock safety on the fast path. It exists so a REPLAY
    /// (absolute recompute) cannot interleave unsafely with a delta apply or
    /// another replay on the same address. See apply_address_deltas_for_new_block
    /// and update_addresses_for_block for how each side uses it.
    async fn lock_addresses_for_write(
        &self,
        db_tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        addresses: &[&str],
    ) -> Result<(), sqlx::Error> {
        let buckets = address_lock_buckets(addresses);
        if buckets.is_empty() {
            return Ok(());
        }
        // `buckets` is sorted and the ORDER BY keeps acquisition ascending;
        // both agree, so lock order holds however the planner evaluates it.
        sqlx::query(
            "SELECT pg_advisory_xact_lock($1, bucket) \
             FROM unnest($2::int4[]) WITH ORDINALITY AS b(bucket, position) \
             ORDER BY position",
        )
        .bind(Self::ADDRESS_LOCK_NAMESPACE)
        .bind(&buckets)
        .execute(&mut **db_tx)
        .await?;
        Ok(())
    }

    /// Recompute exact address summaries for replayed or corrected
    /// transactions. Full recompute from the address_transactions ledger is
    /// O(that address's total history) — reserved for replay/backfill, NOT
    /// used for ordinary new blocks (see apply_address_deltas_for_new_block).
    async fn update_addresses_for_block(
        &self,
        db_tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        transactions: &[Transaction],
        old_activity_addresses: &[String],
    ) -> Result<(), sqlx::Error> {
        let mut addresses: Vec<&str> = old_activity_addresses
            .iter()
            .map(String::as_str)
            .chain(transactions.iter().flat_map(|tx| {
                tx.vout
                    .iter()
                    .filter_map(|output| output.address.as_deref())
                    .chain(tx.vin.iter().filter_map(|input| input.address.as_deref()))
            }))
            .collect();
        addresses.sort_unstable();
        addresses.dedup();
        if addresses.is_empty() {
            return Ok(());
        }

        self.lock_addresses_for_write(db_tx, &addresses).await?;

        sqlx::query(&format!(
            r#"
            INSERT INTO addresses (
                address, balance, total_received, total_sent,
                tx_count, first_seen, last_seen, address_type, updated_at
            )
            SELECT
                activity.address,
                SUM(activity.value_out) - SUM(activity.value_in),
                SUM(activity.value_out),
                SUM(activity.value_in),
                COUNT(DISTINCT activity.txid),
                MIN(activity.block_time),
                MAX(activity.block_time),
                {address_type},
                NOW()
            FROM address_transactions activity
            WHERE activity.address = ANY($1)
            GROUP BY activity.address
            ON CONFLICT (address) DO UPDATE SET
                balance = EXCLUDED.balance,
                total_received = EXCLUDED.total_received,
                total_sent = EXCLUDED.total_sent,
                tx_count = EXCLUDED.tx_count,
                first_seen = EXCLUDED.first_seen,
                last_seen = EXCLUDED.last_seen,
                updated_at = NOW()
            "#,
            address_type = address_type_sql("activity.address")
        ))
        .bind(&addresses)
        .execute(&mut **db_tx)
        .await?;
        sqlx::query(
            r#"DELETE FROM addresses summary
               WHERE summary.address = ANY($1)
                 AND NOT EXISTS (
                     SELECT 1 FROM address_transactions activity
                     WHERE activity.address = summary.address
                 )"#,
        )
        .bind(&addresses)
        .execute(&mut **db_tx)
        .await?;
        Ok(())
    }

    async fn insert_flows_tx(
        &self,
        db_tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        flows: &[ShieldedFlow],
        block_time: u64,
    ) -> Result<u64, sqlx::Error> {
        if flows.is_empty() {
            return Ok(0);
        }

        const FLOW_CHUNK_SIZE: usize = 8_000;
        for chunk in flows.chunks(FLOW_CHUNK_SIZE) {
            let mut query = QueryBuilder::<Postgres>::new(
                r#"
                INSERT INTO shielded_flows (
                    txid, block_height, block_time, flow_type, amount_zat, pool,
                    transparent_addresses, transparent_value_zat
                ) "#,
            );
            query.push_values(chunk, |mut row, flow| {
                row.push_bind(&flow.txid)
                    .push_bind(flow.block_height as i32)
                    .push_bind(block_time as i32)
                    .push_bind(&flow.flow_type)
                    .push_bind(flow.amount)
                    .push_bind(&flow.pool)
                    .push_bind(&flow.transparent_addresses)
                    .push_bind(flow.amount);
            });
            query.push(
                r#"
                ON CONFLICT (txid, flow_type) DO UPDATE SET
                    amount_zat = EXCLUDED.amount_zat,
                    transparent_addresses = EXCLUDED.transparent_addresses
                "#,
            );
            query.build().execute(&mut **db_tx).await?;
        }

        Ok(flows.len() as u64)
    }

    /// Batch-update only the metadata columns for a set of transactions.
    /// Used by the backfill-metadata subcommand to fill in expiry_height, locktime,
    /// sapling/sprout counts without touching outputs, inputs, or flows.
    pub async fn batch_update_metadata(
        &self,
        txs: &[crate::models::Transaction],
    ) -> Result<u64, sqlx::Error> {
        if txs.is_empty() {
            return Ok(0);
        }

        let mut db_tx = self.pool.begin().await?;
        let mut updated = 0u64;

        for tx in txs {
            let has_sprout = tx.joinsplit_count > 0;

            let result = sqlx::query(
                r#"
                UPDATE transactions SET
                    locktime = $2,
                    expiry_height = $3,
                    sapling_spend_count = $4,
                    sapling_output_count = $5,
                    sprout_joinsplit_count = $6,
                    has_sprout = $7
                WHERE txid = $1
                "#,
            )
            .bind(&tx.txid) // $1
            .bind(tx.lock_time as i64) // $2
            .bind(tx.expiry_height.map(|h| h as i32)) // $3
            .bind(tx.sapling_spends as i32) // $4
            .bind(tx.sapling_outputs as i32) // $5
            .bind(tx.joinsplit_count as i32) // $6
            .bind(has_sprout) // $7
            .execute(&mut *db_tx)
            .await?;

            updated += result.rows_affected();
        }

        db_tx.commit().await?;
        Ok(updated)
    }

    /// Get the stored block hash at a given height, if any.
    pub async fn get_block_hash_at_height(
        &self,
        height: u32,
    ) -> Result<Option<String>, sqlx::Error> {
        let result: Option<(String,)> = sqlx::query_as("SELECT hash FROM blocks WHERE height = $1")
            .bind(height as i64)
            .fetch_optional(&self.pool)
            .await?;
        Ok(result.map(|(h,)| h))
    }

    /// Roll back all data from `fork_height` onward, archiving orphaned blocks.
    ///
    /// Uses txid-indexed deletes for performance on large tables.
    /// Reverses address balance deltas before deleting transaction data.
    pub async fn rollback_from_height(
        &self,
        fork_height: u32,
        description: &str,
    ) -> Result<u32, sqlx::Error> {
        self.rollback_from_height_with_raw(fork_height, description, &[])
            .await
    }

    /// Raw evidence and structured metadata commit atomically with rollback.
    pub async fn rollback_from_height_with_raw(
        &self,
        fork_height: u32,
        description: &str,
        raw_blocks: &[(String, String)],
    ) -> Result<u32, sqlx::Error> {
        let mut db_tx = self.pool.begin().await?;
        sqlx::query("SELECT pg_advisory_xact_lock($1)")
            .bind(Self::BLOCK_WRITE_LOCK)
            .execute(&mut *db_tx)
            .await?;

        // Count blocks being rolled back
        let orphan_count: (i64,) = sqlx::query_as("SELECT COUNT(*) FROM blocks WHERE height >= $1")
            .bind(fork_height as i64)
            .fetch_one(&mut *db_tx)
            .await?;
        let orphan_count = orphan_count.0 as u32;

        if orphan_count == 0 {
            db_tx.rollback().await?;
            return Ok(0);
        }

        // Record fork event
        let fork_event_id: (i32,) = sqlx::query_as(
            r#"INSERT INTO fork_events (fork_height, depth, canonical_tip, orphaned_count, source, description, detected_at, resolved_at)
               VALUES ($1, $2, $1, $3, 'indexer', $4, NOW(), NULL)
               RETURNING id"#
        )
        .bind(fork_height as i64)
        .bind(orphan_count as i32)
        .bind(orphan_count as i32)
        .bind(description)
        .fetch_one(&mut *db_tx)
        .await?;

        // Archive orphaned blocks (include roots for anchor debugging + coinbase for miner fingerprinting)
        sqlx::query(
            r#"INSERT INTO orphaned_blocks (height, hash, timestamp, transaction_count, size, difficulty, miner_address, previous_block_hash, final_sapling_root, final_orchard_root, final_ironwood_root, coinbase_hex, fork_event_id, source, first_indexed_at, block_metadata)
               SELECT b.height, b.hash, b.timestamp, b.transaction_count, b.size, b.difficulty::text, b.miner_address, b.previous_block_hash, b.final_sapling_root, b.final_orchard_root, b.final_ironwood_root, b.coinbase_hex, $1, 'indexer', b.created_at, to_jsonb(b)
               FROM blocks b WHERE b.height >= $2
               ON CONFLICT (hash) DO UPDATE SET
                   timestamp = EXCLUDED.timestamp,
                   transaction_count = EXCLUDED.transaction_count,
                   size = EXCLUDED.size,
                   difficulty = EXCLUDED.difficulty,
                   miner_address = EXCLUDED.miner_address,
                   previous_block_hash = EXCLUDED.previous_block_hash,
                   final_sapling_root = EXCLUDED.final_sapling_root,
                   final_orchard_root = EXCLUDED.final_orchard_root,
                   final_ironwood_root = EXCLUDED.final_ironwood_root,
                   coinbase_hex = EXCLUDED.coinbase_hex,
                   source = EXCLUDED.source,
                   block_metadata = EXCLUDED.block_metadata,
                   first_indexed_at = COALESCE(orphaned_blocks.first_indexed_at, EXCLUDED.first_indexed_at),
                   fork_event_id = EXCLUDED.fork_event_id"#
        )
        .bind(fork_event_id.0)
        .bind(fork_height as i64)
        .execute(&mut *db_tx)
        .await?;

        // Never leave a committed rollback with captured bytes still only in memory.
        for (hash, raw_hex) in raw_blocks {
            sqlx::query("UPDATE orphaned_blocks SET raw_hex = $1 WHERE hash = $2")
                .bind(raw_hex)
                .bind(hash)
                .execute(&mut *db_tx)
                .await?;
        }

        // Archive orphaned transactions before deletion
        sqlx::query(
            r#"INSERT INTO orphaned_transactions (
                   txid, block_height, block_hash, "timestamp", tx_index, version, locktime,
                   expiry_height, size, fee, is_coinbase,
                   vin_count, vout_count, total_input, total_output,
                   has_sapling, has_orchard, has_sprout, has_ironwood, has_shielded_data,
                   sapling_spend_count, sapling_output_count, orchard_actions, ironwood_actions,
                   sprout_joinsplit_count,
                   value_balance, value_balance_sapling, value_balance_orchard, value_balance_ironwood,
                   flow_type, privacy_score, fork_event_id, first_indexed_at,
                   orchard_anchor, ironwood_anchor, value_balance_sprout
               )
               SELECT
                   t.txid, t.block_height, t.block_hash, t.block_time, t.tx_index, t.version, t.locktime,
                   t.expiry_height, t.size, t.fee, t.is_coinbase,
                   t.vin_count, t.vout_count, t.total_input, t.total_output,
                   t.has_sapling, t.has_orchard, t.has_sprout, t.has_ironwood, t.has_shielded_data,
                   t.sapling_spend_count, t.sapling_output_count, t.orchard_actions, t.ironwood_actions,
                   t.sprout_joinsplit_count,
                   t.value_balance, t.value_balance_sapling, t.value_balance_orchard, t.value_balance_ironwood,
                   t.flow_type, t.privacy_score, $1, t.created_at,
                   t.orchard_anchor, t.ironwood_anchor, t.value_balance_sprout
               FROM transactions t WHERE t.block_height >= $2
               ON CONFLICT (txid, block_hash) DO NOTHING"#
        )
        .bind(fork_event_id.0)
        .bind(fork_height as i64)
        .execute(&mut *db_tx)
        .await?;

        // Archive transparent inputs for orphaned transactions
        sqlx::query(
            r#"INSERT INTO orphaned_transaction_inputs (txid, block_hash, vout_index, prev_txid, prev_vout, address, value, coinbase)
               SELECT ti.txid, t.block_hash, ti.vout_index, ti.prev_txid, ti.prev_vout, ti.address, ti.value, ti.coinbase
               FROM transaction_inputs ti
               JOIN transactions t ON ti.txid = t.txid
               WHERE t.block_height >= $1"#
        )
        .bind(fork_height as i64)
        .execute(&mut *db_tx)
        .await?;

        // Archive transparent outputs for orphaned transactions
        sqlx::query(
            r#"INSERT INTO orphaned_transaction_outputs (txid, block_hash, vout_index, value, address, script_type)
               SELECT to2.txid, t.block_hash, to2.vout_index, to2.value, to2.address, to2.script_type
               FROM transaction_outputs to2
               JOIN transactions t ON to2.txid = t.txid
               WHERE t.block_height >= $1"#
        )
        .bind(fork_height as i64)
        .execute(&mut *db_tx)
        .await?;

        sqlx::query("CREATE TEMP TABLE evicted_txids (txid text PRIMARY KEY) ON COMMIT DROP")
            .execute(&mut *db_tx)
            .await?;
        sqlx::query(
            "INSERT INTO evicted_txids SELECT txid FROM transactions WHERE block_height >= $1",
        )
        .bind(fork_height as i64)
        .execute(&mut *db_tx)
        .await?;
        // Temporary tables are not analyzed by autovacuum. Without statistics
        // PostgreSQL can scan whole ledgers even for a one-block reorg.
        sqlx::query("ANALYZE evicted_txids")
            .execute(&mut *db_tx)
            .await?;
        Self::remove_evicted_transactions(&mut db_tx).await?;

        sqlx::query("DELETE FROM blocks WHERE height >= $1")
            .bind(fork_height as i64)
            .execute(&mut *db_tx)
            .await?;

        // Reset checkpoint
        let new_checkpoint = fork_height.saturating_sub(1);
        sqlx::query(
            r#"INSERT INTO indexer_state (key, value, updated_at) VALUES ('last_indexed_height', $1, NOW())
               ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = NOW()"#
        )
        .bind(new_checkpoint.to_string())
        .execute(&mut *db_tx)
        .await?;

        db_tx.commit().await?;
        Ok(orphan_count)
    }

    /// Remove every transaction listed in the `evicted_txids` temp table, with
    /// its movements, flows, inputs and outputs, and take it out of the
    /// address summaries. Shared by the reorg rollback and the historical
    /// eviction. The caller archives first, holds [`Self::BLOCK_WRITE_LOCK`]
    /// and deletes the block rows afterwards. Returns the touched addresses.
    ///
    /// Every step reads by indexed txid. `transaction_outputs.spent_txid` has
    /// no general index: filtering on it scans the whole table, which held
    /// the writer for about a minute on every mainnet reorg.
    async fn remove_evicted_transactions(
        db_tx: &mut sqlx::Transaction<'_, Postgres>,
    ) -> Result<i64, sqlx::Error> {
        // Each touched address loses exactly the removed movement rows. A
        // transaction normally has one row per address; an interrupted write
        // can leave a second one at another height, and then the count is
        // taken from the ledger instead.
        // Applying these deltas keeps the cost per block independent of an
        // address's history (a funding-stream address has millions of rows).
        sqlx::query(
            r#"CREATE TEMP TABLE evicted_address_deltas ON COMMIT DROP AS
               SELECT address,
                      SUM(value_out) AS received, SUM(value_in) AS sent,
                      COUNT(DISTINCT txid) AS transactions, COUNT(*) AS movements,
                      MIN(block_time) AS earliest, MAX(block_time) AS latest
               FROM address_transactions
               WHERE txid IN (SELECT txid FROM evicted_txids)
               GROUP BY address"#,
        )
        .execute(&mut **db_tx)
        .await?;
        sqlx::query("ANALYZE evicted_address_deltas")
            .execute(&mut **db_tx)
            .await?;
        let touched: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM evicted_address_deltas")
            .fetch_one(&mut **db_tx)
            .await?;

        // Outputs elsewhere must no longer point at a removed spender. Found
        // through the removed inputs (indexed), not by scanning spent_txid.
        // Writing the replacement blocks marks the ones that are spent again.
        sqlx::query(
            r#"UPDATE transaction_outputs output
               SET spent = FALSE, spent_txid = NULL, spent_at = NULL
               FROM transaction_inputs input
               WHERE input.txid IN (SELECT txid FROM evicted_txids)
                 AND output.txid = input.prev_txid
                 AND output.vout_index = input.prev_vout
                 AND output.spent_txid = input.txid"#,
        )
        .execute(&mut **db_tx)
        .await?;
        for statement in [
            "DELETE FROM address_transactions WHERE txid IN (SELECT txid FROM evicted_txids)",
            "DELETE FROM shielded_flows WHERE txid IN (SELECT txid FROM evicted_txids)",
            "DELETE FROM transaction_inputs WHERE txid IN (SELECT txid FROM evicted_txids)",
            "DELETE FROM transaction_outputs WHERE txid IN (SELECT txid FROM evicted_txids)",
            "DELETE FROM transactions WHERE txid IN (SELECT txid FROM evicted_txids)",
        ] {
            sqlx::query(statement).execute(&mut **db_tx).await?;
        }
        // first_seen/last_seen are recomputed only when a removed row held
        // the boundary; the subqueries run for those addresses alone. A tip
        // rollback always removes the newest row of the funding-stream
        // addresses, so last_seen reads their recent rows when those decide.
        sqlx::query(
            r#"UPDATE addresses summary
               SET balance = summary.balance - (delta.received - delta.sent),
                   total_received = summary.total_received - delta.received,
                   total_sent = summary.total_sent - delta.sent,
                   tx_count = CASE WHEN delta.movements = delta.transactions
                       THEN summary.tx_count - delta.transactions
                       ELSE (SELECT COUNT(DISTINCT at.txid) FROM address_transactions at
                             WHERE at.address = summary.address) END,
                   first_seen = CASE WHEN delta.earliest <= summary.first_seen
                       THEN (SELECT MIN(at.block_time) FROM address_transactions at
                             WHERE at.address = summary.address)
                       ELSE summary.first_seen END,
                   last_seen = CASE WHEN delta.latest >= summary.last_seen
                       THEN COALESCE(
                           (SELECT recent.newest
                            FROM (SELECT MAX(latest.block_height) - $1 AS height
                                  FROM address_transactions latest
                                  WHERE latest.address = summary.address) edge
                            JOIN blocks edge_block ON edge_block.height = edge.height
                            CROSS JOIN LATERAL (
                                SELECT MAX(at.block_time) AS newest
                                FROM address_transactions at
                                WHERE at.address = summary.address
                                  AND at.block_height > edge.height) recent
                            WHERE edge.height >= $2
                              AND recent.newest >= edge_block.timestamp + $3),
                           (SELECT MAX(at.block_time) FROM address_transactions at
                            WHERE at.address = summary.address))
                       ELSE summary.last_seen END,
                   updated_at = NOW()
               FROM evicted_address_deltas delta
               WHERE summary.address = delta.address"#,
        )
        .bind(LAST_SEEN_WINDOW_BLOCKS)
        .bind(MEDIAN_TIME_RULE_HEIGHT)
        .bind(MAX_TIME_ABOVE_MEDIAN_SECS)
        .execute(&mut **db_tx)
        .await?;
        sqlx::query(
            r#"DELETE FROM addresses a
               USING evicted_address_deltas delta
               WHERE a.address = delta.address
                 AND NOT EXISTS (
                     SELECT 1 FROM address_transactions at
                     WHERE at.address = a.address
                 )"#,
        )
        .execute(&mut **db_tx)
        .await?;
        Ok(touched)
    }

    /// Remove one historical block that is not on the node's chain, so the
    /// node's block can be written at that height. Unlike a reorg rollback,
    /// later heights stay in place.
    ///
    /// The stored block is archived like a rollback archives it. Transactions
    /// of the replacement block that are stored at another height are removed
    /// too, so the writer can store them at their canonical position without
    /// leaving their old movement rows behind. Summaries of every touched
    /// address are recomputed from the surviving movement ledger.
    ///
    /// `stored_hash` is the hash the caller compared against the node; the
    /// eviction is refused if the stored block changed since. `None` means the
    /// height is missing and only the misplaced transactions are removed.
    pub async fn evict_stale_block(
        &self,
        height: u32,
        stored_hash: Option<&str>,
        replacement_txids: &[String],
        description: &str,
    ) -> Result<StaleBlockEviction, sqlx::Error> {
        let mut db_tx = self.pool.begin().await?;
        sqlx::query("SELECT pg_advisory_xact_lock($1)")
            .bind(Self::BLOCK_WRITE_LOCK)
            .execute(&mut *db_tx)
            .await?;

        let current: Option<String> =
            sqlx::query_scalar("SELECT hash FROM blocks WHERE height = $1")
                .bind(height as i64)
                .fetch_optional(&mut *db_tx)
                .await?;
        if current.as_deref() != stored_hash {
            return Err(sqlx::Error::Protocol(format!(
                "block at {height} changed since it was compared with the node"
            )));
        }

        sqlx::query("CREATE TEMP TABLE evicted_txids (txid text PRIMARY KEY) ON COMMIT DROP")
            .execute(&mut *db_tx)
            .await?;
        let own: u64 = sqlx::query(
            "INSERT INTO evicted_txids SELECT txid FROM transactions WHERE block_height = $1",
        )
        .bind(height as i64)
        .execute(&mut *db_tx)
        .await?
        .rows_affected();
        let moved: u64 = sqlx::query(
            r#"INSERT INTO evicted_txids
               SELECT txid FROM transactions
               WHERE txid = ANY($1) AND block_height <> $2
               ON CONFLICT DO NOTHING"#,
        )
        .bind(replacement_txids)
        .bind(height as i64)
        .execute(&mut *db_tx)
        .await?
        .rows_affected();
        sqlx::query("ANALYZE evicted_txids")
            .execute(&mut *db_tx)
            .await?;

        if current.is_some() {
            let fork_event_id: i32 = sqlx::query_scalar(
                r#"INSERT INTO fork_events (fork_height, depth, canonical_tip, orphaned_count,
                                            source, description, detected_at, resolved_at)
                   VALUES ($1, 1, $1, 1, 'integrity_stale_block', $2, NOW(), NOW())
                   RETURNING id"#,
            )
            .bind(height as i64)
            .bind(description)
            .fetch_one(&mut *db_tx)
            .await?;

            sqlx::query(
                r#"INSERT INTO orphaned_blocks (height, hash, timestamp, transaction_count, size, difficulty, miner_address, previous_block_hash, final_sapling_root, final_orchard_root, final_ironwood_root, coinbase_hex, fork_event_id, source, first_indexed_at, block_metadata)
                   SELECT b.height, b.hash, b.timestamp, b.transaction_count, b.size, b.difficulty::text, b.miner_address, b.previous_block_hash, b.final_sapling_root, b.final_orchard_root, b.final_ironwood_root, b.coinbase_hex, $1, 'indexer', b.created_at, to_jsonb(b)
                   FROM blocks b WHERE b.height = $2
                   ON CONFLICT (hash) DO NOTHING"#,
            )
            .bind(fork_event_id)
            .bind(height as i64)
            .execute(&mut *db_tx)
            .await?;

            // Only the stale block's own transactions are orphans; misplaced
            // canonical transactions are written again by the caller.
            sqlx::query(
                r#"INSERT INTO orphaned_transactions (
                       txid, block_height, block_hash, "timestamp", tx_index, version, locktime,
                       expiry_height, size, fee, is_coinbase,
                       vin_count, vout_count, total_input, total_output,
                       has_sapling, has_orchard, has_sprout, has_ironwood, has_shielded_data,
                       sapling_spend_count, sapling_output_count, orchard_actions, ironwood_actions,
                       sprout_joinsplit_count,
                       value_balance, value_balance_sapling, value_balance_orchard, value_balance_ironwood,
                       flow_type, privacy_score, fork_event_id, first_indexed_at,
                       orchard_anchor, ironwood_anchor, value_balance_sprout
                   )
                   SELECT
                       t.txid, t.block_height, t.block_hash, t.block_time, t.tx_index, t.version, t.locktime,
                       t.expiry_height, t.size, t.fee, t.is_coinbase,
                       t.vin_count, t.vout_count, t.total_input, t.total_output,
                       t.has_sapling, t.has_orchard, t.has_sprout, t.has_ironwood, t.has_shielded_data,
                       t.sapling_spend_count, t.sapling_output_count, t.orchard_actions, t.ironwood_actions,
                       t.sprout_joinsplit_count,
                       t.value_balance, t.value_balance_sapling, t.value_balance_orchard, t.value_balance_ironwood,
                       t.flow_type, t.privacy_score, $1, t.created_at,
                       t.orchard_anchor, t.ironwood_anchor, t.value_balance_sprout
                   FROM transactions t WHERE t.block_height = $2
                   ON CONFLICT (txid, block_hash) DO NOTHING"#,
            )
            .bind(fork_event_id)
            .bind(height as i64)
            .execute(&mut *db_tx)
            .await?;
            sqlx::query(
                r#"INSERT INTO orphaned_transaction_inputs (txid, block_hash, vout_index, prev_txid, prev_vout, address, value, coinbase)
                   SELECT ti.txid, t.block_hash, ti.vout_index, ti.prev_txid, ti.prev_vout, ti.address, ti.value, ti.coinbase
                   FROM transaction_inputs ti
                   JOIN transactions t ON ti.txid = t.txid
                   WHERE t.block_height = $1"#,
            )
            .bind(height as i64)
            .execute(&mut *db_tx)
            .await?;
            sqlx::query(
                r#"INSERT INTO orphaned_transaction_outputs (txid, block_hash, vout_index, value, address, script_type)
                   SELECT o.txid, t.block_hash, o.vout_index, o.value, o.address, o.script_type
                   FROM transaction_outputs o
                   JOIN transactions t ON o.txid = t.txid
                   WHERE t.block_height = $1"#,
            )
            .bind(height as i64)
            .execute(&mut *db_tx)
            .await?;
        }

        let touched = Self::remove_evicted_transactions(&mut db_tx).await?;
        sqlx::query("DELETE FROM blocks WHERE height = $1")
            .bind(height as i64)
            .execute(&mut *db_tx)
            .await?;

        db_tx.commit().await?;
        Ok(StaleBlockEviction {
            removed_transactions: own,
            moved_transactions: moved,
            touched_addresses: touched,
        })
    }

    /// Flag the outputs of freshly written transactions that already-indexed
    /// later inputs spend. A historical replacement block is written after
    /// its spenders, so the writer's own spent marking cannot see them.
    pub async fn mark_outputs_spent_by_indexed_inputs(
        &self,
        txids: &[String],
    ) -> Result<u64, sqlx::Error> {
        let result = sqlx::query(
            r#"
            UPDATE transaction_outputs output
            SET spent = TRUE, spent_txid = input.txid,
                spent_at = to_timestamp(spender.block_time) AT TIME ZONE 'UTC'
            FROM transaction_inputs input
            JOIN transactions spender ON spender.txid = input.txid
            WHERE output.txid = ANY($1)
              AND input.prev_txid = output.txid
              AND input.prev_vout = output.vout_index
            "#,
        )
        .bind(txids)
        .execute(&self.pool)
        .await?;
        Ok(result.rows_affected())
    }

    /// After re-indexing replacement blocks, backfill canonical_hash on orphaned_blocks
    /// and remove false orphans (where the orphaned hash matches the new canonical hash,
    /// which happens during double-reorgs: A->B->A).
    pub async fn finalize_orphans_after_reindex(
        &self,
        fork_height: u32,
        last_height: u32,
    ) -> Result<(), sqlx::Error> {
        // Set canonical_hash from the (now re-indexed) blocks table. A value
        // from an earlier, interrupted re-index can be stale: the node may
        // have changed branch again since.
        sqlx::query(
            r#"UPDATE orphaned_blocks ob
               SET canonical_hash = b.hash
               FROM blocks b
               WHERE ob.height = b.height
               AND ob.canonical_hash IS DISTINCT FROM b.hash
               AND ob.height >= $1 AND ob.height <= $2"#,
        )
        .bind(fork_height as i64)
        .bind(last_height as i64)
        .execute(&self.pool)
        .await?;

        // Remove false orphans: if orphaned hash == canonical hash, it was a double-reorg
        let removed = sqlx::query(
            r#"DELETE FROM orphaned_blocks
               WHERE canonical_hash IS NOT NULL
               AND hash = canonical_hash
               AND height >= $1 AND height <= $2"#,
        )
        .bind(fork_height as i64)
        .bind(last_height as i64)
        .execute(&self.pool)
        .await?;

        if removed.rows_affected() > 0 {
            tracing::info!(
                "Cleaned {} false orphan(s) from double-reorg",
                removed.rows_affected()
            );
        }

        Ok(())
    }

    /// Store raw block hex on an already-archived orphaned_blocks row.
    pub async fn store_orphan_raw_hex(
        &self,
        block_hash: &str,
        raw_hex: &str,
    ) -> Result<(), sqlx::Error> {
        sqlx::query("UPDATE orphaned_blocks SET raw_hex = $1 WHERE hash = $2")
            .bind(raw_hex)
            .bind(block_hash)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    /// Store the Ironwood root for one canonical block. The hash guard makes a
    /// late answer for a block that was since reorged away a no-op, and the
    /// Orchard guard refuses a tree state that disagrees with the root the
    /// node already reported for this block through `getblock`.
    pub async fn set_final_ironwood_root(
        &self,
        height: u32,
        hash: &str,
        ironwood_root: &str,
        orchard_root: Option<&str>,
    ) -> Result<u64, sqlx::Error> {
        let result = sqlx::query(
            r#"
            UPDATE blocks SET final_ironwood_root = $3
            WHERE height = $1 AND hash = $2
              AND final_orchard_root IS NOT DISTINCT FROM $4
              AND final_ironwood_root IS DISTINCT FROM $3
            "#,
        )
        .bind(height as i64)
        .bind(hash)
        .bind(ironwood_root)
        .bind(orchard_root)
        .execute(&self.pool)
        .await?;
        Ok(result.rows_affected())
    }

    /// Canonical blocks in an inclusive height window with their stored roots.
    pub async fn get_block_roots_in_range(
        &self,
        from: u32,
        to: u32,
    ) -> Result<Vec<StoredBlockRoots>, sqlx::Error> {
        let rows: Vec<BlockRootsRow> = sqlx::query_as(
            r#"
                SELECT height, hash, final_sapling_root, final_orchard_root, final_ironwood_root
                FROM blocks
                WHERE height BETWEEN $1 AND $2
                ORDER BY height
                "#,
        )
        .bind(from as i64)
        .bind(to as i64)
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter()
            .map(|(height, hash, sapling, orchard, ironwood)| {
                Ok(StoredBlockRoots {
                    height: u32::try_from(height).map_err(|_| {
                        sqlx::Error::Protocol(format!("block height {height} out of range"))
                    })?,
                    hash,
                    final_sapling_root: sapling,
                    final_orchard_root: orchard,
                    final_ironwood_root: ironwood,
                })
            })
            .collect()
    }

    /// Write node-reported roots for blocks that still match by height and
    /// hash. Sapling and Orchard are replaced with the node's answer; the
    /// Ironwood root is only ever filled, never cleared.
    pub async fn update_block_roots(
        &self,
        updates: &[StoredBlockRoots],
    ) -> Result<u64, sqlx::Error> {
        if updates.is_empty() {
            return Ok(0);
        }
        let heights: Vec<i64> = updates.iter().map(|row| row.height as i64).collect();
        let hashes: Vec<&str> = updates.iter().map(|row| row.hash.as_str()).collect();
        let sapling: Vec<Option<&str>> = updates
            .iter()
            .map(|row| row.final_sapling_root.as_deref())
            .collect();
        let orchard: Vec<Option<&str>> = updates
            .iter()
            .map(|row| row.final_orchard_root.as_deref())
            .collect();
        let ironwood: Vec<Option<&str>> = updates
            .iter()
            .map(|row| row.final_ironwood_root.as_deref())
            .collect();
        let result = sqlx::query(
            r#"
            UPDATE blocks b SET
                final_sapling_root = u.sapling,
                final_orchard_root = u.orchard,
                final_ironwood_root = COALESCE(u.ironwood, b.final_ironwood_root)
            FROM UNNEST($1::bigint[], $2::text[], $3::text[], $4::text[], $5::text[])
                AS u(height, hash, sapling, orchard, ironwood)
            WHERE b.height = u.height AND b.hash = u.hash
              AND (b.final_sapling_root IS DISTINCT FROM u.sapling
                OR b.final_orchard_root IS DISTINCT FROM u.orchard
                OR b.final_ironwood_root IS DISTINCT FROM COALESCE(u.ironwood, b.final_ironwood_root))
            "#,
        )
        .bind(&heights)
        .bind(&hashes)
        .bind(&sapling)
        .bind(&orchard)
        .bind(&ironwood)
        .execute(&self.pool)
        .await?;
        Ok(result.rows_affected())
    }

    /// Recompute `blocks.size` for an inclusive height window from the stored
    /// transaction sizes. Idempotent. A block whose transaction rows are not
    /// all present with a size is left untouched and counted as incomplete.
    pub async fn repair_block_sizes(
        &self,
        from: u32,
        to: u32,
        dry_run: bool,
    ) -> Result<BlockSizeRepair, sqlx::Error> {
        const EXACT_SIZES: &str = r#"
            SELECT b.height,
                   b.size AS stored_size,
                   b.transaction_count,
                   COUNT(t.size) AS sized_transactions,
                   $3::bigint
                     + CASE WHEN b.transaction_count < 253 THEN 1
                            WHEN b.transaction_count <= 65535 THEN 3
                            ELSE 5 END
                     + COALESCE(SUM(t.size), 0) AS exact_size
            FROM blocks b
            LEFT JOIN transactions t
              ON t.block_height = b.height AND t.block_hash = b.hash
            WHERE b.height BETWEEN $1 AND $2
            GROUP BY b.height, b.size, b.transaction_count
        "#;
        let (incorrect, incomplete): (i64, i64) = sqlx::query_as(&format!(
            r#"WITH exact AS ({EXACT_SIZES})
               SELECT COUNT(*) FILTER (WHERE sized_transactions = transaction_count
                                         AND stored_size IS DISTINCT FROM exact_size),
                      COUNT(*) FILTER (WHERE sized_transactions IS DISTINCT FROM transaction_count)
               FROM exact"#
        ))
        .bind(from as i64)
        .bind(to as i64)
        .bind(BLOCK_HEADER_BYTES as i64)
        .fetch_one(&self.pool)
        .await?;
        if !dry_run && incorrect > 0 {
            sqlx::query(&format!(
                r#"WITH exact AS ({EXACT_SIZES})
                   UPDATE blocks b SET size = exact.exact_size::integer
                   FROM exact
                   WHERE b.height = exact.height
                     AND exact.sized_transactions = exact.transaction_count
                     AND exact.exact_size <= 2147483647
                     AND b.size IS DISTINCT FROM exact.exact_size"#
            ))
            .bind(from as i64)
            .bind(to as i64)
            .bind(BLOCK_HEADER_BYTES as i64)
            .execute(&self.pool)
            .await?;
        }
        Ok(BlockSizeRepair {
            incorrect: incorrect.max(0) as u64,
            incomplete: incomplete.max(0) as u64,
        })
    }

    /// Batch-update anchor roots for transactions that were indexed before anchors were stored.
    /// Used by the backfill-anchors subcommand.
    pub async fn batch_update_anchors(
        &self,
        updates: &[(String, Option<String>, Option<String>)], // (txid, orchard_anchor, ironwood_anchor)
    ) -> Result<u64, sqlx::Error> {
        if updates.is_empty() {
            return Ok(0);
        }

        let mut db_tx = self.pool.begin().await?;
        let mut updated = 0u64;

        for (txid, orchard_anchor, ironwood_anchor) in updates {
            let result = sqlx::query(
                r#"
                UPDATE transactions SET
                    orchard_anchor = COALESCE($2, orchard_anchor),
                    ironwood_anchor = COALESCE($3, ironwood_anchor)
                WHERE txid = $1
                "#,
            )
            .bind(txid)
            .bind(orchard_anchor)
            .bind(ironwood_anchor)
            .execute(&mut *db_tx)
            .await?;

            updated += result.rows_affected();
        }

        db_tx.commit().await?;
        Ok(updated)
    }

    /// Insert a boundary pool snapshot (authoritative Zebra pool sizes at a 256-block boundary).
    /// Uses ON CONFLICT to allow idempotent re-inserts (e.g. after reorg re-indexing).
    /// Each argument maps 1:1 to a column; bundling into a struct would only
    /// move the same 8 fields to a call site with no correctness benefit.
    #[allow(clippy::too_many_arguments)]
    pub async fn insert_boundary_pool_snapshot(
        &self,
        boundary_height: u32,
        block_time: i64,
        orchard_zat: i64,
        ironwood_zat: i64,
        sapling_zat: i64,
        sprout_zat: i64,
        transparent_zat: Option<i64>,
        chain_supply_zat: Option<i64>,
    ) -> Result<(), sqlx::Error> {
        sqlx::query(
            r#"INSERT INTO boundary_pool_snapshots
                 (boundary_height, block_time, orchard_zat, ironwood_zat,
                  sapling_zat, sprout_zat, transparent_zat, chain_supply_zat)
               VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
               ON CONFLICT (boundary_height)
               DO UPDATE SET
                 block_time = EXCLUDED.block_time,
                 orchard_zat = EXCLUDED.orchard_zat,
                 ironwood_zat = EXCLUDED.ironwood_zat,
                 sapling_zat = EXCLUDED.sapling_zat,
                 sprout_zat = EXCLUDED.sprout_zat,
                 transparent_zat = EXCLUDED.transparent_zat,
                 chain_supply_zat = EXCLUDED.chain_supply_zat"#,
        )
        .bind(boundary_height as i64)
        .bind(block_time)
        .bind(orchard_zat)
        .bind(ironwood_zat)
        .bind(sapling_zat)
        .bind(sprout_zat)
        .bind(transparent_zat)
        .bind(chain_supply_zat)
        .execute(&self.pool)
        .await?;
        Ok(())
    }
}

#[cfg(test)]
mod integrity_write_tests {
    #[tokio::test]
    async fn live_tip_clock_survives_retries_and_clears_only_when_confirmed_idle() {
        let Ok(database_url) = std::env::var("DATABASE_URL") else {
            eprintln!("Skipping pending-work database test: DATABASE_URL is not set");
            return;
        };
        // A per-connection temporary table keeps this test isolated from indexed
        // state and other tests, even if they use the same disposable database.
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .after_connect(|connection, _| Box::pin(async move {
                sqlx::query("CREATE TEMP TABLE indexer_state (key TEXT PRIMARY KEY, value TEXT NOT NULL, updated_at TIMESTAMPTZ)")
                    .execute(connection).await?;
                Ok(())
            }))
            .connect(&database_url)
            .await
            .expect("connect isolated health-clock test");
        let writer = super::PostgresWriter { pool };
        writer
            .update_checkpoint("last_success_at", "100")
            .await
            .unwrap();
        writer.update_live_tip(101, Some(true)).await.unwrap();
        assert!(writer
            .get_state("pending_work_since")
            .await
            .unwrap()
            .is_some());
        writer
            .update_checkpoint("pending_work_since", "123")
            .await
            .unwrap();
        writer.update_live_tip(102, Some(true)).await.unwrap();
        writer.update_live_tip(102, None).await.unwrap();
        let state = writer
            .get_states(&[
                "pending_work_since",
                "last_success_at",
                "last_seen_rpc_tip",
                "last_tip_check_at",
            ])
            .await
            .unwrap();
        assert_eq!(state["pending_work_since"], "123");
        assert_eq!(state["last_success_at"], "100");
        assert_eq!(state["last_seen_rpc_tip"], "102");
        assert!(state["last_tip_check_at"].parse::<u64>().unwrap() > 123);
        writer.update_live_tip(102, Some(false)).await.unwrap();
        assert!(writer
            .get_state("pending_work_since")
            .await
            .unwrap()
            .is_none());
        writer.update_live_tip(103, Some(true)).await.unwrap();
        assert_ne!(
            writer
                .get_state("pending_work_since")
                .await
                .unwrap()
                .as_deref(),
            Some("123")
        );
        assert_eq!(
            writer
                .get_state("last_success_at")
                .await
                .unwrap()
                .as_deref(),
            Some("100")
        );
        writer.pool.close().await;
    }

    #[test]
    fn address_lock_bucket_is_pinned_and_in_range() {
        use super::{address_lock_bucket, ADDRESS_LOCK_BUCKETS};
        // Pinned values: changing the mapping would let an old and a new
        // writer binary stop excluding each other, so it must be deliberate.
        assert_eq!(
            address_lock_bucket("tmXF5xr8pd4Rvr1WFCDWtjMeNkcUPvSMoNC"),
            5
        );
        assert_eq!(
            address_lock_bucket("t1Hsc1LR8yKnbbe3twRp88p6vFfC5t7DLbs"),
            638
        );
        assert_eq!(address_lock_bucket(""), 66);
        for index in 0..10_000 {
            let bucket = address_lock_bucket(&format!("tmBUCKET{index}"));
            assert!((0..ADDRESS_LOCK_BUCKETS as i32).contains(&bucket));
        }
    }

    #[test]
    fn address_lock_buckets_are_bounded_sorted_and_distinct() {
        use super::{address_lock_bucket, address_lock_buckets, ADDRESS_LOCK_BUCKETS};
        assert!(address_lock_buckets(&[]).is_empty());
        let one = address_lock_buckets(&["tmONE", "tmONE"]);
        assert_eq!(one, vec![address_lock_bucket("tmONE")]);

        // More distinct addresses than a 2 MB block can reference.
        let owned: Vec<String> = (0..60_000)
            .map(|index| format!("tmMAX{index:06}"))
            .collect();
        let addresses: Vec<&str> = owned.iter().map(String::as_str).collect();
        let buckets = address_lock_buckets(&addresses);
        assert!(buckets.len() <= ADDRESS_LOCK_BUCKETS as usize);
        assert_eq!(buckets.len(), ADDRESS_LOCK_BUCKETS as usize);
        assert!(buckets.windows(2).all(|pair| pair[0] < pair[1]));
        // Every address's bucket is in the locked set.
        for address in &addresses {
            assert!(buckets.binary_search(&address_lock_bucket(address)).is_ok());
        }
    }

    /// Regression for testnet block 4,668,279: locking far more addresses than
    /// PostgreSQL's shared lock table holds must succeed and take at most
    /// ADDRESS_LOCK_BUCKETS advisory locks.
    #[tokio::test]
    async fn address_locks_stay_bounded_for_any_address_count() {
        let Ok(database_url) = std::env::var("DATABASE_URL") else {
            eprintln!("Skipping bounded address-lock test: DATABASE_URL is not set");
            return;
        };
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .connect(&database_url)
            .await
            .expect("connect bounded-lock test");
        let writer = super::PostgresWriter { pool };
        let owned: Vec<String> = (0..60_000)
            .map(|index| format!("tmLOCK{index:06}"))
            .collect();
        let addresses: Vec<&str> = owned.iter().map(String::as_str).collect();
        let mut db_tx = writer.pool.begin().await.unwrap();
        writer
            .lock_addresses_for_write(&mut db_tx, &addresses)
            .await
            .expect("bounded address locks must not exhaust the lock table");
        let held: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM pg_locks WHERE locktype = 'advisory' AND pid = pg_backend_pid()",
        )
        .fetch_one(&mut *db_tx)
        .await
        .unwrap();
        assert!(held > 0);
        assert!(
            held <= super::ADDRESS_LOCK_BUCKETS as i64,
            "held {held} advisory locks"
        );
        db_tx.rollback().await.unwrap();
        writer.pool.close().await;
    }

    #[test]
    fn block_size_counts_the_transaction_count_prefix() {
        use super::serialized_block_size;
        // Mainnet 3,587,000: one 159-byte coinbase transaction.
        assert_eq!(serialized_block_size(159, 1), Some(1_647));
        // Mainnet 2,000,000: 44 transactions totalling 219,687 bytes; the
        // serialized block is 221,175 bytes.
        assert_eq!(serialized_block_size(219_687, 44), Some(221_175));
        // 253 or more transactions need a 3-byte CompactSize.
        assert_eq!(serialized_block_size(0, 252), Some(1_488));
        assert_eq!(serialized_block_size(0, 253), Some(1_490));
        assert_eq!(serialized_block_size(i32::MAX, 1), None);
    }

    fn coinbase_with(
        outputs: &[(i64, Option<&str>)],
        orchard_value_balance: i64,
    ) -> crate::models::Transaction {
        use crate::models::{TransparentInput, TransparentOutput};
        crate::models::Transaction {
            txid: "00".repeat(32),
            block_height: 3_644_760,
            block_hash: "11".repeat(32),
            version: 5,
            lock_time: 0,
            expiry_height: None,
            size: 200,
            vin_count: 1,
            vout_count: outputs.len() as u16,
            pq_input_count: 0,
            transparent_value_in: 0,
            transparent_value_out: outputs.iter().map(|(value, _)| value).sum(),
            joinsplit_count: 0,
            sapling_spends: 0,
            sapling_outputs: 0,
            orchard_actions: u16::from(orchard_value_balance != 0),
            ironwood_actions: 0,
            sapling_value_balance: 0,
            orchard_value_balance,
            ironwood_value_balance: 0,
            sprout_value_balance: 0,
            orchard_anchor: None,
            ironwood_anchor: None,
            v7_fee: None,
            zip233_amount: None,
            fee: None,
            vin: vec![TransparentInput {
                txid: "00".repeat(32),
                vout: u32::MAX,
                address: None,
                value: None,
                is_coinbase: true,
                script_sig: Some("03".to_owned()),
            }],
            vout: outputs
                .iter()
                .enumerate()
                .map(|(n, (value, address))| TransparentOutput {
                    n: n as u32,
                    value: *value,
                    address: address.map(str::to_owned),
                    script_type: "pubkeyhash".to_owned(),
                    script_pub_key: None,
                    pubkey_exposures: Vec::new(),
                })
                .collect(),
        }
    }

    const MINER: &str = "t1SqwRAAdSig6dE4EBPLonAait219VmkUjP";
    const POOL: &str = "t1MKn34KBa8Xh4g8qU8psibBXvURafphVn7";
    const MG: &str = "t1MkHnkxVjNpNbCrSs3AJ8J7ZSp6NTYiUcG";

    #[test]
    fn miner_is_the_largest_non_funding_output() {
        use super::coinbase_miner_address;
        // Mainnet 3,644,760: miner first, Major Grants second.
        let tx = coinbase_with(&[(41_739_799, Some(MINER)), (4_166_666, Some(MG))], 0);
        assert_eq!(
            coinbase_miner_address(&tx, Some(182_826)),
            Some(MINER.to_owned())
        );
        // Order does not matter.
        let tx = coinbase_with(&[(4_166_666, Some(MG)), (41_739_799, Some(MINER))], 0);
        assert_eq!(
            coinbase_miner_address(&tx, Some(182_826)),
            Some(MINER.to_owned())
        );
    }

    #[test]
    fn one_zatoshi_output_zero_to_a_pool_address_does_not_spoof_attribution() {
        use super::coinbase_miner_address;
        let tx = coinbase_with(
            &[
                (1, Some(POOL)),
                (4_166_666, Some(MG)),
                (41_739_798, Some(MINER)),
            ],
            0,
        );
        assert_eq!(
            coinbase_miner_address(&tx, Some(182_826)),
            Some(MINER.to_owned())
        );
        // Paying the pool tiny outputs while the reward goes shielded leaves
        // the block unknown instead of crediting the pool.
        let tx = coinbase_with(&[(1, Some(POOL)), (4_166_666, Some(MG))], -41_739_798);
        assert_eq!(coinbase_miner_address(&tx, None), None);
    }

    #[test]
    fn funding_streams_and_lockbox_disbursement_are_never_the_miner() {
        use super::{coinbase_miner_address, NON_MINER_COINBASE_RECIPIENTS};
        // Mainnet 3,612,419: shielded miner payout, only Major Grants is transparent.
        let tx = coinbase_with(&[(4_166_666, Some(MG))], -41_676_308);
        assert_eq!(coinbase_miner_address(&tx, Some(24_100)), None);
        // Mainnet 3,480,541: same with the earlier FPF/ZCG address.
        let tx = coinbase_with(
            &[(12_500_000, Some("t3cFfPt1Bcvgez9ZbMBFWeZsskxTkPzGCow"))],
            -125_176_925,
        );
        assert_eq!(coinbase_miner_address(&tx, None), None);
        // Mainnet 3,146,400: ten 7,875-ZEC lockbox disbursement outputs.
        let mut outputs = vec![
            (125_000_000, Some("t1at7nVNsv6taLRrNRvnQdtfLNRDfsGc3Ak")),
            (12_500_000, Some("t3cFfPt1Bcvgez9ZbMBFWeZsskxTkPzGCow")),
        ];
        outputs.extend(std::iter::repeat_n(
            (787_500_000_000, Some("t3ev37Q2uL1sfTsiJQJiWJoFzQpDhmnUwYo")),
            10,
        ));
        let tx = coinbase_with(&outputs, 0);
        assert_eq!(
            coinbase_miner_address(&tx, None),
            Some("t1at7nVNsv6taLRrNRvnQdtfLNRDfsGc3Ak".to_owned())
        );
        for address in NON_MINER_COINBASE_RECIPIENTS {
            let tx = coinbase_with(&[(100, Some(address))], 0);
            assert_eq!(coinbase_miner_address(&tx, None), None, "{address}");
        }
    }

    #[test]
    fn split_unaddressed_or_underclaimed_payouts_stay_unknown() {
        use super::coinbase_miner_address;
        // Three equal payouts: none carries half of the reward.
        let tx = coinbase_with(
            &[
                (10, Some(MINER)),
                (10, Some(POOL)),
                (10, Some("t1at7nVNsv6taLRrNRvnQdtfLNRDfsGc3Ak")),
            ],
            0,
        );
        assert_eq!(coinbase_miner_address(&tx, None), None);
        // Largest output has no address (nonstandard script).
        let tx = coinbase_with(&[(40_000_000, None), (100, Some(POOL))], 0);
        assert_eq!(coinbase_miner_address(&tx, None), None);
        // Exactly half is enough; ties go to the lower output index.
        let tx = coinbase_with(&[(50, Some(MINER)), (50, Some(POOL))], 0);
        assert_eq!(coinbase_miner_address(&tx, None), Some(MINER.to_owned()));
        // Known fees floor the denominator when the coinbase claims less.
        let tx = coinbase_with(&[(1, Some(POOL))], 0);
        assert_eq!(coinbase_miner_address(&tx, Some(10_000)), None);
        // A non-coinbase transaction never yields a miner.
        let mut tx = coinbase_with(&[(100, Some(MINER))], 0);
        tx.vin[0].is_coinbase = false;
        assert_eq!(coinbase_miner_address(&tx, None), None);
    }

    #[test]
    fn spent_metadata_uses_spending_block_time() {
        let source = include_str!("postgres.rs");
        assert!(source.contains("to_timestamp(spender.block_time) AT TIME ZONE 'UTC'"));
    }

    #[test]
    fn replay_resets_activity_and_deletes_removed_owners() {
        let source = include_str!("postgres.rs");
        assert!(source.contains("DELETE FROM address_transactions WHERE txid = ANY($1)"));
        assert!(source.contains("DELETE FROM addresses summary"));
    }
}

#[cfg(test)]
mod address_type_tests {
    use super::{address_type_for, address_type_sql};

    #[test]
    fn bonsai_addresses_are_post_quantum_and_others_transparent() {
        for address in ["tu1qqqq", "tutest1qqqq", "turegtest1qqqq"] {
            assert_eq!(address_type_for(address), "post_quantum", "{address}");
        }
        for address in ["t1abc", "t3abc", "tmabc", "t2abc", "tex1abc"] {
            assert_eq!(address_type_for(address), "transparent", "{address}");
        }
    }

    #[test]
    fn sql_case_names_the_same_prefixes() {
        let sql = address_type_sql("a.address");
        for prefix in ["tu1", "tutest1", "turegtest1"] {
            assert!(
                sql.contains(&format!("a.address LIKE '{prefix}%'")),
                "{sql}"
            );
        }
        assert!(!sql.contains("{col}"));
    }
}
