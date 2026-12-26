//! Integration tests against a real PostgreSQL instance.
//!
//! Requires `DATABASE_URL` to point at a disposable database with the
//! schema from `schema/postgres.sql` applied (CI provides this via a
//! service container; see .github/workflows/ci.yml). Never point this at
//! a database containing real chain data — these tests delete rows in the
//! height ranges they use.
//!
//! Each test uses a distinct, non-overlapping height range and address
//! prefix so tests can run concurrently (`cargo test` default) without
//! interfering with each other, and are safe to re-run.
//!
//! This lives inside the crate (not `tests/`) because cipherscan-indexer
//! is a bin-only crate: several `commands::*` helpers are `pub(crate)`,
//! so a separate `tests/` integration crate (which would need a `[lib]`
//! target) could not see them without a much larger, riskier refactor.
//! Gated `#[cfg(test)]` via the `mod` declaration in main.rs.

use crate::db::{ParsedBlockHeader, PostgresWriter};
use crate::models::{Transaction, TransparentInput, TransparentOutput};
use sqlx::postgres::PgPoolOptions;
use sqlx::PgPool;

/// Rollback removes every height at or above the fork, so rollback tests must
/// not run while another one has rows in the database.
static ROLLBACK_TESTS: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

async fn test_pool() -> PgPool {
    let url = std::env::var("DATABASE_URL")
        .expect("DATABASE_URL must be set to a disposable test database");
    PgPoolOptions::new()
        .max_connections(10)
        .connect(&url)
        .await
        .expect("failed to connect to test database")
}

async fn writer() -> PostgresWriter {
    let url = std::env::var("DATABASE_URL").expect("DATABASE_URL must be set");
    PostgresWriter::connect(&url)
        .await
        .expect("failed to connect PostgresWriter")
}

/// Deletes any rows left over from a previous run in `[from, to]`, and
/// removes the address summaries for `addresses` so each test starts clean.
async fn cleanup(pool: &PgPool, from: u32, to: u32, addresses: &[&str]) {
    sqlx::query("DELETE FROM blocks WHERE height BETWEEN $1 AND $2")
        .bind(from as i64)
        .bind(to as i64)
        .execute(pool)
        .await
        .unwrap();
    sqlx::query("DELETE FROM transactions WHERE block_height BETWEEN $1 AND $2")
        .bind(from as i64)
        .bind(to as i64)
        .execute(pool)
        .await
        .unwrap();
    sqlx::query("DELETE FROM address_transactions WHERE block_height BETWEEN $1 AND $2")
        .bind(from as i64)
        .bind(to as i64)
        .execute(pool)
        .await
        .unwrap();
    sqlx::query("DELETE FROM addresses WHERE address = ANY($1)")
        .bind(addresses)
        .execute(pool)
        .await
        .unwrap();
    sqlx::query("DELETE FROM orphaned_blocks WHERE height BETWEEN $1 AND $2")
        .bind(from as i64)
        .bind(to as i64)
        .execute(pool)
        .await
        .unwrap();
    sqlx::query("DELETE FROM fork_events WHERE fork_height BETWEEN $1 AND $2")
        .bind(from as i64)
        .bind(to as i64)
        .execute(pool)
        .await
        .unwrap();
}

fn header(time: u64) -> ParsedBlockHeader {
    ParsedBlockHeader {
        version: 4,
        previous_block_hash: "00".repeat(32),
        merkle_root: "11".repeat(32),
        block_commitments: "44".repeat(32),
        final_sapling_root: Some("22".repeat(32)),
        final_orchard_root: None,
        final_ironwood_root: None,
        time,
        bits: "1d00ffff".to_string(),
        difficulty: 1.0,
        nonce: "33".repeat(32),
        solution: "".to_string(),
    }
}

fn coinbase_tx(txid: &str, height: u32, block_hash: &str, miner: &str, reward: i64) -> Transaction {
    Transaction {
        txid: txid.to_string(),
        block_height: height,
        block_hash: block_hash.to_string(),
        version: 4,
        lock_time: 0,
        expiry_height: None,
        size: 100,
        vin_count: 1,
        vout_count: 1,
        pq_input_count: 0,
        transparent_value_in: 0,
        transparent_value_out: reward,
        joinsplit_count: 0,
        sapling_spends: 0,
        sapling_outputs: 0,
        orchard_actions: 0,
        ironwood_actions: 0,
        sapling_value_balance: 0,
        orchard_value_balance: 0,
        ironwood_value_balance: 0,
        sprout_value_balance: 0,
        orchard_anchor: None,
        ironwood_anchor: None,
        v7_fee: None,
        zip233_amount: None,
        fee: None,
        vin: vec![TransparentInput {
            txid: "00".repeat(32),
            vout: 0xffffffff,
            address: None,
            value: None,
            is_coinbase: true,
            script_sig: None,
        }],
        vout: vec![TransparentOutput {
            n: 0,
            value: reward,
            address: Some(miner.to_string()),
            script_type: "pubkeyhash".to_string(),
            script_pub_key: None,
            pubkey_exposures: vec![],
        }],
    }
}

async fn address_row(pool: &PgPool, address: &str) -> Option<(i64, i64, i64, i32)> {
    sqlx::query_as::<_, (i64, i64, i64, i32)>(
        "SELECT balance, total_received, total_sent, tx_count FROM addresses WHERE address = $1",
    )
    .bind(address)
    .fetch_optional(pool)
    .await
    .unwrap()
}

/// Test 1: replay idempotency. Indexing a block, then indexing the exact
/// same block again (the `is_replay` path, e.g. after a crash-and-resume),
/// must converge to identical address-summary state, not double-apply.
#[tokio::test]
async fn replay_idempotency_converges_to_identical_state() {
    let pool = test_pool().await;
    let w = writer().await;
    let (from, to) = (90_000_001u32, 90_000_001u32);
    let miner = "tTEST1replayminer00000000000000000";
    cleanup(&pool, from, to, &[miner]).await;

    let hash = "aa".repeat(32);
    let tx = coinbase_tx(&"cb".repeat(32), from, &hash, miner, 625_000_000);

    w.batch_insert_with_header_and_flows(
        from,
        &hash,
        1_700_000_000,
        std::slice::from_ref(&tx),
        &[],
        &header(1_700_000_000),
    )
    .await
    .expect("first index failed");
    let after_first = address_row(&pool, miner)
        .await
        .expect("address missing after first index");

    // Replay the SAME block (is_replay = true, since the blocks row already exists).
    w.batch_insert_with_header_and_flows(
        from,
        &hash,
        1_700_000_000,
        &[tx],
        &[],
        &header(1_700_000_000),
    )
    .await
    .expect("replay index failed");
    let after_replay = address_row(&pool, miner)
        .await
        .expect("address missing after replay");

    assert_eq!(
        after_first, after_replay,
        "replaying an already-indexed block must not change address summary state"
    );
    assert_eq!(
        after_replay.0, 625_000_000,
        "balance should equal the single coinbase reward"
    );
    assert_eq!(
        after_replay.3, 1,
        "tx_count must not double-count on replay"
    );

    cleanup(&pool, from, to, &[miner]).await;
}

/// Test 2: the lost-update race this session's fix closes. A REPLAY (full
/// recompute) on one height and a NEW-BLOCK delta on a different height,
/// both touching the SAME address concurrently, must not lose either
/// side's contribution — this is exactly the F1 race from 2026-08-15.
#[tokio::test]
async fn concurrent_replay_and_new_block_do_not_lose_updates() {
    let pool = test_pool().await;
    let (from, to) = (90_000_100u32, 90_000_101u32);
    let shared_addr = "tTEST2sharedaddr0000000000000000000";
    cleanup(&pool, from, to, &[shared_addr]).await;

    let hash1 = "bb".repeat(32);
    let hash2 = "cc".repeat(32);
    let tx1 = coinbase_tx(&"c1".repeat(32), from, &hash1, shared_addr, 100_000_000);
    let tx2 = coinbase_tx(&"c2".repeat(32), to, &hash2, shared_addr, 200_000_000);

    // Index height `from` first and normally (this is what makes the second
    // call to batch_insert_with_header_and_flows(from, ...) below a REPLAY).
    let w0 = writer().await;
    w0.batch_insert_with_header_and_flows(
        from,
        &hash1,
        1_700_000_100,
        std::slice::from_ref(&tx1),
        &[],
        &header(1_700_000_100),
    )
    .await
    .expect("seed index failed");

    // Now race: replay height `from` (full recompute) concurrently with a
    // genuinely new block at height `to` (delta apply), both touching
    // `shared_addr`, on two independent connections/writers.
    let w_replay = writer().await;
    let w_new = writer().await;
    let tx1_replay = tx1.clone();
    let replay_fut = tokio::spawn(async move {
        w_replay
            .batch_insert_with_header_and_flows(
                from,
                &hash1,
                1_700_000_100,
                &[tx1_replay],
                &[],
                &header(1_700_000_100),
            )
            .await
    });
    let new_fut = tokio::spawn(async move {
        w_new
            .batch_insert_with_header_and_flows(
                to,
                &hash2,
                1_700_000_160,
                &[tx2],
                &[],
                &header(1_700_000_160),
            )
            .await
    });

    let (replay_res, new_res) = tokio::join!(replay_fut, new_fut);
    replay_res.unwrap().expect("replay failed");
    new_res.unwrap().expect("new-block index failed");

    let final_state = address_row(&pool, shared_addr)
        .await
        .expect("address missing");
    assert_eq!(
        final_state.0, 300_000_000,
        "both blocks' rewards must be reflected in balance — a lost update would show only 100_000_000 or 200_000_000"
    );
    assert_eq!(
        final_state.1, 300_000_000,
        "total_received must include both blocks"
    );
    assert_eq!(
        final_state.3, 2,
        "tx_count must reflect both blocks' coinbase txs"
    );

    cleanup(&pool, from, to, &[shared_addr]).await;
}

/// Test 3: two new blocks touching DIFFERENT addresses must both complete
/// correctly when run concurrently (the per-address advisory lock must not
/// degrade into a global lock). Companion to the 2026-08-15 performance
/// incident where an earlier version of the F1 fix made every block slow;
/// this asserts correctness under concurrency, the same property that
/// incident's design also satisfied — performance itself is guarded by
/// the fix commit's design note, not a timing assertion here (which would
/// be flaky in CI).
#[tokio::test]
async fn disjoint_addresses_both_update_correctly_when_concurrent() {
    let pool = test_pool().await;
    let (from, to) = (90_000_200u32, 90_000_201u32);
    let addr_a = "tTEST3addrA00000000000000000000000";
    let addr_b = "tTEST3addrB00000000000000000000000";
    cleanup(&pool, from, to, &[addr_a, addr_b]).await;

    let hash_a = "dd".repeat(32);
    let hash_b = "ee".repeat(32);
    let tx_a = coinbase_tx(&"a1".repeat(32), from, &hash_a, addr_a, 111_000_000);
    let tx_b = coinbase_tx(&"b1".repeat(32), to, &hash_b, addr_b, 222_000_000);

    let w_a = writer().await;
    let w_b = writer().await;
    let fut_a = tokio::spawn(async move {
        w_a.batch_insert_with_header_and_flows(
            from,
            &hash_a,
            1_700_000_200,
            &[tx_a],
            &[],
            &header(1_700_000_200),
        )
        .await
    });
    let fut_b = tokio::spawn(async move {
        w_b.batch_insert_with_header_and_flows(
            to,
            &hash_b,
            1_700_000_260,
            &[tx_b],
            &[],
            &header(1_700_000_260),
        )
        .await
    });
    let (res_a, res_b) = tokio::join!(fut_a, fut_b);
    res_a.unwrap().expect("addr_a index failed");
    res_b.unwrap().expect("addr_b index failed");

    assert_eq!(address_row(&pool, addr_a).await.unwrap().0, 111_000_000);
    assert_eq!(address_row(&pool, addr_b).await.unwrap().0, 222_000_000);

    cleanup(&pool, from, to, &[addr_a, addr_b]).await;
}

/// Test 4: reorg rollback correctness. After rolling back to a fork height,
/// no rows above the fork remain, the touched address summary is recomputed
/// from the surviving ledger only, and the block is archived to
/// orphaned_blocks.
#[tokio::test]
async fn reorg_rollback_removes_orphaned_rows_and_recomputes_summary() {
    let _serial = ROLLBACK_TESTS.lock().await;
    let pool = test_pool().await;
    let w = writer().await;
    let (from, to) = (90_000_300u32, 90_000_302u32);
    let miner = "tTEST4reorgminer0000000000000000000";
    cleanup(&pool, from, to, &[miner]).await;

    for h in from..=to {
        let hash = format!("{:02x}", h % 256).repeat(32);
        let tx = coinbase_tx(
            &format!("{:02x}", h % 256).repeat(32),
            h,
            &hash,
            miner,
            50_000_000,
        );
        w.batch_insert_with_header_and_flows(
            h,
            &hash,
            1_700_000_300 + (h - from) as u64 * 60,
            &[tx],
            &[],
            &header(1_700_000_300),
        )
        .await
        .unwrap_or_else(|e| panic!("seed index at {} failed: {}", h, e));
    }
    let before_rollback = address_row(&pool, miner).await.unwrap();
    assert_eq!(
        before_rollback.0, 150_000_000,
        "3 blocks x 50_000_000 reward"
    );

    let fork_height = from + 1; // roll back the last 2 blocks (from+1, from+2)
    let rolled_back = w
        .rollback_from_height(fork_height, "integration-test reorg")
        .await
        .expect("rollback failed");
    assert_eq!(rolled_back, 2, "should roll back exactly 2 blocks");

    let remaining: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM blocks WHERE height >= $1")
        .bind(fork_height as i64)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(
        remaining, 0,
        "no block rows at/above the fork height may remain"
    );

    let orphaned: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM orphaned_blocks WHERE height >= $1")
            .bind(fork_height as i64)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(
        orphaned, 2,
        "rolled-back blocks must be archived to orphaned_blocks"
    );

    let after_rollback = address_row(&pool, miner).await.unwrap();
    assert_eq!(
        after_rollback.0, 50_000_000,
        "address summary must be recomputed from the surviving ledger only (1 remaining block)"
    );

    cleanup(&pool, from, to, &[miner]).await;
}

/// Test 5: crash-safety semantics of the checkpoint helpers. A checkpoint
/// must never report progress beyond what was actually recorded, and
/// resuming from a checkpoint must be safe to call repeatedly (idempotent
/// key/value upsert) — modeling "indexer crashes after committing a block
/// but before advancing the checkpoint, then resumes".
#[tokio::test]
async fn checkpoint_never_exceeds_last_recorded_value_and_upsert_is_idempotent() {
    let w = writer().await;

    w.update_checkpoint("integration_test_checkpoint", "12345")
        .await
        .expect("first checkpoint write failed");
    let first = w
        .get_checkpoint_key("integration_test_checkpoint")
        .await
        .expect("read failed")
        .expect("checkpoint missing after write");
    assert_eq!(first, 12345);

    // Simulate a crash between block commit and checkpoint advance: the
    // checkpoint must still read the OLD value until explicitly advanced.
    let unchanged = w
        .get_checkpoint_key("integration_test_checkpoint")
        .await
        .expect("read failed")
        .expect("checkpoint missing");
    assert_eq!(unchanged, 12345, "checkpoint must not advance on its own");

    // Resume: advance it, and confirm repeated identical writes are safe (idempotent).
    w.update_checkpoint("integration_test_checkpoint", "12346")
        .await
        .expect("second checkpoint write failed");
    w.update_checkpoint("integration_test_checkpoint", "12346")
        .await
        .expect("idempotent re-write failed");
    let advanced = w
        .get_checkpoint_key("integration_test_checkpoint")
        .await
        .expect("read failed")
        .expect("checkpoint missing");
    assert_eq!(advanced, 12346);
}

/// Test 6: `has_shielded_data` is populated correctly on insert (not left
/// at its schema default of false) for a transaction with shielded
/// activity — a regression test for the F4 fix (previously always false,
/// only read during reorg archival, so a stale `false` was silent).
#[tokio::test]
async fn has_shielded_data_reflects_actual_shielded_activity() {
    let pool = test_pool().await;
    let w = writer().await;
    let (from, to) = (90_000_400u32, 90_000_400u32);
    let miner = "tTEST6shieldedminer000000000000000";
    cleanup(&pool, from, to, &[miner]).await;

    let hash = "ff".repeat(32);
    let mut shielded_tx = coinbase_tx(&"9a".repeat(32), from, &hash, miner, 1_000_000);
    shielded_tx.txid = "9b".repeat(32);
    shielded_tx.orchard_actions = 2;

    w.batch_insert_with_header_and_flows(
        from,
        &hash,
        1_700_000_400,
        &[shielded_tx.clone()],
        &[],
        &header(1_700_000_400),
    )
    .await
    .expect("index failed");

    let has_shielded: bool =
        sqlx::query_scalar("SELECT has_shielded_data FROM transactions WHERE txid = $1")
            .bind(&shielded_tx.txid)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert!(
        has_shielded,
        "tx with orchard_actions > 0 must have has_shielded_data = true"
    );

    cleanup(&pool, from, to, &[miner]).await;
}

/// Collector timestamps remain immutable across polls, replay and archival.
#[tokio::test]
async fn first_observation_and_raw_orphan_evidence_survive_rollback() {
    let _serial = ROLLBACK_TESTS.lock().await;
    let pool = test_pool().await;
    let w = writer().await;
    let height = 90_001_000u32;
    let hash = "ed".repeat(32);
    let miner = "tTESTobservationminer0000000000000";
    cleanup(&pool, height, height, &[miner]).await;
    sqlx::query("DELETE FROM block_observations WHERE hash=$1")
        .bind(&hash)
        .execute(&pool)
        .await
        .unwrap();
    let first_ms = 1_790_152_000_123i64;
    crate::db::observations::record_observation(&pool, &hash, height as i64, first_ms)
        .await
        .unwrap();
    crate::db::observations::record_observation(&pool, &hash, height as i64, first_ms + 1000)
        .await
        .unwrap();
    sqlx::query("DELETE FROM node_accounting_observations WHERE hash=$1")
        .bind(&hash)
        .execute(&pool)
        .await
        .unwrap();
    let info = serde_json::json!({"blocks":height, "bestblockhash":hash,
        "chain":"test", "nsmValueBalanceZat":-9_007_199_254_740_993_i64,
        "chainSupply":{"chainValueZat":123,"monitored":true},
        "valuePools":[{"id":"ironwood", "chainValueZat":100,"monitored":true}, {"id":"sapling","chainValueZat":0,"monitored":false}]});
    crate::db::observations::record_accounting(&pool, &info, None, first_ms)
        .await
        .unwrap();
    let mut changed = info.clone();
    changed["nsmValueBalanceZat"] = serde_json::json!(0);
    crate::db::observations::record_accounting(&pool, &changed, None, first_ms + 1000)
        .await
        .unwrap();
    let tx = coinbase_tx(&"ee".repeat(32), height, &hash, miner, 50_000_000);
    w.batch_insert_with_header_and_flows(
        height,
        &hash,
        1_790_151_999,
        &[tx],
        &[],
        &header(1_790_151_999),
    )
    .await
    .unwrap();
    // An earlier lightweight external report must be enriched, not block archival.
    sqlx::query("INSERT INTO orphaned_blocks(height, hash, source) VALUES ($1,$2,'external')")
        .bind(height as i64)
        .bind(&hash)
        .execute(&pool)
        .await
        .unwrap();
    w.rollback_from_height_with_raw(
        height,
        "observation archive regression",
        &[(hash.clone(), "aabbccdd".into())],
    )
    .await
    .unwrap();
    let observed: i64 = sqlx::query_scalar("SELECT (EXTRACT(EPOCH FROM first_seen_at)*1000)::bigint FROM block_observations WHERE hash=$1")
        .bind(&hash).fetch_one(&pool).await.unwrap();
    assert_eq!(observed, first_ms);
    let balance: i64 = sqlx::query_scalar(
        "SELECT nsm_balance_zat FROM node_accounting_observations WHERE hash=$1",
    )
    .bind(&hash)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(balance, -9_007_199_254_740_993_i64);
    let pools: serde_json::Value = sqlx::query_scalar(
        "SELECT pool_balances_zat FROM node_accounting_observations WHERE hash=$1",
    )
    .bind(&hash)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(pools["ironwood"], "100");
    assert!(
        pools["sapling"].is_null(),
        "unmonitored balances must remain unavailable"
    );
    let canonical: i64 = sqlx::query_scalar("SELECT count(*) FROM node_accounting_observations a JOIN blocks b ON b.hash=a.hash AND b.height=a.height WHERE a.hash=$1")
        .bind(&hash).fetch_one(&pool).await.unwrap();
    assert_eq!(
        canonical, 0,
        "orphan reserve observations must not enter canonical charts"
    );
    sqlx::query("DELETE FROM node_accounting_observations WHERE hash=$1")
        .bind(&hash)
        .execute(&pool)
        .await
        .unwrap();
    let archive: (String, i32, String, String) = sqlx::query_as(
        "SELECT raw_hex, transaction_count, block_metadata->>'hash', source FROM orphaned_blocks WHERE hash=$1")
        .bind(&hash).fetch_one(&pool).await.unwrap();
    assert_eq!(
        archive,
        ("aabbccdd".into(), 1, hash.clone(), "indexer".into())
    );
    let tx_count: i64 =
        sqlx::query_scalar("SELECT count(*) FROM orphaned_transactions WHERE block_hash=$1")
            .bind(&hash)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(tx_count, 1);
    cleanup(&pool, height, height, &[miner]).await;
    sqlx::query("DELETE FROM block_observations WHERE hash=$1")
        .bind(&hash)
        .execute(&pool)
        .await
        .unwrap();
}

/// A reorg at the node's full rollback limit must commit as one transaction and
/// leave the surviving block and its address summary intact.
#[tokio::test]
async fn rollback_at_the_node_limit_archives_every_orphaned_block() {
    let _serial = ROLLBACK_TESTS.lock().await;
    const DEPTH: u32 = 1000;
    let pool = test_pool().await;
    let w = writer().await;
    let base = 90_100_000u32;
    let (fork, tip) = (base + 1, base + DEPTH);
    let miner = "tTEST1deepreorgminer00000000000000";
    let block_hash = |height: u32| format!("{height:064x}");
    let txid = |height: u32| format!("cb{height:062x}");
    let hashes: Vec<String> = (base..=tip).map(block_hash).collect();
    let txids: Vec<String> = (base..=tip).map(txid).collect();
    let clear_archives = || async {
        for sql in [
            "DELETE FROM orphaned_transaction_inputs WHERE block_hash = ANY($1)",
            "DELETE FROM orphaned_transaction_outputs WHERE block_hash = ANY($1)",
            "DELETE FROM orphaned_transactions WHERE block_hash = ANY($1)",
        ] {
            sqlx::query(sql).bind(&hashes).execute(&pool).await.unwrap();
        }
    };
    clear_archives().await;
    cleanup(&pool, base, tip, &[miner]).await;
    for sql in [
        "DELETE FROM transaction_outputs WHERE txid = ANY($1)",
        "DELETE FROM transaction_inputs WHERE txid = ANY($1)",
    ] {
        sqlx::query(sql).bind(&txids).execute(&pool).await.unwrap();
    }

    const REWARD: i64 = 26_041_666;
    for height in base..=tip {
        let hash = block_hash(height);
        let time = 1_800_000_000 + u64::from(height - base) * 25;
        let tx = coinbase_tx(&txid(height), height, &hash, miner, REWARD);
        w.batch_insert_with_header_and_flows(height, &hash, time, &[tx], &[], &header(time))
            .await
            .expect("insert failed");
    }

    // Partial evidence is the expected shape once the capture budget is reached.
    let raw: Vec<(String, String)> = (fork..fork + 10)
        .map(|height| (block_hash(height), "aabbccdd".to_string()))
        .collect();
    let started = std::time::Instant::now();
    let rolled_back = w
        .rollback_from_height_with_raw(fork, "deep reorg regression", &raw)
        .await
        .expect("rollback failed");
    println!(
        "rolled back {rolled_back} blocks in {} ms",
        started.elapsed().as_millis()
    );
    assert_eq!(rolled_back, DEPTH);

    let count = |sql: &'static str| {
        let pool = pool.clone();
        async move {
            sqlx::query_scalar::<_, i64>(sql)
                .bind(i64::from(base))
                .bind(i64::from(tip))
                .fetch_one(&pool)
                .await
                .unwrap()
        }
    };
    assert_eq!(
        count("SELECT count(*) FROM blocks WHERE height BETWEEN $1 AND $2").await,
        1
    );
    assert_eq!(
        count("SELECT count(*) FROM transactions WHERE block_height BETWEEN $1 AND $2").await,
        1
    );
    assert_eq!(
        count("SELECT count(*) FROM orphaned_blocks WHERE height BETWEEN $1 AND $2").await,
        i64::from(DEPTH)
    );
    assert_eq!(
        count("SELECT count(*) FROM orphaned_blocks WHERE height BETWEEN $1 AND $2 AND raw_hex IS NOT NULL").await,
        10
    );
    assert_eq!(
        count("SELECT count(*) FROM orphaned_transactions WHERE block_height BETWEEN $1 AND $2")
            .await,
        i64::from(DEPTH)
    );
    let depth: i32 = sqlx::query_scalar("SELECT depth FROM fork_events WHERE fork_height = $1")
        .bind(i64::from(fork))
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(depth, DEPTH as i32);
    assert_eq!(
        address_row(&pool, miner).await,
        Some((REWARD, REWARD, 0, 1)),
        "the surviving block alone must remain in the address summary"
    );

    clear_archives().await;
    cleanup(&pool, base, tip, &[miner]).await;
}

/// Observer-only orphan archive (migration 045): a real mainnet block captured
/// by observers loses to a different canonical hash at its height.
#[tokio::test]
async fn observer_orphan_archive_is_idempotent_and_never_touches_node_archives() {
    use crate::config::Network;
    use crate::db::observer_orphans::{
        archive_pass, external_prevouts, parse_captured_block, ArchiveOptions,
    };
    let _serial = ROLLBACK_TESTS.lock().await;
    let pool = test_pool().await;
    let w = writer().await;
    let rows: Vec<serde_json::Value> =
        serde_json::from_str(include_str!("../tests/fixtures/parser-blocks.json")).unwrap();
    let fixture = rows
        .iter()
        .find(|r| r["network"] == "mainnet" && r["height"] == 3_428_142)
        .unwrap();
    let height = 3_428_142u32;
    let hash = fixture["hash"].as_str().unwrap().to_owned();
    let raw = hex::decode(fixture["hex"].as_str().unwrap()).unwrap();
    let parsed = parse_captured_block(&raw, &hash, height, Network::Mainnet).unwrap();
    let (seed_txid, seed_vout) = external_prevouts(&parsed.transactions)[0].clone();
    let canonical = "ab".repeat(32);
    let miner = "tTESTobserverorphanminer000000000";

    let reset = || async {
        sqlx::query("DELETE FROM observer_orphan_blocks WHERE hash = $1")
            .bind(&hash)
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("DELETE FROM captured_blocks WHERE hash = $1")
            .bind(&hash)
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("DELETE FROM transaction_outputs WHERE txid = $1")
            .bind(&seed_txid)
            .execute(&pool)
            .await
            .unwrap();
        cleanup(&pool, height - 1, height, &[miner, "t1TESTseededprevout"]).await;
    };
    reset().await;

    let tx = coinbase_tx(&"ac".repeat(32), height, &canonical, miner, 50_000_000);
    w.batch_insert_with_header_and_flows(
        height,
        &canonical,
        1_700_000_000,
        &[tx],
        &[],
        &header(1_700_000_000),
    )
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO captured_blocks (hash,network,height,previous_block_hash,timestamp,first_seen_at,raw_block) \
         VALUES ($1,'mainnet',$2,$3,$4,now(),$5)",
    )
    .bind(&hash)
    .bind(height as i64)
    .bind(&parsed.header.previous_block_hash)
    .bind(parsed.header.time as i64)
    .bind(&raw)
    .execute(&pool)
    .await
    .unwrap();
    // One prevout is known canonically (written by the indexer's own path);
    // exact integer zatoshis must carry over.
    let seed_value = 9_007_199_254_740_993i64;
    let mut parent = coinbase_tx(&seed_txid, height - 1, &"ad".repeat(32), miner, 0);
    parent.vout = (0..=seed_vout)
        .map(|n| TransparentOutput {
            n,
            value: if n == seed_vout { seed_value } else { 0 },
            address: Some(
                if n == seed_vout {
                    "t1TESTseededprevout"
                } else {
                    miner
                }
                .to_string(),
            ),
            script_type: "pubkeyhash".to_string(),
            script_pub_key: None,
            pubkey_exposures: vec![],
        })
        .collect();
    parent.vout_count = parent.vout.len() as u16;
    parent.transparent_value_out = seed_value;
    w.batch_insert_with_header_and_flows(
        height - 1,
        &"ad".repeat(32),
        1_699_999_000,
        &[parent],
        &[],
        &header(1_699_999_000),
    )
    .await
    .unwrap();

    let counts = || async {
        let row: (i64, i64, i64, i64, i64) = sqlx::query_as(
            "SELECT (SELECT count(*) FROM observer_orphan_blocks WHERE hash=$1),
                    (SELECT count(*) FROM observer_orphan_transactions WHERE block_hash=$1),
                    (SELECT count(*) FROM observer_orphan_transaction_inputs WHERE block_hash=$1),
                    (SELECT count(*) FROM observer_orphan_transaction_outputs WHERE block_hash=$1),
                    (SELECT count(*) FROM orphaned_blocks WHERE hash=$1)
                  + (SELECT count(*) FROM orphaned_transactions WHERE block_hash=$1)",
        )
        .bind(&hash)
        .fetch_one(&pool)
        .await
        .unwrap();
        row
    };
    let options = ArchiveOptions {
        dry_run: true,
        limit: 1_000,
        rearchive: false,
    };
    let dry = archive_pass(&pool, Network::Mainnet, options)
        .await
        .unwrap();
    assert!(dry.candidates >= 1 && dry.archived >= 1);
    assert_eq!(counts().await, (0, 0, 0, 0, 0), "dry run writes nothing");

    let first = archive_pass(
        &pool,
        Network::Mainnet,
        ArchiveOptions {
            dry_run: false,
            ..options
        },
    )
    .await
    .unwrap();
    assert_eq!(first.failed, 0);
    let inputs: i64 = parsed
        .transactions
        .iter()
        .flat_map(|t| &t.vin)
        .filter(|i| !i.is_coinbase)
        .count() as i64;
    let outputs: i64 = parsed
        .transactions
        .iter()
        .map(|t| t.vout.len() as i64)
        .sum();
    let expected = (1, parsed.transactions.len() as i64, inputs, outputs, 0);
    assert_eq!(counts().await, expected);

    let block: (String, i32, i32, String, bool, Option<i64>) = sqlx::query_as(
        "SELECT canonical_hash, size, transaction_count, source,
                block_metadata->'final_sapling_root' = 'null'::jsonb,
                (block_metadata->>'total_fees')::bigint
         FROM observer_orphan_blocks WHERE hash=$1",
    )
    .bind(&hash)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(block.0, canonical);
    assert_eq!(block.1 as usize, raw.len());
    assert_eq!(block.2 as usize, parsed.transactions.len());
    assert_eq!(block.3, "observer");
    assert!(block.4);
    let seeded: (Option<i64>, Option<String>) = sqlx::query_as(
        "SELECT value, address FROM observer_orphan_transaction_inputs
         WHERE block_hash=$1 AND prev_txid=$2 AND prev_vout=$3",
    )
    .bind(&hash)
    .bind(&seed_txid)
    .bind(seed_vout as i32)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        seeded,
        (
            Some(9_007_199_254_740_993),
            Some("t1TESTseededprevout".into())
        )
    );
    // Every other external prevout is unknown here: values and fees stay NULL.
    let (null_values, unresolved, null_fee_txs): (i64, i32, i64) = sqlx::query_as(
        "SELECT (SELECT count(*) FROM observer_orphan_transaction_inputs WHERE block_hash=$1 AND value IS NULL),
                (SELECT unresolved_inputs FROM observer_orphan_blocks WHERE hash=$1),
                (SELECT count(*) FROM observer_orphan_transactions
                  WHERE block_hash=$1 AND NOT is_coinbase AND fee IS NULL AND total_input IS NULL)",
    )
    .bind(&hash)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(null_values, unresolved as i64);
    assert!(unresolved > 0 && null_fee_txs > 0);
    assert_eq!(
        block.5, None,
        "a block with an unknown fee has no fee total"
    );

    // Idempotent: nothing left to do, and a forced rebuild leaves identical rows.
    let again = archive_pass(
        &pool,
        Network::Mainnet,
        ArchiveOptions {
            dry_run: false,
            ..options
        },
    )
    .await
    .unwrap();
    assert_eq!(again.archived, 0);
    let rebuilt = archive_pass(
        &pool,
        Network::Mainnet,
        ArchiveOptions {
            dry_run: false,
            rearchive: true,
            ..options
        },
    )
    .await
    .unwrap();
    assert!(rebuilt.archived >= 1);
    assert_eq!(counts().await, expected);

    // Once the node archives the hash itself (a real reorg), the observer copy
    // goes and the node row is untouched.
    sqlx::query("INSERT INTO orphaned_blocks (height, hash, source) VALUES ($1,$2,'indexer')")
        .bind(height as i64)
        .bind(&hash)
        .execute(&pool)
        .await
        .unwrap();
    let stale = archive_pass(
        &pool,
        Network::Mainnet,
        ArchiveOptions {
            dry_run: false,
            ..options
        },
    )
    .await
    .unwrap();
    assert!(stale.stale_archives >= 1);
    assert_eq!(counts().await, (0, 0, 0, 0, 1));
    let source: String = sqlx::query_scalar("SELECT source FROM orphaned_blocks WHERE hash=$1")
        .bind(&hash)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(source, "indexer");

    reset().await;
}

async fn stored_roots(
    pool: &PgPool,
    height: u32,
) -> (Option<String>, Option<String>, Option<String>, i32) {
    sqlx::query_as(
        "SELECT final_sapling_root, final_orchard_root, final_ironwood_root, size FROM blocks WHERE height = $1",
    )
    .bind(height as i64)
    .fetch_one(pool)
    .await
    .unwrap()
}

/// A replay that has no roots to offer (the RocksDB backfill, or the live
/// path before its Ironwood root arrives) must not erase roots already stored
/// for the same block, and the stored size must be the exact serialized size.
#[tokio::test]
async fn replay_without_roots_keeps_known_roots_and_size_is_exact() {
    let pool = test_pool().await;
    let w = writer().await;
    let height = 96_500_001u32;
    let miner = "tTESTrootsreplayminer0000000000000";
    cleanup(&pool, height, height, &[miner]).await;

    let hash = "a6".repeat(32);
    let tx = coinbase_tx(&"c6".repeat(32), height, &hash, miner, 625_000_000);
    let mut with_roots = header(1_700_000_000);
    with_roots.final_sapling_root = Some("23".repeat(32));
    with_roots.final_orchard_root = Some("13".repeat(32));
    w.batch_insert_with_header_and_flows(
        height,
        &hash,
        1_700_000_000,
        std::slice::from_ref(&tx),
        &[],
        &with_roots,
    )
    .await
    .expect("first index failed");

    // Header (1487) + 1-byte transaction count + one 100-byte transaction.
    let (sapling, orchard, ironwood, size) = stored_roots(&pool, height).await;
    assert_eq!(size, 1_588);
    assert_eq!(sapling, Some("23".repeat(32)));
    assert_eq!(orchard, Some("13".repeat(32)));
    assert_eq!(ironwood, None);

    // The Ironwood root arrives after commit, guarded by hash and Orchard root.
    let ironwood_root = "77".repeat(32);
    let orchard_root = "13".repeat(32);
    assert_eq!(
        w.set_final_ironwood_root(
            height,
            &"ff".repeat(32),
            &ironwood_root,
            Some(&orchard_root)
        )
        .await
        .unwrap(),
        0,
        "a root for another block hash must not be stored"
    );
    assert_eq!(
        w.set_final_ironwood_root(height, &hash, &ironwood_root, Some(&"99".repeat(32)))
            .await
            .unwrap(),
        0,
        "a tree state that disagrees on the Orchard root must not be stored"
    );
    assert_eq!(
        w.set_final_ironwood_root(height, &hash, &ironwood_root, Some(&orchard_root))
            .await
            .unwrap(),
        1
    );

    let mut without_roots = header(1_700_000_000);
    without_roots.final_sapling_root = None;
    w.batch_insert_with_header_and_flows(height, &hash, 1_700_000_000, &[tx], &[], &without_roots)
        .await
        .expect("replay failed");
    let (sapling, orchard, ironwood, _) = stored_roots(&pool, height).await;
    assert_eq!(sapling, Some("23".repeat(32)));
    assert_eq!(orchard, Some("13".repeat(32)));
    assert_eq!(ironwood, Some(ironwood_root));

    cleanup(&pool, height, height, &[miner]).await;
}

/// The root repair replaces a wrong Sapling root, fills Orchard, only fills
/// (never clears) Ironwood, and ignores a row whose hash no longer matches.
#[tokio::test]
async fn block_root_repair_is_guarded_by_hash_and_idempotent() {
    use crate::db::postgres::StoredBlockRoots;

    let pool = test_pool().await;
    let w = writer().await;
    let (from, to) = (96_500_011u32, 96_500_012u32);
    let miner = "tTESTrootsrepairminer0000000000000";
    cleanup(&pool, from, to, &[miner]).await;

    for (offset, height) in (from..=to).enumerate() {
        let hash = format!("{:064x}", 0xb600 + offset);
        let tx = coinbase_tx(
            &format!("{:064x}", 0xc600 + offset),
            height,
            &hash,
            miner,
            1,
        );
        // What the old RocksDB backfill wrote: the header commitment as the
        // "Sapling root" and nothing else.
        let mut wrong = header(1_700_000_000);
        wrong.final_sapling_root = Some("e1".repeat(32));
        w.batch_insert_with_header_and_flows(height, &hash, 1_700_000_000, &[tx], &[], &wrong)
            .await
            .expect("index failed");
    }

    let stored = w.get_block_roots_in_range(from, to).await.unwrap();
    assert_eq!(stored.len(), 2);
    assert_eq!(stored[0].final_sapling_root, Some("e1".repeat(32)));

    let repaired = |row: &StoredBlockRoots, hash: &str, ironwood: Option<&str>| StoredBlockRoots {
        height: row.height,
        hash: hash.to_string(),
        final_sapling_root: Some("23".repeat(32)),
        final_orchard_root: Some("13".repeat(32)),
        final_ironwood_root: ironwood.map(|root| root.repeat(32)),
    };
    let updates = vec![
        repaired(&stored[0], &stored[0].hash, Some("77")),
        // Reorged since it was read: the hash guard must skip it.
        repaired(&stored[1], &"ff".repeat(32), Some("77")),
    ];
    assert_eq!(w.update_block_roots(&updates).await.unwrap(), 1);
    assert_eq!(
        w.update_block_roots(&updates).await.unwrap(),
        0,
        "a second identical repair must change nothing"
    );

    let (sapling, orchard, ironwood, _) = stored_roots(&pool, from).await;
    assert_eq!(sapling, Some("23".repeat(32)));
    assert_eq!(orchard, Some("13".repeat(32)));
    assert_eq!(ironwood, Some("77".repeat(32)));
    let (sapling, orchard, _, _) = stored_roots(&pool, to).await;
    assert_eq!(sapling, Some("e1".repeat(32)));
    assert_eq!(orchard, None);

    // A later pass with no Ironwood answer keeps the stored Ironwood root.
    let keep = vec![repaired(&stored[0], &stored[0].hash, None)];
    assert_eq!(w.update_block_roots(&keep).await.unwrap(), 0);
    let (_, _, ironwood, _) = stored_roots(&pool, from).await;
    assert_eq!(ironwood, Some("77".repeat(32)));

    cleanup(&pool, from, to, &[miner]).await;
}

/// The size repair fixes a short size, is a no-op on a second run, reports
/// without writing in dry-run mode, and leaves a block with incomplete
/// transaction rows untouched.
#[tokio::test]
async fn block_size_repair_is_exact_idempotent_and_skips_incomplete_blocks() {
    let pool = test_pool().await;
    let w = writer().await;
    let (from, to) = (96_500_021u32, 96_500_022u32);
    let miner = "tTESTsizerepairminer00000000000000";
    cleanup(&pool, from, to, &[miner]).await;

    for (offset, height) in (from..=to).enumerate() {
        let hash = format!("{:064x}", 0xd600 + offset);
        let tx = coinbase_tx(
            &format!("{:064x}", 0xe600 + offset),
            height,
            &hash,
            miner,
            1,
        );
        w.batch_insert_with_header_and_flows(
            height,
            &hash,
            1_700_000_000,
            &[tx],
            &[],
            &header(1_700_000_000),
        )
        .await
        .expect("index failed");
    }
    // Reproduce the old writer: header + transactions, no count prefix.
    sqlx::query("UPDATE blocks SET size = 1587 WHERE height BETWEEN $1 AND $2")
        .bind(from as i64)
        .bind(to as i64)
        .execute(&pool)
        .await
        .unwrap();
    // Make the second block's transaction rows incomplete.
    sqlx::query("UPDATE transactions SET size = NULL WHERE block_height = $1")
        .bind(to as i64)
        .execute(&pool)
        .await
        .unwrap();

    let dry = w.repair_block_sizes(from, to, true).await.unwrap();
    assert_eq!((dry.incorrect, dry.incomplete), (1, 1));
    assert_eq!(
        stored_roots(&pool, from).await.3,
        1_587,
        "dry run must not write"
    );

    let fixed = w.repair_block_sizes(from, to, false).await.unwrap();
    assert_eq!((fixed.incorrect, fixed.incomplete), (1, 1));
    assert_eq!(stored_roots(&pool, from).await.3, 1_588);
    assert_eq!(
        stored_roots(&pool, to).await.3,
        1_587,
        "a block with incomplete transaction rows must be left untouched"
    );

    let again = w.repair_block_sizes(from, to, false).await.unwrap();
    assert_eq!((again.incorrect, again.incomplete), (0, 1));

    cleanup(&pool, from, to, &[miner]).await;
}

// ---------------------------------------------------------------------------
// Address-heavy blocks at consensus limits.
//
// Testnet block 4,668,279 (2026-11-26) touched 23,401 distinct transparent
// addresses and stalled the indexer for 48 hours: one advisory lock per
// address exhausted PostgreSQL's shared lock table. These tests rebuild that
// block's shape, a 13,000-input sweep and a 58,000-output block (about the
// most transparent outputs a 2 MB block can hold), write them through the
// real path, and check every summary, spent flag and balance afterwards.
// ---------------------------------------------------------------------------

const HEAVY_VALUE: i64 = 20_000;

fn heavy_tx(
    txid: String,
    height: u32,
    block_hash: &str,
    inputs: Vec<(String, u32, String, i64)>,
    outputs: Vec<(String, i64)>,
) -> Transaction {
    let value_in: i64 = inputs.iter().map(|input| input.3).sum();
    let value_out: i64 = outputs.iter().map(|output| output.1).sum();
    let mut tx = coinbase_tx(&txid, height, block_hash, "unused", 0);
    tx.vin_count = u16::try_from(inputs.len()).expect("vin fits u16");
    tx.vout_count = u16::try_from(outputs.len()).expect("vout fits u16");
    // Roughly the serialized size of P2PKH inputs and outputs.
    tx.size = 10 + 148 * inputs.len() as u32 + 34 * outputs.len() as u32;
    tx.transparent_value_in = value_in;
    tx.transparent_value_out = value_out;
    tx.fee = Some(value_in - value_out);
    tx.vin = inputs
        .into_iter()
        .map(|(prev_txid, prev_vout, address, value)| TransparentInput {
            txid: prev_txid,
            vout: prev_vout,
            address: Some(address),
            value: Some(value),
            is_coinbase: false,
            script_sig: None,
        })
        .collect();
    tx.vout = outputs
        .into_iter()
        .enumerate()
        .map(|(n, (address, value))| TransparentOutput {
            n: n as u32,
            value,
            address: Some(address),
            script_type: "pubkeyhash".to_string(),
            script_pub_key: None,
            pubkey_exposures: vec![],
        })
        .collect();
    tx
}

fn coinbase_to(
    txid: String,
    height: u32,
    block_hash: &str,
    outputs: Vec<(String, i64)>,
) -> Transaction {
    let mut tx = heavy_tx(txid, height, block_hash, vec![], outputs);
    tx.vin_count = 1;
    tx.vin = coinbase_tx("x", height, block_hash, "unused", 0).vin;
    tx.transparent_value_in = 0;
    tx.fee = None;
    tx
}

/// Expected summary per address, built from the same transactions the test
/// writes: (balance, received, sent, distinct txids).
#[derive(Default)]
struct ExpectedSummary {
    received: i64,
    sent: i64,
    txids: std::collections::HashSet<String>,
}

fn expect_block(
    expected: &mut std::collections::HashMap<String, ExpectedSummary>,
    txs: &[Transaction],
) {
    for tx in txs {
        for output in &tx.vout {
            let entry = expected.entry(output.address.clone().unwrap()).or_default();
            entry.received += output.value;
            entry.txids.insert(tx.txid.clone());
        }
        for input in tx.vin.iter().filter(|input| !input.is_coinbase) {
            let entry = expected.entry(input.address.clone().unwrap()).or_default();
            entry.sent += input.value.unwrap();
            entry.txids.insert(tx.txid.clone());
        }
    }
}

fn distinct_addresses(txs: &[Transaction]) -> usize {
    let mut set = std::collections::HashSet::new();
    for tx in txs {
        set.extend(tx.vout.iter().filter_map(|o| o.address.as_deref()));
        set.extend(tx.vin.iter().filter_map(|i| i.address.as_deref()));
    }
    set.len()
}

#[tokio::test]
async fn address_heavy_blocks_at_consensus_limits_index_exactly() {
    let _guard = ROLLBACK_TESTS.lock().await;
    let pool = test_pool().await;
    let w = writer().await;
    let base = 91_000_000u32;
    let (h0, h1, h2, h3) = (base, base + 1, base + 2, base + 3);
    let hash = |height: u32| format!("{height:064x}");
    let txid = |tag: &str, index: usize| format!("{:0>64}", format!("{tag}{index:x}"));
    let funder = "tmHEAVYfunder".to_string();
    let sink = "tmHEAVYsink".to_string();
    let miner = "tmHEAVYminer".to_string();
    let fan = |i: usize| format!("tmHEAVYfan{i:05}");
    let pre = |i: usize| format!("tmHEAVYpre{i:05}");
    let wide = |i: usize| format!("tmHEAVYwide{i:05}");

    // h0: coinbase funds the funder (5 outputs) and 10,400 consolidation sources.
    let mut h0_outputs: Vec<(String, i64)> = (0..5).map(|_| (funder.clone(), 60_000_000)).collect();
    h0_outputs.extend((0..10_400).map(|i| (pre(i), HEAVY_VALUE)));
    let h0_txs = vec![coinbase_to(txid("a0", 0), h0, &hash(h0), h0_outputs)];

    // h1: the 4,668,279 shape. Five fan-outs (4 × 2,800 + 1 × 1,800 fresh
    // addresses plus change) and 16 consolidations of 650 inputs into one output.
    let mut h1_txs = vec![coinbase_to(
        txid("b0", 0),
        h1,
        &hash(h1),
        vec![(miner.clone(), 312_500_000)],
    )];
    let mut next_fan = 0usize;
    for (k, width) in [2_800usize, 2_800, 2_800, 2_800, 1_800]
        .into_iter()
        .enumerate()
    {
        let mut outputs: Vec<(String, i64)> = (next_fan..next_fan + width)
            .map(|i| (fan(i), HEAVY_VALUE))
            .collect();
        next_fan += width;
        let change = 60_000_000 - HEAVY_VALUE * width as i64 - 400 * width as i64;
        outputs.push((funder.clone(), change));
        h1_txs.push(heavy_tx(
            txid("b1", k),
            h1,
            &hash(h1),
            vec![(h0_txs[0].txid.clone(), k as u32, funder.clone(), 60_000_000)],
            outputs,
        ));
    }
    for k in 0..16usize {
        let inputs = (k * 650..(k + 1) * 650)
            .map(|i| (h0_txs[0].txid.clone(), 5 + i as u32, pre(i), HEAVY_VALUE))
            .collect();
        h1_txs.push(heavy_tx(
            txid("b2", k),
            h1,
            &hash(h1),
            inputs,
            vec![(sink.clone(), 650 * HEAVY_VALUE - 1_000)],
        ));
    }
    assert_eq!(next_fan, 13_000);
    assert_eq!(distinct_addresses(&h1_txs), 23_403);

    // h2: sweep 13,000 fan-out outputs back into one address (20 × 650 inputs).
    let mut h2_txs = vec![coinbase_to(
        txid("c0", 0),
        h2,
        &hash(h2),
        vec![(miner.clone(), 312_500_000)],
    )];
    let mut fan_outpoint = Vec::with_capacity(13_000);
    for (k, width) in [2_800usize, 2_800, 2_800, 2_800, 1_800]
        .into_iter()
        .enumerate()
    {
        for n in 0..width {
            fan_outpoint.push((h1_txs[1 + k].txid.clone(), n as u32));
        }
    }
    for k in 0..20usize {
        let inputs = (k * 650..(k + 1) * 650)
            .map(|i| {
                (
                    fan_outpoint[i].0.clone(),
                    fan_outpoint[i].1,
                    fan(i),
                    HEAVY_VALUE,
                )
            })
            .collect();
        h2_txs.push(heavy_tx(
            txid("c1", k),
            h2,
            &hash(h2),
            inputs,
            vec![(sink.clone(), 650 * HEAVY_VALUE - 1_000)],
        ));
    }

    // h3: about the most transparent outputs a 2 MB block holds, 58,000
    // distinct addresses from 20 transactions, each spending one sink output.
    let mut h3_txs = vec![coinbase_to(
        txid("d0", 0),
        h3,
        &hash(h3),
        vec![(miner.clone(), 312_500_000)],
    )];
    for k in 0..20usize {
        let source = &h2_txs[1 + k];
        let budget = source.vout[0].value;
        let outputs: Vec<(String, i64)> = (k * 2_900..(k + 1) * 2_900)
            .map(|i| (wide(i), 100))
            .collect();
        let mut outputs = outputs;
        outputs.push((sink.clone(), budget - 2_900 * 100 - 2_900 * 5));
        h3_txs.push(heavy_tx(
            txid("d1", k),
            h3,
            &hash(h3),
            vec![(source.txid.clone(), 0, sink.clone(), budget)],
            outputs,
        ));
    }
    assert_eq!(distinct_addresses(&h3_txs), 58_002);

    let blocks = [(h0, &h0_txs), (h1, &h1_txs), (h2, &h2_txs), (h3, &h3_txs)];
    let mut expected = std::collections::HashMap::new();
    let mut all_txids = Vec::new();
    for (_, txs) in &blocks {
        expect_block(&mut expected, txs);
        all_txids.extend(txs.iter().map(|tx| tx.txid.clone()));
    }
    let owned_addresses: Vec<String> = expected.keys().cloned().collect();
    let address_refs: Vec<&str> = owned_addresses.iter().map(String::as_str).collect();

    cleanup(&pool, h0, h3, &address_refs).await;
    delete_inputs_and_outputs(&pool, &all_txids).await;

    for (height, txs) in &blocks {
        let result = w
            .batch_insert_with_header_and_flows_measured(
                *height,
                &hash(*height),
                1_795_718_272 + u64::from(*height - base) * 25,
                txs,
                &[],
                &header(1_795_718_272),
            )
            .await
            .unwrap_or_else(|error| panic!("block {height} must index: {error}"));
        let m = &result.metrics;
        eprintln!(
            "heavy block {height}: txs={} addresses={} total={}ms tx_data={}ms pubkeys={}ms spent={}ms flows={}ms address_summaries={}ms commit={}ms",
            txs.len(),
            distinct_addresses(txs),
            m.total_us / 1000,
            m.transaction_data_us / 1000,
            m.pubkey_exposures_us / 1000,
            m.spent_marking_us / 1000,
            m.flows_us / 1000,
            m.address_summaries_us / 1000,
            m.commit_us / 1000,
        );
    }

    // Every touched address has exactly the summary its activity implies.
    let rows: Vec<(String, i64, i64, i64, i32)> = sqlx::query_as(
        "SELECT address, balance, total_received, total_sent, tx_count FROM addresses WHERE address = ANY($1)",
    )
    .bind(&address_refs)
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(
        rows.len(),
        expected.len(),
        "every touched address needs a summary"
    );
    for (address, balance, received, sent, tx_count) in rows {
        let want = &expected[&address];
        assert_eq!(
            (balance, received, sent, tx_count as usize),
            (
                want.received - want.sent,
                want.received,
                want.sent,
                want.txids.len()
            ),
            "summary mismatch for {address}"
        );
    }

    // Every input marked its previous output spent, and nothing else is spent.
    let wrong_spent: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM transaction_inputs i \
         JOIN transaction_outputs o ON o.txid = i.prev_txid AND o.vout_index = i.prev_vout \
         WHERE i.txid = ANY($1) AND (o.spent IS NOT TRUE OR o.spent_txid IS DISTINCT FROM i.txid)",
    )
    .bind(&all_txids)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(wrong_spent, 0);
    let spent_outputs: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM transaction_outputs WHERE txid = ANY($1) AND spent IS TRUE",
    )
    .bind(&all_txids)
    .fetch_one(&pool)
    .await
    .unwrap();
    let inputs_written: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM transaction_inputs WHERE txid = ANY($1) AND prev_txid = ANY($1)",
    )
    .bind(&all_txids)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(spent_outputs, inputs_written);
    assert_eq!(inputs_written, 5 + 10_400 + 13_000 + 20);

    // Balance equals unspent outputs for every touched address.
    let balance_vs_utxo: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM addresses a \
         LEFT JOIN LATERAL (SELECT COALESCE(SUM(value), 0) AS utxo FROM transaction_outputs o \
             WHERE o.address = a.address AND o.spent IS NOT TRUE) u ON TRUE \
         WHERE a.address = ANY($1) AND a.balance IS DISTINCT FROM u.utxo",
    )
    .bind(&address_refs)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(balance_vs_utxo, 0);

    // Replaying the heaviest block is idempotent and still bounded.
    w.batch_insert_with_header_and_flows(
        h1,
        &hash(h1),
        1_795_718_297,
        &h1_txs,
        &[],
        &header(1_795_718_272),
    )
    .await
    .expect("replay of the 23,403-address block must index");
    let funder_row = address_row(&pool, &funder).await.expect("funder summary");
    let want = &expected[&funder];
    assert_eq!(
        funder_row.0,
        want.received - want.sent,
        "replay must not double-apply"
    );

    cleanup(&pool, h0, h3, &address_refs).await;
    delete_inputs_and_outputs(&pool, &all_txids).await;
}

/// Input and output rows are keyed by txid and do not cascade from
/// `transactions`, so heavy-block tests remove their own.
async fn delete_inputs_and_outputs(pool: &PgPool, txids: &[String]) {
    sqlx::query("DELETE FROM transaction_inputs WHERE txid = ANY($1)")
        .bind(txids)
        .execute(pool)
        .await
        .unwrap();
    sqlx::query("DELETE FROM transaction_outputs WHERE txid = ANY($1)")
        .bind(txids)
        .execute(pool)
        .await
        .unwrap();
}

/// A historical block that is not on the node's chain is replaced in place:
/// its phantom coinbase disappears, a canonical transaction stored at the
/// wrong height moves to its canonical block, outputs that later inputs
/// already spend are flagged, and every summary equals the movement ledger.
#[tokio::test]
async fn stale_historical_blocks_are_replaced_in_place() {
    let _serial = ROLLBACK_TESTS.lock().await;
    let pool = test_pool().await;
    let w = writer().await;
    let (from, to) = (90_001_000u32, 90_001_002u32);
    let miner = "tTEST9staleminer000000000000000000a".to_string();
    let phantom1 = "tTEST9stalephantom0000000000000001".to_string();
    let phantom2 = "tTEST9stalephantom0000000000000002".to_string();
    let q = "tTEST9staleq0000000000000000000000q".to_string();
    let r = "tTEST9staler0000000000000000000000r".to_string();
    let r2 = "tTEST9staler2000000000000000000000s".to_string();
    let c2 = "tTEST9stalec2000000000000000000000t".to_string();
    let everyone: Vec<&str> = [&miner, &phantom1, &phantom2, &q, &r, &r2, &c2]
        .iter()
        .map(|a| a.as_str())
        .collect();
    cleanup(&pool, from, to, &everyone).await;
    let txid = |tag: &str| format!("{tag:0<64}");
    let hash = |tag: &str| format!("{tag:0>64}");
    let all_txids: Vec<String> = ["a0", "51", "52", "77", "c1", "c2", "dd"]
        .iter()
        .map(|t| txid(t))
        .collect();
    clear_stale_archives(&pool, &all_txids, &[hash("e1"), hash("e2")]).await;

    let (h0, h1, h2) = (from, from + 1, from + 2);
    let m0 = coinbase_to(txid("a0"), h0, &hash("b0"), vec![(miner.clone(), 50)]);
    // What an old indexer stored: side-chain blocks at h1 and h2, with the
    // canonical spend T misplaced into the stale h2.
    let stale1 = coinbase_to(txid("51"), h1, &hash("e1"), vec![(phantom1.clone(), 10)]);
    let stale2 = coinbase_to(txid("52"), h2, &hash("e2"), vec![(phantom2.clone(), 7)]);
    let t_at = |height: u32, block: &str| {
        heavy_tx(
            txid("77"),
            height,
            block,
            vec![(txid("a0"), 0, miner.clone(), 50)],
            vec![(r.clone(), 49)],
        )
    };
    // The canonical spend U of C (missing so far) was stored with the value
    // the node supplied, as the live writer does.
    let c = coinbase_to(txid("c1"), h1, &hash("b1"), vec![(q.clone(), 20)]);
    let u_at = |block: &str| {
        heavy_tx(
            txid("dd"),
            h2,
            block,
            vec![(txid("c1"), 0, q.clone(), 20)],
            vec![(r2.clone(), 19)],
        )
    };
    for (height, block, txs) in [
        (h0, hash("b0"), vec![m0.clone()]),
        (h1, hash("e1"), vec![stale1]),
        (
            h2,
            hash("e2"),
            vec![stale2, t_at(h2, &hash("e2")), u_at(&hash("e2"))],
        ),
    ] {
        w.batch_insert_with_header_and_flows(height, &block, 1_700_100_000, &txs, &[], &header(1))
            .await
            .unwrap();
    }
    assert_eq!(
        address_row(&pool, &q).await.unwrap().0,
        -20,
        "the defect: a spend of a missing canonical output"
    );

    // Guard: a stored hash that changed since the comparison is refused.
    assert!(w
        .evict_stale_block(h1, Some(&hash("ff")), &[txid("c1")], "test")
        .await
        .is_err());

    // Height h1: node block [C, T].
    let node1 = vec![c.clone(), t_at(h1, &hash("b1"))];
    let ids1: Vec<String> = node1.iter().map(|tx| tx.txid.clone()).collect();
    let evicted = w
        .evict_stale_block(h1, Some(&hash("e1")), &ids1, "test stale h1")
        .await
        .unwrap();
    assert_eq!(evicted.removed_transactions, 1);
    assert_eq!(evicted.moved_transactions, 1, "T moves from h2 to h1");
    w.batch_insert_with_header_and_flows(h1, &hash("b1"), 1_700_100_000, &node1, &[], &header(1))
        .await
        .unwrap();
    assert_eq!(
        w.mark_outputs_spent_by_indexed_inputs(&ids1).await.unwrap(),
        1,
        "C is spent by the already-indexed U"
    );

    // Height h2: node block [C2, U], where U spends C.
    let c2_tx = coinbase_to(txid("c2"), h2, &hash("b2"), vec![(c2.clone(), 5)]);
    let node2 = vec![c2_tx, u_at(&hash("b2"))];
    let ids2: Vec<String> = node2.iter().map(|tx| tx.txid.clone()).collect();
    let evicted = w
        .evict_stale_block(h2, Some(&hash("e2")), &ids2, "test stale h2")
        .await
        .unwrap();
    assert_eq!(
        evicted.removed_transactions, 2,
        "the phantom and U remain at h2"
    );
    w.batch_insert_with_header_and_flows(h2, &hash("b2"), 1_700_100_000, &node2, &[], &header(1))
        .await
        .unwrap();
    w.mark_outputs_spent_by_indexed_inputs(&ids2).await.unwrap();

    for phantom in [&phantom1, &phantom2] {
        assert!(
            address_row(&pool, phantom).await.is_none(),
            "phantom receipts removed"
        );
    }
    assert_eq!(address_row(&pool, &miner).await.unwrap(), (0, 50, 50, 2));
    assert_eq!(address_row(&pool, &q).await.unwrap(), (0, 20, 20, 2));
    assert_eq!(address_row(&pool, &r).await.unwrap(), (49, 49, 0, 1));
    assert_eq!(address_row(&pool, &r2).await.unwrap(), (19, 19, 0, 1));

    let t_height: i64 = sqlx::query_scalar("SELECT block_height FROM transactions WHERE txid=$1")
        .bind(txid("77"))
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(t_height, h1 as i64);
    let misplaced: i64 = sqlx::query_scalar(concat!(
        "SELECT COUNT(*) FROM address_transactions activity ",
        "LEFT JOIN transactions chain_tx ON chain_tx.txid=activity.txid ",
        "WHERE activity.block_height BETWEEN $1 AND $2 AND (chain_tx.txid IS NULL ",
        "OR chain_tx.block_height <> activity.block_height ",
        "OR chain_tx.tx_index <> activity.tx_index)"
    ))
    .bind(from as i32)
    .bind(to as i32)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(misplaced, 0);
    let spent: Vec<(String, bool, Option<String>)> = sqlx::query_as(
        "SELECT txid, spent, spent_txid FROM transaction_outputs WHERE txid = ANY($1) ORDER BY txid",
    )
    .bind(&all_txids)
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(
        spent,
        vec![
            (txid("77"), false, None),
            (txid("a0"), true, Some(txid("77"))),
            (txid("c1"), true, Some(txid("dd"))),
            (txid("c2"), false, None),
            (txid("dd"), false, None),
        ]
    );
    let archived: Vec<String> = sqlx::query_scalar(
        "SELECT hash FROM orphaned_blocks WHERE height BETWEEN $1 AND $2 ORDER BY height",
    )
    .bind(from as i64)
    .bind(to as i64)
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(archived, vec![hash("e1"), hash("e2")]);

    clear_stale_archives(&pool, &all_txids, &[hash("e1"), hash("e2")]).await;
    cleanup(&pool, from, to, &everyone).await;
}

async fn clear_stale_archives(pool: &PgPool, txids: &[String], hashes: &[String]) {
    for statement in [
        "DELETE FROM orphaned_transaction_inputs WHERE block_hash = ANY($1)",
        "DELETE FROM orphaned_transaction_outputs WHERE block_hash = ANY($1)",
        "DELETE FROM orphaned_transactions WHERE block_hash = ANY($1)",
    ] {
        sqlx::query(statement)
            .bind(hashes)
            .execute(pool)
            .await
            .unwrap();
    }
    sqlx::query("DELETE FROM orphaned_transactions WHERE txid = ANY($1)")
        .bind(txids)
        .execute(pool)
        .await
        .unwrap();
}

/// Movement rows left by old reorg rollbacks: a row whose transaction is
/// gone, and a second row for a transaction that was mined again at another
/// height. The audit counts both; the repair removes the first, rebuilds the
/// second at the transaction's position, and recomputes the owners.
#[tokio::test]
async fn integrity_repair_removes_misplaced_activity_rows() {
    misplaced_activity_repair(false).await;
}

/// The same repair with the rows below the settled height, so the owners'
/// settled history is summed before the lock and combined under it.
#[tokio::test]
async fn integrity_repair_combines_settled_history() {
    misplaced_activity_repair(true).await;
}

async fn misplaced_activity_repair(settled: bool) {
    let _serial = ROLLBACK_TESTS.lock().await;
    let pool = test_pool().await;
    let w = writer().await;
    let (from, to) = (90_001_100u32, 90_001_102u32);
    let tip = to + 5_000;
    let owner = "tTEST9orphanowner00000000000000000a".to_string();
    let ghost = "tTEST9orphanghost00000000000000000b".to_string();
    let miner = "tTEST9orphanminer00000000000000000c".to_string();
    cleanup(&pool, from, tip, &[&owner, &ghost, &miner]).await;
    let txid = |tag: &str| format!("{tag:0<64}");
    let block = |height: u32| format!("{:0>64}", height % 1000);

    let fund = coinbase_to(txid("f1"), from, &block(from), vec![(owner.clone(), 100)]);
    w.batch_insert_with_header_and_flows(
        from,
        &block(from),
        1_700_200_000,
        &[fund],
        &[],
        &header(1),
    )
    .await
    .unwrap();
    let spend = heavy_tx(
        txid("f2"),
        from + 1,
        &block(from + 1),
        vec![(txid("f1"), 0, owner.clone(), 100)],
        vec![(ghost.clone(), 99)],
    );
    let base = coinbase_to(
        txid("f3"),
        from + 1,
        &block(from + 1),
        vec![(ghost.clone(), 1)],
    );
    w.batch_insert_with_header_and_flows(
        from + 1,
        &block(from + 1),
        1_700_200_060,
        &[base, spend],
        &[],
        &header(1),
    )
    .await
    .unwrap();

    // The leftovers an old rollback could leave: the spend's old row at
    // another height, and a row for a transaction that no longer exists.
    sqlx::query(
        r#"INSERT INTO address_transactions
             (address, txid, block_height, tx_index, block_time, is_input, is_output, value_in, value_out)
           VALUES ($1, $2, $3, 0, 1700200120, TRUE, FALSE, 100, 0),
                  ($4, $5, $3, 1, 1700200120, FALSE, TRUE, 0, 7)"#,
    )
    .bind(&owner)
    .bind(txid("f2"))
    .bind((from + 2) as i32)
    .bind(&ghost)
    .bind(txid("9e"))
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query("UPDATE addresses SET balance = -100, total_sent = 200 WHERE address = $1")
        .bind(&owner)
        .execute(&pool)
        .await
        .unwrap();

    if settled {
        let tip_hash = format!("{:0>64}", "e5");
        let mined = coinbase_to(txid("f9"), tip, &tip_hash, vec![(miner.clone(), 5)]);
        w.batch_insert_with_header_and_flows(
            tip,
            &tip_hash,
            1_700_500_000,
            &[mined],
            &[],
            &header(1),
        )
        .await
        .unwrap();
    }

    let before = crate::commands::integrity::audit(&pool, from, to, 5_000, 60_000)
        .await
        .unwrap();
    assert_eq!(before.orphan_activity, 2);

    let outcome = crate::commands::integrity::repair(&pool, from, to, false, 5_000, 60_000, 60_000)
        .await
        .unwrap();
    assert_eq!(outcome.failure(), None);
    assert_eq!(
        repair_run_status(&pool, outcome.run_id).await,
        ("verified".into(), Some(0), None)
    );
    let after = crate::commands::integrity::audit(&pool, from, to, 5_000, 60_000)
        .await
        .unwrap();
    assert_eq!(after.orphan_activity, 0);
    assert_eq!(address_row(&pool, &owner).await.unwrap(), (0, 100, 100, 2));
    assert_eq!(address_row(&pool, &ghost).await.unwrap(), (100, 100, 0, 2));

    cleanup(&pool, from, tip, &[&owner, &ghost, &miner]).await;
}

async fn repair_run_status(pool: &PgPool, run_id: i64) -> (String, Option<i64>, Option<String>) {
    sqlx::query_as(
        "SELECT status, summary_mismatches, verification_error FROM integrity_repair_runs WHERE id = $1",
    )
    .bind(run_id)
    .fetch_one(pool)
    .await
    .unwrap()
}

/// A summary that differs from full history after the commit is recorded as
/// a mismatch, and a check that errors leaves the run committed_unverified.
/// Runs as the CI writer role, so the summary is corrupted with plain DML.
#[tokio::test]
async fn integrity_repair_records_committed_check_outcomes() {
    let _serial = ROLLBACK_TESTS.lock().await;
    let pool = test_pool().await;
    let w = writer().await;
    let (from, to) = (90_001_200u32, 90_001_201u32);
    let owner = "tTEST9mismatchowner000000000000000a".to_string();
    cleanup(&pool, from, to, &[&owner]).await;
    let txid = |tag: &str| format!("{tag:0<64}");
    let block = |height: u32| format!("{:0>64}", height % 1000 + 3000);

    let fund = coinbase_to(txid("e1"), from, &block(from), vec![(owner.clone(), 100)]);
    w.batch_insert_with_header_and_flows(
        from,
        &block(from),
        1_700_300_000,
        &[fund],
        &[],
        &header(1),
    )
    .await
    .unwrap();
    // A leftover row for a transaction that no longer exists makes the
    // repair touch the owner.
    sqlx::query(
        r#"INSERT INTO address_transactions
             (address, txid, block_height, tx_index, block_time, is_input, is_output, value_in, value_out)
           VALUES ($1, $2, $3, 0, 1700300060, FALSE, TRUE, 0, 7)"#,
    )
    .bind(&owner)
    .bind(txid("e9"))
    .bind((from + 1) as i32)
    .execute(&pool)
    .await
    .unwrap();

    let outcome = crate::commands::integrity::repair(&pool, from, to, false, 5_000, 60_000, 60_000)
        .await
        .unwrap();
    assert_eq!(outcome.failure(), None);
    assert_eq!(outcome.touched, 1);
    assert_eq!(address_row(&pool, &owner).await.unwrap().0, 100);

    // The committed summary drifts from full history before a later check.
    sqlx::query("UPDATE addresses SET balance = balance + 1 WHERE address = $1")
        .bind(&owner)
        .execute(&pool)
        .await
        .unwrap();
    let touched = vec![owner.clone()];
    let new_run = || async {
        sqlx::query_scalar::<_, i64>(
            "INSERT INTO integrity_repair_runs (from_height, to_height, range_summaries, touched_addresses) \
             VALUES ($1, $2, FALSE, 1) RETURNING id",
        )
        .bind(i64::from(from))
        .bind(i64::from(to))
        .fetch_one(&pool)
        .await
        .unwrap()
    };

    let mismatch_run = new_run().await;
    assert_eq!(
        repair_run_status(&pool, mismatch_run).await,
        ("committed_unverified".into(), None, None)
    );
    let check =
        crate::commands::integrity::full_summary_mismatches(&pool, &touched, 5_000, 60_000).await;
    assert_eq!(check, Ok(1));
    crate::commands::integrity::record_check(&pool, mismatch_run, &check)
        .await
        .unwrap();
    assert_eq!(
        repair_run_status(&pool, mismatch_run).await,
        ("summary_mismatch".into(), Some(1), None)
    );

    let errored_run = new_run().await;
    let check: Result<i64, String> = Err("summary verification failed: timeout".into());
    crate::commands::integrity::record_check(&pool, errored_run, &check)
        .await
        .unwrap();
    assert_eq!(
        repair_run_status(&pool, errored_run).await,
        (
            "committed_unverified".into(),
            None,
            Some("summary verification failed: timeout".into())
        )
    );

    cleanup(&pool, from, to, &[&owner]).await;
}

/// A block applied twice through the relative delta writer (the 2026-07-16
/// rebuild resumed from 100-block checkpoints with that writer) keeps
/// `balance = total_received - total_sent`, so only the ledger comparison
/// detects it. Repairing the range's summaries restores the ledger values.
#[tokio::test]
async fn integrity_audit_detects_doubled_summary_and_range_repair_fixes_it() {
    let _serial = ROLLBACK_TESTS.lock().await;
    let pool = test_pool().await;
    let w = writer().await;
    let (from, to) = (90_001_300u32, 90_001_300u32);
    let owner = "tTEST9doubledowner0000000000000000a".to_string();
    cleanup(&pool, from, to, &[&owner]).await;
    let txid = format!("{:0<64}", "d1");
    let block = format!("{:0>64}", "d1");

    let fund = coinbase_to(txid, from, &block, vec![(owner.clone(), 100)]);
    w.batch_insert_with_header_and_flows(from, &block, 1_700_400_000, &[fund], &[], &header(1))
        .await
        .unwrap();
    let clean = crate::commands::integrity::audit(&pool, from, to, 5_000, 60_000)
        .await
        .unwrap();
    assert_eq!(clean.ledger_mismatches, 0);

    // The old writer's second application of the same block.
    sqlx::query(
        "UPDATE addresses SET balance = balance + 100, total_received = total_received + 100, \
         tx_count = tx_count + 1 WHERE address = $1",
    )
    .bind(&owner)
    .execute(&pool)
    .await
    .unwrap();
    let before = crate::commands::integrity::audit(&pool, from, to, 5_000, 60_000)
        .await
        .unwrap();
    assert_eq!(before.ledger_mismatches, 1);

    let outcome = crate::commands::integrity::repair(&pool, from, to, true, 5_000, 60_000, 60_000)
        .await
        .unwrap();
    assert_eq!(outcome.failure(), None);
    let after = crate::commands::integrity::audit(&pool, from, to, 5_000, 60_000)
        .await
        .unwrap();
    assert_eq!(after.ledger_mismatches, 0);
    assert_eq!(address_row(&pool, &owner).await.unwrap(), (100, 100, 0, 1));

    cleanup(&pool, from, to, &[&owner]).await;
}

// ---------------------------------------------------------------------------
// Reorg rollback cost and live branch switches.
// ---------------------------------------------------------------------------

/// Every row the rollback may touch in a height range, without write times.
async fn chain_state(pool: &PgPool, addresses: &[String], txids: &[String]) -> Vec<String> {
    let mut state = Vec::new();
    for sql in [
        "SELECT (to_jsonb(a) - 'updated_at')::text FROM addresses a WHERE address = ANY($1) ORDER BY address",
        "SELECT to_jsonb(at)::text FROM address_transactions at WHERE address = ANY($1) ORDER BY address, block_height, txid",
    ] {
        let rows: Vec<String> = sqlx::query_scalar(sql)
            .bind(addresses)
            .fetch_all(pool)
            .await
            .unwrap();
        state.extend(rows);
    }
    for sql in [
        "SELECT (to_jsonb(o) - 'created_at')::text FROM transaction_outputs o WHERE txid = ANY($1) ORDER BY txid, vout_index",
        "SELECT (to_jsonb(i) - 'created_at')::text FROM transaction_inputs i WHERE txid = ANY($1) ORDER BY txid, vout_index",
        "SELECT (to_jsonb(t) - 'created_at')::text FROM transactions t WHERE txid = ANY($1) ORDER BY txid",
    ] {
        let rows: Vec<String> = sqlx::query_scalar(sql)
            .bind(txids)
            .fetch_all(pool)
            .await
            .unwrap();
        state.extend(rows);
    }
    state
}

/// A rollback restores exactly the state before the orphaned blocks: spent
/// flags of surviving outputs, balances, counts, first/last seen and the
/// absence of addresses that only the fork used. The fork stays readable in
/// the archive with every transaction, input and output.
#[tokio::test]
async fn rollback_restores_the_exact_state_and_archives_the_whole_fork() {
    let _serial = ROLLBACK_TESTS.lock().await;
    let pool = test_pool().await;
    let w = writer().await;
    let (from, to) = (97_000_000u32, 97_000_003u32);
    let address = |tag: &str| format!("tTESTexact{tag:0>25}");
    let (miner, fund, user, fork_only) = (
        address("miner"),
        address("fund"),
        address("user"),
        address("fork"),
    );
    let addresses = vec![miner.clone(), fund.clone(), user.clone(), fork_only.clone()];
    let names: Vec<&str> = addresses.iter().map(String::as_str).collect();
    let txid = |tag: &str| format!("97e{tag:0<61}");
    let hash = |height: u32| format!("97e{height:0>61}");
    let txids: Vec<String> = ["a0", "a1", "b1", "a2", "b2", "a3", "b3"]
        .iter()
        .map(|tag| txid(tag))
        .collect();
    let hashes: Vec<String> = (from..=to).map(hash).collect();
    let clear = || async {
        clear_stale_archives(&pool, &txids, &hashes).await;
        cleanup(&pool, from, to, &names).await;
        for sql in [
            "DELETE FROM transaction_outputs WHERE txid = ANY($1)",
            "DELETE FROM transaction_inputs WHERE txid = ANY($1)",
        ] {
            sqlx::query(sql).bind(&txids).execute(&pool).await.unwrap();
        }
    };
    clear().await;

    let reward = |tag: &str, h: u32| {
        coinbase_to(
            txid(tag),
            h,
            &hash(h),
            vec![(miner.clone(), 50), (fund.clone(), 5)],
        )
    };
    // Header times are not ordered by height: the survivor's newest time is in
    // the lower block.
    let blocks = [
        (from, 1_700_000_900u64, vec![reward("a0", from)]),
        (
            from + 1,
            1_700_000_800,
            vec![
                reward("a1", from + 1),
                // A surviving spend, whose flag must stay.
                heavy_tx(
                    txid("b1"),
                    from + 1,
                    &hash(from + 1),
                    vec![(txid("a0"), 1, fund.clone(), 5)],
                    vec![(user.clone(), 4)],
                ),
            ],
        ),
        (
            from + 2,
            1_700_001_000,
            vec![
                reward("a2", from + 2),
                // Orphaned spends of surviving outputs.
                heavy_tx(
                    txid("b2"),
                    from + 2,
                    &hash(from + 2),
                    vec![
                        (txid("a0"), 0, miner.clone(), 50),
                        (txid("b1"), 0, user.clone(), 4),
                    ],
                    vec![(fork_only.clone(), 53)],
                ),
            ],
        ),
        (
            from + 3,
            1_700_001_100,
            vec![
                reward("a3", from + 3),
                // An orphaned spend of an output from the fork itself.
                heavy_tx(
                    txid("b3"),
                    from + 3,
                    &hash(from + 3),
                    vec![(txid("b2"), 0, fork_only.clone(), 53)],
                    vec![(user.clone(), 52)],
                ),
            ],
        ),
    ];
    let index = |range: std::ops::Range<usize>| {
        let (w, blocks) = (&w, &blocks);
        async move {
            for (height, time, txs) in &blocks[range] {
                let block = format!("97e{height:0>61}");
                w.batch_insert_with_header_and_flows(
                    *height,
                    &block,
                    *time,
                    txs,
                    &[],
                    &header(*time),
                )
                .await
                .unwrap();
            }
        }
    };

    index(0..2).await;
    let before = chain_state(&pool, &addresses, &txids).await;
    index(2..4).await;
    let with_fork = chain_state(&pool, &addresses, &txids).await;
    assert_ne!(before, with_fork);

    let raw: Vec<(String, String)> = (from + 2..=to).map(|h| (hash(h), "aabb".into())).collect();
    let rolled_back = w
        .rollback_from_height_with_raw(from + 2, "exact state", &raw)
        .await
        .unwrap();
    assert_eq!(rolled_back, 2);
    assert_eq!(chain_state(&pool, &addresses, &txids).await, before);

    // The archive alone describes the fork: blocks with raw bytes and
    // metadata, and every transaction with its inputs and outputs.
    let complete: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM orphaned_blocks WHERE height BETWEEN $1 AND $2 AND raw_hex = 'aabb' AND block_metadata IS NOT NULL",
    )
    .bind(i64::from(from))
    .bind(i64::from(to))
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(complete, 2);
    let archived: Vec<(String, i64, i64)> = sqlx::query_as(
        r#"SELECT t.txid,
                  (SELECT COUNT(*) FROM orphaned_transaction_inputs i
                   WHERE i.txid = t.txid AND i.block_hash = t.block_hash
                     AND i.prev_txid IS NOT NULL AND i.address IS NOT NULL AND i.value IS NOT NULL),
                  (SELECT COUNT(*) FROM orphaned_transaction_outputs o
                   WHERE o.txid = t.txid AND o.block_hash = t.block_hash
                     AND o.address IS NOT NULL AND o.value IS NOT NULL)
           FROM orphaned_transactions t WHERE t.block_hash = ANY($1) ORDER BY t.txid"#,
    )
    .bind(&hashes)
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(
        archived,
        vec![
            (txid("a2"), 0, 2),
            (txid("a3"), 0, 2),
            (txid("b2"), 2, 1),
            (txid("b3"), 1, 1),
        ]
    );

    // Transactions mined again after the reorg end in the same state.
    index(2..4).await;
    assert_eq!(chain_state(&pool, &addresses, &txids).await, with_fork);
    clear().await;
}

/// The live write refuses a block whose parent is not the stored block below
/// it and writes nothing; other writers keep their behavior.
#[tokio::test]
async fn live_write_refuses_a_block_on_another_branch() {
    use crate::db::postgres::LiveBlockWrite;
    let _serial = ROLLBACK_TESTS.lock().await;
    let pool = test_pool().await;
    let w = writer().await;
    let (from, to) = (97_000_100u32, 97_000_101u32);
    let miner = "tTESTparentminer000000000000000000";
    cleanup(&pool, from, to, &[miner]).await;
    let hash = |tag: &str| format!("97f{tag:0>61}");
    let on = |parent: &str| ParsedBlockHeader {
        previous_block_hash: parent.to_string(),
        ..header(1_700_000_000)
    };
    let tx = |tag: &str, h: u32| coinbase_tx(&hash(tag), h, &hash(tag), miner, 50);

    // Nothing is stored below the first block, so its parent is not checked.
    let first = w
        .insert_live_block(from, &hash("a"), 1, &[tx("a", from)], &[], &on(&hash("0")))
        .await
        .unwrap();
    assert!(matches!(first, LiveBlockWrite::Written(_)));

    assert_eq!(
        w.get_checkpoint().await.unwrap(),
        Some(from),
        "the position is stored with the block"
    );
    let refused = w
        .insert_live_block(to, &hash("b"), 1, &[tx("b", to)], &[], &on(&hash("other")))
        .await
        .unwrap();
    match refused {
        LiveBlockWrite::ParentMismatch { stored_parent } => assert_eq!(stored_parent, hash("a")),
        other => panic!("expected a parent mismatch, got {other:?}"),
    }
    let written: i64 = sqlx::query_scalar(
        "SELECT (SELECT COUNT(*) FROM blocks WHERE height = $1) + (SELECT COUNT(*) FROM transactions WHERE block_height = $1)",
    )
    .bind(i64::from(to))
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(written, 0);
    assert_eq!(address_row(&pool, miner).await, Some((50, 50, 0, 1)));
    assert_eq!(w.get_checkpoint().await.unwrap(), Some(from));

    let accepted = w
        .insert_live_block(to, &hash("b"), 1, &[tx("b", to)], &[], &on(&hash("a")))
        .await
        .unwrap();
    assert!(matches!(accepted, LiveBlockWrite::Written(_)));
    assert_eq!(w.get_checkpoint().await.unwrap(), Some(to));
    cleanup(&pool, from, to, &[miner]).await;
}

/// A different block at the same height is refused and nothing changes; the
/// same block can be written again. Stored blocks above the position count as
/// one branch only when they are linked and within the limit.
#[tokio::test]
async fn live_write_never_overwrites_a_different_block() {
    use crate::db::postgres::LiveBlockWrite;
    let _serial = ROLLBACK_TESTS.lock().await;
    let pool = test_pool().await;
    let w = writer().await;
    let (from, to) = (97_000_120u32, 97_000_124u32);
    let miner = "tTESTconflictminer00000000000000000";
    cleanup(&pool, from - 1, to, &[miner]).await;
    let hash = |tag: &str| format!("97c{tag:0>61}");
    let on = |parent: &str| ParsedBlockHeader {
        previous_block_hash: parent.to_string(),
        ..header(1_700_000_000)
    };
    let tx = |tag: &str, h: u32| coinbase_tx(&hash(tag), h, &hash(tag), miner, 50);

    w.batch_insert_with_header_and_flows(from - 1, &hash("0"), 1, &[], &[], &header(1))
        .await
        .unwrap();
    w.delete_state("last_success_at").await.unwrap();
    for _ in 0..2 {
        let written = w
            .insert_live_block(from, &hash("a"), 1, &[tx("a", from)], &[], &on(&hash("0")))
            .await
            .unwrap();
        assert!(matches!(written, LiveBlockWrite::Written(_)));
    }
    let conflict = w
        .insert_live_block(from, &hash("b"), 1, &[tx("b", from)], &[], &on(&hash("0")))
        .await
        .unwrap();
    assert!(
        w.get_state("last_success_at").await.unwrap().is_some(),
        "the heartbeat is stored with the block"
    );
    match conflict {
        LiveBlockWrite::HeightConflict { stored_hash } => assert_eq!(stored_hash, hash("a")),
        other => panic!("expected a height conflict, got {other:?}"),
    }
    assert_eq!(address_row(&pool, miner).await, Some((50, 50, 0, 1)));

    for (height, tag, parent) in [(from + 1, "c", "a"), (from + 2, "d", "c")] {
        w.batch_insert_with_header_and_flows(height, &hash(tag), 1, &[], &[], &on(&hash(parent)))
            .await
            .unwrap();
    }
    assert_eq!(w.stored_chain_end(from, 3).await.unwrap(), Some(from + 2));
    assert_eq!(w.stored_chain_end(from, 2).await.unwrap(), None, "too long");
    assert_eq!(
        w.stored_chain_end(from - 1, 9).await.unwrap(),
        None,
        "no block below"
    );
    w.batch_insert_with_header_and_flows(to, &hash("e"), 1, &[], &[], &on(&hash("d")))
        .await
        .unwrap();
    assert_eq!(w.stored_chain_end(from, 9).await.unwrap(), None, "a gap");
    w.batch_insert_with_header_and_flows(from + 3, &hash("f"), 1, &[], &[], &on(&hash("d")))
        .await
        .unwrap();
    assert_eq!(w.stored_chain_end(from, 9).await.unwrap(), None, "unlinked");
    assert_eq!(
        w.stored_chain_end(to, 9).await.unwrap(),
        None,
        "does not extend the block below"
    );
    cleanup(&pool, from - 1, to, &[miner]).await;
}

/// A block that deserializes with this parent and height. `branch` makes the
/// header and the coinbase different on each branch.
fn chain_block(template: &[u8], parent: &str, height: u32, branch: u8) -> (String, Vec<u8>) {
    use zakura_chain::serialization::ZcashDeserialize;
    let mut raw = template.to_vec();
    let mut parent = hex::decode(parent).unwrap();
    parent.reverse();
    raw[4..36].copy_from_slice(&parent);
    // The block hash covers the header only, so the nonce carries the branch.
    raw[108] = branch;
    // Coinbase script `<push 3><height><nonce>` becomes `<push 4><height><branch>`.
    let script = [5u8, 3, 0x80, 0x65, 0x06, 0];
    let at = raw
        .windows(script.len())
        .position(|window| window == script)
        .expect("fixture coinbase script");
    let mut replacement = vec![6u8, 4];
    replacement.extend_from_slice(&height.to_le_bytes());
    replacement.push(branch);
    raw.splice(at..at + script.len(), replacement);
    let block = zakura_chain::block::Block::zcash_deserialize(&mut &raw[..]).unwrap();
    assert_eq!(block.coinbase_height().unwrap().0, height);
    (block.hash().to_string(), raw)
}

struct SwitchingNode {
    base: u32,
    /// Canonical hashes from `base`, in the order the node adopts them.
    chains: Vec<Vec<String>>,
    raw: std::collections::HashMap<String, Vec<u8>>,
    /// The request (method, first parameter) that moves the node to the next chain.
    switches: Vec<(&'static str, serde_json::Value)>,
    current: std::sync::Mutex<usize>,
    /// Once the last chain is adopted, this height's hash is unavailable once.
    fail_once: std::sync::Mutex<Option<u32>>,
}

impl SwitchingNode {
    fn answer(&self, method: &str, params: &serde_json::Value) -> Option<serde_json::Value> {
        let mut current = self.current.lock().unwrap();
        if let Some((at, value)) = self.switches.get(*current) {
            if method == *at && params[0] == *value {
                *current += 1;
            }
        }
        if *current == self.switches.len() && method == "getblockhash" {
            let mut fail = self.fail_once.lock().unwrap();
            if fail.is_some_and(|height| params[0] == height) {
                *fail = None;
                return None;
            }
        }
        let chain = &self.chains[*current];
        match method {
            "getblockcount" => Some(serde_json::json!(self.base as usize + chain.len() - 1)),
            "getblockhash" => {
                let index = params[0].as_u64()?.checked_sub(u64::from(self.base))?;
                chain
                    .get(index as usize)
                    .map(|hash| serde_json::json!(hash))
            }
            "getblock" => {
                let hash = params[0].as_str()?;
                let raw = self.raw.get(hash)?;
                Some(if params[1] == 0 {
                    serde_json::json!(hex::encode(raw))
                } else {
                    serde_json::json!({"hash": hash, "time": 1, "difficulty": 1.0, "tx": []})
                })
            }
            _ => None,
        }
    }

    async fn serve(self: std::sync::Arc<Self>) -> String {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                let node = self.clone();
                tokio::spawn(async move {
                    let mut request = Vec::new();
                    let mut chunk = [0u8; 4096];
                    let body: serde_json::Value = loop {
                        let read = socket.read(&mut chunk).await.unwrap_or(0);
                        if read == 0 {
                            return;
                        }
                        request.extend_from_slice(&chunk[..read]);
                        let end = request.windows(4).position(|window| window == b"\r\n\r\n");
                        if let Some(body) =
                            end.and_then(|end| serde_json::from_slice(&request[end + 4..]).ok())
                        {
                            break body;
                        }
                    };
                    let reply = match node.answer(body["method"].as_str().unwrap(), &body["params"]) {
                        Some(result) => serde_json::json!({"result": result, "error": null}),
                        None => serde_json::json!({"result": null, "error": {"code": -8, "message": "unavailable"}}),
                    }
                    .to_string();
                    let _ = socket
                        .write_all(
                            format!(
                                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{reply}",
                                reply.len()
                            )
                            .as_bytes(),
                        )
                        .await;
                });
            }
        });
        url
    }
}

/// Live settings for a node without gRPC and without local state.
fn live_config(scratch: &std::path::Path, poll_secs: u64) -> crate::config::Config {
    crate::config::Config {
        zebra_state_path: scratch.join("no-state"),
        database_url: std::env::var("DATABASE_URL").unwrap(),
        batch_size: 100,
        network: crate::config::Network::Mainnet,
        max_open_files: 64,
        zebra_grpc_url: None,
        live_poll_interval_secs: poll_secs,
        max_reorg_depth: 100,
        grpc_payload_cache_blocks: 1,
        grpc_payload_cache_bytes: 1_000_000,
        grpc_payload_wait_ms: 10,
        enable_full_block_grpc: false,
        block_spool_path: scratch.join("spool"),
        live_pipeline_capacity: 4,
        orphan_capture_path: None,
        block_source: crate::config::BlockSourceKind::Rpc,
        rpc_concurrency: 1,
    }
}

/// A stored block that does not extend the indexed position is not a branch
/// that can be rolled back: the loop reports it and changes nothing.
#[tokio::test]
async fn live_loop_stops_at_a_disconnected_stored_block() {
    let _serial = ROLLBACK_TESTS.lock().await;
    let pool = test_pool().await;
    let w = writer().await;
    let base = 97_000_701u32;
    let miner = "tTESTdisconnected000000000000000000";
    let fixtures: Vec<serde_json::Value> =
        serde_json::from_str(include_str!("../tests/fixtures/parser-blocks.json")).unwrap();
    let template = fixtures
        .iter()
        .find(|block| block["network"] == "mainnet" && block["height"] == 419_200)
        .map(|block| hex::decode(block["hex"].as_str().unwrap()).unwrap())
        .unwrap();
    let (base_hash, base_raw) = chain_block(&template, &"00".repeat(32), base, 0);
    let (next_hash, next_raw) = chain_block(&template, &base_hash, base + 1, 1);
    let stray = format!("97d{:0>61}", "a");
    let clear = || async {
        cleanup(&pool, base, base + 1, &[miner]).await;
        sqlx::query(
            "DELETE FROM indexer_state WHERE key = 'last_indexed_height' OR key LIKE '%fail%'",
        )
        .execute(&pool)
        .await
        .unwrap();
    };
    clear().await;
    w.batch_insert_with_header_and_flows(base, &base_hash, 1, &[], &[], &header(1))
        .await
        .unwrap();
    let other_parent = ParsedBlockHeader {
        previous_block_hash: format!("97d{:0>61}", "b"),
        ..header(1)
    };
    let tx = coinbase_tx(&stray, base + 1, &stray, miner, 50);
    w.batch_insert_with_header_and_flows(base + 1, &stray, 1, &[tx], &[], &other_parent)
        .await
        .unwrap();
    w.update_checkpoint("last_indexed_height", &base.to_string())
        .await
        .unwrap();

    let node = std::sync::Arc::new(SwitchingNode {
        base,
        chains: vec![vec![base_hash.clone(), next_hash.clone()]],
        raw: [(base_hash, base_raw), (next_hash, next_raw)].into(),
        switches: Vec::new(),
        current: 0.into(),
        fail_once: None.into(),
    });
    let rpc = crate::db::ZebraRpc::for_url(&node.serve().await).unwrap();
    let scratch = std::env::temp_dir().join(format!("zecblock-stray-{}", std::process::id()));
    let indexer = crate::indexer::Indexer::new(live_config(&scratch, 1))
        .await
        .unwrap();
    let live = tokio::spawn(async move { indexer.live_with_rpc(rpc).await });
    let started = std::time::Instant::now();
    // Two failures: it keeps refusing on the next poll as well.
    while w
        .get_checkpoint_key("consecutive_failure_count")
        .await
        .unwrap()
        .unwrap_or(0)
        < 2
    {
        assert!(!live.is_finished(), "live loop stopped");
        assert!(started.elapsed().as_secs() < 30, "never reported");
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    live.abort();
    let _ = live.await;
    assert_eq!(w.get_checkpoint().await.unwrap(), Some(base));
    assert_eq!(
        w.get_block_hash_at_height(base + 1).await.unwrap(),
        Some(stray)
    );
    assert_eq!(address_row(&pool, miner).await, Some((50, 50, 0, 1)));
    clear().await;
    let _ = std::fs::remove_dir_all(&scratch);
}

/// The node changes branch while the live loop is catching up: two blocks of
/// the old branch are stored when the next hash comes from the new one. The
/// loop must end on the new branch only, archive the old one and not report a
/// failure.
#[tokio::test]
async fn live_loop_recovers_from_a_branch_switch_during_catch_up() {
    live_branch_switch(97_000_201, false, None, 0).await;
}

/// The node then returns to the first branch while the second is being
/// written. The first branch is canonical again and must not stay archived as
/// orphaned; only the block written from the second one is.
#[tokio::test]
async fn live_loop_recovers_when_the_node_switches_back() {
    live_branch_switch(97_000_301, true, None, 0).await;
}

/// As above, but the node fails once while the first branch is restored, so
/// the replacement finishes in a later batch. That batch sees no reorg and
/// must still clear the blocks it restores from the archive.
#[tokio::test]
async fn live_loop_links_orphans_after_an_interrupted_replacement() {
    live_branch_switch(97_000_401, true, Some(97_000_404), 0).await;
}

/// Blocks stored above the indexed position by a writer that stopped before
/// recording them, which then lose to another branch. They must be archived
/// and rolled back, not overwritten with their transactions left behind.
#[tokio::test]
async fn live_loop_rolls_back_blocks_stored_above_its_position() {
    live_branch_switch(97_000_501, false, None, 1).await;
    live_branch_switch(97_000_601, false, None, 3).await;
}

/// `stored_above` old-branch blocks are stored, but not recorded, before the
/// loop starts on a node that already has the new branch.
async fn live_branch_switch(
    base: u32,
    switch_back: bool,
    fail_once: Option<u32>,
    stored_above: usize,
) {
    let _serial = ROLLBACK_TESTS.lock().await;
    const POLL_SECS: u64 = 3;
    let pool = test_pool().await;
    let w = writer().await;
    let fixtures: Vec<serde_json::Value> =
        serde_json::from_str(include_str!("../tests/fixtures/parser-blocks.json")).unwrap();
    let template = fixtures
        .iter()
        .find(|block| block["network"] == "mainnet" && block["height"] == 419_200)
        .map(|block| hex::decode(block["hex"].as_str().unwrap()).unwrap())
        .unwrap();

    let mut raw = std::collections::HashMap::new();
    let (base_hash, base_raw) = chain_block(&template, &"00".repeat(32), base, 0);
    raw.insert(base_hash.clone(), base_raw);
    let mut branch = |id: u8, length: u32| {
        let mut hashes = vec![base_hash.clone()];
        for height in base + 1..=base + length {
            let (hash, bytes) = chain_block(&template, hashes.last().unwrap(), height, id);
            raw.insert(hash.clone(), bytes);
            hashes.push(hash);
        }
        hashes
    };
    // The interrupted case needs three orphans to stop between two of them.
    let (old, new) = (branch(1, 6), branch(2, 7));
    assert_ne!(old[1], new[1], "the branches must differ");
    let tip = base + 7;
    let clear = || async {
        let hashes: Vec<String> = old.iter().chain(&new).cloned().collect();
        clear_stale_archives(&pool, &[], &hashes).await;
        for sql in [
            "DELETE FROM transaction_outputs WHERE txid IN (SELECT txid FROM transactions WHERE block_height BETWEEN $1 AND $2)",
            "DELETE FROM transaction_inputs WHERE txid IN (SELECT txid FROM transactions WHERE block_height BETWEEN $1 AND $2)",
        ] {
            sqlx::query(sql)
                .bind(i64::from(base))
                .bind(i64::from(tip))
                .execute(&pool)
                .await
                .unwrap();
        }
        let touched: Vec<String> = sqlx::query_scalar(
            "SELECT DISTINCT address FROM address_transactions WHERE block_height BETWEEN $1 AND $2",
        )
        .bind(base as i32)
        .bind(tip as i32)
        .fetch_all(&pool)
        .await
        .unwrap();
        let touched: Vec<&str> = touched.iter().map(String::as_str).collect();
        cleanup(&pool, base, tip, &touched).await;
        sqlx::query(
            "DELETE FROM indexer_state WHERE key = 'last_indexed_height' OR key LIKE '%fail%'",
        )
        .execute(&pool)
        .await
        .unwrap();
    };
    clear().await;

    w.batch_insert_with_header_and_flows(base, &base_hash, 1, &[], &[], &header(1))
        .await
        .unwrap();
    w.update_checkpoint("last_indexed_height", &base.to_string())
        .await
        .unwrap();
    let mut switches = vec![("getblockhash", serde_json::json!(base + 4))];
    let mut chains = vec![old.clone(), new.clone(), old.clone(), old.clone()];
    let payee = "tTESTstoredabove0000000000000000000";
    let (canonical, orphans) = if stored_above > 0 {
        for (i, hash) in old.iter().enumerate().take(stored_above + 1).skip(1) {
            let header = ParsedBlockHeader {
                previous_block_hash: old[i - 1].clone(),
                ..header(1)
            };
            let height = base + i as u32;
            let tx = coinbase_tx(hash, height, hash, payee, 50);
            w.batch_insert_with_header_and_flows(height, hash, 1, &[tx], &[], &header)
                .await
                .unwrap();
        }
        assert_eq!(w.get_checkpoint().await.unwrap(), Some(base));
        chains = vec![new.clone()];
        switches.clear();
        let orphans = (1..=stored_above).map(|i| (old[i].clone(), true)).collect();
        (&new, orphans)
    } else if switch_back {
        switches.push(("getblock", serde_json::json!(new[1])));
        if fail_once.is_some() {
            // Same chain again: arms the failure once the restore has begun.
            switches.push(("getblock", serde_json::json!(old[1])));
        }
        (&old, vec![(new[1].clone(), true)])
    } else {
        (&new, (1..=3).map(|i| (old[i].clone(), true)).collect())
    };
    let end = base + canonical.len() as u32 - 1;
    let node = std::sync::Arc::new(SwitchingNode {
        base,
        chains,
        raw,
        switches,
        current: 0.into(),
        fail_once: fail_once.into(),
    });
    let rpc = crate::db::ZebraRpc::for_url(&node.serve().await).unwrap();
    let scratch = std::env::temp_dir().join(format!("zecblock-switch-{}", std::process::id()));
    let config = live_config(&scratch, POLL_SECS);
    let indexer = crate::indexer::Indexer::new(config).await.unwrap();
    let started = std::time::Instant::now();
    let live = tokio::spawn(async move { indexer.live_with_rpc(rpc).await });
    while w.get_checkpoint().await.unwrap() != Some(end) {
        if fail_once.is_none() {
            assert_eq!(
                w.get_state("last_failed_height").await.unwrap(),
                None,
                "a branch switch is not an indexing failure"
            );
        }
        assert!(!live.is_finished(), "live loop stopped");
        assert!(
            started.elapsed().as_secs() < 30,
            "never reached the new tip"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    let elapsed = started.elapsed();
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    live.abort();
    let _ = live.await;

    // The first recheck is immediate; a second switch in a row waits for a poll.
    // So does a failed fetch.
    let polls = 1.9 + f64::from(u8::from(switch_back)) + f64::from(u8::from(fail_once.is_some()));
    assert!(
        elapsed.as_secs_f64() < POLL_SECS as f64 * polls,
        "the reorg check waited for another poll: {elapsed:?}"
    );
    let stored: Vec<String> = sqlx::query_scalar(
        "SELECT hash FROM blocks WHERE height BETWEEN $1 AND $2 ORDER BY height",
    )
    .bind(i64::from(base))
    .bind(i64::from(tip))
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(&stored, canonical);
    let orphaned: Vec<(String, bool)> = sqlx::query_as(
        r#"SELECT b.hash, b.raw_hex IS NOT NULL AND EXISTS (
                      SELECT 1 FROM orphaned_transactions t WHERE t.block_hash = b.hash)
           FROM orphaned_blocks b WHERE b.height BETWEEN $1 AND $2 ORDER BY b.height"#,
    )
    .bind(i64::from(base))
    .bind(i64::from(tip))
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(orphaned, orphans);
    let left_behind: i64 = sqlx::query_scalar(
        "SELECT (SELECT COUNT(*) FROM transactions WHERE txid = ANY($1)) + (SELECT COUNT(*) FROM address_transactions WHERE address = $2) + (SELECT COUNT(*) FROM addresses WHERE address = $2)",
    )
    .bind(&old)
    .bind(payee)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(left_behind, 0, "orphaned transactions must be removed");
    assert_eq!(
        w.get_state("last_failed_height").await.unwrap(),
        None,
        "a branch switch is not an indexing failure"
    );

    clear().await;
    let _ = std::fs::remove_dir_all(&scratch);
}

/// Cases where removing a delta is not enough: a transaction with a second
/// movement row left by an interrupted write, and an older block whose time is
/// later than every recent one.
#[tokio::test]
async fn rollback_summaries_match_the_ledger_in_unusual_histories() {
    let _serial = ROLLBACK_TESTS.lock().await;
    let pool = test_pool().await;
    let w = writer().await;
    let from = 97_010_000u32;
    let to = from + 5_001;
    let (payee, late) = (
        "tTESTunusualpayee00000000000000000",
        "tTESTunusuallate000000000000000000",
    );
    let id = |tag: &str| format!("97a{tag:0>61}");
    let clear = || async {
        clear_stale_archives(&pool, &[], &["a", "b", "c", "d", "e", "f"].map(id)).await;
        for table in ["transaction_outputs", "transaction_inputs"] {
            sqlx::query(&format!("DELETE FROM {table} WHERE txid LIKE '97a%'"))
                .execute(&pool)
                .await
                .unwrap();
        }
        cleanup(&pool, from, to, &[payee, late]).await;
    };
    let write = |height: u32,
                 block: &'static str,
                 time: u64,
                 tx: &'static str,
                 to: &'static str| {
        let w = &w;
        async move {
            let (block, tx) = (format!("97a{block:0>61}"), format!("97a{tx:0>61}"));
            let tx = coinbase_tx(&tx, height, &block, to, 10);
            w.batch_insert_with_header_and_flows(height, &block, time, &[tx], &[], &header(time))
                .await
                .unwrap();
        }
    };
    clear().await;

    // X is stored at one height, replaced there without a rollback, then
    // mined again above it.
    write(from, "a", 1_700_000_000, "1", payee).await;
    write(from + 1, "b", 1_700_000_100, "2", payee).await;
    write(from + 1, "c", 1_700_000_100, "3", late).await;
    write(from + 2, "d", 1_700_000_200, "2", payee).await;
    w.rollback_from_height(from + 2, "duplicate movement")
        .await
        .unwrap();
    assert_eq!(address_row(&pool, payee).await, Some((10, 10, 0, 1)));
    clear().await;

    const T: u64 = 1_700_000_000;
    write(from, "a", T + 5_399, "4", late).await;
    write(from + 5_000, "e", T + 5_005, "5", late).await;
    write(from + 5_001, "f", T + 5_400, "6", late).await;
    w.rollback_from_height(from + 5_001, "late old block")
        .await
        .unwrap();
    let last_seen: i64 =
        sqlx::query_scalar("SELECT last_seen::bigint FROM addresses WHERE address = $1")
            .bind(late)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(last_seen, T as i64 + 5_399);
    clear().await;
}
