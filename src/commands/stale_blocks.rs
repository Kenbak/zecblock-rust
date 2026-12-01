//! `replace-stale-blocks`: find stored historical blocks that are not on the
//! node's chain and replace them with the node's blocks.
//!
//! Blocks indexed before reorg handling existed can still hold a side-chain
//! block. Such a block keeps a phantom coinbase, and the canonical block's
//! transactions are missing, so later inputs that spend them cannot resolve.
//! This command compares every stored hash in a bounded range with the node
//! (read-only), and without `--dry-run` replaces each stale height in
//! ascending order. Run `integrity repair` over the same range afterwards.

use crate::config::Config;
use crate::db::{PostgresWriter, ZebraRpc};
use sqlx::Row;
use std::collections::BTreeMap;

/// Heights this close to the indexed tip belong to the live writer and its
/// reorg handling.
const TIP_MARGIN_BLOCKS: u32 = 100;
const HASH_WINDOW: u32 = 50_000;

#[derive(Debug, Clone, PartialEq, Eq)]
struct StaleHeight {
    height: u32,
    stored: Option<String>,
    node: String,
}

/// Heights whose stored hash differs from the node's, including heights
/// with no stored block. Heights the node does not have are an error.
fn stale_heights(
    from: u32,
    to: u32,
    stored: &BTreeMap<u32, String>,
    node: &BTreeMap<u32, String>,
) -> Result<Vec<StaleHeight>, String> {
    let mut stale = Vec::new();
    for height in from..=to {
        let node_hash = node
            .get(&height)
            .ok_or_else(|| format!("node returned no hash for {height}"))?;
        let stored_hash = stored.get(&height);
        if stored_hash != Some(node_hash) {
            stale.push(StaleHeight {
                height,
                stored: stored_hash.cloned(),
                node: node_hash.clone(),
            });
        }
    }
    Ok(stale)
}

/// Contiguous runs, for a compact report.
fn runs(heights: &[u32]) -> Vec<(u32, u32)> {
    let mut runs: Vec<(u32, u32)> = Vec::new();
    for &height in heights {
        match runs.last_mut() {
            Some((_, end)) if *end + 1 == height => *end = height,
            _ => runs.push((height, height)),
        }
    }
    runs
}

async fn node_hashes(
    rpc: &ZebraRpc,
    from: u32,
    to: u32,
    concurrency: usize,
) -> Result<BTreeMap<u32, String>, String> {
    let mut hashes = BTreeMap::new();
    let mut next = from;
    while next <= to {
        let mut tasks = tokio::task::JoinSet::new();
        for height in next..=to.min(next.saturating_add(concurrency as u32 - 1)) {
            let rpc = rpc.clone();
            tasks.spawn(async move { (height, rpc.get_block_hash(height as u64).await) });
        }
        while let Some(joined) = tasks.join_next().await {
            let (height, hash) = joined.map_err(|e| format!("hash task failed: {e}"))?;
            hashes.insert(
                height,
                hash.map_err(|e| format!("getblockhash {height}: {e}"))?,
            );
        }
        next = match next.checked_add(concurrency as u32) {
            Some(next) => next,
            None => break,
        };
    }
    Ok(hashes)
}

pub(crate) async fn run(
    config: &Config,
    from: u32,
    to: u32,
    dry_run: bool,
    max_blocks: usize,
) -> Result<(), String> {
    if config.database_url.is_empty() {
        return Err("DATABASE_URL not configured".into());
    }
    if from > to {
        return Err("invalid height range".into());
    }
    let concurrency = config.rpc_concurrency.clamp(1, 16);
    let rpc = ZebraRpc::from_env().map_err(|e| format!("RPC not configured: {e}"))?;
    let postgres = PostgresWriter::connect(&config.database_url)
        .await
        .map_err(|e| format!("PostgreSQL error: {e}"))?;

    let indexed_tip: Option<i64> = sqlx::query_scalar("SELECT MAX(height) FROM blocks")
        .fetch_one(postgres.pool())
        .await
        .map_err(|e| format!("indexed tip query failed: {e}"))?;
    let limit = indexed_tip
        .and_then(|tip| u32::try_from(tip).ok())
        .ok_or("no indexed blocks")?
        .saturating_sub(TIP_MARGIN_BLOCKS);
    if to > limit {
        return Err(format!(
            "--to {to} is within {TIP_MARGIN_BLOCKS} blocks of the indexed tip; use --to {limit} or lower"
        ));
    }

    let mut stale = Vec::new();
    let mut window_start = from;
    loop {
        let window_end = to.min(window_start.saturating_add(HASH_WINDOW - 1));
        let stored: BTreeMap<u32, String> =
            sqlx::query("SELECT height, hash FROM blocks WHERE height BETWEEN $1 AND $2")
                .bind(window_start as i64)
                .bind(window_end as i64)
                .fetch_all(postgres.pool())
                .await
                .map_err(|e| format!("stored hash query failed: {e}"))?
                .into_iter()
                .map(|row| (row.get::<i64, _>("height") as u32, row.get("hash")))
                .collect();
        let node = node_hashes(&rpc, window_start, window_end, concurrency).await?;
        stale.extend(stale_heights(window_start, window_end, &stored, &node)?);
        println!(
            "compared {window_start}..={window_end}: {} stale so far",
            stale.len()
        );
        if window_end == to {
            break;
        }
        window_start = window_end + 1;
    }

    let heights: Vec<u32> = stale.iter().map(|s| s.height).collect();
    let missing = stale.iter().filter(|s| s.stored.is_none()).count();
    let ranges = runs(&heights);
    println!(
        "stale-blocks range={from}..={to} stale={} missing={missing} runs={}",
        stale.len(),
        ranges.len()
    );
    for (start, end) in ranges.iter().take(20) {
        println!("  {start}..={end}");
    }
    if ranges.len() > 20 {
        println!("  … {} more runs", ranges.len() - 20);
    }
    if dry_run || stale.is_empty() {
        if dry_run && !stale.is_empty() {
            println!(
                "dry-run: would replace {} blocks with the node's",
                stale.len()
            );
        }
        return Ok(());
    }
    if stale.len() > max_blocks {
        return Err(format!(
            "{} stale blocks exceed --max-blocks {max_blocks}; narrow the range or raise the limit",
            stale.len()
        ));
    }

    let indexer = crate::indexer::Indexer::new(config.clone()).await?;
    let (mut removed, mut moved, mut written, mut flagged) = (0u64, 0u64, 0u64, 0u64);
    for (done, item) in stale.iter().enumerate() {
        let outcome = indexer
            .replace_stale_block(&rpc, item.height, &item.node, item.stored.as_deref())
            .await?;
        removed += outcome.eviction.removed_transactions;
        moved += outcome.eviction.moved_transactions;
        written += outcome.written_transactions;
        flagged += outcome.spent_flagged;
        if (done + 1) % 100 == 0 || done + 1 == stale.len() {
            println!(
                "replaced {}/{} (last {})",
                done + 1,
                stale.len(),
                item.height
            );
        }
    }
    println!(
        "replaced={} removed_transactions={removed} moved_transactions={moved} \
         written_transactions={written} spent_flagged={flagged}",
        stale.len()
    );
    println!("next: run `integrity repair` over {from}..={to}");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn map(entries: &[(u32, &str)]) -> BTreeMap<u32, String> {
        entries.iter().map(|(h, s)| (*h, s.to_string())).collect()
    }

    #[test]
    fn mismatched_and_missing_heights_are_stale() {
        let stored = map(&[(1, "a"), (2, "x"), (4, "d")]);
        let node = map(&[(1, "a"), (2, "b"), (3, "c"), (4, "d")]);
        let stale = stale_heights(1, 4, &stored, &node).unwrap();
        assert_eq!(
            stale,
            vec![
                StaleHeight {
                    height: 2,
                    stored: Some("x".into()),
                    node: "b".into()
                },
                StaleHeight {
                    height: 3,
                    stored: None,
                    node: "c".into()
                },
            ]
        );
    }

    #[test]
    fn a_height_the_node_lacks_is_an_error() {
        let stored = map(&[(1, "a")]);
        let node = map(&[]);
        assert!(stale_heights(1, 1, &stored, &node).is_err());
    }

    #[test]
    fn runs_group_contiguous_heights() {
        assert_eq!(runs(&[1, 2, 3, 7, 9, 10]), vec![(1, 3), (7, 7), (9, 10)]);
        assert!(runs(&[]).is_empty());
    }
}
