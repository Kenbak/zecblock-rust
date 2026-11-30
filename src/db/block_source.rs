//! Block bodies for the offline tools (backfill, repair, verify, compare,
//! validate, benchmark, inspect, backfill-scripts).
//!
//! Zakura 1.9.0 (state format v32) moved finalized transaction bodies out of
//! RocksDB into `static_files/`. RocksDB still holds headers and indexes, so
//! the old direct reader saw every block as having 0 transactions. These tools
//! now read bodies from the node's JSON-RPC, the interface live mode already
//! uses, and keep the RocksDB reader only for pre-v32 state directories.
//!
//! Every block from either source is checked against its own header before a
//! caller sees it: at least one transaction, and the transactions' merkle root
//! must equal the header's. A source that loses bodies therefore fails loudly
//! instead of producing empty or partial blocks.

use crate::config::{BlockSourceKind, Config, Network};
use crate::db::rocks::StateLayout;
use crate::db::{ParsedBlockHeader, PostgresWriter, ZebraRpc, ZebraState};
use crate::indexer::TransactionParser;
use crate::models::Transaction;
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::io::Cursor;
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio::task::{JoinHandle, JoinSet};
use zakura_chain::block::{self, merkle, Block, Header, MAX_BLOCK_BYTES};
use zakura_chain::serialization::{ZcashDeserialize, ZcashSerialize};
use zakura_chain::transaction::{self, Transaction as ChainTransaction};

/// One block's raw transactions, already checked against its header.
#[derive(Debug, Clone)]
pub struct SourcedBlock {
    pub height: u32,
    /// Display-order block hash.
    pub hash: String,
    pub header: ParsedBlockHeader,
    /// `(index in block, raw transaction bytes)`, in block order, never empty.
    pub transactions: Vec<(u16, Vec<u8>)>,
}

impl SourcedBlock {
    /// Serialized size of the transactions (the block minus its header).
    pub fn body_bytes(&self) -> u64 {
        self.transactions
            .iter()
            .map(|(_, raw)| raw.len() as u64)
            .sum()
    }

    /// Parse every transaction with the indexer's parser.
    pub fn parse(&self, network: Network) -> Result<Vec<Transaction>, String> {
        self.transactions
            .iter()
            .map(|(index, raw)| {
                TransactionParser::parse(raw, self.height, &self.hash, network)
                    .map_err(|e| format!("Parse error at {}:{index}: {e}", self.height))
            })
            .collect()
    }
}

/// Refuse a body that does not belong to `header`: no transactions at all
/// (every valid block has a coinbase), or transactions whose merkle root
/// differs from the header's, which catches missing, extra or reordered ones.
pub fn check_body_against_header(
    height: u32,
    header: &Header,
    tx_hashes: &[transaction::Hash],
) -> Result<(), String> {
    if tx_hashes.is_empty() {
        return Err(format!(
            "block {height}: the header exists but the source returned 0 transactions; \
             refusing to index an empty block (Zakura state v32 keeps bodies outside RocksDB)"
        ));
    }
    let root: merkle::Root = tx_hashes.iter().copied().collect();
    if root != header.merkle_root {
        return Err(format!(
            "block {height}: the {} transaction(s) from the source do not match the header's \
             merkle root; refusing a partial or wrong body",
            tx_hashes.len()
        ));
    }
    Ok(())
}

/// Which source an operator's choice resolves to for a state directory.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChosenSource {
    Rocks,
    Rpc,
}

/// Resolve `kind` for a state directory with `layout` (`None`: no directory).
/// `auto` uses RocksDB only where it still holds the bodies.
pub fn choose_source(
    kind: BlockSourceKind,
    layout: Option<StateLayout>,
    path: &std::path::Path,
) -> Result<ChosenSource, String> {
    match (kind, layout) {
        (BlockSourceKind::Rpc, _) => Ok(ChosenSource::Rpc),
        (BlockSourceKind::Auto, Some(layout)) if layout.has_rocks_bodies() => {
            Ok(ChosenSource::Rocks)
        }
        (BlockSourceKind::Auto, _) => Ok(ChosenSource::Rpc),
        (BlockSourceKind::Rocksdb, None) => Err(format!("Zebra state not found at: {path:?}")),
        (BlockSourceKind::Rocksdb, Some(layout)) if layout.has_rocks_bodies() => {
            Ok(ChosenSource::Rocks)
        }
        (BlockSourceKind::Rocksdb, Some(layout)) => Err(layout.refusal(path)),
    }
}

/// Where an offline tool reads blocks.
pub enum BlockSource {
    /// Pre-v32 RocksDB `tx_by_loc`. Reads one block at a time.
    Rocks(Arc<ZebraState>),
    /// The node's JSON-RPC, at most `concurrency` requests in flight.
    Rpc { rpc: ZebraRpc, concurrency: usize },
}

impl BlockSource {
    /// Open the source `config.block_source` selects.
    pub fn open(config: &Config) -> Result<Self, String> {
        Self::open_kind(config, config.block_source, None)
    }

    /// Open the source `kind` selects, reusing an open RocksDB handle.
    pub fn open_kind(
        config: &Config,
        kind: BlockSourceKind,
        state: Option<Arc<ZebraState>>,
    ) -> Result<Self, String> {
        let path = &config.zebra_state_path;
        let layout = path.exists().then(|| StateLayout::detect(path));
        let source = match choose_source(kind, layout, path)? {
            ChosenSource::Rpc => BlockSource::Rpc {
                rpc: ZebraRpc::from_env()?,
                concurrency: config
                    .rpc_concurrency
                    .clamp(1, crate::config::MAX_RPC_CONCURRENCY),
            },
            ChosenSource::Rocks => {
                let state = match state {
                    Some(state) => state,
                    None => Arc::new(ZebraState::open(config)?),
                };
                // Include blocks the node has not flushed to SST files yet.
                state.catch_up_with_primary()?;
                BlockSource::Rocks(state)
            }
        };
        let why = match layout {
            Some(StateLayout::StaticFileBodies { .. }) => " (state keeps bodies in static_files/)",
            None => " (no state directory)",
            _ => "",
        };
        eprintln!("📦 Block source: {}{}", source.describe(), why);
        Ok(source)
    }

    pub fn describe(&self) -> String {
        match self {
            BlockSource::Rocks(_) => "rocksdb".to_string(),
            BlockSource::Rpc { concurrency, .. } => format!("rpc (concurrency {concurrency})"),
        }
    }

    fn concurrency(&self) -> usize {
        match self {
            BlockSource::Rocks(_) => 1,
            BlockSource::Rpc { concurrency, .. } => *concurrency,
        }
    }

    /// Highest block the source can serve.
    pub async fn tip(&self) -> Result<u32, String> {
        match self {
            BlockSource::Rocks(state) => state.get_tip_height(),
            BlockSource::Rpc { rpc, .. } => u32::try_from(rpc.get_block_count().await?)
                .map_err(|_| "RPC tip out of range".to_string()),
        }
    }

    /// One block, checked against its header.
    pub async fn block(&self, height: u32) -> Result<SourcedBlock, String> {
        match self {
            BlockSource::Rocks(state) => rocks_block(state, height),
            BlockSource::Rpc { rpc, .. } => rpc_block(rpc, height).await,
        }
    }

    /// Blocks `from..=to` in order, prefetching up to the source's concurrency.
    /// Stops after the first error, which is delivered.
    pub fn blocks(
        self: &Arc<Self>,
        from: u32,
        to: u32,
    ) -> mpsc::Receiver<Result<SourcedBlock, String>> {
        let window = self.concurrency();
        let (sender, receiver) = mpsc::channel(window);
        let source = Arc::clone(self);
        tokio::spawn(async move {
            let mut pending: VecDeque<JoinHandle<Result<SourcedBlock, String>>> = VecDeque::new();
            let mut heights = from..=to;
            loop {
                while pending.len() < window {
                    let Some(height) = heights.next() else {
                        break;
                    };
                    let task_source = Arc::clone(&source);
                    pending.push_back(tokio::spawn(async move { task_source.block(height).await }));
                }
                let Some(task) = pending.pop_front() else {
                    break;
                };
                let result = task
                    .await
                    .unwrap_or_else(|error| Err(format!("block fetch task failed: {error}")));
                let failed = result.is_err();
                if sender.send(result).await.is_err() || failed {
                    for task in pending {
                        task.abort();
                    }
                    break;
                }
            }
        });
        receiver
    }

    /// Raw bytes of one transaction by display-order txid.
    pub async fn transaction(&self, txid: &str) -> Result<Vec<u8>, String> {
        let raw = match self {
            BlockSource::Rocks(state) => {
                let mut internal: [u8; 32] = hex::decode(txid)
                    .ok()
                    .and_then(|bytes| bytes.try_into().ok())
                    .ok_or_else(|| format!("invalid txid {txid}"))?;
                internal.reverse();
                let (height, index) = state.get_tx_loc_by_hash(&internal)?;
                state.get_transaction_by_loc(height, index)?
            }
            BlockSource::Rpc { rpc, .. } => {
                hex::decode(rpc.get_raw_transaction_hex(txid).await?)
                    .map_err(|e| format!("invalid transaction hex for {txid}: {e}"))?
            }
        };
        let decoded = transaction_hash(&raw)?.to_string();
        if decoded != txid {
            return Err(format!("source returned transaction {decoded} for {txid}"));
        }
        Ok(raw)
    }

    /// Fill every transparent input's value and address and compute fees.
    /// Same-block outputs win, then `postgres` (when given), then the source.
    pub async fn resolve_inputs(
        &self,
        postgres: Option<&PostgresWriter>,
        transactions: &mut [Transaction],
        network: Network,
    ) -> Result<(), String> {
        match self {
            BlockSource::Rocks(state) => {
                TransactionParser::resolve_block_inputs(transactions, state)
            }
            BlockSource::Rpc { rpc, concurrency } => {
                resolve_inputs_rpc(rpc, *concurrency, postgres, transactions, network).await
            }
        }
    }
}

fn transaction_hash(raw: &[u8]) -> Result<transaction::Hash, String> {
    ChainTransaction::zcash_deserialize(&mut Cursor::new(raw))
        .map(|tx| tx.hash())
        .map_err(|e| format!("Failed to deserialize transaction: {e:?}"))
}

fn rocks_block(state: &ZebraState, height: u32) -> Result<SourcedBlock, String> {
    let hash_bytes = state.get_block_hash(height)?;
    let header = state.get_chain_header(height)?;
    if block::Hash::from(&header).0 != hash_bytes {
        return Err(format!(
            "block {height}: RocksDB header does not hash to hash_by_height"
        ));
    }
    let transactions = state.iter_block_transactions(height)?;
    let hashes = transactions
        .iter()
        .map(|(_, raw)| transaction_hash(raw))
        .collect::<Result<Vec<_>, _>>()?;
    check_body_against_header(height, &header, &hashes)?;
    Ok(SourcedBlock {
        height,
        hash: crate::util::display_hash(&hash_bytes),
        header: ParsedBlockHeader::from_chain_header(&header),
        transactions,
    })
}

/// `getblockhash`, `getblock 0` (raw) and `getblock 1` (the node's own
/// transaction list and tree roots) for one height.
async fn rpc_block(rpc: &ZebraRpc, height: u32) -> Result<SourcedBlock, String> {
    let hash = rpc.get_block_hash(u64::from(height)).await?;
    let raw_hex = rpc.get_raw_block_hex(&hash).await?;
    if raw_hex.len() as u64 > MAX_BLOCK_BYTES.saturating_mul(2) {
        return Err(format!(
            "block {height}: raw block exceeds {MAX_BLOCK_BYTES} bytes"
        ));
    }
    let raw = hex::decode(raw_hex).map_err(|e| format!("invalid block hex at {height}: {e}"))?;
    let block = Block::zcash_deserialize(&mut Cursor::new(&raw))
        .map_err(|e| format!("failed to deserialize block {height}: {e:?}"))?;
    if block.hash().to_string() != hash {
        return Err(format!(
            "block {height}: decoded hash differs from getblockhash {hash}"
        ));
    }
    let hashes: Vec<transaction::Hash> = block.transactions.iter().map(|tx| tx.hash()).collect();
    check_body_against_header(height, &block.header, &hashes)?;
    if block.coinbase_height().map(|h| h.0) != Some(height) {
        return Err(format!("block {height}: coinbase height mismatch"));
    }

    let info = rpc.get_block(&hash).await?;
    if info.hash != hash {
        return Err(format!(
            "block {height}: getblock metadata is for {}",
            info.hash
        ));
    }
    if let Some(node_txids) = info.txids() {
        let decoded: Vec<String> = hashes.iter().map(ToString::to_string).collect();
        if node_txids != decoded {
            return Err(format!(
                "block {height}: node lists {} transaction(s) but the raw block has {}",
                node_txids.len(),
                decoded.len()
            ));
        }
    }

    let mut header = ParsedBlockHeader::from_chain_header(&block.header);
    // Same normalization as live mode: an unusable root is stored as NULL.
    let checked = |pool: &str, root: Option<String>| {
        crate::db::rpc::normalize_root_hex(root).unwrap_or_else(|error| {
            tracing::warn!(height, pool, %error, "node reported an unusable tree root");
            None
        })
    };
    header.final_sapling_root = checked("sapling", info.finalsaplingroot.clone());
    header.final_orchard_root = checked("orchard", info.finalorchardroot.clone());
    header.difficulty = info.difficulty;

    let mut transactions = Vec::with_capacity(block.transactions.len());
    for (index, tx) in block.transactions.iter().enumerate() {
        let index =
            u16::try_from(index).map_err(|_| format!("block {height}: too many transactions"))?;
        let mut bytes = Vec::new();
        tx.zcash_serialize(&mut bytes)
            .map_err(|e| format!("serialize error at {height}:{index}: {e}"))?;
        transactions.push((index, bytes));
    }
    Ok(SourcedBlock {
        height,
        hash,
        header,
        transactions,
    })
}

/// Same-block outputs first, then `postgres`, then `getrawtransaction` with at
/// most `concurrency` requests in flight. Only the referenced outputs of each
/// fetched transaction are kept.
async fn resolve_inputs_rpc(
    rpc: &ZebraRpc,
    concurrency: usize,
    postgres: Option<&PostgresWriter>,
    transactions: &mut [Transaction],
    network: Network,
) -> Result<(), String> {
    let current: HashMap<(String, u32), (i64, Option<String>)> = transactions
        .iter()
        .flat_map(|tx| {
            tx.vout
                .iter()
                .map(move |o| ((tx.txid.clone(), o.n), (o.value, o.address.clone())))
        })
        .collect();
    let mut references: Vec<(String, u32)> = transactions
        .iter()
        .flat_map(|tx| {
            tx.vin
                .iter()
                .filter(|i| !i.is_coinbase)
                .map(|i| (i.txid.clone(), i.vout))
        })
        .filter(|key| !current.contains_key(key))
        .collect();
    references.sort_unstable();
    references.dedup();

    let mut resolved = current;
    if let Some(postgres) = postgres {
        let stored = postgres
            .get_prev_outputs(&references)
            .await
            .map_err(|e| format!("prevout database lookup failed: {e}"))?;
        resolved.extend(stored);
    }

    let mut missing: BTreeMap<String, BTreeSet<u32>> = BTreeMap::new();
    for key in references.iter().filter(|key| !resolved.contains_key(*key)) {
        missing.entry(key.0.clone()).or_default().insert(key.1);
    }

    let mut tasks = JoinSet::new();
    let mut queue = missing.into_iter();
    loop {
        while tasks.len() < concurrency.max(1) {
            let Some((txid, indexes)) = queue.next() else {
                break;
            };
            let rpc = rpc.clone();
            tasks.spawn(async move { fetch_prev_outputs(&rpc, txid, indexes, network).await });
        }
        let Some(joined) = tasks.join_next().await else {
            break;
        };
        let outputs = joined.map_err(|e| format!("prevout fetch task failed: {e}"))??;
        resolved.extend(outputs);
    }

    for tx in transactions.iter_mut() {
        if tx.is_coinbase() {
            tx.fee = None;
            continue;
        }
        let mut total = 0i64;
        for input in tx.vin.iter_mut() {
            let (value, address) = resolved
                .get(&(input.txid.clone(), input.vout))
                .cloned()
                .ok_or_else(|| {
                    format!(
                        "unresolved prevout {}:{} for {}",
                        input.txid, input.vout, tx.txid
                    )
                })?;
            input.value = Some(value);
            input.address = address;
            total = total
                .checked_add(value)
                .ok_or_else(|| format!("transparent input overflow for {}", tx.txid))?;
        }
        tx.transparent_value_in = total;
        tx.fee = tx.compute_fee()?;
    }
    Ok(())
}

type PrevOutputs = Vec<((String, u32), (i64, Option<String>))>;

async fn fetch_prev_outputs(
    rpc: &ZebraRpc,
    txid: String,
    indexes: BTreeSet<u32>,
    network: Network,
) -> Result<PrevOutputs, String> {
    let raw = hex::decode(rpc.get_raw_transaction_hex(&txid).await?)
        .map_err(|e| format!("invalid prevout hex for {txid}: {e}"))?;
    let parsed = TransactionParser::parse(&raw, 0, "", network)?;
    if parsed.txid != txid {
        return Err(format!(
            "node returned transaction {} for prevout {txid}",
            parsed.txid
        ));
    }
    indexes
        .into_iter()
        .map(|index| {
            let output = parsed
                .vout
                .get(index as usize)
                .ok_or_else(|| format!("missing prevout {txid}:{index}"))?;
            Ok((
                (txid.clone(), index),
                (output.value, output.address.clone()),
            ))
        })
        .collect()
}

/// Keeps the most recent block so per-transaction tools that walk rows in
/// height order fetch each block once.
pub struct BlockCache<'a> {
    source: &'a BlockSource,
    last: Option<SourcedBlock>,
}

impl<'a> BlockCache<'a> {
    pub fn new(source: &'a BlockSource) -> Self {
        Self { source, last: None }
    }

    pub async fn block(&mut self, height: u32) -> Result<&SourcedBlock, String> {
        if self.last.as_ref().map(|block| block.height) != Some(height) {
            self.last = Some(self.source.block(height).await?);
        }
        self.last
            .as_ref()
            .ok_or_else(|| format!("block {height} not cached"))
    }

    /// Raw transaction `index` of block `height`, and the block hash.
    pub async fn transaction(
        &mut self,
        height: u32,
        index: u16,
    ) -> Result<(String, Vec<u8>), String> {
        let block = self.block(height).await?;
        let raw = block
            .transactions
            .iter()
            .find(|(position, _)| *position == index)
            .map(|(_, raw)| raw.clone())
            .ok_or_else(|| {
                format!(
                    "block {height} has {} transaction(s); index {index} does not exist",
                    block.transactions.len()
                )
            })?;
        Ok((block.hash.clone(), raw))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::{Path, PathBuf};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    struct Fixture {
        network: Network,
        height: u32,
        hash: String,
        txids: Vec<String>,
        raw: Vec<u8>,
    }

    fn fixture(height: u32) -> Fixture {
        let blocks: serde_json::Value =
            serde_json::from_str(include_str!("../../tests/fixtures/parser-blocks.json")).unwrap();
        let block = blocks
            .as_array()
            .unwrap()
            .iter()
            .find(|block| block["height"] == height && block["network"] == "mainnet")
            .unwrap();
        Fixture {
            network: Network::Mainnet,
            height,
            hash: block["hash"].as_str().unwrap().to_string(),
            txids: block["txids"]
                .as_array()
                .unwrap()
                .iter()
                .map(|txid| txid.as_str().unwrap().to_string())
                .collect(),
            raw: hex::decode(block["hex"].as_str().unwrap()).unwrap(),
        }
    }

    fn decode(raw: &[u8]) -> Block {
        Block::zcash_deserialize(&mut Cursor::new(raw)).unwrap()
    }

    fn encode(block: &Block) -> Vec<u8> {
        let mut bytes = Vec::new();
        block.zcash_serialize(&mut bytes).unwrap();
        bytes
    }

    /// A temporary directory removed when the test ends.
    struct Scratch(PathBuf);

    impl Scratch {
        fn new(name: &str) -> Self {
            let dir = std::env::temp_dir().join(format!(
                "cipherscan-block-source-{}-{}-{}",
                name,
                std::process::id(),
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_nanos()
            ));
            std::fs::create_dir_all(&dir).unwrap();
            Self(dir)
        }
    }

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn header_check_accepts_the_real_body_and_refuses_empty_or_partial_ones() {
        let fixture = fixture(419_199);
        let block = decode(&fixture.raw);
        let hashes: Vec<_> = block.transactions.iter().map(|tx| tx.hash()).collect();
        assert_eq!(hashes.len(), 10);
        check_body_against_header(fixture.height, &block.header, &hashes).unwrap();

        let empty = check_body_against_header(fixture.height, &block.header, &[]).unwrap_err();
        assert!(empty.contains("0 transactions"), "{empty}");

        let partial =
            check_body_against_header(fixture.height, &block.header, &hashes[..9]).unwrap_err();
        assert!(partial.contains("merkle root"), "{partial}");

        let mut reordered = hashes.clone();
        reordered.swap(1, 2);
        assert!(check_body_against_header(fixture.height, &block.header, &reordered).is_err());
    }

    #[test]
    fn state_layout_detects_static_file_bodies() {
        let legacy_root = Scratch::new("legacy");
        let legacy = legacy_root.0.join("state/v30/testnet");
        std::fs::create_dir_all(&legacy).unwrap();
        std::fs::write(legacy.join("version"), "30.1.0").unwrap();
        assert_eq!(
            StateLayout::detect(&legacy),
            StateLayout::RocksBodies { format: Some(30) }
        );

        // Old `minor.patch` version files fall back to the directory name.
        let old_version_root = Scratch::new("old");
        let old_version = old_version_root.0.join("state/v27/mainnet");
        std::fs::create_dir_all(&old_version).unwrap();
        std::fs::write(old_version.join("version"), "3.0").unwrap();
        assert!(StateLayout::detect(&old_version).has_rocks_bodies());

        let named_root = Scratch::new("named");
        let named = named_root.0.join("state/v32/mainnet");
        std::fs::create_dir_all(&named).unwrap();
        assert_eq!(
            StateLayout::detect(&named),
            StateLayout::StaticFileBodies { format: Some(32) }
        );

        let versioned_root = Scratch::new("versioned");
        let versioned = versioned_root.0.join("custom");
        std::fs::create_dir_all(&versioned).unwrap();
        // Zakura 1.9.0 testnet writes build metadata after the patch number.
        std::fs::write(versioned.join("version"), "32.0.0+indexer\n").unwrap();
        assert!(!StateLayout::detect(&versioned).has_rocks_bodies());

        // A static_files directory wins even when names say otherwise.
        let moved_root = Scratch::new("moved");
        let moved = moved_root.0.join("state/v30/testnet");
        std::fs::create_dir_all(moved.join("static_files")).unwrap();
        assert!(!StateLayout::detect(&moved).has_rocks_bodies());
    }

    #[test]
    fn source_choice_refuses_rocksdb_on_v32_and_auto_switches_to_rpc() {
        let path = Path::new("/state/v32/mainnet");
        let legacy = Some(StateLayout::RocksBodies { format: Some(30) });
        let v32 = Some(StateLayout::StaticFileBodies { format: Some(32) });

        assert_eq!(
            choose_source(BlockSourceKind::Auto, legacy, path),
            Ok(ChosenSource::Rocks)
        );
        assert_eq!(
            choose_source(BlockSourceKind::Auto, v32, path),
            Ok(ChosenSource::Rpc)
        );
        assert_eq!(
            choose_source(BlockSourceKind::Auto, None, path),
            Ok(ChosenSource::Rpc)
        );
        assert_eq!(
            choose_source(BlockSourceKind::Rpc, legacy, path),
            Ok(ChosenSource::Rpc)
        );
        assert_eq!(
            choose_source(BlockSourceKind::Rocksdb, legacy, path),
            Ok(ChosenSource::Rocks)
        );
        let refused = choose_source(BlockSourceKind::Rocksdb, v32, path).unwrap_err();
        assert!(
            refused.contains("refusing") && refused.contains("v32"),
            "{refused}"
        );
        assert!(choose_source(BlockSourceKind::Rocksdb, None, path).is_err());
    }

    /// Write the RocksDB rows the reader uses for one block, with or without
    /// the `tx_by_loc` bodies (v32 keeps headers and indexes only).
    fn write_rocks_state(path: &Path, fixture: &Fixture, with_bodies: bool) {
        use rocksdb::{Options, DB};
        let block = decode(&fixture.raw);
        let mut options = Options::default();
        options.create_if_missing(true);
        options.create_missing_column_families(true);
        let families = [
            "hash_by_height",
            "block_header_by_height",
            "tx_by_loc",
            "hash_by_tx_loc",
        ];
        let db = DB::open_cf(&options, path, families).unwrap();
        let height = fixture.height.to_be_bytes();
        let height_key = &height[1..];
        let mut hash = block.hash().0;
        db.put_cf(db.cf_handle("hash_by_height").unwrap(), height_key, hash)
            .unwrap();
        let mut header = Vec::new();
        block.header.zcash_serialize(&mut header).unwrap();
        db.put_cf(
            db.cf_handle("block_header_by_height").unwrap(),
            height_key,
            header,
        )
        .unwrap();
        for (index, tx) in block.transactions.iter().enumerate() {
            let mut key = height_key.to_vec();
            key.extend_from_slice(&(index as u16).to_be_bytes());
            db.put_cf(db.cf_handle("hash_by_tx_loc").unwrap(), &key, tx.hash().0)
                .unwrap();
            if with_bodies {
                let mut bytes = Vec::new();
                tx.zcash_serialize(&mut bytes).unwrap();
                db.put_cf(db.cf_handle("tx_by_loc").unwrap(), &key, bytes)
                    .unwrap();
            }
        }
        hash.reverse();
        assert_eq!(hex::encode(hash), fixture.hash);
        db.flush().unwrap();
    }

    fn open_state(path: &Path) -> Result<ZebraState, String> {
        let config = Config {
            zebra_state_path: path.to_path_buf(),
            ..Config::default()
        };
        ZebraState::open(&config)
    }

    /// One test so the RocksDB secondary directory (per process) is used by
    /// one reader at a time.
    #[test]
    fn rocks_reader_serves_legacy_bodies_and_never_an_empty_block() {
        let fixture = fixture(3_428_142);

        // Pre-v32 layout with bodies: the full block, checked against its header.
        let legacy_root = Scratch::new("rocks-legacy");
        let legacy = legacy_root.0.join("state/v30/mainnet");
        std::fs::create_dir_all(&legacy).unwrap();
        write_rocks_state(&legacy, &fixture, true);
        {
            let state = open_state(&legacy).unwrap();
            assert!(state.layout().has_rocks_bodies());
            let block = rocks_block(&state, fixture.height).unwrap();
            assert_eq!(block.hash, fixture.hash);
            let txids: Vec<String> = block
                .parse(fixture.network)
                .unwrap()
                .into_iter()
                .map(|tx| tx.txid)
                .collect();
            assert_eq!(txids, fixture.txids);
            assert_eq!(state.get_block_tx_hashes(fixture.height).unwrap().len(), 9);
        }

        // The incident: headers and indexes present, bodies gone. Before the
        // fix this returned Ok with 0 transactions.
        let hollow_root = Scratch::new("rocks-hollow");
        let hollow = hollow_root.0.join("state/v30/mainnet");
        std::fs::create_dir_all(&hollow).unwrap();
        write_rocks_state(&hollow, &fixture, false);
        {
            let state = open_state(&hollow).unwrap();
            let error = state.iter_block_transactions(fixture.height).unwrap_err();
            assert!(error.contains("no transaction bodies"), "{error}");
            assert!(rocks_block(&state, fixture.height).is_err());
            // A height with no block is still "not found", not "empty".
            assert!(state.iter_block_transactions(fixture.height + 1).is_err());
        }

        // The same rows in a v32 directory: every body read is refused up front,
        // while header and index reads keep working.
        let v32_root = Scratch::new("rocks-v32");
        let v32 = v32_root.0.join("state/v32/mainnet");
        std::fs::create_dir_all(v32.join("static_files")).unwrap();
        write_rocks_state(&v32, &fixture, true);
        {
            let state = open_state(&v32).unwrap();
            assert!(!state.layout().has_rocks_bodies());
            for error in [
                state.iter_block_transactions(fixture.height).unwrap_err(),
                state.get_transaction_by_loc(fixture.height, 0).unwrap_err(),
                rocks_block(&state, fixture.height).unwrap_err(),
            ] {
                assert!(error.contains("refusing to read block bodies"), "{error}");
            }
            assert!(state.get_block_header(fixture.height).is_ok());
            assert_eq!(state.get_block_tx_hashes(fixture.height).unwrap().len(), 9);
        }
    }

    /// A minimal JSON-RPC node serving one block. `raw` is what `getblock 0`
    /// returns and `listed` what `getblock 1` lists.
    async fn mock_node(
        hash: String,
        raw: Vec<u8>,
        listed: Vec<String>,
        prevouts: HashMap<String, String>,
    ) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let raw_hex = hex::encode(raw);
        tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    return;
                };
                let (hash, raw_hex, listed, prevouts) = (
                    hash.clone(),
                    raw_hex.clone(),
                    listed.clone(),
                    prevouts.clone(),
                );
                tokio::spawn(async move {
                    let mut buffer = Vec::new();
                    let mut chunk = [0u8; 8192];
                    let body = loop {
                        let read = socket.read(&mut chunk).await.unwrap();
                        if read == 0 {
                            return;
                        }
                        buffer.extend_from_slice(&chunk[..read]);
                        let text = String::from_utf8_lossy(&buffer).to_string();
                        if let Some(end) = text.find("\r\n\r\n") {
                            let length = text[..end]
                                .lines()
                                .find_map(|line| {
                                    let (name, value) = line.split_once(':')?;
                                    name.eq_ignore_ascii_case("content-length")
                                        .then(|| value.trim().parse::<usize>().ok())?
                                })
                                .unwrap_or(0);
                            if buffer.len() >= end + 4 + length {
                                break buffer[end + 4..end + 4 + length].to_vec();
                            }
                        }
                    };
                    let request: serde_json::Value = serde_json::from_slice(&body).unwrap();
                    let params = &request["params"];
                    let result = match request["method"].as_str().unwrap() {
                        "getblockcount" => serde_json::json!(3_428_142),
                        "getblockhash" => serde_json::json!(hash),
                        "getblock" if params[1] == 0 => serde_json::json!(raw_hex),
                        "getblock" => serde_json::json!({
                            "hash": hash, "time": 1, "difficulty": 1.0, "tx": listed,
                        }),
                        "getrawtransaction" => match prevouts.get(params[0].as_str().unwrap()) {
                            Some(raw) => serde_json::json!(raw),
                            None => serde_json::Value::Null,
                        },
                        other => panic!("unexpected RPC {other}"),
                    };
                    let response = if result.is_null() {
                        serde_json::json!({"result": null, "error": {"code": -5, "message": "No such tx"}})
                    } else {
                        serde_json::json!({"result": result, "error": null})
                    }
                    .to_string();
                    let reply = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        response.len(),
                        response
                    );
                    socket.write_all(reply.as_bytes()).await.unwrap();
                });
            }
        });
        url
    }

    fn rpc_source(url: &str) -> Arc<BlockSource> {
        Arc::new(BlockSource::Rpc {
            rpc: ZebraRpc::for_url(url).unwrap(),
            concurrency: 2,
        })
    }

    #[tokio::test]
    async fn rpc_source_serves_full_checked_blocks() {
        let fixture = fixture(3_428_142);
        let url = mock_node(
            fixture.hash.clone(),
            fixture.raw.clone(),
            fixture.txids.clone(),
            HashMap::new(),
        )
        .await;
        let source = rpc_source(&url);
        assert_eq!(source.tip().await.unwrap(), 3_428_142);

        let block = source.block(fixture.height).await.unwrap();
        assert_eq!(block.hash, fixture.hash);
        assert_eq!(block.transactions.len(), 9);
        let txids: Vec<String> = block
            .parse(fixture.network)
            .unwrap()
            .into_iter()
            .map(|tx| tx.txid)
            .collect();
        assert_eq!(txids, fixture.txids);

        let mut stream = source.blocks(fixture.height, fixture.height);
        assert_eq!(stream.recv().await.unwrap().unwrap().transactions.len(), 9);
        assert!(stream.recv().await.is_none());

        let tx = source.transaction(&fixture.txids[1]).await;
        assert!(tx.is_err(), "unknown txids are errors, not empty bodies");
    }

    #[tokio::test]
    async fn rpc_source_refuses_an_empty_body_or_a_disagreeing_node() {
        let fixture = fixture(3_428_142);
        let block = decode(&fixture.raw);

        // The node serves the header with no transactions.
        let hollow = encode(&Block {
            header: block.header.clone(),
            transactions: Vec::new(),
        });
        let url = mock_node(
            fixture.hash.clone(),
            hollow,
            fixture.txids.clone(),
            HashMap::new(),
        )
        .await;
        let error = rpc_source(&url).block(fixture.height).await.unwrap_err();
        assert!(error.contains("0 transactions"), "{error}");

        // The node drops the last transaction: the merkle root no longer matches.
        let partial = encode(&Block {
            header: block.header.clone(),
            transactions: block.transactions[..8].to_vec(),
        });
        let url = mock_node(
            fixture.hash.clone(),
            partial,
            fixture.txids.clone(),
            HashMap::new(),
        )
        .await;
        let error = rpc_source(&url).block(fixture.height).await.unwrap_err();
        assert!(error.contains("merkle root"), "{error}");

        // The body is intact but getblock lists a different transaction count.
        let url = mock_node(
            fixture.hash.clone(),
            fixture.raw.clone(),
            fixture.txids[..8].to_vec(),
            HashMap::new(),
        )
        .await;
        let error = rpc_source(&url).block(fixture.height).await.unwrap_err();
        assert!(error.contains("node lists 8"), "{error}");

        // The stream delivers the error and stops.
        let mut stream = rpc_source(&url).blocks(fixture.height, fixture.height + 5);
        assert!(stream.recv().await.unwrap().is_err());
        assert!(stream.recv().await.is_none());
    }

    #[tokio::test]
    async fn rpc_prevouts_resolve_from_the_node_and_unknown_ones_fail() {
        // Transactions of 419,199 spend outputs of earlier blocks.
        let fixture = fixture(419_199);
        let block = decode(&fixture.raw);
        let sourced = rpc_source("http://127.0.0.1:9").block_from_parts(&fixture, &block);
        let mut transactions = sourced.parse(fixture.network).unwrap();
        assert!(transactions
            .iter()
            .any(|tx| tx.vin.iter().any(|i| !i.is_coinbase)));

        // Unknown to the node: resolution fails instead of leaving zero values.
        let url = mock_node(
            fixture.hash.clone(),
            fixture.raw.clone(),
            fixture.txids.clone(),
            HashMap::new(),
        )
        .await;
        let error = rpc_source(&url)
            .resolve_inputs(None, &mut transactions, fixture.network)
            .await
            .unwrap_err();
        assert!(error.contains("No such tx"), "{error}");

        // Point one spend at another block's coinbase, which the node serves.
        let funding = fixture_tx(3_428_142, 0);
        let funding_tx = TransactionParser::parse(&funding, 0, "", fixture.network).unwrap();
        let mut spend = sourced.parse(fixture.network).unwrap().remove(1);
        for input in &mut spend.vin {
            input.txid = funding_tx.txid.clone();
            input.vout = 0;
        }
        let url = mock_node(
            fixture.hash.clone(),
            fixture.raw.clone(),
            fixture.txids.clone(),
            HashMap::from([(funding_tx.txid.clone(), hex::encode(&funding))]),
        )
        .await;
        let mut spends = vec![spend];
        rpc_source(&url)
            .resolve_inputs(None, &mut spends, fixture.network)
            .await
            .unwrap();
        let expected = funding_tx.vout[0].value;
        assert!(spends[0].vin.iter().all(|i| i.value == Some(expected)));
        assert_eq!(
            spends[0].transparent_value_in,
            expected * spends[0].vin.len() as i64
        );
    }

    fn fixture_tx(height: u32, index: usize) -> Vec<u8> {
        let block = decode(&fixture(height).raw);
        let mut bytes = Vec::new();
        block.transactions[index]
            .zcash_serialize(&mut bytes)
            .unwrap();
        bytes
    }

    impl BlockSource {
        /// Test helper: a `SourcedBlock` straight from a decoded fixture.
        fn block_from_parts(&self, fixture: &Fixture, block: &Block) -> SourcedBlock {
            SourcedBlock {
                height: fixture.height,
                hash: fixture.hash.clone(),
                header: ParsedBlockHeader::from_chain_header(&block.header),
                transactions: block
                    .transactions
                    .iter()
                    .enumerate()
                    .map(|(index, tx)| {
                        let mut bytes = Vec::new();
                        tx.zcash_serialize(&mut bytes).unwrap();
                        (index as u16, bytes)
                    })
                    .collect(),
            }
        }
    }
}
