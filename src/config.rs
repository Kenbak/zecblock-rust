//! Configuration for CipherScan Rust Indexer

use std::env;
use std::path::PathBuf;

/// Main configuration struct
#[derive(Debug, Clone)]
pub struct Config {
    /// Path to Zebra's RocksDB state
    pub zebra_state_path: PathBuf,

    /// PostgreSQL connection URL
    pub database_url: String,

    /// Batch size for PostgreSQL inserts
    pub batch_size: usize,

    /// Whether we're in mainnet or testnet
    pub network: Network,

    /// Maximum RocksDB open files (to avoid ulimit issues)
    pub max_open_files: i32,

    /// Zebra gRPC indexer URL (e.g. "http://127.0.0.1:8230")
    /// When set, enables instant block notifications with polling as a fallback
    pub zebra_grpc_url: Option<String>,

    /// Fallback live-tip polling interval; independent of consensus block spacing.
    pub live_poll_interval_secs: u64,

    /// Maximum reorg depth the indexer will handle automatically.
    /// The default matches Zakura's MAX_BLOCK_REORG_HEIGHT, so any branch the
    /// node can still switch to is also one the indexer can follow.
    pub max_reorg_depth: u32,

    /// Maximum encoded blocks retained in the in-memory gRPC payload cache.
    pub grpc_payload_cache_blocks: usize,

    /// Maximum bytes retained in the in-memory gRPC payload cache.
    pub grpc_payload_cache_bytes: usize,

    /// Time to wait for a matching full-block payload after a tip event.
    pub grpc_payload_wait_ms: u64,

    /// Opt-in for NonFinalizedStateChange after shadow verification succeeds.
    pub enable_full_block_grpc: bool,

    /// Directory for the bounded recent-block reorg spool.
    pub block_spool_path: PathBuf,

    /// Encoded blocks that may be prefetched while ordered writes commit.
    pub live_pipeline_capacity: usize,

    /// Opt-in filesystem-only candidate capture. Never changes canonical/orphan DB rows.
    pub orphan_capture_path: Option<PathBuf>,

    /// Where offline tools (backfill, repair, benchmark, ...) read block bodies.
    pub block_source: BlockSourceKind,

    /// Node JSON-RPC requests one offline tool keeps in flight.
    pub rpc_concurrency: usize,
}

/// Where offline tools read block bodies from.
///
/// Zakura 1.9.0 (state format v32) moved finalized transaction bodies out of
/// RocksDB into `static_files/`, so the RocksDB body path only works on older
/// state directories. Live mode is unaffected: it always reads bodies over
/// RPC/gRPC.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BlockSourceKind {
    /// RocksDB on a pre-v32 state directory, otherwise node RPC.
    Auto,
    /// The node's JSON-RPC (`getblock`), checked against the header.
    Rpc,
    /// Zakura's RocksDB directly. Refused on a v32 state directory.
    Rocksdb,
}

impl std::str::FromStr for BlockSourceKind {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value.trim().to_ascii_lowercase().as_str() {
            "auto" => Ok(Self::Auto),
            "rpc" => Ok(Self::Rpc),
            "rocksdb" | "rocks" => Ok(Self::Rocksdb),
            other => Err(format!(
                "unknown block source {other:?}; expected auto, rpc or rocksdb"
            )),
        }
    }
}

/// Default node RPC requests in flight for one offline tool.
pub const DEFAULT_RPC_CONCURRENCY: usize = 4;
/// Upper bound on node RPC requests in flight for one offline tool.
pub const MAX_RPC_CONCURRENCY: usize = 16;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Network {
    Mainnet,
    Testnet,
    /// A Regtest chain, such as a private NU8 post-quantum test network.
    /// Legacy transparent addresses use Testnet prefixes (`tm`, `t2`); PQ
    /// addresses use the `turegtest` prefix.
    Regtest,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            zebra_state_path: PathBuf::from("/root/.cache/zakura/state/v29/mainnet"),
            database_url: String::from("postgres://localhost/zcash_explorer_mainnet"),
            batch_size: 1000,
            network: Network::Mainnet,
            max_open_files: 256,
            zebra_grpc_url: None,
            live_poll_interval_secs: 5,
            max_reorg_depth: 1000,
            grpc_payload_cache_blocks: 32,
            grpc_payload_cache_bytes: 64 * 1024 * 1024,
            grpc_payload_wait_ms: 1_500,
            enable_full_block_grpc: false,
            block_spool_path: PathBuf::from("/var/lib/cipherscan-indexer/block-spool"),
            live_pipeline_capacity: 4,
            orphan_capture_path: None,
            block_source: BlockSourceKind::Auto,
            rpc_concurrency: DEFAULT_RPC_CONCURRENCY,
        }
    }
}

impl Config {
    /// Load configuration from environment variables
    pub fn from_env() -> Self {
        let mut config = Self::default();

        if let Ok(value) = env::var("LIVE_POLL_INTERVAL_SECONDS") {
            if let Ok(seconds) = value.parse::<u64>() {
                config.live_poll_interval_secs = seconds.clamp(1, 60);
            }
        }

        // Zebra state path
        if let Ok(path) = env::var("ZEBRA_STATE_PATH") {
            config.zebra_state_path = PathBuf::from(path);
        }

        // Database URL
        if let Ok(url) = env::var("DATABASE_URL") {
            config.database_url = url;
        }

        // Batch size
        if let Ok(size) = env::var("BATCH_SIZE") {
            if let Ok(n) = size.parse() {
                config.batch_size = n;
            }
        }

        // Network detection (from path or explicit)
        if let Ok(net) = env::var("NETWORK") {
            config.network = match net.to_lowercase().as_str() {
                "testnet" => Network::Testnet,
                "regtest" => Network::Regtest,
                _ => Network::Mainnet,
            };
        } else if config
            .zebra_state_path
            .to_string_lossy()
            .contains("testnet")
        {
            config.network = Network::Testnet;
        }

        if let Ok(url) = env::var("ZEBRA_GRPC_URL") {
            let url = url.trim().to_string();
            if !url.is_empty() {
                config.zebra_grpc_url = Some(if url.starts_with("http") {
                    url
                } else {
                    format!("http://{}", url)
                });
            }
        }

        if let Ok(val) = env::var("MAX_REORG_DEPTH") {
            if let Ok(n) = val.parse::<u32>() {
                config.max_reorg_depth = n;
            }
        }
        if let Ok(val) = env::var("GRPC_PAYLOAD_CACHE_BLOCKS") {
            if let Ok(n) = val.parse::<usize>() {
                if n > 0 {
                    config.grpc_payload_cache_blocks = n;
                }
            }
        }
        if let Ok(val) = env::var("GRPC_PAYLOAD_CACHE_BYTES") {
            if let Ok(n) = val.parse::<usize>() {
                if n > 0 {
                    config.grpc_payload_cache_bytes = n;
                }
            }
        }
        if let Ok(val) = env::var("GRPC_PAYLOAD_WAIT_MS") {
            if let Ok(n) = val.parse::<u64>() {
                config.grpc_payload_wait_ms = n;
            }
        }
        if let Ok(value) = env::var("ENABLE_FULL_BLOCK_GRPC") {
            config.enable_full_block_grpc =
                matches!(value.to_ascii_lowercase().as_str(), "1" | "true" | "yes");
        }
        if let Ok(path) = env::var("BLOCK_SPOOL_PATH") {
            if !path.trim().is_empty() {
                config.block_spool_path = PathBuf::from(path);
            }
        }
        if let Ok(value) = env::var("LIVE_PIPELINE_CAPACITY") {
            if let Ok(capacity) = value.parse::<usize>() {
                if (1..=64).contains(&capacity) {
                    config.live_pipeline_capacity = capacity;
                }
            }
        }

        if env::var("ENABLE_ORPHAN_CAPTURE").as_deref() == Ok("true") {
            config.orphan_capture_path = env::var("ORPHAN_CAPTURE_PATH")
                .ok()
                .filter(|path| !path.trim().is_empty())
                .map(PathBuf::from);
        }

        if let Ok(value) = env::var("INDEXER_BLOCK_SOURCE") {
            match value.parse() {
                Ok(kind) => config.block_source = kind,
                Err(error) => tracing::warn!(%error, "ignoring INDEXER_BLOCK_SOURCE"),
            }
        }
        if let Ok(value) = env::var("INDEXER_RPC_CONCURRENCY") {
            if let Ok(concurrency) = value.parse::<usize>() {
                config.rpc_concurrency = concurrency.clamp(1, MAX_RPC_CONCURRENCY);
            }
        }

        config
    }

    /// Get display name for the network
    pub fn network_name(&self) -> &'static str {
        match self.network {
            Network::Mainnet => "mainnet",
            Network::Testnet => "testnet",
            Network::Regtest => "regtest",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_default_config() {
        let config = Config::default();
        assert_eq!(config.network, Network::Mainnet);
        assert_eq!(config.batch_size, 1000);
        assert!(config.orphan_capture_path.is_none());
        assert_eq!(config.block_source, BlockSourceKind::Auto);
        assert_eq!(config.rpc_concurrency, DEFAULT_RPC_CONCURRENCY);
    }

    #[test]
    fn block_source_names_parse() {
        assert_eq!("auto".parse(), Ok(BlockSourceKind::Auto));
        assert_eq!(" RPC ".parse(), Ok(BlockSourceKind::Rpc));
        assert_eq!("rocksdb".parse(), Ok(BlockSourceKind::Rocksdb));
        assert!("static".parse::<BlockSourceKind>().is_err());
    }
}
