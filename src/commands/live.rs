use crate::config::Config;

/// Run live indexer (with PostgreSQL writes)
pub(crate) async fn run_live(config: &Config) -> Result<(), String> {
    use crate::indexer::Indexer;

    // Check if DATABASE_URL is configured
    if config.database_url.is_empty() {
        return Err(
            "DATABASE_URL not configured. Set it in .env or pass --database-url".to_string(),
        );
    }

    println!("🔗 Connecting to PostgreSQL...");

    let indexer = Indexer::new(config.clone()).await?;

    println!("✅ Connected to PostgreSQL");
    println!();

    // An upgrade the parser cannot read halts indexing at its activation height.
    // Report it at startup; `health` keeps failing until a parser that knows it
    // is deployed.
    if let Ok(rpc) = crate::db::ZebraRpc::from_env() {
        if let Ok(info) = rpc.get_blockchain_info().await {
            for upgrade in crate::commands::status::unparseable_upgrades(&info) {
                eprintln!(
                    "⚠️  Parser cannot read upgrade reported by the node: {:?}. \
                     Indexing will stop at its activation height.",
                    upgrade
                );
            }
        }
    }

    indexer.live().await
}
