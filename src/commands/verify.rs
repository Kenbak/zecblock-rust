use crate::config::Config;
use crate::db::{BlockSource, ZebraState};

/// Verify parsing by comparing RocksDB data with Zebra RPC
pub(crate) async fn verify_parsing(
    config: &Config,
    start_height: u32,
    count: u32,
    rpc_url: &str,
    cookie_file: &str,
) -> Result<(), String> {
    use base64::{engine::general_purpose::STANDARD as BASE64, Engine as _};
    use serde_json::{json, Value};

    println!("🔍 Verifying RocksDB parsing against RPC...");
    println!("   RPC URL: {}", rpc_url);
    println!("   Cookie file: {}", cookie_file);
    println!(
        "   Heights: {} to {}",
        start_height,
        start_height + count - 1
    );
    println!("────────────────────────────────────────────────────────────");

    // Read cookie for auth
    // Cookie file format: "__cookie__:password" (Zebra style)
    let cookie_content = std::fs::read_to_string(cookie_file)
        .map_err(|e| format!("Failed to read cookie file: {}", e))?;
    let cookie_trimmed = cookie_content.trim();

    // Use cookie content directly (already has __cookie__:password format)
    let auth = BASE64.encode(cookie_trimmed);
    println!("   Auth: [cookie loaded, {} bytes]", cookie_trimmed.len());
    println!();

    let zebra = std::sync::Arc::new(ZebraState::open(config)?);
    let client = reqwest::Client::new();

    let mut matches = 0;
    let mut mismatches = 0;

    for height in start_height..start_height + count {
        // Get hash from RocksDB
        let rocks_hash = match zebra.get_block_hash(height) {
            Ok(h) => crate::util::display_hash(&h),
            Err(e) => {
                println!("   ❌ Height {}: RocksDB error - {}", height, e);
                mismatches += 1;
                continue;
            }
        };

        // Get hash from RPC
        let rpc_response = client
            .post(rpc_url)
            .header("Content-Type", "application/json")
            .header("Authorization", format!("Basic {}", auth))
            .json(&json!({
                "jsonrpc": "1.0",
                "id": "verify",
                "method": "getblockhash",
                "params": [height]
            }))
            .send()
            .await
            .map_err(|e| format!("RPC request failed: {}", e))?;

        let rpc_json: Value = rpc_response
            .json()
            .await
            .map_err(|e| format!("RPC response parse failed: {}", e))?;

        let rpc_hash = rpc_json["result"].as_str().unwrap_or("").to_string();

        if rocks_hash == rpc_hash {
            println!("   ✅ Height {:>8}: {}", height, &rocks_hash[..16]);
            matches += 1;
        } else {
            println!("   ❌ Height {:>8}: MISMATCH", height);
            println!("      RocksDB: {}", rocks_hash);
            println!("      RPC:     {}", rpc_hash);
            mismatches += 1;
        }
    }

    println!();
    println!("════════════════════════════════════════════════════════════");
    println!("📊 Verification Results:");
    println!("   ✅ Matches:    {}", matches);
    println!("   ❌ Mismatches: {}", mismatches);

    if mismatches == 0 {
        println!();
        println!("   🎉 All block hashes verified successfully!");
    }

    println!("════════════════════════════════════════════════════════════");

    // Now verify a transaction if we had matches
    if matches > 0 {
        println!();
        verify_transaction(&zebra, config, &client, rpc_url, &auth, start_height).await?;
    }

    if mismatches > 0 {
        return Err(format!("{mismatches} block hash mismatch(es)"));
    }
    Ok(())
}

/// Check one block's transactions three ways: the node's `getblock` list,
/// RocksDB's `hash_by_tx_loc` index (kept on every state format), and the
/// body from the block source (decoded and checked against the header).
async fn verify_transaction(
    zebra: &std::sync::Arc<ZebraState>,
    config: &Config,
    client: &reqwest::Client,
    rpc_url: &str,
    auth: &str,
    height: u32,
) -> Result<(), String> {
    use serde_json::{json, Value};

    println!("🔍 Verifying transactions at height {}...", height);
    println!("────────────────────────────────────────────────────────────");

    let block_hash = crate::util::display_hash(&zebra.get_block_hash(height)?);
    let rpc_json: Value = client
        .post(rpc_url)
        .header("Content-Type", "application/json")
        .header("Authorization", format!("Basic {}", auth))
        .json(&json!({
            "jsonrpc": "1.0",
            "id": "verify",
            "method": "getblock",
            "params": [block_hash, 1]
        }))
        .send()
        .await
        .map_err(|e| format!("RPC request failed: {}", e))?
        .json()
        .await
        .map_err(|e| format!("RPC response parse failed: {}", e))?;
    if let Some(error) = rpc_json.get("error").filter(|error| !error.is_null()) {
        return Err(format!("RPC error: {error}"));
    }
    let node_txids: Vec<String> = rpc_json["result"]["tx"]
        .as_array()
        .ok_or("RPC getblock returned no transaction list")?
        .iter()
        .map(|tx| {
            tx.as_str()
                .or_else(|| tx["txid"].as_str())
                .unwrap_or_default()
                .to_string()
        })
        .collect();

    let index_txids: Vec<String> = zebra
        .get_block_tx_hashes(height)?
        .iter()
        .map(crate::util::display_hash)
        .collect();

    // Reuse the open handle: a second secondary would share its directory.
    let source = BlockSource::open_kind(config, config.block_source, Some(zebra.clone()))?;
    let body_txids: Vec<String> = source
        .block(height)
        .await?
        .parse(config.network)?
        .into_iter()
        .map(|tx| tx.txid)
        .collect();

    println!(
        "   Node (getblock):        {} transactions",
        node_txids.len()
    );
    println!(
        "   RocksDB hash_by_tx_loc: {} transactions",
        index_txids.len()
    );
    println!(
        "   Block source ({}): {} transactions",
        source.describe(),
        body_txids.len()
    );
    for (i, txid) in node_txids.iter().take(3).enumerate() {
        println!("   TX {}: {}", i, txid);
    }

    let mut problems = Vec::new();
    if index_txids != node_txids {
        problems.push("RocksDB tx index differs from the node");
    }
    if body_txids != node_txids {
        problems.push("decoded body differs from the node");
    }
    println!("════════════════════════════════════════════════════════════");
    if problems.is_empty() {
        println!("   ✅ All three transaction lists match");
        Ok(())
    } else {
        Err(format!("block {height}: {}", problems.join("; ")))
    }
}
