//! Transaction data model

use serde::{Deserialize, Serialize};

fn is_zero(n: &u16) -> bool {
    *n == 0
}

/// Zcash transaction
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Transaction {
    pub txid: String,
    pub block_height: u32,
    pub block_hash: String,
    pub version: i32,
    pub lock_time: u32,
    pub expiry_height: Option<u32>,
    pub size: u32,

    // Transparent
    pub vin_count: u16,
    pub vout_count: u16,
    /// v7 post-quantum (PQ) inputs, also counted in `vin_count`. PQ outputs
    /// carry `script_type = "pq_bonsai"` in `vout`. Omitted from JSON when
    /// zero, so pre-NU8 transactions serialize exactly as before.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub pq_input_count: u16,
    pub transparent_value_in: i64,
    pub transparent_value_out: i64,

    // Shielded counts
    pub joinsplit_count: u16, // Sprout
    pub sapling_spends: u16,
    pub sapling_outputs: u16,
    pub orchard_actions: u16,
    pub ironwood_actions: u16, // NU6.3 Ironwood pool (v6 tx)

    // Value balances (negative = into shielded, positive = out of shielded)
    pub sapling_value_balance: i64,
    pub orchard_value_balance: i64,
    pub ironwood_value_balance: i64, // NU6.3 Ironwood pool (v6 tx)
    /// Sprout JoinSplit value balance: sum(vpub_new) - sum(vpub_old) over
    /// every JoinSplit (v2-v4). Positive = value leaving Sprout into the
    /// transparent value pool of this transaction, matching the other pools.
    pub sprout_value_balance: i64,

    // Anchor roots (hex-encoded 32-byte tree roots from shielded bundles)
    pub orchard_anchor: Option<String>,
    pub ironwood_anchor: Option<String>,

    /// A v7 (ZIP 248) transaction's fee as its fee bundle states it (the
    /// negated fee delta). The v7 value pool registry also carries a ZIP 233
    /// NSM delta, so the fee no longer follows from transparent and shielded
    /// balances alone. `None` before v7 and for a coinbase.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub v7_fee: Option<i64>,

    /// ZIP 233 amount removed from circulation (the negated NSM value pool
    /// delta), in zatoshis. It leaves the chain value pools and is paid to no
    /// one. `Some(0)` for a v7 transaction that removes nothing, `None` before
    /// v7. Stored as `transactions.zip233_amount` (migration 060).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub zip233_amount: Option<i64>,

    // Computed
    pub fee: Option<i64>,

    // Detailed data (optional, for API responses)
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub vin: Vec<TransparentInput>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub vout: Vec<TransparentOutput>,
}

impl Transaction {
    pub fn is_coinbase(&self) -> bool {
        self.vin_count == 1 && self.vin.first().map(|v| v.is_coinbase).unwrap_or(false)
    }

    /// Whether the transaction creates or spends a post-quantum (Bonsai, NU8)
    /// coin. Stored as `transactions.has_bonsai` (migration 059).
    pub fn has_bonsai(&self) -> bool {
        self.pq_input_count > 0 || self.vout.iter().any(|o| o.script_type == "pq_bonsai")
    }

    /// Net value leaving every shielded pool (Sprout, Sapling, Orchard,
    /// Ironwood) into this transaction's transparent value pool.
    pub fn shielded_value_balance(&self) -> Option<i64> {
        self.sprout_value_balance
            .checked_add(self.sapling_value_balance)?
            .checked_add(self.orchard_value_balance)?
            .checked_add(self.ironwood_value_balance)
    }

    /// Consensus fee: transparent inputs plus all shielded value balances
    /// minus transparent outputs. `Ok(None)` means the fee is not knowable
    /// (coinbase, or a negative result that a valid chain cannot produce);
    /// callers must store NULL rather than a guessed zero.
    pub fn compute_fee(&self) -> Result<Option<i64>, String> {
        if self.is_coinbase() {
            return Ok(None);
        }
        if let Some(fee) = self.v7_fee {
            return Ok((fee >= 0).then_some(fee));
        }
        let fee = self
            .shielded_value_balance()
            .and_then(|balance| self.transparent_value_in.checked_add(balance))
            .and_then(|value| value.checked_sub(self.transparent_value_out))
            .ok_or_else(|| format!("fee overflow for {}", self.txid))?;
        Ok((fee >= 0).then_some(fee))
    }
}

/// Transparent input (vin)
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TransparentInput {
    pub txid: String, // Previous output txid
    pub vout: u32,    // Previous output index
    pub address: Option<String>,
    pub value: Option<i64>, // In zatoshis
    pub is_coinbase: bool,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub script_sig: Option<String>,
}

/// Transparent output (vout)
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TransparentOutput {
    pub n: u32,     // Output index
    pub value: i64, // In zatoshis
    pub address: Option<String>,
    pub script_type: String,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub script_pub_key: Option<String>,

    /// Public keys disclosed by P2PK and bare multisig scripts. These are
    /// analytics metadata only and never imply ownership by a derived address.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pubkey_exposures: Vec<PubkeyExposure>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PubkeyExposure {
    pub pubkey_index: u16,
    pub pubkey_hex: String,
    pub derived_p2pkh: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tx(pq_input_count: u16, script_types: &[&str]) -> Transaction {
        Transaction {
            txid: "00".repeat(32),
            block_height: 1,
            block_hash: "11".repeat(32),
            version: 7,
            lock_time: 0,
            expiry_height: None,
            size: 100,
            vin_count: pq_input_count,
            vout_count: script_types.len() as u16,
            pq_input_count,
            transparent_value_in: 0,
            transparent_value_out: 0,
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
            vin: vec![],
            vout: script_types
                .iter()
                .enumerate()
                .map(|(n, script_type)| TransparentOutput {
                    n: n as u32,
                    value: 1,
                    address: None,
                    script_type: script_type.to_string(),
                    script_pub_key: None,
                    pubkey_exposures: vec![],
                })
                .collect(),
        }
    }

    #[test]
    fn has_bonsai_means_a_pq_input_or_a_bonsai_output() {
        assert!(!tx(0, &["p2pkh", "p2sh"]).has_bonsai());
        assert!(tx(1, &["p2pkh"]).has_bonsai(), "spends a Bonsai coin");
        assert!(
            tx(0, &["p2pkh", "pq_bonsai"]).has_bonsai(),
            "creates a Bonsai coin"
        );
    }
}
