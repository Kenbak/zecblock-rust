-- Migration 054: NU8 read paths.
--
-- 1. Bonsai supply. Post-quantum (Bonsai) transparent coins share the
--    transparent UTXO set (draft NU8 PQ transparent ZIP), and the node's
--    getblockchaininfo reports no separate pool for them. The explorer sums
--    unspent `pq_bonsai` outputs instead; this partial index keeps that sum
--    and per-address lookups off the full outputs table. A second partial
--    index covers all Bonsai outputs for the supply history.
-- 2. Orchard -> Ironwood migrations in v7. NU8 transactions are v7, so the
--    explorer's migration predicate becomes `version >= 6`. This index covers
--    that predicate; 017's `version = 6` index can be dropped once the explorer
--    no longer queries it.
--
-- Online DDL: do not wrap this migration in a transaction.

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_transaction_outputs_bonsai_unspent
ON public.transaction_outputs (address)
INCLUDE (value)
WHERE script_type = 'pq_bonsai'
  AND spent = false;

-- Every Bonsai output, spent or not, with its creating and spending txids:
-- the explorer derives the exact daily post-quantum supply history from these
-- (created on the creating tx's day, removed on the spending tx's day).
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_transaction_outputs_bonsai_history
ON public.transaction_outputs (txid)
INCLUDE (value, spent_txid)
WHERE script_type = 'pq_bonsai';

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_transactions_ironwood_migration_query_v6plus
ON public.transactions (block_height ASC, txid ASC)
INCLUDE (
    block_time,
    value_balance_ironwood,
    value_balance_orchard,
    ironwood_actions,
    orchard_actions,
    orchard_anchor,
    fee,
    expiry_height,
    locktime,
    is_coinbase
)
WHERE version >= 6
  AND has_ironwood = true
  AND value_balance_orchard > 0
  AND value_balance_ironwood < 0
  AND vin_count = 0
  AND vout_count = 0;
