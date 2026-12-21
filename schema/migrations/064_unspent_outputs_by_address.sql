-- networks: mainnet, testnet
-- Migration 064: unspent transparent outputs by address.
--
-- GET /v1/addresses/{address}/utxos (explorer server/api/lib/address-utxos.js)
-- pages an address's unspent outputs by keyset on (txid, vout_index) and
-- reports the count and sum of the whole unspent set. This partial index
-- serves both: a page is a range scan from the cursor that reads LIMIT+1
-- entries, and the totals are an index-only aggregate over the address's
-- entries (value is INCLUDEd). Without it every page read the address's
-- whole unspent set; an address with 262,979 unspent outputs took about
-- 4.3 s per page on mainnet (2026-12-21).
--
-- Entries are removed as outputs are spent, so the index holds only the
-- unspent transparent set (same style as 054's Bonsai unspent index).
-- The explorer checks pg_index for a valid copy of this index and uses a
-- slower plan with the same results when it is absent or invalid.
--
-- Online DDL: do not wrap this migration in a transaction. If a build is
-- interrupted it leaves an invalid index; drop it with
-- DROP INDEX CONCURRENTLY idx_tx_outputs_unspent_by_address and re-run,
-- because IF NOT EXISTS would keep the invalid one.

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_tx_outputs_unspent_by_address
ON public.transaction_outputs (address, txid, vout_index)
INCLUDE (value)
WHERE spent = false
  AND address IS NOT NULL;
