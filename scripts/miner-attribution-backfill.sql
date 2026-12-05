-- Recompute blocks.miner_address for a bounded height range with the
-- indexer's coinbase_miner_address rule (src/db/postgres.rs).
--
-- The miner is the largest transparent coinbase output that is not a known
-- funding-stream or lockbox recipient (ties go to the lower output index),
-- and only when it carries at least half of what the coinbase distributes
-- outside those recipients: transparent outputs plus value sent into
-- shielded pools, never less than the block's total fees. Otherwise NULL.
--
-- Usage (dry run is the default and changes nothing):
--   psql -X -v ON_ERROR_STOP=1 -v lo=0 -v hi=99999 -f scripts/miner-attribution-backfill.sql
-- Apply one batch (owner-approved runs only):
--   psql -X -v ON_ERROR_STOP=1 -v lo=0 -v hi=9999 -v apply=1 -f scripts/miner-attribution-backfill.sql
--
-- Keep apply batches small (10,000 heights). Heights within 1,000 of the
-- tip take the indexer's per-height block-writer advisory lock, so a
-- concurrent reorg replay cannot interleave with this update.

\if :{?apply}
\else
\set apply 0
\endif

BEGIN;
SET LOCAL statement_timeout = '300s';
SET LOCAL lock_timeout = '2s';
\if :apply
-- Same per-height lock the indexer takes, near the tip only.
SELECT count(pg_advisory_xact_lock(1112297283, h::int)) AS tip_locks
FROM generate_series(greatest(:lo::bigint, (SELECT max(height) FROM blocks) - 1000), :hi::bigint) h;
\else
SET TRANSACTION READ ONLY;
\endif

-- One row (height, old, new) per canonical block in :lo..:hi. Mirrors
-- coinbase_miner_address in src/db/postgres.rs; keep the two in step.
WITH m AS (
WITH cb AS (
  SELECT b.height, b.miner_address AS old, t.txid, b.total_fees,
         -(coalesce(t.value_balance_sapling, 0) + coalesce(t.value_balance_orchard, 0)
           + coalesce(t.value_balance_ironwood, 0)) AS shielded_out
  FROM blocks b
  JOIN transactions t ON t.block_height = b.height AND t.block_hash = b.hash AND t.is_coinbase
  WHERE b.height BETWEEN :lo AND :hi
), outs AS (
  SELECT cb.height, o.vout_index, o.value, o.address,
         coalesce(o.address IN (
           't3cFfPt1Bcvgez9ZbMBFWeZsskxTkPzGCow', -- mainnet FPF/ZCG, Major Grants
           't1MkHnkxVjNpNbCrSs3AJ8J7ZSp6NTYiUcG', -- mainnet Major Grants from 3,612,390
           't3ev37Q2uL1sfTsiJQJiWJoFzQpDhmnUwYo', -- mainnet NU6.1 lockbox disbursement
           't2HifwjUj9uyxr9bknR8LFuQbc98c3vkXtu', -- testnet FPF/ZCG, Major Grants
           't2RnBRiqrN1nW4ecZs1Fj3WWjNdnSs4kiX8'  -- testnet NU6.1 lockbox disbursement
         ), false) AS excluded
  FROM cb JOIN transaction_outputs o ON o.txid = cb.txid
), distributed AS (
  SELECT height, coalesce(sum(greatest(value, 0)) FILTER (WHERE NOT excluded), 0) AS transparent
  FROM outs GROUP BY height
), best AS (
  SELECT DISTINCT ON (height) height, address, value
  FROM outs WHERE NOT excluded AND value > 0
  ORDER BY height, value DESC, vout_index
)
SELECT cb.height, cb.old,
       CASE WHEN best.value * 2 >= greatest(coalesce(d.transparent, 0) + greatest(cb.shielded_out, 0),
                                            coalesce(cb.total_fees, 0))
            THEN best.address END AS new
FROM cb LEFT JOIN distributed d USING (height) LEFT JOIN best USING (height)
)
\if :apply
, updated AS (
  UPDATE blocks b SET miner_address = m.new
  FROM m
  WHERE b.height = m.height AND b.miner_address IS DISTINCT FROM m.new
  RETURNING m.height, m.old, m.new
)
SELECT CASE WHEN new IS NULL THEN 'old->null' WHEN old IS NULL THEN 'null->new' ELSE 'changed' END AS kind,
       count(*) AS blocks, min(height), max(height)
FROM updated GROUP BY 1 ORDER BY 1
\else
SELECT CASE WHEN old IS NOT DISTINCT FROM new THEN 'same'
            WHEN new IS NULL THEN 'old->null'
            WHEN old IS NULL THEN 'null->new'
            ELSE 'changed' END AS kind,
       count(*) AS blocks, min(height), max(height)
FROM m GROUP BY 1 ORDER BY 1
\endif
;
\if :apply
COMMIT;
\else
ROLLBACK;
\endif
