-- Recompute miner_address for non-canonical and captured blocks with the
-- indexer's coinbase_miner_address rule. Run after
-- miner-attribution-backfill.sql has finished for canonical blocks, because
-- canonical captured_blocks rows copy blocks.miner_address.
--
-- Usage (dry run is the default and changes nothing):
--   psql -X -v ON_ERROR_STOP=1 -f scripts/miner-attribution-backfill-orphans.sql
-- Apply (owner-approved runs only):
--   psql -X -v ON_ERROR_STOP=1 -v apply=1 -f scripts/miner-attribution-backfill-orphans.sql
--
-- 1. orphaned_blocks and observer_orphan_blocks: the full rule over their own
--    archived coinbase outputs. These archives have no block fee total, so
--    the fee floor is not applied (it only matters for an under-claimed
--    coinbase).
-- 2. captured_blocks: a canonical hash copies blocks.miner_address; a
--    non-canonical hash copies its observer/node orphan archive row; any other
--    row that stores an excluded recipient becomes NULL (an excluded recipient
--    can never be the miner, and the raw block is not decoded here).

\if :{?apply}
\else
\set apply 0
\endif
\set excluded '''t3cFfPt1Bcvgez9ZbMBFWeZsskxTkPzGCow'', ''t1MkHnkxVjNpNbCrSs3AJ8J7ZSp6NTYiUcG'', ''t3ev37Q2uL1sfTsiJQJiWJoFzQpDhmnUwYo'', ''t2HifwjUj9uyxr9bknR8LFuQbc98c3vkXtu'', ''t2RnBRiqrN1nW4ecZs1Fj3WWjNdnSs4kiX8'''

BEGIN;
SET LOCAL statement_timeout = '300s';
SET LOCAL lock_timeout = '2s';
\if :apply
\else
SET TRANSACTION READ ONLY;
\endif

-- 1a. Node reorg archive.
WITH cb AS (
  SELECT b.hash, b.miner_address AS old, t.txid,
         -(coalesce(t.value_balance_sapling, 0) + coalesce(t.value_balance_orchard, 0)
           + coalesce(t.value_balance_ironwood, 0)) AS shielded_out
  FROM orphaned_blocks b
  JOIN orphaned_transactions t ON t.block_hash = b.hash AND t.is_coinbase
), outs AS (
  SELECT cb.hash, o.vout_index, o.value, o.address,
         coalesce(o.address IN (:excluded), false) AS excluded
  FROM cb JOIN orphaned_transaction_outputs o ON o.txid = cb.txid AND o.block_hash = cb.hash
), distributed AS (
  SELECT hash, coalesce(sum(greatest(value, 0)) FILTER (WHERE NOT excluded), 0) AS transparent
  FROM outs GROUP BY hash
), best AS (
  SELECT DISTINCT ON (hash) hash, address, value
  FROM outs WHERE NOT excluded AND value > 0
  ORDER BY hash, value DESC, vout_index
), m AS (
  SELECT cb.hash, cb.old,
         CASE WHEN best.value * 2 >= coalesce(d.transparent, 0) + greatest(cb.shielded_out, 0)
              THEN best.address END AS new
  FROM cb LEFT JOIN distributed d USING (hash) LEFT JOIN best USING (hash)
)
\if :apply
, updated AS (
  UPDATE orphaned_blocks b SET miner_address = m.new FROM m
  WHERE b.hash = m.hash AND b.miner_address IS DISTINCT FROM m.new
  RETURNING m.old, m.new
)
SELECT 'orphaned_blocks' AS source, CASE WHEN new IS NULL THEN 'old->null' WHEN old IS NULL THEN 'null->new' ELSE 'changed' END AS kind,
       count(*) AS blocks FROM updated GROUP BY 1, 2 ORDER BY 2
\else
SELECT 'orphaned_blocks' AS source, CASE WHEN old IS NOT DISTINCT FROM new THEN 'same' WHEN new IS NULL THEN 'old->null'
            WHEN old IS NULL THEN 'null->new' ELSE 'changed' END AS kind,
       count(*) AS blocks FROM m GROUP BY 1, 2 ORDER BY 2
\endif
;

-- 1b. Observer orphan archive.
WITH cb AS (
  SELECT b.hash, b.miner_address AS old, t.txid,
         -(coalesce(t.value_balance_sapling, 0) + coalesce(t.value_balance_orchard, 0)
           + coalesce(t.value_balance_ironwood, 0)) AS shielded_out
  FROM observer_orphan_blocks b
  JOIN observer_orphan_transactions t ON t.block_hash = b.hash AND t.is_coinbase
), outs AS (
  SELECT cb.hash, o.vout_index, o.value, o.address,
         coalesce(o.address IN (:excluded), false) AS excluded
  FROM cb JOIN observer_orphan_transaction_outputs o ON o.txid = cb.txid AND o.block_hash = cb.hash
), distributed AS (
  SELECT hash, coalesce(sum(greatest(value, 0)) FILTER (WHERE NOT excluded), 0) AS transparent
  FROM outs GROUP BY hash
), best AS (
  SELECT DISTINCT ON (hash) hash, address, value
  FROM outs WHERE NOT excluded AND value > 0
  ORDER BY hash, value DESC, vout_index
), m AS (
  SELECT cb.hash, cb.old,
         CASE WHEN best.value * 2 >= coalesce(d.transparent, 0) + greatest(cb.shielded_out, 0)
              THEN best.address END AS new
  FROM cb LEFT JOIN distributed d USING (hash) LEFT JOIN best USING (hash)
)
\if :apply
, updated AS (
  UPDATE observer_orphan_blocks b SET miner_address = m.new FROM m
  WHERE b.hash = m.hash AND b.miner_address IS DISTINCT FROM m.new
  RETURNING m.old, m.new
)
SELECT 'observer_orphan_blocks' AS source, CASE WHEN new IS NULL THEN 'old->null' WHEN old IS NULL THEN 'null->new' ELSE 'changed' END AS kind,
       count(*) AS blocks FROM updated GROUP BY 1, 2 ORDER BY 2
\else
SELECT 'observer_orphan_blocks' AS source, CASE WHEN old IS NOT DISTINCT FROM new THEN 'same' WHEN new IS NULL THEN 'old->null'
            WHEN old IS NULL THEN 'null->new' ELSE 'changed' END AS kind,
       count(*) AS blocks FROM m GROUP BY 1, 2 ORDER BY 2
\endif
;

-- 2. Captured blocks. In a dry run, orphan archive values are the stored
-- ones; with apply they are the values just written in steps 1a and 1b.
WITH m AS (
  SELECT c.hash, c.miner_address AS old,
         CASE WHEN b.hash IS NOT NULL THEN b.miner_address
              WHEN oo.hash IS NOT NULL THEN oo.miner_address
              WHEN ob.hash IS NOT NULL THEN ob.miner_address
              WHEN c.miner_address IN (:excluded) THEN NULL
              ELSE c.miner_address END AS new
  FROM captured_blocks c
  LEFT JOIN blocks b ON b.hash = c.hash
  LEFT JOIN observer_orphan_blocks oo ON oo.hash = c.hash
  LEFT JOIN orphaned_blocks ob ON ob.hash = c.hash
)
\if :apply
, updated AS (
  UPDATE captured_blocks c SET miner_address = m.new FROM m
  WHERE c.hash = m.hash AND c.miner_address IS DISTINCT FROM m.new
  RETURNING m.old, m.new
)
SELECT 'captured_blocks' AS source, CASE WHEN new IS NULL THEN 'old->null' WHEN old IS NULL THEN 'null->new' ELSE 'changed' END AS kind,
       count(*) AS blocks FROM updated GROUP BY 1, 2 ORDER BY 2
\else
SELECT 'captured_blocks' AS source, CASE WHEN old IS NOT DISTINCT FROM new THEN 'same' WHEN new IS NULL THEN 'old->null'
            WHEN old IS NULL THEN 'null->new' ELSE 'changed' END AS kind,
       count(*) AS blocks FROM m GROUP BY 1, 2 ORDER BY 2
\endif
;

\if :apply
COMMIT;
\else
ROLLBACK;
\endif
