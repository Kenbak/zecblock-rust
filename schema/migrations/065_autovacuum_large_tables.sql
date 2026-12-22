-- networks: mainnet
-- Migration 065: vacuum and analyze the largest tables more often.
--
-- The PostgreSQL defaults wait for 20% of a table to change before a vacuum
-- and 10% before an analyze. On tables of 19 to 291 million rows that takes
-- months or years. Stale statistics mislead the planner, and pages not marked
-- all-visible make index-only scans read the table.
--
-- A fixed row count keeps the interval steady as the tables grow: 200,000
-- changed rows is about two to four weeks at December 2026 volumes.
--
-- Changing these settings takes a SHARE UPDATE EXCLUSIVE lock: reads and
-- writes continue. It waits for a running vacuum, hence the lock timeout.

SET lock_timeout = '5s';

ALTER TABLE public.transactions SET (
  autovacuum_vacuum_scale_factor = 0, autovacuum_vacuum_threshold = 200000,
  autovacuum_vacuum_insert_scale_factor = 0, autovacuum_vacuum_insert_threshold = 200000,
  autovacuum_analyze_scale_factor = 0, autovacuum_analyze_threshold = 200000);

ALTER TABLE public.transaction_inputs SET (
  autovacuum_vacuum_scale_factor = 0, autovacuum_vacuum_threshold = 200000,
  autovacuum_vacuum_insert_scale_factor = 0, autovacuum_vacuum_insert_threshold = 200000,
  autovacuum_analyze_scale_factor = 0, autovacuum_analyze_threshold = 200000);

ALTER TABLE public.transaction_outputs SET (
  autovacuum_vacuum_scale_factor = 0, autovacuum_vacuum_threshold = 200000,
  autovacuum_vacuum_insert_scale_factor = 0, autovacuum_vacuum_insert_threshold = 200000,
  autovacuum_analyze_scale_factor = 0, autovacuum_analyze_threshold = 200000);

ALTER TABLE public.address_transactions SET (
  autovacuum_vacuum_scale_factor = 0, autovacuum_vacuum_threshold = 200000,
  autovacuum_vacuum_insert_scale_factor = 0, autovacuum_vacuum_insert_threshold = 200000,
  autovacuum_analyze_scale_factor = 0, autovacuum_analyze_threshold = 200000);

-- ANALYZE samples 30,000 rows, far too few to see how many different
-- transaction ids these tables hold: right after an ANALYZE it reported
-- 38,655 in transaction_inputs, where there are 12.4 million, so the planner
-- expected 4,254 inputs per transaction. Negative values are a fraction of the
-- row count, so they stay right as the tables grow. Measured 2026-12-22.
ALTER TABLE public.transaction_inputs
  ALTER COLUMN txid SET (n_distinct = -0.075),
  ALTER COLUMN prev_txid SET (n_distinct = -0.1);
ALTER TABLE public.transaction_outputs
  ALTER COLUMN txid SET (n_distinct = -0.086);
ALTER TABLE public.address_transactions
  ALTER COLUMN txid SET (n_distinct = -0.06);

RESET lock_timeout;

-- The ratios take effect at the next ANALYZE.
ANALYZE public.transaction_inputs (txid, prev_txid);
ANALYZE public.transaction_outputs (txid);
ANALYZE public.address_transactions (txid);
