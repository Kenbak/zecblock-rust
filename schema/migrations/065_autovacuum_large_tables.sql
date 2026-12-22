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

RESET lock_timeout;
