-- Aggregate-only PostgreSQL health for zecblock-pg-exporter.py (primary).
-- Run as postgres in the explorer database the exporter connects to, e.g.
--   sudo -u postgres psql -X -v ON_ERROR_STOP=1 -d zcash_explorer_mainnet -f pg-health-functions.sql
-- Idempotent. Requires sql/monitor-role.sql (role zecblock_monitor) first.
--
-- pg_stat_activity and pg_stat_replication hide other sessions' details from
-- unprivileged roles, and pg_monitor would expose query text. These SECURITY
-- DEFINER functions return only counts, ages, sizes and lag: never query text,
-- user names, client addresses or application data.
CREATE SCHEMA IF NOT EXISTS zecblock_monitor_fn AUTHORIZATION postgres;
REVOKE ALL ON SCHEMA zecblock_monitor_fn FROM PUBLIC;
GRANT USAGE ON SCHEMA zecblock_monitor_fn TO zecblock_monitor;

CREATE OR REPLACE FUNCTION zecblock_monitor_fn.activity() RETURNS json
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog AS $$
  SELECT json_build_object(
    'max_connections', current_setting('max_connections')::int,
    'by_state', COALESCE((SELECT json_object_agg(s, n) FROM (
        SELECT COALESCE(state, 'unknown') AS s, count(*) AS n
        FROM pg_stat_activity WHERE backend_type = 'client backend' GROUP BY 1) x), '{}'::json),
    'waiting_on_lock', (SELECT count(*) FROM pg_stat_activity
        WHERE backend_type = 'client backend' AND wait_event_type = 'Lock'),
    'oldest_active_query_seconds', (SELECT COALESCE(max(extract(epoch FROM now() - query_start)), 0)
        FROM pg_stat_activity WHERE backend_type = 'client backend' AND state = 'active'),
    'oldest_transaction_seconds', (SELECT COALESCE(max(extract(epoch FROM now() - xact_start)), 0)
        FROM pg_stat_activity WHERE backend_type = 'client backend' AND xact_start IS NOT NULL),
    'oldest_idle_in_transaction_seconds', (SELECT COALESCE(max(extract(epoch FROM now() - state_change)), 0)
        FROM pg_stat_activity WHERE state LIKE 'idle in transaction%')
  )
$$;

CREATE OR REPLACE FUNCTION zecblock_monitor_fn.replication() RETURNS json
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog AS $$
  SELECT COALESCE(json_agg(json_build_object(
    'name', application_name, 'state', state, 'sync_state', sync_state,
    'sent_lag_bytes', pg_wal_lsn_diff(pg_current_wal_lsn(), sent_lsn),
    'replay_lag_bytes', pg_wal_lsn_diff(pg_current_wal_lsn(), replay_lsn),
    'replay_lag_seconds', COALESCE(extract(epoch FROM replay_lag), 0)
  )), '[]'::json) FROM pg_stat_replication
$$;

CREATE OR REPLACE FUNCTION zecblock_monitor_fn.database_sizes() RETURNS json
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog AS $$
  SELECT COALESCE(json_object_agg(datname, pg_database_size(oid)), '{}'::json)
  FROM pg_database WHERE datallowconn AND NOT datistemplate
$$;

REVOKE ALL ON FUNCTION zecblock_monitor_fn.activity(), zecblock_monitor_fn.replication(),
  zecblock_monitor_fn.database_sizes() FROM PUBLIC;
GRANT EXECUTE ON FUNCTION zecblock_monitor_fn.activity(), zecblock_monitor_fn.replication(),
  zecblock_monitor_fn.database_sizes() TO zecblock_monitor;
