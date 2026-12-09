#!/usr/bin/env python3
"""PostgreSQL health as Prometheus text, aggregates only.

Runs on the primary every 30 s (zecblock-pg-exporter.timer) as OS user
zecblock-monitor -> role zecblock_monitor (peer auth, read-only). Writes
<dir>/zecblock_pg.prom for node_exporter's textfile collector; no new port.

Exports connections by state, lock waits, oldest query/transaction ages,
per-database commit/rollback/cache/temp/deadlock counters and sizes, physical
replica lag (pg_stat_replication) and replication slot activity and retained
WAL. Privileged views are read through sql/pg-health-functions.sql. Never
query text, user names, client addresses or table data.
"""
import argparse
import json
import os
import subprocess
import sys
import tempfile
import time

DEFAULT_DIR = '/var/lib/zecblock-pg-exporter'

QUERY = """SELECT json_build_object(
  'activity', zecblock_monitor_fn.activity(),
  'replication', zecblock_monitor_fn.replication(),
  'sizes', zecblock_monitor_fn.database_sizes(),
  'in_recovery', pg_is_in_recovery(),
  'databases', (SELECT COALESCE(json_agg(json_build_object(
      'name', datname, 'backends', numbackends, 'commits', xact_commit, 'rollbacks', xact_rollback,
      'blks_read', blks_read, 'blks_hit', blks_hit, 'temp_bytes', temp_bytes,
      'deadlocks', deadlocks, 'conflicts', conflicts)), '[]'::json)
    FROM pg_stat_database WHERE datname IS NOT NULL AND datname NOT LIKE 'template%'),
  'slots', (SELECT COALESCE(json_agg(json_build_object(
      'name', slot_name, 'type', slot_type, 'active', active, 'wal_status', COALESCE(wal_status, 'unknown'),
      'retained_bytes', CASE WHEN pg_is_in_recovery() OR restart_lsn IS NULL THEN 0
                             ELSE pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn) END)), '[]'::json)
    FROM pg_replication_slots)
)"""


def esc(v):
    return str(v).replace('\\', '\\\\').replace('"', '\\"').replace('\n', ' ')


class Out:
    def __init__(self):
        self.series = {}

    def add(self, name, value, help_text, labels=None, mtype='gauge'):
        entry = self.series.setdefault(name, (help_text, mtype, []))
        entry[2].append((labels or {}, value))

    def render(self):
        lines = []
        for name, (help_text, mtype, rows) in self.series.items():
            lines.append(f'# HELP {name} {help_text}')
            lines.append(f'# TYPE {name} {mtype}')
            for labels, value in rows:
                lab = ','.join(f'{k}="{esc(v)}"' for k, v in sorted(labels.items()))
                lines.append(f'{name}{{{lab}}} {float(value):g}' if lab else f'{name} {float(value):g}')
        return '\n'.join(lines) + '\n'


def render(doc, *, up, duration):
    o = Out()
    o.add('zecblock_pg_exporter_up', 1 if up else 0, 'Whether the last PostgreSQL read succeeded.')
    o.add('zecblock_pg_exporter_duration_seconds', duration, 'Time taken by the last read.')
    if not up:
        return o.render()
    a = doc['activity']
    o.add('zecblock_pg_max_connections', a['max_connections'], 'Configured max_connections.')
    for state in ('active', 'idle', 'idle in transaction', 'idle in transaction (aborted)'):
        o.add('zecblock_pg_connections', a['by_state'].get(state, 0), 'Client connections by state.', {'state': state})
    o.add('zecblock_pg_waiting_on_lock', a['waiting_on_lock'], 'Client connections waiting on a lock.')
    o.add('zecblock_pg_oldest_active_query_seconds', a['oldest_active_query_seconds'], 'Age of the longest-running active query.')
    o.add('zecblock_pg_oldest_transaction_seconds', a['oldest_transaction_seconds'], 'Age of the oldest open transaction.')
    o.add('zecblock_pg_oldest_idle_in_transaction_seconds', a['oldest_idle_in_transaction_seconds'], 'Longest idle-in-transaction session.')
    o.add('zecblock_pg_in_recovery', 1 if doc['in_recovery'] else 0, '1 if this server is a standby.')
    for d in doc['databases']:
        lab = {'datname': d['name']}
        o.add('zecblock_pg_database_backends', d['backends'], 'Connections per database.', lab)
        o.add('zecblock_pg_xact_commit_total', d['commits'], 'Committed transactions.', lab, 'counter')
        o.add('zecblock_pg_xact_rollback_total', d['rollbacks'], 'Rolled-back transactions.', lab, 'counter')
        o.add('zecblock_pg_blks_read_total', d['blks_read'], 'Blocks read from disk.', lab, 'counter')
        o.add('zecblock_pg_blks_hit_total', d['blks_hit'], 'Blocks found in cache.', lab, 'counter')
        o.add('zecblock_pg_temp_bytes_total', d['temp_bytes'], 'Bytes written to temporary files.', lab, 'counter')
        o.add('zecblock_pg_deadlocks_total', d['deadlocks'], 'Deadlocks detected.', lab, 'counter')
    for name, size in doc['sizes'].items():
        o.add('zecblock_pg_database_size_bytes', size, 'Database size on disk.', {'datname': name})
    for r in doc['replication']:
        lab = {'replica': r['name'] or 'unnamed', 'state': r['state'] or 'unknown'}
        o.add('zecblock_pg_replica_replay_lag_bytes', r['replay_lag_bytes'] or 0, 'WAL not yet replayed on this replica.', lab)
        o.add('zecblock_pg_replica_replay_lag_seconds', r['replay_lag_seconds'] or 0, 'Replay delay on this replica.', lab)
    o.add('zecblock_pg_replicas', len(doc['replication']), 'Connected streaming replicas and logical subscribers.')
    for s in doc['slots']:
        lab = {'slot': s['name'], 'slot_type': s['type'], 'wal_status': s['wal_status']}
        o.add('zecblock_pg_slot_active', 1 if s['active'] else 0, 'Whether a consumer is connected to this slot.', lab)
        o.add('zecblock_pg_slot_retained_bytes', s['retained_bytes'] or 0, 'WAL kept on disk for this slot.', lab)
    return o.render()


def read(database):
    res = subprocess.run(['psql', '-X', '-q', '-A', '-t', '-v', 'ON_ERROR_STOP=1', '-d', database, '-c', QUERY],
                         capture_output=True, text=True, timeout=20)
    if res.returncode != 0:
        raise RuntimeError((res.stderr.strip().splitlines() or ['psql failed'])[0][:200])
    return json.loads(res.stdout)


def write_atomic(directory, name, text):
    fd, tmp = tempfile.mkstemp(dir=directory, prefix=f'.{name}.')
    with os.fdopen(fd, 'w') as f:
        f.write(text)
    os.chmod(tmp, 0o644)
    os.replace(tmp, os.path.join(directory, name))


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument('--database', default='zcash_explorer_mainnet')
    p.add_argument('--dir', default=DEFAULT_DIR)
    args = p.parse_args(argv)
    start = time.monotonic()
    try:
        doc, up = read(args.database), True
    except Exception as exc:  # always publish a file so staleness is visible
        print(f'pg exporter read failed: {exc}', file=sys.stderr)
        doc, up = {}, False
    write_atomic(args.dir, 'zecblock_pg.prom', render(doc, up=up, duration=time.monotonic() - start))
    return 0 if up else 1


if __name__ == '__main__':
    sys.exit(main())
