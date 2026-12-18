# Address summary double-apply repair

Status (2026-12-18): repaired on mainnet with the SQL below at 11:58:17 UTC.
2,555 rows changed, net balance −75,675,716,527 zat. In-transaction checks
found no negative balances and no ledger mismatches; a full-table ledger
comparison afterwards found 0 mismatches. Pre-repair rows are kept in
`ops_addresses_backup_20261217`.

## Defect

On mainnet, 2,555 transparent `addresses` rows differ from their own
movement ledger (`address_transactions`). The ledger, `transaction_outputs`
(including the `spent` flag) and `transaction_inputs` agree for every address
in the table; only the summary differs.

Measured on mainnet (2026-12-17, full-table read-only comparison):

| Measure | Value |
|---|---|
| Summaries differing from the ledger | 2,555 (all `transparent`) |
| Net balance excess | 756.75716527 ZEC |
| Sum of absolute balance differences | 801.48730091 ZEC |
| Excess transaction count | 6,793 |
| Summaries with negative excess (received, sent or tx count) | 0 |
| Summaries breaking `balance = total_received - total_sent` | 0 |
| Ledger vs. outputs/inputs mismatches | 0 |

Every excess equals, to the zatoshi in received, sent and transaction count,
that address's ledger rows at heights **13,601–13,606** and
**14,301–14,367**. Those blocks were applied to the summaries twice. Examples:

| Address | Stored balance | Ledger balance | Excess explained by |
|---|---|---|---|
| `t1NYTEuGwnw7nhHGVuN52TfkXhSGeCM1ctv` | 211.34418752 | 100.10680601 | 13,601–13,606 (45 tx, receive only) |
| `t1XsaRNHtLiMWSgTZw3WxusQM3Fq2o718pX` | 353.85953193 | 160.61367024 | 13,601–13,606 (57 tx, receive only) |
| `t1ZJQNuop1oytQ7ow4Kq8o9if3astavba5W` | 93.97546862 | 0.01084373 | both windows (46 tx) |
| `t1e8HqEemagswggs48GUYpsycq2QCD4erpm` | 29.83451813 | 0 | both windows (16 tx) |

## Cause

During the 2026-07-16 full rebuild, `backfill` wrote its `backfill_height`
checkpoint only every 100 blocks (`current % 100 == 0`), and the address
writer of that time added each block's deltas with
`balance = addresses.balance + EXCLUDED.balance` without checking whether
the block was already written. Core rows used idempotent UPSERTs, so a
re-written block left them unchanged but added its deltas to the summaries
a second time.

A worker stopped after committing height 13,606 (and another after 14,367)
resumed from checkpoint 13,600 (14,300) and re-applied 13,601–13,606
(14,301–14,367). An error abort could not cause this, because that path
checkpoints the last successful height. It needs a process stop or restart
during the rebuild.

Commit `3ebd4df` (2026-08-15) made a re-written block a replay. The writer
holds a per-height lock, detects an existing `blocks` row and recomputes the
touched summaries from the ledger. `replay_idempotency_converges_to_identical_state`
covers this, so the defect does not recur. The damaged rows were never
repaired, however. 9,096 addresses have movement in the two windows. 6,540 of
them were recomputed on 2026-08-14 (their `updated_at` is that day) and are
exact. The other 2,555 were last written on 2026-07-16, or later only through
the delta path, which carries an existing error forward.

`integrity audit` could not see the drift. It checks negative balances and
`balance = total_received - total_sent`, and a doubled delta preserves both.
The audit now also reports `ledger_mismatches`: summaries of addresses with
movement in the range that differ from their full ledger.

## Repair

Preferred: the existing `integrity repair --repair-range-summaries`, run once
per window. It recomputes every address touched in the range from the ledger
under the block-write lock and records a verified run in
`integrity_repair_runs`. Run the dry run first and continue only if it reports
nothing besides `ledger_mismatches`.

```bash
cipherscan-indexer integrity audit --from 13601 --to 13606
cipherscan-indexer integrity audit --from 14301 --to 14367
cipherscan-indexer integrity repair --from 13601 --to 13606 --repair-range-summaries --dry-run
cipherscan-indexer integrity repair --from 13601 --to 13606 --repair-range-summaries
cipherscan-indexer integrity repair --from 14301 --to 14367 --repair-range-summaries
```

Fallback without a new binary: one transaction in `psql` as the table owner.
It holds the exclusive block-write lock, so live block writes wait briefly.
It keeps a backup table of the changed rows and refuses to commit unless
exactly the expected rows change.

```sql
BEGIN;
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '10min';
-- addresses.updated_at is UTC (the indexer's sqlx sessions use UTC); psql may not.
SET LOCAL TimeZone = 'UTC';
-- PostgresWriter::BLOCK_WRITE_LOCK (0x4349_5048_4552), exclusive form.
SELECT pg_advisory_xact_lock(73982158587218);

CREATE TEMP TABLE drift_expected ON COMMIT DROP AS
SELECT activity.address,
       SUM(activity.value_out) - SUM(activity.value_in) AS balance,
       SUM(activity.value_out) AS received,
       SUM(activity.value_in) AS sent,
       COUNT(DISTINCT activity.txid)::int AS tx_count,
       MIN(activity.block_time) AS first_seen,
       MAX(activity.block_time) AS last_seen
FROM address_transactions activity
WHERE activity.address IN (
  SELECT address FROM address_transactions
  WHERE block_height BETWEEN 13601 AND 13606
     OR block_height BETWEEN 14301 AND 14367
)
GROUP BY activity.address;

CREATE TABLE ops_addresses_backup_20261217 AS
SELECT summary.*
FROM addresses summary
JOIN drift_expected expected USING (address)
WHERE summary.balance IS DISTINCT FROM expected.balance
   OR summary.total_received IS DISTINCT FROM expected.received
   OR summary.total_sent IS DISTINCT FROM expected.sent
   OR summary.tx_count IS DISTINCT FROM expected.tx_count
   OR summary.first_seen IS DISTINCT FROM expected.first_seen
   OR summary.last_seen IS DISTINCT FROM expected.last_seen;

-- Expect 2,555 rows and a net change of -75,675,716,527 zat; ROLLBACK otherwise.
SELECT COUNT(*), SUM(expected.balance - backup.balance)
FROM ops_addresses_backup_20261217 backup
JOIN drift_expected expected USING (address);

UPDATE addresses summary
SET balance = expected.balance,
    total_received = expected.received,
    total_sent = expected.sent,
    tx_count = expected.tx_count,
    first_seen = expected.first_seen,
    last_seen = expected.last_seen,
    updated_at = NOW()
FROM ops_addresses_backup_20261217 backup
JOIN drift_expected expected USING (address)
WHERE summary.address = backup.address;

COMMIT;
```

Verify afterwards with `integrity audit` over both windows
(`ledger_mismatches=0`) and with a full-table comparison of `addresses` against
the ledger, which should return no rows. Downstream consumers of
`addresses.balance` (address pages, the exposed-ZEC total and the `addresses`
dataset) pick the change up on their next refresh. Drop the backup table once
the result is confirmed.
