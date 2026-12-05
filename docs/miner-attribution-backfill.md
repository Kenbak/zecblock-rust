# Miner attribution backfill

`blocks.miner_address` is the block's miner payout address, written by the
indexer (`coinbase_miner_address` in `src/db/postgres.rs`):

- the largest transparent coinbase output that is not a funding-stream or
  NU6.1 lockbox-disbursement recipient (ties go to the lower output index);
- only when it carries at least half of what the coinbase distributes outside
  those recipients (transparent outputs plus value sent into shielded pools,
  never less than the block's total fees);
- otherwise NULL, meaning unknown (for example a shielded or split payout).

Earlier indexers stored the first transparent output instead. Output order is
chosen by the miner, so a 1-zatoshi output 0 to a pool's payout address
credited the block to that pool. Historical rows keep the old value until they
are recomputed with `scripts/miner-attribution-backfill.sql`.

## Mainnet dry run, 2026-12-05

Read-only, on the passive standby, heights 0–3,644,802 in 300,000-height
batches (about 110 s per batch for recent heights; 571 s in total).

| Result | Blocks |
| --- | ---: |
| Unchanged | 3,365,865 |
| Different address | 214,742 |
| Address → NULL | 62,392 |
| NULL → address | 1,804 |
| **Total** | **3,644,803** |

- *Different address*: almost all before Canopy, where output 0 was a
  Founders' Reward `t3…` address and the miner was paid in a later output.
  34 recent blocks are solo-pool blocks whose output 0 is a small pool fee;
  the finder's payout now becomes the miner, and the pool's coinbase tag still
  names the pool.
- *Address → NULL*: blocks whose only transparent output is a funding stream or
  Founders' Reward recipient while the miner was paid in a shielded pool,
  including 2,218 blocks from 3,612,419 that stored the Major Grants address
  `t1MkHnkxVjNpNbCrSs3AJ8J7ZSp6NTYiUcG`.
- *NULL → address*: blocks from 3,204,613 whose output 0 was the FPF/ZCG
  address (stored as NULL by migration 024's trigger) and whose miner was paid
  in a later output.

## Procedure

1. Deploy the indexer with the new rule, so new blocks are already correct.
2. Dry run each range (default; `READ ONLY`, safe on a standby):

   ```bash
   psql -X -v ON_ERROR_STOP=1 -v lo=0 -v hi=299999 -f scripts/miner-attribution-backfill.sql
   ```

3. With owner approval, apply on the primary in 10,000-height batches, oldest
   first, pausing between batches and watching replication lag:

   ```bash
   psql -X -v ON_ERROR_STOP=1 -v lo=0 -v hi=9999 -v apply=1 -f scripts/miner-attribution-backfill.sql
   ```

   Each batch is one transaction with a 300 s statement timeout. Heights within
   1,000 of the tip take the indexer's per-height block-writer advisory lock.
   A batch only updates rows whose value changes, and rerunning it is a no-op.
4. Rerun the dry run over the full range; every row must report `same`.
5. Recompute orphan and captured blocks with
   `scripts/miner-attribution-backfill-orphans.sql` (dry run by default,
   `-v apply=1` to write, one transaction):
   - `orphaned_blocks` and `observer_orphan_blocks` apply the rule to their own
     archived coinbase outputs;
   - `captured_blocks` copies the canonical `blocks` value for a canonical hash
     and the orphan archive value otherwise; a row with neither that stores an
     excluded recipient becomes NULL.

   It must run after step 3, because canonical captured rows copy `blocks`.
   Mainnet dry run on 2026-12-05 (before step 3, about 2 s): `orphaned_blocks`
   564 unchanged; `observer_orphan_blocks` 10 to NULL (the Major Grants
   address on shielded-payout orphans, 3,618,526–3,640,659) and 722 unchanged;
   `captured_blocks` holds 2,229 rows with the Major Grants address
   (3,612,419–3,644,804), which follow `blocks` and the archives once those are
   corrected.
6. Refresh derived miner data (pool distribution caches and the miner
   behaviour and destination snapshots) from the corrected rows.
