-- Migration 060: transactions.zip233_amount.
--
-- ZIP 233 (NU8): a v7 transaction can remove value from circulation. The
-- amount is the negated NSM value pool delta; it leaves the chain value
-- pools and is paid to no one, so it is neither an output nor part of the
-- fee. Exact integer zatoshis. NULL before v7 (and for rows written before
-- this migration until they are reindexed); 0 for a v7 transaction that
-- removes nothing. The indexer writes it from the parsed transaction.
--
-- Rows already indexed stay NULL: the amount is not derivable from stored
-- columns in general (shielded value balances), so reindex the post-NU8
-- range to fill it. Before NU8 activates on a network there is nothing to
-- fill.
--
-- ADD COLUMN without a default is metadata-only (no table rewrite).

SET lock_timeout = '5s';

ALTER TABLE public.transactions
  ADD COLUMN IF NOT EXISTS zip233_amount bigint;

RESET lock_timeout;
