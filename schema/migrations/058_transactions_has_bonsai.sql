-- Migration 058: transactions.has_bonsai.
--
-- Whether a transaction creates or spends a post-quantum (Bonsai, NU8) coin,
-- stored on the row like has_sapling/has_orchard/has_ironwood, so the
-- explorer's Post-quantum and Transparent transaction filters are a column
-- check instead of building the set of every Bonsai txid on each request.
-- The indexer writes it from the parsed transaction (PQ inputs, or outputs
-- with script_type 'pq_bonsai'); rows written before this migration are
-- backfilled from migration 054's Bonsai index, which is empty, and the
-- backfill free, before NU8.
--
-- ADD COLUMN with a constant default is metadata-only (no table rewrite).
-- Online DDL: do not wrap this migration in a transaction.

SET lock_timeout = '5s';

ALTER TABLE public.transactions
  ADD COLUMN IF NOT EXISTS has_bonsai boolean NOT NULL DEFAULT false;

UPDATE public.transactions t
SET has_bonsai = true
WHERE NOT t.has_bonsai
  AND t.txid IN (
    SELECT txid FROM public.transaction_outputs WHERE script_type = 'pq_bonsai'
    UNION
    SELECT spent_txid FROM public.transaction_outputs
    WHERE script_type = 'pq_bonsai' AND spent_txid IS NOT NULL
  );

RESET lock_timeout;

-- Newest-first Bonsai transaction list and its count.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_transactions_bonsai_list
ON public.transactions (block_height DESC, tx_index DESC)
WHERE has_bonsai;
