-- Migration 056: post-quantum address type.
--
-- NU8 post-quantum (Bonsai) addresses (`tu1`, `tutest1`, `turegtest1`) were
-- stored in `addresses` with address_type 'transparent'. The indexer now
-- writes 'post_quantum' for them; this widens the check constraint and
-- relabels rows written before the change. Numbered after the explorer's 055.
--
-- The constraint is added NOT VALID and validated separately, so the
-- validation scan does not block writers. Run outside a transaction.

ALTER TABLE public.addresses DROP CONSTRAINT IF EXISTS addresses_address_type_check;
ALTER TABLE public.addresses
  ADD CONSTRAINT addresses_address_type_check
  CHECK (address_type = ANY (ARRAY['transparent'::text, 'shielded'::text, 'unified'::text, 'post_quantum'::text]))
  NOT VALID;
ALTER TABLE public.addresses VALIDATE CONSTRAINT addresses_address_type_check;

UPDATE public.addresses
SET address_type = 'post_quantum', updated_at = NOW()
WHERE (address LIKE 'tu1%' OR address LIKE 'tutest1%' OR address LIKE 'turegtest1%')
  AND address_type IS DISTINCT FROM 'post_quantum';
