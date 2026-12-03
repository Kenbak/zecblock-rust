-- 053: Durable record of each committed `integrity repair`.
-- The repair commits its writes under the short block-write lock and checks the
-- touched address summaries against full history afterwards, in a separate
-- read-only snapshot. A row is written inside the repair transaction with
-- status 'committed_unverified', so it exists exactly when the writes do, and is
-- moved to 'verified' or 'summary_mismatch' once that check completes. A row
-- left at 'committed_unverified' means the writes are committed but the check
-- errored or never ran (verification_error holds the reason when known).
-- summary_mismatches counts touched addresses whose summary differs from their
-- full history; NULL means not measured, never zero.
BEGIN;
SET LOCAL lock_timeout = '2s';
SET LOCAL statement_timeout = '30s';
CREATE TABLE IF NOT EXISTS public.integrity_repair_runs (
    id bigserial PRIMARY KEY,
    from_height bigint NOT NULL CHECK (from_height >= 0),
    to_height bigint NOT NULL CHECK (to_height >= from_height),
    range_summaries boolean NOT NULL,
    touched_addresses integer NOT NULL CHECK (touched_addresses >= 0),
    status text NOT NULL DEFAULT 'committed_unverified'
        CHECK (status IN ('committed_unverified', 'verified', 'summary_mismatch')),
    summary_mismatches bigint CHECK (summary_mismatches >= 0),
    verification_error text,
    committed_at timestamp with time zone NOT NULL DEFAULT now(),
    checked_at timestamp with time zone,
    CHECK ((status = 'committed_unverified') = (summary_mismatches IS NULL)),
    CHECK (status <> 'verified' OR summary_mismatches = 0),
    CHECK (status <> 'summary_mismatch' OR summary_mismatches > 0)
);
CREATE INDEX IF NOT EXISTS integrity_repair_runs_unverified_idx
    ON public.integrity_repair_runs (committed_at)
    WHERE status <> 'verified';
REVOKE ALL ON public.integrity_repair_runs FROM PUBLIC;
DO $$
DECLARE r record;
BEGIN
  -- The repair runs as an address-summary writer.
  FOR r IN SELECT DISTINCT grantee FROM information_schema.role_table_grants
    WHERE table_schema='public' AND table_name='addresses' AND grantee <> 'PUBLIC'
  LOOP
    IF has_table_privilege(r.grantee,'public.addresses','SELECT') THEN
      EXECUTE format('GRANT SELECT ON public.integrity_repair_runs TO %I', r.grantee);
    END IF;
    IF has_table_privilege(r.grantee,'public.addresses','UPDATE') THEN
      EXECUTE format('GRANT INSERT, UPDATE ON public.integrity_repair_runs TO %I', r.grantee);
      EXECUTE format('GRANT USAGE ON SEQUENCE public.integrity_repair_runs_id_seq TO %I', r.grantee);
    END IF;
  END LOOP;
END $$;
COMMIT;
