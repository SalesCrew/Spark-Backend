-- SMDurcharbeit campaign-scoped import roster. Additive only: no backfill, row rewrite or delete.
-- Existing campaigns keep roster_source='registry' and NULL membership defaults, so their open
-- obligations keep following the Durcharbeit market registry exactly as before.
BEGIN;
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

ALTER TABLE public.sm_smdurcharbeit_campaigns
  ADD COLUMN roster_source text NOT NULL DEFAULT 'registry',
  ADD CONSTRAINT sm_smdurcharbeit_campaign_roster_source_ck CHECK (roster_source IN ('registry','import'));

ALTER TABLE public.sm_smdurcharbeit_campaign_markets
  ADD COLUMN default_sm_user_id uuid,
  ADD COLUMN default_source_person text,
  ADD CONSTRAINT sm_smdurcharbeit_membership_default_sm_fk
    FOREIGN KEY (default_sm_user_id) REFERENCES public.users(id) ON DELETE RESTRICT;

CREATE INDEX sm_smdurcharbeit_membership_default_sm_idx
  ON public.sm_smdurcharbeit_campaign_markets (default_sm_user_id)
  WHERE default_sm_user_id IS NOT NULL;

COMMENT ON COLUMN public.sm_smdurcharbeit_campaigns.roster_source IS
  'registry: SMs follow the Durcharbeit market registry. import: SMs come from the campaign''s own imported tour list.';
COMMENT ON COLUMN public.sm_smdurcharbeit_campaign_markets.default_sm_user_id IS
  'Campaign-scoped default SM from an imported tour list. NULL keeps following the registry; never changes the registry.';
COMMENT ON COLUMN public.sm_smdurcharbeit_campaign_markets.default_source_person IS
  'Original Verplanung text of the imported tour row, kept for audit.';

COMMIT;
