-- A reversible management view over two ORIGINAL GM market records.
-- No UPDATE/DELETE/backfill of markets, visits, answers, photos, units or totals.
set lock_timeout = '5s';
set statement_timeout = '60s';

create table public.market_management_links (
  id uuid primary key default gen_random_uuid(),
  universe_market_id uuid not null references public.markets(id) on delete restrict,
  cooler_market_id uuid not null references public.markets(id) on delete restrict,
  display_name_source text not null check (display_name_source in ('universum','kuehler')),
  operation_id uuid not null unique,
  preview_fingerprint text not null,
  original_markets_snapshot jsonb not null,
  created_by_user_id uuid references public.users(id) on delete set null,
  created_at timestamptz not null default now(),
  revision integer not null default 1 check (revision > 0),
  ended_at timestamptz,
  ended_by_user_id uuid references public.users(id) on delete set null,
  end_reason text,
  constraint market_management_links_distinct_members check (universe_market_id <> cooler_market_id),
  constraint market_management_links_end_revision check (
    (ended_at is null and revision = 1 and ended_by_user_id is null and end_reason is null)
    or (ended_at is not null and revision = 2)
  )
);
create unique index market_management_links_universe_active_unique on public.market_management_links(universe_market_id) where ended_at is null;
create unique index market_management_links_cooler_active_unique on public.market_management_links(cooler_market_id) where ended_at is null;
create index market_management_links_universe_history_idx on public.market_management_links(universe_market_id,created_at);
create index market_management_links_cooler_history_idx on public.market_management_links(cooler_market_id,created_at);

alter table public.market_management_links enable row level security;
revoke all on public.market_management_links from public,anon,authenticated;
grant select,insert,update on public.market_management_links to service_role;

create function public.guard_market_management_link() returns trigger language plpgsql set search_path = '' as $$
declare universe_type text; cooler_type text;
begin
  if tg_op = 'DELETE' then
    raise exception 'Market link history cannot be deleted' using errcode='23514',constraint='market_management_link_history_protected';
  end if;
  if tg_op = 'UPDATE' then
    -- User erasure may null actor references; creation evidence stays immutable.
    if (to_jsonb(new)-array['created_by_user_id','ended_by_user_id']) = (to_jsonb(old)-array['created_by_user_id','ended_by_user_id'])
       and (new.created_by_user_id is not distinct from old.created_by_user_id or new.created_by_user_id is null)
       and (new.ended_by_user_id is not distinct from old.ended_by_user_id or new.ended_by_user_id is null) then return new; end if;
    if old.ended_at is not null or new.ended_at is null or new.revision <> 2
       or (to_jsonb(new)-array['ended_at','ended_by_user_id','end_reason','revision']) <> (to_jsonb(old)-array['ended_at','ended_by_user_id','end_reason','revision']) then
      raise exception 'Only ending an active link is permitted' using errcode='23514',constraint='market_management_link_history_protected';
    end if;
    return new;
  end if;
  -- Same order as the API. Also protects membership against direct backend inserts.
  perform id from public.markets where id in (new.universe_market_id,new.cooler_market_id) order by id for update;
  select market_type::text into universe_type from public.markets where id=new.universe_market_id and is_deleted=false;
  select market_type::text into cooler_type from public.markets where id=new.cooler_market_id and is_deleted=false;
  if universe_type is distinct from 'universum' or cooler_type is distinct from 'kuehler' then
    raise exception 'Complementary original market types required' using errcode='23514',constraint='market_management_link_member_types';
  end if;
  if exists(select 1 from public.market_management_links l where l.ended_at is null and
    (l.universe_market_id in (new.universe_market_id,new.cooler_market_id) or l.cooler_market_id in (new.universe_market_id,new.cooler_market_id))) then
    raise exception 'A market is already linked' using errcode='23505',constraint='market_management_link_member_unique';
  end if;
  return new;
end $$;
revoke all on function public.guard_market_management_link() from public,anon,authenticated;
create trigger market_management_link_guard before insert or update or delete on public.market_management_links for each row execute function public.guard_market_management_link();

create function public.guard_linked_market_classification() returns trigger language plpgsql set search_path = '' as $$
begin
  if (new.market_type is distinct from old.market_type or new.address is distinct from old.address or new.postal_code is distinct from old.postal_code or new.city is distinct from old.city or (new.is_deleted and not old.is_deleted)) and exists (
    select 1 from public.market_management_links l where l.ended_at is null and (l.universe_market_id=old.id or l.cooler_market_id=old.id)
  ) then
    raise exception 'End the management link before changing its member types or deleting a member'
      using errcode='23514',constraint='market_management_link_member_protected';
  end if;
  return new;
end $$;
revoke all on function public.guard_linked_market_classification() from public,anon,authenticated;
create trigger market_management_link_member_guard before update of market_type,is_deleted,address,postal_code,city on public.markets for each row execute function public.guard_linked_market_classification();
