// Pure injected SQL boundary. Never import the configured DB, Auth, Storage or jobs.
import { createHash } from "node:crypto";
import { getTableColumns, sql, type SQL } from "drizzle-orm";
import { markets } from "./schema.js";

export interface MarketLinkStore {
  query<T>(query: SQL): Promise<T[]>;
  transaction<T>(run: (store: MarketLinkStore) => Promise<T>): Promise<T>;
}
export function marketLinkStore(database: unknown): MarketLinkStore {
  const db = database as {
    execute: (query: SQL) => Promise<unknown>;
    transaction: (run: (tx: unknown) => Promise<unknown>) => Promise<unknown>;
  };
  if (typeof db.execute !== "function" || typeof db.transaction !== "function")
    throw new Error("A transactional database is required");
  return {
    async query<T>(query: SQL) {
      const result = await db.execute(query);
      return (
        Array.isArray(result) ? result : (result as { rows: T[] }).rows
      ) as T[];
    },
    async transaction<T>(run: (store: MarketLinkStore) => Promise<T>) {
      return (await db.transaction((tx) => run(marketLinkStore(tx)))) as T;
    },
  };
}

export class MarketLinkError extends Error {
  constructor(
    public status: number,
    public code: string,
    message: string,
  ) {
    super(message);
  }
}
export type MarketLink = {
  id: string;
  universeMarketId: string;
  coolerMarketId: string;
  displayNameSource: "universum" | "kuehler";
  revision: number;
  operationId: string;
  createdAt: string;
  endedAt: string | null;
};
type OriginalMarket = typeof markets.$inferSelect;
type Count = {
  marketId: string;
  visits: number;
  answers: number;
  photos: number;
  coolers: number;
  drafts: number;
};
export type MarketLinkPreview = {
  universe: OriginalMarket;
  cooler: OriginalMarket;
  fingerprint: string;
  counts: Count[];
  planning: Array<{
    marketId: string;
    campaignId: string;
    campaignName: string;
    section: string;
    gmName: string;
    target: number;
  }>;
  warnings: string[];
};
const rowColumns = sql.join(
  Object.entries(getTableColumns(markets)).map(
    ([key, column]) => sql`${column} as ${sql.identifier(key)}`,
  ),
  sql`, `,
);
const linkColumns = sql`id, universe_market_id as "universeMarketId", cooler_market_id as "coolerMarketId", display_name_source as "displayNameSource", revision, operation_id as "operationId", created_at::text as "createdAt", ended_at::text as "endedAt"`;
const norm = (v: string | null | undefined) =>
  String(v ?? "")
    .normalize("NFKC")
    .trim()
    .toLocaleLowerCase("de-AT")
    .replace(/\s+/g, " ");
const uuidList = (ids: string[]) =>
  sql.join(
    ids.map((id) => sql`${id}::uuid`),
    sql`, `,
  );

export async function marketLinksReady(db: MarketLinkStore) {
  const [row] = await db.query<{ ready: boolean }>(
    sql`select to_regclass('public.market_management_links') is not null as ready`,
  );
  return Boolean(row?.ready);
}
async function requireReady(db: MarketLinkStore) {
  if (!(await marketLinksReady(db)))
    throw new MarketLinkError(
      503,
      "market_links_not_ready",
      "Der Marktabgleich ist noch nicht freigeschaltet.",
    );
}
export async function listMarketLinks(
  db: MarketLinkStore,
): Promise<MarketLink[]> {
  return db.query<MarketLink>(
    sql`select ${linkColumns} from public.market_management_links where ended_at is null order by created_at,id`,
  );
}
async function loadOriginalMarkets(
  db: MarketLinkStore,
  ids: string[],
  lock = false,
) {
  const result = await db.query<OriginalMarket>(
    sql`select ${rowColumns} from ${markets} where ${markets.id} in (${uuidList(ids)}) order by ${markets.id} ${lock ? sql`for update` : sql``}`,
  );
  return result.map((row) => ({
    ...row,
    createdAt: new Date(row.createdAt),
    updatedAt: new Date(row.updatedAt),
    importedAt: new Date(row.importedAt),
  }));
}
function complementaryPair(rows: OriginalMarket[], ids: string[]) {
  if (ids[0] === ids[1])
    throw new MarketLinkError(
      400,
      "market_link_same_record",
      "Bitte zwei unterschiedliche Märkte auswählen.",
    );
  if (rows.length !== 2 || rows.some((row) => row.isDeleted))
    throw new MarketLinkError(
      404,
      "market_link_not_found",
      "Mindestens ein Markteintrag ist nicht mehr verfügbar.",
    );
  const universe = rows.find((row) => row.marketType === "universum");
  const cooler = rows.find((row) => row.marketType === "kuehler");
  if (!universe || !cooler)
    throw new MarketLinkError(
      422,
      "market_link_types",
      "Der Abgleich benötigt einen Universumsmarkt und einen separaten Kühlermarkt. Bereits kombinierte Einträge werden nicht erneut zusammengeführt.",
    );
  if (!universe.flexNumber?.trim())
    throw new MarketLinkError(
      422,
      "market_link_universe_identity",
      "Bitte beim Universumsmarkt zuerst die Flex-Nummer ergänzen.",
    );
  if (!(cooler.kuehlerStammnr || cooler.cokeMasterNumber)?.trim())
    throw new MarketLinkError(
      422,
      "market_link_cooler_identity",
      "Beim Kühlermarkt fehlt die Stammnummer.",
    );
  if (
    !norm(universe.postalCode) ||
    !norm(universe.city) ||
    norm(universe.postalCode) !== norm(cooler.postalCode) ||
    norm(universe.city) !== norm(cooler.city)
  ) {
    throw new MarketLinkError(
      422,
      "market_link_location",
      "Die Einträge haben unterschiedliche oder fehlende Ortsangaben. Bitte zuerst PLZ und Ort der beiden Märkte prüfen.",
    );
  }
  return { universe, cooler };
}
async function requireUnlinked(db: MarketLinkStore, ids: string[]) {
  const found = await db.query(
    sql`select id from public.market_management_links where ended_at is null and (universe_market_id in (${uuidList(ids)}) or cooler_market_id in (${uuidList(ids)})) limit 1`,
  );
  if (found.length)
    throw new MarketLinkError(
      409,
      "market_already_linked",
      "Mindestens ein Eintrag wurde bereits verknüpft. Bitte den aktuellen Stand laden.",
    );
}
function fingerprint(rows: OriginalMarket[]) {
  // Complete records, sorted independently of classification. A concurrent type,
  // location, note, deletion or revision change always invalidates the preview.
  return createHash("sha256")
    .update(JSON.stringify([...rows].sort((a, b) => a.id.localeCompare(b.id))))
    .digest("hex");
}
async function countsFor(db: MarketLinkStore, ids: string[]): Promise<Count[]> {
  return db.query<Count>(sql`
    select m.id as "marketId",
      (select count(*)::int from public.visit_sessions v where v.market_id=m.id and not v.is_deleted and v.status='submitted') as visits,
      (select count(*)::int from public.visit_answers a join public.visit_sessions v on v.id=a.visit_session_id where v.market_id=m.id and not v.is_deleted and v.status='submitted' and not a.is_deleted) as answers,
      (select count(*)::int from public.visit_answer_photos p join public.visit_answers a on a.id=p.visit_answer_id join public.visit_sessions v on v.id=a.visit_session_id where v.market_id=m.id and not v.is_deleted and v.status='submitted' and not a.is_deleted and not p.is_deleted) as photos,
      (select count(*)::int from public.market_kuehler_units k where k.market_id=m.id and not k.is_deleted) as coolers,
      (select count(*)::int from public.visit_sessions v where v.market_id=m.id and not v.is_deleted and v.status='draft') as drafts
    from public.markets m where m.id in (${uuidList(ids)}) order by m.id`);
}
export async function previewMarketLink(
  db: MarketLinkStore,
  ids: string[],
): Promise<MarketLinkPreview> {
  await requireReady(db);
  const { universe, cooler } = complementaryPair(
    await loadOriginalMarkets(db, ids),
    ids,
  );
  await requireUnlinked(db, ids);
  const [counts, planning] = await Promise.all([
    countsFor(db, ids),
    db.query<MarketLinkPreview["planning"][number]>(sql`
      select a.market_id as "marketId",c.id as "campaignId",c.name as "campaignName",c.section::text as section,
        trim(coalesce(u.first_name,'')||' '||coalesce(u.last_name,'')) as "gmName",a.visit_target_count as target
      from public.campaign_market_assignments a join public.campaigns c on c.id=a.campaign_id
      left join public.users u on u.id=a.gm_user_id
      where a.market_id in (${uuidList(ids)}) and not a.is_deleted and not c.is_deleted
        and c.status in ('active','scheduled') order by c.section,c.name,a.id`),
  ]);
  const warnings: string[] = [];
  if (
    norm(universe.cokeMasterNumber) &&
    norm(universe.cokeMasterNumber) !==
      norm(cooler.cokeMasterNumber || cooler.kuehlerStammnr)
  ) {
    warnings.push(
      "Die Coke-Stammnummern unterscheiden sich. Beide bleiben beim ursprünglichen Datensatz; die gemeinsame Marktansicht zeigt die Kühler-Stammnummer. Exporte und Importe verwenden weiterhin die Originaldaten.",
    );
  }
  if (norm(universe.address) !== norm(cooler.address))
    warnings.push(
      "Die Adressen sind unterschiedlich geschrieben. Bitte den gemeinsamen Standort prüfen.",
    );
  if (norm(universe.dbName) !== norm(cooler.dbName))
    warnings.push(
      "Die Handelsketten-Bezeichnungen unterscheiden sich. Die ursprünglichen Zuordnungen bleiben bestehen.",
    );
  if (
    planning.some((a) =>
      planning.some(
        (b) => a.marketId !== b.marketId && a.section === b.section,
      ),
    )
  )
    warnings.push(
      "Beide Datensätze haben Zuordnungen im gleichen Besuchsbereich. Diese Aufgaben bleiben unabhängig bestehen; keine Zuordnung wird beendet oder doppelt als erledigt gezählt.",
    );
  if (counts.some((row) => row.drafts > 0))
    warnings.push(
      "Es gibt laufende Fragebögen. Sie bleiben unter ihren ursprünglichen Markt-IDs normal fortsetzbar.",
    );
  return {
    universe,
    cooler,
    fingerprint: fingerprint([universe, cooler]),
    counts,
    planning,
    warnings,
  };
}
export async function commitMarketLink(
  db: MarketLinkStore,
  input: {
    marketIds: [string, string];
    fingerprint: string;
    operationId: string;
    displayNameSource: "universum" | "kuehler";
    actorId: string;
  },
) {
  await requireReady(db);
  return db.transaction(async (tx) => {
    await tx.query(sql`set local lock_timeout='5s'`);
    const prior = await tx.query<MarketLink>(
      sql`select ${linkColumns} from public.market_management_links where operation_id=${input.operationId}::uuid`,
    );
    if (prior[0]) {
      const sameIds = [
        prior[0].universeMarketId,
        prior[0].coolerMarketId,
      ].every((id) => input.marketIds.includes(id));
      if (!sameIds || prior[0].displayNameSource !== input.displayNameSource)
        throw new MarketLinkError(
          409,
          "market_link_operation_reused",
          "Diese Aktion wurde bereits für einen anderen Abgleich verwendet.",
        );
      if (prior[0].endedAt)
        throw new MarketLinkError(
          409,
          "market_link_ended",
          "Diese Verknüpfung wurde bereits wieder aufgehoben.",
        );
      return { link: prior[0], alreadyLinked: true };
    }
    const originalRows = await loadOriginalMarkets(tx, input.marketIds, true);
    if (fingerprint(originalRows) !== input.fingerprint)
      throw new MarketLinkError(
        409,
        "market_link_changed",
        "Ein Markteintrag wurde inzwischen geändert. Deine Auswahl bleibt erhalten. Bitte den aktuellen Vergleich laden.",
      );
    const { universe, cooler } = complementaryPair(
      originalRows,
      input.marketIds,
    );
    // Recheck after obtaining both member locks, including a simultaneous retry.
    const retried = await tx.query<MarketLink>(
      sql`select ${linkColumns} from public.market_management_links where operation_id=${input.operationId}::uuid`,
    );
    if (
      retried[0] &&
      retried[0].universeMarketId === universe.id &&
      retried[0].coolerMarketId === cooler.id &&
      retried[0].displayNameSource === input.displayNameSource &&
      !retried[0].endedAt
    )
      return { link: retried[0], alreadyLinked: true };
    await requireUnlinked(tx, input.marketIds);
    const [link] = await tx.query<MarketLink>(sql`
      insert into public.market_management_links(universe_market_id,cooler_market_id,display_name_source,operation_id,preview_fingerprint,original_markets_snapshot,created_by_user_id)
      values(${universe.id}::uuid,${cooler.id}::uuid,${input.displayNameSource},${input.operationId}::uuid,${input.fingerprint},${JSON.stringify({ universe, cooler })}::jsonb,${input.actorId}::uuid)
      returning ${linkColumns}`);
    return { link: link!, alreadyLinked: false };
  });
}
export async function endMarketLink(
  db: MarketLinkStore,
  input: {
    id: string;
    revision: number;
    actorId: string;
    reason?: string | undefined;
  },
) {
  await requireReady(db);
  return db.transaction(async (tx) => {
    const [link] = await tx.query<MarketLink>(
      sql`select ${linkColumns} from public.market_management_links where id=${input.id}::uuid for update`,
    );
    if (!link)
      throw new MarketLinkError(
        404,
        "market_link_not_found",
        "Die Verknüpfung wurde nicht gefunden.",
      );
    if (link.endedAt || link.revision !== input.revision)
      throw new MarketLinkError(
        409,
        "market_link_changed",
        "Die Verknüpfung wurde inzwischen geändert. Bitte den aktuellen Stand laden.",
      );
    const [ended] = await tx.query<MarketLink>(
      sql`update public.market_management_links set ended_at=now(),ended_by_user_id=${input.actorId}::uuid,end_reason=${input.reason?.trim() || null},revision=2 where id=${input.id}::uuid returning ${linkColumns}`,
    );
    return ended!;
  });
}

export async function readMarketHistory(
  db: MarketLinkStore,
  input: {
    marketId: string;
    linkId?: string | undefined;
    beforeAt?: string | undefined;
    beforeId?: string | undefined;
    limit: number;
  },
) {
  await requireReady(db);
  const [link] = await db.query<MarketLink>(
    sql`select ${linkColumns} from public.market_management_links where ended_at is null and (universe_market_id=${input.marketId}::uuid or cooler_market_id=${input.marketId}::uuid) limit 1`,
  );
  if (input.linkId && input.linkId !== link?.id)
    throw new MarketLinkError(
      409,
      "market_link_changed",
      "Die Marktverknüpfung wurde inzwischen geändert. Bitte das Marktdetail neu öffnen.",
    );
  if (link && input.beforeAt && !input.linkId)
    throw new MarketLinkError(
      400,
      "market_history_context_required",
      "Bitte den Verlauf neu laden.",
    );
  const ids = link
    ? [link.universeMarketId, link.coolerMarketId]
    : [input.marketId];
  const rows = await db.query<{
    sessionId: string;
    marketId: string;
    marketName: string;
    gmName: string;
    submittedAt: string | null;
    occurredAt: string;
    startedAt: string;
    sections: Array<{
      section: string;
      campaignId: string;
      fragebogenName: string;
    }>;
    answerCount: number;
    photoCount: number;
  }>(sql`
    select v.id as "sessionId",v.market_id as "marketId",m.name as "marketName",
      trim(coalesce(u.first_name,'')||' '||coalesce(u.last_name,'')) as "gmName",
      v.submitted_at::text as "submittedAt",coalesce(v.submitted_at,v.started_at,v.created_at)::text as "occurredAt",v.started_at::text as "startedAt",
      coalesce((select jsonb_agg(jsonb_build_object('section',s.section,'campaignId',s.campaign_id,'fragebogenName',s.fragebogen_name_snapshot) order by s.order_index,s.id) from public.visit_session_sections s where s.visit_session_id=v.id and not s.is_deleted),'[]'::jsonb) as sections,
      (select count(*)::int from public.visit_answers a where a.visit_session_id=v.id and not a.is_deleted) as "answerCount",
      (select count(*)::int from public.visit_answer_photos p join public.visit_answers a on a.id=p.visit_answer_id where a.visit_session_id=v.id and not a.is_deleted and not p.is_deleted) as "photoCount"
    from public.visit_sessions v join public.markets m on m.id=v.market_id left join public.users u on u.id=v.gm_user_id
    where v.market_id in (${uuidList(ids)}) and not v.is_deleted and v.status='submitted'
      ${input.beforeAt && input.beforeId ? sql`and (coalesce(v.submitted_at,v.started_at,v.created_at),v.id)<(${input.beforeAt}::timestamptz,${input.beforeId}::uuid)` : sql``}
    order by coalesce(v.submitted_at,v.started_at,v.created_at) desc,v.id desc limit ${input.limit + 1}`);
  const hasMore = rows.length > input.limit,
    visits = rows.slice(0, input.limit),
    last = visits.at(-1);
  return {
    visits,
    hasMore,
    nextCursor:
      hasMore && last
        ? {
            beforeAt: new Date(last.occurredAt).toISOString(),
            beforeId: last.sessionId,
          }
        : null,
  };
}

export function marketLinkConstraintError(
  error: unknown,
): MarketLinkError | null {
  let current = error;
  for (let i = 0; i < 6 && current && typeof current === "object"; i++) {
    const row = current as {
      constraint?: string;
      constraint_name?: string;
      code?: string;
      cause?: unknown;
    };
    const name = row.constraint || row.constraint_name || "";
    if (name === "market_management_link_member_protected")
      return new MarketLinkError(
        409,
        "market_link_member_protected",
        "Dieser Markt ist mit einem zweiten Datensatz verknüpft. Bitte die Verknüpfung zuerst im Marktdetail aufheben, bevor du den Markt-Typ oder Standort änderst oder einen Eintrag löschst.",
      );
    if (name.startsWith("market_management_link") && row.code === "23505")
      return new MarketLinkError(
        409,
        "market_already_linked",
        "Ein Eintrag wurde inzwischen verknüpft. Bitte den aktuellen Stand laden.",
      );
    if (name.startsWith("market_management_links_") && row.code === "23503")
      return new MarketLinkError(
        409,
        "market_link_history_protected",
        "Der Markt besitzt Verknüpfungshistorie und kann nicht endgültig gelöscht werden.",
      );
    if (name === "market_management_link_history_protected")
      return new MarketLinkError(
        409,
        "market_link_history_protected",
        "Die Verknüpfungshistorie bleibt geschützt.",
      );
    if (row.code === "55P03" || row.code === "40P01")
      return new MarketLinkError(
        409,
        "market_link_busy",
        "Die Märkte werden gerade bearbeitet. Deine Auswahl bleibt erhalten; bitte erneut prüfen.",
      );
    current = row.cause;
  }
  return null;
}
