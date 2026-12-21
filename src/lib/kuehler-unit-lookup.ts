// Read-only lookup: which market holds the cooler with a given equipment number (kuehler_internal_id).
// This module must not import db.ts, auth, Supabase or background jobs.
import { and, eq, inArray, sql } from "drizzle-orm";
import type { PgDatabase, PgQueryResultHKT } from "drizzle-orm/pg-core";
import { z } from "zod";
import { marketKuehlerUnits } from "./schema.js";

export const KUEHLER_UNIT_LOOKUP_MAX_IDS = 5000;
const MAX_INTERNAL_ID_LENGTH = 64;

export type KuehlerUnitMarketMatch = { internalId: string; marketId: string };

type LookupDatabase = Pick<PgDatabase<PgQueryResultHKT>, "select">;

export function normalizeKuehlerInternalId(value: unknown): string {
  const compact = String(value ?? "").trim().replace(/\s+/g, "").toUpperCase();
  return /^\d+\.0+$/.test(compact) ? compact.replace(/\.0+$/, "") : compact;
}

const lookupBodySchema = z.object({
  internalIds: z.array(z.union([z.string(), z.number()])).max(KUEHLER_UNIT_LOOKUP_MAX_IDS),
});

export function parseKuehlerUnitLookupIds(body: unknown): string[] | null {
  const parsed = lookupBodySchema.safeParse(body);
  if (!parsed.success) return null;
  const ids = new Set<string>();
  for (const value of parsed.data.internalIds) {
    const normalized = normalizeKuehlerInternalId(value);
    if (normalized && normalized.length <= MAX_INTERNAL_ID_LENGTH) ids.add(normalized);
  }
  return Array.from(ids);
}

export async function lookupKuehlerUnitMarkets(database: LookupDatabase, internalIds: string[]): Promise<KuehlerUnitMarketMatch[]> {
  if (internalIds.length === 0) return [];
  const normalizedInternalId = sql<string>`upper(regexp_replace(coalesce(${marketKuehlerUnits.kuehlerInternalId}, ''), '\\s+', '', 'g'))`;
  const rows = await database
    .select({ internalId: normalizedInternalId, marketId: marketKuehlerUnits.marketId })
    .from(marketKuehlerUnits)
    .where(and(eq(marketKuehlerUnits.isDeleted, false), inArray(normalizedInternalId, internalIds)));
  return rows.map((row) => ({ internalId: String(row.internalId), marketId: String(row.marketId) }));
}
