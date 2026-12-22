// Explains why a cooler could not be saved: which market already holds the number.
// This module must not import db.ts, auth, Supabase or background jobs.
import { and, eq } from "drizzle-orm";
import type { PgDatabase, PgQueryResultHKT } from "drizzle-orm/pg-core";
import { marketKuehlerUnits, markets } from "./schema.js";

const INTERNAL_ID_CONSTRAINT = "market_kuehler_units_internal_id_active_unique";
const TECHNICAL_IDENT_NO_CONSTRAINT = "market_kuehler_units_technical_ident_no_active_unique";
const STAMMNR_CONSTRAINT = "markets_coke_master_number_unique";

type ConflictDatabase = Pick<PgDatabase<PgQueryResultHKT>, "select">;

type ConflictInput = {
  marketId: string;
  internalId?: string | null;
  technicalIdentNo?: string | null;
  stammnr?: string | null;
};

const holderColumns = {
  id: markets.id,
  name: markets.name,
  address: markets.address,
  postalCode: markets.postalCode,
  city: markets.city,
  flexNumber: markets.flexNumber,
  isActive: markets.isActive,
  isDeleted: markets.isDeleted,
};

type ConflictHolder = Pick<typeof markets.$inferSelect, keyof typeof holderColumns>;

export function kuehlerUnitConstraintLabel(constraint: string | null): "internal_id" | "Tech. Ident. No." | null {
  if (constraint === INTERNAL_ID_CONSTRAINT) return "internal_id";
  if (constraint === TECHNICAL_IDENT_NO_CONSTRAINT) return "Tech. Ident. No.";
  return null;
}

function describeHolder(holder: ConflictHolder): string {
  const place = [holder.postalCode, holder.city].map((part) => part.trim()).filter(Boolean).join(" ");
  const location = [holder.address.trim(), place].filter(Boolean).join(", ");
  const state = holder.isDeleted ? "gelöscht" : holder.isActive ? null : "inaktiv";
  const details = [holder.flexNumber?.trim(), state].filter(Boolean).join(", ");
  return `„${holder.name.trim()}“${location ? `, ${location}` : ""}${details ? ` (${details})` : ""}`;
}

/** Returns the message for the user, or null when the constraint has nothing to do with saving a cooler. */
export async function describeKuehlerUnitConflict(
  database: ConflictDatabase,
  constraint: string | null,
  input: ConflictInput,
): Promise<string | null> {
  const label = kuehlerUnitConstraintLabel(constraint);
  if (!label && constraint !== STAMMNR_CONSTRAINT) return null;

  const value = (label === "internal_id" ? input.internalId : label ? input.technicalIdentNo : input.stammnr) ?? null;
  const subject = `${label ?? "Stammnr."}${value ? ` ${value}` : ""}`;
  const fallback = `Kühler nicht gespeichert: ${subject} ist bereits vergeben.`;
  if (!value) return fallback;

  // The holder only improves the text. A failed lookup must not turn the conflict back into an internal error.
  const [holder] = await (label
    ? database
        .select(holderColumns)
        .from(marketKuehlerUnits)
        .innerJoin(markets, eq(markets.id, marketKuehlerUnits.marketId))
        .where(and(
          eq(label === "internal_id" ? marketKuehlerUnits.kuehlerInternalId : marketKuehlerUnits.kuehlerTechnicalIdentNo, value),
          eq(marketKuehlerUnits.isDeleted, false),
        ))
        .limit(1)
    : database
        .select(holderColumns)
        .from(markets)
        .where(and(eq(markets.cokeMasterNumber, value), eq(markets.isDeleted, false)))
        .limit(1)
  ).catch(() => [] as ConflictHolder[]);
  if (!holder) return fallback;
  if (!label) return `Kühler nicht gespeichert: ${subject} gehört schon zum Markt ${describeHolder(holder)}.`;
  if (holder.id === input.marketId) return `Kühler nicht gespeichert: ${subject} ist bei diesem Markt schon eingetragen.`;
  return `Kühler nicht gespeichert: ${subject} ist schon eingetragen beim Markt ${describeHolder(holder)}.`;
}
