import assert from "node:assert/strict";
import test from "node:test";
import { PGlite } from "@electric-sql/pglite";
import { drizzle } from "drizzle-orm/pglite";
import {
  KUEHLER_UNIT_LOOKUP_MAX_IDS,
  lookupKuehlerUnitMarkets,
  normalizeKuehlerInternalId,
  parseKuehlerUnitLookupIds,
} from "./lib/kuehler-unit-lookup.js";

const MARKET_A = "00000000-0000-4000-8000-0000000000a1";
const MARKET_B = "00000000-0000-4000-8000-0000000000b2";

async function syntheticDatabase() {
  const pg = new PGlite();
  await pg.exec(`
    create table markets (id uuid primary key);
    create table market_kuehler_units (
      id uuid primary key default gen_random_uuid(),
      market_id uuid not null references markets(id),
      kuehler_internal_id text,
      is_deleted boolean not null default false
    );
    insert into markets (id) values ('${MARKET_A}'), ('${MARKET_B}');
    insert into market_kuehler_units (market_id, kuehler_internal_id, is_deleted) values
      ('${MARKET_A}', '56906781', false),
      ('${MARKET_A}', ' 5676 2159 ', false),
      ('${MARKET_B}', '57194712', true),
      ('${MARKET_B}', 'eq-77', false),
      ('${MARKET_B}', null, false);
  `);
  return drizzle(pg);
}

test("equipment numbers are normalized like spreadsheet cells", () => {
  assert.equal(normalizeKuehlerInternalId(" 56906781 "), "56906781");
  assert.equal(normalizeKuehlerInternalId(56906781), "56906781");
  assert.equal(normalizeKuehlerInternalId("56906781.0"), "56906781");
  assert.equal(normalizeKuehlerInternalId("eq 77"), "EQ77");
  assert.equal(normalizeKuehlerInternalId(null), "");
});

test("lookup body accepts strings and numbers, drops blanks and duplicates", () => {
  assert.deepEqual(parseKuehlerUnitLookupIds({ internalIds: ["56906781", 56906781, " ", "eq-77"] }), ["56906781", "EQ-77"]);
  assert.equal(parseKuehlerUnitLookupIds({ internalIds: "56906781" }), null);
  assert.equal(parseKuehlerUnitLookupIds({}), null);
  assert.equal(parseKuehlerUnitLookupIds({ internalIds: Array.from({ length: KUEHLER_UNIT_LOOKUP_MAX_IDS + 1 }, (_, i) => String(i)) }), null);
});

test("lookup returns the market of each active cooler and ignores deleted coolers", async () => {
  const db = await syntheticDatabase();
  const units = await lookupKuehlerUnitMarkets(db, ["56906781", "56762159", "57194712", "EQ-77", "99999999"]);
  const byId = Object.fromEntries(units.map((unit) => [unit.internalId, unit.marketId]));
  assert.deepEqual(byId, { "56906781": MARKET_A, "56762159": MARKET_A, "EQ-77": MARKET_B });
  assert.deepEqual(await lookupKuehlerUnitMarkets(db, []), []);
});
