// Real market routes on an in-memory database through the production driver. Synthetic data only.
import assert from "node:assert/strict";
import type { AddressInfo } from "node:net";
import test, { after, before, beforeEach } from "node:test";
import { PGlite } from "@electric-sql/pglite";
import { drizzle } from "drizzle-orm/postgres-js";
import express from "express";
import { isolatedModule } from "../tests/isolated-module.js";
import { connectPostgresDriver } from "../tests/pglite-postgres-bridge.js";
import * as billaFilter from "./billa-gm-market-filter.shared.js";
import * as gmMarketSnapshot from "./gm-market-snapshot.shared.js";
import * as conflictModule from "./lib/kuehler-unit-conflict.js";
import * as schema from "./lib/schema.js";
import * as marketClassification from "./market-classification.shared.js";
import * as marketIdentity from "./market-identity.shared.js";
import * as universumImport from "./universum-import.shared.js";

const id = (value: number) => `00000000-0000-4000-8000-00000000000${value}`;
const NEW_SITE = id(1), OLD_SITE = id(2), UNIVERSE_ONLY = id(3), DELETED_SITE = id(4);
const EDITABLE_UNIT = id(9);

const pg = new PGlite();
let driver: Awaited<ReturnType<typeof connectPostgresDriver>>;
let server: ReturnType<express.Express["listen"]>;
let base = "";

before(async () => {
  await pg.exec(`
    create type market_type as enum ('universum', 'kuehler', 'both');
    create table markets (
      id uuid primary key default gen_random_uuid(), standard_market_number text, coke_master_number text, flex_number text,
      name text not null, db_name text not null default '', address text not null default '', postal_code text not null default '',
      city text not null default '', region text not null default '', em_eh text not null default '', employee text not null default '',
      current_gm_name text not null default '', visit_frequency_per_year integer not null default 0, info_flag boolean not null default false,
      info_note text not null default '', universe_market boolean not null default false, market_type market_type not null default 'universum',
      kuehler_stammnr text, is_active boolean not null default true, import_source_file_name text not null default '',
      imported_at timestamptz not null default now(), planned_to_id uuid, is_deleted boolean not null default false,
      created_at timestamptz not null default now(), updated_at timestamptz not null default now()
    );
    create unique index markets_coke_master_number_unique on markets (coke_master_number) where is_deleted = false and coke_master_number is not null;
    create table market_kuehler_units (
      id uuid primary key default gen_random_uuid(), market_id uuid not null references markets(id), name text not null default '',
      employee text not null default '', kuehler_internal_id text, kuehler_bd text, kuehler_anzahl_ks_am_standort integer,
      kuehler_serial_number text, kuehler_technical_ident_no text, kuehler_model text, import_source_file_name text not null default '',
      imported_at timestamptz not null default now(), is_deleted boolean not null default false,
      created_at timestamptz not null default now(), updated_at timestamptz not null default now()
    );
    create unique index market_kuehler_units_internal_id_active_unique on market_kuehler_units (kuehler_internal_id)
      where is_deleted = false and kuehler_internal_id is not null;
    create unique index market_kuehler_units_technical_ident_no_active_unique on market_kuehler_units (kuehler_technical_ident_no)
      where is_deleted = false and kuehler_technical_ident_no is not null;
  `);
  driver = await connectPostgresDriver(pg);
  const unused = new Proxy({}, { get: (_target, key) => (key === "then" ? undefined : () => undefined) });
  const pass = (_req: unknown, _res: unknown, next: () => void) => next();
  const routes = await isolatedModule<{ adminMarketsRouter: express.Router }>(new URL("./routes/markets.ts", import.meta.url), {
    "../lib/schema.js": schema,
    "../lib/db.js": { db: drizzle(driver.sql, { schema }), sql: driver.sql },
    "../lib/kuehler-unit-conflict.js": conflictModule,
    "../lib/kunde-access.js": { requireKundeAdminPermission: pass },
    "../middleware/auth.js": { requireAuth: () => pass },
    "./market-management-links.js": {
      createMarketManagementLinksRouter: () => express.Router(),
      marketManagementLinksErrorHandler: (error: unknown, _req: unknown, _res: unknown, next: (error: unknown) => void) => next(error),
    },
    "../billa-gm-market-filter.shared.js": billaFilter,
    "../gm-market-snapshot.shared.js": gmMarketSnapshot,
    "../market-classification.shared.js": marketClassification,
    "../market-identity.shared.js": marketIdentity,
    "../universum-import.shared.js": universumImport,
    ...Object.fromEntries([
      "./fragebogen.js", "../lib/logger.js", "../lib/kuehler-assignment-progress.js", "../lib/kuehler-assignment-progress-query.js",
      "../lib/market-management-links.js", "../lib/kuehler-unit-lookup.js", "../lib/day-session.js", "../lib/flex-campaign-selection.js",
      "../lib/question-chain-applicability.js", "../lib/red-month-periods.js",
    ].map((name) => [name, unused])),
  });
  const app = express();
  app.use(express.json());
  app.use("/admin/markets", routes.adminMarketsRouter);
  app.use((_error: unknown, _req: express.Request, res: express.Response, _next: express.NextFunction) => {
    res.status(500).json({ error: "Ein interner Fehler ist aufgetreten. Bitte erneut versuchen." });
  });
  server = app.listen(0, "127.0.0.1");
  await new Promise((resolve) => server.once("listening", resolve));
  base = `http://127.0.0.1:${(server.address() as AddressInfo).port}/admin/markets`;
});

after(async () => {
  await new Promise((resolve) => server.close(resolve));
  await driver.close();
  await pg.close();
});

beforeEach(async () => {
  await pg.exec(`
    delete from market_kuehler_units; delete from markets;
    insert into markets (id, name, address, postal_code, city, flex_number, market_type, kuehler_stammnr, coke_master_number, is_active, is_deleted) values
      ('${NEW_SITE}', 'Testmarkt Neu', 'Neuer Weg 2', '1010', 'WIEN', 'T0001', 'both', '1250000001', '1250000001', true, false),
      ('${OLD_SITE}', 'Testmarkt Alt', 'Alter Platz 43', '1010', 'WIEN', 'T0002', 'both', '1200000001', '1200000001', false, false),
      ('${UNIVERSE_ONLY}', 'Testmarkt Universum', 'Ring 1', '1010', 'WIEN', 'T0003', 'universum', '1200000001', null, true, false),
      ('${DELETED_SITE}', 'Testmarkt Weg', '', '', '', null, 'kuehler', '1200000004', '1200000004', false, true);
    insert into market_kuehler_units (id, market_id, kuehler_internal_id, kuehler_technical_ident_no) values
      (gen_random_uuid(), '${OLD_SITE}', '50000001', 'T-1'), (gen_random_uuid(), '${DELETED_SITE}', '50000004', 'T-4'),
      ('${EDITABLE_UNIT}', '${NEW_SITE}', '50000009', 'T-9');
  `);
});

async function send(method: "POST" | "PATCH", path: string, body: Record<string, unknown>) {
  const response = await fetch(`${base}/${path}`, { method, headers: { "content-type": "application/json" }, body: JSON.stringify(body) });
  return { status: response.status, body: await response.json() as { error?: string; code?: string; unit?: { kuehlerInternalId: string } } };
}
const unitCount = async () => Number((await pg.query<{ n: number }>("select count(*)::int as n from market_kuehler_units")).rows[0]!.n);

test("a new cooler with free numbers is saved", async () => {
  const result = await send("POST", `${NEW_SITE}/kuehler-units`, { kuehlerInternalId: "59999999", kuehlerTechnicalIdentNo: "T-99" });
  assert.equal(result.status, 201);
  assert.equal(result.body.unit?.kuehlerInternalId, "59999999");
  assert.equal(await unitCount(), 4);
});

const addConflicts: Array<[string, string, Record<string, unknown>, string]> = [
  ["internal_id at an inactive market", NEW_SITE, { kuehlerInternalId: " 50000001 ", kuehlerTechnicalIdentNo: "T-99" },
    "Kühler nicht gespeichert: internal_id 50000001 ist schon eingetragen beim Markt „Testmarkt Alt“, Alter Platz 43, 1010 WIEN (T0002, inaktiv)."],
  ["Tech. Ident. No. at an inactive market", NEW_SITE, { kuehlerInternalId: "59999999", kuehlerTechnicalIdentNo: "T-1" },
    "Kühler nicht gespeichert: Tech. Ident. No. T-1 ist schon eingetragen beim Markt „Testmarkt Alt“, Alter Platz 43, 1010 WIEN (T0002, inaktiv)."],
  ["internal_id at a deleted market without address", NEW_SITE, { kuehlerInternalId: "50000004" },
    "Kühler nicht gespeichert: internal_id 50000004 ist schon eingetragen beim Markt „Testmarkt Weg“ (gelöscht)."],
  ["internal_id at the same market", NEW_SITE, { kuehlerInternalId: "50000009" },
    "Kühler nicht gespeichert: internal_id 50000009 ist bei diesem Markt schon eingetragen."],
  ["Stammnr. already used when a Universum market gets its first cooler", UNIVERSE_ONLY, { kuehlerInternalId: "59999999" },
    "Kühler nicht gespeichert: Stammnr. 1200000001 gehört schon zum Markt „Testmarkt Alt“, Alter Platz 43, 1010 WIEN (T0002, inaktiv)."],
];
for (const [name, marketId, body, message] of addConflicts) {
  test(`adding names the reason: ${name}`, async () => {
    const result = await send("POST", `${marketId}/kuehler-units`, body);
    assert.deepEqual(result, { status: 409, body: { error: message, code: "kuehler_unit_conflict" } });
    assert.equal(await unitCount(), 3);
  });
}

test("editing a cooler to a used number names the market and keeps the cooler unchanged", async () => {
  const result = await send("PATCH", `${NEW_SITE}/kuehler-units/${EDITABLE_UNIT}`, { kuehlerInternalId: "50000001" });
  assert.equal(result.status, 409);
  assert.match(result.body.error ?? "", /internal_id 50000001 ist schon eingetragen beim Markt „Testmarkt Alt“/);
  const { rows } = await pg.query<{ kuehler_internal_id: string }>(`select kuehler_internal_id from market_kuehler_units where id = '${EDITABLE_UNIT}'`);
  assert.equal(rows[0]?.kuehler_internal_id, "50000009");
});

test("a failed lookup still says the number is taken, and other errors stay internal errors", async () => {
  const broken = { select: () => { const chain = { from: () => chain, innerJoin: () => chain, where: () => chain, limit: () => Promise.reject(new Error("offline")) }; return chain; } };
  const describe = (constraint: string | null) => conflictModule.describeKuehlerUnitConflict(broken as never, constraint, { marketId: NEW_SITE, internalId: "50000001" });
  assert.equal(await describe("market_kuehler_units_internal_id_active_unique"), "Kühler nicht gespeichert: internal_id 50000001 ist bereits vergeben.");
  assert.equal(await describe("markets_flex_number_unique"), null);
  assert.equal(await describe(null), null);
});
