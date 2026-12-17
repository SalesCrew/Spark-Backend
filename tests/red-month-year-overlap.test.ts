// RED years must not overlap; the admin sees why a year cannot be saved. Synthetic in-memory PGlite only.
import { readFile } from "node:fs/promises";
import assert from "node:assert/strict";
import { test } from "node:test";
import type { AddressInfo } from "node:net";
import express from "express";
import { PGlite } from "@electric-sql/pglite";
import { drizzle } from "drizzle-orm/pglite";
import * as schema from "../src/lib/schema.js";
import { isolatedModule } from "./isolated-module.js";

if (process.env.DATABASE_URL || process.env.SUPABASE_URL || process.env.SUPABASE_SERVICE_ROLE_KEY || process.env.NODE_ENV === "production") {
  throw new Error("Production configuration is forbidden");
}

const migration = await readFile(new URL("../drizzle/0051_persisted_red_month_years.sql", import.meta.url), "utf8");

async function fixture() {
  const pg = new PGlite();
  await pg.exec("create table users (id uuid primary key)");
  await pg.exec(migration.slice(0, migration.indexOf("WITH active_config")));
  const db = drizzle(pg, { schema });
  const calendarStub = {
    getCachedRedMonthCalendarConfig: () => null,
    refreshRedMonthCalendarConfig: async () => undefined,
    setActiveRedMonthCalendarConfig: async () => { throw new Error("legacy config is not used here"); },
  };
  const redMonat = await isolatedModule<Record<string, unknown>>(new URL("../src/lib/red-monat.ts", import.meta.url), { "./red-month-calendar.js": calendarStub });
  const red = await isolatedModule<typeof import("../src/lib/red-month-periods.js")>(new URL("../src/lib/red-month-periods.ts", import.meta.url), {
    "./db.js": { db, sql: async () => [{ red_month_years: "red_month_years", red_month_periods: "red_month_periods" }] },
    "./red-month-calendar.js": calendarStub,
    "./red-monat.js": redMonat,
    "./schema.js": schema,
  });
  const pass = (_req: unknown, _res: unknown, next: () => void) => next();
  const routes = await isolatedModule<typeof import("../src/routes/red-month.js")>(new URL("../src/routes/red-month.ts", import.meta.url), {
    "../lib/kunde-access.js": { requireKundeAdminPermission: pass },
    "../lib/logger.js": { logAction: () => undefined, startActionTimer: () => 0n },
    "../lib/red-month-periods.js": red,
    "../lib/red-month-calendar.js": calendarStub,
    "../middleware/auth.js": { requireAuth: () => pass },
  });
  const app = express();
  app.use(express.json());
  app.use("/admin", routes.adminRedMonthRouter);
  // Same final handler shape as the real app: anything unhandled becomes the generic text.
  app.use((_err: unknown, _req: express.Request, res: express.Response, _next: express.NextFunction) => {
    res.status(500).json({ error: "Ein interner Fehler ist aufgetreten. Bitte erneut versuchen." });
  });
  const server = app.listen(0, "127.0.0.1");
  await new Promise((resolve) => server.once("listening", resolve));
  const base = `http://127.0.0.1:${(server.address() as AddressInfo).port}/admin/red-month/years`;
  const call = async (path: string, method: string, body?: unknown) => {
    const res = await fetch(base + path, { method, headers: { "content-type": "application/json" }, ...(body ? { body: JSON.stringify(body) } : {}) });
    return { status: res.status, body: (await res.json()) as Record<string, unknown> };
  };
  return { pg, red, call, close: () => new Promise((resolve) => server.close(resolve)) };
}

test("a year that starts inside the previous year's RED 13 is refused with the reason and the earliest start", async (t) => {
  const f = await fixture();
  t.after(f.close);
  await f.red.createRedMonthYear({ redYear: 2026, anchorStart: "2026-01-05", cycleWeeks: [4, 4, 5], periodCount: 13, status: "active" });

  const preview = await f.call("/preview", "POST", { redYear: 2027, anchorStart: "2027-01-04", cycleWeeks: [4, 4, 5], periodCount: 12 });
  assert.equal(preview.status, 200);
  assert.equal(preview.body.overlap, "Überschneidet sich mit RED 13 / 2026 (04.01.2027–29.01.2027). Das RED-Jahr kann frühestens am 01.02.2027 starten.");

  const created = await f.call("", "POST", { redYear: 2027, anchorStart: "2027-01-04", cycleWeeks: [4, 4, 5], periodCount: 12, status: "draft" });
  assert.equal(created.status, 409);
  assert.equal(created.body.code, "red_month_period_overlap");
  assert.equal(created.body.error, preview.body.overlap);
  const stored = await f.pg.query("select 1 from red_month_years where red_year = 2027");
  assert.equal(stored.rows.length, 0, "nothing of 2027 may be stored");
});

test("after a 12-period year the next year starts on the following Monday without overlap", async (t) => {
  const f = await fixture();
  t.after(f.close);
  await f.red.createRedMonthYear({ redYear: 2026, anchorStart: "2026-01-05", cycleWeeks: [4, 4, 5], periodCount: 12, status: "active" });
  const preview = await f.call("/preview", "POST", { redYear: 2027, anchorStart: "2027-01-04", cycleWeeks: [4, 4, 5], periodCount: 12 });
  assert.equal(preview.body.overlap, null);
  const created = await f.call("", "POST", { redYear: 2027, anchorStart: "2027-01-04", cycleWeeks: [4, 4, 5], periodCount: 12, status: "draft" });
  assert.equal(created.status, 201);
  const periods = created.body.periods as Array<{ label: string; startDate?: string; start?: string }>;
  assert.equal(periods.length, 12);
});

test("a year running into a later stored year asks for fewer periods", async (t) => {
  const f = await fixture();
  t.after(f.close);
  await f.red.createRedMonthYear({ redYear: 2027, anchorStart: "2027-01-04", cycleWeeks: [4, 4, 5], periodCount: 12 });
  const preview = await f.call("/preview", "POST", { redYear: 2026, anchorStart: "2026-01-05", cycleWeeks: [4, 4, 5], periodCount: 13 });
  assert.equal(preview.body.overlap, "Überschneidet sich mit RED 01 / 2027 (04.01.2027–29.01.2027). Bitte weniger Perioden wählen, damit das RED-Jahr vor dem 04.01.2027 endet.");
});

test("editing a draft does not collide with its own periods, but still with other years", async (t) => {
  const f = await fixture();
  t.after(f.close);
  await f.red.createRedMonthYear({ redYear: 2026, anchorStart: "2026-01-05", cycleWeeks: [4, 4, 5], periodCount: 12, status: "active" });
  const draft = await f.red.createRedMonthYear({ redYear: 2027, anchorStart: "2027-01-04", cycleWeeks: [4, 4, 5], periodCount: 12 });

  const ownPreview = await f.call("/preview", "POST", { redYear: 2027, anchorStart: "2027-01-04", cycleWeeks: [4, 4, 5], periodCount: 12, yearId: draft.year.id });
  assert.equal(ownPreview.body.overlap, null);
  const sameAgain = await f.call(`/${draft.year.id}`, "PATCH", { anchorStart: "2027-01-04", cycleWeeks: [4, 4, 5], periodCount: 12 });
  assert.equal(sameAgain.status, 200);

  const intoPrevious = await f.call(`/${draft.year.id}`, "PATCH", { anchorStart: "2026-12-28", cycleWeeks: [4, 4, 5], periodCount: 12 });
  assert.equal(intoPrevious.status, 409);
  assert.match(String(intoPrevious.body.error), /^Überschneidet sich mit RED 12 \/ 2026 \(30\.11\.2026–01\.01\.2027\)\. Das RED-Jahr kann frühestens am 04\.01\.2027 starten\.$/);
  const kept = await f.pg.query<{ anchor_start: string }>("select anchor_start::text from red_month_years where red_year = 2027");
  assert.equal(kept.rows[0]?.anchor_start, "2027-01-04", "a refused edit keeps the draft unchanged");
});

test("an existing year number is reported to the admin instead of the generic error", async (t) => {
  const f = await fixture();
  t.after(f.close);
  await f.red.createRedMonthYear({ redYear: 2026, anchorStart: "2026-01-05", cycleWeeks: [4, 4, 5], periodCount: 12, status: "active" });
  const again = await f.call("", "POST", { redYear: 2026, anchorStart: "2027-01-04", cycleWeeks: [4, 4, 5], periodCount: 12 });
  assert.equal(again.status, 409);
  assert.equal(again.body.error, "Dieses RED-Jahr existiert bereits.");
});
