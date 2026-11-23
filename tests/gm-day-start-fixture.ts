import { and, eq, sql } from "drizzle-orm";
import express from "express";
import * as shared from "../src/lib/admin-zeiterfassung.js";
import * as mileage from "../src/lib/gm-mileage-service.js";
import { isolatedModule } from "./isolated-module.js";
import { spezialfragenPeriodFixture } from "./spezialfragen-period-fixture.js";

/** Real routes, column defaults and unique indexes; no production configuration or jobs. */
export async function createDayStartFixture() {
  const f = await spezialfragenPeriodFixture();
  let now = new Date("2026-11-23T08:00:00Z");
  class Clock extends Date {
    constructor(value?: string | number | Date) { super(value === undefined ? now.getTime() : value instanceof Date ? value.getTime() : value); }
    static now() { return now.getTime(); }
  }
  const auth = { requireAuth: (roles: string[]) => (req: express.Request, res: express.Response, next: express.NextFunction) => {
    const token = req.get("authorization");
    const role = token === "Bearer synthetic-gm" ? "gm" : token === "Bearer synthetic-gm-admin" ? "admin" : token === "Bearer synthetic-sm" ? "sm" : null;
    if (!role) { res.sendStatus(401); return; }
    if (!roles.includes(role)) { res.sendStatus(403); return; }
    Object.assign(req, { authUser: { appUserId: role === "gm" ? f.ids.gm : f.ids.admin, role } }); next();
  } };
  const failures: string[] = [];
  const logger = { logAction() {}, startActionTimer: () => 0, logger: { info() {}, warn() {}, error() {} } };
  let insertGate: { remaining: number; ready: Promise<void>; release(): void } | null = null;
  // PGlite has one connection. Pause immediately before executing each actual
  // INSERT so every HTTP request has observed the missing day, as in production.
  const gateInsert = (builder: object): object => new Proxy(builder, { get(target, key) {
    const value = Reflect.get(target, key);
    if (key === "returning") return async (...args: unknown[]) => {
      const gate = insertGate;
      if (gate) {
        if (--gate.remaining === 0) { insertGate = null; gate.release(); }
        await gate.ready;
      }
      return value.apply(target, args);
    };
    if (typeof value !== "function") return value;
    return (...args: unknown[]) => {
      const next = value.apply(target, args);
      return key === "values" || key === "onConflictDoNothing" ? gateInsert(next) : next;
    };
  } });
  const routeDb = new Proxy(f.database, { get(target, key) {
    if (key === "insert") return (table: typeof f.schema.gmDaySessions) => gateInsert(target.insert(table));
    const value = Reflect.get(target, key); return typeof value === "function" ? value.bind(target) : value;
  } });
  const dbModule = { db: routeDb, sql: async (parts: TemplateStringsArray) => (await f.database.execute(sql.raw(parts.join("")))).rows };
  const dayShared = await isolatedModule<typeof import("../src/lib/day-session.js")>(new URL("../src/lib/day-session.ts", import.meta.url), {
    "./db.js": dbModule, "./schema.js": f.schema,
  }, Clock as typeof Date);
  const dayRows = await isolatedModule<typeof import("../src/lib/zeiterfassung-days.js")>(new URL("../src/lib/zeiterfassung-days.ts", import.meta.url), {
    "./db.js": dbModule, "./schema.js": f.schema, "./admin-zeiterfassung.js": shared, "./gm-mileage-service.js": mileage,
  }, Clock as typeof Date);
  const mileageRoute = await isolatedModule<typeof import("../src/routes/gm-mileage.js")>(new URL("../src/routes/gm-mileage.ts", import.meta.url), {
    "../lib/db.js": dbModule, "../lib/gm-mileage-service.js": mileage,
  }, Clock as typeof Date);
  const route = await isolatedModule<typeof import("../src/routes/day-session.js")>(new URL("../src/routes/day-session.ts", import.meta.url), {
    "../lib/db.js": dbModule, "../lib/schema.js": f.schema, "../lib/day-session.js": dayShared,
    "../lib/admin-zeiterfassung.js": shared, "../lib/logger.js": logger, "../middleware/auth.js": auth,
    "../lib/gm-mileage-service.js": mileage, "./gm-mileage.js": mileageRoute, "../lib/zeiterfassung-days.js": dayRows,
    "../lib/zeiterfassung-validation.js": { TimelineValidationError: class extends Error {} },
  }, Clock as typeof Date);
  const app = express(); app.use(express.json()); app.use("/day-session", route.daySessionRouter);
  app.use((error: Error, _req: express.Request, res: express.Response, _next: express.NextFunction) => {
    failures.push(error.message); res.status(500).json({ error: error.message });
  });
  const history = () => Promise.all([f.schema.gmDaySessions, f.schema.visitSessions, f.schema.visitAnswers, f.schema.visitAnswerPhotos]
    .map(table => f.database.select().from(table as never)));
  return { ...f, app, visitApp: f.app, dayShared, failures, history,
    raceNextStarts: (count: number) => {
      let release!: () => void;
      const ready = new Promise<void>(resolve => { release = resolve; });
      insertGate = { remaining: count, ready, release };
    },
    setNow: (value: string) => { now = new Date(value); },
    current: () => f.database.select().from(f.schema.gmDaySessions).where(and(eq(f.schema.gmDaySessions.gmUserId, f.ids.gm), eq(f.schema.gmDaySessions.isDeleted, false))),
  };
}
