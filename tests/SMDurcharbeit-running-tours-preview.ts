import express from "express";
import { createSMDurcharbeitRunningToursFixture } from "./SMDurcharbeit-running-tours-fixture.js";

// Browser preview for running Durcharbeit tours. Disposable PGlite database with synthetic data only.
// No dotenv, application entry point, production client or scheduled job is loaded.
const f = await createSMDurcharbeitRunningToursFixture();
f.setNow(process.env.SYNTHETIC_NOW ?? "2026-12-07T08:00:00Z");
const app = express(); app.use(express.json());
app.use((req, res, next) => {
  res.setHeader("Access-Control-Allow-Origin", "http://127.0.0.1:3037");
  res.setHeader("Access-Control-Allow-Headers", "Authorization, Content-Type, x-coke-spark-page-key");
  res.setHeader("Access-Control-Allow-Methods", "GET, POST, PUT, PATCH, DELETE, OPTIONS");
  if (req.method === "OPTIONS") { res.sendStatus(204); return; } next();
});
const identities = {
  "synthetic-sm-admin": { id: f.admin, role: "sm_admin", email: "sm-admin@preview.test", firstName: "Vorschau", lastName: "Admin", isActive: true },
  "synthetic-sm": { id: f.employee, role: "sm", email: "sm@preview.test", firstName: "Local", lastName: "SM", isActive: true },
} as Record<string, { id: string; role: string; email: string; firstName: string; lastName: string; isActive: boolean }>;
const session = (token: string) => ({ user: identities[token], session: { accessToken: token, refreshToken: token, expiresAt: Math.floor(Date.now() / 1000) + 86400 } });
app.post("/auth/refresh", (req, res) => { if (!identities[req.body.refreshToken]) { res.sendStatus(401); return; } res.json(session(req.body.refreshToken)); });
app.get("/auth/me", (req, res) => {
  const token = req.header("authorization")?.replace(/^Bearer /, "") ?? "";
  if (!identities[token]) { res.sendStatus(401); return; }
  res.json({ user: identities[token] });
});
app.get("/__synthetic/session", (req, res) => res.json(session(req.query.role === "sm_admin" ? "synthetic-sm-admin" : "synthetic-sm")));
app.get("/employee-agreement/current", (_req, res) => res.json({ accepted: true, agreement: { key: "synthetic", version: "synthetic", title: "Synthetische Vereinbarung", hash: "synthetic", effectiveDate: "2026-10-01", sections: [] }, acceptance: { acceptedAt: "2026-10-01T00:00:00Z" } }));
app.get("/__synthetic/status", (_req, res) => res.json({ kind: "sm-da-running-tours-disposable", now: f.getNow(), tour2: f.tour2.id, tour3: f.tour3.id, reweTour: f.reweTour.id }));
// Only the disposable clock moves.
app.post("/__synthetic/clock", (req, res) => {
  if (typeof req.body.now !== "string" || Number.isNaN(Date.parse(req.body.now))) { res.sendStatus(400); return; }
  f.setNow(req.body.now); res.json({ now: f.getNow() });
});
app.post("/telemetry/events", (_req, res) => res.sendStatus(204));
app.get("/sm/settings/text-scale", (_req, res) => res.json({ textScalePercent: 0, updatedAt: null }));
app.use(f.app);
const server = app.listen(4037, "127.0.0.1", () => console.log("Durcharbeit running tours preview · disposable synthetic data · 127.0.0.1:4037"));
for (const signal of ["SIGINT", "SIGTERM"] as const) process.once(signal, () => server.close(() => { void f.pg.close().then(() => process.exit(0)); }));
