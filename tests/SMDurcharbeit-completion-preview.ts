import express from "express";
import cors from "cors";
import { createSMDurcharbeitCompletionFixture } from "./SMDurcharbeit-completion-fixture.js";

// Dedicated loopback preview. Never load the application entry point or environment files.
const f = await createSMDurcharbeitCompletionFixture(), app = express();
app.use(cors({ origin: "http://127.0.0.1:3037" })); app.use(express.json());
app.use("/synthetic-photo-storage", f.storage.router);
app.get("/__synthetic/session", (req, res) => {
  const admin = req.query.role === "sm_admin", token = admin ? "synthetic-sm-admin" : "synthetic-sm";
  res.json({ user: { id: admin ? f.admin : f.employee, role: admin ? "sm_admin" : "sm", email: admin ? "sm-admin@preview.test" : "sm@preview.test", firstName: "Local", lastName: admin ? "Admin" : "SM" },
    session: { accessToken: token, refreshToken: token, expiresAt: Math.floor(Date.now() / 1000) + 86400 } });
});
app.get("/employee-agreement/current", (_req, res) => res.json({ accepted: true }));
app.get("/sm/settings/text-scale", (_req, res) => res.json({ textScalePercent: 0, updatedAt: null }));
app.post("/telemetry/events", (_req, res) => res.sendStatus(204));
app.get("/__synthetic/info", async (_req, res) => res.json({ kind: "campaign-completion-synthetic-only", campaignId: f.campaign.id,
  first: f.first, target: await f.target(0), otherCampaignId: f.otherCampaign.id }));
app.use(f.app);
const server = app.listen(4037, "127.0.0.1", () => console.log("Synthetic SM campaign completion preview ready · 4037"));
for (const signal of ["SIGINT", "SIGTERM"] as const) process.once(signal, () => server.close(() => { void f.pg.close().then(() => process.exit(0)); }));
