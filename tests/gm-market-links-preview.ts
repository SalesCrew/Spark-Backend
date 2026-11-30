// Disposable, in-memory database. No configured DB/Auth/Storage/job entry point.
import express from "express";
import cors from "cors";
import { marketLinksFixture } from "./gm-market-links-fixture.js";
const f = await marketLinksFixture(),
  app = express();
app.use(cors({ origin: "http://127.0.0.1:3037" }));
app.use(express.json());
const user = {
  id: f.ids.admin,
  role: "admin",
  email: "preview@example.invalid",
  firstName: "Lokale",
  lastName: "Vorschau",
};
app.get("/auth/me", (_req, res) => res.json({ user }));
app.get("/health", (_req, res) =>
  res.json({ isolated: true, synthetic: true, database: "disposable-pglite" }),
);
app.get("/red-month/current", (_req, res) =>
  res.json({
    current: {
      id: "preview-red",
      start: "2026-11-30",
      end: "2027-01-01",
      label: "RED 12",
      redYear: 2026,
      periodIndex: 12,
    },
    config: {
      anchorStart: "2026-01-05",
      cycleWeeks: [4, 4, 5],
      timezone: "Europe/Vienna",
    },
  }),
);
app.get("/admin/kurti/layout", (_req, res) => res.json({ layout: null }));
app.put("/admin/kurti/layout", (req, res) => res.json({ layout: req.body }));
app.patch("/admin/kurti/layout", (req, res) => res.json({ layout: req.body }));
app.post("/telemetry/events", (_req, res) => res.sendStatus(204));
app.use(f.app);
app.get(/.*/, (req, res) => {
  if (req.path.includes("red-month")) {
    res.json({ current: null, config: null, periods: [], years: [] });
    return;
  }
  if (req.path.includes("agreement")) {
    res.json({ accepted: true, required: false });
    return;
  }
  res.json({
    modules: [],
    fragebogen: [],
    requests: [],
    chains: [],
    employees: [],
    campaigns: [],
    users: [],
    permissions: {},
    unreadCount: 0,
  });
});
const server = app.listen(4037, "127.0.0.1", () =>
  process.stdout.write(
    "Isolated actual market routes + disposable migration ready: 4037\n",
  ),
);
const stop = () =>
  server.close(async () => {
    await f.pg.close();
    process.exit(0);
  });
process.on("SIGINT", stop);
process.on("SIGTERM", stop);
