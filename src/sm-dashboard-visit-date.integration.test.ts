import assert from "node:assert/strict";
import test from "node:test";
import { eq } from "drizzle-orm";
import request from "supertest";
import { createSmDashboardFiltersFixture } from "../tests/sm-dashboard-filters-fixture.js";

test("SM dashboard counts a visit on the day it took place, not on the day it was sent", async t => {
  const f = await createSmDashboardFiltersFixture();
  const { smQuestionnaireSubmissions: submissions, smAssignments } = f.schema;
  const get = async (from: string, to: string, query: Record<string, string> = {}) =>
    (await request(f.app).get("/admin/sm-dashboard").auth("synthetic-sm-admin", { type: "bearer" }).query({ from, to, ...query }).expect(200)).body;
  const ids = (options: Array<{ value: string }>) => options.map(option => option.value).sort();
  const update = (marketId: string, values: Partial<typeof submissions.$inferInsert>) =>
    f.database.update(submissions).set(values).where(eq(submissions.smMarketId, marketId));
  try {
    const october = await get("2026-10-01", "2026-10-31");
    assert.equal(october.overview.activity.visits, 4);

    await t.test("October visits sent in December stay in October with every metric and filter choice", async () => {
      for (const marketId of [f.markets.northBilla, f.markets.southBilla, f.markets.sharedHistory])
        await update(marketId, { submittedAt: new Date("2026-12-07T10:00:00Z"), reportingAvailableAt: new Date("2026-12-07T10:00:00Z") });
      const after = await get("2026-10-01", "2026-10-31");
      for (const key of ["summary", "overview", "categories", "chains", "regions", "filterOptions", "SMDurcharbeitBreakdown"])
        assert.deepEqual(after[key], october[key], `${key} must not depend on the day of sending`);
      const december = await get("2026-12-01", "2026-12-31");
      assert.equal(december.summary.completedVisits, 0);
      assert.deepEqual(december.filterOptions.markets, []);
      assert.equal((await get("2026-10-05", "2026-10-05")).summary.completedVisits, 1);
    });

    await t.test("day bounds follow Vienna midnight, including the turn of the year", async () => {
      await update(f.markets.northBilla, { visitStartedAt: new Date("2026-12-31T22:30:00Z"), visitCompletedAt: new Date("2026-12-31T23:30:00Z"), submittedAt: new Date("2027-01-02T10:00:00Z") });
      const only = { marketId: f.markets.northBilla };
      assert.equal((await get("2026-12-31", "2026-12-31", only)).summary.completedVisits, 1);
      assert.equal((await get("2027-01-01", "2027-01-31", only)).summary.completedVisits, 0);
      await update(f.markets.northBilla, { visitStartedAt: new Date("2026-12-31T23:00:00Z") });
      assert.equal((await get("2026-12-31", "2026-12-31", only)).summary.completedVisits, 0);
      assert.equal((await get("2027-01-01", "2027-01-01", only)).summary.completedVisits, 1);
    });

    await t.test("a visit without a start time falls back to its planned day", async () => {
      await update(f.markets.southBilla, { visitStartedAt: null, visitCompletedAt: null });
      const only = { marketId: f.markets.southBilla };
      assert.equal((await get("2026-10-07", "2026-10-07", only)).summary.completedVisits, 1);
      await f.database.update(smAssignments).set({ replacementWorkDate: "2026-10-14" }).where(eq(smAssignments.originalSmMarketId, f.markets.southBilla));
      assert.equal((await get("2026-10-07", "2026-10-07", only)).summary.completedVisits, 0);
      assert.equal((await get("2026-10-14", "2026-10-14", only)).summary.completedVisits, 1);
      assert.equal((await get("2026-12-01", "2026-12-31", only)).summary.completedVisits, 0);
    });

    await t.test("Durcharbeit follows the same rule", async () => {
      await update(f.markets.dedicated, { submittedAt: new Date("2026-12-07T10:00:00Z") });
      const scope = { SMDurcharbeitCatalogScope: "SMDurcharbeit" };
      assert.equal((await get("2026-10-01", "2026-10-31", scope)).summary.completedVisits, 2);
      assert.equal((await get("2026-12-01", "2026-12-31", scope)).summary.completedVisits, 0);
      assert.ok(ids((await get("2026-10-01", "2026-10-31", scope)).filterOptions.markets).includes(f.markets.dedicated));
    });
  } finally { await f.pg.close(); }
});
