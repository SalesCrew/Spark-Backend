import assert from "node:assert/strict";
import test from "node:test";
import { createSMDurcharbeitRunningToursFixture } from "../tests/SMDurcharbeit-running-tours-fixture.js";

/**
 * Incident 07.12.2026: an SM saw "35 von 70 erledigt" because the ended tour's December targets were summed with the new tour.
 * Like GM campaigns, every tour exists for the SM only while it runs and is never mixed with another tour.
 * Synthetic data on a disposable database only.
 */
test("the SM sees each Durcharbeit tour on its own and only while it runs", { timeout: 90_000 }, async t => {
  const f = await createSMDurcharbeitRunningToursFixture();
  const tours = (targets: any[]) => {
    const result: Record<string, { required: number; completed: number }> = {};
    for (const target of targets.filter(row => row.eligibility === "required")) {
      const row = result[target.campaignName] ??= { required: 0, completed: 0 };
      row.required++; if (target.completed) row.completed++;
    }
    return result;
  };
  try {
    await t.test("before its start a published tour stays hidden; the running tour keeps its own carried completion", async () => {
      f.setNow("2026-12-03T08:00:00Z");
      const list = await f.sm();
      assert.deepEqual(tours(list.targets), { "SPAR DA Tour 2": { required: 4, completed: 4 } });
      assert.deepEqual(list.months, ["2026-11-01", "2026-12-01"]);
    });

    await t.test("on the first day of Tour 3 the ended Tour 2 is gone and nothing is summed (incident 35 von 70)", async () => {
      f.setNow("2026-12-07T08:00:00Z");
      const list = await f.sm();
      assert.deepEqual(tours(list.targets), { "SPAR DA Tour 3": { required: 4, completed: 0 } });
      assert.ok(list.targets.every((row: any) => row.campaignId === f.tour3.id && row.available));
      assert.deepEqual(list.months, ["2026-12-01"]);
      assert.deepEqual((await f.sm("2026-11-01")).targets, [], "An ended tour is not reachable through an older month either");
      // Admin keeps every campaign's own monthly evaluation unchanged.
      const tour2 = await f.adminSummary(f.tour2.id, "2026-12-01"), tour3 = await f.adminSummary(f.tour3.id, "2026-12-01");
      assert.deepEqual([tour2.completed, tour2.required], [4, 4]);
      assert.deepEqual([tour3.completed, tour3.required], [0, 4]);
      // The SM's own history still holds every Tour 2 visit.
      const history = (await f.api("sm", "get", "/sm/activity/completed").expect(200)).body.visits;
      assert.equal(history.filter((row: any) => row.SMDurcharbeitContext?.campaignId === f.tour2.id).length, 4);
    });

    await t.test("two tours running at once stay separate, and a visit only counts for its own tour", async () => {
      f.setNow("2026-12-14T08:00:00Z");
      const first = (await f.sm()).targets.find((row: any) => row.campaignId === f.tour3.id);
      await f.visit(first, "2026-12-14", 8);
      const list = await f.sm();
      assert.deepEqual(tours(list.targets), { "SPAR DA Tour 3": { required: 4, completed: 1 }, "REWE DA Tour 3": { required: 2, completed: 0 } });
      assert.ok(list.targets.every((row: any) => [f.tour3.id, f.reweTour.id].includes(row.campaignId)));
    });

    await t.test("each tour leaves the SM's list the day after its end date (Vienna time)", async () => {
      f.setNow("2026-12-23T22:30:00Z"); // 23:30 on 23.12. in Vienna: the end date still counts
      assert.deepEqual(Object.keys(tours((await f.sm()).targets)).sort(), ["REWE DA Tour 3", "SPAR DA Tour 3"]);
      f.setNow("2026-12-23T23:30:00Z"); // 00:30 on 24.12. in Vienna
      assert.deepEqual(tours((await f.sm()).targets), { "REWE DA Tour 3": { required: 2, completed: 0 } });
      f.setNow("2026-12-31T08:00:00Z");
      const none = await f.sm();
      assert.deepEqual(none.targets, []); assert.deepEqual(none.months, []);
    });
  } finally { await f.pg.close(); }
});
