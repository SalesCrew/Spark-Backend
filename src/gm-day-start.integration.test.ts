import assert from "node:assert/strict";
import test from "node:test";
import request from "supertest";
import { eq } from "drizzle-orm";
import { createDayStartFixture } from "../tests/gm-day-start-fixture.js";

test("GM day start: concurrent real HTTP requests reuse one day and preserve history", { timeout: 15000 }, async t => {
  const f = await createDayStartFixture();
  const start = (body = {}) => request(f.app).post("/day-session/start").auth("synthetic-gm", { type: "bearer" }).send(body);
  const day = f.schema.gmDaySessions;
  try {
    await t.test("unauthenticated, wrong-role and invalid requests never create a day", async () => {
      const before = await f.history();
      await request(f.app).post("/day-session/start").send({}).expect(401);
      await request(f.app).post("/day-session/start").auth("synthetic-sm", { type: "bearer" }).send({}).expect(403);
      await start({ startedAt: "invalid" }).expect(400);
      assert.deepEqual(await f.history(), before);
    });
    await t.test("simultaneous starts all succeed with one ID and the original client timestamp", async () => {
      const historical = (await f.database.insert(day).values({ gmUserId: f.ids.gm, workDate: "2026-10-20", status: "submitted",
        dayStartedAt: new Date("2026-10-20T06:00:00Z"), dayEndedAt: new Date("2026-10-20T14:00:00Z"), startKm: 100, endKm: 150,
        isStartKmCompleted: true, isEndKmCompleted: true, comment: "Historical day", submittedAt: new Date("2026-10-20T14:00:00Z") }).returning())[0]!;
      const before = await f.history();
      f.raceNextStarts(12);
      const responses = await Promise.all(Array.from({ length: 12 }, () => start({ timezone: "Europe/Vienna", startedAt: "2026-11-23T07:58:00Z" })));
      assert.deepEqual(responses.map(r => r.status), Array(12).fill(200));
      assert.equal(new Set(responses.map(r => r.body.session.id)).size, 1);
      assert.ok(responses.every(r => r.body.session.dayStartedAt === "2026-11-23T07:58:00.000Z"));
      assert.equal((await f.current()).length, 2);
      const after = await f.history();
      assert.deepEqual(after[0]!.find(row => (row as { id: string }).id === historical.id), before[0]![0]);
      assert.deepEqual(after.slice(1), before.slice(1)); assert.deepEqual(f.failures, []);
    });
    await t.test("retry after lost response reuses the complete existing record without rewriting it", async () => {
      const current = (await f.current()).find(r => r.workDate === "2026-11-23")!;
      await f.database.update(day).set({ startKm: 24500, isStartKmCompleted: true, comment: "Keep this", updatedAt: new Date("2026-11-23T08:00:00Z") }).where(eq(day.id, current.id));
      const before = await f.history();
      const result = await start({ startedAt: "2026-11-23T07:59:00Z" }).expect(200);
      assert.equal(result.body.session.id, current.id); assert.equal(result.body.session.startKm, 24500);
      assert.equal(result.body.session.dayStartedAt, "2026-11-23T07:58:00.000Z");
      assert.deepEqual(await f.history(), before);
    });
    await t.test("a pending previous day wins across midnight; no new day overwrites it", async () => {
      f.setNow("2026-11-24T08:00:00Z");
      const before = await f.history();
      const responses = await Promise.all([start(), start()]);
      assert.ok(responses.every(r => r.status === 200 && r.body.session.workDate === "2026-11-23"));
      assert.deepEqual(await f.history(), before);
    });
    await t.test("an ended day is reused without restarting its timer or changing its recorded end", async () => {
      f.setNow("2026-11-23T08:00:00Z");
      const current = (await f.current()).find(r => r.workDate === "2026-11-23")!;
      await f.database.update(day).set({ status: "ended", dayEndedAt: new Date("2026-11-23T08:00:00Z"), endKm: 24510 }).where(eq(day.id, current.id));
      const before = await f.history();
      const result = await start().expect(200);
      assert.equal(result.body.session.status, "ended"); assert.equal(result.body.session.id, current.id);
      assert.equal(result.body.session.dayEndedAt, "2026-11-23T08:00:00.000Z"); assert.deepEqual(await f.history(), before);
    });
    await t.test("submitted days stay closed and rejected calls do not change any data", async () => {
      f.setNow("2026-11-23T08:00:00Z");
      const current = (await f.current()).find(r => r.workDate === "2026-11-23")!;
      await f.database.update(day).set({ status: "submitted", dayEndedAt: new Date("2026-11-23T08:00:00Z"), endKm: 24510,
        isEndKmCompleted: true, submittedAt: new Date("2026-11-23T08:00:00Z") }).where(eq(day.id, current.id));
      const before = await f.history();
      const responses = await Promise.all([start(), start()]);
      assert.ok(responses.every(r => r.status === 409 && r.body.code === "day_already_submitted"));
      await request(f.app).post("/day-session/start").send({}).expect(401);
      await request(f.app).post("/day-session/start").auth("synthetic-sm", { type: "bearer" }).send({}).expect(403);
      await start({ startedAt: "bad date" }).expect(400);
      assert.deepEqual(await f.history(), before);
    });
    await t.test("simultaneous next-day starts still converge with distinct client timestamps", async () => {
      f.setNow("2026-11-24T08:00:00Z");
      f.raceNextStarts(8);
      const responses = await Promise.all(Array.from({ length: 8 }, (_, index) => start({ startedAt: `2026-11-24T07:59:0${index}Z` })));
      assert.deepEqual(responses.map(r => r.status), Array(8).fill(200));
      assert.equal(new Set(responses.map(r => r.body.session.id)).size, 1);
      const before = await f.history(); await start().expect(200); assert.deepEqual(await f.history(), before);
    });
  } finally { await f.pg.close(); }
});

test("GM day start: concurrent starts across Vienna midnight still create only one open day", { timeout: 15000 }, async () => {
  const f = await createDayStartFixture();
  try {
    f.setNow("2026-11-23T23:01:00Z"); f.raceNextStarts(2);
    const starts = ["2026-11-23T22:59:00Z", "2026-11-23T23:00:00Z"];
    const responses = await Promise.all(starts.map(startedAt => request(f.app).post("/day-session/start").auth("synthetic-gm", { type: "bearer" }).send({ startedAt, timezone: "Europe/Vienna" })));
    assert.deepEqual(responses.map(r => r.status), [200, 200]);
    assert.equal(responses[0]!.body.session.id, responses[1]!.body.session.id);
    assert.equal((await f.current()).length, 1); assert.deepEqual(f.failures, []);
  } finally { await f.pg.close(); }
});
