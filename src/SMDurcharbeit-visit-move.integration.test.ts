import assert from "node:assert/strict";
import test from "node:test";
import { and, eq } from "drizzle-orm";
import { createSMDurcharbeitVisitMoveFixture } from "../tests/SMDurcharbeit-visit-move-fixture.js";

/**
 * Meeting 24.11.2026: an admin corrects a visit recorded at the wrong market. The wrong market opens again and the
 * visit with its answers, photo and time belongs to the market that was actually visited. Synthetic data only.
 */
test("an admin moves a visit from the wrong market to the market that was actually visited", { timeout: 120_000 }, async t => {
  const f = await createSMDurcharbeitVisitMoveFixture();
  const s = f.schema;
  try {
    await t.test("the preview names both markets and what moves, without changing anything", async () => {
      const wrong = await f.target("Gewerbepark"), right = await f.target("Hauptplatz");
      assert.equal(wrong.completed, true); assert.equal(right.completed, false);
      const preview = (await f.preview(wrong, right).expect(200)).body;
      assert.equal(preview.visit.smName, "Alex Sommer");
      assert.equal(preview.visit.answeredCount, 3);
      assert.equal(preview.visit.photoCount, 1);
      assert.equal(preview.source.market.name, "BILLA · Vorschau Gewerbepark");
      assert.equal(preview.source.staysCompleted, false);
      assert.equal(preview.destination.market.name, "BILLA · Vorschau Hauptplatz");
      assert.equal(preview.destination.plannedForOtherSm, false);
      assert.equal((await f.target("Gewerbepark")).revision, wrong.revision, "A preview writes nothing");
    });

    await t.test("only staff admins may move, with a reason and the current state", async () => {
      const wrong = await f.target("Gewerbepark"), right = await f.target("Hauptplatz");
      await f.move(wrong, right, "SM war tatsächlich am anderen Markt", "synthetic-sm").expect(403);
      await f.move(wrong, right, "x").expect(400);
      await f.move({ ...wrong, revision: wrong.revision + 7 }, right).expect(409);
      const done = await f.target("Kirchengasse");
      assert.equal((await f.move(wrong, done).expect(409)).body.code, "smdurcharbeit_move_destination_completed");
      const otherCampaign = await f.target("Spar Vorschau", f.otherCampaign.id);
      assert.equal((await f.move(wrong, otherCampaign).expect(400)).body.code, "smdurcharbeit_move_scope");
      assert.equal((await f.target("Gewerbepark")).completed, true, "Refused moves change nothing");
    });

    await t.test("the move reopens the wrong market and completes the right one with the same answers, photo and time", async () => {
      const wrong = await f.target("Gewerbepark"), right = await f.target("Hauptplatz");
      const before = (await f.targets()).summary;
      const moved = (await f.move(wrong, right).expect(200)).body.moved;
      assert.equal(moved.fromMarket, "BILLA · Vorschau Gewerbepark"); assert.equal(moved.toMarket, "BILLA · Vorschau Hauptplatz");
      assert.equal(moved.photoCount, 1); assert.equal(moved.timeMoved, true);

      const after = await f.targets();
      const reopened = after.targets.find(row => row.market.id === f.ids.Gewerbepark)!, completed = after.targets.find(row => row.market.id === f.ids.Hauptplatz)!;
      assert.equal(reopened.completed, false); assert.equal(reopened.latestSubmissionId, null); assert.equal(reopened.visitCount, 0);
      assert.equal(completed.completed, true); assert.equal(completed.latestSubmissionId, moved.toSubmissionId); assert.equal(completed.visitCount, 1);
      assert.equal(completed.smName, "Alex Sommer");
      assert.deepEqual([after.summary.completed, after.summary.required], [before.completed, before.required], "Completed count stays the same: one market less, one more");

      // Same answers on the right market; the photo points at the same stored object.
      const [copy] = await f.database.select().from(s.smQuestionnaireSubmissions).where(eq(s.smQuestionnaireSubmissions.id, moved.toSubmissionId));
      assert.equal(copy!.status, "submitted"); assert.equal(copy!.marketNameSnapshot, "BILLA · Vorschau Hauptplatz"); assert.equal(copy!.smMarketId, f.ids.Hauptplatz);
      assert.equal(copy!.visitStartedAt?.toISOString(), "2026-12-03T08:00:00.000Z");
      const answers = await f.database.select().from(s.smQuestionAnswers).where(and(eq(s.smQuestionAnswers.submissionId, moved.toSubmissionId), eq(s.smQuestionAnswers.isCurrent, true)));
      assert.equal(answers.length, 3);
      assert.ok(answers.some(answer => (answer.valueJson as { kind: string; value?: string }).value === "Regal neu sortiert"));
      const photoAnswer = answers.find(answer => (answer.valueJson as { kind: string }).kind === "photo")!;
      const [photo] = await f.database.select().from(s.smQuestionAnswerFiles).where(and(eq(s.smQuestionAnswerFiles.answerId, photoAnswer.id), eq(s.smQuestionAnswerFiles.isDeleted, false)));
      assert.equal(photo!.storagePath, f.wrongVisit.photoPath);
      assert.deepEqual((photoAnswer.valueJson as { fileIds: string[] }).fileIds, [photo!.id]);
      const signed = await f.photos.storage.from("sm-visit-photos").createSignedUrl(photo!.storagePath);
      assert.ok(signed.data.signedUrl, "The stored photo itself is untouched");

      // The wrong submission stays in the database, invalidated like an approved deletion request.
      const [original] = await f.database.select().from(s.smQuestionnaireSubmissions).where(eq(s.smQuestionnaireSubmissions.id, moved.fromSubmissionId));
      assert.equal(original!.status, "invalidated"); assert.equal(original!.isCurrent, false);
      assert.match(original!.invalidationReason ?? "", /Falscher Markt, übertragen auf BILLA · Vorschau Hauptplatz/);

      // Working time moves with the visit.
      const times = await f.database.select().from(s.smSMDurcharbeitTimeRevisions);
      assert.equal(times.find(row => row.visitId === moved.fromVisitId)!.isCurrent, false);
      const time = times.find(row => row.visitId === moved.toVisitId)!;
      assert.equal(time.isCurrent, true); assert.equal(time.actualMinutes, 25);

      // SM history shows the visit once, at the right market.
      const history = (await f.sm("get", "/sm/activity/completed").expect(200)).body.visits as Array<Record<string, any>>;
      const names = history.map(row => row.marketName ?? row.market?.name);
      assert.ok(names.includes("BILLA · Vorschau Hauptplatz"));
      assert.ok(!names.includes("BILLA · Vorschau Gewerbepark"));

      // Both markets carry an audit entry.
      const events = await f.database.select().from(s.smSMDurcharbeitEvents).where(eq(s.smSMDurcharbeitEvents.campaignId, f.campaign.id));
      assert.ok(events.some(row => row.action === "visit_moved_to_other_market" && row.targetId === wrong.id));
      assert.ok(events.some(row => row.action === "visit_moved_from_other_market" && row.targetId === right.id));
    });

    await t.test("the SM sees the wrong market open again and can still visit it", async () => {
      const list = await f.smTargets();
      const reopened = list.find(row => row.market.id === f.ids.Gewerbepark)!, moved = list.find(row => row.market.id === f.ids.Hauptplatz)!;
      assert.equal(reopened.completed, false); assert.equal(reopened.available, true);
      assert.equal(moved.completed, true);
      await f.complete("Gewerbepark", "2026-12-07", 9, "Diesmal wirklich hier");
      assert.equal((await f.target("Gewerbepark")).completed, true);
    });

    await t.test("a visit can move to a market planned for another SM; the visit stays with the SM who made it", async () => {
      const wrong = await f.target("Gewerbepark"), other = await f.target("Bahnhof");
      const preview = (await f.preview(wrong, other).expect(200)).body;
      assert.equal(preview.destination.plannedForOtherSm, true); assert.equal(preview.destination.plannedSmName, "Bea Winter");
      const moved = (await f.move(wrong, other).expect(200)).body.moved;
      const bahnhof = await f.target("Bahnhof");
      assert.equal(bahnhof.completed, true); assert.equal(bahnhof.smName, "Bea Winter", "The market's planning is unchanged");
      assert.equal(bahnhof.latestVisitSmUserId, f.employee);
      const seenBySecond = (await f.smTargets("synthetic-second-sm")).find(row => row.market.id === f.ids.Bahnhof)!;
      assert.equal(seenBySecond.completed, true);
      assert.equal(moved.smUserId, f.employee);
    });
  } finally { await f.pg.close(); }
});
