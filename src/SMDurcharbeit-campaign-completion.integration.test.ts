import assert from "node:assert/strict";
import test from "node:test";
import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { createSMDurcharbeitCompletionFixture } from "../tests/SMDurcharbeit-completion-fixture.js";

test("campaign completion survives rollover without moving monthly answers, ownership or physical evidence", { timeout: 45_000 }, async t => {
  const f = await createSMDurcharbeitCompletionFixture();
  const graph = async () => Object.fromEntries(await Promise.all([
    "sm_smdurcharbeit_campaigns", "sm_smdurcharbeit_campaign_periods", "sm_smdurcharbeit_campaign_markets", "sm_smdurcharbeit_month_targets",
    "sm_smdurcharbeit_assignment_revisions", "sm_smdurcharbeit_visits", "sm_smdurcharbeit_visit_time_revisions", "sm_smdurcharbeit_events",
    "sm_questionnaire_submissions", "sm_questionnaire_submission_questions", "sm_questionnaire_submission_sections", "sm_question_answers",
    "sm_question_answer_options", "sm_question_answer_matrix_cells", "sm_question_answer_files", "sm_question_answer_events",
    "sm_smdurcharbeit_answer_provenance", "sm_smdurcharbeit_answer_file_links",
  ].map(async table => [table, (await f.pg.query(`select row_to_json(t) as row from ${table} t`)).rows.map(row => JSON.stringify(row)).sort()])));
  const before = await graph();
  const report = async (month: string) => (await f.api("admin", "get", `${f.root}/${f.campaign.id}/results?month=${month}&includeVisitAnswers=true`).expect(200)).body;
  try {
    await t.test("reproduces November completion against an empty December target; repeated reads repair coverage without writes", async () => {
      const december = await f.target(0), november = await f.target(0, "2026-11-01");
      assert.equal(november.latestSubmissionId, f.first.submissionId);
      assert.equal(december.latestSubmissionId, null); assert.equal(december.visitCount, 0); assert.equal(december.completedThisMonth, false);
      assert.equal(december.completed, true); assert.equal(december.completedAt, null, "The monthly timestamp is never borrowed from November");
      assert.deepEqual(december.campaignCompletion, { targetId: november.id, visitId: f.first.visitId, submissionId: f.first.submissionId,
        smUserId: f.employee, month: "2026-11-01", submittedAt: november.campaignCompletion.submittedAt });
      const list = (await f.api("sm", "get", `${f.employeeRoot}/targets`).expect(200)).body;
      assert.equal(list.targets.filter((row: any) => row.completed).length, 1);
      for (let i = 0; i < 3; i++) assert.deepEqual(await f.targets(), await f.targets());
      assert.deepEqual(await graph(), before);
    });
    await t.test("stable IDs exclude another tour, same-name markets, drafts and withdrawn/deleted records", async () => {
      assert.equal((await f.target(0, "2026-12-01", f.otherCampaign.id)).completed, false);
      for (const index of [1, 2, 3, 4, 5]) {
        const row = await f.target(index); assert.equal(row.completed, false); assert.equal(row.campaignCompletion, null);
      }
      assert.equal((await f.target(2, "2026-11-01")).draftVisitId, f.draft.visitId);
      assert.equal((await f.api("sm", "get", `${f.employeeRoot}/visits/${f.draft.visitId}`).expect(200)).body.SMDurcharbeitContext.month, "2026-11-01");
      assert.deepEqual(await graph(), before);
    });
    await t.test("admin and employee coverage agree while monthly reports never duplicate original answers, photos or times", async () => {
      const november = await report("2026-11-01"), december = await report("2026-12-01");
      assert.equal(november.summary.completed, 1); assert.equal(november.summary.physicalVisits, 2);
      assert.equal(november.summary.actualMinutes, 30); assert.equal(november.summary.availablePhotoUploads, 1);
      assert.equal(december.summary.completed, 1); assert.equal(december.summary.latestSubmissions, 0);
      assert.equal(december.summary.physicalVisits, 0); assert.equal(december.summary.actualMinutes, 0);
      assert.equal(december.summary.availablePhotoUploads, 0); assert.deepEqual(december.answers, []); assert.deepEqual(december.visitAnswers, []);
      assert.equal((await f.targets()).summary.completed, 1);
      assert.deepEqual(await graph(), before);
    });
    await t.test("a new monthly owner inherits campaign status without acquiring access to another author's receipt", async () => {
      const row = await f.target(0);
      await f.api("admin", "patch", `${f.root}/targets/${row.id}/owner`).send({ expectedRevision: row.revision,
        SMDurcharbeitSmUserId: f.secondSm, reason: "Synthetic December substitute" }).expect(200);
      const owned = (await f.api("second", "get", `${f.employeeRoot}/targets`).expect(200)).body.targets;
      assert.equal(owned.length, 1); assert.equal(owned[0].completed, true);
      assert.equal(owned[0].campaignCompletion.smUserId, f.employee);
      await f.api("second", "get", `${f.employeeRoot}/visits/${f.first.visitId}`).expect(403);
      await f.api("sm", "get", `${f.employeeRoot}/visits/${f.first.visitId}`).expect(200);
      const after = await graph();
      for (const table of Object.keys(before).filter(table => !["sm_smdurcharbeit_assignment_revisions", "sm_smdurcharbeit_month_targets", "sm_smdurcharbeit_events"].includes(table))) assert.deepEqual(after[table], before[table]);
    });
    await t.test("an optional December visit starts empty, retains campaign completion while in draft and retries idempotently", async () => {
      const row = await f.target(0), token = randomUUID();
      const input = { expectedRevision: row.revision, followUp: row.completedThisMonth, mode: "manual", clientSubmissionToken: token };
      // Real PostgreSQL runs the two requests concurrently; PGlite's transaction queue is covered sequentially.
      const start = () => f.api("second", "post", `${f.employeeRoot}/targets/${row.id}/start`).send(input);
      const results = f.nativePostgres ? await Promise.all([start(), start()]) : [await start(), await start()];
      assert.deepEqual(results.map(r => r.status).sort(), [200, 201]); assert.equal(results[0]!.body.visitId, results[1]!.body.visitId);
      const visitId = results[0]!.body.visitId;
      const draft = (await f.api("second", "get", `${f.employeeRoot}/visits/${visitId}`).expect(200)).body;
      assert.ok(Object.values(draft.answers).every(value => value === null));
      assert.equal(draft.SMDurcharbeitContext.basisSubmissionId, null);
      assert.equal((await f.target(0)).completed, true); assert.equal((await f.target(0)).draftVisitId, visitId);
      await f.submit(visitId, "2026-12-01", 8, "second");
      const done = await f.target(0); assert.equal(done.completedThisMonth, true); assert.equal(done.campaignCompletion.submissionId, f.first.submissionId);
      const current = await report("2026-12-01"); assert.equal(current.summary.physicalVisits, 1); assert.equal(current.summary.actualMinutes, 15);
      assert.equal(current.summary.completed, 1); assert.equal(current.summary.availablePhotoUploads, 0);
      assert.equal((await report("2026-11-01")).summary.physicalVisits, 2);
      const follow = await f.start(0, "2026-12-01", "second");
      const followPayload = (await f.api("second", "get", `${f.employeeRoot}/visits/${follow.visitId}`).expect(200)).body;
      assert.equal(followPayload.SMDurcharbeitContext.basisSubmissionId, results[0]!.body.submissionId);
      assert.ok(Object.values(followPayload.answers).some(value => value !== null), "Same-month answer reuse remains intact");
      await f.api("second", "delete", `${f.employeeRoot}/visits/${follow.visitId}`).send({ confirmation: "SOFT_DELETE_SM_VISIT" }).expect(200);
      await f.invalidate(results[0]!.body.submissionId, "second");
      assert.equal((await f.target(0)).completed, true, "Falls back to the original valid November proof");
      assert.equal((await f.target(0)).completedThisMonth, false);
    });
    await t.test("December-only completion never backdates November; another tour never borrows its stamp", async () => {
      const start = await f.start(1); await f.submit(start.visitId, "2026-12-01", 10);
      assert.equal((await f.target(1)).completed, true);
      assert.equal((await f.target(1, "2026-11-01")).completed, false);
      assert.equal((await f.target(1, "2026-12-01", f.otherCampaign.id)).completed, false);
    });
    await t.test("withdrawal of the last valid proof reopens the campaign market without destroying original evidence", async () => {
      await f.invalidate(f.first.submissionId);
      assert.equal((await f.target(0)).completed, false); assert.equal((await f.target(0)).campaignCompletion, null);
      const [file] = await f.database.select().from(f.schema.smQuestionAnswerFiles).where(eq(f.schema.smQuestionAnswerFiles.id, f.fileId));
      assert.ok(file); assert.ok((await f.storage.storage.from("sm-visit-photos").createSignedUrl(file.storagePath)).data.signedUrl);
      const [visit] = await f.database.select().from(f.schema.smSMDurcharbeitVisits).where(eq(f.schema.smSMDurcharbeitVisits.id, f.first.visitId));
      assert.ok(visit); assert.equal(visit.smUserId, f.employee);
      assert.equal((await f.database.select().from(f.schema.smSMDurcharbeitTimeRevisions).where(eq(f.schema.smSMDurcharbeitTimeRevisions.visitId, f.first.visitId))).length, 1);
    });
  } finally { await f.pg.close(); }
});
