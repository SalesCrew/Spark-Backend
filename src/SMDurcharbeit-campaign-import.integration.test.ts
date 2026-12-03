import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import test from "node:test";
import { eq, inArray } from "drizzle-orm";
import request from "supertest";
import { createSMDurcharbeitFixture } from "../tests/SMDurcharbeit-fixture.js";

/**
 * A campaign created from an imported tour list keeps its own SM per market. The running registry campaign,
 * the registry itself and every recorded visit stay exactly as they were. Synthetic data only.
 */
test("imported tour campaigns keep campaign-scoped SMs while the running registry campaign stays untouched", { timeout: 60_000 }, async t => {
  let now = "2026-12-03T12:00:00Z";
  class Clock extends Date { constructor(value?: string | number | Date) { super(value === undefined ? now : value instanceof Date ? value.getTime() : value); } static now() { return Date.parse(now); } }
  const second = randomUUID(), third = randomUUID();
  const f = await createSMDurcharbeitFixture({ clock: Clock as typeof Date, additionalSmUsers: [{ id: second, token: "synthetic-second-sm" }, { id: third, token: "synthetic-third-sm" }] });
  const admin = (method: "get" | "post" | "patch", path: string) => request(f.app)[method](path).auth("synthetic-sm-admin", { type: "bearer" });
  const sm = (method: "get" | "post" | "put", path: string, token = "synthetic-sm") => request(f.app)[method](path).auth(token, { type: "bearer" });
  const root = "/admin/sm-smdurcharbeit-campaigns", employeeRoot = "/sm/smdurcharbeit";
  const rows = async (table: string) => (await f.pg.query(`select row_to_json(t) as row from ${table} t`)).rows.map(row => JSON.stringify(row)).sort();
  const historyTables = ["sm_smdurcharbeit_visits", "sm_questionnaire_submissions", "sm_questionnaire_submission_questions", "sm_question_answers", "sm_smdurcharbeit_visit_time_revisions"];
  const registryTables = ["sm_markets", "sm_smdurcharbeit_markets"];
  const snapshot = async (tables: string[]) => Object.fromEntries(await Promise.all(tables.map(async table => [table, await rows(table)])));
  try {
    await f.pg.query("update users set first_name=$2,last_name=$3 where id=$1", [second, "Doris", "Tourplan"]);
    await f.pg.query("update users set first_name=$2,last_name=$3 where id=$1", [third, "Andreas", "Ersatz"]);
    const markets = Array.from({ length: 5 }, (_, i) => ({ id: randomUUID(), name: `BILLA Synthetic ${i}`, chain: "Billa", address: `Synthetikgasse ${i + 1}`, postalCode: `10${i}0`, city: "Wien", region: "Ost" }));
    await f.database.insert(f.schema.smMarkets).values(markets);
    await f.database.insert(f.schema.smSMDurcharbeitMarkets).values(markets.map(row => ({ smMarketId: row.id, SMDurcharbeitSmUserId: f.employee, SMDurcharbeitVerplanung: "Local SM" })));
    const module = (await admin("post", "/admin/sm-questionnaires/modules?scope=SMDurcharbeit").send({ id: `new-${randomUUID()}`, name: "Synthetic tour import", description: "", questions: [{ id: `new-${randomUUID()}`, type: "yesno", text: "Synthetic completion", required: true, options: ["Ja", "Nein"], config: {}, rules: [] }] }).expect(201)).body.module;
    const form = (await admin("post", "/admin/sm-questionnaires/questionnaires?scope=SMDurcharbeit").send({ id: `new-${randomUUID()}`, name: "Synthetic tour import", description: "", status: "active", moduleIds: [module.id] }).expect(201)).body.questionnaire;
    const [version] = await f.database.select().from(f.schema.smQuestionnaireVersions).where(eq(f.schema.smQuestionnaireVersions.questionnaireTemplateId, form.id));
    const revision = async (campaignId: string) => (await admin("get", root).expect(200)).body.campaigns.find((row: any) => row.id === campaignId).revision as number;
    const targets = async (campaignId: string, month: string) => (await admin("get", `${root}/${campaignId}/targets?month=${month}`).expect(200)).body.targets as any[];
    const owners = async (campaignId: string, month: string) => Object.fromEntries((await targets(campaignId, month)).map(row => [row.market.id, row.smUserId]));
    const complete = async (row: any, day: string, token: string) => {
      const started = (await sm("post", `${employeeRoot}/targets/${row.id}/start`, token).send({ expectedRevision: row.revision, followUp: false, mode: "manual", clientSubmissionToken: randomUUID() }).expect(201)).body;
      const path = `${employeeRoot}/visits/${started.visitId}`, question = (await sm("get", path, token).expect(200)).body.sections[0].questions[0];
      await sm("put", `${path}/answers/${question.id}`, token).send({ answer: { kind: "choice", optionCode: question.options[0].code }, expectedAnswerVersion: 0, clientMutationToken: randomUUID() }).expect(200);
      await sm("post", `${path}/submit`, token).send({ visitStartedAt: `${day}T08:00:00Z`, visitCompletedAt: `${day}T08:20:00Z`, clientMutationToken: randomUUID() }).expect(200);
      return started;
    };

    // The currently running campaign: created the old way from the registry, already visited in December.
    const legacy = (await admin("post", root).send({ name: "Synthetic running Durcharbeit", startDate: "2026-11-01", endDate: "2027-01-31", questionnaireVersionId: version!.id, rosterDraft: markets.slice(0, 4).map(row => ({ smMarketId: row.id })) }).expect(201)).body.campaign;
    assert.equal(legacy.rosterSource, "registry");
    await admin("post", `${root}/${legacy.id}/publish`).send({ expectedRevision: 1, previewToken: (await admin("get", `${root}/${legacy.id}/preview`).expect(200)).body.previewToken }).expect(200);
    const legacyVisit = await complete((await targets(legacy.id, "2026-12-01")).find(row => row.market.id === markets[0]!.id), "2026-12-02", "synthetic-sm");
    const legacyMemberships = await f.database.select().from(f.schema.smSMDurcharbeitCampaignMarkets).where(eq(f.schema.smSMDurcharbeitCampaignMarkets.campaignId, legacy.id));
    assert.ok(legacyMemberships.every(row => row.defaultSmUserId === null && row.defaultSourcePerson === null), "Registry campaigns never get campaign-scoped defaults");
    const legacyNovember = await targets(legacy.id, "2026-11-01"), legacyDecember = await targets(legacy.id, "2026-12-01");
    const historyBefore = await snapshot(historyTables), registryBefore = await snapshot(registryTables);

    const tour = [
      { smMarketId: markets[0]!.id, smUserId: second, sourcePerson: "Tourplan Doris" },
      { smMarketId: markets[1]!.id, smUserId: second, sourcePerson: "Tourplan Doris" },
      { smMarketId: markets[2]!.id, smUserId: third, sourcePerson: "Ersatz Andreas" },
      { smMarketId: markets[3]!.id, smUserId: f.employee, sourcePerson: "Local SM" },
    ];
    const draft = { name: "Synthetic Tourimport Q1", startDate: "2027-01-01", endDate: "2027-03-31", questionnaireVersionId: version!.id, rosterSource: "import", rosterDraft: tour };
    let imported: any;

    await t.test("import drafts validate every row atomically before anything is written", async () => {
      const before = await snapshot(["sm_smdurcharbeit_campaigns", "sm_smdurcharbeit_events", ...registryTables]);
      const missing = await admin("post", root).send({ ...draft, rosterDraft: [...tour.slice(0, 3), { smMarketId: markets[3]!.id, smUserId: null }] }).expect(400);
      assert.equal(missing.body.code, "smdurcharbeit_roster_unassigned");
      const outside = await admin("post", root).send({ ...draft, rosterDraft: [...tour, { smMarketId: f.market, smUserId: second }] }).expect(400);
      assert.equal(outside.body.code, "smdurcharbeit_roster_market_unavailable", "Only Durcharbeit registry markets can be linked");
      await f.database.update(f.schema.users).set({ isActive: false }).where(eq(f.schema.users.id, third));
      assert.equal((await admin("post", root).send(draft).expect(400)).body.code, "smdurcharbeit_roster_unassigned");
      await f.database.update(f.schema.users).set({ isActive: true }).where(eq(f.schema.users.id, third));
      await admin("post", root).send({ ...draft, rosterSource: "spreadsheet" }).expect(400);
      assert.deepEqual(await snapshot(["sm_smdurcharbeit_campaigns", "sm_smdurcharbeit_events", ...registryTables]), before);
    });

    await t.test("an import draft keeps the reviewed SMs and source names without touching the registry", async () => {
      imported = (await admin("post", root).send(draft).expect(201)).body.campaign;
      assert.equal(imported.rosterSource, "import");
      assert.deepEqual(imported.rosterDraft, tour);
      const fixed = await admin("patch", `${root}/${imported.id}`).send({ expectedRevision: 1, name: draft.name, startDate: draft.startDate, endDate: draft.endDate, questionnaireVersionId: version!.id, rosterSource: "registry", rosterDraft: tour.map(row => ({ smMarketId: row.smMarketId })) }).expect(409);
      assert.equal(fixed.body.code, "smdurcharbeit_roster_source_fixed");
      const edited = (await admin("patch", `${root}/${imported.id}`).send({ expectedRevision: 1, name: draft.name, startDate: draft.startDate, endDate: draft.endDate, questionnaireVersionId: version!.id, rosterDraft: tour }).expect(200)).body.campaign;
      assert.equal(edited.rosterSource, "import"); assert.deepEqual(edited.rosterDraft, tour);
      assert.deepEqual(await snapshot(registryTables), registryBefore);
    });

    await t.test("publishing shows the imported roster, requires overlap confirmation and stores campaign defaults", async () => {
      const preview = (await admin("get", `${root}/${imported.id}/preview`).expect(200)).body;
      assert.equal(preview.rosterSource, "import"); assert.deepEqual(preview.unresolved, []);
      assert.deepEqual(Object.fromEntries(preview.roster.map((row: any) => [row.smMarketId, row.smUserId])), Object.fromEntries(tour.map(row => [row.smMarketId, row.smUserId])));
      assert.ok(preview.overlapping.some((row: any) => row.id === legacy.id), "January overlaps the running campaign");
      const expectedRevision = await revision(imported.id);
      assert.equal((await admin("post", `${root}/${imported.id}/publish`).send({ expectedRevision, previewToken: preview.previewToken }).expect(409)).body.code, "smdurcharbeit_roster_overlap");
      await admin("post", `${root}/${imported.id}/publish`).send({ expectedRevision, previewToken: preview.previewToken, confirmOverlap: true }).expect(200);
      const memberships = await f.database.select().from(f.schema.smSMDurcharbeitCampaignMarkets).where(eq(f.schema.smSMDurcharbeitCampaignMarkets.campaignId, imported.id));
      assert.deepEqual(Object.fromEntries(memberships.map(row => [row.smMarketId, [row.defaultSmUserId, row.defaultSourcePerson]])), Object.fromEntries(tour.map(row => [row.smMarketId, [row.smUserId, row.sourcePerson]])));
      for (const month of ["2027-01-01", "2027-02-01", "2027-03-01"]) assert.deepEqual(await owners(imported.id, month), Object.fromEntries(tour.map(row => [row.smMarketId, row.smUserId])));
      assert.deepEqual(await owners(legacy.id, "2027-01-01"), Object.fromEntries(markets.slice(0, 4).map(row => [row.id, f.employee])), "The running campaign still follows the registry");
      assert.deepEqual(await snapshot(registryTables), registryBefore);
      assert.deepEqual(await targets(legacy.id, "2026-11-01"), legacyNovember); assert.deepEqual(await targets(legacy.id, "2026-12-01"), legacyDecember);
      assert.deepEqual(await snapshot(historyTables), historyBefore);
      const [event] = await f.database.select().from(f.schema.smSMDurcharbeitEvents).where(eq(f.schema.smSMDurcharbeitEvents.campaignId, imported.id)).orderBy(f.schema.smSMDurcharbeitEvents.createdAt);
      assert.equal(event!.reason, "Kampagnenentwurf aus Tourimport erstellt");
    });

    await t.test("registry changes move only the running campaign; imported defaults stay put", async () => {
      await f.database.update(f.schema.smSMDurcharbeitMarkets).set({ SMDurcharbeitSmUserId: third }).where(inArray(f.schema.smSMDurcharbeitMarkets.smMarketId, [markets[0]!.id, markets[3]!.id]));
      const legacyJanuary = await owners(legacy.id, "2027-01-01");
      assert.equal(legacyJanuary[markets[0]!.id], third); assert.equal(legacyJanuary[markets[3]!.id], third);
      assert.deepEqual(await owners(imported.id, "2027-01-01"), Object.fromEntries(tour.map(row => [row.smMarketId, row.smUserId])));
      assert.deepEqual(await targets(legacy.id, "2026-12-01").then(list => list.find(row => row.market.id === markets[0]!.id).completed), true);
      assert.deepEqual(await snapshot(historyTables), historyBefore);
    });

    await t.test("a monthly substitute reverts to the imported default, not to the registry", async () => {
      const row = (await targets(imported.id, "2027-01-01")).find(target => target.market.id === markets[0]!.id);
      await admin("patch", `${root}/targets/${row.id}/owner`).send({ expectedRevision: row.revision, SMDurcharbeitSmUserId: f.employee, reason: "Synthetic January substitute" }).expect(200);
      assert.equal((await owners(imported.id, "2027-01-01"))[markets[0]!.id], f.employee);
      assert.equal((await owners(imported.id, "2027-02-01"))[markets[0]!.id], second);
      const changed = (await targets(imported.id, "2027-01-01")).find(target => target.market.id === markets[0]!.id);
      await admin("patch", `${root}/targets/${changed.id}/owner`).send({ expectedRevision: changed.revision, SMDurcharbeitSmUserId: null, reason: "Synthetic back to tour plan" }).expect(200);
      const restored = (await targets(imported.id, "2027-01-01")).find(target => target.market.id === markets[0]!.id);
      assert.equal(restored.smUserId, second); assert.equal(restored.SMDurcharbeitSmOverride, false);
    });

    await t.test("adding a registry market to the imported campaign uses the chosen SM without writing the registry", async () => {
      const input = { expectedRevision: await revision(imported.id), month: "2027-01-01", scope: "future", reason: "Synthetic tour addition", roster: [...tour.map(row => ({ smMarketId: row.smMarketId })), { smMarketId: markets[4]!.id, smUserId: third }] };
      const reviewed = (await admin("post", `${root}/${imported.id}/markets/preview`).send(input).expect(200)).body;
      await admin("patch", `${root}/${imported.id}/markets`).send({ ...input, previewToken: reviewed.previewToken }).expect(200);
      const [added] = await f.database.select().from(f.schema.smSMDurcharbeitCampaignMarkets).where(eq(f.schema.smSMDurcharbeitCampaignMarkets.smMarketId, markets[4]!.id));
      assert.equal(added!.defaultSmUserId, third);
      assert.equal((await owners(imported.id, "2027-02-01"))[markets[4]!.id], third);
      const [source] = await f.database.select().from(f.schema.smSMDurcharbeitMarkets).where(eq(f.schema.smSMDurcharbeitMarkets.smMarketId, markets[4]!.id));
      assert.equal(source!.SMDurcharbeitSmUserId, f.employee);
    });

    await t.test("employees see only their imported tour once it starts, and visits pin the imported SM", async () => {
      now = "2027-01-12T09:00:00Z";
      const mine = (await sm("get", `${employeeRoot}/targets`, "synthetic-second-sm").expect(200)).body.targets.filter((row: any) => row.campaignId === imported.id);
      assert.deepEqual(mine.map((row: any) => row.market.id).sort(), [markets[0]!.id, markets[1]!.id].sort());
      const visit = await complete(mine.find((row: any) => row.market.id === markets[1]!.id), "2027-01-12", "synthetic-second-sm");
      const [stored] = await f.database.select().from(f.schema.smSMDurcharbeitVisits).where(eq(f.schema.smSMDurcharbeitVisits.id, visit.visitId));
      assert.equal(stored!.smUserId, second);
      for (const table of historyTables) { const after = await rows(table); assert.ok(historyBefore[table].every((row: string) => after.includes(row)), `${table} keeps every earlier row`); }
      assert.ok((await rows("sm_smdurcharbeit_visits")).some(row => row.includes(legacyVisit.visitId)));
    });

    await t.test("extensions continue from the imported defaults and keep months already planned", async () => {
      const before = await f.database.select().from(f.schema.smSMDurcharbeitTargets).where(eq(f.schema.smSMDurcharbeitTargets.campaignId, imported.id));
      await admin("post", `${root}/${imported.id}/extend`).send({ expectedRevision: await revision(imported.id), endDate: "2027-04-30", reason: "Synthetic April extension", reactivate: false }).expect(200);
      const april = await owners(imported.id, "2027-04-01");
      assert.equal(april[markets[0]!.id], second, "Registry says third, the tour says second"); assert.equal(april[markets[2]!.id], third); assert.equal(april[markets[4]!.id], third);
      const after = await f.database.select().from(f.schema.smSMDurcharbeitTargets).where(eq(f.schema.smSMDurcharbeitTargets.campaignId, imported.id));
      assert.deepEqual(after.filter(row => before.some(old => old.id === row.id)), before);
    });

    await t.test("after its end date the imported campaign is closed and its history frozen", async () => {
      now = "2027-05-03T09:00:00Z";
      const april = await targets(imported.id, "2027-04-01"), frozen = await snapshot(["sm_smdurcharbeit_month_targets", "sm_smdurcharbeit_assignment_revisions", ...historyTables]);
      const row = april.find(target => target.market.id === markets[2]!.id);
      await admin("patch", `${root}/targets/${row.id}/owner`).send({ expectedRevision: row.revision, SMDurcharbeitSmUserId: second, reason: "Too late" }).expect(409);
      for (const token of ["synthetic-sm", "synthetic-second-sm", "synthetic-third-sm"]) {
        assert.equal((await sm("get", `${employeeRoot}/targets`, token).expect(200)).body.targets.filter((target: any) => target.campaignId === imported.id).length, 0);
      }
      await sm("post", `${employeeRoot}/targets/${row.id}/start`, "synthetic-third-sm").send({ expectedRevision: row.revision, followUp: false, mode: "manual", clientSubmissionToken: randomUUID() }).expect(res => assert.ok(res.status >= 400));
      assert.deepEqual(await snapshot(["sm_smdurcharbeit_month_targets", "sm_smdurcharbeit_assignment_revisions", ...historyTables]), frozen);
      assert.deepEqual(await targets(legacy.id, "2026-12-01").then(list => list.map(target => [target.market.id, target.completed])), legacyDecember.map(target => [target.market.id, target.completed]));
    });
  } finally { await f.pg.close(); }
});
