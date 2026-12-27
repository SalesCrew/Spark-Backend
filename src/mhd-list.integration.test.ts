// Real authoring and visit routes on a disposable in-memory database. Synthetic data only.
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import test, { after, before, beforeEach } from "node:test";
import { and, asc, eq } from "drizzle-orm";
import request from "supertest";
import { spezialfragenPeriodFixture } from "../tests/spezialfragen-period-fixture.js";
import { MHD_NOT_AVAILABLE } from "./lib/mhd-list.js";
import { buildVisitAnswerValidationResult } from "./lib/visit-session-answer-validation.js";

type Fixture = Awaited<ReturnType<typeof spezialfragenPeriodFixture>>;
type StartedVisit = { sessionId: string; listQuestionId: string; optionalListQuestionId: string; noteQuestionId: string };

const products = ["Coke Reg. 0,5L PET", "Test: Doppelpunkt 1L", "Cappy Ice Fruit 0,5L PET"];
const columns = ["vorne", "hinten"];
const listConfig = { matrixSubtype: "mhd", rows: products, columns };
const complete = {
  "Coke Reg. 0,5L PET: vorne": "2027-02-03",
  "Coke Reg. 0,5L PET: hinten": "2027-02-10",
  "Test: Doppelpunkt 1L: vorne": "2027-05-01",
  "Test: Doppelpunkt 1L: hinten": "2027-05-01",
  "Cappy Ice Fruit 0,5L PET: vorne": MHD_NOT_AVAILABLE,
  "Cappy Ice Fruit 0,5L PET: hinten": MHD_NOT_AVAILABLE,
};

let f: Fixture;
let campaignId = "";
let visit: StartedVisit;

const as = (role: "gm" | "gm-admin") => (method: "get" | "post" | "patch", path: string) =>
  request(f.app)[method](path).auth(`synthetic-${role}`, { type: "bearer" });
const saveModule = (rows: string[], cols = columns) => as("gm-admin")("post", "/admin/modules/mhd").send({
  name: "MHD",
  questions: [
    { type: "matrix", text: "MHD Kontrolle", required: true, config: { ...listConfig, rows, columns: cols }, rules: [], scoring: {} },
    { type: "matrix", text: "MHD Aktionsware", required: false, config: listConfig, rules: [], scoring: {} },
    { type: "text", text: "Anmerkung", required: false, config: {}, rules: [], scoring: {} },
  ],
});
async function start(): Promise<StartedVisit> {
  const body = (await as("gm")("post", "/gm/visit-sessions").send({ marketId: f.ids.market, campaignIds: [campaignId], clientSessionToken: randomUUID() }).expect(201)).body;
  const [list, optionalList, note] = body.sections[0].questions;
  return { sessionId: body.session.id, listQuestionId: list.id, optionalListQuestionId: optionalList.id, noteQuestionId: note.id };
}
const save = (visitQuestionId: string, answer: unknown) =>
  as("gm")("patch", `/gm/visit-sessions/${visit.sessionId}/answers`).send({ visitQuestionId, answer: typeof answer === "string" ? answer : JSON.stringify(answer) }).expect(200);
const submit = () => as("gm")("post", `/gm/visit-sessions/${visit.sessionId}/submit`).send({});
async function stored(visitQuestionId: string) {
  const [answer] = await f.database.select().from(f.schema.visitAnswers)
    .where(and(eq(f.schema.visitAnswers.visitSessionQuestionId, visitQuestionId), eq(f.schema.visitAnswers.isDeleted, false)));
  if (!answer) return null;
  const cells = await f.database.select().from(f.schema.visitAnswerMatrixCells)
    .where(and(eq(f.schema.visitAnswerMatrixCells.visitAnswerId, answer.id), eq(f.schema.visitAnswerMatrixCells.isDeleted, false)))
    .orderBy(asc(f.schema.visitAnswerMatrixCells.orderIndex));
  return { answer, cells: cells.map((cell) => [cell.rowKey, cell.columnKey, cell.cellValueDate ?? cell.cellValueText]) };
}

before(async () => {
  f = await spezialfragenPeriodFixture(new Date("2026-12-17T08:00:00Z"), true, true);
  const module = (await saveModule(products).expect(201)).body.module;
  const form = (await as("gm-admin")("post", "/admin/fragebogen/mhd").send({ name: "Test MHD", status: "active", moduleIds: [module.id] }).expect(201)).body.fragebogen;
  campaignId = randomUUID();
  await f.database.insert(f.schema.campaigns).values({ id: campaignId, name: "Test MHD Kampagne", section: "mhd", status: "active", scheduleType: "always", currentFragebogenId: form.id });
  await f.database.insert(f.schema.campaignMarketAssignments).values({ campaignId, marketId: f.ids.market, gmUserId: f.ids.gm });
});
beforeEach(async () => {
  await f.database.update(f.schema.visitSessions).set({ isDeleted: true });
  visit = await start();
});
after(async () => { await f.pg.close(); });

test("the list is stored with its type, products and columns in the order of the form", async () => {
  const modules = (await as("gm-admin")("get", "/admin/modules/mhd").expect(200)).body.modules;
  const { matrixSubtype, rows, columns: cols } = modules[0].questions[0].config;
  assert.deepEqual({ matrixSubtype, rows, columns: cols }, listConfig);
});

test("duplicate or empty entries are rejected with a readable message", async () => {
  assert.match((await saveModule([...products, " Coke Reg. 0,5L PET "]).expect(400)).body.error, /„Coke Reg\. 0,5L PET“ doppelt/);
  assert.match((await saveModule([...products, " "]).expect(400)).body.error, /leeren Eintrag \(Produkt\)/);
  assert.match((await saveModule(products, ["vorne", "vorne"]).expect(400)).body.error, /„vorne“ doppelt/);
});

test("dates and missing products are stored per cell and returned to the visit page", async () => {
  await save(visit.listQuestionId, complete);
  const saved = await stored(visit.listQuestionId);
  assert.equal(saved!.answer.answerStatus, "answered");
  assert.deepEqual(saved!.cells, products.flatMap((product) => columns.map((column) => [product, column, complete[`${product}: ${column}` as keyof typeof complete]])));
  const loaded = (await as("gm")("get", `/gm/visit-sessions/${visit.sessionId}`).expect(200)).body.sections[0].questions[0].answer;
  assert.deepEqual(loaded.matrixCells.map((cell: { rowKey: string; columnKey: string; cellValueDate: string | null; cellValueText: string | null }) => [cell.rowKey, cell.columnKey, cell.cellValueDate ?? cell.cellValueText]), saved!.cells);
});

test("a partly filled required list is kept but blocks the submit until every product is done", async () => {
  const { "Test: Doppelpunkt 1L: hinten": _open, ...partial } = complete;
  await save(visit.listQuestionId, partial);
  assert.equal((await stored(visit.listQuestionId))!.cells.length, 5);
  const blocked = await submit();
  assert.equal(blocked.status, 409);
  assert.deepEqual(blocked.body.missingRequired.map((entry: { visitQuestionId: string }) => entry.visitQuestionId), [visit.listQuestionId]);
  await save(visit.listQuestionId, complete);
  const done = await submit();
  assert.equal(done.status, 200, JSON.stringify(done.body));
});

test("an optional list may stay partly filled", async () => {
  await save(visit.listQuestionId, complete);
  await save(visit.optionalListQuestionId, { "Coke Reg. 0,5L PET: vorne": "2027-02-03" });
  assert.equal((await submit()).status, 200);
});

test("cleared entries disappear and an emptied list counts as unanswered", async () => {
  await save(visit.listQuestionId, complete);
  await save(visit.listQuestionId, { "Coke Reg. 0,5L PET: vorne": "2027-02-03", "Coke Reg. 0,5L PET: hinten": "" });
  assert.deepEqual((await stored(visit.listQuestionId))!.cells, [["Coke Reg. 0,5L PET", "vorne", "2027-02-03"]]);
  await save(visit.listQuestionId, {});
  assert.equal((await stored(visit.listQuestionId))!.answer.answerStatus, "unanswered");
  assert.equal((await submit()).status, 409);
});

test("impossible dates and foreign products are not accepted", async () => {
  for (const [answer, message] of [
    [{ ...complete, "Coke Reg. 0,5L PET: vorne": "2027-02-30" }, "Für „Coke Reg. 0,5L PET“ (vorne) ist kein gültiges Datum eingetragen."],
    [{ ...complete, "Coke Reg. 0,5L PET: vorne": "3.2.27" }, "Für „Coke Reg. 0,5L PET“ (vorne) ist kein gültiges Datum eingetragen."],
    [{ ...complete, "Fremdes Produkt: vorne": "2027-02-03" }, "„Fremdes Produkt: vorne“ gehört nicht zu dieser MHD-Liste."],
  ] as const) {
    await save(visit.listQuestionId, answer);
    const { answer: row, cells } = (await stored(visit.listQuestionId))!;
    assert.deepEqual([row.answerStatus, row.isValid, row.validationError, cells.length], ["invalid", false, message, 0]);
    assert.equal((await submit()).status, 409);
  }
});

test("the export receives the products and columns of an MHD list, other questions stay slim", async () => {
  await save(visit.listQuestionId, complete);
  await submit().expect(200);
  const { body } = await as("gm-admin")("post", `/admin/campaigns/${campaignId}/market-visits/export-details`)
    .send({ visits: [{ marketId: f.ids.market, sessionId: visit.sessionId }] }).expect(200);
  const [list, , note] = body.markets[0].sections[0].questions;
  assert.deepEqual(list.config, listConfig);
  assert.equal(list.answer.matrixCells.length, 6);
  assert.deepEqual(note.config, {});
});

test("the next visit in the same RED month starts with an empty list while other answers are still carried over", async () => {
  await save(visit.listQuestionId, complete);
  await save(visit.noteQuestionId, "Lager kontrolliert");
  assert.equal((await submit()).status, 200);
  const next = await start();
  assert.equal(await stored(next.listQuestionId), null);
  assert.equal((await stored(next.noteQuestionId))!.answer.valueText, "Lager kontrolliert");
});

test("the existing matrix types behave as before", () => {
  const config = { rows: ["Coke"], columns: ["Links"] };
  const date = buildVisitAnswerValidationResult("matrix", { ...config, matrixSubtype: "datum" }, JSON.stringify({ "Coke: Links": "2027-02-03" }));
  assert.deepEqual([date.answerStatus, date.matrixCells[0]!.cellValueDate], ["answered", "2027-02-03"]);
  const text = buildVisitAnswerValidationResult("matrix", { ...config, matrixSubtype: "freitext" }, JSON.stringify({ "Coke: Links": "voll" }));
  assert.deepEqual([text.answerStatus, text.matrixCells[0]!.cellValueText], ["answered", "voll"]);
  const toggle = buildVisitAnswerValidationResult("matrix", config, ["Coke: Links"]);
  assert.deepEqual([toggle.answerStatus, toggle.matrixCells[0]!.cellSelected], ["answered", true]);
});
