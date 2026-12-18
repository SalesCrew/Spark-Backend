// Disposable PGlite database with synthetic data only. Never loads environment files or an app entry point.
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { test } from 'node:test';
import request from 'supertest';
import { spezialfragenPeriodFixture } from '../tests/spezialfragen-period-fixture.js';
import { campaignUsageState, planQuestionForks } from './lib/question-edit-decisions.js';

type Q = { id?: string; type: string; text: string; required: boolean; config: Record<string, unknown>; rules: Array<Record<string, unknown>>; scoring: Record<string, unknown>; chains?: string[] };
type M = { id: string; name: string; revision: number; questions: Q[] };

const yesno = (text: string): Q => ({ type: 'yesno', text, required: true, config: {}, rules: [], scoring: {} });

async function setup() {
  const f = await spezialfragenPeriodFixture(new Date('2026-12-17T08:00:00Z'), false, true);
  const admin = {
    post: (path: string) => request(f.app).post(path).auth('synthetic-gm-admin', { type: 'bearer' }),
    patch: (path: string) => request(f.app).patch(path).auth('synthetic-gm-admin', { type: 'bearer' }),
    get: (path: string) => request(f.app).get(path).auth('synthetic-gm-admin', { type: 'bearer' }),
  };
  const moduleById = async (id: string): Promise<M> => {
    const modules = (await admin.get('/admin/modules/main').expect(200)).body.modules as M[];
    const found = modules.find((module) => module.id === id);
    assert.ok(found, 'module exists');
    return found;
  };
  const saveModule = (module: M, questions: Q[], decisions?: Record<string, 'new' | 'edit'>) =>
    admin.patch(`/admin/modules/main/${module.id}`).send({
      id: module.id, name: module.name, questions, revision: module.revision, mutationToken: randomUUID(),
      ...(decisions ? { questionEditDecisions: decisions } : {}),
    });
  // Live Q4: module in an active questionnaire of a running campaign assigned to the GM.
  const live = (await admin.post('/admin/modules/main').send({
    name: 'Distributionsziel Q4/2026',
    questions: [yesno('Ist die Jack & Coke 330ml CAN im Regal verfügbar?'), yesno('Ist die CR, CZ 200ml CAN im Regal verfügbar?')],
  }).expect(201)).body.module as M;
  const liveFb = (await admin.post('/admin/fragebogen/main').send({ name: '2026_Coca-Cola_Standard Q4', status: 'active', moduleIds: [live.id] }).expect(201)).body.fragebogen;
  const campaign = randomUUID();
  await f.database.insert(f.schema.campaigns).values({ id: campaign, name: '2026_Coca-Cola 12', section: 'standard', status: 'active', scheduleType: 'always', currentFragebogenId: liveFb.id });
  await f.database.insert(f.schema.campaignMarketAssignments).values({ campaignId: campaign, marketId: f.ids.market, gmUserId: f.ids.gm });
  const glSees = async (): Promise<string[]> => {
    const response = await request(f.app).get(`/gm/visit-sessions/start-payload?marketId=${f.ids.market}&campaignIds=${campaign}`).auth('synthetic-gm', { type: 'bearer' });
    assert.equal(response.status, 200, JSON.stringify(response.body).slice(0, 300));
    return (response.body.sections ?? []).flatMap((section: { questions: Array<{ text: string }> }) => section.questions.map((question) => question.text));
  };
  return { f, admin, moduleById, saveModule, live, liveFb, glSees };
}

test('deciding per question: rules for new questions, pulled-along conditions and campaign state', () => {
  const questions = [
    { id: 'r', rules: [{ triggerQuestionId: 'r', targetQuestionIds: ['t'] }] },
    { id: 't', rules: [] },
    { id: 'u', rules: [] },
  ];
  const existing = new Set(['r', 't', 'u']);
  assert.deepEqual(planQuestionForks(['t', 'u'], questions, undefined, existing).missingIds, ['t', 'u']);
  const plan = planQuestionForks(['t', 'u'], questions, { t: 'new', u: 'edit' }, existing);
  assert.deepEqual([...plan.forkIds].sort(), ['r', 't']);
  assert.deepEqual([...plan.forcedIds], ['r']);
  assert.deepEqual(plan.missingIds, []);
  assert.equal(campaignUsageState({ status: 'scheduled', scheduleType: 'scheduled', startDate: '2026-07-01', endDate: '2026-07-31' }, '2026-12-17'), 'inactive');
  assert.equal(campaignUsageState({ status: 'scheduled', scheduleType: 'scheduled', startDate: '2026-12-01', endDate: '2026-12-31' }, '2026-12-17'), 'active');
  assert.equal(campaignUsageState({ status: 'scheduled', scheduleType: 'scheduled', startDate: '2027-01-04', endDate: '2027-01-31' }, '2026-12-17'), 'scheduled');
});

test('editing a question in a copied module asks first; "new" keeps the live original, "edit" changes it everywhere', async () => {
  const { f, admin, moduleById, saveModule, live, glSees } = await setup();
  const before = await glSees();
  const [jack, cr] = live.questions;

  // "Duplizieren": the copy reuses the same questions; nothing is asked and nothing shared is rewritten.
  const rowsBefore = await f.database.select().from(f.schema.questionBankShared);
  const copy = (await admin.post('/admin/modules/main').send({ name: 'Kopie von Distributionsziel Q4/2026', questions: live.questions }).expect(201)).body.module as M;
  assert.deepEqual(copy.questions.map((q) => q.id), live.questions.map((q) => q.id));
  const rowsAfterCopy = await f.database.select().from(f.schema.questionBankShared);
  assert.deepEqual(rowsAfterCopy.map((row) => [row.id, row.updatedAt.toISOString()]).sort(), rowsBefore.map((row) => [row.id, row.updatedAt.toISOString()]).sort());

  // Unchanged save of the live module asks nothing.
  await saveModule(await moduleById(live.id), (await moduleById(live.id)).questions).expect(200);

  // Editing the copy without a decision: 409 with where-used details, nothing written.
  const edited = copy.questions.map((q) => (q.id === jack!.id ? { ...q, text: 'Ist die Monster Strawberry Shot 0,5L CAN im Regal verfügbar?' } : q));
  const asked = await saveModule(copy, edited).expect(409);
  assert.equal(asked.body.code, 'question_edit_decision_required');
  assert.equal(asked.body.context.kind, 'module');
  assert.equal(asked.body.context.id, copy.id);
  assert.deepEqual(asked.body.context.fragebogen, []);
  assert.equal(asked.body.questions.length, 1);
  const conflict = asked.body.questions[0];
  assert.equal(conflict.id, jack!.id);
  assert.equal(conflict.textBefore, 'Ist die Jack & Coke 330ml CAN im Regal verfügbar?');
  assert.equal(conflict.textAfter, 'Ist die Monster Strawberry Shot 0,5L CAN im Regal verfügbar?');
  assert.deepEqual(conflict.changes, ['text']);
  assert.deepEqual(conflict.otherModules.map((m: { name: string }) => m.name), ['Distributionsziel Q4/2026']);
  const liveUse = conflict.otherModules[0].fragebogen[0];
  assert.equal(liveUse.name, '2026_Coca-Cola_Standard Q4');
  assert.deepEqual(liveUse.campaigns.map((c: { name: string; state: string }) => [c.name, c.state]), [['2026_Coca-Cola 12', 'active']]);
  assert.equal((await moduleById(copy.id)).revision, copy.revision);
  assert.deepEqual(await glSees(), before);

  // "Als neue Frage": new ID in the copy only, at the same position; the original stays live and unchanged.
  const saved = (await saveModule(copy, edited, { [jack!.id!]: 'new' }).expect(200)).body.module as M;
  const newId = saved.questions[0]!.id!;
  assert.notEqual(newId, jack!.id);
  assert.deepEqual(saved.questions.map((q) => q.text), ['Ist die Monster Strawberry Shot 0,5L CAN im Regal verfügbar?', 'Ist die CR, CZ 200ml CAN im Regal verfügbar?']);
  assert.equal(saved.questions[1]!.id, cr!.id);
  assert.ok(!saved.questions.some((q) => q.id === jack!.id), 'original is no longer in the copy');
  assert.deepEqual((await moduleById(live.id)).questions.map((q) => [q.id, q.text]), live.questions.map((q) => [q.id, q.text]));
  assert.deepEqual(await glSees(), before);

  // "Wirklich bearbeiten": the shared question changes everywhere it is used.
  const liveNow = await moduleById(live.id);
  const fixTypo = liveNow.questions.map((q) => (q.id === cr!.id ? { ...q, text: 'Ist die CR, CZ 200ml CAN im Regal verfügbar? (Tippfehler korrigiert)' } : q));
  assert.equal((await saveModule(liveNow, fixTypo).expect(409)).body.questions[0].otherModules[0].id, copy.id);
  await saveModule(liveNow, fixTypo, { [cr!.id!]: 'edit' }).expect(200);
  assert.equal((await moduleById(copy.id)).questions[1]!.text, 'Ist die CR, CZ 200ml CAN im Regal verfügbar? (Tippfehler korrigiert)');
  assert.deepEqual(await glSees(), ['Ist die Jack & Coke 330ml CAN im Regal verfügbar?', 'Ist die CR, CZ 200ml CAN im Regal verfügbar? (Tippfehler korrigiert)']);
});

test('the dialog also shows the questionnaires of the edited module itself', async () => {
  const { admin, moduleById, saveModule, live, liveFb, glSees } = await setup();
  // Questionnaire "Duplizieren" reuses the same module; editing that module changes the live questionnaire too.
  await admin.post('/admin/fragebogen/main').send({ name: 'Kopie von 2026_Coca-Cola_Standard Q4', status: 'inactive', moduleIds: liveFb.moduleIds }).expect(201);
  const current = await moduleById(live.id);
  const edited = current.questions.map((q, index) => (index === 0 ? { ...q, text: 'Neu für Q1/2027' } : q));
  const asked = (await saveModule(current, edited).expect(409)).body;
  assert.deepEqual(asked.context.fragebogen.map((form: { name: string; campaigns: unknown[] }) => [form.name, form.campaigns.length]), [
    ['2026_Coca-Cola_Standard Q4', 1],
    ['Kopie von 2026_Coca-Cola_Standard Q4', 0],
  ]);
  assert.deepEqual(asked.questions[0].otherModules, []);
  await saveModule(current, edited, { [current.questions[0]!.id!]: 'new' }).expect(200);
  // The module is shared by both questionnaires, so even the new question shows in the live one.
  assert.equal((await glSees())[0], 'Neu für Q1/2027');
});

test('a condition pointing at a question saved as new is carried over to a new question too', async () => {
  const { admin, moduleById, saveModule } = await setup();
  const triggerTemp = 'tmp-trigger', targetTemp = 'tmp-target';
  const source = (await admin.post('/admin/modules/main').send({
    name: 'Platzierung Q4',
    questions: [
      { ...yesno('Ist ein Display platziert?'), id: triggerTemp, rules: [{ triggerQuestionId: triggerTemp, operator: 'equals', triggerValue: 'Nein', action: 'hide', targetQuestionIds: [targetTemp] }] },
      { ...yesno('Display mit Header?'), id: targetTemp },
    ],
  }).expect(201)).body.module as M;
  const [trigger, target] = source.questions;
  assert.deepEqual(trigger!.rules.map((rule) => rule.targetQuestionIds), [[target!.id]]);

  const copy = (await admin.post('/admin/modules/main').send({ name: 'Kopie von Platzierung Q4', questions: source.questions }).expect(201)).body.module as M;
  // Creating the copy leaves the original's condition in place.
  assert.deepEqual((await moduleById(source.id)).questions[0]!.rules.map((rule) => rule.targetQuestionIds), [[target!.id]]);

  const edited = copy.questions.map((q) => (q.id === target!.id ? { ...q, text: 'Display mit Header (Q1/2027)?' } : q));
  const asked = (await saveModule(copy, edited).expect(409)).body;
  assert.deepEqual(asked.questions[0].ruleDependents, [{ id: trigger!.id, text: 'Ist ein Display platziert?' }]);
  const saved = (await saveModule(copy, edited, { [target!.id!]: 'new' }).expect(200)).body.module as M;
  const [newTrigger, newTarget] = saved.questions;
  assert.notEqual(newTrigger!.id, trigger!.id);
  assert.notEqual(newTarget!.id, target!.id);
  assert.deepEqual(newTrigger!.rules.map((rule) => [rule.triggerQuestionId, rule.targetQuestionIds]), [[newTrigger!.id, [newTarget!.id]]]);
  const original = await moduleById(source.id);
  assert.deepEqual(original.questions.map((q) => [q.id, q.text]), [[trigger!.id, 'Ist ein Display platziert?'], [target!.id, 'Display mit Header?']]);
  assert.deepEqual(original.questions[0]!.rules.map((rule) => [rule.triggerQuestionId, rule.targetQuestionIds]), [[trigger!.id, [target!.id]]]);
});

test('a reused question edited while creating a module asks first', async () => {
  const { admin, live } = await setup();
  const reused = { ...live.questions[0]!, text: 'Geändert beim Anlegen' };
  const asked = (await admin.post('/admin/modules/main').send({ name: 'Neues Modul', questions: [reused] }).expect(409)).body;
  assert.equal(asked.context.id, null);
  assert.equal(asked.questions[0].otherModules[0].id, live.id);
  const created = (await admin.post('/admin/modules/main').send({ name: 'Neues Modul', questions: [reused], questionEditDecisions: { [reused.id!]: 'new' } }).expect(201)).body.module as M;
  assert.notEqual(created.questions[0]!.id, reused.id);
  assert.equal(created.questions[0]!.text, 'Geändert beim Anlegen');
});

type F = { id: string; name: string; description?: string; moduleIds: string[]; status: string; scheduleType?: string; startDate?: string; endDate?: string; sectionKeywords?: string[]; nurEinmalAusfuellbar?: boolean; spezialfragen: Q[]; updatedAt?: string };
// Same fields the admin app sends (toFragebogenWritePayload).
const writePayload = (form: F) => ({
  name: form.name, description: form.description ?? '', moduleIds: form.moduleIds, scheduleType: form.scheduleType ?? 'always',
  ...(form.startDate ? { startDate: form.startDate } : {}), ...(form.endDate ? { endDate: form.endDate } : {}),
  status: form.status, ...(form.sectionKeywords ? { sectionKeywords: form.sectionKeywords } : {}),
  nurEinmalAusfuellbar: form.nurEinmalAusfuellbar ?? false, spezialfragen: form.spezialfragen,
  ...(form.updatedAt ? { updatedAt: form.updatedAt } : {}),
});

test('Spezialfragen of a copied questionnaire ask first; "new" keeps the original questionnaire unchanged', async () => {
  const { admin } = await setup();
  const original = (await admin.post('/admin/fragebogen/main').send({
    name: 'Standard Q4 mit Spezialfrage', status: 'active', moduleIds: [],
    spezialfragen: [{ ...yesno('Konnte die XMAS Platzierung aufgebaut werden?'), id: randomUUID(), chains: ['Billa'] }],
  }).expect(201)).body.fragebogen;
  const { updatedAt: _ignored, ...originalWithoutVersion } = original as F;
  const copy = (await admin.post('/admin/fragebogen/main').send(writePayload({ ...originalWithoutVersion, name: 'Kopie', status: 'inactive' })).expect(201)).body.fragebogen as F;
  const spezial = copy.spezialfragen[0]!;
  assert.equal(spezial.id, original.spezialfragen[0].id);

  // Unchanged save asks nothing.
  const unchanged = (await admin.patch(`/admin/fragebogen/main/${copy.id}`).send(writePayload(copy)).expect(200)).body.fragebogen as F;

  const edited = writePayload({ ...unchanged, spezialfragen: [{ ...spezial, text: 'Konnte die Ostern Platzierung aufgebaut werden?' }] });
  const asked = (await admin.patch(`/admin/fragebogen/main/${copy.id}`).send(edited).expect(409)).body;
  assert.equal(asked.context.kind, 'fragebogen');
  assert.deepEqual(asked.questions[0].otherSpezialIn.map((form: { name: string }) => form.name), ['Standard Q4 mit Spezialfrage']);
  // A chain change of a Spezialfrage is shared too.
  const chainOnly = writePayload({ ...unchanged, spezialfragen: [{ ...spezial, chains: ['Billa', 'Spar'] }] });
  assert.deepEqual((await admin.patch(`/admin/fragebogen/main/${copy.id}`).send(chainOnly).expect(409)).body.questions[0].changes, ['chains']);

  const saved = (await admin.patch(`/admin/fragebogen/main/${copy.id}`).send({ ...edited, questionEditDecisions: { [spezial.id!]: 'new' } }).expect(200)).body.fragebogen as F;
  assert.notEqual(saved.spezialfragen[0]!.id, spezial.id);
  assert.equal(saved.spezialfragen[0]!.text, 'Konnte die Ostern Platzierung aufgebaut werden?');
  const forms = (await admin.get('/admin/fragebogen/main').expect(200)).body.fragebogen as Array<{ id: string; spezialfragen: Array<{ id: string; text: string }> }>;
  const originalNow = forms.find((form) => form.id === original.id)!;
  assert.deepEqual(originalNow.spezialfragen.map((q) => [q.id, q.text]), [[spezial.id, 'Konnte die XMAS Platzierung aufgebaut werden?']]);
});
