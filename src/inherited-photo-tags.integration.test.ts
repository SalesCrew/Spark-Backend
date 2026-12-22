// Real authoring and visit routes on a disposable in-memory database. Synthetic data only.
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import test, { after, before, beforeEach } from "node:test";
import { eq } from "drizzle-orm";
import request from "supertest";
import { spezialfragenPeriodFixture } from "../tests/spezialfragen-period-fixture.js";

type Fixture = Awaited<ReturnType<typeof spezialfragenPeriodFixture>>;
type TagRow = { id: string; photoId: string; tagId: string | null; label: string; createdAt: Date };

let f: Fixture;
let earlierAnswerId = "", draftId = "";
let offered = "", alsoOffered = "", formerlyOffered = "", neverOffered = "";
let photoWithFormerTag = "", otherPhoto = "";

const as = (role: "gm" | "gm-admin") => (method: "get" | "post" | "patch", path: string) =>
  request(f.app)[method](path).auth(`synthetic-${role}`, { type: "bearer" });
const tags = () => f.schema.visitAnswerPhotoTags;
const activeTags = async (): Promise<TagRow[]> => (await f.database.select().from(tags()).where(eq(tags().isDeleted, false)))
  .map((row) => ({ id: row.id, photoId: row.visitAnswerPhotoId, tagId: row.photoTagId, label: row.photoTagLabelSnapshot, createdAt: row.createdAt }))
  .sort((a, b) => a.id.localeCompare(b.id));
const tagIdsOf = (rows: TagRow[], photoId: string) => rows.filter((row) => row.photoId === photoId).map((row) => row.tagId).sort();
/** What the visit page sends on "Weiter": every tag of every earlier photo, taken from the loaded visit. */
async function loadedPhotos(): Promise<Array<{ photoId: string; photoTagIds: string[] }>> {
  const visit = (await as("gm")("get", `/gm/visit-sessions/${draftId}`).expect(200)).body;
  return visit.sections[0].questions[0].answer.photos.map((photo: { id: string; inherited: boolean; tags: Array<{ photoTagId: string }> }) => {
    assert.equal(photo.inherited, true);
    return { photoId: photo.id, photoTagIds: photo.tags.map((tag) => tag.photoTagId) };
  });
}
const save = (photos: Array<{ photoId: string; photoTagIds: string[] }>) =>
  as("gm")("patch", `/gm/visit-sessions/${draftId}/inherited-photos/tags`).send({ photos });
const withTag = (photos: Awaited<ReturnType<typeof loadedPhotos>>, photoId: string, tagId: string) =>
  photos.map((photo) => photo.photoId === photoId ? { ...photo, photoTagIds: [...photo.photoTagIds, tagId] } : photo);

before(async () => {
  f = await spezialfragenPeriodFixture(new Date("2026-12-10T08:00:00Z"), false, true);
  const createTag = async (label: string) => (await as("gm-admin")("post", "/admin/photo-tags").send({ label }).expect(201)).body.tag.id as string;
  offered = await createTag("Test Regal");
  alsoOffered = await createTag("Test Display");
  formerlyOffered = await createTag("Test Alt");
  neverOffered = await createTag("Test Fremd");
  const module = (await as("gm-admin")("post", "/admin/modules/main").send({
    name: "Fotos",
    questions: [{ type: "photo", text: "Bilder Upload", required: true, config: { tagsEnabled: true, tagIds: [offered, alsoOffered, formerlyOffered] }, rules: [], scoring: {} }],
  }).expect(201)).body.module;
  const form = (await as("gm-admin")("post", "/admin/fragebogen/main").send({ name: "Test Standard", status: "active", moduleIds: [module.id] }).expect(201)).body.fragebogen;
  const campaign = randomUUID();
  await f.database.insert(f.schema.campaigns).values({ id: campaign, name: "Test Kampagne", section: "standard", status: "active", scheduleType: "always", currentFragebogenId: form.id });
  await f.database.insert(f.schema.campaignMarketAssignments).values({ campaignId: campaign, marketId: f.ids.market, gmUserId: f.ids.gm });
  const start = async (clientSessionToken: string) => {
    const visit = (await as("gm")("post", "/gm/visit-sessions").send({ marketId: f.ids.market, campaignIds: [campaign], clientSessionToken }).expect(201)).body;
    const visitQuestionId = visit.sections[0].questions[0].id as string;
    const answer = (await as("gm")("patch", `/gm/visit-sessions/${visit.session.id}/answers`).send({ visitQuestionId }).expect(200)).body;
    return { sessionId: visit.session.id as string, answerId: answer.result.answerId as string };
  };
  const earlier = await start("earlier");
  earlierAnswerId = earlier.answerId;
  await f.database.update(f.schema.visitSessions).set({ status: "submitted", submittedAt: new Date("2026-12-10T09:00:00Z") }).where(eq(f.schema.visitSessions.id, earlier.sessionId));
  // The question stops offering one tag between the two visits.
  await f.database.update(f.schema.questionPhotoTags).set({ isDeleted: true, deletedAt: new Date("2026-12-15T09:00:00Z") }).where(eq(f.schema.questionPhotoTags.photoTagId, formerlyOffered));
  f.setTime("2026-12-22T13:00:00Z");
  const draft = await start("draft");
  draftId = draft.sessionId;
});

beforeEach(async () => {
  await f.database.delete(tags());
  await f.database.delete(f.schema.visitAnswerPhotos);
  await f.database.update(f.schema.photoTags).set({ isDeleted: false, deletedAt: null });
  photoWithFormerTag = randomUUID();
  otherPhoto = randomUUID();
  const createdAt = new Date("2026-12-10T08:30:00Z");
  await f.database.insert(f.schema.visitAnswerPhotos).values([photoWithFormerTag, otherPhoto].map((id) => ({ id, visitAnswerId: earlierAnswerId, storageBucket: "synthetic", storagePath: `test/${id}.jpg`, createdAt })));
  await f.database.insert(tags()).values([
    { visitAnswerPhotoId: photoWithFormerTag, photoTagId: offered, photoTagLabelSnapshot: "Test Regal", createdAt },
    { visitAnswerPhotoId: photoWithFormerTag, photoTagId: formerlyOffered, photoTagLabelSnapshot: "Test Alt", createdAt },
    { visitAnswerPhotoId: otherPhoto, photoTagId: offered, photoTagLabelSnapshot: "Test Regal", createdAt },
  ]);
});

after(async () => { await f.pg.close(); });

test("the current visit no longer offers the tag that an earlier photo still carries", async () => {
  const visit = (await as("gm")("get", `/gm/visit-sessions/${draftId}`).expect(200)).body;
  assert.deepEqual([...visit.sections[0].questions[0].config.tagIds].sort(), [offered, alsoOffered].sort());
  assert.deepEqual((await loadedPhotos()).find((photo) => photo.photoId === photoWithFormerTag)!.photoTagIds.sort(), [offered, formerlyOffered].sort());
});

test("saving without a change keeps every tag row of the earlier visit as it was", async () => {
  const stored = await activeTags();
  await save(await loadedPhotos()).expect(200, { ok: true });
  assert.deepEqual(await activeTags(), stored);
  assert.equal((await f.database.select().from(tags())).length, stored.length);
});

test("an offered tag can be added although another photo carries a tag the question no longer offers", async () => {
  const stored = await activeTags();
  await save(withTag(await loadedPhotos(), otherPhoto, alsoOffered)).expect(200);
  const saved = await activeTags();
  assert.deepEqual(tagIdsOf(saved, otherPhoto), [offered, alsoOffered].sort());
  assert.deepEqual(saved.filter((row) => stored.some((entry) => entry.id === row.id)), stored);
  assert.equal(saved.length, stored.length + 1);
});

test("a deselected tag is removed and nothing else", async () => {
  await save([{ photoId: photoWithFormerTag, photoTagIds: [formerlyOffered] }]).expect(200);
  const saved = await activeTags();
  assert.deepEqual(tagIdsOf(saved, photoWithFormerTag), [formerlyOffered]);
  assert.deepEqual(tagIdsOf(saved, otherPhoto), [offered]);
});

test("a tag that is new on the photo must be offered by the question", async () => {
  const stored = await activeTags(), photos = await loadedPhotos();
  for (const [photoId, tagId] of [[otherPhoto, neverOffered], [otherPhoto, formerlyOffered]] as const) {
    await save(withTag(photos, photoId, tagId)).expect(400, { error: "Die Tag-Auswahl passt nicht zur aktuellen Foto-Frage." });
  }
  assert.deepEqual(await activeTags(), stored);
});

test("a tag deleted from the catalog stays on its photo but cannot be added to another one", async () => {
  await f.database.update(f.schema.photoTags).set({ isDeleted: true }).where(eq(f.schema.photoTags.id, formerlyOffered));
  const stored = await activeTags(), photos = await loadedPhotos();
  await save(photos).expect(200);
  await save(withTag(photos, otherPhoto, formerlyOffered)).expect(400, { error: "Mindestens ein Foto-Tag ist nicht mehr verfügbar." });
  assert.deepEqual(await activeTags(), stored);
});

test("a recreated tag with the same label takes the place of the old one", async () => {
  await f.database.update(tags()).set({ photoTagLabelSnapshot: "Test Display" }).where(eq(tags().photoTagId, formerlyOffered));
  await save(withTag(await loadedPhotos(), photoWithFormerTag, alsoOffered)).expect(200);
  const saved = await activeTags();
  assert.deepEqual(tagIdsOf(saved, photoWithFormerTag), [offered, alsoOffered].sort());
  assert.equal(saved.filter((row) => row.photoId === photoWithFormerTag && row.label === "Test Display").length, 1);
});

test("the visit can be submitted afterwards and the earlier photo keeps its former tag", async () => {
  await save(withTag(await loadedPhotos(), otherPhoto, alsoOffered)).expect(200);
  const response = await as("gm")("post", `/gm/visit-sessions/${draftId}/submit`).send({});
  assert.equal(response.status, 200, JSON.stringify(response.body));
  const [session] = await f.database.select().from(f.schema.visitSessions).where(eq(f.schema.visitSessions.id, draftId));
  assert.equal(session!.status, "submitted");
  const [answer] = await f.database.select().from(f.schema.visitAnswers).where(eq(f.schema.visitAnswers.id, earlierAnswerId));
  assert.equal(answer!.answerStatus, "answered");
  assert.ok(tagIdsOf(await activeTags(), photoWithFormerTag).includes(formerlyOffered));
});
