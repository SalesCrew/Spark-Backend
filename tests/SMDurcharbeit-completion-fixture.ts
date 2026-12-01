import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import request from "supertest";
import { createSMDurcharbeitFixture } from "./SMDurcharbeit-fixture.js";
import { createSyntheticPhotoStorage, syntheticShelfPhoto } from "./synthetic-photo-storage.js";

/** Synthetic incident reproduction through real routes; no environment or production I/O. */
export async function createSMDurcharbeitCompletionFixture() {
  let now = "2026-11-24T12:00:00Z";
  class Clock extends Date {
    constructor(value?: string | number | Date) { super(value === undefined ? now : value instanceof Date ? value.getTime() : value); }
    static now() { return Date.parse(now); }
  }
  const secondSm = randomUUID(), storage = createSyntheticPhotoStorage();
  const f = await createSMDurcharbeitFixture({ clock: Clock as typeof Date, photoStorage: storage.storage,
    additionalSmUsers: [{ id: secondSm, token: "synthetic-second-sm" }] });
  const api = (role: "admin" | "sm" | "second", method: "get" | "post" | "put" | "patch" | "delete", path: string) =>
    request(f.app)[method](path).auth(role === "admin" ? "synthetic-sm-admin" : role === "second" ? "synthetic-second-sm" : "synthetic-sm", { type: "bearer" });
  const root = "/admin/sm-smdurcharbeit-campaigns", employeeRoot = "/sm/smdurcharbeit";
  try {
    const markets = Array.from({ length: 6 }, () => randomUUID());
    await f.database.insert(f.schema.smMarkets).values(markets.map((id, i) => ({ id, internalMarketId: `SYNTHETIC-COMPLETION-${i}`,
      name: ["BILLA PLUS · Vorschau", "SPAR · Noch offen", "SPAR · Entwurf", "BILLA · Zurückgenommen", "SPAR · Verworfener Entwurf", "BILLA PLUS · Vorschau"][i]!,
      chain: i % 2 ? "Spar" : "Billa", address: `Beispielgasse ${i + 1}`, postalCode: "1010", city: "Wien", region: "Ost" })));
    await f.database.insert(f.schema.smSMDurcharbeitMarkets).values(markets.map(smMarketId => ({ smMarketId, SMDurcharbeitSmUserId: f.employee, SMDurcharbeitVerplanung: "Local SM" })));
    const module = (await api("admin", "post", "/admin/sm-questionnaires/modules?scope=SMDurcharbeit").send({
      id: `new-${randomUUID()}`, name: "Synthetische Durcharbeit", description: "", questions: [
        { id: `new-${randomUUID()}`, text: "Ware vorhanden?", type: "yesno", required: true, options: ["Ja", "Nein"], config: {}, rules: [] },
        { id: `new-${randomUUID()}`, text: "Foto", type: "photo", required: false, options: [], config: {}, rules: [] },
      ],
    }).expect(201)).body.module;
    const form = (await api("admin", "post", "/admin/sm-questionnaires/questionnaires?scope=SMDurcharbeit").send({ id: `new-${randomUUID()}`,
      name: "Durcharbeit · Vorschau", description: "", status: "active", moduleIds: [module.id] }).expect(201)).body.questionnaire;
    const [version] = await f.database.select().from(f.schema.smQuestionnaireVersions).where(eq(f.schema.smQuestionnaireVersions.questionnaireTemplateId, form.id));
    const publish = async (name: string, startDate: string, endDate: string) => {
      const campaign = (await api("admin", "post", root).send({ name, startDate, endDate, questionnaireVersionId: version!.id,
        rosterDraft: markets.map(smMarketId => ({ smMarketId })) }).expect(201)).body.campaign;
      const preview = (await api("admin", "get", `${root}/${campaign.id}/preview`).expect(200)).body;
      await api("admin", "post", `${root}/${campaign.id}/publish`).send({ expectedRevision: campaign.revision, previewToken: preview.previewToken, confirmOverlap: true }).expect(200);
      return campaign;
    };
    const campaign = await publish("Tour · November bis Dezember", "2026-11-23", "2026-12-04");
    const otherCampaign = await publish("Andere Tour · Dezember", "2026-12-01", "2026-12-20");
    const targets = async (month = "2026-12-01", campaignId = campaign.id) => (await api("admin", "get", `${root}/${campaignId}/targets?month=${month}`).expect(200)).body;
    const target = async (marketIndex: number, month = "2026-12-01", campaignId = campaign.id) => (await targets(month, campaignId)).targets.find((row: any) => row.market.id === markets[marketIndex]);
    const start = async (marketIndex: number, month = "2026-12-01", role: "sm" | "second" = "sm", campaignId = campaign.id) => {
      const row = await target(marketIndex, month, campaignId);
      return (await api(role, "post", `${employeeRoot}/targets/${row.id}/start`).send({ expectedRevision: row.revision, followUp: row.completedThisMonth,
        mode: "manual", clientSubmissionToken: randomUUID() }).expect(201)).body;
    };
    const submit = async (visitId: string, date: string, hour: number, role: "sm" | "second" = "sm") => {
      const path = `${employeeRoot}/visits/${visitId}`, payload = (await api(role, "get", path).expect(200)).body;
      const q = payload.sections[0].questions[0];
      if (!payload.answers[q.id]) await api(role, "put", `${path}/answers/${q.id}`).send({ answer: { kind: "choice", optionCode: q.options[0].code },
        expectedAnswerVersion: 0, clientMutationToken: randomUUID() }).expect(200);
      return api(role, "post", `${path}/submit`).send({ visitStartedAt: `${date}T${String(hour).padStart(2, "0")}:00:00Z`,
        visitCompletedAt: `${date}T${String(hour).padStart(2, "0")}:15:00Z`, clientMutationToken: randomUUID() }).expect(200);
    };
    const invalidate = async (submissionId: string, role: "sm" | "second" = "sm") => {
      const pending = (await api(role, "post", `/sm/activity/submissions/${submissionId}/delete-requests`).send({
        reason: "Synthetic reviewed withdrawal", clientRequestToken: randomUUID() }).expect(201)).body.request;
      await api("admin", "post", `/admin/sm-activity/submission-delete-requests/${pending.id}/approve`).send({ adminNote: "Synthetic review" }).expect(200);
    };
    const first = await start(0, "2026-11-01");
    const path = `${employeeRoot}/visits/${first.visitId}`, payload = (await api("sm", "get", path).expect(200)).body;
    const photo = payload.sections[0].questions[1];
    const { answerId } = (await api("sm", "post", `${path}/photos/initialize`).send({ submissionQuestionId: photo.id }).expect(200)).body;
    const { upload } = (await api("sm", "post", `${path}/photos/presign`).send({ answerId, extension: "png" }).expect(200)).body;
    const bytes = syntheticShelfPhoto(true); storage.put(upload.path, bytes);
    const { fileIds } = (await api("sm", "post", `${path}/photos/commit`).send({ answerId, photos: [{ storageBucket: upload.bucket,
      storagePath: upload.path, originalFileName: "Synthetic.png", mimeType: "image/png", byteSize: bytes.length, widthPx: 640, heightPx: 480 }] }).expect(200)).body;
    await submit(first.visitId, "2026-11-24", 8);
    const draft = await start(2, "2026-11-01");
    const invalid = await start(3, "2026-11-01"); await submit(invalid.visitId, "2026-11-24", 9); await invalidate(invalid.submissionId);
    const cancelled = await start(4, "2026-11-01");
    await api("sm", "delete", `${employeeRoot}/visits/${cancelled.visitId}`).send({ confirmation: "SOFT_DELETE_SM_VISIT" }).expect(200);
    now = "2026-12-01T12:00:00Z";
    return { ...f, api, secondSm, campaign, otherCampaign, markets, root, employeeRoot, storage, first, draft, fileId: fileIds[0],
      targets, target, start, submit, invalidate, setNow: (value: string) => { now = value; } };
  } catch (error) { await f.pg.close(); throw error; }
}
