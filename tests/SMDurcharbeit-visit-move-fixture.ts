import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import request from "supertest";
import { createSMDurcharbeitFixture } from "./SMDurcharbeit-fixture.js";
import { createSyntheticPhotoStorage, syntheticShelfPhoto } from "./synthetic-photo-storage.js";

/**
 * Synthetic case from the 24.11.2026 meeting: an SM visits one BILLA market but records it at another one.
 * Real routes on a disposable PGlite database with loopback photo storage; no environment or production I/O.
 * Alex Sommer records the visit at "Gewerbepark" although Alex was at "Hauptplatz". "Kirchengasse" is genuinely done,
 * "Bahnhof" is planned for Bea Winter, and a second campaign exists to prove moves never leave their campaign month.
 */
export async function createSMDurcharbeitVisitMoveFixture(options: { photoOrigin?: string } = {}) {
  let now = "2026-12-01T08:00:00Z";
  class Clock extends Date {
    constructor(value?: string | number | Date) { super(value === undefined ? now : value instanceof Date ? value.getTime() : value); }
    static now() { return Date.parse(now); }
  }
  const second = randomUUID();
  const photos = createSyntheticPhotoStorage(options.photoOrigin ?? "http://127.0.0.1:4038");
  const f = await createSMDurcharbeitFixture({ clock: Clock as typeof Date, photoStorage: photos.storage, additionalSmUsers: [{ id: second, token: "synthetic-second-sm" }] });
  try {
    for (const [id, firstName, lastName] of [[f.employee, "Alex", "Sommer"], [second, "Bea", "Winter"]] as const) {
      await f.database.update(f.schema.users).set({ firstName, lastName }).where(eq(f.schema.users.id, id));
    }
    const api = (token: string, method: "get" | "post" | "put" | "patch", path: string) => request(f.app)[method](path).auth(token, { type: "bearer" });
    const admin = (method: "get" | "post" | "put" | "patch", path: string) => api("synthetic-sm-admin", method, path);
    const sm = (method: "get" | "post" | "put" | "patch", path: string, token = "synthetic-sm") => api(token, method, path);
    const root = "/admin/sm-smdurcharbeit-campaigns";

    const names = ["Gewerbepark", "Hauptplatz", "Kirchengasse", "Bahnhof", "Spar Vorschau"];
    const ids = Object.fromEntries(names.map(name => [name, randomUUID()])) as Record<string, string>;
    await f.database.insert(f.schema.smMarkets).values(names.map((name, index) => ({ id: ids[name]!, internalMarketId: `SYNTHETIC-MOVE-${index + 1}`,
      name: name === "Spar Vorschau" ? "SPAR · Vorschau Markt" : `BILLA · Vorschau ${name}`, chain: name === "Spar Vorschau" ? "Spar" : "Billa",
      address: `Vorschauweg ${index + 1}`, postalCode: "1010", city: "Vorschaustadt", region: "Ost" })));
    await f.database.insert(f.schema.smSMDurcharbeitMarkets).values(names.map(name => ({ smMarketId: ids[name]!,
      SMDurcharbeitSmUserId: name === "Bahnhof" ? second : f.employee, SMDurcharbeitVerplanung: name === "Bahnhof" ? "Bea Winter" : "Alex Sommer" })));

    const module = (await admin("post", "/admin/sm-questionnaires/modules?scope=SMDurcharbeit").send({ id: `new-${randomUUID()}`, name: "Vorschau · Durcharbeit", description: "Synthetische Marktkorrektur", questions: [
      { id: "done", type: "yesno", text: "Durcharbeit durchgeführt?", required: true, options: ["Ja", "Nein"], config: {}, rules: [] },
      { id: "photo", type: "photo", text: "Platzierung fotografieren", required: false, options: [], config: {}, rules: [] },
      { id: "note", type: "text", text: "Anmerkung", required: false, options: [], config: {}, rules: [] },
    ] }).expect(201)).body.module;
    const form = (await admin("post", "/admin/sm-questionnaires/questionnaires?scope=SMDurcharbeit").send({ id: `new-${randomUUID()}`, name: "Vorschau · Durcharbeit", description: "", status: "active", moduleIds: [module.id] }).expect(201)).body.questionnaire;
    const [version] = await f.database.select().from(f.schema.smQuestionnaireVersions).where(eq(f.schema.smQuestionnaireVersions.questionnaireTemplateId, form.id));
    const publish = async (name: string, markets: string[]) => {
      const created = (await admin("post", root).send({ name, startDate: "2026-12-01", endDate: "2026-12-23", questionnaireVersionId: version!.id,
        rosterDraft: markets.map(smMarketId => ({ smMarketId })) }).expect(201)).body.campaign;
      const preview = (await admin("get", `${root}/${created.id}/preview`).expect(200)).body;
      await admin("post", `${root}/${created.id}/publish`).send({ expectedRevision: created.revision, previewToken: preview.previewToken, confirmOverlap: true }).expect(200);
      return created as { id: string; name: string };
    };
    const campaign = await publish("BILLA DA Vorschau-Tour", ["Gewerbepark", "Hauptplatz", "Kirchengasse", "Bahnhof"].map(name => ids[name]!));
    const otherCampaign = await publish("SPAR DA Vorschau-Tour", [ids["Spar Vorschau"]!]);

    const targets = async (campaignId = campaign.id, month = "2026-12-01") => (await admin("get", `${root}/${campaignId}/targets?month=${month}`).expect(200)).body as { targets: Array<Record<string, any>>; summary: Record<string, number> };
    const target = async (name: string, campaignId = campaign.id) => (await targets(campaignId)).targets.find(row => row.market.id === ids[name])!;
    const smTargets = async (token = "synthetic-sm") => (await sm("get", "/sm/smdurcharbeit/targets", token).expect(200)).body.targets as Array<Record<string, any>>;
    /** A complete SM visit through the real routes: answer, photo upload, note and submit. */
    async function complete(name: string, day: string, hour: number, note: string, token = "synthetic-sm") {
      const row = (await smTargets(token)).find(entry => entry.market.id === ids[name])!;
      const opened = (await sm("post", `/sm/smdurcharbeit/targets/${row.id}/start`, token).send({ expectedRevision: row.revision, followUp: false, mode: "manual", clientSubmissionToken: randomUUID() }).expect(201)).body;
      const path = `/sm/smdurcharbeit/visits/${opened.visitId}`, payload = (await sm("get", path, token).expect(200)).body;
      const [done, photo, text] = payload.sections[0].questions;
      await sm("put", `${path}/answers/${done.id}`, token).send({ answer: { kind: "choice", optionCode: done.options[0].code }, expectedAnswerVersion: 0, clientMutationToken: randomUUID() }).expect(200);
      await sm("put", `${path}/answers/${text.id}`, token).send({ answer: { kind: "text", value: note }, expectedAnswerVersion: 0, clientMutationToken: randomUUID() }).expect(200);
      const { answerId } = (await sm("post", `${path}/photos/initialize`, token).send({ submissionQuestionId: photo.id }).expect(200)).body;
      const { upload } = (await sm("post", `${path}/photos/presign`, token).send({ answerId, extension: "png" }).expect(200)).body;
      const bytes = syntheticShelfPhoto(true); photos.put(upload.path, bytes);
      await sm("post", `${path}/photos/commit`, token).send({ answerId, photos: [{ storageBucket: upload.bucket, storagePath: upload.path, originalFileName: "Vorschau.png", mimeType: "image/png", byteSize: bytes.length, widthPx: 640, heightPx: 480 }] }).expect(200);
      const at = `${day}T${String(hour).padStart(2, "0")}`;
      await sm("post", `${path}/submit`, token).send({ visitStartedAt: `${at}:00:00Z`, visitCompletedAt: `${at}:25:00Z`, clientMutationToken: randomUUID() }).expect(200);
      return { ...opened, photoPath: upload.path as string };
    }
    const preview = (from: Record<string, any>, to: Record<string, any>) => admin("post", `${root}/targets/${from.id}/move-visit/preview`).send({ visitId: from.latestVisitId, destinationTargetId: to.id });
    const move = (from: Record<string, any>, to: Record<string, any>, reason = "SM war tatsächlich am anderen Markt", token = "synthetic-sm-admin") =>
      api(token, "post", `${root}/targets/${from.id}/move-visit`).send({ visitId: from.latestVisitId, destinationTargetId: to.id, expectedRevision: from.revision,
        expectedDestinationRevision: to.revision, reason, confirmation: "MOVE_SMDURCHARBEIT_VISIT" });

    now = "2026-12-03T07:00:00Z";
    const wrongVisit = await complete("Gewerbepark", "2026-12-03", 8, "Regal neu sortiert");
    await complete("Kirchengasse", "2026-12-03", 10, "Alles in Ordnung");
    now = "2026-12-07T11:00:00Z";
    return { ...f, api, adminRequest: admin, sm, root, ids, second, campaign, otherCampaign, photos, targets, target, smTargets, complete, preview, move, wrongVisit,
      setNow: (value: string) => { now = value; }, getNow: () => now };
  } catch (error) { await f.pg.close(); throw error; }
}
