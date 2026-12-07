import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import request from "supertest";
import { createSMDurcharbeitFixture } from "./SMDurcharbeit-fixture.js";

/**
 * Synthetic reproduction of the 07.12.2026 incident through real routes; no environment or production I/O.
 * SPAR Tour 2 (19.11.–04.12.) is fully visited in November, SPAR Tour 3 (07.12.–23.12.) covers the same markets,
 * and a REWE tour (14.12.–30.12.) overlaps Tour 3 with other markets. The clock stands at 01.12. afterwards.
 */
export async function createSMDurcharbeitRunningToursFixture() {
  let now = "2026-11-19T08:00:00Z";
  class Clock extends Date {
    constructor(value?: string | number | Date) { super(value === undefined ? now : value instanceof Date ? value.getTime() : value); }
    static now() { return Date.parse(now); }
  }
  const f = await createSMDurcharbeitFixture({ clock: Clock as typeof Date });
  const api = (role: "admin" | "sm", method: "get" | "post" | "put", path: string) =>
    request(f.app)[method](path).auth(role === "admin" ? "synthetic-sm-admin" : "synthetic-sm", { type: "bearer" });
  const root = "/admin/sm-smdurcharbeit-campaigns", employeeRoot = "/sm/smdurcharbeit";
  try {
    const spar = Array.from({ length: 4 }, () => randomUUID()), rewe = Array.from({ length: 2 }, () => randomUUID());
    await f.database.insert(f.schema.smMarkets).values([...spar, ...rewe].map((id, i) => ({ id, internalMarketId: `SYNTHETIC-RUNNING-${i}`,
      name: i < spar.length ? `SPAR · Synthetisch ${i + 1}` : `BILLA · Synthetisch ${i + 1}`, chain: i < spar.length ? "Spar" : "Billa",
      address: `Beispielgasse ${i + 1}`, postalCode: "1010", city: "Wien", region: "Ost" })));
    await f.database.insert(f.schema.smSMDurcharbeitMarkets).values([...spar, ...rewe].map(smMarketId => ({ smMarketId, SMDurcharbeitSmUserId: f.employee, SMDurcharbeitVerplanung: "Local SM" })));
    const module = (await api("admin", "post", "/admin/sm-questionnaires/modules?scope=SMDurcharbeit").send({ id: `new-${randomUUID()}`, name: "Synthetisch", description: "",
      questions: [{ id: `new-${randomUUID()}`, text: "Ware vorhanden?", type: "yesno", required: true, options: ["Ja", "Nein"], config: {}, rules: [] }] }).expect(201)).body.module;
    const form = (await api("admin", "post", "/admin/sm-questionnaires/questionnaires?scope=SMDurcharbeit").send({ id: `new-${randomUUID()}`,
      name: "Durcharbeit · Synthetisch", description: "", status: "active", moduleIds: [module.id] }).expect(201)).body.questionnaire;
    const [version] = await f.database.select().from(f.schema.smQuestionnaireVersions).where(eq(f.schema.smQuestionnaireVersions.questionnaireTemplateId, form.id));
    const publish = async (name: string, startDate: string, endDate: string, markets: string[]) => {
      const campaign = (await api("admin", "post", root).send({ name, startDate, endDate, questionnaireVersionId: version!.id,
        rosterDraft: markets.map(smMarketId => ({ smMarketId })) }).expect(201)).body.campaign;
      const preview = (await api("admin", "get", `${root}/${campaign.id}/preview`).expect(200)).body;
      await api("admin", "post", `${root}/${campaign.id}/publish`).send({ expectedRevision: campaign.revision, previewToken: preview.previewToken, confirmOverlap: true }).expect(200);
      return campaign as { id: string };
    };
    const visit = async (target: { id: string; revision: number }, day: string, hour: number) => {
      const started = (await api("sm", "post", `${employeeRoot}/targets/${target.id}/start`).send({ expectedRevision: target.revision, followUp: false, mode: "manual", clientSubmissionToken: randomUUID() }).expect(201)).body;
      const path = `${employeeRoot}/visits/${started.visitId}`, payload = (await api("sm", "get", path).expect(200)).body, q = payload.sections[0].questions[0];
      await api("sm", "put", `${path}/answers/${q.id}`).send({ answer: { kind: "choice", optionCode: q.options[0].code }, expectedAnswerVersion: 0, clientMutationToken: randomUUID() }).expect(200);
      const at = `${day}T${String(hour).padStart(2, "0")}`;
      await api("sm", "post", `${path}/submit`).send({ visitStartedAt: `${at}:00:00Z`, visitCompletedAt: `${at}:15:00Z`, clientMutationToken: randomUUID() }).expect(200);
    };
    const sm = async (month?: string) => (await api("sm", "get", `${employeeRoot}/targets${month ? `?month=${month}` : ""}`).expect(200)).body;
    const adminSummary = async (campaignId: string, month: string) => (await api("admin", "get", `${root}/${campaignId}/targets?month=${month}`).expect(200)).body.summary;

    const tour2 = await publish("SPAR DA Tour 2", "2026-11-19", "2026-12-04", spar);
    now = "2026-11-24T07:00:00Z";
    let hour = 7;
    for (const target of (await sm()).targets) await visit(target, "2026-11-24", ++hour);
    now = "2026-12-01T08:00:00Z";
    const tour3 = await publish("SPAR DA Tour 3", "2026-12-07", "2026-12-23", spar);
    const reweTour = await publish("REWE DA Tour 3", "2026-12-14", "2026-12-30", rewe);
    return { ...f, api, sm, visit, adminSummary, tour2, tour3, reweTour, spar, rewe,
      setNow: (value: string) => { now = value; }, getNow: () => now };
  } catch (error) { await f.pg.close(); throw error; }
}
