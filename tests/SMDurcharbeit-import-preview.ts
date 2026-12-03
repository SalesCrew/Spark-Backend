import express from "express";
import { createHash, randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import request from "supertest";
import { createSMDurcharbeitFixture } from "./SMDurcharbeit-fixture.js";

// Tourimport browser preview. Disposable PGlite database with synthetic people, markets and campaigns only.
// No dotenv, application entry point, production client or scheduled job is loaded.
let now = process.env.SYNTHETIC_NOW ?? "2026-12-03T10:00:00Z";
class Clock extends Date {
  constructor(value?: string | number | Date) { super(value === undefined ? now : value instanceof Date ? value.getTime() : value); }
  static now() { return Date.parse(now); }
}
const people = {
  doris: { id: randomUUID(), token: "synthetic-doris", firstName: "Doris", lastName: "Probefeld" },
  andreas: { id: randomUUID(), token: "synthetic-andreas", firstName: "Andreas", lastName: "Probefeld" },
  max: { id: randomUUID(), token: "synthetic-max", firstName: "Max", lastName: "Synthober" },
  eva: { id: randomUUID(), token: "synthetic-eva", firstName: "Eva", lastName: "Steinmaßl" },
};
const f = await createSMDurcharbeitFixture({ clock: Clock as typeof Date, additionalSmUsers: Object.values(people).map(({ id, token }) => ({ id, token })) });
for (const person of Object.values(people)) {
  await f.pg.query("update users set first_name=$2,last_name=$3,email=$4 where id=$1", [person.id, person.firstName, person.lastName, `${person.token}@preview.test`]);
}
const api = (method: "get" | "post" | "put" | "patch", path: string, token = "synthetic-sm-admin") => request(f.app)[method](path).auth(token, { type: "bearer" });

// Registry markets mimic real-list irregularities: missing names, uppercase, "Str." variants, twins and a closed market.
type Seed = { key: string; name: string; chain: string; address: string; postalCode: string; city: string; region: string; owner: string; source?: Partial<Record<"Vertriebstyp" | "FirmaBetrieb" | "Strasse" | "Plz" | "Ort", string>> };
const seeds: Seed[] = [
  { key: "spar-probegasse", name: "SPAR M Synthetikstadt, Probegasse", chain: "SPAR Supermarkt", address: "Probegasse 39", postalCode: "1010", city: "Wien", region: "Ost", owner: f.employee,
    source: { Vertriebstyp: "SPAR Supermarkt", FirmaBetrieb: "SPAR M Synthetikstadt, Probegasse", Strasse: "Probegasse 39", Plz: "1010", Ort: "Wien" } },
  { key: "billa-teststrasse", name: "BILLA · TESTSTRASSE 1", chain: "BILLA", address: "Teststraße 1", postalCode: "1010", city: "Wien", region: "Ost", owner: f.employee },
  { key: "billaplus-musterweg", name: "BILLA PLUS · MUSTERWEG 4", chain: "BILLA PLUS", address: "Musterweg 4", postalCode: "1030", city: "Wien", region: "Ost", owner: f.employee },
  { key: "billa-twin-1", name: "BILLA · ZWILLINGSWEG 18A", chain: "BILLA", address: "ZWILLINGSWEG 18A", postalCode: "1220", city: "WIEN", region: "Ost", owner: people.max.id },
  { key: "billa-twin-2", name: "BILLA · ZWILLINGSWEG 18A (Filiale 2)", chain: "BILLA", address: "ZWILLINGSWEG 18A", postalCode: "1220", city: "WIEN", region: "Ost", owner: people.max.id },
  { key: "spar-ruhedorf", name: "SPAR SM Ruhedorf", chain: "SPAR Supermarkt", address: "Ruheplatz 4", postalCode: "4111", city: "Ruhedorf", region: "Nord", owner: people.eva.id },
  { key: "spar-nummernhausen", name: "SPAR SM Nummernhausen", chain: "SPAR Supermarkt", address: "Hauptplatz 2", postalCode: "5020", city: "Salzburg", region: "West", owner: people.eva.id },
  { key: "eurospar-graz", name: "EUROSPAR Graz Synthetikweg", chain: "EUROSPAR", address: "Synthetikweg 7", postalCode: "8010", city: "Graz", region: "Süd", owner: people.eva.id },
  { key: "mpreis-innsbruck", name: "MPREIS Probeweg", chain: "MPREIS", address: "Probeweg 12", postalCode: "6020", city: "Innsbruck", region: "West", owner: people.max.id },
  { key: "billa-beispielgasse", name: "BILLA · BEISPIELGASSE 5", chain: "BILLA", address: "Beispielgasse 5", postalCode: "1100", city: "Wien", region: "Ost", owner: f.employee },
  { key: "adeg-dorfplatz", name: "ADEG Dorfplatz", chain: "ADEG", address: "Dorfplatz 1", postalCode: "3100", city: "St. Pölten", region: "Nord", owner: people.max.id },
  { key: "billa-ringstrasse", name: "BILLA · RINGSTRASSE 22", chain: "BILLA", address: "Ringstraße 22", postalCode: "2700", city: "Wiener Neustadt", region: "Ost", owner: f.employee },
  { key: "billaplus-villach", name: "BILLA PLUS Villach Ersatzallee", chain: "BILLA PLUS", address: "Ersatzallee 3", postalCode: "9500", city: "Villach", region: "Süd", owner: people.eva.id },
];
const ids = Object.fromEntries(seeds.map(seed => [seed.key, randomUUID()])) as Record<string, string>;
await f.database.insert(f.schema.smMarkets).values(seeds.map(seed => ({ id: ids[seed.key]!, name: seed.name, chain: seed.chain, address: seed.address, postalCode: seed.postalCode, city: seed.city, region: seed.region })));
await f.database.insert(f.schema.smSMDurcharbeitMarkets).values(seeds.map(seed => ({
  smMarketId: ids[seed.key]!, SMDurcharbeitSmUserId: seed.owner, SMDurcharbeitVerplanung: "Synthetische Registry",
  SMDurcharbeitVertriebstyp: seed.source?.Vertriebstyp ?? null, SMDurcharbeitFirmaBetrieb: seed.source?.FirmaBetrieb ?? null,
  SMDurcharbeitStrasse: seed.source?.Strasse ?? null, SMDurcharbeitPlz: seed.source?.Plz ?? null, SMDurcharbeitOrt: seed.source?.Ort ?? null,
})));

const module = (await api("post", "/admin/sm-questionnaires/modules?scope=SMDurcharbeit").send({ id: `new-${randomUUID()}`, name: "Synthetische Durcharbeit", description: "", questions: [{ id: `new-${randomUUID()}`, type: "yesno", text: "Platzierung vorhanden?", required: true, options: ["Ja", "Nein"], config: {}, rules: [] }] }).expect(201)).body.module;
const form = (await api("post", "/admin/sm-questionnaires/questionnaires?scope=SMDurcharbeit").send({ id: `new-${randomUUID()}`, name: "Synthetische Durcharbeit Q1", description: "", status: "active", moduleIds: [module.id] }).expect(201)).body.questionnaire;
const [version] = await f.database.select().from(f.schema.smQuestionnaireVersions).where(eq(f.schema.smQuestionnaireVersions.questionnaireTemplateId, form.id));

// The running campaign, created the old way from the registry and already visited in December.
const root = "/admin/sm-smdurcharbeit-campaigns";
const legacyMarkets = ["spar-probegasse", "billa-teststrasse", "billaplus-musterweg", "billa-beispielgasse", "billa-ringstrasse", "eurospar-graz"].map(key => ids[key]!);
const legacy = (await api("post", root).send({ name: "Durcharbeit Q4 2026 (laufend)", startDate: "2026-11-01", endDate: "2027-01-31", questionnaireVersionId: version!.id, rosterDraft: legacyMarkets.map(smMarketId => ({ smMarketId })) }).expect(201)).body.campaign;
await api("post", `${root}/${legacy.id}/publish`).send({ expectedRevision: 1, previewToken: (await api("get", `${root}/${legacy.id}/preview`).expect(200)).body.previewToken }).expect(200);
const december = (await api("get", `${root}/${legacy.id}/targets?month=2026-12-01`).expect(200)).body.targets as any[];
const visited = december.find(row => row.market.id === ids["spar-probegasse"]);
const started = (await api("post", `/sm/smdurcharbeit/targets/${visited.id}/start`, "synthetic-sm").send({ expectedRevision: visited.revision, followUp: false, mode: "manual", clientSubmissionToken: randomUUID() }).expect(201)).body;
const visitPath = `/sm/smdurcharbeit/visits/${started.visitId}`;
const question = (await api("get", visitPath, "synthetic-sm").expect(200)).body.sections[0].questions[0];
await api("put", `${visitPath}/answers/${question.id}`, "synthetic-sm").send({ answer: { kind: "choice", optionCode: question.options[0].code }, expectedAnswerVersion: 0, clientMutationToken: randomUUID() }).expect(200);
await api("post", `${visitPath}/submit`, "synthetic-sm").send({ visitStartedAt: "2026-12-02T08:00:00Z", visitCompletedAt: "2026-12-02T08:20:00Z", clientMutationToken: randomUUID() }).expect(200);

// Everything that must survive the switch to imported campaigns unchanged.
const rows = async (table: string) => (await f.pg.query(`select row_to_json(t) as row from ${table} t`)).rows.map(row => JSON.stringify(row)).sort();
const digest = async (tables: string[]) => createHash("sha256").update(JSON.stringify(await Promise.all(tables.map(rows)))).digest("hex");
const historyTables = ["sm_smdurcharbeit_visits", "sm_questionnaire_submissions", "sm_questionnaire_submission_questions", "sm_question_answers"];
const registryTables = ["sm_markets", "sm_smdurcharbeit_markets"];
const legacyTargets = async () => createHash("sha256").update(JSON.stringify(await Promise.all(["2026-11-01", "2026-12-01"].map(async month =>
  (await api("get", `${root}/${legacy.id}/targets?month=${month}`).expect(200)).body.targets.map((row: any) => [row.market.id, row.smUserId, row.completed, row.status]))))).digest("hex");
const original = { history: await digest(historyTables), registry: await digest(registryTables), legacyTargets: await legacyTargets() };

const app = express(); app.use(express.json({ limit: "10mb" }));
app.use((req, res, next) => {
  res.setHeader("Access-Control-Allow-Origin", "http://127.0.0.1:3037");
  res.setHeader("Access-Control-Allow-Headers", "Authorization, Content-Type, x-coke-spark-page-key");
  res.setHeader("Access-Control-Allow-Methods", "GET, POST, PUT, PATCH, DELETE, OPTIONS");
  if (req.method === "OPTIONS") { res.sendStatus(204); return; } next();
});
const identities = {
  "synthetic-sm-admin": { id: f.admin, role: "sm_admin", email: "sm-admin@preview.test", firstName: "Vorschau", lastName: "Admin", isActive: true },
  "synthetic-sm": { id: f.employee, role: "sm", email: "sm@preview.test", firstName: "Local", lastName: "SM", isActive: true },
  ...Object.fromEntries(Object.values(people).map(person => [person.token, { id: person.id, role: "sm", email: `${person.token}@preview.test`, firstName: person.firstName, lastName: person.lastName, isActive: true }])),
} as Record<string, { id: string; role: string; email: string; firstName: string; lastName: string; isActive: boolean }>;
const session = (token: string) => ({ user: identities[token], session: { accessToken: token, refreshToken: token, expiresAt: Math.floor(Date.now() / 1000) + 86400 } });
app.post("/auth/login", (req, res) => {
  const token = Object.keys(identities).find(key => identities[key]!.email === req.body.email);
  if (!token || req.body.password !== "preview") { res.sendStatus(401); return; }
  res.json(session(token));
});
app.post("/auth/refresh", (req, res) => { if (!identities[req.body.refreshToken]) { res.sendStatus(401); return; } res.json(session(req.body.refreshToken)); });
app.get("/auth/me", (req, res) => {
  const token = req.header("authorization")?.replace(/^Bearer /, "") ?? "";
  if (!identities[token]) { res.sendStatus(401); return; }
  res.json({ user: identities[token] });
});
app.get("/employee-agreement/current", (_req, res) => res.json({ accepted: true, agreement: { key: "synthetic", version: "synthetic", title: "Synthetische Vereinbarung", hash: "synthetic", effectiveDate: "2026-10-01", sections: [] }, acceptance: { acceptedAt: "2026-10-01T00:00:00Z" } }));
app.get("/__synthetic/status", async (_req, res) => res.json({
  kind: "sm-da-campaign-import-disposable", now, legacyCampaignId: legacy.id, people: Object.fromEntries(Object.entries(people).map(([key, person]) => [key, person.id])), employee: f.employee, markets: ids,
  historyUnchanged: (await digest(historyTables)) === original.history,
  registryUnchanged: (await digest(registryTables)) === original.registry,
  legacyTargetsUnchanged: (await legacyTargets()) === original.legacyTargets,
}));
// Only the disposable clock moves; used to check that a campaign is inactive after its end date.
app.post("/__synthetic/clock", (req, res) => {
  if (typeof req.body.now !== "string" || Number.isNaN(Date.parse(req.body.now))) { res.sendStatus(400); return; }
  now = req.body.now; res.json({ now });
});
let kurtiLayout: unknown = null;
app.get("/admin/kurti/layout", (_req, res) => res.json({ layout: kurtiLayout }));
app.put("/admin/kurti/layout", (req, res) => { kurtiLayout = { ...req.body, updatedAt: new Date().toISOString() }; res.json({ layout: kurtiLayout }); });
app.post("/telemetry/events", (_req, res) => res.sendStatus(204));
app.get("/sm/settings/text-scale", (_req, res) => res.json({ textScalePercent: 0, updatedAt: null }));
app.use(f.app);
const server = app.listen(4037, "127.0.0.1", () => console.log("Durcharbeit Tourimport preview · disposable synthetic data · 127.0.0.1:4037"));
for (const signal of ["SIGINT", "SIGTERM"] as const) process.once(signal, () => server.close(() => { void f.pg.close().then(() => process.exit(0)); }));
