import { createSmManagementRouter } from "./sm-management.js";
import { requireKundeAdminPermission } from "../lib/kunde-access.js";
import { randomUUID } from "node:crypto";
import { and, asc, desc, eq, inArray, isNull, sql } from "drizzle-orm";
import { Router, type Response } from "express";
import { z } from "zod";
import { db } from "../lib/db.js";
import { requireAuth, type AuthedRequest } from "../middleware/auth.js";
import { smSMDurcharbeitCampaigns as campaigns, smSMDurcharbeitCampaignMarkets as members,
  smSMDurcharbeitPeriods as periods, smSMDurcharbeitTargets as targets, smSMDurcharbeitOwnerRevisions as owners,
  smSMDurcharbeitVisits as visits, smSMDurcharbeitEvents as events, smQuestionnaireSubmissions as submissions,
  smMarkets, smSMDurcharbeitMarkets, smQuestionnaireVersions, smQuestionnaireTemplates, users } from "../lib/schema.js";
import { SMDurcharbeitCampaignError, SMDurcharbeitToday, SMDurcharbeitMonth, SMDurcharbeitMonths, SMDurcharbeitEvent, SMDurcharbeitCampaignRunningOn,
  SMDurcharbeitPublicationPreview, publishSMDurcharbeitCampaign, listSMDurcharbeitTargets, loadSMDurcharbeitTarget,
  assertSMDurcharbeitAvailable, assertSMDurcharbeitEmployeeVisible, loadSMDurcharbeitVersion, editSMDurcharbeitTarget, changeSMDurcharbeitMonthOwner, resolveSMDurcharbeitRoster, SMDurcharbeitEffectiveOwner, SMDurcharbeitMarketDefault } from "../sm-SMDurcharbeit-campaign.shared.js";
import { initializeSMDurcharbeitVisit, cancelSMDurcharbeitDraft, cleanupSMDurcharbeitDraftPhotos } from "./sm-visits.js";
import { isIsoDate } from "../sm-planning.shared.js";
import { lockSmPlanning } from "../sm-planning-lock.js";
import { activateSMDurcharbeitQuestionnaire } from "../sm-SMDurcharbeit-campaign.shared.js";
import { loadSMDurcharbeitReport } from "../sm-SMDurcharbeit-report.shared.js";
import { applySMDurcharbeitMarketEdit, previewSMDurcharbeitMarketEdit } from "../sm-SMDurcharbeit-market-edit.shared.js";
import { applySMDurcharbeitCampaignOwners, previewSMDurcharbeitCampaignOwners } from "../sm-SMDurcharbeit-owner-bulk.shared.js";
import { applySMDurcharbeitQuestionnaireUpdate, previewSMDurcharbeitQuestionnaireUpdate } from "../sm-SMDurcharbeit-questionnaire-update.shared.js";
import { SMDurcharbeitExportSchema, SMDurcharbeitExportOptions, SMDurcharbeitExportPreview, SMDurcharbeitExportReport } from "../sm-SMDurcharbeit-export.shared.js";
import { SmManagementError } from "../sm-management.js";
import { moveSMDurcharbeitVisit, previewSMDurcharbeitVisitMove } from "../sm-SMDurcharbeit-visit-move.shared.js";

const date = z.string().refine(isIsoDate, "Ungültiges Datum.");
const uuid = z.string().uuid();
const ownerBulkSchema = z.object({ expectedRevision: z.number().int().positive(), month: date,
  SMDurcharbeitSmUserId: uuid, sourceSmUserId: uuid.optional(), reason: z.string().trim().min(3).max(1000),
  marketIds: z.array(uuid).min(1).max(5000).refine(ids => new Set(ids).size === ids.length, "Märkte dürfen nur einmal ausgewählt werden.") }).strict();
const roster = z.array(z.object({ smMarketId: uuid, smUserId: uuid.nullable().optional(), sourcePerson: z.string().trim().max(300).nullable().optional() }).strict()).max(5000)
  .refine(rows => new Set(rows.map(row => row.smMarketId)).size === rows.length, "Märkte dürfen nur einmal ausgewählt werden.");
// rosterSource "import": the reviewed tour list brings its own SM per market for this campaign only.
const draftFields = { name: z.string().trim().min(1).max(200), startDate: date, endDate: date,
  questionnaireVersionId: uuid, rosterDraft: roster, rosterSource: z.enum(["registry", "import"]).optional() };
const validWindow = (input: { startDate: string; endDate: string }) => input.endDate >= input.startDate;
const draftSchema = z.object(draftFields).strict().refine(validWindow, "Das Enddatum liegt vor dem Beginn.");
const updateSchema = z.object({ ...draftFields, expectedRevision: z.number().int().positive() }).strict().refine(validWindow, "Das Enddatum liegt vor dem Beginn.");
const marketEditSchema = z.object({ expectedRevision: z.number().int().positive(), month: date, scope: z.enum(["month", "future"]),
  reason: z.string().trim().min(3).max(1000), roster: z.array(z.object({ smMarketId: uuid, smUserId: uuid.optional() }).strict()).max(5000)
    .refine(rows => new Set(rows.map(row => row.smMarketId)).size === rows.length, "Märkte dürfen nur einmal ausgewählt werden.") }).strict();
const startSchema = z.object({ expectedRevision: z.number().int().positive(), followUp: z.boolean(), mode: z.enum(["timer", "manual"]),
  travelMinutes: z.number().int().min(0).max(1440).nullable().optional(), clientSubmissionToken: z.string().trim().min(8).max(300) }).strict();
function id(req: AuthedRequest, key: string) { return uuid.parse(req.params[key]); }
function actor(req: AuthedRequest) { if (!req.authUser) throw new SMDurcharbeitCampaignError(401, "auth_required", "Anmeldung erforderlich."); return req.authUser.appUserId; }
function errorResponse(error: unknown, res: Response) {
  if (error instanceof z.ZodError) { res.status(400).json({ error: "Bitte die Eingaben prüfen.", code: "smdurcharbeit_input_invalid", details: { issues: error.issues } }); return true; }
  if (error instanceof SMDurcharbeitCampaignError) { res.status(error.statusCode).json({ error: error.message, code: error.code }); return true; }
  if (error instanceof SmManagementError) { res.status(error.status).json({ error: error.message, code: error.code }); return true; }
  return false;
}
async function lockedCampaign(tx: Parameters<Parameters<typeof db.transaction>[0]>[0], campaignId: string, revision: number) {
  const [campaign] = await tx.select().from(campaigns).where(eq(campaigns.id, campaignId)).limit(1).for("update");
  if (!campaign) throw new SMDurcharbeitCampaignError(404, "smdurcharbeit_campaign_missing", "Kampagne nicht gefunden.");
  if (campaign.revision !== revision) throw new SMDurcharbeitCampaignError(409, "smdurcharbeit_campaign_stale", "Die Kampagne wurde geändert. Bitte neu laden.");
  return campaign;
}

export const adminSMDurcharbeitCampaignsRouter = Router();
adminSMDurcharbeitCampaignsRouter.use(requireAuth(["admin", "sm_admin", "kunde"]));
adminSMDurcharbeitCampaignsRouter.use(requireKundeAdminPermission);
for (const mode of ["options", "preview", "report"] as const) {
  adminSMDurcharbeitCampaignsRouter.get(`/export/${mode}`, async (req, res, next) => {
    res.setHeader("Cache-Control", "private, no-store");
    try {
      const input = SMDurcharbeitExportSchema.parse(req.query);
      if (mode === "options") z.object({}).strict().parse(req.query);
      const result = await db.transaction(async tx => {
        await tx.execute(sql`set local statement_timeout = '20s'`);
        return mode === "options" ? SMDurcharbeitExportOptions(tx)
          : mode === "preview" ? SMDurcharbeitExportPreview(tx, input) : SMDurcharbeitExportReport(tx, input);
      }, { isolationLevel: "repeatable read", accessMode: "read only" });
      res.json(result);
    } catch (error) { if (!errorResponse(error, res)) next(error); }
  });
}
adminSMDurcharbeitCampaignsRouter.use("/:campaignId/review/:reviewMonth", createSmManagementRouter(true));
adminSMDurcharbeitCampaignsRouter.get("/options", async (req, res, next) => {
  try {
    const { selectedVersionId } = z.object({ selectedVersionId: uuid.optional() }).strict().parse(req.query);
    const selection = { id: smQuestionnaireVersions.id, templateId: smQuestionnaireTemplates.id, name: smQuestionnaireVersions.name, versionNumber: smQuestionnaireVersions.versionNumber,
      effectiveFrom: smQuestionnaireVersions.effectiveFrom, effectiveTo: smQuestionnaireVersions.effectiveTo, templateStatus: smQuestionnaireTemplates.status };
    const available = and(sql`${smQuestionnaireTemplates.stableCode} like ${"smdurcharbeit\\_%"} escape ${"\\"}`,
      inArray(smQuestionnaireTemplates.status, ["active", "inactive"]), eq(smQuestionnaireTemplates.isDeleted, false),
      eq(smQuestionnaireVersions.status, "published"), eq(smQuestionnaireVersions.isDeleted, false));
    const [markets, people, questionnaires] = await Promise.all([
      db.select({ id: smMarkets.id, name: smMarkets.name, address: smMarkets.address, postalCode: smMarkets.postalCode, city: smMarkets.city,
        region: smMarkets.region, chain: smMarkets.chain,
        assignedSmUserId: smSMDurcharbeitMarkets.SMDurcharbeitSmUserId,
        sourcePerson: smSMDurcharbeitMarkets.SMDurcharbeitVerplanung,
        // Original registry import fields: tour lists use the same wording, so matching compares like with like.
        sourceVertriebstyp: smSMDurcharbeitMarkets.SMDurcharbeitVertriebstyp, sourceFirmaBetrieb: smSMDurcharbeitMarkets.SMDurcharbeitFirmaBetrieb,
        sourceStrasse: smSMDurcharbeitMarkets.SMDurcharbeitStrasse, sourcePlz: smSMDurcharbeitMarkets.SMDurcharbeitPlz,
        sourceOrt: smSMDurcharbeitMarkets.SMDurcharbeitOrt, sourceEmEh: smSMDurcharbeitMarkets.SMDurcharbeitEmEh })
        .from(smSMDurcharbeitMarkets).innerJoin(smMarkets, eq(smMarkets.id, smSMDurcharbeitMarkets.smMarketId))
        .where(and(eq(smMarkets.isDeleted, false), eq(smMarkets.isActive, true))).orderBy(asc(smMarkets.name), asc(smMarkets.id)),
      db.select({ id: users.id, firstName: users.firstName, lastName: users.lastName }).from(users).where(and(eq(users.role, "sm"), eq(users.isActive, true), isNull(users.deletedAt))).orderBy(asc(users.lastName), asc(users.id)),
      db.selectDistinctOn([smQuestionnaireTemplates.id], selection)
        .from(smQuestionnaireVersions).innerJoin(smQuestionnaireTemplates, eq(smQuestionnaireTemplates.id, smQuestionnaireVersions.questionnaireTemplateId))
        .where(available).orderBy(asc(smQuestionnaireTemplates.id), desc(smQuestionnaireVersions.versionNumber)),
    ]);
    const selectedQuestionnaire = selectedVersionId ? (await db.select(selection).from(smQuestionnaireVersions)
      .innerJoin(smQuestionnaireTemplates, eq(smQuestionnaireTemplates.id, smQuestionnaireVersions.questionnaireTemplateId))
      .where(and(available, eq(smQuestionnaireVersions.id, selectedVersionId))).limit(1))[0] ?? null : null;
    res.setHeader("Cache-Control", "private, no-store");
    res.json({ markets, people, questionnaires: questionnaires.sort((a, b) => a.name.localeCompare(b.name, "de-AT") || a.templateId.localeCompare(b.templateId)), selectedQuestionnaire });
  } catch (error) { if (!errorResponse(error, res)) next(error); }
});
adminSMDurcharbeitCampaignsRouter.get("/", async (_req, res, next) => {
  try { res.json({ campaigns: await db.select().from(campaigns).orderBy(desc(campaigns.startDate), asc(campaigns.name)) }); }
  catch (error) { next(error); }
});
adminSMDurcharbeitCampaignsRouter.get("/:campaignId/questionnaire-update", async (req: AuthedRequest, res, next) => {
  try {
    const input = z.object({ month: date }).strict().parse(req.query);
    const preview = await db.transaction(tx => previewSMDurcharbeitQuestionnaireUpdate(tx, id(req, "campaignId"), input.month),
      { isolationLevel: "repeatable read", accessMode: "read only" });
    res.json(preview);
  } catch (error) { if (!errorResponse(error, res)) next(error); }
});
adminSMDurcharbeitCampaignsRouter.patch("/:campaignId/questionnaire-update", async (req: AuthedRequest, res, next) => {
  try {
    const input = z.object({ month: date, expectedRevision: z.number().int().positive(), previewToken: z.string().regex(/^[a-f0-9]{64}$/) }).strict().parse(req.body);
    res.json(await db.transaction(tx => applySMDurcharbeitQuestionnaireUpdate(tx, id(req, "campaignId"), actor(req), input)));
  } catch (error) { if (!errorResponse(error, res)) next(error); }
});
adminSMDurcharbeitCampaignsRouter.post("/", async (req: AuthedRequest, res, next) => {
  try {
    const input = draftSchema.parse(req.body); SMDurcharbeitMonths(input.startDate, input.endDate);
    const rosterSource = input.rosterSource ?? "registry";
    const created = await db.transaction(async tx => {
      await loadSMDurcharbeitVersion(tx, input.questionnaireVersionId, { allowInactiveTemplate: true });
      const rosterDraft = await resolveSMDurcharbeitRoster(tx, input.rosterDraft, rosterSource);
      const [campaign] = await tx.insert(campaigns).values({ ...input, rosterSource, rosterDraft, createdByUserId: actor(req), updatedByUserId: actor(req) }).returning();
      await SMDurcharbeitEvent(tx, { campaignId: campaign!.id, actorUserId: actor(req), action: "draft_created",
        reason: rosterSource === "import" ? "Kampagnenentwurf aus Tourimport erstellt" : "Kampagnenentwurf erstellt",
        afterState: rosterSource === "import" ? { rosterSource, marketCount: rosterDraft.length } : null });
      return campaign!;
    });
    res.status(201).json({ campaign: created });
  } catch (error) { if (!errorResponse(error, res)) next(error); }
});
adminSMDurcharbeitCampaignsRouter.patch("/:campaignId", async (req: AuthedRequest, res, next) => {
  try {
    const { expectedRevision, ...input } = updateSchema.parse(req.body); SMDurcharbeitMonths(input.startDate, input.endDate);
    const result = await db.transaction(async tx => {
      const campaign = await lockedCampaign(tx, id(req, "campaignId"), expectedRevision);
      if (campaign.status !== "draft") throw new SMDurcharbeitCampaignError(409, "smdurcharbeit_campaign_not_draft", "Veröffentlichte Kampagnen werden über ihre Monatsziele bearbeitet.");
      await loadSMDurcharbeitVersion(tx, input.questionnaireVersionId, { allowInactiveTemplate: true });
      // A draft keeps the roster source it was created with; switching would silently change who owns its markets.
      if (input.rosterSource && input.rosterSource !== campaign.rosterSource) throw new SMDurcharbeitCampaignError(409, "smdurcharbeit_roster_source_fixed", "Die SM-Quelle eines Entwurfs kann nicht gewechselt werden.");
      const rosterDraft = await resolveSMDurcharbeitRoster(tx, input.rosterDraft, campaign.rosterSource);
      const [updated] = await tx.update(campaigns).set({ ...input, rosterSource: campaign.rosterSource, rosterDraft, revision: expectedRevision + 1, updatedByUserId: actor(req), updatedAt: new Date() }).where(eq(campaigns.id, campaign.id)).returning();
      await SMDurcharbeitEvent(tx, { campaignId: campaign.id, actorUserId: actor(req), action: "draft_updated", reason: "Kampagnenentwurf bearbeitet" });
      return updated;
    }); res.json({ campaign: result });
  } catch (error) { if (!errorResponse(error, res)) next(error); }
});
adminSMDurcharbeitCampaignsRouter.get("/:campaignId/preview", async (req: AuthedRequest, res, next) => {
  try { res.json(await SMDurcharbeitPublicationPreview(db, id(req, "campaignId"))); }
  catch (error) { if (!errorResponse(error, res)) next(error); }
});
adminSMDurcharbeitCampaignsRouter.post("/:campaignId/publish", async (req: AuthedRequest, res, next) => {
  try {
    const input = z.object({ expectedRevision: z.number().int().positive(), previewToken: z.string().length(64), confirmOverlap: z.boolean().optional() }).strict().parse(req.body);
    await db.transaction(tx => publishSMDurcharbeitCampaign(tx, id(req, "campaignId"), actor(req), input)); res.json({ published: true });
  } catch (error) { if (!errorResponse(error, res)) next(error); }
});
adminSMDurcharbeitCampaignsRouter.get("/:campaignId/targets", async (req: AuthedRequest, res, next) => {
  try {
    const rows = await listSMDurcharbeitTargets(db, { campaignId: id(req, "campaignId"), month: date.parse(req.query.month ?? SMDurcharbeitMonth()) });
    res.json({ targets: rows, summary: { required: rows.filter(r => r.eligibility === "required").length,
      completed: rows.filter(r => r.eligibility === "required" && r.completed).length, waived: rows.filter(r => r.eligibility === "waived").length,
      physicalVisits: rows.reduce((sum, r) => sum + r.visitCount, 0) } });
  } catch (error) { if (!errorResponse(error, res)) next(error); }
});
adminSMDurcharbeitCampaignsRouter.get("/:campaignId/periods", async (req: AuthedRequest, res, next) => {
  try { res.json({ periods: await db.select().from(periods).where(eq(periods.campaignId, id(req, "campaignId"))).orderBy(asc(periods.month)) }); }
  catch (error) { if (!errorResponse(error, res)) next(error); }
});
adminSMDurcharbeitCampaignsRouter.post("/:campaignId/markets/preview", async (req: AuthedRequest, res, next) => {
  try {
    const input = marketEditSchema.parse(req.body);
    res.json(await db.transaction(tx => previewSMDurcharbeitMarketEdit(tx, id(req, "campaignId"), input),
      { isolationLevel: "repeatable read", accessMode: "read only" }));
  } catch (error) { if (!errorResponse(error, res)) next(error); }
});
adminSMDurcharbeitCampaignsRouter.patch("/:campaignId/markets", async (req: AuthedRequest, res, next) => {
  try {
    const input = marketEditSchema.extend({ previewToken: z.string().length(64), confirmOverlap: z.boolean().optional() }).strict().parse(req.body);
    res.json(await db.transaction(tx => applySMDurcharbeitMarketEdit(tx, id(req, "campaignId"), actor(req), input)));
  } catch (error) { if (!errorResponse(error, res)) next(error); }
});
adminSMDurcharbeitCampaignsRouter.patch("/targets/:targetId/owner", async (req: AuthedRequest, res, next) => {
  try {
    const input = z.object({ expectedRevision: z.number().int().positive(), reason: z.string().trim().min(3).max(1000), SMDurcharbeitSmUserId: uuid.nullable() }).strict().parse(req.body);
    await db.transaction(tx => changeSMDurcharbeitMonthOwner(tx, id(req, "targetId"), actor(req), input)); res.json({ updated: true });
  } catch (error) { if (!errorResponse(error, res)) next(error); }
});
adminSMDurcharbeitCampaignsRouter.post("/:campaignId/owners/preview", async (req: AuthedRequest, res, next) => {
  try {
    const input = ownerBulkSchema.parse(req.body);
    res.json(await db.transaction(tx => previewSMDurcharbeitCampaignOwners(tx, id(req, "campaignId"), input), { isolationLevel: "repeatable read", accessMode: "read only" }));
  } catch (error) { if (!errorResponse(error, res)) next(error); }
});
adminSMDurcharbeitCampaignsRouter.patch("/:campaignId/owners", async (req: AuthedRequest, res, next) => {
  try {
    const input = ownerBulkSchema.extend({ previewToken: z.string().length(64) }).strict().parse(req.body);
    res.json(await db.transaction(tx => applySMDurcharbeitCampaignOwners(tx, id(req, "campaignId"), actor(req), input)));
  } catch (error) { if (!errorResponse(error, res)) next(error); }
});
adminSMDurcharbeitCampaignsRouter.patch("/targets/:targetId", async (req: AuthedRequest, res, next) => {
  try {
    const input = z.object({ expectedRevision: z.number().int().positive(), reason: z.string().trim().min(3).max(1000), scope: z.enum(["month", "future"]),
      eligibility: z.enum(["required", "waived"]) }).strict().parse(req.body);
    await db.transaction(tx => editSMDurcharbeitTarget(tx, id(req, "targetId"), actor(req), input)); res.json({ updated: true });
  } catch (error) { if (!errorResponse(error, res)) next(error); }
});
adminSMDurcharbeitCampaignsRouter.post("/targets/:targetId/cancel-draft", async (req: AuthedRequest, res, next) => {
  try {
    const input = z.object({ expectedRevision: z.number().int().positive(), visitId: uuid, reason: z.string().trim().min(3).max(1000),
      confirmation: z.literal("CANCEL_SMDURCHARBEIT_DRAFT") }).strict().parse(req.body);
    const result = await db.transaction(tx => cancelSMDurcharbeitDraft(tx, id(req, "targetId"), actor(req), input));
    await cleanupSMDurcharbeitDraftPhotos(result.photoRows);
    res.json({ cancelled: true });
  } catch (error) { if (!errorResponse(error, res)) next(error); }
});
// Admin correction (meeting 24.11.2026): a visit recorded at the wrong market moves to the market that was actually visited.
// Field staff cannot do this themselves and there is no request flow. Customer accounts never get this correction.
const visitMoveSchema = z.object({ visitId: uuid, destinationTargetId: uuid }).strict();
function requireStaffAdmin(req: AuthedRequest) {
  if (!["admin", "sm_admin"].includes(req.authUser?.role ?? "")) throw new SMDurcharbeitCampaignError(403, "smdurcharbeit_move_forbidden", "Nur Admins können Besuche auf einen anderen Markt umhängen.");
}
adminSMDurcharbeitCampaignsRouter.post("/targets/:targetId/move-visit/preview", async (req: AuthedRequest, res, next) => {
  try {
    requireStaffAdmin(req);
    const input = visitMoveSchema.parse(req.body);
    res.json(await previewSMDurcharbeitVisitMove(db, { sourceTargetId: id(req, "targetId"), ...input }));
  } catch (error) { if (!errorResponse(error, res)) next(error); }
});
adminSMDurcharbeitCampaignsRouter.post("/targets/:targetId/move-visit", async (req: AuthedRequest, res, next) => {
  try {
    requireStaffAdmin(req);
    const input = visitMoveSchema.extend({ expectedRevision: z.number().int().positive(), expectedDestinationRevision: z.number().int().positive(),
      reason: z.string().trim().min(3).max(1000), confirmation: z.literal("MOVE_SMDURCHARBEIT_VISIT") }).strict().parse(req.body);
    const { confirmation: _confirmation, ...move } = input;
    const result = await db.transaction(tx => moveSMDurcharbeitVisit(tx, actor(req), { sourceTargetId: id(req, "targetId"), ...move }));
    res.json({ moved: result });
  } catch (error) { if (!errorResponse(error, res)) next(error); }
});
adminSMDurcharbeitCampaignsRouter.patch("/:campaignId/state", async (req: AuthedRequest, res, next) => {
  try {
    const input = z.object({ expectedRevision: z.number().int().positive(), status: z.enum(["published", "paused", "archived"]), reason: z.string().trim().min(3).max(1000) }).strict().parse(req.body);
    await db.transaction(async tx => {
      const campaign = await lockedCampaign(tx, id(req, "campaignId"), input.expectedRevision);
      if (campaign.status === "draft" && input.status !== "archived") throw new SMDurcharbeitCampaignError(409, "smdurcharbeit_publication_required", "Bitte zuerst die Kampagnenvorschau prüfen und veröffentlichen.");
      if (campaign.status === "archived") throw new SMDurcharbeitCampaignError(409, "smdurcharbeit_campaign_archived", "Archivierte Kampagnen bleiben im Verlauf.");
      await tx.update(campaigns).set({ status: input.status, revision: input.expectedRevision + 1, updatedAt: new Date(), updatedByUserId: actor(req) }).where(eq(campaigns.id, campaign.id));
      await SMDurcharbeitEvent(tx, { campaignId: campaign.id, actorUserId: actor(req), action: "state_changed", reason: input.reason, beforeState: { status: campaign.status }, afterState: { status: input.status } });
    }); res.json({ updated: true });
  } catch (error) { if (!errorResponse(error, res)) next(error); }
});
adminSMDurcharbeitCampaignsRouter.post("/:campaignId/extend", async (req: AuthedRequest, res, next) => {
  try {
    const input = z.object({ expectedRevision: z.number().int().positive(), endDate: date, reason: z.string().trim().min(3).max(1000), reactivate: z.boolean() }).strict().parse(req.body);
    await db.transaction(async tx => {
      const campaign = await lockedCampaign(tx, id(req, "campaignId"), input.expectedRevision);
      if (!["published", "paused"].includes(campaign.status) || input.endDate <= campaign.endDate || input.endDate < SMDurcharbeitToday()) throw new SMDurcharbeitCampaignError(409, "smdurcharbeit_extension_invalid", "Bitte ein späteres Enddatum für eine veröffentlichte Kampagne wählen.");
      if (campaign.status === "paused" && input.reactivate) throw new SMDurcharbeitCampaignError(409, "smdurcharbeit_resume_required", "Die Kampagne bleibt pausiert. Bitte zum Freigeben ausdrücklich Fortsetzen wählen.");
      const months = SMDurcharbeitMonths(campaign.startDate, input.endDate);
      const existingPeriods = await tx.select().from(periods).where(eq(periods.campaignId, campaign.id)).orderBy(desc(periods.month));
      const currentMonths = new Set(existingPeriods.map(p => p.month)), latestPeriod = existingPeriods[0];
      if (!latestPeriod) throw new SMDurcharbeitCampaignError(409, "smdurcharbeit_period_missing", "Die Kampagnenmonate fehlen.");
      const lastTargets = await tx.select({ target: targets, owner: owners, source: smSMDurcharbeitMarkets, membership: members }).from(targets)
        .innerJoin(owners, eq(owners.id, targets.ownerRevisionId)).innerJoin(members, eq(members.id, targets.campaignMarketId))
        .leftJoin(smSMDurcharbeitMarkets, eq(smSMDurcharbeitMarkets.smMarketId, members.smMarketId))
        .where(eq(targets.periodId, latestPeriod.id)).orderBy(asc(targets.id));
      const activePeople = new Set((await tx.select({ id: users.id }).from(users)
        .where(and(eq(users.role, "sm"), eq(users.isActive, true), isNull(users.deletedAt)))).map(row => row.id));
      // New months start from the campaign's own default (imported tour) or the registry, never from a monthly override.
      const defaults = new Map(lastTargets.map(row => [row.target.id, SMDurcharbeitMarketDefault(row.membership, row.source)]));
      if (lastTargets.some(row => row.target.eligibility === "required" && (!defaults.get(row.target.id)!.smUserId || !activePeople.has(defaults.get(row.target.id)!.smUserId!)))) {
        throw new SMDurcharbeitCampaignError(409, "smdurcharbeit_roster_unassigned", campaign.rosterSource === "import"
          ? "Ein aktiver Markt hat keinen aktiven Shelf Merchandiser aus dem Kampagnenimport. Bitte die SM-Zuordnung prüfen."
          : "Ein aktiver Markt hat keine gültige SM-ID im Durcharbeit-Marktbestand. Bitte dort die Verplanung prüfen.");
      }
      for (const month of months.filter(m => !currentMonths.has(m))) {
        const [period] = await tx.insert(periods).values({ campaignId: campaign.id, month, questionnaireVersionId: latestPeriod.questionnaireVersionId }).returning();
        const ownerRows = lastTargets.map(previous => ({ id: randomUUID(), campaignMarketId: previous.target.campaignMarketId, month,
          smUserId: defaults.get(previous.target.id)!.smUserId ?? previous.owner.smUserId,
          sourcePerson: defaults.get(previous.target.id)!.sourcePerson ?? previous.owner.sourcePerson, reason: input.reason, actorUserId: actor(req) }));
        if (ownerRows.length) {
          await tx.insert(owners).values(ownerRows);
          await tx.insert(targets).values(lastTargets.map((previous, index) => ({ campaignId: campaign.id, periodId: period!.id,
            campaignMarketId: previous.target.campaignMarketId, ownerRevisionId: ownerRows[index]!.id,
            marketSnapshot: previous.target.marketSnapshot, eligibility: previous.target.eligibility, waiverReason: previous.target.waiverReason })));
        }
      }
      await tx.update(campaigns).set({ endDate: input.endDate, status: input.reactivate ? "published" : campaign.status, revision: input.expectedRevision + 1, updatedAt: new Date(), updatedByUserId: actor(req) }).where(eq(campaigns.id, campaign.id));
      await SMDurcharbeitEvent(tx, { campaignId: campaign.id, actorUserId: actor(req), action: "extended", reason: input.reason,
        beforeState: { endDate: campaign.endDate, status: campaign.status }, afterState: { endDate: input.endDate, status: input.reactivate ? "published" : campaign.status, addedMonths: months.filter(m => !currentMonths.has(m)) } });
    }); res.json({ extended: true });
  } catch (error) { if (!errorResponse(error, res)) next(error); }
});
adminSMDurcharbeitCampaignsRouter.patch("/:campaignId/periods/:periodId/questionnaire", async (req: AuthedRequest, res, next) => {
  try {
    const input = z.object({ expectedRevision: z.number().int().positive(), questionnaireVersionId: uuid, reason: z.string().trim().min(3).max(1000) }).strict().parse(req.body);
    await db.transaction(async tx => {
      await lockSmPlanning(tx);
      const campaign = await lockedCampaign(tx, id(req, "campaignId"), input.expectedRevision);
      const [period] = await tx.select().from(periods).where(and(eq(periods.id, id(req, "periodId")), eq(periods.campaignId, campaign.id))).limit(1);
      const [started] = period ? await tx.select({ id: visits.id }).from(visits).innerJoin(targets, eq(targets.id, visits.targetId)).where(eq(targets.periodId, period.id)).limit(1) : [];
      if (!["published", "paused"].includes(campaign.status) || !period || period.month <= SMDurcharbeitMonth() || started) throw new SMDurcharbeitCampaignError(409, "smdurcharbeit_period_frozen", "Nur zukünftige, noch nicht gestartete Monate können einen neuen Fragebogen erhalten.");
      const questionnaireActivated = await activateSMDurcharbeitQuestionnaire(tx, input.questionnaireVersionId, actor(req));
      await tx.update(periods).set({ questionnaireVersionId: input.questionnaireVersionId }).where(eq(periods.id, period.id));
      await tx.update(campaigns).set({ revision: input.expectedRevision + 1, updatedAt: new Date(), updatedByUserId: actor(req) }).where(eq(campaigns.id, campaign.id));
      await SMDurcharbeitEvent(tx, { campaignId: campaign.id, actorUserId: actor(req), action: "future_questionnaire_changed", reason: input.reason, beforeState: { periodId: period.id, versionId: period.questionnaireVersionId }, afterState: { versionId: input.questionnaireVersionId, questionnaireActivated } });
    }); res.json({ updated: true });
  } catch (error) { if (!errorResponse(error, res)) next(error); }
});
adminSMDurcharbeitCampaignsRouter.get("/:campaignId/history", async (req: AuthedRequest, res, next) => {
  try {
    const input = z.object({ limit: z.coerce.number().int().min(1).max(100).default(50), beforeCreatedAt: z.iso.datetime({ offset: true }).optional(), beforeId: uuid.optional() }).strict()
      .refine(value => Boolean(value.beforeCreatedAt) === Boolean(value.beforeId)).parse(req.query);
    const rows = await db.select({ event: events, firstName: users.firstName, lastName: users.lastName }).from(events)
      .leftJoin(users, eq(users.id, events.actorUserId)).where(and(eq(events.campaignId, id(req, "campaignId")),
        input.beforeCreatedAt && input.beforeId ? sql`(${events.createdAt}, ${events.id}) < (${input.beforeCreatedAt}::timestamptz, ${input.beforeId}::uuid)` : undefined))
      .orderBy(desc(events.createdAt), desc(events.id)).limit(input.limit + 1);
    const page = rows.slice(0, input.limit), last = page.at(-1);
    res.json({ events: page.map(row => ({ ...row.event, actorName: [row.firstName, row.lastName].filter(Boolean).join(" ") || null })),
      nextCursor: rows.length > input.limit && last ? { beforeCreatedAt: last.event.createdAt.toISOString(), beforeId: last.event.id } : null });
  } catch (error) { if (!errorResponse(error, res)) next(error); }
});
adminSMDurcharbeitCampaignsRouter.get("/:campaignId/results", async (req: AuthedRequest, res, next) => {
  try {
    const input = z.object({ month: date.optional(), smUserId: uuid.optional(), includeVisitAnswers: z.enum(["true", "false"]).optional() }).strict().parse(req.query);
    const campaignId = id(req, "campaignId"), month = SMDurcharbeitMonth(input.month ?? SMDurcharbeitMonth());
    res.json(await db.transaction(tx => loadSMDurcharbeitReport(tx, { campaignId, month, ...(input.smUserId ? { smUserId: input.smUserId } : {}), includeVisitAnswers: input.includeVisitAnswers === "true" }),
      { isolationLevel: "repeatable read", accessMode: "read only" }));
  } catch (error) { if (!errorResponse(error, res)) next(error); }
});

export const SMDurcharbeitCampaignsRouter = Router();
SMDurcharbeitCampaignsRouter.use(requireAuth(["sm"]));
SMDurcharbeitCampaignsRouter.get("/targets", async (req: AuthedRequest, res, next) => {
  try {
    const input = z.object({ month: date.optional() }).strict().parse(req.query);
    // Each tour stands on its own while it runs today; ended or not yet started tours never mix into the SM's list.
    const today = SMDurcharbeitToday(), currentMonth = SMDurcharbeitMonth(today), month = SMDurcharbeitMonth(input.month ?? currentMonth), smUserId = actor(req);
    const [monthlyTargets, ownedMonths] = await Promise.all([
      listSMDurcharbeitTargets(db, { smUserId, month, employeeVisible: true, runningOn: today }),
      db.selectDistinct({ month: periods.month }).from(targets).innerJoin(periods, eq(periods.id, targets.periodId))
        .innerJoin(campaigns, eq(campaigns.id, targets.campaignId)).innerJoin(owners, eq(owners.id, targets.ownerRevisionId))
        .innerJoin(members, eq(members.id, targets.campaignMarketId)).leftJoin(smSMDurcharbeitMarkets, eq(smSMDurcharbeitMarkets.smMarketId, members.smMarketId))
        .where(and(eq(SMDurcharbeitEffectiveOwner(), smUserId), SMDurcharbeitCampaignRunningOn(today))).orderBy(asc(periods.month)),
    ]);
    res.json({ month, currentMonth, months: ownedMonths.map(period => period.month), targets: monthlyTargets });
  }
  catch (error) { if (!errorResponse(error, res)) next(error); }
});
SMDurcharbeitCampaignsRouter.get("/targets/:targetId", async (req: AuthedRequest, res, next) => {
  try {
    const context = await loadSMDurcharbeitTarget(db, id(req, "targetId"));
    if (context.effectiveSmUserId !== actor(req)) throw new SMDurcharbeitCampaignError(403, "smdurcharbeit_target_forbidden", "Dieser Markt gehört einem anderen SM.");
    assertSMDurcharbeitEmployeeVisible(context);
    const rows = await listSMDurcharbeitTargets(db, { campaignId: context.campaign.id, month: context.period.month, smUserId: actor(req), employeeVisible: true });
    const [version] = await db.select({ name: smQuestionnaireVersions.name, versionNumber: smQuestionnaireVersions.versionNumber }).from(smQuestionnaireVersions).where(eq(smQuestionnaireVersions.id, context.period.questionnaireVersionId)).limit(1);
    const [user] = await db.select({ travelTimeEnabled: users.travelTimeEnabled }).from(users).where(eq(users.id, actor(req))).limit(1);
    res.json({ target: rows.find(row => row.id === context.target.id), questionnaire: version, profile: user });
  } catch (error) { if (!errorResponse(error, res)) next(error); }
});
SMDurcharbeitCampaignsRouter.post("/targets/:targetId/start", async (req: AuthedRequest, res, next) => {
  try { const input = startSchema.parse(req.body); const result = await db.transaction(tx => initializeSMDurcharbeitVisit(tx, id(req, "targetId"), actor(req), input)); res.status(result.replayed ? 200 : 201).json(result); }
  catch (error) { if (!errorResponse(error, res)) next(error); }
});
