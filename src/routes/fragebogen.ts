import { and, asc, desc, eq, inArray, isNotNull, isNull, notInArray, sql } from "drizzle-orm";
import { type NextFunction, type Request, type Response, Router } from "express";
import { createHash, randomUUID } from "node:crypto";
import { z } from "zod";
import { db, sql as pgSql } from "../lib/db.js";
import {
  aggregateHighVolumeLoad,
  getRequestLogMeta,
  logAction,
  logger,
  markErrorAsLogged,
  serializeError,
  startActionTimer,
} from "../lib/logger.js";
import { enqueueIppRecalcForQuestionScoringChanges } from "../lib/ipp-finalizer.js";
import { requireKundeAdminPermission } from "../lib/kunde-access.js";
import { canonicalizeSpezialfragenIds } from "../lib/spezialfragen-persistence.js";
import { spezialfragePeriodError } from "../lib/spezialfragen-period.js";
import {
  createQuestionCopyIdMap,
  remapQuestionForDeepCopy,
} from "../lib/fragebogen-deep-copy.js";
import { requireAuth } from "../middleware/auth.js";
import {
  campaigns,
  fragebogenDurcharbeit,
  fragebogenDurcharbeitModule,
  fragebogenDurcharbeitSpezialQuestion,
  fragebogenKuehler,
  fragebogenKuehlerModule,
  fragebogenKuehlerSpezialQuestion,
  fragebogenMain,
  fragebogenMainModule,
  fragebogenMainSpezialQuestion,
  fragebogenMhd,
  fragebogenMhdModule,
  fragebogenMhdSpezialQuestion,
  moduleDurcharbeit,
  moduleDurcharbeitQuestion,
  moduleKuehler,
  moduleKuehlerQuestion,
  moduleMain,
  moduleMainQuestion,
  moduleMhd,
  moduleMhdQuestion,
  moduleQuestionChains,
  moduleSaveMutations,
  markets,
  photoTags,
  questionAttachments,
  questionAnswerHistory,
  questionBankShared,
  questionMatrix,
  questionPhotoTags,
  questionRules,
  questionRuleTargets,
  questionScoring,
} from "../lib/schema.js";
import { filterFragebogenModuleLinksByActiveModuleIds } from "../lib/fragebogen-module-links.js";
import { findMhdListConfigError, isMhdListConfig } from "../lib/mhd-list.js";
import { readModuleCatalogState } from "../lib/module-catalog-state.js";
import { modelDatabase } from "../lib/praemien-workspace.js";
import { createModuleCatalogStateRouter } from "./module-catalog-state.js";
import {
  campaignUsageState,
  planQuestionForks,
  QuestionEditDecisionRequiredError,
  questionEditDecisionsSchema,
  remapRuleReferences,
  transitiveRuleDependents,
  viennaToday,
  type QuestionEditConflict,
  type QuestionEditContext,
  type QuestionEditDecisions,
  type QuestionForkPlan,
  type QuestionUsageFragebogen,
  type QuestionUsageModule,
} from "../lib/question-edit-decisions.js";

const adminFragebogenRouter = Router();
adminFragebogenRouter.use(requireAuth(["admin", "kunde"]));
adminFragebogenRouter.use(requireKundeAdminPermission);
const fragebogenLogPrefixes = [
  "/photo-tags",
  "/markets/chains",
  "/questions",
  "/spezialfragen",
  "/modules",
  "/fragebogen",
  "/question-map",
];

adminFragebogenRouter.use((req, res, next) => {
  if (!fragebogenLogPrefixes.some((prefix) => req.path === prefix || req.path.startsWith(`${prefix}/`))) {
    next();
    return;
  }
  if (req.method.toUpperCase() === "GET") {
    next();
    return;
  }
  const startedAtNs = startActionTimer();
  res.on("finish", () => {
    const level = res.statusCode >= 500 ? "error" : res.statusCode >= 400 ? "warn" : "info";
    logAction(level, "fragebogen_action_completed", {
      req,
      action: "fragebogen_mutation",
      result: res.statusCode >= 400 ? "failure" : "success",
      statusCode: res.statusCode,
      requestClass: res.statusCode >= 500 ? "server_error" : res.statusCode >= 400 ? "client_error" : "success",
      startedAtNs,
      details: { route: req.path, method: req.method },
    });
  });
  next();
});

const uuidRegex = /^[0-9a-f]{8}-[0-9a-f]{4}-[1-5][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i;
const isUuid = (value: string | undefined | null): value is string => Boolean(value && uuidRegex.test(value));
function isPhotoTagLabelConflict(error: unknown): error is { code: string; constraint?: string } {
  if (!error || typeof error !== "object") return false;
  return (
    "code" in error &&
    (error as { code?: string }).code === "23505" &&
    (error as { constraint?: string }).constraint === "photo_tags_label_active_unique"
  );
}

const scopeSchema = z.enum(["main", "kuehler", "mhd", "durcharbeit"]);
const mainSectionSchema = z.enum(["standard", "flex", "billa"]);

const questionTypeSchema = z.enum([
  "single",
  "yesno",
  "yesnomulti",
  "multiple",
  "likert",
  "text",
  "numeric",
  "slider",
  "photo",
  "matrix",
]);
const SINGLE_CHOICE_AVAILABILITY_OPTIONS = ["Voll", "Mittel", "Leer"] as const;
const SINGLE_CHOICE_AVAILABILITY_TYPES = ["Cooler", "SingleServe", "MultiServe", "Promos", "Warehouse"] as const;

async function hasQuestionScoringZweitplatzierungColumn(): Promise<boolean> {
  const result = await db.execute(sql<{ exists: boolean }>`
    SELECT EXISTS (
      SELECT 1
      FROM information_schema.columns
      WHERE table_schema = current_schema()
        AND table_name = 'question_scoring'
        AND column_name = 'zweitplatzierung'
    ) AS "exists"
  `);
  const firstRow = (result as Array<{ exists?: unknown }>)[0];
  return Boolean(firstRow?.exists);
}

async function hasQuestionScoringMitbewerberabfrageColumn(): Promise<boolean> {
  const result = await db.execute(sql<{ exists: boolean }>`
    SELECT EXISTS (
      SELECT 1
      FROM information_schema.columns
      WHERE table_schema = current_schema()
        AND table_name = 'question_scoring'
        AND column_name = 'mitbewerberabfrage'
    ) AS "exists"
  `);
  const firstRow = (result as Array<{ exists?: unknown }>)[0];
  return Boolean(firstRow?.exists);
}

const scoreValueSchema = z
  .object({
    ipp: z.number().finite().gte(-99999).lte(99999).optional(),
    zweitplatzierung: z.number().finite().gte(-99999).lte(99999).optional(),
    mitbewerberabfrage: z.number().finite().gte(-99999).lte(99999).optional(),
    boni: z.number().finite().gte(-99999).lte(99999).optional(),
  })
  .strict();

const ruleSchema = z
  .object({
    id: z.string().optional(),
    triggerQuestionId: z.string().optional().default(""),
    operator: z.string().min(1).default("equals"),
    triggerValue: z.string().default(""),
    triggerValueMax: z.string().default(""),
    action: z.enum(["hide", "show"]).default("hide"),
    targetQuestionIds: z.array(z.string()).default([]),
  })
  .strict();

const questionSchema = z
  .object({
    id: z.string().optional(),
    type: questionTypeSchema,
    text: z.string().default(""),
    required: z.boolean().default(true),
    redSurvey: z.boolean().nullable().optional(),
    singleChoiceAvailability: z.boolean().nullable().optional(),
    singleChoiceAvailabilityType: z.enum(SINGLE_CHOICE_AVAILABILITY_TYPES).nullable().optional(),
    config: z.record(z.string(), z.unknown()).default({}),
    rules: z.array(ruleSchema).default([]),
    scoring: z.record(z.string(), scoreValueSchema).default({}),
    chains: z.array(z.string()).optional(),
  })
  .strict();

const moduleSchema = z
  .object({
    id: z.string().optional(),
    name: z.string().min(1),
    description: z.string().default(""),
    questions: z.array(questionSchema).default([]),
    sectionKeywords: z.array(mainSectionSchema).optional(),
    createdAt: z.string().optional(),
    usedInCount: z.number().optional(),
    revision: z.number().int().positive().optional(),
    catalogInactive: z.boolean().optional(),
    mutationToken: z.string().uuid().optional(),
    questionEditDecisions: questionEditDecisionsSchema.optional(),
  })
  .strict();

const fragebogenSchema = z
  .object({
    id: z.string().optional(),
    name: z.string().min(1),
    description: z.string().default(""),
    moduleIds: z.array(z.string()),
    scheduleType: z.enum(["always", "scheduled"]).default("always"),
    startDate: z.string().optional(),
    endDate: z.string().optional(),
    status: z.enum(["active", "scheduled", "inactive"]).default("inactive"),
    sectionKeywords: z.array(mainSectionSchema).optional(),
    nurEinmalAusfuellbar: z.boolean().default(false),
    spezialfragen: z.array(questionSchema).default([]),
    createdAt: z.string().optional(),
    updatedAt: z.string().datetime().optional(),
    moduleRemovalConfirmed: z.boolean().optional(),
    questionEditDecisions: questionEditDecisionsSchema.optional(),
  })
  .strict();

class FragebogenWriteConflict extends Error {
  constructor(public code: string, message: string) { super(message); }
}

type Scope = z.infer<typeof scopeSchema>;
type MainSection = z.infer<typeof mainSectionSchema>;
type UiQuestion = z.infer<typeof questionSchema>;
type UiModule = z.infer<typeof moduleSchema>;
type UiFragebogen = z.infer<typeof fragebogenSchema>;
type DbTx = Parameters<Parameters<typeof db.transaction>[0]>[0];
type DbLike = typeof db | DbTx;
type AnyTable = any;
type AnswerHistoryChangeKind = "type_change" | "answer_edit";
type AnswerStateSnapshot = {
  questionType: UiQuestion["type"];
  config: Record<string, unknown>;
  scoring: UiQuestion["scoring"];
};
let checkedModuleQuestionChainsReadiness = false;
let hasModuleQuestionChainsTable = false;
let checkedQuestionAnswerHistoryReadiness = false;
let hasQuestionAnswerHistoryTable = false;
let checkedQuestionBankSingleChoiceAvailabilityColumnReadiness = false;
let hasQuestionBankSingleChoiceAvailabilityColumn = false;
let checkedQuestionBankSingleChoiceAvailabilityTypeColumnReadiness = false;
let hasQuestionBankSingleChoiceAvailabilityTypeColumn = false;

class DomainValidationError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "DomainValidationError";
  }
}

class ModuleSaveConflictError extends Error {
  readonly code = "module_save_conflict";

  constructor() {
    super("Dieses Modul wurde zwischenzeitlich geändert. Bitte neu laden und deine Änderung erneut prüfen.");
    this.name = "ModuleSaveConflictError";
  }
}

function moduleSavePayloadHash(scope: Scope, moduleId: string, input: UiModule): string {
  return createHash("sha256")
    .update(JSON.stringify({
      scope,
      moduleId,
      revision: input.revision,
      name: input.name,
      description: input.description,
      questions: input.questions,
      sectionKeywords: input.sectionKeywords,
      questionEditDecisions: input.questionEditDecisions ?? null,
    }))
    .digest("hex");
}

async function markModuleSaveMutationFailed(
  token: string,
  code: string,
  message: string,
): Promise<void> {
  const completedAt = new Date();
  await db
    .update(moduleSaveMutations)
    .set({
      status: "failed",
      resultRevision: null,
      errorCode: code,
      errorMessage: message,
      completedAt,
      updatedAt: completedAt,
    })
    .where(and(eq(moduleSaveMutations.token, token), eq(moduleSaveMutations.status, "pending")));
}

async function ensureModuleQuestionChainsReady(): Promise<boolean> {
  if (checkedModuleQuestionChainsReadiness) return hasModuleQuestionChainsTable;
  const result = await pgSql<{ module_question_chains: string | null }[]>`
    select to_regclass('public.module_question_chains') as module_question_chains
  `;
  hasModuleQuestionChainsTable = Boolean(result[0]?.module_question_chains);
  checkedModuleQuestionChainsReadiness = true;
  return hasModuleQuestionChainsTable;
}

async function ensureQuestionAnswerHistoryReady(): Promise<boolean> {
  if (checkedQuestionAnswerHistoryReadiness) return hasQuestionAnswerHistoryTable;
  const result = await pgSql<{ question_answer_history: string | null }[]>`
    select to_regclass('public.question_answer_history') as question_answer_history
  `;
  hasQuestionAnswerHistoryTable = Boolean(result[0]?.question_answer_history);
  checkedQuestionAnswerHistoryReadiness = true;
  return hasQuestionAnswerHistoryTable;
}

async function ensureQuestionBankSingleChoiceAvailabilityColumnReady(): Promise<boolean> {
  if (checkedQuestionBankSingleChoiceAvailabilityColumnReadiness) {
    return hasQuestionBankSingleChoiceAvailabilityColumn;
  }
  const result = await pgSql<{ column_exists: boolean }[]>`
    select exists (
      select 1
      from information_schema.columns
      where table_schema = 'public'
        and table_name = 'question_bank_shared'
        and column_name = 'single_choice_availability'
    ) as column_exists
  `;
  hasQuestionBankSingleChoiceAvailabilityColumn = Boolean(result[0]?.column_exists);
  checkedQuestionBankSingleChoiceAvailabilityColumnReadiness = true;
  return hasQuestionBankSingleChoiceAvailabilityColumn;
}

async function ensureQuestionBankSingleChoiceAvailabilityTypeColumnReady(): Promise<boolean> {
  if (checkedQuestionBankSingleChoiceAvailabilityTypeColumnReadiness) {
    return hasQuestionBankSingleChoiceAvailabilityTypeColumn;
  }
  const result = await pgSql<{ column_exists: boolean }[]>`
    select exists (
      select 1
      from information_schema.columns
      where table_schema = 'public'
        and table_name = 'question_bank_shared'
        and column_name = 'single_choice_availability_type'
    ) as column_exists
  `;
  hasQuestionBankSingleChoiceAvailabilityTypeColumn = Boolean(result[0]?.column_exists);
  checkedQuestionBankSingleChoiceAvailabilityTypeColumnReadiness = true;
  return hasQuestionBankSingleChoiceAvailabilityTypeColumn;
}

function getScopeParam(params: Record<string, string | undefined>): Scope {
  return scopeSchema.parse(params.scope ?? params["scope(main|kuehler|mhd|durcharbeit)"]);
}

function questionPoolScope(scope: Scope): "durcharbeit" | null {
  return scope === "durcharbeit" ? "durcharbeit" : null;
}

function questionPoolCondition(scope: Scope) {
  return scope === "durcharbeit"
    ? eq(questionBankShared.poolScope, "durcharbeit")
    : isNull(questionBankShared.poolScope);
}

function parseArrayField(raw: unknown): string[] {
  if (Array.isArray(raw)) {
    return raw.filter((entry): entry is string => typeof entry === "string");
  }
  if (typeof raw === "string") {
    try {
      const parsed = JSON.parse(raw);
      return Array.isArray(parsed) ? parsed.filter((entry): entry is string => typeof entry === "string") : [];
    } catch {
      return [];
    }
  }
  return [];
}

function normalizeSingleChoiceAvailabilityType(
  value: unknown,
): UiQuestion["singleChoiceAvailabilityType"] {
  if (value == null) return null;
  if (
    typeof value === "string"
    && (SINGLE_CHOICE_AVAILABILITY_TYPES as readonly string[]).includes(value)
  ) {
    return value as UiQuestion["singleChoiceAvailabilityType"];
  }
  return null;
}

function normalizeChainDbNames(rawChains: string[] | undefined): string[] {
  if (!rawChains) return [];
  return Array.from(
    new Set(
      rawChains
        .map((entry) => entry.trim())
        .filter((entry) => entry.length > 0),
    ),
  );
}

function ensureAllUuids(ids: string[], fieldName: string) {
  const invalid = ids.filter((id) => !isUuid(id));
  if (invalid.length > 0) {
    throw new DomainValidationError(`Ungültige ${fieldName}-IDs gefunden.`);
  }
}

function parseIsoDateOrThrow(value: string, fieldName: string): string {
  const match = /^(\d{4})-(\d{2})-(\d{2})$/.exec(value);
  if (!match) {
    throw new DomainValidationError(`${fieldName} muss im Format YYYY-MM-DD sein.`);
  }
  const year = Number(match[1]);
  const month = Number(match[2]);
  const day = Number(match[3]);
  const date = new Date(Date.UTC(year, month - 1, day));
  if (Number.isNaN(date.getTime())) {
    throw new DomainValidationError(`${fieldName} ist kein gültiges Datum.`);
  }
  if (
    date.getUTCFullYear() !== year ||
    date.getUTCMonth() + 1 !== month ||
    date.getUTCDate() !== day
  ) {
    throw new DomainValidationError(`${fieldName} ist kein gültiges Kalenderdatum.`);
  }
  return value;
}

function validateQuestionDomain(question: UiQuestion) {
  const config = (question.config ?? {}) as Record<string, unknown>;
  const periodError = spezialfragePeriodError(config);
  if (periodError) throw new DomainValidationError(periodError);
  const scoringKeys = Object.keys(question.scoring ?? {});
  if (question.redSurvey === true && question.type !== "yesno") {
    throw new DomainValidationError("Red Survey darf nur für Ja/Nein Fragen aktiviert werden.");
  }
  if (question.singleChoiceAvailability === true && question.type !== "single") {
    throw new DomainValidationError("Verfügbarkeitsabfrage darf nur für Single Choice Fragen aktiviert werden.");
  }
  if (question.singleChoiceAvailabilityType != null && question.type !== "single") {
    throw new DomainValidationError("Verfügbarkeits-Typ darf nur für Single Choice Fragen gesetzt werden.");
  }
  if ((question.type === "numeric" || question.type === "slider") && scoringKeys.some((key) => key !== "__value__")) {
    throw new DomainValidationError("Numerische Fragen dürfen nur den Scoring-Key '__value__' verwenden.");
  }

  if (question.type === "single" || question.type === "multiple") {
    const options = parseArrayField(config.options);
    const allowCanonicalAvailabilityOptions = question.type === "single" && question.singleChoiceAvailability === true;
    if (!allowCanonicalAvailabilityOptions && options.length === 0) {
      throw new DomainValidationError("Auswahlfragen benötigen mindestens eine Option.");
    }
  }

  if (question.type === "yesnomulti") {
    const rawAnswers = parseArrayField(config.answers)
      .map((entry) => entry.trim())
      .filter((entry) => entry.length > 0);
    const legacyAnswers = parseArrayField(config.options)
      .map((entry) => entry.trim())
      .filter((entry) => entry.length > 0);
    const answers = Array.from(new Set(rawAnswers.length > 0 ? rawAnswers : legacyAnswers));
    if (answers.length === 0) {
      throw new DomainValidationError("Yes/No-Multi Fragen benötigen mindestens eine Antwort.");
    }

    const branchEntries: Array<{ answer: string; enabled: boolean; options: string[] }> = [];
    const rawBranches = config.branches;
    if (Array.isArray(rawBranches)) {
      for (const rawBranch of rawBranches) {
        if (!rawBranch || typeof rawBranch !== "object") continue;
        const branchRecord = rawBranch as Record<string, unknown>;
        const answer = typeof branchRecord.answer === "string" ? branchRecord.answer.trim() : "";
        if (!answer) continue;
        const options = parseArrayField(branchRecord.options)
          .map((entry) => entry.trim())
          .filter((entry) => entry.length > 0);
        const enabled = typeof branchRecord.enabled === "boolean" ? branchRecord.enabled : true;
        branchEntries.push({ answer, enabled, options });
      }
    } else if (rawBranches && typeof rawBranches === "object") {
      for (const [branchAnswer, branchConfig] of Object.entries(rawBranches as Record<string, unknown>)) {
        if (!branchConfig || typeof branchConfig !== "object") continue;
        const branchRecord = branchConfig as Record<string, unknown>;
        const options = parseArrayField(branchRecord.options)
          .map((entry) => entry.trim())
          .filter((entry) => entry.length > 0);
        const enabled = Boolean(branchRecord.enabled);
        branchEntries.push({ answer: branchAnswer.trim(), enabled, options });
      }
    }
    for (const branch of branchEntries) {
      if (!answers.includes(branch.answer)) {
        throw new DomainValidationError("Yes/No-Multi Branch verweist auf eine ungültige Antwort.");
      }
      if (branch.enabled && branch.options.length === 0) {
        throw new DomainValidationError("Yes/No-Multi Branches mit Multi-Auswahl benötigen mindestens eine Option.");
      }
    }

    const legacyTrigger = typeof config.triggerAnswer === "string" ? config.triggerAnswer.trim() : "";
    if (legacyTrigger) {
      if (!answers.includes(legacyTrigger)) {
        throw new DomainValidationError("Yes/No-Multi Trigger verweist auf eine ungültige Antwort.");
      }
      const legacyOptions = parseArrayField(config.options)
        .map((entry) => entry.trim())
        .filter((entry) => entry.length > 0);
      if (legacyOptions.length === 0) {
        throw new DomainValidationError("Yes/No-Multi Trigger mit Multi-Auswahl benoetigt mindestens eine Option.");
      }
    }
  }

  if (question.type === "likert") {
    const labels = parseArrayField(config.labels);
    const min = typeof config.min === "number" ? config.min : undefined;
    const max = typeof config.max === "number" ? config.max : undefined;
    const validLabels = labels.length >= 2;
    const validRange = min != null && max != null && Number.isFinite(min) && Number.isFinite(max) && min < max;
    if (!validLabels && !validRange) {
      throw new DomainValidationError("Likert-Fragen benötigen Labels oder einen gültigen min/max Bereich.");
    }
  }

  if (question.type === "photo") {
    const tagsEnabled = Boolean(config.tagsEnabled);
    const tagIds = parseArrayField(config.tagIds);
    if (tagsEnabled && tagIds.length === 0) {
      throw new DomainValidationError("Foto-Fragen mit aktivierten Tags benötigen mindestens ein Tag.");
    }
  }

  if (question.type === "text") {
    const minLength = typeof config.minLength === "number" ? config.minLength : undefined;
    const maxLength = typeof config.maxLength === "number" ? config.maxLength : undefined;
    if (minLength != null && (!Number.isInteger(minLength) || minLength < 0)) {
      throw new DomainValidationError("Textfragen minLength muss eine positive Ganzzahl sein.");
    }
    if (maxLength != null && (!Number.isInteger(maxLength) || maxLength < 1)) {
      throw new DomainValidationError("Textfragen maxLength muss eine positive Ganzzahl sein.");
    }
    if (minLength != null && maxLength != null && minLength > maxLength) {
      throw new DomainValidationError("Textfragen minLength darf nicht gr??er als maxLength sein.");
    }
  }

  if (question.type === "numeric" || question.type === "slider") {
    const min = typeof config.min === "number" ? config.min : undefined;
    const max = typeof config.max === "number" ? config.max : undefined;
    if (min != null && !Number.isFinite(min)) {
      throw new DomainValidationError("Numerische Fragen min muss eine gültige Zahl sein.");
    }
    if (max != null && !Number.isFinite(max)) {
      throw new DomainValidationError("Numerische Fragen max muss eine gültige Zahl sein.");
    }
    if (min != null && max != null && min > max) {
      throw new DomainValidationError("Numerische Fragen min darf nicht gr??er als max sein.");
    }
  }

  if (question.type === "matrix") {
    const rows = parseArrayField(config.rows);
    const columns = parseArrayField(config.columns);
    if (rows.length === 0 || columns.length === 0) {
      throw new DomainValidationError("Matrix-Fragen benötigen mindestens eine Zeile und eine Spalte.");
    }
    const mhdListError = isMhdListConfig(config) ? findMhdListConfigError(rows, columns) : null;
    if (mhdListError) {
      throw new DomainValidationError(mhdListError);
    }
  }
}

async function ensureQuestionRefsExist(dbLike: DbLike, ids: string[], scope?: Scope) {
  const uniqueIds = Array.from(new Set(ids.filter(isUuid)));
  if (uniqueIds.length === 0) return;
  const rows = await dbLike
    .select({ id: questionBankShared.id })
    .from(questionBankShared)
    .where(
      and(
        eq(questionBankShared.isDeleted, false),
        inArray(questionBankShared.id, uniqueIds),
        ...(scope ? [questionPoolCondition(scope)] : []),
      ),
    );
  const found = new Set(rows.map((row) => row.id));
  const missing = uniqueIds.filter((id) => !found.has(id));
  if (missing.length > 0) {
    throw new DomainValidationError("Mindestens eine referenzierte Frage existiert nicht oder ist gelöscht.");
  }
}

async function ensurePhotoTagsActive(dbLike: DbLike, ids: string[]) {
  const uniqueIds = Array.from(new Set(ids.filter(isUuid)));
  if (uniqueIds.length === 0) return;
  const rows = await dbLike
    .select({ id: photoTags.id })
    .from(photoTags)
    .where(and(inArray(photoTags.id, uniqueIds), eq(photoTags.isDeleted, false)));
  const found = new Set(rows.map((row) => row.id));
  const missing = uniqueIds.filter((id) => !found.has(id));
  if (missing.length > 0) {
    throw new DomainValidationError("Mindestens ein Foto-Tag ist ungültig oder gelöscht.");
  }
}

function sanitizeQuestionConfig(config: Record<string, unknown>) {
  const next = { ...config };
  delete next.rows;
  delete next.columns;
  delete next.matrixSubtype;
  delete next.images;
  delete next.tagIds;
  return next;
}

function sortJsonValue(value: unknown): unknown {
  if (Array.isArray(value)) {
    return value.map((entry) => sortJsonValue(entry));
  }
  if (value && typeof value === "object") {
    const entries = Object.entries(value as Record<string, unknown>).sort(([a], [b]) => a.localeCompare(b));
    return Object.fromEntries(entries.map(([key, entry]) => [key, sortJsonValue(entry)]));
  }
  return value;
}

function extractAnswerState(
  questionType: UiQuestion["type"],
  config: Record<string, unknown>,
  scoring: UiQuestion["scoring"],
): AnswerStateSnapshot {
  const answerConfig = { ...(config ?? {}) };
  delete answerConfig.images;
  // Scheduling changes visibility for new visits, not the meaning of saved answers.
  delete answerConfig.spezialfragePeriod;
  return {
    questionType,
    config: sortJsonValue(answerConfig) as Record<string, unknown>,
    scoring: sortJsonValue(scoring ?? {}) as UiQuestion["scoring"],
  };
}

function hasAnswerStateChanged(prev: AnswerStateSnapshot, next: AnswerStateSnapshot): boolean {
  return JSON.stringify(prev) !== JSON.stringify(next);
}

function needsIppRecalcForQuestionChange(
  previousQuestion: UiQuestion | null,
  nextQuestion: UiQuestion,
): boolean {
  if (!previousQuestion) return false;
  const previous = extractAnswerState(
    previousQuestion.type,
    previousQuestion.config ?? {},
    previousQuestion.scoring ?? {},
  );
  const next = extractAnswerState(
    nextQuestion.type,
    sanitizeQuestionConfig((nextQuestion.config ?? {}) as Record<string, unknown>),
    nextQuestion.scoring ?? {},
  );
  return hasAnswerStateChanged(previous, next);
}

function normalizeRulesForComparison(rules: UiQuestion["rules"] = []) {
  return rules.map((rule) => ({
    triggerQuestionId: rule.triggerQuestionId ?? "",
    operator: rule.operator ?? "equals",
    triggerValue: rule.triggerValue ?? "",
    triggerValueMax: rule.triggerValueMax ?? "",
    action: rule.action ?? "hide",
    targetQuestionIds: Array.from(new Set(rule.targetQuestionIds ?? [])),
  }));
}

function normalizePhotoTagIdsForComparison(config: Record<string, unknown> | undefined): string[] {
  return Array.from(new Set(parseArrayField(config?.tagIds).filter(isUuid))).sort((left, right) => left.localeCompare(right));
}

function normalizeQuestionAttachmentsForComparison(config: Record<string, unknown> | undefined): string[] {
  return parseArrayField(config?.images);
}

function questionGraphSnapshotForComparison(question: UiQuestion) {
  return {
    type: question.type,
    text: question.text,
    required: question.required,
    redSurvey: question.redSurvey ?? null,
    singleChoiceAvailability: question.singleChoiceAvailability ?? null,
    singleChoiceAvailabilityType: question.singleChoiceAvailabilityType ?? null,
    config: sortJsonValue(
      sanitizeQuestionConfig((question.config ?? {}) as Record<string, unknown>),
    ) as Record<string, unknown>,
    photoTagIds: question.type === "photo"
      ? normalizePhotoTagIdsForComparison((question.config ?? {}) as Record<string, unknown>)
      : [],
    attachments: normalizeQuestionAttachmentsForComparison(
      (question.config ?? {}) as Record<string, unknown>,
    ),
    scoring: sortJsonValue(question.scoring ?? {}) as UiQuestion["scoring"],
    rules: sortJsonValue(normalizeRulesForComparison(question.rules ?? [])),
  };
}

function needsQuestionGraphUpdate(
  previousQuestion: UiQuestion | null,
  nextQuestion: UiQuestion,
): boolean {
  if (!previousQuestion) return true;
  const previousSnapshot = questionGraphSnapshotForComparison(previousQuestion);
  const nextSnapshot = questionGraphSnapshotForComparison(nextQuestion);
  return JSON.stringify(previousSnapshot) !== JSON.stringify(nextSnapshot);
}

function normalizeChainsForComparison(chains?: string[]): string[] {
  return normalizeChainDbNames(chains).sort((left, right) => left.localeCompare(right));
}

function areStringArraysEqual(left: string[], right: string[]): boolean {
  if (left.length !== right.length) return false;
  for (let index = 0; index < left.length; index += 1) {
    if (left[index] !== right[index]) return false;
  }
  return true;
}

/**
 * The flag values a save would actually store (see upsertQuestionGraphTx): omitted flags keep
 * the saved value, and flags that do not apply to the question type are stored as off.
 */
function withStoredQuestionFlags(question: UiQuestion, saved: UiQuestion): UiQuestion {
  const redSurvey = question.type === "yesno"
    ? (question.redSurvey === undefined ? saved.redSurvey ?? false : question.redSurvey ?? false)
    : false;
  const singleChoiceAvailability = question.type === "single"
    ? (question.singleChoiceAvailability === undefined ? saved.singleChoiceAvailability ?? false : question.singleChoiceAvailability ?? false)
    : false;
  const singleChoiceAvailabilityType = question.type === "single" && singleChoiceAvailability === true
    ? (question.singleChoiceAvailabilityType === undefined ? saved.singleChoiceAvailabilityType ?? null : question.singleChoiceAvailabilityType)
    : null;
  return { ...question, redSurvey, singleChoiceAvailability, singleChoiceAvailabilityType };
}

function questionChangeKeys(previous: UiQuestion, next: UiQuestion, includeChains = false): string[] {
  const before = questionGraphSnapshotForComparison(withStoredQuestionFlags(previous, previous)) as Record<string, unknown>;
  const after = questionGraphSnapshotForComparison(withStoredQuestionFlags(next, previous)) as Record<string, unknown>;
  const keys = Object.keys(after).filter((key) => JSON.stringify(before[key]) !== JSON.stringify(after[key]));
  if (
    includeChains
    && !areStringArraysEqual(normalizeChainsForComparison(previous.chains), normalizeChainsForComparison(next.chains))
  ) {
    keys.push("chains");
  }
  return keys;
}

const QUESTION_USAGE_SCOPES: Scope[] = ["main", "kuehler", "mhd", "durcharbeit"];

async function attachCampaignUsage(
  dbLike: DbLike,
  forms: Array<Omit<QuestionUsageFragebogen, "campaigns">>,
): Promise<Map<string, QuestionUsageFragebogen>> {
  const ids = Array.from(new Set(forms.map((form) => form.id)));
  const rows = ids.length === 0
    ? []
    : await dbLike
        .select({
          name: campaigns.name,
          status: campaigns.status,
          scheduleType: campaigns.scheduleType,
          startDate: campaigns.startDate,
          endDate: campaigns.endDate,
          currentFragebogenId: campaigns.currentFragebogenId,
        })
        .from(campaigns)
        .where(and(inArray(campaigns.currentFragebogenId, ids), eq(campaigns.isDeleted, false)));
  const today = viennaToday(new Date());
  const byForm = new Map<string, QuestionUsageFragebogen["campaigns"]>();
  for (const row of rows) {
    if (!row.currentFragebogenId) continue;
    const startDate = row.startDate ? String(row.startDate).slice(0, 10) : null;
    const endDate = row.endDate ? String(row.endDate).slice(0, 10) : null;
    const scheduleType = String(row.scheduleType) === "scheduled" ? "scheduled" : "always";
    const state = campaignUsageState({ status: String(row.status), scheduleType, startDate, endDate }, today);
    if (state === "inactive") continue;
    const list = byForm.get(row.currentFragebogenId) ?? [];
    list.push({ name: row.name, state, scheduleType, startDate, endDate });
    byForm.set(row.currentFragebogenId, list);
  }
  return new Map(forms.map((form) => [form.id, {
    ...form,
    campaigns: (byForm.get(form.id) ?? []).sort((left, right) =>
      (left.state === right.state ? 0 : left.state === "active" ? -1 : 1) || left.name.localeCompare(right.name, "de")),
  }]));
}

/** Where saved questions are used: modules (with their questionnaires) and questionnaires as Spezialfrage. */
async function loadQuestionUsage(
  dbLike: DbLike,
  questionIds: string[],
): Promise<Map<string, { modules: QuestionUsageModule[]; spezialIn: QuestionUsageFragebogen[] }>> {
  const ids = Array.from(new Set(questionIds.filter(isUuid)));
  const moduleRows: Array<{ questionId: string; moduleId: string; name: string; scope: Scope; sectionKeywords: string[] }> = [];
  const formsByModuleId = new Map<string, string[]>();
  const spezialRows: Array<{ questionId: string; fragebogenId: string }> = [];
  const formMeta = new Map<string, Omit<QuestionUsageFragebogen, "campaigns">>();
  if (ids.length > 0) {
    for (const scope of QUESTION_USAGE_SCOPES) {
      const cfg = pickScopeConfig(scope);
      const link = cfg.linkTable as typeof moduleMainQuestion;
      const moduleTable = cfg.moduleTable as typeof moduleMain;
      const fbLink = cfg.fbModuleLink as typeof fragebogenMainModule;
      const fbTable = cfg.fbTable as typeof fragebogenMain;
      const spezialLink = cfg.spezialLink as typeof fragebogenMainSpezialQuestion;
      const linkedModules = await dbLike
        .select({
          questionId: link.questionId,
          moduleId: moduleTable.id,
          name: moduleTable.name,
          ...(scope === "main" ? { sectionKeywords: moduleMain.sectionKeywords } : {}),
        })
        .from(link)
        .innerJoin(moduleTable, eq(moduleTable.id, link.moduleId))
        .where(and(inArray(link.questionId, ids), eq(link.isDeleted, false), eq(moduleTable.isDeleted, false)));
      for (const row of linkedModules as Array<{ questionId: string; moduleId: string; name: string; sectionKeywords?: string[] | null }>) {
        moduleRows.push({
          questionId: row.questionId,
          moduleId: row.moduleId,
          name: row.name,
          scope,
          sectionKeywords: Array.isArray(row.sectionKeywords) ? row.sectionKeywords.map(String) : [],
        });
      }
      const moduleIds = Array.from(new Set(linkedModules.map((row) => row.moduleId)));
      if (moduleIds.length > 0) {
        const formRows = await dbLike
          .select({ moduleId: fbLink.moduleId, id: fbTable.id, name: fbTable.name, status: fbTable.status })
          .from(fbLink)
          .innerJoin(fbTable, eq(fbTable.id, fbLink.fragebogenId))
          .where(and(inArray(fbLink.moduleId, moduleIds), eq(fbLink.isDeleted, false), eq(fbTable.isDeleted, false)));
        for (const row of formRows) {
          formMeta.set(row.id, { id: row.id, name: row.name, scope, status: String(row.status) });
          const list = formsByModuleId.get(row.moduleId) ?? [];
          if (!list.includes(row.id)) list.push(row.id);
          formsByModuleId.set(row.moduleId, list);
        }
      }
      const spezialForms = await dbLike
        .select({ questionId: spezialLink.questionId, id: fbTable.id, name: fbTable.name, status: fbTable.status })
        .from(spezialLink)
        .innerJoin(fbTable, eq(fbTable.id, spezialLink.fragebogenId))
        .where(and(inArray(spezialLink.questionId, ids), eq(spezialLink.isDeleted, false), eq(fbTable.isDeleted, false)));
      for (const row of spezialForms) {
        formMeta.set(row.id, { id: row.id, name: row.name, scope, status: String(row.status) });
        spezialRows.push({ questionId: row.questionId, fragebogenId: row.id });
      }
    }
  }
  const forms = await attachCampaignUsage(dbLike, Array.from(formMeta.values()));
  const byName = (left: { name: string }, right: { name: string }) => left.name.localeCompare(right.name, "de");
  const result = new Map<string, { modules: QuestionUsageModule[]; spezialIn: QuestionUsageFragebogen[] }>();
  for (const id of ids) {
    const modules = moduleRows
      .filter((row) => row.questionId === id)
      .map((row) => ({
        id: row.moduleId,
        name: row.name,
        scope: row.scope,
        sectionKeywords: row.sectionKeywords,
        fragebogen: (formsByModuleId.get(row.moduleId) ?? [])
          .map((formId) => forms.get(formId))
          .filter((form): form is QuestionUsageFragebogen => Boolean(form))
          .sort(byName),
      }))
      .sort(byName);
    const spezialIn = spezialRows
      .filter((row) => row.questionId === id)
      .map((row) => forms.get(row.fragebogenId))
      .filter((form): form is QuestionUsageFragebogen => Boolean(form))
      .sort(byName);
    result.set(id, { modules, spezialIn });
  }
  return result;
}

async function loadFormsUsageForModule(dbLike: DbLike, scope: Scope, moduleId: string): Promise<QuestionUsageFragebogen[]> {
  const cfg = pickScopeConfig(scope);
  const fbLink = cfg.fbModuleLink as typeof fragebogenMainModule;
  const fbTable = cfg.fbTable as typeof fragebogenMain;
  const rows = await dbLike
    .select({ id: fbTable.id, name: fbTable.name, status: fbTable.status })
    .from(fbLink)
    .innerJoin(fbTable, eq(fbTable.id, fbLink.fragebogenId))
    .where(and(eq(fbLink.moduleId, moduleId), eq(fbLink.isDeleted, false), eq(fbTable.isDeleted, false)));
  const forms = await attachCampaignUsage(dbLike, rows.map((row) => ({ id: row.id, name: row.name, scope, status: String(row.status) })));
  return Array.from(forms.values()).sort((left, right) => left.name.localeCompare(right.name, "de"));
}

async function loadFormUsageForFragebogen(dbLike: DbLike, scope: Scope, fragebogenId: string): Promise<QuestionUsageFragebogen[]> {
  const cfg = pickScopeConfig(scope);
  const fbTable = cfg.fbTable as typeof fragebogenMain;
  const rows = await dbLike
    .select({ id: fbTable.id, name: fbTable.name, status: fbTable.status })
    .from(fbTable)
    .where(and(eq(fbTable.id, fragebogenId), eq(fbTable.isDeleted, false)));
  const forms = await attachCampaignUsage(dbLike, rows.map((row) => ({ id: row.id, name: row.name, scope, status: String(row.status) })));
  return Array.from(forms.values());
}

type QuestionEditAssessment = {
  plan: QuestionForkPlan;
  previousById: Map<string, UiQuestion>;
};

/**
 * Every edit of an already saved question needs an explicit choice (new question vs. edit
 * everywhere). Throws QuestionEditDecisionRequiredError with where-used details when a
 * choice is missing. Read-only; call before any write.
 */
async function assessQuestionEdits(
  dbLike: DbLike,
  input: {
    kind: "module" | "fragebogen";
    scope: Scope;
    ownerId: string | null;
    ownerName: string;
    questions: UiQuestion[];
    decisions: QuestionEditDecisions | undefined;
  },
): Promise<QuestionEditAssessment> {
  const ids = Array.from(new Set(input.questions.map((question) => question.id).filter((id): id is string => isUuid(id))));
  const previousById = ids.length === 0
    ? new Map<string, UiQuestion>()
    : input.kind === "module"
      ? await fetchQuestionsByIds(dbLike, ids, input.scope)
      : await fetchSharedSpezialfragenByIds(dbLike, ids, input.scope);
  const edited: Array<{ id: string; previous: UiQuestion; next: UiQuestion; changes: string[] }> = [];
  for (const question of input.questions) {
    if (!question.id) continue;
    const previous = previousById.get(question.id);
    if (!previous) continue;
    const next = input.kind === "module"
      ? normalizeSingleChoiceAvailabilityForScope(question, input.scope, previous)
      : question;
    const changes = questionChangeKeys(previous, next, input.kind === "fragebogen");
    if (changes.length === 0) continue;
    edited.push({ id: question.id, previous, next, changes });
  }
  const plan = planQuestionForks(
    edited.map((entry) => entry.id),
    input.questions,
    input.decisions,
    new Set(previousById.keys()),
  );
  if (plan.missingIds.length === 0) return { plan, previousById };

  const usage = await loadQuestionUsage(dbLike, edited.map((entry) => entry.id));
  const context: QuestionEditContext = {
    kind: input.kind,
    scope: input.scope,
    id: input.ownerId,
    name: input.ownerName,
    fragebogen: input.ownerId
      ? input.kind === "module"
        ? await loadFormsUsageForModule(dbLike, input.scope, input.ownerId)
        : await loadFormUsageForFragebogen(dbLike, input.scope, input.ownerId)
      : [],
  };
  const textById = new Map(input.questions.map((question) => [question.id ?? "", question.text]));
  const conflicts: QuestionEditConflict[] = edited.map((entry) => {
    const where = usage.get(entry.id) ?? { modules: [], spezialIn: [] };
    return {
      id: entry.id,
      textBefore: entry.previous.text,
      textAfter: entry.next.text,
      changes: entry.changes,
      otherModules: where.modules.filter((module) => !(input.kind === "module" && module.id === input.ownerId)),
      otherSpezialIn: where.spezialIn.filter((form) => !(input.kind === "fragebogen" && form.id === input.ownerId)),
      ruleDependents: transitiveRuleDependents(entry.id, input.questions)
        .filter((id) => previousById.has(id))
        .map((id) => ({ id, text: textById.get(id) ?? "" })),
    };
  });
  throw new QuestionEditDecisionRequiredError(context, conflicts);
}

/** Input for saving an edited question as a new question; keeps flags the editor may not send. */
function forkedQuestionInput(source: UiQuestion, previous: UiQuestion | null | undefined): UiQuestion {
  return {
    ...source,
    id: undefined,
    redSurvey: source.redSurvey !== undefined ? source.redSurvey : previous?.redSurvey ?? undefined,
    singleChoiceAvailability: source.singleChoiceAvailability !== undefined
      ? source.singleChoiceAvailability
      : previous?.singleChoiceAvailability ?? undefined,
    singleChoiceAvailabilityType: source.singleChoiceAvailabilityType !== undefined
      ? source.singleChoiceAvailabilityType
      : previous?.singleChoiceAvailabilityType ?? undefined,
  };
}

async function insertQuestionAnswerHistoryTx(
  tx: DbTx,
  input: {
    now: Date;
    changeKind: AnswerHistoryChangeKind;
    questionId: string | null;
    fragebogenId: string | null;
    spezialItemId: string | null;
    previous: AnswerStateSnapshot;
    next: AnswerStateSnapshot;
  },
) {
  if (!(await ensureQuestionAnswerHistoryReady())) return;
  await tx.insert(questionAnswerHistory).values({
    questionId: input.questionId,
    fragebogenId: input.fragebogenId,
    spezialItemId: input.spezialItemId,
    changeKind: input.changeKind,
    previousQuestionType: input.previous.questionType,
    nextQuestionType: input.next.questionType,
    previousAnswerState: input.previous as unknown as Record<string, unknown>,
    nextAnswerState: input.next as unknown as Record<string, unknown>,
    changedAt: input.now,
    isDeleted: false,
    deletedAt: null,
    createdAt: input.now,
    updatedAt: input.now,
  });
}

function normalizeAndRemapRuleRef(
  ref: string | undefined,
  idMap: Map<string, string>,
  fieldName: "trigger" | "target",
): string {
  const raw = (ref ?? "").trim();
  if (raw.length === 0) return "";
  const remapped = idMap.get(raw) ?? raw;
  if (!isUuid(remapped)) {
    if (fieldName === "trigger") {
      throw new DomainValidationError("Regel-Trigger verweist auf eine unbekannte Frage-ID.");
    }
    throw new DomainValidationError("Regel-Ziel verweist auf eine unbekannte Frage-ID.");
  }
  return remapped;
}

function remapAndValidateQuestionRules(
  rules: UiQuestion["rules"],
  idMap: Map<string, string>,
  sourceQuestionId?: string,
  questionOrderById?: Map<string, number>,
): UiQuestion["rules"] {
  const remappedRules: UiQuestion["rules"] = [];
  const sourceOrderIndex = sourceQuestionId ? questionOrderById?.get(sourceQuestionId) : undefined;
  for (const rule of rules) {
    const triggerQuestionId = normalizeAndRemapRuleRef(rule.triggerQuestionId, idMap, "trigger");
    const targetQuestionIds = Array.from(
      new Set(
        rule.targetQuestionIds
          .map((targetQuestionId) => normalizeAndRemapRuleRef(targetQuestionId, idMap, "target"))
          .filter((targetQuestionId) => targetQuestionId.length > 0),
      ),
    );
    if (sourceQuestionId && targetQuestionIds.includes(sourceQuestionId)) {
      throw new DomainValidationError("Regeln dürfen nicht auf dieselbe Frage verweisen.");
    }
    if (sourceQuestionId && sourceOrderIndex != null) {
      for (const targetQuestionId of targetQuestionIds) {
        const targetOrderIndex = questionOrderById?.get(targetQuestionId);
        if (targetOrderIndex == null || targetOrderIndex <= sourceOrderIndex) {
          throw new DomainValidationError("Betroffene Fragen müssen nach der auslösenden Frage im Modul kommen.");
        }
      }
    }
    remappedRules.push({
      ...rule,
      triggerQuestionId,
      targetQuestionIds,
    });
  }
  return remappedRules;
}

async function persistQuestionRulesTx(
  tx: DbTx,
  questionId: string,
  rules: UiQuestion["rules"],
  now: Date,
) {
  const previousRuleRows = await tx
    .select({ id: questionRules.id })
    .from(questionRules)
    .where(and(eq(questionRules.questionId, questionId), eq(questionRules.isDeleted, false)));
  const previousRuleIds = previousRuleRows.map((row) => row.id);
  if (previousRuleIds.length > 0) {
    await tx
      .update(questionRuleTargets)
      .set({
        isDeleted: true,
        deletedAt: now,
        updatedAt: now,
      })
      .where(and(inArray(questionRuleTargets.ruleId, previousRuleIds), eq(questionRuleTargets.isDeleted, false)));
  }
  await tx
    .update(questionRules)
    .set({
      isDeleted: true,
      deletedAt: now,
      updatedAt: now,
    })
    .where(and(eq(questionRules.questionId, questionId), eq(questionRules.isDeleted, false)));

  const nextRules = rules.map((rule, orderIndex) => ({
    id: randomUUID(),
    questionId,
    triggerQuestionId: isUuid(rule.triggerQuestionId) ? rule.triggerQuestionId : null,
    operator: rule.operator,
    triggerValue: rule.triggerValue || null,
    triggerValueMax: rule.triggerValueMax || null,
    action: rule.action,
    orderIndex,
    isDeleted: false,
    deletedAt: null,
    createdAt: now,
    updatedAt: now,
  }));
  if (nextRules.length === 0) return;

  await tx.insert(questionRules).values(nextRules);
  const nextTargets = nextRules.flatMap((savedRule, ruleIndex) =>
    rules[ruleIndex]!.targetQuestionIds.map((targetQuestionId, orderIndex) => ({
      id: randomUUID(),
      ruleId: savedRule.id,
      targetQuestionId,
      orderIndex,
      isDeleted: false,
      deletedAt: null,
      createdAt: now,
      updatedAt: now,
    })),
  );
  if (nextTargets.length > 0) {
    await tx.insert(questionRuleTargets).values(nextTargets);
  }
}

function pickScopeConfig(scope: Scope) {
  if (scope === "main") {
    return {
      moduleTable: moduleMain,
      linkTable: moduleMainQuestion,
      fbTable: fragebogenMain,
      fbModuleLink: fragebogenMainModule,
      spezialLink: fragebogenMainSpezialQuestion,
    };
  }
  if (scope === "kuehler") {
    return {
      moduleTable: moduleKuehler,
      linkTable: moduleKuehlerQuestion,
      fbTable: fragebogenKuehler,
      fbModuleLink: fragebogenKuehlerModule,
      spezialLink: fragebogenKuehlerSpezialQuestion,
    };
  }
  if (scope === "mhd") {
    return {
      moduleTable: moduleMhd,
      linkTable: moduleMhdQuestion,
      fbTable: fragebogenMhd,
      fbModuleLink: fragebogenMhdModule,
      spezialLink: fragebogenMhdSpezialQuestion,
    };
  }
  return {
    moduleTable: moduleDurcharbeit,
    linkTable: moduleDurcharbeitQuestion,
    fbTable: fragebogenDurcharbeit,
    fbModuleLink: fragebogenDurcharbeitModule,
    spezialLink: fragebogenDurcharbeitSpezialQuestion,
  };
}

function normalizeSingleChoiceAvailabilityForScope(
  question: UiQuestion,
  scope: Scope,
  previousQuestion: UiQuestion | null,
): UiQuestion {
  if (scope === "main" || scope === "durcharbeit") return question;
  return {
    ...question,
    singleChoiceAvailability: previousQuestion?.singleChoiceAvailability ?? false,
    singleChoiceAvailabilityType: previousQuestion?.singleChoiceAvailabilityType ?? null,
  };
}

async function upsertModuleQuestionChainsTx(
  tx: DbTx,
  input: {
    scope: Scope;
    moduleId: string;
    questionChainInputs: Array<{ questionId: string; chains?: string[] }>;
  },
) {
  if (!(await ensureModuleQuestionChainsReady())) return;
  const now = new Date();
  await tx
    .update(moduleQuestionChains)
    .set({
      isDeleted: true,
      deletedAt: now,
      updatedAt: now,
    })
    .where(
      and(
        eq(moduleQuestionChains.scope, input.scope),
        eq(moduleQuestionChains.moduleId, input.moduleId),
        eq(moduleQuestionChains.isDeleted, false),
      ),
    );

  for (const chainInput of input.questionChainInputs) {
    const chains = normalizeChainDbNames(chainInput.chains);
    if (chains.length === 0) continue;
    for (const chainDbName of chains) {
      await tx
        .insert(moduleQuestionChains)
        .values({
          scope: input.scope,
          moduleId: input.moduleId,
          questionId: chainInput.questionId,
          chainDbName,
          isDeleted: false,
          deletedAt: null,
          createdAt: now,
          updatedAt: now,
        });
    }
  }
}

async function fetchSharedSpezialfragenByIds(
  dbLike: DbLike,
  ids: string[],
  scope?: Scope,
): Promise<Map<string, UiQuestion>> {
  const uniqueIds = Array.from(new Set(ids.filter(isUuid)));
  if (uniqueIds.length === 0) return new Map();

  const [hydrated, legacyRows] = await Promise.all([
    fetchQuestionsByIds(dbLike, uniqueIds, scope),
    dbLike
      .select({
        id: questionBankShared.id,
        chains: questionBankShared.chains,
        config: questionBankShared.config,
        rules: questionBankShared.rules,
        scoring: questionBankShared.scoring,
      })
      .from(questionBankShared)
      .where(
        and(
          inArray(questionBankShared.id, uniqueIds),
          eq(questionBankShared.isDeleted, false),
          ...(scope ? [questionPoolCondition(scope)] : []),
        ),
      ),
  ]);

  // Inline Spezialfragen stored their complete graph in JSON. Until a migrated
  // question is edited once, retain those values as the fallback source.
  for (const legacy of legacyRows) {
    const question = hydrated.get(legacy.id);
    if (!question) continue;
    const legacyConfig = (legacy.config ?? {}) as Record<string, unknown>;
    const hydratedTagIds = parseArrayField(question.config?.tagIds);
    const legacyTagIds = parseArrayField(legacyConfig.tagIds);
    hydrated.set(legacy.id, {
      ...question,
      chains: legacy.chains ?? undefined,
      config:
        question.type === "photo" && hydratedTagIds.length === 0 && legacyTagIds.length > 0
          ? { ...question.config, tagIds: legacyTagIds, tagsEnabled: Boolean(legacyConfig.tagsEnabled) }
          : question.config,
      rules: (question.rules?.length ?? 0) > 0 ? question.rules : ((legacy.rules ?? []) as UiQuestion["rules"]),
      scoring:
        Object.keys(question.scoring ?? {}).length > 0
          ? question.scoring
          : ((legacy.scoring ?? {}) as UiQuestion["scoring"]),
    });
  }
  return hydrated;
}

async function saveSharedSpezialfragenTx(
  tx: DbTx,
  scope: Scope,
  fragebogenId: string,
  incomingSpezialfragen: UiQuestion[],
  forkIds: ReadonlySet<string> = new Set(),
) {
  const now = new Date();
  const linkTable = pickScopeConfig(scope).spezialLink as typeof fragebogenMainSpezialQuestion;
  // "Als neue Frage": the edited Spezialfrage gets a new ID in this questionnaire only.
  const forkIdMap = new Map(Array.from(forkIds).map((id) => [id, randomUUID()]));
  const spezialfragen = forkIdMap.size === 0
    ? incomingSpezialfragen
    : incomingSpezialfragen.map((question) =>
        remapRuleReferences({ ...question, id: question.id ? forkIdMap.get(question.id) ?? question.id : question.id }, forkIdMap));
  const parsedQuestions = spezialfragen.map((spezial) => {
    const parsed = questionSchema.parse(spezial);
    validateQuestionDomain(parsed);
    return parsed;
  });
  let normalizedQuestions: ReturnType<typeof canonicalizeSpezialfragenIds<UiQuestion>>;
  try {
    normalizedQuestions = canonicalizeSpezialfragenIds(parsedQuestions);
  } catch (error) {
    throw new DomainValidationError(error instanceof Error ? error.message : "Spezialfrage-ID ist ungültig.");
  }

  for (const parsed of normalizedQuestions) {
    for (const rule of parsed.rules ?? []) {
      if (rule.triggerQuestionId && !isUuid(rule.triggerQuestionId)) {
        throw new DomainValidationError("Spezialfrage-Regeltrigger muss eine gültige UUID sein.");
      }
      ensureAllUuids(rule.targetQuestionIds, "Spezialfrage-Regelziel");
      if (rule.triggerQuestionId === parsed.id || rule.targetQuestionIds.includes(parsed.id)) {
        throw new DomainValidationError("Spezialfrage-Regeln dürfen nicht auf sich selbst verweisen.");
      }
    }
  }

  // Reserve every new UUID first so two newly-created Spezialfragen can safely
  // reference each other through conditional rules in one transaction.
  const existingRows = normalizedQuestions.length > 0
    ? await tx
        .select({ id: questionBankShared.id, poolScope: questionBankShared.poolScope })
        .from(questionBankShared)
        .where(inArray(questionBankShared.id, normalizedQuestions.map((question) => question.id)))
    : [];
  const wrongPoolQuestion = existingRows.find((row) => row.poolScope !== questionPoolScope(scope));
  if (wrongPoolQuestion) {
    throw new DomainValidationError(
      scope === "durcharbeit"
        ? "Mindestens eine Spezialfrage gehört nicht zum Durcharbeit-Fragenpool."
        : "Durcharbeit-Spezialfragen dürfen in diesem Fragebogentyp nicht verwendet werden.",
    );
  }
  const existingIds = new Set(existingRows.map((row) => row.id));
  for (const parsed of normalizedQuestions) {
    if (existingIds.has(parsed.id)) continue;
    await tx.insert(questionBankShared).values({
      id: parsed.id,
      questionType: parsed.type,
      text: parsed.text,
      required: parsed.required,
      redSurvey: parsed.redSurvey ?? null,
      singleChoiceAvailability: parsed.singleChoiceAvailability ?? null,
      singleChoiceAvailabilityType: parsed.singleChoiceAvailabilityType ?? null,
      chains: parsed.chains && parsed.chains.length > 0 ? parsed.chains : null,
      config: parsed.config ?? {},
      rules: parsed.rules ?? [],
      scoring: parsed.scoring ?? {},
      isSpezial: true,
      poolScope: questionPoolScope(scope),
      isDeleted: false,
      createdAt: now,
      updatedAt: now,
    });
  }

  const submittedIds = new Set<string>();
  for (const [orderIndex, parsed] of normalizedQuestions.entries()) {
    const saved = await upsertQuestionGraphTx(tx, parsed, scope);
    if (!saved.id) throw new Error("Spezialfrage konnte nach dem Speichern nicht geladen werden.");
    const savedId = saved.id;
    submittedIds.add(savedId);
    await tx
      .update(questionBankShared)
      .set({
        chains: parsed.chains && parsed.chains.length > 0 ? parsed.chains : null,
        isSpezial: true,
        isDeleted: false,
        updatedAt: now,
      })
      .where(eq(questionBankShared.id, savedId));
    await tx
      .insert(linkTable)
      .values({
        fragebogenId,
        questionId: savedId,
        orderIndex,
        isDeleted: false,
        deletedAt: null,
        createdAt: now,
        updatedAt: now,
      })
      .onConflictDoUpdate({
        target: [linkTable.fragebogenId, linkTable.questionId],
        set: { orderIndex, isDeleted: false, deletedAt: null, updatedAt: now },
      });
  }

  const activeLinks = await tx
    .select({ questionId: linkTable.questionId })
    .from(linkTable)
    .where(
      and(
        eq(linkTable.fragebogenId, fragebogenId),
        eq(linkTable.isDeleted, false),
      ),
    );
  for (const link of activeLinks) {
    if (submittedIds.has(link.questionId)) continue;
    await tx
      .update(linkTable)
      .set({ isDeleted: true, deletedAt: now, updatedAt: now })
      .where(
        and(
          eq(linkTable.fragebogenId, fragebogenId),
          eq(linkTable.questionId, link.questionId),
        ),
      );
  }
}

async function loadSharedSpezialfragenByFragebogenIds(
  dbLike: DbLike,
  scope: Scope,
  ids: string[],
): Promise<Map<string, UiQuestion[]>> {
  const validIds = Array.from(new Set(ids.filter(isUuid)));
  const output = new Map<string, UiQuestion[]>();
  if (validIds.length === 0) return output;
  const linkTable = pickScopeConfig(scope).spezialLink as typeof fragebogenMainSpezialQuestion;

  const links = await dbLike
    .select({
      fragebogenId: linkTable.fragebogenId,
      questionId: linkTable.questionId,
      orderIndex: linkTable.orderIndex,
    })
    .from(linkTable)
    .where(
      and(
        inArray(linkTable.fragebogenId, validIds),
        eq(linkTable.isDeleted, false),
      ),
    )
    .orderBy(
      asc(linkTable.fragebogenId),
      asc(linkTable.orderIndex),
    );
  const questions = await fetchSharedSpezialfragenByIds(dbLike, links.map((link) => link.questionId), scope);
  for (const link of links) {
    const question = questions.get(link.questionId);
    if (!question) continue;
    const current = output.get(link.fragebogenId) ?? [];
    current.push(question);
    output.set(link.fragebogenId, current);
  }
  return output;
}

async function fetchQuestionsByIds(
  dbLike: DbLike,
  ids: string[],
  scope?: Scope,
): Promise<Map<string, UiQuestion>> {
  const uniqueIds = Array.from(new Set(ids.filter(isUuid)));
  if (uniqueIds.length === 0) return new Map();
  const hasSingleChoiceAvailabilityColumn = await ensureQuestionBankSingleChoiceAvailabilityColumnReady();
  const hasSingleChoiceAvailabilityTypeColumn = hasSingleChoiceAvailabilityColumn
    ? await ensureQuestionBankSingleChoiceAvailabilityTypeColumnReady()
    : false;

  const baseRows = hasSingleChoiceAvailabilityColumn && hasSingleChoiceAvailabilityTypeColumn
    ? await dbLike
        .select({
          id: questionBankShared.id,
          questionType: questionBankShared.questionType,
          text: questionBankShared.text,
          required: questionBankShared.required,
          redSurvey: questionBankShared.redSurvey,
          singleChoiceAvailability: questionBankShared.singleChoiceAvailability,
          singleChoiceAvailabilityType: questionBankShared.singleChoiceAvailabilityType,
          poolScope: questionBankShared.poolScope,
          config: questionBankShared.config,
        })
        .from(questionBankShared)
        .where(and(eq(questionBankShared.isDeleted, false), inArray(questionBankShared.id, uniqueIds)))
    : hasSingleChoiceAvailabilityColumn
      ? await dbLike
          .select({
            id: questionBankShared.id,
            questionType: questionBankShared.questionType,
            text: questionBankShared.text,
            required: questionBankShared.required,
            redSurvey: questionBankShared.redSurvey,
            singleChoiceAvailability: questionBankShared.singleChoiceAvailability,
            singleChoiceAvailabilityType: sql<string | null>`null::text`.as("single_choice_availability_type"),
            poolScope: questionBankShared.poolScope,
            config: questionBankShared.config,
          })
          .from(questionBankShared)
          .where(and(eq(questionBankShared.isDeleted, false), inArray(questionBankShared.id, uniqueIds)))
    : await dbLike
        .select({
          id: questionBankShared.id,
          questionType: questionBankShared.questionType,
          text: questionBankShared.text,
          required: questionBankShared.required,
          redSurvey: questionBankShared.redSurvey,
          singleChoiceAvailability: sql<boolean | null>`null::boolean`.as("single_choice_availability"),
          singleChoiceAvailabilityType: sql<string | null>`null::text`.as("single_choice_availability_type"),
          poolScope: questionBankShared.poolScope,
          config: questionBankShared.config,
        })
        .from(questionBankShared)
        .where(and(eq(questionBankShared.isDeleted, false), inArray(questionBankShared.id, uniqueIds)));
  const scopedBaseRows = scope
    ? baseRows.filter((row) => row.poolScope === questionPoolScope(scope))
    : baseRows;
  if (scopedBaseRows.length === 0) return new Map();

  const questionIds = scopedBaseRows.map((row) => row.id);
  const hasZweitplatzierungColumn = await hasQuestionScoringZweitplatzierungColumn();
  const hasMitbewerberabfrageColumn = await hasQuestionScoringMitbewerberabfrageColumn();
  const matrixRows = await dbLike
    .select()
    .from(questionMatrix)
    .where(and(inArray(questionMatrix.questionId, questionIds), eq(questionMatrix.isDeleted, false)));
  const scoringRows = await dbLike
    .select({
      questionId: questionScoring.questionId,
      scoreKey: questionScoring.scoreKey,
      ipp: questionScoring.ipp,
      zweitplatzierung: hasZweitplatzierungColumn
        ? questionScoring.zweitplatzierung
        : sql<string | null>`null::numeric`.as("zweitplatzierung"),
      mitbewerberabfrage: hasMitbewerberabfrageColumn
        ? questionScoring.mitbewerberabfrage
        : sql<string | null>`null::numeric`.as("mitbewerberabfrage"),
      boni: questionScoring.boni,
    })
    .from(questionScoring)
    .where(and(inArray(questionScoring.questionId, questionIds), eq(questionScoring.isDeleted, false)));
  const ruleRows = await dbLike
    .select()
    .from(questionRules)
    .where(and(inArray(questionRules.questionId, questionIds), eq(questionRules.isDeleted, false)))
    .orderBy(asc(questionRules.questionId), asc(questionRules.orderIndex));
  const attachmentRows = await dbLike
    .select()
    .from(questionAttachments)
    .where(and(inArray(questionAttachments.questionId, questionIds), eq(questionAttachments.isDeleted, false)))
    .orderBy(asc(questionAttachments.questionId), asc(questionAttachments.orderIndex));
  const tagRows = await dbLike
    .select()
    .from(questionPhotoTags)
    .where(and(inArray(questionPhotoTags.questionId, questionIds), eq(questionPhotoTags.isDeleted, false)));

  const ruleIds = ruleRows.map((row) => row.id);
  const targetRows =
    ruleIds.length === 0
      ? []
      : await dbLike
          .select()
          .from(questionRuleTargets)
          .where(and(inArray(questionRuleTargets.ruleId, ruleIds), eq(questionRuleTargets.isDeleted, false)))
          .orderBy(asc(questionRuleTargets.ruleId), asc(questionRuleTargets.orderIndex));

  const matrixByQuestion = new Map(matrixRows.map((row) => [row.questionId, row]));
  const scoringByQuestion = new Map<
    string,
    Record<string, { ipp?: number; zweitplatzierung?: number; mitbewerberabfrage?: number; boni?: number }>
  >();
  for (const row of scoringRows) {
    const current = scoringByQuestion.get(row.questionId) ?? {};
    const value: { ipp?: number; zweitplatzierung?: number; mitbewerberabfrage?: number; boni?: number } = {};
    if (row.ipp != null) value.ipp = Number(row.ipp);
    if (row.zweitplatzierung != null) value.zweitplatzierung = Number(row.zweitplatzierung);
    if (row.mitbewerberabfrage != null) value.mitbewerberabfrage = Number(row.mitbewerberabfrage);
    if (row.boni != null) value.boni = Number(row.boni);
    current[row.scoreKey] = value;
    scoringByQuestion.set(row.questionId, current);
  }

  const targetsByRule = new Map<string, string[]>();
  for (const target of targetRows) {
    const current = targetsByRule.get(target.ruleId) ?? [];
    current.push(target.targetQuestionId);
    targetsByRule.set(target.ruleId, current);
  }

  const rulesByQuestion = new Map<string, UiQuestion["rules"]>();
  for (const rule of ruleRows) {
    const current = rulesByQuestion.get(rule.questionId) ?? [];
    current.push({
      id: rule.id,
      triggerQuestionId: rule.triggerQuestionId ?? "",
      operator: rule.operator,
      triggerValue: rule.triggerValue ?? "",
      triggerValueMax: rule.triggerValueMax ?? "",
      action: rule.action,
      targetQuestionIds: targetsByRule.get(rule.id) ?? [],
    });
    rulesByQuestion.set(rule.questionId, current);
  }

  const attachmentsByQuestion = new Map<string, string[]>();
  for (const attachment of attachmentRows) {
    const current = attachmentsByQuestion.get(attachment.questionId) ?? [];
    current.push(attachment.payload);
    attachmentsByQuestion.set(attachment.questionId, current);
  }

  const tagsByQuestion = new Map<string, string[]>();
  for (const tag of tagRows) {
    const current = tagsByQuestion.get(tag.questionId) ?? [];
    current.push(tag.photoTagId);
    tagsByQuestion.set(tag.questionId, current);
  }

  const output = new Map<string, UiQuestion>();
  for (const base of scopedBaseRows) {
    const config = { ...(base.config ?? {}) } as Record<string, unknown>;
    const matrix = matrixByQuestion.get(base.id);
    if (matrix) {
      config.matrixSubtype = matrix.matrixSubtype;
      config.rows = matrix.rows;
      config.columns = matrix.columns;
    }
    const images = attachmentsByQuestion.get(base.id);
    if (images && images.length > 0) {
      config.images = images;
    }
    const tagIds = tagsByQuestion.get(base.id);
    if (String(base.questionType) === "photo") {
      config.tagsEnabled = (tagIds?.length ?? 0) > 0 || Boolean(config.tagsEnabled);
      config.tagIds = tagIds ?? [];
    }

    output.set(base.id, {
      id: base.id,
      type: base.questionType as UiQuestion["type"],
      text: base.text,
      required: base.required,
      redSurvey: base.redSurvey,
      singleChoiceAvailability: base.singleChoiceAvailability,
      singleChoiceAvailabilityType: normalizeSingleChoiceAvailabilityType(base.singleChoiceAvailabilityType),
      config,
      rules: rulesByQuestion.get(base.id) ?? [],
      scoring: scoringByQuestion.get(base.id) ?? {},
      chains: undefined,
    });
  }
  return output;
}

async function upsertQuestionGraphTx(
  tx: DbTx,
  input: UiQuestion,
  scope: Scope = "main",
  options: {
    recordAnswerHistory?: boolean;
    previousQuestion?: UiQuestion | null;
    hydrate?: boolean;
    persistRules?: boolean;
  } = {},
): Promise<UiQuestion> {
  const parsed = questionSchema.parse(input);
  validateQuestionDomain(parsed);

  let questionId = parsed.id && isUuid(parsed.id) ? parsed.id : null;
  if (questionId) {
    const [existing] = await tx
      .select({ id: questionBankShared.id, poolScope: questionBankShared.poolScope })
      .from(questionBankShared)
      .where(eq(questionBankShared.id, questionId))
      .limit(1);
    if (!existing) {
      questionId = null;
    } else if (existing.poolScope !== questionPoolScope(scope)) {
      throw new DomainValidationError(
        scope === "durcharbeit"
          ? "Diese Frage gehört nicht zum Durcharbeit-Fragenpool."
          : "Durcharbeit-Fragen dürfen in diesem Fragebogentyp nicht verwendet werden.",
      );
    }
  }

  const now = new Date();
  const config = { ...(parsed.config ?? {}) } as Record<string, unknown>;
  const images = parseArrayField(config.images);
  const matrixRows = parseArrayField(config.rows);
  const matrixColumns = parseArrayField(config.columns);
  const matrixSubtype = typeof config.matrixSubtype === "string" ? config.matrixSubtype : "toggle";
  const rawTagIds = parseArrayField(config.tagIds);
  ensureAllUuids(rawTagIds, "Foto-Tag");
  const tagIds = Array.from(new Set(rawTagIds));

  const rules = parsed.rules ?? [];
  for (const rule of rules) {
    if (rule.triggerQuestionId && !isUuid(rule.triggerQuestionId)) {
      throw new DomainValidationError("Regel-Trigger muss eine gültige Frage-ID sein.");
    }
    ensureAllUuids(rule.targetQuestionIds, "Regel-Ziel");
  }
  const referencedIds = rules.flatMap((rule) => [
    ...(rule.triggerQuestionId ? [rule.triggerQuestionId] : []),
    ...rule.targetQuestionIds,
  ]);
  if (questionId && rules.some((rule) => rule.targetQuestionIds.includes(questionId!))) {
    throw new DomainValidationError("Regeln dürfen nicht auf dieselbe Frage verweisen.");
  }
  await ensureQuestionRefsExist(tx, referencedIds, scope);
  await ensurePhotoTagsActive(tx, tagIds);

  const previousQuestion = options.previousQuestion !== undefined
    ? options.previousQuestion
    : questionId && isUuid(questionId)
      ? (await fetchQuestionsByIds(tx, [questionId], scope)).get(questionId) ?? null
      : null;
  const hasZweitplatzierungColumn = await hasQuestionScoringZweitplatzierungColumn();
  const hasMitbewerberabfrageColumn = await hasQuestionScoringMitbewerberabfrageColumn();
  const hasSingleChoiceAvailabilityColumn = await ensureQuestionBankSingleChoiceAvailabilityColumnReady();
  const hasSingleChoiceAvailabilityTypeColumn = hasSingleChoiceAvailabilityColumn
    ? await ensureQuestionBankSingleChoiceAvailabilityTypeColumnReady()
    : false;
  const nextRedSurvey =
    parsed.type === "yesno"
      ? parsed.redSurvey === undefined
        ? questionId
          ? (previousQuestion?.redSurvey ?? null)
          : false
        : parsed.redSurvey
      : false;
  const nextSingleChoiceAvailability = hasSingleChoiceAvailabilityColumn
    ? parsed.type === "single"
      ? parsed.singleChoiceAvailability === undefined
        ? questionId
          ? (previousQuestion?.singleChoiceAvailability ?? null)
          : false
        : parsed.singleChoiceAvailability
      : false
    : false;
  const nextSingleChoiceAvailabilityType = hasSingleChoiceAvailabilityTypeColumn
    ? parsed.type === "single"
      ? nextSingleChoiceAvailability === true
        ? parsed.singleChoiceAvailabilityType === undefined
          ? questionId
            ? (previousQuestion?.singleChoiceAvailabilityType ?? null)
            : null
          : parsed.singleChoiceAvailabilityType
        : null
      : null
    : null;

  const canKeepLegacyAvailabilityType =
    previousQuestion?.singleChoiceAvailability === true
    && (previousQuestion?.singleChoiceAvailabilityType ?? null) == null
    && parsed.singleChoiceAvailabilityType === undefined;
  if (
    hasSingleChoiceAvailabilityTypeColumn
    && nextSingleChoiceAvailability === true
    && !nextSingleChoiceAvailabilityType
    && !canKeepLegacyAvailabilityType
  ) {
    throw new DomainValidationError("Bei aktiver Verfügbarkeitsabfrage muss ein Typ ausgewählt werden.");
  }

  if (nextSingleChoiceAvailability === true) {
    config.options = [...SINGLE_CHOICE_AVAILABILITY_OPTIONS];
  }

  const cleanConfig = sanitizeQuestionConfig(config);
  if (previousQuestion && questionId && options.recordAnswerHistory !== false) {
    const previous = extractAnswerState(previousQuestion.type, previousQuestion.config ?? {}, previousQuestion.scoring ?? {});
    const next = extractAnswerState(parsed.type, cleanConfig, parsed.scoring ?? {});
    if (hasAnswerStateChanged(previous, next)) {
      await insertQuestionAnswerHistoryTx(tx, {
        now,
        changeKind: previous.questionType === next.questionType ? "answer_edit" : "type_change",
        questionId,
        fragebogenId: null,
        spezialItemId: null,
        previous,
        next,
      });
    }
  }
  if (questionId) {
    await tx
      .update(questionBankShared)
      .set({
        questionType: parsed.type,
        text: parsed.text,
        required: parsed.required,
        redSurvey: nextRedSurvey,
        ...(hasSingleChoiceAvailabilityColumn
          ? { singleChoiceAvailability: nextSingleChoiceAvailability }
          : {}),
        ...(hasSingleChoiceAvailabilityTypeColumn
          ? { singleChoiceAvailabilityType: nextSingleChoiceAvailabilityType }
          : {}),
        config: cleanConfig,
        rules: [],
        scoring: {},
        updatedAt: now,
      })
      .where(eq(questionBankShared.id, questionId));
  } else {
    const [created] = await tx
      .insert(questionBankShared)
      .values({
        questionType: parsed.type,
        text: parsed.text,
        required: parsed.required,
        redSurvey: nextRedSurvey,
        ...(hasSingleChoiceAvailabilityColumn
          ? { singleChoiceAvailability: nextSingleChoiceAvailability }
          : {}),
        ...(hasSingleChoiceAvailabilityTypeColumn
          ? { singleChoiceAvailabilityType: nextSingleChoiceAvailabilityType }
          : {}),
        config: cleanConfig,
        rules: [],
        scoring: {},
        poolScope: questionPoolScope(scope),
        createdAt: now,
        updatedAt: now,
      })
      .returning();
    if (!created) {
      throw new Error("Frage konnte nicht erstellt werden.");
    }
    questionId = created.id;
  }

  const scoringEntries = Object.entries(parsed.scoring ?? {});
  if (scoringEntries.length > 0) {
    await tx
      .insert(questionScoring)
      .values(scoringEntries.map(([scoreKey, value]) => ({
        questionId,
        scoreKey,
        ipp: value.ipp != null ? String(value.ipp) : null,
        ...(hasZweitplatzierungColumn
          ? { zweitplatzierung: value.zweitplatzierung != null ? String(value.zweitplatzierung) : null }
          : {}),
        ...(hasMitbewerberabfrageColumn
          ? { mitbewerberabfrage: value.mitbewerberabfrage != null ? String(value.mitbewerberabfrage) : null }
          : {}),
        boni: value.boni != null ? String(value.boni) : null,
        isDeleted: false,
        deletedAt: null,
        createdAt: now,
        updatedAt: now,
      })))
      .onConflictDoUpdate({
        target: [questionScoring.questionId, questionScoring.scoreKey],
        targetWhere: sql`${questionScoring.isDeleted} = false`,
        set: {
          ipp: sql`excluded.ipp`,
          ...(hasZweitplatzierungColumn ? { zweitplatzierung: sql`excluded.zweitplatzierung` } : {}),
          ...(hasMitbewerberabfrageColumn ? { mitbewerberabfrage: sql`excluded.mitbewerberabfrage` } : {}),
          boni: sql`excluded.boni`,
          updatedAt: now,
        },
      });
  }
  const activeScoreKeys = scoringEntries.map(([scoreKey]) => scoreKey);
  await tx
    .update(questionScoring)
    .set({ isDeleted: true, deletedAt: now, updatedAt: now })
    .where(
      and(
        eq(questionScoring.questionId, questionId),
        eq(questionScoring.isDeleted, false),
        ...(activeScoreKeys.length > 0 ? [notInArray(questionScoring.scoreKey, activeScoreKeys)] : []),
      ),
    );

  const dedupedRules = rules.map((rule) => ({
    ...rule,
    targetQuestionIds: Array.from(new Set(rule.targetQuestionIds)),
  }));
  if (options.persistRules !== false) {
    await persistQuestionRulesTx(tx, questionId, dedupedRules, now);
  }

  if (parsed.type === "matrix") {
    await tx
      .insert(questionMatrix)
      .values({
        questionId,
        matrixSubtype,
        rows: matrixRows,
        columns: matrixColumns,
        isDeleted: false,
        deletedAt: null,
        createdAt: now,
        updatedAt: now,
      })
      .onConflictDoUpdate({
        target: questionMatrix.questionId,
        set: {
          matrixSubtype,
          rows: matrixRows,
          columns: matrixColumns,
          isDeleted: false,
          deletedAt: null,
          updatedAt: now,
        },
      });
  } else {
    await tx
      .update(questionMatrix)
      .set({
        isDeleted: true,
        deletedAt: now,
        updatedAt: now,
      })
      .where(and(eq(questionMatrix.questionId, questionId), eq(questionMatrix.isDeleted, false)));
  }

  await tx
    .update(questionAttachments)
    .set({
      isDeleted: true,
      deletedAt: now,
      updatedAt: now,
    })
    .where(and(eq(questionAttachments.questionId, questionId), eq(questionAttachments.isDeleted, false)));
  if (images.length > 0) {
    await tx.insert(questionAttachments).values(
      images.map((payload, orderIndex) => ({
        questionId,
        payload,
        orderIndex,
        isDeleted: false,
        deletedAt: null,
        createdAt: now,
        updatedAt: now,
      })),
    );
  }

  if (tagIds.length > 0) {
    await tx
      .insert(questionPhotoTags)
      .values(tagIds.map((photoTagId) => ({
          questionId,
          photoTagId,
          isDeleted: false,
          deletedAt: null,
          createdAt: now,
          updatedAt: now,
      })))
      .onConflictDoUpdate({
        target: [questionPhotoTags.questionId, questionPhotoTags.photoTagId],
        set: { isDeleted: false, deletedAt: null, updatedAt: now },
      });
  }
  await tx
    .update(questionPhotoTags)
    .set({ isDeleted: true, deletedAt: now, updatedAt: now })
    .where(
      and(
        eq(questionPhotoTags.questionId, questionId),
        eq(questionPhotoTags.isDeleted, false),
        ...(tagIds.length > 0 ? [notInArray(questionPhotoTags.photoTagId, tagIds)] : []),
      ),
    );

  if (options.hydrate === false) {
    return {
      ...parsed,
      id: questionId,
      redSurvey: nextRedSurvey,
      singleChoiceAvailability: nextSingleChoiceAvailability,
      singleChoiceAvailabilityType: nextSingleChoiceAvailabilityType,
      config: cleanConfig,
      rules: dedupedRules,
    };
  }

  const hydrated = await fetchQuestionsByIds(tx, [questionId], scope);
  const output = hydrated.get(questionId);
  if (!output) throw new Error("Frage konnte nach dem Speichern nicht geladen werden.");
  return output;
}

async function validateModuleIdsExist(tx: DbTx, scope: Scope, moduleIds: string[]) {
  ensureAllUuids(moduleIds, "Modul");
  const uniqueIds = Array.from(new Set(moduleIds));
  if (uniqueIds.length === 0) return;
  const cfg = pickScopeConfig(scope);
  const rows = await tx
    .select({ id: (cfg.moduleTable as AnyTable).id })
    .from(cfg.moduleTable as AnyTable)
    .where(and(inArray((cfg.moduleTable as AnyTable).id, uniqueIds), eq((cfg.moduleTable as AnyTable).isDeleted, false)));
  const found = new Set(rows.map((row) => row.id));
  const missing = uniqueIds.filter((id) => !found.has(id));
  if (missing.length > 0) {
    throw new DomainValidationError("Mindestens ein Modul existiert im Zielbereich nicht.");
  }
}

function normalizeSchedule(input: Pick<UiFragebogen, "scheduleType" | "startDate" | "endDate">) {
  if (input.scheduleType === "always") {
    return { scheduleType: "always" as const, startDate: null, endDate: null };
  }
  if (!input.startDate || !input.endDate) {
    throw new DomainValidationError("Geplante Fragebögen benötigen Start- und Enddatum.");
  }
  const startDate = parseIsoDateOrThrow(input.startDate, "startDate");
  const endDate = parseIsoDateOrThrow(input.endDate, "endDate");
  if (startDate > endDate) {
    throw new DomainValidationError("Das Startdatum darf nicht nach dem Enddatum liegen.");
  }
  return { scheduleType: "scheduled" as const, startDate, endDate };
}

export async function fetchModulesUi(scope: Scope, ids?: string[]): Promise<UiModule[]> {
  const cfg = pickScopeConfig(scope);
  const validIds = ids ? Array.from(new Set(ids.filter(isUuid))) : [];
  const moduleRows = await db
    .select()
    .from(cfg.moduleTable as AnyTable)
    .where(
      ids
        ? and(eq((cfg.moduleTable as AnyTable).isDeleted, false), inArray((cfg.moduleTable as AnyTable).id, validIds))
        : eq((cfg.moduleTable as AnyTable).isDeleted, false),
    )
    .orderBy(desc((cfg.moduleTable as AnyTable).createdAt));
  if (moduleRows.length === 0) return [];

  const catalogStates = await readModuleCatalogState(modelDatabase(db), scope);

  const moduleIds = moduleRows.map((row) => row.id);
  const links = await db
    .select()
    .from(cfg.linkTable as AnyTable)
    .where(
      and(
        inArray((cfg.linkTable as AnyTable).moduleId, moduleIds),
        eq((cfg.linkTable as AnyTable).isDeleted, false),
      ),
    )
    .orderBy(asc((cfg.linkTable as AnyTable).moduleId), asc((cfg.linkTable as AnyTable).orderIndex));

  const questionIds = Array.from(new Set(links.map((link) => link.questionId)));
  const questionMap = await fetchQuestionsByIds(db, questionIds, scope);
  const chainsReady = await ensureModuleQuestionChainsReady();
  const chainRows =
    moduleIds.length === 0 || !chainsReady
      ? []
      : await db
          .select({
            moduleId: moduleQuestionChains.moduleId,
            questionId: moduleQuestionChains.questionId,
            chainDbName: moduleQuestionChains.chainDbName,
          })
          .from(moduleQuestionChains)
          .where(
            and(
              eq(moduleQuestionChains.scope, scope),
              inArray(moduleQuestionChains.moduleId, moduleIds),
              eq(moduleQuestionChains.isDeleted, false),
            ),
          )
          .orderBy(
            asc(moduleQuestionChains.moduleId),
            asc(moduleQuestionChains.questionId),
            asc(moduleQuestionChains.chainDbName),
          );
  const chainsByModuleQuestion = new Map<string, string[]>();
  for (const row of chainRows) {
    const key = `${row.moduleId}:${row.questionId}`;
    const current = chainsByModuleQuestion.get(key) ?? [];
    current.push(row.chainDbName);
    chainsByModuleQuestion.set(key, current);
  }

  const usageTable: AnyTable =
    scope === "main"
      ? fragebogenMainModule
      : scope === "kuehler"
        ? fragebogenKuehlerModule
        : scope === "mhd"
          ? fragebogenMhdModule
          : fragebogenDurcharbeitModule;

  const usageRows = await db
    .select({
      moduleId: usageTable.moduleId,
      count: sql<number>`count(*)::int`,
    })
    .from(usageTable)
    .where(and(inArray(usageTable.moduleId, moduleIds), eq(usageTable.isDeleted, false)))
    .groupBy(usageTable.moduleId);
  const usageMap = new Map(usageRows.map((row) => [row.moduleId, Number(row.count)]));

  const linksByModule = new Map<string, string[]>();
  for (const link of links) {
    const current = linksByModule.get(link.moduleId) ?? [];
    current.push(link.questionId);
    linksByModule.set(link.moduleId, current);
  }

  return moduleRows.map((row) => ({
    id: row.id,
    name: row.name,
    description: row.description ?? "",
    revision: Number(row.revision ?? 1),
    catalogInactive: catalogStates.get(row.id) ?? false,
    createdAt: row.createdAt.toISOString(),
    usedInCount: usageMap.get(row.id) ?? 0,
    sectionKeywords: scope === "main" ? ((row as typeof moduleMain.$inferSelect).sectionKeywords ?? ["standard"]) : undefined,
    questions: (linksByModule.get(row.id) ?? [])
      .map((questionId) => {
        const question = questionMap.get(questionId);
        if (!question) return null;
        const chains = chainsByModuleQuestion.get(`${row.id}:${questionId}`);
        return {
          ...question,
          chains: chains && chains.length > 0 ? chains : undefined,
        };
      })
      .filter(Boolean) as UiQuestion[],
  }));
}

export async function fetchFragebogenUi(scope: Scope, ids?: string[]): Promise<UiFragebogen[]> {
  const cfg = pickScopeConfig(scope);
  const validIds = ids ? Array.from(new Set(ids.filter(isUuid))) : [];
  const fbRows = await db
    .select()
    .from(cfg.fbTable as AnyTable)
    .where(
      ids
        ? and(eq((cfg.fbTable as AnyTable).isDeleted, false), inArray((cfg.fbTable as AnyTable).id, validIds))
        : eq((cfg.fbTable as AnyTable).isDeleted, false),
    )
    .orderBy(desc((cfg.fbTable as AnyTable).createdAt));
  if (fbRows.length === 0) return [];

  const fragebogenIds = fbRows.map((row) => row.id);
  const storedModuleLinks = await db
    .select({
      fragebogenId: (cfg.fbModuleLink as AnyTable).fragebogenId,
      moduleId: (cfg.fbModuleLink as AnyTable).moduleId,
      orderIndex: (cfg.fbModuleLink as AnyTable).orderIndex,
    })
    .from(cfg.fbModuleLink as AnyTable)
    .where(
      and(
        inArray((cfg.fbModuleLink as AnyTable).fragebogenId, fragebogenIds),
        eq((cfg.fbModuleLink as AnyTable).isDeleted, false),
      ),
    )
    .orderBy(
      asc((cfg.fbModuleLink as AnyTable).fragebogenId),
      asc((cfg.fbModuleLink as AnyTable).orderIndex),
    );
  const linkedModuleIds = Array.from(new Set(storedModuleLinks.map((link) => link.moduleId)));
  const activeModuleRows = linkedModuleIds.length === 0
    ? []
    : await db
        .select({ id: (cfg.moduleTable as AnyTable).id })
        .from(cfg.moduleTable as AnyTable)
        .where(
          and(
            inArray((cfg.moduleTable as AnyTable).id, linkedModuleIds),
            eq((cfg.moduleTable as AnyTable).isDeleted, false),
          ),
        );
  const moduleLinks = filterFragebogenModuleLinksByActiveModuleIds(
    storedModuleLinks,
    activeModuleRows.map((row) => row.id),
  );
  const moduleIdsByFragebogen = new Map<string, string[]>();
  for (const link of moduleLinks) {
    const current = moduleIdsByFragebogen.get(link.fragebogenId) ?? [];
    current.push(link.moduleId);
    moduleIdsByFragebogen.set(link.fragebogenId, current);
  }

  const spezialByFragebogen = await loadSharedSpezialfragenByFragebogenIds(db, scope, fragebogenIds);

  return fbRows.map((row) => ({
    id: row.id,
    name: row.name,
    description: row.description ?? "",
    moduleIds: moduleIdsByFragebogen.get(row.id) ?? [],
    markets: [],
    scheduleType: row.scheduleType,
    startDate: row.startDate ? String(row.startDate) : undefined,
    endDate: row.endDate ? String(row.endDate) : undefined,
    createdAt: row.createdAt.toISOString(),
    updatedAt: row.updatedAt.toISOString(),
    status: row.status,
    sectionKeywords: scope === "main" ? ((row as typeof fragebogenMain.$inferSelect).sectionKeywords ?? ["standard"]) : undefined,
    nurEinmalAusfuellbar: Boolean(row.nurEinmalAusfuellbar),
    spezialfragen: spezialByFragebogen.get(row.id) ?? [],
  }));
}

adminFragebogenRouter.get("/photo-tags", async (_req, res, next) => {
  try {
    const rows = await db
      .select()
      .from(photoTags)
      .where(eq(photoTags.isDeleted, false))
      .orderBy(asc(photoTags.label));
    res.status(200).json({
      tags: rows.map((row) => ({
        id: row.id,
        label: row.label,
        deletedAt: row.deletedAt?.toISOString() ?? null,
        createdAt: row.createdAt.toISOString(),
      })),
    });
  } catch (error) {
    next(error);
  }
});

adminFragebogenRouter.get("/markets/chains", async (_req, res, next) => {
  try {
    const rows = await db
      .select({ dbName: markets.dbName })
      .from(markets)
      .where(and(eq(markets.isDeleted, false), sql`nullif(trim(${markets.dbName}), '') is not null`))
      .orderBy(asc(markets.dbName));
    const chains = Array.from(
      new Set(
        rows
          .map((row) => row.dbName.trim())
          .filter((value) => value.length > 0),
      ),
    );
    res.status(200).json({ chains });
  } catch (error) {
    next(error);
  }
});

adminFragebogenRouter.post("/photo-tags", async (req, res, next) => {
  let parsedLabel: string | null = null;
  try {
    const parsed = z.object({ label: z.string().trim().min(1) }).safeParse(req.body);
    if (!parsed.success) {
      res.status(400).json({ error: "Ungültiger Tag." });
      return;
    }
    parsedLabel = parsed.data.label;
    const now = new Date();
    const [created] = await db
      .insert(photoTags)
      .values({ label: parsedLabel, isDeleted: false, deletedAt: null, createdAt: now, updatedAt: now })
      .returning();
    if (!created) {
      throw new Error("Tag konnte nicht erstellt werden.");
    }
    res.status(201).json({
      tag: {
        id: created.id,
        label: created.label,
        deletedAt: created.deletedAt?.toISOString() ?? null,
        createdAt: created.createdAt.toISOString(),
      },
    });
  } catch (error) {
    if (isPhotoTagLabelConflict(error)) {
      const [existing] = parsedLabel
        ? await db
            .select()
            .from(photoTags)
            .where(and(eq(photoTags.label, parsedLabel), eq(photoTags.isDeleted, false)))
            .limit(1)
        : [];
      if (existing) {
        res.status(200).json({
          tag: {
            id: existing.id,
            label: existing.label,
            deletedAt: existing.deletedAt?.toISOString() ?? null,
            createdAt: existing.createdAt.toISOString(),
          },
        });
        return;
      }
    }
    next(error);
  }
});

adminFragebogenRouter.patch("/photo-tags/:id", async (req, res, next) => {
  try {
    const parsed = z
      .object({
        label: z.string().trim().min(1).optional(),
        deleted: z.boolean().optional(),
      })
      .strict()
      .safeParse(req.body);
    if (!parsed.success) {
      res.status(400).json({ error: "Ungültiger Tag-Payload." });
      return;
    }
    const now = new Date();
    await db
      .update(photoTags)
      .set({
        label: parsed.data.label,
        isDeleted: parsed.data.deleted === undefined ? undefined : parsed.data.deleted,
        deletedAt: parsed.data.deleted === undefined ? undefined : parsed.data.deleted ? now : null,
        updatedAt: now,
      })
      .where(eq(photoTags.id, req.params.id));
    const [updated] = await db.select().from(photoTags).where(eq(photoTags.id, req.params.id)).limit(1);
    if (!updated) {
      res.status(404).json({ error: "Tag nicht gefunden." });
      return;
    }
    res.status(200).json({
      tag: {
        id: updated.id,
        label: updated.label,
        deletedAt: updated.deletedAt?.toISOString() ?? null,
        createdAt: updated.createdAt.toISOString(),
      },
    });
  } catch (error) {
    next(error);
  }
});

adminFragebogenRouter.get("/questions", async (req, res, next) => {
  try {
    const scope = scopeSchema.catch("main").parse(req.query.scope);
    const hasSingleChoiceAvailabilityColumn = await ensureQuestionBankSingleChoiceAvailabilityColumnReady();
    const rows = hasSingleChoiceAvailabilityColumn
      ? await db
          .select({ id: questionBankShared.id })
          .from(questionBankShared)
          .where(
            sql`${questionBankShared.isDeleted} = false
              AND ${questionBankShared.isSpezial} = false
              AND ${questionPoolCondition(scope)}
              AND coalesce(${questionBankShared.singleChoiceAvailability}, false) = false`,
          )
          .orderBy(desc(questionBankShared.updatedAt))
      : await db
          .select({ id: questionBankShared.id })
          .from(questionBankShared)
          .where(
            and(
              eq(questionBankShared.isDeleted, false),
              eq(questionBankShared.isSpezial, false),
              questionPoolCondition(scope),
            ),
          )
          .orderBy(desc(questionBankShared.updatedAt));
    const questionsMap = await fetchQuestionsByIds(db, rows.map((row) => row.id), scope);
    res.status(200).json({ questions: rows.map((row) => questionsMap.get(row.id)).filter(Boolean) });
  } catch (error) {
    next(error);
  }
});

adminFragebogenRouter.post("/questions", async (req, res, next) => {
  try {
    const scope = scopeSchema.catch("main").parse(req.query.scope);
    const parsed = questionSchema.safeParse(req.body);
    if (!parsed.success) {
      res.status(400).json({ error: "Ungültige Frage." });
      return;
    }
    const question = await db.transaction((tx) => upsertQuestionGraphTx(tx, parsed.data, scope));
    if (question.id) {
      await enqueueIppRecalcForQuestionScoringChanges([question.id], "question_scoring_changed");
    }
    res.status(201).json({ question });
  } catch (error) {
    next(error);
  }
});

adminFragebogenRouter.patch("/questions/:id", async (req, res, next) => {
  try {
    const scope = scopeSchema.catch("main").parse(req.query.scope);
    if (!isUuid(req.params.id)) {
      res.status(400).json({ error: "Ungültige Frage-ID." });
      return;
    }
    const partial = questionSchema.partial().safeParse(req.body);
    if (!partial.success) {
      res.status(400).json({ error: "Ungültige Frage." });
      return;
    }
    const currentMap = await fetchQuestionsByIds(db, [req.params.id], scope);
    const existing = currentMap.get(req.params.id);
    if (!existing) {
      res.status(404).json({ error: "Frage nicht gefunden." });
      return;
    }
    const merged: UiQuestion = {
      id: req.params.id,
      type: partial.data.type ?? existing.type,
      text: partial.data.text ?? existing.text,
      required: partial.data.required ?? existing.required,
      redSurvey: Object.prototype.hasOwnProperty.call(partial.data, "redSurvey")
        ? partial.data.redSurvey
        : (existing.redSurvey ?? null),
      singleChoiceAvailability: Object.prototype.hasOwnProperty.call(partial.data, "singleChoiceAvailability")
        ? partial.data.singleChoiceAvailability
        : (existing.singleChoiceAvailability ?? null),
      singleChoiceAvailabilityType: Object.prototype.hasOwnProperty.call(partial.data, "singleChoiceAvailabilityType")
        ? partial.data.singleChoiceAvailabilityType
        : (existing.singleChoiceAvailabilityType ?? null),
      config: partial.data.config ?? existing.config,
      rules: partial.data.rules ?? existing.rules,
      scoring: partial.data.scoring ?? existing.scoring,
      chains: partial.data.chains ?? existing.chains,
    };
    const question = await db.transaction((tx) => upsertQuestionGraphTx(tx, merged, scope));
    if (question.id) {
      await enqueueIppRecalcForQuestionScoringChanges([question.id], "question_scoring_changed");
    }
    res.status(200).json({ question });
  } catch (error) {
    next(error);
  }
});

adminFragebogenRouter.use(createModuleCatalogStateRouter(modelDatabase(db)));

adminFragebogenRouter.get("/modules/:scope", async (req, res, next) => {
  try {
    const scope = getScopeParam(req.params as Record<string, string | undefined>);
    const modules = await fetchModulesUi(scope);
    const requestUser = req as Request & {
      authUser?: { appUserId?: string; role?: string };
      requestId?: string;
    };
    aggregateHighVolumeLoad({
      metric: "modules",
      scope,
      loaded: modules.length,
      requestId: requestUser.requestId ?? null,
      appUserId: requestUser.authUser?.appUserId ?? null,
      role: requestUser.authUser?.role ?? null,
    });
    res.status(200).json({ modules });
  } catch (error) {
    next(error);
  }
});

adminFragebogenRouter.post("/modules/:scope", async (req, res, next) => {
  try {
    const scope = getScopeParam(req.params as Record<string, string | undefined>);
    const parsed = moduleSchema.safeParse(req.body);
    if (!parsed.success) {
      res.status(400).json({ error: "Ungültiges Modul." });
      return;
    }
    const payload = parsed.data;
    const now = new Date();

    const affectedQuestionIds: string[] = [];
    const moduleId = await db.transaction(async (tx) => {
      const cfg = pickScopeConfig(scope);
      const assessment = await assessQuestionEdits(tx, {
        kind: "module",
        scope,
        ownerId: null,
        ownerName: payload.name,
        questions: payload.questions,
        decisions: payload.questionEditDecisions,
      });
      const [created] = await tx
        .insert(cfg.moduleTable as typeof moduleMain)
        .values({
          name: payload.name,
          description: payload.description ?? "",
          ...(scope === "main"
            ? {
                sectionKeywords:
                  payload.sectionKeywords && payload.sectionKeywords.length > 0
                    ? payload.sectionKeywords
                    : (["standard"] as MainSection[]),
              }
            : {}),
          createdAt: now,
          updatedAt: now,
        } as typeof moduleMain.$inferInsert)
        .returning();
      if (!created) {
        throw new Error("Modul konnte nicht erstellt werden.");
      }

      const questionIds: string[] = [];
      const questionIdMap = new Map<string, string>();
      const savedQuestionRows: Array<{ sourceQuestion: UiQuestion; persistedQuestionId: string }> = [];
      const questionChainInputs: Array<{ questionId: string; chains?: string[] }> = [];
      const previousQuestionsById = assessment.previousById;
      for (const question of payload.questions) {
        const previousQuestion =
          question.id && isUuid(question.id) ? previousQuestionsById.get(question.id) ?? null : null;
        const sourceQuestion = normalizeSingleChoiceAvailabilityForScope(question, scope, previousQuestion);
        const graphQuestion = { ...sourceQuestion, rules: [] };
        const forkThis = Boolean(question.id && assessment.plan.forkIds.has(question.id));
        let persistedQuestionId: string;
        if (previousQuestion && !forkThis && !needsQuestionGraphUpdate(previousQuestion, sourceQuestion)) {
          // Reused, unchanged question: link it as it is and leave the shared question untouched.
          persistedQuestionId = previousQuestion.id ?? question.id!;
        } else {
          const saved = forkThis
            ? await upsertQuestionGraphTx(tx, forkedQuestionInput(graphQuestion, previousQuestion), scope, {
                previousQuestion: null,
                hydrate: false,
                persistRules: false,
              })
            : await upsertQuestionGraphTx(tx, graphQuestion, scope);
          if (!saved.id) continue;
          persistedQuestionId = saved.id;
          if (needsIppRecalcForQuestionChange(forkThis ? null : previousQuestion, sourceQuestion)) {
            affectedQuestionIds.push(saved.id);
          }
          savedQuestionRows.push({ sourceQuestion, persistedQuestionId: saved.id });
        }
        questionIds.push(persistedQuestionId);
        if (question.id) {
          questionIdMap.set(question.id, persistedQuestionId);
        }
        questionIdMap.set(persistedQuestionId, persistedQuestionId);
        questionChainInputs.push(
          sourceQuestion.chains ? { questionId: persistedQuestionId, chains: sourceQuestion.chains } : { questionId: persistedQuestionId },
        );
      }
      const questionOrderById = new Map<string, number>(questionIds.map((questionId, orderIndex) => [questionId, orderIndex]));
      for (const savedQuestionRow of savedQuestionRows) {
        const remappedRules = remapAndValidateQuestionRules(
          savedQuestionRow.sourceQuestion.rules ?? [],
          questionIdMap,
          savedQuestionRow.persistedQuestionId,
          questionOrderById,
        );
        const referencedIds = remappedRules.flatMap((rule) => [
          ...(rule.triggerQuestionId ? [rule.triggerQuestionId] : []),
          ...rule.targetQuestionIds,
        ]);
        await ensureQuestionRefsExist(tx, referencedIds, scope);
        await persistQuestionRulesTx(tx, savedQuestionRow.persistedQuestionId, remappedRules, now);
      }
      if (questionIds.length > 0) {
        await tx.insert(cfg.linkTable as typeof moduleMainQuestion).values(
          questionIds.map((questionId, orderIndex) => ({
            moduleId: created.id,
            questionId,
            orderIndex,
            isDeleted: false,
            deletedAt: null,
            createdAt: now,
            updatedAt: now,
          })),
        );
      }
      await upsertModuleQuestionChainsTx(tx, {
        scope,
        moduleId: created.id,
        questionChainInputs,
      });
      return created.id;
    });

    if (affectedQuestionIds.length > 0) {
      await enqueueIppRecalcForQuestionScoringChanges(affectedQuestionIds, "module_scoring_changed");
    }

    const [module] = await fetchModulesUi(scope, [moduleId]);
    res.status(201).json({ module });
  } catch (error) {
    if (error instanceof QuestionEditDecisionRequiredError) {
      res.status(409).json(error.toResponseBody());
      return;
    }
    next(error);
  }
});

adminFragebogenRouter.get("/modules/:scope/:id/save-status/:token", async (req, res, next) => {
  try {
    const scope = getScopeParam(req.params as Record<string, string | undefined>);
    if (!isUuid(req.params.id) || !isUuid(req.params.token)) {
      res.status(400).json({ error: "Ungültige Speicher-ID." });
      return;
    }
    const [mutation] = await db
      .select()
      .from(moduleSaveMutations)
      .where(
        and(
          eq(moduleSaveMutations.token, req.params.token),
          eq(moduleSaveMutations.scope, scope),
          eq(moduleSaveMutations.moduleId, req.params.id),
        ),
      )
      .limit(1);
    if (!mutation) {
      res.status(404).json({ error: "Speichervorgang nicht gefunden.", code: "module_save_not_found" });
      return;
    }
    if (mutation.status === "completed") {
      const [module] = await fetchModulesUi(scope, [req.params.id]);
      res.status(200).json({ status: "completed", resultRevision: mutation.resultRevision, module });
      return;
    }
    if (mutation.status === "failed") {
      res.status(200).json({
        status: "failed",
        code: mutation.errorCode ?? "module_save_failed",
        error: mutation.errorMessage ?? "Modul konnte nicht gespeichert werden.",
      });
      return;
    }
    res.status(200).json({ status: "pending" });
  } catch (error) {
    next(error);
  }
});

adminFragebogenRouter.patch("/modules/:scope/:id", async (req, res, next) => {
  try {
    const scope = getScopeParam(req.params as Record<string, string | undefined>);
    if (!isUuid(req.params.id)) {
      res.status(400).json({ error: "Ungültige Modul-ID." });
      return;
    }
    const parsed = moduleSchema.safeParse({ ...req.body, id: req.params.id });
    if (!parsed.success) {
      res.status(400).json({ error: "Ungültiges Modul." });
      return;
    }
    if (parsed.data.revision == null || !parsed.data.mutationToken) {
      res.status(428).json({
        error: "Das Modul muss vor dem Speichern neu geladen werden.",
        code: "module_save_revision_required",
      });
      return;
    }
    const mutationToken = parsed.data.mutationToken;
    const payloadHash = moduleSavePayloadHash(scope, req.params.id, parsed.data);
    const now = new Date();

    // Ask before anything is registered or written: every edit of a saved question needs
    // an explicit choice. The transaction below checks again against the locked state.
    try {
      await assessQuestionEdits(db, {
        kind: "module",
        scope,
        ownerId: req.params.id,
        ownerName: parsed.data.name,
        questions: parsed.data.questions,
        decisions: parsed.data.questionEditDecisions,
      });
    } catch (error) {
      if (error instanceof QuestionEditDecisionRequiredError) {
        res.status(409).json(error.toResponseBody());
        return;
      }
      throw error;
    }

    const [registeredMutation] = await db
      .insert(moduleSaveMutations)
      .values({
        token: mutationToken,
        scope,
        moduleId: req.params.id,
        expectedRevision: parsed.data.revision,
        payloadHash,
        status: "pending",
        createdAt: now,
        updatedAt: now,
      })
      .onConflictDoNothing()
      .returning({ token: moduleSaveMutations.token });

    if (!registeredMutation) {
      const [existingMutation] = await db
        .select()
        .from(moduleSaveMutations)
        .where(eq(moduleSaveMutations.token, mutationToken))
        .limit(1);
      if (
        !existingMutation
        || existingMutation.scope !== scope
        || existingMutation.moduleId !== req.params.id
        || existingMutation.expectedRevision !== parsed.data.revision
        || existingMutation.payloadHash !== payloadHash
      ) {
        res.status(409).json({
          error: "Diese Speicher-ID gehört zu einer anderen Änderung.",
          code: "module_save_token_mismatch",
        });
        return;
      }
      if (existingMutation.status === "completed") {
        const [module] = await fetchModulesUi(scope, [req.params.id]);
        res.status(200).json({ module, idempotentReplay: true });
        return;
      }
      if (existingMutation.status === "failed") {
        res.status(409).json({
          error: existingMutation.errorMessage ?? "Der vorherige Speicherversuch ist fehlgeschlagen.",
          code: existingMutation.errorCode ?? "module_save_failed",
        });
        return;
      }
      res.status(202).json({ status: "pending", mutationToken });
      return;
    }

    const affectedQuestionIds: string[] = [];
    const phaseStartedAt = Date.now();
    const phaseMs: Record<string, number> = {};
    let resultRevision: number | null = null;
    try {
      await db.transaction(async (tx) => {
        await tx.execute(sql`set local lock_timeout = '3s'`);
        await tx.execute(sql`set local statement_timeout = '25s'`);
        const cfg = pickScopeConfig(scope);
        const [existing] = await tx
        .select({
          id: (cfg.moduleTable as typeof moduleMain).id,
          isDeleted: (cfg.moduleTable as typeof moduleMain).isDeleted,
          revision: (cfg.moduleTable as typeof moduleMain).revision,
        })
        .from(cfg.moduleTable as typeof moduleMain)
        .where(eq((cfg.moduleTable as typeof moduleMain).id, req.params.id))
        .limit(1);
      if (!existing || existing.isDeleted) {
        throw new Error("Modul nicht gefunden.");
      }
      if (existing.revision !== parsed.data.revision) {
        throw new ModuleSaveConflictError();
      }
      const assessment = await assessQuestionEdits(tx, {
        kind: "module",
        scope,
        ownerId: req.params.id,
        ownerName: parsed.data.name,
        questions: parsed.data.questions,
        decisions: parsed.data.questionEditDecisions,
      });

      const [updatedModule] = await tx
        .update(cfg.moduleTable as typeof moduleMain)
        .set({
          name: parsed.data.name,
          description: parsed.data.description ?? "",
          ...(scope === "main"
            ? {
                sectionKeywords:
                  parsed.data.sectionKeywords && parsed.data.sectionKeywords.length > 0
                    ? parsed.data.sectionKeywords
                    : (["standard"] as MainSection[]),
              }
            : {}),
          revision: existing.revision + 1,
          updatedAt: now,
        } as Partial<typeof moduleMain.$inferInsert>)
        .where(
          and(
            eq((cfg.moduleTable as typeof moduleMain).id, req.params.id),
            eq((cfg.moduleTable as typeof moduleMain).revision, parsed.data.revision),
            eq((cfg.moduleTable as typeof moduleMain).isDeleted, false),
          ),
        )
        .returning({ revision: (cfg.moduleTable as typeof moduleMain).revision });
      if (!updatedModule) throw new ModuleSaveConflictError();
      resultRevision = updatedModule.revision;

      const existingModuleLinks = await tx
        .select({
          questionId: (cfg.linkTable as typeof moduleMainQuestion).questionId,
        })
        .from(cfg.linkTable as typeof moduleMainQuestion)
        .where(
          and(
            eq((cfg.linkTable as typeof moduleMainQuestion).moduleId, req.params.id),
            eq((cfg.linkTable as typeof moduleMainQuestion).isDeleted, false),
          ),
        );
      const existingModuleQuestionIds = existingModuleLinks.map((link) => link.questionId);

      const incomingQuestionIds = parsed.data.questions
        .map((question) => question.id)
        .filter((questionId): questionId is string => isUuid(questionId));
      const questionIdsForLookup = Array.from(
        new Set([...existingModuleQuestionIds, ...incomingQuestionIds]),
      );
      const previousQuestionsById =
        questionIdsForLookup.length > 0
          ? await fetchQuestionsByIds(tx, questionIdsForLookup, scope)
          : new Map<string, UiQuestion>();

      const chainsReady = await ensureModuleQuestionChainsReady();
      const existingChainRows =
        !chainsReady
          ? []
          : await tx
              .select({
                questionId: moduleQuestionChains.questionId,
                chainDbName: moduleQuestionChains.chainDbName,
              })
              .from(moduleQuestionChains)
              .where(
                and(
                  eq(moduleQuestionChains.scope, scope),
                  eq(moduleQuestionChains.moduleId, req.params.id),
                  eq(moduleQuestionChains.isDeleted, false),
                ),
              );
      const existingChainsByQuestionId = new Map<string, string[]>();
      for (const row of existingChainRows) {
        const current = existingChainsByQuestionId.get(row.questionId) ?? [];
        current.push(row.chainDbName);
        existingChainsByQuestionId.set(row.questionId, current);
      }
      for (const [questionId, chains] of existingChainsByQuestionId.entries()) {
        existingChainsByQuestionId.set(questionId, normalizeChainsForComparison(chains));
      }

      const questionIdMap = new Map<string, string>();
      const savedQuestionRowsById = new Map<
        string,
        { sourceQuestion: UiQuestion; persistedQuestionId: string }
      >();
      const desiredOrderByQuestionId = new Map<string, number>();
      const desiredChainsByQuestionId = new Map<string, string[]>();

      const questionGraphStartedAt = Date.now();
      for (const [orderIndex, question] of parsed.data.questions.entries()) {
        const previousQuestion =
          question.id && isUuid(question.id) ? previousQuestionsById.get(question.id) ?? null : null;
        const sourceQuestion = normalizeSingleChoiceAvailabilityForScope(
          question,
          scope,
          previousQuestion,
        );
        const graphQuestion = { ...sourceQuestion, rules: [] };
        const shouldPersistQuestion = needsQuestionGraphUpdate(previousQuestion, sourceQuestion);
        const forkThis = Boolean(question.id && assessment.plan.forkIds.has(question.id));
        let persistedQuestionId: string;

        if (forkThis) {
          // "Als neue Frage": the edited version replaces the original only in this module.
          const saved = await upsertQuestionGraphTx(tx, forkedQuestionInput(graphQuestion, previousQuestion), scope, {
            previousQuestion: null,
            hydrate: false,
            persistRules: false,
          });
          if (!saved.id) continue;
          persistedQuestionId = saved.id;
          if (needsIppRecalcForQuestionChange(null, sourceQuestion)) {
            affectedQuestionIds.push(saved.id);
          }
          savedQuestionRowsById.set(saved.id, {
            sourceQuestion,
            persistedQuestionId: saved.id,
          });
        } else if (shouldPersistQuestion) {
          const saved = await upsertQuestionGraphTx(tx, graphQuestion, scope, {
            previousQuestion,
            hydrate: false,
            persistRules: false,
          });
          if (!saved.id) continue;
          persistedQuestionId = saved.id;
          if (needsIppRecalcForQuestionChange(previousQuestion, sourceQuestion)) {
            affectedQuestionIds.push(saved.id);
          }
          savedQuestionRowsById.set(saved.id, {
            sourceQuestion,
            persistedQuestionId: saved.id,
          });
        } else {
          persistedQuestionId = question.id!;
        }

        if (question.id) {
          questionIdMap.set(question.id, persistedQuestionId);
        }
        questionIdMap.set(persistedQuestionId, persistedQuestionId);
        desiredOrderByQuestionId.set(persistedQuestionId, orderIndex);
        desiredChainsByQuestionId.set(
          persistedQuestionId,
          normalizeChainsForComparison(sourceQuestion.chains),
        );
      }
      phaseMs.questionGraphs = Date.now() - questionGraphStartedAt;

      const questionOrderById = new Map<string, number>(desiredOrderByQuestionId.entries());
      const rulesStartedAt = Date.now();
      for (const savedQuestionRow of savedQuestionRowsById.values()) {
        const remappedRules = remapAndValidateQuestionRules(
          savedQuestionRow.sourceQuestion.rules ?? [],
          questionIdMap,
          savedQuestionRow.persistedQuestionId,
          questionOrderById,
        );
        const referencedIds = remappedRules.flatMap((rule) => [
          ...(rule.triggerQuestionId ? [rule.triggerQuestionId] : []),
          ...rule.targetQuestionIds,
        ]);
        await ensureQuestionRefsExist(tx, referencedIds, scope);
        await persistQuestionRulesTx(tx, savedQuestionRow.persistedQuestionId, remappedRules, now);
      }
      phaseMs.rules = Date.now() - rulesStartedAt;

      const linksStartedAt = Date.now();
      const desiredLinks = Array.from(desiredOrderByQuestionId.entries()).map(([questionId, orderIndex]) => ({
        moduleId: req.params.id,
        questionId,
        orderIndex,
        isDeleted: false,
        deletedAt: null,
        createdAt: now,
        updatedAt: now,
      }));
      if (desiredLinks.length > 0) {
        const linkTable = cfg.linkTable as typeof moduleMainQuestion;
        await tx
          .insert(linkTable)
          .values(desiredLinks)
          .onConflictDoUpdate({
            target: [linkTable.moduleId, linkTable.questionId],
            set: {
              orderIndex: sql`excluded.order_index`,
              isDeleted: false,
              deletedAt: null,
              updatedAt: now,
            },
          });
      }

      const removedQuestionIds = existingModuleQuestionIds.filter(
        (questionId) => !desiredOrderByQuestionId.has(questionId),
      );
      if (removedQuestionIds.length > 0) {
        await tx
          .update(cfg.linkTable as typeof moduleMainQuestion)
          .set({
            isDeleted: true,
            deletedAt: now,
            updatedAt: now,
          })
          .where(
            and(
              eq((cfg.linkTable as typeof moduleMainQuestion).moduleId, req.params.id),
              eq((cfg.linkTable as typeof moduleMainQuestion).isDeleted, false),
              inArray((cfg.linkTable as typeof moduleMainQuestion).questionId, removedQuestionIds),
            ),
          );
      }
      phaseMs.links = Date.now() - linksStartedAt;

      if (chainsReady) {
        const questionIdsForChainDiff = new Set<string>([
          ...desiredOrderByQuestionId.keys(),
          ...existingChainsByQuestionId.keys(),
        ]);
        const changedChainQuestionIds: string[] = [];
        for (const questionId of questionIdsForChainDiff) {
          const previousChains = existingChainsByQuestionId.get(questionId) ?? [];
          const desiredChains = desiredChainsByQuestionId.get(questionId) ?? [];
          if (areStringArraysEqual(previousChains, desiredChains)) continue;
          changedChainQuestionIds.push(questionId);
        }
        const chainsStartedAt = Date.now();
        if (changedChainQuestionIds.length > 0) {
          await tx
            .update(moduleQuestionChains)
            .set({ isDeleted: true, deletedAt: now, updatedAt: now })
            .where(
              and(
                eq(moduleQuestionChains.scope, scope),
                eq(moduleQuestionChains.moduleId, req.params.id),
                inArray(moduleQuestionChains.questionId, changedChainQuestionIds),
                eq(moduleQuestionChains.isDeleted, false),
              ),
            );
          const desiredChainRows = changedChainQuestionIds.flatMap((questionId) =>
            (desiredChainsByQuestionId.get(questionId) ?? []).map((chainDbName) => ({
              scope,
              moduleId: req.params.id,
              questionId,
              chainDbName,
              isDeleted: false,
              deletedAt: null,
              createdAt: now,
              updatedAt: now,
            })),
          );
          if (desiredChainRows.length > 0) {
            await tx.insert(moduleQuestionChains).values(desiredChainRows);
          }
        }
        phaseMs.chains = Date.now() - chainsStartedAt;
      }

      const transactionCompletedAt = new Date();
      await tx
        .update(moduleSaveMutations)
        .set({
          status: "completed",
          resultRevision: updatedModule.revision,
          errorCode: null,
          errorMessage: null,
          completedAt: transactionCompletedAt,
          updatedAt: transactionCompletedAt,
        })
        .where(and(eq(moduleSaveMutations.token, mutationToken), eq(moduleSaveMutations.status, "pending")));
      });
      phaseMs.transaction = Date.now() - phaseStartedAt;
    } catch (error) {
      const databaseCode = error && typeof error === "object" && "code" in error
        ? String((error as { code?: unknown }).code ?? "")
        : "";
      const isBusy = databaseCode === "55P03" || databaseCode === "57014";
      const code = error instanceof ModuleSaveConflictError
        ? error.code
        : isBusy
          ? "module_save_busy"
          : error instanceof DomainValidationError
            ? "module_save_validation_failed"
            : "module_save_failed";
      const message = error instanceof ModuleSaveConflictError
        ? error.message
        : isBusy
          ? "Das Modul wird gerade gespeichert. Bitte kurz warten und neu laden."
          : error instanceof Error
            ? error.message
            : "Modul konnte nicht gespeichert werden.";
      const failureCode = error instanceof QuestionEditDecisionRequiredError ? error.code : code;
      await markModuleSaveMutationFailed(mutationToken, failureCode, message).catch((mutationError) => {
        logger.error("module_save_mutation_failure_record_failed", {
          ...getRequestLogMeta(req),
          scope,
          moduleId: req.params.id,
          error: serializeError(mutationError),
        });
      });
      if (error instanceof QuestionEditDecisionRequiredError) {
        res.status(409).json(error.toResponseBody());
        return;
      }
      if (error instanceof ModuleSaveConflictError || isBusy) {
        const [currentModule] = await fetchModulesUi(scope, [req.params.id]);
        res.status(409).json({ error: message, code, currentModule });
        return;
      }
      throw error;
    }

    if (resultRevision == null) {
      await markModuleSaveMutationFailed(
        mutationToken,
        "module_save_failed",
        "Die neue Modulversion konnte nicht bestätigt werden.",
      );
      throw new Error("Die neue Modulversion konnte nicht bestätigt werden.");
    }

    const enqueueStartedAt = Date.now();
    if (affectedQuestionIds.length > 0) {
      await enqueueIppRecalcForQuestionScoringChanges(affectedQuestionIds, "module_scoring_changed").catch((error) => {
        logger.error("module_save_ipp_enqueue_failed", {
          ...getRequestLogMeta(req),
          scope,
          moduleId: req.params.id,
          affectedQuestionCount: affectedQuestionIds.length,
          error: serializeError(error),
        });
      });
    }
    phaseMs.ippEnqueue = Date.now() - enqueueStartedAt;

    const hydrateStartedAt = Date.now();
    const [module] = await fetchModulesUi(scope, [req.params.id]);
    phaseMs.hydration = Date.now() - hydrateStartedAt;
    if (!module) {
      res.status(404).json({ error: "Modul nicht gefunden." });
      return;
    }
    logger.info("module_save_timing", {
      ...getRequestLogMeta(req),
      scope,
      moduleId: req.params.id,
      questionCount: parsed.data.questions.length,
      ippAffectedQuestionCount: affectedQuestionIds.length,
      resultRevision,
      durationMs: Date.now() - phaseStartedAt,
      phases: phaseMs,
    });
    res.status(200).json({ module });
  } catch (error) {
    if (error instanceof Error && error.message === "Modul nicht gefunden.") {
      res.status(404).json({ error: error.message });
      return;
    }
    next(error);
  }
});

adminFragebogenRouter.patch("/modules/:scope/:id/delete", async (req, res, next) => {
  try {
    const scope = getScopeParam(req.params as Record<string, string | undefined>);
    if (!isUuid(req.params.id)) {
      res.status(400).json({ error: "Ungültige Modul-ID." });
      return;
    }
    const cfg = pickScopeConfig(scope);
    const now = new Date();
    await db.transaction(async (tx) => {
      await tx
        .update(cfg.moduleTable as typeof moduleMain)
        .set({ isDeleted: true, updatedAt: now })
        .where(eq((cfg.moduleTable as typeof moduleMain).id, req.params.id));
      await tx
        .update(cfg.fbModuleLink as typeof fragebogenMainModule)
        .set({ isDeleted: true, deletedAt: now, updatedAt: now })
        .where(
          and(
            eq((cfg.fbModuleLink as typeof fragebogenMainModule).moduleId, req.params.id),
            eq((cfg.fbModuleLink as typeof fragebogenMainModule).isDeleted, false),
          ),
        );
    });
    res.status(200).json({ ok: true });
  } catch (error) {
    next(error);
  }
});

adminFragebogenRouter.get("/spezialfragen", async (req, res, next) => {
  try {
    const scope = scopeSchema.catch("main").parse(req.query.scope);
    const rows = await db
      .select({ id: questionBankShared.id })
      .from(questionBankShared)
      .where(
        and(
          eq(questionBankShared.isSpezial, true),
          eq(questionBankShared.isDeleted, false),
          questionPoolCondition(scope),
        ),
      );
    const questions = await fetchSharedSpezialfragenByIds(db, rows.map((row) => row.id), scope);
    res.status(200).json({
      spezialfragen: Array.from(questions.values()).sort((left, right) =>
        left.text.localeCompare(right.text, "de", { sensitivity: "base" }),
      ),
    });
  } catch (error) {
    next(error);
  }
});

// Display metadata only. Campaign links, stored questionnaire statuses and visit snapshots are untouched.
adminFragebogenRouter.get("/fragebogen/:scope/campaign-usage", async (req, res, next) => {
  try {
    const parsed = scopeSchema.safeParse(req.params.scope);
    if (!parsed.success) {
      res.status(400).json({ error: "Ungültiger Fragebogenbereich." });
      return;
    }
    const sections = parsed.data === "main"
      ? ["standard", "flex", "billa"] as const
      : [parsed.data];
    const rows = await db.select({
      id: campaigns.id,
      name: campaigns.name,
      section: campaigns.section,
      currentFragebogenId: campaigns.currentFragebogenId,
      status: campaigns.status,
      scheduleType: campaigns.scheduleType,
      startDate: campaigns.startDate,
      endDate: campaigns.endDate,
    }).from(campaigns).where(and(
      eq(campaigns.isDeleted, false),
      isNotNull(campaigns.currentFragebogenId),
      inArray(campaigns.section, [...sections]),
      inArray(campaigns.status, ["active", "scheduled"]),
    )).orderBy(asc(campaigns.name), asc(campaigns.id));
    res.set("Cache-Control", "no-store");
    res.status(200).json({ campaigns: rows });
  } catch (error) {
    next(error);
  }
});

adminFragebogenRouter.get("/fragebogen/:scope", async (req, res, next) => {
  try {
    const scope = getScopeParam(req.params as Record<string, string | undefined>);
    const fragebogen = await fetchFragebogenUi(scope);
    const requestUser = req as Request & {
      authUser?: { appUserId?: string; role?: string };
      requestId?: string;
    };
    aggregateHighVolumeLoad({
      metric: "fragebogen",
      scope,
      loaded: fragebogen.length,
      requestId: requestUser.requestId ?? null,
      appUserId: requestUser.authUser?.appUserId ?? null,
      role: requestUser.authUser?.role ?? null,
    });
    res.status(200).json({ fragebogen });
  } catch (error) {
    next(error);
  }
});

adminFragebogenRouter.post("/fragebogen/:scope", async (req, res, next) => {
  try {
    const scope = getScopeParam(req.params as Record<string, string | undefined>);
    const parsed = fragebogenSchema.safeParse(req.body);
    if (!parsed.success) {
      res.status(400).json({ error: "Ungültiger Fragebogen." });
      return;
    }
    const now = new Date();
    const schedule = normalizeSchedule(parsed.data);
    const fragebogenId = await db.transaction(async (tx) => {
      await validateModuleIdsExist(tx, scope, parsed.data.moduleIds);
      const cfg = pickScopeConfig(scope);
      const spezialAssessment = await assessQuestionEdits(tx, {
        kind: "fragebogen",
        scope,
        ownerId: null,
        ownerName: parsed.data.name,
        questions: parsed.data.spezialfragen,
        decisions: parsed.data.questionEditDecisions,
      });

      const [created] = await tx
        .insert(cfg.fbTable as typeof fragebogenMain)
        .values({
          name: parsed.data.name,
          description: parsed.data.description ?? "",
          ...(scope === "main"
            ? {
                sectionKeywords:
                  parsed.data.sectionKeywords && parsed.data.sectionKeywords.length > 0
                    ? parsed.data.sectionKeywords
                    : (["standard"] as MainSection[]),
              }
            : {}),
          nurEinmalAusfuellbar: parsed.data.nurEinmalAusfuellbar ?? false,
          status: parsed.data.status,
          scheduleType: schedule.scheduleType,
          startDate: schedule.startDate,
          endDate: schedule.endDate,
          createdAt: now,
          updatedAt: now,
        } as typeof fragebogenMain.$inferInsert)
        .returning();
      if (!created) {
        throw new Error("Fragebogen konnte nicht erstellt werden.");
      }

      const moduleIds = Array.from(new Set(parsed.data.moduleIds));
      if (moduleIds.length > 0) {
        await tx.insert(cfg.fbModuleLink as typeof fragebogenMainModule).values(
          moduleIds.map((moduleId, orderIndex) => ({
            fragebogenId: created.id,
            moduleId,
            orderIndex,
            isDeleted: false,
            deletedAt: null,
            createdAt: now,
            updatedAt: now,
          })),
        );
      }

      await saveSharedSpezialfragenTx(tx, scope, created.id, parsed.data.spezialfragen, spezialAssessment.plan.forkIds);

      return created.id;
    });

    const [fragebogen] = await fetchFragebogenUi(scope, [fragebogenId]);
    res.status(201).json({ fragebogen });
  } catch (error) {
    if (error instanceof QuestionEditDecisionRequiredError) {
      res.status(409).json(error.toResponseBody());
      return;
    }
    if (error instanceof Error && error.message.includes("Modul")) {
      res.status(400).json({ error: error.message });
      return;
    }
    next(error);
  }
});

adminFragebogenRouter.patch("/fragebogen/:scope/:id", async (req, res, next) => {
  try {
    const scope = getScopeParam(req.params as Record<string, string | undefined>);
    if (!isUuid(req.params.id)) {
      res.status(400).json({ error: "Ungültige Fragebogen-ID." });
      return;
    }
    const parsed = fragebogenSchema.safeParse({ ...req.body, id: req.params.id });
    if (!parsed.success) {
      res.status(400).json({ error: "Ungültiger Fragebogen." });
      return;
    }
    const now = new Date();
    let assignmentAudit: { before: string[]; after: string[] } | undefined;
    const schedule = normalizeSchedule(parsed.data);
    await db.transaction(async (tx) => {
      await validateModuleIdsExist(tx, scope, parsed.data.moduleIds);
      const cfg = pickScopeConfig(scope);

      const [existing] = await tx
        .select({ id: (cfg.fbTable as typeof fragebogenMain).id, isDeleted: (cfg.fbTable as typeof fragebogenMain).isDeleted, updatedAt: (cfg.fbTable as typeof fragebogenMain).updatedAt })
        .from(cfg.fbTable as typeof fragebogenMain)
        .where(eq((cfg.fbTable as typeof fragebogenMain).id, req.params.id))
        .limit(1).for("update");
      if (!existing || existing.isDeleted) {
        throw new Error("Fragebogen nicht gefunden.");
      }
      if (!parsed.data.updatedAt || parsed.data.updatedAt !== existing.updatedAt.toISOString()) {
        throw new FragebogenWriteConflict("fragebogen_stale_version", "Der Fragebogen wurde inzwischen geändert. Bitte die Seite neu laden und den Fragebogen erneut öffnen.");
      }
      const currentLinks = await tx.select({ moduleId: (cfg.fbModuleLink as typeof fragebogenMainModule).moduleId })
        .from(cfg.fbModuleLink as typeof fragebogenMainModule)
        .where(and(eq((cfg.fbModuleLink as typeof fragebogenMainModule).fragebogenId, req.params.id), eq((cfg.fbModuleLink as typeof fragebogenMainModule).isDeleted, false)));
      if (currentLinks.length && !parsed.data.moduleIds.length && !parsed.data.moduleRemovalConfirmed) {
        throw new FragebogenWriteConflict("fragebogen_module_removal_unconfirmed", "Die Modulzuordnung wurde nicht gespeichert. Bitte die Seite neu laden und Module gezielt entfernen.");
      }
      assignmentAudit = { before: currentLinks.map(link => link.moduleId), after: [...new Set(parsed.data.moduleIds)] };
      const spezialAssessment = await assessQuestionEdits(tx, {
        kind: "fragebogen",
        scope,
        ownerId: req.params.id,
        ownerName: parsed.data.name,
        questions: parsed.data.spezialfragen,
        decisions: parsed.data.questionEditDecisions,
      });

      await tx
        .update(cfg.fbTable as typeof fragebogenMain)
        .set({
          name: parsed.data.name,
          description: parsed.data.description ?? "",
          ...(scope === "main"
            ? {
                sectionKeywords:
                  parsed.data.sectionKeywords && parsed.data.sectionKeywords.length > 0
                    ? parsed.data.sectionKeywords
                    : (["standard"] as MainSection[]),
              }
            : {}),
          nurEinmalAusfuellbar: parsed.data.nurEinmalAusfuellbar ?? false,
          status: parsed.data.status,
          scheduleType: schedule.scheduleType,
          startDate: schedule.startDate,
          endDate: schedule.endDate,
          updatedAt: new Date(Math.max(now.getTime(), existing.updatedAt.getTime() + 1)),
        } as Partial<typeof fragebogenMain.$inferInsert>)
        .where(eq((cfg.fbTable as typeof fragebogenMain).id, req.params.id));

      await tx
        .update(cfg.fbModuleLink as typeof fragebogenMainModule)
        .set({
          isDeleted: true,
          deletedAt: now,
          updatedAt: now,
        })
        .where(
          and(
            eq((cfg.fbModuleLink as typeof fragebogenMainModule).fragebogenId, req.params.id),
            eq((cfg.fbModuleLink as typeof fragebogenMainModule).isDeleted, false),
          ),
        );
      const moduleIds = Array.from(new Set(parsed.data.moduleIds));
      if (moduleIds.length > 0) {
        for (const [orderIndex, moduleId] of moduleIds.entries()) {
          await tx
            .insert(cfg.fbModuleLink as typeof fragebogenMainModule)
            .values({
              fragebogenId: req.params.id,
              moduleId,
              orderIndex,
              isDeleted: false,
              deletedAt: null,
              createdAt: now,
              updatedAt: now,
            })
            .onConflictDoUpdate({
              target: [
                (cfg.fbModuleLink as typeof fragebogenMainModule).fragebogenId,
                (cfg.fbModuleLink as typeof fragebogenMainModule).moduleId,
              ],
              set: {
                orderIndex,
                isDeleted: false,
                deletedAt: null,
                updatedAt: now,
              },
            });
        }
      }

      await saveSharedSpezialfragenTx(tx, scope, req.params.id, parsed.data.spezialfragen, spezialAssessment.plan.forkIds);
    });

    logAction("info", "fragebogen_module_assignments_saved", { req, action: "fragebogen_modules", result: "success", statusCode: 200,
      details: { scope, fragebogenId: req.params.id, beforeModuleIds: assignmentAudit?.before, afterModuleIds: assignmentAudit?.after } });
    const [fragebogen] = await fetchFragebogenUi(scope, [req.params.id]);
    if (!fragebogen) {
      res.status(404).json({ error: "Fragebogen nicht gefunden." });
      return;
    }
    res.status(200).json({ fragebogen });
  } catch (error) {
    if (error instanceof QuestionEditDecisionRequiredError) {
      res.status(409).json(error.toResponseBody());
      return;
    }
    if (error instanceof FragebogenWriteConflict) {
      res.status(409).json({ error: error.message, code: error.code });
      return;
    }
    if (error instanceof Error && (error.message.includes("Modul") || error.message.includes("Fragebogen"))) {
      res.status(error.message.includes("nicht gefunden") ? 404 : 400).json({ error: error.message });
      return;
    }
    next(error);
  }
});

adminFragebogenRouter.patch("/fragebogen/:scope/:id/delete", async (req, res, next) => {
  try {
    const scope = getScopeParam(req.params as Record<string, string | undefined>);
    if (!isUuid(req.params.id)) {
      res.status(400).json({ error: "Ungültige Fragebogen-ID." });
      return;
    }
    const cfg = pickScopeConfig(scope);
    await db
      .update(cfg.fbTable as typeof fragebogenMain)
      .set({ isDeleted: true, updatedAt: new Date() })
      .where(eq((cfg.fbTable as typeof fragebogenMain).id, req.params.id));
    res.status(200).json({ ok: true });
  } catch (error) {
    next(error);
  }
});

async function deepCopyFragebogenToDurcharbeitTx(input: {
  tx: DbTx;
  source: UiFragebogen;
  sourceModules: UiModule[];
  now: Date;
}): Promise<{ fragebogenId: string; moduleCount: number; questionCount: number; spezialfragenCount: number }> {
  const { tx, source, sourceModules, now } = input;
  const sourceModuleById = new Map(sourceModules.map((moduleRow) => [moduleRow.id, moduleRow]));
  const orderedSourceModules = source.moduleIds.map((moduleId) => {
    const moduleRow = sourceModuleById.get(moduleId);
    if (!moduleRow) {
      throw new DomainValidationError("Mindestens ein verknüpftes Modul der Quelle konnte nicht geladen werden.");
    }
    return moduleRow;
  });

  const sourceSpezialfragen = source.spezialfragen ?? [];
  const spezialfrageIds = new Set(
    sourceSpezialfragen
      .map((question) => question.id)
      .filter((questionId): questionId is string => Boolean(questionId)),
  );
  const sourceQuestionById = new Map<string, UiQuestion>();
  for (const moduleRow of orderedSourceModules) {
    for (const question of moduleRow.questions) {
      if (!question.id) {
        throw new DomainValidationError("Mindestens eine Modulfrage besitzt keine stabile ID.");
      }
      if (!sourceQuestionById.has(question.id)) {
        sourceQuestionById.set(question.id, question);
      }
    }
  }
  for (const question of sourceSpezialfragen) {
    if (!question.id) {
      throw new DomainValidationError("Mindestens eine Spezialfrage besitzt keine stabile ID.");
    }
    sourceQuestionById.set(question.id, question);
  }

  const questionIdMap = createQuestionCopyIdMap(
    Array.from(sourceQuestionById.keys()),
    randomUUID,
  );
  const copiedQuestions: Array<{
    sourceQuestionId: string;
    targetQuestionId: string;
    isSpezial: boolean;
    question: UiQuestion;
  }> = [];
  for (const [sourceQuestionId, sourceQuestion] of sourceQuestionById.entries()) {
    try {
      const question = remapQuestionForDeepCopy(sourceQuestion, questionIdMap) as UiQuestion;
      copiedQuestions.push({
        sourceQuestionId,
        targetQuestionId: question.id!,
        isSpezial: spezialfrageIds.has(sourceQuestionId),
        question,
      });
    } catch (error) {
      throw new DomainValidationError(
        error instanceof Error ? error.message : "Bedingte Logik konnte nicht in den Durcharbeit-Fragenpool kopiert werden.",
      );
    }
  }

  if (copiedQuestions.length > 0) {
    await tx.insert(questionBankShared).values(
      copiedQuestions.map(({ question, targetQuestionId, isSpezial }) => ({
        id: targetQuestionId,
        questionType: question.type,
        text: question.text,
        required: question.required,
        redSurvey: question.redSurvey ?? null,
        singleChoiceAvailability: question.singleChoiceAvailability ?? null,
        singleChoiceAvailabilityType: question.singleChoiceAvailabilityType ?? null,
        chains: isSpezial && question.chains?.length ? normalizeChainDbNames(question.chains) : null,
        config: {},
        rules: [],
        scoring: {},
        isSpezial,
        poolScope: "durcharbeit" as const,
        isDeleted: false,
        createdAt: now,
        updatedAt: now,
      })),
    );
  }

  for (const copiedQuestion of copiedQuestions) {
    await upsertQuestionGraphTx(
      tx,
      copiedQuestion.question,
      "durcharbeit",
      { recordAnswerHistory: false },
    );
  }

  const targetModuleIdBySourceId = new Map<string, string>();
  for (const sourceModule of orderedSourceModules) {
    if (!sourceModule.id) {
      throw new DomainValidationError("Mindestens ein Quellmodul besitzt keine stabile ID.");
    }
    const [createdModule] = await tx
      .insert(moduleDurcharbeit)
      .values({
        name: `Kopie von ${sourceModule.name}`,
        description: sourceModule.description ?? "",
        isDeleted: false,
        createdAt: now,
        updatedAt: now,
      })
      .returning({ id: moduleDurcharbeit.id });
    if (!createdModule) {
      throw new Error("Durcharbeit-Modul konnte nicht erstellt werden.");
    }
    targetModuleIdBySourceId.set(sourceModule.id, createdModule.id);

    const targetQuestionIds = sourceModule.questions.map((question) => {
      if (!question.id) {
        throw new DomainValidationError("Mindestens eine Modulfrage besitzt keine stabile ID.");
      }
      const targetQuestionId = questionIdMap.get(question.id);
      if (!targetQuestionId) {
        throw new DomainValidationError("Mindestens eine Modulfrage konnte nicht kopiert werden.");
      }
      return targetQuestionId;
    });
    if (targetQuestionIds.length > 0) {
      await tx.insert(moduleDurcharbeitQuestion).values(
        targetQuestionIds.map((questionId, orderIndex) => ({
          moduleId: createdModule.id,
          questionId,
          orderIndex,
          isDeleted: false,
          deletedAt: null,
          createdAt: now,
          updatedAt: now,
        })),
      );
    }
    await upsertModuleQuestionChainsTx(tx, {
      scope: "durcharbeit",
      moduleId: createdModule.id,
      questionChainInputs: sourceModule.questions.map((question) => {
        const targetQuestionId = question.id ? questionIdMap.get(question.id) : null;
        if (!targetQuestionId) {
          throw new DomainValidationError("Handelsketten-Zuordnungen konnten nicht kopiert werden.");
        }
        return question.chains
          ? { questionId: targetQuestionId, chains: question.chains }
          : { questionId: targetQuestionId };
      }),
    });
  }

  const [createdFragebogen] = await tx
    .insert(fragebogenDurcharbeit)
    .values({
      name: `Kopie von ${source.name}`,
      description: source.description ?? "",
      nurEinmalAusfuellbar: source.nurEinmalAusfuellbar ?? false,
      status: "inactive",
      scheduleType: "always",
      startDate: null,
      endDate: null,
      isDeleted: false,
      createdAt: now,
      updatedAt: now,
    })
    .returning({ id: fragebogenDurcharbeit.id });
  if (!createdFragebogen) {
    throw new Error("Durcharbeit-Fragebogen konnte nicht erstellt werden.");
  }

  if (orderedSourceModules.length > 0) {
    await tx.insert(fragebogenDurcharbeitModule).values(
      orderedSourceModules.map((sourceModule, orderIndex) => {
        if (!sourceModule.id) {
          throw new DomainValidationError("Mindestens ein Quellmodul besitzt keine stabile ID.");
        }
        const moduleId = targetModuleIdBySourceId.get(sourceModule.id);
        if (!moduleId) {
          throw new Error("Durcharbeit-Modul-Verknüpfung konnte nicht erstellt werden.");
        }
        return {
          fragebogenId: createdFragebogen.id,
          moduleId,
          orderIndex,
          isDeleted: false,
          deletedAt: null,
          createdAt: now,
          updatedAt: now,
        };
      }),
    );
  }

  if (sourceSpezialfragen.length > 0) {
    await tx.insert(fragebogenDurcharbeitSpezialQuestion).values(
      sourceSpezialfragen.map((sourceQuestion, orderIndex) => {
        const questionId = sourceQuestion.id ? questionIdMap.get(sourceQuestion.id) : null;
        if (!questionId) {
          throw new DomainValidationError("Mindestens eine Spezialfrage konnte nicht kopiert werden.");
        }
        return {
          fragebogenId: createdFragebogen.id,
          questionId,
          orderIndex,
          isDeleted: false,
          deletedAt: null,
          createdAt: now,
          updatedAt: now,
        };
      }),
    );
  }

  return {
    fragebogenId: createdFragebogen.id,
    moduleCount: orderedSourceModules.length,
    questionCount: copiedQuestions.length,
    spezialfragenCount: sourceSpezialfragen.length,
  };
}

adminFragebogenRouter.post("/fragebogen/:scope/:id/duplicate", async (req, res, next) => {
  const startedAtNs = startActionTimer();
  try {
    const sourceScope = getScopeParam(req.params as Record<string, string | undefined>);
    if (!isUuid(req.params.id)) {
      logAction("warn", "fragebogen_duplicate_invalid_id", {
        req,
        action: "fragebogen_duplicate",
        result: "rejected",
        statusCode: 400,
        requestClass: "client_error",
        startedAtNs,
      });
      res.status(400).json({ error: "Ungültige Fragebogen-ID." });
      return;
    }
    const body = z
      .object({
        targetScope: scopeSchema.optional(),
        sectionKeywords: z.array(mainSectionSchema).optional(),
        duplicateModulesToTargetSection: z.boolean().optional(),
      })
      .strict()
      .safeParse(req.body ?? {});
    if (!body.success) {
      logAction("warn", "fragebogen_duplicate_invalid_payload", {
        req,
        action: "fragebogen_duplicate",
        result: "rejected",
        statusCode: 400,
        requestClass: "client_error",
        startedAtNs,
      });
      res.status(400).json({ error: "Ungültige Duplicate-Payload." });
      return;
    }
    const targetScope = body.data.targetScope ?? sourceScope;
    const shouldDeepCopyToDurcharbeit = targetScope === "durcharbeit";
    if (sourceScope === "durcharbeit" && targetScope !== "durcharbeit") {
      res.status(400).json({
        error: "Durcharbeit-Fragebögen können wegen des isolierten Fragenpools nur innerhalb von Durcharbeit dupliziert werden.",
      });
      return;
    }

    const [source] = await fetchFragebogenUi(sourceScope, [req.params.id]);
    if (!source) {
      logAction("warn", "fragebogen_duplicate_source_not_found", {
        req,
        action: "fragebogen_duplicate",
        result: "rejected",
        statusCode: 404,
        requestClass: "client_error",
        startedAtNs,
      });
      res.status(404).json({ error: "Quelle nicht gefunden." });
      return;
    }

    const duplicateModulesToTargetSection = body.data.duplicateModulesToTargetSection === true;
    const shouldDuplicateLinkedModules =
      duplicateModulesToTargetSection && sourceScope === "main" && targetScope === "main";
    const targetMainSectionForModuleDup =
      shouldDuplicateLinkedModules && body.data.sectionKeywords && body.data.sectionKeywords.length === 1
        ? body.data.sectionKeywords[0]
        : null;

    if (shouldDuplicateLinkedModules && !targetMainSectionForModuleDup) {
      logAction("warn", "fragebogen_duplicate_missing_target_section", {
        req,
        action: "fragebogen_duplicate",
        result: "rejected",
        statusCode: 400,
        requestClass: "client_error",
        startedAtNs,
      });
      res.status(400).json({
        error: "Für die Modul-Duplizierung muss genau eine Zielsektion in sectionKeywords gesetzt sein.",
      });
      return;
    }

    const sourceModulesForDuplication =
      shouldDeepCopyToDurcharbeit || shouldDuplicateLinkedModules
        ? await fetchModulesUi(sourceScope, source.moduleIds)
        : [];

    if (shouldDeepCopyToDurcharbeit || shouldDuplicateLinkedModules) {
      const sourceModuleById = new Map(sourceModulesForDuplication.map((moduleRow) => [moduleRow.id, moduleRow]));
      const missingSourceModuleId = source.moduleIds.find((moduleId) => !sourceModuleById.has(moduleId));
      if (missingSourceModuleId) {
        logAction("warn", "fragebogen_duplicate_source_module_missing", {
          req,
          action: "fragebogen_duplicate",
          result: "rejected",
          statusCode: 400,
          requestClass: "client_error",
          startedAtNs,
          details: { missingSourceModuleId },
        });
        res.status(400).json({ error: "Mindestens ein verknüpftes Modul der Quelle konnte nicht geladen werden." });
        return;
      }
    }

    const now = new Date();
    const creationResult = await db.transaction(async (tx) => {
      if (shouldDeepCopyToDurcharbeit) {
        return deepCopyFragebogenToDurcharbeitTx({
          tx,
          source,
          sourceModules: sourceModulesForDuplication,
          now,
        });
      }

      const targetCfg = pickScopeConfig(targetScope);

      const targetModuleIds = shouldDuplicateLinkedModules
        ? await (async () => {
            const targetSectionKeywords = [targetMainSectionForModuleDup as MainSection];
            const sourceModuleById = new Map(sourceModulesForDuplication.map((moduleRow) => [moduleRow.id, moduleRow]));
            const duplicatedModuleIds: string[] = [];

            for (const sourceModuleId of source.moduleIds) {
              const sourceModule = sourceModuleById.get(sourceModuleId);
              if (!sourceModule) {
                throw new DomainValidationError("Mindestens ein verknüpftes Modul der Quelle konnte nicht geladen werden.");
              }

              const [createdModule] = await tx
                .insert(targetCfg.moduleTable as typeof moduleMain)
                .values({
                  name: `Kopie von ${sourceModule.name}`,
                  description: sourceModule.description ?? "",
                  ...(targetScope === "main"
                    ? { sectionKeywords: targetSectionKeywords }
                    : {}),
                  createdAt: now,
                  updatedAt: now,
                } as typeof moduleMain.$inferInsert)
                .returning();

              if (!createdModule) {
                throw new Error("Modul-Duplikat konnte nicht erstellt werden.");
              }

              const questionIds = sourceModule.questions
                .map((question) => question.id)
                .filter((id): id is string => typeof id === "string");
              const sourceChainsByQuestionId = new Map(
                sourceModule.questions
                  .filter((question) => typeof question.id === "string")
                  .map((question) => [question.id as string, question.chains]),
              );

              ensureAllUuids(questionIds, "Frage");
              if (questionIds.length > 0) {
                const existingQuestions = await tx
                  .select({ id: questionBankShared.id })
                  .from(questionBankShared)
                  .where(and(inArray(questionBankShared.id, questionIds), eq(questionBankShared.isDeleted, false)));
                const foundQuestionIds = new Set(existingQuestions.map((row) => row.id));
                const missingQuestionIds = questionIds.filter((id) => !foundQuestionIds.has(id));
                if (missingQuestionIds.length > 0) {
                  throw new DomainValidationError("Mindestens eine verknüpfte Frage existiert nicht mehr.");
                }
              }

              if (questionIds.length > 0) {
                await tx.insert(targetCfg.linkTable as typeof moduleMainQuestion).values(
                  questionIds.map((questionId, orderIndex) => ({
                    moduleId: createdModule.id,
                    questionId,
                    orderIndex,
                    isDeleted: false,
                    deletedAt: null,
                    createdAt: now,
                    updatedAt: now,
                  })),
                );
              }

              await upsertModuleQuestionChainsTx(tx, {
                scope: targetScope,
                moduleId: createdModule.id,
                questionChainInputs: questionIds.map((questionId) => {
                  const chains = sourceChainsByQuestionId.get(questionId);
                  return chains ? { questionId, chains } : { questionId };
                }),
              });

              duplicatedModuleIds.push(createdModule.id);
            }

            return duplicatedModuleIds;
          })()
        : source.moduleIds;

      if (!shouldDuplicateLinkedModules) {
        await validateModuleIdsExist(tx, targetScope, source.moduleIds);
      }

      const [created] = await tx
        .insert(targetCfg.fbTable as typeof fragebogenMain)
        .values({
          name: `Kopie von ${source.name}`,
          description: source.description ?? "",
          ...(targetScope === "main"
            ? {
                sectionKeywords:
                  body.data.sectionKeywords && body.data.sectionKeywords.length > 0
                    ? body.data.sectionKeywords
                    : ((source.sectionKeywords as MainSection[] | undefined) ?? (["standard"] as MainSection[])),
              }
            : {}),
          nurEinmalAusfuellbar: source.nurEinmalAusfuellbar ?? false,
          status: "inactive",
          scheduleType: "always",
          startDate: null,
          endDate: null,
          createdAt: now,
          updatedAt: now,
        } as typeof fragebogenMain.$inferInsert)
        .returning();
      if (!created) {
        throw new Error("Fragebogen-Duplikat konnte nicht erstellt werden.");
      }

      const moduleIds = Array.from(new Set(targetModuleIds));
      if (moduleIds.length > 0) {
        await tx.insert(targetCfg.fbModuleLink as typeof fragebogenMainModule).values(
          moduleIds.map((moduleId, orderIndex) => ({
            fragebogenId: created.id,
            moduleId,
            orderIndex,
            isDeleted: false,
            deletedAt: null,
            createdAt: now,
            updatedAt: now,
          })),
        );
      }
      await saveSharedSpezialfragenTx(tx, targetScope, created.id, source.spezialfragen ?? []);
      return {
        fragebogenId: created.id,
        moduleCount: moduleIds.length,
        questionCount: 0,
        spezialfragenCount: source.spezialfragen?.length ?? 0,
      };
    });

    const createdId = creationResult.fragebogenId;
    const [fragebogen] = await fetchFragebogenUi(targetScope, [createdId]);
    if (!fragebogen) {
      throw new Error("Das erstellte Fragebogen-Duplikat konnte nicht geladen werden.");
    }
    const copiedModules = shouldDeepCopyToDurcharbeit
      ? await fetchModulesUi("durcharbeit", fragebogen.moduleIds)
      : undefined;
    res.status(201).json({
      fragebogen,
      ...(copiedModules ? { modules: copiedModules } : {}),
    });
    logAction("info", "fragebogen_duplicate_success", {
      req,
      action: "fragebogen_duplicate",
      result: "success",
      statusCode: 201,
      requestClass: "success",
      startedAtNs,
      details: {
        sourceScope,
        targetScope,
        sourceFragebogenId: req.params.id,
        targetFragebogenId: createdId,
        deepCopiedToDurcharbeit: shouldDeepCopyToDurcharbeit,
        duplicatedModulesToTargetSection: shouldDuplicateLinkedModules,
        moduleCount: creationResult.moduleCount,
        questionCount: creationResult.questionCount,
        spezialfragenCount: creationResult.spezialfragenCount,
      },
    });
  } catch (error) {
    if (
      error instanceof DomainValidationError
      || (error instanceof Error && error.message.includes("Modul"))
    ) {
      logAction("warn", "fragebogen_duplicate_module_error", {
        req,
        action: "fragebogen_duplicate",
        result: "failure",
        statusCode: 400,
        requestClass: "client_error",
        startedAtNs,
        details: { message: error.message },
      });
      res.status(400).json({ error: error.message });
      return;
    }
    logAction("error", "fragebogen_duplicate_failed", {
      req,
      action: "fragebogen_duplicate",
      result: "failure",
      statusCode: 500,
      requestClass: "server_error",
      startedAtNs,
      error,
    });
    markErrorAsLogged(error);
    next(error);
  }
});

adminFragebogenRouter.post("/modules/:scope/:id/duplicate", async (req, res, next) => {
  const startedAtNs = startActionTimer();
  try {
    const sourceScope = getScopeParam(req.params as Record<string, string | undefined>);
    if (!isUuid(req.params.id)) {
      logAction("warn", "module_duplicate_invalid_id", {
        req,
        action: "module_duplicate",
        result: "rejected",
        statusCode: 400,
        requestClass: "client_error",
        startedAtNs,
      });
      res.status(400).json({ error: "Ungültige Modul-ID." });
      return;
    }
    const body = z
      .object({
        targetScope: scopeSchema.optional(),
        sectionKeywords: z.array(mainSectionSchema).optional(),
      })
      .strict()
      .safeParse(req.body ?? {});
    if (!body.success) {
      logAction("warn", "module_duplicate_invalid_payload", {
        req,
        action: "module_duplicate",
        result: "rejected",
        statusCode: 400,
        requestClass: "client_error",
        startedAtNs,
      });
      res.status(400).json({ error: "Ungültige Duplicate-Payload." });
      return;
    }
    const targetScope = body.data.targetScope ?? sourceScope;
    if (questionPoolScope(sourceScope) !== questionPoolScope(targetScope)) {
      res.status(400).json({
        error: "Durcharbeit-Module können wegen des isolierten Fragenpools nur innerhalb von Durcharbeit dupliziert werden.",
      });
      return;
    }

    const [source] = await fetchModulesUi(sourceScope, [req.params.id]);
    if (!source) {
      logAction("warn", "module_duplicate_source_not_found", {
        req,
        action: "module_duplicate",
        result: "rejected",
        statusCode: 404,
        requestClass: "client_error",
        startedAtNs,
      });
      res.status(404).json({ error: "Quelle nicht gefunden." });
      return;
    }

    const now = new Date();
    const createdId = await db.transaction(async (tx) => {
      const cfg = pickScopeConfig(targetScope);
      const [created] = await tx
        .insert(cfg.moduleTable as typeof moduleMain)
        .values({
          name: `Kopie von ${source.name}`,
          description: source.description ?? "",
          ...(targetScope === "main"
            ? {
                sectionKeywords:
                  body.data.sectionKeywords && body.data.sectionKeywords.length > 0
                    ? body.data.sectionKeywords
                    : ((source.sectionKeywords as MainSection[] | undefined) ?? (["standard"] as MainSection[])),
              }
            : {}),
          createdAt: now,
          updatedAt: now,
        } as typeof moduleMain.$inferInsert)
        .returning();
      if (!created) {
        throw new Error("Modul-Duplikat konnte nicht erstellt werden.");
      }

      const questionIds = source.questions.map((question) => question.id).filter((id): id is string => typeof id === "string");
      const sourceChainsByQuestionId = new Map(
        source.questions
          .filter((question) => typeof question.id === "string")
          .map((question) => [question.id as string, question.chains]),
      );
      ensureAllUuids(questionIds, "Frage");
      if (questionIds.length > 0) {
        const existing = await tx
          .select({ id: questionBankShared.id })
          .from(questionBankShared)
          .where(and(inArray(questionBankShared.id, questionIds), eq(questionBankShared.isDeleted, false)));
        const found = new Set(existing.map((row) => row.id));
        const missing = questionIds.filter((id) => !found.has(id));
        if (missing.length > 0) {
          throw new DomainValidationError("Mindestens eine verknüpfte Frage existiert nicht mehr.");
        }
      }
      if (questionIds.length > 0) {
        await tx.insert(cfg.linkTable as typeof moduleMainQuestion).values(
          questionIds.map((questionId, orderIndex) => ({
            moduleId: created.id,
            questionId,
            orderIndex,
            isDeleted: false,
            deletedAt: null,
            createdAt: now,
            updatedAt: now,
          })),
        );
      }
      await upsertModuleQuestionChainsTx(tx, {
        scope: targetScope,
        moduleId: created.id,
        questionChainInputs: questionIds.map((questionId) => {
          const chains = sourceChainsByQuestionId.get(questionId);
          return chains ? { questionId, chains } : { questionId };
        }),
      });
      return created.id;
    });

    const [module] = await fetchModulesUi(targetScope, [createdId]);
    res.status(201).json({ module });
    logAction("info", "module_duplicate_success", {
      req,
      action: "module_duplicate",
      result: "success",
      statusCode: 201,
      requestClass: "success",
      startedAtNs,
      details: {
        sourceScope,
        targetScope,
        sourceModuleId: req.params.id,
        targetModuleId: createdId,
        questionCount: source.questions.length,
      },
    });
  } catch (error) {
    logAction("error", "module_duplicate_failed", {
      req,
      action: "module_duplicate",
      result: "failure",
      statusCode: 500,
      requestClass: "server_error",
      startedAtNs,
      error,
    });
    markErrorAsLogged(error);
    next(error);
  }
});

adminFragebogenRouter.get("/question-map", async (req, res, next) => {
  try {
    const parsed = z
      .object({
        ids: z.string().optional(),
        scope: scopeSchema.optional(),
      })
      .safeParse(req.query);
    if (!parsed.success) {
      res.status(400).json({ error: "Ungültige Query." });
      return;
    }
    const ids = (parsed.data.ids ?? "")
      .split(",")
      .map((entry) => entry.trim())
      .filter(isUuid);
    if (ids.length === 0) {
      res.status(200).json({ questions: [] });
      return;
    }
    const questionMap = await fetchQuestionsByIds(db, ids, parsed.data.scope);
    res.status(200).json({ questions: ids.map((id) => questionMap.get(id)).filter(Boolean) });
  } catch (error) {
    next(error);
  }
});

adminFragebogenRouter.use((err: unknown, req: Request, res: Response, next: NextFunction) => {
  if (err instanceof DomainValidationError) {
    logger.warn("fragebogen_domain_validation_error", {
      ...getRequestLogMeta(req),
      message: err.message,
    });
    res.status(400).json({ error: err.message });
    return;
  }
  if (err instanceof z.ZodError) {
    logger.warn("fragebogen_zod_validation_error", {
      ...getRequestLogMeta(req),
      issues: err.issues.map((issue) => ({
        code: issue.code,
        path: issue.path.join("."),
      })),
    });
    res.status(400).json({ error: "Ungültige Eingabedaten." });
    return;
  }
  logger.error("fragebogen_unhandled_router_error", {
    ...getRequestLogMeta(req),
    error: serializeError(err),
  });
  markErrorAsLogged(err);
  next(err);
});

export { adminFragebogenRouter };
