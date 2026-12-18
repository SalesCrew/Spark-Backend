import { z } from "zod";

// A question has one ID and can be linked into several modules (and questionnaires as
// Spezialfrage). Editing it therefore changes every place it is used. Every edit of an
// already saved question needs an explicit choice:
//   "new"  – save the edited version as a new question that replaces the original only in
//            the module/questionnaire being saved; the original stays unchanged elsewhere.
//   "edit" – really edit this question everywhere it is used.

export const QUESTION_EDIT_DECISION_REQUIRED = "question_edit_decision_required";

export const questionEditChoiceSchema = z.enum(["new", "edit"]);
export const questionEditDecisionsSchema = z.record(z.string(), questionEditChoiceSchema);

export type QuestionEditChoice = z.infer<typeof questionEditChoiceSchema>;
export type QuestionEditDecisions = Record<string, QuestionEditChoice>;

type RuleLike = { triggerQuestionId?: string | null | undefined; targetQuestionIds?: readonly string[] | null | undefined };
type QuestionLike = { id?: string | null | undefined; rules?: readonly RuleLike[] | null | undefined };

export type QuestionUsageCampaign = {
  name: string;
  state: "active" | "scheduled";
  scheduleType: "always" | "scheduled";
  startDate: string | null;
  endDate: string | null;
};

export type QuestionUsageFragebogen = {
  id: string;
  name: string;
  scope: string;
  status: string;
  campaigns: QuestionUsageCampaign[];
};

export type QuestionUsageModule = {
  id: string;
  name: string;
  scope: string;
  sectionKeywords: string[];
  fragebogen: QuestionUsageFragebogen[];
};

export type QuestionEditConflict = {
  id: string;
  textBefore: string;
  textAfter: string;
  changes: string[];
  otherModules: QuestionUsageModule[];
  otherSpezialIn: QuestionUsageFragebogen[];
  /** Questions in the same save whose conditions point at this one; they become new too when this one does. */
  ruleDependents: Array<{ id: string; text: string }>;
};

export type QuestionEditContext = {
  kind: "module" | "fragebogen";
  scope: string;
  id: string | null;
  name: string;
  /** Questionnaires that show the edited module (module) or the questionnaire itself. */
  fragebogen: QuestionUsageFragebogen[];
};

export class QuestionEditDecisionRequiredError extends Error {
  readonly code = QUESTION_EDIT_DECISION_REQUIRED;

  constructor(
    public readonly context: QuestionEditContext,
    public readonly questions: QuestionEditConflict[],
  ) {
    super(
      questions.length === 1
        ? "Du änderst eine bestehende Frage. Bitte wähle, ob sie neu angelegt oder überall geändert wird."
        : `Du änderst ${questions.length} bestehende Fragen. Bitte wähle je Frage, ob sie neu angelegt oder überall geändert wird.`,
    );
    this.name = "QuestionEditDecisionRequiredError";
  }

  toResponseBody() {
    return { error: this.message, code: this.code, context: this.context, questions: this.questions };
  }
}

function ruleReferences(question: QuestionLike): string[] {
  const refs = new Set<string>();
  for (const rule of question.rules ?? []) {
    const trigger = (rule.triggerQuestionId ?? "").trim();
    if (trigger) refs.add(trigger);
    for (const target of rule.targetQuestionIds ?? []) {
      const trimmed = (target ?? "").trim();
      if (trimmed) refs.add(trimmed);
    }
  }
  return Array.from(refs);
}

/** For each question id, the other questions in the same save whose conditions point at it. */
export function ruleDependentsById(questions: readonly QuestionLike[]): Map<string, Set<string>> {
  const dependents = new Map<string, Set<string>>();
  for (const question of questions) {
    const ownId = question.id ?? "";
    if (!ownId) continue;
    for (const ref of ruleReferences(question)) {
      if (ref === ownId) continue;
      const set = dependents.get(ref) ?? new Set<string>();
      set.add(ownId);
      dependents.set(ref, set);
    }
  }
  return dependents;
}

function closeOverDependents(start: Iterable<string>, dependents: Map<string, Set<string>>): Set<string> {
  const result = new Set<string>(start);
  const queue = Array.from(result);
  while (queue.length > 0) {
    const current = queue.shift()!;
    for (const dependent of dependents.get(current) ?? []) {
      if (result.has(dependent)) continue;
      result.add(dependent);
      queue.push(dependent);
    }
  }
  return result;
}

/** Questions that must become new together with `questionId` because their conditions point at it. */
export function transitiveRuleDependents(questionId: string, questions: readonly QuestionLike[]): string[] {
  const dependents = ruleDependentsById(questions);
  const closed = closeOverDependents([questionId], dependents);
  closed.delete(questionId);
  const order = new Map(questions.map((question, index) => [question.id ?? "", index]));
  return Array.from(closed).sort((left, right) => (order.get(left) ?? 0) - (order.get(right) ?? 0));
}

export type QuestionForkPlan = {
  /** Saved questions that are saved as new questions (chosen "new" or pulled along by a condition). */
  forkIds: Set<string>;
  /** Saved questions that become new only because a condition points at a question chosen as "new". */
  forcedIds: Set<string>;
  /** Edited saved questions without a decision. */
  missingIds: string[];
};

/**
 * Decides which saved questions are saved as new questions. Only questions that exist and
 * whose content changed (`editedIds`) need a decision; a question that is not edited but
 * whose condition points at a question saved as new is pulled along, because a condition
 * can only point at questions in the same module.
 */
export function planQuestionForks(
  editedIds: readonly string[],
  questions: readonly QuestionLike[],
  decisions: QuestionEditDecisions | undefined,
  existingIds: ReadonlySet<string>,
): QuestionForkPlan {
  const chosenNew = editedIds.filter((id) => decisions?.[id] === "new");
  const dependents = ruleDependentsById(questions);
  const closed = closeOverDependents(chosenNew, dependents);
  const forkIds = new Set(Array.from(closed).filter((id) => existingIds.has(id)));
  const forcedIds = new Set(Array.from(forkIds).filter((id) => !chosenNew.includes(id)));
  const missingIds = editedIds.filter((id) => !forkIds.has(id) && decisions?.[id] !== "edit");
  return { forkIds, forcedIds, missingIds };
}

/** Replaces references to forked questions inside conditions. */
export function remapRuleReferences<T extends QuestionLike>(question: T, idMap: ReadonlyMap<string, string>): T {
  if (!question.rules || question.rules.length === 0 || idMap.size === 0) return question;
  return {
    ...question,
    rules: question.rules.map((rule) => ({
      ...rule,
      triggerQuestionId: rule.triggerQuestionId ? idMap.get(rule.triggerQuestionId) ?? rule.triggerQuestionId : rule.triggerQuestionId,
      targetQuestionIds: (rule.targetQuestionIds ?? []).map((target) => idMap.get(target) ?? target),
    })),
  };
}

/** Same rule as the admin campaign usage badges: is a campaign running or planned on `today` (Vienna date)? */
export function campaignUsageState(
  campaign: { status: string; scheduleType: string; startDate: string | null; endDate: string | null },
  today: string,
): "active" | "scheduled" | "inactive" {
  if (campaign.status === "inactive") return "inactive";
  if (campaign.scheduleType === "always") return campaign.status === "active" ? "active" : "inactive";
  const valid = (value: string | null): value is string => typeof value === "string" && /^\d{4}-\d{2}-\d{2}$/.test(value);
  if (!valid(campaign.startDate) || !valid(campaign.endDate) || campaign.startDate > campaign.endDate) return "inactive";
  if (today < campaign.startDate) return "scheduled";
  return today <= campaign.endDate ? "active" : "inactive";
}

export function viennaToday(now: Date = new Date()): string {
  return new Intl.DateTimeFormat("en-CA", { timeZone: "Europe/Vienna", year: "numeric", month: "2-digit", day: "2-digit" }).format(now);
}
