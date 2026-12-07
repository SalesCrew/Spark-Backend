import { randomUUID } from "node:crypto";
import { and, asc, eq, inArray, ne, sql } from "drizzle-orm";
import {
  smSMDurcharbeitCampaigns as campaigns, smSMDurcharbeitTargets as targets, smSMDurcharbeitOwnerRevisions as owners,
  smSMDurcharbeitVisits as visits, smSMDurcharbeitTimeRevisions as times, smSMDurcharbeitTimeRequests as timeRequests,
  smSMDurcharbeitFileLinks as links, smQuestionnaireSubmissions as submissions, smQuestionnaireSubmissionSections as sections,
  smQuestionnaireSubmissionQuestions as questions, smQuestionAnswers as answers, smQuestionAnswerOptions as options,
  smQuestionAnswerMatrixCells as cells, smQuestionAnswerFiles as files, smQuestionAnswerEvents as answerEvents,
  smAnswerChangeRequests as changeRequests, smQuestionnaireSubmissionDeleteRequests as deleteRequests, users,
} from "./lib/schema.js";
import {
  SMDurcharbeitCampaignError, SMDurcharbeitEvent, loadSMDurcharbeitTarget, reconcileSMDurcharbeitTarget,
  type SMDurcharbeitExecutor, type SMDurcharbeitTargetContext, type SMDurcharbeitTx,
} from "./sm-SMDurcharbeit-campaign.shared.js";
import { SMDurcharbeitAnswerFiles } from "./sm-SMDurcharbeit-answer-reuse.shared.js";

/**
 * Admin correction for a visit recorded at the wrong market (meeting 24.11.2026).
 *
 * The visit, its answers, photos and time are carried over to the market that was actually visited, inside the same
 * campaign and calendar month. Historical identities are immutable (see SMDurcharbeit_context_integrity), so nothing is
 * rewritten in place: the wrong submission is invalidated exactly like an approved SM deletion request and stays in the
 * database, and a new visit with a faithful copy is recorded at the right market. Photo bytes are never copied or deleted;
 * the copy references the same storage objects. Both markets get an audit event pointing at each other.
 */
const fail = (code: string, message: string, status = 409): never => { throw new SMDurcharbeitCampaignError(status, code, message); };

export type SMDurcharbeitVisitMoveInput = { sourceTargetId: string; visitId: string; destinationTargetId: string };
export type SMDurcharbeitVisitMovePreview = Awaited<ReturnType<typeof previewSMDurcharbeitVisitMove>>;

function marketLabel(context: SMDurcharbeitTargetContext) {
  const snapshot = context.target.marketSnapshot;
  return {
    name: String(snapshot.name ?? context.market.name),
    address: String(snapshot.address ?? context.market.address),
    postalCode: String(snapshot.postalCode ?? context.market.postalCode),
    city: String(snapshot.city ?? context.market.city),
  };
}

async function loadMoveState(executor: SMDurcharbeitExecutor, input: SMDurcharbeitVisitMoveInput) {
  if (input.sourceTargetId === input.destinationTargetId) return fail("smdurcharbeit_move_same_target", "Bitte einen anderen Markt auswählen.", 400);
  const source = await loadSMDurcharbeitTarget(executor, input.sourceTargetId);
  const destination = await loadSMDurcharbeitTarget(executor, input.destinationTargetId);
  if (source.campaign.id !== destination.campaign.id || source.period.id !== destination.period.id) {
    return fail("smdurcharbeit_move_scope", "Der richtige Markt muss in derselben Kampagne und im selben Monat liegen.", 400);
  }
  if (source.campaign.status === "draft") return fail("smdurcharbeit_move_draft_campaign", "Entwürfe haben noch keine Besuche.");
  if (source.membership.id === destination.membership.id) return fail("smdurcharbeit_move_same_target", "Bitte einen anderen Markt auswählen.", 400);

  const [visit] = await executor.select().from(visits).where(and(eq(visits.id, input.visitId), eq(visits.targetId, source.target.id))).limit(1);
  const [submission] = visit ? await executor.select().from(submissions).where(and(eq(submissions.SMDurcharbeitVisitId, visit.id),
    eq(submissions.isCurrent, true), eq(submissions.isDeleted, false))).limit(1) : [];
  if (!visit || !submission || submission.status !== "submitted") {
    return fail("smdurcharbeit_move_visit_unavailable", "Dieser Besuch ist nicht mehr als abgeschlossener Besuch vorhanden. Bitte neu laden.");
  }

  if (destination.target.eligibility !== "required") return fail("smdurcharbeit_move_destination_waived", "Der richtige Markt ist in diesem Monat ausgenommen.");
  if (destination.market.isDeleted) return fail("smdurcharbeit_move_destination_deleted", "Der richtige Markt wurde gelöscht.");
  const [destinationDraft] = await executor.select({ id: submissions.id }).from(submissions).where(and(eq(submissions.SMDurcharbeitTargetId, destination.target.id),
    eq(submissions.status, "draft"), eq(submissions.isCurrent, true), eq(submissions.isDeleted, false))).limit(1);
  if (destinationDraft) return fail("smdurcharbeit_move_destination_draft", "Am richtigen Markt läuft gerade ein Besuch. Bitte diesen zuerst abschließen oder verwerfen.");
  const [destinationDone] = await executor.select({ id: submissions.id }).from(submissions)
    .innerJoin(targets, eq(targets.id, submissions.SMDurcharbeitTargetId))
    .where(and(eq(targets.campaignMarketId, destination.membership.id), eq(submissions.status, "submitted"),
      eq(submissions.isCurrent, true), eq(submissions.isDeleted, false))).limit(1);
  if (destinationDone) return fail("smdurcharbeit_move_destination_completed", "Der richtige Markt ist in dieser Kampagne bereits erledigt.");

  const [pendingTime] = await executor.select({ id: timeRequests.id }).from(timeRequests).where(and(eq(timeRequests.visitId, visit.id), eq(timeRequests.status, "pending"))).limit(1);
  const [pendingChange] = await executor.select({ id: changeRequests.id }).from(changeRequests).where(and(eq(changeRequests.submissionId, submission.id), eq(changeRequests.status, "pending"), eq(changeRequests.isDeleted, false))).limit(1);
  const [pendingDelete] = await executor.select({ id: deleteRequests.id }).from(deleteRequests).where(and(eq(deleteRequests.submissionId, submission.id), eq(deleteRequests.status, "pending"), eq(deleteRequests.isDeleted, false))).limit(1);
  if (pendingTime || pendingChange || pendingDelete) return fail("smdurcharbeit_move_request_pending", "Zu diesem Besuch gibt es eine offene Anfrage des SM. Bitte diese zuerst bearbeiten.");

  return { source, destination, visit, submission };
}

/** Read-only summary for the confirmation dialog. */
export async function previewSMDurcharbeitVisitMove(executor: SMDurcharbeitExecutor, input: SMDurcharbeitVisitMoveInput) {
  const { source, destination, visit, submission } = await loadMoveState(executor, input);
  const currentAnswers = await executor.select({ id: answers.id, state: answers.answerState }).from(answers)
    .where(and(eq(answers.submissionId, submission.id), eq(answers.isCurrent, true), eq(answers.isDeleted, false)));
  const photos = await SMDurcharbeitAnswerFiles(executor, currentAnswers.map(answer => answer.id));
  const [time] = await executor.select().from(times).where(and(eq(times.visitId, visit.id), eq(times.isCurrent, true))).limit(1);
  const [remaining] = await executor.select({ count: sql<number>`count(*)::int` }).from(submissions)
    .innerJoin(targets, eq(targets.id, submissions.SMDurcharbeitTargetId))
    .where(and(eq(targets.campaignMarketId, source.membership.id), ne(submissions.id, submission.id), eq(submissions.status, "submitted"),
      eq(submissions.isCurrent, true), eq(submissions.isDeleted, false)));
  const people = await executor.select({ id: users.id, firstName: users.firstName, lastName: users.lastName }).from(users)
    .where(inArray(users.id, [...new Set([visit.smUserId, destination.owner.smUserId])]));
  const name = (id: string) => { const person = people.find(row => row.id === id); return person ? `${person.firstName ?? ""} ${person.lastName ?? ""}`.trim() : "Unbekannt"; };
  return {
    month: source.period.month,
    campaign: { id: source.campaign.id, name: source.campaign.name },
    visit: {
      id: visit.id, submissionId: submission.id, smUserId: visit.smUserId, smName: name(visit.smUserId),
      submittedAt: submission.submittedAt?.toISOString() ?? null,
      startedAt: (time?.startedAt ?? submission.visitStartedAt)?.toISOString() ?? null,
      completedAt: (time?.completedAt ?? submission.visitCompletedAt)?.toISOString() ?? null,
      answeredCount: currentAnswers.filter(answer => answer.state === "answered").length, photoCount: photos.length,
    },
    source: { targetId: source.target.id, revision: source.target.revision, market: marketLabel(source), staysCompleted: (remaining?.count ?? 0) > 0 },
    destination: {
      targetId: destination.target.id, revision: destination.target.revision, market: marketLabel(destination),
      plannedSmUserId: destination.owner.smUserId, plannedSmName: name(destination.owner.smUserId),
      plannedForOtherSm: destination.owner.smUserId !== visit.smUserId,
    },
  };
}

/** Locks campaign, then both targets in id order (same order as every other Durcharbeit writer). */
async function lockBoth(tx: SMDurcharbeitTx, input: SMDurcharbeitVisitMoveInput) {
  const identities = await tx.select({ id: targets.id, campaignId: targets.campaignId }).from(targets)
    .where(inArray(targets.id, [input.sourceTargetId, input.destinationTargetId]));
  if (identities.length !== 2) return fail("smdurcharbeit_target_missing", "Dieses Monatsziel wurde nicht gefunden.", 404);
  if (new Set(identities.map(row => row.campaignId)).size !== 1) return fail("smdurcharbeit_move_scope", "Der richtige Markt muss in derselben Kampagne und im selben Monat liegen.", 400);
  await tx.select({ id: campaigns.id }).from(campaigns).where(eq(campaigns.id, identities[0]!.campaignId)).for("update");
  await tx.select({ id: targets.id }).from(targets).where(inArray(targets.id, identities.map(row => row.id))).orderBy(asc(targets.id)).for("update");
}

export async function moveSMDurcharbeitVisit(tx: SMDurcharbeitTx, actorId: string, input: SMDurcharbeitVisitMoveInput & {
  expectedRevision: number; expectedDestinationRevision: number; reason: string;
}) {
  await lockBoth(tx, input);
  const { source, destination, visit, submission } = await loadMoveState(tx, input);
  if (source.target.revision !== input.expectedRevision || destination.target.revision !== input.expectedDestinationRevision) {
    return fail("smdurcharbeit_target_stale", "Der Monatsstand wurde geändert. Bitte neu laden.");
  }
  await tx.select({ id: submissions.id }).from(submissions).where(eq(submissions.id, submission.id)).for("update");
  const now = new Date(), reason = input.reason.trim();
  const from = marketLabel(source), to = marketLabel(destination);

  // The visit stays with the SM who made it. Reuse the right market's planned revision when it is the same SM,
  // otherwise record a month revision for that SM so completion proof stays consistent (owner = visit SM).
  let ownerRevisionId = destination.target.ownerRevisionId;
  if (destination.owner.smUserId !== visit.smUserId) {
    const [owner] = await tx.insert(owners).values({ campaignMarketId: destination.membership.id, month: destination.period.month, smUserId: visit.smUserId,
      sourcePerson: null, reason: `Admin-Korrektur: Besuch von ${from.name} übernommen`, actorUserId: actorId }).returning();
    ownerRevisionId = owner!.id;
  }

  const newVisitId = randomUUID(), newSubmissionId = randomUUID();
  await tx.insert(visits).values({ id: newVisitId, targetId: destination.target.id, ownerRevisionId, smUserId: visit.smUserId,
    basisSubmissionId: null, basisRevision: destination.target.revision + 1 });
  const { id: _id, SMDurcharbeitVisitId: _visit, SMDurcharbeitTargetId: _target, smMarketId: _market, supersedesSubmissionId: _supersedes,
    clientSubmissionToken: _token, createdAt: _created, updatedAt: _updated, ...kept } = submission;
  await tx.insert(submissions).values({ ...kept, id: newSubmissionId, SMDurcharbeitVisitId: newVisitId, SMDurcharbeitTargetId: destination.target.id,
    smMarketId: destination.membership.smMarketId, supersedesSubmissionId: null, revisionNumber: 1, isCurrent: true,
    clientSubmissionToken: `smdurcharbeit-market-correction:${newSubmissionId}`,
    marketNameSnapshot: to.name, marketAddressSnapshot: to.address, marketPostalCodeSnapshot: to.postalCode, marketCitySnapshot: to.city,
    invalidatedAt: null, invalidatedByUserId: null, invalidationReason: null, isDeleted: false, deletedAt: null, createdAt: now, updatedAt: now });

  // Same questionnaire version (same campaign month), so the resolved graph is copied 1:1 with new ids.
  const sourceSections = await tx.select().from(sections).where(and(eq(sections.submissionId, submission.id), eq(sections.isDeleted, false)));
  const sectionIds = new Map<string, string>();
  for (const { id, submissionId: _s, createdAt: _c, updatedAt: _u, ...section } of sourceSections) {
    const next = randomUUID(); sectionIds.set(id, next);
    await tx.insert(sections).values({ ...section, id: next, submissionId: newSubmissionId, createdAt: now, updatedAt: now });
  }
  const sourceQuestions = await tx.select().from(questions).where(and(eq(questions.submissionId, submission.id), eq(questions.isDeleted, false)));
  const questionIds = new Map<string, string>();
  for (const { id, submissionId: _s, submissionSectionId, createdAt: _c, updatedAt: _u, ...question } of sourceQuestions) {
    const sectionId = sectionIds.get(submissionSectionId);
    if (!sectionId) continue;
    const next = randomUUID(); questionIds.set(id, next);
    await tx.insert(questions).values({ ...question, id: next, submissionId: newSubmissionId, submissionSectionId: sectionId, createdAt: now, updatedAt: now });
  }

  const sourceAnswers = await tx.select().from(answers).where(and(eq(answers.submissionId, submission.id), eq(answers.isCurrent, true), eq(answers.isDeleted, false)));
  const answerIds = sourceAnswers.map(answer => answer.id);
  const [sourceOptions, sourceCells, sourceFiles] = await Promise.all([
    answerIds.length ? tx.select().from(options).where(and(inArray(options.answerId, answerIds), eq(options.isDeleted, false))) : [],
    answerIds.length ? tx.select().from(cells).where(and(inArray(cells.answerId, answerIds), eq(cells.isDeleted, false))) : [],
    SMDurcharbeitAnswerFiles(tx, answerIds),
  ]);
  let photoCount = 0;
  for (const original of sourceAnswers) {
    const questionId = questionIds.get(original.submissionQuestionId);
    if (!questionId) continue;
    const answerId = randomUUID();
    // Photo metadata rows are copied onto the new answer; they point at the same stored objects.
    const fileIds = new Map<string, string>();
    const copiedFiles = sourceFiles.filter(file => file.answerId === original.id).map(({ id, answerId: _a, SMDurcharbeitInherited: _i, createdAt: _c, updatedAt: _u, ...file }) => {
      const next = randomUUID(); fileIds.set(id, next);
      return { ...file, id: next, answerId, createdAt: now, updatedAt: now };
    });
    const value = original.valueJson as { kind?: string; fileIds?: string[] } | null;
    const valueJson = value?.kind === "photo" && Array.isArray(value.fileIds)
      ? { ...value, fileIds: value.fileIds.flatMap(id => fileIds.has(id) ? [fileIds.get(id)!] : []) } : original.valueJson;
    const { id: _id, submissionId: _s, submissionQuestionId: _q, supersedesAnswerId: _sup, createdAt: _c, updatedAt: _u, ...answer } = original;
    await tx.insert(answers).values({ ...answer, id: answerId, submissionId: newSubmissionId, submissionQuestionId: questionId, supersedesAnswerId: null,
      valueJson, createdAt: now, updatedAt: now });
    const copiedOptions = sourceOptions.filter(row => row.answerId === original.id).map(({ id: _o, answerId: _a, createdAt: _c, updatedAt: _u, ...row }) => ({ ...row, id: randomUUID(), answerId, createdAt: now, updatedAt: now }));
    const copiedCells = sourceCells.filter(row => row.answerId === original.id).map(({ id: _o, answerId: _a, createdAt: _c, updatedAt: _u, ...row }) => ({ ...row, id: randomUUID(), answerId, createdAt: now, updatedAt: now }));
    if (copiedOptions.length) await tx.insert(options).values(copiedOptions);
    if (copiedCells.length) await tx.insert(cells).values(copiedCells);
    if (copiedFiles.length) { await tx.insert(files).values(copiedFiles); photoCount += copiedFiles.length; }
    await tx.insert(answerEvents).values({ answerId, submissionId: newSubmissionId, eventType: "correction", answerVersion: answer.answerVersion, actorUserId: actorId,
      payload: { SMDurcharbeitMarketCorrection: true, sourceSubmissionId: submission.id, sourceAnswerId: original.id, reason } });
  }

  // The working time moves with the visit; the wrong visit keeps its history but no longer counts.
  const [time] = await tx.select().from(times).where(and(eq(times.visitId, visit.id), eq(times.isCurrent, true))).limit(1).for("update");
  if (time) {
    await tx.update(times).set({ isCurrent: false }).where(eq(times.id, time.id));
    await tx.insert(times).values({ visitId: newVisitId, revisionNumber: 1, startedAt: time.startedAt, completedAt: time.completedAt, actualMinutes: time.actualMinutes,
      travelMinutes: time.travelMinutes, reason: `Admin-Korrektur: Besuch von ${from.name} übernommen`, actorUserId: actorId });
  }

  // Invalidate the wrong submission exactly like an approved deletion request; rows stay for the audit trail.
  if (answerIds.length) {
    await tx.update(links).set({ isDeleted: true }).where(and(inArray(links.answerId, answerIds), eq(links.isDeleted, false)));
    await tx.update(files).set({ isDeleted: true, deletedAt: now, updatedAt: now }).where(and(inArray(files.answerId, answerIds), eq(files.isDeleted, false)));
    await tx.update(options).set({ isDeleted: true, deletedAt: now, updatedAt: now }).where(and(inArray(options.answerId, answerIds), eq(options.isDeleted, false)));
    await tx.update(cells).set({ isDeleted: true, deletedAt: now, updatedAt: now }).where(and(inArray(cells.answerId, answerIds), eq(cells.isDeleted, false)));
  }
  await tx.update(answers).set({ isCurrent: false, isDeleted: true, deletedAt: now, updatedAt: now }).where(and(eq(answers.submissionId, submission.id), eq(answers.isDeleted, false)));
  await tx.update(questions).set({ isDeleted: true, deletedAt: now, updatedAt: now }).where(and(eq(questions.submissionId, submission.id), eq(questions.isDeleted, false)));
  await tx.update(sections).set({ isDeleted: true, deletedAt: now, updatedAt: now }).where(and(eq(sections.submissionId, submission.id), eq(sections.isDeleted, false)));
  await tx.update(submissions).set({ status: "invalidated", isCurrent: false, invalidatedAt: now, invalidatedByUserId: actorId,
    invalidationReason: `Falscher Markt, übertragen auf ${to.name}: ${reason}`, isDeleted: true, deletedAt: now, updatedAt: now })
    .where(eq(submissions.id, submission.id));

  await reconcileSMDurcharbeitTarget(tx, source.target.id, actorId, "visit_moved_out");
  await reconcileSMDurcharbeitTarget(tx, destination.target.id, actorId, "visit_moved_in");
  const moved = { fromTargetId: source.target.id, fromVisitId: visit.id, fromSubmissionId: submission.id, fromMarket: from.name,
    toTargetId: destination.target.id, toVisitId: newVisitId, toSubmissionId: newSubmissionId, toMarket: to.name, smUserId: visit.smUserId, month: source.period.month };
  // The history shows only the reason, so it names both markets.
  const historyReason = `${from.name} → ${to.name} · Grund: ${reason}`;
  await SMDurcharbeitEvent(tx, { campaignId: source.campaign.id, targetId: source.target.id, visitId: visit.id, actorUserId: actorId,
    action: "visit_moved_to_other_market", reason: historyReason, beforeState: { submissionId: submission.id, market: from.name }, afterState: moved });
  await SMDurcharbeitEvent(tx, { campaignId: source.campaign.id, targetId: destination.target.id, visitId: newVisitId, actorUserId: actorId,
    action: "visit_moved_from_other_market", reason: historyReason, beforeState: { latestSubmissionId: destination.target.latestSubmissionId }, afterState: moved });
  return { ...moved, answerCount: sourceAnswers.length, photoCount, timeMoved: Boolean(time) };
}
