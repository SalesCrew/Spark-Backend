import { Router, type ErrorRequestHandler } from "express";
import { z } from "zod";
import type { AuthedRequest } from "../middleware/auth.js";
import {
  MarketLinkError,
  commitMarketLink,
  endMarketLink,
  listMarketLinks,
  marketLinkConstraintError,
  marketLinksReady,
  previewMarketLink,
  readMarketHistory,
  type MarketLinkStore,
} from "../lib/market-management-links.js";

const pair = z
  .tuple([z.string().uuid(), z.string().uuid()])
  .refine(([left, right]) => left !== right);
const previewSchema = z.object({ marketIds: pair }).strict();
const commitSchema = z
  .object({
    marketIds: pair,
    fingerprint: z.string().regex(/^[a-f0-9]{64}$/),
    operationId: z.string().uuid(),
    displayNameSource: z.enum(["universum", "kuehler"]),
    confirmSameLocation: z.literal(true),
  })
  .strict();
const endSchema = z
  .object({
    revision: z.number().int().positive(),
    reason: z.string().trim().max(500).optional(),
  })
  .strict();
const historySchema = z
  .object({
    marketId: z.string().uuid(),
    linkId: z.string().uuid().optional(),
    limit: z.coerce.number().int().min(1).max(50).default(20),
    beforeAt: z.string().datetime({ offset: true }).optional(),
    beforeId: z.string().uuid().optional(),
  })
  .strict()
  .refine((v) => Boolean(v.beforeAt) === Boolean(v.beforeId));
const manages = (req: AuthedRequest) =>
  req.authUser?.role === "admin" || req.authUser?.role === "sm_admin";

// Mounted under the existing authenticated /admin/markets page-permission gate.
// No independent auth bypass and no configured connector in this router.
export function createMarketManagementLinksRouter(db: MarketLinkStore) {
  const router = Router();
  router.use((_req, res, next) => {
    res.set("Cache-Control", "private, no-store");
    next();
  });
  router.get("/", async (req: AuthedRequest, res, next) => {
    try {
      const enabled = await marketLinksReady(db);
      res.json({
        enabled,
        canManage: enabled && manages(req),
        links: enabled ? await listMarketLinks(db) : [],
      });
    } catch (error) {
      next(error);
    }
  });
  router.get("/history", async (req, res, next) => {
    const parsed = historySchema.safeParse(req.query);
    if (!parsed.success) {
      res.status(400).json({ error: "Ungültige Verlaufsabfrage." });
      return;
    }
    try {
      res.json(await readMarketHistory(db, parsed.data));
    } catch (error) {
      next(error);
    }
  });
  router.use((req: AuthedRequest, res, next) => {
    if (!manages(req)) {
      res.status(403).json({
        error: "Nur Administratoren dürfen Märkte abgleichen.",
        code: "market_link_admin_required",
      });
      return;
    }
    next();
  });
  router.post("/preview", async (req, res, next) => {
    const parsed = previewSchema.safeParse(req.body);
    if (!parsed.success) {
      res
        .status(400)
        .json({ error: "Bitte zwei gültige Markteinträge auswählen." });
      return;
    }
    try {
      res.json(await previewMarketLink(db, parsed.data.marketIds));
    } catch (error) {
      next(error);
    }
  });
  router.post("/commit", async (req: AuthedRequest, res, next) => {
    const parsed = commitSchema.safeParse(req.body);
    if (!parsed.success) {
      res.status(400).json({
        error:
          "Bitte den aktuellen Vergleich und den gemeinsamen Standort bestätigen.",
      });
      return;
    }
    if (!req.authUser?.appUserId) {
      res.sendStatus(401);
      return;
    }
    try {
      res.json(
        await commitMarketLink(db, {
          ...parsed.data,
          actorId: req.authUser.appUserId,
        }),
      );
    } catch (error) {
      next(error);
    }
  });
  router.post("/:id/end", async (req: AuthedRequest, res, next) => {
    const parsed = endSchema.safeParse(req.body),
      id = z.string().uuid().safeParse(req.params.id);
    if (!parsed.success || !id.success) {
      res.status(400).json({ error: "Ungültige Verknüpfung oder Version." });
      return;
    }
    if (!req.authUser?.appUserId) {
      res.sendStatus(401);
      return;
    }
    try {
      res.json({
        link: await endMarketLink(db, {
          id: id.data,
          ...parsed.data,
          actorId: req.authUser.appUserId,
        }),
      });
    } catch (error) {
      next(error);
    }
  });
  router.use(marketManagementLinksErrorHandler);
  return router;
}
export const marketManagementLinksErrorHandler: ErrorRequestHandler = (
  error,
  _req,
  res,
  next,
) => {
  const known =
    error instanceof MarketLinkError ? error : marketLinkConstraintError(error);
  if (known) {
    res.status(known.status).json({ error: known.message, code: known.code });
    return;
  }
  next(error);
};
