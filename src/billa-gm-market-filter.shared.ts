export type BillaGmFilterCandidate = {
  id: string;
  firstName: string;
  lastName: string;
};

export type BillaGmFilterMarket = {
  name: string | null;
  dbName: string | null;
  employee: string | null;
  currentGmName: string | null;
  marketType: "universum" | "kuehler" | "both";
  isActive: boolean;
  isDeleted: boolean;
  kuehlerStammnr: string | null;
  cokeMasterNumber: string | null;
  flexNumber: string | null;
};

export type BillaGmFilterEnrollment = {
  gmUserId: string;
  matchValue: string;
};

function normalizePersonName(input: unknown): string | null {
  const normalized = String(input ?? "")
    .trim()
    .replace(/\s+/g, " ")
    .toLocaleLowerCase("de-AT");
  return normalized.length > 0 ? normalized : null;
}

export function normalizeBillaGmFilterValue(input: unknown): string | null {
  const normalized = String(input ?? "")
    .trim()
    .replace(/\s+/g, "")
    .toUpperCase();
  return normalized.length > 0 ? normalized : null;
}

function isBillaMarket(input: Pick<BillaGmFilterMarket, "name" | "dbName">): boolean {
  return `${input.name ?? ""} ${input.dbName ?? ""}`.toUpperCase().includes("BILLA");
}

export type BillaGmVisibilityMarket = Pick<
  BillaGmFilterMarket,
  "name" | "dbName" | "kuehlerStammnr" | "cokeMasterNumber" | "flexNumber"
>;

function marketMatchesBillaGmFilter(market: BillaGmVisibilityMarket, matchValues: readonly string[]): boolean {
  const allowed = new Set(matchValues);
  return [market.kuehlerStammnr, market.cokeMasterNumber, market.flexNumber].some((value) => {
    const normalized = normalizeBillaGmFilterValue(value);
    return normalized ? allowed.has(normalized) : false;
  });
}

/**
 * Which markets a Billa GM may work in. Market search, market details and visit start all use this rule,
 * so a market that is offered can also be started. A personal market list, when present, decides on its
 * own (it may contain non-Billa markets); without one, only Billa markets qualify.
 * `billaGmMarketSqlCondition` in routes/markets.ts is the SQL form of the same rule.
 */
export function isMarketVisibleForBillaGm(market: BillaGmVisibilityMarket, matchValues: readonly string[]): boolean {
  return matchValues.length > 0 ? marketMatchesBillaGmFilter(market, matchValues) : isBillaMarket(market);
}

function candidateNameKeys(candidate: BillaGmFilterCandidate): Set<string> {
  return new Set(
    [
      normalizePersonName(`${candidate.firstName} ${candidate.lastName}`),
      normalizePersonName(`${candidate.lastName} ${candidate.firstName}`),
    ].filter((value): value is string => Boolean(value)),
  );
}

export function resolveBillaGmFilterEnrollment(
  market: BillaGmFilterMarket,
  candidatesWithExistingFilter: BillaGmFilterCandidate[],
): BillaGmFilterEnrollment | null {
  if (market.isDeleted || !market.isActive) return null;
  if (market.marketType !== "universum" && market.marketType !== "both") return null;
  if (!isBillaMarket(market)) return null;

  const assignedNames = new Set(
    [normalizePersonName(market.currentGmName), normalizePersonName(market.employee)].filter(
      (value): value is string => Boolean(value),
    ),
  );
  if (assignedNames.size === 0) return null;

  const matchingCandidates = new Map<string, BillaGmFilterCandidate>();
  for (const candidate of candidatesWithExistingFilter) {
    if (Array.from(candidateNameKeys(candidate)).some((name) => assignedNames.has(name))) {
      matchingCandidates.set(candidate.id, candidate);
    }
  }
  if (matchingCandidates.size !== 1) return null;

  const matchValue = normalizeBillaGmFilterValue(
    market.kuehlerStammnr ?? market.cokeMasterNumber ?? market.flexNumber,
  );
  if (!matchValue) return null;

  return {
    gmUserId: Array.from(matchingCandidates.keys())[0]!,
    matchValue,
  };
}
