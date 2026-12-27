// MHD-Liste: a matrix question with one row per product and one column per shelf position
// ("vorne"/"hinten"). A cell holds a best-before date or says that the product is not on site.

export const MHD_LIST_SUBTYPE = "mhd";
export const MHD_NOT_AVAILABLE = "nicht vorhanden";

export type MhdListCell = {
  rowKey: string;
  columnKey: string;
  cellValueText: string | null;
  cellValueDate: string | null;
  cellSelected: null;
  orderIndex: number;
};

const strings = (value: unknown): string[] =>
  Array.isArray(value) ? value.filter((entry): entry is string => typeof entry === "string") : [];

export function isMhdListConfig(config: Record<string, unknown> | null | undefined): boolean {
  return config?.matrixSubtype === MHD_LIST_SUBTYPE;
}

/** The cells of the list in the order of the form. Product names may contain ":", so keys are never split. */
function mhdListCellKeys(config: Record<string, unknown>) {
  return strings(config.rows).flatMap((rowKey) =>
    strings(config.columns).map((columnKey) => ({ rowKey, columnKey, key: `${rowKey}: ${columnKey}` })));
}

export function parseMhdListCells(
  config: Record<string, unknown>,
  answer: Record<string, unknown>,
  parseDate: (value: string) => string | null,
): { cells: MhdListCell[] } | { error: string } {
  const cellKeys = mhdListCellKeys(config);
  const known = new Set(cellKeys.map((entry) => entry.key));
  const unknown = Object.keys(answer).find((key) => !known.has(key));
  if (unknown !== undefined) return { error: `„${unknown}“ gehört nicht zu dieser MHD-Liste.` };

  const cells: MhdListCell[] = [];
  for (const [orderIndex, { rowKey, columnKey, key }] of cellKeys.entries()) {
    const value = answer[key];
    if (value === undefined || value === null || value === "") continue;
    const isNotAvailable = value === MHD_NOT_AVAILABLE;
    const date = typeof value === "string" && !isNotAvailable ? parseDate(value) : null;
    if (!isNotAvailable && !date) return { error: `Für „${rowKey}“ (${columnKey}) ist kein gültiges Datum eingetragen.` };
    cells.push({
      rowKey,
      columnKey,
      cellValueText: isNotAvailable ? MHD_NOT_AVAILABLE : null,
      cellValueDate: date,
      cellSelected: null,
      orderIndex,
    });
  }
  return { cells };
}

/** Validated answers only contain filled cells, so every cell of the form must be present. */
export function isMhdListComplete(config: Record<string, unknown>, storedAnswer: unknown): boolean {
  if (!storedAnswer || typeof storedAnswer !== "object" || Array.isArray(storedAnswer)) return false;
  const values = storedAnswer as Record<string, unknown>;
  return mhdListCellKeys(config).every(({ key }) => typeof values[key] === "string" && values[key] !== "");
}

export function findMhdListConfigError(rows: string[], columns: string[]): string | null {
  for (const [label, entries] of [["Produkt", rows], ["Spalte", columns]] as const) {
    const seen = new Set<string>();
    for (const entry of entries) {
      const name = entry.trim();
      if (!name) return `Die MHD-Liste enthält einen leeren Eintrag (${label}).`;
      if (seen.has(name)) return `Die MHD-Liste enthält „${name}“ doppelt.`;
      seen.add(name);
    }
  }
  return null;
}
