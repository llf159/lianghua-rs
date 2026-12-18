import { normalizeTsCode } from "./stockCode";
import { readJsonStorage, writeJsonStorage } from "./storage";

export const CHIP_RESEARCH_ROSTER_STORAGE_KEY = "lh_chip_research_roster_v1";

export type ChipResearchRosterItem = {
  tsCode: string;
  name: string;
  board: string;
  concept: string;
  triggerTradeDate: string;
  pickNote: string;
};

export type ChipResearchRoster = {
  items: ChipResearchRosterItem[];
  importedAt: string;
  expression: string;
  scopeWay: string;
  board: string;
  referenceTradeDate: string;
  resolvedStartDate: string;
  resolvedEndDate: string;
};

function normalizeTradeDate(value: unknown): string {
  if (typeof value !== "string") return "";
  return value.trim().replaceAll("-", "");
}

function normalizeRosterItem(input: unknown): ChipResearchRosterItem | null {
  if (!input || typeof input !== "object") return null;
  const raw = input as Record<string, unknown>;
  const tsCode = normalizeTsCode(
    typeof raw.tsCode === "string" ? raw.tsCode : "",
  );
  if (!tsCode) return null;
  return {
    tsCode,
    name:
      typeof raw.name === "string" && raw.name.trim()
        ? raw.name.trim()
        : tsCode,
    board: typeof raw.board === "string" ? raw.board.trim() : "",
    concept: typeof raw.concept === "string" ? raw.concept.trim() : "",
    triggerTradeDate: normalizeTradeDate(raw.triggerTradeDate),
    pickNote: typeof raw.pickNote === "string" ? raw.pickNote.trim() : "",
  };
}

export function normalizeChipResearchRoster(
  input: unknown,
): ChipResearchRoster | null {
  if (!input || typeof input !== "object") return null;
  const raw = input as Record<string, unknown>;
  if (!Array.isArray(raw.items)) return null;

  const seen = new Set<string>();
  const items: ChipResearchRosterItem[] = [];
  for (const entry of raw.items) {
    const item = normalizeRosterItem(entry);
    if (!item) continue;
    const dedupKey = `${item.tsCode}|${item.triggerTradeDate}`;
    if (seen.has(dedupKey)) continue;
    seen.add(dedupKey);
    items.push(item);
  }

  return {
    items,
    importedAt:
      typeof raw.importedAt === "string" ? raw.importedAt : new Date().toISOString(),
    expression: typeof raw.expression === "string" ? raw.expression : "",
    scopeWay: typeof raw.scopeWay === "string" ? raw.scopeWay : "",
    board: typeof raw.board === "string" ? raw.board : "",
    referenceTradeDate: normalizeTradeDate(raw.referenceTradeDate),
    resolvedStartDate: normalizeTradeDate(raw.resolvedStartDate),
    resolvedEndDate: normalizeTradeDate(raw.resolvedEndDate),
  };
}

export function readStoredChipResearchRoster(): ChipResearchRoster | null {
  const parsed = readJsonStorage<unknown>(
    window.localStorage,
    CHIP_RESEARCH_ROSTER_STORAGE_KEY,
  );
  return normalizeChipResearchRoster(parsed);
}

export function writeStoredChipResearchRoster(
  roster: ChipResearchRoster,
): ChipResearchRoster {
  const normalized = normalizeChipResearchRoster(roster) ?? {
    items: [],
    importedAt: new Date().toISOString(),
    expression: "",
    scopeWay: "",
    board: "",
    referenceTradeDate: "",
    resolvedStartDate: "",
    resolvedEndDate: "",
  };
  writeJsonStorage(
    window.localStorage,
    CHIP_RESEARCH_ROSTER_STORAGE_KEY,
    normalized,
  );
  return normalized;
}

export function clearStoredChipResearchRoster() {
  try {
    window.localStorage.removeItem(CHIP_RESEARCH_ROSTER_STORAGE_KEY);
  } catch {
    // localStorage unavailable
  }
}
