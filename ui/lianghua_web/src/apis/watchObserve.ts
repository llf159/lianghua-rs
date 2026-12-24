import { invoke } from "@tauri-apps/api/core";
import { readStoredSourcePath } from "../shared/storage";
import { normalizeTsCode } from "../shared/stockCode";
import { normalizeDateValue } from "../shared/tradeDate";
import {
  readWatchObserveRowsFromCache,
  upsertWatchObserveRow as upsertCachedWatchObserveRow,
  writeWatchObserveRowsToCache,
  type WatchObserveRow,
} from "../shared/watchObserve";

export type { WatchObserveRow };

export type WatchObserveSnapshotData = {
  mode: "realtime";
  rows: WatchObserveRow[];
  refreshedAt: string | null;
  requestedCount: number;
  effectiveCount: number;
  fetchedCount: number;
  truncated: boolean;
};

export type WatchObserveIndexRow = {
  tsCode: string;
  dbTsCode: string | null;
  name: string;
  tradeDate: string | null;
  price: number | null;
  changePct: number | null;
  amount: number | null;
};

export type WatchObserveInput = {
  tsCode: string;
  name?: string;
  tag?: string;
  concept?: string;
  markedDate?: string | null;
};

let watchObservePreloadPromise: Promise<WatchObserveRow[]> | null = null;
let watchObservePreloadKey = "";

function resolveSourcePath(sourcePath?: string | null) {
  const trimmed = sourcePath?.trim() ?? "";
  if (trimmed !== "") {
    return trimmed;
  }

  const stored = readStoredSourcePath().trim();
  return stored !== "" ? stored : null;
}

function buildStoredRowPayload(
  input: WatchObserveInput & { watchDate?: string },
) {
  return {
    tsCode: input.tsCode,
    name: input.name?.trim() || undefined,
    watchDate: input.watchDate?.trim() || undefined,
    tag: input.tag?.trim() || undefined,
    concept: input.concept?.trim() || undefined,
    markedDate: input.markedDate?.trim() || undefined,
  };
}

function buildStoredRowPayloadFromRow(row: WatchObserveRow) {
  return buildStoredRowPayload({
    tsCode: row.tsCode,
    name: row.name,
    watchDate: row.watchDate,
    tag: row.tag,
    concept: row.concept,
    markedDate: row.markedDate,
  });
}

async function listHydratedWatchObserveRows(sourcePath?: string | null) {
  const rows = readWatchObserveRowsFromCache();
  return invoke<WatchObserveRow[]>("list_watch_observe_rows", {
    sourcePath: resolveSourcePath(sourcePath),
    rows: rows.map(buildStoredRowPayloadFromRow),
  });
}

async function refreshHydratedWatchObserveRows(sourcePath?: string | null) {
  const rows = readWatchObserveRowsFromCache();
  return invoke<WatchObserveSnapshotData>("refresh_watch_observe_rows", {
    sourcePath: resolveSourcePath(sourcePath),
    rows: rows.map(buildStoredRowPayloadFromRow),
  });
}

function updateCachedWatchObserveTag(tsCode: string, tag: string) {
  const normalizedTsCode = normalizeTsCode(tsCode);
  if (!normalizedTsCode) {
    throw new Error("自选代码无效");
  }

  const rows = readWatchObserveRowsFromCache();
  const existing = rows.find((row) => row.tsCode === normalizedTsCode);
  if (!existing) {
    throw new Error(`未找到自选记录: ${normalizedTsCode}`);
  }

  const nextRows = rows.map((row) =>
    row.tsCode === normalizedTsCode ? { ...row, tag: tag.trim() } : row,
  );
  writeWatchObserveRowsToCache(nextRows);
  return nextRows;
}

function updateCachedWatchObserveMarkedDate(
  tsCode: string,
  markedDate: string,
) {
  const normalizedTsCode = normalizeTsCode(tsCode);
  if (!normalizedTsCode) {
    throw new Error("自选代码无效");
  }
  const normalizedMarkedDate = normalizeDateValue(markedDate);
  if (!/^\d{8}$/.test(normalizedMarkedDate)) {
    throw new Error("标记日期无效");
  }

  const rows = readWatchObserveRowsFromCache();
  const existing = rows.find((row) => row.tsCode === normalizedTsCode);
  if (!existing) {
    throw new Error(`未找到自选记录: ${normalizedTsCode}`);
  }

  const nextRows = rows.map((row) =>
    row.tsCode === normalizedTsCode
      ? { ...row, markedDate: normalizedMarkedDate }
      : row,
  );
  writeWatchObserveRowsToCache(nextRows);
  return nextRows;
}

function removeCachedWatchObserveRows(tsCodes: string[]) {
  const normalizedCodes = tsCodes
    .map((value) => normalizeTsCode(value))
    .filter((value): value is string => Boolean(value));

  if (normalizedCodes.length === 0) {
    return readWatchObserveRowsFromCache();
  }

  const normalizedCodeSet = new Set(normalizedCodes);
  const nextRows = readWatchObserveRowsFromCache().filter(
    (row) => !normalizedCodeSet.has(row.tsCode),
  );
  writeWatchObserveRowsToCache(nextRows);
  return nextRows;
}

export function findWatchObserveRow(rows: WatchObserveRow[], tsCode: string) {
  const normalizedTsCode = normalizeTsCode(tsCode);
  if (!normalizedTsCode) {
    return null;
  }

  return rows.find((row) => row.tsCode === normalizedTsCode) ?? null;
}

export async function listWatchObserveReferenceDates(
  sourcePath?: string | null,
) {
  const resolvedSourcePath = resolveSourcePath(sourcePath);
  if (!resolvedSourcePath) {
    return [];
  }
  return invoke<string[]>("list_watch_observe_reference_dates", {
    sourcePath: resolvedSourcePath,
  });
}

export async function listWatchObserveRows(sourcePath?: string | null) {
  return preloadWatchObserveRows(sourcePath);
}

export async function refreshWatchObserveRows(sourcePath?: string | null) {
  return refreshHydratedWatchObserveRows(sourcePath);
}

export async function listWatchObserveIndices(options?: {
  sourcePath?: string | null;
  realtime?: boolean;
  realtimeProvider?: "sina" | "tencent" | "mixed";
}) {
  return invoke<WatchObserveIndexRow[]>("list_watch_observe_indices", {
    sourcePath: resolveSourcePath(options?.sourcePath),
    realtime: options?.realtime ?? false,
    realtimeProvider: options?.realtimeProvider,
  });
}

export async function upsertWatchObserveRow(
  input: WatchObserveInput,
  sourcePath?: string | null,
) {
  const resolvedSourcePath = resolveSourcePath(sourcePath);
  if (!resolvedSourcePath) {
    throw new Error("请先配置数据源目录");
  }
  const watchDate = await invoke<string>("resolve_watch_observe_watch_date", {
    sourcePath: resolvedSourcePath,
  });
  upsertCachedWatchObserveRow({
    tsCode: input.tsCode,
    name: input.name,
    watchDate,
    tag: input.tag,
    concept: input.concept,
    markedDate: input.markedDate,
  });
  return readWatchObserveRowsFromCache();
}

export async function updateWatchObserveTag(tsCode: string, tag: string) {
  return updateCachedWatchObserveTag(tsCode, tag);
}

export async function updateWatchObserveMarkedDate(
  tsCode: string,
  markedDate: string,
) {
  return updateCachedWatchObserveMarkedDate(tsCode, markedDate);
}

export async function removeWatchObserveRows(tsCodes: string[]) {
  return removeCachedWatchObserveRows(tsCodes);
}

export function preloadWatchObserveRows(sourcePath?: string | null) {
  const preloadKey = resolveSourcePath(sourcePath) ?? "";
  if (watchObservePreloadPromise && watchObservePreloadKey === preloadKey) {
    return watchObservePreloadPromise;
  }

  const preloadPromise = listHydratedWatchObserveRows(sourcePath);

  watchObservePreloadPromise = preloadPromise;
  watchObservePreloadKey = preloadKey;

  void preloadPromise.finally(() => {
    if (watchObservePreloadPromise === preloadPromise) {
      watchObservePreloadPromise = null;
      watchObservePreloadKey = "";
    }
  });

  return preloadPromise;
}
