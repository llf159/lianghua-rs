import { invoke } from "@tauri-apps/api/core";
import {
  readJsonStorage,
  readStoredSourcePath,
  writeJsonStorage,
} from "../shared/storage";
import {
  readWatchObserveRowsFromCache,
  writeWatchObserveRowsToCache,
  type WatchObserveRow,
} from "../shared/watchObserve";

export type CloudConfig = {
  endpoint: string;
  folder: string;
  username: string;
  password: string;
  hasPassword: boolean;
};

export type CloudSlot =
  | "strategies"
  | "settings"
  | "watchlists"
  | "triggers"
  | "similarity";

export type CloudSyncScope =
  | "management"
  | "strategies"
  | "settings"
  | "results"
  | "watchlists"
  | "all";

export type SlotRecord = {
  rev: number;
  hash: string;
  updatedAt: string;
  size: number;
  compressedSize: number;
  dates: string[];
};

export type CloudSlotInfo = {
  slot: CloudSlot;
  cloud: SlotRecord | null;
  baseHash: string | null;
  remoteChanged: boolean;
};

export type TransferMode = "upload" | "download" | "merge";

export type FileDiffItem = {
  path: string;
  active: boolean;
  status:
    | "same"
    | "local_only"
    | "cloud_only"
    | "local_modified"
    | "cloud_modified"
    | "both_modified"
    | "different";
  localText: string | null;
  cloudText: string | null;
  baseText: string | null;
};

export type SlotPreview = {
  slot: CloudSlot;
  localHash: string | null;
  cloudHash: string | null;
  cloudRev: number;
  cloudUpdatedAt: string | null;
  baseAvailable: boolean;
  files: FileDiffItem[];
  localDates: string[];
  cloudDates: string[];
  overlapDates: string[];
  replaceAll: boolean;
};

export type SlotResolution =
  | { action: "uploadLocal" }
  | { action: "downloadCloud"; confirmReplaceAll?: boolean }
  | { action: "mergeFiles"; choices: Record<string, "local" | "cloud"> }
  | { action: "mergeWatchlists" };

export type CloudSyncResult = {
  uploaded: number;
  downloaded: number;
  skipped: number;
  conflicts: string[];
  uploadedBytes: number;
  downloadedBytes: number;
  transferredBytes: number;
  settings: Record<string, string>;
  warnings: string[];
  uploadedSlots: string[];
  downloadedSlots: string[];
  slots: CloudSlotInfo[];
  watchRows?: Array<
    Pick<
      WatchObserveRow,
      "tsCode" | "name" | "watchDate" | "tag" | "concept" | "markedDate"
    >
  > | null;
};

export type UploadEstimate = {
  initialUploadBytes: number;
  configurationBytes: number;
  triggersBytes: number;
  similarityBytes: number;
  monthly22DaysBytes: number;
  missingSimilarity: boolean;
  items: Array<{ slot: string; compressedBytes: number }>;
};

export function cloudSlotLabel(slot: string) {
  return (
    (
      {
        strategies: "资产（三个策略与备份）",
        settings: "偏好设置与详情图指标",
        watchlists: "自选观察与监控名单",
        triggers: "策略触发结果（同策略最多 5 日）",
        similarity: "走势相似排名（最新 1 日）",
      } as Record<string, string>
    )[slot] ?? slot
  );
}

export function cloudMemberLabel(path: string) {
  return (
    (
      {
        "source/score_rule.toml": "机会策略 (score_rule.toml)",
        "source/chip_change_rule.toml": "筹码策略 (chip_change_rule.toml)",
        "source/ind.toml": "市场指标定义 (ind.toml)",
        "source/market_panel.toml": "市场状态面板 (market_panel.toml)",
        "source/chart_indicators.toml": "详情图指标 (chart_indicators.toml)",
        "settings/general.json": "通用偏好 (general.json)",
        "settings/chart.json": "图表布局 (chart.json)",
        "settings/monitor.json": "实时监控参数 (monitor.json)",
        "settings/templates.json": "选股模板 (templates.json)",
      } as Record<string, string>
    )[path] ?? path.replace(/^source\//, "").replace(/^settings\//, "设置 / ")
  );
}

export function getCloudConfig() {
  return invoke<CloudConfig>("get_cloud_sync_config");
}

export function saveCloudConfig(config: CloudConfig) {
  return invoke<void>("save_cloud_sync_config", { config });
}

export function testCloudConnection() {
  return invoke<void>("test_cloud_sync_connection");
}

export function listCloudSlots() {
  return invoke<CloudSlotInfo[]>("list_cloud_sync_slots");
}

async function collectSettings() {
  const keys = await invoke<string[]>("get_cloud_sync_setting_keys");
  const settings: Record<string, string> = {};
  const before = new Map<string, string | null>();
  for (const key of keys) {
    const value = localStorage.getItem(key);
    before.set(key, value);
    if (value !== null) settings[key] = value;
  }
  return { settings, before };
}

function applyReturnedState(
  result: CloudSyncResult,
  before: Map<string, string | null>,
  beforeWatchRows: string | null,
) {
  for (const [key, value] of Object.entries(result.settings)) {
    if (!before.has(key)) continue;
    if (localStorage.getItem(key) !== before.get(key)) {
      result.conflicts.push("settings");
      result.warnings.push(`设置在同步期间被修改，已保留本地内容：${key}`);
      continue;
    }
    try {
      const oldValue = localStorage.getItem(key);
      localStorage.setItem(key, value);
      window.dispatchEvent(
        new StorageEvent("storage", {
          key,
          oldValue,
          newValue: value,
          storageArea: localStorage,
        }),
      );
    } catch {
      result.warnings.push(`设置写入失败，请释放存储空间后重试：${key}`);
    }
  }
  if (result.watchRows) {
    if (localStorage.getItem("lh_watch_observe_list") !== beforeWatchRows) {
      result.conflicts.push("watchlists");
      result.warnings.push("同步期间自选已修改，已保留页面中的自选；可再次合并");
    } else {
      try {
        writeWatchObserveRowsToCache(
          result.watchRows.map((row) => ({
            ...row,
            latestClose: null,
            latestChangePct: null,
            volumeRatio: null,
            return3dPct: null,
            postWatchReturnPct: null,
          })),
        );
      } catch (cacheError) {
        result.warnings.push(`同步完成，但页面自选写入失败：${String(cacheError)}`);
      }
    }
  }
}

export function readWatchlistSyncFingerprint() {
  return JSON.stringify([
    readWatchObserveRowsFromCache()
      .map(({ tsCode, name, watchDate, tag, concept, markedDate }) => ({
        tsCode,
        name,
        watchDate,
        tag,
        concept,
        markedDate,
      }))
      .sort((left, right) => left.tsCode.localeCompare(right.tsCode)),
    localStorage.getItem("lh_intraday_monitor_watchlist_v1"),
    localStorage.getItem("am_board_filter"),
  ]);
}

let watchlistStartupTask: Promise<CloudSyncResult | null> | null = null;
export let watchlistStartupPhase: "checking" | "syncing" | null = null;

function updateWatchlistStartupPhase(phase: typeof watchlistStartupPhase) {
  watchlistStartupPhase = phase;
  window.dispatchEvent(new Event("watchlist-startup-phase-changed"));
}

export function checkWatchlistCloudAtStartup() {
  if (watchlistStartupTask) return watchlistStartupTask;
  watchlistStartupTask = (async () => {
    const config = await getCloudConfig();
    if (!config.endpoint.trim() || !navigator.onLine) return null;
    updateWatchlistStartupPhase("checking");
    const slots = await listCloudSlots();
    const watchSlot = slots.find((s) => s.slot === "watchlists");
    const remoteChanged = Boolean(watchSlot?.remoteChanged);
    const fingerprint = readWatchlistSyncFingerprint();
    const key = `lh_watchlist_auto_sync_v1:${readStoredSourcePath().trim()}`;
    const previous = readJsonStorage<{
      fingerprint: string;
      conflict: boolean;
    }>(localStorage, key);
    if (!remoteChanged && previous?.fingerprint === fingerprint) return null;
    updateWatchlistStartupPhase("syncing");
    const result = await syncCloud(false, "watchlists");
    writeJsonStorage(localStorage, key, {
      fingerprint:
        result.watchRows && result.conflicts.length === 0
          ? readWatchlistSyncFingerprint()
          : fingerprint,
      conflict: result.conflicts.length > 0,
    });
    return result;
  })()
    .catch((error) => {
      console.error("启动时检查自选云端失败", error);
      return null;
    })
    .finally(() => updateWatchlistStartupPhase(null));
  return watchlistStartupTask;
}

export async function syncCloud(
  downloadOnly = false,
  scope: CloudSyncScope = "management",
) {
  const { settings, before } = await collectSettings();
  const includeWatch = scope === "watchlists" || scope === "all";
  const beforeWatchRows = includeWatch
    ? localStorage.getItem("lh_watch_observe_list")
    : null;
  const result = await invoke<CloudSyncResult>("run_cloud_sync", {
    settings,
    downloadOnly,
    scope,
    ...(includeWatch ? { watchRows: readWatchObserveRowsFromCache() } : {}),
  });
  applyReturnedState(result, before, beforeWatchRows);
  return result;
}

export async function transferCloudSlot(slot: CloudSlot, mode: TransferMode) {
  const { settings, before } = await collectSettings();
  const isWatch = slot === "watchlists";
  const beforeWatchRows = isWatch
    ? localStorage.getItem("lh_watch_observe_list")
    : null;
  const result = await invoke<CloudSyncResult>("transfer_cloud_sync_slot", {
    slot,
    mode,
    settings,
    ...(isWatch ? { watchRows: readWatchObserveRowsFromCache() } : {}),
  });
  applyReturnedState(result, before, beforeWatchRows);
  return result;
}

export async function previewCloudSlot(slot: CloudSlot) {
  const { settings } = await collectSettings();
  return invoke<SlotPreview>("preview_cloud_sync_slot", { slot, settings });
}

export async function resolveCloudSlot(
  slot: CloudSlot,
  resolution: SlotResolution,
) {
  const { settings, before } = await collectSettings();
  const isWatch = slot === "watchlists";
  const beforeWatchRows = isWatch
    ? localStorage.getItem("lh_watch_observe_list")
    : null;
  const result = await invoke<CloudSyncResult>("resolve_cloud_sync_slot", {
    slot,
    resolution,
    settings,
    ...(isWatch ? { watchRows: readWatchObserveRowsFromCache() } : {}),
  });
  applyReturnedState(result, before, beforeWatchRows);
  return result;
}

export async function estimateCloudUpload() {
  const { settings } = await collectSettings();
  return invoke<UploadEstimate>("estimate_cloud_sync_upload", { settings });
}
