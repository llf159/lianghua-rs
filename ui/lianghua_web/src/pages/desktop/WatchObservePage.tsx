import {
  Fragment,
  useCallback,
  useEffect,
  useMemo,
  useRef,
  useState,
  useSyncExternalStore,
} from "react";
import { ensureManagedSourcePath } from "../../apis/managedSource";
import {
  listWatchObserveIndices,
  listWatchObserveReferenceDates,
  listWatchObserveRows,
  refreshWatchObserveRows,
  removeWatchObserveRows,
  updateWatchObserveMarkedDate,
  updateWatchObserveTag,
  type WatchObserveIndexRow,
  type WatchObserveRow,
} from "../../apis/watchObserve";
import IndexKlineModal from "./components/IndexKlineModal";
import { readStoredRealtimeQuoteProvider } from "../../shared/realtimeSettings";
import {
  formatConceptText,
  useConceptExclusions,
} from "../../shared/conceptExclusions";
import DetailsLink from "../../shared/DetailsLink";
import { splitTsCode } from "../../shared/stockCode";
import {
  readJsonStorage,
  readStoredSourcePath,
  writeJsonStorage,
} from "../../shared/storage";
import { useRouteScrollRegion } from "../../shared/routeScroll";
import {
  TableSortButton,
  getAriaSort,
  type SortDefinition,
  useTableSort,
} from "../../shared/tableSort";
import { useIsMobile } from "../../shared/useViewport";
import {
  MobileSortBar,
  StockCard,
  type MobileSortOption,
  type StockCardMetric,
} from "../../shared/ResponsiveDataView";
import {
  DEFAULT_DATE_OPTION,
  normalizeDateValue,
  normalizeTradeDates,
  pickDateValue,
} from "../../shared/tradeDate";
import "./css/WatchObservePage.css";
import {
  checkWatchlistCloudAtStartup,
  getCloudConfig,
  listCloudSlots,
  readWatchlistSyncFingerprint,
  syncCloud,
  transferCloudSlot,
  watchlistStartupPhase,
  type TransferMode,
} from "../../apis/cloudSync";
import { listen } from "@tauri-apps/api/event";
import "./css/CloudSync.css";
import "./css/DataImportPage.css";

type ViewMode = "db" | "realtime";
type WatchObserveSortKey =
  | "latestClose"
  | "latestChangePct"
  | "return3dPct"
  | "volumeRatio"
  | "postWatchReturnPct";
const WATCH_OBSERVE_STATE_KEY = "lh_watch_observe_page_state_v1";
let cloudStartupHandled = false;

type PersistedWatchObserveState = {
  rows: WatchObserveRow[];
  indexRows: WatchObserveIndexRow[];
  sourcePath: string;
  dateOptions: string[];
  referenceTradeDate: string;
  viewMode: ViewMode;
  refreshedAt: string | null;
  refreshSummary: string;
};

function formatNumber(value: number | null, digits = 2) {
  if (value === null || !Number.isFinite(value)) {
    return "--";
  }
  return Number.isInteger(value) ? String(value) : value.toFixed(digits);
}

function formatPercent(value: number | null) {
  if (value === null || !Number.isFinite(value)) {
    return "--";
  }
  return `${value.toFixed(2)}%`;
}

function formatRatio(value: number | null) {
  if (value === null || !Number.isFinite(value)) {
    return "--";
  }
  return value.toFixed(2);
}

function getPercentTone(value: number | null): "up" | "down" | "flat" {
  if (value === null || !Number.isFinite(value) || value === 0) {
    return "flat";
  }
  return value > 0 ? "up" : "down";
}

function getPercentClassName(value: number | null) {
  if (value === null || !Number.isFinite(value) || value === 0) {
    return "watch-observe-value-flat";
  }
  return value > 0 ? "watch-observe-value-up" : "watch-observe-value-down";
}

function waitForNextPaint() {
  return new Promise<void>((resolve) => {
    window.requestAnimationFrame(() => resolve());
  });
}

export default function WatchObservePage() {
  const isMobile = useIsMobile();
  const { excludedConcepts } = useConceptExclusions();
  const persistedState = useMemo(() => {
    const parsed = readJsonStorage<Partial<PersistedWatchObserveState>>(
      window.sessionStorage,
      WATCH_OBSERVE_STATE_KEY,
    );
    if (!parsed || typeof parsed !== "object") {
      return null;
    }

    return {
      rows: Array.isArray(parsed.rows)
        ? (
            parsed.rows as Array<
              WatchObserveRow & {
                addedDate?: string;
                tradeDate?: string | null;
              }
            >
          ).map((row) => ({
            ...row,
            watchDate: normalizeDateValue(row.watchDate || row.addedDate || ""),
            markedDate:
              normalizeDateValue(row.markedDate || row.tradeDate || "") || null,
          }))
        : [],
      indexRows: Array.isArray(parsed.indexRows) ? parsed.indexRows : [],
      sourcePath:
        typeof parsed.sourcePath === "string" ? parsed.sourcePath : "",
      dateOptions: Array.isArray(parsed.dateOptions)
        ? parsed.dateOptions.filter(
            (item): item is string => typeof item === "string",
          )
        : [],
      referenceTradeDate:
        typeof parsed.referenceTradeDate === "string"
          ? parsed.referenceTradeDate
          : DEFAULT_DATE_OPTION,
      viewMode: parsed.viewMode === "realtime" ? "realtime" : "db",
      refreshedAt:
        typeof parsed.refreshedAt === "string" ? parsed.refreshedAt : null,
      refreshSummary:
        typeof parsed.refreshSummary === "string" ? parsed.refreshSummary : "",
    } satisfies PersistedWatchObserveState;
  }, []);
  const [cloudBusy, setCloudBusy] = useState(false);
  const cloudStartupPhase = useSyncExternalStore(
    (onChange) => {
      window.addEventListener("watchlist-startup-phase-changed", onChange);
      return () =>
        window.removeEventListener("watchlist-startup-phase-changed", onChange);
    },
    () => watchlistStartupPhase,
  );
  const cloudBusyRef = useRef(false);
  const [cloudConflict, setCloudConflict] = useState(false);
  const [cloudModalOpen, setCloudModalOpen] = useState(false);
  const [cloudInfoLoading, setCloudInfoLoading] = useState(false);
  const [cloudInfoError, setCloudInfoError] = useState(false);
  const [cloudLastModified, setCloudLastModified] = useState<string | null>(
    null,
  );
  const [cloudProgress, setCloudProgress] = useState("");
  const [cloudAction, setCloudAction] = useState<TransferMode | null>(null);
  const [cloudFeedback, setCloudFeedback] = useState<{
    text: string;
    kind: "success" | "warning" | "error";
  } | null>(null);
  const [cloudInfoRefresh, setCloudInfoRefresh] = useState(0);
  useEffect(() => {
    if (!cloudModalOpen) return;
    let cancelled = false;
    void listCloudSlots()
      .then((slots) => {
        if (cancelled) return;
        const watch = slots.find((s) => s.slot === "watchlists");
        setCloudLastModified(watch?.cloud?.updatedAt ?? null);
      })
      .catch((infoError) => {
        if (!cancelled) {
          setCloudInfoError(true);
          setCloudFeedback({
            kind: "error",
            text: `读取云端失败：${String(infoError)}`,
          });
        }
      })
      .finally(() => {
        if (!cancelled) setCloudInfoLoading(false);
      });
    const subscription = listen<string>("cloud-sync-progress", (event) => {
      if (!cancelled) setCloudProgress(event.payload);
    });
    return () => {
      cancelled = true;
      void subscription.then((unlisten) => unlisten());
    };
  }, [cloudModalOpen, cloudInfoRefresh]);
  const [rows, setRows] = useState<WatchObserveRow[]>(
    () => persistedState?.rows ?? [],
  );
  const [indexRows, setIndexRows] = useState<WatchObserveIndexRow[]>(
    () => persistedState?.indexRows ?? [],
  );
  const [activeIndexRow, setActiveIndexRow] =
    useState<WatchObserveIndexRow | null>(null);
  const [sourcePath, setSourcePath] = useState(
    () => persistedState?.sourcePath ?? readStoredSourcePath(),
  );
  const [dateOptions, setDateOptions] = useState<string[]>(
    () => persistedState?.dateOptions ?? [],
  );
  const [referenceTradeDate, setReferenceTradeDate] = useState(
    () => persistedState?.referenceTradeDate ?? DEFAULT_DATE_OPTION,
  );
  const [editingTsCode, setEditingTsCode] = useState<string | null>(null);
  const [tagDraft, setTagDraft] = useState("");
  const [editingMarkedDateTsCode, setEditingMarkedDateTsCode] = useState<
    string | null
  >(null);
  const [markedDateDraft, setMarkedDateDraft] = useState("");
  const [isDeleteMode, setIsDeleteMode] = useState(false);
  const [pendingDeleteTsCodes, setPendingDeleteTsCodes] = useState<string[]>(
    [],
  );
  const [loading, setLoading] = useState(
    () => persistedState?.viewMode !== "realtime",
  );
  const [dateOptionsLoading, setDateOptionsLoading] = useState(false);
  const [refreshingRealtime, setRefreshingRealtime] = useState(false);
  const [error, setError] = useState("");
  const [viewMode, setViewMode] = useState<ViewMode>(
    () => persistedState?.viewMode ?? "db",
  );
  const [refreshedAt, setRefreshedAt] = useState<string | null>(
    () => persistedState?.refreshedAt ?? null,
  );
  const [refreshSummary, setRefreshSummary] = useState(
    () => persistedState?.refreshSummary ?? "",
  );
  const databaseLoadRequestRef = useRef(0);

  const sourcePathTrimmed = sourcePath.trim();
  const sortDefinitions = useMemo(
    () =>
      ({
        latestClose: { value: (row) => row.latestClose },
        latestChangePct: { value: (row) => row.latestChangePct },
        return3dPct: { value: (row) => row.return3dPct },
        volumeRatio: { value: (row) => row.volumeRatio },
        postWatchReturnPct: { value: (row) => row.postWatchReturnPct },
      }) satisfies Partial<
        Record<WatchObserveSortKey, SortDefinition<WatchObserveRow>>
      >,
    [],
  );
  const { sortKey, sortDirection, sortedRows, toggleSort } = useTableSort<
    WatchObserveRow,
    WatchObserveSortKey
  >(rows, sortDefinitions);
  const displayRows = useMemo(
    () =>
      sortedRows
        .map((row, index) => ({ row, index }))
        .sort((left, right) => {
          const dateOrder = (right.row.watchDate || "").localeCompare(
            left.row.watchDate || "",
          );
          return dateOrder || left.index - right.index;
        })
        .map(({ row }) => row),
    [sortedRows],
  );
  const watchDateCounts = useMemo(() => {
    const counts = new Map<string, number>();
    displayRows.forEach((row) => {
      const date = row.watchDate || "未记录";
      counts.set(date, (counts.get(date) ?? 0) + 1);
    });
    return counts;
  }, [displayRows]);
  const markedDateOptions = useMemo(
    () =>
      normalizeTradeDates([
        ...dateOptions,
        ...rows.flatMap((row) =>
          [row.markedDate, row.watchDate].filter((value): value is string =>
            Boolean(value),
          ),
        ),
      ]),
    [dateOptions, rows],
  );
  const detailNavigationItems = displayRows.map((row) => ({
    tsCode: row.tsCode,
    tradeDate: row.watchDate || undefined,
    sourcePath: sourcePathTrimmed || undefined,
    name: row.name || undefined,
  }));
  const tableWrapRef = useRouteScrollRegion<HTMLDivElement>(
    "watch-observe-table",
    [displayRows.length, isDeleteMode, viewMode],
  );

  useEffect(() => {
    writeJsonStorage(window.sessionStorage, WATCH_OBSERVE_STATE_KEY, {
      rows,
      indexRows,
      sourcePath,
      dateOptions,
      referenceTradeDate,
      viewMode,
      refreshedAt,
      refreshSummary,
    } satisfies PersistedWatchObserveState);
  }, [
    dateOptions,
    indexRows,
    referenceTradeDate,
    refreshedAt,
    refreshSummary,
    rows,
    sourcePath,
    viewMode,
  ]);

  useEffect(() => {
    let cancelled = false;
    void ensureManagedSourcePath()
      .then((nextPath) => {
        if (!cancelled) {
          setSourcePath(nextPath);
        }
      })
      .catch(() => {});
    return () => {
      cancelled = true;
    };
  }, []);

  useEffect(() => {
    if (!sourcePathTrimmed) {
      setDateOptions([]);
      setReferenceTradeDate(DEFAULT_DATE_OPTION);
      return;
    }

    let cancelled = false;
    void (async () => {
      setDateOptionsLoading(true);
      try {
        const values = normalizeTradeDates(
          await listWatchObserveReferenceDates(sourcePathTrimmed),
        );
        if (cancelled) {
          return;
        }
        setDateOptions(values);
        setReferenceTradeDate((current) => pickDateValue(current, values));
      } catch {
        if (!cancelled) {
          setDateOptions([]);
          setReferenceTradeDate(DEFAULT_DATE_OPTION);
        }
      } finally {
        if (!cancelled) {
          setDateOptionsLoading(false);
        }
      }
    })();

    return () => {
      cancelled = true;
    };
  }, [sourcePathTrimmed]);

  const applyDatabaseRows = useCallback((nextRows: WatchObserveRow[]) => {
    setRows(nextRows);
    setViewMode("db");
    setRefreshedAt(null);
    setRefreshSummary("");
  }, []);

  const loadDatabaseRows = useCallback(
    async (options?: { showLoading?: boolean }) => {
      const showLoading = options?.showLoading ?? true;
      const requestId = databaseLoadRequestRef.current + 1;

      databaseLoadRequestRef.current = requestId;
      if (showLoading) {
        setLoading(true);
      }
      setError("");
      try {
        const [nextRows, nextIndices] = await Promise.all([
          listWatchObserveRows(sourcePathTrimmed),
          listWatchObserveIndices({
            sourcePath: sourcePathTrimmed,
            realtime: false,
          }).catch(() => null),
        ]);
        if (databaseLoadRequestRef.current !== requestId) {
          return;
        }
        applyDatabaseRows(nextRows);
        if (nextIndices) {
          setIndexRows(nextIndices);
        }
      } catch (loadError) {
        if (databaseLoadRequestRef.current !== requestId) {
          return;
        }
        if (showLoading) {
          setRows([]);
        }
        setError(`读取自选观察失败: ${String(loadError)}`);
      } finally {
        if (databaseLoadRequestRef.current === requestId) {
          setLoading(false);
        }
      }
    },
    [applyDatabaseRows, sourcePathTrimmed],
  );

  useEffect(() => {
    if (viewMode !== "db") {
      return;
    }

    void loadDatabaseRows();
  }, [loadDatabaseRows, viewMode]);

  useEffect(() => {
    let cancelled = false;
    const autoSync = async () => {
      const startupResult = await checkWatchlistCloudAtStartup();
      if (
        cancelled ||
        document.hidden ||
        !navigator.onLine ||
        cloudBusyRef.current ||
        cloudModalOpen ||
        isDeleteMode ||
        editingTsCode ||
        editingMarkedDateTsCode ||
        refreshingRealtime
      )
        return;
      const fingerprint = readWatchlistSyncFingerprint();
      const previous = readJsonStorage<{
        fingerprint: string;
        conflict: boolean;
      }>(localStorage, `lh_watchlist_auto_sync_v1:${sourcePathTrimmed}`);
      if (
        previous?.fingerprint === fingerprint &&
        (cloudStartupHandled || !startupResult)
      ) {
        setCloudConflict(previous.conflict);
        return;
      }
      cloudBusyRef.current = true;
      try {
        const config = await getCloudConfig();
        if (cancelled || !config.endpoint.trim()) return;
        setCloudBusy(true);
        const result =
          !cloudStartupHandled &&
          startupResult &&
          previous?.fingerprint === fingerprint
            ? startupResult
            : await syncCloud(false, "watchlists");
        cloudStartupHandled = true;
        if (cancelled) return;
        writeJsonStorage(
          localStorage,
          `lh_watchlist_auto_sync_v1:${sourcePathTrimmed}`,
          {
            fingerprint:
              result.watchRows && result.conflicts.length === 0
                ? readWatchlistSyncFingerprint()
                : fingerprint,
            conflict: result.conflicts.length > 0,
          },
        );
        setCloudConflict(result.conflicts.length > 0);
        const watchSlot = result.slots.find((s) => s.slot === "watchlists");
        setCloudLastModified(watchSlot?.cloud?.updatedAt ?? null);
        setCloudFeedback(
          result.conflicts.length > 0
            ? {
                kind: "warning",
                text: "两端自选存在冲突，请选择上传、下载或合并。",
              }
            : result.warnings.length > 0
              ? { kind: "warning", text: result.warnings.join("；") }
              : null,
        );
        if (result.watchRows) {
          if (viewMode === "db") await loadDatabaseRows({ showLoading: false });
          else
            setRows((current) =>
              result.watchRows!.map((row) => ({
                latestClose: null,
                latestChangePct: null,
                volumeRatio: null,
                return3dPct: null,
                postWatchReturnPct: null,
                ...current.find((old) => old.tsCode === row.tsCode),
                ...row,
              })),
            );
        }
        scheduleSync();
      } catch (syncError) {
        if (!cancelled)
          setCloudFeedback({
            kind: "error",
            text: `自动同步失败：${String(syncError)}`,
          });
      } finally {
        cloudBusyRef.current = false;
        setCloudBusy(false);
      }
    };
    let timer = window.setTimeout(() => void autoSync(), 1500);
    const scheduleSync = () => {
      window.clearTimeout(timer);
      timer = window.setTimeout(() => void autoSync(), 1500);
    };
    window.addEventListener("watch-observe-changed", scheduleSync);
    window.addEventListener("storage", scheduleSync);
    window.addEventListener("focus", scheduleSync);
    window.addEventListener("online", scheduleSync);
    document.addEventListener("visibilitychange", scheduleSync);
    return () => {
      cancelled = true;
      window.clearTimeout(timer);
      window.removeEventListener("watch-observe-changed", scheduleSync);
      window.removeEventListener("storage", scheduleSync);
      window.removeEventListener("focus", scheduleSync);
      window.removeEventListener("online", scheduleSync);
      document.removeEventListener("visibilitychange", scheduleSync);
    };
  }, [
    loadDatabaseRows,
    viewMode,
    cloudModalOpen,
    isDeleteMode,
    editingTsCode,
    editingMarkedDateTsCode,
    refreshingRealtime,
    sourcePathTrimmed,
  ]);

  useEffect(() => {
    if (viewMode !== "db") {
      return;
    }

    let cancelled = false;
    const syncRows = () => {
      if (!cancelled) {
        void loadDatabaseRows({ showLoading: false });
      }
    };

    window.addEventListener("focus", syncRows);
    return () => {
      cancelled = true;
      window.removeEventListener("focus", syncRows);
    };
  }, [loadDatabaseRows, viewMode]);

  useEffect(() => {
    if (viewMode === "realtime") {
      setLoading(false);
    }
  }, [viewMode]);

  const topStatusText = useMemo(() => {
    if (refreshingRealtime) {
      return [
        `当前共 ${rows.length} 条`,
        "正在刷新实时行情，请稍候…",
        referenceTradeDate ? `参考日 ${referenceTradeDate}` : null,
      ]
        .filter(Boolean)
        .join(" | ");
    }

    if (viewMode === "realtime") {
      return [
        refreshedAt ? `最新刷新 ${refreshedAt}` : null,
        referenceTradeDate ? `参考日 ${referenceTradeDate}` : null,
        refreshSummary || null,
      ]
        .filter(Boolean)
        .join(" | ");
    }
    return [
      `当前共 ${rows.length} 条`,
      referenceTradeDate ? `参考日 ${referenceTradeDate}` : null,
      "当前展示数据库最新价格",
    ]
      .filter(Boolean)
      .join(" | ");
  }, [
    refreshedAt,
    referenceTradeDate,
    refreshSummary,
    refreshingRealtime,
    rows.length,
    viewMode,
  ]);

  async function onRefreshRealtime() {
    databaseLoadRequestRef.current += 1;
    setLoading(false);
    setRefreshingRealtime(true);
    setError("");
    await waitForNextPaint();
    try {
      const realtimeProvider = readStoredRealtimeQuoteProvider();
      const [snapshot, nextIndices] = await Promise.all([
        refreshWatchObserveRows(sourcePathTrimmed),
        listWatchObserveIndices({
          sourcePath: sourcePathTrimmed,
          realtime: true,
          realtimeProvider,
        }).catch(() => null),
      ]);
      setRows(snapshot.rows);
      if (nextIndices) {
        setIndexRows(nextIndices);
      }
      setViewMode("realtime");
      setRefreshedAt(snapshot.refreshedAt);
      setRefreshSummary(
        [
          `实时 ${snapshot.fetchedCount}/${snapshot.effectiveCount}`,
          snapshot.requestedCount > 50 ? "已按 50 只一批分批刷新" : null,
        ]
          .filter(Boolean)
          .join(" | "),
      );
    } catch (refreshError) {
      setError(`刷新实时数据失败: ${String(refreshError)}`);
    } finally {
      setRefreshingRealtime(false);
    }
  }

  async function onRestoreDatabase() {
    await loadDatabaseRows({ showLoading: false });
  }

  function onStartEditTag(row: WatchObserveRow) {
    setEditingMarkedDateTsCode(null);
    setMarkedDateDraft("");
    setEditingTsCode(row.tsCode);
    setTagDraft(row.tag);
  }

  function onCancelEditTag() {
    setEditingTsCode(null);
    setTagDraft("");
  }

  async function onSaveTag(tsCode: string) {
    const requestId = databaseLoadRequestRef.current + 1;
    databaseLoadRequestRef.current = requestId;
    try {
      await updateWatchObserveTag(tsCode, tagDraft.trim());
      const nextRows = await listWatchObserveRows(sourcePathTrimmed);
      if (databaseLoadRequestRef.current !== requestId) {
        return;
      }
      applyDatabaseRows(nextRows);
      setError("");
      setEditingTsCode(null);
      setTagDraft("");
    } catch (saveError) {
      if (databaseLoadRequestRef.current !== requestId) {
        return;
      }
      setError(`保存标签失败: ${String(saveError)}`);
    }
  }

  function onStartEditMarkedDate(row: WatchObserveRow) {
    setEditingTsCode(null);
    setTagDraft("");
    setEditingMarkedDateTsCode(row.tsCode);
    setMarkedDateDraft(
      row.markedDate || row.watchDate || markedDateOptions[0] || "",
    );
  }

  function onCancelEditMarkedDate() {
    setEditingMarkedDateTsCode(null);
    setMarkedDateDraft("");
  }

  async function onSaveMarkedDate(tsCode: string) {
    if (!markedDateDraft) {
      setError("请选择标记日期。");
      return;
    }

    const requestId = databaseLoadRequestRef.current + 1;
    databaseLoadRequestRef.current = requestId;
    try {
      await updateWatchObserveMarkedDate(tsCode, markedDateDraft);
      const nextRows = await listWatchObserveRows(sourcePathTrimmed);
      if (databaseLoadRequestRef.current !== requestId) {
        return;
      }
      applyDatabaseRows(nextRows);
      setError("");
      onCancelEditMarkedDate();
    } catch (saveError) {
      if (databaseLoadRequestRef.current !== requestId) {
        return;
      }
      setError(`保存标记日期失败: ${String(saveError)}`);
    }
  }

  function onEnterDeleteMode() {
    setIsDeleteMode(true);
    setPendingDeleteTsCodes([]);
    setEditingTsCode(null);
    setTagDraft("");
    setEditingMarkedDateTsCode(null);
    setMarkedDateDraft("");
  }

  function onTogglePendingDelete(tsCode: string) {
    setPendingDeleteTsCodes((current) =>
      current.includes(tsCode)
        ? current.filter((item) => item !== tsCode)
        : [...current, tsCode],
    );
  }

  function onCancelDeleteMode() {
    setIsDeleteMode(false);
    setPendingDeleteTsCodes([]);
  }

  async function onSaveDeleteChanges() {
    const requestId = databaseLoadRequestRef.current + 1;
    databaseLoadRequestRef.current = requestId;
    try {
      await removeWatchObserveRows(pendingDeleteTsCodes);
      const nextRows = await listWatchObserveRows(sourcePathTrimmed);
      if (databaseLoadRequestRef.current !== requestId) {
        return;
      }
      applyDatabaseRows(nextRows);
      setError("");
      setIsDeleteMode(false);
      setPendingDeleteTsCodes([]);
    } catch (removeError) {
      if (databaseLoadRequestRef.current !== requestId) {
        return;
      }
      setError(`删除自选失败: ${String(removeError)}`);
    }
  }

  const latestPriceHeader = viewMode === "realtime" ? "实时价*" : "最新价";
  const latestChangeHeader = viewMode === "realtime" ? "实时涨幅*" : "最新涨幅";
  const tableColumnCount =
    9 + (viewMode === "realtime" ? 1 : 0) + (isDeleteMode ? 1 : 0);
  const tableMinWidth =
    1002 + (viewMode === "realtime" ? 72 : 0) + (isDeleteMode ? 48 : 0);

  return (
    <div className="watch-observe-page">
      <section className="watch-observe-card">
        <div className="watch-observe-section-head">
          <div>
            <h2 className="watch-observe-title">自选观察</h2>
            <div className="watch-observe-tip">{topStatusText}</div>
          </div>
        </div>
        <div className="watch-observe-table-toolbar">
          <div className="watch-observe-table-toolbar-left">
            <label className="watch-observe-filter-field">
              <span>参考日</span>
              <select
                value={referenceTradeDate}
                onChange={(event) => setReferenceTradeDate(event.target.value)}
                disabled={
                  cloudBusy ||
                  dateOptionsLoading ||
                  dateOptions.length === 0 ||
                  refreshingRealtime
                }
              >
                {dateOptions.length === 0 ? (
                  <option value="">
                    {dateOptionsLoading ? "读取中..." : "暂无可选日期"}
                  </option>
                ) : null}
                {dateOptions.map((option) => (
                  <option key={option} value={option}>
                    {option}
                  </option>
                ))}
              </select>
            </label>

            {viewMode === "realtime" ? (
              <button
                className="watch-observe-toolbar-btn watch-observe-toolbar-btn-secondary"
                type="button"
                disabled={cloudBusy || isDeleteMode}
                onClick={() => void onRestoreDatabase()}
              >
                恢复数据库
              </button>
            ) : null}

            {isDeleteMode ? (
              <>
                <button
                  className="watch-observe-toolbar-btn watch-observe-toolbar-btn-secondary"
                  type="button"
                  onClick={onCancelDeleteMode}
                >
                  取消
                </button>
                <button
                  className="watch-observe-toolbar-btn watch-observe-toolbar-btn-danger"
                  type="button"
                  onClick={onSaveDeleteChanges}
                >
                  保存
                </button>
              </>
            ) : null}
          </div>
          <div className="watch-observe-index-strip" aria-label="指数表现">
            <span className="watch-observe-index-label">指数表现</span>
            <div className="watch-observe-index-list">
              {indexRows.length > 0 ? (
                indexRows.map((indexRow) => {
                  const hasLocalKline = Boolean(indexRow.dbTsCode);
                  return (
                    <button
                      key={indexRow.tsCode}
                      type="button"
                      className={[
                        "watch-observe-index-item",
                        "is-clickable",
                        activeIndexRow?.tsCode === indexRow.tsCode
                          ? "is-active"
                          : "",
                      ]
                        .filter(Boolean)
                        .join(" ")}
                      title={
                        hasLocalKline
                          ? `点击用主图查看 ${indexRow.name} 本地K线`
                          : `本地未下载，点击用主图拉取 ${indexRow.name} 在线日K`
                      }
                      onClick={() => setActiveIndexRow(indexRow)}
                    >
                      <span>{indexRow.name || indexRow.tsCode}</span>
                      <strong
                        className={getPercentClassName(indexRow.changePct)}
                      >
                        {formatPercent(indexRow.changePct)}
                      </strong>
                      <small>{formatNumber(indexRow.price)}</small>
                    </button>
                  );
                })
              ) : (
                <div className="watch-observe-index-empty">等待指数行情</div>
              )}
            </div>
          </div>

          <div className="watch-observe-table-toolbar-right">
            <button
              className="watch-observe-toolbar-btn watch-observe-toolbar-btn-danger"
              type="button"
              onClick={isDeleteMode ? undefined : onEnterDeleteMode}
              disabled={
                loading ||
                rows.length === 0 ||
                cloudBusy ||
                isDeleteMode ||
                refreshingRealtime
              }
            >
              {isDeleteMode ? "删除中" : "删除"}
            </button>
            <button
              className={`watch-observe-toolbar-btn watch-observe-toolbar-btn-secondary${cloudConflict ? " has-sync-conflict" : ""}${cloudBusy || cloudStartupPhase ? " is-loading" : ""}`}
              type="button"
              disabled={
                loading ||
                cloudBusy ||
                cloudStartupPhase !== null ||
                refreshingRealtime ||
                isDeleteMode
              }
              aria-busy={cloudBusy || cloudStartupPhase !== null}
              aria-haspopup="dialog"
              aria-expanded={cloudModalOpen}
              title={
                cloudStartupPhase === "checking"
                  ? "正在检查云端自选"
                  : cloudBusy || cloudStartupPhase === "syncing"
                    ? "正在同步自选"
                    : cloudConflict
                      ? "自选同步冲突，点击选择上传、下载或合并"
                      : (cloudFeedback?.text ?? "自选自动同步已启用")
              }
              onClick={() => {
                setCloudProgress("");
                setCloudLastModified(null);
                setCloudInfoLoading(true);
                setCloudInfoError(false);
                setCloudModalOpen(true);
              }}
            >
              {cloudStartupPhase === "checking"
                ? "检查云端…"
                : cloudBusy || cloudStartupPhase === "syncing"
                  ? cloudConflict
                    ? "同步中 · 有冲突"
                    : cloudAction
                      ? "同步中…"
                      : "后台同步中…"
                  : cloudConflict
                    ? "同步 · 有冲突"
                    : cloudFeedback?.kind === "error"
                      ? "同步 · 失败"
                      : "同步"}
            </button>

            <button
              className={[
                "watch-observe-toolbar-btn",
                "watch-observe-toolbar-btn-primary",
                refreshingRealtime ? "is-loading" : "",
              ]
                .filter(Boolean)
                .join(" ")}
              type="button"
              disabled={
                loading ||
                cloudBusy ||
                refreshingRealtime ||
                isDeleteMode
              }
              onClick={() => void onRefreshRealtime()}
            >
              {refreshingRealtime ? "刷新实时中" : "刷新实时"}
            </button>
          </div>
        </div>

        {error ? <div className="watch-observe-empty">{error}</div> : null}
        {loading ? (
          <div className="watch-observe-empty">读取自选观察中...</div>
        ) : rows.length === 0 ? (
          <div className="watch-observe-empty">暂无自选观察数据。</div>
        ) : isMobile ? (
          <div className="watch-observe-mobile-list">
            <MobileSortBar
              options={
                (viewMode === "realtime"
                  ? [
                      { key: "latestChangePct", label: "涨跌幅" },
                      { key: "latestClose", label: "现价" },
                      { key: "return3dPct", label: "3日涨幅" },
                      { key: "volumeRatio", label: "量比" },
                      { key: "postWatchReturnPct", label: "自选后" },
                    ]
                  : [
                      { key: "latestChangePct", label: "涨跌幅" },
                      { key: "latestClose", label: "最新价" },
                      { key: "return3dPct", label: "3日涨幅" },
                      { key: "postWatchReturnPct", label: "自选后" },
                    ]) as readonly MobileSortOption<WatchObserveSortKey>[]
              }
              sortKey={sortKey}
              sortDirection={sortDirection}
              onToggle={toggleSort}
            />

            <div className="m-stock-card-list">
              {displayRows.map((row, index) => {
                const conceptText = formatConceptText(
                  row.concept,
                  excludedConcepts,
                );
                const watchDate = row.watchDate || "未记录";
                const isGroupStart =
                  index === 0 ||
                  (displayRows[index - 1]?.watchDate || "未记录") !== watchDate;
                const isPendingDelete = pendingDeleteTsCodes.includes(
                  row.tsCode,
                );

                const metrics: StockCardMetric[] = [
                  {
                    label: "三日涨幅",
                    value: formatPercent(row.return3dPct),
                    tone: getPercentTone(row.return3dPct),
                  },
                  {
                    label: "自选后涨幅",
                    value: formatPercent(row.postWatchReturnPct),
                    tone: getPercentTone(row.postWatchReturnPct),
                  },
                  viewMode === "realtime"
                    ? {
                        label: "量比*",
                        value: formatRatio(row.volumeRatio),
                      }
                    : {
                        label: "标记日期",
                        value: row.markedDate || "--",
                      },
                ];

                return (
                  <Fragment key={row.tsCode}>
                    {isGroupStart ? (
                      <div className="watch-observe-mobile-group-head">
                        <span>自选日期</span>
                        <strong>{watchDate}</strong>
                        <small>{watchDateCounts.get(watchDate) ?? 0} 只</small>
                      </div>
                    ) : null}
                    <StockCard
                      className={
                        isPendingDelete ? "watch-observe-card-pending-delete" : ""
                      }
                      title={
                        <DetailsLink
                          className="watch-observe-stock-link"
                          tsCode={splitTsCode(row.tsCode)}
                          tradeDate={row.watchDate || undefined}
                          sourcePath={sourcePathTrimmed}
                          title={`查看 ${row.name || row.tsCode} 详情`}
                          navigationItems={detailNavigationItems}
                        >
                          {row.name || "--"}
                        </DetailsLink>
                      }
                      code={row.tsCode}
                      badges={
                        row.tag ? (
                          <span className="m-chip m-chip-accent">{row.tag}</span>
                        ) : null
                      }
                      primaryValue={formatNumber(row.latestClose)}
                      primarySub={formatPercent(row.latestChangePct)}
                      primaryTone={getPercentTone(row.latestChangePct)}
                      metrics={metrics}
                      footer={
                        isDeleteMode ? (
                          <button
                            className={[
                              "watch-observe-row-toggle",
                              isPendingDelete ? "is-pending-delete" : "",
                            ]
                              .filter(Boolean)
                              .join(" ")}
                            type="button"
                            onClick={() => onTogglePendingDelete(row.tsCode)}
                          >
                            {isPendingDelete ? "+" : "-"}
                          </button>
                        ) : (
                          <span className="watch-observe-mobile-concept-preview">
                            {conceptText || "暂无概念"}
                          </span>
                        )
                      }
                      extra={
                        isDeleteMode ? undefined : (
                          <div className="watch-observe-mobile-extra">
                            <div className="watch-observe-mobile-extra-row">
                              <span>标记日期</span>
                              {editingMarkedDateTsCode === row.tsCode ? (
                                <div className="watch-observe-date-editor">
                                  <select
                                    className="watch-observe-date-select"
                                    value={markedDateDraft}
                                    onChange={(event) =>
                                      setMarkedDateDraft(event.target.value)
                                    }
                                    autoFocus
                                  >
                                    {markedDateOptions.map((option) => (
                                      <option key={option} value={option}>
                                        {option}
                                      </option>
                                    ))}
                                  </select>
                                  <div className="watch-observe-date-actions">
                                    <button
                                      className="watch-observe-date-save"
                                      type="button"
                                      onClick={() =>
                                        void onSaveMarkedDate(row.tsCode)
                                      }
                                    >
                                      保存
                                    </button>
                                    <button
                                      className="watch-observe-date-cancel"
                                      type="button"
                                      onClick={onCancelEditMarkedDate}
                                    >
                                      取消
                                    </button>
                                  </div>
                                </div>
                              ) : (
                                <button
                                  className="watch-observe-date-edit"
                                  type="button"
                                  onClick={() => onStartEditMarkedDate(row)}
                                >
                                  {row.markedDate || "设置标记日"}
                                </button>
                              )}
                            </div>

                            <div className="watch-observe-mobile-extra-row">
                              <span>标签</span>
                              {editingTsCode === row.tsCode ? (
                                <div className="watch-observe-tag-editor">
                                  <input
                                    className="watch-observe-tag-input"
                                    type="text"
                                    value={tagDraft}
                                    onChange={(event) =>
                                      setTagDraft(event.target.value)
                                    }
                                    placeholder="输入标签"
                                    autoFocus
                                  />
                                  <div className="watch-observe-tag-actions">
                                    <button
                                      className="watch-observe-tag-save"
                                      type="button"
                                      onClick={() => void onSaveTag(row.tsCode)}
                                    >
                                      保存
                                    </button>
                                    <button
                                      className="watch-observe-tag-cancel"
                                      type="button"
                                      onClick={onCancelEditTag}
                                    >
                                      取消
                                    </button>
                                  </div>
                                </div>
                              ) : (
                                <button
                                  className={
                                    row.tag
                                      ? "watch-observe-tag-chip"
                                      : "watch-observe-tag-add"
                                  }
                                  type="button"
                                  onClick={() => onStartEditTag(row)}
                                >
                                  {row.tag || "添加标签"}
                                </button>
                              )}
                            </div>

                            <div className="watch-observe-mobile-extra-concept">
                              <span>概念</span>
                              <p>{conceptText || "--"}</p>
                            </div>
                          </div>
                        )
                      }
                    />
                  </Fragment>
                );
              })}
            </div>
          </div>
        ) : (
          <>
            <div
              className={[
                "watch-observe-table-wrap",
                refreshingRealtime ? "is-refreshing" : "",
              ]
                .filter(Boolean)
                .join(" ")}
              ref={tableWrapRef}
              aria-busy={refreshingRealtime}
            >
              <table
                className="watch-observe-table"
                style={{ minWidth: `${tableMinWidth}px` }}
              >
                <colgroup>
                  {isDeleteMode ? <col style={{ width: "48px" }} /> : null}
                  <col style={{ width: "120px" }} />
                  <col style={{ width: "96px" }} />
                  <col style={{ width: "104px" }} />
                  <col style={{ width: "104px" }} />
                  {viewMode === "realtime" ? (
                    <col style={{ width: "72px" }} />
                  ) : null}
                  <col style={{ width: "90px" }} />
                  <col style={{ width: "116px" }} />
                  <col style={{ width: "116px" }} />
                  <col style={{ width: "116px" }} />
                  <col />
                </colgroup>
                <thead>
                  <tr>
                    {isDeleteMode ? (
                      <th className="watch-observe-action-col"></th>
                    ) : null}
                    <th>股票</th>
                    <th
                      aria-sort={getAriaSort(
                        sortKey === "latestClose",
                        sortDirection,
                      )}
                    >
                      <TableSortButton
                        label={latestPriceHeader}
                        isActive={sortKey === "latestClose"}
                        direction={sortDirection}
                        onClick={() => toggleSort("latestClose")}
                        title={`按${latestPriceHeader}排序`}
                      />
                    </th>
                    <th
                      aria-sort={getAriaSort(
                        sortKey === "latestChangePct",
                        sortDirection,
                      )}
                    >
                      <TableSortButton
                        label={latestChangeHeader}
                        isActive={sortKey === "latestChangePct"}
                        direction={sortDirection}
                        onClick={() => toggleSort("latestChangePct")}
                        title={`按${latestChangeHeader}排序`}
                      />
                    </th>
                    <th
                      aria-sort={getAriaSort(
                        sortKey === "return3dPct",
                        sortDirection,
                      )}
                    >
                      <TableSortButton
                        label="三日涨幅"
                        isActive={sortKey === "return3dPct"}
                        direction={sortDirection}
                        onClick={() => toggleSort("return3dPct")}
                        title="按三日涨幅排序"
                      />
                    </th>
                    {viewMode === "realtime" ? (
                      <th
                        aria-sort={getAriaSort(
                          sortKey === "volumeRatio",
                          sortDirection,
                        )}
                      >
                        <TableSortButton
                          label="量比*"
                          isActive={sortKey === "volumeRatio"}
                          direction={sortDirection}
                          onClick={() => toggleSort("volumeRatio")}
                          title="按实时量比排序"
                        />
                      </th>
                    ) : null}
                    <th>自选日期</th>
                    <th>标记日期</th>
                    <th
                      aria-sort={getAriaSort(
                        sortKey === "postWatchReturnPct",
                        sortDirection,
                      )}
                    >
                      <TableSortButton
                        label="自选后涨幅"
                        isActive={sortKey === "postWatchReturnPct"}
                        direction={sortDirection}
                        onClick={() => toggleSort("postWatchReturnPct")}
                        title="按自选后涨幅排序"
                      />
                    </th>
                    <th>标签</th>
                    <th>概念</th>
                  </tr>
                </thead>
                <tbody>
                  {displayRows.map((row, index) => {
                    const conceptText = formatConceptText(
                      row.concept,
                      excludedConcepts,
                    );
                    const watchDate = row.watchDate || "未记录";
                    const isGroupStart =
                      index === 0 ||
                      (displayRows[index - 1]?.watchDate || "未记录") !==
                        watchDate;
                    return (
                      <Fragment key={row.tsCode}>
                        {isGroupStart ? (
                          <tr className="watch-observe-date-group">
                            <td colSpan={tableColumnCount}>
                              <span>自选日期</span>
                              <strong>{watchDate}</strong>
                              <span>
                                {watchDateCounts.get(watchDate) ?? 0} 只
                              </span>
                            </td>
                          </tr>
                        ) : null}
                        <tr
                          className={
                            pendingDeleteTsCodes.includes(row.tsCode)
                              ? "watch-observe-row-pending-delete"
                              : ""
                          }
                        >
                          {isDeleteMode ? (
                            <td className="watch-observe-action-col">
                              <button
                                className={[
                                  "watch-observe-row-toggle",
                                  pendingDeleteTsCodes.includes(row.tsCode)
                                    ? "is-pending-delete"
                                    : "",
                                ]
                                  .filter(Boolean)
                                  .join(" ")}
                                type="button"
                                title={
                                  pendingDeleteTsCodes.includes(row.tsCode)
                                    ? "撤销删除"
                                    : "标记删除"
                                }
                                onClick={() =>
                                  onTogglePendingDelete(row.tsCode)
                                }
                              >
                                {pendingDeleteTsCodes.includes(row.tsCode)
                                  ? "+"
                                  : "-"}
                              </button>
                            </td>
                          ) : null}
                          <td title={`${row.name || "--"} ${row.tsCode}`}>
                            <DetailsLink
                              className="watch-observe-stock-link"
                              tsCode={splitTsCode(row.tsCode)}
                              tradeDate={row.watchDate || undefined}
                              sourcePath={sourcePathTrimmed}
                              title={`查看 ${row.name || row.tsCode} 详情`}
                              navigationItems={detailNavigationItems}
                            >
                              <strong>{row.name || "--"}</strong>
                              <small>{row.tsCode}</small>
                            </DetailsLink>
                          </td>
                          <td title={formatNumber(row.latestClose)}>
                            {formatNumber(row.latestClose)}
                          </td>
                          <td
                            className={getPercentClassName(row.latestChangePct)}
                            title={formatPercent(row.latestChangePct)}
                          >
                            {formatPercent(row.latestChangePct)}
                          </td>
                          <td
                            className={getPercentClassName(row.return3dPct)}
                            title={formatPercent(row.return3dPct)}
                          >
                            {formatPercent(row.return3dPct)}
                          </td>
                          {viewMode === "realtime" ? (
                            <td title={formatRatio(row.volumeRatio)}>
                              {formatRatio(row.volumeRatio)}
                            </td>
                          ) : null}
                          <td title={row.watchDate || "--"}>
                            {row.watchDate || "--"}
                          </td>
                          <td title={row.markedDate || "修改标记日期"}>
                            {isDeleteMode ? (
                              row.markedDate || "--"
                            ) : editingMarkedDateTsCode === row.tsCode ? (
                              <div className="watch-observe-date-editor">
                                <select
                                  className="watch-observe-date-select"
                                  value={markedDateDraft}
                                  onChange={(event) =>
                                    setMarkedDateDraft(event.target.value)
                                  }
                                  onKeyDown={(event) => {
                                    if (event.key === "Enter") {
                                      void onSaveMarkedDate(row.tsCode);
                                    }
                                    if (event.key === "Escape") {
                                      onCancelEditMarkedDate();
                                    }
                                  }}
                                  autoFocus
                                >
                                  {markedDateOptions.map((option) => (
                                    <option key={option} value={option}>
                                      {option}
                                    </option>
                                  ))}
                                </select>
                                <div className="watch-observe-date-actions">
                                  <button
                                    className="watch-observe-date-save"
                                    type="button"
                                    onClick={() =>
                                      void onSaveMarkedDate(row.tsCode)
                                    }
                                  >
                                    保存
                                  </button>
                                  <button
                                    className="watch-observe-date-cancel"
                                    type="button"
                                    onClick={onCancelEditMarkedDate}
                                  >
                                    取消
                                  </button>
                                </div>
                              </div>
                            ) : (
                              <button
                                className="watch-observe-date-edit"
                                type="button"
                                onClick={() => onStartEditMarkedDate(row)}
                              >
                                {row.markedDate || "设置"}
                              </button>
                            )}
                          </td>
                          <td
                            className={getPercentClassName(
                              row.postWatchReturnPct,
                            )}
                            title={formatPercent(row.postWatchReturnPct)}
                          >
                            {formatPercent(row.postWatchReturnPct)}
                          </td>
                          <td title={row.tag || "添加标签"}>
                            {isDeleteMode ? (
                              row.tag || "--"
                            ) : editingTsCode === row.tsCode ? (
                              <div className="watch-observe-tag-editor">
                                <input
                                  className="watch-observe-tag-input"
                                  type="text"
                                  value={tagDraft}
                                  onChange={(event) =>
                                    setTagDraft(event.target.value)
                                  }
                                  placeholder="输入标签"
                                  onKeyDown={(event) => {
                                    if (event.key === "Enter") {
                                      void onSaveTag(row.tsCode);
                                    }
                                    if (event.key === "Escape") {
                                      onCancelEditTag();
                                    }
                                  }}
                                  autoFocus
                                />
                                <div className="watch-observe-tag-actions">
                                  <button
                                    className="watch-observe-tag-save"
                                    type="button"
                                    onClick={() => void onSaveTag(row.tsCode)}
                                  >
                                    保存
                                  </button>
                                  <button
                                    className="watch-observe-tag-cancel"
                                    type="button"
                                    onClick={onCancelEditTag}
                                  >
                                    取消
                                  </button>
                                </div>
                              </div>
                            ) : row.tag ? (
                              <button
                                className="watch-observe-tag-chip"
                                type="button"
                                onClick={() => onStartEditTag(row)}
                              >
                                {row.tag}
                              </button>
                            ) : (
                              <button
                                className="watch-observe-tag-add"
                                type="button"
                                onClick={() => onStartEditTag(row)}
                              >
                                添加
                              </button>
                            )}
                          </td>
                          <td title={conceptText}>{conceptText}</td>
                        </tr>
                      </Fragment>
                    );
                  })}
                </tbody>
              </table>
              {refreshingRealtime ? (
                <div className="watch-observe-refresh-overlay" role="status">
                  <span
                    className="watch-observe-refresh-spinner"
                    aria-hidden="true"
                  />
                  <span>正在刷新实时行情…</span>
                </div>
              ) : null}
            </div>
          </>
        )}
      </section>
      {cloudModalOpen ? (
        <div
          className="settings-modal-backdrop cloud-modal-overlay"
          onClick={(event) => {
            if (!cloudBusy && event.target === event.currentTarget)
              setCloudModalOpen(false);
          }}
        >
          <section
            className="settings-modal cloud-watch-modal"
            role="dialog"
            aria-modal="true"
            aria-label="自选网盘同步"
          >
            <div className="cloud-config-head">
              <div>
                <h3>自选同步</h3>
                <p>自选观察与监控自选</p>
              </div>
              <button
                className="cloud-config-close"
                type="button"
                aria-label="关闭自选同步"
                disabled={cloudBusy}
                onClick={() => setCloudModalOpen(false)}
              >
                ×
              </button>
            </div>
            <div className="cloud-watch-modified">
              <span>云端最后修改</span>
              <time dateTime={cloudLastModified ?? undefined}>
                {cloudInfoLoading
                  ? "读取中…"
                  : cloudLastModified
                    ? new Date(cloudLastModified).toLocaleString("zh-CN", {
                        hour12: false,
                      })
                    : cloudInfoError
                      ? "读取失败"
                      : "暂无云端自选"}
              </time>
              <button
                type="button"
                disabled={cloudBusy || cloudInfoLoading}
                aria-label="刷新云端修改时间"
                onClick={() => {
                  setCloudFeedback(null);
                  setCloudInfoLoading(true);
                  setCloudInfoError(false);
                  setCloudLastModified(null);
                  setCloudInfoRefresh((value) => value + 1);
                }}
              >
                刷新
              </button>
            </div>
            <div className="cloud-watch-actions">
              {(
                [
                  ["upload", "上传", "本地替换云端"],
                  ["download", "下载", "云端替换本地"],
                  ["merge", "合并", "两端去重，本地信息优先"],
                ] as const
              ).map(([mode, label, description]) => (
                <button
                  key={mode}
                  type="button"
                  className={mode === "merge" ? "is-primary" : ""}
                  disabled={cloudBusy || cloudInfoLoading}
                  onClick={async () => {
                    if (cloudBusyRef.current) return;
                    await checkWatchlistCloudAtStartup();
                    if (cloudBusyRef.current) return;
                    cloudStartupHandled = true;
                    cloudBusyRef.current = true;
                    setCloudBusy(true);
                    setCloudAction(mode);
                    setCloudFeedback(null);
                    setCloudProgress("准备中…");
                    const fingerprint = readWatchlistSyncFingerprint();
                    try {
                      const result = await transferCloudSlot("watchlists", mode);
                      if (mode !== "upload")
                        await loadDatabaseRows({ showLoading: false });
                      const watchSlot = result.slots.find(
                        (s) => s.slot === "watchlists",
                      );
                      setCloudLastModified(watchSlot?.cloud?.updatedAt ?? null);
                      setCloudConflict(result.conflicts.length > 0);
                      writeJsonStorage(
                        localStorage,
                        `lh_watchlist_auto_sync_v1:${sourcePathTrimmed}`,
                        {
                          fingerprint:
                            result.watchRows && result.conflicts.length === 0
                              ? readWatchlistSyncFingerprint()
                              : fingerprint,
                          conflict: result.conflicts.length > 0,
                        },
                      );
                      setCloudFeedback({
                        kind: result.warnings.length ? "warning" : "success",
                        text: `${label}完成${result.warnings.length ? `；${result.warnings.join("；")}` : ""}`,
                      });
                    } catch (syncError) {
                      setCloudFeedback({
                        kind: "error",
                        text: `${label}失败：${String(syncError)}`,
                      });
                    } finally {
                      cloudBusyRef.current = false;
                      setCloudBusy(false);
                      setCloudAction(null);
                      setCloudProgress("");
                    }
                  }}
                >
                  <strong>
                    {cloudAction === mode ? `${label}中…` : label}
                  </strong>
                  <span>{description}</span>
                </button>
              ))}
            </div>
            <p className="cloud-watch-hint">
              启动时检查一次云端，之后本地自选变化才自动同步，无定时轮询。冲突需手动处理。合并保留两端股票；上传以本地为准，下载以云端为准。
            </p>
            {cloudBusy && cloudProgress ? (
              <p className="cloud-notice cloud-progress" role="status">
                {cloudProgress}
              </p>
            ) : null}
            {cloudFeedback ? (
              <p
                className={
                  cloudFeedback.kind === "error"
                    ? "cloud-error"
                    : cloudFeedback.kind === "warning"
                      ? "cloud-warning"
                      : "cloud-notice"
                }
                role={cloudFeedback.kind === "error" ? "alert" : "status"}
              >
                {cloudFeedback.text}
              </p>
            ) : null}
          </section>
        </div>
      ) : null}

      {activeIndexRow ? (
        <IndexKlineModal
          sourcePath={sourcePathTrimmed}
          indexRow={activeIndexRow}
          indexRows={indexRows}
          onSelectIndex={setActiveIndexRow}
          onClose={() => setActiveIndexRow(null)}
        />
      ) : null}
    </div>
  );
}
