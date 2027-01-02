import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import BoardMultiSelect from "../../shared/BoardMultiSelect";
import TradeDateCalendarPicker from "../../shared/TradeDateCalendarPicker";
import { ensureManagedSourcePath } from "../../apis/managedSource";
import {
  getStrategyTriggerOverviewPage,
  type StrategyTriggerOverviewPageData,
  type StrategyTriggerViewRow,
  type TriggerFieldValue,
} from "../../apis/strategyTriggers";
import {
  filterConceptItems,
  formatConceptText,
  isStBoard,
  ConceptText,
  splitConceptText,
  useConceptExclusions,
} from "../../shared/conceptExclusions";
import {
  areBoardSelectionsEqual,
  formatBoardSelectionLabel,
  normalizeBoardSelection,
  readStoredDefaultBoardFilter,
  type BoardCategory,
  type DefaultBoardFilter,
} from "../../shared/defaultBoardFilter";
import DetailsLink from "../../shared/DetailsLink";
import type { DetailsNavigationItem } from "../../shared/detailsLinkState";
import { useRouteScrollRegion } from "../../shared/routeScroll";
import StickyHorizontalTable from "../../shared/StickyHorizontalTable";
import {
  readJsonStorage,
  readStoredSourcePath,
  writeJsonStorage,
} from "../../shared/storage";
import {
  TableSortButton,
  getAriaSort,
  type SortDefinition,
  type SortDirection,
  useTableSort,
} from "../../shared/tableSort";
import { useIsMobile } from "../../shared/useViewport";
import {
  CollapsibleFilterBar,
  MobileSortBar,
  StockCard,
  type MobileSortOption,
  type StockCardMetric,
} from "../../shared/ResponsiveDataView";
import { normalizeTradeDates } from "../../shared/tradeDate";
import "./css/OverviewScenePage.css";
import "./css/StrategyTriggersPage.css";

type ViewMode = "flat" | "grouped";
type FieldOp = "gte" | "eq" | "lte" | "true" | "false";

type PersistedTriggersFilterState = {
  viewMode: ViewMode;
  viewModeDefaultV2?: boolean;
  keyword: string;
  selectedTag: string;
  selectedRuleId: string;
  minProgressDraft: string;
  firstOnly: boolean;
  boardFilter: DefaultBoardFilter;
  defaultBoardFilter: DefaultBoardFilter;
  mvMinDraft: string;
  mvMaxDraft: string;
  minHitCountDraft: string;
  cyqQMinDraft: string;
  cyqQMaxDraft: string;
  cyqGMinDraft: string;
  cyqGMaxDraft: string;
  cyqUMinDraft: string;
  cyqUMaxDraft: string;
  fieldFilterKey: string;
  fieldFilterOp: FieldOp;
  fieldFilterValDraft: string;
  sortKey: string | null;
  sortDirection: SortDirection;
};

type ColumnSpec = {
  key: string;
  label: string;
  width: number;
  isFlexible?: boolean;
  sortable?: boolean;
  numeric?: boolean;
  title?: string;
};

const TRIGGERS_FILTER_STATE_KEY = "lh_strategy_triggers_filter_state_v1";
const PROGRESS_FIELD_KEY = "progress";
const PREFERRED_EXTRA_ORDER = [
  "ind_progress",
  "mkt_coef",
  "pat_adj",
  "chip_adj",
  "mkt_adj",
];

function parseOptionalNumber(draft: string): number | null {
  const trimmed = draft.trim();
  if (!trimmed) return null;
  const num = Number(trimmed);
  return Number.isFinite(num) ? num : null;
}

function toNumericVal(val: TriggerFieldValue | undefined): number | null {
  if (val === undefined || val === null) return null;
  if (typeof val === "boolean") return val ? 1 : 0;
  return Number.isFinite(val) ? val : null;
}

function matchRange(
  val: number | null | undefined,
  minDraft: string,
  maxDraft: string,
): boolean {
  const min = parseOptionalNumber(minDraft);
  const max = parseOptionalNumber(maxDraft);
  if (min === null && max === null) return true;
  if (val === null || val === undefined || !Number.isFinite(val)) return false;
  if (min !== null && val < min) return false;
  if (max !== null && val > max) return false;
  return true;
}

function matchFieldFilter(
  val: TriggerFieldValue | undefined,
  op: FieldOp,
  rawTarget: string,
): boolean {
  if (op === "true") return val === true || val === 1;
  if (op === "false") return val === false || val === 0;
  const target = parseOptionalNumber(rawTarget);
  if (target === null) return true;
  const num = toNumericVal(val);
  if (num === null) return false;
  if (op === "gte") return num >= target;
  if (op === "lte") return num <= target;
  return num === target;
}

function formatFieldLabel(key: string): string {
  switch (key) {
    case "progress":
      return "推进分";
    case "ind_progress":
      return "个股推进";
    case "mkt_coef":
      return "市场系数";
    case "pat_adj":
      return "形态";
    case "chip_adj":
      return "筹码";
    case "mkt_adj":
      return "市场";
    default:
      return key;
  }
}

function renderProgressBadge(val: TriggerFieldValue | undefined) {
  const num = toNumericVal(val);
  if (num === null) return <span className="triggers-muted">--</span>;
  const tone =
    num >= 70
      ? "is-high"
      : num >= 40
        ? "is-mid"
        : num > 0
          ? "is-low"
          : "is-zero";
  return (
    <span className={`triggers-progress-pill ${tone}`}>{Math.round(num)}</span>
  );
}

function renderExtraFieldCell(key: string, val: TriggerFieldValue | undefined) {
  if (val === undefined || val === null) {
    return <span className="triggers-muted">--</span>;
  }
  if (typeof val === "boolean") {
    return val ? (
      <span className="triggers-badge-bool-true">是</span>
    ) : (
      <span className="triggers-badge-bool-false">否</span>
    );
  }
  if (key === "ind_progress") {
    return Math.round(val);
  }
  if (key === "mkt_coef") {
    return `×${val.toFixed(2)}`;
  }
  if (Math.abs(val) < 1e-9) return <span className="triggers-muted">0</span>;
  const text = `${val > 0 ? "+" : ""}${Number.isInteger(val) ? String(val) : val.toFixed(2)}`;
  return (
    <span className={val > 0 ? "overview-cell-positive" : "overview-cell-negative"}>
      {text}
    </span>
  );
}

function readInitialFilterState(): PersistedTriggersFilterState {
  const currentDefaultBoard = readStoredDefaultBoardFilter();
  const saved = readJsonStorage<Partial<PersistedTriggersFilterState>>(
    window.localStorage,
    TRIGGERS_FILTER_STATE_KEY,
  );
  const savedDefaultBoard = normalizeBoardSelection(saved?.defaultBoardFilter);
  const hasSavedBoard =
    saved !== null &&
    saved !== undefined &&
    "boardFilter" in saved &&
    saved.boardFilter !== undefined;
  const resolvedBoard =
    saved &&
    hasSavedBoard &&
    areBoardSelectionsEqual(savedDefaultBoard, currentDefaultBoard)
      ? normalizeBoardSelection(saved.boardFilter)
      : currentDefaultBoard;

  return {
    viewMode:
      saved?.viewModeDefaultV2 && saved?.viewMode === "flat"
        ? "flat"
        : "grouped",
    viewModeDefaultV2: true,
    keyword: typeof saved?.keyword === "string" ? saved.keyword : "",
    selectedTag: typeof saved?.selectedTag === "string" ? saved.selectedTag : "全部",
    selectedRuleId:
      typeof saved?.selectedRuleId === "string" ? saved.selectedRuleId : "全部",
    minProgressDraft:
      typeof saved?.minProgressDraft === "string" ? saved.minProgressDraft : "",
    firstOnly: Boolean(saved?.firstOnly),
    boardFilter: resolvedBoard,
    defaultBoardFilter: currentDefaultBoard,
    mvMinDraft: typeof saved?.mvMinDraft === "string" ? saved.mvMinDraft : "",
    mvMaxDraft: typeof saved?.mvMaxDraft === "string" ? saved.mvMaxDraft : "",
    minHitCountDraft:
      typeof saved?.minHitCountDraft === "string" ? saved.minHitCountDraft : "",
    cyqQMinDraft:
      typeof saved?.cyqQMinDraft === "string" ? saved.cyqQMinDraft : "",
    cyqQMaxDraft:
      typeof saved?.cyqQMaxDraft === "string" ? saved.cyqQMaxDraft : "",
    cyqGMinDraft:
      typeof saved?.cyqGMinDraft === "string" ? saved.cyqGMinDraft : "",
    cyqGMaxDraft:
      typeof saved?.cyqGMaxDraft === "string" ? saved.cyqGMaxDraft : "",
    cyqUMinDraft:
      typeof saved?.cyqUMinDraft === "string" ? saved.cyqUMinDraft : "",
    cyqUMaxDraft:
      typeof saved?.cyqUMaxDraft === "string" ? saved.cyqUMaxDraft : "",
    fieldFilterKey:
      typeof saved?.fieldFilterKey === "string" ? saved.fieldFilterKey : "",
    fieldFilterOp:
      saved?.fieldFilterOp &&
      ["gte", "eq", "lte", "true", "false"].includes(saved.fieldFilterOp)
        ? saved.fieldFilterOp
        : "gte",
    fieldFilterValDraft:
      typeof saved?.fieldFilterValDraft === "string"
        ? saved.fieldFilterValDraft
        : "",
    sortKey: typeof saved?.sortKey === "string" ? saved.sortKey : null,
    sortDirection:
      saved?.sortDirection === "asc" || saved?.sortDirection === "desc"
        ? saved.sortDirection
        : null,
  };
}

export default function StrategyTriggersPage() {
  const isMobile = useIsMobile();
  const initialStateRef = useRef<PersistedTriggersFilterState | null>(null);
  if (initialStateRef.current === null) {
    initialStateRef.current = readInitialFilterState();
  }
  const initial = initialStateRef.current;

  const [sourcePath, setSourcePath] = useState(() => readStoredSourcePath());
  const [tradeDate, setTradeDate] = useState("");
  const [data, setData] = useState<StrategyTriggerOverviewPageData | null>(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState("");

  const [viewMode, setViewMode] = useState<ViewMode>(initial.viewMode);
  const [showMoreFilters, setShowMoreFilters] = useState(false);

  const [keyword, setKeyword] = useState(initial.keyword);
  const [selectedTag, setSelectedTag] = useState(initial.selectedTag);
  const [selectedRuleId, setSelectedRuleId] = useState(initial.selectedRuleId);
  const [minProgressDraft, setMinProgressDraft] = useState(
    initial.minProgressDraft,
  );
  const [firstOnly, setFirstOnly] = useState(initial.firstOnly);

  const { excludedConcepts, excludeStBoard } = useConceptExclusions();
  const [boardFilterInput, setBoardFilter] = useState<DefaultBoardFilter>(
    initial.boardFilter,
  );
  const boardFilter = useMemo(
    () => normalizeBoardSelection(boardFilterInput, excludeStBoard),
    [boardFilterInput, excludeStBoard],
  );

  const [mvMinDraft, setMvMinDraft] = useState(initial.mvMinDraft);
  const [mvMaxDraft, setMvMaxDraft] = useState(initial.mvMaxDraft);
  const [minHitCountDraft, setMinHitCountDraft] = useState(
    initial.minHitCountDraft,
  );
  const [cyqQMinDraft, setCyqQMinDraft] = useState(initial.cyqQMinDraft);
  const [cyqQMaxDraft, setCyqQMaxDraft] = useState(initial.cyqQMaxDraft);
  const [cyqGMinDraft, setCyqGMinDraft] = useState(initial.cyqGMinDraft);
  const [cyqGMaxDraft, setCyqGMaxDraft] = useState(initial.cyqGMaxDraft);
  const [cyqUMinDraft, setCyqUMinDraft] = useState(initial.cyqUMinDraft);
  const [cyqUMaxDraft, setCyqUMaxDraft] = useState(initial.cyqUMaxDraft);
  const [fieldFilterKey, setFieldFilterKey] = useState(initial.fieldFilterKey);
  const [fieldFilterOp, setFieldFilterOp] = useState<FieldOp>(
    initial.fieldFilterOp,
  );
  const [fieldFilterValDraft, setFieldFilterValDraft] = useState(
    initial.fieldFilterValDraft,
  );
  const [collapsedRules, setCollapsedRules] = useState<Record<string, boolean>>(
    {},
  );
  const [groupStatMode, setGroupStatMode] = useState<"concept" | "industry">(
    "concept",
  );
  const [selectedGroupStat, setSelectedGroupStat] = useState<{
    kind: "concept" | "industry";
    name: string;
  } | null>(null);
  const [showAllGroupStats, setShowAllGroupStats] = useState(false);

  const loadRequestRef = useRef(0);

  useEffect(() => {
    void ensureManagedSourcePath().then((path) => {
      if (path) setSourcePath(path);
    });
  }, []);

  const loadData = useCallback(
    async (targetDate?: string) => {
      const trimmed = sourcePath.trim();
      if (!trimmed) return;
      const requestId = ++loadRequestRef.current;
      setLoading(true);
      setError("");
      try {
        const res = await getStrategyTriggerOverviewPage({
          sourcePath: trimmed,
          tradeDate: (targetDate ?? tradeDate) || undefined,
        });
        if (requestId !== loadRequestRef.current) return;
        setData(res);
        if (!targetDate && !tradeDate && res.resolvedTradeDate) {
          setTradeDate(res.resolvedTradeDate);
        }
      } catch (err) {
        if (requestId !== loadRequestRef.current) return;
        setError(`读取策略触发失败: ${String(err)}`);
      } finally {
        if (requestId === loadRequestRef.current) {
          setLoading(false);
        }
      }
    },
    [sourcePath, tradeDate],
  );

  useEffect(() => {
    void loadData();
  }, [loadData]);

  const dateOptions = useMemo(
    () => normalizeTradeDates(data?.tradeDateOptions ?? []),
    [data],
  );
  const fieldKeys = data?.fieldKeys ?? [];
  const hasProgressField = fieldKeys.includes(PROGRESS_FIELD_KEY);
  const extraFieldKeys = useMemo(() => {
    const rest = fieldKeys.filter((k) => k !== PROGRESS_FIELD_KEY);
    return rest.sort((a, b) => {
      const ia = PREFERRED_EXTRA_ORDER.indexOf(a);
      const ib = PREFERRED_EXTRA_ORDER.indexOf(b);
      if (ia !== -1 && ib !== -1) return ia - ib;
      if (ia !== -1) return -1;
      if (ib !== -1) return 1;
      return a.localeCompare(b);
    });
  }, [fieldKeys]);

  const allTags = useMemo(() => {
    const set = new Set<string>();
    for (const meta of data?.rulesMeta ?? []) {
      for (const t of meta.tags) set.add(t);
    }
    return Array.from(set).sort();
  }, [data]);

  const activeAdvancedCount = useMemo(() => {
    let count = 0;
    if (minHitCountDraft.trim()) count += 1;
    if (cyqQMinDraft.trim() || cyqQMaxDraft.trim()) count += 1;
    if (cyqGMinDraft.trim() || cyqGMaxDraft.trim()) count += 1;
    if (cyqUMinDraft.trim() || cyqUMaxDraft.trim()) count += 1;
    if (fieldFilterKey) count += 1;
    return count;
  }, [
    minHitCountDraft,
    cyqQMinDraft,
    cyqQMaxDraft,
    cyqGMinDraft,
    cyqGMaxDraft,
    cyqUMinDraft,
    cyqUMaxDraft,
    fieldFilterKey,
  ]);

  const defaultBoardNow = normalizeBoardSelection(
    readStoredDefaultBoardFilter(),
    excludeStBoard,
  );
  const hasCustomFilter = Boolean(
    keyword.trim() ||
      selectedTag !== "全部" ||
      selectedRuleId !== "全部" ||
      minProgressDraft.trim() ||
      firstOnly ||
      !areBoardSelectionsEqual(boardFilter, defaultBoardNow) ||
      mvMinDraft.trim() ||
      mvMaxDraft.trim() ||
      selectedGroupStat !== null ||
      activeAdvancedCount > 0,
  );

  const ruleOrderMap = useMemo(() => {
    const map = new Map<string, number>();
    (data?.rulesMeta ?? []).forEach((m, idx) => {
      map.set(m.ruleId, idx);
    });
    return map;
  }, [data]);

  // 基础筛选（不含顶部概念/行业点击统计筛选，用于生成统计条）
  const preGroupFilteredRows = useMemo(() => {
    const rows = data?.rows ?? [];
    const minProg = parseOptionalNumber(minProgressDraft);
    const minHit = parseOptionalNumber(minHitCountDraft);
    const kw = keyword.trim().toLowerCase();

    return rows.filter((row) => {
      if (excludeStBoard && isStBoard(row.board)) return false;
      if (
        boardFilter.length > 0 &&
        !boardFilter.includes(row.board as BoardCategory)
      ) {
        return false;
      }
      if (!matchRange(row.totalMvYi, mvMinDraft, mvMaxDraft)) return false;
      if (selectedTag !== "全部" && !row.tags.includes(selectedTag)) {
        return false;
      }
      if (selectedRuleId !== "全部" && row.ruleId !== selectedRuleId) {
        return false;
      }
      if (firstOnly && row.streak !== 1) return false;
      if (minProg !== null) {
        const p = toNumericVal(row.fields[PROGRESS_FIELD_KEY]);
        if (p === null || p < minProg) return false;
      }
      if (minHit !== null && row.sameDayHitCount < minHit) return false;
      if (!matchRange(row.cyqQ, cyqQMinDraft, cyqQMaxDraft)) return false;
      if (!matchRange(row.cyqG, cyqGMinDraft, cyqGMaxDraft)) return false;
      if (!matchRange(row.cyqU, cyqUMinDraft, cyqUMaxDraft)) return false;
      if (
        fieldFilterKey &&
        !matchFieldFilter(
          row.fields[fieldFilterKey],
          fieldFilterOp,
          fieldFilterValDraft,
        )
      ) {
        return false;
      }
      if (kw) {
        const hay =
          `${row.tsCode} ${row.name} ${row.industry ?? ""} ${row.concept} ${row.ruleName}`.toLowerCase();
        if (!hay.includes(kw)) return false;
      }
      return true;
    });
  }, [
    data,
    excludeStBoard,
    boardFilter,
    mvMinDraft,
    mvMaxDraft,
    keyword,
    selectedTag,
    selectedRuleId,
    firstOnly,
    minProgressDraft,
    minHitCountDraft,
    cyqQMinDraft,
    cyqQMaxDraft,
    cyqGMinDraft,
    cyqGMaxDraft,
    cyqUMinDraft,
    cyqUMaxDraft,
    fieldFilterKey,
    fieldFilterOp,
    fieldFilterValDraft,
  ]);

  // 概念 / 行业触发统计（按去重触发个股数降序，点击可筛选）
  const groupStats = useMemo(() => {
    const conceptMap = new Map<
      string,
      { stocks: Set<string>; hits: number }
    >();
    const industryMap = new Map<
      string,
      { stocks: Set<string>; hits: number }
    >();
    for (const row of preGroupFilteredRows) {
      const concepts = filterConceptItems(
        splitConceptText(row.concept),
        excludedConcepts,
      );
      for (const name of new Set(concepts)) {
        let entry = conceptMap.get(name);
        if (!entry) {
          entry = { stocks: new Set(), hits: 0 };
          conceptMap.set(name, entry);
        }
        entry.stocks.add(row.tsCode);
        entry.hits += 1;
      }
      const ind = row.industry?.trim();
      if (ind) {
        let entry = industryMap.get(ind);
        if (!entry) {
          entry = { stocks: new Set(), hits: 0 };
          industryMap.set(ind, entry);
        }
        entry.stocks.add(row.tsCode);
        entry.hits += 1;
      }
    }
    const toSorted = (
      map: Map<string, { stocks: Set<string>; hits: number }>,
    ) =>
      Array.from(map.entries())
        .map(([name, item]) => ({
          name,
          stockCount: item.stocks.size,
          hitCount: item.hits,
        }))
        .sort(
          (a, b) =>
            b.stockCount - a.stockCount ||
            b.hitCount - a.hitCount ||
            a.name.localeCompare(b.name, "zh-CN"),
        );
    return {
      concept: toSorted(conceptMap),
      industry: toSorted(industryMap),
    };
  }, [preGroupFilteredRows, excludedConcepts]);

  // 基础筛选 + 顶部概念/行业点击筛选 + 默认排序
  const baseFilteredRows = useMemo(() => {
    const filtered = selectedGroupStat
      ? preGroupFilteredRows.filter((row) => {
          if (selectedGroupStat.kind === "industry") {
            return (row.industry?.trim() ?? "") === selectedGroupStat.name;
          }
          const concepts = filterConceptItems(
            splitConceptText(row.concept),
            excludedConcepts,
          );
          return concepts.includes(selectedGroupStat.name);
        })
      : preGroupFilteredRows;

    return [...filtered].sort((a, b) => {
      const oa = ruleOrderMap.get(a.ruleId) ?? Number.MAX_SAFE_INTEGER;
      const ob = ruleOrderMap.get(b.ruleId) ?? Number.MAX_SAFE_INTEGER;
      if (oa !== ob) return oa - ob;
      if (a.ruleId !== b.ruleId) return a.ruleId.localeCompare(b.ruleId);
      const pa = toNumericVal(a.fields[PROGRESS_FIELD_KEY]);
      const pb = toNumericVal(b.fields[PROGRESS_FIELD_KEY]);
      if (pa !== null || pb !== null) {
        if (pa === null) return 1;
        if (pb === null) return -1;
        if (pa !== pb) return pb - pa;
      }
      if (a.sameDayHitCount !== b.sameDayHitCount) {
        return b.sameDayHitCount - a.sameDayHitCount;
      }
      return a.tsCode.localeCompare(b.tsCode);
    });
  }, [preGroupFilteredRows, selectedGroupStat, excludedConcepts, ruleOrderMap]);

  const sortDefinitions = useMemo<
    Record<string, SortDefinition<StrategyTriggerViewRow>>
  >(() => {
    const defs: Record<string, SortDefinition<StrategyTriggerViewRow>> = {
      tsCode: { value: (row) => row.tsCode },
      ruleName: { value: (row) => row.ruleName },
      streak: { value: (row) => row.streak },
      sameDayHitCount: { value: (row) => row.sameDayHitCount },
      cyqQ: { value: (row) => row.cyqQ ?? null },
      cyqG: { value: (row) => row.cyqG ?? null },
      cyqU: { value: (row) => row.cyqU ?? null },
      totalMvYi: { value: (row) => row.totalMvYi ?? null },
      board: { value: (row) => row.board },
    };
    for (const key of fieldKeys) {
      defs[`field:${key}`] = {
        value: (row) => toNumericVal(row.fields[key]),
      };
    }
    return defs;
  }, [fieldKeys]);

  const {
    sortKey,
    sortDirection,
    sortedRows,
    setSortKey,
    setSortDirection,
    toggleSort,
  } = useTableSort(baseFilteredRows, sortDefinitions, {
    key: initial.sortKey,
    direction: initial.sortDirection,
  });

  useEffect(() => {
    writeJsonStorage(window.localStorage, TRIGGERS_FILTER_STATE_KEY, {
      viewMode,
      viewModeDefaultV2: true,
      keyword,
      selectedTag,
      selectedRuleId,
      minProgressDraft,
      firstOnly,
      boardFilter: boardFilterInput,
      defaultBoardFilter: readStoredDefaultBoardFilter(),
      mvMinDraft,
      mvMaxDraft,
      minHitCountDraft,
      cyqQMinDraft,
      cyqQMaxDraft,
      cyqGMinDraft,
      cyqGMaxDraft,
      cyqUMinDraft,
      cyqUMaxDraft,
      fieldFilterKey,
      fieldFilterOp,
      fieldFilterValDraft,
      sortKey,
      sortDirection,
    } satisfies PersistedTriggersFilterState);
  }, [
    viewMode,
    keyword,
    selectedTag,
    selectedRuleId,
    minProgressDraft,
    firstOnly,
    boardFilterInput,
    mvMinDraft,
    mvMaxDraft,
    minHitCountDraft,
    cyqQMinDraft,
    cyqQMaxDraft,
    cyqGMinDraft,
    cyqGMaxDraft,
    cyqUMinDraft,
    cyqUMaxDraft,
    fieldFilterKey,
    fieldFilterOp,
    fieldFilterValDraft,
    sortKey,
    sortDirection,
  ]);

  const tableWrapRef = useRouteScrollRegion<HTMLDivElement>(
    "strategy-triggers-flat-table",
    [sortedRows.length, viewMode],
  );

  const resetAllFilters = () => {
    setKeyword("");
    setSelectedTag("全部");
    setSelectedRuleId("全部");
    setMinProgressDraft("");
    setFirstOnly(false);
    setBoardFilter(readStoredDefaultBoardFilter());
    setMvMinDraft("");
    setMvMaxDraft("");
    setMinHitCountDraft("");
    setCyqQMinDraft("");
    setCyqQMaxDraft("");
    setCyqGMinDraft("");
    setCyqGMaxDraft("");
    setCyqUMinDraft("");
    setCyqUMaxDraft("");
    setFieldFilterKey("");
    setFieldFilterValDraft("");
    setSelectedGroupStat(null);
    setSortKey(null);
    setSortDirection(null);
  };

  const summary = useMemo(() => {
    const stocks = new Set<string>();
    const rules = new Set<string>();
    const resonantStocks = new Set<string>();
    let firstCount = 0;
    let highProgressCount = 0;
    for (const row of sortedRows) {
      stocks.add(row.tsCode);
      rules.add(row.ruleId);
      if (row.streak === 1) firstCount += 1;
      if (row.sameDayHitCount >= 2) resonantStocks.add(row.tsCode);
      const prog = toNumericVal(row.fields[PROGRESS_FIELD_KEY]);
      if (prog !== null && prog >= 70) highProgressCount += 1;
    }
    return {
      totalRows: data?.rows.length ?? 0,
      filteredRows: sortedRows.length,
      uniqueStocks: stocks.size,
      uniqueRules: rules.size,
      firstCount,
      resonantStocks: resonantStocks.size,
      highProgressCount,
    };
  }, [data, sortedRows]);

  const groupedByRule = useMemo(() => {
    const map = new Map<
      string,
      {
        ruleName: string;
        tags: string[];
        rows: StrategyTriggerViewRow[];
        maxProgress: number | null;
        medianProgress: number | null;
      }
    >();
    for (const row of sortedRows) {
      let bucket = map.get(row.ruleId);
      if (!bucket) {
        bucket = {
          ruleName: row.ruleName,
          tags: row.tags,
          rows: [],
          maxProgress: null,
          medianProgress: null,
        };
        map.set(row.ruleId, bucket);
      }
      bucket.rows.push(row);
    }
    for (const bucket of map.values()) {
      const vals = bucket.rows
        .map((r) => toNumericVal(r.fields[PROGRESS_FIELD_KEY]))
        .filter((v): v is number => v !== null)
        .sort((a, b) => a - b);
      if (vals.length > 0) {
        bucket.maxProgress = vals[vals.length - 1];
        bucket.medianProgress = vals[Math.floor(vals.length / 2)];
      }
    }
    return Array.from(map.entries()).sort((a, b) => {
      const oa = ruleOrderMap.get(a[0]) ?? Number.MAX_SAFE_INTEGER;
      const ob = ruleOrderMap.get(b[0]) ?? Number.MAX_SAFE_INTEGER;
      if (oa !== ob) return oa - ob;
      return a[0].localeCompare(b[0]);
    });
  }, [sortedRows, ruleOrderMap]);

  const buildColumns = useCallback(
    (showRuleCol: boolean): ColumnSpec[] => {
      const cols: ColumnSpec[] = [
        { key: "index", label: "#", width: 56 },
        { key: "tsCode", label: "股票", width: 120, sortable: true },
      ];
      if (showRuleCol) {
        cols.push({
          key: "ruleName",
          label: "触发策略",
          width: 176,
          sortable: true,
        });
      }
      if (hasProgressField) {
        cols.push({
          key: `field:${PROGRESS_FIELD_KEY}`,
          label: "推进分",
          width: 86,
          sortable: true,
          numeric: true,
          title: "策略内归一化推进分 (0~100)",
        });
      }
      cols.push(
        { key: "streak", label: "连触", width: 76, sortable: true },
        {
          key: "sameDayHitCount",
          label: "共振",
          width: 76,
          sortable: true,
          title: "同交易日命中的策略数",
        },
      );
      for (const k of extraFieldKeys) {
        cols.push({
          key: `field:${k}`,
          label: formatFieldLabel(k),
          width: 92,
          sortable: true,
          numeric: true,
          title: k,
        });
      }
      cols.push(
        {
          key: "cyqQ",
          label: "主力已知量",
          width: 104,
          sortable: true,
          numeric: true,
          title: "主力已知量 CYQ_Q (%)",
        },
        {
          key: "cyqG",
          label: "主力成本差",
          width: 104,
          sortable: true,
          numeric: true,
          title: "现价相对主力成本差 CYQ_G (%)",
        },
        {
          key: "cyqU",
          label: "近端套牢",
          width: 112,
          sortable: true,
          numeric: true,
          title: "现价上方+30%内近端套牢份额 CYQ_U (%)",
        },
        {
          key: "totalMvYi",
          label: "总市值(亿)",
          width: 108,
          sortable: true,
          numeric: true,
        },
        { key: "board", label: "板块", width: 96, sortable: true },
        {
          key: "concept",
          label: "概念",
          width: 240,
          isFlexible: true,
        },
      );
      return cols;
    },
    [extraFieldKeys, hasProgressField],
  );

  const toggleGroupCollapsed = (ruleId: string) => {
    setCollapsedRules((prev) => ({
      ...prev,
      [ruleId]: prev[ruleId] === false,
    }));
  };

  const setAllGroupsCollapsed = (collapsed: boolean) => {
    const next: Record<string, boolean> = {};
    for (const [ruleId] of groupedByRule) {
      next[ruleId] = collapsed;
    }
    setCollapsedRules(next);
  };

  const renderTable = (
    rows: StrategyTriggerViewRow[],
    showRuleCol: boolean,
    withScrollRef = false,
  ) => {
    const columns = buildColumns(showRuleCol);
    const tableMinWidth = columns.reduce((sum, col) => sum + col.width, 0);
    const seenNavigationKeys = new Set<string>();
    const navigationItems: DetailsNavigationItem[] = [];
    for (const r of rows) {
      const key = `${r.tsCode.trim()}|${r.tradeDate.trim()}`;
      if (seenNavigationKeys.has(key)) continue;
      seenNavigationKeys.add(key);
      navigationItems.push({
        tsCode: r.tsCode,
        tradeDate: r.tradeDate,
        sourcePath,
        name: r.name,
      });
    }

    const renderColGroup = () => (
      <colgroup>
        {columns.map((col) => (
          <col
            key={col.key}
            style={
              col.isFlexible
                ? { minWidth: `${col.width}px` }
                : { width: `${col.width}px` }
            }
          />
        ))}
      </colgroup>
    );

    const renderHead = (accessible: boolean) => (
      <thead aria-hidden={accessible ? undefined : true}>
        <tr>
          {columns.map((col) => {
            const isSorted = Boolean(col.sortable && sortKey === col.key);
            return (
              <th
                key={col.key}
                title={col.title}
                aria-sort={
                  accessible && col.sortable
                    ? getAriaSort(isSorted, sortDirection)
                    : undefined
                }
              >
                {col.sortable ? (
                  <TableSortButton
                    label={col.label}
                    isActive={isSorted}
                    direction={sortDirection}
                    onClick={() => toggleSort(col.key)}
                    title={
                      col.title
                        ? `${col.title}（点击切换：降序 → 升序 → 取消）`
                        : "点击切换：降序 → 升序 → 取消"
                    }
                  />
                ) : (
                  col.label
                )}
              </th>
            );
          })}
        </tr>
      </thead>
    );

    if (isMobile) {
      const mobileSortOptions: MobileSortOption<string>[] = [
        ...(hasProgressField
          ? [{ key: `field:${PROGRESS_FIELD_KEY}`, label: "推进分" }]
          : []),
        { key: "streak", label: "连续天数" },
        { key: "sameDayHitCount", label: "同日共振" },
        { key: "cyqQ", label: "主力已知" },
        { key: "cyqG", label: "成本差" },
        { key: "totalMvYi", label: "总市值" },
      ];

      return (
        <div className="triggers-mobile-list">
          <MobileSortBar
            options={mobileSortOptions}
            sortKey={sortKey}
            sortDirection={sortDirection}
            onToggle={toggleSort}
          />
          <div className="m-stock-card-list">
            {rows.map((row, index) => {
              const progressRaw = row.fields[PROGRESS_FIELD_KEY];
              const metrics: StockCardMetric[] = [
                {
                  label: "主力已知",
                  value: row.cyqQ != null ? `${row.cyqQ.toFixed(1)}%` : "--",
                },
                {
                  label: "成本差",
                  value:
                    row.cyqG != null
                      ? `${row.cyqG > 0 ? "+" : ""}${row.cyqG.toFixed(1)}%`
                      : "--",
                  tone:
                    row.cyqG != null
                      ? row.cyqG >= 0
                        ? "up"
                        : "down"
                      : "default",
                },
                {
                  label: "近端套牢",
                  value: row.cyqU != null ? `${row.cyqU.toFixed(1)}%` : "--",
                },
                {
                  label: "总市值",
                  value:
                    row.totalMvYi != null
                      ? `${row.totalMvYi.toFixed(1)}亿`
                      : "--",
                },
              ];

              return (
                <StockCard
                  key={`${row.ruleId}-${row.tsCode}`}
                  rank={index + 1}
                  title={
                    <DetailsLink
                      tsCode={row.tsCode}
                      tradeDate={row.tradeDate}
                      sourcePath={sourcePath}
                      navigationItems={navigationItems}
                      className="overview-stock-link"
                      title={`查看 ${row.name || row.tsCode} 详情`}
                    >
                      {row.name || row.tsCode}
                    </DetailsLink>
                  }
                  code={`${row.tsCode}${row.board ? ` · ${row.board}` : ""}`}
                  badges={
                    <>
                      {row.streak === 1 ? (
                        <span className="triggers-badge-first">首次</span>
                      ) : (
                        <span className="triggers-badge-streak">
                          {row.streak}天
                        </span>
                      )}
                      {row.sameDayHitCount > 1 ? (
                        <span className="triggers-badge-resonance">
                          {row.sameDayHitCount}共振
                        </span>
                      ) : null}
                    </>
                  }
                  primaryValue={
                    hasProgressField ? renderProgressBadge(progressRaw) : undefined
                  }
                  primarySub={
                    row.recentRules && row.recentRules.length > 0
                      ? `+${row.recentRules.length}前置`
                      : undefined
                  }
                  metrics={metrics}
                  footer={
                    <>
                      {showRuleCol ? (
                        <span className="m-chip m-chip-accent">
                          {row.ruleName}
                        </span>
                      ) : null}
                      {row.tags.slice(0, 2).map((t) => (
                        <span key={t} className="triggers-tag-mini">
                          {t}
                        </span>
                      ))}
                    </>
                  }
                  extra={
                    <div className="triggers-mobile-extra">
                      {row.sameDayRules.length > 0 ? (
                        <div>
                          <strong>同日命中：</strong>
                          {row.sameDayRules.join(" / ")}
                        </div>
                      ) : null}
                      {row.recentRules && row.recentRules.length > 0 ? (
                        <div>
                          <strong>近10日前置：</strong>
                          {row.recentRules.join("、")}
                        </div>
                      ) : null}
                      {extraFieldKeys.length > 0 ? (
                        <div className="triggers-mobile-extra-fields">
                          {extraFieldKeys.map((k) => (
                            <span key={k} className="m-chip">
                              {formatFieldLabel(k)}:{" "}
                              {renderExtraFieldCell(k, row.fields[k])}
                            </span>
                          ))}
                        </div>
                      ) : null}
                      <div>
                        <strong>概念：</strong>
                        <ConceptText
                          concept={row.concept}
                          coreConcept={row.coreConcept}
                          excludedConcepts={excludedConcepts}
                        />
                      </div>
                    </div>
                  }
                />
              );
            })}
          </div>
        </div>
      );
    }

    return (
      <StickyHorizontalTable
        scrollClassName="overview-table-scroll"
        scrollRef={withScrollRef ? tableWrapRef : undefined}
        stickyHeader={
          <table
            className="overview-table overview-table-pinned-stock"
            style={{ minWidth: `${tableMinWidth}px` }}
          >
            {renderColGroup()}
            {renderHead(true)}
          </table>
        }
      >
        <table
          className="overview-table overview-table-pinned-stock"
          style={{ minWidth: `${tableMinWidth}px` }}
        >
          {renderColGroup()}
          {renderHead(false)}
          <tbody>
            {rows.map((row, index) => {
              const displayConcept = formatConceptText(
                row.concept,
                excludedConcepts,
              );
              return (
                <tr key={`${row.ruleId}-${row.tsCode}`}>
                  <td>{index + 1}</td>
                  <td>
                    <DetailsLink
                      tsCode={row.tsCode}
                      tradeDate={row.tradeDate}
                      sourcePath={sourcePath}
                      navigationItems={navigationItems}
                      className="overview-stock-link overview-stock-identity-link"
                      title={`查看 ${row.name || row.tsCode} 详情`}
                    >
                      <strong>{row.name || row.tsCode}</strong>
                      <span>{row.tsCode}</span>
                    </DetailsLink>
                  </td>
                  {showRuleCol ? (
                    <td title={row.ruleName}>
                      <div className="triggers-rule-cell">
                        <span className="triggers-rule-name">{row.ruleName}</span>
                        {row.tags.map((t) => (
                          <span key={t} className="triggers-tag-mini">
                            {t}
                          </span>
                        ))}
                      </div>
                    </td>
                  ) : null}
                  {hasProgressField ? (
                    <td>{renderProgressBadge(row.fields[PROGRESS_FIELD_KEY])}</td>
                  ) : null}
                  <td>
                    {row.streak === 1 ? (
                      <span className="triggers-badge-first">首次</span>
                    ) : (
                      <span className="triggers-badge-streak">
                        {row.streak}天
                      </span>
                    )}
                  </td>
                  <td
                    title={[
                      `同日命中: ${row.sameDayRules.join(" / ")}`,
                      row.recentRules && row.recentRules.length > 0
                        ? `近10日前置: ${row.recentRules.join(", ")}`
                        : "",
                    ]
                      .filter(Boolean)
                      .join("\n")}
                  >
                    {row.sameDayHitCount > 1 ? (
                      <span className="triggers-badge-resonance">
                        {row.sameDayHitCount}条
                      </span>
                    ) : (
                      <span className="triggers-muted">1条</span>
                    )}
                    {row.recentRules && row.recentRules.length > 0 ? (
                      <span
                        className="triggers-badge-streak"
                        style={{ marginLeft: 4 }}
                      >
                        +{row.recentRules.length}前
                      </span>
                    ) : null}
                  </td>
                  {extraFieldKeys.map((k) => (
                    <td key={k}>{renderExtraFieldCell(k, row.fields[k])}</td>
                  ))}
                  <td>
                    {row.cyqQ != null ? `${row.cyqQ.toFixed(1)}%` : "--"}
                  </td>
                  <td
                    className={
                      row.cyqG != null
                        ? row.cyqG >= 0
                          ? "overview-cell-positive"
                          : "overview-cell-negative"
                        : undefined
                    }
                  >
                    {row.cyqG != null
                      ? `${row.cyqG > 0 ? "+" : ""}${row.cyqG.toFixed(1)}%`
                      : "--"}
                  </td>
                  <td>
                    {row.cyqU != null ? `${row.cyqU.toFixed(1)}%` : "--"}
                  </td>
                  <td>
                    {row.totalMvYi != null ? row.totalMvYi.toFixed(2) : "--"}
                  </td>
                  <td>{row.board}</td>
                  <td title={displayConcept || undefined}>
                    <ConceptText
                      concept={row.concept}
                      coreConcept={row.coreConcept}
                      excludedConcepts={excludedConcepts}
                    />
                  </td>
                </tr>
              );
            })}
          </tbody>
        </table>
      </StickyHorizontalTable>
    );
  };

  return (
    <div className="overview-page">
      <section className="overview-card">
        <div className="triggers-card-head">
          <h2 className="overview-title">策略触发</h2>
          <div className="triggers-head-controls">
            <div className="triggers-view-tabs" role="tablist" aria-label="视图模式">
              <button
                type="button"
                role="tab"
                aria-selected={viewMode === "grouped"}
                className={`triggers-view-tab${viewMode === "grouped" ? " is-active" : ""}`}
                onClick={() => setViewMode("grouped")}
              >
                按策略分组
              </button>
              <button
                type="button"
                role="tab"
                aria-selected={viewMode === "flat"}
                className={`triggers-view-tab${viewMode === "flat" ? " is-active" : ""}`}
                onClick={() => setViewMode("flat")}
              >
                全部汇总
              </button>
            </div>
            {viewMode === "grouped" && groupedByRule.length > 0 ? (
              <div className="triggers-group-controls">
                <button
                  type="button"
                  className="triggers-secondary-btn"
                  onClick={() => setAllGroupsCollapsed(false)}
                >
                  全部展开
                </button>
                <button
                  type="button"
                  className="triggers-secondary-btn"
                  onClick={() => setAllGroupsCollapsed(true)}
                >
                  全部收起
                </button>
              </div>
            ) : null}
          </div>
        </div>

        <CollapsibleFilterBar
          toggleLabel="筛选条件"
          activeCount={
            activeAdvancedCount +
            (boardFilter.length > 0 ? 1 : 0) +
            (selectedTag !== "全部" ? 1 : 0) +
            (selectedRuleId !== "全部" ? 1 : 0) +
            (keyword.trim() ? 1 : 0) +
            (firstOnly ? 1 : 0) +
            (mvMinDraft.trim() || mvMaxDraft.trim() ? 1 : 0)
          }
          summaryItems={[
            `交易日 ${data?.resolvedTradeDate || tradeDate || "--"}`,
            boardFilter.length > 0
              ? formatBoardSelectionLabel(boardFilter)
              : "全板块",
            selectedTag !== "全部" ? `标签:${selectedTag}` : null,
            selectedRuleId !== "全部" ? "已选策略" : null,
            firstOnly ? "仅首触" : null,
            keyword.trim() ? `搜:${keyword.trim()}` : null,
          ]}
          actions={
            <>
              <button
                className="overview-read-btn"
                type="button"
                onClick={() => void loadData()}
                disabled={loading || !sourcePath}
              >
                {loading ? "读取中..." : "刷新"}
              </button>
              {hasCustomFilter || sortKey !== null ? (
                <button
                  type="button"
                  className="triggers-secondary-btn"
                  onClick={resetAllFilters}
                >
                  重置
                </button>
              ) : null}
            </>
          }
        >
        <div className="overview-form-grid">
          <label className="overview-field">
            <span>交易日</span>
            <TradeDateCalendarPicker
              value={tradeDate}
              availableDates={dateOptions}
              disabled={loading}
              placeholder={loading ? "加载日期中..." : "暂无触发记录"}
              ariaLabel="交易日"
              onChange={(nextDate) => setTradeDate(nextDate)}
            />
          </label>

          <label className="overview-field">
            <span>板块筛选</span>
            <BoardMultiSelect
              selectedBoards={boardFilter}
              onChange={setBoardFilter}
              excludeStBoard={excludeStBoard}
              ariaLabel="板块筛选"
            />
          </label>

          <label className="overview-field">
            <span>策略标签</span>
            <select
              value={selectedTag}
              onChange={(e) => setSelectedTag(e.target.value)}
            >
              <option value="全部">全部标签</option>
              {allTags.map((t) => (
                <option key={t} value={t}>
                  {t}
                </option>
              ))}
            </select>
          </label>

          <label className="overview-field">
            <span>触发策略</span>
            <select
              value={selectedRuleId}
              onChange={(e) => setSelectedRuleId(e.target.value)}
            >
              <option value="全部">全部策略</option>
              {(data?.rulesMeta ?? []).map((m) => (
                <option key={m.ruleId} value={m.ruleId}>
                  {m.ruleName} ({m.hitCount})
                </option>
              ))}
            </select>
          </label>

          <label className="overview-field">
            <span>关键词搜索</span>
            <input
              type="text"
              placeholder="代码 / 名称 / 概念 / 策略"
              value={keyword}
              onChange={(e) => setKeyword(e.target.value)}
            />
          </label>

          {hasProgressField ? (
            <label className="overview-field">
              <span>推进分最小</span>
              <input
                type="number"
                step={1}
                placeholder="留空=不限"
                value={minProgressDraft}
                onChange={(e) => setMinProgressDraft(e.target.value)}
              />
            </label>
          ) : null}

          <label className="overview-field">
            <span>总市值最小(亿)</span>
            <input
              type="number"
              step={0.01}
              placeholder="留空=不限"
              value={mvMinDraft}
              onChange={(e) => setMvMinDraft(e.target.value)}
            />
          </label>

          <label className="overview-field">
            <span>总市值最大(亿)</span>
            <input
              type="number"
              step={0.01}
              placeholder="留空=不限"
              value={mvMaxDraft}
              onChange={(e) => setMvMaxDraft(e.target.value)}
            />
          </label>
        </div>

        <div className="overview-actions">
          <label className="triggers-check">
            <input
              type="checkbox"
              checked={firstOnly}
              onChange={(e) => setFirstOnly(e.target.checked)}
            />
            仅首触
          </label>

          <button
            type="button"
            className={`triggers-secondary-btn${showMoreFilters || activeAdvancedCount > 0 ? " is-highlighted" : ""}`}
            onClick={() => setShowMoreFilters((prev) => !prev)}
          >
            高级筹码/共振筛选{activeAdvancedCount > 0 ? ` (${activeAdvancedCount})` : ""}
          </button>

          <span className="triggers-global-hint">
            {excludeStBoard ? "已按全局设置排除 ST" : "未开启全局排除 ST"}
            {sortKey ? " · 表头排序已激活" : ""}
          </span>
        </div>

        {showMoreFilters ? (
          <div className="triggers-advanced-grid">
            <label className="overview-field">
              <span>最少同日共振(条)</span>
              <input
                type="number"
                min={1}
                step={1}
                placeholder="如 2"
                value={minHitCountDraft}
                onChange={(e) => setMinHitCountDraft(e.target.value)}
              />
            </label>

            <label className="overview-field">
              <span>主力已知量 最小(%)</span>
              <input
                type="number"
                step={0.1}
                placeholder="留空=不限"
                value={cyqQMinDraft}
                onChange={(e) => setCyqQMinDraft(e.target.value)}
              />
            </label>

            <label className="overview-field">
              <span>主力已知量 最大(%)</span>
              <input
                type="number"
                step={0.1}
                placeholder="留空=不限"
                value={cyqQMaxDraft}
                onChange={(e) => setCyqQMaxDraft(e.target.value)}
              />
            </label>

            <label className="overview-field">
              <span>主力成本差 最小(%)</span>
              <input
                type="number"
                step={0.1}
                placeholder="留空=不限"
                value={cyqGMinDraft}
                onChange={(e) => setCyqGMinDraft(e.target.value)}
              />
            </label>

            <label className="overview-field">
              <span>主力成本差 最大(%)</span>
              <input
                type="number"
                step={0.1}
                placeholder="留空=不限"
                value={cyqGMaxDraft}
                onChange={(e) => setCyqGMaxDraft(e.target.value)}
              />
            </label>

            <label className="overview-field">
              <span>上方成本负担 最小(%)</span>
              <input
                type="number"
                step={0.1}
                placeholder="留空=不限"
                value={cyqUMinDraft}
                onChange={(e) => setCyqUMinDraft(e.target.value)}
              />
            </label>

            <label className="overview-field">
              <span>上方成本负担 最大(%)</span>
              <input
                type="number"
                step={0.1}
                placeholder="留空=不限"
                value={cyqUMaxDraft}
                onChange={(e) => setCyqUMaxDraft(e.target.value)}
              />
            </label>

            {fieldKeys.length > 0 ? (
              <div className="overview-field triggers-field-filter-group">
                <span>自定义字段筛选</span>
                <div className="triggers-field-filter-controls">
                  <select
                    value={fieldFilterKey}
                    onChange={(e) => setFieldFilterKey(e.target.value)}
                  >
                    <option value="">不限字段</option>
                    {fieldKeys.map((k) => (
                      <option key={k} value={k}>
                        {formatFieldLabel(k)}
                      </option>
                    ))}
                  </select>
                  {fieldFilterKey ? (
                    <>
                      <select
                        value={fieldFilterOp}
                        onChange={(e) =>
                          setFieldFilterOp(e.target.value as FieldOp)
                        }
                      >
                        <option value="gte">&gt;=</option>
                        <option value="eq">=</option>
                        <option value="lte">&lt;=</option>
                        <option value="true">为真</option>
                        <option value="false">为假</option>
                      </select>
                      {fieldFilterOp !== "true" &&
                      fieldFilterOp !== "false" ? (
                        <input
                          type="number"
                          step="any"
                          placeholder="数值"
                          value={fieldFilterValDraft}
                          onChange={(e) =>
                            setFieldFilterValDraft(e.target.value)
                          }
                        />
                      ) : null}
                    </>
                  ) : null}
                </div>
              </div>
            ) : null}
          </div>
        ) : null}
        </CollapsibleFilterBar>

        {error ? <div className="overview-error">{error}</div> : null}
      </section>

      <section className="overview-card">
        <div className="overview-summary-grid">
          <div className="overview-summary-item">
            <span>交易日</span>
            <strong>{data?.resolvedTradeDate || tradeDate || "--"}</strong>
          </div>
          <div className="overview-summary-item">
            <span>筛选后 / 当日总触发</span>
            <strong>
              {summary.filteredRows}
              {summary.filteredRows !== summary.totalRows
                ? ` / ${summary.totalRows}`
                : ""}
            </strong>
          </div>
          <div className="overview-summary-item">
            <span>触发个股</span>
            <strong>{summary.uniqueStocks}</strong>
          </div>
          <div className="overview-summary-item">
            <span>命中策略</span>
            <strong>{summary.uniqueRules}</strong>
          </div>
          <div className="overview-summary-item">
            <span>{hasProgressField ? "推进分 ≥ 70" : "首次触发"}</span>
            <strong>
              {hasProgressField ? summary.highProgressCount : summary.firstCount}
            </strong>
          </div>
          <div className="overview-summary-item">
            <span>同日共振股</span>
            <strong>{summary.resonantStocks}</strong>
          </div>
        </div>

        {groupStats.concept.length > 0 || groupStats.industry.length > 0 ? (() => {
          const activeStats = groupStats[groupStatMode];
          const previewLimit = isMobile ? 8 : 18;
          const visibleStats = showAllGroupStats
            ? activeStats
            : activeStats.slice(0, previewLimit);
          const maxStockCount = activeStats[0]?.stockCount || 1;
          return (
            <div className="triggers-group-stat-box">
              <div className="triggers-group-stat-head">
                <div className="triggers-group-stat-tabs" role="tablist" aria-label="概念行业统计维度">
                  <button
                    type="button"
                    role="tab"
                    aria-selected={groupStatMode === "concept"}
                    className={`triggers-group-stat-tab${groupStatMode === "concept" ? " is-active" : ""}`}
                    onClick={() => {
                      setGroupStatMode("concept");
                      setShowAllGroupStats(false);
                    }}
                  >
                    概念统计 ({groupStats.concept.length})
                  </button>
                  <button
                    type="button"
                    role="tab"
                    aria-selected={groupStatMode === "industry"}
                    className={`triggers-group-stat-tab${groupStatMode === "industry" ? " is-active" : ""}`}
                    onClick={() => {
                      setGroupStatMode("industry");
                      setShowAllGroupStats(false);
                    }}
                  >
                    行业统计 ({groupStats.industry.length})
                  </button>
                </div>
                {selectedGroupStat ? (
                  <button
                    type="button"
                    className="triggers-group-stat-clear"
                    onClick={() => setSelectedGroupStat(null)}
                  >
                    已筛：{selectedGroupStat.kind === "concept" ? "概念" : "行业"} ·{" "}
                    {selectedGroupStat.name} ×
                  </button>
                ) : null}
              </div>

              <div className="triggers-group-stat-chips">
                {visibleStats.map((item, idx) => {
                  const isSelected =
                    selectedGroupStat?.kind === groupStatMode &&
                    selectedGroupStat.name === item.name;
                  const pct = Math.max(8, Math.round((item.stockCount / maxStockCount) * 100));
                  return (
                    <button
                      key={item.name}
                      type="button"
                      className={`triggers-group-stat-chip${isSelected ? " is-selected" : ""}`}
                      title={`${item.name}：${item.stockCount} 只触发股（共 ${item.hitCount} 条触发），点击筛选`}
                      onClick={() =>
                        setSelectedGroupStat((prev) =>
                          prev?.kind === groupStatMode && prev.name === item.name
                            ? null
                            : { kind: groupStatMode, name: item.name },
                        )
                      }
                    >
                      <span
                        className="triggers-group-stat-bar"
                        style={{ width: `${pct}%` }}
                        aria-hidden="true"
                      />
                      <span className="triggers-group-stat-rank">{idx + 1}</span>
                      <span className="triggers-group-stat-name">{item.name}</span>
                      <span className="triggers-group-stat-count">
                        {item.stockCount}
                      </span>
                    </button>
                  );
                })}
              </div>

              {activeStats.length > previewLimit ? (
                <button
                  type="button"
                  className="triggers-group-stat-more"
                  onClick={() => setShowAllGroupStats((prev) => !prev)}
                >
                  {showAllGroupStats
                    ? "收起列表"
                    : `展开全部 ${activeStats.length} 项`}
                </button>
              ) : null}
            </div>
          );
        })() : null}
      </section>

      {!loading && sortedRows.length === 0 && !error ? (
        <section className="overview-card">
          <div className="overview-empty">
            {(data?.rows.length ?? 0) === 0
              ? "当前交易日暂无策略触发记录。请先在「下载/计算」中运行机会触发计算，或切换其他交易日。"
              : "当前筛选条件下暂无匹配记录，可点「重置筛选」恢复默认视图。"}
          </div>
        </section>
      ) : null}

      {sortedRows.length > 0 && viewMode === "flat" ? (
        <section className="overview-card">
          <h3 className="overview-subtitle">触发列表</h3>
          {renderTable(sortedRows, true, true)}
        </section>
      ) : null}

      {sortedRows.length > 0 && viewMode === "grouped" ? (
        <div className="triggers-groups">
          {groupedByRule.map(([ruleId, bucket]) => {
            const isCollapsed = collapsedRules[ruleId] !== false;
            return (
              <section key={ruleId} className="overview-card">
                <button
                  type="button"
                  className="triggers-group-head"
                  onClick={() => toggleGroupCollapsed(ruleId)}
                  aria-expanded={!isCollapsed}
                >
                  <div className="triggers-group-title">
                    <span className="triggers-group-arrow">
                      {isCollapsed ? "▸" : "▾"}
                    </span>
                    <h3 className="overview-subtitle">{bucket.ruleName}</h3>
                    {bucket.tags.map((t) => (
                      <span key={t} className="triggers-tag-pill">
                        {t}
                      </span>
                    ))}
                  </div>
                  <div className="triggers-group-stats">
                    {bucket.maxProgress !== null ? (
                      <span>
                        最高 <strong>{Math.round(bucket.maxProgress)}</strong> /
                        中位{" "}
                        <strong>{Math.round(bucket.medianProgress ?? 0)}</strong>
                      </span>
                    ) : null}
                    <span className="overview-scene-tab-count">
                      {bucket.rows.length} 只
                    </span>
                  </div>
                </button>
                {!isCollapsed ? (
                  <div className="triggers-group-body">
                    {renderTable(bucket.rows, false)}
                  </div>
                ) : null}
              </section>
            );
          })}
        </div>
      ) : null}
    </div>
  );
}
