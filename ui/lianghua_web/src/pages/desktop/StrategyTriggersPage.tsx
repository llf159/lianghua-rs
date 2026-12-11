import { useCallback, useEffect, useMemo, useState } from "react";
import { ensureManagedSourcePath } from "../../apis/managedSource";
import {
  getStrategyTriggerOverviewPage,
  type StrategyTriggerOverviewPageData,
  type StrategyTriggerViewRow,
  type TriggerFieldValue,
} from "../../apis/strategyTriggers";
import {
  formatConceptText,
  useConceptExclusions,
} from "../../shared/conceptExclusions";
import DetailsLink from "../../shared/DetailsLink";
import type { DetailsNavigationItem } from "../../shared/detailsLinkState";
import { readStoredSourcePath } from "../../shared/storage";
import { STOCK_PICK_BOARD_OPTIONS } from "../../shared/stockPickShared";
import "./css/StrategyTriggersPage.css";

type ViewMode = "flat" | "grouped";
type FieldOp = "gte" | "eq" | "lte" | "true" | "false";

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
  if (num === null) return <span className="triggers-muted">-</span>;
  const tone =
    num >= 70 ? "is-high" : num >= 40 ? "is-mid" : num > 0 ? "is-low" : "is-zero";
  return (
    <span className={`triggers-progress-pill ${tone}`}>
      {Math.round(num)}
    </span>
  );
}

function renderExtraFieldCell(key: string, val: TriggerFieldValue | undefined) {
  if (val === undefined || val === null) return "-";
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
    <span className={val > 0 ? "triggers-val-pos" : "triggers-val-neg"}>
      {text}
    </span>
  );
}

export default function StrategyTriggersPage() {
  const [sourcePath, setSourcePath] = useState(() => readStoredSourcePath());
  const [tradeDate, setTradeDate] = useState("");
  const [data, setData] = useState<StrategyTriggerOverviewPageData | null>(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);

  const [viewMode, setViewMode] = useState<ViewMode>("flat");
  const [showMoreFilters, setShowMoreFilters] = useState(false);

  // 统一前端即时筛选状态（数值全部用字符串草稿，清空不回填 0）
  const [keyword, setKeyword] = useState("");
  const [selectedTag, setSelectedTag] = useState("全部");
  const [selectedRuleId, setSelectedRuleId] = useState("全部");
  const [minProgressDraft, setMinProgressDraft] = useState("");
  const [firstOnly, setFirstOnly] = useState(false);
  const [excludeSt, setExcludeSt] = useState(true);

  // 更多筛选（折叠区）
  const [board, setBoard] = useState("全部");
  const [mvMinDraft, setMvMinDraft] = useState("");
  const [mvMaxDraft, setMvMaxDraft] = useState("");
  const [minHitCountDraft, setMinHitCountDraft] = useState("");
  const [cyqQMinDraft, setCyqQMinDraft] = useState("");
  const [cyqQMaxDraft, setCyqQMaxDraft] = useState("");
  const [cyqGMinDraft, setCyqGMinDraft] = useState("");
  const [cyqGMaxDraft, setCyqGMaxDraft] = useState("");
  const [cyqUMinDraft, setCyqUMinDraft] = useState("");
  const [cyqUMaxDraft, setCyqUMaxDraft] = useState("");
  const [fieldFilterKey, setFieldFilterKey] = useState("");
  const [fieldFilterOp, setFieldFilterOp] = useState<FieldOp>("gte");
  const [fieldFilterValDraft, setFieldFilterValDraft] = useState("");

  const [sortKey, setSortKey] = useState<string>("field:progress");
  const [sortDesc, setSortDesc] = useState(true);
  const [collapsedRules, setCollapsedRules] = useState<Record<string, boolean>>(
    {},
  );

  const { excludedConcepts } = useConceptExclusions();

  useEffect(() => {
    void ensureManagedSourcePath().then((p) => {
      if (p) setSourcePath(p);
    });
  }, []);

  const loadData = useCallback(async () => {
    const trimmed = sourcePath.trim();
    if (!trimmed) return;
    setLoading(true);
    setError(null);
    try {
      const res = await getStrategyTriggerOverviewPage({
        sourcePath: trimmed,
        tradeDate: tradeDate || undefined,
      });
      setData(res);
      if (!tradeDate && res.resolvedTradeDate) {
        setTradeDate(res.resolvedTradeDate);
      }
      if (!res.fieldKeys.includes(PROGRESS_FIELD_KEY)) {
        setSortKey((prev) =>
          prev === `field:${PROGRESS_FIELD_KEY}` ? "sameDayHitCount" : prev,
        );
      }
    } catch (err) {
      setError(String(err));
    } finally {
      setLoading(false);
    }
  }, [sourcePath, tradeDate]);

  useEffect(() => {
    void loadData();
  }, [loadData]);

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
    if (board !== "全部") count += 1;
    if (mvMinDraft.trim() || mvMaxDraft.trim()) count += 1;
    if (minHitCountDraft.trim()) count += 1;
    if (cyqQMinDraft.trim() || cyqQMaxDraft.trim()) count += 1;
    if (cyqGMinDraft.trim() || cyqGMaxDraft.trim()) count += 1;
    if (cyqUMinDraft.trim() || cyqUMaxDraft.trim()) count += 1;
    if (fieldFilterKey) count += 1;
    return count;
  }, [
    board,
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
  ]);

  const hasAnyFilter = Boolean(
    keyword.trim() ||
      selectedTag !== "全部" ||
      selectedRuleId !== "全部" ||
      minProgressDraft.trim() ||
      firstOnly ||
      excludeSt ||
      activeAdvancedCount > 0,
  );

  const resetAllFilters = () => {
    setKeyword("");
    setSelectedTag("全部");
    setSelectedRuleId("全部");
    setMinProgressDraft("");
    setFirstOnly(false);
    setExcludeSt(false);
    setBoard("全部");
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
  };

  const filteredRows = useMemo(() => {
    const rows = data?.rows ?? [];
    const minProg = parseOptionalNumber(minProgressDraft);
    const minHit = parseOptionalNumber(minHitCountDraft);
    const kw = keyword.trim().toLowerCase();

    const filtered = rows.filter((row) => {
      if (excludeSt && row.board === "ST") return false;
      if (board !== "全部" && row.board !== board) return false;
      if (!matchRange(row.totalMvYi, mvMinDraft, mvMaxDraft)) return false;
      if (selectedTag !== "全部" && !row.tags.includes(selectedTag))
        return false;
      if (selectedRuleId !== "全部" && row.ruleId !== selectedRuleId)
        return false;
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
          `${row.tsCode} ${row.name} ${row.concept} ${row.ruleName}`.toLowerCase();
        if (!hay.includes(kw)) return false;
      }
      return true;
    });

    const getSortVal = (row: StrategyTriggerViewRow): number | string | null => {
      if (sortKey.startsWith("field:")) {
        return toNumericVal(row.fields[sortKey.slice(6)]);
      }
      switch (sortKey) {
        case "streak":
          return row.streak;
        case "sameDayHitCount":
          return row.sameDayHitCount;
        case "cyqQ":
          return row.cyqQ ?? null;
        case "cyqG":
          return row.cyqG ?? null;
        case "cyqU":
          return row.cyqU ?? null;
        case "totalMvYi":
          return row.totalMvYi ?? null;
        case "tsCode":
          return row.tsCode;
        case "ruleName":
          return row.ruleName;
        default:
          return toNumericVal(row.fields[PROGRESS_FIELD_KEY]);
      }
    };

    return [...filtered].sort((a, b) => {
      const va = getSortVal(a);
      const vb = getSortVal(b);
      if (va === null && vb === null) return a.tsCode.localeCompare(b.tsCode);
      if (va === null) return 1;
      if (vb === null) return -1;
      const cmp =
        typeof va === "string" && typeof vb === "string"
          ? va.localeCompare(vb)
          : Number(va) - Number(vb);
      if (cmp !== 0) return sortDesc ? -cmp : cmp;
      if (a.sameDayHitCount !== b.sameDayHitCount) {
        return b.sameDayHitCount - a.sameDayHitCount;
      }
      return a.tsCode.localeCompare(b.tsCode);
    });
  }, [
    data,
    excludeSt,
    board,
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
    sortKey,
    sortDesc,
  ]);

  const summary = useMemo(() => {
    const stocks = new Set<string>();
    const rules = new Set<string>();
    const resonantStocks = new Set<string>();
    let firstCount = 0;
    let highProgressCount = 0;
    for (const row of filteredRows) {
      stocks.add(row.tsCode);
      rules.add(row.ruleId);
      if (row.streak === 1) firstCount += 1;
      if (row.sameDayHitCount >= 2) resonantStocks.add(row.tsCode);
      const prog = toNumericVal(row.fields[PROGRESS_FIELD_KEY]);
      if (prog !== null && prog >= 70) highProgressCount += 1;
    }
    return {
      totalRows: data?.rows.length ?? 0,
      filteredRows: filteredRows.length,
      uniqueStocks: stocks.size,
      uniqueRules: rules.size,
      firstCount,
      resonantStocks: resonantStocks.size,
      highProgressCount,
    };
  }, [data, filteredRows]);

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
    for (const row of filteredRows) {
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
      const pa = a[1].maxProgress ?? -1;
      const pb = b[1].maxProgress ?? -1;
      if (pa !== pb) return pb - pa;
      return a[1].rows.length - b[1].rows.length;
    });
  }, [filteredRows]);

  const handleHeaderSort = (key: string) => {
    if (sortKey === key) {
      setSortDesc((prev) => !prev);
    } else {
      setSortKey(key);
      setSortDesc(true);
    }
  };

  const sortIndicator = (key: string) =>
    sortKey === key ? (sortDesc ? " ↓" : " ↑") : "";

  const toggleGroupCollapsed = (ruleId: string) => {
    setCollapsedRules((prev) => ({ ...prev, [ruleId]: !prev[ruleId] }));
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
  ) => {
    const navigationItems: DetailsNavigationItem[] = rows.map((r) => ({
      tsCode: r.tsCode,
      tradeDate: r.tradeDate,
      sourcePath,
      name: r.name,
    }));

    return (
      <div className="triggers-table-wrap">
        <table className="triggers-table">
          <thead>
            <tr>
              <th className="triggers-col-rank num">#</th>
              <th
                className={`triggers-col-stock is-sortable${sortKey === "tsCode" ? " is-sorted" : ""}`}
                onClick={() => handleHeaderSort("tsCode")}
              >
                股票{sortIndicator("tsCode")}
              </th>
              {showRuleCol && (
                <th
                  className={`is-sortable${sortKey === "ruleName" ? " is-sorted" : ""}`}
                  onClick={() => handleHeaderSort("ruleName")}
                >
                  触发策略{sortIndicator("ruleName")}
                </th>
              )}
              {hasProgressField && (
                <th
                  className={`is-sortable num${sortKey === `field:${PROGRESS_FIELD_KEY}` ? " is-sorted" : ""}`}
                  onClick={() => handleHeaderSort(`field:${PROGRESS_FIELD_KEY}`)}
                  title="策略内归一化推进分 (0~100)"
                >
                  推进分{sortIndicator(`field:${PROGRESS_FIELD_KEY}`)}
                </th>
              )}
              <th
                className={`is-sortable${sortKey === "streak" ? " is-sorted" : ""}`}
                onClick={() => handleHeaderSort("streak")}
              >
                连触{sortIndicator("streak")}
              </th>
              <th
                className={`is-sortable${sortKey === "sameDayHitCount" ? " is-sorted" : ""}`}
                onClick={() => handleHeaderSort("sameDayHitCount")}
              >
                共振{sortIndicator("sameDayHitCount")}
              </th>
              {extraFieldKeys.map((k) => (
                <th
                  key={k}
                  className={`is-sortable num${sortKey === `field:${k}` ? " is-sorted" : ""}`}
                  onClick={() => handleHeaderSort(`field:${k}`)}
                  title={k}
                >
                  {formatFieldLabel(k)}
                  {sortIndicator(`field:${k}`)}
                </th>
              ))}
              <th
                className={`is-sortable num${sortKey === "cyqQ" ? " is-sorted" : ""}`}
                onClick={() => handleHeaderSort("cyqQ")}
                title="主力已知量 CYQ_Q (%)"
              >
                CYQ_Q{sortIndicator("cyqQ")}
              </th>
              <th
                className={`is-sortable num${sortKey === "cyqG" ? " is-sorted" : ""}`}
                onClick={() => handleHeaderSort("cyqG")}
                title="现价相对主力成本差 CYQ_G (%)"
              >
                CYQ_G{sortIndicator("cyqG")}
              </th>
              <th
                className={`is-sortable num${sortKey === "cyqU" ? " is-sorted" : ""}`}
                onClick={() => handleHeaderSort("cyqU")}
                title="上方套牢成本负担 CYQ_U (%)"
              >
                CYQ_U{sortIndicator("cyqU")}
              </th>
              <th
                className={`is-sortable num${sortKey === "totalMvYi" ? " is-sorted" : ""}`}
                onClick={() => handleHeaderSort("totalMvYi")}
              >
                市值(亿){sortIndicator("totalMvYi")}
              </th>
              <th>板块</th>
              <th>概念</th>
            </tr>
          </thead>
          <tbody>
            {rows.map((row, index) => {
              const displayConcept = formatConceptText(
                row.concept,
                excludedConcepts,
              );
              return (
                <tr key={`${row.ruleId}-${row.tsCode}`}>
                  <td className="triggers-col-rank num">{index + 1}</td>
                  <td className="triggers-col-stock">
                    <DetailsLink
                      tsCode={row.tsCode}
                      tradeDate={row.tradeDate}
                      sourcePath={sourcePath}
                      navigationItems={navigationItems}
                      className="triggers-stock-link"
                    >
                      <span className="triggers-stock-name">
                        {row.name || "-"}
                      </span>
                      <span className="triggers-stock-code">{row.tsCode}</span>
                    </DetailsLink>
                  </td>
                  {showRuleCol && (
                    <td>
                      <div className="triggers-rule-cell">
                        <span>{row.ruleName}</span>
                        {row.tags.map((t) => (
                          <span key={t} className="triggers-tag-mini">
                            {t}
                          </span>
                        ))}
                      </div>
                    </td>
                  )}
                  {hasProgressField && (
                    <td className="num">
                      {renderProgressBadge(row.fields[PROGRESS_FIELD_KEY])}
                    </td>
                  )}
                  <td>
                    {row.streak === 1 ? (
                      <span className="triggers-badge-first">首次</span>
                    ) : (
                      <span className="triggers-badge-streak">
                        {row.streak}天
                      </span>
                    )}
                  </td>
                  <td title={row.sameDayRules.join(" / ")}>
                    {row.sameDayHitCount > 1 ? (
                      <span className="triggers-badge-resonance">
                        {row.sameDayHitCount}条
                      </span>
                    ) : (
                      <span className="triggers-muted">1条</span>
                    )}
                  </td>
                  {extraFieldKeys.map((k) => (
                    <td key={k} className="num">
                      {renderExtraFieldCell(k, row.fields[k])}
                    </td>
                  ))}
                  <td className="num">
                    {row.cyqQ != null ? `${row.cyqQ.toFixed(1)}%` : "-"}
                  </td>
                  <td
                    className={`num ${
                      row.cyqG != null
                        ? row.cyqG >= 0
                          ? "triggers-val-pos"
                          : "triggers-val-neg"
                        : ""
                    }`}
                  >
                    {row.cyqG != null
                      ? `${row.cyqG > 0 ? "+" : ""}${row.cyqG.toFixed(1)}%`
                      : "-"}
                  </td>
                  <td className="num">
                    {row.cyqU != null ? `${row.cyqU.toFixed(1)}%` : "-"}
                  </td>
                  <td className="num">
                    {row.totalMvYi != null ? row.totalMvYi.toFixed(1) : "-"}
                  </td>
                  <td>{row.board}</td>
                  <td
                    className="triggers-concept-cell"
                    title={displayConcept || undefined}
                  >
                    {displayConcept || "-"}
                  </td>
                </tr>
              );
            })}
          </tbody>
        </table>
      </div>
    );
  };

  return (
    <div className="triggers-page">
      <section className="triggers-card">
        <div className="triggers-topbar">
          <div className="triggers-topbar-left">
            <h2>策略触发</h2>
            <select
              className="triggers-select"
              value={tradeDate}
              onChange={(e) => setTradeDate(e.target.value)}
              aria-label="交易日"
            >
              {(data?.tradeDateOptions ?? []).map((d) => (
                <option key={d} value={d}>
                  {d}
                </option>
              ))}
            </select>
            <button
              type="button"
              className="triggers-btn"
              onClick={() => void loadData()}
              disabled={loading}
            >
              {loading ? "加载中..." : "刷新"}
            </button>
          </div>

          <div className="triggers-topbar-right">
            <div className="triggers-metrics-inline">
              <span>
                显示 <strong>{summary.filteredRows}</strong>
                {summary.filteredRows !== summary.totalRows
                  ? `/${summary.totalRows}`
                  : ""}
              </span>
              <span>
                个股 <strong>{summary.uniqueStocks}</strong>
              </span>
              <span>
                策略 <strong>{summary.uniqueRules}</strong>
              </span>
              {hasProgressField && (
                <span>
                  ≥70分{" "}
                  <strong className="is-accent">
                    {summary.highProgressCount}
                  </strong>
                </span>
              )}
              <span>
                首触 <strong>{summary.firstCount}</strong>
              </span>
              <span>
                共振{" "}
                <strong className="is-accent">{summary.resonantStocks}</strong>
              </span>
            </div>

            <div className="triggers-tabs">
              <button
                type="button"
                className={`triggers-tab${viewMode === "flat" ? " is-active" : ""}`}
                onClick={() => setViewMode("flat")}
              >
                推进排序
              </button>
              <button
                type="button"
                className={`triggers-tab${viewMode === "grouped" ? " is-active" : ""}`}
                onClick={() => setViewMode("grouped")}
              >
                按策略分组
              </button>
            </div>
            {viewMode === "grouped" && groupedByRule.length > 0 && (
              <div className="triggers-group-controls">
                <button
                  type="button"
                  className="triggers-btn"
                  onClick={() => setAllGroupsCollapsed(false)}
                >
                  展开
                </button>
                <button
                  type="button"
                  className="triggers-btn"
                  onClick={() => setAllGroupsCollapsed(true)}
                >
                  收起
                </button>
              </div>
            )}
          </div>
        </div>

        <div className="triggers-toolbar">
          <input
            className="triggers-input triggers-search-input"
            placeholder="搜索代码 / 名称 / 概念 / 策略..."
            value={keyword}
            onChange={(e) => setKeyword(e.target.value)}
          />
          <select
            className="triggers-select"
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
          <select
            className="triggers-select"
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
          {hasProgressField && (
            <label className="triggers-inline-field">
              <span>推进分≥</span>
              <input
                className="triggers-input triggers-input-xs"
                placeholder="如 60"
                value={minProgressDraft}
                onChange={(e) => setMinProgressDraft(e.target.value)}
              />
            </label>
          )}
          <label className="triggers-check">
            <input
              type="checkbox"
              checked={firstOnly}
              onChange={(e) => setFirstOnly(e.target.checked)}
            />
            仅首触
          </label>
          <label className="triggers-check">
            <input
              type="checkbox"
              checked={excludeSt}
              onChange={(e) => setExcludeSt(e.target.checked)}
            />
            排 ST
          </label>
          <button
            type="button"
            className={`triggers-btn${showMoreFilters || activeAdvancedCount > 0 ? " is-highlighted" : ""}`}
            onClick={() => setShowMoreFilters((prev) => !prev)}
          >
            更多筛选
            {activeAdvancedCount > 0 ? ` (${activeAdvancedCount})` : ""}
          </button>
          {hasAnyFilter && (
            <button
              type="button"
              className="triggers-btn triggers-btn-ghost"
              onClick={resetAllFilters}
            >
              重置
            </button>
          )}
        </div>

        {showMoreFilters && (
          <div className="triggers-drawer">
            <div className="triggers-drawer-row">
              <label className="triggers-inline-field">
                <span>板块</span>
                <select
                  className="triggers-select"
                  value={board}
                  onChange={(e) => setBoard(e.target.value)}
                >
                  {STOCK_PICK_BOARD_OPTIONS.map((opt) => (
                    <option key={opt} value={opt}>
                      {opt}
                    </option>
                  ))}
                </select>
              </label>
              <label className="triggers-inline-field">
                <span>市值(亿)</span>
                <input
                  className="triggers-input triggers-input-xs"
                  placeholder="最小"
                  value={mvMinDraft}
                  onChange={(e) => setMvMinDraft(e.target.value)}
                />
                <span>~</span>
                <input
                  className="triggers-input triggers-input-xs"
                  placeholder="最大"
                  value={mvMaxDraft}
                  onChange={(e) => setMvMaxDraft(e.target.value)}
                />
              </label>
              <label className="triggers-inline-field">
                <span>最少共振</span>
                <input
                  className="triggers-input triggers-input-xs"
                  placeholder="如 2"
                  value={minHitCountDraft}
                  onChange={(e) => setMinHitCountDraft(e.target.value)}
                />
              </label>
              {fieldKeys.length > 0 && (
                <div className="triggers-inline-field">
                  <select
                    className="triggers-select"
                    value={fieldFilterKey}
                    onChange={(e) => setFieldFilterKey(e.target.value)}
                  >
                    <option value="">自定义列...</option>
                    {fieldKeys.map((k) => (
                      <option key={k} value={k}>
                        {formatFieldLabel(k)}
                      </option>
                    ))}
                  </select>
                  {fieldFilterKey && (
                    <>
                      <select
                        className="triggers-select"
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
                        fieldFilterOp !== "false" && (
                          <input
                            className="triggers-input triggers-input-xs"
                            placeholder="数值"
                            value={fieldFilterValDraft}
                            onChange={(e) =>
                              setFieldFilterValDraft(e.target.value)
                            }
                          />
                        )}
                    </>
                  )}
                </div>
              )}
            </div>

            <div className="triggers-drawer-row">
              <label className="triggers-inline-field">
                <span>CYQ_Q(%)</span>
                <input
                  className="triggers-input triggers-input-xs"
                  placeholder="最小"
                  value={cyqQMinDraft}
                  onChange={(e) => setCyqQMinDraft(e.target.value)}
                />
                <span>~</span>
                <input
                  className="triggers-input triggers-input-xs"
                  placeholder="最大"
                  value={cyqQMaxDraft}
                  onChange={(e) => setCyqQMaxDraft(e.target.value)}
                />
              </label>
              <label className="triggers-inline-field">
                <span>CYQ_G(%)</span>
                <input
                  className="triggers-input triggers-input-xs"
                  placeholder="最小"
                  value={cyqGMinDraft}
                  onChange={(e) => setCyqGMinDraft(e.target.value)}
                />
                <span>~</span>
                <input
                  className="triggers-input triggers-input-xs"
                  placeholder="最大"
                  value={cyqGMaxDraft}
                  onChange={(e) => setCyqGMaxDraft(e.target.value)}
                />
              </label>
              <label className="triggers-inline-field">
                <span>CYQ_U(%)</span>
                <input
                  className="triggers-input triggers-input-xs"
                  placeholder="最小"
                  value={cyqUMinDraft}
                  onChange={(e) => setCyqUMinDraft(e.target.value)}
                />
                <span>~</span>
                <input
                  className="triggers-input triggers-input-xs"
                  placeholder="最大"
                  value={cyqUMaxDraft}
                  onChange={(e) => setCyqUMaxDraft(e.target.value)}
                />
              </label>
            </div>
          </div>
        )}

        {error && <div className="triggers-error">{error}</div>}
      </section>

      {!loading && filteredRows.length === 0 && !error && (
        <div className="triggers-empty">
          {(data?.rows.length ?? 0) === 0
            ? "当前交易日暂无策略触发记录。请先在「策略计算」中运行触发计算，或切换其他交易日。"
            : "当前筛选条件下暂无匹配记录，可点「重置」恢复全量视图。"}
        </div>
      )}

      {filteredRows.length > 0 && viewMode === "flat" && (
        <section className="triggers-card triggers-table-card">
          {renderTable(filteredRows, true)}
        </section>
      )}

      {filteredRows.length > 0 && viewMode === "grouped" && (
        <div className="triggers-groups">
          {groupedByRule.map(([ruleId, bucket]) => {
            const isCollapsed = Boolean(collapsedRules[ruleId]);
            return (
              <section key={ruleId} className="triggers-group-card">
                <div
                  className="triggers-group-head"
                  onClick={() => toggleGroupCollapsed(ruleId)}
                >
                  <div className="triggers-group-title">
                    <span>{isCollapsed ? "▸" : "▾"}</span>
                    <h3>{bucket.ruleName}</h3>
                    {bucket.tags.map((t) => (
                      <span key={t} className="triggers-tag-pill">
                        {t}
                      </span>
                    ))}
                  </div>
                  <div className="triggers-group-stats">
                    {bucket.maxProgress !== null && (
                      <span>
                        最高{" "}
                        <strong>{Math.round(bucket.maxProgress)}</strong> / 中位{" "}
                        <strong>
                          {Math.round(bucket.medianProgress ?? 0)}
                        </strong>
                      </span>
                    )}
                    <span className="triggers-group-count">
                      {bucket.rows.length} 只
                    </span>
                  </div>
                </div>
                {!isCollapsed && renderTable(bucket.rows, false)}
              </section>
            );
          })}
        </div>
      )}
    </div>
  );
}
