import { useCallback, useEffect, useMemo, useState } from "react";
import { ensureManagedSourcePath } from "../../apis/managedSource";
import {
  getStrategyTriggerOverviewPage,
  type StrategyTriggerOverviewPageData,
  type StrategyTriggerViewRow,
  type TriggerFieldValue,
} from "../../apis/strategyTriggers";
import DetailsLink from "../../shared/DetailsLink";
import { readStoredSourcePath } from "../../shared/storage";
import { STOCK_PICK_BOARD_OPTIONS } from "../../shared/stockPickShared";

type ViewMode = "grouped" | "flat";
type FieldOp = "gte" | "eq" | "lte" | "true" | "false";

function formatFieldVal(val: TriggerFieldValue | undefined): string {
  if (val === undefined || val === null) return "-";
  if (typeof val === "boolean") return val ? "是" : "否";
  if (Number.isInteger(val)) return String(val);
  return val.toFixed(2);
}

function toNumericVal(val: TriggerFieldValue | undefined): number | null {
  if (val === undefined || val === null) return null;
  if (typeof val === "boolean") return val ? 1 : 0;
  return Number.isFinite(val) ? val : null;
}

function matchFieldFilter(
  val: TriggerFieldValue | undefined,
  op: FieldOp,
  rawTarget: string,
): boolean {
  if (op === "true") return val === true || val === 1;
  if (op === "false") return val === false || val === 0;
  const num = toNumericVal(val);
  const target = Number(rawTarget.trim());
  if (rawTarget.trim() === "" || !Number.isFinite(target)) return true;
  if (num === null) return false;
  if (op === "gte") return num >= target;
  if (op === "lte") return num <= target;
  return num === target;
}

export default function StrategyTriggersPage() {
  const [sourcePath, setSourcePath] = useState(() => readStoredSourcePath());
  const [tradeDate, setTradeDate] = useState("");
  const [board, setBoard] = useState("全部");
  const [excludeSt, setExcludeSt] = useState(false);
  const [mvMinDraft, setMvMinDraft] = useState("");
  const [mvMaxDraft, setMvMaxDraft] = useState("");

  const [data, setData] = useState<StrategyTriggerOverviewPageData | null>(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);

  // User-controlled workbench state (zero engine opinion)
  const [viewMode, setViewMode] = useState<ViewMode>("grouped");
  const [selectedTag, setSelectedTag] = useState("全部");
  const [selectedRuleId, setSelectedRuleId] = useState("全部");
  const [firstOnly, setFirstOnly] = useState(false);
  const [minHitCountDraft, setMinHitCountDraft] = useState("");
  const [fieldFilterKey, setFieldFilterKey] = useState("");
  const [fieldFilterOp, setFieldFilterOp] = useState<FieldOp>("gte");
  const [fieldFilterValDraft, setFieldFilterValDraft] = useState("");
  const [sortKey, setSortKey] = useState<string>("sameDayHitCount");
  const [sortDesc, setSortDesc] = useState(true);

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
      const mvMin =
        mvMinDraft.trim() !== "" && Number.isFinite(Number(mvMinDraft))
          ? Number(mvMinDraft)
          : undefined;
      const mvMax =
        mvMaxDraft.trim() !== "" && Number.isFinite(Number(mvMaxDraft))
          ? Number(mvMaxDraft)
          : undefined;
      const res = await getStrategyTriggerOverviewPage({
        sourcePath: trimmed,
        tradeDate: tradeDate || undefined,
        board: board === "全部" ? undefined : board,
        excludeStBoard: excludeSt,
        totalMvMin: mvMin,
        totalMvMax: mvMax,
      });
      setData(res);
      if (!tradeDate && res.resolvedTradeDate) {
        setTradeDate(res.resolvedTradeDate);
      }
    } catch (err) {
      setError(String(err));
    } finally {
      setLoading(false);
    }
  }, [sourcePath, tradeDate, board, excludeSt, mvMinDraft, mvMaxDraft]);

  useEffect(() => {
    void loadData();
  }, [loadData]);

  const allTags = useMemo(() => {
    const set = new Set<string>();
    for (const meta of data?.rulesMeta ?? []) {
      for (const t of meta.tags) set.add(t);
    }
    return Array.from(set).sort();
  }, [data]);

  const fieldKeys = data?.fieldKeys ?? [];

  const filteredRows = useMemo(() => {
    const rows = data?.rows ?? [];
    const minHit =
      minHitCountDraft.trim() !== "" && Number.isFinite(Number(minHitCountDraft))
        ? Number(minHitCountDraft)
        : null;

    const filtered = rows.filter((row) => {
      if (selectedTag !== "全部" && !row.tags.includes(selectedTag)) return false;
      if (selectedRuleId !== "全部" && row.ruleId !== selectedRuleId) return false;
      if (firstOnly && row.streak !== 1) return false;
      if (minHit !== null && row.sameDayHitCount < minHit) return false;
      if (
        fieldFilterKey &&
        !matchFieldFilter(row.fields[fieldFilterKey], fieldFilterOp, fieldFilterValDraft)
      ) {
        return false;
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
        default:
          return row.sameDayHitCount;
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
      return a.tsCode.localeCompare(b.tsCode);
    });
  }, [
    data,
    selectedTag,
    selectedRuleId,
    firstOnly,
    minHitCountDraft,
    fieldFilterKey,
    fieldFilterOp,
    fieldFilterValDraft,
    sortKey,
    sortDesc,
  ]);

  const groupedByRule = useMemo(() => {
    const map = new Map<string, { ruleName: string; tags: string[]; rows: StrategyTriggerViewRow[] }>();
    for (const row of filteredRows) {
      let bucket = map.get(row.ruleId);
      if (!bucket) {
        bucket = { ruleName: row.ruleName, tags: row.tags, rows: [] };
        map.set(row.ruleId, bucket);
      }
      bucket.rows.push(row);
    }
    return Array.from(map.entries()).sort((a, b) => a[1].rows.length - b[1].rows.length);
  }, [filteredRows]);

  const handleHeaderSort = (key: string) => {
    if (sortKey === key) {
      setSortDesc((prev) => !prev);
    } else {
      setSortKey(key);
      setSortDesc(true);
    }
  };

  const renderTable = (rows: StrategyTriggerViewRow[], showRuleCol: boolean) => (
    <div style={{ overflowX: "auto" }}>
      <table className="overview-table" style={{ width: "100%", borderCollapse: "collapse" }}>
        <thead>
          <tr>
            <th onClick={() => handleHeaderSort("tsCode")} style={{ cursor: "pointer" }}>
              代码
            </th>
            <th>名称</th>
            <th>板块</th>
            {showRuleCol && <th>触发策略</th>}
            <th onClick={() => handleHeaderSort("streak")} style={{ cursor: "pointer" }}>
              连触天数
            </th>
            <th onClick={() => handleHeaderSort("sameDayHitCount")} style={{ cursor: "pointer" }}>
              同日共振
            </th>
            {fieldKeys.map((k) => (
              <th
                key={k}
                onClick={() => handleHeaderSort(`field:${k}`)}
                style={{ cursor: "pointer" }}
              >
                {k}
                {sortKey === `field:${k}` ? (sortDesc ? " ↓" : " ↑") : ""}
              </th>
            ))}
            <th onClick={() => handleHeaderSort("cyqQ")} style={{ cursor: "pointer" }}>
              CYQ_Q
            </th>
            <th onClick={() => handleHeaderSort("cyqG")} style={{ cursor: "pointer" }}>
              CYQ_G
            </th>
            <th onClick={() => handleHeaderSort("cyqU")} style={{ cursor: "pointer" }}>
              CYQ_U
            </th>
            <th onClick={() => handleHeaderSort("totalMvYi")} style={{ cursor: "pointer" }}>
              总市值(亿)
            </th>
            <th>概念</th>
          </tr>
        </thead>
        <tbody>
          {rows.map((row) => (
            <tr key={`${row.ruleId}-${row.tsCode}`}>
              <td>
                <DetailsLink
                  tsCode={row.tsCode}
                  tradeDate={row.tradeDate}
                  sourcePath={sourcePath}
                >
                  {row.tsCode}
                </DetailsLink>
              </td>
              <td>{row.name || "-"}</td>
              <td>{row.board}</td>
              {showRuleCol && <td>{row.ruleName}</td>}
              <td>{row.streak === 1 ? "首次(1)" : `${row.streak}天`}</td>
              <td title={row.sameDayRules.join(" / ")}>
                {row.sameDayHitCount > 1 ? `${row.sameDayHitCount}条` : "1条"}
              </td>
              {fieldKeys.map((k) => (
                <td key={k}>{formatFieldVal(row.fields[k])}</td>
              ))}
              <td>{row.cyqQ != null ? row.cyqQ.toFixed(1) : "-"}</td>
              <td>{row.cyqG != null ? row.cyqG.toFixed(1) : "-"}</td>
              <td>{row.cyqU != null ? row.cyqU.toFixed(1) : "-"}</td>
              <td>{row.totalMvYi != null ? row.totalMvYi.toFixed(1) : "-"}</td>
              <td style={{ maxWidth: 220, overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap" }}>
                {row.concept || "-"}
              </td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );

  return (
    <div className="overview-page" style={{ padding: 16 }}>
      <div style={{ display: "flex", flexWrap: "wrap", gap: 10, alignItems: "center", marginBottom: 12 }}>
        <h2 style={{ margin: 0, fontSize: 18 }}>策略触发工作台</h2>
        <select value={tradeDate} onChange={(e) => setTradeDate(e.target.value)}>
          {(data?.tradeDateOptions ?? []).map((d) => (
            <option key={d} value={d}>
              {d}
            </option>
          ))}
        </select>
        <select value={board} onChange={(e) => setBoard(e.target.value)}>
          {STOCK_PICK_BOARD_OPTIONS.map((opt) => (
            <option key={opt} value={opt}>
              {opt}
            </option>
          ))}
        </select>
        <label style={{ display: "inline-flex", alignItems: "center", gap: 4 }}>
          <input
            type="checkbox"
            checked={excludeSt}
            onChange={(e) => setExcludeSt(e.target.checked)}
          />
          排除 ST
        </label>
        <input
          placeholder="最小市值(亿)"
          value={mvMinDraft}
          onChange={(e) => setMvMinDraft(e.target.value)}
          style={{ width: 96 }}
        />
        <input
          placeholder="最大市值(亿)"
          value={mvMaxDraft}
          onChange={(e) => setMvMaxDraft(e.target.value)}
          style={{ width: 96 }}
        />
        <button type="button" onClick={() => void loadData()} disabled={loading}>
          {loading ? "加载中..." : "刷新"}
        </button>
      </div>

      <div style={{ display: "flex", flexWrap: "wrap", gap: 10, alignItems: "center", marginBottom: 14 }}>
        <select value={viewMode} onChange={(e) => setViewMode(e.target.value as ViewMode)}>
          <option value="grouped">按策略分组</option>
          <option value="flat">平铺表格</option>
        </select>
        <select value={selectedTag} onChange={(e) => setSelectedTag(e.target.value)}>
          <option value="全部">全部标签</option>
          {allTags.map((t) => (
            <option key={t} value={t}>
              {t}
            </option>
          ))}
        </select>
        <select value={selectedRuleId} onChange={(e) => setSelectedRuleId(e.target.value)}>
          <option value="全部">全部策略</option>
          {(data?.rulesMeta ?? []).map((m) => (
            <option key={m.ruleId} value={m.ruleId}>
              {m.ruleName} ({m.hitCount})
            </option>
          ))}
        </select>
        <label style={{ display: "inline-flex", alignItems: "center", gap: 4 }}>
          <input
            type="checkbox"
            checked={firstOnly}
            onChange={(e) => setFirstOnly(e.target.checked)}
          />
          仅首次触发
        </label>
        <input
          placeholder="最少共振条数"
          value={minHitCountDraft}
          onChange={(e) => setMinHitCountDraft(e.target.value)}
          style={{ width: 100 }}
        />
        {fieldKeys.length > 0 && (
          <>
            <select value={fieldFilterKey} onChange={(e) => setFieldFilterKey(e.target.value)}>
              <option value="">自定义列筛选...</option>
              {fieldKeys.map((k) => (
                <option key={k} value={k}>
                  {k}
                </option>
              ))}
            </select>
            {fieldFilterKey && (
              <>
                <select
                  value={fieldFilterOp}
                  onChange={(e) => setFieldFilterOp(e.target.value as FieldOp)}
                >
                  <option value="gte">&gt;=</option>
                  <option value="eq">=</option>
                  <option value="lte">&lt;=</option>
                  <option value="true">为真</option>
                  <option value="false">为假</option>
                </select>
                {fieldFilterOp !== "true" && fieldFilterOp !== "false" && (
                  <input
                    placeholder="数值"
                    value={fieldFilterValDraft}
                    onChange={(e) => setFieldFilterValDraft(e.target.value)}
                    style={{ width: 72 }}
                  />
                )}
              </>
            )}
          </>
        )}
        <span style={{ opacity: 0.75, fontSize: 13 }}>
          当前显示 {filteredRows.length} 条触发
        </span>
      </div>

      {error && (
        <div style={{ color: "#d93025", marginBottom: 12 }}>加载失败：{error}</div>
      )}

      {!loading && filteredRows.length === 0 ? (
        <div style={{ padding: 24, opacity: 0.7 }}>
          当前条件下暂无策略触发记录。请先在“下载/计算”页运行策略触发计算。
        </div>
      ) : viewMode === "flat" ? (
        renderTable(filteredRows, true)
      ) : (
        <div style={{ display: "flex", flexDirection: "column", gap: 18 }}>
          {groupedByRule.map(([ruleId, group]) => (
            <section key={ruleId} style={{ border: "1px solid var(--border-color, #ddd)", borderRadius: 8, padding: 12 }}>
              <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center", marginBottom: 8 }}>
                <strong>
                  {group.ruleName}{" "}
                  {group.tags.length > 0 && (
                    <span style={{ fontWeight: 400, opacity: 0.7 }}>
                      [{group.tags.join(" / ")}]
                    </span>
                  )}
                </strong>
                <span style={{ fontSize: 13, opacity: 0.8 }}>{group.rows.length} 只</span>
              </div>
              {renderTable(group.rows, false)}
            </section>
          ))}
        </div>
      )}
    </div>
  );
}
