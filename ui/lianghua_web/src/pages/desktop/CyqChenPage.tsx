import type { DetailChartHandle } from "./components/DetailChart";
import CyqChenDetailChart from "./components/CyqChenDetailChart";
import {
  useDeferredValue,
  useEffect,
  useMemo,
  useRef,
  useState,
  type WheelEvent as ReactWheelEvent,
} from "react";
import {
  getCyqChenStrategyPage,
  runCyqChenSingleStockTest,
  type CyqChenBin,
  type CyqChenSingleStockData,
  type CyqChenSnapshot,
  type CyqChenStrategyDraft,
} from "../../apis/cyqChen";
import { ensureManagedSourcePath } from "../../apis/managedSource";
import { listStockLookupRows, type StockLookupRow } from "../../apis/reader";
import DetailsLink from "../../shared/DetailsLink";
import { sanitizeCodeInput, stdTsCode } from "../../shared/stockCode";
import {
  buildStockLookupCandidates,
  findExactStockLookupMatch,
  getLookupDigits,
} from "../../shared/stockLookup";
import { readJsonStorage, writeJsonStorage } from "../../shared/storage";
import "./css/DetailsPage.css";
import "./css/CyqChenPage.css";

type SavedRun = {
  id: string;
  label: string;
  data: CyqChenSingleStockData;
};

const CYQ_CHEN_DRAFT_STORAGE_KEY = "lh_cyq_chen_test_draft_v1";
const MAX_STOCK_NAME_CANDIDATES = 12;

type CyqChenTestDraft = {
  tsCodeInput: string;
  startDateInput: string;
  endDateInput: string;
  warmupDaysInput: string;
  bucketPctInput: string;
};

function readCyqChenDraft(): CyqChenTestDraft {
  const fallback: CyqChenTestDraft = {
    tsCodeInput: "000001",
    startDateInput: "",
    endDateInput: "",
    warmupDaysInput: "120",
    bucketPctInput: "1",
  };
  const parsed = readJsonStorage<Partial<CyqChenTestDraft>>(
    typeof window === "undefined" ? null : window.localStorage,
    CYQ_CHEN_DRAFT_STORAGE_KEY,
  );
  if (!parsed) {
    return fallback;
  }

  return {
    tsCodeInput:
      typeof parsed.tsCodeInput === "string"
        ? parsed.tsCodeInput
        : fallback.tsCodeInput,
    startDateInput:
      typeof parsed.startDateInput === "string"
        ? parsed.startDateInput
        : fallback.startDateInput,
    endDateInput:
      typeof parsed.endDateInput === "string"
        ? parsed.endDateInput
        : fallback.endDateInput,
    warmupDaysInput:
      typeof parsed.warmupDaysInput === "string"
        ? parsed.warmupDaysInput
        : fallback.warmupDaysInput,
    bucketPctInput:
      typeof parsed.bucketPctInput === "string"
        ? parsed.bucketPctInput
        : fallback.bucketPctInput,
  };
}

function formatNumber(value: number | null | undefined, digits = 2) {
  if (typeof value !== "number" || !Number.isFinite(value)) {
    return "--";
  }
  return value.toFixed(digits);
}

function normalizeDateInput(value: string) {
  return value.trim().replaceAll("-", "");
}

function isFiniteNumber(value: unknown): value is number {
  return typeof value === "number" && Number.isFinite(value);
}

function formatRatioPercent(value: number | null | undefined) {
  if (!isFiniteNumber(value)) {
    return "--";
  }
  return `${(value * 100).toFixed(2)}%`;
}

function selectedSnapshotByDate(
  snapshots: CyqChenSnapshot[],
  tradeDate: string,
) {
  if (!tradeDate || snapshots.length === 0) {
    return snapshots[snapshots.length - 1] ?? null;
  }

  let latestBeforeOrEqual: CyqChenSnapshot | null = null;
  for (const snapshot of snapshots) {
    const snapshotTradeDate = snapshot.tradeDate ?? "";
    if (snapshotTradeDate === tradeDate) {
      return snapshot;
    }
    if (snapshotTradeDate <= tradeDate) {
      latestBeforeOrEqual = snapshot;
      continue;
    }
    break;
  }

  return latestBeforeOrEqual ?? snapshots[snapshots.length - 1] ?? null;
}

export default function CyqChenPage() {
  const persistedDraft = useMemo(() => readCyqChenDraft(), []);
  const [tsCodeInput, setTsCodeInput] = useState(persistedDraft.tsCodeInput);
  const [startDateInput, setStartDateInput] = useState(
    persistedDraft.startDateInput,
  );
  const [endDateInput, setEndDateInput] = useState(persistedDraft.endDateInput);
  const [warmupDaysInput, setWarmupDaysInput] = useState(
    persistedDraft.warmupDaysInput,
  );
  const [bucketPctInput, setBucketPctInput] = useState(
    persistedDraft.bucketPctInput,
  );
  const [requiresReplacement, setRequiresReplacement] = useState(false);
  const [strategyVersion, setStrategyVersion] = useState(5);
  const [sellFallback, setSellFallback] = useState<
    "retail_first" | "proportional" | null
  >(null);

  const [strategies, setStrategies] = useState<CyqChenStrategyDraft[]>([]);
  const [sourcePath, setSourcePath] = useState("");
  const [stockLookup, setStockLookup] = useState<{
    sourcePath: string;
    rows: StockLookupRow[];
  } | null>(null);
  const stockLookupRows = useMemo(
    () =>
      stockLookup?.sourcePath === sourcePath.trim() ? stockLookup.rows : [],
    [sourcePath, stockLookup],
  );
  const [stockLookupFocused, setStockLookupFocused] = useState(false);
  const [result, setResult] = useState<CyqChenSingleStockData | null>(null);
  const chartRef = useRef<DetailChartHandle>(null);
  const [chartResultRevision, setChartResultRevision] = useState(0);
  const [savedRuns, setSavedRuns] = useState<SavedRun[]>([]);
  const [selectedTradeDate, setSelectedTradeDate] = useState("");
  const [resultView, setResultView] = useState("chart");
  const [attributionAnchor, setAttributionAnchor] = useState("");
  const [retentionEnabled, setRetentionEnabled] = useState(false);
  const [retentionAnchor, setRetentionAnchor] = useState("");
  const [retentionEvaluation, setRetentionEvaluation] = useState("");
  const [retentionLow, setRetentionLow] = useState("");
  const [retentionHigh, setRetentionHigh] = useState("");
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState("");
  const [notice, setNotice] = useState("");

  const selectedSnapshot = useMemo(() => {
    if (!result) {
      return null;
    }
    const tradeDate =
      selectedTradeDate ||
      result.snapshots[result.snapshots.length - 1]?.tradeDate ||
      "";
    return selectedSnapshotByDate(result.snapshots, tradeDate);
  }, [result, selectedTradeDate]);

  const selectedBasisDay = result?.basis?.days.find(
    (day) => day.tradeDate === selectedSnapshot?.tradeDate,
  );
  const availableResultViews = [
    { key: "chart", label: "图表" },
    ...(selectedSnapshot?.ageSummary || selectedBasisDay
      ? [{ key: "data", label: "数据" }]
      : []),
    ...(result?.retention ? [{ key: "retention", label: "旧筹码留存" }] : []),
  ];
  const activeResultView = availableResultViews.some(
    (view) => view.key === resultView,
  )
    ? resultView
    : "chart";
  const snapshotOptions = result?.snapshots ?? [];
  const inputCodeDigits = sanitizeCodeInput(tsCodeInput);
  const normalizedInputTsCode =
    inputCodeDigits.length === 6 ? stdTsCode(inputCodeDigits) : "";
  const deferredTsCodeInput = useDeferredValue(tsCodeInput);
  const stockNameCandidates = useMemo(
    () =>
      buildStockLookupCandidates(
        stockLookupRows,
        deferredTsCodeInput,
        MAX_STOCK_NAME_CANDIDATES,
      ),
    [deferredTsCodeInput, stockLookupRows],
  );
  const exactStockLookupMatch = useMemo(
    () => findExactStockLookupMatch(stockLookupRows, tsCodeInput),
    [stockLookupRows, tsCodeInput],
  );
  const resolvedTestTsCode =
    normalizedInputTsCode ||
    (exactStockLookupMatch
      ? stdTsCode(getLookupDigits(exactStockLookupMatch.ts_code))
      : "");
  const showStockNameCandidates =
    stockLookupFocused &&
    tsCodeInput.trim() !== "" &&
    stockNameCandidates.length > 0;
  const resultStockLookupMatch = useMemo(() => {
    if (!result) {
      return null;
    }
    return (
      stockLookupRows.find((row) => row.ts_code === result.resolvedTsCode) ??
      null
    );
  }, [result, stockLookupRows]);
  const watermarkName = result
    ? result.klinePayload?.watermark_name?.trim() ||
      resultStockLookupMatch?.name ||
      "筹码测试"
    : "筹码测试";

  useEffect(() => {
    writeJsonStorage(
      typeof window === "undefined" ? null : window.localStorage,
      CYQ_CHEN_DRAFT_STORAGE_KEY,
      {
        tsCodeInput,
        startDateInput,
        endDateInput,
        warmupDaysInput,
        bucketPctInput,
      },
    );
  }, [
    bucketPctInput,
    endDateInput,
    startDateInput,
    tsCodeInput,
    warmupDaysInput,
  ]);

  function normalizeStrategiesForSave() {
    const normalizedStrategies = strategies.map((strategy) => ({
      ...strategy,
      name: strategy.name.trim(),
      when: strategy.when.trim(),
      bias: Number(strategy.bias),
    }));
    if (
      normalizedStrategies.some(
        (strategy) =>
          !strategy.name || !strategy.when || !Number.isFinite(strategy.bias),
      )
    ) {
      throw new Error("策略名称、条件和作用值都必须有效。");
    }
    return normalizedStrategies;
  }

  useEffect(() => {
    let canceled = false;

    async function initStrategyFile() {
      setError("");
      try {
        const nextSourcePath = await ensureManagedSourcePath();
        const page = await getCyqChenStrategyPage(nextSourcePath);
        if (canceled) {
          return;
        }
        setSourcePath(nextSourcePath);
        setStrategyVersion(page.version);
        setSellFallback(page.sellFallback ?? null);
        setRequiresReplacement(page.requiresReplacement);
        if (page.requiresReplacement)
          throw new Error(
            "旧筹码配置已停用，请先到筹码策略页启用四方偏好底座，再打开本页。",
          );

        setStrategies(page.strategies.map((strategy) => ({ ...strategy })));
        setNotice(
          page.exists
            ? "已读取四方偏好筹码策略。"
            : "策略文件不存在，已载入默认测试配置。",
        );
      } catch (loadError) {
        if (!canceled) {
          setError(`读取筹码策略失败: ${String(loadError)}`);
          setNotice("");
        }
      }
    }

    void initStrategyFile();
    return () => {
      canceled = true;
    };
  }, []);

  useEffect(() => {
    if (!sourcePath.trim()) {
      return;
    }

    let canceled = false;
    async function loadStockLookupRows() {
      try {
        const rows = await listStockLookupRows(sourcePath.trim());
        if (!canceled) {
          setStockLookup({ sourcePath: sourcePath.trim(), rows });
        }
      } catch {
        if (!canceled) {
          setStockLookup(null);
        }
      }
    }

    void loadStockLookupRows();
    return () => {
      canceled = true;
    };
  }, [sourcePath]);

  function onSelectStockCandidate(row: StockLookupRow) {
    const nextCode = getLookupDigits(row.ts_code);
    if (nextCode === "") {
      return;
    }

    setStockLookupFocused(false);
    setTsCodeInput(row.name || stdTsCode(nextCode));
  }

  function onCandidateWheel(event: ReactWheelEvent<HTMLDivElement>) {
    const element = event.currentTarget;
    const scrollTop = element.scrollTop;
    const maxScrollTop = Math.max(
      element.scrollHeight - element.clientHeight,
      0,
    );
    const isAtTop = scrollTop <= 0;
    const isAtBottom = scrollTop >= maxScrollTop - 1;

    event.stopPropagation();
    if ((event.deltaY < 0 && isAtTop) || (event.deltaY > 0 && isAtBottom)) {
      event.preventDefault();
    }
  }

  async function runTest() {
    if (requiresReplacement) {
      setError("旧协议不能计算，请先在筹码策略页启用四方偏好底座。");
      return;
    }
    if (resolvedTestTsCode === "") {
      setError(
        tsCodeInput.trim() !== ""
          ? "请从候选中选择股票名称，或输入 6 位代码。"
          : "股票代码不能为空。",
      );
      setNotice("");
      return;
    }

    const warmupDays = Number(warmupDaysInput.trim());
    const bucketPct = Number(bucketPctInput.trim());
    if (!Number.isInteger(warmupDays) || warmupDays < 0) {
      setError("预热天数必须是 >= 0 的整数。");
      setNotice("");
      return;
    }
    if (!Number.isFinite(bucketPct) || bucketPct <= 0) {
      setError("分桶百分比必须是正数。");
      setNotice("");
      return;
    }
    if (
      attributionAnchor.trim() &&
      normalizeDateInput(attributionAnchor).length !== 8
    ) {
      setError("留存基准日请输入 YYYYMMDD。");
      return;
    }
    let normalizedStrategies: CyqChenStrategyDraft[];
    try {
      normalizedStrategies = normalizeStrategiesForSave();
    } catch (validationError) {
      setError(String(validationError));
      setNotice("");
      return;
    }

    setLoading(true);
    setError("");
    setNotice("");
    try {
      const nextSourcePath = sourcePath || (await ensureManagedSourcePath());
      setSourcePath(nextSourcePath);
      const nextResult = await runCyqChenSingleStockTest({
        version: strategyVersion,
        sellFallback,

        attributionAnchorDate: normalizeDateInput(attributionAnchor) || null,
        retention: retentionEnabled
          ? {
              anchorDate: normalizeDateInput(retentionAnchor),
              evaluationDate: normalizeDateInput(retentionEvaluation),
              priceLow: Number(retentionLow),
              priceHigh: Number(retentionHigh),
            }
          : null,
        sourcePath: nextSourcePath,
        tsCode: resolvedTestTsCode,
        startDate: normalizeDateInput(startDateInput) || null,
        endDate: normalizeDateInput(endDateInput) || null,
        warmupDays,
        bucketPct,
        strategies: normalizedStrategies,
      });
      const lastTradeDate =
        nextResult.snapshots[nextResult.snapshots.length - 1]?.tradeDate ?? "";
      setResult(nextResult);
      setChartResultRevision((value) => value + 1);
      setSelectedTradeDate(lastTradeDate);
      setResultView("chart");
      setSavedRuns((items) =>
        [
          {
            id: `${Date.now()}`,
            label: `四方偏好筹码 ${nextResult.resolvedTsCode} ${nextResult.startDate}-${nextResult.endDate}`,
            data: nextResult,
          },
          ...items,
        ].slice(0, 8),
      );
      setNotice(`已完成临时计算：${nextResult.snapshots.length} 个快照。`);
    } catch (runError) {
      setError(String(runError));
      setResult(null);
      setSelectedTradeDate("");
    } finally {
      setLoading(false);
    }
  }

  return (
    <div className="cyq-chen-page">
      <section className="cyq-chen-panel cyq-chen-control-panel">
        <div className="cyq-chen-head">
          <div>
            <h2>筹码测试</h2>
          </div>
        </div>

        <div className="cyq-chen-form-grid">
          <label className="details-field cyq-chen-stock-lookup">
            <span>股票代码／名称</span>
            <div className="details-autocomplete">
              <input
                type="text"
                value={tsCodeInput}
                onChange={(event) => {
                  setStockLookupFocused(true);
                  setTsCodeInput(event.target.value);
                }}
                onFocus={() => setStockLookupFocused(true)}
                onBlur={() => setStockLookupFocused(false)}
                onKeyDown={(event) => {
                  if (event.key === "Enter" && stockNameCandidates.length > 0) {
                    event.preventDefault();
                    onSelectStockCandidate(stockNameCandidates[0]);
                  }
                }}
                placeholder="输入股票名称、代码或拼音首字母，支持候选补全"
              />
              {showStockNameCandidates ? (
                <div
                  className="details-autocomplete-menu"
                  onWheel={onCandidateWheel}
                >
                  {stockNameCandidates.map((row) => {
                    const code = getLookupDigits(row.ts_code);
                    return (
                      <button
                        className="details-autocomplete-option"
                        key={row.ts_code}
                        type="button"
                        onMouseDown={(event) => {
                          event.preventDefault();
                          onSelectStockCandidate(row);
                        }}
                      >
                        <strong>{row.name}</strong>
                        <span>{code || row.ts_code}</span>
                      </button>
                    );
                  })}
                </div>
              ) : null}
            </div>
          </label>
          <label>
            <span>开始日期</span>
            <input
              value={startDateInput}
              onChange={(event) => setStartDateInput(event.target.value)}
              placeholder="YYYYMMDD，可空"
            />
          </label>
          <label>
            <span>结束日期</span>
            <input
              value={endDateInput}
              onChange={(event) => setEndDateInput(event.target.value)}
              placeholder="YYYYMMDD，可空"
            />
          </label>
          <label>
            <span>预热天数</span>
            <input
              type="number"
              min={0}
              step={1}
              value={warmupDaysInput}
              onChange={(event) => setWarmupDaysInput(event.target.value)}
            />
          </label>
          <label>
            <span>分桶百分比</span>
            <input
              type="number"
              min={0.01}
              step={0.1}
              value={bucketPctInput}
              onChange={(event) => setBucketPctInput(event.target.value)}
            />
          </label>
          <label>
            <span>留存基准日</span>
            <input
              value={attributionAnchor}
              onChange={(event) => setAttributionAnchor(event.target.value)}
              placeholder="YYYYMMDD，默认首个快照"
              disabled={loading}
            />
          </label>
        </div>
        <details
          className={`cyq-chen-retention-form${retentionEnabled ? " is-enabled" : ""}`}
        >
          <summary>
            <span>
              <strong>旧筹码留存</strong>
              <small>固定成本区 · 只读分析</small>
            </span>
            <em>{retentionEnabled ? "已启用" : "可选"}</em>
          </summary>
          <div className="cyq-chen-retention-body">
            <label className="cyq-chen-retention-trigger">
              <input
                type="checkbox"
                checked={retentionEnabled}
                onChange={(event) => setRetentionEnabled(event.target.checked)}
                disabled={loading}
              />
              <span>
                <strong>随本次计算查询</strong>
                <small>仅生成临时分析，不写入正式筹码库</small>
              </span>
            </label>
            <div className="cyq-chen-retention-group">
              <span>观察区间</span>
              <div className="cyq-chen-retention-inputs">
                <label>
                  锚点日
                  <input
                    inputMode="numeric"
                    value={retentionAnchor}
                    onChange={(event) => setRetentionAnchor(event.target.value)}
                    placeholder="YYYYMMDD"
                    disabled={loading}
                  />
                </label>
                <label>
                  评价日
                  <input
                    inputMode="numeric"
                    value={retentionEvaluation}
                    onChange={(event) =>
                      setRetentionEvaluation(event.target.value)
                    }
                    placeholder="YYYYMMDD"
                    disabled={loading}
                  />
                </label>
              </div>
            </div>
            <div className="cyq-chen-retention-group">
              <span>前复权成本区间</span>
              <div className="cyq-chen-retention-inputs">
                <label>
                  成本下界
                  <input
                    type="number"
                    min="0.01"
                    step="0.01"
                    value={retentionLow}
                    onChange={(event) => setRetentionLow(event.target.value)}
                    placeholder="0.00"
                    disabled={loading}
                  />
                </label>
                <label>
                  成本上界
                  <input
                    type="number"
                    min="0.01"
                    step="0.01"
                    value={retentionHigh}
                    onChange={(event) => setRetentionHigh(event.target.value)}
                    placeholder="0.00"
                    disabled={loading}
                  />
                </label>
              </div>
            </div>
            <p className="cyq-chen-retention-help">
              区间取与输入范围相交的锚点整桶，边界随后固定。日期须位于本次模拟历史内，最多间隔
              120 次报价更新；质量按每 100 份模型库存计。
            </p>
          </div>
        </details>
        <div className="cyq-chen-run-row">
          <button
            className="cyq-chen-primary-btn cyq-chen-run-btn"
            type="button"
            onClick={runTest}
            disabled={loading}
          >
            {loading ? "计算中..." : "计算"}
          </button>
        </div>

        {error ? <div className="cyq-chen-error">{error}</div> : null}
        {notice ? <div className="cyq-chen-notice">{notice}</div> : null}

        {savedRuns.length > 0 ? (
          <div className="cyq-chen-history">
            <strong>临时结果</strong>
            <div>
              {savedRuns.map((item) => (
                <button
                  key={item.id}
                  type="button"
                  className="cyq-chen-history-btn"
                  onClick={() => {
                    setResult(item.data);
                    setChartResultRevision((value) => value + 1);
                    setSelectedTradeDate(
                      item.data.snapshots[item.data.snapshots.length - 1]
                        ?.tradeDate ?? "",
                    );
                    setResultView("chart");
                  }}
                >
                  {item.label}
                </button>
              ))}
            </div>
          </div>
        ) : null}
      </section>

      <section className="cyq-chen-panel cyq-chen-chart-panel">
        <div className="cyq-chen-result-head">
          <div>
            <div className="cyq-chen-result-title-row">
              <h3>
                {result
                  ? `${watermarkName} · ${result.resolvedTsCode}`
                  : "未计算"}
              </h3>
              {result ? (
                <DetailsLink
                  className="cyq-chen-details-link"
                  tsCode={result.resolvedTsCode}
                  tradeDate={
                    (selectedSnapshot?.tradeDate ?? selectedTradeDate) ||
                    result.endDate
                  }
                  sourcePath={sourcePath.trim() || undefined}
                  title={`查看 ${watermarkName || result.resolvedTsCode} 详情`}
                >
                  查看详情
                </DetailsLink>
              ) : null}
            </div>
            <p>
              {result
                ? `${result.startDate} — ${result.endDate} · 收盘筹码`
                : "设置单票参数后运行计算"}
            </p>
          </div>
          <label>
            <span>快照日期</span>
            <select
              value={selectedSnapshot?.tradeDate ?? ""}
              onChange={(event) =>
                chartRef.current?.selectDate(event.target.value)
              }
              disabled={snapshotOptions.length === 0}
            >
              {snapshotOptions.length === 0 ? (
                <option value="">无快照</option>
              ) : null}
              {snapshotOptions.map((snapshot) => (
                <option
                  key={snapshot.tradeDate ?? ""}
                  value={snapshot.tradeDate ?? ""}
                >
                  {snapshot.tradeDate}
                </option>
              ))}
            </select>
          </label>
        </div>

        {result && availableResultViews.length > 1 ? (
          <nav className="cyq-chen-result-nav" aria-label="筹码测试结果">
            {availableResultViews.map((view) => (
              <button
                key={view.key}
                type="button"
                aria-pressed={activeResultView === view.key}
                onClick={() => setResultView(view.key)}
              >
                {view.label}
              </button>
            ))}
          </nav>
        ) : null}

        <div
          className="cyq-chen-result-view"
          hidden={activeResultView !== "chart"}
        >
          <div className="cyq-chen-project-chart">
            {result ? (
              <CyqChenDetailChart
                key={chartResultRevision}
                data={result}
                ref={chartRef}
                selectedTradeDate={
                  selectedSnapshot?.tradeDate ?? selectedTradeDate
                }
                onSelectTradeDate={setSelectedTradeDate}
              />
            ) : null}
          </div>

          <details className="cyq-chen-bin-details">
            <summary>
              筹码分桶明细
              {selectedSnapshot ? ` · ${selectedSnapshot.bins.length} 档` : ""}
            </summary>
            <div className="cyq-chen-bin-table-wrap">
              <table className="cyq-chen-bin-table">
                <thead>
                  <tr>
                    <th>价位</th>
                    <th>区间</th>
                    <th>主力</th>
                    <th>散户</th>
                    <th>合计</th>
                  </tr>
                </thead>
                <tbody>
                  {(selectedSnapshot?.bins ?? []).map((bin: CyqChenBin) => (
                    <tr key={bin.index}>
                      <td>{formatNumber(bin.price)}</td>
                      <td>
                        {formatNumber(bin.priceLow)} -{" "}
                        {formatNumber(bin.priceHigh)}
                      </td>
                      <td>{formatNumber(bin.mainChip, 4)}</td>
                      <td>{formatNumber(bin.retailChip, 4)}</td>
                      <td>{formatNumber(bin.totalChip, 4)}</td>
                    </tr>
                  ))}
                  {!selectedSnapshot ? (
                    <tr>
                      <td colSpan={5}>没有可展示的筹码分桶。</td>
                    </tr>
                  ) : null}
                </tbody>
              </table>
            </div>
          </details>
        </div>
        {selectedSnapshot ? (
          <div
            className="cyq-chen-comparison"
            hidden={activeResultView !== "data"}
          >
            <h4>模型持仓年龄（报价日） · {selectedSnapshot.tradeDate}</h4>
            {selectedSnapshot.ageSummary ? (
              <>
                <p>
                  混合库存按桶等比例出库；观察起点{" "}
                  {selectedSnapshot.ageSummary.observationStartDate ?? "未记录"}
                  ，共 {selectedSnapshot.ageSummary.observedDays}{" "}
                  次报价。零换手报价推进年龄，停牌无报价不推进。
                </p>
                <div
                  className="cyq-chen-age-bar"
                  aria-label="年龄分布，分母为全部模型库存"
                >
                  {selectedSnapshot.ageSummary.masses.map((mass, index) => (
                    <span
                      key={index}
                      style={{
                        flex: mass,
                        background: [
                          "#3b82f6",
                          "#14b8a6",
                          "#84cc16",
                          "#eab308",
                          "#f97316",
                          "#94a3b8",
                        ][index],
                      }}
                      title={`${["0—4日", "5—19日", "20—59日", "60—119日", "120+日", "初始年龄未知"][index]}：${formatRatioPercent(mass / selectedSnapshot.ageSummary!.totalMass)}`}
                    />
                  ))}
                </div>
                <dl className="cyq-chen-comparison-metrics">
                  {selectedSnapshot.ageSummary.masses.map((mass, index) => (
                    <div key={index}>
                      <dt>
                        {
                          [
                            "0—4日",
                            "5—19日",
                            "20—59日",
                            "60—119日",
                            "120+日（开区间）",
                            "初始年龄未知",
                          ][index]
                        }
                      </dt>
                      <dd>
                        {formatRatioPercent(
                          mass / selectedSnapshot.ageSummary!.totalMass,
                        )}
                      </dd>
                    </div>
                  ))}
                </dl>
                <details>
                  <summary>表达式读数与口径</summary>
                  <p>
                    NEW5：
                    {selectedSnapshot.ageSummary.new5Pct == null
                      ? "观察不足5次"
                      : `${formatNumber(selectedSnapshot.ageSummary.new5Pct)} 个百分点`}
                    ；KNOWN_GE20：
                    {selectedSnapshot.ageSummary.knownGe20Pct == null
                      ? "观察不足21次"
                      : `${formatNumber(selectedSnapshot.ageSummary.knownGe20Pct)} 个百分点`}
                    。
                  </p>
                  <p>
                    初始未知始终单列；120+合并所有更长年龄，不能计算精确平均年龄。这里不表示主力年龄，也不等同于基础成本K/U或主散来源。
                  </p>
                </details>
              </>
            ) : (
              <p>此结果没有年龄摘要，请重新计算单股临时结果；缺失不代表零。</p>
            )}
          </div>
        ) : null}

        {result?.retention ? (
          <div
            className="cyq-chen-comparison"
            hidden={activeResultView !== "retention"}
          >
            <h4>
              固定区间旧筹码留存 · {result.retention.request.anchorDate} →{" "}
              {result.retention.request.evaluationDate}
            </h4>
            <p>
              连续模拟起点 {result.retention.simulationStartDate ?? "--"}
              ；前复权成本区 {formatNumber(result.retention.actualPriceLow)}—
              {formatNumber(result.retention.actualPriceHigh)}；间隔{" "}
              {result.retention.quoteUpdates ?? "--"} 次报价更新。
            </p>
            {result.retention.unavailableReason ? (
              <p>{result.retention.unavailableReason}</p>
            ) : (
              <dl className="cyq-chen-comparison-metrics">
                <div>
                  <dt>锚点质量</dt>
                  <dd>{formatNumber(result.retention.anchorMass)}</dd>
                </div>
                <div>
                  <dt>旧批次剩余</dt>
                  <dd>{formatNumber(result.retention.oldRemaining)}</dd>
                </div>
                <div>
                  <dt>区间当前总量</dt>
                  <dd>{formatNumber(result.retention.currentMass)}</dd>
                </div>
                <div>
                  <dt>锚点后补入</dt>
                  <dd>{formatNumber(result.retention.addedMass)}</dd>
                </div>
                <div>
                  <dt>留存率</dt>
                  <dd>
                    {result.retention.retentionRatio == null
                      ? "无锚点库存"
                      : formatRatioPercent(result.retention.retentionRatio)}
                  </dd>
                </div>
                <div>
                  <dt>补入占比</dt>
                  <dd>
                    {result.retention.addedRatio == null
                      ? "无当前库存"
                      : formatRatioPercent(result.retention.addedRatio)}
                  </dd>
                </div>
              </dl>
            )}
            <p>
              初始年龄未知库存参与事件存活；这是混合出库模型的批次估计，质量不是跨日真实股数。
            </p>
          </div>
        ) : null}

        {selectedBasisDay ? (
          <section
            className="cyq-chen-comparison"
            aria-label="基础成本与未知库存"
            hidden={activeResultView !== "data"}
          >
            <h4>基础成本 · {selectedBasisDay.tradeDate}</h4>
            <p>
              身份中性估计，模拟起点 {result?.basis?.simulationStartDate}
              。成本采用统一前复权坐标；下方原模型图仍为身份情景。
            </p>
            {selectedBasisDay.values ? (
              <>
                <p role="status">
                  条件估计：股本变化按比例继承，股本变化本身不改变
                  K/U；尚未完整核实真实成本分布。
                </p>
                {!selectedBasisDay.floatObservationAvailable ? (
                  <p>
                    当日零成交，无法用VOL/TOR反推股本，沿用已知状态；不表示已核实无事件。
                  </p>
                ) : null}
                <dl className="cyq-chen-comparison-metrics">
                  <div>
                    <dt>成交形成的成本质量 K</dt>
                    <dd>
                      {formatRatioPercent(selectedBasisDay.values.knownMass)}
                    </dd>
                  </div>
                  <div>
                    <dt>未知成本质量 U</dt>
                    <dd>
                      {formatRatioPercent(selectedBasisDay.values.unknownMass)}
                    </dd>
                  </div>
                  <div>
                    <dt>成交来源条件均价</dt>
                    <dd>
                      {formatNumber(selectedBasisDay.values.knownAvgCost)}
                    </dd>
                  </div>
                  <div>
                    <dt>获利盘可行范围</dt>
                    <dd>
                      {formatRatioPercent(selectedBasisDay.values.profitLower)}—
                      {formatRatioPercent(selectedBasisDay.values.profitUpper)}
                    </dd>
                  </div>
                </dl>
                <p>
                  未知来源：
                  {selectedBasisDay.values.unknownSources
                    .map(
                      (u) =>
                        `${u.source === "initial" ? "起点前库存" : u.source} ${formatRatioPercent(u.mass)}`,
                    )
                    .join("；")}
                  。范围不是置信区间。
                </p>
                {selectedBasisDay.issues.length > 0 ? (
                  <details>
                    <summary>
                      数据质量提示（{selectedBasisDay.issues.length}{" "}
                      条，不阻断基础结果）
                    </summary>
                    <ul>
                      {selectedBasisDay.issues.map((issue, index) => (
                        <li key={index}>
                          {issue.detectedDate}：{issue.reason}；疑似区间起点{" "}
                          {issue.possibleFrom}
                        </li>
                      ))}
                    </ul>
                  </details>
                ) : null}
                <details>
                  <summary>
                    基础成本分桶（占全部流通总体，未放大为100%）
                  </summary>
                  <div className="cyq-chen-bin-table-wrap">
                    <table className="cyq-chen-bin-table">
                      <thead>
                        <tr>
                          <th>成本区间</th>
                          <th>成交质量</th>
                          <th>累计质量下界</th>
                          <th>累计质量上界</th>
                        </tr>
                      </thead>
                      <tbody>
                        {selectedBasisDay.values.bins.map((bin) => (
                          <tr key={bin.priceLow}>
                            <td>
                              {formatNumber(bin.priceLow)}—
                              {formatNumber(bin.priceHigh)}
                            </td>
                            <td>{formatRatioPercent(bin.mass)}</td>
                            <td>{formatRatioPercent(bin.cdfLower)}</td>
                            <td>{formatRatioPercent(bin.cdfUpper)}</td>
                          </tr>
                        ))}
                      </tbody>
                    </table>
                  </div>
                </details>
              </>
            ) : (
              <>
                <p className="cyq-chen-universe-status" role="status">
                  基础成本未发布：本次计算未能形成有效的条件分布。
                </p>
              </>
            )}
          </section>
        ) : null}
      </section>
    </div>
  );
}
