import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { ensureManagedSourcePath } from "../../apis/managedSource";
import {
  getCyqChenStrategyPage,
  runCyqChenSingleStockTest,
  saveCyqChenStrategyFile,
  type ChipSellFallback,
  type CyqChenBin,
  type CyqChenDirection,
  type CyqChenHolder,
  type CyqChenRuleTrigger,
  type CyqChenSingleStockData,
  type CyqChenSnapshot,
  type CyqChenStrategyDraft,
} from "../../apis/cyqChen";
import {
  getResearchInitMeta,
  runChipResearch,
  type ResearchInitMeta,
  type ResearchPeriod,
  type ResearchRunResult,
} from "../../apis/research";
import type { StockLookupRow } from "../../apis/reader";
import ConfirmDialog from "../../shared/ConfirmDialog";
import DetailsLink from "../../shared/DetailsLink";
import GlobalStockSearch from "../../shared/GlobalStockSearch";
import { getLookupDigits } from "../../shared/stockLookup";
import {
  readJsonStorage,
  readStoredSourcePath,
  writeJsonStorage,
} from "../../shared/storage";
import CyqChenDetailChart from "./components/CyqChenDetailChart";
import type { DetailChartHandle } from "./components/DetailChart";
import {
  Heatmap2DTable,
  Response1DCanvas,
  fmtPct,
  fmtPlain,
  parseNumDraft,
  renderDelta,
} from "./components/ResearchCharts";
import "./css/ResearchWorkbenchPage.css";

const CHIP_DRAFT_STORAGE_KEY = "lh_research_chip_draft_v1";

type ChipDimKey = "main-buy" | "main-sell" | "retail-buy" | "retail-sell";
type DetailSubTab = "battle" | "sources" | "age_basis" | "bins" | "retention";

type SavedStockRun = {
  id: string;
  label: string;
  stock: StockLookupRow;
  data: CyqChenSingleStockData;
};

const CHIP_DIMENSIONS: ReadonlyArray<{
  key: ChipDimKey;
  holder: CyqChenHolder;
  direction: CyqChenDirection;
  title: string;
}> = [
  { key: "main-buy", holder: "main", direction: "buy", title: "主力买入" },
  { key: "main-sell", holder: "main", direction: "sell", title: "主力卖出" },
  { key: "retail-buy", holder: "retail", direction: "buy", title: "散户买入" },
  { key: "retail-sell", holder: "retail", direction: "sell", title: "散户卖出" },
];

const AGE_BUCKET_LABELS = [
  "0—4日",
  "5—19日",
  "20—59日",
  "60—119日",
  "120+日",
  "初始年龄未知",
] as const;

const AGE_BUCKET_COLORS = [
  "#3b82f6",
  "#14b8a6",
  "#84cc16",
  "#eab308",
  "#f97316",
  "#94a3b8",
] as const;

type ChipRuleRow = CyqChenStrategyDraft & {
  uid: string;
  enabled: boolean;
  biasDraft: string;
};

const DEFAULT_PERIODS: ResearchPeriod[] = [
  { id: "p1", name: "1期(2011-2018)", startDate: "20110101", endDate: "20181231" },
  { id: "p2", name: "2期(2019-2022)", startDate: "20190101", endDate: "20221231" },
  { id: "p3", name: "3期(2023-今)", startDate: "20230101", endDate: "20991231" },
];

const DEFAULT_STOCK: StockLookupRow = {
  ts_code: "000001.SZ",
  name: "平安银行",
};

function normalizeDateInput(value: string) {
  return value.trim().replaceAll("-", "");
}

function formatRatioPercent(value: number | null | undefined) {
  if (typeof value !== "number" || !Number.isFinite(value)) return "--";
  return `${(value * 100).toFixed(2)}%`;
}

function snapshotByDate(
  snapshots: CyqChenSnapshot[],
  tradeDate: string,
): CyqChenSnapshot | null {
  if (snapshots.length === 0) return null;
  if (!tradeDate) return snapshots[snapshots.length - 1] ?? null;
  let latest: CyqChenSnapshot | null = null;
  for (const s of snapshots) {
    const td = s.tradeDate ?? "";
    if (td === tradeDate) return s;
    if (td <= tradeDate) {
      latest = s;
      continue;
    }
    break;
  }
  return latest ?? snapshots[snapshots.length - 1] ?? null;
}

export default function ResearchChipPage() {
  const [sourcePath, setSourcePath] = useState(() => readStoredSourcePath());
  const [meta, setMeta] = useState<ResearchInitMeta | null>(null);
  const [modeTab, setModeTab] = useState<"stock" | "pool">("stock");
  const [running, setRunning] = useState(false);
  const [error, setError] = useState("");
  const [notice, setNotice] = useState("");

  // Restore saved local draft; if none exists, auto-load a safe read-only copy of production rules
  const [rules, setRules] = useState<ChipRuleRow[]>(() => {
    const saved = readJsonStorage<ChipRuleRow[]>(
      window.localStorage,
      CHIP_DRAFT_STORAGE_KEY,
    );
    return Array.isArray(saved) ? saved : [];
  });
  const [draftInitialized, setDraftInitialized] = useState<boolean>(() => {
    const saved = readJsonStorage<ChipRuleRow[]>(
      window.localStorage,
      CHIP_DRAFT_STORAGE_KEY,
    );
    return Array.isArray(saved) && saved.length > 0;
  });
  const [activeDim, setActiveDim] = useState<ChipDimKey>("main-buy");
  const [editingUid, setEditingUid] = useState<string | null>(null);
  const [confirmSaveProdOpen, setConfirmSaveProdOpen] = useState(false);
  const [baselineRules, setBaselineRules] = useState<
    CyqChenStrategyDraft[] | null
  >(null);
  const [bucketDraft, setBucketDraft] = useState("1.0");
  const [warmupDraft, setWarmupDraft] = useState("180");
  const [sellFallback, setSellFallback] =
    useState<ChipSellFallback>("proportional");

  // Single-stock trace state (reuses GlobalStockSearch + DetailChart via CyqChenDetailChart)
  const [selectedStock, setSelectedStock] =
    useState<StockLookupRow>(DEFAULT_STOCK);
  const [startDateInput, setStartDateInput] = useState("20230101");
  const [endDateInput, setEndDateInput] = useState("");
  const [attributionAnchor, setAttributionAnchor] = useState("");
  const [retentionEnabled, setRetentionEnabled] = useState(false);
  const [retentionAnchor, setRetentionAnchor] = useState("");
  const [retentionEvaluation, setRetentionEvaluation] = useState("");
  const [retentionLow, setRetentionLow] = useState("");
  const [retentionHigh, setRetentionHigh] = useState("");

  const [stockResult, setStockResult] = useState<CyqChenSingleStockData | null>(
    null,
  );
  const [baselineStockResult, setBaselineStockResult] =
    useState<CyqChenSingleStockData | null>(null);
  const [savedRuns, setSavedRuns] = useState<SavedStockRun[]>([]);
  const [selectedTradeDate, setSelectedTradeDate] = useState("");
  const [detailSubTab, setDetailSubTab] = useState<DetailSubTab>("battle");
  const [sourceHolder, setSourceHolder] = useState<CyqChenHolder>("main");
  const [chartRevision, setChartRevision] = useState(0);
  const chartRef = useRef<DetailChartHandle>(null);

  // Pool 3D verification state
  const [poolTier, setPoolTier] = useState<"fast" | "std" | "stored">("fast");
  const [periods, setPeriods] = useState<ResearchPeriod[]>(DEFAULT_PERIODS);
  const [axis1dX, setAxis1dX] = useState("CYQ_Q");
  const [axis1dY, setAxis1dY] = useState<"res" | "surge" | "loss">("surge");
  const [axis2dX, setAxis2dX] = useState("CYQ_G");
  const [axis2dY, setAxis2dY] = useState("CYQ_Q");
  const [heatMetric, setHeatMetric] = useState<
    "min" | "mean" | "surge" | "count"
  >("surge");
  const [poolResult, setPoolResult] = useState<ResearchRunResult | null>(null);
  const [basePoolResult, setBasePoolResult] = useState<ResearchRunResult | null>(
    null,
  );

  useEffect(() => {
    let cancelled = false;
    void ensureManagedSourcePath()
      .then((p) => {
        if (!cancelled && p) setSourcePath(p);
      })
      .catch(() => {});
    return () => {
      cancelled = true;
    };
  }, []);

  useEffect(() => {
    const sp = sourcePath.trim();
    if (!sp) return;
    let cancelled = false;
    void Promise.all([
      getResearchInitMeta(sp),
      getCyqChenStrategyPage(sp).catch(() => null),
    ])
      .then(([m, stratPage]) => {
        if (cancelled) return;
        setMeta(m);
        if (m.defaultPeriods.length > 0) setPeriods(m.defaultPeriods);
        if (stratPage?.sellFallback) {
          setSellFallback(stratPage.sellFallback);
        }
        if (!draftInitialized && m.chipStrategies.length > 0) {
          const loaded: ChipRuleRow[] = m.chipStrategies.map((s, idx) => ({
            ...s,
            uid: `prod_${idx}_${Date.now()}`,
            enabled: true,
            biasDraft: String(s.bias),
          }));
          setRules(loaded);
          const firstInActive = loaded.find(
            (r) => `${r.holder}-${r.direction}` === activeDim,
          );
          setEditingUid(firstInActive?.uid ?? loaded[0]?.uid ?? null);
          setDraftInitialized(true);
        }
      })
      .catch((err) => {
        if (!cancelled) setError(`读取筹码元数据失败: ${String(err)}`);
      });
    return () => {
      cancelled = true;
    };
  }, [sourcePath]);

  useEffect(() => {
    if (draftInitialized) {
      writeJsonStorage(window.localStorage, CHIP_DRAFT_STORAGE_KEY, rules);
    }
  }, [rules, draftInitialized]);

  const activeDimSpec =
    CHIP_DIMENSIONS.find((d) => d.key === activeDim) ?? CHIP_DIMENSIONS[0];

  const dimRules = useMemo(
    () =>
      rules.filter(
        (r) =>
          r.holder === activeDimSpec.holder &&
          r.direction === activeDimSpec.direction,
      ),
    [rules, activeDimSpec],
  );

  const dimCounts = useMemo(() => {
    const out: Record<ChipDimKey, { enabled: number; total: number }> = {
      "main-buy": { enabled: 0, total: 0 },
      "main-sell": { enabled: 0, total: 0 },
      "retail-buy": { enabled: 0, total: 0 },
      "retail-sell": { enabled: 0, total: 0 },
    };
    for (const r of rules) {
      const key = `${r.holder}-${r.direction}` as ChipDimKey;
      if (out[key]) {
        out[key].total += 1;
        if (r.enabled && r.when.trim()) out[key].enabled += 1;
      }
    }
    return out;
  }, [rules]);

  const activeStrategies = useMemo<CyqChenStrategyDraft[]>(
    () =>
      rules
        .filter((r) => r.enabled && r.when.trim())
        .map((r) => ({
          name: r.name.trim() || "未命名筹码行为",
          holder: r.holder,
          direction: r.direction,
          when: r.when.trim(),
          bias: parseNumDraft(r.biasDraft, r.bias),
          market_response: r.market_response ?? null,
        })),
    [rules],
  );

  const editingRule = useMemo(
    () => rules.find((r) => r.uid === editingUid) ?? null,
    [rules, editingUid],
  );

  const addBlankRuleInDim = () => {
    const uid = `cr_${Date.now()}_${Math.random().toString(36).slice(2, 6)}`;
    const next: ChipRuleRow = {
      uid,
      name: `${activeDimSpec.title}_${dimRules.length + 1}`,
      holder: activeDimSpec.holder,
      direction: activeDimSpec.direction,
      when: "",
      bias: 0.5,
      biasDraft: "0.5",
      enabled: true,
    };
    setRules((prev) => [next, ...prev]);
    setEditingUid(uid);
  };

  const importProdRules = () => {
    if (!meta?.chipStrategies.length) return;
    const loaded: ChipRuleRow[] = meta.chipStrategies.map((s, idx) => ({
      ...s,
      uid: `prod_${idx}_${Date.now()}`,
      enabled: true,
      biasDraft: String(s.bias),
    }));
    setRules(loaded);
    const first = loaded.find(
      (r) =>
        r.holder === activeDimSpec.holder &&
        r.direction === activeDimSpec.direction,
    );
    setEditingUid(first?.uid ?? loaded[0]?.uid ?? null);
    setNotice(`已导入生产筹码规则（${loaded.length} 条），可按四维自由增删改`);
  };

  const handleSelectDim = (key: ChipDimKey) => {
    setActiveDim(key);
    const spec = CHIP_DIMENSIONS.find((d) => d.key === key);
    if (!spec) return;
    const first = rules.find(
      (r) => r.holder === spec.holder && r.direction === spec.direction,
    );
    setEditingUid(first?.uid ?? null);
  };

  const handleRunTrace = useCallback(async () => {
    const sp = sourcePath.trim();
    if (!sp) {
      setError("请先配置数据目录");
      return;
    }
    if (activeStrategies.length === 0) {
      setError("请至少启用 1 条有效筹码行为规则（或重置为生产副本）");
      return;
    }
    const normAttrAnchor = normalizeDateInput(attributionAnchor);
    if (normAttrAnchor && normAttrAnchor.length !== 8) {
      setError("来源留存基准日格式须为 8 位 YYYYMMDD");
      return;
    }
    let retentionReq: {
      anchorDate: string;
      evaluationDate: string;
      priceLow: number;
      priceHigh: number;
    } | null = null;
    if (retentionEnabled) {
      const aDate = normalizeDateInput(retentionAnchor);
      const eDate = normalizeDateInput(retentionEvaluation);
      const pLow = Number(retentionLow.trim());
      const pHigh = Number(retentionHigh.trim());
      if (aDate.length !== 8 || eDate.length !== 8 || aDate > eDate) {
        setError("旧筹码留存的锚点日与评估日须为有效 YYYYMMDD，且锚点日不晚于评估日");
        return;
      }
      if (
        !retentionLow.trim() ||
        !retentionHigh.trim() ||
        !Number.isFinite(pLow) ||
        !Number.isFinite(pHigh) ||
        pLow <= 0 ||
        pLow > pHigh
      ) {
        setError("旧筹码留存的价格下界/上界须为有效正数，且下界不高于上界");
        return;
      }
      retentionReq = {
        anchorDate: aDate,
        evaluationDate: eDate,
        priceLow: pLow,
        priceHigh: pHigh,
      };
    }

    setRunning(true);
    setError("");
    setNotice("");
    const started = performance.now();
    const bucketPct = Math.min(5, Math.max(0.2, parseNumDraft(bucketDraft, 1.0)));
    const warmupDays = Math.max(30, Math.round(parseNumDraft(warmupDraft, 180)));
    const normalizedStart = normalizeDateInput(startDateInput) || null;
    const normalizedEnd = normalizeDateInput(endDateInput) || null;

    try {
      const mainPromise = runCyqChenSingleStockTest({
        sourcePath: sp,
        tsCode: selectedStock.ts_code,
        startDate: normalizedStart,
        endDate: normalizedEnd,
        bucketPct,
        warmupDays,
        version: 5,
        sellFallback,
        attributionAnchorDate: normAttrAnchor || null,
        retention: retentionReq,
        strategies: activeStrategies,
      });
      const basePromise =
        baselineRules && baselineRules.length > 0
          ? runCyqChenSingleStockTest({
              sourcePath: sp,
              tsCode: selectedStock.ts_code,
              startDate: normalizedStart,
              endDate: normalizedEnd,
              bucketPct,
              warmupDays,
              version: 5,
              sellFallback,
              strategies: baselineRules,
            }).catch(() => null)
          : Promise.resolve(null);

      const [res, baseRes] = await Promise.all([mainPromise, basePromise]);
      const lastDate =
        res.snapshots[res.snapshots.length - 1]?.tradeDate ?? "";
      const stockName = res.klinePayload?.watermark_name || selectedStock.name;
      setStockResult(res);
      setBaselineStockResult(baseRes);
      setSelectedTradeDate(lastDate);
      setChartRevision((v) => v + 1);
      setSavedRuns((prev) =>
        [
          {
            id: `${Date.now()}`,
            label: `${stockName} ${res.startDate}-${res.endDate}`,
            stock: { ts_code: res.resolvedTsCode, name: stockName },
            data: res,
          },
          ...prev,
        ].slice(0, 6),
      );
      const elapsedSec = ((performance.now() - started) / 1000).toFixed(2);
      setNotice(
        `单股回放完成：${stockName} (${res.resolvedTsCode})，${res.snapshots.length} 个交易日，耗时 ${elapsedSec}s`,
      );
    } catch (err) {
      setError(`单股筹码回放失败: ${String(err)}`);
    } finally {
      setRunning(false);
    }
  }, [
    sourcePath,
    activeStrategies,
    selectedStock,
    startDateInput,
    endDateInput,
    bucketDraft,
    warmupDraft,
    sellFallback,
    attributionAnchor,
    retentionEnabled,
    retentionAnchor,
    retentionEvaluation,
    retentionLow,
    retentionHigh,
    baselineRules,
  ]);

  const handleRunPool = useCallback(async () => {
    const sp = sourcePath.trim();
    if (!sp) return;
    if (poolTier !== "stored" && activeStrategies.length === 0) {
      setError("实时回放请至少启用 1 条有效筹码规则");
      return;
    }
    setRunning(true);
    setError("");
    setNotice("");
    try {
      const res = await runChipResearch({
        sourcePath: sp,
        sampleTier: poolTier,
        strategies: poolTier === "stored" ? [] : activeStrategies,
        bucketPct: parseNumDraft(bucketDraft, 1.0),
        warmupDays: Math.max(30, Math.round(parseNumDraft(warmupDraft, 180))),
        objective: {
          horizon: 10,
          bigLossPct: -8,
          surgeWindow: 10,
          surgePct: 15,
          continuousPush: true,
          benchmark: "all",
          resCoefs: [-0.12, 0.7, 0.41],
        },
        periods,
        view: {
          axis1dX,
          axis1dY,
          bins1d: 6,
          axis2dX,
          axis2dY,
          drillCell: null,
        },
      });
      setPoolResult(res);
      setBasePoolResult((prev) => prev ?? res);
      setNotice(
        `三维验收完成：${res.stockPoolSize}股 / ${res.totalHits.toLocaleString()} 快照，耗时 ${(res.elapsedMs / 1000).toFixed(2)}s`,
      );
    } catch (err) {
      setError(`筹码抽样池验收失败: ${String(err)}`);
    } finally {
      setRunning(false);
    }
  }, [
    sourcePath,
    poolTier,
    activeStrategies,
    bucketDraft,
    warmupDraft,
    periods,
    axis1dX,
    axis1dY,
    axis2dX,
    axis2dY,
  ]);

  const handleSaveToProd = async () => {
    const sp = sourcePath.trim();
    if (!sp || activeStrategies.length === 0) {
      setError("没有可写入生产的有效筹码规则");
      return;
    }
    try {
      await saveCyqChenStrategyFile(sp, activeStrategies, 5, sellFallback);
      setNotice(
        `已写入生产 chip_change_rule.toml（共 ${activeStrategies.length} 条）`,
      );
    } catch (err) {
      setError(`写入生产筹码配置失败: ${String(err)}`);
    }
  };

  // Daily analysis data synchronized with DetailChart crosshair
  const selectedSnapshot = useMemo(
    () =>
      stockResult
        ? snapshotByDate(stockResult.snapshots, selectedTradeDate)
        : null,
    [stockResult, selectedTradeDate],
  );

  const selectedSnapshotIndex = useMemo(() => {
    if (!stockResult || !selectedSnapshot?.tradeDate) return -1;
    return stockResult.snapshots.findIndex(
      (s) => s.tradeDate === selectedSnapshot.tradeDate,
    );
  }, [stockResult, selectedSnapshot]);

  const baselineSnapshot = useMemo(
    () =>
      baselineStockResult && selectedSnapshot?.tradeDate
        ? baselineStockResult.snapshots.find(
            (s) => s.tradeDate === selectedSnapshot.tradeDate,
          ) ?? null
        : null,
    [baselineStockResult, selectedSnapshot],
  );

  const selectedAttrDay = useMemo(() => {
    if (!stockResult?.attribution || !selectedSnapshot?.tradeDate) return null;
    return (
      stockResult.attribution.days.find(
        (d) => d.tradeDate === selectedSnapshot.tradeDate,
      ) ?? null
    );
  }, [stockResult, selectedSnapshot]);

  const selectedBasisDay = useMemo(() => {
    if (!stockResult?.basis || !selectedSnapshot?.tradeDate) return null;
    return (
      stockResult.basis.days.find(
        (d) => d.tradeDate === selectedSnapshot.tradeDate,
      ) ?? null
    );
  }, [stockResult, selectedSnapshot]);

  const triggersByDim = useMemo(() => {
    const grouped: Record<ChipDimKey, CyqChenRuleTrigger[]> = {
      "main-buy": [],
      "main-sell": [],
      "retail-buy": [],
      "retail-sell": [],
    };
    for (const t of selectedAttrDay?.triggers ?? []) {
      const key = `${t.holder}-${t.direction}` as ChipDimKey;
      if (grouped[key]) grouped[key].push(t);
    }
    for (const key of Object.keys(grouped) as ChipDimKey[]) {
      grouped[key].sort(
        (a, b) =>
          b.volume - a.volume ||
          Math.abs(b.effectiveBias) - Math.abs(a.effectiveBias),
      );
    }
    return grouped;
  }, [selectedAttrDay]);

  const availableDetailTabs = useMemo<
    Array<{ key: DetailSubTab; label: string }>
  >(
    () => [
      { key: "battle", label: "主散博弈" },
      ...(stockResult?.attribution
        ? [{ key: "sources" as const, label: "建仓来源" }]
        : []),
      ...(selectedSnapshot?.ageSummary || selectedBasisDay
        ? [{ key: "age_basis" as const, label: "年龄与基础成本" }]
        : []),
      {
        key: "bins",
        label: `分桶明细${selectedSnapshot ? ` (${selectedSnapshot.bins.length})` : ""}`,
      },
      ...(stockResult?.retention
        ? [{ key: "retention" as const, label: "旧筹码留存" }]
        : []),
    ],
    [stockResult, selectedSnapshot, selectedBasisDay],
  );

  const activeDetailSubTab = availableDetailTabs.some(
    (t) => t.key === detailSubTab,
  )
    ? detailSubTab
    : "battle";

  const selectDateSynced = (tradeDate: string) => {
    if (!tradeDate) return;
    setSelectedTradeDate(tradeDate);
    chartRef.current?.selectDate(tradeDate);
  };

  const stepSelectedDate = (delta: number) => {
    if (!stockResult || selectedSnapshotIndex < 0) return;
    const next = stockResult.snapshots[selectedSnapshotIndex + delta];
    if (next?.tradeDate) selectDateSynced(next.tradeDate);
  };

  const focusRuleFromTrigger = (trigger: CyqChenRuleTrigger) => {
    const dimKey = `${trigger.holder}-${trigger.direction}` as ChipDimKey;
    setActiveDim(dimKey);
    const matched = rules.find(
      (r) =>
        r.holder === trigger.holder &&
        r.direction === trigger.direction &&
        r.name.trim() === trigger.name.trim(),
    );
    if (matched) setEditingUid(matched.uid);
  };

  const flow = selectedSnapshot?.flow ?? null;
  const mainNetBuy = flow ? flow.mainBought - flow.mainSold : null;
  const retailNetBuy = flow ? flow.retailBought - flow.retailSold : null;
  const baseMainNetBuy = baselineSnapshot?.flow
    ? baselineSnapshot.flow.mainBought - baselineSnapshot.flow.mainSold
    : null;
  const totalBought = flow ? flow.mainBought + flow.retailBought : 0;
  const totalSold = flow ? flow.mainSold + flow.retailSold : 0;
  const mainBuyPct =
    totalBought > 1e-6 ? (flow!.mainBought / totalBought) * 100 : 50;
  const mainSellPct =
    totalSold > 1e-6 ? (flow!.mainSold / totalSold) * 100 : 50;

  return (
    <div className="rw-page">
      <section className="rw-card">
        <div className="rw-topbar">
          <div className="rw-title-group">
            <h1 className="rw-title">筹码研究</h1>
            <div className="rw-seg">
              <button
                type="button"
                className={`rw-seg-btn ${modeTab === "stock" ? "active" : ""}`}
                onClick={() => setModeTab("stock")}
              >
                1. 个股逐K回放与博弈
              </button>
              <button
                type="button"
                className={`rw-seg-btn ${modeTab === "pool" ? "active" : ""}`}
                onClick={() => setModeTab("pool")}
              >
                2. 抽样池三维验收 (Q/G/U)
              </button>
            </div>
          </div>
          <div className="rw-controls">
            <button
              type="button"
              className="rw-btn"
              onClick={() => {
                setBaselineRules(activeStrategies);
                if (stockResult) setBaselineStockResult(stockResult);
                if (poolResult) setBasePoolResult(poolResult);
                setNotice(
                  `已锁定当前 ${activeStrategies.length} 条筹码规则为对比基线`,
                );
              }}
            >
              锁定当前为基线
            </button>
            <button
              type="button"
              className="rw-btn"
              onClick={() => setConfirmSaveProdOpen(true)}
            >
              应用草稿到生产…
            </button>
          </div>
        </div>
      </section>

      {error ? <div className="rw-error">{error}</div> : null}
      {notice ? <div className="rw-notice">{notice}</div> : null}

      <div className="rw-main">
        {/* 左侧：按四维标签页管理筹码行为规则 */}
        <aside className="rw-left">
          <section
            className="rw-card"
            style={{ display: "flex", flexDirection: "column", gap: 10 }}
          >
            <div className="rw-topbar">
              <div style={{ display: "flex", alignItems: "center", gap: 6 }}>
                <h2 className="rw-section-title">
                  实验草稿 ({activeStrategies.length}/{rules.length})
                </h2>
                <span className="rw-badge">不影响生产</span>
              </div>
              <div className="rw-controls">
                <button
                  type="button"
                  className="rw-btn"
                  onClick={importProdRules}
                >
                  重置生产副本
                </button>
                <button
                  type="button"
                  className="rw-btn"
                  onClick={() => {
                    setRules([]);
                    setEditingUid(null);
                    setDraftInitialized(true);
                  }}
                >
                  清空
                </button>
              </div>
            </div>

            <div className="rw-grid-2">
              <label className="rw-field-label">
                分桶宽度 (%)
                <input
                  className="rw-input rw-mono"
                  value={bucketDraft}
                  onChange={(e) => setBucketDraft(e.target.value)}
                />
              </label>
              <label className="rw-field-label">
                预热天数
                <input
                  className="rw-input rw-mono"
                  value={warmupDraft}
                  onChange={(e) => setWarmupDraft(e.target.value)}
                />
              </label>
            </div>

            {/* 四维切换标签页 */}
            <div
              className="rw-dim-tabs"
              role="tablist"
              aria-label="筹码策略四维分类"
            >
              {CHIP_DIMENSIONS.map((dim) => {
                const count = dimCounts[dim.key];
                const isActive = activeDim === dim.key;
                return (
                  <button
                    key={dim.key}
                    type="button"
                    role="tab"
                    aria-selected={isActive}
                    className={`rw-dim-tab rw-dim-${dim.key}${isActive ? " active" : ""}`}
                    onClick={() => handleSelectDim(dim.key)}
                  >
                    <span>{dim.title}</span>
                    <span className="rw-dim-count rw-mono">
                      {count.enabled}/{count.total}
                    </span>
                  </button>
                );
              })}
            </div>

            <div
              className="rw-controls"
              style={{ justifyContent: "space-between" }}
            >
              <button
                type="button"
                className="rw-btn rw-btn-primary"
                onClick={addBlankRuleInDim}
              >
                + 新建{activeDimSpec.title}
              </button>
              <div className="rw-controls">
                <button
                  type="button"
                  className="rw-btn"
                  onClick={() =>
                    setRules((prev) =>
                      prev.map((r) =>
                        r.holder === activeDimSpec.holder &&
                        r.direction === activeDimSpec.direction
                          ? { ...r, enabled: true }
                          : r,
                      ),
                    )
                  }
                >
                  本维全开
                </button>
                <button
                  type="button"
                  className="rw-btn"
                  onClick={() =>
                    setRules((prev) =>
                      prev.map((r) =>
                        r.holder === activeDimSpec.holder &&
                        r.direction === activeDimSpec.direction
                          ? { ...r, enabled: false }
                          : r,
                      ),
                    )
                  }
                >
                  本维全关
                </button>
              </div>
            </div>

            {/* 当前维度规则列表 */}
            <div className="rw-chip-list">
              {dimRules.length === 0 ? (
                <div className="rw-muted" style={{ fontSize: 12, padding: 8 }}>
                  「{activeDimSpec.title}」暂无规则。点击上方按钮新建，或重置生产副本。
                </div>
              ) : (
                dimRules.map((r) => (
                  <div
                    key={r.uid}
                    className="rw-chip-row"
                    style={{
                      borderColor:
                        r.uid === editingUid
                          ? "var(--accent, #2563eb)"
                          : undefined,
                      cursor: "pointer",
                      opacity: r.enabled ? 1 : 0.55,
                    }}
                    onClick={() => setEditingUid(r.uid)}
                  >
                    <input
                      type="checkbox"
                      checked={r.enabled}
                      onClick={(e) => e.stopPropagation()}
                      onChange={(e) =>
                        setRules((prev) =>
                          prev.map((it) =>
                            it.uid === r.uid
                              ? { ...it, enabled: e.target.checked }
                              : it,
                          ),
                        )
                      }
                    />
                    <span
                      style={{
                        flex: 1,
                        overflow: "hidden",
                        textOverflow: "ellipsis",
                        whiteSpace: "nowrap",
                      }}
                      title={r.name}
                    >
                      {r.name}
                    </span>
                    <span
                      className={`rw-mono ${parseNumDraft(r.biasDraft, r.bias) < 0 ? "rw-neg" : ""}`}
                    >
                      {r.biasDraft}
                    </span>
                    <button
                      type="button"
                      className="rw-btn"
                      style={{ padding: "1px 5px" }}
                      onClick={(e) => {
                        e.stopPropagation();
                        setRules((prev) =>
                          prev.filter((it) => it.uid !== r.uid),
                        );
                        if (editingUid === r.uid) setEditingUid(null);
                      }}
                    >
                      ✕
                    </button>
                  </div>
                ))
              )}
            </div>

            {/* 选中规则完整编辑面板 */}
            {editingRule ? (
              <div className="rw-drawer-box">
                <strong>编辑行为规则</strong>
                <input
                  className="rw-input"
                  placeholder="规则名称"
                  value={editingRule.name}
                  onChange={(e) =>
                    setRules((prev) =>
                      prev.map((it) =>
                        it.uid === editingRule.uid
                          ? { ...it, name: e.target.value }
                          : it,
                      ),
                    )
                  }
                />
                <div className="rw-controls">
                  <select
                    className="rw-select"
                    value={editingRule.holder}
                    onChange={(e) => {
                      const nextHolder = e.target.value as CyqChenHolder;
                      setRules((prev) =>
                        prev.map((it) =>
                          it.uid === editingRule.uid
                            ? { ...it, holder: nextHolder }
                            : it,
                        ),
                      );
                      setActiveDim(
                        `${nextHolder}-${editingRule.direction}` as ChipDimKey,
                      );
                    }}
                  >
                    <option value="main">主力 (main)</option>
                    <option value="retail">散户 (retail)</option>
                  </select>
                  <select
                    className="rw-select"
                    value={editingRule.direction}
                    onChange={(e) => {
                      const nextDir = e.target.value as CyqChenDirection;
                      setRules((prev) =>
                        prev.map((it) =>
                          it.uid === editingRule.uid
                            ? { ...it, direction: nextDir }
                            : it,
                        ),
                      );
                      setActiveDim(
                        `${editingRule.holder}-${nextDir}` as ChipDimKey,
                      );
                    }}
                  >
                    <option value="buy">买入 (buy)</option>
                    <option value="sell">卖出/惜售 (sell)</option>
                  </select>
                  <input
                    className="rw-input rw-mono"
                    style={{ width: 68 }}
                    placeholder="bias"
                    value={editingRule.biasDraft}
                    onChange={(e) =>
                      setRules((prev) =>
                        prev.map((it) =>
                          it.uid === editingRule.uid
                            ? { ...it, biasDraft: e.target.value }
                            : it,
                        ),
                      )
                    }
                  />
                </div>
                <textarea
                  className="rw-textarea"
                  rows={4}
                  placeholder="行为触发表达式 when，如：C > CYQ_MAC AND VR >= 1.5"
                  value={editingRule.when}
                  onChange={(e) =>
                    setRules((prev) =>
                      prev.map((it) =>
                        it.uid === editingRule.uid
                          ? { ...it, when: e.target.value }
                          : it,
                      ),
                    )
                  }
                />
              </div>
            ) : null}
          </section>
        </aside>

        {/* 右侧：Tab 1 个股逐K回放与博弈 / Tab 2 抽样池三维验收 */}
        <main className="rw-right">
          {modeTab === "stock" ? (
            <>
              <section className="rw-card" style={{ display: "flex", flexDirection: "column", gap: 10 }}>
                <div className="rw-section-head" style={{ marginBottom: 0 }}>
                  <div className="rw-controls">
                    <div className="rw-stock-search">
                      <GlobalStockSearch
                        inline
                        inlineLabel={`${selectedStock.name} ${getLookupDigits(selectedStock.ts_code) || selectedStock.ts_code}`}
                        selectedStock={selectedStock}
                        onSelect={(row) => setSelectedStock(row)}
                      />
                    </div>
                    <label>
                      起始日{" "}
                      <input
                        className="rw-input rw-mono"
                        style={{ width: 88 }}
                        placeholder="YYYYMMDD"
                        value={startDateInput}
                        onChange={(e) => setStartDateInput(e.target.value)}
                      />
                    </label>
                    <label>
                      结束日{" "}
                      <input
                        className="rw-input rw-mono"
                        style={{ width: 88 }}
                        placeholder="最新"
                        value={endDateInput}
                        onChange={(e) => setEndDateInput(e.target.value)}
                      />
                    </label>
                    <button
                      type="button"
                      className="rw-btn rw-btn-primary"
                      disabled={running}
                      onClick={() => void handleRunTrace()}
                    >
                      {running ? "回放中…" : "▶ 逐K回放"}
                    </button>
                  </div>
                  <div className="rw-controls">
                    {stockResult ? (
                      <DetailsLink
                        className="rw-btn"
                        tsCode={stockResult.resolvedTsCode}
                        tradeDate={selectedSnapshot?.tradeDate ?? stockResult.endDate}
                        sourcePath={sourcePath}
                        navigationItems={[
                          {
                            tsCode: stockResult.resolvedTsCode,
                            tradeDate:
                              selectedSnapshot?.tradeDate ?? stockResult.endDate,
                            sourcePath,
                            name:
                              stockResult.klinePayload?.watermark_name ||
                              selectedStock.name,
                          },
                        ]}
                      >
                        打开详情页
                      </DetailsLink>
                    ) : null}
                  </div>
                </div>

                {/* 可折叠高级参数：兜底卖出 / 来源基准日 / 旧筹码留存 */}
                <details className="rw-advanced-details">
                  <summary>
                    高级参数（兜底卖出 / 来源留存基准 / 旧筹码留存
                    {retentionEnabled ? " · 已启用" : ""}）
                  </summary>
                  <div className="rw-advanced-body">
                    <div className="rw-controls">
                      <label>
                        兜底卖出{" "}
                        <select
                          className="rw-select"
                          value={sellFallback}
                          onChange={(e) =>
                            setSellFallback(e.target.value as ChipSellFallback)
                          }
                        >
                          <option value="proportional">按比例 (proportional)</option>
                          <option value="retail_first">散户优先 (retail_first)</option>
                        </select>
                      </label>
                      <label>
                        来源留存基准日{" "}
                        <input
                          className="rw-input rw-mono"
                          style={{ width: 96 }}
                          placeholder="默认输出首日"
                          value={attributionAnchor}
                          onChange={(e) => setAttributionAnchor(e.target.value)}
                        />
                      </label>
                      <label style={{ display: "inline-flex", alignItems: "center", gap: 4 }}>
                        <input
                          type="checkbox"
                          checked={retentionEnabled}
                          onChange={(e) => setRetentionEnabled(e.target.checked)}
                        />
                        启用固定区间旧筹码留存
                      </label>
                    </div>
                    {retentionEnabled ? (
                      <div className="rw-controls">
                        <label>
                          锚点日{" "}
                          <input
                            className="rw-input rw-mono"
                            style={{ width: 92 }}
                            placeholder="YYYYMMDD"
                            value={retentionAnchor}
                            onChange={(e) => setRetentionAnchor(e.target.value)}
                          />
                        </label>
                        <label>
                          评估日{" "}
                          <input
                            className="rw-input rw-mono"
                            style={{ width: 92 }}
                            placeholder="YYYYMMDD"
                            value={retentionEvaluation}
                            onChange={(e) =>
                              setRetentionEvaluation(e.target.value)
                            }
                          />
                        </label>
                        <label>
                          低价{" "}
                          <input
                            className="rw-input rw-mono"
                            style={{ width: 72 }}
                            placeholder="前复权"
                            value={retentionLow}
                            onChange={(e) => setRetentionLow(e.target.value)}
                          />
                        </label>
                        <label>
                          高价{" "}
                          <input
                            className="rw-input rw-mono"
                            style={{ width: 72 }}
                            placeholder="前复权"
                            value={retentionHigh}
                            onChange={(e) => setRetentionHigh(e.target.value)}
                          />
                        </label>
                      </div>
                    ) : null}
                  </div>
                </details>

                {savedRuns.length > 1 ? (
                  <div className="rw-controls">
                    <span className="rw-muted">最近回放：</span>
                    {savedRuns.map((item) => (
                      <button
                        key={item.id}
                        type="button"
                        className="rw-btn"
                        style={{
                          padding: "2px 8px",
                          fontSize: 11,
                          borderColor:
                            stockResult === item.data
                              ? "var(--accent, #2563eb)"
                              : undefined,
                        }}
                        onClick={() => {
                          const last =
                            item.data.snapshots[item.data.snapshots.length - 1]
                              ?.tradeDate ?? "";
                          setSelectedStock(item.stock);
                          setStockResult(item.data);
                          setSelectedTradeDate(last);
                          setChartRevision((v) => v + 1);
                        }}
                      >
                        {item.label}
                      </button>
                    ))}
                  </div>
                ) : null}
              </section>

              {stockResult ? (
                <>
                  <div className="rw-detail-chart-host">
                    <CyqChenDetailChart
                      key={`${stockResult.resolvedTsCode}-${chartRevision}`}
                      ref={chartRef}
                      data={stockResult}
                      selectedTradeDate={
                        selectedSnapshot?.tradeDate ?? selectedTradeDate
                      }
                      onSelectTradeDate={setSelectedTradeDate}
                    />
                  </div>

                  {/* 下方统一分析面板：随主图准线实时定位 */}
                  <section className="rw-card rw-battle-card">
                    <div className="rw-section-head" style={{ marginBottom: 0 }}>
                      <div className="rw-controls">
                        <div className="rw-seg">
                          {availableDetailTabs.map((tab) => (
                            <button
                              key={tab.key}
                              type="button"
                              className={`rw-seg-btn ${activeDetailSubTab === tab.key ? "active" : ""}`}
                              onClick={() => setDetailSubTab(tab.key)}
                            >
                              {tab.label}
                            </button>
                          ))}
                        </div>
                        {selectedSnapshot ? (
                          <span className="rw-mono rw-muted">
                            收 {selectedSnapshot.close.toFixed(2)}
                          </span>
                        ) : null}
                      </div>
                      <div className="rw-controls">
                        <button
                          type="button"
                          className="rw-btn"
                          disabled={selectedSnapshotIndex <= 0}
                          onClick={() => stepSelectedDate(-1)}
                        >
                          ◀ 上一日
                        </button>
                        <select
                          className="rw-select rw-mono"
                          aria-label="定位交易日"
                          value={selectedSnapshot?.tradeDate ?? ""}
                          onChange={(e) => selectDateSynced(e.target.value)}
                        >
                          {stockResult.snapshots
                            .filter((s) => s.tradeDate)
                            .map((s) => (
                              <option key={s.tradeDate!} value={s.tradeDate!}>
                                {s.tradeDate}
                              </option>
                            ))}
                        </select>
                        <button
                          type="button"
                          className="rw-btn"
                          disabled={
                            selectedSnapshotIndex < 0 ||
                            selectedSnapshotIndex >=
                              stockResult.snapshots.length - 1
                          }
                          onClick={() => stepSelectedDate(1)}
                        >
                          下一日 ▶
                        </button>
                      </div>
                    </div>

                    {/* Tab 1: 主散博弈 */}
                    {activeDetailSubTab === "battle" ? (
                      selectedSnapshot && flow ? (
                        <>
                          <div className="rw-battle-bars">
                            <div className="rw-battle-bar-block">
                              <div className="rw-battle-bar-head">
                                <span className="rw-pos">
                                  主力买入 {flow.mainBought.toFixed(2)} (
                                  {mainBuyPct.toFixed(1)}%)
                                </span>
                                <span className="rw-muted">买方博弈</span>
                                <span className="rw-battle-retail">
                                  散户买入 {flow.retailBought.toFixed(2)} (
                                  {(100 - mainBuyPct).toFixed(1)}%)
                                </span>
                              </div>
                              <div className="rw-battle-track">
                                <div
                                  className="rw-battle-fill-main"
                                  style={{ width: `${mainBuyPct}%` }}
                                />
                                <div
                                  className="rw-battle-fill-retail"
                                  style={{ width: `${100 - mainBuyPct}%` }}
                                />
                              </div>
                            </div>

                            <div className="rw-battle-bar-block">
                              <div className="rw-battle-bar-head">
                                <span className="rw-pos">
                                  主力卖出 {flow.mainSold.toFixed(2)} (
                                  {mainSellPct.toFixed(1)}%)
                                </span>
                                <span className="rw-muted">
                                  卖方博弈 · 规则 {flow.ruleSold.toFixed(2)} / 兜底{" "}
                                  {flow.fallbackSold.toFixed(2)}
                                </span>
                                <span className="rw-battle-retail">
                                  散户卖出 {flow.retailSold.toFixed(2)} (
                                  {(100 - mainSellPct).toFixed(1)}%)
                                </span>
                              </div>
                              <div className="rw-battle-track">
                                <div
                                  className="rw-battle-fill-main"
                                  style={{ width: `${mainSellPct}%` }}
                                />
                                <div
                                  className="rw-battle-fill-retail"
                                  style={{ width: `${100 - mainSellPct}%` }}
                                />
                              </div>
                            </div>
                          </div>

                          <div className="rw-battle-metrics">
                            <div className="rw-battle-metric">
                              <span className="rw-muted">主力净买</span>
                              <strong
                                className={`rw-mono ${(mainNetBuy ?? 0) >= 0 ? "rw-pos" : "rw-neg"}`}
                              >
                                {fmtPct(mainNetBuy, 2, "")}
                                {renderDelta(mainNetBuy, baseMainNetBuy, "")}
                              </strong>
                            </div>
                            <div className="rw-battle-metric">
                              <span className="rw-muted">散户净买</span>
                              <strong
                                className={`rw-mono ${(retailNetBuy ?? 0) >= 0 ? "rw-pos" : "rw-neg"}`}
                              >
                                {fmtPct(retailNetBuy, 2, "")}
                              </strong>
                            </div>
                            <div className="rw-battle-metric">
                              <span className="rw-muted">主力库存 Q</span>
                              <strong className="rw-mono">
                                {fmtPlain(selectedSnapshot.mainKnownTotal, 2)}
                                {renderDelta(
                                  selectedSnapshot.mainKnownTotal,
                                  baselineSnapshot?.mainKnownTotal,
                                  "",
                                )}
                              </strong>
                            </div>
                            <div className="rw-battle-metric">
                              <span className="rw-muted">成本偏离 G</span>
                              <strong className="rw-mono">
                                {fmtPct(selectedSnapshot.mainCostGap, 1)}
                                {renderDelta(
                                  selectedSnapshot.mainCostGap,
                                  baselineSnapshot?.mainCostGap,
                                  "%",
                                )}
                              </strong>
                            </div>
                            <div className="rw-battle-metric">
                              <span className="rw-muted">近端+30% U</span>
                              <strong className="rw-mono">
                                {fmtPlain(selectedSnapshot.upperCostBurden, 1)}
                              </strong>
                            </div>
                            <div className="rw-battle-metric">
                              <span className="rw-muted">主力均价</span>
                              <strong className="rw-mono">
                                {selectedSnapshot.mainAvgCost > 0
                                  ? selectedSnapshot.mainAvgCost.toFixed(2)
                                  : "--"}
                              </strong>
                            </div>
                          </div>

                          <div className="rw-battle-quads">
                            {CHIP_DIMENSIONS.map((dim) => {
                              const list = triggersByDim[dim.key];
                              const volSum = list.reduce(
                                (acc, item) => acc + item.volume,
                                0,
                              );
                              return (
                                <div
                                  key={dim.key}
                                  className={`rw-battle-quad rw-quad-${dim.key}`}
                                >
                                  <div className="rw-battle-quad-head">
                                    <strong>{dim.title}</strong>
                                    <span className="rw-mono rw-muted">
                                      触发 {list.length} 条 · 成交{" "}
                                      {volSum.toFixed(2)} 份
                                    </span>
                                  </div>
                                  {list.length === 0 ? (
                                    <div className="rw-battle-empty">
                                      当日无策略触发
                                    </div>
                                  ) : (
                                    <div className="rw-battle-trigger-list">
                                      {list.map((t) => {
                                        const isSuppress = t.effectiveBias < 0;
                                        return (
                                          <button
                                            key={`${t.ruleIndex}-${t.name}`}
                                            type="button"
                                            className="rw-battle-trigger-row"
                                            onClick={() =>
                                              focusRuleFromTrigger(t)
                                            }
                                            title="点击定位到左侧该规则进行编辑"
                                          >
                                            <span className="rw-battle-trigger-name">
                                              {t.name}
                                            </span>
                                            <span className="rw-battle-trigger-meta rw-mono">
                                              <span
                                                className={`rw-badge ${isSuppress ? "rw-badge-warn" : ""}`}
                                              >
                                                {isSuppress ? "抑制 " : "bias "}
                                                {t.effectiveBias > 0 ? "+" : ""}
                                                {t.effectiveBias.toFixed(2)}
                                              </span>
                                              {t.direction === "sell" ? (
                                                <span className="rw-muted">
                                                  {t.triggeredBuckets}/
                                                  {t.totalBuckets}桶
                                                </span>
                                              ) : null}
                                              <strong>
                                                {t.volume.toFixed(2)}份
                                              </strong>
                                            </span>
                                          </button>
                                        );
                                      })}
                                    </div>
                                  )}
                                </div>
                              );
                            })}
                          </div>
                        </>
                      ) : (
                        <div className="rw-muted" style={{ fontSize: 12 }}>
                          当前日期无筹码流向数据。
                        </div>
                      )
                    ) : null}

                    {/* Tab 2: 建仓来源 */}
                    {activeDetailSubTab === "sources" && stockResult.attribution ? (
                      <div style={{ display: "flex", flexDirection: "column", gap: 8 }}>
                        <div className="rw-topbar">
                          <span className="rw-muted" style={{ fontSize: 12 }}>
                            留存基准 {stockResult.attribution.anchorDate} · 单位：每100份模型库存（随主图准线更新）
                          </span>
                          <select
                            className="rw-select"
                            aria-label="筹码来源持有方"
                            value={sourceHolder}
                            onChange={(e) =>
                              setSourceHolder(e.target.value as CyqChenHolder)
                            }
                          >
                            <option value="main">主力来源</option>
                            <option value="retail">散户来源</option>
                          </select>
                        </div>
                        {stockResult.attribution.unavailableReason ? (
                          <div className="rw-error">
                            {stockResult.attribution.unavailableReason}
                          </div>
                        ) : null}
                        {selectedAttrDay ? (
                          <div className="rw-table-wrap">
                            <table className="rw-table">
                              <thead>
                                <tr>
                                  <th>建仓来源</th>
                                  <th>当前库存</th>
                                  <th>原批次剩余 / 留存率</th>
                                  <th>后续补入</th>
                                  <th>当日买入 (累计)</th>
                                  <th>当日卖出 (累计)</th>
                                </tr>
                              </thead>
                              <tbody>
                                {selectedAttrDay.sources
                                  .filter((s) => s.holder === sourceHolder)
                                  .map((s, idx) => (
                                    <tr key={`${s.ruleIndex ?? s.kind}-${idx}`}>
                                      <td>
                                        <strong>{s.name}</strong>
                                        {s.kind === "initial" ? (
                                          <span className="rw-muted" style={{ marginLeft: 6, fontSize: 11 }}>
                                            起点前未知
                                          </span>
                                        ) : null}
                                      </td>
                                      <td className="rw-mono">
                                        <strong>{s.remaining.toFixed(2)}</strong>
                                      </td>
                                      <td className="rw-mono">
                                        {s.oldRemaining == null
                                          ? "--"
                                          : s.oldRemaining.toFixed(2)}
                                        {s.anchorMass != null &&
                                        s.anchorMass > 0 &&
                                        s.oldRemaining != null ? (
                                          <span className="rw-muted" style={{ marginLeft: 6 }}>
                                            (
                                            {(
                                              (s.oldRemaining / s.anchorMass) *
                                              100
                                            ).toFixed(1)}
                                            %)
                                          </span>
                                        ) : null}
                                      </td>
                                      <td className="rw-mono">
                                        {s.addedRemaining == null
                                          ? "--"
                                          : s.addedRemaining.toFixed(2)}
                                      </td>
                                      <td className="rw-mono">
                                        {s.bought.toFixed(2)}{" "}
                                        <span className="rw-muted">
                                          (
                                          {s.kind === "initial"
                                            ? "--"
                                            : s.totalBought.toFixed(2)}
                                          )
                                        </span>
                                      </td>
                                      <td className="rw-mono">
                                        {s.sold.toFixed(2)}{" "}
                                        <span className="rw-muted">
                                          ({s.totalSold.toFixed(2)})
                                        </span>
                                      </td>
                                    </tr>
                                  ))}
                              </tbody>
                            </table>
                          </div>
                        ) : (
                          <div className="rw-muted" style={{ fontSize: 12 }}>
                            当前日期没有来源数据。
                          </div>
                        )}
                      </div>
                    ) : null}

                    {/* Tab 3: 年龄与基础成本 */}
                    {activeDetailSubTab === "age_basis" ? (
                      <div style={{ display: "flex", flexDirection: "column", gap: 12 }}>
                        {selectedSnapshot?.ageSummary ? (
                          <div style={{ display: "flex", flexDirection: "column", gap: 8 }}>
                            <div className="rw-topbar">
                              <strong>
                                模型持仓年龄（报价日） ·{" "}
                                {selectedSnapshot.tradeDate}
                              </strong>
                              <span className="rw-muted" style={{ fontSize: 12 }}>
                                观察起点{" "}
                                {selectedSnapshot.ageSummary
                                  .observationStartDate ?? "未记录"}
                                ，共 {selectedSnapshot.ageSummary.observedDays}{" "}
                                次报价
                              </span>
                            </div>
                            <div
                              className="rw-age-bar"
                              aria-label="年龄分布，分母为全部模型库存"
                            >
                              {selectedSnapshot.ageSummary.masses.map(
                                (mass, idx) => (
                                  <span
                                    key={idx}
                                    style={{
                                      flex: mass,
                                      background: AGE_BUCKET_COLORS[idx],
                                    }}
                                    title={`${AGE_BUCKET_LABELS[idx]}：${formatRatioPercent(mass / selectedSnapshot.ageSummary!.totalMass)}`}
                                  />
                                ),
                              )}
                            </div>
                            <div className="rw-battle-metrics">
                              {selectedSnapshot.ageSummary.masses.map(
                                (mass, idx) => (
                                  <div key={idx} className="rw-battle-metric">
                                    <span className="rw-muted">
                                      {AGE_BUCKET_LABELS[idx]}
                                    </span>
                                    <strong className="rw-mono">
                                      {formatRatioPercent(
                                        mass /
                                          selectedSnapshot.ageSummary!.totalMass,
                                      )}
                                    </strong>
                                  </div>
                                ),
                              )}
                            </div>
                            <div className="rw-muted" style={{ fontSize: 12 }}>
                              NEW5：
                              {selectedSnapshot.ageSummary.new5Pct == null
                                ? "观察不足5次"
                                : `${fmtPlain(selectedSnapshot.ageSummary.new5Pct, 2)} 个百分点`}
                              ；KNOWN_GE20：
                              {selectedSnapshot.ageSummary.knownGe20Pct == null
                                ? "观察不足21次"
                                : `${fmtPlain(selectedSnapshot.ageSummary.knownGe20Pct, 2)} 个百分点`}
                              。
                            </div>
                          </div>
                        ) : null}

                        {selectedBasisDay ? (
                          <div style={{ display: "flex", flexDirection: "column", gap: 8 }}>
                            <div className="rw-topbar">
                              <strong>
                                基础成本（身份中性） ·{" "}
                                {selectedBasisDay.tradeDate}
                              </strong>
                              <span className="rw-muted" style={{ fontSize: 12 }}>
                                模拟起点 {stockResult.basis?.simulationStartDate}
                              </span>
                            </div>
                            {selectedBasisDay.values ? (
                              <>
                                <div className="rw-battle-metrics">
                                  <div className="rw-battle-metric">
                                    <span className="rw-muted">成交成本质量 K</span>
                                    <strong className="rw-mono">
                                      {formatRatioPercent(
                                        selectedBasisDay.values.knownMass,
                                      )}
                                    </strong>
                                  </div>
                                  <div className="rw-battle-metric">
                                    <span className="rw-muted">未知成本质量 U</span>
                                    <strong className="rw-mono">
                                      {formatRatioPercent(
                                        selectedBasisDay.values.unknownMass,
                                      )}
                                    </strong>
                                  </div>
                                  <div className="rw-battle-metric">
                                    <span className="rw-muted">成交条件均价</span>
                                    <strong className="rw-mono">
                                      {fmtPlain(
                                        selectedBasisDay.values.knownAvgCost,
                                        2,
                                      )}
                                    </strong>
                                  </div>
                                  <div className="rw-battle-metric">
                                    <span className="rw-muted">获利盘可行范围</span>
                                    <strong className="rw-mono">
                                      {formatRatioPercent(
                                        selectedBasisDay.values.profitLower,
                                      )}
                                      —
                                      {formatRatioPercent(
                                        selectedBasisDay.values.profitUpper,
                                      )}
                                    </strong>
                                  </div>
                                </div>
                                <div className="rw-muted" style={{ fontSize: 12 }}>
                                  未知来源：
                                  {selectedBasisDay.values.unknownSources
                                    .map(
                                      (u) =>
                                        `${u.source === "initial" ? "起点前库存" : u.source} ${formatRatioPercent(u.mass)}`,
                                    )
                                    .join("；")}
                                </div>
                                {selectedBasisDay.issues.length > 0 ? (
                                  <details className="rw-advanced-details">
                                    <summary>
                                      数据质量提示（
                                      {selectedBasisDay.issues.length} 条）
                                    </summary>
                                    <ul style={{ margin: "6px 0 0 18px", fontSize: 12 }}>
                                      {selectedBasisDay.issues.map(
                                        (issue, idx) => (
                                          <li key={idx}>
                                            {issue.detectedDate}：{issue.reason}
                                            ；疑似起点 {issue.possibleFrom}
                                          </li>
                                        ),
                                      )}
                                    </ul>
                                  </details>
                                ) : null}
                              </>
                            ) : (
                              <div className="rw-muted" style={{ fontSize: 12 }}>
                                基础成本未发布：本次计算未能形成有效的条件分布。
                              </div>
                            )}
                          </div>
                        ) : null}
                      </div>
                    ) : null}

                    {/* Tab 4: 筹码分桶明细 */}
                    {activeDetailSubTab === "bins" ? (
                      <div
                        className="rw-table-wrap"
                        style={{ maxHeight: 300, overflowY: "auto" }}
                      >
                        <table className="rw-table">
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
                            {(selectedSnapshot?.bins ?? []).map(
                              (bin: CyqChenBin) => (
                                <tr key={bin.index}>
                                  <td className="rw-mono">
                                    {bin.price.toFixed(2)}
                                  </td>
                                  <td className="rw-mono">
                                    {bin.priceLow.toFixed(2)} -{" "}
                                    {bin.priceHigh.toFixed(2)}
                                  </td>
                                  <td className="rw-mono">
                                    {bin.mainChip.toFixed(4)}
                                  </td>
                                  <td className="rw-mono">
                                    {bin.retailChip.toFixed(4)}
                                  </td>
                                  <td className="rw-mono">
                                    {bin.totalChip.toFixed(4)}
                                  </td>
                                </tr>
                              ),
                            )}
                          </tbody>
                        </table>
                      </div>
                    ) : null}

                    {/* Tab 5: 固定区间旧筹码留存 */}
                    {activeDetailSubTab === "retention" &&
                    stockResult.retention ? (
                      <div style={{ display: "flex", flexDirection: "column", gap: 8 }}>
                        <div className="rw-topbar">
                          <strong>
                            固定区间旧筹码留存 ·{" "}
                            {stockResult.retention.request.anchorDate} →{" "}
                            {stockResult.retention.request.evaluationDate}
                          </strong>
                          <span className="rw-muted" style={{ fontSize: 12 }}>
                            前复权成本区{" "}
                            {fmtPlain(stockResult.retention.actualPriceLow, 2)}—
                            {fmtPlain(stockResult.retention.actualPriceHigh, 2)} ·
                            间隔 {stockResult.retention.quoteUpdates ?? "--"} 次报价
                          </span>
                        </div>
                        {stockResult.retention.unavailableReason ? (
                          <div className="rw-error">
                            {stockResult.retention.unavailableReason}
                          </div>
                        ) : (
                          <div className="rw-battle-metrics">
                            <div className="rw-battle-metric">
                              <span className="rw-muted">锚点质量</span>
                              <strong className="rw-mono">
                                {fmtPlain(stockResult.retention.anchorMass, 2)}
                              </strong>
                            </div>
                            <div className="rw-battle-metric">
                              <span className="rw-muted">旧批次剩余</span>
                              <strong className="rw-mono">
                                {fmtPlain(stockResult.retention.oldRemaining, 2)}
                              </strong>
                            </div>
                            <div className="rw-battle-metric">
                              <span className="rw-muted">区间当前总量</span>
                              <strong className="rw-mono">
                                {fmtPlain(stockResult.retention.currentMass, 2)}
                              </strong>
                            </div>
                            <div className="rw-battle-metric">
                              <span className="rw-muted">锚点后补入</span>
                              <strong className="rw-mono">
                                {fmtPlain(stockResult.retention.addedMass, 2)}
                              </strong>
                            </div>
                            <div className="rw-battle-metric">
                              <span className="rw-muted">留存率</span>
                              <strong className="rw-mono">
                                {stockResult.retention.retentionRatio == null
                                  ? "无锚点库存"
                                  : formatRatioPercent(
                                      stockResult.retention.retentionRatio,
                                    )}
                              </strong>
                            </div>
                            <div className="rw-battle-metric">
                              <span className="rw-muted">补入占比</span>
                              <strong className="rw-mono">
                                {stockResult.retention.addedRatio == null
                                  ? "无当前库存"
                                  : formatRatioPercent(
                                      stockResult.retention.addedRatio,
                                    )}
                              </strong>
                            </div>
                          </div>
                        )}
                      </div>
                    ) : null}
                  </section>
                </>
              ) : (
                <section className="rw-card">
                  <div
                    className="rw-muted"
                    style={{ padding: 24, fontSize: 12 }}
                  >
                    在左侧按四维维护好筹码规则后，用上方搜索框选择股票并点击「逐K回放」，即可在主图中拖动准线核对每日主散博弈、建仓来源、持仓年龄与分桶明细。
                  </div>
                </section>
              )}
            </>
          ) : (
            <>
              <section className="rw-card">
                <div className="rw-topbar">
                  <div className="rw-controls">
                    <label>
                      抽样池{" "}
                      <select
                        className="rw-select"
                        value={poolTier}
                        onChange={(e) =>
                          setPoolTier(
                            e.target.value as "fast" | "std" | "stored",
                          )
                        }
                      >
                        <option value="fast">64股实时回放</option>
                        <option value="std">128股实时回放</option>
                        <option value="stored">512股读已落库</option>
                      </select>
                    </label>
                    <button
                      type="button"
                      className="rw-btn rw-btn-primary"
                      disabled={running}
                      onClick={() => void handleRunPool()}
                    >
                      {running ? "回放验收中…" : "▶ 运行三维配对验收"}
                    </button>
                  </div>
                  <span className="rw-mono rw-muted">
                    Q_med: {fmtPlain(poolResult?.qMed, 2)}
                    {renderDelta(poolResult?.qMed, basePoolResult?.qMed, "")}
                  </span>
                </div>
              </section>

              <section className="rw-card">
                <div className="rw-section-head">
                  <h3 className="rw-section-title">
                    三维优势区间三期稳定性验收
                  </h3>
                </div>
                <div className="rw-table-wrap">
                  <table className="rw-table">
                    <thead>
                      <tr>
                        <th>区间</th>
                        <th>定义</th>
                        <th>样本数</th>
                        <th>各期残差</th>
                        <th>各期冲高(pp)</th>
                        <th>正季比</th>
                      </tr>
                    </thead>
                    <tbody>
                      {(poolResult?.chipZones ?? []).map((z) => (
                        <tr key={z.name}>
                          <td>{z.name}</td>
                          <td className="rw-mono rw-muted">{z.ruleDesc}</td>
                          <td className="rw-mono">
                            {z.count.toLocaleString()}
                          </td>
                          <td className="rw-mono">
                            {z.periodRes.map((v) => fmtPct(v)).join(" / ")}
                          </td>
                          <td className="rw-mono">
                            {z.periodSurge
                              .map((v) => fmtPct(v, 2, ""))
                              .join(" / ")}
                          </td>
                          <td className="rw-mono">
                            {z.quarterPos}/{z.quarterTotal}
                          </td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              </section>

              <div className="rw-charts-row">
                <section className="rw-card">
                  <div className="rw-section-head">
                    <h3 className="rw-section-title">单维 Q/G/U 连续响应</h3>
                    <div className="rw-controls">
                      <select
                        className="rw-select"
                        value={axis1dX}
                        onChange={(e) => setAxis1dX(e.target.value)}
                      >
                        <option value="CYQ_Q">CYQ_Q</option>
                        <option value="CYQ_G">CYQ_G</option>
                        <option value="CYQ_U">CYQ_U</option>
                      </select>
                      <select
                        className="rw-select"
                        value={axis1dY}
                        onChange={(e) =>
                          setAxis1dY(
                            e.target.value as "res" | "surge" | "loss",
                          )
                        }
                      >
                        <option value="surge">15%冲高(pp)</option>
                        <option value="res">10日超额(%)</option>
                        <option value="loss">大亏率(%)</option>
                      </select>
                    </div>
                  </div>
                  <Response1DCanvas data={poolResult?.response1d} />
                </section>

                <section className="rw-card">
                  <div className="rw-section-head">
                    <h3 className="rw-section-title">二维筹码结构热力图</h3>
                    <div className="rw-controls">
                      <select
                        className="rw-select"
                        value={axis2dY}
                        onChange={(e) => setAxis2dY(e.target.value)}
                      >
                        <option value="CYQ_Q">行: Q</option>
                        <option value="CYQ_U">行: U</option>
                      </select>
                      <select
                        className="rw-select"
                        value={axis2dX}
                        onChange={(e) => setAxis2dX(e.target.value)}
                      >
                        <option value="CYQ_G">列: G</option>
                        <option value="CYQ_Q">列: Q</option>
                      </select>
                      <select
                        className="rw-select"
                        value={heatMetric}
                        onChange={(e) =>
                          setHeatMetric(
                            e.target.value as
                              | "min"
                              | "mean"
                              | "surge"
                              | "count",
                          )
                        }
                      >
                        <option value="surge">冲高(pp)</option>
                        <option value="min">最弱超额</option>
                        <option value="mean">均值</option>
                        <option value="count">样本数</option>
                      </select>
                    </div>
                  </div>
                  <Heatmap2DTable
                    data={poolResult?.heatmap2d}
                    metric={heatMetric}
                  />
                </section>
              </div>
            </>
          )}
        </main>
      </div>

      <ConfirmDialog
        open={confirmSaveProdOpen}
        title="确认将实验筹码规则覆盖到生产？"
        message={`即将把当前启用的 ${activeStrategies.length} 条筹码行为规则写入生产文件 chip_change_rule.toml。此操作会替换当前生产筹码规则，建议先确认单股核对与抽样池三维验收结果。`}
        confirmText="确认写入生产"
        cancelText="取消"
        onCancel={() => setConfirmSaveProdOpen(false)}
        onConfirm={() => {
          setConfirmSaveProdOpen(false);
          void handleSaveToProd();
        }}
      />
    </div>
  );
}
