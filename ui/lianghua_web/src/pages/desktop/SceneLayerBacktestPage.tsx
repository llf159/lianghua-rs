import { Fragment, useEffect, useMemo, useState } from "react";
import { Link } from "react-router-dom";
import { ensureManagedSourcePath } from "../../apis/managedSource";
import { getStrategyManagePage, type StrategyManageRuleItem } from "../../apis/strategyManage";
import {
  getCachedRuleLayerBacktestDetail,
  getRuleLayerBacktestDefaults,
  runRankLayerBacktest,
  runTransientRankLayerBacktest,
  runTransientRuleLayerBacktest,
  runTransientSceneLayerBacktest,
  getSceneLayerBacktestDefaults,
  runRuleLayerBacktest,
  runSceneLayerBacktest,
  type RankLayerBacktestData,
  type RankLayerMethod,
  type RankLayerSampleGroup,
  type RuleValidationComboResult,
  type RuleDecayValidation,
  type RuleLayerBacktestData,
  type RuleLayerRuleSummary,
  type SceneLayerBacktestData,
} from "../../apis/strategyTrigger";
import {
  TableSortButton,
  getAriaSort,
  useTableSort,
  type SortDefinition,
} from "../../shared/tableSort";
import {
  readStoredBacktestHighlightSettings,
  shouldHighlightBacktestMetric,
  type BacktestHighlightMetric,
} from "../../shared/backtestHighlightSettings";
import { readStoredSourcePath } from "../../shared/storage";
import { useConceptExclusions } from "../../shared/conceptExclusions";
import {
  STOCK_PICK_BOARD_OPTIONS,
  buildBoardFilterOptions,
} from "../../shared/stockPickShared";
import {
  compactDateToInput,
  formatDateLabel,
  formatNumber,
  formatBacktestValue,
  formatProfitLossRatio,
  formatRate,
  normalizeDateInput,
  parseOptionalNumberInput,
} from "../../shared/backtestFormat";
import {
  INDEX_OPTIONS,
  RANK_LAYER_METHOD_OPTIONS,
  readStoredBacktestCommonParams,
  writeStoredBacktestCommonParams,
} from "../../shared/backtestCommonParams";
import {
  VALIDATION_DEFAULT_SAMPLE_LIMIT,
  compactRuleLayerBacktestPayload,
  resolveResidualDirection,
  type ExpressionValidationContext,
  type ValidationDirection,
} from "../../shared/expressionValidation";
import { ExpressionValidationSamplesPanel } from "./ExpressionValidationSamplesPage";
import { ExpressionCoreSummary } from "./components/expressionBacktest/ExpressionCoreSummary";
import { ExpressionReturnDistribution } from "./components/expressionBacktest/ExpressionReturnDistribution";
import { ExpressionIncremental } from "./components/expressionBacktest/ExpressionIncremental";
import { ExpressionLayerResult } from "./components/expressionBacktest/ExpressionLayerResult";
import { ExpressionSamplesCheck } from "./components/expressionBacktest/ExpressionSamplesCheck";
import { ExpressionSimilarity } from "./components/expressionBacktest/ExpressionSimilarity";
import { ExpressionWalkForward } from "./components/expressionBacktest/ExpressionWalkForward";
import { getRuleOverlapDiagnostics, type RuleOverlapData } from "../../apis/ruleOverlap";
import "./css/SceneLayerBacktestPage.css";
import "./css/ExpressionBacktestPage.css";
import "./css/ResearchWorkbench.css";

type RuleSummarySortKey =
  | "rule_name"
  | "point_count"
  | "profit_loss_ratio"
  | "avg_excess_residual_mean"
  | "avg_er_change"
  | "avg_contribution_score"
  | "avg_contribution_per_trigger"
  | "decay_20"
  | "ic_mean"
  | "icir"
  | "ic_t_value";

const RANK_LAYER_SAMPLE_LIMIT_PER_GROUP = 5;

function getRuleDecayValidation(
  row: { decay_validations?: RuleDecayValidation[] | null },
  windowDays: number,
): RuleDecayValidation | undefined {
  return (row.decay_validations ?? []).find((item) => item.window_days === windowDays);
}

function decayStatusClass(status?: string | null) {
  switch (status) {
    case "significant_decay":
    case "decay":
      return "scene-layer-decay-status-danger";
    case "weakening":
    case "weak":
      return "scene-layer-decay-status-warning";
    case "improving":
      return "scene-layer-decay-status-improving";
    case "stable":
      return "scene-layer-decay-status-stable";
    default:
      return "scene-layer-decay-status-insufficient";
  }
}

function formatDecayValidationTitle(
  item: RuleDecayValidation,
  valueLabel = "方向超额",
  metric: "residual_return" | "rise_amount" = "residual_return",
) {
  const dateRange = item.recent_start_date && item.recent_end_date
    ? `${formatDateLabel(item.recent_start_date)} ~ ${formatDateLabel(item.recent_end_date)}`
    : "--";
  return [
    `最近窗口：${dateRange}`,
    `近期${valueLabel}：${formatBacktestValue(item.recent_directional_excess_mean, metric, 4)}`,
    `此前${valueLabel}：${formatBacktestValue(item.prior_directional_excess_mean, metric, 4)}`,
    `变化：${formatBacktestValue(item.decay_change, metric, 4)}`,
    `Welch t值：${formatNumber(item.decay_t_value, 3)}`,
    `有效日：近期${item.recent_day_count} / 此前${item.prior_day_count}`,
  ].join("；");
}

function renderDecayValidations(
  validations: RuleDecayValidation[] | undefined,
  keyPrefix: string,
  valueLabel?: string,
  metric: "residual_return" | "rise_amount" = "residual_return",
) {
  const rows = validations ?? [];
  if (rows.length === 0) {
    return "--";
  }
  return (
    <div className="scene-layer-decay-list">
      {rows.map((item) => (
        <div
          key={`${keyPrefix}-decay-${item.window_days}`}
          className={`scene-layer-decay-item ${decayStatusClass(item.status)}`}
          title={formatDecayValidationTitle(item, valueLabel, metric)}
        >
          <span>{item.window_days}日</span>
          <strong>{item.status_label}</strong>
          <em>
            近 {formatBacktestValue(item.recent_directional_excess_mean, metric, 2)} / Δ {formatBacktestValue(item.decay_change, metric, 2)}
          </em>
        </div>
      ))}
    </div>
  );
}

function renderRuleDecayValidations(row: RuleLayerRuleSummary, metric: "residual_return" | "rise_amount") {
  const validations = row.decay_validations ?? [];
  if (validations.length === 0) {
    return "--";
  }
  return renderDecayValidations(validations, row.rule_name, undefined, metric);
}

function formatBacktestBoardLabel(value?: {
  resolved_board?: string | null;
  exclude_st_board?: boolean | null;
}) {
  return [value?.resolved_board ?? "不限", value?.exclude_st_board ? "排除ST" : ""]
    .filter(Boolean)
    .join(" / ");
}

function formatMarketValueRange(value?: {
  total_mv_min?: number | null;
  total_mv_max?: number | null;
}) {
  const minValue = value?.total_mv_min;
  const maxValue = value?.total_mv_max;
  if (
    (minValue === null || minValue === undefined || !Number.isFinite(minValue)) &&
    (maxValue === null || maxValue === undefined || !Number.isFinite(maxValue))
  ) {
    return "不限";
  }
  const minText = minValue !== null && minValue !== undefined && Number.isFinite(minValue)
    ? `${formatNumber(minValue, 0)}亿`
    : "-∞";
  const maxText = maxValue !== null && maxValue !== undefined && Number.isFinite(maxValue)
    ? `${formatNumber(maxValue, 0)}亿`
    : "+∞";
  return `${minText} ~ ${maxText}`;
}

function parseRankMarketValueBoundaries(raw: string): number[] | null {
  if (!raw.trim()) return [];
  const values = raw.trim().split(/[,，\s]+/).map(Number);
  if (values.some((value, index) => !Number.isFinite(value) || value <= 0 || (index > 0 && value <= values[index - 1]))) return null;
  return values;
}

export default function SceneLayerBacktestPage({ mode = "overall" }: { mode?: "overall" | "single" }) {
  const [overlapLoading, setOverlapLoading] = useState(false);
  const [overlapError, setOverlapError] = useState("");
  const [overlapResult, setOverlapResult] = useState<RuleOverlapData | null>(null);
  const { excludeStBoard } = useConceptExclusions();
  const storedCommonParams = useMemo(() => readStoredBacktestCommonParams(), []);
  const [sourcePath, setSourcePath] = useState(() => readStoredSourcePath());
  const [stockAdjType, setStockAdjType] = useState(storedCommonParams.stockAdjType);
  const [indexTsCode, setIndexTsCode] = useState<string>(storedCommonParams.indexTsCode);
  const [returnMetric, setReturnMetric] = useState(storedCommonParams.returnMetric);
  const [indexBeta, setIndexBeta] = useState(storedCommonParams.indexBeta);
  const [conceptBeta, setConceptBeta] = useState(storedCommonParams.conceptBeta);
  const [industryBeta, setIndustryBeta] = useState(storedCommonParams.industryBeta);
  const [startDateInput, setStartDateInput] = useState(storedCommonParams.startDateInput);
  const [endDateInput, setEndDateInput] = useState(storedCommonParams.endDateInput);
  const [minSamplesPerDay, setMinSamplesPerDay] = useState(storedCommonParams.minSamplesPerDay);
  const [minListedTradeDays, setMinListedTradeDays] = useState(storedCommonParams.minListedTradeDays);
  const [backtestPeriod, setBacktestPeriod] = useState(storedCommonParams.backtestPeriod);
  const [parallelBatchSize, setParallelBatchSize] = useState(storedCommonParams.parallelBatchSize);
  const [totalMvMin, setTotalMvMin] = useState(storedCommonParams.totalMvMin);
  const [totalMvMax, setTotalMvMax] = useState(storedCommonParams.totalMvMax);
  const [rankMarketValueBoundaries, setRankMarketValueBoundaries] = useState(() =>
    typeof window === "undefined" ? "50, 200" : window.localStorage.getItem("lh_rank_market_value_boundaries") ?? "50, 200",
  );
  const [rankLayerCount, setRankLayerCount] = useState(storedCommonParams.rankLayerCount);
  const [rankLayerMethod, setRankLayerMethod] = useState<RankLayerMethod>(
    storedCommonParams.rankLayerMethod,
  );
  const [requestedBoardFilter, setBacktestBoardFilter] = useState<
    (typeof STOCK_PICK_BOARD_OPTIONS)[number]
  >(storedCommonParams.backtestBoardFilter);

  const [loading, setLoading] = useState(false);
  const [initializing, setInitializing] = useState(false);
  const [error, setError] = useState("");
  const [rankLoading, setRankLoading] = useState(false);
  const [rankTransientLoading, setRankTransientLoading] = useState(false);
  const [rankError, setRankError] = useState("");
  const [rankResultView, setRankResultView] = useState("portfolios");
  const [rankQuarterTopK, setRankQuarterTopK] = useState("100");
  const [rankResult, setRankResult] = useState<RankLayerBacktestData | null>(null);
  const [rankLayerSampleModal, setRankLayerSampleModal] = useState<RankLayerSampleGroup | null>(null);
  const [result, setResult] = useState<SceneLayerBacktestData | null>(null);
  const [transientLoading, setTransientLoading] = useState(false);

  const [ruleLoading, setRuleLoading] = useState(false);
  const [ruleTransientLoading, setRuleTransientLoading] = useState(false);
  const [ruleError, setRuleError] = useState("");
  const [ruleResult, setRuleResult] = useState<RuleLayerBacktestData | null>(null);
  const [strategyRuleOptions, setStrategyRuleOptions] = useState<StrategyManageRuleItem[]>([]);
  const [ruleDetailCombo, setRuleDetailCombo] = useState<RuleValidationComboResult | null>(null);
  const [ruleDetailContext, setRuleDetailContext] = useState<ExpressionValidationContext | null>(
    null,
  );
  const [ruleDetailLoadingName, setRuleDetailLoadingName] = useState("");
  const heavyTaskRunning =
    loading ||
    transientLoading ||
    rankLoading ||
    rankTransientLoading ||
    ruleLoading ||
    ruleTransientLoading;
  const backtestBoardOptions = useMemo(
    () => buildBoardFilterOptions(STOCK_PICK_BOARD_OPTIONS, excludeStBoard),
    [excludeStBoard],
  );

  const backtestBoardFilter = backtestBoardOptions.includes(requestedBoardFilter) ? requestedBoardFilter : "全部";

  useEffect(() => {
    writeStoredBacktestCommonParams({
      stockAdjType,
      indexTsCode,
      indexBeta,
      returnMetric,
      conceptBeta,
      industryBeta,
      startDateInput,
      endDateInput,
      minSamplesPerDay,
      minListedTradeDays,
      backtestPeriod,
      parallelBatchSize,
      totalMvMin,
      totalMvMax,
      rankLayerCount,
      rankLayerMethod,
      backtestBoardFilter,
    });
  }, [
    stockAdjType,
    indexTsCode,
    indexBeta,
    returnMetric,
    conceptBeta,
    industryBeta,
    startDateInput,
    endDateInput,
    minSamplesPerDay,
    minListedTradeDays,
    backtestPeriod,
    parallelBatchSize,
    totalMvMin,
    totalMvMax,
    rankLayerCount,
    rankLayerMethod,
    backtestBoardFilter,
  ]);

  useEffect(() => {
    let cancelled = false;
    const init = async () => {
      setInitializing(true);
      try {
        const resolved = await ensureManagedSourcePath();
        if (cancelled) {
          return;
        }
        setSourcePath(resolved);

        let hasSceneDateDefaults = false;
        try {
          const sceneDefaults = await getSceneLayerBacktestDefaults(resolved);
          if (cancelled) {
            return;
          }
          hasSceneDateDefaults = Boolean(sceneDefaults.start_date && sceneDefaults.end_date);
          if (sceneDefaults.start_date && !storedCommonParams.startDateInput) {
            setStartDateInput(compactDateToInput(sceneDefaults.start_date));
          }
          if (sceneDefaults.end_date) {
            setEndDateInput(compactDateToInput(sceneDefaults.end_date));
          }
        } catch (sceneInitError) {
          if (!cancelled) {
            setError(`读取场景默认参数失败: ${String(sceneInitError)}`);
          }
        }

        try {
          const ruleDefaults = await getRuleLayerBacktestDefaults(resolved);
          if (cancelled) {
            return;
          }
          if (!hasSceneDateDefaults && ruleDefaults.start_date && !storedCommonParams.startDateInput) {
            setStartDateInput(compactDateToInput(ruleDefaults.start_date));
          }
          if (!hasSceneDateDefaults && ruleDefaults.end_date) {
            setEndDateInput(compactDateToInput(ruleDefaults.end_date));
          }
        } catch (ruleInitError) {
          if (!cancelled) {
            setRuleError(`读取策略默认参数失败: ${String(ruleInitError)}`);
          }
        }

        try {
          const managePage = await getStrategyManagePage(resolved);
          if (cancelled) {
            return;
          }
          const options = managePage.rules ?? [];
          setStrategyRuleOptions(options);
        } catch (strategyInitError) {
          if (!cancelled) {
            setRuleError(`读取策略编辑参数失败: ${String(strategyInitError)}`);
          }
        }
      } catch (initError) {
        if (!cancelled) {
          setError(`读取回测默认参数失败: ${String(initError)}`);
          setRuleError(`读取回测默认参数失败: ${String(initError)}`);
        }
      } finally {
        if (!cancelled) {
          setInitializing(false);
        }
      }
    };

    void init();
    return () => {
      cancelled = true;
    };
  }, [storedCommonParams]);

  const allSceneSummaries = result?.all_scene_summaries ?? [];
  const allRuleSummaries = ruleResult?.all_rule_summaries ?? [];
  const rankLayerSummaries = rankResult?.layer_summaries ?? [];
  const rankTopKSummaries = rankResult?.top_k_summaries ?? [];
  const rankTopKPeriodSummaries = rankResult?.top_k_period_summaries ?? [];
  const rankLayerSampleGroupByIndex = useMemo(() => {
    const groups = rankResult?.layer_sample_groups ?? [];
    return new Map(groups.map((item) => [item.layer_index, item]));
  }, [rankResult]);
  const backtestHighlightSettings = readStoredBacktestHighlightSettings();

  function metricHighlightClass(
    metric: BacktestHighlightMetric,
    value?: number | null,
  ) {
    return shouldHighlightBacktestMetric(metric, value, backtestHighlightSettings)
      ? "scene-layer-metric-hit"
      : undefined;
  }

  function residualMetricHighlightClass(
    value?: number | null,
    direction?: ValidationDirection | null,
  ) {
    const checkedValue = direction === "negative" && value !== null && value !== undefined
      ? -value
      : value;
    return metricHighlightClass("residual", checkedValue);
  }

  function renderResidualMetric(
    value: number | null | undefined,
    direction?: ValidationDirection | null,
  ) {
    const metric = ruleResult?.return_metric ?? "residual_return";
    const directionLabel = direction === "negative" ? "扣" : direction === "positive" ? "加" : null;
    return (
      <span className="scene-layer-residual-metric">
        <span>{formatBacktestValue(value, metric)}</span>
        {directionLabel ? (
          <span className={`scene-layer-residual-badge scene-layer-residual-badge-${direction}`}>
            {directionLabel}
          </span>
        ) : null}
      </span>
    );
  }

  useEffect(() => {
    if (!rankLayerSampleModal) {
      return;
    }

    const previousOverflow = document.body.style.overflow;
    const onKeyDown = (event: KeyboardEvent) => {
      if (event.key === "Escape") {
        setRankLayerSampleModal(null);
      }
    };

    document.body.style.overflow = "hidden";
    window.addEventListener("keydown", onKeyDown);
    return () => {
      window.removeEventListener("keydown", onKeyDown);
      document.body.style.overflow = previousOverflow;
    };
  }, [rankLayerSampleModal]);

  useEffect(() => {
    if (!ruleDetailCombo) {
      return;
    }

    const previousOverflow = document.body.style.overflow;
    const onKeyDown = (event: KeyboardEvent) => {
      if (event.key === "Escape") {
        closeRuleDetailModal();
      }
    };

    document.body.style.overflow = "hidden";
    window.addEventListener("keydown", onKeyDown);
    return () => {
      window.removeEventListener("keydown", onKeyDown);
      document.body.style.overflow = previousOverflow;
    };
  }, [ruleDetailCombo]);

  const ruleSummarySortDefinitions = useMemo(
    () =>
      ({
        rule_name: {
          value: (row: RuleLayerRuleSummary) => row.rule_name,
        },
        point_count: {
          value: (row: RuleLayerRuleSummary) => row.point_count,
        },
        profit_loss_ratio: {
          value: (row: RuleLayerRuleSummary) => row.profit_loss_ratio,
        },
        avg_excess_residual_mean: {
          value: (row: RuleLayerRuleSummary) => row.avg_excess_residual_mean,
        },
        avg_er_change: {
          value: (row: RuleLayerRuleSummary) => row.avg_er_change,
        },
        avg_contribution_score: {
          value: (row: RuleLayerRuleSummary) => row.avg_contribution_score,
        },
        avg_contribution_per_trigger: {
          value: (row: RuleLayerRuleSummary) => row.avg_contribution_per_trigger,
        },
        decay_20: {
          value: (row: RuleLayerRuleSummary) =>
            getRuleDecayValidation(row, 20)?.decay_change,
        },
        ic_mean: {
          value: (row: RuleLayerRuleSummary) => row.ic_mean,
        },
        icir: {
          value: (row: RuleLayerRuleSummary) => row.icir,
        },
        ic_t_value: {
          value: (row: RuleLayerRuleSummary) => row.ic_t_value,
        },
      }) satisfies Partial<
        Record<RuleSummarySortKey, SortDefinition<RuleLayerRuleSummary>>
      >,
    [],
  );

  const {
    sortKey: ruleSummarySortKey,
    sortDirection: ruleSummarySortDirection,
    sortedRows: sortedRuleSummaries,
    toggleSort: toggleRuleSummarySort,
  } = useTableSort<RuleLayerRuleSummary, RuleSummarySortKey>(
    allRuleSummaries,
    ruleSummarySortDefinitions,
    {
      key: "profit_loss_ratio",
      direction: "desc",
    },
  );

  function readManualMarketValueFilter(setMessage: (message: string) => void) {
    const minText = totalMvMin.trim();
    const maxText = totalMvMax.trim();
    const parsedMin = parseOptionalNumberInput(minText);
    const parsedMax = parseOptionalNumberInput(maxText);
    if (minText && parsedMin === undefined) {
      setMessage("总市值最小值必须是数字。");
      return null;
    }
    if (maxText && parsedMax === undefined) {
      setMessage("总市值最大值必须是数字。");
      return null;
    }
    if (parsedMin !== undefined && parsedMax !== undefined && parsedMin > parsedMax) {
      setMessage("总市值最小值不能大于最大值。");
      return null;
    }
    return {
      totalMvMin: parsedMin,
      totalMvMax: parsedMax,
    };
  }

  async function onRunBacktest() {
    const normalizedStart = normalizeDateInput(startDateInput);
    const normalizedEnd = normalizeDateInput(endDateInput);

    if (!sourcePath.trim()) {
      setError("当前数据目录为空，请先在数据管理页确认目录。");
      return;
    }
    if (!indexTsCode.trim()) {
      setError("请选择指数。");
      return;
    }
    if (!normalizedStart || !normalizedEnd) {
      setError("请填写开始和结束日期。");
      return;
    }
    if (normalizedStart > normalizedEnd) {
      setError("开始日期不能晚于结束日期。");
      return;
    }
    const marketValueFilter = readManualMarketValueFilter(setError);
    if (!marketValueFilter) {
      return;
    }

    setResult(null);
    setLoading(true);
    setError("");
    try {
      const data = await runSceneLayerBacktest({
        sourcePath,
        stockAdjType: stockAdjType.trim() || "qfq",
        indexTsCode: indexTsCode.trim(),
        indexBeta: Number(indexBeta),
        returnMetric,
        conceptBeta: Number(conceptBeta),
        industryBeta: Number(industryBeta),
        startDate: normalizedStart,
        endDate: normalizedEnd,
        minSamplesPerSceneDay: Math.max(1, Number(minSamplesPerDay) || 1),
        minListedTradeDays: Math.max(0, Number(minListedTradeDays) || 0),
        backtestPeriod: Math.max(1, Number(backtestPeriod) || 1),
        board: backtestBoardFilter === "全部" ? undefined : backtestBoardFilter,
        excludeStBoard: excludeStBoard || undefined,
        ...marketValueFilter,
      });
      setResult(data);
    } catch (runError) {
      setResult(null);
      setError(`执行场景整体回测失败: ${String(runError)}`);
    } finally {
      setLoading(false);
    }
  }

  async function onRunTransientSceneBacktest() {
    const normalizedStart = normalizeDateInput(startDateInput);
    const normalizedEnd = normalizeDateInput(endDateInput);

    if (!sourcePath.trim()) {
      setError("当前数据目录为空，请先在数据管理页确认目录。");
      return;
    }
    if (!indexTsCode.trim()) {
      setError("请选择指数。");
      return;
    }
    if (!normalizedStart || !normalizedEnd) {
      setError("请填写开始和结束日期。");
      return;
    }
    if (normalizedStart > normalizedEnd) {
      setError("开始日期不能晚于结束日期。");
      return;
    }
    const marketValueFilter = readManualMarketValueFilter(setError);
    if (!marketValueFilter) {
      return;
    }

    setResult(null);
    setTransientLoading(true);
    setError("");
    try {
      const data = await runTransientSceneLayerBacktest({
        sourcePath,
        stockAdjType: stockAdjType.trim() || "qfq",
        indexTsCode: indexTsCode.trim(),
        indexBeta: Number(indexBeta),
        returnMetric,
        conceptBeta: Number(conceptBeta),
        industryBeta: Number(industryBeta),
        startDate: normalizedStart,
        endDate: normalizedEnd,
        minSamplesPerSceneDay: Math.max(1, Number(minSamplesPerDay) || 1),
        minListedTradeDays: Math.max(0, Number(minListedTradeDays) || 0),
        backtestPeriod: Math.max(1, Number(backtestPeriod) || 1),
        board: backtestBoardFilter === "全部" ? undefined : backtestBoardFilter,
        excludeStBoard: excludeStBoard || undefined,
        ...marketValueFilter,
      });
      setResult(data);
    } catch (runError) {
      setResult(null);
      setError(`执行变更策略场景验证失败: ${String(runError)}`);
    } finally {
      setTransientLoading(false);
    }
  }

  async function onRunRankBacktest() {
    const normalizedStart = normalizeDateInput(startDateInput);
    const normalizedEnd = normalizeDateInput(endDateInput);

    if (!sourcePath.trim()) {
      setRankError("当前数据目录为空，请先在数据管理页确认目录。");
      return;
    }
    if (!indexTsCode.trim()) {
      setRankError("请选择指数。");
      return;
    }
    if (!normalizedStart || !normalizedEnd) {
      setRankError("请填写开始和结束日期。");
      return;
    }
    if (normalizedStart > normalizedEnd) {
      setRankError("开始日期不能晚于结束日期。");
      return;
    }
    if (parseRankMarketValueBoundaries(rankMarketValueBoundaries) === null) {
      setRankError("市值分组边界必须是严格递增的正数，用逗号分隔。");
      return;
    }
    const normalizedLayerCount = Number(rankLayerCount);
    if (
      !Number.isFinite(normalizedLayerCount) ||
      !Number.isInteger(normalizedLayerCount) ||
      normalizedLayerCount < 2
    ) {
      setRankError("分层层数必须是 >= 2 的整数。");
      return;
    }

    setRankResult(null);
    setRankLayerSampleModal(null);
    setRankLoading(true);
    setRankError("");
    try {
      const data = await runRankLayerBacktest({
        sourcePath,
        stockAdjType: stockAdjType.trim() || "qfq",
        indexTsCode: indexTsCode.trim(),
        indexBeta: Number(indexBeta),
        returnMetric,
        conceptBeta: Number(conceptBeta),
        industryBeta: Number(industryBeta),
        startDate: normalizedStart,
        endDate: normalizedEnd,
        minSamplesPerRankDay: Math.max(1, Number(minSamplesPerDay) || 1),
        minListedTradeDays: Math.max(0, Number(minListedTradeDays) || 0),
        backtestPeriod: Math.max(1, Number(backtestPeriod) || 1),
        layerCount: normalizedLayerCount,
        layerMethod: rankLayerMethod,
        board: backtestBoardFilter === "全部" ? undefined : backtestBoardFilter,
        excludeStBoard: excludeStBoard || undefined,
        marketValueBoundaries: parseRankMarketValueBoundaries(rankMarketValueBoundaries) ?? undefined,
      });
      setRankResult(data);
    } catch (runError) {
      setRankResult(null);
      setRankError(`执行排名整体回测失败: ${String(runError)}`);
    } finally {
      setRankLoading(false);
    }
  }

  async function onRunTransientRankBacktest() {
    const normalizedStart = normalizeDateInput(startDateInput);
    const normalizedEnd = normalizeDateInput(endDateInput);

    if (!sourcePath.trim()) {
      setRankError("当前数据目录为空，请先在数据管理页确认目录。");
      return;
    }
    if (!indexTsCode.trim()) {
      setRankError("请选择指数。");
      return;
    }
    if (!normalizedStart || !normalizedEnd) {
      setRankError("请填写开始和结束日期。");
      return;
    }
    if (normalizedStart > normalizedEnd) {
      setRankError("开始日期不能晚于结束日期。");
      return;
    }
    if (parseRankMarketValueBoundaries(rankMarketValueBoundaries) === null) {
      setRankError("市值分组边界必须是严格递增的正数，用逗号分隔。");
      return;
    }
    const normalizedLayerCount = Number(rankLayerCount);
    if (
      !Number.isFinite(normalizedLayerCount) ||
      !Number.isInteger(normalizedLayerCount) ||
      normalizedLayerCount < 2
    ) {
      setRankError("分层层数必须是 >= 2 的整数。");
      return;
    }

    setRankResult(null);
    setRankLayerSampleModal(null);
    setRankTransientLoading(true);
    setRankError("");
    try {
      const data = await runTransientRankLayerBacktest({
        sourcePath,
        stockAdjType: stockAdjType.trim() || "qfq",
        indexTsCode: indexTsCode.trim(),
        indexBeta: Number(indexBeta),
        returnMetric,
        conceptBeta: Number(conceptBeta),
        industryBeta: Number(industryBeta),
        startDate: normalizedStart,
        endDate: normalizedEnd,
        minSamplesPerRankDay: Math.max(1, Number(minSamplesPerDay) || 1),
        minListedTradeDays: Math.max(0, Number(minListedTradeDays) || 0),
        backtestPeriod: Math.max(1, Number(backtestPeriod) || 1),
        layerCount: normalizedLayerCount,
        layerMethod: rankLayerMethod,
        board: backtestBoardFilter === "全部" ? undefined : backtestBoardFilter,
        excludeStBoard: excludeStBoard || undefined,
        marketValueBoundaries: parseRankMarketValueBoundaries(rankMarketValueBoundaries) ?? undefined,
      });
      setRankResult(data);
    } catch (runError) {
      setRankResult(null);
      setRankError(`执行变更策略排名验证失败: ${String(runError)}`);
    } finally {
      setRankTransientLoading(false);
    }
  }

  async function onRunRuleBacktest() {
    const normalizedStart = normalizeDateInput(startDateInput);
    const normalizedEnd = normalizeDateInput(endDateInput);

    if (!sourcePath.trim()) {
      setRuleError("当前数据目录为空，请先在数据管理页确认目录。");
      return;
    }
    if (!indexTsCode.trim()) {
      setRuleError("请选择指数。");
      return;
    }
    if (!normalizedStart || !normalizedEnd) {
      setRuleError("请填写开始和结束日期。");
      return;
    }
    if (normalizedStart > normalizedEnd) {
      setRuleError("开始日期不能晚于结束日期。");
      return;
    }
    const marketValueFilter = readManualMarketValueFilter(setRuleError);
    if (!marketValueFilter) {
      return;
    }

    setRuleResult(null);
    setRuleLoading(true);
    setRuleError("");
    try {
      const data = await runRuleLayerBacktest({
        sourcePath,
        stockAdjType: stockAdjType.trim() || "qfq",
        indexTsCode: indexTsCode.trim(),
        indexBeta: Number(indexBeta),
        returnMetric,
        conceptBeta: Number(conceptBeta),
        industryBeta: Number(industryBeta),
        startDate: normalizedStart,
        endDate: normalizedEnd,
        minSamplesPerRuleDay: Math.max(1, Number(minSamplesPerDay) || 1),
        minListedTradeDays: Math.max(0, Number(minListedTradeDays) || 0),
        backtestPeriod: Math.max(1, Number(backtestPeriod) || 1),
        parallelBatchSize: Math.max(1, Number(parallelBatchSize) || 4),
        board: backtestBoardFilter === "全部" ? undefined : backtestBoardFilter,
        excludeStBoard: excludeStBoard || undefined,
        ...marketValueFilter,
      });
      const compacted = compactRuleLayerBacktestPayload(data);
      setRuleResult(compacted);
    } catch (runError) {
      setRuleResult(null);
      setRuleError(`执行策略回测失败: ${String(runError)}`);
    } finally {
      setRuleLoading(false);
    }
  }

  async function onRunTransientRuleBacktest() {
    const normalizedStart = normalizeDateInput(startDateInput);
    const normalizedEnd = normalizeDateInput(endDateInput);

    if (!sourcePath.trim()) {
      setRuleError("当前数据目录为空，请先在数据管理页确认目录。");
      return;
    }
    if (!indexTsCode.trim()) {
      setRuleError("请选择指数。");
      return;
    }
    if (!normalizedStart || !normalizedEnd) {
      setRuleError("请填写开始和结束日期。");
      return;
    }
    if (normalizedStart > normalizedEnd) {
      setRuleError("开始日期不能晚于结束日期。");
      return;
    }
    const marketValueFilter = readManualMarketValueFilter(setRuleError);
    if (!marketValueFilter) {
      return;
    }

    setRuleResult(null);
    setRuleTransientLoading(true);
    setRuleError("");
    try {
      const data = await runTransientRuleLayerBacktest({
        sourcePath,
        stockAdjType: stockAdjType.trim() || "qfq",
        indexTsCode: indexTsCode.trim(),
        indexBeta: Number(indexBeta),
        returnMetric,
        conceptBeta: Number(conceptBeta),
        industryBeta: Number(industryBeta),
        startDate: normalizedStart,
        endDate: normalizedEnd,
        minSamplesPerRuleDay: Math.max(1, Number(minSamplesPerDay) || 1),
        minListedTradeDays: Math.max(0, Number(minListedTradeDays) || 0),
        backtestPeriod: Math.max(1, Number(backtestPeriod) || 1),
        parallelBatchSize: Math.max(1, Number(parallelBatchSize) || 4),
        board: backtestBoardFilter === "全部" ? undefined : backtestBoardFilter,
        excludeStBoard: excludeStBoard || undefined,
        ...marketValueFilter,
      });
      const compacted = compactRuleLayerBacktestPayload(data);
      setRuleResult(compacted);
    } catch (runError) {
      setRuleResult(null);
      setRuleError(`执行变更策略回测验证失败: ${String(runError)}`);
    } finally {
      setRuleTransientLoading(false);
    }
  }

  async function openStoredRuleValidationDetail(ruleName: string) {
    const matched = strategyRuleOptions.find((item) => item.name === ruleName);

    if (!matched) {
      setRuleError(`策略 ${ruleName} 没有可用的详细配置。`);
      return;
    }

    const direction: ValidationDirection = matched.stage === "risk" || matched.stage === "fail" ? "negative" : "positive";
    setRuleError("");
    setRuleDetailLoadingName(ruleName);
    try {
      const combo = await getCachedRuleLayerBacktestDetail({ sourcePath, ruleName });
      const compacted = compactRuleLayerBacktestPayload(combo.backtest);
      setRuleDetailCombo(compacted === combo.backtest ? combo : { ...combo, backtest: compacted });
      setRuleDetailContext({
        sourcePath,
        expression: matched.score ?? combo.formula,
        direction,
        importRuleName: ruleName,
        importRuleExplain: matched.explain?.trim() || `策略详细统计：${ruleName}`,
        sampleLimitPerGroup: VALIDATION_DEFAULT_SAMPLE_LIMIT,
      });
    } catch (detailError) {
      setRuleDetailCombo(null);
      setRuleDetailContext(null);
      setRuleError(`读取策略 ${ruleName} 已计算明细失败: ${String(detailError)}`);
    } finally {
      setRuleDetailLoadingName("");
    }
  }

  function closeRuleDetailModal() {
    setRuleDetailCombo(null);
    setRuleDetailContext(null);
  }

  function openRankLayerSamples(layerIndex: number) {
    const group = rankLayerSampleGroupByIndex.get(layerIndex);
    if (!group || group.total_samples === 0) {
      setRankError("当前分层没有可展示的样本。");
      return;
    }
    setRankError("");
    setRankLayerSampleModal(group);
  }

  function closeRankLayerSampleModal() {
    setRankLayerSampleModal(null);
  }

  function buildRankLayerSampleCombo(
    group: RankLayerSampleGroup,
    rankBacktest: RankLayerBacktestData,
  ): RuleValidationComboResult {
    const triggeredDays = group.triggered_days;
    return {
      combo_key: `rank_layer_${group.layer_index}`,
      combo_label: group.layer_label,
      formula: "TOTAL_SCORE",
      unknown_values: [],
      trigger_samples: group.total_samples,
      triggered_days: triggeredDays,
      avg_daily_trigger: triggeredDays > 0 ? group.total_samples / triggeredDays : 0,
      sample_stats: {
        positive_count: group.positive_count,
        negative_count: group.negative_count,
        random_count: group.random_count,
        total_samples: group.total_samples,
      },
      trigger_count_stats: [
        {
          trigger_count: 1,
          positive_count: group.positive_count,
          negative_count: group.negative_count,
          random_count: group.random_count,
          total_samples: group.total_samples,
        },
      ],
      sample_groups: {
        positive: group.positive,
        negative: group.negative,
        random: group.random,
      },
      return_distribution: [],
      backtest: {
        rule_name: group.layer_label,
        stock_adj_type: rankBacktest.stock_adj_type,
        index_ts_code: rankBacktest.index_ts_code,
        index_beta: rankBacktest.index_beta,
        concept_beta: rankBacktest.concept_beta,
        industry_beta: rankBacktest.industry_beta,
        start_date: rankBacktest.start_date,
        end_date: rankBacktest.end_date,
        resolved_board: rankBacktest.resolved_board,
        exclude_st_board: rankBacktest.exclude_st_board,
        min_samples_per_rule_day: rankBacktest.min_samples_per_rank_day,
        min_listed_trade_days: rankBacktest.min_listed_trade_days,
        backtest_period: rankBacktest.backtest_period,
        return_metric: rankBacktest.return_metric,
        points: [],
        avg_residual_mean: rankBacktest.layer_summaries.find(
          (item) => item.layer_index === group.layer_index,
        )?.avg_residual_return,
        avg_excess_residual_mean: null,
        avg_er_change: null,
        profit_loss_ratio: null,
        spread_mean: rankBacktest.spread_mean,
        avg_contribution_score: null,
        avg_contribution_per_trigger: null,
        ic_mean: rankBacktest.ic_mean,
        ic_std: rankBacktest.ic_std,
        icir: rankBacktest.icir,
        ic_t_value: rankBacktest.ic_t_value,
        layer_count: rankBacktest.layer_count,
        layer_method: rankBacktest.layer_method,
        layer_method_label: rankBacktest.layer_method_label,
        layer_summaries: rankBacktest.layer_summaries,
        is_all_rules: false,
        all_rule_summaries: [],
        rule_validation_details: [],
      },
      similarity_rows: [],
    };
  }


  async function onRunRuleOverlap() {
    const normalizedStart = normalizeDateInput(startDateInput);
    const normalizedEnd = normalizeDateInput(endDateInput);

    if (!sourcePath.trim()) {
      setOverlapError("当前数据目录为空，请先在数据管理页确认目录。");
      return;
    }
    if (!normalizedStart || !normalizedEnd) {
      setOverlapError("请填写开始和结束日期。");
      return;
    }
    if (normalizedStart > normalizedEnd) {
      setOverlapError("开始日期不能晚于结束日期。");
      return;
    }

    setOverlapLoading(true);
    setOverlapError("");
    try {
      const data = await getRuleOverlapDiagnostics({
        sourcePath,
        startDate: normalizedStart,
        endDate: normalizedEnd,
      });
      setOverlapResult(data);
    } catch (runError) {
      setOverlapResult(null);
      setOverlapError(`计算策略重叠失败: ${String(runError)}`);
    } finally {
      setOverlapLoading(false);
    }
  }

  return (
    <div className="scene-layer-page">
      <section className="scene-layer-card">
        <h2 className="scene-layer-title">回测全局参数</h2>
        <p className="scene-layer-caption">上涨金额 = 残差收益率 ÷ 100 × 当日推测市值；推测流通市值（亿） = 成交额（千元） ÷ 换手率（%） ÷ 1000。市值筛选与分组按样本当日计算。</p>
        <div className="scene-layer-form-grid">
          <label className="scene-layer-field">
            <span>回测指标</span>
            <select value={returnMetric} onChange={(event) => setReturnMetric(event.target.value as typeof returnMetric)}>
              <option value="residual_return">残差收益率（%）</option>
              <option value="rise_amount">上涨金额（亿）</option>
            </select>
          </label>
          <label className="scene-layer-field">
            <span>股票复权</span>
            <input value={stockAdjType} onChange={(event) => setStockAdjType(event.target.value)} />
          </label>
          <label className="scene-layer-field">
            <span>指数</span>
            <select value={indexTsCode} onChange={(event) => setIndexTsCode(event.target.value)}>
              {INDEX_OPTIONS.map((option) => (
                <option key={option.value} value={option.value}>
                  {option.label}
                </option>
              ))}
            </select>
          </label>
          <label className="scene-layer-field">
            <span>指数 Beta</span>
            <input type="number" step="0.01" value={indexBeta} onChange={(event) => setIndexBeta(event.target.value)} />
          </label>
          <label className="scene-layer-field">
            <span>概念 Beta</span>
            <input type="number" step="0.01" value={conceptBeta} onChange={(event) => setConceptBeta(event.target.value)} />
          </label>
          <label className="scene-layer-field">
            <span>行业 Beta</span>
            <input type="number" step="0.01" value={industryBeta} onChange={(event) => setIndustryBeta(event.target.value)} />
          </label>
          <label className="scene-layer-field">
            <span>开始日期</span>
            <input type="date" value={startDateInput} onChange={(event) => setStartDateInput(event.target.value)} />
          </label>
          <label className="scene-layer-field">
            <span>结束日期</span>
            <input type="date" value={endDateInput} onChange={(event) => setEndDateInput(event.target.value)} />
          </label>
          <label className="scene-layer-field">
            <span title="规则回测按实际触发数过滤；排名和场景回测按当日有效横截面样本数过滤">日最少样本（规则=触发数）</span>
            <input type="number" min="1" value={minSamplesPerDay} onChange={(event) => setMinSamplesPerDay(event.target.value)} />
          </label>
          <label className="scene-layer-field">
            <span>最少上市交易日</span>
            <input type="number" min="0" value={minListedTradeDays} onChange={(event) => setMinListedTradeDays(event.target.value)} />
          </label>
          <label className="scene-layer-field">
            <span>回测周期（天）</span>
            <input type="number" min="1" value={backtestPeriod} onChange={(event) => setBacktestPeriod(event.target.value)} />
          </label>
          <label className="scene-layer-field">
            <span>策略并发数</span>
            <input type="number" min="1" value={parallelBatchSize} onChange={(event) => setParallelBatchSize(event.target.value)} />
          </label>
          <label className="scene-layer-field">
            <span>推测市值最小(亿)</span>
            <input type="number" min="0" step="1" value={totalMvMin} onChange={(event) => setTotalMvMin(event.target.value)} />
          </label>
          <label className="scene-layer-field">
            <span>推测市值最大(亿)</span>
            <input type="number" min="0" step="1" value={totalMvMax} onChange={(event) => setTotalMvMax(event.target.value)} />
          </label>
          <label className="scene-layer-field">
            <span>限定板块</span>
            <select
              value={backtestBoardFilter}
              onChange={(event) =>
                setBacktestBoardFilter(
                  event.target.value as (typeof STOCK_PICK_BOARD_OPTIONS)[number],
                )
              }
            >
              {backtestBoardOptions.map((board) => (
                <option key={board} value={board}>
                  {board}
                </option>
              ))}
            </select>
          </label>
          <label className="scene-layer-field">
            <span>分层层数</span>
            <input type="number" min="2" value={rankLayerCount} onChange={(event) => setRankLayerCount(event.target.value)} />
          </label>
          <label className="scene-layer-field">
            <span>分层方法</span>
            <select value={rankLayerMethod} onChange={(event) => setRankLayerMethod(event.target.value as RankLayerMethod)}>
              {RANK_LAYER_METHOD_OPTIONS.map((item) => (
                <option key={item.value} value={item.value}>
                  {item.label}
                </option>
              ))}
            </select>
          </label>
        </div>
      </section>

      {mode === "overall" ? <>
      <section className="scene-layer-card">
        <h2 className="scene-layer-title">排名整体回测</h2>
        <p className="scene-layer-caption">
          检验总分的排序能力与前排组合表现，结果按组合、季度、分层和市值分组展示。
        </p>

        <label className="scene-layer-field">
          <span>市值分组边界（亿，留空不分组）</span>
          <input value={rankMarketValueBoundaries} placeholder="例如 50, 200" onChange={(event) => {
            setRankMarketValueBoundaries(event.target.value);
            window.localStorage.setItem("lh_rank_market_value_boundaries", event.target.value);
          }} />
        </label>
        <p className="scene-layer-caption">边界由本次研究预先确定并保存在本机；市值缺失单列。分组仍使用旧的有效后验分层口径。</p>
        <div className="scene-layer-actions">
          <button type="button" className="scene-layer-primary-btn" onClick={() => void onRunRankBacktest()} disabled={heavyTaskRunning || initializing}>
            {rankLoading ? "回测中..." : "执行排名整体回测"}
          </button>
          <button type="button" className="scene-layer-secondary-btn" onClick={() => void onRunTransientRankBacktest()} disabled={heavyTaskRunning || initializing}>
            {rankTransientLoading ? "验证中..." : "变更策略验证"}
          </button>
        </div>

        {rankError ? <div className="scene-layer-error">{rankError}</div> : null}
      </section>

      {rankResult ? (
        <section className="scene-layer-card research-workbench">
          <h3>排名回测摘要</h3>
          <p className="research-meta">{formatDateLabel(rankResult.start_date)} ~ {formatDateLabel(rankResult.end_date)} · 持有 {rankResult.backtest_period} 个交易日 · {formatBacktestBoardLabel(rankResult)} · {rankResult.return_metric === "rise_amount" ? "上涨金额（亿）" : "残差收益率（%）"}</p>
          <div className="research-feedback-grid">
            <div><span>高低分层收益差</span><strong>{formatBacktestValue(rankResult.spread_mean, rankResult.return_metric)}</strong><small>每日最高分层减最低分层，再按日等权。</small></div>
            <div><span>排序能力 · Rank IC</span><strong className={metricHighlightClass("ic", rankResult.ic_mean)}>{formatNumber(rankResult.ic_mean)}</strong><small>分数与后验收益的秩相关，正值表示高分对应更高收益。</small></div>
            <div><span>排序稳定性 · ICIR</span><strong className={metricHighlightClass("ir", rankResult.icir)}>{formatNumber(rankResult.icir)}</strong><small>日度 IC 均值／标准差，未年化。</small></div>
            <div><span>IC HAC t值</span><strong className={metricHighlightClass("t", rankResult.ic_t_value)}>{formatNumber(rankResult.ic_t_value)}</strong><small>按持有期修正重叠样本的标准误。</small></div>
            <div><span>有效交易日 / 股票日样本</span><strong>{rankResult.point_count.toLocaleString()} / {rankResult.sample_count.toLocaleString()}</strong><small>同一股票可在不同日期重复计数。</small></div>
          </div>
          <p className="research-meta">收益对应所选持有期，并非账户累计收益；“—”表示无法估计或未计算。</p>
          <nav className="research-result-tabs" aria-label="排名回测结果内容">
            {[{value: "portfolios", label: "组合表现"}, {value: "quarters", label: "季度表现"}, {value: "layers", label: "分层与样本"}, {value: "size", label: "市值分组"}, {value: "diagnostics", label: "计算口径"}].map((item) => <button type="button" key={item.value} aria-pressed={rankResultView === item.value} onClick={() => setRankResultView(item.value)}>{item.label}</button>)}
          </nav>

          {["portfolios", "quarters"].includes(rankResultView) ? (
            <div className="scene-layer-layer-summary">
              <h3>{rankResultView === "quarters" ? "固定席位季度表现" : "原榜固定席位组合"}</h3>
              {rankResultView === "quarters" ? <label className="research-field">组合<select value={rankResult.fixed_top_k_summaries?.some((item) => String(item.top_k) === rankQuarterTopK) ? rankQuarterTopK : String(rankResult.fixed_top_k_summaries?.[0]?.top_k ?? "")} onChange={(event) => setRankQuarterTopK(event.target.value)}>{Array.from(new Set(rankResult.fixed_top_k_summaries?.map((item) => String(item.top_k)) ?? [])).map((value) => <option key={value} value={value}>Top {value}</option>)}</select></label> : null}
              <p className="research-meta">先按原榜名次取前 K，不以后排补位；收益仅对有标签成员按日等权，缺失不补零。</p>
              {!(rankResult.fixed_top_k_summaries?.length) ? <p className="research-meta">本次没有固定席位统计；旧结果可在计算口径中查看有效后验样本统计。</p> : null}
              <details><summary>覆盖与资格口径</summary>
              <p className="scene-layer-caption">
                在所选股票范围内先按已保存的原榜名次取前 K，再读取后验，不用后排补位。
                统计只包含有有效名次且上市天数资格已知并满足条件的评分记录；资格不满足及未知数是所选范围的全部评分记录数量，未知者可能影响前 K 成员。
                后验缺失的具体原因尚未区分，因此这只是覆盖诊断，不能作为当前配置验收。
                收益是有标签成员的每日均值再按日等权，缺标签不能视为零；无可用标签的日期不参与收益均值。
                季度区间状态按交易日历核对；范围完整仅表示评分日覆盖，并不保证标签成熟或输入有效。
              </p>
                <p className="research-meta">{rankResult.fixed_top_k_summaries?.filter((item) => item.period_label === "全部").map((item) => `Top ${item.top_k}：资格不满足 ${item.ineligible_count.toLocaleString()}，资格未知 ${item.unknown_eligibility_count.toLocaleString()}`).join("；")}</p>
              </details>
              <div className="scene-layer-contrib-table-wrap">
                <table className="scene-layer-contrib-table">
                  <thead><tr><th>{rankResultView === "quarters" ? "季度" : "组合"}</th><th>可观察日均收益</th><th>标签覆盖率</th><th>有标签日 / 排名日</th>{rankResultView === "quarters" ? <th>季度覆盖状态</th> : null}</tr></thead>
                  <tbody>
                    {rankResult.fixed_top_k_summaries?.filter((item) => rankResultView === "portfolios" ? item.period_label === "全部" : item.period_label !== "全部" && String(item.top_k) === (rankResult.fixed_top_k_summaries?.some((row) => String(row.top_k) === rankQuarterTopK) ? rankQuarterTopK : String(rankResult.fixed_top_k_summaries?.[0]?.top_k))).map((item) => (
                      <tr key={`${item.top_k}-${item.period_label}`}>
                        <td>{rankResultView === "quarters" ? item.period_label : `Top ${item.top_k}`}</td>
                        <td>{formatBacktestValue(item.avg_daily_return, rankResult.return_metric)}</td>
                        <td>{formatRate(item.member_count ? item.label_count / item.member_count : null)}<small className="rank-result-cell-note">{item.label_count.toLocaleString()} / {item.member_count.toLocaleString()} 席位</small></td>
                        <td>{item.observed_days} / {item.ranking_days}</td>
                        {rankResultView === "quarters" ? <td>{item.quarter_status === "partial" ? "区间截断" : item.quarter_status === "missing_rank_days" ? "缺少排名日" : item.quarter_status === "range_covered" ? "范围完整" : "日历不足"}<small className="rank-result-cell-note">季度交易日 {item.calendar_days ?? "—"}</small></td> : null}
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            </div>
          ) : null}

          {rankResultView === "diagnostics" ? <>
            <p className="research-meta">指数 {rankResult.index_ts_code} · Beta（指／概／行）{formatNumber(rankResult.index_beta, 2)} / {formatNumber(rankResult.concept_beta, 2)} / {formatNumber(rankResult.industry_beta, 2)} · 最少上市 {rankResult.min_listed_trade_days} 日 · 每日至少 {rankResult.min_samples_per_rank_day} 个样本 · {rankResult.layer_count} 层（{rankResult.layer_method_label}） · ΔER(20) {formatNumber(rankResult.avg_er_change, 4)}</p>
            <details><summary>旧口径 Top-K 与年度统计（有效后验样本，可能补位）</summary>
          {rankTopKSummaries.length > 0 ? (
            <div className="scene-layer-layer-summary">
              <h3>旧口径：有效后验样本 Top-K（每日等权）</h3>
              <p className="scene-layer-caption">
                在有效后验样本中按原排名取前 K 只，缺数据时可能补入原榜更靠后的股票；这是等权收益统计，未模拟连续持仓。HAC t值按持有期重叠修正标准误。
              </p>
              <div className="scene-layer-contrib-table-wrap">
                <table className="scene-layer-contrib-table">
                  <thead>
                    <tr>
                      <th>组合</th>
                      <th>有效交易日</th>
                      <th>样本数</th>
                      <th>日均残差收益</th>
                      <th>日收益中位数</th>
                      <th>正收益日占比</th>
                      <th>日波动</th>
                      <th>HAC t值</th>
                      <th>HAC滞后</th>
                    </tr>
                  </thead>
                  <tbody>
                    {rankTopKSummaries.map((item) => (
                      <tr key={item.top_k}>
                        <td>Top {item.top_k}</td>
                        <td>{item.point_count}</td>
                        <td>{item.sample_count}</td>
                        <td>{formatBacktestValue(item.avg_daily_residual_return, rankResult.return_metric)}</td>
                        <td>{formatBacktestValue(item.median_daily_residual_return, rankResult.return_metric)}</td>
                        <td>{formatRate(item.positive_day_ratio)}</td>
                        <td>{formatBacktestValue(item.daily_std, rankResult.return_metric)}</td>
                        <td className={metricHighlightClass("t", item.hac_t_value)}>{formatNumber(item.hac_t_value)}</td>
                        <td>{item.hac_lag}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            </div>
          ) : null}

          {rankTopKPeriodSummaries.length > 0 ? (
            <div className="scene-layer-layer-summary">
              <h3>旧口径：有效后验样本 Top-K 年度统计</h3>
              <div className="scene-layer-contrib-table-wrap">
                <table className="scene-layer-contrib-table">
                  <thead>
                    <tr>
                      <th>年度</th>
                      <th>组合</th>
                      <th>区间</th>
                      <th>有效交易日</th>
                      <th>日均残差收益</th>
                      <th>日收益中位数</th>
                      <th>正收益日占比</th>
                      <th>HAC t值</th>
                    </tr>
                  </thead>
                  <tbody>
                    {rankTopKPeriodSummaries.map((item, index) => (
                      <Fragment key={`${item.period_label}-${item.top_k}`}>
                        {index === 0 || rankTopKPeriodSummaries[index - 1].top_k !== item.top_k ? (
                          <tr className="scene-layer-contrib-table-group-separator">
                            <td colSpan={8}>Top {item.top_k}</td>
                          </tr>
                        ) : null}
                        <tr>
                          <td>{item.period_label}</td>
                          <td>Top {item.top_k}</td>
                          <td>{formatDateLabel(item.start_date)} ~ {formatDateLabel(item.end_date)}</td>
                          <td>{item.point_count}</td>
                          <td>{formatBacktestValue(item.avg_daily_residual_return, rankResult.return_metric)}</td>
                          <td>{formatBacktestValue(item.median_daily_residual_return, rankResult.return_metric)}</td>
                          <td>{formatRate(item.positive_day_ratio)}</td>
                          <td className={metricHighlightClass("t", item.hac_t_value)}>{formatNumber(item.hac_t_value)}</td>
                        </tr>
                      </Fragment>
                    ))}
                  </tbody>
                </table>
              </div>
            </div>
          ) : null}

            </details>
          </> : null}

          {rankResultView === "layers" ? (rankLayerSummaries.length === 0 ? (
            <div className="scene-layer-empty">当前没有可用于分层的总分样本。</div>
          ) : (
            <div className="scene-layer-layer-summary">
              <h3>{rankResult.layer_count}层分层依据（{rankResult.layer_method_label}，按总分从低到高）</h3>
              <div className="scene-layer-contrib-table-wrap">
                <table className="scene-layer-contrib-table">
                  <thead>
                    <tr>
                      <th>分层</th>
                      <th>有效交易日</th>
                      <th>分层样本数</th>
                      <th>分层均分</th>
                      <th>层级收益（日度残差均值）</th>
                      <th title="收益统计区间最后一天 ER(20) 减触发日 ER(20)">ΔER(20)</th>
                    </tr>
                  </thead>
                  <tbody>
                    {rankLayerSummaries.map((item) => {
                      const sampleGroup = rankLayerSampleGroupByIndex.get(item.layer_index);
                      const canOpenSamples = Boolean(sampleGroup && sampleGroup.total_samples > 0);
                      return (
                        <tr key={item.layer_index}>
                          <td>
                            {canOpenSamples ? (
                              <button
                                type="button"
                                className="scene-layer-validation-detail-link"
                                onClick={() => openRankLayerSamples(item.layer_index)}
                                title={`查看${item.layer_label}样本`}
                              >
                                {item.layer_label}
                              </button>
                            ) : (
                              item.layer_label
                            )}
                          </td>
                          <td>{item.point_count}</td>
                          <td>{item.sample_count}</td>
                          <td>{formatNumber(item.avg_score, 4)}</td>
                          <td>{formatBacktestValue(item.avg_residual_return, rankResult.return_metric)}</td>
                          <td>{formatNumber(item.avg_er_change, 4)}</td>
                        </tr>
                      );
                    })}
                  </tbody>
                </table>
              </div>
            </div>
          )) : null}

          {rankResultView === "size" ? (rankResult.market_value_summaries && rankResult.market_value_summaries.length > 0 ? (
            <div className="scene-layer-layer-summary">
              <h3>推测市值分组回测表现</h3>
              <p className="scene-layer-caption">成员数包含评分记录；标签数只覆盖整体排名达到每日最少样本条件的日期。分组统计另有每日样本门槛，因此统计样本可能更少。</p>
              <div className="scene-layer-contrib-table-wrap">
                <table className="scene-layer-contrib-table">
                  <thead>
                    <tr>
                      <th>市值分组</th>
                      <th>评分成员</th>
                      <th>整体合格日有标签</th>
                      <th>有效交易日</th>
                      <th>统计样本</th>
                      <th title="收益统计区间最后一天 ER(20) 减触发日 ER(20)">ΔER(20)</th>
                      <th>分层差均值</th>
                      <th>IC 均值</th>
                      <th>IC t值</th>
                      <th>ICIR</th>
                    </tr>
                  </thead>
                  <tbody>
                    {rankResult.market_value_summaries.map((item) => (
                      <tr key={item.group_label}>
                        <td>{item.group_label}</td>
                        <td>{item.member_count}</td>
                        <td>{item.label_count}</td>
                        <td>{item.point_count}</td>
                        <td>{item.sample_count}</td>
                        <td>{formatNumber(item.avg_er_change, 4)}</td>
                        <td>{formatBacktestValue(item.spread_mean, rankResult.return_metric)}</td>
                        <td className={metricHighlightClass("ic", item.ic_mean)}>{formatNumber(item.ic_mean)}</td>
                        <td className={metricHighlightClass("t", item.ic_t_value)}>{formatNumber(item.ic_t_value)}</td>
                        <td className={metricHighlightClass("ir", item.icir)}>{formatNumber(item.icir)}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            </div>
          ) : <p className="research-meta">本次没有市值分组结果，可设置市值边界后重新运行。</p>) : null}

          {rankLayerSampleModal && rankResult ? (
            <div className="scene-layer-modal-mask" onClick={closeRankLayerSampleModal}>
              <div
                className="scene-layer-modal-card scene-layer-validation-detail-modal"
                role="dialog"
                aria-modal="true"
                aria-label={`排名分层样本：${rankLayerSampleModal.layer_label}`}
                onClick={(event) => event.stopPropagation()}
              >
                <div className="scene-layer-modal-header">
                  <h3>排名分层样本：{rankLayerSampleModal.layer_label}</h3>
                  <button type="button" className="scene-layer-modal-close" onClick={closeRankLayerSampleModal}>
                    关闭
                  </button>
                </div>
                <div className="scene-layer-modal-scroll-body">
                  <ExpressionValidationSamplesPanel
                    data={{
                      importRuleName: "排名整体回测",
                      importRuleExplain: `排名整体回测：${rankLayerSampleModal.layer_label}`,
                      expression: "TOTAL_SCORE",
                      combo: buildRankLayerSampleCombo(rankLayerSampleModal, rankResult),
                      comboParamSummary: `${rankResult.layer_method_label} · ${rankLayerSampleModal.layer_label}`,
                      sampleLimitPerGroup: RANK_LAYER_SAMPLE_LIMIT_PER_GROUP,
                      sourcePath,
                    }}
                    layout="modal"
                  />
                </div>
              </div>
            </div>
          ) : null}
        </section>
      ) : null}

      <section className="scene-layer-card">
        <h2 className="scene-layer-title">场景整体回测</h2>
        <p className="scene-layer-caption">
          使用 scene_details 中的场景状态与排序，计算各场景状态下的分层残差收益、分层差、IC / ICIR。
        </p>

        <div className="scene-layer-actions">
          <button type="button" className="scene-layer-primary-btn" onClick={() => void onRunBacktest()} disabled={heavyTaskRunning || initializing}>
            {loading ? "回测中..." : "执行场景整体回测"}
          </button>
          <button type="button" className="scene-layer-secondary-btn" onClick={() => void onRunTransientSceneBacktest()} disabled={heavyTaskRunning || initializing}>
            {transientLoading ? "验证中..." : "变更策略验证"}
          </button>
        </div>

        {error ? <div className="scene-layer-error">{error}</div> : null}
      </section>


      {result ? (
        <section className="scene-layer-card">
          <p className="scene-layer-caption">回测指标：{result.return_metric === "rise_amount" ? "上涨金额（亿）" : "残差收益率（%）"}</p>
          <div className="scene-layer-summary-grid">
            <div className="scene-layer-summary-item">
              <span>场景</span>
              <strong>全部场景</strong>
            </div>
            <div className="scene-layer-summary-item">
              <span>区间</span>
              <strong>{formatDateLabel(result.start_date)} ~ {formatDateLabel(result.end_date)}</strong>
            </div>
            <div className="scene-layer-summary-item">
              <span>场景数</span>
              <strong>{allSceneSummaries.length}</strong>
            </div>
            <div className="scene-layer-summary-item">
              <span>限定板块</span>
              <strong>{formatBacktestBoardLabel(result)}</strong>
            </div>
            <div className="scene-layer-summary-item">
              <span>推测市值范围</span>
              <strong>{formatMarketValueRange(result)}</strong>
            </div>
            <div className="scene-layer-summary-item">
              <span>最小样本阈值</span>
              <strong>{result.min_samples_per_scene_day}</strong>
            </div>
            <div className="scene-layer-summary-item">
              <span>最少上市交易日</span>
              <strong>{result.min_listed_trade_days}</strong>
            </div>
            <div className="scene-layer-summary-item">
              <span>回测周期（天）</span>
              <strong>{result.backtest_period}</strong>
            </div>
          </div>

          {allSceneSummaries.length === 0 ? (
            <div className="scene-layer-empty">当前没有可回测的场景。</div>
          ) : null}

          {allSceneSummaries.length > 0 ? (
            <div className="scene-layer-layer-summary">
              <h3>全部场景汇总（按分层差均值降序）</h3>
              <div className="scene-layer-layer-grid">
                {allSceneSummaries.map((item) => (
                  <div key={item.scene_name} className="scene-layer-layer-item">
                    <span className="scene-layer-layer-state">{item.scene_name}</span>
                    <span>有效交易日：{item.point_count}</span>
                    <span>分层差均值：{formatBacktestValue(item.spread_mean, result.return_metric)}</span>
                    <span className={metricHighlightClass("ic", item.ic_mean)}>IC 均值：{formatNumber(item.ic_mean)}</span>
                    <span className={metricHighlightClass("ir", item.icir)}>ICIR：{formatNumber(item.icir)}</span>
                    <span className={metricHighlightClass("t", item.ic_t_value)}>IC t值：{formatNumber(item.ic_t_value)}</span>
                  </div>
                ))}
              </div>
            </div>
          ) : null}
        </section>
      ) : null}

      </> : null}
      {mode === "single" ? <>
      <section className="scene-layer-card"><h2>表达式验证</h2><p>编辑数值公式并使用原生评分链路回测。</p><Link to="/backtest/expression-backtest">打开表达式回测</Link></section>
      <section className="scene-layer-card">
        <h2 className="scene-layer-title">策略回测</h2>
        <p className="scene-layer-caption">
          使用 rule_details 中的策略得分与次日开盘起算的复合残差，按所选指标计算收益率或上涨金额，再按实际触发数过滤有效日期，计算策略日度指标均值、贡献度、IC / ICIR；多日持有的 IC t值使用 HAC 修正。
        </p>

        <div className="scene-layer-actions">
          <button type="button" className="scene-layer-primary-btn" onClick={() => void onRunRuleBacktest()} disabled={heavyTaskRunning || initializing}>
            {ruleLoading ? "回测中..." : "执行策略回测"}
          </button>
          <button type="button" className="scene-layer-secondary-btn" onClick={() => void onRunTransientRuleBacktest()} disabled={heavyTaskRunning || initializing}>
            {ruleTransientLoading ? "验证中..." : "变更策略验证"}
          </button>
        </div>

        {ruleError ? <div className="scene-layer-error">{ruleError}</div> : null}
      </section>

      {ruleResult ? (
        <section className="scene-layer-card">
          <p className="scene-layer-caption">回测指标：{ruleResult.return_metric === "rise_amount" ? "上涨金额（亿）" : "残差收益率（%）"}</p>
          {allRuleSummaries.length === 0 ? (
            <div className="scene-layer-empty">当前没有可回测的策略。</div>
          ) : null}

          {allRuleSummaries.length > 0 ? (
            <div className="scene-layer-layer-summary">
              <h3>全部策略明细</h3>
              <p className="scene-layer-caption">
                衰减验证按策略方向归一化：正分策略上涨、负分策略下跌都记为正向超额；分别比较最近 20/40/60 个有效触发日与此前历史，Δ 为近期减此前。
              </p>
              <div className="scene-layer-contrib-table-wrap">
                <table className="scene-layer-contrib-table scene-layer-rule-detail-table">
                  <thead>
                    <tr>
                      <th aria-sort={getAriaSort(ruleSummarySortKey === "rule_name", ruleSummarySortDirection)}>
                        <TableSortButton
                          label="策略名"
                          isActive={ruleSummarySortKey === "rule_name" && ruleSummarySortDirection !== null}
                          direction={ruleSummarySortDirection}
                          onClick={() => toggleRuleSummarySort("rule_name")}
                          title="按策略名排序"
                        />
                      </th>
                      <th aria-sort={getAriaSort(ruleSummarySortKey === "point_count", ruleSummarySortDirection)}>
                        <TableSortButton
                          label="有效交易日"
                          isActive={ruleSummarySortKey === "point_count" && ruleSummarySortDirection !== null}
                          direction={ruleSummarySortDirection}
                          onClick={() => toggleRuleSummarySort("point_count")}
                          title="按有效交易日排序"
                        />
                      </th>
                      <th aria-sort={getAriaSort(ruleSummarySortKey === "avg_contribution_score", ruleSummarySortDirection)}>
                        <TableSortButton
                          label="平均贡献度"
                          isActive={ruleSummarySortKey === "avg_contribution_score" && ruleSummarySortDirection !== null}
                          direction={ruleSummarySortDirection}
                          onClick={() => toggleRuleSummarySort("avg_contribution_score")}
                          title="按平均贡献度排序"
                        />
                      </th>
                      <th aria-sort={getAriaSort(ruleSummarySortKey === "avg_contribution_per_trigger", ruleSummarySortDirection)}>
                        <TableSortButton
                          label="平均单次贡献"
                          isActive={ruleSummarySortKey === "avg_contribution_per_trigger" && ruleSummarySortDirection !== null}
                          direction={ruleSummarySortDirection}
                          onClick={() => toggleRuleSummarySort("avg_contribution_per_trigger")}
                          title="按平均单次贡献排序"
                        />
                      </th>
                      <th aria-sort={getAriaSort(ruleSummarySortKey === "profit_loss_ratio", ruleSummarySortDirection)}>
                        <TableSortButton
                          label="样本利润因子"
                          isActive={ruleSummarySortKey === "profit_loss_ratio" && ruleSummarySortDirection !== null}
                          direction={ruleSummarySortDirection}
                          onClick={() => toggleRuleSummarySort("profit_loss_ratio")}
                          title="按触发股票样本的 Profit Factor 排序"
                        />
                      </th>
                      <th aria-sort={getAriaSort(ruleSummarySortKey === "avg_excess_residual_mean", ruleSummarySortDirection)}>
                        <TableSortButton
                          label="超额残差"
                          isActive={ruleSummarySortKey === "avg_excess_residual_mean" && ruleSummarySortDirection !== null}
                          direction={ruleSummarySortDirection}
                          onClick={() => toggleRuleSummarySort("avg_excess_residual_mean")}
                          title="按超额残差排序"
                        />
                      </th>
                      <th aria-sort={getAriaSort(ruleSummarySortKey === "decay_20", ruleSummarySortDirection)}>
                        <TableSortButton
                          label="近期衰减"
                          isActive={ruleSummarySortKey === "decay_20" && ruleSummarySortDirection !== null}
                          direction={ruleSummarySortDirection}
                          onClick={() => toggleRuleSummarySort("decay_20")}
                          title="按最近20个有效触发日相对此前历史的方向超额变化排序"
                        />
                      </th>
                      <th aria-sort={getAriaSort(ruleSummarySortKey === "avg_er_change", ruleSummarySortDirection)}>
                        <TableSortButton
                          label="ΔER(20)"
                          isActive={ruleSummarySortKey === "avg_er_change" && ruleSummarySortDirection !== null}
                          direction={ruleSummarySortDirection}
                          onClick={() => toggleRuleSummarySort("avg_er_change")}
                          title="按 ER(20) 区间变动均值排序"
                        />
                      </th>
                      <th aria-sort={getAriaSort(ruleSummarySortKey === "ic_mean", ruleSummarySortDirection)}>
                        <TableSortButton
                          label="IC 均值"
                          isActive={ruleSummarySortKey === "ic_mean" && ruleSummarySortDirection !== null}
                          direction={ruleSummarySortDirection}
                          onClick={() => toggleRuleSummarySort("ic_mean")}
                          title="按 IC 均值排序"
                        />
                      </th>
                      <th aria-sort={getAriaSort(ruleSummarySortKey === "ic_t_value", ruleSummarySortDirection)}>
                        <TableSortButton
                          label="IC t值"
                          isActive={ruleSummarySortKey === "ic_t_value" && ruleSummarySortDirection !== null}
                          direction={ruleSummarySortDirection}
                          onClick={() => toggleRuleSummarySort("ic_t_value")}
                          title="按 IC t值 排序"
                        />
                      </th>
                      <th aria-sort={getAriaSort(ruleSummarySortKey === "icir", ruleSummarySortDirection)}>
                        <TableSortButton
                          label="ICIR"
                          isActive={ruleSummarySortKey === "icir" && ruleSummarySortDirection !== null}
                          direction={ruleSummarySortDirection}
                          onClick={() => toggleRuleSummarySort("icir")}
                          title="按 ICIR 排序"
                        />
                      </th>
                    </tr>
                  </thead>
                  <tbody>
                    {sortedRuleSummaries.map((item) => (
                      <tr key={item.rule_name}>
                        <td title={item.rule_name}>
                          <button
                            type="button"
                            className="scene-layer-validation-detail-link"
                            disabled={ruleDetailLoadingName === item.rule_name}
                            onClick={() => void openStoredRuleValidationDetail(item.rule_name)}
                          >
                            {item.rule_name}
                          </button>
                        </td>
                        <td>{item.point_count}</td>
                        <td>{formatNumber(item.avg_contribution_score, 2)}</td>
                        <td>{formatNumber(item.avg_contribution_per_trigger, 2)}</td>
                        <td>{formatProfitLossRatio(item.profit_loss_ratio)}</td>
                        <td className={residualMetricHighlightClass(item.avg_excess_residual_mean, resolveResidualDirection(item.avg_contribution_score))}>
                          {renderResidualMetric(item.avg_excess_residual_mean, resolveResidualDirection(item.avg_contribution_score))}
                        </td>
                        <td className="scene-layer-decay-cell">{renderRuleDecayValidations(item, ruleResult.return_metric)}</td>
                        <td>{formatNumber(item.avg_er_change, 4)}</td>
                        <td className={metricHighlightClass("ic", item.ic_mean)}>{formatNumber(item.ic_mean)}</td>
                        <td className={metricHighlightClass("t", item.ic_t_value)}>{formatNumber(item.ic_t_value)}</td>
                        <td className={metricHighlightClass("ir", item.icir)}>{formatNumber(item.icir)}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            </div>
          ) : null}

        </section>
      ) : null}

      <section className="scene-layer-card">
        <h2 className="scene-layer-title">策略重叠（冗余）诊断</h2>
        <p className="scene-layer-caption">
          统计所选区间两两触发交集的 Jaccard，用于识别实际重复的策略；Jaccard ≥ 0.70 视为高重叠，可优先考虑合并或降权。
        </p>
        <div className="scene-layer-actions">
          <button
            type="button"
            className="scene-layer-primary-btn"
            onClick={() => void onRunRuleOverlap()}
            disabled={overlapLoading || initializing}
          >
            {overlapLoading ? "计算中..." : "计算策略重叠"}
          </button>
        </div>
        {overlapError ? <div className="scene-layer-error">{overlapError}</div> : null}
        {overlapResult ? (
          <div className="scene-layer-layer-summary">
            <h3>
              重叠最高的策略对（Jaccard 降序，区间 {formatDateLabel(overlapResult.start_date)} ~{" "}
              {formatDateLabel(overlapResult.end_date)}）
            </h3>
            <div className="scene-layer-contrib-table-wrap">
              <table className="scene-layer-contrib-table">
                <thead>
                  <tr>
                    <th>策略 A</th>
                    <th>策略 B</th>
                    <th>共同触发</th>
                    <th>并集</th>
                    <th>Jaccard</th>
                  </tr>
                </thead>
                <tbody>
                  {overlapResult.pairs.length > 0 ? (
                    overlapResult.pairs.slice(0, 20).map((pair) => (
                      <tr key={`${pair.left_rule_name}-${pair.right_rule_name}`}>
                        <td>{pair.left_rule_name}</td>
                        <td>{pair.right_rule_name}</td>
                        <td>{pair.joint_trigger_count}</td>
                        <td>{pair.union_trigger_count}</td>
                        <td
                          className={
                            pair.jaccard !== null && pair.jaccard >= 0.7
                              ? "scene-layer-metric-hit"
                              : undefined
                          }
                        >
                          {formatNumber(pair.jaccard, 3)}
                        </td>
                      </tr>
                    ))
                  ) : (
                    <tr>
                      <td colSpan={5}>当前区间没有可计算的策略重叠。</td>
                    </tr>
                  )}
                </tbody>
              </table>
            </div>
          </div>
        ) : null}
      </section>

      </> : null}
      {ruleDetailCombo && ruleDetailContext ? (
        <div className="scene-layer-modal-mask" onClick={closeRuleDetailModal}>
          <div
            className="scene-layer-modal-card scene-layer-validation-detail-modal"
            role="dialog"
            aria-modal="true"
            aria-label={`策略详细统计：${ruleDetailCombo.combo_label}`}
            onClick={(event) => event.stopPropagation()}
          >
            <div className="scene-layer-modal-header">
              <h3>策略详细统计：{ruleDetailCombo.combo_label}</h3>
              <button type="button" className="scene-layer-modal-close" onClick={closeRuleDetailModal}>
                关闭
              </button>
            </div>
            <div className="scene-layer-modal-scroll-body">
              <ExpressionCoreSummary combo={ruleDetailCombo} direction={ruleDetailContext.direction} />
              <ExpressionWalkForward combo={ruleDetailCombo} />
              <ExpressionLayerResult combo={ruleDetailCombo} />
              <ExpressionSimilarity combo={ruleDetailCombo} />
              <ExpressionIncremental combo={ruleDetailCombo} />
              <ExpressionSamplesCheck combo={ruleDetailCombo} context={ruleDetailContext} />
              <ExpressionReturnDistribution combo={ruleDetailCombo} />
            </div>
          </div>
        </div>
      ) : null}
    </div>
  );
}
