import {
  type IntervalRestoreRequest,
  formatFieldValue,
  type ScrollSnapshot,
  getContentScrollElement,
  formatSignedNumber,
  type FieldRow,
  formatNumber,
  type DetailChartHandle,
  DetailChart,
} from "./components/DetailChart";
import {
  useCallback,
  useDeferredValue,
  useEffect,
  useLayoutEffect,
  useMemo,
  useRef,
  useState,
  type CSSProperties,
  type MouseEvent as ReactMouseEvent,
  type PointerEvent as ReactPointerEvent,
  type WheelEvent as ReactWheelEvent,
} from "react";

import { useSearchParams } from "react-router-dom";

import {
  getStockDetailIntraday,
  getStockDetailKlineIndicators,
  getStockDetailOverview,
  getStockDetailRealtime,
  getStockDetailPage,
  getStockDetailStrategySnapshot,
  getStockDetailPrevRanks,
  getStockSimilarityPage,
  type DetailOverview,
  type DetailPrevRankRow,
  type DetailSceneTriggerRow,
  type DetailStrategyTriggerRow,
  type StockSimilarityPageData,
  type StockSimilarityRow,
  type TencentIntradayData,
  type StockDetailRealtimeData,
  type StockDetailPageData,
} from "../../apis/details";

import DetailCompanySection from "./components/DetailCompanySection";

import IntradayChart from "./components/IntradayChart";

import { ensureManagedSourcePath } from "../../apis/managedSource";

import { readStoredRealtimeQuoteProvider } from "../../shared/realtimeSettings";

import {
  listRankTradeDates,
  listStockLookupRows,
  rankOverview,
  type OverviewRow,
  type StockLookupRow,
} from "../../apis/reader";

import {
  sanitizeCodeInput,
  splitTsCode,
  stdTsCode,
} from "../../shared/stockCode";

import {
  buildStockLookupCandidates,
  findExactStockLookupMatch,
  getLookupDigits,
} from "../../shared/stockLookup";

import { readStoredSourcePath } from "../../shared/storage";

import {
  TableSortButton,
  getAriaSort,
  type SortDefinition,
  useTableSort,
} from "../../shared/tableSort";

import {
  DEFAULT_DATE_OPTION,
  normalizeTradeDates,
  pickDateValue,
} from "../../shared/tradeDate";

import {
  filterConceptItems,
  useConceptExclusions,
} from "../../shared/conceptExclusions";

import { readStoredDetailsNavLongPressIntervalSeconds } from "../../shared/chartSettings";

import {
  findWatchObserveRow,
  listWatchObserveRows,
  removeWatchObserveRows,
  type WatchObserveRow,
  upsertWatchObserveRow,
} from "../../apis/watchObserve";

import type {
  DetailsEvidenceSelection,
  DetailsNavigationItem,
  DetailsNavigationRole,
} from "../../shared/detailsLinkState";

import type { DetailsStrategyCompareSnapshot } from "../../shared/detailsLinkState";

import DetailsLink from "../../shared/DetailsLink";

import "./css/DetailsPage.css";

const DEFAULT_TOP_LIMIT = "100";

const DETAIL_CHART_WINDOW_DAYS = 280;

const STRATEGY_SPLIT_DEFAULT = 0.64;

const STRATEGY_SPLIT_MIN = 0.24;

const STRATEGY_SPLIT_MAX = 0.76;

const STRATEGY_STACK_BREAKPOINT = 1180;

const WATERMARK_CONCEPT_LIMIT = 3;

const MAX_STOCK_NAME_CANDIDATES = 12;

const DETAIL_REALTIME_AUTO_REFRESH_INTERVAL_MS = 15_000;

const DETAIL_REALTIME_LONG_PRESS_MS = 600;

const DETAIL_NAV_LONG_PRESS_MS = 600;

const DETAIL_NAV_LONG_PRESS_TOUCH_MS = 320;

function waitForNextPaint() {
  if (typeof window === "undefined") {
    return Promise.resolve();
  }
  return new Promise<void>((resolve) => {
    window.requestAnimationFrame(() => resolve());
  });
}

type DetailStrategySortKey = "rule_score" | "hit_date" | "lag";

type PrevRankSortKey = "trade_date" | "rank";

type SceneOverviewSortKey =
  | "scene_name"
  | "scene_rank"
  | "stage_score"
  | "risk_score"
  | "hit_date"
  | "lag"
  | "scene_rule_score"
  | "contribution_pct";

const EMPTY_PREV_RANK_ROWS: DetailPrevRankRow[] = [];

const EMPTY_STRATEGY_ROWS: DetailStrategyTriggerRow[] = [];

const EMPTY_SCENE_ROWS: DetailSceneTriggerRow[] = [];

type StrategyCompareSnapshot = {
  tsCode: string;
  relativeTradeDate: string;
  rows: DetailStrategyTriggerRow[];
};

type DetailsPageVariant = "default" | "linked-overlay";

type DetailsAutoNavDirection = "prev" | "next";

export type DetailsPageProps = {
  variant?: DetailsPageVariant;
  navigationItems?: DetailsNavigationItem[] | null;
  evidenceSelection?: DetailsEvidenceSelection;
  evidenceNavigationItems?: DetailsNavigationItem[] | null;
  strategyCompareSnapshot?: DetailsStrategyCompareSnapshot | null;
};

function getStrategyRuleScore(
  row: DetailStrategyTriggerRow | null | undefined,
) {
  return typeof row?.rule_score === "number" && Number.isFinite(row.rule_score)
    ? row.rule_score
    : 0;
}

function isStrategyTriggered(row: DetailStrategyTriggerRow | null | undefined) {
  if (typeof row?.is_triggered === "boolean") {
    return row.is_triggered;
  }
  return getStrategyRuleScore(row) !== 0;
}

function getComparedStrategyRuleScore(
  ruleName: string,
  compareRowMap: Map<string, DetailStrategyTriggerRow> | null | undefined,
) {
  if (!compareRowMap) {
    return null;
  }
  return getStrategyRuleScore(compareRowMap.get(ruleName));
}

function getComparedStrategyTriggered(
  ruleName: string,
  compareRowMap: Map<string, DetailStrategyTriggerRow> | null | undefined,
) {
  if (!compareRowMap) {
    return null;
  }
  return isStrategyTriggered(compareRowMap.get(ruleName));
}

function isStrategyOutRow(
  row: DetailStrategyTriggerRow | null | undefined,
  compareRowMap: Map<string, DetailStrategyTriggerRow> | null | undefined,
  compareTradeDate?: string | null,
  outReferenceTradeDate?: string | null,
) {
  if (!row || isStrategyTriggered(row)) {
    return false;
  }

  const normalizedCompareTradeDate = compareTradeDate?.trim() ?? "";
  if (compareRowMap && normalizedCompareTradeDate !== "") {
    return getComparedStrategyTriggered(row.rule_name, compareRowMap) === true;
  }

  const normalizedOutReferenceTradeDate = outReferenceTradeDate?.trim() ?? "";
  return (
    normalizedOutReferenceTradeDate !== "" &&
    row.hit_date?.trim() === normalizedOutReferenceTradeDate
  );
}

function collectStrategyRows(detail: StockDetailPageData | null | undefined) {
  return [
    ...(detail?.strategy_triggers?.triggered ?? []),
    ...(detail?.strategy_triggers?.untriggered ?? []),
  ];
}

function buildTopOptionLabel(row: OverviewRow) {
  const rankText =
    typeof row.rank === "number" && Number.isFinite(row.rank)
      ? `#${Math.round(row.rank)}`
      : "#--";
  const scoreText =
    typeof row.total_score === "number" && Number.isFinite(row.total_score)
      ? row.total_score.toFixed(2)
      : "--";
  const nameText =
    typeof row.name === "string" && row.name.trim() !== ""
      ? row.name
      : "未命名";
  return `${rankText} ${row.ts_code} ${nameText} 分数 ${scoreText}`;
}

function toPositiveInt(raw: string) {
  const parsed = Number(raw.trim());
  if (!Number.isInteger(parsed) || parsed <= 0) {
    return null;
  }
  return parsed;
}

function findMatchingTopValue(rows: OverviewRow[], codeInput: string) {
  const hit = rows.find((row) => splitTsCode(row.ts_code) === codeInput);
  return hit?.ts_code ?? "";
}

function buildNavigationItemFromOverviewRow(
  row: OverviewRow,
  fallbackTradeDate: string,
  sourcePath: string,
): DetailsNavigationItem {
  const tradeDate =
    typeof row.trade_date === "string" && row.trade_date.trim() !== ""
      ? row.trade_date.trim()
      : fallbackTradeDate.trim() || undefined;
  const name =
    typeof row.name === "string" && row.name.trim() !== ""
      ? row.name.trim()
      : undefined;

  return {
    tsCode: row.ts_code,
    tradeDate,
    sourcePath: sourcePath.trim() || undefined,
    name,
  };
}

function normalizeIntervalRestoreRequest(
  startTradeDate: string,
  endTradeDate: string,
): IntervalRestoreRequest | null {
  const normalizedStartTradeDate = startTradeDate.trim();
  const normalizedEndTradeDate = endTradeDate.trim();
  if (!normalizedStartTradeDate || !normalizedEndTradeDate) {
    return null;
  }

  if (normalizedStartTradeDate <= normalizedEndTradeDate) {
    return {
      startTradeDate: normalizedStartTradeDate,
      endTradeDate: normalizedEndTradeDate,
    };
  }

  return {
    startTradeDate: normalizedEndTradeDate,
    endTradeDate: normalizedStartTradeDate,
  };
}

function normalizeNavigationItems(
  items: DetailsNavigationItem[] | null | undefined,
): DetailsNavigationItem[] {
  return (items ?? [])
    .map((item) => {
      const normalizedCode = sanitizeCodeInput(splitTsCode(item.tsCode));
      if (normalizedCode === "") {
        return null;
      }

      return {
        tsCode: stdTsCode(normalizedCode),
        tradeDate: item.tradeDate?.trim() || undefined,
        intervalStartTradeDate:
          item.intervalStartTradeDate?.trim() || undefined,
        intervalEndTradeDate: item.intervalEndTradeDate?.trim() || undefined,
        sourcePath: item.sourcePath?.trim() || undefined,
        name: item.name?.trim() || undefined,
        role: item.role ?? undefined,
        groupId: item.groupId?.trim() || undefined,
      } satisfies DetailsNavigationItem;
    })
    .filter((item): item is NonNullable<typeof item> => item !== null);
}

function findNavigationIndex(
  items: DetailsNavigationItem[],
  tsCode: string,
  tradeDate: string,
  intervalStartTradeDate = "",
  intervalEndTradeDate = "",
) {
  const normalizedCode = sanitizeCodeInput(splitTsCode(tsCode));
  const normalizedTradeDate = tradeDate.trim() === "--" ? "" : tradeDate.trim();
  const normalizedIntervalStart = intervalStartTradeDate.trim();
  const normalizedIntervalEnd = intervalEndTradeDate.trim();

  if (normalizedIntervalStart && normalizedIntervalEnd) {
    const intervalIndex = items.findIndex((item) => {
      const itemCode = sanitizeCodeInput(splitTsCode(item.tsCode));
      const itemTradeDate = item.tradeDate?.trim() ?? "";
      const itemIntervalStart = item.intervalStartTradeDate?.trim() ?? "";
      const itemIntervalEnd = item.intervalEndTradeDate?.trim() ?? "";
      return (
        itemCode === normalizedCode &&
        itemTradeDate === normalizedTradeDate &&
        itemIntervalStart === normalizedIntervalStart &&
        itemIntervalEnd === normalizedIntervalEnd
      );
    });
    if (intervalIndex >= 0) {
      return intervalIndex;
    }
  }

  const exactIndex = items.findIndex((item) => {
    const itemCode = sanitizeCodeInput(splitTsCode(item.tsCode));
    const itemTradeDate = item.tradeDate?.trim() ?? "";
    return itemCode === normalizedCode && itemTradeDate === normalizedTradeDate;
  });
  if (exactIndex >= 0) {
    return exactIndex;
  }

  return items.findIndex(
    (item) => sanitizeCodeInput(splitTsCode(item.tsCode)) === normalizedCode,
  );
}

function clampStrategySplitRatio(value: number) {
  return Math.min(STRATEGY_SPLIT_MAX, Math.max(STRATEGY_SPLIT_MIN, value));
}

function buildOverviewRows(
  overview: DetailOverview | null | undefined,
  fallbackCode: string,
  fallbackDate: string,
) {
  return [
    {
      label: "代码",
      value: formatFieldValue(overview?.ts_code ?? fallbackCode),
    },
    { label: "名称", value: formatFieldValue(overview?.name) },
    { label: "市场板块", value: formatFieldValue(overview?.board) },
    { label: "所属行业", value: formatFieldValue(overview?.industry) },
    { label: "所属地区", value: formatFieldValue(overview?.area) },
    {
      label: "参考日",
      value: formatFieldValue(overview?.trade_date ?? fallbackDate),
    },
    { label: "排名", value: buildRankValue(overview?.rank, overview?.total) },
    { label: "总分", value: formatFieldValue(overview?.total_score) },
    { label: "总市值(亿)", value: formatFieldValue(overview?.total_mv_yi) },
    {
      label: "最相似概念",
      value: formatFieldValue(overview?.most_related_concept),
    },
  ];
}

function buildConceptItems(value: unknown) {
  if (typeof value !== "string") {
    return [];
  }

  const normalized = value.trim();
  if (normalized === "") {
    return [];
  }

  const parts = normalized
    .split(/[;,，；|、/\n]+/)
    .map((item) => item.trim())
    .filter(Boolean);

  return parts.length > 0 ? Array.from(new Set(parts)) : [normalized];
}

function buildConceptPreview(items: string[], limit = WATERMARK_CONCEPT_LIMIT) {
  if (items.length === 0) {
    return "";
  }

  const preview = items.slice(0, limit).join(" / ");
  return items.length > limit ? `${preview} 等${items.length}项` : preview;
}

function formatAutoRefreshSeconds(intervalMs: number) {
  return `${Math.max(1, Math.round(intervalMs / 1000))}秒`;
}

function captureContentScroll(chartCard: HTMLElement | null): ScrollSnapshot {
  const contentElement = getContentScrollElement();
  const chartRect = chartCard?.getBoundingClientRect();
  const contentRect = contentElement?.getBoundingClientRect();
  const viewportTop = contentRect?.top ?? 0;
  const viewportBottom = contentRect?.bottom ?? window.innerHeight;
  const chartEdge = chartRect
    ? chartRect.bottom <= viewportTop
      ? "bottom"
      : chartRect.top < viewportBottom && chartRect.bottom > viewportTop
        ? "top"
        : null
    : null;

  return {
    left: contentElement?.scrollLeft ?? window.scrollX,
    top: contentElement?.scrollTop ?? window.scrollY,
    chartEdge,
    chartEdgeViewportOffset:
      chartEdge === "bottom"
        ? (chartRect?.bottom ?? null)
        : chartEdge === "top"
          ? (chartRect?.top ?? null)
          : null,
  };
}

function buildRankValue(rank: unknown, total: unknown) {
  const rankText = formatFieldValue(rank);
  if (rankText === "--") {
    return "--";
  }
  const totalText = formatFieldValue(total);
  return totalText === "--" ? rankText : `${rankText} / ${totalText}`;
}

function buildSimilarityReasonText(row: StockSimilarityRow) {
  const parts: string[] = [];

  if (row.matchedConcepts.length > 0) {
    parts.push(`概念 ${row.matchedConcepts.join("、")}`);
  }
  if (row.sameIndustry && row.industry) {
    parts.push(`行业 ${row.industry}`);
  }
  if (row.matchedSceneNames.length > 0) {
    parts.push(`场景 ${row.matchedSceneNames.join("、")}`);
  }

  return parts.length > 0 ? parts.join(" | ") : "未命中可展示的相似标签";
}

function buildSceneRowKey(row: DetailSceneTriggerRow) {
  return `${row.scene_name}-${row.hit_date ?? "none"}`;
}

function toSceneStageLabel(value: string | null | undefined) {
  const normalized = value?.trim().toLowerCase() ?? "";
  if (normalized === "observe") {
    return "观察";
  }
  if (normalized === "trigger") {
    return "触发";
  }
  if (normalized === "confirm") {
    return "确认";
  }
  if (normalized === "fail") {
    return "失效";
  }
  if (normalized === "idle") {
    return "空闲";
  }
  if (normalized === "") {
    return "未进入";
  }
  return value?.trim() ?? "未进入";
}

function getSceneStageToken(value: string | null | undefined) {
  const normalized = value?.trim().toLowerCase() ?? "idle";
  if (["observe", "trigger", "confirm", "fail"].includes(normalized)) {
    return normalized;
  }
  return "idle";
}

function buildSceneStatusRows(
  detail: StockDetailPageData | null | undefined,
): DetailSceneTriggerRow[] {
  const triggered = detail?.strategy_scenes?.triggered ?? EMPTY_SCENE_ROWS;
  const untriggered = detail?.strategy_scenes?.untriggered ?? EMPTY_SCENE_ROWS;
  return [...triggered, ...untriggered];
}

function buildSceneStatusStats(rows: DetailSceneTriggerRow[]) {
  const counter = new Map<string, number>([
    ["observe", 0],
    ["trigger", 0],
    ["confirm", 0],
    ["fail", 0],
    ["idle", 0],
  ]);

  rows.forEach((row) => {
    const key = getSceneStageToken(row.stage);
    counter.set(key, (counter.get(key) ?? 0) + 1);
  });

  const total = rows.length;
  const colors: Record<string, string> = {
    observe: "#f59e0b",
    trigger: "#2563eb",
    confirm: "#16a34a",
    fail: "#dc2626",
    idle: "#64748b",
  };

  return ["observe", "trigger", "confirm", "fail", "idle"].map((key) => {
    const count = counter.get(key) ?? 0;
    const ratio = total > 0 ? (count / total) * 100 : 0;
    return {
      key,
      label: toSceneStageLabel(key),
      count,
      ratio,
      color: colors[key],
    };
  });
}

type SceneOverviewItem = {
  sceneName: string;
  stage: string | null | undefined;
  stageScore: number | null;
  riskScore: number | null;
  sceneRank: number | null;
  hitDate: string;
  lag: number | null;
  sceneRuleScore: number | null;
  sceneRuleTriggered: boolean;
  contributionPct: number | null;
  contributionPctDisplay: number | null;
  color: string;
  sceneRow: DetailSceneTriggerRow;
};

const SCENE_OVERVIEW_COLORS = [
  "#2563eb",
  "#dc2626",
  "#16a34a",
  "#d97706",
  "#7c3aed",
  "#0891b2",
  "#c026d3",
  "#92400e",
  "#4b5563",
  "#4d7c0f",
] as const;

function getSceneOverviewColor(index: number) {
  return SCENE_OVERVIEW_COLORS[index % SCENE_OVERVIEW_COLORS.length];
}

function buildSceneRuleScoreBundle(rows: DetailStrategyTriggerRow[]) {
  const byScene = new Map<string, number>();
  const triggeredScenes = new Set<string>();

  let assignedTotal = 0;
  rows.forEach((row) => {
    const sceneName = row.scene_name?.trim();
    if (!sceneName) {
      return;
    }
    if (isStrategyTriggered(row)) {
      triggeredScenes.add(sceneName);
    }
    const ruleScore =
      typeof row.rule_score === "number" && Number.isFinite(row.rule_score)
        ? row.rule_score
        : null;
    if (ruleScore === null) {
      return;
    }
    assignedTotal += ruleScore;
    byScene.set(sceneName, (byScene.get(sceneName) ?? 0) + ruleScore);
  });

  return { byScene, triggeredScenes, assignedTotal };
}

function buildSceneRuleScoreMap(
  detail: StockDetailPageData | null | undefined,
) {
  return buildSceneRuleScoreBundle([
    ...(detail?.strategy_triggers?.triggered ?? []),
    ...(detail?.strategy_triggers?.untriggered ?? []),
  ]);
}

function buildSceneOverviewItems(
  rows: DetailSceneTriggerRow[],
  sceneRuleScoreMap: Map<string, number>,
  triggeredSceneNames: Set<string>,
  assignedRuleTotal: number,
): SceneOverviewItem[] {
  const sortedRows = [...rows].sort((left, right) => {
    const leftRank =
      typeof left.scene_rank === "number" ? left.scene_rank : null;
    const rightRank =
      typeof right.scene_rank === "number" ? right.scene_rank : null;
    if (leftRank !== null && rightRank !== null && leftRank !== rightRank) {
      return leftRank - rightRank;
    }
    if (leftRank !== null && rightRank === null) {
      return -1;
    }
    if (leftRank === null && rightRank !== null) {
      return 1;
    }

    const leftScore =
      typeof left.stage_score === "number" && Number.isFinite(left.stage_score)
        ? left.stage_score
        : Number.NEGATIVE_INFINITY;
    const rightScore =
      typeof right.stage_score === "number" &&
      Number.isFinite(right.stage_score)
        ? right.stage_score
        : Number.NEGATIVE_INFINITY;
    if (leftScore !== rightScore) {
      return rightScore - leftScore;
    }
    return left.scene_name.localeCompare(right.scene_name, "zh-Hans-CN");
  });

  const denominator = assignedRuleTotal !== 0 ? assignedRuleTotal : null;

  const baseItems = sortedRows.map((row, index) => {
    const stageScore =
      typeof row.stage_score === "number" && Number.isFinite(row.stage_score)
        ? row.stage_score
        : null;
    const normalizedSceneName = row.scene_name.trim();
    const sceneRuleScore = sceneRuleScoreMap.get(normalizedSceneName) ?? null;

    return {
      sceneName: row.scene_name,
      stage: row.stage,
      stageScore,
      riskScore:
        typeof row.risk_score === "number" && Number.isFinite(row.risk_score)
          ? row.risk_score
          : null,
      sceneRank: typeof row.scene_rank === "number" ? row.scene_rank : null,
      hitDate: row.hit_date?.trim() ?? "",
      lag:
        typeof row.lag === "number" && Number.isFinite(row.lag)
          ? row.lag
          : null,
      sceneRuleScore,
      sceneRuleTriggered: triggeredSceneNames.has(normalizedSceneName),
      contributionPct:
        denominator !== null && sceneRuleScore !== null
          ? (sceneRuleScore / denominator) * 100
          : null,
      contributionPctDisplay: null,
      color: getSceneOverviewColor(index),
      sceneRow: row,
    } as SceneOverviewItem;
  });

  const validIndices = baseItems
    .map((item, index) => ({ index, value: item.contributionPct }))
    .filter(
      (item): item is { index: number; value: number } => item.value !== null,
    );

  if (validIndices.length === 0) {
    return baseItems;
  }

  const scaled = validIndices.map(({ index, value }) => {
    const scaledValue = value * 10;
    const floorInt = Math.floor(scaledValue);
    return {
      index,
      floorInt,
      remainder: scaledValue - floorInt,
    };
  });

  const floorIntSum = scaled.reduce((acc, item) => acc + item.floorInt, 0);
  const needSteps = Math.max(0, 1000 - floorIntSum);

  scaled
    .sort((a, b) => b.remainder - a.remainder)
    .forEach((item, position) => {
      const displayInt = item.floorInt + (position < needSteps ? 1 : 0);
      baseItems[item.index].contributionPctDisplay = displayInt / 10;
    });

  return baseItems;
}

function StrategyTableSection({
  title,
  rows,
  emptyText,
  sectionKind,
  compareRowMap,
  compareTradeDate,
  outReferenceTradeDate,
}: {
  title: string;
  rows: DetailStrategyTriggerRow[] | undefined;
  emptyText: string;
  sectionKind: "triggered" | "untriggered" | "mixed";
  compareRowMap?: Map<string, DetailStrategyTriggerRow> | null;
  compareTradeDate?: string | null;
  outReferenceTradeDate?: string | null;
}) {
  const showScoreColumn = sectionKind !== "untriggered";
  const effectiveRows = useMemo(() => {
    const nextRows = [...(rows ?? [])];
    if (sectionKind !== "mixed" && sectionKind !== "untriggered") {
      return nextRows;
    }

    nextRows.sort((left, right) => {
      const leftOut = isStrategyOutRow(
        left,
        compareRowMap,
        compareTradeDate,
        outReferenceTradeDate,
      );
      const rightOut = isStrategyOutRow(
        right,
        compareRowMap,
        compareTradeDate,
        outReferenceTradeDate,
      );
      if (leftOut === rightOut) {
        return 0;
      }
      return leftOut ? -1 : 1;
    });

    return nextRows;
  }, [
    compareRowMap,
    compareTradeDate,
    outReferenceTradeDate,
    rows,
    sectionKind,
  ]);
  const sortDefinitions = useMemo(
    () =>
      ({
        ...(showScoreColumn
          ? {
              rule_score: {
                value: (row: DetailStrategyTriggerRow) => row.rule_score,
              },
            }
          : {}),
        hit_date: { value: (row) => row.hit_date },
        lag: { value: (row) => row.lag },
      }) satisfies Partial<
        Record<DetailStrategySortKey, SortDefinition<DetailStrategyTriggerRow>>
      >,
    [showScoreColumn],
  );
  const { sortKey, sortDirection, sortedRows, toggleSort } = useTableSort<
    DetailStrategyTriggerRow,
    DetailStrategySortKey
  >(effectiveRows, sortDefinitions);

  return (
    <section className="details-subcard">
      <h4 className="details-subcard-title">{title}</h4>
      {effectiveRows.length === 0 ? (
        <div className="details-empty details-empty-soft">{emptyText}</div>
      ) : (
        <div className="details-table-wrap">
          <table className="details-table details-table-strategy">
            <colgroup>
              <col className="details-col-rule" />
              {showScoreColumn ? <col className="details-col-score" /> : null}
              <col className="details-col-date" />
              <col className="details-col-lag" />
              <col className="details-col-tag" />
              <col className="details-col-explain" />
            </colgroup>
            <thead>
              <tr>
                <th>策略</th>
                {showScoreColumn ? (
                  <th
                    aria-sort={getAriaSort(
                      sortKey === "rule_score",
                      sortDirection,
                    )}
                  >
                    <TableSortButton
                      label="分值"
                      isActive={sortKey === "rule_score"}
                      direction={sortDirection}
                      onClick={() => toggleSort("rule_score")}
                      title={`按${title}中的分值排序`}
                    />
                  </th>
                ) : null}
                <th
                  aria-sort={getAriaSort(sortKey === "hit_date", sortDirection)}
                >
                  <TableSortButton
                    label="最近命中"
                    isActive={sortKey === "hit_date"}
                    direction={sortDirection}
                    onClick={() => toggleSort("hit_date")}
                    title={`按${title}中的最近命中日期排序`}
                  />
                </th>
                <th aria-sort={getAriaSort(sortKey === "lag", sortDirection)}>
                  <TableSortButton
                    label="距今"
                    isActive={sortKey === "lag"}
                    direction={sortDirection}
                    onClick={() => toggleSort("lag")}
                    title={`按${title}中的距今排序`}
                  />
                </th>
                <th>标签</th>
                <th>说明</th>
              </tr>
            </thead>
            <tbody>
              {sortedRows.map((row) => {
                const key = `${row.rule_name}-${row.hit_date ?? ""}-${row.tag ?? ""}`;
                const currentScore = getStrategyRuleScore(row);
                const normalizedCompareTradeDate =
                  compareTradeDate?.trim() ?? "";
                const normalizedOutReferenceTradeDate =
                  outReferenceTradeDate?.trim() ?? "";
                const compareScore =
                  compareRowMap && normalizedCompareTradeDate !== ""
                    ? getComparedStrategyRuleScore(row.rule_name, compareRowMap)
                    : null;
                const hasCompareScore = compareScore !== null;
                const compareTriggered =
                  compareRowMap && normalizedCompareTradeDate !== ""
                    ? getComparedStrategyTriggered(row.rule_name, compareRowMap)
                    : null;
                const wasTriggered = compareTriggered === true;
                const isTriggered = isStrategyTriggered(row);
                const scoreDelta = currentScore - (compareScore ?? 0);
                const rowIsOut = isStrategyOutRow(
                  row,
                  compareRowMap,
                  normalizedCompareTradeDate,
                  normalizedOutReferenceTradeDate,
                );
                let changeType = "";
                let badgeText = "";
                let badgeTitle = "";

                if (rowIsOut) {
                  changeType = "out";
                  badgeText = "OUT";
                  badgeTitle =
                    normalizedCompareTradeDate !== ""
                      ? `相对 ${normalizedCompareTradeDate} 由触发转为未触发`
                      : `相对 ${normalizedOutReferenceTradeDate} 由触发转为未触发`;
                } else if (hasCompareScore) {
                  if (
                    sectionKind !== "untriggered" &&
                    isTriggered &&
                    !wasTriggered
                  ) {
                    changeType = "new";
                    badgeText = "NEW";
                    badgeTitle = `相对 ${normalizedCompareTradeDate} 为新触发`;
                  } else if (
                    sectionKind !== "untriggered" &&
                    isTriggered &&
                    wasTriggered &&
                    Math.abs(scoreDelta) >= Number.EPSILON
                  ) {
                    changeType = scoreDelta > 0 ? "up" : "down";
                    badgeText = formatSignedNumber(scoreDelta);
                    badgeTitle = `相对 ${normalizedCompareTradeDate} ${badgeText}`;
                  }
                }

                return (
                  <tr
                    className={
                      changeType
                        ? `details-table-strategy-row details-table-strategy-row-${changeType}`
                        : ""
                    }
                    key={key}
                  >
                    <td>{formatFieldValue(row.rule_name)}</td>
                    {showScoreColumn ? (
                      <td>
                        <div className="details-strategy-score-cell">
                          <span>{formatFieldValue(row.rule_score)}</span>
                          {badgeText ? (
                            <span
                              className={`details-strategy-delta details-strategy-delta-${changeType}`}
                              title={badgeTitle}
                            >
                              {badgeText}
                            </span>
                          ) : null}
                        </div>
                      </td>
                    ) : null}
                    <td>{formatFieldValue(row.hit_date)}</td>
                    <td>{formatFieldValue(row.lag)}</td>
                    <td>{formatFieldValue(row.tag)}</td>
                    <td title={formatFieldValue(row.explain ?? row.when)}>
                      {formatFieldValue(row.explain ?? row.when)}
                    </td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        </div>
      )}
    </section>
  );
}

function SceneOverviewTableSection({
  items,
  emptyText,
  selectedKey,
  onSelectRow,
  compareRuleScoreMap,
  compareTriggeredSceneNames,
  compareTradeDate,
}: {
  items: SceneOverviewItem[];
  emptyText: string;
  selectedKey?: string | null;
  onSelectRow?: (row: DetailSceneTriggerRow) => void;
  compareRuleScoreMap?: Map<string, number> | null;
  compareTriggeredSceneNames?: Set<string> | null;
  compareTradeDate?: string | null;
}) {
  const sortDefinitions = useMemo(
    () =>
      ({
        scene_name: { value: (item: SceneOverviewItem) => item.sceneName },
        scene_rank: { value: (item: SceneOverviewItem) => item.sceneRank },
        stage_score: { value: (item: SceneOverviewItem) => item.stageScore },
        risk_score: { value: (item: SceneOverviewItem) => item.riskScore },
        hit_date: { value: (item: SceneOverviewItem) => item.hitDate },
        lag: { value: (item: SceneOverviewItem) => item.lag },
        scene_rule_score: {
          value: (item: SceneOverviewItem) => item.sceneRuleScore,
        },
        contribution_pct: {
          value: (item: SceneOverviewItem) => item.contributionPctDisplay,
        },
      }) satisfies Partial<
        Record<SceneOverviewSortKey, SortDefinition<SceneOverviewItem>>
      >,
    [],
  );
  const { sortKey, sortDirection, sortedRows, toggleSort } = useTableSort<
    SceneOverviewItem,
    SceneOverviewSortKey
  >(items, sortDefinitions, { key: "scene_rank", direction: "asc" });

  if (items.length === 0) {
    return <div className="details-empty details-empty-soft">{emptyText}</div>;
  }

  return (
    <div className="details-scene-overview-table-wrap">
      <table className="details-table details-table-scene details-table-scene-overview">
        <colgroup>
          <col className="details-col-scene-name" />
          <col className="details-col-scene-stage" />
          <col className="details-col-scene-rank" />
          <col className="details-col-scene-score" />
          <col className="details-col-scene-score" />
          <col className="details-col-date" />
          <col className="details-col-lag" />
          <col className="details-col-scene-score" />
          <col className="details-col-scene-contrib" />
        </colgroup>
        <thead>
          <tr>
            <th
              aria-sort={getAriaSort(sortKey === "scene_name", sortDirection)}
            >
              <TableSortButton
                label="场景"
                isActive={sortKey === "scene_name"}
                direction={sortDirection}
                onClick={() => toggleSort("scene_name")}
                title="按场景名称排序"
              />
            </th>
            <th>状态</th>
            <th
              aria-sort={getAriaSort(sortKey === "scene_rank", sortDirection)}
            >
              <TableSortButton
                label="全市场截面排名"
                isActive={sortKey === "scene_rank"}
                direction={sortDirection}
                onClick={() => toggleSort("scene_rank")}
                title="按全市场截面排名排序"
              />
            </th>
            <th
              aria-sort={getAriaSort(sortKey === "stage_score", sortDirection)}
            >
              <TableSortButton
                label="阶段分"
                isActive={sortKey === "stage_score"}
                direction={sortDirection}
                onClick={() => toggleSort("stage_score")}
                title="按阶段分排序"
              />
            </th>
            <th
              aria-sort={getAriaSort(sortKey === "risk_score", sortDirection)}
            >
              <TableSortButton
                label="风险分"
                isActive={sortKey === "risk_score"}
                direction={sortDirection}
                onClick={() => toggleSort("risk_score")}
                title="按风险分排序"
              />
            </th>
            <th aria-sort={getAriaSort(sortKey === "hit_date", sortDirection)}>
              <TableSortButton
                label="最近命中"
                isActive={sortKey === "hit_date"}
                direction={sortDirection}
                onClick={() => toggleSort("hit_date")}
                title="按最近命中排序"
              />
            </th>
            <th aria-sort={getAriaSort(sortKey === "lag", sortDirection)}>
              <TableSortButton
                label="距今"
                isActive={sortKey === "lag"}
                direction={sortDirection}
                onClick={() => toggleSort("lag")}
                title="按距今排序"
              />
            </th>
            <th
              aria-sort={getAriaSort(
                sortKey === "scene_rule_score",
                sortDirection,
              )}
            >
              <TableSortButton
                label="scene得分"
                isActive={sortKey === "scene_rule_score"}
                direction={sortDirection}
                onClick={() => toggleSort("scene_rule_score")}
                title="按 scene 得分排序"
              />
            </th>
            <th
              aria-sort={getAriaSort(
                sortKey === "contribution_pct",
                sortDirection,
              )}
            >
              <TableSortButton
                label="scene贡献占比"
                isActive={sortKey === "contribution_pct"}
                direction={sortDirection}
                onClick={() => toggleSort("contribution_pct")}
                title="按 scene 贡献占比排序"
              />
            </th>
          </tr>
        </thead>
        <tbody>
          {sortedRows.map((item) => {
            const stageToken = getSceneStageToken(item.stage);
            const rowKey = buildSceneRowKey(item.sceneRow);
            const isSelected = selectedKey === rowKey;
            const normalizedCompareTradeDate = compareTradeDate?.trim() ?? "";
            const normalizedSceneName = item.sceneName.trim();
            const hasComparison =
              compareRuleScoreMap !== null &&
              compareRuleScoreMap !== undefined &&
              compareTriggeredSceneNames !== null &&
              compareTriggeredSceneNames !== undefined &&
              normalizedCompareTradeDate !== "";
            const compareScore = hasComparison
              ? (compareRuleScoreMap.get(normalizedSceneName) ?? 0)
              : null;
            const wasTriggered = hasComparison
              ? compareTriggeredSceneNames.has(normalizedSceneName)
              : false;
            const currentScore = item.sceneRuleScore ?? 0;
            const scoreDelta = currentScore - (compareScore ?? 0);
            let changeType = "";
            let badgeText = "";
            let badgeTitle = "";

            if (hasComparison) {
              if (!item.sceneRuleTriggered && wasTriggered) {
                changeType = "out";
                badgeText = "OUT";
                badgeTitle = `相对 ${normalizedCompareTradeDate} 由触发转为未触发`;
              } else if (item.sceneRuleTriggered && !wasTriggered) {
                changeType = "new";
                badgeText = "NEW";
                badgeTitle = `相对 ${normalizedCompareTradeDate} 为新触发`;
              } else if (
                item.sceneRuleTriggered &&
                wasTriggered &&
                Math.abs(scoreDelta) >= Number.EPSILON
              ) {
                changeType = scoreDelta > 0 ? "up" : "down";
                badgeText = formatSignedNumber(scoreDelta);
                badgeTitle = `相对 ${normalizedCompareTradeDate} ${badgeText}`;
              }
            }

            return (
              <tr
                className={[
                  isSelected ? "details-table-current-row" : "",
                  changeType ? `details-table-strategy-row-${changeType}` : "",
                ]
                  .filter(Boolean)
                  .join(" ")}
                key={rowKey}
                onClick={() => onSelectRow?.(item.sceneRow)}
              >
                <td>
                  <button
                    className="details-scene-link-btn"
                    type="button"
                    onClick={(event) => {
                      event.stopPropagation();
                      onSelectRow?.(item.sceneRow);
                    }}
                  >
                    {formatFieldValue(item.sceneName)}
                  </button>
                </td>
                <td>
                  <span className={`details-scene-stage-chip is-${stageToken}`}>
                    {toSceneStageLabel(item.stage)}
                  </span>
                </td>
                <td>{item.sceneRank === null ? "--" : `#${item.sceneRank}`}</td>
                <td>{formatFieldValue(item.stageScore)}</td>
                <td>{formatFieldValue(item.riskScore)}</td>
                <td>{formatFieldValue(item.hitDate)}</td>
                <td>{formatFieldValue(item.lag)}</td>
                <td>
                  <div className="details-strategy-score-cell">
                    <span>{formatFieldValue(item.sceneRuleScore)}</span>
                    {badgeText ? (
                      <span
                        className={`details-strategy-delta details-strategy-delta-${changeType}`}
                        title={badgeTitle}
                      >
                        {badgeText}
                      </span>
                    ) : null}
                  </div>
                </td>
                <td>
                  {item.contributionPctDisplay === null
                    ? "--"
                    : `${item.contributionPctDisplay.toFixed(1)}%`}
                </td>
              </tr>
            );
          })}
        </tbody>
      </table>
    </div>
  );
}

function renderFieldGrid(rows: FieldRow[]) {
  return (
    <div className="details-info-grid">
      {rows.map((row) => (
        <div className="details-info-item" key={row.label}>
          <span>{row.label}</span>
          <strong title={row.value}>{row.value}</strong>
        </div>
      ))}
    </div>
  );
}

function OverviewSummarySection({
  rows,
  conceptText,
  conceptCount,
  overviewCardRef,
}: {
  rows: FieldRow[];
  conceptText: string;
  conceptCount: number;
  overviewCardRef: { current: HTMLElement | null };
}) {
  return (
    <section
      className="details-card details-overview-card"
      ref={overviewCardRef}
    >
      <h3 className="details-subtitle">总览</h3>
      <div className="details-overview-card-body">
        {renderFieldGrid(rows)}
        <div className="details-concept-block">
          <div className="details-concept-head">
            <strong>概念</strong>
            <span>
              {conceptCount > 0 ? `${conceptCount} 项` : "暂无概念信息"}
            </span>
          </div>
          <div className="details-concept-panel">
            {conceptCount > 0 ? (
              <div className="details-concept-text" title={conceptText}>
                {conceptText}
              </div>
            ) : (
              <div className="details-empty details-empty-soft">
                暂无概念信息
              </div>
            )}
          </div>
        </div>
      </div>
    </section>
  );
}

function SimilaritySection({
  data,
  loading,
  error,
  tradeDate,
  sourcePath,
  intervalRestore,
  navigationItems,
}: {
  data: StockSimilarityPageData | null | undefined;
  loading: boolean;
  error: string;
  tradeDate: string | null;
  sourcePath: string | null;
  intervalRestore: IntervalRestoreRequest | null;
  navigationItems: DetailsNavigationItem[];
}) {
  const items = data?.items ?? [];

  return (
    <section className="details-card details-rank-card details-similarity-card">
      <div className="details-section-head details-section-head-strategy details-similarity-head">
        <div>
          <h3 className="details-subtitle">相似股票</h3>
        </div>
      </div>
      <div className="details-rank-card-body details-similarity-card-body">
        {loading ? (
          <div className="details-empty details-empty-soft">
            相似股票加载中...
          </div>
        ) : error ? (
          <div className="details-empty details-empty-soft">{error}</div>
        ) : items.length === 0 ? (
          <div className="details-empty details-empty-soft">暂无相似股票</div>
        ) : (
          <div className="details-table-wrap details-similarity-table-wrap">
            <table className="details-table details-similarity-table">
              <thead>
                <tr>
                  <th>股票</th>
                  <th>相似度</th>
                  <th>总榜</th>
                </tr>
              </thead>
              <tbody>
                {items.map((row) => (
                  <tr key={row.tsCode}>
                    <td>
                      <DetailsLink
                        className="details-similarity-stock-btn"
                        tsCode={row.tsCode}
                        tradeDate={tradeDate}
                        intervalStartTradeDate={
                          intervalRestore?.startTradeDate ?? null
                        }
                        intervalEndTradeDate={
                          intervalRestore?.endTradeDate ?? null
                        }
                        sourcePath={sourcePath}
                        navigationItems={navigationItems}
                        title={`查看 ${row.name?.trim() || splitTsCode(row.tsCode)} 详情`}
                      >
                        <strong>
                          {row.name?.trim() || splitTsCode(row.tsCode)}
                        </strong>
                        <span className="details-similarity-stock-code">
                          {row.tsCode}
                        </span>
                      </DetailsLink>
                      <div
                        className="details-similarity-meta"
                        title={buildSimilarityReasonText(row)}
                      >
                        {buildSimilarityReasonText(row)}
                      </div>
                    </td>
                    <td>{formatNumber(row.similarityScore, 1)}</td>
                    <td>
                      {row.rank === null || row.rank === undefined
                        ? "--"
                        : `#${row.rank}`}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </div>
    </section>
  );
}

export default function DetailsPage({
  variant = "default",
  navigationItems,
  evidenceSelection,
  evidenceNavigationItems,
  strategyCompareSnapshot: externalStrategyCompareSnapshot = null,
}: DetailsPageProps) {
  const [searchParams] = useSearchParams();
  const { excludedConcepts } = useConceptExclusions();
  const [sourcePath, setSourcePath] = useState(() => readStoredSourcePath());
  const [tradeDateInput, setTradeDateInput] = useState("");
  const [lookupInput, setLookupInput] = useState("");
  const [topLimitInput, setTopLimitInput] = useState(DEFAULT_TOP_LIMIT);

  const [topRows, setTopRows] = useState<OverviewRow[]>([]);
  const [stockLookupRows, setStockLookupRows] = useState<StockLookupRow[]>([]);
  const [topResolvedDate, setTopResolvedDate] = useState("");
  const [detailData, setDetailData] = useState<StockDetailPageData | null>(
    null,
  );
  const [dateOptions, setDateOptions] = useState<string[]>([]);
  const [lookupFocused, setLookupFocused] = useState(false);
  const [inlineNavigationItems, setInlineNavigationItems] = useState<
    DetailsNavigationItem[] | null
  >(null);
  const [overviewCardHeight, setOverviewCardHeight] = useState<number | null>(
    null,
  );

  const [topLoading, setTopLoading] = useState(false);
  const [detailLoading, setDetailLoading] = useState(false);
  const [detailIndicatorsLoading, setDetailIndicatorsLoading] = useState(false);
  const [detailIndicatorsNotice, setDetailIndicatorsNotice] = useState("");
  const [dateOptionsLoading, setDateOptionsLoading] = useState(false);
  const [topError, setTopError] = useState("");
  const [detailError, setDetailError] = useState("");
  const [strategySplitRatio, setStrategySplitRatio] = useState(
    STRATEGY_SPLIT_DEFAULT,
  );
  const [strategySplitDragging, setStrategySplitDragging] = useState(false);
  const [isStrategyStacked, setIsStrategyStacked] = useState(false);
  const [watchObserveItems, setWatchObserveItems] = useState<WatchObserveRow[]>(
    [],
  );
  const [watchObserveNotice, setWatchObserveNotice] = useState("");
  const [watchObserveSavingAction, setWatchObserveSavingAction] = useState<
    "add" | "remove" | null
  >(null);
  const watchObserveSaving = watchObserveSavingAction !== null;
  const watchObserveMutationVersionRef = useRef(0);
  const [detailRealtimeData, setDetailRealtimeData] =
    useState<StockDetailRealtimeData | null>(null);
  const [detailIntradayData, setDetailIntradayData] =
    useState<TencentIntradayData | null>(null);
  const [detailIntradayLoading, setDetailIntradayLoading] = useState(false);
  const [detailIntradayError, setDetailIntradayError] = useState("");
  const [detailIntradayVisible, setDetailIntradayVisible] = useState(
    () =>
      searchParams.get("autoIntraday") === "1" ||
      searchParams.get("autoRealtime") === "1",
  );
  const [detailRealtimeLoading, setDetailRealtimeLoading] = useState(false);
  const [detailRealtimeNotice, setDetailRealtimeNotice] = useState("");
  const [stockSimilarityLoading, setStockSimilarityLoading] = useState(false);
  const [stockSimilarityError, setStockSimilarityError] = useState("");
  const [detailStrategyLoading, setDetailStrategyLoading] = useState(false);
  const [detailStrategyError, setDetailStrategyError] = useState("");
  const [prevRanksLoading, setPrevRanksLoading] = useState(false);
  const [prevRanksError, setPrevRanksError] = useState("");
  const [detailRealtimePinned, setDetailRealtimePinned] = useState(false);
  const [detailsNavAutoDirection, setDetailsNavAutoDirection] =
    useState<DetailsAutoNavDirection | null>(null);
  const [
    detailsNavLongPressIntervalSeconds,
    setDetailsNavLongPressIntervalSeconds,
  ] = useState(() => readStoredDetailsNavLongPressIntervalSeconds());
  const [strategyCompareSnapshot, setStrategyCompareSnapshot] =
    useState<StrategyCompareSnapshot | null>(
      externalStrategyCompareSnapshot ?? null,
    );
  const [sceneDetailModalOpen, setSceneDetailModalOpen] = useState(false);
  const [sceneDetailTarget, setSceneDetailTarget] =
    useState<DetailSceneTriggerRow | null>(null);
  const [activeIntervalContext, setActiveIntervalContext] =
    useState<IntervalRestoreRequest | null>(null);
  const [pendingIntervalRestore, setPendingIntervalRestore] =
    useState<IntervalRestoreRequest | null>(null);
  const detailChartRef = useRef<DetailChartHandle | null>(null);
  const chartCardRef = useRef<HTMLElement | null>(null);
  const overviewCardRef = useRef<HTMLElement | null>(null);
  const strategyGridRef = useRef<HTMLDivElement | null>(null);
  const strategyResizePointerIdRef = useRef<number | null>(null);
  const currentRankRowRef = useRef<HTMLTableRowElement | null>(null);
  const rankTableWrapRef = useRef<HTMLDivElement | null>(null);
  const pendingPageScrollRef = useRef<ScrollSnapshot | null>(null);
  const autoFillTopRef = useRef(true);
  const detailRealtimeLongPressTimerRef = useRef<number | null>(null);
  const detailRealtimeLongPressHandledRef = useRef(false);
  const detailRealtimeLoadingRef = useRef(false);
  const detailRealtimeAutoRefreshKeyRef = useRef("");
  const detailRealtimeRequestKeyRef = useRef("");
  const detailRequestIdRef = useRef(0);
  const detailIntradayRequestIdRef = useRef(0);
  const detailIntradayRequestKeyRef = useRef("");
  const detailIntradayLoadedKeyRef = useRef("");
  const detailIntradayPendingRef = useRef<Promise<TencentIntradayData> | null>(
    null,
  );
  const stockSimilarityRequestKeyRef = useRef("");
  const detailStrategyRequestKeyRef = useRef("");
  const prevRanksRequestKeyRef = useRef("");
  const detailsNavLongPressTimerRef = useRef<number | null>(null);
  const detailsNavLongPressHandledRef = useRef(false);

  const sourcePathTrimmed = sourcePath.trim();
  const isLinkedOverlay = variant === "linked-overlay";
  const routeTsCode = sanitizeCodeInput(searchParams.get("tsCode") ?? "");
  const routeTradeDate = searchParams.get("tradeDate")?.trim() ?? "";
  const routeIntervalStartTradeDate =
    searchParams.get("intervalStartTradeDate")?.trim() ?? "";
  const routeIntervalEndTradeDate =
    searchParams.get("intervalEndTradeDate")?.trim() ?? "";
  const routeSourcePath = searchParams.get("sourcePath")?.trim() ?? "";
  const routeAutoIntraday =
    searchParams.get("autoIntraday") === "1" ||
    searchParams.get("autoRealtime") === "1";
  const routeIntervalRestore = useMemo(
    () =>
      normalizeIntervalRestoreRequest(
        routeIntervalStartTradeDate,
        routeIntervalEndTradeDate,
      ),
    [routeIntervalEndTradeDate, routeIntervalStartTradeDate],
  );
  const routeEffectiveTradeDate = routeIntervalEndTradeDate || routeTradeDate;
  const inputCodeDigits = sanitizeCodeInput(lookupInput);
  const normalizedCode =
    inputCodeDigits.length === 6 ? stdTsCode(inputCodeDigits) : "";
  const deferredLookupInput = useDeferredValue(lookupInput);
  const stockNameCandidates = useMemo(
    () =>
      buildStockLookupCandidates(
        stockLookupRows,
        deferredLookupInput,
        MAX_STOCK_NAME_CANDIDATES,
      ),
    [deferredLookupInput, stockLookupRows],
  );
  const exactStockLookupMatch = useMemo(
    () => findExactStockLookupMatch(stockLookupRows, lookupInput),
    [stockLookupRows, lookupInput],
  );
  const selectedTopDigits = exactStockLookupMatch
    ? getLookupDigits(exactStockLookupMatch.ts_code)
    : inputCodeDigits;
  const selectedTopValue = findMatchingTopValue(topRows, selectedTopDigits);
  const readTargetCode =
    normalizedCode ||
    (exactStockLookupMatch
      ? stdTsCode(getLookupDigits(exactStockLookupMatch.ts_code))
      : "");
  const showStockNameCandidates =
    lookupFocused &&
    lookupInput.trim() !== "" &&
    stockNameCandidates.length > 0;
  const linkedNavigationItems = useMemo(
    () => normalizeNavigationItems(navigationItems),
    [navigationItems],
  );
  const normalizedEvidenceNavigationItems = useMemo(
    () => normalizeNavigationItems(evidenceNavigationItems),
    [evidenceNavigationItems],
  );
  const evidenceSelfItems = useMemo(
    () =>
      normalizedEvidenceNavigationItems.filter((item) => item.role === "self"),
    [normalizedEvidenceNavigationItems],
  );
  const [selectedEvidenceItem, setSelectedEvidenceItem] =
    useState<DetailsNavigationItem | null>(null);

  useEffect(() => {
    setStrategyCompareSnapshot(externalStrategyCompareSnapshot ?? null);
  }, [externalStrategyCompareSnapshot]);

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

  const loadDetailIntraday = useCallback(
    async (
      nextTsCode: string,
      force = false,
      nextSourcePath = sourcePathTrimmed,
    ) => {
      const normalizedTsCode = nextTsCode.trim();
      const normalizedSourcePath = nextSourcePath.trim();
      if (normalizedTsCode === "" || normalizedTsCode === "--") {
        detailIntradayRequestIdRef.current += 1;
        detailIntradayRequestKeyRef.current = "";
        detailIntradayLoadedKeyRef.current = "";
        setDetailIntradayData(null);
        setDetailIntradayLoading(false);
        setDetailIntradayError("");
        return null;
      }
      if (normalizedSourcePath === "") {
        setDetailIntradayError("数据目录为空，无法生成实时日K");
        return null;
      }
      const intradayLoadKey = [normalizedSourcePath, normalizedTsCode].join(
        "|",
      );

      if (!force && detailIntradayRequestKeyRef.current === intradayLoadKey) {
        try {
          return await detailIntradayPendingRef.current;
        } catch {
          return null;
        }
      }
      if (!force && detailIntradayLoadedKeyRef.current === intradayLoadKey)
        return null;

      const requestId = detailIntradayRequestIdRef.current + 1;
      detailIntradayRequestIdRef.current = requestId;
      detailIntradayRequestKeyRef.current = intradayLoadKey;
      const realtimeRequestKey = intradayLoadKey;
      detailRealtimeRequestKeyRef.current = realtimeRequestKey;
      if (detailIntradayLoadedKeyRef.current !== intradayLoadKey) {
        detailIntradayLoadedKeyRef.current = "";
        setDetailIntradayData(null);
        setDetailRealtimeData(null);
      }
      setDetailIntradayLoading(true);
      setDetailIntradayError("");
      setDetailRealtimeLoading(true);
      setDetailRealtimeNotice("");
      try {
        const pending = getStockDetailIntraday({
          sourcePath: normalizedSourcePath,
          tsCode: normalizedTsCode,
        });
        detailIntradayPendingRef.current = pending;
        const intraday = await pending;
        if (detailIntradayRequestIdRef.current !== requestId) return null;
        detailIntradayLoadedKeyRef.current = intradayLoadKey;
        setDetailIntradayData(intraday);
        void (async () => {
          await waitForNextPaint();
          if (detailIntradayRequestIdRef.current !== requestId) return;
          setDetailRealtimeLoading(true);
          try {
            const realtime = await getStockDetailRealtime({
              sourcePath: normalizedSourcePath,
              tsCode: normalizedTsCode,
              chartWindowDays: DETAIL_CHART_WINDOW_DAYS,
              realtimeProvider: readStoredRealtimeQuoteProvider(),
            });
            if (detailIntradayRequestIdRef.current !== requestId) return;
            setDetailRealtimeData(realtime);
            setDetailRealtimeNotice("");
          } catch (error) {
            if (detailIntradayRequestIdRef.current === requestId)
              setDetailRealtimeNotice(`刷新实时日K失败: ${String(error)}`);
          } finally {
            if (detailIntradayRequestIdRef.current === requestId)
              setDetailRealtimeLoading(false);
          }
        })();
        return intraday;
      } catch (error) {
        if (detailIntradayRequestIdRef.current !== requestId) {
          return null;
        }
        detailIntradayLoadedKeyRef.current = "";
        setDetailIntradayError(`读取分时失败: ${String(error)}`);
        return null;
      } finally {
        if (detailIntradayRequestIdRef.current === requestId) {
          detailIntradayRequestKeyRef.current = "";
          detailIntradayPendingRef.current = null;
          setDetailIntradayLoading(false);
          if (detailRealtimeRequestKeyRef.current === realtimeRequestKey) {
            setDetailRealtimeLoading(false);
          }
        }
      }
    },
    [sourcePathTrimmed],
  );

  const readDetail = useCallback(
    async (
      nextSourcePath: string,
      nextTradeDate: string,
      nextNormalizedCode: string,
      _intervalRestore?: IntervalRestoreRequest | null,
    ) => {
      const requestId = detailRequestIdRef.current + 1;
      detailRequestIdRef.current = requestId;
      setDetailLoading(false);
      setDetailIndicatorsLoading(false);
      setDetailIndicatorsNotice("");
      if (!nextSourcePath) {
        setDetailError("请先到“数据管理”页完成数据准备");
        return null;
      }

      if (nextNormalizedCode.trim() === "") {
        setDetailError("当前仅支持 6 位纯数字代码");
        return null;
      }

      setDetailLoading(true);
      setDetailError("");
      setStockSimilarityError("");
      setDetailStrategyError("");
      setPrevRanksError("");
      try {
        if (routeAutoIntraday) {
          setDetailData(null);
          await loadDetailIntraday(nextNormalizedCode, false, nextSourcePath);
          await waitForNextPaint();
          await waitForNextPaint();
          if (detailRequestIdRef.current !== requestId) return null;
        }
        const detail = await getStockDetailPage({
          sourcePath: nextSourcePath,
          tradeDate: nextTradeDate.trim() || undefined,
          tsCode: nextNormalizedCode,
          chartWindowDays: DETAIL_CHART_WINDOW_DAYS,
        });

        if (detailRequestIdRef.current !== requestId) {
          return null;
        }

        setDetailData(detail);
        if (!routeAutoIntraday) {
          setDetailRealtimeData(null);
          setDetailRealtimeNotice("");
        }
        setLookupInput(
          detail.overview?.name?.trim() ??
            getLookupDigits(detail.resolved_ts_code ?? nextNormalizedCode),
        );

        const resolvedCode =
          detail.resolved_ts_code?.trim() || nextNormalizedCode;
        const resolvedDate =
          detail.resolved_trade_date?.trim() || nextTradeDate.trim();
        void (async () => {
          await waitForNextPaint();
          if (detailRequestIdRef.current !== requestId || resolvedDate === "") {
            return;
          }
          try {
            const overviewData = await getStockDetailOverview({
              sourcePath: nextSourcePath,
              tradeDate: resolvedDate,
              tsCode: resolvedCode,
            });
            if (
              detailRequestIdRef.current !== requestId ||
              overviewData.resolved_ts_code.trim() !== resolvedCode ||
              overviewData.resolved_trade_date.trim() !== resolvedDate
            ) {
              return;
            }
            setDetailData((current) =>
              current?.resolved_ts_code?.trim() === resolvedCode &&
              current?.resolved_trade_date?.trim() === resolvedDate
                ? { ...current, overview: overviewData.overview }
                : current,
            );
            const resolvedName = overviewData.overview.name?.trim();
            if (resolvedName) {
              setLookupInput(resolvedName);
            }
          } catch {
            // The base chart remains usable when optional overview metadata fails.
          }
        })();
        setDetailIndicatorsLoading(true);
        void (async () => {
          await waitForNextPaint();
          if (detailRequestIdRef.current !== requestId) {
            return;
          }
          try {
            const enriched = await getStockDetailKlineIndicators({
              sourcePath: nextSourcePath,
              tsCode: resolvedCode,
              chartWindowDays: DETAIL_CHART_WINDOW_DAYS,
              watermarkName: detail.overview?.name?.trim() || undefined,
            });
            if (
              detailRequestIdRef.current !== requestId ||
              enriched.resolved_ts_code.trim() !== resolvedCode
            ) {
              return;
            }
            setDetailData((current) =>
              current?.resolved_ts_code?.trim() === resolvedCode
                ? { ...current, kline: enriched.kline }
                : current,
            );
          } catch (error) {
            if (detailRequestIdRef.current === requestId) {
              setDetailIndicatorsNotice(`指标加载失败: ${String(error)}`);
            }
          } finally {
            if (detailRequestIdRef.current === requestId) {
              setDetailIndicatorsLoading(false);
            }
          }
        })();
        return detail;
      } catch (error) {
        if (detailRequestIdRef.current !== requestId) {
          return null;
        }
        setDetailData(null);
        setDetailError(`读取详情失败: ${String(error)}`);
        return null;
      } finally {
        if (detailRequestIdRef.current === requestId) {
          setDetailLoading(false);
        }
      }
    },
    [routeAutoIntraday, loadDetailIntraday],
  );

  useEffect(() => {
    if (!sourcePathTrimmed) {
      setDateOptions([]);
      setTradeDateInput(DEFAULT_DATE_OPTION);
      setStockLookupRows([]);
      setDateOptionsLoading(false);
      return;
    }

    let cancelled = false;
    const loadDateOptions = async () => {
      setDateOptionsLoading(true);
      try {
        const values = normalizeTradeDates(
          await listRankTradeDates(sourcePathTrimmed),
        );
        if (cancelled) {
          return;
        }

        setDateOptions(values);
        setTradeDateInput((current) => pickDateValue(current, values));
        setTopError("");
      } catch (error) {
        if (cancelled) {
          return;
        }

        setDateOptions([]);
        setTradeDateInput(DEFAULT_DATE_OPTION);
        setTopError(`读取日期列表失败: ${String(error)}`);
      } finally {
        if (!cancelled) {
          setDateOptionsLoading(false);
        }
      }
    };

    void loadDateOptions();
    return () => {
      cancelled = true;
    };
  }, [sourcePathTrimmed]);

  useEffect(() => {
    if (!sourcePathTrimmed) {
      setStockLookupRows([]);
      return;
    }

    let cancelled = false;
    const loadStockLookupRows = async () => {
      try {
        const rows = await listStockLookupRows(sourcePathTrimmed);
        if (!cancelled) {
          setStockLookupRows(rows);
        }
      } catch {
        if (!cancelled) {
          setStockLookupRows([]);
        }
      }
    };

    void loadStockLookupRows();
    return () => {
      cancelled = true;
    };
  }, [sourcePathTrimmed]);

  useEffect(() => {
    if (!sourcePathTrimmed || tradeDateInput.trim() === "") {
      setTopLoading(false);
      setTopRows([]);
      setTopResolvedDate("");
      setTopError("");
      return;
    }

    const topLimit = toPositiveInt(topLimitInput);
    if (topLimit === null) {
      setTopLoading(false);
      setTopRows([]);
      setTopResolvedDate("");
      setTopError("前列数量必须是正整数");
      return;
    }

    let cancelled = false;
    const loadTopRows = async () => {
      setTopLoading(true);
      setTopError("");
      try {
        const rows = await rankOverview({
          sourcePath: sourcePathTrimmed,
          tradeDate: tradeDateInput.trim() || undefined,
          limit: topLimit,
        });
        if (cancelled) {
          return;
        }

        setTopRows(rows);
        setTopResolvedDate(
          rows.find(
            (row) =>
              typeof row.trade_date === "string" &&
              row.trade_date.trim() !== "",
          )?.trade_date ?? "",
        );
      } catch (error) {
        if (cancelled) {
          return;
        }
        setTopRows([]);
        setTopResolvedDate("");
        setTopError(`读取排名前列失败: ${String(error)}`);
      } finally {
        if (!cancelled) {
          setTopLoading(false);
        }
      }
    };

    void loadTopRows();
    return () => {
      cancelled = true;
    };
  }, [sourcePathTrimmed, tradeDateInput, topLimitInput]);

  useEffect(() => {
    if (
      !autoFillTopRef.current ||
      lookupInput.trim() !== "" ||
      topRows.length === 0 ||
      sourcePathTrimmed === ""
    ) {
      return;
    }

    const firstRow = topRows[0];
    if (!firstRow) {
      return;
    }

    const nextCode = sanitizeCodeInput(splitTsCode(firstRow.ts_code));
    const nextTradeDate =
      typeof firstRow.trade_date === "string" &&
      firstRow.trade_date.trim() !== ""
        ? firstRow.trade_date.trim()
        : tradeDateInput.trim();

    if (nextCode === "") {
      return;
    }

    autoFillTopRef.current = false;
    setLookupInput(firstRow.name?.trim() || nextCode);
    setDetailError("");
    setActiveIntervalContext(null);
    setPendingIntervalRestore(null);
    detailChartRef.current?.resetInterval(false);
    setStrategyCompareSnapshot(null);
    void readDetail(sourcePathTrimmed, nextTradeDate, stdTsCode(nextCode));
  }, [lookupInput, readDetail, sourcePathTrimmed, topRows, tradeDateInput]);

  function onReadDetail() {
    if (readTargetCode === "") {
      setDetailError(
        lookupInput.trim() !== ""
          ? "请从候选中选择股票名称，或输入 6 位代码"
          : "当前仅支持 6 位纯数字代码",
      );
      return;
    }

    autoFillTopRef.current = false;
    setInlineNavigationItems(null);
    setActiveIntervalContext(null);
    setPendingIntervalRestore(null);
    detailChartRef.current?.resetInterval(false);
    if (normalizedCode === "" && exactStockLookupMatch) {
      setLookupInput(exactStockLookupMatch.name);
    }
    setDetailError("");
    setStrategyCompareSnapshot(null);
    void readDetail(sourcePathTrimmed, tradeDateInput, readTargetCode);
  }

  function onAutoReadDetail(
    nextTradeDate: string,
    nextNormalizedCode: string,
    nextLookupValue?: string,
    intervalRestore?: IntervalRestoreRequest | null,
  ) {
    if (sourcePathTrimmed === "" || nextNormalizedCode.trim() === "") {
      return;
    }

    autoFillTopRef.current = false;
    if (nextLookupValue !== undefined) {
      setLookupInput(nextLookupValue);
    }
    setActiveIntervalContext(intervalRestore ?? null);
    setPendingIntervalRestore(intervalRestore ?? null);
    detailChartRef.current?.resetInterval(Boolean(intervalRestore));
    setDetailError("");
    setStrategyCompareSnapshot(null);
    void readDetail(
      sourcePathTrimmed,
      nextTradeDate,
      nextNormalizedCode,
      intervalRestore ?? null,
    );
  }

  function onSelectStockCandidate(row: StockLookupRow) {
    const nextCode = getLookupDigits(row.ts_code);
    if (nextCode === "") {
      return;
    }

    setLookupFocused(false);
    setInlineNavigationItems(null);
    onAutoReadDetail(tradeDateInput, stdTsCode(nextCode), row.name || nextCode);
  }

  function onSelectTopRow(value: string) {
    const matchedRow = topRows.find((row) => row.ts_code === value) ?? null;
    const nextCode = sanitizeCodeInput(
      splitTsCode(matchedRow?.ts_code ?? value),
    );
    if (nextCode === "") {
      return;
    }

    const nextTradeDate =
      typeof matchedRow?.trade_date === "string" &&
      matchedRow.trade_date.trim() !== ""
        ? matchedRow.trade_date.trim()
        : tradeDateInput;

    setInlineNavigationItems(null);
    onAutoReadDetail(
      nextTradeDate,
      stdTsCode(nextCode),
      matchedRow?.name?.trim() || nextCode,
    );
  }

  function onSelectPrevRankTradeDate(nextTradeDate: string) {
    const tradeDate = nextTradeDate.trim();
    if (!tradeDate || resolvedTsCode === "--") {
      return;
    }

    const lookupValue =
      detailData?.overview?.name?.trim() || getLookupDigits(resolvedTsCode);
    setInlineNavigationItems(null);
    onAutoReadDetail(tradeDate, resolvedTsCode, lookupValue);
  }

  function onLookupInputChange(rawValue: string) {
    autoFillTopRef.current = false;
    setLookupFocused(true);
    setLookupInput(rawValue);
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

  const resolvedTradeDate =
    detailData?.resolved_trade_date ??
    (tradeDateInput.trim() || topResolvedDate || "--");
  const resolvedTsCode =
    detailData?.resolved_ts_code ?? (readTargetCode || "--");
  const currentWatchObserveItem =
    resolvedTsCode !== "--"
      ? findWatchObserveRow(watchObserveItems, resolvedTsCode)
      : null;
  const isCurrentWatched = currentWatchObserveItem !== null;
  const overviewRows = buildOverviewRows(
    detailData?.overview,
    resolvedTsCode,
    resolvedTradeDate,
  );
  const conceptItems = filterConceptItems(
    buildConceptItems(detailData?.overview?.concept),
    excludedConcepts,
  );
  const conceptText = conceptItems.length > 0 ? conceptItems.join("、") : "--";
  const watermarkConcept = buildConceptPreview(conceptItems);
  const prevRanks = detailData?.prev_ranks ?? EMPTY_PREV_RANK_ROWS;
  const stockSimilarity = detailData?.stock_similarity ?? null;
  const similarityTradeDate =
    stockSimilarity?.resolvedTradeDate?.trim() ||
    detailData?.resolved_trade_date?.trim() ||
    tradeDateInput.trim() ||
    null;
  const similarityIntervalRestore = activeIntervalContext;
  const similarityNavigationItems = useMemo(
    () =>
      stockSimilarity?.items.map((item) => ({
        tsCode: item.tsCode,
        tradeDate: similarityTradeDate,
        intervalStartTradeDate:
          similarityIntervalRestore?.startTradeDate ?? null,
        intervalEndTradeDate: similarityIntervalRestore?.endTradeDate ?? null,
        sourcePath: sourcePathTrimmed || null,
        name: item.name?.trim() || splitTsCode(item.tsCode),
      })) ?? [],
    [
      similarityIntervalRestore?.endTradeDate,
      similarityIntervalRestore?.startTradeDate,
      similarityTradeDate,
      sourcePathTrimmed,
      stockSimilarity,
    ],
  );

  useEffect(() => {
    const nextTsCode = detailData?.resolved_ts_code?.trim() ?? "";
    const nextTradeDate = detailData?.resolved_trade_date?.trim() ?? "";
    if (
      sourcePathTrimmed === "" ||
      nextTsCode === "" ||
      nextTradeDate === "" ||
      detailData?.stock_similarity
    ) {
      stockSimilarityRequestKeyRef.current = "";
      setStockSimilarityLoading(false);
      return;
    }

    const requestKey = [sourcePathTrimmed, nextTsCode, nextTradeDate].join("|");
    if (stockSimilarityRequestKeyRef.current === requestKey) {
      return;
    }

    stockSimilarityRequestKeyRef.current = requestKey;
    let cancelled = false;
    setStockSimilarityLoading(true);
    setStockSimilarityError("");

    const loadStockSimilarity = async () => {
      try {
        const data = await getStockSimilarityPage({
          sourcePath: sourcePathTrimmed,
          tradeDate: nextTradeDate,
          tsCode: nextTsCode,
          limit: 12,
        });
        if (cancelled || stockSimilarityRequestKeyRef.current !== requestKey) {
          return;
        }

        setDetailData((current) => {
          if (
            current?.resolved_ts_code?.trim() !== nextTsCode ||
            current?.resolved_trade_date?.trim() !== nextTradeDate
          ) {
            return current;
          }
          return {
            ...current,
            stock_similarity: data,
            stock_similarity_error: null,
          };
        });
      } catch (error) {
        if (!cancelled && stockSimilarityRequestKeyRef.current === requestKey) {
          setStockSimilarityError(`读取相似股票失败: ${String(error)}`);
        }
      } finally {
        if (stockSimilarityRequestKeyRef.current === requestKey) {
          stockSimilarityRequestKeyRef.current = "";
          setStockSimilarityLoading(false);
        }
      }
    };

    void loadStockSimilarity();
    return () => {
      cancelled = true;
    };
  }, [
    detailData?.resolved_trade_date,
    detailData?.resolved_ts_code,
    detailData?.stock_similarity,
    sourcePathTrimmed,
  ]);

  useEffect(() => {
    const nextTsCode = detailData?.resolved_ts_code?.trim() ?? "";
    const nextTradeDate = detailData?.resolved_trade_date?.trim() ?? "";
    if (
      sourcePathTrimmed === "" ||
      nextTsCode === "" ||
      nextTradeDate === "" ||
      (detailData?.strategy_triggers && detailData?.strategy_scenes)
    ) {
      detailStrategyRequestKeyRef.current = "";
      setDetailStrategyLoading(false);
      return;
    }

    const requestKey = [sourcePathTrimmed, nextTsCode, nextTradeDate].join("|");
    if (detailStrategyRequestKeyRef.current === requestKey) {
      return;
    }

    detailStrategyRequestKeyRef.current = requestKey;
    let cancelled = false;
    setDetailStrategyLoading(true);
    setDetailStrategyError("");

    const loadDetailStrategySnapshot = async () => {
      try {
        const data = await getStockDetailStrategySnapshot({
          sourcePath: sourcePathTrimmed,
          tradeDate: nextTradeDate,
          tsCode: nextTsCode,
        });
        if (cancelled || detailStrategyRequestKeyRef.current !== requestKey) {
          return;
        }

        setDetailData((current) => {
          if (
            current?.resolved_ts_code?.trim() !== nextTsCode ||
            current?.resolved_trade_date?.trim() !== nextTradeDate
          ) {
            return current;
          }
          return {
            ...current,
            strategy_triggers: data.strategy_triggers ?? null,
            strategy_scenes: data.strategy_scenes ?? null,
          };
        });
      } catch (error) {
        if (!cancelled && detailStrategyRequestKeyRef.current === requestKey) {
          setDetailStrategyError(`读取策略状态失败: ${String(error)}`);
        }
      } finally {
        if (detailStrategyRequestKeyRef.current === requestKey) {
          detailStrategyRequestKeyRef.current = "";
          setDetailStrategyLoading(false);
        }
      }
    };

    void loadDetailStrategySnapshot();
    return () => {
      cancelled = true;
    };
  }, [
    detailData?.resolved_trade_date,
    detailData?.resolved_ts_code,
    detailData?.strategy_scenes,
    detailData?.strategy_triggers,
    sourcePathTrimmed,
  ]);

  useEffect(() => {
    const nextTsCode = detailData?.resolved_ts_code?.trim() ?? "";
    const nextTradeDate = detailData?.resolved_trade_date?.trim() ?? "";
    if (
      sourcePathTrimmed === "" ||
      nextTsCode === "" ||
      nextTradeDate === "" ||
      detailData?.prev_ranks
    ) {
      prevRanksRequestKeyRef.current = "";
      setPrevRanksLoading(false);
      return;
    }

    const requestKey = [sourcePathTrimmed, nextTsCode, nextTradeDate].join("|");
    if (prevRanksRequestKeyRef.current === requestKey) {
      return;
    }

    prevRanksRequestKeyRef.current = requestKey;
    let cancelled = false;
    setPrevRanksLoading(true);
    setPrevRanksError("");

    const loadPrevRanks = async () => {
      try {
        const data = await getStockDetailPrevRanks({
          sourcePath: sourcePathTrimmed,
          tradeDate: nextTradeDate,
          tsCode: nextTsCode,
        });
        if (cancelled || prevRanksRequestKeyRef.current !== requestKey) {
          return;
        }

        setDetailData((current) => {
          if (
            current?.resolved_ts_code?.trim() !== nextTsCode ||
            current?.resolved_trade_date?.trim() !== nextTradeDate
          ) {
            return current;
          }
          return {
            ...current,
            prev_ranks: data.prev_ranks ?? [],
          };
        });
      } catch (error) {
        if (!cancelled && prevRanksRequestKeyRef.current === requestKey) {
          setPrevRanksError(`读取历史排名失败: ${String(error)}`);
        }
      } finally {
        if (prevRanksRequestKeyRef.current === requestKey) {
          prevRanksRequestKeyRef.current = "";
          setPrevRanksLoading(false);
        }
      }
    };

    void loadPrevRanks();
    return () => {
      cancelled = true;
    };
  }, [
    detailData?.resolved_trade_date,
    detailData?.resolved_ts_code,
    detailData?.prev_ranks,
    sourcePathTrimmed,
  ]);

  const overviewGridStyle = useMemo(() => {
    if (overviewCardHeight === null) {
      return undefined;
    }
    return {
      ["--details-side-stack-height" as const]: `${overviewCardHeight}px`,
    } as CSSProperties;
  }, [overviewCardHeight]);
  const strategySnapshotTradeDate =
    strategyCompareSnapshot?.tsCode === resolvedTsCode
      ? strategyCompareSnapshot.relativeTradeDate
      : "";
  const strategyCompareRowMap = useMemo(() => {
    if (
      !strategyCompareSnapshot ||
      strategyCompareSnapshot.tsCode !== resolvedTsCode
    ) {
      return null;
    }
    return new Map(
      strategyCompareSnapshot.rows.map((row) => [row.rule_name, row]),
    );
  }, [resolvedTsCode, strategyCompareSnapshot]);
  const strategyReferenceDates = useMemo(() => {
    const seen = new Set<string>();
    const out: string[] = [];
    dateOptions.forEach((value) => {
      const tradeDate = value.trim();
      if (!tradeDate || seen.has(tradeDate)) {
        return;
      }
      seen.add(tradeDate);
      out.push(tradeDate);
    });
    return out;
  }, [dateOptions]);
  const strategyReferenceDateIndex = strategyReferenceDates.findIndex(
    (value) => value === resolvedTradeDate,
  );
  const previousStrategyTradeDate =
    strategyReferenceDateIndex >= 0 &&
    strategyReferenceDateIndex < strategyReferenceDates.length - 1
      ? strategyReferenceDates[strategyReferenceDateIndex + 1]
      : null;
  const nextStrategyTradeDate =
    strategyReferenceDateIndex > 0
      ? strategyReferenceDates[strategyReferenceDateIndex - 1]
      : null;
  const strategyTriggeredRows =
    detailData?.strategy_triggers?.triggered ?? undefined;
  const strategyUntriggeredRows =
    detailData?.strategy_triggers?.untriggered ?? EMPTY_STRATEGY_ROWS;
  const strategyOutRows = useMemo(
    () =>
      strategyUntriggeredRows.filter((row) =>
        isStrategyOutRow(
          row,
          strategyCompareRowMap,
          strategySnapshotTradeDate,
          previousStrategyTradeDate,
        ),
      ),
    [
      previousStrategyTradeDate,
      strategyCompareRowMap,
      strategySnapshotTradeDate,
      strategyUntriggeredRows,
    ],
  );
  const strategyActiveRows = useMemo(
    () => [
      ...strategyOutRows,
      ...(strategyTriggeredRows ?? EMPTY_STRATEGY_ROWS),
    ],
    [strategyOutRows, strategyTriggeredRows],
  );
  const strategyIdleRows = useMemo(
    () =>
      strategyUntriggeredRows.filter(
        (row) =>
          !isStrategyOutRow(
            row,
            strategyCompareRowMap,
            strategySnapshotTradeDate,
            previousStrategyTradeDate,
          ),
      ),
    [
      previousStrategyTradeDate,
      strategyCompareRowMap,
      strategySnapshotTradeDate,
      strategyUntriggeredRows,
    ],
  );
  const strategyDisplayRelativeTradeDate =
    strategySnapshotTradeDate || previousStrategyTradeDate || "";
  const sceneFilterToken =
    sceneDetailTarget?.scene_name?.trim().toLowerCase() ?? "";
  const modalStrategyActiveRows = useMemo(() => {
    if (sceneFilterToken === "") {
      return strategyActiveRows;
    }
    return strategyActiveRows.filter((row) => {
      const sceneName = row.scene_name?.trim().toLowerCase() ?? "";
      return sceneName === sceneFilterToken;
    });
  }, [sceneFilterToken, strategyActiveRows]);
  const modalStrategyIdleRows = useMemo(() => {
    if (sceneFilterToken === "") {
      return strategyIdleRows;
    }
    return strategyIdleRows.filter((row) => {
      const sceneName = row.scene_name?.trim().toLowerCase() ?? "";
      return sceneName === sceneFilterToken;
    });
  }, [sceneFilterToken, strategyIdleRows]);

  useEffect(() => {
    if (
      sourcePathTrimmed === "" ||
      !detailData?.resolved_ts_code ||
      resolvedTsCode === "--" ||
      resolvedTradeDate === "--" ||
      !previousStrategyTradeDate ||
      externalStrategyCompareSnapshot ||
      (strategyCompareSnapshot?.tsCode === resolvedTsCode &&
        strategyCompareSnapshot.relativeTradeDate.trim() !== "")
    ) {
      return;
    }

    let cancelled = false;
    const loadStrategyCompareSnapshot = async () => {
      try {
        const compareDetail = await getStockDetailStrategySnapshot({
          sourcePath: sourcePathTrimmed,
          tradeDate: previousStrategyTradeDate,
          tsCode: resolvedTsCode,
        });
        if (cancelled) return;

        setStrategyCompareSnapshot({
          tsCode: resolvedTsCode,
          relativeTradeDate:
            compareDetail.resolved_trade_date?.trim() ||
            previousStrategyTradeDate,
          rows: [
            ...(compareDetail.strategy_triggers?.triggered ?? []),
            ...(compareDetail.strategy_triggers?.untriggered ?? []),
          ],
        });
      } catch {
        if (!cancelled) setStrategyCompareSnapshot(null);
      }
    };

    void loadStrategyCompareSnapshot();
    return () => {
      cancelled = true;
    };
  }, [
    detailData?.resolved_ts_code,
    previousStrategyTradeDate,
    resolvedTradeDate,
    resolvedTsCode,
    sourcePathTrimmed,
    externalStrategyCompareSnapshot,
    strategyCompareSnapshot,
  ]);

  const sceneRows = useMemo(
    () => buildSceneStatusRows(detailData),
    [detailData],
  );
  const sceneStatusStats = useMemo(
    () => buildSceneStatusStats(sceneRows),
    [sceneRows],
  );
  const sceneTotalCount = sceneRows.length;
  const sceneRuleScoreBundle = useMemo(
    () => buildSceneRuleScoreMap(detailData),
    [detailData],
  );
  const compareSceneRuleScoreBundle = useMemo(() => {
    if (
      !strategyCompareSnapshot ||
      strategyCompareSnapshot.tsCode !== resolvedTsCode ||
      strategySnapshotTradeDate === ""
    ) {
      return null;
    }
    return buildSceneRuleScoreBundle(strategyCompareSnapshot.rows);
  }, [resolvedTsCode, strategyCompareSnapshot, strategySnapshotTradeDate]);
  const sceneOverviewItems = useMemo(
    () =>
      buildSceneOverviewItems(
        sceneRows,
        sceneRuleScoreBundle.byScene,
        sceneRuleScoreBundle.triggeredScenes,
        sceneRuleScoreBundle.assignedTotal,
      ),
    [sceneRows, sceneRuleScoreBundle],
  );
  const selectedSceneRowKey = sceneDetailTarget
    ? buildSceneRowKey(sceneDetailTarget)
    : null;

  const prevRankSortDefinitions = useMemo(
    () =>
      ({
        trade_date: { value: (row) => row.trade_date },
        rank: { value: (row) => row.rank },
      }) satisfies Partial<
        Record<PrevRankSortKey, SortDefinition<DetailPrevRankRow>>
      >,
    [],
  );
  const {
    sortKey: prevRankSortKey,
    sortDirection: prevRankSortDirection,
    sortedRows: sortedPrevRanks,
    toggleSort: togglePrevRankSort,
  } = useTableSort<DetailPrevRankRow, PrevRankSortKey>(
    prevRanks,
    prevRankSortDefinitions,
  );
  const matchedTopDate = topResolvedDate || "--";
  const defaultNavigationItems = useMemo(
    () =>
      topRows.map((row) =>
        buildNavigationItemFromOverviewRow(
          row,
          tradeDateInput,
          sourcePathTrimmed,
        ),
      ),
    [sourcePathTrimmed, topRows, tradeDateInput],
  );
  const hasEvidenceNavigation = normalizedEvidenceNavigationItems.length > 0;
  const currentEvidenceGroup =
    selectedEvidenceItem?.groupId ?? evidenceSelection?.groupId;
  const evidenceGroupItems = useMemo(
    () =>
      currentEvidenceGroup
        ? normalizedEvidenceNavigationItems.filter(
            (item) => item.groupId === currentEvidenceGroup,
          )
        : [],
    [currentEvidenceGroup, normalizedEvidenceNavigationItems],
  );
  const currentEvidenceRole =
    selectedEvidenceItem?.role ?? evidenceSelection?.role;
  const evidenceSelf = evidenceGroupItems.find((item) => item.role === "self");
  const activeNavigationItems = hasEvidenceNavigation
    ? evidenceSelfItems
    : linkedNavigationItems.length > 0
      ? linkedNavigationItems
      : inlineNavigationItems && inlineNavigationItems.length > 0
        ? inlineNavigationItems
        : defaultNavigationItems;
  const currentNavigationIndex = evidenceSelf
    ? activeNavigationItems.indexOf(evidenceSelf)
    : findNavigationIndex(
        activeNavigationItems,
        resolvedTsCode,
        resolvedTradeDate,
        activeIntervalContext?.startTradeDate ?? "",
        activeIntervalContext?.endTradeDate ?? "",
      );
  const prevNavigationItem =
    currentNavigationIndex > 0
      ? activeNavigationItems[currentNavigationIndex - 1]
      : null;
  const nextNavigationItem =
    currentNavigationIndex >= 0 &&
    currentNavigationIndex < activeNavigationItems.length - 1
      ? activeNavigationItems[currentNavigationIndex + 1]
      : null;
  const navigationRoleLabels: Record<DetailsNavigationRole, string> = {
    self: "本体",
    success: "成功历史",
    failure: "失败历史",
  };
  const isPrevAutoLocked = detailsNavAutoDirection === "prev";
  const isNextAutoLocked = detailsNavAutoDirection === "next";
  const strategyGridStyle = useMemo(
    () =>
      isStrategyStacked
        ? undefined
        : {
            gridTemplateColumns: `minmax(0, ${strategySplitRatio}fr) 14px minmax(0, ${1 - strategySplitRatio}fr)`,
          },
    [isStrategyStacked, strategySplitRatio],
  );
  useLayoutEffect(() => {
    const element = overviewCardRef.current;
    if (!element) {
      setOverviewCardHeight(null);
      return;
    }

    const syncHeight = () => {
      const nextHeight = Math.round(element.getBoundingClientRect().height);
      setOverviewCardHeight(nextHeight > 0 ? nextHeight : null);
    };

    syncHeight();
    if (typeof ResizeObserver === "undefined") {
      return;
    }

    const observer = new ResizeObserver(() => {
      syncHeight();
    });
    observer.observe(element);
    return () => {
      observer.disconnect();
    };
  }, [conceptText, conceptItems.length, overviewRows.length]);

  useEffect(() => {
    const syncNavInterval = () => {
      setDetailsNavLongPressIntervalSeconds(
        readStoredDetailsNavLongPressIntervalSeconds(),
      );
    };
    syncNavInterval();
    window.addEventListener("storage", syncNavInterval);
    return () => window.removeEventListener("storage", syncNavInterval);
  }, []);

  useEffect(() => {
    if (typeof window === "undefined") {
      return;
    }

    const updateStrategyLayoutMode = () => {
      const grid = strategyGridRef.current;
      const gridWidth =
        grid?.getBoundingClientRect().width ?? window.innerWidth;
      const isPortraitViewport = window.innerHeight > window.innerWidth;
      setIsStrategyStacked(
        gridWidth <= STRATEGY_STACK_BREAKPOINT ||
          (isPortraitViewport && gridWidth <= 1360),
      );
    };

    updateStrategyLayoutMode();
    window.addEventListener("resize", updateStrategyLayoutMode);

    const grid = strategyGridRef.current;
    const observer =
      typeof ResizeObserver === "undefined" || !grid
        ? null
        : new ResizeObserver(() => {
            updateStrategyLayoutMode();
          });
    if (observer && grid) {
      observer.observe(grid);
    }

    return () => {
      window.removeEventListener("resize", updateStrategyLayoutMode);
      observer?.disconnect();
    };
  }, []);

  useEffect(() => {
    if (!isStrategyStacked || !strategySplitDragging) {
      return;
    }

    strategyResizePointerIdRef.current = null;
    setStrategySplitDragging(false);
  }, [isStrategyStacked, strategySplitDragging]);

  useEffect(() => {
    if (!strategySplitDragging) {
      return;
    }

    const onPointerMove = (event: PointerEvent) => {
      if (
        strategyResizePointerIdRef.current !== null &&
        event.pointerId !== strategyResizePointerIdRef.current
      ) {
        return;
      }

      const grid = strategyGridRef.current;
      if (!grid) {
        return;
      }

      const rect = grid.getBoundingClientRect();
      if (rect.width <= 0) {
        return;
      }

      const nextRatio = clampStrategySplitRatio(
        (event.clientX - rect.left) / rect.width,
      );
      setStrategySplitRatio(nextRatio);
    };

    const stopDragging = (event?: PointerEvent) => {
      if (
        event &&
        strategyResizePointerIdRef.current !== null &&
        event.pointerId !== strategyResizePointerIdRef.current
      ) {
        return;
      }

      strategyResizePointerIdRef.current = null;
      setStrategySplitDragging(false);
    };

    window.addEventListener("pointermove", onPointerMove);
    window.addEventListener("pointerup", stopDragging);
    window.addEventListener("pointercancel", stopDragging);

    return () => {
      window.removeEventListener("pointermove", onPointerMove);
      window.removeEventListener("pointerup", stopDragging);
      window.removeEventListener("pointercancel", stopDragging);
    };
  }, [strategySplitDragging]);

  useEffect(() => {
    setSceneDetailTarget((current) => {
      if (!current) {
        return current;
      }

      const currentSceneName = current.scene_name.trim().toLowerCase();
      if (currentSceneName === "") {
        return current;
      }

      const matchedRow =
        sceneRows.find(
          (row) => row.scene_name.trim().toLowerCase() === currentSceneName,
        ) ?? null;
      if (!matchedRow) {
        return current;
      }

      return matchedRow;
    });
  }, [sceneRows]);

  useEffect(() => {
    const row = currentRankRowRef.current;
    const container = rankTableWrapRef.current;
    if (!row || !container) {
      return;
    }

    const rowRect = row.getBoundingClientRect();
    const containerRect = container.getBoundingClientRect();
    const rowTop = rowRect.top - containerRect.top + container.scrollTop;
    const maxScrollTop = Math.max(
      container.scrollHeight - container.clientHeight,
      0,
    );
    const nextScrollTop = Math.min(
      Math.max(rowTop - container.clientHeight / 2 + rowRect.height / 2, 0),
      maxScrollTop,
    );
    container.scrollTo({ top: nextScrollTop });
  }, [resolvedTradeDate, sortedPrevRanks]);

  useEffect(() => {
    let cancelled = false;

    const syncWatchObserveItems = async () => {
      const mutationVersion = watchObserveMutationVersionRef.current;
      try {
        const nextItems = await listWatchObserveRows(sourcePathTrimmed);
        if (
          !cancelled &&
          watchObserveMutationVersionRef.current === mutationVersion
        ) {
          setWatchObserveItems(nextItems);
        }
      } catch {
        if (
          !cancelled &&
          watchObserveMutationVersionRef.current === mutationVersion
        ) {
          setWatchObserveItems([]);
        }
      }
    };

    void syncWatchObserveItems();
    const handleFocus = () => {
      void syncWatchObserveItems();
    };

    window.addEventListener("focus", handleFocus);
    return () => {
      cancelled = true;
      window.removeEventListener("focus", handleFocus);
    };
  }, [sourcePathTrimmed]);

  useEffect(() => {
    setWatchObserveNotice("");
  }, [resolvedTsCode, resolvedTradeDate]);

  useEffect(() => {
    detailRealtimeLoadingRef.current = detailRealtimeLoading;
  }, [detailRealtimeLoading]);

  useEffect(() => {
    if (routeAutoIntraday) return;
    setDetailRealtimeData(null);
    setDetailRealtimeLoading(false);
    setDetailRealtimeNotice("");
    detailRealtimeRequestKeyRef.current = "";
  }, [
    detailData?.resolved_trade_date,
    detailData?.resolved_ts_code,
    routeAutoIntraday,
  ]);

  useEffect(() => {
    setDetailIntradayVisible(routeAutoIntraday);
  }, [routeAutoIntraday]);

  useEffect(() => {
    const nextTsCode = detailData?.resolved_ts_code?.trim() ?? "";
    if (!detailIntradayVisible || nextTsCode === "") {
      return;
    }
    void loadDetailIntraday(nextTsCode);
  }, [detailData?.resolved_ts_code, detailIntradayVisible, loadDetailIntraday]);

  useEffect(() => {
    return () => {
      if (detailRealtimeLongPressTimerRef.current !== null) {
        window.clearTimeout(detailRealtimeLongPressTimerRef.current);
      }
      if (detailsNavLongPressTimerRef.current !== null) {
        window.clearTimeout(detailsNavLongPressTimerRef.current);
      }
    };
  }, []);

  useEffect(() => {
    if (routeTsCode === "") {
      return;
    }

    const nextSourcePath =
      routeSourcePath || sourcePathTrimmed || readStoredSourcePath().trim();
    if (nextSourcePath === "") {
      return;
    }

    setSelectedEvidenceItem(null);
    autoFillTopRef.current = false;
    setSourcePath(nextSourcePath);
    setTradeDateInput(routeEffectiveTradeDate);
    setActiveIntervalContext(routeIntervalRestore);
    setPendingIntervalRestore(routeIntervalRestore);
    detailChartRef.current?.resetInterval(Boolean(routeIntervalRestore));
    setLookupInput(routeTsCode);
    setTopError("");
    setDetailError("");
    setStrategyCompareSnapshot(null);
    void readDetail(
      nextSourcePath,
      routeEffectiveTradeDate,
      stdTsCode(routeTsCode),
      routeIntervalRestore,
    );
  }, [
    readDetail,
    evidenceSelection,
    routeEffectiveTradeDate,
    routeIntervalRestore,
    routeSourcePath,
    routeTradeDate,
    routeTsCode,
    sourcePathTrimmed,
  ]);

  async function onAddWatchObserve() {
    if (
      resolvedTsCode === "--" ||
      watchObserveSaving ||
      (currentWatchObserveItem === null && resolvedTradeDate === "--")
    ) {
      return;
    }

    const isRemoving = currentWatchObserveItem !== null;
    const previousItems = watchObserveItems;
    watchObserveMutationVersionRef.current += 1;
    try {
      setWatchObserveSavingAction(isRemoving ? "remove" : "add");
      setWatchObserveNotice(isRemoving ? "正在取消自选..." : "正在加入自选...");
      if (isRemoving) {
        setWatchObserveItems((current) =>
          current.filter((item) => item.tsCode !== resolvedTsCode),
        );
      } else {
        setWatchObserveItems((current) => [
          {
            tsCode: resolvedTsCode,
            name: detailData?.overview?.name ?? "",
            latestClose: null,
            latestChangePct: null,
            volumeRatio: null,
            return3dPct: null,
            watchDate: resolvedTradeDate === "--" ? "" : resolvedTradeDate,
            postWatchReturnPct: null,
            todayRank: null,
            sceneMarker: null,
            tag: "",
            concept: detailData?.overview?.concept ?? "",
            markedDate: resolvedTradeDate === "--" ? null : resolvedTradeDate,
          },
          ...current.filter((item) => item.tsCode !== resolvedTsCode),
        ]);
      }
      await waitForNextPaint();

      if (isRemoving) {
        const nextItems = await removeWatchObserveRows([resolvedTsCode]);
        setWatchObserveItems(nextItems);
        setWatchObserveNotice("");
        return;
      }

      const nextItems = await upsertWatchObserveRow(
        {
          tsCode: resolvedTsCode,
          markedDate: resolvedTradeDate,
          name: detailData?.overview?.name,
          concept: detailData?.overview?.concept ?? "",
        },
        sourcePathTrimmed,
      );

      setWatchObserveItems(nextItems);
      setWatchObserveNotice("");
    } catch {
      setWatchObserveItems(previousItems);
      setWatchObserveNotice(isRemoving ? "取消自选失败" : "加入自选失败");
    } finally {
      setWatchObserveSavingAction(null);
    }
  }

  const clearDetailRealtimeLongPressTimer = useCallback(() => {
    if (detailRealtimeLongPressTimerRef.current !== null) {
      window.clearTimeout(detailRealtimeLongPressTimerRef.current);
      detailRealtimeLongPressTimerRef.current = null;
    }
  }, []);

  const onRefreshRealtimeDetail = useCallback(async () => {
    if (resolvedTsCode === "--" || sourcePathTrimmed === "") {
      return;
    }

    if (detailIntradayVisible) {
      await loadDetailIntraday(resolvedTsCode, true, sourcePathTrimmed);
      return;
    }

    const requestKey = [sourcePathTrimmed, resolvedTsCode].join("|");
    detailRealtimeRequestKeyRef.current = requestKey;
    setDetailRealtimeLoading(true);
    setDetailRealtimeNotice("");
    try {
      const nextRealtimeData = await getStockDetailRealtime({
        sourcePath: sourcePathTrimmed,
        tsCode: resolvedTsCode,
        chartWindowDays: DETAIL_CHART_WINDOW_DAYS,
        realtimeProvider: readStoredRealtimeQuoteProvider(),
      });
      if (detailRealtimeRequestKeyRef.current !== requestKey) {
        return;
      }
      setDetailRealtimeData(nextRealtimeData);
    } catch (error) {
      if (detailRealtimeRequestKeyRef.current !== requestKey) {
        return;
      }
      setDetailRealtimeNotice(`刷新实时失败: ${String(error)}`);
    } finally {
      if (detailRealtimeRequestKeyRef.current === requestKey) {
        setDetailRealtimeLoading(false);
      }
    }
  }, [
    detailIntradayVisible,
    loadDetailIntraday,
    resolvedTsCode,
    sourcePathTrimmed,
  ]);

  const toggleDetailRealtimePinned = useCallback(() => {
    let nextPinned = false;
    setDetailRealtimePinned((current) => {
      nextPinned = !current;
      return nextPinned;
    });
    detailRealtimeLongPressHandledRef.current = true;
    if (nextPinned) {
      void onRefreshRealtimeDetail();
    }
  }, [onRefreshRealtimeDetail]);

  const handleDetailRealtimeRefreshPointerDown = useCallback(
    (event: ReactPointerEvent<HTMLButtonElement>) => {
      event.stopPropagation();
      if (resolvedTsCode === "--" || detailRealtimeLoading) {
        return;
      }

      detailRealtimeLongPressHandledRef.current = false;
      clearDetailRealtimeLongPressTimer();
      detailRealtimeLongPressTimerRef.current = window.setTimeout(() => {
        toggleDetailRealtimePinned();
      }, DETAIL_REALTIME_LONG_PRESS_MS);
    },
    [
      clearDetailRealtimeLongPressTimer,
      detailRealtimeLoading,
      resolvedTsCode,
      toggleDetailRealtimePinned,
    ],
  );

  const handleDetailRealtimeRefreshPointerRelease = useCallback(
    (event: ReactPointerEvent<HTMLButtonElement>) => {
      event.stopPropagation();
      clearDetailRealtimeLongPressTimer();
    },
    [clearDetailRealtimeLongPressTimer],
  );

  useEffect(() => {
    if (!detailRealtimePinned) {
      detailRealtimeAutoRefreshKeyRef.current = "";
      return;
    }

    const nextResolvedTsCode = detailData?.resolved_ts_code?.trim() ?? "";
    const nextResolvedTradeDate = detailData?.resolved_trade_date?.trim() ?? "";
    if (nextResolvedTsCode === "" || sourcePathTrimmed === "") {
      detailRealtimeAutoRefreshKeyRef.current = "";
      return;
    }

    const nextAutoRefreshKey = [
      sourcePathTrimmed,
      nextResolvedTsCode,
      nextResolvedTradeDate,
    ].join("|");
    if (detailRealtimeAutoRefreshKeyRef.current === nextAutoRefreshKey) {
      return;
    }

    detailRealtimeAutoRefreshKeyRef.current = nextAutoRefreshKey;
    void onRefreshRealtimeDetail();
  }, [
    detailRealtimePinned,
    detailData?.resolved_trade_date,
    detailData?.resolved_ts_code,
    onRefreshRealtimeDetail,
    sourcePathTrimmed,
  ]);

  useEffect(() => {
    if (!detailRealtimePinned) {
      return;
    }
    if (resolvedTsCode === "--" || sourcePathTrimmed === "") {
      setDetailRealtimePinned(false);
      return;
    }

    const intervalId = window.setInterval(() => {
      if (!detailRealtimeLoadingRef.current) {
        void onRefreshRealtimeDetail();
      }
    }, DETAIL_REALTIME_AUTO_REFRESH_INTERVAL_MS);

    return () => {
      window.clearInterval(intervalId);
    };
  }, [
    detailRealtimePinned,
    onRefreshRealtimeDetail,
    resolvedTsCode,
    sourcePathTrimmed,
  ]);

  function onJumpStrategyTradeDate(nextTradeDate: string | null) {
    if (
      !nextTradeDate ||
      sourcePathTrimmed === "" ||
      resolvedTsCode === "--" ||
      detailLoading
    ) {
      return;
    }

    pendingPageScrollRef.current = captureContentScroll(chartCardRef.current);
    const nextCompareSnapshot =
      detailData && resolvedTradeDate !== "--"
        ? {
            tsCode: resolvedTsCode,
            relativeTradeDate: resolvedTradeDate,
            rows: collectStrategyRows(detailData),
          }
        : null;
    autoFillTopRef.current = false;
    setTradeDateInput(nextTradeDate);
    setLookupInput(
      detailData?.overview?.name?.trim() || splitTsCode(resolvedTsCode),
    );
    setActiveIntervalContext(null);
    setPendingIntervalRestore(null);
    detailChartRef.current?.resetInterval(false);
    setDetailError("");
    void (async () => {
      const nextDetail = await readDetail(
        sourcePathTrimmed,
        nextTradeDate,
        resolvedTsCode,
      );
      if (nextDetail && nextCompareSnapshot) {
        setStrategyCompareSnapshot(nextCompareSnapshot);
      }
    })();
  }

  const onJumpNavigationTarget = useCallback(
    (target: DetailsNavigationItem | null) => {
      const nextSourcePath = target?.sourcePath?.trim() || sourcePathTrimmed;
      if (!target || nextSourcePath === "") {
        return;
      }

      const nextCode = sanitizeCodeInput(splitTsCode(target.tsCode));
      const explicitIntervalRestore = normalizeIntervalRestoreRequest(
        target.intervalStartTradeDate ?? "",
        target.intervalEndTradeDate ?? "",
      );
      const nextIntervalRestore =
        target.role === "self"
          ? null
          : (explicitIntervalRestore ?? activeIntervalContext);

      const nextTradeDate =
        (target.groupId ? explicitIntervalRestore?.endTradeDate : null) ||
        target.tradeDate?.trim() ||
        tradeDateInput.trim();

      if (nextCode === "") {
        return;
      }

      pendingPageScrollRef.current = captureContentScroll(chartCardRef.current);
      setSelectedEvidenceItem(target.groupId ? target : null);
      autoFillTopRef.current = false;
      setSourcePath(nextSourcePath);
      setLookupInput(target.name?.trim() || nextCode);
      setActiveIntervalContext(nextIntervalRestore);
      setPendingIntervalRestore(nextIntervalRestore);
      detailChartRef.current?.resetInterval(Boolean(nextIntervalRestore));
      if (nextTradeDate !== "") {
        setTradeDateInput(nextTradeDate);
      }
      setDetailError("");
      setStrategyCompareSnapshot(null);
      void readDetail(
        nextSourcePath,
        nextTradeDate,
        stdTsCode(nextCode),
        nextIntervalRestore,
      );
    },
    [activeIntervalContext, readDetail, sourcePathTrimmed, tradeDateInput],
  );

  const clearDetailsNavLongPressTimer = useCallback(() => {
    if (detailsNavLongPressTimerRef.current !== null) {
      window.clearTimeout(detailsNavLongPressTimerRef.current);
      detailsNavLongPressTimerRef.current = null;
    }
  }, []);

  const toggleDetailsNavAutoDirection = useCallback(
    (direction: DetailsAutoNavDirection) => {
      setDetailsNavAutoDirection((current) =>
        current === direction ? null : direction,
      );
      detailsNavLongPressHandledRef.current = true;
    },
    [],
  );

  const handleDetailsNavPointerDown = useCallback(
    (
      direction: DetailsAutoNavDirection,
      event: ReactPointerEvent<HTMLButtonElement>,
    ) => {
      event.stopPropagation();

      const targetItem =
        direction === "prev" ? prevNavigationItem : nextNavigationItem;
      if (!targetItem || detailLoading) {
        return;
      }

      detailsNavLongPressHandledRef.current = false;
      clearDetailsNavLongPressTimer();
      const longPressMs =
        event.pointerType === "touch"
          ? DETAIL_NAV_LONG_PRESS_TOUCH_MS
          : DETAIL_NAV_LONG_PRESS_MS;
      detailsNavLongPressTimerRef.current = window.setTimeout(() => {
        toggleDetailsNavAutoDirection(direction);
      }, longPressMs);
    },
    [
      clearDetailsNavLongPressTimer,
      detailLoading,
      nextNavigationItem,
      prevNavigationItem,
      toggleDetailsNavAutoDirection,
    ],
  );

  const handleDetailsNavPointerRelease = useCallback(
    (event: ReactPointerEvent<HTMLButtonElement>) => {
      event.stopPropagation();
      clearDetailsNavLongPressTimer();
    },
    [clearDetailsNavLongPressTimer],
  );

  const handleDetailsNavContextMenu = useCallback(
    (event: ReactPointerEvent<HTMLButtonElement>) => {
      event.preventDefault();
      event.stopPropagation();
    },
    [],
  );

  const handleDetailsNavClick = useCallback(
    (
      direction: DetailsAutoNavDirection,
      event: ReactMouseEvent<HTMLButtonElement>,
    ) => {
      if (detailsNavLongPressHandledRef.current) {
        event.preventDefault();
        detailsNavLongPressHandledRef.current = false;
        return;
      }

      detailsNavLongPressHandledRef.current = false;
      if (direction === "prev") {
        onJumpNavigationTarget(prevNavigationItem);
        return;
      }
      onJumpNavigationTarget(nextNavigationItem);
    },
    [nextNavigationItem, onJumpNavigationTarget, prevNavigationItem],
  );

  useEffect(() => {
    if (!detailsNavAutoDirection) {
      return;
    }

    const intervalMs = Math.max(
      200,
      Math.round(detailsNavLongPressIntervalSeconds * 1000),
    );
    const intervalId = window.setInterval(() => {
      if (detailLoading) {
        return;
      }

      if (detailsNavAutoDirection === "prev") {
        if (!prevNavigationItem) {
          setDetailsNavAutoDirection(null);
          return;
        }
        onJumpNavigationTarget(prevNavigationItem);
        return;
      }

      if (!nextNavigationItem) {
        setDetailsNavAutoDirection(null);
        return;
      }
      onJumpNavigationTarget(nextNavigationItem);
    }, intervalMs);

    return () => {
      window.clearInterval(intervalId);
    };
  }, [
    detailLoading,
    detailsNavAutoDirection,
    detailsNavLongPressIntervalSeconds,
    nextNavigationItem,
    onJumpNavigationTarget,
    prevNavigationItem,
  ]);

  function onStrategyResizePointerDown(
    event: ReactPointerEvent<HTMLDivElement>,
  ) {
    if (event.pointerType === "mouse" && event.button !== 0) {
      return;
    }

    event.preventDefault();
    strategyResizePointerIdRef.current = event.pointerId;
    setStrategySplitDragging(true);
  }

  return (
    <div
      className={
        isLinkedOverlay
          ? "details-page details-page-linked-overlay"
          : "details-page"
      }
    >
      {isLinkedOverlay ? null : (
        <section className="details-card details-query-card">
          <h2 className="details-title">个股详情</h2>

          <div className="details-form-grid">
            <label className="details-field">
              <span>参考日</span>
              <select
                value={tradeDateInput}
                onChange={(event) => {
                  const nextTradeDate = event.target.value;
                  setTradeDateInput(nextTradeDate);

                  const nextTargetCode =
                    readTargetCode ||
                    (resolvedTsCode !== "--" ? resolvedTsCode : "");
                  if (nextTargetCode !== "") {
                    onAutoReadDetail(
                      nextTradeDate,
                      nextTargetCode,
                      lookupInput,
                    );
                  }
                }}
                disabled={dateOptionsLoading || dateOptions.length === 0}
              >
                {dateOptions.length === 0 ? (
                  <option value="">
                    {dateOptionsLoading ? "读取日期中..." : "暂无可选日期"}
                  </option>
                ) : null}
                {dateOptions.map((option) => (
                  <option key={option} value={option}>
                    {option}
                  </option>
                ))}
              </select>
            </label>

            <label className="details-field">
              <span>前列数量</span>
              <input
                type="number"
                min={1}
                step={1}
                value={topLimitInput}
                onChange={(event) => setTopLimitInput(event.target.value)}
                placeholder={DEFAULT_TOP_LIMIT}
              />
            </label>

            <label className="details-field details-field-span-2">
              <span>代码/名称输入，预览代码：{readTargetCode || "--"}</span>
              <div className="details-autocomplete">
                <input
                  type="text"
                  value={lookupInput}
                  onChange={(event) => onLookupInputChange(event.target.value)}
                  onFocus={() => setLookupFocused(true)}
                  onBlur={() => setLookupFocused(false)}
                  onKeyDown={(event) => {
                    if (
                      event.key === "Enter" &&
                      stockNameCandidates.length > 0
                    ) {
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

            <label className="details-field details-field-span-2">
              <span>从排名前列选择</span>
              <div className="details-inline-row">
                <select
                  value={selectedTopValue}
                  onChange={(event) => onSelectTopRow(event.target.value)}
                >
                  <option value="">请选择</option>
                  {topRows.map((row) => (
                    <option key={row.ts_code} value={row.ts_code}>
                      {buildTopOptionLabel(row)}
                    </option>
                  ))}
                </select>
                <button
                  className="details-primary-btn details-primary-btn-alt"
                  type="button"
                  disabled={
                    detailLoading ||
                    sourcePathTrimmed === "" ||
                    readTargetCode === ""
                  }
                  onClick={onReadDetail}
                >
                  {detailLoading ? "读取详情中..." : "读取详情"}
                </button>
              </div>
              <small>
                候选来源日期: {matchedTopDate}
                {topLoading ? "（更新中...）" : ""}
              </small>
            </label>
          </div>
          {topError ? <div className="details-error">{topError}</div> : null}
          {detailError ? (
            <div className="details-error">{detailError}</div>
          ) : null}
        </section>
      )}

      {isLinkedOverlay && topError ? (
        <div className="details-error">{topError}</div>
      ) : null}
      {isLinkedOverlay && detailError ? (
        <div className="details-error">{detailError}</div>
      ) : null}

      <IntradayChart
        data={detailIntradayData}
        loading={detailIntradayLoading}
        error={detailIntradayError}
        canRefresh={resolvedTsCode !== "--"}
        expanded={detailIntradayVisible}
        onToggle={() => {
          const nextVisible = !detailIntradayVisible;
          if (!nextVisible) {
            setDetailIntradayVisible(false);
            return;
          }
          setDetailIntradayVisible(true);
          void loadDetailIntraday(resolvedTsCode, true, sourcePathTrimmed);
        }}
        onRefresh={() => {
          void loadDetailIntraday(resolvedTsCode, true);
        }}
      />

      <DetailChart
        ref={detailChartRef}
        kline={detailRealtimeData?.kline ?? detailData?.kline}
        sourcePathTrimmed={sourcePathTrimmed}
        resolvedTsCode={resolvedTsCode}
        resolvedTradeDate={resolvedTradeDate}
        quoteTradeDate={detailRealtimeData?.quoteTradeDate}
        overviewName={detailData?.overview?.name}
        watermarkConcept={watermarkConcept}
        detailLoading={detailLoading}
        detailIndicatorsLoading={detailIndicatorsLoading}
        detailIndicatorsNotice={detailIndicatorsNotice}
        pendingIntervalRestore={pendingIntervalRestore}
        setPendingIntervalRestore={setPendingIntervalRestore}
        setActiveIntervalContext={setActiveIntervalContext}
        chartCardRef={chartCardRef}
        pendingPageScrollRef={pendingPageScrollRef}
        watchActions={
          <>
            <span className="details-chart-watch-time">
              {detailRealtimeData?.refreshedAt ?? "未刷新"}
            </span>
            <button
              className={[
                "details-chart-watch-btn",
                "details-chart-watch-btn-refresh",
                detailRealtimePinned ? "is-fixed" : "",
              ]
                .filter(Boolean)
                .join(" ")}
              type="button"
              disabled={resolvedTsCode === "--" || detailRealtimeLoading}
              title={
                detailRealtimePinned
                  ? `固定自动刷新中（${formatAutoRefreshSeconds(DETAIL_REALTIME_AUTO_REFRESH_INTERVAL_MS)} / 次），长按取消`
                  : `点击立即刷新，长按固定自动刷新（${formatAutoRefreshSeconds(DETAIL_REALTIME_AUTO_REFRESH_INTERVAL_MS)} / 次）`
              }
              onPointerDown={handleDetailRealtimeRefreshPointerDown}
              onPointerUp={handleDetailRealtimeRefreshPointerRelease}
              onPointerLeave={handleDetailRealtimeRefreshPointerRelease}
              onPointerCancel={handleDetailRealtimeRefreshPointerRelease}
              onMouseDown={(event) => {
                event.stopPropagation();
              }}
              onClick={(event) => {
                event.stopPropagation();
                if (detailRealtimeLongPressHandledRef.current) {
                  detailRealtimeLongPressHandledRef.current = false;
                  return;
                }
                void onRefreshRealtimeDetail();
              }}
            >
              {detailRealtimeLoading
                ? "刷新中..."
                : detailRealtimePinned
                  ? "固定刷新中"
                  : "刷新实时"}
            </button>
            <button
              className={[
                "details-chart-watch-btn",
                watchObserveSaving ? "is-pending" : "",
                isCurrentWatched ? "is-added" : "",
              ]
                .filter(Boolean)
                .join(" ")}
              type="button"
              disabled={
                watchObserveSaving ||
                resolvedTsCode === "--" ||
                (!isCurrentWatched && resolvedTradeDate === "--")
              }
              title={
                isCurrentWatched
                  ? `自选日期 ${currentWatchObserveItem?.watchDate ?? "--"}，标记日期 ${currentWatchObserveItem?.markedDate ?? "--"}`
                  : `加入自选`
              }
              onPointerDown={(event) => {
                event.stopPropagation();
              }}
              onPointerUp={(event) => {
                event.stopPropagation();
              }}
              onMouseDown={(event) => {
                event.stopPropagation();
              }}
              onClick={(event) => {
                event.stopPropagation();
                void onAddWatchObserve();
              }}
            >
              {watchObserveSavingAction
                ? watchObserveSavingAction === "remove"
                  ? "取消中..."
                  : "加入中..."
                : isCurrentWatched
                  ? "取消自选"
                  : "加自选"}
            </button>
          </>
        }
        watchNotes={
          <>
            {detailRealtimeNotice ? (
              <span className="details-chart-watch-note">
                {detailRealtimeNotice}
              </span>
            ) : null}
            {detailRealtimePinned ? (
              <span className="details-chart-watch-note">
                固定自动刷新中{" "}
                {formatAutoRefreshSeconds(
                  DETAIL_REALTIME_AUTO_REFRESH_INTERVAL_MS,
                )}{" "}
                / 次，长按按钮取消
              </span>
            ) : null}
            {watchObserveNotice ? (
              <span className="details-chart-watch-note">
                {watchObserveNotice}
              </span>
            ) : null}
          </>
        }
      />

      <div className="details-overview-grid" style={overviewGridStyle}>
        <OverviewSummarySection
          rows={overviewRows}
          conceptText={conceptText}
          conceptCount={conceptItems.length}
          overviewCardRef={overviewCardRef}
        />

        <div className="details-side-stack">
          <section className="details-card details-rank-card details-prev-rank-card">
            <div className="details-section-head details-section-head-strategy details-prev-rank-head">
              <div>
                <h3 className="details-subtitle">前日排名</h3>
              </div>
            </div>
            <div className="details-rank-card-body details-prev-rank-card-body">
              {prevRanksLoading ? (
                <div className="details-empty details-empty-soft">
                  前日排名加载中...
                </div>
              ) : prevRanksError ? (
                <div className="details-empty details-empty-soft">
                  {prevRanksError}
                </div>
              ) : prevRanks.length === 0 ? (
                <div className="details-empty details-empty-soft">
                  暂无前日排名
                </div>
              ) : (
                <div
                  className="details-table-wrap details-prev-rank-table-wrap"
                  ref={rankTableWrapRef}
                >
                  <table className="details-table details-prev-rank-table">
                    <thead>
                      <tr>
                        <th
                          aria-sort={getAriaSort(
                            prevRankSortKey === "trade_date",
                            prevRankSortDirection,
                          )}
                        >
                          <TableSortButton
                            label="日期"
                            isActive={prevRankSortKey === "trade_date"}
                            direction={prevRankSortDirection}
                            onClick={() => togglePrevRankSort("trade_date")}
                            title="按日期排序"
                          />
                        </th>
                        <th
                          aria-sort={getAriaSort(
                            prevRankSortKey === "rank",
                            prevRankSortDirection,
                          )}
                        >
                          <TableSortButton
                            label="排名"
                            isActive={prevRankSortKey === "rank"}
                            direction={prevRankSortDirection}
                            onClick={() => togglePrevRankSort("rank")}
                            title="按排名排序"
                          />
                        </th>
                      </tr>
                    </thead>
                    <tbody>
                      {sortedPrevRanks.map((row) => {
                        const isReferenceDate =
                          row.trade_date === resolvedTradeDate;
                        return (
                          <tr
                            className={[
                              isReferenceDate
                                ? "details-table-current-row"
                                : "",
                              "details-prev-rank-row",
                            ]
                              .filter(Boolean)
                              .join(" ")}
                            key={row.trade_date}
                            ref={isReferenceDate ? currentRankRowRef : null}
                            role="button"
                            tabIndex={0}
                            onClick={() =>
                              onSelectPrevRankTradeDate(row.trade_date)
                            }
                            onKeyDown={(event) => {
                              if (event.key === "Enter" || event.key === " ") {
                                event.preventDefault();
                                onSelectPrevRankTradeDate(row.trade_date);
                              }
                            }}
                          >
                            <td>
                              {row.trade_date}
                              {isReferenceDate ? (
                                <span className="details-current-date-chip">
                                  参考日
                                </span>
                              ) : null}
                            </td>
                            <td>{buildRankValue(row.rank, row.total)}</td>
                          </tr>
                        );
                      })}
                    </tbody>
                  </table>
                </div>
              )}
            </div>
          </section>

          <SimilaritySection
            data={stockSimilarity}
            loading={stockSimilarityLoading}
            error={
              stockSimilarityError || detailData?.stock_similarity_error || ""
            }
            tradeDate={similarityTradeDate}
            sourcePath={sourcePathTrimmed || null}
            intervalRestore={similarityIntervalRestore}
            navigationItems={similarityNavigationItems}
          />
        </div>

        <section className="details-card details-rank-card details-scene-overview-card">
          <div className="details-section-head details-section-head-strategy details-scene-overview-head">
            <div>
              <h3 className="details-subtitle">Scene 状态总览</h3>
            </div>
            <div className="details-strategy-nav">
              <button
                className="details-primary-btn details-primary-btn-alt details-strategy-nav-btn"
                type="button"
                disabled={
                  !previousStrategyTradeDate ||
                  detailLoading ||
                  detailStrategyLoading
                }
                onClick={() =>
                  onJumpStrategyTradeDate(previousStrategyTradeDate)
                }
                title={
                  previousStrategyTradeDate
                    ? `切换到 ${previousStrategyTradeDate}`
                    : "没有更早的参考日"
                }
              >
                上一天
              </button>
              <button
                className="details-primary-btn details-primary-btn-alt details-strategy-nav-btn"
                type="button"
                disabled={
                  !nextStrategyTradeDate ||
                  detailLoading ||
                  detailStrategyLoading
                }
                onClick={() => onJumpStrategyTradeDate(nextStrategyTradeDate)}
                title={
                  nextStrategyTradeDate
                    ? `切换到 ${nextStrategyTradeDate}`
                    : "没有更新的参考日"
                }
              >
                下一天
              </button>
            </div>
          </div>
          <div className="details-rank-card-body details-scene-overview-card-body">
            {detailStrategyLoading ? (
              <div className="details-empty details-empty-soft">
                策略状态加载中...
              </div>
            ) : detailStrategyError ? (
              <div className="details-empty details-empty-soft">
                {detailStrategyError}
              </div>
            ) : sceneTotalCount === 0 ? (
              <div className="details-empty details-empty-soft">
                暂无 scene 状态数据
              </div>
            ) : (
              <>
                <div className="details-scene-charts-row">
                  <div className="details-scene-status-panel">
                    <h4 className="details-scene-panel-title">状态总览</h4>
                    <div className="details-scene-donut-wrap">
                      <svg
                        className="details-scene-donut"
                        viewBox="0 0 120 120"
                        role="img"
                        aria-label="scene 状态占比"
                      >
                        <circle
                          cx="60"
                          cy="60"
                          r="44"
                          fill="none"
                          stroke="#e7edf4"
                          strokeWidth="16"
                        />
                        {(() => {
                          const radius = 44;
                          const strokeWidth = 16;
                          const center = 60;
                          const circumference = 2 * Math.PI * radius;
                          let offset = 0;

                          return sceneStatusStats
                            .filter((item) => item.count > 0)
                            .map((item) => {
                              const dash = (item.ratio / 100) * circumference;
                              const node = (
                                <circle
                                  key={item.key}
                                  cx={center}
                                  cy={center}
                                  r={radius}
                                  fill="none"
                                  stroke={item.color}
                                  strokeWidth={strokeWidth}
                                  strokeDasharray={`${dash} ${Math.max(circumference - dash, 0)}`}
                                  strokeDashoffset={-offset}
                                  strokeLinecap="butt"
                                  transform="rotate(-90 60 60)"
                                />
                              );
                              offset += dash;
                              return node;
                            });
                        })()}
                        <circle cx="60" cy="60" r="34" fill="#ffffff" />
                        <text
                          x="60"
                          y="56"
                          textAnchor="middle"
                          className="details-scene-donut-total-label"
                        >
                          总场景
                        </text>
                        <text
                          x="60"
                          y="73"
                          textAnchor="middle"
                          className="details-scene-donut-total-value"
                        >
                          {sceneTotalCount}
                        </text>
                      </svg>

                      <div className="details-scene-donut-legend">
                        {sceneStatusStats.map((item) => (
                          <div
                            className="details-scene-donut-legend-item"
                            key={item.key}
                          >
                            <span
                              className="details-scene-donut-legend-dot"
                              style={{ backgroundColor: item.color }}
                            />
                            <strong>{item.label}</strong>
                            <span>{item.count}</span>
                            <span>{item.ratio.toFixed(1)}%</span>
                          </div>
                        ))}
                      </div>
                    </div>
                  </div>

                  <div className="details-scene-contrib-panel">
                    <h4 className="details-scene-panel-title">Scene贡献占比</h4>
                    <div className="details-scene-donut-wrap">
                      <svg
                        className="details-scene-donut"
                        viewBox="0 0 120 120"
                        role="img"
                        aria-label="Scene贡献占比环图"
                      >
                        <circle
                          cx="60"
                          cy="60"
                          r="44"
                          fill="none"
                          stroke="#e7edf4"
                          strokeWidth="16"
                        />
                        {(() => {
                          const radius = 44;
                          const strokeWidth = 16;
                          const center = 60;
                          const circumference = 2 * Math.PI * radius;
                          let offset = 0;

                          return sceneOverviewItems
                            .filter(
                              (item) => (item.contributionPctDisplay ?? 0) > 0,
                            )
                            .map((item) => {
                              const dash =
                                ((item.contributionPctDisplay ?? 0) / 100) *
                                circumference;
                              const node = (
                                <circle
                                  key={`${item.sceneName}-contrib-ring`}
                                  cx={center}
                                  cy={center}
                                  r={radius}
                                  fill="none"
                                  stroke={item.color}
                                  strokeWidth={strokeWidth}
                                  strokeDasharray={`${dash} ${Math.max(circumference - dash, 0)}`}
                                  strokeDashoffset={-offset}
                                  strokeLinecap="butt"
                                  transform="rotate(-90 60 60)"
                                />
                              );
                              offset += dash;
                              return node;
                            });
                        })()}
                        <circle cx="60" cy="60" r="34" fill="#ffffff" />
                        <text
                          x="60"
                          y="56"
                          textAnchor="middle"
                          className="details-scene-donut-total-label"
                        >
                          贡献场景
                        </text>
                        <text
                          x="60"
                          y="73"
                          textAnchor="middle"
                          className="details-scene-donut-total-value"
                        >
                          {sceneOverviewItems.length}
                        </text>
                      </svg>

                      <div className="details-scene-contrib-legend">
                        {sceneOverviewItems.map((item) => (
                          <div
                            className="details-scene-contrib-legend-item"
                            key={`${item.sceneName}-contrib`}
                          >
                            <span
                              className="details-scene-donut-legend-dot"
                              style={{ backgroundColor: item.color }}
                            />
                            <strong title={item.sceneName}>
                              {item.sceneName}
                            </strong>
                            <span>
                              {item.contributionPctDisplay === null
                                ? "--"
                                : `${item.contributionPctDisplay.toFixed(1)}%`}
                            </span>
                          </div>
                        ))}
                      </div>
                    </div>
                  </div>
                </div>

                <SceneOverviewTableSection
                  items={sceneOverviewItems}
                  emptyText="暂无 scene 状态数据"
                  selectedKey={selectedSceneRowKey}
                  compareRuleScoreMap={compareSceneRuleScoreBundle?.byScene}
                  compareTriggeredSceneNames={
                    compareSceneRuleScoreBundle?.triggeredScenes
                  }
                  compareTradeDate={strategySnapshotTradeDate}
                  onSelectRow={(row) => {
                    setSceneDetailTarget(row);
                    setSceneDetailModalOpen(true);
                  }}
                />
              </>
            )}
          </div>
        </section>
      </div>

      {sourcePathTrimmed && detailData?.resolved_ts_code ? (
        <DetailCompanySection
          key={`${sourcePathTrimmed}:${detailData.resolved_ts_code}`}
          sourcePath={sourcePathTrimmed}
          tsCode={detailData.resolved_ts_code}
        />
      ) : null}

      {sceneDetailModalOpen ? (
        <div
          className="details-scene-modal-backdrop"
          onClick={() => setSceneDetailModalOpen(false)}
        >
          <section
            className="details-card details-scene-modal"
            onClick={(event) => event.stopPropagation()}
          >
            <div className="details-section-head details-section-head-strategy">
              <div>
                <h3 className="details-subtitle">
                  策略变化明细（
                  {formatFieldValue(sceneDetailTarget?.scene_name)}）
                </h3>
                <p className="details-note">
                  查看该场景的策略变化，并可快速切换其他场景。
                </p>
              </div>
              <div className="details-strategy-toolbar">
                <div className="details-strategy-params">
                  <span>
                    名称：{formatFieldValue(detailData?.overview?.name)}
                  </span>
                  <span>代码：{formatFieldValue(resolvedTsCode)}</span>
                  <span>当前参考日：{formatFieldValue(resolvedTradeDate)}</span>
                  <span>
                    相对日期：
                    {formatFieldValue(strategyDisplayRelativeTradeDate)}
                  </span>
                  <span>
                    状态：{toSceneStageLabel(sceneDetailTarget?.stage)}
                  </span>
                  <span>
                    阶段分：{formatFieldValue(sceneDetailTarget?.stage_score)}
                  </span>
                  <span>
                    风险分：{formatFieldValue(sceneDetailTarget?.risk_score)}
                  </span>
                </div>
                <div className="details-strategy-nav">
                  <button
                    className="details-primary-btn details-primary-btn-alt details-strategy-nav-btn"
                    type="button"
                    disabled={
                      !previousStrategyTradeDate ||
                      detailLoading ||
                      detailStrategyLoading
                    }
                    onClick={() =>
                      onJumpStrategyTradeDate(previousStrategyTradeDate)
                    }
                    title={
                      previousStrategyTradeDate
                        ? `切换到 ${previousStrategyTradeDate}`
                        : "没有更早的参考日"
                    }
                  >
                    上一天
                  </button>
                  <button
                    className="details-primary-btn details-primary-btn-alt details-strategy-nav-btn"
                    type="button"
                    disabled={
                      !nextStrategyTradeDate ||
                      detailLoading ||
                      detailStrategyLoading
                    }
                    onClick={() =>
                      onJumpStrategyTradeDate(nextStrategyTradeDate)
                    }
                    title={
                      nextStrategyTradeDate
                        ? `切换到 ${nextStrategyTradeDate}`
                        : "没有更新的参考日"
                    }
                  >
                    下一天
                  </button>
                  <button
                    className="details-primary-btn details-primary-btn-alt details-strategy-nav-btn"
                    type="button"
                    onClick={() => setSceneDetailModalOpen(false)}
                  >
                    关闭
                  </button>
                </div>
              </div>
            </div>

            <div
              className={[
                "details-strategy-grid",
                isStrategyStacked ? "is-stacked" : "",
                strategySplitDragging ? "is-dragging" : "",
              ]
                .filter(Boolean)
                .join(" ")}
              ref={strategyGridRef}
              style={strategyGridStyle}
            >
              <div className="details-strategy-panel">
                <StrategyTableSection
                  title="已触发"
                  rows={modalStrategyActiveRows}
                  emptyText="当前 scene 下暂无已触发策略"
                  sectionKind="mixed"
                  compareRowMap={strategyCompareRowMap}
                  compareTradeDate={strategySnapshotTradeDate}
                  outReferenceTradeDate={previousStrategyTradeDate}
                />
              </div>
              {isStrategyStacked ? null : (
                <div
                  className="details-strategy-resize"
                  onPointerDown={onStrategyResizePointerDown}
                >
                  <span className="details-strategy-resize-line" />
                </div>
              )}
              <div className="details-strategy-panel">
                <StrategyTableSection
                  title="未触发"
                  rows={modalStrategyIdleRows}
                  emptyText="当前 scene 下暂无未触发策略"
                  sectionKind="untriggered"
                  compareRowMap={strategyCompareRowMap}
                  compareTradeDate={strategySnapshotTradeDate}
                />
              </div>
            </div>
          </section>
        </div>
      ) : null}

      <div className="details-float-nav">
        {hasEvidenceNavigation && evidenceGroupItems.length > 1 ? (
          <div
            className="details-nav-mode-switch"
            role="group"
            aria-label="当前股票的证据"
          >
            {evidenceGroupItems.map((item) => {
              if (!item.role) return null;
              const isCurrent = item.role === currentEvidenceRole;
              return (
                <button
                  key={item.role}
                  className={`details-nav-mode-btn${isCurrent ? " is-active" : ""}`}
                  type="button"
                  aria-pressed={isCurrent}
                  disabled={detailLoading}
                  onClick={() => {
                    if (isCurrent) return;
                    setDetailsNavAutoDirection(null);
                    onJumpNavigationTarget(item);
                  }}
                >
                  {navigationRoleLabels[item.role]}
                </button>
              );
            })}
          </div>
        ) : null}
        <button
          className={[
            "details-float-nav-btn",
            isPrevAutoLocked ? "is-auto-locked" : "",
          ]
            .filter(Boolean)
            .join(" ")}
          type="button"
          disabled={!prevNavigationItem || detailLoading}
          title={
            isPrevAutoLocked ? "长按锁定中，再长按可取消" : "长按可锁定自动切换"
          }
          onPointerDown={(event) => handleDetailsNavPointerDown("prev", event)}
          onPointerUp={handleDetailsNavPointerRelease}
          onPointerCancel={handleDetailsNavPointerRelease}
          onPointerLeave={handleDetailsNavPointerRelease}
          onContextMenu={handleDetailsNavContextMenu}
          onClick={(event) => handleDetailsNavClick("prev", event)}
        >
          {isPrevAutoLocked ? "自动中" : "上一条"}
        </button>
        <button
          className={[
            "details-float-nav-btn",
            isNextAutoLocked ? "is-auto-locked" : "",
          ]
            .filter(Boolean)
            .join(" ")}
          type="button"
          disabled={!nextNavigationItem || detailLoading}
          title={
            isNextAutoLocked ? "长按锁定中，再长按可取消" : "长按可锁定自动切换"
          }
          onPointerDown={(event) => handleDetailsNavPointerDown("next", event)}
          onPointerUp={handleDetailsNavPointerRelease}
          onPointerCancel={handleDetailsNavPointerRelease}
          onPointerLeave={handleDetailsNavPointerRelease}
          onContextMenu={handleDetailsNavContextMenu}
          onClick={(event) => handleDetailsNavClick("next", event)}
        >
          {isNextAutoLocked ? "自动中" : "下一条"}
        </button>
      </div>
    </div>
  );
}
