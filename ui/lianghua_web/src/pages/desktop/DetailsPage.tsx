import TradeDateCalendarPicker from "../../shared/TradeDateCalendarPicker";
import {
  type IntervalRestoreRequest,
  formatFieldValue,
  type ScrollSnapshot,
  getContentScrollElement,
  type FieldRow,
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
  getStockDetailPrevOpportunities,
  type DetailOverview,
  type DetailPrevOpportunityDay,
  type DetailPrevOpportunityItem,
  type TencentIntradayData,
  type StockDetailRealtimeData,
  type StockDetailPageData,
} from "../../apis/details";

import DetailCompanySection from "./components/DetailCompanySection";

import IntradayChart from "./components/IntradayChart";

import { ensureManagedSourcePath } from "../../apis/managedSource";

import { readStoredRealtimeQuoteProvider } from "../../shared/realtimeSettings";

import {
  listStockLookupRows,
  type StockLookupRow,
} from "../../apis/reader";
import { getTriggerTradeDateOptions } from "../../apis/strategyTriggers";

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
  DEFAULT_DATE_OPTION,
  normalizeTradeDates,
  pickDateValue,
} from "../../shared/tradeDate";

import {
  ConceptText,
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

import "./css/DetailsPage.css";

const DETAIL_CHART_WINDOW_DAYS = 280;

const WATERMARK_CONCEPT_LIMIT = 3;

const MAX_STOCK_NAME_CANDIDATES = 12;

const DETAIL_REALTIME_AUTO_REFRESH_INTERVAL_MS = 15_000;

const DETAIL_REALTIME_LONG_PRESS_MS = 600;

const DETAIL_NAV_LONG_PRESS_MS = 600;

const DETAIL_NAV_LONG_PRESS_TOUCH_MS = 320;

function waitForNextPaint() {
  return new Promise<void>((resolve) => {
    window.requestAnimationFrame(() => resolve());
  });
}

const EMPTY_PREV_OPPORTUNITY_DAYS: DetailPrevOpportunityDay[] = [];

type DetailsPageVariant = "default" | "linked-overlay";

type DetailsAutoNavDirection = "prev" | "next";

export type DetailsPageProps = {
  variant?: DetailsPageVariant;
  navigationItems?: DetailsNavigationItem[] | null;
  evidenceSelection?: DetailsEvidenceSelection;
  evidenceNavigationItems?: DetailsNavigationItem[] | null;
  strategyCompareSnapshot?: DetailsStrategyCompareSnapshot | null;
};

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
    { label: "总市值(亿)", value: formatFieldValue(overview?.total_mv_yi) },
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
  const top = contentElement?.scrollTop ?? window.scrollY;
  const chartRect = top > 4 ? chartCard?.getBoundingClientRect() : undefined;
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
    top,
    chartEdge,
    chartEdgeViewportOffset:
      chartEdge === "bottom"
        ? (chartRect?.bottom ?? null)
        : chartEdge === "top" && chartRect
          ? chartRect.top > viewportTop &&
            chartRect.top <= (viewportTop + viewportBottom) / 2
            ? viewportTop
            : chartRect.top
          : null,
  };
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
  conceptRaw,
  coreConcept,
  excludedConcepts,
  conceptCount,
  overviewCardRef,
}: {
  rows: FieldRow[];
  conceptText: string;
  conceptRaw: string | undefined;
  coreConcept: string | undefined;
  excludedConcepts: readonly string[];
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
                <ConceptText
                  concept={conceptRaw}
                  coreConcept={coreConcept}
                  excludedConcepts={excludedConcepts}
                />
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

function formatOpportunityDate(value: string) {
  return value.replace(/^(\d{4})(\d{2})(\d{2})$/, "$1-$2-$3");
}

function formatOpportunityGap(gap: number | null | undefined, isReferenceDate: boolean) {
  if (isReferenceDate || gap === 0) {
    return "参考日";
  }
  if (typeof gap === "number" && Number.isFinite(gap) && gap > 0) {
    return `${gap}交易日前 · T-${gap}`;
  }
  return "";
}

function getOpportunityRecencyTone(gap: number | null | undefined, isReferenceDate: boolean) {
  if (isReferenceDate || gap === 0) return "is-reference";
  if (typeof gap === "number" && Number.isFinite(gap)) {
    if (gap <= 5) return "is-recent";
    if (gap <= 20) return "is-mid";
  }
  return "is-far";
}

function formatOpportunityFieldValue(
  value: boolean | number | string | null | undefined,
): string | null {
  if (value === null || value === undefined) {
    return null;
  }
  if (typeof value === "boolean") {
    return value ? "是" : "否";
  }
  if (typeof value === "number") {
    if (!Number.isFinite(value)) {
      return null;
    }
    return Number.isInteger(value)
      ? String(value)
      : value.toLocaleString("zh-CN", { maximumFractionDigits: 2 });
  }
  const trimmed = value.trim();
  return trimmed === "" ? null : trimmed;
}

function PrevOpportunitiesSection({
  days,
  loading,
  error,
  resolvedTradeDate,
  onSelectTradeDate,
}: {
  days: DetailPrevOpportunityDay[];
  loading: boolean;
  error: string;
  resolvedTradeDate: string;
  onSelectTradeDate: (tradeDate: string) => void;
}) {
  const [selectedRule, setSelectedRule] = useState<string>("");

  const ruleOptions = useMemo(() => {
    const counts = new Map<string, number>();
    days.forEach((day) => {
      day.items.forEach((item) => {
        counts.set(item.rule_name, (counts.get(item.rule_name) ?? 0) + 1);
      });
    });
    return Array.from(counts.entries())
      .map(([name, count]) => ({ name, count }))
      .sort((a, b) => b.count - a.count || a.name.localeCompare(b.name, "zh-Hans-CN"));
  }, [days]);

  const activeRule = useMemo(
    () =>
      selectedRule && ruleOptions.some((option) => option.name === selectedRule)
        ? selectedRule
        : "",
    [ruleOptions, selectedRule],
  );

  const visibleDays = useMemo(() => {
    if (!activeRule) {
      return days;
    }
    return days
      .map((day) => ({
        ...day,
        items: day.items.filter((item) => item.rule_name === activeRule),
      }))
      .filter((day) => day.items.length > 0);
  }, [activeRule, days]);

  const totalHits = useMemo(
    () => visibleDays.reduce((acc, day) => acc + day.items.length, 0),
    [visibleDays],
  );
  const latestVisibleDay = visibleDays[0] ?? null;
  const rulerWindow = 60;
  const rulerDays = useMemo(
    () =>
      visibleDays.filter(
        (day) =>
          typeof day.gap_trading_days === "number" &&
          Number.isFinite(day.gap_trading_days) &&
          day.gap_trading_days >= 0 &&
          day.gap_trading_days <= rulerWindow,
      ),
    [visibleDays],
  );
  const [showAllDays, setShowAllDays] = useState(false);
  const displayDays = showAllDays ? visibleDays : visibleDays.slice(0, 12);

  const renderOpportunityItem = (item: DetailPrevOpportunityItem) => {
    const fieldEntries = Object.entries(item.fields ?? {})
      .map(([key, raw]) => {
        const formatted = formatOpportunityFieldValue(raw);
        return formatted === null ? null : [key, formatted] as const;
      })
      .filter((entry): entry is readonly [string, string] => entry !== null);

    return (
      <div
        className={`details-opp-item${item.streak > 1 ? " is-streak" : ""}`}
        key={`${item.rule_id}-${item.rule_name}`}
      >
        <div className="details-opp-item-head">
          <strong className="details-opp-rule-name">{item.rule_name}</strong>
          <span
            className={`details-opp-streak-badge${item.streak > 1 ? " is-hot" : ""}`}
          >
            {item.streak > 1 ? `连${item.streak}天` : "首触"}
          </span>
          {item.tags.map((tag) => (
            <span className="details-opp-tag" key={tag}>
              {tag}
            </span>
          ))}
        </div>
        {fieldEntries.length > 0 ? (
          <div className="details-opp-fields">
            {fieldEntries.map(([key, val]) => (
              <span className="details-opp-field" key={key}>
                <span>{key}</span>
                <strong>{val}</strong>
              </span>
            ))}
          </div>
        ) : null}
      </div>
    );
  };

  return (
    <section className="details-card details-rank-card details-prev-opportunity-card">
      <div className="details-section-head details-prev-opportunity-head">
        <div className="details-opp-title-row">
          <h3 className="details-subtitle">前日机会</h3>
          {!loading && !error && days.length > 0 ? (
            <div className="details-opp-summary">
              <span className="details-opp-summary-chip">
                {visibleDays.length}日 · {totalHits}次
              </span>
              {latestVisibleDay ? (
                <span
                  className={`details-opp-summary-chip ${getOpportunityRecencyTone(
                    latestVisibleDay.gap_trading_days,
                    latestVisibleDay.trade_date === resolvedTradeDate,
                  )}`}
                >
                  {latestVisibleDay.trade_date === resolvedTradeDate ||
                  latestVisibleDay.gap_trading_days === 0
                    ? `参考日命中 ${latestVisibleDay.items.length} 项`
                    : `最近 ${latestVisibleDay.gap_trading_days} 交易日前`}
                </span>
              ) : null}
            </div>
          ) : null}
        </div>
      </div>

      {!loading && !error && ruleOptions.length > 1 ? (
        <div
          className="details-opp-filter-bar"
          role="group"
          aria-label="按机会策略筛选"
        >
          <button
            type="button"
            className={activeRule === "" ? "is-active" : ""}
            aria-pressed={activeRule === ""}
            onClick={() => {
              setSelectedRule("");
              setShowAllDays(false);
            }}
          >
            全部 ({days.reduce((acc, day) => acc + day.items.length, 0)})
          </button>
          {ruleOptions.map((option) => (
            <button
              key={option.name}
              type="button"
              className={activeRule === option.name ? "is-active" : ""}
              aria-pressed={activeRule === option.name}
              onClick={() => {
                setSelectedRule((current) =>
                  current === option.name ? "" : option.name,
                );
                setShowAllDays(false);
              }}
            >
              {option.name} ({option.count})
            </button>
          ))}
        </div>
      ) : null}

      {!loading && !error && visibleDays.length > 0 ? (
        <div className="details-opp-ruler" aria-label="近60交易日触发分布">
          <div className="details-opp-ruler-head">
            <span>近 {rulerWindow} 交易日触发分布</span>
            <strong>{rulerDays.length} 个触发日</strong>
          </div>
          <div className="details-opp-ruler-track">
            <span className="details-opp-ruler-tick" style={{ left: "0%" }} />
            <span className="details-opp-ruler-tick" style={{ left: "50%" }} />
            <span className="details-opp-ruler-tick" style={{ left: "83.33%" }} />
            <span className="details-opp-ruler-tick" style={{ left: "91.67%" }} />
            <span className="details-opp-ruler-tick is-end" style={{ left: "100%" }} />
            {rulerDays.map((day) => {
              const gap = day.gap_trading_days ?? 0;
              const leftPct = Math.max(0, Math.min(100, ((rulerWindow - gap) / rulerWindow) * 100));
              const isHot = day.items.length > 1 || day.items.some((item) => item.streak > 1);
              const isRef = day.trade_date === resolvedTradeDate || gap === 0;
              return (
                <button
                  key={`ruler-${day.trade_date}`}
                  type="button"
                  className={[
                    "details-opp-ruler-dot",
                    isRef ? "is-reference" : isHot ? "is-hot" : gap <= 5 ? "is-recent" : "",
                  ]
                    .filter(Boolean)
                    .join(" ")}
                  style={{ left: `${leftPct}%` }}
                  title={`${formatOpportunityDate(day.trade_date)}（${formatOpportunityGap(gap, isRef)}）：${day.items.map((item) => item.rule_name).join("、")}`}
                  onClick={() => onSelectTradeDate(day.trade_date)}
                />
              );
            })}
          </div>
          <div className="details-opp-ruler-labels tabular-nums">
            <span>T-60</span>
            <span>T-30</span>
            <span>T-10</span>
            <span>参考日</span>
          </div>
        </div>
      ) : null}

      <div className="details-rank-card-body details-prev-opportunity-card-body">
        {loading ? (
          <div className="details-empty details-empty-soft">
            前日机会加载中...
          </div>
        ) : error ? (
          <div className="details-empty details-empty-soft">{error}</div>
        ) : visibleDays.length === 0 ? (
          <div className="details-empty details-empty-soft">
            参考日及之前暂无机会触发记录
          </div>
        ) : (
          <div className="details-opp-timeline">
            {displayDays.map((day, index) => {
              const isReferenceDate = day.trade_date === resolvedTradeDate;
              const gapLabel = formatOpportunityGap(
                day.gap_trading_days,
                isReferenceDate,
              );
              const recencyTone = getOpportunityRecencyTone(
                day.gap_trading_days,
                isReferenceDate,
              );
              const isLast = index === displayDays.length - 1;
              const prevDay = index > 0 ? displayDays[index - 1] : null;
              const intervalGap =
                prevDay &&
                typeof day.gap_trading_days === "number" &&
                typeof prevDay.gap_trading_days === "number"
                  ? day.gap_trading_days - prevDay.gap_trading_days
                  : 0;
              return (
                <div className="details-opp-entry" key={day.trade_date}>
                  {intervalGap >= 5 ? (
                    <div className="details-opp-interval" aria-hidden="true">
                      <span className="details-opp-interval-line" />
                      <span className="details-opp-interval-label tabular-nums">
                        相隔 {intervalGap} 交易日
                      </span>
                      <span className="details-opp-interval-line" />
                    </div>
                  ) : null}
                  <div
                    className={[
                      "details-opp-day",
                      isReferenceDate ? "is-reference" : "",
                      recencyTone,
                      isLast ? "is-last" : "",
                    ]
                      .filter(Boolean)
                      .join(" ")}
                    role="button"
                    tabIndex={0}
                    onClick={() => onSelectTradeDate(day.trade_date)}
                    onKeyDown={(event) => {
                      if (event.key === "Enter" || event.key === " ") {
                        event.preventDefault();
                        onSelectTradeDate(day.trade_date);
                      }
                    }}
                  >
                    <div className="details-opp-rail" aria-hidden="true">
                      <span className="details-opp-dot" />
                      {!isLast ? <span className="details-opp-line" /> : null}
                    </div>
                    <div className="details-opp-content">
                      <div className="details-opp-date-col">
                        <strong className="details-opp-date">
                          {formatOpportunityDate(day.trade_date)}
                        </strong>
                        {gapLabel ? (
                          <span className={`details-opp-gap ${recencyTone}`}>
                            {gapLabel}
                          </span>
                        ) : null}
                      </div>
                      <div className="details-opp-items-col">
                        {day.items.map(renderOpportunityItem)}
                      </div>
                    </div>
                  </div>
                </div>
              );
            })}
            {visibleDays.length > 12 ? (
              <button
                type="button"
                className="details-opp-more-btn"
                onClick={() => setShowAllDays((v) => !v)}
              >
                {showAllDays
                  ? "收起较早记录"
                  : `展开全部 ${visibleDays.length} 个触发日`}
              </button>
            ) : null}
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
}: DetailsPageProps) {
  const [searchParams] = useSearchParams();
  const { excludedConcepts } = useConceptExclusions();
  const [sourcePath, setSourcePath] = useState(() => readStoredSourcePath());
  const [tradeDateInput, setTradeDateInput] = useState("");
  const [lookupInput, setLookupInput] = useState("");

  const [stockLookupRows, setStockLookupRows] = useState<StockLookupRow[]>([]);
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

  const [detailLoading, setDetailLoading] = useState(false);
  const [detailIndicatorsLoading, setDetailIndicatorsLoading] = useState(false);
  const [detailIndicatorsNotice, setDetailIndicatorsNotice] = useState("");
  const [dateOptionsLoading, setDateOptionsLoading] = useState(false);
  const [detailError, setDetailError] = useState("");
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
    () => searchParams.get("autoIntraday") === "1",
  );
  const [detailRealtimeLoading, setDetailRealtimeLoading] = useState(false);
  const [detailRealtimeNotice, setDetailRealtimeNotice] = useState("");
  const [prevOpportunities, setPrevOpportunities] = useState<
    DetailPrevOpportunityDay[]
  >(EMPTY_PREV_OPPORTUNITY_DAYS);
  const [prevOpportunitiesLoading, setPrevOpportunitiesLoading] =
    useState(false);
  const [prevOpportunitiesError, setPrevOpportunitiesError] = useState("");
  const [detailRealtimePinned, setDetailRealtimePinned] = useState(false);
  const [detailsNavAutoDirection, setDetailsNavAutoDirection] =
    useState<DetailsAutoNavDirection | null>(null);
  const [
    detailsNavLongPressIntervalSeconds,
    setDetailsNavLongPressIntervalSeconds,
  ] = useState(() => readStoredDetailsNavLongPressIntervalSeconds());
  const [activeIntervalContext, setActiveIntervalContext] =
    useState<IntervalRestoreRequest | null>(null);
  const [pendingIntervalRestore, setPendingIntervalRestore] =
    useState<IntervalRestoreRequest | null>(null);
  const detailChartRef = useRef<DetailChartHandle | null>(null);
  const chartCardRef = useRef<HTMLElement | null>(null);
  const overviewCardRef = useRef<HTMLElement | null>(null);
  const pendingPageScrollRef = useRef<ScrollSnapshot | null>(null);
  const autoFillTopRef = useRef(false);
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
  const prevOpportunitiesRequestKeyRef = useRef("");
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
  const routeAutoIntraday = searchParams.get("autoIntraday") === "1";
  const routeAutoRealtime = searchParams.get("autoRealtime") === "1";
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
      alsoRefreshRealtime = true,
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
      if (alsoRefreshRealtime) {
        detailRealtimeRequestKeyRef.current = realtimeRequestKey;
      }
      if (detailIntradayLoadedKeyRef.current !== intradayLoadKey) {
        detailIntradayLoadedKeyRef.current = "";
        setDetailIntradayData(null);
        if (alsoRefreshRealtime) {
          setDetailRealtimeData(null);
        }
      }
      setDetailIntradayLoading(true);
      setDetailIntradayError("");
      if (alsoRefreshRealtime) {
        setDetailRealtimeLoading(true);
        setDetailRealtimeNotice("");
      }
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
        if (alsoRefreshRealtime) {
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
        }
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
          if (
            alsoRefreshRealtime &&
            detailRealtimeRequestKeyRef.current === realtimeRequestKey
          ) {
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
      setPrevOpportunitiesError("");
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
        if (!routeAutoIntraday && !routeAutoRealtime) {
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
        if (routeAutoRealtime && !routeAutoIntraday) {
          const realtimeKey = [nextSourcePath, resolvedCode].join("|");
          detailRealtimeRequestKeyRef.current = realtimeKey;
          setDetailRealtimeData(null);
          setDetailRealtimeLoading(true);
          setDetailRealtimeNotice("");
          void (async () => {
            try {
              const realtime = await getStockDetailRealtime({
                sourcePath: nextSourcePath,
                tsCode: resolvedCode,
                chartWindowDays: DETAIL_CHART_WINDOW_DAYS,
                realtimeProvider: readStoredRealtimeQuoteProvider(),
                preferMonitorCache: true,
              });
              if (
                detailRequestIdRef.current !== requestId ||
                detailRealtimeRequestKeyRef.current !== realtimeKey
              ) {
                return;
              }
              setDetailRealtimeData(realtime);
              setDetailRealtimeNotice("");
            } catch (error) {
              if (
                detailRequestIdRef.current === requestId &&
                detailRealtimeRequestKeyRef.current === realtimeKey
              ) {
                setDetailRealtimeNotice(`刷新实时日K失败: ${String(error)}`);
              }
            } finally {
              if (
                detailRequestIdRef.current === requestId &&
                detailRealtimeRequestKeyRef.current === realtimeKey
              ) {
                setDetailRealtimeLoading(false);
              }
            }
          })();
          void loadDetailIntraday(resolvedCode, false, nextSourcePath, false);
        }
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
    [routeAutoIntraday, routeAutoRealtime, loadDetailIntraday],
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
          await getTriggerTradeDateOptions(sourcePathTrimmed),
        );
        if (cancelled) {
          return;
        }

        setDateOptions(values);
        setTradeDateInput((current) => pickDateValue(current, values));
      } catch (error) {
        if (cancelled) {
          return;
        }

        setDateOptions([]);
        setTradeDateInput(DEFAULT_DATE_OPTION);
        setDetailError(`读取日期列表失败: ${String(error)}`);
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
    (tradeDateInput.trim() || "--");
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
  useEffect(() => {
    const nextTsCode = detailData?.resolved_ts_code?.trim() ?? "";
    const nextTradeDate = detailData?.resolved_trade_date?.trim() ?? "";
    if (
      sourcePathTrimmed === "" ||
      nextTsCode === "" ||
      nextTradeDate === ""
    ) {
      prevOpportunitiesRequestKeyRef.current = "";
      setPrevOpportunities(EMPTY_PREV_OPPORTUNITY_DAYS);
      setPrevOpportunitiesLoading(false);
      setPrevOpportunitiesError("");
      return;
    }

    const requestKey = [sourcePathTrimmed, nextTsCode, nextTradeDate].join("|");
    if (prevOpportunitiesRequestKeyRef.current === requestKey) {
      return;
    }

    prevOpportunitiesRequestKeyRef.current = requestKey;
    let cancelled = false;
    setPrevOpportunitiesLoading(true);
    setPrevOpportunitiesError("");

    const loadPrevOpportunities = async () => {
      try {
        const data = await getStockDetailPrevOpportunities({
          sourcePath: sourcePathTrimmed,
          tradeDate: nextTradeDate,
          tsCode: nextTsCode,
          limitDays: 60,
        });
        if (cancelled || prevOpportunitiesRequestKeyRef.current !== requestKey) {
          return;
        }
        setPrevOpportunities(data.days ?? EMPTY_PREV_OPPORTUNITY_DAYS);
      } catch (error) {
        if (!cancelled && prevOpportunitiesRequestKeyRef.current === requestKey) {
          setPrevOpportunities(EMPTY_PREV_OPPORTUNITY_DAYS);
          setPrevOpportunitiesError(`读取前日机会失败: ${String(error)}`);
        }
      } finally {
        if (prevOpportunitiesRequestKeyRef.current === requestKey) {
          prevOpportunitiesRequestKeyRef.current = "";
          setPrevOpportunitiesLoading(false);
        }
      }
    };

    void loadPrevOpportunities();
    return () => {
      cancelled = true;
    };
  }, [
    detailData?.resolved_trade_date,
    detailData?.resolved_ts_code,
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
        : [];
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
    if (routeAutoIntraday || routeAutoRealtime) return;
    setDetailRealtimeData(null);
    setDetailRealtimeLoading(false);
    setDetailRealtimeNotice("");
    detailRealtimeRequestKeyRef.current = "";
  }, [
    detailData?.resolved_trade_date,
    detailData?.resolved_ts_code,
    routeAutoIntraday,
    routeAutoRealtime,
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
    setDetailError("");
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
              <TradeDateCalendarPicker
                value={tradeDateInput}
                availableDates={dateOptions}
                disabled={dateOptionsLoading}
                placeholder={dateOptionsLoading ? "读取日期中..." : "暂无可选日期"}
                ariaLabel="参考日"
                onChange={(nextTradeDate) => {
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
              />
            </label>

            <label className="details-field details-field-span-2">
              <span>代码/名称输入，预览代码：{readTargetCode || "--"}</span>
              <div className="details-inline-row">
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
            </label>
          </div>
          {detailError ? (
            <div className="details-error">{detailError}</div>
          ) : null}
        </section>
      )}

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
          void loadDetailIntraday(resolvedTsCode, false, sourcePathTrimmed);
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
        detailIntradayPending={detailIntradayVisible && detailIntradayLoading}
        detailIntradayReadyKey={detailIntradayData ? `${detailIntradayData.ts_code}:${detailIntradayData.trade_date}:${detailIntradayData.points.length}` : ""}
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
          conceptRaw={detailData?.overview?.concept}
          coreConcept={detailData?.overview?.core_concept}
          excludedConcepts={excludedConcepts}
          conceptCount={conceptItems.length}
          overviewCardRef={overviewCardRef}
        />

        <PrevOpportunitiesSection
          days={prevOpportunities}
          loading={prevOpportunitiesLoading}
          error={prevOpportunitiesError}
          resolvedTradeDate={resolvedTradeDate}
          onSelectTradeDate={onSelectPrevRankTradeDate}
        />
      </div>

      {sourcePathTrimmed && detailData?.resolved_ts_code ? (
        <DetailCompanySection
          key={`${sourcePathTrimmed}:${detailData.resolved_ts_code}`}
          sourcePath={sourcePathTrimmed}
          tsCode={detailData.resolved_ts_code}
        />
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
