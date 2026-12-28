import {
  memo,
  useCallback,
  useEffect,
  useEffectEvent,
  useLayoutEffect,
  useImperativeHandle,
  type Ref,
  type Dispatch,
  type SetStateAction,
  type RefObject,
  useMemo,
  useRef,
  useState,
  type MouseEvent as ReactMouseEvent,
  type PointerEvent as ReactPointerEvent,
  type ReactNode,
} from "react";
import { invoke } from "@tauri-apps/api/core";
import {
  getStockDetailCyq,
  type DetailCyqBin,
  type DetailCyqCostPoint,
  type DetailCyqSnapshot,
  type DetailKlinePanel,
  type DetailKlineRow,
  type DetailKlinePayload,
  type DetailChartSeries,
  type DetailChartTooltip,
  type StockDetailCyqData,
} from "../../../apis/details";
import { splitTsCode } from "../../../shared/stockCode";
import {
  CHART_VISIBLE_BARS_MIN,
  readStoredChartDefaultVisibleBars,
  readStoredChartIndicatorWidthRatio,
  readStoredChartMainWidthRatio,
  readStoredDetailCyqModel,
  type DetailCyqModel,
} from "../../../shared/chartSettings";
import {
  buildDetailAnnotationRenderData,
  DETAIL_ANNOTATION_PROVIDERS,
  renderDetailAnnotationOverlayPoint,
  renderDetailAnnotationSvgLines,
  useDetailAnnotationProviders,
  type DetailAnnotationLayer,
  type DetailAnnotationRenderData,
} from "../../../shared/detailAnnotations";
import "../css/DetailsPage.css";

const DETAIL_CYQ_SCALE_WINDOW_DAYS = 60;

const CHART_MIN_RIGHT_ALIGNED_SLOTS = 60;

const DEFAULT_INDICATOR_PANEL_COUNT = 3;

const CHART_VIEWBOX_WIDTH = 1120;

const CHART_VIEWBOX_HEIGHT = 240;

const CHART_MARGIN = { top: 8, right: 8, bottom: 8, left: 52 };

const CHART_DATE_TICK_COUNT = 6;

const CHART_CURSOR_Y_MIN = 6;

const CHART_CURSOR_Y_MAX = 94;

const CHART_TOOLTIP_LEFT_THRESHOLD = 62;

const CHART_INTERVAL_PANEL_TOP_PERCENT = 18;

const CHART_POINTER_DRAG_THRESHOLD = 6;

const CHART_PINCH_MIN_DISTANCE = 12;

const CHART_TOUCH_VERTICAL_SCROLL_RATIO = 1.2;

const CHART_WHEEL_ZOOM_FACTOR = 0.0025;

const CHART_INTERVAL_EDGE_HIT_SLOP_PX = 12;

const CHART_TOUCH_FOCUS_HIT_SLOP = 24;

const CHART_CYQ_PANEL_WIDTH_RATIO = 0.22;

const CHART_CYQ_PANEL_GAP = 12;

const CHART_PANEL_GAP_PX = 8;

const CANDLE_UP_COLOR = "#d9485f";

const CANDLE_DOWN_COLOR = "#178f68";

const CANDLE_FLAT_COLOR = "#536273";

const CANDLE_REALTIME_UP_COLOR = "#eb7a34";

const CANDLE_REALTIME_DOWN_COLOR = "#2d6cdf";

const CHART_CYQ_UP_COLOR = "#4d95c9";

const CHART_CYQ_DOWN_COLOR = "#d9485f";

const CHART_CYQ_PROFIT_MAIN_COLOR = "#d9485f";

const CHART_CYQ_PROFIT_RETAIL_COLOR = "#f18a9b";

const CHART_CYQ_LOSS_MAIN_COLOR = "#4d95c9";

const CHART_CYQ_LOSS_RETAIL_COLOR = "#9cc8e6";

type DetailCyqHolderView = "mixed" | "main" | "retail";

const DETAIL_CYQ_HOLDER_OPTIONS: Array<{
  value: DetailCyqHolderView;
  label: string;
}> = [
  { value: "mixed", label: "混合" },
  { value: "main", label: "主力" },
  { value: "retail", label: "散户" },
];

const LINE_COLORS = ["#0057ff", "#e13a1f", "#6a00f4", "#00843d"];

const EMPTY_KLINE_ROWS: DetailKlineRow[] = [];

const EMPTY_CYQ_SNAPSHOTS: DetailCyqSnapshot[] = [];

type FieldRow = {
  label: string;
  value: string;
};

type ChartPeriod = "日线" | "周线" | "月线" | "季线";

type ChartFocus = {
  absoluteIndex: number;
  panelKey: string;
  cursorYPercent: number;
  pinned: boolean;
};

type TooltipSection = {
  key: string;
  rows: FieldRow[];
  variant?: "default" | "ohlc";
};

type ChartPointerInput = Pick<
  ReactPointerEvent<HTMLDivElement>,
  "currentTarget" | "pointerId" | "pointerType" | "clientX" | "clientY"
>;

type ChartPointerSnapshot = {
  cursorYPercent: number;
  visibleIndex: number;
};

type ChartExtremaOverlayPoint = {
  key: string;
  kind: "high" | "low";
  leftPercent: number;
  topPercent: number;
  side: "left" | "right";
  valueText: string;
};

type ChartDragState = {
  pointerId: number;
  panelKey: string;
  mode:
    | "pan"
    | "pan-dismiss"
    | "focus"
    | "tap"
    | "dismiss"
    | "interval-select"
    | "interval-adjust-start"
    | "interval-adjust-end"
    | "interval-move";
  startClientX: number;
  startClientY: number;
  startVisibleStart: number;
  barsPerPixel: number;
  maxVisibleStart: number;
  moved: boolean;
  anchorAbsoluteIndex?: number;
  moveSelectionStartAbsoluteIndex?: number;
  moveSelectionEndAbsoluteIndex?: number;
  intervalStartedOutsideSelection?: boolean;
};

type ChartTouchPointer = {
  pointerId: number;
  panelKey: string;
  clientX: number;
  clientY: number;
};

type ChartPinchState = {
  panelKey: string;
  pointerIds: [number, number];
  startDistance: number;
  startVisibleBarCount: number;
  startAnchorAbsoluteIndex: number;
  startAnchorRatio: number;
};

type ChartIntervalAdjustSide = "start" | "end";

type ChartIntervalDragTarget = ChartIntervalAdjustSide | "move";

type ScrollSnapshot = {
  left: number;
  top: number;
  chartEdge: "top" | "bottom" | null;
  chartEdgeViewportOffset: number | null;
};

type IntervalRestoreRequest = {
  startTradeDate: string;
  endTradeDate: string;
};

type ResolvedIntervalRestore = {
  startAbsoluteIndex: number;
  endAbsoluteIndex: number;
  startTradeDate: string;
  endTradeDate: string;
};

function formatNumber(value: unknown, digits = 2) {
  if (typeof value !== "number" || !Number.isFinite(value)) {
    return "--";
  }
  return Number.isInteger(value) ? String(value) : value.toFixed(digits);
}

function formatSignedNumber(value: unknown, digits = 2) {
  if (typeof value !== "number" || !Number.isFinite(value)) {
    return "";
  }
  const formatted = Number.isInteger(value)
    ? String(value)
    : value.toFixed(digits);
  return value > 0 ? `+${formatted}` : formatted;
}

function formatFieldValue(value: unknown) {
  if (value === null || value === undefined || value === "") {
    return "--";
  }
  if (typeof value === "number") {
    return formatNumber(value);
  }
  if (typeof value === "boolean") {
    return value ? "是" : "否";
  }
  return String(value);
}

function getFallbackSeriesLabel(key: string) {
  if (key.toLowerCase() === "vol_sigma".toLowerCase()) {
    return "异动量能";
  }
  if (key === "j") {
    return "J";
  }
  if (key === "bupiao_long") {
    return "补票长";
  }
  if (key === "bupiao_short") {
    return "补票短";
  }
  if (key === "duokong_long") {
    return "多空长";
  }
  if (key === "duokong_short") {
    return "多空短";
  }
  if (key === "vol") {
    return "量";
  }
  if (key === "brick") {
    return "砖";
  }
  return key;
}

function getFallbackSeriesColor(seriesIndex: number) {
  return LINE_COLORS[seriesIndex % LINE_COLORS.length];
}

function getPanelSeries(panel: DetailKlinePanel): DetailChartSeries[] {
  return panel.series ?? [];
}

function getPanelTooltips(panel: DetailKlinePanel): DetailChartTooltip[] {
  return panel.tooltips ?? [];
}

function formatSeriesLabel(key: string, series?: DetailChartSeries | null) {
  const label = series?.label?.trim();
  return label ? label : getFallbackSeriesLabel(key);
}

function formatTooltipLabel(tooltip: DetailChartTooltip) {
  const label = tooltip.label?.trim();
  return label ? label : getFallbackSeriesLabel(tooltip.key);
}

function formatTooltipValue(row: DetailKlineRow, tooltip: DetailChartTooltip) {
  const value = row[tooltip.value_key];
  if (tooltip.format === "percent") {
    return typeof value === "number" && Number.isFinite(value)
      ? `${value.toFixed(2)}%`
      : "--";
  }
  if (tooltip.format === "ratio") {
    return typeof value === "number" && Number.isFinite(value)
      ? value.toFixed(2)
      : "--";
  }
  return formatFieldValue(value);
}

function getSeriesColor(
  seriesIndex: number,
  series?: DetailChartSeries | null,
) {
  return series?.color ?? getFallbackSeriesColor(seriesIndex);
}

function getSeriesColorForRow(
  row: DetailKlineRow,
  seriesIndex: number,
  series?: DetailChartSeries | null,
  fallbackColor?: string,
) {
  const matchedRule = series?.color_when?.find(
    (rule) => row[rule.when_key] === true,
  );
  return (
    matchedRule?.color ?? fallbackColor ?? getSeriesColor(seriesIndex, series)
  );
}

function getSeriesLineWidth(series?: DetailChartSeries | null) {
  return series?.line_width !== null &&
    series?.line_width !== undefined &&
    Number.isFinite(series.line_width)
    ? series.line_width
    : undefined;
}

function getSeriesOpacity(series?: DetailChartSeries | null) {
  return series?.opacity !== null &&
    series?.opacity !== undefined &&
    Number.isFinite(series.opacity)
    ? series.opacity
    : undefined;
}

function getSeriesBaseValue(series?: DetailChartSeries | null) {
  return series?.base_value !== null &&
    series?.base_value !== undefined &&
    Number.isFinite(series.base_value)
    ? series.base_value
    : 0;
}

function buildSeriesRuntimeValue(
  row: DetailKlineRow | null,
  series: DetailChartSeries,
) {
  if (!row) {
    return "--";
  }
  return formatFieldValue(row[series.key]);
}

function isMainChartPanel(panel: DetailKlinePanel) {
  return (
    panel.role === "main" || panel.key === "price" || panel.kind === "candles"
  );
}

function resolveChartPanelRenderKind(panel: DetailKlinePanel) {
  if (isMainChartPanel(panel)) {
    return "candles";
  }
  const series = getPanelSeries(panel);
  if (series.some((item) => item.kind === "brick")) {
    return "brick";
  }
  if (series.some((item) => item.kind === "bar")) {
    return "bar";
  }
  return "line";
}

function isInteractivePricePanel(panel: DetailKlinePanel) {
  return panel.key === "price";
}

function getRealtimeSeriesColor(row: DetailKlineRow, fallbackColor: string) {
  if (!row.is_realtime) {
    return fallbackColor;
  }
  if (row.realtime_color_hint === "up") {
    return CANDLE_REALTIME_UP_COLOR;
  }
  if (row.realtime_color_hint === "down") {
    return CANDLE_REALTIME_DOWN_COLOR;
  }
  if (row.realtime_color_hint === "flat") {
    return CANDLE_FLAT_COLOR;
  }
  return fallbackColor;
}

function getRealtimeDirectionalColor(
  row: DetailKlineRow | undefined,
  fallbackColor: string,
  direction: "up" | "down" | "flat",
) {
  if (!row?.is_realtime) {
    return fallbackColor;
  }
  if (direction === "up") {
    return CANDLE_REALTIME_UP_COLOR;
  }
  if (direction === "down") {
    return CANDLE_REALTIME_DOWN_COLOR;
  }
  return CANDLE_FLAT_COLOR;
}

function findNearestPreviousTradeDateIndex(
  items: DetailKlineRow[],
  tradeDate: string,
) {
  let candidateIndex = -1;
  for (let index = 0; index < items.length; index += 1) {
    const currentTradeDate = items[index]?.trade_date?.trim() ?? "";
    if (!currentTradeDate) {
      continue;
    }
    if (currentTradeDate === tradeDate) {
      return index;
    }
    if (currentTradeDate < tradeDate) {
      candidateIndex = index;
      continue;
    }
    break;
  }
  return candidateIndex;
}

function resolveIntervalRestore(
  items: DetailKlineRow[],
  intervalRestore: IntervalRestoreRequest,
): ResolvedIntervalRestore | null {
  if (items.length === 0) {
    return null;
  }

  const startAbsoluteIndex = findNearestPreviousTradeDateIndex(
    items,
    intervalRestore.startTradeDate,
  );
  const endAbsoluteIndex = findNearestPreviousTradeDateIndex(
    items,
    intervalRestore.endTradeDate,
  );
  if (startAbsoluteIndex < 0 || endAbsoluteIndex < 0) {
    return null;
  }

  const normalizedStartAbsoluteIndex = Math.min(
    startAbsoluteIndex,
    endAbsoluteIndex,
  );
  const normalizedEndAbsoluteIndex = Math.max(
    startAbsoluteIndex,
    endAbsoluteIndex,
  );
  const resolvedStartTradeDate =
    items[normalizedStartAbsoluteIndex]?.trade_date?.trim() ?? "";
  const resolvedEndTradeDate =
    items[normalizedEndAbsoluteIndex]?.trade_date?.trim() ?? "";
  if (!resolvedStartTradeDate || !resolvedEndTradeDate) {
    return null;
  }

  return {
    startAbsoluteIndex: normalizedStartAbsoluteIndex,
    endAbsoluteIndex: normalizedEndAbsoluteIndex,
    startTradeDate: resolvedStartTradeDate,
    endTradeDate: resolvedEndTradeDate,
  };
}

function buildIntervalSelectionFromAbsoluteIndices(
  items: DetailKlineRow[],
  startAbsoluteIndex: number,
  endAbsoluteIndex: number,
): ResolvedIntervalRestore | null {
  if (items.length === 0) {
    return null;
  }

  const normalizedStartAbsoluteIndex = Math.max(
    0,
    Math.min(startAbsoluteIndex, endAbsoluteIndex),
  );
  const normalizedEndAbsoluteIndex = Math.min(
    items.length - 1,
    Math.max(startAbsoluteIndex, endAbsoluteIndex),
  );
  const startTradeDate =
    items[normalizedStartAbsoluteIndex]?.trade_date?.trim() ?? "";
  const endTradeDate =
    items[normalizedEndAbsoluteIndex]?.trade_date?.trim() ?? "";
  if (!startTradeDate || !endTradeDate) {
    return null;
  }

  return {
    startAbsoluteIndex: normalizedStartAbsoluteIndex,
    endAbsoluteIndex: normalizedEndAbsoluteIndex,
    startTradeDate,
    endTradeDate,
  };
}

function getCandleBodyWidth(step: number) {
  return Math.max(Math.min(step * 0.58, 18), 3);
}

function buildIntervalSelectionBounds(
  startVisibleIndex: number | null,
  endVisibleIndex: number | null,
  xAt: (itemIndex: number) => number,
  step: number,
  snapToCandle: boolean,
) {
  if (startVisibleIndex === null || endVisibleIndex === null) {
    return null;
  }

  const startX = xAt(startVisibleIndex);
  const endX = xAt(endVisibleIndex);
  const halfWidth = snapToCandle ? getCandleBodyWidth(step) / 2 : step / 2;
  const left = clampNumber(
    Math.min(startX, endX) - halfWidth,
    0,
    CHART_VIEWBOX_WIDTH,
  );
  const right = clampNumber(
    Math.max(startX, endX) + halfWidth,
    0,
    CHART_VIEWBOX_WIDTH,
  );

  return {
    leftPercent: (left / CHART_VIEWBOX_WIDTH) * 100,
    widthPercent: ((right - left) / CHART_VIEWBOX_WIDTH) * 100,
    centerPercent: ((startX + endX) / 2 / CHART_VIEWBOX_WIDTH) * 100,
  };
}

function getChartViewportContentRect(viewport: HTMLDivElement) {
  const svg = viewport.querySelector<SVGSVGElement>(".details-chart-svg");
  return svg && svg.clientWidth > 0 && svg.clientHeight > 0
    ? svg.getBoundingClientRect()
    : viewport.getBoundingClientRect();
}

function buildIntervalRestoreNotice(
  intervalRestore: IntervalRestoreRequest,
  resolvedIntervalRestore: ResolvedIntervalRestore,
) {
  if (
    intervalRestore.startTradeDate === resolvedIntervalRestore.startTradeDate &&
    intervalRestore.endTradeDate === resolvedIntervalRestore.endTradeDate
  ) {
    return "";
  }

  return `区间已按最近可用K线还原：${resolvedIntervalRestore.startTradeDate} ~ ${resolvedIntervalRestore.endTradeDate}`;
}

function stopEventPropagation(event: { stopPropagation: () => void }) {
  event.stopPropagation();
}

function getContentScrollElement() {
  return document.querySelector<HTMLElement>(
    '[data-details-scroll-root="true"], .content',
  );
}

function formatPercentValue(value: number | null) {
  if (value === null || !Number.isFinite(value)) {
    return "--";
  }
  return `${value.toFixed(2)}%`;
}

const TURNOVER_VALUE_KEYS = ["tor"] as const;

function findTurnoverNumber(item: DetailKlineRow | null) {
  if (!item) {
    return null;
  }

  for (const key of TURNOVER_VALUE_KEYS) {
    const value = item[key];
    if (typeof value === "number" && Number.isFinite(value)) {
      return value;
    }
  }

  return null;
}

function findCyqSnapshotForTradeDate(
  snapshots: DetailCyqSnapshot[],
  tradeDate: string | null,
) {
  if (!tradeDate || snapshots.length === 0) {
    return snapshots[snapshots.length - 1] ?? null;
  }

  let latestBeforeOrEqual: DetailCyqSnapshot | null = null;
  for (const snapshot of snapshots) {
    if (snapshot.trade_date === tradeDate) {
      return snapshot;
    }
    if (snapshot.trade_date <= tradeDate) {
      latestBeforeOrEqual = snapshot;
      continue;
    }
    break;
  }
  return latestBeforeOrEqual;
}

function findCyqSnapshotIndexForTradeDate(
  snapshots: DetailCyqSnapshot[],
  tradeDate: string | null,
) {
  if (snapshots.length === 0) {
    return -1;
  }
  if (!tradeDate) {
    return snapshots.length - 1;
  }

  let latestBeforeOrEqual = -1;
  for (let index = 0; index < snapshots.length; index += 1) {
    const snapshot = snapshots[index];
    if (snapshot.trade_date === tradeDate) {
      return index;
    }
    if (snapshot.trade_date <= tradeDate) {
      latestBeforeOrEqual = index;
      continue;
    }
    break;
  }

  return latestBeforeOrEqual;
}

function isCyqWindowCovered(data: StockDetailCyqData, tradeDate: string) {
  if (data.snapshots.length === 0) return true;
  return (
    (!data.has_earlier_snapshots ||
      findCyqSnapshotIndexForTradeDate(data.snapshots, tradeDate) >=
        DETAIL_CYQ_SCALE_WINDOW_DAYS - 1) &&
    (!data.has_later_snapshots ||
      tradeDate <= data.snapshots[data.snapshots.length - 1].trade_date)
  );
}

function getCyqBinChipPct(bin: DetailCyqBin, holderView: DetailCyqHolderView) {
  if (holderView === "main") {
    return typeof bin.main_chip_pct === "number" &&
      Number.isFinite(bin.main_chip_pct)
      ? bin.main_chip_pct
      : 0;
  }
  if (holderView === "retail") {
    return typeof bin.retail_chip_pct === "number" &&
      Number.isFinite(bin.retail_chip_pct)
      ? bin.retail_chip_pct
      : 0;
  }
  if (
    typeof bin.total_chip_pct === "number" &&
    Number.isFinite(bin.total_chip_pct)
  ) {
    return bin.total_chip_pct;
  }
  return Number.isFinite(bin.chip_pct) ? bin.chip_pct : 0;
}

function getCyqBinChipValue(
  bin: DetailCyqBin,
  holderView: DetailCyqHolderView,
) {
  if (holderView === "main") {
    return typeof bin.main_chip === "number" && Number.isFinite(bin.main_chip)
      ? bin.main_chip
      : getCyqBinChipPct(bin, holderView);
  }
  if (holderView === "retail") {
    return typeof bin.retail_chip === "number" &&
      Number.isFinite(bin.retail_chip)
      ? bin.retail_chip
      : getCyqBinChipPct(bin, holderView);
  }
  if (typeof bin.total_chip === "number" && Number.isFinite(bin.total_chip)) {
    return bin.total_chip;
  }
  return Number.isFinite(bin.chip)
    ? bin.chip
    : getCyqBinChipPct(bin, holderView);
}

function getCyqSnapshotMaxChip(
  snapshot: DetailCyqSnapshot,
  holderView: DetailCyqHolderView,
) {
  return snapshot.bins.reduce(
    (acc, bin) => Math.max(acc, getCyqBinChipValue(bin, holderView)),
    0,
  );
}

function findCyqPeakBin(bins: DetailCyqBin[], holderView: DetailCyqHolderView) {
  return bins.reduce<DetailCyqBin | null>((peak, bin) => {
    const value = getCyqBinChipValue(bin, holderView);
    if (!Number.isFinite(value)) {
      return peak;
    }
    if (!peak || value > getCyqBinChipValue(peak, holderView)) {
      return bin;
    }
    return peak;
  }, null);
}

function getDetailCyqTotalChips(snapshot: DetailCyqSnapshot | null) {
  if (!snapshot) {
    return null;
  }
  if (
    typeof snapshot.total_chips === "number" &&
    Number.isFinite(snapshot.total_chips)
  ) {
    return snapshot.total_chips;
  }
  const total = snapshot.bins.reduce(
    (sum, bin) => sum + Math.max(getCyqBinChipValue(bin, "mixed"), 0),
    0,
  );
  return total > 0 ? total : null;
}

function interpolateCyqCostByChip(bins: DetailCyqBin[], targetChip: number) {
  if (bins.length === 0) {
    return null;
  }

  let accumulated = 0;
  for (const bin of bins) {
    const chip = Math.max(getCyqBinChipValue(bin, "mixed"), 0);
    if (chip <= Number.EPSILON) {
      continue;
    }
    const nextAccumulated = accumulated + chip;
    if (targetChip <= nextAccumulated) {
      const ratio = clampNumber((targetChip - accumulated) / chip, 0, 1);
      const low = Math.min(bin.price_low, bin.price_high);
      const high = Math.max(bin.price_low, bin.price_high);
      return low + (high - low) * ratio;
    }
    accumulated = nextAccumulated;
  }

  const lastBin = bins[bins.length - 1];
  return lastBin ? Math.max(lastBin.price_low, lastBin.price_high) : null;
}

function buildFallbackCyqPercentRange(
  snapshot: DetailCyqSnapshot,
  percent: 0.7 | 0.9,
) {
  const totalChips = getDetailCyqTotalChips(snapshot);
  if (!totalChips || totalChips <= Number.EPSILON) {
    return null;
  }
  const sortedBins = [...snapshot.bins].sort(
    (left, right) => left.price - right.price,
  );
  const low = interpolateCyqCostByChip(
    sortedBins,
    (totalChips * (1 - percent)) / 2,
  );
  const high = interpolateCyqCostByChip(
    sortedBins,
    (totalChips * (1 + percent)) / 2,
  );
  if (low === null || high === null) {
    return null;
  }
  const concentration =
    Math.abs(low + high) <= Number.EPSILON ? 0 : (high - low) / (low + high);
  return { low, high, concentration };
}

function getDetailCyqPercentRange(
  snapshot: DetailCyqSnapshot | null,
  percent: 70 | 90,
) {
  if (!snapshot) {
    return null;
  }
  const low = snapshot[`percent_${percent}_price_low`];
  const high = snapshot[`percent_${percent}_price_high`];
  const concentration = snapshot[`percent_${percent}_concentration`];
  if (
    typeof low === "number" &&
    Number.isFinite(low) &&
    typeof high === "number" &&
    Number.isFinite(high)
  ) {
    return {
      low,
      high,
      concentration:
        typeof concentration === "number" && Number.isFinite(concentration)
          ? concentration
          : null,
    };
  }
  return buildFallbackCyqPercentRange(snapshot, percent === 70 ? 0.7 : 0.9);
}

const DetailCyqSummaryPanel = memo(function DetailCyqSummaryPanel({
  snapshot,
  holderView,
}: {
  snapshot: DetailCyqSnapshot | null;
  holderView: DetailCyqHolderView;
}) {
  if (!snapshot) return null;

  const mixedPeakBin = findCyqPeakBin(snapshot.bins, "mixed");
  const mainPeakBin = findCyqPeakBin(snapshot.bins, "main");
  const selectedPeakBin = findCyqPeakBin(snapshot.bins, holderView);
  const mixedPeakPrice =
    typeof snapshot.chip_peak_price === "number" &&
    Number.isFinite(snapshot.chip_peak_price)
      ? snapshot.chip_peak_price
      : mixedPeakBin?.price;
  const holderLabel =
    DETAIL_CYQ_HOLDER_OPTIONS.find((option) => option.value === holderView)
      ?.label ?? "筹码";
  const percent70 = getDetailCyqPercentRange(snapshot, 70);
  const percent90 = getDetailCyqPercentRange(snapshot, 90);

  return (
    <section className="details-chart-cyq-summary" aria-label="成本分布">
      <div className="details-chart-cyq-summary-heading">
        <strong>成本分布</strong>
        <span>
          {snapshot.trade_date} · {holderLabel}视角
        </span>
      </div>
      <table className="details-chart-cyq-table">
        <thead>
          <tr>
            <th>项目</th>
            <th>价格 / 区间</th>
            <th>补充</th>
          </tr>
        </thead>
        <tbody>
          <tr>
            <td>70% 成本区间</td>
            <td>
              {percent70
                ? `${formatNumber(percent70.low)} - ${formatNumber(percent70.high)}`
                : "--"}
            </td>
            <td>
              集中度 {formatCyqRatio(percent70?.concentration ?? Number.NaN)}
            </td>
          </tr>
          <tr>
            <td>90% 成本区间</td>
            <td>
              {percent90
                ? `${formatNumber(percent90.low)} - ${formatNumber(percent90.high)}`
                : "--"}
            </td>
            <td>
              集中度 {formatCyqRatio(percent90?.concentration ?? Number.NaN)}
            </td>
          </tr>
          <tr>
            <td>{holderLabel}筹码峰</td>
            <td>{selectedPeakBin ? formatNumber(selectedPeakBin.price) : "--"}</td>
            <td>
              总峰 {formatNumber(mixedPeakPrice)} · 主力峰{" "}
              {mainPeakBin ? formatNumber(mainPeakBin.price) : "--"}
            </td>
          </tr>
        </tbody>
      </table>
    </section>
  );
});

function getCyqBinMainRetailTotal(bin: DetailCyqBin) {
  const main =
    typeof bin.main_chip === "number" && Number.isFinite(bin.main_chip)
      ? Math.max(bin.main_chip, 0)
      : null;
  const retail =
    typeof bin.retail_chip === "number" && Number.isFinite(bin.retail_chip)
      ? Math.max(bin.retail_chip, 0)
      : null;
  if (main === null || retail === null) {
    return null;
  }

  const total = main + retail;
  if (total <= Number.EPSILON) {
    return null;
  }

  return { main, retail, total };
}

function formatCyqRatio(value: number) {
  if (!Number.isFinite(value)) {
    return "--";
  }
  return `${(value * 100).toFixed(1)}%`;
}

function getCyqHolderColor(
  holderView: DetailCyqHolderView,
  representativePrice: number,
  selectedClose: number,
) {
  const isProfit = representativePrice <= selectedClose;
  if (holderView === "main") {
    return isProfit ? CHART_CYQ_PROFIT_MAIN_COLOR : CHART_CYQ_LOSS_MAIN_COLOR;
  }
  if (holderView === "retail") {
    return isProfit
      ? CHART_CYQ_PROFIT_RETAIL_COLOR
      : CHART_CYQ_LOSS_RETAIL_COLOR;
  }
  return representativePrice > selectedClose
    ? CHART_CYQ_UP_COLOR
    : CHART_CYQ_DOWN_COLOR;
}

function getMixedCyqHolderColors(
  representativePrice: number,
  selectedClose: number,
) {
  const isLoss = representativePrice > selectedClose;
  return isLoss
    ? {
        main: CHART_CYQ_LOSS_MAIN_COLOR,
        retail: CHART_CYQ_LOSS_RETAIL_COLOR,
      }
    : {
        main: CHART_CYQ_PROFIT_MAIN_COLOR,
        retail: CHART_CYQ_PROFIT_RETAIL_COLOR,
      };
}

function buildDetailTooltipRows(
  panel: DetailKlinePanel,
  item: DetailKlineRow | null,
): TooltipSection[] {
  if (!item) {
    return [];
  }

  const tooltipRows = getPanelTooltips(panel)
    .map((tooltip) => ({
      label: formatTooltipLabel(tooltip),
      value: formatTooltipValue(item, tooltip),
    }))
    .filter((row) => row.value !== "--");
  const shownLabels = new Set(tooltipRows.map((row) => row.label));
  const drawingRows = buildPanelDrawingTooltipRows(panel, item).filter(
    (row) => !shownLabels.has(row.label),
  );

  const sections: TooltipSection[] = [];
  if (tooltipRows.length > 0) {
    sections.push({
      key: `${panel.key}-tooltip`,
      rows: tooltipRows,
    });
  }
  if (drawingRows.length > 0) {
    sections.push({
      key: `${panel.key}-drawing`,
      variant: isMainChartPanel(panel) ? "ohlc" : "default",
      rows: drawingRows,
    });
  }

  return sections;
}

function buildPanelDrawingTooltipRows(
  panel: DetailKlinePanel,
  item: DetailKlineRow,
): FieldRow[] {
  const rows: FieldRow[] = [];
  if (isMainChartPanel(panel)) {
    rows.push(
      { label: "C", value: formatFieldValue(item.close) },
      { label: "O", value: formatFieldValue(item.open) },
      { label: "H", value: formatFieldValue(item.high) },
      { label: "L", value: formatFieldValue(item.low) },
    );
  }

  for (const series of getPanelSeries(panel)) {
    rows.push({
      label: formatSeriesLabel(series.key, series),
      value: formatFieldValue(item[series.key]),
    });
    if (
      series.key === "vol" &&
      item.is_realtime &&
      typeof item.virtual_vol === "number" &&
      Number.isFinite(item.virtual_vol) &&
      item.virtual_vol > 0
    ) {
      rows.push({
        label: "虚拟量",
        value: formatFieldValue(item.virtual_vol),
      });
    }
  }

  return rows.filter((row) => row.value !== "--");
}

function buildIntervalStatsSections(
  items: DetailKlineRow[],
  intervalSelection: ResolvedIntervalRestore | null,
): TooltipSection[] {
  if (!intervalSelection) {
    return [];
  }

  const selectedItems = items.slice(
    intervalSelection.startAbsoluteIndex,
    intervalSelection.endAbsoluteIndex + 1,
  );
  if (selectedItems.length === 0) {
    return [];
  }

  const startClose = getNumericField(selectedItems[0] ?? null, "close");
  const endClose = getNumericField(
    selectedItems[selectedItems.length - 1] ?? null,
    "close",
  );
  const changeAmount =
    startClose !== null && endClose !== null ? endClose - startClose : null;
  const changePct =
    startClose !== null && startClose !== 0 && endClose !== null
      ? ((endClose - startClose) / startClose) * 100
      : null;

  let maxHigh: number | null = null;
  let minLow: number | null = null;
  let totalTurnover = 0;
  let hasTurnover = false;
  selectedItems.forEach((item) => {
    const high = getNumericField(item, "high");
    const low = getNumericField(item, "low");
    const turnover = findTurnoverNumber(item);
    if (high !== null) {
      maxHigh = maxHigh === null ? high : Math.max(maxHigh, high);
    }
    if (low !== null) {
      minLow = minLow === null ? low : Math.min(minLow, low);
    }
    if (turnover !== null) {
      totalTurnover += turnover;
      hasTurnover = true;
    }
  });

  const amplitude =
    maxHigh !== null && minLow !== null && minLow !== 0
      ? ((maxHigh - minLow) / minLow) * 100
      : null;

  return [
    {
      key: "interval-summary",
      rows: [
        { label: "K线数", value: String(selectedItems.length) },
        {
          label: "涨跌额",
          value:
            changeAmount === null
              ? "--"
              : formatSignedNumber(changeAmount) || "--",
        },
        { label: "涨跌幅", value: formatPercentValue(changePct) },
        {
          label: "总计换手",
          value: hasTurnover ? `${totalTurnover.toFixed(2)}%` : "--",
        },
        { label: "区间最高", value: formatFieldValue(maxHigh) },
        { label: "区间最低", value: formatFieldValue(minLow) },
        { label: "振幅", value: formatPercentValue(amplitude) },
      ],
    },
  ];
}

function buildDefaultPanels() {
  return [
    {
      key: "price",
      label: "主K",
      role: "main",
      kind: "candles",
      series: [],
      tooltips: [
        {
          key: "change_pct",
          label: "涨幅",
          value_key: "__tooltip_price_change_pct",
          format: "percent",
        },
        {
          key: "turnover",
          label: "换手",
          value_key: "__tooltip_price_turnover",
          format: "percent",
        },
        {
          key: "close",
          label: "C",
          value_key: "__tooltip_price_close",
          format: "number",
        },
        {
          key: "open",
          label: "O",
          value_key: "__tooltip_price_open",
          format: "number",
        },
        {
          key: "high",
          label: "H",
          value_key: "__tooltip_price_high",
          format: "number",
        },
        {
          key: "low",
          label: "L",
          value_key: "__tooltip_price_low",
          format: "number",
        },
      ],
    },
  ] satisfies DetailKlinePanel[];
}

function buildChartPanelHeights(
  panels: DetailKlinePanel[],
  mainPanelHeight: number,
  indicatorPanelBaseHeight: number,
) {
  if (panels.length === 0) {
    return [mainPanelHeight];
  }

  const matchedMainPanelIndex = panels.findIndex((panel) =>
    isMainChartPanel(panel),
  );
  const mainPanelIndex = matchedMainPanelIndex >= 0 ? matchedMainPanelIndex : 0;

  return panels.map((_, index) => {
    if (index === mainPanelIndex) {
      return mainPanelHeight;
    }

    return indicatorPanelBaseHeight;
  });
}

function isFiniteNumber(value: unknown): value is number {
  return typeof value === "number" && Number.isFinite(value);
}

function getNumericField(row: DetailKlineRow, key: string) {
  const value = row[key];
  return isFiniteNumber(value) ? value : null;
}

function buildDomain(values: number[], includeZero = false) {
  if (values.length === 0) {
    return null;
  }

  let min = Math.min(...values);
  let max = Math.max(...values);

  if (includeZero) {
    min = Math.min(min, 0);
    max = Math.max(max, 0);
  }

  if (min === max) {
    const padding = Math.max(Math.abs(min) * 0.08, 1);
    return { min: min - padding, max: max + padding };
  }

  const span = max - min;
  const paddingTop = span * 0.08;
  const paddingBottom = includeZero && min >= 0 ? 0 : span * 0.08;

  return {
    min: min - paddingBottom,
    max: max + paddingTop,
  };
}

function buildSeriesDomain(
  items: DetailKlineRow[],
  keys: readonly string[],
  extraValues: readonly number[] = [],
) {
  let min = Math.min(...extraValues);
  let max = Math.max(...extraValues);
  for (const row of items) {
    for (const key of keys) {
      const value = getNumericField(row, key);
      if (value !== null) {
        min = Math.min(min, value);
        max = Math.max(max, value);
      }
    }
  }
  return min <= max ? buildDomain([min, max]) : null;
}

function formatAxisValue(value: number) {
  const abs = Math.abs(value);
  if (abs >= 100000000) {
    return `${(value / 100000000).toFixed(1)}亿`;
  }
  if (abs >= 10000) {
    return `${(value / 10000).toFixed(abs >= 1000000 ? 0 : 1)}万`;
  }
  if (Math.abs(value - Math.round(value)) < 1e-6) {
    return Math.round(value).toString();
  }
  if (abs >= 100) {
    return value.toFixed(0);
  }
  if (abs >= 1) {
    return value.toFixed(2);
  }
  return value.toFixed(3);
}

function formatTradeDateLabel(
  value: string,
  yearFormat: "full" | "short" | "auto",
) {
  if (/^\d{8}$/.test(value)) {
    const month = value.slice(4, 6);
    const day = value.slice(6, 8);
    if (yearFormat === "full") return `${value.slice(0, 4)}-${month}-${day}`;
    return yearFormat === "short" || month === "01"
      ? `${value.slice(2, 4)}-${month}-${day}`
      : `${month}-${day}`;
  }
  return value;
}

function getCenteredPercentStep(min: number, max: number) {
  const midpoint = (min + max) / 2;
  return Math.max(Math.abs(midpoint), (max - min) / 2, 1) * 0.1;
}

function buildCenteredPercentGrid(min: number, max: number) {
  const midpoint = (min + max) / 2;
  const step = getCenteredPercentStep(min, max);
  const values = new Set<number>();
  const epsilon = step * 0.1;

  values.add(Number(midpoint.toFixed(6)));

  for (let value = midpoint + step; value <= max + epsilon; value += step) {
    values.add(Number(value.toFixed(6)));
  }

  for (let value = midpoint - step; value >= min - epsilon; value -= step) {
    values.add(Number(value.toFixed(6)));
  }

  return [...values]
    .filter((value) => value >= min - epsilon && value <= max + epsilon)
    .sort((left, right) => right - left);
}

function buildNiceAxisGrid(min: number, max: number, targetTickCount = 7) {
  if (!Number.isFinite(min) || !Number.isFinite(max) || max <= min) {
    return [];
  }

  const span = max - min;
  const rawStep = span / Math.max(targetTickCount - 1, 1);
  const magnitude = 10 ** Math.floor(Math.log10(Math.max(rawStep, 1e-6)));
  const candidateSteps = Array.from(
    new Set(
      [1, 2, 2.5, 5, 10]
        .flatMap((factor) => [factor * magnitude, factor * magnitude * 0.1])
        .filter((step) => Number.isFinite(step) && step > 0),
    ),
  ).sort((left, right) => left - right);

  let bestValues: number[] = [];
  let bestScore = Number.POSITIVE_INFINITY;

  for (const step of candidateSteps) {
    const epsilon = step * 1e-6;
    const start = Math.ceil((min - epsilon) / step) * step;
    const end = Math.floor((max + epsilon) / step) * step;
    if (end < start) {
      continue;
    }

    const values: number[] = [];
    for (let value = end; value >= start - epsilon; value -= step) {
      values.push(Number(value.toFixed(8)));
    }

    if (values.length === 0) {
      continue;
    }

    const score =
      Math.abs(values.length - targetTickCount) +
      (values.length < 4 ? 2 : 0) +
      step / Math.max(span, 1);
    if (score < bestScore) {
      bestScore = score;
      bestValues = values;
    }
  }

  return bestValues;
}

function buildAxisLabelValues(
  values: number[],
  kind: DetailKlinePanel["kind"],
) {
  if (values.length <= 5 || kind === "candles") {
    return values;
  }

  const keep = new Set<number>();
  const midpointIndex = Math.floor(values.length / 2);
  const step = Math.max(Math.ceil(values.length / 5), 2);

  values.forEach((value, index) => {
    if (
      index === 0 ||
      index === values.length - 1 ||
      index === midpointIndex ||
      index % step === 0
    ) {
      keep.add(value);
    }
  });

  return values.filter((value) => keep.has(value));
}

function buildDateTickIndices(count: number, maxTicks = CHART_DATE_TICK_COUNT) {
  if (count <= 0) {
    return [];
  }

  const ticks = new Set<number>([0, count - 1]);
  const visibleCount = Math.min(maxTicks, count);

  if (visibleCount > 2) {
    const step = (count - 1) / (visibleCount - 1);
    for (let index = 1; index < visibleCount - 1; index += 1) {
      ticks.add(Math.round(index * step));
    }
  }

  return [...ticks].sort((left, right) => left - right);
}

function getChartKlinePlotWidth(reserveCyqPanelWidth: boolean) {
  const plotWidth =
    CHART_VIEWBOX_WIDTH - CHART_MARGIN.left - CHART_MARGIN.right;
  const chipPanelWidth = reserveCyqPanelWidth
    ? plotWidth * CHART_CYQ_PANEL_WIDTH_RATIO
    : 0;

  return Math.max(
    plotWidth -
      chipPanelWidth -
      (reserveCyqPanelWidth ? CHART_CYQ_PANEL_GAP : 0),
    1,
  );
}

function getChartKlinePlotRight(reserveCyqPanelWidth: boolean) {
  return CHART_MARGIN.left + getChartKlinePlotWidth(reserveCyqPanelWidth);
}

function getChartItemX(
  itemIndex: number,
  itemCount: number,
  layoutSlotCount: number,
  reserveCyqPanelWidth: boolean,
) {
  const resolvedLayoutSlotCount = Math.max(layoutSlotCount, itemCount);
  const klinePlotWidth = getChartKlinePlotWidth(reserveCyqPanelWidth);
  const step =
    resolvedLayoutSlotCount > 0
      ? klinePlotWidth / resolvedLayoutSlotCount
      : klinePlotWidth;
  const leadingSlotCount = Math.max(resolvedLayoutSlotCount - itemCount, 0);

  return CHART_MARGIN.left + step * (leadingSlotCount + itemIndex) + step / 2;
}

function renderChartSeriesLine(
  items: DetailKlineRow[],
  series: DetailChartSeries,
  seriesIndex: number,
  xAt: (index: number) => number,
  yAt: (value: number) => number,
  variant: "main" | "indicator",
) {
  const commands: string[] = [];
  let continuesLine = false;

  items.forEach((row, index) => {
    const value = getNumericField(row, series.key);
    if (value === null) {
      continuesLine = false;
      return;
    }

    commands.push(
      `${continuesLine ? "L" : "M"} ${xAt(index).toFixed(2)} ${yAt(value).toFixed(2)}`,
    );
    continuesLine = true;
  });

  return commands.length === 0 ? null : (
    <path
      key={series.key}
      className={`details-chart-line-path details-chart-line-path-${variant}`}
      d={commands.join(" ")}
      stroke={getSeriesColor(seriesIndex, series)}
      strokeWidth={getSeriesLineWidth(series)}
      opacity={getSeriesOpacity(series)}
    />
  );
}

function buildRoundedBarPath(
  x: number,
  y: number,
  width: number,
  height: number,
  radius: number,
) {
  const rx = Math.min(radius, width / 2);
  const ry = Math.min(radius, height / 2);
  const right = x + width;
  const bottom = y + height;
  return [
    `M ${x + rx} ${y} H ${right - rx}`,
    `A ${rx} ${ry} 0 0 1 ${right} ${y + ry} V ${bottom - ry}`,
    `A ${rx} ${ry} 0 0 1 ${right - rx} ${bottom} H ${x + rx}`,
    `A ${rx} ${ry} 0 0 1 ${x} ${bottom - ry} V ${y + ry}`,
    `A ${rx} ${ry} 0 0 1 ${x + rx} ${y} Z`,
  ].join(" ");
}

function appendChartPath(
  paths: Map<string, string[]>,
  color: string,
  path: string,
) {
  const colorPaths = paths.get(color);
  if (colorPaths) {
    colorPaths.push(path);
  } else {
    paths.set(color, [path]);
  }
}

function renderChartPaths(
  paths: Map<string, string[]>,
  className: string,
  paint: "wick" | "body" | "bar",
) {
  return Array.from(paths, ([color, commands]) => (
    <path
      key={`${paint}:${color}`}
      className={className}
      d={commands.join(" ")}
      fill={paint === "wick" ? "none" : color}
      stroke={paint === "bar" ? undefined : color}
    />
  ));
}

function clampNumber(value: number, min: number, max: number) {
  if (max < min) {
    return min;
  }
  return Math.min(Math.max(value, min), max);
}

function resolveVisibleIndexFromChartX(
  chartXPercent: number,
  itemCount: number,
  layoutSlotCount = itemCount,
  reserveCyqPanelWidth = false,
) {
  if (itemCount <= 0 || layoutSlotCount <= 0) {
    return null;
  }

  const plotStartPercent = (CHART_MARGIN.left / CHART_VIEWBOX_WIDTH) * 100;
  const plotEndPercent =
    (getChartKlinePlotRight(reserveCyqPanelWidth) / CHART_VIEWBOX_WIDTH) * 100;
  const plotXPercent = clampNumber(
    (chartXPercent - plotStartPercent) / (plotEndPercent - plotStartPercent),
    0,
    0.999999,
  );
  const leadingSlotCount = Math.max(layoutSlotCount - itemCount, 0);
  const slotIndex = clampNumber(
    Math.floor(plotXPercent * layoutSlotCount),
    0,
    layoutSlotCount - 1,
  );
  const visibleIndex = slotIndex - leadingSlotCount;

  if (visibleIndex < 0 || visibleIndex >= itemCount) {
    return null;
  }

  return visibleIndex;
}

function buildChartPointerSnapshot(
  viewport: HTMLDivElement,
  clientX: number,
  clientY: number,
  itemCount: number,
  layoutSlotCount = itemCount,
  reserveCyqPanelWidth = false,
): ChartPointerSnapshot | null {
  if (itemCount <= 0 || layoutSlotCount <= 0) {
    return null;
  }

  const svgRect = getChartViewportContentRect(viewport);
  if (svgRect.width <= 0 || svgRect.height <= 0) {
    return null;
  }

  const chartXPercent = clampNumber(
    ((clientX - svgRect.left) / svgRect.width) * 100,
    0,
    99.9999,
  );
  const chartYPercent = clampNumber(
    ((clientY - svgRect.top) / svgRect.height) * 100,
    CHART_CURSOR_Y_MIN,
    CHART_CURSOR_Y_MAX,
  );
  const visibleIndex = resolveVisibleIndexFromChartX(
    chartXPercent,
    itemCount,
    layoutSlotCount,
    reserveCyqPanelWidth,
  );

  if (visibleIndex === null) {
    return null;
  }

  return {
    cursorYPercent: chartYPercent,
    visibleIndex,
  };
}

function detectChartIntervalDragTarget(
  viewport: HTMLDivElement,
  clientX: number,
  startVisibleIndex: number | undefined,
  endVisibleIndex: number | undefined,
  itemCount: number,
  layoutSlotCount: number,
  reserveCyqPanelWidth: boolean,
): ChartIntervalDragTarget | null {
  if (startVisibleIndex === undefined || endVisibleIndex === undefined) {
    return null;
  }

  const klinePlotWidth = getChartKlinePlotWidth(reserveCyqPanelWidth);
  const step =
    layoutSlotCount > 0 ? klinePlotWidth / layoutSlotCount : klinePlotWidth;
  const xAt = (itemIndex: number) =>
    getChartItemX(itemIndex, itemCount, layoutSlotCount, reserveCyqPanelWidth);
  const bounds = buildIntervalSelectionBounds(
    startVisibleIndex,
    endVisibleIndex,
    xAt,
    step,
    true,
  );
  if (!bounds) {
    return null;
  }

  const rect = getChartViewportContentRect(viewport);
  if (rect.width <= 0) {
    return null;
  }

  const leftClientX = rect.left + (bounds.leftPercent / 100) * rect.width;
  const rightClientX =
    rect.left + ((bounds.leftPercent + bounds.widthPercent) / 100) * rect.width;
  const leftDistance = Math.abs(clientX - leftClientX);
  const rightDistance = Math.abs(clientX - rightClientX);
  const edgeHitSlop =
    CHART_INTERVAL_EDGE_HIT_SLOP_PX *
    (startVisibleIndex === endVisibleIndex ? 1.5 : 1);

  if (leftDistance <= edgeHitSlop && rightDistance <= edgeHitSlop) {
    return clientX <= (leftClientX + rightClientX) / 2 ? "start" : "end";
  }

  if (leftDistance <= edgeHitSlop) {
    return "start";
  }

  if (rightDistance <= edgeHitSlop) {
    return "end";
  }

  if (clientX >= leftClientX && clientX <= rightClientX) {
    return "move";
  }

  return null;
}

function isPointerNearChartFocus(
  viewport: HTMLDivElement,
  clientX: number,
  visibleIndex: number | undefined,
  itemCount: number,
  layoutSlotCount: number,
  reserveCyqPanelWidth: boolean,
) {
  if (visibleIndex === undefined) return false;

  const rect = getChartViewportContentRect(viewport);
  if (rect.width <= 0 || rect.height <= 0) {
    return false;
  }

  const focusX = getChartItemX(
    visibleIndex,
    itemCount,
    layoutSlotCount,
    reserveCyqPanelWidth,
  );
  const focusClientX = rect.left + (rect.width * focusX) / CHART_VIEWBOX_WIDTH;
  return Math.abs(clientX - focusClientX) <= CHART_TOUCH_FOCUS_HIT_SLOP;
}

function buildBrickBodies(
  items: DetailKlineRow[],
  key: string,
  initialPrevious: number | null = null,
) {
  const bodies: Array<{
    trade_date: string;
    item_index: number;
    open: number;
    close: number;
    high: number;
    low: number;
  }> = [];
  let previous: number | null = initialPrevious;

  items.forEach((row, itemIndex) => {
    const current = getNumericField(row, key);
    if (current === null) {
      previous = null;
      return;
    }

    if (previous === null) {
      previous = current;
      return;
    }

    const open = previous;
    const close = current;
    bodies.push({
      trade_date: row.trade_date,
      item_index: itemIndex,
      open,
      close,
      high: Math.max(open, close),
      low: Math.min(open, close),
    });
    previous = current;
  });

  return bodies;
}

function buildChartExtremaOverlayPoints(
  items: DetailKlineRow[],
  xAt: (itemIndex: number) => number,
  yAt: (value: number) => number,
): ChartExtremaOverlayPoint[] {
  let highPoint: {
    itemIndex: number;
    value: number;
    tradeDate: string;
  } | null = null;
  let lowPoint: { itemIndex: number; value: number; tradeDate: string } | null =
    null;

  for (const [itemIndex, row] of items.entries()) {
    const high = getNumericField(row, "high");
    const low = getNumericField(row, "low");

    if (high !== null && (highPoint === null || high > highPoint.value)) {
      highPoint = {
        itemIndex,
        value: high,
        tradeDate: row.trade_date,
      };
    }

    if (low !== null && (lowPoint === null || low < lowPoint.value)) {
      lowPoint = {
        itemIndex,
        value: low,
        tradeDate: row.trade_date,
      };
    }
  }

  const extrema: Array<{
    kind: "high" | "low";
    point: { itemIndex: number; value: number; tradeDate: string };
    prominence: number;
  }> = [];
  if (highPoint) {
    extrema.push({ kind: "high", point: highPoint, prominence: Infinity });
  }
  if (lowPoint) {
    extrema.push({ kind: "low", point: lowPoint, prominence: Infinity });
  }

  if (highPoint && lowPoint && highPoint.value > lowPoint.value) {
    const radius = Math.max(2, Math.ceil(items.length / 12));
    const minimumProminence = (highPoint.value - lowPoint.value) * 0.12;
    for (
      let itemIndex = radius;
      itemIndex < items.length - radius;
      itemIndex++
    ) {
      for (const kind of ["high", "low"] as const) {
        const value = getNumericField(items[itemIndex], kind);
        if (value === null) continue;
        let isExtremum = true;
        let leftReversal = 0;
        let rightReversal = 0;
        for (let offset = -radius; offset <= radius; offset++) {
          if (offset === 0) continue;
          const neighbor = getNumericField(items[itemIndex + offset], kind);
          if (neighbor === null) {
            isExtremum = false;
            break;
          }
          // Equal-price plateaus keep only their first candidate.
          const reversal =
            kind === "high" ? value - neighbor : neighbor - value;
          if (reversal < 0 || (reversal === 0 && offset < 0)) {
            isExtremum = false;
            break;
          }
        }
        if (!isExtremum) continue;
        // Measure the whole slope, so broad, shallow turns are not lost.
        // Stop at a more extreme price rather than borrowing another wave's move.
        for (const direction of [-1, 1]) {
          let reversal = 0;
          for (
            let index = itemIndex + direction;
            index >= 0 && index < items.length;
            index += direction
          ) {
            const neighbor = getNumericField(items[index], kind);
            if (neighbor === null) break;
            const distance =
              kind === "high" ? value - neighbor : neighbor - value;
            if (distance < 0) break;
            reversal = Math.max(reversal, distance);
          }
          if (direction < 0) leftReversal = reversal;
          else rightReversal = reversal;
        }
        if (Math.min(leftReversal, rightReversal) >= minimumProminence) {
          extrema.push({
            kind,
            point: { itemIndex, value, tradeDate: items[itemIndex].trade_date },
            prominence: Math.min(leftReversal, rightReversal),
          });
        }
      }
    }
  }

  extrema.sort((a, b) => b.prominence - a.prominence);
  const selected: typeof extrema = [];
  for (const item of extrema) {
    if (
      selected.some(
        (other) =>
          (other.kind === item.kind &&
            other.point.itemIndex === item.point.itemIndex) ||
          (item.prominence !== Infinity &&
            (Math.abs(xAt(other.point.itemIndex) - xAt(item.point.itemIndex)) <
              140 ||
              (Math.abs(
                xAt(other.point.itemIndex) - xAt(item.point.itemIndex),
              ) < 220 &&
                Math.abs(yAt(other.point.value) - yAt(item.point.value)) <
                  24))),
      )
    )
      continue;
    selected.push(item);
    if (selected.length >= 6) break;
  }

  return selected.map((item) => {
    const x = xAt(item.point.itemIndex);
    const y = yAt(item.point.value);
    return {
      key: `${item.kind}-${item.point.tradeDate}`,
      kind: item.kind,
      leftPercent: (x / CHART_VIEWBOX_WIDTH) * 100,
      topPercent: (y / CHART_VIEWBOX_HEIGHT) * 100,
      side: x < CHART_VIEWBOX_WIDTH / 2 ? "right" : "left",
      valueText: formatNumber(item.point.value),
    };
  });
}

function renderChartExtremaOverlayPoint(point: ChartExtremaOverlayPoint) {
  return (
    <span
      className={[
        "details-chart-extrema",
        `details-chart-extrema-${point.kind}`,
        `details-chart-extrema-${point.side}`,
      ].join(" ")}
      key={point.key}
      style={{
        left: `${point.leftPercent}%`,
        top: `${point.topPercent}%`,
      }}
    >
      <span>{point.valueText}</span>
    </span>
  );
}

const DetailChartStaticSvg = memo(function DetailChartStaticSvg({
  panelKey,
  domain,
  gridValues,
  plotHeight,
  klinePlotRight,
  dateTickIndices,
  items,
  xAt,
  annotationLines,
  referenceVisibleIndex,
  zeroY,
  svgContent,
}: {
  panelKey: string;
  domain: { min: number; max: number };
  gridValues: number[];
  plotHeight: number;
  klinePlotRight: number;
  dateTickIndices: number[];
  items: DetailKlineRow[];
  xAt: (index: number) => number;
  annotationLines: DetailAnnotationRenderData["lines"];
  referenceVisibleIndex: number;
  zeroY: number | null;
  svgContent: ReactNode;
}) {
  return (
    <g className="details-chart-static-layer">
      {gridValues.map((value) => {
        const y =
          CHART_MARGIN.top +
          ((domain.max - value) / (domain.max - domain.min)) * plotHeight;

        return (
          <g key={`${panelKey}-tick-${value}`}>
            <line
              className="details-chart-grid-line"
              x1={CHART_MARGIN.left}
              y1={y}
              x2={klinePlotRight}
              y2={y}
            />
          </g>
        );
      })}

      {dateTickIndices.map((itemIndex) => (
        <line
          className="details-chart-vertical-line"
          key={`${panelKey}-guide-${items[itemIndex]?.trade_date ?? itemIndex}`}
          x1={xAt(itemIndex)}
          y1={CHART_MARGIN.top}
          x2={xAt(itemIndex)}
          y2={CHART_VIEWBOX_HEIGHT - CHART_MARGIN.bottom}
        />
      ))}

      {renderDetailAnnotationSvgLines(
        annotationLines,
        CHART_MARGIN.top,
        CHART_VIEWBOX_HEIGHT - CHART_MARGIN.bottom,
      )}

      {referenceVisibleIndex >= 0 ? (
        <line
          className="details-chart-reference-line"
          x1={xAt(referenceVisibleIndex)}
          y1={CHART_MARGIN.top}
          x2={xAt(referenceVisibleIndex)}
          y2={CHART_VIEWBOX_HEIGHT - CHART_MARGIN.bottom}
        />
      ) : null}

      {zeroY !== null ? (
        <line
          className="details-chart-zero-line"
          x1={CHART_MARGIN.left}
          y1={zeroY}
          x2={klinePlotRight}
          y2={zeroY}
        />
      ) : null}

      {svgContent}
    </g>
  );
});

const DetailChartFocusOverlay = memo(function DetailChartFocusOverlay({
  focusXPercent,
  cursorYPercent,
  pinned,
  dateLabel,
  showDateOnly,
  tooltipSections,
}: {
  focusXPercent: number | null;
  cursorYPercent: number | null;
  pinned: boolean;
  dateLabel: string | undefined;
  showDateOnly: boolean;
  tooltipSections: TooltipSection[];
}) {
  const tooltipHorizontalClass =
    (focusXPercent ?? 0) > CHART_TOOLTIP_LEFT_THRESHOLD
      ? "details-chart-tooltip-left"
      : "details-chart-tooltip-right";
  return (
    <div className="details-chart-overlay-layer" aria-hidden="true">
      {focusXPercent !== null ? (
        <div
          className="details-chart-crosshair-vertical"
          style={{ left: `${focusXPercent}%` }}
        />
      ) : null}

      {cursorYPercent !== null ? (
        <>
          <div
            className="details-chart-crosshair-horizontal"
            style={{ top: `${cursorYPercent}%` }}
          />
          {dateLabel && (showDateOnly || tooltipSections.length > 0) ? (
            <div
              className={[
                "details-chart-tooltip",
                tooltipHorizontalClass,
                pinned ? "details-chart-tooltip-pinned" : "",
              ]
                .filter(Boolean)
                .join(" ")}
              style={{
                left: `${focusXPercent}%`,
                top: `${cursorYPercent}%`,
              }}
            >
              <div className="details-chart-tooltip-head">
                <strong>{dateLabel}</strong>
              </div>
              {tooltipSections.length > 0 ? (
                <div className="details-chart-tooltip-body">
                  {tooltipSections.map((section) => (
                    <div
                      className={[
                        "details-chart-tooltip-grid",
                        section.variant === "ohlc"
                          ? "details-chart-tooltip-grid-ohlc"
                          : "",
                      ]
                        .filter(Boolean)
                        .join(" ")}
                      key={section.key}
                    >
                      {section.rows.map((row) => (
                        <div
                          className="details-chart-tooltip-row"
                          key={`${section.key}-${row.label}`}
                        >
                          <span>{row.label}</span>
                          <strong>{row.value}</strong>
                        </div>
                      ))}
                    </div>
                  ))}
                </div>
              ) : null}
            </div>
          ) : null}
        </>
      ) : null}
    </div>
  );
});

const DetailChartPanelHeader = memo(function DetailChartPanelHeader({
  panel,
  headerSeries,
  seriesKeys,
  headerRuntimeRow,
  showCyqHeader,
  selectedCyqSnapshot,
}: {
  panel: DetailKlinePanel;
  headerSeries: DetailChartSeries[];
  seriesKeys: string[];
  headerRuntimeRow: DetailKlineRow | null;
  showCyqHeader?: boolean;
  selectedCyqSnapshot?: DetailCyqSnapshot | null;
}) {
  const mainKnownTotal =
    typeof selectedCyqSnapshot?.main_known_total === "number" &&
    Number.isFinite(selectedCyqSnapshot.main_known_total)
      ? selectedCyqSnapshot.main_known_total
      : null;
  const mainAvgCost =
    typeof selectedCyqSnapshot?.main_avg_cost === "number" &&
    Number.isFinite(selectedCyqSnapshot.main_avg_cost) &&
    selectedCyqSnapshot.main_avg_cost > 0
      ? selectedCyqSnapshot.main_avg_cost
      : null;
  return (
    <header className="details-chart-panel-head">
      <div className="details-chart-panel-head-main">
        <strong>{panel.label}</strong>
        {showCyqHeader ? (
          <div className="details-chart-panel-head-series">
            <span className="details-chart-panel-head-series-tag details-chart-cyq-head-tag is-main-known">
              <span className="details-chart-panel-head-series-label">
                主力占比(已知量)
              </span>
              <strong className="details-chart-panel-head-series-value">
                {mainKnownTotal !== null ? `${mainKnownTotal.toFixed(1)}%` : "--"}
              </strong>
            </span>
            <span className="details-chart-panel-head-series-tag details-chart-cyq-head-tag is-main-cost">
              <span className="details-chart-panel-head-series-label">
                主力成本
              </span>
              <strong className="details-chart-panel-head-series-value">
                {mainAvgCost !== null ? formatNumber(mainAvgCost) : "--"}
              </strong>
            </span>
          </div>
        ) : headerSeries.length > 0 ? (
          <div className="details-chart-panel-head-series">
            {headerSeries.map((series, seriesIndex) => (
              <span
                className="details-chart-panel-head-series-tag"
                key={`${panel.key}-${series.key}`}
                style={{ color: getSeriesColor(seriesIndex, series) }}
              >
                <span className="details-chart-panel-head-series-label">
                  {formatSeriesLabel(series.key, series)}
                </span>
                <strong className="details-chart-panel-head-series-value">
                  {buildSeriesRuntimeValue(headerRuntimeRow, series)}
                </strong>
              </span>
            ))}
            {headerSeries.some((series) => series.key === "vol") &&
            headerRuntimeRow?.is_realtime &&
            typeof headerRuntimeRow.virtual_vol === "number" &&
            Number.isFinite(headerRuntimeRow.virtual_vol) &&
            headerRuntimeRow.virtual_vol > 0 ? (
              <span
                className="details-chart-panel-head-series-tag details-chart-virtual-vol-tag"
                key={`${panel.key}-virtual_vol`}
                style={{
                  color: getRealtimeSeriesColor(
                    headerRuntimeRow,
                    CANDLE_REALTIME_UP_COLOR,
                  ),
                }}
              >
                <span className="details-chart-panel-head-series-label">
                  虚拟量
                </span>
                <strong className="details-chart-panel-head-series-value">
                  {formatFieldValue(headerRuntimeRow.virtual_vol)}
                </strong>
              </span>
            ) : null}
          </div>
        ) : (
          <small>{seriesKeys.length > 0 ? seriesKeys.join(" / ") : "--"}</small>
        )}
      </div>
      <span>{showCyqHeader ? "筹码" : resolveChartPanelRenderKind(panel)}</span>
    </header>
  );
});

function DetailChartPanel({
  panel,
  items,
  priceContextExtrema,
  index,
  watermarkName,
  watermarkCode,
  watermarkConcept,
  chartPeriodNotice,
  chartFocus,
  effectiveVisibleStart,
  dailyItems,
  dailyToBar,
  barRanges,
  aggregatedBarCloseDates,
  previousRow,
  layoutSlotCount,
  chartPeriod,
  referenceTradeDate,
  annotationLayers,
  onChartPointerDown,
  onChartPointerMove,
  onChartPointerUp,
  onChartPointerLeave,
  onChartPointerCancel,
  onChartDoubleClick,
  isCyqPanelVisible,
  selectedCyqSnapshot,
  cyqCostSeries,
  cyqScaleMaxChip,
  reserveCyqPanelWidthForAllPanels,
  cyqHolderView,
  cyqStatusText,
  chipToggleButton,
  chartIntervalSelection,
  chartIntervalDraftSelection,
  chartIntervalPanelOpen,
  intervalStatsSections,
  onCloseChartIntervalPanel,
}: {
  panel: DetailKlinePanel;
  items: DetailKlineRow[];
  priceContextExtrema: readonly number[];
  index: number;
  watermarkName: string;
  watermarkCode: string;
  watermarkConcept: string;
  chartPeriodNotice: ChartPeriod | null;
  chartFocus: ChartFocus | null;
  effectiveVisibleStart: number;
  dailyItems: DetailKlineRow[];
  dailyToBar: number[];
  barRanges: { start: number; end: number }[];
  aggregatedBarCloseDates: ReadonlySet<string> | null;
  previousRow: DetailKlineRow | undefined;
  layoutSlotCount: number;
  chartPeriod: ChartPeriod;
  referenceTradeDate: string | null;
  annotationLayers: readonly DetailAnnotationLayer[];
  onChartPointerDown: (
    panelKey: string,
    event: ReactPointerEvent<HTMLDivElement>,
  ) => void;
  onChartPointerMove: (
    panelKey: string,
    event: ReactPointerEvent<HTMLDivElement>,
  ) => void;
  onChartPointerUp: (
    panelKey: string,
    event: ReactPointerEvent<HTMLDivElement>,
  ) => void;
  onChartPointerLeave: (
    panelKey: string,
    event: ReactPointerEvent<HTMLDivElement>,
  ) => void;
  onChartPointerCancel: (
    panelKey: string,
    event: ReactPointerEvent<HTMLDivElement>,
  ) => void;
  onChartDoubleClick: (
    panelKey: string,
    event: ReactMouseEvent<HTMLDivElement>,
  ) => void;
  isCyqPanelVisible: boolean;
  selectedCyqSnapshot: DetailCyqSnapshot | null;
  cyqCostSeries: readonly DetailCyqCostPoint[];
  cyqScaleMaxChip: number;
  reserveCyqPanelWidthForAllPanels: boolean;
  cyqHolderView: DetailCyqHolderView;
  cyqStatusText: string;
  chipToggleButton: ReactNode;
  chartIntervalSelection: ResolvedIntervalRestore | null;
  chartIntervalDraftSelection: ResolvedIntervalRestore | null;
  chartIntervalPanelOpen: boolean;
  intervalStatsSections: TooltipSection[];
  onCloseChartIntervalPanel: () => void;
}) {
  const {
    kind,
    isMainPanel,
    headerSeries,
    seriesKeys,
    showCyqPanel,
    klinePlotRight,
    chipPanelLeft,
    chipPanelRight,
    plotHeight,
    step,
    xAt,
    domain,
    zeroY,
    svgContent,
    annotationRenderData,
    dateTickIndices,
    gridValues,
    staticOverlayContent,
  } = useMemo(() => {
    const kind = resolveChartPanelRenderKind(panel);
    const isMainPanel = isMainChartPanel(panel);
    const panelSeries = getPanelSeries(panel);
    const seriesKeys = panelSeries.map((series) => series.key);
    const reserveCyqPanelWidth = reserveCyqPanelWidthForAllPanels;
    const showCyqPanel =
      isInteractivePricePanel(panel) &&
      isCyqPanelVisible &&
      reserveCyqPanelWidthForAllPanels;
    const candleOverlaySeries =
      kind === "candles" && !showCyqPanel ? panelSeries : [];
    const candleOverlayKeys = candleOverlaySeries.map((series) => series.key);
    const headerSeries = kind === "candles" ? candleOverlaySeries : panelSeries;
    const klinePlotWidth = getChartKlinePlotWidth(reserveCyqPanelWidth);
    const plotRight = CHART_VIEWBOX_WIDTH - CHART_MARGIN.right;
    const klinePlotRight = getChartKlinePlotRight(reserveCyqPanelWidth);
    const chipPanelLeft =
      klinePlotRight + (reserveCyqPanelWidth ? CHART_CYQ_PANEL_GAP : 0);
    const chipPanelRight = plotRight;
    const plotHeight =
      CHART_VIEWBOX_HEIGHT - CHART_MARGIN.top - CHART_MARGIN.bottom;
    const slotCount = Math.max(layoutSlotCount, items.length);
    const step = slotCount > 0 ? klinePlotWidth / slotCount : klinePlotWidth;
    const leadingSlotCount = slotCount - items.length;
    const xAt = (itemIndex: number) =>
      CHART_MARGIN.left + step * (leadingSlotCount + itemIndex) + step / 2;
    const buildAnnotationRenderData = (yAt: (value: number) => number) =>
      buildDetailAnnotationRenderData({
        layers: annotationLayers,
        panelKey: panel.key,
        items: dailyItems,
        xAt: (index) => xAt(dailyToBar[index]),
        yAt,
        getTradeDate: (row) => row.trade_date,
        getNumericValue: getNumericField,
        isConditionTrue: (row, key) =>
          row[key] === true &&
          (!aggregatedBarCloseDates ||
            aggregatedBarCloseDates.has(row.trade_date)),
        viewBoxWidth: CHART_VIEWBOX_WIDTH,
        viewBoxHeight: CHART_VIEWBOX_HEIGHT,
        marginTop: CHART_MARGIN.top,
        marginBottom: CHART_MARGIN.bottom,
      });
    let domain: { min: number; max: number } | null = null;
    let zeroY: number | null = null;
    let svgContent: ReactNode = null;
    let annotationRenderData: DetailAnnotationRenderData = {
      lines: [],
      overlayPoints: [],
    };
    let extremaOverlayPoints: ChartExtremaOverlayPoint[] = [];
    let cyqRatioAxisLabels: Array<{
      key: string;
      value: string;
      topPercent: number;
    }> = [];

    if (kind === "candles") {
      const alignedMainCosts: Array<number | null> = [];
      const alignedMainKnownRatios: Array<number | null> = [];
      const extraCostExtrema: number[] = [];
      let maxVisibleMainRatio = 0;
      if (showCyqPanel && cyqCostSeries.length > 0) {
        let costCursor = 0;
        for (const row of items) {
          const tradeDate = row.trade_date;
          while (
            costCursor + 1 < cyqCostSeries.length &&
            cyqCostSeries[costCursor + 1].trade_date <= tradeDate
          ) {
            costCursor += 1;
          }
          const candidate = cyqCostSeries[costCursor];
          const isMatched = candidate && candidate.trade_date <= tradeDate;
          const cost =
            isMatched &&
            typeof candidate.main_avg_cost === "number" &&
            Number.isFinite(candidate.main_avg_cost) &&
            candidate.main_avg_cost > 0
              ? candidate.main_avg_cost
              : null;
          const ratio =
            isMatched &&
            typeof candidate.main_known_total === "number" &&
            Number.isFinite(candidate.main_known_total) &&
            candidate.main_known_total >= 0
              ? candidate.main_known_total
              : null;
          alignedMainCosts.push(cost);
          alignedMainKnownRatios.push(ratio);
          if (cost !== null) {
            extraCostExtrema.push(cost);
          }
          if (ratio !== null && ratio > maxVisibleMainRatio) {
            maxVisibleMainRatio = ratio;
          }
        }
      }
      domain = buildSeriesDomain(
        items,
        ["open", "high", "low", "close", ...candleOverlayKeys],
        extraCostExtrema.length > 0
          ? [...priceContextExtrema, ...extraCostExtrema]
          : priceContextExtrema,
      );
      if (domain) {
        const currentDomain = domain;
        const yAt = (value: number) =>
          CHART_MARGIN.top +
          ((currentDomain.max - value) /
            (currentDomain.max - currentDomain.min)) *
            plotHeight;
        const bodyWidth = Math.max(Math.min(step * 0.58, 18), 3);

        const wickPaths = new Map<string, string[]>();
        const bodyPaths = new Map<string, string[]>();
        items.forEach((row, itemIndex) => {
          const open = getNumericField(row, "open");
          const high = getNumericField(row, "high");
          const low = getNumericField(row, "low");
          const close = getNumericField(row, "close");

          if (
            open === null ||
            high === null ||
            low === null ||
            close === null
          ) {
            return;
          }

          const x = xAt(itemIndex);
          const openY = yAt(open);
          const closeY = yAt(close);
          const bodyTop = Math.min(openY, closeY);
          const bodyHeight = Math.max(Math.abs(openY - closeY), 1.2);
          const color =
            close > open
              ? CANDLE_UP_COLOR
              : close < open
                ? CANDLE_DOWN_COLOR
                : CANDLE_FLAT_COLOR;
          const resolvedColor = getRealtimeSeriesColor(row, color);

          appendChartPath(
            wickPaths,
            resolvedColor,
            `M ${x} ${yAt(high)} V ${yAt(low)}`,
          );
          appendChartPath(
            bodyPaths,
            resolvedColor,
            buildRoundedBarPath(
              x - bodyWidth / 2,
              bodyTop,
              bodyWidth,
              bodyHeight,
              1.2,
            ),
          );
        });

        let overlayNodes: ReactNode[];
        if (showCyqPanel) {
          const costCommands: string[] = [];
          let continuesCost = false;
          alignedMainCosts.forEach((cost, itemIndex) => {
            if (cost === null) {
              continuesCost = false;
              return;
            }
            costCommands.push(
              `${continuesCost ? "L" : "M"} ${xAt(itemIndex).toFixed(2)} ${yAt(cost).toFixed(2)}`,
            );
            continuesCost = true;
          });

          const ratioCommands: string[] = [];
          const hasVisibleRatio = alignedMainKnownRatios.some(
            (ratio) => ratio !== null,
          );
          if (hasVisibleRatio) {
            const ratioDomainMax =
              maxVisibleMainRatio <= 45
                ? Math.max(20, Math.ceil((maxVisibleMainRatio * 1.15) / 5) * 5)
                : Math.ceil((maxVisibleMainRatio * 1.1) / 10) * 10;
            const yAtRatio = (ratio: number) =>
              CHART_MARGIN.top +
              ((ratioDomainMax - Math.min(Math.max(ratio, 0), ratioDomainMax)) /
                ratioDomainMax) *
                plotHeight;
            let continuesRatio = false;
            alignedMainKnownRatios.forEach((ratio, itemIndex) => {
              if (ratio === null) {
                continuesRatio = false;
                return;
              }
              ratioCommands.push(
                `${continuesRatio ? "L" : "M"} ${xAt(itemIndex).toFixed(2)} ${yAtRatio(ratio).toFixed(2)}`,
              );
              continuesRatio = true;
            });
            cyqRatioAxisLabels = [0, 0.5, 1].map((fraction) => {
              const value = ratioDomainMax * fraction;
              return {
                key: `${panel.key}-cyq-ratio-y-${value}`,
                value: `${Math.round(value)}%`,
                topPercent: (yAtRatio(value) / CHART_VIEWBOX_HEIGHT) * 100,
              };
            });
          }

          overlayNodes = [
            ...(ratioCommands.length > 0
              ? [
                  <path
                    key="cyq-main-ratio-line"
                    className="details-chart-line-path details-chart-cyq-ratio-line"
                    d={ratioCommands.join(" ")}
                  />,
                ]
              : []),
            ...(costCommands.length > 0
              ? [
                  <path
                    key="cyq-main-cost-line"
                    className="details-chart-line-path details-chart-cyq-cost-line"
                    d={costCommands.join(" ")}
                  />,
                ]
              : []),
          ];
        } else {
          overlayNodes = candleOverlaySeries.map((series, index) =>
            renderChartSeriesLine(items, series, index, xAt, yAt, "main"),
          );
        }

        annotationRenderData = buildAnnotationRenderData(yAt);
        extremaOverlayPoints = isInteractivePricePanel(panel)
          ? buildChartExtremaOverlayPoints(items, xAt, yAt)
          : [];
        svgContent = [
          ...renderChartPaths(wickPaths, "details-chart-candle-wick", "wick"),
          ...renderChartPaths(bodyPaths, "details-chart-candle-body", "body"),
          ...overlayNodes,
        ];
      }
    } else if (kind === "line") {
      domain = buildSeriesDomain(items, seriesKeys);
      if (domain) {
        const currentDomain = domain;
        const yAt = (value: number) =>
          CHART_MARGIN.top +
          ((currentDomain.max - value) /
            (currentDomain.max - currentDomain.min)) *
            plotHeight;

        const lineNodes = panelSeries.map((series, index) =>
          renderChartSeriesLine(items, series, index, xAt, yAt, "indicator"),
        );
        annotationRenderData = buildAnnotationRenderData(yAt);
        svgContent = lineNodes;
      }
    } else if (kind === "bar") {
      const primaryBarSeries =
        panelSeries.find((series) => series.kind === "bar") ?? null;
      const primaryBarKey = primaryBarSeries?.key ?? null;
      const overlayLineSeries = panelSeries.filter(
        (series) => series.kind === "line",
      );
      const baseValue = getSeriesBaseValue(primaryBarSeries);
      const virtualVolExtras: number[] = [];
      if (primaryBarKey === "vol") {
        for (const row of items) {
          if (row.is_realtime) {
            const vvol = getNumericField(row, "virtual_vol");
            if (vvol !== null && vvol > 0) {
              virtualVolExtras.push(vvol);
            }
          }
        }
      }
      domain = buildSeriesDomain(items, seriesKeys, [
        baseValue,
        ...virtualVolExtras,
      ]);
      if (domain) {
        const currentDomain = domain;
        const yAt = (value: number) =>
          CHART_MARGIN.top +
          ((currentDomain.max - value) /
            (currentDomain.max - currentDomain.min)) *
            plotHeight;
        zeroY = yAt(baseValue);
        const zeroBaseline = zeroY;
        const barWidth = Math.max(Math.min(step * 0.72, 18), 3);

        const barPaths = new Map<string, string[]>();
        const virtualBarNodes: ReactNode[] = [];
        items.forEach((row, itemIndex) => {
          const value = primaryBarKey
            ? getNumericField(row, primaryBarKey)
            : null;
          if (value === null) {
            return;
          }

          const prevRow = itemIndex > 0 ? items[itemIndex - 1] : previousRow;
          const prevClose = prevRow ? getNumericField(prevRow, "close") : null;
          const close = getNumericField(row, "close");
          const color =
            close !== null && prevClose !== null
              ? close > prevClose
                ? CANDLE_UP_COLOR
                : close < prevClose
                  ? CANDLE_DOWN_COLOR
                  : CANDLE_FLAT_COLOR
              : CANDLE_FLAT_COLOR;
          const protocolColor = primaryBarKey
            ? getSeriesColorForRow(row, 0, primaryBarSeries, color)
            : color;
          const resolvedColor = getRealtimeSeriesColor(row, protocolColor);
          const x = xAt(itemIndex);
          const valueY = yAt(value);
          const y = Math.min(valueY, zeroBaseline);
          const height = Math.max(Math.abs(zeroBaseline - valueY), 1);

          appendChartPath(
            barPaths,
            resolvedColor,
            buildRoundedBarPath(x - barWidth / 2, y, barWidth, height, 1),
          );

          if (primaryBarKey === "vol" && row.is_realtime) {
            const virtualVol = getNumericField(row, "virtual_vol");
            if (virtualVol !== null && virtualVol > value) {
              const virtualY = yAt(virtualVol);
              const virtualTop = Math.min(virtualY, y);
              const virtualHeight = Math.max(y - virtualTop, 1);
              virtualBarNodes.push(
                <rect
                  key={`virtual-vol-${row.trade_date}-${itemIndex}`}
                  className="details-chart-virtual-vol-bar"
                  x={x - barWidth / 2}
                  y={virtualTop}
                  width={barWidth}
                  height={virtualHeight}
                  rx={1}
                  ry={1}
                  fill={resolvedColor}
                  stroke={resolvedColor}
                />,
              );
            }
          }
        });
        const overlayNodes = overlayLineSeries.map((series, index) =>
          renderChartSeriesLine(
            items,
            series,
            index + 1,
            xAt,
            yAt,
            "indicator",
          ),
        );

        annotationRenderData = buildAnnotationRenderData(yAt);
        svgContent = [
          ...virtualBarNodes,
          ...renderChartPaths(barPaths, "details-chart-bar", "bar"),
          ...overlayNodes,
        ];
      }
    } else if (kind === "brick") {
      const brickSeries =
        panelSeries.find((series) => series.kind === "brick") ?? null;
      const brickKey = brickSeries?.key ?? seriesKeys[0] ?? "brick";
      const previousBrick = previousRow
        ? getNumericField(previousRow, brickKey)
        : null;
      const visibleBrickValues = items.flatMap((row) => {
        const value = getNumericField(row, brickKey);
        return value === null ? [] : [value];
      });
      const bodies = buildBrickBodies(items, brickKey, previousBrick);
      const values = [
        ...visibleBrickValues,
        ...(previousBrick === null ? [] : [previousBrick]),
        ...bodies.flatMap((body) => [body.low, body.high]),
      ];

      domain = buildDomain(values);
      if (domain) {
        const currentDomain = domain;
        const yAt = (value: number) =>
          CHART_MARGIN.top +
          ((currentDomain.max - value) /
            (currentDomain.max - currentDomain.min)) *
            plotHeight;
        const bodyWidth = Math.max(Math.min(step * 0.72, 22), 4);

        const wickPaths = new Map<string, string[]>();
        const bodyPaths = new Map<string, string[]>();
        bodies.forEach((body) => {
          const x = xAt(body.item_index);
          const openY = yAt(body.open);
          const closeY = yAt(body.close);
          const highY = yAt(body.high);
          const lowY = yAt(body.low);
          const bodyTop = Math.min(openY, closeY);
          const bodyHeight = Math.max(Math.abs(openY - closeY), 1.6);
          const direction =
            body.close > body.open
              ? "up"
              : body.close < body.open
                ? "down"
                : "flat";
          const fallbackColor =
            direction === "up"
              ? CANDLE_UP_COLOR
              : direction === "down"
                ? CANDLE_DOWN_COLOR
                : CANDLE_FLAT_COLOR;
          const sourceRow = items[body.item_index];
          const color = getSeriesColorForRow(
            sourceRow,
            0,
            brickSeries,
            fallbackColor,
          );
          const resolvedColor = getRealtimeDirectionalColor(
            sourceRow,
            color,
            direction,
          );

          appendChartPath(
            wickPaths,
            resolvedColor,
            `M ${x} ${highY} V ${lowY}`,
          );
          appendChartPath(
            bodyPaths,
            resolvedColor,
            buildRoundedBarPath(
              x - bodyWidth / 2,
              bodyTop,
              bodyWidth,
              bodyHeight,
              1.2,
            ),
          );
        });
        annotationRenderData = buildAnnotationRenderData(yAt);
        svgContent = [
          ...renderChartPaths(wickPaths, "details-chart-candle-wick", "wick"),
          ...renderChartPaths(bodyPaths, "details-chart-brick-body", "body"),
        ];
      }
    }

    const dateTickIndices = buildDateTickIndices(items.length);
    const tickValues = domain
      ? kind === "brick"
        ? buildNiceAxisGrid(domain.min, domain.max)
        : buildCenteredPercentGrid(domain.min, domain.max)
      : [];
    const labelValues = buildAxisLabelValues(tickValues, kind);
    const gridValues = kind === "candles" ? tickValues : labelValues;
    const yAxisLabels = domain
      ? labelValues.map((value) => ({
          key: `${panel.key}-y-${value}`,
          value: formatAxisValue(value),
          topPercent:
            ((CHART_MARGIN.top +
              ((domain.max - value) / (domain.max - domain.min)) * plotHeight) /
              CHART_VIEWBOX_HEIGHT) *
            100,
        }))
      : [];
    const xAxisLabels =
      isMainPanel && items.length > 0
        ? dateTickIndices.map((itemIndex) => ({
            key: `${panel.key}-x-${items[itemIndex]?.trade_date ?? itemIndex}`,
            value: formatTradeDateLabel(
              items[itemIndex].trade_date,
              chartPeriod === "日线" ? "auto" : "short",
            ),
            leftPercent: (xAt(itemIndex) / CHART_VIEWBOX_WIDTH) * 100,
          }))
        : [];
    return {
      kind,
      isMainPanel,
      headerSeries,
      seriesKeys,
      showCyqPanel,
      klinePlotRight,
      chipPanelLeft,
      chipPanelRight,
      plotHeight,
      step,
      xAt,
      domain,
      zeroY,
      svgContent,
      annotationRenderData,
      extremaOverlayPoints,
      dateTickIndices,
      gridValues,
      staticOverlayContent: (
        <>
          {yAxisLabels.length > 0 ? (
            <div className="details-chart-axis-layer details-chart-axis-layer-y">
              {yAxisLabels.map((label) => (
                <span
                  className="details-chart-y-label"
                  key={label.key}
                  style={{ top: `${label.topPercent}%` }}
                >
                  {label.value}
                </span>
              ))}
              {cyqRatioAxisLabels.map((label) => (
                <span
                  className="details-chart-y-label is-cyq-ratio"
                  key={label.key}
                  style={{
                    top: `${label.topPercent}%`,
                    left: `${(klinePlotRight / CHART_VIEWBOX_WIDTH) * 100}%`,
                  }}
                >
                  {label.value}
                </span>
              ))}
            </div>
          ) : null}

          {xAxisLabels.length > 0 ? (
            <div className="details-chart-axis-layer details-chart-axis-layer-x">
              {xAxisLabels.map((label) => (
                <span
                  className="details-chart-x-label"
                  key={label.key}
                  style={{ left: `${label.leftPercent}%` }}
                >
                  {label.value}
                </span>
              ))}
            </div>
          ) : null}

          {annotationRenderData.overlayPoints.length > 0 ? (
            <div className="details-chart-marker-layer">
              {annotationRenderData.overlayPoints.map(
                renderDetailAnnotationOverlayPoint,
              )}
            </div>
          ) : null}

          {extremaOverlayPoints.length > 0 ? (
            <div className="details-chart-extrema-layer">
              {extremaOverlayPoints.map(renderChartExtremaOverlayPoint)}
            </div>
          ) : null}
        </>
      ),
    };
  }, [
    panel,
    items,
    priceContextExtrema,
    dailyItems,
    dailyToBar,
    aggregatedBarCloseDates,
    previousRow,
    layoutSlotCount,
    chartPeriod,
    annotationLayers,
    reserveCyqPanelWidthForAllPanels,
    isCyqPanelVisible,
    cyqCostSeries,
  ]);
  const activeVisibleIndex = chartFocus
    ? (dailyToBar[chartFocus.absoluteIndex - effectiveVisibleStart] ?? null)
    : null;
  const isActivePanel = chartFocus?.panelKey === panel.key;
  const focusXPercent =
    activeVisibleIndex !== null
      ? (xAt(activeVisibleIndex) / CHART_VIEWBOX_WIDTH) * 100
      : null;
  const focusedBar =
    activeVisibleIndex === null ? undefined : items[activeVisibleIndex];
  const focusedRange =
    activeVisibleIndex === null ? undefined : barRanges[activeVisibleIndex];
  const focusedStartRow = focusedRange
    ? dailyItems[focusedRange.start - effectiveVisibleStart]
    : undefined;
  const focusedEndDate = focusedBar
    ? formatTradeDateLabel(focusedBar.trade_date, "full")
    : undefined;
  const focusedDateLabel =
    chartPeriod !== "日线" &&
    focusedStartRow &&
    focusedBar &&
    focusedStartRow.trade_date !== focusedBar.trade_date
      ? `${formatTradeDateLabel(focusedStartRow.trade_date, "full")} ~ ${focusedEndDate}`
      : focusedEndDate;
  const referenceVisibleIndex = useMemo(() => {
    const dailyIndex = dailyItems.findIndex(
      (item) => item.trade_date === referenceTradeDate,
    );
    return dailyToBar[dailyIndex] ?? -1;
  }, [dailyItems, dailyToBar, referenceTradeDate]);
  const activeIntervalSelection = isInteractivePricePanel(panel)
    ? (chartIntervalDraftSelection ?? chartIntervalSelection)
    : null;
  const intervalStartVisibleIndex = activeIntervalSelection
    ? (dailyToBar[
        activeIntervalSelection.startAbsoluteIndex - effectiveVisibleStart
      ] ?? null)
    : null;
  const intervalEndVisibleIndex = activeIntervalSelection
    ? (dailyToBar[
        activeIntervalSelection.endAbsoluteIndex - effectiveVisibleStart
      ] ?? null)
    : null;
  const intervalSelectionBounds = isInteractivePricePanel(panel)
    ? buildIntervalSelectionBounds(
        intervalStartVisibleIndex,
        intervalEndVisibleIndex,
        xAt,
        step,
        kind === "candles" && !chartIntervalDraftSelection,
      )
    : null;
  const intervalSelectionLeftPercent =
    intervalSelectionBounds?.leftPercent ?? null;
  const intervalSelectionWidthPercent =
    intervalSelectionBounds?.widthPercent ?? null;
  const intervalPanelXPercent = intervalSelectionBounds?.centerPercent ?? null;
  const intervalPanelHorizontalClass =
    (intervalPanelXPercent ?? 0) > CHART_TOOLTIP_LEFT_THRESHOLD
      ? "details-chart-tooltip-left"
      : "details-chart-tooltip-right";
  const showDefaultTooltip = !(
    isInteractivePricePanel(panel) &&
    chartIntervalPanelOpen &&
    intervalStatsSections.length > 0
  );
  const tooltipSections = useMemo(
    () =>
      showDefaultTooltip && isActivePanel && activeVisibleIndex !== null
        ? buildDetailTooltipRows(panel, items[activeVisibleIndex] ?? null)
        : [],
    [showDefaultTooltip, isActivePanel, activeVisibleIndex, panel, items],
  );
  const headerRuntimeRow =
    isActivePanel && activeVisibleIndex !== null
      ? (items[activeVisibleIndex] ?? null)
      : (items[items.length - 1] ?? null);

  const { cyqBackgroundSvgContent, cyqSvgContent, cyqOverlayContent } = useMemo(() => {
    let cyqBackgroundSvgContent: ReactNode = null;
    let cyqSvgContent: ReactNode = null;
    let cyqOverlayContent: ReactNode = null;
    if (kind === "candles" && domain) {
      const currentDomain = domain;
      const yAt = (value: number) =>
        CHART_MARGIN.top +
        ((currentDomain.max - value) /
          (currentDomain.max - currentDomain.min)) *
          plotHeight;
      const plotBottom = CHART_VIEWBOX_HEIGHT - CHART_MARGIN.bottom;
      if (showCyqPanel && selectedCyqSnapshot) {
        const selectedCloseCandidate =
          items[activeVisibleIndex ?? Math.max(items.length - 1, 0)]?.close ??
          selectedCyqSnapshot.close;
        const selectedClose =
          typeof selectedCloseCandidate === "number" &&
          Number.isFinite(selectedCloseCandidate)
            ? selectedCloseCandidate
            : selectedCyqSnapshot.close;

        // 1. Main chart 3D background bands (U above, G between close & main cost, Q below)
        const mainAvgCost =
          typeof selectedCyqSnapshot.main_avg_cost === "number" &&
          Number.isFinite(selectedCyqSnapshot.main_avg_cost) &&
          selectedCyqSnapshot.main_avg_cost > 0
            ? selectedCyqSnapshot.main_avg_cost
            : null;
        const mainKnownTotal =
          typeof selectedCyqSnapshot.main_known_total === "number" &&
          Number.isFinite(selectedCyqSnapshot.main_known_total)
            ? selectedCyqSnapshot.main_known_total
            : null;
        const mainCostGap =
          typeof selectedCyqSnapshot.main_cost_gap === "number" &&
          Number.isFinite(selectedCyqSnapshot.main_cost_gap)
            ? selectedCyqSnapshot.main_cost_gap
            : null;
        const upperCostBurden =
          typeof selectedCyqSnapshot.upper_cost_burden === "number" &&
          Number.isFinite(selectedCyqSnapshot.upper_cost_burden)
            ? selectedCyqSnapshot.upper_cost_burden
            : null;

        const upperBurdenCeiling = selectedClose > 0 ? selectedClose * 1.3 : null;
        let threeDimOverlay: ReactNode = null;
        if (mainAvgCost !== null && selectedClose > 0 && upperBurdenCeiling !== null) {
          const upperPrice = Math.max(selectedClose, mainAvgCost);
          const lowerPrice = Math.min(selectedClose, mainAvgCost);
          const yUpper = clampNumber(
            yAt(upperPrice),
            CHART_MARGIN.top,
            plotBottom,
          );
          const yLower = clampNumber(
            yAt(lowerPrice),
            CHART_MARGIN.top,
            plotBottom,
          );
          const yCloseClamped = clampNumber(
            yAt(selectedClose),
            CHART_MARGIN.top,
            plotBottom,
          );
          const yUCeiling = clampNumber(
            yAt(upperBurdenCeiling),
            CHART_MARGIN.top,
            plotBottom,
          );
          const isMainProfit =
            mainCostGap !== null ? mainCostGap >= 0 : selectedClose >= mainAvgCost;
          const klineWidth = Math.max(klinePlotRight - CHART_MARGIN.left, 0);
          const yCloseLine = yAt(selectedClose);
          const yCostLine = yAt(mainAvgCost);
          const yUCeilingLine = yAt(upperBurdenCeiling);

          cyqBackgroundSvgContent = (
            <g key={`${panel.key}-cyq-3d-bg`}>
              {yCloseClamped > yUCeiling ? (
                <rect
                  className="details-chart-cyq-zone-u"
                  x={CHART_MARGIN.left}
                  y={yUCeiling}
                  width={klineWidth}
                  height={yCloseClamped - yUCeiling}
                />
              ) : null}
              {yLower > yUpper ? (
                <rect
                  className={
                    isMainProfit
                      ? "details-chart-cyq-zone-g is-profit"
                      : "details-chart-cyq-zone-g is-loss"
                  }
                  x={CHART_MARGIN.left}
                  y={yUpper}
                  width={klineWidth}
                  height={yLower - yUpper}
                />
              ) : null}
              {plotBottom > yLower ? (
                <rect
                  className="details-chart-cyq-zone-q"
                  x={CHART_MARGIN.left}
                  y={yLower}
                  width={klineWidth}
                  height={plotBottom - yLower}
                />
              ) : null}
              {yUCeilingLine >= CHART_MARGIN.top && yUCeilingLine <= plotBottom ? (
                <line
                  className="details-chart-cyq-zone-line is-u-ceiling"
                  x1={CHART_MARGIN.left}
                  y1={yUCeilingLine}
                  x2={klinePlotRight}
                  y2={yUCeilingLine}
                />
              ) : null}
              {yCloseLine >= CHART_MARGIN.top && yCloseLine <= plotBottom ? (
                <line
                  className="details-chart-cyq-zone-line is-close"
                  x1={CHART_MARGIN.left}
                  y1={yCloseLine}
                  x2={klinePlotRight}
                  y2={yCloseLine}
                />
              ) : null}
              {yCostLine >= CHART_MARGIN.top && yCostLine <= plotBottom ? (
                <line
                  className="details-chart-cyq-zone-line is-cost"
                  x1={CHART_MARGIN.left}
                  y1={yCostLine}
                  x2={klinePlotRight}
                  y2={yCostLine}
                />
              ) : null}
            </g>
          );

          const toTopPct = (y: number) => (y / CHART_VIEWBOX_HEIGHT) * 100;
          const minGap = 11;
          let midTop = clampNumber(
            toTopPct((yUpper + yLower) / 2),
            18,
            82,
          );
          let uTop = clampNumber(
            Math.min(toTopPct((yUCeiling + yCloseClamped) / 2), midTop - minGap),
            7,
            82 - minGap,
          );
          let qTop = clampNumber(
            Math.max(toTopPct((yLower + plotBottom) / 2), midTop + minGap),
            18 + minGap,
            93,
          );
          if (midTop - uTop < minGap) {
            midTop = uTop + minGap;
          }
          if (qTop - midTop < minGap) {
            midTop = qTop - minGap;
            if (midTop - uTop < minGap) {
              uTop = Math.max(7, midTop - minGap);
            }
          }
          const badgeLeftPct =
            ((CHART_MARGIN.left + 8) / CHART_VIEWBOX_WIDTH) * 100;

          threeDimOverlay = (
            <>
              <span
                className="details-chart-cyq-zone-badge is-u"
                style={{ left: `${badgeLeftPct}%`, top: `${uTop}%` }}
              >
                近端+30% U{" "}
                <strong>
                  {upperCostBurden !== null
                    ? `${upperCostBurden.toFixed(1)}%`
                    : "--"}
                </strong>
              </span>
              <span
                className={`details-chart-cyq-zone-badge ${isMainProfit ? "is-g-profit" : "is-g-loss"}`}
                style={{ left: `${badgeLeftPct}%`, top: `${midTop}%` }}
              >
                {isMainProfit ? "主力浮盈" : "主力浮亏"} G{" "}
                <strong>
                  {mainCostGap !== null
                    ? `${mainCostGap > 0 ? "+" : ""}${mainCostGap.toFixed(1)}%`
                    : "--"}
                </strong>
              </span>
              <span
                className="details-chart-cyq-zone-badge is-q"
                style={{ left: `${badgeLeftPct}%`, top: `${qTop}%` }}
              >
                主力已知量 Q{" "}
                <strong>
                  {mainKnownTotal !== null
                    ? `${mainKnownTotal.toFixed(1)}%`
                    : "--"}
                </strong>
              </span>
            </>
          );
        }

        // 2. Right-side CYQ histogram, peak dashed line, and upper/lower ratios
        const visibleCyqBins = selectedCyqSnapshot.bins.filter((bin) => {
          const binLow = Math.min(bin.price_low, bin.price_high);
          const binHigh = Math.max(bin.price_low, bin.price_high);
          return !(binHigh < currentDomain.min || binLow > currentDomain.max);
        });
        const totalScaleMaxChip = visibleCyqBins.reduce(
          (acc, bin) => Math.max(acc, getCyqBinChipValue(bin, "mixed")),
          0,
        );
        const selectedScaleMaxChip = visibleCyqBins.reduce(
          (acc, bin) => Math.max(acc, getCyqBinChipValue(bin, cyqHolderView)),
          0,
        );
        const maxChip =
          cyqScaleMaxChip > 0
            ? cyqScaleMaxChip
            : cyqHolderView === "mixed"
              ? totalScaleMaxChip
              : totalScaleMaxChip || selectedScaleMaxChip;
        const peakBin = findCyqPeakBin(selectedCyqSnapshot.bins, cyqHolderView);
        const peakY =
          peakBin &&
          peakBin.price >= currentDomain.min &&
          peakBin.price <= currentDomain.max
            ? yAt(peakBin.price)
            : null;
        const closeYInCyq =
          selectedClose >= currentDomain.min &&
          selectedClose <= currentDomain.max
            ? yAt(selectedClose)
            : null;
        const uCeilingYInCyq =
          upperBurdenCeiling !== null &&
          upperBurdenCeiling >= currentDomain.min &&
          upperBurdenCeiling <= currentDomain.max
            ? yAt(upperBurdenCeiling)
            : null;

        let upperChip = 0;
        let lowerChip = 0;
        for (const bin of selectedCyqSnapshot.bins) {
          const value = Math.max(getCyqBinChipValue(bin, cyqHolderView), 0);
          if (value <= 0) {
            continue;
          }
          const representativePrice = (bin.price_low + bin.price_high) / 2;
          if (representativePrice > selectedClose) {
            upperChip += value;
          } else {
            lowerChip += value;
          }
        }
        const totalViewChip = upperChip + lowerChip;
        const upperRatio =
          totalViewChip > Number.EPSILON ? upperChip / totalViewChip : null;
        const lowerRatio =
          totalViewChip > Number.EPSILON ? lowerChip / totalViewChip : null;

        if (visibleCyqBins.length > 0 && maxChip > 0) {
          cyqSvgContent = (
            // Bins are stateless drawing slots; reuse them when the selected date changes.
            <g key={`${panel.key}-cyq`}>
              <line
                className="details-chart-cyq-divider"
                x1={chipPanelLeft}
                y1={CHART_MARGIN.top}
                x2={chipPanelLeft}
                y2={plotBottom}
              />
              {visibleCyqBins.map((bin, binIndex) => {
                const clampedLow = Math.max(
                  Math.min(bin.price_low, bin.price_high),
                  currentDomain.min,
                );
                const clampedHigh = Math.min(
                  Math.max(bin.price_low, bin.price_high),
                  currentDomain.max,
                );
                if (clampedLow > clampedHigh) {
                  return null;
                }

                const yTop = yAt(clampedHigh);
                const yBottom = yAt(clampedLow);
                const barHeight = Math.max(yBottom - yTop, 1);
                const chipPct = getCyqBinChipPct(bin, cyqHolderView);
                const chipValue = getCyqBinChipValue(bin, cyqHolderView);
                const maxBarWidth = Math.max(
                  chipPanelRight - chipPanelLeft - 4,
                  0,
                );
                const barWidth = (chipValue / maxChip) * maxBarWidth;
                const safeBarWidth = Math.max(barWidth, 1);
                const representativePrice =
                  (bin.price_low + bin.price_high) / 2;
                const isFarUpper =
                  upperBurdenCeiling !== null &&
                  representativePrice > upperBurdenCeiling;
                const fill = getCyqHolderColor(
                  cyqHolderView,
                  representativePrice,
                  selectedClose,
                );
                const isPeak = peakBin === bin;
                const mainRetailTotal =
                  cyqHolderView === "mixed"
                    ? getCyqBinMainRetailTotal(bin)
                    : null;

                if (mainRetailTotal) {
                  const mainRatio =
                    mainRetailTotal.main / mainRetailTotal.total;
                  const retailRatio =
                    mainRetailTotal.retail / mainRetailTotal.total;
                  const mainWidth = safeBarWidth * mainRatio;
                  const retailWidth = safeBarWidth - mainWidth;
                  const barX = chipPanelRight - safeBarWidth;
                  const holderColors = getMixedCyqHolderColors(
                    representativePrice,
                    selectedClose,
                  );
                  const titleText = `混合 ${formatCyqRatio(chipPct)}；主力 ${formatCyqRatio(mainRatio)}，散户 ${formatCyqRatio(retailRatio)}`;

                  return (
                    <g key={binIndex}>
                      <title>{titleText}</title>
                      {retailWidth > 0 ? (
                        <rect
                          className="details-chart-cyq-bar"
                          x={barX}
                          y={yTop}
                          width={retailWidth}
                          height={barHeight}
                          fill={holderColors.retail}
                          opacity={isFarUpper ? 0.34 : 0.78}
                          rx={1}
                        />
                      ) : null}
                      {mainWidth > 0 ? (
                        <rect
                          className="details-chart-cyq-bar"
                          x={chipPanelRight - Math.max(mainWidth, 0.8)}
                          y={yTop}
                          width={Math.max(mainWidth, 0.8)}
                          height={barHeight}
                          fill={holderColors.main}
                          opacity={isFarUpper ? 0.4 : 0.84}
                          rx={1}
                        />
                      ) : null}
                      {isPeak ? (
                        <rect
                          className="cyq-chen-chip-peak-bar"
                          x={barX}
                          y={yTop}
                          width={safeBarWidth}
                          height={barHeight}
                          fill="none"
                          rx={1}
                        />
                      ) : null}
                    </g>
                  );
                }

                return (
                  <rect
                    className={
                      isPeak
                        ? "details-chart-cyq-bar cyq-chen-chip-peak-bar"
                        : "details-chart-cyq-bar"
                    }
                    key={binIndex}
                    x={chipPanelRight - safeBarWidth}
                    y={yTop}
                    width={safeBarWidth}
                    height={barHeight}
                    fill={fill}
                    opacity={
                      isFarUpper
                        ? isPeak
                          ? 0.56
                          : 0.38
                        : isPeak
                          ? 0.96
                          : 0.82
                    }
                    rx={1}
                  >
                    <title>
                      {`${DETAIL_CYQ_HOLDER_OPTIONS.find((option) => option.value === cyqHolderView)?.label ?? "筹码"} ${formatCyqRatio(chipPct)}`}
                    </title>
                  </rect>
                );
              })}
              {closeYInCyq !== null ? (
                <line
                  className="details-chart-cyq-close-line"
                  x1={chipPanelLeft}
                  y1={closeYInCyq}
                  x2={chipPanelRight}
                  y2={closeYInCyq}
                />
              ) : null}
              {uCeilingYInCyq !== null ? (
                <line
                  className="details-chart-cyq-u-ceiling-line"
                  x1={chipPanelLeft}
                  y1={uCeilingYInCyq}
                  x2={chipPanelRight}
                  y2={uCeilingYInCyq}
                />
              ) : null}
              {peakY !== null ? (
                <line
                  className="details-chart-cyq-peak-line"
                  x1={chipPanelLeft}
                  y1={peakY}
                  x2={chipPanelRight}
                  y2={peakY}
                />
              ) : null}
            </g>
          );
        }

        const clampedCloseY = clampNumber(
          yAt(selectedClose),
          CHART_MARGIN.top,
          plotBottom,
        );
        const upperRatioTop = clampNumber(
          (((CHART_MARGIN.top + clampedCloseY) / 2) / CHART_VIEWBOX_HEIGHT) * 100,
          17,
          78,
        );
        const lowerRatioTop = clampNumber(
          Math.max(
            (((clampedCloseY + plotBottom) / 2) / CHART_VIEWBOX_HEIGHT) * 100,
            upperRatioTop + 12,
          ),
          29,
          92,
        );
        const cyqLeftPct = ((chipPanelLeft + 5) / CHART_VIEWBOX_WIDTH) * 100;
        const cyqRightInsetPct =
          ((CHART_VIEWBOX_WIDTH - chipPanelRight + 4) / CHART_VIEWBOX_WIDTH) *
          100;

        cyqOverlayContent = (
          <>
            {threeDimOverlay}
            {upperRatio !== null && lowerRatio !== null ? (
              <>
                <span
                  className="details-chart-cyq-ratio-badge is-upper"
                  style={{ left: `${cyqLeftPct}%`, top: `${upperRatioTop}%` }}
                >
                  上 <strong>{formatCyqRatio(upperRatio)}</strong>
                </span>
                <span
                  className="details-chart-cyq-ratio-badge is-lower"
                  style={{ left: `${cyqLeftPct}%`, top: `${lowerRatioTop}%` }}
                >
                  下 <strong>{formatCyqRatio(lowerRatio)}</strong>
                </span>
              </>
            ) : null}
            {peakBin && peakY !== null ? (
              <span
                className="details-chart-cyq-peak-badge"
                style={{
                  right: `${cyqRightInsetPct}%`,
                  top: `${clampNumber((peakY / CHART_VIEWBOX_HEIGHT) * 100, 17, 92)}%`,
                }}
              >
                峰 {formatNumber(peakBin.price)}
              </span>
            ) : null}
          </>
        );
      }
    }
    return { cyqBackgroundSvgContent, cyqSvgContent, cyqOverlayContent };
  }, [
    kind,
    domain,
    showCyqPanel,
    selectedCyqSnapshot,
    items,
    activeVisibleIndex,
    cyqScaleMaxChip,
    cyqHolderView,
    klinePlotRight,
    chipPanelLeft,
    chipPanelRight,
    plotHeight,
    panel.key,
  ]);
  return (
    <section className="details-chart-panel" key={panel.key}>
      <DetailChartPanelHeader
        panel={panel}
        headerSeries={headerSeries}
        seriesKeys={seriesKeys}
        headerRuntimeRow={headerRuntimeRow}
        showCyqHeader={showCyqPanel}
        selectedCyqSnapshot={selectedCyqSnapshot}
      />

      <div
        className="details-chart-viewport"
        data-reserve-cyq-width={reserveCyqPanelWidthForAllPanels}
        onPointerDown={(event) => onChartPointerDown(panel.key, event)}
        onPointerMove={(event) => onChartPointerMove(panel.key, event)}
        onPointerUp={(event) => onChartPointerUp(panel.key, event)}
        onPointerLeave={(event) => onChartPointerLeave(panel.key, event)}
        onPointerCancel={(event) => onChartPointerCancel(panel.key, event)}
        onLostPointerCapture={(event) => {
          if (event.target === event.currentTarget) {
            onChartPointerCancel(panel.key, event);
          }
        }}
        onDoubleClick={(event) => onChartDoubleClick(panel.key, event)}
      >
        {index === 0 ? (
          <div className="details-chart-watermark">
            <strong>{watermarkName}</strong>
            <span>{watermarkCode}</span>
            {watermarkConcept !== "" ? <small>{watermarkConcept}</small> : null}
            <div className="details-chart-period-notice" role="status">
              {chartPeriodNotice ? `已切换至${chartPeriodNotice}` : ""}
            </div>
          </div>
        ) : null}

        {isInteractivePricePanel(panel) ? chipToggleButton : null}

        {domain && svgContent ? (
          <svg
            className="details-chart-svg"
            viewBox={`0 0 ${CHART_VIEWBOX_WIDTH} ${CHART_VIEWBOX_HEIGHT}`}
            preserveAspectRatio="none"
          >
            {cyqBackgroundSvgContent}
            <DetailChartStaticSvg
              panelKey={panel.key}
              domain={domain}
              gridValues={gridValues}
              plotHeight={plotHeight}
              klinePlotRight={klinePlotRight}
              dateTickIndices={dateTickIndices}
              items={items}
              xAt={xAt}
              annotationLines={annotationRenderData.lines}
              referenceVisibleIndex={referenceVisibleIndex}
              zeroY={zeroY}
              svgContent={svgContent}
            />
            {cyqSvgContent}
          </svg>
        ) : (
          <div className="details-chart-empty">暂无有效图表数据</div>
        )}

        <div className="details-chart-overlay-layer" aria-hidden="true">
          {staticOverlayContent}
          {cyqOverlayContent}

          {isMainPanel && focusXPercent !== null && focusedEndDate ? (
            <span
              aria-hidden="true"
              className="details-chart-x-label details-chart-x-label-focus"
              style={{
                left: `clamp(38px, ${focusXPercent}%, calc(100% - 38px))`,
              }}
            >
              {focusedEndDate}
            </span>
          ) : null}

          {domain && svgContent && showCyqPanel && !selectedCyqSnapshot ? (
            <span
              className="details-chart-cyq-status"
              style={{
                left: `${(chipPanelLeft / CHART_VIEWBOX_WIDTH) * 100}%`,
                right: `${((CHART_VIEWBOX_WIDTH - chipPanelRight) / CHART_VIEWBOX_WIDTH) * 100}%`,
              }}
            >
              {cyqStatusText}
            </span>
          ) : null}

          {isMainPanel &&
          isInteractivePricePanel(panel) &&
          intervalSelectionLeftPercent !== null &&
          intervalSelectionWidthPercent !== null ? (
            <div
              className={[
                "details-chart-interval-selection",
                chartIntervalDraftSelection ? "is-draft" : "",
              ]
                .filter(Boolean)
                .join(" ")}
              data-testid="details-interval-selection"
              style={{
                left: `${intervalSelectionLeftPercent}%`,
                width: `${intervalSelectionWidthPercent}%`,
              }}
            />
          ) : null}
        </div>
        <DetailChartFocusOverlay
          focusXPercent={focusXPercent}
          cursorYPercent={
            isActivePanel && chartFocus ? chartFocus.cursorYPercent : null
          }
          pinned={isActivePanel && chartFocus ? chartFocus.pinned : false}
          dateLabel={showDefaultTooltip ? focusedDateLabel : undefined}
          showDateOnly={chartPeriod !== "日线"}
          tooltipSections={tooltipSections}
        />
        {isMainPanel &&
        isInteractivePricePanel(panel) &&
        chartIntervalSelection &&
        chartIntervalPanelOpen &&
        intervalStatsSections.length > 0 &&
        intervalPanelXPercent !== null ? (
          <div
            className={[
              "details-chart-tooltip",
              "details-chart-interval-panel",
              intervalPanelHorizontalClass,
            ]
              .filter(Boolean)
              .join(" ")}
            data-testid="details-interval-panel"
            onPointerDown={stopEventPropagation}
            onPointerMove={stopEventPropagation}
            onPointerUp={stopEventPropagation}
            onPointerCancel={stopEventPropagation}
            onClick={stopEventPropagation}
            style={{
              left: `${intervalPanelXPercent}%`,
              top: `${CHART_INTERVAL_PANEL_TOP_PERCENT}%`,
            }}
          >
            <div className="details-chart-tooltip-head details-chart-interval-panel-head">
              <strong>
                {chartIntervalSelection.startTradeDate} ~{" "}
                {chartIntervalSelection.endTradeDate}
              </strong>
              <button
                type="button"
                className="details-chart-interval-close"
                data-testid="details-interval-close"
                onPointerDown={stopEventPropagation}
                onPointerUp={stopEventPropagation}
                onClick={(event) => {
                  event.stopPropagation();
                  onCloseChartIntervalPanel();
                }}
              >
                关闭
              </button>
            </div>
            <div className="details-chart-tooltip-body">
              {intervalStatsSections.map((section) => (
                <div
                  className={[
                    "details-chart-tooltip-grid",
                    section.variant === "ohlc"
                      ? "details-chart-tooltip-grid-ohlc"
                      : "",
                  ]
                    .filter(Boolean)
                    .join(" ")}
                  key={section.key}
                >
                  {section.rows.map((row) => (
                    <div
                      className="details-chart-tooltip-row"
                      key={`${section.key}-${row.label}`}
                    >
                      <span>{row.label}</span>
                      <strong>{row.value}</strong>
                    </div>
                  ))}
                </div>
              ))}
            </div>
          </div>
        ) : null}
      </div>
    </section>
  );
}

type DetailChartHandle = {
  selectDate: (date: string) => void;
  resetInterval: (selecting: boolean) => void;
};

function DetailChart({
  ref,
  kline,
  sourcePathTrimmed,
  resolvedTsCode,
  resolvedTradeDate,
  quoteTradeDate,
  overviewName,
  watermarkConcept,
  detailLoading,
  detailIndicatorsLoading,
  detailIntradayPending = false,
  detailIntradayReadyKey = "",
  detailIndicatorsNotice,
  pendingIntervalRestore,
  setPendingIntervalRestore,
  setActiveIntervalContext,
  chartCardRef,
  pendingPageScrollRef,
  watchActions,
  watchNotes,
  chipData,
  onSelectedDateChange,
}: {
  ref: Ref<DetailChartHandle>;
  kline: DetailKlinePayload | null | undefined;
  sourcePathTrimmed: string;
  resolvedTsCode: string;
  resolvedTradeDate: string;
  quoteTradeDate: string | null | undefined;
  overviewName: string | undefined;
  watermarkConcept: string;
  detailLoading: boolean;
  detailIndicatorsLoading: boolean;
  detailIntradayPending?: boolean;
  detailIntradayReadyKey?: string;
  detailIndicatorsNotice: string;
  pendingIntervalRestore: IntervalRestoreRequest | null;
  setPendingIntervalRestore: Dispatch<
    SetStateAction<IntervalRestoreRequest | null>
  >;
  setActiveIntervalContext: Dispatch<
    SetStateAction<IntervalRestoreRequest | null>
  >;
  chartCardRef: RefObject<HTMLElement | null>;
  pendingPageScrollRef: RefObject<ScrollSnapshot | null>;
  watchActions: ReactNode;
  watchNotes: ReactNode;
  chipData?: StockDetailCyqData;
  onSelectedDateChange?: (date: string) => void;
}) {
  const [defaultVisibleBars] = useState(() =>
    readStoredChartDefaultVisibleBars(),
  );
  const [visibleBarCount, setVisibleBarCount] = useState(defaultVisibleBars);
  const [visibleStartIndex, setVisibleStartIndex] = useState(0);
  const initializedChartKeyRef = useRef("");
  const [chartFocus, setChartFocusImmediate] = useState<ChartFocus | null>(
    null,
  );
  const chartFocusRef = useRef<ChartFocus | null>(null);
  const setChartFocus = useCallback((focus: ChartFocus | null) => {
    chartFocusRef.current = focus;
    setChartFocusImmediate((current) => {
      if (!current || !focus) return current === focus ? current : focus;
      return current.absoluteIndex === focus.absoluteIndex &&
        current.panelKey === focus.panelKey &&
        current.cursorYPercent === focus.cursorYPercent &&
        current.pinned === focus.pinned
        ? current
        : focus;
    });
  }, []);

  const [detailCyqWindows, setDetailCyqWindows] = useState<
    StockDetailCyqData[]
  >([]);
  const [detailCyqModel, setDetailCyqModel] = useState<DetailCyqModel>(() =>
    chipData ? "chen" : readStoredDetailCyqModel(),
  );
  const [detailCyqHolderView, setDetailCyqHolderView] =
    useState<DetailCyqHolderView>("mixed");
  const [detailCyqVisible, setDetailCyqVisible] = useState(Boolean(chipData));
  const [detailCyqLoading, setDetailCyqLoading] = useState(false);
  const [detailCyqError, setDetailCyqError] = useState("");

  const [chartLayoutWidth, setChartLayoutWidth] = useState(
    () => window.innerWidth,
  );
  const [chartLandscape, setChartLandscape] = useState(
    () => window.innerWidth > window.innerHeight,
  );
  const [chartMainWidthRatio, setChartMainWidthRatio] = useState(() =>
    readStoredChartMainWidthRatio(),
  );
  const [chartIndicatorWidthRatio, setChartIndicatorWidthRatio] = useState(() =>
    readStoredChartIndicatorWidthRatio(),
  );

  const [chartIntervalNotice, setChartIntervalNotice] = useState("");
  const [chartIntervalMode, setChartIntervalMode] = useState(false);
  const [chartIntervalSelection, setChartIntervalSelection] =
    useState<ResolvedIntervalRestore | null>(null);
  const [chartIntervalDraftSelection, setChartIntervalDraftSelection] =
    useState<ResolvedIntervalRestore | null>(null);
  const [chartIntervalPanelOpen, setChartIntervalPanelOpen] = useState(false);
  const chartDragRef = useRef<ChartDragState | null>(null);
  const chartPointerFrameRef = useRef<number | null>(null);
  const pendingChartPointerRef = useRef<{
    panelKey: string;
    event: ChartPointerInput;
  } | null>(null);
  const cancelChartPointerMove = useCallback(() => {
    if (chartPointerFrameRef.current !== null) {
      window.cancelAnimationFrame(chartPointerFrameRef.current);
      chartPointerFrameRef.current = null;
    }
    pendingChartPointerRef.current = null;
  }, []);
  useEffect(() => cancelChartPointerMove, [cancelChartPointerMove]);
  const chartTouchPointersRef = useRef<Map<number, ChartTouchPointer>>(
    new Map(),
  );
  const chartPinchRef = useRef<ChartPinchState | null>(null);

  const detailCyqRequestKeyRef = useRef("");
  const detailCyqRequestIdRef = useRef(0);
  const detailCyqFailedRequestKeyRef = useRef("");

  useEffect(() => {
    function refreshDetailCyqModel() {
      if (chipData) return;
      setDetailCyqModel(readStoredDetailCyqModel());
    }

    window.addEventListener("focus", refreshDetailCyqModel);
    window.addEventListener("storage", refreshDetailCyqModel);
    return () => {
      window.removeEventListener("focus", refreshDetailCyqModel);
      window.removeEventListener("storage", refreshDetailCyqModel);
    };
  }, [chipData]);

  useEffect(() => {
    if (detailCyqModel === "legacy") {
      setDetailCyqHolderView("mixed");
    }
  }, [detailCyqModel]);

  const loadDetailCyq = useCallback(
    async (
      nextSourcePath: string,
      nextTsCode: string,
      nextModel: DetailCyqModel,
      nextTradeDate: string,
    ) => {
      const normalizedSourcePath = nextSourcePath.trim();
      const normalizedTsCode = nextTsCode.trim();
      if (normalizedSourcePath === "" || normalizedTsCode === "") {
        setDetailCyqWindows([]);
        setDetailCyqError("");
        return null;
      }

      const requestKey = `${normalizedSourcePath}|${normalizedTsCode}|${nextModel}|${nextTradeDate}`;
      if (
        detailCyqRequestKeyRef.current !== "" ||
        detailCyqFailedRequestKeyRef.current === requestKey
      ) {
        return null;
      }

      const requestId = ++detailCyqRequestIdRef.current;
      detailCyqRequestKeyRef.current = requestKey;
      setDetailCyqLoading(true);
      setDetailCyqError("");
      detailCyqFailedRequestKeyRef.current = "";

      try {
        const budget = await invoke<{ frontendCacheBytes: number }>(
          "get_resource_budget",
        );
        const cyq = await getStockDetailCyq({
          sourcePath: normalizedSourcePath,
          tsCode: normalizedTsCode,
          chipModel: nextModel,
          tradeDate: nextTradeDate,
        });
        if (detailCyqRequestIdRef.current !== requestId) {
          return null;
        }
        setDetailCyqWindows((current) => {
          let bytes = 0;
          return [cyq, ...current].filter((window, index) => {
            bytes += window.snapshots.reduce(
              (total, snapshot) => total + 512 + snapshot.bins.length * 256,
              0,
            );
            return index === 0 || bytes <= budget.frontendCacheBytes;
          });
        });
        return cyq;
      } catch (error) {
        if (detailCyqRequestIdRef.current === requestId) {
          detailCyqFailedRequestKeyRef.current = requestKey;
          setDetailCyqError(`读取筹码分布失败: ${String(error)}`);
        }
        return null;
      } finally {
        if (detailCyqRequestIdRef.current === requestId) {
          detailCyqRequestKeyRef.current = "";
          setDetailCyqLoading(false);
        }
      }
    },
    [],
  );

  useEffect(() => {
    detailCyqRequestIdRef.current += 1;
    detailCyqRequestKeyRef.current = "";
    detailCyqFailedRequestKeyRef.current = "";
    setDetailCyqWindows([]);
    setDetailCyqError("");
    setDetailCyqLoading(false);
  }, [detailCyqModel, resolvedTsCode, sourcePathTrimmed]);

  const allChartItems = kline?.items ?? EMPTY_KLINE_ROWS;
  const totalChartItems = allChartItems.length;
  const minVisibleBars =
    totalChartItems === 0
      ? 0
      : Math.min(CHART_VISIBLE_BARS_MIN, totalChartItems);
  const effectiveVisibleBarCount =
    totalChartItems === 0
      ? 0
      : clampNumber(visibleBarCount, minVisibleBars, totalChartItems);
  const maxVisibleStart = Math.max(
    totalChartItems - effectiveVisibleBarCount,
    0,
  );
  const effectiveVisibleStart = clampNumber(
    visibleStartIndex,
    0,
    maxVisibleStart,
  );
  const priceContextExtrema = useMemo(() => {
    const contextStart = Math.max(
      0,
      effectiveVisibleStart - Math.ceil(effectiveVisibleBarCount / 2),
    );
    let low = Infinity;
    let high = -Infinity;
    for (let index = contextStart; index < effectiveVisibleStart; index += 1) {
      const row = allChartItems[index];
      low = Math.min(low, getNumericField(row, "low") ?? Infinity);
      high = Math.max(high, getNumericField(row, "high") ?? -Infinity);
    }
    return [low, high].filter(Number.isFinite);
  }, [allChartItems, effectiveVisibleStart, effectiveVisibleBarCount]);
  const chartPeriod: ChartPeriod =
    effectiveVisibleBarCount > 1800
      ? "季线"
      : effectiveVisibleBarCount > 1000
        ? "月线"
        : effectiveVisibleBarCount > 240
          ? "周线"
          : "日线";
  const displayedChartPeriod =
    !detailLoading && totalChartItems > 0 ? chartPeriod : null;
  const [previousChartPeriod, setPreviousChartPeriod] =
    useState(displayedChartPeriod);
  const [chartPeriodNotice, setChartPeriodNotice] =
    useState<ChartPeriod | null>(null);
  if (previousChartPeriod !== displayedChartPeriod) {
    setPreviousChartPeriod(displayedChartPeriod);
    setChartPeriodNotice(previousChartPeriod ? displayedChartPeriod : null);
  }
  useEffect(() => {
    if (!chartPeriodNotice) return;

    const timer = window.setTimeout(() => setChartPeriodNotice(null), 2000);
    return () => window.clearTimeout(timer);
  }, [chartPeriodNotice]);
  const periodKeys = useMemo(() => {
    if (chartPeriod === "日线") return null;

    return allChartItems.map((row) => {
      const date = row.trade_date.replaceAll("-", "");
      const year = Number(date.slice(0, 4));
      const month = Number(date.slice(4, 6)) - 1;
      if (chartPeriod === "周线") {
        const day = Date.UTC(year, month, Number(date.slice(6, 8))) / 86400000;
        // The Unix epoch was a Thursday. Adding three days starts buckets on Monday.
        return Math.floor((day + 3) / 7);
      }
      return chartPeriod === "月线"
        ? year * 12 + month
        : year * 4 + Math.floor(month / 3);
    });
  }, [allChartItems, chartPeriod]);
  const {
    dailyItems,
    chartItems,
    barRanges,
    dailyToBar,
    aggregatedBarCloseDates,
  } = useMemo(() => {
    const dailyItems = allChartItems.slice(
      effectiveVisibleStart,
      effectiveVisibleStart + effectiveVisibleBarCount,
    );
    const barRanges: { start: number; end: number }[] = [];
    const dailyToBar: number[] = [];
    let previousPeriodKey: number | null = null;
    dailyItems.forEach((_, index) => {
      const dailyIndex = effectiveVisibleStart + index;
      const periodKey = periodKeys?.[dailyIndex] ?? dailyIndex;
      if (periodKey === previousPeriodKey) {
        barRanges[barRanges.length - 1].end = dailyIndex;
      } else {
        barRanges.push({ start: dailyIndex, end: dailyIndex });
        previousPeriodKey = periodKey;
      }
      dailyToBar.push(barRanges.length - 1);
    });
    if (!periodKeys) {
      return {
        dailyItems,
        chartItems: dailyItems,
        barRanges,
        dailyToBar,
        aggregatedBarCloseDates: null,
      };
    }

    const aggregatedBarCloseDates = new Set<string>();
    const chartItems = barRanges.map(({ start, end }): DetailKlineRow => {
      const first = allChartItems[start];
      const last = allChartItems[end];
      aggregatedBarCloseDates.add(last.trade_date);
      const row: DetailKlineRow = {
        ...last,
        open: first.open,
        high: null,
        low: null,
        vol: null,
        virtual_vol: null,
        amount: null,
        tor: null,
        realtime_color_hint: null,
      };
      let realtimeVirtualDelta: number | null = null;
      for (let index = start; index <= end; index += 1) {
        const daily = allChartItems[index];
        const high = getNumericField(daily, "high");
        const low = getNumericField(daily, "low");
        if (high !== null) row.high = Math.max(row.high ?? high, high);
        if (low !== null) row.low = Math.min(row.low ?? low, low);
        for (const key of ["vol", "amount", "tor"] as const) {
          const value = getNumericField(daily, key);
          if (value !== null) row[key] = (row[key] ?? 0) + value;
        }
        if (daily.is_realtime) {
          const dailyVol = getNumericField(daily, "vol");
          const dailyVirtualVol = getNumericField(daily, "virtual_vol");
          if (
            dailyVol !== null &&
            dailyVirtualVol !== null &&
            dailyVirtualVol > 0
          ) {
            realtimeVirtualDelta = dailyVirtualVol - dailyVol;
          }
        }
      }
      if (realtimeVirtualDelta !== null && typeof row.vol === "number") {
        row.virtual_vol = Math.max(row.vol, row.vol + realtimeVirtualDelta);
      }
      const previousClose =
        start > 0 ? getNumericField(allChartItems[start - 1], "close") : null;
      const close = getNumericField(last, "close");
      row.__tooltip_price_change_pct =
        previousClose && close !== null
          ? (close / previousClose - 1) * 100
          : null;
      row.__tooltip_price_open = row.open;
      row.__tooltip_price_high = row.high;
      row.__tooltip_price_low = row.low;
      row.__tooltip_price_close = row.close;
      row.__tooltip_price_turnover = row.tor;
      return row;
    });
    return {
      dailyItems,
      chartItems,
      barRanges,
      dailyToBar,
      aggregatedBarCloseDates,
    };
  }, [
    allChartItems,
    periodKeys,
    effectiveVisibleStart,
    effectiveVisibleBarCount,
  ]);
  const focusedBarIndex = chartFocus
    ? dailyToBar[chartFocus.absoluteIndex - effectiveVisibleStart]
    : undefined;
  const selectedCyqTradeDate =
    chartItems[focusedBarIndex ?? chartItems.length - 1]?.trade_date ??
    (resolvedTradeDate !== "--" ? resolvedTradeDate : null);
  useEffect(() => {
    if (selectedCyqTradeDate) onSelectedDateChange?.(selectedCyqTradeDate);
  }, [selectedCyqTradeDate, onSelectedDateChange]);
  const detailCyqData = useMemo(() => {
    if (chipData) return chipData;
    const windows = detailCyqWindows.filter(
      (data) =>
        data.resolved_ts_code === resolvedTsCode &&
        data.model === detailCyqModel,
    );
    return (
      windows.find(
        (data) =>
          selectedCyqTradeDate &&
          isCyqWindowCovered(data, selectedCyqTradeDate),
      ) ??
      windows[0] ??
      null
    );
  }, [
    chipData,
    detailCyqWindows,
    resolvedTsCode,
    detailCyqModel,
    selectedCyqTradeDate,
  ]);
  const detailCyqSnapshots =
    detailCyqData?.resolved_ts_code === resolvedTsCode &&
    detailCyqData.model === detailCyqModel
      ? detailCyqData.snapshots
      : EMPTY_CYQ_SNAPSHOTS;
  useEffect(() => {
    if (
      chipData ||
      !detailCyqVisible ||
      !selectedCyqTradeDate ||
      resolvedTsCode === "--" ||
      !sourcePathTrimmed
    ) {
      return;
    }
    if (
      detailCyqData?.resolved_ts_code === resolvedTsCode &&
      detailCyqData.model === detailCyqModel &&
      isCyqWindowCovered(detailCyqData, selectedCyqTradeDate)
    ) {
      return;
    }
    if (detailCyqLoading) return;
    // Debounce before starting, then let the single in-flight batch finish and cache it.
    const timer = window.setTimeout(() => {
      void loadDetailCyq(
        sourcePathTrimmed,
        resolvedTsCode,
        detailCyqModel,
        selectedCyqTradeDate,
      );
    }, 120);
    return () => {
      window.clearTimeout(timer);
    };
  }, [
    chipData,
    detailCyqData,
    detailCyqLoading,
    detailCyqSnapshots,
    detailCyqVisible,
    detailCyqModel,
    loadDetailCyq,
    resolvedTsCode,
    selectedCyqTradeDate,
    sourcePathTrimmed,
  ]);
  const selectedCyqSnapshot = useMemo(() => {
    const index = findCyqSnapshotIndexForTradeDate(
      detailCyqSnapshots,
      selectedCyqTradeDate,
    );
    if (
      (detailCyqData?.has_earlier_snapshots &&
        index < DETAIL_CYQ_SCALE_WINDOW_DAYS - 1) ||
      (detailCyqData?.has_later_snapshots &&
        selectedCyqTradeDate &&
        selectedCyqTradeDate >
          detailCyqSnapshots[detailCyqSnapshots.length - 1]?.trade_date)
    ) {
      return null;
    }
    return findCyqSnapshotForTradeDate(
      detailCyqSnapshots,
      selectedCyqTradeDate,
    );
  }, [
    detailCyqData?.has_earlier_snapshots,
    detailCyqData?.has_later_snapshots,
    detailCyqSnapshots,
    selectedCyqTradeDate,
  ]);
  const detailCyqCostSeries = useMemo<DetailCyqCostPoint[]>(() => {
    if (detailCyqData?.cost_series && detailCyqData.cost_series.length > 0) {
      return detailCyqData.cost_series;
    }
    return detailCyqSnapshots.flatMap((snapshot) => {
      const mainAvgCost =
        typeof snapshot.main_avg_cost === "number" &&
        Number.isFinite(snapshot.main_avg_cost) &&
        snapshot.main_avg_cost > 0
          ? snapshot.main_avg_cost
          : null;
      const mainKnownTotal =
        typeof snapshot.main_known_total === "number" &&
        Number.isFinite(snapshot.main_known_total) &&
        snapshot.main_known_total >= 0
          ? snapshot.main_known_total
          : null;
      return mainAvgCost !== null || mainKnownTotal !== null
        ? [
            {
              trade_date: snapshot.trade_date,
              main_avg_cost: mainAvgCost,
              main_known_total: mainKnownTotal,
            },
          ]
        : [];
    });
  }, [detailCyqData?.cost_series, detailCyqSnapshots]);
  const cyqScaleMaxChips = useMemo(() => {
    const mixedMaxima = detailCyqSnapshots.map((snapshot) =>
      getCyqSnapshotMaxChip(snapshot, "mixed"),
    );
    const holderMaxima =
      detailCyqHolderView === "mixed"
        ? mixedMaxima
        : detailCyqSnapshots.map((snapshot) =>
            getCyqSnapshotMaxChip(snapshot, detailCyqHolderView),
          );
    return mixedMaxima.map((_, index) => {
      const start = Math.max(0, index - DETAIL_CYQ_SCALE_WINDOW_DAYS + 1);
      const mixedMax = Math.max(...mixedMaxima.slice(start, index + 1));
      return mixedMax > 0
        ? mixedMax
        : Math.max(...holderMaxima.slice(start, index + 1));
    });
  }, [detailCyqHolderView, detailCyqSnapshots]);
  const cyqScaleMaxChip =
    cyqScaleMaxChips[
      findCyqSnapshotIndexForTradeDate(detailCyqSnapshots, selectedCyqTradeDate)
    ] ?? 0;
  const chartLayoutSlotCount =
    chartPeriod === "日线" &&
    effectiveVisibleBarCount === totalChartItems &&
    totalChartItems > 0
      ? Math.max(chartItems.length, CHART_MIN_RIGHT_ALIGNED_SLOTS)
      : chartItems.length;
  const panels = useMemo(
    () => (kline?.panels?.length ? kline.panels : buildDefaultPanels()),
    [kline?.panels],
  );
  const mainChartPanel = panels.find(isMainChartPanel) ?? panels[0];
  const indicatorPanels = panels.filter((panel) => panel !== mainChartPanel);
  const volumePanel =
    indicatorPanels.find((panel) => panel.key === "volume") ??
    indicatorPanels.find((panel) =>
      panel.series?.some(
        (series) => series.key === "vol" && series.kind === "bar",
      ),
    );
  const sideIndicators = indicatorPanels
    .filter((panel) => panel !== volumePanel)
    .slice(0, 4);
  const useSideIndicator = chartLandscape && chartLayoutWidth >= 760;
  const leftPanelCount = volumePanel ? 2 : 1;
  const visiblePanels = useSideIndicator
    ? [mainChartPanel, ...(volumePanel ? [volumePanel] : []), ...sideIndicators]
    : panels;
  const annotationProviderContext = useMemo(
    () => ({
      sourcePath: sourcePathTrimmed,
      tsCode: resolvedTsCode !== "--" ? resolvedTsCode : undefined,
      startTradeDate: allChartItems[0]?.trade_date,
      endTradeDate: allChartItems[allChartItems.length - 1]?.trade_date,
      indicator: {
        panels,
        rows: allChartItems,
      },
    }),
    [allChartItems, panels, resolvedTsCode, sourcePathTrimmed],
  );
  const { layers: annotationLayers } = useDetailAnnotationProviders(
    DETAIL_ANNOTATION_PROVIDERS,
    annotationProviderContext,
  );
  const { shouldReserveCyqPanelWidth, chartShellHeight, chartTemplateRows } =
    useMemo(() => {
      const shouldReserveCyqPanelWidth =
        detailCyqVisible &&
        panels.some((panel) => isInteractivePricePanel(panel));
      const chartMainPanelHeight = chartLayoutWidth * chartMainWidthRatio;
      const chartIndicatorPanelBaseHeight =
        (chartLayoutWidth * chartIndicatorWidthRatio) /
        DEFAULT_INDICATOR_PANEL_COUNT;
      const chartPanelHeights = useSideIndicator
        ? [
            chartMainPanelHeight,
            ...(volumePanel ? [chartIndicatorPanelBaseHeight] : []),
          ]
        : buildChartPanelHeights(
            panels,
            chartMainPanelHeight,
            chartIndicatorPanelBaseHeight,
          );
      const chartShellHeight =
        chartPanelHeights.reduce((sum, panelHeight) => sum + panelHeight, 0) +
        Math.max(0, chartPanelHeights.length - 1) * CHART_PANEL_GAP_PX;
      const chartTemplateRows = chartPanelHeights
        .map((height) => `${height.toFixed(2)}px`)
        .join(" ");
      return {
        shouldReserveCyqPanelWidth,
        chartShellHeight,
        chartTemplateRows,
      };
    }, [
      panels,
      useSideIndicator,
      volumePanel,
      detailCyqVisible,
      chartLayoutWidth,
      chartMainWidthRatio,
      chartIndicatorWidthRatio,
    ]);
  const shouldShowCyqSummary =
    detailCyqVisible &&
    shouldReserveCyqPanelWidth &&
    selectedCyqSnapshot !== null;
  const watermarkName = kline?.watermark_name ?? overviewName ?? "个股详情";
  const watermarkCode = kline?.watermark_code ?? splitTsCode(resolvedTsCode);

  const chartAnchorTradeDate = quoteTradeDate?.trim() || resolvedTradeDate;

  const chartRangeText =
    dailyItems.length > 0
      ? `${dailyItems[0].trade_date} -> ${dailyItems[dailyItems.length - 1].trade_date}`
      : "--";
  const cyqToggleTitle = detailCyqLoading
    ? "筹码分布加载中..."
    : detailCyqError
      ? detailCyqError
      : detailCyqVisible
        ? `隐藏${detailCyqModel === "chen" ? "新" : "旧"}筹码分布${selectedCyqTradeDate ? `（${selectedCyqTradeDate}）` : ""}`
        : `显示${detailCyqModel === "chen" ? "新" : "旧"}筹码分布`;

  const intervalStatsSections = useMemo(
    () => buildIntervalStatsSections(allChartItems, chartIntervalSelection),
    [allChartItems, chartIntervalSelection],
  );
  const chartIntervalSelecting =
    chartIntervalMode && chartIntervalSelection === null;
  const chartIntervalButtonLabel = chartIntervalSelection
    ? "关闭区间"
    : chartIntervalSelecting
      ? "选择区间中..."
      : "区间统计";

  const closeChartIntervalPanel = useCallback(() => {
    setChartIntervalMode(false);
    setChartIntervalSelection(null);
    setChartIntervalDraftSelection(null);
    setChartIntervalPanelOpen(false);
    setActiveIntervalContext(null);
    setPendingIntervalRestore(null);
    setChartIntervalNotice("");
  }, [setActiveIntervalContext, setPendingIntervalRestore]);

  const openChartIntervalMode = useCallback(() => {
    if (totalChartItems === 0) {
      return;
    }

    setChartIntervalMode(true);
    setChartFocus(null);
    setChartIntervalDraftSelection(null);
    setChartIntervalNotice("");
    if (chartIntervalSelection) {
      setChartIntervalPanelOpen(true);
      return;
    }

    setChartIntervalPanelOpen(false);
    setChartIntervalNotice("请在主K图上拖拽选择区间");
  }, [chartIntervalSelection, totalChartItems, setChartFocus]);

  const toggleChartIntervalMode = useCallback(() => {
    if (
      chartIntervalMode ||
      chartIntervalSelection ||
      chartIntervalDraftSelection
    ) {
      closeChartIntervalPanel();
      return;
    }

    setChartIntervalMode(true);
    setChartFocus(null);
    setChartIntervalPanelOpen(false);
    setChartIntervalNotice("请在主K图上拖拽选择区间");
  }, [
    chartIntervalDraftSelection,
    chartIntervalMode,
    chartIntervalSelection,
    closeChartIntervalPanel,
    setChartFocus,
  ]);

  useEffect(() => {
    if (detailLoading) return;

    const chartKey = [
      sourcePathTrimmed,
      resolvedTsCode,
      resolvedTradeDate,
      chartAnchorTradeDate,
      allChartItems[0]?.trade_date,
    ].join("|");
    if (initializedChartKeyRef.current === chartKey && !pendingIntervalRestore)
      return;

    initializedChartKeyRef.current = chartKey;
    cancelChartPointerMove();
    if (totalChartItems === 0) {
      chartDragRef.current = null;
      setVisibleBarCount(defaultVisibleBars);
      setVisibleStartIndex(0);
      setChartFocus(null);
      setChartIntervalSelection(null);
      setChartIntervalDraftSelection(null);
      setChartIntervalPanelOpen(false);
      if (pendingIntervalRestore) {
        setChartIntervalNotice("区间超出当前图表窗口，已回退为单参考日。");
        setActiveIntervalContext(null);
        setChartIntervalMode(false);
        setPendingIntervalRestore(null);
      }
      return;
    }

    const nextVisibleBarCount = clampNumber(
      defaultVisibleBars,
      Math.min(CHART_VISIBLE_BARS_MIN, totalChartItems),
      totalChartItems,
    );
    const referenceIndex = allChartItems.findIndex(
      (item) => item.trade_date === chartAnchorTradeDate,
    );
    const nextVisibleStart =
      referenceIndex >= 0
        ? clampNumber(
            referenceIndex - Math.floor(nextVisibleBarCount / 2),
            0,
            totalChartItems - nextVisibleBarCount,
          )
        : Math.max(totalChartItems - nextVisibleBarCount, 0);

    if (pendingIntervalRestore) {
      const resolvedIntervalRestore = resolveIntervalRestore(
        allChartItems,
        pendingIntervalRestore,
      );
      if (resolvedIntervalRestore) {
        const intervalBarCount =
          resolvedIntervalRestore.endAbsoluteIndex -
          resolvedIntervalRestore.startAbsoluteIndex +
          1;
        const restoredVisibleBarCount = clampNumber(
          Math.max(defaultVisibleBars, intervalBarCount + 20),
          Math.min(CHART_VISIBLE_BARS_MIN, totalChartItems),
          totalChartItems,
        );
        const intervalMidpoint = Math.floor(
          (resolvedIntervalRestore.startAbsoluteIndex +
            resolvedIntervalRestore.endAbsoluteIndex) /
            2,
        );
        const restoredVisibleStart = clampNumber(
          intervalMidpoint - Math.floor(restoredVisibleBarCount / 2),
          0,
          totalChartItems - restoredVisibleBarCount,
        );

        chartDragRef.current = null;
        setVisibleBarCount(restoredVisibleBarCount);
        setVisibleStartIndex(restoredVisibleStart);
        setChartFocus(null);
        setActiveIntervalContext({
          startTradeDate: resolvedIntervalRestore.startTradeDate,
          endTradeDate: resolvedIntervalRestore.endTradeDate,
        });
        setChartIntervalMode(true);
        setChartIntervalSelection(resolvedIntervalRestore);
        setChartIntervalDraftSelection(null);
        setChartIntervalPanelOpen(true);
        setChartIntervalNotice(
          buildIntervalRestoreNotice(
            pendingIntervalRestore,
            resolvedIntervalRestore,
          ),
        );
        setPendingIntervalRestore(null);
        return;
      }

      setChartIntervalNotice("区间超出当前图表窗口，已回退为单参考日。");
      setActiveIntervalContext(null);
      setChartIntervalMode(false);
      setChartIntervalSelection(null);
      setChartIntervalDraftSelection(null);
      setChartIntervalPanelOpen(false);
      setPendingIntervalRestore(null);
    }

    chartDragRef.current = null;
    setVisibleBarCount(nextVisibleBarCount);
    setVisibleStartIndex(nextVisibleStart);
    setChartFocus(null);
  }, [
    cancelChartPointerMove,
    setChartFocus,
    allChartItems,
    resolvedTradeDate,
    resolvedTsCode,
    detailLoading,
    sourcePathTrimmed,
    pendingIntervalRestore,
    setPendingIntervalRestore,
    setActiveIntervalContext,
    chartAnchorTradeDate,
    defaultVisibleBars,
    totalChartItems,
  ]);

  useEffect(() => {
    const updateChartLayoutWidth = () => {
      const cardWidth = chartCardRef.current?.getBoundingClientRect().width;
      const nextWidth =
        typeof cardWidth === "number" && cardWidth > 0
          ? cardWidth
          : window.innerWidth;
      setChartLayoutWidth(nextWidth);
      setChartLandscape(window.innerWidth > window.innerHeight);
    };

    updateChartLayoutWidth();
    window.addEventListener("resize", updateChartLayoutWidth);

    const card = chartCardRef.current;
    const observer =
      typeof ResizeObserver === "undefined" || !card
        ? null
        : new ResizeObserver(() => {
            updateChartLayoutWidth();
          });
    if (observer && card) {
      observer.observe(card);
    }

    return () => {
      window.removeEventListener("resize", updateChartLayoutWidth);
      observer?.disconnect();
    };
  }, [chartCardRef]);

  useEffect(() => {
    const onStorage = (event: StorageEvent) => {
      if (
        event.key === null ||
        event.key === "lh_chart_main_width_ratio_v1" ||
        event.key === "lh_chart_indicator_width_ratio_v1"
      ) {
        setChartMainWidthRatio(readStoredChartMainWidthRatio());
        setChartIndicatorWidthRatio(readStoredChartIndicatorWidthRatio());
      }
    };

    setChartMainWidthRatio(readStoredChartMainWidthRatio());
    setChartIndicatorWidthRatio(readStoredChartIndicatorWidthRatio());
    window.addEventListener("storage", onStorage);
    return () => {
      window.removeEventListener("storage", onStorage);
    };
  }, []);

  useLayoutEffect(() => {
    if (detailLoading) {
      return;
    }

    const pendingScroll = pendingPageScrollRef.current;
    if (!pendingScroll) {
      return;
    }

    const contentElement = getContentScrollElement();
    const chartRect = chartCardRef.current?.getBoundingClientRect();
    const currentChartEdgeOffset =
      pendingScroll.chartEdge === "bottom"
        ? chartRect?.bottom
        : pendingScroll.chartEdge === "top"
          ? chartRect?.top
          : undefined;
    const scrollDelta =
      currentChartEdgeOffset !== undefined &&
      pendingScroll.chartEdgeViewportOffset !== null
        ? currentChartEdgeOffset - pendingScroll.chartEdgeViewportOffset
        : null;
    if (contentElement) {
      contentElement.scrollTo({
        left: pendingScroll.left,
        top:
          scrollDelta === null
            ? pendingScroll.top
            : contentElement.scrollTop + scrollDelta,
      });
    } else {
      window.scrollTo(
        pendingScroll.left,
        scrollDelta === null ? pendingScroll.top : window.scrollY + scrollDelta,
      );
    }
    if (!detailIndicatorsLoading && !detailIntradayPending) {
      pendingPageScrollRef.current = null;
    }
  }, [
    chartCardRef,
    pendingPageScrollRef,
    chartShellHeight,
    detailIndicatorsLoading,
    detailIntradayPending,
    detailIntradayReadyKey,
    detailLoading,
    resolvedTradeDate,
    resolvedTsCode,
  ]);

  function setChartZoom(nextCount: number) {
    if (totalChartItems === 0) {
      return;
    }

    const resolvedCount = clampNumber(
      nextCount,
      minVisibleBars,
      totalChartItems,
    );
    const currentEnd = effectiveVisibleStart + effectiveVisibleBarCount;
    setVisibleBarCount(resolvedCount);
    setVisibleStartIndex(
      clampNumber(
        currentEnd - resolvedCount,
        0,
        totalChartItems - resolvedCount,
      ),
    );
  }

  function setChartZoomAnchored(
    nextCount: number,
    anchorAbsoluteIndex: number,
    anchorRatio: number,
  ) {
    if (totalChartItems === 0) {
      return;
    }

    const resolvedCount = clampNumber(
      Math.round(nextCount),
      minVisibleBars,
      totalChartItems,
    );
    const nextMaxVisibleStart = Math.max(totalChartItems - resolvedCount, 0);
    const resolvedAnchorRatio = clampNumber(anchorRatio, 0, 1);
    const nextVisibleStart = clampNumber(
      Math.round(
        anchorAbsoluteIndex -
          resolvedAnchorRatio * Math.max(resolvedCount - 1, 0),
      ),
      0,
      nextMaxVisibleStart,
    );

    setVisibleBarCount(resolvedCount);
    setVisibleStartIndex(nextVisibleStart);
  }

  function getChartTouchPointers(panelKey: string) {
    return [...chartTouchPointersRef.current.values()].filter(
      (pointer) => pointer.panelKey === panelKey,
    );
  }

  function getChartPointerDistance(
    firstPointer: ChartTouchPointer,
    secondPointer: ChartTouchPointer,
  ) {
    return Math.hypot(
      secondPointer.clientX - firstPointer.clientX,
      secondPointer.clientY - firstPointer.clientY,
    );
  }

  function resolveZoomAnchor(viewport: HTMLDivElement, clientX: number) {
    if (chartItems.length === 0) return null;

    const rect = getChartViewportContentRect(viewport);
    if (rect.width <= 0) return null;

    const chartX = ((clientX - rect.left) / rect.width) * CHART_VIEWBOX_WIDTH;
    const plotWidth = getChartKlinePlotWidth(
      viewport.dataset.reserveCyqWidth === "true",
    );
    const leadingSlotCount = chartLayoutSlotCount - chartItems.length;
    const visiblePosition = clampNumber(
      ((chartX - CHART_MARGIN.left) / plotWidth) * chartLayoutSlotCount -
        leadingSlotCount,
      0,
      chartItems.length,
    );
    const barIndex = Math.min(
      Math.floor(visiblePosition),
      barRanges.length - 1,
    );
    const range = barRanges[barIndex];
    const dailyPosition = clampNumber(
      range.start +
        (visiblePosition - barIndex) * (range.end - range.start + 1),
      effectiveVisibleStart,
      effectiveVisibleStart + effectiveVisibleBarCount - 1,
    );
    return {
      absoluteIndex: dailyPosition,
      ratio:
        effectiveVisibleBarCount <= 1
          ? 1
          : (dailyPosition - effectiveVisibleStart) /
            (effectiveVisibleBarCount - 1),
    };
  }

  function startChartPinch(
    panelKey: string,
    viewport: HTMLDivElement,
    pointers: ChartTouchPointer[],
  ) {
    if (totalChartItems === 0 || pointers.length < 2) {
      return false;
    }

    const [firstPointer, secondPointer] = pointers;
    const midpointX = (firstPointer.clientX + secondPointer.clientX) / 2;
    const anchor = resolveZoomAnchor(viewport, midpointX);
    if (!anchor) {
      return false;
    }

    chartPinchRef.current = {
      panelKey,
      pointerIds: [firstPointer.pointerId, secondPointer.pointerId],
      startDistance: Math.max(
        getChartPointerDistance(firstPointer, secondPointer),
        CHART_PINCH_MIN_DISTANCE,
      ),
      startVisibleBarCount: effectiveVisibleBarCount,
      startAnchorAbsoluteIndex: anchor.absoluteIndex,
      startAnchorRatio: anchor.ratio,
    };
    chartDragRef.current = null;
    setChartFocus(null);
    setChartIntervalDraftSelection(null);
    setChartIntervalPanelOpen(false);
    return true;
  }

  function updateChartPinchZoom(pointerId: number) {
    const pinchState = chartPinchRef.current;
    if (!pinchState || !pinchState.pointerIds.includes(pointerId)) {
      return false;
    }

    const [firstPointerId, secondPointerId] = pinchState.pointerIds;
    const firstPointer = chartTouchPointersRef.current.get(firstPointerId);
    const secondPointer = chartTouchPointersRef.current.get(secondPointerId);
    if (!firstPointer || !secondPointer) {
      chartPinchRef.current = null;
      return true;
    }

    const distance = Math.max(
      getChartPointerDistance(firstPointer, secondPointer),
      CHART_PINCH_MIN_DISTANCE,
    );
    const scale = distance / pinchState.startDistance;
    if (!Number.isFinite(scale) || scale <= 0) {
      return true;
    }

    setChartZoomAnchored(
      pinchState.startVisibleBarCount / scale,
      pinchState.startAnchorAbsoluteIndex,
      pinchState.startAnchorRatio,
    );
    return true;
  }

  function zoomChartFromWheel(
    viewport: HTMLDivElement,
    clientX: number,
    deltaY: number,
  ) {
    const anchor = resolveZoomAnchor(viewport, clientX);
    if (!anchor) {
      return false;
    }

    setChartZoomAnchored(
      effectiveVisibleBarCount * Math.exp(deltaY * CHART_WHEEL_ZOOM_FACTOR),
      anchor.absoluteIndex,
      anchor.ratio,
    );
    return true;
  }

  const handleNativeChartWheel = useEffectEvent((event: WheelEvent) => {
    if (!event.ctrlKey && !event.metaKey) return;

    const targetElement = event.target instanceof Element ? event.target : null;
    const viewport =
      targetElement?.closest<HTMLDivElement>(".details-chart-viewport") ?? null;
    if (!viewport || !chartCardRef.current?.contains(viewport)) return;

    event.preventDefault();
    if (totalChartItems === 0) return;
    zoomChartFromWheel(viewport, event.clientX, event.deltaY);
  });

  useEffect(() => {
    const chartCard = chartCardRef.current;
    if (!chartCard) return;

    chartCard.addEventListener("wheel", handleNativeChartWheel, {
      passive: false,
    });
    return () => {
      chartCard.removeEventListener("wheel", handleNativeChartWheel);
    };
  }, [chartCardRef]);

  function buildChartFocus(
    panelKey: string,
    viewport: HTMLDivElement,
    clientX: number,
    clientY: number,
    pinned: boolean,
  ) {
    const pointer = buildChartPointerSnapshot(
      viewport,
      clientX,
      clientY,
      chartItems.length,
      chartLayoutSlotCount,
      viewport.dataset.reserveCyqWidth === "true",
    );
    if (!pointer) {
      return null;
    }

    return {
      absoluteIndex: barRanges[pointer.visibleIndex].end,
      panelKey,
      cursorYPercent: pointer.cursorYPercent,
      pinned,
    };
  }

  function buildChartIntervalSelection(
    viewport: HTMLDivElement,
    clientX: number,
    clientY: number,
    anchorAbsoluteIndex: number,
  ) {
    const pointer = buildChartPointerSnapshot(
      viewport,
      clientX,
      clientY,
      chartItems.length,
      chartLayoutSlotCount,
      shouldReserveCyqPanelWidth,
    );
    if (!pointer) {
      return null;
    }

    const anchorRange =
      barRanges[dailyToBar[anchorAbsoluteIndex - effectiveVisibleStart]];
    const pointerRange = barRanges[pointer.visibleIndex];
    if (!anchorRange) return null;
    return buildIntervalSelectionFromAbsoluteIndices(
      allChartItems,
      Math.min(anchorRange.start, pointerRange.start),
      Math.max(anchorRange.end, pointerRange.end),
    );
  }

  function buildAdjustedChartIntervalSelection(
    viewport: HTMLDivElement,
    clientX: number,
    clientY: number,
    fixedAbsoluteIndex: number,
    side: ChartIntervalAdjustSide,
  ) {
    const pointer = buildChartPointerSnapshot(
      viewport,
      clientX,
      clientY,
      chartItems.length,
      chartLayoutSlotCount,
      shouldReserveCyqPanelWidth,
    );
    if (!pointer) {
      return null;
    }

    const pointerRange = barRanges[pointer.visibleIndex];
    const nextStartAbsoluteIndex =
      side === "start"
        ? Math.min(pointerRange.start, fixedAbsoluteIndex)
        : fixedAbsoluteIndex;
    const nextEndAbsoluteIndex =
      side === "end"
        ? Math.max(pointerRange.end, fixedAbsoluteIndex)
        : fixedAbsoluteIndex;

    return buildIntervalSelectionFromAbsoluteIndices(
      allChartItems,
      nextStartAbsoluteIndex,
      nextEndAbsoluteIndex,
    );
  }

  function buildMovedChartIntervalSelection(
    viewport: HTMLDivElement,
    clientX: number,
    clientY: number,
    anchorAbsoluteIndex: number,
    moveSelectionStartAbsoluteIndex: number,
    moveSelectionEndAbsoluteIndex: number,
  ) {
    const pointer = buildChartPointerSnapshot(
      viewport,
      clientX,
      clientY,
      chartItems.length,
      chartLayoutSlotCount,
      shouldReserveCyqPanelWidth,
    );
    if (!pointer || allChartItems.length === 0) {
      return null;
    }

    const pointerAbsoluteIndex = barRanges[pointer.visibleIndex].end;
    const delta = pointerAbsoluteIndex - anchorAbsoluteIndex;
    const span = Math.max(
      0,
      moveSelectionEndAbsoluteIndex - moveSelectionStartAbsoluteIndex,
    );
    const maxStartAbsoluteIndex = Math.max(0, allChartItems.length - 1 - span);
    const nextStartAbsoluteIndex = clampNumber(
      moveSelectionStartAbsoluteIndex + delta,
      0,
      maxStartAbsoluteIndex,
    );
    const nextEndAbsoluteIndex = nextStartAbsoluteIndex + span;

    return buildIntervalSelectionFromAbsoluteIndices(
      allChartItems,
      nextStartAbsoluteIndex,
      nextEndAbsoluteIndex,
    );
  }

  function onChartPointerDown(
    panelKey: string,
    event: ReactPointerEvent<HTMLDivElement>,
  ) {
    flushChartPointerMove();
    if (event.pointerType === "mouse" && event.button !== 0) {
      return;
    }

    const rect = event.currentTarget.getBoundingClientRect();
    if (rect.width <= 0) {
      return;
    }

    if (event.pointerType === "touch") {
      chartTouchPointersRef.current.set(event.pointerId, {
        pointerId: event.pointerId,
        panelKey,
        clientX: event.clientX,
        clientY: event.clientY,
      });
      try {
        event.currentTarget.setPointerCapture(event.pointerId);
      } catch {
        // Ignore browsers that do not support pointer capture for this target.
      }

      const touchPointers = getChartTouchPointers(panelKey);
      if (touchPointers.length >= 2) {
        event.preventDefault();
        startChartPinch(
          panelKey,
          event.currentTarget,
          touchPointers.slice(0, 2),
        );
        return;
      }
    }

    const isTouchPointer = event.pointerType !== "mouse";
    let anchorAbsoluteIndex: number | undefined;
    let moveSelectionStartAbsoluteIndex: number | undefined;
    let moveSelectionEndAbsoluteIndex: number | undefined;
    let intervalStartedOutsideSelection = false;
    const panOrTap = maxVisibleStart > 0 ? "pan" : "tap";
    const mode =
      panelKey === "price" && chartIntervalMode
        ? (() => {
            const dragTarget = detectChartIntervalDragTarget(
              event.currentTarget,
              event.clientX,
              chartIntervalSelection
                ? dailyToBar[
                    chartIntervalSelection.startAbsoluteIndex -
                      effectiveVisibleStart
                  ]
                : undefined,
              chartIntervalSelection
                ? dailyToBar[
                    chartIntervalSelection.endAbsoluteIndex -
                      effectiveVisibleStart
                  ]
                : undefined,
              chartItems.length,
              chartLayoutSlotCount,
              shouldReserveCyqPanelWidth,
            );
            if (dragTarget && chartIntervalSelection && dragTarget !== "move") {
              anchorAbsoluteIndex =
                dragTarget === "start"
                  ? chartIntervalSelection.endAbsoluteIndex
                  : chartIntervalSelection.startAbsoluteIndex;
              setChartIntervalDraftSelection(chartIntervalSelection);
              setChartIntervalPanelOpen(false);
              setChartFocus(null);
              return dragTarget === "start"
                ? "interval-adjust-start"
                : "interval-adjust-end";
            }

            if (dragTarget === "move" && chartIntervalSelection) {
              const pointer = buildChartPointerSnapshot(
                event.currentTarget,
                event.clientX,
                event.clientY,
                chartItems.length,
                chartLayoutSlotCount,
                shouldReserveCyqPanelWidth,
              );
              if (!pointer) {
                return "interval-select" as const;
              }

              anchorAbsoluteIndex = barRanges[pointer.visibleIndex].end;
              moveSelectionStartAbsoluteIndex =
                chartIntervalSelection.startAbsoluteIndex;
              moveSelectionEndAbsoluteIndex =
                chartIntervalSelection.endAbsoluteIndex;
              setChartIntervalDraftSelection(chartIntervalSelection);
              setChartIntervalPanelOpen(false);
              setChartFocus(null);
              return "interval-move" as const;
            }

            const pointer = buildChartPointerSnapshot(
              event.currentTarget,
              event.clientX,
              event.clientY,
              chartItems.length,
              chartLayoutSlotCount,
              shouldReserveCyqPanelWidth,
            );
            if (!pointer) {
              return "interval-select" as const;
            }

            const range = barRanges[pointer.visibleIndex];
            anchorAbsoluteIndex = range.end;
            const intervalSelection = buildIntervalSelectionFromAbsoluteIndices(
              allChartItems,
              range.start,
              range.end,
            );
            intervalStartedOutsideSelection = chartIntervalSelection !== null;
            if (intervalSelection && !intervalStartedOutsideSelection) {
              setChartIntervalDraftSelection(intervalSelection);
              setChartIntervalPanelOpen(false);
              setChartFocus(null);
            }
            return "interval-select" as const;
          })()
        : chartFocus?.pinned
          ? isTouchPointer &&
            !isPointerNearChartFocus(
              event.currentTarget,
              event.clientX,
              dailyToBar[chartFocus.absoluteIndex - effectiveVisibleStart],
              chartItems.length,
              chartLayoutSlotCount,
              event.currentTarget.dataset.reserveCyqWidth === "true",
            )
            ? useSideIndicator && maxVisibleStart > 0
              ? "pan-dismiss"
              : "dismiss"
            : "focus"
          : panOrTap;

    if (mode === "interval-select" && anchorAbsoluteIndex === undefined) {
      setChartIntervalDraftSelection(null);
      return;
    }
    if (
      (mode === "interval-adjust-start" || mode === "interval-adjust-end") &&
      anchorAbsoluteIndex === undefined
    ) {
      setChartIntervalDraftSelection(null);
      return;
    }
    if (
      mode === "interval-move" &&
      (anchorAbsoluteIndex === undefined ||
        moveSelectionStartAbsoluteIndex === undefined ||
        moveSelectionEndAbsoluteIndex === undefined)
    ) {
      setChartIntervalDraftSelection(null);
      return;
    }

    try {
      event.currentTarget.setPointerCapture(event.pointerId);
    } catch {
      // Ignore browsers that do not support pointer capture for this target.
    }

    chartDragRef.current = {
      pointerId: event.pointerId,
      panelKey,
      mode,
      startClientX: event.clientX,
      startClientY: event.clientY,
      startVisibleStart: effectiveVisibleStart,
      barsPerPixel: effectiveVisibleBarCount / rect.width,
      maxVisibleStart,
      moved: false,
      anchorAbsoluteIndex,
      moveSelectionStartAbsoluteIndex,
      moveSelectionEndAbsoluteIndex,
      intervalStartedOutsideSelection,
    };
  }

  function onChartPointerMove(
    panelKey: string,
    event: ReactPointerEvent<HTMLDivElement>,
  ) {
    if (event.pointerType === "touch") {
      const trackedPointer = chartTouchPointersRef.current.get(event.pointerId);
      if (trackedPointer) {
        chartTouchPointersRef.current.set(event.pointerId, {
          ...trackedPointer,
          clientX: event.clientX,
          clientY: event.clientY,
        });
      }
    }

    if (chartPinchRef.current?.pointerIds.includes(event.pointerId)) {
      event.preventDefault();
    } else {
      const dragState = chartDragRef.current;
      if (!dragState) {
        if (event.pointerType !== "mouse" || !chartFocusRef.current?.pinned) {
          return;
        }
      } else {
        if (
          dragState.pointerId !== event.pointerId ||
          dragState.panelKey !== panelKey
        ) {
          return;
        }
        const moveX = event.clientX - dragState.startClientX;
        const moveY = event.clientY - dragState.startClientY;
        const absMoveX = Math.abs(moveX);
        const absMoveY = Math.abs(moveY);
        if (
          event.pointerType === "touch" &&
          !dragState.moved &&
          absMoveY >= CHART_POINTER_DRAG_THRESHOLD &&
          absMoveY > absMoveX * CHART_TOUCH_VERTICAL_SCROLL_RATIO
        ) {
          if (
            dragState.mode === "interval-select" ||
            dragState.mode === "interval-adjust-start" ||
            dragState.mode === "interval-adjust-end"
          ) {
            setChartIntervalDraftSelection(null);
          }
          clearChartPointerState(event);
          return;
        }

        const moveDistance = Math.hypot(moveX, moveY);
        if (!dragState.moved && moveDistance >= CHART_POINTER_DRAG_THRESHOLD) {
          dragState.moved = true;
        }
      }
    }

    pendingChartPointerRef.current = {
      panelKey,
      event: {
        currentTarget: event.currentTarget,
        pointerId: event.pointerId,
        pointerType: event.pointerType,
        clientX: event.clientX,
        clientY: event.clientY,
      },
    };
    if (chartPointerFrameRef.current === null) {
      chartPointerFrameRef.current = window.requestAnimationFrame(
        flushChartPointerMove,
      );
    }
  }

  function flushChartPointerMove() {
    const pending = pendingChartPointerRef.current;
    cancelChartPointerMove();
    if (!pending) return;
    const { panelKey, event } = pending;
    if (event.pointerType === "touch" && updateChartPinchZoom(event.pointerId))
      return;

    const dragState = chartDragRef.current;
    if (!dragState) {
      if (event.pointerType !== "mouse" || !chartFocusRef.current?.pinned) {
        return;
      }

      const nextFocus = buildChartFocus(
        panelKey,
        event.currentTarget,
        event.clientX,
        event.clientY,
        true,
      );
      if (!nextFocus) {
        return;
      }

      setChartFocus(nextFocus);
      return;
    }

    if (
      dragState.pointerId !== event.pointerId ||
      dragState.panelKey !== panelKey
    ) {
      return;
    }

    if (dragState.mode === "pan" || dragState.mode === "pan-dismiss") {
      if (!dragState.moved) {
        return;
      }

      const deltaBars = Math.round(
        (event.clientX - dragState.startClientX) * dragState.barsPerPixel,
      );
      const nextVisibleStart = clampNumber(
        dragState.startVisibleStart - deltaBars,
        0,
        dragState.maxVisibleStart,
      );

      if (
        useSideIndicator &&
        nextVisibleStart !== effectiveVisibleStart &&
        chartFocusRef.current?.pinned
      ) {
        setChartFocus(null);
      }
      setVisibleStartIndex(nextVisibleStart);
      return;
    }

    if (
      !dragState.moved &&
      (dragState.mode === "interval-adjust-start" ||
        dragState.mode === "interval-adjust-end" ||
        dragState.mode === "interval-move")
    ) {
      return;
    }

    if (dragState.mode === "interval-select") {
      if (dragState.intervalStartedOutsideSelection && !dragState.moved) {
        return;
      }

      const nextIntervalSelection = buildChartIntervalSelection(
        event.currentTarget,
        event.clientX,
        event.clientY,
        dragState.anchorAbsoluteIndex ?? effectiveVisibleStart,
      );
      if (!nextIntervalSelection) {
        return;
      }

      if (dragState.intervalStartedOutsideSelection) {
        setChartIntervalPanelOpen(false);
        setChartFocus(null);
      }
      setChartIntervalDraftSelection(nextIntervalSelection);
      return;
    }

    if (
      dragState.mode === "interval-adjust-start" ||
      dragState.mode === "interval-adjust-end"
    ) {
      const nextIntervalSelection = buildAdjustedChartIntervalSelection(
        event.currentTarget,
        event.clientX,
        event.clientY,
        dragState.anchorAbsoluteIndex ?? effectiveVisibleStart,
        dragState.mode === "interval-adjust-start" ? "start" : "end",
      );
      if (!nextIntervalSelection) {
        return;
      }

      setChartIntervalDraftSelection(nextIntervalSelection);
      return;
    }

    if (dragState.mode === "interval-move") {
      const moveSelectionStartAbsoluteIndex =
        dragState.moveSelectionStartAbsoluteIndex;
      const moveSelectionEndAbsoluteIndex =
        dragState.moveSelectionEndAbsoluteIndex;
      if (
        moveSelectionStartAbsoluteIndex === undefined ||
        moveSelectionEndAbsoluteIndex === undefined
      ) {
        return;
      }

      const nextIntervalSelection = buildMovedChartIntervalSelection(
        event.currentTarget,
        event.clientX,
        event.clientY,
        dragState.anchorAbsoluteIndex ?? effectiveVisibleStart,
        moveSelectionStartAbsoluteIndex,
        moveSelectionEndAbsoluteIndex,
      );
      if (!nextIntervalSelection) {
        return;
      }

      setChartIntervalDraftSelection(nextIntervalSelection);
      return;
    }

    if (dragState.mode === "dismiss") {
      return;
    }

    if (dragState.mode !== "focus" || !dragState.moved) {
      return;
    }

    const nextFocus = buildChartFocus(
      panelKey,
      event.currentTarget,
      event.clientX,
      event.clientY,
      true,
    );
    if (!nextFocus) {
      return;
    }

    setChartFocus(nextFocus);
  }

  function clearChartPointerState(
    event: Pick<ChartPointerInput, "currentTarget" | "pointerId">,
  ) {
    cancelChartPointerMove();
    try {
      if (event.currentTarget.hasPointerCapture(event.pointerId)) {
        event.currentTarget.releasePointerCapture(event.pointerId);
      }
    } catch {
      // Ignore stale pointer capture state during cleanup.
    }
    chartTouchPointersRef.current.delete(event.pointerId);
    chartDragRef.current = null;
  }

  function onChartPointerUp(
    panelKey: string,
    event: ReactPointerEvent<HTMLDivElement>,
  ) {
    // Commit the release coordinates even when the next animation frame has not run.
    if (
      chartDragRef.current?.pointerId === event.pointerId ||
      chartPinchRef.current?.pointerIds.includes(event.pointerId)
    ) {
      onChartPointerMove(panelKey, event);
    }
    flushChartPointerMove();
    const pinchState = chartPinchRef.current;
    if (pinchState?.pointerIds.includes(event.pointerId)) {
      event.preventDefault();
      chartPinchRef.current = null;
      clearChartPointerState(event);
      return;
    }

    const dragState = chartDragRef.current;
    clearChartPointerState(event);

    if (
      !dragState ||
      dragState.pointerId !== event.pointerId ||
      dragState.panelKey !== panelKey
    ) {
      return;
    }

    if (dragState.mode === "dismiss" || dragState.mode === "pan-dismiss") {
      if (!dragState.moved) {
        setChartFocus(null);
      }
      return;
    }

    if (
      !dragState.moved &&
      (dragState.mode === "interval-adjust-start" ||
        dragState.mode === "interval-adjust-end" ||
        dragState.mode === "interval-move")
    ) {
      setChartIntervalDraftSelection(null);
      setChartIntervalPanelOpen(true);
      return;
    }

    if (dragState.mode === "interval-select") {
      if (dragState.intervalStartedOutsideSelection && !dragState.moved) {
        closeChartIntervalPanel();
        return;
      }

      const nextIntervalSelection = buildChartIntervalSelection(
        event.currentTarget,
        event.clientX,
        event.clientY,
        dragState.anchorAbsoluteIndex ?? effectiveVisibleStart,
      );
      if (nextIntervalSelection) {
        setChartIntervalDraftSelection(null);
        setChartIntervalSelection(nextIntervalSelection);
        setActiveIntervalContext({
          startTradeDate: nextIntervalSelection.startTradeDate,
          endTradeDate: nextIntervalSelection.endTradeDate,
        });
        setChartIntervalMode(true);
        setChartIntervalPanelOpen(true);
        setChartIntervalNotice("");
      }
      return;
    }

    if (
      dragState.mode === "interval-adjust-start" ||
      dragState.mode === "interval-adjust-end"
    ) {
      const nextIntervalSelection = buildAdjustedChartIntervalSelection(
        event.currentTarget,
        event.clientX,
        event.clientY,
        dragState.anchorAbsoluteIndex ?? effectiveVisibleStart,
        dragState.mode === "interval-adjust-start" ? "start" : "end",
      );
      if (nextIntervalSelection) {
        setChartIntervalDraftSelection(null);
        setChartIntervalSelection(nextIntervalSelection);
        setActiveIntervalContext({
          startTradeDate: nextIntervalSelection.startTradeDate,
          endTradeDate: nextIntervalSelection.endTradeDate,
        });
        setChartIntervalMode(true);
        setChartIntervalPanelOpen(true);
        setChartIntervalNotice("");
      }
      return;
    }

    if (dragState.mode === "interval-move") {
      const moveSelectionStartAbsoluteIndex =
        dragState.moveSelectionStartAbsoluteIndex;
      const moveSelectionEndAbsoluteIndex =
        dragState.moveSelectionEndAbsoluteIndex;
      if (
        moveSelectionStartAbsoluteIndex === undefined ||
        moveSelectionEndAbsoluteIndex === undefined
      ) {
        return;
      }

      const nextIntervalSelection = buildMovedChartIntervalSelection(
        event.currentTarget,
        event.clientX,
        event.clientY,
        dragState.anchorAbsoluteIndex ?? effectiveVisibleStart,
        moveSelectionStartAbsoluteIndex,
        moveSelectionEndAbsoluteIndex,
      );
      if (nextIntervalSelection) {
        setChartIntervalDraftSelection(null);
        setChartIntervalSelection(nextIntervalSelection);
        setActiveIntervalContext({
          startTradeDate: nextIntervalSelection.startTradeDate,
          endTradeDate: nextIntervalSelection.endTradeDate,
        });
        setChartIntervalMode(true);
        setChartIntervalPanelOpen(true);
        setChartIntervalNotice("");
      }
      return;
    }

    if (dragState.moved) {
      return;
    }

    const nextFocus = buildChartFocus(
      panelKey,
      event.currentTarget,
      event.clientX,
      event.clientY,
      true,
    );
    if (!nextFocus) {
      if (chartFocus?.pinned) {
        setChartFocus(null);
      }
      return;
    }

    if (
      chartFocus?.pinned &&
      chartFocus.panelKey === nextFocus.panelKey &&
      chartFocus.absoluteIndex === nextFocus.absoluteIndex
    ) {
      setChartFocus(null);
      return;
    }

    setChartFocus(nextFocus);
  }

  function onChartPointerLeave(
    panelKey: string,
    event: ReactPointerEvent<HTMLDivElement>,
  ) {
    const dragState = chartDragRef.current;
    if (
      dragState?.pointerId === event.pointerId &&
      dragState.panelKey === panelKey
    ) {
      return;
    }

    if (!chartFocusRef.current?.pinned) {
      setChartFocus(null);
    }
  }

  function onChartPointerCancel(
    _panelKey: string,
    event: ReactPointerEvent<HTMLDivElement>,
  ) {
    if (chartPinchRef.current?.pointerIds.includes(event.pointerId)) {
      chartPinchRef.current = null;
    } else if (chartDragRef.current?.pointerId !== event.pointerId) {
      chartTouchPointersRef.current.delete(event.pointerId);
      return;
    }
    if (
      chartDragRef.current?.mode === "interval-select" ||
      chartDragRef.current?.mode === "interval-adjust-start" ||
      chartDragRef.current?.mode === "interval-adjust-end"
    ) {
      setChartIntervalDraftSelection(null);
    }
    clearChartPointerState(event);
  }

  function onChartDoubleClick(
    _panelKey: string,
    event: ReactMouseEvent<HTMLDivElement>,
  ) {
    const targetElement = event.target instanceof Element ? event.target : null;
    if (
      targetElement?.closest("button,input,select,textarea,a,[role='button']")
    ) {
      return;
    }

    event.preventDefault();
    openChartIntervalMode();
  }

  const onToggleCyqPanel = useCallback(() => {
    detailCyqFailedRequestKeyRef.current = "";
    setDetailCyqVisible((visible) => !visible);
  }, []);

  useImperativeHandle(
    ref,
    () => ({
      selectDate(date) {
        const absoluteIndex = allChartItems.findIndex(
          (item) => item.trade_date === date,
        );
        if (absoluteIndex < 0) return;
        cancelChartPointerMove();
        if (
          absoluteIndex < effectiveVisibleStart ||
          absoluteIndex >= effectiveVisibleStart + effectiveVisibleBarCount
        ) {
          setVisibleStartIndex(
            clampNumber(
              absoluteIndex - Math.floor(effectiveVisibleBarCount / 2),
              0,
              maxVisibleStart,
            ),
          );
        }
        setChartFocus({
          absoluteIndex,
          panelKey: mainChartPanel.key,
          cursorYPercent: 50,
          pinned: true,
        });
      },
      resetInterval(selecting) {
        cancelChartPointerMove();
        chartDragRef.current = null;
        chartPinchRef.current = null;
        chartTouchPointersRef.current.clear();
        setChartFocus(null);
        setChartIntervalMode(selecting);
        setChartIntervalSelection(null);
        setChartIntervalDraftSelection(null);
        setChartIntervalPanelOpen(false);
        setChartIntervalNotice("");
      },
    }),
    [
      allChartItems,
      mainChartPanel.key,
      effectiveVisibleStart,
      effectiveVisibleBarCount,
      maxVisibleStart,
      cancelChartPointerMove,
      setChartFocus,
    ],
  );

  const chartPanelElements = visiblePanels.map((panel, index) => (
    <DetailChartPanel
      key={panel.key}
      panel={panel}
      items={chartItems}
      priceContextExtrema={priceContextExtrema}
      index={index}
      watermarkName={watermarkName}
      watermarkCode={watermarkCode}
      watermarkConcept={watermarkConcept}
      chartPeriodNotice={index === 0 ? chartPeriodNotice : null}
      chartFocus={chartFocus}
      effectiveVisibleStart={effectiveVisibleStart}
      dailyItems={dailyItems}
      dailyToBar={dailyToBar}
      barRanges={barRanges}
      aggregatedBarCloseDates={aggregatedBarCloseDates}
      previousRow={allChartItems[effectiveVisibleStart - 1]}
      layoutSlotCount={chartLayoutSlotCount}
      chartPeriod={chartPeriod}
      referenceTradeDate={resolvedTradeDate !== "--" ? resolvedTradeDate : null}
      annotationLayers={annotationLayers}
      onChartPointerDown={onChartPointerDown}
      onChartPointerMove={onChartPointerMove}
      onChartPointerUp={onChartPointerUp}
      onChartPointerLeave={onChartPointerLeave}
      onChartPointerCancel={onChartPointerCancel}
      onChartDoubleClick={onChartDoubleClick}
      isCyqPanelVisible={detailCyqVisible}
      selectedCyqSnapshot={selectedCyqSnapshot}
      cyqCostSeries={detailCyqCostSeries}
      cyqScaleMaxChip={cyqScaleMaxChip}
      reserveCyqPanelWidthForAllPanels={
        shouldReserveCyqPanelWidth &&
        (!useSideIndicator || index < leftPanelCount)
      }
      cyqHolderView={detailCyqHolderView}
      cyqStatusText={
        detailCyqError
          ? "筹码读取失败"
          : detailCyqLoading
            ? "筹码加载中…"
            : "该日暂无筹码"
      }
      chipToggleButton={
        detailCyqModel === "chen" &&
        detailCyqVisible &&
        shouldReserveCyqPanelWidth ? (
          <div
            className="details-chart-cyq-holder-switch"
            onPointerDown={(event) => {
              event.stopPropagation();
            }}
          >
            {DETAIL_CYQ_HOLDER_OPTIONS.map((option) => (
              <button
                className={
                  detailCyqHolderView === option.value ? "is-active" : ""
                }
                key={option.value}
                type="button"
                onClick={(event) => {
                  event.stopPropagation();
                  setDetailCyqHolderView(option.value);
                }}
              >
                {option.label}
              </button>
            ))}
          </div>
        ) : null
      }
      chartIntervalSelection={chartIntervalSelection}
      chartIntervalDraftSelection={chartIntervalDraftSelection}
      chartIntervalPanelOpen={chartIntervalPanelOpen}
      intervalStatsSections={intervalStatsSections}
      onCloseChartIntervalPanel={closeChartIntervalPanel}
    />
  ));

  return (
    <section className="details-card details-chart-card" ref={chartCardRef}>
      <h3 className="details-subtitle">
        K线图{chartItems.length > 0 ? ` · ${chartPeriod}` : ""}
        {detailIndicatorsLoading ? " · 指标异步加载中" : ""}
        {!detailIndicatorsLoading && detailIndicatorsNotice
          ? ` · ${detailIndicatorsNotice}`
          : ""}
      </h3>

      <div
        className={`details-chart-toolbar${useSideIndicator ? " is-side-by-side" : ""}`}
      >
        <label className="details-chart-slider-field">
          <span>缩放</span>
          <input
            type="range"
            min={minVisibleBars || 1}
            max={Math.max(totalChartItems, 1)}
            step={1}
            value={Math.max(effectiveVisibleBarCount, 1)}
            aria-valuetext={`${chartPeriod} ${chartItems.length} 根，覆盖 ${effectiveVisibleBarCount} 个交易日`}
            onChange={(event) => setChartZoom(Number(event.target.value))}
            disabled={totalChartItems === 0}
          />
          <strong>{chartItems.length} 根</strong>
        </label>

        <label className="details-chart-slider-field details-chart-slider-field-wide">
          <span>平移</span>
          <input
            type="range"
            min={0}
            max={Math.max(maxVisibleStart, 1)}
            step={1}
            value={effectiveVisibleStart}
            onChange={(event) =>
              setVisibleStartIndex(Number(event.target.value))
            }
            disabled={totalChartItems === 0 || maxVisibleStart === 0}
          />
          <strong>{chartRangeText}</strong>
        </label>
        {panels.some(isInteractivePricePanel) ? (
          <div className="details-chart-watch-action">
            <div className="details-chart-watch-row">
              <button
                className={[
                  "details-chart-watch-btn",
                  "details-chart-watch-btn-interval",
                  chartIntervalSelecting ? "is-selecting" : "",
                  chartIntervalMode || chartIntervalSelection
                    ? "is-active"
                    : "",
                ]
                  .filter(Boolean)
                  .join(" ")}
                type="button"
                data-testid="details-interval-toggle"
                onPointerDown={(event) => {
                  event.stopPropagation();
                }}
                onClick={(event) => {
                  event.stopPropagation();
                  toggleChartIntervalMode();
                }}
                aria-busy={chartIntervalSelecting}
              >
                {chartIntervalButtonLabel}
              </button>
              <button
                className={[
                  "details-chart-cyq-toggle",
                  "details-chart-cyq-toggle-inline",
                  detailCyqVisible ? "is-active" : "",
                  detailCyqLoading ? "is-loading" : "",
                ]
                  .filter(Boolean)
                  .join(" ")}
                type="button"
                onPointerDown={(event) => {
                  event.stopPropagation();
                }}
                onClick={(event) => {
                  event.stopPropagation();
                  void onToggleCyqPanel();
                }}
                title={cyqToggleTitle}
              >
                筹
              </button>
              {watchActions}
            </div>
            {watchNotes}
            {chartIntervalNotice ? (
              <span className="details-chart-watch-note">
                {chartIntervalNotice}
              </span>
            ) : null}
          </div>
        ) : null}
      </div>

      <div
        className={`details-chart-shell${useSideIndicator ? " is-side-by-side" : ""}${useSideIndicator && volumePanel ? " has-volume" : ""}`}
        style={{
          height: `${chartShellHeight}px`,
          gridTemplateRows: chartTemplateRows,
        }}
      >
        {useSideIndicator ? (
          <>
            {chartPanelElements.slice(0, leftPanelCount)}
            <section
              className="details-chart-side-panels"
              aria-label="右侧指标"
            >
              {chartPanelElements.slice(leftPanelCount)}
            </section>
          </>
        ) : (
          chartPanelElements
        )}
      </div>
      {shouldShowCyqSummary ? (
        <DetailCyqSummaryPanel
          snapshot={selectedCyqSnapshot}
          holderView={detailCyqHolderView}
        />
      ) : null}
    </section>
  );
}
export {
  type IntervalRestoreRequest,
  formatFieldValue,
  type ScrollSnapshot,
  getContentScrollElement,
  formatSignedNumber,
  type FieldRow,
  formatNumber,
  type DetailChartHandle,
  DetailChart,
};
