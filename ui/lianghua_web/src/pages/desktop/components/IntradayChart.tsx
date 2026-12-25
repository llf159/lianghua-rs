import { useMemo, useRef, useState, type PointerEvent } from "react";
import type {
  TencentIntradayData,
  TencentIntradayPoint,
} from "../../../apis/details";

const SVG_WIDTH = 1000;
const PRICE_SVG_HEIGHT = 240;
const VOLUME_SVG_HEIGHT = 76;
const RATIO_SVG_HEIGHT = 76;
const PRICE_PAD_TOP = 10;
const PRICE_PAD_BOTTOM = 10;
const VOLUME_PAD_TOP = 6;
const VOLUME_PAD_BOTTOM = 2;
const RATIO_PAD_TOP = 8;
const RATIO_PAD_BOTTOM = 6;
const SESSION_SLOT_COUNT = 242;
const EMPTY_INTRADAY_POINTS: TencentIntradayPoint[] = [];

type IntradayChartProps = {
  data: TencentIntradayData | null;
  loading: boolean;
  error: string;
  canRefresh: boolean;
  expanded: boolean;
  onToggle: () => void;
  onRefresh: () => void;
};

type PriceScaleMode = "dynamic" | "limit";

type IntradayDisplaySummary = {
  name: string;
  latestPrice: number | null;
  preClose: number | null;
  open: number | null;
  high: number | null;
  low: number | null;
  upperLimit: number | null;
  lowerLimit: number | null;
  changePct: number | null;
  averagePrice: number | null;
  totalVol: number | null;
  totalAmount: number | null;
  refreshedAt: string;
};

function finiteOrNull(value: unknown) {
  return typeof value === "number" && Number.isFinite(value) ? value : null;
}

function formatNumber(value: number | null, digits = 2) {
  if (value === null) return "--";
  return value.toLocaleString("zh-CN", {
    minimumFractionDigits: digits,
    maximumFractionDigits: digits,
  });
}

function formatCompact(value: number | null, unit: string) {
  if (value === null) return "--";
  if (Math.abs(value) >= 100_000_000) {
    return `${formatNumber(value / 100_000_000)}亿${unit}`;
  }
  if (Math.abs(value) >= 10_000) {
    return `${formatNumber(value / 10_000)}万${unit}`;
  }
  return `${formatNumber(value, 0)}${unit}`;
}

function formatTradeDate(value: string | undefined) {
  const digits = value?.replace(/\D/g, "") ?? "";
  return digits.length === 8
    ? `${digits.slice(0, 4)}-${digits.slice(4, 6)}-${digits.slice(6, 8)}`
    : value || "--";
}

function formatChangePct(value: number | null) {
  if (value === null) return "--";
  return `${value > 0 ? "+" : ""}${formatNumber(value)}%`;
}

function formatSignedNumber(value: number | null) {
  if (value === null) return "--";
  return `${value > 0 ? "+" : ""}${formatNumber(value)}`;
}

function formatPointTime(time: string) {
  if (time.includes(":")) return time.slice(0, 5);
  if (time.length >= 4) return `${time.slice(0, 2)}:${time.slice(2, 4)}`;
  return time;
}

function timeToSlot(time: string) {
  const [hourRaw, minuteRaw] = (
    time.includes(":") ? time : `${time.slice(0, 2)}:${time.slice(2, 4)}`
  ).split(":");
  const hour = Number(hourRaw);
  const minute = Number(minuteRaw);
  if (!Number.isInteger(hour) || !Number.isInteger(minute)) return null;

  const totalMinutes = hour * 60 + minute;
  if (totalMinutes >= 570 && totalMinutes <= 690) {
    return totalMinutes - 570;
  }
  if (totalMinutes >= 780 && totalMinutes <= 900) {
    return 121 + totalMinutes - 780;
  }
  return null;
}

function resolvePointSlot(point: TencentIntradayPoint, index: number) {
  return timeToSlot(point.time) ?? Math.min(index, SESSION_SLOT_COUNT - 1);
}

function buildDisplaySummary(data: TencentIntradayData): IntradayDisplaySummary {
  const points = data.points;
  const first = points[0];
  const last = points[points.length - 1];
  const summary = data.summary;
  const pointPrices = points
    .map((point) => point.price)
    .filter((value) => Number.isFinite(value));

  return {
    name: summary?.name?.trim() || "分时行情",
    latestPrice: finiteOrNull(summary?.latest_price ?? last?.price),
    preClose: finiteOrNull(summary?.pre_close),
    open: finiteOrNull(summary?.open ?? first?.price),
    high: finiteOrNull(
      summary?.high ?? (pointPrices.length ? Math.max(...pointPrices) : null),
    ),
    low: finiteOrNull(
      summary?.low ?? (pointPrices.length ? Math.min(...pointPrices) : null),
    ),
    upperLimit: finiteOrNull(summary?.upper_limit),
    lowerLimit: finiteOrNull(summary?.lower_limit),
    changePct: finiteOrNull(summary?.change_pct),
    averagePrice: finiteOrNull(summary?.average_price ?? last?.average_price),
    totalVol: finiteOrNull(summary?.total_vol ?? last?.cumulative_vol),
    totalAmount: finiteOrNull(summary?.total_amount ?? last?.cumulative_amount),
    refreshedAt: summary?.refreshed_at?.trim() || last?.time || "--",
  };
}

function buildPriceDomain(
  points: TencentIntradayPoint[],
  preClose: number | null,
  upperLimit: number | null,
  lowerLimit: number | null,
  scaleMode: PriceScaleMode,
) {
  if (
    scaleMode === "limit" &&
    upperLimit !== null &&
    lowerLimit !== null &&
    upperLimit > lowerLimit
  ) {
    return { min: lowerLimit, max: upperLimit };
  }

  const values = points.flatMap((point) =>
    point.average_price === null || point.average_price === undefined
      ? [point.price]
      : [point.price, point.average_price],
  );
  if (preClose !== null && preClose > 0) values.push(preClose);

  const finiteValues = values.filter(Number.isFinite);
  if (finiteValues.length === 0) return { min: 0, max: 1 };

  let min = Math.min(...finiteValues);
  let max = Math.max(...finiteValues);
  if (preClose !== null && preClose > 0) {
    const distance = Math.max(Math.abs(max - preClose), Math.abs(preClose - min));
    const padding = Math.max(distance * 1.1, preClose * 0.0025, 0.01);
    min = preClose - padding;
    max = preClose + padding;
  } else {
    const padding = Math.max((max - min) * 0.1, max * 0.0025, 0.01);
    min -= padding;
    max += padding;
  }
  return { min, max };
}

export default function IntradayChart({
  data,
  loading,
  error,
  canRefresh,
  expanded,
  onToggle,
  onRefresh,
}: IntradayChartProps) {
  const currentTsCode = data?.ts_code ?? null;
  const [priceScaleSelection, setPriceScaleSelection] = useState<{
    tsCode: string | null;
    mode: PriceScaleMode;
  }>({ tsCode: null, mode: "dynamic" });
  const [hoverIndex, setHoverIndex] = useState<number | null>(null);
  const pricePlotRef = useRef<HTMLDivElement | null>(null);

  const priceScaleMode =
    priceScaleSelection.tsCode === currentTsCode
      ? priceScaleSelection.mode
      : "dynamic";
  const points = data?.points ?? EMPTY_INTRADAY_POINTS;
  const volumeRatioPoints = data?.volume_ratio_points ?? [];
  const latestVolumeRatio = volumeRatioPoints[volumeRatioPoints.length - 1];
  const slotStep = SVG_WIDTH / (SESSION_SLOT_COUNT - 1);

  const summary = useMemo(() => (data ? buildDisplaySummary(data) : null), [data]);
  const hasLimitScale =
    summary?.upperLimit !== null &&
    summary?.upperLimit !== undefined &&
    summary?.lowerLimit !== null &&
    summary?.lowerLimit !== undefined &&
    summary.upperLimit > summary.lowerLimit;

  const priceDomain = useMemo(
    () =>
      buildPriceDomain(
        points,
        summary?.preClose ?? null,
        summary?.upperLimit ?? null,
        summary?.lowerLimit ?? null,
        priceScaleMode,
      ),
    [
      points,
      priceScaleMode,
      summary?.lowerLimit,
      summary?.preClose,
      summary?.upperLimit,
    ],
  );

  const priceRange = Math.max(priceDomain.max - priceDomain.min, Number.EPSILON);
  const maxVolume = Math.max(...points.map((point) => point.vol), 1);
  const maxVolumeRatio = Math.max(
    2,
    ...volumeRatioPoints.map((point) => point.volume_ratio),
  );

  const slotForPoint = (point: TencentIntradayPoint, index: number) =>
    resolvePointSlot(point, index);
  const xForSlot = (slot: number) => slot * slotStep;
  const pctXForSlot = (slot: number) => (slot / (SESSION_SLOT_COUNT - 1)) * 100;

  const yForPrice = (price: number) =>
    PRICE_SVG_HEIGHT -
    PRICE_PAD_BOTTOM -
    ((price - priceDomain.min) / priceRange) *
      (PRICE_SVG_HEIGHT - PRICE_PAD_TOP - PRICE_PAD_BOTTOM);
  const pctYForPrice = (price: number) => (yForPrice(price) / PRICE_SVG_HEIGHT) * 100;

  const yForVolumeRatio = (value: number) =>
    RATIO_SVG_HEIGHT -
    RATIO_PAD_BOTTOM -
    (value / maxVolumeRatio) *
      (RATIO_SVG_HEIGHT - RATIO_PAD_TOP - RATIO_PAD_BOTTOM);

  const priceCoords = useMemo(
    () =>
      points.map((point, index) => ({
        x: xForSlot(slotForPoint(point, index)),
        y: yForPrice(point.price),
        slot: slotForPoint(point, index),
      })),
    [points, priceDomain.min, priceRange],
  );

  const priceLine = useMemo(
    () => priceCoords.map((pt) => `${pt.x},${pt.y}`).join(" "),
    [priceCoords],
  );

  const priceAreaPath = useMemo(() => {
    if (priceCoords.length < 2) return "";
    const first = priceCoords[0];
    const last = priceCoords[priceCoords.length - 1];
    const baseY = PRICE_SVG_HEIGHT - PRICE_PAD_BOTTOM;
    const linePart = priceCoords
      .map((pt, idx) => `${idx === 0 ? "M" : "L"}${pt.x.toFixed(1)},${pt.y.toFixed(1)}`)
      .join(" ");
    return `${linePart} L${last.x.toFixed(1)},${baseY} L${first.x.toFixed(1)},${baseY} Z`;
  }, [priceCoords]);

  const averageLine = useMemo(
    () =>
      points
        .map((point, index) =>
          point.average_price === null || point.average_price === undefined
            ? null
            : `${xForSlot(slotForPoint(point, index))},${yForPrice(point.average_price)}`,
        )
        .filter((value): value is string => value !== null)
        .join(" "),
    [points, priceDomain.min, priceRange],
  );

  const volumeRatioLine = useMemo(
    () =>
      volumeRatioPoints
        .map((point) => {
          const slot = timeToSlot(point.time);
          return slot === null
            ? null
            : `${xForSlot(slot)},${yForVolumeRatio(point.volume_ratio)}`;
        })
        .filter((value): value is string => value !== null)
        .join(" "),
    [volumeRatioPoints, maxVolumeRatio],
  );

  const volumeRatioBySlot = useMemo(() => {
    const map = new Map<number, number>();
    for (const pt of volumeRatioPoints) {
      const slot = timeToSlot(pt.time);
      if (slot !== null) map.set(slot, pt.volume_ratio);
    }
    return map;
  }, [volumeRatioPoints]);

  const latestPoint = points[points.length - 1];
  const activePointIndex =
    hoverIndex !== null && hoverIndex >= 0 && hoverIndex < points.length
      ? hoverIndex
      : null;
  const activePoint =
    activePointIndex !== null ? points[activePointIndex] : null;
  const activeSlot =
    activePoint !== null && activePointIndex !== null
      ? slotForPoint(activePoint, activePointIndex)
      : null;
  const activeRatio =
    activeSlot !== null ? (volumeRatioBySlot.get(activeSlot) ?? null) : null;

  const latestChange =
    summary?.latestPrice !== null &&
    summary?.latestPrice !== undefined &&
    summary?.preClose !== null &&
    summary?.preClose !== undefined
      ? summary.latestPrice - summary.preClose
      : null;
  const latestChangePct =
    summary?.changePct ??
    (latestPoint &&
    summary?.preClose !== null &&
    summary?.preClose !== undefined &&
    summary.preClose > 0
      ? (latestPoint.price / summary.preClose - 1) * 100
      : null);
  const changeClass =
    (latestChangePct ?? 0) > 0
      ? "is-up"
      : (latestChangePct ?? 0) < 0
        ? "is-down"
        : "is-flat";

  const preClose = summary?.preClose ?? null;
  const topPct =
    preClose && preClose > 0 ? (priceDomain.max / preClose - 1) * 100 : null;
  const midPrice = (priceDomain.max + priceDomain.min) / 2;
  const midPct = preClose && preClose > 0 ? (midPrice / preClose - 1) * 100 : null;
  const bottomPct =
    preClose && preClose > 0 ? (priceDomain.min / preClose - 1) * 100 : null;

  const timeTicks = [
    { slot: 0, label: "09:30", align: "left" as const },
    { slot: 60, label: "10:30", align: "center" as const },
    { slot: 120.5, label: "11:30/13:00", align: "center" as const },
    { slot: 181, label: "14:00", align: "center" as const },
    { slot: 241, label: "15:00", align: "right" as const },
  ];

  const handlePointerScrub = (event: PointerEvent<HTMLDivElement>) => {
    const container = pricePlotRef.current;
    if (!container || points.length === 0) return;
    const rect = container.getBoundingClientRect();
    if (rect.width <= 0) return;
    const ratio = Math.max(0, Math.min(1, (event.clientX - rect.left) / rect.width));
    const targetSlot = ratio * (SESSION_SLOT_COUNT - 1);
    let bestIndex = 0;
    let bestDist = Infinity;
    for (let i = 0; i < priceCoords.length; i += 1) {
      const dist = Math.abs(priceCoords[i].slot - targetSlot);
      if (dist < bestDist) {
        bestDist = dist;
        bestIndex = i;
      }
    }
    setHoverIndex(bestIndex);
  };

  const refreshButton = (
    <button
      className={`details-intraday-refresh ${loading ? "is-loading" : ""}`}
      type="button"
      disabled={loading || !canRefresh}
      onClick={onRefresh}
      aria-label={loading ? "正在刷新分时行情" : "刷新分时行情"}
      title={loading ? "正在刷新..." : "刷新分时行情"}
    >
      <svg viewBox="0 0 20 20" aria-hidden="true">
        <path d="M16.4 6.1A7 7 0 1 0 17 11" />
        <path d="M16.4 2.8v3.7h-3.7" />
      </svg>
      <span>{loading ? "刷新中" : "刷新"}</span>
    </button>
  );

  const activeChangePct =
    activePoint && preClose && preClose > 0
      ? (activePoint.price / preClose - 1) * 100
      : null;

  return (
    <section className="details-card details-intraday-card">
      <div className="details-intraday-head">
        <div>
          <h3 className="details-subtitle">分时图</h3>
          <span className="details-intraday-source">
            {data?.source === "eastmoney"
              ? "东财"
              : data?.source === "tonghuashun"
                ? "同花顺"
                : data?.source === "sse"
                  ? "上交所"
                  : data?.source === "szse"
                    ? "深交所"
                    : "腾讯"}
            {summary?.refreshedAt && summary.refreshedAt !== "--"
              ? ` · ${summary.refreshedAt}`
              : " · 当日分钟行情"}
          </span>
        </div>
        <div
          className="details-intraday-head-actions"
          role="group"
          aria-label="分时图操作"
        >
          {expanded && points.length === 0 ? refreshButton : null}
          <button
            className="details-intraday-toggle"
            type="button"
            aria-expanded={expanded}
            onClick={onToggle}
          >
            <span>{expanded ? "收起" : "展开"}</span>
            <svg viewBox="0 0 16 16" aria-hidden="true">
              <path
                d={
                  expanded ? "M3.5 10.5 8 6l4.5 4.5" : "M3.5 5.5 8 10l4.5-4.5"
                }
              />
            </svg>
          </button>
        </div>
      </div>

      {expanded && summary && data ? (
        <>
          <div className="details-intraday-primary">
            <div className="details-intraday-ident">
              <strong>{summary.name}</strong>
              <span className="tabular-nums">
                {data.ts_code} · {formatTradeDate(data.trade_date)}
              </span>
            </div>
            <div className={`details-intraday-last ${changeClass} tabular-nums`}>
              <strong>{formatNumber(summary.latestPrice)}</strong>
              <span>
                {formatSignedNumber(latestChange)}{" "}
                {formatChangePct(latestChangePct)}
              </span>
            </div>
          </div>

          <div className="details-intraday-meta tabular-nums">
            <span>
              今开 <strong>{formatNumber(summary.open)}</strong>
            </span>
            <span>
              最高 <strong className="is-up">{formatNumber(summary.high)}</strong>
            </span>
            <span>
              最低 <strong className="is-down">{formatNumber(summary.low)}</strong>
            </span>
            <span>
              昨收 <strong>{formatNumber(summary.preClose)}</strong>
            </span>
            <span>
              均价 <strong>{formatNumber(summary.averagePrice)}</strong>
            </span>
            <span>
              成交量 <strong>{formatCompact(summary.totalVol, "手")}</strong>
            </span>
            <span>
              成交额 <strong>{formatCompact(summary.totalAmount, "元")}</strong>
            </span>
            <span title="累计成交量 /（前五个交易日日均量 × 已交易分钟数 / 240）">
              量比{" "}
              <strong>
                {formatNumber(latestVolumeRatio?.volume_ratio ?? null)}
              </strong>
            </span>
          </div>
        </>
      ) : null}

      {expanded && error ? (
        <div className="details-error details-intraday-error">{error}</div>
      ) : null}
      {expanded && data?.volume_ratio_error ? (
        <div className="details-intraday-ratio-notice">
          量比暂不可用：{data.volume_ratio_error}
        </div>
      ) : null}
      {expanded && !error && loading && points.length === 0 ? (
        <div className="details-intraday-empty">正在读取分时行情...</div>
      ) : null}
      {expanded && !error && !loading && data && points.length === 0 ? (
        <div className="details-intraday-empty">当前接口未返回分钟数据</div>
      ) : null}
      {expanded && !error && !loading && !data ? (
        <div className="details-intraday-empty">请选择股票查看当日分时</div>
      ) : null}

      {expanded && points.length > 0 ? (
        <div className="details-intraday-chart-wrap">
          <div className="details-intraday-legend">
            {activePoint ? (
              <div className="details-intraday-scrub-bar tabular-nums">
                <strong>{formatPointTime(activePoint.time)}</strong>
                <span
                  className={
                    (activeChangePct ?? 0) > 0
                      ? "is-up"
                      : (activeChangePct ?? 0) < 0
                        ? "is-down"
                        : ""
                  }
                >
                  价 {formatNumber(activePoint.price)} (
                  {formatChangePct(activeChangePct)})
                </span>
                <span>均 {formatNumber(activePoint.average_price ?? null)}</span>
                <span>量 {formatCompact(activePoint.vol, "手")}</span>
                {activeRatio !== null ? (
                  <span>量比 {formatNumber(activeRatio)}</span>
                ) : null}
              </div>
            ) : (
              <div className="details-intraday-legend-series">
                <span>
                  <i className="is-price" />
                  价格
                </span>
                <span>
                  <i className="is-average" />
                  均价
                </span>
                <span>
                  <i className="is-volume" />
                  分时量
                </span>
                {volumeRatioPoints.length > 0 ? (
                  <span>
                    <i className="is-volume-ratio" />
                    量比
                  </span>
                ) : null}
              </div>
            )}
            <div
              className="details-intraday-chart-actions"
              role="group"
              aria-label="分时图表操作"
            >
              <button
                className={`details-intraday-scale-toggle ${priceScaleMode === "limit" ? "is-limit" : ""}`}
                type="button"
                disabled={!hasLimitScale}
                onClick={() =>
                  setPriceScaleSelection({
                    tsCode: currentTsCode,
                    mode: priceScaleMode === "dynamic" ? "limit" : "dynamic",
                  })
                }
              >
                <span>
                  {priceScaleMode === "dynamic" ? "动态高度" : "涨跌停"}
                </span>
              </button>
              {refreshButton}
            </div>
          </div>

          <div
            className="details-intraday-canvas-stack"
            ref={pricePlotRef}
            onPointerDown={handlePointerScrub}
            onPointerMove={(event) => {
              if (event.pointerType === "mouse" || event.buttons > 0) {
                handlePointerScrub(event);
              }
            }}
            onPointerLeave={() => setHoverIndex(null)}
            onPointerCancel={() => setHoverIndex(null)}
          >
            {/* 价格主图 */}
            <div className="details-intraday-panel is-price-panel">
              <svg
                className="details-intraday-panel-svg"
                viewBox={`0 0 ${SVG_WIDTH} ${PRICE_SVG_HEIGHT}`}
                preserveAspectRatio="none"
                role="img"
                aria-label={`${data?.ts_code ?? "股票"}当日分时走势图`}
              >
                <defs>
                  <linearGradient
                    id="intraday-price-area-grad"
                    x1="0"
                    y1="0"
                    x2="0"
                    y2="1"
                  >
                    <stop offset="0%" stopColor="#2563eb" stopOpacity="0.18" />
                    <stop offset="100%" stopColor="#2563eb" stopOpacity="0.01" />
                  </linearGradient>
                </defs>

                {[0, 0.25, 0.5, 0.75, 1].map((ratio, idx) => {
                  const y =
                    PRICE_PAD_TOP +
                    ratio *
                      (PRICE_SVG_HEIGHT - PRICE_PAD_TOP - PRICE_PAD_BOTTOM);
                  return (
                    <line
                      key={`pg-${idx}`}
                      x1={0}
                      x2={SVG_WIDTH}
                      y1={y}
                      y2={y}
                      className="details-intraday-grid"
                    />
                  );
                })}

                {timeTicks.slice(1, -1).map((tick) => {
                  const x = xForSlot(tick.slot);
                  return (
                    <line
                      key={`pv-${tick.label}`}
                      x1={x}
                      x2={x}
                      y1={0}
                      y2={PRICE_SVG_HEIGHT}
                      className="details-intraday-grid is-vertical"
                    />
                  );
                })}

                {preClose !== null && preClose > 0 ? (
                  <line
                    x1={0}
                    x2={SVG_WIDTH}
                    y1={yForPrice(preClose)}
                    y2={yForPrice(preClose)}
                    className="details-intraday-preclose"
                  />
                ) : null}

                {priceAreaPath ? (
                  <path
                    d={priceAreaPath}
                    fill="url(#intraday-price-area-grad)"
                  />
                ) : null}

                <polyline
                  points={priceLine}
                  className="details-intraday-price-line"
                />
                {averageLine ? (
                  <polyline
                    points={averageLine}
                    className="details-intraday-average-line"
                  />
                ) : null}

                {latestPoint ? (
                  <line
                    x1={0}
                    x2={SVG_WIDTH}
                    y1={yForPrice(latestPoint.price)}
                    y2={yForPrice(latestPoint.price)}
                    className={`details-intraday-current-line ${changeClass}`}
                  />
                ) : null}

                {activeSlot !== null ? (
                  <line
                    x1={xForSlot(activeSlot)}
                    x2={xForSlot(activeSlot)}
                    y1={0}
                    y2={PRICE_SVG_HEIGHT}
                    className="details-intraday-scrub-line"
                  />
                ) : null}
              </svg>

              {/* 高清 HTML 价格与涨跌幅坐标层 */}
              <div className="details-intraday-overlay-axis tabular-nums">
                <span className="details-intraday-axis-tag is-top-left is-up">
                  {formatNumber(priceDomain.max)}
                </span>
                <span className="details-intraday-axis-tag is-top-right is-up">
                  {formatChangePct(topPct)}
                </span>

                <span className="details-intraday-axis-tag is-mid-left">
                  {formatNumber(preClose ?? midPrice)}
                </span>
                <span className="details-intraday-axis-tag is-mid-right">
                  {preClose ? "0.00%" : formatChangePct(midPct)}
                </span>

                <span className="details-intraday-axis-tag is-bottom-left is-down">
                  {formatNumber(priceDomain.min)}
                </span>
                <span className="details-intraday-axis-tag is-bottom-right is-down">
                  {formatChangePct(bottomPct)}
                </span>

                {latestPoint && latestChangePct !== null ? (
                  <span
                    className={`details-intraday-live-pill ${changeClass}`}
                    style={{
                      top: `${Math.max(10, Math.min(90, pctYForPrice(latestPoint.price)))}%`,
                    }}
                  >
                    {formatChangePct(latestChangePct)}
                  </span>
                ) : null}

                {activePoint && activeSlot !== null ? (
                  <span
                    className="details-intraday-scrub-dot"
                    style={{
                      left: `${pctXForSlot(activeSlot)}%`,
                      top: `${pctYForPrice(activePoint.price)}%`,
                    }}
                  />
                ) : null}
              </div>
            </div>

            {/* 分时量副图 */}
            <div className="details-intraday-panel is-volume-panel">
              <div className="details-intraday-subhead tabular-nums">
                <span>分时量</span>
                <span>峰值 {formatCompact(maxVolume, "手")}</span>
              </div>
              <svg
                className="details-intraday-panel-svg"
                viewBox={`0 0 ${SVG_WIDTH} ${VOLUME_SVG_HEIGHT}`}
                preserveAspectRatio="none"
              >
                {timeTicks.slice(1, -1).map((tick) => {
                  const x = xForSlot(tick.slot);
                  return (
                    <line
                      key={`vv-${tick.label}`}
                      x1={x}
                      x2={x}
                      y1={0}
                      y2={VOLUME_SVG_HEIGHT}
                      className="details-intraday-grid is-vertical"
                    />
                  );
                })}
                {points.map((point, index) => {
                  const previousPrice =
                    points[index - 1]?.price ?? preClose ?? point.price;
                  const usableHeight =
                    VOLUME_SVG_HEIGHT - VOLUME_PAD_TOP - VOLUME_PAD_BOTTOM;
                  const height = Math.max(
                    (point.vol / maxVolume) * usableHeight,
                    1.5,
                  );
                  const x = xForSlot(slotForPoint(point, index));
                  return (
                    <rect
                      key={`${point.time}-${index}`}
                      x={x - Math.max(slotStep * 0.34, 0.8)}
                      y={VOLUME_SVG_HEIGHT - VOLUME_PAD_BOTTOM - height}
                      width={Math.max(slotStep * 0.68, 1.6)}
                      height={height}
                      className={
                        point.price >= previousPrice
                          ? "details-intraday-volume is-up"
                          : "details-intraday-volume is-down"
                      }
                    />
                  );
                })}
                {activeSlot !== null ? (
                  <line
                    x1={xForSlot(activeSlot)}
                    x2={xForSlot(activeSlot)}
                    y1={0}
                    y2={VOLUME_SVG_HEIGHT}
                    className="details-intraday-scrub-line"
                  />
                ) : null}
              </svg>
            </div>

            {/* 量比副图 */}
            {volumeRatioPoints.length > 0 ? (
              <div className="details-intraday-panel is-ratio-panel">
                <div className="details-intraday-subhead tabular-nums">
                  <span>
                    量比{" "}
                    <strong>
                      {formatNumber(
                        activeRatio ?? latestVolumeRatio?.volume_ratio ?? null,
                      )}
                    </strong>
                  </span>
                  <span>最大 {formatNumber(maxVolumeRatio)}</span>
                </div>
                <svg
                  className="details-intraday-panel-svg"
                  viewBox={`0 0 ${SVG_WIDTH} ${RATIO_SVG_HEIGHT}`}
                  preserveAspectRatio="none"
                >
                  {timeTicks.slice(1, -1).map((tick) => {
                    const x = xForSlot(tick.slot);
                    return (
                      <line
                        key={`rv-${tick.label}`}
                        x1={x}
                        x2={x}
                        y1={0}
                        y2={RATIO_SVG_HEIGHT}
                        className="details-intraday-grid is-vertical"
                      />
                    );
                  })}
                  <line
                    x1={0}
                    x2={SVG_WIDTH}
                    y1={yForVolumeRatio(1)}
                    y2={yForVolumeRatio(1)}
                    className="details-intraday-ratio-baseline"
                  />
                  <polyline
                    points={volumeRatioLine}
                    className="details-intraday-ratio-line"
                  />
                  {activeSlot !== null ? (
                    <line
                      x1={xForSlot(activeSlot)}
                      x2={xForSlot(activeSlot)}
                      y1={0}
                      y2={RATIO_SVG_HEIGHT}
                      className="details-intraday-scrub-line"
                    />
                  ) : null}
                </svg>
              </div>
            ) : null}

            {/* 底部时间轴 */}
            <div className="details-intraday-time-axis tabular-nums">
              {timeTicks.map((tick) => (
                <span key={tick.label} className={`align-${tick.align}`}>
                  {tick.label}
                </span>
              ))}
            </div>
          </div>
        </div>
      ) : null}
    </section>
  );
}
