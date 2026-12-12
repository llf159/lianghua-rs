import {
  memo,
  useEffect,
  useMemo,
  useRef,
  useState,
  type PointerEvent as ReactPointerEvent,
} from "react";
import {
  getStockDetailCompany,
  type DetailCompanyDataset,
} from "../../../apis/details";
import "../css/DetailCompanySection.css";

type CompanyColumn = {
  key: string;
  label: string;
  unit?: "money" | "shares" | "percent" | "date" | "people" | "text";
  neutralDelta?: boolean;
};

type CompanyTab = {
  key: string;
  label: string;
  group: "基本面" | "股东";
  columns: CompanyColumn[];
};

const COMPANY_TABS: CompanyTab[] = [
  {
    key: "fina_indicator",
    label: "财务指标",
    group: "基本面",
    columns: [
      { key: "eps", label: "每股收益（元）" },
      { key: "bps", label: "每股净资产（元）" },
      { key: "roe", label: "净资产收益率", unit: "percent" },
      { key: "grossprofit_margin", label: "销售毛利率", unit: "percent" },
      { key: "netprofit_margin", label: "销售净利率", unit: "percent" },
      { key: "or_yoy", label: "营收同比", unit: "percent" },
      { key: "netprofit_yoy", label: "归母净利同比", unit: "percent" },
      {
        key: "debt_to_assets",
        label: "资产负债率",
        unit: "percent",
        neutralDelta: true,
      },
    ],
  },
  {
    key: "income",
    label: "利润表",
    group: "基本面",
    columns: [
      { key: "revenue", label: "营业收入", unit: "money" },
      { key: "total_revenue", label: "营业总收入", unit: "money" },
      { key: "operate_profit", label: "营业利润", unit: "money" },
      { key: "n_income_attr_p", label: "归母净利润", unit: "money" },
      { key: "basic_eps", label: "基本每股收益（元）" },
    ],
  },
  {
    key: "balancesheet",
    label: "资产负债",
    group: "基本面",
    columns: [
      { key: "total_assets", label: "资产总计", unit: "money" },
      { key: "total_liab", label: "负债合计", unit: "money", neutralDelta: true },
      {
        key: "total_hldr_eqy_exc_min_int",
        label: "归母股东权益",
        unit: "money",
      },
      { key: "money_cap", label: "货币资金", unit: "money" },
      { key: "accounts_receiv", label: "应收账款", unit: "money", neutralDelta: true },
      { key: "inventories", label: "存货", unit: "money", neutralDelta: true },
    ],
  },
  {
    key: "cashflow",
    label: "现金流量",
    group: "基本面",
    columns: [
      { key: "n_cashflow_act", label: "经营现金流净额", unit: "money" },
      { key: "n_cashflow_inv_act", label: "投资现金流净额", unit: "money" },
      { key: "n_cash_flows_fnc_act", label: "筹资现金流净额", unit: "money" },
      {
        key: "c_cash_equ_end_period",
        label: "期末现金及等价物",
        unit: "money",
      },
    ],
  },
  {
    key: "stk_holdernumber",
    label: "股东人数",
    group: "股东",
    columns: [
      { key: "holder_num", label: "股东户数", unit: "people", neutralDelta: true },
    ],
  },
  {
    key: "top10_holders",
    label: "十大股东",
    group: "股东",
    columns: [
      { key: "holder_name", label: "股东名称", unit: "text" },
      { key: "hold_amount", label: "持股数量", unit: "shares" },
      { key: "hold_ratio", label: "占总股本", unit: "percent" },
      { key: "hold_float_ratio", label: "占流通股本", unit: "percent" },
      { key: "holder_type", label: "股东类型", unit: "text" },
    ],
  },
  {
    key: "top10_floatholders",
    label: "十大流通股东",
    group: "股东",
    columns: [
      { key: "holder_name", label: "股东名称", unit: "text" },
      { key: "hold_amount", label: "持股数量", unit: "shares" },
      { key: "hold_ratio", label: "持股比例", unit: "percent" },
      { key: "share_type", label: "股份类型", unit: "text" },
    ],
  },
];

function formatCompanyValue(
  value: string | number | null | undefined,
  unit?: CompanyColumn["unit"],
): string {
  if (value == null || value === "") return "—";
  if (unit === "date") {
    return String(value).replace(/^(\d{4})(\d{2})(\d{2})$/, "$1-$2-$3");
  }
  if (unit === "text") return String(value);
  const number = Number(value);
  if (!Number.isFinite(number)) return "—";
  if (unit === "money" || unit === "shares") {
    const abs = Math.abs(number);
    const divisor = abs >= 1e8 ? 1e8 : 1e4;
    const scaleLabel = abs >= 1e8 ? "亿" : "万";
    return `${(number / divisor).toLocaleString("zh-CN", {
      maximumFractionDigits: 2,
    })}${scaleLabel}${unit === "shares" ? "股" : "元"}`;
  }
  return `${number.toLocaleString("zh-CN", {
    maximumFractionDigits: unit === "people" ? 0 : 2,
  })}${unit === "percent" ? "%" : unit === "people" ? "户" : ""}`;
}

function formatAxisTick(
  value: number,
  unit?: CompanyColumn["unit"],
): string {
  if (!Number.isFinite(value)) return "—";
  if (unit === "money" || unit === "shares") {
    const abs = Math.abs(value);
    if (abs === 0) return "0";
    const divisor = abs >= 1e8 ? 1e8 : 1e4;
    const scaleLabel = abs >= 1e8 ? "亿" : "万";
    return `${(value / divisor).toLocaleString("zh-CN", {
      maximumFractionDigits: abs >= 1e9 ? 1 : 2,
    })}${scaleLabel}`;
  }
  if (unit === "percent") {
    return `${value.toLocaleString("zh-CN", { maximumFractionDigits: 1 })}%`;
  }
  if (unit === "people") {
    const abs = Math.abs(value);
    if (abs >= 1e4) {
      return `${(value / 1e4).toLocaleString("zh-CN", {
        maximumFractionDigits: 1,
      })}万`;
    }
    return value.toLocaleString("zh-CN", { maximumFractionDigits: 0 });
  }
  return value.toLocaleString("zh-CN", { maximumFractionDigits: 2 });
}

function formatSignedPercent(value: number | null | undefined): string {
  if (value == null || !Number.isFinite(value)) return "—";
  const prefix = value > 0 ? "+" : "";
  return `${prefix}${value.toLocaleString("zh-CN", {
    maximumFractionDigits: 2,
  })}%`;
}

function formatReportPeriodTag(raw: string | number | null | undefined): string {
  const s = String(raw ?? "").replace(/-/g, "");
  if (s.length !== 8) return formatCompanyValue(raw, "date");
  const yy = s.slice(2, 4);
  const mmdd = s.slice(4);
  if (mmdd === "0331") return `${yy}Q1`;
  if (mmdd === "0630") return `${yy}中报`;
  if (mmdd === "0930") return `${yy}Q3`;
  if (mmdd === "1231") return `${yy}年报`;
  return `${yy}-${s.slice(4, 6)}-${s.slice(6, 8)}`;
}

function companyNumber(
  value: string | number | null | undefined,
): number | null {
  if (value == null || value === "") return null;
  const num = Number(value);
  return Number.isFinite(num) ? num : null;
}

function companyScale(values: (number | null)[]) {
  const nums = values.filter((value): value is number => value !== null);
  let min = Math.min(0, ...nums);
  let max = Math.max(0, ...nums);
  if (min === max) max = min + 1;
  if (min < 0) min *= 1.14;
  if (max > 0) max *= 1.14;
  return { min, max };
}

function computeSeriesChangeRates(
  chartRows: DetailCompanyDataset["rows"],
  values: (number | null)[],
  comparePrevious: boolean,
): (number | null)[] {
  return chartRows.map((row, index) => {
    const baseIndex = comparePrevious
      ? index - 1
      : chartRows.findIndex(
          (candidate) =>
            String(candidate.end_date) ===
            `${Number(String(row.end_date).slice(0, 4)) - 1}${String(row.end_date).slice(4)}`,
        );
    const current = values[index];
    const base = values[baseIndex];
    if (current == null || base == null || base === 0) return null;
    const change = ((current - base) / Math.abs(base)) * 100;
    return Number.isFinite(change) ? change : null;
  });
}

function deltaToneClass(
  value: number | null | undefined,
  neutral?: boolean,
): string {
  if (value == null || !Number.isFinite(value) || value === 0 || neutral) {
    return "is-neutral";
  }
  return value > 0 ? "is-up" : "is-down";
}

const CompanyTrendChart = memo(function CompanyTrendChart({
  rows,
  columns,
  comparePrevious,
  selectedKey,
  onSelectKey,
}: {
  rows: DetailCompanyDataset["rows"];
  columns: CompanyColumn[];
  comparePrevious: boolean;
  selectedKey: string;
  onSelectKey: (key: string) => void;
}) {
  const containerRef = useRef<HTMLDivElement>(null);
  const [width, setWidth] = useState(860);
  const [focus, setFocus] = useState<{
    index: number;
    position: number;
  } | null>(null);

  useEffect(() => {
    if (!containerRef.current) return;
    const observer = new ResizeObserver(([entry]) => {
      setWidth(Math.max(320, Math.round(entry.contentRect.width)));
      setFocus(null);
    });
    observer.observe(containerRef.current);
    return () => observer.disconnect();
  }, []);

  const chartRows = useMemo(() => [...rows].reverse(), [rows]);
  const numericColumns = useMemo(
    () =>
      columns.filter(
        (column) =>
          column.unit !== "text" &&
          chartRows.some((row) => companyNumber(row[column.key]) !== null),
      ),
    [chartRows, columns],
  );

  const primary =
    numericColumns.find((column) => column.key === selectedKey) ??
    numericColumns[0];

  const primaryValues = useMemo(
    () =>
      chartRows.map((row) =>
        primary ? companyNumber(row[primary.key]) : null,
      ),
    [chartRows, primary],
  );

  const changeValues = useMemo(
    () => computeSeriesChangeRates(chartRows, primaryValues, comparePrevious),
    [chartRows, comparePrevious, primaryValues],
  );

  const hasChangeSeries = changeValues.some((v) => v !== null);
  const primaryScale =
    primary?.unit === "percent"
      ? { min: 0, max: 100 }
      : companyScale(primaryValues);

  const changeScale = useMemo(() => {
    const valid = changeValues.filter((v): v is number => v !== null);
    return {
      min: Math.min(
        -100,
        Math.floor(Math.min(0, ...valid) / 100) * 100,
      ),
      max: Math.max(
        100,
        Math.ceil(Math.max(0, ...valid) / 100) * 100,
      ),
    };
  }, [changeValues]);

  const changeLabel = comparePrevious ? "较上期变化率" : "同比变化率";
  const isCompact = width < 520;
  const left = isCompact ? 56 : 72;
  const right = width - (hasChangeSeries ? (isCompact ? 54 : 68) : 20);
  const height = 296;
  const top = 30;
  const bottom = height - 42;
  const plotWidth = Math.max(1, right - left);
  const plotHeight = Math.max(1, bottom - top);
  const slotWidth = plotWidth / Math.max(1, chartRows.length);
  const barWidth = Math.min(40, Math.max(14, slotWidth * 0.46));

  const y = (value: number, scale: { min: number; max: number }) =>
    bottom -
    ((Math.max(scale.min, Math.min(scale.max, value)) - scale.min) /
      (scale.max - scale.min)) *
      plotHeight;
  const x = (index: number) => left + (index + 0.5) * slotWidth;

  const focusedIndex = Math.min(
    focus?.index ?? chartRows.length - 1,
    Math.max(0, chartRows.length - 1),
  );
  const focusedRow = chartRows[focusedIndex];
  const focusedValue = primaryValues[focusedIndex];
  const focusedChange = changeValues[focusedIndex];
  const cursorValue = focus
    ? primaryScale.min +
      ((bottom - focus.position) / plotHeight) *
        (primaryScale.max - primaryScale.min)
    : null;

  const changePath = (() => {
    let connected = false;
    return changeValues
      .map((value, index) => {
        if (value === null) {
          connected = false;
          return "";
        }
        const command = connected ? "L" : "M";
        connected = true;
        return `${command}${x(index).toFixed(1)},${y(value, changeScale).toFixed(1)}`;
      })
      .join(" ");
  })();

  const moveCursor = (event: ReactPointerEvent<SVGSVGElement>) => {
    if (chartRows.length === 0) return;
    const rect = event.currentTarget.getBoundingClientRect();
    const pointerX = Math.max(
      left,
      Math.min(right, ((event.clientX - rect.left) / rect.width) * width),
    );
    const pointerY = Math.max(
      top,
      Math.min(bottom, ((event.clientY - rect.top) / rect.height) * height),
    );
    setFocus({
      index: Math.min(
        chartRows.length - 1,
        Math.max(0, Math.floor(((pointerX - left) / plotWidth) * chartRows.length)),
      ),
      position: pointerY,
    });
  };

  if (!primary) {
    return <div className="details-empty">当前分类暂无可绘制的数值</div>;
  }

  const gradPrefix = `cmp-${primary.key}`;

  return (
    <div className="dc-chart-shell" ref={containerRef}>
      {numericColumns.length > 1 ? (
        <div className="dc-metric-pills" role="group" aria-label="图表指标">
          {numericColumns.map((column) => (
            <button
              key={column.key}
              type="button"
              aria-pressed={primary.key === column.key}
              className={primary.key === column.key ? "is-active" : ""}
              onClick={() => {
                onSelectKey(column.key);
                setFocus(null);
              }}
            >
              {column.label}
            </button>
          ))}
        </div>
      ) : null}

      <div className="dc-chart-surface">
        <div className="dc-chart-readout" aria-live="polite">
          <div className="dc-readout-period">
            <strong>{formatCompanyValue(focusedRow?.end_date, "date")}</strong>
            <span className="dc-readout-period-tag">
              {formatReportPeriodTag(focusedRow?.end_date)}
            </span>
            <span className="dc-readout-ann">
              公告 {formatCompanyValue(focusedRow?.ann_date, "date")}
            </span>
          </div>
          <div className="dc-readout-values">
            <span className="dc-readout-item">
              <span className="dc-dot is-primary" />
              <span>{primary.label}</span>
              <strong>{formatCompanyValue(focusedValue, primary.unit)}</strong>
            </span>
            {hasChangeSeries ? (
              <span className="dc-readout-item">
                <span className="dc-dot is-change" />
                <span>{changeLabel}</span>
                <strong
                  className={deltaToneClass(
                    focusedChange,
                    primary.neutralDelta,
                  )}
                >
                  {formatSignedPercent(focusedChange)}
                </strong>
              </span>
            ) : null}
          </div>
        </div>

        <svg
          className="dc-chart-svg"
          viewBox={`0 0 ${width} ${height}`}
          preserveAspectRatio="xMidYMid meet"
          style={{ height }}
          role="img"
          aria-label={`${primary.label}历史趋势，左右方向键或触摸移动准星`}
          tabIndex={0}
          onPointerMove={moveCursor}
          onPointerDown={(event) => {
            event.currentTarget.setPointerCapture(event.pointerId);
            moveCursor(event);
          }}
          onPointerLeave={(event) => {
            if (
              event.pointerType === "mouse" &&
              !event.currentTarget.hasPointerCapture(event.pointerId)
            ) {
              setFocus(null);
            }
          }}
          onPointerUp={(event) => {
            if (event.currentTarget.hasPointerCapture(event.pointerId)) {
              event.currentTarget.releasePointerCapture(event.pointerId);
            }
          }}
          onKeyDown={(event) => {
            if (
              ["ArrowLeft", "ArrowRight", "Home", "End", "Escape"].includes(
                event.key,
              )
            ) {
              event.preventDefault();
              if (event.key === "Escape") {
                setFocus(null);
                return;
              }
              const nextIndex = Math.max(
                0,
                Math.min(
                  chartRows.length - 1,
                  event.key === "Home"
                    ? 0
                    : event.key === "End"
                      ? chartRows.length - 1
                      : focusedIndex + (event.key === "ArrowLeft" ? -1 : 1),
                ),
              );
              setFocus({
                index: nextIndex,
                position: y(primaryValues[nextIndex] ?? 0, primaryScale),
              });
            }
          }}
        >
          <defs>
            <linearGradient id={`${gradPrefix}-pos`} x1="0" y1="0" x2="0" y2="1">
              <stop offset="0%" stopColor="#60a5fa" stopOpacity="0.92" />
              <stop offset="100%" stopColor="#93c5fd" stopOpacity="0.72" />
            </linearGradient>
            <linearGradient
              id={`${gradPrefix}-pos-active`}
              x1="0"
              y1="0"
              x2="0"
              y2="1"
            >
              <stop offset="0%" stopColor="#2563eb" />
              <stop offset="100%" stopColor="#3b82f6" />
            </linearGradient>
            <linearGradient id={`${gradPrefix}-neg`} x1="0" y1="0" x2="0" y2="1">
              <stop offset="0%" stopColor="#fca5a5" stopOpacity="0.78" />
              <stop offset="100%" stopColor="#f87171" stopOpacity="0.92" />
            </linearGradient>
            <linearGradient
              id={`${gradPrefix}-neg-active`}
              x1="0"
              y1="0"
              x2="0"
              y2="1"
            >
              <stop offset="0%" stopColor="#ef4444" />
              <stop offset="100%" stopColor="#dc2626" />
            </linearGradient>
          </defs>

          <title>{primary.label}历史趋势</title>

          {/* Axis unit hints */}
          <text
            className="dc-axis-title"
            x={left - 10}
            y={15}
            textAnchor="end"
          >
            {primary.unit === "percent"
              ? "原值(%)"
              : primary.unit === "people"
                ? "户数"
                : "原值"}
          </text>
          {hasChangeSeries ? (
            <text
              className="dc-axis-title is-change"
              x={right + 10}
              y={15}
              textAnchor="start"
            >
              {comparePrevious ? "环比%" : "同比%"}
            </text>
          ) : null}

          {/* Horizontal grid & ticks */}
          {Array.from({ length: 5 }, (_, index) => {
            const val =
              primaryScale.min +
              ((primaryScale.max - primaryScale.min) * index) / 4;
            const yPos = y(val, primaryScale);
            const changeTick =
              changeScale.min +
              ((changeScale.max - changeScale.min) * index) / 4;
            return (
              <g key={index}>
                <line
                  className="dc-chart-grid"
                  x1={left}
                  x2={right}
                  y1={yPos}
                  y2={yPos}
                />
                <text
                  className="dc-axis-tick"
                  x={left - 10}
                  y={yPos + 4}
                  textAnchor="end"
                >
                  {formatAxisTick(val, primary.unit)}
                </text>
                {hasChangeSeries ? (
                  <text
                    className="dc-axis-tick is-change"
                    x={right + 10}
                    y={yPos + 4}
                    textAnchor="start"
                  >
                    {`${Math.round(changeTick)}%`}
                  </text>
                ) : null}
              </g>
            );
          })}

          {/* Focused column highlight band */}
          {chartRows.length > 0 ? (
            <rect
              className="dc-focus-band"
              x={left + focusedIndex * slotWidth + 2}
              y={top}
              width={Math.max(0, slotWidth - 4)}
              height={plotHeight}
              rx={6}
            />
          ) : null}

          {/* Zero baseline */}
          <line
            className="dc-chart-zero"
            x1={left}
            x2={right}
            y1={y(0, primaryScale)}
            y2={y(0, primaryScale)}
          />

          {/* Bars & X labels */}
          {chartRows.map((row, index) => {
            const val = primaryValues[index];
            const isFocused = focusedIndex === index;
            const cx = x(index);
            const zeroY = y(0, primaryScale);
            const valY = val !== null ? y(val, primaryScale) : zeroY;
            const rectY = Math.min(zeroY, valY);
            const rectH = Math.max(2, Math.abs(valY - zeroY));
            const isNegative = val !== null && val < 0;
            const fillId = isNegative
              ? isFocused
                ? `url(#${gradPrefix}-neg-active)`
                : `url(#${gradPrefix}-neg)`
              : isFocused
                ? `url(#${gradPrefix}-pos-active)`
                : `url(#${gradPrefix}-pos)`;

            return (
              <g key={`${row.end_date}-${index}`}>
                {val !== null ? (
                  <rect
                    x={cx - barWidth / 2}
                    y={rectY}
                    width={barWidth}
                    height={rectH}
                    rx={4}
                    fill={fillId}
                  />
                ) : (
                  <text
                    className="dc-axis-tick"
                    x={cx}
                    y={bottom - 8}
                    textAnchor="middle"
                  >
                    —
                  </text>
                )}

                {primary.unit === "percent" &&
                val !== null &&
                (val < 0 || val > 100) ? (
                  <text
                    className="dc-overflow-arrow"
                    x={cx}
                    y={val > 100 ? top + 16 : bottom - 6}
                    textAnchor="middle"
                  >
                    <title>
                      {primary.label} {formatCompanyValue(val, "percent")}
                      ，超出 0~100% 固定轴范围
                    </title>
                    {val > 100 ? "↑" : "↓"}
                  </text>
                ) : null}

                <text
                  className={`dc-x-label${isFocused ? " is-active" : ""}`}
                  x={cx}
                  y={bottom + 22}
                  textAnchor="middle"
                >
                  {formatReportPeriodTag(row.end_date)}
                </text>
              </g>
            );
          })}

          {/* Change rate line & nodes */}
          {hasChangeSeries ? (
            <>
              <path
                d={changePath}
                fill="none"
                stroke="#f59e0b"
                strokeWidth={2.25}
                strokeLinecap="round"
                strokeLinejoin="round"
              />
              {changeValues.map((value, index) => {
                if (value === null) return null;
                const isFocused = focusedIndex === index;
                const cy = y(value, changeScale);
                return (
                  <g key={`pt-${index}`}>
                    {isFocused ? (
                      <circle
                        cx={x(index)}
                        cy={cy}
                        r={8}
                        fill="rgba(245, 158, 11, 0.18)"
                      />
                    ) : null}
                    <circle
                      cx={x(index)}
                      cy={cy}
                      r={isFocused ? 4.5 : 3.2}
                      fill="#fff"
                      stroke="#d97706"
                      strokeWidth={2}
                    />
                  </g>
                );
              })}
            </>
          ) : null}

          {/* Interactive crosshair */}
          {focus ? (
            <g className="dc-chart-crosshair" pointerEvents="none">
              <line
                x1={x(focusedIndex)}
                x2={x(focusedIndex)}
                y1={top}
                y2={bottom}
              />
              <line
                x1={left}
                x2={right}
                y1={focus.position}
                y2={focus.position}
              />
              <rect
                x={4}
                y={focus.position - 10}
                width={left - 10}
                height={20}
                rx={4}
              />
              <text x={left - 10} y={focus.position + 3.5} textAnchor="end">
                {formatAxisTick(cursorValue ?? 0, primary.unit)}
              </text>
            </g>
          ) : null}
        </svg>
      </div>
    </div>
  );
});

const CompanyHoldersBreakdown = memo(function CompanyHoldersBreakdown({
  rows,
  columns,
}: {
  rows: DetailCompanyDataset["rows"];
  columns: CompanyColumn[];
}) {
  const ratioColumns = useMemo(
    () => columns.filter((col) => col.unit === "percent"),
    [columns],
  );
  const typeColumn = useMemo(
    () =>
      columns.find(
        (col) => col.key === "holder_type" || col.key === "share_type",
      ),
    [columns],
  );

  const amounts = useMemo(
    () => rows.map((row) => companyNumber(row.hold_amount) ?? 0),
    [rows],
  );
  const maxAmount = useMemo(() => Math.max(1, ...amounts), [amounts]);

  // Concentration segments based on primary ratio column (hold_ratio)
  const concentration = useMemo(() => {
    const primaryRatioCol = ratioColumns[0];
    if (!primaryRatioCol) return null;
    const ratios = rows.map((row) => companyNumber(row[primaryRatioCol.key]) ?? 0);
    const total = ratios.reduce((acc, v) => acc + v, 0);
    if (total <= 0) return null;
    const top1 = ratios[0] ?? 0;
    const top2to5 = ratios.slice(1, 5).reduce((acc, v) => acc + v, 0);
    const top6to10 = ratios.slice(5, 10).reduce((acc, v) => acc + v, 0);
    const clampedTotal = Math.min(100, total);
    const rest = Math.max(0, 100 - clampedTotal);
    return {
      label: primaryRatioCol.label,
      top1,
      top2to5,
      top6to10,
      total,
      rest,
    };
  }, [ratioColumns, rows]);

  if (rows.length === 0) {
    return <div className="details-empty">暂无股东持仓明细</div>;
  }

  return (
    <div className="dc-holders-shell">
      {concentration ? (
        <div className="dc-holders-concentration">
          <div className="dc-holders-conc-head">
            <span className="dc-holders-conc-title">
              持股集中度（按{concentration.label}）
            </span>
            <div className="dc-holders-conc-legend">
              <span>
                <i className="is-top1" />
                第一大 {concentration.top1.toFixed(2)}%
              </span>
              {concentration.top2to5 > 0 ? (
                <span>
                  <i className="is-top5" />
                  第2-5大 {concentration.top2to5.toFixed(2)}%
                </span>
              ) : null}
              {concentration.top6to10 > 0 ? (
                <span>
                  <i className="is-top10" />
                  第6-10大 {concentration.top6to10.toFixed(2)}%
                </span>
              ) : null}
              <strong className="dc-holders-conc-total">
                前十合计 {concentration.total.toFixed(2)}%
              </strong>
            </div>
          </div>
          <div
            className="dc-holders-conc-bar"
            role="img"
            aria-label={`前十大股东合计${concentration.label}${concentration.total.toFixed(2)}%`}
          >
            <span
              className="is-top1"
              style={{ width: `${Math.min(100, concentration.top1)}%` }}
            />
            <span
              className="is-top5"
              style={{ width: `${Math.min(100, concentration.top2to5)}%` }}
            />
            <span
              className="is-top10"
              style={{ width: `${Math.min(100, concentration.top6to10)}%` }}
            />
          </div>
        </div>
      ) : null}

      <div className="dc-holders-list" role="list">
        {rows.map((row, index) => {
          const amount = amounts[index];
          const barPct = Math.max(2, (amount / maxAmount) * 100);
          const holderName = String(row.holder_name ?? "—");
          const holderType = typeColumn
            ? String(row[typeColumn.key] ?? "").trim()
            : "";
          return (
            <div
              className={`dc-holder-row${index < 3 ? " is-top3" : ""}`}
              key={`${holderName}-${index}`}
              role="listitem"
            >
              <span className={`dc-holder-rank${index < 3 ? " is-top3" : ""}`}>
                {index + 1}
              </span>
              <div className="dc-holder-main">
                <div className="dc-holder-title-line">
                  <strong className="dc-holder-name" title={holderName}>
                    {holderName}
                  </strong>
                  {holderType ? (
                    <span className="dc-holder-type">{holderType}</span>
                  ) : null}
                </div>
                <div className="dc-holder-bar-track" aria-hidden="true">
                  <span
                    className={`dc-holder-bar-fill${index === 0 ? " is-first" : index < 3 ? " is-top3" : ""}`}
                    style={{ width: `${barPct}%` }}
                  />
                </div>
              </div>
              <div className="dc-holder-stats">
                <strong className="dc-holder-shares">
                  {formatCompanyValue(row.hold_amount, "shares")}
                </strong>
                <div className="dc-holder-ratios">
                  {ratioColumns.map((col) => (
                    <span className="dc-holder-ratio-chip" key={col.key}>
                      <span>{col.label}</span>
                      <strong>{formatCompanyValue(row[col.key], "percent")}</strong>
                    </span>
                  ))}
                </div>
              </div>
            </div>
          );
        })}
      </div>
    </div>
  );
});

export default memo(function DetailCompanySection({
  sourcePath,
  tsCode,
}: {
  sourcePath: string;
  tsCode: string;
}) {
  const [data, setData] = useState<DetailCompanyDataset[] | null>(null);
  const [error, setError] = useState("");
  const [activeKey, setActiveKey] = useState("");
  const [selectedMetricByTab, setSelectedMetricByTab] = useState<
    Record<string, string>
  >({});
  const [tableOpen, setTableOpen] = useState(false);

  useEffect(() => {
    let cancelled = false;
    getStockDetailCompany({ sourcePath, tsCode })
      .then((result) => {
        if (!cancelled) {
          setData(result);
          setError("");
        }
      })
      .catch((reason: unknown) => {
        if (!cancelled) setError(String(reason));
      });
    return () => {
      cancelled = true;
    };
  }, [sourcePath, tsCode]);

  const availableTabs = useMemo(
    () =>
      COMPANY_TABS.filter((tab) =>
        data?.some(
          (item) => item.key === tab.key && (item.rows.length > 0 || item.error),
        ),
      ),
    [data],
  );

  const fundamentalTabs = useMemo(
    () => availableTabs.filter((tab) => tab.group === "基本面"),
    [availableTabs],
  );
  const shareholderTabs = useMemo(
    () => availableTabs.filter((tab) => tab.group === "股东"),
    [availableTabs],
  );

  const selected =
    availableTabs.find((tab) => tab.key === activeKey) ?? availableTabs[0];
  const dataset = data?.find((item) => item.key === selected?.key);
  const rows = useMemo(() => dataset?.rows ?? [], [dataset]);
  const latest = rows[0];
  const isTop10Tab = Boolean(selected?.key.startsWith("top10_"));
  const isHolderNumberTab = selected?.key === "stk_holdernumber";

  const activeMetricKey = useMemo(() => {
    if (!selected || isTop10Tab) return "";
    const saved = selectedMetricByTab[selected.key];
    const numericCols = selected.columns.filter(
      (col) =>
        col.unit !== "text" &&
        rows.some((row) => companyNumber(row[col.key]) !== null),
    );
    if (saved && numericCols.some((col) => col.key === saved)) {
      return saved;
    }
    return numericCols[0]?.key ?? "";
  }, [isTop10Tab, rows, selected, selectedMetricByTab]);

  // Compute KPI cards adapted to each tab category
  const kpiCards = useMemo(() => {
    if (!selected || rows.length === 0) return [];

    if (isTop10Tab) {
      const totalShares = rows.reduce(
        (acc, row) => acc + (companyNumber(row.hold_amount) ?? 0),
        0,
      );
      const totalRatio = rows.reduce(
        (acc, row) => acc + (companyNumber(row.hold_ratio) ?? 0),
        0,
      );
      const hasFloatRatio = selected.columns.some(
        (col) => col.key === "hold_float_ratio",
      );
      const totalFloatRatio = hasFloatRatio
        ? rows.reduce(
            (acc, row) => acc + (companyNumber(row.hold_float_ratio) ?? 0),
            0,
          )
        : null;
      const top1Ratio = companyNumber(latest?.hold_ratio);
      const top1Name = String(latest?.holder_name ?? "—");

      return [
        {
          key: "sum_shares",
          label: "前十大合计持股",
          value: formatCompanyValue(totalShares, "shares"),
          sub: `共披露 ${rows.length} 家`,
          delta: null as string | null,
          tone: "is-neutral",
          clickableKey: null as string | null,
        },
        {
          key: "sum_ratio",
          label:
            selected.key === "top10_holders"
              ? "前十大占总股本"
              : "前十大持股比例",
          value: `${totalRatio.toFixed(2)}%`,
          sub:
            totalFloatRatio != null && totalFloatRatio > 0
              ? `占流通股本 ${totalFloatRatio.toFixed(2)}%`
              : `报告期 ${formatReportPeriodTag(latest?.end_date)}`,
          delta: null as string | null,
          tone: "is-neutral",
          clickableKey: null as string | null,
        },
        {
          key: "top1",
          label: "第一大股东占比",
          value: top1Ratio != null ? `${top1Ratio.toFixed(2)}%` : "—",
          sub: top1Name,
          delta: null as string | null,
          tone: "is-neutral",
          clickableKey: null as string | null,
        },
      ];
    }

    if (isHolderNumberTab) {
      const nums = rows
        .map((row) => companyNumber(row.holder_num))
        .filter((v): v is number => v !== null);
      const current = companyNumber(rows[0]?.holder_num);
      const prev = companyNumber(rows[1]?.holder_num);
      const diff = current != null && prev != null ? current - prev : null;
      const pct =
        diff != null && prev != null && prev !== 0
          ? (diff / Math.abs(prev)) * 100
          : null;
      const minVal = nums.length > 0 ? Math.min(...nums) : null;
      const maxVal = nums.length > 0 ? Math.max(...nums) : null;
      return [
        {
          key: "holder_num",
          label: "最新股东户数",
          value: formatCompanyValue(current, "people"),
          sub: `报告期 ${formatCompanyValue(latest?.end_date, "date")}`,
          delta: pct != null ? `较上期 ${formatSignedPercent(pct)}` : null,
          tone: deltaToneClass(pct, true),
          clickableKey: null as string | null,
        },
        {
          key: "holder_diff",
          label: "较上期增减",
          value:
            diff != null
              ? `${diff > 0 ? "+" : ""}${diff.toLocaleString("zh-CN", { maximumFractionDigits: 0 })}户`
              : "—",
          sub:
            rows[1]?.end_date != null
              ? `对比 ${formatCompanyValue(rows[1].end_date, "date")}`
              : "暂无上期数据",
          delta: null as string | null,
          tone: "is-neutral",
          clickableKey: null as string | null,
        },
        {
          key: "holder_range",
          label: `近 ${rows.length} 期区间`,
          value:
            minVal != null && maxVal != null
              ? `${formatAxisTick(minVal, "people")} ~ ${formatAxisTick(maxVal, "people")}`
              : "—",
          sub: "历史低位至高位",
          delta: null as string | null,
          tone: "is-neutral",
          clickableKey: null as string | null,
        },
      ];
    }

    const chronological = [...rows].reverse();
    return selected.columns
      .filter((column) => column.unit !== "text")
      .slice(0, 4)
      .map((column) => {
        const values = chronological.map((row) =>
          companyNumber(row[column.key]),
        );
        const changes = computeSeriesChangeRates(chronological, values, false);
        const latestChange = changes[changes.length - 1];
        return {
          key: column.key,
          label: column.label,
          value: formatCompanyValue(latest?.[column.key], column.unit),
          sub: null as string | null,
          delta:
            latestChange != null
              ? `同比 ${formatSignedPercent(latestChange)}`
              : null,
          tone: deltaToneClass(latestChange, column.neutralDelta),
          clickableKey: column.key,
        };
      });
  }, [isHolderNumberTab, isTop10Tab, latest, rows, selected]);

  if (!error && data && availableTabs.length === 0) return null;

  return (
    <section
      className="details-card details-company-section"
      aria-label="基本面与股东"
    >
      <div className="dc-header">
        <div className="dc-header-left">
          <h3 className="details-subtitle">基本面与股东</h3>
          <span className="dc-header-badge">最新披露 · 独立于参考日</span>
        </div>
        {selected && latest ? (
          <div className="dc-period-chips">
            <span>
              报告期 <strong>{formatCompanyValue(latest.end_date, "date")}</strong>
            </span>
            <span>
              公告日 <strong>{formatCompanyValue(latest.ann_date, "date")}</strong>
            </span>
          </div>
        ) : null}
      </div>

      {error ? (
        <div className="details-empty" role="alert">
          {error}
        </div>
      ) : !data ? (
        <div className="details-empty" role="status">
          正在读取基本面与股东数据…
        </div>
      ) : selected ? (
        <>
          <div
            className="dc-tabs-bar"
            role="tablist"
            aria-label="公司数据分类"
          >
            {fundamentalTabs.length > 0 ? (
              <div className="dc-tab-group">
                <span className="dc-tab-group-label">基本面</span>
                <div className="dc-tab-pills">
                  {fundamentalTabs.map((tab) => (
                    <button
                      key={tab.key}
                      type="button"
                      role="tab"
                      id={`company-tab-${tab.key}`}
                      aria-selected={selected.key === tab.key}
                      aria-controls="company-data-panel"
                      className={selected.key === tab.key ? "is-active" : ""}
                      onClick={() => {
                        setActiveKey(tab.key);
                        setTableOpen(false);
                      }}
                    >
                      {tab.label}
                    </button>
                  ))}
                </div>
              </div>
            ) : null}
            {shareholderTabs.length > 0 ? (
              <div className="dc-tab-group">
                <span className="dc-tab-group-label">股东</span>
                <div className="dc-tab-pills">
                  {shareholderTabs.map((tab) => (
                    <button
                      key={tab.key}
                      type="button"
                      role="tab"
                      id={`company-tab-${tab.key}`}
                      aria-selected={selected.key === tab.key}
                      aria-controls="company-data-panel"
                      className={selected.key === tab.key ? "is-active" : ""}
                      onClick={() => {
                        setActiveKey(tab.key);
                        setTableOpen(false);
                      }}
                    >
                      {tab.label}
                    </button>
                  ))}
                </div>
              </div>
            ) : null}
          </div>

          <div
            id="company-data-panel"
            role="tabpanel"
            aria-labelledby={`company-tab-${selected.key}`}
            className="dc-panel"
          >
            {dataset?.error ? (
              <div className="details-empty" role="alert">
                {dataset.error}
              </div>
            ) : (
              <>
                {kpiCards.length > 0 ? (
                  <div
                    className={`dc-kpi-grid${kpiCards.length <= 3 ? " is-three" : ""}`}
                  >
                    {kpiCards.map((card) => {
                      const isSelectedMetric =
                        card.clickableKey !== null &&
                        card.clickableKey === activeMetricKey;
                      const content = (
                        <>
                          <div className="dc-kpi-top">
                            <span className="dc-kpi-label">{card.label}</span>
                            {card.delta ? (
                              <span className={`dc-kpi-delta ${card.tone}`}>
                                {card.delta}
                              </span>
                            ) : null}
                          </div>
                          <strong className="dc-kpi-value">{card.value}</strong>
                          {card.sub ? (
                            <span className="dc-kpi-sub" title={card.sub}>
                              {card.sub}
                            </span>
                          ) : null}
                        </>
                      );

                      if (card.clickableKey) {
                        const targetKey = card.clickableKey;
                        return (
                          <button
                            key={card.key}
                            type="button"
                            className={`dc-kpi-card is-interactive${isSelectedMetric ? " is-selected" : ""}`}
                            onClick={() =>
                              setSelectedMetricByTab((prev) => ({
                                ...prev,
                                [selected.key]: targetKey,
                              }))
                            }
                          >
                            {content}
                          </button>
                        );
                      }

                      return (
                        <div className="dc-kpi-card" key={card.key}>
                          {content}
                        </div>
                      );
                    })}
                  </div>
                ) : null}

                {isTop10Tab ? (
                  <CompanyHoldersBreakdown
                    key={selected.key}
                    rows={rows}
                    columns={selected.columns}
                  />
                ) : (
                  <CompanyTrendChart
                    key={selected.key}
                    rows={rows}
                    columns={selected.columns}
                    comparePrevious={isHolderNumberTab}
                    selectedKey={activeMetricKey}
                    onSelectKey={(nextKey) =>
                      setSelectedMetricByTab((prev) => ({
                        ...prev,
                        [selected.key]: nextKey,
                      }))
                    }
                  />
                )}

                <div className="dc-table-section">
                  <button
                    type="button"
                    className="dc-table-toggle"
                    aria-expanded={tableOpen}
                    onClick={() => setTableOpen((prev) => !prev)}
                  >
                    <span>
                      {tableOpen ? "收起数据明细" : "展开完整数据明细"}（
                      {rows.length} 条）
                    </span>
                    <span
                      className={`dc-table-chevron${tableOpen ? " is-open" : ""}`}
                      aria-hidden="true"
                    >
                      ▾
                    </span>
                  </button>

                  {tableOpen ? (
                    <div className="dc-table-wrap">
                      <table className="dc-table">
                        <thead>
                          <tr>
                            <th>{isTop10Tab ? "序号" : "报告期"}</th>
                            {selected.columns.map((column) => (
                              <th
                                key={column.key}
                                className={
                                  column.unit === "text" ? "is-text" : undefined
                                }
                              >
                                {column.label}
                              </th>
                            ))}
                            <th>公告日</th>
                          </tr>
                        </thead>
                        <tbody>
                          {rows.map((row, index) => (
                            <tr
                              key={`${row.end_date}-${row.holder_name ?? index}`}
                            >
                              <th scope="row">
                                {isTop10Tab
                                  ? index + 1
                                  : formatCompanyValue(row.end_date, "date")}
                              </th>
                              {selected.columns.map((column) => (
                                <td
                                  key={column.key}
                                  className={
                                    column.unit === "text"
                                      ? "is-text"
                                      : undefined
                                  }
                                >
                                  {formatCompanyValue(
                                    row[column.key],
                                    column.unit,
                                  )}
                                </td>
                              ))}
                              <td>
                                {formatCompanyValue(row.ann_date, "date")}
                              </td>
                            </tr>
                          ))}
                        </tbody>
                      </table>
                    </div>
                  ) : null}
                </div>
              </>
            )}
          </div>
        </>
      ) : null}
    </section>
  );
});
