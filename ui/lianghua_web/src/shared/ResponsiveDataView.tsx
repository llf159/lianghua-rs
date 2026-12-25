import { useState, type ReactNode } from "react";
import type { SortDirection } from "./tableSort";
import "./responsiveDataView.css";

export type MobileSortOption<K extends string> = {
  key: K;
  label: string;
};

export function MobileSortBar<K extends string>({
  options,
  sortKey,
  sortDirection,
  onToggle,
  prefix,
}: {
  options: readonly MobileSortOption<K>[];
  sortKey: K | null;
  sortDirection: SortDirection;
  onToggle: (key: K) => void;
  prefix?: ReactNode;
}) {
  return (
    <div className="m-sort-bar" role="toolbar" aria-label="排序选项">
      {prefix}
      {options.map((opt) => {
        const active = sortKey === opt.key && sortDirection !== null;
        const dir = active ? (sortDirection === "asc" ? "↑" : "↓") : "";
        return (
          <button
            key={opt.key}
            type="button"
            className={active ? "m-sort-pill is-active" : "m-sort-pill"}
            onClick={() => onToggle(opt.key)}
          >
            <span>{opt.label}</span>
            {dir ? <span className="m-sort-dir">{dir}</span> : null}
          </button>
        );
      })}
    </div>
  );
}

export type StockCardMetric = {
  label: string;
  value: ReactNode;
  tone?: "up" | "down" | "flat" | "accent" | "default";
};

export function StockCard({
  rank,
  title,
  code,
  badges,
  primaryValue,
  primarySub,
  primaryTone = "default",
  metrics,
  footer,
  extra,
  highlighted = false,
  className = "",
}: {
  rank?: ReactNode;
  title: ReactNode;
  code?: ReactNode;
  badges?: ReactNode;
  primaryValue?: ReactNode;
  primarySub?: ReactNode;
  primaryTone?: "up" | "down" | "flat" | "accent" | "default";
  metrics: StockCardMetric[];
  footer?: ReactNode;
  extra?: ReactNode;
  highlighted?: boolean;
  className?: string;
}) {
  const [expanded, setExpanded] = useState(false);

  return (
    <article
      className={`m-stock-card${highlighted ? " is-highlighted" : ""}${className ? ` ${className}` : ""}`}
    >
      <div className="m-stock-card-head">
        <div className="m-stock-card-ident">
          {rank !== undefined && rank !== null ? (
            <span className="m-stock-card-rank tabular-nums">{rank}</span>
          ) : null}
          <div className="m-stock-card-title-block">
            <div className="m-stock-card-title">{title}</div>
            {code ? <div className="m-stock-card-code tabular-nums">{code}</div> : null}
          </div>
        </div>

        {primaryValue !== undefined ? (
          <div className={`m-stock-card-primary tone-${primaryTone} tabular-nums`}>
            <div className="m-stock-card-primary-val">{primaryValue}</div>
            {primarySub !== undefined && primarySub !== null ? (
              <div className="m-stock-card-primary-sub">{primarySub}</div>
            ) : null}
          </div>
        ) : null}
      </div>

      {badges ? <div className="m-stock-card-badges">{badges}</div> : null}

      {metrics.length > 0 ? (
        <div
          className="m-stock-card-metrics"
          style={{
            gridTemplateColumns: `repeat(${Math.min(metrics.length, 4)}, minmax(0, 1fr))`,
          }}
        >
          {metrics.map((metric, idx) => (
            <div className="m-stock-metric" key={idx}>
              <span className="m-stock-metric-label">{metric.label}</span>
              <span
                className={`m-stock-metric-val tone-${metric.tone ?? "default"} tabular-nums`}
              >
                {metric.value}
              </span>
            </div>
          ))}
        </div>
      ) : null}

      {footer || extra ? (
        <div className="m-stock-card-foot">
          <div className="m-stock-card-foot-main">{footer}</div>
          {extra ? (
            <button
              type="button"
              className="m-stock-card-expand-btn"
              onClick={() => setExpanded((v) => !v)}
              aria-expanded={expanded}
            >
              {expanded ? "收起 ▴" : "详情 ▾"}
            </button>
          ) : null}
        </div>
      ) : null}

      {extra && expanded ? <div className="m-stock-card-extra">{extra}</div> : null}
    </article>
  );
}

export function CollapsibleFilterBar({
  summaryItems,
  actions,
  defaultOpen = false,
  toggleLabel = "筛选",
  activeCount = 0,
  children,
}: {
  summaryItems: readonly (string | null | undefined | false)[];
  actions?: ReactNode;
  defaultOpen?: boolean;
  toggleLabel?: string;
  activeCount?: number;
  children: ReactNode;
}) {
  const [open, setOpen] = useState(defaultOpen);
  const pills = summaryItems.filter((item): item is string => Boolean(item));

  return (
    <div className="c-filter-shell">
      <div className="c-filter-bar">
        <div className="c-filter-pills">
          {pills.map((text, idx) => (
            <span key={idx} className="c-filter-pill">
              {text}
            </span>
          ))}
        </div>
        <div className="c-filter-actions">
          <button
            type="button"
            className={`c-filter-toggle${open || activeCount > 0 ? " is-active" : ""}`}
            aria-expanded={open}
            onClick={() => setOpen((v) => !v)}
          >
            {toggleLabel}
            {activeCount > 0 ? ` (${activeCount})` : ""}
            <span className="c-filter-arrow">{open ? " ▴" : " ▾"}</span>
          </button>
          {actions}
        </div>
      </div>
      {open ? <div className="c-filter-body">{children}</div> : null}
    </div>
  );
}
