import { useCallback, useEffect, useRef, useState } from "react";
import {
  getMarketStatePanel,
  type MarketStateMetric,
  type MarketStatePanelData,
} from "../../../apis/strategyTrigger";
import MarketPanelConfigEditor from "./MarketPanelConfigEditor";
import "../css/MarketStatePanel.css";

type MarketStatePanelProps = {
  sourcePath: string;
  referenceTradeDate?: string;
  refreshToken?: number;
  hideConfigButton?: boolean;
};

function formatDate(value?: string | null) {
  if (!value || value.length !== 8) {
    return "--";
  }
  return `${value.slice(0, 4)}-${value.slice(4, 6)}-${value.slice(6, 8)}`;
}

function formatMetricValue(
  value: number | null | undefined,
  unit: string,
  precision: number,
  signed = false,
) {
  if (value === null || value === undefined || !Number.isFinite(value)) {
    return "--";
  }
  const fixed = value.toFixed(precision);
  const prefix = signed && value > 0 ? "+" : "";
  return `${prefix}${fixed}${unit}`;
}

function getValueToneClass(
  value: number | null | undefined,
  metric: MarketStateMetric,
  isDelta = false,
) {
  if (value === null || value === undefined || !Number.isFinite(value) || value === 0) {
    return "msp-val-flat";
  }
  if (!isDelta && metric.tone === "neutral") {
    return "msp-val-neutral";
  }
  return value > 0 ? "msp-val-up" : "msp-val-down";
}

export default function MarketStatePanel({
  sourcePath,
  referenceTradeDate,
  refreshToken,
  hideConfigButton = false,
}: MarketStatePanelProps) {
  const [data, setData] = useState<MarketStatePanelData | null>(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState("");
  const [expanded, setExpanded] = useState(false);
  const [configOpen, setConfigOpen] = useState(false);

  const reqIdRef = useRef(0);

  const loadPanel = useCallback(async () => {
    const trimmed = sourcePath.trim();
    if (!trimmed) {
      setData(null);
      return;
    }
    const reqId = ++reqIdRef.current;
    setLoading(true);
    setError("");
    try {
      const normalizedDate = referenceTradeDate?.replaceAll("-", "").trim();
      const result = await getMarketStatePanel({
        sourcePath: trimmed,
        referenceTradeDate: normalizedDate || undefined,
      });
      if (reqId !== reqIdRef.current) {
        return;
      }
      setData(result);
    } catch (err) {
      if (reqId !== reqIdRef.current) {
        return;
      }
      setError(`读取市场状态失败: ${String(err)}`);
    } finally {
      if (reqId === reqIdRef.current) {
        setLoading(false);
      }
    }
  }, [sourcePath, referenceTradeDate]);

  useEffect(() => {
    void loadPanel();
  }, [loadPanel, refreshToken]);

  if (!sourcePath.trim()) {
    return null;
  }

  const columns = data?.columns ?? [];
  const primaryCol = columns.find((col) => col.primary) ?? columns[0] ?? null;
  const secondaryCols = columns.filter((col) => col.key !== primaryCol?.key);
  const showDeltaCol = (data?.delta_sessions ?? 0) > 0;

  return (
    <section className="msp-card">
      <header className="msp-header">
        <div className="msp-title-wrap">
          <h3 className="msp-title">{data?.title ?? "市场状态分析"}</h3>
          <span className="msp-meta-pill">
            分析日 {formatDate(data?.resolved_trade_date)}
          </span>
          {showDeltaCol && data?.delta_trade_date ? (
            <span className="msp-meta-pill msp-meta-muted">
              变化基准 {formatDate(data.delta_trade_date)}（{data.delta_sessions}日）
            </span>
          ) : null}
          <span className="msp-meta-pill msp-meta-muted">
            {data?.config_source === "custom" ? "自定义配置" : "默认模板"}
          </span>
          {data?.tags.map((tag) => (
            <span
              key={tag.label}
              className={`msp-tag msp-tag-${tag.tone === "up" ? "up" : tag.tone === "down" ? "down" : "neutral"}`}
            >
              {tag.label}
            </span>
          ))}
        </div>

        <div className="msp-actions">
          {data?.status === "ok" && data.groups.length > 0 ? (
            <button
              type="button"
              className="msp-btn"
              onClick={() => setExpanded((v) => !v)}
            >
              {expanded ? "收起完整明细" : "展开完整明细"}
            </button>
          ) : null}
          {!hideConfigButton ? (
            <button type="button" className="msp-btn" onClick={() => setConfigOpen(true)}>
              面板配置
            </button>
          ) : null}
          <button
            type="button"
            className="msp-btn"
            onClick={() => void loadPanel()}
            disabled={loading}
          >
            {loading ? "刷新中..." : "刷新"}
          </button>
        </div>
      </header>

      {error ? <div className="msp-notice msp-notice-error">{error}</div> : null}

      {data?.message ? (
        <div className="msp-notice msp-notice-warn">{data.message}</div>
      ) : null}

      {data?.status === "ok" && data.groups.length > 0 ? (
        <>
          <div className="msp-summary-grid">
            {data.groups.map((group) => {
              const summaryMetrics = group.metrics.filter((m) => m.summary);
              const visibleMetrics =
                summaryMetrics.length > 0 ? summaryMetrics : group.metrics.slice(0, 3);
              return (
                <div key={group.key} className="msp-axis-card">
                  <div className="msp-axis-head">
                    <strong>{group.title}</strong>
                    {group.description ? (
                      <span className="msp-axis-desc" title={group.description}>
                        {group.description}
                      </span>
                    ) : null}
                  </div>
                  <div className="msp-axis-metrics">
                    {visibleMetrics.map((metric) => {
                      const primaryVal = primaryCol
                        ? (metric.values[primaryCol.key] ?? null)
                        : null;
                      const fallbackCol =
                        primaryVal !== null
                          ? primaryCol
                          : (columns.find((col) => metric.values[col.key] !== null && metric.values[col.key] !== undefined) ?? primaryCol);
                      const displayVal = fallbackCol
                        ? (metric.values[fallbackCol.key] ?? null)
                        : null;
                      const otherCols =
                        fallbackCol === primaryCol
                          ? secondaryCols
                          : columns.filter((col) => col.key !== fallbackCol?.key);
                      return (
                        <div key={metric.key} className="msp-metric-row">
                          <div className="msp-metric-main">
                            <span className="msp-metric-label">{metric.label}</span>
                            <strong
                              className={`msp-metric-primary ${getValueToneClass(displayVal, metric)}`}
                            >
                              {formatMetricValue(displayVal, metric.unit, metric.precision)}
                            </strong>
                          </div>
                          <div className="msp-metric-sub">
                            {otherCols.map((col) => {
                              const colVal = metric.values[col.key];
                              if (colVal === null || colVal === undefined) {
                                return null;
                              }
                              return (
                                <span key={col.key}>
                                  {col.short_label}{" "}
                                  {formatMetricValue(colVal, metric.unit, metric.precision)}
                                </span>
                              );
                            })}
                            {showDeltaCol && metric.delta !== null ? (
                              <span className={getValueToneClass(metric.delta, metric, true)}>
                                {data.delta_label}{" "}
                                {formatMetricValue(
                                  metric.delta,
                                  metric.delta_unit,
                                  metric.precision,
                                  true,
                                )}
                              </span>
                            ) : fallbackCol ? (
                              <span>{fallbackCol.short_label}</span>
                            ) : null}
                          </div>
                        </div>
                      );
                    })}
                  </div>
                </div>
              );
            })}
          </div>

          {expanded ? (
            <div className="msp-detail-grid">
              {data.groups.map((group) => (
                <div key={`detail-${group.key}`} className="msp-detail-card">
                  <div className="msp-detail-head">
                    <h4>{group.title}</h4>
                    {group.description ? <span>{group.description}</span> : null}
                  </div>
                  <div className="msp-table-wrap">
                    <table className="msp-table">
                      <thead>
                        <tr>
                          <th>指标</th>
                          {columns.map((col) => (
                            <th key={col.key}>{col.label}</th>
                          ))}
                          {showDeltaCol ? <th>{data.delta_label}</th> : null}
                        </tr>
                      </thead>
                      <tbody>
                        {group.metrics.map((metric) => (
                          <tr key={metric.key}>
                            <td>{metric.label}</td>
                            {columns.map((col) => {
                              const val = metric.values[col.key] ?? null;
                              const formatted = formatMetricValue(
                                val,
                                metric.unit,
                                metric.precision,
                              );
                              return (
                                <td
                                  key={col.key}
                                  className={getValueToneClass(val, metric)}
                                >
                                  {col.primary ? <strong>{formatted}</strong> : formatted}
                                </td>
                              );
                            })}
                            {showDeltaCol ? (
                              <td className={getValueToneClass(metric.delta, metric, true)}>
                                {formatMetricValue(
                                  metric.delta,
                                  metric.delta_unit,
                                  metric.precision,
                                  true,
                                )}
                              </td>
                            ) : null}
                          </tr>
                        ))}
                      </tbody>
                    </table>
                  </div>
                </div>
              ))}
            </div>
          ) : null}
        </>
      ) : null}

      {configOpen ? (
        <div
          className="msp-modal-mask"
          role="dialog"
          aria-modal="true"
          aria-label="市场状态面板配置"
          onClick={() => setConfigOpen(false)}
        >
          <section className="msp-modal-card msp-modal-card-wide" onClick={(e) => e.stopPropagation()}>
            <header className="msp-modal-header">
              <div>
                <h3>市场状态面板配置</h3>
                <p>可视化管理列定义、分组卡片、指标绑定与状态标签，也可切换原始 TOML。</p>
              </div>
              <button
                type="button"
                className="msp-btn"
                onClick={() => setConfigOpen(false)}
              >
                关闭
              </button>
            </header>

            <MarketPanelConfigEditor
              sourcePath={sourcePath}
              onSaved={() => {
                void loadPanel();
              }}
              onClose={() => setConfigOpen(false)}
            />
          </section>
        </div>
      ) : null}
    </section>
  );
}
