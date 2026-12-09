import { useCallback, useEffect, useRef, useState } from "react";
import {
  getMarketPanelConfig,
  getMarketStatePanel,
  resetMarketPanelConfig,
  saveMarketPanelConfig,
  type MarketPanelConfigData,
  type MarketStateMetric,
  type MarketStatePanelData,
} from "../../../apis/strategyTrigger";
import "../css/MarketStatePanel.css";

type MarketStatePanelProps = {
  sourcePath: string;
  referenceTradeDate?: string;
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
  const nonDirectionalUnits = ["组", "倍"];
  const unit = isDelta ? metric.delta_unit : metric.unit;
  if (!isDelta && (nonDirectionalUnits.includes(unit) || metric.key.includes("up") || metric.key.includes("keep") || metric.key.includes("dd") || metric.key.includes("vol"))) {
    return "msp-val-neutral";
  }
  return value > 0 ? "msp-val-up" : "msp-val-down";
}

export default function MarketStatePanel({
  sourcePath,
  referenceTradeDate,
}: MarketStatePanelProps) {
  const [data, setData] = useState<MarketStatePanelData | null>(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState("");
  const [expanded, setExpanded] = useState(false);

  const [configOpen, setConfigOpen] = useState(false);
  const [configData, setConfigData] = useState<MarketPanelConfigData | null>(null);
  const [configDraft, setConfigDraft] = useState("");
  const [configLoading, setConfigLoading] = useState(false);
  const [configSaving, setConfigSaving] = useState(false);
  const [configError, setConfigError] = useState("");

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
  }, [loadPanel]);

  const onOpenConfig = async () => {
    const trimmed = sourcePath.trim();
    if (!trimmed) return;
    setConfigOpen(true);
    setConfigLoading(true);
    setConfigError("");
    try {
      const cfg = await getMarketPanelConfig(trimmed);
      setConfigData(cfg);
      setConfigDraft(cfg.raw_toml);
    } catch (err) {
      setConfigError(`读取面板配置失败: ${String(err)}`);
    } finally {
      setConfigLoading(false);
    }
  };

  const onSaveConfig = async () => {
    const trimmed = sourcePath.trim();
    if (!trimmed) return;
    setConfigSaving(true);
    setConfigError("");
    try {
      const cfg = await saveMarketPanelConfig(trimmed, configDraft);
      setConfigData(cfg);
      setConfigDraft(cfg.raw_toml);
      setConfigOpen(false);
      await loadPanel();
    } catch (err) {
      setConfigError(`保存配置失败: ${String(err)}`);
    } finally {
      setConfigSaving(false);
    }
  };

  const onResetConfig = async () => {
    const trimmed = sourcePath.trim();
    if (!trimmed) return;
    setConfigSaving(true);
    setConfigError("");
    try {
      const cfg = await resetMarketPanelConfig(trimmed);
      setConfigData(cfg);
      setConfigDraft(cfg.raw_toml);
      await loadPanel();
    } catch (err) {
      setConfigError(`恢复默认配置失败: ${String(err)}`);
    } finally {
      setConfigSaving(false);
    }
  };

  if (!sourcePath.trim()) {
    return null;
  }

  return (
    <section className="msp-card">
      <header className="msp-header">
        <div className="msp-title-wrap">
          <h3 className="msp-title">{data?.title ?? "市场状态分析"}</h3>
          <span className="msp-meta-pill">
            分析日 {formatDate(data?.resolved_trade_date)}
          </span>
          {data?.delta_trade_date ? (
            <span className="msp-meta-pill msp-meta-muted">
              变化基准 {formatDate(data.delta_trade_date)}（{data.delta_sessions}日）
            </span>
          ) : null}
          <span className="msp-meta-pill msp-meta-muted">
            {data?.config_source === "custom" ? "自定义配置" : "默认四轴"}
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
          <button type="button" className="msp-btn" onClick={() => void onOpenConfig()}>
            面板配置
          </button>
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
                      const primary = metric.v10 ?? metric.v20 ?? metric.v5;
                      const primaryLabel =
                        metric.v10 !== null ? "10日" : metric.v20 !== null ? "20日" : "5日";
                      return (
                        <div key={metric.key} className="msp-metric-row">
                          <div className="msp-metric-main">
                            <span className="msp-metric-label">{metric.label}</span>
                            <strong
                              className={`msp-metric-primary ${getValueToneClass(primary, metric)}`}
                            >
                              {formatMetricValue(primary, metric.unit, metric.precision)}
                            </strong>
                          </div>
                          <div className="msp-metric-sub">
                            <span>
                              20日 {formatMetricValue(metric.v20, metric.unit, metric.precision)}
                            </span>
                            {metric.v5 !== null ? (
                              <span>
                                5日 {formatMetricValue(metric.v5, metric.unit, metric.precision)}
                              </span>
                            ) : null}
                            {metric.delta !== null ? (
                              <span className={getValueToneClass(metric.delta, metric, true)}>
                                较{data.delta_sessions}日前{" "}
                                {formatMetricValue(
                                  metric.delta,
                                  metric.delta_unit,
                                  metric.precision,
                                  true,
                                )}
                              </span>
                            ) : (
                              <span>主值({primaryLabel})</span>
                            )}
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
                          <th>20日背景</th>
                          <th>10日运行</th>
                          <th>5日短期</th>
                          <th>较{data.delta_sessions}日前</th>
                        </tr>
                      </thead>
                      <tbody>
                        {group.metrics.map((metric) => (
                          <tr key={metric.key}>
                            <td>{metric.label}</td>
                            <td className={getValueToneClass(metric.v20, metric)}>
                              {formatMetricValue(metric.v20, metric.unit, metric.precision)}
                            </td>
                            <td className={getValueToneClass(metric.v10, metric)}>
                              <strong>
                                {formatMetricValue(metric.v10, metric.unit, metric.precision)}
                              </strong>
                            </td>
                            <td className={getValueToneClass(metric.v5, metric)}>
                              {formatMetricValue(metric.v5, metric.unit, metric.precision)}
                            </td>
                            <td className={getValueToneClass(metric.delta, metric, true)}>
                              {formatMetricValue(
                                metric.delta,
                                metric.delta_unit,
                                metric.precision,
                                true,
                              )}
                            </td>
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
          <section className="msp-modal-card" onClick={(e) => e.stopPropagation()}>
            <header className="msp-modal-header">
              <div>
                <h3>市场状态面板配置（market_panel.toml）</h3>
                <p>
                  通过 TOML 自由增删分组、绑定 ind.toml 中的 market 指标、编写派生四则表达式与可选状态标签。
                </p>
              </div>
              <button
                type="button"
                className="msp-btn"
                onClick={() => setConfigOpen(false)}
              >
                关闭
              </button>
            </header>

            {configError ? (
              <div className="msp-notice msp-notice-error">{configError}</div>
            ) : null}

            {configData ? (
              <div className="msp-config-meta">
                <span>配置文件：{configData.config_path}</span>
                <span>
                  行情库已落库 market 指标：{configData.available_indicators.length} 项
                </span>
              </div>
            ) : null}

            <textarea
              className="msp-config-editor"
              value={configDraft}
              onChange={(e) => setConfigDraft(e.target.value)}
              disabled={configLoading || configSaving}
              spellCheck={false}
            />

            {configData && configData.available_indicators.length > 0 ? (
              <details className="msp-available-details">
                <summary>
                  查看当前行情库可用的 {configData.available_indicators.length} 项 market 指标名
                </summary>
                <div className="msp-available-list">
                  {configData.available_indicators.map((name) => (
                    <code key={name}>{name}</code>
                  ))}
                </div>
              </details>
            ) : null}

            <footer className="msp-modal-footer">
              <button
                type="button"
                className="msp-btn"
                onClick={() => void onResetConfig()}
                disabled={configLoading || configSaving}
              >
                恢复默认四轴
              </button>
              <button
                type="button"
                className="msp-btn msp-btn-primary"
                onClick={() => void onSaveConfig()}
                disabled={configLoading || configSaving}
              >
                {configSaving ? "保存中..." : "保存并生效"}
              </button>
            </footer>
          </section>
        </div>
      ) : null}
    </section>
  );
}
