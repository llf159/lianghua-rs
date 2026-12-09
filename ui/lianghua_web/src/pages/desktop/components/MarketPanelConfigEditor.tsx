import { useEffect, useId, useState } from "react";
import {
  getMarketPanelConfig,
  resetMarketPanelConfig,
  saveMarketPanelConfig,
  saveMarketPanelConfigStructured,
  type MarketPanelColumnConfig,
  type MarketPanelConfig,
  type MarketPanelConfigData,
  type MarketPanelGroupConfig,
  type MarketPanelMetricConfig,
  type MarketPanelTagConfig,
} from "../../../apis/strategyTrigger";

type MetricDraft = Omit<MarketPanelMetricConfig, "precision"> & {
  precisionDraft: string;
};

type GroupDraft = Omit<MarketPanelGroupConfig, "metric"> & {
  metric: MetricDraft[];
};

type ConfigDraft = Omit<MarketPanelConfig, "delta_sessions" | "group"> & {
  deltaSessionsDraft: string;
  group: GroupDraft[];
};

function toDraft(cfg: MarketPanelConfig): ConfigDraft {
  return {
    version: cfg.version || 1,
    title: cfg.title,
    deltaSessionsDraft: String(cfg.delta_sessions ?? 5),
    delta_label: cfg.delta_label ?? "",
    column: cfg.column.map((c) => ({
      key: c.key,
      label: c.label,
      short_label: c.short_label ?? "",
      primary: c.primary,
    })),
    tag: cfg.tag.map((t) => ({ ...t })),
    group: cfg.group.map((g) => ({
      key: g.key,
      title: g.title,
      description: g.description,
      metric: g.metric.map((m) => ({
        key: m.key,
        label: m.label,
        unit: m.unit,
        delta_unit: m.delta_unit,
        precisionDraft: String(m.precision ?? 2),
        summary: m.summary,
        tone: m.tone || "signed",
        delta_col: m.delta_col ?? "",
        values: { ...m.values },
      })),
    })),
  };
}

function fromDraft(draft: ConfigDraft): MarketPanelConfig {
  const deltaRaw = draft.deltaSessionsDraft.trim();
  if (deltaRaw === "" || !/^\d+$/.test(deltaRaw)) {
    throw new Error("变化基准交易日数须为非负整数（0 表示隐藏变化列）。");
  }
  const delta_sessions = Number.parseInt(deltaRaw, 10);

  const groups: MarketPanelGroupConfig[] = draft.group.map((g, gi) => ({
    key: g.key.trim() || `group_${gi + 1}`,
    title: g.title.trim(),
    description: g.description.trim(),
    metric: g.metric.map((m, mi) => {
      const precRaw = m.precisionDraft.trim();
      if (precRaw === "" || !/^\d+$/.test(precRaw)) {
        throw new Error(`指标「${m.label || m.key || `#${mi + 1}`}」的小数位须为非负整数。`);
      }
      const precision = Number.parseInt(precRaw, 10);
      return {
        key: m.key.trim() || `metric_${mi + 1}`,
        label: m.label.trim(),
        unit: m.unit,
        delta_unit: m.delta_unit,
        precision,
        summary: m.summary,
        tone: m.tone || "signed",
        delta_col: m.delta_col?.trim() || null,
        values: { ...m.values },
      };
    }),
  }));

  return {
    version: 1,
    title: draft.title.trim() || "市场状态分析",
    delta_sessions,
    delta_label: draft.delta_label?.trim() || null,
    column: draft.column.map((c) => ({
      key: c.key.trim(),
      label: c.label.trim(),
      short_label: c.short_label?.trim() || null,
      primary: c.primary,
    })),
    tag: draft.tag.map((t) => ({
      label: t.label.trim(),
      expr: t.expr.trim(),
      tone: t.tone || "neutral",
    })),
    group: groups,
  };
}

function moveItem<T>(list: T[], from: number, to: number): T[] {
  if (to < 0 || to >= list.length) return list;
  const copy = list.slice();
  const [item] = copy.splice(from, 1);
  copy.splice(to, 0, item);
  return copy;
}

type MarketPanelConfigEditorProps = {
  sourcePath: string;
  onSaved?: () => void;
  onClose?: () => void;
};

export default function MarketPanelConfigEditor({
  sourcePath,
  onSaved,
  onClose,
}: MarketPanelConfigEditorProps) {
  const datalistId = useId();
  const [mode, setMode] = useState<"visual" | "toml">("visual");
  const [configData, setConfigData] = useState<MarketPanelConfigData | null>(null);
  const [draft, setDraft] = useState<ConfigDraft | null>(null);
  const [rawToml, setRawToml] = useState("");
  const [collapsedGroups, setCollapsedGroups] = useState<Record<number, boolean>>({});
  const [loading, setLoading] = useState(false);
  const [saving, setSaving] = useState(false);
  const [error, setError] = useState("");
  const [notice, setNotice] = useState("");

  useEffect(() => {
    const trimmed = sourcePath.trim();
    if (!trimmed) return;
    let cancelled = false;
    setLoading(true);
    setError("");
    setNotice("");
    void (async () => {
      try {
        const data = await getMarketPanelConfig(trimmed);
        if (cancelled) return;
        setConfigData(data);
        setDraft(toDraft(data.config));
        setRawToml(data.raw_toml);
      } catch (err) {
        if (!cancelled) {
          setError(`读取面板配置失败: ${String(err)}`);
        }
      } finally {
        if (!cancelled) {
          setLoading(false);
        }
      }
    })();
    return () => {
      cancelled = true;
    };
  }, [sourcePath]);

  const applySaved = (data: MarketPanelConfigData, message: string) => {
    setConfigData(data);
    setDraft(toDraft(data.config));
    setRawToml(data.raw_toml);
    setNotice(message);
    setError("");
    onSaved?.();
  };

  const onSave = async () => {
    const trimmed = sourcePath.trim();
    if (!trimmed) return;
    setSaving(true);
    setError("");
    setNotice("");
    try {
      if (mode === "toml") {
        const saved = await saveMarketPanelConfig(trimmed, rawToml);
        applySaved(saved, "已保存 market_panel.toml 并生效。");
      } else if (draft) {
        const structured = fromDraft(draft);
        const saved = await saveMarketPanelConfigStructured(trimmed, structured);
        applySaved(saved, "已保存可视化配置并生效。");
      }
    } catch (err) {
      setError(`保存配置失败: ${String(err)}`);
    } finally {
      setSaving(false);
    }
  };

  const onReset = async () => {
    const trimmed = sourcePath.trim();
    if (!trimmed) return;
    setSaving(true);
    setError("");
    setNotice("");
    try {
      const reset = await resetMarketPanelConfig(trimmed);
      applySaved(reset, "已恢复内置默认模板。");
    } catch (err) {
      setError(`恢复默认配置失败: ${String(err)}`);
    } finally {
      setSaving(false);
    }
  };

  const updateColumn = (index: number, patch: Partial<MarketPanelColumnConfig>) => {
    setDraft((prev) => {
      if (!prev) return prev;
      const oldKey = prev.column[index]?.key;
      const nextCols = prev.column.map((c, i) => {
        if (patch.primary === true) {
          return i === index ? { ...c, ...patch, primary: true } : { ...c, primary: false };
        }
        return i === index ? { ...c, ...patch } : c;
      });
      let nextGroups = prev.group;
      if (patch.key !== undefined && oldKey && patch.key !== oldKey) {
        nextGroups = prev.group.map((g) => ({
          ...g,
          metric: g.metric.map((m) => {
            const values = { ...m.values };
            if (oldKey in values) {
              values[patch.key!] = values[oldKey];
              delete values[oldKey];
            }
            return {
              ...m,
              delta_col: m.delta_col === oldKey ? patch.key! : m.delta_col,
              values,
            };
          }),
        }));
      }
      return { ...prev, column: nextCols, group: nextGroups };
    });
  };

  const addColumn = () => {
    setDraft((prev) => {
      if (!prev) return prev;
      const idx = prev.column.length + 1;
      return {
        ...prev,
        column: [
          ...prev.column,
          {
            key: `col${idx}`,
            label: `列${idx}`,
            short_label: `列${idx}`,
            primary: prev.column.length === 0,
          },
        ],
      };
    });
  };

  const removeColumn = (index: number) => {
    setDraft((prev) => {
      if (!prev || prev.column.length <= 1) return prev;
      const removedKey = prev.column[index].key;
      const nextCols = prev.column.filter((_, i) => i !== index);
      if (!nextCols.some((c) => c.primary) && nextCols.length > 0) {
        nextCols[0] = { ...nextCols[0], primary: true };
      }
      const nextGroups = prev.group.map((g) => ({
        ...g,
        metric: g.metric.map((m) => {
          const values = { ...m.values };
          delete values[removedKey];
          return {
            ...m,
            delta_col: m.delta_col === removedKey ? "" : m.delta_col,
            values,
          };
        }),
      }));
      return { ...prev, column: nextCols, group: nextGroups };
    });
  };

  const addGroup = () => {
    setDraft((prev) => {
      if (!prev) return prev;
      const idx = prev.group.length + 1;
      return {
        ...prev,
        group: [
          ...prev.group,
          {
            key: `group_${idx}`,
            title: `新分组 ${idx}`,
            description: "",
            metric: [],
          },
        ],
      };
    });
  };

  const updateGroup = (index: number, patch: Partial<GroupDraft>) => {
    setDraft((prev) =>
      prev
        ? {
            ...prev,
            group: prev.group.map((g, i) => (i === index ? { ...g, ...patch } : g)),
          }
        : prev,
    );
  };

  const removeGroup = (index: number) => {
    setDraft((prev) =>
      prev ? { ...prev, group: prev.group.filter((_, i) => i !== index) } : prev,
    );
  };

  const addMetric = (groupIndex: number) => {
    setDraft((prev) => {
      if (!prev) return prev;
      return {
        ...prev,
        group: prev.group.map((g, gi) => {
          if (gi !== groupIndex) return g;
          const idx = g.metric.length + 1;
          return {
            ...g,
            metric: [
              ...g.metric,
              {
                key: `m_${idx}`,
                label: `新指标 ${idx}`,
                unit: "%",
                delta_unit: "pp",
                precisionDraft: "2",
                summary: g.metric.length < 3,
                tone: "signed",
                delta_col: "",
                values: {},
              },
            ],
          };
        }),
      };
    });
  };

  const updateMetric = (
    groupIndex: number,
    metricIndex: number,
    patch: Partial<MetricDraft>,
  ) => {
    setDraft((prev) =>
      prev
        ? {
            ...prev,
            group: prev.group.map((g, gi) =>
              gi === groupIndex
                ? {
                    ...g,
                    metric: g.metric.map((m, mi) =>
                      mi === metricIndex ? { ...m, ...patch } : m,
                    ),
                  }
                : g,
            ),
          }
        : prev,
    );
  };

  const removeMetric = (groupIndex: number, metricIndex: number) => {
    setDraft((prev) =>
      prev
        ? {
            ...prev,
            group: prev.group.map((g, gi) =>
              gi === groupIndex
                ? { ...g, metric: g.metric.filter((_, mi) => mi !== metricIndex) }
                : g,
            ),
          }
        : prev,
    );
  };

  const addTag = () => {
    setDraft((prev) =>
      prev
        ? {
            ...prev,
            tag: [...prev.tag, { label: "新标签", expr: "", tone: "neutral" }],
          }
        : prev,
    );
  };

  const updateTag = (index: number, patch: Partial<MarketPanelTagConfig>) => {
    setDraft((prev) =>
      prev
        ? {
            ...prev,
            tag: prev.tag.map((t, i) => (i === index ? { ...t, ...patch } : t)),
          }
        : prev,
    );
  };

  const removeTag = (index: number) => {
    setDraft((prev) =>
      prev ? { ...prev, tag: prev.tag.filter((_, i) => i !== index) } : prev,
    );
  };

  return (
    <div className="msp-editor-root">
      <datalist id={datalistId}>
        {(configData?.available_indicators ?? []).map((name) => (
          <option key={name} value={name} />
        ))}
      </datalist>

      <div className="msp-editor-topbar">
        <div className="msp-mode-tabs">
          <button
            type="button"
            className={`msp-mode-tab${mode === "visual" ? " is-active" : ""}`}
            onClick={() => setMode("visual")}
          >
            可视化配置
          </button>
          <button
            type="button"
            className={`msp-mode-tab${mode === "toml" ? " is-active" : ""}`}
            onClick={() => setMode("toml")}
          >
            原始 TOML
          </button>
        </div>
        <div className="msp-editor-top-meta">
          {configData ? (
            <span>
              {configData.is_custom ? "自定义" : "默认模板"} · 可用 market 指标{" "}
              {configData.available_indicators.length} 项
            </span>
          ) : null}
        </div>
      </div>

      {error ? <div className="msp-notice msp-notice-error">{error}</div> : null}
      {notice ? <div className="msp-notice msp-notice-ok">{notice}</div> : null}

      {loading || !draft ? (
        <div className="msp-editor-loading">读取配置中...</div>
      ) : mode === "toml" ? (
        <div className="msp-toml-wrap">
          {configData ? (
            <div className="msp-config-meta">
              <span>文件路径：{configData.config_path}</span>
            </div>
          ) : null}
          <textarea
            className="msp-config-editor"
            value={rawToml}
            onChange={(e) => setRawToml(e.target.value)}
            disabled={saving}
            spellCheck={false}
          />
        </div>
      ) : (
        <div className="msp-visual-body">
          {/* 1. 基本设置 */}
          <section className="msp-editor-section">
            <div className="msp-editor-sec-head">
              <h4>基本设置</h4>
            </div>
            <div className="msp-form-row-3">
              <label className="msp-field">
                <span>面板标题</span>
                <input
                  value={draft.title}
                  onChange={(e) => setDraft({ ...draft, title: e.target.value })}
                />
              </label>
              <label className="msp-field">
                <span>变化基准（交易日数，0=隐藏）</span>
                <input
                  type="text"
                  inputMode="numeric"
                  value={draft.deltaSessionsDraft}
                  onChange={(e) =>
                    setDraft({ ...draft, deltaSessionsDraft: e.target.value })
                  }
                />
              </label>
              <label className="msp-field">
                <span>变化列标题（留空自动生成）</span>
                <input
                  value={draft.delta_label ?? ""}
                  placeholder="例如：较5日前"
                  onChange={(e) =>
                    setDraft({ ...draft, delta_label: e.target.value })
                  }
                />
              </label>
            </div>
          </section>

          {/* 2. 列定义 */}
          <section className="msp-editor-section">
            <div className="msp-editor-sec-head">
              <h4>数值列定义（决定表头与摘要主值列）</h4>
              <button type="button" className="msp-btn" onClick={addColumn}>
                + 新增列
              </button>
            </div>
            <div className="msp-col-list">
              {draft.column.map((col, idx) => (
                <div key={`col-${idx}`} className="msp-col-row">
                  <label className="msp-field">
                    <span>列标识 key</span>
                    <input
                      value={col.key}
                      onChange={(e) => updateColumn(idx, { key: e.target.value })}
                    />
                  </label>
                  <label className="msp-field">
                    <span>完整表头</span>
                    <input
                      value={col.label}
                      onChange={(e) => updateColumn(idx, { label: e.target.value })}
                    />
                  </label>
                  <label className="msp-field">
                    <span>摘要简称</span>
                    <input
                      value={col.short_label ?? ""}
                      onChange={(e) =>
                        updateColumn(idx, { short_label: e.target.value })
                      }
                    />
                  </label>
                  <label className="msp-radio-field">
                    <input
                      type="radio"
                      name={`${datalistId}-primary-col`}
                      checked={col.primary}
                      onChange={() => updateColumn(idx, { primary: true })}
                    />
                    <span>主值列</span>
                  </label>
                  <div className="msp-row-ops">
                    <button
                      type="button"
                      className="msp-btn-xs"
                      disabled={idx === 0}
                      onClick={() =>
                        setDraft((prev) =>
                          prev
                            ? { ...prev, column: moveItem(prev.column, idx, idx - 1) }
                            : prev,
                        )
                      }
                    >
                      ↑
                    </button>
                    <button
                      type="button"
                      className="msp-btn-xs"
                      disabled={idx === draft.column.length - 1}
                      onClick={() =>
                        setDraft((prev) =>
                          prev
                            ? { ...prev, column: moveItem(prev.column, idx, idx + 1) }
                            : prev,
                        )
                      }
                    >
                      ↓
                    </button>
                    <button
                      type="button"
                      className="msp-btn-xs msp-btn-danger"
                      disabled={draft.column.length <= 1}
                      onClick={() => removeColumn(idx)}
                    >
                      删
                    </button>
                  </div>
                </div>
              ))}
            </div>
          </section>

          {/* 3. 分组与指标 */}
          <section className="msp-editor-section">
            <div className="msp-editor-sec-head">
              <h4>分组卡片与指标（输入框支持直接联想行情库 market 指标）</h4>
              <button type="button" className="msp-btn" onClick={addGroup}>
                + 新增分组
              </button>
            </div>
            <div className="msp-group-editor-list">
              {draft.group.map((group, gi) => {
                const isCollapsed = !!collapsedGroups[gi];
                return (
                  <div key={`g-${gi}`} className="msp-group-editor-card">
                    <div className="msp-group-editor-head">
                      <button
                        type="button"
                        className="msp-collapse-btn"
                        onClick={() =>
                          setCollapsedGroups((prev) => ({
                            ...prev,
                            [gi]: !prev[gi],
                          }))
                        }
                      >
                        {isCollapsed ? "▸" : "▾"} {group.title || `分组 ${gi + 1}`}（
                        {group.metric.length} 项）
                      </button>
                      <div className="msp-row-ops">
                        <button
                          type="button"
                          className="msp-btn-xs"
                          onClick={() => addMetric(gi)}
                        >
                          + 指标
                        </button>
                        <button
                          type="button"
                          className="msp-btn-xs"
                          disabled={gi === 0}
                          onClick={() =>
                            setDraft((prev) =>
                              prev
                                ? { ...prev, group: moveItem(prev.group, gi, gi - 1) }
                                : prev,
                            )
                          }
                        >
                          ↑
                        </button>
                        <button
                          type="button"
                          className="msp-btn-xs"
                          disabled={gi === draft.group.length - 1}
                          onClick={() =>
                            setDraft((prev) =>
                              prev
                                ? { ...prev, group: moveItem(prev.group, gi, gi + 1) }
                                : prev,
                            )
                          }
                        >
                          ↓
                        </button>
                        <button
                          type="button"
                          className="msp-btn-xs msp-btn-danger"
                          disabled={draft.group.length <= 1}
                          onClick={() => removeGroup(gi)}
                        >
                          删组
                        </button>
                      </div>
                    </div>

                    {!isCollapsed ? (
                      <div className="msp-group-editor-body">
                        <div className="msp-form-row-3">
                          <label className="msp-field">
                            <span>分组标题</span>
                            <input
                              value={group.title}
                              onChange={(e) =>
                                updateGroup(gi, { title: e.target.value })
                              }
                            />
                          </label>
                          <label className="msp-field">
                            <span>分组 key</span>
                            <input
                              value={group.key}
                              onChange={(e) =>
                                updateGroup(gi, { key: e.target.value })
                              }
                            />
                          </label>
                          <label className="msp-field">
                            <span>说明</span>
                            <input
                              value={group.description}
                              onChange={(e) =>
                                updateGroup(gi, { description: e.target.value })
                              }
                            />
                          </label>
                        </div>

                        <div className="msp-metric-editor-list">
                          {group.metric.map((metric, mi) => (
                            <div key={`m-${gi}-${mi}`} className="msp-metric-editor-item">
                              <div className="msp-metric-editor-top">
                                <label className="msp-field">
                                  <span>指标名</span>
                                  <input
                                    value={metric.label}
                                    onChange={(e) =>
                                      updateMetric(gi, mi, { label: e.target.value })
                                    }
                                  />
                                </label>
                                <label className="msp-field msp-field-sm">
                                  <span>单位</span>
                                  <input
                                    value={metric.unit}
                                    placeholder="%"
                                    onChange={(e) =>
                                      updateMetric(gi, mi, { unit: e.target.value })
                                    }
                                  />
                                </label>
                                <label className="msp-field msp-field-sm">
                                  <span>变化单位</span>
                                  <input
                                    value={metric.delta_unit}
                                    placeholder="pp"
                                    onChange={(e) =>
                                      updateMetric(gi, mi, {
                                        delta_unit: e.target.value,
                                      })
                                    }
                                  />
                                </label>
                                <label className="msp-field msp-field-xs">
                                  <span>小数位</span>
                                  <input
                                    type="text"
                                    inputMode="numeric"
                                    value={metric.precisionDraft}
                                    onChange={(e) =>
                                      updateMetric(gi, mi, {
                                        precisionDraft: e.target.value,
                                      })
                                    }
                                  />
                                </label>
                                <label className="msp-field msp-field-sm">
                                  <span>配色</span>
                                  <select
                                    value={metric.tone}
                                    onChange={(e) =>
                                      updateMetric(gi, mi, { tone: e.target.value })
                                    }
                                  >
                                    <option value="signed">红涨绿跌</option>
                                    <option value="neutral">中性色</option>
                                  </select>
                                </label>
                                <label className="msp-field msp-field-sm">
                                  <span>变化列</span>
                                  <select
                                    value={metric.delta_col ?? ""}
                                    onChange={(e) =>
                                      updateMetric(gi, mi, {
                                        delta_col: e.target.value,
                                      })
                                    }
                                  >
                                    <option value="">默认主值列</option>
                                    <option value="none">不计算变化</option>
                                    {draft.column.map((c) => (
                                      <option key={c.key} value={c.key}>
                                        {c.label} ({c.key})
                                      </option>
                                    ))}
                                  </select>
                                </label>
                                <label className="msp-check-field">
                                  <input
                                    type="checkbox"
                                    checked={metric.summary}
                                    onChange={(e) =>
                                      updateMetric(gi, mi, {
                                        summary: e.target.checked,
                                      })
                                    }
                                  />
                                  <span>摘要显示</span>
                                </label>
                                <div className="msp-row-ops">
                                  <button
                                    type="button"
                                    className="msp-btn-xs"
                                    disabled={mi === 0}
                                    onClick={() =>
                                      updateGroup(gi, {
                                        metric: moveItem(group.metric, mi, mi - 1),
                                      })
                                    }
                                  >
                                    ↑
                                  </button>
                                  <button
                                    type="button"
                                    className="msp-btn-xs"
                                    disabled={mi === group.metric.length - 1}
                                    onClick={() =>
                                      updateGroup(gi, {
                                        metric: moveItem(group.metric, mi, mi + 1),
                                      })
                                    }
                                  >
                                    ↓
                                  </button>
                                  <button
                                    type="button"
                                    className="msp-btn-xs msp-btn-danger"
                                    onClick={() => removeMetric(gi, mi)}
                                  >
                                    删
                                  </button>
                                </div>
                              </div>

                              <div className="msp-metric-expr-grid">
                                {draft.column.map((col) => (
                                  <label key={col.key} className="msp-field">
                                    <span>{col.label} 表达式</span>
                                    <input
                                      list={datalistId}
                                      value={metric.values[col.key] ?? ""}
                                      placeholder="输入指标名或四则表达式，留空不显示"
                                      onChange={(e) =>
                                        updateMetric(gi, mi, {
                                          values: {
                                            ...metric.values,
                                            [col.key]: e.target.value,
                                          },
                                        })
                                      }
                                    />
                                  </label>
                                ))}
                              </div>
                            </div>
                          ))}
                        </div>
                      </div>
                    ) : null}
                  </div>
                );
              })}
            </div>
          </section>

          {/* 4. 状态标签 */}
          <section className="msp-editor-section">
            <div className="msp-editor-sec-head">
              <h4>可选状态标签（满足表达式条件时显示在面板顶部）</h4>
              <button type="button" className="msp-btn" onClick={addTag}>
                + 新增标签
              </button>
            </div>
            {draft.tag.length === 0 ? (
              <div className="msp-empty-hint">
                当前未配置状态标签；可按需添加，例如表达式 <code>MKT_WIN_UP_SHARE10 &gt;= 66.67</code>。
              </div>
            ) : (
              <div className="msp-col-list">
                {draft.tag.map((tag, idx) => (
                  <div key={`tag-${idx}`} className="msp-tag-row">
                    <label className="msp-field">
                      <span>标签文字</span>
                      <input
                        value={tag.label}
                        onChange={(e) => updateTag(idx, { label: e.target.value })}
                      />
                    </label>
                    <label className="msp-field msp-field-grow">
                      <span>触发条件表达式</span>
                      <input
                        list={datalistId}
                        value={tag.expr}
                        placeholder="例如：MKT_WIN_UP_SHARE10 >= 66.67"
                        onChange={(e) => updateTag(idx, { expr: e.target.value })}
                      />
                    </label>
                    <label className="msp-field msp-field-sm">
                      <span>色调</span>
                      <select
                        value={tag.tone}
                        onChange={(e) => updateTag(idx, { tone: e.target.value })}
                      >
                        <option value="up">偏多（红）</option>
                        <option value="down">偏空（绿）</option>
                        <option value="neutral">中性（灰）</option>
                      </select>
                    </label>
                    <button
                      type="button"
                      className="msp-btn-xs msp-btn-danger"
                      onClick={() => removeTag(idx)}
                    >
                      删
                    </button>
                  </div>
                ))}
              </div>
            )}
          </section>
        </div>
      )}

      <footer className="msp-modal-footer">
        <button
          type="button"
          className="msp-btn"
          onClick={() => void onReset()}
          disabled={loading || saving}
        >
          恢复默认模板
        </button>
        {onClose ? (
          <button
            type="button"
            className="msp-btn"
            onClick={onClose}
            disabled={saving}
          >
            关闭
          </button>
        ) : null}
        <button
          type="button"
          className="msp-btn msp-btn-primary"
          onClick={() => void onSave()}
          disabled={loading || saving}
        >
          {saving ? "保存中..." : "保存并生效"}
        </button>
      </footer>
    </div>
  );
}
