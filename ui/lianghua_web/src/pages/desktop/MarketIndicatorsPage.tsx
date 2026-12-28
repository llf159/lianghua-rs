import { useCallback, useEffect, useMemo, useState } from "react";
import { ensureManagedSourcePath } from "../../apis/managedSource";
import {
  getIndicatorManagePage,
  runFiveDayIndicatorsRebuild,
  runPanelIndicatorsRebuild,
  saveIndicatorManagePage,
  type IndicatorDbCompare,
  type IndicatorManageDraft,
  type IndicatorManageItem,
} from "../../apis/dataDownload";
import { readStoredSourcePath } from "../../shared/storage";
import ConfirmDialog from "../../shared/ConfirmDialog";
import IndicatorDbComparePanel from "./components/IndicatorDbComparePanel";
import MarketStatePanel from "./components/MarketStatePanel";
import MarketPanelConfigEditor from "./components/MarketPanelConfigEditor";
import StrategySyntaxGuideModal from "./components/StrategySyntaxGuideModal";
import "./css/MarketStatePanel.css";

type ScopeFilter = "market" | "cross_section" | "stock" | "five_day" | "all";

type EditorDraft = {
  originalName: string | null;
  name: string;
  scope: "market" | "cross_section" | "stock" | "five_day";
  precDraft: string;
  expr: string;
};

function formatScopeLabel(scope: IndicatorManageItem["scope"]) {
  if (scope === "market") return "市场";
  if (scope === "cross_section") return "横截面";
  if (scope === "five_day") return "五日分时";
  return "逐股";
}

export default function MarketIndicatorsPage() {
  const [sourcePath, setSourcePath] = useState(() => readStoredSourcePath());
  const [activeTab, setActiveTab] = useState<"indicators" | "panel">("indicators");
  const [panelRefreshToken, setPanelRefreshToken] = useState(0);

  const [filePath, setFilePath] = useState("");
  const [items, setItems] = useState<IndicatorManageItem[]>([]);
  const [dbCompare, setDbCompare] = useState<IndicatorDbCompare | null>(null);
  const [loading, setLoading] = useState(false);
  const [saving, setSaving] = useState(false);
  const [rebuilding, setRebuilding] = useState(false);
  const [error, setError] = useState("");
  const [notice, setNotice] = useState("");

  const [scopeFilter, setScopeFilter] = useState<ScopeFilter>("market");
  const [keyword, setKeyword] = useState("");
  const [editorDraft, setEditorDraft] = useState<EditorDraft | null>(null);
  const [syntaxGuideOpen, setSyntaxGuideOpen] = useState(false);
  const [confirmRebuildOpen, setConfirmRebuildOpen] = useState(false);
  const [confirmFiveDayRebuildOpen, setConfirmFiveDayRebuildOpen] = useState(false);
  const [pendingDeleteItem, setPendingDeleteItem] = useState<IndicatorManageItem | null>(null);

  useEffect(() => {
    let cancelled = false;
    void (async () => {
      try {
        const resolved = await ensureManagedSourcePath();
        if (!cancelled && resolved) {
          setSourcePath(resolved);
        }
      } catch {
        // 保留已存目录
      }
    })();
    return () => {
      cancelled = true;
    };
  }, []);

  const loadIndicators = useCallback(async () => {
    const trimmed = sourcePath.trim();
    if (!trimmed) return;
    setLoading(true);
    setError("");
    try {
      const page = await getIndicatorManagePage(trimmed);
      setFilePath(page.filePath);
      setItems(page.items);
      setDbCompare(page.dbCompare);
    } catch (err) {
      setError(`读取 ind.toml 失败: ${String(err)}`);
    } finally {
      setLoading(false);
    }
  }, [sourcePath]);

  useEffect(() => {
    void loadIndicators();
  }, [loadIndicators]);

  const counts = useMemo(() => {
    let market = 0;
    let crossSection = 0;
    let stock = 0;
    let fiveDay = 0;
    for (const item of items) {
      if (item.scope === "market") market += 1;
      else if (item.scope === "cross_section") crossSection += 1;
      else if (item.scope === "five_day") fiveDay += 1;
      else stock += 1;
    }
    return { market, crossSection, stock, fiveDay, total: items.length };
  }, [items]);

  const dbDiffByKey = useMemo(() => {
    const map = new Map<string, { status: string; detail: string }>();
    for (const item of dbCompare?.items ?? []) {
      if (item.inToml) {
        map.set(`${item.scope}:${item.name.toUpperCase()}`, {
          status: item.status,
          detail: item.detail,
        });
      }
    }
    return map;
  }, [dbCompare]);

  const filteredItems = useMemo(() => {
    const q = keyword.trim().toLowerCase();
    return items.filter((item) => {
      if (scopeFilter !== "all" && item.scope !== scopeFilter) {
        return false;
      }
      if (!q) return true;
      return (
        item.name.toLowerCase().includes(q) || item.expr.toLowerCase().includes(q)
      );
    });
  }, [items, scopeFilter, keyword]);

  const persistItems = async (nextDrafts: IndicatorManageDraft[], successMsg: string) => {
    const trimmed = sourcePath.trim();
    if (!trimmed) return;
    setSaving(true);
    setError("");
    setNotice("");
    try {
      const saved = await saveIndicatorManagePage(trimmed, nextDrafts);
      setFilePath(saved.filePath);
      setItems(saved.items);
      setDbCompare(saved.dbCompare);
      setEditorDraft(null);
      setNotice(successMsg);
    } catch (err) {
      setError(`保存指标配置失败: ${String(err)}`);
    } finally {
      setSaving(false);
    }
  };

  const onSaveEditor = async () => {
    if (!editorDraft) return;
    const name = editorDraft.name.trim();
    const expr = editorDraft.expr.trim();
    const precRaw = editorDraft.precDraft.trim();
    if (!name) {
      setError("指标名称不能为空。");
      return;
    }
    if (!expr) {
      setError("表达式不能为空。");
      return;
    }
    if (!/^\d+$/.test(precRaw)) {
      setError("小数精度须为非负整数。");
      return;
    }
    const prec = Number.parseInt(precRaw, 10);

    const isCreate = editorDraft.originalName === null;
    if (
      items.some(
        (it) =>
          it.name.toUpperCase() === name.toUpperCase() &&
          (isCreate || it.name !== editorDraft.originalName),
      )
    ) {
      setError(`指标名称 ${name} 已存在。`);
      return;
    }

    const baseDrafts: IndicatorManageDraft[] = items.map((it) => ({
      scope: it.scope,
      name: it.name,
      expr: it.expr,
      prec: it.prec,
    }));

    const newItem: IndicatorManageDraft = {
      scope: editorDraft.scope,
      name,
      expr,
      prec,
    };

    const nextDrafts = isCreate
      ? [...baseDrafts, newItem]
      : baseDrafts.map((it) =>
          it.name === editorDraft.originalName ? newItem : it,
        );

    await persistItems(
      nextDrafts,
      `已保存指标 ${name}；点击「重算市场与横截面指标」使新定义生效。`,
    );
  };

  const onDeleteIndicator = async (item: IndicatorManageItem) => {
    if (item.name.toUpperCase() === "J") {
      setError("J 为基础排名同分指标，请保留。");
      return;
    }
    const nextDrafts: IndicatorManageDraft[] = items
      .filter((it) => it.name !== item.name)
      .map((it) => ({
        scope: it.scope,
        name: it.name,
        expr: it.expr,
        prec: it.prec,
      }));
    await persistItems(nextDrafts, `已删除指标 ${item.name}。`);
  };

  const onRebuildPanelIndicators = async () => {
    const trimmed = sourcePath.trim();
    if (!trimmed) return;
    setRebuilding(true);
    setError("");
    setNotice("");
    try {
      const result = await runPanelIndicatorsRebuild({
        sourcePath: trimmed,
        downloadId: `mi-rebuild-${Date.now()}`,
      });
      setNotice(
        `市场与横截面指标重算完成：更新 ${result.summary.successCount} 个交易日（耗时 ${(result.elapsedMs / 1000).toFixed(1)}s）。`,
      );
      setPanelRefreshToken((n) => n + 1);
      void loadIndicators();
    } catch (err) {
      setError(`重算市场与横截面指标失败: ${String(err)}`);
    } finally {
      setRebuilding(false);
    }
  };

  const onRebuildFiveDayIndicators = async () => {
    const trimmed = sourcePath.trim();
    if (!trimmed) return;
    setRebuilding(true);
    setError("");
    setNotice("");
    try {
      const result = await runFiveDayIndicatorsRebuild({
        sourcePath: trimmed,
        downloadId: `mi-f5-rebuild-${Date.now()}`,
      });
      setNotice(
        `五日分时指标离线重算完成：重算 ${result.summary.successCount} 只股票、写入 ${result.summary.savedRows} 条指标记录（耗时 ${(result.elapsedMs / 1000).toFixed(1)}s）。`,
      );
      void loadIndicators();
    } catch (err) {
      setError(`重算五日分时指标失败: ${String(err)}`);
    } finally {
      setRebuilding(false);
    }
  };

  return (
    <div className="mi-page">
      <section className="mi-card">
        <div className="mi-head">
          <div>
            <h2>市场指标与状态面板</h2>
            <p>
              管理 <code>ind.toml</code> 中的市场 / 横截面指标定义，并可视化配置榜单顶部的市场状态分析面板。
            </p>
          </div>
          <div className="msp-mode-tabs">
            <button
              type="button"
              className={`msp-mode-tab${activeTab === "indicators" ? " is-active" : ""}`}
              onClick={() => setActiveTab("indicators")}
            >
              市场指标定义（{counts.market + counts.crossSection}）
            </button>
            <button
              type="button"
              className={`msp-mode-tab${activeTab === "panel" ? " is-active" : ""}`}
              onClick={() => setActiveTab("panel")}
            >
              状态面板配置与预览
            </button>
          </div>
        </div>

        {error ? <div className="msp-notice msp-notice-error">{error}</div> : null}
        {notice ? <div className="msp-notice msp-notice-ok">{notice}</div> : null}
      </section>

      {activeTab === "indicators" ? (
        <section className="mi-card">
          <div className="mi-summary-bar">
            <div className="mi-stat-box">
              <span>市场指标（market）</span>
              <strong>{counts.market}</strong>
            </div>
            <div className="mi-stat-box">
              <span>横截面指标（cross_section）</span>
              <strong>{counts.crossSection}</strong>
            </div>
            <div className="mi-stat-box">
              <span>逐股指标（stock）</span>
              <strong>{counts.stock}</strong>
            </div>
            <div className="mi-stat-box">
              <span>配置文件</span>
              <strong style={{ fontSize: 12, fontWeight: 500, wordBreak: "break-all" }}>
                {filePath || "ind.toml"}
              </strong>
            </div>
          </div>

          <IndicatorDbComparePanel
            compare={dbCompare}
            loading={loading}
            defaultExpanded={false}
            onRefresh={() => void loadIndicators()}
          />

          <div className="mi-filter-bar">
            <div className="msp-mode-tabs">
              {(
                [
                  ["market", `市场 (${counts.market})`],
                  ["cross_section", `横截面 (${counts.crossSection})`],
                  ["stock", `逐股 (${counts.stock})`],
                  ["five_day", `五日分时 (${counts.fiveDay})`],
                  ["all", `全部 (${counts.total})`],
                ] as const
              ).map(([key, label]) => (
                <button
                  key={key}
                  type="button"
                  className={`msp-mode-tab${scopeFilter === key ? " is-active" : ""}`}
                  onClick={() => setScopeFilter(key)}
                >
                  {label}
                </button>
              ))}
            </div>

            <input
              className="mi-search-input"
              value={keyword}
              onChange={(e) => setKeyword(e.target.value)}
              placeholder="搜索指标名或表达式..."
            />

            <div className="msp-actions">
              <button
                type="button"
                className="msp-btn"
                onClick={() => setSyntaxGuideOpen(true)}
              >
                表达式语法
              </button>
              <button
                type="button"
                className="msp-btn"
                disabled={rebuilding || saving}
                onClick={() => setConfirmRebuildOpen(true)}
              >
                {rebuilding ? "重算中..." : "重算市场/横截面指标"}
              </button>
              <button
                type="button"
                className="msp-btn"
                disabled={rebuilding || saving}
                onClick={() => setConfirmFiveDayRebuildOpen(true)}
              >
                {rebuilding ? "重算中..." : "重算五日分时指标"}
              </button>
              <button
                type="button"
                className="msp-btn msp-btn-primary"
                disabled={saving}
                onClick={() =>
                  setEditorDraft({
                    originalName: null,
                    name: "",
                    scope:
                      scopeFilter === "cross_section"
                        ? "cross_section"
                        : scopeFilter === "stock"
                          ? "stock"
                          : scopeFilter === "five_day"
                            ? "five_day"
                            : "market",
                    precDraft: "4",
                    expr: "",
                  })
                }
              >
                + 新增指标
              </button>
            </div>
          </div>

          {editorDraft ? (
            <div className="mi-inline-editor">
              <div className="msp-editor-sec-head">
                <h4>
                  {editorDraft.originalName
                    ? `编辑指标 · ${editorDraft.originalName}`
                    : "新增指标"}
                </h4>
              </div>
              <div className="msp-form-row-3">
                <label className="msp-field">
                  <span>指标名称</span>
                  <input
                    value={editorDraft.name}
                    placeholder="例如：MKT_MY_INDEX"
                    onChange={(e) =>
                      setEditorDraft({ ...editorDraft, name: e.target.value })
                    }
                  />
                </label>
                <label className="msp-field">
                  <span>计算范围</span>
                  <select
                    value={editorDraft.scope}
                    onChange={(e) =>
                      setEditorDraft({
                        ...editorDraft,
                        scope: e.target.value as EditorDraft["scope"],
                      })
                    }
                  >
                    <option value="market">市场（每日全市场共享值）</option>
                    <option value="cross_section">横截面（每日逐股排名/相对值）</option>
                    <option value="stock">逐股（单股历史序列）</option>
                    <option value="five_day">五日分时（5日分钟切片聚合，下载时维护）</option>
                  </select>
                </label>
                <label className="msp-field">
                  <span>保留小数位</span>
                  <input
                    type="text"
                    inputMode="numeric"
                    value={editorDraft.precDraft}
                    onChange={(e) =>
                      setEditorDraft({ ...editorDraft, precDraft: e.target.value })
                    }
                  />
                </label>
              </div>
              <label className="msp-field">
                <span>表达式（支持 CS_MEAN / CS_MEDIAN / CS_RANK / MDD_RET 等函数）</span>
                <textarea
                  rows={4}
                  value={editorDraft.expr}
                  onChange={(e) =>
                    setEditorDraft({ ...editorDraft, expr: e.target.value })
                  }
                />
              </label>
              <div className="msp-modal-footer">
                <button
                  type="button"
                  className="msp-btn"
                  disabled={saving}
                  onClick={() => setEditorDraft(null)}
                >
                  取消
                </button>
                <button
                  type="button"
                  className="msp-btn msp-btn-primary"
                  disabled={saving}
                  onClick={() => void onSaveEditor()}
                >
                  {saving ? "保存中..." : "保存指标"}
                </button>
              </div>
            </div>
          ) : null}

          {loading ? (
            <div className="msp-editor-loading">读取指标中...</div>
          ) : filteredItems.length === 0 ? (
            <div className="msp-editor-loading">当前筛选条件下暂无指标。</div>
          ) : (
            <div className="mi-grid">
              {filteredItems.map((item) => {
                const diffInfo = dbDiffByKey.get(
                  `${item.scope}:${item.name.toUpperCase()}`,
                );
                const statusLabel =
                  diffInfo?.status === "synced"
                    ? "已对齐"
                    : diffInfo?.status === "missing_in_db"
                      ? "库中缺失"
                      : diffInfo?.status === "definition_changed"
                        ? "定义已变"
                        : null;
                return (
                <article key={item.name} className="mi-ind-card">
                  <div className="mi-ind-head">
                    <div>
                      <div className="mi-ind-name" style={{ display: "flex", alignItems: "center", gap: 6, flexWrap: "wrap" }}>
                        <span>{item.name}</span>
                        {statusLabel && diffInfo ? (
                          <span
                            className={`ind-cmp-status is-${diffInfo.status}`}
                            title={diffInfo.detail}
                          >
                            {statusLabel}
                          </span>
                        ) : null}
                      </div>
                      <div className="mi-ind-meta">
                        {formatScopeLabel(item.scope)} · 精度 {item.prec}
                      </div>
                    </div>
                    <div className="msp-row-ops">
                      <button
                        type="button"
                        className="msp-btn-xs"
                        disabled={saving}
                        onClick={() =>
                          setEditorDraft({
                            originalName: item.name,
                            name: item.name,
                            scope: item.scope,
                            precDraft: String(item.prec),
                            expr: item.expr,
                          })
                        }
                      >
                        编辑
                      </button>
                      <button
                        type="button"
                        className="msp-btn-xs"
                        disabled={saving}
                        onClick={() =>
                          setEditorDraft({
                            originalName: null,
                            name: `${item.name}_COPY`,
                            scope: item.scope,
                            precDraft: String(item.prec),
                            expr: item.expr,
                          })
                        }
                      >
                        复制
                      </button>
                      <button
                        type="button"
                        className="msp-btn-xs msp-btn-danger"
                        disabled={saving || item.name.toUpperCase() === "J"}
                        onClick={() => setPendingDeleteItem(item)}
                      >
                        删
                      </button>
                    </div>
                  </div>
                  <pre className="mi-ind-expr">{item.expr}</pre>
                </article>
                );
              })}
            </div>
          )}
        </section>
      ) : (
        <>
          {sourcePath.trim() ? (
            <MarketStatePanel
              sourcePath={sourcePath}
              refreshToken={panelRefreshToken}
              hideConfigButton
            />
          ) : null}
          <section className="mi-card">
            {sourcePath.trim() ? (
              <MarketPanelConfigEditor
                sourcePath={sourcePath}
                onSaved={() => setPanelRefreshToken((n) => n + 1)}
              />
            ) : (
              <div className="msp-editor-loading">请先在数据管理页设置数据目录。</div>
            )}
          </section>
        </>
      )}

      <StrategySyntaxGuideModal
        open={syntaxGuideOpen}
        onClose={() => setSyntaxGuideOpen(false)}
      />

      <ConfirmDialog
        open={confirmRebuildOpen}
        title="确认重算市场与横截面指标"
        message={`即将按当前 ind.toml 重算全部历史交易日的市场与横截面指标（仅更新市场/横截面面板表，不改动个股日线行情与逐股指标列）。全历史计算可能需要一定时间，确认开始？`}
        confirmText="开始重算"
        cancelText="取消"
        busy={rebuilding}
        onCancel={() => setConfirmRebuildOpen(false)}
        onConfirm={() => {
          setConfirmRebuildOpen(false);
          void onRebuildPanelIndicators();
        }}
      />

      <ConfirmDialog
        open={confirmFiveDayRebuildOpen}
        title="确认离线重算五日分时指标"
        message={`即将基于本地已下载的五日分钟明细，按当前 ind.toml 重算全部五日分时特征与 scope="five_day" 指标（无需联网，不改动主行情库）。确认开始？`}
        confirmText="开始重算"
        cancelText="取消"
        busy={rebuilding}
        onCancel={() => setConfirmFiveDayRebuildOpen(false)}
        onConfirm={() => {
          setConfirmFiveDayRebuildOpen(false);
          void onRebuildFiveDayIndicators();
        }}
      />

      <ConfirmDialog
        open={pendingDeleteItem !== null}
        title="确认删除指标"
        message={
          pendingDeleteItem
            ? `确定从 ind.toml 中删除指标 ${pendingDeleteItem.name} 吗？`
            : undefined
        }
        confirmText="确认删除"
        cancelText="取消"
        danger
        busy={saving}
        onCancel={() => setPendingDeleteItem(null)}
        onConfirm={() => {
          const target = pendingDeleteItem;
          setPendingDeleteItem(null);
          if (target) {
            void onDeleteIndicator(target);
          }
        }}
      />
    </div>
  );
}
