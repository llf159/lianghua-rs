import { useCallback, useEffect, useMemo, useState } from "react";
import { ensureManagedSourcePath } from "../../apis/managedSource";
import {
  checkStrategyManageRuleDraft,
  createStrategyManageRule,
  getStrategyManagePage,
  removeStrategyManageRules,
  saveStrategyManageRawToml,
  setStrategyManageRuleEnabled,
  updateStrategyManageRule,
  type StrategyManagePageData,
  type StrategyManageRuleDraft,
  type StrategyManageRuleItem,
} from "../../apis/strategyManage";
import { autoBackupManagedActiveStrategyOnEntry } from "../../apis/strategyAssets";
import ConfirmDialog from "../../shared/ConfirmDialog";
import { readStoredSourcePath } from "../../shared/storage";
import StrategyAssetModal from "./StrategyAssetModal";
import StrategyExpressionPreview from "./StrategyExpressionPreview";
import StrategySyncModal from "./components/StrategySyncModal";
import StrategySyntaxGuideModal from "./components/StrategySyntaxGuideModal";
import "./css/StrategyManagePage.css";
import "./css/StrategyRulesManagePage.css";

type FieldRow = { key: string; expr: string };
type EnabledFilter = "all" | "enabled" | "disabled";

function emptyDraft(): {
  id: string;
  name: string;
  enabled: boolean;
  tagsText: string;
  explain: string;
  when: string;
  fieldRows: FieldRow[];
  progressHint: string;
  intradayWatch: string;
  intradayWatchHint: string;
  similarityScore: string;
  similarityScoreHint: string;
  fiveDayScore: string;
  fiveDayScoreHint: string;
  sectorScore: string;
  sectorScoreHint: string;
  compositeWeightProgress: string;
  compositeWeightWatch: string;
  compositeWeightSim: string;
  compositeWeightFiveDay: string;
  compositeWeightSector: string;
  compositeHint: string;
} {
  return {
    id: "",
    name: "",
    enabled: true,
    tagsText: "",
    explain: "",
    when: "",
    fieldRows: [],
    progressHint: "",
    intradayWatch: "",
    intradayWatchHint: "",
    similarityScore: "",
    similarityScoreHint: "",
    fiveDayScore: "",
    fiveDayScoreHint: "",
    sectorScore: "",
    sectorScoreHint: "",
    compositeWeightProgress: "",
    compositeWeightWatch: "",
    compositeWeightSim: "",
    compositeWeightFiveDay: "",
    compositeWeightSector: "",
    compositeHint: "",
  };
}

export default function StrategyRulesManagePage() {
  const [sourcePath, setSourcePath] = useState(() => readStoredSourcePath());
  const [pageData, setPageData] = useState<StrategyManagePageData | null>(null);
  const [loading, setLoading] = useState(false);
  const [busy, setBusy] = useState(false);
  const [message, setMessage] = useState<string | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [tab, setTab] = useState<"rules" | "raw">("rules");

  const [keyword, setKeyword] = useState("");
  const [tagFilter, setTagFilter] = useState("全部");
  const [enabledFilter, setEnabledFilter] = useState<EnabledFilter>("all");

  const [editingOriginalName, setEditingOriginalName] = useState<string | null>(
    null,
  );
  const [editorOpen, setEditorOpen] = useState(false);
  const [form, setForm] = useState(emptyDraft);
  const [rawDraft, setRawDraft] = useState("");
  const [syntaxGuideOpen, setSyntaxGuideOpen] = useState(false);
  const [isAssetModalOpen, setIsAssetModalOpen] = useState(false);
  const [isSyncModalOpen, setIsSyncModalOpen] = useState(false);
  const [syncConflict, setSyncConflict] = useState(false);
  const [deleteTarget, setDeleteTarget] = useState<string | null>(null);

  useEffect(() => {
    void ensureManagedSourcePath().then(async (p) => {
      if (p) setSourcePath(p);
      try {
        const backedUp = await autoBackupManagedActiveStrategyOnEntry();
        if (backedUp) {
          setMessage("已自动备份当前机会策略");
        }
      } catch {
        // 入页自动备份失败不阻塞策略浏览与编辑
      }
    });
  }, []);

  const load = useCallback(async () => {
    const trimmed = sourcePath.trim();
    if (!trimmed) return;
    setLoading(true);
    setError(null);
    try {
      const data = await getStrategyManagePage(trimmed);
      setPageData(data);
      setRawDraft(data.rawToml);
    } catch (err) {
      setError(String(err));
    } finally {
      setLoading(false);
    }
  }, [sourcePath]);

  useEffect(() => {
    void load();
  }, [load]);

  const allTags = useMemo(() => {
    const set = new Set<string>();
    for (const r of pageData?.rules ?? []) {
      for (const t of r.tags) set.add(t);
    }
    return Array.from(set).sort();
  }, [pageData]);

  const stats = useMemo(() => {
    const rules = pageData?.rules ?? [];
    const enabledCount = rules.filter((r) => r.enabled).length;
    return {
      total: rules.length,
      enabled: enabledCount,
      disabled: rules.length - enabledCount,
      tags: allTags.length,
    };
  }, [pageData, allTags]);

  const filteredRules = useMemo(() => {
    const rules = pageData?.rules ?? [];
    const kw = keyword.trim().toLowerCase();
    return rules.filter((r) => {
      if (enabledFilter === "enabled" && !r.enabled) return false;
      if (enabledFilter === "disabled" && r.enabled) return false;
      if (tagFilter !== "全部" && !r.tags.includes(tagFilter)) return false;
      if (kw) {
        const hay =
          `${r.name} ${r.id ?? ""} ${r.explain} ${r.tags.join(" ")} ${r.when}`.toLowerCase();
        if (!hay.includes(kw)) return false;
      }
      return true;
    });
  }, [pageData, keyword, tagFilter, enabledFilter]);

  const startCreate = () => {
    setEditingOriginalName(null);
    setForm(emptyDraft());
    setMessage(null);
    setError(null);
    setEditorOpen(true);
  };

  const startEdit = (rule: StrategyManageRuleItem) => {
    setEditingOriginalName(rule.name);
    setForm({
      id: rule.id ?? "",
      name: rule.name,
      enabled: rule.enabled,
      tagsText: rule.tags.join(", "),
      explain: rule.explain,
      when: rule.when,
      fieldRows: Object.entries(rule.fields).map(([key, expr]) => ({
        key,
        expr,
      })),
      intradayWatch: rule.intradayWatch ?? "",
      intradayWatchHint: rule.intradayWatchHint ?? "",
      similarityScore: rule.similarityScore ?? "",
      similarityScoreHint: rule.similarityScoreHint ?? "",
      fiveDayScore: rule.fiveDayScore ?? "",
      fiveDayScoreHint: rule.fiveDayScoreHint ?? "",
      sectorScore: rule.sectorScore ?? "",
      sectorScoreHint: rule.sectorScoreHint ?? "",
      compositeWeightProgress: rule.compositeWeights
        ? String(rule.compositeWeights[0])
        : "",
      compositeWeightWatch: rule.compositeWeights
        ? String(rule.compositeWeights[1])
        : "",
      compositeWeightSim: rule.compositeWeights
        ? String(rule.compositeWeights[2])
        : "",
      compositeWeightFiveDay: rule.compositeWeights
        ? String(rule.compositeWeights[3] ?? 0)
        : "",
      compositeWeightSector: rule.compositeWeights
        ? String(rule.compositeWeights[4] ?? 0)
        : "",
      progressHint: rule.progressHint ?? "",
      compositeHint: rule.compositeHint ?? "",
    });
    setMessage(null);
    setError(null);
    setEditorOpen(true);
  };

  const startClone = (rule: StrategyManageRuleItem) => {
    setEditingOriginalName(null);
    setForm({
      id: "",
      name: `${rule.name}_副本`,
      enabled: rule.enabled,
      tagsText: rule.tags.join(", "),
      explain: rule.explain,
      when: rule.when,
      fieldRows: Object.entries(rule.fields).map(([key, expr]) => ({
        key,
        expr,
      })),
      intradayWatch: rule.intradayWatch ?? "",
      intradayWatchHint: rule.intradayWatchHint ?? "",
      similarityScore: rule.similarityScore ?? "",
      similarityScoreHint: rule.similarityScoreHint ?? "",
      fiveDayScore: rule.fiveDayScore ?? "",
      fiveDayScoreHint: rule.fiveDayScoreHint ?? "",
      sectorScore: rule.sectorScore ?? "",
      sectorScoreHint: rule.sectorScoreHint ?? "",
      compositeWeightProgress: rule.compositeWeights
        ? String(rule.compositeWeights[0])
        : "",
      compositeWeightWatch: rule.compositeWeights
        ? String(rule.compositeWeights[1])
        : "",
      compositeWeightSim: rule.compositeWeights
        ? String(rule.compositeWeights[2])
        : "",
      compositeWeightFiveDay: rule.compositeWeights
        ? String(rule.compositeWeights[3] ?? 0)
        : "",
      compositeWeightSector: rule.compositeWeights
        ? String(rule.compositeWeights[4] ?? 0)
        : "",
      progressHint: rule.progressHint ?? "",
      compositeHint: rule.compositeHint ?? "",
    });
    setMessage(`已复制「${rule.name}」到编辑器，请修改名称后保存。`);
    setError(null);
    setEditorOpen(true);
  };

  const buildDraft = (): StrategyManageRuleDraft => {
    const fields: Record<string, string> = {};
    for (const row of form.fieldRows) {
      const k = row.key.trim();
      const v = row.expr.trim();
      if (k && v) fields[k] = v;
    }
    const rawWeights = [
      form.compositeWeightProgress.trim(),
      form.compositeWeightWatch.trim(),
      form.compositeWeightSim.trim(),
      form.compositeWeightFiveDay.trim(),
      form.compositeWeightSector.trim(),
    ];
    let compositeWeights: [number, number, number, number, number] | null = null;
    if (rawWeights.some((item) => item.length > 0)) {
      if (rawWeights.slice(0, 3).some((item) => item.length === 0)) {
        throw new Error("综合分权重须填写触发/观察/相似前 3 项（五日/共振留空默认 0），或全部留空");
      }
      const parsed = [
        Number(rawWeights[0]),
        Number(rawWeights[1]),
        Number(rawWeights[2]),
        rawWeights[3].length > 0 ? Number(rawWeights[3]) : 0,
        rawWeights[4].length > 0 ? Number(rawWeights[4]) : 0,
      ] as [number, number, number, number, number];
      if (
        parsed.some((n) => !Number.isFinite(n) || n < 0) ||
        parsed[0] + parsed[1] + parsed[2] + parsed[3] + parsed[4] <= 0
      ) {
        throw new Error("综合分权重须为非负数字且总和大于 0");
      }
      compositeWeights = parsed;
    }
    return {
      id: form.id.trim() || null,
      name: form.name.trim(),
      enabled: form.enabled,
      tags: form.tagsText
        .split(/[,，/]/)
        .map((s) => s.trim())
        .filter(Boolean),
      explain: form.explain.trim(),
      when: form.when.trim(),
      fields,
      progressHint: form.progressHint.trim() || null,
      intradayWatch: form.intradayWatch.trim() || null,
      intradayWatchHint: form.intradayWatchHint.trim() || null,
      similarityScore: form.similarityScore.trim() || null,
      similarityScoreHint: form.similarityScoreHint.trim() || null,
      fiveDayScore: form.fiveDayScore.trim() || null,
      fiveDayScoreHint: form.fiveDayScoreHint.trim() || null,
      sectorScore: form.sectorScore.trim() || null,
      sectorScoreHint: form.sectorScoreHint.trim() || null,
      compositeWeights,
      compositeHint: form.compositeHint.trim() || null,
    };
  };

  const handleValidate = async () => {
    setError(null);
    setMessage(null);
    setBusy(true);
    try {
      await checkStrategyManageRuleDraft(
        sourcePath.trim(),
        buildDraft(),
        editingOriginalName ?? undefined,
      );
      setMessage("表达式语法校验通过。");
    } catch (err) {
      setError(String(err));
    } finally {
      setBusy(false);
    }
  };

  const handleSaveRule = async () => {
    setError(null);
    setMessage(null);
    setBusy(true);
    try {
      const draft = buildDraft();
      const updated = editingOriginalName
        ? await updateStrategyManageRule(
            sourcePath.trim(),
            editingOriginalName,
            draft,
          )
        : await createStrategyManageRule(sourcePath.trim(), draft);
      setPageData(updated);
      setRawDraft(updated.rawToml);
      setEditingOriginalName(null);
      setEditorOpen(false);
      setForm(emptyDraft());
      setMessage(`已保存策略规则：${draft.name}`);
    } catch (err) {
      setError(String(err));
    } finally {
      setBusy(false);
    }
  };

  const handleToggle = async (name: string, enabled: boolean) => {
    setError(null);
    setBusy(true);
    try {
      const updated = await setStrategyManageRuleEnabled(
        sourcePath.trim(),
        name,
        enabled,
      );
      setPageData(updated);
      setRawDraft(updated.rawToml);
      if (editingOriginalName === name) {
        setForm((prev) => ({ ...prev, enabled }));
      }
    } catch (err) {
      setError(String(err));
    } finally {
      setBusy(false);
    }
  };

  const confirmDelete = async () => {
    if (!deleteTarget) return;
    const targetName = deleteTarget;
    setError(null);
    setBusy(true);
    try {
      const updated = await removeStrategyManageRules(sourcePath.trim(), [
        targetName,
      ]);
      setPageData(updated);
      setRawDraft(updated.rawToml);
      if (editingOriginalName === targetName) {
        setEditingOriginalName(null);
        setForm(emptyDraft());
      }
      setMessage(`已删除策略：${targetName}`);
      setDeleteTarget(null);
    } catch (err) {
      setError(String(err));
    } finally {
      setBusy(false);
    }
  };

  const handleSaveRaw = async () => {
    setError(null);
    setMessage(null);
    setBusy(true);
    try {
      const updated = await saveStrategyManageRawToml(
        sourcePath.trim(),
        rawDraft,
      );
      setPageData(updated);
      setRawDraft(updated.rawToml);
      setMessage("已校验并保存 score_rule.toml（v3）。");
    } catch (err) {
      setError(String(err));
    } finally {
      setBusy(false);
    }
  };

  return (
    <div className="rules-manage-page">
      <section className="rules-manage-card">
        <div className="rules-manage-head">
          <div className="rules-manage-head-title">
            <h2>机会策略管理</h2>
            <span>
              定义客观触发条件 `when` 与可选附加列
              `fields`，引擎如实记录触发与连触天数
            </span>
          </div>
          <div className="rules-manage-actions">
            <div className="rules-manage-tabs">
              <button
                type="button"
                className={`rules-manage-tab${tab === "rules" ? " is-active" : ""}`}
                onClick={() => setTab("rules")}
              >
                可视化规则
              </button>
              <button
                type="button"
                className={`rules-manage-tab${tab === "raw" ? " is-active" : ""}`}
                onClick={() => setTab("raw")}
              >
                TOML 源码
              </button>
            </div>
            <button
              type="button"
              className={`rules-manage-btn${syncConflict ? " has-sync-conflict" : ""}`}
              onClick={() => setIsSyncModalOpen(true)}
            >
              {syncConflict ? "策略同步（有冲突）" : "策略同步"}
            </button>
            <button
              type="button"
              className="rules-manage-btn rules-manage-btn-primary"
              onClick={() => setIsAssetModalOpen(true)}
            >
              策略资产中心
            </button>
            <button
              type="button"
              className="rules-manage-btn"
              onClick={() => setSyntaxGuideOpen(true)}
            >
              表达式语法说明
            </button>
            <button
              type="button"
              className="rules-manage-btn"
              onClick={() => void load()}
              disabled={loading || busy}
            >
              {loading ? "加载中..." : "刷新"}
            </button>
          </div>
        </div>

        <div className="rules-manage-summary-bar">
          <div className="rules-manage-stat">
            <span className="rules-manage-stat-label">策略总数</span>
            <span className="rules-manage-stat-value">{stats.total}</span>
          </div>
          <div className="rules-manage-stat">
            <span className="rules-manage-stat-label">已启用</span>
            <span className="rules-manage-stat-value">{stats.enabled}</span>
          </div>
          <div className="rules-manage-stat">
            <span className="rules-manage-stat-label">已停用</span>
            <span className="rules-manage-stat-value">{stats.disabled}</span>
          </div>
          <div className="rules-manage-stat">
            <span className="rules-manage-stat-label">标签分类</span>
            <span className="rules-manage-stat-value">{stats.tags}</span>
          </div>
        </div>
      </section>

      {!editorOpen && error && (
        <div className="rules-manage-notice rules-manage-notice-error">
          {error}
        </div>
      )}
      {!editorOpen && message && (
        <div className="rules-manage-notice rules-manage-notice-ok">
          {message}
        </div>
      )}

      {tab === "raw" ? (
        <section
          className="rules-manage-card"
          style={{ display: "grid", gap: 10 }}
        >
          <textarea
            className="rules-manage-textarea"
            value={rawDraft}
            onChange={(e) => setRawDraft(e.target.value)}
            rows={28}
            spellCheck={false}
          />
          <div className="rules-manage-actions">
            <button
              type="button"
              className="rules-manage-btn rules-manage-btn-primary"
              onClick={() => void handleSaveRaw()}
              disabled={busy}
            >
              {busy ? "保存中..." : "校验并保存 TOML"}
            </button>
            <button
              type="button"
              className="rules-manage-btn"
              onClick={() => setRawDraft(pageData?.rawToml ?? "")}
              disabled={busy}
            >
              还原未保存更改
            </button>
          </div>
        </section>
      ) : (
        <section className="rules-manage-card">
          <div className="rules-manage-filter-bar">
            <input
              className="rules-manage-input"
              style={{ flex: "1 1 160px" }}
              placeholder="搜索策略名 / 说明 / 表达式..."
              value={keyword}
              onChange={(e) => setKeyword(e.target.value)}
            />
            <select
              className="rules-manage-select"
              value={tagFilter}
              onChange={(e) => setTagFilter(e.target.value)}
            >
              <option value="全部">全部标签</option>
              {allTags.map((t) => (
                <option key={t} value={t}>
                  {t}
                </option>
              ))}
            </select>
            <select
              className="rules-manage-select"
              value={enabledFilter}
              onChange={(e) =>
                setEnabledFilter(e.target.value as EnabledFilter)
              }
            >
              <option value="all">全部状态</option>
              <option value="enabled">仅已启用</option>
              <option value="disabled">仅已停用</option>
            </select>
            <button
              type="button"
              className="rules-manage-btn rules-manage-btn-primary"
              onClick={startCreate}
            >
              + 新建策略
            </button>
          </div>

          {filteredRules.length === 0 ? (
            <div className="rules-manage-empty">暂无匹配的策略规则</div>
          ) : (
            <div className="rules-manage-list">
              {filteredRules.map((r) => (
                <article
                  key={r.name}
                  className={`rules-manage-item${!r.enabled ? " is-disabled" : ""}`}
                >
                  <div className="rules-manage-item-top">
                    <div className="rules-manage-item-title">
                      <strong>{r.name}</strong>
                      <span
                        className={
                          r.enabled
                            ? "rules-manage-status-on"
                            : "rules-manage-status-off"
                        }
                      >
                        {r.enabled ? "启用" : "停用"}
                      </span>
                      {r.tags.map((tag) => (
                        <span key={tag} className="rules-manage-tag">
                          {tag}
                        </span>
                      ))}
                    </div>
                    <div className="rules-manage-actions">
                      <button
                        type="button"
                        className="rules-manage-btn rules-manage-btn-sm"
                        onClick={() => void handleToggle(r.name, !r.enabled)}
                        disabled={busy}
                      >
                        {r.enabled ? "停用" : "启用"}
                      </button>
                      <button
                        type="button"
                        className="rules-manage-btn rules-manage-btn-sm"
                        onClick={() => startEdit(r)}
                      >
                        编辑
                      </button>
                      <button
                        type="button"
                        className="rules-manage-btn rules-manage-btn-sm"
                        onClick={() => startClone(r)}
                      >
                        复制
                      </button>
                      <button
                        type="button"
                        className="rules-manage-btn rules-manage-btn-sm rules-manage-btn-danger"
                        onClick={() => setDeleteTarget(r.name)}
                        disabled={busy}
                      >
                        删除
                      </button>
                    </div>
                  </div>
                  {r.explain && (
                    <div className="rules-manage-item-explain">{r.explain}</div>
                  )}
                  <StrategyExpressionPreview expression={r.when} />
                  {(Object.keys(r.fields).length > 0 ||
                    r.similarityScore ||
                    r.fiveDayScore ||
                    r.sectorScore ||
                    r.compositeWeights) && (
                    <div className="rules-manage-item-fields">
                      {Object.keys(r.fields).length > 0 && (
                        <>
                          <span>输出列：</span>
                          {Object.keys(r.fields).map((k) => (
                            <span key={k} className="rules-manage-field-chip">
                              {k}
                            </span>
                          ))}
                        </>
                      )}
                      {r.similarityScore && (
                        <span className="rules-manage-field-chip">
                          相似层: {r.similarityScore}
                        </span>
                      )}
                      {r.fiveDayScore && (
                        <span className="rules-manage-field-chip">
                          五日层: {r.fiveDayScore}
                        </span>
                      )}
                      {r.sectorScore && (
                        <span className="rules-manage-field-chip">
                          共振层: {r.sectorScore}
                        </span>
                      )}
                      {r.compositeWeights && (
                        <span className="rules-manage-field-chip">
                          合成权重 {r.compositeWeights.join(":")}
                        </span>
                      )}
                    </div>
                  )}
                </article>
              ))}
            </div>
          )}
        </section>
      )}

      {editorOpen ? (
        <div
          className="strategy-manage-modal-backdrop strategy-manage-modal-backdrop-top"
          role="presentation"
        >
          <div
            className="strategy-manage-modal strategy-rule-editor-modal"
            role="dialog"
            aria-modal="true"
            aria-labelledby="rules-manage-editor-title"
          >
            <div className="strategy-rule-editor-header">
              <div>
                <h3 id="rules-manage-editor-title">
                  {editingOriginalName
                    ? `编辑机会策略 · ${editingOriginalName}`
                    : "新建机会策略"}
                </h3>
                <p>
                  定义触发条件 when 与命中后计算的
                  fields，保存前会校验整份策略文件。
                </p>
              </div>
              <label className="rules-manage-editor-toggle">
                <input
                  type="checkbox"
                  checked={form.enabled}
                  onChange={(e) =>
                    setForm({ ...form, enabled: e.target.checked })
                  }
                />
                启用该策略
              </label>
            </div>

            <div className="strategy-rule-editor-body">
              <div className="rules-manage-editor-fields">
                <section className="strategy-rule-editor-section">
                  <div className="strategy-rule-editor-section-head">
                    <h4>基本信息</h4>
                    <span>名称用于列表与触发结果展示</span>
                  </div>
                  <div className="rules-manage-form-grid">
                    <div className="rules-manage-field">
                      <label>策略名称（必填）</label>
                      <input
                        className="rules-manage-input"
                        placeholder="例如：缩量回踩支撑"
                        value={form.name}
                        onChange={(e) =>
                          setForm({ ...form, name: e.target.value })
                        }
                      />
                    </div>
                    <div className="rules-manage-field">
                      <label>可选 ID（留空默认同名称）</label>
                      <input
                        className="rules-manage-input"
                        placeholder="例如：pullback_support"
                        value={form.id}
                        onChange={(e) =>
                          setForm({ ...form, id: e.target.value })
                        }
                      />
                    </div>
                    <div className="rules-manage-field">
                      <label>标签 tags（逗号或斜杠分隔）</label>
                      <input
                        className="rules-manage-input"
                        placeholder="例如：抄底, 低指标洗盘"
                        value={form.tagsText}
                        onChange={(e) =>
                          setForm({ ...form, tagsText: e.target.value })
                        }
                      />
                    </div>
                    <div className="rules-manage-field">
                      <label>说明 explain</label>
                      <input
                        className="rules-manage-input"
                        placeholder="简要说明策略逻辑与适用条件"
                        value={form.explain}
                        onChange={(e) =>
                          setForm({ ...form, explain: e.target.value })
                        }
                      />
                    </div>
                  </div>
                </section>

                <section className="strategy-rule-editor-section">
                  <div className="strategy-rule-editor-section-head">
                    <h4>触发条件</h4>
                    <span>布尔表达式，命中时记录触发与连触天数</span>
                  </div>
                  <div className="rules-manage-field">
                    <label>when</label>
                    <textarea
                      className="rules-manage-textarea"
                      rows={7}
                      spellCheck={false}
                      placeholder="例如：C > MA(C, 20) AND VOL < REF(VOL, 1) * 0.7"
                      value={form.when}
                      onChange={(e) =>
                        setForm({ ...form, when: e.target.value })
                      }
                    />
                  </div>
                </section>

                <section className="strategy-rule-editor-section">
                  <div className="strategy-rule-editor-section-head">
                    <div>
                      <h4>自定义输出列</h4>
                      <span>可选，只在策略命中时计算</span>
                    </div>
                    <button
                      type="button"
                      className="rules-manage-btn rules-manage-btn-sm"
                      onClick={() =>
                        setForm({
                          ...form,
                          fieldRows: [...form.fieldRows, { key: "", expr: "" }],
                        })
                      }
                    >
                      + 添加列
                    </button>
                  </div>
                  {form.fieldRows.length === 0 ? (
                    <div className="rules-manage-editor-empty">
                      未添加输出列
                    </div>
                  ) : (
                    <div className="rules-manage-field-list">
                      {form.fieldRows.map((row, idx) => (
                        <div key={idx} className="rules-manage-field-row">
                          <input
                            className="rules-manage-input"
                            placeholder="列名"
                            value={row.key}
                            onChange={(e) => {
                              const next = [...form.fieldRows];
                              next[idx] = { ...next[idx], key: e.target.value };
                              setForm({ ...form, fieldRows: next });
                            }}
                          />
                          <textarea
                            className="rules-manage-textarea"
                            rows={2}
                            spellCheck={false}
                            placeholder="输出表达式"
                            value={row.expr}
                            onChange={(e) => {
                              const next = [...form.fieldRows];
                              next[idx] = {
                                ...next[idx],
                                expr: e.target.value,
                              };
                              setForm({ ...form, fieldRows: next });
                            }}
                          />
                          <button
                            type="button"
                            className="rules-manage-btn rules-manage-btn-sm rules-manage-btn-danger"
                            onClick={() =>
                              setForm({
                                ...form,
                                fieldRows: form.fieldRows.filter(
                                  (_, i) => i !== idx,
                                ),
                              })
                            }
                          >
                            删除
                          </button>
                        </div>
                      ))}
                    </div>
                  )}
                  <div className="rules-manage-field" style={{ marginTop: 8 }}>
                    <label>推进分参考建议（progress_hint，可选）</label>
                    <input
                      className="rules-manage-input"
                      placeholder="例如：≥30 优≥40（显示在实时监控策略列，不触发历史重算）"
                      value={form.progressHint}
                      onChange={(e) =>
                        setForm({ ...form, progressHint: e.target.value })
                      }
                    />
                  </div>
                </section>
                <section className="rules-manage-editor-section">
                  <div className="rules-manage-editor-section-head">
                    <span>盘中观察（intraday_watch，可选）</span>
                  </div>
                  <textarea
                    className="rules-manage-textarea"
                    rows={3}
                    spellCheck={false}
                    placeholder="留空则不参与盘中观察；仅在实时监控中对本策略触发股计算，支持 RT_VVR、RT_RL、RT_MKT_AVG、RT_SEC_CON_CHG、RT_SEC_CON_RK 等"
                    value={form.intradayWatch}
                    onChange={(e) =>
                      setForm({ ...form, intradayWatch: e.target.value })
                    }
                  />
                  <input
                    className="rules-manage-input"
                    style={{ marginTop: 6 }}
                    placeholder="盘中观察建议（intraday_watch_hint，例如：45~60）"
                    value={form.intradayWatchHint}
                    onChange={(e) =>
                      setForm({ ...form, intradayWatchHint: e.target.value })
                    }
                  />
                </section>
                <section className="rules-manage-editor-section">
                  <div className="rules-manage-editor-section-head">
                    <span>策略相似层（similarity_score，可选）</span>
                  </div>
                  <textarea
                    className="rules-manage-textarea"
                    rows={2}
                    spellCheck={false}
                    placeholder="留空则不计算策略相似分；支持 S_ADV_SCORE（同波优势分）、S_DEF_SCORE（防守排雷分）、S_BMV、S_DD8、S_S15、S_PEAK、S_RANK、S_DEF_RANK 等（不触发历史策略库重算）"
                    value={form.similarityScore}
                    onChange={(e) =>
                      setForm({ ...form, similarityScore: e.target.value })
                    }
                  />
                  <input
                    className="rules-manage-input"
                    style={{ marginTop: 6 }}
                    placeholder="相似分建议（similarity_score_hint，可选，例如：≥50）"
                    value={form.similarityScoreHint}
                    onChange={(e) =>
                      setForm({ ...form, similarityScoreHint: e.target.value })
                    }
                  />
                </section>
                <section className="rules-manage-editor-section">
                  <div className="rules-manage-editor-section-head">
                    <span>五日排雷层（five_day_score，可选）</span>
                  </div>
                  <textarea
                    className="rules-manage-textarea"
                    rows={2}
                    spellCheck={false}
                    placeholder="留空则不计算五日排雷分；可自由使用 F5_* 分时指标及 ATR20_PCT 等日线字段（不触发历史策略库重算）"
                    value={form.fiveDayScore}
                    onChange={(e) =>
                      setForm({ ...form, fiveDayScore: e.target.value })
                    }
                  />
                  <input
                    className="rules-manage-input"
                    style={{ marginTop: 6 }}
                    placeholder="五日排雷建议（five_day_score_hint，例如：≥30；低于门槛自动标红提醒）"
                    value={form.fiveDayScoreHint}
                    onChange={(e) =>
                      setForm({ ...form, fiveDayScoreHint: e.target.value })
                    }
                  />
                </section>
                <section className="rules-manage-editor-section">
                  <div className="rules-manage-editor-section-head">
                    <span>板块/概念共振层（sector_score，可选）</span>
                  </div>
                  <textarea
                    className="rules-manage-textarea"
                    rows={2}
                    spellCheck={false}
                    placeholder="留空则不计算板块共振分；可使用 SEC_RESON_MIX / SEC_IND_RESON / SEC_CON_RESON 等字段（不触发历史策略库重算）"
                    value={form.sectorScore}
                    onChange={(e) =>
                      setForm({ ...form, sectorScore: e.target.value })
                    }
                  />
                  <input
                    className="rules-manage-input"
                    style={{ marginTop: 6 }}
                    placeholder="板块共振建议（sector_score_hint，例如：≥35 优≥45）"
                    value={form.sectorScoreHint}
                    onChange={(e) =>
                      setForm({ ...form, sectorScoreHint: e.target.value })
                    }
                  />
                </section>
                <section className="rules-manage-editor-section">
                  <div className="rules-manage-editor-section-head">
                    <span>综合分合成权重（触发 : 观察 : 相似 : 五日 : 共振，留空默认 1:1:1:0:0）</span>
                  </div>
                  <div style={{ display: "grid", gridTemplateColumns: "repeat(5, minmax(0, 1fr))", gap: 8 }}>
                    <input
                      type="number"
                      min="0"
                      step="0.5"
                      className="rules-manage-input"
                      placeholder="触发（如 2）"
                      value={form.compositeWeightProgress}
                      onChange={(e) =>
                        setForm({ ...form, compositeWeightProgress: e.target.value })
                      }
                    />
                    <input
                      type="number"
                      min="0"
                      step="0.5"
                      className="rules-manage-input"
                      placeholder="观察（如 2）"
                      value={form.compositeWeightWatch}
                      onChange={(e) =>
                        setForm({ ...form, compositeWeightWatch: e.target.value })
                      }
                    />
                    <input
                      type="number"
                      min="0"
                      step="0.5"
                      className="rules-manage-input"
                      placeholder="相似（如 0）"
                      value={form.compositeWeightSim}
                      onChange={(e) =>
                        setForm({ ...form, compositeWeightSim: e.target.value })
                      }
                    />
                    <input
                      type="number"
                      min="0"
                      step="0.5"
                      className="rules-manage-input"
                      placeholder="五日（如 1）"
                      value={form.compositeWeightFiveDay}
                      onChange={(e) =>
                        setForm({ ...form, compositeWeightFiveDay: e.target.value })
                      }
                    />
                    <input
                      type="number"
                      min="0"
                      step="0.5"
                      className="rules-manage-input"
                      placeholder="共振（如 1）"
                      value={form.compositeWeightSector}
                      onChange={(e) =>
                        setForm({ ...form, compositeWeightSector: e.target.value })
                      }
                    />
                  </div>
                  <input
                    className="rules-manage-input"
                    style={{ marginTop: 6 }}
                    placeholder="综合分建议（composite_hint，例如：≥40）"
                    value={form.compositeHint}
                    onChange={(e) =>
                      setForm({ ...form, compositeHint: e.target.value })
                    }
                  />
                </section>
              </div>
            </div>

            <div className="strategy-rule-editor-footer">
              {error && (
                <div className="rules-manage-notice rules-manage-notice-error">
                  {error}
                </div>
              )}
              {message && (
                <div className="rules-manage-notice rules-manage-notice-ok">
                  {message}
                </div>
              )}
              <div className="strategy-manage-editor-actions">
                <button
                  type="button"
                  className="rules-manage-btn"
                  onClick={() => void handleValidate()}
                  disabled={busy}
                >
                  校验语法
                </button>
                <button
                  type="button"
                  className="rules-manage-btn rules-manage-btn-primary"
                  onClick={() => void handleSaveRule()}
                  disabled={busy}
                >
                  {busy ? "保存中..." : "保存策略"}
                </button>
                <button
                  type="button"
                  className="rules-manage-btn"
                  onClick={() => {
                    setEditorOpen(false);
                    setEditingOriginalName(null);
                    setForm(emptyDraft());
                    setError(null);
                    setMessage(null);
                  }}
                  disabled={busy}
                >
                  取消
                </button>
              </div>
            </div>
          </div>
        </div>
      ) : null}

      <StrategyAssetModal
        open={isAssetModalOpen}
        sourcePath={sourcePath}
        initialAssetKind="rank"
        onClose={() => setIsAssetModalOpen(false)}
        onActivated={() => {
          void load();
        }}
      />

      <StrategySyncModal
        open={isSyncModalOpen}
        onClose={() => setIsSyncModalOpen(false)}
        onSynced={() => {
          void load();
        }}
        onConflictChange={setSyncConflict}
      />

      <StrategySyntaxGuideModal
        open={syntaxGuideOpen}
        onClose={() => setSyntaxGuideOpen(false)}
      />

      <ConfirmDialog
        open={Boolean(deleteTarget)}
        title="确认删除策略规则"
        message={
          deleteTarget
            ? `确定要删除策略「${deleteTarget}」吗？删除后会立即写回 score_rule.toml。`
            : undefined
        }
        confirmText="删除"
        danger
        busy={busy}
        onConfirm={() => void confirmDelete()}
        onCancel={() => setDeleteTarget(null)}
      />
    </div>
  );
}
