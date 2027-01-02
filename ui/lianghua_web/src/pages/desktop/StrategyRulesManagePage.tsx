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
type EditorTab = "trigger" | "layers" | "composite";

const DIMENSION_META = [
  { key: "progress", label: "推进分", short: "触发" },
  { key: "watch", label: "盘中观察", short: "观察" },
  { key: "sim", label: "策略相似", short: "相似" },
  { key: "fiveDay", label: "五日排雷", short: "五日" },
  { key: "sector", label: "板块共振", short: "共振" },
] as const;

const CORE_FIELD_ORDER = ["progress", "ind_progress", "mkt_coef"];

function sortFieldRows(fields: Record<string, string>): FieldRow[] {
  return Object.entries(fields)
    .sort(([a], [b]) => {
      const ia = CORE_FIELD_ORDER.indexOf(a);
      const ib = CORE_FIELD_ORDER.indexOf(b);
      if (ia !== -1 && ib !== -1) return ia - ib;
      if (ia !== -1) return -1;
      if (ib !== -1) return 1;
      return a.localeCompare(b);
    })
    .map(([key, expr]) => ({ key, expr }));
}

function estimateTextareaRows(text: string, minRows: number, maxRows: number) {
  const lineCount = text ? text.split("\n").length : 1;
  return Math.max(minRows, Math.min(maxRows, lineCount + 1));
}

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
  const [editorTab, setEditorTab] = useState<EditorTab>("trigger");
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
    setEditorTab("trigger");
    setMessage(null);
    setError(null);
    setEditorOpen(true);
  };

  const startEdit = (rule: StrategyManageRuleItem) => {
    setEditingOriginalName(rule.name);
    setEditorTab("trigger");
    setForm({
      id: rule.id ?? "",
      name: rule.name,
      enabled: rule.enabled,
      tagsText: rule.tags.join(", "),
      explain: rule.explain,
      when: rule.when,
      fieldRows: sortFieldRows(rule.fields),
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
    setEditorTab("trigger");
    setForm({
      id: "",
      name: `${rule.name}_副本`,
      enabled: rule.enabled,
      tagsText: rule.tags.join(", "),
      explain: rule.explain,
      when: rule.when,
      fieldRows: sortFieldRows(rule.fields),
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

  const editorWeightPreview = useMemo(() => {
    const raw = [
      form.compositeWeightProgress.trim(),
      form.compositeWeightWatch.trim(),
      form.compositeWeightSim.trim(),
      form.compositeWeightFiveDay.trim(),
      form.compositeWeightSector.trim(),
    ];
    const hasAny = raw.some((item) => item.length > 0);
    const nums = hasAny
      ? [
          Number(raw[0] || 0),
          Number(raw[1] || 0),
          Number(raw[2] || 0),
          Number(raw[3] || 0),
          Number(raw[4] || 0),
        ]
      : [1, 1, 1, 0, 0];
    const sum = nums.reduce((acc, v) => acc + (Number.isFinite(v) && v > 0 ? v : 0), 0);
    const configured = [
      form.fieldRows.some((row) => row.key.trim() === "progress" && row.expr.trim().length > 0),
      form.intradayWatch.trim().length > 0,
      form.similarityScore.trim().length > 0,
      form.fiveDayScore.trim().length > 0,
      form.sectorScore.trim().length > 0,
    ];
    return {
      hasAny,
      nums,
      sum,
      configured,
      percents: nums.map((v) =>
        sum > 0 && Number.isFinite(v) && v > 0 ? Math.round((v / sum) * 100) : 0,
      ),
    };
  }, [form]);

  return (
    <div className="rules-manage-page">
      <section className="rules-manage-card">
        <div className="rules-manage-head">
          <div className="rules-manage-head-title">
            <h2>机会策略管理</h2>
            <span>
              触发骨架 when（需重算）+ 五维评分层（推进 / 观察 / 相似 / 五日 / 共振）与综合权重配置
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
                  {(() => {
                    const weights = r.compositeWeights ?? [1, 1, 1, 0, 0];
                    const dimBadges = [
                      {
                        label: "推进",
                        active: Boolean(r.fields.progress),
                        weight: weights[0] ?? 0,
                        hint: r.progressHint,
                      },
                      {
                        label: "观察",
                        active: Boolean(r.intradayWatch),
                        weight: weights[1] ?? 0,
                        hint: r.intradayWatchHint,
                      },
                      {
                        label: "相似",
                        active: Boolean(r.similarityScore),
                        weight: weights[2] ?? 0,
                        hint: r.similarityScoreHint,
                      },
                      {
                        label: "五日",
                        active: Boolean(r.fiveDayScore),
                        weight: weights[3] ?? 0,
                        hint: r.fiveDayScoreHint,
                      },
                      {
                        label: "共振",
                        active: Boolean(r.sectorScore),
                        weight: weights[4] ?? 0,
                        hint: r.sectorScoreHint,
                      },
                    ];
                    const extraFields = Object.keys(r.fields).filter(
                      (k) => k !== "progress",
                    );
                    return (
                      <div className="rules-manage-dim-strip">
                        <div className="rules-manage-dim-chips">
                          {dimBadges.map((dim) => (
                            <span
                              key={dim.label}
                              className={`rules-manage-dim-chip${
                                dim.active
                                  ? dim.weight > 0
                                    ? " is-weighted"
                                    : " is-configured"
                                  : " is-empty"
                              }`}
                              title={
                                dim.active
                                  ? `${dim.label}：权重 ${dim.weight}${dim.hint ? ` · 建议 ${dim.hint}` : ""}`
                                  : `${dim.label}：未配置`
                              }
                            >
                              <span className="rules-manage-dim-name">
                                {dim.label}
                              </span>
                              <span className="rules-manage-dim-meta">
                                {dim.active ? `×${dim.weight}` : "未配"}
                              </span>
                              {dim.hint ? (
                                <span className="rules-manage-dim-hint">
                                  {dim.hint}
                                </span>
                              ) : null}
                            </span>
                          ))}
                        </div>
                        <div className="rules-manage-dim-extra">
                          {r.compositeHint ? (
                            <span className="rules-manage-field-chip">
                              综合 {r.compositeHint}
                            </span>
                          ) : null}
                          {extraFields.length > 0 ? (
                            <span className="rules-manage-field-chip">
                              附加列: {extraFields.join(" / ")}
                            </span>
                          ) : null}
                        </div>
                      </div>
                    );
                  })()}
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
                  按现行 v3 五维架构分区编辑；保存前自动校验整份 score_rule.toml。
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

            <div className="rules-manage-editor-tabs" role="tablist">
              <button
                type="button"
                role="tab"
                aria-selected={editorTab === "trigger"}
                className={`rules-manage-editor-tab${editorTab === "trigger" ? " is-active" : ""}`}
                onClick={() => setEditorTab("trigger")}
              >
                <span>1. 触发骨架 &amp; 推进列</span>
                <small>修改影响历史触发库</small>
              </button>
              <button
                type="button"
                role="tab"
                aria-selected={editorTab === "layers"}
                className={`rules-manage-editor-tab${editorTab === "layers" ? " is-active" : ""}`}
                onClick={() => setEditorTab("layers")}
              >
                <span>
                  2. 四维叠加层（
                  {
                    editorWeightPreview.configured.slice(1).filter(Boolean)
                      .length
                  }
                  /4）
                </span>
                <small>零重算 · 即时生效</small>
              </button>
              <button
                type="button"
                role="tab"
                aria-selected={editorTab === "composite"}
                className={`rules-manage-editor-tab${editorTab === "composite" ? " is-active" : ""}`}
                onClick={() => setEditorTab("composite")}
              >
                <span>
                  3. 综合权重（{editorWeightPreview.nums.join(":")}）
                </span>
                <small>零重算 · 门槛汇总</small>
              </button>
            </div>

            <div className="strategy-rule-editor-body">
              <div className="rules-manage-editor-fields">
                {editorTab === "trigger" ? (
                  <>
                    <section className="strategy-rule-editor-section">
                      <div className="strategy-rule-editor-section-head">
                        <h4>基本信息</h4>
                        <span>名称用于列表、触发库与实时监控展示</span>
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
                            placeholder="例如：中短波段, 恐慌反抽"
                            value={form.tagsText}
                            onChange={(e) =>
                              setForm({ ...form, tagsText: e.target.value })
                            }
                          />
                        </div>
                        <div className="rules-manage-field">
                          <label>推进分建议（progress_hint，零重算）</label>
                          <input
                            className="rules-manage-input"
                            placeholder="例如：≥30 优≥45"
                            value={form.progressHint}
                            onChange={(e) =>
                              setForm({ ...form, progressHint: e.target.value })
                            }
                          />
                        </div>
                        <div className="rules-manage-field rules-manage-field-span-full">
                          <label>说明 explain</label>
                          <textarea
                            className="rules-manage-textarea rules-manage-textarea-prose"
                            rows={2}
                            placeholder="简要说明策略逻辑、适用板块与预期持有周期"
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
                        <div>
                          <h4>触发条件（when）</h4>
                          <span>布尔表达式，命中时写入触发库并累计连触天数</span>
                        </div>
                        <span className="rules-manage-scope-badge is-recalc">
                          改动触发历史重算
                        </span>
                      </div>
                      <div className="rules-manage-field">
                        <textarea
                          className="rules-manage-textarea"
                          rows={estimateTextareaRows(form.when, 5, 10)}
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
                          <h4>触发输出列（[rule.fields]）</h4>
                          <span>
                            第 1 维推进分（progress）及拆分项（ind_progress / mkt_coef）在此维护，各列独立求值无共享局部变量
                          </span>
                        </div>
                        <button
                          type="button"
                          className="rules-manage-btn rules-manage-btn-sm"
                          onClick={() =>
                            setForm({
                              ...form,
                              fieldRows: [
                                ...form.fieldRows,
                                { key: "", expr: "" },
                              ],
                            })
                          }
                        >
                          + 添加输出列
                        </button>
                      </div>
                      {form.fieldRows.length === 0 ? (
                        <div className="rules-manage-editor-empty">
                          未添加输出列（通常包含 progress / ind_progress / mkt_coef）
                        </div>
                      ) : (
                        <div className="rules-manage-field-list">
                          {form.fieldRows.map((row, idx) => {
                            const isCoreField = CORE_FIELD_ORDER.includes(
                              row.key.trim(),
                            );
                            return (
                              <div
                                key={idx}
                                className={`rules-manage-field-card${isCoreField ? " is-core" : ""}`}
                              >
                                <div className="rules-manage-field-card-head">
                                  <input
                                    className="rules-manage-input rules-manage-field-key-input"
                                    placeholder="列名（如 progress）"
                                    value={row.key}
                                    onChange={(e) => {
                                      const next = [...form.fieldRows];
                                      next[idx] = {
                                        ...next[idx],
                                        key: e.target.value,
                                      };
                                      setForm({ ...form, fieldRows: next });
                                    }}
                                  />
                                  {isCoreField ? (
                                    <span className="rules-manage-scope-badge">
                                      推进核心列
                                    </span>
                                  ) : null}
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
                                <textarea
                                  className="rules-manage-textarea"
                                  rows={estimateTextareaRows(row.expr, 4, 14)}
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
                              </div>
                            );
                          })}
                        </div>
                      )}
                    </section>
                  </>
                ) : editorTab === "layers" ? (
                  <>
                    <section className="strategy-rule-editor-section">
                      <div className="strategy-rule-editor-section-head">
                        <div>
                          <h4>第 2 维 · 盘中观察层（intraday_watch）</h4>
                          <span>
                            实时监控对触发股计算，支持 RT_MINS、RT_VVR、RT_AVG、RT_MKT_AVG、RT_SEC_CON_CHG 等
                          </span>
                        </div>
                        <span
                          className={`rules-manage-scope-badge${form.intradayWatch.trim() ? " is-ok" : ""}`}
                        >
                          {form.intradayWatch.trim()
                            ? `已配置 · 权重 ${editorWeightPreview.nums[1]}`
                            : "未配置"}
                        </span>
                      </div>
                      <div className="rules-manage-field">
                        <textarea
                          className="rules-manage-textarea"
                          rows={estimateTextareaRows(form.intradayWatch, 8, 18)}
                          spellCheck={false}
                          placeholder="留空则不参与盘中观察"
                          value={form.intradayWatch}
                          onChange={(e) =>
                            setForm({ ...form, intradayWatch: e.target.value })
                          }
                        />
                      </div>
                      <div className="rules-manage-field" style={{ marginTop: 10 }}>
                        <label>盘中观察参考建议（intraday_watch_hint）</label>
                        <input
                          className="rules-manage-input"
                          placeholder="例如：≥46 优≥50"
                          value={form.intradayWatchHint}
                          onChange={(e) =>
                            setForm({
                              ...form,
                              intradayWatchHint: e.target.value,
                            })
                          }
                        />
                      </div>
                    </section>

                    <section className="strategy-rule-editor-section">
                      <div className="strategy-rule-editor-section-head">
                        <div>
                          <h4>第 3 维 · 策略相似层（similarity_score）</h4>
                          <span>
                            支持 S_ADV_SCORE、S_DEF_SCORE、S_BMV、S_DD8、S_S15、S_PEAK、S_RANK、S_DEF_RANK
                          </span>
                        </div>
                        <span
                          className={`rules-manage-scope-badge${form.similarityScore.trim() ? " is-ok" : ""}`}
                        >
                          {form.similarityScore.trim()
                            ? `已配置 · 权重 ${editorWeightPreview.nums[2]}`
                            : "未配置"}
                        </span>
                      </div>
                      <div className="rules-manage-field">
                        <textarea
                          className="rules-manage-textarea"
                          rows={estimateTextareaRows(form.similarityScore, 3, 8)}
                          spellCheck={false}
                          placeholder="例如：IF(S_DEF_SCORE < 30, S_ADV_SCORE * 0.5, S_ADV_SCORE)"
                          value={form.similarityScore}
                          onChange={(e) =>
                            setForm({
                              ...form,
                              similarityScore: e.target.value,
                            })
                          }
                        />
                      </div>
                      <div className="rules-manage-field" style={{ marginTop: 10 }}>
                        <label>相似分参考建议（similarity_score_hint）</label>
                        <input
                          className="rules-manage-input"
                          placeholder="例如：≥50"
                          value={form.similarityScoreHint}
                          onChange={(e) =>
                            setForm({
                              ...form,
                              similarityScoreHint: e.target.value,
                            })
                          }
                        />
                      </div>
                    </section>

                    <section className="strategy-rule-editor-section">
                      <div className="strategy-rule-editor-section-head">
                        <div>
                          <h4>第 4 维 · 五日排雷层（five_day_score）</h4>
                          <span>
                            支持 F5_* 五日分钟指标与 ATR20_PCT 等日线字段，低于门槛自动标红提醒
                          </span>
                        </div>
                        <span
                          className={`rules-manage-scope-badge${form.fiveDayScore.trim() ? " is-ok" : ""}`}
                        >
                          {form.fiveDayScore.trim()
                            ? `已配置 · 权重 ${editorWeightPreview.nums[3]}`
                            : "未配置"}
                        </span>
                      </div>
                      <div className="rules-manage-field">
                        <textarea
                          className="rules-manage-textarea"
                          rows={estimateTextareaRows(form.fiveDayScore, 6, 12)}
                          spellCheck={false}
                          placeholder="留空则不计算五日排雷分"
                          value={form.fiveDayScore}
                          onChange={(e) =>
                            setForm({ ...form, fiveDayScore: e.target.value })
                          }
                        />
                      </div>
                      <div className="rules-manage-field" style={{ marginTop: 10 }}>
                        <label>五日排雷参考建议（five_day_score_hint）</label>
                        <input
                          className="rules-manage-input"
                          placeholder="例如：≥40 优≥50"
                          value={form.fiveDayScoreHint}
                          onChange={(e) =>
                            setForm({
                              ...form,
                              fiveDayScoreHint: e.target.value,
                            })
                          }
                        />
                      </div>
                    </section>

                    <section className="strategy-rule-editor-section">
                      <div className="strategy-rule-editor-section-head">
                        <div>
                          <h4>第 5 维 · 板块/概念共振层（sector_score）</h4>
                          <span>
                            支持 SEC_RESON_MIX、SEC_IND_RESON、SEC_CON_RESON 及 22 项 SEC_* 懒加载字段
                          </span>
                        </div>
                        <span
                          className={`rules-manage-scope-badge${form.sectorScore.trim() ? " is-ok" : ""}`}
                        >
                          {form.sectorScore.trim()
                            ? `已配置 · 权重 ${editorWeightPreview.nums[4]}`
                            : "未配置"}
                        </span>
                      </div>
                      <div className="rules-manage-field">
                        <textarea
                          className="rules-manage-textarea"
                          rows={estimateTextareaRows(form.sectorScore, 3, 8)}
                          spellCheck={false}
                          placeholder="例如：SEC_RESON_MIX * 0.70"
                          value={form.sectorScore}
                          onChange={(e) =>
                            setForm({ ...form, sectorScore: e.target.value })
                          }
                        />
                      </div>
                      <div className="rules-manage-field" style={{ marginTop: 10 }}>
                        <label>板块共振参考建议（sector_score_hint）</label>
                        <input
                          className="rules-manage-input"
                          placeholder="例如：≥35 优≥45"
                          value={form.sectorScoreHint}
                          onChange={(e) =>
                            setForm({
                              ...form,
                              sectorScoreHint: e.target.value,
                            })
                          }
                        />
                      </div>
                    </section>
                  </>
                ) : (
                  <>
                    <section className="strategy-rule-editor-section">
                      <div className="strategy-rule-editor-section-head">
                        <div>
                          <h4>五维综合分权重（composite_weights）</h4>
                          <span>
                            全部留空默认 1:1:1:0:0；任意维度权重设为 0 表示仅展示不参与综合分加权
                          </span>
                        </div>
                        <span className="rules-manage-scope-badge is-ok">
                          总权重 {editorWeightPreview.sum}
                        </span>
                      </div>

                      <div className="rules-manage-weights-grid">
                        {(
                          [
                            {
                              idx: 0,
                              value: form.compositeWeightProgress,
                              onChange: (v: string) =>
                                setForm({ ...form, compositeWeightProgress: v }),
                            },
                            {
                              idx: 1,
                              value: form.compositeWeightWatch,
                              onChange: (v: string) =>
                                setForm({ ...form, compositeWeightWatch: v }),
                            },
                            {
                              idx: 2,
                              value: form.compositeWeightSim,
                              onChange: (v: string) =>
                                setForm({ ...form, compositeWeightSim: v }),
                            },
                            {
                              idx: 3,
                              value: form.compositeWeightFiveDay,
                              onChange: (v: string) =>
                                setForm({ ...form, compositeWeightFiveDay: v }),
                            },
                            {
                              idx: 4,
                              value: form.compositeWeightSector,
                              onChange: (v: string) =>
                                setForm({ ...form, compositeWeightSector: v }),
                            },
                          ] as const
                        ).map(({ idx, value, onChange }) => {
                          const meta = DIMENSION_META[idx];
                          const isConfigured =
                            editorWeightPreview.configured[idx];
                          const pct = editorWeightPreview.percents[idx];
                          const warnEmpty =
                            editorWeightPreview.nums[idx] > 0 && !isConfigured;
                          return (
                            <div
                              key={meta.key}
                              className={`rules-manage-weight-card${warnEmpty ? " is-warn" : ""}`}
                            >
                              <div className="rules-manage-weight-head">
                                <strong>{meta.label}</strong>
                                <span>{pct}%</span>
                              </div>
                              <input
                                type="text"
                                inputMode="decimal"
                                className="rules-manage-input"
                                placeholder={idx < 3 ? "如 2" : "如 1"}
                                value={value}
                                onChange={(e) => onChange(e.target.value)}
                              />
                              <small>
                                {warnEmpty
                                  ? "已设权重但表达式为空"
                                  : isConfigured
                                    ? "表达式已配置"
                                    : "未配置表达式"}
                              </small>
                            </div>
                          );
                        })}
                      </div>
                    </section>

                    <section className="strategy-rule-editor-section">
                      <div className="strategy-rule-editor-section-head">
                        <div>
                          <h4>参考门槛汇总（*_hint）</h4>
                          <span>
                            显示在实时监控表头/单元格下方，低于下限自动标红提醒，零重算即时生效
                          </span>
                        </div>
                      </div>
                      <div className="rules-manage-form-grid">
                        <div className="rules-manage-field">
                          <label>综合分建议（composite_hint）</label>
                          <input
                            className="rules-manage-input"
                            placeholder="例如：≥35 优≥40"
                            value={form.compositeHint}
                            onChange={(e) =>
                              setForm({ ...form, compositeHint: e.target.value })
                            }
                          />
                        </div>
                        <div className="rules-manage-field">
                          <label>推进分建议（progress_hint）</label>
                          <input
                            className="rules-manage-input"
                            placeholder="例如：≥30 优≥45"
                            value={form.progressHint}
                            onChange={(e) =>
                              setForm({ ...form, progressHint: e.target.value })
                            }
                          />
                        </div>
                        <div className="rules-manage-field">
                          <label>盘中观察建议（intraday_watch_hint）</label>
                          <input
                            className="rules-manage-input"
                            placeholder="例如：≥46 优≥50"
                            value={form.intradayWatchHint}
                            onChange={(e) =>
                              setForm({
                                ...form,
                                intradayWatchHint: e.target.value,
                              })
                            }
                          />
                        </div>
                        <div className="rules-manage-field">
                          <label>相似分建议（similarity_score_hint）</label>
                          <input
                            className="rules-manage-input"
                            placeholder="例如：≥50"
                            value={form.similarityScoreHint}
                            onChange={(e) =>
                              setForm({
                                ...form,
                                similarityScoreHint: e.target.value,
                              })
                            }
                          />
                        </div>
                        <div className="rules-manage-field">
                          <label>五日排雷建议（five_day_score_hint）</label>
                          <input
                            className="rules-manage-input"
                            placeholder="例如：≥40 优≥50"
                            value={form.fiveDayScoreHint}
                            onChange={(e) =>
                              setForm({
                                ...form,
                                fiveDayScoreHint: e.target.value,
                              })
                            }
                          />
                        </div>
                        <div className="rules-manage-field">
                          <label>板块共振建议（sector_score_hint）</label>
                          <input
                            className="rules-manage-input"
                            placeholder="例如：≥35 优≥45"
                            value={form.sectorScoreHint}
                            onChange={(e) =>
                              setForm({
                                ...form,
                                sectorScoreHint: e.target.value,
                              })
                            }
                          />
                        </div>
                      </div>
                    </section>
                  </>
                )}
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
