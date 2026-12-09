import { useCallback, useEffect, useState } from "react";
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
import { readStoredSourcePath } from "../../shared/storage";

type FieldRow = { key: string; expr: string };

function emptyDraft(): {
  id: string;
  name: string;
  enabled: boolean;
  tagsText: string;
  explain: string;
  when: string;
  fieldRows: FieldRow[];
} {
  return {
    id: "",
    name: "",
    enabled: true,
    tagsText: "",
    explain: "",
    when: "",
    fieldRows: [],
  };
}

export default function StrategyRulesManagePage() {
  const [sourcePath, setSourcePath] = useState(() => readStoredSourcePath());
  const [pageData, setPageData] = useState<StrategyManagePageData | null>(null);
  const [loading, setLoading] = useState(false);
  const [message, setMessage] = useState<string | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [tab, setTab] = useState<"rules" | "raw">("rules");

  const [editingOriginalName, setEditingOriginalName] = useState<string | null>(null);
  const [form, setForm] = useState(emptyDraft);
  const [rawDraft, setRawDraft] = useState("");

  useEffect(() => {
    void ensureManagedSourcePath().then((p) => {
      if (p) setSourcePath(p);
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

  const startEdit = (rule: StrategyManageRuleItem) => {
    setEditingOriginalName(rule.name);
    setForm({
      id: rule.id ?? "",
      name: rule.name,
      enabled: rule.enabled,
      tagsText: rule.tags.join(", "),
      explain: rule.explain,
      when: rule.when,
      fieldRows: Object.entries(rule.fields).map(([key, expr]) => ({ key, expr })),
    });
    setMessage(null);
    setError(null);
  };

  const buildDraft = (): StrategyManageRuleDraft => {
    const fields: Record<string, string> = {};
    for (const row of form.fieldRows) {
      const k = row.key.trim();
      const v = row.expr.trim();
      if (k && v) fields[k] = v;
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
    };
  };

  const handleValidate = async () => {
    setError(null);
    setMessage(null);
    try {
      await checkStrategyManageRuleDraft(
        sourcePath.trim(),
        buildDraft(),
        editingOriginalName ?? undefined,
      );
      setMessage("表达式语法校验通过。");
    } catch (err) {
      setError(String(err));
    }
  };

  const handleSaveRule = async () => {
    setError(null);
    setMessage(null);
    try {
      const draft = buildDraft();
      const updated = editingOriginalName
        ? await updateStrategyManageRule(sourcePath.trim(), editingOriginalName, draft)
        : await createStrategyManageRule(sourcePath.trim(), draft);
      setPageData(updated);
      setRawDraft(updated.rawToml);
      setEditingOriginalName(null);
      setForm(emptyDraft());
      setMessage("已保存策略规则。");
    } catch (err) {
      setError(String(err));
    }
  };

  const handleToggle = async (name: string, enabled: boolean) => {
    setError(null);
    try {
      const updated = await setStrategyManageRuleEnabled(sourcePath.trim(), name, enabled);
      setPageData(updated);
      setRawDraft(updated.rawToml);
    } catch (err) {
      setError(String(err));
    }
  };

  const handleDelete = async (name: string) => {
    setError(null);
    try {
      const updated = await removeStrategyManageRules(sourcePath.trim(), [name]);
      setPageData(updated);
      setRawDraft(updated.rawToml);
      if (editingOriginalName === name) {
        setEditingOriginalName(null);
        setForm(emptyDraft());
      }
      setMessage(`已删除策略：${name}`);
    } catch (err) {
      setError(String(err));
    }
  };

  const handleSaveRaw = async () => {
    setError(null);
    setMessage(null);
    try {
      const updated = await saveStrategyManageRawToml(sourcePath.trim(), rawDraft);
      setPageData(updated);
      setRawDraft(updated.rawToml);
      setMessage("已保存 score_rule.toml（v3）。");
    } catch (err) {
      setError(String(err));
    }
  };

  return (
    <div style={{ padding: 16 }}>
      <div style={{ display: "flex", gap: 10, alignItems: "center", marginBottom: 12 }}>
        <h2 style={{ margin: 0, fontSize: 18 }}>策略规则管理（v3 纯触发）</h2>
        <button type="button" onClick={() => setTab("rules")} disabled={tab === "rules"}>
          规则列表
        </button>
        <button type="button" onClick={() => setTab("raw")} disabled={tab === "raw"}>
          TOML 源码
        </button>
        <button type="button" onClick={() => void load()} disabled={loading}>
          刷新
        </button>
      </div>

      {error && <div style={{ color: "#d93025", marginBottom: 10 }}>{error}</div>}
      {message && <div style={{ color: "#188038", marginBottom: 10 }}>{message}</div>}

      {tab === "raw" ? (
        <div style={{ display: "flex", flexDirection: "column", gap: 10 }}>
          <textarea
            value={rawDraft}
            onChange={(e) => setRawDraft(e.target.value)}
            rows={26}
            style={{ width: "100%", fontFamily: "monospace", fontSize: 13 }}
          />
          <div>
            <button type="button" onClick={() => void handleSaveRaw()}>
              校验并保存 TOML
            </button>
          </div>
        </div>
      ) : (
        <div style={{ display: "grid", gridTemplateColumns: "1fr 1fr", gap: 16 }}>
          <div>
            <h3 style={{ marginTop: 0 }}>已配置规则（{pageData?.rules.length ?? 0}）</h3>
            <div style={{ display: "flex", flexDirection: "column", gap: 8 }}>
              {(pageData?.rules ?? []).map((r) => (
                <div
                  key={r.name}
                  style={{
                    border: "1px solid var(--border-color, #ddd)",
                    borderRadius: 6,
                    padding: 10,
                  }}
                >
                  <div style={{ display: "flex", justifyContent: "space-between", gap: 8 }}>
                    <strong>
                      {r.name}{" "}
                      {r.tags.length > 0 && (
                        <span style={{ fontWeight: 400, opacity: 0.7 }}>
                          [{r.tags.join(" / ")}]
                        </span>
                      )}
                    </strong>
                    <div style={{ display: "flex", gap: 6 }}>
                      <label style={{ display: "inline-flex", alignItems: "center", gap: 4 }}>
                        <input
                          type="checkbox"
                          checked={r.enabled}
                          onChange={(e) => void handleToggle(r.name, e.target.checked)}
                        />
                        启用
                      </label>
                      <button type="button" onClick={() => startEdit(r)}>
                        编辑
                      </button>
                      <button type="button" onClick={() => void handleDelete(r.name)}>
                        删除
                      </button>
                    </div>
                  </div>
                  {r.explain && (
                    <div style={{ fontSize: 12, opacity: 0.8, marginTop: 4 }}>{r.explain}</div>
                  )}
                  <div style={{ fontSize: 12, fontFamily: "monospace", marginTop: 6, opacity: 0.85 }}>
                    when: {r.when}
                  </div>
                  {Object.keys(r.fields).length > 0 && (
                    <div style={{ fontSize: 12, opacity: 0.75, marginTop: 4 }}>
                      fields: {Object.keys(r.fields).join(", ")}
                    </div>
                  )}
                </div>
              ))}
            </div>
          </div>

          <div style={{ border: "1px solid var(--border-color, #ddd)", borderRadius: 6, padding: 12 }}>
            <h3 style={{ marginTop: 0 }}>
              {editingOriginalName ? `编辑策略：${editingOriginalName}` : "新增策略"}
            </h3>
            <div style={{ display: "flex", flexDirection: "column", gap: 8 }}>
              <input
                placeholder="策略名称 (必填)"
                value={form.name}
                onChange={(e) => setForm({ ...form, name: e.target.value })}
              />
              <input
                placeholder="可选 ID (留空默认与名称一致)"
                value={form.id}
                onChange={(e) => setForm({ ...form, id: e.target.value })}
              />
              <input
                placeholder="标签 tags (逗号分隔，如: 抄底, 低指标洗盘)"
                value={form.tagsText}
                onChange={(e) => setForm({ ...form, tagsText: e.target.value })}
              />
              <input
                placeholder="说明 explain"
                value={form.explain}
                onChange={(e) => setForm({ ...form, explain: e.target.value })}
              />
              <label style={{ fontSize: 13 }}>触发条件 when（布尔表达式）：</label>
              <textarea
                rows={4}
                style={{ fontFamily: "monospace" }}
                value={form.when}
                onChange={(e) => setForm({ ...form, when: e.target.value })}
              />

              <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center" }}>
                <span style={{ fontSize: 13 }}>自定义输出列 fields（可选，布尔或数值）：</span>
                <button
                  type="button"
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
              {form.fieldRows.map((row, idx) => (
                <div key={idx} style={{ display: "flex", gap: 6, alignItems: "flex-start" }}>
                  <input
                    placeholder="列名(如 mkt)"
                    value={row.key}
                    onChange={(e) => {
                      const next = [...form.fieldRows];
                      next[idx] = { ...next[idx], key: e.target.value };
                      setForm({ ...form, fieldRows: next });
                    }}
                    style={{ width: 110 }}
                  />
                  <textarea
                    rows={2}
                    placeholder="表达式"
                    value={row.expr}
                    onChange={(e) => {
                      const next = [...form.fieldRows];
                      next[idx] = { ...next[idx], expr: e.target.value };
                      setForm({ ...form, fieldRows: next });
                    }}
                    style={{ flex: 1, fontFamily: "monospace" }}
                  />
                  <button
                    type="button"
                    onClick={() =>
                      setForm({
                        ...form,
                        fieldRows: form.fieldRows.filter((_, i) => i !== idx),
                      })
                    }
                  >
                    删
                  </button>
                </div>
              ))}

              <div style={{ display: "flex", gap: 8, marginTop: 8 }}>
                <button type="button" onClick={() => void handleValidate()}>
                  校验语法
                </button>
                <button type="button" onClick={() => void handleSaveRule()}>
                  保存策略
                </button>
                {editingOriginalName && (
                  <button
                    type="button"
                    onClick={() => {
                      setEditingOriginalName(null);
                      setForm(emptyDraft());
                    }}
                  >
                    取消编辑
                  </button>
                )}
              </div>
            </div>
          </div>
        </div>
      )}
    </div>
  );
}
