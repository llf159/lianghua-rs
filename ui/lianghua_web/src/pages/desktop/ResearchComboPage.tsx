import { useCallback, useEffect, useMemo, useState } from "react";
import { ensureManagedSourcePath } from "../../apis/managedSource";
import {
  getResearchInitMeta,
  getResearchSampleKline,
  runCrossDayMatrix,
  runOpportunityResearch,
  type CrossDayChainRow,
  type ResearchInitMeta,
  type ResearchObjectiveConfig,
  type ResearchPeriod,
  type ResearchRunResult,
  type ResearchSampleKlineData,
  type ResearchSampleRow,
} from "../../apis/research";
import { createStrategyManageRule } from "../../apis/strategyManage";
import DetailsLink from "../../shared/DetailsLink";
import {
  readJsonStorage,
  readStoredSourcePath,
  writeJsonStorage,
} from "../../shared/storage";
import {
  Heatmap2DTable,
  Response1DCanvas,
  SampleKlineCanvas,
  fmtPct,
  fmtPlain,
  parseNumDraft,
  parseOptionalNumDraft,
  renderDelta,
} from "./components/ResearchCharts";
import "./css/ResearchWorkbenchPage.css";

type RunItem = {
  id: number;
  label: string;
  note: string;
  result: ResearchRunResult;
};

const COMBO_DRAFT_STORAGE_KEY = "lh_research_combo_draft_v1";

const DEFAULT_PERIODS: ResearchPeriod[] = [
  { id: "p1", name: "1期(2011-2018)", startDate: "20110101", endDate: "20181231" },
  { id: "p2", name: "2期(2019-2022)", startDate: "20190101", endDate: "20221231" },
  { id: "p3", name: "3期(2023-今)", startDate: "20230101", endDate: "20991231" },
];

function parseFieldsText(text: string): Record<string, string> {
  const out: Record<string, string> = {};
  for (const raw of text.split("\n")) {
    const line = raw.trim();
    if (!line || line.startsWith("#")) continue;
    const eq = line.indexOf("=");
    if (eq <= 0) continue;
    const k = line.slice(0, eq).trim();
    const v = line.slice(eq + 1).trim();
    if (k && v) out[k] = v;
  }
  return out;
}

export default function ResearchComboPage() {
  const [sourcePath, setSourcePath] = useState(() => readStoredSourcePath());
  const [meta, setMeta] = useState<ResearchInitMeta | null>(null);
  const [sampleTier, setSampleTier] = useState<"fast" | "std" | "full">("fast");
  const [drawerOpen, setDrawerOpen] = useState(false);
  const [running, setRunning] = useState(false);
  const [error, setError] = useState("");
  const [notice, setNotice] = useState("");

  const savedComboDraft = readJsonStorage<{
    draftName?: string;
    draftTag?: string;
    whenExpr?: string;
    fieldsText?: string;
  }>(window.localStorage, COMBO_DRAFT_STORAGE_KEY);

  // Persisted draft hypothesis state (preserves work across page switches; user can clear anytime)
  const [draftName, setDraftName] = useState(savedComboDraft?.draftName ?? "");
  const [draftTag, setDraftTag] = useState(savedComboDraft?.draftTag ?? "追涨");
  const [whenExpr, setWhenExpr] = useState(savedComboDraft?.whenExpr ?? "");
  const [fieldsText, setFieldsText] = useState(savedComboDraft?.fieldsText ?? "");
  const [firstOnly, setFirstOnly] = useState(false);
  const [preRuleId, setPreRuleId] = useState("none");
  const [preWindowDraft, setPreWindowDraft] = useState("10");
  const [holdRatioDraft, setHoldRatioDraft] = useState("");

  // Objective & periods
  const [horizonDraft, setHorizonDraft] = useState("10");
  const [bigLossDraft, setBigLossDraft] = useState("-8");
  const [surgeWindowDraft, setSurgeWindowDraft] = useState("10");
  const [surgePctDraft, setSurgePctDraft] = useState("15");
  const [continuousPush, setContinuousPush] = useState(true);
  const [benchmark, setBenchmark] = useState<"all" | "board_mv" | "abs">("all");
  const [periods, setPeriods] = useState<ResearchPeriod[]>(DEFAULT_PERIODS);

  // Market x Chip exploration axes
  const [axis1dX, setAxis1dX] = useState("CYQ_Q");
  const [axis1dY, setAxis1dY] = useState<"res" | "surge" | "loss">("res");
  const [axis2dX, setAxis2dX] = useState("CYQ_G");
  const [axis2dY, setAxis2dY] = useState("CYQ_Q");
  const [heatMetric, setHeatMetric] = useState<"min" | "mean" | "surge" | "count">("min");
  const [drillCell, setDrillCell] = useState<string | null>(null);
  const [splitTab, setSplitTab] = useState<"period" | "board" | "mv">("period");

  // Run stack & baseline
  const [history, setHistory] = useState<RunItem[]>([]);
  const [activeRunId, setActiveRunId] = useState<number | null>(null);
  const [baselineRunId, setBaselineRunId] = useState<number | null>(null);

  // Cross-day matrix
  const [crossWindow, setCrossWindow] = useState(10);
  const [crossHold, setCrossHold] = useState(false);
  const [crossRows, setCrossRows] = useState<CrossDayChainRow[]>([]);
  const [crossLoading, setCrossLoading] = useState(false);

  // Sample & K-line
  const [samplePool, setSamplePool] = useState<"swap_in" | "swap_out" | "common" | "drill">("common");
  const [sampleFilter, setSampleFilter] = useState<"all" | "pos" | "neg">("all");
  const [selectedSampleKey, setSelectedSampleKey] = useState<string | null>(null);
  const [klinePreBars, setKlinePreBars] = useState(50);
  const [klineShowMac, setKlineShowMac] = useState(true);
  const [klineData, setKlineData] = useState<ResearchSampleKlineData | null>(null);
  const [klineLoading, setKlineLoading] = useState(false);

  useEffect(() => {
    let cancelled = false;
    void ensureManagedSourcePath()
      .then((p) => {
        if (!cancelled && p) setSourcePath(p);
      })
      .catch(() => {});
    return () => {
      cancelled = true;
    };
  }, []);

  useEffect(() => {
    const sp = sourcePath.trim();
    if (!sp) return;
    let cancelled = false;
    void getResearchInitMeta(sp)
      .then((m) => {
        if (cancelled) return;
        setMeta(m);
        if (m.defaultPeriods.length > 0) setPeriods(m.defaultPeriods);
      })
      .catch((err) => {
        if (!cancelled) setError(`读取研究元数据失败: ${String(err)}`);
      });
    return () => {
      cancelled = true;
    };
  }, [sourcePath]);

  useEffect(() => {
    writeJsonStorage(window.localStorage, COMBO_DRAFT_STORAGE_KEY, {
      draftName,
      draftTag,
      whenExpr,
      fieldsText,
    });
  }, [draftName, draftTag, whenExpr, fieldsText]);

  const activeRun = useMemo(
    () => history.find((r) => r.id === activeRunId) ?? history[0] ?? null,
    [history, activeRunId],
  );
  const baselineRun = useMemo(
    () => history.find((r) => r.id === baselineRunId) ?? history[history.length - 1] ?? null,
    [history, baselineRunId],
  );

  const buildObjective = useCallback(
    (): ResearchObjectiveConfig => ({
      horizon: Math.max(1, Math.round(parseNumDraft(horizonDraft, 10))),
      bigLossPct: parseNumDraft(bigLossDraft, -8),
      surgeWindow: Math.max(3, Math.round(parseNumDraft(surgeWindowDraft, 10))),
      surgePct: parseNumDraft(surgePctDraft, 15),
      continuousPush,
      benchmark,
      resCoefs: [-0.12, 0.7, 0.41],
    }),
    [horizonDraft, bigLossDraft, surgeWindowDraft, surgePctDraft, continuousPush, benchmark],
  );

  const handleRun = useCallback(
    async (overrideDrill?: string | null) => {
      const sp = sourcePath.trim();
      if (!sp) {
        setError("请先配置数据目录");
        return;
      }
      if (!whenExpr.trim()) {
        setError("请先填写从 0 开始的裸触发表达式 when");
        return;
      }
      setRunning(true);
      setError("");
      setNotice("");
      try {
        const res = await runOpportunityResearch({
          sourcePath: sp,
          sampleTier,
          evalMode: "draft",
          ruleId: null,
          ruleName: draftName.trim() || "新猜想草稿",
          whenExpr,
          fields: parseFieldsText(fieldsText),
          firstOnly,
          preRuleId: preRuleId === "none" ? null : preRuleId,
          preWindowDays: Math.max(1, Math.round(parseNumDraft(preWindowDraft, 10))),
          holdRatio: parseOptionalNumDraft(holdRatioDraft),
          baselineKeys: baselineRun?.result.hitKeys ?? null,
          objective: buildObjective(),
          periods,
          view: {
            axis1dX,
            axis1dY,
            bins1d: 6,
            axis2dX,
            axis2dY,
            drillCell: overrideDrill !== undefined ? overrideDrill : drillCell,
          },
        });
        const nextId = (history[0]?.id ?? 0) + 1;
        const item: RunItem = {
          id: nextId,
          label: `v${nextId} · ${draftName.trim() || "新猜想"}${preRuleId !== "none" ? ` (+${preRuleId})` : ""}`,
          note: whenExpr.trim().slice(0, 48),
          result: res,
        };
        setHistory((prev) => [item, ...prev].slice(0, 20));
        setActiveRunId(nextId);
        setBaselineRunId((prev) => prev ?? nextId);
        if (overrideDrill) setSamplePool("drill");
        else if (res.swapInCount > 0) setSamplePool("swap_in");
        else setSamplePool("common");
        setNotice(
          `完成：${(res.elapsedMs / 1000).toFixed(2)}s，${res.stockPoolSize}股命中 ${res.totalHits.toLocaleString()} 条（日均 ${res.avgDailyHits.toFixed(1)} 家）`,
        );
      } catch (err) {
        setError(`运行失败: ${String(err)}`);
      } finally {
        setRunning(false);
      }
    },
    [
      sourcePath,
      whenExpr,
      sampleTier,
      draftName,
      fieldsText,
      firstOnly,
      preRuleId,
      preWindowDraft,
      holdRatioDraft,
      baselineRun,
      buildObjective,
      periods,
      axis1dX,
      axis1dY,
      axis2dX,
      axis2dY,
      drillCell,
      history,
    ],
  );

  useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      if ((e.ctrlKey || e.metaKey) && e.key === "Enter") {
        e.preventDefault();
        if (!running) void handleRun();
      }
    };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, [handleRun, running]);

  const handleSaveAsNewRule = async () => {
    const sp = sourcePath.trim();
    const name = draftName.trim();
    if (!sp || !name || !whenExpr.trim()) {
      setError("另存为新规则需要填写「新猜想名称」和「when 表达式」");
      return;
    }
    try {
      await createStrategyManageRule(sp, {
        name,
        enabled: true,
        tags: [draftTag],
        explain: "由组合研究实验台从0构建",
        when: whenExpr.trim(),
        fields: parseFieldsText(fieldsText),
      });
      setNotice(`已另存为新 V3 生产规则「${name}」（写入 score_rule.toml）`);
    } catch (err) {
      setError(`保存新规则失败: ${String(err)}`);
    }
  };

  const handleRunCrossDay = async () => {
    const sp = sourcePath.trim();
    if (!sp) return;
    setCrossLoading(true);
    setError("");
    try {
      const rows = await runCrossDayMatrix({
        sourcePath: sp,
        windowDays: crossWindow,
        holdRatio: crossHold ? 0.97 : null,
        objective: buildObjective(),
        periods,
      });
      setCrossRows(rows);
    } catch (err) {
      setError(`跨日接力扫描失败: ${String(err)}`);
    } finally {
      setCrossLoading(false);
    }
  };

  const filteredSamples = useMemo(() => {
    const all = activeRun?.result.samples ?? [];
    let list = all.filter((s) => s.poolTag === samplePool);
    if (list.length === 0 && samplePool !== "drill") list = all;
    const bigLoss = parseNumDraft(bigLossDraft, -8);
    if (sampleFilter === "pos") list = list.filter((s) => (s.fwdRet ?? -999) >= 5);
    if (sampleFilter === "neg") list = list.filter((s) => (s.fwdRet ?? 999) <= bigLoss);
    return list;
  }, [activeRun, samplePool, sampleFilter, bigLossDraft]);

  const selectedSample: ResearchSampleRow | null = useMemo(() => {
    if (filteredSamples.length === 0) return null;
    return filteredSamples.find((s) => s.key === selectedSampleKey) ?? filteredSamples[0];
  }, [filteredSamples, selectedSampleKey]);

  useEffect(() => {
    if (!selectedSample || !sourcePath.trim()) {
      setKlineData(null);
      return;
    }
    let cancelled = false;
    setKlineLoading(true);
    void getResearchSampleKline({
      sourcePath: sourcePath.trim(),
      tsCode: selectedSample.tsCode,
      triggerDate: selectedSample.tradeDate,
      preBars: klinePreBars,
      postBars: 15,
    })
      .then((d) => {
        if (!cancelled) setKlineData(d);
      })
      .catch(() => {
        if (!cancelled) setKlineData(null);
      })
      .finally(() => {
        if (!cancelled) setKlineLoading(false);
      });
    return () => {
      cancelled = true;
    };
  }, [selectedSample, sourcePath, klinePreBars]);

  const axisOptions = useMemo(() => {
    const base = [
      "CYQ_Q",
      "CYQ_G",
      "CYQ_U",
      "progress",
      "PCT_CHG",
      "MKT_ALL_RET20",
      "MKT_ALL_DD20",
      "MKT_D10",
      "MKT_SIZE_EFF10",
      "MKT_AMT_REL10",
    ];
    return [...base, ...(meta?.marketIndicators ?? []).filter((m) => !base.includes(m))];
  }, [meta]);

  const activeRes = activeRun?.result ?? null;
  const baseRes = baselineRun?.result ?? null;
  const splitRows =
    splitTab === "period"
      ? (activeRes?.periodRows ?? [])
      : splitTab === "board"
        ? (activeRes?.boardRows ?? [])
        : (activeRes?.mvRows ?? []);
  const baseSplitRows =
    splitTab === "period"
      ? (baseRes?.periodRows ?? [])
      : splitTab === "board"
        ? (baseRes?.boardRows ?? [])
        : (baseRes?.mvRows ?? []);

  return (
    <div className="rw-page">
      <section className="rw-card">
        <div className="rw-topbar">
          <div className="rw-title-group">
            <h1 className="rw-title">市场 × 筹码 × 机会 组合研究</h1>
            <span className="rw-muted" style={{ fontSize: 12 }}>
              从空白猜想起步 → 看触发 K 线 → 探索市场与筹码连续响应 → 查重与跨日联动 → 沉淀新规则
            </span>
          </div>
          <div className="rw-controls">
            <label>
              样本池{" "}
              <select
                className="rw-select"
                value={sampleTier}
                onChange={(e) => setSampleTier(e.target.value as "fast" | "std" | "full")}
              >
                <option value="fast">极速试跑 (128股)</option>
                <option value="std">标准验收 (512股)</option>
                <option value="full">全市场</option>
              </select>
            </label>
            <button type="button" className="rw-btn" onClick={() => setDrawerOpen((v) => !v)}>
              ⚙ 客制化口径 / 分期
            </button>
          </div>
        </div>

        {drawerOpen ? (
          <div className="rw-drawer">
            <div className="rw-drawer-box">
              <strong>评价目标与基准</strong>
              <div className="rw-grid-2">
                <label className="rw-field-label">
                  未来窗口 (日)
                  <input className="rw-input rw-mono" value={horizonDraft} onChange={(e) => setHorizonDraft(e.target.value)} />
                </label>
                <label className="rw-field-label">
                  大亏阈值 (%)
                  <input className="rw-input rw-mono" value={bigLossDraft} onChange={(e) => setBigLossDraft(e.target.value)} />
                </label>
                <label className="rw-field-label">
                  冲高观察窗 (日)
                  <input className="rw-input rw-mono" value={surgeWindowDraft} onChange={(e) => setSurgeWindowDraft(e.target.value)} />
                </label>
                <label className="rw-field-label">
                  4收盘冲高 (%)
                  <input className="rw-input rw-mono" value={surgePctDraft} onChange={(e) => setSurgePctDraft(e.target.value)} />
                </label>
              </div>
              <div className="rw-controls">
                <label>
                  <input type="checkbox" checked={continuousPush} onChange={(e) => setContinuousPush(e.target.checked)} /> 非主板连续推进
                </label>
                <select className="rw-select" value={benchmark} onChange={(e) => setBenchmark(e.target.value as "all" | "board_mv" | "abs")}>
                  <option value="all">相对同日全池</option>
                  <option value="board_mv">同板块组内</option>
                  <option value="abs">绝对收益</option>
                </select>
              </div>
            </div>

            <div className="rw-drawer-box">
              <div className="rw-topbar">
                <strong>自定义时间分期</strong>
                <button
                  type="button"
                  className="rw-btn"
                  onClick={() =>
                    setPeriods((prev) => [
                      ...prev,
                      { id: `p_${Date.now()}`, name: `自定义期${prev.length + 1}`, startDate: "20240101", endDate: "20261231" },
                    ])
                  }
                >
                  + 新增分期
                </button>
              </div>
              {periods.map((p, idx) => (
                <div key={p.id} className="rw-controls">
                  <input className="rw-input" style={{ width: 108 }} value={p.name} onChange={(e) => setPeriods((prev) => prev.map((it, i) => (i === idx ? { ...it, name: e.target.value } : it)))} />
                  <input className="rw-input rw-mono" style={{ width: 80 }} value={p.startDate} onChange={(e) => setPeriods((prev) => prev.map((it, i) => (i === idx ? { ...it, startDate: e.target.value } : it)))} />
                  <span>~</span>
                  <input className="rw-input rw-mono" style={{ width: 80 }} value={p.endDate} onChange={(e) => setPeriods((prev) => prev.map((it, i) => (i === idx ? { ...it, endDate: e.target.value } : it)))} />
                  {periods.length > 1 ? (
                    <button type="button" className="rw-btn" onClick={() => setPeriods((prev) => prev.filter((_, i) => i !== idx))}>✕</button>
                  ) : null}
                </div>
              ))}
            </div>
          </div>
        ) : null}
      </section>

      {error ? <div className="rw-error">{error}</div> : null}
      {notice ? <div className="rw-notice">{notice}</div> : null}

      <div className="rw-main">
        {/* 左侧：从0新建猜想编辑器 + 实验栈 */}
        <aside className="rw-left">
          <section className="rw-card" style={{ display: "flex", flexDirection: "column", gap: 10 }}>
            <div className="rw-topbar">
              <h2 className="rw-section-title">从 0 编写机会猜想</h2>
              <div className="rw-controls">
                <button
                  type="button"
                  className="rw-btn"
                  onClick={() => {
                    setDraftName("");
                    setWhenExpr("");
                    setFieldsText("");
                    setPreRuleId("none");
                    setHoldRatioDraft("");
                  }}
                >
                  清空重来
                </button>
                <select
                  className="rw-select"
                  defaultValue=""
                  onChange={(e) => {
                    const found = meta?.rules.find((r) => r.id === e.target.value);
                    if (found) {
                      setDraftName(`${found.name}_新研`);
                      setWhenExpr(found.when);
                      setFieldsText(Object.entries(found.fields).map(([k, v]) => `${k} = ${v}`).join("\n"));
                    }
                    e.target.value = "";
                  }}
                >
                  <option value="">可选：复制已有规则起步…</option>
                  {(meta?.rules ?? []).map((r) => (
                    <option key={r.id} value={r.id}>{r.name}</option>
                  ))}
                </select>
              </div>
            </div>

            <div className="rw-grid-2">
              <label className="rw-field-label">
                猜想 / 新规则名
                <input className="rw-input" placeholder="如：缩量回踩承接" value={draftName} onChange={(e) => setDraftName(e.target.value)} />
              </label>
              <label className="rw-field-label">
                场景标签
                <select className="rw-select" value={draftTag} onChange={(e) => setDraftTag(e.target.value)}>
                  <option value="抄底">抄底</option>
                  <option value="追涨">追涨</option>
                  <option value="高位博弈">高位博弈</option>
                </select>
              </label>
            </div>

            <label className="rw-field-label">
              第一步：写裸骨架表达式 when（支持行情/指标/CYQ_Q,G,U/MKT_*，Ctrl+Enter 试跑）
              <textarea
                className="rw-textarea"
                rows={5}
                placeholder="例如：MA(TOR, 5) <= REF(MA(TOR, 60), 5) * 0.70 AND C > MA(C, 20)"
                value={whenExpr}
                onChange={(e) => setWhenExpr(e.target.value)}
              />
            </label>

            <label className="rw-field-label">
              第二步（可选）：加推进分 [rule.fields]（每行 key = expr，如 progress = ...）
              <textarea
                className="rw-textarea"
                rows={3}
                placeholder="留空只测裸骨架；发现有效单因子后再写 ind_progress / mkt_coef / progress"
                value={fieldsText}
                onChange={(e) => setFieldsText(e.target.value)}
              />
            </label>

            <div className="rw-drawer-box">
              <strong>第三步（可选）：叠加前置跨日接力 A → 本猜想</strong>
              <div className="rw-grid-2">
                <label className="rw-field-label">
                  前置规则 A
                  <select className="rw-select" value={preRuleId} onChange={(e) => setPreRuleId(e.target.value)}>
                    <option value="none">不叠加</option>
                    {(meta?.rules ?? []).map((r) => (
                      <option key={r.id} value={r.id}>{r.name}</option>
                    ))}
                  </select>
                </label>
                <label className="rw-field-label">
                  窗口(日) / 守位比
                  <div className="rw-controls">
                    <input className="rw-input rw-mono" style={{ width: 52 }} value={preWindowDraft} onChange={(e) => setPreWindowDraft(e.target.value)} />
                    <input className="rw-input rw-mono" style={{ width: 64 }} placeholder="0.97" value={holdRatioDraft} onChange={(e) => setHoldRatioDraft(e.target.value)} />
                  </div>
                </label>
              </div>
              <label style={{ fontSize: 12 }}>
                <input type="checkbox" checked={firstOnly} onChange={(e) => setFirstOnly(e.target.checked)} /> 仅首次触发 (streak=1)
              </label>
            </div>

            <div className="rw-controls">
              <button type="button" className="rw-btn rw-btn-primary" style={{ flex: 1 }} disabled={running} onClick={() => void handleRun()}>
                {running ? "正在试跑…" : "▶ 试跑并看反馈 (Ctrl+Enter)"}
              </button>
              <button type="button" className="rw-btn" onClick={() => void handleSaveAsNewRule()}>
                另存为新规则
              </button>
            </div>
          </section>

          <section className="rw-card">
            <div className="rw-section-head">
              <h3 className="rw-section-title">迭代历史栈</h3>
              <span className="rw-mono rw-muted">基线: {baselineRun ? `v${baselineRun.id}` : "--"}</span>
            </div>
            <div className="rw-history-list">
              {history.length === 0 ? (
                <div className="rw-muted" style={{ fontSize: 12 }}>写完裸表达式点试跑，后续每次改法自动与基线做 Δ Diff</div>
              ) : (
                history.map((item) => (
                  <div
                    key={item.id}
                    className={`rw-history-item ${item.id === activeRun?.id ? "active" : ""}`}
                    onClick={() => setActiveRunId(item.id)}
                  >
                    <div className="rw-topbar">
                      <strong>{item.label}</strong>
                      {item.id === baselineRun?.id ? (
                        <span className="rw-badge rw-badge-ok">基线</span>
                      ) : (
                        <button type="button" className="rw-btn" onClick={(e) => { e.stopPropagation(); setBaselineRunId(item.id); }}>
                          设基线
                        </button>
                      )}
                    </div>
                    <div className="rw-topbar rw-muted" style={{ marginTop: 4 }}>
                      <span style={{ overflow: "hidden", textOverflow: "ellipsis", maxWidth: 160 }}>{item.note}</span>
                      <span className="rw-mono">{fmtPct(item.result.overallMeanRet)} · 日均{item.result.avgDailyHits.toFixed(1)}</span>
                    </div>
                  </div>
                ))
              )}
            </div>
          </section>
        </aside>

        {/* 右侧：反馈 + 市场×筹码连续探索 + 查重 + 跨日 */}
        <main className="rw-right">
          <section className="rw-kpi-strip">
            <div className="rw-kpi">
              <span className="rw-kpi-label">命中数 / 日均</span>
              <span className="rw-kpi-val">
                {activeRes ? `${activeRes.totalHits.toLocaleString()} / ${activeRes.avgDailyHits.toFixed(1)}` : "--"}
              </span>
              <span className="rw-kpi-sub rw-muted">
                {activeRes && baseRes ? `换入+${activeRes.swapInCount} / 换出-${activeRes.swapOutCount}` : "等待试跑"}
              </span>
            </div>
            <div className="rw-kpi">
              <span className="rw-kpi-label">全期平均超额</span>
              <span className="rw-kpi-val">{fmtPct(activeRes?.overallMeanRet)}</span>
              <span className="rw-kpi-sub">{renderDelta(activeRes?.overallMeanRet, baseRes?.overallMeanRet, "%")}</span>
            </div>
            <div className="rw-kpi">
              <span className="rw-kpi-label">冲高超额 (pp)</span>
              <span className="rw-kpi-val">{fmtPct(activeRes?.overallSurgePp, 2, "pp")}</span>
              <span className="rw-kpi-sub">{renderDelta(activeRes?.overallSurgePp, baseRes?.overallSurgePp, "pp")}</span>
            </div>
            <div className="rw-kpi">
              <span className="rw-kpi-label">大亏率</span>
              <span className="rw-kpi-val">{fmtPlain(activeRes?.overallBigLossRate, 1, "%")}</span>
              <span className="rw-kpi-sub">{renderDelta(activeRes?.overallBigLossRate, baseRes?.overallBigLossRate, "%", true)}</span>
            </div>
            <div className="rw-kpi">
              <span className="rw-kpi-label">正季度稳定性</span>
              <span className="rw-kpi-val">{activeRes ? `${activeRes.quarterPos}/${activeRes.quarterTotal}` : "--"}</span>
              <span className="rw-kpi-sub rw-muted">{horizonDraft}日口径</span>
            </div>
          </section>

          <section className="rw-card">
            <div className="rw-section-head">
              <h3 className="rw-section-title">分期 / 板块 / 市值分拆</h3>
              <div className="rw-seg">
                <button type="button" className={`rw-seg-btn ${splitTab === "period" ? "active" : ""}`} onClick={() => setSplitTab("period")}>自定义分期</button>
                <button type="button" className={`rw-seg-btn ${splitTab === "board" ? "active" : ""}`} onClick={() => setSplitTab("board")}>主板 vs 宽幅</button>
                <button type="button" className={`rw-seg-btn ${splitTab === "mv" ? "active" : ""}`} onClick={() => setSplitTab("mv")}>小/中/大市值</button>
              </div>
            </div>
            <div className="rw-table-wrap">
              <table className="rw-table">
                <thead>
                  <tr>
                    <th>维度</th><th>样本数</th><th>超额收益 (Δ)</th><th>冲高超额 (Δ)</th><th>大亏率</th><th>正季比</th><th>Q4−Q1</th>
                  </tr>
                </thead>
                <tbody>
                  {splitRows.map((row, idx) => (
                    <tr key={row.label}>
                      <td>{row.label}</td>
                      <td className="rw-mono">{row.count.toLocaleString()}</td>
                      <td className="rw-mono">{fmtPct(row.meanRet)}{renderDelta(row.meanRet, baseSplitRows[idx]?.meanRet, "%")}</td>
                      <td className="rw-mono">{fmtPct(row.surgePp, 2, "pp")}{renderDelta(row.surgePp, baseSplitRows[idx]?.surgePp, "pp")}</td>
                      <td className="rw-mono">{fmtPlain(row.bigLossRate, 1, "%")}</td>
                      <td className="rw-mono">{row.quarterPos}/{row.quarterTotal}</td>
                      <td className="rw-mono">{fmtPct(row.q4MinusQ1)}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          </section>

          <div className="rw-charts-row">
            <section className="rw-card">
              <div className="rw-section-head">
                <h3 className="rw-section-title">筹码 / 市场一维连续响应</h3>
                <div className="rw-controls">
                  <select className="rw-select" value={axis1dX} onChange={(e) => setAxis1dX(e.target.value)}>
                    {axisOptions.map((o) => <option key={o} value={o}>X: {o}</option>)}
                  </select>
                  <select className="rw-select" value={axis1dY} onChange={(e) => setAxis1dY(e.target.value as "res" | "surge" | "loss")}>
                    <option value="res">超额(%)</option>
                    <option value="surge">冲高(pp)</option>
                    <option value="loss">大亏率(%)</option>
                  </select>
                  <button type="button" className="rw-btn" disabled={running} onClick={() => void handleRun()}>重绘</button>
                </div>
              </div>
              <Response1DCanvas data={activeRes?.response1d} />
            </section>

            <section className="rw-card">
              <div className="rw-section-head">
                <h3 className="rw-section-title">市场 × 筹码二维热力图（点击下钻）</h3>
                <div className="rw-controls">
                  <select className="rw-select" value={axis2dY} onChange={(e) => setAxis2dY(e.target.value)}>
                    {axisOptions.map((o) => <option key={o} value={o}>行: {o}</option>)}
                  </select>
                  <select className="rw-select" value={axis2dX} onChange={(e) => setAxis2dX(e.target.value)}>
                    {axisOptions.map((o) => <option key={o} value={o}>列: {o}</option>)}
                  </select>
                  <select className="rw-select" value={heatMetric} onChange={(e) => setHeatMetric(e.target.value as "min" | "mean" | "surge" | "count")}>
                    <option value="min">全期最弱</option>
                    <option value="mean">均值</option>
                    <option value="surge">冲高</option>
                    <option value="count">样本数</option>
                  </select>
                </div>
              </div>
              <Heatmap2DTable
                data={activeRes?.heatmap2d}
                metric={heatMetric}
                selectedCell={drillCell}
                onSelectCell={(k) => {
                  setDrillCell(k);
                  void handleRun(k);
                }}
              />
            </section>
          </div>

          {/* 单因子扫描 & 与现有策略库查重 */}
          <div className="rw-charts-row">
            <section className="rw-card">
              <div className="rw-section-head">
                <h3 className="rw-section-title">单因子分期同向扫描（找可入 progress 的因子）</h3>
              </div>
              <div className="rw-table-wrap">
                <table className="rw-table">
                  <thead>
                    <tr>
                      <th>因子</th>
                      {periods.map((p) => <th key={p.id}>{p.name}</th>)}
                      <th>判定</th>
                    </tr>
                  </thead>
                  <tbody>
                    {(activeRes?.factorScan ?? []).map((f) => (
                      <tr key={f.factorKey}>
                        <td className="rw-mono">{f.factorKey}</td>
                        {f.periodQ4MinusQ1.map((v, i) => (
                          <td key={i} className={`rw-mono ${v != null && v > 0 ? "rw-pos" : v != null && v < 0 ? "rw-neg" : ""}`}>{fmtPct(v)}</td>
                        ))}
                        <td><span className={`rw-badge ${f.sameSignAllPeriods ? "rw-badge-ok" : ""}`}>{f.direction}</span></td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            </section>

            <section className="rw-card">
              <div className="rw-section-head">
                <h3 className="rw-section-title">与现有策略库重叠查重（同日 / ±3日）</h3>
              </div>
              <div className="rw-table-wrap">
                <table className="rw-table">
                  <thead>
                    <tr><th>已有规则</th><th>同日重合</th><th>±3日覆盖</th><th>重合条数</th></tr>
                  </thead>
                  <tbody>
                    {(activeRes?.overlapRows ?? []).length === 0 ? (
                      <tr><td colSpan={4} className="rw-muted">试跑后自动计算与现生产规则的重叠度</td></tr>
                    ) : (
                      activeRes?.overlapRows.map((o) => (
                        <tr key={o.ruleId}>
                          <td>{o.ruleName}</td>
                          <td className="rw-mono">{o.sameDayOverlapPct.toFixed(1)}%</td>
                          <td className="rw-mono">{o.window3CoverPct.toFixed(1)}%</td>
                          <td className="rw-mono">{o.overlapCount}</td>
                        </tr>
                      ))
                    )}
                  </tbody>
                </table>
              </div>
            </section>
          </div>

          <section className="rw-card">
            <div className="rw-section-head">
              <h3 className="rw-section-title">全库跨日接力扫描（A → B）</h3>
              <div className="rw-controls">
                <select className="rw-select" value={crossWindow} onChange={(e) => setCrossWindow(Number(e.target.value))}>
                  <option value={0}>t=0 同日</option>
                  <option value={5}>1~5日</option>
                  <option value={10}>1~10日</option>
                  <option value={15}>1~15日</option>
                </select>
                <label><input type="checkbox" checked={crossHold} onChange={(e) => setCrossHold(e.target.checked)} /> 守位0.97</label>
                <button type="button" className="rw-btn" disabled={crossLoading} onClick={() => void handleRunCrossDay()}>
                  {crossLoading ? "扫描中…" : "扫描接力链"}
                </button>
              </div>
            </div>
            {crossRows.length > 0 ? (
              <div className="rw-table-wrap">
                <table className="rw-table">
                  <thead><tr><th>链条</th><th>样本数</th><th>各期超额</th><th>胜 max(A,B)</th><th>大亏率</th></tr></thead>
                  <tbody>
                    {crossRows.map((c) => (
                      <tr key={`${c.preRuleId}_${c.targetRuleId}`}>
                        <td>{c.isTrueGain ? <span className="rw-badge rw-badge-ok" style={{ marginRight: 6 }}>1+1&gt;1</span> : null}{c.preRuleName} → {c.targetRuleName}</td>
                        <td className="rw-mono">{c.count}</td>
                        <td className="rw-mono">{c.periodRes.map((v) => fmtPct(v)).join(" / ")}</td>
                        <td className="rw-mono">{fmtPct(c.liftVsMax)}</td>
                        <td className="rw-mono">{fmtPlain(c.bigLossRate, 1, "%")}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            ) : null}
          </section>
        </main>
      </div>

      {/* 底部：触发样本看 K 线（换入/换出/下钻） */}
      <section className="rw-card">
        <div className="rw-section-head">
          <div className="rw-title-group">
            <h3 className="rw-section-title">触发样本核对 &amp; K 线复盘（先看点位对不对）</h3>
            <div className="rw-seg">
              <button type="button" className={`rw-seg-btn ${samplePool === "swap_in" ? "active" : ""}`} onClick={() => setSamplePool("swap_in")}>新增(换入)</button>
              <button type="button" className={`rw-seg-btn ${samplePool === "swap_out" ? "active" : ""}`} onClick={() => setSamplePool("swap_out")}>剔除(换出)</button>
              <button type="button" className={`rw-seg-btn ${samplePool === "common" ? "active" : ""}`} onClick={() => setSamplePool("common")}>共同触发</button>
              <button type="button" className={`rw-seg-btn ${samplePool === "drill" ? "active" : ""}`} onClick={() => setSamplePool("drill")}>热力图下钻</button>
            </div>
          </div>
          <div className="rw-controls">
            <button type="button" className={`rw-btn ${sampleFilter === "all" ? "rw-btn-primary" : ""}`} onClick={() => setSampleFilter("all")}>全部</button>
            <button type="button" className={`rw-btn ${sampleFilter === "pos" ? "rw-btn-primary" : ""}`} onClick={() => setSampleFilter("pos")}>正例(≥+5%)</button>
            <button type="button" className={`rw-btn ${sampleFilter === "neg" ? "rw-btn-primary" : ""}`} onClick={() => setSampleFilter("neg")}>大亏反例</button>
            <select className="rw-select" value={klinePreBars} onChange={(e) => setKlinePreBars(Number(e.target.value))}>
              <option value={30}>前30根</option>
              <option value={50}>前50根</option>
              <option value={70}>前70根</option>
            </select>
            <label><input type="checkbox" checked={klineShowMac} onChange={(e) => setKlineShowMac(e.target.checked)} /> CYQ_MAC</label>
          </div>
        </div>
        <div className="rw-samples-grid">
          <div className="rw-sample-list">
            {filteredSamples.map((s) => (
              <div key={`${s.poolTag}_${s.key}`} className={`rw-sample-item ${selectedSample?.key === s.key ? "active" : ""}`} onClick={() => setSelectedSampleKey(s.key)}>
                <div className="rw-topbar">
                  <span><strong>{s.name || s.tsCode}</strong> <span className="rw-mono rw-muted">{s.tsCode} {s.tradeDate}</span></span>
                  <span className={`rw-mono ${(s.fwdRet ?? 0) >= 0 ? "rw-pos" : "rw-neg"}`} style={{ fontWeight: 700 }}>{fmtPct(s.fwdRet, 1)}</span>
                </div>
                <div className="rw-topbar rw-muted" style={{ marginTop: 4 }}>
                  <span className="rw-mono">Q:{fmtPlain(s.cyqQ, 1)} G:{fmtPct(s.cyqG, 1)} U:{fmtPlain(s.cyqU, 1)}</span>
                  <span>{s.recentRules.join(", ") || "无近期前置"}</span>
                </div>
              </div>
            ))}
          </div>
          <div className="rw-kline-box">
            {selectedSample ? (
              <>
                <div className="rw-topbar">
                  <div className="rw-controls">
                    <strong>{klineData?.name || selectedSample.name} ({selectedSample.tsCode})</strong>
                    <span className="rw-badge rw-mono">触发日 {selectedSample.tradeDate}</span>
                    <span className={`rw-mono ${(selectedSample.fwdRet ?? 0) >= 0 ? "rw-pos" : "rw-neg"}`} style={{ fontWeight: 700 }}>超额 {fmtPct(selectedSample.fwdRet, 1)}</span>
                  </div>
                  <DetailsLink tsCode={selectedSample.tsCode} tradeDate={selectedSample.tradeDate} sourcePath={sourcePath} className="rw-btn">
                    完整详情图 ↗
                  </DetailsLink>
                </div>
                {klineLoading ? <div className="rw-muted" style={{ padding: 20 }}>加载K线…</div> : <SampleKlineCanvas bars={klineData?.bars ?? []} triggerIndex={klineData?.triggerIndex} showMac={klineShowMac} />}
              </>
            ) : (
              <div className="rw-muted" style={{ padding: 20 }}>试跑后点选左侧样本看触发前后 K 线</div>
            )}
          </div>
        </div>
      </section>
    </div>
  );
}
