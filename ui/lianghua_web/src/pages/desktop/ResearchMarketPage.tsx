import { useCallback, useEffect, useState } from "react";
import { ensureManagedSourcePath } from "../../apis/managedSource";
import {
  getResearchInitMeta,
  runMarketExprStudy,
  type MarketDateSampleRow,
  type MarketExprStudyResult,
  type ResearchInitMeta,
  type ResearchPeriod,
} from "../../apis/research";
import {
  readJsonStorage,
  readStoredSourcePath,
  writeJsonStorage,
} from "../../shared/storage";
import { MarketTimelineCanvas, fmtPct, fmtPlain } from "./components/ResearchCharts";
import "./css/ResearchWorkbenchPage.css";

const MARKET_DRAFT_KEY = "lh_research_market_draft_v1";

const BENCHMARK_OPTIONS = [
  { code: "ALL_EQ", label: "全市场等权净值" },
  { code: "SMALL_LARGE", label: "小盘(红) vs 大盘(绿) 双净值" },
  { code: "000001.SH", label: "上证指数 K线" },
  { code: "399300.SZ", label: "沪深300 K线" },
  { code: "000852.SH", label: "中证1000 K线" },
  { code: "399006.SZ", label: "创业板指 K线" },
  { code: "399905.SZ", label: "中证500 K线" },
];

const DEFAULT_PERIODS: ResearchPeriod[] = [
  { id: "p1", name: "1期(2011-2018)", startDate: "20110101", endDate: "20181231" },
  { id: "p2", name: "2期(2019-2022)", startDate: "20190101", endDate: "20221231" },
  { id: "p3", name: "3期(2023-今)", startDate: "20230101", endDate: "20991231" },
];

export default function ResearchMarketPage() {
  const savedDraft = readJsonStorage<{
    expr?: string;
    conditionExpr?: string;
    benchmarkCode?: string;
    rangeStart?: string;
  }>(window.localStorage, MARKET_DRAFT_KEY);

  const [sourcePath, setSourcePath] = useState(() => readStoredSourcePath());
  const [meta, setMeta] = useState<ResearchInitMeta | null>(null);
  const [expr, setExpr] = useState(savedDraft?.expr ?? "MKT_ALL_RET20");
  const [conditionExpr, setConditionExpr] = useState(
    savedDraft?.conditionExpr ?? "MKT_ALL_DD20 < 12 AND MKT_D10 > 0.05",
  );
  const [benchmarkCode, setBenchmarkCode] = useState(savedDraft?.benchmarkCode ?? "000001.SH");
  const [rangeStart, setRangeStart] = useState(savedDraft?.rangeStart ?? "20240101");
  const [bins, setBins] = useState(6);
  const [periods, setPeriods] = useState<ResearchPeriod[]>(DEFAULT_PERIODS);
  const [dateTab, setDateTab] = useState<"recent" | "top" | "bottom">("recent");
  const [running, setRunning] = useState(false);
  const [error, setError] = useState("");
  const [result, setResult] = useState<MarketExprStudyResult | null>(null);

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
        if (!cancelled) setError(`读取市场指标清单失败: ${String(err)}`);
      });
    return () => {
      cancelled = true;
    };
  }, [sourcePath]);

  useEffect(() => {
    writeJsonStorage(window.localStorage, MARKET_DRAFT_KEY, {
      expr,
      conditionExpr,
      benchmarkCode,
      rangeStart,
    });
  }, [expr, conditionExpr, benchmarkCode, rangeStart]);

  const handleRun = useCallback(async () => {
    const sp = sourcePath.trim();
    if (!sp) {
      setError("请先配置数据目录");
      return;
    }
    if (!expr.trim()) {
      setError("请输入市场数值或布尔表达式（可点击下方 MKT_* 字段快速插入）");
      return;
    }
    setRunning(true);
    setError("");
    try {
      const res = await runMarketExprStudy({
        sourcePath: sp,
        expr,
        conditionExpr: conditionExpr.trim() || null,
        benchmarkCode,
        startDate: rangeStart.trim() || null,
        endDate: null,
        bins,
        periods,
      });
      setResult(res);
    } catch (err) {
      setError(`运行市场研究失败: ${String(err)}`);
    } finally {
      setRunning(false);
    }
  }, [sourcePath, expr, conditionExpr, benchmarkCode, rangeStart, bins, periods]);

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

  const dateRows: MarketDateSampleRow[] =
    dateTab === "top"
      ? (result?.topDates ?? [])
      : dateTab === "bottom"
        ? (result?.bottomDates ?? [])
        : (result?.recentMatchedDates ?? []);

  return (
    <div className="rw-page">
      <section className="rw-card">
        <div className="rw-topbar">
          <div className="rw-title-group">
            <h1 className="rw-title">独立市场研究</h1>
            <span className="rw-muted" style={{ fontSize: 12 }}>
              从 0 构造任意市场读数 / 派生表达式 → 分布与自相关衰减 → 未来 5/10/15 日全市场条件分布 → 行情日期反查
            </span>
          </div>
          {result ? <span className="rw-badge rw-mono">{(result.elapsedMs / 1000).toFixed(2)}s</span> : null}
        </div>
      </section>

      {error ? <div className="rw-error">{error}</div> : null}

      <div className="rw-main">
        {/* 左侧：从 0 构造市场表达式 + 指标插入面板 */}
        <aside className="rw-left">
          <section className="rw-card" style={{ display: "flex", flexDirection: "column", gap: 10 }}>
            <div className="rw-topbar">
              <h2 className="rw-section-title">市场表达式构造</h2>
              <button
                type="button"
                className="rw-btn"
                onClick={() => {
                  setExpr("");
                  setConditionExpr("");
                }}
              >
                清空
              </button>
            </div>

            <label className="rw-field-label">
              主研究表达式（数值或布尔，支持 REF/MA/STD/四则运算，Ctrl+Enter 运行）
              <textarea
                className="rw-textarea"
                rows={4}
                placeholder="例如：MKT_ALL_RET10 - REF(MKT_ALL_RET10, 5) 或 MKT_ALL_DD20"
                value={expr}
                onChange={(e) => setExpr(e.target.value)}
              />
            </label>

            <label className="rw-field-label">
              条件高亮表达式（可选，用于时间轴高亮与命中日单独统计）
              <textarea
                className="rw-textarea"
                rows={2}
                placeholder="例如：MKT_ALL_DD20 < 12 AND MKT_D10 > 0.05（留空则高亮主表达式 > 0）"
                value={conditionExpr}
                onChange={(e) => setConditionExpr(e.target.value)}
              />
            </label>

            <div className="rw-controls">
              <label>
                连续分箱数{" "}
                <select className="rw-select" value={bins} onChange={(e) => setBins(Number(e.target.value))}>
                  <option value={4}>4分位</option>
                  <option value={5}>5分位</option>
                  <option value={6}>6分位</option>
                  <option value={8}>8分位</option>
                </select>
              </label>
              <button
                type="button"
                className="rw-btn rw-btn-primary"
                style={{ flex: 1 }}
                disabled={running}
                onClick={() => void handleRun()}
              >
                {running ? "计算中…" : "▶ 运行市场研究 (Ctrl+Enter)"}
              </button>
            </div>
          </section>

          <section className="rw-card">
            <div className="rw-section-head">
              <h3 className="rw-section-title">可用市场指标（点击插入）</h3>
              <span className="rw-muted rw-mono">{meta?.marketIndicators.length ?? 0} 项</span>
            </div>
            <div style={{ display: "flex", flexWrap: "wrap", gap: 6, maxHeight: 280, overflowY: "auto" }}>
              {(meta?.marketIndicators ?? []).map((ind) => (
                <button
                  key={ind}
                  type="button"
                  className="rw-btn rw-mono"
                  style={{ fontSize: 11, padding: "3px 6px" }}
                  onClick={() => setExpr((prev) => (prev ? `${prev} ${ind}` : ind))}
                >
                  {ind}
                </button>
              ))}
            </div>
          </section>
        </aside>

        {/* 右侧：分布/自相关 + 走势 + 分箱条件分布 + 历史日期反查 */}
        <main className="rw-right">
          <section className="rw-kpi-strip">
            <div className="rw-kpi">
              <span className="rw-kpi-label">有效 / 命中交易日</span>
              <span className="rw-kpi-val">
                {result ? `${result.summary.validDays} / ${result.summary.matchedDays}` : "--"}
              </span>
              <span className="rw-kpi-sub rw-muted">总日历 {result?.summary.totalDays ?? "--"}</span>
            </div>
            <div className="rw-kpi">
              <span className="rw-kpi-label">均值 / 标准差</span>
              <span className="rw-kpi-val">
                {result ? `${fmtPlain(result.summary.mean, 2)} / ${fmtPlain(result.summary.std, 2)}` : "--"}
              </span>
              <span className="rw-kpi-sub rw-muted">中位 {fmtPlain(result?.summary.p50, 2)}</span>
            </div>
            <div className="rw-kpi">
              <span className="rw-kpi-label">P10 ~ P90 分位</span>
              <span className="rw-kpi-val">
                {result ? `${fmtPlain(result.summary.p10, 2)} ~ ${fmtPlain(result.summary.p90, 2)}` : "--"}
              </span>
              <span className="rw-kpi-sub rw-muted">
                极值 {fmtPlain(result?.summary.min, 1)}..{fmtPlain(result?.summary.max, 1)}
              </span>
            </div>
            <div className="rw-kpi">
              <span className="rw-kpi-label">自相关 (1/5/10/20日)</span>
              <span className="rw-kpi-val" style={{ fontSize: 13 }}>
                {result
                  ? `${fmtPlain(result.summary.autocorr1, 2)} / ${fmtPlain(result.summary.autocorr5, 2)} / ${fmtPlain(result.summary.autocorr10, 2)} / ${fmtPlain(result.summary.autocorr20, 2)}`
                  : "--"}
              </span>
              <span className="rw-kpi-sub rw-muted">观察状态持续性与衰减</span>
            </div>
          </section>

          <section className="rw-card">
            <div className="rw-section-head">
              <h3 className="rw-section-title">指数 / 全市场等权净值 对照图（上下双图日期严格对齐）</h3>
              <div className="rw-controls">
                <label>
                  对照基准{" "}
                  <select
                    className="rw-select"
                    value={benchmarkCode}
                    onChange={(e) => setBenchmarkCode(e.target.value)}
                  >
                    {BENCHMARK_OPTIONS.map((opt) => (
                      <option key={opt.code} value={opt.code}>
                        {opt.label}
                      </option>
                    ))}
                  </select>
                </label>
                <label>
                  起始日{" "}
                  <select
                    className="rw-select"
                    value={rangeStart}
                    onChange={(e) => setRangeStart(e.target.value)}
                  >
                    <option value="20250101">2025年至今</option>
                    <option value="20240101">2024年至今</option>
                    <option value="20210101">2021年至今 (近5年)</option>
                    <option value="20150101">2015年至今</option>
                    <option value="">全部历史</option>
                  </select>
                </label>
                <button type="button" className="rw-btn" disabled={running} onClick={() => void handleRun()}>
                  刷新对照图
                </button>
              </div>
            </div>
            {result?.timeline.length ? (
              <MarketTimelineCanvas
                points={result.timeline}
                benchmarkLabel={
                  BENCHMARK_OPTIONS.find((b) => b.code === benchmarkCode)?.label ?? benchmarkCode
                }
                benchMode={
                  benchmarkCode === "ALL_EQ"
                    ? "all_eq"
                    : benchmarkCode === "SMALL_LARGE"
                      ? "small_large"
                      : "index"
                }
              />
            ) : (
              <div className="rw-muted" style={{ fontSize: 12 }}>
                点击「运行市场研究」后，上方展示真实指数 K 线（或全市场等权净值），下方同步对齐你的市场表达式读数，悬停可逐日核对。
              </div>
            )}
          </section>

          {/* 新增：完整收益与风险分布统计 + 同期市场整体四轴画像 */}
          <section className="rw-card">
            <div className="rw-section-head">
              <h3 className="rw-section-title">完整收益与风险分布统计（命中日 vs 全历史基准）</h3>
            </div>
            <div className="rw-table-wrap">
              <table className="rw-table">
                <thead>
                  <tr>
                    <th>持有窗口</th>
                    <th>命中均值 (全历史)</th>
                    <th>命中中位数</th>
                    <th>命中胜率 (全历史)</th>
                    <th>P10 下尾风险</th>
                    <th>P90 上尾收益</th>
                  </tr>
                </thead>
                <tbody>
                  {(result?.returnStats ?? []).map((rs) => (
                    <tr key={rs.horizonLabel}>
                      <td>{rs.horizonLabel}</td>
                      <td className="rw-mono">
                        {fmtPct(rs.matchedMean)}{" "}
                        <span className="rw-muted">({fmtPct(rs.allMean)})</span>
                      </td>
                      <td className="rw-mono">{fmtPct(rs.matchedMedian)}</td>
                      <td className="rw-mono">
                        {fmtPlain(rs.matchedWinRate, 1, "%")}{" "}
                        <span className="rw-muted">({fmtPlain(rs.allWinRate, 1, "%")})</span>
                      </td>
                      <td className="rw-mono rw-neg">{fmtPct(rs.matchedP10)}</td>
                      <td className="rw-mono rw-pos">{fmtPct(rs.matchedP90)}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          </section>

          <section className="rw-card">
            <div className="rw-section-head">
              <h3 className="rw-section-title">同期市场整体四轴结构信息（命中日盘面画像 vs 全历史）</h3>
            </div>
            <div className="rw-table-wrap">
              <table className="rw-table">
                <thead>
                  <tr>
                    <th>主轴</th>
                    <th>市场整体指标</th>
                    <th>命中日均值</th>
                    <th>命中日中位数</th>
                    <th>全历史均值</th>
                    <th>全历史中位数</th>
                  </tr>
                </thead>
                <tbody>
                  {(result?.marketProfile ?? []).map((mp) => (
                    <tr key={mp.metricKey}>
                      <td className="rw-muted">{mp.axis}</td>
                      <td>
                        {mp.label} <span className="rw-mono rw-muted">({mp.metricKey})</span>
                      </td>
                      <td className="rw-mono">{fmtPlain(mp.matchedMean, 2, mp.unit)}</td>
                      <td className="rw-mono">{fmtPlain(mp.matchedMedian, 2, mp.unit)}</td>
                      <td className="rw-mono rw-muted">{fmtPlain(mp.allMean, 2, mp.unit)}</td>
                      <td className="rw-mono rw-muted">{fmtPlain(mp.allMedian, 2, mp.unit)}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          </section>

          <section className="rw-card">
            <div className="rw-section-head">
              <h3 className="rw-section-title">连续分箱 → 未来 5 / 10 / 15 日全市场表现分布</h3>
            </div>
            <div className="rw-table-wrap">
              <table className="rw-table">
                <thead>
                  <tr>
                    <th>表达式分箱</th>
                    <th>交易日数</th>
                    <th>未来5日均收益</th>
                    <th>未来10日均收益</th>
                    <th>未来15日均收益</th>
                    <th>10日冲高率</th>
                    {periods.map((p) => <th key={p.id}>{p.name} (10日)</th>)}
                  </tr>
                </thead>
                <tbody>
                  {result?.conditionSummary ? (
                    <tr style={{ fontWeight: 700 }}>
                      <td>★ {result.conditionSummary.binLabel}</td>
                      <td className="rw-mono">{result.conditionSummary.days}</td>
                      <td className="rw-mono">{fmtPct(result.conditionSummary.fwd5Ret)}</td>
                      <td className="rw-mono">{fmtPct(result.conditionSummary.fwd10Ret)}</td>
                      <td className="rw-mono">{fmtPct(result.conditionSummary.fwd15Ret)}</td>
                      <td className="rw-mono">{fmtPlain(result.conditionSummary.fwd10Surge, 2, "%")}</td>
                      {result.conditionSummary.periodFwd10.map((v, i) => (
                        <td key={i} className="rw-mono">{fmtPct(v)}</td>
                      ))}
                    </tr>
                  ) : null}
                  {(result?.bins ?? []).map((b) => (
                    <tr key={b.binLabel}>
                      <td className="rw-mono">{b.binLabel}</td>
                      <td className="rw-mono">{b.days}</td>
                      <td className="rw-mono">{fmtPct(b.fwd5Ret)}</td>
                      <td className="rw-mono">{fmtPct(b.fwd10Ret)}</td>
                      <td className="rw-mono">{fmtPct(b.fwd15Ret)}</td>
                      <td className="rw-mono">{fmtPlain(b.fwd10Surge, 2, "%")}</td>
                      {b.periodFwd10.map((v, i) => (
                        <td key={i} className="rw-mono">{fmtPct(v)}</td>
                      ))}
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          </section>

          <section className="rw-card">
            <div className="rw-section-head">
              <h3 className="rw-section-title">历史行情日期反查</h3>
              <div className="rw-seg">
                <button type="button" className={`rw-seg-btn ${dateTab === "recent" ? "active" : ""}`} onClick={() => setDateTab("recent")}>近期命中日</button>
                <button type="button" className={`rw-seg-btn ${dateTab === "top" ? "active" : ""}`} onClick={() => setDateTab("top")}>最高值 Top20</button>
                <button type="button" className={`rw-seg-btn ${dateTab === "bottom" ? "active" : ""}`} onClick={() => setDateTab("bottom")}>最低值 Bottom20</button>
              </div>
            </div>
            <div className="rw-table-wrap">
              <table className="rw-table">
                <thead>
                  <tr>
                    <th>交易日</th>
                    <th>表达式读数</th>
                    <th>10日等权</th>
                    <th>10日上涨面</th>
                    <th>小−大盘10日</th>
                    <th>20日回撤</th>
                    <th>10日量能</th>
                    <th>未来5日</th>
                    <th>未来10日</th>
                    <th>未来15日</th>
                  </tr>
                </thead>
                <tbody>
                  {dateRows.map((d) => (
                    <tr key={d.tradeDate}>
                      <td className="rw-mono">{d.tradeDate}</td>
                      <td className="rw-mono">{fmtPlain(d.exprVal, 3)}</td>
                      <td className="rw-mono">{fmtPct(d.ret10)}</td>
                      <td className="rw-mono">{fmtPlain(d.upShare10, 1, "%")}</td>
                      <td className="rw-mono">{fmtPct(d.smallMinusLarge10)}</td>
                      <td className="rw-mono">{fmtPlain(d.dd20, 1, "%")}</td>
                      <td className="rw-mono">{fmtPlain(d.amtRel10, 2, "倍")}</td>
                      <td className="rw-mono">{fmtPct(d.fwd5Ret)}</td>
                      <td className="rw-mono">{fmtPct(d.fwd10Ret)}</td>
                      <td className="rw-mono">{fmtPct(d.fwd15Ret)}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          </section>
        </main>
      </div>
    </div>
  );
}
