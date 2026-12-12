import { useEffect, useRef, useState } from "react";
import type {
  Heatmap2DResult,
  MarketTimelinePoint,
  Response1DResult,
  SampleKlineBar,
} from "../../../apis/research";

export function fmtPct(v: number | null | undefined, digits = 2, suffix = "%") {
  if (v === null || v === undefined || !Number.isFinite(v)) return "--";
  return `${v > 0 ? "+" : ""}${v.toFixed(digits)}${suffix}`;
}

export function fmtPlain(v: number | null | undefined, digits = 2, suffix = "") {
  if (v === null || v === undefined || !Number.isFinite(v)) return "--";
  return `${v.toFixed(digits)}${suffix}`;
}

export function parseNumDraft(draft: string, fallback: number): number {
  const trimmed = draft.trim();
  if (!trimmed) return fallback;
  const n = Number(trimmed);
  return Number.isFinite(n) ? n : fallback;
}

export function parseOptionalNumDraft(draft: string): number | null {
  const trimmed = draft.trim();
  if (!trimmed) return null;
  const n = Number(trimmed);
  return Number.isFinite(n) ? n : null;
}

export function renderDelta(
  cur: number | null | undefined,
  base: number | null | undefined,
  suffix = "%",
  invertGood = false,
) {
  if (
    cur === null ||
    cur === undefined ||
    base === null ||
    base === undefined ||
    !Number.isFinite(cur) ||
    !Number.isFinite(base)
  ) {
    return null;
  }
  const d = cur - base;
  if (Math.abs(d) < 0.005) {
    return <span className="rw-muted rw-mono"> (0.00)</span>;
  }
  const good = invertGood ? d < 0 : d > 0;
  return (
    <span className={good ? "rw-pos rw-mono" : "rw-neg rw-mono"}>
      {" "}
      ({d > 0 ? "+" : ""}
      {d.toFixed(2)}
      {suffix})
    </span>
  );
}

export function Response1DCanvas({ data }: { data: Response1DResult | null | undefined }) {
  const ref = useRef<HTMLCanvasElement | null>(null);

  useEffect(() => {
    const canvas = ref.current;
    if (!canvas || !data || data.binLabels.length === 0) return;
    const w = Math.max(300, Math.floor(canvas.parentElement?.clientWidth || 420));
    const h = 210;
    const dpr = window.devicePixelRatio || 1;
    canvas.width = w * dpr;
    canvas.height = h * dpr;
    canvas.style.width = `${w}px`;
    canvas.style.height = `${h}px`;
    const ctx = canvas.getContext("2d");
    if (!ctx) return;
    ctx.scale(dpr, dpr);
    ctx.clearRect(0, 0, w, h);

    const vals = data.series.flatMap((s) => s.values.filter((v): v is number => v !== null));
    const minV = Math.min(0, ...(vals.length ? vals : [-1])) - 0.3;
    const maxV = Math.max(0.5, ...(vals.length ? vals : [1])) + 0.3;
    const pad = { l: 44, r: 12, t: 14, b: 28 };
    const plotW = w - pad.l - pad.r;
    const plotH = h - pad.t - pad.b;
    const n = data.binLabels.length;
    const xOf = (i: number) => pad.l + (n === 1 ? plotW / 2 : (i / (n - 1)) * plotW);
    const yOf = (v: number) => pad.t + plotH * (1 - (v - minV) / Math.max(0.001, maxV - minV));

    ctx.font = "11px ui-monospace, monospace";
    ctx.strokeStyle = "#cbd5e1";
    ctx.lineWidth = 1;
    for (let g = 0; g <= 4; g++) {
      const v = minV + ((maxV - minV) * g) / 4;
      const y = yOf(v);
      ctx.beginPath();
      ctx.setLineDash([3, 3]);
      ctx.moveTo(pad.l, y);
      ctx.lineTo(w - pad.r, y);
      ctx.stroke();
      ctx.setLineDash([]);
      ctx.fillStyle = "#64748b";
      ctx.textAlign = "right";
      ctx.fillText(v.toFixed(1), pad.l - 5, y + 4);
    }

    if (minV < 0 && maxV > 0) {
      const y0 = yOf(0);
      ctx.strokeStyle = "#94a3b8";
      ctx.beginPath();
      ctx.moveTo(pad.l, y0);
      ctx.lineTo(w - pad.r, y0);
      ctx.stroke();
    }

    ctx.fillStyle = "#64748b";
    ctx.textAlign = "center";
    data.binLabels.forEach((lb, i) => ctx.fillText(lb, xOf(i), h - 8));

    const palette = ["#2563eb", "#16a34a", "#ea580c", "#9333ea"];
    data.series.forEach((s, si) => {
      const color = palette[si % palette.length];
      ctx.strokeStyle = color;
      ctx.fillStyle = color;
      ctx.lineWidth = 2;
      ctx.beginPath();
      let started = false;
      s.values.forEach((v, i) => {
        if (v === null) {
          started = false;
          return;
        }
        const x = xOf(i);
        const y = yOf(v);
        if (!started) {
          ctx.moveTo(x, y);
          started = true;
        } else {
          ctx.lineTo(x, y);
        }
      });
      ctx.stroke();
      s.values.forEach((v, i) => {
        if (v === null) return;
        ctx.beginPath();
        ctx.arc(xOf(i), yOf(v), 3, 0, Math.PI * 2);
        ctx.fill();
      });
    });
  }, [data]);

  const palette = ["#2563eb", "#16a34a", "#ea580c", "#9333ea"];
  return (
    <div>
      <canvas ref={ref} height={210} style={{ width: "100%", display: "block" }} />
      {data && data.series.length > 0 ? (
        <div className="rw-controls rw-muted" style={{ marginTop: 4, fontSize: 11 }}>
          {data.series.map((s, idx) => (
            <span key={s.periodName} style={{ display: "inline-flex", alignItems: "center", gap: 4 }}>
              <span
                style={{
                  width: 10,
                  height: 3,
                  background: palette[idx % palette.length],
                  display: "inline-block",
                }}
              />
              {s.periodName}
            </span>
          ))}
        </div>
      ) : null}
    </div>
  );
}

export function Heatmap2DTable({
  data,
  metric,
  selectedCell,
  onSelectCell,
}: {
  data: Heatmap2DResult | null | undefined;
  metric: "min" | "mean" | "surge" | "count";
  selectedCell?: string | null;
  onSelectCell?: (cellKey: string) => void;
}) {
  if (!data || data.rowLabels.length === 0) {
    return (
      <div className="rw-muted" style={{ fontSize: 12 }}>
        运行后生成二维热力图
      </div>
    );
  }
  return (
    <div className="rw-table-wrap">
      <table className="rw-heat-table">
        <thead>
          <tr>
            <th className="rw-muted">
              {data.yKey} \ {data.xKey}
            </th>
            {data.colLabels.map((c) => (
              <th key={c} className="rw-muted">
                {c}
              </th>
            ))}
          </tr>
        </thead>
        <tbody>
          {data.rowLabels.map((rl, ri) => (
            <tr key={rl}>
              <td className="rw-muted rw-mono">{rl}</td>
              {data.colLabels.map((cl, ci) => {
                const cell = data.cells.find((x) => x.rowIdx === ri && x.colIdx === ci);
                const v =
                  metric === "count"
                    ? (cell?.count ?? 0)
                    : metric === "mean"
                      ? cell?.meanRet
                      : metric === "surge"
                        ? cell?.surgePp
                        : cell?.minPeriodRet;
                const bg =
                  metric === "count"
                    ? "rgba(37,99,235,0.10)"
                    : v != null && v > 0
                      ? `rgba(220,38,38,${Math.min(0.4, Math.abs(v) * 0.14)})`
                      : v != null && v < 0
                        ? `rgba(22,163,74,${Math.min(0.4, Math.abs(v) * 0.14)})`
                        : "transparent";
                const isSel = selectedCell === cell?.cellKey;
                return (
                  <td
                    key={`${ri}_${cl}`}
                    className={`rw-heat-cell rw-mono ${isSel ? "selected" : ""}`}
                    style={{ background: bg }}
                    onClick={() => cell && onSelectCell?.(cell.cellKey)}
                    title={`样本数: ${cell?.count ?? 0}`}
                  >
                    {metric === "count"
                      ? (cell?.count ?? 0).toLocaleString()
                      : metric === "surge"
                        ? fmtPct(v, 1, "pp")
                        : fmtPct(v, 2, "%")}
                  </td>
                );
              })}
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

export function SampleKlineCanvas({
  bars,
  triggerIndex,
  showMac = true,
  height = 240,
}: {
  bars: SampleKlineBar[];
  triggerIndex?: number | null;
  showMac?: boolean;
  height?: number;
}) {
  const ref = useRef<HTMLCanvasElement | null>(null);

  useEffect(() => {
    const canvas = ref.current;
    if (!canvas || bars.length === 0) return;
    const w = Math.max(320, Math.floor(canvas.parentElement?.clientWidth || 540));
    const dpr = window.devicePixelRatio || 1;
    canvas.width = w * dpr;
    canvas.height = height * dpr;
    canvas.style.width = `${w}px`;
    canvas.style.height = `${height}px`;
    const ctx = canvas.getContext("2d");
    if (!ctx) return;
    ctx.scale(dpr, dpr);
    ctx.clearRect(0, 0, w, height);

    const pad = { l: 46, r: 10, t: 16, b: 22 };
    const plotW = w - pad.l - pad.r;
    const plotH = height - pad.t - pad.b;
    const prices = bars.flatMap((b) =>
      showMac && b.cyqMac ? [b.low, b.high, b.cyqMac] : [b.low, b.high],
    );
    const minP = Math.min(...prices) * 0.985;
    const maxP = Math.max(...prices) * 1.015;
    const xOf = (i: number) => pad.l + ((i + 0.5) / bars.length) * plotW;
    const yOf = (p: number) => pad.t + plotH * (1 - (p - minP) / Math.max(0.001, maxP - minP));

    ctx.font = "11px ui-monospace, monospace";
    ctx.strokeStyle = "#e2e8f0";
    for (let g = 0; g <= 4; g++) {
      const p = minP + ((maxP - minP) * g) / 4;
      const y = yOf(p);
      ctx.beginPath();
      ctx.setLineDash([3, 3]);
      ctx.moveTo(pad.l, y);
      ctx.lineTo(w - pad.r, y);
      ctx.stroke();
      ctx.setLineDash([]);
      ctx.fillStyle = "#64748b";
      ctx.textAlign = "right";
      ctx.fillText(p.toFixed(2), pad.l - 5, y + 4);
    }

    if (triggerIndex !== null && triggerIndex !== undefined) {
      const tx = xOf(triggerIndex);
      ctx.fillStyle = "rgba(37, 99, 235, 0.14)";
      ctx.fillRect(tx - (plotW / bars.length) * 0.7, pad.t, (plotW / bars.length) * 1.4, plotH);
      ctx.strokeStyle = "#2563eb";
      ctx.setLineDash([4, 3]);
      ctx.beginPath();
      ctx.moveTo(tx, pad.t);
      ctx.lineTo(tx, height - pad.b);
      ctx.stroke();
      ctx.setLineDash([]);
      ctx.fillStyle = "#2563eb";
      ctx.textAlign = "center";
      ctx.fillText("触发日", tx, pad.t - 3);
    }

    const cw = Math.max(2, (plotW / bars.length) * 0.65);
    bars.forEach((b, i) => {
      const x = xOf(i);
      const up = b.close >= b.open;
      const color = up ? "#dc2626" : "#16a34a";
      ctx.strokeStyle = color;
      ctx.fillStyle = color;
      ctx.lineWidth = 1;
      ctx.beginPath();
      ctx.moveTo(x, yOf(b.high));
      ctx.lineTo(x, yOf(b.low));
      ctx.stroke();
      const top = yOf(Math.max(b.open, b.close));
      const bot = yOf(Math.min(b.open, b.close));
      ctx.fillRect(x - cw / 2, top, cw, Math.max(1.5, bot - top));
    });

    if (showMac) {
      ctx.strokeStyle = "#d97706";
      ctx.lineWidth = 1.8;
      ctx.beginPath();
      let started = false;
      bars.forEach((b, i) => {
        if (!b.cyqMac) return;
        const x = xOf(i);
        const y = yOf(b.cyqMac);
        if (!started) {
          ctx.moveTo(x, y);
          started = true;
        } else {
          ctx.lineTo(x, y);
        }
      });
      ctx.stroke();
    }
  }, [bars, triggerIndex, showMac, height]);

  return <canvas ref={ref} height={height} style={{ width: "100%", display: "block" }} />;
}

export function MarketTimelineCanvas({
  points,
  benchmarkLabel = "上证指数",
  benchMode = "index",
  height = 340,
}: {
  points: MarketTimelinePoint[];
  benchmarkLabel?: string;
  benchMode?: "index" | "all_eq" | "small_large";
  height?: number;
}) {
  const ref = useRef<HTMLCanvasElement | null>(null);
  const [hoverIdx, setHoverIdx] = useState<number | null>(null);

  useEffect(() => {
    const canvas = ref.current;
    if (!canvas || points.length === 0) return;
    const w = Math.max(360, Math.floor(canvas.parentElement?.clientWidth || 680));
    const dpr = window.devicePixelRatio || 1;
    canvas.width = w * dpr;
    canvas.height = height * dpr;
    canvas.style.width = `${w}px`;
    canvas.style.height = `${height}px`;
    const ctx = canvas.getContext("2d");
    if (!ctx) return;
    ctx.scale(dpr, dpr);
    ctx.clearRect(0, 0, w, height);

    const n = points.length;
    const pad = { l: 52, r: 12, t: 16, b: 22 };
    const plotW = w - pad.l - pad.r;
    const topH = Math.floor((height - pad.t - pad.b) * 0.56);
    const botTop = pad.t + topH + 22;
    const botH = height - botTop - pad.b;

    const xOf = (i: number) => pad.l + ((i + 0.5) / n) * plotW;
    const barW = Math.max(1.2, plotW / n);

    // Highlight matched dates across BOTH panes
    ctx.fillStyle = "rgba(37, 99, 235, 0.14)";
    points.forEach((p, i) => {
      if (p.matched) {
        ctx.fillRect(xOf(i) - barW / 2, pad.t, barW, topH);
        ctx.fillRect(xOf(i) - barW / 2, botTop, barW, botH);
      }
    });

    // Top pane: Index K-line OR Equal-Weight NAV OR Small vs Large dual NAV
    const hasOhlc = benchMode === "index" && points.some((p) => p.benchClose != null);
    if (benchMode === "small_large") {
      // Normalize both smallNav and largeNav to 1.0 at start of visible range
      const s0 = points.find((p) => p.smallNav != null)?.smallNav ?? 1;
      const l0 = points.find((p) => p.largeNav != null)?.largeNav ?? 1;
      const sVals = points.map((p) => (p.smallNav != null ? p.smallNav / s0 : null));
      const lVals = points.map((p) => (p.largeNav != null ? p.largeNav / l0 : null));
      const allV = [...sVals, ...lVals].filter((v): v is number => v != null);
      const minN = Math.min(...(allV.length ? allV : [1])) * 0.99;
      const maxN = Math.max(...(allV.length ? allV : [1])) * 1.01;
      const yN = (v: number) => pad.t + topH * (1 - (v - minN) / Math.max(0.001, maxN - minN));
      const drawNav = (arr: Array<number | null>, color: string) => {
        ctx.strokeStyle = color;
        ctx.lineWidth = 1.6;
        ctx.beginPath();
        let started = false;
        arr.forEach((v, i) => {
          if (v == null) return;
          const x = xOf(i);
          const y = yN(v);
          if (!started) {
            ctx.moveTo(x, y);
            started = true;
          } else {
            ctx.lineTo(x, y);
          }
        });
        ctx.stroke();
      };
      drawNav(sVals, "#dc2626"); // 红=小盘等权
      drawNav(lVals, "#16a34a"); // 绿=大盘等权
      ctx.font = "11px ui-monospace, monospace";
      ctx.fillStyle = "#64748b";
      ctx.textAlign = "right";
      ctx.fillText(maxN.toFixed(2), pad.l - 5, pad.t + 10);
      ctx.fillText(minN.toFixed(2), pad.l - 5, pad.t + topH);
    } else if (hasOhlc) {
      const lows = points.map((p) => p.benchLow ?? p.benchClose).filter((v): v is number => v != null);
      const highs = points.map((p) => p.benchHigh ?? p.benchClose).filter((v): v is number => v != null);
      const minP = Math.min(...lows) * 0.99;
      const maxP = Math.max(...highs) * 1.01;
      const yP = (v: number) => pad.t + topH * (1 - (v - minP) / Math.max(0.001, maxP - minP));

      ctx.strokeStyle = "#e2e8f0";
      ctx.lineWidth = 1;
      for (let g = 0; g <= 3; g++) {
        const pv = minP + ((maxP - minP) * g) / 3;
        const y = yP(pv);
        ctx.beginPath();
        ctx.setLineDash([3, 3]);
        ctx.moveTo(pad.l, y);
        ctx.lineTo(w - pad.r, y);
        ctx.stroke();
        ctx.setLineDash([]);
        ctx.font = "11px ui-monospace, monospace";
        ctx.fillStyle = "#64748b";
        ctx.textAlign = "right";
        ctx.fillText(pv.toFixed(0), pad.l - 5, y + 4);
      }

      const cw = Math.max(1.2, (plotW / n) * 0.6);
      points.forEach((p, i) => {
        if (p.benchClose == null) return;
        const o = p.benchOpen ?? p.benchClose;
        const h = p.benchHigh ?? p.benchClose;
        const l = p.benchLow ?? p.benchClose;
        const c = p.benchClose;
        const x = xOf(i);
        const col = c >= o ? "#dc2626" : "#16a34a";
        ctx.strokeStyle = col;
        ctx.fillStyle = col;
        ctx.lineWidth = 1;
        ctx.beginPath();
        ctx.moveTo(x, yP(h));
        ctx.lineTo(x, yP(l));
        ctx.stroke();
        const top = yP(Math.max(o, c));
        const bot = yP(Math.min(o, c));
        ctx.fillRect(x - cw / 2, top, cw, Math.max(1.2, bot - top));
      });
    } else {
      const navs = points.map((p) => p.allEqNav).filter((v): v is number => v != null);
      const minN = Math.min(...(navs.length ? navs : [1])) * 0.99;
      const maxN = Math.max(...(navs.length ? navs : [1])) * 1.01;
      const yN = (v: number) => pad.t + topH * (1 - (v - minN) / Math.max(0.001, maxN - minN));
      ctx.strokeStyle = "#dc2626";
      ctx.lineWidth = 1.6;
      ctx.beginPath();
      let started = false;
      points.forEach((p, i) => {
        if (p.allEqNav == null) return;
        const x = xOf(i);
        const y = yN(p.allEqNav);
        if (!started) {
          ctx.moveTo(x, y);
          started = true;
        } else {
          ctx.lineTo(x, y);
        }
      });
      ctx.stroke();
      ctx.font = "11px ui-monospace, monospace";
      ctx.fillStyle = "#64748b";
      ctx.textAlign = "right";
      ctx.fillText(maxN.toFixed(2), pad.l - 5, pad.t + 10);
      ctx.fillText(minN.toFixed(2), pad.l - 5, pad.t + topH);
    }

    // Divider & Bottom pane: User Market Expression
    ctx.strokeStyle = "#cbd5e1";
    ctx.lineWidth = 1;
    ctx.beginPath();
    ctx.moveTo(pad.l, botTop);
    ctx.lineTo(w - pad.r, botTop);
    ctx.stroke();

    const vals = points.map((p) => p.value).filter((v): v is number => v != null);
    const minV = Math.min(...(vals.length ? vals : [0])) - 0.2;
    const maxV = Math.max(...(vals.length ? vals : [1])) + 0.2;
    const yV = (v: number) => botTop + botH * (1 - (v - minV) / Math.max(0.001, maxV - minV));

    if (minV < 0 && maxV > 0) {
      const y0 = yV(0);
      ctx.strokeStyle = "#94a3b8";
      ctx.setLineDash([3, 3]);
      ctx.beginPath();
      ctx.moveTo(pad.l, y0);
      ctx.lineTo(w - pad.r, y0);
      ctx.stroke();
      ctx.setLineDash([]);
    }

    ctx.strokeStyle = "#2563eb";
    ctx.lineWidth = 1.6;
    ctx.beginPath();
    let started = false;
    points.forEach((p, i) => {
      if (p.value == null) return;
      const x = xOf(i);
      const y = yV(p.value);
      if (!started) {
        ctx.moveTo(x, y);
        started = true;
      } else {
        ctx.lineTo(x, y);
      }
    });
    ctx.stroke();

    // Crosshair
    if (hoverIdx !== null && hoverIdx >= 0 && hoverIdx < n) {
      const hx = xOf(hoverIdx);
      ctx.strokeStyle = "#64748b";
      ctx.setLineDash([2, 2]);
      ctx.beginPath();
      ctx.moveTo(hx, pad.t);
      ctx.lineTo(hx, height - pad.b);
      ctx.stroke();
      ctx.setLineDash([]);
    }

    ctx.font = "11px ui-monospace, monospace";
    ctx.fillStyle = "#64748b";
    ctx.textAlign = "right";
    ctx.fillText(maxV.toFixed(2), pad.l - 5, botTop + 10);
    ctx.fillText(minV.toFixed(2), pad.l - 5, botTop + botH);
    ctx.textAlign = "left";
    ctx.fillText(`${benchmarkLabel}（蓝底=条件命中）`, pad.l + 4, pad.t + 11);
    ctx.fillText("自定义市场表达式读数", pad.l + 4, botTop + 12);
    ctx.fillText(points[0].tradeDate, pad.l, height - 5);
    ctx.textAlign = "right";
    ctx.fillText(points[n - 1].tradeDate, w - pad.r, height - 5);
  }, [points, benchmarkLabel, benchMode, height, hoverIdx]);

  const hovered = hoverIdx !== null ? points[hoverIdx] ?? null : null;

  return (
    <div>
      <canvas
        ref={ref}
        height={height}
        style={{ width: "100%", display: "block", cursor: "crosshair" }}
        onMouseMove={(e) => {
          if (points.length === 0) return;
          const rect = e.currentTarget.getBoundingClientRect();
          const padL = 52;
          const padR = 12;
          const rel = (e.clientX - rect.left - padL) / Math.max(1, rect.width - padL - padR);
          const idx = Math.max(0, Math.min(points.length - 1, Math.floor(rel * points.length)));
          setHoverIdx(idx);
        }}
        onMouseLeave={() => setHoverIdx(null)}
      />
      {hovered ? (
        <div className="rw-controls rw-muted rw-mono" style={{ marginTop: 4, fontSize: 12 }}>
          <span>日期: <strong>{hovered.tradeDate}</strong></span>
          {hovered.benchClose != null ? (
            <span>{benchmarkLabel}: <strong>{hovered.benchClose.toFixed(2)}</strong></span>
          ) : null}
          {hovered.allEqNav != null ? (
            <span>等权净值: <strong>{hovered.allEqNav.toFixed(3)}</strong></span>
          ) : null}
          <span>表达式: <strong>{fmtPlain(hovered.value, 3)}</strong></span>
          <span>后10日全池: <strong>{fmtPct(hovered.fwdRet, 2)}</strong></span>
          {hovered.matched ? <span className="rw-badge rw-badge-ok">命中条件</span> : null}
        </div>
      ) : null}
    </div>
  );
}
