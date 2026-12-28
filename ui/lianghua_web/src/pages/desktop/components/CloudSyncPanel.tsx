import { useCallback, useEffect, useState } from "react";
import { listen } from "@tauri-apps/api/event";
import {
  cloudSlotLabel,
  estimateCloudUpload,
  listCloudSlots,
  syncCloud,
  type CloudSlot,
  type CloudSlotInfo,
  type CloudSyncScope,
  type UploadEstimate,
} from "../../../apis/cloudSync";
import "../css/CloudSync.css";
import CloudSlotReview from "./CloudSlotReview";

type SectionAction = "strategies" | "settings" | "results" | "list" | "estimate";

function formatBytes(value: number) {
  if (value < 1024) return `${value} B`;
  if (value < 1024 * 1024) return `${(value / 1024).toFixed(1)} KB`;
  return `${(value / 1024 / 1024).toFixed(2)} MB`;
}

function formatTime(value: string | null | undefined) {
  if (!value) return "—";
  const time = Date.parse(value);
  return Number.isFinite(time)
    ? new Date(time).toLocaleString("zh-CN", { hour12: false })
    : value;
}

export default function CloudSyncPanel({
  disabled,
  onSynced,
  onBusyChange,
}: {
  disabled: boolean;
  onSynced: () => void;
  onBusyChange: (busy: boolean) => void;
}) {
  const [busyAction, setBusyAction] = useState<SectionAction | null>(null);
  const [reviewBusy, setReviewBusy] = useState(false);
  const [estimate, setEstimate] = useState<UploadEstimate | null>(null);
  const [progress, setProgress] = useState("");
  const [notice, setNotice] = useState("");
  const [error, setError] = useState("");
  const [conflicts, setConflicts] = useState<string[]>([]);
  const [slots, setSlots] = useState<CloudSlotInfo[]>([]);
  const [reviewSlot, setReviewSlot] = useState<CloudSlot | null>(null);

  const busy = busyAction !== null || reviewBusy;

  const onReviewBusy = useCallback(
    (value: boolean) => {
      setReviewBusy(value);
      onBusyChange(value);
    },
    [onBusyChange],
  );

  useEffect(() => {
    let cancelled = false;
    const subscription = listen<string>("cloud-sync-progress", (event) => {
      if (!cancelled) setProgress(event.payload);
    });
    return () => {
      cancelled = true;
      void subscription.then((unlisten) => unlisten());
    };
  }, []);

  async function runScopedSync(
    scope: Extract<CloudSyncScope, "strategies" | "settings" | "results">,
    downloadOnly: boolean,
  ) {
    if (busy || disabled) return;
    setBusyAction(scope);
    onBusyChange(true);
    setError("");
    setNotice("");
    setProgress("正在准备…");
    try {
      const result = await syncCloud(downloadOnly, scope);
      setSlots(result.slots);
      const scopeSlots: CloudSlot[] =
        scope === "results" ? ["triggers", "similarity"] : [scope];
      setConflicts((prev) => [
        ...prev.filter((item) => !scopeSlots.includes(item as CloudSlot)),
        ...result.conflicts,
      ]);
      const names = (values: string[]) =>
        values.map((s) => cloudSlotLabel(s)).join("、");
      const label =
        scope === "strategies"
          ? "资产同步"
          : scope === "settings"
            ? "设置同步"
            : "结果同步";
      setNotice(
        `${label}${downloadOnly ? "（仅下载）" : ""}完成 · 上传 ${result.uploaded} 项${result.uploadedSlots.length ? `（${names(result.uploadedSlots)}）` : ""} · 接收 ${result.downloaded} 项${result.downloadedSlots.length ? `（${names(result.downloadedSlots)}）` : ""}${result.skipped ? ` · 跳过 ${result.skipped} 项` : ""} · 上传 ${formatBytes(result.uploadedBytes)} / 下载 ${formatBytes(result.downloadedBytes)}${result.warnings.length ? `；${result.warnings.join("；")}` : ""}`,
      );
      onSynced();
    } catch (err) {
      setError(String(err));
    } finally {
      setBusyAction(null);
      onBusyChange(false);
      setProgress("");
    }
  }

  async function runTool(kind: "list" | "estimate") {
    if (busy || disabled) return;
    setBusyAction(kind);
    onBusyChange(true);
    setError("");
    setNotice("");
    setProgress(kind === "list" ? "正在读取云端状态…" : "正在测算上传量…");
    try {
      if (kind === "estimate") {
        setEstimate(await estimateCloudUpload());
      } else {
        setSlots(await listCloudSlots());
        setNotice("已刷新云端分组状态。");
      }
    } catch (err) {
      setError(String(err));
    } finally {
      setBusyAction(null);
      onBusyChange(false);
      setProgress("");
    }
  }

  function renderSlotBadge(slot: CloudSlot) {
    const info = slots.find((s) => s.slot === slot);
    if (conflicts.includes(slot)) {
      return <span className="is-conflict">待合并 / 确认</span>;
    }
    if (!info) {
      return <span>未刷新</span>;
    }
    if (!info.cloud) {
      return <span>云端暂无</span>;
    }
    return (
      <span className="is-current">
        {info.remoteChanged ? "云端有更新" : "已同步"}
      </span>
    );
  }

  function renderSlotMeta(slot: CloudSlot) {
    const info = slots.find((s) => s.slot === slot);
    return (
      <div className="cloud-item-meta cloud-section-meta">
        <span>
          <small>云端更新时间</small>
          <strong>{formatTime(info?.cloud?.updatedAt)}</strong>
        </span>
        <span>
          <small>版本</small>
          <strong>{info?.cloud ? `#${info.cloud.rev}` : "—"}</strong>
        </span>
        <span>
          <small>传输大小</small>
          <strong>
            {info?.cloud ? formatBytes(info.cloud.compressedSize) : "—"}
          </strong>
        </span>
      </div>
    );
  }

  const triggersInfo = slots.find((s) => s.slot === "triggers");
  const similarityInfo = slots.find((s) => s.slot === "similarity");

  return (
    <section className="settings-card cloud-panel cloud-panel-management">
      <div className="cloud-sync-toolbar">
        <div className="cloud-sync-heading">
          <h3>坚果云 WebDAV 同步</h3>
          <p>
            按资产、设置与计算结果分区独立同步；自选名单在「自选观察」独立同步，行情库、筹码库与下载凭据不上传。
          </p>
        </div>
        <div className="cloud-sync-actions">
          <button
            className="settings-secondary-btn"
            type="button"
            disabled={busy || disabled}
            onClick={() => void runTool("list")}
          >
            {busyAction === "list" ? "刷新中…" : "刷新云端状态"}
          </button>
          <button
            className="settings-secondary-btn"
            type="button"
            disabled={busy || disabled}
            onClick={() => void runTool("estimate")}
          >
            {busyAction === "estimate" ? "测算中…" : "测算上传量"}
          </button>
        </div>
      </div>

      <div className="cloud-sync-sections">
        <article
          className={`cloud-section-card${conflicts.includes("strategies") ? " has-conflict" : ""}`}
        >
          <div className="cloud-section-head">
            <div className="cloud-item-title">
              <strong>资产同步</strong>
              {renderSlotBadge("strategies")}
            </div>
            <p>
              三个策略与历史备份：机会策略（score_rule.toml）、筹码策略（chip_change_rule.toml）、市场指标（ind.toml / market_panel.toml）。
            </p>
          </div>
          {renderSlotMeta("strategies")}
          <div className="cloud-section-actions">
            <button
              className="settings-primary-btn"
              type="button"
              disabled={busy || disabled}
              onClick={() => void runScopedSync("strategies", false)}
            >
              {busyAction === "strategies" ? "同步中…" : "双向同步"}
            </button>
            <button
              className="settings-secondary-btn"
              type="button"
              disabled={busy || disabled}
              onClick={() => void runScopedSync("strategies", true)}
            >
              仅下载
            </button>
            <button
              className="settings-secondary-btn"
              type="button"
              disabled={busy || disabled}
              onClick={() => setReviewSlot("strategies")}
            >
              差异对比 / 合并
            </button>
          </div>
        </article>

        <article
          className={`cloud-section-card${conflicts.includes("settings") ? " has-conflict" : ""}`}
        >
          <div className="cloud-section-head">
            <div className="cloud-item-title">
              <strong>设置同步</strong>
              {renderSlotBadge("settings")}
            </div>
            <p>
              通用偏好、图表布局、实时监控参数、选股模板（聚合为 4 个 JSON）与详情图指标（chart_indicators.toml）；日常板块与页面筛选不参与同步。
            </p>
          </div>
          {renderSlotMeta("settings")}
          <div className="cloud-section-actions">
            <button
              className="settings-primary-btn"
              type="button"
              disabled={busy || disabled}
              onClick={() => void runScopedSync("settings", false)}
            >
              {busyAction === "settings" ? "同步中…" : "双向同步"}
            </button>
            <button
              className="settings-secondary-btn"
              type="button"
              disabled={busy || disabled}
              onClick={() => void runScopedSync("settings", true)}
            >
              仅下载
            </button>
            <button
              className="settings-secondary-btn"
              type="button"
              disabled={busy || disabled}
              onClick={() => setReviewSlot("settings")}
            >
              差异对比 / 合并
            </button>
          </div>
        </article>

        <article
          className={`cloud-section-card cloud-section-card-wide${conflicts.includes("triggers") || conflicts.includes("similarity") ? " has-conflict" : ""}`}
        >
          <div className="cloud-section-results-top">
            <div className="cloud-section-head">
              <div className="cloud-item-title">
                <strong>结果同步</strong>
                {conflicts.includes("triggers") ||
                conflicts.includes("similarity") ? (
                  <span className="is-conflict">待确认</span>
                ) : null}
              </div>
              <p>
                策略触发结果（同策略最多 5 日）与走势相似排名（最新 1 日）数据库快照；本地最新交易日晚于云端时直接发布。
              </p>
            </div>
            <div className="cloud-section-actions">
              <button
                className="settings-primary-btn"
                type="button"
                disabled={busy || disabled}
                onClick={() => void runScopedSync("results", false)}
              >
                {busyAction === "results" ? "同步中…" : "双向同步"}
              </button>
              <button
                className="settings-secondary-btn"
                type="button"
                disabled={busy || disabled}
                onClick={() => void runScopedSync("results", true)}
              >
                仅下载
              </button>
            </div>
          </div>

          <div className="cloud-result-subgrid">
            {(
              [
                ["triggers", "策略触发结果（最多 5 日）", triggersInfo],
                ["similarity", "走势相似排名（最新 1 日）", similarityInfo],
              ] as const
            ).map(([slot, title, info]) => (
              <div key={slot} className="cloud-result-subitem">
                <div className="cloud-result-subitem-main">
                  <div className="cloud-item-title">
                    <strong>{title}</strong>
                    {renderSlotBadge(slot)}
                  </div>
                  <div className="cloud-result-subitem-meta">
                    <span>
                      日期：
                      {info?.cloud?.dates.length
                        ? `${info.cloud.dates[0]} ~ ${info.cloud.dates.at(-1)}`
                        : "—"}
                    </span>
                    <span>
                      大小：
                      {info?.cloud
                        ? formatBytes(info.cloud.compressedSize)
                        : "—"}
                    </span>
                    <span>更新：{formatTime(info?.cloud?.updatedAt)}</span>
                  </div>
                </div>
                <button
                  className={
                    conflicts.includes(slot)
                      ? "settings-primary-btn"
                      : "settings-secondary-btn"
                  }
                  type="button"
                  disabled={busy || disabled}
                  onClick={() => setReviewSlot(slot)}
                >
                  对比 / 选择
                </button>
              </div>
            ))}
          </div>
        </article>
      </div>

      {progress ? (
        <p className="cloud-notice cloud-progress" role="status">
          {progress}
        </p>
      ) : null}
      {notice ? (
        <p className="cloud-notice" role="status">
          {notice}
        </p>
      ) : null}
      {error ? (
        <p className="cloud-error" role="alert">
          {error}
        </p>
      ) : null}
      {conflicts.length > 0 ? (
        <div className="cloud-conflicts" role="alert">
          <p>
            以下分组在两端均有修改或需确认覆盖范围：
            {conflicts.map((s) => cloudSlotLabel(s)).join("、")}
          </p>
          <button
            className="settings-secondary-btn"
            type="button"
            disabled={busy || disabled}
            onClick={() => setReviewSlot(conflicts[0] as CloudSlot)}
          >
            立即查看差异并处理
          </button>
        </div>
      ) : null}

      {estimate ? (
        <div className="cloud-estimate">
          <div className="cloud-estimate-head">
            <div>
              <h4>本机上传量测算（不消耗网盘流量）</h4>
            </div>
            <button
              type="button"
              aria-label="关闭测算结果"
              onClick={() => setEstimate(null)}
            >
              ×
            </button>
          </div>
          <div className="cloud-estimate-grid">
            <div>
              <span>首次上传合计</span>
              <strong>{formatBytes(estimate.initialUploadBytes)}</strong>
              <small>资产 + 设置 + 数据库快照</small>
            </div>
            <div>
              <span>资产与设置</span>
              <strong>{formatBytes(estimate.configurationBytes)}</strong>
              <small>仅改动时上传</small>
            </div>
            <div>
              <span>月估算（22 交易日）</span>
              <strong>{formatBytes(estimate.monthly22DaysBytes)}</strong>
              <small>触发与相似快照每日更新</small>
            </div>
          </div>
          <p className="cloud-estimate-footnote">
            策略触发结果（最多 5 日）约 {formatBytes(estimate.triggersBytes)}，走势相似排名（最新 1 日）约{" "}
            {estimate.missingSimilarity
              ? "暂无本地结果"
              : formatBytes(estimate.similarityBytes)}
            。
          </p>
        </div>
      ) : null}

      {reviewSlot ? (
        <div
          className="settings-modal-backdrop cloud-modal-overlay"
          onClick={(e) => {
            if (e.target === e.currentTarget && !busy) setReviewSlot(null);
          }}
        >
          <section
            className="settings-modal cloud-review-dialog"
            role="dialog"
            aria-modal="true"
            aria-label={cloudSlotLabel(reviewSlot)}
          >
            <div className="cloud-config-head">
              <div>
                <h3>{cloudSlotLabel(reviewSlot)}</h3>
                <p>逐文件核对本地与云端差异，选择来源后合并或单独覆盖。</p>
              </div>
              <button
                type="button"
                className="cloud-config-close"
                aria-label="关闭差异窗口"
                disabled={busy}
                onClick={() => setReviewSlot(null)}
              >
                ×
              </button>
            </div>
            <CloudSlotReview
              slot={reviewSlot}
              disabled={disabled}
              onBusyChange={onReviewBusy}
              onResolved={(nextSlots) => {
                setSlots(nextSlots);
                setConflicts((prev) => prev.filter((s) => s !== reviewSlot));
                onSynced();
              }}
            />
          </section>
        </div>
      ) : null}
    </section>
  );
}
