import { useCallback, useEffect, useState } from "react";
import { listen } from "@tauri-apps/api/event";
import {
  cloudSlotLabel,
  estimateCloudUpload,
  listCloudSlots,
  syncCloud,
  type CloudSlot,
  type CloudSlotInfo,
  type UploadEstimate,
} from "../../../apis/cloudSync";
import "../css/CloudSync.css";
import CloudSlotReview from "./CloudSlotReview";

const MANAGEMENT_SLOTS: CloudSlot[] = [
  "strategies",
  "configs",
  "settings",
  "triggers",
  "similarity",
];

function formatBytes(value: number) {
  if (value < 1024) return `${value} B`;
  if (value < 1024 * 1024) return `${(value / 1024).toFixed(1)} KB`;
  return `${(value / 1024 / 1024).toFixed(2)} MB`;
}

function formatTime(value: string | null | undefined) {
  if (!value) return "暂无云端记录";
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
  const [busy, setBusy] = useState(false);
  const [estimate, setEstimate] = useState<UploadEstimate | null>(null);
  const [progress, setProgress] = useState("");
  const [notice, setNotice] = useState("");
  const [error, setError] = useState("");
  const [conflicts, setConflicts] = useState<string[]>([]);
  const [slots, setSlots] = useState<CloudSlotInfo[]>([]);
  const [showManager, setShowManager] = useState(false);
  const [reviewSlot, setReviewSlot] = useState<CloudSlot | null>(null);

  const onReviewBusy = useCallback(
    (value: boolean) => {
      setBusy(value);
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

  async function operate(kind: "sync" | "download" | "list" | "estimate") {
    if (busy || disabled) return;
    setBusy(true);
    onBusyChange(true);
    setError("");
    setNotice("");
    setProgress(kind === "list" ? "正在读取云端分组…" : "正在准备…");
    try {
      if (kind === "estimate") {
        setEstimate(await estimateCloudUpload());
      } else if (kind === "list") {
        setSlots(await listCloudSlots());
        setShowManager(true);
      } else {
        const result = await syncCloud(kind === "download", "management");
        setSlots(result.slots);
        setConflicts(result.conflicts);
        if (result.conflicts.length > 0) {
          setShowManager(true);
        }
        const names = (values: string[]) =>
          values.map((s) => cloudSlotLabel(s)).join("、");
        setNotice(
          `${kind === "download" ? "下载完成" : "同步完成"} · 上传 ${result.uploaded} 项${result.uploadedSlots.length ? `（${names(result.uploadedSlots)}）` : ""} · 接收 ${result.downloaded} 项${result.downloadedSlots.length ? `（${names(result.downloadedSlots)}）` : ""}${result.skipped ? ` · 跳过 ${result.skipped} 项` : ""} · 上传 ${formatBytes(result.uploadedBytes)} / 下载 ${formatBytes(result.downloadedBytes)}${result.warnings.length ? `；${result.warnings.join("；")}` : ""}`,
        );
        onSynced();
      }
    } catch (err) {
      setError(String(err));
    } finally {
      setBusy(false);
      onBusyChange(false);
      setProgress("");
    }
  }

  return (
    <section className="settings-card cloud-panel cloud-panel-management">
      <div className="cloud-sync-toolbar">
        <div className="cloud-sync-heading">
          <h3>坚果云 WebDAV 同步</h3>
          <p>
            同步机会/筹码策略及备份、指标与市场面板配置（含 market_panel.toml）、前端设置、策略触发结果与走势相似排名。自选在「自选观察」独立同步。
          </p>
        </div>
        <div className="cloud-sync-actions">
          <button
            className="settings-secondary-btn"
            type="button"
            disabled={busy || disabled}
            onClick={() => void operate("download")}
          >
            下载云端
          </button>
          <button
            className="settings-primary-btn"
            type="button"
            disabled={busy || disabled}
            onClick={() => void operate("sync")}
          >
            {busy ? "同步中…" : "双向同步"}
          </button>
        </div>
      </div>

      <div className="cloud-sync-secondary">
        <details className="cloud-sync-help">
          <summary>同步范围与冲突说明</summary>
          <p>
            云端按策略、指标与面板配置、前端设置、策略触发结果（同策略最多 5 日）、走势相似排名（最新 1 日）分组保存单一当前版本。两端同时修改策略或配置时，可在「云端分组管理」逐文件对比差异并按文件合并，未选中的活动策略自动另存为备份。行情库、筹码库与下载凭据不上传。
          </p>
        </details>
        <div className="cloud-sync-tools">
          <button
            type="button"
            disabled={busy || disabled}
            onClick={() => void operate("list")}
          >
            云端分组管理
          </button>
          <button
            type="button"
            disabled={busy || disabled}
            onClick={() => void operate("estimate")}
          >
            测算上传量
          </button>
        </div>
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
            onClick={() => {
              setShowManager(true);
              setReviewSlot(conflicts[0] as CloudSlot);
            }}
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
              <small>策略配置 + 数据库快照</small>
            </div>
            <div>
              <span>策略与配置</span>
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

      {showManager ? (
        <div className="cloud-manager">
          <div className="cloud-manager-head">
            <div>
              <h4>云端分组管理</h4>
              <p>查看各分组云端状态，按文件对比差异、合并或单独上传/下载。</p>
            </div>
            <div className="cloud-sync-actions">
              <button
                className="settings-secondary-btn"
                type="button"
                disabled={busy || disabled}
                onClick={() => void operate("list")}
              >
                刷新列表
              </button>
              <button
                className="cloud-manager-close"
                type="button"
                disabled={busy}
                onClick={() => setShowManager(false)}
              >
                收起
              </button>
            </div>
          </div>

          <div className="cloud-item-list">
            {MANAGEMENT_SLOTS.map((slot) => {
              const info = slots.find((s) => s.slot === slot);
              const isConflict = conflicts.includes(slot);
              const hasCloud = Boolean(info?.cloud);
              return (
                <article
                  key={slot}
                  className={`cloud-item${isConflict ? " has-conflict" : hasCloud ? " is-current" : ""}`}
                >
                  <div className="cloud-item-main">
                    <div className="cloud-item-title">
                      <strong>{cloudSlotLabel(slot)}</strong>
                      {isConflict ? (
                        <span className="is-conflict">待合并 / 确认</span>
                      ) : hasCloud ? (
                        <span className="is-current">
                          {info?.remoteChanged ? "云端有更新" : "已同步"}
                        </span>
                      ) : (
                        <span>云端暂无</span>
                      )}
                    </div>
                    <div className="cloud-item-meta">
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
                          {info?.cloud
                            ? formatBytes(info.cloud.compressedSize)
                            : "—"}
                        </strong>
                      </span>
                      <span>
                        <small>日期范围</small>
                        <strong>
                          {info?.cloud?.dates.length
                            ? `${info.cloud.dates[0]} ~ ${info.cloud.dates.at(-1)}`
                            : "—"}
                        </strong>
                      </span>
                    </div>
                  </div>
                  <div className="cloud-item-actions">
                    <button
                      className={
                        isConflict
                          ? "settings-primary-btn"
                          : "settings-secondary-btn"
                      }
                      type="button"
                      disabled={busy || disabled}
                      onClick={() => setReviewSlot(slot)}
                    >
                      差异对比 / 合并
                    </button>
                  </div>
                </article>
              );
            })}
          </div>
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
