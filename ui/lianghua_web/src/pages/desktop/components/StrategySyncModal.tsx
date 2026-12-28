import { useCallback, useEffect, useState } from "react";
import { listen } from "@tauri-apps/api/event";
import {
  syncCloud,
  transferCloudSlot,
  type SlotPreview,
  type TransferMode,
} from "../../../apis/cloudSync";
import ConfirmDialog from "../../../shared/ConfirmDialog";
import CloudSlotReview from "./CloudSlotReview";
import "../css/CloudSync.css";

type StrategySyncModalProps = {
  open: boolean;
  onClose: () => void;
  onSynced?: () => void;
  onConflictChange?: (conflict: boolean) => void;
};

export default function StrategySyncModal({
  open,
  onClose,
  onSynced,
  onConflictChange,
}: StrategySyncModalProps) {
  const [reviewBusy, setReviewBusy] = useState(false);
  const [reviewRevision, setReviewRevision] = useState(0);
  const [pendingTransfer, setPendingTransfer] = useState<TransferMode | null>(
    null,
  );
  const [activeAction, setActiveAction] = useState<
    "sync" | TransferMode | null
  >(null);
  const [cloudModified, setCloudModified] = useState<string | null>(null);
  const [progress, setProgress] = useState("");
  const [feedback, setFeedback] = useState<{
    kind: "notice" | "error";
    text: string;
  } | null>(null);

  const busy = activeAction !== null || reviewBusy;

  useEffect(() => {
    if (!open) return;
    let cancelled = false;
    const unlisten = listen<string>("cloud-sync-progress", (event) => {
      if (!cancelled) setProgress(event.payload);
    });
    return () => {
      cancelled = true;
      void unlisten.then((stop) => stop());
    };
  }, [open]);

  const onPreviewLoaded = useCallback((preview: SlotPreview) => {
    setCloudModified(preview.cloudUpdatedAt ?? null);
  }, []);

  async function onBidirectionalSync() {
    if (busy) return;
    setActiveAction("sync");
    setFeedback(null);
    setProgress("准备中…");
    try {
      const result = await syncCloud(false, "strategies");
      const slotInfo = result.slots.find((s) => s.slot === "strategies");
      setCloudModified(slotInfo?.cloud?.updatedAt ?? null);
      setReviewRevision((value) => value + 1);
      const hasConflict = result.conflicts.includes("strategies");
      onConflictChange?.(hasConflict);
      if (hasConflict) {
        setFeedback({
          kind: "notice",
          text: "两端策略均有修改，请在下方逐文件核对差异并选择来源后合并。",
        });
      } else {
        const summary =
          result.uploaded > 0
            ? "已上传本地策略"
            : result.downloaded > 0
              ? "已接收云端策略"
              : "两端策略一致，无需同步";
        setFeedback({
          kind: "notice",
          text: `${summary}${result.warnings.length ? `；${result.warnings.join("；")}` : ""}`,
        });
        if (result.downloaded > 0) {
          onSynced?.();
        }
      }
    } catch (syncError) {
      setFeedback({
        kind: "error",
        text: `同步失败：${String(syncError)}`,
      });
    } finally {
      setActiveAction(null);
      setProgress("");
    }
  }

  async function onTransfer(mode: TransferMode, label: string) {
    if (busy) return;
    setActiveAction(mode);
    setFeedback(null);
    setProgress("准备中…");
    try {
      const result = await transferCloudSlot("strategies", mode);
      const slotInfo = result.slots.find((s) => s.slot === "strategies");
      setCloudModified(slotInfo?.cloud?.updatedAt ?? null);
      setReviewRevision((value) => value + 1);
      onConflictChange?.(false);
      setFeedback({
        kind: "notice",
        text: `${label}完成${result.warnings.length ? `；${result.warnings.join("；")}` : ""}`,
      });
      if (mode !== "upload") {
        onSynced?.();
      }
    } catch (syncError) {
      setFeedback({
        kind: "error",
        text: `${label}失败：${String(syncError)}`,
      });
    } finally {
      setActiveAction(null);
      setProgress("");
    }
  }

  if (!open) return null;

  return (
    <div
      className="strategy-asset-cloud-overlay"
      onClick={(event) => {
        if (event.target === event.currentTarget && !busy) onClose();
      }}
    >
      <section
        className="settings-modal cloud-watch-modal cloud-review-dialog"
        role="dialog"
        aria-modal="true"
        aria-label="策略同步"
      >
        <div className="cloud-config-head">
          <div>
            <h3>策略资产同步</h3>
            <p>机会策略、筹码策略、市场指标（ind.toml / market_panel.toml）与历史备份</p>
          </div>
          <button
            className="cloud-config-close"
            type="button"
            aria-label="关闭策略同步"
            disabled={busy}
            onClick={onClose}
          >
            ×
          </button>
        </div>

        <div className="cloud-watch-modified">
          <span>云端最后修改</span>
          <time dateTime={cloudModified ?? undefined}>
            {reviewBusy
              ? "读取中…"
              : cloudModified
                ? new Date(cloudModified).toLocaleString("zh-CN", {
                    hour12: false,
                  })
                : "暂无云端策略"}
          </time>
        </div>

        <div className="cloud-watch-actions">
          <button
            type="button"
            className="is-primary"
            disabled={busy}
            onClick={() => void onBidirectionalSync()}
          >
            <strong>{activeAction === "sync" ? "同步中…" : "双向同步"}</strong>
            <span>单端改动自动上传或下载，冲突时不覆盖</span>
          </button>
          {(
            [
              ["upload", "整包上传", "本地资产替换云端"],
              ["download", "整包下载", "接收云端，替换当前策略"],
            ] as const
          ).map(([mode, label, description]) => (
            <button
              key={mode}
              type="button"
              disabled={busy}
              onClick={() => setPendingTransfer(mode)}
            >
              <strong>
                {activeAction === mode ? `${label}中…` : label}
              </strong>
              <span>{description}</span>
            </button>
          ))}
        </div>

        <CloudSlotReview
          key={reviewRevision}
          slot="strategies"
          disabled={activeAction !== null}
          onBusyChange={setReviewBusy}
          onLoaded={onPreviewLoaded}
          onResolved={(nextSlots) => {
            const slotInfo = nextSlots.find((s) => s.slot === "strategies");
            setCloudModified(slotInfo?.cloud?.updatedAt ?? null);
            onConflictChange?.(false);
            onSynced?.();
          }}
        />

        <p className="cloud-watch-hint">
          两端都有改动时，先核对差异并分别选择策略来源。整包下载前自动备份本地当前策略，已有历史备份继续保留。
        </p>

        {activeAction && progress ? (
          <p className="cloud-notice cloud-progress" role="status">
            {progress}
          </p>
        ) : null}
        {feedback ? (
          <p
            className={
              feedback.kind === "error" ? "cloud-error" : "cloud-notice"
            }
            role={feedback.kind === "error" ? "alert" : "status"}
          >
            {feedback.text}
          </p>
        ) : null}

        <ConfirmDialog
          open={pendingTransfer !== null}
          title={
            pendingTransfer === "upload"
              ? "确认整包上传策略"
              : "确认整包下载策略"
          }
          message={
            pendingTransfer === "upload"
              ? "本地整个策略包将成为云端当前版本。若两端都有需要的改动，请取消并使用下方分别选择来源的合并。"
              : "接收云端整包并替换当前机会和筹码策略；替换前自动备份本地。若希望保留某份本地当前策略，请取消并使用下方分别选择来源的合并。"
          }
          busy={busy}
          onCancel={() => setPendingTransfer(null)}
          onConfirm={() => {
            const mode = pendingTransfer;
            setPendingTransfer(null);
            if (mode) {
              void onTransfer(mode, mode === "upload" ? "上传" : "下载");
            }
          }}
        />
      </section>
    </div>
  );
}
