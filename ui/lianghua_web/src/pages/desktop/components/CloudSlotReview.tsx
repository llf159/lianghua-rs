import { useEffect, useMemo, useRef, useState } from "react";
import {
  cloudMemberLabel,
  cloudSlotLabel,
  previewCloudSlot,
  resolveCloudSlot,
  type CloudSlot,
  type CloudSlotInfo,
  type FileDiffItem,
  type SlotPreview,
} from "../../../apis/cloudSync";

function SideBySideDiff({
  before,
  after,
  beforeLabel,
  afterLabel,
}: {
  before: string | null;
  after: string | null;
  beforeLabel: string;
  afterLabel: string;
}) {
  const containerRef = useRef<HTMLDivElement>(null);
  const [changeIdx, setChangeIdx] = useState(-1);

  const rows = useMemo(() => {
    const left = before === null ? [] : before.replace(/\r\n/g, "\n").split("\n");
    const right = after === null ? [] : after.replace(/\r\n/g, "\n").split("\n");
    const limited =
      left.length * right.length > 800_000 || left.length + right.length > 8_000;
    const lengths = limited
      ? []
      : Array.from(
          { length: left.length + 1 },
          () => new Uint32Array(right.length + 1),
        );
    if (!limited) {
      for (let i = left.length - 1; i >= 0; i--) {
        for (let j = right.length - 1; j >= 0; j--) {
          lengths[i][j] =
            left[i] === right[j]
              ? lengths[i + 1][j + 1] + 1
              : Math.max(lengths[i + 1][j], lengths[i][j + 1]);
        }
      }
    }
    const aligned: {
      left?: string;
      right?: string;
      leftNo?: number;
      rightNo?: number;
      changed: boolean;
      start: boolean;
    }[] = [];
    let i = 0;
    let j = 0;
    while (i < left.length || j < right.length) {
      if (i < left.length && j < right.length && left[i] === right[j]) {
        aligned.push({
          left: left[i],
          right: right[j],
          leftNo: ++i,
          rightNo: ++j,
          changed: false,
          start: false,
        });
        continue;
      }
      const removed: number[] = [];
      const added: number[] = [];
      while (
        (i < left.length || j < right.length) &&
        !(i < left.length && j < right.length && left[i] === right[j])
      ) {
        if (limited) {
          if (i < left.length) removed.push(i++);
          if (j < right.length) added.push(j++);
        } else if (
          j < right.length &&
          (i === left.length || lengths[i][j + 1] >= lengths[i + 1][j])
        ) {
          added.push(j++);
        } else {
          removed.push(i++);
        }
      }
      for (let k = 0; k < Math.max(removed.length, added.length); k++) {
        aligned.push({
          left: removed[k] === undefined ? undefined : left[removed[k]],
          right: added[k] === undefined ? undefined : right[added[k]],
          leftNo: removed[k] === undefined ? undefined : removed[k] + 1,
          rightNo: added[k] === undefined ? undefined : added[k] + 1,
          changed: true,
          start: k === 0,
        });
      }
    }
    return aligned;
  }, [before, after]);

  const changeBlocks = rows.filter((r) => r.start).length;

  function jump(step: number) {
    if (!changeBlocks) return;
    const next = (changeIdx + step + changeBlocks) % changeBlocks;
    setChangeIdx(next);
    const el = containerRef.current?.querySelectorAll("[data-change-start]")[next];
    if (el instanceof HTMLElement) {
      el.scrollIntoView({ block: "center" });
    }
  }

  return (
    <div className="cloud-text-diff">
      <div className="cloud-diff-navigation">
        <span>
          {changeBlocks
            ? `共 ${changeBlocks} 处差异${changeIdx >= 0 ? `（当前第 ${changeIdx + 1} 处）` : ""}`
            : "两端正文一致"}
        </span>
        {changeBlocks > 0 ? (
          <>
            <button
              className="settings-secondary-btn"
              type="button"
              onClick={() => jump(-1)}
            >
              上一处
            </button>
            <button
              className="settings-secondary-btn"
              type="button"
              onClick={() => jump(1)}
            >
              下一处
            </button>
          </>
        ) : null}
      </div>
      <div className="cloud-side-diff" ref={containerRef}>
        <div className="cloud-side-diff-head">
          <strong>{beforeLabel}</strong>
          <strong>{afterLabel}</strong>
        </div>
        {rows.map((row, idx) => (
          <div
            key={idx}
            className="cloud-side-diff-row"
            data-change-start={row.start ? "1" : undefined}
          >
            <div
              className={`cloud-side-diff-cell${
                row.changed
                  ? row.left === undefined
                    ? " is-absent"
                    : " is-removed"
                  : ""
              }`}
            >
              <span className="cloud-diff-number">{row.leftNo ?? ""}</span>
              <code>{row.left ?? ""}</code>
            </div>
            <div
              className={`cloud-side-diff-cell${
                row.changed
                  ? row.right === undefined
                    ? " is-absent"
                    : " is-added"
                  : ""
              }`}
            >
              <span className="cloud-diff-number">{row.rightNo ?? ""}</span>
              <code>{row.right ?? ""}</code>
            </div>
          </div>
        ))}
      </div>
    </div>
  );
}

function statusBadge(status: FileDiffItem["status"]) {
  switch (status) {
    case "same":
      return "一致";
    case "local_only":
      return "仅本地";
    case "cloud_only":
      return "仅云端";
    case "local_modified":
      return "本地修改";
    case "cloud_modified":
      return "云端修改";
    case "both_modified":
      return "双方冲突";
    case "different":
      return "两端不同";
  }
}

export default function CloudSlotReview({
  slot,
  disabled,
  onBusyChange,
  onLoaded,
  onResolved,
}: {
  slot: CloudSlot;
  disabled?: boolean;
  onBusyChange?: (busy: boolean) => void;
  onLoaded?: (preview: SlotPreview) => void;
  onResolved?: (slots: CloudSlotInfo[]) => void;
}) {
  const [preview, setPreview] = useState<SlotPreview | null>(null);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const [notice, setNotice] = useState("");
  const [revision, setRevision] = useState(0);
  const [selectedPath, setSelectedPath] = useState("");
  const [showSame, setShowSame] = useState(false);
  const [choices, setChoices] = useState<Record<string, "local" | "cloud">>({});
  const [dbChoice, setDbChoice] = useState<"local" | "cloud">("cloud");
  const [confirmReplaceAll, setConfirmReplaceAll] = useState(false);

  const isDb = slot === "triggers" || slot === "similarity";

  useEffect(() => {
    let cancelled = false;
    setBusy(true);
    setError("");
    setNotice("");
    setConfirmReplaceAll(false);
    void previewCloudSlot(slot)
      .then((data) => {
        if (cancelled) return;
        setPreview(data);
        onLoaded?.(data);
        const initChoices: Record<string, "local" | "cloud"> = {};
        for (const f of data.files) {
          if (f.active && f.status !== "same") {
            initChoices[f.path] =
              f.status === "cloud_modified" || f.status === "cloud_only"
                ? "cloud"
                : "local";
          }
        }
        setChoices(initChoices);
        setDbChoice(data.cloudHash ? "cloud" : "local");
        const firstDiff =
          data.files.find((f) => f.status !== "same") ?? data.files[0];
        setSelectedPath(firstDiff?.path ?? "");
      })
      .catch((err) => {
        if (!cancelled) setError(String(err));
      })
      .finally(() => {
        if (!cancelled) setBusy(false);
      });
    return () => {
      cancelled = true;
    };
  }, [slot, revision, onLoaded]);

  useEffect(() => {
    onBusyChange?.(busy);
    return () => onBusyChange?.(false);
  }, [busy, onBusyChange]);

  const visibleFiles = useMemo(() => {
    if (!preview) return [];
    return preview.files.filter(
      (f) => showSame || f.status !== "same" || f.active,
    );
  }, [preview, showSame]);

  const activeChoiceFiles = useMemo(
    () =>
      preview?.files.filter((f) => f.active && f.status !== "same") ?? [],
    [preview],
  );

  const activeFile =
    visibleFiles.find((f) => f.path === selectedPath) ?? visibleFiles[0] ?? null;

  async function runAction(
    resolution: Parameters<typeof resolveCloudSlot>[1],
    label: string,
  ) {
    setBusy(true);
    setError("");
    setNotice("");
    try {
      const result = await resolveCloudSlot(slot, resolution);
      setNotice(
        `${label}完成${result.warnings.length ? `；${result.warnings.join("；")}` : ""}`,
      );
      onResolved?.(result.slots);
      setRevision((v) => v + 1);
    } catch (err) {
      setError(`${label}失败：${String(err)}`);
    } finally {
      setBusy(false);
    }
  }

  if (isDb) {
    const destructive = dbChoice === "cloud" && Boolean(preview?.replaceAll);
    return (
      <section className="cloud-ranking-review" aria-busy={busy}>
        <div className="cloud-ranking-toolbar">
          <div>
            <h4>选择{cloudSlotLabel(slot)}来源</h4>
            <p>
              {preview?.cloudUpdatedAt
                ? `云端版本 #${preview.cloudRev} · ${new Date(preview.cloudUpdatedAt).toLocaleString("zh-CN", { hour12: false })}`
                : "云端暂无该快照"}
            </p>
          </div>
          <button
            type="button"
            disabled={busy || disabled}
            onClick={() => setRevision((v) => v + 1)}
          >
            刷新
          </button>
        </div>

        {busy ? <p className="cloud-notice cloud-progress">正在读取并校验快照…</p> : null}
        {error ? <p className="cloud-error" role="alert">{error}</p> : null}
        {notice ? <p className="cloud-notice" role="status">{notice}</p> : null}

        {preview ? (
          <>
            <div className="cloud-ranking-local-summary">
              <span>本地历史</span>
              <strong>{preview.localDates.length} 个交易日</strong>
              <span>
                {preview.localDates.length
                  ? `${preview.localDates[0]} — ${preview.localDates.at(-1)}`
                  : "暂无本地结果"}
              </span>
            </div>

            <div className="cloud-ranking-sources">
              <article
                className={`cloud-ranking-source${dbChoice === "local" ? " is-selected" : ""}${!preview.localHash ? " is-unavailable" : ""}`}
              >
                <label className="cloud-ranking-source-choice">
                  <input
                    type="radio"
                    name={`db-source-${slot}`}
                    checked={dbChoice === "local"}
                    disabled={!preview.localHash}
                    onChange={() => setDbChoice("local")}
                  />
                  <span>
                    <strong>使用本机结果并上传</strong>
                    <small>保留本机历史，将最新快照发布到云端</small>
                  </span>
                  <em>{preview.localHash ? "可上传" : "无数据"}</em>
                </label>
                {preview.localDates.length > 0 ? (
                  <div className="cloud-ranking-source-body">
                    <div className="cloud-ranking-dates">
                      {preview.localDates.slice(-5).map((d) => (
                        <span key={d}>{d}</span>
                      ))}
                    </div>
                  </div>
                ) : null}
              </article>

              <article
                className={`cloud-ranking-source${dbChoice === "cloud" ? " is-selected" : ""}${!preview.cloudHash ? " is-unavailable" : ""}`}
              >
                <label className="cloud-ranking-source-choice">
                  <input
                    type="radio"
                    name={`db-source-${slot}`}
                    checked={dbChoice === "cloud"}
                    disabled={!preview.cloudHash}
                    onChange={() => setDbChoice("cloud")}
                  />
                  <span>
                    <strong>下载云端快照</strong>
                    <small>
                      {preview.replaceAll
                        ? "策略快照不同或来源未知，需整库替换本地历史"
                        : "按云端包含的日期更新本地"}
                    </small>
                  </span>
                  <em className={preview.replaceAll ? "is-destructive" : ""}>
                    {preview.cloudHash
                      ? preview.replaceAll
                        ? "整库替换"
                        : "按日更新"
                      : "无数据"}
                  </em>
                </label>
                {preview.cloudDates.length > 0 ? (
                  <div className="cloud-ranking-source-body">
                    <div className="cloud-ranking-dates">
                      {preview.cloudDates.map((d) => (
                        <span key={d}>{d}</span>
                      ))}
                    </div>
                  </div>
                ) : null}
              </article>
            </div>

            <div className={`cloud-ranking-decision${destructive ? " is-destructive" : ""}`}>
              <h4>
                {dbChoice === "local"
                  ? "确认上传本机快照到云端"
                  : destructive
                    ? "确认清空本地全部触发历史并采用云端"
                    : "确认下载云端快照到本地"}
              </h4>
              {destructive ? (
                <label className="cloud-ranking-confirm">
                  <input
                    type="checkbox"
                    checked={confirmReplaceAll}
                    onChange={(e) => setConfirmReplaceAll(e.target.checked)}
                  />
                  <span>
                    我已知晓：本地共 {preview.localDates.length} 个结果日，与云端策略不同或来源未知，采用云端将删除本地全部触发历史且不创建备份。
                  </span>
                </label>
              ) : null}
              <button
                type="button"
                className={`cloud-ranking-submit${destructive ? " is-destructive" : ""}`}
                disabled={
                  busy ||
                  disabled ||
                  (dbChoice === "local" ? !preview.localHash : !preview.cloudHash) ||
                  (destructive && !confirmReplaceAll)
                }
                onClick={() =>
                  void runAction(
                    dbChoice === "local"
                      ? { action: "uploadLocal" }
                      : { action: "downloadCloud", confirmReplaceAll },
                    dbChoice === "local" ? "上传本机快照" : "下载云端快照",
                  )
                }
              >
                {dbChoice === "local" ? "确认上传到云端" : "确认下载到本地"}
              </button>
            </div>
          </>
        ) : null}
      </section>
    );
  }

  return (
    <section className="cloud-data-review" aria-busy={busy}>
      <div className="cloud-review-toolbar">
        <label className="cloud-review-filter">
          <input
            type="checkbox"
            checked={showSame}
            onChange={(e) => setShowSame(e.target.checked)}
          />
          <span>显示未变化文件</span>
        </label>
        <div className="cloud-sync-actions">
          <button
            type="button"
            disabled={busy || disabled}
            onClick={() => setRevision((v) => v + 1)}
          >
            刷新差异
          </button>
        </div>
      </div>

      {busy ? <p className="cloud-notice cloud-progress">正在读取并比对文件内容…</p> : null}
      {error ? <p className="cloud-error" role="alert">{error}</p> : null}
      {notice ? <p className="cloud-notice" role="status">{notice}</p> : null}

      {preview && !preview.baseAvailable ? (
        <p className="cloud-watch-hint">
          本机暂无上次同步基线缓存，仅展示两端当前差异，不按时间猜测哪端更新。
        </p>
      ) : null}

      {preview && visibleFiles.length === 0 ? (
        <p className="cloud-notice">两端文件内容完全一致，无需合并。</p>
      ) : null}

      {preview && visibleFiles.length > 0 ? (
        <>
          <div className="cloud-review-files">
            {visibleFiles.map((file) => (
              <button
                key={file.path}
                type="button"
                className={activeFile?.path === file.path ? "is-selected" : ""}
                onClick={() => setSelectedPath(file.path)}
              >
                <code>{cloudMemberLabel(file.path)}</code>
                <span>{statusBadge(file.status)}</span>
              </button>
            ))}
          </div>

          {activeFile ? (
            <div className="cloud-review-content">
              <strong>{cloudMemberLabel(activeFile.path)}</strong>
              <SideBySideDiff
                before={activeFile.localText}
                after={activeFile.cloudText}
                beforeLabel="本地当前"
                afterLabel="云端当前"
              />
            </div>
          ) : null}
        </>
      ) : null}

      {preview ? (
        <div className="cloud-strategy-resolution">
          {activeChoiceFiles.length > 0 ? (
            <>
              <p>
                按文件选择合并后启用的版本
                {slot === "strategies"
                  ? "（未选中的活动策略自动另存为备份，两端历史备份自动取并集）"
                  : ""}
                ：
              </p>
              {activeChoiceFiles.map((file) => {
                const chosen = choices[file.path] ?? "local";
                return (
                  <fieldset key={file.path} className="cloud-strategy-choice">
                    <legend>{cloudMemberLabel(file.path)}</legend>
                    <p>当前状态：{statusBadge(file.status)}</p>
                    <div className="cloud-strategy-choice-options">
                      <label className={chosen === "local" ? "is-selected" : ""}>
                        <input
                          type="radio"
                          name={`choice-${file.path}`}
                          checked={chosen === "local"}
                          onChange={() =>
                            setChoices((prev) => ({
                              ...prev,
                              [file.path]: "local",
                            }))
                          }
                        />
                        <span>
                          <strong>保留本地版本</strong>
                          <small>
                            {file.localText === null
                              ? "本地无此文件"
                              : `${file.localText.split("\n").length} 行`}
                          </small>
                        </span>
                      </label>
                      <label className={chosen === "cloud" ? "is-selected" : ""}>
                        <input
                          type="radio"
                          name={`choice-${file.path}`}
                          checked={chosen === "cloud"}
                          onChange={() =>
                            setChoices((prev) => ({
                              ...prev,
                              [file.path]: "cloud",
                            }))
                          }
                        />
                        <span>
                          <strong>采用云端版本</strong>
                          <small>
                            {file.cloudText === null
                              ? "云端无此文件"
                              : `${file.cloudText.split("\n").length} 行`}
                          </small>
                        </span>
                      </label>
                    </div>
                  </fieldset>
                );
              })}
            </>
          ) : null}

          <div className="cloud-strategy-confirm">
            <div className="cloud-sync-actions">
              <button
                className="settings-secondary-btn"
                type="button"
                disabled={busy || disabled || !preview.localHash}
                onClick={() => void runAction({ action: "uploadLocal" }, "整组上传")}
              >
                整组上传覆盖云端
              </button>
              <button
                className="settings-secondary-btn"
                type="button"
                disabled={busy || disabled || !preview.cloudHash}
                onClick={() => void runAction({ action: "downloadCloud" }, "整组下载")}
              >
                整组下载覆盖本地
              </button>
            </div>
            {activeChoiceFiles.length > 0 ? (
              <button
                className="settings-primary-btn"
                type="button"
                disabled={busy || disabled}
                onClick={() =>
                  void runAction(
                    { action: "mergeFiles", choices },
                    "按所选来源合并并同步",
                  )
                }
              >
                按所选来源合并并同步
              </button>
            ) : null}
          </div>
        </div>
      ) : null}
    </section>
  );
}
