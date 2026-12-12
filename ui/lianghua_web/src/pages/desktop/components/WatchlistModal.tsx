import { useEffect, useMemo, useState } from "react";
import { normalizeTsCode } from "../../../shared/stockCode";
import { readWatchObserveRowsFromCache } from "../../../shared/watchObserve";
import "../css/WatchlistModal.css";

type WatchlistModalProps = {
  open: boolean;
  sourcePath: string;
  currentCodes: string[];
  onChangeCodes: (codes: string[]) => void;
  onClose: () => void;
};

function parseRawCodes(raw: string): { valid: string[]; invalid: string[] } {
  const parts = raw
    .split(/[\s,;|，；、\n]+/)
    .map((item) => item.trim())
    .filter((item) => item !== "");

  const valid: string[] = [];
  const invalid: string[] = [];
  const seen = new Set<string>();

  for (const part of parts) {
    const code = normalizeTsCode(part);
    if (!code) {
      invalid.push(part);
      continue;
    }
    if (!seen.has(code)) {
      seen.add(code);
      valid.push(code);
    }
  }

  return { valid, invalid };
}

function codesToText(codes: string[]): string {
  return codes.join(" ");
}

export default function WatchlistModal({
  open,
  currentCodes,
  onChangeCodes,
  onClose,
}: WatchlistModalProps) {
  const [draftText, setDraftText] = useState(() => codesToText(currentCodes));
  const [sourceMessage, setSourceMessage] = useState("");

  const parseResult = useMemo(() => parseRawCodes(draftText), [draftText]);
  const currentCount = parseResult.valid.length;

  useEffect(() => {
    if (!open) return;
    setDraftText(codesToText(currentCodes));
    setSourceMessage("");
  }, [currentCodes, open]);

  if (!open) return null;

  function saveCodes(nextCodes = parseResult.valid) {
    onChangeCodes(nextCodes);
    setDraftText(codesToText(nextCodes));
  }

  function handleClear() {
    saveCodes([]);
  }

  function handleImportWatchObserve() {
    const nextCodes = Array.from(
      new Set(
        readWatchObserveRowsFromCache()
          .map((row) => row.tsCode)
          .filter((code) => code !== ""),
      ),
    );

    saveCodes(nextCodes);
    setSourceMessage(`已从自选导入 ${nextCodes.length} 只。`);
  }

  function handleSave() {
    saveCodes();
    onClose();
  }

  return (
    <div className="watchlist-modal-mask" onClick={onClose}>
      <div
        className="watchlist-modal"
        role="dialog"
        onClick={(event) => event.stopPropagation()}
      >
        <div className="watchlist-modal-head">
          <div>
            <h4>名单管理</h4>
            <p>当前待保存 {currentCount} 只，保存后用于监控页面的自选筛选。</p>
          </div>
          <button
            type="button"
            className="watchlist-modal-close"
            onClick={onClose}
          >
            关闭
          </button>
        </div>

        <div className="watchlist-modal-summary watchlist-modal-section">
          <div>
            <strong>{currentCount}</strong>
            <span>有效代码</span>
          </div>
          <div>
            <strong>{parseResult.invalid.length}</strong>
            <span>无法识别</span>
          </div>
        </div>

        <div className="watchlist-modal-section watchlist-modal-panel">
          <div className="watchlist-modal-panel-head">
            <label className="watchlist-modal-label">批量编辑</label>
            <span>支持逗号、空格、换行和中文分隔符</span>
          </div>
          <textarea
            className="watchlist-modal-textarea"
            value={draftText}
            onChange={(event) => setDraftText(event.target.value)}
            placeholder={
              "示例：000001.SZ 600000.SH 300750.SZ\n也支持逗号、分号、换行"
            }
            rows={6}
          />
          <div className="watchlist-modal-parse-feedback">
            {parseResult.valid.length > 0 ? (
              <span className="watchlist-parse-ok">
                已识别 {parseResult.valid.length} 只
              </span>
            ) : null}
            {parseResult.invalid.length > 0 ? (
              <span className="watchlist-parse-err">
                {parseResult.invalid.length} 个无法识别:{" "}
                {parseResult.invalid.join("、")}
              </span>
            ) : null}
          </div>
          {sourceMessage ? (
            <div className="watchlist-source-message">{sourceMessage}</div>
          ) : null}
        </div>

        <div className="watchlist-modal-actions">
          <div className="watchlist-modal-action-group">
            <button
              type="button"
              className="watchlist-modal-btn watchlist-modal-btn-secondary"
              onClick={handleClear}
            >
              清空名单
            </button>
            <button
              type="button"
              className="watchlist-modal-btn watchlist-modal-btn-secondary"
              onClick={handleImportWatchObserve}
            >
              从自选导入
            </button>
          </div>
          <div className="watchlist-modal-action-group">
            <button
              type="button"
              className="watchlist-modal-btn watchlist-modal-btn-secondary"
              onClick={onClose}
            >
              取消
            </button>
            <button
              type="button"
              className="watchlist-modal-btn watchlist-modal-btn-primary"
              onClick={handleSave}
            >
              保存名单
            </button>
          </div>
        </div>
      </div>
    </div>
  );
}
