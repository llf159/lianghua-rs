import { useEffect, useRef, useState } from "react";
import { createPortal } from "react-dom";
import {
  getIndexDetailKline,
  type IndexDetailKlineData,
} from "../../../apis/details";
import type { WatchObserveIndexRow } from "../../../apis/watchObserve";
import {
  DetailChart,
  type DetailChartHandle,
  type IntervalRestoreRequest,
  type ScrollSnapshot,
} from "./DetailChart";
import "../../../shared/detailsOverlay.css";

function formatNumber(value: number | null, digits = 2) {
  if (value === null || !Number.isFinite(value)) return "--";
  return Number.isInteger(value) ? String(value) : value.toFixed(digits);
}

function formatPercent(value: number | null) {
  if (value === null || !Number.isFinite(value)) return "--";
  return `${value.toFixed(2)}%`;
}

function getPercentClassName(value: number | null) {
  if (value === null || !Number.isFinite(value) || value === 0) {
    return "watch-observe-value-flat";
  }
  return value > 0 ? "watch-observe-value-up" : "watch-observe-value-down";
}

export default function IndexKlineModal({
  sourcePath,
  indexRow,
  indexRows,
  onSelectIndex,
  onClose,
}: {
  sourcePath: string;
  indexRow: WatchObserveIndexRow;
  indexRows: WatchObserveIndexRow[];
  onSelectIndex: (row: WatchObserveIndexRow) => void;
  onClose: () => void;
}) {
  const chartRef = useRef<DetailChartHandle | null>(null);
  const chartCardRef = useRef<HTMLElement | null>(null);
  const pendingPageScrollRef = useRef<ScrollSnapshot | null>(null);
  const [pendingIntervalRestore, setPendingIntervalRestore] =
    useState<IntervalRestoreRequest | null>(null);
  const [, setActiveIntervalContext] = useState<IntervalRestoreRequest | null>(
    null,
  );
  const [data, setData] = useState<IndexDetailKlineData | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState("");

  useEffect(() => {
    const onKeyDown = (event: KeyboardEvent) => {
      if (event.key === "Escape") {
        onClose();
      }
    };
    window.addEventListener("keydown", onKeyDown);
    return () => {
      window.removeEventListener("keydown", onKeyDown);
    };
  }, [onClose]);

  useEffect(() => {
    let cancelled = false;
    setLoading(true);
    setError("");
    setData(null);

    if (!sourcePath.trim()) {
      setLoading(false);
      setError("请先配置本地数据源目录");
      return;
    }

    void getIndexDetailKline({
      sourcePath: sourcePath.trim(),
      tsCode: indexRow.tsCode,
      name: indexRow.name,
      chartWindowDays: 280,
    })
      .then((result) => {
        if (!cancelled) {
          setData(result);
        }
      })
      .catch((loadError) => {
        if (!cancelled) {
          setError(String(loadError));
        }
      })
      .finally(() => {
        if (!cancelled) {
          setLoading(false);
        }
      });

    return () => {
      cancelled = true;
    };
  }, [indexRow.name, indexRow.tsCode, sourcePath]);

  if (typeof document === "undefined") {
    return null;
  }

  const availableIndices = indexRows.filter((item) => Boolean(item.dbTsCode));

  return createPortal(
    <div
      className="details-overlay-backdrop"
      onClick={onClose}
      role="presentation"
    >
      <div
        className="details-overlay-shell"
        onClick={(event) => event.stopPropagation()}
        role="dialog"
        aria-modal="true"
        aria-label={`${indexRow.name} 指数K线`}
      >
        <div className="details-overlay-toolbar watch-observe-index-modal-toolbar">
          <div className="watch-observe-index-modal-meta">
            <strong>{indexRow.name}</strong>
            <span className="watch-observe-index-modal-code">
              {indexRow.tsCode}
            </span>
            <strong className={getPercentClassName(indexRow.changePct)}>
              {formatPercent(indexRow.changePct)}
            </strong>
            <span className="watch-observe-index-modal-price">
              {formatNumber(indexRow.price)}
            </span>
          </div>

          {availableIndices.length > 1 ? (
            <div className="watch-observe-index-modal-switcher">
              {availableIndices.map((item) => (
                <button
                  key={item.tsCode}
                  type="button"
                  className={[
                    "watch-observe-index-switch-btn",
                    item.tsCode === indexRow.tsCode ? "is-active" : "",
                  ]
                    .filter(Boolean)
                    .join(" ")}
                  onClick={() => onSelectIndex(item)}
                >
                  {item.name}
                </button>
              ))}
            </div>
          ) : null}

          <button
            className="details-overlay-close"
            type="button"
            onClick={onClose}
          >
            关闭
          </button>
        </div>

        <div className="details-overlay-body" data-details-scroll-root="true">
          {error ? (
            <div className="watch-observe-empty">{error}</div>
          ) : (
            <DetailChart
              ref={chartRef}
              kline={data?.kline}
              sourcePathTrimmed=""
              resolvedTsCode={data?.resolved_ts_code || indexRow.tsCode}
              resolvedTradeDate={data?.resolved_trade_date || ""}
              quoteTradeDate={null}
              overviewName={indexRow.name}
              watermarkConcept=""
              detailLoading={loading}
              detailIndicatorsLoading={false}
              detailIndicatorsNotice={data?.indicators_notice || ""}
              pendingIntervalRestore={pendingIntervalRestore}
              setPendingIntervalRestore={setPendingIntervalRestore}
              setActiveIntervalContext={setActiveIntervalContext}
              chartCardRef={chartCardRef}
              pendingPageScrollRef={pendingPageScrollRef}
              watchActions={null}
              watchNotes={null}
            />
          )}
        </div>
      </div>
    </div>,
    document.body,
  );
}
