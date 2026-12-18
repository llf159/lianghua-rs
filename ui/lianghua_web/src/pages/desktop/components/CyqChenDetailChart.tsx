import { useMemo, useRef, useState, type Ref } from "react";
import { DetailChart, type DetailChartHandle } from "./DetailChart";
import type { CyqChenSingleStockData } from "../../../apis/cyqChen";
import type {
  DetailKlinePayload,
  StockDetailCyqData,
} from "../../../apis/details";

export default function CyqChenDetailChart({
  ref,
  data,
  selectedTradeDate,
  anchorTradeDate,
  onSelectTradeDate,
}: {
  ref: Ref<DetailChartHandle>;
  data: CyqChenSingleStockData;
  selectedTradeDate: string;
  anchorTradeDate?: string;
  onSelectTradeDate: (date: string) => void;
}) {
  const cardRef = useRef<HTMLElement>(null);
  const scrollRef = useRef(null);
  const [pendingInterval, setPendingInterval] =
    useState<Parameters<typeof DetailChart>[0]["pendingIntervalRestore"]>(null);
  const [, setActiveInterval] =
    useState<Parameters<typeof DetailChart>[0]["pendingIntervalRestore"]>(null);

  const kline = useMemo<DetailKlinePayload>(
    () => ({
      ...data.klinePayload,
      items: data.klinePayload?.items?.length
        ? data.klinePayload.items
        : data.kline.map((row) => ({
            trade_date: row.tradeDate,
            open: row.open,
            high: row.high,
            low: row.low,
            close: row.close,
            tor: row.turnoverRate,
          })),
      watermark_name: data.klinePayload?.watermark_name || data.resolvedTsCode,
      watermark_code: data.klinePayload?.watermark_code || data.resolvedTsCode,
    }),
    [data],
  );
  const snapshotIndex = Math.max(
    0,
    data.snapshots.findIndex(
      (snapshot) => snapshot.tradeDate === selectedTradeDate,
    ),
  );
  const snapshotWindowStart = Math.max(
    0,
    Math.floor(snapshotIndex / 60) * 60 - 60,
  );
  const snapshotWindowEnd = Math.min(
    data.snapshots.length,
    snapshotWindowStart + 180,
  );
  const cyq = useMemo<StockDetailCyqData>(
    () => ({
      resolved_ts_code: data.resolvedTsCode,
      model: "chen",
      has_earlier_snapshots: snapshotWindowStart > 0,
      has_later_snapshots: snapshotWindowEnd < data.snapshots.length,
      cost_series: data.snapshots.flatMap((snapshot) => {
        if (!snapshot.tradeDate) {
          return [];
        }
        const mainAvgCost =
          typeof snapshot.mainAvgCost === "number" &&
          Number.isFinite(snapshot.mainAvgCost) &&
          snapshot.mainAvgCost > 0
            ? snapshot.mainAvgCost
            : null;
        const mainKnownTotal =
          typeof snapshot.mainKnownTotal === "number" &&
          Number.isFinite(snapshot.mainKnownTotal) &&
          snapshot.mainKnownTotal >= 0
            ? snapshot.mainKnownTotal
            : null;
        return mainAvgCost !== null || mainKnownTotal !== null
          ? [
              {
                trade_date: snapshot.tradeDate,
                main_avg_cost: mainAvgCost,
                main_known_total: mainKnownTotal,
              },
            ]
          : [];
      }),
      snapshots: data.snapshots
        .slice(snapshotWindowStart, snapshotWindowEnd)
        .flatMap((snapshot) =>
          snapshot.tradeDate
            ? [
                {
                  trade_date: snapshot.tradeDate,
                  close: snapshot.close,
                  min_price: snapshot.minPrice,
                  max_price: snapshot.maxPrice,
                  main_total: snapshot.mainTotal,
                  retail_total: snapshot.retailTotal,
                  total_chips: snapshot.totalChips,
                  total_profit_ratio: snapshot.totalProfitRatio,
                  total_trapped_ratio: snapshot.totalTrappedRatio,
                  main_profit_ratio: snapshot.mainProfitRatio,
                  main_trapped_ratio: snapshot.mainTrappedRatio,
                  main_avg_cost: snapshot.mainAvgCost,
                  main_known_total: snapshot.mainKnownTotal,
                  main_cost_gap: snapshot.mainCostGap,
                  upper_cost_burden: snapshot.upperCostBurden,
                  chip_peak_price: snapshot.chipPeakPrice,
                  percent_70_price_low: snapshot.percent70.priceLow,
                  percent_70_price_high: snapshot.percent70.priceHigh,
                  percent_70_concentration: snapshot.percent70.concentration,
                  percent_90_price_low: snapshot.percent90.priceLow,
                  percent_90_price_high: snapshot.percent90.priceHigh,
                  percent_90_concentration: snapshot.percent90.concentration,
                  bins: snapshot.bins.map((bin) => ({
                    price: bin.price,
                    price_low: bin.priceLow,
                    price_high: bin.priceHigh,
                    chip: bin.totalChip,
                    chip_pct: (bin.totalChip / snapshot.totalChips) * 100,
                    main_chip: bin.mainChip,
                    retail_chip: bin.retailChip,
                    total_chip: bin.totalChip,
                    main_chip_pct: (bin.mainChip / snapshot.totalChips) * 100,
                    retail_chip_pct:
                      (bin.retailChip / snapshot.totalChips) * 100,
                  })),
                },
              ]
            : [],
        ),
    }),
    [data, snapshotWindowStart, snapshotWindowEnd],
  );
  return (
    <DetailChart
      ref={ref}
      kline={kline}
      sourcePathTrimmed=""
      resolvedTsCode={data.resolvedTsCode}
      resolvedTradeDate={anchorTradeDate || data.endDate}
      quoteTradeDate={null}
      overviewName={kline.watermark_name}
      watermarkConcept=""
      detailLoading={false}
      detailIndicatorsLoading={false}
      detailIndicatorsNotice=""
      pendingIntervalRestore={pendingInterval}
      setPendingIntervalRestore={setPendingInterval}
      setActiveIntervalContext={setActiveInterval}
      chartCardRef={cardRef}
      pendingPageScrollRef={scrollRef}
      watchActions={null}
      watchNotes={null}
      chipData={cyq}
      onSelectedDateChange={onSelectTradeDate}
    />
  );
}
