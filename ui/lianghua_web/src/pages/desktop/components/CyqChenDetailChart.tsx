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
  onSelectTradeDate,
}: {
  ref: Ref<DetailChartHandle>;
  data: CyqChenSingleStockData;
  selectedTradeDate: string;
  onSelectTradeDate: (date: string) => void;
}) {
  const cardRef = useRef<HTMLElement>(null);
  const scrollRef = useRef(null);
  const [pendingInterval, setPendingInterval] =
    useState<Parameters<typeof DetailChart>[0]["pendingIntervalRestore"]>(null);
  const [, setActiveInterval] =
    useState<Parameters<typeof DetailChart>[0]["pendingIntervalRestore"]>(null);
  const [sourceHolder, setSourceHolder] = useState<"main" | "retail">("main");
  const sourceDay = data.attribution?.days.find(
    (day) => day.tradeDate === selectedTradeDate,
  );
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
    <>
      <DetailChart
        ref={ref}
        kline={kline}
        sourcePathTrimmed=""
        resolvedTsCode={data.resolvedTsCode}
        resolvedTradeDate={data.endDate}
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
      {data.attribution ? (
        <section className="cyq-chen-source-data" aria-label="筹码来源数据">
          <header>
            <div>
              <h4>{sourceHolder === "main" ? "主力" : "散户"}筹码来源</h4>
              <p>
                {selectedTradeDate} · 留存基准 {data.attribution.anchorDate} ·
                单位：每100份模型库存
              </p>
            </div>
            <select
              aria-label="筹码来源持有方"
              value={sourceHolder}
              onChange={(event) =>
                setSourceHolder(event.target.value as "main" | "retail")
              }
            >
              <option value="main">主力</option>
              <option value="retail">散户</option>
            </select>
          </header>
          {data.attribution.unavailableReason ? (
            <p className="cyq-chen-error">
              {data.attribution.unavailableReason}
            </p>
          ) : null}
          {sourceDay ? (
            <div className="cyq-chen-source-table-wrap">
              <table>
                <thead>
                  <tr>
                    <th>建仓来源</th>
                    <th>当前库存</th>
                    <th>原批次剩余</th>
                    <th>后续补入</th>
                    <th>当日买入</th>
                    <th>当日卖出</th>
                  </tr>
                </thead>
                <tbody>
                  {sourceDay.sources
                    .filter((source) => source.holder === sourceHolder)
                    .map((source, index) => (
                      <tr key={`${source.ruleIndex ?? source.kind}-${index}`}>
                        <th scope="row">
                          {source.name}
                          {source.kind === "initial" ? (
                            <small>起点前来源未知</small>
                          ) : null}
                        </th>
                        <td>
                          <strong>{source.remaining.toFixed(2)}</strong>
                        </td>
                        <td>
                          {source.oldRemaining == null
                            ? "—"
                            : source.oldRemaining.toFixed(2)}
                          <small>
                            {source.anchorMass != null &&
                            source.anchorMass > 0 &&
                            source.oldRemaining != null
                              ? `留存 ${((source.oldRemaining / source.anchorMass) * 100).toFixed(1)}% · 基准 ${source.anchorMass.toFixed(2)}`
                              : "无基准库存"}
                          </small>
                        </td>
                        <td>
                          {source.addedRemaining == null
                            ? "—"
                            : source.addedRemaining.toFixed(2)}
                        </td>
                        <td>
                          {source.bought.toFixed(2)}
                          <small>
                            累计{" "}
                            {source.kind === "initial"
                              ? "—"
                              : source.totalBought.toFixed(2)}
                          </small>
                        </td>
                        <td>
                          {source.sold.toFixed(2)}
                          <small>累计 {source.totalSold.toFixed(2)}</small>
                        </td>
                      </tr>
                    ))}
                </tbody>
              </table>
            </div>
          ) : (
            <p>当前日期没有来源数据。</p>
          )}
          <p className="cyq-chen-source-note">
            随主图选中日期更新。原批次与基准日后的补入分别维护；初始未知库存单列，累计买卖包含预热过程。
          </p>
        </section>
      ) : null}
    </>
  );
}
