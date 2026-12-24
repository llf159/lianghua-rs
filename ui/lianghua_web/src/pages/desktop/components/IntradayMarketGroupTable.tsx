import { memo, useMemo, useState } from "react";
import {
  amount,
  percent,
  tone,
  type MarketGroup,
} from "../../../shared/intradayMarketGroups";
import "../css/IntradayMarketGroupTable.css";

type GroupSortKey = "change" | "weightedChange" | "triggerCount";

function IntradayMarketGroupTable({
  groups,
  selection,
  onSelect,
}: {
  groups: MarketGroup[];
  selection: { name: string; kind: MarketGroup["kind"] } | null;
  onSelect: (group: MarketGroup) => void;
}) {
  const [visibleCount, setVisibleCount] = useState(20);
  const [sortKey, setSortKey] = useState<GroupSortKey>("change");

  const sortedGroups = useMemo(() => {
    if (sortKey === "change") return groups;
    return [...groups].sort((a, b) => {
      if (sortKey === "triggerCount") {
        return (
          b.triggerCount - a.triggerCount ||
          b.change - a.change ||
          a.name.localeCompare(b.name, "zh-CN")
        );
      }
      const wa = a.weightedChange ?? Number.NEGATIVE_INFINITY;
      const wb = b.weightedChange ?? Number.NEGATIVE_INFINITY;
      return wb - wa || b.change - a.change || a.name.localeCompare(b.name, "zh-CN");
    });
  }, [groups, sortKey]);

  const toggleSort = (key: GroupSortKey) => {
    setSortKey((prev) => (prev === key ? "change" : key));
  };

  return (
    <div className="intraday-group-scroll">
      <table className="intraday-group-table">
        <thead>
          <tr>
            <th>组合</th>
            <th>
              <button
                type="button"
                className={`intraday-group-sort-btn${sortKey === "change" ? " is-active" : ""}`}
                onClick={() => setSortKey("change")}
              >
                等权涨幅{sortKey === "change" ? " ↓" : ""}
              </button>
            </th>
            <th title="按总市值加权：Σ(涨幅 × 总市值) ÷ Σ总市值；仅计入总市值有效且大于零的股票，无有效市值时显示 —">
              <button
                type="button"
                className={`intraday-group-sort-btn${sortKey === "weightedChange" ? " is-active" : ""}`}
                onClick={() => toggleSort("weightedChange")}
              >
                加权涨幅{sortKey === "weightedChange" ? " ↓" : ""}
              </button>
            </th>
            <th>上涨 / 成分</th>
            <th title="该分类下当日带机会策略触发的股票数（点击表头按触发数排序）">
              <button
                type="button"
                className={`intraday-group-sort-btn${sortKey === "triggerCount" ? " is-active" : ""}`}
                onClick={() => toggleSort("triggerCount")}
              >
                机会触发数{sortKey === "triggerCount" ? " ↓" : ""}
              </button>
            </th>
            <th>领涨股</th>
          </tr>
        </thead>
        <tbody>
          {sortedGroups.slice(0, visibleCount).map((group, index) => {
            const triggerRatio =
              group.rows.length > 0
                ? ((group.triggerCount / group.rows.length) * 100).toFixed(1)
                : "0.0";
            return (
              <tr
                key={group.name}
                className={
                  selection?.name === group.name && selection.kind === group.kind
                    ? "is-selected"
                    : ""
                }
              >
                <td>
                  <button
                    className="intraday-group-select"
                    onClick={() => onSelect(group)}
                    aria-pressed={
                      selection?.name === group.name &&
                      selection.kind === group.kind
                    }
                  >
                    <span className="intraday-group-position">{index + 1}</span>
                    {group.name}
                  </button>
                </td>
                <td
                  className={tone(group.change)}
                  title={`中位数 ${percent(group.median)} · 成交额 ${amount(group.amount)}`}
                >
                  {percent(group.change)}
                </td>
                <td className={tone(group.weightedChange)}>
                  {percent(group.weightedChange)}
                </td>
                <td>
                  <span className="intraday-group-breadth">
                    <span
                      style={{
                        width: `${(group.rising / group.rows.length) * 100}%`,
                      }}
                    />
                  </span>
                  <span>
                    {group.rising} / {group.rows.length}
                  </span>
                </td>
                <td
                  title={`机会触发 ${group.triggerCount} / ${group.rows.length} 只 (${triggerRatio}%)`}
                >
                  {group.triggerCount > 0 ? (
                    <span className="intraday-group-trigger-badge">
                      {group.triggerCount}
                    </span>
                  ) : (
                    <span className="intraday-group-trigger-zero">0</span>
                  )}
                </td>
                <td>
                  <span>{group.leader.name}</span>
                  <small className={tone(group.leader.realtime_change_pct)}>
                    {percent(group.leader.realtime_change_pct)}
                  </small>
                </td>
              </tr>
            );
          })}
        </tbody>
      </table>
      {sortedGroups.length === 0 ? (
        <div className="intraday-group-empty">等待有效行情与分类信息</div>
      ) : null}
      {sortedGroups.length > visibleCount ? (
        <button
          className="intraday-group-more"
          onClick={() => setVisibleCount((count) => count + 20)}
        >
          已显示 {visibleCount} / {sortedGroups.length}个组合 · 查看更多
        </button>
      ) : null}
    </div>
  );
}

export default memo(IntradayMarketGroupTable);
