import { useRef, useState } from "react";

export type ColumnPickerOption<K extends string> = {
  readonly key: K;
  readonly label: string;
};

type ColumnOrderPickerProps<K extends string> = {
  title: string;
  options: readonly ColumnPickerOption<K>[];
  order: readonly K[];
  visibleSet: ReadonlySet<K>;
  forcedVisibleKeys?: ReadonlySet<K>;
  isDefaultOrder: boolean;
  onToggle: (key: K, checked: boolean) => void;
  onChangeOrder: (nextOrder: K[]) => void;
  onSelectAll: () => void;
  onClearAll: () => void;
  onResetOrder: () => void;
  hint?: string;
};

function moveItem<T>(list: readonly T[], fromIndex: number, toIndex: number): T[] {
  if (
    fromIndex === toIndex ||
    fromIndex < 0 ||
    toIndex < 0 ||
    fromIndex >= list.length ||
    toIndex >= list.length
  ) {
    return [...list];
  }
  const next = [...list];
  const [moved] = next.splice(fromIndex, 1);
  next.splice(toIndex, 0, moved);
  return next;
}

export default function ColumnOrderPicker<K extends string>({
  title,
  options,
  order,
  visibleSet,
  forcedVisibleKeys,
  isDefaultOrder,
  onToggle,
  onChangeOrder,
  onSelectAll,
  onClearAll,
  onResetOrder,
  hint,
}: ColumnOrderPickerProps<K>) {
  const [draggingKey, setDraggingKey] = useState<K | null>(null);
  const rowRefs = useRef<Map<K, HTMLDivElement>>(new Map());
  const activePointerIdRef = useRef<number | null>(null);
  const latestOrderRef = useRef<readonly K[]>(order);
  latestOrderRef.current = order;

  const labelMap = new Map<K, string>();
  for (const option of options) {
    labelMap.set(option.key, option.label);
  }

  let visibleRank = 0;
  const visibleRankMap = new Map<K, number>();
  for (const key of order) {
    if (visibleSet.has(key) || forcedVisibleKeys?.has(key)) {
      visibleRank += 1;
      visibleRankMap.set(key, visibleRank);
    }
  }

  const totalCount = order.length;
  const checkedCount = order.filter((key) => visibleSet.has(key)).length;

  const handleDragStart = (
    key: K,
    event: React.PointerEvent<HTMLButtonElement>,
  ) => {
    if (event.button !== 0 && event.pointerType === "mouse") return;
    event.preventDefault();
    event.currentTarget.setPointerCapture(event.pointerId);
    activePointerIdRef.current = event.pointerId;
    setDraggingKey(key);
  };

  const handleDragMove = (
    key: K,
    event: React.PointerEvent<HTMLButtonElement>,
  ) => {
    if (
      draggingKey !== key ||
      activePointerIdRef.current !== event.pointerId
    ) {
      return;
    }

    const currentOrder = latestOrderRef.current;
    const fromIndex = currentOrder.indexOf(key);
    if (fromIndex < 0) return;

    const pointerY = event.clientY;
    let targetIndex = fromIndex;

    for (let i = 0; i < currentOrder.length; i += 1) {
      const itemKey = currentOrder[i];
      if (itemKey === key) continue;
      const el = rowRefs.current.get(itemKey);
      if (!el) continue;
      const rect = el.getBoundingClientRect();
      const midY = rect.top + rect.height / 2;
      if (i < fromIndex && pointerY < midY) {
        targetIndex = i;
        break;
      }
      if (i > fromIndex && pointerY > midY) {
        targetIndex = i;
      }
    }

    if (targetIndex !== fromIndex) {
      onChangeOrder(moveItem(currentOrder, fromIndex, targetIndex));
    }
  };

  const handleDragEnd = (event: React.PointerEvent<HTMLButtonElement>) => {
    if (activePointerIdRef.current !== event.pointerId) return;
    if (event.currentTarget.hasPointerCapture(event.pointerId)) {
      event.currentTarget.releasePointerCapture(event.pointerId);
    }
    activePointerIdRef.current = null;
    setDraggingKey(null);
  };

  return (
    <div className="all-market-column-picker">
      <div className="all-market-column-picker-head">
        <span className="all-market-column-picker-title">
          {title}
          <em className="all-market-column-picker-count">
            {checkedCount}/{totalCount}
          </em>
        </span>
        <div className="all-market-column-picker-actions">
          <button
            type="button"
            className="all-market-column-picker-btn"
            disabled={checkedCount === totalCount}
            onClick={onSelectAll}
          >
            全选
          </button>
          <button
            type="button"
            className="all-market-column-picker-btn"
            disabled={checkedCount === 0}
            onClick={onClearAll}
          >
            全不选
          </button>
          <button
            type="button"
            className="all-market-column-picker-btn"
            disabled={isDefaultOrder}
            onClick={onResetOrder}
          >
            重置顺序
          </button>
        </div>
      </div>

      <div className="all-market-column-list" role="list">
        {order.map((key, index) => {
          const label = labelMap.get(key) ?? key;
          const checked = visibleSet.has(key);
          const forcedVisible = !checked && Boolean(forcedVisibleKeys?.has(key));
          const rank = visibleRankMap.get(key);
          const isDragging = draggingKey === key;

          return (
            <div
              key={key}
              ref={(node) => {
                if (node) {
                  rowRefs.current.set(key, node);
                } else {
                  rowRefs.current.delete(key);
                }
              }}
              role="listitem"
              className={`all-market-column-row${
                checked || forcedVisible ? " is-checked" : ""
              }${isDragging ? " is-dragging" : ""}`}
            >
              <button
                type="button"
                className="all-market-column-drag-handle"
                aria-label={`拖动调整 ${label} 顺序`}
                title="按住上下拖动调整顺序"
                onPointerDown={(event) => handleDragStart(key, event)}
                onPointerMove={(event) => handleDragMove(key, event)}
                onPointerUp={handleDragEnd}
                onPointerCancel={handleDragEnd}
              >
                <span aria-hidden="true">⋮⋮</span>
              </button>

              <label className="all-market-column-toggle">
                <input
                  type="checkbox"
                  checked={checked}
                  onChange={(event) => onToggle(key, event.target.checked)}
                />
                <span
                  className={`all-market-column-order-badge${
                    rank != null ? " is-active" : ""
                  }`}
                >
                  {rank ?? "–"}
                </span>
                <span className="all-market-column-label">{label}</span>
                {forcedVisible ? (
                  <span className="all-market-column-forced-tag">当前排序</span>
                ) : null}
              </label>

              <div className="all-market-column-move-actions">
                <button
                  type="button"
                  className="all-market-column-move-btn"
                  disabled={index === 0}
                  aria-label={`上移 ${label}`}
                  title="上移"
                  onClick={() => onChangeOrder(moveItem(order, index, index - 1))}
                >
                  ↑
                </button>
                <button
                  type="button"
                  className="all-market-column-move-btn"
                  disabled={index === order.length - 1}
                  aria-label={`下移 ${label}`}
                  title="下移"
                  onClick={() => onChangeOrder(moveItem(order, index, index + 1))}
                >
                  ↓
                </button>
              </div>
            </div>
          );
        })}
      </div>

      {hint ? (
        <small className="all-market-param-expression-hint">{hint}</small>
      ) : null}
    </div>
  );
}
