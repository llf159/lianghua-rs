import { useEffect, useMemo, useRef, useState, type CSSProperties } from 'react'
import { createPortal } from 'react-dom'
import { isStBoard } from './conceptExclusions'
import {
  BOARD_CATEGORY_OPTIONS,
  formatBoardSelectionLabel,
  normalizeBoardSelection,
  toggleBoardSelection,
  type BoardCategory,
} from './defaultBoardFilter'
import './boardMultiSelect.css'

export type BoardMultiSelectProps = {
  selectedBoards: readonly BoardCategory[]
  onChange: (nextBoards: BoardCategory[]) => void
  excludeStBoard?: boolean
  disabled?: boolean
  allLabel?: string
  ariaLabel?: string
  watchlistSelected?: boolean
  onSelectWatchlist?: () => void
}

export default function BoardMultiSelect({
  selectedBoards,
  onChange,
  excludeStBoard = false,
  disabled = false,
  allLabel = '全部',
  ariaLabel = '板块筛选',
  watchlistSelected = false,
  onSelectWatchlist,
}: BoardMultiSelectProps) {
  const triggerRef = useRef<HTMLButtonElement | null>(null)
  const popoverRef = useRef<HTMLDivElement | null>(null)
  const [open, setOpen] = useState(false)
  const [popoverStyle, setPopoverStyle] = useState<CSSProperties>({})

  const effectiveSelected = useMemo(
    () => normalizeBoardSelection(selectedBoards, excludeStBoard),
    [selectedBoards, excludeStBoard],
  )
  const availableBoards = useMemo(
    () =>
      excludeStBoard
        ? BOARD_CATEGORY_OPTIONS.filter((board) => !isStBoard(board))
        : [...BOARD_CATEGORY_OPTIONS],
    [excludeStBoard],
  )

  const displayLabel = watchlistSelected
    ? '自选'
    : formatBoardSelectionLabel(effectiveSelected, allLabel)
  const isAllSelected = !watchlistSelected && effectiveSelected.length === 0

  useEffect(() => {
    if (!open) return

    const updatePosition = () => {
      const rect = triggerRef.current?.getBoundingClientRect()
      if (!rect) return
      const popWidth = Math.max(220, Math.min(280, Math.round(rect.width)))
      const popHeight = 148
      const margin = 8
      const spaceBelow = window.innerHeight - rect.bottom
      const openAbove = spaceBelow < popHeight + margin && rect.top > spaceBelow
      const top = openAbove
        ? Math.max(margin, rect.top - popHeight - 4)
        : Math.min(window.innerHeight - popHeight - margin, rect.bottom + 4)
      const left = Math.max(
        margin,
        Math.min(rect.left, window.innerWidth - popWidth - margin),
      )
      setPopoverStyle({
        position: 'fixed',
        top: `${top}px`,
        left: `${left}px`,
        width: `${popWidth}px`,
      })
    }

    updatePosition()

    const onPointerDown = (event: MouseEvent) => {
      const target = event.target as Node | null
      if (
        target &&
        !triggerRef.current?.contains(target) &&
        !popoverRef.current?.contains(target)
      ) {
        setOpen(false)
      }
    }
    const onWindowKeyDown = (event: KeyboardEvent) => {
      if (event.key === 'Escape') {
        setOpen(false)
        triggerRef.current?.focus()
      }
    }

    window.addEventListener('resize', updatePosition)
    window.addEventListener('scroll', updatePosition, true)
    document.addEventListener('mousedown', onPointerDown)
    window.addEventListener('keydown', onWindowKeyDown)
    return () => {
      window.removeEventListener('resize', updatePosition)
      window.removeEventListener('scroll', updatePosition, true)
      document.removeEventListener('mousedown', onPointerDown)
      window.removeEventListener('keydown', onWindowKeyDown)
    }
  }, [open])

  return (
    <div className="bms-root">
      <button
        ref={triggerRef}
        type="button"
        className={`bms-trigger${open ? ' is-open' : ''}`}
        disabled={disabled}
        aria-label={ariaLabel}
        aria-haspopup="listbox"
        aria-expanded={open}
        title={displayLabel}
        onClick={() => setOpen((current) => !current)}
      >
        <span className="bms-trigger-text">{displayLabel}</span>
        <span className="bms-trigger-icon" aria-hidden="true">
          <svg width="14" height="14" viewBox="0 0 16 16" fill="none">
            <path
              d="M4 6L8 10L12 6"
              stroke="currentColor"
              strokeWidth="1.6"
              strokeLinecap="round"
              strokeLinejoin="round"
            />
          </svg>
        </span>
      </button>

      {open &&
        createPortal(
          <div
            ref={popoverRef}
            className="bms-popover"
            style={popoverStyle}
            role="listbox"
            aria-multiselectable="true"
            aria-label={ariaLabel}
          >
            <div className="bms-options">
              <button
                type="button"
                className={`bms-option${isAllSelected ? ' is-active' : ''}`}
                aria-selected={isAllSelected}
                onClick={() => onChange([])}
              >
                {allLabel}
              </button>
              {availableBoards.map((board) => {
                const active =
                  !watchlistSelected && effectiveSelected.includes(board)
                return (
                  <button
                    key={board}
                    type="button"
                    className={`bms-option${active ? ' is-active' : ''}`}
                    aria-selected={active}
                    onClick={() => {
                      const next = watchlistSelected
                        ? [board]
                        : toggleBoardSelection(
                            effectiveSelected,
                            board,
                            excludeStBoard,
                          )
                      onChange(next)
                    }}
                  >
                    {board}
                  </button>
                )
              })}
              {onSelectWatchlist ? (
                <button
                  type="button"
                  className={`bms-option${watchlistSelected ? ' is-active' : ''}`}
                  aria-selected={watchlistSelected}
                  onClick={() => onSelectWatchlist()}
                >
                  自选
                </button>
              ) : null}
            </div>
            <div className="bms-footer">
              <span className="bms-hint">可多选，点{allLabel}重置</span>
              <button
                type="button"
                className="bms-done-btn"
                onClick={() => setOpen(false)}
              >
                完成
              </button>
            </div>
          </div>,
          document.body,
        )}
    </div>
  )
}
