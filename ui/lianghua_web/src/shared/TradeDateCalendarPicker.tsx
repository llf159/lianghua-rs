import {
  useEffect,
  useMemo,
  useRef,
  useState,
  type CSSProperties,
  type KeyboardEvent,
} from 'react'
import { createPortal } from 'react-dom'
import './tradeDateCalendarPicker.css'

export type TradeDateCalendarPickerProps = {
  value: string
  availableDates: string[]
  onChange: (nextValue: string) => void
  disabled?: boolean
  placeholder?: string
  ariaLabel?: string
  className?: string
  valueFormat?: 'compact' | 'iso'
  compact?: boolean
  autoFocus?: boolean
  onKeyDown?: (event: KeyboardEvent<HTMLButtonElement>) => void
}

const WEEKDAY_LABELS = ['一', '二', '三', '四', '五', '六', '日']

function toCompactDate(raw: string | null | undefined): string {
  if (!raw) return ''
  const digits = raw.replace(/\D/g, '')
  return digits.length === 8 ? digits : ''
}

function formatDisplayDate(compact: string): string {
  if (compact.length !== 8) return ''
  return `${compact.slice(0, 4)}-${compact.slice(4, 6)}-${compact.slice(6, 8)}`
}

function formatOutputDate(compact: string, format: 'compact' | 'iso'): string {
  return format === 'iso' ? formatDisplayDate(compact) : compact
}

function parseYearMonth(compact: string): { year: number; month: number } | null {
  if (compact.length !== 8) return null
  const year = Number(compact.slice(0, 4))
  const month = Number(compact.slice(4, 6))
  if (!Number.isInteger(year) || !Number.isInteger(month) || month < 1 || month > 12) {
    return null
  }
  return { year, month }
}

function buildCompact(year: number, month: number, day: number): string {
  return `${String(year).padStart(4, '0')}${String(month).padStart(2, '0')}${String(day).padStart(2, '0')}`
}

export default function TradeDateCalendarPicker({
  value,
  availableDates,
  onChange,
  disabled = false,
  placeholder = '暂无可选日期',
  ariaLabel,
  className = '',
  valueFormat = 'compact',
  compact = false,
  autoFocus = false,
  onKeyDown,
}: TradeDateCalendarPickerProps) {
  const triggerRef = useRef<HTMLButtonElement | null>(null)
  const popoverRef = useRef<HTMLDivElement | null>(null)
  const [open, setOpen] = useState(false)
  const [popoverStyle, setPopoverStyle] = useState<CSSProperties>({})

  const normalizedValue = toCompactDate(value)

  const { sortedDates, availableSet, availableYears, monthsByYear } = useMemo(() => {
    const set = new Set<string>()
    for (const raw of availableDates) {
      const compactDate = toCompactDate(raw)
      if (compactDate) set.add(compactDate)
    }
    const sorted = Array.from(set).sort()
    const yearMap = new Map<number, Set<number>>()
    for (const d of sorted) {
      const y = Number(d.slice(0, 4))
      const m = Number(d.slice(4, 6))
      let mSet = yearMap.get(y)
      if (!mSet) {
        mSet = new Set<number>()
        yearMap.set(y, mSet)
      }
      mSet.add(m)
    }
    const years = Array.from(yearMap.keys()).sort((a, b) => b - a)
    return {
      sortedDates: sorted,
      availableSet: set,
      availableYears: years,
      monthsByYear: yearMap,
    }
  }, [availableDates])

  const latestDate = sortedDates.length > 0 ? sortedDates[sortedDates.length - 1] : ''
  const earliestDate = sortedDates.length > 0 ? sortedDates[0] : ''

  const [viewYear, setViewYear] = useState<number>(() => {
    const parsed = parseYearMonth(normalizedValue) ?? parseYearMonth(latestDate)
    return parsed?.year ?? new Date().getFullYear()
  })
  const [viewMonth, setViewMonth] = useState<number>(() => {
    const parsed = parseYearMonth(normalizedValue) ?? parseYearMonth(latestDate)
    return parsed?.month ?? new Date().getMonth() + 1
  })

  const effectiveDisabled = disabled || sortedDates.length === 0

  useEffect(() => {
    if (autoFocus && triggerRef.current) {
      triggerRef.current.focus()
    }
  }, [autoFocus])

  useEffect(() => {
    if (!open) return
    const parsed = parseYearMonth(normalizedValue) ?? parseYearMonth(latestDate)
    if (parsed) {
      setViewYear(parsed.year)
      setViewMonth(parsed.month)
    }
  }, [open, normalizedValue, latestDate])

  useEffect(() => {
    if (!open) return

    const updatePosition = () => {
      const rect = triggerRef.current?.getBoundingClientRect()
      if (!rect) return
      const popWidth = 286
      const popHeight = 336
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
    const onWindowKeyDown = (event: globalThis.KeyboardEvent) => {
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

  const calendarCells = useMemo(() => {
    const firstDay = new Date(viewYear, viewMonth - 1, 1)
    const leadingBlanks = (firstDay.getDay() + 6) % 7
    const daysInMonth = new Date(viewYear, viewMonth, 0).getDate()
    const cells: Array<{ compact: string | null; day: number | null }> = []
    for (let i = 0; i < leadingBlanks; i += 1) {
      cells.push({ compact: null, day: null })
    }
    for (let day = 1; day <= daysInMonth; day += 1) {
      cells.push({ compact: buildCompact(viewYear, viewMonth, day), day })
    }
    return cells
  }, [viewYear, viewMonth])

  const minYm = parseYearMonth(earliestDate)
  const maxYm = parseYearMonth(latestDate)
  const canPrevMonth =
    minYm !== null &&
    (viewYear > minYm.year || (viewYear === minYm.year && viewMonth > minYm.month))
  const canNextMonth =
    maxYm !== null &&
    (viewYear < maxYm.year || (viewYear === maxYm.year && viewMonth < maxYm.month))

  function stepMonth(delta: number) {
    let nextMonth = viewMonth + delta
    let nextYear = viewYear
    while (nextMonth < 1) {
      nextMonth += 12
      nextYear -= 1
    }
    while (nextMonth > 12) {
      nextMonth -= 12
      nextYear += 1
    }
    setViewYear(nextYear)
    setViewMonth(nextMonth)
  }

  function handleYearChange(nextYear: number) {
    setViewYear(nextYear)
    const months = monthsByYear.get(nextYear)
    if (months && !months.has(viewMonth)) {
      const sortedMonths = Array.from(months).sort((a, b) => b - a)
      if (sortedMonths.length > 0) {
        setViewMonth(sortedMonths[0])
      }
    }
  }

  function selectCompactDate(compactDate: string) {
    if (!availableSet.has(compactDate)) return
    onChange(formatOutputDate(compactDate, valueFormat))
    setOpen(false)
  }

  const currentIdx = normalizedValue ? sortedDates.indexOf(normalizedValue) : -1
  const prevAvailable = currentIdx > 0 ? sortedDates[currentIdx - 1] : ''
  const nextAvailable =
    currentIdx >= 0 && currentIdx < sortedDates.length - 1 ? sortedDates[currentIdx + 1] : ''

  const currentYearMonths = monthsByYear.get(viewYear)
  const displayText = normalizedValue ? formatDisplayDate(normalizedValue) : placeholder

  return (
    <div className={`tdc-root${compact ? ' is-compact' : ''}${className ? ` ${className}` : ''}`}>
      <button
        ref={triggerRef}
        type="button"
        className={`tdc-trigger${open ? ' is-open' : ''}${!normalizedValue ? ' is-placeholder' : ''}`}
        disabled={effectiveDisabled}
        aria-label={ariaLabel}
        aria-haspopup="dialog"
        aria-expanded={open}
        onClick={() => {
          if (!effectiveDisabled) {
            setOpen((current) => !current)
          }
        }}
        onKeyDown={onKeyDown}
      >
        <span className="tdc-trigger-text">{displayText}</span>
        <span className="tdc-trigger-icon" aria-hidden="true">
          <svg viewBox="0 0 16 16" width="14" height="14" fill="none" stroke="currentColor" strokeWidth="1.4">
            <rect x="2" y="3" width="12" height="11" rx="2" />
            <path d="M2 6.5h12M5.5 1.8v2.4M10.5 1.8v2.4" strokeLinecap="round" />
          </svg>
        </span>
      </button>

      {open && typeof document !== 'undefined'
        ? createPortal(
            <div
              ref={popoverRef}
              className="tdc-popover"
              style={popoverStyle}
              role="dialog"
              aria-label={ariaLabel ? `${ariaLabel}日历` : '交易日历'}
            >
              <div className="tdc-header">
                <button
                  type="button"
                  className="tdc-nav-btn"
                  disabled={!canPrevMonth}
                  onClick={() => stepMonth(-1)}
                  title="上个月"
                  aria-label="上个月"
                >
                  ‹
                </button>
                <div className="tdc-ym-selects">
                  <select
                    className="tdc-ym-select"
                    aria-label="选择年份"
                    value={viewYear}
                    onChange={(event) => handleYearChange(Number(event.target.value))}
                  >
                    {availableYears.includes(viewYear) ? null : (
                      <option value={viewYear}>{viewYear}年</option>
                    )}
                    {availableYears.map((y) => (
                      <option key={y} value={y}>
                        {y}年
                      </option>
                    ))}
                  </select>
                  <select
                    className="tdc-ym-select"
                    aria-label="选择月份"
                    value={viewMonth}
                    onChange={(event) => setViewMonth(Number(event.target.value))}
                  >
                    {Array.from({ length: 12 }, (_, idx) => idx + 1).map((m) => {
                      const hasDates = currentYearMonths?.has(m) ?? false
                      return (
                        <option key={m} value={m} disabled={!hasDates && m !== viewMonth}>
                          {m}月{hasDates ? '' : ' (无)'}
                        </option>
                      )
                    })}
                  </select>
                </div>
                <button
                  type="button"
                  className="tdc-nav-btn"
                  disabled={!canNextMonth}
                  onClick={() => stepMonth(1)}
                  title="下个月"
                  aria-label="下个月"
                >
                  ›
                </button>
              </div>

              <div className="tdc-weekdays">
                {WEEKDAY_LABELS.map((label) => (
                  <span key={label}>{label}</span>
                ))}
              </div>

              <div className="tdc-grid">
                {calendarCells.map((cell, idx) => {
                  if (!cell.compact || cell.day === null) {
                    return <span key={`blank-${idx}`} className="tdc-cell is-blank" />
                  }
                  const isAvailable = availableSet.has(cell.compact)
                  const isSelected = cell.compact === normalizedValue
                  const isLatest = cell.compact === latestDate
                  return (
                    <button
                      key={cell.compact}
                      type="button"
                      disabled={!isAvailable}
                      className={`tdc-cell${isAvailable ? ' is-available' : ' is-disabled'}${isSelected ? ' is-selected' : ''}${isLatest ? ' is-latest' : ''}`}
                      onClick={() => selectCompactDate(cell.compact!)}
                      title={
                        isAvailable
                          ? formatDisplayDate(cell.compact)
                          : `${formatDisplayDate(cell.compact)}（不可选）`
                      }
                    >
                      {cell.day}
                    </button>
                  )
                })}
              </div>

              <div className="tdc-footer">
                <span className="tdc-count">可用 {sortedDates.length} 天</span>
                <div className="tdc-footer-actions">
                  <button
                    type="button"
                    className="tdc-quick-btn"
                    disabled={!prevAvailable}
                    onClick={() => prevAvailable && selectCompactDate(prevAvailable)}
                    title={prevAvailable ? `上一可用日 ${formatDisplayDate(prevAvailable)}` : '已是首日'}
                  >
                    上日
                  </button>
                  <button
                    type="button"
                    className="tdc-quick-btn"
                    disabled={!nextAvailable}
                    onClick={() => nextAvailable && selectCompactDate(nextAvailable)}
                    title={nextAvailable ? `下一可用日 ${formatDisplayDate(nextAvailable)}` : '已是末日'}
                  >
                    下日
                  </button>
                  <button
                    type="button"
                    className="tdc-quick-btn is-primary"
                    disabled={!latestDate || latestDate === normalizedValue}
                    onClick={() => latestDate && selectCompactDate(latestDate)}
                  >
                    最新
                  </button>
                </div>
              </div>
            </div>,
            document.body,
          )
        : null}
    </div>
  )
}
