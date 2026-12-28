import { isStBoard } from './conceptExclusions'

const DEFAULT_BOARD_FILTER_STORAGE_KEY = 'lh_default_board_filter_v1'

export const BOARD_CATEGORY_OPTIONS = [
  '主板',
  '科创板',
  '创业板',
  '北交所',
  'ST',
] as const

export type BoardCategory = (typeof BOARD_CATEGORY_OPTIONS)[number]

export const DEFAULT_BOARD_FILTER_OPTIONS = [
  '全部',
  ...BOARD_CATEGORY_OPTIONS,
] as const

export type DefaultBoardFilterOption = (typeof DEFAULT_BOARD_FILTER_OPTIONS)[number]
export type DefaultBoardFilter = BoardCategory[]
export type MonitorBoardFilter = '自选' | BoardCategory[]

export const DEFAULT_BOARD_FILTER_DEFAULT: DefaultBoardFilter = []

function extractBoardTokens(value: unknown): string[] {
  if (Array.isArray(value)) {
    return value.filter((item): item is string => typeof item === 'string')
  }
  if (typeof value !== 'string') {
    return []
  }
  const trimmed = value.trim()
  if (!trimmed || trimmed === '全部') {
    return []
  }
  if (trimmed.startsWith('[')) {
    try {
      const parsed: unknown = JSON.parse(trimmed)
      if (Array.isArray(parsed)) {
        return parsed.filter((item): item is string => typeof item === 'string')
      }
    } catch {
      return []
    }
  }
  return trimmed.split(/[,，、|/\s]+/)
}

export function normalizeBoardSelection(
  value: unknown,
  excludeStBoard = false,
): BoardCategory[] {
  const tokens = extractBoardTokens(value)
  if (tokens.length === 0) {
    return []
  }
  const selectedSet = new Set<string>()
  for (const token of tokens) {
    const trimmed = token.trim()
    if (!trimmed || trimmed === '全部') {
      continue
    }
    if (excludeStBoard && isStBoard(trimmed)) {
      continue
    }
    selectedSet.add(trimmed)
  }

  const normalized = BOARD_CATEGORY_OPTIONS.filter(
    (board) => selectedSet.has(board) && (!excludeStBoard || !isStBoard(board)),
  )

  if (!excludeStBoard && normalized.length === BOARD_CATEGORY_OPTIONS.length) {
    return []
  }
  return normalized
}

export function serializeBoardSelection(boards: readonly BoardCategory[]): string {
  const normalized = normalizeBoardSelection(boards)
  if (normalized.length === 0) {
    return '全部'
  }
  if (normalized.length === 1) {
    return normalized[0]
  }
  return JSON.stringify(normalized)
}

export function toggleBoardSelection(
  current: readonly BoardCategory[],
  option: DefaultBoardFilterOption,
  excludeStBoard = false,
): BoardCategory[] {
  if (option === '全部') {
    return []
  }
  const normalizedCurrent = normalizeBoardSelection(current, excludeStBoard)
  if (normalizedCurrent.includes(option)) {
    return normalizeBoardSelection(
      normalizedCurrent.filter((item) => item !== option),
      excludeStBoard,
    )
  }
  return normalizeBoardSelection([...normalizedCurrent, option], excludeStBoard)
}

export function areBoardSelectionsEqual(
  left: readonly BoardCategory[],
  right: readonly BoardCategory[],
): boolean {
  const a = normalizeBoardSelection(left)
  const b = normalizeBoardSelection(right)
  return a.length === b.length && a.every((item, index) => item === b[index])
}

export function formatBoardSelectionLabel(
  boards: readonly BoardCategory[],
  allLabel = '全部',
): string {
  return boards.length === 0 ? allLabel : boards.join('、')
}

export function readStoredDefaultBoardFilter(): DefaultBoardFilter {
  return normalizeBoardSelection(
    window.localStorage.getItem(DEFAULT_BOARD_FILTER_STORAGE_KEY),
  )
}

export function writeStoredDefaultBoardFilter(
  nextValue: readonly BoardCategory[],
): DefaultBoardFilter {
  const normalizedValue = normalizeBoardSelection(nextValue)
  window.localStorage.setItem(
    DEFAULT_BOARD_FILTER_STORAGE_KEY,
    serializeBoardSelection(normalizedValue),
  )
  return normalizedValue
}

export function normalizeMonitorBoardFilter(value: unknown): MonitorBoardFilter {
  if (typeof value === 'string' && value.trim() === '自选') {
    return '自选'
  }
  return normalizeBoardSelection(value)
}

export function serializeMonitorBoardFilter(value: MonitorBoardFilter): string {
  return value === '自选' ? '自选' : serializeBoardSelection(value)
}

export function toggleMonitorBoardFilter(
  current: MonitorBoardFilter,
  option: DefaultBoardFilterOption | '自选',
): MonitorBoardFilter {
  if (option === '自选') {
    return '自选'
  }
  if (option === '全部') {
    return []
  }
  if (current === '自选') {
    return [option]
  }
  return toggleBoardSelection(current, option)
}

export function matchesMonitorBoardFilter(
  filter: MonitorBoardFilter,
  rowBoard: string,
  isWatchlist: boolean,
): boolean {
  if (filter === '自选') {
    return isWatchlist
  }
  return filter.length === 0 || filter.includes(rowBoard as BoardCategory)
}
