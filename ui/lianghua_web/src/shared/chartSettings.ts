
const CHART_MAIN_WIDTH_RATIO_STORAGE_KEY = 'lh_chart_main_width_ratio_v1'
const CHART_INDICATOR_WIDTH_RATIO_STORAGE_KEY = 'lh_chart_indicator_width_ratio_v1'
const DETAILS_NAV_LONG_PRESS_INTERVAL_SECONDS_STORAGE_KEY = 'lh_details_nav_long_press_interval_seconds_v1'
const DETAIL_CYQ_MODEL_STORAGE_KEY = 'lh_detail_cyq_model_v1'
const CHART_DEFAULT_VISIBLE_BARS_STORAGE_KEY = 'lh_chart_default_visible_bars_v1'

export type DetailCyqModel = 'legacy' | 'chen'

export const CHART_MAIN_WIDTH_RATIO_DEFAULT = 0.36
export const CHART_MAIN_WIDTH_RATIO_MIN = 0.1
export const CHART_MAIN_WIDTH_RATIO_MAX = 1.2
export const CHART_INDICATOR_WIDTH_RATIO_DEFAULT = 0.5
export const CHART_INDICATOR_WIDTH_RATIO_MIN = 0.1
export const CHART_INDICATOR_WIDTH_RATIO_MAX = 1.2
export const DETAILS_NAV_LONG_PRESS_INTERVAL_SECONDS_DEFAULT = 1
export const DETAILS_NAV_LONG_PRESS_INTERVAL_SECONDS_MIN = 0.2
export const DETAILS_NAV_LONG_PRESS_INTERVAL_SECONDS_MAX = 10
export const DETAIL_CYQ_MODEL_DEFAULT: DetailCyqModel = 'legacy'
export const CHART_DEFAULT_VISIBLE_BARS_DEFAULT = 90
export const CHART_VISIBLE_BARS_MIN = 40
export const CHART_DEFAULT_VISIBLE_BARS_MAX = 280

export function clampChartDefaultVisibleBars(value: number) {
  return Math.round(clampNumber(
    value,
    CHART_DEFAULT_VISIBLE_BARS_DEFAULT,
    CHART_VISIBLE_BARS_MIN,
    CHART_DEFAULT_VISIBLE_BARS_MAX,
  ))
}

export function readStoredChartDefaultVisibleBars() {
  return clampChartDefaultVisibleBars(readStoredNumber(
    CHART_DEFAULT_VISIBLE_BARS_STORAGE_KEY,
    CHART_DEFAULT_VISIBLE_BARS_DEFAULT,
  ))
}

export function writeStoredChartDefaultVisibleBars(nextValue: number) {
  window.localStorage.setItem(
    CHART_DEFAULT_VISIBLE_BARS_STORAGE_KEY,
    clampChartDefaultVisibleBars(nextValue).toString(),
  )
}

function clampNumber(value: number, fallback: number, min: number, max: number) {
  if (!Number.isFinite(value)) {
    return fallback
  }

  return Math.min(max, Math.max(min, value))
}

function readStoredNumber(key: string, fallback: number) {
  const rawValue = window.localStorage.getItem(key)
  if (rawValue === null || rawValue.trim() === '') {
    return fallback
  }

  const parsedValue = Number(rawValue)
  return Number.isFinite(parsedValue) ? parsedValue : fallback
}

export function normalizeDetailCyqModel(value: string | null | undefined): DetailCyqModel {
  return value === 'chen' ? 'chen' : DETAIL_CYQ_MODEL_DEFAULT
}

export function clampChartMainWidthRatio(value: number) {
  return clampNumber(
    value,
    CHART_MAIN_WIDTH_RATIO_DEFAULT,
    CHART_MAIN_WIDTH_RATIO_MIN,
    CHART_MAIN_WIDTH_RATIO_MAX,
  )
}

export function readStoredChartMainWidthRatio() {
  return clampChartMainWidthRatio(
    readStoredNumber(CHART_MAIN_WIDTH_RATIO_STORAGE_KEY, CHART_MAIN_WIDTH_RATIO_DEFAULT),
  )
}

export function writeStoredChartMainWidthRatio(nextValue: number) {
  window.localStorage.setItem(
    CHART_MAIN_WIDTH_RATIO_STORAGE_KEY,
    clampChartMainWidthRatio(nextValue).toString(),
  )
}

export function clampChartIndicatorWidthRatio(value: number) {
  return clampNumber(
    value,
    CHART_INDICATOR_WIDTH_RATIO_DEFAULT,
    CHART_INDICATOR_WIDTH_RATIO_MIN,
    CHART_INDICATOR_WIDTH_RATIO_MAX,
  )
}

export function readStoredChartIndicatorWidthRatio() {
  return clampChartIndicatorWidthRatio(
    readStoredNumber(CHART_INDICATOR_WIDTH_RATIO_STORAGE_KEY, CHART_INDICATOR_WIDTH_RATIO_DEFAULT),
  )
}

export function writeStoredChartIndicatorWidthRatio(nextValue: number) {
  window.localStorage.setItem(
    CHART_INDICATOR_WIDTH_RATIO_STORAGE_KEY,
    clampChartIndicatorWidthRatio(nextValue).toString(),
  )
}

export function clampDetailsNavLongPressIntervalSeconds(value: number) {
  const clampedValue = clampNumber(
    value,
    DETAILS_NAV_LONG_PRESS_INTERVAL_SECONDS_DEFAULT,
    DETAILS_NAV_LONG_PRESS_INTERVAL_SECONDS_MIN,
    DETAILS_NAV_LONG_PRESS_INTERVAL_SECONDS_MAX,
  )
  return Number(clampedValue.toFixed(2))
}

export function readStoredDetailsNavLongPressIntervalSeconds() {
  return clampDetailsNavLongPressIntervalSeconds(
    readStoredNumber(
      DETAILS_NAV_LONG_PRESS_INTERVAL_SECONDS_STORAGE_KEY,
      DETAILS_NAV_LONG_PRESS_INTERVAL_SECONDS_DEFAULT,
    ),
  )
}

export function writeStoredDetailsNavLongPressIntervalSeconds(nextValue: number) {
  window.localStorage.setItem(
    DETAILS_NAV_LONG_PRESS_INTERVAL_SECONDS_STORAGE_KEY,
    clampDetailsNavLongPressIntervalSeconds(nextValue).toString(),
  )
}

export function readStoredDetailCyqModel() {
  return normalizeDetailCyqModel(
    window.localStorage.getItem(DETAIL_CYQ_MODEL_STORAGE_KEY),
  )
}

export function writeStoredDetailCyqModel(nextValue: DetailCyqModel) {
  window.localStorage.setItem(
    DETAIL_CYQ_MODEL_STORAGE_KEY,
    normalizeDetailCyqModel(nextValue),
  )
}
