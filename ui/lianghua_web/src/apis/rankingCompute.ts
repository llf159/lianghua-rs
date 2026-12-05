import { invoke } from '@tauri-apps/api/core'

export type RankComputeDbRange = {
  fileName: string
  tableName: string
  exists: boolean
  minTradeDate: string | null
  maxTradeDate: string | null
  distinctTradeDates: number
  rowCount: number
}

export type StrategySimilarityActiveConfig = {
  algorithmVersion: string
  windowTradeDays: number
  poolSegments: number
  outcomeTradeDays: number
  sampleGapTradeDays: number
  benchmarkIndexCode: string
}

export type RankComputeResultContinuity = {
  checked: boolean
  isContinuous: boolean
  rangeStart: string | null
  rangeEnd: string | null
  expectedTradeDates: number
  actualTradeDates: number
  missingTradeDatesCount: number
  missingTradeDatesSample: string[]
  unexpectedTradeDatesCount: number
  unexpectedTradeDatesSample: string[]
}

export type RankingComputeStatus = {
  sourcePath: string
  strategyPath: string
  sourceDb: RankComputeDbRange
  resultDb: RankComputeDbRange
  scoreResume: {
    startDate: string
    endDate: string
    adjType: string
  } | null
  similarityRankDb: RankComputeDbRange
  similarityActiveConfig?: StrategySimilarityActiveConfig | null
  conceptPerformanceDb: RankComputeDbRange
  resultDbContinuity: RankComputeResultContinuity
  cyqDb: RankComputeDbRange
  cyqBinRowCount: number
  cyqFactor: number | null
  cyqChenDb: RankComputeDbRange
  cyqChenBinRowCount: number
  cyqChenWarmupDays: number | null
  cyqChenBucketPct: number | null
  cyqChenRebuild: {
    startDate: string
    endDate: string
    warmupDays: number
    bucketPct: number
    completedStocks: number
    totalStocks: number
  } | null
  cyqChenRebuildErrors: Array<{ tsCode: string; error: string }>
  suggestedStartDate: string | null
  suggestedEndDate: string | null
  pendingRankingRebuilds: Array<{ component: string; startDate: string; endDate: string }>
}

export type RankComputeTimingItem = {
  key: string
  label: string
  elapsedMs: number
  note: string | null
}

export type RankingComputeRunResult = {
  action: 'score' | 'tiebreak' | string
  startDate?: string | null
  endDate?: string | null
  elapsedMs: number
  timings: RankComputeTimingItem[]
  warnings: string[]
  status: RankingComputeStatus
}

export type ConvolutionRankComputeResult = {
  action: string
  kernelName: string
  windowSize: number
  startDate: string
  endDate: string
  elapsedMs: number
  savedRows: number
  tradeDates: number
}

export async function getRankingComputeStatus(sourcePath: string, strategyPath?: string) {
  return invoke<RankingComputeStatus>('get_ranking_compute_status', { sourcePath, strategyPath })
}

export async function previewRankingScoreCalculationWarnings(
  sourcePath: string,
  startDate: string,
  endDate: string,
  strategyPath?: string,
) {
  return invoke<string[]>('preview_ranking_score_calculation_warnings', {
    sourcePath,
    strategyPath,
    startDate,
    endDate,
  })
}

export type ConceptPerformanceComputeResult = {
  action: string
  elapsedMs: number
  savedRows: number
}

export type CyqComputeResult = {
  action: string
  startDate?: string | null
  endDate?: string | null
  elapsedMs: number
  snapshotRows: number
  binRows: number
  factor: number
  range: number
}

export type CyqChenComputeResult = {
  action: string
  startDate?: string | null
  endDate?: string | null
  elapsedMs: number
  snapshotRows: number
  binRows: number
  warmupDays: number
  bucketPct: number
}

export async function runRankingScoreCalculation(
  sourcePath: string,
  startDate: string,
  endDate: string,
  strategyPath?: string,
  downloadId?: string,
  taskGroup?: string,
) {
  return invoke<RankingComputeRunResult>('run_ranking_score_calculation', {
    sourcePath,
    strategyPath,
    startDate,
    endDate,
    downloadId,
    taskGroup,
  })
}

export async function runConvolutionRankCompute(
  sourcePath: string,
  startDate: string,
  endDate: string,
) {
  return invoke<ConvolutionRankComputeResult>('run_convolution_rank_compute', {
    sourcePath,
    startDate,
    endDate,
  })
}

export async function runConceptPerformanceCompute(sourcePath: string) {
  return invoke<ConceptPerformanceComputeResult>('run_concept_performance_compute', { sourcePath })
}

export async function runCyqCompute(
  sourcePath: string,
  factor: number,
  startDate?: string,
  endDate?: string,
  downloadId?: string,
  taskGroup?: string,
) {
  return invoke<CyqComputeResult>('run_cyq_compute', {
    sourcePath,
    factor,
    startDate,
    endDate,
    downloadId,
    taskGroup,
  })
}

export async function runCyqChenCompute(
  sourcePath: string,
  warmupDays: number,
  bucketPct: number,
  startDate?: string,
  endDate?: string,
  downloadId?: string,
  taskGroup?: string,
) {
  return invoke<CyqChenComputeResult>('run_cyq_chen_compute', {
    sourcePath,
    warmupDays,
    bucketPct,
    startDate,
    endDate,
    downloadId,
    taskGroup,
  })
}

export async function runRankingTiebreakFill(sourcePath: string, strategyPath?: string) {
  return invoke<RankingComputeRunResult>('run_ranking_tiebreak_fill', { sourcePath, strategyPath })
}


export type RankingSortSettings = {
  indicator: string
  descending: boolean
}

export async function getRankingSortSettings(sourcePath: string) {
  return invoke<[RankingSortSettings, string[]]>('get_ranking_sort_settings', { sourcePath })
}

export async function saveRankingSortSettings(sourcePath: string, settings: RankingSortSettings) {
  return invoke<void>('save_ranking_sort_settings', { sourcePath, settings })
}
