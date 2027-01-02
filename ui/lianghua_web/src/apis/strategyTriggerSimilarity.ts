import { invoke } from '@tauri-apps/api/core'

export type StrategyTriggerSimilarityTarget = {
  tsCode: string
  name?: string | null
  industry?: string | null
  concept?: string | null
  coreConcept?: string | null
  startTradeDate: string
  endTradeDate: string
  triggerCount: number
  ruleNames: string[]
  pooledFeatureDimension: number
}

export type StrategyTriggerSimilarityOutcomeSummary = {
  sampleCount: number
  effectiveSampleCount: number
  weightedReturnPct?: number | null
  weightedExcessReturnPct?: number | null
  shrunkExcessReturnPct?: number | null
  weightedPositiveRate?: number | null
  weightedMedianExcessReturnPct?: number | null
  winsorizedExcessReturnPct?: number | null
  weightedExcessPositiveRate?: number | null
  weightedMfePct?: number | null
  weightedMaePct?: number | null
  weightedPeakClosePct?: number | null
  weightedDd8Rate?: number | null
  weightedS15Rate?: number | null
}

export type StrategyTriggerSimilarityRow = {
  tsCode: string
  name?: string | null
  industry?: string | null
  concept?: string | null
  coreConcept?: string | null
  candidateStartTradeDate: string
  candidateEndTradeDate: string
  outcomeStartTradeDate: string
  outcomeEndTradeDate: string
  similarityScore: number
  triggerSimilarity: number
  chipSimilarity?: number | null
  priceVolumeSimilarity?: number | null
  indicatorSimilarity?: number | null
  marketSimilarity?: number | null
  candidateTriggerCount: number
  matchedRuleCount: number
  matchedRuleNames: string[]
  forwardReturnPct: number
  forwardExcessReturnPct?: number | null
  peakCloseReturnPct?: number | null
  mfePct: number
  maePct: number
}

export type StrategyTriggerSimilarityPageData = {
  resolvedTradeDate: string
  resolvedTsCode: string
  windowTradeDays: number
  poolSegments: number
  outcomeTradeDays: number
  historicalCutoffDate: string
  benchmarkIndexCode: string
  kernelNames: string[]
  indicatorColumns: string[]
  candidateUniverseCount: number
  candidateAnchorCount: number
  evaluatedAnchorCount: number
  candidatePoolTruncated: boolean
  target: StrategyTriggerSimilarityTarget
  outcomeSummary: StrategyTriggerSimilarityOutcomeSummary
  items: StrategyTriggerSimilarityRow[]
}

export type StrategyTriggerSimilarityQuery = {
  sourcePath: string
  tradeDate?: string
  tsCode: string
  windowTradeDays?: number
  poolSegments?: number
  outcomeTradeDays?: number
  benchmarkIndexCode?: string
  limit?: number
}

export async function listStrategyTriggerSimilarityBenchmarkIndexCodes() {
  return invoke<string[]>('list_strategy_trigger_similarity_benchmark_index_codes')
}

export async function getStrategyTriggerSimilarityPage(query: StrategyTriggerSimilarityQuery) {
  return invoke<StrategyTriggerSimilarityPageData>('get_strategy_trigger_similarity_page', query)
}

export type StrategyTriggerRankingMatch = {
  tsCode: string
  name?: string | null
  candidateStartTradeDate: string
  candidateEndTradeDate: string
  outcomeStartTradeDate: string
  outcomeEndTradeDate: string
  templateClass: number
  similarityScore: number
  forwardExcessReturnPct?: number | null
  peakCloseReturnPct?: number | null
  mfePct: number
  maePct: number
}

export type StrategyTriggerRankingRow = {
  rank?: number | null
  defenseRank?: number | null
  tsCode: string
  name?: string | null
  industry?: string | null
  concept?: string | null
  coreConcept?: string | null
  board?: string | null
  totalMvYi?: number | null
  originalScore?: number | null
  originalRank?: number | null
  recentTriggers3d: string[]
  rankingScore?: number | null
  defenseScore?: number | null
  predictionSignal?: number | null
  defenseSignal?: number | null
  confidence: number
  sampleCount: number
  effectiveSampleCount: number
  expectedReturnPct?: number | null
  expectedExcessReturnPct?: number | null
  expectedBoardMvExcessPct?: number | null
  shrunkExcessReturnPct?: number | null
  excessPositiveRate?: number | null
  expectedMfePct?: number | null
  expectedPeakClosePct?: number | null
  expectedMaePct?: number | null
  expectedDd8Rate?: number | null
  expectedS15Rate?: number | null
  averageSimilarity?: number | null
  bestSimilarity?: number | null
  triggerCount: number
  topMatches: StrategyTriggerRankingMatch[]
  diagnostics: {
    status: 'available' | 'insufficient_samples'
    backgroundSimilarityP90?: number | null
    similarityLift?: number | null
    excessReturnStdPct?: number | null
    outcomePeriodCount: number
  }
}

export type StrategyTriggerRankingTiming = {
  label: string
  elapsedMs: number
}

export type StrategyTriggerRankingProgress = {
  phase: string
  message: string
  completed: number
  total: number
  startedAtEpochSeconds: number
  phaseStartedAtEpochSeconds: number
  batchCurrentDay: number
  batchTotalDays: number
  currentTradeDate?: string | null
}

export type StrategyTriggerRankingBatchResult = {
  startDate: string
  endDate: string
  firstComputedDate: string
  lastComputedDate: string
  computedDays: number
  skippedEarlyDays: number
  lastUniverseCount: number
  lastRankedCount: number
  lastEvaluatedAnchorCount: number
  elapsedMs: number
  warnings: string[]
}

export type StrategyTriggerRankingBatchQuery = {
  taskId?: string
  taskGroup?: string
  sourcePath: string
  startDate: string
  endDate: string
  windowTradeDays?: number
  poolSegments?: number
  outcomeTradeDays?: number
  sampleGapTradeDays?: number
  benchmarkIndexCode?: string
}

export type StrategyTriggerRankingPageData = {
  availableTradeDates: string[]
  resolvedTradeDate: string
  historicalCutoffDate: string
  windowTradeDays: number
  poolSegments: number
  outcomeTradeDays: number
  benchmarkIndexCode: string
  algorithmVersion: string
  dataSignature: string
  generatedAtEpochSeconds?: number | null
  isFresh: boolean
  inputSignatureVerified: boolean
  staleReason?: string | null
  universeCount: number
  rankedCount: number
  candidateUniverseCount: number
  candidateAnchorCount: number
  evaluatedAnchorCount: number
  elapsedMs?: number | null
  timings: StrategyTriggerRankingTiming[]
  items: StrategyTriggerRankingRow[]
}

export type SimilarityRankingSortMode = 'advantage' | 'defense' | 'upside'

export type StrategyTriggerRankingQuery = {
  taskId?: string
  taskGroup?: string
  sourcePath: string
  tradeDate?: string
  windowTradeDays?: number
  poolSegments?: number
  outcomeTradeDays?: number
  sampleGapTradeDays?: number
  benchmarkIndexCode?: string
  limit?: number
  boards?: string[]
  excludeStBoard?: boolean
  totalMvMin?: number
  totalMvMax?: number
  tsCode?: string
  sortMode?: SimilarityRankingSortMode
}

export async function getStrategyTriggerSimilarityRankingPage(
  query: StrategyTriggerRankingQuery,
) {
  return invoke<StrategyTriggerRankingPageData>(
    'get_strategy_trigger_similarity_ranking_page',
    query,
  )
}

export async function runStrategyTriggerSimilarityRanking(
  query: StrategyTriggerRankingQuery,
) {
  return invoke<StrategyTriggerRankingPageData>(
    'run_strategy_trigger_similarity_ranking',
    query,
  )
}

export async function runStrategyTriggerSimilarityRankingRange(
  query: StrategyTriggerRankingBatchQuery,
) {
  return invoke<StrategyTriggerRankingBatchResult>(
    'run_strategy_trigger_similarity_ranking_range',
    query,
  )
}

export async function getStrategyTriggerSimilarityRankingProgress() {
  return invoke<StrategyTriggerRankingProgress | null>(
    'get_strategy_trigger_similarity_ranking_progress',
  )
}
