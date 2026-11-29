export type ChipMarketResponse = {
  indicator: 'is5' | 'f5' | 'd10' | 'cf20'
  mean: number
  std: number
  coefficient: number
}

export type IndependentBuyConfig = {
  positive_strength: number
  negative_strength: number
  initial_main_pct: number
  positive_market_response?: ChipMarketResponse | null
}

import { invoke } from '@tauri-apps/api/core'
import { open, save } from '@tauri-apps/plugin-dialog'
import type { DetailKlinePayload } from './details'

export type CyqChenHolder = 'main' | 'retail'

export type CyqChenDirection = 'buy' | 'sell'

export type ChipSellFallback = 'retail_first' | 'proportional'
export type ChipRuleEffect = { kind: 'evidence' | 'sell_weight' | 'strength_adjustment' | 'negative_ceiling'; value: number }
export type ChipEventConfig = {
  start: string
  ttl: number
  gate?: 'observing' | 'confirmed'
  capture?: Record<string, string>
  steps?: { name: string; when: string }[]
  invalidate?: string | null
  end?: string | null
  confirm?: string | null
}

export type CyqChenStrategyDraft = {
  name: string
  holder: CyqChenHolder
  direction: CyqChenDirection
  when: string
  effect: ChipRuleEffect
  event?: ChipEventConfig | null
  market_response?: ChipMarketResponse | null
}

export type CyqChenKlineRow = {
  tradeDate: string
  open?: number | null
  high?: number | null
  low?: number | null
  close?: number | null
  turnoverRate?: number | null
  [key: string]: string | number | boolean | null | undefined
}

export type CyqChenBin = {
  origin?: CyqChenOrigin | null
  index: number
  price: number
  priceLow: number
  priceHigh: number
  mainChip: number
  retailChip: number
  totalChip: number
}

export type CyqChenPercentRange = {
  percent: number
  priceLow: number
  priceHigh: number
  concentration: number
}

export type CyqChenFlow = {
  ruleSold: number
  fallbackSold: number
  mainSold: number
  retailSold: number
  mainBought: number
  retailBought: number
}

export type CyqChenOrigin = {
  initialMain: number
  initialRetail: number
}

export type CyqChenAgeSummary = {
  version: number
  tradeDate: string
  observationStartDate?: string | null
  observedDays: number
  clock: 'quoteUpdates'
  model: 'mixedProportionalSurvival'
  totalMass: number
  masses: [number, number, number, number, number, number]
  new5Pct?: number | null
  knownGe20Pct?: number | null
  initialPct: number
}

export type CyqChenSnapshot = {
  events?: { ruleName: string; active: boolean; age: number; completedSteps: number; confirmed: boolean; captured: Record<string, number>; stoppedReason?: string | null }[]
  ageSummary?: CyqChenAgeSummary | null
  origin?: CyqChenOrigin | null
  flow?: CyqChenFlow | null
  tradeDate?: string | null
  close: number
  minPrice: number
  maxPrice: number
  mainTotal: number
  retailTotal: number
  totalChips: number
  totalProfitRatio: number
  totalTrappedRatio: number
  mainProfitRatio: number
  mainTrappedRatio: number
  mainAvgCost: number
  chipPeakPrice: number
  percent70: CyqChenPercentRange
  percent90: CyqChenPercentRange
  bins: CyqChenBin[]
}

export type CyqChenBasis = {
  model: string
  inputFingerprint: string
  priceCoordinate: string
  simulationStartDate: string
  days: {
    tradeDate: string
    status: 'conditionalUnverified'
    floatObservationAvailable: boolean
    issues: { detectedDate: string; possibleFrom: string; reason: string }[]
    values: {
      bins: { priceLow: number; priceHigh: number; price: number; mass: number; cdfLower: number; cdfUpper: number }[]
      knownMass: number
      unknownMass: number
      unknownSources: { source: string; effectiveDate: string; mass: number }[]
      knownAvgCost: number | null
      profitLower: number
      profitUpper: number
    } | null
  }[]
}

export type CyqChenSingleStockData = {
  version: number
  independentBuy?: IndependentBuyConfig | null
  sellFallback?: ChipSellFallback | null

  basis?: CyqChenBasis | null
  resolvedTsCode: string
  startDate: string
  endDate: string
  outputStartDate?: string | null
  kline: CyqChenKlineRow[]
  klinePayload?: DetailKlinePayload | null
  snapshots: CyqChenSnapshot[]
  retention?: CyqChenRetention | null
  priceCoordinate?: string
}

export type CyqChenRetentionRequest = {
  anchorDate: string
  evaluationDate: string
  priceLow: number
  priceHigh: number
}

export type CyqChenRetention = {
  request: CyqChenRetentionRequest
  model: string
  simulationStartDate?: string | null
  quoteUpdates?: number | null
  actualPriceLow?: number | null
  actualPriceHigh?: number | null
  anchorMass?: number | null
  oldRemaining?: number | null
  currentMass?: number | null
  addedMass?: number | null
  retentionRatio?: number | null
  addedRatio?: number | null
  unavailableReason?: string | null
}

export type CyqChenSingleStockRequest = {
  retention?: CyqChenRetentionRequest | null
  version: number
  independentBuy?: IndependentBuyConfig | null
  sellFallback?: ChipSellFallback | null

  sourcePath: string
  tsCode: string
  startDate?: string | null
  endDate?: string | null
  warmupDays: number
  bucketPct: number
  strategies: CyqChenStrategyDraft[]
}

export type CyqChenStrategyBackupItem = {
  backupId: string
  fileName: string
  filePath: string
  createdAt?: string | null
  modifiedAt?: string | null
  sizeBytes: number
  sourceKind: string
  sourceFileName?: string | null
  description?: string | null
}

export type CyqChenStrategyPageData = {
  requiresReplacement: boolean
  version: number
  independentBuy?: IndependentBuyConfig | null
  sellFallback?: ChipSellFallback | null

  filePath: string
  exists: boolean
  strategies: CyqChenStrategyDraft[]
  backups: CyqChenStrategyBackupItem[]
}

export type CyqChenStrategyFileExportResult = {
  exportedPath: string
}

export type CyqChenStrategyBundleExportResult = {
  exportedPath: string
  backupCount: number
  includesActiveStrategy: boolean
}

export type CyqChenStrategyBackupDiffLine = {
  kind: 'context' | 'backup' | 'active' | 'omitted'
  backupLine: number | null
  activeLine: number | null
  text: string
}

export type CyqChenStrategyBackupDiff = {
  backupId: string
  backupLabel: string
  activeLabel: string
  changedLineCount: number
  lines: CyqChenStrategyBackupDiffLine[]
}

export async function runCyqChenSingleStockTest(request: CyqChenSingleStockRequest) {
  return invoke<CyqChenSingleStockData>('run_cyq_chen_single_stock_test', { request })
}

export async function getCyqChenStrategyPage(sourcePath: string) {
  return invoke<CyqChenStrategyPageData>('get_cyq_chen_strategy_page', { sourcePath })
}

export async function saveCyqChenStrategyFile(
  sourcePath: string,
  strategies: CyqChenStrategyDraft[],
  version: number,

  independentBuy?: IndependentBuyConfig | null,
  sellFallback?: ChipSellFallback | null,
) {
  return invoke<CyqChenStrategyPageData>('save_cyq_chen_strategy_file', {
    sourcePath,
    draft: { version, independentBuy, sellFallback, strategies },
  })
}

export async function checkCyqChenStrategyFileDraft(strategies: CyqChenStrategyDraft[], version: number, independentBuy?: IndependentBuyConfig | null, sellFallback?: ChipSellFallback | null) {
  return invoke<string>('check_cyq_chen_strategy_file_draft', {
    draft: { version, independentBuy, sellFallback, strategies },
  })
}

export async function backupCyqChenStrategyFile(sourcePath: string) {
  return invoke<CyqChenStrategyPageData>('backup_cyq_chen_strategy_file', { sourcePath })
}

export async function autoBackupCyqChenStrategyFileOnEntry(sourcePath: string) {
  return invoke<CyqChenStrategyPageData | null>('auto_backup_cyq_chen_strategy_file_on_entry', {
    sourcePath,
  })
}

export async function createEmptyCyqChenStrategyBackup(sourcePath: string) {
  return invoke<CyqChenStrategyPageData>('create_empty_cyq_chen_strategy_backup', { sourcePath })
}

export async function importCyqChenStrategyBackup(sourcePath: string) {
  const picked = await open({
    multiple: false,
    directory: false,
    filters: [{ name: 'TOML', extensions: ['toml'] }],
  })

  if (!picked || Array.isArray(picked)) {
    return null
  }

  return invoke<CyqChenStrategyPageData>('import_cyq_chen_strategy_backup', {
    sourcePath,
    sourceFile: picked,
  })
}

export async function activateCyqChenStrategyBackup(sourcePath: string, backupId: string) {
  return invoke<CyqChenStrategyPageData>('activate_cyq_chen_strategy_backup', {
    sourcePath,
    backupId,
  })
}

export async function deleteCyqChenStrategyBackup(sourcePath: string, backupId: string) {
  return invoke<CyqChenStrategyPageData>('delete_cyq_chen_strategy_backup', {
    sourcePath,
    backupId,
  })
}

export async function exportCyqChenActiveStrategyFile(sourcePath: string) {
  const targetPath = await save({
    filters: [{ name: 'TOML', extensions: ['toml'] }],
    defaultPath: 'chip_change_rule.toml',
  })

  if (!targetPath) {
    return null
  }

  return invoke<CyqChenStrategyFileExportResult>('export_cyq_chen_active_strategy_file', {
    sourcePath,
    destinationFile: targetPath,
  })
}

export async function exportCyqChenStrategyBackupFile(
  sourcePath: string,
  backupId: string,
) {
  const targetPath = await save({
    filters: [{ name: 'TOML', extensions: ['toml'] }],
    defaultPath: backupId,
  })

  if (!targetPath) {
    return null
  }

  return invoke<CyqChenStrategyFileExportResult>('export_cyq_chen_strategy_backup_file', {
    sourcePath,
    backupId,
    destinationFile: targetPath,
  })
}

export async function exportCyqChenStrategyBundle(sourcePath: string) {
  const targetPath = await save({
    filters: [{ name: 'ZIP', extensions: ['zip'] }],
    defaultPath: 'chip-strategy-assets.zip',
  })

  if (!targetPath) {
    return null
  }

  return invoke<CyqChenStrategyBundleExportResult>('export_cyq_chen_strategy_bundle', {
    sourcePath,
    destinationFile: targetPath,
  })
}

export async function getCyqChenStrategyBackupDiff(sourcePath: string, backupId: string) {
  return invoke<CyqChenStrategyBackupDiff>('get_cyq_chen_strategy_backup_diff', {
    sourcePath,
    backupId,
  })
}
