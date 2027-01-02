import { invoke } from '@tauri-apps/api/core'
import { listen, type UnlistenFn } from '@tauri-apps/api/event'
import { join } from '@tauri-apps/api/path'
import { open, save } from '@tauri-apps/plugin-dialog'
import { exists, mkdir, readDir, readTextFile, remove, writeTextFile } from '@tauri-apps/plugin-fs'
import {
  readStoredSourceImportTimestamp,
  writeStoredSourceImportTimestamp,
  writeStoredSourcePath,
} from '../shared/storage'

export const DEFAULT_MANAGED_SOURCE_DIR = 'source'

export const MANAGED_SOURCE_FILES = [
  {
    id: 'source-db',
    label: '原始行情库',
    description: '行情与指标原始库。',
    fileName: 'stock_data.db',
    expectedSourcePath: 'source/stock_data.db',
    targetRelativePathSuffix: 'stock_data.db',
    extensions: ['db'],
    scanPathHints: [] as string[],
  },
  {
    id: 'dragon-tiger-db',
    label: '龙虎榜库',
    description: '龙虎榜每日明细、席位明细与同步记录。',
    fileName: 'dragon_tiger.db',
    expectedSourcePath: 'source/dragon_tiger.db',
    targetRelativePathSuffix: 'dragon_tiger.db',
    extensions: ['db'],
    scanPathHints: ['dragon', 'tiger'],
  },
  {
    id: 'company-fundamentals-db',
    label: '基本面库',
    description: '公司财务、分红等基本面数据及下载记录。',
    fileName: 'company_fundamentals.db',
    expectedSourcePath: 'source/company_fundamentals.db',
    targetRelativePathSuffix: 'company_fundamentals.db',
    extensions: ['db'],
    scanPathHints: ['fundamentals'],
  },
  {
    id: 'shareholder-counts-db',
    label: '股东人数库',
    description: '股东人数数据及下载记录。',
    fileName: 'shareholder_counts.db',
    expectedSourcePath: 'source/shareholder_counts.db',
    targetRelativePathSuffix: 'shareholder_counts.db',
    extensions: ['db'],
    scanPathHints: ['shareholder'],
  },
  {
    id: 'stock-list',
    label: '股票列表',
    description: '名称、市值和股票基础信息。',
    fileName: 'stock_list.csv',
    expectedSourcePath: 'source/stock_list.csv',
    targetRelativePathSuffix: 'stock_list.csv',
    extensions: ['csv'],
    scanPathHints: [] as string[],
  },
  {
    id: 'trade-calendar',
    label: '交易日历',
    description: '用于日期选择和交易日推导。',
    fileName: 'trade_calendar.csv',
    expectedSourcePath: 'source/trade_calendar.csv',
    targetRelativePathSuffix: 'trade_calendar.csv',
    extensions: ['csv'],
    scanPathHints: [] as string[],
  },
  {
    id: 'result-db',
    label: '评分结果库',
    description: '排名总览与个股详情使用的结果库。',
    fileName: 'scoring_result.db',
    expectedSourcePath: 'source/scoring_result.db',
    targetRelativePathSuffix: 'scoring_result.db',
    extensions: ['db'],
    scanPathHints: [] as string[],
  },
  {
    id: 'similarity-db',
    label: '走势相似度库',
    description: '走势相似榜、每日汇总及计算参数。',
    fileName: 'strategy_similarity.db',
    expectedSourcePath: 'source/strategy_similarity.db',
    targetRelativePathSuffix: 'strategy_similarity.db',
    extensions: ['db'],
    scanPathHints: ['similarity'],
  },
  {
    id: 'concept-performance-db',
    label: '概念表现库',
    description: '概念行情表现聚合结果库。',
    fileName: 'concept_performance.db',
    expectedSourcePath: 'source/concept_performance.db',
    targetRelativePathSuffix: 'concept_performance.db',
    extensions: ['db'],
    scanPathHints: ['concept'],
  },
  {
    id: 'cyq-db',
    label: '筹码库',
    description: 'CYQ 摘要与分桶结果库。',
    fileName: 'cyq.db',
    expectedSourcePath: 'source/cyq.db',
    targetRelativePathSuffix: 'cyq.db',
    extensions: ['db'],
    scanPathHints: ['cyq', 'chip'],
  },
  {
    id: 'cyq-chen-db',
    label: '新筹码库',
    description: '筹码摘要与分桶结果库。',
    fileName: 'cyq_chen.db',
    expectedSourcePath: 'source/cyq_chen.db',
    targetRelativePathSuffix: 'cyq_chen.db',
    extensions: ['db'],
    scanPathHints: ['cyq', 'chen', 'chip'],
  },
  {
    id: 'minute-intraday-db',
    label: '分钟行情库',
    description: '分钟行情与五日分时指标库。',
    fileName: 'minute_intraday.db',
    expectedSourcePath: 'source/minute_intraday.db',
    targetRelativePathSuffix: 'minute_intraday.db',
    extensions: ['db'],
    scanPathHints: ['minute', 'intraday'],
  },
  {
    id: 'volume-ratio-db',
    label: '量比基准库',
    description: '日内量比分时基准与开盘五分钟高点缓存。',
    fileName: 'intraday_volume_ratio.sqlite3',
    expectedSourcePath: 'source/intraday_volume_ratio.sqlite3',
    targetRelativePathSuffix: 'intraday_volume_ratio.sqlite3',
    extensions: ['sqlite3'],
    scanPathHints: ['volume', 'ratio'],
  },
  {
    id: 'manipulation-behavior-db',
    label: '操盘行为与持仓库',
    description: '处罚文书整理的行为事件与持仓检查。',
    fileName: 'real_trading_behavior.db',
    expectedSourcePath: 'source/real_trading_behavior.db',
    targetRelativePathSuffix: 'real_trading_behavior.db',
    extensions: ['db'],
    scanPathHints: ['behavior', 'manipulation'],
  },
  {
    id: 'chip-change-rule',
    label: '筹码策略文件',
    description: '新筹码计算与测试使用的策略配置，内容在筹码策略页维护。',
    fileName: 'chip_change_rule.toml',
    expectedSourcePath: 'source/chip_change_rule.toml',
    targetRelativePathSuffix: 'chip_change_rule.toml',
    extensions: ['toml'],
    scanPathHints: ['chip', 'change', 'rule'],
  },
  {
    id: 'score-rule',
    label: '机会策略文件',
    description: '机会场景、规则与跟踪表达式配置，内容在机会策略页维护。',
    fileName: 'score_rule.toml',
    expectedSourcePath: 'source/score_rule.toml',
    targetRelativePathSuffix: 'score_rule.toml',
    extensions: ['toml'],
    scanPathHints: ['rule'],
  },
  {
    id: 'indicator-config',
    label: '指标配置',
    description: '后端计算指标表达式使用的配置。',
    fileName: 'ind.toml',
    expectedSourcePath: 'source/ind.toml',
    targetRelativePathSuffix: 'ind.toml',
    extensions: ['toml'],
    scanPathHints: ['ind'],
  },
  {
    id: 'chart-indicator-config',
    label: '图表指标配置',
    description: '详情页图表渲染使用的配置。',
    fileName: 'chart_indicators.toml',
    expectedSourcePath: 'source/chart_indicators.toml',
    targetRelativePathSuffix: 'chart_indicators.toml',
    extensions: ['toml'],
    scanPathHints: ['chart', 'indicator'],
  },
  {
    id: 'concept-source-config',
    label: '概念源配置',
    description: '默认概念数据源配置（财联社 / 同花顺 / 东方财富）。',
    fileName: 'concept_source.toml',
    expectedSourcePath: 'source/concept_source.toml',
    targetRelativePathSuffix: 'concept_source.toml',
    extensions: ['toml'],
    scanPathHints: ['concept', 'source'],
  },
  {
    id: 'ths-concepts',
    label: '同花顺概念',
    description: '同花顺概念原始映射表（备用与历史兼容）。',
    fileName: 'stock_concepts.csv',
    expectedSourcePath: 'source/stock_concepts.csv',
    targetRelativePathSuffix: 'stock_concepts.csv',
    extensions: ['csv'],
    scanPathHints: [] as string[],
  },
  {
    id: 'multi-concepts',
    label: '多源概念',
    description: '财联社、同花顺、东方财富多源概念映射表（含财联社核心概念）。',
    fileName: 'stock_concepts_multi.csv',
    expectedSourcePath: 'source/stock_concepts_multi.csv',
    targetRelativePathSuffix: 'stock_concepts_multi.csv',
    extensions: ['csv'],
    scanPathHints: ['multi', 'concept'],
  },
] as const

export type ManagedSourceFileId = (typeof MANAGED_SOURCE_FILES)[number]['id']

export type ManagedSourceFileStatus = (typeof MANAGED_SOURCE_FILES)[number] & {
  isImported: boolean
  targetPath: string
}

export type ManagedSourceStatus = {
  sourceDir: string
  sourcePath: string
  importedAt: string | null
  isReady: boolean
  items: ManagedSourceFileStatus[]
}

export type ManagedSourceExportResult = {
  sourcePath: string
  exportedPath: string
  fileCount: number
}

export type ManagedSourceFileExportResult = {
  fileId: ManagedSourceFileId
  fileName: string
  sourcePath: string
  exportedPath: string
}

export type ManagedSourceDirectoryImportResult = {
  scannedPath: string
  importedFileIds: ManagedSourceFileId[]
  missingFileIds: ManagedSourceFileId[]
  status: ManagedSourceStatus
}

export type ManagedSourceZipImportResult = {
  sourcePath: string
  importedPath: string
  extractedFileCount: number
}

export type ManagedSourceCacheBackup = {
  version: 1
  exportedAt: string
  localStorage: Record<string, string>
  sessionStorage: Record<string, string>
}

export type ManagedSourceCacheExportResult = {
  exportedPath: string
  localStorageCount: number
  sessionStorageCount: number
}

export type ManagedSourceCacheImportResult = {
  importedPath: string
  localStorageCount: number
  sessionStorageCount: number
}

export type ManagedSourceImportProgress = {
  importId: string
  targetRelativePath: string
  phase: 'started' | 'progress' | 'completed' | 'failed'
  bytesCopied: number
  totalBytes: number | null
  error: string | null
}

export type ManagedSourceImportProgressCallback = (progress: ManagedSourceImportProgress) => void

export type ManagedSourceDbPreviewRow = {
  tsCode: string
  tradeDate: string
  adjType: string
  open: number | null
  high: number | null
  low: number | null
  close: number | null
  preClose: number | null
  pctChg: number | null
  vol: number | null
  amount: number | null
  tor: number | null
}

export type ManagedSourceDbPreviewResult = {
  sourcePath: string
  dbPath: string
  rowCount: number
  matchedRows: number
  minTradeDate: string | null
  maxTradeDate: string | null
  rows: ManagedSourceDbPreviewRow[]
}

export type ManagedSourceDatasetId =
  | 'stock-data-base'
  | 'stock-data-indicators'
  | 'ind_m'
  | 'dragon-tiger-top-list'
  | 'dragon-tiger-top-inst'
  | 'strategy-triggers'
  | 'score-summary'
  | 'rule-details'
  | 'scene-details'
  | 'strategy-trigger-similarity-rank'
  | 'strategy-trigger-similarity-summary'
  | 'strategy-trigger-similarity-meta'
  | 'concept-performance'
  | 'cyq-snapshot'
  | 'cyq-bins'
  | 'cyq-chen-snapshot'
  | 'cyq-chen-bins'
  | 'manipulation-events'
  | 'manipulation-holdings'
  | 'stock-list-csv'
  | 'trade-calendar-csv'
  | 'stock-concepts-csv'
  | 'stock-concepts-multi-csv'

export type ManagedSourceDatasetPreviewResult = {
  sourcePath: string
  targetPath: string
  datasetId: ManagedSourceDatasetId
  datasetLabel: string
  rowCount: number
  matchedRows: number
  columns: string[]
  rows: string[][]
}

const MANAGED_SOURCE_IMPORT_EVENT = 'managed-source-import'
const IMPORT_TERMINAL_EVENT_WAIT_MS = 1200

function isMobileClient() {
  if (typeof navigator === 'undefined') {
    return false
  }

  return /android|iphone|ipad|ipod/i.test(navigator.userAgent.toLowerCase())
}

function buildExportStamp() {
  return new Date().toISOString().replace(/[:.]/g, '-').slice(0, 19)
}

export function isDirectoryImportSupported() {
  return !isMobileClient()
}

export function isAndroidClient() {
  return typeof navigator !== 'undefined' && /android/i.test(navigator.userAgent)
}

export async function requestAndroidWarehouseAccess() {
  return invoke<boolean>('request_android_warehouse_access')
}

export async function pickAndroidWarehouseDirectory() {
  return invoke<string | null>('pick_android_warehouse_directory')
}

export async function allowImportPath(path: string, directory: boolean, recursive: boolean) {
  await invoke('allow_import_path', { path, directory, recursive })
}

export async function getWarehouseRoot() {
  return invoke<string>('get_warehouse_root')
}

export async function setWarehouseRoot(path: string) {
  return invoke<string>('set_warehouse_root', { path })
}

export type WarehouseMoveResult = {
  sourceRoot: string
  targetRoot: string
  fileCount: number
  totalBytes: number
}

export async function moveWarehouseSource(targetRoot: string) {
  return invoke<WarehouseMoveResult>('move_warehouse_source', { targetRoot })
}

function createImportId() {
  return `${Date.now()}-${Math.random().toString(36).slice(2, 10)}`
}

async function copyImportFileToAppData(
  sourcePath: string,
  targetRelativePath: string,
  onProgress?: ManagedSourceImportProgressCallback,
) {
  const importId = createImportId()
  let unlisten: UnlistenFn | null = null

  try {
    let resolveCompletion!: (progress: ManagedSourceImportProgress) => void
    let rejectCompletion!: (error: Error) => void
    const progressState: {
      lastProgress: ManagedSourceImportProgress | null
      terminalProgress: ManagedSourceImportProgress | null
    } = {
      lastProgress: null,
      terminalProgress: null,
    }
    const completionPromise = new Promise<ManagedSourceImportProgress>((resolve, reject) => {
      resolveCompletion = resolve
      rejectCompletion = (error) => reject(error)
    })
    void completionPromise.catch(() => {})

    unlisten = await listen<ManagedSourceImportProgress>(MANAGED_SOURCE_IMPORT_EVENT, (event) => {
      const payload = event.payload
      if (payload.importId !== importId || payload.targetRelativePath !== targetRelativePath) {
        return
      }

      progressState.lastProgress = payload
      onProgress?.(payload)

      if (payload.phase === 'completed') {
        progressState.terminalProgress = payload
        resolveCompletion(payload)
        return
      }

      if (payload.phase === 'failed') {
        progressState.terminalProgress = payload
        rejectCompletion(new Error(payload.error ?? `导入失败: ${targetRelativePath}`))
      }
    })

    const invokePromise = invoke('copy_import_file_to_appdata', { sourcePath, targetRelativePath, importId }).then(
      () => undefined,
      (error) => {
        throw new Error(String(error))
      },
    )
    void invokePromise.catch(() => {})

    const invokeSettledBeforeTerminalEvent = await Promise.race([
      invokePromise.then(() => true),
      completionPromise.then(() => false),
    ])

    if (!invokeSettledBeforeTerminalEvent) {
      return
    }

    if (progressState.terminalProgress?.phase === 'completed') {
      return
    }

    let terminalEventTimer: ReturnType<typeof setTimeout> | null = null
    const receivedTerminalEvent = await Promise.race([
      completionPromise.then(() => true),
      new Promise<boolean>((resolve) => {
        terminalEventTimer = setTimeout(() => resolve(false), IMPORT_TERMINAL_EVENT_WAIT_MS)
      }),
    ]).finally(() => {
      if (terminalEventTimer !== null) {
        clearTimeout(terminalEventTimer)
      }
    })
    if (receivedTerminalEvent) {
      return
    }

    if (
      progressState.lastProgress &&
      progressState.lastProgress.phase !== 'completed' &&
      progressState.lastProgress.phase !== 'failed'
    ) {
      onProgress?.({
        ...progressState.lastProgress,
        phase: 'completed',
        bytesCopied:
          progressState.lastProgress.totalBytes ?? progressState.lastProgress.bytesCopied,
        error: null,
      })
    }
  } finally {
    unlisten?.()
  }
}

function buildRelativePath(...parts: string[]) {
  return parts
    .flatMap((part) => part.split('/'))
    .map((part) => part.trim())
    .filter((part) => part !== '')
    .join('/')
}

function decodePathLike(value: string) {
  try {
    return decodeURIComponent(value)
  } catch {
    return value
  }
}

function extractFileName(pathLike: string) {
  const decoded = decodePathLike(pathLike).replace(/[?#].*$/, '')
  const slashSegment = decoded.split(/[\\/]/).pop() ?? decoded
  return slashSegment.split(':').pop()?.trim() ?? slashSegment.trim()
}

function scoreSourceCandidate(sourcePath: string, targetFile: (typeof MANAGED_SOURCE_FILES)[number]) {
  const fileName = extractFileName(sourcePath).toLowerCase()
  if (fileName !== targetFile.fileName.toLowerCase()) {
    return null
  }

  const decodedPath = decodePathLike(sourcePath).toLowerCase()
  let score = 100
  targetFile.scanPathHints.forEach((token) => {
    if (decodedPath.includes(token.toLowerCase())) {
      score += 20
    }
  })
  return score
}

async function resolveAbsoluteTargetPath(relativePath: string) {
  const basePath = await getWarehouseRoot()
  return join(basePath, ...relativePath.split('/'))
}

async function resolveManagedSourceRootPath(sourceDir: string) {
  return resolveAbsoluteTargetPath(sourceDir)
}

async function ensureTargetParentDir(relativePath: string) {
  const segments = relativePath.split('/')
  segments.pop()
  if (segments.length === 0) {
    return
  }
  await mkdir(await resolveAbsoluteTargetPath(segments.join('/')), { recursive: true })
}

function getTargetRelativePath(targetFile: (typeof MANAGED_SOURCE_FILES)[number], sourceDir: string) {
  return buildRelativePath(sourceDir, targetFile.targetRelativePathSuffix)
}

async function copyManagedSourceFileToTarget(
  sourcePath: string,
  targetFile: (typeof MANAGED_SOURCE_FILES)[number],
  sourceDir: string,
  onProgress?: ManagedSourceImportProgressCallback,
) {
  const targetRelativePath = getTargetRelativePath(targetFile, sourceDir)
  await ensureTargetParentDir(targetRelativePath)
  await copyImportFileToAppData(sourcePath, targetRelativePath, onProgress)
}

async function findFilesByNameInDirectory(rootPath: string) {
  const queue = [rootPath]
  const visited = new Set<string>()
  const matches = new Map<ManagedSourceFileId, { sourcePath: string; score: number }>()

  while (queue.length > 0) {
    const currentPath = queue.shift()
    if (!currentPath || visited.has(currentPath)) {
      continue
    }
    visited.add(currentPath)

    const entries = await readDir(currentPath)
    for (const entry of entries) {
      const entryPath = await join(currentPath, entry.name)
      if (entry.isDirectory) {
        queue.push(entryPath)
        continue
      }
      if (!entry.isFile) {
        continue
      }

      MANAGED_SOURCE_FILES.forEach((targetFile) => {
        const score = scoreSourceCandidate(entryPath, targetFile)
        if (score === null) {
          return
        }
        const current = matches.get(targetFile.id)
        if (!current || score > current.score) {
          matches.set(targetFile.id, { sourcePath: entryPath, score })
        }
      })
    }
  }

  return matches
}

function findManagedSourceFile(fileId: ManagedSourceFileId) {
  return MANAGED_SOURCE_FILES.find((item) => item.id === fileId) ?? null
}

function snapshotStorage(storage: Storage | null | undefined) {
  if (!storage) {
    return {}
  }

  const out: Record<string, string> = {}
  for (let index = 0; index < storage.length; index += 1) {
    const key = storage.key(index)
    if (!key) {
      continue
    }
    const value = storage.getItem(key)
    if (value === null) {
      continue
    }
    out[key] = value
  }
  return out
}

function applyStorageSnapshot(storage: Storage | null | undefined, payload: Record<string, string>) {
  if (!storage) {
    return 0
  }

  Object.entries(payload).forEach(([key, value]) => {
    storage.setItem(key, value)
  })
  return Object.keys(payload).length
}

export async function ensureManagedSourcePath(_sourceDirInput?: string) {
  const sourceDir = DEFAULT_MANAGED_SOURCE_DIR
  const sourcePath = await resolveManagedSourceRootPath(sourceDir)
  writeStoredSourcePath(sourcePath)
  return sourcePath
}

export async function inspectManagedSourceStatus(_sourceDirInput?: string): Promise<ManagedSourceStatus> {
  const sourceDir = DEFAULT_MANAGED_SOURCE_DIR
  const sourcePath = await ensureManagedSourcePath(sourceDir)
  const items = await Promise.all(
    MANAGED_SOURCE_FILES.map(async (item) => {
      const targetRelativePath = getTargetRelativePath(item, sourceDir)
      return {
        ...item,
        isImported: await exists(await resolveAbsoluteTargetPath(targetRelativePath)),
        targetPath: await resolveAbsoluteTargetPath(targetRelativePath),
      }
    }),
  )

  return {
    sourceDir,
    sourcePath,
    importedAt: readStoredSourceImportTimestamp(),
    isReady: items.every((item) => item.isImported),
    items,
  }
}

export async function previewManagedSourceDataset(
  datasetId: ManagedSourceDatasetId,
  _sourceDirInput?: string,
  filters?: {
    tradeDate?: string
    tsCode?: string
    limit?: number
  },
) {
  const sourceDir = DEFAULT_MANAGED_SOURCE_DIR
  await ensureManagedSourcePath(sourceDir)

  return invoke<ManagedSourceDatasetPreviewResult>('preview_managed_source_dataset', {
    sourceDir,
    datasetId,
    tradeDate: filters?.tradeDate?.trim() ? filters.tradeDate.trim() : null,
    tsCode: filters?.tsCode?.trim() ? filters.tsCode.trim().toUpperCase() : null,
    limit: filters?.limit ?? null,
  })
}

export async function importManagedSourceFile(
  fileId: ManagedSourceFileId,
  _sourceDirInput?: string,
  onProgress?: ManagedSourceImportProgressCallback,
) {
  const targetFile = findManagedSourceFile(fileId)
  if (!targetFile) {
    throw new Error(`未知导入项: ${fileId}`)
  }

  const picked = await open({
    multiple: false,
    directory: false,
    filters: [{ name: targetFile.label, extensions: [...targetFile.extensions] }],
  })

  if (!picked || Array.isArray(picked)) {
    return null
  }

  const sourceDir = DEFAULT_MANAGED_SOURCE_DIR
  const pickedFileName = extractFileName(picked)
  if (pickedFileName.toLowerCase() !== targetFile.fileName.toLowerCase()) {
    throw new Error(`文件名不匹配，应为 ${targetFile.fileName}，当前选择的是 ${pickedFileName}`)
  }

  await ensureManagedSourcePath(sourceDir)
  await allowImportPath(picked, false, false)
  await copyManagedSourceFileToTarget(picked, targetFile, sourceDir, onProgress)
  writeStoredSourceImportTimestamp(new Date().toISOString())
  return inspectManagedSourceStatus(sourceDir)
}

export async function importManagedSourceDirectory(
  _sourceDirInput?: string,
  onProgress?: ManagedSourceImportProgressCallback,
) {
  const picked = await open({
    multiple: false,
    directory: true,
  })

  if (!picked || Array.isArray(picked)) {
    return null
  }

  const sourceDir = DEFAULT_MANAGED_SOURCE_DIR
  await allowImportPath(picked, true, true)
  await ensureManagedSourcePath(sourceDir)

  const matchedFiles = await findFilesByNameInDirectory(picked)
  const importedFileIds: ManagedSourceFileId[] = []
  const missingFileIds: ManagedSourceFileId[] = []

  for (const targetFile of MANAGED_SOURCE_FILES) {
    const matched = matchedFiles.get(targetFile.id)
    if (!matched) {
      missingFileIds.push(targetFile.id)
      continue
    }
    await copyManagedSourceFileToTarget(matched.sourcePath, targetFile, sourceDir, onProgress)
    importedFileIds.push(targetFile.id)
  }

  if (importedFileIds.length > 0) {
    writeStoredSourceImportTimestamp(new Date().toISOString())
  }

  return {
    scannedPath: picked,
    importedFileIds,
    missingFileIds,
    status: await inspectManagedSourceStatus(sourceDir),
  } satisfies ManagedSourceDirectoryImportResult
}

export async function importManagedSourceZip(_sourceDirInput?: string) {
  const picked = await open({
    multiple: false,
    directory: false,
    filters: [{ name: 'ZIP', extensions: ['zip'] }],
  })

  if (!picked || Array.isArray(picked)) {
    return null
  }

  const sourceDir = DEFAULT_MANAGED_SOURCE_DIR
  await ensureManagedSourcePath(sourceDir)
  await allowImportPath(picked, false, false)

  const result = await invoke<ManagedSourceZipImportResult>('import_managed_source_zip', {
    sourceDir,
    sourcePath: picked,
  })
  writeStoredSourceImportTimestamp(new Date().toISOString())
  return result
}

export async function clearManagedSourceData(_sourceDirInput?: string) {
  const sourceDir = DEFAULT_MANAGED_SOURCE_DIR
  await ensureManagedSourcePath(sourceDir)
  const sourcePath = await resolveAbsoluteTargetPath(sourceDir)
  if (await exists(sourcePath)) {
    await remove(sourcePath, { recursive: true })
  }
  writeStoredSourceImportTimestamp('')
  return inspectManagedSourceStatus(sourceDir)
}

export async function removeManagedSourceFile(
  fileId: ManagedSourceFileId,
  _sourceDirInput?: string,
) {
  const targetFile = findManagedSourceFile(fileId)
  if (!targetFile) {
    throw new Error(`未知文件项: ${fileId}`)
  }

  const sourceDir = DEFAULT_MANAGED_SOURCE_DIR
  await ensureManagedSourcePath(sourceDir)
  if (fileId === 'result-db') {
    await invoke('delete_managed_result_db', { sourceDir })
    return inspectManagedSourceStatus(sourceDir)
  }
  if (fileId === 'cyq-chen-db') {
    await removeManagedCyqChenStorage(true)
    return inspectManagedSourceStatus(sourceDir)
  }

  const targetRelativePath = getTargetRelativePath(targetFile, sourceDir)
  if (await exists(await resolveAbsoluteTargetPath(targetRelativePath))) {
    await remove(await resolveAbsoluteTargetPath(targetRelativePath))
  }
  for (const suffix of ['-wal', '-shm', '.wal']) {
    const sidecar = await resolveAbsoluteTargetPath(`${targetRelativePath}${suffix}`)
    if (await exists(sidecar)) {
      await remove(sidecar)
    }
  }

  return inspectManagedSourceStatus(sourceDir)
}

export async function removeManagedCyqChenStorage(removeOfficial: boolean) {
  const sourceDir = DEFAULT_MANAGED_SOURCE_DIR
  await ensureManagedSourcePath(sourceDir)
  return invoke('delete_managed_cyq_chen_storage', { sourceDir, removeOfficial })
}

export async function exportManagedSourceDirectory(_sourceDirInput?: string) {
  const sourceDir = DEFAULT_MANAGED_SOURCE_DIR
  await ensureManagedSourcePath(sourceDir)

  if (isMobileClient()) {
    const targetPath = await save({
      filters: [{ name: 'ZIP', extensions: ['zip'] }],
      defaultPath: `lianghua-source-${buildExportStamp()}.zip`,
    })

    if (!targetPath) {
      return null
    }

    return invoke<ManagedSourceExportResult>('export_managed_source_directory_mobile', {
      sourceDir,
      destinationFile: targetPath,
    })
  }

  const picked = await open({
    multiple: false,
    directory: true,
  })

  if (!picked || Array.isArray(picked)) {
    return null
  }

  return invoke<ManagedSourceExportResult>('export_managed_source_directory', {
    sourceDir,
    destinationDir: picked,
  })
}

export async function exportManagedSourceFile(
  fileId: ManagedSourceFileId,
  _sourceDirInput?: string,
) {
  const targetFile = findManagedSourceFile(fileId)
  if (!targetFile) {
    throw new Error(`未知文件项: ${fileId}`)
  }

  const sourceDir = DEFAULT_MANAGED_SOURCE_DIR
  await ensureManagedSourcePath(sourceDir)

  const targetRelativePath = getTargetRelativePath(targetFile, sourceDir)
  if (!(await exists(await resolveAbsoluteTargetPath(targetRelativePath)))) {
    throw new Error(`${targetFile.label} 当前还没导入，无法导出`)
  }

  const targetPath = await save({
    filters: [{ name: targetFile.label, extensions: [...targetFile.extensions] }],
    defaultPath: targetFile.fileName,
  })

  if (!targetPath) {
    return null
  }

  return invoke<ManagedSourceFileExportResult>('export_managed_source_file', {
    sourceDir,
    fileId,
    destinationFile: targetPath,
  })
}

export async function exportManagedCacheData() {
  const backup: ManagedSourceCacheBackup = {
    version: 1,
    exportedAt: new Date().toISOString(),
    localStorage: snapshotStorage(window.localStorage),
    sessionStorage: snapshotStorage(window.sessionStorage),
  }

  const targetPath = await save({
    filters: [{ name: 'JSON', extensions: ['json'] }],
    defaultPath: `lianghua-cache-${buildExportStamp()}.json`,
  })

  if (!targetPath) {
    return null
  }

  await writeTextFile(targetPath, JSON.stringify(backup, null, 2))
  return {
    exportedPath: targetPath,
    localStorageCount: Object.keys(backup.localStorage).length,
    sessionStorageCount: Object.keys(backup.sessionStorage).length,
  } satisfies ManagedSourceCacheExportResult
}

export async function importManagedCacheData() {
  const picked = await open({
    multiple: false,
    directory: false,
    filters: [{ name: 'JSON', extensions: ['json'] }],
  })

  if (!picked || Array.isArray(picked)) {
    return null
  }

  const rawText = await readTextFile(picked)
  let parsed: unknown
  try {
    parsed = JSON.parse(rawText)
  } catch {
    throw new Error('缓存备份文件不是合法 JSON')
  }

  if (
    !parsed ||
    typeof parsed !== 'object' ||
    Array.isArray(parsed) ||
    !('localStorage' in parsed) ||
    !('sessionStorage' in parsed)
  ) {
    throw new Error('缓存备份文件格式不正确')
  }

  const localStoragePayload =
    parsed.localStorage && typeof parsed.localStorage === 'object' && !Array.isArray(parsed.localStorage)
      ? Object.fromEntries(
          Object.entries(parsed.localStorage as Record<string, unknown>).filter(
            (entry): entry is [string, string] => typeof entry[1] === 'string',
          ),
        )
      : {}
  const sessionStoragePayload =
    parsed.sessionStorage && typeof parsed.sessionStorage === 'object' && !Array.isArray(parsed.sessionStorage)
      ? Object.fromEntries(
          Object.entries(parsed.sessionStorage as Record<string, unknown>).filter(
            (entry): entry is [string, string] => typeof entry[1] === 'string',
          ),
        )
      : {}

  const localStorageCount = applyStorageSnapshot(
    window.localStorage,
    localStoragePayload,
  )
  const sessionStorageCount = applyStorageSnapshot(
    window.sessionStorage,
    sessionStoragePayload,
  )

  return {
    importedPath: picked,
    localStorageCount,
    sessionStorageCount,
  } satisfies ManagedSourceCacheImportResult
}
