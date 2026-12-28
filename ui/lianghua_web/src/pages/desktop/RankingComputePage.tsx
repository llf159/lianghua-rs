import { useTaskControl } from '../../shared/taskControl'
import { formatTradeDate, inputDateToCompact } from '../../shared/tradeDate'
import { formatElapsedMs } from '../../shared/dataTaskProgressUtils'
import { forwardRef, useDeferredValue, useEffect, useImperativeHandle, useRef, useState } from 'react'
import type { UnlistenFn } from '@tauri-apps/api/event'
import {
  inspectManagedSourceStatus,
  removeManagedCyqChenStorage,
  removeManagedSourceFile,
} from '../../apis/managedSource'
import {
  getIndicatorManagePage,
  listenDataDownloadProgress,
  runFiveDayIndicatorsRebuild,
  runPanelIndicatorsRebuild,
  runStockDataIndicatorColumnsDelete,
  runStockDataIndicatorColumnsRebuild,
  saveIndicatorManagePage,
  type DataDownloadProgress,
  type DataDownloadRunResult,
  type IndicatorDbCompare,
  type IndicatorManageDraft,
  type IndicatorManageItem,
  type IndicatorManagePageData,
} from '../../apis/dataDownload'
import IndicatorDbComparePanel from './components/IndicatorDbComparePanel'
import {
  getRankingComputeStatus,
  previewRankingScoreCalculationWarnings,
  runConceptPerformanceCompute,
  runCyqChenCompute,
  runCyqCompute,
  runRankingScoreCalculation,
  type RankComputeDbRange,
  type RankComputeResultContinuity,
  type RankingComputeStatus,
} from '../../apis/rankingCompute'
import { getDownloadComputeOverview } from '../../apis/downloadCompute'
import {
  getStrategyTriggerSimilarityRankingProgress,
  runStrategyTriggerSimilarityRankingRange,
  type StrategyTriggerRankingProgress,
} from '../../apis/strategyTriggerSimilarity'
import {
  getCyqChenStrategyBackupDiff,
  getCyqChenStrategyPage,
  type CyqChenStrategyBackupDiff,
} from '../../apis/cyqChen'
import {
  getManagedStrategyAssetsStatus,
  getManagedStrategyBackupDiff,
  type ManagedStrategyBackupDiff,
} from '../../apis/strategyAssets'
import DataTaskProgress from '../../shared/DataTaskProgress'
import {
  calcProgressPercent,
  formatProgressDuration,
  formatProgressEstimate,
  getCurrentObjectText,
  getPhaseStep,
  getProgressCounterText,
  normalizeProgressPhase,
  type ProgressWorkflowStep,
  useAnimatedProgressPercent,
  useProgressTiming,
} from '../../shared/dataTaskProgressUtils'
import ConfirmDialog from '../../shared/ConfirmDialog'
import './css/DataDownloadPage.css'
import './css/RankingComputePage.css'

type BusyAction =
  | 'idle'
  | 'loading'
  | 'computing'
  | 'similarity-ranking-computing'
  | 'recomputing-similarity-db'
  | 'recomputing-result-db'
  | 'cyq-computing'
  | 'cyq-chen-computing'
  | 'recomputing-cyq-chen-db'
  | 'deleting-cyq-chen-db'
  | 'discarding-cyq-chen-rebuild'
  | 'indicator-running'
  | 'panel-indicator-running'
  | 'five-day-indicator-running'
type IndicatorEditorMode = 'create' | 'edit'
type FeedbackSlot = 'status' | 'rank' | 'similarityRank' | 'otherData' | 'cyq' | 'cyqChen' | 'indicatorTask' | 'fiveDayIndicatorTask'
type CardFeedback = Record<FeedbackSlot, { notice: string; error: string }>
type PendingConfirmState =
  | { kind: 'delete-indicator'; item: IndicatorManageItem }
  | { kind: 'delete-stock-indicator-columns' }
  | { kind: 'recompute-result-db' }
  | { kind: 'recompute-similarity-db' }
  | { kind: 'recompute-cyq-chen-db' }
  | { kind: 'delete-cyq-chen-db' }
  | { kind: 'discard-cyq-chen-rebuild' }
  | {
      kind: 'run-ranking-with-strategy-change'
      startDate: string
      endDate: string
      changedLineCount: number
    }
  | null

const DEFAULT_SIMILARITY_WINDOW_TRADE_DAYS = 20
const DEFAULT_SIMILARITY_POOL_SEGMENTS = 5
const DEFAULT_SIMILARITY_OUTCOME_TRADE_DAYS = 10
const DEFAULT_SIMILARITY_SAMPLE_GAP_TRADE_DAYS = 20
const DEFAULT_SIMILARITY_BENCHMARK_INDEX_CODE = '000001.SH'
const SIMILARITY_PHASES = [
  { key: 'prepare', label: '准备数据' },
  { key: 'select-templates', label: '筛选历史模板' },
  { key: 'candidate-fingerprints', label: '历史模板指纹' },
  { key: 'target-fingerprints', label: '当日股票指纹' },
  { key: 'candidate-index', label: '候选索引与权重' },
  { key: 'ranking', label: '全市场精排' },
  { key: 'validate', label: '校验数据' },
  { key: 'write', label: '写入排行榜' },
  { key: 'read-result', label: '读取结果' },
]
const SIMILARITY_BENCHMARK_INDEX_LABELS: Record<string, string> = {
  '000001.SH': '上证指数',
  '399001.SZ': '深证成指',
  '399300.SZ': '沪深300',
  '399905.SZ': '中证500',
  '399006.SZ': '创业板指',
  '000016.SH': '上证50',
  '000852.SH': '中证1000',
}

function createEmptyCardFeedback(): CardFeedback {
  return {
    status: { notice: '', error: '' },
    rank: { notice: '', error: '' },
    similarityRank: { notice: '', error: '' },
    otherData: { notice: '', error: '' },
    cyq: { notice: '', error: '' },
    cyqChen: { notice: '', error: '' },
    indicatorTask: { notice: '', error: '' },
    fiveDayIndicatorTask: { notice: '', error: '' },
  }
}

function compactDateToInput(value: string | null | undefined) {
  if (!value || !/^\d{8}$/.test(value)) {
    return ''
  }

  return `${value.slice(0, 4)}-${value.slice(4, 6)}-${value.slice(6, 8)}`
}

function describeDbRange(range: RankComputeDbRange | null | undefined) {
  if (!range) {
    return '读取中...'
  }

  if (!range.exists) {
    return `${range.fileName} 不存在`
  }

  if (!range.minTradeDate || !range.maxTradeDate) {
    return `${range.fileName} 已存在，但当前表里没有交易日数据`
  }

  return `${formatTradeDate(range.minTradeDate)} 至 ${formatTradeDate(range.maxTradeDate)}`
}

function describeResultDbContinuity(check: RankComputeResultContinuity | null | undefined) {
  if (!check) {
    return '读取中...'
  }

  if (!check.checked) {
    return '当前结果库暂无可检查区间'
  }

  return check.isContinuous ? '交易日连续' : '存在交易日缺口'
}

function formatDateSample(values: string[]) {
  if (values.length === 0) {
    return '--'
  }

  return values.map((value) => formatTradeDate(value)).join('、')
}

function isCalculationBehind(
  range: RankComputeDbRange | null | undefined,
  referenceTradeDate: string | null | undefined,
) {
  if (!range) {
    return false
  }

  if (!range.exists || !range.maxTradeDate) {
    return true
  }

  return Boolean(referenceTradeDate && range.maxTradeDate < referenceTradeDate)
}

function buildEmptyIndicatorDraft(): IndicatorManageDraft {
  return {
    name: '',
    scope: 'stock',
    expr: '',
    prec: 2,
  }
}

function normalizeIndicatorPrecInput(raw: string, fallback: number) {
  const trimmed = raw.trim()
  if (trimmed === '') {
    return fallback
  }

  if (!/^\d+$/.test(trimmed)) {
    return fallback
  }

  return Math.max(0, Number(trimmed))
}

function normalizeCyqFactorInput(raw: string) {
  const trimmed = raw.trim()
  if (trimmed === '') {
    return 50
  }
  if (!/^\d+$/.test(trimmed)) {
    return 50
  }
  return Math.max(2, Number(trimmed))
}

function normalizePositiveInt(raw: string, fallback: number, minimum = 1) {
  const parsed = Number.parseInt(raw.trim(), 10)
  return Number.isFinite(parsed) ? Math.max(minimum, parsed) : fallback
}

function formatPhaseLabel(phase: string | null | undefined) {
  switch (normalizeProgressPhase(phase)) {
    case 'delete_stock_data_indicator_columns':
      return '清空指标列'
    case 'rebuild_stock_data_indicator_columns':
      return '补算指标列'
    case 'panel_indicators':
      return '市场/横截面指标'
    case 'trigger_prepare': return '准备触发数据'
    case 'trigger_compute': return '逐股计算机会触发'
    case 'trigger_write': return '读取断点暂存'
    case 'trigger_commit': return '提交机会触发结果'
    case 'compute_cyq':
      return '筹码计算'
    case 'compute_cyq_chen':
      return '新筹码计算'
    case 'done':
      return '任务完成'
    case 'started':
      return '已启动'
    case 'failed':
      return '下载失败'
    default:
      return '运行中'
  }
}

function getProgressWorkflow(action: string | null | undefined) {
  switch (action) {
    case 'delete-stock-data-indicator-columns':
      return ['delete_stock_data_indicator_columns'] as string[]
    case 'rebuild-stock-data-indicator-columns':
      return [
        {
          key: 'stock_indicators',
          label: '逐股指标',
          phases: ['rebuild_stock_data_indicator_columns'],
        },
        {
          key: 'market_indicators',
          label: '市场指标',
          phases: ['panel_indicators'],
        },
      ] as ProgressWorkflowStep[]
    case 'rebuild-panel-indicators':
      return [
        {
          key: 'market_indicators',
          label: '市场指标',
          phases: ['panel_indicators'],
        },
      ] as ProgressWorkflowStep[]
    case 'cyq':
      return ['compute_cyq'] as string[]
    case 'cyq-chen':
      return ['compute_cyq_chen'] as string[]
    case 'score':
      return ['trigger_prepare', 'trigger_compute', 'trigger_write', 'trigger_commit'] as string[]
    default:
      return null
  }
}

type RankingComputePageProps = {
  mergedMode?: boolean
  sectionMode?: 'all' | 'compute' | 'maintenance'
  statusRefreshSignal?: number
  onMainTaskComplete?: () => void
}

export type DailyRankingOutcome = {
  completed: boolean
  strategyChanged: boolean
}

export type RankingComputePageHandle = {
  runDailyRankingWorkflow: (
    tradeDate: string,
    onStageChange?: (stage: 'ranking' | 'similarity', skippedRanking?: boolean) => void,
    taskGroup?: string,
  ) => Promise<DailyRankingOutcome>
}

const RankingComputePage = forwardRef<RankingComputePageHandle, RankingComputePageProps>(function RankingComputePage(
  { mergedMode = false, sectionMode = 'all', statusRefreshSignal = 0, onMainTaskComplete },
  ref,
) {
  const showComputeSection = sectionMode === 'all' || sectionMode === 'compute'
  const showMaintenanceSection = sectionMode === 'all' || sectionMode === 'maintenance'
  const [status, setStatus] = useState<RankingComputeStatus | null>(null)
  const [busyAction, setBusyAction] = useState<BusyAction>('loading')
  const [startDateInput, setStartDateInput] = useState('')
  const [endDateInput, setEndDateInput] = useState('')
  const [similarityStartDateInput, setSimilarityStartDateInput] = useState('')
  const [similarityEndDateInput, setSimilarityEndDateInput] = useState('')
  const [similarityWindowDaysInput, setSimilarityWindowDaysInput] = useState(
    String(DEFAULT_SIMILARITY_WINDOW_TRADE_DAYS),
  )
  const [similarityPoolSegmentsInput, setSimilarityPoolSegmentsInput] = useState(
    String(DEFAULT_SIMILARITY_POOL_SEGMENTS),
  )
  const [similarityOutcomeDaysInput, setSimilarityOutcomeDaysInput] = useState(
    String(DEFAULT_SIMILARITY_OUTCOME_TRADE_DAYS),
  )
  const [similaritySampleGapDaysInput, setSimilaritySampleGapDaysInput] = useState(
    String(DEFAULT_SIMILARITY_SAMPLE_GAP_TRADE_DAYS),
  )
  const [similarityBenchmarkCodes, setSimilarityBenchmarkCodes] = useState([
    DEFAULT_SIMILARITY_BENCHMARK_INDEX_CODE,
  ])
  const [similarityBenchmarkCode, setSimilarityBenchmarkCode] = useState(
    DEFAULT_SIMILARITY_BENCHMARK_INDEX_CODE,
  )
  const [cyqFactorInput, setCyqFactorInput] = useState('50')
  const [cyqStartDateInput, setCyqStartDateInput] = useState('')
  const cyqInputsSourceRef = useRef('')
  const [cyqEndDateInput, setCyqEndDateInput] = useState('')
  const [cyqChenWarmupDaysInput, setCyqChenWarmupDaysInput] = useState('180')
  const [cyqChenBucketPctInput, setCyqChenBucketPctInput] = useState('1')
  const [cyqChenStartDateInput, setCyqChenStartDateInput] = useState('')
  const [cyqChenEndDateInput, setCyqChenEndDateInput] = useState('')
  const cyqChenInputsSourceRef = useRef('')
  const [cardFeedback, setCardFeedback] = useState<CardFeedback>(() => createEmptyCardFeedback())
  const [progress, setProgress] = useState<DataDownloadProgress | null>(null)
  const [similarityProgress, setSimilarityProgress] = useState<(StrategyTriggerRankingProgress & { sampledAtMs: number }) | null>(null)
  const [similarityNow, setSimilarityNow] = useState(0)
  const [strategyDiff, setStrategyDiff] = useState<ManagedStrategyBackupDiff | null>(null)
  const [strategyDiffLoading, setStrategyDiffLoading] = useState(false)
  const [cyqChenStrategyDiff, setCyqChenStrategyDiff] = useState<CyqChenStrategyBackupDiff | null>(null)
  const [cyqChenStrategyDiffLoading, setCyqChenStrategyDiffLoading] = useState(false)
  const strategyDiffRequestRef = useRef(0)
  const cyqChenStrategyDiffRequestRef = useRef(0)

  const [indicatorModalOpen, setIndicatorModalOpen] = useState(false)
  const [indicatorItems, setIndicatorItems] = useState<IndicatorManageItem[]>([])
  const [indicatorDbCompare, setIndicatorDbCompare] = useState<IndicatorDbCompare | null>(null)
  const [indicatorFilePath, setIndicatorFilePath] = useState('')
  const [indicatorExists, setIndicatorExists] = useState(false)
  const [indicatorLoading, setIndicatorLoading] = useState(false)
  const [indicatorSaving, setIndicatorSaving] = useState(false)
  const [indicatorError, setIndicatorError] = useState('')
  const [indicatorNotice, setIndicatorNotice] = useState('')
  const [indicatorEditorMode, setIndicatorEditorMode] = useState<IndicatorEditorMode | null>(null)
  const [indicatorDraft, setIndicatorDraft] = useState<IndicatorManageDraft | null>(null)
  const [indicatorEditingName, setIndicatorEditingName] = useState<string | null>(null)
  const [pendingConfirm, setPendingConfirm] = useState<PendingConfirmState>(null)

  const activeDownloadIdRef = useRef('')
  const [taskId, setTaskId] = useState<string | null>(null)
  const taskGroupRef = useRef<string | undefined>(undefined)
  const taskControl = useTaskControl(taskId)
  const progressUnlistenRef = useRef<UnlistenFn | null>(null)
  const pendingStatusRefreshRef = useRef(false)
  const similarityConfigLoadedRef = useRef(false)
  const scoreResumeInputsRef = useRef('')
  const busyActionRef = useRef(busyAction)
  busyActionRef.current = busyAction

  const sourcePath = status?.sourcePath?.trim() ?? ''
  const isBusy = busyAction !== 'idle'
  const showIndicatorProgress =
    busyAction === 'indicator-running' || busyAction === 'panel-indicator-running'
  const showFiveDayIndicatorProgress = busyAction === 'five-day-indicator-running'
  const showComputeProgress =
    showIndicatorProgress ||
    showFiveDayIndicatorProgress ||
    busyAction === 'cyq-computing' ||
    busyAction === 'cyq-chen-computing' ||
    busyAction === 'recomputing-cyq-chen-db'
  const showRankingComputeProgress =
    busyAction === 'computing' || busyAction === 'recomputing-result-db'
  const showTaskProgress = showComputeProgress || showRankingComputeProgress
  const showSimilarityProgress =
    busyAction === 'similarity-ranking-computing' || busyAction === 'recomputing-similarity-db'
  const similarityPhaseIndex = SIMILARITY_PHASES.findIndex((phase) => phase.key === similarityProgress?.phase)
  const similarityPhaseLabel = similarityProgress?.phase === 'completed'
    ? '计算完成'
    : SIMILARITY_PHASES[similarityPhaseIndex]?.label ?? '准备数据'
  const similarityProgressPercent = similarityProgress && similarityProgress.total > 0
    ? Math.round(Math.max(0, Math.min(100, (similarityProgress.completed / similarityProgress.total) * 100)) * 10) / 10
    : null
  const shownSimilarityProgressPercent = useAnimatedProgressPercent(showSimilarityProgress, similarityProgressPercent, 0)
  const similarityElapsedMs = similarityProgress
    ? Math.max(0, similarityNow - similarityProgress.startedAtEpochSeconds * 1000)
    : 0
  const similarityPhaseElapsedMs = similarityProgress
    ? Math.max(0, Math.max(similarityNow, similarityProgress.sampledAtMs) - similarityProgress.phaseStartedAtEpochSeconds * 1000)
    : 0
  const similarityEstimatedTotalMs = similarityProgress && similarityProgress.completed > 0 && similarityProgress.total > 0
    ? Math.max(0, similarityProgress.sampledAtMs - similarityProgress.phaseStartedAtEpochSeconds * 1000)
      * Math.max(1, similarityProgress.total / similarityProgress.completed)
    : null
  const similarityRemainingMs = similarityEstimatedTotalMs === null
    ? null
    : Math.max(0, similarityEstimatedTotalMs - similarityPhaseElapsedMs)
  const deferredProgress = useDeferredValue(progress)
  const progressTiming = useProgressTiming(showTaskProgress, progress, getProgressWorkflow)
  const progressPercent = calcProgressPercent(deferredProgress, getProgressWorkflow, ['done'])
  const shownProgressPercent = useAnimatedProgressPercent(showTaskProgress, progressPercent)
  const phaseStep = getPhaseStep(deferredProgress?.action, deferredProgress?.phase, getProgressWorkflow)
  const progressCounterText = getProgressCounterText(deferredProgress, formatPhaseLabel)
  const sourceLatestTradeDate = status?.sourceDb.maxTradeDate
  const canResumeScore = Boolean(status?.scoreResume
    && inputDateToCompact(startDateInput) === status.scoreResume.startDate
    && inputDateToCompact(endDateInput) === status.scoreResume.endDate)
  const isResultStale = isCalculationBehind(status?.resultDb, sourceLatestTradeDate)
  const isResultDiscontinuous = Boolean(
    status?.resultDbContinuity.checked && !status.resultDbContinuity.isContinuous,
  )
  const isSimilarityStale = isCalculationBehind(status?.similarityRankDb, sourceLatestTradeDate)

  useEffect(() => {
    if (!showSimilarityProgress) return
    let cancelled = false
    let requesting = false
    let wakeLock: WakeLockSentinel | null = null
    const releaseWakeLock = async () => {
      const current = wakeLock
      wakeLock = null
      if (current) await current.release().catch(() => {})
    }
    const acquireWakeLock = async () => {
      if (
        cancelled ||
        requesting ||
        (wakeLock && !wakeLock.released) ||
        document.visibilityState !== 'visible' ||
        !('wakeLock' in navigator)
      ) {
        return
      }
      requesting = true
      try {
        const acquired = await navigator.wakeLock.request('screen')
        if (cancelled || document.visibilityState !== 'visible') {
          await acquired.release().catch(() => {})
        } else {
          wakeLock = acquired
        }
      } catch {
        // Wake Lock is advisory; a denied request must not interrupt the calculation.
      } finally {
        requesting = false
      }
    }

    void acquireWakeLock()
    const onVisibilityChange = () => {
      if (document.visibilityState === 'visible') void acquireWakeLock()
      else void releaseWakeLock()
    }
    document.addEventListener('visibilitychange', onVisibilityChange)
    return () => {
      cancelled = true
      document.removeEventListener('visibilitychange', onVisibilityChange)
      void releaseWakeLock()
    }
  }, [showSimilarityProgress])

  useEffect(() => {
    if (!showSimilarityProgress) {
      return
    }
    let cancelled = false
    let timer: number | undefined
    const clockTimer = window.setInterval(() => setSimilarityNow(Date.now()), 1000)
    const refresh = async () => {
      try {
        const next = await getStrategyTriggerSimilarityRankingProgress()
        if (!cancelled && next) {
          const sampledAtMs = Date.now()
          setSimilarityProgress((current) => {
            const sameSample = current
              && current.startedAtEpochSeconds === next.startedAtEpochSeconds
              && current.phaseStartedAtEpochSeconds === next.phaseStartedAtEpochSeconds
              && current.phase === next.phase
              && current.batchCurrentDay === next.batchCurrentDay
              && current.completed === next.completed
              && current.total === next.total
            return { ...next, sampledAtMs: sameSample ? current.sampledAtMs : sampledAtMs }
          })
        }
      } catch {
        // The calculation result remains authoritative if a progress poll fails.
      } finally {
        if (!cancelled) timer = window.setTimeout(() => void refresh(), 1000)
      }
    }
    void refresh()
    return () => {
      cancelled = true
      window.clearTimeout(timer)
      window.clearInterval(clockTimer)
    }
  }, [showSimilarityProgress])
  function setFeedbackNotice(slot: FeedbackSlot, message: string) {
    setCardFeedback((current) => ({
      ...current,
      [slot]: { notice: message, error: '' },
    }))
  }

  function setFeedbackError(slot: FeedbackSlot, message: string) {
    setCardFeedback((current) => ({
      ...current,
      [slot]: message.includes('任务已停止')
        ? { notice: '任务已停止，已提交结果保留，可再次运行继续。', error: '' }
        : { notice: '', error: message },
    }))
  }

  function clearFeedback(slot: FeedbackSlot) {
    setCardFeedback((current) => ({
      ...current,
      [slot]: { notice: '', error: '' },
    }))
  }

  function applySimilarityActiveConfig(
    config: RankingComputeStatus['similarityActiveConfig'],
    force = false,
  ) {
    if (!force && similarityConfigLoadedRef.current) {
      return
    }
    setSimilarityWindowDaysInput(
      String(config?.windowTradeDays ?? DEFAULT_SIMILARITY_WINDOW_TRADE_DAYS),
    )
    setSimilarityPoolSegmentsInput(
      String(config?.poolSegments ?? DEFAULT_SIMILARITY_POOL_SEGMENTS),
    )
    setSimilarityOutcomeDaysInput(
      String(DEFAULT_SIMILARITY_OUTCOME_TRADE_DAYS),
    )
    setSimilaritySampleGapDaysInput(
      String(config?.sampleGapTradeDays ?? DEFAULT_SIMILARITY_SAMPLE_GAP_TRADE_DAYS),
    )
    setSimilarityBenchmarkCode(
      config?.benchmarkIndexCode ?? DEFAULT_SIMILARITY_BENCHMARK_INDEX_CODE,
    )
    similarityConfigLoadedRef.current = true
  }

  function clearAllFeedback() {
    setCardFeedback(createEmptyCardFeedback())
  }

  function renderCardFeedback(slot: FeedbackSlot) {
    const feedback = cardFeedback[slot]
    return (
      <>
        {feedback.notice ? <div className="ranking-compute-notice">{feedback.notice}</div> : null}
        {feedback.error ? <div className="ranking-compute-error">{feedback.error}</div> : null}
      </>
    )
  }

  function applyIndicatorPage(page: IndicatorManagePageData) {
    setIndicatorItems(page.items)
    setIndicatorDbCompare(page.dbCompare)
    setIndicatorFilePath(page.filePath)
    setIndicatorExists(page.exists)
  }

  function clearIndicatorEditor() {
    setIndicatorEditorMode(null)
    setIndicatorDraft(null)
    setIndicatorEditingName(null)
  }

  async function startProgressListener(prefix: string) {
    const downloadId = `${prefix}-${Date.now()}-${Math.random().toString(36).slice(2, 8)}`
    activeDownloadIdRef.current = downloadId
    setTaskId(downloadId)
    progressUnlistenRef.current?.()
    progressUnlistenRef.current = await listenDataDownloadProgress(downloadId, (nextProgress) => {
      if (activeDownloadIdRef.current !== downloadId) {
        return
      }
      setProgress((prev) => {
        if (
          prev &&
          prev.phase === nextProgress.phase &&
          prev.elapsedMs === nextProgress.elapsedMs &&
          prev.finished === nextProgress.finished &&
          prev.total === nextProgress.total &&
          prev.currentLabel === nextProgress.currentLabel &&
          prev.message === nextProgress.message
        ) {
          return prev
        }
        return nextProgress
      })
    })
    return downloadId
  }

  function stopProgressListener() {
    progressUnlistenRef.current?.()
    progressUnlistenRef.current = null
    activeDownloadIdRef.current = ''
    setTaskId(null)
  }

  function updateIndicatorDraftPrec(rawValue: string) {
    setIndicatorDraft((current) =>
      current
        ? {
            ...current,
            prec: normalizeIndicatorPrecInput(rawValue, 2),
          }
        : current,
    )
  }

  function onCreateIndicator() {
    setIndicatorEditorMode('create')
    setIndicatorDraft(buildEmptyIndicatorDraft())
    setIndicatorEditingName(null)
    setIndicatorNotice('')
    setIndicatorError('')
  }

  function onEditIndicator(item: IndicatorManageItem) {
    setIndicatorEditorMode('edit')
    setIndicatorDraft({
      name: item.name,
      scope: item.scope,
      expr: item.expr,
      prec: item.prec,
    })
    setIndicatorEditingName(item.name)
    setIndicatorNotice('')
    setIndicatorError('')
  }

  async function persistIndicatorItems(nextItems: IndicatorManageDraft[], successMessage: string) {
    if (!sourcePath) {
      setIndicatorError('当前数据目录为空，无法保存指标配置。')
      return
    }

    setIndicatorSaving(true)
    setIndicatorError('')
    setIndicatorNotice('')
    try {
      const page = await saveIndicatorManagePage(sourcePath, nextItems)
      applyIndicatorPage(page)
      clearIndicatorEditor()
      setIndicatorNotice(successMessage)
    } catch (saveError) {
      setIndicatorError(`保存指标配置失败: ${String(saveError)}`)
    } finally {
      setIndicatorSaving(false)
    }
  }

  async function onSaveIndicatorDraft() {
    if (!indicatorDraft) {
      return
    }

    const nextDraft: IndicatorManageDraft = {
      scope: indicatorDraft.scope,
      name: indicatorDraft.name.trim(),
      expr: indicatorDraft.expr.trim(),
      prec: Math.max(0, Number(indicatorDraft.prec) || 0),
    }

    const currentItems = indicatorItems.map((item) => ({
      name: item.name,
      scope: item.scope,
      expr: item.expr,
      prec: item.prec,
    }))

    const nextItems =
      indicatorEditorMode === 'edit' && indicatorEditingName
        ? currentItems.map((item) =>
            item.name === indicatorEditingName ? nextDraft : item,
          )
        : [...currentItems, nextDraft]

    await persistIndicatorItems(
      nextItems,
      indicatorEditorMode === 'edit' ? `已保存指标：${nextDraft.name}` : `已新增指标：${nextDraft.name}`,
    )
  }

  async function onDeleteIndicator(item: IndicatorManageItem) {
    const nextItems = indicatorItems
      .filter((current) => current.name !== item.name)
      .map((current) => ({
        name: current.name,
        scope: current.scope,
        expr: current.expr,
        prec: current.prec,
      }))

    await persistIndicatorItems(nextItems, `已删除指标：${item.name}`)
  }

  function renderIndicatorEditorCard(title: string) {
    if (!indicatorDraft) {
      return null
    }

    return (
      <section className="data-download-indicator-editor-card">
        <div className="data-download-indicator-editor-head">
          <div>
            <h4>{title}</h4>
            <p>逐股按股票历史计算；市场输出每日共享值；横截面输出每日各股的值。跨股票范围在整轮行情完成后计算，按配置顺序引用前面的指标。</p>
          </div>
          <button
            className="data-download-secondary-btn"
            type="button"
            onClick={clearIndicatorEditor}
            disabled={indicatorSaving}
          >
            取消
          </button>
        </div>

        <div className="data-download-indicator-form-grid data-download-indicator-form-grid-stacked">
          <label className="data-download-field">
            <span>指标名</span>
            <input
              type="text"
              value={indicatorDraft.name}
              onChange={(event) =>
                setIndicatorDraft((current) =>
                  current ? { ...current, name: event.target.value } : current,
                )
              }
              placeholder="例如 MA10"
            />
          </label>

          <label className="data-download-field">
            <span>计算范围</span>
            <select value={indicatorDraft.scope} onChange={(event) => setIndicatorDraft((current) => current ? { ...current, scope: event.target.value as IndicatorManageDraft['scope'] } : current)}>
              <option value="stock">逐股</option>
              <option value="market">市场（每日共享）</option>
              <option value="cross_section">横截面（每日各股）</option>
              <option value="five_day">五日分时（分钟切片聚合）</option>
            </select>
          </label>
          <label className="data-download-field">
            <span>精度</span>
            <input
              type="number"
              min="0"
              step="1"
              value={indicatorDraft.prec}
              onChange={(event) => updateIndicatorDraftPrec(event.target.value)}
            />
          </label>

          <label className="data-download-field data-download-field-span-2">
            <span>表达式</span>
            <textarea
              className="data-download-indicator-editor"
              value={indicatorDraft.expr}
              onChange={(event) =>
                setIndicatorDraft((current) =>
                  current ? { ...current, expr: event.target.value } : current,
                )
              }
              spellCheck={false}
              placeholder={'REFV := REF(V, 1);\nDIV(V, REFV);'}
            />
          </label>
        </div>

        <div className="data-download-modal-actions">
          <button
            className="data-download-primary-btn"
            type="button"
            onClick={() => void onSaveIndicatorDraft()}
            disabled={indicatorSaving}
          >
            {indicatorSaving ? '保存中...' : indicatorEditorMode === 'edit' ? '保存指标' : '新增指标'}
          </button>
        </div>
      </section>
    )
  }

  function renderProgressCard(fallbackMessage: string, showEstimatedTime = false) {
    return (
      <DataTaskProgress
        onCancel={() => void taskControl.stop()}
        cancelDisabled={taskControl.disabled}
        phaseLabel={formatPhaseLabel(deferredProgress?.phase)}
        phaseStepPillText={phaseStep ? ` · ${phaseStep.current}/${phaseStep.total}` : ''}
        phaseStepStatText={phaseStep ? ` ${phaseStep.current}/${phaseStep.total}` : ''}
        actionLabel={deferredProgress?.actionLabel ?? '数据任务'}
        progressPercent={progressPercent}
        elapsedText={formatElapsedMs(deferredProgress?.elapsedMs ?? 0)}
        shownProgressPercent={shownProgressPercent}
        progressCounterText={progressCounterText}
        currentObjectText={showEstimatedTime ? undefined : getCurrentObjectText(deferredProgress)}
        estimatedRemainingText={
          showEstimatedTime ? formatProgressEstimate(progressTiming.estimatedRemainingMs) : undefined
        }
        estimatedTotalText={
          showEstimatedTime ? formatProgressEstimate(progressTiming.estimatedTotalMs) : undefined
        }
        estimateNote={busyAction === 'cyq-computing' || busyAction === 'cyq-chen-computing' || busyAction === 'recomputing-cyq-chen-db'
          ? '按已完成股票估算计算时间，写入和收尾另计。'
          : undefined}
        message={taskControl.message || deferredProgress?.message}
        fallbackMessage={fallbackMessage}
      />
    )
  }

  async function loadStatus(options?: { preserveNotice?: boolean; syncSuggestedInputs?: boolean }) {
    const preserveNotice = options?.preserveNotice === true
    const syncSuggestedInputs = options?.syncSuggestedInputs === true
    setBusyAction('loading')
    strategyDiffRequestRef.current += 1
    cyqChenStrategyDiffRequestRef.current += 1
    setStrategyDiff(null)
    setCyqChenStrategyDiff(null)
    clearFeedback('status')

    try {
      const overview = await getDownloadComputeOverview()
      const nextStatus = overview.rankingStatus
      setSimilarityBenchmarkCodes(overview.similarityBenchmarkCodes)
      setSimilarityBenchmarkCode((current) =>
        overview.similarityBenchmarkCodes.includes(current)
          ? current
          : overview.similarityBenchmarkCodes[0] || DEFAULT_SIMILARITY_BENCHMARK_INDEX_CODE,
      )

      setStatus(nextStatus)
      applySimilarityActiveConfig(
        nextStatus.similarityActiveConfig,
        syncSuggestedInputs,
      )
      if (!preserveNotice) {
        clearAllFeedback()
      }

      const resumeInputsKey = nextStatus.scoreResume
        ? `${nextStatus.sourcePath}:${nextStatus.scoreResume.startDate}:${nextStatus.scoreResume.endDate}`
        : ''
      const refillScoreInputs = syncSuggestedInputs
        || (resumeInputsKey !== '' && scoreResumeInputsRef.current !== resumeInputsKey)
      scoreResumeInputsRef.current = resumeInputsKey
      setStartDateInput((current) =>
        refillScoreInputs
          ? compactDateToInput(nextStatus.scoreResume?.startDate ?? nextStatus.suggestedStartDate)
          : current || compactDateToInput(nextStatus.scoreResume?.startDate ?? nextStatus.suggestedStartDate),
      )
      setEndDateInput((current) =>
        refillScoreInputs
          ? compactDateToInput(nextStatus.scoreResume?.endDate ?? nextStatus.suggestedEndDate)
          : current || compactDateToInput(nextStatus.scoreResume?.endDate ?? nextStatus.suggestedEndDate),
      )
      setSimilarityStartDateInput((current) =>
        syncSuggestedInputs
          ? compactDateToInput(
              nextStatus.suggestedSimilarityStartDate ?? nextStatus.sourceDb.maxTradeDate,
            )
          : current ||
            compactDateToInput(
              nextStatus.suggestedSimilarityStartDate ?? nextStatus.sourceDb.maxTradeDate,
            ),
      )
      setSimilarityEndDateInput((current) =>
        syncSuggestedInputs
          ? compactDateToInput(
              nextStatus.suggestedSimilarityEndDate ?? nextStatus.sourceDb.maxTradeDate,
            )
          : current ||
            compactDateToInput(
              nextStatus.suggestedSimilarityEndDate ?? nextStatus.sourceDb.maxTradeDate,
            ),
      )
      setCyqFactorInput((current) =>
        current.trim() !== '' ? current : String(nextStatus.cyqFactor ?? 50),
      )
      if (nextStatus.sourceDb.minTradeDate && (syncSuggestedInputs || cyqInputsSourceRef.current !== nextStatus.sourcePath)) {
        setCyqStartDateInput(`${Number(nextStatus.sourceDb.minTradeDate.slice(0, 4)) + 1}-01-01`)
        cyqInputsSourceRef.current = nextStatus.sourcePath
      }
      setCyqEndDateInput((current) =>
        syncSuggestedInputs
          ? compactDateToInput(nextStatus.sourceDb.maxTradeDate)
          : current || compactDateToInput(nextStatus.sourceDb.maxTradeDate),
      )
      if (syncSuggestedInputs || cyqChenInputsSourceRef.current !== nextStatus.sourcePath) {
        const rebuild = nextStatus.cyqChenRebuild
        setCyqChenWarmupDaysInput(String(rebuild?.warmupDays ?? 180))
        setCyqChenBucketPctInput(String(rebuild?.bucketPct ?? nextStatus.cyqChenBucketPct ?? 1))
        setCyqChenStartDateInput(rebuild?.startDate
          ? compactDateToInput(rebuild.startDate)
          : nextStatus.sourceDb.minTradeDate
            ? `${Number(nextStatus.sourceDb.minTradeDate.slice(0, 4)) + 1}-01-01`
            : '')
        setCyqChenEndDateInput(compactDateToInput(rebuild?.endDate ?? nextStatus.sourceDb.maxTradeDate))
        if (rebuild?.startDate || nextStatus.sourceDb.minTradeDate) {
          cyqChenInputsSourceRef.current = nextStatus.sourcePath
        }
      }
    } catch (loadError) {
      setFeedbackError('status', `读取数据计算状态失败: ${String(loadError)}`)
    } finally {
      setBusyAction('idle')
    }
  }

  const loadStatusRef = useRef(loadStatus)
  loadStatusRef.current = loadStatus

  useEffect(() => {
    void loadStatusRef.current()
  }, [])

  useEffect(() => {
    if (statusRefreshSignal <= 0) {
      return
    }

    if (busyActionRef.current !== 'idle') {
      pendingStatusRefreshRef.current = true
      return
    }

    pendingStatusRefreshRef.current = false
    void loadStatusRef.current({ syncSuggestedInputs: true })
  }, [statusRefreshSignal])

  useEffect(() => {
    if (busyAction !== 'idle' || !pendingStatusRefreshRef.current) {
      return
    }

    pendingStatusRefreshRef.current = false
    void loadStatusRef.current({ syncSuggestedInputs: true })
  }, [busyAction])

  useEffect(() => {
    return () => {
      progressUnlistenRef.current?.()
    }
  }, [])

  async function refreshIndicatorCompare(targetSourcePath = sourcePath) {
    if (!targetSourcePath) {
      return
    }
    setIndicatorLoading(true)
    try {
      const page = await getIndicatorManagePage(targetSourcePath)
      applyIndicatorPage(page)
    } catch {
      // 静默忽略后台对比刷新失败，弹窗内打开时会显式报错
    } finally {
      setIndicatorLoading(false)
    }
  }

  useEffect(() => {
    if (!showMaintenanceSection || !sourcePath) {
      return
    }
    void refreshIndicatorCompare(sourcePath)
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [showMaintenanceSection, sourcePath])

  async function openIndicatorManager() {
    if (!sourcePath) {
      setFeedbackError('indicatorTask', '当前数据目录为空，请先到数据管理页确认目录。')
      return
    }

    setIndicatorModalOpen(true)
    setIndicatorLoading(true)
    setIndicatorError('')
    setIndicatorNotice('')
    try {
      const page = await getIndicatorManagePage(sourcePath)
      applyIndicatorPage(page)
      clearIndicatorEditor()
    } catch (loadError) {
      setIndicatorError(`读取指标配置失败: ${String(loadError)}`)
      setIndicatorItems([])
      setIndicatorFilePath('')
      setIndicatorExists(false)
      clearIndicatorEditor()
    } finally {
      setIndicatorLoading(false)
    }
  }

  async function runIndicatorTask(
    executor: (downloadId: string) => Promise<DataDownloadRunResult>,
    runningAction: 'indicator-running' | 'panel-indicator-running' = 'indicator-running',
  ) {
    setBusyAction(runningAction)
    clearFeedback('indicatorTask')
    setProgress(null)

    const downloadId = await startProgressListener('download')

    try {
      const result = await executor(downloadId)
      if (result.action === 'delete-stock-data-indicator-columns') {
        setFeedbackNotice(
          'indicatorTask',
          `${result.actionLabel}完成，用时 ${formatElapsedMs(result.elapsedMs)}；清空 ${result.summary.successCount} 列，基础行情列已保留。`,
        )
      } else if (result.action === 'rebuild-stock-data-indicator-columns') {
        setFeedbackNotice(
          'indicatorTask',
          `${result.actionLabel}完成，用时 ${formatElapsedMs(result.elapsedMs)}；补算 ${result.summary.successCount} 组，回写 ${result.summary.savedRows} 行。`,
        )
      } else if (result.action === 'rebuild-panel-indicators') {
        setFeedbackNotice(
          'indicatorTask',
          `${result.actionLabel}完成，用时 ${formatElapsedMs(result.elapsedMs)}；重算 ${result.summary.successCount} 个交易日，行情、指数及逐股指标列未改动。`,
        )
      } else {
        setFeedbackNotice('indicatorTask', `${result.actionLabel}完成，用时 ${formatElapsedMs(result.elapsedMs)}。`)
      }
      await loadStatus({ preserveNotice: true })
      void refreshIndicatorCompare(sourcePath)
    } catch (runError) {
      setFeedbackError('indicatorTask', `执行指标列维护失败: ${String(runError)}`)
      if (String(runError).includes('任务已停止')) {
        try { setStatus(await getRankingComputeStatus(sourcePath)) } catch { /* 保留停止结果。 */ }
      }
    } finally {
      stopProgressListener()
      setBusyAction('idle')
    }
  }

  async function onRunStockDataIndicatorColumnsDelete() {
    if (!sourcePath) {
      setFeedbackError('indicatorTask', '当前数据目录为空，请先到数据管理页确认目录。')
      return
    }

    await runIndicatorTask((downloadId) =>
      runStockDataIndicatorColumnsDelete({
        downloadId,
        sourcePath,
      }),
    )
  }

  async function onRunStockDataIndicatorColumnsRebuild() {
    if (!sourcePath) {
      setFeedbackError('indicatorTask', '当前数据目录为空，请先到数据管理页确认目录。')
      return
    }

    await runIndicatorTask((downloadId) =>
      runStockDataIndicatorColumnsRebuild({
        downloadId,
        sourcePath,
      }),
    )
  }

  async function onRunPanelIndicatorsRebuild() {
    if (!sourcePath) {
      setFeedbackError('indicatorTask', '当前数据目录为空，请先到数据管理页确认目录。')
      return
    }

    await runIndicatorTask(
      (downloadId) =>
        runPanelIndicatorsRebuild({
          downloadId,
          sourcePath,
        }),
      'panel-indicator-running',
    )
  }

  async function onRunFiveDayIndicatorsRebuild() {
    if (!sourcePath) {
      setFeedbackError('fiveDayIndicatorTask', '当前数据目录为空，请先到数据管理页确认目录。')
      return
    }

    setBusyAction('five-day-indicator-running')
    clearFeedback('fiveDayIndicatorTask')
    setProgress(null)

    const downloadId = await startProgressListener('download')
    try {
      const result = await runFiveDayIndicatorsRebuild({
        downloadId,
        sourcePath,
      })
      setFeedbackNotice(
        'fiveDayIndicatorTask',
        `${result.actionLabel}完成，用时 ${formatElapsedMs(result.elapsedMs)}；重算 ${result.summary.successCount} 只股票，写入 ${result.summary.savedRows} 条五日分时指标记录。`,
      )
      void refreshIndicatorCompare(sourcePath)
    } catch (runError) {
      setFeedbackError('fiveDayIndicatorTask', `执行五日分时指标重算失败: ${String(runError)}`)
    } finally {
      stopProgressListener()
      setBusyAction('idle')
    }
  }

  async function runRankingComputeForRange(startDate: string, endDate: string, successPrefix = '机会触发计算完成') {
    const previewWarnings = await previewRankingScoreCalculationWarnings(sourcePath, startDate, endDate)
    if (previewWarnings.length > 0) {
      setFeedbackNotice('rank', `提示：${previewWarnings.join('\n')}`)
    }
    setProgress(null)
    const downloadId = await startProgressListener('score')
    try {
      const scoreResult = await runRankingScoreCalculation(sourcePath, startDate, endDate, undefined, downloadId, taskGroupRef.current)
      setStatus(scoreResult.status)
      onMainTaskComplete?.()
      const warningText = scoreResult.warnings?.length
        ? `\n\n提示：${scoreResult.warnings.join('\n')}`
        : ''
      setFeedbackNotice(
        'rank',
        `${successPrefix}，区间 ${formatTradeDate(scoreResult.startDate ?? null)} 至 ${formatTradeDate(scoreResult.endDate ?? null)}，耗时 ${formatElapsedMs(scoreResult.elapsedMs)}。${warningText}`,
      )
    } finally {
      stopProgressListener()
    }
  }

  async function onRecomputeResultDb() {
    if (!sourcePath) {
      setFeedbackError('rank', '当前数据目录为空，请先到数据管理页确认目录。')
      return
    }

    const startDate = status?.resultDb.minTradeDate ?? ''
    const endDate = status?.sourceDb.maxTradeDate ?? ''
    if (!startDate || !endDate) {
      setFeedbackError('rank', '缺少结果库开始日期或原始库最新日期，无法一键重算。')
      return
    }

    setBusyAction('recomputing-result-db')
    clearFeedback('rank')
    strategyDiffRequestRef.current += 1
    setStrategyDiff(null)

    try {
      await removeManagedSourceFile('result-db')
      await runRankingComputeForRange(startDate, endDate, '结果库已重置并重算完成')
    } catch (actionError) {
      try {
        const nextStatus = await getRankingComputeStatus(sourcePath)
        setStatus(nextStatus)
      } catch {
        // Keep the original error visible; a follow-up manual refresh can recover status.
      }
      onMainTaskComplete?.()
      setFeedbackError('rank', `一键重算结果库失败: ${String(actionError)}`)
    } finally {
      setBusyAction('idle')
    }
  }

  async function onDeleteCyqChenDb() {
    if (!sourcePath) {
      setFeedbackError('cyqChen', '当前数据目录为空，请先到数据管理页确认目录。')
      return
    }

    setBusyAction('deleting-cyq-chen-db')
    clearFeedback('cyqChen')
    cyqChenStrategyDiffRequestRef.current += 1
    setCyqChenStrategyDiff(null)

    try {
      await removeManagedSourceFile('cyq-chen-db')
      const managedStatus = await inspectManagedSourceStatus()
      const nextStatus = await getRankingComputeStatus(managedStatus.sourcePath)
      setStatus(nextStatus)
      setCyqChenStrategyDiff(null)
      setFeedbackNotice('cyqChen', '新筹码库、WAL 和未完成续算现场已删除。下次新筹码计算会重新生成 cyq_chen_snapshot / cyq_chen_checkpoint。')
    } catch (actionError) {
      setFeedbackError('cyqChen', `删除新筹码库失败: ${String(actionError)}`)
    } finally {
      setBusyAction('idle')
    }
  }

  async function onDiscardCyqChenRebuild() {
    if (!sourcePath) {
      setFeedbackError('cyqChen', '当前数据目录为空，请先到数据管理页确认目录。')
      return
    }

    setBusyAction('discarding-cyq-chen-rebuild')
    clearFeedback('cyqChen')

    try {
      await removeManagedCyqChenStorage(false)
      const managedStatus = await inspectManagedSourceStatus()
      const nextStatus = await getRankingComputeStatus(managedStatus.sourcePath)
      setStatus(nextStatus)
      setFeedbackNotice('cyqChen', '已丢弃未完成的新筹码计算进度，正式筹码库保持不变。下次计算会从零开始。')
    } catch (actionError) {
      setFeedbackError('cyqChen', `丢弃未完成进度失败: ${String(actionError)}`)
    } finally {
      setBusyAction('idle')
    }
  }

  async function runConfirmedRankingCompute(startDate: string, endDate: string) {
    setBusyAction('computing')
    clearFeedback('rank')

    try {
      await runRankingComputeForRange(startDate, endDate)
    } catch (actionError) {
      setFeedbackError('rank', `机会触发计算失败: ${String(actionError)}`)
    } finally {
      setBusyAction('idle')
    }
  }

  async function onRunCompute() {
    if (!sourcePath) {
      setFeedbackError('rank', '当前数据目录为空，请先到数据管理页确认目录。')
      return
    }

    const startDate = inputDateToCompact(startDateInput)
    const endDate = inputDateToCompact(endDateInput)
    if (!startDate || !endDate) {
      setFeedbackError('rank', '请先输入开始日期和结束日期。')
      return
    }

    setBusyAction('computing')
    clearFeedback('rank')
    strategyDiffRequestRef.current += 1
    setStrategyDiff(null)
    try {
      const currentStatus = await getRankingComputeStatus(sourcePath)
      setStatus(currentStatus)
      const assetsStatus = currentStatus.resultDb.rowCount > 0
        ? await getManagedStrategyAssetsStatus()
        : null
      const latestComputeSnapshot = assetsStatus?.backups.find(
        (item) => item.backupId === 'rank-published',
      )
      if (latestComputeSnapshot) {
        const diff = await getManagedStrategyBackupDiff(latestComputeSnapshot.backupId)
        if (diff.changedLineCount > 0) {
          setStrategyDiff(diff)
          setPendingConfirm({
            kind: 'run-ranking-with-strategy-change',
            startDate,
            endDate,
            changedLineCount: diff.changedLineCount,
          })
          return
        }
      }
    } catch (actionError) {
      setFeedbackError('rank', `检查机会策略变化失败: ${String(actionError)}`)
      return
    } finally {
      setBusyAction('idle')
    }

    await runConfirmedRankingCompute(startDate, endDate)
  }

  async function runSimilarityComputeForRange(
    startDate: string,
    endDate: string,
    successPrefix = '走势相似排名计算完成',
  ) {
    setSimilarityProgress(null)
    setSimilarityNow(Date.now())
    const similarityTaskId = await startProgressListener('similarity')
    try {
      const result = await runStrategyTriggerSimilarityRankingRange({
        taskId: similarityTaskId,
        taskGroup: taskGroupRef.current,
        sourcePath,
        startDate,
        endDate,
        windowTradeDays: normalizePositiveInt(
          similarityWindowDaysInput,
          DEFAULT_SIMILARITY_WINDOW_TRADE_DAYS,
          3,
        ),
        poolSegments: normalizePositiveInt(
          similarityPoolSegmentsInput,
          DEFAULT_SIMILARITY_POOL_SEGMENTS,
        ),
        outcomeTradeDays: normalizePositiveInt(
          similarityOutcomeDaysInput,
          DEFAULT_SIMILARITY_OUTCOME_TRADE_DAYS,
        ),
        sampleGapTradeDays: normalizePositiveInt(
          similaritySampleGapDaysInput,
          DEFAULT_SIMILARITY_SAMPLE_GAP_TRADE_DAYS,
        ),
        benchmarkIndexCode: similarityBenchmarkCode,
      })
      const nextStatus = await getRankingComputeStatus(sourcePath)
      setStatus(nextStatus)
      applySimilarityActiveConfig(nextStatus.similarityActiveConfig, true)
      onMainTaskComplete?.()
      const warningText = result.warnings.length > 0 ? `\n\n提示：${result.warnings.join('\n')}` : ''
      const dateRangeText =
        result.computedDays <= 1
          ? formatTradeDate(result.lastComputedDate)
          : `${formatTradeDate(result.firstComputedDate)} 至 ${formatTradeDate(result.lastComputedDate)}（共 ${result.computedDays} 个交易日）`
      setFeedbackNotice(
        'similarityRank',
        `${successPrefix}：${dateRangeText}，末日股票池 ${result.lastUniverseCount}，有效排名 ${result.lastRankedCount}，历史模板 ${result.lastEvaluatedAnchorCount}，耗时 ${formatElapsedMs(result.elapsedMs)}。${warningText}`,
      )
      return result
    } finally {
      stopProgressListener()
    }
  }

  async function onRunSimilarityRankingCompute() {
    if (!sourcePath) {
      setFeedbackError('similarityRank', '当前数据目录为空，请先到数据管理页确认目录。')
      return
    }

    const startDate = inputDateToCompact(similarityStartDateInput)
    const endDate = inputDateToCompact(similarityEndDateInput)
    if (!startDate || !endDate) {
      setFeedbackError('similarityRank', '请先输入开始日期和结束日期。')
      return
    }
    if (startDate > endDate) {
      setFeedbackError('similarityRank', '开始日期不能晚于结束日期。')
      return
    }

    setBusyAction('similarity-ranking-computing')
    clearFeedback('similarityRank')
    try {
      await runSimilarityComputeForRange(startDate, endDate)
    } catch (actionError) {
      setFeedbackError('similarityRank', `走势相似排名计算失败: ${String(actionError)}`)
    } finally {
      setBusyAction('idle')
    }
  }

  async function onRecomputeSimilarityDb() {
    if (!sourcePath) {
      setFeedbackError('similarityRank', '当前数据目录为空，请先到数据管理页确认目录。')
      return
    }

    const startDate = status?.similarityRankDb.minTradeDate ?? ''
    const endDate = status?.sourceDb.maxTradeDate ?? ''
    if (!startDate || !endDate) {
      setFeedbackError('similarityRank', '缺少相似榜起点日期或原始库最新日期，无法一键重算。')
      return
    }

    setBusyAction('recomputing-similarity-db')
    clearFeedback('similarityRank')
    try {
      await removeManagedSourceFile('similarity-db')
      await runSimilarityComputeForRange(startDate, endDate, '相似榜结果库已重置并重算完成')
    } catch (actionError) {
      try {
        const nextStatus = await getRankingComputeStatus(sourcePath)
        setStatus(nextStatus)
      } catch {
        // Keep the original error visible.
      }
      onMainTaskComplete?.()
      setFeedbackError('similarityRank', `一键重算相似榜失败: ${String(actionError)}`)
    } finally {
      setBusyAction('idle')
    }
  }

  useImperativeHandle(ref, () => ({
    async runDailyRankingWorkflow(tradeDate, onStageChange, taskGroup) {
      if (busyActionRef.current !== 'idle') {
        throw new Error('计算页当前有任务正在执行。')
      }
      if (!sourcePath) {
        throw new Error('当前数据目录为空，请先到数据管理页确认目录。')
      }
      if (!/^\d{8}$/.test(tradeDate)) {
        throw new Error('增量更新未返回有效的最新交易日。')
      }

      taskGroupRef.current = taskGroup
      setBusyAction('computing')
      strategyDiffRequestRef.current += 1
      setStrategyDiff(null)
      try {
        clearFeedback('rank')
        clearFeedback('similarityRank')
        const dailyStatus = await getRankingComputeStatus(sourcePath)
        setStatus(dailyStatus)
        const assetsStatus = dailyStatus.resultDb.rowCount > 0
          ? await getManagedStrategyAssetsStatus()
          : null
        const latestComputeSnapshot = assetsStatus?.backups.find(
          (item) => item.backupId === 'rank-published',
        )
        let strategyChanged = false
        if (latestComputeSnapshot) {
          const diff = await getManagedStrategyBackupDiff(latestComputeSnapshot.backupId)
          if (diff.changedLineCount > 0) {
            strategyChanged = true
            setStrategyDiff(diff)
            setFeedbackNotice(
              'rank',
              `每日工作流检测到机会策略已有 ${diff.changedLineCount} 行变化，已跳过机会触发计算，继续执行走势相似度计算。`,
            )
          }
        }

        const rankingStartDate = dailyStatus.suggestedStartDate ?? tradeDate
        const rankingEndDate = dailyStatus.suggestedEndDate ?? tradeDate
        const similarityStartDate = dailyStatus.suggestedSimilarityStartDate ?? tradeDate
        const similarityEndDate = dailyStatus.suggestedSimilarityEndDate ?? tradeDate
        setStartDateInput(compactDateToInput(rankingStartDate))
        setEndDateInput(compactDateToInput(rankingEndDate))
        setSimilarityStartDateInput(compactDateToInput(similarityStartDate))
        setSimilarityEndDateInput(compactDateToInput(similarityEndDate))
        if (!strategyChanged) {
          setStrategyDiff(null)
          onStageChange?.('ranking', false)
          await runRankingComputeForRange(
            rankingStartDate,
            rankingEndDate,
            '每日工作流机会触发计算完成',
          )
        }
        setBusyAction('similarity-ranking-computing')
        onStageChange?.('similarity', strategyChanged)
        await runSimilarityComputeForRange(
          similarityStartDate,
          similarityEndDate,
          '每日工作流走势相似排名完成',
        )
        return { completed: !strategyChanged, strategyChanged }
      } catch (actionError) {
        setFeedbackError('similarityRank', `每日工作流计算失败: ${String(actionError)}`)
        throw actionError
      } finally {
        stopProgressListener()
        taskGroupRef.current = undefined
        setBusyAction('idle')
      }
    },
  }))

  async function onViewStrategyDiff() {
    const requestId = ++strategyDiffRequestRef.current
    setStrategyDiffLoading(true)
    setStrategyDiff(null)
    clearFeedback('rank')
    try {
      const currentStatus = await getRankingComputeStatus(sourcePath)
      if (requestId !== strategyDiffRequestRef.current) return
      setStatus(currentStatus)
      if (currentStatus.resultDb.rowCount === 0) {
        setFeedbackNotice('rank', '当前没有机会触发结果，首次计算无需比较策略变化。')
        return
      }
      const assetsStatus = await getManagedStrategyAssetsStatus()
      if (requestId !== strategyDiffRequestRef.current) return
      const latestComputeSnapshot = assetsStatus.backups.find((item) => item.backupId === 'rank-published')
      if (!latestComputeSnapshot) {
        setStrategyDiff(null)
        setFeedbackError('rank', '当前没有机会触发计算快照可对比。')
        return
      }
      const diff = await getManagedStrategyBackupDiff(latestComputeSnapshot.backupId)
      if (requestId !== strategyDiffRequestRef.current) return
      setStrategyDiff(diff)
    } catch (actionError) {
      if (requestId !== strategyDiffRequestRef.current) return
      setStrategyDiff(null)
      setFeedbackError('rank', `查看策略 diff 失败: ${String(actionError)}`)
    } finally {
      setStrategyDiffLoading(false)
    }
  }

  async function onViewCyqChenStrategyDiff() {
    if (!sourcePath) {
      setFeedbackError('cyqChen', '当前数据目录为空，请先到数据管理页确认目录。')
      return
    }

    const requestId = ++cyqChenStrategyDiffRequestRef.current
    setCyqChenStrategyDiffLoading(true)
    setCyqChenStrategyDiff(null)
    clearFeedback('cyqChen')
    try {
      const page = await getCyqChenStrategyPage(sourcePath)
      if (requestId !== cyqChenStrategyDiffRequestRef.current) return
      const latestBackup = page.backups[0]
      if (!latestBackup) {
        setCyqChenStrategyDiff(null)
        setFeedbackError('cyqChen', '当前没有筹码策略备份可对比。')
        return
      }
      const diff = await getCyqChenStrategyBackupDiff(sourcePath, latestBackup.backupId)
      if (requestId !== cyqChenStrategyDiffRequestRef.current) return
      setCyqChenStrategyDiff(diff)
    } catch (actionError) {
      if (requestId !== cyqChenStrategyDiffRequestRef.current) return
      setCyqChenStrategyDiff(null)
      setFeedbackError('cyqChen', `查看筹码策略 diff 失败: ${String(actionError)}`)
    } finally {
      setCyqChenStrategyDiffLoading(false)
    }
  }

  async function onRunOtherDataCompute() {
    if (!sourcePath) {
      setFeedbackError('otherData', '当前数据目录为空，请先到数据管理页确认目录。')
      return
    }

    setBusyAction('computing')
    clearFeedback('otherData')

    try {
      const result = await runConceptPerformanceCompute(sourcePath)
      setFeedbackNotice('otherData', `概念/行业表现计算完成，写入 ${result.savedRows} 行，耗时 ${formatElapsedMs(result.elapsedMs)}。`)
    } catch (actionError) {
      setFeedbackError('otherData', `其他数据计算失败: ${String(actionError)}`)
    } finally {
      setBusyAction('idle')
    }
  }

  async function onRunCyqCompute() {
    if (!sourcePath) {
      setFeedbackError('cyq', '当前数据目录为空，请先到数据管理页确认目录。')
      return
    }

    const factor = normalizeCyqFactorInput(cyqFactorInput)
    const startDate = cyqStartDateInput.trim()
    const endDate = cyqEndDateInput.trim()
    setCyqFactorInput(String(factor))
    setBusyAction('cyq-computing')
    clearFeedback('cyq')
    setProgress(null)

    try {
      const downloadId = await startProgressListener('cyq')
      const result = await runCyqCompute(
        sourcePath,
        factor,
        startDate || undefined,
        endDate || undefined,
        downloadId,
        taskGroupRef.current,
      )
      const nextStatus = await getRankingComputeStatus(sourcePath)
      setStatus(nextStatus)
      const rangeText =
        result.startDate && result.endDate
          ? `，区间 ${formatTradeDate(result.startDate)} 至 ${formatTradeDate(result.endDate)}`
          : ''
      setFeedbackNotice(
        'cyq',
        `筹码计算完成，分桶 ${result.factor}${rangeText}，写入 ${result.snapshotRows} 条摘要和 ${result.binRows} 条分桶，用时 ${formatElapsedMs(result.elapsedMs)}。`,
      )
    } catch (actionError) {
      setFeedbackError('cyq', `筹码计算失败: ${String(actionError)}`)
    } finally {
      stopProgressListener()
      setBusyAction('idle')
    }
  }

  async function onRunCyqChenCompute(recompute = false) {
    if (!sourcePath) {
      setFeedbackError('cyqChen', '当前数据目录为空，请先到数据管理页确认目录。')
      return
    }

    const warmupDays = normalizeIndicatorPrecInput(cyqChenWarmupDaysInput, 180)
    const bucketPct = Number(cyqChenBucketPctInput.trim() || '1')
    const startDate = recompute ? status?.cyqChenDb.minTradeDate ?? '' : cyqChenStartDateInput.trim()
    const endDate = recompute ? status?.sourceDb.maxTradeDate ?? '' : cyqChenEndDateInput.trim()
    if (recompute && (!startDate || !endDate)) {
      setFeedbackError('cyqChen', '缺少新筹码库开始日期或原始库最新日期，无法一键重算。')
      return
    }
    if (startDate && endDate && inputDateToCompact(startDate) > inputDateToCompact(endDate)) {
      setFeedbackError('cyqChen', '开始日期不能晚于结束日期。')
      return
    }
    if (!Number.isFinite(bucketPct) || bucketPct <= 0) {
      setFeedbackError('cyqChen', '新筹码分桶百分比必须是正数。')
      return
    }

    setCyqChenWarmupDaysInput(String(warmupDays))
    setCyqChenBucketPctInput(String(bucketPct))
    setBusyAction(recompute ? 'recomputing-cyq-chen-db' : 'cyq-chen-computing')
    clearFeedback('cyqChen')
    cyqChenStrategyDiffRequestRef.current += 1
    setCyqChenStrategyDiff(null)
    setProgress(null)

    try {
      if (recompute) {
        await removeManagedSourceFile('cyq-chen-db')
        setCyqChenStartDateInput(compactDateToInput(startDate))
        setCyqChenEndDateInput(compactDateToInput(endDate))
      }
      const downloadId = await startProgressListener('cyq-chen')
      const result = await runCyqChenCompute(
        sourcePath,
        warmupDays,
        bucketPct,
        startDate || undefined,
        endDate || undefined,
        downloadId,
        taskGroupRef.current,
      )
      const nextStatus = await getRankingComputeStatus(sourcePath)
      setStatus(nextStatus)
      const rangeText =
        result.startDate && result.endDate
          ? `，区间 ${formatTradeDate(result.startDate)} 至 ${formatTradeDate(result.endDate)}`
          : ''
      const errorText = nextStatus.cyqChenRebuildErrors.length > 0
        ? `，${nextStatus.cyqChenRebuildErrors.length} 只股票失败，错误已保存供查看`
        : ''
      setFeedbackNotice(
        'cyqChen',
        `${recompute ? '新筹码库已重置并重算完成' : '新筹码计算完成'}，预热 ${result.warmupDays} 天，分桶 ${result.bucketPct}%${rangeText}，写入 ${result.snapshotRows} 条摘要${result.binRows > 0 ? `和 ${result.binRows} 条分桶` : ''}${errorText}，用时 ${formatElapsedMs(result.elapsedMs)}。`,
      )
    } catch (actionError) {
      try {
        setStatus(await getRankingComputeStatus(sourcePath))
      } catch {
        // 保留原始计算错误，状态刷新失败时仍让用户看到计算失败原因。
      }
      setFeedbackError('cyqChen', `${recompute ? '一键重算新筹码库失败' : '新筹码计算失败'}: ${String(actionError)}`)
    } finally {
      stopProgressListener()
      setBusyAction('idle')
    }
  }

  async function onConfirmPendingAction() {
    const current = pendingConfirm
    if (!current) {
      return
    }
    setPendingConfirm(null)

    if (current.kind === 'delete-indicator') {
      await onDeleteIndicator(current.item)
      return
    }

    if (current.kind === 'delete-stock-indicator-columns') {
      await onRunStockDataIndicatorColumnsDelete()
      return
    }

    if (current.kind === 'recompute-cyq-chen-db') {
      await onRunCyqChenCompute(true)
      return
    }

    if (current.kind === 'delete-cyq-chen-db') {
      await onDeleteCyqChenDb()
      return
    }

    if (current.kind === 'discard-cyq-chen-rebuild') {
      await onDiscardCyqChenRebuild()
      return
    }

    if (current.kind === 'run-ranking-with-strategy-change') {
      await runConfirmedRankingCompute(current.startDate, current.endDate)
      return
    }

    if (current.kind === 'recompute-similarity-db') {
      await onRecomputeSimilarityDb()
      return
    }

    await onRecomputeResultDb()
  }

  return (
    <div className={mergedMode ? 'ranking-compute-page is-merged-mode' : 'ranking-compute-page'}>
      {showComputeSection ? (
      <section className="ranking-compute-card">
        <div className="ranking-compute-head">
          <div>
            <h2>计算状态概览</h2>
          </div>

          <div className="ranking-compute-actions">
            <button className="ranking-compute-secondary-btn" type="button" onClick={() => void loadStatus()} disabled={isBusy}>
              {busyAction === 'loading' ? '刷新中...' : '刷新状态'}
            </button>
          </div>
        </div>

        <div className="ranking-compute-summary">
          <div className={`ranking-compute-summary-item${isResultDiscontinuous ? ' is-warning' : ''}`}>
            <span>机会触发结果库</span>
            <strong>{describeDbRange(status?.resultDb)}</strong>
            <small>
              {status?.resultDb
                ? `${status.resultDb.distinctTradeDates} 个交易日，${status.resultDb.rowCount} 行`
                : '读取中...'}
            </small>
            {isResultStale ? (
              <small>
                {status?.resultDb.maxTradeDate
                  ? '末尾行情尚未计算，可增量补算。'
                  : '暂无机会触发结果，请按需要选择计算区间。'}
              </small>
            ) : null}
          </div>

          <div className={`ranking-compute-summary-item${isResultDiscontinuous ? ' is-warning' : ''}`}>
            <span>结果库连续性</span>
            <strong>{describeResultDbContinuity(status?.resultDbContinuity)}</strong>
            <small>
              {status?.resultDbContinuity?.checked
                ? `${formatTradeDate(status.resultDbContinuity.rangeStart)} 至 ${formatTradeDate(status.resultDbContinuity.rangeEnd)} · ${status.resultDbContinuity.actualTradeDates}/${status.resultDbContinuity.expectedTradeDates} 日`
                : '结果库为空，暂不检查。'}
            </small>
            {isResultDiscontinuous ? (
              <small className="ranking-compute-summary-alert">
                缺失 {status?.resultDbContinuity.missingTradeDatesCount ?? 0} 个交易日
                {(status?.resultDbContinuity.missingTradeDatesCount ?? 0) > 0
                  ? `：${formatDateSample(status!.resultDbContinuity.missingTradeDatesSample)}`
                  : ''}
                {(status?.resultDbContinuity.unexpectedTradeDatesCount ?? 0) > 0
                  ? `；另有 ${status!.resultDbContinuity.unexpectedTradeDatesCount} 个异常日期：${formatDateSample(status!.resultDbContinuity.unexpectedTradeDatesSample)}`
                  : ''}
              </small>
            ) : null}
          </div>

          <div className={`ranking-compute-summary-item${isSimilarityStale ? ' is-warning' : ''}`}>
            <span>走势相似排名库</span>
            <strong>{describeDbRange(status?.similarityRankDb)}</strong>
            <small>
              {status?.similarityRankDb
                ? `${status.similarityRankDb.distinctTradeDates} 个交易日，${status.similarityRankDb.rowCount} 行`
                : '读取中...'}
            </small>
            {isSimilarityStale ? (
              <small className="ranking-compute-summary-alert">
                最新排名早于原始行情库最新日期，可按需补算
              </small>
            ) : null}
          </div>
        </div>
        {renderCardFeedback('status')}
      </section>
      ) : null}

      {showComputeSection ? (
      <section className="ranking-compute-card">
        <div className="ranking-compute-summary">
          <div className="ranking-compute-summary-item">
            <span>机会触发计算</span>
            <strong>strategy_triggers</strong>
            <small>按区间计算机会策略触发记录与附带字段。</small>
            {canResumeScore ? (
              <small>已恢复上次计算区间，逐股触发已完成，可直接继续提交。</small>
            ) : null}
          </div>
        </div>

        <div className="ranking-compute-form">
          <label className="ranking-compute-field">
            <span>开始日期</span>
            <input type="date" value={startDateInput} onChange={(event) => setStartDateInput(event.target.value)} />
          </label>

          <label className="ranking-compute-field">
            <span>结束日期</span>
            <input type="date" value={endDateInput} onChange={(event) => setEndDateInput(event.target.value)} />
          </label>

          <div className="ranking-compute-actions">
            <button className="ranking-compute-primary-btn" type="button" onClick={() => void onRunCompute()} disabled={isBusy || sourcePath === ''}>
              {busyAction === 'computing' ? '计算中...' : canResumeScore ? '继续提交' : '计算机会触发'}
            </button>
            <button
              className="ranking-compute-secondary-btn"
              type="button"
              onClick={() => void onViewStrategyDiff()}
              disabled={isBusy || strategyDiffLoading || sourcePath === '' || !status?.resultDb.rowCount}
            >
              {strategyDiffLoading ? '对比中...' : '显示计算快照 diff'}
            </button>
            <button
              className="ranking-compute-danger-btn"
              type="button"
              onClick={() => setPendingConfirm({ kind: 'recompute-result-db' })}
              disabled={
                isBusy ||
                sourcePath === '' ||
                !status?.resultDb.minTradeDate ||
                !status.sourceDb.maxTradeDate
              }
              title={
                status?.resultDb.minTradeDate && status.sourceDb.maxTradeDate
                  ? `从原结果库起点 ${formatTradeDate(status.resultDb.minTradeDate)} 重算至原始库最新日期 ${formatTradeDate(status.sourceDb.maxTradeDate)}`
                  : '缺少结果库开始日期或原始库最新日期'
              }
            >
              {busyAction === 'recomputing-result-db' ? '重算中...' : '一键重算'}
            </button>
          </div>
        </div>

        {strategyDiff ? (
          <section className="ranking-compute-strategy-diff">
            <div className="ranking-compute-strategy-diff-headline">
              <div>
                <span>策略变化</span>
                <strong>
                  {strategyDiff.changedLineCount === 0
                    ? '当前生效策略与计算快照一致'
                    : `发现 ${strategyDiff.changedLineCount} 行变化`}
                </strong>
                <small>
                  计算快照 {strategyDiff.backupLabel} 对比当前生效 {strategyDiff.activeLabel}；变化条目完整显示，未变化条目折叠
                </small>
              </div>
              <button
                className="ranking-compute-secondary-btn"
                type="button"
                onClick={() => { strategyDiffRequestRef.current += 1; setStrategyDiff(null) }}
              >
                关闭 diff
              </button>
            </div>
            <div className="ranking-compute-strategy-diff-table-head">
              <span>快照</span>
              <span>当前</span>
              <span>策略内容</span>
            </div>
            <div className="ranking-compute-strategy-diff-body">
              {strategyDiff.lines.map((line, index) => (
                <div
                  key={`${line.kind}-${line.backupLine ?? 'n'}-${line.activeLine ?? 'n'}-${index}`}
                  className={`ranking-compute-strategy-diff-row is-${line.kind}`}
                >
                  <span>{line.backupLine ?? ''}</span>
                  <span>{line.activeLine ?? ''}</span>
                  <code>
                    {line.kind === 'backup'
                      ? '- '
                      : line.kind === 'active'
                        ? '+ '
                        : line.kind === 'omitted'
                          ? '... '
                          : '  '}
                    {line.text || ' '}
                  </code>
                </div>
              ))}
            </div>
          </section>
        ) : null}

        {showRankingComputeProgress
          ? renderProgressCard('机会触发计算已经启动，正在等待后端返回逐股触发进度。', true)
          : null}

        {renderCardFeedback('rank')}
      </section>
      ) : null}

      {showComputeSection ? (
      <section className="ranking-compute-card">
        <div className="ranking-compute-summary">
          <div className="ranking-compute-summary-item">
            <span>走势相似排行榜计算</span>
            <strong>全市场客观历史样本 + 纯客观双通道相似度</strong>
            <small>按交易日区间批量计算（量价 50% + 指标 50%，仅依赖行情与指标库），逐日原子提交并复用历史指纹缓存；结果在“信号总览 → 走势相似排名”查看。</small>
          </div>
        </div>

        <div className="ranking-compute-form ranking-compute-similarity-form">
          <label className="ranking-compute-field">
            <span>开始日期</span>
            <input
              type="date"
              value={similarityStartDateInput}
              onChange={(event) => setSimilarityStartDateInput(event.target.value)}
            />
          </label>
          <label className="ranking-compute-field">
            <span>结束日期</span>
            <input
              type="date"
              value={similarityEndDateInput}
              onChange={(event) => setSimilarityEndDateInput(event.target.value)}
            />
          </label>
          <label className="ranking-compute-field">
            <span>窗口交易日</span>
            <input
              type="number"
              min={3}
              value={similarityWindowDaysInput}
              onChange={(event) => setSimilarityWindowDaysInput(event.target.value)}
            />
          </label>

          <label className="ranking-compute-field"><span>池化分段</span><input type="number" min={1} max={12} value={similarityPoolSegmentsInput} onChange={(event) => setSimilarityPoolSegmentsInput(event.target.value)} /></label>
          <label className="ranking-compute-field"><span>后验交易日</span><input type="number" min={1} value={similarityOutcomeDaysInput} onChange={(event) => setSimilarityOutcomeDaysInput(event.target.value)} /></label>
          <label className="ranking-compute-field"><span>最小样本间隔</span><input type="number" min={1} value={similaritySampleGapDaysInput} onChange={(event) => setSimilaritySampleGapDaysInput(event.target.value)} /></label>
          <label className="ranking-compute-field"><span>基准指数</span><select value={similarityBenchmarkCode} onChange={(event) => setSimilarityBenchmarkCode(event.target.value)}>{similarityBenchmarkCodes.map((code) => <option key={code} value={code}>{SIMILARITY_BENCHMARK_INDEX_LABELS[code] ?? code}</option>)}</select></label>

          <div className="ranking-compute-actions">
            <button
              className="ranking-compute-primary-btn"
              type="button"
              onClick={() => void onRunSimilarityRankingCompute()}
              disabled={isBusy || sourcePath === '' || !status?.sourceDb.maxTradeDate}
            >
              {busyAction === 'similarity-ranking-computing' ? '计算中...' : '计算走势相似排名'}
            </button>
            <button
              className="ranking-compute-danger-btn"
              type="button"
              onClick={() => setPendingConfirm({ kind: 'recompute-similarity-db' })}
              disabled={
                isBusy ||
                sourcePath === '' ||
                !status?.similarityRankDb.minTradeDate ||
                !status.sourceDb.maxTradeDate
              }
              title={
                status?.similarityRankDb.minTradeDate && status.sourceDb.maxTradeDate
                  ? `从原相似榜起点 ${formatTradeDate(status.similarityRankDb.minTradeDate)} 重算至原始库最新日期 ${formatTradeDate(status.sourceDb.maxTradeDate)}`
                  : '缺少相似榜起点日期或原始库最新日期'
              }
            >
              {busyAction === 'recomputing-similarity-db' ? '重算中...' : '一键重算'}
            </button>
          </div>
        </div>

        {renderCardFeedback('similarityRank')}
        {showSimilarityProgress ? (
          <DataTaskProgress
            onCancel={() => void taskControl.stop()}
            cancelDisabled={taskControl.disabled}
            phaseLabel={similarityPhaseLabel}
            phaseStepPillText={
              similarityProgress && similarityProgress.batchTotalDays > 1
                ? ` · 第 ${similarityProgress.batchCurrentDay}/${similarityProgress.batchTotalDays} 日${similarityProgress.currentTradeDate ? ` (${formatTradeDate(similarityProgress.currentTradeDate)})` : ''}`
                : similarityPhaseIndex >= 0
                  ? ` · ${similarityPhaseIndex + 1}/${SIMILARITY_PHASES.length}`
                  : ''
            }
            phaseStepStatText={
              similarityProgress && similarityProgress.batchTotalDays > 1 && similarityPhaseIndex >= 0
                ? `当日阶段 ${similarityPhaseIndex + 1}/${SIMILARITY_PHASES.length}`
                : ''
            }
            actionLabel="走势相似排名"
            progressPercent={similarityProgressPercent}
            elapsedText={`总耗时 ${formatProgressDuration(similarityElapsedMs)}`}
            estimatedRemainingText={formatProgressDuration(similarityRemainingMs)}
            estimatedTotalText={formatProgressDuration(similarityEstimatedTotalMs)}
            shownProgressPercent={shownSimilarityProgressPercent}
            progressCounterText={similarityProgress && similarityProgress.total > 0
              ? `${similarityProgress.completed.toLocaleString()} / ${similarityProgress.total.toLocaleString()}`
              : '等待进度'}
            message={taskControl.message || similarityProgress?.message}
            fallbackMessage="正在启动走势相似排名计算…"
          />
        ) : null}
      </section>
      ) : null}

      {showMaintenanceSection ? (
      <>
      <section className="ranking-compute-card">
        <div className="ranking-compute-head">
          <div>
            <h2>当前库状态</h2>
          </div>

          <div className="ranking-compute-actions">
            <button className="ranking-compute-secondary-btn" type="button" onClick={() => void loadStatus()} disabled={isBusy}>
              {busyAction === 'loading' ? '刷新中...' : '刷新状态'}
            </button>
          </div>
        </div>

        <div className="ranking-compute-summary">
          <div className="ranking-compute-summary-item">
            <span>原始行情库</span>
            <strong>{describeDbRange(status?.sourceDb)}</strong>
            <small>
              {status?.sourceDb
                ? `${status.sourceDb.distinctTradeDates} 个交易日，${status.sourceDb.rowCount} 行`
                : '读取中...'}
            </small>
          </div>

          <div className="ranking-compute-summary-item">
            <span>概念/行业表现库</span>
            <strong>{describeDbRange(status?.conceptPerformanceDb)}</strong>
            <small>
              {status?.conceptPerformanceDb
                ? `${status.conceptPerformanceDb.distinctTradeDates} 个交易日，${status.conceptPerformanceDb.rowCount} 行`
                : '读取中...'}
            </small>
          </div>

          <div className="ranking-compute-summary-item">
            <span>新筹码库</span>
            <strong>{describeDbRange(status?.cyqChenDb)}</strong>
            <small>
              {status?.cyqChenDb
                ? `摘要 ${status.cyqChenDb.rowCount} 行${status.cyqChenBinRowCount > 0 ? ` / 遗留分桶 ${status.cyqChenBinRowCount} 行` : '（分桶按需实时计算）'}，${status.cyqChenDb.distinctTradeDates} 个交易日`
                : '读取中...'}
            </small>
          </div>

          <div className="ranking-compute-summary-item">
            <span>旧筹码库</span>
            <strong>{describeDbRange(status?.cyqDb)}</strong>
            <small>
              {status?.cyqDb
                ? `${status.cyqDb.distinctTradeDates} 个交易日，摘要 ${status.cyqDb.rowCount} 行 / 分桶 ${status.cyqBinRowCount} 行`
                : '读取中...'}
            </small>
          </div>
        </div>
        {renderCardFeedback('status')}
      </section>

      <section className="ranking-compute-card">
        <div className="ranking-compute-summary">
          <div className="ranking-compute-summary-item">
            <span>其他数据计算</span>
            <strong>概念/行业表现</strong>
            <small>重建 concept_performance，包含 concept 和 industry 两类表现。</small>
          </div>
        </div>

        <div className="ranking-compute-actions">
          <button className="ranking-compute-secondary-btn" type="button" onClick={() => void onRunOtherDataCompute()} disabled={isBusy || sourcePath === ''}>
            {busyAction === 'computing' ? '计算中...' : '开始其他数据计算'}
          </button>
        </div>

        {renderCardFeedback('otherData')}
      </section>

      <section className="ranking-compute-card">
        <div className="ranking-compute-summary">
          <div className="ranking-compute-summary-item">
            <span>新筹码计算</span>
            <strong>cyq_chen.db / cyq_chen_snapshot / cyq_chen_checkpoint</strong>
            <small>重建新筹码摘要、续算检查点和策略结果（分桶按需实时计算）。</small>
          </div>
        </div>

        <div className="ranking-compute-form ranking-compute-cyq-form ranking-compute-cyq-chen-form">
          <label className="ranking-compute-field">
            <span>开始日期</span>
            <input
              type="date"
              value={cyqChenStartDateInput}
              onChange={(event) => setCyqChenStartDateInput(event.target.value)}
              placeholder={compactDateToInput(status?.sourceDb?.minTradeDate)}
            />
          </label>

          <label className="ranking-compute-field">
            <span>结束日期</span>
            <input
              type="date"
              value={cyqChenEndDateInput}
              onChange={(event) => setCyqChenEndDateInput(event.target.value)}
              placeholder={compactDateToInput(status?.sourceDb?.maxTradeDate)}
            />
          </label>

          <label className="ranking-compute-field">
            <span>预热天数</span>
            <input
              type="number"
              min="0"
              step="1"
              value={cyqChenWarmupDaysInput}
              onChange={(event) => setCyqChenWarmupDaysInput(event.target.value)}
            />
          </label>

          <label className="ranking-compute-field">
            <span>分桶百分比</span>
            <input
              type="number"
              min="0.01"
              step="0.1"
              value={cyqChenBucketPctInput}
              onChange={(event) => setCyqChenBucketPctInput(event.target.value)}
            />
          </label>

          <small className="ranking-compute-cyq-range">
            依赖文件：chip_change_rule.toml；当前库：
            {status?.cyqChenDb
              ? ` ${describeDbRange(status.cyqChenDb)}`
              : ' 读取中...'}
            {status?.cyqChenRebuild ? (
              <><br />发现未完成任务，已提交 {status.cyqChenRebuild.completedStocks} / {status.cyqChenRebuild.totalStocks} 只，已回填原计算参数。保持参数、行情和策略不变可自动续算；输入变化时会重新计算。</>
            ) : null}
          </small>

          <div className="ranking-compute-actions ranking-compute-cyq-actions ranking-compute-cyq-chen-actions">
            <button
              className="ranking-compute-secondary-btn"
              type="button"
              onClick={() => void onRunCyqChenCompute()}
              disabled={isBusy || sourcePath === ''}
            >
              {busyAction === 'cyq-chen-computing' ? '计算中...' : '开始新筹码计算'}
            </button>
            <button
              className="ranking-compute-secondary-btn"
              type="button"
              onClick={() => void onViewCyqChenStrategyDiff()}
              disabled={isBusy || cyqChenStrategyDiffLoading || sourcePath === ''}
            >
              {cyqChenStrategyDiffLoading ? '对比中...' : '显示筹码策略 diff'}
            </button>
            <button
              className="ranking-compute-danger-btn"
              type="button"
              onClick={() => setPendingConfirm({ kind: 'recompute-cyq-chen-db' })}
              disabled={
                isBusy ||
                sourcePath === '' ||
                !status?.cyqChenDb.minTradeDate ||
                !status.sourceDb.maxTradeDate
              }
              title={
                status?.cyqChenDb.minTradeDate && status.sourceDb.maxTradeDate
                  ? `从原新筹码库起点 ${formatTradeDate(status.cyqChenDb.minTradeDate)} 重算至原始库最新日期 ${formatTradeDate(status.sourceDb.maxTradeDate)}`
                  : '缺少新筹码库开始日期或原始库最新日期'
              }
            >
              {busyAction === 'recomputing-cyq-chen-db' ? '重算中...' : '一键重算'}
            </button>
            {status?.cyqChenRebuild ? (
              <button
                className="ranking-compute-secondary-btn"
                type="button"
                onClick={() => setPendingConfirm({ kind: 'discard-cyq-chen-rebuild' })}
                disabled={isBusy}
              >
                {busyAction === 'discarding-cyq-chen-rebuild' ? '清理中...' : '丢弃未完成进度'}
              </button>
            ) : null}
            <button
              className="ranking-compute-danger-btn"
              type="button"
              onClick={() => setPendingConfirm({ kind: 'delete-cyq-chen-db' })}
              disabled={isBusy || sourcePath === ''}
            >
              {busyAction === 'deleting-cyq-chen-db' ? '删除中...' : '删除新筹码库'}
            </button>
          </div>
        </div>

        {status && status.cyqChenRebuildErrors.length > 0 ? (
          <details className="ranking-compute-cyq-errors">
            <summary>
              最近一次新筹码全量计算有 {status.cyqChenRebuildErrors.length} 只股票失败，错误已保存
            </summary>
            <p>失败股票未写入筹码结果，其他已处理股票不受影响；重新成功计算会覆盖这些错误记录。</p>
            <ul>
              {status.cyqChenRebuildErrors.map((item) => (
                <li key={item.tsCode}>
                  <strong>{item.tsCode}</strong>
                  <span>{item.error}</span>
                </li>
              ))}
            </ul>
          </details>
        ) : null}

        {busyAction === 'cyq-chen-computing' || busyAction === 'recomputing-cyq-chen-db'
          ? renderProgressCard('新筹码计算已经启动，正在等待后端返回当前股票进度。', true)
          : null}

        {cyqChenStrategyDiff ? (
          <section className="ranking-compute-strategy-diff">
            <div className="ranking-compute-strategy-diff-headline">
              <div>
                <span>筹码策略变化</span>
                <strong>
                  {cyqChenStrategyDiff.changedLineCount === 0
                    ? '当前筹码策略与备份一致'
                    : `发现 ${cyqChenStrategyDiff.changedLineCount} 行变化`}
                </strong>
                <small>
                  备份 {cyqChenStrategyDiff.backupLabel} 对比当前生效 {cyqChenStrategyDiff.activeLabel}；变化策略完整显示，未变化策略折叠
                </small>
              </div>
              <button
                className="ranking-compute-secondary-btn"
                type="button"
                onClick={() => { cyqChenStrategyDiffRequestRef.current += 1; setCyqChenStrategyDiff(null) }}
              >
                关闭 diff
              </button>
            </div>
            <div className="ranking-compute-strategy-diff-table-head">
              <span>备份</span>
              <span>当前</span>
              <span>策略内容</span>
            </div>
            <div className="ranking-compute-strategy-diff-body">
              {cyqChenStrategyDiff.lines.map((line, index) => (
                <div
                  key={`${line.kind}-${line.backupLine ?? 'n'}-${line.activeLine ?? 'n'}-${index}`}
                  className={`ranking-compute-strategy-diff-row is-${line.kind}`}
                >
                  <span>{line.backupLine ?? ''}</span>
                  <span>{line.activeLine ?? ''}</span>
                  <code>
                    {line.kind === 'backup'
                      ? '- '
                      : line.kind === 'active'
                        ? '+ '
                        : line.kind === 'omitted'
                          ? '... '
                          : '  '}
                    {line.text || ' '}
                  </code>
                </div>
              ))}
            </div>
          </section>
        ) : null}

        {renderCardFeedback('cyqChen')}
      </section>

      <section className="ranking-compute-card">
        <div className="ranking-compute-summary">
          <div className="ranking-compute-summary-item">
            <span>行情数据指标列维护</span>
            <strong>ind.toml + stock_data 指标列</strong>
            <small>
              补算会按当前指标配置，使用本地已有行情重算并覆盖全历史指标，包括个股、市场和横截面指标；已有指标也会重算，可直接补算，无需先清空。
              也可单独重算市场/横截面指标，保持本地行情、指数及逐股指标列不变。
            </small>
          </div>
        </div>

        <div className="ranking-compute-actions">
          <button
            className="ranking-compute-secondary-btn"
            type="button"
            onClick={() => void openIndicatorManager()}
            disabled={isBusy}
          >
            指标管理
          </button>

          <button
            className="ranking-compute-danger-btn"
            type="button"
            onClick={() => setPendingConfirm({ kind: 'delete-stock-indicator-columns' })}
            disabled={isBusy || sourcePath === ''}
          >
            清空指标列
          </button>

          <button
            className="ranking-compute-secondary-btn"
            type="button"
            onClick={() => void onRunPanelIndicatorsRebuild()}
            disabled={isBusy || sourcePath === ''}
          >
            {busyAction === 'panel-indicator-running' ? '重算中...' : '重算市场指标'}
          </button>

          <button
            className="ranking-compute-secondary-btn"
            type="button"
            onClick={() => void onRunStockDataIndicatorColumnsRebuild()}
            disabled={isBusy || sourcePath === ''}
          >
            {busyAction === 'indicator-running' ? '补算中...' : '补算指标列'}
          </button>
        </div>

        {showIndicatorProgress
          ? renderProgressCard('任务已经启动，正在等待后端返回当前状态。', true)
          : null}

        {renderCardFeedback('indicatorTask')}

        <IndicatorDbComparePanel
          compare={indicatorDbCompare}
          loading={indicatorLoading}
          defaultExpanded={false}
          scopeGroup="main"
          onRefresh={() => void refreshIndicatorCompare(sourcePath)}
        />
      </section>

      <section className="ranking-compute-card">
        <div className="ranking-compute-summary">
          <div className="ranking-compute-summary-item">
            <span>五日分时指标维护</span>
            <strong>ind.toml (five_day) + five_day_intraday.db</strong>
            <small>
              基于本地已下载的五日分钟明细，离线全量重算并覆盖所有五日分时指标（同时清理已删除指标的残留数据），无需联网，不影响主行情库和市场面板指标。
            </small>
          </div>
        </div>

        <div className="ranking-compute-actions">
          <button
            className="ranking-compute-secondary-btn"
            type="button"
            onClick={() => void openIndicatorManager()}
            disabled={isBusy}
          >
            指标管理
          </button>

          <button
            className="ranking-compute-secondary-btn"
            type="button"
            onClick={() => void onRunFiveDayIndicatorsRebuild()}
            disabled={isBusy || sourcePath === ''}
          >
            {busyAction === 'five-day-indicator-running' ? '重算中...' : '重算五日分时指标'}
          </button>
        </div>

        {showFiveDayIndicatorProgress
          ? renderProgressCard('正在基于本地五日分钟库离线重算五日分时指标。', true)
          : null}

        {renderCardFeedback('fiveDayIndicatorTask')}

        <IndicatorDbComparePanel
          compare={indicatorDbCompare}
          loading={indicatorLoading}
          defaultExpanded={false}
          scopeGroup="five_day"
          onRefresh={() => void refreshIndicatorCompare(sourcePath)}
        />
      </section>

      <details className="download-compute-collapsible">
        <summary>旧版筹码计算（cyq.db）</summary>
        <div className="download-compute-collapsible-body">
      <section className="ranking-compute-card">
        <div className="ranking-compute-summary">
          <div className="ranking-compute-summary-item">
            <span>筹码计算</span>
            <strong>cyq.db / cyq_snapshot / cyq_bin</strong>
            <small>按日期范围重建筹码摘要和分桶明细。</small>
          </div>
        </div>

        <div className="ranking-compute-form ranking-compute-cyq-form">
          <label className="ranking-compute-field">
            <span>开始日期</span>
            <input
              type="date"
              value={cyqStartDateInput}
              onChange={(event) => setCyqStartDateInput(event.target.value)}
              placeholder={compactDateToInput(status?.sourceDb?.minTradeDate)}
            />
          </label>

          <label className="ranking-compute-field">
            <span>结束日期</span>
            <input
              type="date"
              value={cyqEndDateInput}
              onChange={(event) => setCyqEndDateInput(event.target.value)}
              placeholder={compactDateToInput(status?.sourceDb?.maxTradeDate)}
            />
          </label>

          <label className="ranking-compute-field">
            <span>分桶数</span>
            <input
              type="number"
              min="2"
              step="1"
              value={cyqFactorInput}
              onChange={(event) => setCyqFactorInput(event.target.value)}
            />
          </label>

          <small className="ranking-compute-cyq-range">
            默认从原始库开始年的下一年 1 月 1 日计算；留空使用后端默认日期。
            {status?.sourceDb?.minTradeDate || status?.sourceDb?.maxTradeDate
              ? `原始库 ${formatTradeDate(status?.sourceDb?.minTradeDate)} 至 ${formatTradeDate(status?.sourceDb?.maxTradeDate)}`
              : '暂无'}
          </small>

          <div className="ranking-compute-actions ranking-compute-cyq-actions">
            <button
              className="ranking-compute-secondary-btn"
              type="button"
              onClick={() => void onRunCyqCompute()}
              disabled={isBusy || sourcePath === ''}
            >
              {busyAction === 'cyq-computing' ? '计算中...' : '开始筹码计算'}
            </button>
          </div>
        </div>

        {busyAction === 'cyq-computing'
          ? renderProgressCard('筹码计算已经启动，正在等待后端返回当前股票进度。', true)
          : null}

        {renderCardFeedback('cyq')}
      </section>
        </div>
      </details>
      </>
      ) : null}

      {indicatorModalOpen ? (
        <div
          className="data-download-modal-backdrop"
          role="presentation"
          onClick={() => {
            if (!indicatorSaving) {
              setIndicatorModalOpen(false)
            }
          }}
        >
          <div
            className="data-download-modal"
            role="dialog"
            aria-modal="true"
            aria-label="指标管理"
            onClick={(event) => event.stopPropagation()}
          >
            <div className="data-download-modal-head">
              <div>
                <h3>指标管理</h3>
                <p>{indicatorFilePath || 'ind.toml'}</p>
              </div>
              <button
                className="data-download-secondary-btn"
                type="button"
                onClick={() => setIndicatorModalOpen(false)}
                disabled={indicatorSaving}
              >
                关闭
              </button>
            </div>

            {indicatorNotice ? <div className="data-download-notice">{indicatorNotice}</div> : null}
            {indicatorError ? <div className="data-download-error">{indicatorError}</div> : null}

            {indicatorLoading ? (
              <div className="data-download-modal-loading">读取指标配置中...</div>
            ) : (
              <>
                <div className="data-download-modal-meta">
                  <span>{indicatorExists ? '当前文件已存在' : '当前文件不存在，将在保存时创建'}</span>
                  <span>当前共 {indicatorItems.length} 个指标，保存前会做语法和字段校验</span>
                  <span>J 用于排名同分排序，不能删。</span>
                  <span>ER 默认用于回测区间变动统计，可按需删除。</span>
                </div>

                <IndicatorDbComparePanel
                  compare={indicatorDbCompare}
                  loading={indicatorLoading}
                  defaultExpanded
                  onRefresh={() => void openIndicatorManager()}
                />

                <div className="data-download-indicator-toolbar">
                  <button
                    className="data-download-secondary-btn"
                    type="button"
                    onClick={onCreateIndicator}
                    disabled={indicatorSaving}
                  >
                    新增指标
                  </button>
                  <button
                    className="data-download-secondary-btn"
                    type="button"
                    onClick={() => void openIndicatorManager()}
                    disabled={indicatorSaving}
                  >
                    重新读取
                  </button>
                </div>

                {indicatorDraft && indicatorEditorMode === 'create'
                  ? renderIndicatorEditorCard('新增指标')
                  : null}

                {indicatorItems.length === 0 ? (
                  <div className="data-download-modal-loading">当前没有指标，点“新增指标”开始添加。</div>
                ) : (
                  <div className="data-download-indicator-list">
                    {indicatorItems.map((item) => {
                      const isEditing =
                        indicatorEditorMode === 'edit' && indicatorEditingName === item.name

                      return isEditing ? (
                        <div key={item.name}>
                          {renderIndicatorEditorCard(`修改指标 · ${indicatorEditingName ?? '--'}`)}
                        </div>
                      ) : (
                        <article key={item.name} className="data-download-indicator-card">
                          <div className="data-download-indicator-card-head">
                            <div>
                              <div className="data-download-indicator-card-name">{item.name}</div>
                              <div className="data-download-indicator-card-meta">{item.scope === 'market' ? '市场' : item.scope === 'cross_section' ? '横截面' : item.scope === 'five_day' ? '五日分时' : '逐股'} · 精度 {item.prec}</div>
                            </div>
                            <div className="data-download-indicator-card-actions">
                              <button
                                className="data-download-secondary-btn"
                                type="button"
                                onClick={() => onEditIndicator(item)}
                                disabled={indicatorSaving}
                              >
                                修改
                              </button>
                              <button
                                className="data-download-secondary-btn data-download-danger-btn"
                                type="button"
                                onClick={() => setPendingConfirm({ kind: 'delete-indicator', item })}
                                disabled={indicatorSaving}
                              >
                                删除
                              </button>
                            </div>
                          </div>

                          <pre className="data-download-indicator-card-expr">{item.expr}</pre>
                        </article>
                      )
                    })}
                  </div>
                )}

                <div className="data-download-modal-actions">
                  <button
                    className="data-download-primary-btn"
                    type="button"
                    onClick={() => setIndicatorModalOpen(false)}
                  >
                    关闭
                  </button>
                </div>
              </>
            )}
          </div>
        </div>
      ) : null}

      <ConfirmDialog
        open={pendingConfirm !== null}
        title={
          pendingConfirm?.kind === 'delete-indicator'
            ? '确认删除指标'
            : pendingConfirm?.kind === 'delete-stock-indicator-columns'
              ? '确认清空指标列'
              : pendingConfirm?.kind === 'recompute-cyq-chen-db'
                ? '确认一键重算新筹码库'
              : pendingConfirm?.kind === 'delete-cyq-chen-db'
                ? '确认删除新筹码库'
                : pendingConfirm?.kind === 'discard-cyq-chen-rebuild'
                  ? '确认丢弃未完成的新筹码计算'
                : pendingConfirm?.kind === 'run-ranking-with-strategy-change'
                  ? '机会策略已变化'
                : pendingConfirm?.kind === 'recompute-similarity-db'
                  ? '确认一键重算相似榜'
                : '确认一键重算结果库'
        }
        message={
          pendingConfirm?.kind === 'delete-indicator'
            ? `确认删除指标 ${pendingConfirm.item.name} 吗？`
            : pendingConfirm?.kind === 'delete-stock-indicator-columns'
              ? '确认清空 stock_data 中的所有非基础指标列吗？\n\n该操作会重建 stock_data 表，只保留基础行情列和已有基础行情数据；数据量较大时耗时会更久。'
              : pendingConfirm?.kind === 'recompute-cyq-chen-db'
                ? `确认先删除当前新筹码库 cyq_chen.db、WAL 和未完成续算现场，再从原新筹码库起点 ${formatTradeDate(status?.cyqChenDb.minTradeDate)} 重算至原始库最新日期 ${formatTradeDate(status?.sourceDb.maxTradeDate)} 吗？\n\n使用当前填写的预热天数和分桶百分比，以及当前生效的筹码策略；日期输入不影响本次重算区间。`
              : pendingConfirm?.kind === 'delete-cyq-chen-db'
                ? '确认删除当前新筹码库 cyq_chen.db 吗？将同时清除正式库、WAL 和未完成续算现场，删除后需要重新计算新筹码。'
                : pendingConfirm?.kind === 'discard-cyq-chen-rebuild'
                  ? `确认丢弃当前未完成的新筹码计算进度（已完成 ${status?.cyqChenRebuild?.completedStocks ?? 0} / ${status?.cyqChenRebuild?.totalStocks ?? 0} 只）吗？\n\n正式筹码库保持不变，下次计算会从零开始。`
                : pendingConfirm?.kind === 'run-ranking-with-strategy-change'
                  ? `检测到当前机会策略相对最近计算快照有 ${pendingConfirm.changedLineCount} 行变化。是否仍使用当前策略计算 ${formatTradeDate(pendingConfirm.startDate)} 至 ${formatTradeDate(pendingConfirm.endDate)}？`
                : pendingConfirm?.kind === 'recompute-similarity-db'
                  ? `确认先删除当前相似榜库 strategy_similarity.db，再从原相似榜起点 ${formatTradeDate(status?.similarityRankDb.minTradeDate)} 按当前参数重算至原始库最新日期 ${formatTradeDate(status?.sourceDb.maxTradeDate)} 吗？`
                : `确认先删除当前结果库 scoring_result.db，再从原结果库起点 ${formatTradeDate(status?.resultDb.minTradeDate)} 重算至原始库最新日期 ${formatTradeDate(status?.sourceDb.maxTradeDate)} 吗？`
        }
        confirmText={
          pendingConfirm?.kind === 'run-ranking-with-strategy-change' ? '仍然继续计算' : '确认'
        }
        cancelText="取消"
        danger={pendingConfirm?.kind !== 'run-ranking-with-strategy-change'}
        busy={isBusy}
        onCancel={() => setPendingConfirm(null)}
        onConfirm={() => void onConfirmPendingAction()}
      />
    </div>
  )
})

export default RankingComputePage
