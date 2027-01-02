import { useTaskControl } from '../../shared/taskControl'
import { forwardRef, useEffect, useImperativeHandle, useMemo, useRef, useState } from 'react'
import { getDownloadComputeOverview } from '../../apis/downloadCompute'
import {
  DATA_DOWNLOAD_DRAFT_STORAGE_KEY,
  checkDatabases,
  repairDatabaseIssues,
  type DatabaseCheckReport,
  type DatabaseIssue,
  getDataDownloadStatus,
  listenDataDownloadProgress,
  runConceptMostRelatedRepair,
  runMultiSourceConceptSync,
  type ConceptSourceKey,
  runDataDownload,
  runDragonTigerDownload,
  runFiveDayIntradayDownload,
  runCompanyFundamentalsDownload,
  runMissingStockRepair,
  runShareholderCountDownload,
  runThsConceptDownload,
  type DataDownloadProgress,
  type DataDownloadRunResult,
  type DataDownloadStatus,
} from '../../apis/dataDownload'
import DataTaskProgress from '../../shared/DataTaskProgress'
import DatabaseIntegrityPanel from './components/DatabaseIntegrityPanel'
import {
  calcProgressPercent,
  formatElapsedMs,
  formatProgressEstimate,
  getCurrentObjectText,
  getPhaseStep,
  getProgressCounterText,
  getProgressSegments,
  getProgressTaskLabel,
  normalizeProgressPhase,
  type ProgressWorkflowStep,
  useAnimatedProgressPercent,
  useProgressTiming,
} from '../../shared/dataTaskProgressUtils'
import ConfirmDialog from '../../shared/ConfirmDialog'
import { formatTradeDate, inputDateToCompact } from '../../shared/tradeDate'
import { readStoredDetailCyqModel } from '../../shared/chartSettings'
import { readJsonStorage, writeJsonStorage } from '../../shared/storage'
import './css/DataDownloadPage.css'

type BusyAction = 'idle' | 'loading' | 'running' | 'checking'
type TaskSection = 'main' | 'dragonTiger' | 'concept'

type DataDownloadDraft = {
  token: string
  startDate: string
  endDate: string
  useTodayEnd: boolean
  threads: number
  retryTimes: number
  limitCallsPerMin: number
  includeTurnover: boolean
  fundamentalsRefreshQuarters: number
  shareholderStartDate: string
  shareholderEndDate: string
  shareholderUseTodayEnd: boolean
  dragonTigerEndDate: string
  dragonTigerUseTodayEnd: boolean
  thsConceptRetryEnabled: boolean
  thsConceptRetryTimes: number
  thsConceptRetryIntervalSecs: number
  thsConceptConcurrentEnabled: boolean
  thsConceptWorkerThreads: number
  syncFiveDayIntraday: boolean
  fiveDayWorkersPerSource: number
  fiveDayIncludeThs: boolean
}

const STALE_STOCK_LIST_CONFIRM_REQUIRED_PREFIX = 'STALE_STOCK_LIST_CONFIRM_REQUIRED:'

function parseStaleStockListConfirmMessage(error: unknown) {
  const message = String(error)
  const markerIndex = message.indexOf(STALE_STOCK_LIST_CONFIRM_REQUIRED_PREFIX)
  if (markerIndex < 0) {
    return null
  }

  return message.slice(markerIndex + STALE_STOCK_LIST_CONFIRM_REQUIRED_PREFIX.length).trim()
}

function formatPhaseLabel(phase: string | null | undefined) {
  switch (normalizeProgressPhase(phase)) {
    case 'prepare_trade_calendar':
      return '刷新交易日历'
    case 'prepare_stock_list':
      return '刷新股票列表'
    case 'download_bars':
      return '拉取行情'
    case 'download_index_bars':
      return '拉取指数'
    case 'prepare_index_download':
      return '准备指数'
    case 'write_index_db':
      return '写入指数'
    case 'index_download_done':
      return '指数阶段完成'
    case 'download_pending_trade_dates':
      return '拉取增量'
    case 'validate_pending_trade_dates':
      return '校验增量'
    case 'calc_incremental_indicators':
      return '计算指标'
    case 'recover_failed_stocks':
      return '补拉断点股票'
    case 'retry_failed':
      return '失败重试'
    case 'write_db':
      return '写入数据库'
    case 'prepare_ths_concepts':
      return '准备概念下载'
    case 'fetch_ths_concept':
      return '抓取概念'
    case 'retry_ths_concepts':
    case 'retry_ths_concept':
      return '概念重试'
    case 'write_ths_concepts':
      return '写入概念文件'
    case 'company_fundamentals': return '并发同步基本面'
    case 'company_income': return '利润表'
    case 'company_balancesheet': return '资产负债表'
    case 'company_cashflow': return '现金流量表'
    case 'company_fina_indicator': return '财务指标'
    case 'company_fina_mainbz': return '主营业务构成'
    case 'company_forecast': return '业绩预告'
    case 'company_express': return '业绩快报'
    case 'company_dividend': return '分红送股'
    case 'company_top10_holders': return '十大股东'
    case 'company_top10_floatholders': return '十大流通股东'
    case 'company_stk_holdernumber': return '股东人数'
    case 'company_stk_holdertrade': return '股东增减持'
    case 'company_share_float': return '限售股解禁'
    case 'company_daily_basic': return '每日股本'
    case 'company_fundamentals_done':
      return '基本面数据下载结束'
    case 'shareholder_counts_done':
      return '股东人数下载结束'
    case 'download_dragon_tiger':
      return '拉取龙虎榜'
    case 'write_dragon_tiger':
      return '写入龙虎榜库'
    case 'dragon_tiger_done':
      return '龙虎榜下载完成'
    case 'download_five_day_intraday':
      return '拉取并计算指标'
    case 'checkpoint_five_day_intraday':
      return '整理落库'
    case 'five_day_intraday_done':
      return '五日分钟同步完成'
    case 'rebuild_incremental_concept_performance':
      return '维护本轮概念表现'
    case 'rebuild_concept_performance':
      return '维护概念表现'
    case 'stock_download_done':
      return '行情阶段完成'
    case 'panel_indicators':
      return '市场/横截面指标'
    case 'rebuild_cyq_history':
      return '重建筹码历史'
    case 'repair_cyq_history':
      return '修复筹码历史'
    case 'maintain_cyq_incremental':
      return '维护筹码增量'
    case 'repair_concept_most_related':
      return '补算最相关概念'
    case 'delete_stock_data_indicator_columns':
      return '清空指标列'
    case 'rebuild_stock_data_indicator_columns':
      return '补算指标列'
    case 'done_ths_concepts':
      return '概念下载完成'
    case 'done':
      return '下载完成'
    case 'repair_stock_history': return '修复股票历史'
    case 'repair_index_history': return '修复指数历史'
    case 'audit_recheck': return '重新检查修复计划'
    case 'trigger_prepare': return '准备触发数据'
    case 'trigger_compute': return '逐股计算机会触发'
    case 'trigger_write': return '读取断点暂存'
    case 'trigger_commit': return '提交机会触发结果'
    case 'prepare': return '准备相似度数据'
    case 'select-templates': return '筛选历史模板'
    case 'candidate-fingerprints': return '构建历史模板指纹'
    case 'target-fingerprints': return '构建当日股票指纹'
    case 'candidate-index': return '构建候选索引'
    case 'ranking': return '计算相似度排名'
    case 'validate': return '校验相似度结果'
    case 'write': return '提交相似度结果'
    case 'read-result': return '读取相似度结果'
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
    case 'repair-database':
      return [{ key: 'database_repair', label: '针对性修复', phases: [['audit_recheck', 'repair_stock_history', 'repair_index_history', 'rebuild_concept_performance']] }] as ProgressWorkflowStep[]
    case 'score':
      return ['trigger_prepare', 'trigger_compute', 'trigger_write', 'trigger_commit'] as ProgressWorkflowStep[]
    case 'first-download':
      return [
        {
          key: 'stock_download',
          label: '股票行情',
          phases: [
            'prepare_trade_calendar',
            'prepare_stock_list',
            ['download_bars', 'retry_failed', 'write_db'],
            ['rebuild_incremental_concept_performance', 'stock_download_done'],
          ],
        },
        {
          key: 'index_download',
          label: '指数行情',
          phases: [
            'prepare_index_download',
            ['download_index_bars', 'write_index_db', 'index_download_done'],
          ],
        },
        {
          key: 'market_indicators',
          label: '市场指标',
          phases: ['panel_indicators'],
        },
      ] as ProgressWorkflowStep[]
    case 'incremental-download':
      return [
        {
          key: 'stock_incremental',
          label: '股票增量',
          phases: [
            'prepare_trade_calendar',
            'prepare_stock_list',
            'download_pending_trade_dates',
            'validate_pending_trade_dates',
            'calc_incremental_indicators',
            'write_db',
            'recover_failed_stocks',
            ['rebuild_incremental_concept_performance', 'stock_download_done'],
          ],
        },
        {
          key: 'index_incremental',
          label: '指数行情',
          phases: [
            'prepare_index_download',
            ['download_index_bars', 'write_index_db', 'index_download_done'],
          ],
        },
        {
          key: 'market_indicators',
          label: '市场指标',
          phases: ['panel_indicators'],
        },
        {
          key: 'chip_history',
          label: '筹码历史维护',
          phases: [['rebuild_cyq_history', 'repair_cyq_history']],
        },
        {
          key: 'chip_incremental',
          label: '筹码增量维护',
          phases: ['maintain_cyq_incremental'],
        },
      ] as ProgressWorkflowStep[]
    case 'repair-missing-stocks':
      return [
        { key: 'repair_prepare', label: '准备补救', phases: ['prepare_trade_calendar', 'prepare_stock_list'] },
        {
          key: 'stock_repair',
          label: '补全股票行情',
          phases: [['download_bars', 'retry_failed', 'write_db']],
        },
        {
          key: 'market_indicators',
          label: '市场指标',
          phases: ['panel_indicators'],
        },
        'rebuild_concept_performance',
      ] as ProgressWorkflowStep[]
    case 'download-ths-concepts':
      return [
        {
          key: 'concept_download',
          label: '概念同步',
          phases: [['prepare_ths_concepts', 'fetch_ths_concept', 'retry_ths_concepts', 'write_ths_concepts']],
        },
      ] as ProgressWorkflowStep[]
    case 'download-company-fundamentals':
      return ['company_fundamentals'] as ProgressWorkflowStep[]
    case 'download-shareholder-counts':
      return [
        'company_stk_holdernumber',
      ] as ProgressWorkflowStep[]
    case 'download-dragon-tiger':
      return [
        {
          key: 'dragon_tiger_download',
          label: '龙虎榜同步',
          phases: [['download_dragon_tiger', 'write_dragon_tiger']],
        },
      ] as ProgressWorkflowStep[]
    case 'rebuild-concept-performance':
      return ['rebuild_concept_performance'] as ProgressWorkflowStep[]
    case 'download-five-day-intraday':
      return ['download_five_day_intraday', 'checkpoint_five_day_intraday'] as ProgressWorkflowStep[]
    case 'repair-concept-most-related':
      return ['repair_concept_most_related'] as ProgressWorkflowStep[]
    default:
      return null
  }
}

function formatDbRange(range: DataDownloadStatus['sourceDb'] | DataDownloadStatus['conceptPerformanceDb'] | null | undefined) {
  if (!range) {
    return '读取中...'
  }

  if (!range.exists) {
    return `${range.fileName} 不存在`
  }

  if (!range.minTradeDate || !range.maxTradeDate) {
    return `${range.tableName} 已存在，但还没有可用交易日`
  }

  return `${formatTradeDate(range.minTradeDate)} 至 ${formatTradeDate(range.maxTradeDate)}`
}

function formatCompletionDetailTail(details: string[] | null | undefined) {
  const normalized = (details ?? []).map((item) => item.trim()).filter(Boolean)
  return normalized.length > 0 ? `；${normalized.join('；')}` : ''
}

function formatFileRange(
  fileStatus:
    | DataDownloadStatus['tradeCalendar']
    | DataDownloadStatus['stockList']
    | DataDownloadStatus['thsConcepts']
    | null
    | undefined,
) {
  if (!fileStatus) {
    return '读取中...'
  }

  if (!fileStatus.exists) {
    return `${fileStatus.fileName} 不存在`
  }

  if (!fileStatus.minTradeDate && !fileStatus.maxTradeDate) {
    return `${fileStatus.fileName} 已存在`
  }

  if (fileStatus.minTradeDate && fileStatus.maxTradeDate) {
    return `${formatTradeDate(fileStatus.minTradeDate)} 至 ${formatTradeDate(fileStatus.maxTradeDate)}`
  }

  return formatTradeDate(fileStatus.maxTradeDate ?? fileStatus.minTradeDate)
}

function formatMissingStockSummary(status: DataDownloadStatus | null) {
  const repair = status?.missingStockRepair
  if (!repair) {
    return '读取中...'
  }

  if (!repair.ready) {
    return repair.detail
  }

  if (repair.missingCount <= 0) {
    return '无缺失股票'
  }

  return `${repair.missingCount} 只待补全`
}

function formatCyqChenMaintenanceSummary(status: DataDownloadStatus | null) {
  const maintenance = status?.cyqChenMaintenance
  if (!maintenance) {
    return '读取中...'
  }

  if (!maintenance.dbExists) {
    return '未发现新筹码库'
  }

  if (!maintenance.hasData) {
    return '新筹码库暂无数据'
  }

  return maintenance.strategyChanged ? (maintenance.changeLabel || '需全量重建') : '策略一致'
}

function formatDragonTigerSummary(status: DataDownloadStatus | null) {
  const dragonTiger = status?.dragonTigerDb
  if (!dragonTiger) {
    return '读取中...'
  }
  if (!dragonTiger.exists) {
    return 'dragon_tiger.db 不存在'
  }
  if (!dragonTiger.minTradeDate || !dragonTiger.maxTradeDate) {
    return '龙虎榜库已创建，暂无同步日期'
  }
  return `${formatTradeDate(dragonTiger.minTradeDate)} 至 ${formatTradeDate(dragonTiger.maxTradeDate)}`
}

function readDraft(): DataDownloadDraft {
  const fallback: DataDownloadDraft = {
    token: '',
    startDate: '2024-01-01',
    endDate: '',
    useTodayEnd: true,
    threads: 16,
    retryTimes: 3,
    limitCallsPerMin: 190,
    includeTurnover: true,
    fundamentalsRefreshQuarters: 16,
    shareholderStartDate: '2000-01-01',
    shareholderEndDate: '',
    shareholderUseTodayEnd: true,
    dragonTigerEndDate: '',
    dragonTigerUseTodayEnd: true,
    thsConceptRetryEnabled: true,
    thsConceptRetryTimes: 4,
    thsConceptRetryIntervalSecs: 30,
    thsConceptConcurrentEnabled: false,
    thsConceptWorkerThreads: 4,
    syncFiveDayIntraday: false,
    fiveDayWorkersPerSource: 4,
    fiveDayIncludeThs: false,
  }

  const parsed = readJsonStorage<Partial<DataDownloadDraft>>(window.localStorage, DATA_DOWNLOAD_DRAFT_STORAGE_KEY)
  if (!parsed) {
    return fallback
  }

  return {
    token: typeof parsed.token === 'string' ? parsed.token : fallback.token,
    startDate: typeof parsed.startDate === 'string' ? parsed.startDate : fallback.startDate,
    endDate: typeof parsed.endDate === 'string' ? parsed.endDate : fallback.endDate,
    useTodayEnd: typeof parsed.useTodayEnd === 'boolean' ? parsed.useTodayEnd : fallback.useTodayEnd,
    threads: typeof parsed.threads === 'number' && Number.isFinite(parsed.threads) ? parsed.threads : fallback.threads,
    retryTimes:
      typeof parsed.retryTimes === 'number' && Number.isFinite(parsed.retryTimes)
        ? parsed.retryTimes
        : fallback.retryTimes,
    limitCallsPerMin:
      typeof parsed.limitCallsPerMin === 'number' && Number.isFinite(parsed.limitCallsPerMin)
        ? parsed.limitCallsPerMin
        : fallback.limitCallsPerMin,
    includeTurnover:
      typeof parsed.includeTurnover === 'boolean'
        ? parsed.includeTurnover
        : fallback.includeTurnover,
    fundamentalsRefreshQuarters:
      typeof parsed.fundamentalsRefreshQuarters === 'number' &&
      Number.isInteger(parsed.fundamentalsRefreshQuarters) &&
      parsed.fundamentalsRefreshQuarters > 0
        ? parsed.fundamentalsRefreshQuarters
        : fallback.fundamentalsRefreshQuarters,
    shareholderStartDate:
      typeof parsed.shareholderStartDate === 'string'
        ? parsed.shareholderStartDate
        : fallback.shareholderStartDate,
    shareholderEndDate:
      typeof parsed.shareholderEndDate === 'string'
        ? parsed.shareholderEndDate
        : fallback.shareholderEndDate,
    shareholderUseTodayEnd:
      typeof parsed.shareholderUseTodayEnd === 'boolean'
        ? parsed.shareholderUseTodayEnd
        : fallback.shareholderUseTodayEnd,
    dragonTigerEndDate:
      typeof parsed.dragonTigerEndDate === 'string'
        ? parsed.dragonTigerEndDate
        : fallback.dragonTigerEndDate,
    dragonTigerUseTodayEnd:
      typeof parsed.dragonTigerUseTodayEnd === 'boolean'
        ? parsed.dragonTigerUseTodayEnd
        : fallback.dragonTigerUseTodayEnd,
    thsConceptRetryEnabled:
      typeof parsed.thsConceptRetryEnabled === 'boolean'
        ? parsed.thsConceptRetryEnabled
        : fallback.thsConceptRetryEnabled,
    thsConceptRetryTimes:
      typeof parsed.thsConceptRetryTimes === 'number' && Number.isFinite(parsed.thsConceptRetryTimes)
        ? parsed.thsConceptRetryTimes
        : fallback.thsConceptRetryTimes,
    thsConceptRetryIntervalSecs:
      typeof parsed.thsConceptRetryIntervalSecs === 'number' && Number.isFinite(parsed.thsConceptRetryIntervalSecs)
        ? parsed.thsConceptRetryIntervalSecs
        : fallback.thsConceptRetryIntervalSecs,
    thsConceptConcurrentEnabled:
      typeof parsed.thsConceptConcurrentEnabled === 'boolean'
        ? parsed.thsConceptConcurrentEnabled
        : fallback.thsConceptConcurrentEnabled,
    thsConceptWorkerThreads:
      typeof parsed.thsConceptWorkerThreads === 'number' && Number.isFinite(parsed.thsConceptWorkerThreads)
        ? parsed.thsConceptWorkerThreads
        : fallback.thsConceptWorkerThreads,
    syncFiveDayIntraday:
      typeof parsed.syncFiveDayIntraday === 'boolean'
        ? parsed.syncFiveDayIntraday
        : fallback.syncFiveDayIntraday,
    fiveDayWorkersPerSource:
      typeof parsed.fiveDayWorkersPerSource === 'number' &&
      Number.isInteger(parsed.fiveDayWorkersPerSource) &&
      parsed.fiveDayWorkersPerSource >= 1 &&
      parsed.fiveDayWorkersPerSource <= 16
        ? parsed.fiveDayWorkersPerSource
        : fallback.fiveDayWorkersPerSource,
    fiveDayIncludeThs:
      typeof parsed.fiveDayIncludeThs === 'boolean'
        ? parsed.fiveDayIncludeThs
        : fallback.fiveDayIncludeThs,
  }
}

function useIndependentDownload(onComplete: (result: DataDownloadRunResult) => void) {
  const [taskId, setTaskId] = useState<string | null>(null)
  const [progress, setProgress] = useState<DataDownloadProgress | null>(null)
  const [percent, setPercent] = useState<number | null>(null)
  const [notice, setNotice] = useState('')
  const [error, setError] = useState('')
  const activeId = useRef('')
  const unlisten = useRef<(() => void) | null>(null)
  const control = useTaskControl(taskId)
  const timing = useProgressTiming(Boolean(taskId), progress, getProgressWorkflow)
  const shownPercent = useAnimatedProgressPercent(Boolean(taskId), percent)

  useEffect(() => () => { unlisten.current?.() }, [])

  async function run(
    executor: (downloadId: string) => Promise<DataDownloadRunResult>,
    rethrowOnError = false,
  ): Promise<DataDownloadRunResult | null> {
    if (activeId.current) return null
    const id = `download-${Date.now()}-${Math.random().toString(36).slice(2, 8)}`
    activeId.current = id
    setTaskId(id)
    setProgress(null)
    setPercent(null)
    setNotice('')
    setError('')
    try {
      unlisten.current = await listenDataDownloadProgress(id, (next) => {
        if (activeId.current !== id) return
        setProgress((previous) => previous && (
          next.elapsedMs < previous.elapsedMs ||
          (next.phase === previous.phase && next.total === previous.total && next.finished < previous.finished)
        ) ? previous : next)
        setPercent((previous) => {
          const nextPercent = calcProgressPercent(next, getProgressWorkflow, ['company_fundamentals_done', 'shareholder_counts_done', 'five_day_intraday_done'])
          return nextPercent === null ? previous : Math.max(previous ?? 0, nextPercent)
        })
      })
      const result = await executor(id)
      onComplete(result)
      setNotice(`${result.actionLabel}结束，用时 ${formatElapsedMs(result.elapsedMs)}；成功 ${result.summary.successCount} 只，写入 ${result.summary.savedRows} 行，失败 ${result.summary.failedCount} 只${formatCompletionDetailTail(result.completionDetails)}。`)
      if (result.summary.failedCount > 0) setError(result.summary.failedItems.slice(0, 5).join('；'))
      return result
    } catch (error) {
      if (String(error).startsWith('任务已停止')) setNotice(String(error))
      else setError(`执行下载失败: ${String(error)}`)
      if (rethrowOnError) throw error
      return null
    } finally {
      unlisten.current?.()
      unlisten.current = null
      activeId.current = ''
      setTaskId(null)
    }
  }

  return { running: Boolean(taskId), progress, percent, shownPercent, timing, control, notice, error, setError, run }
}

function IndependentDownloadProgress({ task, label }: {
  task: ReturnType<typeof useIndependentDownload>
  label: string
}) {
  const step = getPhaseStep(task.progress?.action, task.progress?.phase, getProgressWorkflow)
  return <>
    {task.running ? <DataTaskProgress
      onCancel={() => void task.control.stop()}
      cancelDisabled={task.control.disabled}
      phaseLabel={getProgressTaskLabel(task.progress?.action, task.progress?.phase, getProgressWorkflow, formatPhaseLabel)}
      phaseStepPillText={step ? ` · ${step.current}/${step.total}` : ''}
      phaseStepStatText={step ? ` ${step.current}/${step.total}` : ''}
      actionLabel={task.progress?.actionLabel ?? label}
      progressPercent={task.percent}
      progressSegments={getProgressSegments(task.progress?.action, task.progress?.phase, getProgressWorkflow, ['company_fundamentals_done', 'shareholder_counts_done', 'five_day_intraday_done'], formatPhaseLabel)}
      sourceStatuses={task.progress?.sourceStatuses}
      elapsedText={formatElapsedMs(task.timing.elapsedMs)}
      shownProgressPercent={task.shownPercent}
      progressCounterText={getProgressCounterText(task.progress, formatPhaseLabel)}
      estimatedRemainingText={formatProgressEstimate(task.timing.estimatedRemainingMs)}
      estimatedTotalText={formatProgressEstimate(task.timing.estimatedTotalMs)}
      message={task.control.message || task.progress?.message}
      fallbackMessage={`正在准备${label}。`}
    /> : null}
    {task.notice ? <div className="data-download-notice">{task.notice}</div> : null}
    {task.error ? <div className="data-download-error">{task.error}</div> : null}
  </>
}

export type FiveDayWorkflowProgress = {
  running: boolean
  percent: number | null
  finished: number
  total: number
  message: string
  error: string
}

type DataDownloadPageProps = {
  mergedMode?: boolean
  onMainTaskComplete?: () => void
  sharedToken?: string
  onSharedTokenChange?: (token: string) => void
  hideSharedTokenSection?: boolean
  syncFiveDayIntraday?: boolean
  onSyncFiveDayIntradayChange?: (checked: boolean) => void
  onFiveDayProgressChange?: (state: FiveDayWorkflowProgress) => void
}

export type DailyDownloadOutcome = {
  completed: boolean
  latestTradeDate: string | null
  chipStrategySkipped: boolean
}

export type DataDownloadPageHandle = {
  runDailyIncrementalUpdate: (taskGroup?: string) => Promise<DailyDownloadOutcome>
  runFiveDayIntradayForWorkflow: () => Promise<boolean>
  stopFiveDayIntraday: () => Promise<void>
}

const DataDownloadPage = forwardRef<DataDownloadPageHandle, DataDownloadPageProps>(function DataDownloadPage(
  {
    mergedMode = false,
    onMainTaskComplete,
    sharedToken,
    onSharedTokenChange,
    hideSharedTokenSection = false,
    syncFiveDayIntraday: sharedSyncFiveDayIntraday,
    onSyncFiveDayIntradayChange,
    onFiveDayProgressChange,
  },
  ref,
) {
  const draft = useMemo(() => readDraft(), [])
  const [status, setStatus] = useState<DataDownloadStatus | null>(null)
  const [auditReport, setAuditReport] = useState<DatabaseCheckReport | null>(null)
  const [auditError, setAuditError] = useState('')
  const [auditRepairConfirm, setAuditRepairConfirm] = useState<DatabaseIssue[] | null>(null)
  const [busyAction, setBusyAction] = useState<BusyAction>('loading')
  const [localToken, setLocalToken] = useState(draft.token)
  const [startDateInput, setStartDateInput] = useState(draft.startDate)
  const [endDateInput, setEndDateInput] = useState(draft.endDate)
  const [useTodayEnd, setUseTodayEnd] = useState(draft.useTodayEnd)
  const [threads, setThreads] = useState(String(draft.threads))
  const [retryTimes, setRetryTimes] = useState(String(draft.retryTimes))
  const [limitCallsPerMin, setLimitCallsPerMin] = useState(String(draft.limitCallsPerMin))
  const [includeTurnover, setIncludeTurnover] = useState(draft.includeTurnover)
  const [fundamentalsRefreshQuarters, setFundamentalsRefreshQuarters] = useState(
    String(draft.fundamentalsRefreshQuarters),
  )
  const [shareholderStartDate, setShareholderStartDate] = useState(draft.shareholderStartDate)
  const [shareholderEndDate, setShareholderEndDate] = useState(draft.shareholderEndDate)
  const [shareholderUseTodayEnd, setShareholderUseTodayEnd] = useState(draft.shareholderUseTodayEnd)
  const [dragonTigerStartDate, setDragonTigerStartDate] = useState('2024-01-01')
  const [dragonTigerEndDate, setDragonTigerEndDate] = useState(draft.dragonTigerEndDate)
  const [dragonTigerUseTodayEnd, setDragonTigerUseTodayEnd] = useState(draft.dragonTigerUseTodayEnd)
  const [thsConceptRetryEnabled, setThsConceptRetryEnabled] = useState(draft.thsConceptRetryEnabled)
  const [thsConceptRetryTimes, setThsConceptRetryTimes] = useState(String(draft.thsConceptRetryTimes))
  const [thsConceptRetryIntervalSecs, setThsConceptRetryIntervalSecs] = useState(String(draft.thsConceptRetryIntervalSecs))
  const [thsConceptConcurrentEnabled, setThsConceptConcurrentEnabled] = useState(draft.thsConceptConcurrentEnabled)
  const [thsConceptWorkerThreads, setThsConceptWorkerThreads] = useState(String(draft.thsConceptWorkerThreads))
  const [localSyncFiveDayIntraday, setLocalSyncFiveDayIntraday] = useState(draft.syncFiveDayIntraday)
  const [fiveDayWorkersPerSource, setFiveDayWorkersPerSource] = useState(String(draft.fiveDayWorkersPerSource))
  const [fiveDayIncludeThs, setFiveDayIncludeThs] = useState(draft.fiveDayIncludeThs)
  const [notice, setNotice] = useState('')
  const [error, setError] = useState('')
  const [staleStockListConfirmMessage, setStaleStockListConfirmMessage] = useState('')
  const [cyqChenStrategyConfirm, setCyqChenStrategyConfirm] = useState<{
    allowStaleStockList: boolean
    title: string
    message: string
  } | null>(null)
  const [progress, setProgress] = useState<DataDownloadProgress | null>(null)
  const [progressPercent, setProgressPercent] = useState<number | null>(null)
  const [activeTaskSection, setActiveTaskSection] = useState<TaskSection | null>(null)
  const [feedbackSection, setFeedbackSection] = useState<TaskSection>('main')
  const activeDownloadIdRef = useRef('')
  const [taskId, setTaskId] = useState<string | null>(null)
  const taskGroupRef = useRef<string | undefined>(undefined)
  const taskControl = useTaskControl(taskId)
  const progressUnlistenRef = useRef<null | (() => void)>(null)
  const busyActionRef = useRef(busyAction)
  busyActionRef.current = busyAction
  const token = sharedToken ?? localToken
  const syncFiveDayIntraday = sharedSyncFiveDayIntraday ?? localSyncFiveDayIntraday

  function setToken(nextToken: string) {
    setLocalToken(nextToken)
    onSharedTokenChange?.(nextToken)
  }

  function setSyncFiveDayIntraday(checked: boolean) {
    setLocalSyncFiveDayIntraday(checked)
    onSyncFiveDayIntradayChange?.(checked)
  }

  const fundamentalsTask = useIndependentDownload((result) => {
    setStatus((current) => current ? { ...current, fundamentalsDb: result.status.fundamentalsDb } : result.status)
  })
  const shareholderTask = useIndependentDownload((result) => {
    setStatus((current) => current ? { ...current, shareholderCountsDb: result.status.shareholderCountsDb } : result.status)
  })
  const fiveDayIntradayTask = useIndependentDownload((result) => {
    setStatus((current) => current ? { ...current, fiveDayIntradayDb: result.status.fiveDayIntradayDb } : result.status)
  })

  useEffect(() => {
    onFiveDayProgressChange?.({
      running: fiveDayIntradayTask.running,
      percent: fiveDayIntradayTask.percent,
      finished: fiveDayIntradayTask.progress?.finished ?? 0,
      total: fiveDayIntradayTask.progress?.total ?? 0,
      message: fiveDayIntradayTask.progress?.message ?? '',
      error: fiveDayIntradayTask.error,
    })
  }, [
    onFiveDayProgressChange,
    fiveDayIntradayTask.running,
    fiveDayIntradayTask.percent,
    fiveDayIntradayTask.progress?.finished,
    fiveDayIntradayTask.progress?.total,
    fiveDayIntradayTask.progress?.message,
    fiveDayIntradayTask.error,
  ])

  const sourcePath = status?.sourcePath?.trim() ?? ''
  const isBusy = busyAction !== 'idle'
  const isFirstDownload = status?.plannedAction === 'first-download'
  const latestDbTradeDate = formatTradeDate(status?.sourceDb.maxTradeDate)
  const progressTiming = useProgressTiming(busyAction === 'running', progress, getProgressWorkflow)
  const resolvedIncrementalStartDate =
    status?.sourceDb.minTradeDate || status?.missingStockRepair.suggestedStartDate || ''
  const shownProgressPercent = useAnimatedProgressPercent(busyAction === 'running', progressPercent)
  const phaseStep = getPhaseStep(progress?.action, progress?.phase, getProgressWorkflow)
  const phaseLabel = getProgressTaskLabel(
    progress?.action,
    progress?.phase,
    getProgressWorkflow,
    formatPhaseLabel,
  )
  const progressCounterText = getProgressCounterText(progress, formatPhaseLabel)
  const progressSegments = getProgressSegments(
    progress?.action,
    progress?.phase,
    getProgressWorkflow,
    ['done', 'done_ths_concepts', 'dragon_tiger_done', 'company_fundamentals_done', 'shareholder_counts_done', 'five_day_intraday_done'],
    formatPhaseLabel,
  )
  const missingStockRepair = status?.missingStockRepair ?? null
  const fundamentalsReportRange = useMemo(() => {
    const quarters = Number(fundamentalsRefreshQuarters)
    if (!Number.isSafeInteger(quarters) || quarters < 1) return null
    const today = new Date()
    const start = new Date(today.getFullYear(), Math.floor(today.getMonth() / 3) * 3 - quarters * 3, 1)
    const end = new Date(today.getFullYear(), Math.floor(today.getMonth() / 3) * 3, 0)
    if (!Number.isFinite(start.getTime()) || start.getFullYear() < 1) return null
    return {
      startDate: `${String(start.getFullYear()).padStart(4, '0')}-${String(start.getMonth() + 1).padStart(2, '0')}-01`,
      endDate: `${end.getFullYear()}-${String(end.getMonth() + 1).padStart(2, '0')}-${String(end.getDate()).padStart(2, '0')}`,
    }
  }, [fundamentalsRefreshQuarters])
  const isFirstFundamentalsDownload = !status?.fundamentalsDb?.completedWindows
  const isFirstShareholderDownload = !status?.shareholderCountsDb?.completedWindows
  const showMainProgress = busyAction === 'running' && activeTaskSection === 'main'
  const showDragonTigerProgress = busyAction === 'running' && activeTaskSection === 'dragonTiger'
  const showConceptProgress = busyAction === 'running' && activeTaskSection === 'concept'
  const showMainNotice = Boolean(notice) && feedbackSection === 'main'
  const showDragonTigerNotice = Boolean(notice) && feedbackSection === 'dragonTiger'
  const showConceptNotice = Boolean(notice) && feedbackSection === 'concept'
  const showMainError = Boolean(error) && feedbackSection === 'main'
  const showDragonTigerError = Boolean(error) && feedbackSection === 'dragonTiger'
  const showConceptError = Boolean(error) && feedbackSection === 'concept'

  useEffect(() => {
    if (busyAction !== 'running') {
      setActiveTaskSection(null)
    }
  }, [busyAction])

  useEffect(() => {
    writeJsonStorage(window.localStorage, DATA_DOWNLOAD_DRAFT_STORAGE_KEY, {
      token,
      startDate: startDateInput,
      endDate: endDateInput,
      useTodayEnd,
      threads: Number(threads),
      retryTimes: Number(retryTimes),
      limitCallsPerMin: Number(limitCallsPerMin),
      includeTurnover,
      fundamentalsRefreshQuarters: Number(fundamentalsRefreshQuarters),
      shareholderStartDate,
      shareholderEndDate,
      shareholderUseTodayEnd,
      dragonTigerEndDate,
      dragonTigerUseTodayEnd,
      thsConceptRetryEnabled,
      thsConceptRetryTimes: Number(thsConceptRetryTimes),
      thsConceptRetryIntervalSecs: Number(thsConceptRetryIntervalSecs),
      thsConceptConcurrentEnabled,
      thsConceptWorkerThreads: Number(thsConceptWorkerThreads),
      syncFiveDayIntraday,
      fiveDayWorkersPerSource: Number(fiveDayWorkersPerSource),
      fiveDayIncludeThs,
    })
  }, [
    endDateInput,
    fundamentalsRefreshQuarters,
    shareholderStartDate,
    shareholderEndDate,
    shareholderUseTodayEnd,
    dragonTigerEndDate,
    dragonTigerUseTodayEnd,
    includeTurnover,
    limitCallsPerMin,
    retryTimes,
    startDateInput,
    thsConceptRetryEnabled,
    thsConceptRetryIntervalSecs,
    thsConceptRetryTimes,
    thsConceptConcurrentEnabled,
    thsConceptWorkerThreads,
    syncFiveDayIntraday,
    fiveDayWorkersPerSource,
    fiveDayIncludeThs,
    threads,
    token,
    useTodayEnd,
  ])

  async function loadStatus() {
    setBusyAction('loading')
    setFeedbackSection('main')
    setError('')

    try {
      const { downloadStatus: nextStatus } = await getDownloadComputeOverview()
      setStatus(nextStatus)
      setDragonTigerStartDate(formatTradeDate(nextStatus.dragonTigerDb.maxTradeDate) === '--'
        ? '2024-01-01'
        : formatTradeDate(nextStatus.dragonTigerDb.maxTradeDate))
    } catch (loadError) {
      setNotice('')
      setError(`读取下载状态失败: ${String(loadError)}`)
    } finally {
      setBusyAction('idle')
    }
  }


  useEffect(() => {
    void loadStatus()
  }, [])

  useEffect(() => {
    return () => {
      progressUnlistenRef.current?.()
    }
  }, [])

  async function runDataTask(
    section: TaskSection,
    executor: (downloadId: string, taskGroup?: string) => Promise<DataDownloadRunResult>,
  ) {
    setBusyAction('running')
    busyActionRef.current = 'running'
    setAuditReport(null)
    setActiveTaskSection(section)
    setFeedbackSection(section)
    setError('')
    setNotice('')
    setStaleStockListConfirmMessage('')
    setCyqChenStrategyConfirm(null)
    setProgress(null)
    setProgressPercent(null)

    const downloadId = `download-${Date.now()}-${Math.random().toString(36).slice(2, 8)}`
    activeDownloadIdRef.current = downloadId
    setTaskId(downloadId)
    progressUnlistenRef.current?.()
    progressUnlistenRef.current = await listenDataDownloadProgress(downloadId, (nextProgress) => {
      if (activeDownloadIdRef.current !== downloadId) {
        return
      }
      const nextPercent = calcProgressPercent(nextProgress, getProgressWorkflow, [
        'done',
        'done_ths_concepts',
        'dragon_tiger_done',
        'company_fundamentals_done',
        'shareholder_counts_done',
      ])
      // 重试准备、并行回调和未知总量不能把已确认的总进度倒退。
      setProgressPercent((previous) =>
        nextPercent === null ? previous : Math.max(previous ?? 0, nextPercent),
      )
      setProgress((prev) => {
        if (
          prev &&
          (nextProgress.elapsedMs < prev.elapsedMs ||
            (prev.phase === nextProgress.phase && prev.total === nextProgress.total &&
              nextProgress.finished < prev.finished))
        ) {
          return prev
        }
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

    try {
      const result = await executor(downloadId, taskGroupRef.current)
      setStatus(result.status)
      if (section === 'dragonTiger' && result.status.dragonTigerDb.maxTradeDate) {
        setDragonTigerStartDate(formatTradeDate(result.status.dragonTigerDb.maxTradeDate))
      }
      if (section === 'main') {
        onMainTaskComplete?.()
      }

      if (
        result.action === 'rebuild-concept-performance' ||
        result.action === 'repair-concept-most-related'
      ) {
        setNotice(
          `${result.actionLabel}完成，用时 ${formatElapsedMs(result.elapsedMs)}；写入 ${result.summary.savedRows} 行${formatCompletionDetailTail(result.completionDetails)}。`,
        )
      } else if (result.action === 'repair-database') {
        setNotice(`${result.actionLabel}完成，用时 ${formatElapsedMs(result.elapsedMs)}${formatCompletionDetailTail(result.completionDetails)}。`)
      } else if (result.action === 'delete-stock-data-indicator-columns') {
        setNotice(
          `${result.actionLabel}完成，用时 ${formatElapsedMs(result.elapsedMs)}；清空 ${result.summary.successCount} 列，基础行情列已保留${formatCompletionDetailTail(result.completionDetails)}。`,
        )
      } else if (result.action === 'rebuild-stock-data-indicator-columns') {
        setNotice(
          `${result.actionLabel}完成，用时 ${formatElapsedMs(result.elapsedMs)}；补算 ${result.summary.successCount} 组，回写 ${result.summary.savedRows} 行${formatCompletionDetailTail(result.completionDetails)}。`,
        )
      } else if (result.action === 'download-dragon-tiger') {
        setNotice(
          `${result.actionLabel}完成，用时 ${formatElapsedMs(result.elapsedMs)}；同步 ${result.summary.successCount} 个交易日，写入 ${result.summary.savedRows} 行${formatCompletionDetailTail(result.completionDetails)}。`,
        )
      } else {
        const failedDetail =
          result.summary.failedCount > 0
            ? `失败 ${result.summary.failedCount} 只，前几项: ${result.summary.failedItems.slice(0, 3).join('；')}`
            : ''
        const detailTail = formatCompletionDetailTail([...result.completionDetails, failedDetail].filter(Boolean))
        setNotice(
          `${result.actionLabel}完成，用时 ${formatElapsedMs(result.elapsedMs)}；成功 ${result.summary.successCount} 只，写入 ${result.summary.savedRows} 行${detailTail}。`,
        )
      }
      return result
    } catch (runError) {
      const staleStockListMessage = section === 'main' ? parseStaleStockListConfirmMessage(runError) : null
      if (staleStockListMessage) {
        setNotice('')
        setError('')
        setStaleStockListConfirmMessage(staleStockListMessage)
        return null
      }

      setNotice('')
      if (String(runError).startsWith('任务已停止')) setNotice(String(runError))
      else setError(`执行下载失败: ${String(runError)}`)
      try {
        setStatus(await getDataDownloadStatus(sourcePath))
      } catch (statusError) {
        console.warn('下载失败后刷新待补全状态失败', statusError)
      }
      if (taskGroupRef.current) throw runError
      return null
    } finally {
      progressUnlistenRef.current?.()
      progressUnlistenRef.current = null
      activeDownloadIdRef.current = ''
      setTaskId(null)
      setBusyAction('idle')
    }
  }

  async function onRunDownload(
    allowStaleStockList = false,
    allowCyqChenStrategyRebuild?: boolean,
    skipCyqChenStrategyConfirm = false,
  ) {
    if (!sourcePath) {
      setFeedbackSection('main')
      setError('当前数据目录为空，请先到数据管理页确认目录。')
      return
    }

    if (!token.trim()) {
      setFeedbackSection('main')
      setError('请先填写 Tushare Token。')
      return
    }

    const startDate = isFirstDownload
      ? inputDateToCompact(startDateInput)
      : resolvedIncrementalStartDate
    if (!startDate) {
      setFeedbackSection('main')
      setError(isFirstDownload ? '请先填写开始日期。' : '请先提供增量补救起点。')
      return
    }

    const endDate = isFirstDownload
      ? (useTodayEnd ? 'today' : inputDateToCompact(endDateInput))
      : 'today'
    if (isFirstDownload && !endDate) {
      setFeedbackSection('main')
      setError('请先填写结束日期，或勾选自动到当前交易日。')
      return
    }

    if (endDate !== 'today' && startDate > endDate) {
      setFeedbackSection('main')
      setError('开始日期不能晚于结束日期。')
      return
    }

    const chipModel = readStoredDetailCyqModel()
    if (
      status?.plannedAction === 'incremental-download' &&
      chipModel === 'chen' &&
      status.cyqChenMaintenance.strategyChanged &&
      allowCyqChenStrategyRebuild === undefined &&
      !skipCyqChenStrategyConfirm
    ) {
      setFeedbackSection('main')
      setError('')
      setNotice('')
      setCyqChenStrategyConfirm({
        allowStaleStockList,
        title: status.cyqChenMaintenance.changeLabel || '新筹码库需要重建',
        message:
          `${status.cyqChenMaintenance.detail}\n\n` +
          '继续后会在本轮下载完成前重建整个新筹码库；选择跳过则本轮只下载行情，不维护新筹码库。',
      })
      return
    }

    const shouldRunFiveDayConcurrently =
      !isFirstDownload && syncFiveDayIntraday && !taskGroupRef.current
    const fiveDayPromise = shouldRunFiveDayConcurrently
      ? onRunFiveDayIntradayDownload()
      : null

    const result = await runDataTask('main', (downloadId, taskGroup) =>
      runDataDownload({
        downloadId,
        taskGroup,
        sourcePath,
        token: token.trim(),
        startDate,
        endDate,
        threads: Math.max(1, Number(threads) || 1),
        retryTimes: Math.max(0, Number(retryTimes) || 0),
        limitCallsPerMin: Math.max(1, Number(limitCallsPerMin) || 1),
        includeTurnover,
        allowStaleStockList,
        allowCyqChenStrategyRebuild: allowCyqChenStrategyRebuild ?? false,
        chipModel,
      }),
    )

    if (fiveDayPromise) {
      await fiveDayPromise
    }

    return result
  }

  useImperativeHandle(ref, () => ({
    async runDailyIncrementalUpdate(taskGroup) {
      if (busyActionRef.current !== 'idle') {
        throw new Error('下载页当前有任务正在执行。')
      }
      if (status?.plannedAction !== 'incremental-download') {
        throw new Error('每日工作流仅适用于已有行情库的增量更新；请先完成首次下载。')
      }

      const chipStrategySkipped =
        readStoredDetailCyqModel() === 'chen' && status.cyqChenMaintenance.strategyChanged
      taskGroupRef.current = taskGroup
      try {
        const result = await onRunDownload(false, false, true)
        return {
          completed: Boolean(
            result &&
            result.summary.failedCount === 0 &&
            result.status.missingStockRepair.missingCount === 0,
          ),
          latestTradeDate: result?.status.sourceDb.maxTradeDate ?? null,
          chipStrategySkipped,
        }
      } finally {
        taskGroupRef.current = undefined
      }
    },
    async runFiveDayIntradayForWorkflow() {
      const result = await onRunFiveDayIntradayDownload(true)
      return Boolean(result && result.summary.successCount > 0)
    },
    async stopFiveDayIntraday() {
      if (fiveDayIntradayTask.running) {
        await fiveDayIntradayTask.control.stop()
      }
    },
  }))

  async function onCheckDatabases() {
    if (!sourcePath || busyActionRef.current !== 'idle') return
    busyActionRef.current = 'checking'
    setBusyAction('checking')
    setAuditError('')
    setAuditReport(null)
    try {
      setAuditReport(await checkDatabases(sourcePath))
    } catch (checkError) {
      setAuditError(`数据库检查失败：${String(checkError)}`)
    } finally {
      busyActionRef.current = 'idle'
      setBusyAction('idle')
    }
  }

  async function onRepairDatabaseIssues(issues: DatabaseIssue[]) {
    setAuditRepairConfirm(null)
    if (busyActionRef.current !== 'idle' || !issues.length) return
    const action = issues[0].repairAction
    if (['stock', 'index'].includes(action ?? '') && !token.trim()) {
      setAuditError('请先填写上方共用的 Tushare Token。')
      return
    }
    await runDataTask('main', async (downloadId, taskGroup) => {
      return repairDatabaseIssues(downloadId, {
        sourcePath, issueIds: issues.map((issue) => issue.id), token: token.trim(),
        threads: Math.max(1, Number(threads) || 1), retryTimes: Math.max(0, Number(retryTimes) || 0),
        limitCallsPerMin: Math.max(1, Number(limitCallsPerMin) || 1), includeTurnover,
      }, taskGroup)
    })
    busyActionRef.current = 'idle'
    await onCheckDatabases()
  }

  async function onRunMissingStockRepair() {
    if (!sourcePath) {
      setFeedbackSection('main')
      setError('当前数据目录为空，请先到数据管理页确认目录。')
      return
    }
    if (!token.trim()) {
      setFeedbackSection('main')
      setError('请先填写 Tushare Token。')
      return
    }
    if (!missingStockRepair?.ready) {
      setFeedbackSection('main')
      setError(missingStockRepair?.detail ?? '当前缺失股票补全不可执行。')
      return
    }
    if ((missingStockRepair?.missingCount ?? 0) <= 0) {
      setFeedbackSection('main')
      setError('当前没有需要补全的缺失股票。')
      return
    }

    await runDataTask('main', (downloadId, taskGroup) =>
      runMissingStockRepair({
        downloadId,
        taskGroup,
        sourcePath,
        token: token.trim(),
        threads: Math.max(1, Number(threads) || 1),
        retryTimes: Math.max(0, Number(retryTimes) || 0),
        limitCallsPerMin: Math.max(1, Number(limitCallsPerMin) || 1),
        includeTurnover,
      }),
    )
  }

  async function onRunThsConceptDownload() {
    if (!sourcePath) {
      setFeedbackSection('concept')
      setError('当前数据目录为空，请先到数据管理页确认目录。')
      return
    }

    await runDataTask('concept', (downloadId, taskGroup) =>
      runThsConceptDownload({
        downloadId,
        taskGroup,
        sourcePath,
        retryEnabled: thsConceptRetryEnabled,
        retryTimes: Math.max(0, Number(thsConceptRetryTimes) || 0),
        retryIntervalSecs: Math.max(0, Number(thsConceptRetryIntervalSecs) || 0),
        concurrentEnabled: thsConceptConcurrentEnabled,
        workerThreads: Math.max(1, Number(thsConceptWorkerThreads) || 1),
      }),
    )
  }

  async function onRunFundamentalsDownload() {
    if (!sourcePath || !token.trim()) {
      fundamentalsTask.setError('请确认数据目录，并在通用参数中填写 Tushare Token。')
      return
    }
    const refreshQuarters = Number(fundamentalsRefreshQuarters)
    if (!Number.isInteger(refreshQuarters) || refreshQuarters < 1) {
      fundamentalsTask.setError('基本面数据下载季度数必须是正整数。')
      return
    }
    await fundamentalsTask.run((downloadId) => runCompanyFundamentalsDownload({
      downloadId, sourcePath, token: token.trim(),
      startDate: fundamentalsReportRange?.startDate.replaceAll('-', '') ?? '20240101',
      endDate: 'today',
      threads: Math.max(1, Number(threads) || 1),
      retryTimes: Math.max(0, Number(retryTimes) || 0),
      limitCallsPerMin: Math.max(1, Number(limitCallsPerMin) || 1),
      refreshQuarters,
    }))
  }

  async function onRunShareholderDownload() {
    if (!sourcePath || !token.trim()) {
      shareholderTask.setError('请确认数据目录，并在通用参数中填写 Tushare Token。')
      return
    }
    if (!shareholderStartDate || (!shareholderUseTodayEnd && !shareholderEndDate)) {
      shareholderTask.setError('请填写股东人数数据的开始和结束日期。')
      return
    }
    await shareholderTask.run((downloadId) => runShareholderCountDownload({
      downloadId, sourcePath, token: token.trim(),
      startDate: inputDateToCompact(shareholderStartDate),
      endDate: shareholderUseTodayEnd ? 'today' : inputDateToCompact(shareholderEndDate),
      threads: Math.max(1, Number(threads) || 1),
      retryTimes: Math.max(0, Number(retryTimes) || 0),
      limitCallsPerMin: Math.max(1, Number(limitCallsPerMin) || 1),
    }))
  }

  async function onRunFiveDayIntradayDownload(rethrowOnError = false) {
    if (!sourcePath) {
      fiveDayIntradayTask.setError('当前数据目录为空，请先到数据管理页确认目录。')
      return null
    }
    const workers = Number(fiveDayWorkersPerSource.trim())
    if (!Number.isInteger(workers) || workers < 1 || workers > 16) {
      fiveDayIntradayTask.setError('每源并发数须为 1 到 16 之间的整数。')
      return null
    }
    return fiveDayIntradayTask.run(
      (downloadId) =>
        runFiveDayIntradayDownload({
          downloadId,
          sourcePath,
          workersPerSource: workers,
          includeTonghuashun: fiveDayIncludeThs,
        }),
      rethrowOnError,
    )
  }

  async function onRunDragonTigerDownload() {
    if (!sourcePath) {
      setFeedbackSection('dragonTiger')
      setError('当前数据目录为空，请先到数据管理页确认目录。')
      return
    }
    if (!token.trim()) {
      setFeedbackSection('dragonTiger')
      setError('请先在通用参数中填写 Tushare Token。')
      return
    }

    const startDate = inputDateToCompact(dragonTigerStartDate)
    const endDate = dragonTigerUseTodayEnd ? 'today' : inputDateToCompact(dragonTigerEndDate)
    if (!startDate) {
      setFeedbackSection('dragonTiger')
      setError('请填写龙虎榜下载开始日期。')
      return
    }
    if (!endDate) {
      setFeedbackSection('dragonTiger')
      setError('请填写龙虎榜下载结束日期，或勾选自动到当前交易日。')
      return
    }
    if (endDate !== 'today' && startDate > endDate) {
      setFeedbackSection('dragonTiger')
      setError('龙虎榜下载开始日期不能晚于结束日期。')
      return
    }

    await runDataTask('dragonTiger', (downloadId, taskGroup) =>
      runDragonTigerDownload({
        downloadId,
        taskGroup,
        sourcePath,
        token: token.trim(),
        startDate,
        endDate,
        retryTimes: Math.max(0, Number(retryTimes) || 0),
        limitCallsPerMin: Math.max(1, Number(limitCallsPerMin) || 1),
      }),
    )
  }

  const [selectedConceptSource, setSelectedConceptSource] = useState<ConceptSourceKey>('cls')
  const [multiConceptSyncing, setMultiConceptSyncing] = useState(false)

  async function onRunConceptMostRelatedRepair() {
    if (!sourcePath) {
      setFeedbackSection('concept')
      setError('当前数据目录为空，请先到数据管理页确认目录。')
      return
    }

    await runDataTask('concept', (downloadId, taskGroup) =>
      runConceptMostRelatedRepair({
        downloadId,
        taskGroup,
        sourcePath,
      }),
    )
  }

  async function onRunMultiSourceConceptSync(source: ConceptSourceKey) {
    if (!sourcePath) {
      setFeedbackSection('concept')
      setError('当前数据目录为空，请先到数据管理页确认目录。')
      return
    }
    const labelMap: Record<ConceptSourceKey, string> = {
      ths: '同花顺',
      cls: '财联社',
      eastmoney: '东方财富',
    }
    setFeedbackSection('concept')
    setError('')
    setNotice('')
    setMultiConceptSyncing(true)
    try {
      const summary = await runMultiSourceConceptSync(sourcePath, source)
      const platePart =
        summary.plates_total > 0
          ? `，板块 ${summary.plates_total} 个（失败 ${summary.plates_failed} 个）`
          : ''
      setNotice(
        `${labelMap[source]}概念同步完成（写入 stock_concepts_multi.csv）：有效 ${summary.non_empty_rows} 只、跳过空白 ${summary.skipped_empty_count} 只（基准股票 ${summary.stock_list_total} 只）${platePart}，CSV 当前共 ${summary.total_csv_rows} 行。`,
      )
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err))
    } finally {
      setMultiConceptSyncing(false)
    }
  }

  return (
    <div className={mergedMode ? 'data-download-page is-merged-mode' : 'data-download-page'}>
      {!hideSharedTokenSection ? <section className="data-download-card data-download-shared-params">
        <div className="data-download-shared-params-copy">
          <span className="data-download-shared-params-label">公共参数</span>
          <div>
            <h2>下载任务 Token</h2>
            <p>行情、基本面、股东人数和龙虎榜下载共用；概念下载不需要 Token。</p>
          </div>
        </div>

        <label className="data-download-field data-download-shared-token">
          <span>Tushare Token</span>
          <input
            type="password"
            value={token}
            onChange={(event) => setToken(event.target.value)}
            placeholder="输入后缓存在当前浏览器 localStorage"
          />
        </label>
      </section> : null}

      <section className="data-download-card">
        <div className="data-download-head">
          <div>
            <h2>{mergedMode ? '行情数据下载' : '数据下载'}</h2>
            <p>
              下载或增量更新行情数据；可同时启动基本面和股东人数下载，各任务独立显示进度、支持单独停止。
            </p>
          </div>

          <div className="data-download-head-actions">
            {(missingStockRepair?.missingCount ?? 0) > 0 ? (
              <button
                className="data-download-secondary-btn"
                type="button"
                onClick={() => void onRunMissingStockRepair()}
                disabled={isBusy || !missingStockRepair?.ready}
                title={missingStockRepair?.detail || undefined}
              >
                {`缺失股票补全 (${missingStockRepair?.missingCount})`}
              </button>
            ) : null}
            <button
              className="data-download-secondary-btn"
              type="button"
              onClick={() => void loadStatus()}
              disabled={isBusy}
            >
              {busyAction === 'loading' ? '刷新中...' : '刷新状态'}
            </button>
          </div>
        </div>

        <div className="data-download-top-grid">
          <div className="data-download-action-card data-download-action-card-hero">
            <div className="data-download-action-head">
              <div>
                <span>即将执行</span>
                <strong>{status?.plannedActionLabel ?? '读取中...'}</strong>
              </div>
              <span className={isFirstDownload ? 'data-download-mode-pill' : 'data-download-mode-pill is-incremental'}>
                {isFirstDownload ? '首次模式' : '增量模式'}
              </span>
            </div>
            <p>{status?.plannedActionDetail ?? '正在读取当前原始库状态...'}</p>

            {!mergedMode ? (
              isFirstDownload ? (
                <div className="data-download-hero-metrics">
                  <div className="data-download-hero-metric">
                    <span>下载区间</span>
                    <strong>自定义起止日期</strong>
                  </div>
                  <div className="data-download-hero-metric">
                    <span>结束方式</span>
                    <strong>{useTodayEnd ? '自动跟随 today' : '使用你填写的结束日期'}</strong>
                  </div>
                </div>
              ) : (
                <div className="data-download-hero-metrics">
                  <div className="data-download-hero-metric">
                    <span>当前原始库最新日期</span>
                    <strong>{latestDbTradeDate}</strong>
                  </div>
                  <div className="data-download-hero-metric">
                    <span>本次结束方式</span>
                    <strong>固定更新到当前有效交易日</strong>
                  </div>
                </div>
              )
            ) : null}
          </div>

          <div className="data-download-status-stack">
            <div className="data-download-summary">
              <div className="data-download-summary-item">
                <span>原始库状态</span>
                <strong>{formatDbRange(status?.sourceDb)}</strong>
                <small>
                  {status?.sourceDb
                    ? `${status.sourceDb.distinctTradeDates} 个交易日，${status.sourceDb.rowCount} 行`
                    : '读取中...'}
                </small>
              </div>
              <div className="data-download-summary-item">
                <span>概念表现库</span>
                <strong>{formatDbRange(status?.conceptPerformanceDb)}</strong>
                <small>
                  {status?.conceptPerformanceDb
                    ? `${status.conceptPerformanceDb.distinctTradeDates} 个交易日，${status.conceptPerformanceDb.rowCount} 行`
                    : '读取中...'}
                </small>
              </div>
              <div className="data-download-summary-item">
                <span>交易日历</span>
                <strong>{formatFileRange(status?.tradeCalendar)}</strong>
                <small>
                  {status?.tradeCalendar
                    ? `${status.tradeCalendar.rowCount} 行`
                    : '读取中...'}
                </small>
              </div>
              <div className="data-download-summary-item">
                <span>股票列表</span>
                <strong>{formatFileRange(status?.stockList)}</strong>
                <small>
                  {status?.stockList
                    ? `${status.stockList.rowCount} 行`
                    : '读取中...'}
                </small>
              </div>
              <div className="data-download-summary-item">
                <span>概念文件</span>
                <strong>{formatFileRange(status?.thsConcepts)}</strong>
                <small>
                  {status?.thsConcepts
                    ? `${status.thsConcepts.rowCount} 行`
                    : '读取中...'}
                </small>
              </div>
              {(missingStockRepair?.missingCount ?? 0) > 0 ? (
                <div className="data-download-summary-item">
                  <span>缺失股票补全</span>
                  <strong>{formatMissingStockSummary(status)}</strong>
                  <small>
                    {status?.missingStockRepair
                      ? status.missingStockRepair.detail
                      : '读取中...'}
                  </small>
                </div>
              ) : null}
              {status?.cyqChenMaintenance?.dbExists ? (
                <div className="data-download-summary-item">
                  <span>新筹码维护</span>
                  <strong>{formatCyqChenMaintenanceSummary(status)}</strong>
                  <small>{status.cyqChenMaintenance.detail}</small>
                </div>
              ) : null}
            </div>
          </div>
        </div>

        <details className="download-compute-collapsible" open={isFirstDownload}>
          <summary>下载参数设置（换手率 · 限频 {limitCallsPerMin}/分 · {threads} 线程 · 重试 {retryTimes} 次）</summary>
          <div className="download-compute-collapsible-body">
            <div className="data-download-panel-grid">
          <section className="data-download-panel">
            <div className="data-download-form-grid">
              <div className="data-download-inline-grid data-download-field-span-2">
                <label className="data-download-check data-download-check-compact">
                  <input
                    type="checkbox"
                    checked={includeTurnover}
                    onChange={(event) => setIncludeTurnover(event.target.checked)}
                  />
                  <span>下载换手率</span>
                </label>

                <label className="data-download-field data-download-field-compact">
                  <span>每分钟限频</span>
                  <input
                    type="number"
                    min="1"
                    value={limitCallsPerMin}
                    onChange={(event) => setLimitCallsPerMin(event.target.value)}
                  />
                </label>

                <label className="data-download-field data-download-field-compact">
                  <span>线程数</span>
                  <input
                    type="number"
                    min="1"
                    value={threads}
                    onChange={(event) => setThreads(event.target.value)}
                  />
                </label>

                <label className="data-download-field data-download-field-compact">
                  <span>重试次数</span>
                  <input
                    type="number"
                    min="0"
                    value={retryTimes}
                    onChange={(event) => setRetryTimes(event.target.value)}
                  />
                </label>

                {!isFirstDownload ? (
                  <label className="data-download-field data-download-field-compact">
                    <span>补救回补起点</span>
                    <input
                      type="date"
                      value={resolvedIncrementalStartDate ? formatTradeDate(resolvedIncrementalStartDate) : ''}
                      readOnly
                    />
                    <small>
                      自动使用当前原始库最早日期
                      {status?.sourceDb.minTradeDate ? ` ${formatTradeDate(status.sourceDb.minTradeDate)}` : ''}。
                    </small>
                  </label>
                ) : null}
              </div>
            </div>
          </section>

          {isFirstDownload ? (
            <section className="data-download-panel">
              <div className="data-download-panel-head">
                <h3>首次下载参数</h3>
                <p>设置历史区间，结束日期可固定或跟随当前有效交易日。</p>
              </div>

              <div className="data-download-form-grid">
                <label className="data-download-field">
                  <span>开始日期</span>
                  <input
                    type="date"
                    value={startDateInput}
                    onChange={(event) => setStartDateInput(event.target.value)}
                  />
                </label>

                <label className="data-download-field">
                  <span>结束日期</span>
                  <input
                    type="date"
                    value={endDateInput}
                    onChange={(event) => setEndDateInput(event.target.value)}
                    disabled={useTodayEnd}
                  />
                  <small>{useTodayEnd ? '已切换为 today' : '不勾选时会使用这里的自定义日期'}</small>
                </label>

                <label className="data-download-check data-download-check-span-2">
                  <input
                    type="checkbox"
                    checked={useTodayEnd}
                    onChange={(event) => setUseTodayEnd(event.target.checked)}
                  />
                  <span>结束日期使用当前有效交易日（today）</span>
                </label>
              </div>
            </section>
          ) : null}
            </div>
          </div>
        </details>

        <div className="data-download-runbar">
          <div className="data-download-runbar-copy">
            <strong>{status?.plannedActionLabel ?? '开始下载'}</strong>
            <span className="data-download-actions-note">
              当前下载流程固定使用前复权 qfq。
            </span>
          </div>
          {!isFirstDownload ? (
            <label className="data-download-check data-download-check-compact">
              <input
                type="checkbox"
                checked={syncFiveDayIntraday}
                onChange={(event) => setSyncFiveDayIntraday(event.target.checked)}
                disabled={isBusy || fiveDayIntradayTask.running}
              />
              <span>同步五日分钟</span>
            </label>
          ) : null}
          <button
            className="data-download-primary-btn"
            type="button"
            onClick={() => void onRunDownload()}
            disabled={isBusy || !sourcePath}
          >
            {showMainProgress ? '下载执行中...' : isBusy ? '任务执行中...' : (status?.plannedActionLabel ?? '开始下载')}
          </button>
        </div>

        {showMainProgress ? (
          <DataTaskProgress
            onCancel={() => void taskControl.stop()}
            cancelDisabled={taskControl.disabled}
            phaseLabel={phaseLabel}
            phaseStepPillText={phaseStep ? ` · ${phaseStep.current}/${phaseStep.total}` : ''}
            phaseStepStatText={phaseStep ? ` ${phaseStep.current}/${phaseStep.total}` : ''}
            actionLabel={progress?.actionLabel ?? (status?.plannedActionLabel ?? '下载执行中')}
            progressPercent={progressPercent}
            progressSegments={progressSegments}
            elapsedText={formatElapsedMs(progressTiming.elapsedMs)}
            shownProgressPercent={shownProgressPercent}
            progressCounterText={progressCounterText}
            estimatedRemainingText={formatProgressEstimate(progressTiming.estimatedRemainingMs)}
            estimatedTotalText={formatProgressEstimate(progressTiming.estimatedTotalMs)}
            estimateNote={['rebuild_cyq_history', 'repair_cyq_history', 'maintain_cyq_incremental'].includes(progress?.phase ?? '')
              ? '按已完成股票估算计算时间，写入和收尾另计。'
              : undefined}
            message={taskControl.message || progress?.message}
            fallbackMessage="下载已经启动，正在等待后端返回当前状态。安卓端长时间无响应时，可以先看这里的阶段提示和耗时。"
          />
        ) : null}

        {showMainNotice ? <div className="data-download-notice">{notice}</div> : null}
        {showMainError ? <div className="data-download-error">{error}</div> : null}
      </section>

      <section className="data-download-card">
        <section className="data-download-panel">
          <div className="data-download-panel-head">
            <h3>分钟行情同步</h3>
            <p>
              免 Token 多源并发拉取全市场完整 1 分钟 OHLC 行情（华尔街见闻、新浪、东财 1m K 线分流，断档自动按缺口天数回补，可选同花顺兜底），持续增量累积至 minute_intraday.db 并滑窗维护分时指标；仅限交易日 15:05 收盘后或休市日同步。
            </p>
          </div>

          <div className="data-download-dragon-status">
            <strong>
              {status?.fiveDayIntradayDb
                ? status.fiveDayIntradayDb.exists && status.fiveDayIntradayDb.minTradeDate && status.fiveDayIntradayDb.maxTradeDate
                  ? `${formatTradeDate(status.fiveDayIntradayDb.minTradeDate)} 至 ${formatTradeDate(status.fiveDayIntradayDb.maxTradeDate)}`
                  : '尚未下载五日分钟走势'
                : '正在读取五日分钟库状态'}
            </strong>
            <span>
              {status?.fiveDayIntradayDb
                ? `${status.fiveDayIntradayDb.stockCount} 只股票 · ${status.fiveDayIntradayDb.barCount} 条分钟记录${status.fiveDayIntradayDb.lastSyncedAt ? ` · 最近同步 ${status.fiveDayIntradayDb.lastSyncedAt}` : ''}`
                : ''}
            </span>
          </div>

          <div className="data-download-dragon-row">
            <label className="data-download-field data-download-field-compact">
              <span>每源并发</span>
              <input
                type="number"
                min="1"
                max="16"
                step="1"
                inputMode="numeric"
                value={fiveDayWorkersPerSource}
                onChange={(event) => setFiveDayWorkersPerSource(event.target.value)}
              />
            </label>

            <label className="data-download-check data-download-check-compact">
              <input
                type="checkbox"
                checked={fiveDayIncludeThs}
                onChange={(event) => setFiveDayIncludeThs(event.target.checked)}
              />
              <span>启用同花顺兜底</span>
            </label>

            <button
              className="data-download-secondary-btn"
              type="button"
              onClick={() => void onRunFiveDayIntradayDownload()}
              disabled={fiveDayIntradayTask.running || !sourcePath}
            >
              {fiveDayIntradayTask.running
                ? '五日分钟下载中...'
                : status?.fiveDayIntradayDb?.stockCount
                  ? '重新同步'
                  : '开始下载'}
            </button>
          </div>

          <IndependentDownloadProgress task={fiveDayIntradayTask} label="五日分钟走势下载" />
        </section>
      </section>

      <DatabaseIntegrityPanel
        report={auditReport?.sourcePath === sourcePath ? auditReport : null}
        busy={isBusy}
        checking={busyAction === 'checking'}
        error={auditError}
        onCheck={() => void onCheckDatabases()}
        onRepair={(issues) => setAuditRepairConfirm(issues)}
      />
      <ConfirmDialog
        open={Boolean(auditRepairConfirm)}
        title="执行针对性修复"
        message={auditRepairConfirm?.[0].repairAction === 'stock'
          ? `将重拉 ${new Set(auditRepairConfirm?.map((issue) => issue.tsCode)).size} 只股票的完整前复权行情并重算逐股指标，单股拉取成功后再替换旧数据；完成后自动复查。`
          : auditRepairConfirm?.[0].repairAction === 'panel'
            ? '将按当前 ind.toml 增量补算落后的跨股票指标，完成后自动复查。'
            : auditRepairConfirm?.[0].repairAction === 'concept'
              ? '将增量补齐落后的概念／行业表现数据，完成后自动复查。'
              : '将补齐所选指数的历史行情，完成后自动复查。'}
        confirmText="开始修复"
        busy={isBusy}
        onConfirm={() => auditRepairConfirm && void onRepairDatabaseIssues(auditRepairConfirm)}
        onCancel={() => setAuditRepairConfirm(null)}
      />

      <details className="download-compute-collapsible">
        <summary>扩展数据下载（基本面 · 股东人数 · 龙虎榜 · 概念数据）</summary>
        <div className="download-compute-collapsible-body">
      <section className="data-download-card">
        <section className="data-download-panel">
          <div className="data-download-panel-head">
            <h3>基本面数据下载</h3>
            <p>
              同步财报、财务指标、分红、股东及股本等数据。按最近已结束的季度下载（4 个季度为一年），已有历史数据保留。
            </p>
          </div>

          <div className="data-download-dragon-status">
            <strong>
              {status?.fundamentalsDb
                ? status.fundamentalsDb.exists
                  ? `已同步 ${status.fundamentalsDb.syncedStocks} 只股票`
                  : '尚未下载基本面数据'
                : '正在读取基本面库状态'}
            </strong>
            {status?.fundamentalsDb?.syncStartDate && status.fundamentalsDb.syncEndDate ? (
              <span>历史同步范围：{status.fundamentalsDb.syncStartDate} ～ {status.fundamentalsDb.syncEndDate}</span>
            ) : null}
            {status?.fundamentalsDb?.lastSyncedAt ? (
              <span>最近下载：{status.fundamentalsDb.lastSyncedAt}</span>
            ) : null}
            {fundamentalsReportRange ? (
              <span>本次报告期：{fundamentalsReportRange.startDate} ～ {fundamentalsReportRange.endDate}</span>
            ) : null}
          </div>

          <div className="data-download-dragon-row data-download-fundamentals-row">
            <label className="data-download-field data-download-field-compact">
              <span>下载季度数</span>
              <input
                type="number"
                min="1"
                step="1"
                inputMode="numeric"
                value={fundamentalsRefreshQuarters}
                onChange={(event) => setFundamentalsRefreshQuarters(event.target.value)}
              />
            </label>
            <button
              className="data-download-secondary-btn"
              type="button"
              onClick={() => void onRunFundamentalsDownload()}
              disabled={fundamentalsTask.running || !sourcePath}
            >
              {fundamentalsTask.running ? '基本面下载中...' : isFirstFundamentalsDownload ? '首次下载' : '同步所选季度'}
            </button>
          </div>

          <IndependentDownloadProgress task={fundamentalsTask} label="基本面数据下载" />
        </section>
      </section>

      <section className="data-download-card">
        <section className="data-download-panel">
          <div className="data-download-panel-head">
            <h3>股东人数下载</h3>
            <p>
              股东人数可能不定期披露，单独写入 shareholder_counts.db，并按完整日期范围重新同步，不套用基本面的季度范围。
            </p>
          </div>

          <div className="data-download-dragon-status">
            <strong>
              {status?.shareholderCountsDb
                ? status.shareholderCountsDb.exists
                  ? `已保存 ${status.shareholderCountsDb.completedWindows} 个下载段`
                  : '尚未下载股东人数'
                : '正在读取股东人数库状态'}
            </strong>
            {status?.shareholderCountsDb?.lastSyncedAt ? (
              <span>最近下载：{status.shareholderCountsDb.lastSyncedAt}</span>
            ) : null}
          </div>

          <div className="data-download-dragon-row">
            <label className="data-download-field data-download-field-compact">
              <span>开始日期</span>
              <input
                type="date"
                value={shareholderStartDate}
                onChange={(event) => setShareholderStartDate(event.target.value)}
              />
            </label>
            <label className="data-download-field data-download-field-compact">
              <span>结束日期</span>
              <input
                type="date"
                value={shareholderEndDate}
                onChange={(event) => setShareholderEndDate(event.target.value)}
                disabled={shareholderUseTodayEnd}
              />
            </label>
            <label className="data-download-check data-download-check-compact">
              <input
                type="checkbox"
                checked={shareholderUseTodayEnd}
                onChange={(event) => setShareholderUseTodayEnd(event.target.checked)}
              />
              <span>自动到今天</span>
            </label>
            <button
              className="data-download-secondary-btn"
              type="button"
              onClick={() => void onRunShareholderDownload()}
              disabled={shareholderTask.running || !sourcePath}
            >
              {shareholderTask.running ? '股东人数下载中...' : isFirstShareholderDownload ? '开始下载' : '重新同步'}
            </button>
          </div>

          <IndependentDownloadProgress task={shareholderTask} label="股东人数下载" />
        </section>
      </section>

      <section className="data-download-card">
        <section className="data-download-panel">
          <div className="data-download-panel-head">
            <h3>龙虎榜数据下载</h3>
            <p>
              同步龙虎榜每日明细和营业部/机构席位明细，写入独立的 dragon_tiger.db。已经同步的交易日会自动跳过。
            </p>
          </div>

          <div className="data-download-dragon-status">
            <strong>{formatDragonTigerSummary(status)}</strong>
            <span>
              {status?.dragonTigerDb
                ? `${status.dragonTigerDb.syncedTradeDates} 个交易日 · 每日明细 ${status.dragonTigerDb.topListRows} 行 · 席位明细 ${status.dragonTigerDb.topInstRows} 行`
                : '正在读取龙虎榜库状态'}
            </span>
          </div>

          <div className="data-download-dragon-row">
            <label className="data-download-field data-download-field-compact">
              <span>开始日期</span>
              <input
                type="date"
                value={dragonTigerStartDate}
                onChange={(event) => setDragonTigerStartDate(event.target.value)}
              />
            </label>

            <label className="data-download-field data-download-field-compact">
              <span>结束日期</span>
              <input
                type="date"
                value={dragonTigerEndDate}
                onChange={(event) => setDragonTigerEndDate(event.target.value)}
                disabled={dragonTigerUseTodayEnd}
              />
            </label>

            <label className="data-download-check data-download-check-compact data-download-dragon-today">
              <input
                type="checkbox"
                checked={dragonTigerUseTodayEnd}
                onChange={(event) => setDragonTigerUseTodayEnd(event.target.checked)}
              />
              <span>自动到今天</span>
            </label>

            <button
              className="data-download-secondary-btn"
              type="button"
              onClick={() => void onRunDragonTigerDownload()}
              disabled={isBusy || !sourcePath}
            >
              {showDragonTigerProgress ? '龙虎榜下载中...' : isBusy ? '任务执行中...' : '开始龙虎榜下载'}
            </button>
          </div>

          {showDragonTigerProgress ? (
            <DataTaskProgress
              onCancel={() => void taskControl.stop()}
              cancelDisabled={taskControl.disabled}
              phaseLabel={phaseLabel}
              phaseStepPillText={phaseStep ? ` · ${phaseStep.current}/${phaseStep.total}` : ''}
              phaseStepStatText={phaseStep ? ` ${phaseStep.current}/${phaseStep.total}` : ''}
              actionLabel={progress?.actionLabel ?? '龙虎榜数据下载'}
              progressPercent={progressPercent}
              progressSegments={progressSegments}
              elapsedText={formatElapsedMs(progressTiming.elapsedMs)}
              shownProgressPercent={shownProgressPercent}
              progressCounterText={progressCounterText}
              currentObjectText={getCurrentObjectText(progress)}
              message={taskControl.message || progress?.message}
              fallbackMessage="龙虎榜下载已经启动，正在等待后端返回当前交易日进度。"
            />
          ) : null}
          {showDragonTigerNotice ? <div className="data-download-notice">{notice}</div> : null}
          {showDragonTigerError ? <div className="data-download-error">{error}</div> : null}
        </section>
      </section>

      <section className="data-download-card">
        <section className="data-download-panel">
          <div className="data-download-panel-head data-download-panel-head-row">
            <h3>概念数据下载</h3>
            <div className="data-download-source-tabs" role="tablist" aria-label="概念数据源切换">
              {(
                [
                  ['ths', '同花顺'],
                  ['cls', '财联社'],
                  ['eastmoney', '东方财富'],
                ] as const
              ).map(([key, label]) => (
                <button
                  key={key}
                  type="button"
                  role="tab"
                  aria-selected={selectedConceptSource === key}
                  className={
                    selectedConceptSource === key
                      ? 'data-download-source-tab is-active'
                      : 'data-download-source-tab'
                  }
                  onClick={() => setSelectedConceptSource(key)}
                  disabled={isBusy || multiConceptSyncing}
                >
                  {label}
                </button>
              ))}
            </div>
          </div>

          {!mergedMode ? (
            <div className="data-download-summary">
              <div className="data-download-summary-item">
                <span>概念文件</span>
                <strong>{formatFileRange(status?.thsConcepts)}</strong>
                <small>
                  {status?.thsConcepts
                    ? `${status.thsConcepts.rowCount} 行`
                    : '读取中...'}
                </small>
              </div>
              <div className="data-download-summary-item">
                <span>概念表现库</span>
                <strong>{formatDbRange(status?.conceptPerformanceDb)}</strong>
                <small>
                  {status?.conceptPerformanceDb
                    ? `${status.conceptPerformanceDb.distinctTradeDates} 个交易日，${status.conceptPerformanceDb.rowCount} 行`
                    : '读取中...'}
                </small>
              </div>
            </div>
          ) : null}

          {selectedConceptSource === 'ths' ? (
            <>
              <div className="data-download-inline-grid">
                <label className="data-download-check data-download-check-compact">
                  <input
                    type="checkbox"
                    checked={thsConceptConcurrentEnabled}
                    onChange={(event) => setThsConceptConcurrentEnabled(event.target.checked)}
                  />
                  <span>并发模式</span>
                </label>

                <label className="data-download-field data-download-field-compact">
                  <span>并发线程数</span>
                  <input
                    type="number"
                    min="1"
                    value={thsConceptWorkerThreads}
                    onChange={(event) => setThsConceptWorkerThreads(event.target.value)}
                    disabled={!thsConceptConcurrentEnabled}
                  />
                </label>

                <label className="data-download-check data-download-check-compact">
                  <input
                    type="checkbox"
                    checked={thsConceptRetryEnabled}
                    onChange={(event) => setThsConceptRetryEnabled(event.target.checked)}
                  />
                  <span>失败后重试</span>
                </label>

                <label className="data-download-field data-download-field-compact">
                  <span>重试次数</span>
                  <input
                    type="number"
                    min="0"
                    value={thsConceptRetryTimes}
                    onChange={(event) => setThsConceptRetryTimes(event.target.value)}
                    disabled={!thsConceptRetryEnabled}
                  />
                </label>

                <label className="data-download-field data-download-field-compact">
                  <span>重试间隔(秒)</span>
                  <input
                    type="number"
                    min="0"
                    value={thsConceptRetryIntervalSecs}
                    onChange={(event) => setThsConceptRetryIntervalSecs(event.target.value)}
                    disabled={!thsConceptRetryEnabled}
                  />
                </label>

                <div className="data-download-panel-tip">
                  {thsConceptConcurrentEnabled
                    ? `当前使用并发抓取，线程数 ${Math.max(1, Number(thsConceptWorkerThreads) || 1)}。任一线程失败后会停止整轮，并按整轮重试逻辑处理。`
                    : '当前使用串行抓取。失败后如果开启重试，会从上次断点继续。'}
                </div>
              </div>

              <div className="data-download-panel-actions">
                <button
                  className="data-download-primary-btn"
                  type="button"
                  onClick={() => void onRunThsConceptDownload()}
                  disabled={isBusy || multiConceptSyncing || !sourcePath}
                >
                  {showConceptProgress ? '概念下载中...' : isBusy ? '任务执行中...' : '开始同花顺概念下载'}
                </button>

                <button
                  className="data-download-secondary-btn"
                  type="button"
                  onClick={() => void onRunConceptMostRelatedRepair()}
                  disabled={isBusy || multiConceptSyncing || !sourcePath}
                >
                  {showConceptProgress ? '补算中...' : isBusy ? '任务执行中...' : '最相关概念补算'}
                </button>

                <button
                  className="data-download-secondary-btn"
                  type="button"
                  onClick={() => void onRunMultiSourceConceptSync('ths')}
                  disabled={isBusy || multiConceptSyncing || !sourcePath}
                >
                  {multiConceptSyncing ? '同步中...' : '对齐写入多源CSV（同花顺）'}
                </button>
              </div>
            </>
          ) : selectedConceptSource === 'cls' ? (
            <>
              <div className="data-download-panel-tip">
                财联社题材源含 core_concept 核心股标记，按 stock_list.csv 对齐（沪深覆盖 99.8%+），失败板块自动两轮补抓并跳过空白，仅更新 stock_concepts_multi.csv 的 cls 行。
              </div>
              <div className="data-download-panel-actions">
                <button
                  className="data-download-primary-btn"
                  type="button"
                  onClick={() => void onRunMultiSourceConceptSync('cls')}
                  disabled={isBusy || multiConceptSyncing || !sourcePath}
                >
                  {multiConceptSyncing ? '财联社同步中...' : '开始财联社概念同步'}
                </button>
              </div>
            </>
          ) : (
            <>
              <div className="data-download-panel-tip">
                东方财富 BK 概念板块源，按 stock_list.csv 对齐，失败板块自动两轮补抓，空白概念自动跳过，仅更新 stock_concepts_multi.csv 中 source=eastmoney 的行（保留其他来源数据）。
              </div>
              <div className="data-download-panel-actions">
                <button
                  className="data-download-primary-btn"
                  type="button"
                  onClick={() => void onRunMultiSourceConceptSync('eastmoney')}
                  disabled={isBusy || multiConceptSyncing || !sourcePath}
                >
                  {multiConceptSyncing ? '东方财富同步中...' : '开始东方财富概念同步'}
                </button>
              </div>
            </>
          )}

          {showConceptProgress ? (
            <DataTaskProgress
              onCancel={() => void taskControl.stop()}
              cancelDisabled={taskControl.disabled}
              phaseLabel={phaseLabel}
              phaseStepPillText={phaseStep ? ` · ${phaseStep.current}/${phaseStep.total}` : ''}
              phaseStepStatText={phaseStep ? ` ${phaseStep.current}/${phaseStep.total}` : ''}
              actionLabel={progress?.actionLabel ?? '概念数据下载'}
              progressPercent={progressPercent}
              progressSegments={progressSegments}
              elapsedText={formatElapsedMs(progressTiming.elapsedMs)}
              shownProgressPercent={shownProgressPercent}
              progressCounterText={progressCounterText}
              currentObjectText={getCurrentObjectText(progress)}
              message={taskControl.message || progress?.message}
              fallbackMessage="下载已经启动，正在等待后端返回当前状态。安卓端长时间无响应时，可以先看这里的阶段提示和耗时。"
            />
          ) : null}
          {showConceptNotice ? <div className="data-download-notice">{notice}</div> : null}
          {showConceptError ? <div className="data-download-error">{error}</div> : null}
        </section>

      </section>
        </div>
      </details>

      <ConfirmDialog
        open={Boolean(staleStockListConfirmMessage)}
        title="沿用现有股票列表？"
        message={staleStockListConfirmMessage}
        confirmText="继续下载"
        cancelText="取消"
        busy={isBusy}
        onConfirm={() => {
          setStaleStockListConfirmMessage('')
          void onRunDownload(true)
        }}
        onCancel={() => {
          setStaleStockListConfirmMessage('')
        }}
      />

      <ConfirmDialog
        open={cyqChenStrategyConfirm !== null}
        title={cyqChenStrategyConfirm?.title || '新筹码库需要重建'}
        message={cyqChenStrategyConfirm?.message}
        confirmText="继续并重建"
        cancelText="跳过筹码维护"
        busy={isBusy}
        onConfirm={() => {
          const pending = cyqChenStrategyConfirm
          setCyqChenStrategyConfirm(null)
          if (pending) {
            void onRunDownload(pending.allowStaleStockList, true)
          }
        }}
        onCancel={() => {
          const pending = cyqChenStrategyConfirm
          setCyqChenStrategyConfirm(null)
          if (pending) {
            void onRunDownload(pending.allowStaleStockList, false)
          }
        }}
      />

    </div>
  )
})

export default DataDownloadPage
