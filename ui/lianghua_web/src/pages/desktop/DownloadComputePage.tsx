import { useCallback, useEffect, useRef, useState } from 'react'
import {
  DATA_DOWNLOAD_DRAFT_STORAGE_KEY,
  readStoredDragonTigerDownloadSettings,
} from '../../apis/dataDownload'
import { getDownloadComputeOverview } from '../../apis/downloadCompute'
import { inspectManagedSourceStatus } from '../../apis/managedSource'
import DataTaskProgress from '../../shared/DataTaskProgress'
import { readJsonStorage } from '../../shared/storage'
import { beginTaskGroup, finishTaskGroup, useTaskControl } from '../../shared/taskControl'
import DataDownloadPage, {
  type DataDownloadPageHandle,
  type FiveDayWorkflowProgress,
} from './DataDownloadPage'
import RankingComputePage, { type RankingComputePageHandle } from './RankingComputePage'
import './css/DownloadComputePage.css'

type DailyWorkflowStage = 'idle' | 'download' | 'ranking' | 'similarity' | 'completed' | 'skipped' | 'failed' | 'stopped'
type ParallelBranchState = 'idle' | 'running' | 'done' | 'failed'
type WorkspaceTab = 'download' | 'compute' | 'maintenance'

type DailyCompletion = {
  loading: boolean
  targetTradeDate: string | null
  download: boolean
  downloadDate: string | null
  fiveDay: boolean
  fiveDayDate: string | null
  ranking: boolean
  rankingDate: string | null
  similarity: boolean
  similarityDate: string | null
  rankingStrategyChanged: boolean
  error: string
}

const EMPTY_DAILY_COMPLETION: DailyCompletion = {
  loading: true,
  targetTradeDate: null,
  download: false,
  downloadDate: null,
  fiveDay: false,
  fiveDayDate: null,
  ranking: false,
  rankingDate: null,
  similarity: false,
  similarityDate: null,
  rankingStrategyChanged: false,
  error: '',
}

const EMPTY_FIVE_DAY_PROGRESS: FiveDayWorkflowProgress = {
  running: false,
  percent: null,
  finished: 0,
  total: 0,
  message: '',
  error: '',
}

function formatCompactTradeDate(value: string | null) {
  if (!value || !/^\d{8}$/.test(value)) {
    return value ?? '--'
  }
  return `${value.slice(0, 4)}-${value.slice(4, 6)}-${value.slice(6, 8)}`
}

function formatElapsedMs(value: number) {
  if (value < 1000) {
    return `${Math.max(0, Math.round(value))} ms`
  }
  return `${(value / 1000).toFixed(value >= 10_000 ? 1 : 2)} s`
}

export default function DownloadComputePage() {
  const [activeTab, setActiveTab] = useState<WorkspaceTab>('download')
  const [rankingStatusRefreshSignal, setRankingStatusRefreshSignal] = useState(0)
  const [sharedToken, setSharedToken] = useState(
    () => readStoredDragonTigerDownloadSettings().token,
  )
  const [syncFiveDayIntraday, setSyncFiveDayIntraday] = useState(() =>
    Boolean(
      readJsonStorage<{ syncFiveDayIntraday?: boolean }>(
        window.localStorage,
        DATA_DOWNLOAD_DRAFT_STORAGE_KEY,
      )?.syncFiveDayIntraday,
    ),
  )
  const [dailyWorkflowStage, setDailyWorkflowStage] = useState<DailyWorkflowStage>('idle')
  const [dailyWorkflowMessage, setDailyWorkflowMessage] = useState('顺序执行增量更新、最新交易日机会触发计算和走势相似度排名。')
  const [dailyWorkflowStartedAt, setDailyWorkflowStartedAt] = useState<number | null>(null)
  const [dailyWorkflowElapsedMs, setDailyWorkflowElapsedMs] = useState(0)
  const [dailyCompletion, setDailyCompletion] = useState<DailyCompletion>(EMPTY_DAILY_COMPLETION)
  const [mainDownloadState, setMainDownloadState] = useState<ParallelBranchState>('idle')
  const [fiveDayBranchState, setFiveDayBranchState] = useState<ParallelBranchState>('idle')
  const [fiveDayProgress, setFiveDayProgress] = useState<FiveDayWorkflowProgress>(EMPTY_FIVE_DAY_PROGRESS)
  const downloadPageRef = useRef<DataDownloadPageHandle>(null)
  const rankingPageRef = useRef<RankingComputePageHandle>(null)
  const dailyWorkflowRunningRef = useRef(false)
  const [workflowTaskId, setWorkflowTaskId] = useState<string | null>(null)
  const workflowControl = useTaskControl(workflowTaskId)
  const dailyWorkflowRunning = ['download', 'ranking', 'similarity'].includes(dailyWorkflowStage)
  const dailyAllCompleted =
    Boolean(dailyCompletion.targetTradeDate) &&
    dailyCompletion.download &&
    (!syncFiveDayIntraday || dailyCompletion.fiveDay) &&
    dailyCompletion.ranking &&
    dailyCompletion.similarity

  const refreshDailyCompletion = useCallback(async () => {
    setDailyCompletion((current) => ({ ...current, loading: true, error: '' }))
    try {
      const {
        downloadStatus,
        rankingStatus,
        rankingStrategyChanged,
      } = await getDownloadComputeOverview()
      const targetTradeDate = downloadStatus.dailyTargetTradeDate
      const reachesTarget = (latestTradeDate: string | null | undefined) =>
        Boolean(targetTradeDate && latestTradeDate && latestTradeDate >= targetTradeDate)
      const downloadDate = downloadStatus.sourceDb.maxTradeDate ?? null
      const fiveDayDate = downloadStatus.fiveDayIntradayDb.maxTradeDate ?? null
      const rankingDate = rankingStatus.resultDb.maxTradeDate ?? null
      const similarityDate = rankingStatus.similarityRankDb.maxTradeDate ?? null
      setDailyCompletion({
        loading: false,
        targetTradeDate,
        download:
          reachesTarget(downloadDate) &&
          downloadStatus.missingStockRepair.missingCount === 0,
        downloadDate,
        fiveDay: reachesTarget(fiveDayDate),
        fiveDayDate,
        ranking: !rankingStrategyChanged && reachesTarget(rankingDate),
        rankingDate,
        similarity: reachesTarget(similarityDate),
        similarityDate,
        rankingStrategyChanged,
        error: '',
      })
    } catch (completionError) {
      setDailyCompletion((current) => ({
        ...current,
        loading: false,
        error: `检测失败：${String(completionError)}`,
      }))
    }
  }, [])

  useEffect(() => {
    void refreshDailyCompletion()
  }, [refreshDailyCompletion])

  useEffect(() => {
    if (!dailyWorkflowRunning || dailyWorkflowStartedAt === null) {
      return
    }

    const updateElapsed = () => setDailyWorkflowElapsedMs(Date.now() - dailyWorkflowStartedAt)
    updateElapsed()
    const timer = window.setInterval(updateElapsed, 250)
    return () => window.clearInterval(timer)
  }, [dailyWorkflowRunning, dailyWorkflowStartedAt])

  const dailyStageLabels = syncFiveDayIntraday
    ? ['行情与五日并行同步', '机会触发计算', '相似度计算']
    : ['增量更新', '机会触发计算', '相似度计算']
  const dailyStageIndex =
    dailyWorkflowStage === 'download'
      ? 0
      : dailyWorkflowStage === 'ranking'
        ? 1
        : 2

  const parallelStageSubPercent = (() => {
    if (!syncFiveDayIntraday || dailyWorkflowStage !== 'download') {
      return null
    }
    const mainShare = mainDownloadState === 'done' ? 50 : 0
    const fiveDayShare =
      fiveDayBranchState === 'done'
        ? 50
        : fiveDayProgress.percent !== null
          ? Math.min(50, Math.max(0, fiveDayProgress.percent * 0.5))
          : 0
    return Math.round(mainShare + fiveDayShare)
  })()

  const dailyProgressPercent = dailyWorkflowRunning
    ? dailyWorkflowStage === 'download' && parallelStageSubPercent !== null
      ? Math.round((parallelStageSubPercent / 100) * (100 / dailyStageLabels.length))
      : Math.round((dailyStageIndex / dailyStageLabels.length) * 100)
    : null

  const dailyProgressSegments = dailyStageLabels.map((label, index) => ({
    key: label,
    label,
    state: index < dailyStageIndex ? 'done' as const : index === dailyStageIndex ? 'active' as const : 'pending' as const,
    progress: index === 0 && dailyWorkflowStage === 'download' ? parallelStageSubPercent : undefined,
  }))

  const liveWorkflowMessage = (() => {
    if (workflowControl.message) return workflowControl.message
    if (dailyWorkflowStage === 'download' && syncFiveDayIntraday) {
      const mainText =
        mainDownloadState === 'done'
          ? '行情增量已完成'
          : mainDownloadState === 'failed'
            ? '行情增量失败'
            : '行情增量进行中'
      const fiveDayText =
        fiveDayBranchState === 'done'
          ? '五日分钟已完成'
          : fiveDayBranchState === 'failed'
            ? '五日分钟失败'
            : fiveDayProgress.total > 0
              ? `五日分钟 ${fiveDayProgress.finished}/${fiveDayProgress.total}`
              : '五日分钟进行中'
      return `并行同步：${mainText} · ${fiveDayText}（两者汇合后进入机会触发计算）`
    }
    return dailyWorkflowMessage
  })()

  async function stopDailyWorkflow() {
    await Promise.allSettled([
      workflowControl.stop(),
      downloadPageRef.current?.stopFiveDayIntraday() ?? Promise.resolve(),
    ])
  }

  async function runDailyWorkflow() {
    if (!downloadPageRef.current || !rankingPageRef.current) {
      return
    }

    dailyWorkflowRunningRef.current = true
    setDailyWorkflowStartedAt(Date.now())
    setDailyWorkflowElapsedMs(0)
    setDailyWorkflowStage('download')
    setMainDownloadState('running')
    setFiveDayBranchState(syncFiveDayIntraday ? 'running' : 'idle')
    setDailyWorkflowMessage(
      syncFiveDayIntraday
        ? '正在并行执行行情增量更新与五日分钟同步；两者完成后自动进入机会触发计算。'
        : '正在执行行情增量更新；如新筹码策略有变化，将自动跳过新筹码维护。',
    )
    const taskId = `daily-${Date.now()}-${Math.random().toString(36).slice(2, 8)}`
    let groupStarted = false
    setWorkflowTaskId(taskId)
    try {
      const managed = await inspectManagedSourceStatus()
      await beginTaskGroup(taskId, managed.sourcePath)
      groupStarted = true

      const mainPromise = downloadPageRef.current
        .runDailyIncrementalUpdate(taskId)
        .then((res) => {
          setMainDownloadState(res.completed && res.latestTradeDate ? 'done' : 'failed')
          return res
        })
        .catch((err) => {
          setMainDownloadState('failed')
          throw err
        })

      const fiveDayPromise = syncFiveDayIntraday
        ? downloadPageRef.current
            .runFiveDayIntradayForWorkflow()
            .then((ok) => {
              setFiveDayBranchState(ok ? 'done' : 'failed')
              return ok
            })
            .catch((err) => {
              setFiveDayBranchState('failed')
              throw err
            })
        : Promise.resolve(true)

      const [mainSettled, fiveDaySettled] = await Promise.allSettled([
        mainPromise,
        fiveDayPromise,
      ])

      if (mainSettled.status === 'rejected') {
        throw mainSettled.reason
      }
      const downloadResult = mainSettled.value
      if (!downloadResult.completed || !downloadResult.latestTradeDate) {
        setDailyWorkflowStage('failed')
        setDailyWorkflowMessage('增量更新未完成，工作流已停止；请查看下载任务提示。')
        return
      }

      if (fiveDaySettled.status === 'rejected') {
        throw fiveDaySettled.reason
      }
      if (syncFiveDayIntraday && !fiveDaySettled.value) {
        setDailyWorkflowStage('failed')
        setDailyWorkflowMessage('五日分钟同步未完成，工作流已停止；请查看五日分钟下载提示。')
        return
      }

      setDailyWorkflowStage('ranking')
      setDailyWorkflowMessage(
        `${downloadResult.chipStrategySkipped ? '检测到新筹码库需全量重建，已走跳过路径；' : ''}正在检查机会策略并把机会触发补算到 ${downloadResult.latestTradeDate}。`,
      )
      const rankingResult = await rankingPageRef.current.runDailyRankingWorkflow(
        downloadResult.latestTradeDate,
        (stage, skippedRanking) => {
          setDailyWorkflowStage(stage)
          if (stage === 'similarity') {
            setDailyWorkflowMessage(
              skippedRanking
                ? `检测到机会策略变化，已跳过机会触发计算；正在计算 ${downloadResult.latestTradeDate} 的走势相似度排名。`
                : `机会触发计算已完成，正在计算 ${downloadResult.latestTradeDate} 的走势相似度排名。`,
            )
          }
        },
        taskId,
      )
      if (rankingResult.strategyChanged) {
        setDailyWorkflowStage('skipped')
        setDailyWorkflowMessage(
          `每日工作流完成：增量更新${syncFiveDayIntraday ? '、五日分钟同步' : ''}和 ${downloadResult.latestTradeDate} 走势相似度排名已完成；机会触发计算因策略变化已跳过${downloadResult.chipStrategySkipped ? '；新筹码维护因需全量重建已跳过' : ''}。`,
        )
        return
      }

      setDailyWorkflowStage('completed')
      setDailyWorkflowMessage(
        `每日工作流完成：增量更新${syncFiveDayIntraday ? '、五日分钟同步' : ''}、${downloadResult.latestTradeDate} 机会触发计算和走势相似度排名均已完成${downloadResult.chipStrategySkipped ? '；新筹码维护因需全量重建已跳过' : ''}。`,
      )
    } catch (workflowError) {
      setDailyWorkflowStage(String(workflowError).includes('已停止') ? 'stopped' : 'failed')
      setDailyWorkflowMessage(String(workflowError).includes('已停止') ? `每日工作流已停止，已完成阶段保留。${String(workflowError)}` : `每日工作流失败：${String(workflowError)}`)
    } finally {
      if (groupStarted) {
        try { await finishTaskGroup(taskId) }
        catch (error) {
          setDailyWorkflowStage(String(error).includes('已停止') ? 'stopped' : 'failed')
          setDailyWorkflowMessage(String(error))
        }
      }
      setWorkflowTaskId(null)
      setMainDownloadState('idle')
      setFiveDayBranchState('idle')
      await refreshDailyCompletion()
      dailyWorkflowRunningRef.current = false
      setRankingStatusRefreshSignal((current) => current + 1)
    }
  }

  return (
    <div className="download-compute-page">
      <section className="download-compute-hero" aria-labelledby="daily-workflow-title">
        <div className="download-compute-hero-top">
          <div className="download-compute-hero-title">
            <div>
              <h1 id="daily-workflow-title">数据下载与计算中心</h1>
              <p>目标交易日：{formatCompactTradeDate(dailyCompletion.targetTradeDate)}</p>
            </div>
          </div>

          <div className="download-compute-hero-controls">
            <label className="download-compute-token-inline" title="行情、基本面、股东人数和龙虎榜下载共用，自动缓存在当前浏览器">
              <span>Token</span>
              <input
                type="password"
                value={sharedToken}
                onChange={(event) => setSharedToken(event.target.value)}
                placeholder="Tushare Token"
              />
            </label>
            <label className="download-compute-five-day-toggle" title="勾选后与行情增量并行同步五日分钟走势，两者汇合后再执行机会触发计算">
              <input
                type="checkbox"
                checked={syncFiveDayIntraday}
                onChange={(event) => setSyncFiveDayIntraday(event.target.checked)}
                disabled={dailyWorkflowRunning}
              />
              <span>并行同步五日分钟</span>
            </label>
            <button
              className="download-compute-daily-btn"
              type="button"
              onClick={() => void runDailyWorkflow()}
              disabled={dailyWorkflowRunning}
            >
              {dailyWorkflowRunning ? '执行中...' : dailyAllCompleted ? '重新执行每日工作流' : '开始每日工作流'}
            </button>
          </div>
        </div>

        <div className={`download-compute-steps-bar${syncFiveDayIntraday ? ' has-four-steps' : ''}`}>
          <div
            className={`download-compute-step-pill${
              dailyWorkflowStage === 'download' && mainDownloadState === 'running'
                ? ' is-active'
                : dailyWorkflowStage === 'download' && mainDownloadState === 'failed'
                  ? ' is-warn'
                  : dailyCompletion.download || mainDownloadState === 'done'
                    ? ' is-done'
                    : ''
            }`}
          >
            <span className="download-compute-step-dot" />
            <div>
              <strong>{syncFiveDayIntraday ? '1A. 行情增量' : '1. 行情增量'}</strong>
              <small>
                {dailyWorkflowStage === 'download' && mainDownloadState === 'running'
                  ? '同步中...'
                  : dailyWorkflowStage === 'download' && mainDownloadState === 'done'
                    ? '本轮已完成'
                    : `${formatCompactTradeDate(dailyCompletion.downloadDate)} · ${dailyCompletion.download ? '已完成' : '待更新'}`}
              </small>
            </div>
          </div>
          {syncFiveDayIntraday ? (
            <div
              className={`download-compute-step-pill${
                dailyWorkflowStage === 'download' && fiveDayBranchState === 'running'
                  ? ' is-active'
                  : dailyWorkflowStage === 'download' && fiveDayBranchState === 'failed'
                    ? ' is-warn'
                    : dailyCompletion.fiveDay || fiveDayBranchState === 'done'
                      ? ' is-done'
                      : ''
              }`}
            >
              <span className="download-compute-step-dot" />
              <div>
                <strong>1B. 五日分钟（并行）</strong>
                <small>
                  {dailyWorkflowStage === 'download' && fiveDayBranchState === 'running'
                    ? fiveDayProgress.total > 0
                      ? `同步中 ${fiveDayProgress.finished}/${fiveDayProgress.total}`
                      : '并行同步中...'
                    : dailyWorkflowStage === 'download' && fiveDayBranchState === 'done'
                      ? '本轮已完成'
                      : `${formatCompactTradeDate(dailyCompletion.fiveDayDate)} · ${dailyCompletion.fiveDay ? '已完成' : '待同步'}`}
                </small>
              </div>
            </div>
          ) : null}
          <div
            className={`download-compute-step-pill${
              dailyWorkflowStage === 'ranking'
                ? ' is-active'
                : dailyCompletion.ranking
                  ? ' is-done'
                  : dailyCompletion.rankingStrategyChanged
                    ? ' is-warn'
                    : ''
            }`}
          >
            <span className="download-compute-step-dot" />
            <div>
              <strong>2. 机会触发计算</strong>
              <small>
                {dailyWorkflowStage === 'ranking'
                  ? '计算中...'
                  : `${formatCompactTradeDate(dailyCompletion.rankingDate)} · ${dailyCompletion.rankingStrategyChanged ? '策略变化' : dailyCompletion.ranking ? '已完成' : '待计算'}`}
              </small>
            </div>
          </div>
          <div
            className={`download-compute-step-pill${
              dailyWorkflowStage === 'similarity'
                ? ' is-active'
                : dailyCompletion.similarity
                  ? ' is-done'
                  : ''
            }`}
          >
            <span className="download-compute-step-dot" />
            <div>
              <strong>3. 走势相似度</strong>
              <small>
                {dailyWorkflowStage === 'similarity'
                  ? '计算中...'
                  : `${formatCompactTradeDate(dailyCompletion.similarityDate)} · ${dailyCompletion.similarity ? '已完成' : '待计算'}`}
              </small>
            </div>
          </div>
          <button
            className="download-compute-refresh-btn"
            type="button"
            onClick={() => void refreshDailyCompletion()}
            disabled={dailyCompletion.loading || dailyWorkflowRunning}
          >
            {dailyCompletion.loading ? '检测中...' : '刷新'}
          </button>
        </div>

        {dailyCompletion.error ? (
          <div className="download-compute-daily-status is-failed">{dailyCompletion.error}</div>
        ) : !dailyWorkflowRunning && dailyWorkflowStage !== 'idle' ? (
          <div className={`download-compute-daily-status is-${dailyWorkflowStage}`}>
            {dailyWorkflowMessage}
          </div>
        ) : null}

        {dailyWorkflowRunning ? (
          <div className="download-compute-progress-stack">
            <DataTaskProgress
              onCancel={() => void stopDailyWorkflow()}
              cancelDisabled={workflowControl.disabled}
              phaseLabel={dailyStageLabels[dailyStageIndex]}
              phaseStepPillText={` · ${dailyStageIndex + 1}/${dailyStageLabels.length}`}
              phaseStepStatText={` ${dailyStageIndex + 1}/${dailyStageLabels.length}`}
              actionLabel="每日工作流"
              progressPercent={dailyProgressPercent}
              progressSegments={dailyProgressSegments}
              elapsedText={formatElapsedMs(dailyWorkflowElapsedMs)}
              shownProgressPercent={dailyProgressPercent ?? 0}
              progressCounterText={`${dailyStageIndex + 1} / ${dailyStageLabels.length}`}
              currentObjectText={formatCompactTradeDate(dailyCompletion.targetTradeDate)}
              message={liveWorkflowMessage}
              fallbackMessage="每日工作流正在执行。"
            />

            {syncFiveDayIntraday && dailyWorkflowStage === 'download' ? (
              <div className="download-compute-parallel-lanes" aria-label="并行下载子进度">
                <div className={`download-compute-parallel-lane is-${mainDownloadState}`}>
                  <div className="download-compute-parallel-lane-head">
                    <strong>1A. 行情增量</strong>
                    <span>
                      {mainDownloadState === 'done'
                        ? '已完成'
                        : mainDownloadState === 'failed'
                          ? '失败'
                          : '执行中（详见下方进度）'}
                    </span>
                  </div>
                  <div className="download-compute-parallel-bar">
                    <div
                      className={`download-compute-parallel-bar-fill${mainDownloadState === 'running' ? ' is-indeterminate' : ''}`}
                      style={{ width: mainDownloadState === 'done' ? '100%' : '35%' }}
                    />
                  </div>
                </div>

                <div className={`download-compute-parallel-lane is-${fiveDayBranchState}`}>
                  <div className="download-compute-parallel-lane-head">
                    <strong>1B. 五日分钟（独立通道并行）</strong>
                    <span>
                      {fiveDayBranchState === 'done'
                        ? '已完成'
                        : fiveDayBranchState === 'failed'
                          ? '失败'
                          : fiveDayProgress.total > 0
                            ? `${fiveDayProgress.finished} / ${fiveDayProgress.total} (${Math.round(fiveDayProgress.percent ?? 0)}%)`
                            : '准备中...'}
                    </span>
                  </div>
                  <div className="download-compute-parallel-bar">
                    <div
                      className={`download-compute-parallel-bar-fill${fiveDayBranchState === 'running' && fiveDayProgress.percent === null ? ' is-indeterminate' : ''}`}
                      style={{
                        width:
                          fiveDayBranchState === 'done'
                            ? '100%'
                            : `${Math.max(0, Math.min(100, fiveDayProgress.percent ?? 35))}%`,
                      }}
                    />
                  </div>
                </div>
              </div>
            ) : null}
          </div>
        ) : null}
      </section>

      <nav className="download-compute-tabs" role="tablist" aria-label="下载与计算分区">
        <button
          type="button"
          role="tab"
          aria-selected={activeTab === 'download'}
          className={`download-compute-tab${activeTab === 'download' ? ' is-active' : ''}`}
          onClick={() => setActiveTab('download')}
        >
          数据下载与检测
        </button>
        <button
          type="button"
          role="tab"
          aria-selected={activeTab === 'compute'}
          className={`download-compute-tab${activeTab === 'compute' ? ' is-active' : ''}`}
          onClick={() => setActiveTab('compute')}
        >
          机会触发与相似度
        </button>
        <button
          type="button"
          role="tab"
          aria-selected={activeTab === 'maintenance'}
          className={`download-compute-tab${activeTab === 'maintenance' ? ' is-active' : ''}`}
          onClick={() => setActiveTab('maintenance')}
        >
          库维护与指标配置
        </button>
      </nav>

      <div className="download-compute-tab-panel" hidden={activeTab !== 'download'}>
        <DataDownloadPage
          ref={downloadPageRef}
          mergedMode
          sharedToken={sharedToken}
          onSharedTokenChange={setSharedToken}
          hideSharedTokenSection
          syncFiveDayIntraday={syncFiveDayIntraday}
          onSyncFiveDayIntradayChange={setSyncFiveDayIntraday}
          onFiveDayProgressChange={setFiveDayProgress}
          onMainTaskComplete={() => {
            if (!dailyWorkflowRunningRef.current) {
              void refreshDailyCompletion()
              setRankingStatusRefreshSignal((current) => current + 1)
            }
          }}
        />
      </div>

      <div className="download-compute-tab-panel" hidden={activeTab === 'download'}>
        <RankingComputePage
          ref={rankingPageRef}
          mergedMode
          sectionMode={activeTab === 'maintenance' ? 'maintenance' : 'compute'}
          statusRefreshSignal={rankingStatusRefreshSignal}
          onMainTaskComplete={() => {
            if (!dailyWorkflowRunningRef.current) {
              void refreshDailyCompletion()
            }
          }}
        />
      </div>
    </div>
  )
}
