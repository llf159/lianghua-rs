import { useCallback, useEffect, useRef, useState } from 'react'
import {
  MANAGED_SOURCE_FILES,
  clearManagedSourceData,
  exportManagedCacheData,
  exportManagedSourceFile,
  exportManagedSourceDirectory,
  importManagedCacheData,
  importManagedSourceDirectory,
  importManagedSourceFile,
  importManagedSourceZip,
  inspectManagedSourceStatus,
  isDirectoryImportSupported,
  manageFiveDayIntradayCache,
  manageVolumeRatioCache,
  removeManagedSourceFile,
  type FiveDayIntradayCacheStatus,
  type ManagedSourceImportProgress,
  type ManagedSourceImportProgressCallback,
  type ManagedSourceDirectoryImportResult,
  type ManagedSourceFileId,
  type ManagedSourceStatus,
  type VolumeRatioCacheStatus,
} from '../../apis/managedSource'
import ConfirmDialog from '../../shared/ConfirmDialog'
import './css/DataImportPage.css'
import CloudSyncPanel from './components/CloudSyncPanel'

type BusyAction =
  | 'idle'
  | 'loading'
  | 'importing-dir'
  | 'importing-zip'
  | 'exporting'
  | 'exporting-cache'
  | 'importing-cache'
  | 'clearing'
  | 'clearing-volume-ratio'
  | 'clearing-five-day-intraday'
  | `deleting-file:${ManagedSourceFileId}`
  | `exporting-file:${ManagedSourceFileId}`
  | `file:${ManagedSourceFileId}`

const MANAGED_SOURCE_FILE_GROUPS = [
  {
    id: 'base',
    label: '基础数据',
    description: '行情、证券基础信息、交易日历与概念映射。',
    fileIds: ['source-db', 'stock-list', 'trade-calendar', 'ths-concepts'],
  },
  {
    id: 'derived',
    label: '下载与计算产物',
    description: '龙虎榜、评分、走势相似度、概念表现及筹码计算结果。',
    fileIds: ['dragon-tiger-db', 'company-fundamentals-db', 'shareholder-counts-db', 'result-db', 'similarity-db', 'concept-performance-db', 'cyq-db', 'cyq-chen-db'],
  },
  {
    id: 'config',
    label: '配置与策略',
    description: '指标、图表及策略配置；策略内容仍在对应策略页维护。',
    fileIds: ['indicator-config', 'chart-indicator-config', 'score-rule', 'chip-change-rule'],
  },
] as const satisfies ReadonlyArray<{
  id: string
  label: string
  description: string
  fileIds: readonly ManagedSourceFileId[]
}>

function formatImportTime(value: string | null) {
  if (!value) {
    return '暂无导入记录'
  }

  const date = new Date(value)
  if (Number.isNaN(date.getTime())) {
    return value
  }

  return date.toLocaleString()
}

function formatBytes(value: number | null) {
  if (value === null || !Number.isFinite(value) || value < 0) {
    return '--'
  }

  const units = ['B', 'KB', 'MB', 'GB', 'TB']
  let current = value
  let unitIndex = 0

  while (current >= 1024 && unitIndex < units.length - 1) {
    current /= 1024
    unitIndex += 1
  }

  return `${current.toFixed(unitIndex === 0 ? 0 : 1)} ${units[unitIndex]}`
}

function buildDirectoryImportNotice(result: ManagedSourceDirectoryImportResult) {
  const missingLabels = result.missingFileIds
    .map((fileId) => MANAGED_SOURCE_FILES.find((item) => item.id === fileId)?.label ?? fileId)
    .join('、')

  if (result.importedFileIds.length === 0) {
    return `扫描完成，但目录里没有找到可导入文件: ${result.scannedPath}`
  }

  if (result.missingFileIds.length === 0) {
    return `目录扫描完成，已导入 ${result.importedFileIds.length} 个文件: ${result.scannedPath}`
  }

  return `目录扫描完成，已导入 ${result.importedFileIds.length} 个文件；仍缺少 ${missingLabels}: ${result.scannedPath}`
}

function findManagedSourceFileLabel(targetRelativePath: string) {
  const normalizedTargetPath = targetRelativePath.replace(/\\/g, '/').trim()
  return (
    MANAGED_SOURCE_FILES.find(
      (item) =>
        normalizedTargetPath === item.targetRelativePathSuffix ||
        normalizedTargetPath.endsWith(`/${item.targetRelativePathSuffix}`),
    )?.label ?? targetRelativePath
  )
}

export default function DataImportPage() {
  const directoryImportSupported = isDirectoryImportSupported()
  const isMobileClient = !directoryImportSupported
  const visibleManagedFiles = MANAGED_SOURCE_FILES
  const [status, setStatus] = useState<ManagedSourceStatus | null>(null)
  const [cloudBusy, setCloudBusy] = useState(false)
  const [busyAction, setBusyAction] = useState<BusyAction>('loading')
  const [notice, setNotice] = useState('')
  const [error, setError] = useState('')
  const [volumeRatioCache, setVolumeRatioCache] = useState<VolumeRatioCacheStatus | null>(null)
  const [volumeRatioCacheError, setVolumeRatioCacheError] = useState('')
  const [confirmClearVolumeRatio, setConfirmClearVolumeRatio] = useState(false)
  const [fiveDayCache, setFiveDayCache] = useState<FiveDayIntradayCacheStatus | null>(null)
  const [fiveDayCacheError, setFiveDayCacheError] = useState('')
  const [confirmClearFiveDay, setConfirmClearFiveDay] = useState(false)
  const activeImportSessionRef = useRef<number | null>(null)
  const nextImportSessionRef = useRef(0)
  const busyActionRef = useRef<BusyAction>('loading')

  const inspectStatusWithTimeout = useCallback(async () => {
    const STATUS_TIMEOUT_MS = 20_000
    return await Promise.race([
      inspectManagedSourceStatus().then(async (nextStatus) => {
        try {
          setVolumeRatioCache(await manageVolumeRatioCache())
          setVolumeRatioCacheError('')
        } catch (cacheError) {
          setVolumeRatioCache(null)
          setVolumeRatioCacheError(String(cacheError))
        }
        try {
          setFiveDayCache(await manageFiveDayIntradayCache())
          setFiveDayCacheError('')
        } catch (cacheError) {
          setFiveDayCache(null)
          setFiveDayCacheError(String(cacheError))
        }
        return nextStatus
      }),
      new Promise<never>((_, reject) => {
        setTimeout(() => {
          reject(new Error('读取状态超时，请重试'))
        }, STATUS_TIMEOUT_MS)
      }),
    ])
  }, [])

  const importedCount = status?.items.filter((item) => item.isImported).length ?? 0
  const visibleStatusItems = status?.items ?? []
  const isBusy = cloudBusy || busyAction !== 'idle'

  const updateBusyAction = useCallback((nextBusyAction: BusyAction) => {
    busyActionRef.current = nextBusyAction
    setBusyAction(nextBusyAction)
  }, [])

  useEffect(() => {
    busyActionRef.current = busyAction
  }, [busyAction])

  function applyStatus(nextStatus: ManagedSourceStatus) {
    setStatus(nextStatus)
  }

  function onImportProgress(progress: ManagedSourceImportProgress) {
    const fileLabel = findManagedSourceFileLabel(progress.targetRelativePath)

    if (progress.phase === 'failed') {
      setNotice('')
      setError(`${fileLabel} 导入失败: ${progress.error ?? '未知错误'}`)
      return
    }

    if (progress.phase === 'completed') {
      const totalText = progress.totalBytes ? ` / ${formatBytes(progress.totalBytes)}` : ''
      setNotice(`${fileLabel} 导入完成，已复制 ${formatBytes(progress.bytesCopied)}${totalText}。`)
      return
    }

    if (progress.phase === 'progress' || progress.phase === 'started') {
      const totalText = progress.totalBytes ? ` / ${formatBytes(progress.totalBytes)}` : ''
      const copiedText = formatBytes(progress.bytesCopied)
      setNotice(`${fileLabel} 导入中，已复制 ${copiedText}${totalText}。大文件会持续一段时间。`)
    }
  }

  const reconcileStatus = useCallback((nextStatus: ManagedSourceStatus) => {
    applyStatus(nextStatus)
    setNotice((currentNotice) => {
      if (busyActionRef.current !== 'idle') {
        return currentNotice
      }
      return currentNotice.includes('导入中') ? '' : currentNotice
    })
  }, [])

  async function runAction<T>(
    nextBusyAction: BusyAction,
    errorPrefix: string,
    task: () => Promise<T>,
  ) {
    updateBusyAction(nextBusyAction)
    setError('')
    setNotice('')

    try {
      return await task()
    } catch (actionError) {
      setNotice('')
      setError(`${errorPrefix}: ${String(actionError)}`)
      return null
    } finally {
      updateBusyAction('idle')
    }
  }

  async function runImportAction<T>(
    nextBusyAction: Extract<BusyAction, 'importing-dir' | `file:${ManagedSourceFileId}`>,
    errorPrefix: string,
    task: (onProgress: ManagedSourceImportProgressCallback) => Promise<T>,
  ) {
    const importSessionId = nextImportSessionRef.current + 1
    nextImportSessionRef.current = importSessionId
    activeImportSessionRef.current = importSessionId

    const progressHandler: ManagedSourceImportProgressCallback = (progress) => {
      if (activeImportSessionRef.current !== importSessionId) {
        return
      }
      onImportProgress(progress)
    }

    try {
      return await runAction(nextBusyAction, errorPrefix, () => task(progressHandler))
    } finally {
      if (activeImportSessionRef.current === importSessionId) {
        activeImportSessionRef.current = null
      }
    }
  }

  useEffect(() => {
    let cancelled = false

    const load = async () => {
      updateBusyAction('loading')
      try {
        const nextStatus = await inspectStatusWithTimeout()
        if (cancelled) {
          return
        }
        reconcileStatus(nextStatus)
        setError('')
      } catch (loadError) {
        if (!cancelled) {
          setError(`读取数据管理状态失败: ${String(loadError)}`)
        }
      } finally {
        if (!cancelled) {
          updateBusyAction('idle')
        }
      }
    }

    void load()
    return () => {
      cancelled = true
    }
  }, [inspectStatusWithTimeout, reconcileStatus, updateBusyAction])

  useEffect(() => {
    let cancelled = false

    const refreshWhenVisible = async () => {
      try {
        const nextStatus = await inspectStatusWithTimeout()
        if (cancelled) {
          return
        }
        reconcileStatus(nextStatus)
      } catch {
        // Ignore refresh failures when tab visibility changes.
      }
    }

    const handleFocus = () => {
      void refreshWhenVisible()
    }
    const handleVisibilityChange = () => {
      if (document.visibilityState === 'visible') {
        void refreshWhenVisible()
      }
    }

    window.addEventListener('focus', handleFocus)
    document.addEventListener('visibilitychange', handleVisibilityChange)
    return () => {
      cancelled = true
      window.removeEventListener('focus', handleFocus)
      document.removeEventListener('visibilitychange', handleVisibilityChange)
    }
  }, [inspectStatusWithTimeout, reconcileStatus])

  async function onRefresh() {
    const nextStatus = await runAction('loading', '刷新导入状态失败', () =>
      inspectStatusWithTimeout(),
    )
    if (!nextStatus) {
      return
    }

    reconcileStatus(nextStatus)
    setNotice('')
  }

  async function onImportDirectory() {
    const result = await runImportAction('importing-dir', '目录扫描导入失败', (progressHandler) =>
      importManagedSourceDirectory(undefined, progressHandler),
    )
    if (!result) {
      return
    }

    applyStatus(result.status)
    setNotice(buildDirectoryImportNotice(result))
  }

  async function onImportZip() {
    const result = await runAction('importing-zip', '压缩包导入失败', () => importManagedSourceZip())
    if (!result) {
      return
    }

    const refreshedStatus = await inspectStatusWithTimeout()
    applyStatus(refreshedStatus)
    setNotice(`压缩包导入完成，已解压 ${result.extractedFileCount} 个文件: ${result.importedPath}`)
  }

  async function onImportFile(fileId: ManagedSourceFileId) {
    const nextStatus = await runImportAction(`file:${fileId}`, '手动导入失败', (progressHandler) =>
      importManagedSourceFile(fileId, undefined, progressHandler),
    )
    if (!nextStatus) {
      return
    }

    applyStatus(nextStatus)
    const fileLabel = MANAGED_SOURCE_FILES.find((item) => item.id === fileId)?.label ?? fileId
    setNotice(`${fileLabel} 导入完成。`)
  }

  async function onClearImportedData() {
    const nextStatus = await runAction('clearing', '清空导入目录失败', () =>
      clearManagedSourceData(),
    )
    if (!nextStatus) {
      return
    }

    applyStatus(nextStatus)
    setNotice('当前数据仓库目录下的导入文件已清空。')
  }

  async function onDeleteFile(fileId: ManagedSourceFileId) {
    const nextStatus = await runAction(`deleting-file:${fileId}`, '删除文件失败', () =>
      removeManagedSourceFile(fileId),
    )
    if (!nextStatus) {
      return
    }

    applyStatus(nextStatus)
    const fileLabel = MANAGED_SOURCE_FILES.find((item) => item.id === fileId)?.label ?? fileId
    setNotice(`${fileLabel} 已从当前数据仓库目录删除。`)
  }

  async function onExportFile(fileId: ManagedSourceFileId) {
    const result = await runAction(`exporting-file:${fileId}`, '导出文件失败', () =>
      exportManagedSourceFile(fileId),
    )
    if (!result) {
      return
    }

    const fileLabel = MANAGED_SOURCE_FILES.find((item) => item.id === fileId)?.label ?? fileId
    setNotice(`${fileLabel} 已导出到 ${result.exportedPath}`)
  }

  async function onExportData() {
    const result = await runAction('exporting', '导出数据失败', () => exportManagedSourceDirectory())
    if (!result) {
      return
    }

    setNotice(`已导出 ${result.fileCount} 个文件到 ${result.exportedPath}`)
  }

  async function onExportCacheData() {
    const result = await runAction('exporting-cache', '导出缓存失败', () => exportManagedCacheData())
    if (!result) {
      return
    }

    setNotice(
      `已导出本地缓存到 ${result.exportedPath}，包含 localStorage ${result.localStorageCount} 项、sessionStorage ${result.sessionStorageCount} 项。`,
    )
  }

  async function onImportCacheData() {
    const result = await runAction('importing-cache', '导入缓存失败', () => importManagedCacheData())
    if (!result) {
      return
    }

    const refreshedStatus = await inspectStatusWithTimeout()
    applyStatus(refreshedStatus)
    setNotice(
      `已导入本地缓存 ${result.importedPath}，写入 localStorage ${result.localStorageCount} 项、sessionStorage ${result.sessionStorageCount} 项。`,
    )
  }

  async function onClearVolumeRatioCache() {
    const nextStatus = await runAction('clearing-volume-ratio', '清空量比数据失败', () =>
      manageVolumeRatioCache(true),
    )
    if (!nextStatus) return
    setVolumeRatioCache(nextStatus)
    setVolumeRatioCacheError('')
    setConfirmClearVolumeRatio(false)
    setNotice('量比缓存已清空，后台拉取已停止。更新原始数据后，可到实时监控页重新开启量比拉取。')
  }

  async function onClearFiveDayCache() {
    const nextStatus = await runAction('clearing-five-day-intraday', '清空五日分钟库失败', () =>
      manageFiveDayIntradayCache(true),
    )
    if (!nextStatus) return
    setFiveDayCache(nextStatus)
    setFiveDayCacheError('')
    setConfirmClearFiveDay(false)
    setNotice('五日分钟库已清空，可在盘后到数据下载页重新同步五日分钟数据。')
  }

  return (
    <div className="settings-page">
      <CloudSyncPanel disabled={busyAction !== 'idle'} onBusyChange={setCloudBusy} onSynced={() => void onRefresh()} />
      <section className="settings-card">
        <div className="settings-head">
          <div>
            <h2 className="settings-title">数据管理</h2>
          </div>

          <div className="settings-actions">
            <button className="settings-secondary-btn" type="button" onClick={() => void onRefresh()} disabled={isBusy}>
              {busyAction === 'loading' ? '刷新中...' : '刷新状态'}
            </button>
            <button className="settings-secondary-btn" type="button" onClick={() => void onExportData()} disabled={isBusy}>
              {busyAction === 'exporting' ? '导出中...' : (isMobileClient ? '导出当前目录 ZIP' : '一键导出当前目录')}
            </button>
            <button className="settings-secondary-btn" type="button" onClick={() => void onExportCacheData()} disabled={isBusy}>
              {busyAction === 'exporting-cache' ? '导出中...' : '导出缓存数据'}
            </button>
            <button className="settings-secondary-btn" type="button" onClick={() => void onImportCacheData()} disabled={isBusy}>
              {busyAction === 'importing-cache' ? '导入中...' : '导入缓存数据'}
            </button>
            <button className="settings-danger-btn" type="button" onClick={() => void onClearImportedData()} disabled={isBusy}>
              {busyAction === 'clearing' ? '清空中...' : '清空当前目录'}
            </button>
          </div>
        </div>

        <div className="settings-summary-grid">
          <div className="settings-summary-item">
            <span>当前状态</span>
            <strong>{status ? (visibleStatusItems.every((item) => item.isImported) ? '数据已齐备' : '仍有缺失文件') : '读取中...'}</strong>
          </div>
          <div className="settings-summary-item">
            <span>已导入数量</span>
            <strong>
              {status ? `${importedCount} / ${visibleManagedFiles.length}` : '读取中...'}
            </strong>
          </div>
          <div className="settings-summary-item">
            <span>最近导入时间</span>
            <strong>{formatImportTime(status?.importedAt ?? null)}</strong>
          </div>
        </div>

        <div className="settings-path-layout">
          <div className="settings-field settings-field-actions">
            <span>导入操作</span>
            <div className="settings-inline-actions">
              <button
                className="settings-primary-btn settings-primary-btn-alt"
                type="button"
                onClick={() => void onImportDirectory()}
                disabled={isBusy || !directoryImportSupported}
              >
                {busyAction === 'importing-dir' ? '扫描中...' : '扫描目录并导入'}
              </button>
              <button
                className="settings-primary-btn"
                type="button"
                onClick={() => void onImportZip()}
                disabled={isBusy}
              >
                {busyAction === 'importing-zip' ? '导入中...' : '从压缩包导入'}
              </button>
            </div>
            <small>
              {directoryImportSupported
                ? '程序写入当前数据仓库目录的 source 子目录；压缩包导入适用于“导出当前目录 ZIP”生成的文件'
                : '当前平台不支持文件夹选择，可使用压缩包导入或下方逐个导入。'}
            </small>
          </div>
        </div>

        {notice ? <div className="settings-notice">{notice}</div> : null}
        {error ? <div className="settings-error">{error}</div> : null}
      </section>

      <section className="settings-card">
        <div className="settings-section-head">
          <div>
            <h3 className="settings-subtitle-head">量比数据</h3>
            <p className="settings-section-note">当天的量比分时基准与开盘高点。更新原始行情库后，可清空旧缓存再重新拉取。</p>
          </div>
          <button
            className="settings-danger-btn"
            type="button"
            onClick={() => setConfirmClearVolumeRatio(true)}
            disabled={isBusy || (!volumeRatioCache?.exists && !volumeRatioCacheError)}
          >
            {busyAction === 'clearing-volume-ratio' ? '清空中...' : '清空量比数据'}
          </button>
        </div>
        <div className="settings-summary-grid">
          <div className="settings-summary-item">
            <span>缓存日期</span>
            <strong>{volumeRatioCache?.trade_dates.join('、') || '暂无数据'}</strong>
          </div>
          <div className="settings-summary-item">
            <span>已缓存股票</span>
            <strong>{volumeRatioCache ? `${volumeRatioCache.stock_count} 只` : '--'}</strong>
          </div>
          <div className="settings-summary-item">
            <span>占用空间</span>
            <strong>{formatBytes(volumeRatioCache?.size_bytes ?? null)}</strong>
          </div>
          <div className="settings-summary-item settings-summary-item-wide">
            <span>缓存路径</span>
            <strong className="settings-path-value">{volumeRatioCache?.path ?? '--'}</strong>
          </div>
        </div>
        {volumeRatioCacheError ? <div className="settings-error">读取量比数据失败：{volumeRatioCacheError}</div> : null}

        <div className="settings-section-head" style={{ marginTop: 18, paddingTop: 16, borderTop: '1px solid #e2e8f0' }}>
          <div>
            <h3 className="settings-subtitle-head">五日分钟库</h3>
            <p className="settings-section-note">全市场持续累积 1 分钟完整 OHLC 行情与分时指标（minute_intraday.db），盘后增量同步。</p>
          </div>
          <button
            className="settings-danger-btn"
            type="button"
            onClick={() => setConfirmClearFiveDay(true)}
            disabled={isBusy || (!fiveDayCache?.exists && !fiveDayCacheError)}
          >
            {busyAction === 'clearing-five-day-intraday' ? '清空中...' : '清空五日分钟库'}
          </button>
        </div>
        <div className="settings-summary-grid">
          <div className="settings-summary-item">
            <span>数据区间</span>
            <strong>
              {fiveDayCache?.exists && fiveDayCache.min_trade_date && fiveDayCache.max_trade_date
                ? `${fiveDayCache.min_trade_date} ~ ${fiveDayCache.max_trade_date}`
                : '暂无数据'}
            </strong>
          </div>
          <div className="settings-summary-item">
            <span>已缓存股票 / 分钟数</span>
            <strong>
              {fiveDayCache ? `${fiveDayCache.stock_count} 只 · ${fiveDayCache.bar_count.toLocaleString()} 条` : '--'}
            </strong>
          </div>
          <div className="settings-summary-item">
            <span>占用空间</span>
            <strong>{formatBytes(fiveDayCache?.size_bytes ?? null)}</strong>
          </div>
          <div className="settings-summary-item settings-summary-item-wide">
            <span>数据库路径</span>
            <strong className="settings-path-value">{fiveDayCache?.path ?? '--'}</strong>
          </div>
        </div>
        {fiveDayCacheError ? <div className="settings-error">读取五日分钟库失败：{fiveDayCacheError}</div> : null}
      </section>

      <section className="settings-card">
        <div className="settings-section-head">
          <h3 className="settings-subtitle-head">文件清单</h3>
        </div>

        <div className="settings-file-groups">
          {MANAGED_SOURCE_FILE_GROUPS.map((group) => (
            <section className="settings-file-group" key={group.id}>
              <div className="settings-file-group-head">
                <h4>{group.label}</h4>
                <p>{group.description}</p>
              </div>
              <div className="settings-file-list">
                {visibleManagedFiles
                  .filter((file) => group.fileIds.some((fileId) => fileId === file.id))
                  .map((file) => {
                    const itemStatus = status?.items.find((item) => item.id === file.id)
                    const isFileBusy = busyAction === `file:${file.id}`
                    const isDeleteBusy = busyAction === `deleting-file:${file.id}`
                    const isExportBusy = busyAction === `exporting-file:${file.id}`
                    return (
                      <article key={file.id} className="settings-file-card">
                        <div className="settings-file-row">
                          <div>
                            <h4>{file.label}</h4>
                            <p>{file.description}</p>
                          </div>
                          <span className={itemStatus?.isImported ? 'settings-badge ok' : 'settings-badge'}>
                            {itemStatus?.isImported ? '已导入' : '缺失'}
                          </span>
                        </div>

                        <div className="settings-file-meta">
                          <span>要求文件名</span>
                          <strong>{file.fileName}</strong>
                        </div>
                        <div className="settings-file-meta">
                          <span>标准源目录示例</span>
                          <strong>{file.expectedSourcePath}</strong>
                        </div>
                        <div className="settings-file-meta">
                          <span>目标路径</span>
                          <strong
                            className="settings-path-value"
                            title={itemStatus?.targetPath ?? ''}
                          >
                            {itemStatus?.targetPath ?? '读取中...'}
                          </strong>
                        </div>

                        <div className="settings-file-actions">
                          <button className="settings-primary-btn" type="button" onClick={() => void onImportFile(file.id)} disabled={isBusy}>
                            {isFileBusy ? '导入中...' : '选择文件导入'}
                          </button>
                          <button
                            className="settings-secondary-btn"
                            type="button"
                            onClick={() => void onExportFile(file.id)}
                            disabled={isBusy || !itemStatus?.isImported}
                          >
                            {isExportBusy ? '导出中...' : '导出文件'}
                          </button>
                          <button
                            className="settings-danger-btn"
                            type="button"
                            onClick={() => void onDeleteFile(file.id)}
                            disabled={isBusy || !itemStatus?.isImported}
                          >
                            {isDeleteBusy ? '删除中...' : '删除文件'}
                          </button>
                        </div>
                      </article>
                    )
                  })}
              </div>
            </section>
          ))}
        </div>
      </section>

      <ConfirmDialog
        open={confirmClearVolumeRatio}
        title="清空量比数据？"
        message="将停止后台拉取并清空量比分时基准与开盘高点。之后需重新开启量比拉取。"
        confirmText="清空"
        danger
        busy={isBusy}
        onConfirm={() => void onClearVolumeRatioCache()}
        onCancel={() => setConfirmClearVolumeRatio(false)}
      />

      <ConfirmDialog
        open={confirmClearFiveDay}
        title="清空五日分钟库？"
        message="将删除 minute_intraday.db 及其分钟明细与已计算的分时指标。之后可在盘后重新下载同步。"
        confirmText="清空"
        danger
        busy={isBusy}
        onConfirm={() => void onClearFiveDayCache()}
        onCancel={() => setConfirmClearFiveDay(false)}
      />
    </div>
  )
}
