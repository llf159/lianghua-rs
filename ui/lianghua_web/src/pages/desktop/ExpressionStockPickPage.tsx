import { useEffect, useMemo, useState } from 'react'
import { useNavigate } from 'react-router-dom'
import { runExpressionStockPick, type StockPickRow } from '../../apis/stockPick'
import {
  buildBoardFilterOptions,
  STOCK_PICK_BOARD_OPTIONS,
  STOCK_PICK_SCOPE_OPTIONS,
  StockPickResultTable,
  formatDateLabel,
} from '../../shared/stockPickShared'
import { isStBoard, useConceptExclusions } from '../../shared/conceptExclusions'
import { useStockPickOutletContext } from './StockPickPage'
import { readJsonStorage, writeJsonStorage } from '../../shared/storage'
import { readStoredDefaultBoardFilter } from '../../shared/defaultBoardFilter'
import {
  INTRADAY_MONITOR_BOARD_FILTER_STORAGE_KEY,
  writeStoredIntradayMonitorWatchlist,
} from '../../shared/intradayMonitorWatchlist'
import { writeStoredChipResearchRoster } from '../../shared/chipResearchWatchlist'
import ExpressionStockPickTemplateManagerModal, {
  type ExpressionStockPickTemplate,
} from './components/ExpressionStockPickTemplateManagerModal'

const DEFAULT_EXPRESSION = ''
const EXPRESSION_STOCK_PICK_STATE_KEY = 'expression-stock-pick-state'
const EXPRESSION_STOCK_PICK_FILTER_STATE_KEY = 'expression-stock-pick-filter-state-v2'
const EXPRESSION_STOCK_PICK_RESULT_STATE_KEY = 'expression-stock-pick-result-state-v2'
const EXPRESSION_STOCK_PICK_TEMPLATE_STORAGE_KEY = 'lh_expression_stock_pick_templates_v1'
const COPY_SEPARATOR_OPTIONS = [
  { label: '逗号 (,)', value: ',' },
  { label: '分号 (;)', value: ';' },
  { label: '竖线 (|)', value: '|' },
  { label: '空格 ( )', value: ' ' },
  { label: '换行 (\\n)', value: '\n' },
] as const

type CopySeparatorOption = (typeof COPY_SEPARATOR_OPTIONS)[number]['value']

type PersistedExpressionStockPickFilterState = {
  board: (typeof STOCK_PICK_BOARD_OPTIONS)[number]
  defaultBoardFilter: (typeof STOCK_PICK_BOARD_OPTIONS)[number]
  referenceTradeDate: string
  startTradeDate: string
  scopeWay: (typeof STOCK_PICK_SCOPE_OPTIONS)[number]
  consecThreshold: string
  expression: string
}

type PersistedExpressionStockPickResultState = {
  rows: StockPickRow[]
  resolvedStartDate: string
  resolvedReferenceTradeDate: string
}

type PersistedExpressionStockPickState = PersistedExpressionStockPickFilterState &
  PersistedExpressionStockPickResultState

type LegacyPersistedExpressionStockPickState = Partial<PersistedExpressionStockPickState> & {
  startDate?: string
  endDate?: string
  resolvedEndDate?: string
  lookbackPeriods?: string
}

function normalizeTemplate(input: unknown): ExpressionStockPickTemplate | null {
  if (!input || typeof input !== 'object') return null
  const item = input as Record<string, unknown>
  if (typeof item.id !== 'string') return null
  if (typeof item.name !== 'string') return null
  if (typeof item.expression !== 'string') return null
  return {
    id: item.id,
    name: item.name,
    expression: item.expression,
  }
}

function toIsoDate(value: string) {
  const digits = value.trim().replaceAll('-', '')
  if (digits.length !== 8) return ''
  return `${digits.slice(0, 4)}-${digits.slice(4, 6)}-${digits.slice(6, 8)}`
}

function fromIsoDate(value: string) {
  return value.trim().replaceAll('-', '')
}

function resolveTradeDateOnOrBefore(tradeDates: string[], targetYmd: string) {
  if (!targetYmd || tradeDates.length === 0) return targetYmd
  let best = ''
  let earliest = tradeDates[0]
  for (const d of tradeDates) {
    if (d < earliest) earliest = d
    if (d <= targetYmd && d > best) {
      best = d
    }
  }
  return best || earliest
}

function buildStockCodeText(
  rows: StockPickRow[],
  withSuffix: boolean,
  separator: CopySeparatorOption,
) {
  return rows
    .map((row) => row.ts_code.trim())
    .filter((value) => value.length > 0)
    .map((value) => {
      if (withSuffix) {
        return value
      }
      const [codeOnly] = value.split('.')
      return codeOnly ?? value
    })
    .join(separator)
}

export default function ExpressionStockPickPage() {
  const navigate = useNavigate()
  const { sourcePath, tradeDateOptions, latestTradeDate, optionsLoading } = useStockPickOutletContext()
  const { excludeStBoard } = useConceptExclusions()
  const persistedState = useMemo(() => {
    const storage = window.sessionStorage
    const parsed = readJsonStorage<LegacyPersistedExpressionStockPickState>(
      storage,
      EXPRESSION_STOCK_PICK_STATE_KEY,
    )
    const filterState = readJsonStorage<Partial<PersistedExpressionStockPickFilterState>>(
      storage,
      EXPRESSION_STOCK_PICK_FILTER_STATE_KEY,
    )
    const resultState = readJsonStorage<Partial<PersistedExpressionStockPickResultState>>(
      storage,
      EXPRESSION_STOCK_PICK_RESULT_STATE_KEY,
    )
    const merged = {
      ...parsed,
      ...filterState,
      ...resultState,
    }

    if (!merged || typeof merged !== 'object') {
      return null
    }

    return {
      board:
        merged.defaultBoardFilter === readStoredDefaultBoardFilter() &&
        merged.board && STOCK_PICK_BOARD_OPTIONS.includes(merged.board)
          ? merged.board
          : readStoredDefaultBoardFilter(),
      defaultBoardFilter: readStoredDefaultBoardFilter(),
      referenceTradeDate:
        typeof merged.referenceTradeDate === 'string'
          ? merged.referenceTradeDate
          : typeof merged.endDate === 'string'
            ? merged.endDate
            : '',
      startTradeDate:
        typeof merged.startTradeDate === 'string'
          ? merged.startTradeDate
          : typeof merged.startDate === 'string'
            ? merged.startDate
            : '',
      scopeWay:
        merged.scopeWay && STOCK_PICK_SCOPE_OPTIONS.includes(merged.scopeWay)
          ? merged.scopeWay
          : 'LAST',
      consecThreshold: typeof merged.consecThreshold === 'string' ? merged.consecThreshold : '2',
      expression: typeof merged.expression === 'string' ? merged.expression : DEFAULT_EXPRESSION,
      rows: Array.isArray(merged.rows) ? merged.rows : [],
      resolvedStartDate: typeof merged.resolvedStartDate === 'string' ? merged.resolvedStartDate : '',
      resolvedReferenceTradeDate:
        typeof merged.resolvedReferenceTradeDate === 'string'
          ? merged.resolvedReferenceTradeDate
          : typeof merged.resolvedEndDate === 'string'
            ? merged.resolvedEndDate
            : '',
    } satisfies PersistedExpressionStockPickState
  }, [])
  const persistedTemplates = useMemo(() => {
    const parsed = readJsonStorage<unknown>(
      window.localStorage,
      EXPRESSION_STOCK_PICK_TEMPLATE_STORAGE_KEY,
    )
    if (!Array.isArray(parsed)) {
      return []
    }
    return parsed
      .map(normalizeTemplate)
      .filter((item): item is ExpressionStockPickTemplate => item !== null)
  }, [])
  const [board, setBoard] = useState<(typeof STOCK_PICK_BOARD_OPTIONS)[number]>(
    () => persistedState?.board ?? readStoredDefaultBoardFilter(),
  )
  const [referenceTradeDate, setReferenceTradeDate] = useState(() => persistedState?.referenceTradeDate ?? '')
  const [startTradeDate, setStartTradeDate] = useState(() => persistedState?.startTradeDate ?? '')
  const [scopeWay, setScopeWay] = useState<(typeof STOCK_PICK_SCOPE_OPTIONS)[number]>(() => persistedState?.scopeWay ?? 'LAST')
  const [consecThreshold, setConsecThreshold] = useState(() => persistedState?.consecThreshold ?? '2')
  const [expression, setExpression] = useState(() => persistedState?.expression ?? DEFAULT_EXPRESSION)
  const [rows, setRows] = useState<StockPickRow[]>(() => persistedState?.rows ?? [])
  const [resolvedStartDate, setResolvedStartDate] = useState(() => persistedState?.resolvedStartDate ?? '')
  const [resolvedReferenceTradeDate, setResolvedReferenceTradeDate] = useState(
    () => persistedState?.resolvedReferenceTradeDate ?? '',
  )
  const [loading, setLoading] = useState(false)
  const [error, setError] = useState('')
  const [copyWithSuffix, setCopyWithSuffix] = useState(true)
  const [copySeparator, setCopySeparator] = useState<CopySeparatorOption>(',')
  const [copyNotice, setCopyNotice] = useState('')
  const [copySucceeded, setCopySucceeded] = useState(false)
  const [templates, setTemplates] = useState<ExpressionStockPickTemplate[]>(
    () => persistedTemplates,
  )
  const [selectedTemplateId, setSelectedTemplateId] = useState('')
  const [templateModalOpen, setTemplateModalOpen] = useState(false)
  const [templateNotice, setTemplateNotice] = useState('')
  const boardOptions = useMemo(
    () => buildBoardFilterOptions(STOCK_PICK_BOARD_OPTIONS, excludeStBoard),
    [excludeStBoard],
  )
  useEffect(() => {
    if (!latestTradeDate) {
      return
    }
    setReferenceTradeDate((current) => current || latestTradeDate)
  }, [latestTradeDate])

  useEffect(() => {
    if (excludeStBoard && isStBoard(board)) {
      setBoard('全部')
    }
  }, [board, excludeStBoard])

  const { earliestTradeDate, latestAvailableTradeDate } = useMemo(() => {
    if (tradeDateOptions.length === 0) {
      return { earliestTradeDate: '', latestAvailableTradeDate: latestTradeDate || '' }
    }
    let min = tradeDateOptions[0]
    let max = tradeDateOptions[0]
    for (const d of tradeDateOptions) {
      if (d < min) min = d
      if (d > max) max = d
    }
    return { earliestTradeDate: min, latestAvailableTradeDate: max }
  }, [tradeDateOptions, latestTradeDate])

  const effectiveStartTradeDate = useMemo(() => {
    if (startTradeDate && (!referenceTradeDate || startTradeDate <= referenceTradeDate)) {
      return startTradeDate
    }
    return referenceTradeDate
  }, [startTradeDate, referenceTradeDate])

  const selectedLookbackPeriods = useMemo(() => {
    if (!referenceTradeDate || !effectiveStartTradeDate || tradeDateOptions.length === 0) {
      return 1
    }
    let count = 0
    for (const d of tradeDateOptions) {
      if (d >= effectiveStartTradeDate && d <= referenceTradeDate) {
        count += 1
      }
    }
    return Math.max(1, count)
  }, [tradeDateOptions, referenceTradeDate, effectiveStartTradeDate])

  useEffect(() => {
    writeJsonStorage(
      window.sessionStorage,
      EXPRESSION_STOCK_PICK_FILTER_STATE_KEY,
      {
        board,
        defaultBoardFilter: readStoredDefaultBoardFilter(),
        referenceTradeDate,
        startTradeDate: effectiveStartTradeDate,
        scopeWay,
        consecThreshold,
        expression,
      } satisfies PersistedExpressionStockPickFilterState,
    )
  }, [board, referenceTradeDate, effectiveStartTradeDate, scopeWay, consecThreshold, expression])

  useEffect(() => {
    writeJsonStorage(
      window.sessionStorage,
      EXPRESSION_STOCK_PICK_RESULT_STATE_KEY,
      {
        rows,
        resolvedStartDate,
        resolvedReferenceTradeDate,
      } satisfies PersistedExpressionStockPickResultState,
    )
  }, [rows, resolvedStartDate, resolvedReferenceTradeDate])

  useEffect(() => {
    writeJsonStorage(
      window.localStorage,
      EXPRESSION_STOCK_PICK_TEMPLATE_STORAGE_KEY,
      templates,
    )
  }, [templates])

  useEffect(() => {
    if (
      selectedTemplateId !== '' &&
      !templates.some((item) => item.id === selectedTemplateId)
    ) {
      setSelectedTemplateId('')
    }
  }, [selectedTemplateId, templates])

  useEffect(() => {
    if (!copySucceeded) {
      return
    }

    const timer = window.setTimeout(() => setCopySucceeded(false), 1400)
    return () => window.clearTimeout(timer)
  }, [copySucceeded])

  async function onRun() {
    if (!sourcePath.trim()) {
      setError('当前数据目录为空。')
      return
    }

    setLoading(true)
    setError('')
    try {
      const result = await runExpressionStockPick({
        sourcePath,
        board,
        excludeStBoard: excludeStBoard || undefined,
        referenceTradeDate,
        lookbackPeriods: scopeWay === 'LAST' ? undefined : selectedLookbackPeriods,
        scopeWay,
        expression,
        consecThreshold: scopeWay === 'CONSEC' ? Number(consecThreshold) : undefined,
      })
      setRows(result.rows ?? [])
      setResolvedStartDate(result.resolved_start_date ?? '')
      setResolvedReferenceTradeDate(result.resolved_end_date ?? referenceTradeDate)
    } catch (runError) {
      setRows([])
      setResolvedStartDate('')
      setResolvedReferenceTradeDate('')
      setError(`表达式选股失败: ${String(runError)}`)
    } finally {
      setLoading(false)
    }
  }

  function onSelectTemplate(templateId: string) {
    setSelectedTemplateId(templateId)
    if (templateId === '') {
      setTemplateNotice('')
      return
    }

    const template = templates.find((item) => item.id === templateId)
    if (!template) {
      setTemplateNotice('')
      return
    }

    setExpression(template.expression)
    setError('')
    setTemplateNotice(`已套用模板：${template.name}`)
  }

  function onTemplateRemoved(templateId: string) {
    if (selectedTemplateId === templateId) {
      setSelectedTemplateId('')
    }
  }

  async function onCopyStockCodes() {
    const text = buildStockCodeText(rows, copyWithSuffix, copySeparator)
    if (text.length === 0) {
      setCopySucceeded(false)
      setCopyNotice('当前没有可复制的股票代码。')
      return
    }

    try {
      if (typeof navigator !== 'undefined' && navigator.clipboard?.writeText) {
        await navigator.clipboard.writeText(text)
      } else if (typeof document !== 'undefined') {
        const textarea = document.createElement('textarea')
        textarea.value = text
        textarea.setAttribute('readonly', 'true')
        textarea.style.position = 'absolute'
        textarea.style.left = '-9999px'
        document.body.appendChild(textarea)
        textarea.select()
        document.execCommand('copy')
        document.body.removeChild(textarea)
      } else {
        throw new Error('当前环境不支持复制')
      }

      setCopySucceeded(true)
      setCopyNotice('')
    } catch (copyError) {
      setCopySucceeded(false)
      setCopyNotice(`复制失败: ${String(copyError)}`)
    }
  }

  function onImportToIntradayMonitor() {
    const text = buildStockCodeText(rows, copyWithSuffix, copySeparator)
    if (text.length === 0) {
      setCopySucceeded(false)
      setCopyNotice('当前没有可导入的股票代码。')
      return
    }

    writeStoredIntradayMonitorWatchlist(
      buildStockCodeText(rows, true, ' ').split(/\s+/),
    )
    try {
      localStorage.setItem(INTRADAY_MONITOR_BOARD_FILTER_STORAGE_KEY, '自选')
    } catch {
      // localStorage unavailable
    }
    navigate('/intraday-monitor')
  }

  function onImportToChipResearch() {
    if (rows.length === 0) {
      setCopySucceeded(false)
      setCopyNotice('当前没有可导入的股票。')
      return
    }

    const fallbackDate = (resolvedReferenceTradeDate || referenceTradeDate || '').replaceAll('-', '')
    writeStoredChipResearchRoster({
      items: rows.map((row) => ({
        tsCode: row.ts_code,
        name: row.name?.trim() || row.ts_code,
        board: row.board,
        concept: row.concept ?? '',
        triggerTradeDate: (row.latest_trigger_trade_date || fallbackDate).replaceAll('-', ''),
        pickNote: row.pick_note,
      })),
      importedAt: new Date().toISOString(),
      expression,
      scopeWay,
      board,
      referenceTradeDate: (referenceTradeDate || '').replaceAll('-', ''),
      resolvedStartDate: (resolvedStartDate || '').replaceAll('-', ''),
      resolvedEndDate: (resolvedReferenceTradeDate || '').replaceAll('-', ''),
    })
    navigate('/research/chip?mode=roster')
  }

  return (
    <section className="stock-pick-card">
      <div className="stock-pick-section-head">
        <div>
          <h3 className="stock-pick-subtitle">表达式选股</h3>
        </div>
      </div>

      <div className="stock-pick-form-grid stock-pick-form-grid-expression">
        <label className="stock-pick-field">
          <span>选股范围</span>
          <select value={board} onChange={(event) => setBoard(event.target.value as typeof board)} disabled={optionsLoading}>
            {boardOptions.map((item) => (
              <option key={item} value={item}>
                {item}
              </option>
            ))}
          </select>
        </label>

        <label className="stock-pick-field">
          <span>参考日</span>
          <input
            type="date"
            value={toIsoDate(referenceTradeDate)}
            min={toIsoDate(earliestTradeDate) || undefined}
            max={toIsoDate(latestAvailableTradeDate) || undefined}
            onChange={(event) => {
              const picked = fromIsoDate(event.target.value)
              if (picked.length !== 8) return
              const nextRef = resolveTradeDateOnOrBefore(tradeDateOptions, picked)
              setReferenceTradeDate(nextRef)
              if (startTradeDate && startTradeDate > nextRef) {
                setStartTradeDate(nextRef)
              }
            }}
            disabled={optionsLoading}
          />
        </label>

        <label className="stock-pick-field">
          <span>选股方法</span>
          <select value={scopeWay} onChange={(event) => setScopeWay(event.target.value as typeof scopeWay)}>
            {STOCK_PICK_SCOPE_OPTIONS.map((item) => (
              <option key={item} value={item}>
                {item}
              </option>
            ))}
          </select>
        </label>

        <label className="stock-pick-field">
          <span>
            选股起始日期
            {scopeWay !== 'LAST' && selectedLookbackPeriods > 0
              ? ` (${selectedLookbackPeriods}交易日)`
              : ''}
          </span>
          <input
            type="date"
            value={toIsoDate(effectiveStartTradeDate)}
            min={toIsoDate(earliestTradeDate) || undefined}
            max={toIsoDate(referenceTradeDate || latestAvailableTradeDate) || undefined}
            onChange={(event) => {
              const picked = fromIsoDate(event.target.value)
              if (picked.length !== 8) return
              setStartTradeDate(
                referenceTradeDate && picked > referenceTradeDate
                  ? referenceTradeDate
                  : picked,
              )
            }}
            disabled={optionsLoading || scopeWay === 'LAST'}
          />
        </label>

        {scopeWay === 'CONSEC' ? (
          <label className="stock-pick-field">
            <span>连续阈值</span>
            <input
              type="number"
              min={1}
              step={1}
              value={consecThreshold}
              onChange={(event) => setConsecThreshold(event.target.value)}
            />
          </label>
        ) : null}

        <label className="stock-pick-field stock-pick-field-span-full">
          <span>表达式</span>
          <textarea value={expression} onChange={(event) => setExpression(event.target.value)} rows={6} />
        </label>
      </div>

      <div className="stock-pick-actions">
        <button
          type="button"
          className="stock-pick-secondary-btn"
          onClick={() => setTemplateModalOpen(true)}
          disabled={loading || optionsLoading}
        >
          模板管理
        </button>
        <label className="stock-pick-template-select">
          <span>表达式模板</span>
          <select
            value={selectedTemplateId}
            onChange={(event) => onSelectTemplate(event.target.value)}
            disabled={loading || optionsLoading || templates.length === 0}
          >
            <option value="">未选择</option>
            {templates.map((template) => (
              <option key={template.id} value={template.id}>
                {template.name}
              </option>
            ))}
          </select>
        </label>
        <button type="button" className="stock-pick-primary-btn" onClick={() => void onRun()} disabled={loading || optionsLoading}>
          {loading ? '选股中...' : '执行选股'}
        </button>
      </div>

      {error ? <div className="stock-pick-message stock-pick-message-error">{error}</div> : null}
      {templateNotice ? <div className="stock-pick-tip">{templateNotice}</div> : null}

      <div className="stock-pick-result-head">
        <strong>结果列表</strong>
        <div className="stock-pick-result-tools">
          {excludeStBoard ? <span>已应用全局条件：排除 ST</span> : null}
          <span>
            共 {rows.length} 只，参考日：{formatDateLabel(resolvedReferenceTradeDate)}
            {resolvedStartDate && resolvedReferenceTradeDate && resolvedStartDate !== resolvedReferenceTradeDate
              ? `，窗口：${formatDateLabel(resolvedStartDate)} ~ ${formatDateLabel(resolvedReferenceTradeDate)}`
              : ''}
          </span>
          <div className="stock-pick-copy-config">
            <div className="stock-pick-copy-setting">
              <span>代码格式</span>
              <div className="stock-pick-copy-toggle" role="group" aria-label="代码格式">
                <button
                  type="button"
                  className={copyWithSuffix ? 'stock-pick-copy-toggle-btn is-active' : 'stock-pick-copy-toggle-btn'}
                  onClick={() => setCopyWithSuffix(true)}
                >
                  带后缀
                </button>
                <button
                  type="button"
                  className={!copyWithSuffix ? 'stock-pick-copy-toggle-btn is-active' : 'stock-pick-copy-toggle-btn'}
                  onClick={() => setCopyWithSuffix(false)}
                >
                  不带后缀
                </button>
              </div>
            </div>
            <label className="stock-pick-copy-setting">
              <span>分隔符</span>
              <select
                className="stock-pick-copy-select"
                value={copySeparator}
                onChange={(event) => setCopySeparator(event.target.value as CopySeparatorOption)}
              >
                {COPY_SEPARATOR_OPTIONS.map((item) => (
                  <option key={item.value} value={item.value}>
                    {item.label}
                  </option>
                ))}
              </select>
            </label>
          </div>
          <div className="stock-pick-result-action-stack">
            <button
              type="button"
              className="stock-pick-chip-btn"
              onClick={onImportToChipResearch}
              disabled={rows.length === 0}
            >
              导入筹码研究名单
            </button>
            <button
              type="button"
              className="stock-pick-chip-btn"
              onClick={onImportToIntradayMonitor}
              disabled={rows.length === 0}
            >
              导入实时监控名单
            </button>
            <button
              type="button"
              className={copySucceeded ? 'stock-pick-chip-btn is-active' : 'stock-pick-chip-btn'}
              onClick={() => void onCopyStockCodes()}
            >
              {copySucceeded ? '已复制' : '复制股票'}
            </button>
          </div>
        </div>
      </div>
      {copyNotice ? <div className="stock-pick-tip">{copyNotice}</div> : null}
      <StockPickResultTable
        rows={rows}
        tradeDate={resolvedReferenceTradeDate}
        intervalStartTradeDate={resolvedStartDate || undefined}
        intervalEndTradeDate={resolvedReferenceTradeDate || undefined}
        sourcePath={sourcePath}
      />
      {templateModalOpen ? (
        <ExpressionStockPickTemplateManagerModal
          open={templateModalOpen}
          sourcePath={sourcePath}
          templates={templates}
          initialExpression={expression}
          onChangeTemplates={setTemplates}
          onTemplateRemoved={onTemplateRemoved}
          onClose={() => setTemplateModalOpen(false)}
        />
      ) : null}
    </section>
  )
}
