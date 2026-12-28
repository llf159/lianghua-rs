import { useEffect, useMemo, useState } from 'react'
import BoardMultiSelect from '../../shared/BoardMultiSelect'
import TradeDateCalendarPicker from '../../shared/TradeDateCalendarPicker'
import { runConceptStockPick, type StockPickRow } from '../../apis/stockPick'
import {
  ConceptSinglePanel,
  ConceptIncludeExcludePanels,
  buildAvailableConceptOptions,
  formatDateLabel,
  normalizeStringArray,
  STOCK_PICK_MATCH_MODE_OPTIONS,
  StockPickResultTable,
  toggleStringSelection,
} from '../../shared/stockPickShared'
import { filterConceptItems, useConceptExclusions } from '../../shared/conceptExclusions'
import { useStockPickOutletContext } from './StockPickPage'
import { readJsonStorage, writeJsonStorage } from '../../shared/storage'
import {
  areBoardSelectionsEqual,
  normalizeBoardSelection,
  readStoredDefaultBoardFilter,
  type BoardCategory,
} from '../../shared/defaultBoardFilter'

const CONCEPT_STOCK_PICK_STATE_KEY = 'concept-stock-pick-state-v1'
const CONCEPT_STOCK_PICK_FILTER_STATE_KEY = 'concept-stock-pick-filter-state-v3'
const CONCEPT_STOCK_PICK_RESULT_STATE_KEY = 'concept-stock-pick-result-state-v2'

type PersistedConceptStockPickFilterState = {
  boards: BoardCategory[]
  board?: string
  defaultBoardFilter: BoardCategory[] | string
  tradeDate: string
  matchMode: (typeof STOCK_PICK_MATCH_MODE_OPTIONS)[number]
  conceptKeyword: string
  industryKeyword: string
  areaKeyword: string
  includeAreas: string[]
  area?: string
  includeIndustries: string[]
  totalMvMinInput: string
  totalMvMaxInput: string
  includeConcepts: string[]
  excludeConcepts: string[]
  selectedConcepts?: string[]
}

type PersistedConceptStockPickResultState = {
  rows: StockPickRow[]
  resolvedTradeDate: string
}

type PersistedConceptStockPickState = PersistedConceptStockPickFilterState &
  PersistedConceptStockPickResultState

function normalizeSingleSelection(values: readonly string[]) {
  return normalizeStringArray(values).slice(0, 1)
}

export default function ConceptStockPickPage() {
  const {
    sourcePath,
    tradeDateOptions,
    latestTradeDate,
    conceptOptions,
    areaOptions,
    industryOptions,
    optionsLoading,
  } = useStockPickOutletContext()
  const { excludedConcepts, excludeStBoard } = useConceptExclusions()
  const persistedState = useMemo(() => {
    const storage = window.sessionStorage
    const parsed = readJsonStorage<Partial<PersistedConceptStockPickState>>(
      storage,
      CONCEPT_STOCK_PICK_STATE_KEY,
    )
    const filterState = readJsonStorage<Partial<PersistedConceptStockPickFilterState>>(
      storage,
      CONCEPT_STOCK_PICK_FILTER_STATE_KEY,
    )
    const resultState = readJsonStorage<Partial<PersistedConceptStockPickResultState>>(
      storage,
      CONCEPT_STOCK_PICK_RESULT_STATE_KEY,
    )
    const merged = {
      ...parsed,
      ...filterState,
      ...resultState,
    }

    if (!merged || typeof merged !== 'object') {
      return null
    }

    const currentDefaultBoards = readStoredDefaultBoardFilter()
    const savedDefaultBoards = normalizeBoardSelection(merged.defaultBoardFilter)
    const hasSavedBoards = merged.boards !== undefined || merged.board !== undefined
    const resolvedBoards =
      hasSavedBoards && areBoardSelectionsEqual(savedDefaultBoards, currentDefaultBoards)
        ? normalizeBoardSelection(merged.boards ?? merged.board)
        : currentDefaultBoards

    return {
      boards: resolvedBoards,
      defaultBoardFilter: currentDefaultBoards,
      tradeDate: typeof merged.tradeDate === 'string' ? merged.tradeDate : '',
      matchMode:
        merged.matchMode && STOCK_PICK_MATCH_MODE_OPTIONS.includes(merged.matchMode)
          ? merged.matchMode
          : 'OR',
      conceptKeyword: typeof merged.conceptKeyword === 'string' ? merged.conceptKeyword : '',
      industryKeyword: typeof merged.industryKeyword === 'string' ? merged.industryKeyword : '',
      areaKeyword: typeof merged.areaKeyword === 'string' ? merged.areaKeyword : '',
      includeAreas: normalizeSingleSelection(
        Array.isArray(merged.includeAreas)
          ? merged.includeAreas.filter((item): item is string => typeof item === 'string')
          : typeof merged.area === 'string' && merged.area !== '全部'
            ? [merged.area]
            : [],
      ),
      includeIndustries: normalizeSingleSelection(
        Array.isArray(merged.includeIndustries)
          ? merged.includeIndustries.filter((item): item is string => typeof item === 'string')
          : [],
      ),
      totalMvMinInput: typeof merged.totalMvMinInput === 'string' ? merged.totalMvMinInput : '',
      totalMvMaxInput: typeof merged.totalMvMaxInput === 'string' ? merged.totalMvMaxInput : '',
      includeConcepts: normalizeStringArray(
        Array.isArray(merged.includeConcepts)
          ? merged.includeConcepts.filter((item): item is string => typeof item === 'string')
          : Array.isArray(merged.selectedConcepts)
            ? merged.selectedConcepts.filter((item): item is string => typeof item === 'string')
            : [],
      ),
      excludeConcepts: normalizeStringArray(
        Array.isArray(merged.excludeConcepts)
          ? merged.excludeConcepts.filter((item): item is string => typeof item === 'string')
          : [],
      ),
      rows: Array.isArray(merged.rows) ? merged.rows : [],
      resolvedTradeDate: typeof merged.resolvedTradeDate === 'string' ? merged.resolvedTradeDate : '',
    } satisfies PersistedConceptStockPickState
  }, [])
  const [boards, setBoards] = useState<BoardCategory[]>(
    () => persistedState?.boards ?? readStoredDefaultBoardFilter(),
  )
  const [tradeDate, setTradeDate] = useState(() => persistedState?.tradeDate ?? '')
  const [matchMode, setMatchMode] = useState<(typeof STOCK_PICK_MATCH_MODE_OPTIONS)[number]>(() => persistedState?.matchMode ?? 'OR')
  const [conceptKeyword, setConceptKeyword] = useState(() => persistedState?.conceptKeyword ?? '')
  const [industryKeyword, setIndustryKeyword] = useState(() => persistedState?.industryKeyword ?? '')
  const [areaKeyword, setAreaKeyword] = useState(() => persistedState?.areaKeyword ?? '')
  const [includeAreas, setIncludeAreas] = useState<string[]>(() => persistedState?.includeAreas ?? [])
  const [includeIndustries, setIncludeIndustries] = useState<string[]>(() => persistedState?.includeIndustries ?? [])
  const [totalMvMinInput, setTotalMvMinInput] = useState(() => persistedState?.totalMvMinInput ?? '')
  const [totalMvMaxInput, setTotalMvMaxInput] = useState(() => persistedState?.totalMvMaxInput ?? '')
  const [includeConcepts, setIncludeConcepts] = useState<string[]>(() => persistedState?.includeConcepts ?? [])
  const [excludeConcepts, setExcludeConcepts] = useState<string[]>(() => persistedState?.excludeConcepts ?? [])
  const [rows, setRows] = useState<StockPickRow[]>(() => persistedState?.rows ?? [])
  const [resolvedTradeDate, setResolvedTradeDate] = useState(() => persistedState?.resolvedTradeDate ?? '')
  const [loading, setLoading] = useState(false)
  const [error, setError] = useState('')
  const effectiveBoards = useMemo(
    () => normalizeBoardSelection(boards, excludeStBoard),
    [boards, excludeStBoard],
  )

  useEffect(() => {
    if (!latestTradeDate) {
      return
    }
    setTradeDate((current) => current || latestTradeDate)
  }, [latestTradeDate])

  useEffect(() => {
    setIncludeConcepts((current) => {
      const nextIncludeConcepts = filterConceptItems(current, excludedConcepts)
      return nextIncludeConcepts.length === current.length &&
        nextIncludeConcepts.every((item, index) => item === current[index])
        ? current
        : nextIncludeConcepts
    })
    setExcludeConcepts((current) => {
      const nextExcludeConcepts = filterConceptItems(current, excludedConcepts)
      return nextExcludeConcepts.length === current.length &&
        nextExcludeConcepts.every((item, index) => item === current[index])
        ? current
        : nextExcludeConcepts
    })
  }, [excludedConcepts])

  const availableConceptOptions = useMemo(
    () => buildAvailableConceptOptions(conceptOptions, excludedConcepts),
    [conceptOptions, excludedConcepts],
  )
  const availableIndustryOptions = useMemo(
    () => normalizeStringArray(industryOptions),
    [industryOptions],
  )
  const availableAreaOptions = useMemo(
    () => normalizeStringArray(areaOptions),
    [areaOptions],
  )

  useEffect(() => {
    setIncludeIndustries((current) =>
      current.filter((item) => availableIndustryOptions.includes(item)).slice(0, 1),
    )
  }, [availableIndustryOptions])

  useEffect(() => {
    setIncludeAreas((current) =>
      current.filter((item) => availableAreaOptions.includes(item)).slice(0, 1),
    )
  }, [availableAreaOptions])

  useEffect(() => {
    writeJsonStorage(
      window.sessionStorage,
      CONCEPT_STOCK_PICK_FILTER_STATE_KEY,
      {
        boards,
        defaultBoardFilter: readStoredDefaultBoardFilter(),
        tradeDate,
        matchMode,
        conceptKeyword,
        industryKeyword,
        areaKeyword,
        includeAreas,
        includeIndustries,
        totalMvMinInput,
        totalMvMaxInput,
        includeConcepts,
        excludeConcepts,
      } satisfies PersistedConceptStockPickFilterState,
    )
  }, [
    boards,
    tradeDate,
    matchMode,
    conceptKeyword,
    industryKeyword,
    areaKeyword,
    includeAreas,
    includeIndustries,
    totalMvMinInput,
    totalMvMaxInput,
    includeConcepts,
    excludeConcepts,
  ])

  useEffect(() => {
    writeJsonStorage(
      window.sessionStorage,
      CONCEPT_STOCK_PICK_RESULT_STATE_KEY,
      {
        rows,
        resolvedTradeDate,
      } satisfies PersistedConceptStockPickResultState,
    )
  }, [rows, resolvedTradeDate])

  function toggleIncludeConcept(value: string) {
    setIncludeConcepts((current) => toggleStringSelection(current, value))
    setExcludeConcepts((current) => current.filter((item) => item !== value))
  }

  function toggleExcludeConcept(value: string) {
    setExcludeConcepts((current) => toggleStringSelection(current, value))
    setIncludeConcepts((current) => current.filter((item) => item !== value))
  }

  function toggleIncludeIndustry(value: string) {
    setIncludeIndustries((current) => (current[0] === value ? [] : [value]))
  }

  function toggleIncludeArea(value: string) {
    setIncludeAreas((current) => (current[0] === value ? [] : [value]))
  }

  async function onRun() {
    if (!sourcePath.trim()) {
      setError('当前数据目录为空。')
      return
    }

    const totalMvMin = totalMvMinInput.trim() ? Number(totalMvMinInput.trim()) : undefined
    const totalMvMax = totalMvMaxInput.trim() ? Number(totalMvMaxInput.trim()) : undefined
    if (
      (totalMvMinInput.trim() && !Number.isFinite(totalMvMin)) ||
      (totalMvMaxInput.trim() && !Number.isFinite(totalMvMax))
    ) {
      setError('市值范围请输入有效数字。')
      return
    }
    if (totalMvMin !== undefined && totalMvMax !== undefined && totalMvMin > totalMvMax) {
      setError('市值下限不能大于上限。')
      return
    }

    setLoading(true)
    setError('')
    try {
      const result = await runConceptStockPick({
        sourcePath,
        boards: effectiveBoards.length > 0 ? effectiveBoards : undefined,
        excludeStBoard: excludeStBoard || undefined,
        tradeDate,
        includeAreas: includeAreas.slice(0, 1),
        includeIndustries: includeIndustries.slice(0, 1),
        totalMvMin,
        totalMvMax,
        includeConcepts,
        excludeConcepts,
        matchMode,
      })
      setRows(result.rows ?? [])
      setResolvedTradeDate(result.resolved_end_date ?? tradeDate)
    } catch (runError) {
      setRows([])
      setResolvedTradeDate('')
      setError(`基础信息选股失败: ${String(runError)}`)
    } finally {
      setLoading(false)
    }
  }

  return (
    <section className="stock-pick-card">
      <div className="stock-pick-section-head">
        <div>
          <h3 className="stock-pick-subtitle">基础信息选股</h3>
        </div>
      </div>

      <div className="stock-pick-form-grid">
        <label className="stock-pick-field">
          <span>板块</span>
          <BoardMultiSelect
            selectedBoards={effectiveBoards}
            onChange={setBoards}
            excludeStBoard={excludeStBoard}
            disabled={optionsLoading}
            ariaLabel="板块"
          />
        </label>

        <label className="stock-pick-field">
          <span>统计日期</span>
          <TradeDateCalendarPicker
            value={tradeDate}
            availableDates={tradeDateOptions}
            disabled={optionsLoading}
            placeholder={optionsLoading ? '读取日期中...' : '暂无可选日期'}
            ariaLabel="统计日期"
            onChange={(nextDate) => setTradeDate(nextDate)}
          />
        </label>

        <label className="stock-pick-field">
          <span>概念匹配模式</span>
          <select value={matchMode} onChange={(event) => setMatchMode(event.target.value as typeof matchMode)}>
            {STOCK_PICK_MATCH_MODE_OPTIONS.map((item) => (
              <option key={item} value={item}>
                {item}
              </option>
            ))}
          </select>
        </label>
      </div>

      <div className="stock-pick-form-grid">
        <label className="stock-pick-field">
          <span>总市值下限(亿)</span>
          <input
            type="number"
            inputMode="decimal"
            value={totalMvMinInput}
            onChange={(event) => setTotalMvMinInput(event.target.value)}
            placeholder="如: 50"
          />
        </label>

        <label className="stock-pick-field">
          <span>总市值上限(亿)</span>
          <input
            type="number"
            inputMode="decimal"
            value={totalMvMaxInput}
            onChange={(event) => setTotalMvMaxInput(event.target.value)}
            placeholder="如: 3000"
          />
        </label>
      </div>

      <div className="stock-pick-concept-grid">
        <ConceptSinglePanel
          title="包含行业"
          selectedItems={includeIndustries}
          availableItems={availableIndustryOptions}
          keyword={industryKeyword}
          onKeywordChange={setIndustryKeyword}
          onToggle={toggleIncludeIndustry}
          onClear={() => setIncludeIndustries([])}
          clearLabel="清空行业"
          searchPlaceholder="搜索行业"
          emptyText="没有匹配的行业。"
          noGrid
          singleSelect
        />

        <ConceptSinglePanel
          title="包含地区"
          selectedItems={includeAreas}
          availableItems={availableAreaOptions}
          keyword={areaKeyword}
          onKeywordChange={setAreaKeyword}
          onToggle={toggleIncludeArea}
          onClear={() => setIncludeAreas([])}
          clearLabel="清空地区"
          searchPlaceholder="搜索地区"
          emptyText="没有匹配的地区。"
          noGrid
          singleSelect
        />
      </div>

      <ConceptIncludeExcludePanels
        includeConcepts={includeConcepts}
        excludeConcepts={excludeConcepts}
        availableConceptOptions={availableConceptOptions}
        keyword={conceptKeyword}
        onKeywordChange={setConceptKeyword}
        onToggleInclude={toggleIncludeConcept}
        onToggleExclude={toggleExcludeConcept}
        onClearInclude={() => setIncludeConcepts([])}
        onClearExclude={() => setExcludeConcepts([])}
      />

      <div className="stock-pick-actions">
        <button type="button" className="stock-pick-primary-btn" onClick={() => void onRun()} disabled={loading || optionsLoading}>
          {loading ? '选股中...' : '执行选股'}
        </button>
      </div>

      {error ? <div className="stock-pick-message stock-pick-message-error">{error}</div> : null}

      <div className="stock-pick-result-head">
        <strong>结果列表</strong>
        <span>共 {rows.length} 只，统计日期：{formatDateLabel(resolvedTradeDate)}</span>
      </div>
      <StockPickResultTable
        rows={rows}
        tradeDate={resolvedTradeDate}
        fallbackTradeDate={latestTradeDate}
        sourcePath={sourcePath}
      />
    </section>
  )
}
