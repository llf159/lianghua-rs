import { useDeferredValue, useEffect, useMemo, useRef, useState } from 'react'
import { Link } from 'react-router-dom'
import { ensureManagedSourcePath } from '../../apis/managedSource'
import { listStockLookupRows, type StockLookupRow } from '../../apis/reader'
import {
  getStrategyTriggerSimilarityRankingPage,
  type SimilarityRankingSortMode,
  type StrategyTriggerRankingPageData,
} from '../../apis/strategyTriggerSimilarity'
import DetailsLink from '../../shared/DetailsLink'
import type { DetailsNavigationItem } from '../../shared/detailsLinkState'
import {
  ConceptText,
  formatConceptText,
  useConceptExclusions,
} from '../../shared/conceptExclusions'
import BoardMultiSelect from '../../shared/BoardMultiSelect'
import {
  formatBoardSelectionLabel,
  normalizeBoardSelection,
  readStoredDefaultBoardFilter,
} from '../../shared/defaultBoardFilter'
import {
  buildStockLookupCandidates,
  findExactStockLookupMatch,
  getLookupDigits,
} from '../../shared/stockLookup'
import { normalizeTradeDates } from '../../shared/tradeDate'
import StickyHorizontalTable from '../../shared/StickyHorizontalTable'
import TradeDateCalendarPicker from '../../shared/TradeDateCalendarPicker'
import { useIsMobile } from '../../shared/useViewport'
import {
  CollapsibleFilterBar,
  StockCard,
  type StockCardMetric,
} from '../../shared/ResponsiveDataView'
import './css/StrategyTriggerSimilarityPage.css'
import './css/OverviewScenePage.css'

function formatNumber(value: number | null | undefined, digits = 1) {
  return typeof value === 'number' && Number.isFinite(value) ? value.toFixed(digits) : '--'
}

function formatPercent(value: number | null | undefined, digits = 2) {
  if (typeof value !== 'number' || !Number.isFinite(value)) return '--'
  return `${value > 0 ? '+' : ''}${value.toFixed(digits)}%`
}

function formatElapsed(value: number | null | undefined) {
  if (typeof value !== 'number' || !Number.isFinite(value)) return '--'
  if (value < 60_000) return `${(value / 1000).toFixed(1)} 秒`
  return `${Math.floor(value / 60_000)} 分 ${Math.round((value % 60_000) / 1000)} 秒`
}

function formatGeneratedAt(value: number | null | undefined) {
  return typeof value === 'number' && Number.isFinite(value) ? new Date(value * 1000).toLocaleString() : '--'
}

function outcomeTone(value: number | null | undefined) {
  if (typeof value !== 'number' || !Number.isFinite(value) || value === 0) return ''
  return value > 0 ? ' is-positive' : ' is-negative'
}

export default function OverviewSimilarityRankingPage() {
  const isMobile = useIsMobile()
  const [sourcePath, setSourcePath] = useState('')
  const [dateOptions, setDateOptions] = useState<string[]>([])
  const [tradeDate, setTradeDate] = useState('')
  const [data, setData] = useState<StrategyTriggerRankingPageData | null>(null)
  const [loading, setLoading] = useState(true)
  const [error, setError] = useState('')
  const { excludedConcepts, excludeStBoard } = useConceptExclusions()
  const [limitInput, setLimitInput] = useState('100')
  const [boardFilterInput, setBoardFilter] = useState(() => readStoredDefaultBoardFilter())
  const boardFilter = useMemo(
    () => normalizeBoardSelection(boardFilterInput, excludeStBoard),
    [boardFilterInput, excludeStBoard],
  )
  const [lookupRows, setLookupRows] = useState<StockLookupRow[]>([])
  const [lookupInput, setLookupInput] = useState('')
  const [lookupFocused, setLookupFocused] = useState(false)
  const [selectedTsCode, setSelectedTsCode] = useState('')
  const [totalMvMinInput, setTotalMvMinInput] = useState('')
  const [totalMvMaxInput, setTotalMvMaxInput] = useState('')
  const [sortMode, setSortMode] = useState<SimilarityRankingSortMode>('advantage')
  const readRequestRef = useRef(0)
  const initialAutoReadFiltersRef = useRef({
    boards: boardFilter.length > 0 ? boardFilter : undefined,
    excludeStBoard: excludeStBoard || undefined,
  })

  const deferredLookupInput = useDeferredValue(lookupInput)
  const stockCandidates = useMemo(
    () => buildStockLookupCandidates(lookupRows, deferredLookupInput, 12),
    [deferredLookupInput, lookupRows],
  )
  const exactStockMatch = useMemo(
    () => findExactStockLookupMatch(lookupRows, lookupInput),
    [lookupInput, lookupRows],
  )
  const targetTsCode = selectedTsCode || exactStockMatch?.ts_code || ''
  const showStockCandidates =
    lookupFocused && lookupInput.trim() !== '' && stockCandidates.length > 0

  const evidenceNavigationItems = useMemo<DetailsNavigationItem[]>(
    () =>
      (data?.items ?? []).flatMap((row) => {
        const groupItems: DetailsNavigationItem[] = [
          {
            tsCode: row.tsCode,
            tradeDate: data?.resolvedTradeDate,
            sourcePath: sourcePath || undefined,
            name: row.name || row.tsCode,
            role: 'self',
            groupId: row.tsCode,
          },
        ]
        const matches = [
          { match: row.topMatches.find((match) => match.templateClass > 0), role: 'success' as const },
          { match: row.topMatches.find((match) => match.templateClass < 0), role: 'failure' as const },
        ]
        for (const { match, role } of matches) {
          if (!match) continue
          groupItems.push({
            tsCode: match.tsCode,
            tradeDate: match.candidateEndTradeDate,
            intervalStartTradeDate: match.outcomeStartTradeDate,
            intervalEndTradeDate: match.outcomeEndTradeDate,
            sourcePath: sourcePath || undefined,
            name: match.name || match.tsCode,
            role,
            groupId: row.tsCode,
          })
        }
        return groupItems
      }),
    [data, sourcePath],
  )

  useEffect(() => {
    let cancelled = false
    void ensureManagedSourcePath()
      .then(async (path) => {
        if (cancelled) return
        setSourcePath(path)
        // 股票搜索名单不阻塞榜单首屏，失败也不妨碍展示已有排名。
        void listStockLookupRows(path).then((stocks) => {
          if (!cancelled) setLookupRows(stocks)
        }).catch((loadError) => {
          if (!cancelled) setError(`股票搜索名单读取失败: ${String(loadError)}`)
        })
        const initialData = await getStrategyTriggerSimilarityRankingPage({
          sourcePath: path,
          limit: 100,
          boards: initialAutoReadFiltersRef.current.boards,
          excludeStBoard: initialAutoReadFiltersRef.current.excludeStBoard,
          sortMode: 'advantage',
        })
        if (!cancelled) {
          setDateOptions(normalizeTradeDates(initialData.availableTradeDates))
          setTradeDate(initialData.resolvedTradeDate)
          setData(initialData)
        }
      })
      .catch((loadError) => {
        if (!cancelled) setError(`初始化失败: ${String(loadError)}`)
      })
      .finally(() => {
        if (!cancelled) setLoading(false)
      })
    return () => {
      cancelled = true
      readRequestRef.current += 1
    }
  }, [])

  async function onRead(latest = false, overrideSortMode?: SimilarityRankingSortMode) {
    if (!sourcePath || loading) return
    const effectiveSortMode = overrideSortMode ?? sortMode
    if (lookupInput.trim() && !targetTsCode) {
      setError('请从搜索候选中选择股票')
      return
    }
    let limit: number | undefined
    const limitRaw = limitInput.trim()
    if (limitRaw) {
      const parsedLimit = Number(limitRaw)
      if (!Number.isInteger(parsedLimit) || parsedLimit <= 0) {
        setError('限制行数必须是正整数')
        return
      }
      limit = parsedLimit
    }

    let totalMvMin: number | undefined
    const minRaw = totalMvMinInput.trim()
    if (minRaw) {
      const parsedMin = Number(minRaw)
      if (!Number.isFinite(parsedMin)) {
        setError('总市值最小值必须是数字')
        return
      }
      totalMvMin = parsedMin
    }

    let totalMvMax: number | undefined
    const maxRaw = totalMvMaxInput.trim()
    if (maxRaw) {
      const parsedMax = Number(maxRaw)
      if (!Number.isFinite(parsedMax)) {
        setError('总市值最大值必须是数字')
        return
      }
      totalMvMax = parsedMax
    }

    if (totalMvMin !== undefined && totalMvMax !== undefined && totalMvMin > totalMvMax) {
      setError('总市值最小值不能大于最大值')
      return
    }

    const requestId = ++readRequestRef.current
    setLoading(true)
    setError('')
    setData(null)
    try {
      const result = await getStrategyTriggerSimilarityRankingPage({
        sourcePath,
        tradeDate: latest ? undefined : tradeDate || undefined,
        limit,
        boards: boardFilter.length > 0 ? boardFilter : undefined,
        excludeStBoard: excludeStBoard || undefined,
        totalMvMin,
        totalMvMax,
        tsCode: targetTsCode || undefined,
        sortMode: effectiveSortMode,
      })
      if (requestId !== readRequestRef.current) return
      setDateOptions(normalizeTradeDates(result.availableTradeDates))
      setTradeDate(result.resolvedTradeDate)
      setData(result)
    } catch (readError) {
      if (requestId !== readRequestRef.current) return
      setData(null)
      setError(`读取走势相似排名失败: ${String(readError)}`)
    } finally {
      if (requestId === readRequestRef.current) setLoading(false)
    }
  }

  function renderRankingHead(accessible: boolean) {
    return (
      <thead aria-hidden={accessible ? undefined : true}>
        <tr>
          <th title="同波优势榜排名 / 防守排雷榜排名">优势 / 排雷</th>
          <th>股票</th>
          <th className="trigger-sim-rules-cell">三日内触发策略</th>
          <th>总市值(亿)</th>
          <th title="按纯同板块同市值收缩超额排序的榜内刻度（无低波偏置）">优势分</th>
          <th title="按经验贝叶斯收缩爆雷发生率排序的排雷刻度（越高越稳）">排雷分</th>
          <th title="纯客观同板块同市值超额收益 × N_eff/(N_eff+12)，不含 MAE 拟合权重">同板收缩超额</th>
          <th title="历史相似近邻 10 日内盘中跌破 -8% 的经验概率（括号内为收缩值）">爆雷率(dd8)</th>
          <th title="历史相似近邻 10 日内收盘最高涨幅达到 +15% 的经验概率">冲高15%率</th>
          <th>收益 / 超额</th>
          <th title="10日盘中最高 / 收盘最高 / 盘中最大回撤">MFE / 峰收 / MAE</th>
          <th>匹配程度</th>
          <th>超额分歧</th>
          <th>跑赢案例</th>
          <th>跑输案例</th>
          <th className="trigger-sim-concept-cell">概念</th>
        </tr>
      </thead>
    )
  }

  const sortModeLabel =
    sortMode === 'defense'
      ? '防守排雷榜'
      : sortMode === 'upside'
        ? '上行弹性视角'
        : '同波优势榜'

  return (
    <div className="trigger-sim-page trigger-sim-overview-page">
      <section className="trigger-sim-card trigger-sim-query-card">
        {!isMobile ? (
          <div className="trigger-sim-head">
            <div>
              <h2>走势相似排名</h2>
            </div>
            <span>{sourcePath || '--'}</span>
          </div>
        ) : null}
        <CollapsibleFilterBar
          toggleLabel="筛选条件"
          activeCount={
            (boardFilter.length > 0 ? 1 : 0) +
            (targetTsCode ? 1 : 0) +
            (totalMvMinInput.trim() || totalMvMaxInput.trim() ? 1 : 0)
          }
          summaryItems={[
            `日期 ${data?.resolvedTradeDate || tradeDate || '--'}`,
            sortModeLabel,
            boardFilter.length > 0 ? formatBoardSelectionLabel(boardFilter) : '全板块',
            `前 ${limitInput || '100'} 名`,
            targetTsCode ? `个股:${lookupInput || targetTsCode}` : null,
          ]}
          actions={
            <>
              <button
                className="overview-read-btn"
                type="button"
                disabled={loading || !sourcePath || !tradeDate}
                onClick={() => void onRead()}
              >
                {loading ? '读取中...' : '读取'}
              </button>
              <button
                className="triggers-secondary-btn"
                type="button"
                disabled={loading || !sourcePath}
                onClick={() => void onRead(true)}
              >
                最新
              </button>
            </>
          }
        >
        <div className="overview-form-grid">
          <label className="overview-field">
            <span>排名日期</span>
            <TradeDateCalendarPicker
              value={tradeDate}
              availableDates={dateOptions}
              disabled={loading}
              placeholder="暂无已保存榜单"
              ariaLabel="排名日期"
              onChange={(nextDate) => {
                setTradeDate(nextDate)
                setData(null)
                setError('')
              }}
            />
          </label>
          <label className="overview-field">
            <span>榜单维度</span>
            <select
              value={sortMode}
              disabled={loading}
              onChange={(event) => {
                const next = event.target.value as SimilarityRankingSortMode
                setSortMode(next)
                if (sourcePath && tradeDate) {
                  void onRead(false, next)
                }
              }}
            >
              <option value="advantage">同波优势榜（纯同板超额，无低波偏置）</option>
              <option value="defense">防守排雷榜（纯爆雷率 dd8 升序）</option>
              <option value="upside">上行弹性视角（收盘峰值/冲高15%率）</option>
            </select>
          </label>
          <label className="overview-field">
            <span>限制行数</span>
            <input
              type="number"
              min={1}
              step={1}
              value={limitInput}
              onChange={(e) => setLimitInput(e.target.value)}
              placeholder="100"
            />
          </label>
          <label className="overview-field">
            <span>板块筛选</span>
            <BoardMultiSelect
              selectedBoards={boardFilter}
              onChange={setBoardFilter}
              excludeStBoard={excludeStBoard}
              ariaLabel="板块筛选"
            />
          </label>
          <label className="overview-field">
            <span>股票搜索{targetTsCode ? `：${targetTsCode}` : ''}</span>
            <div className="trigger-sim-autocomplete">
              <input
                type="text"
                value={lookupInput}
                onChange={(event) => {
                  setLookupInput(event.target.value)
                  setSelectedTsCode('')
                }}
                onFocus={() => setLookupFocused(true)}
                onBlur={() => setLookupFocused(false)}
                onKeyDown={(event) => {
                  if (event.key !== 'Enter') return
                  event.preventDefault()
                  if (stockCandidates.length > 0) {
                    const stock = stockCandidates[0]
                    setLookupInput(stock.name || getLookupDigits(stock.ts_code) || stock.ts_code)
                    setSelectedTsCode(stock.ts_code)
                    setLookupFocused(false)
                  } else {
                    void onRead()
                  }
                }}
                placeholder="输入代码 / 名称 / 拼音首字母"
              />
              {showStockCandidates ? (
                <div className="trigger-sim-autocomplete-menu">
                  {stockCandidates.map((stock) => (
                    <button
                      className="trigger-sim-autocomplete-option"
                      key={stock.ts_code}
                      type="button"
                      onMouseDown={(event) => {
                        event.preventDefault()
                        setLookupInput(stock.name || getLookupDigits(stock.ts_code) || stock.ts_code)
                        setSelectedTsCode(stock.ts_code)
                        setLookupFocused(false)
                      }}
                    >
                      <strong>{stock.name}</strong>
                      <span>{getLookupDigits(stock.ts_code) || stock.ts_code}</span>
                    </button>
                  ))}
                </div>
              ) : null}
            </div>
          </label>
          <label className="overview-field">
            <span>总市值最小(亿)</span>
            <input
              type="number"
              step={0.01}
              value={totalMvMinInput}
              onChange={(e) => setTotalMvMinInput(e.target.value)}
              placeholder="留空=不限"
            />
          </label>
          <label className="overview-field">
            <span>总市值最大(亿)</span>
            <input
              type="number"
              step={0.01}
              value={totalMvMaxInput}
              onChange={(e) => setTotalMvMaxInput(e.target.value)}
              placeholder="留空=不限"
            />
          </label>
        </div>
        </CollapsibleFilterBar>
        {error ? <div className="trigger-sim-error">{error}</div> : null}
      </section>

      {data?.isFresh ? (
        <section className="trigger-sim-card trigger-sim-ranking-card">
          <div className="trigger-sim-result-head">
            <div>
              <h3>{data.resolvedTradeDate} 全市场排名 · {sortModeLabel}</h3>
              <p>
                历史截止 {data.historicalCutoffDate} · 生成于 {formatGeneratedAt(data.generatedAtEpochSeconds)}
              </p>
            </div>
            <span>耗时 {formatElapsed(data.elapsedMs)}</span>
          </div>
          <div className="trigger-sim-engine-meta">
            <span>股票池 {data.universeCount}</span>
            <span>有效排名 {data.rankedCount}</span>
            <span>
              历史模板 {data.evaluatedAnchorCount} / {data.candidateAnchorCount}
            </span>
            <span>
              窗口 {data.windowTradeDays} · 池化 {data.poolSegments} · 后验 {data.outcomeTradeDays}
            </span>
            <span>基准 {data.benchmarkIndexCode}</span>
            <span>
              {data.inputSignatureVerified ? '本地水位核验通过' : '已同步快照（本机历史不足，未复核水位）'}
            </span>
          </div>
          <details className="trigger-sim-indicator-details">
            <summary>排序口径与耗时说明</summary>
            <p>采用纯客观双通道（无量纲量价 50% + 无量纲指标 50%，剔除次日一字不可成交历史样本，零拟合混合权重），从 30 个非重叠相似近邻中拆出正交的客观维度：① <strong>同波优势榜</strong>按纯同板块同市值超额收益 × N_eff/(N_eff+12) 降序（与波动率几乎无关）；② <strong>防守排雷榜</strong>按近邻 10 日跌破 -8% 经验概率向候选池先验收缩后升序（越低越稳）；③ <strong>上行弹性视角</strong>按近邻 10 日收盘最高涨幅与冲高 15% 概率降序，适合搭配策略触发或排雷使用。</p>
            <p>收益从次日开盘到第 {data.outcomeTradeDays} 个交易日收盘，未扣交易成本；MFE / 峰收 / MAE 描述期间路径。超额分歧为近邻超额收益的加权标准差。</p>
            <p>{data.timings.map((timing) => `${timing.label} ${formatElapsed(timing.elapsedMs)}`).join(' · ')}</p>
          </details>
          {isMobile ? (
            <div className="m-stock-card-list">
              {data.items.map((row) => {
                const recentTriggersText = (row.recentTriggers3d ?? []).join('、')
                const successMatch = row.topMatches.find((match) => match.templateClass > 0)
                const failureMatch = row.topMatches.find((match) => match.templateClass < 0)
                const renderTemplateMatch = (
                  label: string,
                  match: typeof successMatch,
                  role: 'success' | 'failure',
                ) => match ? (
                  <DetailsLink
                    className="trigger-sim-stock-link trigger-sim-history-link"
                    tsCode={match.tsCode}
                    tradeDate={match.candidateEndTradeDate}
                    intervalStartTradeDate={match.outcomeStartTradeDate}
                    intervalEndTradeDate={match.outcomeEndTradeDate}
                    sourcePath={sourcePath}
                    evidenceSelection={{ groupId: row.tsCode, role }}
                    evidenceNavigationItems={evidenceNavigationItems}
                  >
                    <strong>{label} {match.name || match.tsCode}</strong>
                    <span>{match.candidateEndTradeDate} · 超额 {formatPercent(match.forwardExcessReturnPct)}</span>
                  </DetailsLink>
                ) : (
                  <span>{label} --</span>
                )

                const signalTone =
                  typeof row.predictionSignal === 'number' && Number.isFinite(row.predictionSignal) && row.predictionSignal !== 0
                    ? row.predictionSignal > 0 ? 'up' : 'down'
                    : 'flat'

                const metrics: StockCardMetric[] = [
                  {
                    label: '同板超额',
                    value: formatPercent(row.predictionSignal, 2),
                    tone: signalTone,
                  },
                  {
                    label: '爆雷率',
                    value: `${formatNumber(row.expectedDd8Rate, 1)}%`,
                  },
                  {
                    label: '冲高15%',
                    value: `${formatNumber(row.expectedS15Rate, 1)}%`,
                  },
                  {
                    label: 'MFE/MAE',
                    value: `${formatNumber(row.expectedMfePct, 1)}/${formatNumber(row.expectedMaePct, 1)}%`,
                  },
                ]

                const activeRank = sortMode === 'defense' ? row.defenseRank : row.rank
                const activeScore = sortMode === 'defense' ? row.defenseScore : row.rankingScore
                const activeSub =
                  sortMode === 'defense'
                    ? `爆雷 ${formatNumber(row.defenseSignal, 1)}% · 优势 #${row.rank ?? '--'}`
                    : `超额 ${formatPercent(row.predictionSignal, 2)} · 排雷 #${row.defenseRank ?? '--'}`

                return (
                  <StockCard
                    key={row.tsCode}
                    rank={activeRank ?? '--'}
                    title={
                      <DetailsLink
                        className="trigger-sim-stock-link"
                        tsCode={row.tsCode}
                        tradeDate={data.resolvedTradeDate}
                        sourcePath={sourcePath}
                        evidenceSelection={{ groupId: row.tsCode, role: 'self' }}
                        evidenceNavigationItems={evidenceNavigationItems}
                      >
                        {row.name || row.tsCode}
                      </DetailsLink>
                    }
                    code={row.tsCode}
                    primaryValue={formatNumber(activeScore)}
                    primarySub={activeSub}
                    primaryTone={sortMode === 'defense' ? 'flat' : signalTone}
                    metrics={metrics}
                    footer={
                      recentTriggersText ? (
                        <span className="m-chip m-chip-accent">{recentTriggersText}</span>
                      ) : (
                        <span>匹配 {formatNumber(row.averageSimilarity)} / {formatNumber(row.bestSimilarity)}</span>
                      )
                    }
                    extra={
                      <div className="trigger-sim-mobile-extra">
                        <div>
                          <strong>收益 / 超额：</strong>
                          {formatPercent(row.expectedReturnPct)} / {formatPercent(row.expectedExcessReturnPct)}
                          {' · '}
                          <strong>分歧：</strong>
                          {formatPercent(row.diagnostics.excessReturnStdPct)}
                        </div>
                        <div>
                          <strong>匹配度：</strong>
                          均 {formatNumber(row.averageSimilarity)} / 最高 {formatNumber(row.bestSimilarity)}（近邻−背景 {formatNumber(row.diagnostics.similarityLift)}）
                        </div>
                        <div className="trigger-sim-mobile-matches">
                          {renderTemplateMatch('跑赢', successMatch, 'success')}
                          {renderTemplateMatch('跑输', failureMatch, 'failure')}
                        </div>
                        <div>
                          <strong>概念：</strong>
                          <ConceptText
                            concept={row.concept}
                            coreConcept={row.coreConcept}
                            excludedConcepts={excludedConcepts}
                          />
                        </div>
                      </div>
                    }
                  />
                )
              })}
            </div>
          ) : (
          <StickyHorizontalTable
            scrollClassName="trigger-sim-ranking-scroll"
            stickyHeader={
              <table className="trigger-sim-table trigger-sim-ranking-table">{renderRankingHead(true)}</table>
            }
          >
            <table className="trigger-sim-table trigger-sim-ranking-table">
              {renderRankingHead(false)}
              <tbody>
                {data.items.map((row) => {
                  const conceptText = formatConceptText(row.concept, excludedConcepts)
                  const recentTriggersText = (row.recentTriggers3d ?? []).join('、')
                  const successMatch = row.topMatches.find((match) => match.templateClass > 0)
                  const failureMatch = row.topMatches.find((match) => match.templateClass < 0)
                  const renderTemplateMatch = (
                    label: string,
                    match: typeof successMatch,
                    role: 'success' | 'failure',
                  ) => match ? (
                    <DetailsLink
                      className="trigger-sim-stock-link trigger-sim-history-link"
                      tsCode={match.tsCode}
                      tradeDate={match.candidateEndTradeDate}
                      intervalStartTradeDate={match.outcomeStartTradeDate}
                      intervalEndTradeDate={match.outcomeEndTradeDate}
                      sourcePath={sourcePath}
                      evidenceSelection={{ groupId: row.tsCode, role }}
                      evidenceNavigationItems={evidenceNavigationItems}
                      title={`查看${label}${match.name || match.tsCode}的后验走势`}
                    >
                      <strong>{label} {match.name || match.tsCode}</strong>
                      <span>{match.candidateEndTradeDate} · 超额 {formatPercent(match.forwardExcessReturnPct)}</span>
                    </DetailsLink>
                  ) : (
                    <span>{label} --</span>
                  )
                  return (
                    <tr key={row.tsCode}>
                      <td>
                        <div>{row.rank ?? '--'}</div>
                        <small title="防守排雷榜排名">雷 {row.defenseRank ?? '--'}</small>
                      </td>
                      <td>
                        <DetailsLink
                          className="trigger-sim-stock-link"
                          tsCode={row.tsCode}
                          tradeDate={data.resolvedTradeDate}
                          sourcePath={sourcePath}
                          evidenceSelection={{ groupId: row.tsCode, role: 'self' }}
                          evidenceNavigationItems={evidenceNavigationItems}
                        >
                          <strong>{row.name || row.tsCode}</strong>
                          <span>{row.tsCode}</span>
                        </DetailsLink>
                      </td>
                      <td className="trigger-sim-rules-cell" title={recentTriggersText || undefined}>
                        {recentTriggersText || '--'}
                      </td>
                      <td>{formatNumber(row.totalMvYi, 2)}</td>
                      <td>{formatNumber(row.rankingScore)}</td>
                      <td>{formatNumber(row.defenseScore)}</td>
                      <td className={outcomeTone(row.predictionSignal)}>
                        <div>{formatPercent(row.predictionSignal, 2)}</div>
                        <small title="未收缩原始同板块同市值均值">原 {formatPercent(row.expectedBoardMvExcessPct, 2)}</small>
                      </td>
                      <td>
                        <div>{formatNumber(row.expectedDd8Rate, 1)}%</div>
                        <small title="向候选池先验收缩后的排雷信号（越低越稳）">缩 {formatNumber(row.defenseSignal, 1)}%</small>
                      </td>
                      <td>{formatNumber(row.expectedS15Rate, 1)}%</td>
                      <td>
                        <div>{formatPercent(row.expectedReturnPct)} / {formatPercent(row.expectedExcessReturnPct)}</div>
                        <small title="基准超额胜率">胜 {formatPercent(row.excessPositiveRate, 1)}</small>
                      </td>
                      <td>
                        {formatPercent(row.expectedMfePct)} / {formatPercent(row.expectedPeakClosePct)} / {formatPercent(row.expectedMaePct)}
                      </td>
                      <td>
                        <div>{formatNumber(row.averageSimilarity)} / {formatNumber(row.bestSimilarity)}</div>
                        <small title={`背景候选相似度90分位 ${formatNumber(row.diagnostics.backgroundSimilarityP90)}；差值仅作参考，不参与排名门槛`}>
                          近邻−背景 {formatNumber(row.diagnostics.similarityLift)}
                        </small>
                      </td>
                      <td>{formatPercent(row.diagnostics.excessReturnStdPct)}</td>
                      <td className="trigger-sim-template-cell">
                        {renderTemplateMatch('跑赢', successMatch, 'success')}
                      </td>
                      <td className="trigger-sim-template-cell">
                        {renderTemplateMatch('跑输', failureMatch, 'failure')}
                      </td>
                      <td className="trigger-sim-concept-cell" title={conceptText}>
                        <ConceptText
                          concept={row.concept}
                          coreConcept={row.coreConcept}
                          excludedConcepts={excludedConcepts}
                        />
                      </td>
                    </tr>
                  )
                })}
              </tbody>
            </table>
          </StickyHorizontalTable>
          )}
        </section>
      ) : (
        <section className="trigger-sim-card">
          <div className="trigger-sim-stale-banner">
            <strong>{loading ? '正在读取' : '当前参数没有可用的新鲜排名'}</strong>
            <span>{data?.staleReason || '请先到“下载/计算”页面生成走势相似排行榜。'}</span>
            <Link to="/raw-data/download-compute">前往计算页面</Link>
          </div>
        </section>
      )}
    </div>
  )
}
