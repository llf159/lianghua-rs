import { useMemo, useState } from 'react'
import type { IndicatorDbCompare, IndicatorDbDiffItem } from '../../../apis/dataDownload'
import '../css/IndicatorDbComparePanel.css'

type FilterMode = 'all' | 'diff' | 'market' | 'cross_section' | 'stock' | 'five_day'
type ScopeGroup = 'all' | 'main' | 'five_day'

type IndicatorDbComparePanelProps = {
  compare: IndicatorDbCompare | null
  loading?: boolean
  defaultExpanded?: boolean
  defaultFilter?: FilterMode
  scopeGroup?: ScopeGroup
  onRefresh?: () => void
}

function formatScope(scope: IndicatorDbDiffItem['scope']) {
  if (scope === 'market') return '市场'
  if (scope === 'cross_section') return '横截面'
  if (scope === 'five_day') return '五日分时'
  return '逐股'
}

function formatStatusLabel(status: string) {
  if (status === 'synced') return '已对齐'
  if (status === 'missing_in_db') return '库中缺失'
  if (status === 'extra_in_db') return '库中多余'
  if (status === 'definition_changed') return '定义已变'
  return status
}

function formatDateRange(minDate: string | null, maxDate: string | null) {
  if (!minDate && !maxDate) return '无'
  return `${minDate ?? '--'} ~ ${maxDate ?? '--'}`
}

export default function IndicatorDbComparePanel({
  compare,
  loading = false,
  defaultExpanded = true,
  defaultFilter = 'all',
  scopeGroup = 'all',
  onRefresh,
}: IndicatorDbComparePanelProps) {
  const [expanded, setExpanded] = useState(defaultExpanded)
  const [showSchema, setShowSchema] = useState(false)
  const [filterMode, setFilterMode] = useState<FilterMode>(defaultFilter)

  const baseColumns = useMemo(
    () => (compare?.stockDataColumns ?? []).filter((col) => col.isBase),
    [compare],
  )
  const indicatorColumns = useMemo(
    () => (compare?.stockDataColumns ?? []).filter((col) => !col.isBase),
    [compare],
  )

  const scopedItems = useMemo(() => {
    const items = compare?.items ?? []
    if (scopeGroup === 'main') {
      return items.filter((item) => item.scope !== 'five_day')
    }
    if (scopeGroup === 'five_day') {
      return items.filter((item) => item.scope === 'five_day')
    }
    return items
  }, [compare, scopeGroup])

  const scopedStats = useMemo(() => {
    let synced = 0
    let missing = 0
    let extra = 0
    let changed = 0
    for (const item of scopedItems) {
      if (item.status === 'synced') synced += 1
      else if (item.status === 'missing_in_db') missing += 1
      else if (item.status === 'extra_in_db') extra += 1
      else if (item.status === 'definition_changed') changed += 1
    }
    const panelSigMismatch = scopeGroup !== 'five_day' && compare?.panelSignatureMatches === false
    const panelDirty = scopeGroup !== 'five_day' && Boolean(compare?.panelDirtyFrom)
    const hasDiff = missing > 0 || extra > 0 || changed > 0 || panelSigMismatch || panelDirty
    let summary = ''
    if (scopeGroup === 'all' && compare) {
      summary = compare.summary
    } else if (!hasDiff) {
      summary =
        scopeGroup === 'five_day'
          ? `五日分时指标与 five_day_intraday.db 完全一致（共 ${synced} 项）`
          : `ind.toml 与主行情库完全一致（共 ${synced} 项）`
    } else {
      const parts: string[] = []
      if (missing > 0) parts.push(`库中缺失 ${missing} 项`)
      if (changed > 0) parts.push(`定义变更 ${changed} 项`)
      if (extra > 0) parts.push(`库中多余 ${extra} 项`)
      if (panelSigMismatch && changed === 0) parts.push('面板签名不一致')
      if (panelDirty && compare?.panelDirtyFrom) parts.push(`面板待刷新起点 ${compare.panelDirtyFrom}`)
      summary = `存在差异：${parts.join('，')}`
    }
    return {
      synced,
      missing,
      extra,
      changed,
      diffCount: missing + extra + changed,
      hasDiff,
      summary,
    }
  }, [compare, scopedItems, scopeGroup])

  const filteredItems = useMemo(() => {
    return scopedItems.filter((item) => {
      if (filterMode === 'diff') return item.status !== 'synced'
      if (filterMode === 'market') return item.scope === 'market'
      if (filterMode === 'cross_section') return item.scope === 'cross_section'
      if (filterMode === 'five_day') return item.scope === 'five_day'
      if (filterMode === 'stock') return item.scope === 'stock'
      return true
    })
  }, [scopedItems, filterMode])

  const panelTitle =
    scopeGroup === 'five_day'
      ? '五日分时指标与 five_day_intraday.db 对比'
      : scopeGroup === 'main'
        ? 'ind.toml 与主行情库结构对比'
        : 'ind.toml 与数据库结构对比'

  if (!compare) {
    return (
      <div className="ind-cmp-panel">
        <div className="ind-cmp-head">
          <div className="ind-cmp-title-group">
            <strong>{panelTitle}</strong>
            <span className="ind-cmp-muted">
              {loading ? '正在读取数据库结构...' : '暂无对比数据'}
            </span>
          </div>
          {onRefresh ? (
            <button
              type="button"
              className="ind-cmp-btn"
              disabled={loading}
              onClick={onRefresh}
            >
              {loading ? '刷新中...' : '刷新对比'}
            </button>
          ) : null}
        </div>
      </div>
    )
  }

  const badgeClass = compare.error
    ? 'ind-cmp-badge is-error'
    : scopedStats.hasDiff
      ? 'ind-cmp-badge is-warn'
      : 'ind-cmp-badge is-ok'
  const badgeText = compare.error
    ? '读取失败'
    : scopedStats.hasDiff
      ? '存在差异'
      : '完全一致'

  return (
    <div className="ind-cmp-panel">
      <div className="ind-cmp-head">
        <div className="ind-cmp-title-group">
          <strong>{panelTitle}</strong>
          <span className={badgeClass}>{badgeText}</span>
          <span className="ind-cmp-summary">{scopedStats.summary}</span>
        </div>
        <div className="ind-cmp-actions">
          {scopeGroup !== 'five_day' ? (
            <button
              type="button"
              className="ind-cmp-btn"
              onClick={() => setShowSchema((v) => !v)}
            >
              {showSchema ? '收起库表结构' : '查看库表结构'}
            </button>
          ) : null}
          <button
            type="button"
            className="ind-cmp-btn"
            onClick={() => setExpanded((v) => !v)}
          >
            {expanded ? '收起对比明细' : `展开对比明细 (${scopedItems.length})`}
          </button>
          {onRefresh ? (
            <button
              type="button"
              className="ind-cmp-btn"
              disabled={loading}
              onClick={onRefresh}
            >
              {loading ? '刷新中...' : '刷新'}
            </button>
          ) : null}
        </div>
      </div>

      {compare.error ? (
        <div className="ind-cmp-error">{compare.error}</div>
      ) : null}

      {scopeGroup === 'five_day' ? (
        <div className="ind-cmp-struct-grid">
          <div className="ind-cmp-struct-card">
            <div className="ind-cmp-struct-title">
              <span>五日分时指标表 · five_day_intraday_ind</span>
              <span className={!scopedStats.hasDiff ? 'ind-cmp-pill is-ok' : 'ind-cmp-pill is-warn'}>
                {!scopedStats.hasDiff ? '已对齐' : '待同步'}
              </span>
            </div>
            <div className="ind-cmp-struct-meta">
              <span>配置 {scopedItems.filter((item) => item.inToml).length} 项</span>
              <span>已落库 {scopedStats.synced} 项</span>
              <span>缺失 {scopedStats.missing} 项</span>
              {scopedStats.extra > 0 ? <span>残留 {scopedStats.extra} 项</span> : null}
            </div>
          </div>
        </div>
      ) : (
      <div className="ind-cmp-struct-grid">
        <div className="ind-cmp-struct-card">
          <div className="ind-cmp-struct-title">
            <span>逐股指标表 · stock_data</span>
            <span className={compare.stockDataTableExists ? 'ind-cmp-pill is-ok' : 'ind-cmp-pill is-warn'}>
              {compare.stockDataTableExists ? '已建表' : '未建表'}
            </span>
          </div>
          <div className="ind-cmp-struct-meta">
            <span>基础列 {baseColumns.length} 个</span>
            <span>逐股指标列 {indicatorColumns.length} 个</span>
          </div>
          <div className="ind-cmp-col-chips">
            {indicatorColumns.length === 0 ? (
              <span className="ind-cmp-muted">库中暂无逐股指标列</span>
            ) : (
              indicatorColumns.map((col) => (
                <code key={col.name} className="ind-cmp-chip" title={col.columnType}>
                  {col.name}
                </code>
              ))
            )}
          </div>
        </div>

        <div className="ind-cmp-struct-card">
          <div className="ind-cmp-struct-title">
            <span>市场/横截面面板表 · indicator_panel_values</span>
            <span className={compare.panelTableExists ? 'ind-cmp-pill is-ok' : 'ind-cmp-pill is-warn'}>
              {compare.panelTableExists ? '已建表' : '未建表'}
            </span>
          </div>
          <div className="ind-cmp-struct-meta">
            <span>
              签名：
              {compare.panelSignatureMatches === true
                ? '与 ind.toml 一致'
                : compare.panelSignatureMatches === false
                  ? '与 ind.toml 不一致'
                  : '无记录'}
            </span>
            <span>交易日：{compare.panelSessionCount} 天</span>
            <span>区间：{formatDateRange(compare.panelMinTradeDate, compare.panelMaxTradeDate)}</span>
            {compare.panelDirtyFrom ? (
              <span className="ind-cmp-warn-text">待刷新起点：{compare.panelDirtyFrom}</span>
            ) : null}
          </div>
        </div>
      </div>
      )}

      {scopeGroup !== 'five_day' && showSchema ? (
        <div className="ind-cmp-schema-box">
          <div className="ind-cmp-schema-path">数据库路径：{compare.dbPath}</div>
          <div className="ind-cmp-schema-row">
            <strong>stock_data 基础列（{baseColumns.length}）：</strong>
            <div className="ind-cmp-col-chips">
              {baseColumns.map((col) => (
                <code key={col.name} className="ind-cmp-chip is-base">
                  {col.name}: {col.columnType}
                </code>
              ))}
            </div>
          </div>
          <div className="ind-cmp-schema-row">
            <strong>stock_data 指标列（{indicatorColumns.length}）：</strong>
            <div className="ind-cmp-col-chips">
              {indicatorColumns.length === 0 ? (
                <span className="ind-cmp-muted">无</span>
              ) : (
                indicatorColumns.map((col) => (
                  <code key={col.name} className="ind-cmp-chip">
                    {col.name}: {col.columnType}
                  </code>
                ))
              )}
            </div>
          </div>
        </div>
      ) : null}

      {expanded ? (
        <div className="ind-cmp-table-section">
          <div className="ind-cmp-filter-row">
            <div className="ind-cmp-filter-tabs">
              {(
                scopeGroup === 'five_day'
                  ? ([
                      ['all', `全部 (${scopedItems.length})`],
                      ['diff', `仅差异 (${scopedStats.diffCount})`],
                    ] as const)
                  : scopeGroup === 'main'
                    ? ([
                        ['all', `全部 (${scopedItems.length})`],
                        ['diff', `仅差异 (${scopedStats.diffCount})`],
                        ['market', '市场'],
                        ['cross_section', '横截面'],
                        ['stock', '逐股'],
                      ] as const)
                    : ([
                        ['all', `全部 (${scopedItems.length})`],
                        ['diff', `仅差异 (${scopedStats.diffCount})`],
                        ['market', '市场'],
                        ['cross_section', '横截面'],
                        ['five_day', '五日分时'],
                        ['stock', '逐股'],
                      ] as const)
              ).map(([mode, label]) => (
                <button
                  key={mode}
                  type="button"
                  className={`ind-cmp-tab${filterMode === mode ? ' is-active' : ''}`}
                  onClick={() => setFilterMode(mode)}
                >
                  {label}
                </button>
              ))}
            </div>
            <div className="ind-cmp-counts">
              <span className="is-ok">已对齐 {compare.syncedCount}</span>
              <span className={compare.missingInDbCount > 0 ? 'is-warn' : ''}>
                库缺失 {compare.missingInDbCount}
              </span>
              <span className={compare.changedCount > 0 ? 'is-warn' : ''}>
                定义变 {compare.changedCount}
              </span>
              <span className={compare.extraInDbCount > 0 ? 'is-warn' : ''}>
                库多余 {compare.extraInDbCount}
              </span>
            </div>
          </div>

          {filteredItems.length === 0 ? (
            <div className="ind-cmp-empty">当前筛选条件下无记录。</div>
          ) : (
            <div className="ind-cmp-table-scroll">
              <table className="ind-cmp-table">
                <thead>
                  <tr>
                    <th>指标名</th>
                    <th>范围</th>
                    <th>ind.toml</th>
                    <th>数据库</th>
                    <th>库存储位置</th>
                    <th>状态</th>
                    <th>说明</th>
                  </tr>
                </thead>
                <tbody>
                  {filteredItems.map((item) => (
                    <tr
                      key={`${item.scope}-${item.name}-${item.dbStorage}`}
                      className={item.status === 'synced' ? '' : 'is-diff-row'}
                    >
                      <td>
                        <code>{item.name}</code>
                      </td>
                      <td>{formatScope(item.scope)}</td>
                      <td>{item.inToml ? '有' : '无'}</td>
                      <td>{item.inDb ? '有' : '无'}</td>
                      <td>
                        <code className="ind-cmp-storage">{item.dbStorage}</code>
                      </td>
                      <td>
                        <span className={`ind-cmp-status is-${item.status}`}>
                          {formatStatusLabel(item.status)}
                        </span>
                      </td>
                      <td>{item.detail}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}
        </div>
      ) : null}
    </div>
  )
}
