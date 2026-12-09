import { useEffect, useMemo, useState } from 'react'
import { ensureManagedSourcePath } from '../../apis/managedSource'
import {
  autoBackupCyqChenStrategyFileOnEntry,
  checkCyqChenStrategyFileDraft,
  getCyqChenStrategyPage,
  saveCyqChenStrategyFile,
  type ChipMarketResponse,
  type CyqChenStrategyDraft,
  type CyqChenStrategyPageData,
} from '../../apis/cyqChen'
import StrategyAssetModal from './StrategyAssetModal'
import StrategySyntaxGuideModal from './components/StrategySyntaxGuideModal'
import './css/StrategyManagePage.css'
import './css/MarketStatePanel.css'

const CHIP_STRATEGY_GROUPS = [
  { key: 'main-buy', holder: 'main', direction: 'buy', title: '主力买入' },
  { key: 'main-sell', holder: 'main', direction: 'sell', title: '主力卖出' },
  { key: 'retail-buy', holder: 'retail', direction: 'buy', title: '散户买入' },
  { key: 'retail-sell', holder: 'retail', direction: 'sell', title: '散户卖出' },
] as const

type BusyAction = 'idle' | 'loading' | 'checking' | 'saving' | 'deleting'
type EditorMode = 'create' | 'edit'
type ChipStrategyDeleteTarget = { index: number; name: string }
type MarketResponseDraft = { indicator: ChipMarketResponse['indicator']; mean: string; std: string; coefficient: string }
type ChipStrategyEditorDraft = Omit<CyqChenStrategyDraft, 'bias' | 'market_response'> & {
  market_response: MarketResponseDraft | null
  bias: string
}
type StrategyManageView = 'rules' | 'chip'

function marketResponseDraft(response?: ChipMarketResponse | null): MarketResponseDraft {
  return { indicator: response?.indicator ?? 'is5', mean: String(response?.mean ?? 0), std: String(response?.std ?? 1), coefficient: String(response?.coefficient ?? 0) }
}

function parseMarketResponse(draft: MarketResponseDraft | null): ChipMarketResponse | null {
  if (!draft) return null
  const values = [draft.mean, draft.std, draft.coefficient]
  if (values.some((value) => value.trim() === '' || !Number.isFinite(Number(value))) || Number(draft.std) <= 0) throw new Error('市场响应的均值和系数须为有限数字，标准差须为大于 0 的有限数字')
  return { indicator: draft.indicator, mean: Number(draft.mean), std: Number(draft.std), coefficient: Number(draft.coefficient) }
}

function MarketResponseFields({ value, onChange }: { value: MarketResponseDraft | null; onChange: (value: MarketResponseDraft | null) => void }) {
  return <>
    <label className="strategy-manage-field strategy-manage-field-span-full"><span>市场响应</span>
      <select value={value ? 'on' : 'off'} onChange={(event) => onChange(event.target.value === 'on' ? marketResponseDraft() : null)}><option value="off">不启用</option><option value="on">启用</option></select>
    </label>
    {value ? <><label className="strategy-manage-field"><span>市场指标</span><select value={value.indicator} onChange={(event) => onChange({ ...value, indicator: event.target.value as MarketResponseDraft['indicator'] })}><option value="is5">IS5</option><option value="f5">F5</option><option value="d10">D10</option><option value="cf20">CF20</option></select></label>
      {(['mean', 'std', 'coefficient'] as const).map((field) => <label className="strategy-manage-field" key={field}><span>{field === 'mean' ? '均值' : field === 'std' ? '标准差' : '系数'}</span><input type="text" inputMode="decimal" value={value[field]} onChange={(event) => onChange({ ...value, [field]: event.target.value })} /></label>)}
    </> : null}
  </>
}

function formatNumber(value: number, digits = 2) {
  if (!Number.isFinite(value)) {
    return '--'
  }
  return Number.isInteger(value) ? String(value) : value.toFixed(digits)
}

function buildChipStrategyEditorDraft(strategy: CyqChenStrategyDraft): ChipStrategyEditorDraft {
  return {
    name: strategy.name,
    holder: strategy.holder,
    direction: strategy.direction,
    when: strategy.when,
    bias: String(strategy.bias),
    market_response: strategy.market_response ? marketResponseDraft(strategy.market_response) : null,
  }
}

function buildEmptyChipStrategyDraft(): ChipStrategyEditorDraft {
  return {
    name: '',
    holder: 'main',
    direction: 'buy',
    when: '',
    bias: '',
    market_response: null,
  }
}

function buildChipStrategySearchText(strategy: CyqChenStrategyDraft) {
  return `${strategy.name} ${strategy.holder} ${strategy.direction} ${strategy.bias} ${strategy.when}`.toLowerCase()
}

function formatChipHolder(holder: CyqChenStrategyDraft['holder']) {
  return holder === 'main' ? '主力' : '散户'
}

function formatChipDirection(direction: CyqChenStrategyDraft['direction']) {
  return direction === 'buy' ? '买入' : '卖出'
}

export default function StrategyManagePage({ view = 'chip' }: {
  view?: StrategyManageView
}) {
  const [sourcePath, setSourcePath] = useState('')
  const [, setBusyAction] = useState<BusyAction>('loading')
  const [notice, setNotice] = useState('')
  const [error, setError] = useState('')
  const [chipRequiresReplacement, setChipRequiresReplacement] = useState(false)
  const [chipSellFallback, setChipSellFallback] = useState<'retail_first' | 'proportional' | null>(null)
  const [chipVersion, setChipVersion] = useState(5)

  const [chipStrategies, setChipStrategies] = useState<CyqChenStrategyDraft[]>([])
  const [chipStrategyFilePath, setChipStrategyFilePath] = useState('')
  const [chipStrategyFileExists, setChipStrategyFileExists] = useState(false)
  const [chipStrategySearchKeyword, setChipStrategySearchKeyword] = useState('')
  const [selectedChipStrategyGroupKey, setSelectedChipStrategyGroupKey] = useState('')
  const [chipStrategyDraft, setChipStrategyDraft] = useState<ChipStrategyEditorDraft | null>(null)
  const [chipSyntaxGuideOpen, setChipSyntaxGuideOpen] = useState(false)
  const [chipStrategyEditorMode, setChipStrategyEditorMode] = useState<EditorMode>('create')
  const [chipStrategyEditingIndex, setChipStrategyEditingIndex] = useState<number | null>(null)
  const [chipStrategyDeleteTarget, setChipStrategyDeleteTarget] = useState<ChipStrategyDeleteTarget | null>(null)
  const [chipStrategySaving, setChipStrategySaving] = useState(false)
  const [chipStrategyError, setChipStrategyError] = useState('')
  const [chipStrategyNotice, setChipStrategyNotice] = useState('')
  const [isAssetModalOpen, setIsAssetModalOpen] = useState(false)

  const normalizedChipStrategySearchKeyword = chipStrategySearchKeyword.trim().toLowerCase()
  const filteredChipStrategies = useMemo(() => {
    if (!normalizedChipStrategySearchKeyword) {
      return chipStrategies.map((strategy, index) => ({ strategy, index }))
    }
    return chipStrategies
      .map((strategy, index) => ({ strategy, index }))
      .filter(({ strategy }) =>
        buildChipStrategySearchText(strategy).includes(normalizedChipStrategySearchKeyword),
      )
  }, [chipStrategies, normalizedChipStrategySearchKeyword])
  const groupedChipStrategies = useMemo(
    () =>
      CHIP_STRATEGY_GROUPS.map((group) => ({
        ...group,
        items: filteredChipStrategies.filter(
          ({ strategy }) =>
            strategy.holder === group.holder && strategy.direction === group.direction,
        ),
      })),
    [filteredChipStrategies],
  )
  const visibleChipStrategyGroups = groupedChipStrategies.filter(
    (group) => !normalizedChipStrategySearchKeyword || group.items.length > 0,
  )
  const selectedChipStrategyGroup =
    visibleChipStrategyGroups.find((group) => group.key === selectedChipStrategyGroupKey) ??
    visibleChipStrategyGroups.find((group) => group.items.length > 0) ??
    visibleChipStrategyGroups[0] ??
    null

  function applyChipStrategyPage(page: CyqChenStrategyPageData) {
    setChipVersion(page.version)
    setChipSellFallback(page.sellFallback ?? null)
    setChipRequiresReplacement(page.requiresReplacement)
    setChipStrategies(page.strategies ?? [])
    setChipStrategyFilePath(page.filePath)
    setChipStrategyFileExists(page.exists)
  }

  async function loadPage() {
    try {
      const resolvedSourcePath = await ensureManagedSourcePath()
      setSourcePath(resolvedSourcePath)
      try {
        const chipPage = await getCyqChenStrategyPage(resolvedSourcePath)
        applyChipStrategyPage(chipPage)
        setChipStrategyError('')
        setChipStrategyNotice(chipPage.exists ? '' : 'chip_change_rule.toml 不存在，已载入默认筹码策略草稿。')
      } catch (chipLoadError) {
        setChipStrategies([])
        setChipStrategyError(`读取筹码变动策略失败: ${String(chipLoadError)}`)
        setChipStrategyNotice('')
      }
      try {
        const backupPage = await autoBackupCyqChenStrategyFileOnEntry(resolvedSourcePath)
        if (backupPage) {
          applyChipStrategyPage(backupPage)
          setNotice('已自动备份当前筹码策略')
        } else {
          setNotice('')
        }
      } catch (backupError) {
        setError(`自动备份当前策略失败: ${String(backupError)}`)
      }
    } catch (loadError) {
      setError(`读取策略管理失败: ${String(loadError)}`)
      setNotice('')
    } finally {
      setBusyAction('idle')
    }
  }

  useEffect(() => {
    void Promise.resolve().then(loadPage)
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [])

  function openCreateChipStrategyEditor() {
    setChipStrategyEditorMode('create')
    setChipStrategyEditingIndex(null)
    setChipStrategyDraft({
      ...buildEmptyChipStrategyDraft(),
      holder: selectedChipStrategyGroup?.holder ?? 'main',
      direction: selectedChipStrategyGroup?.direction ?? 'buy',
    })
    setChipStrategyError('')
    setChipStrategyNotice('')
  }

  function openEditChipStrategy(index: number) {
    const strategy = chipStrategies[index]
    if (!strategy) {
      return
    }
    setChipStrategyEditorMode('edit')
    setChipStrategyEditingIndex(index)
    setChipStrategyDraft(buildChipStrategyEditorDraft(strategy))
    setChipStrategyError('')
    setChipStrategyNotice('')
  }

  function openDuplicateChipStrategy(index: number) {
    const strategy = chipStrategies[index]
    if (!strategy) {
      return
    }
    setChipStrategyEditorMode('create')
    setChipStrategyEditingIndex(null)
    setChipStrategyDraft({
      ...buildChipStrategyEditorDraft(strategy),
      name: `${strategy.name} 副本`,
    })
    setChipStrategyError('')
    setChipStrategyNotice('')
  }

  function buildPreparedChipStrategyDraft() {
    if (!chipStrategyDraft) {
      throw new Error('没有可保存的筹码策略草稿')
    }
    const biasText = chipStrategyDraft.bias.trim()
    const direction = chipStrategyDraft.direction
    const prepared: CyqChenStrategyDraft = {
      market_response: chipVersion === 5 && direction === 'buy' ? parseMarketResponse(chipStrategyDraft.market_response) : null,
      name: chipStrategyDraft.name.trim(),
      holder: chipStrategyDraft.holder,
      direction,
      when: chipStrategyDraft.when.trim(),
      bias: biasText === '' ? Number.NaN : Number(biasText),
    }
    if (!prepared.name) {
      throw new Error('策略名称不能为空')
    }
    if (!prepared.when) {
      throw new Error('表达式不能为空')
    }
    if (!Number.isFinite(prepared.bias)) {
      throw new Error('偏好系数必须是合法数字')
    }
    return prepared
  }

  function buildNextChipStrategies(preparedDraft: CyqChenStrategyDraft) {
    if (chipStrategyEditorMode === 'edit' && chipStrategyEditingIndex !== null) {
      return chipStrategies.map((item, index) =>
        index === chipStrategyEditingIndex ? preparedDraft : item,
      )
    }
    return [...chipStrategies, preparedDraft]
  }

  async function onCheckChipStrategyDraft() {
    try {
      const preparedDraft = buildPreparedChipStrategyDraft()
      const message = await checkCyqChenStrategyFileDraft(buildNextChipStrategies(preparedDraft), chipVersion, chipSellFallback)
      setChipStrategyNotice(message)
      setChipStrategyError('')
    } catch (checkError) {
      setChipStrategyError(`检查筹码策略失败: ${String(checkError)}`)
      setChipStrategyNotice('')
    }
  }

  async function saveChipStrategies(nextStrategies: CyqChenStrategyDraft[], message: string) {
    if (!sourcePath.trim()) {
      setChipStrategyError('当前数据目录为空，请先到数据管理页确认目录。')
      return
    }
    setChipStrategySaving(true)
    setChipStrategyError('')
    try {
      const page = await saveCyqChenStrategyFile(sourcePath, nextStrategies, chipVersion, chipSellFallback)
      applyChipStrategyPage(page)
      setChipStrategyDraft(null)
      setChipStrategyEditingIndex(null)
      setChipStrategyNotice(message)
    } catch (saveError) {
      setChipStrategyError(`保存筹码变动策略失败: ${String(saveError)}`)
      setChipStrategyNotice('')
    } finally {
      setChipStrategySaving(false)
    }
  }

  async function onSaveChipStrategyDraft() {
    try {
      const preparedDraft = buildPreparedChipStrategyDraft()
      const nextStrategies = buildNextChipStrategies(preparedDraft)
      await checkCyqChenStrategyFileDraft(nextStrategies, chipVersion, chipSellFallback)
      await saveChipStrategies(
        nextStrategies,
        chipStrategyEditorMode === 'create' ? '筹码策略已新增。' : '筹码策略已更新。',
      )
    } catch (saveError) {
      setChipStrategyError(`筹码策略校验失败: ${String(saveError)}`)
      setChipStrategyNotice('')
    }
  }

  async function onConfirmDeleteChipStrategy() {
    if (!chipStrategyDeleteTarget) {
      return
    }
    const nextStrategies = chipStrategies.filter((_, index) => index !== chipStrategyDeleteTarget.index)
    setChipStrategyDeleteTarget(null)
    await saveChipStrategies(nextStrategies, `已删除筹码策略: ${chipStrategyDeleteTarget.name}`)
  }


  const isChipView = view === 'chip'

  return (
    <div className="strategy-manage-page">
      <section className="strategy-manage-card">
        <div className="strategy-manage-section-head">
          <div>
            <h2 className="strategy-manage-title">筹码变动策略</h2>
            <p className="strategy-manage-note">
              四方偏好模型：交易前库存决定规则输入，T+1结算，统一维护成本、来源和年龄账本。
            </p>
          </div>
          <span className="strategy-manage-tip">
            {chipStrategyFileExists ? chipStrategyFilePath : 'chip_change_rule.toml 未落盘'}
          </span>
        </div>

        <div className="strategy-manage-toolbar">
          <div className="strategy-manage-toolbar-left">
            <button
              className="strategy-manage-toolbar-btn strategy-manage-toolbar-btn-accent"
              type="button"
              onClick={() => setIsAssetModalOpen(true)}
            >
              策略资产中心
            </button>
            <button
              className="strategy-manage-toolbar-btn strategy-manage-toolbar-btn-primary"
              type="button"
              onClick={openCreateChipStrategyEditor}
              disabled={chipStrategySaving}
            >
              新建筹码策略
            </button>
            <button
              className="strategy-manage-toolbar-btn strategy-manage-toolbar-btn-secondary"
              type="button"
              onClick={() => setChipSyntaxGuideOpen(true)}
            >
              筹码语法说明
            </button>
            {chipStrategyDraft ? <span className="strategy-manage-tip">当前有未提交草稿</span> : null}
          </div>
        </div>

        <div className="strategy-manage-summary">
              <div className="strategy-manage-summary-item">
                <span>全部规则</span>
                <strong>{chipStrategies.length}</strong>
              </div>
              {(
                [
                  ['main-buy', '主力买入', 'main', 'buy'],
                  ['retail-buy', '散户买入', 'retail', 'buy'],
                  ['main-sell', '主力卖出', 'main', 'sell'],
                  ['retail-sell', '散户卖出', 'retail', 'sell'],
                ] as const
              ).map(([groupKey, label, holder, direction]) => (
                <button
                  key={groupKey}
                  type="button"
                  className="strategy-manage-summary-item"
                  style={{
                    textAlign: 'left',
                    cursor: 'pointer',
                    borderColor:
                      selectedChipStrategyGroup?.key === groupKey ? '#2563eb' : undefined,
                  }}
                  onClick={() => setSelectedChipStrategyGroupKey(groupKey)}
                >
                  <span>{label}</span>
                  <strong>
                    {
                      chipStrategies.filter(
                        (item) => item.holder === holder && item.direction === direction,
                      ).length
                    }
                  </strong>
                </button>
              ))}
        </div>

        <div className="strategy-manage-filter-grid">
          <label className="strategy-manage-field strategy-manage-field-span-full">
            <span>筹码策略搜索</span>
            <input
              value={chipStrategySearchKeyword}
              onChange={(event) => setChipStrategySearchKeyword(event.target.value)}
              placeholder="搜索筹码策略名称 / 表达式 / 主力 / 散户 / 买卖方向"
            />
          </label>
        </div>

        {notice ? <div className="strategy-manage-message strategy-manage-message-notice">{notice}</div> : null}
        {error ? <div className="strategy-manage-message strategy-manage-message-error">{error}</div> : null}
        {chipStrategyNotice ? <div className="strategy-manage-message strategy-manage-message-notice">{chipStrategyNotice}</div> : null}
        {chipStrategyError ? <div className="strategy-manage-message strategy-manage-message-error">{chipStrategyError}</div> : null}
      </section>

      {view === 'chip' ? (
      <section className="mi-card">
        <div className="mi-filter-bar">
          {filteredChipStrategies.length > 0 ? (
            <div className="msp-mode-tabs" role="tablist" aria-label="筹码策略分类">
              {visibleChipStrategyGroups.map((group) => (
                <button
                  className={`msp-mode-tab${group.key === selectedChipStrategyGroup?.key ? ' is-active' : ''}`}
                  key={group.key}
                  type="button"
                  role="tab"
                  aria-selected={group.key === selectedChipStrategyGroup?.key}
                  onClick={() => setSelectedChipStrategyGroupKey(group.key)}
                >
                  {chipVersion === 5 && group.direction === 'buy'
                    ? `${formatChipHolder(group.holder)}买入`
                    : group.title} ({group.items.length})
                </button>
              ))}
            </div>
          ) : <div />}

          <div className="msp-actions">
            <label className="msp-field" style={{ flexDirection: 'row', alignItems: 'center', gap: 6 }}>
              <span>卖出补足</span>
              <select
                aria-label="卖出补足方式"
                title="规则卖出不足时的成交补足方式；修改后需重建筹码历史。"
                value={chipSellFallback ?? 'proportional'}
                disabled={chipStrategySaving}
                style={{ width: 'auto' }}
                onChange={(event) => {
                  const policy = event.target.value as 'retail_first' | 'proportional'
                  void (async () => {
                    setChipStrategySaving(true)
                    try {
                      const page = await saveCyqChenStrategyFile(sourcePath, chipStrategies, chipVersion, policy)
                      applyChipStrategyPage(page)
                      setChipStrategyNotice('已保存卖出兜底方式；需重建筹码历史后生效。')
                    } catch (error) { setChipStrategyError(String(error)) }
                    finally { setChipStrategySaving(false) }
                  })()
                }}
              >
                <option value="retail_first">散户／套牢优先</option>
                <option value="proportional">主散库存等比例</option>
              </select>
            </label>
            <span className="msp-meta-pill msp-meta-muted">
              {normalizedChipStrategySearchKeyword
                ? `命中 ${filteredChipStrategies.length} / ${chipStrategies.length} 条`
                : `共 ${chipStrategies.length} 条`}
            </span>
          </div>
        </div>

        {chipRequiresReplacement ? (
          <div className="msp-notice msp-notice-warn" style={{ display: 'flex', alignItems: 'center', justifyContent: 'space-between', gap: 12, flexWrap: 'wrap' }}>
            <span>当前配置属于已停用协议，以下为新的四方偏好底座草稿。</span>
            <button
              type="button"
              className="msp-btn msp-btn-primary"
              disabled={chipStrategySaving}
              onClick={() => void saveChipStrategies(chipStrategies, '已启用四方偏好底座；请重建筹码历史。')}
            >
              启用四方偏好底座
            </button>
          </div>
        ) : null}

        {filteredChipStrategies.length === 0 ? (
          <div className="msp-editor-loading">
            {chipStrategies.length === 0 ? '当前尚未添加行为规则；买入偏好都为 0 时，成交归散户。' : '没有匹配当前搜索条件的筹码策略。'}
          </div>
        ) : selectedChipStrategyGroup?.items.length === 0 ? (
          <div className="msp-editor-loading">当前分类暂无策略。</div>
        ) : selectedChipStrategyGroup ? (
          <div className="mi-grid">
            {selectedChipStrategyGroup.items.map(({ strategy, index }) => (
              <article className="mi-ind-card" key={`${index}-${strategy.name}`}>
                <div className="mi-ind-head">
                  <div style={{ minWidth: 0 }}>
                    <div className="mi-ind-name" style={{ fontFamily: 'inherit' }}>
                      {strategy.name}
                    </div>
                    <div className="mi-ind-meta" style={{ display: 'flex', alignItems: 'center', gap: 6, flexWrap: 'wrap', marginTop: 4 }}>
                      <span className="msp-meta-pill msp-meta-muted">
                        #{index + 1} · {chipVersion === 5 && strategy.direction === 'buy'
                          ? `${formatChipHolder(strategy.holder)}买入`
                          : `${formatChipHolder(strategy.holder)}${formatChipDirection(strategy.direction)}`}
                      </span>
                      <span className={`msp-tag ${strategy.bias < 0 ? 'msp-tag-down' : 'msp-tag-up'}`}>
                        {strategy.bias < 0 ? '削弱' : '强化'} {strategy.bias > 0 ? `+${formatNumber(strategy.bias)}` : formatNumber(strategy.bias)}
                      </span>
                      {strategy.market_response ? (
                        <span className="msp-meta-pill">
                          市场响应 {strategy.market_response.indicator.toUpperCase()} · {formatNumber(strategy.market_response.coefficient)}
                        </span>
                      ) : null}
                    </div>
                  </div>
                  <div className="msp-row-ops">
                    <button className="msp-btn-xs" type="button" onClick={() => openEditChipStrategy(index)}>
                      编辑
                    </button>
                    <button className="msp-btn-xs" type="button" onClick={() => openDuplicateChipStrategy(index)}>
                      复制
                    </button>
                    <button
                      className="msp-btn-xs msp-btn-danger"
                      type="button"
                      onClick={() => setChipStrategyDeleteTarget({ index, name: strategy.name })}
                      disabled={chipStrategySaving}
                    >
                      删
                    </button>
                  </div>
                </div>
                <pre className="mi-ind-expr">{strategy.when}</pre>
              </article>
            ))}
          </div>
        ) : null}
      </section>
      ) : null}

      <StrategySyntaxGuideModal
        open={chipSyntaxGuideOpen}
        onClose={() => setChipSyntaxGuideOpen(false)}
      />

      {chipStrategyDeleteTarget ? (
        <div className="strategy-manage-modal-backdrop strategy-manage-modal-backdrop-confirm" role="presentation">
          <div className="strategy-manage-modal" role="dialog" aria-modal="true">
            <h3>删除筹码策略</h3>
            <p>
              即将删除筹码策略：<strong>{chipStrategyDeleteTarget.name}</strong>
            </p>
            <div className="strategy-manage-modal-actions">
              <button
                className="strategy-manage-toolbar-btn strategy-manage-toolbar-btn-danger"
                type="button"
                onClick={() => void onConfirmDeleteChipStrategy()}
                disabled={chipStrategySaving}
              >
                {chipStrategySaving ? '删除中...' : '确认删除'}
              </button>
              <button
                className="strategy-manage-toolbar-btn"
                type="button"
                onClick={() => setChipStrategyDeleteTarget(null)}
                disabled={chipStrategySaving}
              >
                取消
              </button>
            </div>
          </div>
        </div>
      ) : null}

      {chipStrategyDraft ? (
        <div className="strategy-manage-modal-backdrop strategy-manage-modal-backdrop-top" role="presentation">
          <div className="strategy-manage-modal strategy-manage-editor-modal" role="dialog" aria-modal="true">
            <div className="strategy-manage-list-head">
              <strong>
                {chipStrategyEditorMode === 'create'
                  ? '新建筹码策略'
                  : `编辑筹码策略 · ${chipStrategyDraft.name}`}
              </strong>
              <span>
                {chipVersion === 5 && chipStrategyDraft.direction === 'buy'
                  ? `${formatChipHolder(chipStrategyDraft.holder)}买入`
                  : `${formatChipHolder(chipStrategyDraft.holder)} · ${formatChipDirection(chipStrategyDraft.direction)}`}
              </span>
            </div>
            {chipStrategyError ? <div className="strategy-manage-message strategy-manage-message-error">{chipStrategyError}</div> : null}
            {chipStrategyNotice ? <div className="strategy-manage-message strategy-manage-message-notice">{chipStrategyNotice}</div> : null}
            <div className="strategy-manage-editor-grid">
              <label className="strategy-manage-field">
                <span>名称</span>
                <input
                  value={chipStrategyDraft.name}
                  onChange={(event) =>
                    setChipStrategyDraft((current) =>
                      current ? { ...current, name: event.target.value } : current,
                    )
                  }
                />
              </label>
                <label className="strategy-manage-field">
                  <span>规则类型</span>
                  <select
                    value={`${chipStrategyDraft.holder}-${chipStrategyDraft.direction}`}
                    onChange={(event) => {
                      const [holder, direction] = event.target.value.split('-') as [
                        CyqChenStrategyDraft['holder'],
                        CyqChenStrategyDraft['direction'],
                      ]
                      setChipStrategyDraft((current) =>
                        current ? { ...current, holder, direction } : current,
                      )
                    }}
                  >
                    <option value="main-buy">主力买入</option>
                    <option value="retail-buy">散户买入</option>
                    <option value="main-sell">主力卖出</option>
                    <option value="retail-sell">散户卖出</option>
                  </select>
                </label>


              <label className="strategy-manage-field">
                <span>偏好系数</span>
                <input type="text" inputMode="decimal" value={chipStrategyDraft.bias}
                  onChange={(event) => setChipStrategyDraft((current) => current ? { ...current, bias: event.target.value } : current)} />
                <small className="strategy-manage-field-help">
                  命中规则的系数相加后最低为0。买入按双方偏好比例分配；卖出按库存量乘偏好分配。负值用于削弱同组其他规则。
                </small>
              </label>
              {chipStrategyDraft.direction === 'buy' ? (
                <MarketResponseFields value={chipStrategyDraft.market_response} onChange={(value) => setChipStrategyDraft((current) => current ? { ...current, market_response: value } : current)} />
              ) : null}
              <label className="strategy-manage-field strategy-manage-field-span-full">
                <span>表达式</span>
                <textarea
                  rows={8}
                  value={chipStrategyDraft.when}
                  onChange={(event) =>
                    setChipStrategyDraft((current) =>
                      current ? { ...current, when: event.target.value } : current,
                    )
                  }
                />
                {chipStrategyDraft.direction === 'sell' ? (
                  <small className="strategy-manage-field-help">
                    AGE 是当前桶内这一批筹码的报价年龄，例如 AGE &gt;= 3 只对三天及以上批次生效，可与 RATEC 等条件组合。初始年龄未知；其他规则及兜底仍可能卖出年轻筹码。直接与固定数字比较可合组加速。
                  </small>
                ) : null}
              </label>
            </div>
            <div className="strategy-manage-editor-actions">
              <button
                className="strategy-manage-toolbar-btn strategy-manage-toolbar-btn-secondary"
                type="button"
                onClick={() => void onCheckChipStrategyDraft()}
                disabled={chipStrategySaving}
              >
                检查草稿
              </button>
              <button
                className="strategy-manage-toolbar-btn strategy-manage-toolbar-btn-primary"
                type="button"
                onClick={() => void onSaveChipStrategyDraft()}
                disabled={chipStrategySaving}
              >
                {chipStrategySaving ? '保存中...' : '保存'}
              </button>
              <button
                className="strategy-manage-toolbar-btn"
                type="button"
                onClick={() => {
                  setChipStrategyDraft(null)
                  setChipStrategyEditingIndex(null)
                  setChipStrategyError('')
                }}
                disabled={chipStrategySaving}
              >
                取消
              </button>
            </div>
          </div>
        </div>
      ) : null}

      <StrategyAssetModal
        open={isAssetModalOpen}
        sourcePath={sourcePath}
        initialAssetKind={isChipView ? 'chip' : 'rank'}
        onClose={() => setIsAssetModalOpen(false)}
        onActivated={() => {
          setBusyAction('loading')
          setError('')
          void loadPage()
        }}
      />
    </div>
  )
}
