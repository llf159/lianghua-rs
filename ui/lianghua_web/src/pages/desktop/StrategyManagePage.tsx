import { useEffect, useMemo, useRef, useState, type CSSProperties } from 'react'
import { ensureManagedSourcePath } from '../../apis/managedSource'
import {
  autoBackupCyqChenStrategyFileOnEntry,
  checkCyqChenStrategyFileDraft,
  getCyqChenStrategyPage,
  saveCyqChenStrategyFile,
  type ChipMarketResponse,
  type CyqChenStrategyDraft,
  type CyqChenStrategyPageData,
  type IndependentBuyConfig,
} from '../../apis/cyqChen'
import {
  editStrategyBacktestConfig,
  type StrategyBacktestEdit,
  checkStrategyManageSceneDraft,
  checkStrategyManageRuleDraft,
  createStrategyManageScene,
  createStrategyManageRule,
  getStrategyManagePage,
  removeStrategyManageScene,
  removeStrategyManageRules,
  saveStrategyManageRefactorFile,
  setStrategyManageRuleEnabled,
  setStrategyManageSceneEnabled,
  updateStrategyManageScene,
  updateStrategyManageRule,
  type StrategyManagePageData,
  type StrategyManageRuleDraft,
  type StrategyManageRuleItem,
  type StrategyManageSceneDraft,
  type StrategyManageSceneItem,
} from '../../apis/strategyManage'
import { autoBackupManagedActiveStrategyOnEntry } from '../../apis/strategyAssets'
import StrategyAssetModal from './StrategyAssetModal'
import StrategyExpressionPreview from './StrategyExpressionPreview'
import StrategyTrackingPanel from './StrategyTrackingPanel'
import { saveStrategyTrack, removeStrategyTrack, type TrackDefinition } from '../../apis/strategyTracking'
import './css/StrategyManagePage.css'

const STAGE_OPTIONS = ['base', 'trigger', 'confirm', 'risk', 'fail'] as const
const SCENE_DIRECTION_OPTIONS = ['long', 'short'] as const
const CHIP_STRATEGY_GROUPS = [
  { key: 'main-buy', holder: 'main', direction: 'buy', title: '主力买入' },
  { key: 'main-sell', holder: 'main', direction: 'sell', title: '主力卖出' },
  { key: 'retail-buy', holder: 'retail', direction: 'buy', title: '散户买入' },
  { key: 'retail-sell', holder: 'retail', direction: 'sell', title: '散户卖出' },
] as const
const STRATEGY_RULE_FILE_NAME = 'score_rule.toml'
const BULK_BOARD_GAP = 14
const BULK_POOL_SIDE_MIN_WIDTH = 360
const BULK_SCENE_SIDE_MIN_WIDTH = 1120
const BULK_SCENE_DOUBLE_MIN_WIDTH = 640
const BULK_STACK_BREAKPOINT =
  BULK_POOL_SIDE_MIN_WIDTH + BULK_SCENE_SIDE_MIN_WIDTH + BULK_BOARD_GAP
const BULK_STACK_SINGLE_SCENE_BREAKPOINT = BULK_SCENE_DOUBLE_MIN_WIDTH
const BULK_SCENE_BOX_MIN_HEIGHT = 180
const BULK_SCENE_GAP = 10

type BusyAction = 'idle' | 'loading' | 'checking' | 'saving' | 'deleting'
type EditorMode = 'create' | 'edit'
type SceneEditorMode = 'create' | 'edit'
type DeleteSceneTarget = Pick<StrategyManageSceneItem, 'name' | 'rule_count'>
type ChipStrategyDeleteTarget = { index: number; name: string }
type MarketResponseDraft = { indicator: ChipMarketResponse['indicator']; mean: string; std: string; coefficient: string }
type ChipStrategyEditorDraft = Omit<CyqChenStrategyDraft, 'effect' | 'market_response'> & {
  market_response: MarketResponseDraft | null
  bias: string
  response_target: 'evidence' | 'positive_strength' | 'negative_evidence_ceiling'
  eventTtlText: string
  eventCaptures: { name: string; expression: string }[]
}
type RefactorSceneDraft = StrategyManageSceneDraft & { id: string }
type RefactorRuleDraft = StrategyManageRuleDraft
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

function buildEmptyDraft(sceneName = ''): StrategyManageRuleDraft {
  return {
    name: '',
    enabled: true,
    scene_name: sceneName,
    stage: 'base',
    score: '',
    explain: '',
  }
}

function buildEmptySceneDraft(): StrategyManageSceneDraft {
  return {
    name: '',
    enabled: true,
    direction: 'long',
    observe_threshold: 1,
    trigger_threshold: 2,
    confirm_threshold: 3,
    fail_threshold: 1,
  }
}

function buildSceneDraftFromScene(scene: StrategyManageSceneItem): StrategyManageSceneDraft {
  return {
    name: scene.name,
    enabled: scene.enabled,
    direction: scene.direction,
    observe_threshold: scene.observe_threshold,
    trigger_threshold: scene.trigger_threshold,
    confirm_threshold: scene.confirm_threshold,
    fail_threshold: scene.fail_threshold,
  }
}

function buildDraftFromRule(rule: StrategyManageRuleItem): StrategyManageRuleDraft {
  return {
    name: rule.name,
    enabled: rule.enabled,
    scene_name: rule.scene_name,
    stage: rule.stage,
    score: rule.score,
    explain: rule.explain,
  }
}

function buildPreparedSceneDraft(draft: StrategyManageSceneDraft): StrategyManageSceneDraft {
  return {
    ...draft,
    name: draft.name.trim(),
    direction: draft.direction.trim().toLowerCase(),
  }
}

function createRefactorSceneId() {
  return `${Date.now()}-${Math.random()}`
}

function createRefactorSceneDraft(name = ''): RefactorSceneDraft {
  return {
    id: createRefactorSceneId(),
    name,
    enabled: true,
    direction: 'long',
    observe_threshold: 1,
    trigger_threshold: 2,
    confirm_threshold: 3,
    fail_threshold: 1,
  }
}

function buildRefactorSceneDraftFromScene(scene: StrategyManageSceneItem): RefactorSceneDraft {
  return {
    id: createRefactorSceneId(),
    name: scene.name,
    enabled: scene.enabled,
    direction: scene.direction,
    observe_threshold: scene.observe_threshold,
    trigger_threshold: scene.trigger_threshold,
    confirm_threshold: scene.confirm_threshold,
    fail_threshold: scene.fail_threshold,
  }
}

function parseRequiredNumber(value: string, label: string) {
  const trimmed = value.trim()
  if (!trimmed) {
    throw new Error(`${label} 不能为空`)
  }
  const parsed = Number(trimmed)
  if (!Number.isFinite(parsed)) {
    throw new Error(`${label} 必须是合法数字`)
  }
  return parsed
}

function buildPreparedDraft(draft: StrategyManageRuleDraft) {
  if (!draft.score.trim()) throw new Error('评分公式不能为空')
  return {
    ...draft,
    name: draft.name.trim(),
    scene_name: draft.scene_name.trim(),
    stage: draft.stage.trim(),
    score: draft.score.trim(),
    explain: draft.explain.trim(),
  }
}

function sceneStageSummary(rules: StrategyManageRuleItem[]) {
  const counts = new Map<string, number>()
  for (const rule of rules) {
    counts.set(rule.stage, (counts.get(rule.stage) ?? 0) + 1)
  }
  return Array.from(counts.entries())
    .map(([stage, count]) => `${stage} ${count}`)
    .join(' / ')
}

function buildRuleSearchText(rule: StrategyManageRuleItem) {
  return `${rule.name} ${rule.scene_name} ${rule.stage} ${rule.explain} ${rule.score}`.toLowerCase()
}

function RuleExpressionPreview({ rule }: { rule: StrategyManageRuleItem }) {
  return <StrategyExpressionPreview expression={rule.score} />
}

function buildSceneSearchText(scene: StrategyManageSceneItem) {
  return `${scene.name} ${scene.direction}`.toLowerCase()
}

function buildChipStrategyEditorDraft(strategy: CyqChenStrategyDraft): ChipStrategyEditorDraft {
  return {
    name: strategy.name,
    holder: strategy.holder,
    direction: strategy.direction,
    when: strategy.when,
    bias: String(strategy.effect.value),
    event: strategy.event,
    eventTtlText: String(strategy.event?.ttl ?? 20),
    eventCaptures: Object.entries(strategy.event?.capture ?? {}).map(([name, expression]) => ({ name, expression })),
    market_response: strategy.market_response ? marketResponseDraft(strategy.market_response) : null,
    response_target: strategy.effect.kind === 'strength_adjustment' ? 'positive_strength' : strategy.effect.kind === 'negative_ceiling' ? 'negative_evidence_ceiling' : 'evidence',
  }
}

function buildEmptyChipStrategyDraft(): ChipStrategyEditorDraft {
  return {
    name: '',
    holder: 'main',
    direction: 'buy',
    when: '',
    bias: '',
    eventTtlText: '20',
    eventCaptures: [],
    response_target: 'evidence',
    market_response: null,
  }
}

function buildChipStrategySearchText(strategy: CyqChenStrategyDraft) {
  return `${strategy.name} ${strategy.holder} ${strategy.direction} ${strategy.effect.value} ${strategy.when} ${JSON.stringify(strategy.event ?? {})}`.toLowerCase()
}

function formatChipHolder(holder: CyqChenStrategyDraft['holder']) {
  return holder === 'main' ? '主力' : '散户'
}

function formatChipDirection(direction: CyqChenStrategyDraft['direction']) {
  return direction === 'buy' ? '买入' : '卖出'
}

function splitStrategyCardColumns<T>(items: T[]) {
  const splitAt = Math.ceil(items.length / 2)
  return [items.slice(0, splitAt), items.slice(splitAt)]
}

export default function StrategyManagePage({ view = 'rules', backtest }: {
  view?: StrategyManageView
  backtest?: { configuration: string; sourcePath: string; onChange: (configuration: string) => void }
}) {
  const bulkModalRef = useRef<HTMLDivElement | null>(null)
  const bulkBoardRef = useRef<HTMLDivElement | null>(null)
  const bulkSceneStripRef = useRef<HTMLDivElement | null>(null)
  const bulkRulePoolRef = useRef<HTMLDivElement | null>(null)
  const [sourcePath, setSourcePath] = useState('')
  const [scenes, setScenes] = useState<StrategyManageSceneItem[]>([])
  const [rules, setRules] = useState<StrategyManageRuleItem[]>([])
  const [searchKeyword, setSearchKeyword] = useState('')
  const [selectedSceneName, setSelectedSceneName] = useState('')
  const [busyAction, setBusyAction] = useState<BusyAction>('loading')
  const [notice, setNotice] = useState('')
  const [error, setError] = useState('')
  const [editorError, setEditorError] = useState('')
  const [checkNotice, setCheckNotice] = useState('')
  const [sceneEditorError, setSceneEditorError] = useState('')
  const [editorMode, setEditorMode] = useState<EditorMode>('create')
  const [sceneEditorMode, setSceneEditorMode] = useState<SceneEditorMode>('create')
  const [editingOriginalName, setEditingOriginalName] = useState('')
  const [editingSceneOriginalName, setEditingSceneOriginalName] = useState('')
  const [draft, setDraft] = useState<StrategyManageRuleDraft | null>(null)
  const [tracks, setTracks] = useState<TrackDefinition[]>([])
  const [sceneDraft, setSceneDraft] = useState<StrategyManageSceneDraft | null>(null)
  const [deleteTarget, setDeleteTarget] = useState<StrategyManageRuleItem | null>(null)
  const [deleteSceneTarget, setDeleteSceneTarget] = useState<DeleteSceneTarget | null>(null)
  const [chipGlobalResponseDraft, setChipGlobalResponseDraft] = useState<{ response: MarketResponseDraft | null } | null>(null)
  const [chipRequiresReplacement, setChipRequiresReplacement] = useState(false)
  const [chipSellFallback, setChipSellFallback] = useState<'retail_first' | 'proportional' | null>(null)
  const [chipVersion, setChipVersion] = useState(4)
  const [chipIndependentBuy, setChipIndependentBuy] = useState<IndependentBuyConfig | null>(null)

  const [chipStrategies, setChipStrategies] = useState<CyqChenStrategyDraft[]>([])
  const [chipStrategyFilePath, setChipStrategyFilePath] = useState('')
  const [chipStrategyFileExists, setChipStrategyFileExists] = useState(false)
  const [chipStrategySearchKeyword, setChipStrategySearchKeyword] = useState('')
  const [selectedChipStrategyGroupKey, setSelectedChipStrategyGroupKey] = useState('')
  const [chipStrategyDraft, setChipStrategyDraft] = useState<ChipStrategyEditorDraft | null>(null)
  const [chipStrategyEditorMode, setChipStrategyEditorMode] = useState<EditorMode>('create')
  const [chipStrategyEditingIndex, setChipStrategyEditingIndex] = useState<number | null>(null)
  const [chipStrategyDeleteTarget, setChipStrategyDeleteTarget] = useState<ChipStrategyDeleteTarget | null>(null)
  const [chipStrategySaving, setChipStrategySaving] = useState(false)
  const [chipStrategyError, setChipStrategyError] = useState('')
  const [chipStrategyNotice, setChipStrategyNotice] = useState('')
  const [observeThresholdText, setObserveThresholdText] = useState('1')
  const [triggerThresholdText, setTriggerThresholdText] = useState('2')
  const [confirmThresholdText, setConfirmThresholdText] = useState('3')
  const [failThresholdText, setFailThresholdText] = useState('1')
  const [sceneDirectionText, setSceneDirectionText] = useState('long')
  const [isBulkEditorOpen, setIsBulkEditorOpen] = useState(false)
  const [refactorFileName, setRefactorFileName] = useState('score_rule_refactor.toml')
  const [refactorScenes, setRefactorScenes] = useState<RefactorSceneDraft[]>([])
  const [refactorRules, setRefactorRules] = useState<RefactorRuleDraft[]>([])
  const [bulkRuleSceneFilter, setBulkRuleSceneFilter] = useState('ALL')
  const [bulkRuleKeyword, setBulkRuleKeyword] = useState('')
  const [bulkActiveSceneName, setBulkActiveSceneName] = useState('')
  const [bulkNewSceneId, setBulkNewSceneId] = useState('')
  const [bulkError, setBulkError] = useState('')
  const [isAssetModalOpen, setIsAssetModalOpen] = useState(false)
  const [bulkBoardWidth, setBulkBoardWidth] = useState(0)
  const [bulkSceneStripHeight, setBulkSceneStripHeight] = useState(0)
  const [bulkStackRulePoolMaxHeight, setBulkStackRulePoolMaxHeight] = useState(0)

  const selectedScene = useMemo(
    () => scenes.find((item) => item.name === selectedSceneName) ?? null,
    [scenes, selectedSceneName],
  )
  const selectedSceneRules = useMemo(
    () => rules.filter((item) => item.scene_name === selectedSceneName),
    [rules, selectedSceneName],
  )
  const normalizedSearchKeyword = searchKeyword.trim().toLowerCase()
  const filteredScenes = useMemo(() => {
    if (!normalizedSearchKeyword) {
      return scenes
    }

    return scenes.filter((scene) => {
      if (buildSceneSearchText(scene).includes(normalizedSearchKeyword)) {
        return true
      }

      return rules.some(
        (rule) =>
          rule.scene_name === scene.name &&
          buildRuleSearchText(rule).includes(normalizedSearchKeyword),
      )
    })
  }, [normalizedSearchKeyword, rules, scenes])
  const selectedSceneFilteredRules = useMemo(() => {
    if (!normalizedSearchKeyword) {
      return selectedSceneRules
    }

    return selectedSceneRules.filter((rule) =>
      buildRuleSearchText(rule).includes(normalizedSearchKeyword),
    )
  }, [normalizedSearchKeyword, selectedSceneRules])
  const recentRules = useMemo(() => rules.slice(-4).reverse(), [rules])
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
      CHIP_STRATEGY_GROUPS.filter(
        (group) => group.key !== 'retail-buy',
      ).map((group) => ({
        ...group,
        items: filteredChipStrategies.filter(
          ({ strategy }) =>
            strategy.holder === group.holder && strategy.direction === group.direction,
        ),
      })),
    [chipVersion, filteredChipStrategies],
  )
  const visibleChipStrategyGroups = groupedChipStrategies.filter(
    (group) => !normalizedChipStrategySearchKeyword || group.items.length > 0,
  )
  const selectedChipStrategyGroup =
    visibleChipStrategyGroups.find((group) => group.key === selectedChipStrategyGroupKey) ??
    visibleChipStrategyGroups.find((group) => group.items.length > 0) ??
    visibleChipStrategyGroups[0] ??
    null
  const bulkFilteredRules = useMemo(() => {
    const chosenRuleNames = new Set(refactorRules.map((item) => item.name))
    const sceneFiltered =
      bulkRuleSceneFilter === 'ALL'
        ? rules
        : rules.filter((item) => item.scene_name === bulkRuleSceneFilter)

    const notChosen = sceneFiltered.filter((item) => !chosenRuleNames.has(item.name))
    const keyword = bulkRuleKeyword.trim().toLowerCase()
    if (!keyword) {
      return notChosen
    }

    return notChosen.filter((item) => buildRuleSearchText(item).includes(keyword))
  }, [rules, bulkRuleSceneFilter, bulkRuleKeyword, refactorRules])

  const bulkCandidateRuleCount = useMemo(() => {
    const chosenRuleNames = new Set(refactorRules.map((item) => item.name))
    return rules.filter((item) => !chosenRuleNames.has(item.name)).length
  }, [rules, refactorRules])

  const bulkValidationIssues = useMemo(() => {
    const issues: string[] = []

    const fileName = refactorFileName.trim()
    if (!fileName) {
      issues.push('输出文件名不能为空')
    }
    if (fileName !== STRATEGY_RULE_FILE_NAME) {
      issues.push(`输出文件名必须为 ${STRATEGY_RULE_FILE_NAME}（覆盖策略文件）`)
    }

    if (refactorScenes.length === 0) {
      issues.push('至少需要一个 Scene')
    }

    if (refactorRules.length === 0) {
      issues.push('至少需要一条 Rule')
    }

    const sceneNameSet = new Set<string>()
    for (const scene of refactorScenes) {
      const name = scene.name.trim()
      if (!name) {
        issues.push('存在空 Scene 名称')
        continue
      }
      const normalizedDirection = scene.direction.trim().toLowerCase()
      if (!SCENE_DIRECTION_OPTIONS.includes(normalizedDirection as (typeof SCENE_DIRECTION_OPTIONS)[number])) {
        issues.push(`Scene ${name} 的 direction 非法（仅支持 long/short）`)
      }
      if (sceneNameSet.has(name)) {
        issues.push(`Scene 名称重复: ${name}`)
      }
      sceneNameSet.add(name)
    }

    const ruleNameSet = new Set<string>()
    for (const rule of refactorRules) {
      const ruleName = rule.name.trim()
      if (!ruleName) {
        issues.push('存在空 Rule 名称')
      } else if (ruleNameSet.has(ruleName)) {
        issues.push(`Rule 名称重复: ${ruleName}`)
      }
      ruleNameSet.add(ruleName)

      if (!rule.scene_name.trim()) {
        issues.push(`Rule ${rule.name || '(未命名)'} 未设置 Scene`)
      } else if (!sceneNameSet.has(rule.scene_name.trim())) {
        issues.push(`Rule ${rule.name || '(未命名)'} 关联的 Scene 不存在: ${rule.scene_name}`)
      }

      if (!rule.score.trim()) issues.push(`Rule ${rule.name || '(未命名)'} 的评分公式不能为空`)

    }

    if (bulkCandidateRuleCount > 0) {
      issues.push(`候选池还有 ${bulkCandidateRuleCount} 条 Rule，必须全部归入 Scene 篮子后才能保存`)
    }

    return Array.from(new Set(issues))
  }, [bulkCandidateRuleCount, refactorFileName, refactorScenes, refactorRules])

  const refactorSceneNames = useMemo(
    () => refactorScenes.map((item) => item.name.trim()).filter(Boolean),
    [refactorScenes],
  )

  const refactorRulesByScene = useMemo(() => {
    const grouped = new Map<string, Array<{ rule: RefactorRuleDraft; index: number }>>()
    refactorSceneNames.forEach((name) => grouped.set(name, []))
    refactorRules.forEach((rule, index) => {
      const sceneName = rule.scene_name.trim()
      const list = grouped.get(sceneName)
      if (list) {
        list.push({ rule, index })
      }
    })
    return grouped
  }, [refactorRules, refactorSceneNames])
  function applyChipStrategyPage(page: CyqChenStrategyPageData) {
    setChipVersion(page.version)
    setChipSellFallback(page.sellFallback ?? null)
    setChipRequiresReplacement(page.requiresReplacement)
    setChipIndependentBuy(page.independentBuy ?? null)
    setChipStrategies(page.strategies ?? [])
    setChipStrategyFilePath(page.filePath)
    setChipStrategyFileExists(page.exists)
  }

  async function loadPage() {
    try {
      if (backtest) {
        const data = (await editStrategyBacktestConfig(backtest.configuration)).page
        setSourcePath(backtest.sourcePath)
        setScenes(data.scenes)
        setRules(data.rules)
        setTracks(data.tracks)
        setSelectedSceneName('')
        return
      }
      const resolvedSourcePath = await ensureManagedSourcePath()
      const data = await getStrategyManagePage(resolvedSourcePath)
      setSourcePath(resolvedSourcePath)
      setScenes(data.scenes ?? [])
      setRules(data.rules ?? [])
    setTracks(data.tracks ?? [])
      setSelectedSceneName((current) =>
        data.scenes.some((item) => item.name === current) ? current : '',
      )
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
        if (view === 'chip') {
          const backupPage = await autoBackupCyqChenStrategyFileOnEntry(resolvedSourcePath)
          if (backupPage) {
            applyChipStrategyPage(backupPage)
            setNotice('已自动备份当前筹码策略')
          } else {
            setNotice('')
          }
        } else {
          const backup = await autoBackupManagedActiveStrategyOnEntry()
          if (backup) {
            setNotice(`已自动备份当前策略: ${backup.folderName}`)
          } else {
            setNotice('')
          }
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

  function applyPageData(data: StrategyManagePageData, preferSceneName?: string) {
    setScenes(data.scenes ?? [])
    setRules(data.rules ?? [])
    setTracks(data.tracks ?? [])
    setSelectedSceneName((current) => {
      const nextName = backtest ? current : preferSceneName || current || ''
      return data.scenes.some((item) => item.name === nextName)
        ? nextName
        : ''
    })
  }

  async function updateBacktest(edit: StrategyBacktestEdit, apply = true) {
    if (!backtest) throw new Error('回测策略未载入')
    const next = await editStrategyBacktestConfig(backtest.configuration, edit)
    if (apply) backtest.onChange(next.configuration)
    return next.page
  }

  async function onToggleScene(scene: StrategyManageSceneItem) {
    setBusyAction('saving')
    setError('')
    try {
      applyPageData(backtest ? await updateBacktest({action: 'scene_enabled', name: scene.name, enabled: !scene.enabled}) : await setStrategyManageSceneEnabled(sourcePath, scene.name, !scene.enabled))
      setNotice(backtest ? '回测策略已更新。' : `${scene.name}已${scene.enabled ? '暂停' : '启用'}；历史榜单和回测请重新运行 Ranking Compute。`)
    } catch (toggleError) {
      setError(`切换场景失败: ${String(toggleError)}`)
    } finally {
      setBusyAction('idle')
    }
  }

  async function onToggleRule(rule: StrategyManageRuleItem) {
    setBusyAction('saving')
    setError('')
    try {
      applyPageData(backtest ? await updateBacktest({action: 'rule_enabled', name: rule.name, enabled: !rule.enabled}) : await setStrategyManageRuleEnabled(sourcePath, rule.name, !rule.enabled))
      const parentEnabled = scenes.find((scene) => scene.name === rule.scene_name)?.enabled
      setNotice(backtest ? '回测策略已更新。' : `${rule.name}已${rule.enabled ? '暂停' : '设为启用'}${!rule.enabled && !parentEnabled ? '，当前仍随场景暂停' : ''}；历史榜单和回测请重新运行 Ranking Compute。`)
    } catch (toggleError) {
      setError(`切换策略失败: ${String(toggleError)}`)
    } finally {
      setBusyAction('idle')
    }
  }

  function openCreateEditor(sceneName: string) {
    const nextDraft = buildEmptyDraft(sceneName)
    setEditorMode('create')
    setEditingOriginalName('')
    setDraft(nextDraft)
    setEditorError('')
    setCheckNotice('')
    setError('')
    setNotice('')
  }

  function openCreateSceneEditor() {
    const nextDraft = buildEmptySceneDraft()
    setSceneEditorMode('create')
    setEditingSceneOriginalName('')
    setSceneDraft(nextDraft)
    setSceneDirectionText(nextDraft.direction)
    setObserveThresholdText(String(nextDraft.observe_threshold))
    setTriggerThresholdText(String(nextDraft.trigger_threshold))
    setConfirmThresholdText(String(nextDraft.confirm_threshold))
    setFailThresholdText(String(nextDraft.fail_threshold))
    setSceneEditorError('')
    setError('')
    setNotice('')
  }

  function openBulkEditor() {
    const nextScenes = scenes.map((scene) => buildRefactorSceneDraftFromScene(scene))
    const initialSceneName =
      nextScenes.find((scene) => scene.name === selectedSceneName)?.name ??
      nextScenes[0]?.name ??
      ''
    setRefactorFileName(STRATEGY_RULE_FILE_NAME)
    setRefactorScenes(nextScenes)
    setRefactorRules(rules.map((rule) => buildDraftFromRule(rule)))
    setBulkRuleSceneFilter('ALL')
    setBulkRuleKeyword('')
    setBulkActiveSceneName(initialSceneName)
    setBulkNewSceneId('')
    setBulkError('')
    setIsBulkEditorOpen(true)
    setError('')
    setNotice('')
  }

  function closeBulkEditor() {
    setBulkBoardWidth(0)
    setBulkSceneStripHeight(0)
    setBulkStackRulePoolMaxHeight(0)
    setIsBulkEditorOpen(false)
    setBulkError('')
    setBulkRuleKeyword('')
    setBulkActiveSceneName('')
    setBulkNewSceneId('')
  }

  function clearBulkEditor() {
    setRefactorScenes([])
    setRefactorRules([])
    setBulkRuleSceneFilter('ALL')
    setBulkRuleKeyword('')
    setBulkActiveSceneName('')
    setBulkNewSceneId('')
    setBulkError('')
  }

  function addRefactorScene() {
    setRefactorScenes((current) => {
      const nextName = `scene_${current.length + 1}`
      const nextScene = createRefactorSceneDraft(nextName)
      setBulkActiveSceneName(nextName)
      setBulkNewSceneId(nextScene.id)
      return [...current, nextScene]
    })
  }

  function updateRefactorScene(sceneId: string, key: keyof RefactorSceneDraft, value: string) {
    setRefactorScenes((current) =>
      current.map((item) => {
        if (item.id !== sceneId) {
          return item
        }
        if (key === 'name') {
          return { ...item, name: value }
        }
        if (key === 'direction') {
          return { ...item, direction: value }
        }
        return { ...item, [key]: Number(value) }
      }),
    )
    setBulkNewSceneId((current) => (current === sceneId ? sceneId : current))
  }

  function removeRefactorScene(sceneId: string) {
    const removingScene = refactorScenes.find((item) => item.id === sceneId)
    const fallbackSceneName = refactorScenes.find((item) => item.id !== sceneId)?.name ?? ''
    setRefactorScenes((current) => current.filter((item) => item.id !== sceneId))
    if (removingScene) {
      setRefactorRules((current) => current.filter((item) => item.scene_name !== removingScene.name))
      if (bulkActiveSceneName === removingScene.name) {
        setBulkActiveSceneName(fallbackSceneName)
      }
      if (bulkNewSceneId === removingScene.id) {
        setBulkNewSceneId('')
      }
    }
  }

  function addRuleToRefactor(rule: StrategyManageRuleItem) {
    if (!bulkActiveSceneName.trim()) {
      setBulkError('请先点击一个 Scene 篮子')
      return
    }
    setRefactorRules((current) => {
      const exists = current.some((item) => item.name === rule.name)
      const uniqueName = exists ? `${rule.name}_${current.length + 1}` : rule.name
      return [
        ...current,
        {
          ...buildDraftFromRule(rule),
          name: uniqueName,
          scene_name: bulkActiveSceneName,
        },
      ]
    })
    setBulkError('')
  }

  function removeRuleFromScene(ruleIndex: number) {
    setRefactorRules((current) => current.filter((_, idx) => idx !== ruleIndex))
  }

  function openEditSceneEditor(scene: StrategyManageSceneItem) {
    const nextDraft = buildSceneDraftFromScene(scene)
    setSceneEditorMode('edit')
    setEditingSceneOriginalName(scene.name)
    setSceneDraft(nextDraft)
    setSceneDirectionText(nextDraft.direction)
    setObserveThresholdText(String(nextDraft.observe_threshold))
    setTriggerThresholdText(String(nextDraft.trigger_threshold))
    setConfirmThresholdText(String(nextDraft.confirm_threshold))
    setFailThresholdText(String(nextDraft.fail_threshold))
    setSceneEditorError('')
    setError('')
    setNotice('')
  }

  function openEditEditor(rule: StrategyManageRuleItem) {
    const nextDraft = buildDraftFromRule(rule)
    setEditorMode('edit')
    setEditingOriginalName(rule.name)
    setDraft(nextDraft)
    setEditorError('')
    setCheckNotice('')
    setError('')
    setNotice('')
  }

  function openCreateChipStrategyEditor() {
    setChipStrategyEditorMode('create')
    setChipStrategyEditingIndex(null)
    setChipStrategyDraft(buildEmptyChipStrategyDraft())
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

  function buildPreparedChipStrategyDraft() {
    if (!chipStrategyDraft) {
      throw new Error('没有可保存的筹码策略草稿')
    }
    const biasText = chipStrategyDraft.bias.trim()
    const direction = chipStrategyDraft.direction
    const holder =
      chipVersion === 4 && direction === 'buy' ? 'main' : chipStrategyDraft.holder
    const prepared: CyqChenStrategyDraft = {
      market_response: chipVersion === 4 && direction === 'buy' ? parseMarketResponse(chipStrategyDraft.market_response) : null,
      name: chipStrategyDraft.name.trim(),
      holder,
      direction,
      when: chipStrategyDraft.when.trim(),
      effect: {
        kind: direction === 'sell' ? 'sell_weight' : chipStrategyDraft.response_target === 'positive_strength' ? 'strength_adjustment' : chipStrategyDraft.response_target === 'negative_evidence_ceiling' ? 'negative_ceiling' : 'evidence',
        value: biasText === '' ? Number.NaN : Number(biasText),
      },
    }
    if (!prepared.name) {
      throw new Error('策略名称不能为空')
    }
    if (!prepared.when) {
      throw new Error('表达式不能为空')
    }
    if (!Number.isFinite(prepared.effect.value)) {
      throw new Error('作用值必须是合法数字')
    }
    if (chipStrategyDraft.event) {
      const ttlText = chipStrategyDraft.eventTtlText.trim()
      const ttl = Number(ttlText)
      if (!ttlText || !Number.isSafeInteger(ttl) || ttl <= 0) throw new Error('事件期限必须为正整数')
      const captures = chipStrategyDraft.eventCaptures
      if (new Set(captures.map((item) => item.name)).size !== captures.length) throw new Error('冻结变量名称不能重复')
      prepared.event = { ...chipStrategyDraft.event, ttl, capture: Object.fromEntries(captures.map((item) => [item.name.trim(), item.expression.trim()])) }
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
      const message = await checkCyqChenStrategyFileDraft(buildNextChipStrategies(preparedDraft), chipVersion, chipIndependentBuy, chipSellFallback)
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
      const page = await saveCyqChenStrategyFile(sourcePath, nextStrategies, chipVersion, chipIndependentBuy, chipSellFallback)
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
      await checkCyqChenStrategyFileDraft(nextStrategies, chipVersion, chipIndependentBuy, chipSellFallback)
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

  async function onSaveDraft() {
    if (!draft || isBusy) {
      return
    }
    if (!sourcePath.trim()) {
      setEditorError('当前数据目录为空，请先到数据管理页确认目录。')
      return
    }

    setBusyAction('saving')
    setEditorError('')
    setCheckNotice('')
    try {
      const preparedDraft = buildPreparedDraft(draft)
      const data = backtest
        ? await updateBacktest({action: 'rule', original_name: editorMode === 'edit' ? editingOriginalName : undefined, draft: preparedDraft})
        : editorMode === 'create'
          ? await createStrategyManageRule(sourcePath, preparedDraft)
          : await updateStrategyManageRule(sourcePath, editingOriginalName, preparedDraft)
      applyPageData(data, preparedDraft.scene_name)
      setDraft(null)
      setEditingOriginalName('')
      setNotice(editorMode === 'create' ? '规则已创建。' : '规则已更新。')
    } catch (saveError) {
      setEditorError(`保存策略失败: ${String(saveError)}`)
      setNotice('')
    } finally {
      setBusyAction('idle')
    }
  }

  async function onCheckDraft() {
    if (!draft || isBusy) {
      return
    }
    if (!sourcePath.trim()) {
      setEditorError('当前数据目录为空，无法检查草稿。')
      return
    }
    setBusyAction('checking')
    setEditorError('')
    setCheckNotice('')
    try {
      const preparedDraft = buildPreparedDraft(draft)
      const message = backtest
        ? (await updateBacktest({action: 'rule', original_name: editorMode === 'edit' ? editingOriginalName : undefined, draft: preparedDraft}, false), 'rule 草稿检查通过')
        : await checkStrategyManageRuleDraft(sourcePath, preparedDraft, editorMode === 'edit' ? editingOriginalName : undefined)
      setCheckNotice(message)
      setEditorError('')
    } catch (checkError) {
      setEditorError(`检查策略失败: ${String(checkError)}`)
      setCheckNotice('')
    } finally {
      setBusyAction('idle')
    }
  }

  async function onSaveSceneDraft() {
    if (!sceneDraft) {
      return
    }
    if (!sourcePath.trim()) {
      setSceneEditorError('当前数据目录为空，请先到数据管理页确认目录。')
      return
    }

    let preparedSceneDraft: StrategyManageSceneDraft
    try {
      preparedSceneDraft = buildPreparedSceneDraft({
        ...sceneDraft,
        direction: sceneDirectionText,
        observe_threshold: parseRequiredNumber(observeThresholdText, 'observe_threshold'),
        trigger_threshold: parseRequiredNumber(triggerThresholdText, 'trigger_threshold'),
        confirm_threshold: parseRequiredNumber(confirmThresholdText, 'confirm_threshold'),
        fail_threshold: parseRequiredNumber(failThresholdText, 'fail_threshold'),
      })
    } catch (parseError) {
      setSceneEditorError(String(parseError))
      return
    }
    try {
      const message = backtest
        ? (await updateBacktest({action: 'scene', original_name: sceneEditorMode === 'edit' ? editingSceneOriginalName : undefined, draft: preparedSceneDraft}, false), 'scene 草稿检查通过')
        : await checkStrategyManageSceneDraft(sourcePath, preparedSceneDraft, sceneEditorMode === 'edit' ? editingSceneOriginalName : undefined)
      setNotice(message)
      setSceneEditorError('')
    } catch (checkError) {
      setSceneEditorError(`scene 校验失败: ${String(checkError)}`)
      return
    }

    setBusyAction('saving')
    try {
      const data = backtest
        ? await updateBacktest({action: 'scene', original_name: sceneEditorMode === 'edit' ? editingSceneOriginalName : undefined, draft: preparedSceneDraft})
        : sceneEditorMode === 'create'
          ? await createStrategyManageScene(sourcePath, preparedSceneDraft)
          : await updateStrategyManageScene(sourcePath, editingSceneOriginalName, preparedSceneDraft)
      applyPageData(data)
      setSceneDraft(null)
      setEditingSceneOriginalName('')
      setNotice(sceneEditorMode === 'create' ? 'scene 已创建。' : 'scene 已更新。')
    } catch (saveError) {
      setSceneEditorError(`保存 scene 失败: ${String(saveError)}`)
    } finally {
      setBusyAction('idle')
    }
  }

  async function onSaveBulkScene() {
    if (!sourcePath.trim()) {
      setBulkError('当前数据目录为空，请先到数据管理页确认目录。')
      return
    }

    if (bulkValidationIssues.length > 0) {
      setBulkError(`请先修正后再保存：${bulkValidationIssues[0]}`)
      return
    }

    setBusyAction('saving')
    setBulkError('')
    setError('')
    try {
      const preferredSceneName = bulkActiveSceneName
      const outputPath = await saveStrategyManageRefactorFile(sourcePath, refactorFileName.trim(), {
        scenes: refactorScenes.map((scene) => ({
          name: scene.name.trim(),
          enabled: scene.enabled,
          direction: scene.direction.trim().toLowerCase(),
          observe_threshold: scene.observe_threshold,
          trigger_threshold: scene.trigger_threshold,
          confirm_threshold: scene.confirm_threshold,
          fail_threshold: scene.fail_threshold,
        })),
        rules: refactorRules.map((rule) => ({
          ...rule,
          name: rule.name.trim(),
          scene_name: rule.scene_name.trim(),
          stage: rule.stage.trim(),
          score: rule.score.trim(),
          explain: rule.explain.trim(),
        })),
      })
      const refreshedData = await getStrategyManagePage(sourcePath)
      applyPageData(refreshedData, preferredSceneName)
      closeBulkEditor()
      setNotice(`当前策略已保存: ${outputPath}`)
    } catch (bulkSaveError) {
      setBulkError(`整体编辑保存失败: ${String(bulkSaveError)}`)
      setNotice('')
    } finally {
      setBusyAction('idle')
    }
  }

  async function onConfirmDeleteScene() {
    if (!deleteSceneTarget) {
      return
    }
    if (!sourcePath.trim()) {
      setError('当前数据目录为空，请先到数据管理页确认目录。')
      return
    }
    setBusyAction('deleting')
    setError('')
    try {
      const data = backtest ? await updateBacktest({action: 'remove_scene', name: deleteSceneTarget.name}) : await removeStrategyManageScene(sourcePath, deleteSceneTarget.name)
      applyPageData(data)
      if (editingSceneOriginalName === deleteSceneTarget.name) {
        setSceneDraft(null)
        setEditingSceneOriginalName('')
      }
      if (selectedSceneName === deleteSceneTarget.name) {
        setSelectedSceneName('')
      }
      setNotice(`已删除 scene: ${deleteSceneTarget.name}`)
      setDeleteSceneTarget(null)
    } catch (deleteError) {
      setError(`删除 scene 失败: ${String(deleteError)}`)
      setNotice('')
    } finally {
      setBusyAction('idle')
    }
  }

  async function onConfirmDelete() {
    if (!deleteTarget) {
      return
    }
    if (!sourcePath.trim()) {
      setError('当前数据目录为空，请先到数据管理页确认目录。')
      return
    }
    setBusyAction('deleting')
    setError('')
    try {
      const data = backtest ? await updateBacktest({action: 'remove_rules', names: [deleteTarget.name]}) : await removeStrategyManageRules(sourcePath, [deleteTarget.name])
      applyPageData(data, deleteTarget.scene_name)
      if (editingOriginalName === deleteTarget.name) {
        setDraft(null)
        setEditingOriginalName('')
      }
      setNotice(`已删除规则: ${deleteTarget.name}`)
      setDeleteTarget(null)
    } catch (deleteError) {
      setError(`删除规则失败: ${String(deleteError)}`)
      setNotice('')
    } finally {
      setBusyAction('idle')
    }
  }

  const isBusy = busyAction !== 'idle'
  const isEditing = draft !== null
  const isChipView = view === 'chip'
  const isDeleteSceneBlocked = Boolean(deleteSceneTarget && deleteSceneTarget.rule_count > 0)
  const bulkTotalRuleCount = rules.length
  const bulkBucketRuleCount = refactorRules.length
  const bulkPendingCount = bulkCandidateRuleCount
  const bulkSceneStripMinHeight = BULK_SCENE_BOX_MIN_HEIGHT * 2 + BULK_SCENE_GAP
  const bulkResolvedSceneStripHeight = Math.max(bulkSceneStripHeight, bulkSceneStripMinHeight)
  const bulkResolvedStackRulePoolMaxHeight = Math.max(bulkStackRulePoolMaxHeight, 240)
  const bulkLayoutMode =
    bulkBoardWidth > 0 && bulkBoardWidth <= BULK_STACK_SINGLE_SCENE_BREAKPOINT
      ? 'stack-single'
      : bulkBoardWidth > 0 && bulkBoardWidth <= BULK_STACK_BREAKPOINT
        ? 'stack-double'
        : 'split'
  const bulkBoardStyle = useMemo(
    () =>
      ({
        '--strategy-manage-bulk-board-gap': `${BULK_BOARD_GAP}px`,
        '--strategy-manage-bulk-pool-side-min-width': `${BULK_POOL_SIDE_MIN_WIDTH}px`,
        '--strategy-manage-bulk-scene-side-min-width': `${BULK_SCENE_SIDE_MIN_WIDTH}px`,
        '--strategy-manage-bulk-scene-box-min-height': `${BULK_SCENE_BOX_MIN_HEIGHT}px`,
        '--strategy-manage-bulk-scene-gap': `${BULK_SCENE_GAP}px`,
        '--strategy-manage-bulk-scene-strip-min-height': `${bulkSceneStripMinHeight}px`,
        '--strategy-manage-bulk-scene-strip-height': `${bulkResolvedSceneStripHeight}px`,
        '--strategy-manage-bulk-stack-rule-pool-max-height': `${bulkResolvedStackRulePoolMaxHeight}px`,
      }) as CSSProperties,
    [
      bulkResolvedSceneStripHeight,
      bulkResolvedStackRulePoolMaxHeight,
      bulkSceneStripMinHeight,
    ],
  )

  useEffect(() => {
    if (!isBulkEditorOpen) return

    const modalElement = bulkModalRef.current
    const boardElement = bulkBoardRef.current
    const sceneStripElement = bulkSceneStripRef.current
    const rulePoolElement = bulkRulePoolRef.current
    if (
      !modalElement ||
      !boardElement ||
      !sceneStripElement ||
      !rulePoolElement ||
      typeof ResizeObserver === 'undefined'
    ) {
      return
    }

    let frameId = 0
    const syncLayoutMetrics = () => {
      if (frameId) {
        window.cancelAnimationFrame(frameId)
      }
      frameId = window.requestAnimationFrame(() => {
        const nextBoardWidth = Math.round(boardElement.getBoundingClientRect().width)
        const nextSceneStripHeight = Math.round(sceneStripElement.getBoundingClientRect().height)
        const modalRect = modalElement.getBoundingClientRect()
        const rulePoolRect = rulePoolElement.getBoundingClientRect()
        const nextStackRulePoolMaxHeight = Math.max(
          240,
          Math.round(modalRect.bottom - rulePoolRect.top - 24),
        )
        setBulkBoardWidth((current) => (current === nextBoardWidth ? current : nextBoardWidth))
        setBulkSceneStripHeight((current) =>
          current === nextSceneStripHeight ? current : nextSceneStripHeight,
        )
        setBulkStackRulePoolMaxHeight((current) =>
          current === nextStackRulePoolMaxHeight ? current : nextStackRulePoolMaxHeight,
        )
      })
    }

    syncLayoutMetrics()
    const observer = new ResizeObserver(syncLayoutMetrics)
    observer.observe(modalElement)
    observer.observe(boardElement)
    observer.observe(sceneStripElement)
    observer.observe(rulePoolElement)
    modalElement.addEventListener('scroll', syncLayoutMetrics, { passive: true })
    window.addEventListener('resize', syncLayoutMetrics)

    return () => {
      observer.disconnect()
      modalElement.removeEventListener('scroll', syncLayoutMetrics)
      window.removeEventListener('resize', syncLayoutMetrics)
      if (frameId) {
        window.cancelAnimationFrame(frameId)
      }
    }
  }, [isBulkEditorOpen, refactorScenes.length, refactorRules.length, bulkNewSceneId])

  return (
    <div className={`strategy-manage-page${backtest ? ' is-backtest' : ''}`}>
      <section className="strategy-manage-card">
        {!backtest ? <div className="strategy-manage-section-head">
          <div>
            <h2 className="strategy-manage-title">{isChipView ? '筹码变动策略' : '打分策略管理'}</h2>
            <p className="strategy-manage-note">
              {isChipView
                ? 'V4：交易前库存决定规则输入，T+1结算，统一维护成本、来源和年龄账本。'
                : '管理当前生效的打分策略，导入和备份可在策略资产中心处理。'}
            </p>
          </div>
          <span className="strategy-manage-tip">
            {isChipView
              ? (chipStrategyFileExists ? chipStrategyFilePath : 'chip_change_rule.toml 未落盘')
              : `普通 ${rules.length} 条 · 跟踪 ${tracks.length} 条`}
          </span>
        </div> : null}

        <div className="strategy-manage-toolbar">
          <div className="strategy-manage-toolbar-left">
            {!backtest ? <button
              className="strategy-manage-toolbar-btn strategy-manage-toolbar-btn-accent"
              type="button"
              onClick={() => setIsAssetModalOpen(true)}
            >
              策略资产中心
            </button> : null}
            {isChipView ? (
              <button
                className="strategy-manage-toolbar-btn strategy-manage-toolbar-btn-primary"
                type="button"
                onClick={openCreateChipStrategyEditor}
                disabled={chipStrategySaving}
              >
                新建筹码策略
              </button>
            ) : (
              <>
                <button
                  className="strategy-manage-toolbar-btn strategy-manage-toolbar-btn-primary"
                  type="button"
                  onClick={openCreateSceneEditor}
                >
                  新建 Scene
                </button>
                {!backtest ? <button
                  className="strategy-manage-toolbar-btn strategy-manage-toolbar-btn-secondary"
                  type="button"
                  onClick={openBulkEditor}
                >
                  策略整体编辑
                </button> : null}
              </>
            )}
            {isChipView && chipVersion === 4 && chipIndependentBuy ? <button className="strategy-manage-toolbar-btn strategy-manage-toolbar-btn-secondary" type="button" onClick={() => {
              setChipStrategyError(''); setChipStrategyNotice('')
              setChipGlobalResponseDraft({ response: chipIndependentBuy.positive_market_response ? marketResponseDraft(chipIndependentBuy.positive_market_response) : null })
            }}>全局市场响应</button> : null}
            {isEditing || chipStrategyDraft ? <span className="strategy-manage-tip">当前有未提交草稿</span> : null}
          </div>
        </div>

        {!backtest ? <div className="strategy-manage-summary">
          {isChipView ? (
            <>
              <div className="strategy-manage-summary-item">
                <span>V4筹码生成底座</span>
                <strong>{chipStrategies.length}</strong>
              </div>

              <div className="strategy-manage-summary-item">
                <span>{chipVersion === 4 ? '主力方向证据' : '主力策略'}</span>
                <strong>
                  {chipStrategies.filter((item) =>
                    chipVersion === 4
                      ? item.direction === 'buy'
                      : item.holder === 'main',
                  ).length}
                </strong>
              </div>
              <div className="strategy-manage-summary-item">
                <span>{chipVersion === 4 ? '卖出规则' : '散户策略'}</span>
                <strong>
                  {chipStrategies.filter((item) =>
                    chipVersion === 4
                      ? item.direction === 'sell'
                      : item.holder === 'retail',
                  ).length}
                </strong>
              </div>
            </>
          ) : (
            <>
              <div className="strategy-manage-summary-item">
                <span>Scene 数量</span>
                <strong>{scenes.length}</strong>
              </div>
              <div className="strategy-manage-summary-item">
                <span>Rule 数量</span>
                <strong>{rules.length}</strong>
              </div>

            </>
          )}
        </div> : null}

        <div className="strategy-manage-filter-grid">
          <label className="strategy-manage-field strategy-manage-field-span-full">
            <span>{isChipView ? '筹码策略搜索' : '策略搜索'}</span>
            <input
              value={isChipView ? chipStrategySearchKeyword : searchKeyword}
              onChange={(event) =>
                isChipView
                  ? setChipStrategySearchKeyword(event.target.value)
                  : setSearchKeyword(event.target.value)
              }
              placeholder={
                isChipView
                  ? '搜索筹码策略名称 / 表达式 / 主力 / 散户 / 买卖方向'
                  : '搜索 scene / rule 名称 / 表达式 / 说明 / stage / scope'
              }
            />
          </label>
        </div>

        {notice ? <div className="strategy-manage-message strategy-manage-message-notice">{notice}</div> : null}
        {error ? <div className="strategy-manage-message strategy-manage-message-error">{error}</div> : null}
        {isChipView && chipStrategyNotice ? <div className="strategy-manage-message strategy-manage-message-notice">{chipStrategyNotice}</div> : null}
        {isChipView && chipStrategyError ? <div className="strategy-manage-message strategy-manage-message-error">{chipStrategyError}</div> : null}
      </section>

      {view === 'rules' ? <StrategyTrackingPanel tracks={tracks} scenes={scenes.map((scene) => scene.name)} disabled={busyAction !== 'idle'}
        onSave={async (draft) => {
          if (backtest) applyPageData(await updateBacktest({ action: 'track', draft }))
          else { await saveStrategyTrack(sourcePath, draft); applyPageData(await getStrategyManagePage(sourcePath)) }
        }}
        onRemove={async (id) => {
          if (backtest) applyPageData(await updateBacktest({ action: 'remove_track', id }))
          else { await removeStrategyTrack(sourcePath, id); applyPageData(await getStrategyManagePage(sourcePath)) }
        }} /> : null}

      {view === 'rules' ? (
        <>
      <section className="strategy-manage-card">
        <div className="strategy-manage-list-head">
          <strong>Scene 总览</strong>
          <span>
            {normalizedSearchKeyword
              ? `匹配 ${filteredScenes.length} / ${scenes.length} 个 scene`
              : `${scenes.length} 个 scene`}
          </span>
        </div>
        {filteredScenes.length === 0 ? (
          <div className="strategy-manage-empty">没有匹配当前搜索条件的 scene / rule。</div>
        ) : scenes.length === 0 ? (
          <div className="strategy-manage-empty">当前规则文件里没有 scene。</div>
        ) : (
          <div className="strategy-manage-scene-grid">
            {filteredScenes.map((scene) => {
              const sceneRules = rules.filter((item) => item.scene_name === scene.name)
              const matchedRuleCount = normalizedSearchKeyword
                ? sceneRules.filter((item) =>
                    buildRuleSearchText(item).includes(normalizedSearchKeyword),
                  ).length
                : sceneRules.length
              return (
                <div
                  key={scene.name}
                  role="button"
                  tabIndex={0}
                  className={`strategy-manage-scene-card${scene.enabled ? '' : ' is-excluded'}`}
                  onClick={() => setSelectedSceneName(scene.name)}
                  onKeyDown={(event) => {
                    if (event.target === event.currentTarget && (event.key === 'Enter' || event.key === ' ')) {
                      event.preventDefault()
                      setSelectedSceneName(scene.name)
                    }
                  }}
                >
                  <div className="strategy-manage-scene-card-head">
                    <strong>{scene.name}</strong>
                    <div className="strategy-manage-rule-card-actions">
                      <span>
                        {normalizedSearchKeyword
                          ? `命中 ${matchedRuleCount} / ${scene.rule_count} 条`
                          : `${sceneRules.filter((rule) => rule.enabled && scene.enabled).length} / ${scene.rule_count} 条生效`}
                      </span>
                      <button
                        type="button"
                        className="strategy-manage-inline-btn"
                        onClick={(event) => { event.stopPropagation(); void onToggleScene(scene) }}
                        disabled={isBusy}
                        aria-label={`${scene.enabled ? '暂停' : '启用'}场景 ${scene.name}`}
                      >
                        {scene.enabled ? '暂停场景' : '启用场景'}
                      </button>
                      <button
                        type="button"
                        className="strategy-manage-inline-btn"
                        onClick={(event) => {
                          event.stopPropagation()
                          openEditSceneEditor(scene)
                        }}
                      >
                        配置
                      </button>
                      <button
                        type="button"
                        className="strategy-manage-inline-btn is-danger"
                        onClick={(event) => {
                          event.stopPropagation()
                          setDeleteSceneTarget({ name: scene.name, rule_count: scene.rule_count })
                        }}
                        disabled={isBusy}
                      >
                        删除
                      </button>
                    </div>
                  </div>
                  <div className="strategy-manage-scene-metrics">
                    <span>direction {scene.direction}</span>
                    <span>observe {formatNumber(scene.observe_threshold)}</span>
                    <span>trigger {formatNumber(scene.trigger_threshold)}</span>
                    <span>confirm {formatNumber(scene.confirm_threshold)}</span>
                    <span>fail {formatNumber(scene.fail_threshold)}</span>
                  </div>
                  <p className="strategy-manage-note">{sceneStageSummary(sceneRules) || '暂无规则'}</p>
                </div>
              )
            })}
          </div>
        )}
      </section>

      {!backtest ? <section className="strategy-manage-card">
        <div className="strategy-manage-list-head">
          <strong>近期新增</strong>
          <span>策略文件末尾 {recentRules.length} 条 rule</span>
        </div>
        {recentRules.length === 0 ? (
          <div className="strategy-manage-empty">当前规则文件里没有 rule。</div>
        ) : (
          <div className="strategy-manage-recent-rule-grid">
            {splitStrategyCardColumns(recentRules).map((column, columnIndex) => (
              <div className="strategy-manage-rule-card-column" key={`recent-${columnIndex}`}>
                {column.map((rule) => {


                  return (
                <article className={`strategy-manage-rule-card strategy-manage-rule-card-compact strategy-manage-rule-card-recent${rule.enabled && scenes.find((scene) => scene.name === rule.scene_name)?.enabled ? '' : ' is-excluded'}`} key={rule.name}>
                  <div className="strategy-manage-rule-card-head">
                    <div>
                      <div className="strategy-manage-rule-card-name">{rule.name}</div>
                      <div className="strategy-manage-rule-card-source">
                        {rule.scene_name} · #{rule.index + 1} · 数值公式
                      </div>
                    </div>
                    <div className="strategy-manage-rule-card-actions">
                      <button className="strategy-manage-inline-btn" type="button" onClick={() => void onToggleRule(rule)} disabled={isBusy}>
                        {rule.enabled ? '暂停' : '启用'}
                      </button>
                      <button className="strategy-manage-inline-btn" type="button" onClick={() => openEditEditor(rule)}>
                        编辑
                      </button>
                      <button className="strategy-manage-inline-btn is-danger" type="button" onClick={() => setDeleteTarget(rule)} disabled={isBusy}>
                        删除
                      </button>
                    </div>
                  </div>
                  <p className="strategy-manage-note strategy-manage-rule-explanation">{rule.explain}</p>
                  <div className="strategy-manage-rule-metrics strategy-manage-rule-metrics-recent">
                    <div className="strategy-manage-summary-item"><span>得分</span><strong>公式每日计算</strong></div>
                    <div className="strategy-manage-summary-item">
                      <span>Stage</span>
                      <strong>{rule.stage}</strong>
                    </div>
                  </div>
                  <RuleExpressionPreview rule={rule} />
                </article>
                  )
                })}
              </div>
            ))}
          </div>
        )}
      </section> : null}
        </>
      ) : null}

      {view === 'chip' ? (
      <section className="strategy-manage-card strategy-manage-chip-card">
        <div className="strategy-manage-section-head">
          <div>
            <h3 className="strategy-manage-subtitle">策略列表</h3>
          </div>
          <span className="strategy-manage-tip">
            {normalizedChipStrategySearchKeyword
              ? `命中 ${filteredChipStrategies.length} / ${chipStrategies.length} 条`
              : `${chipStrategies.length} 条`}
          </span>
        </div>

        <label className="strategy-manage-field">
          <span>卖出不足时补足成交</span>
          <select value={chipSellFallback ?? 'proportional'} disabled={chipStrategySaving} onChange={(event) => {
            const policy = event.target.value as 'retail_first' | 'proportional'
            void (async () => {
              setChipStrategySaving(true)
              try {
                const page = await saveCyqChenStrategyFile(sourcePath, chipStrategies, chipVersion, chipIndependentBuy, policy)
                applyChipStrategyPage(page)
                setChipStrategyNotice('已保存卖出兜底方式；需重建筹码历史后生效。')
              } catch (error) { setChipStrategyError(String(error)) }
              finally { setChipStrategySaving(false) }
            })()
          }}>
            <option value="retail_first">优先散户／套牢库存，再补足其余</option>
            <option value="proportional">按剩余主散库存等比例补足</option>
          </select>
          <small>总成交量仍由换手决定，零权重不代表锁仓；单股测试展示兜底卖出量。</small>
        </label>

        {chipRequiresReplacement ? <div className="strategy-manage-note">
          <p>当前配置属于已停用协议，不能计算。以下是新的V4中性底座草稿，不包含旧规则。</p>
          <button type="button" disabled={chipStrategySaving} onClick={() => void saveChipStrategies(chipStrategies, '已启用V4中性底座；请重建筹码历史。')}>启用V4中性底座</button>
        </div> : null}
        {filteredChipStrategies.length === 0 ? (
          <div className="strategy-manage-empty">{chipStrategies.length === 0 ? '当前为中性底座，尚未添加行为规则。' : '没有匹配当前搜索条件的筹码策略。'}</div>
        ) : (
          <div className="strategy-manage-chip-browser">
            <div className="strategy-manage-chip-tabs" role="tablist" aria-label="筹码策略分类">
              {visibleChipStrategyGroups.map((group) => (
                <button
                  className={`strategy-manage-chip-tab${group.key === selectedChipStrategyGroup?.key ? ' is-active' : ''}`}
                  key={group.key}
                  type="button"
                  role="tab"
                  aria-selected={group.key === selectedChipStrategyGroup?.key}
                  onClick={() => setSelectedChipStrategyGroupKey(group.key)}
                >
                  <span>
                    {chipVersion === 4 && group.key === 'main-buy'
                      ? '主力方向证据'
                      : group.title}
                  </span>
                  <strong>{group.items.length}</strong>
                </button>
              ))}
            </div>

            {selectedChipStrategyGroup?.items.length === 0 ? (
              <div className="strategy-manage-empty">当前分类暂无策略。</div>
            ) : selectedChipStrategyGroup ? (
              <div className="strategy-manage-chip-rule-grid">
                {splitStrategyCardColumns(selectedChipStrategyGroup.items).map((column, columnIndex) => (
                  <div className="strategy-manage-rule-card-column" key={`chip-${columnIndex}`}>
                    {column.map(({ strategy, index }) => (
                      <article className="strategy-manage-rule-card strategy-manage-rule-card-compact" key={`${index}-${strategy.name}`}>
                    <div className="strategy-manage-rule-card-head">
                      <div>
                        <div className="strategy-manage-rule-card-name">{strategy.name}</div>
                        <div className="strategy-manage-rule-card-source">
                          #{index + 1} · {chipVersion === 4 && strategy.direction === 'buy'
                            ? '主力方向证据'
                            : `${formatChipHolder(strategy.holder)} · ${formatChipDirection(strategy.direction)}`}
                        </div>
                      </div>
                      <div className="strategy-manage-rule-card-actions">
                        <button className="strategy-manage-inline-btn" type="button" onClick={() => openEditChipStrategy(index)}>
                          编辑
                        </button>
                        <button
                          className="strategy-manage-inline-btn is-danger"
                          type="button"
                          onClick={() => setChipStrategyDeleteTarget({ index, name: strategy.name })}
                          disabled={chipStrategySaving}
                        >
                          删除
                        </button>
                      </div>
                    </div>
                    <div className={`strategy-manage-rule-metrics strategy-manage-rule-metrics-recent${chipVersion === 4 && strategy.direction === 'buy' ? ' is-direction' : ''}`}>
                      {chipVersion === 4 && strategy.direction === 'buy' ? (
                        <div className="strategy-manage-summary-item">
                          <span>{strategy.effect.kind === 'strength_adjustment' ? '正向力度调整' : strategy.effect.kind === 'negative_ceiling' ? '失守负证据上限' : '主力方向证据'}</span>
                          <strong>{`${(strategy.effect.value) > 0 ? '+' : ''}${formatNumber(Number(strategy.effect.value))}`}</strong>
                        </div>
                      ) : (
                        <>
                          <div className="strategy-manage-summary-item">
                            <span>持有人</span>
                            <strong>{formatChipHolder(strategy.holder)}</strong>
                          </div>
                          <div className="strategy-manage-summary-item">
                            <span>方向</span>
                            <strong>{formatChipDirection(strategy.direction)}</strong>
                          </div>
                          <div className="strategy-manage-summary-item">
                            <span>
                              {strategy.direction === 'sell' ? '卖出相对权重' : '方向证据'}
                            </span>
                            <strong>{formatNumber(Number(strategy.effect.value))}</strong>
                          </div>
                        </>
                      )}
                    </div>
                        {strategy.event ? <p className="strategy-manage-note">事件记忆 · {strategy.event.ttl} 次报价 · {strategy.event.gate === 'confirmed' ? '确认后启用' : '观察期间启用'} · 冻结 {Object.keys(strategy.event.capture ?? {}).length} 项 · {strategy.event.steps?.length ?? 0} 步</p> : null}
                        <StrategyExpressionPreview expression={strategy.when} />
                      </article>
                    ))}
                  </div>
                ))}
              </div>
            ) : null}
          </div>
        )}

      </section>
      ) : null}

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

      {chipGlobalResponseDraft && chipIndependentBuy ? (
        <div className="strategy-manage-modal-backdrop strategy-manage-modal-backdrop-top" role="presentation"><div className="strategy-manage-modal strategy-manage-editor-modal" role="dialog" aria-modal="true" aria-label="全局市场响应">
          <div className="strategy-manage-list-head"><strong>全局正向买入力度市场响应</strong></div>
          {chipStrategyError ? <div className="strategy-manage-message strategy-manage-message-error">{chipStrategyError}</div> : null}
          <div className="strategy-manage-editor-grid"><MarketResponseFields value={chipGlobalResponseDraft.response} onChange={(response) => setChipGlobalResponseDraft({ response })} /></div>
          <div className="strategy-manage-editor-actions">
            <button className="strategy-manage-toolbar-btn strategy-manage-toolbar-btn-primary" type="button" disabled={chipStrategySaving} onClick={() => void (async () => {
              try {
                const model = { ...chipIndependentBuy, positive_market_response: parseMarketResponse(chipGlobalResponseDraft.response) }
                if (!sourcePath.trim()) throw new Error('当前数据目录为空，请先到数据管理页确认目录')
                setChipStrategySaving(true); setChipStrategyError('')
                await checkCyqChenStrategyFileDraft(chipStrategies, chipVersion, model, chipSellFallback)
                const page = await saveCyqChenStrategyFile(sourcePath, chipStrategies, chipVersion, model, chipSellFallback)
                applyChipStrategyPage(page); setChipGlobalResponseDraft(null); setChipStrategyNotice('全局市场响应已保存。')
              } catch (error) { setChipStrategyError(`保存市场响应失败: ${String(error)}`) }
              finally { setChipStrategySaving(false) }
            })()}>保存</button>
            <button className="strategy-manage-toolbar-btn" type="button" disabled={chipStrategySaving} onClick={() => { setChipGlobalResponseDraft(null); setChipStrategyError('') }}>取消</button>
          </div>
        </div></div>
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
                {chipVersion === 4 && chipStrategyDraft.direction === 'buy'
                  ? '主力方向证据'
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
                    <option value="main-buy">主力方向证据</option>
                    <option value="main-sell">主力卖出</option>
                    <option value="retail-sell">散户卖出</option>
                  </select>
                </label>


              <label className="strategy-manage-field">
                <span>
                  {chipVersion === 4 && chipStrategyDraft.direction === 'buy'
                    ? chipStrategyDraft.response_target === 'positive_strength' ? '正向力度调整值' : chipStrategyDraft.response_target === 'negative_evidence_ceiling' ? '失守负证据上限' : '主力方向证据'
                    : chipStrategyDraft.direction === 'sell' ? '卖出相对权重（不是卖出比例）' : '买方分配权重'}
                </span>
                <input
                  type="text"
                  inputMode="decimal"
                  value={chipStrategyDraft.bias}
                  onChange={(event) =>
                    setChipStrategyDraft((current) =>
                      current ? { ...current, bias: event.target.value } : current,
                    )
                  }
                />
                {chipVersion === 4 &&
                  chipStrategyDraft.direction === 'buy' &&
                  Number.isFinite(Number(chipStrategyDraft.bias)) &&
                  chipStrategyDraft.bias.trim() !== '' ? (
                    <small className="strategy-manage-field-help">
                      {Number(chipStrategyDraft.bias) === 0
                        ? '中性：本条不调整主力承接份额。'
                        : chipStrategyDraft.response_target === 'positive_strength' ? '调整正向承接力度的logit；不叠加到方向证据。' : chipStrategyDraft.response_target === 'negative_evidence_ceiling' ? '必须为负数；命中后限制最终方向证据，正证据不能覆盖。' : '正向证据提高主力承接份额，负向证据降低；同日证据相加后按策略力度换算。'}
                    </small>
                  ) : null}
              </label>
              {chipVersion === 4 && chipStrategyDraft.direction === 'buy' ? <>
                <label className="strategy-manage-field strategy-manage-field-span-full"><span>响应目标</span><select value={chipStrategyDraft.response_target ?? 'evidence'} onChange={(event) => setChipStrategyDraft((current) => current ? { ...current, response_target: event.target.value as ChipStrategyEditorDraft['response_target'] } : current)}><option value="evidence">方向证据</option><option value="positive_strength">正向买入力度</option><option value="negative_evidence_ceiling">失守负证据上限</option></select></label>
                <MarketResponseFields value={chipStrategyDraft.market_response} onChange={(value) => setChipStrategyDraft((current) => current ? { ...current, market_response: value } : current)} />
              </> : null}
              <label className="strategy-manage-field strategy-manage-field-span-full">
                <span><input type="checkbox" checked={!!chipStrategyDraft.event} onChange={(event) => setChipStrategyDraft((current) => current ? { ...current, event: event.target.checked ? { start: 'C > 0', ttl: 20, gate: 'observing' } : null } : current)} /> 启用事件记忆</span>
                <small>每条规则保留一个事件；重复起点不续期，报价日计时。事件条件使用行情／市场指标，实时库存条件写在下方规则表达式中。</small>
              </label>
              {chipStrategyDraft.event ? <>
                <label className="strategy-manage-field strategy-manage-field-span-full"><span>事件起点</span><textarea rows={2} value={chipStrategyDraft.event.start} onChange={(event) => setChipStrategyDraft((current) => current?.event ? { ...current, event: { ...current.event, start: event.target.value } } : current)} /></label>
                <label className="strategy-manage-field"><span>期限（后续有效报价次数）</span><input type="text" inputMode="numeric" value={chipStrategyDraft.eventTtlText} onChange={(event) => setChipStrategyDraft((current) => current ? { ...current, eventTtlText: event.target.value } : current)} /></label>
                <label className="strategy-manage-field"><span>何时允许规则生效</span><select value={chipStrategyDraft.event.gate ?? 'observing'} onChange={(event) => setChipStrategyDraft((current) => current?.event ? { ...current, event: { ...current.event, gate: event.target.value as 'observing' | 'confirmed' } } : current)}><option value="observing">事件观察期间（含起点）</option><option value="confirmed">完成步骤并确认后</option></select></label>
                {(['invalidate', 'end', 'confirm'] as const).map((field) => <label key={field} className="strategy-manage-field strategy-manage-field-span-full"><span>{{ invalidate: '失效条件（可空）', end: '结束条件（可空）', confirm: '确认条件（可空，默认成立）' }[field]}</span><textarea rows={2} value={chipStrategyDraft.event?.[field] ?? ''} onChange={(event) => setChipStrategyDraft((current) => current?.event ? { ...current, event: { ...current.event, [field]: event.target.value || null } } : current)} /></label>)}
                <div className="strategy-manage-field strategy-manage-field-span-full"><span>起点冻结值（名称以 A_ 开头）</span>
                  {chipStrategyDraft.eventCaptures.map((capture, index) => <div key={index}>
                    <input aria-label="冻结变量名" value={capture.name} onChange={(event) => setChipStrategyDraft((current) => current ? { ...current, eventCaptures: current.eventCaptures.map((item, i) => i === index ? { ...item, name: event.target.value } : item) } : current)} />
                    <input aria-label="冻结表达式" value={capture.expression} onChange={(event) => setChipStrategyDraft((current) => current ? { ...current, eventCaptures: current.eventCaptures.map((item, i) => i === index ? { ...item, expression: event.target.value } : item) } : current)} />
                    <button type="button" onClick={() => setChipStrategyDraft((current) => current ? { ...current, eventCaptures: current.eventCaptures.filter((_, i) => i !== index) } : current)}>删除</button>
                  </div>)}
                  <button type="button" onClick={() => setChipStrategyDraft((current) => current ? { ...current, eventCaptures: [...current.eventCaptures, { name: `A_VALUE${current.eventCaptures.length + 1}`, expression: 'C' }] } : current)}>添加冻结值</button>
                </div>
                <div className="strategy-manage-field strategy-manage-field-span-full"><span>依次完成的步骤（每日最多一步，最后一步后下次报价开始确认）</span>
                  {(chipStrategyDraft.event.steps ?? []).map((step, index) => <div key={index}>
                    <input aria-label="步骤名称" value={step.name} onChange={(event) => setChipStrategyDraft((current) => current?.event ? { ...current, event: { ...current.event, steps: current.event.steps?.map((item, i) => i === index ? { ...item, name: event.target.value } : item) } } : current)} />
                    <input aria-label="步骤条件" value={step.when} onChange={(event) => setChipStrategyDraft((current) => current?.event ? { ...current, event: { ...current.event, steps: current.event.steps?.map((item, i) => i === index ? { ...item, when: event.target.value } : item) } } : current)} />
                    <button type="button" onClick={() => setChipStrategyDraft((current) => current?.event ? { ...current, event: { ...current.event, steps: current.event.steps?.filter((_, i) => i !== index) } } : current)}>删除</button>
                  </div>)}
                  <button type="button" onClick={() => setChipStrategyDraft((current) => current?.event ? { ...current, event: { ...current.event, steps: [...(current.event.steps ?? []), { name: `步骤${(current.event.steps?.length ?? 0) + 1}`, when: 'C > O' }] } } : current)}>添加步骤</button>
                </div>
              </> : null}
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

      {deleteTarget ? (
        <div className="strategy-manage-modal-backdrop strategy-manage-modal-backdrop-confirm" role="presentation">
          <div className="strategy-manage-modal" role="dialog" aria-modal="true">
            <h3>删除 Rule</h3>
            <p>
              即将删除规则：<strong>{deleteTarget.name}</strong>。该策略的后续跟踪配置也会一并删除。
            </p>
            <div className="strategy-manage-modal-actions">
              <button
                className="strategy-manage-toolbar-btn strategy-manage-toolbar-btn-danger"
                type="button"
                onClick={() => void onConfirmDelete()}
                disabled={isBusy}
              >
                {busyAction === 'deleting' ? '删除中...' : '确认删除'}
              </button>
              <button className="strategy-manage-toolbar-btn" type="button" onClick={() => setDeleteTarget(null)} disabled={isBusy}>
                取消
              </button>
            </div>
          </div>
        </div>
      ) : null}

      {deleteSceneTarget ? (
        <div className="strategy-manage-modal-backdrop strategy-manage-modal-backdrop-confirm" role="presentation">
          <div className="strategy-manage-modal" role="dialog" aria-modal="true">
            <h3>删除 Scene</h3>
            <p>
              即将删除 scene：<strong>{deleteSceneTarget.name}</strong>
            </p>
            {deleteSceneTarget.rule_count > 0 ? (
              <p className="strategy-manage-note">当前 scene 下还有 {deleteSceneTarget.rule_count} 条 rule，请先删除这些 rule 后再删除 scene。</p>
            ) : null}
            <div className="strategy-manage-modal-actions">
              <button
                className="strategy-manage-toolbar-btn strategy-manage-toolbar-btn-danger"
                type="button"
                onClick={() => void onConfirmDeleteScene()}
                disabled={isBusy || isDeleteSceneBlocked}
              >
                {isDeleteSceneBlocked ? '请先清空 Rule' : busyAction === 'deleting' ? '删除中...' : '确认删除'}
              </button>
              <button
                className="strategy-manage-toolbar-btn"
                type="button"
                onClick={() => setDeleteSceneTarget(null)}
                disabled={isBusy}
              >
                取消
              </button>
            </div>
          </div>
        </div>
      ) : null}

      {selectedScene ? (
        <div className="strategy-manage-modal-backdrop" role="presentation">
          <div className="strategy-manage-modal strategy-manage-editor-modal" role="dialog" aria-modal="true">
            <div className="strategy-manage-section-head strategy-manage-scene-modal-head">
              <div>
                <h3 className="strategy-manage-subtitle">{selectedScene.name}</h3>
                <p className="strategy-manage-note">当前 scene 下共 {selectedSceneRules.length} 条规则，{selectedScene.enabled ? '场景启用中' : '场景已暂停，全部规则不参与计算'}。</p>
              </div>
              <div className="strategy-manage-toolbar-right">
                <button className="strategy-manage-toolbar-btn" type="button" onClick={() => void onToggleScene(selectedScene)} disabled={isBusy}>
                  {selectedScene.enabled ? '暂停场景' : '启用场景'}
                </button>
                <button
                  className="strategy-manage-toolbar-btn strategy-manage-toolbar-btn-primary"
                  type="button"
                  onClick={() => openCreateEditor(selectedScene.name)}
                >
                  新建 Rule
                </button>
                <button className="strategy-manage-toolbar-btn" type="button" onClick={() => setSelectedSceneName('')}>
                  关闭
                </button>
              </div>
            </div>

            <div className="strategy-manage-scene-metrics-panel">
              <span>direction {selectedScene.direction}</span>
              <span>observe {formatNumber(selectedScene.observe_threshold)}</span>
              <span>trigger {formatNumber(selectedScene.trigger_threshold)}</span>
              <span>confirm {formatNumber(selectedScene.confirm_threshold)}</span>
              <span>fail {formatNumber(selectedScene.fail_threshold)}</span>
            </div>

            <div className="strategy-manage-list-panel strategy-manage-list-panel-full">
              <div className="strategy-manage-list-head">
                <strong>Rule 列表</strong>
                <span>
                  {normalizedSearchKeyword
                    ? `命中 ${selectedSceneFilteredRules.length} / ${selectedSceneRules.length} 条`
                    : `${selectedSceneRules.length} 条`}
                </span>
              </div>
              {selectedSceneFilteredRules.length === 0 ? (
                <div className="strategy-manage-empty">当前 scene 下没有匹配搜索条件的规则。</div>
              ) : selectedSceneRules.length === 0 ? (
                <div className="strategy-manage-empty">当前 scene 下还没有规则。</div>
              ) : (
                <div className="strategy-manage-scene-rule-list">
                  {splitStrategyCardColumns(selectedSceneFilteredRules).map((column, columnIndex) => (
                    <div className="strategy-manage-rule-card-column" key={`scene-${columnIndex}`}>
                      {column.map((rule) => {


                        return (
                      <article className={`strategy-manage-rule-card strategy-manage-rule-card-compact${rule.enabled && selectedScene.enabled ? '' : ' is-excluded'}`} key={rule.name}>
                        <div className="strategy-manage-rule-card-head">
                          <div>
                            <div className="strategy-manage-rule-card-name">
                              {rule.name}
                              <span className="strategy-manage-rule-kind-badge">
                                数值公式
                              </span>
                            </div>
                          </div>
                          <div className="strategy-manage-rule-card-actions">
                            <span className="strategy-manage-rule-status">{selectedScene.enabled ? (rule.enabled ? '已启用' : '已暂停') : '随场景暂停'}</span>
                            <button className="strategy-manage-inline-btn" type="button" onClick={() => void onToggleRule(rule)} disabled={isBusy}>
                              {rule.enabled ? '暂停' : '启用'}
                            </button>
                            <button className="strategy-manage-inline-btn" type="button" onClick={() => openEditEditor(rule)}>
                              编辑
                            </button>
                            <button className="strategy-manage-inline-btn is-danger" type="button" onClick={() => setDeleteTarget(rule)} disabled={isBusy}>
                              删除
                            </button>
                          </div>
                        </div>
                        <div className="strategy-manage-rule-metrics">
                          <div className="strategy-manage-summary-item"><span>得分</span><strong>公式每日计算</strong></div>
                          <div className="strategy-manage-summary-item">
                            <span>Stage</span>
                            <strong>{rule.stage}</strong>
                          </div>
                        </div>
                        <RuleExpressionPreview rule={rule} />
                      </article>
                        )
                      })}
                    </div>
                  ))}
                </div>
              )}
            </div>
          </div>
        </div>
      ) : null}

      {draft ? (
        <div
          className="strategy-manage-modal-backdrop strategy-manage-modal-backdrop-top"
          role="presentation"
        >
          <div
            className="strategy-manage-modal strategy-manage-editor-modal strategy-rule-editor-modal"
            role="dialog"
            aria-modal="true"
            aria-labelledby="strategy-rule-editor-title"
          >
            <header className="strategy-rule-editor-header">
              <div>
                <h3 id="strategy-rule-editor-title">
                  {editorMode === 'create' ? '新建策略' : '编辑策略'}
                </h3>
                {draft.name.trim() && <p>{draft.name}</p>}
              </div>
              <span className="strategy-rule-editor-scene">{draft.scene_name || '未选择场景'}</span>
            </header>
            <div className="strategy-rule-editor-body">
              <fieldset disabled={isBusy} className="strategy-rule-editor-fields">
                <section className="strategy-rule-editor-section">
                  <div className="strategy-rule-editor-section-head">
                    <h4>基本信息</h4>
                  </div>
                  <div className="strategy-manage-editor-grid strategy-rule-editor-basic">
                    <label className="strategy-manage-field">
                      <span>策略名称</span>
                      <input
                        value={draft.name}
                        onChange={(event) => setDraft({ ...draft, name: event.target.value })}
                      />
                    </label>
                    <label className="strategy-manage-field">
                      <span>所属场景</span>
                      <select
                        value={draft.scene_name}
                        onChange={(event) => setDraft({ ...draft, scene_name: event.target.value })}
                      >
                        {scenes.map((scene) => (
                          <option key={scene.name} value={scene.name}>
                            {scene.name}
                          </option>
                        ))}
                      </select>
                    </label>
                    <label className="strategy-manage-field">
                      <span>计分阶段</span>
                      <select
                        value={draft.stage}
                        onChange={(event) => setDraft({ ...draft, stage: event.target.value })}
                      >
                        {STAGE_OPTIONS.map((item) => (
                          <option key={item} value={item}>
                            {
                              {
                                base: '基础',
                                trigger: '触发',
                                confirm: '确认',
                                risk: '风险',
                                fail: '失效',
                              }[item]
                            }{' '}
                            · {item}
                          </option>
                        ))}
                      </select>
                    </label>
                    <label className="strategy-manage-field strategy-manage-field-span-full">
                      <span>策略说明</span>
                        <textarea
                          aria-label="策略说明"
                          rows={3}
                          value={draft.explain}
                          onChange={(event) => setDraft({ ...draft, explain: event.target.value })}
                        />
                    </label>
                  </div>
                </section>
                <section className="strategy-rule-editor-section">
                  <div className="strategy-rule-editor-section-head">
                    <h4>每日评分公式</h4>
                  </div>
                  <div className="strategy-manage-editor-grid strategy-rule-editor-scoring">
                    <label className="strategy-manage-field strategy-manage-field-span-full">
                      <span>每日评分公式</span>
                      <textarea rows={10} spellCheck={false} autoCapitalize="off" autoCorrect="off"
                        placeholder="例如 IF(C > MA(C, 20), 3, 0)"
                        value={draft.score} onChange={(event) => setDraft({ ...draft, score: event.target.value })} />
                    </label>
                    <div className="strategy-manage-tip strategy-manage-field-span-full">
                      最后一条语句输出当天分数。条件用 IF 转为分数，窗口用 COUNT、SUM、MA 等函数，限幅直接写在公式内。0 表示无贡献，缺失表示当天无法计算。
                    </div>
                  </div>
                </section>

              </fieldset>
            </div>
            <footer className="strategy-rule-editor-footer">
              {editorError ? (
                <div className="strategy-manage-message strategy-manage-message-error" role="alert">
                  {editorError}
                </div>
              ) : null}
              {!editorError && checkNotice ? (
                <div className="strategy-manage-message strategy-manage-message-notice" role="status">
                  上次检查：{checkNotice}。保存时会重新校验。
                </div>
              ) : null}
              <div className="strategy-manage-editor-actions">
                <button
                  className="strategy-manage-toolbar-btn strategy-manage-toolbar-btn-secondary"
                  type="button"
                  onClick={() => void onCheckDraft()}
                  disabled={isBusy}
                >
                  {busyAction === 'checking' ? '检查中…' : '检查草稿'}
                </button>
                <button
                  className="strategy-manage-toolbar-btn"
                  type="button"
                  onClick={() => {
                    setDraft(null)
                    setEditingOriginalName('')
                    setEditorError('')
                  }}
                  disabled={isBusy}
                >
                  取消
                </button>
                <button
                  className="strategy-manage-toolbar-btn strategy-manage-toolbar-btn-primary"
                  type="button"
                  onClick={() => void onSaveDraft()}
                  disabled={isBusy}
                >
                  {busyAction === 'saving' ? '校验并保存中…' : '保存策略'}
                </button>
              </div>
            </footer>
          </div>
        </div>
      ) : null}

      {sceneDraft ? (
        <div className="strategy-manage-modal-backdrop" role="presentation">
          <div className="strategy-manage-modal" role="dialog" aria-modal="true">
            <div className="strategy-manage-list-head">
              <strong>{sceneEditorMode === 'create' ? '新建 Scene' : `配置 Scene · ${editingSceneOriginalName}`}</strong>
              <span>scene 方向、阈值与证据分</span>
            </div>
            {sceneEditorError ? <div className="strategy-manage-message strategy-manage-message-error">{sceneEditorError}</div> : null}
            <div className="strategy-manage-editor-grid strategy-manage-editor-grid-scene">
              <label className="strategy-manage-field strategy-manage-field-span-full">
                <span>名称</span>
                <input value={sceneDraft.name} onChange={(event) => setSceneDraft({ ...sceneDraft, name: event.target.value })} />
              </label>
              <label className="strategy-manage-field">
                <span>direction</span>
                <select value={sceneDirectionText} onChange={(event) => setSceneDirectionText(event.target.value)}>
                  {SCENE_DIRECTION_OPTIONS.map((item) => (
                    <option key={item} value={item}>
                      {item}
                    </option>
                  ))}
                </select>
              </label>
              <label className="strategy-manage-field">
                <span>observe_threshold</span>
                <input
                  type="number"
                  step="0.1"
                  value={observeThresholdText}
                  onChange={(event) => setObserveThresholdText(event.target.value)}
                />
              </label>
              <label className="strategy-manage-field">
                <span>trigger_threshold</span>
                <input
                  type="number"
                  step="0.1"
                  value={triggerThresholdText}
                  onChange={(event) => setTriggerThresholdText(event.target.value)}
                />
              </label>
              <label className="strategy-manage-field">
                <span>confirm_threshold</span>
                <input
                  type="number"
                  step="0.1"
                  value={confirmThresholdText}
                  onChange={(event) => setConfirmThresholdText(event.target.value)}
                />
              </label>
              <label className="strategy-manage-field">
                <span>fail_threshold</span>
                <input
                  type="number"
                  step="0.1"
                  value={failThresholdText}
                  onChange={(event) => setFailThresholdText(event.target.value)}
                />
              </label>
            </div>
            <div className="strategy-manage-editor-actions">
              <button className="strategy-manage-toolbar-btn strategy-manage-toolbar-btn-primary" type="button" onClick={() => void onSaveSceneDraft()} disabled={isBusy}>
                {busyAction === 'saving' ? '保存中...' : '保存'}
              </button>
              <button
                className="strategy-manage-toolbar-btn"
                type="button"
                onClick={() => {
                  setSceneDraft(null)
                  setEditingSceneOriginalName('')
                  setSceneEditorError('')
                }}
                disabled={isBusy}
              >
                取消
              </button>
            </div>
          </div>
        </div>
      ) : null}

      {isBulkEditorOpen ? (
        <div className="strategy-manage-modal-backdrop" role="presentation">
          <div
            ref={bulkModalRef}
            className="strategy-manage-modal strategy-manage-editor-modal"
            role="dialog"
            aria-modal="true"
          >
            <div className="strategy-manage-list-head strategy-manage-bulk-head">
              <strong>策略整体编辑</strong>
              <span>保存前的修改为临时草稿</span>
            </div>

            <div className="strategy-manage-bulk-top-inline">
              <span className="strategy-manage-tip">将直接覆盖：{refactorFileName}</span>
              <div className="strategy-manage-bulk-kpi">
                <div className="strategy-manage-summary-item">
                  <span>原始 Rule</span>
                  <strong>{bulkTotalRuleCount}</strong>
                </div>
                <div className="strategy-manage-summary-item">
                  <span>篮子内</span>
                  <strong>{bulkBucketRuleCount}</strong>
                </div>
                <div className="strategy-manage-summary-item">
                  <span>候选池</span>
                  <strong>{bulkPendingCount}</strong>
                </div>
              </div>
            </div>

            <div className="strategy-manage-list-head">
              <div className="strategy-manage-bulk-row-actions">
                <span className="strategy-manage-tip">当前放入目标：{bulkActiveSceneName || '未选择'}</span>
                <button className="strategy-manage-inline-btn" type="button" onClick={addRefactorScene}>新增 Scene</button>
                <button
                  className="strategy-manage-inline-btn is-danger"
                  type="button"
                  onClick={clearBulkEditor}
                  disabled={isBusy || (refactorScenes.length === 0 && refactorRules.length === 0)}
                >
                  全部清空
                </button>
              </div>
            </div>

            <div
              ref={bulkBoardRef}
              className={`strategy-manage-bulk-simple-board strategy-manage-bulk-simple-board-${bulkLayoutMode}`}
              style={bulkBoardStyle}
            >
              <section className="strategy-manage-bulk-board-col strategy-manage-bulk-board-col-pool">
                <div className="strategy-manage-list-head">
                  <strong>候选 Rule 池</strong>
                  <span>{bulkFilteredRules.length} / {bulkCandidateRuleCount} 条候选</span>
                </div>
                <div className="strategy-manage-bulk-filter-bar strategy-manage-bulk-filter-bar-simple strategy-manage-bulk-filter-bar-compact">
                  <label className="strategy-manage-field">
                    <span>按 scene 过滤</span>
                    <select value={bulkRuleSceneFilter} onChange={(event) => setBulkRuleSceneFilter(event.target.value)}>
                      <option value="ALL">全部</option>
                      {scenes.map((scene) => (
                        <option key={scene.name} value={scene.name}>{scene.name}</option>
                      ))}
                    </select>
                  </label>
                  <label className="strategy-manage-field strategy-manage-field-grow">
                    <span>关键词</span>
                    <input
                      value={bulkRuleKeyword}
                      onChange={(event) => setBulkRuleKeyword(event.target.value)}
                      placeholder="名称 / 表达式 / 说明"
                    />
                  </label>
                </div>
                <div
                  ref={bulkRulePoolRef}
                  className="strategy-manage-bulk-rule-list strategy-manage-bulk-rule-pool"
                >
                  {bulkFilteredRules.map((rule) => (
                    <button
                      key={rule.name}
                      type="button"
                      className="strategy-manage-bulk-rule-item strategy-manage-bulk-rule-click"
                      onClick={() => addRuleToRefactor(rule)}
                    >
                      <div>
                        <div className="strategy-manage-rule-card-name">{rule.name}</div>
                        <div className="strategy-manage-tip">{rule.scene_name} · {rule.stage} · 数值公式</div>
                      </div>
                    </button>
                  ))}
                </div>
              </section>

              <section className="strategy-manage-bulk-board-col strategy-manage-bulk-board-col-center strategy-manage-bulk-board-col-scenes">
                <div className="strategy-manage-list-head">
                  <strong>Scene 篮子区</strong>
                  <span>{refactorRules.length} 条在篮子内</span>
                </div>
                <div className="strategy-manage-bulk-validation">
                  <div className="strategy-manage-bulk-validation-head">
                    <strong>校验</strong>
                    <span>{bulkValidationIssues.length === 0 ? '通过' : `${bulkValidationIssues.length} 个问题`}</span>
                  </div>
                  {bulkValidationIssues.length > 0 ? (
                    <ul className="strategy-manage-bulk-issue-list">
                      {bulkValidationIssues.slice(0, 6).map((issue) => (
                        <li key={issue}>{issue}</li>
                      ))}
                      {bulkValidationIssues.length > 6 ? <li key="__more">... 另有 {bulkValidationIssues.length - 6} 项</li> : null}
                    </ul>
                  ) : (
                    <p className="strategy-manage-note">当前临时策略结构合法，可直接保存覆盖策略文件。</p>
                  )}
                </div>
                <div className="strategy-manage-bulk-scene-strip" ref={bulkSceneStripRef}>
                  {refactorScenes.map((scene) => {
                    const sceneName = scene.name.trim()
                    const bucket = sceneName ? (refactorRulesByScene.get(sceneName) ?? []) : []
                    const active = bulkActiveSceneName === sceneName
                    const isNewScene = bulkNewSceneId === scene.id
                    return (
                      <article key={scene.id} className={active ? 'strategy-manage-bulk-scene-box is-active' : 'strategy-manage-bulk-scene-box'}>
                        <button
                          type="button"
                          className="strategy-manage-bulk-scene-anchor"
                          onClick={() => setBulkActiveSceneName(sceneName)}
                        >
                          <div className="strategy-manage-bulk-row-head">
                            <strong>{sceneName || '未命名 Scene'}</strong>
                            <span>{bucket.length} 条</span>
                          </div>
                        </button>

                        {isNewScene ? (
                          <div className="strategy-manage-editor-grid strategy-manage-editor-grid-scene">
                            <label className="strategy-manage-field strategy-manage-field-span-full">
                              <span>Scene 名称</span>
                              <input value={scene.name} onChange={(event) => updateRefactorScene(scene.id, 'name', event.target.value)} />
                            </label>
                            <label className="strategy-manage-field">
                              <span>direction</span>
                              <select value={scene.direction} onChange={(event) => updateRefactorScene(scene.id, 'direction', event.target.value)}>
                                {SCENE_DIRECTION_OPTIONS.map((item) => (
                                  <option key={item} value={item}>
                                    {item}
                                  </option>
                                ))}
                              </select>
                            </label>
                            <label className="strategy-manage-field"><span>observe</span><input type="number" step="0.1" value={scene.observe_threshold} onChange={(event) => updateRefactorScene(scene.id, 'observe_threshold', event.target.value)} /></label>
                            <label className="strategy-manage-field"><span>trigger</span><input type="number" step="0.1" value={scene.trigger_threshold} onChange={(event) => updateRefactorScene(scene.id, 'trigger_threshold', event.target.value)} /></label>
                            <label className="strategy-manage-field"><span>confirm</span><input type="number" step="0.1" value={scene.confirm_threshold} onChange={(event) => updateRefactorScene(scene.id, 'confirm_threshold', event.target.value)} /></label>
                            <label className="strategy-manage-field"><span>fail</span><input type="number" step="0.1" value={scene.fail_threshold} onChange={(event) => updateRefactorScene(scene.id, 'fail_threshold', event.target.value)} /></label>
                          </div>
                        ) : (
                          <div className="strategy-manage-bulk-scene-metrics">
                            <span>direction {scene.direction}</span>
                            <span>observe {formatNumber(scene.observe_threshold)}</span>
                            <span>trigger {formatNumber(scene.trigger_threshold)}</span>
                            <span>confirm {formatNumber(scene.confirm_threshold)}</span>
                            <span>fail {formatNumber(scene.fail_threshold)}</span>
                          </div>
                        )}

                        <div className="strategy-manage-bulk-row-actions">
                          {isNewScene ? (
                            <button className="strategy-manage-inline-btn" type="button" onClick={() => setBulkNewSceneId('')}>
                              完成配置
                            </button>
                          ) : (
                            <button className="strategy-manage-inline-btn" type="button" onClick={() => setBulkNewSceneId(scene.id)}>
                              编辑配置
                            </button>
                          )}
                          <button className="strategy-manage-inline-btn is-danger" type="button" onClick={() => removeRefactorScene(scene.id)}>
                            删除 Scene
                          </button>
                        </div>

                        <div className="strategy-manage-bulk-scene-rules">
                          {bucket.length === 0 ? <div className="strategy-manage-empty">篮子内暂无 Rule</div> : null}
                          {bucket.map(({ rule, index }) => (
                            <button
                              key={`${rule.name}-${index}`}
                              type="button"
                              className="strategy-manage-bulk-bucket-item strategy-manage-bulk-rule-click"
                              onClick={() => removeRuleFromScene(index)}
                            >
                              <div className="strategy-manage-rule-card-name">{rule.name || '未命名 Rule'}</div>
                              <div className="strategy-manage-tip">{rule.stage} · 数值公式</div>
                            </button>
                          ))}
                        </div>
                      </article>
                    )
                  })}
                </div>
              </section>
            </div>

            {bulkError ? <div className="strategy-manage-message strategy-manage-message-error">{bulkError}</div> : null}
            <div className="strategy-manage-editor-actions">
              <button className="strategy-manage-toolbar-btn strategy-manage-toolbar-btn-primary" type="button" onClick={() => void onSaveBulkScene()} disabled={isBusy}>
                {busyAction === 'saving' ? '保存中...' : '保存当前策略'}
              </button>
              <button className="strategy-manage-toolbar-btn" type="button" onClick={closeBulkEditor} disabled={isBusy}>
                取消
              </button>
            </div>
          </div>
        </div>
      ) : null}

      {!backtest ? <StrategyAssetModal
        open={isAssetModalOpen}
        sourcePath={sourcePath}
        initialAssetKind={isChipView ? 'chip' : 'rank'}
        onClose={() => setIsAssetModalOpen(false)}
        onActivated={() => {
          setBusyAction('loading')
          setError('')
          void loadPage()
        }}
      /> : null}
    </div>
  )
}
