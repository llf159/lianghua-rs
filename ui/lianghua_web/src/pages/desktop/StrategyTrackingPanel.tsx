import { useState } from 'react'
import type { TrackDefinition } from '../../apis/strategyTracking'
import { prepareTrackingDefinitions } from '../../shared/strategyTrackingDraft'
import './css/StrategyRuleTrackingEditor.css'

function CaptureInput({ label, value, onChange }: { label: string; value: string; onChange: (value: string) => void }) {
  return <label className="strategy-manage-field"><span>{label}（每行 A_变量 = 表达式）</span>
    <textarea rows={3} spellCheck={false} value={value} onChange={(event) => onChange(event.target.value)} />
  </label>
}

export default function StrategyTrackingPanel({ tracks, scenes, disabled, onSave, onRemove }: {
  tracks: TrackDefinition[]; scenes: string[]; disabled: boolean
  onSave: (draft: TrackDefinition) => Promise<void>; onRemove: (id: string) => Promise<void>
}) {
  const [draft, setDraft] = useState<TrackDefinition | null>(null)
  const [durations, setDurations] = useState({ ttl: '20', maxAge: '20' })
  const [captureTexts, setCaptureTexts] = useState<Record<string, string>>({})
  const [error, setError] = useState('')
  const [saving, setSaving] = useState(false)
  const [removeId, setRemoveId] = useState('')

  function edit(track?: TrackDefinition) {
    setDraft(track ? structuredClone(track) : {
      id: crypto.randomUUID(), name: '', enabled: true, scene: scenes[0] ?? '', stage: 'confirm', explain: '',
      initialize_from: '', start: '', ttl: 20, max_age: 20, capture: {}, steps: [], signal: '1', score: '0',
    })
    setDurations({ ttl: String(track?.ttl ?? 20), maxAge: String(track?.max_age ?? 20) })
    setCaptureTexts({}); setError('')
  }

  return <section className="strategy-rule-tracking strategy-rule-editor-section">
    <div className="strategy-rule-tracking-header"><h3>独立跟踪策略 · {tracks.length}</h3>
      <button type="button" className="strategy-manage-inline-btn" disabled={disabled || saving || scenes.length === 0} onClick={() => edit()}>新建跟踪策略</button>
    </div>
    <p className="strategy-manage-note">自己发现起点并记住过程，按每日数值公式参与排名；不依赖普通策略得分。</p>
    {tracks.map((track) => <div key={track.id} className="strategy-rule-tracking-row">
      <span>{track.name} · {track.scene} · {track.stage} · {track.enabled ? '启用' : '停用'}</span>
      <button type="button" className="strategy-manage-inline-btn" disabled={disabled || saving} onClick={() => edit(track)}>编辑</button>
      <button type="button" className="strategy-manage-inline-btn is-danger" disabled={disabled || saving} onClick={() => setRemoveId(track.id)}>删除</button>
    </div>)}
    {removeId ? <div className="strategy-rule-tracking-row"><span>删除“{tracks.find((track) => track.id === removeId)?.name}”？</span>
      <button type="button" disabled={saving} onClick={async () => { setSaving(true); setError(''); try { await onRemove(removeId); setRemoveId('') } catch (e) { setError(String(e)) } finally { setSaving(false) } }}>确认删除</button>
      <button type="button" disabled={saving} onClick={() => setRemoveId('')}>取消</button>
    </div> : null}
    {!draft && error ? <p role="alert">{error}</p> : null}
    {draft ? <div className="strategy-manage-modal-backdrop strategy-manage-modal-backdrop-top"><div className="strategy-manage-modal strategy-manage-editor-modal strategy-rule-editor-modal" role="dialog" aria-modal="true" aria-label="独立跟踪策略编辑">
      <div className="strategy-rule-editor-header"><h3>独立跟踪策略</h3><button type="button" disabled={saving} onClick={() => setDraft(null)}>关闭</button></div>
      <div className="strategy-rule-editor-body"><fieldset className="strategy-rule-editor-fields" disabled={saving}><div className="strategy-rule-editor-section">
        <label className="strategy-manage-field"><span>名称</span><input value={draft.name} onChange={(event) => setDraft({ ...draft, name: event.target.value })} /></label>
        <label className="strategy-manage-field"><span>场景</span><select value={draft.scene} onChange={(event) => setDraft({ ...draft, scene: event.target.value })}>{scenes.map((scene) => <option key={scene}>{scene}</option>)}</select></label>
        <label className="strategy-manage-field"><span>评分阶段</span><select value={draft.stage} onChange={(event) => setDraft({ ...draft, stage: event.target.value })}>{['base', 'trigger', 'confirm', 'risk', 'fail'].map((stage) => <option key={stage}>{stage}</option>)}</select></label>
        <label className="strategy-tracking-check"><input type="checkbox" checked={draft.enabled} onChange={(event) => setDraft({ ...draft, enabled: event.target.checked })} />启用</label>
        <label className="strategy-manage-field"><span>说明</span><textarea value={draft.explain} onChange={(event) => setDraft({ ...draft, explain: event.target.value })} /></label>
        <label className="strategy-manage-field"><span>固定初始化日期（YYYYMMDD）</span><input value={draft.initialize_from} placeholder="例如 20210101" onChange={(event) => setDraft({ ...draft, initialize_from: event.target.value })} /></label>
        <p className="strategy-manage-note">从此日起建立事件。查询日期不会改变起点；修改此日期会重建事件历史。</p>
        <div className="strategy-rule-tracking-duration">
          <label className="strategy-manage-field"><span>观察期限（市场交易日）</span><input type="text" inputMode="numeric" value={durations.ttl} onChange={(event) => setDurations({ ...durations, ttl: event.target.value })} /></label>
          <label className="strategy-manage-field"><span>总期限（市场交易日）</span><input type="text" inputMode="numeric" value={durations.maxAge} onChange={(event) => setDurations({ ...durations, maxAge: event.target.value })} /></label>
        </div>
        <label className="strategy-manage-field"><span>起点条件</span><textarea rows={3} value={draft.start} onChange={(event) => setDraft({ ...draft, start: event.target.value })} /></label>
        <CaptureInput label="起点冻结" value={captureTexts[draft.id] ?? Object.entries(draft.capture).map(([key, value]) => `${key} = ${value}`).join('\n')} onChange={(text) => setCaptureTexts({ ...captureTexts, [draft.id]: text })} />
        <details className="strategy-rule-tracking-detail" open><summary>顺序步骤 · {draft.steps.length}</summary>
          {draft.steps.map((step, index) => <div key={index} className="strategy-tracking-step">
            <label className="strategy-manage-field"><span>步骤 {index + 1} 名称</span><input value={step.name} onChange={(event) => setDraft({ ...draft, steps: draft.steps.map((entry, i) => i === index ? { ...entry, name: event.target.value } : entry) })} /></label>
            <label className="strategy-manage-field"><span>完成条件</span><textarea rows={3} value={step.when} onChange={(event) => setDraft({ ...draft, steps: draft.steps.map((entry, i) => i === index ? { ...entry, when: event.target.value } : entry) })} /></label>
            <CaptureInput label="完成本步时冻结" value={captureTexts[`${draft.id}:${index}`] ?? Object.entries(step.capture).map(([key, value]) => `${key} = ${value}`).join('\n')} onChange={(text) => setCaptureTexts({ ...captureTexts, [`${draft.id}:${index}`]: text })} />
          </div>)}
          <button type="button" onClick={() => setDraft({ ...draft, steps: [...draft.steps, { name: '', when: '', capture: {} }] })}>增加步骤</button>
          {draft.steps.length ? <button type="button" onClick={() => { const index = draft.steps.length - 1; setDraft({ ...draft, steps: draft.steps.slice(0, index) }); const next = { ...captureTexts }; delete next[`${draft.id}:${index}`]; setCaptureTexts(next) }}>删除最后一步</button> : null}
        </details>
        {([
          ['signal', '最终确认条件（无条件确认填 1）'], ['eligible', '当日推进资格（可选）'],
          ['invalidate', '永久失效条件（可选）'], ['end', '事件结束条件（可选）'], ['score', '每日评分公式'],
        ] as const).map(([field, label]) => <label key={field} className="strategy-manage-field"><span>{label}</span><textarea rows={3} value={draft[field] ?? ''} onChange={(event) => setDraft({ ...draft, [field]: event.target.value })} /></label>)}
        <p className="strategy-manage-note">每天最多完成一步；最终确认最早在最后一步次日发生。AGE 为起点年龄，COMPLETED_STEPS 为完成步数，SIGNAL_AGE 在确认前为 -1、确认当天为 0。公式在当天推进后计算，例如 IF(SIGNAL_AGE &gt;= 0 AND SIGNAL_AGE &lt; 3, 3, 0)。零分不会结束事件；结束或失效当天清零，次日才能重新发现。</p>
      </div></fieldset></div>
      <div className="strategy-rule-editor-footer"><span role="alert">{error}</span><button type="button" disabled={saving} onClick={async () => {
        setSaving(true); setError('')
        try {
          if (!durations.ttl.trim() || !durations.maxAge.trim()) throw new Error('期限不能为空')
          const prepared = prepareTrackingDefinitions([{ ...draft, ttl: Number(durations.ttl), max_age: Number(durations.maxAge) }], captureTexts)[0]
          await onSave(prepared); setDraft(null)
        } catch (e) { setError(String(e)) } finally { setSaving(false) }
      }}>{saving ? '保存中…' : '保存'}</button></div>
    </div></div> : null}
  </section>
}
