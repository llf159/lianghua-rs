import { useState } from 'react'
import type { TrackDefinition } from '../../apis/strategyTracking'
import { prepareTrackingDefinitions } from '../../shared/strategyTrackingDraft'
import StrategyExpressionPreview from './StrategyExpressionPreview'
import './css/StrategyRuleTrackingEditor.css'

function CaptureInput({ label, value, onChange }: { label: string; value: string; onChange: (value: string) => void }) {
  return <label className="strategy-manage-field"><span>{label}</span>
    <textarea rows={3} spellCheck={false} placeholder="每行填写 A_变量 = 表达式" value={value} onChange={(event) => onChange(event.target.value)} />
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

  return <section className="strategy-rule-tracking">
    <div className="strategy-tracking-toolbar">
      <button type="button" className="strategy-manage-toolbar-btn" disabled={disabled || saving || scenes.length === 0} onClick={() => edit()}>新建跟踪策略</button>
    </div>
    {tracks.length === 0 ? <div className="strategy-manage-empty">当前还没有跟踪策略。</div> : null}
    <div className="strategy-manage-recent-rule-grid">
      {[tracks.slice(0, Math.ceil(tracks.length / 2)), tracks.slice(Math.ceil(tracks.length / 2))].map((column, columnIndex) => (
        <div className="strategy-manage-rule-card-column" key={columnIndex}>
          {column.map((track) => (
            <article key={track.id} className={`strategy-manage-rule-card strategy-manage-rule-card-compact${track.enabled ? '' : ' is-excluded'}`}>
              <div className="strategy-manage-rule-card-head">
                <div>
                  <div className="strategy-manage-rule-card-name">{track.name}</div>
                  <div className="strategy-manage-rule-card-source">{track.scene}</div>
                </div>
                <div className="strategy-manage-rule-card-actions">
                  <span className="strategy-manage-rule-status">{track.enabled ? '已启用' : '已暂停'}</span>
                  <button type="button" className="strategy-manage-inline-btn" disabled={disabled || saving} onClick={async () => {
                    setSaving(true); setError('')
                    try { await onSave({ ...track, enabled: !track.enabled }) }
                    catch (e) { setError(String(e)) }
                    finally { setSaving(false) }
                  }}>{track.enabled ? '暂停' : '启用'}</button>
                  <button type="button" className="strategy-manage-inline-btn" disabled={disabled || saving} onClick={() => edit(track)}>编辑</button>
                  <button type="button" className="strategy-manage-inline-btn is-danger" disabled={disabled || saving} onClick={() => setRemoveId(track.id)}>删除</button>
                </div>
              </div>
              {track.explain ? <p className="strategy-manage-note strategy-manage-rule-explanation">{track.explain}</p> : null}
              <div className="strategy-manage-rule-metrics strategy-manage-rule-metrics-recent">
                <div className="strategy-manage-summary-item"><span>得分</span><strong>公式每日计算</strong></div>
                <div className="strategy-manage-summary-item"><span>Stage</span><strong>{track.stage}</strong></div>
              </div>
              <StrategyExpressionPreview expression={track.score} />
              <details className="strategy-tracking-extra">
                <summary>跟踪过程 · {track.steps.length} 步</summary>
                <p className="strategy-manage-note">初始化 {track.initialize_from || '未设置'} · 观察 {track.ttl} 交易日 · 总期限 {track.max_age} 交易日</p>
                <div><div className="strategy-expression-condition-heading">起点条件</div><StrategyExpressionPreview expression={track.start} /></div>
                {track.steps.map((step, index) => <div key={index}><div className="strategy-expression-condition-heading">步骤 {index + 1} · {step.name}</div><StrategyExpressionPreview expression={step.when} /></div>)}
                <div><div className="strategy-expression-condition-heading">最终确认</div><StrategyExpressionPreview expression={track.signal} /></div>
              </details>
              <details className="strategy-tracking-extra"><summary>冻结变量与退出条件</summary>
                {Object.keys(track.capture).length ? <div><div className="strategy-expression-condition-heading">起点冻结</div><StrategyExpressionPreview expression={Object.entries(track.capture).map(([key, value]) => `${key} = ${value}`).join('\n')} /></div> : <p className="strategy-manage-note">起点不冻结变量</p>}
                {track.steps.map((step, index) => Object.keys(step.capture).length ? <div key={index}><div className="strategy-expression-condition-heading">{step.name || `步骤 ${index + 1}`} · 完成时冻结</div><StrategyExpressionPreview expression={Object.entries(step.capture).map(([key, value]) => `${key} = ${value}`).join('\n')} /></div> : null)}
                {([['eligible', '当日推进资格'], ['invalidate', '永久失效'], ['end', '事件结束']] as const).map(([field, label]) => <div key={field}><div className="strategy-expression-condition-heading">{label}</div>{track[field] ? <StrategyExpressionPreview expression={track[field]} /> : <p className="strategy-manage-note">未设置</p>}</div>)}
              </details>
            </article>
          ))}
        </div>
      ))}
    </div>
    {removeId ? <div className="strategy-rule-tracking-row"><span>删除“{tracks.find((track) => track.id === removeId)?.name}”？</span>
      <button type="button" disabled={saving} onClick={async () => { setSaving(true); setError(''); try { await onRemove(removeId); setRemoveId('') } catch (e) { setError(String(e)) } finally { setSaving(false) } }}>确认删除</button>
      <button type="button" disabled={saving} onClick={() => setRemoveId('')}>取消</button>
    </div> : null}
    {!draft && error ? <p role="alert">{error}</p> : null}
    {draft ? (
      <div className="strategy-manage-modal-backdrop strategy-manage-modal-backdrop-top">
        <div className="strategy-manage-modal strategy-manage-editor-modal strategy-rule-editor-modal strategy-tracking-editor" role="dialog" aria-modal="true" aria-labelledby="strategy-tracking-editor-title">
          <header className="strategy-rule-editor-header">
            <div>
              <h3 id="strategy-tracking-editor-title">{tracks.some((track) => track.id === draft.id) ? '编辑跟踪策略' : '新建跟踪策略'}</h3>
              {draft.name.trim() ? <p>{draft.name}</p> : null}
            </div>
            <span className="strategy-rule-editor-scene">{draft.scene || '未选择场景'}</span>
          </header>
          <div className="strategy-rule-editor-body">
            <fieldset className="strategy-rule-editor-fields" disabled={saving}>
              <section className="strategy-rule-editor-section">
                <div className="strategy-rule-editor-section-head">
                  <h4>基本信息</h4>
                  <label className="strategy-tracking-check"><input type="checkbox" checked={draft.enabled} onChange={(event) => setDraft({ ...draft, enabled: event.target.checked })} />启用策略</label>
                </div>
                <div className="strategy-manage-editor-grid">
                  <label className="strategy-manage-field strategy-manage-field-span-full"><span>策略名称</span><input value={draft.name} onChange={(event) => setDraft({ ...draft, name: event.target.value })} /></label>
                  <label className="strategy-manage-field"><span>所属场景</span><select value={draft.scene} onChange={(event) => setDraft({ ...draft, scene: event.target.value })}>{scenes.map((scene) => <option key={scene}>{scene}</option>)}</select></label>
                  <label className="strategy-manage-field"><span>计分阶段</span><select value={draft.stage} onChange={(event) => setDraft({ ...draft, stage: event.target.value })}>{Object.entries({ base: '基础', trigger: '触发', confirm: '确认', risk: '风险', fail: '失效' }).map(([value, label]) => <option key={value} value={value}>{label} · {value}</option>)}</select></label>
                  <label className="strategy-manage-field strategy-manage-field-span-full"><span>策略说明</span><textarea rows={2} value={draft.explain} onChange={(event) => setDraft({ ...draft, explain: event.target.value })} /></label>
                </div>
              </section>
              <section className="strategy-rule-editor-section">
                <div className="strategy-rule-editor-section-head"><h4>起点与期限</h4></div>
                <div className="strategy-manage-editor-grid">
                  <label className="strategy-manage-field strategy-manage-field-span-full"><span>固定初始化日期</span><input inputMode="numeric" value={draft.initialize_from} placeholder="YYYYMMDD，例如 20210101" onChange={(event) => setDraft({ ...draft, initialize_from: event.target.value })} /></label>
                  <label className="strategy-manage-field"><span>观察期限 · 交易日</span><input type="text" inputMode="numeric" value={durations.ttl} onChange={(event) => setDurations({ ...durations, ttl: event.target.value })} /></label>
                  <label className="strategy-manage-field"><span>总期限 · 交易日</span><input type="text" inputMode="numeric" value={durations.maxAge} onChange={(event) => setDurations({ ...durations, maxAge: event.target.value })} /></label>
                  <label className="strategy-manage-field strategy-manage-field-span-full"><span>起点条件</span><textarea rows={4} spellCheck={false} value={draft.start} onChange={(event) => setDraft({ ...draft, start: event.target.value })} /></label>
                  <details className="strategy-rule-editor-help strategy-manage-field-span-full">
                    <summary>起点冻结变量{Object.keys(draft.capture).length ? ` · ${Object.keys(draft.capture).length} 项` : ''}</summary>
                    <CaptureInput label="发现起点时记住的数值" value={captureTexts[draft.id] ?? Object.entries(draft.capture).map(([key, value]) => `${key} = ${value}`).join('\n')} onChange={(text) => setCaptureTexts({ ...captureTexts, [draft.id]: text })} />
                  </details>
                </div>
              </section>
              <section className="strategy-rule-editor-section">
                <div className="strategy-rule-editor-section-head">
                  <h4>顺序步骤 <span className="strategy-tracking-step-count">{draft.steps.length}</span></h4>
                  <div className="strategy-manage-rule-card-actions">
                    {draft.steps.length ? <button type="button" className="strategy-manage-inline-btn is-danger" onClick={() => { const index = draft.steps.length - 1; setDraft({ ...draft, steps: draft.steps.slice(0, index) }); const next = { ...captureTexts }; delete next[`${draft.id}:${index}`]; setCaptureTexts(next) }}>删除最后一步</button> : null}
                    <button type="button" className="strategy-manage-inline-btn" onClick={() => setDraft({ ...draft, steps: [...draft.steps, { name: '', when: '', capture: {} }] })}>添加步骤</button>
                  </div>
                </div>
                {draft.steps.length === 0 ? <p className="strategy-manage-note">未添加步骤，起点建立后按最终确认条件判断。</p> : null}
                <div className="strategy-tracking-editor-steps">
                  {draft.steps.map((step, index) => (
                    <div key={index} className="strategy-tracking-editor-step">
                      <span className="strategy-tracking-step-number">{index + 1}</span>
                      <div className="strategy-manage-editor-grid">
                        <label className="strategy-manage-field strategy-manage-field-span-full"><span>步骤名称</span><input value={step.name} placeholder={`步骤 ${index + 1}`} onChange={(event) => setDraft({ ...draft, steps: draft.steps.map((entry, i) => i === index ? { ...entry, name: event.target.value } : entry) })} /></label>
                        <label className="strategy-manage-field strategy-manage-field-span-full"><span>完成条件</span><textarea rows={3} spellCheck={false} value={step.when} onChange={(event) => setDraft({ ...draft, steps: draft.steps.map((entry, i) => i === index ? { ...entry, when: event.target.value } : entry) })} /></label>
                        <details className="strategy-rule-editor-help strategy-manage-field-span-full">
                          <summary>完成时冻结变量{Object.keys(step.capture).length ? ` · ${Object.keys(step.capture).length} 项` : ''}</summary>
                          <CaptureInput label="完成本步时记住的数值" value={captureTexts[`${draft.id}:${index}`] ?? Object.entries(step.capture).map(([key, value]) => `${key} = ${value}`).join('\n')} onChange={(text) => setCaptureTexts({ ...captureTexts, [`${draft.id}:${index}`]: text })} />
                        </details>
                      </div>
                    </div>
                  ))}
                </div>
              </section>
              <section className="strategy-rule-editor-section">
                <div className="strategy-rule-editor-section-head"><h4>确认与评分</h4></div>
                <div className="strategy-manage-editor-grid">
                  <label className="strategy-manage-field strategy-manage-field-span-full"><span>最终确认条件</span><textarea rows={3} spellCheck={false} placeholder="无条件确认填 1" value={draft.signal} onChange={(event) => setDraft({ ...draft, signal: event.target.value })} /></label>
                  <label className="strategy-manage-field strategy-manage-field-span-full"><span>每日评分公式</span><textarea rows={6} spellCheck={false} placeholder="例如 IF(SIGNAL_AGE >= 0 AND SIGNAL_AGE < 3, 3, 0)" value={draft.score} onChange={(event) => setDraft({ ...draft, score: event.target.value })} /></label>
                </div>
                <details className="strategy-rule-editor-help strategy-tracking-editor-advanced">
                  <summary>推进与退出条件</summary>
                  <div className="strategy-manage-editor-grid">
                    {([['eligible', '当日推进资格'], ['invalidate', '永久失效条件'], ['end', '事件结束条件']] as const).map(([field, label]) => <label key={field} className="strategy-manage-field strategy-manage-field-span-full"><span>{label}</span><textarea rows={3} spellCheck={false} placeholder="可选" value={draft[field] ?? ''} onChange={(event) => setDraft({ ...draft, [field]: event.target.value })} /></label>)}
                  </div>
                </details>
                <details className="strategy-rule-editor-help">
                  <summary>填写说明</summary>
                  <ul>
                    <li>从固定初始化日期开始建立事件；修改此日期会重建事件历史。</li>
                    <li>每天最多完成一步；最终确认最早在最后一步次日发生。</li>
                    <li>AGE 为起点年龄，COMPLETED_STEPS 为完成步数；SIGNAL_AGE 确认前为 -1，确认当天为 0。</li>
                    <li>每日评分在当天推进后计算。零分不会结束事件；结束或失效当天清零，次日才能重新发现。</li>
                  </ul>
                </details>
              </section>
            </fieldset>
          </div>
          <footer className="strategy-rule-editor-footer">
            {error ? <div className="strategy-manage-message strategy-manage-message-error" role="alert">{error}</div> : null}
            <div className="strategy-manage-editor-actions">
              <button type="button" className="strategy-manage-toolbar-btn" disabled={saving} onClick={() => setDraft(null)}>取消</button>
              <button type="button" className="strategy-manage-toolbar-btn strategy-manage-toolbar-btn-primary" disabled={saving} onClick={async () => {
                setSaving(true); setError('')
                try {
                  if (!durations.ttl.trim() || !durations.maxAge.trim()) throw new Error('期限不能为空')
                  const prepared = prepareTrackingDefinitions([{ ...draft, ttl: Number(durations.ttl), max_age: Number(durations.maxAge) }], captureTexts)[0]
                  await onSave(prepared); setDraft(null)
                } catch (e) { setError(String(e)) } finally { setSaving(false) }
              }}>{saving ? '保存中…' : '保存策略'}</button>
            </div>
          </footer>
        </div>
      </div>
    ) : null}
  </section>
}
