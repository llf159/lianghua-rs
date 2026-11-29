import type { TrackDefinition } from '../apis/strategyTracking'

export function prepareTrackingDefinitions(tracking: TrackDefinition[], captureTexts: Record<string, string>) {
  return tracking.map((track) => {
    if (!Number.isSafeInteger(track.ttl) || track.ttl <= 0 || !Number.isSafeInteger(track.max_age) || track.max_age < track.ttl) {
      throw new Error('观察期限须为正整数，总期限须不小于观察期限')
    }
    if (!track.start.trim() || !track.score.trim() || !track.signal.trim()) throw new Error('起点、确认条件和评分公式不能为空')
    const captures = [track.capture, ...track.steps.map((step) => step.capture)].map((capture, index) => {
      const text = captureTexts[index === 0 ? track.id : `${track.id}:${index - 1}`]
      if (text === undefined) return capture
      const result: Record<string, string> = {}
      for (const line of text.split('\n').filter((value) => value.trim())) {
        const match = line.match(/^\s*(A_[A-Z0-9_]+)\s*=\s*(.+)$/)
        if (!match || Object.hasOwn(result, match[1])) throw new Error('冻结值每行填写一个不重复的 A_变量 = 表达式')
        result[match[1]] = match[2]
      }
      return result
    })
    return {
      ...track,
      name: track.name.trim(), scene: track.scene.trim(), explain: track.explain.trim(),
      initialize_from: track.initialize_from.replaceAll('-', '').trim(),
      start: track.start.trim(), score: track.score.trim(), signal: track.signal.trim(),
      capture: captures[0], steps: track.steps.map((step, index) => ({ ...step, capture: captures[index + 1] })),
      invalidate: track.invalidate?.trim() || undefined,
      eligible: track.eligible?.trim() || undefined,
      end: track.end?.trim() || undefined,
    }
  })
}
