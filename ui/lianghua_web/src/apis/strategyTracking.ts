import { invoke } from '@tauri-apps/api/core'

export type TrackDefinition = {
  id: string
  name: string
  enabled: boolean
  scene: string
  stage: string
  explain: string
  initialize_from: string
  start: string
  ttl: number
  max_age: number
  capture: Record<string, string>
  steps: { name: string; when: string; capture: Record<string, string> }[]
  signal: string
  invalidate?: string | null
  eligible?: string | null
  end?: string | null
  score: string
}

export async function saveStrategyTrack(sourcePath: string, draft: TrackDefinition) {
  await invoke('save_strategy_track', { sourcePath, draft })
}

export async function removeStrategyTrack(sourcePath: string, id: string) {
  await invoke('remove_strategy_track', { sourcePath, id })
}
