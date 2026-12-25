import { invoke } from "@tauri-apps/api/core";

export type WatchMarketCandidate = {
  index: number;
  code: string;
  name: string;
};

export type WatchRosterItem = {
  tsCode: string;
  name: string;
  showOnWatch: boolean;
  cachedPrice?: number;
  cachedPreClose?: number;
  cachedTime?: string;
};

export type WatchSyncState = {
  supported: boolean;
  syncEnabled: boolean;
  running: boolean;
  status: string;
  deviceUuid: string;
  deviceName: string;
  reverseCrown: boolean;
  batteryExempt: boolean;
  marketIndices: number[];
  marketIndexCandidates: WatchMarketCandidate[];
  rows: WatchRosterItem[];
};

export type WatchDeviceInfo = {
  uuid: string;
  name: string;
  connected: boolean;
};

async function callWatch<T>(payload: Record<string, unknown>): Promise<T> {
  return invoke<T>("watch_command", { payload });
}

export function getWatchSyncState() {
  return callWatch<WatchSyncState>({ op: "get_state" });
}

export async function listWatchDevices(): Promise<WatchDeviceInfo[]> {
  const res = await callWatch<{ devices?: WatchDeviceInfo[] }>({
    op: "list_devices",
  });
  return Array.isArray(res.devices) ? res.devices : [];
}

export function selectWatchDevice(uuid: string, name: string) {
  return callWatch<WatchSyncState>({ op: "select_device", uuid, name });
}

export function setWatchSyncEnabled(enabled: boolean) {
  return callWatch<WatchSyncState>({ op: "set_sync_enabled", enabled });
}

export function syncWatchRoster(rows: Array<{ tsCode: string; name: string }>) {
  return callWatch<WatchSyncState>({ op: "sync_roster", rows });
}

export function setWatchStockVisible(tsCode: string, show: boolean) {
  return callWatch<WatchSyncState>({ op: "set_stock_visible", tsCode, show });
}

export function setAllWatchStocksVisible(show: boolean) {
  return callWatch<WatchSyncState>({ op: "set_all_visible", show });
}

export function setWatchMarketIndices(indices: number[]) {
  return callWatch<WatchSyncState>({ op: "set_market_indices", indices });
}

export function setWatchReverseCrown(reversed: boolean) {
  return callWatch<WatchSyncState>({ op: "set_reverse_crown", reversed });
}

export function requestWatchBatteryExemption() {
  return callWatch<WatchSyncState>({ op: "request_battery_exemption" });
}
