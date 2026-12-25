import { useCallback, useEffect, useState } from "react";
import { ensureManagedSourcePath } from "../../apis/managedSource";
import { listWatchObserveRows } from "../../apis/watchObserve";
import {
  getWatchSyncState,
  listWatchDevices,
  requestWatchBatteryExemption,
  selectWatchDevice,
  setAllWatchStocksVisible,
  setWatchMarketIndices,
  setWatchReverseCrown,
  setWatchStockVisible,
  setWatchSyncEnabled,
  syncWatchRoster,
  type WatchDeviceInfo,
  type WatchSyncState,
} from "../../apis/watchSync";
import "./css/WatchSyncPage.css";

export default function WatchSyncPage() {
  const [state, setState] = useState<WatchSyncState | null>(null);
  const [devices, setDevices] = useState<WatchDeviceInfo[]>([]);
  const [loading, setLoading] = useState(true);
  const [busy, setBusy] = useState(false);
  const [scanning, setScanning] = useState(false);
  const [error, setError] = useState("");
  const [notice, setNotice] = useState("");

  const refreshState = useCallback(async () => {
    try {
      const next = await getWatchSyncState();
      setState(next);
      setError("");
    } catch (err) {
      setError(`读取手表状态失败：${String(err)}`);
    } finally {
      setLoading(false);
    }
  }, []);

  useEffect(() => {
    void refreshState();
  }, [refreshState]);

  useEffect(() => {
    if (!state?.supported || !state.syncEnabled) return;
    const timer = window.setInterval(() => {
      void getWatchSyncState()
        .then((next) => setState(next))
        .catch(() => {});
    }, 5000);
    return () => window.clearInterval(timer);
  }, [state?.supported, state?.syncEnabled]);

  async function onScanDevices() {
    setScanning(true);
    setError("");
    try {
      const found = await listWatchDevices();
      setDevices(found);
      if (found.length === 0) {
        setNotice("未找到已配对的华为手表，请先在华为运动健康连接设备。");
      } else {
        setNotice(`已发现 ${found.length} 台配对设备`);
      }
    } catch (err) {
      setError(`扫描手表失败：${String(err)}`);
    } finally {
      setScanning(false);
    }
  }

  async function runAction(
    fn: () => Promise<WatchSyncState>,
    successMsg?: string,
  ) {
    setBusy(true);
    setError("");
    setNotice("");
    try {
      const next = await fn();
      setState(next);
      if (successMsg) setNotice(successMsg);
    } catch (err) {
      setError(String(err));
    } finally {
      setBusy(false);
    }
  }

  async function onSyncFromWatchObserve() {
    setBusy(true);
    setError("");
    setNotice("");
    try {
      const sourcePath = await ensureManagedSourcePath();
      const rows = await listWatchObserveRows(sourcePath);
      const roster = rows.map((r) => ({
        tsCode: r.tsCode,
        name: r.name || r.tsCode,
      }));
      const next = await syncWatchRoster(roster);
      setState(next);
      setNotice(`已从自选观察同步 ${roster.length} 只股票到手表名单`);
    } catch (err) {
      setError(`同步自选名单失败：${String(err)}`);
    } finally {
      setBusy(false);
    }
  }

  function onChangeMarketSlot(slot: number, nextIndex: number) {
    if (!state) return;
    const next = [...state.marketIndices];
    const existingSlot = next.indexOf(nextIndex);
    if (existingSlot >= 0 && existingSlot !== slot) {
      next[existingSlot] = next[slot];
    }
    next[slot] = nextIndex;
    void runAction(() => setWatchMarketIndices(next), "市场页指数配置已更新");
  }

  const visibleCount =
    state?.rows.filter((r) => r.showOnWatch).length ?? 0;

  return (
    <div className="watch-sync-page">
      <section className="watch-sync-card">
        <div className="watch-sync-head">
          <div className="watch-sync-head-title">
            <h2 className="watch-sync-title">GT5 手表看盘</h2>
            <span
              className={`m-chip${state?.running ? " m-chip-accent" : ""}`}
            >
              {state?.supported
                ? state.running
                  ? "同步运行中"
                  : "Wear Engine 就绪"
                : "仅 Android 端可用"}
            </span>
          </div>
          {state?.supported ? (
            <button
              type="button"
              className={`watch-sync-power-btn${state.syncEnabled ? " is-on" : ""}`}
              disabled={busy}
              onClick={() =>
                void runAction(
                  () => setWatchSyncEnabled(!state.syncEnabled),
                  state.syncEnabled ? "已停止手表同步服务" : "已开启手表后台同步",
                )
              }
            >
              {state.syncEnabled ? "停止同步" : "开启同步"}
            </button>
          ) : null}
        </div>

        {loading ? (
          <div className="watch-sync-empty">读取手表通道状态中...</div>
        ) : !state?.supported ? (
          <div className="watch-sync-info-banner">
            <strong>当前为桌面端</strong>
            <p>
              华为 Wear Engine 手表通道仅在 Android 手机端运行。在手机安装本应用后，可在此页配对 WATCH GT 5 并直接同步自选观察名单。
            </p>
          </div>
        ) : (
          <div className="watch-sync-status-grid">
            <div className="watch-sync-stat">
              <span>运行状态</span>
              <strong className={state.running ? "tone-accent" : ""}>
                {state.running ? "后台服务运行中" : "未运行"}
              </strong>
            </div>
            <div className="watch-sync-stat">
              <span>当前设备</span>
              <strong>{state.deviceName || state.deviceUuid || "未选择"}</strong>
            </div>
            <div className="watch-sync-stat">
              <span>手表显示</span>
              <strong>
                {visibleCount} / {state.rows.length} 只
              </strong>
            </div>
            <div className="watch-sync-stat">
              <span>同步回执</span>
              <strong>{state.status || "--"}</strong>
            </div>
          </div>
        )}

        {error ? <div className="watch-sync-error">{error}</div> : null}
        {notice ? <div className="watch-sync-notice">{notice}</div> : null}
      </section>

      {state?.supported ? (
        <>
          <section className="watch-sync-card">
            <div className="watch-sync-section-head">
              <h3>设备与后台保活</h3>
              <div className="watch-sync-actions">
                <button
                  type="button"
                  className="watch-sync-btn"
                  disabled={scanning || busy}
                  onClick={() => void onScanDevices()}
                >
                  {scanning ? "扫描中..." : "扫描已配对手表"}
                </button>
                <button
                  type="button"
                  className={`watch-sync-btn${state.batteryExempt ? " is-ok" : ""}`}
                  disabled={busy}
                  onClick={() => void runAction(() => requestWatchBatteryExemption())}
                >
                  {state.batteryExempt ? "已允许锁屏联网" : "允许锁屏联网"}
                </button>
              </div>
            </div>

            {devices.length > 0 ? (
              <div className="watch-sync-device-list">
                {devices.map((d) => {
                  const selected = d.uuid === state.deviceUuid;
                  return (
                    <button
                      key={d.uuid}
                      type="button"
                      className={`watch-sync-device-item${selected ? " is-selected" : ""}`}
                      disabled={busy}
                      onClick={() =>
                        void runAction(
                          () => selectWatchDevice(d.uuid, d.name),
                          `已选择手表：${d.name}`,
                        )
                      }
                    >
                      <div>
                        <strong>{d.name || "华为手表"}</strong>
                        <small>{d.uuid}</small>
                      </div>
                      <span
                        className={`m-chip${d.connected ? " m-chip-accent" : ""}`}
                      >
                        {selected ? "已选 · " : ""}
                        {d.connected ? "已连接" : "未连接"}
                      </span>
                    </button>
                  );
                })}
              </div>
            ) : (
              <p className="watch-sync-hint">
                点击「扫描已配对手表」选择 WATCH GT 5；锁屏期间保持同步建议开启「允许锁屏联网」。
              </p>
            )}
          </section>

          <section className="watch-sync-card">
            <div className="watch-sync-section-head">
              <h3>手表自选名单</h3>
              <div className="watch-sync-actions">
                <button
                  type="button"
                  className="watch-sync-btn is-primary"
                  disabled={busy}
                  onClick={() => void onSyncFromWatchObserve()}
                >
                  从自选观察导入
                </button>
                <button
                  type="button"
                  className="watch-sync-btn"
                  disabled={busy || state.rows.length === 0}
                  onClick={() =>
                    void runAction(() => setAllWatchStocksVisible(true))
                  }
                >
                  全显
                </button>
                <button
                  type="button"
                  className="watch-sync-btn"
                  disabled={busy || state.rows.length === 0}
                  onClick={() =>
                    void runAction(() => setAllWatchStocksVisible(false))
                  }
                >
                  全隐
                </button>
              </div>
            </div>

            {state.rows.length === 0 ? (
              <div className="watch-sync-empty">
                手表名单为空，点击「从自选观察导入」即可同步当前自选。
              </div>
            ) : (
              <div className="watch-sync-roster">
                {state.rows.map((row) => (
                  <label key={row.tsCode} className="watch-sync-roster-row">
                    <div className="watch-sync-roster-ident">
                      <strong>{row.name || row.tsCode}</strong>
                      <span className="tabular-nums">
                        {row.tsCode}
                        {row.cachedTime ? ` · ${row.cachedTime}` : ""}
                      </span>
                    </div>
                    <input
                      type="checkbox"
                      checked={row.showOnWatch}
                      disabled={busy}
                      onChange={(e) =>
                        void runAction(() =>
                          setWatchStockVisible(row.tsCode, e.target.checked),
                        )
                      }
                    />
                  </label>
                ))}
              </div>
            )}
          </section>

          <section className="watch-sync-card">
            <div className="watch-sync-section-head">
              <h3>手表市场页指数与交互</h3>
            </div>
            <div className="watch-sync-indices-grid">
              {[0, 1, 2, 3].map((slot) => (
                <label key={slot} className="watch-sync-index-field">
                  <span>第 {slot + 1} 行指数</span>
                  <select
                    value={state.marketIndices[slot] ?? slot}
                    disabled={busy}
                    onChange={(e) =>
                      onChangeMarketSlot(slot, Number(e.target.value))
                    }
                  >
                    {state.marketIndexCandidates.map((cand) => (
                      <option key={cand.index} value={cand.index}>
                        {cand.name}
                      </option>
                    ))}
                  </select>
                </label>
              ))}
            </div>

            <label className="watch-sync-toggle-row">
              <div>
                <strong>反转表冠切换方向</strong>
                <small>下一次手表请求时自动生效</small>
              </div>
              <input
                type="checkbox"
                checked={state.reverseCrown}
                disabled={busy}
                onChange={(e) =>
                  void runAction(
                    () => setWatchReverseCrown(e.target.checked),
                    "表冠方向已更新",
                  )
                }
              />
            </label>
          </section>
        </>
      ) : null}
    </div>
  );
}
