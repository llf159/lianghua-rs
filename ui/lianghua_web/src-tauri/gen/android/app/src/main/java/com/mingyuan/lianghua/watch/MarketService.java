package com.mingyuan.lianghua.watch;

import android.app.Notification;
import android.app.NotificationChannel;
import android.app.NotificationManager;
import android.app.PendingIntent;
import android.app.Service;
import android.content.Intent;
import android.content.pm.ServiceInfo;
import android.os.Build;
import android.os.Handler;
import android.os.IBinder;
import android.os.Looper;
import android.os.PowerManager;
import android.os.SystemClock;
import com.mingyuan.lianghua.MainActivity;
import org.json.JSONArray;
import org.json.JSONObject;
import java.util.ArrayList;
import java.util.Calendar;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TimeZone;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

public final class MarketService extends Service {
    private static final long MARKET_REFRESH_MS = 10000;
    private static final int NOTIF_ID = 4102;
    static volatile boolean running;
    private final Handler handler = new Handler(Looper.getMainLooper());
    private final ExecutorService worker = Executors.newFixedThreadPool(3);
    private WearBridge bridge;
    private PowerManager.WakeLock wake;
    private Store store;
    private volatile boolean closed;
    private String loadingCode, pendingCode, activeCode, prefetchingCode;
    private final Map<String, Long> lastAttempt = new HashMap<>();
    private final Map<String, Integer> idleRefresh = new HashMap<>();
    private long renewed, lastMarketAttempt = -MARKET_REFRESH_MS;
    private boolean marketLoading;
    private JSONObject marketSnapshot;
    private String lastStatus = "等待手表请求";

    private final Runnable ticker = new Runnable() {
        @Override
        public void run() {
            if (closed) return;
            if (SystemClock.elapsedRealtime() - renewed > 8 * 60 * 1000 || !wake.isHeld()) {
                if (wake.isHeld()) wake.release();
                wake.acquire(10 * 60 * 1000L);
                renewed = SystemClock.elapsedRealtime();
            }
            bridge.connect();
            handler.postDelayed(this, 5000);
        }
    };

    @Override
    public void onCreate() {
        super.onCreate();
        store = Store.get(this);
        if (Build.VERSION.SDK_INT >= 26) {
            getSystemService(NotificationManager.class).createNotificationChannel(
                    new NotificationChannel("watch_quotes", "手表行情同步", NotificationManager.IMPORTANCE_LOW));
        }
        if (Build.VERSION.SDK_INT >= 29) {
            startForeground(NOTIF_ID, notification(), ServiceInfo.FOREGROUND_SERVICE_TYPE_CONNECTED_DEVICE);
        } else {
            startForeground(NOTIF_ID, notification());
        }
        running = true;
        store.preferences.edit().putString("sync_status", lastStatus).apply();
        wake = ((PowerManager) getSystemService(POWER_SERVICE)).newWakeLock(PowerManager.PARTIAL_WAKE_LOCK, "lianghua:watch_quotes");
        wake.setReferenceCounted(false);
        bridge = new WearBridge(this, handler, this::report, this::refresh, this::refreshMarket);
    }

    @Override
    public int onStartCommand(Intent intent, int flags, int startId) {
        if (intent != null && "stop".equals(intent.getAction())) {
            store.preferences.edit().putBoolean("sync_enabled", false).apply();
            stopSelf();
            return START_NOT_STICKY;
        }
        if (intent == null && !store.preferences.getBoolean("sync_enabled", false)) {
            stopSelf();
            return START_NOT_STICKY;
        }
        store.preferences.edit().putBoolean("sync_enabled", true).apply();
        handler.removeCallbacks(ticker);
        handler.post(ticker);
        return START_STICKY;
    }

    private Notification notification() {
        PendingIntent open = PendingIntent.getActivity(this, 0, new Intent(this, MainActivity.class),
                PendingIntent.FLAG_UPDATE_CURRENT | PendingIntent.FLAG_IMMUTABLE);
        PendingIntent stop = PendingIntent.getService(this, 1, new Intent(this, MarketService.class).setAction("stop"),
                PendingIntent.FLAG_UPDATE_CURRENT | PendingIntent.FLAG_IMMUTABLE);
        Notification.Builder builder = Build.VERSION.SDK_INT >= 26
                ? new Notification.Builder(this, "watch_quotes")
                : new Notification.Builder(this);
        return builder.setSmallIcon(android.R.drawable.stat_notify_sync)
                .setContentTitle("明元量化 · 手表行情同步")
                .setContentText(lastStatus)
                .setContentIntent(open)
                .setOngoing(true)
                .addAction(android.R.drawable.ic_media_pause, "停止同步", stop)
                .build();
    }

    private void report(String text) {
        if (closed || text.equals(lastStatus)) return;
        lastStatus = text;
        store.preferences.edit().putString("sync_status", text).apply();
        getSystemService(NotificationManager.class).notify(NOTIF_ID, notification());
    }

    private void refreshMarket() {
        long now = SystemClock.elapsedRealtime();
        if (marketLoading || now - lastMarketAttempt < MARKET_REFRESH_MS) {
            if (marketSnapshot != null) publishMarket();
            return;
        }
        lastMarketAttempt = now;
        marketLoading = true;
        worker.execute(() -> {
            JSONObject snapshot = null;
            String failure = null;
            try {
                JSONArray indices = new JSONArray();
                for (String[] index : Store.MARKET_INDICES) indices.put(index[0]);
                snapshot = (JSONObject) WatchNative.call(new JSONObject().put("op", "market").put("indices", indices));
            } catch (Exception error) {
                android.util.Log.w("WatchSync", "市场行情更新失败", error);
                failure = error.getMessage() != null ? error.getMessage() : error.getClass().getSimpleName();
            }
            JSONObject result = snapshot;
            String error = failure;
            handler.post(() -> {
                if (closed) return;
                marketLoading = false;
                if (result != null) {
                    marketSnapshot = result;
                    report("市场行情 · " + result.optString("d"));
                } else {
                    report("市场行情更新失败：" + error);
                }
                if (marketSnapshot != null) publishMarket();
            });
        });
    }

    private void publishMarket() {
        try {
            JSONArray selection = store.marketSelection();
            JSONArray points = new JSONArray();
            JSONArray names = new JSONArray();
            for (int slot = 0; slot < selection.length(); slot++) {
                int index = selection.getInt(slot);
                points.put(marketSnapshot.getJSONArray("p").getJSONArray(index));
                names.put(Store.MARKET_INDICES[index][1]);
            }
            bridge.publishMarket(new JSONObject().put("p", points).put("m", names)
                    .put("a", marketSnapshot.getJSONArray("a")).put("d", marketSnapshot.getString("d")));
        } catch (Exception error) {
            android.util.Log.w("WatchSync", "市场指数配置失败", error);
        }
    }

    private List<String> neighborsOf(JSONArray roster, String code) throws Exception {
        ArrayList<String> result = new ArrayList<>(2);
        int pos = -1;
        for (int index = 0; index < roster.length(); index++) {
            if (code.equals(roster.getString(index))) {
                pos = index;
                break;
            }
        }
        if (pos < 0 || roster.length() < 2) return result;
        if (pos + 1 < roster.length()) result.add(roster.getString(pos + 1));
        if (pos - 1 >= 0) result.add(roster.getString(pos - 1));
        return result;
    }

    private void schedulePrefetch(String centerCode) {
        if (closed || centerCode == null || !centerCode.equals(activeCode)) return;
        try {
            JSONArray roster = store.codes(true);
            List<String> neighbors = neighborsOf(roster, centerCode);
            if (neighbors.isEmpty()) return;
            bridge.setPrefetch(neighbors);
            if (prefetchingCode != null) return;
            Calendar clock = Calendar.getInstance(TimeZone.getTimeZone("Asia/Shanghai"));
            int minute = clock.get(Calendar.HOUR_OF_DAY) * 60 + clock.get(Calendar.MINUTE);
            int weekday = clock.get(Calendar.DAY_OF_WEEK);
            boolean live = weekday != Calendar.SATURDAY && weekday != Calendar.SUNDAY
                    && ((minute >= 570 && minute <= 690) || (minute >= 780 && minute <= 900));
            int phase = (clock.get(Calendar.YEAR) * 366 + clock.get(Calendar.DAY_OF_YEAR)) * 3
                    + (minute < 570 ? 0 : minute < 780 ? 1 : 2);
            long now = SystemClock.elapsedRealtime();
            String target = null;
            for (String candidate : neighbors) {
                if (candidate.equals(loadingCode)) continue;
                if (!live && idleRefresh.getOrDefault(candidate, 0) == phase) continue;
                Long last = lastAttempt.get(candidate);
                if (last != null && now - last < (live ? 15000 : 60000)) continue;
                target = candidate;
                break;
            }
            if (target == null) return;
            String fetchCode = target;
            lastAttempt.put(fetchCode, now);
            prefetchingCode = fetchCode;
            worker.execute(() -> {
                JSONObject quote = null;
                try {
                    JSONObject cached = store.snapshot(fetchCode);
                    JSONObject request = new JSONObject().put("op", "poll").put("code", fetchCode);
                    if (cached != null) {
                        JSONArray points = cached.getJSONArray("points");
                        request.put("baseline", new JSONArray().put(cached.getString("date"))
                                .put(points.length() > 0 ? points.getJSONArray(points.length() - 1).getString(0) : ""));
                    }
                    quote = (JSONObject) WatchNative.call(request);
                    if (!closed && quote != null) store.cache(quote);
                } catch (Exception ignored) {
                }
                JSONObject result = quote;
                handler.post(() -> {
                    if (closed) return;
                    prefetchingCode = null;
                    if (result != null && !live) idleRefresh.put(fetchCode, phase);
                    if (result != null && fetchCode.equals(activeCode)) bridge.publish(fetchCode);
                    schedulePrefetch(activeCode);
                });
            });
        } catch (Exception ignored) {
        }
    }

    private void refresh(String code) {
        try {
            JSONArray roster = store.codes(true);
            boolean selected = false;
            for (int index = 0; index < roster.length(); index++) {
                if (code.equals(roster.getString(index))) selected = true;
            }
            if (!selected) {
                activeCode = null;
                bridge.publish("");
                return;
            }
            activeCode = code;
            bridge.publish(code);
            if (loadingCode != null) {
                pendingCode = code.equals(loadingCode) ? null : code;
                return;
            }
            Calendar clock = Calendar.getInstance(TimeZone.getTimeZone("Asia/Shanghai"));
            int minute = clock.get(Calendar.HOUR_OF_DAY) * 60 + clock.get(Calendar.MINUTE);
            int weekday = clock.get(Calendar.DAY_OF_WEEK);
            boolean live = weekday != Calendar.SATURDAY && weekday != Calendar.SUNDAY
                    && ((minute >= 570 && minute <= 690) || (minute >= 780 && minute <= 900));
            int phase = (clock.get(Calendar.YEAR) * 366 + clock.get(Calendar.DAY_OF_YEAR)) * 3
                    + (minute < 570 ? 0 : minute < 780 ? 1 : 2);
            long now = SystemClock.elapsedRealtime();
            Long last = lastAttempt.get(code);
            if (!live && idleRefresh.getOrDefault(code, 0) == phase) {
                schedulePrefetch(code);
                return;
            }
            if (last != null && now - last < (live ? 4000 : 60000)) {
                schedulePrefetch(code);
                return;
            }
            lastAttempt.put(code, now);
            loadingCode = code;
            worker.execute(() -> {
                JSONObject quote = null;
                boolean changed = false;
                String error = null;
                try {
                    JSONObject cached = store.snapshot(code);
                    JSONObject request = new JSONObject().put("op", "poll").put("code", code);
                    if (cached != null) {
                        JSONArray points = cached.getJSONArray("points");
                        request.put("baseline", new JSONArray().put(cached.getString("date"))
                                .put(points.length() > 0 ? points.getJSONArray(points.length() - 1).getString(0) : ""));
                    }
                    quote = (JSONObject) WatchNative.call(request);
                    if (!closed) changed = store.cache(quote);
                } catch (Exception failure) {
                    error = failure.getMessage() != null ? failure.getMessage() : failure.getClass().getSimpleName();
                }
                JSONObject result = quote;
                boolean updated = changed;
                String failure = error;
                handler.post(() -> {
                    if (closed) return;
                    if (failure != null || result == null) {
                        report("行情更新失败：" + failure);
                    } else {
                        if (!live) idleRefresh.put(code, phase);
                        report("分时行情 · " + code + " · " + result.optString("time"));
                        if (updated && pendingCode == null && code.equals(activeCode)) bridge.publish(code);
                    }
                    loadingCode = null;
                    if (pendingCode != null) {
                        String next = pendingCode;
                        pendingCode = null;
                        refresh(next);
                    } else {
                        schedulePrefetch(activeCode);
                    }
                });
            });
        } catch (Exception error) {
            report("分时请求失败：" + error.getMessage());
        }
    }

    @Override
    public void onDestroy() {
        closed = true;
        running = false;
        handler.removeCallbacksAndMessages(null);
        if (bridge != null) bridge.close();
        worker.shutdownNow();
        if (store != null) store.flushSnapshots();
        if (wake != null && wake.isHeld()) wake.release();
        stopForeground(true);
        super.onDestroy();
    }

    @Override
    public IBinder onBind(Intent intent) {
        return null;
    }
}
