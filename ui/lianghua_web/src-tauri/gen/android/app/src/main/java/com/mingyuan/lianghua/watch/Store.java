package com.mingyuan.lianghua.watch;

import android.content.Context;
import android.content.SharedPreferences;
import android.util.AtomicFile;
import org.json.JSONArray;
import org.json.JSONObject;
import java.io.File;
import java.io.FileOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

final class Store {
    static final String[][] MARKET_INDICES = {
        {"1.000001", "上证指数"}, {"0.399001", "深证成指"},
        {"0.399006", "创业板指"}, {"0.899050", "北证50"},
        {"1.000300", "沪深300"}, {"1.000905", "中证500"},
        {"1.000852", "中证1000"}, {"1.000688", "科创50"},
        {"1.000016", "上证50"}, {"0.399005", "中小100"}
    };
    private static Store instance;
    private final Context context;
    final SharedPreferences preferences;
    private JSONArray rows;
    private JSONObject snapshots;
    private final ScheduledExecutorService diskWriter = Executors.newSingleThreadScheduledExecutor();
    private ScheduledFuture<?> pendingWrite;
    private boolean snapshotsDirty;

    static synchronized Store get(Context context) {
        if (instance == null) instance = new Store(context.getApplicationContext());
        return instance;
    }

    private Store(Context context) {
        this.context = context;
        preferences = context.getSharedPreferences("gt5_watch_sync", 0);
        try {
            rows = new JSONArray(preferences.getString("rows", "[]"));
        } catch (Exception ignored) {
            rows = new JSONArray();
        }
        try {
            snapshots = new JSONObject(new String(
                    new AtomicFile(new File(context.getFilesDir(), "gt5_watch_quotes.json")).readFully(),
                    StandardCharsets.UTF_8));
        } catch (Exception ignored) {
            snapshots = new JSONObject();
        }
    }

    synchronized JSONArray marketSelection() throws Exception {
        return new JSONArray(preferences.getString("market_indices", "[0,1,2,3]"));
    }

    synchronized void saveMarketSelection(JSONArray indices) throws Exception {
        if (indices.length() != 4) throw new Exception("市场指数必须为 4 项");
        Set<Integer> seen = new HashSet<>();
        JSONArray clean = new JSONArray();
        for (int i = 0; i < 4; i++) {
            int idx = indices.getInt(i);
            if (idx < 0 || idx >= MARKET_INDICES.length || !seen.add(idx)) {
                throw new Exception("市场指数配置无效");
            }
            clean.put(idx);
        }
        preferences.edit().putString("market_indices", clean.toString()).apply();
    }

    synchronized JSONArray rows() throws Exception {
        return new JSONArray(rows.toString());
    }

    synchronized JSONObject snapshot(String code) {
        return snapshots.optJSONObject(code);
    }

    synchronized Set<String> excludedCodes() {
        return new HashSet<>(preferences.getStringSet("watch_excluded", new HashSet<>()));
    }

    synchronized JSONArray codes(boolean watchOnly) throws Exception {
        JSONArray result = new JSONArray();
        Set<String> excluded = excludedCodes();
        for (int i = 0; i < rows.length(); i++) {
            String code = rows.getJSONObject(i).getString("tsCode");
            if (!watchOnly || !excluded.contains(code)) result.put(code);
        }
        return result;
    }

    synchronized void replace(JSONArray values) throws Exception {
        Set<String> seen = new HashSet<>();
        JSONArray clean = new JSONArray();
        for (int i = 0; i < values.length(); i++) {
            JSONObject src = values.getJSONObject(i);
            String code = src.optString("tsCode", "").trim().toUpperCase(Locale.ROOT);
            if (!code.matches("[0-9]{6}\\.(SH|SZ|BJ)")) continue;
            if (!seen.add(code)) continue;
            JSONObject row = new JSONObject();
            row.put("tsCode", code);
            row.put("name", src.optString("name", "").trim());
            clean.put(row);
        }
        if (!preferences.edit().putString("rows", clean.toString()).commit()) {
            throw new Exception("保存手表自选失败");
        }
        rows = clean;
    }

    synchronized void showOnWatch(String code, boolean show) {
        Set<String> excluded = excludedCodes();
        if (show) excluded.remove(code);
        else excluded.add(code);
        preferences.edit().putStringSet("watch_excluded", excluded).apply();
    }

    synchronized void setAllOnWatch(boolean show) {
        Set<String> excluded = new HashSet<>();
        if (!show) {
            for (int i = 0; i < rows.length(); i++) {
                JSONObject item = rows.optJSONObject(i);
                String code = item != null ? item.optString("tsCode", "") : "";
                if (!code.isEmpty()) excluded.add(code);
            }
        }
        preferences.edit().putStringSet("watch_excluded", excluded).apply();
    }

    synchronized boolean cache(JSONObject quote) throws Exception {
        String code = quote.getString("ts_code");
        boolean selected = false;
        for (int index = 0; index < rows.length(); index++) {
            JSONObject row = rows.getJSONObject(index);
            if (code.equals(row.getString("tsCode"))) {
                selected = true;
                if (quote.getString("name").isEmpty()) {
                    String name = row.optString("name");
                    quote.put("name", name.isEmpty() ? code : name);
                }
                break;
            }
        }
        if (!selected) return false;
        JSONObject previous = snapshots.optJSONObject(code);
        if (previous != null && previous.toString().equals(quote.toString())) return false;
        JSONObject next = new JSONObject();
        JSONArray selectedCodes = codes(false);
        for (int index = 0; index < selectedCodes.length(); index++) {
            String selectedCode = selectedCodes.getString(index);
            next.put(selectedCode, selectedCode.equals(code) ? quote : snapshots.optJSONObject(selectedCode));
        }
        snapshots = next;
        snapshotsDirty = true;
        if (pendingWrite != null) pendingWrite.cancel(false);
        pendingWrite = diskWriter.schedule(this::flushSnapshots, 5, TimeUnit.SECONDS);
        return true;
    }

    void flushSnapshots() {
        byte[] payload;
        synchronized (this) {
            if (!snapshotsDirty) return;
            payload = snapshots.toString().getBytes(StandardCharsets.UTF_8);
            snapshotsDirty = false;
            pendingWrite = null;
        }
        AtomicFile file = new AtomicFile(new File(context.getFilesDir(), "gt5_watch_quotes.json"));
        FileOutputStream output = null;
        try {
            output = file.startWrite();
            output.write(payload);
            file.finishWrite(output);
        } catch (Exception error) {
            if (output != null) file.failWrite(output);
            android.util.Log.w("WatchSync", "异步保存手表行情缓存失败", error);
        }
    }
}
