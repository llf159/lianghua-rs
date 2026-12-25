package com.mingyuan.lianghua.watch;

import android.app.Activity;
import android.content.Context;
import android.content.Intent;
import android.net.Uri;
import android.os.Build;
import android.os.PowerManager;
import android.provider.Settings;
import com.huawei.wearengine.HiWear;
import com.huawei.wearengine.device.Device;
import org.json.JSONArray;
import org.json.JSONObject;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

public final class WatchController {
    public static String handle(Activity activity, String inputJson) {
        try {
            JSONObject req = new JSONObject(inputJson);
            String op = req.optString("op", "get_state");
            Context ctx = activity.getApplicationContext();
            Store store = Store.get(ctx);

            switch (op) {
                case "get_state":
                    return buildState(ctx, store).toString();

                case "list_devices": {
                    JSONArray list = new JSONArray();
                    CountDownLatch latch = new CountDownLatch(1);
                    AtomicReference<String> errRef = new AtomicReference<>(null);
                    HiWear.getDeviceClient(ctx).getBondedDevices()
                            .addOnSuccessListener(devices -> {
                                try {
                                    for (Device d : devices) {
                                        list.put(new JSONObject()
                                                .put("uuid", d.getUuid())
                                                .put("name", d.getName())
                                                .put("connected", d.isConnected()));
                                    }
                                } catch (Exception e) {
                                    errRef.set(e.getMessage());
                                } finally {
                                    latch.countDown();
                                }
                            })
                            .addOnFailureListener(error -> {
                                errRef.set(error.getMessage() != null ? error.getMessage() : "获取已配对设备失败");
                                latch.countDown();
                            });
                    if (!latch.await(6, TimeUnit.SECONDS)) {
                        throw new Exception("扫描手表超时，请检查华为运动健康权限");
                    }
                    if (errRef.get() != null) {
                        throw new Exception(errRef.get());
                    }
                    return new JSONObject().put("devices", list).toString();
                }

                case "select_device": {
                    String uuid = req.optString("uuid", "").trim();
                    String name = req.optString("name", "").trim();
                    store.preferences.edit()
                            .putString("device_uuid", uuid)
                            .putString("device_name", name)
                            .apply();
                    return buildState(ctx, store).toString();
                }

                case "set_sync_enabled": {
                    boolean enabled = req.optBoolean("enabled", false);
                    store.preferences.edit().putBoolean("sync_enabled", enabled).apply();
                    Intent intent = new Intent(ctx, MarketService.class);
                    if (enabled) {
                        if (Build.VERSION.SDK_INT >= 26) ctx.startForegroundService(intent);
                        else ctx.startService(intent);
                    } else {
                        ctx.stopService(intent);
                        store.preferences.edit().putString("sync_status", "同步已停止").apply();
                    }
                    return buildState(ctx, store).toString();
                }

                case "sync_roster": {
                    JSONArray rows = req.optJSONArray("rows");
                    if (rows == null) rows = new JSONArray();
                    store.replace(rows);
                    return buildState(ctx, store).toString();
                }

                case "set_stock_visible": {
                    String code = req.optString("tsCode", "").trim();
                    boolean show = req.optBoolean("show", true);
                    if (!code.isEmpty()) store.showOnWatch(code, show);
                    return buildState(ctx, store).toString();
                }

                case "set_all_visible": {
                    boolean show = req.optBoolean("show", true);
                    store.setAllOnWatch(show);
                    return buildState(ctx, store).toString();
                }

                case "set_market_indices": {
                    JSONArray indices = req.getJSONArray("indices");
                    store.saveMarketSelection(indices);
                    return buildState(ctx, store).toString();
                }

                case "set_reverse_crown": {
                    boolean reversed = req.optBoolean("reversed", false);
                    store.preferences.edit().putBoolean("reverse_crown", reversed).apply();
                    return buildState(ctx, store).toString();
                }

                case "request_battery_exemption": {
                    activity.runOnUiThread(() -> {
                        try {
                            Intent intent = new Intent(Settings.ACTION_REQUEST_IGNORE_BATTERY_OPTIMIZATIONS);
                            intent.setData(Uri.parse("package:" + activity.getPackageName()));
                            activity.startActivity(intent);
                        } catch (Exception ignored) {
                            try {
                                activity.startActivity(new Intent(Settings.ACTION_IGNORE_BATTERY_OPTIMIZATION_SETTINGS));
                            } catch (Exception ignored2) {
                            }
                        }
                    });
                    return buildState(ctx, store).toString();
                }

                default:
                    throw new Exception("未知手表指令：" + op);
            }
        } catch (Exception error) {
            try {
                return new JSONObject().put("error", error.getMessage() != null ? error.getMessage() : error.toString()).toString();
            } catch (Exception ignored) {
                return "{\"error\":\"手表指令异常\"}";
            }
        }
    }

    private static JSONObject buildState(Context ctx, Store store) throws Exception {
        PowerManager pm = (PowerManager) ctx.getSystemService(Context.POWER_SERVICE);
        boolean batteryExempt = pm != null && pm.isIgnoringBatteryOptimizations(ctx.getPackageName());
        Set<String> excluded = store.excludedCodes();
        JSONArray rows = store.rows();
        JSONArray outRows = new JSONArray();
        for (int i = 0; i < rows.length(); i++) {
            JSONObject r = rows.getJSONObject(i);
            String code = r.getString("tsCode");
            JSONObject snap = store.snapshot(code);
            JSONObject item = new JSONObject()
                    .put("tsCode", code)
                    .put("name", r.optString("name", ""))
                    .put("showOnWatch", !excluded.contains(code));
            if (snap != null) {
                item.put("cachedPrice", snap.optDouble("price", Double.NaN));
                item.put("cachedPreClose", snap.optDouble("pre_close", Double.NaN));
                item.put("cachedTime", snap.optString("time", ""));
            }
            outRows.put(item);
        }
        JSONArray candidates = new JSONArray();
        for (int i = 0; i < Store.MARKET_INDICES.length; i++) {
            candidates.put(new JSONObject()
                    .put("index", i)
                    .put("code", Store.MARKET_INDICES[i][0])
                    .put("name", Store.MARKET_INDICES[i][1]));
        }
        return new JSONObject()
                .put("supported", true)
                .put("syncEnabled", store.preferences.getBoolean("sync_enabled", false))
                .put("running", MarketService.running)
                .put("status", store.preferences.getString("sync_status", "未开启同步"))
                .put("deviceUuid", store.preferences.getString("device_uuid", ""))
                .put("deviceName", store.preferences.getString("device_name", ""))
                .put("reverseCrown", store.preferences.getBoolean("reverse_crown", false))
                .put("batteryExempt", batteryExempt)
                .put("marketIndices", store.marketSelection())
                .put("marketIndexCandidates", candidates)
                .put("rows", outRows);
    }
}
