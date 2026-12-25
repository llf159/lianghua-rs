package com.mingyuan.lianghua.watch;

import org.json.JSONObject;

final class WatchNative {
    static {
        System.loadLibrary("app_lib");
    }

    private static native String request(String input);

    static Object call(JSONObject payload) throws Exception {
        String raw = request(payload.toString());
        if (raw == null || raw.isEmpty()) throw new Exception("原生行情模块无响应");
        JSONObject response = new JSONObject(raw);
        if (response.has("error") && !response.isNull("error")) {
            throw new Exception(response.optString("error", "请求失败"));
        }
        return response.opt("data");
    }
}
