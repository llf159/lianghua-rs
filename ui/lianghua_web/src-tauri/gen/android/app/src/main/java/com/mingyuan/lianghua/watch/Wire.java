package com.mingyuan.lianghua.watch;

import org.json.JSONArray;
import org.json.JSONObject;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;

final class Wire {
    static JSONObject compact(JSONObject quote, boolean includeVolume, boolean slim) throws Exception {
        JSONArray raw = quote.getJSONArray("points");
        int[] times = new int[raw.length()];
        int count = 0;
        boolean allMinuteAligned = slim;
        for (int i = 0; i < raw.length(); i++) {
            JSONArray point = raw.getJSONArray(i);
            String[] time = point.getString(0).split(":");
            int seconds = Integer.parseInt(time[0]) * 3600 + Integer.parseInt(time[1]) * 60 + (time.length > 2 ? Integer.parseInt(time[2]) : 0);
            if (seconds < 34200 || seconds > 54000 || (seconds > 41400 && seconds < 46800)) continue;
            int offset = seconds <= 41400 ? seconds - 34200 : seconds - 39600;
            if (offset % 60 != 0) allMinuteAligned = false;
            times[i] = offset;
            count++;
        }
        int unit = allMinuteAligned && count > 0 ? 60 : 1;
        JSONArray points = new JSONArray();
        for (int i = 0; i < raw.length(); i++) {
            JSONArray point = raw.getJSONArray(i);
            String[] time = point.getString(0).split(":");
            int seconds = Integer.parseInt(time[0]) * 3600 + Integer.parseInt(time[1]) * 60 + (time.length > 2 ? Integer.parseInt(time[2]) : 0);
            if (seconds < 34200 || seconds > 54000 || (seconds > 41400 && seconds < 46800)) continue;
            JSONArray compact = new JSONArray().put(times[i] / unit).put(point.getDouble(1));
            if (includeVolume && !point.isNull(3)) {
                compact.put(point.isNull(2) ? JSONObject.NULL : point.getDouble(2)).put(point.getDouble(3));
            } else if (!point.isNull(2)) {
                compact.put(point.getDouble(2));
            }
            points.put(compact);
        }
        JSONObject result = new JSONObject()
                .put("c", quote.getString("ts_code"))
                .put("h", new JSONArray()
                        .put(quote.getString("name"))
                        .put(quote.getString("date"))
                        .put(quote.getString("time"))
                        .put(quote.getDouble("price"))
                        .put(quote.getDouble("pre_close"))
                        .put(quote.getDouble("high"))
                        .put(quote.getDouble("low")))
                .put("p", points);
        if (unit != 1) result.put("u", unit);
        double vrBase = quote.optDouble("vr_base", 0);
        if (includeVolume && Double.isFinite(vrBase) && vrBase > 0) result.put("r", vrBase);
        return result;
    }

    static ArrayList<byte[]> encode(JSONObject current, JSONObject base, long seq, long baseSeq, boolean full, boolean slim) throws Exception {
        JSONArray points = current.getJSONArray("p");
        int offset = 0;
        if (!full && base != null
                && base.getJSONArray("h").getString(1).equals(current.getJSONArray("h").getString(1))
                && base.optInt("u", 1) == current.optInt("u", 1)) {
            JSONArray old = base.getJSONArray("p");
            while (offset < old.length() && offset < points.length()
                    && old.getJSONArray(offset).toString().equals(points.getJSONArray(offset).toString())) {
                offset++;
            }
        } else {
            full = true;
        }
        String type = full ? "f" : "d";
        String code = current.getString("c");
        JSONArray header = current.getJSONArray("h");
        int unit = current.optInt("u", 1);
        int firstBudget = 540;
        int contBudget = 540;
        if (slim) {
            JSONObject firstProbe = new JSONObject()
                    .put("v", 2).put("t", type).put("s", seq).put("b", full ? 0 : baseSeq)
                    .put("c", code).put("i", 0).put("n", 99).put("o", offset).put("l", points.length())
                    .put("h", header).put("p", new JSONArray());
            if (current.has("r")) firstProbe.put("r", current.getDouble("r"));
            if (unit != 1) firstProbe.put("u", unit);
            firstBudget = Math.max(200, 990 - firstProbe.toString().getBytes(StandardCharsets.UTF_8).length);
            JSONObject contProbe = new JSONObject()
                    .put("v", 2).put("t", type).put("s", seq).put("c", code)
                    .put("i", 99).put("n", 99).put("p", new JSONArray());
            contBudget = Math.max(200, 990 - contProbe.toString().getBytes(StandardCharsets.UTF_8).length);
        }
        ArrayList<JSONArray> chunks = new ArrayList<>();
        JSONArray chunk = new JSONArray();
        int chunkBytes = 2;
        for (int i = offset; i < points.length(); i++) {
            JSONArray item = points.getJSONArray(i);
            int itemBytes = item.toString().getBytes(StandardCharsets.UTF_8).length + (chunk.length() > 0 ? 1 : 0);
            int budget = chunks.isEmpty() ? firstBudget : contBudget;
            if (chunkBytes + itemBytes > budget && chunk.length() > 0) {
                chunks.add(chunk);
                chunk = new JSONArray();
                chunkBytes = 2;
                itemBytes = item.toString().getBytes(StandardCharsets.UTF_8).length;
            }
            chunk.put(item);
            chunkBytes += itemBytes;
        }
        chunks.add(chunk);
        ArrayList<byte[]> packets = new ArrayList<>();
        for (int i = 0; i < chunks.size(); i++) {
            JSONObject packet = new JSONObject()
                    .put("v", 2).put("t", type).put("s", seq).put("c", code)
                    .put("i", i).put("n", chunks.size()).put("p", chunks.get(i));
            if (!slim || i == 0) {
                packet.put("b", full ? 0 : baseSeq).put("o", offset).put("l", points.length()).put("h", header);
                if (current.has("r")) packet.put("r", current.getDouble("r"));
                if (unit != 1) packet.put("u", unit);
            }
            byte[] bytes = packet.toString().getBytes(StandardCharsets.UTF_8);
            if (bytes.length > 1024) throw new Exception("分时消息超过 1 KB");
            packets.add(bytes);
        }
        return packets;
    }
}
