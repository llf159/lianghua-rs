package com.mingyuan.lianghua.watch;

import android.content.Context;
import android.os.Handler;
import com.huawei.wearengine.HiWear;
import com.huawei.wearengine.device.Device;
import com.huawei.wearengine.p2p.Message;
import com.huawei.wearengine.p2p.P2pClient;
import com.huawei.wearengine.p2p.Receiver;
import com.huawei.wearengine.p2p.SendCallback;
import org.json.JSONArray;
import org.json.JSONObject;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

final class WearBridge {
    private final Context context;
    private final Handler handler;
    private final Consumer<String> status, requestQuote;
    private final P2pClient client;
    private final Runnable requestMarket;
    private final Map<String, JSONObject> bases = new HashMap<>(), offered = new HashMap<>();
    private final Map<String, Long> baseSeq = new HashMap<>(), offeredSeq = new HashMap<>();
    private final ArrayList<byte[]> packets = new ArrayList<>();
    private final ArrayList<String> prefetchQueue = new ArrayList<>();
    private String pending, sendingCode, lastRosterKey;
    private JSONObject pendingMarket;
    private Device device;
    private long generation, lastSeq, rosterSeq, watchRosterSeq, sendingRosterSeq;
    private boolean sending, sendingPrefetch, discovering, closed, includeVolume, includeSlim;
    private final Receiver receiver = new Receiver() {
        @Override
        public void onReceiveMessage(Message message) {
            handler.post(() -> {
                if (closed || message.getType() != Message.MESSAGE_TYPE_DATA) return;
                try {
                    JSONObject packet = new JSONObject(new String(message.getData(), StandardCharsets.UTF_8));
                    if (packet.optInt("v") != 2) return;
                    String type = packet.optString("t");
                    String code = packet.optString("c");
                    if (type.equals("hello") || type.equals("poll")) {
                        boolean wantsVolume = packet.optBoolean("vol");
                        boolean wantsSlim = packet.optInt("opt") >= 1;
                        long reportedRoster = packet.optLong("rs", 0);
                        long reportedQuoteSeq = packet.optLong("qs", 0);
                        boolean coldStart = wantsSlim && type.equals("hello") && reportedRoster == 0;
                        if (wantsVolume != includeVolume || wantsSlim != includeSlim || (!wantsSlim && type.equals("hello")) || coldStart) {
                            bases.clear(); baseSeq.clear(); offered.clear(); offeredSeq.clear();
                        } else if (wantsSlim && !code.isEmpty() && reportedQuoteSeq == 0) {
                            bases.remove(code); baseSeq.remove(code); offered.remove(code); offeredSeq.remove(code);
                        }
                        includeVolume = wantsVolume;
                        includeSlim = wantsSlim;
                        if (wantsSlim) watchRosterSeq = reportedRoster;
                        requestQuote.accept(code);
                    } else if (type.equals("market")) {
                        pending = null;
                        prefetchQueue.clear();
                        requestMarket.run();
                    } else if (type.equals("need")) {
                        bases.remove(code); baseSeq.remove(code); offered.remove(code); offeredSeq.remove(code);
                        publish(code);
                    } else if (type.equals("ack")) {
                        long seq = packet.getLong("s");
                        if (offeredSeq.containsKey(code) && offeredSeq.get(code) == seq) {
                            bases.put(code, offered.get(code));
                            baseSeq.put(code, seq);
                        }
                    }
                } catch (Exception error) {
                    status.accept("手表回执格式无效，下一轮补发");
                }
            });
        }
    };

    WearBridge(Context context, Handler handler, Consumer<String> status, Consumer<String> requestQuote, Runnable requestMarket) {
        this.context = context;
        this.handler = handler;
        this.status = status;
        this.requestQuote = requestQuote;
        this.requestMarket = requestMarket;
        client = HiWear.getP2pClient(context);
        client.setPeerPkgName("com.lmingyuan.stockwatch.wear");
        client.setPeerFingerPrint("com.lmingyuan.stockwatch.wear_BL0WU+fAv/f4Id3bY6O24ropblLsvuZFF5CuSRgqDL3up33ljFGtQqnoAhOmSThalcc9//bo7c5EPEwqn2wLLjM=");
    }

    void connect() {
        if (closed || sending || discovering) return;
        String selected = Store.get(context).preferences.getString("device_uuid", "");
        if (selected.isEmpty()) {
            status.accept("尚未选择手表");
            return;
        }
        if (device != null && device.isConnected() && selected.equals(device.getUuid())) return;
        discovering = true;
        client.unregisterReceiver(receiver);
        HiWear.getDeviceClient(context).getBondedDevices().addOnSuccessListener(devices -> handler.post(() -> {
            discovering = false;
            if (closed) return;
            device = null;
            bases.clear(); baseSeq.clear(); offered.clear(); offeredSeq.clear();
            watchRosterSeq = 0;
            for (Device value : devices) if (selected.equals(value.getUuid()) && value.isConnected()) device = value;
            if (device == null) {
                status.accept("手表未连接，请检查华为运动健康");
                return;
            }
            discovering = true;
            client.registerReceiver(device, receiver)
                    .addOnSuccessListener(value -> handler.post(() -> {
                        discovering = false;
                        status.accept("已连接手表，等待请求");
                        flush();
                    }))
                    .addOnFailureListener(error -> handler.post(() -> {
                        discovering = false;
                        device = null;
                        status.accept("注册手表回执失败：" + error.getMessage());
                    }));
        })).addOnFailureListener(error -> handler.post(() -> {
            discovering = false;
            if (!closed) status.accept("获取手表失败：" + error.getMessage());
        }));
    }

    void publish(String code) {
        if (closed) return;
        pending = code;
        if (sending && (sendingPrefetch || sendingCode == null || !sendingCode.equals(code))) {
            generation++;
            sending = false;
            sendingPrefetch = false;
            sendingCode = null;
        }
        flush();
    }

    void setPrefetch(List<String> codes) {
        if (closed || !includeSlim) return;
        prefetchQueue.clear();
        prefetchQueue.addAll(codes);
        flush();
    }

    void publishMarket(JSONObject snapshot) {
        if (closed) return;
        pendingMarket = snapshot;
        if (sending) {
            generation++;
            sending = false;
            sendingPrefetch = false;
            sendingCode = null;
        }
        flush();
    }

    private long nextSeq() {
        return lastSeq = Math.max(lastSeq + 1, System.currentTimeMillis());
    }

    private void enqueueQuotePackets(Store store, String code, long seq) throws Exception {
        JSONObject snapshot = store.snapshot(code);
        if (snapshot == null) return;
        JSONObject current = Wire.compact(snapshot, includeVolume, includeSlim);
        JSONObject base = bases.get(code);
        boolean unacked = offeredSeq.getOrDefault(code, 0L) > baseSeq.getOrDefault(code, 0L);
        boolean full = unacked || base == null;
        if ((!unacked || seq - offeredSeq.get(code) >= 10000)
                && (full || !current.toString().equals(base.toString()))) {
            packets.addAll(Wire.encode(current, base, seq, baseSeq.getOrDefault(code, 0L), full, includeSlim));
            offered.put(code, current);
            offeredSeq.put(code, seq);
        }
    }

    private void flush() {
        if (closed || sending || discovering) return;
        if (pending == null && pendingMarket == null && prefetchQueue.isEmpty()) return;
        Store store = Store.get(context);
        if (device == null || !device.isConnected()
                || !device.getUuid().equals(store.preferences.getString("device_uuid", ""))) {
            connect();
            return;
        }
        try {
            packets.clear();
            sendingRosterSeq = 0;
            sendingPrefetch = false;
            sendingCode = null;
            if (pendingMarket != null) {
                JSONObject snapshot = pendingMarket;
                pendingMarket = null;
                byte[] payload = new JSONObject().put("v", 2).put("t", "market").put("s", nextSeq())
                        .put("p", snapshot.getJSONArray("p")).put("m", snapshot.getJSONArray("m")).put("a", snapshot.getJSONArray("a"))
                        .put("d", snapshot.getString("d")).toString().getBytes(StandardCharsets.UTF_8);
                packets.add(payload);
                sending = true;
                sendNext(0, ++generation);
                return;
            }
            if (pending != null) {
                String code = pending;
                pending = null;
                long seq = nextSeq();
                JSONArray roster = store.codes(true);
                boolean reverse = store.preferences.getBoolean("reverse_crown", false);
                boolean selectedCode = false;
                for (int index = 0; index < roster.length(); index++) {
                    if (code.equals(roster.getString(index))) selectedCode = true;
                }
                for (String known : new ArrayList<>(offered.keySet())) {
                    boolean retained = false;
                    for (int j = 0; j < roster.length(); j++) if (roster.getString(j).equals(known)) retained = true;
                    if (!retained) {
                        offered.remove(known); offeredSeq.remove(known); bases.remove(known); baseSeq.remove(known);
                    }
                }
                Map<String, String> names = new HashMap<>();
                JSONArray rows = store.rows();
                for (int index = 0; index < rows.length(); index++) {
                    JSONObject row = rows.getJSONObject(index);
                    names.put(row.getString("tsCode"), row.optString("name").trim());
                }
                StringBuilder rosterSig = new StringBuilder().append(reverse).append('|');
                ArrayList<String> resolvedNames = new ArrayList<>(roster.length());
                for (int index = 0; index < roster.length(); index++) {
                    String stockCode = roster.getString(index);
                    String name = names.get(stockCode);
                    if (name == null || name.isEmpty()) {
                        JSONObject cached = store.snapshot(stockCode);
                        name = cached == null ? stockCode : cached.optString("name", stockCode);
                    }
                    resolvedNames.add(name);
                    rosterSig.append(stockCode).append('=').append(name).append(',');
                }
                String key = rosterSig.toString();
                if (!key.equals(lastRosterKey)) {
                    lastRosterKey = key;
                    rosterSeq = seq;
                }
                if (!includeSlim || watchRosterSeq != rosterSeq) {
                    ArrayList<JSONArray> codeParts = new ArrayList<>(), nameParts = new ArrayList<>();
                    JSONArray codes = new JSONArray(), labels = new JSONArray();
                    int partBytes = 0;
                    for (int index = 0; index < roster.length(); index++) {
                        String stockCode = roster.getString(index);
                        String name = resolvedNames.get(index);
                        int bytes = JSONObject.quote(name).getBytes(StandardCharsets.UTF_8).length;
                        if (bytes > 800) {
                            name = stockCode;
                            bytes = 11;
                        }
                        bytes += 13;
                        if (partBytes + bytes > 900) {
                            codeParts.add(codes); nameParts.add(labels);
                            codes = new JSONArray(); labels = new JSONArray(); partBytes = 0;
                        }
                        codes.put(stockCode); labels.put(name); partBytes += bytes;
                    }
                    codeParts.add(codes); nameParts.add(labels);
                    for (int index = 0; index < codeParts.size(); index++) {
                        packets.add(new JSONObject().put("v", 2).put("t", "r").put("s", rosterSeq)
                                .put("i", index).put("n", codeParts.size()).put("rev", reverse)
                                .put("p", codeParts.get(index)).put("m", nameParts.get(index))
                                .toString().getBytes(StandardCharsets.UTF_8));
                    }
                    sendingRosterSeq = rosterSeq;
                }
                if (selectedCode) {
                    enqueueQuotePackets(store, code, seq);
                    sendingCode = code;
                }
                if (!packets.isEmpty()) {
                    sending = true;
                    sendNext(0, ++generation);
                    return;
                }
            }
            if (includeSlim && !prefetchQueue.isEmpty()) {
                while (!prefetchQueue.isEmpty()) {
                    String nextCode = prefetchQueue.remove(0);
                    enqueueQuotePackets(store, nextCode, nextSeq());
                    if (!packets.isEmpty()) {
                        sending = true;
                        sendingPrefetch = true;
                        sendingCode = nextCode;
                        sendNext(0, ++generation);
                        return;
                    }
                }
            }
        } catch (Exception error) {
            status.accept("打包行情失败：" + error.getMessage());
        }
    }

    private void sendNext(int index, long token) {
        if (closed || token != generation) return;
        if (index >= packets.size()) {
            if (sendingRosterSeq > 0) watchRosterSeq = sendingRosterSeq;
            sending = false;
            sendingPrefetch = false;
            sendingCode = null;
            sendingRosterSeq = 0;
            flush();
            return;
        }
        Runnable timeout = () -> {
            if (token == generation) {
                generation++;
                sending = false;
                sendingPrefetch = false;
                sendingCode = null;
                device = null;
                status.accept("手表通信超时，请打开腕上行情");
            }
        };
        handler.postDelayed(timeout, 8000);
        client.send(device, new Message.Builder().setPayload(packets.get(index)).build(), new SendCallback() {
            @Override
            public void onSendResult(int result) {
                handler.post(() -> {
                    if (token != generation) return;
                    handler.removeCallbacks(timeout);
                    if (result == 207) sendNext(index + 1, token);
                    else {
                        generation++;
                        sending = false;
                        sendingPrefetch = false;
                        sendingCode = null;
                        device = null;
                        status.accept("手表发送失败（" + result + "），请打开手表应用");
                    }
                });
            }

            @Override
            public void onSendProgress(long progress) {
            }
        }).addOnFailureListener(error -> handler.post(() -> {
            if (token != generation) return;
            handler.removeCallbacks(timeout);
            generation++;
            sending = false;
            sendingPrefetch = false;
            sendingCode = null;
            device = null;
            status.accept("手表发送失败：" + error.getMessage());
        }));
    }

    void close() {
        closed = true;
        generation++;
        client.unregisterReceiver(receiver);
        pending = null;
        pendingMarket = null;
        prefetchQueue.clear();
        packets.clear();
    }
}
