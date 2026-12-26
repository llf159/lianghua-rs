use serde_json::{json, Value};

#[cfg(target_os = "android")]
use crate::watch_market;

#[cfg(target_os = "android")]
use std::{
    panic::{catch_unwind, AssertUnwindSafe},
    sync::OnceLock,
    time::Duration,
};

#[cfg(target_os = "android")]
fn normalize_code(raw: &str) -> Result<String, String> {
    let code = raw.trim().to_ascii_uppercase();
    let (digits, exchange) = code.split_once('.').ok_or("股票代码格式无效")?;
    if digits.len() != 6
        || !digits.bytes().all(|b| b.is_ascii_digit())
        || !["SH", "SZ", "BJ"].contains(&exchange)
    {
        return Err("股票代码格式无效".into());
    }
    Ok(code)
}

#[cfg(target_os = "android")]
fn dispatch_watch_native(request: Value) -> Result<Value, String> {
    static HTTP: OnceLock<reqwest::blocking::Client> = OnceLock::new();
    if HTTP.get().is_none() {
        let client = reqwest::blocking::Client::builder()
            .connect_timeout(Duration::from_secs(3))
            .timeout(Duration::from_secs(5))
            .build()
            .map_err(|e| e.to_string())?;
        let _ = HTTP.set(client);
    }
    let http = HTTP.get().ok_or("网络模块初始化失败")?;

    match request["op"].as_str().unwrap_or("") {
        "poll" => {
            let code = normalize_code(request["code"].as_str().ok_or("缺少股票代码")?)?;
            Ok(json!(watch_market::snapshot(
                http,
                &code,
                &request["baseline"]
            )?))
        }
        "market" => {
            static MARKET_HTTP: OnceLock<reqwest::blocking::Client> = OnceLock::new();
            if MARKET_HTTP.get().is_none() {
                let client = reqwest::blocking::Client::builder()
                    .local_address(std::net::IpAddr::V4(std::net::Ipv4Addr::UNSPECIFIED))
                    .connect_timeout(Duration::from_secs(3))
                    .timeout(Duration::from_secs(5))
                    .build()
                    .map_err(|e| e.to_string())?;
                let _ = MARKET_HTTP.set(client);
            }
            watch_market::overview(
                MARKET_HTTP.get().ok_or("市场网络模块初始化失败")?,
                &request["indices"],
            )
        }
        _ => Err("未知手表行情操作".into()),
    }
}

#[cfg(target_os = "android")]
#[no_mangle]
pub extern "system" fn Java_com_mingyuan_lianghua_watch_WatchNative_request(
    mut env: jni::JNIEnv,
    _class: jni::objects::JClass,
    input: jni::objects::JString,
) -> jni::sys::jstring {
    let response = catch_unwind(AssertUnwindSafe(|| -> Result<Value, String> {
        let input: String = env.get_string(&input).map_err(|e| e.to_string())?.into();
        let req: Value = serde_json::from_str(&input).map_err(|e| e.to_string())?;
        dispatch_watch_native(req)
    }));
    let output = match response {
        Ok(Ok(data)) => json!({ "data": data }),
        Ok(Err(error)) => json!({ "error": error }),
        Err(_) => json!({ "error": "手表行情模块异常" }),
    };
    env.new_string(output.to_string())
        .map(|s| s.into_raw())
        .unwrap_or(std::ptr::null_mut())
}

#[tauri::command]
pub async fn watch_command(payload: Value) -> Result<Value, String> {
    #[cfg(target_os = "android")]
    {
        tokio::task::spawn_blocking(move || {
            let raw = crate::warehouse::call_android_activity_json(
                "handleWatchCommand",
                &payload.to_string(),
            )?;
            let parsed: Value = serde_json::from_str(&raw).map_err(|e| e.to_string())?;
            if let Some(err) = parsed.get("error").and_then(|v| v.as_str()) {
                return Err(err.to_string());
            }
            Ok(parsed)
        })
        .await
        .map_err(|e| e.to_string())?
    }

    #[cfg(not(target_os = "android"))]
    {
        let _ = payload;
        Ok(json!({
            "supported": false,
            "syncEnabled": false,
            "running": false,
            "status": "手表同步通道仅在 Android 客户端运行",
            "deviceUuid": "",
            "deviceName": "",
            "reverseCrown": false,
            "batteryExempt": false,
            "marketIndices": [0, 1, 2, 3],
            "marketIndexCandidates": [
                {"index": 0, "code": "1.000001", "name": "上证指数"},
                {"index": 1, "code": "0.399001", "name": "深证成指"},
                {"index": 2, "code": "0.399006", "name": "创业板指"},
                {"index": 3, "code": "0.899050", "name": "北证50"},
                {"index": 4, "code": "1.000300", "name": "沪深300"},
                {"index": 5, "code": "1.000905", "name": "中证500"},
                {"index": 6, "code": "1.000852", "name": "中证1000"},
                {"index": 7, "code": "1.000688", "name": "科创50"},
                {"index": 8, "code": "1.000016", "name": "上证50"},
                {"index": 9, "code": "0.399005", "name": "中小100"}
            ],
            "rows": []
        }))
    }
}
