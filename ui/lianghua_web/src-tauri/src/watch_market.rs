use chrono::{DateTime, FixedOffset, NaiveDate, Utc};
use lianghua_provider::crawler::{
    intraday::{
        fetch_eastmoney_intraday_text, fetch_tencent_intraday_text,
        normalize_eastmoney_intraday_text, parse_tencent_intraday_text,
    },
    volume_ratio::{intraday_trading_minutes, volume_ratio_request, IntradayVolumeSource},
};
use reqwest::blocking::Client;
use serde::Serialize;
use serde_json::{json, Value};
use std::{
    collections::HashMap,
    sync::{Mutex, OnceLock},
    time::{Duration, Instant},
};

#[derive(Clone, Copy, Eq, Hash, PartialEq)]
enum Source {
    Tencent,
    Eastmoney,
    Shanghai,
    Shenzhen,
}

impl Source {
    fn name(self) -> &'static str {
        match self {
            Self::Tencent => "腾讯",
            Self::Eastmoney => "东财",
            Self::Shanghai => "上交所",
            Self::Shenzhen => "深交所",
        }
    }

    fn fetch(self, http: &Client, code: &str) -> Result<Snapshot, String> {
        if matches!(self, Self::Tencent | Self::Eastmoney) {
            let data = match self {
                Self::Tencent => {
                    let raw = fetch_tencent_intraday_text(http, code)?;
                    parse_tencent_intraday_text(&raw, code).map_err(|error| {
                        // 腾讯业务失败时 data 可为 null，量化解析器会先报格式错。
                        if !error.contains("code=501,")
                            && serde_json::from_str::<Value>(&raw).is_ok_and(|response| {
                                response["code"].as_i64() == Some(501)
                                    || response["code"].as_str() == Some("501")
                            })
                        {
                            "腾讯分时接口返回 code=501, 服务不可用".into()
                        } else {
                            error
                        }
                    })?
                }
                _ => {
                    let raw = fetch_eastmoney_intraday_text(http, code)?;
                    let normalized = normalize_eastmoney_intraday_text(&raw, code)?;
                    let mut data = parse_tencent_intraday_text(&normalized, code)?;
                    let response: Value =
                        serde_json::from_str(&raw).map_err(|error| error.to_string())?;
                    if let Some(summary) = &mut data.summary {
                        summary.refreshed_at = response["data"]["time"]
                            .as_i64()
                            .and_then(|seconds| DateTime::from_timestamp(seconds, 0))
                            .map(|time| {
                                time.with_timezone(&FixedOffset::east_opt(8 * 3600).unwrap())
                                    .format("%Y%m%d %H:%M:%S")
                                    .to_string()
                            });
                    }
                    data
                }
            };
            let summary = data.summary.ok_or("缺少报价摘要")?;
            let volume_to_hands = data
                .points
                .iter()
                .find_map(|p| {
                    if p.cumulative_vol > 0.0 && p.price > 0.0 && p.cumulative_amount > 0.0 {
                        let ratio = p.cumulative_amount / (p.price * p.cumulative_vol);
                        Some(if (ratio - 1.0).abs() < (ratio - 100.0).abs() {
                            0.01
                        } else {
                            1.0
                        })
                    } else {
                        None
                    }
                })
                .unwrap_or(if code.starts_with("688") { 0.01 } else { 1.0 });
            return Ok(Snapshot {
                ts_code: code.into(),
                name: summary.name,
                date: data.trade_date,
                time: summary.refreshed_at.unwrap_or_default(),
                price: summary.latest_price,
                pre_close: summary.pre_close,
                high: summary.high,
                low: summary.low,
                points: data
                    .points
                    .into_iter()
                    .map(|p| (p.time, p.price, p.average_price, Some(p.vol)))
                    .collect(),
                volume_to_hands,
                vr_base: None,
                volume_ratio: None,
            });
        }

        let shanghai = self == Self::Shanghai;
        let source = if shanghai {
            IntradayVolumeSource::Sse
        } else {
            IntradayVolumeSource::Szse
        };
        let response = volume_ratio_request(source, code)?
            .http(http)?
            .header("User-Agent", "Mozilla/5.0")
            .send()
            .and_then(|response| response.error_for_status())
            .and_then(|response| response.json::<Value>())
            .map_err(|error| {
                if let Some(status) = error.status() {
                    format!("HTTP状态={}", status.as_u16())
                } else if error.is_timeout() || error.is_connect() {
                    format!("连接失败: {}", error.without_url())
                } else {
                    error.without_url().to_string()
                }
            })?;
        let (data, rows, date, time, close, high, low) = if shanghai {
            let date = response["date"].as_u64().ok_or("缺少交易日期")?.to_string();
            let time = response["time"].as_u64().map(|time| {
                format!(
                    "{date} {:02}:{:02}:{:02}",
                    time / 10000,
                    time / 100 % 100,
                    time % 100
                )
            });
            (
                &response,
                &response["line"],
                date,
                time,
                "prev_close",
                "highest",
                "lowest",
            )
        } else {
            if response["code"].as_str() != Some("0") {
                return Err("分时状态无效".into());
            }
            let data = &response["data"];
            let (date, _) = response["datetime"]
                .as_str()
                .and_then(|value| value.split_once(' '))
                .ok_or("缺少交易日期")?;
            let date = date.replace('-', "");
            let time = data["marketTime"]
                .as_str()
                .map(|value| value.replacen('-', "", 2));
            (data, &data["picupdata"], date, time, "close", "high", "low")
        };
        if data["code"].as_str() != code.get(..6) {
            return Err("分时标的不匹配".into());
        }
        let mut points = Vec::new();
        for row in rows.as_array().ok_or("缺少分时点")? {
            let time = if shanghai {
                let time = row[0]
                    .as_u64()
                    .filter(|t| *t <= 235959 && *t % 100 == 0)
                    .ok_or("分时时间无效")?;
                format!("{:02}:{:02}", time / 10000, time / 100 % 100)
            } else {
                row[0].as_str().ok_or("分时时间无效")?.to_string()
            };
            if intraday_trading_minutes(&time).is_some() {
                points.push((
                    time,
                    price(&row[1]).ok_or("分时价格无效")?,
                    price(&row[if shanghai { 3 } else { 2 }]),
                    {
                        let value = &row[if shanghai { 2 } else { 5 }];
                        value
                            .as_f64()
                            .or_else(|| value.as_str()?.parse().ok())
                            .filter(|volume| volume.is_finite() && *volume >= 0.0)
                    },
                ));
            }
        }
        let latest = points.last().ok_or("缺少有效交易时段数据")?.1;
        Ok(Snapshot {
            ts_code: code.into(),
            name: data["name"].as_str().unwrap_or_default().into(),
            date,
            time: time.unwrap_or_default(),
            price: if shanghai {
                latest
            } else {
                price(&data["now"]).unwrap_or(latest)
            },
            pre_close: price(&data[close]).ok_or("缺少涨跌幅基准")?,
            high: price(&data[high]).ok_or("缺少最高价")?,
            low: price(&data[low]).ok_or("缺少最低价")?,
            points,
            volume_to_hands: if shanghai { 0.01 } else { 1.0 },
            vr_base: None,
            volume_ratio: None,
        })
    }
}

fn price(value: &Value) -> Option<f64> {
    value
        .as_f64()
        .or_else(|| value.as_str()?.parse().ok())
        .filter(|p| p.is_finite() && *p > 0.0)
}

#[derive(Serialize)]
pub(super) struct Snapshot {
    ts_code: String,
    name: String,
    date: String,
    time: String,
    price: f64,
    pre_close: f64,
    high: f64,
    low: f64,
    points: Vec<(String, f64, Option<f64>, Option<f64>)>,
    #[serde(skip_serializing)]
    volume_to_hands: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    vr_base: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    volume_ratio: Option<f64>,
}

fn fetch_avg_daily_hands(http: &Client, code: &str, trade_date: &str) -> Option<f64> {
    let symbol = format!("{}{}", code[7..].to_ascii_lowercase(), &code[..6]);
    let star = code.starts_with("688");
    // 优先腾讯日K（含 qt 兜底），速度快且覆盖沪深京。
    if let Ok(response) = http
        .get("https://web.ifzq.gtimg.cn/appstock/app/fqkline/get")
        .query(&[("param", format!("{symbol},day,,,6,qfq"))])
        .header("Referer", "https://gu.qq.com/")
        .header("User-Agent", "Mozilla/5.0")
        .send()
        .and_then(|r| r.error_for_status())
        .and_then(|r| r.json::<Value>())
    {
        let entry = &response["data"][&symbol];
        let bars = entry["qfqday"]
            .as_array()
            .or_else(|| entry["day"].as_array());
        if let Some(bars) = bars {
            let mut vols = Vec::new();
            for bar in bars {
                let Some(date) = bar[0].as_str().map(|d| d.replace('-', "")) else {
                    continue;
                };
                if date.as_str() < trade_date {
                    if let Some(vol) = bar[5]
                        .as_f64()
                        .or_else(|| bar[5].as_str()?.parse().ok())
                        .filter(|v| v.is_finite() && *v > 0.0)
                    {
                        vols.push(if star { vol * 0.01 } else { vol });
                    }
                }
            }
            if !vols.is_empty() {
                let tail = &vols[vols.len().saturating_sub(5)..];
                let avg = tail.iter().sum::<f64>() / tail.len() as f64;
                if avg.is_finite() && avg > 0.0 {
                    return Some(avg);
                }
            }
        }
        // 北交所等日K不足时，用同响应 qt[49] 量比反推五日日均手数。
        if let Some(qt) = entry["qt"][&symbol].as_array() {
            let vr = qt.get(49).and_then(|v| v.as_str()?.parse::<f64>().ok());
            let vol = qt.get(36).and_then(|v| v.as_str()?.parse::<f64>().ok());
            let dt = qt.get(30).and_then(|v| v.as_str());
            if let (Some(vr), Some(vol), Some(dt)) = (vr, vol, dt) {
                if vr > 0.0 && vol > 0.0 && dt.len() >= 14 {
                    let mins = intraday_trading_minutes(&dt[8..14]).unwrap_or(240.0);
                    let hands = if star { vol * 0.01 } else { vol };
                    let avg = hands / (vr * mins / 240.0);
                    if avg.is_finite() && avg > 0.0 {
                        return Some(avg);
                    }
                }
            }
        }
    }
    // 兜底：东财日K（单位恒为手）。
    let secid = format!(
        "{}.{}",
        if code.ends_with(".SH") { "1" } else { "0" },
        &code[..6]
    );
    let response = http
        .get("https://push2his.eastmoney.com/api/qt/stock/kline/get")
        .query(&[
            ("secid", secid.as_str()),
            ("fields1", "f1"),
            ("fields2", "f51,f56"),
            ("klt", "101"),
            ("fqt", "0"),
            ("end", "20500101"),
            ("lmt", "6"),
        ])
        .header("Referer", "https://quote.eastmoney.com/")
        .header("User-Agent", "Mozilla/5.0")
        .send()
        .and_then(|r| r.error_for_status())
        .and_then(|r| r.json::<Value>())
        .ok()?;
    let mut vols = Vec::new();
    for line in response["data"]["klines"].as_array()? {
        let Some((date, vol)) = line.as_str().and_then(|s| s.split_once(',')) else {
            continue;
        };
        if date.replace('-', "").as_str() < trade_date {
            if let Ok(vol) = vol.parse::<f64>() {
                if vol.is_finite() && vol > 0.0 {
                    vols.push(vol);
                }
            }
        }
    }
    if vols.is_empty() {
        return None;
    }
    let tail = &vols[vols.len().saturating_sub(5)..];
    let avg = tail.iter().sum::<f64>() / tail.len() as f64;
    (avg.is_finite() && avg > 0.0).then_some(avg)
}

fn cached_avg_daily_hands(http: &Client, code: &str, trade_date: &str) -> Option<f64> {
    type Cache = HashMap<(String, String), (Option<Instant>, Option<f64>)>;
    static AVG_VOL: OnceLock<Mutex<Cache>> = OnceLock::new();
    let cache = AVG_VOL.get_or_init(|| Mutex::new(HashMap::new()));
    let key = (code.to_owned(), trade_date.to_owned());
    {
        let state = cache.lock().unwrap();
        if let Some((retry_at, value)) = state.get(&key) {
            if value.is_some() || retry_at.is_some_and(|t| t > Instant::now()) {
                return *value;
            }
        }
    }
    let fetched = fetch_avg_daily_hands(http, code, trade_date);
    let mut state = cache.lock().unwrap();
    state.insert(
        key,
        (
            if fetched.is_none() {
                Some(Instant::now() + Duration::from_secs(60))
            } else {
                None
            },
            fetched,
        ),
    );
    fetched
}

fn attach_volume_ratio(http: &Client, quote: &mut Snapshot) {
    let Some(avg_hands) = cached_avg_daily_hands(http, &quote.ts_code, &quote.date) else {
        return;
    };
    let vr_base = avg_hands / quote.volume_to_hands;
    if !vr_base.is_finite() || vr_base <= 0.0 {
        return;
    }
    quote.vr_base = Some((vr_base * 100.0).round() / 100.0);
    let mut cumulative = 0.0;
    let mut last_vr = None;
    for (time, _, _, vol) in &quote.points {
        if let Some(v) = vol {
            cumulative += *v;
        }
        if let Some(mins) = intraday_trading_minutes(time) {
            let vr = cumulative / (vr_base * mins / 240.0);
            if vr.is_finite() && vr >= 0.0 {
                last_vr = Some((vr * 100.0).round() / 100.0);
            }
        }
    }
    quote.volume_ratio = last_vr;
}

pub(super) fn snapshot(http: &Client, code: &str, baseline: &Value) -> Result<Snapshot, String> {
    type Cooldowns = HashMap<(Source, String), (Instant, String)>;
    static COOLDOWNS: OnceLock<Mutex<Cooldowns>> = OnceLock::new();
    let cooldowns = COOLDOWNS.get_or_init(|| Mutex::new(HashMap::new()));
    let mut sources = vec![Source::Tencent, Source::Eastmoney];
    match &code[7..] {
        "SH" => sources.push(Source::Shanghai),
        "SZ" => sources.push(Source::Shenzhen),
        _ => {}
    }
    let start = code[..6].parse::<usize>().unwrap_or_default() % sources.len();
    sources.rotate_left(start);
    let hint_date = baseline[0]
        .as_str()
        .filter(|d| d.len() == 8 && d.bytes().all(|b| b.is_ascii_digit()))
        .map(str::to_owned)
        .unwrap_or_else(|| {
            Utc::now()
                .with_timezone(&FixedOffset::east_opt(8 * 3600).unwrap())
                .format("%Y%m%d")
                .to_string()
        });
    let quote = std::thread::scope(|scope| {
        let vr_warm = scope.spawn(|| cached_avg_daily_hands(http, code, &hint_date));
        let mut failures = Vec::new();
        for source in sources {
            let global = (source, String::new());
            let stock = (source, code.to_owned());
            {
                let mut state = cooldowns.lock().unwrap();
                state.retain(|_, (until, _)| *until > Instant::now());
                if let Some((_, error)) = state.get(&global).or_else(|| state.get(&stock)) {
                    failures.push(format!("{}退避中（{error}）", source.name()));
                    continue;
                }
            }
            let result = source.fetch(http, code).and_then(|mut quote| {
                NaiveDate::parse_from_str(&quote.date, "%Y%m%d").map_err(|_| "交易日期无效")?;
                if [quote.price, quote.pre_close, quote.high, quote.low]
                    .iter()
                    .any(|p| !p.is_finite() || *p <= 0.0)
                    || quote.high < quote.low
                {
                    return Err("报价摘要无效".into());
                }
                quote
                    .points
                    .retain(|(time, _, _, _)| intraday_trading_minutes(time).is_some());
                let mut previous = "";
                for (time, price, average, _) in &mut quote.points {
                    if time.as_str() <= previous || !price.is_finite() || *price <= 0.0 {
                        return Err("分时点无效或时间乱序".into());
                    }
                    if average.is_some_and(|avg| !avg.is_finite() || avg <= 0.0) {
                        *average = None;
                    }
                    previous = time;
                }
                if previous.is_empty() {
                    return Err("缺少有效交易时段数据".into());
                }
                if (quote.date.as_str(), previous)
                    < (
                        baseline[0].as_str().unwrap_or(""),
                        baseline[1]
                            .as_str()
                            .filter(|time| intraday_trading_minutes(time).is_some())
                            .unwrap_or(""),
                    )
                {
                    return Err("分时早于本地缓存".into());
                }
                if !quote.time.starts_with(&quote.date) {
                    quote.time = format!("{} {previous}:00", quote.date);
                }
                Ok(quote)
            });
            match result {
                Ok(mut quote) => {
                    let _ = vr_warm.join();
                    attach_volume_ratio(http, &mut quote);
                    return Ok(quote);
                }
                Err(error) => {
                    let upstream = error.contains("code=501,")
                        || error.contains("HTTP状态=429")
                        || error.contains("HTTP状态=5")
                        || error.contains("连接失败")
                        || error.contains("请求超时");
                    cooldowns.lock().unwrap().insert(
                        if upstream { global } else { stock },
                        (
                            Instant::now() + Duration::from_secs(if upstream { 60 } else { 15 }),
                            error.clone(),
                        ),
                    );
                    failures.push(format!("{}：{error}", source.name()));
                }
            }
        }
        Err(failures.join("；"))
    });
    quote
}

pub(super) fn overview(http: &Client, indices: &Value) -> Result<Value, String> {
    let indices: Vec<&str> = if indices.is_null() {
        vec!["1.000001", "0.399001", "0.399006", "0.899050"]
    } else {
        indices
            .as_array()
            .filter(|rows| !rows.is_empty() && rows.len() <= 16)
            .ok_or("指数列表无效")?
            .iter()
            .map(|code| {
                code.as_str()
                    .filter(|code| {
                        code.len() == 8
                            && (code.starts_with("0.") || code.starts_with("1."))
                            && code[2..].bytes().all(|value| value.is_ascii_digit())
                    })
                    .ok_or("指数代码无效")
            })
            .collect::<Result<_, _>>()?
    };
    let mut secids = vec!["1.000001", "0.399001", "0.899050"];
    for code in &indices {
        if !secids.contains(code) {
            secids.push(code);
        }
    }
    let secids = secids.join(",");
    let mut last_error = String::new();
    for host in ["push2.eastmoney.com", "push2delay.eastmoney.com"] {
        let result = (|| -> Result<Value, String> {
            let response: Value = http
                .get(format!("https://{host}/api/qt/ulist.np/get"))
                .query(&[
                    ("secids", secids.as_str()),
                    ("fields", "f12,f2,f3,f104,f105,f106,f124"),
                    ("fltt", "2"),
                ])
                .header("Referer", "https://quote.eastmoney.com/")
                .header("User-Agent", "Mozilla/5.0")
                .send()
                .and_then(|response| response.error_for_status())
                .and_then(|response| response.json())
                .map_err(|error| format!("{host}：{:?}", error.without_url()))?;
            let rows = response["data"]["diff"].as_array().ok_or("缺少市场行情")?;
            let mut points = Vec::new();
            let mut breadth = [0_u64; 3];
            let mut timestamp = 0;
            for code in &indices {
                let row = rows
                    .iter()
                    .find(|row| row["f12"] == code[2..])
                    .ok_or("缺少指数行情")?;
                points.push([
                    price(&row["f2"]).ok_or("指数点位无效")?,
                    row["f3"]
                        .as_f64()
                        .filter(|value| value.is_finite())
                        .ok_or("指数涨跌幅无效")?,
                ]);
                timestamp = timestamp.max(row["f124"].as_i64().unwrap_or_default());
            }
            // 家数始终按沪深京累计，不随显示的指数改变。
            for code in ["000001", "399001", "899050"] {
                let row = rows
                    .iter()
                    .find(|row| row["f12"] == code)
                    .ok_or("缺少市场家数")?;
                for (count, field) in breadth.iter_mut().zip(["f104", "f106", "f105"]) {
                    *count += row[field]
                        .as_u64()
                        .filter(|value| *value <= 10000)
                        .ok_or("市场涨跌家数无效")?;
                }
            }
            let time = DateTime::from_timestamp(timestamp, 0)
                .filter(|_| timestamp > 0)
                .ok_or("市场更新时间无效")?
                .with_timezone(&FixedOffset::east_opt(8 * 3600).unwrap());
            Ok(json!({"p": points, "a": breadth, "d": time.format("%m-%d %H:%M").to_string()}))
        })();
        match result {
            Ok(snapshot) => return Ok(snapshot),
            Err(error) => last_error = error,
        }
    }
    Err(last_error)
}
