use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    sync::{Arc, Condvar, Mutex},
    thread,
    time::{Duration, Instant},
};

use reqwest::{blocking::Client, header};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{
    intraday::{
        format_intraday_http_error, format_intraday_request_error, infer_shares_per_volume_unit,
        normalize_trade_date, parse_non_negative_f64,
    },
    ts_code_to_tencent_code,
    volume_ratio::{fetch_tonghuashun_intraday, intraday_trading_minutes},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FiveDayIntradaySource {
    Eastmoney,
    Tencent,
    Sina,
    Wscn,
    Tonghuashun,
}

impl FiveDayIntradaySource {
    pub fn label(self) -> &'static str {
        match self {
            Self::Eastmoney => "东方财富五日分时",
            Self::Tencent => "腾讯五日分时",
            Self::Sina => "新浪五日分钟",
            Self::Wscn => "华尔街见闻五日分钟",
            Self::Tonghuashun => "同花顺五日分时",
        }
    }

    pub fn supports(self, ts_code: &str) -> bool {
        let Some((_, exchange)) = ts_code.trim().split_once('.') else {
            return false;
        };
        match self {
            Self::Eastmoney | Self::Tencent | Self::Sina | Self::Tonghuashun => {
                matches!(exchange.to_ascii_uppercase().as_str(), "SH" | "SZ" | "BJ")
            }
            Self::Wscn => matches!(exchange.to_ascii_uppercase().as_str(), "SH" | "SZ"),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FiveDayMinuteBar {
    /// 交易分钟，格式 `HHMM`（如 `0930`..`1500`）
    pub minute: String,
    /// 该分钟收盘/分时价格
    pub price: f64,
    pub open: Option<f64>,
    pub high: Option<f64>,
    pub low: Option<f64>,
    /// 单分钟成交量（股）
    pub vol_shares: f64,
    /// 单分钟成交额（元）
    pub amount: Option<f64>,
    /// 分时均价（东财/同花顺提供）
    pub avg_price: Option<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FiveDayIntradayDay {
    /// 交易日期，格式 `YYYYMMDD`
    pub trade_date: String,
    pub pre_close: Option<f64>,
    pub bars: Vec<FiveDayMinuteBar>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FiveDayIntradayData {
    pub source: FiveDayIntradaySource,
    pub ts_code: String,
    /// 按 `trade_date` 升序排列的最近至多 5 个交易日
    pub days: Vec<FiveDayIntradayDay>,
}

#[derive(Debug, Clone)]
pub struct FiveDayBatchConfig {
    /// 参与分流并发的数据源列表，默认全 OHLC 源 `[Wscn, Sina, Eastmoney]`
    pub sources: Vec<FiveDayIntradaySource>,
    /// 每个数据源启动的工作线程数
    pub workers_per_source: usize,
    /// 同源相邻两次请求的最小启动间隔
    pub min_interval: Duration,
    /// 触发 403/429/5xx 限流时的单源独立冷却时间
    pub cooldown_on_throttle: Duration,
    /// 请求超时时间
    pub timeout: Duration,
    /// 本轮目标拉取的最近交易日数（日更传 1，短断 2..=5，长断可放大到 40）
    pub fetch_days: usize,
    /// 按单只股票覆盖拉取天数（用于精准补齐局部失败或落后标的，未命中时回退 `fetch_days`）
    pub per_stock_fetch_days: Option<HashMap<String, usize>>,
    /// 仅启用 `Tonghuashun` 源时需要传入最近交易日列表（`YYYYMMDD`）
    pub trade_dates: Option<Vec<String>>,
}

impl Default for FiveDayBatchConfig {
    fn default() -> Self {
        Self {
            sources: vec![
                FiveDayIntradaySource::Wscn,
                FiveDayIntradaySource::Sina,
                FiveDayIntradaySource::Eastmoney,
            ],
            workers_per_source: 4,
            min_interval: Duration::from_millis(60),
            cooldown_on_throttle: Duration::from_secs(20),
            timeout: Duration::from_secs(10),
            fetch_days: 5,
            per_stock_fetch_days: None,
            trade_dates: None,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct FiveDaySourceStatus {
    pub source: &'static str,
    pub state: &'static str,
    pub succeeded: usize,
    pub errors: usize,
}

impl FiveDayIntradaySource {
    pub fn key(self) -> &'static str {
        match self {
            Self::Eastmoney => "eastmoney",
            Self::Tencent => "tencent",
            Self::Sina => "sina",
            Self::Wscn => "wscn",
            Self::Tonghuashun => "tonghuashun",
        }
    }
}

#[derive(Debug, Default, Clone, Serialize)]
pub struct FiveDayBatchSummary {
    pub total: usize,
    pub succeeded: usize,
    pub failed: usize,
    pub succeeded_by_source: HashMap<FiveDayIntradaySource, usize>,
    pub errors_by_source: HashMap<FiveDayIntradaySource, usize>,
}

fn eastmoney_secid(ts_code: &str) -> Result<String, String> {
    let (code, exchange) = ts_code
        .trim()
        .split_once('.')
        .ok_or_else(|| format!("股票代码格式错误: {ts_code}"))?;
    if code.len() != 6 || !code.bytes().all(|b| b.is_ascii_digit()) {
        return Err(format!("股票代码格式错误: {ts_code}"));
    }
    match exchange.to_ascii_uppercase().as_str() {
        "SH" => Ok(format!("1.{code}")),
        "SZ" | "BJ" => Ok(format!("0.{code}")),
        _ => Err(format!("东方财富暂不支持市场: {ts_code}")),
    }
}

/// 将 `0930` 竞价点并入 `0931` 第一根连续交易分钟线，统一所有数据源的日内 240 分钟口径。
fn merge_0930_into_0931(bars: &mut Vec<FiveDayMinuteBar>) {
    let Some(pos30) = bars.iter().position(|b| b.minute == "0930") else {
        return;
    };
    let b30 = bars.remove(pos30);
    if let Some(b31) = bars.iter_mut().find(|b| b.minute == "0931") {
        let open30 = b30
            .open
            .filter(|v| v.is_finite() && *v > 0.0)
            .unwrap_or(b30.price);
        let high30 = b30
            .high
            .filter(|v| v.is_finite() && *v > 0.0)
            .unwrap_or(b30.price);
        let low30 = b30
            .low
            .filter(|v| v.is_finite() && *v > 0.0)
            .unwrap_or(b30.price);
        let high31 = b31
            .high
            .filter(|v| v.is_finite() && *v > 0.0)
            .unwrap_or(b31.price);
        let low31 = b31
            .low
            .filter(|v| v.is_finite() && *v > 0.0)
            .unwrap_or(b31.price);

        b31.open = Some(open30);
        b31.high = Some(high30.max(high31).max(b30.price).max(b31.price));
        b31.low = Some(low30.min(low31).min(b30.price).min(b31.price));
        b31.vol_shares += b30.vol_shares;
        b31.amount = match (b30.amount, b31.amount) {
            (Some(a), Some(b)) => Some(a + b),
            (Some(a), None) => Some(a),
            (None, Some(b)) => Some(b),
            (None, None) => None,
        };
    } else {
        let mut promoted = b30;
        promoted.minute = "0931".to_string();
        if promoted.open.is_none() {
            promoted.open = Some(promoted.price);
        }
        if promoted.high.is_none() {
            promoted.high = Some(promoted.price);
        }
        if promoted.low.is_none() {
            promoted.low = Some(promoted.price);
        }
        bars.insert(pos30, promoted);
    }
}

fn keep_latest_days(
    mut by_date: BTreeMap<String, (Option<f64>, Vec<FiveDayMinuteBar>)>,
    max_days: usize,
) -> Vec<FiveDayIntradayDay> {
    let limit = max_days.max(1);
    while by_date.len() > limit {
        if let Some(oldest) = by_date.keys().next().cloned() {
            by_date.remove(&oldest);
        }
    }
    by_date
        .into_iter()
        .filter(|(_, (_, bars))| !bars.is_empty())
        .map(|(trade_date, (pre_close, mut bars))| {
            bars.sort_by(|a, b| a.minute.cmp(&b.minute));
            merge_0930_into_0931(&mut bars);
            FiveDayIntradayDay {
                trade_date,
                pre_close,
                bars,
            }
        })
        .collect()
}

fn keep_latest_five_days(
    by_date: BTreeMap<String, (Option<f64>, Vec<FiveDayMinuteBar>)>,
) -> Vec<FiveDayIntradayDay> {
    keep_latest_days(by_date, 5)
}

pub fn parse_eastmoney_kline_1m(
    raw: &str,
    ts_code: &str,
    max_days: usize,
) -> Result<FiveDayIntradayData, String> {
    let root: Value =
        serde_json::from_str(raw).map_err(|e| format!("解析东方财富 1m K线 JSON 失败: {e}"))?;
    let data = root
        .get("data")
        .filter(|v| v.is_object())
        .ok_or_else(|| format!("东方财富 1m K线缺少 data: {ts_code}"))?;
    let klines = data
        .get("klines")
        .and_then(Value::as_array)
        .ok_or_else(|| format!("东方财富 1m K线缺少 klines: {ts_code}"))?;
    let latest_pre_close = data
        .get("preKPrice")
        .and_then(Value::as_f64)
        .filter(|v| v.is_finite() && *v > 0.0);

    let mut by_date: BTreeMap<String, (Option<f64>, Vec<FiveDayMinuteBar>)> = BTreeMap::new();
    for item in klines {
        let Some(line) = item.as_str() else {
            continue;
        };
        let parts: Vec<&str> = line.split(',').collect();
        if parts.len() < 7 {
            continue;
        }
        let Some((date_part, time_part)) = parts[0].split_once(' ') else {
            continue;
        };
        let trade_date = date_part.replace('-', "");
        let minute = time_part.replace(':', "");
        if trade_date.len() != 8 || intraday_trading_minutes(&minute).is_none() {
            continue;
        }
        let open = parts[1]
            .parse::<f64>()
            .ok()
            .filter(|v| v.is_finite() && *v > 0.0);
        let price = parse_non_negative_f64(parts[2], "close", line)?;
        if price <= 0.0 {
            continue;
        }
        let high = parts[3]
            .parse::<f64>()
            .ok()
            .filter(|v| v.is_finite() && *v > 0.0);
        let low = parts[4]
            .parse::<f64>()
            .ok()
            .filter(|v| v.is_finite() && *v > 0.0);
        let vol_hands = parse_non_negative_f64(parts[5], "volume", line)?;
        let amount = parts[6]
            .parse::<f64>()
            .ok()
            .filter(|v| v.is_finite() && *v >= 0.0);
        by_date
            .entry(trade_date)
            .or_insert_with(|| (None, Vec::with_capacity(242)))
            .1
            .push(FiveDayMinuteBar {
                minute,
                price,
                open,
                high,
                low,
                vol_shares: vol_hands * 100.0,
                amount,
                avg_price: None,
            });
    }

    let mut days = keep_latest_days(by_date, max_days);
    if days.is_empty() {
        return Err(format!("东方财富 1m K线序列为空: {ts_code}"));
    }
    if let Some(last) = days.last_mut() {
        last.pre_close = latest_pre_close;
    }
    Ok(FiveDayIntradayData {
        source: FiveDayIntradaySource::Eastmoney,
        ts_code: ts_code.to_string(),
        days,
    })
}

pub fn parse_eastmoney_five_day(raw: &str, ts_code: &str) -> Result<FiveDayIntradayData, String> {
    let root: Value =
        serde_json::from_str(raw).map_err(|e| format!("解析东方财富五日分时 JSON 失败: {e}"))?;
    let data = root
        .get("data")
        .filter(|v| v.is_object())
        .ok_or_else(|| format!("东方财富五日分时缺少 data: {ts_code}"))?;
    let trends = data
        .get("trends")
        .and_then(Value::as_array)
        .ok_or_else(|| format!("东方财富五日分时缺少 trends: {ts_code}"))?;
    let latest_pre_close = data
        .get("preClose")
        .and_then(Value::as_f64)
        .filter(|v| v.is_finite() && *v > 0.0);

    let mut by_date: BTreeMap<String, (Option<f64>, Vec<FiveDayMinuteBar>)> = BTreeMap::new();
    for item in trends {
        let Some(line) = item.as_str() else {
            continue;
        };
        let parts: Vec<&str> = line.split(',').collect();
        if parts.len() < 7 {
            continue;
        }
        let Some((date_part, time_part)) = parts[0].split_once(' ') else {
            continue;
        };
        let trade_date = date_part.replace('-', "");
        let minute = time_part.replace(':', "");
        if trade_date.len() != 8 || intraday_trading_minutes(&minute).is_none() {
            continue;
        }
        let open = parts[1]
            .parse::<f64>()
            .ok()
            .filter(|v| v.is_finite() && *v > 0.0);
        let price = parse_non_negative_f64(parts[2], "close", line)?;
        if price <= 0.0 {
            continue;
        }
        let high = parts[3]
            .parse::<f64>()
            .ok()
            .filter(|v| v.is_finite() && *v > 0.0);
        let low = parts[4]
            .parse::<f64>()
            .ok()
            .filter(|v| v.is_finite() && *v > 0.0);
        let vol_hands = parse_non_negative_f64(parts[5], "volume", line)?;
        let amount = parts[6]
            .parse::<f64>()
            .ok()
            .filter(|v| v.is_finite() && *v >= 0.0);
        let avg_price = parts
            .get(7)
            .and_then(|s| s.parse::<f64>().ok())
            .filter(|v| v.is_finite() && *v > 0.0);
        by_date
            .entry(trade_date)
            .or_insert_with(|| (None, Vec::with_capacity(242)))
            .1
            .push(FiveDayMinuteBar {
                minute,
                price,
                open,
                high,
                low,
                vol_shares: vol_hands * 100.0,
                amount,
                avg_price,
            });
    }

    let mut days = keep_latest_five_days(by_date);
    if days.is_empty() {
        return Err(format!("东方财富五日分时序列为空: {ts_code}"));
    }
    if let Some(last) = days.last_mut() {
        last.pre_close = latest_pre_close;
    }
    Ok(FiveDayIntradayData {
        source: FiveDayIntradaySource::Eastmoney,
        ts_code: ts_code.to_string(),
        days,
    })
}

pub fn parse_tencent_five_day(raw: &str, ts_code: &str) -> Result<FiveDayIntradayData, String> {
    let symbol = ts_code_to_tencent_code(ts_code)?;
    let root: Value =
        serde_json::from_str(raw).map_err(|e| format!("解析腾讯五日分时 JSON 失败: {e}"))?;
    if root.get("code").and_then(Value::as_i64) != Some(0) {
        return Err(format!("腾讯五日分时业务错误: {}", root["code"]));
    }
    let day_entries = root["data"][&symbol]["data"]
        .as_array()
        .ok_or_else(|| format!("腾讯五日分时缺少标的序列: {ts_code}"))?;

    let mut by_date: BTreeMap<String, (Option<f64>, Vec<FiveDayMinuteBar>)> = BTreeMap::new();
    for entry in day_entries {
        let Some(date_raw) = entry.get("date").and_then(Value::as_str) else {
            continue;
        };
        let trade_date = normalize_trade_date(date_raw)?;
        let pre_close = entry
            .get("prec")
            .and_then(|v| v.as_f64().or_else(|| v.as_str()?.parse().ok()))
            .filter(|v| v.is_finite() && *v > 0.0);
        let Some(rows) = entry.get("data").and_then(Value::as_array) else {
            continue;
        };
        let mut prev_vol = 0.0;
        let mut prev_amt = 0.0;
        let mut shares_per_unit: Option<f64> = None;
        let mut bars = Vec::with_capacity(rows.len());
        for row_val in rows {
            let Some(row) = row_val.as_str() else {
                continue;
            };
            let fields: Vec<&str> = row.split_whitespace().collect();
            if fields.len() < 3 {
                continue;
            }
            let minute = fields[0];
            if intraday_trading_minutes(minute).is_none() {
                continue;
            }
            let price = parse_non_negative_f64(fields[1], "price", row)?;
            if price <= 0.0 {
                continue;
            }
            let cum_vol = parse_non_negative_f64(fields[2], "cumulative_vol", row)?;
            let cum_amt = fields
                .get(3)
                .and_then(|s| s.parse::<f64>().ok())
                .filter(|v| v.is_finite() && *v >= 0.0);
            if shares_per_unit.is_none() && cum_vol > 0.0 {
                if let Some(amt) = cum_amt.filter(|a| *a > 0.0) {
                    shares_per_unit = Some(infer_shares_per_volume_unit(price, cum_vol, amt));
                }
            }
            let unit = shares_per_unit.unwrap_or(100.0);
            let delta_vol = (cum_vol - prev_vol).max(0.0);
            let delta_amt = cum_amt.map(|amt| {
                let d = (amt - prev_amt).max(0.0);
                prev_amt = amt;
                d
            });
            prev_vol = cum_vol;
            bars.push(FiveDayMinuteBar {
                minute: minute.to_string(),
                price,
                open: None,
                high: None,
                low: None,
                vol_shares: delta_vol * unit,
                amount: delta_amt,
                avg_price: None,
            });
        }
        if !bars.is_empty() {
            by_date.insert(trade_date, (pre_close, bars));
        }
    }

    let days = keep_latest_five_days(by_date);
    if days.is_empty() {
        return Err(format!("腾讯五日分时序列为空: {ts_code}"));
    }
    Ok(FiveDayIntradayData {
        source: FiveDayIntradaySource::Tencent,
        ts_code: ts_code.to_string(),
        days,
    })
}

pub fn parse_sina_five_day(raw: &str, ts_code: &str) -> Result<FiveDayIntradayData, String> {
    parse_sina_five_day_with_days(raw, ts_code, 5)
}

pub fn parse_sina_five_day_with_days(
    raw: &str,
    ts_code: &str,
    max_days: usize,
) -> Result<FiveDayIntradayData, String> {
    let start = raw
        .find('[')
        .ok_or_else(|| format!("新浪五日分钟响应缺少数组起点: {ts_code}"))?;
    let end = raw
        .rfind(']')
        .ok_or_else(|| format!("新浪五日分钟响应缺少数组终点: {ts_code}"))?;
    if end <= start {
        return Err(format!("新浪五日分钟序列为空: {ts_code}"));
    }
    let items: Vec<Value> = serde_json::from_str(&raw[start..=end])
        .map_err(|e| format!("解析新浪五日分钟 JSON 失败: {e}"))?;

    let mut by_date: BTreeMap<String, (Option<f64>, Vec<FiveDayMinuteBar>)> = BTreeMap::new();
    for item in items {
        let Some(day_str) = item.get("day").and_then(Value::as_str) else {
            continue;
        };
        let Some((date_part, time_part)) = day_str.split_once(' ') else {
            continue;
        };
        let trade_date = date_part.replace('-', "");
        let hhmm = time_part.replace(':', "");
        if trade_date.len() != 8 || hhmm.len() < 4 {
            continue;
        }
        let minute = hhmm[..4].to_string();
        if intraday_trading_minutes(&minute).is_none() {
            continue;
        }
        let parse_opt = |key: &str| {
            item.get(key)
                .and_then(|v| v.as_f64().or_else(|| v.as_str()?.parse().ok()))
                .filter(|v| v.is_finite())
        };
        let Some(price) = parse_opt("close").filter(|v| *v > 0.0) else {
            continue;
        };
        let vol_shares = parse_opt("volume").filter(|v| *v >= 0.0).unwrap_or(0.0);
        by_date
            .entry(trade_date)
            .or_insert_with(|| (None, Vec::with_capacity(242)))
            .1
            .push(FiveDayMinuteBar {
                minute,
                price,
                open: parse_opt("open").filter(|v| *v > 0.0),
                high: parse_opt("high").filter(|v| *v > 0.0),
                low: parse_opt("low").filter(|v| *v > 0.0),
                vol_shares,
                amount: parse_opt("amount").filter(|v| *v >= 0.0),
                avg_price: None,
            });
    }

    let days = keep_latest_days(by_date, max_days);
    if days.is_empty() {
        return Err(format!("新浪五日分钟序列为空: {ts_code}"));
    }
    Ok(FiveDayIntradayData {
        source: FiveDayIntradaySource::Sina,
        ts_code: ts_code.to_string(),
        days,
    })
}

fn wscn_prod_code(ts_code: &str) -> Result<String, String> {
    let (code, exchange) = ts_code
        .trim()
        .split_once('.')
        .ok_or_else(|| format!("股票代码格式错误: {ts_code}"))?;
    if code.len() != 6 || !code.bytes().all(|b| b.is_ascii_digit()) {
        return Err(format!("股票代码格式错误: {ts_code}"));
    }
    match exchange.to_ascii_uppercase().as_str() {
        "SH" => Ok(format!("{code}.SS")),
        "SZ" => Ok(format!("{code}.SZ")),
        _ => Err(format!("华尔街见闻暂不支持市场: {ts_code}")),
    }
}

pub fn parse_wscn_five_day(raw: &str, ts_code: &str) -> Result<FiveDayIntradayData, String> {
    parse_wscn_five_day_with_days(raw, ts_code, 5)
}

pub fn parse_wscn_five_day_with_days(
    raw: &str,
    ts_code: &str,
    max_days: usize,
) -> Result<FiveDayIntradayData, String> {
    let prod_code = wscn_prod_code(ts_code)?;
    let root: Value =
        serde_json::from_str(raw).map_err(|e| format!("解析华尔街见闻五日分钟 JSON 失败: {e}"))?;
    if root.get("code").and_then(Value::as_i64) != Some(20000) {
        return Err(format!("华尔街见闻业务错误: {}", root["code"]));
    }
    let fields = root["data"]["fields"]
        .as_array()
        .ok_or_else(|| format!("华尔街见闻缺少 fields: {ts_code}"))?;
    let idx = |name: &str| fields.iter().position(|v| v.as_str() == Some(name));
    let tick_idx = idx("tick_at").ok_or("华尔街见闻缺少 tick_at 字段")?;
    let close_idx = idx("close_px").ok_or("华尔街见闻缺少 close_px 字段")?;
    let open_idx = idx("open_px");
    let high_idx = idx("high_px");
    let low_idx = idx("low_px");
    let vol_idx = idx("turnover_volume");
    let amt_idx = idx("turnover_value");

    let lines = root["data"]["candle"][&prod_code]["lines"]
        .as_array()
        .ok_or_else(|| format!("华尔街见闻缺少 K 线序列: {ts_code}"))?;
    let tz = chrono::FixedOffset::east_opt(8 * 3600).unwrap();
    let mut by_date: BTreeMap<String, (Option<f64>, Vec<FiveDayMinuteBar>)> = BTreeMap::new();
    for line in lines {
        let Some(arr) = line.as_array() else {
            continue;
        };
        let Some(ts_sec) = arr
            .get(tick_idx)
            .and_then(Value::as_i64)
            .filter(|v| *v > 1_000_000)
        else {
            continue;
        };
        let Some(dt) = chrono::DateTime::from_timestamp(ts_sec, 0) else {
            continue;
        };
        let local = dt.with_timezone(&tz);
        let trade_date = local.format("%Y%m%d").to_string();
        let minute = local.format("%H%M").to_string();
        if intraday_trading_minutes(&minute).is_none() {
            continue;
        }
        let get_f64 = |opt_idx: Option<usize>| {
            opt_idx
                .and_then(|i| arr.get(i))
                .and_then(Value::as_f64)
                .filter(|v| v.is_finite())
        };
        let Some(price) = get_f64(Some(close_idx)).filter(|v| *v > 0.0) else {
            continue;
        };
        let vol_shares = get_f64(vol_idx).filter(|v| *v >= 0.0).unwrap_or(0.0);
        by_date
            .entry(trade_date)
            .or_insert_with(|| (None, Vec::with_capacity(242)))
            .1
            .push(FiveDayMinuteBar {
                minute,
                price,
                open: get_f64(open_idx).filter(|v| *v > 0.0),
                high: get_f64(high_idx).filter(|v| *v > 0.0),
                low: get_f64(low_idx).filter(|v| *v > 0.0),
                vol_shares,
                amount: get_f64(amt_idx).filter(|v| *v >= 0.0),
                avg_price: None,
            });
    }

    let days = keep_latest_days(by_date, max_days);
    if days.is_empty() {
        return Err(format!("华尔街见闻五日分钟序列为空: {ts_code}"));
    }
    Ok(FiveDayIntradayData {
        source: FiveDayIntradaySource::Wscn,
        ts_code: ts_code.to_string(),
        days,
    })
}

pub fn fetch_five_day_intraday_from_source(
    http: &Client,
    source: FiveDayIntradaySource,
    ts_code: &str,
    trade_dates: Option<&[String]>,
) -> Result<FiveDayIntradayData, String> {
    fetch_five_day_intraday_from_source_with_days(http, source, ts_code, trade_dates, 5)
}

pub fn fetch_five_day_intraday_from_source_with_days(
    http: &Client,
    source: FiveDayIntradaySource,
    ts_code: &str,
    trade_dates: Option<&[String]>,
    fetch_days: usize,
) -> Result<FiveDayIntradayData, String> {
    fetch_five_day_intraday_from_source_inner(
        http,
        source,
        ts_code,
        trade_dates,
        fetch_days,
        &|| false,
    )
}

fn fetch_five_day_intraday_from_source_inner(
    http: &Client,
    source: FiveDayIntradaySource,
    ts_code: &str,
    trade_dates: Option<&[String]>,
    fetch_days: usize,
    should_stop: &dyn Fn() -> bool,
) -> Result<FiveDayIntradayData, String> {
    let fetch_days = fetch_days.max(1);
    let provider = source.label();
    match source {
        FiveDayIntradaySource::Eastmoney => {
            let secid = eastmoney_secid(ts_code)?;
            if fetch_days <= 1 {
                let raw = http
                    .get("https://push2his.eastmoney.com/api/qt/stock/kline/get")
                    .header(header::USER_AGENT, "Mozilla/5.0")
                    .header(header::REFERER, "https://quote.eastmoney.com/")
                    .query(&[
                        ("fields1", "f1,f2,f3,f4,f5,f6"),
                        ("fields2", "f51,f52,f53,f54,f55,f56,f57"),
                        ("klt", "1"),
                        ("fqt", "0"),
                        ("secid", secid.as_str()),
                        ("beg", "0"),
                        ("end", "20500101"),
                        ("lmt", "500"),
                    ])
                    .send()
                    .map_err(|e| format_intraday_request_error(provider, ts_code, e))?
                    .error_for_status()
                    .map_err(|e| format_intraday_http_error(provider, ts_code, e))?
                    .text()
                    .map_err(|e| format_intraday_request_error(provider, ts_code, e))?;
                parse_eastmoney_kline_1m(&raw, ts_code, 1)
            } else {
                let raw = http
                    .get("https://push2his.eastmoney.com/api/qt/stock/trends2/get")
                    .header(header::USER_AGENT, "Mozilla/5.0")
                    .header(header::REFERER, "https://quote.eastmoney.com/")
                    .query(&[
                        ("fields1", "f1,f2,f3,f4,f5,f6,f7,f8,f9,f10,f11,f12,f13"),
                        ("fields2", "f51,f52,f53,f54,f55,f56,f57,f58"),
                        ("ndays", "5"),
                        ("iscr", "0"),
                        ("iscca", "0"),
                        ("secid", secid.as_str()),
                    ])
                    .send()
                    .map_err(|e| format_intraday_request_error(provider, ts_code, e))?
                    .error_for_status()
                    .map_err(|e| format_intraday_http_error(provider, ts_code, e))?
                    .text()
                    .map_err(|e| format_intraday_request_error(provider, ts_code, e))?;
                parse_eastmoney_five_day(&raw, ts_code)
            }
        }
        FiveDayIntradaySource::Tencent => {
            let symbol = ts_code_to_tencent_code(ts_code)?;
            let raw = http
                .get("https://web.ifzq.gtimg.cn/appstock/app/day/query")
                .header(header::USER_AGENT, "Mozilla/5.0")
                .query(&[("code", symbol.as_str())])
                .send()
                .map_err(|e| format_intraday_request_error(provider, ts_code, e))?
                .error_for_status()
                .map_err(|e| format_intraday_http_error(provider, ts_code, e))?
                .text()
                .map_err(|e| format_intraday_request_error(provider, ts_code, e))?;
            parse_tencent_five_day(&raw, ts_code)
        }
        FiveDayIntradaySource::Sina => {
            let symbol = ts_code_to_tencent_code(ts_code)?;
            // 额外多拉 120 根余量，确保最老一个目标交易日从 09:31 起完整不截断。
            let datalen = (fetch_days.saturating_mul(240).saturating_add(120))
                .clamp(260, 1023)
                .to_string();
            let raw = http
                .get("https://quotes.sina.cn/cn/api/jsonp_v2.php/x/CN_MarketDataService.getKLineData")
                .header(header::USER_AGENT, "Mozilla/5.0")
                .header(header::REFERER, "https://finance.sina.com.cn/")
                .query(&[
                    ("symbol", symbol.as_str()),
                    ("scale", "1"),
                    ("ma", "no"),
                    ("datalen", datalen.as_str()),
                ])
                .send()
                .map_err(|e| format_intraday_request_error(provider, ts_code, e))?
                .error_for_status()
                .map_err(|e| format_intraday_http_error(provider, ts_code, e))?
                .text()
                .map_err(|e| format_intraday_request_error(provider, ts_code, e))?;
            parse_sina_five_day_with_days(&raw, ts_code, fetch_days)
        }
        FiveDayIntradaySource::Wscn => {
            let prod_code = wscn_prod_code(ts_code)?;
            // 额外多拉 120 根余量，确保最老一个目标交易日完整不截断。
            let tick_count = (fetch_days.saturating_mul(240).saturating_add(120))
                .clamp(260, 10_000)
                .to_string();
            let raw = http
                .get("https://api-ddc-wscn.awtmt.com/market/kline")
                .header(
                    header::USER_AGENT,
                    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
                )
                .query(&[
                    ("prod_code", prod_code.as_str()),
                    ("tick_count", tick_count.as_str()),
                    ("period_type", "60"),
                    ("adjust_price_type", "none"),
                    (
                        "fields",
                        "tick_at,open_px,close_px,high_px,low_px,turnover_volume,turnover_value",
                    ),
                ])
                .send()
                .map_err(|e| format_intraday_request_error(provider, ts_code, e))?
                .error_for_status()
                .map_err(|e| format_intraday_http_error(provider, ts_code, e))?
                .text()
                .map_err(|e| format_intraday_request_error(provider, ts_code, e))?;
            parse_wscn_five_day_with_days(&raw, ts_code, fetch_days)
        }
        FiveDayIntradaySource::Tonghuashun => {
            let dates = trade_dates
                .filter(|d| !d.is_empty())
                .ok_or("同花顺五日分时需要提供最近交易日列表 trade_dates")?;
            let mut by_date: BTreeMap<String, (Option<f64>, Vec<FiveDayMinuteBar>)> =
                BTreeMap::new();
            for date in dates.iter().rev().take(fetch_days) {
                if should_stop() {
                    return Err("任务已停止".to_string());
                }
                let day = fetch_tonghuashun_intraday(http, ts_code, Some(date.as_str()))?;
                let pre_close = day
                    .summary
                    .as_ref()
                    .map(|s| s.pre_close)
                    .filter(|v| v.is_finite() && *v > 0.0);
                let bars = day
                    .points
                    .into_iter()
                    .map(|pt| FiveDayMinuteBar {
                        minute: pt.time.replace(':', ""),
                        price: pt.price,
                        open: None,
                        high: None,
                        low: None,
                        vol_shares: pt.vol * 100.0,
                        amount: Some(pt.amount),
                        avg_price: pt.average_price,
                    })
                    .collect();
                by_date.insert(day.trade_date, (pre_close, bars));
            }
            let days = keep_latest_days(by_date, fetch_days);
            if days.is_empty() {
                return Err(format!("同花顺分时序列为空: {ts_code}"));
            }
            Ok(FiveDayIntradayData {
                source: FiveDayIntradaySource::Tonghuashun,
                ts_code: ts_code.to_string(),
                days,
            })
        }
    }
}

fn is_throttle_error(err: &str) -> bool {
    let lower = err.to_ascii_lowercase();
    err.contains("HTTP 429")
        || err.contains("HTTP 403")
        || err.contains("HTTP 5")
        || err.contains("HTTP状态=429")
        || err.contains("HTTP状态=403")
        || err.contains("HTTP状态=5")
        || err.contains("status 429")
        || err.contains("status 403")
        || err.contains("status 5")
        || err.contains("连接被对端中断")
        || lower.contains("connection closed")
        || lower.contains("connection reset")
        || lower.contains("incomplete message")
        || lower.contains("unexpectedeof")
        || lower.contains("broken pipe")
}

struct BatchTask {
    ts_code: String,
    fetch_days: usize,
    remaining_mask: u8,
}

struct BatchState {
    queue: VecDeque<BatchTask>,
    next_start: Vec<Instant>,
    cooldown_until: Vec<Option<Instant>>,
    last_ok: Vec<Option<bool>>,
    consecutive_errors: Vec<usize>,
    in_flight: usize,
    summary: FiveDayBatchSummary,
}

impl BatchState {
    fn snapshot_source_statuses(
        &self,
        sources: &[FiveDayIntradaySource],
        now: Instant,
    ) -> Vec<FiveDaySourceStatus> {
        sources
            .iter()
            .enumerate()
            .map(|(idx, source)| {
                let succeeded = *self.summary.succeeded_by_source.get(source).unwrap_or(&0);
                let errors = *self.summary.errors_by_source.get(source).unwrap_or(&0);
                let state = if self.cooldown_until[idx].is_some_and(|until| until > now) {
                    "cooling_down"
                } else if self.last_ok[idx] == Some(true) {
                    "available"
                } else if self.last_ok[idx] == Some(false) {
                    "retrying"
                } else {
                    "waiting"
                };
                FiveDaySourceStatus {
                    source: source.key(),
                    state,
                    succeeded,
                    errors,
                }
            })
            .collect()
    }
}

/// 多源分流并发批量拉取五日分钟走势：
/// - 各数据源独立节流（`min_interval`）与限流冷却（`cooldown_on_throttle`）；
/// - 单源失败后自动将标的切换到未尝试的其他源（跨源容灾）；
/// - 通过 `on_result` 流式交付每只股票的结果，调用方可直接写库或更新缓存。
pub fn fetch_five_day_intraday_batch<F>(
    ts_codes: &[String],
    config: &FiveDayBatchConfig,
    on_result: F,
) -> FiveDayBatchSummary
where
    F: Fn(Result<FiveDayIntradayData, (String, String)>) + Send + Sync,
{
    fetch_five_day_intraday_batch_with_status(
        ts_codes,
        config,
        || false,
        |res, _statuses| on_result(res),
    )
}

/// 与 [`fetch_five_day_intraday_batch`] 相同，但在每次回调时额外提供各数据源实时状态快照，
/// 并支持通过 `should_stop` 提前中止尚未开始的请求与冷却等待。
pub fn fetch_five_day_intraday_batch_with_status<S, F>(
    ts_codes: &[String],
    config: &FiveDayBatchConfig,
    should_stop: S,
    on_result: F,
) -> FiveDayBatchSummary
where
    S: Fn() -> bool + Send + Sync,
    F: Fn(Result<FiveDayIntradayData, (String, String)>, Vec<FiveDaySourceStatus>) + Send + Sync,
{
    let sources: Vec<FiveDayIntradaySource> = if config.sources.is_empty() {
        FiveDayBatchConfig::default().sources
    } else {
        config.sources.clone()
    };
    let source_count = sources.len().min(8);
    let sources = sources[..source_count].to_vec();
    let initial_statuses: Vec<FiveDaySourceStatus> = sources
        .iter()
        .map(|s| FiveDaySourceStatus {
            source: s.key(),
            state: "waiting",
            succeeded: 0,
            errors: 0,
        })
        .collect();
    let mut queue = VecDeque::with_capacity(ts_codes.len());
    let mut unsupported_failed = 0usize;
    for code in ts_codes {
        let task_fetch_days = config
            .per_stock_fetch_days
            .as_ref()
            .and_then(|m| m.get(code).copied())
            .unwrap_or(config.fetch_days)
            .max(1);
        let has_long_source = sources.iter().any(|s| {
            matches!(
                s,
                FiveDayIntradaySource::Wscn | FiveDayIntradaySource::Tonghuashun
            ) && s.supports(code)
        });
        let mut mask = 0u8;
        for (idx, source) in sources.iter().enumerate() {
            if !source.supports(code) {
                continue;
            }
            // 超 4 日缺口且存在长历史源（如 Wscn/同花顺）时，避开 1023 根上限的新浪与 5 日上限的东财，防止截断漏日。
            if has_long_source
                && ((task_fetch_days > 4 && matches!(source, FiveDayIntradaySource::Sina))
                    || (task_fetch_days > 5 && matches!(source, FiveDayIntradaySource::Eastmoney)))
            {
                continue;
            }
            mask |= 1u8 << idx;
        }
        if mask == 0 {
            unsupported_failed += 1;
            on_result(
                Err((
                    code.clone(),
                    format!("当前配置的数据源均不支持标的: {code}"),
                )),
                initial_statuses.clone(),
            );
        } else {
            queue.push_back(BatchTask {
                ts_code: code.clone(),
                fetch_days: task_fetch_days,
                remaining_mask: mask,
            });
        }
    }

    let now = Instant::now();
    let shared = Arc::new((
        Mutex::new(BatchState {
            queue,
            next_start: vec![now; source_count],
            cooldown_until: vec![None; source_count],
            last_ok: vec![None; source_count],
            consecutive_errors: vec![0; source_count],
            in_flight: 0,
            summary: FiveDayBatchSummary {
                total: ts_codes.len(),
                failed: unsupported_failed,
                ..Default::default()
            },
        }),
        Condvar::new(),
    ));
    let should_stop = Arc::new(should_stop);
    let on_result = Arc::new(on_result);
    let workers_per_source = config.workers_per_source.max(1);

    thread::scope(|scope| {
        let sources_ref = &sources;
        for (src_idx, &source) in sources.iter().enumerate() {
            let bit = 1u8 << src_idx;
            for _ in 0..workers_per_source {
                let shared = Arc::clone(&shared);
                let should_stop = Arc::clone(&should_stop);
                let on_result = Arc::clone(&on_result);
                let trade_dates = config.trade_dates.clone();
                let min_interval = config.min_interval;
                let cooldown = config.cooldown_on_throttle;
                let timeout = config.timeout;

                scope.spawn(move || {
                    let http = match Client::builder()
                        .connect_timeout(Duration::from_secs(5).min(timeout))
                        .timeout(timeout)
                        .build()
                    {
                        Ok(c) => c,
                        Err(_) => return,
                    };
                    loop {
                        let task = {
                            let (lock, cvar) = &*shared;
                            let mut state = match lock.lock() {
                                Ok(s) => s,
                                Err(_) => return,
                            };
                            loop {
                                if should_stop() {
                                    cvar.notify_all();
                                    return;
                                }
                                if state.queue.is_empty() && state.in_flight == 0 {
                                    cvar.notify_all();
                                    return;
                                }
                                let now = Instant::now();
                                let ready_at = state.cooldown_until[src_idx]
                                    .into_iter()
                                    .chain(std::iter::once(state.next_start[src_idx]))
                                    .max()
                                    .unwrap_or(now);
                                if ready_at > now {
                                    let wait = ready_at
                                        .saturating_duration_since(now)
                                        .min(Duration::from_millis(100));
                                    state = match cvar.wait_timeout(state, wait) {
                                        Ok((s, _)) => s,
                                        Err(_) => return,
                                    };
                                    continue;
                                }
                                if let Some(pos) = state
                                    .queue
                                    .iter()
                                    .position(|t| (t.remaining_mask & bit) != 0)
                                {
                                    let task = state.queue.remove(pos).unwrap();
                                    state.next_start[src_idx] = now + min_interval;
                                    state.in_flight += 1;
                                    break task;
                                }
                                // 队列中剩余任务均已试过本源，等待其他源处理或全部结束
                                state = match cvar.wait_timeout(state, Duration::from_millis(100)) {
                                    Ok((s, _)) => s,
                                    Err(_) => return,
                                };
                            }
                        };

                        let res = fetch_five_day_intraday_from_source_inner(
                            &http,
                            source,
                            &task.ts_code,
                            trade_dates.as_deref(),
                            task.fetch_days,
                            should_stop.as_ref(),
                        );

                        let (lock, cvar) = &*shared;
                        let mut deliver: Option<(
                            Result<FiveDayIntradayData, (String, String)>,
                            Vec<FiveDaySourceStatus>,
                        )> = None;
                        {
                            let mut state = match lock.lock() {
                                Ok(s) => s,
                                Err(_) => return,
                            };
                            let now = Instant::now();
                            state.in_flight -= 1;
                            if should_stop() {
                                cvar.notify_all();
                                return;
                            }
                            match res {
                                Ok(data) => {
                                    state.last_ok[src_idx] = Some(true);
                                    state.consecutive_errors[src_idx] = 0;
                                    state.summary.succeeded += 1;
                                    *state
                                        .summary
                                        .succeeded_by_source
                                        .entry(source)
                                        .or_insert(0) += 1;
                                    let statuses = state.snapshot_source_statuses(sources_ref, now);
                                    deliver = Some((Ok(data), statuses));
                                }
                                Err(err) => {
                                    state.last_ok[src_idx] = Some(false);
                                    state.consecutive_errors[src_idx] =
                                        state.consecutive_errors[src_idx].saturating_add(1);
                                    *state.summary.errors_by_source.entry(source).or_insert(0) += 1;
                                    let streak = state.consecutive_errors[src_idx];
                                    if is_throttle_error(&err) || streak >= 3 {
                                        let shift = streak.saturating_sub(1).min(4) as u32;
                                        let backoff = cooldown
                                            .saturating_mul(1u32 << shift)
                                            .min(Duration::from_secs(300));
                                        state.cooldown_until[src_idx] = Some(now + backoff);
                                    }
                                    let next_mask = task.remaining_mask & !bit;
                                    if next_mask != 0 {
                                        state.queue.push_back(BatchTask {
                                            ts_code: task.ts_code,
                                            fetch_days: task.fetch_days,
                                            remaining_mask: next_mask,
                                        });
                                    } else {
                                        state.summary.failed += 1;
                                        let statuses =
                                            state.snapshot_source_statuses(sources_ref, now);
                                        deliver = Some((Err((task.ts_code, err)), statuses));
                                    }
                                }
                            }
                            cvar.notify_all();
                        }
                        if let Some((item, statuses)) = deliver {
                            on_result(item, statuses);
                        }
                    }
                });
            }
        }
    });

    let (lock, _) = &*shared;
    lock.lock().map(|s| s.summary.clone()).unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_eastmoney_five_day_trends() {
        let raw = serde_json::json!({
            "data": {
                "preClose": 1531.49,
                "trends": [
                    "2026-12-22 09:30,0.00,1500.00,1500.00,1500.00,92,13800000.00,1500.000",
                    "2026-12-28 11:30,1526.49,1526.41,1528.50,1525.88,206,31466169.00,1533.046"
                ]
            }
        })
        .to_string();
        let data = parse_eastmoney_five_day(&raw, "600519.SH").unwrap();
        assert_eq!(data.source, FiveDayIntradaySource::Eastmoney);
        assert_eq!(data.days.len(), 2);
        assert_eq!(data.days[0].trade_date, "20261222");
        assert_eq!(data.days[0].bars[0].minute, "0931");
        assert_eq!(data.days[0].bars[0].vol_shares, 9200.0);
        assert_eq!(data.days[0].bars[0].open, Some(1500.0));
        assert_eq!(data.days[1].trade_date, "20261228");
        assert_eq!(data.days[1].pre_close, Some(1531.49));
        assert_eq!(data.days[1].bars[0].price, 1526.41);
    }

    #[test]
    fn parses_tencent_five_day_with_delta_volume() {
        let raw = serde_json::json!({
            "code": 0,
            "data": {
                "sz000001": {
                    "data": [
                        {
                            "date": "20261228",
                            "prec": "12.06",
                            "data": [
                                "0930 12.04 100 120400.00",
                                "0931 12.05 160 192700.00"
                            ]
                        }
                    ]
                }
            }
        })
        .to_string();
        let data = parse_tencent_five_day(&raw, "000001.SZ").unwrap();
        assert_eq!(data.days.len(), 1);
        assert_eq!(data.days[0].pre_close, Some(12.06));
        assert_eq!(data.days[0].bars.len(), 1);
        assert_eq!(data.days[0].bars[0].minute, "0931");
        assert_eq!(data.days[0].bars[0].open, Some(12.04));
        assert_eq!(data.days[0].bars[0].price, 12.05);
        assert_eq!(data.days[0].bars[0].high, Some(12.05));
        assert_eq!(data.days[0].bars[0].low, Some(12.04));
        assert_eq!(data.days[0].bars[0].vol_shares, 16000.0);
        assert_eq!(data.days[0].bars[0].amount, Some(192700.0));
    }

    #[test]
    fn parses_sina_five_day_and_truncates_to_latest_five_dates() {
        let raw = r#"/*x*/ x([
            {"day":"2026-12-18 15:00:00","open":"9.0","high":"9.1","low":"8.9","close":"9.0","volume":"1000","amount":"9000"},
            {"day":"2026-12-21 15:00:00","open":"9.0","high":"9.1","low":"8.9","close":"9.0","volume":"1000","amount":"9000"},
            {"day":"2026-12-22 15:00:00","open":"9.0","high":"9.1","low":"8.9","close":"9.0","volume":"1000","amount":"9000"},
            {"day":"2026-12-23 15:00:00","open":"9.0","high":"9.1","low":"8.9","close":"9.0","volume":"1000","amount":"9000"},
            {"day":"2026-12-24 15:00:00","open":"9.0","high":"9.1","low":"8.9","close":"9.0","volume":"1000","amount":"9000"},
            {"day":"2026-12-25 15:00:00","open":"9.1","high":"9.2","low":"9.0","close":"9.15","volume":"2500","amount":"22875"}
        ]);"#;
        let data = parse_sina_five_day(raw, "920000.BJ").unwrap();
        assert_eq!(data.days.len(), 5);
        assert_eq!(data.days[0].trade_date, "20261221");
        assert_eq!(data.days[4].trade_date, "20261225");
        assert_eq!(data.days[4].bars[0].vol_shares, 2500.0);
    }

    #[test]
    fn parses_wscn_five_day_kline() {
        let raw = serde_json::json!({
            "code": 20000,
            "data": {
                "fields": ["open_px", "close_px", "high_px", "low_px", "turnover_volume", "turnover_value", "tick_at"],
                "candle": {
                    "600519.SS": {
                        "lines": [
                            [1526.49, 1526.41, 1528.5, 1525.88, 20600, 31466169, 1798428600]
                        ]
                    }
                }
            }
        })
        .to_string();
        let data = parse_wscn_five_day(&raw, "600519.SH").unwrap();
        assert_eq!(data.source, FiveDayIntradaySource::Wscn);
        assert_eq!(data.days.len(), 1);
        assert_eq!(data.days[0].trade_date, "20261228");
        assert_eq!(data.days[0].bars[0].minute, "1130");
        assert_eq!(data.days[0].bars[0].price, 1526.41);
        assert_eq!(data.days[0].bars[0].vol_shares, 20600.0);
        assert!(!FiveDayIntradaySource::Wscn.supports("920000.BJ"));
    }

    #[test]
    fn parses_eastmoney_kline_1m_with_ohlc() {
        let raw = serde_json::json!({
            "data": {
                "preKPrice": 12.08,
                "klines": [
                    "2026-12-29 09:31,12.07,12.09,12.10,12.05,16449,19865830.00",
                    "2026-12-29 09:32,12.09,12.10,12.11,12.09,11254,13616517.00"
                ]
            }
        })
        .to_string();
        let data = parse_eastmoney_kline_1m(&raw, "000001.SZ", 1).unwrap();
        assert_eq!(data.days.len(), 1);
        assert_eq!(data.days[0].trade_date, "20261229");
        assert_eq!(data.days[0].pre_close, Some(12.08));
        assert_eq!(data.days[0].bars[0].open, Some(12.07));
        assert_eq!(data.days[0].bars[0].high, Some(12.10));
        assert_eq!(data.days[0].bars[0].low, Some(12.05));
        assert_eq!(data.days[0].bars[0].price, 12.09);
        assert_eq!(data.days[0].bars[0].vol_shares, 1_644_900.0);
        assert_eq!(data.days[0].bars[0].amount, Some(19_865_830.0));
    }

    #[test]
    fn batch_exits_immediately_when_should_stop_is_true() {
        let codes = vec!["600519.SH".to_string(), "000001.SZ".to_string()];
        let called = std::sync::atomic::AtomicUsize::new(0);
        let summary = fetch_five_day_intraday_batch_with_status(
            &codes,
            &FiveDayBatchConfig::default(),
            || true,
            |_res, _statuses| {
                called.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            },
        );
        assert_eq!(summary.succeeded, 0);
        assert_eq!(summary.failed, 0);
        assert_eq!(called.load(std::sync::atomic::Ordering::Relaxed), 0);
    }

    #[test]
    #[ignore = "live network check across SH/SZ/BJ"]
    fn live_batch_fetches_across_four_sources() {
        let codes = vec![
            "600519.SH".to_string(),
            "000001.SZ".to_string(),
            "920000.BJ".to_string(),
            "600000.SH".to_string(),
        ];
        let collected = Mutex::new(Vec::new());
        let summary = fetch_five_day_intraday_batch(&codes, &FiveDayBatchConfig::default(), |r| {
            collected.lock().unwrap().push(r);
        });
        assert_eq!(summary.succeeded, 4);
        assert_eq!(summary.failed, 0);
        for item in collected.into_inner().unwrap() {
            let d = item.unwrap();
            assert!(!d.days.is_empty());
        }
    }
}
