pub mod cls_concept;
pub mod concept;
pub mod eastmoney_concept;
pub mod five_day_intraday;
pub mod intraday;
pub mod volume_ratio;

use encoding_rs::GBK;
use rayon::prelude::*;
use serde::Serialize;

pub const DEFAULT_REALTIME_INDEX_TS_CODES: [&str; 10] = [
    "000001.SH",
    "399001.SZ",
    "399006.SZ",
    "899050.BJ",
    "000300.SH",
    "000905.SH",
    "000852.SH",
    "000510.SH",
    "000688.SH",
    "399673.SZ",
];

#[derive(Debug, Clone, Serialize)]
pub struct SinaQuote {
    pub date: String,
    pub time: String,
    pub ts_code: String,
    pub name: String,
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub pre_close: f64,
    pub price: f64,
    pub vol: f64,
    pub amount: f64,
    pub change_pct: Option<f64>,
}

#[derive(Debug, Clone, Serialize)]
pub struct TencentQuote {
    pub date: String,
    pub time: String,
    pub ts_code: String,
    pub name: String,
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub pre_close: f64,
    pub price: f64,
    pub vol: f64,
    pub amount: f64,
    pub change_pct: Option<f64>,
    pub volume_ratio: Option<f64>,
    pub avg_price: Option<f64>,
}

impl TencentQuote {
    pub fn into_sina_quote(self) -> SinaQuote {
        SinaQuote {
            date: self.date,
            time: self.time,
            ts_code: self.ts_code,
            name: self.name,
            open: self.open,
            high: self.high,
            low: self.low,
            pre_close: self.pre_close,
            price: self.price,
            vol: self.vol,
            amount: self.amount,
            change_pct: self.change_pct,
        }
    }
}

fn ts_code_to_sina_code(ts_code: &str) -> Result<String, String> {
    let std_code = ts_code.trim().to_ascii_lowercase();

    if let Some((code, market)) = std_code.split_once('.') {
        if code.len() != 6 || !code.chars().all(|ch| ch.is_ascii_digit()) {
            return Err(format!("股票代码部分不是6位数字: {ts_code}"));
        }

        if !matches!(market, "sh" | "sz" | "bj") {
            return Err(format!("暂不支持的市场后缀: {market}"));
        }

        return Ok(format!("{market}{code}"));
    } else {
        Err(format!("输入代码非标准:{:?}", std_code))
    }
}

pub fn ts_code_to_tencent_code(ts_code: &str) -> Result<String, String> {
    ts_code_to_sina_code(ts_code)
}

fn parse_f64_field(fields: &[&str], idx: usize, field_name: &str) -> Result<f64, String> {
    let raw = fields
        .get(idx)
        .ok_or_else(|| format!("字段缺失: {field_name}"))?;

    raw.parse::<f64>()
        .map_err(|e| format!("字段 {field_name} 解析失败: {raw}, {e}"))
}

fn parse_optional_f64_field(
    fields: &[&str],
    idx: usize,
    field_name: &str,
) -> Result<Option<f64>, String> {
    let Some(raw) = fields.get(idx).map(|value| value.trim()) else {
        return Ok(None);
    };

    if raw.is_empty() {
        return Ok(None);
    }

    raw.parse::<f64>()
        .map(Some)
        .map_err(|e| format!("字段 {field_name} 解析失败: {raw}, {e}"))
}

fn parse_tencent_amount(fields: &[&str]) -> Result<f64, String> {
    if let Some(amount_10k) = parse_optional_f64_field(fields, 57, "amount_10k_precise")? {
        if amount_10k > 0.0 {
            return Ok(amount_10k * 10000.0);
        }
    }

    if let Some(summary) = fields.get(35) {
        if let Some(raw_amount) = summary.split('/').nth(2) {
            let raw_amount = raw_amount.trim();
            if !raw_amount.is_empty() {
                return raw_amount
                    .parse::<f64>()
                    .map_err(|e| format!("字段 amount_summary 解析失败: {raw_amount}, {e}"));
            }
        }
    }

    parse_f64_field(fields, 37, "amount_10k").map(|amount_10k| amount_10k * 10000.0)
}

fn sina_list_build(ts_codes: &[String], batch_size: usize) -> Result<Vec<String>, String> {
    if batch_size == 0 {
        return Err("batch_size不能为0".to_string());
    }

    let mut symbols = Vec::with_capacity(ts_codes.len());
    for ts_code in ts_codes {
        symbols.push(ts_code_to_sina_code(ts_code)?);
    }

    let mut batches = Vec::new();
    for chunk in symbols.chunks(batch_size) {
        batches.push(chunk.join(","));
    }
    Ok(batches)
}

fn tencent_list_build(ts_codes: &[String], batch_size: usize) -> Result<Vec<String>, String> {
    sina_list_build(ts_codes, batch_size)
}

fn fetch_gbk_realtime_data(
    http: &reqwest::blocking::Client,
    url: String,
    referer: &str,
    provider_name: &str,
) -> Result<String, String> {
    let response = http
        .get(url)
        .header("Accept", "*/*")
        .header("Accept-Language", "zh-CN,zh;q=0.9,en;q=0.8")
        .header("Connection", "keep-alive")
        .header("Referer", referer)
        .header("User-Agent", "Mozilla/5.0")
        .send()
        .map_err(|e| format!("请求{provider_name}失败: {e}"))?
        .error_for_status()
        .map_err(|e| format!("{provider_name}实时行情返回HTTP错误: {e}"))?;

    let bytes = response
        .bytes()
        .map_err(|e| format!("读取{provider_name}响应字节失败: {e}"))?;

    let (text, _, had_err) = GBK.decode(&bytes);
    if had_err {
        return Err(format!("{provider_name}响应按GBK解码时出现乱码"));
    }
    Ok(text.into_owned())
}

fn sina_realtime_url(list: &str) -> String {
    format!("http://hq.sinajs.cn/?list={list}")
}

fn tencent_realtime_url(list: &str) -> String {
    format!("http://qt.gtimg.cn/q={list}")
}

fn fetch_sina_real_time_data(
    http: &reqwest::blocking::Client,
    list: &str,
) -> Result<String, String> {
    fetch_gbk_realtime_data(
        http,
        sina_realtime_url(list),
        "https://finance.sina.com.cn",
        "新浪",
    )
}

fn fetch_tencent_real_time_data(
    http: &reqwest::blocking::Client,
    list: &str,
) -> Result<String, String> {
    fetch_gbk_realtime_data(
        http,
        tencent_realtime_url(list),
        "https://gu.qq.com",
        "腾讯",
    )
}

fn parse_tencent_datetime(raw: &str) -> Result<(String, String), String> {
    let digits: String = raw.chars().filter(|ch| ch.is_ascii_digit()).collect();
    if digits.len() < 14 {
        return Err(format!("腾讯datetime字段格式错误: {raw}"));
    }

    Ok((
        digits[0..8].to_string(),
        format!("{}:{}:{}", &digits[8..10], &digits[10..12], &digits[12..14]),
    ))
}

fn parse_sina_quote_text(raw: &str) -> Result<Vec<SinaQuote>, String> {
    let mut quotes = Vec::new();

    for line in raw.lines() {
        if let Some(quote) = (|line: &str| -> Result<Option<SinaQuote>, String> {
            let line = line.trim();
            if line.is_empty() {
                return Ok(None);
            }

            let (left, right) = line
                .split_once("=\"")
                .ok_or_else(|| format!("行情行格式错误，缺少 =\": {line}"))?;

            let symbol = left
                .strip_prefix("var hq_str_")
                .ok_or_else(|| format!("行情行前缀错误: {left}"))?;

            let payload = right
                .strip_suffix("\";")
                .ok_or_else(|| format!("行情行结尾错误: {right}"))?;

            if payload.is_empty() {
                return Ok(None);
            }

            let fields: Vec<&str> = payload.split(',').collect();
            if fields.len() < 32 {
                return Err(format!("字段数量不足: {symbol}, len={}", fields.len()));
            }

            let ts_code = (|sina_code: &str| -> Result<String, String> {
                if let Some(code) = sina_code.strip_prefix("sh") {
                    return Ok(format!("{code}.SH"));
                }

                if let Some(code) = sina_code.strip_prefix("sz") {
                    return Ok(format!("{code}.SZ"));
                }

                if let Some(code) = sina_code.strip_prefix("bj") {
                    return Ok(format!("{code}.BJ"));
                }
                Err(format!("无法识别的新浪symbol: {sina_code}"))
            })(symbol)?;
            let name = fields[0].to_string();
            let open = parse_f64_field(&fields, 1, "open")?;
            let pre_close = parse_f64_field(&fields, 2, "pre_close")?;
            let price = parse_f64_field(&fields, 3, "price")?;
            let high = parse_f64_field(&fields, 4, "high")?;
            let low = parse_f64_field(&fields, 5, "low")?;
            let vol = parse_f64_field(&fields, 8, "volume")? / 100.0;
            let amount = parse_f64_field(&fields, 9, "amount")?;
            let date = fields[30].to_string();
            let time = fields[31].to_string();
            let change_pct = {
                if pre_close > 0.0 {
                    Some((price / pre_close - 1.0) * 100.0)
                } else {
                    None
                }
            };

            Ok(Some(SinaQuote {
                date,
                time,
                ts_code,
                name,
                open,
                high,
                low,
                pre_close,
                price,
                vol,
                amount,
                change_pct,
            }))
        })(line)?
        {
            quotes.push(quote);
        }
    }

    Ok(quotes)
}

fn parse_tencent_quote_text(raw: &str) -> Result<Vec<TencentQuote>, String> {
    let mut quotes = Vec::new();

    for segment in raw.split(';') {
        if let Some(quote) = (|segment: &str| -> Result<Option<TencentQuote>, String> {
            let segment = segment.trim();
            if segment.is_empty() {
                return Ok(None);
            }

            let (left, right) = segment
                .split_once("=\"")
                .ok_or_else(|| format!("腾讯行情段格式错误，缺少 =\": {segment}"))?;

            let symbol = left
                .trim()
                .strip_prefix("v_")
                .ok_or_else(|| format!("腾讯行情段前缀错误: {left}"))?;

            let payload = right
                .strip_suffix('"')
                .ok_or_else(|| format!("腾讯行情段结尾错误: {right}"))?;

            if payload.is_empty() {
                return Ok(None);
            }

            let fields: Vec<&str> = payload.split('~').collect();
            if fields.len() <= 49 {
                return Ok(None);
            }

            let ts_code = (|tencent_code: &str| -> Result<String, String> {
                if let Some(code) = tencent_code.strip_prefix("sh") {
                    return Ok(format!("{code}.SH"));
                }

                if let Some(code) = tencent_code.strip_prefix("sz") {
                    return Ok(format!("{code}.SZ"));
                }

                if let Some(code) = tencent_code.strip_prefix("bj") {
                    return Ok(format!("{code}.BJ"));
                }
                Err(format!("无法识别的腾讯symbol: {tencent_code}"))
            })(symbol)?;
            let name = fields[1].to_string();
            let price = parse_f64_field(&fields, 3, "now")?;
            let pre_close = parse_f64_field(&fields, 4, "close")?;
            let open = parse_f64_field(&fields, 5, "open")?;
            let high = parse_f64_field(&fields, 33, "high")?;
            let low = parse_f64_field(&fields, 34, "low")?;
            let raw_vol = parse_f64_field(&fields, 36, "volume_hand")?;
            let amount = parse_tencent_amount(&fields)?;
            let is_index = fields.get(61).map(|v| v.trim()) == Some("ZS");
            let vol = if !is_index && price > 0.0 && raw_vol > 0.0 && amount > 0.0 {
                let shares_per_unit =
                    intraday::infer_shares_per_volume_unit(price, raw_vol, amount);
                raw_vol * (shares_per_unit / 100.0)
            } else {
                raw_vol
            };
            let change_pct = parse_optional_f64_field(&fields, 32, "change_pct")?;
            let volume_ratio = parse_optional_f64_field(&fields, 49, "volume_ratio")?;
            let avg_price = parse_optional_f64_field(&fields, 51, "avg_price")?;
            let datetime = fields
                .get(30)
                .ok_or_else(|| format!("字段缺失: datetime, {symbol}"))?;
            let (date, time) = parse_tencent_datetime(datetime)?;

            Ok(Some(TencentQuote {
                date,
                time,
                ts_code,
                name,
                open,
                high,
                low,
                pre_close,
                price,
                vol,
                amount,
                change_pct,
                volume_ratio,
                avg_price,
            }))
        })(segment)?
        {
            quotes.push(quote);
        }
    }

    Ok(quotes)
}

pub fn fetch_sina_quotes(
    http: &reqwest::blocking::Client,
    ts_codes: &[String],
    batch_size: usize,
) -> Result<Vec<SinaQuote>, String> {
    let batches = sina_list_build(ts_codes, batch_size)?;
    let mut all_quotes = Vec::new();

    for batch in &batches {
        let raw = fetch_sina_real_time_data(http, batch)?;
        let quotes = parse_sina_quote_text(&raw)?;
        all_quotes.extend(quotes);
    }

    Ok(all_quotes)
}

pub fn fetch_sina_index_quotes(
    http: &reqwest::blocking::Client,
    index_ts_codes: &[String],
    batch_size: usize,
) -> Result<Vec<SinaQuote>, String> {
    fetch_sina_quotes(http, index_ts_codes, batch_size)
}

pub fn fetch_default_sina_index_quotes(
    http: &reqwest::blocking::Client,
) -> Result<Vec<SinaQuote>, String> {
    let index_ts_codes = default_realtime_index_ts_codes();
    fetch_sina_index_quotes(http, &index_ts_codes, DEFAULT_REALTIME_INDEX_TS_CODES.len())
}

pub fn fetch_tencent_quotes(
    http: &reqwest::blocking::Client,
    ts_codes: &[String],
    batch_size: usize,
) -> Result<Vec<TencentQuote>, String> {
    let batches = tencent_list_build(ts_codes, batch_size)?;
    let mut all_quotes = Vec::new();

    for batch in &batches {
        let raw = fetch_tencent_real_time_data(http, batch)?;
        let quotes = parse_tencent_quote_text(&raw)?;
        all_quotes.extend(quotes);
    }

    Ok(all_quotes)
}

pub fn fetch_tencent_index_quotes(
    http: &reqwest::blocking::Client,
    index_ts_codes: &[String],
    batch_size: usize,
) -> Result<Vec<TencentQuote>, String> {
    fetch_tencent_quotes(http, index_ts_codes, batch_size)
}

pub fn fetch_default_tencent_index_quotes(
    http: &reqwest::blocking::Client,
) -> Result<Vec<TencentQuote>, String> {
    let index_ts_codes = default_realtime_index_ts_codes();
    fetch_tencent_index_quotes(http, &index_ts_codes, DEFAULT_REALTIME_INDEX_TS_CODES.len())
}

pub fn fetch_sina_quotes_parallel(
    http: &reqwest::blocking::Client,
    ts_codes: &[String],
    batch_size: usize,
) -> Result<Vec<SinaQuote>, String> {
    let batches = sina_list_build(ts_codes, batch_size)?;
    let grouped_quotes = batches
        .par_iter()
        .map(|batch| {
            let raw = fetch_sina_real_time_data(http, batch)?;
            parse_sina_quote_text(&raw)
        })
        .collect::<Result<Vec<_>, String>>()?;

    Ok(grouped_quotes.into_iter().flatten().collect())
}

pub fn fetch_tencent_quotes_parallel(
    http: &reqwest::blocking::Client,
    ts_codes: &[String],
    batch_size: usize,
) -> Result<Vec<TencentQuote>, String> {
    let batches = tencent_list_build(ts_codes, batch_size)?;
    let grouped_quotes = batches
        .par_iter()
        .map(|batch| {
            let raw = fetch_tencent_real_time_data(http, batch)?;
            parse_tencent_quote_text(&raw)
        })
        .collect::<Result<Vec<_>, String>>()?;

    Ok(grouped_quotes.into_iter().flatten().collect())
}

pub fn ts_code_to_wscn_code(ts_code: &str) -> Result<String, String> {
    let (code, exchange) = ts_code
        .trim()
        .split_once('.')
        .ok_or_else(|| format!("股票代码格式错误: {ts_code}"))?;
    if code.len() != 6 || !code.bytes().all(|b| b.is_ascii_digit()) {
        return Err(format!("股票代码部分不是6位数字: {ts_code}"));
    }
    match exchange.to_ascii_uppercase().as_str() {
        "SH" => Ok(format!("{code}.SS")),
        "SZ" => Ok(format!("{code}.SZ")),
        _ => Err(format!("华尔街见闻实时行情仅支持沪深市场: {ts_code}")),
    }
}

fn wscn_code_to_ts_code(prod_code: &str) -> Option<String> {
    let (code, market) = prod_code.trim().split_once('.')?;
    if code.len() != 6 || !code.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    match market.to_ascii_uppercase().as_str() {
        "SS" => Some(format!("{code}.SH")),
        "SZ" => Some(format!("{code}.SZ")),
        _ => None,
    }
}

pub fn parse_wscn_quote_json(raw: &str) -> Result<Vec<TencentQuote>, String> {
    let root: serde_json::Value =
        serde_json::from_str(raw).map_err(|e| format!("解析华尔街见闻实时行情 JSON 失败: {e}"))?;
    if root.get("code").and_then(serde_json::Value::as_i64) != Some(20000) {
        return Err(format!("华尔街见闻实时行情业务错误: {}", root["code"]));
    }
    let fields = root["data"]["fields"]
        .as_array()
        .ok_or("华尔街见闻实时行情缺少 fields")?;
    let idx = |name: &str| fields.iter().position(|v| v.as_str() == Some(name));
    let name_idx = idx("prod_name");
    let price_idx = idx("last_px").ok_or("华尔街见闻实时行情缺少 last_px")?;
    let open_idx = idx("open_px");
    let high_idx = idx("high_px");
    let low_idx = idx("low_px");
    let pre_close_idx = idx("preclose_px");
    let pct_idx = idx("px_change_rate");
    let vol_idx = idx("turnover_volume");
    let amt_idx = idx("turnover_value");
    let time_idx = idx("update_time").ok_or("华尔街见闻实时行情缺少 update_time")?;

    let snapshot = root["data"]["snapshot"]
        .as_object()
        .ok_or("华尔街见闻实时行情缺少 snapshot")?;
    let tz = chrono::FixedOffset::east_opt(8 * 3600).expect("valid China offset");
    let mut quotes = Vec::with_capacity(snapshot.len());

    for (prod_code, entry) in snapshot {
        let Some(ts_code) = wscn_code_to_ts_code(prod_code) else {
            continue;
        };
        let Some(arr) = entry.as_array() else {
            continue;
        };
        let Some(price) = parse_json_f64(arr.get(price_idx)).filter(|v| *v >= 0.0) else {
            continue;
        };
        let Some(ts_sec) = arr
            .get(time_idx)
            .and_then(serde_json::Value::as_i64)
            .filter(|v| *v > 1_000_000)
        else {
            continue;
        };
        let Some(dt) = chrono::DateTime::from_timestamp(ts_sec, 0) else {
            continue;
        };
        let local = dt.with_timezone(&tz);
        let date = local.format("%Y%m%d").to_string();
        let time = local.format("%H:%M:%S").to_string();

        let name = name_idx
            .and_then(|i| arr.get(i))
            .and_then(serde_json::Value::as_str)
            .unwrap_or("")
            .to_string();
        let open = open_idx
            .and_then(|i| parse_json_f64(arr.get(i)))
            .unwrap_or(0.0);
        let high = high_idx
            .and_then(|i| parse_json_f64(arr.get(i)))
            .unwrap_or(0.0);
        let low = low_idx
            .and_then(|i| parse_json_f64(arr.get(i)))
            .unwrap_or(0.0);
        let pre_close = pre_close_idx
            .and_then(|i| parse_json_f64(arr.get(i)))
            .unwrap_or(0.0);
        let vol_shares = vol_idx
            .and_then(|i| parse_json_f64(arr.get(i)))
            .filter(|v| *v >= 0.0)
            .unwrap_or(0.0);
        let amount = amt_idx
            .and_then(|i| parse_json_f64(arr.get(i)))
            .filter(|v| *v >= 0.0)
            .unwrap_or(0.0);
        let vol = vol_shares / 100.0;
        let avg_price = (vol_shares > 0.0 && amount > 0.0)
            .then(|| amount / vol_shares)
            .filter(|v| v.is_finite() && *v > 0.0);
        let change_pct = pct_idx
            .and_then(|i| parse_json_f64(arr.get(i)))
            .or_else(|| {
                (pre_close > 0.0 && price > 0.0).then(|| (price - pre_close) / pre_close * 100.0)
            });

        quotes.push(TencentQuote {
            date,
            time,
            ts_code,
            name,
            open,
            high,
            low,
            pre_close,
            price,
            vol,
            amount,
            change_pct,
            volume_ratio: None,
            avg_price,
        });
    }

    Ok(quotes)
}

pub fn fetch_wscn_quotes(
    http: &reqwest::blocking::Client,
    ts_codes: &[String],
    batch_size: usize,
) -> Result<Vec<TencentQuote>, String> {
    if batch_size == 0 {
        return Err("batch_size不能为0".to_string());
    }
    let mut prod_codes = Vec::with_capacity(ts_codes.len());
    for ts_code in ts_codes {
        prod_codes.push(ts_code_to_wscn_code(ts_code)?);
    }
    let mut quotes = Vec::with_capacity(ts_codes.len());
    for chunk in prod_codes.chunks(batch_size) {
        let joined = chunk.join(",");
        let raw = http
            .get("https://api-ddc-wscn.awtmt.com/market/real")
            .header(
                "User-Agent",
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
            )
            .query(&[
                ("prod_code", joined.as_str()),
                (
                    "fields",
                    "prod_name,last_px,open_px,high_px,low_px,preclose_px,px_change_rate,turnover_volume,turnover_value,update_time",
                ),
            ])
            .send()
            .map_err(|e| format!("请求华尔街见闻实时行情失败: {e}"))?
            .error_for_status()
            .map_err(|e| format!("华尔街见闻实时行情返回HTTP错误: {e}"))?
            .text()
            .map_err(|e| format!("读取华尔街见闻实时行情响应失败: {e}"))?;
        quotes.extend(parse_wscn_quote_json(&raw)?);
    }
    Ok(quotes)
}

#[derive(Debug, Clone, Serialize)]
pub struct TencentDailyKlineBar {
    pub trade_date: String,
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
    pub vol: f64,
    pub amount: Option<f64>,
    pub tor: Option<f64>,
}

fn parse_json_f64(value: Option<&serde_json::Value>) -> Option<f64> {
    match value? {
        serde_json::Value::Number(num) => num.as_f64().filter(|v| v.is_finite()),
        serde_json::Value::String(text) => {
            let trimmed = text.trim();
            if trimmed.is_empty() {
                None
            } else {
                trimmed.parse::<f64>().ok().filter(|v| v.is_finite())
            }
        }
        _ => None,
    }
}

pub fn fetch_tencent_daily_kline(
    http: &reqwest::blocking::Client,
    ts_code: &str,
    limit: usize,
) -> Result<Vec<TencentDailyKlineBar>, String> {
    let symbol = ts_code_to_tencent_code(ts_code)?;
    let count = limit.clamp(30, 800);
    let url = format!(
        "https://proxy.finance.qq.com/ifzqgtimg/appstock/app/newfqkline/get?param={symbol},day,,,{count},qfq"
    );
    let response = http
        .get(&url)
        .header("Accept", "application/json, text/plain, */*")
        .header("Referer", "https://gu.qq.com/")
        .header(
            "User-Agent",
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
        )
        .send()
        .map_err(|e| format!("请求腾讯日K接口失败({ts_code}): {e}"))?;
    let status = response.status();
    if !status.is_success() {
        return Err(format!("腾讯日K接口返回异常状态({ts_code}): {status}"));
    }
    let body = response
        .text()
        .map_err(|e| format!("读取腾讯日K响应失败({ts_code}): {e}"))?;
    let payload: serde_json::Value = serde_json::from_str(&body)
        .map_err(|e| format!("解析腾讯日K JSON 失败({ts_code}): {e}"))?;
    let symbol_node = payload
        .get("data")
        .and_then(|data| data.get(&symbol))
        .ok_or_else(|| format!("腾讯日K响应缺少标的节点: {symbol}"))?;
    let rows = symbol_node
        .get("day")
        .or_else(|| symbol_node.get("qfqday"))
        .and_then(|value| value.as_array())
        .ok_or_else(|| format!("腾讯日K响应缺少日线数组: {symbol}"))?;

    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        let Some(fields) = row.as_array() else {
            continue;
        };
        let Some(raw_date) = fields.first().and_then(|v| v.as_str()) else {
            continue;
        };
        let trade_date: String = raw_date.chars().filter(|ch| ch.is_ascii_digit()).collect();
        if trade_date.len() != 8 {
            continue;
        }
        let (Some(open), Some(close), Some(high), Some(low)) = (
            parse_json_f64(fields.get(1)),
            parse_json_f64(fields.get(2)),
            parse_json_f64(fields.get(3)),
            parse_json_f64(fields.get(4)),
        ) else {
            continue;
        };
        let vol = parse_json_f64(fields.get(5)).unwrap_or(0.0);
        let tor = parse_json_f64(fields.get(7));
        let amount = parse_json_f64(fields.get(8)).map(|wan| wan * 10.0);
        out.push(TencentDailyKlineBar {
            trade_date,
            open,
            high,
            low,
            close,
            vol,
            amount,
            tor,
        });
    }

    if out.is_empty() {
        return Err(format!("腾讯日K接口未返回有效K线数据: {ts_code}"));
    }

    Ok(out)
}

pub fn default_realtime_index_ts_codes() -> Vec<String> {
    DEFAULT_REALTIME_INDEX_TS_CODES
        .iter()
        .map(|ts_code| (*ts_code).to_string())
        .collect()
}

pub async fn fetch_sina_quotes_async(
    http: &reqwest::Client,
    ts_codes: &[String],
    batch_size: usize,
) -> Result<Vec<SinaQuote>, String> {
    let batches = sina_list_build(ts_codes, batch_size)?;
    let mut all_quotes = Vec::new();

    for batch in &batches {
        let raw = async {
            let list = batch.as_str();
            let response = http
                .get(sina_realtime_url(list))
                .header("Accept", "*/*")
                .header("Accept-Language", "zh-CN,zh;q=0.9,en;q=0.8")
                .header("Connection", "keep-alive")
                .header("Referer", "https://finance.sina.com.cn")
                .header("User-Agent", "Mozilla/5.0")
                .send()
                .await
                .map_err(|e| format!("请求新浪失败: {e}"))?
                .error_for_status()
                .map_err(|e| format!("新浪实时行情返回HTTP错误: {e}"))?;

            let bytes = response
                .bytes()
                .await
                .map_err(|e| format!("读取新浪响应字节失败: {e}"))?;

            let (text, _, had_err) = GBK.decode(&bytes);
            if had_err {
                return Err("新浪响应按GBK解码时出现乱码".to_string());
            }
            Ok(text.into_owned())
        }
        .await?;
        let quotes = parse_sina_quote_text(&raw)?;
        all_quotes.extend(quotes);
    }

    Ok(all_quotes)
}

pub async fn fetch_sina_index_quotes_async(
    http: &reqwest::Client,
    index_ts_codes: &[String],
    batch_size: usize,
) -> Result<Vec<SinaQuote>, String> {
    fetch_sina_quotes_async(http, index_ts_codes, batch_size).await
}

pub async fn fetch_default_sina_index_quotes_async(
    http: &reqwest::Client,
) -> Result<Vec<SinaQuote>, String> {
    let index_ts_codes = default_realtime_index_ts_codes();
    fetch_sina_index_quotes_async(http, &index_ts_codes, DEFAULT_REALTIME_INDEX_TS_CODES.len())
        .await
}

pub async fn fetch_tencent_quotes_async(
    http: &reqwest::Client,
    ts_codes: &[String],
    batch_size: usize,
) -> Result<Vec<TencentQuote>, String> {
    let batches = tencent_list_build(ts_codes, batch_size)?;
    let mut all_quotes = Vec::new();

    for batch in &batches {
        let raw = async {
            let list = batch.as_str();
            let response = http
                .get(tencent_realtime_url(list))
                .header("Accept", "*/*")
                .header("Accept-Language", "zh-CN,zh;q=0.9,en;q=0.8")
                .header("Connection", "keep-alive")
                .header("Referer", "https://gu.qq.com")
                .header("User-Agent", "Mozilla/5.0")
                .send()
                .await
                .map_err(|e| format!("请求腾讯失败: {e}"))?
                .error_for_status()
                .map_err(|e| format!("腾讯实时行情返回HTTP错误: {e}"))?;

            let bytes = response
                .bytes()
                .await
                .map_err(|e| format!("读取腾讯响应字节失败: {e}"))?;

            let (text, _, had_err) = GBK.decode(&bytes);
            if had_err {
                return Err("腾讯响应按GBK解码时出现乱码".to_string());
            }
            Ok(text.into_owned())
        }
        .await?;
        let quotes = parse_tencent_quote_text(&raw)?;
        all_quotes.extend(quotes);
    }

    Ok(all_quotes)
}

pub async fn fetch_tencent_index_quotes_async(
    http: &reqwest::Client,
    index_ts_codes: &[String],
    batch_size: usize,
) -> Result<Vec<TencentQuote>, String> {
    fetch_tencent_quotes_async(http, index_ts_codes, batch_size).await
}

pub async fn fetch_default_tencent_index_quotes_async(
    http: &reqwest::Client,
) -> Result<Vec<TencentQuote>, String> {
    let index_ts_codes = default_realtime_index_ts_codes();
    fetch_tencent_index_quotes_async(http, &index_ts_codes, DEFAULT_REALTIME_INDEX_TS_CODES.len())
        .await
}

#[cfg(test)]
mod tests {
    use super::*;

    fn assert_close(left: f64, right: f64) {
        assert!((left - right).abs() < 1e-6, "left={left}, right={right}");
    }

    #[test]
    fn ts_code_conversion_and_batching() {
        assert_eq!(ts_code_to_sina_code("600000.SH").unwrap(), "sh600000");
        assert_eq!(ts_code_to_sina_code(" 000001.sz ").unwrap(), "sz000001");
        assert_eq!(ts_code_to_sina_code("920002.BJ").unwrap(), "bj920002");

        for invalid in [
            "600000.HK",
            "60000.SH",
            "6000001.SH",
            "60000a.SH",
            "600000SH",
        ] {
            assert!(ts_code_to_sina_code(invalid).is_err(), "{invalid}");
        }

        let codes = vec![
            "600000.SH".to_string(),
            "000001.SZ".to_string(),
            "920002.BJ".to_string(),
        ];
        assert_eq!(
            sina_list_build(&codes, 2).unwrap(),
            vec!["sh600000,sz000001", "bj920002"]
        );
        assert!(sina_list_build(&codes, 0).is_err());
        assert!(sina_list_build(&["600000.HK".to_string()], 2).is_err());
    }

    #[test]
    fn parse_sina_quote_text_handles_valid_payload_zero_pre_close_and_malformed_lines() {
        let raw = concat!(
            r#"var hq_str_sh000001="上证指数,3979.7057,3993.2258,3987.0147,3997.4777,3958.4371,0,0,568545244,1185554610734,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,2026-06-11,15:30:39,00,";"#,
            "\n",
            r#"var hq_str_sz000001="";"#,
            "\n",
            r#"var hq_str_bj920002="新股,10.0,0.0,12.0,12.5,9.5,0,0,1000,12000,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,2026-06-11,15:00:00,00,";"#
        );

        let quotes = parse_sina_quote_text(raw).expect("sina quotes should parse");
        assert_eq!(quotes.len(), 2);

        let index = &quotes[0];
        assert_eq!(index.ts_code, "000001.SH");
        assert_eq!(index.name, "上证指数");
        assert_eq!(index.date, "2026-06-11");
        assert_eq!(index.time, "15:30:39");
        assert_eq!(index.open, 3979.7057);
        assert_eq!(index.pre_close, 3993.2258);
        assert_eq!(index.price, 3987.0147);
        assert_eq!(index.high, 3997.4777);
        assert_eq!(index.low, 3958.4371);
        assert_close(index.vol, 5685452.44);
        assert_eq!(index.amount, 1185554610734.0);
        assert_close(index.change_pct.unwrap(), -0.15554091631883038);

        assert_eq!(quotes[1].ts_code, "920002.BJ");
        assert_eq!(quotes[1].change_pct, None);

        for malformed in [
            r#"invalid line without equals"#,
            r#"let hq_str_sh000001="a,b";"#,
            r#"var hq_str_sh000001="missing_ending""#,
            r#"var hq_str_sh000001="too,few,fields";"#,
            r#"var hq_str_hk00700="腾讯,1,1,1,1,1,0,0,100,100,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,2026-06-11,15:00:00";"#,
        ] {
            assert!(parse_sina_quote_text(malformed).is_err(), "{malformed}");
        }
    }

    #[test]
    fn parse_tencent_quote_text_parses_index_stock_and_skips_short_payloads() {
        let raw = concat!(
            r#"v_sh000001="1~上证指数~000001~3987.01~3993.23~3979.71~568545244~0~0~0.00~0~0.00~0~0.00~0~0.00~0~0.00~0~0.00~0~0.00~0~0.00~0~0.00~0~0.00~0~~20260611161416~-6.22~-0.16~3997.48~3958.44~3987.01/568545244/1185554610734~568545244~118555461~1.18~17.64~~3997.48~3958.44~0.98~616427.60~664964.51~0.00~-1~-1~0.91~0~3978.73~~~~~~118555461.0734~0.0000~0~ ~ZS~0.46~-1.74~~~~4258.86~3347.65~-2.72~-4.57~-2.65~4818965090870~~0.56~4.19~4818965090870~~~17.19~0.03~~CNY~0~~0.00~0~";"#,
            r#"v_sz000002=""; v_sz000003="51~万科A";"#,
            r#"v_sz000001="51~平安银行~000001~11.30~11.32~11.32~1156222~588658~567564~11.29~4714~11.28~6097~11.27~4340~11.26~5332~11.25~3510~11.30~1337~11.31~5129~11.32~12922~11.33~8979~11.34~9660~~20260611161409~-0.02~-0.18~11.39~11.25~11.30/1156222/1308133972~1156222~130813~0.60~5.09~~11.39~11.25~1.24~2192.83~2192.87~0.47~12.45~10.19~1.02~-14034~11.31~3.77~5.14~~~0.39~130813.3972~0.0000~0~ ~GP-A~-0.96~4.44~5.29~7.91~0.71~13.09~10.43~6.00~2.26~3.39~19405600653~19405918198~-22.63~-1.43~19405600653~~~0.43~0.00~~CNY~0~~11.35~-15597~";"#
        );

        let quotes = parse_tencent_quote_text(raw).expect("tencent quotes should parse");
        assert_eq!(quotes.len(), 2);

        let index = &quotes[0];
        assert_eq!(index.ts_code, "000001.SH");
        assert_eq!(index.name, "上证指数");
        assert_eq!(index.date, "20260611");
        assert_eq!(index.time, "16:14:16");
        assert_eq!(index.vol, 568545244.0);
        assert_eq!(index.amount, 1185554610734.0);
        assert_eq!(index.change_pct, Some(-0.16));
        assert_eq!(index.volume_ratio, Some(0.91));
        assert_eq!(index.avg_price, Some(3978.73));

        let stock = &quotes[1];
        assert_eq!(stock.ts_code, "000001.SZ");
        assert_eq!(stock.name, "平安银行");
        assert_eq!(stock.price, 11.30);
        assert_eq!(stock.pre_close, 11.32);
        assert_eq!(stock.open, 11.32);
        assert_eq!(stock.high, 11.39);
        assert_eq!(stock.low, 11.25);
        assert_eq!(stock.vol, 1156222.0);
        assert_eq!(stock.amount, 1308133972.0);
        assert_eq!(stock.volume_ratio, Some(1.02));
        assert_eq!(stock.avg_price, Some(11.31));

        let compatible = stock.clone().into_sina_quote();
        assert_eq!(compatible.ts_code, "000001.SZ");
        assert_eq!(compatible.amount, 1308133972.0);
    }

    #[test]
    fn parse_tencent_quote_text_normalizes_star_market_share_volume_to_hands() {
        let mut fields = vec![""; 62];
        fields[1] = "中芯国际";
        fields[3] = "111.60";
        fields[4] = "114.00";
        fields[5] = "115.60";
        fields[30] = "20261223150000";
        fields[32] = "-2.11";
        fields[33] = "115.80";
        fields[34] = "111.00";
        fields[36] = "33122288";
        fields[37] = "376227";
        fields[49] = "1.10";
        fields[51] = "113.59";
        fields[57] = "376227.3196";
        fields[61] = "GP-A";

        let raw = format!(r#"v_sh688981="{}";"#, fields.join("~"));
        let quotes = parse_tencent_quote_text(&raw).unwrap();
        assert_eq!(quotes.len(), 1);
        assert!((quotes[0].vol - 331222.88).abs() < 1e-6);
        assert!((quotes[0].amount - 3762273196.0).abs() < 1e-6);
    }

    #[test]
    fn parse_tencent_quote_text_amount_fallback_and_malformed_rejection() {
        let mut fields = vec![""; 58];
        fields[1] = "平安银行";
        fields[3] = "11.30";
        fields[4] = "11.32";
        fields[5] = "11.32";
        fields[30] = "20260611161409";
        fields[32] = "-0.18";
        fields[33] = "11.39";
        fields[34] = "11.25";
        fields[35] = "11.30/1156222/1308133972";
        fields[36] = "1156222";
        fields[37] = "130813";
        fields[49] = "1.02";
        fields[51] = "11.31";

        // Field 57 empty -> falls back to field 35 summary amount (in yuan).
        let raw_summary = format!(r#"v_sz000001="{}";"#, fields.join("~"));
        let summary_quotes = parse_tencent_quote_text(&raw_summary).unwrap();
        assert_eq!(summary_quotes[0].amount, 1308133972.0);

        // Field 57 zero and field 35 missing amount -> falls back to field 37 (in 10k yuan).
        fields[57] = "0";
        fields[35] = "11.30/1156222/";
        let raw_integer = format!(r#"v_sz000001="{}";"#, fields.join("~"));
        let integer_quotes = parse_tencent_quote_text(&raw_integer).unwrap();
        assert_eq!(integer_quotes[0].amount, 1308130000.0);

        // Malformed datetime and unknown market prefix are rejected.
        fields[30] = "20260611";
        assert!(
            parse_tencent_quote_text(&format!(r#"v_sz000001="{}";"#, fields.join("~"))).is_err()
        );
        fields[30] = "20260611161409";
        assert!(
            parse_tencent_quote_text(&format!(r#"v_hk00700="{}";"#, fields.join("~"))).is_err()
        );

        for malformed in [
            r#"invalid segment"#,
            r#"x_sz000001="payload";"#,
            r#"v_sz000001="missing_quote;"#,
        ] {
            assert!(parse_tencent_quote_text(malformed).is_err(), "{malformed}");
        }
    }

    #[test]
    fn parse_wscn_quote_json_normalizes_sh_sz_and_skips_bj() {
        let raw = r#"{
            "code": 20000,
            "data": {
                "fields": ["prod_name", "last_px", "open_px", "high_px", "low_px", "preclose_px", "px_change_rate", "turnover_volume", "turnover_value", "update_time"],
                "snapshot": {
                    "600519.SS": ["贵州茅台", 1528.0, 1531.03, 1548.58, 1519.0, 1531.49, -0.23, 2772700, 4248801400.0, 1798441200],
                    "430047.BJ": ["诺思兰德", 14.1, 14.2, 14.36, 13.91, 14.02, 0.57, 405741, 5753104.01, 1671174298]
                }
            }
        }"#;
        let quotes = parse_wscn_quote_json(raw).unwrap();
        assert_eq!(quotes.len(), 1);
        assert_eq!(quotes[0].ts_code, "600519.SH");
        assert_eq!(quotes[0].date, "20261228");
        assert_eq!(quotes[0].time, "15:00:00");
        assert!((quotes[0].vol - 27727.0).abs() < 1e-6);
        assert!((quotes[0].avg_price.unwrap() - 4248801400.0 / 2772700.0).abs() < 1e-6);
        assert_eq!(quotes[0].volume_ratio, None);
        assert!(ts_code_to_wscn_code("430047.BJ").is_err());
    }
}
