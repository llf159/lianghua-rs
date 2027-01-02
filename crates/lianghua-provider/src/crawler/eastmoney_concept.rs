use std::collections::HashSet;
use std::thread;
use std::time::Duration;

use rayon::prelude::*;
use serde::Serialize;

fn fetch_em_text_with_retry(
    http: &reqwest::blocking::Client,
    url: &str,
    label: &str,
) -> Result<String, String> {
    let mut last_err = String::new();
    for attempt in 0..3u64 {
        if attempt > 0 {
            thread::sleep(Duration::from_millis(300 * attempt));
        }
        let resp = http
            .get(url)
            .header(
                "User-Agent",
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
            )
            .header("Referer", "https://quote.eastmoney.com/")
            .send();
        match resp {
            Ok(r) => match r.error_for_status() {
                Ok(ok_r) => match ok_r.text() {
                    Ok(t) => return Ok(t),
                    Err(e) => last_err = format!("读取{label}失败: {e}"),
                },
                Err(e) => last_err = format!("{label} HTTP 错误: {e}"),
            },
            Err(e) => last_err = format!("请求{label}失败: {e}"),
        }
    }
    Err(last_err)
}

#[derive(Debug, Clone, Serialize)]
pub struct EastMoneyConceptPlate {
    pub plate_code: String,
    pub plate_name: String,
    pub change_pct: Option<f64>,
    pub up_count: i64,
    pub down_count: i64,
}

#[derive(Debug, Clone, Serialize)]
pub struct EastMoneyConceptStock {
    pub plate_code: String,
    pub plate_name: String,
    pub ts_code: String,
    pub name: String,
    pub change_pct: Option<f64>,
}

#[derive(Debug, Clone, Serialize)]
pub struct EastMoneyConceptKlineBar {
    pub trade_date: String,
    pub open: f64,
    pub close: f64,
    pub high: f64,
    pub low: f64,
    pub vol: f64,
    pub amount: f64,
    pub pct_chg: Option<f64>,
}

fn em_code_to_ts_code(raw_code: &str) -> Option<String> {
    let digits = raw_code.trim();
    if digits.len() != 6 || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let suffix = match digits.as_bytes()[0] {
        b'6' => "SH",
        b'0' | b'3' => "SZ",
        b'4' | b'8' | b'9' => "BJ",
        _ => return None,
    };
    Some(format!("{digits}.{suffix}"))
}

fn json_f64(value: Option<&serde_json::Value>) -> Option<f64> {
    match value? {
        serde_json::Value::Number(n) => n.as_f64().filter(|v| v.is_finite()),
        serde_json::Value::String(s) => s.trim().parse::<f64>().ok().filter(|v| v.is_finite()),
        _ => None,
    }
}

pub fn parse_em_concept_plates_json(raw: &str) -> Result<(Vec<EastMoneyConceptPlate>, usize), String> {
    let root: serde_json::Value =
        serde_json::from_str(raw).map_err(|e| format!("解析东财概念板块列表 JSON 失败: {e}"))?;
    let data = root.get("data").ok_or("东财概念板块列表缺少 data 字段")?;
    let total = data
        .get("total")
        .and_then(serde_json::Value::as_u64)
        .unwrap_or(0) as usize;
    let Some(diff) = data.get("diff").and_then(serde_json::Value::as_array) else {
        return Ok((Vec::new(), total));
    };

    let mut out = Vec::with_capacity(diff.len());
    for item in diff {
        let Some(plate_code) = item
            .get("f12")
            .and_then(serde_json::Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            continue;
        };
        let Some(plate_name) = item
            .get("f14")
            .and_then(serde_json::Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            continue;
        };
        out.push(EastMoneyConceptPlate {
            plate_code: plate_code.to_string(),
            plate_name: plate_name.to_string(),
            change_pct: json_f64(item.get("f3")),
            up_count: item
                .get("f104")
                .and_then(serde_json::Value::as_i64)
                .unwrap_or(0),
            down_count: item
                .get("f105")
                .and_then(serde_json::Value::as_i64)
                .unwrap_or(0),
        });
    }
    Ok((out, total))
}

pub fn parse_em_plate_stocks_json(
    plate_code: &str,
    plate_name: &str,
    raw: &str,
) -> Result<(Vec<EastMoneyConceptStock>, usize), String> {
    let root: serde_json::Value =
        serde_json::from_str(raw).map_err(|e| format!("解析东财板块成分 JSON 失败({plate_code}): {e}"))?;
    let data = root.get("data").ok_or("东财板块成分缺少 data 字段")?;
    let total = data
        .get("total")
        .and_then(serde_json::Value::as_u64)
        .unwrap_or(0) as usize;
    let Some(diff) = data.get("diff").and_then(serde_json::Value::as_array) else {
        return Ok((Vec::new(), total));
    };

    let mut out = Vec::with_capacity(diff.len());
    for item in diff {
        let Some(raw_code) = item.get("f12").and_then(serde_json::Value::as_str) else {
            continue;
        };
        let Some(ts_code) = em_code_to_ts_code(raw_code) else {
            continue;
        };
        let name = item
            .get("f14")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("")
            .trim()
            .to_string();
        out.push(EastMoneyConceptStock {
            plate_code: plate_code.to_string(),
            plate_name: plate_name.to_string(),
            ts_code,
            name,
            change_pct: json_f64(item.get("f3")),
        });
    }
    Ok((out, total))
}

pub fn parse_em_concept_kline_json(raw: &str) -> Result<Vec<EastMoneyConceptKlineBar>, String> {
    let root: serde_json::Value =
        serde_json::from_str(raw).map_err(|e| format!("解析东财概念历史K线 JSON 失败: {e}"))?;
    let Some(klines) = root
        .get("data")
        .and_then(|d| d.get("klines"))
        .and_then(serde_json::Value::as_array)
    else {
        return Ok(Vec::new());
    };

    let mut out = Vec::with_capacity(klines.len());
    for row in klines {
        let Some(line) = row.as_str() else {
            continue;
        };
        let parts: Vec<&str> = line.split(',').collect();
        if parts.len() < 7 {
            continue;
        }
        let trade_date: String = parts[0].chars().filter(|c| c.is_ascii_digit()).collect();
        if trade_date.len() != 8 {
            continue;
        }
        let (Ok(open), Ok(close), Ok(high), Ok(low), Ok(vol), Ok(amount)) = (
            parts[1].parse::<f64>(),
            parts[2].parse::<f64>(),
            parts[3].parse::<f64>(),
            parts[4].parse::<f64>(),
            parts[5].parse::<f64>(),
            parts[6].parse::<f64>(),
        ) else {
            continue;
        };
        let pct_chg = parts.get(7).and_then(|s| s.parse::<f64>().ok());
        out.push(EastMoneyConceptKlineBar {
            trade_date,
            open,
            close,
            high,
            low,
            vol,
            amount,
            pct_chg,
        });
    }
    Ok(out)
}

pub fn fetch_em_concept_plates(
    http: &reqwest::blocking::Client,
) -> Result<Vec<EastMoneyConceptPlate>, String> {
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    let page_size = 100usize;
    for page in 1..=20usize {
        let url = format!(
            "https://push2.eastmoney.com/api/qt/clist/get?pn={page}&pz={page_size}&po=1&np=1&fltt=2&invt=2&fid=f3&fs=m:90+t:3+f:!50&fields=f12,f14,f3,f104,f105"
        );
        let body = fetch_em_text_with_retry(http, &url, &format!("东财概念列表(page={page})"))?;

        let (plates, total) = parse_em_concept_plates_json(&body)?;
        let mut added = 0usize;
        for plate in plates {
            if seen.insert(plate.plate_code.clone()) {
                out.push(plate);
                added += 1;
            }
        }
        if added == 0 || (total > 0 && out.len() >= total) {
            break;
        }
    }
    Ok(out)
}

pub fn fetch_em_plate_stocks(
    http: &reqwest::blocking::Client,
    plate_code: &str,
    plate_name: &str,
) -> Result<Vec<EastMoneyConceptStock>, String> {
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    let page_size = 100usize;
    for page in 1..=20usize {
        let url = format!(
            "https://push2.eastmoney.com/api/qt/clist/get?pn={page}&pz={page_size}&po=1&np=1&fltt=2&invt=2&fid=f3&fs=b:{plate_code}+f:!50&fields=f12,f14,f3"
        );
        let body =
            fetch_em_text_with_retry(http, &url, &format!("东财板块成分({plate_code}, page={page})"))?;

        let (stocks, total) = parse_em_plate_stocks_json(plate_code, plate_name, &body)?;
        let mut added = 0usize;
        for stock in stocks {
            if seen.insert(stock.ts_code.clone()) {
                out.push(stock);
                added += 1;
            }
        }
        if added == 0 || (total > 0 && out.len() >= total) {
            break;
        }
    }
    Ok(out)
}

pub fn fetch_em_concept_kline(
    http: &reqwest::blocking::Client,
    plate_code: &str,
    limit: usize,
) -> Result<Vec<EastMoneyConceptKlineBar>, String> {
    let lmt = limit.clamp(1, 3000);
    let url = format!(
        "https://push2his.eastmoney.com/api/qt/stock/kline/get?secid=90.{plate_code}&fields1=f1,f2,f3&fields2=f51,f52,f53,f54,f55,f56,f57,f59&klt=101&fqt=1&end=20500101&lmt={lmt}"
    );
    let body = fetch_em_text_with_retry(http, &url, &format!("东财概念K线({plate_code})"))?;
    parse_em_concept_kline_json(&body)
}

pub fn fetch_em_all_concept_stocks_parallel(
    http: &reqwest::blocking::Client,
    plates: &[EastMoneyConceptPlate],
) -> Vec<(EastMoneyConceptPlate, Result<Vec<EastMoneyConceptStock>, String>)> {
    plates
        .par_iter()
        .map(|plate| {
            let res = fetch_em_plate_stocks(http, &plate.plate_code, &plate.plate_name);
            (plate.clone(), res)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_em_plate_stocks_and_kline() {
        let plates_raw = r#"{
            "data": {
                "total": 1,
                "diff": [{"f12": "BK0885", "f14": "VPN", "f3": 9.38, "f104": 18, "f105": 1}]
            }
        }"#;
        let (plates, total) = parse_em_concept_plates_json(plates_raw).unwrap();
        assert_eq!(total, 1);
        assert_eq!(plates[0].plate_code, "BK0885");
        assert_eq!(plates[0].up_count, 18);

        let stocks_raw = r#"{
            "data": {
                "total": 2,
                "diff": [
                    {"f12": "300768", "f14": "迪普科技", "f3": 20.01},
                    {"f12": "688158", "f14": "优刻得-W", "f3": 19.99}
                ]
            }
        }"#;
        let (stocks, _) = parse_em_plate_stocks_json("BK0885", "VPN", stocks_raw).unwrap();
        assert_eq!(stocks.len(), 2);
        assert_eq!(stocks[0].ts_code, "300768.SZ");
        assert_eq!(stocks[1].ts_code, "688158.SH");

        let kline_raw = r#"{
            "data": {
                "klines": ["2026-12-25,1158.44,1151.14,1184.99,1144.15,13087885,19138324737.00,-0.63"]
            }
        }"#;
        let bars = parse_em_concept_kline_json(kline_raw).unwrap();
        assert_eq!(bars.len(), 1);
        assert_eq!(bars[0].trade_date, "20261225");
        assert!((bars[0].close - 1151.14).abs() < 1e-6);
        assert!((bars[0].pct_chg.unwrap() - (-0.63)).abs() < 1e-6);
    }
}
