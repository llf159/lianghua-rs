use std::collections::HashSet;
use std::thread;
use std::time::Duration;

use rayon::prelude::*;
use serde::Serialize;

fn fetch_cls_text_with_retry(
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
pub struct ClsConceptPlate {
    pub plate_code: String,
    pub plate_name: String,
    pub change_pct: Option<f64>,
    pub limit_up: i64,
    pub limit_down: i64,
    pub main_fund_diff: Option<f64>,
}

#[derive(Debug, Clone, Serialize)]
pub struct ClsConceptStock {
    pub plate_code: String,
    pub plate_name: String,
    pub ts_code: String,
    pub name: String,
    pub is_core: bool,
    pub weight: Option<f64>,
    pub head_num: Option<i64>,
    pub assoc_desc: String,
    pub change_pct: Option<f64>,
}

fn cls_secu_code_to_ts_code(secu_code: &str) -> Option<String> {
    let trimmed = secu_code.trim().to_ascii_lowercase();
    let (prefix, digits) = if let Some(d) = trimmed.strip_prefix("sh") {
        ("SH", d)
    } else if let Some(d) = trimmed.strip_prefix("sz") {
        ("SZ", d)
    } else if let Some(d) = trimmed.strip_prefix("bj") {
        ("BJ", d)
    } else {
        return None;
    };
    if digits.len() == 6 && digits.bytes().all(|b| b.is_ascii_digit()) {
        Some(format!("{digits}.{prefix}"))
    } else {
        None
    }
}

fn json_f64(value: Option<&serde_json::Value>) -> Option<f64> {
    match value? {
        serde_json::Value::Number(n) => n.as_f64().filter(|v| v.is_finite()),
        serde_json::Value::String(s) => s.trim().parse::<f64>().ok().filter(|v| v.is_finite()),
        _ => None,
    }
}

pub fn parse_cls_plate_list_json(raw: &str) -> Result<(Vec<ClsConceptPlate>, bool), String> {
    let root: serde_json::Value =
        serde_json::from_str(raw).map_err(|e| format!("解析财联社板块列表 JSON 失败: {e}"))?;
    if root.get("code").and_then(serde_json::Value::as_i64) != Some(200) {
        return Err(format!("财联社板块列表业务错误: {}", root["code"]));
    }
    let data = root.get("data").ok_or("财联社板块列表缺少 data 字段")?;
    let is_all = data.get("is_all").and_then(serde_json::Value::as_i64) == Some(1);
    let Some(arr) = data.get("plate_data").and_then(serde_json::Value::as_array) else {
        return Ok((Vec::new(), true));
    };

    let mut out = Vec::with_capacity(arr.len());
    for item in arr {
        let Some(plate_code) = item
            .get("secu_code")
            .and_then(serde_json::Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            continue;
        };
        let Some(plate_name) = item
            .get("secu_name")
            .and_then(serde_json::Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            continue;
        };
        let change_pct = json_f64(item.get("change")).map(|v| v * 100.0);
        let limit_up = item
            .get("limit_up")
            .or_else(|| item.get("limit_up_num"))
            .and_then(serde_json::Value::as_i64)
            .unwrap_or(0);
        let limit_down = item
            .get("limit_down")
            .or_else(|| item.get("limit_down_num"))
            .and_then(serde_json::Value::as_i64)
            .unwrap_or(0);
        let main_fund_diff = json_f64(item.get("main_fund_diff"));

        out.push(ClsConceptPlate {
            plate_code: plate_code.to_string(),
            plate_name: plate_name.to_string(),
            change_pct,
            limit_up,
            limit_down,
            main_fund_diff,
        });
    }
    Ok((out, is_all))
}

pub fn parse_cls_plate_stocks_json(
    plate_code: &str,
    plate_name: &str,
    raw: &str,
) -> Result<Vec<ClsConceptStock>, String> {
    let root: serde_json::Value =
        serde_json::from_str(raw).map_err(|e| format!("解析财联社成分股 JSON 失败({plate_code}): {e}"))?;
    if root.get("code").and_then(serde_json::Value::as_i64) != Some(200) {
        return Err(format!(
            "财联社成分股业务错误({plate_code}): {}",
            root["code"]
        ));
    }
    let Some(arr) = root
        .get("data")
        .and_then(|d| d.get("stocks"))
        .and_then(serde_json::Value::as_array)
    else {
        return Ok(Vec::new());
    };

    let mut out = Vec::with_capacity(arr.len());
    for item in arr {
        let Some(raw_code) = item.get("secu_code").and_then(serde_json::Value::as_str) else {
            continue;
        };
        let Some(ts_code) = cls_secu_code_to_ts_code(raw_code) else {
            continue;
        };
        let name = item
            .get("secu_name")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("")
            .trim()
            .to_string();
        let is_core = item
            .get("is_core")
            .and_then(serde_json::Value::as_i64)
            .unwrap_or(0)
            != 0;
        let weight = json_f64(item.get("weight"));
        let head_num = item.get("head_num").and_then(serde_json::Value::as_i64);
        let assoc_desc = item
            .get("assoc_desc")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("")
            .trim()
            .to_string();
        let change_pct = json_f64(item.get("change")).map(|v| v * 100.0);

        out.push(ClsConceptStock {
            plate_code: plate_code.to_string(),
            plate_name: plate_name.to_string(),
            ts_code,
            name,
            is_core,
            weight,
            head_num,
            assoc_desc,
            change_pct,
        });
    }
    Ok(out)
}

pub fn fetch_cls_concept_plates(
    http: &reqwest::blocking::Client,
    max_pages: usize,
) -> Result<Vec<ClsConceptPlate>, String> {
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    for page in 1..=max_pages.max(1) {
        let url = format!(
            "https://x-quote.cls.cn/web_quote/plate/plate_list?app=CailianpressWeb&os=web&page={page}&rever=1&sv=8.4.6&type=concept&way=change"
        );
        let body = fetch_cls_text_with_retry(http, &url, &format!("财联社概念列表(page={page})"))?;

        let (plates, is_all) = parse_cls_plate_list_json(&body)?;
        let mut added = 0usize;
        for plate in plates {
            if seen.insert(plate.plate_code.clone()) {
                out.push(plate);
                added += 1;
            }
        }
        if is_all || added == 0 {
            break;
        }
    }
    Ok(out)
}

pub fn fetch_cls_plate_stocks(
    http: &reqwest::blocking::Client,
    plate_code: &str,
    plate_name: &str,
) -> Result<Vec<ClsConceptStock>, String> {
    let url = format!(
        "https://x-quote.cls.cn/web_quote/plate/stocks?app=CailianpressWeb&os=web&rever=1&secu_code={plate_code}&sv=8.4.6&way=last_px"
    );
    let body = fetch_cls_text_with_retry(http, &url, &format!("财联社板块成分({plate_code})"))?;
    parse_cls_plate_stocks_json(plate_code, plate_name, &body)
}

pub fn fetch_cls_all_concept_stocks_parallel(
    http: &reqwest::blocking::Client,
    plates: &[ClsConceptPlate],
) -> Vec<(ClsConceptPlate, Result<Vec<ClsConceptStock>, String>)> {
    plates
        .par_iter()
        .map(|plate| {
            let res = fetch_cls_plate_stocks(http, &plate.plate_code, &plate.plate_name);
            (plate.clone(), res)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_cls_plate_list_and_stocks() {
        let plate_raw = r#"{
            "code": 200,
            "data": {
                "is_all": 1,
                "plate_data": [
                    {"secu_code": "cls80414", "secu_name": "VPN概念", "change": 0.102, "limit_up": 17, "limit_down": 1, "main_fund_diff": 721472287}
                ]
            }
        }"#;
        let (plates, is_all) = parse_cls_plate_list_json(plate_raw).unwrap();
        assert!(is_all);
        assert_eq!(plates.len(), 1);
        assert_eq!(plates[0].plate_code, "cls80414");
        assert!((plates[0].change_pct.unwrap() - 10.2).abs() < 1e-6);
        assert_eq!(plates[0].limit_up, 17);

        let stock_raw = r#"{
            "code": 200,
            "data": {
                "has_core": 1,
                "stocks": [
                    {"secu_code": "sz300454", "secu_name": "深信服", "is_core": 1, "weight": 0.85, "head_num": 1, "assoc_desc": "国内VPN龙头", "change": 0.1566},
                    {"secu_code": "hk00700", "secu_name": "腾讯控股", "is_core": 0, "assoc_desc": "", "change": 0.01}
                ]
            }
        }"#;
        let stocks = parse_cls_plate_stocks_json("cls80414", "VPN概念", stock_raw).unwrap();
        assert_eq!(stocks.len(), 1);
        assert_eq!(stocks[0].ts_code, "300454.SZ");
        assert!(stocks[0].is_core);
        assert_eq!(stocks[0].assoc_desc, "国内VPN龙头");
    }
}
