use chrono::{Local, Timelike};
use duckdb::{Connection, params, params_from_iter};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

use crate::{
    crawler::{SinaQuote, default_realtime_index_ts_codes},
    data::load_trade_date_list,
    realtime::{
        RealtimeFetchMeta, fetch_realtime_quote_map, fetch_realtime_quote_map_with_provider,
        normalize_quote_trade_date,
    },
};
use lianghua_app_shared::{
    build_concepts_map, build_core_concepts_map, build_latest_vol_map, build_name_map,
};

pub use lianghua_app_shared::{normalize_trade_date, normalize_ts_code};

const DEFAULT_ADJ_TYPE: &str = "qfq";
const INDEX_ADJ_TYPE: &str = "ind";

const WATCH_INDEX_SPECS: [(&str, &str, Option<&str>); 10] = [
    ("000001.SH", "上证指数", None),
    ("399001.SZ", "深证成指", None),
    ("399006.SZ", "创业板指", None),
    ("899050.BJ", "北证50", None),
    ("000300.SH", "沪深300", Some("399300.SZ")),
    ("000905.SH", "中证500", Some("399905.SZ")),
    ("000852.SH", "中证1000", None),
    ("000510.SH", "中证A500", None),
    ("000688.SH", "科创50", None),
    ("399673.SZ", "创业板50", None),
];

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WatchObserveIndexRow {
    pub ts_code: String,
    pub db_ts_code: Option<String>,
    pub name: String,
    pub trade_date: Option<String>,
    pub price: Option<f64>,
    pub change_pct: Option<f64>,
    pub amount: Option<f64>,
}

#[derive(Debug, Clone, Default)]
struct LocalIndexSnapshot {
    trade_date: Option<String>,
    price: Option<f64>,
    change_pct: Option<f64>,
    amount: Option<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WatchObserveStoredRow {
    pub ts_code: String,
    pub name: String,
    #[serde(default, alias = "addedDate")]
    pub watch_date: String,
    pub tag: String,
    pub concept: String,
    #[serde(default, alias = "tradeDate")]
    pub marked_date: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WatchObserveRow {
    pub ts_code: String,
    pub name: String,
    pub latest_close: Option<f64>,
    pub latest_change_pct: Option<f64>,
    pub volume_ratio: Option<f64>,
    pub return_3d_pct: Option<f64>,
    pub watch_date: String,
    pub post_watch_return_pct: Option<f64>,
    pub tag: String,
    pub concept: String,
    pub core_concept: String,
    pub marked_date: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WatchObserveSnapshotData {
    pub mode: String,
    pub rows: Vec<WatchObserveRow>,
    pub refreshed_at: Option<String>,
    pub requested_count: usize,
    pub effective_count: usize,
    pub fetched_count: usize,
    pub truncated: bool,
}

#[derive(Debug, Clone, Copy, Default)]
struct LatestSnapshot {
    latest_close: Option<f64>,
    latest_change_pct: Option<f64>,
    realtime_3d_base_close: Option<f64>,
    daily_3d_base_close: Option<f64>,
}

use lianghua_app_shared::open_source_conn;

pub fn resolve_watch_date_for_clock(
    trade_dates: &[String],
    today: &str,
    current_hhmm: u32,
) -> Result<String, String> {
    let today = normalize_trade_date(today).ok_or_else(|| format!("系统日期无效: {today}"))?;
    let mut normalized_dates: Vec<String> = trade_dates
        .iter()
        .filter_map(|value| normalize_trade_date(value))
        .collect();
    normalized_dates.sort();
    normalized_dates.dedup();

    if current_hhmm >= 930 && normalized_dates.binary_search(&today).is_ok() {
        return Ok(today);
    }

    normalized_dates
        .into_iter()
        .rev()
        .find(|value| value < &today)
        .ok_or_else(|| format!("交易日历中找不到 {today} 开盘前的上一交易日"))
}

pub fn resolve_current_watch_date(source_path: &str) -> Result<String, String> {
    let trade_dates = load_trade_date_list(source_path)?;
    let now = Local::now();
    resolve_watch_date_for_clock(
        &trade_dates,
        &now.format("%Y%m%d").to_string(),
        now.hour() * 100 + now.minute(),
    )
}

pub fn list_watch_observe_reference_dates(source_path: &str) -> Result<Vec<String>, String> {
    let source_db = crate::data::source_db_path(source_path);
    let source_db_str = source_db
        .to_str()
        .ok_or_else(|| "原始库路径不是有效UTF-8".to_string())?;
    let conn =
        crate::data::open_db_readonly(source_db_str).map_err(|e| format!("打开原始库失败: {e}"))?;
    let mut stmt = conn
        .prepare(
            r#"
            SELECT DISTINCT trade_date
            FROM stock_data
            WHERE adj_type = ?
            ORDER BY trade_date ASC
            "#,
        )
        .map_err(|e| format!("预编译原始库参考日查询失败: {e}"))?;
    let mut rows = stmt
        .query(params![DEFAULT_ADJ_TYPE])
        .map_err(|e| format!("查询原始库参考日失败: {e}"))?;
    let mut out = Vec::new();
    while let Some(row) = rows
        .next()
        .map_err(|e| format!("读取原始库参考日失败: {e}"))?
    {
        let trade_date: String = row
            .get(0)
            .map_err(|e| format!("读取原始库参考日字段失败: {e}"))?;
        if !trade_date.trim().is_empty() {
            out.push(trade_date);
        }
    }
    Ok(out)
}

fn query_latest_snapshot_map(
    source_conn: &Connection,
    ts_codes: &[String],
) -> Result<HashMap<String, LatestSnapshot>, String> {
    if ts_codes.is_empty() {
        return Ok(HashMap::new());
    }
    let placeholders = std::iter::repeat_n("?", ts_codes.len())
        .collect::<Vec<_>>()
        .join(", ");
    let mut stmt = source_conn
        .prepare(&format!(
            r#"
            SELECT
                ts_code,
                MAX(CASE WHEN row_num = 1 THEN close_value END),
                MAX(CASE WHEN row_num = 2 THEN close_value END),
                MAX(CASE WHEN row_num = 3 THEN close_value END),
                MAX(CASE WHEN row_num = 4 THEN close_value END)
            FROM (
                SELECT
                    ts_code,
                    TRY_CAST(close AS DOUBLE) AS close_value,
                    ROW_NUMBER() OVER (PARTITION BY ts_code ORDER BY trade_date DESC) AS row_num
                FROM stock_data
                WHERE adj_type = ? AND ts_code IN ({placeholders})
            ) ranked
            WHERE row_num <= 4
            GROUP BY ts_code
            "#
        ))
        .map_err(|e| format!("预编译自选最新快照失败: {e}"))?;
    let mut query_params = Vec::with_capacity(ts_codes.len() + 1);
    query_params.push(DEFAULT_ADJ_TYPE.to_string());
    query_params.extend(ts_codes.iter().cloned());
    let mut rows = stmt
        .query(params_from_iter(query_params.iter()))
        .map_err(|e| format!("查询自选最新快照失败: {e}"))?;
    let mut out = HashMap::with_capacity(ts_codes.len());
    while let Some(row) = rows
        .next()
        .map_err(|e| format!("读取自选最新快照失败: {e}"))?
    {
        let ts_code: String = row
            .get(0)
            .map_err(|e| format!("读取自选最新快照代码失败: {e}"))?;
        let latest_close: Option<f64> =
            row.get(1).map_err(|e| format!("读取自选最新价失败: {e}"))?;
        let previous_close: Option<f64> =
            row.get(2).map_err(|e| format!("读取自选前收盘失败: {e}"))?;
        out.insert(
            ts_code,
            LatestSnapshot {
                latest_close,
                latest_change_pct: match (latest_close, previous_close) {
                    (Some(latest), Some(previous)) if previous > 0.0 => {
                        Some((latest / previous - 1.0) * 100.0)
                    }
                    _ => None,
                },
                realtime_3d_base_close: row
                    .get(3)
                    .map_err(|e| format!("读取自选实时三日基准失败: {e}"))?,
                daily_3d_base_close: row
                    .get(4)
                    .map_err(|e| format!("读取自选日线三日基准失败: {e}"))?,
            },
        );
    }
    Ok(out)
}

use crate::calc_return_pct;

fn query_post_watch_open_map(
    source_conn: &Connection,
    observe_dates: &HashMap<String, String>,
) -> Result<HashMap<String, f64>, String> {
    if observe_dates.is_empty() {
        return Ok(HashMap::new());
    }
    let requested_rows = std::iter::repeat_n("(?, ?)", observe_dates.len())
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!(
        r#"
        WITH requested(ts_code, observe_date) AS (VALUES {requested_rows})
        SELECT
            requested.ts_code,
            ARG_MIN(TRY_CAST(stock_data.open AS DOUBLE), stock_data.trade_date)
        FROM requested
        LEFT JOIN stock_data
          ON stock_data.ts_code = requested.ts_code
         AND stock_data.adj_type = ?
         AND stock_data.trade_date > requested.observe_date
        GROUP BY requested.ts_code
        "#
    );
    let mut query_params = Vec::with_capacity(observe_dates.len() * 2 + 1);
    for (ts_code, observe_date) in observe_dates {
        query_params.push(ts_code.clone());
        query_params.push(observe_date.clone());
    }
    query_params.push(DEFAULT_ADJ_TYPE.to_string());
    let mut stmt = source_conn
        .prepare(&sql)
        .map_err(|e| format!("预编译自选次日开盘价失败: {e}"))?;
    let mut rows = stmt
        .query(params_from_iter(query_params.iter()))
        .map_err(|e| format!("查询自选次日开盘价失败: {e}"))?;
    let mut out = HashMap::with_capacity(observe_dates.len());
    while let Some(row) = rows
        .next()
        .map_err(|e| format!("读取自选次日开盘价失败: {e}"))?
    {
        let ts_code: String = row
            .get(0)
            .map_err(|e| format!("读取自选次日开盘价代码失败: {e}"))?;
        let next_open: Option<f64> = row
            .get(1)
            .map_err(|e| format!("读取自选次日开盘价字段失败: {e}"))?;
        if let Some(next_open) = next_open.filter(|value| *value > 0.0) {
            out.insert(ts_code, next_open);
        }
    }
    Ok(out)
}

pub fn hydrate_watch_observe_rows(
    source_path: Option<&str>,
    stored_rows: &[WatchObserveStoredRow],
) -> Result<Vec<WatchObserveRow>, String> {
    let Some(source_path) = source_path.map(str::trim).filter(|value| !value.is_empty()) else {
        return Ok(stored_rows
            .iter()
            .map(|row| WatchObserveRow {
                ts_code: row.ts_code.clone(),
                name: row.name.clone(),
                latest_close: None,
                latest_change_pct: None,
                volume_ratio: None,
                return_3d_pct: None,
                watch_date: row.watch_date.clone(),
                post_watch_return_pct: None,
                tag: row.tag.clone(),
                concept: row.concept.clone(),
                core_concept: String::new(),
                marked_date: row.marked_date.clone(),
            })
            .collect());
    };

    let name_map = build_name_map(source_path).unwrap_or_default();
    let concepts_map = build_concepts_map(source_path).unwrap_or_default();
    let core_concepts_map = build_core_concepts_map(source_path).unwrap_or_default();
    let source_conn = open_source_conn(source_path).ok();
    let ts_codes = stored_rows
        .iter()
        .map(|row| row.ts_code.clone())
        .collect::<Vec<_>>();
    let observe_dates = stored_rows
        .iter()
        .filter_map(|row| {
            row.marked_date
                .as_deref()
                .and_then(normalize_trade_date)
                .or_else(|| normalize_trade_date(&row.watch_date))
                .map(|trade_date| (row.ts_code.clone(), trade_date))
        })
        .collect::<HashMap<_, _>>();
    let latest_snapshot_map = source_conn
        .as_ref()
        .and_then(|conn| query_latest_snapshot_map(conn, &ts_codes).ok())
        .unwrap_or_default();
    let post_watch_open_map = source_conn
        .as_ref()
        .and_then(|conn| query_post_watch_open_map(conn, &observe_dates).ok())
        .unwrap_or_default();

    let mut out = Vec::with_capacity(stored_rows.len());
    for row in stored_rows {
        let name = name_map
            .get(&row.ts_code)
            .cloned()
            .filter(|value| !value.trim().is_empty())
            .unwrap_or_else(|| row.name.clone());
        let concept = concepts_map
            .get(&row.ts_code)
            .cloned()
            .filter(|value| !value.trim().is_empty())
            .unwrap_or_else(|| row.concept.clone());
        let latest_snapshot = latest_snapshot_map
            .get(&row.ts_code)
            .copied()
            .unwrap_or_default();
        let latest_close = latest_snapshot.latest_close;
        let latest_change_pct = latest_snapshot.latest_change_pct;
        let volume_ratio = None;
        let return_3d_pct = calc_return_pct(latest_close, latest_snapshot.daily_3d_base_close);
        let post_watch_return_pct = post_watch_open_map
            .get(&row.ts_code)
            .and_then(|next_open| calc_return_pct(latest_close, Some(*next_open)));

        out.push(WatchObserveRow {
            ts_code: row.ts_code.clone(),
            name,
            latest_close,
            latest_change_pct,
            volume_ratio,
            return_3d_pct,
            watch_date: row.watch_date.clone(),
            post_watch_return_pct,
            tag: row.tag.clone(),
            concept,
            core_concept: core_concepts_map
                .get(&row.ts_code)
                .cloned()
                .unwrap_or_default(),
            marked_date: row.marked_date.clone(),
        });
    }

    Ok(out)
}

pub fn refresh_watch_observe_rows(
    source_path: Option<&str>,
    stored_rows: &[WatchObserveStoredRow],
) -> Result<WatchObserveSnapshotData, String> {
    let ts_codes: Vec<String> = stored_rows.iter().map(|row| row.ts_code.clone()).collect();
    let (quote_map, fetch_meta) = fetch_realtime_quote_map(&ts_codes)?;
    build_watch_observe_snapshot_data(source_path, stored_rows, quote_map, fetch_meta)
}

pub fn build_watch_observe_snapshot_data(
    source_path: Option<&str>,
    stored_rows: &[WatchObserveStoredRow],
    quote_map: HashMap<String, crate::crawler::SinaQuote>,
    fetch_meta: RealtimeFetchMeta,
) -> Result<WatchObserveSnapshotData, String> {
    let name_map = source_path
        .and_then(|path| build_name_map(path).ok())
        .unwrap_or_default();
    let concepts_map = source_path
        .and_then(|path| build_concepts_map(path).ok())
        .unwrap_or_default();
    let core_concepts_map = source_path
        .and_then(|path| build_core_concepts_map(path).ok())
        .unwrap_or_default();
    let source_conn = source_path.and_then(|path| open_source_conn(path).ok());
    let ts_codes: Vec<String> = stored_rows.iter().map(|row| row.ts_code.clone()).collect();
    let latest_vol_map = source_path
        .and_then(|path| build_latest_vol_map(path, &ts_codes).ok())
        .unwrap_or_default();
    let observe_dates = stored_rows
        .iter()
        .filter_map(|row| {
            row.marked_date
                .as_deref()
                .and_then(normalize_trade_date)
                .or_else(|| normalize_trade_date(&row.watch_date))
                .map(|trade_date| (row.ts_code.clone(), trade_date))
        })
        .collect::<HashMap<_, _>>();
    let latest_snapshot_map = source_conn
        .as_ref()
        .and_then(|conn| query_latest_snapshot_map(conn, &ts_codes).ok())
        .unwrap_or_default();
    let post_watch_open_map = source_conn
        .as_ref()
        .and_then(|conn| query_post_watch_open_map(conn, &observe_dates).ok())
        .unwrap_or_default();

    let mut out = Vec::with_capacity(stored_rows.len());
    for row in stored_rows {
        let name = name_map
            .get(&row.ts_code)
            .cloned()
            .filter(|value| !value.trim().is_empty())
            .unwrap_or_else(|| row.name.clone());
        let concept = concepts_map
            .get(&row.ts_code)
            .cloned()
            .filter(|value| !value.trim().is_empty())
            .unwrap_or_else(|| row.concept.clone());
        let quote = quote_map.get(&row.ts_code);
        let fallback_snapshot = latest_snapshot_map
            .get(&row.ts_code)
            .copied()
            .unwrap_or_default();
        let latest_close = quote
            .map(|item| item.price)
            .or(fallback_snapshot.latest_close);
        let latest_change_pct = quote
            .and_then(|item| item.change_pct)
            .or(fallback_snapshot.latest_change_pct);
        let volume_ratio = match (
            quote.map(|item| item.vol),
            latest_vol_map.get(&row.ts_code).copied(),
        ) {
            (Some(current_vol), Some(previous_vol)) if previous_vol > 0.0 => {
                Some(current_vol / previous_vol)
            }
            _ => None,
        };
        let return_3d_pct = if quote.is_some() {
            calc_return_pct(latest_close, fallback_snapshot.realtime_3d_base_close)
        } else {
            calc_return_pct(latest_close, fallback_snapshot.daily_3d_base_close)
        };
        let post_watch_return_pct = post_watch_open_map
            .get(&row.ts_code)
            .and_then(|next_open| calc_return_pct(latest_close, Some(*next_open)));

        out.push(WatchObserveRow {
            ts_code: row.ts_code.clone(),
            name,
            latest_close,
            latest_change_pct,
            volume_ratio,
            return_3d_pct,
            watch_date: row.watch_date.clone(),
            post_watch_return_pct,
            tag: row.tag.clone(),
            concept,
            core_concept: core_concepts_map
                .get(&row.ts_code)
                .cloned()
                .unwrap_or_default(),
            marked_date: row.marked_date.clone(),
        });
    }

    Ok(WatchObserveSnapshotData {
        mode: "realtime".to_string(),
        rows: out,
        refreshed_at: fetch_meta.refreshed_at,
        requested_count: fetch_meta.requested_count,
        effective_count: fetch_meta.effective_count,
        fetched_count: fetch_meta.fetched_count,
        truncated: fetch_meta.truncated,
    })
}

fn query_local_index_snapshot_map(
    source_conn: &Connection,
    ts_codes: &[String],
) -> Result<HashMap<String, LocalIndexSnapshot>, String> {
    if ts_codes.is_empty() {
        return Ok(HashMap::new());
    }
    let placeholders = std::iter::repeat_n("?", ts_codes.len())
        .collect::<Vec<_>>()
        .join(", ");
    let mut stmt = source_conn
        .prepare(&format!(
            r#"
            SELECT
                ts_code,
                MAX(CASE WHEN row_num = 1 THEN trade_date END),
                MAX(CASE WHEN row_num = 1 THEN close_value END),
                MAX(CASE WHEN row_num = 2 THEN close_value END),
                MAX(CASE WHEN row_num = 1 THEN pct_chg_value END),
                MAX(CASE WHEN row_num = 1 THEN amount_value END)
            FROM (
                SELECT
                    ts_code,
                    trade_date,
                    TRY_CAST(close AS DOUBLE) AS close_value,
                    TRY_CAST(pct_chg AS DOUBLE) AS pct_chg_value,
                    TRY_CAST(amount AS DOUBLE) AS amount_value,
                    ROW_NUMBER() OVER (PARTITION BY ts_code ORDER BY trade_date DESC) AS row_num
                FROM stock_data
                WHERE adj_type = ?
                  AND ts_code IN ({placeholders})
            )
            WHERE row_num <= 2
            GROUP BY ts_code
            "#
        ))
        .map_err(|e| format!("预编译本地指数行情查询失败: {e}"))?;

    let mut params_vec = Vec::with_capacity(1 + ts_codes.len());
    params_vec.push(INDEX_ADJ_TYPE.to_string());
    params_vec.extend(ts_codes.iter().cloned());

    let mut rows = stmt
        .query(params_from_iter(params_vec.iter()))
        .map_err(|e| format!("查询本地指数行情失败: {e}"))?;

    let mut out = HashMap::new();
    while let Some(row) = rows
        .next()
        .map_err(|e| format!("读取本地指数行情失败: {e}"))?
    {
        let ts_code: String = row
            .get(0)
            .map_err(|e| format!("读取本地指数代码失败: {e}"))?;
        let trade_date: Option<String> = row
            .get(1)
            .map_err(|e| format!("读取本地指数日期失败: {e}"))?;
        let close1: Option<f64> = row
            .get(2)
            .map_err(|e| format!("读取本地指数收盘价失败: {e}"))?;
        let close2: Option<f64> = row
            .get(3)
            .map_err(|e| format!("读取本地指数昨收价失败: {e}"))?;
        let pct_chg: Option<f64> = row
            .get(4)
            .map_err(|e| format!("读取本地指数涨跌幅失败: {e}"))?;
        let amount: Option<f64> = row
            .get(5)
            .map_err(|e| format!("读取本地指数成交额失败: {e}"))?;

        let change_pct = pct_chg
            .filter(|value| value.is_finite())
            .or_else(|| calc_return_pct(close1, close2));

        out.insert(
            ts_code,
            LocalIndexSnapshot {
                trade_date: trade_date.and_then(|value| normalize_trade_date(&value)),
                price: close1.filter(|value| value.is_finite()),
                change_pct,
                amount: amount.filter(|value| value.is_finite() && *value >= 0.0),
            },
        );
    }
    Ok(out)
}

pub fn list_watch_observe_indices(
    source_path: Option<&str>,
    realtime: bool,
    realtime_provider: Option<&str>,
) -> Result<Vec<WatchObserveIndexRow>, String> {
    let mut query_codes = Vec::with_capacity(WATCH_INDEX_SPECS.len() + 2);
    for (ts_code, _, alias) in WATCH_INDEX_SPECS {
        query_codes.push(ts_code.to_string());
        if let Some(alias_code) = alias {
            query_codes.push(alias_code.to_string());
        }
    }

    let local_map = source_path
        .and_then(|path| open_source_conn(path).ok())
        .and_then(|conn| query_local_index_snapshot_map(&conn, &query_codes).ok())
        .unwrap_or_default();

    let realtime_map: HashMap<String, SinaQuote> = if realtime {
        let index_ts_codes = default_realtime_index_ts_codes();
        let normalized_provider = match realtime_provider
            .map(|value| value.trim().to_ascii_lowercase())
            .as_deref()
        {
            Some("mixed") => Some("sina"),
            Some("sina" | "sinajs") => Some("sina"),
            Some("tencent" | "qq" | "gtimg") => Some("tencent"),
            _ => None,
        };
        fetch_realtime_quote_map_with_provider(&index_ts_codes, normalized_provider)
            .map(|(quotes, _)| quotes)
            .unwrap_or_default()
    } else {
        HashMap::new()
    };

    let mut out = Vec::with_capacity(WATCH_INDEX_SPECS.len());
    for (ts_code, default_name, alias) in WATCH_INDEX_SPECS {
        let resolved_local = if let Some(snapshot) = local_map.get(ts_code) {
            Some((ts_code.to_string(), snapshot))
        } else if let Some(alias_code) = alias {
            local_map
                .get(alias_code)
                .map(|snapshot| (alias_code.to_string(), snapshot))
        } else {
            None
        };
        let Some((db_code, local_snapshot)) = resolved_local else {
            continue;
        };
        let db_ts_code = Some(db_code);
        let quote = realtime_map.get(ts_code);

        let name = quote
            .map(|item| item.name.trim())
            .filter(|value| !value.is_empty())
            .unwrap_or(default_name)
            .to_string();
        let trade_date = quote
            .and_then(|item| normalize_quote_trade_date(&item.date))
            .or_else(|| local_snapshot.trade_date.clone());
        let price = quote
            .map(|item| item.price)
            .filter(|value| value.is_finite())
            .or(local_snapshot.price);
        let change_pct = quote
            .and_then(|item| item.change_pct)
            .filter(|value| value.is_finite())
            .or(local_snapshot.change_pct);
        let amount = quote
            .map(|item| item.amount)
            .filter(|value| value.is_finite() && *value >= 0.0)
            .or(local_snapshot.amount);

        out.push(WatchObserveIndexRow {
            ts_code: ts_code.to_string(),
            db_ts_code,
            name,
            trade_date,
            price,
            change_pct,
            amount,
        });
    }

    Ok(out)
}

#[cfg(test)]
mod tests {
    use duckdb::{Connection, params};
    use std::{
        fs,
        time::{SystemTime, UNIX_EPOCH},
    };

    use super::{
        WatchObserveStoredRow, calc_return_pct, hydrate_watch_observe_rows,
        query_latest_snapshot_map, query_post_watch_open_map, resolve_watch_date_for_clock,
    };

    #[test]
    fn watch_date_resolves_across_session_boundaries() {
        let trade_dates: Vec<String> = ["20260727", "20260728", "20260729", "20260731"]
            .into_iter()
            .map(str::to_string)
            .collect();
        for (date, hhmm, expected) in [
            ("20260729", 929, "20260728"),
            ("20260729", 930, "20260729"),
            ("20260729", 1700, "20260729"),
            ("20260730", 1200, "20260729"),
        ] {
            assert_eq!(
                resolve_watch_date_for_clock(&trade_dates, date, hhmm).unwrap(),
                expected,
                "date={date}, hhmm={hhmm}"
            );
        }
    }

    #[test]
    fn three_day_return_uses_daily_and_realtime_baselines() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute(
            "CREATE TABLE stock_data (
                ts_code VARCHAR,
                adj_type VARCHAR,
                trade_date VARCHAR,
                close DOUBLE,
                open DOUBLE
            )",
            [],
        )
        .unwrap();
        for (trade_date, close) in [
            ("20260724", 10.0_f64),
            ("20260727", 11.0_f64),
            ("20260728", 12.0_f64),
            ("20260729", 13.0_f64),
        ] {
            conn.execute(
                "INSERT INTO stock_data VALUES (?, ?, ?, ?, ?)",
                params!["000001.SZ", "qfq", trade_date, close, close - 0.5],
            )
            .unwrap();
        }

        let snapshots = query_latest_snapshot_map(&conn, &["000001.SZ".to_string()]).unwrap();
        let snapshot = snapshots.get("000001.SZ").unwrap();
        let daily_return =
            calc_return_pct(snapshot.latest_close, snapshot.daily_3d_base_close).unwrap();
        assert!((daily_return - 30.0).abs() < 0.000_001);
        let realtime_return = calc_return_pct(Some(14.0), snapshot.realtime_3d_base_close).unwrap();
        assert!((realtime_return - 27.272_727).abs() < 0.000_001);

        let next_opens = query_post_watch_open_map(
            &conn,
            &[("000001.SZ".to_string(), "20260727".to_string())]
                .into_iter()
                .collect(),
        )
        .unwrap();
        assert_eq!(next_opens.get("000001.SZ"), Some(&11.5));
    }

    #[test]
    fn hydrate_keeps_watchlist_when_source_database_is_missing() {
        let source_dir = std::env::temp_dir().join(format!(
            "lianghua-watch-observe-{}",
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(&source_dir).unwrap();

        let rows = hydrate_watch_observe_rows(
            Some(source_dir.to_str().unwrap()),
            &[WatchObserveStoredRow {
                ts_code: "000001.SZ".to_string(),
                name: "平安银行".to_string(),
                watch_date: "20260729".to_string(),
                tag: String::new(),
                concept: String::new(),
                marked_date: None,
            }],
        )
        .unwrap();

        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].ts_code, "000001.SZ");
        fs::remove_dir_all(source_dir).unwrap();
    }
}
