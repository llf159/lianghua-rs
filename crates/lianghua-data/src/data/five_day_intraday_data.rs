use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs::create_dir_all;

use chrono::Local;
use duckdb::{Connection, params, params_from_iter};
use lianghua_provider::crawler::five_day_intraday::{
    FiveDayIntradayData, FiveDayIntradayDay, FiveDayIntradaySource, FiveDayMinuteBar,
};
use rayon::prelude::*;

use crate::data::{
    IndData,
    five_day_fields::{eval_five_day_indicators, load_five_day_indicator_defs},
    five_day_intraday_db_path,
};

const INDICATOR_WINDOW_DAYS: usize = 5;
const STOCK_RECOMPUTE_CHUNK_SIZE: usize = 200;

#[derive(Debug, Clone, Default)]
pub struct FiveDayIntradayDbSummary {
    pub exists: bool,
    pub stock_count: u64,
    pub bar_count: u64,
    pub min_trade_date: Option<String>,
    pub max_trade_date: Option<String>,
    pub last_synced_at: Option<String>,
}

fn source_code(source: FiveDayIntradaySource) -> &'static str {
    match source {
        FiveDayIntradaySource::Eastmoney => "eastmoney",
        FiveDayIntradaySource::Tencent => "tencent",
        FiveDayIntradaySource::Sina => "sina",
        FiveDayIntradaySource::Wscn => "wscn",
        FiveDayIntradaySource::Tonghuashun => "tonghuashun",
    }
}

fn parse_trade_date_i32(raw: &str) -> Option<i32> {
    let trimmed = raw.trim();
    if trimmed.len() == 8 && trimmed.bytes().all(|b| b.is_ascii_digit()) {
        trimmed.parse::<i32>().ok()
    } else {
        None
    }
}

fn format_trade_date_i32(date: i32) -> String {
    format!("{date:08}")
}

fn parse_minute_i16(raw: &str) -> Option<i16> {
    let compact = raw.trim().replace(':', "");
    if compact.len() == 4 && compact.bytes().all(|b| b.is_ascii_digit()) {
        compact.parse::<i16>().ok()
    } else {
        None
    }
}

fn format_minute_i16(minute: i16) -> String {
    format!("{minute:04}")
}

fn opt_f32(val: Option<f64>) -> Option<f32> {
    val.filter(|v| v.is_finite()).map(|v| v as f32)
}

pub fn open_five_day_intraday_db(source_dir: &str) -> Result<Connection, String> {
    let db_path = five_day_intraday_db_path(source_dir);
    if let Some(parent) = db_path.parent() {
        create_dir_all(parent).map_err(|error| {
            format!(
                "创建分钟行情数据库目录失败: path={}, err={error}",
                parent.display()
            )
        })?;
    }

    let conn = Connection::open(&db_path).map_err(|error| {
        format!(
            "打开分钟行情数据库失败: path={}, err={error}",
            db_path.display()
        )
    })?;
    conn.execute_batch(
        r#"
        CREATE TABLE IF NOT EXISTS minute_intraday_bars (
            ts_code VARCHAR NOT NULL,
            trade_date INTEGER NOT NULL,
            minute SMALLINT NOT NULL,
            price FLOAT NOT NULL,
            open FLOAT,
            high FLOAT,
            low FLOAT,
            vol_shares BIGINT NOT NULL,
            amount DOUBLE,
            avg_price FLOAT,
            source VARCHAR NOT NULL
        );

        CREATE TABLE IF NOT EXISTS minute_intraday_days (
            ts_code VARCHAR NOT NULL,
            trade_date INTEGER NOT NULL,
            pre_close FLOAT,
            bar_count SMALLINT NOT NULL,
            max_minute SMALLINT NOT NULL,
            has_ohlc BOOLEAN NOT NULL,
            source VARCHAR NOT NULL,
            updated_at VARCHAR NOT NULL
        );

        CREATE TABLE IF NOT EXISTS minute_intraday_ind (
            ts_code VARCHAR NOT NULL,
            trade_date VARCHAR NOT NULL,
            name VARCHAR NOT NULL,
            value DOUBLE NOT NULL,
            updated_at VARCHAR NOT NULL,
            PRIMARY KEY (ts_code, trade_date, name)
        );
        "#,
    )
    .map_err(|error| format!("初始化分钟行情数据库表失败: {error}"))?;
    Ok(conn)
}

/// 按 `(ts_code, trade_date)` 增量写入分钟明细与日摘要，保留其他历史交易日。
/// 返回 `(写入分钟条数, 每只股票本批更新的日期集合)`。
pub fn upsert_minute_intraday_batch(
    conn: &mut Connection,
    items: &[FiveDayIntradayData],
) -> Result<(usize, HashMap<String, BTreeSet<i32>>), String> {
    if items.is_empty() {
        return Ok((0, HashMap::new()));
    }

    let updated_at = Local::now().format("%Y-%m-%d %H:%M:%S").to_string();
    let tx = conn
        .transaction()
        .map_err(|error| format!("开启分钟数据写入事务失败: {error}"))?;

    let mut updated_dates: HashMap<String, BTreeSet<i32>> = HashMap::new();
    {
        let mut del_bars = tx
            .prepare("DELETE FROM minute_intraday_bars WHERE ts_code = ? AND trade_date = ?")
            .map_err(|error| format!("预编译删除旧分钟行失败: {error}"))?;
        let mut del_days = tx
            .prepare("DELETE FROM minute_intraday_days WHERE ts_code = ? AND trade_date = ?")
            .map_err(|error| format!("预编译删除旧日摘要失败: {error}"))?;

        for item in items {
            for day in &item.days {
                let Some(td) = parse_trade_date_i32(&day.trade_date) else {
                    continue;
                };
                if day.bars.is_empty() {
                    continue;
                }
                del_bars
                    .execute(params![item.ts_code.as_str(), td])
                    .map_err(|error| {
                        format!("删除旧分钟行失败 {} {}: {error}", item.ts_code, td)
                    })?;
                del_days
                    .execute(params![item.ts_code.as_str(), td])
                    .map_err(|error| {
                        format!("删除旧日摘要失败 {} {}: {error}", item.ts_code, td)
                    })?;
                updated_dates
                    .entry(item.ts_code.clone())
                    .or_default()
                    .insert(td);
            }
        }
    }

    let mut saved_bars = 0usize;
    {
        let mut bars_app = tx
            .appender("minute_intraday_bars")
            .map_err(|error| format!("创建分钟 Appender 失败: {error}"))?;
        let mut days_app = tx
            .appender("minute_intraday_days")
            .map_err(|error| format!("创建日摘要 Appender 失败: {error}"))?;

        for item in items {
            let src = source_code(item.source);
            for day in &item.days {
                let Some(td) = parse_trade_date_i32(&day.trade_date) else {
                    continue;
                };
                if day.bars.is_empty() {
                    continue;
                }
                let mut valid_count: i16 = 0;
                let mut max_minute: i16 = 0;
                let mut has_ohlc = false;
                for bar in &day.bars {
                    let Some(min_i16) = parse_minute_i16(&bar.minute) else {
                        continue;
                    };
                    if !bar.price.is_finite() || bar.price <= 0.0 {
                        continue;
                    }
                    let open = opt_f32(bar.open.filter(|v| *v > 0.0));
                    let high = opt_f32(bar.high.filter(|v| *v > 0.0));
                    let low = opt_f32(bar.low.filter(|v| *v > 0.0));
                    if open.is_some() && high.is_some() && low.is_some() {
                        has_ohlc = true;
                    }
                    let vol_shares = if bar.vol_shares.is_finite() && bar.vol_shares >= 0.0 {
                        bar.vol_shares.round() as i64
                    } else {
                        0
                    };
                    let amount = bar.amount.filter(|v| v.is_finite() && *v >= 0.0);
                    let avg_price = opt_f32(bar.avg_price.filter(|v| *v > 0.0));
                    bars_app
                        .append_row(params![
                            item.ts_code.as_str(),
                            td,
                            min_i16,
                            bar.price as f32,
                            open,
                            high,
                            low,
                            vol_shares,
                            amount,
                            avg_price,
                            src,
                        ])
                        .map_err(|error| {
                            format!(
                                "写入分钟明细失败 {} {} {}: {error}",
                                item.ts_code, td, bar.minute
                            )
                        })?;
                    valid_count = valid_count.saturating_add(1);
                    max_minute = max_minute.max(min_i16);
                    saved_bars += 1;
                }
                if valid_count > 0 {
                    days_app
                        .append_row(params![
                            item.ts_code.as_str(),
                            td,
                            opt_f32(day.pre_close.filter(|v| *v > 0.0)),
                            valid_count,
                            max_minute,
                            has_ohlc,
                            src,
                            updated_at.as_str(),
                        ])
                        .map_err(|error| {
                            format!("写入分钟日摘要失败 {} {}: {error}", item.ts_code, td)
                        })?;
                }
            }
        }
    }

    tx.commit()
        .map_err(|error| format!("提交分钟数据写入事务失败: {error}"))?;
    Ok((saved_bars, updated_dates))
}

fn load_stock_chunk_days(
    conn: &Connection,
    ts_codes: &[String],
    min_date_filter: Option<i32>,
) -> Result<HashMap<String, Vec<FiveDayIntradayDay>>, String> {
    if ts_codes.is_empty() {
        return Ok(HashMap::new());
    }
    let placeholders = vec!["?"; ts_codes.len()].join(",");

    let mut pre_close_map: HashMap<(String, i32), Option<f64>> = HashMap::new();
    {
        let sql = if let Some(min_d) = min_date_filter {
            format!(
                "SELECT ts_code, trade_date, pre_close FROM minute_intraday_days \
                 WHERE ts_code IN ({placeholders}) AND trade_date >= {min_d}"
            )
        } else {
            format!(
                "SELECT ts_code, trade_date, pre_close FROM minute_intraday_days \
                 WHERE ts_code IN ({placeholders})"
            )
        };
        let mut stmt = conn
            .prepare(&sql)
            .map_err(|error| format!("读取分钟日摘要失败: {error}"))?;
        let mut rows = stmt
            .query(params_from_iter(ts_codes.iter().map(String::as_str)))
            .map_err(|error| format!("查询分钟日摘要失败: {error}"))?;
        while let Ok(Some(row)) = rows.next() {
            if let (Ok(ts_code), Ok(td)) = (row.get::<_, String>(0), row.get::<_, i32>(1)) {
                let pre_close = row.get::<_, Option<f64>>(2).ok().flatten();
                pre_close_map.insert((ts_code, td), pre_close);
            }
        }
    }

    let mut grouped: HashMap<String, BTreeMap<i32, Vec<FiveDayMinuteBar>>> = HashMap::new();
    {
        let sql = if let Some(min_d) = min_date_filter {
            format!(
                "SELECT ts_code, trade_date, minute, price, open, high, low, vol_shares, amount, avg_price \
                 FROM minute_intraday_bars \
                 WHERE ts_code IN ({placeholders}) AND trade_date >= {min_d} \
                 ORDER BY ts_code, trade_date, minute"
            )
        } else {
            format!(
                "SELECT ts_code, trade_date, minute, price, open, high, low, vol_shares, amount, avg_price \
                 FROM minute_intraday_bars \
                 WHERE ts_code IN ({placeholders}) \
                 ORDER BY ts_code, trade_date, minute"
            )
        };
        let mut stmt = conn
            .prepare(&sql)
            .map_err(|error| format!("读取分钟明细失败: {error}"))?;
        let mut rows = stmt
            .query(params_from_iter(ts_codes.iter().map(String::as_str)))
            .map_err(|error| format!("查询分钟明细失败: {error}"))?;
        while let Ok(Some(row)) = rows.next() {
            let (Ok(ts_code), Ok(td), Ok(min_i16), Ok(price), Ok(vol_shares)) = (
                row.get::<_, String>(0),
                row.get::<_, i32>(1),
                row.get::<_, i16>(2),
                row.get::<_, f64>(3),
                row.get::<_, i64>(7),
            ) else {
                continue;
            };
            grouped
                .entry(ts_code)
                .or_default()
                .entry(td)
                .or_default()
                .push(FiveDayMinuteBar {
                    minute: format_minute_i16(min_i16),
                    price,
                    open: row.get::<_, Option<f64>>(4).ok().flatten(),
                    high: row.get::<_, Option<f64>>(5).ok().flatten(),
                    low: row.get::<_, Option<f64>>(6).ok().flatten(),
                    vol_shares: vol_shares.max(0) as f64,
                    amount: row.get::<_, Option<f64>>(8).ok().flatten(),
                    avg_price: row.get::<_, Option<f64>>(9).ok().flatten(),
                });
        }
    }

    let mut out = HashMap::with_capacity(grouped.len());
    for (ts_code, day_map) in grouped {
        let days: Vec<FiveDayIntradayDay> = day_map
            .into_iter()
            .map(|(td, bars)| {
                let pre_close = pre_close_map.get(&(ts_code.clone(), td)).copied().flatten();
                FiveDayIntradayDay {
                    trade_date: format_trade_date_i32(td),
                    pre_close,
                    bars,
                }
            })
            .collect();
        out.insert(ts_code, days);
    }
    Ok(out)
}

/// 针对本轮更新过的 `(ts_code -> updated_dates)`，滑窗重算受影响的 `T..T+4` 五日分时指标并增量写回 `minute_intraday_ind`。
pub fn recompute_minute_indicators_for_updates(
    conn: &mut Connection,
    updated_dates_by_stock: &HashMap<String, BTreeSet<i32>>,
    ind_defs: &[IndData],
) -> Result<(usize, usize), String> {
    if updated_dates_by_stock.is_empty() || ind_defs.is_empty() {
        return Ok((0, 0));
    }

    let mut codes: Vec<String> = updated_dates_by_stock.keys().cloned().collect();
    codes.sort();
    let updated_at = Local::now().format("%Y-%m-%d %H:%M:%S").to_string();
    let mut total_stocks = 0usize;
    let mut total_ind_rows = 0usize;

    for chunk in codes.chunks(STOCK_RECOMPUTE_CHUNK_SIZE) {
        lianghua_model::task::checkpoint()?;
        // 读取每个股票所需的历史窗口（为避免日期跨月/假期计算误差，直接按该股票已入库日期过滤或整股读取；
        // 当 min_updated 较新时可简单回退 30 个自然日覆盖至少 5 个交易日 + 级联窗口）。
        let min_updated = chunk
            .iter()
            .filter_map(|c| updated_dates_by_stock.get(c)?.iter().next().copied())
            .min();
        let min_date_filter = min_updated.and_then(|d| {
            let nd = chrono::NaiveDate::parse_from_str(&format_trade_date_i32(d), "%Y%m%d").ok()?;
            let earlier = nd - chrono::Duration::days(30);
            earlier.format("%Y%m%d").to_string().parse::<i32>().ok()
        });
        let days_by_stock = load_stock_chunk_days(conn, chunk, min_date_filter)?;

        let computed: Vec<(String, String, Vec<(String, f64)>)> = chunk
            .par_iter()
            .flat_map_iter(|ts_code| {
                let mut rows = Vec::new();
                let Some(days) = days_by_stock.get(ts_code) else {
                    return rows;
                };
                let Some(updated_set) = updated_dates_by_stock.get(ts_code) else {
                    return rows;
                };
                let parsed_dates: Vec<i32> = days
                    .iter()
                    .map(|d| parse_trade_date_i32(&d.trade_date).unwrap_or(0))
                    .collect();

                for idx in 0..days.len() {
                    if idx + 1 < INDICATOR_WINDOW_DAYS {
                        continue;
                    }
                    let win_start = idx + 1 - INDICATOR_WINDOW_DAYS;
                    let touched = (win_start..=idx).any(|j| updated_set.contains(&parsed_dates[j]));
                    if !touched {
                        continue;
                    }
                    let window_item = FiveDayIntradayData {
                        source: FiveDayIntradaySource::Wscn,
                        ts_code: ts_code.clone(),
                        days: days[win_start..=idx].to_vec(),
                    };
                    let vals = eval_five_day_indicators(&window_item, ind_defs);
                    if !vals.is_empty() {
                        rows.push((ts_code.clone(), days[idx].trade_date.clone(), vals));
                    }
                }
                rows
            })
            .collect();

        if computed.is_empty() {
            continue;
        }
        let mut touched_stocks = BTreeSet::new();
        let tx = conn
            .transaction()
            .map_err(|error| format!("开启分钟指标增量写入事务失败: {error}"))?;
        {
            let mut del_ind = tx
                .prepare("DELETE FROM minute_intraday_ind WHERE ts_code = ? AND trade_date = ?")
                .map_err(|error| format!("预编译删除旧分钟指标失败: {error}"))?;
            for (ts_code, td, _) in &computed {
                del_ind
                    .execute(params![ts_code.as_str(), td.as_str()])
                    .map_err(|error| format!("删除旧分钟指标失败 {ts_code} {td}: {error}"))?;
            }
        }
        {
            let mut app = tx
                .appender("minute_intraday_ind")
                .map_err(|error| format!("创建分钟指标 Appender 失败: {error}"))?;
            for (ts_code, td, vals) in computed {
                touched_stocks.insert(ts_code.clone());
                for (name, val) in vals {
                    app.append_row(params![
                        ts_code.as_str(),
                        td.as_str(),
                        name.as_str(),
                        val,
                        updated_at.as_str(),
                    ])
                    .map_err(|error| format!("写入分钟指标失败 {ts_code} {td} {name}: {error}"))?;
                    total_ind_rows += 1;
                }
            }
        }
        tx.commit()
            .map_err(|error| format!("提交分钟指标增量写入事务失败: {error}"))?;
        total_stocks += touched_stocks.len();
    }

    Ok((total_stocks, total_ind_rows))
}

/// 批量增量写入一组股票的分钟数据（保留历史其他交易日）。
pub fn replace_five_day_intraday_batch(
    conn: &mut Connection,
    items: &[FiveDayIntradayData],
) -> Result<usize, String> {
    let (saved_bars, _) = upsert_minute_intraday_batch(conn, items)?;
    Ok(saved_bars)
}

/// 批量增量写入分钟数据并同步滑窗重算受影响日期的 `scope = "five_day"` 指标。
pub fn replace_five_day_intraday_batch_with_inds(
    conn: &mut Connection,
    items: &[FiveDayIntradayData],
    ind_defs: &[IndData],
) -> Result<usize, String> {
    let (saved_bars, updated_dates) = upsert_minute_intraday_batch(conn, items)?;
    if !ind_defs.is_empty() && !updated_dates.is_empty() {
        let _ = recompute_minute_indicators_for_updates(conn, &updated_dates, ind_defs)?;
    }
    Ok(saved_bars)
}

/// 兼容旧签名：批量增量写入分钟数据及已预计算的最新日指标。
pub fn replace_five_day_intraday_batch_precomputed(
    conn: &mut Connection,
    items: &[(FiveDayIntradayData, Vec<(String, f64)>)],
) -> Result<(usize, usize), String> {
    if items.is_empty() {
        return Ok((0, 0));
    }
    let raw_items: Vec<FiveDayIntradayData> = items.iter().map(|(d, _)| d.clone()).collect();
    let (saved_bars, _) = upsert_minute_intraday_batch(conn, &raw_items)?;

    let mut saved_inds = 0usize;
    let has_any_inds = items.iter().any(|(_, inds)| !inds.is_empty());
    if has_any_inds {
        let updated_at = Local::now().format("%Y-%m-%d %H:%M:%S").to_string();
        let tx = conn
            .transaction()
            .map_err(|error| format!("开启分钟指标写入事务失败: {error}"))?;
        {
            let mut upsert_ind = tx
                .prepare(
                    "INSERT OR REPLACE INTO minute_intraday_ind \
                     (ts_code, trade_date, name, value, updated_at) VALUES (?, ?, ?, ?, ?)",
                )
                .map_err(|error| format!("预编译写入分钟指标失败: {error}"))?;
            for (item, inds) in items {
                if inds.is_empty() {
                    continue;
                }
                let Some(last_date) = item
                    .days
                    .last()
                    .map(|d| d.trade_date.as_str())
                    .filter(|d| !d.is_empty())
                else {
                    continue;
                };
                for (name, val) in inds {
                    upsert_ind
                        .execute(params![
                            item.ts_code.as_str(),
                            last_date,
                            name.as_str(),
                            val,
                            updated_at.as_str(),
                        ])
                        .map_err(|error| {
                            format!(
                                "写入分钟指标失败 {} {} {}: {error}",
                                item.ts_code, last_date, name
                            )
                        })?;
                    saved_inds += 1;
                }
            }
        }
        tx.commit()
            .map_err(|error| format!("提交分钟指标写入事务失败: {error}"))?;
    }
    Ok((saved_bars, saved_inds))
}

pub fn checkpoint_five_day_intraday(conn: &Connection) -> Result<(), String> {
    conn.execute_batch("CHECKPOINT;")
        .map_err(|error| format!("执行分钟库 CHECKPOINT 失败: {error}"))
}

/// 基于本地 `minute_intraday.db` 全量滑窗重算所有交易日的 `scope = "five_day"` 指标（`minute_intraday_ind`）。
/// 按股票分批读取以控制内存峰值。返回 `(重算股票数, 写入指标行数)`。
pub fn recompute_five_day_indicators_from_db(source_dir: &str) -> Result<(usize, usize), String> {
    let db_path = five_day_intraday_db_path(source_dir);
    if !db_path.exists() {
        return Err("分钟行情数据库尚未创建，请先下载分钟数据。".to_string());
    }

    let ind_defs = load_five_day_indicator_defs(source_dir);
    let mut conn = open_five_day_intraday_db(source_dir)?;

    let mut all_codes: Vec<String> = Vec::new();
    {
        let mut stmt = conn
            .prepare("SELECT DISTINCT ts_code FROM minute_intraday_days ORDER BY ts_code")
            .map_err(|error| format!("查询分钟库股票列表失败: {error}"))?;
        let mut rows = stmt
            .query([])
            .map_err(|error| format!("执行分钟库股票列表查询失败: {error}"))?;
        while let Ok(Some(row)) = rows.next() {
            if let Ok(code) = row.get::<_, String>(0)
                && !code.is_empty()
            {
                all_codes.push(code);
            }
        }
    }

    if all_codes.is_empty() {
        return Err("分钟行情数据库中暂无分钟明细数据，请先下载分钟数据。".to_string());
    }

    conn.execute("DELETE FROM minute_intraday_ind", [])
        .map_err(|error| format!("清空旧分钟指标表失败: {error}"))?;

    if ind_defs.is_empty() {
        checkpoint_five_day_intraday(&conn)?;
        return Ok((all_codes.len(), 0));
    }

    let updated_at = Local::now().format("%Y-%m-%d %H:%M:%S").to_string();
    let mut ind_rows = 0usize;

    for chunk in all_codes.chunks(STOCK_RECOMPUTE_CHUNK_SIZE) {
        lianghua_model::task::checkpoint()?;
        let days_by_stock = load_stock_chunk_days(&conn, chunk, None)?;
        let computed: Vec<(String, String, Vec<(String, f64)>)> = chunk
            .par_iter()
            .flat_map_iter(|ts_code| {
                let mut rows = Vec::new();
                let Some(days) = days_by_stock.get(ts_code) else {
                    return rows;
                };
                for idx in 0..days.len() {
                    if idx + 1 < INDICATOR_WINDOW_DAYS {
                        continue;
                    }
                    let win_start = idx + 1 - INDICATOR_WINDOW_DAYS;
                    let window_item = FiveDayIntradayData {
                        source: FiveDayIntradaySource::Wscn,
                        ts_code: ts_code.clone(),
                        days: days[win_start..=idx].to_vec(),
                    };
                    let vals = eval_five_day_indicators(&window_item, &ind_defs);
                    if !vals.is_empty() {
                        rows.push((ts_code.clone(), days[idx].trade_date.clone(), vals));
                    }
                }
                rows
            })
            .collect();

        if computed.is_empty() {
            continue;
        }
        let tx = conn
            .transaction()
            .map_err(|error| format!("开启分钟指标重算事务失败: {error}"))?;
        {
            let mut app = tx
                .appender("minute_intraday_ind")
                .map_err(|error| format!("创建分钟指标 Appender 失败: {error}"))?;
            for (ts_code, td, vals) in computed {
                for (name, val) in vals {
                    app.append_row(params![
                        ts_code.as_str(),
                        td.as_str(),
                        name.as_str(),
                        val,
                        updated_at.as_str(),
                    ])
                    .map_err(|error| {
                        format!("重算写入分钟指标失败 {ts_code} {td} {name}: {error}")
                    })?;
                    ind_rows += 1;
                }
            }
        }
        tx.commit()
            .map_err(|error| format!("提交分钟指标重算事务失败: {error}"))?;
    }

    checkpoint_five_day_intraday(&conn)?;
    Ok((all_codes.len(), ind_rows))
}

/// 查询每只股票已完整收盘的最近交易日（`max_minute >= 1455`），
/// 盘中误拉产生的残缺日不会计入已完成基准，下次盘后同步会自动按缺口覆盖修复。
pub fn query_stock_max_trade_dates(conn: &Connection) -> Result<HashMap<String, String>, String> {
    let mut stmt = conn
        .prepare(
            "SELECT ts_code, MAX(trade_date) \
             FROM minute_intraday_days \
             WHERE max_minute >= 1455 \
             GROUP BY ts_code",
        )
        .map_err(|error| format!("查询各股最新分钟日期失败: {error}"))?;
    let mut rows = stmt
        .query([])
        .map_err(|error| format!("执行各股最新分钟日期查询失败: {error}"))?;
    let mut out = HashMap::new();
    while let Ok(Some(row)) = rows.next() {
        if let (Ok(code), Ok(max_td)) = (row.get::<_, String>(0), row.get::<_, i32>(1))
            && !code.is_empty()
        {
            out.insert(code, format_trade_date_i32(max_td));
        }
    }
    Ok(out)
}

/// 查询 `trade_date >= min_trade_date` 窗口内存在上午盘缺失（`MIN(minute) >= 1300`）
/// 或尾盘残缺（`MAX(minute) < 1455`）的股票，返回每只股票最早的残缺交易日。
pub fn query_recent_incomplete_trade_dates(
    conn: &Connection,
    min_trade_date: &str,
) -> Result<HashMap<String, String>, String> {
    let Some(min_td) = parse_trade_date_i32(min_trade_date) else {
        return Ok(HashMap::new());
    };
    let mut stmt = conn
        .prepare(
            "SELECT ts_code, MIN(trade_date) \
             FROM ( \
                 SELECT ts_code, trade_date, MIN(minute) AS min_m, MAX(minute) AS max_m \
                 FROM minute_intraday_bars \
                 WHERE trade_date >= ? \
                 GROUP BY ts_code, trade_date \
             ) \
             WHERE min_m >= 1300 OR max_m < 1455 \
             GROUP BY ts_code",
        )
        .map_err(|error| format!("查询最近残缺分钟日期失败: {error}"))?;
    let mut rows = stmt
        .query(params![min_td])
        .map_err(|error| format!("执行最近残缺分钟日期查询失败: {error}"))?;
    let mut out = HashMap::new();
    while let Ok(Some(row)) = rows.next() {
        if let (Ok(code), Ok(min_inc_td)) = (row.get::<_, String>(0), row.get::<_, i32>(1))
            && !code.is_empty()
        {
            out.insert(code, format_trade_date_i32(min_inc_td));
        }
    }
    Ok(out)
}

pub fn query_five_day_intraday_db_summary(
    source_dir: &str,
) -> Result<FiveDayIntradayDbSummary, String> {
    let db_path = five_day_intraday_db_path(source_dir);
    if !db_path.exists() {
        return Ok(FiveDayIntradayDbSummary::default());
    }

    let conn = crate::data::open_db_readonly(&db_path)
        .map_err(|error| format!("只读打开分钟行情数据库失败: {error}"))?;
    let mut stmt = conn
        .prepare(
            "SELECT
                COUNT(DISTINCT ts_code),
                COALESCE(SUM(CAST(bar_count AS BIGINT)), 0),
                MIN(trade_date),
                MAX(trade_date),
                MAX(updated_at)
             FROM minute_intraday_days",
        )
        .map_err(|error| format!("查询分钟库摘要失败: {error}"))?;
    let mut rows = stmt
        .query([])
        .map_err(|error| format!("执行分钟库摘要查询失败: {error}"))?;
    if let Some(row) = rows
        .next()
        .map_err(|error| format!("读取分钟库摘要失败: {error}"))?
    {
        let stock_count: i64 = row.get(0).unwrap_or(0);
        let bar_count: i64 = row.get(1).unwrap_or(0);
        let min_trade_date = row
            .get::<_, Option<i32>>(2)
            .ok()
            .flatten()
            .map(format_trade_date_i32);
        let max_trade_date = row
            .get::<_, Option<i32>>(3)
            .ok()
            .flatten()
            .map(format_trade_date_i32);
        let last_synced_at: Option<String> = row.get(4).ok();
        Ok(FiveDayIntradayDbSummary {
            exists: true,
            stock_count: stock_count.max(0) as u64,
            bar_count: bar_count.max(0) as u64,
            min_trade_date,
            max_trade_date,
            last_synced_at,
        })
    } else {
        Ok(FiveDayIntradayDbSummary {
            exists: true,
            ..Default::default()
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[ignore = "manual rebuild minute_intraday_ind in LIANGHUA_SOURCE_DIR"]
    fn rebuild_minute_ind_from_env() {
        let source_dir =
            std::env::var("LIANGHUA_SOURCE_DIR").expect("请设置环境变量 LIANGHUA_SOURCE_DIR");
        let t0 = std::time::Instant::now();
        let (stocks, ind_rows) =
            recompute_five_day_indicators_from_db(&source_dir).expect("重算分钟指标失败");
        let summary = query_five_day_intraday_db_summary(&source_dir).expect("读取摘要失败");
        println!(
            "REBUILD_DONE in {:.2}s: stocks={} ind_rows={} summary={:?}",
            t0.elapsed().as_secs_f64(),
            stocks,
            ind_rows,
            summary
        );
    }
}
