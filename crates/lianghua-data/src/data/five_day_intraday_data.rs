use std::collections::{BTreeMap, HashMap};
use std::fs::create_dir_all;

use chrono::Local;
use duckdb::{Connection, params};
use lianghua_provider::crawler::five_day_intraday::{
    FiveDayIntradayData, FiveDayIntradayDay, FiveDayIntradaySource, FiveDayMinuteBar,
};
use rayon::prelude::*;

use crate::data::{
    IndData,
    five_day_fields::{
        compute_five_day_features, eval_five_day_indicators, load_five_day_indicator_defs,
    },
    five_day_intraday_db_path,
};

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

pub fn open_five_day_intraday_db(source_dir: &str) -> Result<Connection, String> {
    let db_path = five_day_intraday_db_path(source_dir);
    if let Some(parent) = db_path.parent() {
        create_dir_all(parent).map_err(|error| {
            format!(
                "创建五日分钟数据库目录失败: path={}, err={error}",
                parent.display()
            )
        })?;
    }

    let conn = Connection::open(&db_path).map_err(|error| {
        format!(
            "打开五日分钟数据库失败: path={}, err={error}",
            db_path.display()
        )
    })?;
    conn.execute_batch(
        r#"
        CREATE TABLE IF NOT EXISTS five_day_intraday_bars (
            ts_code VARCHAR NOT NULL,
            trade_date VARCHAR NOT NULL,
            minute VARCHAR NOT NULL,
            price DOUBLE NOT NULL,
            open DOUBLE,
            high DOUBLE,
            low DOUBLE,
            vol_shares DOUBLE NOT NULL,
            amount DOUBLE,
            avg_price DOUBLE,
            source VARCHAR NOT NULL
        );

        CREATE TABLE IF NOT EXISTS five_day_intraday_days (
            ts_code VARCHAR NOT NULL,
            trade_date VARCHAR NOT NULL,
            pre_close DOUBLE,
            bar_count BIGINT NOT NULL,
            source VARCHAR NOT NULL,
            updated_at VARCHAR NOT NULL
        );

        CREATE TABLE IF NOT EXISTS five_day_intraday_features (
            ts_code VARCHAR NOT NULL,
            trade_date VARCHAR NOT NULL,
            f5_kurt DOUBLE,
            f5_vol_cv DOUBLE,
            f5_dn_damp DOUBLE,
            f5_roller DOUBLE,
            f5_d0_wick DOUBLE,
            f5_d0_top_dwell DOUBLE,
            f5_d0_top_dump DOUBLE,
            f5_d0_worst_1m DOUBLE,
            f5_pulse_asym DOUBLE,
            f5_dn_pulse DOUBLE,
            f5_vwap_dev DOUBLE,
            f5_d0_vwap_dev DOUBLE,
            f5_med_amt DOUBLE,
            f5_open30_ret DOUBLE,
            f5_tail30_ret DOUBLE,
            f5_pm_am_vol DOUBLE,
            f5_ret_ac DOUBLE,
            updated_at VARCHAR NOT NULL,
            PRIMARY KEY (ts_code, trade_date)
        );
        ALTER TABLE five_day_intraday_features ADD COLUMN IF NOT EXISTS f5_pm_am_vol DOUBLE;
        ALTER TABLE five_day_intraday_features ADD COLUMN IF NOT EXISTS f5_ret_ac DOUBLE;

        CREATE TABLE IF NOT EXISTS five_day_intraday_ind (
            ts_code VARCHAR NOT NULL,
            trade_date VARCHAR NOT NULL,
            name VARCHAR NOT NULL,
            value DOUBLE NOT NULL,
            updated_at VARCHAR NOT NULL,
            PRIMARY KEY (ts_code, trade_date, name)
        );
        "#,
    )
    .map_err(|error| format!("初始化五日分钟数据库表失败: {error}"))?;
    Ok(conn)
}

/// 批量替换一组股票的五日分钟数据（单事务内先按 `ts_code` 清理旧行，再用 Appender 批量写入）。
pub fn replace_five_day_intraday_batch(
    conn: &mut Connection,
    items: &[FiveDayIntradayData],
) -> Result<usize, String> {
    replace_five_day_intraday_batch_with_inds(conn, items, &[])
}

/// 批量替换一组股票的五日分钟数据，并同步计算维护 `ind.toml` 中的 `scope = "five_day"` 指标。
pub fn replace_five_day_intraday_batch_with_inds(
    conn: &mut Connection,
    items: &[FiveDayIntradayData],
    ind_defs: &[IndData],
) -> Result<usize, String> {
    if items.is_empty() {
        return Ok(0);
    }

    let updated_at = Local::now().format("%Y-%m-%d %H:%M:%S").to_string();
    let tx = conn
        .transaction()
        .map_err(|error| format!("开启五日分钟写入事务失败: {error}"))?;

    {
        let mut del_bars = tx
            .prepare("DELETE FROM five_day_intraday_bars WHERE ts_code = ?")
            .map_err(|error| format!("预编译删除旧分钟行失败: {error}"))?;
        let mut del_days = tx
            .prepare("DELETE FROM five_day_intraday_days WHERE ts_code = ?")
            .map_err(|error| format!("预编译删除旧日摘要失败: {error}"))?;
        for item in items {
            del_bars
                .execute(params![item.ts_code.as_str()])
                .map_err(|error| format!("删除旧分钟行失败 {}: {error}", item.ts_code))?;
            del_days
                .execute(params![item.ts_code.as_str()])
                .map_err(|error| format!("删除旧日摘要失败 {}: {error}", item.ts_code))?;
        }
    }

    let mut saved_bars = 0usize;
    {
        let mut bars_app = tx
            .appender("five_day_intraday_bars")
            .map_err(|error| format!("创建分钟 Appender 失败: {error}"))?;
        let mut days_app = tx
            .appender("five_day_intraday_days")
            .map_err(|error| format!("创建日摘要 Appender 失败: {error}"))?;

        for item in items {
            let src = source_code(item.source);
            for day in &item.days {
                days_app
                    .append_row(params![
                        item.ts_code.as_str(),
                        day.trade_date.as_str(),
                        day.pre_close,
                        day.bars.len() as i64,
                        src,
                        updated_at.as_str(),
                    ])
                    .map_err(|error| {
                        format!(
                            "写入五日分钟日摘要失败 {} {}: {error}",
                            item.ts_code, day.trade_date
                        )
                    })?;

                for bar in &day.bars {
                    bars_app
                        .append_row(params![
                            item.ts_code.as_str(),
                            day.trade_date.as_str(),
                            bar.minute.as_str(),
                            bar.price,
                            bar.open,
                            bar.high,
                            bar.low,
                            bar.vol_shares,
                            bar.amount,
                            bar.avg_price,
                            src,
                        ])
                        .map_err(|error| {
                            format!(
                                "写入五日分钟明细失败 {} {} {}: {error}",
                                item.ts_code, day.trade_date, bar.minute
                            )
                        })?;
                    saved_bars += 1;
                }
            }
        }
    }

    {
        let mut upsert_feat = tx
            .prepare(
                "INSERT OR REPLACE INTO five_day_intraday_features (
                    ts_code, trade_date, f5_kurt, f5_vol_cv, f5_dn_damp, f5_roller,
                    f5_d0_wick, f5_d0_top_dwell, f5_d0_top_dump, f5_d0_worst_1m,
                    f5_pulse_asym, f5_dn_pulse, f5_vwap_dev, f5_d0_vwap_dev,
                    f5_med_amt, f5_open30_ret, f5_tail30_ret, f5_pm_am_vol, f5_ret_ac, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            )
            .map_err(|error| format!("预编译写入五日分钟特征失败: {error}"))?;
        for item in items {
            if let Some(feat) = compute_five_day_features(item) {
                upsert_feat
                    .execute(params![
                        feat.ts_code.as_str(),
                        feat.trade_date.as_str(),
                        feat.kurt,
                        feat.vol_cv,
                        feat.dn_damp,
                        feat.roller,
                        feat.d0_wick,
                        feat.d0_top_dwell,
                        feat.d0_top_dump,
                        feat.d0_worst_1m,
                        feat.pulse_asym,
                        feat.dn_pulse,
                        feat.vwap_dev,
                        feat.d0_vwap_dev,
                        feat.med_amt,
                        feat.open30_ret,
                        feat.tail30_ret,
                        feat.pm_am_vol,
                        feat.ret_ac,
                        updated_at.as_str(),
                    ])
                    .map_err(|error| {
                        format!(
                            "写入五日分钟特征失败 {} {}: {error}",
                            feat.ts_code, feat.trade_date
                        )
                    })?;
            }
        }
    }

    if !ind_defs.is_empty() {
        let mut upsert_ind = tx
            .prepare(
                "INSERT OR REPLACE INTO five_day_intraday_ind \
                 (ts_code, trade_date, name, value, updated_at) VALUES (?, ?, ?, ?, ?)",
            )
            .map_err(|error| format!("预编译写入五日分时指标失败: {error}"))?;
        for item in items {
            let Some(last_date) = item
                .days
                .last()
                .map(|d| d.trade_date.as_str())
                .filter(|d| !d.is_empty())
            else {
                continue;
            };
            for (name, val) in eval_five_day_indicators(item, ind_defs) {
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
                            "写入五日分时指标失败 {} {} {}: {error}",
                            item.ts_code, last_date, name
                        )
                    })?;
            }
        }
    }

    tx.commit()
        .map_err(|error| format!("提交五日分钟写入事务失败: {error}"))?;
    Ok(saved_bars)
}

pub fn checkpoint_five_day_intraday(conn: &Connection) -> Result<(), String> {
    conn.execute_batch("CHECKPOINT;")
        .map_err(|error| format!("执行五日分钟库 CHECKPOINT 失败: {error}"))
}

/// 基于本地已下载的 `five_day_intraday_bars` 与 `five_day_intraday_days` 离线全量重算
/// `five_day_intraday_features` 与 `ind.toml` 中所有 `scope = "five_day"` 指标（`five_day_intraday_ind`）。
/// 返回 `(重算股票数, 写入动态指标行数)`。
pub fn recompute_five_day_indicators_from_db(source_dir: &str) -> Result<(usize, usize), String> {
    let db_path = five_day_intraday_db_path(source_dir);
    if !db_path.exists() {
        return Err("五日分钟数据库尚未创建，请先下载五日分钟数据。".to_string());
    }

    let ind_defs = load_five_day_indicator_defs(source_dir);
    let mut conn = open_five_day_intraday_db(source_dir)?;

    let mut pre_close_map: HashMap<(String, String), Option<f64>> = HashMap::new();
    {
        let mut stmt = conn
            .prepare("SELECT ts_code, trade_date, pre_close FROM five_day_intraday_days")
            .map_err(|error| format!("读取五日分钟日摘要失败: {error}"))?;
        let mut rows = stmt
            .query([])
            .map_err(|error| format!("查询五日分钟日摘要失败: {error}"))?;
        while let Ok(Some(row)) = rows.next() {
            if let (Ok(ts_code), Ok(trade_date)) = (row.get::<_, String>(0), row.get::<_, String>(1))
            {
                let pre_close = row.get::<_, Option<f64>>(2).ok().flatten();
                pre_close_map.insert((ts_code, trade_date), pre_close);
            }
        }
    }

    let mut grouped: BTreeMap<String, BTreeMap<String, Vec<FiveDayMinuteBar>>> = BTreeMap::new();
    {
        let mut stmt = conn
            .prepare(
                "SELECT ts_code, trade_date, minute, price, open, high, low, vol_shares, amount, avg_price \
                 FROM five_day_intraday_bars \
                 ORDER BY ts_code, trade_date, minute",
            )
            .map_err(|error| format!("读取五日分钟明细失败: {error}"))?;
        let mut rows = stmt
            .query([])
            .map_err(|error| format!("查询五日分钟明细失败: {error}"))?;
        while let Ok(Some(row)) = rows.next() {
            let (Ok(ts_code), Ok(trade_date), Ok(minute), Ok(price), Ok(vol_shares)) = (
                row.get::<_, String>(0),
                row.get::<_, String>(1),
                row.get::<_, String>(2),
                row.get::<_, f64>(3),
                row.get::<_, f64>(7),
            ) else {
                continue;
            };
            grouped
                .entry(ts_code)
                .or_default()
                .entry(trade_date)
                .or_default()
                .push(FiveDayMinuteBar {
                    minute,
                    price,
                    open: row.get::<_, Option<f64>>(4).ok().flatten(),
                    high: row.get::<_, Option<f64>>(5).ok().flatten(),
                    low: row.get::<_, Option<f64>>(6).ok().flatten(),
                    vol_shares,
                    amount: row.get::<_, Option<f64>>(8).ok().flatten(),
                    avg_price: row.get::<_, Option<f64>>(9).ok().flatten(),
                });
        }
    }

    if grouped.is_empty() {
        return Err("五日分钟数据库中暂无分钟明细数据，请先下载五日分钟数据。".to_string());
    }

    let items: Vec<FiveDayIntradayData> = grouped
        .into_iter()
        .map(|(ts_code, day_map)| {
            let days = day_map
                .into_iter()
                .map(|(trade_date, bars)| {
                    let pre_close = pre_close_map
                        .get(&(ts_code.clone(), trade_date.clone()))
                        .copied()
                        .flatten();
                    FiveDayIntradayDay {
                        trade_date,
                        pre_close,
                        bars,
                    }
                })
                .collect();
            FiveDayIntradayData {
                source: FiveDayIntradaySource::Eastmoney,
                ts_code,
                days,
            }
        })
        .collect();

    let stock_count = items.len();
    let computed: Vec<_> = items
        .par_iter()
        .map(|item| {
            let feat = compute_five_day_features(item);
            let last_date = item
                .days
                .last()
                .map(|d| d.trade_date.clone())
                .filter(|d| !d.is_empty());
            let inds = if last_date.is_some() && !ind_defs.is_empty() {
                eval_five_day_indicators(item, &ind_defs)
            } else {
                Vec::new()
            };
            (item.ts_code.clone(), last_date, feat, inds)
        })
        .collect();

    let updated_at = Local::now().format("%Y-%m-%d %H:%M:%S").to_string();
    let tx = conn
        .transaction()
        .map_err(|error| format!("开启五日分时重算事务失败: {error}"))?;

    tx.execute("DELETE FROM five_day_intraday_ind", [])
        .map_err(|error| format!("清空旧五日分时指标表失败: {error}"))?;

    let mut ind_rows = 0usize;
    {
        let mut upsert_feat = tx
            .prepare(
                "INSERT OR REPLACE INTO five_day_intraday_features (
                    ts_code, trade_date, f5_kurt, f5_vol_cv, f5_dn_damp, f5_roller,
                    f5_d0_wick, f5_d0_top_dwell, f5_d0_top_dump, f5_d0_worst_1m,
                    f5_pulse_asym, f5_dn_pulse, f5_vwap_dev, f5_d0_vwap_dev,
                    f5_med_amt, f5_open30_ret, f5_tail30_ret, f5_pm_am_vol, f5_ret_ac, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            )
            .map_err(|error| format!("预编译写入五日分钟特征失败: {error}"))?;
        let mut upsert_ind = tx
            .prepare(
                "INSERT OR REPLACE INTO five_day_intraday_ind \
                 (ts_code, trade_date, name, value, updated_at) VALUES (?, ?, ?, ?, ?)",
            )
            .map_err(|error| format!("预编译写入五日分时指标失败: {error}"))?;

        for (ts_code, last_date, feat, inds) in computed {
            if let Some(feat) = feat {
                upsert_feat
                    .execute(params![
                        feat.ts_code.as_str(),
                        feat.trade_date.as_str(),
                        feat.kurt,
                        feat.vol_cv,
                        feat.dn_damp,
                        feat.roller,
                        feat.d0_wick,
                        feat.d0_top_dwell,
                        feat.d0_top_dump,
                        feat.d0_worst_1m,
                        feat.pulse_asym,
                        feat.dn_pulse,
                        feat.vwap_dev,
                        feat.d0_vwap_dev,
                        feat.med_amt,
                        feat.open30_ret,
                        feat.tail30_ret,
                        feat.pm_am_vol,
                        feat.ret_ac,
                        updated_at.as_str(),
                    ])
                    .map_err(|error| {
                        format!(
                            "重算写入五日分钟特征失败 {} {}: {error}",
                            feat.ts_code, feat.trade_date
                        )
                    })?;
            }
            if let Some(td) = last_date {
                for (name, val) in inds {
                    upsert_ind
                        .execute(params![
                            ts_code.as_str(),
                            td.as_str(),
                            name.as_str(),
                            val,
                            updated_at.as_str(),
                        ])
                        .map_err(|error| {
                            format!("重算写入五日分时指标失败 {ts_code} {td} {name}: {error}")
                        })?;
                    ind_rows += 1;
                }
            }
        }
    }

    tx.commit()
        .map_err(|error| format!("提交五日分时重算事务失败: {error}"))?;
    checkpoint_five_day_intraday(&conn)?;
    Ok((stock_count, ind_rows))
}

pub fn query_five_day_intraday_db_summary(
    source_dir: &str,
) -> Result<FiveDayIntradayDbSummary, String> {
    let db_path = five_day_intraday_db_path(source_dir);
    if !db_path.exists() {
        return Ok(FiveDayIntradayDbSummary::default());
    }

    let conn = crate::data::open_db_readonly(&db_path)
        .map_err(|error| format!("只读打开五日分钟数据库失败: {error}"))?;
    let mut stmt = conn
        .prepare(
            "SELECT
                COUNT(DISTINCT ts_code),
                COALESCE(SUM(bar_count), 0),
                MIN(trade_date),
                MAX(trade_date),
                MAX(updated_at)
             FROM five_day_intraday_days",
        )
        .map_err(|error| format!("查询五日分钟库摘要失败: {error}"))?;
    let mut rows = stmt
        .query([])
        .map_err(|error| format!("执行五日分钟库摘要查询失败: {error}"))?;
    if let Some(row) = rows
        .next()
        .map_err(|error| format!("读取五日分钟库摘要失败: {error}"))?
    {
        let stock_count: i64 = row.get(0).unwrap_or(0);
        let bar_count: i64 = row.get(1).unwrap_or(0);
        let min_trade_date: Option<String> = row.get(2).ok();
        let max_trade_date: Option<String> = row.get(3).ok();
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
