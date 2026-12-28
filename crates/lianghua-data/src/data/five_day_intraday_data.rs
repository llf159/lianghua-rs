use std::fs::create_dir_all;

use chrono::Local;
use duckdb::{Connection, params};
use lianghua_provider::crawler::five_day_intraday::{FiveDayIntradayData, FiveDayIntradaySource};

use crate::data::five_day_intraday_db_path;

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

    tx.commit()
        .map_err(|error| format!("提交五日分钟写入事务失败: {error}"))?;
    Ok(saved_bars)
}

pub fn checkpoint_five_day_intraday(conn: &Connection) -> Result<(), String> {
    conn.execute_batch("CHECKPOINT;")
        .map_err(|error| format!("执行五日分钟库 CHECKPOINT 失败: {error}"))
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
