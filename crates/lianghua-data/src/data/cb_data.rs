use std::{collections::HashSet, fs::create_dir_all};

use duckdb::{Connection, params};
use lianghua_model::{CbBasicRow, CbDailyRow};

use crate::data::cb_db_path;

pub fn open_cb_db(source_dir: &str) -> Result<Connection, String> {
    let db_path = cb_db_path(source_dir);
    if let Some(parent) = db_path.parent() {
        create_dir_all(parent).map_err(|error| {
            format!(
                "创建可转债数据库目录失败: path={}, err={error}",
                parent.display()
            )
        })?;
    }

    let conn = Connection::open(&db_path).map_err(|error| {
        format!(
            "打开可转债数据库失败: path={}, err={error}",
            db_path.display()
        )
    })?;
    conn.execute_batch(
        r#"
        CREATE TABLE IF NOT EXISTS cb_basic (
            ts_code VARCHAR PRIMARY KEY,
            bond_full_name VARCHAR NOT NULL,
            bond_short_name VARCHAR NOT NULL,
            cb_type VARCHAR NOT NULL,
            cb_code VARCHAR NOT NULL,
            stk_code VARCHAR NOT NULL,
            stk_short_name VARCHAR NOT NULL,
            maturity DOUBLE,
            par DOUBLE,
            issue_price DOUBLE,
            issue_size DOUBLE,
            remain_size DOUBLE,
            value_date VARCHAR NOT NULL,
            maturity_date VARCHAR NOT NULL,
            rate_type VARCHAR NOT NULL,
            coupon_rate DOUBLE,
            add_rate DOUBLE,
            pay_per_year DOUBLE,
            list_date VARCHAR NOT NULL,
            delist_date VARCHAR NOT NULL,
            exchange VARCHAR NOT NULL,
            conv_start_date VARCHAR NOT NULL,
            conv_end_date VARCHAR NOT NULL,
            conv_stop_date VARCHAR NOT NULL,
            first_conv_price DOUBLE,
            conv_price DOUBLE,
            rate_clause VARCHAR NOT NULL,
            put_clause VARCHAR NOT NULL,
            call_clause VARCHAR NOT NULL,
            conv_clause VARCHAR NOT NULL,
            reset_clause VARCHAR NOT NULL,
            rating_comp VARCHAR NOT NULL,
            issue_rating VARCHAR NOT NULL,
            newest_rating VARCHAR NOT NULL,
            maturity_call_price DOUBLE,
            updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
        );
        CREATE INDEX IF NOT EXISTS idx_cb_basic_stk_code
            ON cb_basic(stk_code);

        CREATE TABLE IF NOT EXISTS cb_daily (
            ts_code VARCHAR NOT NULL,
            trade_date VARCHAR NOT NULL,
            pre_close DOUBLE,
            open DOUBLE,
            high DOUBLE,
            low DOUBLE,
            close DOUBLE,
            change DOUBLE,
            pct_chg DOUBLE,
            vol DOUBLE,
            amount DOUBLE,
            cb_value DOUBLE,
            bond_value DOUBLE,
            cb_over_rate DOUBLE,
            bond_over_rate DOUBLE
        );
        CREATE INDEX IF NOT EXISTS idx_cb_daily_date_code
            ON cb_daily(trade_date, ts_code);
        CREATE INDEX IF NOT EXISTS idx_cb_daily_code_date
            ON cb_daily(ts_code, trade_date);

        CREATE TABLE IF NOT EXISTS cb_sync_log (
            trade_date VARCHAR PRIMARY KEY,
            row_count BIGINT NOT NULL,
            synced_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
        );
        "#,
    )
    .map_err(|error| format!("初始化可转债数据库失败: {error}"))?;
    Ok(conn)
}

pub fn replace_cb_basic(conn: &mut Connection, rows: &[CbBasicRow]) -> Result<(), String> {
    let tx = conn
        .transaction()
        .map_err(|error| format!("创建 cb_basic 写入事务失败: {error}"))?;
    tx.execute("DELETE FROM cb_basic", [])
        .map_err(|error| format!("清空旧 cb_basic 失败: {error}"))?;

    for row in rows {
        tx.execute(
            r#"
            INSERT INTO cb_basic (
                ts_code, bond_full_name, bond_short_name, cb_type, cb_code,
                stk_code, stk_short_name, maturity, par, issue_price,
                issue_size, remain_size, value_date, maturity_date, rate_type,
                coupon_rate, add_rate, pay_per_year, list_date, delist_date,
                exchange, conv_start_date, conv_end_date, conv_stop_date,
                first_conv_price, conv_price, rate_clause, put_clause,
                call_clause, conv_clause, reset_clause, rating_comp,
                issue_rating, newest_rating, maturity_call_price, updated_at
            )
            VALUES (
                ?, ?, ?, ?, ?,
                ?, ?, ?, ?, ?,
                ?, ?, ?, ?, ?,
                ?, ?, ?, ?, ?,
                ?, ?, ?, ?,
                ?, ?, ?, ?,
                ?, ?, ?, ?,
                ?, ?, ?, now()
            )
            "#,
            params![
                &row.ts_code,
                &row.bond_full_name,
                &row.bond_short_name,
                &row.cb_type,
                &row.cb_code,
                &row.stk_code,
                &row.stk_short_name,
                row.maturity,
                row.par,
                row.issue_price,
                row.issue_size,
                row.remain_size,
                &row.value_date,
                &row.maturity_date,
                &row.rate_type,
                row.coupon_rate,
                row.add_rate,
                row.pay_per_year,
                &row.list_date,
                &row.delist_date,
                &row.exchange,
                &row.conv_start_date,
                &row.conv_end_date,
                &row.conv_stop_date,
                row.first_conv_price,
                row.conv_price,
                &row.rate_clause,
                &row.put_clause,
                &row.call_clause,
                &row.conv_clause,
                &row.reset_clause,
                &row.rating_comp,
                &row.issue_rating,
                &row.newest_rating,
                row.maturity_call_price,
            ],
        )
        .map_err(|error| format!("写入 cb_basic 失败: ts_code={}, err={error}", row.ts_code))?;
    }

    tx.commit()
        .map_err(|error| format!("提交 cb_basic 写入事务失败: {error}"))
}

pub fn load_synced_cb_trade_dates(conn: &Connection) -> Result<HashSet<String>, String> {
    let mut stmt = conn
        .prepare("SELECT trade_date FROM cb_sync_log")
        .map_err(|error| format!("预编译可转债同步日期查询失败: {error}"))?;
    let mut rows = stmt
        .query([])
        .map_err(|error| format!("查询可转债同步日期失败: {error}"))?;
    let mut dates = HashSet::new();

    while let Some(row) = rows
        .next()
        .map_err(|error| format!("读取可转债同步日期失败: {error}"))?
    {
        let trade_date: String = row
            .get(0)
            .map_err(|error| format!("读取可转债交易日期失败: {error}"))?;
        dates.insert(trade_date);
    }
    Ok(dates)
}

pub fn replace_cb_daily_trade_date(
    conn: &mut Connection,
    trade_date: &str,
    rows: &[CbDailyRow],
) -> Result<(), String> {
    if let Some(row) = rows.iter().find(|row| row.trade_date != trade_date) {
        return Err(format!(
            "cb_daily 交易日期不匹配: 请求 {trade_date}，返回 {} / {}",
            row.ts_code, row.trade_date
        ));
    }

    let tx = conn
        .transaction()
        .map_err(|error| format!("创建可转债日线写入事务失败: {error}"))?;
    tx.execute("DELETE FROM cb_daily WHERE trade_date = ?", [trade_date])
        .map_err(|error| format!("删除 {trade_date} 旧可转债日线失败: {error}"))?;

    {
        let mut appender = tx
            .appender("cb_daily")
            .map_err(|error| format!("创建 cb_daily Appender 失败: {error}"))?;
        for row in rows {
            appender
                .append_row(params![
                    &row.ts_code,
                    &row.trade_date,
                    row.pre_close,
                    row.open,
                    row.high,
                    row.low,
                    row.close,
                    row.change,
                    row.pct_chg,
                    row.vol,
                    row.amount,
                    row.cb_value,
                    row.bond_value,
                    row.cb_over_rate,
                    row.bond_over_rate,
                ])
                .map_err(|error| {
                    format!(
                        "写入 cb_daily 失败: trade_date={}, ts_code={}, err={error}",
                        row.trade_date, row.ts_code
                    )
                })?;
        }
        appender
            .flush()
            .map_err(|error| format!("刷新 cb_daily Appender 失败: {error}"))?;
    }

    tx.execute(
        r#"
        INSERT INTO cb_sync_log (trade_date, row_count, synced_at)
        VALUES (?, ?, now())
        ON CONFLICT (trade_date) DO UPDATE SET
            row_count = EXCLUDED.row_count,
            synced_at = now()
        "#,
        params![trade_date, rows.len() as i64],
    )
    .map_err(|error| format!("记录 {trade_date} 可转债同步状态失败: {error}"))?;

    tx.commit()
        .map_err(|error| format!("提交 {trade_date} 可转债写入事务失败: {error}"))
}

pub fn checkpoint_cb_db(conn: &Connection) -> Result<(), String> {
    conn.execute_batch("CHECKPOINT")
        .map_err(|error| format!("可转债数据库 CHECKPOINT 失败: {error}"))
}
