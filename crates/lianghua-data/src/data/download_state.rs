use std::collections::{HashMap, HashSet};

use duckdb::Connection;

use super::{load_stock_list, source_db_path, stock_list_path};

pub struct PendingStockRepair {
    pub ts_code: String,
    pub start_date: String,
    pub end_date: String,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PendingDerivedRebuild {
    pub component: String,
    pub start_date: String,
    pub end_date: String,
}

pub fn load_pending_stock_repairs(conn: &Connection) -> Result<Vec<PendingStockRepair>, String> {
    super::read_with_retry("读取待补救行情清单", || -> Result<_, String> {
        let exists: bool = conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM information_schema.tables WHERE table_name = 'pending_stock_repair')",
                [],
                |row| row.get(0),
            )
            .map_err(|e| format!("检查行情待补救记录失败: {e}"))?;
        if !exists {
            return Ok(Vec::new());
        }
        let mut stmt = conn
            .prepare(
                "SELECT ts_code, start_date, end_date FROM pending_stock_repair ORDER BY ts_code",
            )
            .map_err(|e| format!("准备行情待补救查询失败: {e}"))?;
        stmt.query_map([], |row| {
            Ok(PendingStockRepair {
                ts_code: row.get(0)?,
                start_date: row.get(1)?,
                end_date: row.get(2)?,
            })
        })
        .map_err(|e| format!("查询行情待补救记录失败: {e}"))?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| format!("读取行情待补救记录失败: {e}"))
    })
}

pub fn load_missing_stock_codes(
    source_dir: &str,
    conn: &Connection,
) -> Result<Vec<String>, String> {
    if !stock_list_path(source_dir).exists() {
        return Ok(Vec::new());
    }
    let mut stmt = conn
        .prepare("SELECT ts_code, MIN(trade_date), MAX(trade_date) FROM stock_data WHERE adj_type = 'qfq' GROUP BY ts_code")
        .map_err(|e| format!("准备行情覆盖检查失败: {e}"))?;
    let existing = stmt
        .query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
            ))
        })
        .map_err(|e| format!("查询行情覆盖失败: {e}"))?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| format!("读取行情覆盖失败: {e}"))?;
    let earliest_date = existing.iter().map(|(_, min_date, _)| min_date.as_str()).min();
    let latest_date = existing.iter().map(|(_, _, max_date)| max_date.as_str()).max();
    let confirmed_empty_delisted = load_confirmed_empty_delisted_stocks(conn)?;
    let codes = existing
        .iter()
        .map(|(code, _, _)| code.as_str())
        .collect::<HashSet<_>>();
    let mut missing = load_stock_list(source_dir)?
        .into_iter()
        .filter(|row| {
            let listed_ok = row.get(5).is_none_or(|date| {
                date.trim().is_empty() || latest_date.is_none_or(|latest| date.as_str() <= latest)
            });
            if !listed_ok {
                return false;
            }
            if super::stock_list_row_is_delisted(row) {
                let ts_code = row.first().map(|code| code.trim()).unwrap_or_default();
                if let (Some(confirmed_start), Some(earliest)) =
                    (confirmed_empty_delisted.get(ts_code), earliest_date)
                    && confirmed_start.as_str() <= earliest
                {
                    return false;
                }
                return match super::stock_list_row_delist_date(row) {
                    Some(delist_date) => {
                        earliest_date.is_none_or(|earliest| delist_date >= earliest)
                    }
                    None => false,
                };
            }
            true
        })
        .filter_map(|row| row.first().map(|code| code.trim().to_string()))
        .filter(|code| !code.is_empty() && !codes.contains(code.as_str()))
        .collect::<Vec<_>>();
    missing.sort();
    missing.dedup();
    Ok(missing)
}

pub fn load_confirmed_empty_delisted_stocks(
    conn: &Connection,
) -> Result<HashMap<String, String>, String> {
    super::read_with_retry("读取已确认无行情退市股清单", || -> Result<_, String> {
        let exists: bool = conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM information_schema.tables WHERE table_name = 'confirmed_empty_delisted_stock')",
                [],
                |row| row.get(0),
            )
            .map_err(|e| format!("检查已确认无行情退市股表失败: {e}"))?;
        if !exists {
            return Ok(HashMap::new());
        }
        let mut stmt = conn
            .prepare("SELECT ts_code, start_date FROM confirmed_empty_delisted_stock")
            .map_err(|e| format!("准备读取已确认无行情退市股失败: {e}"))?;
        stmt.query_map([], |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)))
            .map_err(|e| format!("查询已确认无行情退市股失败: {e}"))?
            .collect::<Result<HashMap<_, _>, _>>()
            .map_err(|e| format!("读取已确认无行情退市股失败: {e}"))
    })
}

pub fn sync_confirmed_empty_delisted_stocks(
    conn: &Connection,
    empty_entries: &[(&str, &str)],
    non_empty_codes: &[&str],
) -> Result<(), String> {
    if empty_entries.is_empty() && non_empty_codes.is_empty() {
        return Ok(());
    }
    if !empty_entries.is_empty() {
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS confirmed_empty_delisted_stock(ts_code VARCHAR PRIMARY KEY, start_date VARCHAR NOT NULL)",
        )
        .map_err(|e| format!("创建已确认无行情退市股记录表失败: {e}"))?;
        let pending_stock_table_exists: bool = conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM information_schema.tables WHERE table_name = 'pending_stock_repair')",
                [],
                |row| row.get(0),
            )
            .map_err(|e| format!("检查待补救行情表失败: {e}"))?;
        let pending_chip_table_exists: bool = conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM information_schema.tables WHERE table_name = 'pending_chip_repair')",
                [],
                |row| row.get(0),
            )
            .map_err(|e| format!("检查待修复筹码表失败: {e}"))?;
        for (ts_code, start_date) in empty_entries {
            conn.execute(
                "INSERT INTO confirmed_empty_delisted_stock(ts_code, start_date) VALUES (?, ?) ON CONFLICT(ts_code) DO UPDATE SET start_date = LEAST(confirmed_empty_delisted_stock.start_date, excluded.start_date)",
                duckdb::params![ts_code, start_date],
            )
            .map_err(|e| format!("记录已确认无行情退市股失败: {e}"))?;
            if pending_stock_table_exists {
                conn.execute(
                    "DELETE FROM pending_stock_repair WHERE ts_code = ? AND start_date >= ?",
                    duckdb::params![ts_code, start_date],
                )
                .map_err(|e| format!("清除无行情退市股待补救记录失败: {e}"))?;
            }
            if pending_chip_table_exists {
                let has_qfq: bool = conn
                    .query_row(
                        "SELECT EXISTS(SELECT 1 FROM stock_data WHERE ts_code = ? AND adj_type = 'qfq')",
                        [ts_code],
                        |row| row.get(0),
                    )
                    .unwrap_or(false);
                if !has_qfq {
                    conn.execute(
                        "DELETE FROM pending_chip_repair WHERE ts_code = ?",
                        [ts_code],
                    )
                    .map_err(|e| format!("清除无行情退市股筹码待修记录失败: {e}"))?;
                }
            }
        }
    }
    if !non_empty_codes.is_empty() {
        let exists: bool = conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM information_schema.tables WHERE table_name = 'confirmed_empty_delisted_stock')",
                [],
                |row| row.get(0),
            )
            .map_err(|e| format!("检查已确认无行情退市股表失败: {e}"))?;
        if exists {
            for ts_code in non_empty_codes {
                conn.execute(
                    "DELETE FROM confirmed_empty_delisted_stock WHERE ts_code = ?",
                    [ts_code],
                )
                .map_err(|e| format!("清除已确认无行情退市股记录失败: {e}"))?;
            }
        }
    }
    Ok(())
}

pub fn open_source_db_readonly(source_dir: &str) -> Result<Connection, String> {
    super::open_db_readonly(source_db_path(source_dir))
        .map_err(|e| format!("打开行情库检查下载状态失败: {e}"))
}

pub fn ensure_stock_data_ready_for_derived(source_dir: &str) -> Result<(), String> {
    if !source_db_path(source_dir).exists() {
        return Err("原始行情库不存在，禁止计算后续数据库，请先下载行情。".to_string());
    }
    let conn = open_source_db_readonly(source_dir)?;
    let pending = load_pending_stock_repairs(&conn)?;
    if !pending.is_empty() {
        return Err(format!(
            "{} 只股票的行情修复尚未完成，禁止后续计算，请先完成行情修复（{}）。",
            pending.len(),
            pending
                .iter()
                .take(12)
                .map(|item| item.ts_code.as_str())
                .collect::<Vec<_>>()
                .join("、")
        ));
    }
    let has_rows: bool = super::read_with_retry("读取行情可用状态", || {
        conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM stock_data WHERE adj_type='qfq')",
            [],
            |row| row.get(0),
        )
    })
    .map_err(|e| format!("读取行情状态失败: {e}"))?;
    if !has_rows {
        return Err("原始行情库没有前复权数据，请先下载行情。".to_string());
    }
    Ok(())
}

// 调用方须与行情写入共用事务，避免源数据与筹码待修记录只提交一方。
pub fn mark_chip_repairs_required(
    conn: &Connection,
    codes: &HashSet<String>,
) -> Result<(), String> {
    if codes.is_empty() {
        return Ok(());
    }
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS pending_chip_repair(ts_code VARCHAR PRIMARY KEY)",
    )
    .map_err(|e| format!("创建筹码修复记录失败: {e}"))?;
    for code in codes {
        conn.execute(
            "INSERT INTO pending_chip_repair(ts_code) VALUES (?) ON CONFLICT(ts_code) DO NOTHING",
            [code.as_str()],
        )
        .map_err(|e| format!("记录筹码待修复股票失败: {e}"))?;
    }
    Ok(())
}

pub fn load_pending_chip_repairs(conn: &Connection) -> Result<Vec<String>, String> {
    super::read_with_retry("读取筹码待修复清单", || -> Result<_, String> {
        let exists: bool = conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM information_schema.tables WHERE table_name='pending_chip_repair')",
                [],
                |row| row.get(0),
            )
            .map_err(|e| e.to_string())?;
        if !exists {
            return Ok(Vec::new());
        }
        let mut stmt = conn
            .prepare("SELECT ts_code FROM pending_chip_repair ORDER BY ts_code")
            .map_err(|e| e.to_string())?;
        stmt.query_map([], |row| row.get(0))
            .map_err(|e| e.to_string())?
            .collect::<Result<_, _>>()
            .map_err(|e| e.to_string())
    })
}

pub fn clear_pending_chip_repairs(conn: &Connection, codes: &[String]) -> Result<(), String> {
    if codes.is_empty() {
        return Ok(());
    }
    let exists: bool = conn
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM information_schema.tables WHERE table_name='pending_chip_repair')",
            [],
            |row| row.get(0),
        )
        .map_err(|e| e.to_string())?;
    if !exists {
        return Ok(());
    }
    conn.execute_batch("BEGIN TRANSACTION")
        .map_err(|e| e.to_string())?;
    let result = (|| -> Result<(), String> {
        for code in codes {
            conn.execute("DELETE FROM pending_chip_repair WHERE ts_code=?", [code])
                .map_err(|e| e.to_string())?;
        }
        conn.execute_batch("COMMIT").map_err(|e| e.to_string())
    })();
    if result.is_err() {
        let _ = conn.execute_batch("ROLLBACK");
        return result;
    }
    let _ = conn.execute_batch("DROP TABLE IF EXISTS completed_chip_repair");
    Ok(())
}

// 仅完整覆盖原始行情的重建可清除历史筹码待修记录。
pub fn complete_chip_rebuild(
    source_dir: &str,
    start_date: &str,
    end_date: &str,
) -> Result<(), String> {
    let check = open_source_db_readonly(source_dir)?;
    let codes = load_pending_chip_repairs(&check)?;
    if codes.is_empty() {
        return Ok(());
    }
    let (source_start, source_end): (Option<String>, Option<String>) = check
        .query_row(
            "SELECT MIN(trade_date), MAX(trade_date) FROM stock_data WHERE adj_type = 'qfq'",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .map_err(|e| format!("读取筹码重建状态覆盖区间失败: {e}"))?;
    drop(check);
    let (Some(source_start), Some(source_end)) = (source_start, source_end) else {
        return Ok(());
    };
    if start_date > source_start.as_str() || end_date < source_end.as_str() {
        return Ok(());
    }
    let conn = Connection::open(source_db_path(source_dir))
        .map_err(|e| format!("同步筹码重建状态时打开原始库失败: {e}"))?;
    clear_pending_chip_repairs(&conn, &codes)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn chip_repair_mark_load_and_clear_roundtrip() {
        let source_dir = std::env::temp_dir().join(format!(
            "lianghua-chip-repair-state-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&source_dir).unwrap();
        let source = source_dir.to_str().unwrap();
        let conn = Connection::open(source_db_path(source)).unwrap();
        conn.execute_batch(
            "CREATE TABLE stock_data(ts_code VARCHAR, trade_date VARCHAR, adj_type VARCHAR);
             INSERT INTO stock_data VALUES ('000001.SZ', '20260401', 'qfq'), ('000001.SZ', '20260408', 'qfq')",
        )
        .unwrap();
        mark_chip_repairs_required(&conn, &HashSet::from(["000001.SZ".to_string()])).unwrap();
        assert_eq!(load_pending_chip_repairs(&conn).unwrap(), vec!["000001.SZ"]);
        drop(conn);

        // Partial range rebuild does not clear pending repairs.
        complete_chip_rebuild(source, "20260402", "20260408").unwrap();
        let conn = open_source_db_readonly(source).unwrap();
        assert_eq!(load_pending_chip_repairs(&conn).unwrap().len(), 1);
        drop(conn);

        // Full range rebuild clears pending repairs.
        complete_chip_rebuild(source, "20260401", "20260408").unwrap();
        let conn = open_source_db_readonly(source).unwrap();
        assert!(load_pending_chip_repairs(&conn).unwrap().is_empty());
        drop(conn);
        std::fs::remove_dir_all(source_dir).unwrap();
    }

    #[test]
    fn missing_stock_list_ignores_future_listings() {
        let source_dir = std::env::temp_dir().join(format!(
            "lianghua-download-state-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&source_dir).unwrap();
        let source = source_dir.to_str().unwrap();
        std::fs::write(
            stock_list_path(source),
            concat!(
                "ts_code,symbol,name,area,industry,list_date,trade_date,total_share,float_share,total_mv,circ_mv,fullname,enname,cnspell,market,exchange,curr_type,list_status,delist_date,is_hs,act_name,act_ent_type\n",
                "000001.SZ,1,A,,,20200101,,,,,,,,,,,,L,,,,\n",
                "000002.SZ,2,B,,,20200101,,,,,,,,,,,,L,,,,\n",
                "000003.SZ,3,C,,,20260107,,,,,,,,,,,,L,,,,\n",
                "000004.SZ,4,OldD,,,20000101,,,,,,,,,,,,D,20250101,,,\n",
                "000005.SZ,5,InRangeD,,,20000101,,,,,,,,,,,,D,20260105,,,\n",
                "000006.SZ,6,SuspendedD,,,20000101,,,,,,,,,,,,D,20260105,,,\n",
            ),
        )
        .unwrap();
        let conn = Connection::open(source_db_path(source)).unwrap();
        conn.execute_batch(
            "CREATE TABLE stock_data(ts_code VARCHAR, trade_date VARCHAR, adj_type VARCHAR, open DOUBLE DEFAULT 10, high DOUBLE DEFAULT 10, low DOUBLE DEFAULT 10, close DOUBLE DEFAULT 10, pre_close DOUBLE DEFAULT 10, vol DOUBLE DEFAULT 10, amount DOUBLE DEFAULT 100, change DOUBLE DEFAULT 0, pct_chg DOUBLE DEFAULT 0);
             INSERT INTO stock_data(ts_code,trade_date,adj_type) VALUES ('000001.SZ', '20260102', 'qfq'), ('000001.SZ', '20260106', 'qfq')",
        )
        .unwrap();
        sync_confirmed_empty_delisted_stocks(&conn, &[("000006.SZ", "20260101")], &[]).unwrap();
        assert_eq!(
            load_missing_stock_codes(source, &conn).unwrap(),
            vec!["000002.SZ", "000005.SZ"]
        );
        // Earlier DB history invalidates narrower confirmed-empty range.
        conn.execute_batch(
            "INSERT INTO stock_data(ts_code,trade_date,adj_type) VALUES ('000001.SZ', '20251201', 'qfq')",
        )
        .unwrap();
        assert_eq!(
            load_missing_stock_codes(source, &conn).unwrap(),
            vec!["000002.SZ", "000005.SZ", "000006.SZ"]
        );
        drop(conn);
        std::fs::remove_dir_all(source_dir).unwrap();
    }
}
