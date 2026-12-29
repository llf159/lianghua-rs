use crate::data::cyq_chen_data::{
    CYQ_CHEN_META_TABLE, CYQ_CHEN_SCHEMA_VERSION, CYQ_CHEN_SNAPSHOT_TABLE, CyqChenRebuildError,
    CyqChenStrategyMaintenanceStatus,
};

use crate::data::chip_change_rule_path;
use crate::data::cyq_chen::ChenChipConfig;
use crate::data::cyq_chen::round_chen_chip_value;
use crate::data::cyq_chen_db_path;
use duckdb::Connection;
use duckdb::params;
use std::fs;
use std::fs::create_dir_all;
use std::fs::read_to_string;
use std::path::Path;
pub fn init_cyq_chen_db(db_path: &Path) -> Result<(), String> {
    if let Some(parent_dir) = db_path.parent() {
        if !parent_dir.as_os_str().is_empty() {
            create_dir_all(parent_dir).map_err(|e| format!("创建筹码库目录失败:{e}"))?;
        }
    }

    if db_path.file_name().and_then(|name| name.to_str()) == Some("cyq_chen.db") {
        let source_dir = db_path
            .parent()
            .filter(|path| !path.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        if let Some(_lock) = crate::data::cyq_chen_temp::lock_rebuild_directory(source_dir)? {
            crate::data::cyq_chen_temp::remove_stale_rebuilds(source_dir)?;
        }
    }

    let conn = Connection::open(db_path).map_err(|e| format!("打开筹码库失败:{e}"))?;
    conn.execute(
        r#"
        CREATE TABLE IF NOT EXISTS cyq_chen_snapshot (
            ts_code VARCHAR,
            trade_date VARCHAR,
            adj_type VARCHAR,
            warmup_days INTEGER,
            bucket_pct DOUBLE,
            close DOUBLE,
            min_price DOUBLE,
            max_price DOUBLE,
            main_total DOUBLE,
            retail_total DOUBLE,
            total_profit_ratio DOUBLE,
            total_trapped_ratio DOUBLE,
            main_avg_cost DOUBLE,
            chip_peak_price DOUBLE,
            percent_70_price_low DOUBLE,
            percent_70_price_high DOUBLE,
            percent_70_concentration DOUBLE,
            percent_90_price_low DOUBLE,
            percent_90_price_high DOUBLE,
            percent_90_concentration DOUBLE,
            main_profit_ratio DOUBLE,
            main_trapped_ratio DOUBLE
        )
        "#,
        [],
    )
    .map_err(|e| format!("创建cyq_chen_snapshot失败:{e}"))?;
    conn.execute(
        r#"
        CREATE TABLE IF NOT EXISTS cyq_chen_bin (
            ts_code VARCHAR,
            trade_date VARCHAR,
            adj_type VARCHAR,
            bin_index INTEGER,
            price DOUBLE,
            price_low DOUBLE,
            price_high DOUBLE,
            main_chip DOUBLE,
            retail_chip DOUBLE,
            total_chip DOUBLE
        )
        "#,
        [],
    )
    .map_err(|e| format!("创建cyq_chen_bin失败:{e}"))?;
    conn.execute(
        r#"
        CREATE TABLE IF NOT EXISTS cyq_chen_meta (
            key VARCHAR PRIMARY KEY,
            value VARCHAR
        )
        "#,
        [],
    )
    .map_err(|e| format!("创建cyq_chen_meta失败:{e}"))?;

    (|conn: &Connection| -> Result<(), String> {
        let mut stmt = conn
            .prepare("SELECT column_name FROM information_schema.columns WHERE table_name = ?")
            .map_err(|e| format!("检查cyq_chen_snapshot字段失败:{e}"))?;
        let existing_columns = stmt
            .query_map(params![CYQ_CHEN_SNAPSHOT_TABLE], |row| {
                row.get::<_, String>(0)
            })
            .map_err(|e| format!("检查cyq_chen_snapshot字段失败:{e}"))?
            .collect::<Result<std::collections::HashSet<_>, _>>()
            .map_err(|e| format!("检查cyq_chen_snapshot字段失败:{e}"))?;
        for (column_name, column_type) in [
            ("total_profit_ratio", "DOUBLE"),
            ("total_trapped_ratio", "DOUBLE"),
            ("main_avg_cost", "DOUBLE"),
            ("chip_peak_price", "DOUBLE"),
            ("percent_70_price_low", "DOUBLE"),
            ("percent_70_price_high", "DOUBLE"),
            ("percent_70_concentration", "DOUBLE"),
            ("percent_90_price_low", "DOUBLE"),
            ("percent_90_price_high", "DOUBLE"),
            ("percent_90_concentration", "DOUBLE"),
            ("main_profit_ratio", "DOUBLE"),
            ("main_trapped_ratio", "DOUBLE"),
            ("trap_coef", "DOUBLE"),
            ("real_loss20", "DOUBLE"),
            ("feature_version", "INTEGER"),
            ("feature_days", "INTEGER"),
            ("unknown_trapped", "DOUBLE"),
            ("age_summary", "VARCHAR"),
            ("main_bought", "DOUBLE"),
            ("main_sold", "DOUBLE"),
            ("retail_bought", "DOUBLE"),
            ("retail_sold", "DOUBLE"),
            ("fallback_sold", "DOUBLE"),
            ("main_known_total", "DOUBLE"),
            ("main_cost_gap", "DOUBLE"),
            ("upper_cost_burden", "DOUBLE"),
            ("upper_main_burden", "DOUBLE"),
            ("upper_retail_burden", "DOUBLE"),
        ] {
            if !existing_columns.contains(column_name) {
                conn.execute(
                    &format!(
                        "ALTER TABLE {CYQ_CHEN_SNAPSHOT_TABLE} ADD COLUMN {column_name} {column_type}"
                    ),
                    [],
                )
                .map_err(|e| format!("补充cyq_chen_snapshot字段 {column_name} 失败:{e}"))?;
            }
        }

        Ok(())
    })(&conn)?;
    conn.execute("CREATE TABLE IF NOT EXISTS cyq_chen_checkpoint (ts_code VARCHAR, adj_type VARCHAR, trade_date VARCHAR, bins VARCHAR, PRIMARY KEY(ts_code, adj_type))", [])
        .map_err(|e| format!("创建新筹码续算状态表失败: {e}"))?;
    let feature_state_exists: bool = conn.query_row(
        "SELECT COUNT(*) > 0 FROM information_schema.columns WHERE table_name = 'cyq_chen_checkpoint' AND column_name = 'feature_state'",
        [], |row| row.get(0),
    ).map_err(|e| format!("检查筹码特征续算字段失败: {e}"))?;
    if !feature_state_exists {
        conn.execute(
            "ALTER TABLE cyq_chen_checkpoint ADD COLUMN feature_state VARCHAR",
            [],
        )
        .map_err(|e| format!("创建筹码特征续算字段失败: {e}"))?;
    }
    let has_snapshots: bool = conn
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM cyq_chen_snapshot LIMIT 1)",
            [],
            |row| row.get(0),
        )
        .map_err(|e| format!("检查新筹码摘要数据失败:{e}"))?;
    if !has_snapshots {
        ensure_cyq_chen_snapshot_index(&conn)?;
    }

    Ok(())
}

pub(super) fn drop_cyq_chen_db_indexes(conn: &Connection) -> Result<(), String> {
    conn.execute("DROP INDEX IF EXISTS idx_cyq_chen_snapshot_stock_date", [])
        .map_err(|e| format!("删除cyq_chen_snapshot股票日期索引失败:{e}"))?;
    Ok(())
}

pub(super) fn ensure_cyq_chen_db_indexes(conn: &Connection) -> Result<(), String> {
    ensure_cyq_chen_snapshot_index(conn)
}

pub(super) fn ensure_cyq_chen_snapshot_index(conn: &Connection) -> Result<(), String> {
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_cyq_chen_snapshot_stock_date ON cyq_chen_snapshot(ts_code, adj_type, trade_date)",
        [],
    )
    .map_err(|e| format!("创建cyq_chen_snapshot股票日期索引失败:{e}"))?;
    Ok(())
}

pub(super) fn path_with_suffix(path: &Path, suffix: &str) -> std::path::PathBuf {
    let mut value = path.as_os_str().to_os_string();
    value.push(suffix);
    value.into()
}

fn remove_path_if_exists(path: &Path) -> Result<(), String> {
    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(format!("删除失败, path={}: {error}", path.display())),
    }
}

pub(super) fn remove_cyq_chen_db_sidecars(db_path: &Path) -> Result<(), String> {
    remove_path_if_exists(&path_with_suffix(db_path, ".wal"))?;
    remove_path_if_exists(&path_with_suffix(db_path, ".cp"))?;
    let scratch_path = path_with_suffix(db_path, ".tmp");
    match fs::remove_dir_all(&scratch_path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(format!(
            "删除临时目录失败, path={}: {error}",
            scratch_path.display()
        )),
    }
}

pub(super) fn remove_cyq_chen_db_artifacts(db_path: &Path) -> Result<(), String> {
    remove_path_if_exists(db_path)?;
    remove_cyq_chen_db_sidecars(db_path)
}

pub(super) fn checkpoint_cyq_chen_db_if_exists(db_path: &Path) -> Result<(), String> {
    if !db_path.exists() {
        return Ok(());
    }
    let conn = Connection::open(db_path)
        .map_err(|e| format!("替换前打开旧新筹码库失败, path={}: {e}", db_path.display()))?;
    conn.execute_batch("CHECKPOINT").map_err(|e| {
        format!(
            "替换前检查点旧新筹码库失败, path={}: {e}",
            db_path.display()
        )
    })
}

pub(super) fn verify_cyq_chen_db(
    db_path: &Path,
    ts_codes: Option<&[String]>,
) -> Result<(), String> {
    // Writers must be quiescent and checkpointed throughout this independent read-only open.
    let conn = crate::data::open_db_readonly(db_path)
        .map_err(|e| format!("打开新筹码回读校验库失败, path={}: {e}", db_path.display()))?;
    conn.execute_batch("SET threads = 1")
        .map_err(|e| format!("设置新筹码回读校验资源上限失败:{e}"))?;
    for table in ["cyq_chen_snapshot", "cyq_chen_bin", "cyq_chen_checkpoint"] {
        // count(*) can use metadata; hashing every column forces actual block reads and decoding.
        let mut sql = format!("SELECT bit_xor(hash(*COLUMNS(*))) FROM {table}");
        let codes = ts_codes.unwrap_or_default();
        if ts_codes.is_some() {
            if codes.is_empty() {
                continue;
            }
            let filter = format!("ts_code IN ({})", vec!["?"; codes.len()].join(","));
            // Find the batch through the narrow code column first. Filtering a wide scan
            // only by code can still decompress old string dictionaries in every row group.
            let (first, last): (Option<i64>, Option<i64>) = conn
                .query_row(
                    &format!("SELECT min(rowid), max(rowid) FROM {table} WHERE {filter}"),
                    duckdb::params_from_iter(codes.iter()),
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .map_err(|e| {
                    format!(
                        "定位新筹码回读批次失败，文件保留在 {}，表 {table}: {e}",
                        db_path.display()
                    )
                })?;
            let (Some(first), Some(last)) = (first, last) else {
                continue;
            };
            // The exclusive verification gate keeps these rowids valid across both reads.
            // Keep the code predicate as concurrent writer batches may be interleaved.
            sql.push_str(&format!(
                " WHERE rowid BETWEEN {first} AND {last} AND {filter}"
            ));
        }
        conn.query_row(&sql, duckdb::params_from_iter(codes.iter()), |row| {
            row.get::<_, Option<u64>>(0)
        })
        .map_err(|e| {
            format!(
                "新筹码回读校验失败，正式库未替换；文件保留在 {}，表 {table}: {e}",
                db_path.display()
            )
        })?;
    }
    Ok(())
}

pub(super) fn reset_unverified_cyq_batches(
    conn: &mut Connection,
    prefix: &str,
) -> Result<(), String> {
    conn.execute_batch(&format!(
        "CREATE TABLE IF NOT EXISTS {prefix}_unverified(ts_code VARCHAR PRIMARY KEY)"
    ))
    .map_err(|e| format!("创建新筹码待校验批次表失败:{e}"))?;
    let tx = conn.transaction().map_err(|e| e.to_string())?;
    // Only unverified stocks are replayed after interruption; validated batches remain resumable.
    for table in ["cyq_chen_snapshot", "cyq_chen_bin", "cyq_chen_checkpoint"] {
        tx.execute_batch(&format!(
            "DELETE FROM {table} WHERE adj_type = 'qfq' AND ts_code IN (SELECT ts_code FROM {prefix}_unverified)"
        ))
        .map_err(|e| format!("清理未校验批次失败，进度保留，请检查存储，表 {table}: {e}"))?;
    }
    tx.execute_batch(&format!("DELETE FROM {prefix}_done WHERE ts_code IN (SELECT ts_code FROM {prefix}_unverified); DELETE FROM {prefix}_unverified"))
        .map_err(|e| e.to_string())?;
    tx.commit().map_err(|e| e.to_string())
}

#[cfg(unix)]
pub(super) fn replace_cyq_chen_db(temp_path: &Path, db_path: &Path) -> Result<(), String> {
    checkpoint_cyq_chen_db_if_exists(db_path)?;
    remove_cyq_chen_db_sidecars(db_path)?;
    remove_cyq_chen_db_sidecars(temp_path)?;
    fs::rename(temp_path, db_path).map_err(|e| {
        format!(
            "替换新筹码库失败, temp={}, target={}: {e}",
            temp_path.display(),
            db_path.display()
        )
    })?;
    remove_cyq_chen_db_sidecars(temp_path)
}

#[cfg(not(unix))]
pub(super) fn replace_cyq_chen_db(temp_path: &Path, db_path: &Path) -> Result<(), String> {
    checkpoint_cyq_chen_db_if_exists(db_path)?;
    let backup_path = path_with_suffix(db_path, ".replace-backup");
    remove_cyq_chen_db_artifacts(&backup_path)?;

    if db_path.exists() {
        fs::rename(db_path, &backup_path).map_err(|e| {
            format!(
                "备份旧新筹码库失败, source={}, backup={}: {e}",
                db_path.display(),
                backup_path.display()
            )
        })?;
    }

    match fs::rename(temp_path, db_path) {
        Ok(()) => {
            remove_cyq_chen_db_artifacts(&backup_path)?;
            remove_cyq_chen_db_sidecars(temp_path)
        }
        Err(error) => {
            if backup_path.exists() {
                let _ = fs::rename(&backup_path, db_path);
            }
            Err(format!(
                "替换新筹码库失败, temp={}, target={}: {error}",
                temp_path.display(),
                db_path.display()
            ))
        }
    }
}

pub(super) fn current_chip_change_strategy_hash(source_dir: &str) -> Result<String, String> {
    let path = chip_change_rule_path(source_dir);
    let text = read_to_string(&path).map_err(|e| {
        format!(
            "读取筹码变化策略文件失败，无法校验增量状态: path={}, err={e}",
            path.display()
        )
    })?;
    let header =
        toml::from_str::<toml::Table>(&text).map_err(|e| format!("读取筹码算法版本失败: {e}"))?;
    let market_response = header
        .get("strategy")
        .and_then(toml::Value::as_array)
        .is_some_and(|rules| {
            rules
                .iter()
                .any(|rule| rule.get("market_response").is_some())
        });
    let text = if market_response {
        format!(
            "{text}\n{}",
            read_to_string(std::path::Path::new(source_dir).join("ind.toml"))
                .map_err(|e| format!("读取筹码市场指标定义失败: {e}"))?
        )
    } else {
        text
    };
    if header.get("version").and_then(toml::Value::as_integer) != Some(5) {
        return Err("筹码生成仅支持V5，请替换旧策略后重建历史".into());
    }
    let algorithm = "v5-four-preferences-ledger-t1-tor120-1pct:";
    Ok((|text: &str| -> String {
        let mut hash = 0xcbf2_9ce4_8422_2325_u64;
        for byte in text.as_bytes() {
            hash ^= u64::from(*byte);
            hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
        }
        format!(
            "{algorithm}{CYQ_CHEN_SCHEMA_VERSION}:{hash:016x}:{:016x}",
            text.len()
        )
    })(&text))
}

pub(super) fn chip_strategy_hash_matches(stored: Option<&str>, current: &str) -> bool {
    stored == Some(current)
}

pub(super) fn query_cyq_chen_meta_map_on_conn(
    conn: &Connection,
) -> Result<std::collections::HashMap<String, String>, String> {
    crate::data::read_with_retry("读取新筹码元信息", || -> Result<_, String> {
        let table_exists = conn
            .query_row(
                "SELECT COUNT(*) FROM information_schema.tables WHERE table_name = ?",
                [CYQ_CHEN_META_TABLE],
                |row| row.get::<_, i64>(0),
            )
            .map_err(|e| format!("检查新筹码元信息表失败:{e}"))?;
        if table_exists == 0 {
            return Ok(std::collections::HashMap::new());
        }
        let mut stmt = conn
            .prepare(&format!("SELECT key, value FROM {CYQ_CHEN_META_TABLE}"))
            .map_err(|e| format!("读取新筹码元信息失败:{e}"))?;
        let mut rows = stmt
            .query([])
            .map_err(|e| format!("读取新筹码元信息失败:{e}"))?;
        let mut map = std::collections::HashMap::new();
        while let Some(row) = rows
            .next()
            .map_err(|e| format!("读取新筹码元信息失败:{e}"))?
        {
            let key: String = row
                .get(0)
                .map_err(|e| format!("读取新筹码元信息失败:{e}"))?;
            if let Some(value) = row
                .get::<_, Option<String>>(1)
                .map_err(|e| format!("读取新筹码元信息失败:{e}"))?
            {
                map.insert(key, value);
            }
        }
        Ok(map)
    })
}

pub(super) fn query_cyq_chen_meta_value(
    db_path: &Path,
    key: &str,
) -> Result<Option<String>, String> {
    let conn =
        crate::data::open_db_readonly(db_path).map_err(|e| format!("打开新筹码库失败:{e}"))?;
    Ok(query_cyq_chen_meta_map_on_conn(&conn)?.remove(key))
}

pub(super) fn write_cyq_chen_meta(
    tx: &duckdb::Transaction<'_>,
    config: ChenChipConfig,
    strategy_hash: &str,
    strategy_text: Option<&str>,
) -> Result<(), String> {
    tx.execute(&format!("DELETE FROM {CYQ_CHEN_META_TABLE}"), [])
        .map_err(|e| format!("清空cyq_chen_meta失败:{e}"))?;
    let mut entries = vec![
        ("schema_version", CYQ_CHEN_SCHEMA_VERSION.to_string()),
        ("warmup_days", config.warmup_days.to_string()),
        (
            "bucket_pct",
            round_chen_chip_value(config.bucket_pct).to_string(),
        ),
        ("strategy_hash", strategy_hash.to_string()),
        (
            "feature_version",
            crate::data::cyq_chen::CYQ_CHEN_FEATURE_VERSION.to_string(),
        ),
    ];
    if let Some(text) = strategy_text {
        entries.push(("strategy_text", text.to_string()));
    }
    for (key, value) in entries {
        tx.execute(
            &format!("INSERT INTO {CYQ_CHEN_META_TABLE} (key, value) VALUES (?, ?)"),
            params![key, value],
        )
        .map_err(|e| format!("写入cyq_chen_meta失败:{e}"))?;
    }
    Ok(())
}

pub fn query_cyq_chen_meta_strategy_text(source_dir: &str) -> Result<Option<String>, String> {
    let db_path = cyq_chen_db_path(source_dir);
    if !db_path.exists() {
        return Ok(None);
    }
    query_cyq_chen_meta_value(&db_path, "strategy_text")
}

pub(super) fn query_latest_cyq_chen_metadata_on_conn(
    conn: &Connection,
    meta: Option<&std::collections::HashMap<String, String>>,
) -> Result<Option<(String, ChenChipConfig)>, String> {
    crate::data::read_with_retry("读取新筹码最新状态", || -> Result<_, String> {
        let mut tables_stmt = conn
            .prepare(
                "SELECT table_name FROM information_schema.tables WHERE table_name IN (?, 'cyq_chen_checkpoint')",
            )
            .map_err(|e| format!("检查新筹码库表结构失败:{e}"))?;
        let existing_tables = tables_stmt
            .query_map([CYQ_CHEN_SNAPSHOT_TABLE], |row| row.get::<_, String>(0))
            .map_err(|e| format!("检查新筹码库表结构失败:{e}"))?
            .collect::<Result<std::collections::HashSet<_>, _>>()
            .map_err(|e| format!("检查新筹码库表结构失败:{e}"))?;
        if !existing_tables.contains(CYQ_CHEN_SNAPSHOT_TABLE) {
            return Ok(None);
        }

        // 优先从规模远小于快照表的检查点表与元信息读取最新日期和配置，避免全表扫千万级快照。
        if existing_tables.contains("cyq_chen_checkpoint") {
            let checkpoint_max_date: Option<String> = conn
                .query_row(
                    "SELECT MAX(trade_date) FROM cyq_chen_checkpoint",
                    [],
                    |row| row.get(0),
                )
                .map_err(|e| format!("读取新筹码检查点最新日期失败:{e}"))?;
            if let Some(trade_date) = checkpoint_max_date {
                let owned_meta;
                let meta_map = match meta {
                    Some(map) => map,
                    None => {
                        owned_meta = query_cyq_chen_meta_map_on_conn(conn)?;
                        &owned_meta
                    }
                };
                if let (Some(warmup_days), Some(bucket_pct)) = (
                    meta_map
                        .get("warmup_days")
                        .and_then(|v| v.parse::<usize>().ok()),
                    meta_map
                        .get("bucket_pct")
                        .and_then(|v| v.parse::<f64>().ok())
                        .filter(|v| v.is_finite() && *v > 0.0),
                ) {
                    return Ok(Some((
                        trade_date,
                        ChenChipConfig {
                            warmup_days,
                            bucket_pct,
                        },
                    )));
                }
            }
        }

        let mut stmt = conn
            .prepare(
                r#"
            SELECT trade_date, warmup_days, bucket_pct
            FROM cyq_chen_snapshot
            WHERE trade_date = (SELECT MAX(trade_date) FROM cyq_chen_snapshot)
            LIMIT 1
            "#,
            )
            .map_err(|e| format!("预编译最新新筹码元数据查询失败:{e}"))?;
        let mut rows = stmt
            .query([])
            .map_err(|e| format!("查询最新新筹码元数据失败:{e}"))?;
        let Some(row) = rows
            .next()
            .map_err(|e| format!("读取最新新筹码元数据失败:{e}"))?
        else {
            return Ok(None);
        };

        let trade_date: String = row.get(0).map_err(|e| format!("读取新筹码日期失败:{e}"))?;
        let warmup_days: Option<i64> = row
            .get(1)
            .map_err(|e| format!("读取新筹码 warmup_days 失败:{e}"))?;
        let bucket_pct: Option<f64> = row
            .get(2)
            .map_err(|e| format!("读取新筹码 bucket_pct 失败:{e}"))?;
        let default_config = ChenChipConfig::default();
        let config = ChenChipConfig {
            warmup_days: warmup_days
                .and_then(|value| usize::try_from(value).ok())
                .unwrap_or(default_config.warmup_days),
            bucket_pct: bucket_pct
                .filter(|value| value.is_finite() && *value > 0.0)
                .unwrap_or(default_config.bucket_pct),
        };

        Ok(Some((trade_date, config)))
    })
}

pub(super) fn query_latest_cyq_chen_metadata(
    db_path: &Path,
) -> Result<Option<(String, ChenChipConfig)>, String> {
    let conn =
        crate::data::open_db_readonly(db_path).map_err(|e| format!("打开新筹码库失败:{e}"))?;
    query_latest_cyq_chen_metadata_on_conn(&conn, None)
}

pub fn query_cyq_chen_rebuild_status(
    source_dir: &str,
) -> Result<Option<super::CyqChenRebuildStatus>, String> {
    let path = Path::new(source_dir).join(".cyq_chen.db.resume.tmp");
    if !path.exists() {
        return Ok(None);
    }
    // 只读取原始任务参数；是否仍可续算由重建入口的完整输入签名校验决定。
    let conn =
        crate::data::open_db_readonly(&path).map_err(|e| format!("读取新筹码重建进度失败: {e}"))?;
    let has_manifest: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM information_schema.tables WHERE table_name = 'cyq_chen_rebuild_input')",
        [], |row| row.get(0),
    ).map_err(|e| format!("检查新筹码重建记录失败: {e}"))?;
    if !has_manifest {
        return Ok(None);
    }
    use duckdb::OptionalExt;
    let signature: Option<String> = conn
        .query_row("SELECT signature FROM cyq_chen_rebuild_input", [], |row| {
            row.get(0)
        })
        .optional()
        .map_err(|e| format!("读取新筹码重建参数失败: {e}"))?;
    let Some(signature) = signature else {
        return Ok(None);
    };
    use serde::de::IgnoredAny;
    let (_, _, config, start_date, end_date, _, ts_codes, _, _): (
        IgnoredAny,
        IgnoredAny,
        ChenChipConfig,
        String,
        String,
        IgnoredAny,
        Vec<String>,
        IgnoredAny,
        IgnoredAny,
    ) = serde_json::from_str(&signature).map_err(|e| format!("解析新筹码重建参数失败: {e}"))?;
    let has_unverified: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM information_schema.tables WHERE table_name = 'cyq_chen_rebuild_unverified')",
        [], |row| row.get(0),
    ).map_err(|e| format!("检查新筹码待校验进度失败:{e}"))?;
    let completed_stocks = conn
        .query_row(if has_unverified {
            "SELECT count(*) FROM cyq_chen_rebuild_done WHERE ts_code NOT IN (SELECT ts_code FROM cyq_chen_rebuild_unverified)"
        } else {
            "SELECT count(*) FROM cyq_chen_rebuild_done"
        }, [], |row| row.get(0))
        .map_err(|e| format!("读取新筹码已提交进度失败: {e}"))?;
    Ok(Some(super::CyqChenRebuildStatus {
        start_date,
        end_date,
        warmup_days: config.warmup_days,
        bucket_pct: config.bucket_pct,
        completed_stocks,
        total_stocks: ts_codes.len(),
    }))
}

pub fn query_cyq_chen_rebuild_errors(source_dir: &str) -> Result<Vec<CyqChenRebuildError>, String> {
    let stage = Path::new(source_dir).join(".cyq_chen.db.resume.tmp");
    let db_path = if stage.exists() {
        stage
    } else {
        cyq_chen_db_path(source_dir)
    };
    if !db_path.exists() {
        return Ok(Vec::new());
    }
    let conn = crate::data::open_db_readonly(&db_path)
        .map_err(|e| format!("读取新筹码个股错误失败: {e}"))?;
    let has_table: bool = conn
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM information_schema.tables WHERE table_name = 'cyq_chen_rebuild_error')",
            [],
            |row| row.get(0),
        )
        .map_err(|e| format!("检查新筹码个股错误表失败: {e}"))?;
    if !has_table {
        return Ok(Vec::new());
    }
    let mut stmt = conn
        .prepare("SELECT ts_code, error FROM cyq_chen_rebuild_error ORDER BY ts_code")
        .map_err(|e| format!("预编译新筹码个股错误查询失败: {e}"))?;
    stmt.query_map([], |row| {
        Ok(CyqChenRebuildError {
            ts_code: row.get(0)?,
            error: row.get(1)?,
        })
    })
    .map_err(|e| format!("查询新筹码个股错误失败: {e}"))?
    .collect::<Result<_, _>>()
    .map_err(|e| format!("读取新筹码个股错误失败: {e}"))
}

pub fn query_cyq_chen_strategy_maintenance_status(
    source_dir: &str,
) -> Result<CyqChenStrategyMaintenanceStatus, String> {
    let cyq_chen_db = cyq_chen_db_path(source_dir);
    if !cyq_chen_db.exists() {
        return Ok(CyqChenStrategyMaintenanceStatus {
            db_exists: false,
            has_data: false,
            strategy_changed: false,
            feature_changed: false,
            change_label: None,
            detail: "未发现新筹码库 cyq_chen.db，下载后会跳过新筹码维护。".to_string(),
        });
    }

    let conn =
        crate::data::open_db_readonly(&cyq_chen_db).map_err(|e| format!("打开新筹码库失败:{e}"))?;
    let meta = query_cyq_chen_meta_map_on_conn(&conn)?;
    let latest_metadata = query_latest_cyq_chen_metadata_on_conn(&conn, Some(&meta))?;
    if latest_metadata.is_none() {
        return Ok(CyqChenStrategyMaintenanceStatus {
            db_exists: true,
            has_data: false,
            strategy_changed: false,
            feature_changed: false,
            change_label: None,
            detail: "新筹码库已存在，但还没有可维护的筹码数据。".to_string(),
        });
    }

    let stored_hash = meta.get("strategy_hash").map(String::as_str);
    let current_hash = match current_chip_change_strategy_hash(source_dir) {
        Ok(value) => value,
        Err(error) => {
            return Ok(CyqChenStrategyMaintenanceStatus {
                db_exists: true,
                has_data: true,
                strategy_changed: false,
                feature_changed: false,
                change_label: None,
                detail: format!("无法检查筹码策略变化: {error}"),
            });
        }
    };
    let strategy_changed = !chip_strategy_hash_matches(stored_hash, &current_hash);
    let feature_changed = meta.get("feature_version").map(String::as_str)
        != Some(
            crate::data::cyq_chen::CYQ_CHEN_FEATURE_VERSION
                .to_string()
                .as_str(),
        );
    let (change_label, detail) = if strategy_changed {
        let current_prefix = current_hash
            .split_once(&format!(":{CYQ_CHEN_SCHEMA_VERSION}:"))
            .map(|(algo, _)| format!("{algo}:{CYQ_CHEN_SCHEMA_VERSION}:"))
            .unwrap_or_default();
        let stored_schema = meta.get("schema_version").map(String::as_str);
        let schema_changed = stored_schema != Some(CYQ_CHEN_SCHEMA_VERSION)
            || stored_hash.is_none_or(|hash| !hash.starts_with(&current_prefix));
        let current_rule_text = read_to_string(chip_change_rule_path(source_dir)).ok();
        let stored_rule_text = meta.get("strategy_text").map(String::as_str);
        let market_response = current_rule_text
            .as_deref()
            .and_then(|text| toml::from_str::<toml::Table>(text).ok())
            .and_then(|header| {
                header
                    .get("strategy")
                    .and_then(toml::Value::as_array)
                    .cloned()
            })
            .is_some_and(|rules| {
                rules
                    .iter()
                    .any(|rule| rule.get("market_response").is_some())
            });
        let rule_changed = match (stored_rule_text, current_rule_text.as_deref()) {
            (Some(stored), Some(current)) => stored != current,
            _ => !schema_changed && !market_response,
        };
        let market_indicator_changed = market_response && !schema_changed && !rule_changed;
        let schema_note = match stored_schema {
            Some(old) if old != CYQ_CHEN_SCHEMA_VERSION => {
                format!("schema {old} -> {CYQ_CHEN_SCHEMA_VERSION}")
            }
            _ => format!("当前 schema {CYQ_CHEN_SCHEMA_VERSION}"),
        };
        if schema_changed && rule_changed {
            (
                Some("版本与策略已变化".to_string()),
                format!(
                    "检测到筹码引擎版本已升级（{schema_note}）且 chip_change_rule.toml 与新筹码库记录不一致，增量维护会触发全量重建。"
                ),
            )
        } else if schema_changed {
            (
                Some("筹码版本已升级".to_string()),
                if stored_rule_text.is_some() {
                    format!(
                        "检测到筹码引擎版本已升级（{schema_note}），chip_change_rule.toml 本身未变化，增量维护会触发全量重建。"
                    )
                } else {
                    format!("检测到筹码引擎版本已升级（{schema_note}），增量维护会触发全量重建。")
                },
            )
        } else if market_indicator_changed {
            (
                Some("市场指标已变化".to_string()),
                "检测到筹码策略依赖的 ind.toml 市场指标定义与新筹码库记录不一致，chip_change_rule.toml 本身未变化，增量维护会触发全量重建。".to_string(),
            )
        } else {
            (
                Some("策略已变化".to_string()),
                "检测到 chip_change_rule.toml 与新筹码库记录的策略快照不一致，增量维护会触发全量重建。".to_string(),
            )
        }
    } else if feature_changed {
        (
            None,
            "筹码时长与20日模拟亏损特征缺少当前版本，下一次维护会从原历史起点重放。".to_string(),
        )
    } else {
        (
            None,
            "新筹码策略与当前库记录一致，下载后可按增量维护。".to_string(),
        )
    };

    Ok(CyqChenStrategyMaintenanceStatus {
        db_exists: true,
        has_data: true,
        strategy_changed,
        feature_changed,
        change_label,
        detail,
    })
}

#[cfg(test)]
mod tests {
    use crate::data::chip_change_rule_path;
    use crate::data::cyq_chen_data::store::query_cyq_chen_strategy_maintenance_status;
    use crate::data::cyq_chen_data::test_support::*;
    use crate::data::cyq_chen_db_path;
    use duckdb::Connection;
    use std::fs;

    #[test]
    fn cyq_readback_verification_rejects_corrupt_persisted_block() {
        use std::io::{Read, Seek, SeekFrom, Write};

        let source_dir = unique_temp_source_dir();
        let db_path = source_dir.join("verify.db");
        super::init_cyq_chen_db(&db_path).unwrap();
        let conn = Connection::open(&db_path).unwrap();
        conn.execute_batch(
            "INSERT INTO cyq_chen_bin SELECT '000001.SZ', '20261029', 'qfq', i::INTEGER,
             (hash(i) % 100000)::DOUBLE, 1, 2, 3, 4, 7 FROM range(10000) t(i);
             CHECKPOINT;",
        )
        .unwrap();
        let block_id: u64 = conn
            .query_row(
                "SELECT block_id FROM pragma_storage_info('cyq_chen_bin')
             WHERE column_name = 'price' AND segment_type = 'DOUBLE' AND block_id >= 0 LIMIT 1",
                [],
                |row| row.get(0),
            )
            .unwrap();
        let block_size: u64 = conn
            .query_row("PRAGMA database_size", [], |row| row.get(2))
            .unwrap();
        drop(conn);
        super::verify_cyq_chen_db(&db_path, None).unwrap();

        let mut file = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&db_path)
            .unwrap();
        let offset = 3 * 4096 + block_id * block_size + 128;
        file.seek(SeekFrom::Start(offset)).unwrap();
        let mut byte = [0];
        file.read_exact(&mut byte).unwrap();
        byte[0] ^= 1;
        file.seek(SeekFrom::Start(offset)).unwrap();
        file.write_all(&byte).unwrap();
        file.sync_all().unwrap();
        drop(file);
        let corrupted = fs::read(&db_path).unwrap();
        let error = super::verify_cyq_chen_db(&db_path, None).unwrap_err();
        assert!(!error.is_empty());
        assert_eq!(fs::read(&db_path).unwrap(), corrupted);
        fs::remove_dir_all(source_dir).unwrap();
    }

    #[test]
    fn snapshot_ages_use_json_and_derived_fields() {
        let source_dir = unique_temp_source_dir();
        fs::create_dir_all(&source_dir).unwrap();
        let path = source_dir.join("cyq_chen.db");
        super::init_cyq_chen_db(&path).unwrap();
        let mut conn = Connection::open(&path).unwrap();
        conn.execute(
            "INSERT INTO cyq_chen_snapshot(ts_code, trade_date, adj_type)
            VALUES ('000001.SZ','20240102','qfq')",
            [],
        )
        .unwrap();
        let json = r#"{"version":1,"tradeDate":"20240103","observedDays":21,
            "clock":"quoteUpdates","model":"mixedProportionalSurvival","totalMass":100,
            "masses":[16,12,58,0,0,14],"new5Pct":16,"knownGe20Pct":58,"initialPct":14,
            "holderAgePcts":[[10,70,20],[20,50,10]]}"#;
        conn.execute(
            "INSERT INTO cyq_chen_snapshot(ts_code, trade_date, adj_type, main_total, retail_total,
            age_summary, main_sold, retail_sold, fallback_sold) VALUES
            ('000001.SZ','20240103','qfq',40,60,?,1.2,0.8,0.3)",
            [json],
        )
        .unwrap();
        let stored_age_json: String = conn
            .query_row(
                "SELECT age_summary FROM cyq_chen_snapshot WHERE ts_code = '000001.SZ' AND trade_date = '20240103'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        let parsed_age: crate::data::cyq_chen::ChenChipAgeSummary =
            serde_json::from_str(&stored_age_json).unwrap();
        assert_eq!(parsed_age.new5_pct, Some(16.0));
        assert_eq!(parsed_age.known_ge20_pct, Some(58.0));
        assert_eq!(parsed_age.initial_pct, 14.0);
        conn.execute(
            "UPDATE cyq_chen_snapshot SET feature_version=?",
            [crate::data::cyq_chen::CYQ_CHEN_FEATURE_VERSION],
        )
        .unwrap();
        let tx = conn.transaction().unwrap();
        super::write_cyq_chen_meta(&tx, super::ChenChipConfig::default(), "test", None).unwrap();
        tx.commit().unwrap();
        drop(conn);
        let keys = [
            "CYQ_AGE_NEW5",
            "CYQ_MAIN_AGE_NEW5",
            "CYQ_RETAIL_AGE_KNOWN_GE20",
            "CYQ_RULE_SOLD",
        ]
        .into_iter()
        .map(str::to_string)
        .collect();
        let mut row = crate::data::RowData {
            trade_dates: vec!["20240102".into(), "20240103".into()],
            cols: Default::default(),
        };
        let warnings = crate::data::chip_fields::inject_optional_cyq_chen_fields(
            &mut row,
            source_dir.to_str().unwrap(),
            "000001.SZ",
            &keys,
        );
        assert!(warnings.is_empty(), "{warnings:?}");
        for (key, expected) in [
            ("CYQ_AGE_NEW5", 16.0),
            ("CYQ_MAIN_AGE_NEW5", 10.0),
            ("CYQ_RETAIL_AGE_KNOWN_GE20", 50.0),
            ("CYQ_RULE_SOLD", 1.7),
        ] {
            assert_eq!(row.cols[key][0], None);
            assert!((row.cols[key][1].unwrap() - expected).abs() < 1e-10);
        }
        fs::remove_dir_all(source_dir).unwrap();
    }

    #[test]
    fn maintenance_status_does_not_initialize_or_clean_rebuild_files() {
        let source_dir = unique_temp_source_dir();
        fs::create_dir_all(&source_dir).unwrap();
        fs::create_dir(source_dir.join(".cyq_chen.rebuild.lock")).unwrap();
        let stale = source_dir.join(".cyq_chen.db.rebuild-123-456.tmp");
        fs::write(&stale, "keep").unwrap();
        let source_path = source_dir.to_str().unwrap();
        fs::write(
            chip_change_rule_path(source_path),
            "version = 5\nsell_fallback = \"proportional\"\nstrategy = []\n",
        )
        .unwrap();
        let db_path = cyq_chen_db_path(source_path);
        let conn = Connection::open(&db_path).unwrap();
        let status = query_cyq_chen_strategy_maintenance_status(source_path).unwrap();
        assert!(status.db_exists);
        assert!(!status.has_data);
        conn.execute_batch(
            "CREATE TABLE cyq_chen_snapshot (trade_date VARCHAR, warmup_days BIGINT, bucket_pct DOUBLE);
             INSERT INTO cyq_chen_snapshot VALUES ('20260401', 120, 1.0);",
        )
        .unwrap();
        // 状态查询不能重放 WAL 后把另一个写实例的目录 checkpoint 回正式文件。
        let db_before = fs::read(&db_path).unwrap();
        let wal_path = db_path.with_extension("db.wal");
        let wal_before = fs::read(&wal_path).unwrap();
        let status = query_cyq_chen_strategy_maintenance_status(source_path).unwrap();
        assert_eq!(fs::read(&db_path).unwrap(), db_before);
        assert_eq!(fs::read(&wal_path).unwrap(), wal_before);
        assert!(status.has_data);
        assert!(status.strategy_changed);
        let tables: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM information_schema.tables",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(tables, 1);
        assert!(stale.exists());
        drop(conn);
        fs::remove_dir_all(source_dir).unwrap();
    }

    #[test]
    fn maintenance_status_distinguishes_schema_upgrade_from_rule_change() {
        let source_dir = unique_temp_source_dir();
        fs::create_dir_all(&source_dir).unwrap();
        let source_path = source_dir.to_str().unwrap();
        let rule_text = "version = 5\nsell_fallback = \"proportional\"\nstrategy = []\n";
        fs::write(chip_change_rule_path(source_path), rule_text).unwrap();
        let db_path = cyq_chen_db_path(source_path);
        let conn = Connection::open(&db_path).unwrap();
        conn.execute_batch(
            "CREATE TABLE cyq_chen_snapshot (trade_date VARCHAR, warmup_days BIGINT, bucket_pct DOUBLE);
             INSERT INTO cyq_chen_snapshot VALUES ('20260401', 120, 1.0);
             CREATE TABLE cyq_chen_meta (key VARCHAR PRIMARY KEY, value VARCHAR);",
        )
        .unwrap();
        let current_hash = super::current_chip_change_strategy_hash(source_path).unwrap();
        let old_hash =
            current_hash.replacen(&format!(":{}:", super::CYQ_CHEN_SCHEMA_VERSION), ":11:", 1);
        conn.execute(
            "INSERT INTO cyq_chen_meta VALUES ('schema_version', '11'), ('strategy_hash', ?), ('strategy_text', ?), ('feature_version', ?)",
            duckdb::params![
                old_hash,
                rule_text,
                crate::data::cyq_chen::CYQ_CHEN_FEATURE_VERSION.to_string()
            ],
        )
        .unwrap();
        drop(conn);

        let status = query_cyq_chen_strategy_maintenance_status(source_path).unwrap();
        assert!(status.strategy_changed);
        assert_eq!(status.change_label.as_deref(), Some("筹码版本已升级"));
        assert!(status.detail.contains("schema 11 ->"));
        assert!(status.detail.contains("chip_change_rule.toml 本身未变化"));

        fs::write(
            chip_change_rule_path(source_path),
            "version = 5\nsell_fallback = \"proportional\"\nstrategy = []\n# edited\n",
        )
        .unwrap();
        let status = query_cyq_chen_strategy_maintenance_status(source_path).unwrap();
        assert_eq!(status.change_label.as_deref(), Some("版本与策略已变化"));

        let conn = Connection::open(&db_path).unwrap();
        conn.execute(
            "UPDATE cyq_chen_meta SET value = ? WHERE key = 'schema_version'",
            [super::CYQ_CHEN_SCHEMA_VERSION],
        )
        .unwrap();
        conn.execute(
            "UPDATE cyq_chen_meta SET value = ? WHERE key = 'strategy_hash'",
            [current_hash],
        )
        .unwrap();
        drop(conn);

        let status = query_cyq_chen_strategy_maintenance_status(source_path).unwrap();
        assert_eq!(status.change_label.as_deref(), Some("策略已变化"));
        assert!(status.detail.contains("策略快照不一致"));

        fs::remove_dir_all(source_dir).unwrap();
    }
}
