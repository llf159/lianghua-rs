use duckdb::{Connection, params};

use super::similarity_db_path;

pub const SIMILARITY_ALGORITHM_VERSION: &str = "representative-close-opportunity-ranking-v23";

pub const SIMILARITY_RUNTIME_FIELDS: [&str; 8] = [
    "S_RANK",
    "S_DEF_RANK",
    "S_ADV_SCORE",
    "S_DEF_SCORE",
    "S_BMV",
    "S_DD8",
    "S_S15",
    "S_PEAK",
];

pub fn similarity_algorithm_is_current(conn: &Connection, database: &str) -> Result<bool, String> {
    let exists: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM information_schema.tables WHERE table_catalog=COALESCE(NULLIF(?, ''), current_database()) AND table_schema='main' AND table_name='strategy_trigger_similarity_active_config')",
        [database], |row| row.get(0),
    ).map_err(|e| format!("检查相似榜算法版本失败: {e}"))?;
    if !exists {
        return Ok(false);
    }
    let prefix = if database.is_empty() {
        String::new()
    } else {
        format!("\"{}\".main.", database.replace('"', "\"\""))
    };
    conn.query_row(
        &format!("SELECT EXISTS(SELECT 1 FROM {prefix}strategy_trigger_similarity_active_config WHERE id=1 AND algorithm_version=?)"),
        [SIMILARITY_ALGORITHM_VERSION], |row| row.get(0),
    ).map_err(|e| format!("读取相似榜算法版本失败: {e}"))
}

pub fn similarity_active_config_key(
    conn: &Connection,
    database: &str,
) -> Result<Option<String>, String> {
    let has_config_key: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM information_schema.columns WHERE table_catalog=COALESCE(NULLIF(?, ''), current_database()) AND table_schema='main' AND table_name='strategy_trigger_similarity_active_config' AND column_name='config_key')",
        [database], |row| row.get(0),
    ).map_err(|e| format!("检查相似榜配置键列失败: {e}"))?;
    if !has_config_key {
        return Ok(None);
    }
    let prefix = if database.is_empty() {
        String::new()
    } else {
        format!("\"{}\".main.", database.replace('"', "\"\""))
    };
    match conn.query_row(
        &format!(
            "SELECT config_key FROM {prefix}strategy_trigger_similarity_active_config WHERE id=1 AND algorithm_version=?"
        ),
        [SIMILARITY_ALGORITHM_VERSION],
        |row| row.get::<_, String>(0),
    ) {
        Ok(key) => Ok(Some(key)),
        Err(duckdb::Error::QueryReturnedNoRows) => Ok(None),
        Err(e) => Err(format!("读取相似榜生效配置键失败: {e}")),
    }
}

// 只读挂载独立的相似度结果，视图仅在当前连接存在，不把结果复制进评分库。
pub fn attach_similarity_db(conn: &Connection, source_dir: &str) -> Result<bool, String> {
    let path = similarity_db_path(source_dir);
    if !path.exists() {
        return Ok(false);
    }
    let path = path.to_str().ok_or("相似度库路径不是有效UTF-8")?;
    conn.execute_batch(&format!(
        "ATTACH '{}' AS similarity_db (READ_ONLY)",
        path.replace('\'', "''")
    ))
    .map_err(|e| format!("只读挂载相似度库失败: {e}"))?;
    let current = similarity_algorithm_is_current(conn, "similarity_db")?;
    for table in [
        "strategy_trigger_similarity_rank",
        "strategy_trigger_similarity_rank_meta",
        "strategy_trigger_similarity_active_config",
        "strategy_trigger_similarity_summary",
    ] {
        let exists: bool = conn.query_row("SELECT EXISTS(SELECT 1 FROM information_schema.tables WHERE table_catalog='similarity_db' AND table_schema='main' AND table_name=?)", params![table], |row| row.get(0))
            .map_err(|e| format!("检查相似度结果表失败: {e}"))?;
        if exists {
            let filter = if table == "strategy_trigger_similarity_summary" && !current {
                " WHERE FALSE"
            } else {
                ""
            };
            conn.execute_batch(&format!(
                "CREATE TEMP VIEW {table} AS SELECT * FROM similarity_db.main.{table}{filter}"
            ))
            .map_err(|e| format!("挂载相似度结果视图失败: {e}"))?;
        }
    }
    Ok(true)
}
