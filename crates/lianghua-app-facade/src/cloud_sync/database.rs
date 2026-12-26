use super::digest;
use duckdb::Connection;
use lianghua_data::data::open_db_readonly;
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    io::{Cursor, Write},
    path::{Path, PathBuf},
};
use zip::{ZipArchive, ZipWriter, write::SimpleFileOptions};

#[derive(Clone, serde::Deserialize, serde::Serialize)]
pub(super) struct TriggerSources {
    version: u32,
    pub dates: BTreeMap<String, Option<String>>,
    pub strategies: BTreeMap<String, String>,
}

pub(super) fn is_db_slot(slot: &str) -> bool {
    matches!(slot, "triggers" | "similarity")
}

fn is_similarity(slot: &str) -> bool {
    slot == "similarity"
}

fn db_path(source: &Path, similarity: bool) -> PathBuf {
    source.join(if similarity {
        "strategy_similarity.db"
    } else {
        "scoring_result.db"
    })
}

fn sql_string(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}

fn tables(similarity: bool) -> &'static [(&'static str, &'static str, &'static str)] {
    if similarity {
        &[
            (
                "strategy_trigger_similarity_rank",
                "",
                "trade_date,config_key,rank,defense_rank,ts_code,name,industry,concept,original_score,original_rank,ranking_score,defense_score,prediction_signal,defense_signal,confidence,sample_count,effective_sample_count,expected_return_pct,expected_excess_return_pct,expected_board_mv_excess_pct,shrunk_excess_return_pct,excess_positive_rate,expected_mfe_pct,expected_peak_close_pct,expected_mae_pct,expected_dd8_rate,expected_s15_rate,average_similarity,best_similarity,trigger_count,diag_status,diag_background_p90,diag_similarity_lift,diag_excess_return_std_pct,diag_outcome_period_count,pos_ts_code,pos_name,pos_candidate_end_date,pos_outcome_start_date,pos_outcome_end_date,pos_similarity_score,pos_forward_excess_return_pct,neg_ts_code,neg_name,neg_candidate_end_date,neg_outcome_start_date,neg_outcome_end_date,neg_similarity_score,neg_forward_excess_return_pct",
            ),
            (
                "strategy_trigger_similarity_rank_meta",
                "",
                "trade_date,config_key,data_signature,generated_at_epoch_seconds,historical_cutoff_date,universe_count,ranked_count,candidate_universe_count,candidate_anchor_count,evaluated_anchor_count,elapsed_ms,timings_json",
            ),
            (
                "strategy_trigger_similarity_summary",
                "trade_date,ts_code",
                "trade_date,ts_code,rank,defense_rank",
            ),
            (
                "strategy_trigger_similarity_active_config",
                "id",
                "id,config_key,algorithm_version,window_trade_days,pool_segments,outcome_trade_days,sample_gap_trade_days,benchmark_index_code,scope_trade_date,scope_signature,updated_at_epoch_seconds",
            ),
        ]
    } else {
        &[(
            "strategy_triggers",
            "ts_code,trade_date,rule_id",
            "ts_code,trade_date,rule_id,rule_name,streak,fields_json",
        )]
    }
}

fn main_table(similarity: bool) -> &'static str {
    if similarity {
        "strategy_trigger_similarity_rank_meta"
    } else {
        "strategy_triggers"
    }
}

fn valid_date(date: &str) -> bool {
    date.len() == 8
        && date.bytes().all(|b| b.is_ascii_digit())
        && chrono::NaiveDate::parse_from_str(date, "%Y%m%d").is_ok()
}

pub(super) fn snapshot_dates_from_bytes(slot: &str, bytes: &[u8]) -> Result<Vec<String>, String> {
    let similarity = is_similarity(slot);
    let mut archive = ZipArchive::new(Cursor::new(bytes)).map_err(|e| e.to_string())?;
    let entry = archive
        .by_name("snapshot.json")
        .map_err(|_| "数据库快照缺少日期清单")?;
    if entry.size() > 1024 {
        return Err("数据库快照日期清单过大".into());
    }
    let dates: Vec<String> =
        serde_json::from_reader(entry).map_err(|e| format!("数据库快照日期清单无效：{e}"))?;
    if dates.is_empty()
        || dates.len() > if similarity { 1 } else { 5 }
        || dates.iter().collect::<BTreeSet<_>>().len() != dates.len()
        || dates.iter().any(|d| !valid_date(d))
    {
        return Err("数据库快照日期范围无效".into());
    }
    Ok(dates)
}

pub(super) fn trigger_sources(bytes: &[u8]) -> Result<TriggerSources, String> {
    let dates = snapshot_dates_from_bytes("triggers", bytes)?;
    let mut archive = ZipArchive::new(Cursor::new(bytes)).map_err(|e| e.to_string())?;
    let sources = match archive.by_name("strategies.json") {
        Ok(entry) => {
            if entry.size() > 16 * 1024 * 1024 {
                return Err("策略快照过大".into());
            }
            serde_json::from_reader::<_, TriggerSources>(entry).map_err(|e| e.to_string())?
        }
        Err(zip::result::ZipError::FileNotFound) => TriggerSources {
            version: 1,
            dates: dates.iter().map(|d| (d.clone(), None)).collect(),
            strategies: BTreeMap::new(),
        },
        Err(error) => return Err(error.to_string()),
    };
    if sources.version != 1
        || sources.dates.keys().cloned().collect::<BTreeSet<_>>() != dates.into_iter().collect()
        || sources
            .strategies
            .iter()
            .any(|(hash, text)| digest(text.as_bytes()) != *hash)
        || sources
            .dates
            .values()
            .flatten()
            .any(|hash| !sources.strategies.contains_key(hash))
    {
        return Err("触发结果策略来源清单无效".into());
    }
    Ok(sources)
}

fn query_snapshot_dates(conn: &Connection, similarity: bool) -> Result<Vec<String>, String> {
    let has_sources: bool = conn
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM information_schema.tables WHERE table_name='rank_compute_strategy')",
            [],
            |r| r.get(0),
        )
        .map_err(|e| e.to_string())?;
    let sql = if similarity {
        "SELECT DISTINCT trade_date FROM strategy_trigger_similarity_rank_meta ORDER BY trade_date DESC LIMIT 1"
    } else if has_sources {
        "SELECT DISTINCT d.trade_date FROM strategy_triggers d LEFT JOIN rank_compute_strategy p USING(trade_date) WHERE p.strategy_text IS NOT DISTINCT FROM (SELECT strategy_text FROM rank_compute_strategy WHERE trade_date=(SELECT MAX(trade_date) FROM strategy_triggers)) ORDER BY d.trade_date DESC LIMIT 5"
    } else {
        "SELECT DISTINCT trade_date FROM strategy_triggers ORDER BY trade_date DESC LIMIT 5"
    };
    let mut stmt = conn.prepare(sql).map_err(|e| e.to_string())?;
    stmt.query_map([], |r| r.get::<_, String>(0))
        .map_err(|e| e.to_string())?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| e.to_string())
}

pub(super) fn local_date_summary(source: &Path, slot: &str) -> Result<Vec<String>, String> {
    let similarity = is_similarity(slot);
    let db = db_path(source, similarity);
    if !db.exists() {
        return Ok(Vec::new());
    }
    let conn = open_db_readonly(&db).map_err(|e| e.to_string())?;
    let main = main_table(similarity);
    let exists: bool = conn
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM information_schema.tables WHERE table_name=?)",
            [main],
            |r| r.get(0),
        )
        .map_err(|e| e.to_string())?;
    if !exists {
        return Ok(Vec::new());
    }
    let mut stmt = conn
        .prepare(&format!(
            "SELECT DISTINCT replace(trade_date, '-', '') FROM {main} ORDER BY 1"
        ))
        .map_err(|e| e.to_string())?;
    stmt.query_map([], |r| r.get::<_, String>(0))
        .map_err(|e| e.to_string())?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| e.to_string())
}

pub(super) fn triggers_require_replace_all(source: &Path, bytes: &[u8]) -> Result<bool, String> {
    let incoming = trigger_sources(bytes)?;
    if incoming.strategies.len() > 1
        || (!incoming.strategies.is_empty() && incoming.dates.values().any(Option::is_none))
    {
        return Err("此触发结果包混有不同策略快照，请在来源设备重新上传".into());
    }
    let db = db_path(source, false);
    if !db.exists() {
        return Ok(false);
    }
    let conn = open_db_readonly(&db).map_err(|e| e.to_string())?;
    let has_table: bool = conn
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM information_schema.tables WHERE table_name='strategy_triggers')",
            [],
            |r| r.get(0),
        )
        .map_err(|e| e.to_string())?;
    if !has_table {
        return Ok(false);
    }
    let has_rows: bool = conn
        .query_row("SELECT EXISTS(SELECT 1 FROM strategy_triggers)", [], |r| {
            r.get(0)
        })
        .map_err(|e| e.to_string())?;
    if !has_rows {
        return Ok(false);
    }
    let has_sources: bool = conn
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM information_schema.tables WHERE table_name='rank_compute_strategy')",
            [],
            |r| r.get(0),
        )
        .map_err(|e| e.to_string())?;
    if !has_sources || incoming.dates.values().any(Option::is_none) {
        return Ok(true);
    }
    let strategy = incoming
        .strategies
        .values()
        .next()
        .ok_or("触发结果包缺少策略来源")?;
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM (SELECT DISTINCT trade_date FROM strategy_triggers) d LEFT JOIN rank_compute_strategy p USING(trade_date) WHERE p.strategy_text IS NULL OR p.strategy_text <> ?)",
        [strategy],
        |r| r.get(0),
    )
    .map_err(|e| e.to_string())
}

pub(super) fn export_slot(
    source: &Path,
    slot: &str,
) -> Result<Option<(Vec<u8>, Vec<String>)>, String> {
    let similarity = is_similarity(slot);
    let db = db_path(source, similarity);
    if !db.exists() {
        return Ok(None);
    }
    let conn = open_db_readonly(&db).map_err(|e| format!("读取结果库失败：{e}"))?;
    let main = main_table(similarity);
    let exists: bool = conn
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM information_schema.tables WHERE table_name=?)",
            [main],
            |r| r.get(0),
        )
        .map_err(|e| e.to_string())?;
    if !exists {
        return Ok(None);
    }
    let dates = query_snapshot_dates(&conn, similarity)?;
    if dates.is_empty() {
        return Ok(None);
    }
    let normalized: Vec<String> = dates.iter().map(|d| d.replace('-', "")).collect();
    let bytes = pack(&conn, similarity, &dates)?;
    Ok(Some((bytes, normalized)))
}

fn pack(conn: &Connection, similarity: bool, dates: &[String]) -> Result<Vec<u8>, String> {
    let temp = tempfile::tempdir().map_err(|e| e.to_string())?;
    let mut zip = ZipWriter::new(Cursor::new(Vec::new()));
    let normalized: Vec<String> = dates.iter().map(|d| d.replace('-', "")).collect();
    zip.start_file(
        "snapshot.json",
        SimpleFileOptions::default().compression_method(zip::CompressionMethod::Stored),
    )
    .map_err(|e| e.to_string())?;
    zip.write_all(&serde_json::to_vec(&normalized).map_err(|e| e.to_string())?)
        .map_err(|e| e.to_string())?;

    let date_list = normalized
        .iter()
        .map(|d| sql_string(d))
        .collect::<Vec<_>>()
        .join(",");
    let tx = conn.unchecked_transaction().map_err(|e| e.to_string())?;

    if !similarity {
        let mut sources = TriggerSources {
            version: 1,
            dates: BTreeMap::new(),
            strategies: BTreeMap::new(),
        };
        let has_sources: bool = tx
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM information_schema.tables WHERE table_name='rank_compute_strategy')",
                [],
                |r| r.get(0),
            )
            .map_err(|e| e.to_string())?;
        for date in &normalized {
            let text = if has_sources {
                let mut stmt = tx
                    .prepare("SELECT strategy_text FROM rank_compute_strategy WHERE replace(trade_date, '-', '') = ?")
                    .map_err(|e| e.to_string())?;
                let mut rows = stmt.query([date]).map_err(|e| e.to_string())?;
                rows.next()
                    .map_err(|e| e.to_string())?
                    .map(|row| row.get::<_, String>(0))
                    .transpose()
                    .map_err(|e| e.to_string())?
            } else {
                None
            };
            let hash = text.map(|text| {
                let text = text.replace("\r\n", "\n");
                let hash = digest(text.as_bytes());
                sources.strategies.insert(hash.clone(), text);
                hash
            });
            sources.dates.insert(date.clone(), hash);
        }
        zip.start_file(
            "strategies.json",
            SimpleFileOptions::default().compression_method(zip::CompressionMethod::Stored),
        )
        .map_err(|e| e.to_string())?;
        zip.write_all(&serde_json::to_vec(&sources).map_err(|e| e.to_string())?)
            .map_err(|e| e.to_string())?;
    }

    for (table, _, _) in tables(similarity) {
        let present: bool = tx
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM information_schema.tables WHERE table_name = ?)",
                [table],
                |r| r.get(0),
            )
            .map_err(|e| e.to_string())?;
        if !present {
            return Err(format!(
                "结果库缺少 {table}，请先完成计算；未上传不完整日期"
            ));
        }
        let target = temp.path().join(format!("{table}.parquet"));
        let filter = if table.ends_with("active_config") {
            String::new()
        } else {
            format!("WHERE replace(trade_date, '-', '') IN ({date_list})")
        };
        tx.execute_batch(&format!(
            "COPY (SELECT * FROM {table} {filter} ORDER BY ALL) TO {} (FORMAT PARQUET, COMPRESSION ZSTD)",
            sql_string(&target.to_string_lossy())
        ))
        .map_err(|e| format!("导出表 {table} 失败：{e}"))?;
        zip.start_file(
            format!("{table}.parquet"),
            SimpleFileOptions::default().compression_method(zip::CompressionMethod::Stored),
        )
        .map_err(|e| e.to_string())?;
        zip.write_all(&fs::read(target).map_err(|e| e.to_string())?)
            .map_err(|e| e.to_string())?;
    }
    tx.commit().map_err(|e| e.to_string())?;
    zip.finish()
        .map(|v| v.into_inner())
        .map_err(|e| e.to_string())
}

pub(super) fn import_slot(
    source: &Path,
    slot: &str,
    bytes: &[u8],
    replace_all: bool,
) -> Result<(), String> {
    let similarity = is_similarity(slot);
    if !similarity && triggers_require_replace_all(source, bytes)? && !replace_all {
        return Err("触发结果策略快照不同或来源未知，需确认整库替换本地触发历史".into());
    }
    let dates = snapshot_dates_from_bytes(slot, bytes)?;
    let date_list = dates
        .iter()
        .map(|d| sql_string(d))
        .collect::<Vec<_>>()
        .join(",");
    let sources = if similarity {
        None
    } else {
        Some(trigger_sources(bytes)?)
    };

    let mut archive = ZipArchive::new(Cursor::new(bytes)).map_err(|e| e.to_string())?;
    let expected = tables(similarity);
    let temp = tempfile::tempdir().map_err(|e| e.to_string())?;
    let staging =
        Connection::open(temp.path().join("validation.duckdb")).map_err(|e| e.to_string())?;
    staging
        .execute_batch("SET preserve_insertion_order=false;")
        .map_err(|e| e.to_string())?;

    for (table, primary, columns) in expected {
        let mut entry = archive
            .by_name(&format!("{table}.parquet"))
            .map_err(|_| format!("云端快照缺少 {table}"))?;
        if entry.size() > 512 * 1024 * 1024 {
            return Err("云端表超过大小限制".into());
        }
        let target = temp.path().join(format!("{table}.parquet"));
        let mut out = fs::File::create(&target).map_err(|e| e.to_string())?;
        std::io::copy(&mut entry, &mut out).map_err(|e| e.to_string())?;
        staging
            .execute_batch(&format!(
                "CREATE TABLE {table} AS SELECT * FROM read_parquet({})",
                sql_string(&target.to_string_lossy())
            ))
            .map_err(|e| e.to_string())?;
        let actual: String = staging
            .query_row(
                "SELECT string_agg(column_name, ',' ORDER BY ordinal_position) FROM information_schema.columns WHERE table_name = ?",
                [table],
                |r| r.get(0),
            )
            .map_err(|e| e.to_string())?;
        if actual != *columns {
            return Err(format!("云端 {table} 列结构不兼容，未替换本地数据"));
        }
        if !similarity && !primary.is_empty() {
            let nulls = primary
                .split(',')
                .map(|c| format!("{c} IS NULL"))
                .collect::<Vec<_>>()
                .join(" OR ");
            let invalid: bool = staging
                .query_row(
                    &format!("SELECT EXISTS(SELECT 1 FROM {table} WHERE {nulls}) OR EXISTS(SELECT 1 FROM {table} GROUP BY {primary} HAVING COUNT(*) > 1)"),
                    [],
                    |row| row.get(0),
                )
                .map_err(|e| format!("校验云端 {table} 键失败：{e}"))?;
            if invalid {
                return Err(format!("云端 {table} 键无效，未替换本地数据"));
            }
        }
        if !table.ends_with("active_config") {
            let invalid: i64 = staging
                .query_row(
                    &format!("SELECT COUNT(*) FROM {table} WHERE trade_date IS NULL OR replace(trade_date, '-', '') NOT IN ({date_list})"),
                    [],
                    |r| r.get(0),
                )
                .map_err(|e| e.to_string())?;
            if invalid > 0 {
                return Err("云端快照包含范围外日期，未替换本地数据".into());
            }
        } else {
            let invalid: i64 = staging
                .query_row(
                    &format!("SELECT COUNT(*) FROM {table} WHERE id IS NULL OR id <> 1"),
                    [],
                    |r| r.get(0),
                )
                .map_err(|e| e.to_string())?;
            if invalid > 0 {
                return Err("云端相似排名配置无效".into());
            }
        }
    }

    let main = main_table(similarity);
    let mut stmt = staging
        .prepare(&format!(
            "SELECT DISTINCT replace(trade_date, '-', '') FROM {main}"
        ))
        .map_err(|e| e.to_string())?;
    let actual_dates = stmt
        .query_map([], |r| r.get::<_, String>(0))
        .map_err(|e| e.to_string())?
        .collect::<Result<BTreeSet<_>, _>>()
        .map_err(|e| e.to_string())?;
    if actual_dates != dates.iter().cloned().collect() {
        return Err("数据库快照日期清单与内容不符".into());
    }
    drop(stmt);
    drop(staging);

    fs::create_dir_all(source).map_err(|e| e.to_string())?;
    let mut conn = Connection::open(db_path(source, similarity)).map_err(|e| e.to_string())?;
    conn.execute_batch("SET preserve_insertion_order=false;")
        .map_err(|e| e.to_string())?;
    let tx = conn.transaction().map_err(|e| e.to_string())?;
    for (table, primary, _) in expected {
        let parquet = sql_string(
            &temp
                .path()
                .join(format!("{table}.parquet"))
                .to_string_lossy(),
        );
        let exists: bool = tx
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM information_schema.tables WHERE table_name = ?)",
                [table],
                |r| r.get(0),
            )
            .map_err(|e| e.to_string())?;
        if !exists {
            tx.execute_batch(&format!(
                "CREATE TABLE {table} AS SELECT * FROM read_parquet({parquet}) WHERE FALSE"
            ))
            .map_err(|e| e.to_string())?;
            if !primary.is_empty() {
                tx.execute_batch(&format!("ALTER TABLE {table} ADD PRIMARY KEY ({primary})"))
                    .map_err(|e| e.to_string())?;
            }
        }
        if replace_all || table.ends_with("active_config") {
            tx.execute(&format!("DELETE FROM {table}"), [])
                .map_err(|e| e.to_string())?;
        } else {
            tx.execute(
                &format!("DELETE FROM {table} WHERE replace(trade_date, '-', '') IN ({date_list})"),
                [],
            )
            .map_err(|e| e.to_string())?;
        }
        tx.execute_batch(&format!(
            "INSERT INTO {table} BY NAME SELECT * FROM read_parquet({parquet})"
        ))
        .map_err(|e| e.to_string())?;
    }
    if let Some(sources) = sources {
        tx.execute_batch(
            "CREATE TABLE IF NOT EXISTS rank_compute_strategy (trade_date VARCHAR PRIMARY KEY, strategy_text VARCHAR NOT NULL)",
        )
        .map_err(|e| e.to_string())?;
        tx.execute(
            &if replace_all {
                "DELETE FROM rank_compute_strategy".to_string()
            } else {
                format!("DELETE FROM rank_compute_strategy WHERE replace(trade_date, '-', '') IN ({date_list})")
            },
            [],
        )
        .map_err(|e| e.to_string())?;
        for (date, hash) in sources.dates {
            if let Some(hash) = hash {
                tx.execute(
                    "INSERT INTO rank_compute_strategy VALUES (?, ?)",
                    [&date, &sources.strategies[&hash]],
                )
                .map_err(|e| e.to_string())?;
            }
        }
    }
    tx.commit().map_err(|e| e.to_string())?;
    Ok(())
}
