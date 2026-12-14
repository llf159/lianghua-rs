use std::{fs::create_dir_all, path::Path, sync::mpsc::Receiver, time};

use duckdb::{Appender, Connection, params};
use lianghua_model::scoring::{StrategyTriggerRow, TriggerWriteMessage, TriggerWriteProfile};
use lianghua_model::{DownloadProgress, DownloadProgressCallback};

pub const STRATEGY_TRIGGERS_TABLE: &str = "strategy_triggers";
const STRATEGY_TRIGGERS_STAGE_TABLE: &str = "strategy_triggers_stage";

pub fn init_result_db(db_path: &Path) -> Result<(), String> {
    if let Some(parent_dir) = db_path.parent()
        && !parent_dir.as_os_str().is_empty()
    {
        create_dir_all(parent_dir).map_err(|e| format!("创建输出目录失败:{e}"))?;
    }

    let conn = super::open_db_with_wal_recovery(db_path, || Connection::open(db_path))
        .map_err(|e| format!("打开数据库失败:{e}"))?;

    ensure_triggers_table(&conn, STRATEGY_TRIGGERS_TABLE)?;
    ensure_strategy_provenance_table(&conn)?;
    Ok(())
}

fn ensure_triggers_table(conn: &Connection, table_name: &str) -> Result<(), String> {
    let sql = format!(
        r#"
        CREATE TABLE IF NOT EXISTS {table_name} (
            ts_code VARCHAR NOT NULL,
            trade_date VARCHAR NOT NULL,
            rule_id VARCHAR NOT NULL,
            rule_name VARCHAR NOT NULL,
            streak INTEGER NOT NULL,
            fields_json VARCHAR NOT NULL
        )
        "#
    );
    conn.execute(&sql, [])
        .map_err(|e| format!("创建 {table_name} 失败:{e}"))?;
    Ok(())
}

fn ensure_strategy_provenance_table(conn: &Connection) -> Result<(), String> {
    conn.execute(
        "CREATE TABLE IF NOT EXISTS rank_compute_strategy (
            trade_date VARCHAR PRIMARY KEY,
            strategy_text VARCHAR NOT NULL
        )",
        [],
    )
    .map_err(|e| format!("创建策略快照表失败:{e}"))?;
    Ok(())
}

fn ensure_checkpoint_table(conn: &Connection) -> Result<(), String> {
    conn.execute(
        "CREATE TABLE IF NOT EXISTS score_compute_checkpoint (
            resume_key VARCHAR NOT NULL,
            start_date VARCHAR,
            end_date VARCHAR,
            adj_type VARCHAR
        )",
        [],
    )
    .map_err(|e| format!("创建断点表失败:{e}"))?;
    Ok(())
}

#[derive(Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ScoreComputeParameters {
    pub start_date: String,
    pub end_date: String,
    pub adj_type: String,
}

pub struct ScoreComputeCheckpoint {
    pub resume_key: String,
    pub parameters: Option<ScoreComputeParameters>,
}

pub fn read_score_compute_checkpoint(
    conn: &Connection,
) -> Result<Option<ScoreComputeCheckpoint>, String> {
    let (columns, parameter_columns): (i64, i64) = conn
        .query_row(
            "SELECT COUNT(*), COUNT(*) FILTER (WHERE column_name IN ('start_date', 'end_date', 'adj_type')) \
             FROM information_schema.columns WHERE table_name='score_compute_checkpoint'",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .map_err(|e| format!("检查计算断点参数失败:{e}"))?;
    if columns == 0 {
        return Ok(None);
    }
    let mut stmt = conn
        .prepare(&format!(
            "SELECT resume_key, {} FROM score_compute_checkpoint LIMIT 1",
            if parameter_columns == 3 {
                "start_date, end_date, adj_type"
            } else {
                "NULL, NULL, NULL"
            },
        ))
        .map_err(|e| format!("准备计算断点参数失败:{e}"))?;
    let mut rows = stmt
        .query([])
        .map_err(|e| format!("查询计算断点参数失败:{e}"))?;
    let Some(row) = rows
        .next()
        .map_err(|e| format!("读取计算断点参数失败:{e}"))?
    else {
        return Ok(None);
    };
    let start_date: Option<String> = row
        .get(1)
        .map_err(|e| format!("读取断点开始日期失败:{e}"))?;
    let end_date: Option<String> = row
        .get(2)
        .map_err(|e| format!("读取断点结束日期失败:{e}"))?;
    let adj_type: Option<String> = row
        .get(3)
        .map_err(|e| format!("读取断点复权参数失败:{e}"))?;
    let parameters = match (start_date, end_date, adj_type) {
        (Some(start_date), Some(end_date), Some(adj_type)) => Some(ScoreComputeParameters {
            start_date,
            end_date,
            adj_type,
        }),
        _ => None,
    };
    Ok(Some(ScoreComputeCheckpoint {
        resume_key: row.get(0).map_err(|e| format!("读取断点指纹失败:{e}"))?,
        parameters,
    }))
}

pub fn score_compute_checkpoint_matches(db_path: &str, resume_key: &str) -> Result<bool, String> {
    let conn = super::open_db_readonly(db_path).map_err(|e| format!("打开断点失败:{e}"))?;
    Ok(read_score_compute_checkpoint(&conn)?
        .is_some_and(|checkpoint| checkpoint.resume_key == resume_key))
}

fn append_trigger_rows(
    appender: &mut Appender<'_>,
    rows: &[StrategyTriggerRow],
) -> Result<(), String> {
    for row in rows {
        appender
            .append_row(params![
                row.ts_code.as_str(),
                row.trade_date.as_str(),
                row.rule_id.as_str(),
                row.rule_name.as_str(),
                row.streak,
                row.fields_json.as_str(),
            ])
            .map_err(|e| format!("追加触发记录失败:{e}"))?;
    }
    Ok(())
}

fn emit_write_progress(
    progress_cb: Option<&DownloadProgressCallback<'_>>,
    phase: &str,
    finished: usize,
    total: usize,
    message: impl Into<String>,
) {
    if let Some(cb) = progress_cb {
        cb(DownloadProgress {
            phase: phase.to_string(),
            finished,
            total,
            current_label: None,
            message: message.into(),
        });
    }
}

pub fn write_trigger_batches_from_channel(
    db_path: &str,
    adj_type: &str,
    start_date: &str,
    end_date: &str,
    rx: Receiver<TriggerWriteMessage>,
    progress_cb: Option<&DownloadProgressCallback<'_>>,
) -> Result<TriggerWriteProfile, String> {
    let total_started_at = time::Instant::now();
    let mut profile = TriggerWriteProfile::default();
    let db_path = Path::new(db_path);
    init_result_db(db_path)?;

    let mut conn = super::open_db_with_wal_recovery(db_path, || Connection::open(db_path))
        .map_err(|e| format!("打开结果库失败:{e}"))?;

    let mut strategy_snapshot: Option<String> = None;
    let mut computed_trade_dates: Vec<String> = Vec::new();
    let mut began = false;

    let receive_started = time::Instant::now();
    {
        let mut stage_ready = false;
        while let Ok(msg) = rx.recv() {
            match msg {
                TriggerWriteMessage::Begin { resume_key, resume } => {
                    ensure_checkpoint_table(&conn)?;
                    if !resume {
                        conn.execute(
                            &format!("DROP TABLE IF EXISTS {STRATEGY_TRIGGERS_STAGE_TABLE}"),
                            [],
                        )
                        .map_err(|e| format!("清理暂存触发表失败:{e}"))?;
                        ensure_triggers_table(&conn, STRATEGY_TRIGGERS_STAGE_TABLE)?;
                        conn.execute("DELETE FROM score_compute_checkpoint", [])
                            .map_err(|e| format!("清理旧断点失败:{e}"))?;
                        conn.execute(
                            "INSERT INTO score_compute_checkpoint (resume_key, start_date, end_date, adj_type) VALUES (?, ?, ?, ?)",
                            params![resume_key, start_date, end_date, adj_type],
                        )
                        .map_err(|e| format!("写入计算断点失败:{e}"))?;
                    } else {
                        ensure_triggers_table(&conn, STRATEGY_TRIGGERS_STAGE_TABLE)?;
                    }
                    began = true;
                    stage_ready = true;
                }
                TriggerWriteMessage::StrategySnapshot(snapshot) => {
                    strategy_snapshot = Some(snapshot);
                }
                TriggerWriteMessage::ComputedTradeDates(dates) => {
                    computed_trade_dates = dates;
                }
                TriggerWriteMessage::Batch(batch) => {
                    if !stage_ready {
                        conn.execute(
                            &format!("DROP TABLE IF EXISTS {STRATEGY_TRIGGERS_STAGE_TABLE}"),
                            [],
                        )
                        .map_err(|e| format!("清理暂存触发表失败:{e}"))?;
                        ensure_triggers_table(&conn, STRATEGY_TRIGGERS_STAGE_TABLE)?;
                        stage_ready = true;
                    }
                    if !batch.rows.is_empty() {
                        let mut appender = conn
                            .appender(STRATEGY_TRIGGERS_STAGE_TABLE)
                            .map_err(|e| format!("创建触发表写入器失败:{e}"))?;
                        append_trigger_rows(&mut appender, &batch.rows)?;
                        appender
                            .flush()
                            .map_err(|e| format!("刷新触发表批次失败:{e}"))?;
                        profile.written_rows += batch.rows.len();
                    }
                    profile.batch_count += 1;
                }
                TriggerWriteMessage::BudgetedBatch(batch, _permit) => {
                    if !stage_ready {
                        conn.execute(
                            &format!("DROP TABLE IF EXISTS {STRATEGY_TRIGGERS_STAGE_TABLE}"),
                            [],
                        )
                        .map_err(|e| format!("清理暂存触发表失败:{e}"))?;
                        ensure_triggers_table(&conn, STRATEGY_TRIGGERS_STAGE_TABLE)?;
                        stage_ready = true;
                    }
                    if !batch.rows.is_empty() {
                        let mut appender = conn
                            .appender(STRATEGY_TRIGGERS_STAGE_TABLE)
                            .map_err(|e| format!("创建触发表写入器失败:{e}"))?;
                        append_trigger_rows(&mut appender, &batch.rows)?;
                        appender
                            .flush()
                            .map_err(|e| format!("刷新触发表批次失败:{e}"))?;
                        profile.written_rows += batch.rows.len();
                    }
                    profile.batch_count += 1;
                }
                TriggerWriteMessage::Abort(reason) => {
                    return Err(reason);
                }
                TriggerWriteMessage::Finish => {
                    break;
                }
            }
        }
        if !stage_ready {
            ensure_triggers_table(&conn, STRATEGY_TRIGGERS_STAGE_TABLE)?;
        }
    }
    profile.receive_and_append_batches_ms = receive_started.elapsed().as_millis() as u64;

    emit_write_progress(
        progress_cb,
        "trigger_commit",
        0,
        1,
        format!("正在提交 {} 条策略触发记录...", profile.written_rows),
    );

    let commit_started = time::Instant::now();
    let tx = conn
        .transaction()
        .map_err(|e| format!("开启触发提交事务失败:{e}"))?;

    let delete_started = time::Instant::now();
    if !start_date.is_empty() && !end_date.is_empty() {
        tx.execute(
            &format!(
                "DELETE FROM {STRATEGY_TRIGGERS_TABLE} WHERE trade_date >= ? AND trade_date <= ?"
            ),
            params![start_date, end_date],
        )
        .map_err(|e| format!("删除旧区间触发记录失败:{e}"))?;
    } else {
        tx.execute(&format!("DELETE FROM {STRATEGY_TRIGGERS_TABLE}"), [])
            .map_err(|e| format!("清空旧触发记录失败:{e}"))?;
    }
    profile.delete_range_ms = delete_started.elapsed().as_millis() as u64;

    tx.execute(
        &format!(
            "INSERT INTO {STRATEGY_TRIGGERS_TABLE} (ts_code, trade_date, rule_id, rule_name, streak, fields_json)
             SELECT ts_code, trade_date, rule_id, rule_name, streak, fields_json
             FROM {STRATEGY_TRIGGERS_STAGE_TABLE}
             ORDER BY trade_date, rule_id, ts_code"
        ),
        [],
    )
    .map_err(|e| format!("合并暂存触发记录失败:{e}"))?;

    if let Some(snapshot) = strategy_snapshot {
        tx.execute(
            "INSERT OR REPLACE INTO rank_compute_strategy (trade_date, strategy_text)
             SELECT DISTINCT trade_date, ? FROM strategy_triggers_stage",
            params![snapshot.as_str()],
        )
        .map_err(|e| format!("写入策略快照失败:{e}"))?;
        if !computed_trade_dates.is_empty() {
            let mut stmt = tx
                .prepare(
                    "INSERT OR REPLACE INTO rank_compute_strategy (trade_date, strategy_text) VALUES (?, ?)",
                )
                .map_err(|e| format!("准备策略快照写入失败:{e}"))?;
            for trade_date in &computed_trade_dates {
                stmt.execute(params![trade_date, snapshot.as_str()])
                    .map_err(|e| format!("写入策略快照失败:{e}"))?;
            }
        }
    }

    tx.execute(
        &format!("DROP TABLE IF EXISTS {STRATEGY_TRIGGERS_STAGE_TABLE}"),
        [],
    )
    .map_err(|e| format!("清理暂存触发表失败:{e}"))?;
    if began {
        tx.execute("DELETE FROM score_compute_checkpoint", [])
            .map_err(|e| format!("清理计算断点失败:{e}"))?;
    }

    tx.commit().map_err(|e| format!("提交触发事务失败:{e}"))?;
    profile.commit_ms = commit_started.elapsed().as_millis() as u64;

    let checkpoint_started = time::Instant::now();
    let _ = conn.execute("CHECKPOINT", []);
    profile.checkpoint_ms = checkpoint_started.elapsed().as_millis() as u64;
    profile.total_ms = total_started_at.elapsed().as_millis() as u64;

    emit_write_progress(
        progress_cb,
        "trigger_commit",
        1,
        1,
        format!("策略触发落库完成，共 {} 条", profile.written_rows),
    );
    Ok(profile)
}

#[cfg(test)]
mod tests {
    use std::sync::mpsc::channel;

    use lianghua_model::scoring::{StrategyTriggerRow, TriggerBatch, TriggerWriteMessage};

    use super::{STRATEGY_TRIGGERS_TABLE, init_result_db, write_trigger_batches_from_channel};

    #[test]
    fn write_and_replace_trigger_range() {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!(
            "lianghua_trigger_store_test_{}_{nanos}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let db = dir.join("scoring_result.db");
        init_result_db(&db).unwrap();
        let db_str = db.to_str().unwrap();

        let make_row = |code: &str, date: &str, rule: &str| StrategyTriggerRow {
            ts_code: code.into(),
            trade_date: date.into(),
            rule_id: rule.into(),
            rule_name: rule.into(),
            streak: 1,
            fields_json: r#"{"mkt":2,"chip":2}"#.into(),
        };

        // 1. Initial write across 20260105..=20260106.
        let (tx, rx) = channel();
        tx.send(TriggerWriteMessage::Begin {
            resume_key: "k1".into(),
            resume: false,
        })
        .unwrap();
        tx.send(TriggerWriteMessage::Batch(TriggerBatch {
            rows: vec![
                make_row("000001.SZ", "20260105", "r1"),
                make_row("000001.SZ", "20260106", "r1"),
            ],
        }))
        .unwrap();
        tx.send(TriggerWriteMessage::StrategySnapshot("s1".into()))
            .unwrap();
        tx.send(TriggerWriteMessage::ComputedTradeDates(vec![
            "20260105".into(),
            "20260106".into(),
        ]))
        .unwrap();
        tx.send(TriggerWriteMessage::Finish).unwrap();

        let profile =
            write_trigger_batches_from_channel(db_str, "qfq", "20260105", "20260106", rx, None)
                .unwrap();
        assert_eq!(profile.written_rows, 2);

        let load_rows = || -> Vec<(String, String, String)> {
            let conn = duckdb::Connection::open(&db).unwrap();
            let mut stmt = conn
                .prepare(&format!(
                    "SELECT ts_code, trade_date, rule_id FROM {STRATEGY_TRIGGERS_TABLE} ORDER BY trade_date, ts_code, rule_id"
                ))
                .unwrap();
            stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap()
        };
        assert_eq!(
            load_rows(),
            vec![
                ("000001.SZ".into(), "20260105".into(), "r1".into()),
                ("000001.SZ".into(), "20260106".into(), "r1".into()),
            ]
        );
        {
            let conn = duckdb::Connection::open(&db).unwrap();
            let strategy_dates: i64 = conn
                .query_row("SELECT COUNT(*) FROM rank_compute_strategy", [], |r| {
                    r.get(0)
                })
                .unwrap();
            assert_eq!(strategy_dates, 2);
        }

        // 2. Replace only 20260106..=20260106: 20260105 must remain untouched.
        let (tx, rx) = channel();
        tx.send(TriggerWriteMessage::Begin {
            resume_key: "k2".into(),
            resume: false,
        })
        .unwrap();
        tx.send(TriggerWriteMessage::Batch(TriggerBatch {
            rows: vec![make_row("000002.SZ", "20260106", "r2")],
        }))
        .unwrap();
        tx.send(TriggerWriteMessage::Finish).unwrap();
        write_trigger_batches_from_channel(db_str, "qfq", "20260106", "20260106", rx, None)
            .unwrap();
        assert_eq!(
            load_rows(),
            vec![
                ("000001.SZ".into(), "20260105".into(), "r1".into()),
                ("000002.SZ".into(), "20260106".into(), "r2".into()),
            ]
        );

        // 3. Aborted run stages rows but leaves committed strategy_triggers unchanged.
        let (tx, rx) = channel();
        tx.send(TriggerWriteMessage::Begin {
            resume_key: "k3".into(),
            resume: false,
        })
        .unwrap();
        tx.send(TriggerWriteMessage::Batch(TriggerBatch {
            rows: vec![make_row("000003.SZ", "20260106", "r3")],
        }))
        .unwrap();
        tx.send(TriggerWriteMessage::Abort("simulated abort".into()))
            .unwrap();
        assert!(
            write_trigger_batches_from_channel(db_str, "qfq", "20260106", "20260106", rx, None)
                .is_err()
        );
        assert_eq!(
            load_rows(),
            vec![
                ("000001.SZ".into(), "20260105".into(), "r1".into()),
                ("000002.SZ".into(), "20260106".into(), "r2".into()),
            ]
        );

        // 4. Resuming with resume: true preserves the previously staged row and commits both.
        let (tx, rx) = channel();
        tx.send(TriggerWriteMessage::Begin {
            resume_key: "k3".into(),
            resume: true,
        })
        .unwrap();
        tx.send(TriggerWriteMessage::Batch(TriggerBatch {
            rows: vec![make_row("000004.SZ", "20260106", "r4")],
        }))
        .unwrap();
        tx.send(TriggerWriteMessage::Finish).unwrap();
        write_trigger_batches_from_channel(db_str, "qfq", "20260106", "20260106", rx, None)
            .unwrap();
        assert_eq!(
            load_rows(),
            vec![
                ("000001.SZ".into(), "20260105".into(), "r1".into()),
                ("000003.SZ".into(), "20260106".into(), "r3".into()),
                ("000004.SZ".into(), "20260106".into(), "r4".into()),
            ]
        );

        let _ = std::fs::remove_dir_all(&dir);
    }
}
