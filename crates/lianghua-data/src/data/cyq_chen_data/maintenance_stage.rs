use super::compute::append_prepared_cyq_chen_batch_rows;
#[cfg(test)]
use super::compute::prepare_cyq_chen_batch_rows;
use super::store::{
    init_cyq_chen_db, path_with_suffix, remove_cyq_chen_db_artifacts, write_cyq_chen_meta,
};
use super::{CYQ_CHEN_BIN_TABLE, CYQ_CHEN_SNAPSHOT_TABLE, CyqChenWriteMessage, DEFAULT_ADJ_TYPE};
use crate::data::cyq_chen::ChenChipConfig;
use duckdb::{Connection, OptionalExt, params};
use std::collections::HashSet;
use std::fs::{File, OpenOptions};
use std::io::{BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::mpsc::Receiver;

fn write_cp_str(writer: &mut BufWriter<File>, s: &str) -> Result<u64, String> {
    let bytes = s.as_bytes();
    let len = u32::try_from(bytes.len()).map_err(|_| "检查点字符串超过 4GB 上限".to_string())?;
    writer
        .write_all(&len.to_le_bytes())
        .and_then(|()| writer.write_all(bytes))
        .map_err(|e| format!("写入检查点暂存文件失败:{e}"))?;
    Ok(4 + bytes.len() as u64)
}

fn read_cp_bytes(reader: &mut BufReader<File>, len: usize) -> Result<String, String> {
    let mut buf = vec![0u8; len];
    reader
        .read_exact(&mut buf)
        .map_err(|e| format!("读取检查点暂存文件失败:{e}"))?;
    String::from_utf8(buf).map_err(|e| format!("检查点暂存文件 UTF-8 损坏:{e}"))
}

fn read_cp_u32(reader: &mut BufReader<File>) -> Result<u32, String> {
    let mut buf = [0u8; 4];
    reader
        .read_exact(&mut buf)
        .map_err(|e| format!("读取检查点暂存长度失败:{e}"))?;
    Ok(u32::from_le_bytes(buf))
}

pub(super) fn prepare_maintenance_stage(
    source_dir: &str,
    config: ChenChipConfig,
    strategy_hash: &str,
    start_date: &str,
    end_date: &str,
    load_start_date: &str,
    ts_codes: &[String],
    repair: bool,
) -> Result<(PathBuf, HashSet<String>), String> {
    let path = Path::new(source_dir).join(".cyq_chen.db.maintenance.tmp");
    if !path.exists() && super::store::path_with_suffix(&path, ".wal").exists() {
        return Err(format!(
            "新筹码维护库缺失但 WAL 仍存在，请检查磁盘；保留现场: {}",
            path.display()
        ));
    }
    let mut inputs = Vec::new();
    // 正式结果也是增量的输入，不能将另一轮发布前后的续算状态混用。
    for name in [
        "stock_data.db",
        "stock_data.db.wal",
        "cyq_chen.db",
        "cyq_chen.db.wal",
    ] {
        let generation = match std::fs::metadata(Path::new(source_dir).join(name)) {
            Ok(meta) => Some((meta.len(), meta.modified().map_err(|e| e.to_string())?)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
            Err(e) => return Err(format!("读取维护输入信息失败, {name}: {e}")),
        };
        inputs.push((name, generation));
    }
    // 基础资料在重复下载时可能原样重写；按内容比较，避免仅修改时间变化就丢弃进度。
    let mut small_inputs = Vec::new();
    for name in ["stock_list.csv", "trade_calendar.csv", "ind.toml"] {
        let contents = match std::fs::read_to_string(Path::new(source_dir).join(name)) {
            Ok(contents) => Some(contents),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
            Err(e) => return Err(format!("读取维护输入失败, {name}: {e}")),
        };
        small_inputs.push((name, contents));
    }
    let signature = serde_json::to_string(&(
        inputs,
        small_inputs,
        config,
        strategy_hash,
        start_date,
        end_date,
        load_start_date,
        ts_codes,
        repair,
        super::CYQ_CHEN_SCHEMA_VERSION,
        crate::data::cyq_chen::CYQ_CHEN_FEATURE_VERSION,
    ))
    .map_err(|e| e.to_string())?;
    let cp_path = path_with_suffix(&path, ".cp");
    let mut completed = HashSet::new();
    if path.exists() {
        // 读取或 WAL 恢复出错必须保留现场；只有确认输入已变或暂存格式不兼容才丢弃旧代次。
        let mut conn = Connection::open(&path)
            .map_err(|e| format!("恢复新筹码维护进度失败，文件保留在 {}: {e}", path.display()))?;
        let exists: bool = conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM information_schema.tables WHERE table_name = 'cyq_chen_maintenance_input')",
            [], |row| row.get(0),
        ).map_err(|e| e.to_string())?;
        let cp_state_exists: bool = conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM information_schema.tables WHERE table_name = 'cyq_chen_maintenance_cp_state')",
            [], |row| row.get(0),
        ).map_err(|e| e.to_string())?;
        let previous: Option<String> = if exists {
            conn.query_row(
                "SELECT signature FROM cyq_chen_maintenance_input",
                [],
                |row| row.get(0),
            )
            .optional()
            .map_err(|e| e.to_string())?
        } else {
            None
        };
        let mut resumed = false;
        if previous.as_deref() == Some(signature.as_str()) && cp_state_exists {
            let committed_offset: i64 = conn
                .query_row(
                    "SELECT byte_offset FROM cyq_chen_maintenance_cp_state",
                    [],
                    |row| row.get(0),
                )
                .optional()
                .map_err(|e| e.to_string())?
                .unwrap_or(0);
            let cp_ok = if committed_offset <= 0 {
                if cp_path.exists() {
                    let file = OpenOptions::new()
                        .write(true)
                        .open(&cp_path)
                        .map_err(|e| format!("重置检查点暂存文件失败:{e}"))?;
                    file.set_len(0)
                        .map_err(|e| format!("截断检查点暂存文件失败:{e}"))?;
                }
                true
            } else if let Ok(meta) = std::fs::metadata(&cp_path) {
                if meta.len() >= committed_offset as u64 {
                    if meta.len() > committed_offset as u64 {
                        let file = OpenOptions::new()
                            .write(true)
                            .open(&cp_path)
                            .map_err(|e| format!("打开检查点暂存文件失败:{e}"))?;
                        file.set_len(committed_offset as u64)
                            .map_err(|e| format!("截断未提交检查点尾部失败:{e}"))?;
                    }
                    true
                } else {
                    false
                }
            } else {
                false
            };
            if cp_ok {
                super::store::reset_unverified_cyq_batches(&mut conn, "cyq_chen_maintenance")?;
                let mut stmt = conn
                    .prepare("SELECT ts_code FROM cyq_chen_maintenance_done")
                    .map_err(|e| e.to_string())?;
                completed = stmt
                    .query_map([], |row| row.get(0))
                    .map_err(|e| e.to_string())?
                    .collect::<Result<_, _>>()
                    .map_err(|e| e.to_string())?;
                resumed = true;
            }
        }
        if !resumed {
            drop(conn);
            remove_cyq_chen_db_artifacts(&path)?;
        }
    }
    init_cyq_chen_db(&path)?;
    let mut conn = Connection::open(&path).map_err(|e| e.to_string())?;
    let tx = conn.transaction().map_err(|e| e.to_string())?;
    tx.execute_batch("CREATE TABLE IF NOT EXISTS cyq_chen_maintenance_input(signature VARCHAR, total BIGINT); CREATE TABLE IF NOT EXISTS cyq_chen_maintenance_done(ts_code VARCHAR PRIMARY KEY, replace_history BOOLEAN); CREATE TABLE IF NOT EXISTS cyq_chen_maintenance_unverified(ts_code VARCHAR PRIMARY KEY); CREATE TABLE IF NOT EXISTS cyq_chen_maintenance_cp_codes(ts_code VARCHAR); CREATE TABLE IF NOT EXISTS cyq_chen_maintenance_cp_state(byte_offset BIGINT); DELETE FROM cyq_chen_maintenance_input;")
        .map_err(|e| e.to_string())?;
    tx.execute(
        "INSERT INTO cyq_chen_maintenance_input VALUES (?, ?)",
        params![signature, ts_codes.len() as i64],
    )
    .map_err(|e| e.to_string())?;
    let has_cp_state: bool = tx
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM cyq_chen_maintenance_cp_state)",
            [],
            |row| row.get(0),
        )
        .map_err(|e| e.to_string())?;
    if !has_cp_state {
        tx.execute("INSERT INTO cyq_chen_maintenance_cp_state VALUES (0)", [])
            .map_err(|e| e.to_string())?;
    }
    tx.commit().map_err(|e| e.to_string())?;
    Ok((path, completed))
}

pub(super) fn stage_cyq_chen_maintenance_batches_from_channel(
    stage_path: &Path,
    rx: Receiver<CyqChenWriteMessage>,
    #[allow(unused_variables)] config: ChenChipConfig,
) -> Result<u64, String> {
    let result = (|| -> Result<u64, String> {
        let stage_config = duckdb::Config::default()
            .threads(1)
            .map_err(|e| e.to_string())?;
        let mut stage =
            Connection::open_with_flags(stage_path, stage_config).map_err(|e| e.to_string())?;
        let budget = super::CyqChenWriteBudget::detect();
        stage
            .execute_batch("SET checkpoint_threshold = '64MB'")
            .map_err(|e| e.to_string())?;
        let cp_path = path_with_suffix(stage_path, ".cp");
        let mut cp_offset: u64 = stage
            .query_row(
                "SELECT byte_offset FROM cyq_chen_maintenance_cp_state",
                [],
                |row| row.get::<_, i64>(0),
            )
            .optional()
            .map_err(|e| e.to_string())?
            .unwrap_or(0)
            .max(0) as u64;
        let mut cp_file = OpenOptions::new()
            .create(true)
            .write(true)
            .open(&cp_path)
            .map_err(|e| format!("打开检查点暂存文件失败:{e}"))?;
        cp_file
            .seek(SeekFrom::Start(cp_offset))
            .map_err(|e| format!("定位检查点暂存文件失败:{e}"))?;
        let mut cp_writer = BufWriter::with_capacity(256 * 1024, cp_file);
        let mut finished = false;
        let mut interrupted = None;
        while !finished && interrupted.is_none() {
            let tx = stage.transaction().map_err(|e| e.to_string())?;
            {
                let mut snapshots = tx
                    .appender(CYQ_CHEN_SNAPSHOT_TABLE)
                    .map_err(|e| e.to_string())?;
                let mut bins = tx.appender(CYQ_CHEN_BIN_TABLE).map_err(|e| e.to_string())?;
                let mut done = tx
                    .appender("cyq_chen_maintenance_done")
                    .map_err(|e| e.to_string())?;
                let mut cp_codes_appender = tx
                    .appender("cyq_chen_maintenance_cp_codes")
                    .map_err(|e| e.to_string())?;
                let mut stocks = 0;
                let mut bin_rows = 0;
                let mut checkpoint_bytes = 0;
                let mut checkpoints = Vec::new();
                for _ in 0..512 * budget.queue_scale {
                    let batch = match rx.recv() {
                        #[cfg(test)]
                        Ok(CyqChenWriteMessage::Batch(batch)) => {
                            prepare_cyq_chen_batch_rows(batch, config)?
                        }
                        Ok(CyqChenWriteMessage::PreparedBatch(batch)) => batch,
                        Ok(CyqChenWriteMessage::Finish) => {
                            finished = true;
                            break;
                        }
                        Ok(CyqChenWriteMessage::Abort(reason)) => {
                            interrupted = Some(reason);
                            break;
                        }
                        Err(_) => {
                            interrupted = Some("计算通道提前关闭，未收到全部成功标记".into());
                            break;
                        }
                    };
                    if !batch.errors.is_empty() {
                        return Err("维护批次包含未完成的个股错误".into());
                    }
                    for code in &batch.completed_ts_codes {
                        done.append_row(params![code, batch.replace_ts_codes.contains(code)])
                            .map_err(|e| format!("保存维护股票进度失败:{e}"))?;
                    }
                    stocks += batch.completed_ts_codes.len();
                    bin_rows += batch.bin_rows;
                    checkpoint_bytes += batch
                        .checkpoints
                        .iter()
                        .map(|row| row.2.len() + row.3.as_ref().map_or(0, String::len))
                        .sum::<usize>();
                    append_prepared_cyq_chen_batch_rows(
                        &tx,
                        &mut snapshots,
                        Some(&mut bins),
                        batch,
                        &mut checkpoints,
                    )?;
                    if stocks >= 256 || bin_rows >= 500_000 || checkpoint_bytes >= 16 * 1024 * 1024
                    {
                        break;
                    }
                }
                for (ts_code, trade_date, bins_json, feature_state) in checkpoints {
                    cp_codes_appender
                        .append_row(params![&ts_code])
                        .map_err(|e| format!("保存检查点索引失败:{e}"))?;
                    cp_offset = cp_offset
                        .checked_add(write_cp_str(&mut cp_writer, &ts_code)?)
                        .and_then(|v| {
                            v.checked_add(write_cp_str(&mut cp_writer, &trade_date).ok()?)
                        })
                        .and_then(|v| v.checked_add(write_cp_str(&mut cp_writer, &bins_json).ok()?))
                        .ok_or_else(|| "检查点暂存文件偏移溢出".to_string())?;
                    match feature_state {
                        Some(state) => {
                            cp_offset = cp_offset
                                .checked_add(write_cp_str(&mut cp_writer, &state)?)
                                .ok_or_else(|| "检查点暂存文件偏移溢出".to_string())?;
                        }
                        None => {
                            cp_writer
                                .write_all(&u32::MAX.to_le_bytes())
                                .map_err(|e| format!("写入空特征标记失败:{e}"))?;
                            cp_offset = cp_offset
                                .checked_add(4)
                                .ok_or_else(|| "检查点暂存文件偏移溢出".to_string())?;
                        }
                    }
                }
                cp_writer
                    .flush()
                    .map_err(|e| format!("刷新检查点暂存文件失败:{e}"))?;
                cp_codes_appender.flush().map_err(|e| e.to_string())?;
                done.flush().map_err(|e| e.to_string())?;
                snapshots.flush().map_err(|e| e.to_string())?;
                bins.flush().map_err(|e| e.to_string())?;
            }
            tx.execute(
                "UPDATE cyq_chen_maintenance_cp_state SET byte_offset = ?",
                params![cp_offset as i64],
            )
            .map_err(|e| format!("保存检查点暂存偏移失败:{e}"))?;
            // Abort/断连也提交已成功收到的完整股票，正式结果仍完全不动。
            tx.commit().map_err(|e| format!("提交维护进度失败:{e}"))?;
        }
        drop(cp_writer);
        if let Some(reason) = interrupted {
            return Err(format!("新筹码维护计算中断:{reason}"));
        }
        let (done, total): (i64, i64) = stage.query_row(
            "SELECT (SELECT count(*) FROM cyq_chen_maintenance_done), total FROM cyq_chen_maintenance_input",
            [], |row| Ok((row.get(0)?, row.get(1)?)),
        ).map_err(|e| e.to_string())?;
        if done != total {
            return Err(format!("维护股票未全部完成: {done}/{total}，拒绝发布"));
        }
        stage
            .execute_batch("CHECKPOINT")
            .map_err(|e| format!("落盘维护结果失败:{e}"))?;
        if std::env::var_os("LIANGHUA_CYQ_VERIFY_WRITE").is_some() {
            if let Err(error) =
                crate::data::read_with_retry("回读完整筹码维护结果", || {
                    super::store::verify_cyq_chen_db(stage_path, None)
                })
            {
                stage.execute_batch("INSERT OR IGNORE INTO cyq_chen_maintenance_unverified SELECT ts_code FROM cyq_chen_maintenance_done")
                    .map_err(|mark_error| format!("{error}；标记维护恢复范围失败:{mark_error}"))?;
                return Err(error);
            }
        }
        drop(stage);
        Ok(cp_offset)
    })();
    result.map_err(|error| {
        format!(
            "{error}；正式结果未发布，已提交进度保留在 {}，相同输入重试可自动续算",
            stage_path.display()
        )
    })
}

pub(super) fn publish_cyq_chen_maintenance_stage(
    mut conn: Connection,
    stage_path: &Path,
    cp_offset: u64,
    config: ChenChipConfig,
    start_date: &str,
    end_date: &str,
    strategy_hash: String,
    strategy_text: Option<&str>,
    repair_ts_codes: Option<&[String]>,
) -> Result<(usize, usize), String> {
    let cp_path = path_with_suffix(stage_path, ".cp");
    let result = (|| -> Result<(usize, usize), String> {
        // 暂存库只读挂载，发布事务只写正式库，避免跨库写事务。
        conn.execute_batch(&format!(
            "ATTACH '{}' AS cyq_maintenance_stage (READ_ONLY)",
            stage_path.to_string_lossy().replace('\'', "''")
        ))
        .map_err(|e| format!("挂载维护进度失败:{e}"))?;
        let tx = conn.transaction().map_err(|e| e.to_string())?;
        let snapshot_rows: i64 = tx
            .query_row(
                "SELECT count(*) FROM cyq_maintenance_stage.cyq_chen_snapshot",
                [],
                |row| row.get(0),
            )
            .map_err(|e| e.to_string())?;
        let bin_rows: i64 = tx
            .query_row(
                "SELECT count(*) FROM cyq_maintenance_stage.cyq_chen_bin",
                [],
                |row| row.get(0),
            )
            .map_err(|e| e.to_string())?;
        let existing_bin_rows: i64 = tx
            .query_row("SELECT count(*) FROM cyq_chen_bin", [], |row| row.get(0))
            .unwrap_or(0);
        let has_replace_history: bool = if repair_ts_codes.is_none() {
            tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM cyq_maintenance_stage.cyq_chen_maintenance_done WHERE replace_history LIMIT 1)",
                [],
                |row| row.get(0),
            )
            .map_err(|e| e.to_string())?
        } else {
            false
        };
        for table in [
            "cyq_chen_checkpoint",
            CYQ_CHEN_BIN_TABLE,
            CYQ_CHEN_SNAPSHOT_TABLE,
        ] {
            if table == CYQ_CHEN_BIN_TABLE && bin_rows == 0 && existing_bin_rows == 0 {
                continue;
            }
            if let Some(codes) = repair_ts_codes {
                for code in codes {
                    tx.execute(
                        &format!("DELETE FROM {table} WHERE ts_code = ? AND adj_type = ?"),
                        params![code, DEFAULT_ADJ_TYPE],
                    )
                    .map_err(|e| e.to_string())?;
                }
            } else if table == "cyq_chen_checkpoint" {
                tx.execute(
                    "DELETE FROM cyq_chen_checkpoint WHERE adj_type = ? AND ts_code IN (SELECT DISTINCT ts_code FROM cyq_maintenance_stage.cyq_chen_maintenance_cp_codes)",
                    [DEFAULT_ADJ_TYPE],
                )
                .map_err(|e| e.to_string())?;
            } else if has_replace_history {
                tx.execute(&format!("DELETE FROM {table} WHERE adj_type = ? AND (trade_date BETWEEN ? AND ? OR ts_code IN (SELECT ts_code FROM cyq_maintenance_stage.cyq_chen_maintenance_done WHERE replace_history))"), params![DEFAULT_ADJ_TYPE, start_date, end_date]).map_err(|e| e.to_string())?;
            } else {
                tx.execute(
                    &format!(
                        "DELETE FROM {table} WHERE adj_type = ? AND trade_date BETWEEN ? AND ?"
                    ),
                    params![DEFAULT_ADJ_TYPE, start_date, end_date],
                )
                .map_err(|e| e.to_string())?;
            }
            if table == CYQ_CHEN_BIN_TABLE && bin_rows == 0 {
                continue;
            }
            if table == "cyq_chen_checkpoint" {
                if cp_offset > 0 {
                    let mut valid_codes = HashSet::new();
                    {
                        let mut stmt = tx
                            .prepare(
                                "SELECT DISTINCT ts_code FROM cyq_maintenance_stage.cyq_chen_maintenance_cp_codes",
                            )
                            .map_err(|e| e.to_string())?;
                        let rows = stmt
                            .query_map([], |row| row.get::<_, String>(0))
                            .map_err(|e| e.to_string())?;
                        for row in rows {
                            valid_codes.insert(row.map_err(|e| e.to_string())?);
                        }
                    }
                    let cp_file = File::open(&cp_path)
                        .map_err(|e| format!("发布阶段打开检查点暂存文件失败:{e}"))?;
                    let mut reader = BufReader::with_capacity(256 * 1024, cp_file);
                    let mut appender = tx
                        .appender("cyq_chen_checkpoint")
                        .map_err(|e| format!("创建检查点发布写入器失败:{e}"))?;
                    let mut pos: u64 = 0;
                    while pos < cp_offset {
                        let code_len = read_cp_u32(&mut reader)? as usize;
                        let ts_code = read_cp_bytes(&mut reader, code_len)?;
                        let date_len = read_cp_u32(&mut reader)? as usize;
                        let trade_date = read_cp_bytes(&mut reader, date_len)?;
                        let bins_len = read_cp_u32(&mut reader)? as usize;
                        let bins_json = read_cp_bytes(&mut reader, bins_len)?;
                        let feat_len = read_cp_u32(&mut reader)?;
                        let (feature_state, feat_bytes) = if feat_len == u32::MAX {
                            (None, 0u64)
                        } else {
                            let len = feat_len as usize;
                            (Some(read_cp_bytes(&mut reader, len)?), len as u64)
                        };
                        pos +=
                            16 + code_len as u64 + date_len as u64 + bins_len as u64 + feat_bytes;
                        if valid_codes.remove(&ts_code) {
                            appender
                                .append_row(params![
                                    ts_code,
                                    DEFAULT_ADJ_TYPE,
                                    trade_date,
                                    bins_json,
                                    feature_state
                                ])
                                .map_err(|e| format!("发布检查点写入失败:{e}"))?;
                        }
                    }
                    appender
                        .flush()
                        .map_err(|e| format!("刷新检查点发布写入器失败:{e}"))?;
                }
                continue;
            }
            tx.execute_batch(&format!(
                "INSERT INTO {table} BY NAME SELECT * FROM cyq_maintenance_stage.{table}"
            ))
            .map_err(|e| format!("发布维护结果失败, {table}: {e}"))?;
        }
        write_cyq_chen_meta(&tx, config, &strategy_hash, strategy_text)?;
        tx.commit().map_err(|e| format!("提交维护结果失败:{e}"))?;
        Ok((snapshot_rows as usize, bin_rows as usize))
    })();
    // try_clone 的主连接仍可能存活；先解除实例上的挂载，再清理暂存文件。
    let _ = conn.execute_batch("DETACH DATABASE IF EXISTS cyq_maintenance_stage");
    drop(conn);
    match result {
        Ok(rows) => {
            // 发布成功后的清理不应把已成功的任务报成失败。
            if let Err(error) = remove_cyq_chen_db_artifacts(stage_path) {
                eprintln!("清理已发布维护进度失败:{error}");
            }
            Ok(rows)
        }
        Err(error) => Err(format!(
            "{error}；正式结果未发布，已提交进度保留在 {}，相同输入重试可自动续算",
            stage_path.display()
        )),
    }
}

pub(super) fn write_cyq_chen_maintenance_batches_from_channel(
    conn: Connection,
    stage_path: &Path,
    rx: Receiver<CyqChenWriteMessage>,
    config: ChenChipConfig,
    start_date: &str,
    end_date: &str,
    strategy_hash: String,
    repair_ts_codes: Option<&[String]>,
) -> Result<(usize, usize), String> {
    let cp_offset = stage_cyq_chen_maintenance_batches_from_channel(stage_path, rx, config)?;
    let strategy_text = stage_path
        .parent()
        .and_then(|dir| std::fs::read_to_string(dir.join("chip_change_rule.toml")).ok());
    publish_cyq_chen_maintenance_stage(
        conn,
        stage_path,
        cp_offset,
        config,
        start_date,
        end_date,
        strategy_hash,
        strategy_text.as_deref(),
        repair_ts_codes,
    )
}
