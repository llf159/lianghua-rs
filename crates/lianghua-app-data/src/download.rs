use std::{
    collections::HashMap,
    fs,
    path::Path,
    sync::mpsc::{SyncSender, sync_channel},
    thread,
};

use chrono::{Datelike, FixedOffset, Local, NaiveDateTime, Timelike, Utc, Weekday};
use duckdb::{Connection, params};
use rayon::prelude::*;
use serde::{Deserialize, Serialize};

use crate::data::{
    DataReader, IndsData,
    concept_performance_data::{rebuild_concept_performance_all, rebuild_most_related_concept_csv},
    concept_performance_db_path,
    cyq_chen_data::{
        maintain_cyq_chen_incremental_if_db_exists, query_cyq_chen_strategy_maintenance_status,
        repair_cyq_chen_stocks_if_db_exists,
    },
    cyq_data::{maintain_cyq_incremental_if_db_exists, repair_cyq_stocks_if_db_exists},
    download_data::{
        append_stock_data_indicator_stage_rows_with_appender,
        create_stock_data_indicator_stage_appender_for_columns, drop_stock_data_columns,
        ensure_indicator_columns, flush_stock_data_indicator_stage_table,
        list_stock_data_indicator_columns, reset_stock_data_indicator_stage_table,
    },
    download_state::{
        ensure_stock_data_ready_for_derived, load_missing_stock_codes, load_pending_stock_repairs,
        open_source_db_readonly,
    },
    dragon_tiger_db_path,
    five_day_intraday_data::query_five_day_intraday_db_summary,
    ind_toml_path, load_stock_list, load_ths_concepts_list,
    load_trade_date_list, source_db_path, stock_list_path, ths_concepts_path, trade_calendar_path,
};

use lianghua_app_shared::normalize_trade_date;
use lianghua_download::download::{
    AdjType, DownloadSummary,
    dragon_tiger::{
        DragonTigerDownloadConfig, download_dragon_tiger as core_download_dragon_tiger,
    },
    five_day_intraday::{
        FiveDayIntradayDownloadConfig, FiveDaySourceStatus,
        download_five_day_intraday as core_download_five_day_intraday,
        latest_five_day_source_statuses as core_latest_five_day_source_statuses,
    },
    ind_calc::{cache_ind_build, calc_inds_with_cache},
    runner::{
        DownloadProgress, DownloadProgressCallback, DownloadRuntimeConfig,
        ThsConceptDownloadConfig, download_after_basic_data as core_run_download_with_progress,
        download_indices_after_basic_data as core_run_index_download_with_progress,
        download_ths_concepts as core_download_ths_concepts, init_stock_basic_data,
        repair_selected_stock_history as core_run_selected_stock_download_with_progress,
    },
};

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DataDownloadDbRange {
    pub file_name: String,
    pub table_name: String,
    pub exists: bool,
    pub min_trade_date: Option<String>,
    pub max_trade_date: Option<String>,
    pub distinct_trade_dates: u64,
    pub row_count: u64,
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DataDownloadFileStatus {
    pub file_name: String,
    pub exists: bool,
    pub row_count: u64,
    pub min_trade_date: Option<String>,
    pub max_trade_date: Option<String>,
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DragonTigerDbStatus {
    pub file_name: String,
    pub exists: bool,
    pub min_trade_date: Option<String>,
    pub max_trade_date: Option<String>,
    pub synced_trade_dates: u64,
    pub top_list_rows: u64,
    pub top_inst_rows: u64,
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CompanyDbStatus {
    pub file_name: String,
    pub exists: bool,
    pub completed_windows: u64,
    pub synced_stocks: u64,
    pub sync_start_date: Option<String>,
    pub sync_end_date: Option<String>,
    pub last_synced_at: Option<String>,
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct FiveDayIntradayDbStatus {
    pub file_name: String,
    pub exists: bool,
    pub stock_count: u64,
    pub bar_count: u64,
    pub min_trade_date: Option<String>,
    pub max_trade_date: Option<String>,
    pub last_synced_at: Option<String>,
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DataDownloadStatus {
    pub source_path: String,
    pub source_db: DataDownloadDbRange,
    pub concept_performance_db: DataDownloadDbRange,
    pub dragon_tiger_db: DragonTigerDbStatus,
    pub five_day_intraday_db: FiveDayIntradayDbStatus,
    pub fundamentals_db: CompanyDbStatus,
    pub shareholder_counts_db: CompanyDbStatus,
    pub stock_list: DataDownloadFileStatus,
    pub trade_calendar: DataDownloadFileStatus,
    pub ths_concepts: DataDownloadFileStatus,
    pub missing_stock_repair: DataDownloadMissingStockRepairStatus,
    pub pending_derived_rebuilds: Vec<crate::data::download_state::PendingDerivedRebuild>,
    pub ranking_results_invalidated: bool,
    pub similarity_results_invalidated: bool,
    pub cyq_chen_maintenance: DataDownloadCyqChenMaintenanceStatus,
    pub daily_target_trade_date: Option<String>,
    pub planned_action: String,
    pub planned_action_label: String,
    pub planned_action_detail: String,
}

fn resolve_daily_target_trade_date(
    trade_dates: &[String],
    today: &str,
    current_hhmm: u32,
) -> Option<String> {
    let today_is_trade_date = trade_dates.iter().any(|trade_date| trade_date == today);
    if today_is_trade_date && current_hhmm >= 1600 {
        return Some(today.to_string());
    }

    trade_dates
        .iter()
        .rev()
        .find(|trade_date| trade_date.as_str() < today)
        .cloned()
}

#[derive(Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DataDownloadRunInput {
    pub source_path: String,
    pub token: String,
    pub start_date: String,
    pub end_date: String,
    pub threads: usize,
    pub retry_times: usize,
    pub limit_calls_per_min: usize,
    pub include_turnover: bool,
    pub allow_stale_stock_list: bool,
    pub allow_cyq_chen_strategy_rebuild: bool,
    pub chip_model: Option<String>,
}

#[derive(Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MissingStockRepairRunInput {
    pub source_path: String,
    pub token: String,
    pub threads: usize,
    pub retry_times: usize,
    pub limit_calls_per_min: usize,
    pub include_turnover: bool,
}

#[derive(Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DragonTigerDownloadRunInput {
    pub source_path: String,
    pub token: String,
    pub start_date: String,
    pub end_date: String,
    pub retry_times: usize,
    pub limit_calls_per_min: usize,
}

#[derive(Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FiveDayIntradayDownloadRunInput {
    pub source_path: String,
    pub workers_per_source: Option<usize>,
    pub include_tonghuashun: Option<bool>,
}

pub struct PreparedFiveDayIntradayDownloadRun {
    pub config: FiveDayIntradayDownloadConfig,
    pub action: String,
    pub action_label: String,
}

#[derive(Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CompanyDownloadRunInput {
    pub source_path: String,
    pub token: String,
    pub start_date: String,
    pub end_date: String,
    pub threads: usize,
    pub retry_times: usize,
    pub limit_calls_per_min: usize,
    pub refresh_quarters: Option<usize>,
}

pub struct PreparedCompanyDownloadRun {
    pub config: lianghua_download::download::company::CompanyDownloadConfig,
    pub action: String,
    pub action_label: String,
}

#[derive(Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ThsConceptDownloadRunInput {
    pub source_path: String,
    pub retry_enabled: bool,
    pub retry_times: usize,
    pub retry_interval_secs: u64,
    pub concurrent_enabled: bool,
    pub worker_threads: usize,
}

#[derive(Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConceptPerformanceRepairRunInput {
    pub source_path: String,
}

#[derive(Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConceptMostRelatedRepairRunInput {
    pub source_path: String,
}

#[derive(Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StockDataIndicatorColumnsDeleteRunInput {
    pub source_path: String,
}

#[derive(Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StockDataIndicatorColumnsRebuildRunInput {
    pub source_path: String,
}

#[derive(Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PanelIndicatorsRebuildRunInput {
    pub source_path: String,
}

#[derive(Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FiveDayIndicatorsRebuildRunInput {
    pub source_path: String,
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DataDownloadSummary {
    pub success_count: u64,
    pub failed_count: u64,
    pub saved_rows: u64,
    pub concept_performance_rows: u64,
    pub failed_items: Vec<String>,
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DataDownloadRunResult {
    pub action: String,
    pub action_label: String,
    pub elapsed_ms: u64,
    pub summary: DataDownloadSummary,
    pub completion_details: Vec<String>,
    pub status: DataDownloadStatus,
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DataDownloadMissingStockRepairStatus {
    pub ready: bool,
    pub missing_count: u64,
    pub missing_samples: Vec<String>,
    pub suggested_start_date: Option<String>,
    pub suggested_end_date: Option<String>,
    pub detail: String,
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DataDownloadCyqChenMaintenanceStatus {
    pub db_exists: bool,
    pub has_data: bool,
    pub strategy_changed: bool,
    pub change_label: Option<String>,
    pub detail: String,
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct IndicatorManageItem {
    pub scope: crate::data::IndicatorScope,
    pub index: usize,
    pub name: String,
    pub expr: String,
    pub prec: usize,
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct IndicatorDbColumnInfo {
    pub name: String,
    pub column_type: String,
    pub is_base: bool,
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct IndicatorDbDiffItem {
    pub name: String,
    pub scope: crate::data::IndicatorScope,
    pub in_toml: bool,
    pub in_db: bool,
    pub db_storage: String,
    pub status: String,
    pub detail: String,
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct IndicatorDbCompare {
    pub db_exists: bool,
    pub db_path: String,
    pub stock_data_table_exists: bool,
    pub stock_data_columns: Vec<IndicatorDbColumnInfo>,
    pub panel_table_exists: bool,
    pub panel_signature_matches: Option<bool>,
    pub panel_dirty_from: Option<String>,
    pub panel_session_count: usize,
    pub panel_min_trade_date: Option<String>,
    pub panel_max_trade_date: Option<String>,
    pub has_diff: bool,
    pub synced_count: usize,
    pub missing_in_db_count: usize,
    pub extra_in_db_count: usize,
    pub changed_count: usize,
    pub summary: String,
    pub error: Option<String>,
    pub items: Vec<IndicatorDbDiffItem>,
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct IndicatorManagePageData {
    pub exists: bool,
    pub file_path: String,
    pub items: Vec<IndicatorManageItem>,
    pub db_compare: IndicatorDbCompare,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct IndicatorManageDraft {
    #[serde(default)]
    pub scope: crate::data::IndicatorScope,
    pub name: String,
    pub expr: String,
    pub prec: usize,
}

#[derive(Serialize)]
struct IndicatorManageFile {
    version: u32,
    ind: Vec<IndicatorManageFileItem>,
}

#[derive(Serialize)]
struct IndicatorManageFileItem {
    scope: crate::data::IndicatorScope,
    name: String,
    expr: String,
    prec: usize,
}

#[derive(Clone)]
pub struct PreparedDataDownloadRun {
    pub source_path: String,
    pub token: String,
    pub start_date: String,
    pub end_date: String,
    pub threads: usize,
    pub retry_times: usize,
    pub limit_calls_per_min: usize,
    pub include_turnover: bool,
    pub allow_stale_stock_list: bool,
    pub allow_cyq_chen_strategy_rebuild: bool,
    pub chip_model: String,
    pub action: String,
    pub action_label: String,
}

#[derive(Clone)]
pub struct PreparedMissingStockRepairRun {
    pub source_path: String,
    pub token: String,
    pub start_date: String,
    pub end_date: String,
    pub threads: usize,
    pub retry_times: usize,
    pub limit_calls_per_min: usize,
    pub include_turnover: bool,
    pub action: String,
    pub action_label: String,
    pub missing_ts_codes: Vec<String>,
}

#[derive(Clone)]
pub struct PreparedDragonTigerDownloadRun {
    pub source_path: String,
    pub token: String,
    pub start_date: String,
    pub end_date: String,
    pub retry_times: usize,
    pub limit_calls_per_min: usize,
    pub action: String,
    pub action_label: String,
}

#[derive(Clone)]
pub struct PreparedThsConceptDownloadRun {
    pub source_path: String,
    pub retry_enabled: bool,
    pub retry_times: usize,
    pub retry_interval_secs: u64,
    pub concurrent_enabled: bool,
    pub worker_threads: usize,
    pub action: String,
    pub action_label: String,
}

#[derive(Clone)]
pub struct PreparedConceptPerformanceRepairRun {
    pub source_path: String,
    pub action: String,
    pub action_label: String,
}

#[derive(Clone)]
pub struct PreparedConceptMostRelatedRepairRun {
    pub source_path: String,
    pub action: String,
    pub action_label: String,
}

#[derive(Clone)]
pub struct PreparedStockDataIndicatorColumnsDeleteRun {
    pub source_path: String,
    pub action: String,
    pub action_label: String,
}

#[derive(Clone)]
pub struct PreparedStockDataIndicatorColumnsRebuildRun {
    pub source_path: String,
    pub action: String,
    pub action_label: String,
}

#[derive(Clone)]
pub struct PreparedPanelIndicatorsRebuildRun {
    pub source_path: String,
    pub action: String,
    pub action_label: String,
}

#[derive(Clone)]
pub struct PreparedFiveDayIndicatorsRebuildRun {
    pub source_path: String,
    pub action: String,
    pub action_label: String,
}

fn normalize_download_date(raw: &str, field_name: &str) -> Result<String, String> {
    normalize_trade_date(raw)
        .ok_or_else(|| format!("{field_name} 格式无效，应为 YYYYMMDD 或 YYYY-MM-DD"))
}

fn normalize_download_end_date(raw: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    if trimmed.eq_ignore_ascii_case("today") {
        return Ok("today".to_string());
    }

    normalize_download_date(trimmed, "结束日期")
}

#[derive(Clone)]
struct StockDataIndicatorWorkItem {
    ts_code: String,
    adj_type: String,
    start_date: String,
    end_date: String,
    row_count: u64,
}

struct StockDataIndicatorRebuildBatch {
    _memory_permit: std::sync::Arc<lianghua_model::resource::BytePermit>,
    ts_code: String,
    adj_type: AdjType,
    adj_type_label: String,
    row_count: u64,
    trade_dates: Vec<String>,
    indicators: HashMap<String, Vec<Option<f64>>>,
}

enum StockDataIndicatorRebuildMessage {
    Batch(StockDataIndicatorRebuildBatch),
    Abort(String),
    Done,
}

#[derive(Clone, Copy)]
enum DataDownloadNestedProgressScope {
    Stock,
    Index,
}

fn normalize_nested_data_download_progress(
    scope: DataDownloadNestedProgressScope,
    mut progress: DownloadProgress,
) -> DownloadProgress {
    match scope {
        DataDownloadNestedProgressScope::Stock => match progress.phase.as_str() {
            "rebuild_concept_performance" => {
                progress.phase = "rebuild_incremental_concept_performance".to_string();
            }
            "done" => {
                progress.phase = "stock_download_done".to_string();
                progress.finished = 1;
                progress.total = 1;
                progress.current_label = Some("股票行情".to_string());
                progress.message = "股票行情下载阶段完成，准备下载指数行情。".to_string();
            }
            _ => {}
        },
        DataDownloadNestedProgressScope::Index => match progress.phase.as_str() {
            "prepare_trade_calendar" | "prepare_index_list" => {
                progress.phase = "prepare_index_download".to_string();
                progress.current_label.get_or_insert("指数行情".to_string());
            }
            "write_db" => {
                progress.phase = "write_index_db".to_string();
            }
            "done" => {
                progress.phase = "index_download_done".to_string();
                progress.finished = 1;
                progress.total = 1;
                progress.current_label = Some("指数行情".to_string());
                progress.message = "指数行情下载阶段完成。".to_string();
            }
            _ => {}
        },
    }

    progress
}

fn emit_nested_data_download_progress(
    progress_cb: Option<&DownloadProgressCallback<'_>>,
    scope: DataDownloadNestedProgressScope,
    progress: DownloadProgress,
) {
    if let Some(cb) = progress_cb {
        cb(normalize_nested_data_download_progress(scope, progress));
    }
}

fn emit_chip_maintenance_progress(
    progress_cb: Option<&DownloadProgressCallback<'_>>,
    phase: &str,
    mut progress: DownloadProgress,
) {
    if let Some(cb) = progress_cb {
        progress.phase = phase.to_string();
        cb(progress);
    }
}

fn with_transaction<T, F>(conn: &Connection, action: F) -> Result<T, String>
where
    F: FnOnce(&Connection) -> Result<T, String>,
{
    lianghua_model::task::checkpoint()?;
    conn.execute_batch("BEGIN TRANSACTION")
        .map_err(|e| format!("开启事务失败: {e}"))?;

    match action(conn).and_then(|value| lianghua_model::task::checkpoint().map(|_| value)) {
        Ok(value) => match conn.execute_batch("COMMIT") {
            Ok(()) => Ok(value),
            Err(commit_error) => match conn.execute_batch("ROLLBACK") {
                Ok(()) => Err(format!("提交事务失败，已回滚: {commit_error}")),
                Err(rollback_error) => Err(format!(
                    "提交事务失败且回滚失败: commit={commit_error}; rollback={rollback_error}"
                )),
            },
        },
        Err(action_error) => match conn.execute_batch("ROLLBACK") {
            Ok(()) => Err(format!("{action_error}；本步骤数据库事务已回滚")),
            Err(rollback_error) => Err(format!(
                "{action_error}；本步骤数据库事务回滚失败: {rollback_error}"
            )),
        },
    }
}

fn open_source_db_conn(source_path: &str) -> Result<Connection, String> {
    let db_path = source_db_path(source_path);
    let db_path_str = db_path
        .to_str()
        .ok_or_else(|| "source_db路径不是有效UTF-8".to_string())?;
    Connection::open(db_path_str).map_err(|e| format!("数据库连接错误:{e}"))
}

fn list_stock_data_indicator_work_items(
    conn: &Connection,
) -> Result<Vec<StockDataIndicatorWorkItem>, String> {
    let mut stmt = conn
        .prepare(
            r#"
            SELECT ts_code, adj_type, MIN(trade_date), MAX(trade_date), COUNT(*)
            FROM stock_data
            GROUP BY ts_code, adj_type
            ORDER BY adj_type ASC, ts_code ASC
            "#,
        )
        .map_err(|e| format!("预编译指标补算分组SQL失败:{e}"))?;
    let mut rows = stmt
        .query([])
        .map_err(|e| format!("查询指标补算分组失败:{e}"))?;
    let mut items = Vec::new();

    while let Some(row) = rows
        .next()
        .map_err(|e| format!("读取指标补算分组失败:{e}"))?
    {
        let ts_code: String = row.get(0).map_err(|e| format!("读取ts_code失败:{e}"))?;
        let adj_type: String = row.get(1).map_err(|e| format!("读取adj_type失败:{e}"))?;
        let start_date: String = row
            .get(2)
            .map_err(|e| format!("读取最早trade_date失败:{e}"))?;
        let end_date: String = row
            .get(3)
            .map_err(|e| format!("读取最晚trade_date失败:{e}"))?;
        let row_count: i64 = row.get(4).map_err(|e| format!("读取行情数量失败:{e}"))?;
        items.push(StockDataIndicatorWorkItem {
            ts_code,
            adj_type,
            start_date,
            end_date,
            row_count: row_count.max(0) as u64,
        });
    }

    Ok(items)
}

fn compute_stock_data_indicator_rebuild_batch(
    sender: &SyncSender<StockDataIndicatorRebuildMessage>,
    queue_memory: &std::sync::Arc<lianghua_model::resource::ByteBudget>,
    source_path: &str,
    conn: Connection,
    inds_cache: &[lianghua_download::download::ind_calc::IndsCache],
    work_group: &[StockDataIndicatorWorkItem],
) -> Result<(), String> {
    let reader = DataReader::new_with_optional_tor_r(
        source_path,
        Some(conn),
        inds_cache
            .iter()
            .any(|ind| ind.input_identifiers.contains("TOR_R")),
    )?;

    for item in work_group {
        lianghua_model::task::checkpoint()?;
        let row_data = reader.load_one(
            item.ts_code.as_str(),
            item.adj_type.as_str(),
            item.start_date.as_str(),
            item.end_date.as_str(),
        )?;
        if row_data.trade_dates.is_empty() {
            continue;
        }
        if row_data.trade_dates.len() as u64 != item.row_count {
            return Err(format!(
                "指标补算读取行数变化: {} / {}, {} != {}",
                item.ts_code,
                item.adj_type,
                row_data.trade_dates.len(),
                item.row_count
            ));
        }

        let trade_dates = row_data.trade_dates.clone();
        let indicators = calc_inds_with_cache(inds_cache, row_data)?;
        let adj_type = (|raw: &str| -> Result<AdjType, String> {
            match raw.trim().to_ascii_lowercase().as_str() {
                "qfq" => Ok(AdjType::Qfq),
                "hfq" => Ok(AdjType::Hfq),
                "raw" => Ok(AdjType::Raw),
                "ind" => Ok(AdjType::Ind),
                _ => Err(format!("不支持的adj_type: {raw}")),
            }
        })(item.adj_type.as_str())?;

        sender
            .send(StockDataIndicatorRebuildMessage::Batch(
                StockDataIndicatorRebuildBatch {
                    _memory_permit: queue_memory.acquire(
                        (trade_dates
                            .iter()
                            .map(|d| d.capacity() + std::mem::size_of::<String>())
                            .sum::<usize>()
                            + indicators
                                .iter()
                                .map(|(name, values)| {
                                    name.capacity()
                                        + values.capacity() * std::mem::size_of::<Option<f64>>()
                                })
                                .sum::<usize>()) as u64,
                    )?,
                    ts_code: item.ts_code.clone(),
                    adj_type,
                    adj_type_label: item.adj_type.clone(),
                    row_count: item.row_count,
                    trade_dates,
                    indicators,
                },
            ))
            .map_err(|e| {
                format!(
                    "发送指标补算批次失败:{} / {}: {e}",
                    item.ts_code, item.adj_type
                )
            })?;
    }

    Ok(())
}

fn query_trade_date_range(
    db_path: &Path,
    file_name: &str,
    table_name: &str,
) -> Result<DataDownloadDbRange, String> {
    if !db_path.exists() {
        return Ok(DataDownloadDbRange {
            file_name: file_name.to_string(),
            table_name: table_name.to_string(),
            exists: false,
            min_trade_date: None,
            max_trade_date: None,
            distinct_trade_dates: 0,
            row_count: 0,
        });
    }

    let db_path_str = db_path
        .to_str()
        .ok_or_else(|| format!("{file_name} 路径不是有效 UTF-8"))?;
    let conn = crate::data::open_db_readonly(db_path_str)
        .map_err(|e| format!("打开 {file_name} 失败: {e}"))?;
    let table_exists = conn
        .query_row(
            "SELECT COUNT(*) FROM information_schema.tables WHERE table_name = ?",
            [table_name],
            |row| row.get::<_, i64>(0),
        )
        .map_err(|e| format!("检查 {file_name} 表结构失败: {e}"))?;
    if table_exists <= 0 {
        return Ok(DataDownloadDbRange {
            file_name: file_name.to_string(),
            table_name: table_name.to_string(),
            exists: true,
            min_trade_date: None,
            max_trade_date: None,
            distinct_trade_dates: 0,
            row_count: 0,
        });
    }

    let sql = format!(
        "SELECT MIN(trade_date), MAX(trade_date), COUNT(DISTINCT trade_date), COUNT(*) FROM {table_name}"
    );
    let mut stmt = conn
        .prepare(&sql)
        .map_err(|e| format!("查询 {file_name} 日期范围失败: {e}"))?;
    let mut rows = stmt
        .query([])
        .map_err(|e| format!("读取 {file_name} 日期范围失败: {e}"))?;

    if let Some(row) = rows
        .next()
        .map_err(|e| format!("读取 {file_name} 日期范围行失败: {e}"))?
    {
        let min_trade_date: Option<String> = row
            .get(0)
            .map_err(|e| format!("读取 {file_name} 最小日期失败: {e}"))?;
        let max_trade_date: Option<String> = row
            .get(1)
            .map_err(|e| format!("读取 {file_name} 最大日期失败: {e}"))?;
        let distinct_trade_dates_i64: i64 = row
            .get(2)
            .map_err(|e| format!("读取 {file_name} 交易日数量失败: {e}"))?;
        let row_count_i64: i64 = row
            .get(3)
            .map_err(|e| format!("读取 {file_name} 行数失败: {e}"))?;
        return Ok(DataDownloadDbRange {
            file_name: file_name.to_string(),
            table_name: table_name.to_string(),
            exists: true,
            min_trade_date,
            max_trade_date,
            distinct_trade_dates: distinct_trade_dates_i64.max(0) as u64,
            row_count: row_count_i64.max(0) as u64,
        });
    }

    Ok(DataDownloadDbRange {
        file_name: file_name.to_string(),
        table_name: table_name.to_string(),
        exists: true,
        min_trade_date: None,
        max_trade_date: None,
        distinct_trade_dates: 0,
        row_count: 0,
    })
}

fn query_stock_data_adj_type_range(
    source_path: &str,
    adj_type: &str,
) -> Result<DataDownloadDbRange, String> {
    let db_path = source_db_path(source_path);
    if !db_path.exists() {
        return Ok(DataDownloadDbRange {
            file_name: "stock_data.db".to_string(),
            table_name: "stock_data".to_string(),
            exists: false,
            min_trade_date: None,
            max_trade_date: None,
            distinct_trade_dates: 0,
            row_count: 0,
        });
    }

    let db_path_str = db_path
        .to_str()
        .ok_or_else(|| "stock_data.db 路径不是有效 UTF-8".to_string())?;
    let conn = crate::data::open_db_readonly(db_path_str)
        .map_err(|e| format!("打开 stock_data.db 失败: {e}"))?;
    let table_exists = conn
        .query_row(
            "SELECT COUNT(*) FROM information_schema.tables WHERE table_name = 'stock_data'",
            [],
            |row| row.get::<_, i64>(0),
        )
        .map_err(|e| format!("检查 stock_data.db 表结构失败: {e}"))?;
    if table_exists <= 0 {
        return Ok(DataDownloadDbRange {
            file_name: "stock_data.db".to_string(),
            table_name: "stock_data".to_string(),
            exists: true,
            min_trade_date: None,
            max_trade_date: None,
            distinct_trade_dates: 0,
            row_count: 0,
        });
    }

    let mut stmt = conn
        .prepare(
            r#"
            SELECT MIN(trade_date), MAX(trade_date), COUNT(DISTINCT trade_date), COUNT(*)
            FROM stock_data
            WHERE adj_type = ?
            "#,
        )
        .map_err(|e| format!("查询 stock_data.db {adj_type} 日期范围失败: {e}"))?;
    let mut rows = stmt
        .query(params![adj_type])
        .map_err(|e| format!("读取 stock_data.db {adj_type} 日期范围失败: {e}"))?;

    if let Some(row) = rows
        .next()
        .map_err(|e| format!("读取 stock_data.db {adj_type} 日期范围行失败: {e}"))?
    {
        let min_trade_date: Option<String> = row
            .get(0)
            .map_err(|e| format!("读取 stock_data.db {adj_type} 最小日期失败: {e}"))?;
        let max_trade_date: Option<String> = row
            .get(1)
            .map_err(|e| format!("读取 stock_data.db {adj_type} 最大日期失败: {e}"))?;
        let distinct_trade_dates_i64: i64 = row
            .get(2)
            .map_err(|e| format!("读取 stock_data.db {adj_type} 交易日数量失败: {e}"))?;
        let row_count_i64: i64 = row
            .get(3)
            .map_err(|e| format!("读取 stock_data.db {adj_type} 行数失败: {e}"))?;

        return Ok(DataDownloadDbRange {
            file_name: "stock_data.db".to_string(),
            table_name: "stock_data".to_string(),
            exists: true,
            min_trade_date,
            max_trade_date,
            distinct_trade_dates: distinct_trade_dates_i64.max(0) as u64,
            row_count: row_count_i64.max(0) as u64,
        });
    }

    Ok(DataDownloadDbRange {
        file_name: "stock_data.db".to_string(),
        table_name: "stock_data".to_string(),
        exists: true,
        min_trade_date: None,
        max_trade_date: None,
        distinct_trade_dates: 0,
        row_count: 0,
    })
}

fn query_dragon_tiger_db_status(source_path: &str) -> Result<DragonTigerDbStatus, String> {
    let db_path = dragon_tiger_db_path(source_path);
    if !db_path.exists() {
        return Ok(DragonTigerDbStatus {
            file_name: "dragon_tiger.db".to_string(),
            exists: false,
            min_trade_date: None,
            max_trade_date: None,
            synced_trade_dates: 0,
            top_list_rows: 0,
            top_inst_rows: 0,
        });
    }

    let conn = crate::data::open_db_readonly(&db_path)
        .map_err(|error| format!("打开 dragon_tiger.db 失败: {error}"))?;
    let (min_trade_date, max_trade_date, synced_trade_dates): (
        Option<String>,
        Option<String>,
        i64,
    ) = conn
        .query_row(
            r#"
            SELECT MIN(trade_date), MAX(trade_date), COUNT(*)
            FROM dragon_tiger_sync_log
            "#,
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .map_err(|error| format!("查询龙虎榜同步范围失败: {error}"))?;
    let top_list_rows: i64 = conn
        .query_row("SELECT COUNT(*) FROM top_list", [], |row| row.get(0))
        .map_err(|error| format!("查询龙虎榜每日明细行数失败: {error}"))?;
    let top_inst_rows: i64 = conn
        .query_row("SELECT COUNT(*) FROM top_inst", [], |row| row.get(0))
        .map_err(|error| format!("查询龙虎榜席位明细行数失败: {error}"))?;

    Ok(DragonTigerDbStatus {
        file_name: "dragon_tiger.db".to_string(),
        exists: true,
        min_trade_date,
        max_trade_date,
        synced_trade_dates: synced_trade_dates.max(0) as u64,
        top_list_rows: top_list_rows.max(0) as u64,
        top_inst_rows: top_inst_rows.max(0) as u64,
    })
}

fn scan_missing_stock_codes(
    source_path: &str,
    source_db: &DataDownloadDbRange,
    stock_list: &DataDownloadFileStatus,
    _trade_calendar: &DataDownloadFileStatus,
) -> Result<(Vec<String>, DataDownloadMissingStockRepairStatus), String> {
    if !stock_list.exists || stock_list.row_count == 0 {
        return Ok((
            Vec::new(),
            DataDownloadMissingStockRepairStatus {
                ready: false,
                missing_count: 0,
                missing_samples: Vec::new(),
                suggested_start_date: None,
                suggested_end_date: None,
                detail: "股票列表不存在或为空，先刷新基础状态。".to_string(),
            },
        ));
    }

    let conn = if source_db.exists {
        Some(open_source_db_readonly(source_path)?)
    } else {
        None
    };
    let pending_repairs = conn
        .as_ref()
        .map(|conn| load_pending_stock_repairs(conn))
        .transpose()?
        .unwrap_or_default();
    if !source_db.exists || (source_db.row_count == 0 && pending_repairs.is_empty()) {
        return Ok((
            Vec::new(),
            DataDownloadMissingStockRepairStatus {
                ready: false,
                missing_count: 0,
                missing_samples: Vec::new(),
                suggested_start_date: None,
                suggested_end_date: None,
                detail: "原始库为空，请直接执行首次全量下载。".to_string(),
            },
        ));
    }
    let conn = conn.ok_or_else(|| "原始库不存在".to_string())?;
    let mut missing_codes = load_missing_stock_codes(source_path, &conn)?;
    missing_codes.extend(
        pending_repairs
            .iter()
            .map(|pending| pending.ts_code.clone()),
    );
    missing_codes.sort();
    missing_codes.dedup();
    let suggested_start_date = source_db
        .min_trade_date
        .iter()
        .chain(pending_repairs.iter().map(|pending| &pending.start_date))
        .min()
        .cloned();
    let suggested_end_date = source_db
        .max_trade_date
        .iter()
        .chain(pending_repairs.iter().map(|pending| &pending.end_date))
        .max()
        .cloned();

    let detail = if missing_codes.is_empty() {
        "当前没有完全缺失或复权待补救的股票，无需补全。".to_string()
    } else {
        format!(
            "将按原始库与待补救记录的日期范围，补全 {} 只完全缺失或复权待补救的股票。",
            missing_codes.len()
        )
    };

    Ok((
        missing_codes.clone(),
        DataDownloadMissingStockRepairStatus {
            ready: true,
            missing_count: missing_codes.len() as u64,
            missing_samples: missing_codes.into_iter().take(12).collect(),
            suggested_start_date,
            suggested_end_date,
            detail,
        },
    ))
}

fn build_data_download_summary(summary: DownloadSummary) -> DataDownloadSummary {
    DataDownloadSummary {
        success_count: summary.success_count as u64,
        failed_count: summary.failed_count as u64,
        saved_rows: summary.saved_rows as u64,
        concept_performance_rows: summary.concept_performance_rows as u64,
        failed_items: summary
            .failed_items
            .into_iter()
            .take(12)
            .map(|(ts_code, error)| format!("{ts_code}: {error}"))
            .collect(),
    }
}

fn concept_performance_completion_detail(rows: usize) -> Option<String> {
    if rows > 0 {
        Some(format!("概念表现写入 {rows} 行"))
    } else {
        None
    }
}

pub fn get_data_download_status(source_path: &str) -> Result<DataDownloadStatus, String> {
    let trimmed = source_path.trim();
    if trimmed.is_empty() {
        return Err("数据目录为空，请先到数据管理页确认当前目录".to_string());
    }

    let source_db = query_stock_data_adj_type_range(trimmed, "qfq")?;
    let concept_performance_db = query_trade_date_range(
        &concept_performance_db_path(trimmed),
        "concept_performance.db",
        "concept_performance",
    )?;
    let dragon_tiger_db = query_dragon_tiger_db_status(trimmed)?;
    let trade_calendar = (|source_path: &str| -> Result<DataDownloadFileStatus, String> {
        let file_path = trade_calendar_path(source_path);
        if !file_path.exists() {
            return Ok(DataDownloadFileStatus {
                file_name: "trade_calendar.csv".to_string(),
                exists: false,
                row_count: 0,
                min_trade_date: None,
                max_trade_date: None,
            });
        }

        let trade_dates = load_trade_date_list(source_path)?;
        let min_trade_date = trade_dates.first().cloned();
        let max_trade_date = trade_dates.last().cloned();

        Ok(DataDownloadFileStatus {
            file_name: "trade_calendar.csv".to_string(),
            exists: true,
            row_count: trade_dates.len() as u64,
            min_trade_date,
            max_trade_date,
        })
    })(trimmed)?;
    let stock_list = (|source_path: &str| -> Result<DataDownloadFileStatus, String> {
        let file_path = stock_list_path(source_path);
        if !file_path.exists() {
            return Ok(DataDownloadFileStatus {
                file_name: "stock_list.csv".to_string(),
                exists: false,
                row_count: 0,
                min_trade_date: None,
                max_trade_date: None,
            });
        }

        let rows = load_stock_list(source_path)?;
        let mut min_trade_date: Option<String> = None;
        let mut max_trade_date: Option<String> = None;

        for cols in &rows {
            let Some(trade_date) = cols.get(6).map(|value| value.trim()) else {
                continue;
            };
            if trade_date.is_empty() {
                continue;
            }

            match min_trade_date.as_deref() {
                Some(current) if current <= trade_date => {}
                _ => min_trade_date = Some(trade_date.to_string()),
            }
            match max_trade_date.as_deref() {
                Some(current) if current >= trade_date => {}
                _ => max_trade_date = Some(trade_date.to_string()),
            }
        }

        Ok(DataDownloadFileStatus {
            file_name: "stock_list.csv".to_string(),
            exists: true,
            row_count: rows.len() as u64,
            min_trade_date,
            max_trade_date,
        })
    })(trimmed)?;
    let ths_concepts = (|source_path: &str| -> Result<DataDownloadFileStatus, String> {
        let file_path = ths_concepts_path(source_path);
        if !file_path.exists() {
            return Ok(DataDownloadFileStatus {
                file_name: "stock_concepts.csv".to_string(),
                exists: false,
                row_count: 0,
                min_trade_date: None,
                max_trade_date: None,
            });
        }

        let rows = load_ths_concepts_list(source_path)?;
        Ok(DataDownloadFileStatus {
            file_name: "stock_concepts.csv".to_string(),
            exists: true,
            row_count: rows.len() as u64,
            min_trade_date: None,
            max_trade_date: None,
        })
    })(trimmed)?;
    let (_, missing_stock_repair) =
        scan_missing_stock_codes(trimmed, &source_db, &stock_list, &trade_calendar)?;
    let cyq_chen_maintenance =
        query_cyq_chen_strategy_maintenance_status(trimmed).map(|status| {
            DataDownloadCyqChenMaintenanceStatus {
                db_exists: status.db_exists,
                has_data: status.has_data,
                strategy_changed: status.strategy_changed,
                change_label: status.change_label,
                detail: status.detail,
            }
        })?;
    let (planned_action, planned_action_label, planned_action_detail) =
        (|source_db: &DataDownloadDbRange| -> (String, String, String) {
            match source_db.max_trade_date.as_deref() {
                Some(max_trade_date) if source_db.row_count > 0 => (
                    "incremental-download".to_string(),
                    "增量更新下载".to_string(),
                    format!(
                        "将先刷新交易日历和股票列表，再从当前原始库最新日期 {} 之后继续补齐行情与指标。",
                        max_trade_date
                    ),
                ),
                _ => (
                    "first-download".to_string(),
                    "首次全量下载".to_string(),
                    "将先刷新交易日历和股票列表，再下载全市场历史行情与指标，并初始化原始库。"
                        .to_string(),
                ),
            }
        })(&source_db);
    let now = Local::now();
    let today = now.format("%Y%m%d").to_string();
    let current_hhmm = now.hour() * 100 + now.minute();
    let daily_target_trade_date = load_trade_date_list(trimmed).ok().and_then(|trade_dates| {
        resolve_daily_target_trade_date(&trade_dates, &today, current_hhmm)
    });

    let pending_derived_rebuilds = Vec::new();
    let ranking_results_invalidated = false;
    let similarity_results_invalidated = false;
    let fundamentals_db = read_company_db_status(
        trimmed,
        lianghua_data::data::company_data::CompanyDbKind::Fundamentals,
    )?;
    let shareholder_counts_db = read_company_db_status(
        trimmed,
        lianghua_data::data::company_data::CompanyDbKind::ShareholderCounts,
    )?;
    let five_day_summary = query_five_day_intraday_db_summary(trimmed)?;
    let five_day_intraday_db = FiveDayIntradayDbStatus {
        file_name: "minute_intraday.db".to_string(),
        exists: five_day_summary.exists,
        stock_count: five_day_summary.stock_count,
        bar_count: five_day_summary.bar_count,
        min_trade_date: five_day_summary.min_trade_date,
        max_trade_date: five_day_summary.max_trade_date,
        last_synced_at: five_day_summary.last_synced_at,
    };
    Ok(DataDownloadStatus {
        source_path: trimmed.to_string(),
        source_db,
        concept_performance_db,
        dragon_tiger_db,
        five_day_intraday_db,
        fundamentals_db,
        shareholder_counts_db,
        stock_list,
        trade_calendar,
        ths_concepts,
        missing_stock_repair,
        pending_derived_rebuilds,
        ranking_results_invalidated,
        similarity_results_invalidated,
        cyq_chen_maintenance,
        daily_target_trade_date,
        planned_action,
        planned_action_label,
        planned_action_detail,
    })
}

fn read_company_db_status(
    source_dir: &str,
    kind: lianghua_data::data::company_data::CompanyDbKind,
) -> Result<CompanyDbStatus, String> {
    let path = Path::new(source_dir).join(kind.file_name());
    if path.exists() {
        let conn =
            crate::data::open_db_readonly(&path).map_err(|e| format!("读取公司库状态失败: {e}"))?;
        Ok(conn
            .query_row(
                "SELECT count(*), CAST(max(synced_at) AS VARCHAR), count(DISTINCT ts_code),
                    strftime(try_strptime(min(start_date), '%Y%m%d'), '%Y-%m-%d'),
                    strftime(try_strptime(max(end_date), '%Y%m%d'), '%Y-%m-%d')
                 FROM company_sync_log",
                [],
                |row| {
                    Ok(CompanyDbStatus {
                        file_name: kind.file_name().to_string(),
                        exists: true,
                        completed_windows: row.get(0)?,
                        last_synced_at: row.get(1)?,
                        synced_stocks: row.get(2)?,
                        sync_start_date: row.get(3)?,
                        sync_end_date: row.get(4)?,
                    })
                },
            )
            .map_err(|e| format!("读取公司下载记录失败: {e}"))?)
    } else {
        Ok(CompanyDbStatus {
            file_name: kind.file_name().to_string(),
            exists: false,
            completed_windows: 0,
            synced_stocks: 0,
            sync_start_date: None,
            sync_end_date: None,
            last_synced_at: None,
        })
    }
}

pub fn prepare_missing_stock_repair_run(
    input: MissingStockRepairRunInput,
) -> Result<PreparedMissingStockRepairRun, String> {
    let source_path = input.source_path.trim().to_string();
    if source_path.is_empty() {
        return Err("数据目录为空，请先到数据管理页确认当前目录".to_string());
    }

    let token = input.token.trim().to_string();
    if token.is_empty() {
        return Err("Token 不能为空".to_string());
    }

    let status = get_data_download_status(&source_path)?;
    if !status.missing_stock_repair.ready {
        return Err(status.missing_stock_repair.detail);
    }
    if status.missing_stock_repair.missing_count == 0 {
        return Err("当前没有需要补全的缺失股票".to_string());
    }
    let start_date = status
        .missing_stock_repair
        .suggested_start_date
        .clone()
        .ok_or_else(|| "缺失股票补全缺少可用起始日期".to_string())?;
    let end_date = status
        .missing_stock_repair
        .suggested_end_date
        .clone()
        .ok_or_else(|| "缺失股票补全缺少可用结束日期".to_string())?;
    let (missing_ts_codes, _) = scan_missing_stock_codes(
        &source_path,
        &status.source_db,
        &status.stock_list,
        &status.trade_calendar,
    )?;

    Ok(PreparedMissingStockRepairRun {
        source_path,
        token,
        start_date,
        end_date,
        threads: input.threads.max(1),
        retry_times: input.retry_times,
        limit_calls_per_min: input.limit_calls_per_min.max(1),
        include_turnover: input.include_turnover,
        action: "repair-missing-stocks".to_string(),
        action_label: "缺失股票补全".to_string(),
        missing_ts_codes,
    })
}

pub fn prepare_data_download_run(
    input: DataDownloadRunInput,
) -> Result<PreparedDataDownloadRun, String> {
    let source_path = input.source_path.trim().to_string();
    if source_path.is_empty() {
        return Err("数据目录为空，请先到数据管理页确认当前目录".to_string());
    }

    let token = input.token.trim().to_string();
    if token.is_empty() {
        return Err("Token 不能为空".to_string());
    }

    let start_date = normalize_download_date(&input.start_date, "开始日期")?;
    let end_date = normalize_download_end_date(&input.end_date)?;
    if end_date != "today" && start_date > end_date {
        return Err("开始日期不能晚于结束日期".to_string());
    }

    let status = get_data_download_status(&source_path)?;

    Ok(PreparedDataDownloadRun {
        source_path,
        token,
        start_date,
        end_date,
        threads: input.threads.max(1),
        retry_times: input.retry_times,
        limit_calls_per_min: input.limit_calls_per_min.max(1),
        include_turnover: input.include_turnover,
        allow_stale_stock_list: input.allow_stale_stock_list,
        allow_cyq_chen_strategy_rebuild: input.allow_cyq_chen_strategy_rebuild,
        chip_model: (|raw: Option<&str>| -> String {
            match raw.map(str::trim).map(str::to_ascii_lowercase).as_deref() {
                Some("chen") | Some("new") => "chen".to_string(),
                _ => "legacy".to_string(),
            }
        })(input.chip_model.as_deref()),
        action: status.planned_action,
        action_label: status.planned_action_label,
    })
}

pub fn prepare_dragon_tiger_download_run(
    input: DragonTigerDownloadRunInput,
) -> Result<PreparedDragonTigerDownloadRun, String> {
    let source_path = input.source_path.trim().to_string();
    if source_path.is_empty() {
        return Err("数据目录为空，请先到数据管理页确认当前目录".to_string());
    }
    let token = input.token.trim().to_string();
    if token.is_empty() {
        return Err("Token 不能为空".to_string());
    }
    let start_date = normalize_download_date(&input.start_date, "开始日期")?;
    let end_date = normalize_download_end_date(&input.end_date)?;
    if end_date != "today" && start_date > end_date {
        return Err("开始日期不能晚于结束日期".to_string());
    }
    let status = get_data_download_status(&source_path)?;
    if !status.trade_calendar.exists || status.trade_calendar.row_count == 0 {
        return Err("交易日历不存在或为空，请先完成基础数据刷新。".to_string());
    }

    Ok(PreparedDragonTigerDownloadRun {
        source_path,
        token,
        start_date,
        end_date,
        retry_times: input.retry_times,
        limit_calls_per_min: input.limit_calls_per_min.max(1),
        action: "download-dragon-tiger".to_string(),
        action_label: "龙虎榜下载".to_string(),
    })
}

fn guard_five_day_intraday_market_hours(
    source_path: &str,
    now_beijing: NaiveDateTime,
) -> Result<(), String> {
    let today_ymd = now_beijing.format("%Y%m%d").to_string();
    let is_trading_day = match load_trade_date_list(source_path) {
        Ok(dates) if !dates.is_empty() => {
            let max_cal_date = dates.iter().map(String::as_str).max().unwrap_or("");
            if max_cal_date >= today_ymd.as_str() {
                dates.iter().any(|d| d == &today_ymd)
            } else {
                !matches!(now_beijing.weekday(), Weekday::Sat | Weekday::Sun)
            }
        }
        _ => !matches!(now_beijing.weekday(), Weekday::Sat | Weekday::Sun),
    };
    if !is_trading_day {
        return Ok(());
    }
    let secs = now_beijing.time().num_seconds_from_midnight();
    let market_open = 9 * 3600 + 15 * 60;
    let market_close_settled = 15 * 3600 + 5 * 60;
    if (market_open..market_close_settled).contains(&secs) {
        return Err(
            "当前处于交易时段（09:15–15:05），盘中拉取会导致当日分时残缺且东财/腾讯仅含 4 个完整收盘日，请在 15:05 收盘后再同步五日分钟数据。"
                .to_string(),
        );
    }
    Ok(())
}

pub fn prepare_five_day_intraday_download_run(
    input: FiveDayIntradayDownloadRunInput,
) -> Result<PreparedFiveDayIntradayDownloadRun, String> {
    let source_path = input.source_path.trim().to_string();
    if source_path.is_empty() {
        return Err("数据目录为空，请先到数据管理页确认当前目录".to_string());
    }
    let now_beijing = Utc::now()
        .with_timezone(&FixedOffset::east_opt(8 * 3600).expect("valid UTC+8"))
        .naive_local();
    guard_five_day_intraday_market_hours(&source_path, now_beijing)?;
    let status = get_data_download_status(&source_path)?;
    if !status.stock_list.exists || status.stock_list.row_count == 0 {
        return Err("股票列表不存在或为空，请先完成主行情基础数据下载。".to_string());
    }

    Ok(PreparedFiveDayIntradayDownloadRun {
        config: FiveDayIntradayDownloadConfig {
            source_dir: source_path,
            workers_per_source: input.workers_per_source.unwrap_or(4).clamp(1, 16),
            include_tonghuashun: input.include_tonghuashun.unwrap_or(false),
            ..FiveDayIntradayDownloadConfig::default()
        },
        action: "download-five-day-intraday".to_string(),
        action_label: "五日分钟走势下载".to_string(),
    })
}

pub fn prepare_company_fundamentals_download_run(
    input: CompanyDownloadRunInput,
) -> Result<PreparedCompanyDownloadRun, String> {
    prepare_company_download_run(
        input,
        lianghua_data::data::company_data::CompanyDbKind::Fundamentals,
    )
}

pub fn prepare_shareholder_count_download_run(
    input: CompanyDownloadRunInput,
) -> Result<PreparedCompanyDownloadRun, String> {
    prepare_company_download_run(
        input,
        lianghua_data::data::company_data::CompanyDbKind::ShareholderCounts,
    )
}

fn prepare_company_download_run(
    input: CompanyDownloadRunInput,
    database: lianghua_data::data::company_data::CompanyDbKind,
) -> Result<PreparedCompanyDownloadRun, String> {
    let source_path = input.source_path.trim().to_string();
    if source_path.is_empty() {
        return Err("数据目录不能为空".into());
    }
    let token = input.token.trim().to_string();
    if token.is_empty() {
        return Err("Token 不能为空".into());
    }
    let start_date = normalize_download_date(&input.start_date, "开始日期")?;
    let end_date = normalize_download_end_date(&input.end_date)?;
    if end_date != "today" && start_date > end_date {
        return Err("开始日期不能晚于结束日期".into());
    }
    if input.limit_calls_per_min == 0 {
        return Err("每分钟调用次数必须大于 0".into());
    }
    let refresh_quarters = input
        .refresh_quarters
        .unwrap_or(lianghua_download::download::company::DEFAULT_COMPANY_REFRESH_QUARTERS);
    if refresh_quarters == 0 {
        return Err("公司数据下载季度数必须大于 0".into());
    }
    let start_date = if database == lianghua_data::data::company_data::CompanyDbKind::Fundamentals {
        lianghua_download::download::company::company_report_start(
            if end_date == "today" {
                Local::now().date_naive()
            } else {
                chrono::NaiveDate::parse_from_str(&end_date, "%Y%m%d")
                    .map_err(|e| format!("结束日期无效: {e}"))?
            },
            refresh_quarters,
        )?
        .format("%Y%m%d")
        .to_string()
    } else {
        start_date
    };
    Ok(PreparedCompanyDownloadRun {
        config: lianghua_download::download::company::CompanyDownloadConfig {
            source_dir: source_path,
            token,
            start_date,
            end_date,
            threads: input.threads.max(1),
            retry_times: input.retry_times,
            limit_calls_per_min: input.limit_calls_per_min,
            refresh_quarters,
            database,
        },
        action: if database == lianghua_data::data::company_data::CompanyDbKind::Fundamentals {
            "download-company-fundamentals".into()
        } else {
            "download-shareholder-counts".into()
        },
        action_label: if database == lianghua_data::data::company_data::CompanyDbKind::Fundamentals
        {
            "基本面数据下载".into()
        } else {
            "股东人数下载".into()
        },
    })
}

pub fn run_prepared_company_download(
    prepared: &PreparedCompanyDownloadRun,
    progress_cb: Option<&DownloadProgressCallback<'_>>,
) -> Result<DataDownloadRunResult, String> {
    let summary =
        lianghua_download::download::company::download_company(&prepared.config, progress_cb)?;
    Ok(DataDownloadRunResult {
        action: prepared.action.clone(),
        action_label: prepared.action_label.clone(),
        elapsed_ms: 0,
        summary: DataDownloadSummary {
            success_count: summary.success_count as u64,
            failed_count: summary.failed_count as u64,
            saved_rows: summary.saved_rows as u64,
            concept_performance_rows: 0,
            failed_items: summary.failed_items,
        },
        completion_details: vec![if prepared.config.database
            == lianghua_data::data::company_data::CompanyDbKind::Fundamentals
        {
            format!(
                "基本面按最近已结束的 {} 个季度下载，财报按报告期筛选，不补更早历史",
                prepared.config.refresh_quarters
            )
        } else {
            "股东人数按完整日期范围重新同步".into()
        }],
        status: get_data_download_status(&prepared.config.source_dir)?,
    })
}

pub fn prepare_ths_concept_download_run(
    input: ThsConceptDownloadRunInput,
) -> Result<PreparedThsConceptDownloadRun, String> {
    let source_path = input.source_path.trim().to_string();
    if source_path.is_empty() {
        return Err("数据目录为空，请先到数据管理页确认当前目录".to_string());
    }

    let status = get_data_download_status(&source_path)?;
    if !status.stock_list.exists || status.stock_list.row_count == 0 {
        return Err("股票列表不存在或为空，请先完成基础数据刷新。".to_string());
    }

    Ok(PreparedThsConceptDownloadRun {
        source_path,
        retry_enabled: input.retry_enabled,
        retry_times: input.retry_times,
        retry_interval_secs: input.retry_interval_secs,
        concurrent_enabled: input.concurrent_enabled,
        worker_threads: input.worker_threads.max(1),
        action: "download-ths-concepts".to_string(),
        action_label: "概念数据下载".to_string(),
    })
}

pub fn prepare_concept_performance_repair_run(
    input: ConceptPerformanceRepairRunInput,
) -> Result<PreparedConceptPerformanceRepairRun, String> {
    let source_path = input.source_path.trim().to_string();
    if source_path.is_empty() {
        return Err("数据目录为空，请先到数据管理页确认当前目录".to_string());
    }

    let status = get_data_download_status(&source_path)?;
    let source_qfq = query_stock_data_adj_type_range(&source_path, "qfq")?;
    if !source_qfq.exists || source_qfq.row_count == 0 {
        return Err("原始库不存在或为空，请先完成 qfq 行情下载。".to_string());
    }
    if !status.stock_list.exists || status.stock_list.row_count == 0 {
        return Err("股票列表不存在或为空，请先完成基础数据刷新。".to_string());
    }
    if !status.ths_concepts.exists || status.ths_concepts.row_count == 0 {
        return Err("概念文件不存在或为空，请先完成概念数据下载。".to_string());
    }

    Ok(PreparedConceptPerformanceRepairRun {
        source_path,
        action: "rebuild-concept-performance".to_string(),
        action_label: "概念表现补全".to_string(),
    })
}

pub fn prepare_concept_most_related_repair_run(
    input: ConceptMostRelatedRepairRunInput,
) -> Result<PreparedConceptMostRelatedRepairRun, String> {
    let source_path = input.source_path.trim().to_string();
    if source_path.is_empty() {
        return Err("数据目录为空，请先到数据管理页确认当前目录".to_string());
    }

    let status = get_data_download_status(&source_path)?;
    if !status.source_db.exists || status.source_db.row_count == 0 {
        return Err("原始库不存在或为空，请先完成 qfq 行情下载。".to_string());
    }
    if !status.ths_concepts.exists || status.ths_concepts.row_count == 0 {
        return Err("概念文件不存在或为空，请先完成概念数据下载。".to_string());
    }
    if !status.concept_performance_db.exists || status.concept_performance_db.row_count == 0 {
        return Err("概念表现库不存在或为空，请先执行概念表现补全。".to_string());
    }

    Ok(PreparedConceptMostRelatedRepairRun {
        source_path,
        action: "repair-concept-most-related".to_string(),
        action_label: "最相关概念补算".to_string(),
    })
}

pub fn prepare_stock_data_indicator_columns_delete_run(
    input: StockDataIndicatorColumnsDeleteRunInput,
) -> Result<PreparedStockDataIndicatorColumnsDeleteRun, String> {
    let source_path = input.source_path.trim().to_string();
    if source_path.is_empty() {
        return Err("数据目录为空，请先到数据管理页确认当前目录".to_string());
    }

    let status = get_data_download_status(&source_path)?;
    if !status.source_db.exists {
        return Err("原始库不存在，请先完成 qfq 行情下载。".to_string());
    }

    Ok(PreparedStockDataIndicatorColumnsDeleteRun {
        source_path,
        action: "delete-stock-data-indicator-columns".to_string(),
        action_label: "指标列删除".to_string(),
    })
}

pub fn prepare_stock_data_indicator_columns_rebuild_run(
    input: StockDataIndicatorColumnsRebuildRunInput,
) -> Result<PreparedStockDataIndicatorColumnsRebuildRun, String> {
    let source_path = input.source_path.trim().to_string();
    if source_path.is_empty() {
        return Err("数据目录为空，请先到数据管理页确认当前目录".to_string());
    }

    let status = get_data_download_status(&source_path)?;
    if !status.source_db.exists || status.source_db.row_count == 0 {
        return Err("原始库不存在或为空，请先完成 qfq 行情下载。".to_string());
    }

    ensure_default_indicator_manage_file(&source_path)?;
    cache_ind_build(&source_path)?;

    Ok(PreparedStockDataIndicatorColumnsRebuildRun {
        source_path,
        action: "rebuild-stock-data-indicator-columns".to_string(),
        action_label: "指标列补算".to_string(),
    })
}

pub fn prepare_panel_indicators_rebuild_run(
    input: PanelIndicatorsRebuildRunInput,
) -> Result<PreparedPanelIndicatorsRebuildRun, String> {
    let source_path = input.source_path.trim().to_string();
    if source_path.is_empty() {
        return Err("数据目录为空，请先到数据管理页确认当前目录".to_string());
    }

    let status = get_data_download_status(&source_path)?;
    if !status.source_db.exists || status.source_db.row_count == 0 {
        return Err("原始库不存在或为空，请先完成 qfq 行情下载。".to_string());
    }

    ensure_default_indicator_manage_file(&source_path)?;
    crate::data::panel::definitions(&source_path)?;

    Ok(PreparedPanelIndicatorsRebuildRun {
        source_path,
        action: "rebuild-panel-indicators".to_string(),
        action_label: "市场指标重算".to_string(),
    })
}

pub fn prepare_five_day_indicators_rebuild_run(
    input: FiveDayIndicatorsRebuildRunInput,
) -> Result<PreparedFiveDayIndicatorsRebuildRun, String> {
    let source_path = input.source_path.trim().to_string();
    if source_path.is_empty() {
        return Err("数据目录为空，请先到数据管理页确认当前目录".to_string());
    }

    let f5_path = crate::data::five_day_intraday_db_path(&source_path);
    if !f5_path.exists() {
        return Err("五日分钟库尚未创建，请先执行五日分钟数据下载。".to_string());
    }

    ensure_default_indicator_manage_file(&source_path)?;
    crate::data::IndsData::load_inds(&source_path)?;

    Ok(PreparedFiveDayIndicatorsRebuildRun {
        source_path,
        action: "rebuild-five-day-indicators".to_string(),
        action_label: "五日分时指标重算".to_string(),
    })
}

pub fn run_prepared_data_download(
    prepared: &PreparedDataDownloadRun,
    progress_cb: Option<&DownloadProgressCallback<'_>>,
) -> Result<DataDownloadRunResult, String> {
    let stock_config = DownloadRuntimeConfig {
        source_dir: prepared.source_path.clone(),
        adj_type: AdjType::Qfq,
        token: prepared.token.clone(),
        start_date: prepared.start_date.clone(),
        end_date: prepared.end_date.clone(),
        threads: prepared.threads,
        retry_times: prepared.retry_times,
        limit_calls_per_min: prepared.limit_calls_per_min,
        include_turnover: prepared.include_turnover,
        allow_stale_stock_list: prepared.allow_stale_stock_list,
    };

    let stock_progress_cb = |progress: DownloadProgress| {
        emit_nested_data_download_progress(
            progress_cb,
            DataDownloadNestedProgressScope::Stock,
            progress,
        );
    };
    let effective_trade_date = init_stock_basic_data(&stock_config, Some(&stock_progress_cb))?;
    let mut summary = core_run_download_with_progress(
        &stock_config,
        effective_trade_date.as_str(),
        Some(&stock_progress_cb),
    )?;
    ensure_stock_data_ready_for_derived(&prepared.source_path)?;
    let index_config = DownloadRuntimeConfig {
        source_dir: prepared.source_path.clone(),
        adj_type: AdjType::Ind,
        token: prepared.token.clone(),
        start_date: prepared.start_date.clone(),
        end_date: prepared.end_date.clone(),
        threads: prepared.threads,
        retry_times: prepared.retry_times,
        limit_calls_per_min: prepared.limit_calls_per_min,
        include_turnover: false,
        allow_stale_stock_list: prepared.allow_stale_stock_list,
    };
    let index_progress_cb = |progress: DownloadProgress| {
        emit_nested_data_download_progress(
            progress_cb,
            DataDownloadNestedProgressScope::Index,
            progress,
        );
    };
    let index_summary = core_run_index_download_with_progress(
        &index_config,
        effective_trade_date.as_str(),
        Some(&index_progress_cb),
    )?;
    if index_summary.failed_count > 0 {
        return Err(format!(
            "有 {} 只指数下载失败，已停止本轮后续计算；已提交的数据保留。",
            index_summary.failed_count
        ));
    }
    summary.success_count += index_summary.success_count;
    summary.failed_count += index_summary.failed_count;
    summary.saved_rows += index_summary.saved_rows;
    summary.concept_performance_rows += index_summary.concept_performance_rows;
    summary.failed_items.extend(index_summary.failed_items);

    let mut completion_details = Vec::new();
    if prepared.action == "incremental-download" {
        let source_conn =
            crate::data::download_state::open_source_db_readonly(&prepared.source_path)?;
        let recovered_stock_codes =
            crate::data::download_state::load_pending_chip_repairs(&source_conn)?;
        drop(source_conn);
        let has_recovered_stocks = !recovered_stock_codes.is_empty();
        let chen_maintenance_status = if prepared.chip_model == "chen" {
            Some(query_cyq_chen_strategy_maintenance_status(
                &prepared.source_path,
            )?)
        } else {
            None
        };
        let history_rebuild_required = chen_maintenance_status.as_ref().is_some_and(|status| {
            status.strategy_changed
                || status.feature_changed
                || (status.db_exists && !status.has_data)
        });
        if let Some(cb) = progress_cb {
            cb(lianghua_download::download::runner::DownloadProgress {
                phase: if history_rebuild_required {
                    "rebuild_cyq_history"
                } else if has_recovered_stocks {
                    "repair_cyq_history"
                } else {
                    "maintain_cyq_incremental"
                }
                .to_string(),
                finished: 0,
                total: 0,
                current_label: None,
                message: if history_rebuild_required {
                    "检测到筹码库需要重建，开始从历史起点计算筹码数据。".to_string()
                } else if has_recovered_stocks {
                    format!(
                        "有 {} 只股票因历史行情变化需要重放筹码，随后维护增量数据。",
                        recovered_stock_codes.len()
                    )
                } else {
                    "开始按设置检查筹码库并维护增量筹码数据。".to_string()
                },
            });
        }
        let chip_message = (|source_path: &str,
                             chip_model: &str,
                             recovered_stock_codes: &[String],
                             allow_cyq_chen_strategy_rebuild: bool,
                             progress_cb: Option<&DownloadProgressCallback<'_>>|
         -> Result<Option<String>, String> {
            match chip_model {
                "chen" => {
                    let maintenance_status = chen_maintenance_status
                        .as_ref()
                        .ok_or_else(|| "缺少新筹码维护状态".to_string())?;
                    if maintenance_status.strategy_changed && !allow_cyq_chen_strategy_rebuild {
                        let reason = maintenance_status
                            .change_label
                            .as_deref()
                            .unwrap_or("策略或版本已变化");
                        return Ok(Some(format!(
                            "检测到新筹码库{reason}，已按确认选择跳过新筹码全量维护。"
                        )));
                    }
                    let history_rebuild_required = maintenance_status.strategy_changed
                        || maintenance_status.feature_changed
                        || (maintenance_status.db_exists && !maintenance_status.has_data);
                    let repair_progress_cb = |progress: DownloadProgress| {
                        emit_chip_maintenance_progress(progress_cb, "repair_cyq_history", progress);
                    };
                    let repair_summary =
                        if history_rebuild_required || recovered_stock_codes.is_empty() {
                            None
                        } else {
                            repair_cyq_chen_stocks_if_db_exists(
                                source_path,
                                recovered_stock_codes,
                                allow_cyq_chen_strategy_rebuild,
                                Some(&repair_progress_cb),
                            )?
                        };
                    // 历史修复已经独立发布；先记下完成，避免后续增量失败后重放同一批历史，
                    // 从而改变增量续算输入并使已保存的维护进度失效。
                    if repair_summary.is_some() && !recovered_stock_codes.is_empty() {
                        let source_conn = Connection::open(source_db_path(source_path))
                            .map_err(|e| format!("打开原始库清除筹码修复记录失败: {e}"))?;
                        crate::data::download_state::clear_pending_chip_repairs(
                            &source_conn,
                            recovered_stock_codes,
                        )?;
                    }
                    if !history_rebuild_required && !recovered_stock_codes.is_empty() {
                        if let Some(cb) = progress_cb {
                            cb(DownloadProgress {
                                phase: "maintain_cyq_incremental".to_string(),
                                finished: 0,
                                total: 0,
                                current_label: None,
                                message: "单股筹码修复结束，开始准备全市场筹码增量维护。"
                                    .to_string(),
                            });
                        }
                    }
                    let incremental_progress_cb = |progress: DownloadProgress| {
                        emit_chip_maintenance_progress(
                            progress_cb,
                            if history_rebuild_required {
                                "rebuild_cyq_history"
                            } else {
                                "maintain_cyq_incremental"
                            },
                            progress,
                        );
                    };
                    let incremental_summary = maintain_cyq_chen_incremental_if_db_exists(
                        source_path,
                        allow_cyq_chen_strategy_rebuild,
                        Some(&incremental_progress_cb),
                    )?;
                    let snapshot_rows = repair_summary
                        .as_ref()
                        .map(|summary| summary.snapshot_rows)
                        .unwrap_or(0)
                        + incremental_summary
                            .as_ref()
                            .map(|summary| summary.snapshot_rows)
                            .unwrap_or(0);
                    let bin_rows = repair_summary
                        .as_ref()
                        .map(|summary| summary.bin_rows)
                        .unwrap_or(0)
                        + incremental_summary
                            .as_ref()
                            .map(|summary| summary.bin_rows)
                            .unwrap_or(0);
                    let start_date = repair_summary
                        .as_ref()
                        .and_then(|summary| summary.start_date.as_deref())
                        .or_else(|| {
                            incremental_summary
                                .as_ref()
                                .and_then(|summary| summary.start_date.as_deref())
                        });
                    let end_date = incremental_summary
                        .as_ref()
                        .and_then(|summary| summary.end_date.as_deref())
                        .or_else(|| {
                            repair_summary
                                .as_ref()
                                .and_then(|summary| summary.end_date.as_deref())
                        });
                    if history_rebuild_required && !recovered_stock_codes.is_empty() {
                        let source_conn = Connection::open(source_db_path(source_path))
                            .map_err(|e| format!("打开原始库清除筹码修复记录失败: {e}"))?;
                        crate::data::download_state::clear_pending_chip_repairs(
                            &source_conn,
                            recovered_stock_codes,
                        )?;
                    }
                    Ok(Some(
                        if repair_summary.is_none() && incremental_summary.is_none() {
                            "未发现新筹码库 cyq_chen.db，已跳过筹码数据维护。".to_string()
                        } else if snapshot_rows > 0 || bin_rows > 0 {
                            let mode = if history_rebuild_required {
                                "全量"
                            } else if recovered_stock_codes.is_empty() {
                                "增量"
                            } else {
                                "局部+增量"
                            };
                            if bin_rows > 0 {
                                format!(
                                    "新筹码{}维护完成，区间 {} 至 {}，写入 {} 条摘要和 {} 条分桶。",
                                    mode,
                                    start_date.unwrap_or("--"),
                                    end_date.unwrap_or("--"),
                                    snapshot_rows,
                                    bin_rows
                                )
                            } else {
                                format!(
                                    "新筹码{}维护完成，区间 {} 至 {}，写入 {} 条摘要。",
                                    mode,
                                    start_date.unwrap_or("--"),
                                    end_date.unwrap_or("--"),
                                    snapshot_rows
                                )
                            }
                        } else {
                            "新筹码库已存在，但当前没有需要补算的筹码数据。".to_string()
                        },
                    ))
                }
                _ => {
                    let repair_progress_cb = |progress: DownloadProgress| {
                        emit_chip_maintenance_progress(progress_cb, "repair_cyq_history", progress);
                    };
                    let repair_summary = if recovered_stock_codes.is_empty() {
                        None
                    } else {
                        repair_cyq_stocks_if_db_exists(
                            source_path,
                            recovered_stock_codes,
                            Some(&repair_progress_cb),
                        )?
                    };
                    if !recovered_stock_codes.is_empty() {
                        if let Some(cb) = progress_cb {
                            cb(DownloadProgress {
                                phase: "maintain_cyq_incremental".to_string(),
                                finished: 0,
                                total: 0,
                                current_label: None,
                                message: "单股筹码修复结束，开始准备全市场筹码增量维护。"
                                    .to_string(),
                            });
                        }
                    }
                    let incremental_summary = maintain_cyq_incremental_if_db_exists(source_path)?;
                    let snapshot_rows = repair_summary
                        .as_ref()
                        .map(|summary| summary.snapshot_rows)
                        .unwrap_or(0)
                        + incremental_summary
                            .as_ref()
                            .map(|summary| summary.snapshot_rows)
                            .unwrap_or(0);
                    let bin_rows = repair_summary
                        .as_ref()
                        .map(|summary| summary.bin_rows)
                        .unwrap_or(0)
                        + incremental_summary
                            .as_ref()
                            .map(|summary| summary.bin_rows)
                            .unwrap_or(0);
                    let start_date = repair_summary
                        .as_ref()
                        .and_then(|summary| summary.start_date.as_deref())
                        .or_else(|| {
                            incremental_summary
                                .as_ref()
                                .and_then(|summary| summary.start_date.as_deref())
                        });
                    let end_date = incremental_summary
                        .as_ref()
                        .and_then(|summary| summary.end_date.as_deref())
                        .or_else(|| {
                            repair_summary
                                .as_ref()
                                .and_then(|summary| summary.end_date.as_deref())
                        });
                    if !recovered_stock_codes.is_empty() {
                        let source_conn = Connection::open(source_db_path(source_path))
                            .map_err(|e| format!("打开原始库清除筹码修复记录失败: {e}"))?;
                        crate::data::download_state::clear_pending_chip_repairs(
                            &source_conn,
                            recovered_stock_codes,
                        )?;
                    }
                    Ok(Some(
                        if repair_summary.is_none() && incremental_summary.is_none() {
                            "未发现筹码库 cyq.db，已跳过筹码数据维护。".to_string()
                        } else if snapshot_rows > 0 || bin_rows > 0 {
                            format!(
                                "筹码{}维护完成，区间 {} 至 {}，写入 {} 条摘要和 {} 条分桶。",
                                if recovered_stock_codes.is_empty() {
                                    "增量"
                                } else {
                                    "局部+增量"
                                },
                                start_date.unwrap_or("--"),
                                end_date.unwrap_or("--"),
                                snapshot_rows,
                                bin_rows
                            )
                        } else {
                            "筹码库已存在，但当前没有需要补算的筹码数据。".to_string()
                        },
                    ))
                }
            }
        })(
            &prepared.source_path,
            prepared.chip_model.as_str(),
            &recovered_stock_codes,
            prepared.allow_cyq_chen_strategy_rebuild,
            progress_cb,
        )?;
        if let Some(detail) = chip_message.as_ref().and_then(|message| {
            (|message: String| -> Option<String> {
                let message = message.trim().trim_end_matches('。').trim();
                if message.is_empty() {
                    None
                } else {
                    Some(message.to_string())
                }
            })(message.clone())
        }) {
            completion_details.push(detail);
        }
        if let Some(cb) = progress_cb {
            cb(lianghua_download::download::runner::DownloadProgress {
                phase: if history_rebuild_required {
                    "rebuild_cyq_history"
                } else {
                    "maintain_cyq_incremental"
                }
                .to_string(),
                finished: 0,
                total: 0,
                current_label: None,
                message: chip_message.unwrap_or_else(|| "筹码数据维护完成。".to_string()),
            });
        }
    }

    if summary.concept_performance_rows > 0 {
        if let Some(detail) =
            concept_performance_completion_detail(summary.concept_performance_rows)
        {
            completion_details.insert(0, detail);
        }
    }

    let status = get_data_download_status(&prepared.source_path)?;

    Ok(DataDownloadRunResult {
        action: prepared.action.clone(),
        action_label: prepared.action_label.clone(),
        elapsed_ms: 0,
        summary: build_data_download_summary(summary),
        completion_details,
        status,
    })
}

pub fn run_prepared_missing_stock_repair(
    prepared: &PreparedMissingStockRepairRun,
    progress_cb: Option<&DownloadProgressCallback<'_>>,
) -> Result<DataDownloadRunResult, String> {
    let config = DownloadRuntimeConfig {
        source_dir: prepared.source_path.clone(),
        adj_type: AdjType::Qfq,
        token: prepared.token.clone(),
        start_date: prepared.start_date.clone(),
        end_date: prepared.end_date.clone(),
        threads: prepared.threads,
        retry_times: prepared.retry_times,
        limit_calls_per_min: prepared.limit_calls_per_min,
        include_turnover: prepared.include_turnover,
        allow_stale_stock_list: false,
    };

    let source_progress_cb = |progress: DownloadProgress| {
        if progress.phase != "done" {
            if let Some(cb) = progress_cb {
                cb(progress);
            }
        }
    };
    let summary = core_run_selected_stock_download_with_progress(
        &config,
        &prepared.missing_ts_codes,
        Some(&source_progress_cb),
    )?;
    ensure_stock_data_ready_for_derived(&prepared.source_path)?;
    let completion_details =
        concept_performance_completion_detail(summary.concept_performance_rows)
            .into_iter()
            .collect();
    let status = get_data_download_status(&prepared.source_path)?;

    Ok(DataDownloadRunResult {
        action: prepared.action.clone(),
        action_label: prepared.action_label.clone(),
        elapsed_ms: 0,
        summary: build_data_download_summary(summary),
        completion_details,
        status,
    })
}

pub fn run_prepared_dragon_tiger_download(
    prepared: &PreparedDragonTigerDownloadRun,
    progress_cb: Option<&DownloadProgressCallback<'_>>,
) -> Result<DataDownloadRunResult, String> {
    let summary = core_download_dragon_tiger(
        &DragonTigerDownloadConfig {
            source_dir: prepared.source_path.clone(),
            token: prepared.token.clone(),
            start_date: prepared.start_date.clone(),
            end_date: prepared.end_date.clone(),
            retry_times: prepared.retry_times,
            limit_calls_per_min: prepared.limit_calls_per_min,
        },
        progress_cb,
    )?;
    let status = get_data_download_status(&prepared.source_path)?;

    Ok(DataDownloadRunResult {
        action: prepared.action.clone(),
        action_label: prepared.action_label.clone(),
        elapsed_ms: 0,
        summary: DataDownloadSummary {
            success_count: summary.synced_trade_dates as u64,
            failed_count: 0,
            saved_rows: (summary.top_list_rows + summary.top_inst_rows) as u64,
            concept_performance_rows: 0,
            failed_items: Vec::new(),
        },
        completion_details: vec![
            format!("龙虎榜每日明细 {} 行", summary.top_list_rows),
            format!("龙虎榜席位明细 {} 行", summary.top_inst_rows),
            format!("跳过 {} 个已同步交易日", summary.skipped_trade_dates),
            format!("暂缓 {} 个尚未更新交易日", summary.deferred_trade_dates),
        ],
        status,
    })
}

pub fn latest_five_day_source_statuses() -> Vec<FiveDaySourceStatus> {
    core_latest_five_day_source_statuses()
}

pub fn run_prepared_five_day_intraday_download(
    prepared: &PreparedFiveDayIntradayDownloadRun,
    progress_cb: Option<&DownloadProgressCallback<'_>>,
) -> Result<DataDownloadRunResult, String> {
    let summary = core_download_five_day_intraday(&prepared.config, progress_cb)?;
    let status = get_data_download_status(&prepared.config.source_dir)?;
    let mut completion_details: Vec<String> = summary
        .succeeded_by_source
        .iter()
        .map(|(source, count)| format!("{} {} 只", source.label(), count))
        .collect();
    completion_details.sort();
    if summary.saved_ind_rows > 0 {
        completion_details.push(format!("已计算五日指标 {} 条", summary.saved_ind_rows));
    }

    Ok(DataDownloadRunResult {
        action: prepared.action.clone(),
        action_label: prepared.action_label.clone(),
        elapsed_ms: 0,
        summary: DataDownloadSummary {
            success_count: summary.succeeded_stocks as u64,
            failed_count: summary.failed_stocks as u64,
            saved_rows: summary.saved_bars as u64,
            concept_performance_rows: 0,
            failed_items: summary.failed_items,
        },
        completion_details,
        status,
    })
}

pub fn run_prepared_ths_concept_download(
    prepared: &PreparedThsConceptDownloadRun,
    progress_cb: Option<&DownloadProgressCallback<'_>>,
) -> Result<DataDownloadRunResult, String> {
    let summary = core_download_ths_concepts(
        &prepared.source_path,
        ThsConceptDownloadConfig {
            retry_enabled: prepared.retry_enabled,
            retry_times: prepared.retry_times,
            retry_interval_secs: prepared.retry_interval_secs,
            concurrent_enabled: prepared.concurrent_enabled,
            worker_threads: prepared.worker_threads,
        },
        progress_cb,
    )?;
    let status = get_data_download_status(&prepared.source_path)?;

    Ok(DataDownloadRunResult {
        action: prepared.action.clone(),
        action_label: prepared.action_label.clone(),
        elapsed_ms: 0,
        summary: DataDownloadSummary {
            success_count: summary.saved_rows as u64,
            failed_count: 0,
            saved_rows: summary.saved_rows as u64,
            concept_performance_rows: 0,
            failed_items: Vec::new(),
        },
        completion_details: Vec::new(),
        status,
    })
}

pub fn run_prepared_concept_performance_repair(
    prepared: &PreparedConceptPerformanceRepairRun,
    progress_cb: Option<&DownloadProgressCallback<'_>>,
) -> Result<DataDownloadRunResult, String> {
    if let Some(cb) = progress_cb {
        cb(lianghua_download::download::runner::DownloadProgress {
            phase: "rebuild_concept_performance".to_string(),
            finished: 0,
            total: 1,
            current_label: None,
            message: "开始全量补全概念/行业表现库。".to_string(),
        });
    }

    let saved_rows = rebuild_concept_performance_all(&prepared.source_path)?;

    if let Some(cb) = progress_cb {
        cb(lianghua_download::download::runner::DownloadProgress {
            phase: "rebuild_concept_performance".to_string(),
            finished: 1,
            total: 1,
            current_label: None,
            message: format!("概念表现补全完成，共写入 {} 行。", saved_rows),
        });
    }

    let status = get_data_download_status(&prepared.source_path)?;

    Ok(DataDownloadRunResult {
        action: prepared.action.clone(),
        action_label: prepared.action_label.clone(),
        elapsed_ms: 0,
        summary: DataDownloadSummary {
            success_count: 1,
            failed_count: 0,
            saved_rows: saved_rows as u64,
            concept_performance_rows: 0,
            failed_items: Vec::new(),
        },
        completion_details: Vec::new(),
        status,
    })
}

pub fn run_prepared_concept_most_related_repair(
    prepared: &PreparedConceptMostRelatedRepairRun,
    progress_cb: Option<&DownloadProgressCallback<'_>>,
) -> Result<DataDownloadRunResult, String> {
    if let Some(cb) = progress_cb {
        cb(lianghua_download::download::runner::DownloadProgress {
            phase: "repair_concept_most_related".to_string(),
            finished: 0,
            total: 1,
            current_label: None,
            message: "开始补算每只股票的最相关概念。".to_string(),
        });
    }

    let updated_rows = rebuild_most_related_concept_csv(&prepared.source_path)?;

    if let Some(cb) = progress_cb {
        cb(lianghua_download::download::runner::DownloadProgress {
            phase: "repair_concept_most_related".to_string(),
            finished: 1,
            total: 1,
            current_label: None,
            message: format!("最相关概念补算完成，共更新 {} 行。", updated_rows),
        });
    }

    let status = get_data_download_status(&prepared.source_path)?;

    Ok(DataDownloadRunResult {
        action: prepared.action.clone(),
        action_label: prepared.action_label.clone(),
        elapsed_ms: 0,
        summary: DataDownloadSummary {
            success_count: updated_rows as u64,
            failed_count: 0,
            saved_rows: updated_rows as u64,
            concept_performance_rows: 0,
            failed_items: Vec::new(),
        },
        completion_details: Vec::new(),
        status,
    })
}

pub fn run_prepared_stock_data_indicator_columns_delete(
    prepared: &PreparedStockDataIndicatorColumnsDeleteRun,
    progress_cb: Option<&DownloadProgressCallback<'_>>,
) -> Result<DataDownloadRunResult, String> {
    let conn = open_source_db_conn(&prepared.source_path)?;
    let indicator_columns = list_stock_data_indicator_columns(&conn)?;
    let count = indicator_columns.len()
        + if crate::data::panel::has_values(&conn)? {
            crate::data::panel::configured_fields(&prepared.source_path)?.len()
        } else {
            0
        };

    if let Some(cb) = progress_cb {
        cb(lianghua_download::download::runner::DownloadProgress {
            phase: "delete_stock_data_indicator_columns".to_string(),
            finished: 0,
            total: count,
            current_label: None,
            message: if count == 0 {
                "原始库当前没有可删除的指标列。".to_string()
            } else {
                format!("开始删除 {} 个行情指标列，只保留基础行情列。", count)
            },
        });
    }

    with_transaction(&conn, |tx| {
        drop_stock_data_columns(tx, &indicator_columns)?;
        tx.execute_batch("DROP TABLE IF EXISTS indicator_panel_values; DROP TABLE IF EXISTS indicator_panel_state; DROP TABLE IF EXISTS indicator_panel_sessions; DROP TABLE IF EXISTS market_environment; DROP TABLE IF EXISTS market_environment_state;")
            .map_err(|e|format!("删除跨股票指标失败: {e}"))?;
        Ok(())
    })?;

    if let Some(cb) = progress_cb {
        cb(lianghua_download::download::runner::DownloadProgress {
            phase: "delete_stock_data_indicator_columns".to_string(),
            finished: count,
            total: count,
            current_label: None,
            message: format!("指标列删除完成，共删除 {} 列。", count),
        });
    }

    let status = get_data_download_status(&prepared.source_path)?;

    Ok(DataDownloadRunResult {
        action: prepared.action.clone(),
        action_label: prepared.action_label.clone(),
        elapsed_ms: 0,
        summary: DataDownloadSummary {
            success_count: count as u64,
            failed_count: 0,
            saved_rows: 0,
            concept_performance_rows: 0,
            failed_items: Vec::new(),
        },
        completion_details: Vec::new(),
        status,
    })
}

pub fn run_prepared_stock_data_indicator_columns_rebuild(
    prepared: &PreparedStockDataIndicatorColumnsRebuildRun,
    progress_cb: Option<&DownloadProgressCallback<'_>>,
) -> Result<DataDownloadRunResult, String> {
    ensure_stock_data_ready_for_derived(&prepared.source_path)?;
    ensure_default_indicator_manage_file(&prepared.source_path)?;
    let inds_cache = cache_ind_build(&prepared.source_path)?;

    let indicator_names = inds_cache
        .iter()
        .map(|item| item.name.clone())
        .collect::<Vec<_>>();
    let conn = open_source_db_conn(&prepared.source_path)?;
    let work_items = list_stock_data_indicator_work_items(&conn)?;
    if work_items.is_empty() {
        return Err("stock_data 没有可补算的行情记录。".to_string());
    }

    let report_panel = |finished: usize, total: usize, name: &str| {
        if let Some(cb) = progress_cb {
            cb(DownloadProgress {
                phase: "panel_indicators".into(),
                finished,
                total,
                current_label: Some(name.to_string()),
                message: format!("跨股票指标 {finished}/{total}：{name}"),
            });
        }
    };
    if inds_cache.is_empty() {
        let panel_days = crate::data::panel::refresh_with_progress(
            &conn,
            &prepared.source_path,
            true,
            Some(&report_panel),
        )?;
        return Ok(DataDownloadRunResult {
            action: prepared.action.clone(),
            action_label: prepared.action_label.clone(),
            elapsed_ms: 0,
            summary: DataDownloadSummary {
                success_count: panel_days as u64,
                failed_count: 0,
                saved_rows: 0,
                concept_performance_rows: 0,
                failed_items: Vec::new(),
            },
            completion_details: vec![format!(
                "跨股票指标已补算{panel_days}个交易日；没有配置逐股指标。"
            )],
            status: get_data_download_status(&prepared.source_path)?,
        });
    }

    if let Some(cb) = progress_cb {
        cb(lianghua_download::download::runner::DownloadProgress {
            phase: "rebuild_stock_data_indicator_columns".to_string(),
            finished: 0,
            total: work_items.len(),
            current_label: None,
            message: format!(
                "开始按现有行情补算 {} 组股票/复权序列的指标列。",
                work_items.len()
            ),
        });
    }

    let queue_memory = lianghua_model::resource::ByteBudget::new(32);
    let (tx, rx) =
        sync_channel(lianghua_model::resource::ResourcePlan::detect().batch(8 << 20, 16));
    let abort_tx = tx.clone();
    let source_path = prepared.source_path.clone();
    let inds_cache_for_workers = inds_cache.clone();
    let work_items_for_workers = work_items
        .chunks(lianghua_model::resource::ResourcePlan::detect().batch(2 << 20, 256))
        .map(|group| {
            conn.try_clone()
                .map(|reader_conn| (reader_conn, group.to_vec()))
                .map_err(|err| format!("克隆指标补算读取连接失败: {err}"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let compute_handle = thread::spawn(move || {
        let compute_result = work_items_for_workers.into_par_iter().try_for_each_with(
            tx,
            |sender, (reader_conn, work_group)| {
                compute_stock_data_indicator_rebuild_batch(
                    sender,
                    &queue_memory,
                    &source_path,
                    reader_conn,
                    &inds_cache_for_workers,
                    &work_group,
                )
            },
        );

        match &compute_result {
            Ok(_) => {
                let _ = abort_tx.send(StockDataIndicatorRebuildMessage::Done);
            }
            Err(err) => {
                let _ = abort_tx.send(StockDataIndicatorRebuildMessage::Abort(err.clone()));
            }
        }
        drop(abort_tx);
        compute_result
    });

    let mut updated_rows = 0_u64;
    let mut committed_rows = 0_u64;
    let mut finished_groups = 0_usize;
    let write_result =
        crate::data::bulk_write::BulkWriteSettings::run(&conn, || -> Result<(), String> {
            with_transaction(&conn, |tx| {
                ensure_indicator_columns(tx, &indicator_names)?;
                if let Some(start) = work_items.iter().map(|item| item.start_date.as_str()).min() {
                    crate::data::panel::invalidate(tx, start)?;
                }
                Ok(())
            })?;

            loop {
                reset_stock_data_indicator_stage_table(&conn, &indicator_names)?;
                let mut stage_appender = create_stock_data_indicator_stage_appender_for_columns(
                    &conn,
                    &indicator_names,
                )?;
                let mut batch_rows = 0_u64;
                let mut compute_done = false;
                let mut last_label = None;

                loop {
                    lianghua_model::task::checkpoint()?;
                    match rx.recv() {
                        Ok(StockDataIndicatorRebuildMessage::Batch(batch)) => {
                            append_stock_data_indicator_stage_rows_with_appender(
                                &mut stage_appender,
                                &indicator_names,
                                batch.ts_code.as_str(),
                                batch.adj_type,
                                &batch.trade_dates,
                                &batch.indicators,
                            )?;
                            batch_rows += batch.row_count;
                            updated_rows += batch.row_count;
                            finished_groups += 1;
                            last_label =
                                Some(format!("{} / {}", batch.ts_code, batch.adj_type_label));

                            if batch_rows >= 131_072 {
                                break;
                            }
                        }
                        Ok(StockDataIndicatorRebuildMessage::Abort(err)) => return Err(err),
                        Ok(StockDataIndicatorRebuildMessage::Done) => {
                            compute_done = true;
                            break;
                        }
                        Err(_) => {
                            return Err("指标补算计算线程未正常完成。".to_string());
                        }
                    }
                }

                stage_appender
                    .flush()
                    .map_err(|e| format!("刷新指标临时表 Appender 失败: {e}"))?;
                drop(stage_appender);
                with_transaction(&conn, |tx| {
                    flush_stock_data_indicator_stage_table(tx, &indicator_names)
                })?;
                committed_rows += batch_rows;
                if batch_rows > 0 {
                    if let Some(cb) = progress_cb {
                        cb(DownloadProgress {
                            phase: "rebuild_stock_data_indicator_columns".into(),
                            finished: finished_groups,
                            total: work_items.len(),
                            current_label: last_label,
                            message: format!(
                                "已提交 {}/{} 组，累计回写 {} 行。",
                                finished_groups,
                                work_items.len(),
                                committed_rows
                            ),
                        });
                    }
                }

                if compute_done {
                    break;
                }
            }
            Ok(())
        });

    drop(rx);
    let compute_result = match compute_handle.join() {
        Ok(result) => result,
        Err(_) => Err("指标补算线程异常退出".to_string()),
    };

    write_result.map_err(|err| {
        if committed_rows > 0 {
            format!("{err}；此前已有 {committed_rows} 行提交，重新运行指标列补算可覆盖这些行")
        } else {
            err
        }
    })?;
    compute_result?;
    if let Some(cb) = progress_cb {
        cb(DownloadProgress {
            phase: "panel_indicators".into(),
            finished: 0,
            total: 1,
            current_label: None,
            message: "补算跨股票指标。".into(),
        });
    }
    let panel_days = crate::data::panel::refresh_with_progress(
        &conn,
        &prepared.source_path,
        true,
        Some(&report_panel),
    )?;

    let status = get_data_download_status(&prepared.source_path)?;

    Ok(DataDownloadRunResult {
        action: prepared.action.clone(),
        action_label: prepared.action_label.clone(),
        elapsed_ms: 0,
        summary: DataDownloadSummary {
            success_count: work_items.len() as u64,
            failed_count: 0,
            saved_rows: updated_rows,
            concept_performance_rows: 0,
            failed_items: Vec::new(),
        },
        completion_details: vec![format!("跨股票指标已补算{panel_days}个交易日。")],
        status,
    })
}

pub fn run_prepared_panel_indicators_rebuild(
    prepared: &PreparedPanelIndicatorsRebuildRun,
    progress_cb: Option<&DownloadProgressCallback<'_>>,
) -> Result<DataDownloadRunResult, String> {
    ensure_stock_data_ready_for_derived(&prepared.source_path)?;
    ensure_default_indicator_manage_file(&prepared.source_path)?;
    let conn = open_source_db_conn(&prepared.source_path)?;

    if let Some(cb) = progress_cb {
        cb(DownloadProgress {
            phase: "panel_indicators".into(),
            finished: 0,
            total: 1,
            current_label: None,
            message: "开始单独重算市场/横截面指标（不动行情、指数及逐股指标列）。".into(),
        });
    }

    let report_panel = |finished: usize, total: usize, name: &str| {
        if let Some(cb) = progress_cb {
            cb(DownloadProgress {
                phase: "panel_indicators".into(),
                finished,
                total,
                current_label: Some(name.to_string()),
                message: format!("市场/横截面指标 {finished}/{total}：{name}"),
            });
        }
    };

    let panel_days = crate::data::panel::refresh_with_progress(
        &conn,
        &prepared.source_path,
        true,
        Some(&report_panel),
    )?;
    let status = get_data_download_status(&prepared.source_path)?;

    Ok(DataDownloadRunResult {
        action: prepared.action.clone(),
        action_label: prepared.action_label.clone(),
        elapsed_ms: 0,
        summary: DataDownloadSummary {
            success_count: panel_days as u64,
            failed_count: 0,
            saved_rows: 0,
            concept_performance_rows: 0,
            failed_items: Vec::new(),
        },
        completion_details: vec![format!(
            "市场/横截面指标已重算 {panel_days} 个交易日，未修改行情、指数及逐股指标列。"
        )],
        status,
    })
}

pub fn run_prepared_five_day_indicators_rebuild(
    prepared: &PreparedFiveDayIndicatorsRebuildRun,
    progress_cb: Option<&DownloadProgressCallback<'_>>,
) -> Result<DataDownloadRunResult, String> {
    ensure_default_indicator_manage_file(&prepared.source_path)?;

    if let Some(cb) = progress_cb {
        cb(DownloadProgress {
            phase: "five_day_indicators".into(),
            finished: 0,
            total: 1,
            current_label: None,
            message: "开始基于本地五日分钟明细离线重算五日分时指标。".into(),
        });
    }

    let (stock_count, ind_rows) =
        crate::data::five_day_intraday_data::recompute_five_day_indicators_from_db(
            &prepared.source_path,
        )?;

    if let Some(cb) = progress_cb {
        cb(DownloadProgress {
            phase: "five_day_indicators".into(),
            finished: 1,
            total: 1,
            current_label: None,
            message: format!("五日分时指标重算完成：{stock_count} 只股票，{ind_rows} 条指标记录。"),
        });
    }

    let status = get_data_download_status(&prepared.source_path)?;

    Ok(DataDownloadRunResult {
        action: prepared.action.clone(),
        action_label: prepared.action_label.clone(),
        elapsed_ms: 0,
        summary: DataDownloadSummary {
            success_count: stock_count as u64,
            failed_count: 0,
            saved_rows: ind_rows as u64,
            concept_performance_rows: 0,
            failed_items: Vec::new(),
        },
        completion_details: vec![format!(
            "已基于本地五日分钟库重算 {stock_count} 只股票、写入 {ind_rows} 条动态五日分时指标记录。"
        )],
        status,
    })
}

pub fn get_indicator_manage_page(source_path: &str) -> Result<IndicatorManagePageData, String> {
    let trimmed = source_path.trim();
    if trimmed.is_empty() {
        return Err("数据目录为空，请先到数据管理页确认当前目录".to_string());
    }

    ensure_default_indicator_manage_file(trimmed)?;
    let path = ind_toml_path(trimmed);
    let content = fs::read_to_string(&path)
        .map_err(|e| format!("读取指标配置失败: path={}, err={e}", path.display()))?;
    let defs = if content.trim().is_empty() {
        Vec::new()
    } else {
        IndsData::parse_from_text(&content)?
    };
    let items = defs
        .iter()
        .enumerate()
        .map(|(index, item)| IndicatorManageItem {
            index,
            scope: item.scope,
            name: item.name.clone(),
            expr: item.expr.clone(),
            prec: item.prec,
        })
        .collect();
    let db_compare = build_indicator_db_compare(trimmed, &defs);

    Ok(IndicatorManagePageData {
        exists: true,
        file_path: path.display().to_string(),
        items,
        db_compare,
    })
}

fn build_indicator_db_compare(
    source_path: &str,
    defs: &[crate::data::IndData],
) -> IndicatorDbCompare {
    use crate::data::{IndicatorScope, STOCK_DATA_KEY_COLUMN_DEFS, STOCK_DATA_RUNTIME_FIELDS};

    let db_path_buf = source_db_path(source_path);
    let db_path = db_path_buf.display().to_string();
    let mut compare = IndicatorDbCompare {
        db_exists: db_path_buf.exists(),
        db_path: db_path.clone(),
        stock_data_table_exists: false,
        stock_data_columns: Vec::new(),
        panel_table_exists: false,
        panel_signature_matches: None,
        panel_dirty_from: None,
        panel_session_count: 0,
        panel_min_trade_date: None,
        panel_max_trade_date: None,
        has_diff: false,
        synced_count: 0,
        missing_in_db_count: 0,
        extra_in_db_count: 0,
        changed_count: 0,
        summary: String::new(),
        error: None,
        items: Vec::new(),
    };

    if !compare.db_exists {
        for def in defs {
            let db_storage = match def.scope {
                IndicatorScope::Stock => format!("stock_data.{}", def.name),
                IndicatorScope::Market => "indicator_panel_values (ts_code='')".to_string(),
                IndicatorScope::CrossSection => {
                    "indicator_panel_values (ts_code=股票代码)".to_string()
                }
                IndicatorScope::FiveDay => {
                    "minute_intraday.db (minute_intraday_ind)".to_string()
                }
            };
            compare.items.push(IndicatorDbDiffItem {
                name: def.name.clone(),
                scope: def.scope,
                in_toml: true,
                in_db: false,
                db_storage,
                status: "missing_in_db".to_string(),
                detail: "stock_data.db 尚未创建".to_string(),
            });
        }
        compare.missing_in_db_count = compare.items.len();
        compare.has_diff = !compare.items.is_empty();
        compare.summary = if compare.items.is_empty() {
            "stock_data.db 尚未创建，ind.toml 暂无指标".to_string()
        } else {
            format!(
                "stock_data.db 尚未创建，{} 项指标尚未落库",
                compare.items.len()
            )
        };
        return compare;
    }

    let Some(db_path_str) = db_path_buf.to_str() else {
        compare.error = Some("stock_data.db 路径不是有效 UTF-8".to_string());
        compare.summary = "读取数据库结构失败".to_string();
        return compare;
    };

    let conn = match crate::data::open_db_readonly(db_path_str) {
        Ok(conn) => conn,
        Err(err) => {
            compare.error = Some(format!("打开 stock_data.db 失败: {err}"));
            compare.summary = "读取数据库结构失败".to_string();
            return compare;
        }
    };

    // 1. 读取 stock_data 表结构（含基础列与逐股指标列）
    let stock_table_exists = conn
        .query_row(
            "SELECT COUNT(*) > 0 FROM information_schema.tables WHERE table_name = 'stock_data'",
            [],
            |row| row.get::<_, bool>(0),
        )
        .unwrap_or(false);
    compare.stock_data_table_exists = stock_table_exists;

    let mut db_stock_ind_cols: Vec<String> = Vec::new();
    if stock_table_exists {
        if let Ok(mut stmt) = conn.prepare("DESCRIBE stock_data") {
            if let Ok(mut rows) = stmt.query([]) {
                while let Ok(Some(row)) = rows.next() {
                    let col_name: String = row.get(0).unwrap_or_default();
                    let col_type: String = row.get(1).unwrap_or_default();
                    let is_base = STOCK_DATA_KEY_COLUMN_DEFS
                        .iter()
                        .any(|(c, _)| col_name.eq_ignore_ascii_case(c))
                        || STOCK_DATA_RUNTIME_FIELDS
                            .iter()
                            .any(|f| col_name.eq_ignore_ascii_case(f.db_column));
                    if !is_base {
                        db_stock_ind_cols.push(col_name.clone());
                    }
                    compare.stock_data_columns.push(IndicatorDbColumnInfo {
                        name: col_name,
                        column_type: col_type,
                        is_base,
                    });
                }
            }
        }
    }

    // 2. 读取 indicator_panel_* 表结构、签名与实际已落库指标
    let panel_table_exists = crate::data::panel::has_values(&conn).unwrap_or(false);
    compare.panel_table_exists = panel_table_exists;

    let mut saved_defs_map: HashMap<String, crate::data::IndData> = HashMap::new();
    let mut db_panel_map: HashMap<String, (String, bool, bool)> = HashMap::new();
    let has_panel_defs = defs
        .iter()
        .any(|d| matches!(d.scope, IndicatorScope::Market | IndicatorScope::CrossSection));

    if panel_table_exists {
        if let Ok((version, saved_sig, dirty_from)) = conn.query_row(
            "SELECT version, signature, dirty_from FROM indicator_panel_state WHERE id = 1",
            [],
            |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, Option<String>>(2)?,
                ))
            },
        ) {
            compare.panel_dirty_from = dirty_from;
            if let Some(saved_defs) = crate::data::panel::parse_signature_definitions(&saved_sig) {
                for def in saved_defs {
                    saved_defs_map.insert(def.name.to_ascii_uppercase(), def);
                }
            }
            if let Ok(expected_sig) = crate::data::panel::config_signature(source_path, defs) {
                compare.panel_signature_matches = Some(
                    version == 1
                        && crate::data::panel::signature_matches(&saved_sig, &expected_sig),
                );
            }
        }

        if let Ok((count, min_date, max_date)) = conn.query_row(
            "SELECT COUNT(*), MIN(trade_date), MAX(trade_date) FROM indicator_panel_sessions",
            [],
            |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, Option<String>>(1)?,
                    row.get::<_, Option<String>>(2)?,
                ))
            },
        ) {
            compare.panel_session_count = count.max(0) as usize;
            compare.panel_min_trade_date = min_date;
            compare.panel_max_trade_date = max_date;
        }

        if let Ok(mut stmt) = conn.prepare(
            "SELECT name, BOOL_OR(ts_code = ''), BOOL_OR(ts_code <> '') FROM indicator_panel_values GROUP BY name ORDER BY name",
        ) {
            if let Ok(mut rows) = stmt.query([]) {
                while let Ok(Some(row)) = rows.next() {
                    let name: String = row.get(0).unwrap_or_default();
                    let has_market: bool = row.get(1).unwrap_or(false);
                    let has_cross: bool = row.get(2).unwrap_or(false);
                    db_panel_map.insert(
                        name.to_ascii_uppercase(),
                        (name, has_market, has_cross),
                    );
                }
            }
        }
    } else if has_panel_defs {
        compare.panel_signature_matches = Some(false);
    }

    // 2.5 一次性读取 minute_intraday.db 已落库的五日指标名称集合
    let five_day_db_path = crate::data::five_day_intraday_db_path(source_path);
    let mut db_five_day_names: HashMap<String, String> = HashMap::new();
    if five_day_db_path.exists() {
        if let Ok(f5_conn) = crate::data::open_db_readonly(&five_day_db_path) {
            if let Ok(mut stmt) =
                f5_conn.prepare("SELECT DISTINCT name FROM minute_intraday_ind ORDER BY name")
            {
                if let Ok(mut rows) = stmt.query([]) {
                    while let Ok(Some(row)) = rows.next() {
                        let name: String = row.get(0).unwrap_or_default();
                        if !name.is_empty() {
                            db_five_day_names.insert(name.to_ascii_uppercase(), name);
                        }
                    }
                }
            }
        }
    }

    // 3. 逐项对比 ind.toml 与库
    let mut matched_stock_cols = std::collections::HashSet::new();
    let mut matched_panel_names = std::collections::HashSet::new();
    let mut matched_five_day_names = std::collections::HashSet::new();

    for def in defs {
        let key = def.name.to_ascii_uppercase();
        match def.scope {
            IndicatorScope::Stock => {
                if let Some(actual_col) = db_stock_ind_cols
                    .iter()
                    .find(|c| c.eq_ignore_ascii_case(&def.name))
                {
                    matched_stock_cols.insert(actual_col.to_ascii_uppercase());
                    compare.items.push(IndicatorDbDiffItem {
                        name: def.name.clone(),
                        scope: IndicatorScope::Stock,
                        in_toml: true,
                        in_db: true,
                        db_storage: format!("stock_data.{actual_col}"),
                        status: "synced".to_string(),
                        detail: "stock_data 存在对应列".to_string(),
                    });
                } else {
                    compare.items.push(IndicatorDbDiffItem {
                        name: def.name.clone(),
                        scope: IndicatorScope::Stock,
                        in_toml: true,
                        in_db: false,
                        db_storage: format!("stock_data.{}", def.name),
                        status: "missing_in_db".to_string(),
                        detail: if stock_table_exists {
                            "stock_data 缺少该列，需执行「补算指标列」".to_string()
                        } else {
                            "stock_data 表尚未创建".to_string()
                        },
                    });
                }
            }
            IndicatorScope::FiveDay => {
                let in_db = db_five_day_names.contains_key(&key);
                if in_db {
                    matched_five_day_names.insert(key.clone());
                }
                compare.items.push(IndicatorDbDiffItem {
                    name: def.name.clone(),
                    scope: IndicatorScope::FiveDay,
                    in_toml: true,
                    in_db,
                    db_storage: "minute_intraday.db (minute_intraday_ind)".to_string(),
                    status: if in_db {
                        "synced".to_string()
                    } else {
                        "missing_in_db".to_string()
                    },
                    detail: if in_db {
                        "minute_intraday_ind 存在对应分时指标".to_string()
                    } else if !five_day_db_path.exists() {
                        "minute_intraday.db 尚未下载，请先执行「分钟行情同步」".to_string()
                    } else {
                        "minute_intraday.db 尚未落库该分时指标，可执行「重算五日分时指标」"
                            .to_string()
                    },
                });
            }
            IndicatorScope::Market | IndicatorScope::CrossSection => {
                let db_storage = if def.scope == IndicatorScope::Market {
                    "indicator_panel_values (ts_code='')".to_string()
                } else {
                    "indicator_panel_values (ts_code=股票代码)".to_string()
                };
                if let Some((_, has_market, has_cross)) = db_panel_map.get(&key) {
                    matched_panel_names.insert(key.clone());
                    let granularity_ok = match def.scope {
                        IndicatorScope::Market => *has_market && !*has_cross,
                        IndicatorScope::CrossSection => *has_cross && !*has_market,
                        IndicatorScope::Stock | IndicatorScope::FiveDay => false,
                    };
                    let mut diffs = Vec::new();
                    if !granularity_ok {
                        diffs.push("库中 ts_code 粒度与当前范围不一致".to_string());
                    }
                    if let Some(saved_def) = saved_defs_map.get(&key) {
                        if saved_def.scope != def.scope {
                            diffs.push(format!(
                                "范围变化（{:?} -> {:?}）",
                                saved_def.scope, def.scope
                            ));
                        }
                        if saved_def.expr.trim() != def.expr.trim() {
                            diffs.push("表达式已变更".to_string());
                        }
                        if saved_def.prec != def.prec {
                            diffs.push(format!("精度变化（{} -> {}）", saved_def.prec, def.prec));
                        }
                    } else if compare.panel_signature_matches == Some(false) {
                        diffs.push("面板签名与当前 ind.toml 不一致".to_string());
                    }

                    if !diffs.is_empty() {
                        compare.items.push(IndicatorDbDiffItem {
                            name: def.name.clone(),
                            scope: def.scope,
                            in_toml: true,
                            in_db: true,
                            db_storage,
                            status: "definition_changed".to_string(),
                            detail: format!("{}，需重算市场/横截面指标", diffs.join("；")),
                        });
                    } else {
                        compare.items.push(IndicatorDbDiffItem {
                            name: def.name.clone(),
                            scope: def.scope,
                            in_toml: true,
                            in_db: true,
                            db_storage,
                            status: "synced".to_string(),
                            detail: if compare.panel_dirty_from.is_some() {
                                "定义一致（存在待刷新交易日）".to_string()
                            } else {
                                "定义与库一致".to_string()
                            },
                        });
                    }
                } else {
                    compare.items.push(IndicatorDbDiffItem {
                        name: def.name.clone(),
                        scope: def.scope,
                        in_toml: true,
                        in_db: false,
                        db_storage,
                        status: "missing_in_db".to_string(),
                        detail: if panel_table_exists {
                            "indicator_panel_values 中无该指标数据，需重算市场/横截面指标"
                                .to_string()
                        } else {
                            "indicator_panel_values 表尚未创建，需重算市场/横截面指标".to_string()
                        },
                    });
                }
            }
        }
    }

    // 4. 库中多余项：stock_data 残留列 & indicator_panel_values 残留指标
    for col in &db_stock_ind_cols {
        if !matched_stock_cols.contains(&col.to_ascii_uppercase()) {
            compare.items.push(IndicatorDbDiffItem {
                name: col.clone(),
                scope: IndicatorScope::Stock,
                in_toml: false,
                in_db: true,
                db_storage: format!("stock_data.{col}"),
                status: "extra_in_db".to_string(),
                detail: "ind.toml 中无此逐股指标，stock_data 中为残留列".to_string(),
            });
        }
    }

    let mut extra_panels = db_panel_map
        .iter()
        .filter(|(k, _)| !matched_panel_names.contains(*k))
        .map(|(_, v)| v.clone())
        .collect::<Vec<_>>();
    extra_panels.sort_by(|a, b| a.0.cmp(&b.0));
    for (name, has_market, has_cross) in extra_panels {
        let scope = if has_market && !has_cross {
            IndicatorScope::Market
        } else {
            IndicatorScope::CrossSection
        };
        let db_storage = if has_market && !has_cross {
            "indicator_panel_values (ts_code='')".to_string()
        } else if has_cross && !has_market {
            "indicator_panel_values (ts_code=股票代码)".to_string()
        } else {
            "indicator_panel_values (混合 ts_code)".to_string()
        };
        compare.items.push(IndicatorDbDiffItem {
            name,
            scope,
            in_toml: false,
            in_db: true,
            db_storage,
            status: "extra_in_db".to_string(),
            detail: "ind.toml 中已无此面板指标，库中为残留数据".to_string(),
        });
    }

    let mut extra_five_days = db_five_day_names
        .iter()
        .filter(|(k, _)| !matched_five_day_names.contains(*k))
        .map(|(_, v)| v.clone())
        .collect::<Vec<_>>();
    extra_five_days.sort();
    for name in extra_five_days {
        compare.items.push(IndicatorDbDiffItem {
            name,
            scope: IndicatorScope::FiveDay,
            in_toml: false,
            in_db: true,
            db_storage: "minute_intraday.db (minute_intraday_ind)".to_string(),
            status: "extra_in_db".to_string(),
            detail: "ind.toml 中已无此五日分时指标，库中为残留数据，可重算清理".to_string(),
        });
    }

    for item in &compare.items {
        match item.status.as_str() {
            "synced" => compare.synced_count += 1,
            "missing_in_db" => compare.missing_in_db_count += 1,
            "extra_in_db" => compare.extra_in_db_count += 1,
            "definition_changed" => compare.changed_count += 1,
            _ => {}
        }
    }

    compare.has_diff = compare.missing_in_db_count > 0
        || compare.extra_in_db_count > 0
        || compare.changed_count > 0
        || compare.panel_signature_matches == Some(false)
        || compare.panel_dirty_from.is_some();

    if !compare.has_diff {
        compare.summary = format!(
            "ind.toml 与数据库完全一致（共 {} 项）",
            compare.synced_count
        );
    } else {
        let mut parts = Vec::new();
        if compare.missing_in_db_count > 0 {
            parts.push(format!("库中缺失 {} 项", compare.missing_in_db_count));
        }
        if compare.changed_count > 0 {
            parts.push(format!("定义变更 {} 项", compare.changed_count));
        }
        if compare.extra_in_db_count > 0 {
            parts.push(format!("库中多余 {} 项", compare.extra_in_db_count));
        }
        if compare.panel_signature_matches == Some(false) && compare.changed_count == 0 {
            parts.push("面板签名不一致".to_string());
        }
        if let Some(dirty) = &compare.panel_dirty_from {
            parts.push(format!("面板待刷新起点 {dirty}"));
        }
        compare.summary = format!("存在差异：{}", parts.join("，"));
    }

    compare
}

fn ensure_default_indicator_manage_file(source_path: &str) -> Result<(), String> {
    let path = ind_toml_path(source_path);
    if path.exists() {
        let content = fs::read_to_string(&path)
            .map_err(|e| format!("读取指标配置失败: path={}, err={e}", path.display()))?;
        if !content.trim().is_empty() {
            return Ok(());
        }
    } else if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            fs::create_dir_all(parent)
                .map_err(|e| format!("创建指标配置目录失败: path={}, err={e}", parent.display()))?;
        }
    }

    let text = build_indicator_manage_toml(
        &(|| -> Vec<IndicatorManageDraft> {
            vec![
                IndicatorManageDraft {
                    scope: crate::data::IndicatorScope::Stock,
                    name: "J".to_string(),
                    expr: (r#"RSV1 := RSV(C, H, L, 9);
K1 := SMA(RSV1, 3, 1);
D1 := SMA(K1, 3, 1);
3 * K1 - 2 * D1;"#)
                        .to_string(),
                    prec: 2,
                },
                IndicatorManageDraft {
                    scope: crate::data::IndicatorScope::Stock,
                    name: "ER".to_string(),
                    expr: (r#"N := 20;
(C - REF(C, N)) / SUM(ABS(C - REF(C, 1)), N);"#)
                        .to_string(),
                    prec: 6,
                },
            ]
        })(),
        None,
    )?;
    fs::write(&path, text)
        .map_err(|e| format!("写入默认指标配置失败: path={}, err={e}", path.display()))?;
    Ok(())
}

fn build_indicator_manage_toml(
    items: &[IndicatorManageDraft],
    source_path: Option<&str>,
) -> Result<String, String> {
    let normalized_items = items
        .iter()
        .map(|item| {
            let name = item.name.trim().to_ascii_uppercase();
            let expr = item.expr.trim().to_string();
            if name.is_empty() {
                return Err("指标名称不能为空".to_string());
            }
            if expr.is_empty() {
                return Err(format!("指标 {name} 的表达式不能为空"));
            }

            Ok(IndicatorManageFileItem {
                scope: item.scope,
                name,
                expr,
                prec: item.prec,
            })
        })
        .collect::<Result<Vec<_>, _>>()?;

    let text = toml::to_string_pretty(&IndicatorManageFile {
        version: 1,
        ind: normalized_items,
    })
    .map_err(|e| format!("序列化指标配置失败: {e}"))?;

    let parsed_items = IndsData::parse_from_text(&text)?;
    crate::data::panel::validate_definitions_with_source(&parsed_items, source_path)?;

    Ok(text)
}

pub fn save_indicator_manage_page(
    source_path: &str,
    items: Vec<IndicatorManageDraft>,
) -> Result<IndicatorManagePageData, String> {
    let trimmed = source_path.trim();
    if trimmed.is_empty() {
        return Err("数据目录为空，请先到数据管理页确认当前目录".to_string());
    }

    let path = ind_toml_path(trimmed);
    let text = build_indicator_manage_toml(&items, Some(trimmed))?;
    fs::write(&path, text)
        .map_err(|e| format!("写入指标配置失败: path={}, err={e}", path.display()))?;
    get_indicator_manage_page(trimmed)
}

#[cfg(test)]
mod tests {
    use std::{
        fs::{create_dir_all, remove_dir_all},
        path::{Path, PathBuf},
        time::{SystemTime, UNIX_EPOCH},
    };

    use duckdb::{Connection, params};

    use super::*;

    fn temp_dir_path(prefix: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system time")
            .as_nanos();
        std::env::temp_dir().join(format!("{prefix}_{nanos}"))
    }

    #[test]
    fn pending_repair_remains_available_when_all_qfq_history_was_deleted() {
        let source_dir = temp_dir_path("empty-pending-repair");
        fs::create_dir_all(&source_dir).unwrap();
        let source = source_dir.to_str().unwrap();
        crate::data::download_data::init_stock_data_db(source_db_path(source).to_str().unwrap())
            .unwrap();
        let conn = Connection::open(source_db_path(source)).unwrap();
        conn.execute_batch("CREATE TABLE pending_stock_repair (ts_code VARCHAR PRIMARY KEY, start_date VARCHAR, end_date VARCHAR); INSERT INTO pending_stock_repair VALUES ('000001.SZ', '20110104', '20260106')").unwrap();
        conn.execute(
            "INSERT INTO stock_data (ts_code, trade_date, adj_type) VALUES ('000001.SH', '20260107', 'ind')",
            [],
        )
        .unwrap();
        fs::write(stock_list_path(source), "ts_code,symbol,name,area,industry,list_date,trade_date\n000001.SZ,1,A,,,19900101,20260106\n").unwrap();
        let status = get_data_download_status(source).unwrap();
        assert_eq!(status.source_db.row_count, 0);
        assert_eq!(status.source_db.max_trade_date, None);
        assert_eq!(status.planned_action, "first-download");
        assert!(status.missing_stock_repair.ready);
        assert_eq!(status.missing_stock_repair.missing_count, 1);
        assert_eq!(
            status.missing_stock_repair.suggested_start_date.as_deref(),
            Some("20110104")
        );
        assert_eq!(
            status.missing_stock_repair.suggested_end_date.as_deref(),
            Some("20260106")
        );
        drop(conn);
        fs::remove_dir_all(source_dir).unwrap();
    }

    #[test]
    fn daily_target_uses_previous_trade_date_before_close_and_today_after_close() {
        let trade_dates = vec!["20260825".to_string(), "20260826".to_string()];

        assert_eq!(
            resolve_daily_target_trade_date(&trade_dates, "20260826", 1559).as_deref(),
            Some("20260825")
        );
        assert_eq!(
            resolve_daily_target_trade_date(&trade_dates, "20260826", 1600).as_deref(),
            Some("20260826")
        );
        assert_eq!(
            resolve_daily_target_trade_date(&trade_dates, "20260827", 1200).as_deref(),
            Some("20260826")
        );
    }

    #[test]
    fn qfq_range_ignores_newer_index_rows() {
        let source_dir = temp_dir_path("lianghua_data_download_qfq_range");
        create_dir_all(&source_dir).expect("create temp dir");
        (|source_dir: &Path, rows: &[(&str, &str, &str)]| {
            let db_path = source_db_path(source_dir.to_str().expect("utf8 path"));
            let conn = Connection::open(db_path).expect("open source db");
            conn.execute(
                r#"
            CREATE TABLE stock_data (
                ts_code VARCHAR,
                trade_date VARCHAR,
                adj_type VARCHAR
            )
            "#,
                [],
            )
            .expect("create stock_data");
            let mut app = conn.appender("stock_data").expect("appender stock_data");
            for (ts_code, trade_date, adj_type) in rows {
                app.append_row(params![ts_code, trade_date, adj_type])
                    .expect("append stock row");
            }
            app.flush().expect("flush stock rows");
        })(
            &source_dir,
            &[
                ("000001.SZ", "20240102", "qfq"),
                ("000002.SZ", "20240102", "qfq"),
                ("000001.SH", "20240103", "ind"),
            ],
        );

        let source_path = source_dir.to_str().expect("utf8 path");
        let db_path = source_db_path(source_path);
        let writer = Connection::open(&db_path).unwrap();
        writer
            .execute_batch("INSERT INTO stock_data VALUES ('000003.SZ','20240102','qfq')")
            .unwrap();
        let database_before = fs::read(&db_path).unwrap();
        let wal_path = db_path.with_extension("db.wal");
        let wal_before = fs::read(&wal_path).unwrap();
        let source_qfq = query_stock_data_adj_type_range(source_path, "qfq").expect("qfq range");
        let source_all =
            query_trade_date_range(&source_db_path(source_path), "stock_data.db", "stock_data")
                .expect("source all range");

        assert_eq!(source_all.max_trade_date.as_deref(), Some("20240103"));
        assert_eq!(source_qfq.max_trade_date.as_deref(), Some("20240102"));

        assert_eq!(source_qfq.row_count, 3);
        // 状态查询读取未落盘的行情，但不代替仍活跃的写实例 checkpoint。
        assert_eq!(database_before, fs::read(&db_path).unwrap());
        assert_eq!(wal_before, fs::read(&wal_path).unwrap());
        drop(writer);
        let _ = remove_dir_all(source_dir);
    }

    #[test]
    fn indicator_rebuild_uses_persisted_moneyflow_columns() {
        let source_dir = temp_dir_path("lianghua_indicator_rebuild_moneyflow");
        create_dir_all(&source_dir).expect("create temp dir");
        let source_path = source_dir.to_str().expect("utf8 path");
        let db_path = source_db_path(source_path);
        crate::data::download_data::init_stock_data_db(
            db_path.to_str().expect("utf8 database path"),
        )
        .expect("init stock data");
        let conn = Connection::open(&db_path).expect("open stock data");
        crate::data::download_data::insert_pro_bar_rows(
            &conn,
            AdjType::Qfq,
            &[lianghua_download::download::ProBarRow {
                ts_code: "000001.SZ".to_string(),
                trade_date: "20240102".to_string(),
                open: 10.0,
                high: 10.5,
                low: 9.8,
                close: 10.2,
                pre_close: 10.0,
                change: 0.2,
                pct_chg: 2.0,
                vol: 1000.0,
                amount: 10000.0,
                turnover_rate: Some(1.2),
                volume_ratio: None,
                moneyflow: Some(lianghua_download::download::MoneyflowRow {
                    ts_code: "000001.SZ".to_string(),
                    trade_date: "20240102".to_string(),
                    b_sm_v: Some(1.0),
                    s_sm_v: Some(3.0),
                    b_md_v: Some(5.0),
                    s_md_v: Some(7.0),
                    b_lg_v: Some(9.0),
                    s_lg_v: Some(11.0),
                    b_elg_v: Some(13.0),
                    s_elg_v: Some(15.0),
                    net_mf_v: Some(17.0),
                    b_sm_a: Some(100.0),
                    s_sm_a: None,
                    b_md_a: Some(100.2),
                    s_md_a: Some(100.3),
                    b_lg_a: Some(100.4),
                    s_lg_a: Some(100.5),
                    b_elg_a: Some(100.6),
                    s_elg_a: Some(100.7),
                    net_mf_a: Some(100.8),
                }),
            }],
        )
        .expect("insert stock data");
        fs::write(
            ind_toml_path(source_path),
            r#"
            version = 1

            [[ind]]
            name = "FLOW_SUM"
            expr = "B_SM_V + NET_MF_V + B_LG_A + NET_MF_A"
            prec = 2
            "#,
        )
        .expect("write indicator config");

        let cache = cache_ind_build(source_path).expect("build indicator cache");
        let work_items = list_stock_data_indicator_work_items(&conn).expect("list work items");
        let (sender, receiver) = sync_channel(1);
        compute_stock_data_indicator_rebuild_batch(
            &sender,
            &lianghua_model::resource::ByteBudget::new(32),
            source_path,
            conn.try_clone().expect("clone reader connection"),
            &cache,
            &work_items,
        )
        .expect("compute rebuilt indicators");

        let StockDataIndicatorRebuildMessage::Batch(batch) =
            receiver.recv().expect("receive rebuilt indicators")
        else {
            panic!("expected rebuilt indicator batch");
        };
        assert_eq!(batch.trade_dates, vec!["20240102".to_string()]);
        assert_eq!(batch.indicators.get("FLOW_SUM"), Some(&vec![Some(219.2)]));

        drop(receiver);
        drop(conn);
        let prepared = PreparedStockDataIndicatorColumnsRebuildRun {
            source_path: source_path.to_string(),
            action: "rebuild-stock-data-indicator-columns".to_string(),
            action_label: "指标列补算".to_string(),
        };
        let result = run_prepared_stock_data_indicator_columns_rebuild(&prepared, None)
            .expect("rebuild indicator columns");
        assert_eq!(result.summary.saved_rows, 1);
        let conn = Connection::open(&db_path).expect("reopen stock data");
        let value: Option<f64> = conn
            .query_row("SELECT FLOW_SUM FROM stock_data", [], |row| row.get(0))
            .expect("read rebuilt indicator");
        assert_eq!(value, Some(219.2));
        drop(conn);
        let _ = remove_dir_all(source_dir);
    }

    #[test]
    fn dragon_tiger_status_reports_both_table_counts() {
        let source_dir = temp_dir_path("lianghua_data_download_dragon_tiger_status");
        let source_path = source_dir.to_str().expect("utf8 path");
        let conn = crate::data::dragon_tiger_data::open_dragon_tiger_db(source_path)
            .expect("open dragon tiger db");
        conn.execute(
            "INSERT INTO top_list (trade_date, ts_code, name, reason) VALUES (?, ?, ?, ?)",
            params!["20260724", "000011.SZ", "深物业A", "测试原因"],
        )
        .expect("insert top_list");
        conn.execute(
            "INSERT INTO top_inst (trade_date, ts_code, exalter, side, reason) VALUES (?, ?, ?, ?, ?)",
            params!["20260724", "000011.SZ", "测试营业部", "0", "测试原因"],
        )
        .expect("insert top_inst");
        conn.execute(
            "INSERT INTO dragon_tiger_sync_log (trade_date, top_list_row_count, top_inst_row_count) VALUES (?, ?, ?)",
            params!["20260724", 1_i64, 1_i64],
        )
        .expect("insert sync log");
        drop(conn);

        let status = query_dragon_tiger_db_status(source_path).expect("query status");
        assert!(status.exists);
        assert_eq!(status.min_trade_date.as_deref(), Some("20260724"));
        assert_eq!(status.max_trade_date.as_deref(), Some("20260724"));
        assert_eq!(status.synced_trade_dates, 1);
        assert_eq!(status.top_list_rows, 1);
        assert_eq!(status.top_inst_rows, 1);

        let _ = remove_dir_all(source_dir);
    }

    #[test]
    fn indicator_manage_page_creates_default_indicator_config_when_missing() {
        let source_dir = temp_dir_path("lianghua_indicator_default");
        let source_path = source_dir.to_str().expect("utf8 path");

        let page = get_indicator_manage_page(source_path).expect("indicator page");

        assert!(ind_toml_path(source_path).exists());
        assert!(page.exists);
        assert!(!page.items.is_empty());
        assert!(
            page.items
                .iter()
                .all(|item| !item.name.trim().is_empty() && !item.expr.trim().is_empty())
        );
        let compiled = cache_ind_build(source_path).expect("default indicators should compile");
        assert_eq!(compiled.len(), page.items.len());

        let _ = remove_dir_all(source_dir);
    }

    #[test]
    fn indicator_manage_page_fills_default_indicator_config_when_empty() {
        let source_dir = temp_dir_path("lianghua_indicator_empty_default");
        create_dir_all(&source_dir).expect("create temp dir");
        fs::write(ind_toml_path(source_dir.to_str().expect("utf8 path")), "\n")
            .expect("write empty ind file");
        let source_path = source_dir.to_str().expect("utf8 path");

        let page = get_indicator_manage_page(source_path).expect("indicator page");

        assert!(page.exists);
        assert!(!page.items.is_empty());
        assert!(cache_ind_build(source_path).is_ok());

        let _ = remove_dir_all(source_dir);
    }

    #[test]
    fn indicator_db_compare_detects_missing_extra_and_changed() {
        let source_dir = temp_dir_path("lianghua_indicator_db_compare");
        create_dir_all(&source_dir).expect("create temp dir");
        let source_path = source_dir.to_str().expect("utf8 path");

        fs::write(
            ind_toml_path(source_path),
            r#"version = 1

[[ind]]
scope = "stock"
name = "J"
expr = "C"
prec = 2

[[ind]]
scope = "stock"
name = "NEW_STK"
expr = "C / O"
prec = 4

[[ind]]
scope = "market"
name = "MKT_A"
expr = "CS_MEAN(PCT_CHG, 1)"
prec = 4

[[ind]]
scope = "cross_section"
name = "CS_NEW"
expr = "CS_RANK(PCT_CHG)"
prec = 4
"#,
        )
        .expect("write ind.toml");

        crate::data::download_data::init_stock_data_db(
            source_db_path(source_path).to_str().expect("utf8 db path"),
        )
        .expect("init stock_data.db");
        let conn = Connection::open(source_db_path(source_path)).expect("open db");
        conn.execute_batch(
            r#"
            ALTER TABLE stock_data ADD COLUMN "J" DOUBLE;
            ALTER TABLE stock_data ADD COLUMN "OLD_STK" DOUBLE;
            CREATE TABLE indicator_panel_values(name VARCHAR, ts_code VARCHAR, trade_date VARCHAR, value DOUBLE);
            CREATE TABLE indicator_panel_sessions(trade_date VARCHAR PRIMARY KEY);
            CREATE TABLE indicator_panel_state(id INTEGER PRIMARY KEY, version INTEGER, signature VARCHAR, dirty_from VARCHAR);
            INSERT INTO indicator_panel_sessions VALUES ('20250102'), ('20250103');
            INSERT INTO indicator_panel_values VALUES
              ('MKT_A', '', '20250102', 1.2),
              ('MKT_OLD', '', '20250102', 0.5);
            "#,
        )
        .expect("seed db");
        let old_sig = crate::data::panel::config_signature(
            source_path,
            &[crate::data::IndData {
                scope: crate::data::IndicatorScope::Market,
                name: "MKT_A".to_string(),
                expr: "CS_MEDIAN(PCT_CHG, 1)".to_string(),
                prec: 4,
            }],
        )
        .expect("old sig");
        conn.execute(
            "INSERT INTO indicator_panel_state VALUES (1, 1, ?, NULL)",
            params![old_sig],
        )
        .expect("insert panel state");
        drop(conn);

        let page = get_indicator_manage_page(source_path).expect("get page");
        let cmp = &page.db_compare;
        assert!(cmp.db_exists);
        assert!(cmp.stock_data_table_exists);
        assert!(cmp.panel_table_exists);
        assert_eq!(cmp.panel_signature_matches, Some(false));
        assert_eq!(cmp.panel_session_count, 2);
        assert!(cmp.has_diff);
        assert_eq!(cmp.synced_count, 1);
        assert_eq!(cmp.missing_in_db_count, 2);
        assert_eq!(cmp.changed_count, 1);
        assert_eq!(cmp.extra_in_db_count, 2);

        let status_of = |name: &str| {
            cmp.items
                .iter()
                .find(|it| it.name == name)
                .map(|it| it.status.as_str())
        };
        assert_eq!(status_of("J"), Some("synced"));
        assert_eq!(status_of("NEW_STK"), Some("missing_in_db"));
        assert_eq!(status_of("OLD_STK"), Some("extra_in_db"));
        assert_eq!(status_of("MKT_A"), Some("definition_changed"));
        assert_eq!(status_of("CS_NEW"), Some("missing_in_db"));
        assert_eq!(status_of("MKT_OLD"), Some("extra_in_db"));

        let _ = remove_dir_all(source_dir);
    }
}
