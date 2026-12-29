mod cloud_sync_bridge;
mod data_download_bridge;
mod data_source_session;
mod managed_source_bridge;
mod research_bridge;
mod task_control;
mod warehouse;
mod watch_bridge;
#[cfg(target_os = "android")]
mod watch_market;

use std::{
    fs,
    io::{Read, Seek, Write},
    path::{Path, PathBuf},
    str::FromStr,
    time::Instant,
};

fn decode_percent_encoded_path(raw: &str) -> String {
    if !raw.contains('%') {
        return raw.to_string();
    }

    let input = raw.as_bytes();
    let mut bytes = Vec::with_capacity(input.len());
    let mut i = 0;
    while i < input.len() {
        if input[i] == b'%' && i + 2 < input.len() {
            let hi = hex_val(input[i + 1]);
            let lo = hex_val(input[i + 2]);
            if let (Some(hi), Some(lo)) = (hi, lo) {
                bytes.push(hi << 4 | lo);
                i += 3;
                continue;
            }
        }
        bytes.push(input[i]);
        i += 1;
    }

    String::from_utf8(bytes).unwrap_or_else(|_| raw.to_string())
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'A'..=b'F' => Some(b - b'A' + 10),
        b'a'..=b'f' => Some(b - b'a' + 10),
        _ => None,
    }
}

use lianghua_app_chart as chart;
use lianghua_app_data as data;
use lianghua_app_expression as expression;
use lianghua_app_facade as facade;
use lianghua_app_market as market;
use lianghua_app_strategy as strategy;
use lianghua_app_strategy::stock_pick::{
    run_concept_stock_pick as core_run_concept_stock_pick,
    StockPickResultData as ConceptStockPickResultData,
};
use lianghua_app_strategy::stock_pick::{
    run_expression_stock_pick as core_run_expression_stock_pick,
    validate_expression_stock_pick_template_expression as core_validate_expression_stock_pick_template_expression,
    ExpressionStockPickTemplateValidationData,
    StockPickResultData as ExpressionStockPickResultData,
};
use serde::{Deserialize, Serialize};
use tauri::Emitter;
use tauri_plugin_fs::{FilePath, FsExt};
use zip::{write::SimpleFileOptions, CompressionMethod, ZipWriter};
use {
    chart::indicator_settings::{
        get_chart_indicator_settings as core_get_chart_indicator_settings,
        save_chart_indicator_settings as core_save_chart_indicator_settings,
        validate_chart_indicator_settings as core_validate_chart_indicator_settings,
        ChartIndicatorSettingsPayload, ChartIndicatorValidationResult,
    },
    data::download::get_data_download_status as core_get_data_download_status,
    data::viewer::{list_stock_lookup_rows as core_list_stock_lookup_rows, StockLookupRow},
    expression::{
        get_expression_capabilities as core_get_expression_capabilities, ExpressionCapabilitiesData,
    },
    facade::cyq_chen::{
        activate_cyq_chen_strategy_backup as core_activate_cyq_chen_strategy_backup,
        auto_backup_cyq_chen_strategy_file_on_entry as core_auto_backup_cyq_chen_strategy_file_on_entry,
        backup_cyq_chen_strategy_file as core_backup_cyq_chen_strategy_file,
        check_cyq_chen_strategy_file_draft as core_check_cyq_chen_strategy_file_draft,
        create_empty_cyq_chen_strategy_backup as core_create_empty_cyq_chen_strategy_backup,
        delete_cyq_chen_strategy_backup as core_delete_cyq_chen_strategy_backup,
        get_cyq_chen_strategy_backup_diff as core_get_cyq_chen_strategy_backup_diff,
        get_cyq_chen_strategy_page as core_get_cyq_chen_strategy_page,
        import_cyq_chen_strategy_backup_from_text as core_import_cyq_chen_strategy_backup_from_text,
        run_cyq_chen_single_stock_test as core_run_cyq_chen_single_stock_test,
        save_cyq_chen_strategy_file as core_save_cyq_chen_strategy_file, CyqChenSingleStockData,
        CyqChenSingleStockRequest, CyqChenStrategyBackupDiff, CyqChenStrategyFileDraft,
        CyqChenStrategyFileExportResult, CyqChenStrategyPageData,
    },
    facade::details::{
        get_index_detail_kline as core_get_index_detail_kline,
        get_stock_detail_cyq as core_get_stock_detail_cyq,
        get_stock_detail_intraday as core_get_stock_detail_intraday,
        get_stock_detail_kline_indicators as core_get_stock_detail_kline_indicators,
        get_stock_detail_overview as core_get_stock_detail_overview,
        get_stock_detail_page as core_get_stock_detail_page,
        get_stock_detail_prev_opportunities as core_get_stock_detail_prev_opportunities,
        get_stock_detail_realtime as core_get_stock_detail_realtime, IndexDetailKlineData,
        StockDetailCyqData, StockDetailKlineIndicatorsData, StockDetailOverviewData,
        StockDetailPageData, StockDetailPrevOpportunitiesData, StockDetailRealtimeData,
    },
    market::all_market_monitor::{
        get_all_market_monitor_snapshot as core_get_all_market_monitor_snapshot,
        AllMarketMonitorSnapshotData,
    },
    market::dragon_tiger::{
        get_dragon_tiger_market_data as core_get_dragon_tiger_market_data,
        get_dragon_tiger_seat_statistics as core_get_dragon_tiger_seat_statistics,
        get_dragon_tiger_stock_detail as core_get_dragon_tiger_stock_detail, DragonTigerMarketData,
        DragonTigerSeatStatisticsData, DragonTigerStockDetailData,
    },
    market::intraday_monitor::{
        validate_intraday_monitor_template_expression as core_validate_intraday_monitor_template_expression,
        IntradayMonitorTemplate, IntradayMonitorTemplateValidationData,
    },
    market::watch_observe::{
        hydrate_watch_observe_rows as core_hydrate_watch_observe_rows,
        list_watch_observe_indices as core_list_watch_observe_indices,
        list_watch_observe_reference_dates as core_list_watch_observe_reference_dates,
        normalize_trade_date as core_normalize_watch_observe_trade_date,
        normalize_ts_code as core_normalize_watch_observe_ts_code,
        refresh_watch_observe_rows as core_refresh_watch_observe_rows,
        resolve_current_watch_date as core_resolve_current_watch_observe_date,
        WatchObserveIndexRow, WatchObserveRow as CoreWatchObserveRow, WatchObserveSnapshotData,
        WatchObserveStoredRow,
    },
    strategy::manage::{
        check_strategy_manage_rule_draft as core_check_strategy_manage_rule_draft,
        create_strategy_manage_rule as core_create_strategy_manage_rule,
        get_strategy_manage_page as core_get_strategy_manage_page,
        remove_strategy_manage_rules as core_remove_strategy_manage_rules,
        save_strategy_manage_raw_toml as core_save_strategy_manage_raw_toml,
        set_strategy_manage_rule_enabled as core_set_strategy_manage_rule_enabled,
        update_strategy_manage_rule as core_update_strategy_manage_rule, StrategyManagePageData,
        StrategyManageRuleDraft,
    },
    strategy::overview::{
        get_strategy_trigger_overview_page as core_get_strategy_trigger_overview_page,
        get_trigger_trade_date_options as core_get_trigger_trade_date_options,
        StrategyTriggerOverviewPageData,
    },
    strategy::ranking_compute::{
        get_ranking_compute_status as core_get_ranking_compute_status,
        preview_ranking_score_calculation_warnings as core_preview_ranking_score_calculation_warnings,
        run_concept_performance_compute as core_run_concept_performance_compute,
        run_cyq_chen_compute_with_range_and_progress as core_run_cyq_chen_compute,
        run_cyq_compute_with_range_and_progress as core_run_cyq_compute,
        run_ranking_score_calculation as core_run_ranking_score_calculation,
        ConceptPerformanceComputeResult, CyqChenComputeResult, CyqComputeResult,
        RankComputeRunResult, RankComputeStatus,
    },
    strategy::statistics::{
        get_market_analysis as core_get_market_analysis,
        get_market_contribution as core_get_market_contribution,
        get_market_panel_config as core_get_market_panel_config,
        get_market_state_panel as core_get_market_state_panel,
        reset_market_panel_config as core_reset_market_panel_config,
        save_market_panel_config as core_save_market_panel_config,
        save_market_panel_config_structured as core_save_market_panel_config_structured,
        MarketAnalysisData, MarketContributionData, MarketPanelConfig, MarketPanelConfigData,
        MarketStatePanelData,
    },
    strategy::stock_pick::{
        get_stock_pick_options as core_get_stock_pick_options, StockPickOptionsData,
    },
    strategy::trigger_similarity::{
        get_strategy_trigger_similarity_page as core_get_strategy_trigger_similarity_page,
        list_strategy_trigger_similarity_benchmark_index_codes as core_list_strategy_trigger_similarity_benchmark_index_codes,
        ranking::{
            get_strategy_trigger_similarity_ranking_page as core_get_strategy_trigger_similarity_ranking_page,
            get_strategy_trigger_similarity_ranking_progress as core_get_strategy_trigger_similarity_ranking_progress,
            run_strategy_trigger_similarity_ranking as core_run_strategy_trigger_similarity_ranking,
            run_strategy_trigger_similarity_ranking_range as core_run_strategy_trigger_similarity_ranking_range,
            StrategyTriggerRankingBatchResult, StrategyTriggerRankingPageData,
            StrategyTriggerRankingProgress,
        },
        StrategyTriggerSimilarityPageData,
    },
};

struct SimilarityDisplaySleepInhibitor(Option<tokio::sync::oneshot::Sender<()>>);

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct DownloadComputeOverview {
    source_path: String,
    download_status: data::download::DataDownloadStatus,
    ranking_status: RankComputeStatus,
    ranking_strategy_changed: bool,
    similarity_benchmark_codes: Vec<String>,
}

impl SimilarityDisplaySleepInhibitor {
    fn acquire() -> Self {
        #[cfg(target_os = "linux")]
        {
            use std::process::Stdio;

            let child = tokio::process::Command::new("systemd-inhibit")
                .args([
                    "--what=idle:sleep",
                    "--who=lianghua",
                    "--why=走势相似度正在计算",
                    "--mode=block",
                    "sleep",
                    "infinity",
                ])
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::inherit())
                .kill_on_drop(true)
                .spawn();
            match child {
                Ok(mut child) => {
                    let (release, released) = tokio::sync::oneshot::channel();
                    tauri::async_runtime::spawn(async move {
                        tokio::select! {
                            status = child.wait() => {
                                log::warn!("相似度计算的防休眠进程提前退出，仍将继续计算: {status:?}");
                            }
                            _ = released => {
                                if let Err(error) = child.kill().await {
                                    log::warn!("释放相似度计算防休眠进程失败: {error}");
                                }
                            }
                        }
                    });
                    return Self(Some(release));
                }
                Err(error) => log::warn!("无法临时阻止系统息屏，仍将继续相似度计算: {error}"),
            }
        }
        Self(None)
    }
}

impl Drop for SimilarityDisplaySleepInhibitor {
    fn drop(&mut self) {
        if let Some(release) = self.0.take() {
            let _ = release.send(());
        }
    }
}

use data_download_bridge::{
    check_databases, get_data_download_status, get_indicator_manage_page, repair_database_issues,
    run_company_fundamentals_download, run_concept_most_related_repair, run_data_download,
    run_dragon_tiger_download, run_five_day_indicators_rebuild, run_five_day_intraday_download,
    run_missing_stock_repair, run_panel_indicators_rebuild,
    run_shareholder_count_download, run_stock_data_indicator_columns_delete,
    run_stock_data_indicator_columns_rebuild, run_ths_concept_download, save_indicator_manage_page,
};
use managed_source_bridge::{
    activate_managed_strategy_backup, allow_import_path,
    auto_backup_managed_active_strategy_on_entry, backup_managed_active_strategy,
    copy_import_file_to_appdata, create_managed_empty_strategy_backup,
    delete_managed_cyq_chen_storage, delete_managed_result_db, delete_managed_strategy_backup,
    export_managed_source_directory, export_managed_source_directory_mobile,
    export_managed_source_file, export_managed_strategy_backup_file,
    export_managed_strategy_bundle, get_managed_strategy_assets_status,
    get_managed_strategy_backup_diff, import_managed_source_zip, import_managed_strategy_backup,
    preview_managed_source_dataset, update_managed_strategy_backup_description,
};

#[cfg(target_os = "android")]
use jni::{objects::JObject, sys::jboolean, JNIEnv};

#[cfg(target_os = "android")]
use rustls_platform_verifier;
use tauri::Manager;

const CHIP_CHANGE_BACKUP_DIR_NAME: &str = "chip_change_rule_backups";
const CHIP_CHANGE_RULE_FILE_NAME: &str = "chip_change_rule.toml";

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct CyqChenStrategyBundleExportResult {
    exported_path: String,
    backup_count: usize,
    includes_active_strategy: bool,
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct RankingComputeProgressEventPayload {
    download_id: String,
    phase: String,
    action: String,
    action_label: String,
    elapsed_ms: u64,
    finished: u64,
    total: u64,
    current_label: Option<String>,
    message: String,
}

fn emit_ranking_compute_progress_event(
    app: &tauri::AppHandle,
    payload: RankingComputeProgressEventPayload,
) {
    if let Err(emit_error) = app.emit("data-download-status", payload) {
        log::warn!(
            "failed to emit ranking compute progress event: {}",
            emit_error
        );
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct WatchObserveUpsertPayload {
    ts_code: String,
    name: Option<String>,
    #[serde(default, alias = "addedDate")]
    watch_date: Option<String>,
    tag: Option<String>,
    concept: Option<String>,
    #[serde(default, alias = "tradeDate")]
    marked_date: Option<String>,
}

#[cfg(target_os = "android")]
fn init_rustls_platform_verifier_impl(mut env: JNIEnv, activity: JObject) -> jboolean {
    if let Err(error) = warehouse::set_android_activity(&mut env, &activity) {
        eprintln!("登记 Android Activity 失败: {error}");
        return 0;
    }
    match rustls_platform_verifier::android::init_hosted(&mut env, activity) {
        Ok(()) => 1,
        Err(error) => {
            eprintln!("初始化 rustls-platform-verifier 失败: {error}");
            0
        }
    }
}

#[cfg(target_os = "android")]
#[allow(non_snake_case)]
#[no_mangle]
pub extern "system" fn Java_com_lmingyuanl_lianghua_MainActivity_initRustlsPlatformVerifier(
    env: JNIEnv,
    activity: JObject,
) -> jboolean {
    init_rustls_platform_verifier_impl(env, activity)
}

#[cfg(target_os = "android")]
#[allow(non_snake_case)]
#[no_mangle]
pub extern "system" fn Java_com_mingyuan_lianghua_MainActivity_initRustlsPlatformVerifier(
    env: JNIEnv,
    activity: JObject,
) -> jboolean {
    init_rustls_platform_verifier_impl(env, activity)
}

fn resolve_watch_observe_storage_path(
    app: &tauri::AppHandle,
) -> Result<std::path::PathBuf, String> {
    app.path()
        .resolve("watch_observe.json", tauri::path::BaseDirectory::AppData)
        .map_err(|error| error.to_string())
}

fn read_watch_observe_storage(
    app: &tauri::AppHandle,
) -> Result<Vec<WatchObserveStoredRow>, String> {
    let path = resolve_watch_observe_storage_path(app)?;
    if !path.exists() {
        return Ok(Vec::new());
    }

    let raw = fs::read_to_string(&path).map_err(|error| error.to_string())?;
    if raw.trim().is_empty() {
        return Ok(Vec::new());
    }

    serde_json::from_str(&raw).map_err(|error| format!("解析自选观察存储失败: {error}"))
}

fn normalize_watch_observe_upsert_payload(
    row: WatchObserveUpsertPayload,
) -> Result<WatchObserveStoredRow, String> {
    let ts_code = core_normalize_watch_observe_ts_code(&row.ts_code)
        .ok_or_else(|| "自选代码无效".to_string())?;
    let watch_date = row
        .watch_date
        .as_deref()
        .and_then(core_normalize_watch_observe_trade_date)
        .unwrap_or_default();
    let marked_date = row
        .marked_date
        .as_deref()
        .and_then(core_normalize_watch_observe_trade_date);

    Ok(WatchObserveStoredRow {
        ts_code,
        name: row.name.unwrap_or_default().trim().to_string(),
        watch_date,
        tag: row.tag.unwrap_or_default().trim().to_string(),
        concept: row.concept.unwrap_or_default().trim().to_string(),
        marked_date,
    })
}

fn normalize_watch_observe_rows_payload(
    rows: Vec<WatchObserveUpsertPayload>,
) -> Result<Vec<WatchObserveStoredRow>, String> {
    rows.into_iter()
        .map(normalize_watch_observe_upsert_payload)
        .collect()
}

#[tauri::command]
fn list_stock_lookup_rows(source_path: String) -> Result<Vec<StockLookupRow>, String> {
    let _cloud_guard = lianghua_app_facade::cloud_sync::SOURCE_ACCESS
        .read()
        .unwrap_or_else(|e| e.into_inner());
    core_list_stock_lookup_rows(&source_path)
}

#[tauri::command]
fn get_stock_pick_options(source_path: String) -> Result<StockPickOptionsData, String> {
    let _cloud_guard = lianghua_app_facade::cloud_sync::SOURCE_ACCESS
        .read()
        .unwrap_or_else(|e| e.into_inner());
    core_get_stock_pick_options(&source_path)
}

#[tauri::command]
fn get_chart_indicator_settings(
    source_path: String,
) -> Result<ChartIndicatorSettingsPayload, String> {
    let _cloud_guard = lianghua_app_facade::cloud_sync::SOURCE_ACCESS
        .read()
        .unwrap_or_else(|e| e.into_inner());
    core_get_chart_indicator_settings(&source_path)
}

#[tauri::command]
fn validate_chart_indicator_settings(
    source_path: String,
    text: String,
) -> Result<ChartIndicatorValidationResult, String> {
    let _cloud_guard = lianghua_app_facade::cloud_sync::SOURCE_ACCESS
        .read()
        .unwrap_or_else(|e| e.into_inner());
    core_validate_chart_indicator_settings(&source_path, &text)
}

#[tauri::command]
fn save_chart_indicator_settings(
    source_path: String,
    text: String,
) -> Result<ChartIndicatorSettingsPayload, String> {
    let _cloud_guard = lianghua_app_facade::cloud_sync::SOURCE_ACCESS
        .read()
        .unwrap_or_else(|e| e.into_inner());
    core_save_chart_indicator_settings(&source_path, &text)
}

#[tauri::command]
fn get_ranking_compute_status(
    source_path: String,
    strategy_path: Option<String>,
) -> Result<RankComputeStatus, String> {
    let _cloud_guard = lianghua_app_facade::cloud_sync::SOURCE_ACCESS
        .read()
        .unwrap_or_else(|e| e.into_inner());
    core_get_ranking_compute_status(&source_path, strategy_path.as_deref())
}

#[tauri::command]
async fn get_download_compute_overview(
    app: tauri::AppHandle,
) -> Result<DownloadComputeOverview, String> {
    let data_root = warehouse::warehouse_root(&app)?;
    tauri::async_runtime::spawn_blocking(move || {
        let _cloud_guard = lianghua_app_facade::cloud_sync::SOURCE_ACCESS
            .read()
            .unwrap_or_else(|e| e.into_inner());
        let source_root = data::import::resolve_source_root(&data_root, "source")?;
        let source_path = source_root
            .to_str()
            .ok_or_else(|| "数据目录路径不是有效 UTF-8".to_string())?
            .to_string();
        let source_path_for_download = source_path.as_str();
        let source_path_for_ranking = source_path.as_str();
        let (download_result, ranking_result, strategy_changed_result) =
            std::thread::scope(|scope| {
                let download =
                    scope.spawn(|| core_get_data_download_status(source_path_for_download));
                let ranking =
                    scope.spawn(|| core_get_ranking_compute_status(source_path_for_ranking, None));
                let strategy_changed = scope.spawn(|| {
                    managed_source_bridge::rank_compute_strategy_changed(&data_root, "source")
                });
                (download.join(), ranking.join(), strategy_changed.join())
            });

        Ok(DownloadComputeOverview {
            source_path,
            download_status: download_result
                .map_err(|_| "下载状态检查线程异常退出".to_string())??,
            ranking_status: ranking_result
                .map_err(|_| "计算状态检查线程异常退出".to_string())??,
            ranking_strategy_changed: strategy_changed_result
                .map_err(|_| "排名策略检查线程异常退出".to_string())??,
            similarity_benchmark_codes: core_list_strategy_trigger_similarity_benchmark_index_codes(
            ),
        })
    })
    .await
    .map_err(|error| error.to_string())?
}

#[tauri::command]
fn preview_ranking_score_calculation_warnings(
    source_path: String,
    strategy_path: Option<String>,
    start_date: String,
    end_date: String,
) -> Result<Vec<String>, String> {
    let _cloud_guard = lianghua_app_facade::cloud_sync::SOURCE_ACCESS
        .read()
        .unwrap_or_else(|e| e.into_inner());
    core_preview_ranking_score_calculation_warnings(
        &source_path,
        strategy_path.as_deref(),
        &start_date,
        &end_date,
    )
}

#[tauri::command]
fn get_trigger_trade_date_options(source_path: String) -> Result<Vec<String>, String> {
    let _cloud_guard = lianghua_app_facade::cloud_sync::SOURCE_ACCESS
        .read()
        .unwrap_or_else(|e| e.into_inner());
    core_get_trigger_trade_date_options(&source_path)
}

#[tauri::command]
fn get_strategy_trigger_overview_page(
    source_path: String,
    trade_date: Option<String>,
    boards: Option<Vec<String>>,
    exclude_st_board: Option<bool>,
    total_mv_min: Option<f64>,
    total_mv_max: Option<f64>,
) -> Result<StrategyTriggerOverviewPageData, String> {
    let _cloud_guard = lianghua_app_facade::cloud_sync::SOURCE_ACCESS
        .read()
        .unwrap_or_else(|e| e.into_inner());
    core_get_strategy_trigger_overview_page(
        &source_path,
        trade_date,
        boards,
        exclude_st_board,
        total_mv_min,
        total_mv_max,
    )
}

#[tauri::command]
fn get_expression_capabilities() -> ExpressionCapabilitiesData {
    let _cloud_guard = lianghua_app_facade::cloud_sync::SOURCE_ACCESS
        .read()
        .unwrap_or_else(|e| e.into_inner());
    core_get_expression_capabilities()
}

#[tauri::command]
fn validate_intraday_monitor_template_expression(
    source_path: Option<String>,
    expression: String,
) -> Result<IntradayMonitorTemplateValidationData, String> {
    let _cloud_guard = lianghua_app_facade::cloud_sync::SOURCE_ACCESS
        .read()
        .unwrap_or_else(|e| e.into_inner());
    core_validate_intraday_monitor_template_expression(source_path.as_deref(), expression)
}

#[tauri::command]
fn set_all_market_volume_ratio_paused(paused: bool) -> Result<(), String> {
    let _cloud_guard = lianghua_app_facade::cloud_sync::SOURCE_ACCESS
        .read()
        .unwrap_or_else(|e| e.into_inner());
    market::volume_ratio::set_fetch_paused(paused)
}

#[derive(Debug, Clone, Serialize)]
struct FiveDayIntradayCacheStatus {
    path: String,
    exists: bool,
    size_bytes: u64,
    stock_count: u64,
    bar_count: u64,
    min_trade_date: Option<String>,
    max_trade_date: Option<String>,
    last_synced_at: Option<String>,
}

#[tauri::command]
async fn manage_five_day_intraday_cache(
    app: tauri::AppHandle,
    clear: bool,
) -> Result<FiveDayIntradayCacheStatus, String> {
    tauri::async_runtime::spawn_blocking(move || {
        let _cloud_guard = lianghua_app_facade::cloud_sync::SOURCE_ACCESS
            .read()
            .unwrap_or_else(|e| e.into_inner());
        let source = crate::warehouse::warehouse_root(&app)?.join("source");
        let source_path = source.to_str().ok_or("数据仓库路径不是有效 UTF-8")?;
        let db_path = source.join("minute_intraday.db");
        if clear {
            for base in ["minute_intraday.db", "five_day_intraday.db"] {
                for suffix in ["", ".wal", ".tmp"] {
                    let target = source.join(format!("{base}{suffix}"));
                    if target.exists() {
                        std::fs::remove_file(&target)
                            .map_err(|e| format!("删除 {} 失败: {e}", target.display()))?;
                    }
                }
            }
        }
        let summary =
            lianghua_data::data::five_day_intraday_data::query_five_day_intraday_db_summary(
                source_path,
            )?;
        let size_bytes = ["", ".wal"]
            .iter()
            .filter_map(|suffix| {
                let p = if suffix.is_empty() {
                    db_path.clone()
                } else {
                    source.join(format!("minute_intraday.db{suffix}"))
                };
                std::fs::metadata(p).ok().map(|m| m.len())
            })
            .sum();
        Ok(FiveDayIntradayCacheStatus {
            path: db_path.to_string_lossy().to_string(),
            exists: summary.exists,
            size_bytes,
            stock_count: summary.stock_count,
            bar_count: summary.bar_count,
            min_trade_date: summary.min_trade_date,
            max_trade_date: summary.max_trade_date,
            last_synced_at: summary.last_synced_at,
        })
    })
    .await
    .map_err(|error| error.to_string())?
}

#[tauri::command]
async fn manage_volume_ratio_cache(
    app: tauri::AppHandle,
    clear: bool,
) -> Result<market::volume_ratio::VolumeRatioCacheStatus, String> {
    tauri::async_runtime::spawn_blocking(move || {
        let _cloud_guard = lianghua_app_facade::cloud_sync::SOURCE_ACCESS
            .read()
            .unwrap_or_else(|e| e.into_inner());
        let source = crate::warehouse::warehouse_root(&app)?.join("source");
        let source_path = source.to_str().ok_or("数据仓库路径不是有效 UTF-8")?;
        if clear {
            market::volume_ratio::clear_cache(source_path)?;
        }
        market::volume_ratio::inspect_cache(source_path)
    })
    .await
    .map_err(|error| error.to_string())?
}

#[tauri::command]
async fn get_all_market_monitor_snapshot(
    source_path: String,
    realtime_provider: Option<String>,
    template_enabled: Option<bool>,
    templates: Option<Vec<IntradayMonitorTemplate>>,
    ts_codes: Option<Vec<String>>,
    other_sort_expression: Option<String>,
    other_sort_use_realtime: Option<bool>,
    last_data_version: Option<String>,
    volume_ratio_fetch_enabled: Option<bool>,
    trigger_lookback_days: Option<usize>,
) -> Result<AllMarketMonitorSnapshotData, String> {
    tauri::async_runtime::spawn_blocking(move || {
        let _cloud_guard = lianghua_app_facade::cloud_sync::SOURCE_ACCESS
            .read()
            .unwrap_or_else(|e| e.into_inner());
        core_get_all_market_monitor_snapshot(
            &source_path,
            realtime_provider,
            template_enabled,
            templates,
            ts_codes,
            other_sort_expression,
            other_sort_use_realtime,
            last_data_version,
            volume_ratio_fetch_enabled,
            trigger_lookback_days,
        )
    })
    .await
    .map_err(|error| error.to_string())?
}

#[tauri::command]
fn get_strategy_manage_page(source_path: String) -> Result<StrategyManagePageData, String> {
    let _cloud_guard = lianghua_app_facade::cloud_sync::SOURCE_ACCESS
        .read()
        .unwrap_or_else(|e| e.into_inner());
    core_get_strategy_manage_page(&source_path)
}

#[tauri::command]
fn set_strategy_manage_rule_enabled(
    source_path: String,
    name: String,
    enabled: bool,
) -> Result<StrategyManagePageData, String> {
    let _cloud_guard = lianghua_app_facade::cloud_sync::SOURCE_ACCESS
        .read()
        .unwrap_or_else(|e| e.into_inner());
    core_set_strategy_manage_rule_enabled(&source_path, &name, enabled)
}

#[tauri::command]
async fn get_stock_detail_page(
    source_path: String,
    trade_date: Option<String>,
    ts_code: String,
    chart_window_days: Option<u32>,
    prev_rank_days: Option<u32>,
) -> Result<StockDetailPageData, String> {
    tauri::async_runtime::spawn_blocking(move || {
        let _cloud_guard = lianghua_app_facade::cloud_sync::SOURCE_ACCESS
            .read()
            .unwrap_or_else(|e| e.into_inner());
        core_get_stock_detail_page(
            source_path,
            trade_date,
            ts_code,
            chart_window_days,
            prev_rank_days,
        )
    })
    .await
    .map_err(|error| error.to_string())?
}

#[tauri::command]
async fn get_stock_detail_kline_indicators(
    source_path: String,
    ts_code: String,
    chart_window_days: Option<u32>,
    watermark_name: Option<String>,
) -> Result<StockDetailKlineIndicatorsData, String> {
    tauri::async_runtime::spawn_blocking(move || {
        let _cloud_guard = lianghua_app_facade::cloud_sync::SOURCE_ACCESS
            .read()
            .unwrap_or_else(|e| e.into_inner());
        core_get_stock_detail_kline_indicators(
            source_path,
            ts_code,
            chart_window_days,
            watermark_name,
        )
    })
    .await
    .map_err(|error| error.to_string())?
}

#[tauri::command]
async fn get_index_detail_kline(
    source_path: String,
    ts_code: String,
    name: Option<String>,
    chart_window_days: Option<u32>,
) -> Result<IndexDetailKlineData, String> {
    tauri::async_runtime::spawn_blocking(move || {
        let _cloud_guard = lianghua_app_facade::cloud_sync::SOURCE_ACCESS
            .read()
            .unwrap_or_else(|e| e.into_inner());
        core_get_index_detail_kline(source_path, ts_code, name, chart_window_days)
    })
    .await
    .map_err(|error| error.to_string())?
}

#[tauri::command]
async fn get_stock_detail_company(
    source_path: String,
    ts_code: String,
) -> Result<Vec<lianghua_app_facade::details::DetailCompanyDataset>, String> {
    tauri::async_runtime::spawn_blocking(move || {
        let _cloud_guard = lianghua_app_facade::cloud_sync::SOURCE_ACCESS
            .read()
            .unwrap_or_else(|e| e.into_inner());
        lianghua_app_facade::details::get_stock_detail_company(source_path, ts_code)
    })
    .await
    .map_err(|error| error.to_string())
}

#[tauri::command]
async fn get_stock_detail_overview(
    source_path: String,
    trade_date: String,
    ts_code: String,
) -> Result<StockDetailOverviewData, String> {
    tauri::async_runtime::spawn_blocking(move || {
        let _cloud_guard = lianghua_app_facade::cloud_sync::SOURCE_ACCESS
            .read()
            .unwrap_or_else(|e| e.into_inner());
        core_get_stock_detail_overview(source_path, trade_date, ts_code)
    })
    .await
    .map_err(|error| error.to_string())?
}

#[tauri::command]
async fn get_stock_detail_prev_opportunities(
    source_path: String,
    trade_date: Option<String>,
    ts_code: String,
    limit_days: Option<u32>,
) -> Result<StockDetailPrevOpportunitiesData, String> {
    tauri::async_runtime::spawn_blocking(move || {
        let _cloud_guard = lianghua_app_facade::cloud_sync::SOURCE_ACCESS
            .read()
            .unwrap_or_else(|e| e.into_inner());
        core_get_stock_detail_prev_opportunities(source_path, trade_date, ts_code, limit_days)
    })
    .await
    .map_err(|error| error.to_string())?
}

#[tauri::command]
async fn get_stock_detail_cyq(
    source_path: String,
    ts_code: String,
    chip_model: Option<String>,
    trade_date: Option<String>,
) -> Result<StockDetailCyqData, String> {
    tauri::async_runtime::spawn_blocking(move || {
        let _cloud_guard = lianghua_app_facade::cloud_sync::SOURCE_ACCESS
            .read()
            .unwrap_or_else(|e| e.into_inner());
        core_get_stock_detail_cyq(source_path, ts_code, chip_model, trade_date)
    })
    .await
    .map_err(|error| error.to_string())?
}

#[tauri::command]
async fn get_stock_detail_realtime(
    source_path: String,
    ts_code: String,
    chart_window_days: Option<u32>,
    realtime_provider: Option<String>,
    prefer_monitor_cache: Option<bool>,
) -> Result<StockDetailRealtimeData, String> {
    tauri::async_runtime::spawn_blocking(move || {
        let _cloud_guard = lianghua_app_facade::cloud_sync::SOURCE_ACCESS
            .read()
            .unwrap_or_else(|e| e.into_inner());
        core_get_stock_detail_realtime(
            source_path,
            ts_code,
            chart_window_days,
            realtime_provider,
            prefer_monitor_cache,
        )
    })
    .await
    .map_err(|error| error.to_string())?
}

#[tauri::command]
async fn get_stock_detail_intraday(
    source_path: String,
    ts_code: String,
) -> Result<lianghua_provider::crawler::intraday::TencentIntradayData, String> {
    tauri::async_runtime::spawn_blocking(move || {
        let _cloud_guard = lianghua_app_facade::cloud_sync::SOURCE_ACCESS
            .read()
            .unwrap_or_else(|e| e.into_inner());
        core_get_stock_detail_intraday(source_path, ts_code)
    })
    .await
    .map_err(|error| error.to_string())?
}

#[tauri::command]
fn list_strategy_trigger_similarity_benchmark_index_codes() -> Vec<String> {
    let _cloud_guard = lianghua_app_facade::cloud_sync::SOURCE_ACCESS
        .read()
        .unwrap_or_else(|e| e.into_inner());
    core_list_strategy_trigger_similarity_benchmark_index_codes()
}

#[tauri::command]
async fn get_strategy_trigger_similarity_page(
    source_path: String,
    trade_date: Option<String>,
    ts_code: String,
    window_trade_days: Option<u32>,
    pool_segments: Option<u32>,
    outcome_trade_days: Option<u32>,
    benchmark_index_code: Option<String>,
    limit: Option<u32>,
) -> Result<StrategyTriggerSimilarityPageData, String> {
    tauri::async_runtime::spawn_blocking(move || {
        let _cloud_guard = lianghua_app_facade::cloud_sync::SOURCE_ACCESS
            .read()
            .unwrap_or_else(|e| e.into_inner());
        core_get_strategy_trigger_similarity_page(
            source_path,
            trade_date,
            ts_code,
            window_trade_days,
            pool_segments,
            outcome_trade_days,
            benchmark_index_code,
            limit,
        )
    })
    .await
    .map_err(|error| error.to_string())?
}

#[tauri::command]
async fn get_strategy_trigger_similarity_ranking_page(
    source_path: String,
    trade_date: Option<String>,
    window_trade_days: Option<u32>,
    pool_segments: Option<u32>,
    outcome_trade_days: Option<u32>,
    benchmark_index_code: Option<String>,
    limit: Option<u32>,
    boards: Option<Vec<String>>,
    exclude_st_board: Option<bool>,
    total_mv_min: Option<f64>,
    total_mv_max: Option<f64>,
    ts_code: Option<String>,
    sample_gap_trade_days: Option<u32>,
    sort_mode: Option<String>,
) -> Result<StrategyTriggerRankingPageData, String> {
    tauri::async_runtime::spawn_blocking(move || {
        let _cloud_guard = lianghua_app_facade::cloud_sync::SOURCE_ACCESS
            .read()
            .unwrap_or_else(|e| e.into_inner());
        core_get_strategy_trigger_similarity_ranking_page(
            source_path,
            trade_date,
            window_trade_days,
            pool_segments,
            outcome_trade_days,
            benchmark_index_code,
            limit,
            boards,
            exclude_st_board,
            total_mv_min,
            total_mv_max,
            ts_code,
            sample_gap_trade_days,
            sort_mode,
        )
    })
    .await
    .map_err(|error| error.to_string())?
}

#[tauri::command]
fn get_strategy_trigger_similarity_ranking_progress() -> Option<StrategyTriggerRankingProgress> {
    let _cloud_guard = lianghua_app_facade::cloud_sync::SOURCE_ACCESS
        .read()
        .unwrap_or_else(|e| e.into_inner());
    core_get_strategy_trigger_similarity_ranking_progress()
}

#[tauri::command]
async fn run_strategy_trigger_similarity_ranking(
    app: tauri::AppHandle,
    task_id: Option<String>,
    task_group: Option<String>,
    source_path: String,
    trade_date: Option<String>,
    window_trade_days: Option<u32>,
    pool_segments: Option<u32>,
    outcome_trade_days: Option<u32>,
    benchmark_index_code: Option<String>,
    limit: Option<u32>,
    boards: Option<Vec<String>>,
    exclude_st_board: Option<bool>,
    total_mv_min: Option<f64>,
    total_mv_max: Option<f64>,
    sample_gap_trade_days: Option<u32>,
) -> Result<StrategyTriggerRankingPageData, String> {
    let _display_sleep_inhibitor = SimilarityDisplaySleepInhibitor::acquire();
    crate::task_control::run(
        app.clone(),
        task_id.unwrap_or_else(|| format!("similarity-{}", chrono::Utc::now().timestamp_millis())),
        source_path.clone(),
        task_group,
        move || {
            core_run_strategy_trigger_similarity_ranking(
                source_path,
                trade_date,
                window_trade_days,
                pool_segments,
                outcome_trade_days,
                benchmark_index_code,
                limit,
                boards,
                exclude_st_board,
                total_mv_min,
                total_mv_max,
                sample_gap_trade_days,
            )
        },
    )
    .await
}

#[tauri::command]
async fn run_strategy_trigger_similarity_ranking_range(
    app: tauri::AppHandle,
    task_id: Option<String>,
    task_group: Option<String>,
    source_path: String,
    start_date: String,
    end_date: String,
    window_trade_days: Option<u32>,
    pool_segments: Option<u32>,
    outcome_trade_days: Option<u32>,
    benchmark_index_code: Option<String>,
    sample_gap_trade_days: Option<u32>,
) -> Result<StrategyTriggerRankingBatchResult, String> {
    let _display_sleep_inhibitor = SimilarityDisplaySleepInhibitor::acquire();
    crate::task_control::run(
        app.clone(),
        task_id.unwrap_or_else(|| {
            format!("similarity-batch-{}", chrono::Utc::now().timestamp_millis())
        }),
        source_path.clone(),
        task_group,
        move || {
            core_run_strategy_trigger_similarity_ranking_range(
                source_path,
                start_date,
                end_date,
                window_trade_days,
                pool_segments,
                outcome_trade_days,
                benchmark_index_code,
                sample_gap_trade_days,
            )
        },
    )
    .await
}

#[tauri::command]
async fn get_market_state_panel(
    source_path: String,
    reference_trade_date: Option<String>,
) -> Result<MarketStatePanelData, String> {
    tauri::async_runtime::spawn_blocking(move || {
        let _cloud_guard = lianghua_app_facade::cloud_sync::SOURCE_ACCESS
            .read()
            .unwrap_or_else(|e| e.into_inner());
        core_get_market_state_panel(source_path, reference_trade_date)
    })
    .await
    .map_err(|error| error.to_string())?
}

#[tauri::command]
async fn get_market_panel_config(source_path: String) -> Result<MarketPanelConfigData, String> {
    tauri::async_runtime::spawn_blocking(move || {
        let _cloud_guard = lianghua_app_facade::cloud_sync::SOURCE_ACCESS
            .read()
            .unwrap_or_else(|e| e.into_inner());
        core_get_market_panel_config(source_path)
    })
    .await
    .map_err(|error| error.to_string())?
}

#[tauri::command]
async fn save_market_panel_config(
    source_path: String,
    raw_toml: String,
) -> Result<MarketPanelConfigData, String> {
    tauri::async_runtime::spawn_blocking(move || {
        let _cloud_guard = lianghua_app_facade::cloud_sync::SOURCE_ACCESS
            .write()
            .unwrap_or_else(|e| e.into_inner());
        core_save_market_panel_config(source_path, raw_toml)
    })
    .await
    .map_err(|error| error.to_string())?
}

#[tauri::command]
async fn save_market_panel_config_structured(
    source_path: String,
    config: MarketPanelConfig,
) -> Result<MarketPanelConfigData, String> {
    tauri::async_runtime::spawn_blocking(move || {
        let _cloud_guard = lianghua_app_facade::cloud_sync::SOURCE_ACCESS
            .write()
            .unwrap_or_else(|e| e.into_inner());
        core_save_market_panel_config_structured(source_path, config)
    })
    .await
    .map_err(|error| error.to_string())?
}

#[tauri::command]
async fn reset_market_panel_config(source_path: String) -> Result<MarketPanelConfigData, String> {
    tauri::async_runtime::spawn_blocking(move || {
        let _cloud_guard = lianghua_app_facade::cloud_sync::SOURCE_ACCESS
            .write()
            .unwrap_or_else(|e| e.into_inner());
        core_reset_market_panel_config(source_path)
    })
    .await
    .map_err(|error| error.to_string())?
}

#[tauri::command]
async fn get_market_analysis(
    source_path: String,
    lookback_period: Option<usize>,
    reference_trade_date: Option<String>,
    boards: Option<Vec<String>>,
    exclude_st_board: Option<bool>,
    min_listed_trade_days: Option<usize>,
    stock_rank_limit: Option<usize>,
    sub_interval_period: Option<usize>,
    min_board_stock_count: Option<usize>,
) -> Result<MarketAnalysisData, String> {
    tauri::async_runtime::spawn_blocking(move || {
        let _cloud_guard = lianghua_app_facade::cloud_sync::SOURCE_ACCESS
            .read()
            .unwrap_or_else(|e| e.into_inner());
        core_get_market_analysis(
            source_path,
            lookback_period,
            reference_trade_date,
            boards,
            exclude_st_board,
            min_listed_trade_days,
            stock_rank_limit,
            sub_interval_period,
            min_board_stock_count,
        )
    })
    .await
    .map_err(|error| error.to_string())?
}

#[tauri::command]
async fn get_dragon_tiger_market_data(
    source_path: String,
    reference_trade_date: Option<String>,
) -> Result<DragonTigerMarketData, String> {
    tauri::async_runtime::spawn_blocking(move || {
        let _cloud_guard = lianghua_app_facade::cloud_sync::SOURCE_ACCESS
            .read()
            .unwrap_or_else(|e| e.into_inner());
        core_get_dragon_tiger_market_data(source_path, reference_trade_date)
    })
    .await
    .map_err(|error| error.to_string())?
}

#[tauri::command]
async fn get_dragon_tiger_stock_detail(
    source_path: String,
    ts_code: String,
    trade_date: String,
) -> Result<DragonTigerStockDetailData, String> {
    tauri::async_runtime::spawn_blocking(move || {
        let _cloud_guard = lianghua_app_facade::cloud_sync::SOURCE_ACCESS
            .read()
            .unwrap_or_else(|e| e.into_inner());
        core_get_dragon_tiger_stock_detail(source_path, ts_code, trade_date)
    })
    .await
    .map_err(|error| error.to_string())?
}

#[tauri::command]
async fn get_dragon_tiger_seat_statistics(
    source_path: String,
    exalter: String,
) -> Result<DragonTigerSeatStatisticsData, String> {
    tauri::async_runtime::spawn_blocking(move || {
        let _cloud_guard = lianghua_app_facade::cloud_sync::SOURCE_ACCESS
            .read()
            .unwrap_or_else(|e| e.into_inner());
        core_get_dragon_tiger_seat_statistics(source_path, exalter)
    })
    .await
    .map_err(|error| error.to_string())?
}

#[tauri::command]
async fn get_market_contribution(
    source_path: String,
    scope: String,
    kind: String,
    name: String,
    lookback_period: Option<usize>,
    reference_trade_date: Option<String>,
) -> Result<MarketContributionData, String> {
    tauri::async_runtime::spawn_blocking(move || {
        let _cloud_guard = lianghua_app_facade::cloud_sync::SOURCE_ACCESS
            .read()
            .unwrap_or_else(|e| e.into_inner());
        core_get_market_contribution(
            source_path,
            scope,
            kind,
            name,
            lookback_period,
            reference_trade_date,
        )
    })
    .await
    .map_err(|error| error.to_string())?
}

#[tauri::command]
fn check_strategy_manage_rule_draft(
    source_path: String,
    original_name: Option<String>,
    draft: StrategyManageRuleDraft,
) -> Result<(), String> {
    let _cloud_guard = lianghua_app_facade::cloud_sync::SOURCE_ACCESS
        .read()
        .unwrap_or_else(|e| e.into_inner());
    core_check_strategy_manage_rule_draft(&source_path, draft, original_name.as_deref())
}

#[tauri::command]
fn create_strategy_manage_rule(
    source_path: String,
    draft: StrategyManageRuleDraft,
) -> Result<StrategyManagePageData, String> {
    let _cloud_guard = lianghua_app_facade::cloud_sync::SOURCE_ACCESS
        .read()
        .unwrap_or_else(|e| e.into_inner());
    core_create_strategy_manage_rule(&source_path, draft)
}

#[tauri::command]
fn remove_strategy_manage_rules(
    source_path: String,
    names: Vec<String>,
) -> Result<StrategyManagePageData, String> {
    let _cloud_guard = lianghua_app_facade::cloud_sync::SOURCE_ACCESS
        .read()
        .unwrap_or_else(|e| e.into_inner());
    core_remove_strategy_manage_rules(&source_path, names)
}

#[tauri::command]
fn update_strategy_manage_rule(
    source_path: String,
    original_name: String,
    draft: StrategyManageRuleDraft,
) -> Result<StrategyManagePageData, String> {
    let _cloud_guard = lianghua_app_facade::cloud_sync::SOURCE_ACCESS
        .read()
        .unwrap_or_else(|e| e.into_inner());
    core_update_strategy_manage_rule(&source_path, &original_name, draft)
}

#[tauri::command]
fn save_strategy_manage_raw_toml(
    source_path: String,
    raw_toml: String,
) -> Result<StrategyManagePageData, String> {
    let _cloud_guard = lianghua_app_facade::cloud_sync::SOURCE_ACCESS
        .read()
        .unwrap_or_else(|e| e.into_inner());
    core_save_strategy_manage_raw_toml(&source_path, &raw_toml)
}

#[tauri::command]
async fn run_ranking_score_calculation(
    app: tauri::AppHandle,
    source_path: String,
    strategy_path: Option<String>,
    start_date: String,
    end_date: String,
    download_id: Option<String>,
    task_group: Option<String>,
) -> Result<RankComputeRunResult, String> {
    let download_id = download_id
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty());
    crate::task_control::run(
        app.clone(),
        download_id
            .clone()
            .unwrap_or_else(|| format!("compute-{}", chrono::Utc::now().timestamp_millis())),
        source_path.clone(),
        task_group,
        move || {
            let started_at = Instant::now();
            let action = "score".to_string();
            let action_label = "机会触发计算".to_string();
            if let Some(download_id) = download_id.as_deref() {
                emit_ranking_compute_progress_event(
                    &app,
                    RankingComputeProgressEventPayload {
                        download_id: download_id.to_string(),
                        phase: "started".to_string(),
                        action: action.clone(),
                        action_label: action_label.clone(),
                        elapsed_ms: 0,
                        finished: 0,
                        total: 0,
                        current_label: None,
                        message: "机会触发计算已启动，正在准备策略触发数据。".to_string(),
                    },
                );
            }

            let result = (|| -> Result<RankComputeRunResult, String> {
                let strategy_file_path = lianghua_data::data::resolve_strategy_path(
                    &source_path,
                    strategy_path.as_deref(),
                );
                let strategy_file_path_str = strategy_file_path.display().to_string();

                let progress_app = app.clone();
                let progress_download_id = download_id.clone();
                let progress_action = action.clone();
                let progress_action_label = action_label.clone();
                let progress_cb =
                    move |progress: lianghua_download::download::runner::DownloadProgress| {
                        if let Some(download_id) = progress_download_id.as_deref() {
                            emit_ranking_compute_progress_event(
                                &progress_app,
                                RankingComputeProgressEventPayload {
                                    download_id: download_id.to_string(),
                                    phase: progress.phase,
                                    action: progress_action.clone(),
                                    action_label: progress_action_label.clone(),
                                    elapsed_ms: started_at.elapsed().as_millis() as u64,
                                    finished: progress.finished as u64,
                                    total: progress.total as u64,
                                    current_label: progress.current_label,
                                    message: progress.message,
                                },
                            );
                        }
                    };

                core_run_ranking_score_calculation(
                    &source_path,
                    Some(strategy_file_path_str.as_str()),
                    &start_date,
                    &end_date,
                    download_id.as_ref().map(|_| {
                        &progress_cb
                            as &lianghua_download::download::runner::DownloadProgressCallback<'_>
                    }),
                )
            })();

            match (&result, download_id.as_deref()) {
                (Ok(run_result), Some(download_id)) => emit_ranking_compute_progress_event(
                    &app,
                    RankingComputeProgressEventPayload {
                        download_id: download_id.to_string(),
                        phase: "completed".to_string(),
                        action,
                        action_label,
                        elapsed_ms: started_at.elapsed().as_millis() as u64,
                        finished: 1,
                        total: 1,
                        current_label: None,
                        message: format!(
                            "排名计算完成，区间 {} 至 {}。",
                            run_result.start_date.as_deref().unwrap_or(""),
                            run_result.end_date.as_deref().unwrap_or("")
                        ),
                    },
                ),
                (Err(error), Some(download_id)) => emit_ranking_compute_progress_event(
                    &app,
                    RankingComputeProgressEventPayload {
                        download_id: download_id.to_string(),
                        phase: "failed".to_string(),
                        action,
                        action_label,
                        elapsed_ms: started_at.elapsed().as_millis() as u64,
                        finished: 0,
                        total: 0,
                        current_label: None,
                        message: format!("排名计算失败: {error}"),
                    },
                ),
                _ => {}
            }

            result
        },
    )
    .await
}

#[tauri::command]
async fn run_concept_performance_compute(
    source_path: String,
) -> Result<ConceptPerformanceComputeResult, String> {
    tauri::async_runtime::spawn_blocking(move || {
        let _cloud_guard = lianghua_app_facade::cloud_sync::SOURCE_ACCESS
            .read()
            .unwrap_or_else(|e| e.into_inner());
        core_run_concept_performance_compute(&source_path)
    })
    .await
    .map_err(|error| error.to_string())?
}

#[tauri::command]
async fn run_cyq_compute(
    app: tauri::AppHandle,
    source_path: String,
    factor: usize,
    start_date: Option<String>,
    end_date: Option<String>,
    download_id: Option<String>,
    task_group: Option<String>,
) -> Result<CyqComputeResult, String> {
    let download_id = download_id
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty());
    crate::task_control::run(
        app.clone(),
        download_id
            .clone()
            .unwrap_or_else(|| format!("compute-{}", chrono::Utc::now().timestamp_millis())),
        source_path.clone(),
        task_group,
        move || {
            let started_at = Instant::now();
            let action = "cyq".to_string();
            let action_label = "筹码计算".to_string();
            if let Some(download_id) = download_id.as_deref() {
                emit_ranking_compute_progress_event(
                    &app,
                    RankingComputeProgressEventPayload {
                        download_id: download_id.to_string(),
                        phase: "started".to_string(),
                        action: action.clone(),
                        action_label: action_label.clone(),
                        elapsed_ms: 0,
                        finished: 0,
                        total: 0,
                        current_label: None,
                        message: "筹码计算已启动，正在准备数据。".to_string(),
                    },
                );
            }

            let progress_app = app.clone();
            let progress_download_id = download_id.clone();
            let progress_action = action.clone();
            let progress_action_label = action_label.clone();
            let progress_cb =
                move |progress: lianghua_download::download::runner::DownloadProgress| {
                    if let Some(download_id) = progress_download_id.as_deref() {
                        emit_ranking_compute_progress_event(
                            &progress_app,
                            RankingComputeProgressEventPayload {
                                download_id: download_id.to_string(),
                                phase: progress.phase,
                                action: progress_action.clone(),
                                action_label: progress_action_label.clone(),
                                elapsed_ms: started_at.elapsed().as_millis() as u64,
                                finished: progress.finished as u64,
                                total: progress.total as u64,
                                current_label: progress.current_label,
                                message: progress.message,
                            },
                        );
                    }
                };

            let result = core_run_cyq_compute(
                &source_path,
                factor,
                start_date.as_deref(),
                end_date.as_deref(),
                download_id.as_ref().map(|_| {
                    &progress_cb
                        as &lianghua_download::download::runner::DownloadProgressCallback<'_>
                }),
            );
            match (&result, download_id.as_deref()) {
                (Ok(run_result), Some(download_id)) => emit_ranking_compute_progress_event(
                    &app,
                    RankingComputeProgressEventPayload {
                        download_id: download_id.to_string(),
                        phase: "completed".to_string(),
                        action,
                        action_label,
                        elapsed_ms: run_result.elapsed_ms,
                        finished: 1,
                        total: 1,
                        current_label: None,
                        message: format!(
                            "筹码计算完成，写入 {} 条摘要和 {} 条分桶。",
                            run_result.snapshot_rows, run_result.bin_rows
                        ),
                    },
                ),
                (Err(error), Some(download_id)) => emit_ranking_compute_progress_event(
                    &app,
                    RankingComputeProgressEventPayload {
                        download_id: download_id.to_string(),
                        phase: "failed".to_string(),
                        action,
                        action_label,
                        elapsed_ms: started_at.elapsed().as_millis() as u64,
                        finished: 0,
                        total: 0,
                        current_label: None,
                        message: format!("筹码计算失败: {error}"),
                    },
                ),
                _ => {}
            }
            result
        },
    )
    .await
}

#[tauri::command]
async fn run_cyq_chen_compute(
    app: tauri::AppHandle,
    source_path: String,
    warmup_days: usize,
    bucket_pct: f64,
    start_date: Option<String>,
    end_date: Option<String>,
    download_id: Option<String>,
    task_group: Option<String>,
) -> Result<CyqChenComputeResult, String> {
    let download_id = download_id
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty());
    crate::task_control::run(
        app.clone(),
        download_id
            .clone()
            .unwrap_or_else(|| format!("compute-{}", chrono::Utc::now().timestamp_millis())),
        source_path.clone(),
        task_group,
        move || {
            let started_at = Instant::now();
            let action = "cyq-chen".to_string();
            let action_label = "新筹码计算".to_string();
            if let Some(download_id) = download_id.as_deref() {
                emit_ranking_compute_progress_event(
                    &app,
                    RankingComputeProgressEventPayload {
                        download_id: download_id.to_string(),
                        phase: "started".to_string(),
                        action: action.clone(),
                        action_label: action_label.clone(),
                        elapsed_ms: 0,
                        finished: 0,
                        total: 0,
                        current_label: None,
                        message: "新筹码计算已启动，正在准备数据。".to_string(),
                    },
                );
            }

            let progress_app = app.clone();
            let progress_download_id = download_id.clone();
            let progress_action = action.clone();
            let progress_action_label = action_label.clone();
            let progress_cb =
                move |progress: lianghua_download::download::runner::DownloadProgress| {
                    if let Some(download_id) = progress_download_id.as_deref() {
                        emit_ranking_compute_progress_event(
                            &progress_app,
                            RankingComputeProgressEventPayload {
                                download_id: download_id.to_string(),
                                phase: progress.phase,
                                action: progress_action.clone(),
                                action_label: progress_action_label.clone(),
                                elapsed_ms: started_at.elapsed().as_millis() as u64,
                                finished: progress.finished as u64,
                                total: progress.total as u64,
                                current_label: progress.current_label,
                                message: progress.message,
                            },
                        );
                    }
                };

            let result = core_run_cyq_chen_compute(
                &source_path,
                warmup_days,
                bucket_pct,
                start_date.as_deref(),
                end_date.as_deref(),
                download_id.as_ref().map(|_| {
                    &progress_cb
                        as &lianghua_download::download::runner::DownloadProgressCallback<'_>
                }),
            );
            match (&result, download_id.as_deref()) {
                (Ok(run_result), Some(download_id)) => emit_ranking_compute_progress_event(
                    &app,
                    RankingComputeProgressEventPayload {
                        download_id: download_id.to_string(),
                        phase: "completed".to_string(),
                        action,
                        action_label,
                        elapsed_ms: run_result.elapsed_ms,
                        finished: 1,
                        total: 1,
                        current_label: None,
                        message: if run_result.bin_rows > 0 {
                            format!(
                                "新筹码计算完成，写入 {} 条摘要和 {} 条分桶。",
                                run_result.snapshot_rows, run_result.bin_rows
                            )
                        } else {
                            format!("新筹码计算完成，写入 {} 条摘要。", run_result.snapshot_rows)
                        },
                    },
                ),
                (Err(error), Some(download_id)) => emit_ranking_compute_progress_event(
                    &app,
                    RankingComputeProgressEventPayload {
                        download_id: download_id.to_string(),
                        phase: "failed".to_string(),
                        action,
                        action_label,
                        elapsed_ms: started_at.elapsed().as_millis() as u64,
                        finished: 0,
                        total: 0,
                        current_label: None,
                        message: format!("新筹码计算失败: {error}"),
                    },
                ),
                _ => {}
            }
            result
        },
    )
    .await
}

#[tauri::command]
async fn run_cyq_chen_single_stock_test(
    request: CyqChenSingleStockRequest,
) -> Result<CyqChenSingleStockData, String> {
    tauri::async_runtime::spawn_blocking(move || {
        let _cloud_guard = lianghua_app_facade::cloud_sync::SOURCE_ACCESS
            .read()
            .unwrap_or_else(|e| e.into_inner());
        core_run_cyq_chen_single_stock_test(request)
    })
    .await
    .map_err(|error| error.to_string())?
}

fn cyq_chen_active_strategy_path(source_path: &str) -> PathBuf {
    Path::new(source_path).join(CHIP_CHANGE_RULE_FILE_NAME)
}

fn export_cyq_chen_strategy_file_to_destination(
    app: tauri::AppHandle,
    source_file: PathBuf,
    destination_file: String,
) -> Result<CyqChenStrategyFileExportResult, String> {
    let destination_file = destination_file.trim();
    if destination_file.is_empty() {
        return Err("导出目标文件为空".to_string());
    }
    if !source_file.exists() || !source_file.is_file() {
        return Err(format!(
            "待导出的筹码策略文件不存在: {}",
            source_file.display()
        ));
    }

    let mut source = fs::File::open(&source_file).map_err(|error| {
        format!(
            "打开待导出的筹码策略文件失败: path={}, err={error}",
            source_file.display()
        )
    })?;
    let mut open_options = tauri_plugin_fs::OpenOptions::new();
    open_options.write(true).truncate(true).create(true);
    let destination_path = FilePath::from_str(destination_file).unwrap();
    let destination_label = decode_percent_encoded_path(&destination_path.to_string());
    let mut target = app
        .fs()
        .open(destination_path, open_options)
        .map_err(|error| error.to_string())?;

    let mut buffer = vec![0u8; 1024 * 1024];
    loop {
        let read_bytes = source
            .read(&mut buffer)
            .map_err(|error| error.to_string())?;
        if read_bytes == 0 {
            break;
        }
        target
            .write_all(&buffer[..read_bytes])
            .map_err(|error| error.to_string())?;
    }
    target.flush().map_err(|error| error.to_string())?;

    Ok(CyqChenStrategyFileExportResult {
        exported_path: destination_label,
    })
}

fn cyq_chen_zip_file_options() -> SimpleFileOptions {
    SimpleFileOptions::default()
        .compression_method(CompressionMethod::Deflated)
        .large_file(true)
}

fn append_cyq_chen_directory_to_zip<W: Write + Seek>(
    zip_writer: &mut ZipWriter<W>,
    source_root: &Path,
    current_dir: &Path,
    archive_root: &str,
) -> Result<usize, String> {
    let file_options = cyq_chen_zip_file_options();
    let mut backup_count = 0usize;

    for entry in fs::read_dir(current_dir).map_err(|error| error.to_string())? {
        let entry = entry.map_err(|error| error.to_string())?;
        let entry_path = entry.path();
        let entry_type = entry.file_type().map_err(|error| error.to_string())?;
        let relative_path = entry_path
            .strip_prefix(source_root)
            .map_err(|error| error.to_string())?;
        let archive_path = Path::new(archive_root).join(relative_path);
        let mut archive_name = archive_path.to_string_lossy().replace('\\', "/");

        if entry_type.is_dir() {
            if !archive_name.ends_with('/') {
                archive_name.push('/');
            }
            zip_writer
                .add_directory(archive_name, file_options)
                .map_err(|error| error.to_string())?;
            backup_count += append_cyq_chen_directory_to_zip(
                zip_writer,
                source_root,
                &entry_path,
                archive_root,
            )?;
            continue;
        }

        if entry_type.is_file() {
            zip_writer
                .start_file(archive_name, file_options)
                .map_err(|error| error.to_string())?;
            let mut source_file = fs::File::open(&entry_path).map_err(|error| error.to_string())?;
            std::io::copy(&mut source_file, zip_writer).map_err(|error| error.to_string())?;
            if entry_path
                .extension()
                .and_then(|value| value.to_str())
                .map(|value| value.eq_ignore_ascii_case("toml"))
                .unwrap_or(false)
            {
                backup_count += 1;
            }
        }
    }

    Ok(backup_count)
}

#[tauri::command]
fn get_cyq_chen_strategy_page(source_path: String) -> Result<CyqChenStrategyPageData, String> {
    let _cloud_guard = lianghua_app_facade::cloud_sync::SOURCE_ACCESS
        .read()
        .unwrap_or_else(|e| e.into_inner());
    core_get_cyq_chen_strategy_page(&source_path)
}

#[tauri::command]
fn save_cyq_chen_strategy_file(
    source_path: String,
    draft: CyqChenStrategyFileDraft,
) -> Result<CyqChenStrategyPageData, String> {
    let _cloud_guard = lianghua_app_facade::cloud_sync::SOURCE_ACCESS
        .read()
        .unwrap_or_else(|e| e.into_inner());
    core_save_cyq_chen_strategy_file(&source_path, draft)
}

#[tauri::command]
fn check_cyq_chen_strategy_file_draft(draft: CyqChenStrategyFileDraft) -> Result<String, String> {
    let _cloud_guard = lianghua_app_facade::cloud_sync::SOURCE_ACCESS
        .read()
        .unwrap_or_else(|e| e.into_inner());
    core_check_cyq_chen_strategy_file_draft(draft)
}

#[tauri::command]
fn backup_cyq_chen_strategy_file(source_path: String) -> Result<CyqChenStrategyPageData, String> {
    let _cloud_guard = lianghua_app_facade::cloud_sync::SOURCE_ACCESS
        .read()
        .unwrap_or_else(|e| e.into_inner());
    core_backup_cyq_chen_strategy_file(&source_path)
}

#[tauri::command]
fn auto_backup_cyq_chen_strategy_file_on_entry(
    source_path: String,
) -> Result<Option<CyqChenStrategyPageData>, String> {
    let _cloud_guard = lianghua_app_facade::cloud_sync::SOURCE_ACCESS
        .read()
        .unwrap_or_else(|e| e.into_inner());
    core_auto_backup_cyq_chen_strategy_file_on_entry(&source_path)
}

#[tauri::command]
fn create_empty_cyq_chen_strategy_backup(
    source_path: String,
) -> Result<CyqChenStrategyPageData, String> {
    let _cloud_guard = lianghua_app_facade::cloud_sync::SOURCE_ACCESS
        .read()
        .unwrap_or_else(|e| e.into_inner());
    core_create_empty_cyq_chen_strategy_backup(&source_path)
}

#[tauri::command]
async fn import_cyq_chen_strategy_backup(
    app: tauri::AppHandle,
    source_path: String,
    source_file: String,
) -> Result<CyqChenStrategyPageData, String> {
    tauri::async_runtime::spawn_blocking(move || {
        let _cloud_guard = lianghua_app_facade::cloud_sync::SOURCE_ACCESS
            .read()
            .unwrap_or_else(|e| e.into_inner());
        let source_file = source_file.trim();
        if source_file.is_empty() {
            return Err("导入文件为空".to_string());
        }
        let file_path = FilePath::from_str(source_file).unwrap();
        let source_label = match &file_path {
            FilePath::Url(url) => decode_percent_encoded_path(url.path()),
            FilePath::Path(path) => path.to_string_lossy().into_owned(),
        };
        let mut options = tauri_plugin_fs::OpenOptions::new();
        options.read(true);
        let mut file = app.fs().open(file_path, options).map_err(|error| {
            format!("读取筹码策略导入文件失败: path={source_file}, err={error}")
        })?;
        let mut text = String::new();
        file.read_to_string(&mut text).map_err(|error| {
            format!("读取筹码策略导入文件失败: path={source_file}, err={error}")
        })?;
        core_import_cyq_chen_strategy_backup_from_text(
            &source_path,
            Path::new(&source_label)
                .file_name()
                .and_then(|value| value.to_str()),
            &text,
        )
    })
    .await
    .map_err(|error| error.to_string())?
}

#[tauri::command]
fn delete_cyq_chen_strategy_backup(
    source_path: String,
    backup_id: String,
) -> Result<CyqChenStrategyPageData, String> {
    let _cloud_guard = lianghua_app_facade::cloud_sync::SOURCE_ACCESS
        .read()
        .unwrap_or_else(|e| e.into_inner());
    core_delete_cyq_chen_strategy_backup(&source_path, &backup_id)
}

#[tauri::command]
async fn export_cyq_chen_active_strategy_file(
    app: tauri::AppHandle,
    source_path: String,
    destination_file: String,
) -> Result<CyqChenStrategyFileExportResult, String> {
    tauri::async_runtime::spawn_blocking(move || {
        let _cloud_guard = lianghua_app_facade::cloud_sync::SOURCE_ACCESS
            .read()
            .unwrap_or_else(|e| e.into_inner());
        let source_path = source_path.trim();
        if source_path.is_empty() {
            return Err("数据目录为空，请先确认当前数据源".to_string());
        }
        export_cyq_chen_strategy_file_to_destination(
            app,
            cyq_chen_active_strategy_path(source_path),
            destination_file,
        )
    })
    .await
    .map_err(|error| error.to_string())?
}

#[tauri::command]
async fn export_cyq_chen_strategy_backup_file(
    app: tauri::AppHandle,
    source_path: String,
    backup_id: String,
    destination_file: String,
) -> Result<CyqChenStrategyFileExportResult, String> {
    tauri::async_runtime::spawn_blocking(move || {
        let _cloud_guard = lianghua_app_facade::cloud_sync::SOURCE_ACCESS
            .read()
            .unwrap_or_else(|e| e.into_inner());
        let source_path = source_path.trim();
        if source_path.is_empty() {
            return Err("数据目录为空，请先确认当前数据源".to_string());
        }
        let source_file = (|source_path: &str, backup_id: &str| -> Result<PathBuf, String> {
            let backup_id = backup_id.trim();
            if backup_id.is_empty()
                || backup_id.contains('/')
                || backup_id.contains('\\')
                || backup_id.contains("..")
                || !backup_id.ends_with(".toml")
            {
                return Err("备份文件名不合法".to_string());
            }
            Ok(Path::new(source_path)
                .join(CHIP_CHANGE_BACKUP_DIR_NAME)
                .join(backup_id))
        })(source_path, &backup_id)?;
        export_cyq_chen_strategy_file_to_destination(app, source_file, destination_file)
    })
    .await
    .map_err(|error| error.to_string())?
}

#[tauri::command]
async fn export_cyq_chen_strategy_bundle(
    app: tauri::AppHandle,
    source_path: String,
    destination_file: String,
) -> Result<CyqChenStrategyBundleExportResult, String> {
    tauri::async_runtime::spawn_blocking(move || {
        let _cloud_guard = lianghua_app_facade::cloud_sync::SOURCE_ACCESS
            .read()
            .unwrap_or_else(|e| e.into_inner());
        (|app: tauri::AppHandle,
          source_path: String,
          destination_file: String|
         -> Result<CyqChenStrategyBundleExportResult, String> {
            let source_path = source_path.trim();
            if source_path.is_empty() {
                return Err("数据目录为空，请先确认当前数据源".to_string());
            }
            let destination_file = destination_file.trim();
            if destination_file.is_empty() {
                return Err("导出目标文件为空".to_string());
            }

            let source_root = Path::new(source_path);
            let active_file_path = cyq_chen_active_strategy_path(source_path);
            let backup_root = source_root.join(CHIP_CHANGE_BACKUP_DIR_NAME);
            let mut open_options = tauri_plugin_fs::OpenOptions::new();
            open_options.write(true).truncate(true).create(true);
            let destination_file = FilePath::from_str(destination_file).unwrap();
            let destination_label = decode_percent_encoded_path(&destination_file.to_string());
            let target_file = app
                .fs()
                .open(destination_file, open_options)
                .map_err(|error| error.to_string())?;
            let mut zip_writer = ZipWriter::new(target_file);
            let file_options = cyq_chen_zip_file_options();

            let includes_active_strategy = active_file_path.exists() && active_file_path.is_file();
            if includes_active_strategy {
                zip_writer
                    .start_file(format!("active/{CHIP_CHANGE_RULE_FILE_NAME}"), file_options)
                    .map_err(|error| error.to_string())?;
                let mut source_file =
                    fs::File::open(&active_file_path).map_err(|error| error.to_string())?;
                std::io::copy(&mut source_file, &mut zip_writer)
                    .map_err(|error| error.to_string())?;
            }

            let backup_count = if backup_root.exists() && backup_root.is_dir() {
                append_cyq_chen_directory_to_zip(
                    &mut zip_writer,
                    &backup_root,
                    &backup_root,
                    "backups",
                )?
            } else {
                0
            };
            zip_writer.finish().map_err(|error| error.to_string())?;

            Ok(CyqChenStrategyBundleExportResult {
                exported_path: destination_label,
                backup_count,
                includes_active_strategy,
            })
        })(app, source_path, destination_file)
    })
    .await
    .map_err(|error| error.to_string())?
}

#[tauri::command]
fn get_cyq_chen_strategy_backup_diff(
    source_path: String,
    backup_id: String,
) -> Result<CyqChenStrategyBackupDiff, String> {
    let _cloud_guard = lianghua_app_facade::cloud_sync::SOURCE_ACCESS
        .read()
        .unwrap_or_else(|e| e.into_inner());
    core_get_cyq_chen_strategy_backup_diff(&source_path, &backup_id)
}

#[tauri::command]
fn activate_cyq_chen_strategy_backup(
    source_path: String,
    backup_id: String,
) -> Result<CyqChenStrategyPageData, String> {
    let _cloud_guard = lianghua_app_facade::cloud_sync::SOURCE_ACCESS
        .read()
        .unwrap_or_else(|e| e.into_inner());
    core_activate_cyq_chen_strategy_backup(&source_path, &backup_id)
}

#[tauri::command]
async fn validate_expression_stock_pick_template_expression(
    source_path: String,
    expression: String,
) -> Result<ExpressionStockPickTemplateValidationData, String> {
    let source_path = source_path.trim().to_string();
    if source_path.is_empty() {
        return Err("数据目录为空，请先到数据管理页确认当前目录".to_string());
    }

    tauri::async_runtime::spawn_blocking(move || {
        let _cloud_guard = lianghua_app_facade::cloud_sync::SOURCE_ACCESS
            .read()
            .unwrap_or_else(|e| e.into_inner());
        core_validate_expression_stock_pick_template_expression(&source_path, expression)
    })
    .await
    .map_err(|error| error.to_string())?
}

#[tauri::command]
async fn run_expression_stock_pick(
    source_path: String,
    boards: Option<Vec<String>>,
    exclude_st_board: Option<bool>,
    reference_trade_date: Option<String>,
    lookback_periods: Option<usize>,
    scope_way: String,
    expression: String,
    consec_threshold: Option<usize>,
) -> Result<ExpressionStockPickResultData, String> {
    let source_path = source_path.trim().to_string();
    if source_path.is_empty() {
        return Err("数据目录为空，请先到数据管理页确认当前目录".to_string());
    }

    tauri::async_runtime::spawn_blocking(move || {
        let _cloud_guard = lianghua_app_facade::cloud_sync::SOURCE_ACCESS
            .read()
            .unwrap_or_else(|e| e.into_inner());
        core_run_expression_stock_pick(
            &source_path,
            boards,
            exclude_st_board,
            reference_trade_date,
            lookback_periods,
            scope_way,
            expression,
            consec_threshold,
        )
    })
    .await
    .map_err(|error| error.to_string())?
}

#[tauri::command]
fn run_concept_stock_pick(
    source_path: String,
    boards: Option<Vec<String>>,
    exclude_st_board: Option<bool>,
    trade_date: Option<String>,
    include_areas: Vec<String>,
    include_industries: Vec<String>,
    total_mv_min: Option<f64>,
    total_mv_max: Option<f64>,
    include_concepts: Vec<String>,
    exclude_concepts: Vec<String>,
    match_mode: String,
) -> Result<ConceptStockPickResultData, String> {
    let _cloud_guard = lianghua_app_facade::cloud_sync::SOURCE_ACCESS
        .read()
        .unwrap_or_else(|e| e.into_inner());
    core_run_concept_stock_pick(
        &source_path,
        boards,
        exclude_st_board,
        trade_date,
        include_areas,
        include_industries,
        total_mv_min,
        total_mv_max,
        include_concepts,
        exclude_concepts,
        match_mode,
    )
}

#[tauri::command]
fn resolve_watch_observe_watch_date(source_path: String) -> Result<String, String> {
    let _cloud_guard = lianghua_app_facade::cloud_sync::SOURCE_ACCESS
        .read()
        .unwrap_or_else(|e| e.into_inner());
    core_resolve_current_watch_observe_date(&source_path)
}

#[tauri::command]
fn list_watch_observe_reference_dates(source_path: String) -> Result<Vec<String>, String> {
    let _cloud_guard = lianghua_app_facade::cloud_sync::SOURCE_ACCESS
        .read()
        .unwrap_or_else(|e| e.into_inner());
    core_list_watch_observe_reference_dates(&source_path)
}

#[tauri::command]
async fn list_watch_observe_rows(
    app: tauri::AppHandle,
    source_path: Option<String>,
    rows: Option<Vec<WatchObserveUpsertPayload>>,
) -> Result<Vec<CoreWatchObserveRow>, String> {
    let stored_rows = match rows {
        Some(rows) => normalize_watch_observe_rows_payload(rows)?,
        None => read_watch_observe_storage(&app)?,
    };
    tauri::async_runtime::spawn_blocking(move || {
        let _cloud_guard = lianghua_app_facade::cloud_sync::SOURCE_ACCESS
            .read()
            .unwrap_or_else(|e| e.into_inner());
        core_hydrate_watch_observe_rows(source_path.as_deref(), &stored_rows)
    })
    .await
    .map_err(|error| error.to_string())?
}

#[tauri::command]
async fn refresh_watch_observe_rows(
    app: tauri::AppHandle,
    source_path: Option<String>,
    rows: Option<Vec<WatchObserveUpsertPayload>>,
) -> Result<WatchObserveSnapshotData, String> {
    let stored_rows = match rows {
        Some(rows) => normalize_watch_observe_rows_payload(rows)?,
        None => read_watch_observe_storage(&app)?,
    };
    tauri::async_runtime::spawn_blocking(move || {
        let _cloud_guard = lianghua_app_facade::cloud_sync::SOURCE_ACCESS
            .read()
            .unwrap_or_else(|e| e.into_inner());
        core_refresh_watch_observe_rows(source_path.as_deref(), &stored_rows)
    })
    .await
    .map_err(|error| error.to_string())?
}

#[tauri::command]
async fn list_watch_observe_indices(
    source_path: Option<String>,
    realtime: Option<bool>,
    realtime_provider: Option<String>,
) -> Result<Vec<WatchObserveIndexRow>, String> {
    tauri::async_runtime::spawn_blocking(move || {
        let _cloud_guard = lianghua_app_facade::cloud_sync::SOURCE_ACCESS
            .read()
            .unwrap_or_else(|e| e.into_inner());
        core_list_watch_observe_indices(
            source_path.as_deref(),
            realtime.unwrap_or(false),
            realtime_provider.as_deref(),
        )
    })
    .await
    .map_err(|error| error.to_string())?
}

#[cfg_attr(mobile, tauri::mobile_entry_point)]
pub fn run() {
    let builder = tauri::Builder::default().setup(|app| {
        if cfg!(debug_assertions) {
            app.handle().plugin(
                tauri_plugin_log::Builder::default()
                    .level(log::LevelFilter::Info)
                    .build(),
            )?;
        }
        if let Err(error) = warehouse::allow_warehouse_root(app.handle()) {
            log::warn!("failed to allow warehouse root in fs scope: {error}");
        }
        #[cfg(target_os = "linux")]
        if let Some(window) = app.get_webview_window("main") {
            use std::{cell::Cell, time::Duration};
            use tauri_plugin_dialog::{DialogExt, MessageDialogKind};
            use webkit2gtk::{
                glib::{self, prelude::ObjectExt},
                WebViewExt,
            };

            let app = app.handle().clone();
            window.with_webview(move |platform| {
                let attempts = Cell::new(0_usize);
                let last_termination = Cell::new(None::<std::time::Instant>);
                platform
                    .inner()
                    .connect_web_process_terminated(move |view, reason| {
                        if last_termination
                            .replace(Some(std::time::Instant::now()))
                            .is_some_and(|last| last.elapsed() >= Duration::from_secs(60))
                        {
                            attempts.set(0);
                        }
                        let delays = [250, 500, 1_000];
                        let attempt = attempts.get();
                        if let Some(&delay) = delays.get(attempt) {
                            attempts.set(attempt + 1);
                            eprintln!(
                            "WebKit 渲染进程退出（{reason:?}），{delay}ms 后重新加载主界面 {}/{}",
                            attempt + 1,
                            delays.len()
                        );
                            let view = view.downgrade();
                            glib::timeout_add_local_once(Duration::from_millis(delay), move || {
                                if let Some(view) = view.upgrade() {
                                    view.reload();
                                }
                            });
                        } else if attempt == delays.len() {
                            attempts.set(attempt + 1);
                            eprintln!("WebKit 渲染进程退出（{reason:?}），已用完自动重试");
                            app.dialog()
                                .message("主界面连续崩溃，自动恢复失败。请关闭并重新打开软件。")
                                .kind(MessageDialogKind::Error)
                                .show(|_| {});
                        }
                    });
            })?;
        }
        Ok(())
    });

    let builder = builder
        .plugin(tauri_plugin_dialog::init())
        .plugin(tauri_plugin_fs::init())
        .plugin(tauri_plugin_notification::init());

    builder
        .invoke_handler(tauri::generate_handler![
            task_control::get_resource_budget,
            task_control::begin_task_group,
            task_control::finish_task_group,
            task_control::control_task,
            cloud_sync_bridge::get_cloud_sync_config,
            cloud_sync_bridge::get_cloud_sync_setting_keys,
            cloud_sync_bridge::save_cloud_sync_config,
            cloud_sync_bridge::test_cloud_sync_connection,
            cloud_sync_bridge::list_cloud_sync_slots,
            cloud_sync_bridge::estimate_cloud_sync_upload,
            cloud_sync_bridge::run_cloud_sync,
            cloud_sync_bridge::preview_cloud_sync_slot,
            cloud_sync_bridge::resolve_cloud_sync_slot,
            cloud_sync_bridge::transfer_cloud_sync_slot,
            warehouse::get_warehouse_root,
            warehouse::set_warehouse_root,
            warehouse::move_warehouse_source,
            #[cfg(target_os = "android")]
            warehouse::request_android_warehouse_access,
            #[cfg(target_os = "android")]
            warehouse::pick_android_warehouse_directory,
            allow_import_path,
            copy_import_file_to_appdata,
            preview_managed_source_dataset,
            export_managed_source_directory,
            export_managed_source_directory_mobile,
            export_managed_source_file,
            import_managed_source_zip,
            delete_managed_result_db,
            delete_managed_cyq_chen_storage,
            get_managed_strategy_assets_status,
            import_managed_strategy_backup,
            auto_backup_managed_active_strategy_on_entry,
            get_managed_strategy_backup_diff,
            backup_managed_active_strategy,
            create_managed_empty_strategy_backup,
            activate_managed_strategy_backup,
            delete_managed_strategy_backup,
            update_managed_strategy_backup_description,
            export_managed_strategy_backup_file,
            export_managed_strategy_bundle,
            get_data_download_status,
            get_download_compute_overview,
            check_databases,
            repair_database_issues,
            get_indicator_manage_page,
            save_indicator_manage_page,
            run_stock_data_indicator_columns_delete,
            run_stock_data_indicator_columns_rebuild,
            run_panel_indicators_rebuild,
            run_five_day_indicators_rebuild,
            run_data_download,
            run_dragon_tiger_download,
            run_five_day_intraday_download,
            run_company_fundamentals_download,
            run_shareholder_count_download,
            run_missing_stock_repair,
            run_ths_concept_download,
            run_concept_most_related_repair,
            list_stock_lookup_rows,
            get_trigger_trade_date_options,
            get_strategy_trigger_overview_page,
            get_expression_capabilities,
            validate_intraday_monitor_template_expression,
            get_all_market_monitor_snapshot,
            set_all_market_volume_ratio_paused,
            manage_volume_ratio_cache,
            manage_five_day_intraday_cache,
            data_source_session::open_data_source_login,
            data_source_session::use_data_source_session,
            data_source_session::stop_data_source_session,
            data_source_session::data_source_sessions,
            get_stock_detail_page,
            get_stock_detail_kline_indicators,
            get_index_detail_kline,
            get_stock_detail_overview,
            get_stock_detail_company,
            get_stock_detail_prev_opportunities,
            get_stock_detail_cyq,
            get_stock_detail_realtime,
            get_stock_detail_intraday,
            list_strategy_trigger_similarity_benchmark_index_codes,
            get_strategy_trigger_similarity_page,
            get_strategy_trigger_similarity_ranking_page,
            get_strategy_trigger_similarity_ranking_progress,
            run_strategy_trigger_similarity_ranking,
            run_strategy_trigger_similarity_ranking_range,
            get_market_analysis,
            get_market_state_panel,
            get_market_panel_config,
            save_market_panel_config,
            save_market_panel_config_structured,
            reset_market_panel_config,
            get_dragon_tiger_market_data,
            get_dragon_tiger_stock_detail,
            get_dragon_tiger_seat_statistics,
            get_market_contribution,
            get_ranking_compute_status,
            preview_ranking_score_calculation_warnings,
            run_ranking_score_calculation,
            run_concept_performance_compute,
            run_cyq_compute,
            run_cyq_chen_compute,
            run_cyq_chen_single_stock_test,
            get_cyq_chen_strategy_page,
            save_cyq_chen_strategy_file,
            check_cyq_chen_strategy_file_draft,
            backup_cyq_chen_strategy_file,
            auto_backup_cyq_chen_strategy_file_on_entry,
            create_empty_cyq_chen_strategy_backup,
            import_cyq_chen_strategy_backup,
            delete_cyq_chen_strategy_backup,
            export_cyq_chen_active_strategy_file,
            export_cyq_chen_strategy_backup_file,
            export_cyq_chen_strategy_bundle,
            get_cyq_chen_strategy_backup_diff,
            activate_cyq_chen_strategy_backup,
            get_strategy_manage_page,
            set_strategy_manage_rule_enabled,
            check_strategy_manage_rule_draft,
            create_strategy_manage_rule,
            remove_strategy_manage_rules,
            update_strategy_manage_rule,
            save_strategy_manage_raw_toml,
            get_stock_pick_options,
            get_chart_indicator_settings,
            validate_chart_indicator_settings,
            save_chart_indicator_settings,
            validate_expression_stock_pick_template_expression,
            run_expression_stock_pick,
            run_concept_stock_pick,
            list_watch_observe_reference_dates,
            list_watch_observe_indices,
            list_watch_observe_rows,
            refresh_watch_observe_rows,
            resolve_watch_observe_watch_date,
            research_bridge::get_research_init_meta,
            research_bridge::run_opportunity_research,
            research_bridge::run_chip_research,
            research_bridge::run_chip_stock_trace,
            research_bridge::run_market_research,
            research_bridge::run_market_expr_study,
            research_bridge::run_cross_day_matrix,
            research_bridge::get_research_sample_kline,
            research_bridge::save_research_preset,
            research_bridge::delete_research_preset,
            watch_bridge::watch_command
        ])
        .build(tauri::generate_context!())
        .expect("error while building tauri application")
        .run(|_, event| {
            if matches!(event, tauri::RunEvent::Exit) {
                if let Err(error) = market::volume_ratio::set_fetch_paused(true) {
                    log::warn!("退出时提交量比缓存失败: {error}");
                }
            }
        });
}
