use std::time::Instant;

use lianghua_app_data::download::{
    get_data_download_status as core_get_data_download_status,
    get_indicator_manage_page as core_get_indicator_manage_page,
    prepare_concept_most_related_repair_run as core_prepare_concept_most_related_repair_run,
    prepare_concept_performance_repair_run as core_prepare_concept_performance_repair_run,
    prepare_data_download_run as core_prepare_data_download_run,
    prepare_dragon_tiger_download_run as core_prepare_dragon_tiger_download_run,
    prepare_missing_stock_repair_run as core_prepare_missing_stock_repair_run,
    prepare_panel_indicators_rebuild_run as core_prepare_panel_indicators_rebuild_run,
    prepare_stock_data_indicator_columns_delete_run as core_prepare_stock_data_indicator_columns_delete_run,
    prepare_stock_data_indicator_columns_rebuild_run as core_prepare_stock_data_indicator_columns_rebuild_run,
    prepare_ths_concept_download_run as core_prepare_ths_concept_download_run,
    run_prepared_concept_most_related_repair as core_run_prepared_concept_most_related_repair,
    run_prepared_concept_performance_repair as core_run_prepared_concept_performance_repair,
    run_prepared_data_download as core_run_prepared_data_download,
    run_prepared_dragon_tiger_download as core_run_prepared_dragon_tiger_download,
    run_prepared_missing_stock_repair as core_run_prepared_missing_stock_repair,
    run_prepared_panel_indicators_rebuild as core_run_prepared_panel_indicators_rebuild,
    run_prepared_stock_data_indicator_columns_delete as core_run_prepared_stock_data_indicator_columns_delete,
    run_prepared_stock_data_indicator_columns_rebuild as core_run_prepared_stock_data_indicator_columns_rebuild,
    run_prepared_ths_concept_download as core_run_prepared_ths_concept_download,
    save_indicator_manage_page as core_save_indicator_manage_page,
    ConceptMostRelatedRepairRunInput as CoreConceptMostRelatedRepairRunInput,
    ConceptPerformanceRepairRunInput as CoreConceptPerformanceRepairRunInput,
    DataDownloadRunInput as CoreDataDownloadRunInput, DataDownloadRunResult, DataDownloadStatus,
    DragonTigerDownloadRunInput as CoreDragonTigerDownloadRunInput,
    IndicatorManageDraft as CoreIndicatorManageDraft, IndicatorManagePageData,
    MissingStockRepairRunInput as CoreMissingStockRepairRunInput,
    PanelIndicatorsRebuildRunInput as CorePanelIndicatorsRebuildRunInput,
    StockDataIndicatorColumnsDeleteRunInput as CoreStockDataIndicatorColumnsDeleteRunInput,
    StockDataIndicatorColumnsRebuildRunInput as CoreStockDataIndicatorColumnsRebuildRunInput,
    ThsConceptDownloadRunInput as CoreThsConceptDownloadRunInput,
};
use lianghua_app_data::download::{
    prepare_company_fundamentals_download_run as core_prepare_company_fundamentals_download_run,
    prepare_shareholder_count_download_run as core_prepare_shareholder_count_download_run,
    run_prepared_company_download as core_run_prepared_company_download,
    CompanyDownloadRunInput as CoreCompanyDownloadRunInput,
    PreparedCompanyDownloadRun as CorePreparedCompanyDownloadRun,
};
use lianghua_download::download::runner::DownloadProgress as CoreDownloadProgress;
use serde::{Deserialize, Serialize};
use tauri::Emitter;

#[derive(Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DataDownloadRequest {
    download_id: String,
    #[serde(default)]
    task_group: Option<String>,
    source_path: String,
    token: String,
    start_date: String,
    end_date: String,
    threads: usize,
    retry_times: usize,
    limit_calls_per_min: usize,
    include_turnover: bool,
    allow_stale_stock_list: bool,
    #[serde(default)]
    allow_cyq_chen_strategy_rebuild: bool,
    chip_model: Option<String>,
}

#[derive(Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MissingStockRepairRequest {
    download_id: String,
    #[serde(default)]
    task_group: Option<String>,
    source_path: String,
    token: String,
    threads: usize,
    retry_times: usize,
    limit_calls_per_min: usize,
    include_turnover: bool,
}

#[derive(Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DragonTigerDownloadRequest {
    download_id: String,
    #[serde(default)]
    task_group: Option<String>,
    source_path: String,
    token: String,
    start_date: String,
    end_date: String,
    retry_times: usize,
    limit_calls_per_min: usize,
}

#[derive(Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CompanyDownloadRequest {
    download_id: String,
    #[serde(default)]
    task_group: Option<String>,
    source_path: String,
    token: String,
    start_date: String,
    end_date: String,
    threads: usize,
    retry_times: usize,
    limit_calls_per_min: usize,
    #[serde(default)]
    refresh_quarters: Option<usize>,
}

#[derive(Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ThsConceptDownloadRequest {
    download_id: String,
    #[serde(default)]
    task_group: Option<String>,
    source_path: String,
    retry_enabled: bool,
    retry_times: usize,
    retry_interval_secs: u64,
    concurrent_enabled: bool,
    worker_threads: usize,
}

#[derive(Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConceptPerformanceRepairRequest {
    download_id: String,
    #[serde(default)]
    task_group: Option<String>,
    source_path: String,
}

#[derive(Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConceptMostRelatedRepairRequest {
    download_id: String,
    #[serde(default)]
    task_group: Option<String>,
    source_path: String,
}

#[derive(Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StockDataIndicatorColumnsDeleteRequest {
    download_id: String,
    #[serde(default)]
    task_group: Option<String>,
    source_path: String,
}

#[derive(Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StockDataIndicatorColumnsRebuildRequest {
    download_id: String,
    #[serde(default)]
    task_group: Option<String>,
    source_path: String,
}

#[derive(Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PanelIndicatorsRebuildRequest {
    download_id: String,
    #[serde(default)]
    task_group: Option<String>,
    source_path: String,
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct DataDownloadEventPayload {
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

fn emit_data_download_event(app: &tauri::AppHandle, payload: DataDownloadEventPayload) {
    if let Err(emit_error) = app.emit("data-download-status", payload) {
        log::warn!("failed to emit data download event: {}", emit_error);
    }
}

fn emit_core_download_progress(
    app: &tauri::AppHandle,
    download_id: &str,
    action: &str,
    action_label: &str,
    elapsed_ms: u64,
    progress: CoreDownloadProgress,
) {
    emit_data_download_event(
        app,
        DataDownloadEventPayload {
            download_id: download_id.to_string(),
            phase: progress.phase,
            action: action.to_string(),
            action_label: action_label.to_string(),
            elapsed_ms,
            finished: progress.finished as u64,
            total: progress.total as u64,
            current_label: progress.current_label,
            message: progress.message,
        },
    );
}

fn format_completion_detail_tail(details: &[String]) -> String {
    let details = details
        .iter()
        .map(|detail| detail.trim().trim_end_matches('。').trim())
        .filter(|detail| !detail.is_empty())
        .collect::<Vec<_>>();
    if details.is_empty() {
        String::new()
    } else {
        format!("；{}", details.join("；"))
    }
}

#[tauri::command]
pub fn get_data_download_status(source_path: String) -> Result<DataDownloadStatus, String> {
    let _cloud_guard = lianghua_app_facade::cloud_sync::SOURCE_ACCESS
        .read()
        .unwrap_or_else(|e| e.into_inner());
    core_get_data_download_status(&source_path)
}

#[tauri::command]
pub fn get_indicator_manage_page(source_path: String) -> Result<IndicatorManagePageData, String> {
    let _cloud_guard = lianghua_app_facade::cloud_sync::SOURCE_ACCESS
        .read()
        .unwrap_or_else(|e| e.into_inner());
    core_get_indicator_manage_page(&source_path)
}

#[tauri::command]
pub fn save_indicator_manage_page(
    source_path: String,
    items: Vec<CoreIndicatorManageDraft>,
) -> Result<IndicatorManagePageData, String> {
    let _cloud_guard = lianghua_app_facade::cloud_sync::SOURCE_ACCESS
        .read()
        .unwrap_or_else(|e| e.into_inner());
    core_save_indicator_manage_page(&source_path, items)
}

#[tauri::command]
pub async fn run_stock_data_indicator_columns_delete(
    app: tauri::AppHandle,
    request: StockDataIndicatorColumnsDeleteRequest,
) -> Result<DataDownloadRunResult, String> {
    crate::task_control::run(
        app.clone(),
        request.download_id.clone(),
        request.source_path.clone(),
        request.task_group.clone(),
        move || {
            let download_id = request.download_id.trim().to_string();
            if download_id.is_empty() {
                return Err("download_id 不能为空".to_string());
            }

            let prepared = {
                core_prepare_stock_data_indicator_columns_delete_run(
                    CoreStockDataIndicatorColumnsDeleteRunInput {
                        source_path: request.source_path,
                    },
                )?
            };
            let action = prepared.action.clone();
            let action_label = prepared.action_label.clone();
            emit_data_download_event(
                &app,
                DataDownloadEventPayload {
                    download_id: download_id.clone(),
                    phase: "started".to_string(),
                    action: action.clone(),
                    action_label: action_label.clone(),
                    elapsed_ms: 0,
                    finished: 0,
                    total: 0,
                    current_label: None,
                    message: format!("{action_label} 已启动，正在准备删除行情指标列。"),
                },
            );

            let started_at = Instant::now();
            let result = (|| -> Result<DataDownloadRunResult, String> {
                let progress_app = app.clone();
                let progress_download_id = download_id.clone();
                let progress_action = action.clone();
                let progress_action_label = action_label.clone();
                let progress_started_at = started_at;
                let progress_cb = move |progress: CoreDownloadProgress| {
                    emit_core_download_progress(
                        &progress_app,
                        progress_download_id.as_str(),
                        progress_action.as_str(),
                        progress_action_label.as_str(),
                        progress_started_at.elapsed().as_millis() as u64,
                        progress,
                    );
                };

                let mut run_result = core_run_prepared_stock_data_indicator_columns_delete(
                    &prepared,
                    Some(&progress_cb),
                )?;
                run_result.elapsed_ms = started_at.elapsed().as_millis() as u64;
                Ok(run_result)
            })();

            match &result {
                Ok(run_result) => emit_data_download_event(
                    &app,
                    DataDownloadEventPayload {
                        download_id: download_id.clone(),
                        phase: "completed".to_string(),
                        action: action.clone(),
                        action_label: action_label.clone(),
                        elapsed_ms: run_result.elapsed_ms,
                        finished: run_result.summary.success_count
                            + run_result.summary.failed_count,
                        total: run_result.summary.success_count + run_result.summary.failed_count,
                        current_label: None,
                        message: format!(
                            "{} 已完成，共删除 {} 列。",
                            action_label, run_result.summary.success_count
                        ),
                    },
                ),
                Err(error) => emit_data_download_event(
                    &app,
                    DataDownloadEventPayload {
                        download_id: download_id.clone(),
                        phase: "failed".to_string(),
                        action: action.clone(),
                        action_label: action_label.clone(),
                        elapsed_ms: started_at.elapsed().as_millis() as u64,
                        finished: 0,
                        total: 0,
                        current_label: None,
                        message: format!("{} 失败: {}", action_label, error),
                    },
                ),
            }

            result
        },
    )
    .await
}

#[tauri::command]
pub async fn run_stock_data_indicator_columns_rebuild(
    app: tauri::AppHandle,
    request: StockDataIndicatorColumnsRebuildRequest,
) -> Result<DataDownloadRunResult, String> {
    crate::task_control::run(
        app.clone(),
        request.download_id.clone(),
        request.source_path.clone(),
        request.task_group.clone(),
        move || {
            let download_id = request.download_id.trim().to_string();
            if download_id.is_empty() {
                return Err("download_id 不能为空".to_string());
            }

            let prepared = {
                core_prepare_stock_data_indicator_columns_rebuild_run(
                    CoreStockDataIndicatorColumnsRebuildRunInput {
                        source_path: request.source_path,
                    },
                )?
            };
            let action = prepared.action.clone();
            let action_label = prepared.action_label.clone();
            emit_data_download_event(
                &app,
                DataDownloadEventPayload {
                    download_id: download_id.clone(),
                    phase: "started".to_string(),
                    action: action.clone(),
                    action_label: action_label.clone(),
                    elapsed_ms: 0,
                    finished: 0,
                    total: 0,
                    current_label: None,
                    message: format!("{action_label} 已启动，正在准备补算行情指标列。"),
                },
            );

            let started_at = Instant::now();
            let result = (|| -> Result<DataDownloadRunResult, String> {
                let progress_app = app.clone();
                let progress_download_id = download_id.clone();
                let progress_action = action.clone();
                let progress_action_label = action_label.clone();
                let progress_started_at = started_at;
                let progress_cb = move |progress: CoreDownloadProgress| {
                    emit_core_download_progress(
                        &progress_app,
                        progress_download_id.as_str(),
                        progress_action.as_str(),
                        progress_action_label.as_str(),
                        progress_started_at.elapsed().as_millis() as u64,
                        progress,
                    );
                };

                let mut run_result = core_run_prepared_stock_data_indicator_columns_rebuild(
                    &prepared,
                    Some(&progress_cb),
                )?;
                run_result.elapsed_ms = started_at.elapsed().as_millis() as u64;
                Ok(run_result)
            })();

            match &result {
                Ok(run_result) => emit_data_download_event(
                    &app,
                    DataDownloadEventPayload {
                        download_id: download_id.clone(),
                        phase: "completed".to_string(),
                        action: action.clone(),
                        action_label: action_label.clone(),
                        elapsed_ms: run_result.elapsed_ms,
                        finished: run_result.summary.success_count
                            + run_result.summary.failed_count,
                        total: run_result.summary.success_count + run_result.summary.failed_count,
                        current_label: None,
                        message: format!(
                            "{} 已完成，共补算 {} 组，回写 {} 行。",
                            action_label,
                            run_result.summary.success_count,
                            run_result.summary.saved_rows
                        ),
                    },
                ),
                Err(error) => emit_data_download_event(
                    &app,
                    DataDownloadEventPayload {
                        download_id: download_id.clone(),
                        phase: "failed".to_string(),
                        action: action.clone(),
                        action_label: action_label.clone(),
                        elapsed_ms: started_at.elapsed().as_millis() as u64,
                        finished: 0,
                        total: 0,
                        current_label: None,
                        message: format!("{} 失败: {}", action_label, error),
                    },
                ),
            }

            result
        },
    )
    .await
}

#[tauri::command]
pub async fn run_panel_indicators_rebuild(
    app: tauri::AppHandle,
    request: PanelIndicatorsRebuildRequest,
) -> Result<DataDownloadRunResult, String> {
    crate::task_control::run(
        app.clone(),
        request.download_id.clone(),
        request.source_path.clone(),
        request.task_group.clone(),
        move || {
            let download_id = request.download_id.trim().to_string();
            if download_id.is_empty() {
                return Err("download_id 不能为空".to_string());
            }

            let prepared = core_prepare_panel_indicators_rebuild_run(
                CorePanelIndicatorsRebuildRunInput {
                    source_path: request.source_path,
                },
            )?;
            let action = prepared.action.clone();
            let action_label = prepared.action_label.clone();
            emit_data_download_event(
                &app,
                DataDownloadEventPayload {
                    download_id: download_id.clone(),
                    phase: "started".to_string(),
                    action: action.clone(),
                    action_label: action_label.clone(),
                    elapsed_ms: 0,
                    finished: 0,
                    total: 0,
                    current_label: None,
                    message: format!("{action_label} 已启动，正在准备单独重算市场/横截面指标。"),
                },
            );

            let started_at = Instant::now();
            let result = (|| -> Result<DataDownloadRunResult, String> {
                let progress_app = app.clone();
                let progress_download_id = download_id.clone();
                let progress_action = action.clone();
                let progress_action_label = action_label.clone();
                let progress_started_at = started_at;
                let progress_cb = move |progress: CoreDownloadProgress| {
                    emit_core_download_progress(
                        &progress_app,
                        progress_download_id.as_str(),
                        progress_action.as_str(),
                        progress_action_label.as_str(),
                        progress_started_at.elapsed().as_millis() as u64,
                        progress,
                    );
                };

                let mut run_result =
                    core_run_prepared_panel_indicators_rebuild(&prepared, Some(&progress_cb))?;
                run_result.elapsed_ms = started_at.elapsed().as_millis() as u64;
                Ok(run_result)
            })();

            match &result {
                Ok(run_result) => emit_data_download_event(
                    &app,
                    DataDownloadEventPayload {
                        download_id: download_id.clone(),
                        phase: "completed".to_string(),
                        action: action.clone(),
                        action_label: action_label.clone(),
                        elapsed_ms: run_result.elapsed_ms,
                        finished: run_result.summary.success_count
                            + run_result.summary.failed_count,
                        total: run_result.summary.success_count + run_result.summary.failed_count,
                        current_label: None,
                        message: format!(
                            "{} 已完成，共重算 {} 个交易日。",
                            action_label, run_result.summary.success_count
                        ),
                    },
                ),
                Err(error) => emit_data_download_event(
                    &app,
                    DataDownloadEventPayload {
                        download_id: download_id.clone(),
                        phase: "failed".to_string(),
                        action: action.clone(),
                        action_label: action_label.clone(),
                        elapsed_ms: started_at.elapsed().as_millis() as u64,
                        finished: 0,
                        total: 0,
                        current_label: None,
                        message: format!("{} 失败: {}", action_label, error),
                    },
                ),
            }

            result
        },
    )
    .await
}

#[tauri::command]
pub async fn run_data_download(
    app: tauri::AppHandle,
    request: DataDownloadRequest,
) -> Result<DataDownloadRunResult, String> {
    crate::task_control::run(
        app.clone(),
        request.download_id.clone(),
        request.source_path.clone(),
        request.task_group.clone(),
        move || {
            let download_id = request.download_id.trim().to_string();
            if download_id.is_empty() {
                return Err("download_id 不能为空".to_string());
            }

            let prepared = {
                core_prepare_data_download_run(CoreDataDownloadRunInput {
                    source_path: request.source_path,
                    token: request.token,
                    start_date: request.start_date,
                    end_date: request.end_date,
                    threads: request.threads,
                    retry_times: request.retry_times,
                    limit_calls_per_min: request.limit_calls_per_min,
                    include_turnover: request.include_turnover,
                    allow_stale_stock_list: request.allow_stale_stock_list,
                    allow_cyq_chen_strategy_rebuild: request.allow_cyq_chen_strategy_rebuild,
                    chip_model: request.chip_model,
                })?
            };
            let action = prepared.action.clone();
            let action_label = prepared.action_label.clone();
            emit_data_download_event(
                &app,
                DataDownloadEventPayload {
                    download_id: download_id.clone(),
                    phase: "started".to_string(),
                    action: action.clone(),
                    action_label: action_label.clone(),
                    elapsed_ms: 0,
                    finished: 0,
                    total: 0,
                    current_label: None,
                    message: format!("{action_label} 已启动，正在准备执行下载。"),
                },
            );

            let started_at = Instant::now();
            let result = (|| -> Result<DataDownloadRunResult, String> {
                let progress_app = app.clone();
                let progress_download_id = download_id.clone();
                let progress_action = action.clone();
                let progress_action_label = action_label.clone();
                let progress_started_at = started_at;
                let progress_cb = move |progress: CoreDownloadProgress| {
                    emit_core_download_progress(
                        &progress_app,
                        progress_download_id.as_str(),
                        progress_action.as_str(),
                        progress_action_label.as_str(),
                        progress_started_at.elapsed().as_millis() as u64,
                        progress,
                    );
                };

                let mut run_result =
                    core_run_prepared_data_download(&prepared, Some(&progress_cb))?;
                run_result.elapsed_ms = started_at.elapsed().as_millis() as u64;
                Ok(run_result)
            })();

            match &result {
                Ok(run_result) => emit_data_download_event(
                    &app,
                    DataDownloadEventPayload {
                        download_id: download_id.clone(),
                        phase: "completed".to_string(),
                        action: action.clone(),
                        action_label: action_label.clone(),
                        elapsed_ms: run_result.elapsed_ms,
                        finished: run_result.summary.success_count
                            + run_result.summary.failed_count,
                        total: run_result.summary.success_count + run_result.summary.failed_count,
                        current_label: None,
                        message: format!(
                            "{} 已完成，成功 {} 只，失败 {} 只{}。",
                            action_label,
                            run_result.summary.success_count,
                            run_result.summary.failed_count,
                            format_completion_detail_tail(&run_result.completion_details)
                        ),
                    },
                ),
                Err(error) => emit_data_download_event(
                    &app,
                    DataDownloadEventPayload {
                        download_id: download_id.clone(),
                        phase: "failed".to_string(),
                        action: action.clone(),
                        action_label: action_label.clone(),
                        elapsed_ms: started_at.elapsed().as_millis() as u64,
                        finished: 0,
                        total: 0,
                        current_label: None,
                        message: format!("{} 失败: {}", action_label, error),
                    },
                ),
            }

            result
        },
    )
    .await
}

#[tauri::command]
pub async fn run_dragon_tiger_download(
    app: tauri::AppHandle,
    request: DragonTigerDownloadRequest,
) -> Result<DataDownloadRunResult, String> {
    crate::task_control::run(
        app.clone(),
        request.download_id.clone(),
        request.source_path.clone(),
        request.task_group.clone(),
        move || {
            let download_id = request.download_id.trim().to_string();
            if download_id.is_empty() {
                return Err("download_id 不能为空".to_string());
            }

            let prepared = {
                core_prepare_dragon_tiger_download_run(CoreDragonTigerDownloadRunInput {
                    source_path: request.source_path,
                    token: request.token,
                    start_date: request.start_date,
                    end_date: request.end_date,
                    retry_times: request.retry_times,
                    limit_calls_per_min: request.limit_calls_per_min,
                })?
            };
            let action = prepared.action.clone();
            let action_label = prepared.action_label.clone();
            emit_data_download_event(
                &app,
                DataDownloadEventPayload {
                    download_id: download_id.clone(),
                    phase: "started".to_string(),
                    action: action.clone(),
                    action_label: action_label.clone(),
                    elapsed_ms: 0,
                    finished: 0,
                    total: 0,
                    current_label: None,
                    message: format!("{action_label} 已启动，正在准备执行下载。"),
                },
            );

            let started_at = Instant::now();
            let result = (|| -> Result<DataDownloadRunResult, String> {
                let progress_app = app.clone();
                let progress_download_id = download_id.clone();
                let progress_action = action.clone();
                let progress_action_label = action_label.clone();
                let progress_started_at = started_at;
                let progress_cb = move |progress: CoreDownloadProgress| {
                    emit_core_download_progress(
                        &progress_app,
                        progress_download_id.as_str(),
                        progress_action.as_str(),
                        progress_action_label.as_str(),
                        progress_started_at.elapsed().as_millis() as u64,
                        progress,
                    );
                };

                let mut run_result =
                    core_run_prepared_dragon_tiger_download(&prepared, Some(&progress_cb))?;
                run_result.elapsed_ms = started_at.elapsed().as_millis() as u64;
                Ok(run_result)
            })();

            match &result {
                Ok(run_result) => emit_data_download_event(
                    &app,
                    DataDownloadEventPayload {
                        download_id: download_id.clone(),
                        phase: "completed".to_string(),
                        action: action.clone(),
                        action_label: action_label.clone(),
                        elapsed_ms: run_result.elapsed_ms,
                        finished: run_result.summary.success_count,
                        total: run_result.summary.success_count,
                        current_label: None,
                        message: format!(
                            "{} 已完成，同步 {} 个交易日，写入 {} 行{}。",
                            action_label,
                            run_result.summary.success_count,
                            run_result.summary.saved_rows,
                            format_completion_detail_tail(&run_result.completion_details)
                        ),
                    },
                ),
                Err(error) => emit_data_download_event(
                    &app,
                    DataDownloadEventPayload {
                        download_id: download_id.clone(),
                        phase: "failed".to_string(),
                        action: action.clone(),
                        action_label: action_label.clone(),
                        elapsed_ms: started_at.elapsed().as_millis() as u64,
                        finished: 0,
                        total: 0,
                        current_label: None,
                        message: format!("{} 失败: {}", action_label, error),
                    },
                ),
            }

            result
        },
    )
    .await
}

async fn run_company_download_task(
    app: tauri::AppHandle,
    request: CompanyDownloadRequest,
    lane: &'static str,
    prepare: fn(CoreCompanyDownloadRunInput) -> Result<CorePreparedCompanyDownloadRun, String>,
) -> Result<DataDownloadRunResult, String> {
    crate::task_control::run_in_lane(
        app.clone(),
        request.download_id.clone(),
        request.source_path.clone(),
        request.task_group.clone(),
        lane,
        move || {
            let download_id = request.download_id.trim().to_string();
            if download_id.is_empty() {
                return Err("download_id 不能为空".to_string());
            }

            let prepared = {
                prepare(CoreCompanyDownloadRunInput {
                    source_path: request.source_path,
                    token: request.token,
                    start_date: request.start_date,
                    end_date: request.end_date,
                    threads: request.threads,
                    retry_times: request.retry_times,
                    limit_calls_per_min: request.limit_calls_per_min,
                    refresh_quarters: request.refresh_quarters,
                })?
            };
            let action = prepared.action.clone();
            let action_label = prepared.action_label.clone();
            emit_data_download_event(
                &app,
                DataDownloadEventPayload {
                    download_id: download_id.clone(),
                    phase: "started".to_string(),
                    action: action.clone(),
                    action_label: action_label.clone(),
                    elapsed_ms: 0,
                    finished: 0,
                    total: 0,
                    current_label: None,
                    message: format!("{action_label} 已启动，正在准备执行下载。"),
                },
            );

            let started_at = Instant::now();
            let result = (|| -> Result<DataDownloadRunResult, String> {
                let progress_app = app.clone();
                let progress_download_id = download_id.clone();
                let progress_action = action.clone();
                let progress_action_label = action_label.clone();
                let progress_started_at = started_at;
                let progress_cb = move |progress: CoreDownloadProgress| {
                    emit_core_download_progress(
                        &progress_app,
                        progress_download_id.as_str(),
                        progress_action.as_str(),
                        progress_action_label.as_str(),
                        progress_started_at.elapsed().as_millis() as u64,
                        progress,
                    );
                };

                let mut run_result =
                    core_run_prepared_company_download(&prepared, Some(&progress_cb))?;
                run_result.elapsed_ms = started_at.elapsed().as_millis() as u64;
                Ok(run_result)
            })();

            match &result {
                Ok(run_result) => emit_data_download_event(
                    &app,
                    DataDownloadEventPayload {
                        download_id: download_id.clone(),
                        phase: "completed".to_string(),
                        action: action.clone(),
                        action_label: action_label.clone(),
                        elapsed_ms: run_result.elapsed_ms,
                        finished: run_result.summary.success_count
                            + run_result.summary.failed_count,
                        total: run_result.summary.success_count + run_result.summary.failed_count,
                        current_label: None,
                        message: format!(
                            "{} 已完成，同步 {} 只股票，写入 {} 行{}。",
                            action_label,
                            run_result.summary.success_count,
                            run_result.summary.saved_rows,
                            format_completion_detail_tail(&run_result.completion_details)
                        ),
                    },
                ),
                Err(error) => emit_data_download_event(
                    &app,
                    DataDownloadEventPayload {
                        download_id: download_id.clone(),
                        phase: "failed".to_string(),
                        action: action.clone(),
                        action_label: action_label.clone(),
                        elapsed_ms: started_at.elapsed().as_millis() as u64,
                        finished: 0,
                        total: 0,
                        current_label: None,
                        message: format!("{} 失败: {}", action_label, error),
                    },
                ),
            }

            result
        },
    )
    .await
}

#[tauri::command]
pub async fn run_company_fundamentals_download(
    app: tauri::AppHandle,
    request: CompanyDownloadRequest,
) -> Result<DataDownloadRunResult, String> {
    run_company_download_task(
        app,
        request,
        "fundamentals",
        core_prepare_company_fundamentals_download_run,
    )
    .await
}

#[tauri::command]
pub async fn run_shareholder_count_download(
    app: tauri::AppHandle,
    request: CompanyDownloadRequest,
) -> Result<DataDownloadRunResult, String> {
    run_company_download_task(
        app,
        request,
        "shareholders",
        core_prepare_shareholder_count_download_run,
    )
    .await
}

#[tauri::command]
pub async fn run_concept_most_related_repair(
    app: tauri::AppHandle,
    request: ConceptMostRelatedRepairRequest,
) -> Result<DataDownloadRunResult, String> {
    crate::task_control::run(
        app.clone(),
        request.download_id.clone(),
        request.source_path.clone(),
        request.task_group.clone(),
        move || {
            let download_id = request.download_id.trim().to_string();
            if download_id.is_empty() {
                return Err("download_id 不能为空".to_string());
            }

            let prepared = {
                core_prepare_concept_most_related_repair_run(
                    CoreConceptMostRelatedRepairRunInput {
                        source_path: request.source_path,
                    },
                )?
            };
            let action = prepared.action.clone();
            let action_label = prepared.action_label.clone();
            emit_data_download_event(
                &app,
                DataDownloadEventPayload {
                    download_id: download_id.clone(),
                    phase: "started".to_string(),
                    action: action.clone(),
                    action_label: action_label.clone(),
                    elapsed_ms: 0,
                    finished: 0,
                    total: 0,
                    current_label: None,
                    message: format!("{action_label} 已启动，正在准备补算最相关概念。"),
                },
            );

            let started_at = Instant::now();
            let result = (|| -> Result<DataDownloadRunResult, String> {
                let progress_app = app.clone();
                let progress_download_id = download_id.clone();
                let progress_action = action.clone();
                let progress_action_label = action_label.clone();
                let progress_started_at = started_at;
                let progress_cb = move |progress: CoreDownloadProgress| {
                    emit_core_download_progress(
                        &progress_app,
                        progress_download_id.as_str(),
                        progress_action.as_str(),
                        progress_action_label.as_str(),
                        progress_started_at.elapsed().as_millis() as u64,
                        progress,
                    );
                };

                let mut run_result =
                    core_run_prepared_concept_most_related_repair(&prepared, Some(&progress_cb))?;
                run_result.elapsed_ms = started_at.elapsed().as_millis() as u64;
                Ok(run_result)
            })();

            match &result {
                Ok(run_result) => emit_data_download_event(
                    &app,
                    DataDownloadEventPayload {
                        download_id: download_id.clone(),
                        phase: "completed".to_string(),
                        action: action.clone(),
                        action_label: action_label.clone(),
                        elapsed_ms: run_result.elapsed_ms,
                        finished: run_result.summary.success_count
                            + run_result.summary.failed_count,
                        total: run_result.summary.success_count + run_result.summary.failed_count,
                        current_label: None,
                        message: format!(
                            "{} 已完成，更新 {} 行。",
                            action_label, run_result.summary.saved_rows
                        ),
                    },
                ),
                Err(error) => emit_data_download_event(
                    &app,
                    DataDownloadEventPayload {
                        download_id: download_id.clone(),
                        phase: "failed".to_string(),
                        action: action.clone(),
                        action_label: action_label.clone(),
                        elapsed_ms: started_at.elapsed().as_millis() as u64,
                        finished: 0,
                        total: 0,
                        current_label: None,
                        message: format!("{} 失败: {}", action_label, error),
                    },
                ),
            }

            result
        },
    )
    .await
}

#[tauri::command]
pub async fn run_missing_stock_repair(
    app: tauri::AppHandle,
    request: MissingStockRepairRequest,
) -> Result<DataDownloadRunResult, String> {
    crate::task_control::run(
        app.clone(),
        request.download_id.clone(),
        request.source_path.clone(),
        request.task_group.clone(),
        move || {
            let download_id = request.download_id.trim().to_string();
            if download_id.is_empty() {
                return Err("download_id 不能为空".to_string());
            }

            let prepared = {
                core_prepare_missing_stock_repair_run(CoreMissingStockRepairRunInput {
                    source_path: request.source_path,
                    token: request.token,
                    threads: request.threads,
                    retry_times: request.retry_times,
                    limit_calls_per_min: request.limit_calls_per_min,
                    include_turnover: request.include_turnover,
                })?
            };
            let action = prepared.action.clone();
            let action_label = prepared.action_label.clone();
            emit_data_download_event(
                &app,
                DataDownloadEventPayload {
                    download_id: download_id.clone(),
                    phase: "started".to_string(),
                    action: action.clone(),
                    action_label: action_label.clone(),
                    elapsed_ms: 0,
                    finished: 0,
                    total: 0,
                    current_label: None,
                    message: format!("{action_label} 已启动，正在准备缺失股票补全。"),
                },
            );

            let started_at = Instant::now();
            let result = (|| -> Result<DataDownloadRunResult, String> {
                let progress_app = app.clone();
                let progress_download_id = download_id.clone();
                let progress_action = action.clone();
                let progress_action_label = action_label.clone();
                let progress_started_at = started_at;
                let progress_cb = move |progress: CoreDownloadProgress| {
                    emit_core_download_progress(
                        &progress_app,
                        progress_download_id.as_str(),
                        progress_action.as_str(),
                        progress_action_label.as_str(),
                        progress_started_at.elapsed().as_millis() as u64,
                        progress,
                    );
                };

                let mut run_result =
                    core_run_prepared_missing_stock_repair(&prepared, Some(&progress_cb))?;
                run_result.elapsed_ms = started_at.elapsed().as_millis() as u64;
                Ok(run_result)
            })();

            match &result {
                Ok(run_result) => emit_data_download_event(
                    &app,
                    DataDownloadEventPayload {
                        download_id: download_id.clone(),
                        phase: "completed".to_string(),
                        action: action.clone(),
                        action_label: action_label.clone(),
                        elapsed_ms: run_result.elapsed_ms,
                        finished: run_result.summary.success_count
                            + run_result.summary.failed_count,
                        total: run_result.summary.success_count + run_result.summary.failed_count,
                        current_label: None,
                        message: format!(
                            "{} 已完成，成功 {} 只，失败 {} 只。",
                            action_label,
                            run_result.summary.success_count,
                            run_result.summary.failed_count
                        ),
                    },
                ),
                Err(error) => emit_data_download_event(
                    &app,
                    DataDownloadEventPayload {
                        download_id: download_id.clone(),
                        phase: "failed".to_string(),
                        action: action.clone(),
                        action_label: action_label.clone(),
                        elapsed_ms: started_at.elapsed().as_millis() as u64,
                        finished: 0,
                        total: 0,
                        current_label: None,
                        message: format!("{} 失败: {}", action_label, error),
                    },
                ),
            }

            result
        },
    )
    .await
}

#[tauri::command]
pub async fn run_ths_concept_download(
    app: tauri::AppHandle,
    request: ThsConceptDownloadRequest,
) -> Result<DataDownloadRunResult, String> {
    crate::task_control::run(
        app.clone(),
        request.download_id.clone(),
        request.source_path.clone(),
        request.task_group.clone(),
        move || {
            let download_id = request.download_id.trim().to_string();
            if download_id.is_empty() {
                return Err("download_id 不能为空".to_string());
            }

            let prepared = {
                core_prepare_ths_concept_download_run(CoreThsConceptDownloadRunInput {
                    source_path: request.source_path,
                    retry_enabled: request.retry_enabled,
                    retry_times: request.retry_times,
                    retry_interval_secs: request.retry_interval_secs,
                    concurrent_enabled: request.concurrent_enabled,
                    worker_threads: request.worker_threads,
                })?
            };
            let action = prepared.action.clone();
            let action_label = prepared.action_label.clone();
            emit_data_download_event(
                &app,
                DataDownloadEventPayload {
                    download_id: download_id.clone(),
                    phase: "started".to_string(),
                    action: action.clone(),
                    action_label: action_label.clone(),
                    elapsed_ms: 0,
                    finished: 0,
                    total: 0,
                    current_label: None,
                    message: format!("{action_label} 已启动，正在准备概念数据下载。"),
                },
            );

            let started_at = Instant::now();
            let result = (|| -> Result<DataDownloadRunResult, String> {
                let progress_app = app.clone();
                let progress_download_id = download_id.clone();
                let progress_action = action.clone();
                let progress_action_label = action_label.clone();
                let progress_started_at = started_at;
                let progress_cb = move |progress: CoreDownloadProgress| {
                    emit_core_download_progress(
                        &progress_app,
                        progress_download_id.as_str(),
                        progress_action.as_str(),
                        progress_action_label.as_str(),
                        progress_started_at.elapsed().as_millis() as u64,
                        progress,
                    );
                };

                let mut run_result =
                    core_run_prepared_ths_concept_download(&prepared, Some(&progress_cb))?;
                run_result.elapsed_ms = started_at.elapsed().as_millis() as u64;
                Ok(run_result)
            })();

            match &result {
                Ok(run_result) => emit_data_download_event(
                    &app,
                    DataDownloadEventPayload {
                        download_id: download_id.clone(),
                        phase: "completed".to_string(),
                        action: action.clone(),
                        action_label: action_label.clone(),
                        elapsed_ms: run_result.elapsed_ms,
                        finished: run_result.summary.success_count
                            + run_result.summary.failed_count,
                        total: run_result.summary.success_count + run_result.summary.failed_count,
                        current_label: None,
                        message: format!(
                            "{} 已完成，成功 {} 只，失败 {} 只。",
                            action_label,
                            run_result.summary.success_count,
                            run_result.summary.failed_count
                        ),
                    },
                ),
                Err(error) => emit_data_download_event(
                    &app,
                    DataDownloadEventPayload {
                        download_id: download_id.clone(),
                        phase: "failed".to_string(),
                        action: action.clone(),
                        action_label: action_label.clone(),
                        elapsed_ms: started_at.elapsed().as_millis() as u64,
                        finished: 0,
                        total: 0,
                        current_label: None,
                        message: format!("{} 失败: {}", action_label, error),
                    },
                ),
            }

            result
        },
    )
    .await
}

#[tauri::command]
pub async fn run_concept_performance_repair(
    app: tauri::AppHandle,
    request: ConceptPerformanceRepairRequest,
) -> Result<DataDownloadRunResult, String> {
    crate::task_control::run(
        app.clone(),
        request.download_id.clone(),
        request.source_path.clone(),
        request.task_group.clone(),
        move || {
            let download_id = request.download_id.trim().to_string();
            if download_id.is_empty() {
                return Err("download_id 不能为空".to_string());
            }

            let prepared = {
                core_prepare_concept_performance_repair_run(CoreConceptPerformanceRepairRunInput {
                    source_path: request.source_path,
                })?
            };
            let action = prepared.action.clone();
            let action_label = prepared.action_label.clone();
            emit_data_download_event(
                &app,
                DataDownloadEventPayload {
                    download_id: download_id.clone(),
                    phase: "started".to_string(),
                    action: action.clone(),
                    action_label: action_label.clone(),
                    elapsed_ms: 0,
                    finished: 0,
                    total: 0,
                    current_label: None,
                    message: format!("{action_label} 已启动，正在准备补全概念表现库。"),
                },
            );

            let started_at = Instant::now();
            let result = (|| -> Result<DataDownloadRunResult, String> {
                let progress_app = app.clone();
                let progress_download_id = download_id.clone();
                let progress_action = action.clone();
                let progress_action_label = action_label.clone();
                let progress_started_at = started_at;
                let progress_cb = move |progress: CoreDownloadProgress| {
                    emit_core_download_progress(
                        &progress_app,
                        progress_download_id.as_str(),
                        progress_action.as_str(),
                        progress_action_label.as_str(),
                        progress_started_at.elapsed().as_millis() as u64,
                        progress,
                    );
                };

                let mut run_result =
                    core_run_prepared_concept_performance_repair(&prepared, Some(&progress_cb))?;
                run_result.elapsed_ms = started_at.elapsed().as_millis() as u64;
                Ok(run_result)
            })();

            match &result {
                Ok(run_result) => emit_data_download_event(
                    &app,
                    DataDownloadEventPayload {
                        download_id: download_id.clone(),
                        phase: "completed".to_string(),
                        action: action.clone(),
                        action_label: action_label.clone(),
                        elapsed_ms: run_result.elapsed_ms,
                        finished: run_result.summary.success_count
                            + run_result.summary.failed_count,
                        total: run_result.summary.success_count + run_result.summary.failed_count,
                        current_label: None,
                        message: format!(
                            "{} 已完成，写入 {} 行。",
                            action_label, run_result.summary.saved_rows
                        ),
                    },
                ),
                Err(error) => emit_data_download_event(
                    &app,
                    DataDownloadEventPayload {
                        download_id: download_id.clone(),
                        phase: "failed".to_string(),
                        action: action.clone(),
                        action_label: action_label.clone(),
                        elapsed_ms: started_at.elapsed().as_millis() as u64,
                        finished: 0,
                        total: 0,
                        current_label: None,
                        message: format!("{} 失败: {}", action_label, error),
                    },
                ),
            }

            result
        },
    )
    .await
}

#[tauri::command]
pub async fn check_databases(
    source_path: String,
) -> Result<lianghua_app_data::integrity::DatabaseCheckReport, String> {
    tauri::async_runtime::spawn_blocking(move || {
        let _cloud_guard = lianghua_app_facade::cloud_sync::SOURCE_ACCESS
            .read()
            .unwrap_or_else(|e| e.into_inner());
        lianghua_app_data::integrity::check_databases(&source_path)
    })
    .await
    .map_err(|error| error.to_string())?
}

#[tauri::command]
pub async fn repair_database_issues(
    app: tauri::AppHandle,
    download_id: String,
    task_group: Option<String>,
    request: lianghua_app_data::integrity::DatabaseRepairInput,
) -> Result<DataDownloadRunResult, String> {
    if download_id.trim().is_empty() {
        return Err("download_id 不能为空".to_string());
    }
    crate::task_control::run(
        app.clone(),
        download_id.clone(),
        request.source_path.clone(),
        task_group,
        move || {
            let started = Instant::now();
            let callback = |progress: CoreDownloadProgress| {
                emit_core_download_progress(
                    &app,
                    &download_id,
                    "repair-database",
                    "数据库针对性修复",
                    started.elapsed().as_millis() as u64,
                    progress,
                );
            };
            callback(CoreDownloadProgress {
                phase: "audit_recheck".to_string(),
                finished: 0,
                total: 0,
                current_label: None,
                message: "正在重新检查当前数据库，生成针对性修复计划。".to_string(),
            });
            let result =
                lianghua_app_data::integrity::repair_database_issues(request, Some(&callback));
            match result {
                Ok(mut result) => {
                    result.elapsed_ms = started.elapsed().as_millis() as u64;
                    emit_data_download_event(
                        &app,
                        DataDownloadEventPayload {
                            download_id,
                            phase: "completed".to_string(),
                            action: "repair-database".to_string(),
                            action_label: "数据库针对性修复".to_string(),
                            elapsed_ms: result.elapsed_ms,
                            finished: result.summary.success_count,
                            total: result.summary.success_count,
                            current_label: None,
                            message: "所选修复任务已提交，随后重新检查剩余问题。".to_string(),
                        },
                    );
                    Ok(result)
                }
                Err(error) => {
                    emit_data_download_event(
                        &app,
                        DataDownloadEventPayload {
                            download_id,
                            phase: "failed".to_string(),
                            action: "repair-database".to_string(),
                            action_label: "数据库针对性修复".to_string(),
                            elapsed_ms: started.elapsed().as_millis() as u64,
                            finished: 0,
                            total: 0,
                            current_label: None,
                            message: error.clone(),
                        },
                    );
                    Err(error)
                }
            }
        },
    )
    .await
}
