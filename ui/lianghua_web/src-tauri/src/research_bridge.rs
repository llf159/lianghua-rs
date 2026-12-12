use lianghua_app_strategy::research::{
    ChipResearchRequest, ChipStockTraceRequest, ChipStockTraceResult, CrossDayChainRow,
    CrossDayMatrixRequest, MarketExprStudyRequest, MarketExprStudyResult, MarketResearchRequest,
    OpportunityResearchRequest, ResearchInitMeta, ResearchPreset, ResearchRunResult,
    ResearchSampleKlineData, SampleKlineRequest,
    delete_research_preset as core_delete_research_preset,
    get_research_init_meta as core_get_research_init_meta,
    get_research_sample_kline as core_get_research_sample_kline,
    run_chip_research as core_run_chip_research,
    run_chip_stock_trace as core_run_chip_stock_trace,
    run_cross_day_matrix as core_run_cross_day_matrix,
    run_market_expr_study as core_run_market_expr_study,
    run_market_research as core_run_market_research,
    run_opportunity_research as core_run_opportunity_research,
    save_research_preset as core_save_research_preset,
};

#[tauri::command]
pub async fn get_research_init_meta(source_path: String) -> Result<ResearchInitMeta, String> {
    tauri::async_runtime::spawn_blocking(move || core_get_research_init_meta(&source_path))
        .await
        .map_err(|e| format!("初始化研究元数据任务失败: {e}"))?
}

#[tauri::command]
pub async fn run_opportunity_research(
    request: OpportunityResearchRequest,
) -> Result<ResearchRunResult, String> {
    tauri::async_runtime::spawn_blocking(move || core_run_opportunity_research(request))
        .await
        .map_err(|e| format!("运行机会研究任务失败: {e}"))?
}

#[tauri::command]
pub async fn run_chip_research(request: ChipResearchRequest) -> Result<ResearchRunResult, String> {
    tauri::async_runtime::spawn_blocking(move || core_run_chip_research(request))
        .await
        .map_err(|e| format!("运行筹码研究任务失败: {e}"))?
}

#[tauri::command]
pub async fn run_chip_stock_trace(
    request: ChipStockTraceRequest,
) -> Result<ChipStockTraceResult, String> {
    tauri::async_runtime::spawn_blocking(move || core_run_chip_stock_trace(request))
        .await
        .map_err(|e| format!("运行单股筹码追踪任务失败: {e}"))?
}

#[tauri::command]
pub async fn run_market_expr_study(
    request: MarketExprStudyRequest,
) -> Result<MarketExprStudyResult, String> {
    tauri::async_runtime::spawn_blocking(move || core_run_market_expr_study(request))
        .await
        .map_err(|e| format!("运行市场表达式研究任务失败: {e}"))?
}

#[tauri::command]
pub async fn run_market_research(
    request: MarketResearchRequest,
) -> Result<ResearchRunResult, String> {
    tauri::async_runtime::spawn_blocking(move || core_run_market_research(request))
        .await
        .map_err(|e| format!("运行市场研究任务失败: {e}"))?
}

#[tauri::command]
pub async fn run_cross_day_matrix(
    request: CrossDayMatrixRequest,
) -> Result<Vec<CrossDayChainRow>, String> {
    tauri::async_runtime::spawn_blocking(move || core_run_cross_day_matrix(request))
        .await
        .map_err(|e| format!("运行跨日联动扫描任务失败: {e}"))?
}

#[tauri::command]
pub async fn get_research_sample_kline(
    request: SampleKlineRequest,
) -> Result<ResearchSampleKlineData, String> {
    tauri::async_runtime::spawn_blocking(move || core_get_research_sample_kline(request))
        .await
        .map_err(|e| format!("读取研究样本K线任务失败: {e}"))?
}

#[tauri::command]
pub async fn save_research_preset(
    source_path: String,
    preset: ResearchPreset,
) -> Result<Vec<ResearchPreset>, String> {
    tauri::async_runtime::spawn_blocking(move || core_save_research_preset(&source_path, preset))
        .await
        .map_err(|e| format!("保存研究方案任务失败: {e}"))?
}

#[tauri::command]
pub async fn delete_research_preset(
    source_path: String,
    preset_id: String,
) -> Result<Vec<ResearchPreset>, String> {
    tauri::async_runtime::spawn_blocking(move || {
        core_delete_research_preset(&source_path, &preset_id)
    })
    .await
    .map_err(|e| format!("删除研究方案任务失败: {e}"))?
}
