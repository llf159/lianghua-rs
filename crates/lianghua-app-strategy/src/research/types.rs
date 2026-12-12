use std::collections::BTreeMap;

use lianghua_data::data::cyq_chen::ChipChangeStrategy;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ResearchPeriod {
    pub id: String,
    pub name: String,
    pub start_date: String,
    pub end_date: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ResearchObjectiveConfig {
    /// Forward return horizon in trading days (default 10)
    #[serde(default = "default_horizon")]
    pub horizon: usize,
    /// Big loss threshold in percent (default -8.0)
    #[serde(default = "default_big_loss_pct")]
    pub big_loss_pct: f64,
    /// Surge observation window in trading days (default 10)
    #[serde(default = "default_surge_window")]
    pub surge_window: usize,
    /// Surge threshold in percent across 4 consecutive closes (default 15.0)
    #[serde(default = "default_surge_pct")]
    pub surge_pct: f64,
    /// Require continuous push on non-main boards (max single leg <= 60% of positive legs, >=2 positive legs)
    #[serde(default = "default_true")]
    pub continuous_push: bool,
    /// Benchmark mode: "all" (same-day pool mean), "board_mv", "abs"
    #[serde(default = "default_benchmark")]
    pub benchmark: String,
    /// Residual deduction weights [index, concept, industry] (default [-0.12, 0.70, 0.41])
    #[serde(default = "default_res_coefs")]
    pub res_coefs: [f64; 3],
}

fn default_horizon() -> usize {
    10
}
fn default_big_loss_pct() -> f64 {
    -8.0
}
fn default_surge_window() -> usize {
    10
}
fn default_surge_pct() -> f64 {
    15.0
}
fn default_true() -> bool {
    true
}
fn default_benchmark() -> String {
    "all".to_string()
}
fn default_res_coefs() -> [f64; 3] {
    [-0.12, 0.70, 0.41]
}

impl Default for ResearchObjectiveConfig {
    fn default() -> Self {
        Self {
            horizon: default_horizon(),
            big_loss_pct: default_big_loss_pct(),
            surge_window: default_surge_window(),
            surge_pct: default_surge_pct(),
            continuous_push: true,
            benchmark: default_benchmark(),
            res_coefs: default_res_coefs(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ResearchViewConfig {
    /// X axis key for 1D response (e.g. "CYQ_Q", "CYQ_G", "CYQ_U", "progress", "MKT_ALL_DD20", ...)
    #[serde(default = "default_axis_1d_x")]
    pub axis_1d_x: String,
    /// Y metric for 1D response: "res" | "surge" | "loss"
    #[serde(default = "default_axis_1d_y")]
    pub axis_1d_y: String,
    /// Number of bins for 1D response (default 6)
    #[serde(default = "default_bins_1d")]
    pub bins_1d: usize,
    /// 2D heatmap X axis key
    #[serde(default = "default_axis_2d_x")]
    pub axis_2d_x: String,
    /// 2D heatmap Y axis key
    #[serde(default = "default_axis_2d_y")]
    pub axis_2d_y: String,
    /// Optional heatmap cell filter key ("r:c") for drilldown
    #[serde(default)]
    pub drill_cell: Option<String>,
}

fn default_axis_1d_x() -> String {
    "CYQ_Q".to_string()
}
fn default_axis_1d_y() -> String {
    "res".to_string()
}
fn default_bins_1d() -> usize {
    6
}
fn default_axis_2d_x() -> String {
    "CYQ_G".to_string()
}
fn default_axis_2d_y() -> String {
    "CYQ_Q".to_string()
}

impl Default for ResearchViewConfig {
    fn default() -> Self {
        Self {
            axis_1d_x: default_axis_1d_x(),
            axis_1d_y: default_axis_1d_y(),
            bins_1d: default_bins_1d(),
            axis_2d_x: default_axis_2d_x(),
            axis_2d_y: default_axis_2d_y(),
            drill_cell: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ResearchPreset {
    pub id: String,
    pub name: String,
    pub domain: String,
    pub objective: ResearchObjectiveConfig,
    pub periods: Vec<ResearchPeriod>,
    pub view: ResearchViewConfig,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ResearchRuleSummary {
    pub id: String,
    pub name: String,
    pub enabled: bool,
    pub tags: Vec<String>,
    pub explain: String,
    pub when: String,
    pub fields: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ResearchInitMeta {
    pub rules: Vec<ResearchRuleSummary>,
    pub chip_strategies: Vec<ChipChangeStrategy>,
    pub market_indicators: Vec<String>,
    pub presets: Vec<ResearchPreset>,
    pub default_periods: Vec<ResearchPeriod>,
    pub stock_date_min: Option<String>,
    pub stock_date_max: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OpportunityResearchRequest {
    pub source_path: String,
    /// "fast" (128 stocks), "std" (512 stocks), "full" (all stocks, DB-backed if stored)
    #[serde(default = "default_tier")]
    pub sample_tier: String,
    /// "stored" (read strategy_triggers for rule_id) or "draft" (live evaluate when + fields)
    #[serde(default = "default_eval_mode")]
    pub eval_mode: String,
    pub rule_id: Option<String>,
    pub rule_name: Option<String>,
    pub when_expr: String,
    #[serde(default)]
    pub fields: BTreeMap<String, String>,
    #[serde(default)]
    pub first_only: bool,
    /// Optional predecessor rule_id (stored in strategy_triggers) within 1..=pre_window_days
    #[serde(default)]
    pub pre_rule_id: Option<String>,
    #[serde(default = "default_pre_window")]
    pub pre_window_days: usize,
    /// Optional hold constraint: min(close between A+1..=B) >= hold_ratio * low(A)
    #[serde(default)]
    pub hold_ratio: Option<f64>,
    /// Optional baseline run keys ("ts_code|trade_date") to compute swap-in / swap-out
    #[serde(default)]
    pub baseline_keys: Option<Vec<String>>,
    #[serde(default)]
    pub objective: ResearchObjectiveConfig,
    #[serde(default)]
    pub periods: Vec<ResearchPeriod>,
    #[serde(default)]
    pub view: ResearchViewConfig,
}

fn default_tier() -> String {
    "fast".to_string()
}
fn default_eval_mode() -> String {
    "draft".to_string()
}
fn default_pre_window() -> usize {
    10
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChipResearchRequest {
    pub source_path: String,
    /// "fast" (64 stocks), "std" (128 stocks), "stored" (read cyq_chen_snapshot on 512 stocks)
    #[serde(default = "default_tier")]
    pub sample_tier: String,
    #[serde(default)]
    pub strategies: Vec<ChipChangeStrategy>,
    #[serde(default = "default_bucket_pct")]
    pub bucket_pct: f64,
    #[serde(default = "default_warmup_days")]
    pub warmup_days: usize,
    /// Optional focus stock for Q/CYQ_MAC trace comparison
    #[serde(default)]
    pub focus_ts_code: Option<String>,
    #[serde(default)]
    pub objective: ResearchObjectiveConfig,
    #[serde(default)]
    pub periods: Vec<ResearchPeriod>,
    #[serde(default)]
    pub view: ResearchViewConfig,
}

fn default_bucket_pct() -> f64 {
    1.0
}
fn default_warmup_days() -> usize {
    180
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MarketResearchRequest {
    pub source_path: String,
    #[serde(default = "default_tier")]
    pub sample_tier: String,
    /// Boolean market expression over MKT_* indicators
    pub market_expr: String,
    /// Primary market indicator series to return for timeline plotting
    #[serde(default = "default_mkt_axis")]
    pub plot_indicator: String,
    #[serde(default)]
    pub objective: ResearchObjectiveConfig,
    #[serde(default)]
    pub periods: Vec<ResearchPeriod>,
    #[serde(default)]
    pub view: ResearchViewConfig,
}

fn default_mkt_axis() -> String {
    "MKT_ALL_RET20".to_string()
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CrossDayMatrixRequest {
    pub source_path: String,
    /// Window in trading days: 0 = same day, 5 = 1..5, 10 = 1..10, 15 = 1..15
    #[serde(default = "default_pre_window")]
    pub window_days: usize,
    /// Optional hold constraint ratio (e.g. 0.97)
    #[serde(default)]
    pub hold_ratio: Option<f64>,
    #[serde(default)]
    pub objective: ResearchObjectiveConfig,
    #[serde(default)]
    pub periods: Vec<ResearchPeriod>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SampleKlineRequest {
    pub source_path: String,
    pub ts_code: String,
    pub trigger_date: String,
    #[serde(default = "default_pre_bars")]
    pub pre_bars: usize,
    #[serde(default = "default_post_bars")]
    pub post_bars: usize,
}

fn default_pre_bars() -> usize {
    50
}
fn default_post_bars() -> usize {
    15
}

// ====== Response Types ======

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SplitMetricRow {
    pub label: String,
    pub count: usize,
    pub mean_ret: Option<f64>,
    pub surge_pp: Option<f64>,
    pub big_loss_rate: Option<f64>,
    pub quarter_pos: usize,
    pub quarter_total: usize,
    pub q4_minus_q1: Option<f64>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Response1DSeries {
    pub period_name: String,
    pub values: Vec<Option<f64>>,
    pub counts: Vec<usize>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Response1DResult {
    pub x_key: String,
    pub y_key: String,
    pub bin_labels: Vec<String>,
    pub series: Vec<Response1DSeries>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Heatmap2DCell {
    pub row_idx: usize,
    pub col_idx: usize,
    pub cell_key: String,
    pub count: usize,
    pub min_period_ret: Option<f64>,
    pub mean_ret: Option<f64>,
    pub surge_pp: Option<f64>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Heatmap2DResult {
    pub x_key: String,
    pub y_key: String,
    pub row_labels: Vec<String>,
    pub col_labels: Vec<String>,
    pub cells: Vec<Heatmap2DCell>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct FactorScanRow {
    pub factor_key: String,
    pub factor_label: String,
    pub period_q4_minus_q1: Vec<Option<f64>>,
    pub same_sign_all_periods: bool,
    pub direction: String,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ChipZoneRow {
    pub name: String,
    pub rule_desc: String,
    pub count: usize,
    pub period_res: Vec<Option<f64>>,
    pub period_surge: Vec<Option<f64>>,
    pub quarter_pos: usize,
    pub quarter_total: usize,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MarketLinkageRow {
    pub label: String,
    pub count: usize,
    pub period_res: Vec<Option<f64>>,
    pub period_surge: Vec<Option<f64>>,
    pub big_loss_rate: Option<f64>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MarketTimelinePoint {
    pub trade_date: String,
    pub value: Option<f64>,
    pub matched: bool,
    pub fwd_ret: Option<f64>,
    pub bench_open: Option<f64>,
    pub bench_high: Option<f64>,
    pub bench_low: Option<f64>,
    pub bench_close: Option<f64>,
    pub all_eq_nav: Option<f64>,
    pub small_nav: Option<f64>,
    pub large_nav: Option<f64>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ResearchSampleRow {
    pub key: String,
    pub ts_code: String,
    pub name: String,
    pub trade_date: String,
    pub board: String,
    pub pool_tag: String, // "swap_in" | "swap_out" | "common" | "drill"
    pub fwd_ret: Option<f64>,
    pub surge_hit: Option<bool>,
    pub cyq_q: Option<f64>,
    pub cyq_g: Option<f64>,
    pub cyq_u: Option<f64>,
    pub progress: Option<f64>,
    pub recent_rules: Vec<String>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CrossDayChainRow {
    pub pre_rule_id: String,
    pub pre_rule_name: String,
    pub target_rule_id: String,
    pub target_rule_name: String,
    pub count: usize,
    pub period_res: Vec<Option<f64>>,
    pub period_surge: Vec<Option<f64>>,
    pub mean_res: Option<f64>,
    pub base_b_res: Option<f64>,
    pub lift_vs_max: Option<f64>,
    pub big_loss_rate: Option<f64>,
    pub is_true_gain: bool,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RuleOverlapRow {
    pub rule_id: String,
    pub rule_name: String,
    pub same_day_overlap_pct: f64,
    pub window3_cover_pct: f64,
    pub overlap_count: usize,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ResearchRunResult {
    pub domain: String,
    pub elapsed_ms: u64,
    pub stock_pool_size: usize,
    pub total_hits: usize,
    pub avg_daily_hits: f64,
    pub swap_in_count: usize,
    pub swap_out_count: usize,
    pub overall_mean_ret: Option<f64>,
    pub overall_surge_pp: Option<f64>,
    pub overall_big_loss_rate: Option<f64>,
    pub quarter_pos: usize,
    pub quarter_total: usize,
    pub q_med: Option<f64>,
    pub period_rows: Vec<SplitMetricRow>,
    pub board_rows: Vec<SplitMetricRow>,
    pub mv_rows: Vec<SplitMetricRow>,
    pub response_1d: Response1DResult,
    pub heatmap_2d: Heatmap2DResult,
    pub factor_scan: Vec<FactorScanRow>,
    pub overlap_rows: Vec<RuleOverlapRow>,
    pub chip_zones: Vec<ChipZoneRow>,
    pub market_linkage: Vec<MarketLinkageRow>,
    pub market_timeline: Vec<MarketTimelinePoint>,
    pub samples: Vec<ResearchSampleRow>,
    /// Compact trigger keys ("ts_code|trade_date") capped for client-side baseline Diff
    pub hit_keys: Vec<String>,
    pub warnings: Vec<String>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SampleKlineBar {
    pub trade_date: String,
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
    pub vol: f64,
    pub cyq_mac: Option<f64>,
    pub cyq_q: Option<f64>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ResearchSampleKlineData {
    pub ts_code: String,
    pub name: String,
    pub trigger_date: String,
    pub trigger_index: Option<usize>,
    pub bars: Vec<SampleKlineBar>,
    pub cyq_q: Option<f64>,
    pub cyq_g: Option<f64>,
    pub cyq_u: Option<f64>,
    pub market_snapshot: BTreeMap<String, f64>,
    pub recent_rules: Vec<String>,
}

// ====== Independent Chip From-0 Stock Trace ======

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChipStockTraceRequest {
    pub source_path: String,
    pub ts_code: String,
    #[serde(default)]
    pub start_date: Option<String>,
    #[serde(default)]
    pub end_date: Option<String>,
    #[serde(default = "default_bucket_pct")]
    pub bucket_pct: f64,
    #[serde(default = "default_warmup_days")]
    pub warmup_days: usize,
    pub strategies: Vec<ChipChangeStrategy>,
    /// Optional baseline strategies for side-by-side Q / CYQ_MAC overlay
    #[serde(default)]
    pub baseline_strategies: Option<Vec<ChipChangeStrategy>>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ChipTraceDayRow {
    pub trade_date: String,
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
    pub vol: f64,
    pub cyq_q: Option<f64>,
    pub cyq_g: Option<f64>,
    pub cyq_u: Option<f64>,
    pub cyq_mac: Option<f64>,
    pub base_q: Option<f64>,
    pub base_mac: Option<f64>,
    pub main_net_buy: Option<f64>,
    pub triggered_rules: Vec<String>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ChipStockTraceResult {
    pub ts_code: String,
    pub name: String,
    pub elapsed_ms: u64,
    pub rows: Vec<ChipTraceDayRow>,
    pub rule_hit_counts: BTreeMap<String, usize>,
}

// ====== Independent Market From-0 Expression Study ======

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MarketExprStudyRequest {
    pub source_path: String,
    /// Numerical or boolean expression over MKT_* indicators (supports REF, MA, STD, etc.)
    pub expr: String,
    /// Optional slice condition expression to highlight & compare matched vs unmatched days
    #[serde(default)]
    pub condition_expr: Option<String>,
    /// Benchmark index code ("000001.SH", "399300.SZ", "000852.SH", "399006.SZ", "ALL_EQ", etc.)
    #[serde(default = "default_bench_code")]
    pub benchmark_code: String,
    /// Optional timeline start date (YYYYMMDD)
    #[serde(default)]
    pub start_date: Option<String>,
    /// Optional timeline end date (YYYYMMDD)
    #[serde(default)]
    pub end_date: Option<String>,
    /// Number of quantile bins for continuous 1D forward market response (default 6)
    #[serde(default = "default_bins_1d")]
    pub bins: usize,
    #[serde(default)]
    pub periods: Vec<ResearchPeriod>,
}

fn default_bench_code() -> String {
    "000001.SH".to_string()
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MarketDistSummary {
    pub total_days: usize,
    pub valid_days: usize,
    pub matched_days: usize,
    pub mean: Option<f64>,
    pub std: Option<f64>,
    pub min: Option<f64>,
    pub p10: Option<f64>,
    pub p25: Option<f64>,
    pub p50: Option<f64>,
    pub p75: Option<f64>,
    pub p90: Option<f64>,
    pub max: Option<f64>,
    pub autocorr_1: Option<f64>,
    pub autocorr_5: Option<f64>,
    pub autocorr_10: Option<f64>,
    pub autocorr_20: Option<f64>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MarketBinRow {
    pub bin_label: String,
    pub days: usize,
    pub fwd5_ret: Option<f64>,
    pub fwd10_ret: Option<f64>,
    pub fwd15_ret: Option<f64>,
    pub fwd10_surge: Option<f64>,
    pub period_fwd10: Vec<Option<f64>>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MarketProfileStatRow {
    pub axis: String,
    pub metric_key: String,
    pub label: String,
    pub unit: String,
    pub matched_mean: Option<f64>,
    pub matched_median: Option<f64>,
    pub all_mean: Option<f64>,
    pub all_median: Option<f64>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MarketReturnDistRow {
    pub horizon_label: String,
    pub matched_mean: Option<f64>,
    pub matched_median: Option<f64>,
    pub matched_win_rate: Option<f64>,
    pub matched_p10: Option<f64>,
    pub matched_p90: Option<f64>,
    pub all_mean: Option<f64>,
    pub all_win_rate: Option<f64>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MarketDateSampleRow {
    pub trade_date: String,
    pub expr_val: Option<f64>,
    pub matched: bool,
    pub ret10: Option<f64>,
    pub up_share10: Option<f64>,
    pub small_minus_large10: Option<f64>,
    pub dd20: Option<f64>,
    pub amt_rel10: Option<f64>,
    pub fwd5_ret: Option<f64>,
    pub fwd10_ret: Option<f64>,
    pub fwd15_ret: Option<f64>,
    pub fwd10_surge: Option<f64>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MarketExprStudyResult {
    pub elapsed_ms: u64,
    pub summary: MarketDistSummary,
    pub market_profile: Vec<MarketProfileStatRow>,
    pub return_stats: Vec<MarketReturnDistRow>,
    pub bins: Vec<MarketBinRow>,
    pub condition_summary: Option<MarketBinRow>,
    pub timeline: Vec<MarketTimelinePoint>,
    pub top_dates: Vec<MarketDateSampleRow>,
    pub bottom_dates: Vec<MarketDateSampleRow>,
    pub recent_matched_dates: Vec<MarketDateSampleRow>,
}
