mod company;
pub use company::{DetailCompanyDataset, get_stock_detail_company};

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::atomic::{AtomicUsize, Ordering},
    time::Duration,
};

use duckdb::{AccessMode, Config, Connection, params};
use serde::Serialize;

use crate::{
    crawler::{
        fetch_tencent_daily_kline,
        intraday::{
            TencentIntradayData, fetch_tencent_intraday_text, normalize_eastmoney_intraday_text,
            parse_tencent_intraday_text,
        },
        volume_ratio::{
            IntradayVolumeSource, fetch_intraday_json_from_source, parse_intraday_from_source,
            parse_tencent_volume_ratio, parse_volume_ratio_from_source,
        },
    },
    data::tools::{SimilarityRankFieldInjector, inject_stock_extra_fields, load_st_list},
    data::{RowData, ScoreConfig},
    data::{
        cyq_chen_db_path, cyq_db_path, result_db_path, source_db_path, stock_list_path,
        ths_concepts_path,
    },
    download::ind_calc::{cache_ind_build, calc_inds_with_cache},
    utils::utils::board_category,
};
use lianghua_app_chart::indicator::{
    ChartMarkerKind, ChartMarkerLineStyle, ChartMarkerPosition, ChartMarkerShape, ChartPanelKind,
    ChartPanelRole, ChartSeriesKind, ChartTooltipFormat, CompiledChartIndicatorConfig,
    execute_chart_indicator_config, load_compiled_chart_indicator_config,
};
use lianghua_app_market::realtime::{
    RealtimeFetchMeta, fetch_realtime_quote_map_with_provider, normalize_quote_trade_date,
};
use lianghua_app_market::volume_ratio::load_volume_ratio_averages;
use lianghua_app_shared::{canonical_ts_code, resolve_trade_date};

const DEFAULT_ADJ_TYPE: &str = "qfq";
const INDEX_ADJ_TYPE: &str = "ind";

#[derive(Debug, Serialize)]
pub struct DetailOverview {
    pub ts_code: String,
    pub name: Option<String>,
    pub board: Option<String>,
    pub area: Option<String>,
    pub industry: Option<String>,
    pub trade_date: Option<String>,
    pub total_score: Option<f64>,
    pub rank: Option<i64>,
    pub total: Option<i64>,
    pub total_mv_yi: Option<f64>,
    pub circ_mv_yi: Option<f64>,
    pub most_related_concept: Option<String>,
    pub concept: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct DetailPrevRankRow {
    pub trade_date: String,
    pub rank: Option<i64>,
    pub total: Option<i64>,
}

#[derive(Debug, Serialize)]
pub struct DetailPrevOpportunityItem {
    pub rule_id: String,
    pub rule_name: String,
    pub streak: i32,
    pub tags: Vec<String>,
    pub fields: BTreeMap<String, serde_json::Value>,
}

#[derive(Debug, Serialize)]
pub struct DetailPrevOpportunityDay {
    pub trade_date: String,
    pub gap_trading_days: Option<i64>,
    pub items: Vec<DetailPrevOpportunityItem>,
}

#[derive(Debug, Serialize)]
pub struct StockDetailPrevOpportunitiesData {
    pub resolved_trade_date: Option<String>,
    pub resolved_ts_code: Option<String>,
    pub days: Vec<DetailPrevOpportunityDay>,
}

#[derive(Debug, Serialize)]
pub struct DetailKlineRow {
    pub trade_date: String,
    pub open: Option<f64>,
    pub high: Option<f64>,
    pub low: Option<f64>,
    pub close: Option<f64>,
    pub vol: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub virtual_vol: Option<f64>,
    pub amount: Option<f64>,
    pub tor: Option<f64>,
    pub is_realtime: Option<bool>,
    pub realtime_color_hint: Option<String>,
    #[serde(flatten)]
    pub indicators: HashMap<String, serde_json::Value>,
    #[serde(skip)]
    runtime_values: HashMap<String, Option<f64>>,
}

#[derive(Debug, Serialize)]
pub struct DetailKlinePanel {
    pub key: String,
    pub label: String,
    pub role: Option<String>,
    pub kind: Option<String>,
    pub series: Option<Vec<DetailKlineSeries>>,
    pub markers: Option<Vec<DetailKlineMarker>>,
    pub tooltips: Option<Vec<DetailKlineTooltip>>,
}

#[derive(Debug, Serialize)]
pub struct DetailKlineSeries {
    pub key: String,
    pub label: Option<String>,
    pub kind: String,
    pub color: Option<String>,
    pub color_when: Option<Vec<DetailKlineColorRule>>,
    pub line_width: Option<f64>,
    pub opacity: Option<f64>,
    pub base_value: Option<f64>,
}

#[derive(Debug, Serialize)]
pub struct DetailKlineMarker {
    pub key: String,
    pub label: Option<String>,
    pub when_key: String,
    pub y_key: Option<String>,
    pub kind: Option<String>,
    pub position: Option<String>,
    pub shape: Option<String>,
    pub color: Option<String>,
    pub text: Option<String>,
    pub line_style: Option<String>,
    pub line_width: Option<f64>,
    pub opacity: Option<f64>,
}

#[derive(Debug, Serialize)]
pub struct DetailKlineTooltip {
    pub key: String,
    pub label: Option<String>,
    pub value_key: String,
    pub format: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct DetailKlineColorRule {
    pub when_key: String,
    pub color: String,
}

#[derive(Debug, Serialize)]
pub struct DetailKlinePayload {
    pub items: Option<Vec<DetailKlineRow>>,
    pub panels: Option<Vec<DetailKlinePanel>>,
    pub default_window: Option<u32>,
    pub chart_height: Option<u32>,
    pub watermark_name: Option<String>,
    pub watermark_code: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct DetailStrategyTriggerRow {
    pub rule_name: String,
    pub scene_name: Option<String>,
    pub rule_score: Option<f64>,
    pub is_triggered: Option<bool>,
    pub hit_date: Option<String>,
    pub lag: Option<i64>,
    pub explain: Option<String>,
    pub when: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct DetailStrategyPayload {
    pub triggered: Option<Vec<DetailStrategyTriggerRow>>,
    pub untriggered: Option<Vec<DetailStrategyTriggerRow>>,
}

#[derive(Debug, Serialize)]
pub struct DetailSceneTriggerRow {
    pub scene_name: String,
    pub direction: Option<String>,
    pub stage: Option<String>,
    pub stage_score: Option<f64>,
    pub risk_score: Option<f64>,
    pub confirm_strength: Option<f64>,
    pub risk_intensity: Option<f64>,
    pub scene_rank: Option<i64>,
    pub hit_date: Option<String>,
    pub lag: Option<i64>,
    pub observe_threshold: Option<f64>,
    pub trigger_threshold: Option<f64>,
    pub confirm_threshold: Option<f64>,
    pub fail_threshold: Option<f64>,
}

#[derive(Debug, Serialize)]
pub struct DetailScenePayload {
    pub triggered: Option<Vec<DetailSceneTriggerRow>>,
    pub untriggered: Option<Vec<DetailSceneTriggerRow>>,
}

#[derive(Debug, Serialize)]
pub struct StockDetailPageData {
    pub resolved_trade_date: Option<String>,
    pub resolved_ts_code: Option<String>,
    pub overview: Option<DetailOverview>,
    pub prev_ranks: Option<Vec<DetailPrevRankRow>>,
    pub kline: Option<DetailKlinePayload>,
    pub strategy_triggers: Option<DetailStrategyPayload>,
    pub strategy_scenes: Option<DetailScenePayload>,
}

#[derive(Debug, Serialize)]
pub struct StockDetailStrategySnapshotData {
    pub resolved_trade_date: Option<String>,
    pub resolved_ts_code: Option<String>,
    pub strategy_triggers: Option<DetailStrategyPayload>,
    pub strategy_scenes: Option<DetailScenePayload>,
}

#[derive(Debug, Serialize)]
pub struct StockDetailPrevRanksData {
    pub resolved_trade_date: Option<String>,
    pub resolved_ts_code: Option<String>,
    pub prev_ranks: Option<Vec<DetailPrevRankRow>>,
}

#[derive(Debug, Serialize)]
pub struct StockDetailOverviewData {
    pub resolved_trade_date: String,
    pub resolved_ts_code: String,
    pub overview: DetailOverview,
}

#[derive(Debug, Serialize)]
pub struct StockDetailKlineIndicatorsData {
    pub resolved_ts_code: String,
    pub kline: DetailKlinePayload,
}

#[derive(Debug, Serialize)]
pub struct IndexDetailKlineData {
    pub resolved_ts_code: String,
    pub resolved_trade_date: String,
    pub kline: DetailKlinePayload,
    pub indicators_notice: Option<String>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct StockDetailRealtimeData {
    pub ts_code: String,
    pub refreshed_at: Option<String>,
    pub quote_trade_date: Option<String>,
    pub quote_time: Option<String>,
    pub has_database_trade_date: bool,
    pub kline: DetailKlinePayload,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct StockDetailIntradaySnapshotData {
    pub intraday: TencentIntradayData,
    pub realtime: Option<StockDetailRealtimeData>,
    pub realtime_error: Option<String>,
}

#[derive(Debug, Serialize, Clone)]
pub struct DetailCyqBin {
    pub price: f64,
    pub price_low: f64,
    pub price_high: f64,
    pub chip: f64,
    pub chip_pct: f64,
    pub main_chip: Option<f64>,
    pub main_chip_pct: Option<f64>,
    pub retail_chip: Option<f64>,
    pub retail_chip_pct: Option<f64>,
    pub total_chip: Option<f64>,
    pub total_chip_pct: Option<f64>,
}

#[derive(Debug, Serialize, Clone)]
pub struct DetailCyqSnapshot {
    pub trade_date: String,
    pub close: f64,
    pub min_price: Option<f64>,
    pub max_price: Option<f64>,
    pub main_total: Option<f64>,
    pub retail_total: Option<f64>,
    pub total_chips: Option<f64>,
    pub total_profit_ratio: Option<f64>,
    pub total_trapped_ratio: Option<f64>,
    pub main_profit_ratio: Option<f64>,
    pub main_trapped_ratio: Option<f64>,
    pub main_avg_cost: Option<f64>,
    pub main_known_total: Option<f64>,
    pub main_cost_gap: Option<f64>,
    pub upper_cost_burden: Option<f64>,
    pub chip_peak_price: Option<f64>,
    pub percent_70_price_low: Option<f64>,
    pub percent_70_price_high: Option<f64>,
    pub percent_70_concentration: Option<f64>,
    pub percent_90_price_low: Option<f64>,
    pub percent_90_price_high: Option<f64>,
    pub percent_90_concentration: Option<f64>,
    pub bins: Vec<DetailCyqBin>,
}

#[derive(Debug, Serialize, Clone)]
pub struct DetailCyqCostPoint {
    pub trade_date: String,
    pub main_avg_cost: Option<f64>,
    pub main_known_total: Option<f64>,
}

#[derive(Debug, Serialize, Clone)]
pub struct StockDetailCyqData {
    pub resolved_ts_code: String,
    pub model: String,
    pub factor: Option<u32>,
    pub snapshots: Vec<DetailCyqSnapshot>,
    pub cost_series: Vec<DetailCyqCostPoint>,
    pub has_earlier_snapshots: bool,
    pub has_later_snapshots: bool,
}

#[derive(Debug, Default)]
struct DetailSourceMeta {
    name: Option<String>,
    area: Option<String>,
    industry: Option<String>,
    total_mv_yi: Option<f64>,
    circ_mv_yi: Option<f64>,
    concept: Option<String>,
    most_related_concept: Option<String>,
}

impl DetailSourceMeta {
    fn load(source_path: &str, ts_code: &str) -> Self {
        let mut meta = Self::default();

        if let Ok(mut reader) = csv::ReaderBuilder::new()
            .has_headers(true)
            .from_path(stock_list_path(source_path))
        {
            for row in reader.records().flatten() {
                if row.get(0).map(str::trim) != Some(ts_code) {
                    continue;
                }
                meta.name = detail_csv_text(&row, 2);
                meta.area = detail_csv_text(&row, 3);
                meta.industry = detail_csv_text(&row, 4);
                meta.total_mv_yi = detail_csv_number(&row, 9).map(|value| value / 1e4);
                meta.circ_mv_yi = detail_csv_number(&row, 10).map(|value| value / 1e4);
                break;
            }
        }

        if let Ok(mut reader) = csv::ReaderBuilder::new()
            .has_headers(true)
            .from_path(ths_concepts_path(source_path))
        {
            let (ts_code_index, concept_index, related_index) = reader
                .headers()
                .map(|headers| {
                    let find = |name: &str| {
                        headers
                            .iter()
                            .position(|header| header.trim().eq_ignore_ascii_case(name))
                    };
                    (
                        find("ts_code").unwrap_or(0),
                        find("concept").or(Some(2)),
                        find("most_related_concept"),
                    )
                })
                .unwrap_or((0, Some(2), None));
            for row in reader.records().flatten() {
                if row.get(ts_code_index).map(str::trim) != Some(ts_code) {
                    continue;
                }
                meta.concept = concept_index.and_then(|index| detail_csv_text(&row, index));
                meta.most_related_concept =
                    related_index.and_then(|index| detail_csv_text(&row, index));
                break;
            }
        }

        meta
    }
}

fn detail_csv_text(row: &csv::StringRecord, index: usize) -> Option<String> {
    row.get(index)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
}

fn detail_csv_number(row: &csv::StringRecord, index: usize) -> Option<f64> {
    row.get(index)?.trim().parse::<f64>().ok()
}

use lianghua_app_shared::{open_result_conn, open_source_conn};

fn cyq_table_exists(conn: &Connection, table_name: &str) -> Result<bool, String> {
    let count = conn
        .query_row(
            "SELECT COUNT(*) FROM information_schema.tables WHERE table_name = ?",
            [table_name],
            |row| row.get::<_, i64>(0),
        )
        .map_err(|e| format!("检查筹码表结构失败: {e}"))?;
    Ok(count > 0)
}

fn split_ts_code(ts_code: &str) -> String {
    ts_code.split('.').next().unwrap_or(ts_code).to_string()
}

fn query_latest_kline_trade_date(
    source_conn: &Connection,
    ts_code: &str,
) -> Result<String, String> {
    let mut stmt = source_conn
        .prepare(
            r#"
            SELECT MAX(trade_date)
            FROM stock_data
            WHERE ts_code = ? AND adj_type = ?
            "#,
        )
        .map_err(|e| format!("预编译最新K线日期失败: {e}"))?;
    let mut rows = stmt
        .query(params![ts_code, DEFAULT_ADJ_TYPE])
        .map_err(|e| format!("查询最新K线日期失败: {e}"))?;

    if let Some(row) = rows
        .next()
        .map_err(|e| format!("读取最新K线日期失败: {e}"))?
    {
        let trade_date: Option<String> = row
            .get(0)
            .map_err(|e| format!("读取最新K线日期字段失败: {e}"))?;
        if let Some(value) = trade_date {
            if !value.trim().is_empty() {
                return Ok(value);
            }
        }
    }

    Err(format!("{ts_code} 没有可用K线日期"))
}

fn build_basic_detail_overview(
    source_meta: &DetailSourceMeta,
    effective_trade_date: &str,
    ts_code: &str,
) -> DetailOverview {
    DetailOverview {
        ts_code: ts_code.to_string(),
        name: source_meta.name.clone(),
        board: Some(board_category(ts_code, source_meta.name.as_deref()).to_string()),
        area: source_meta.area.clone(),
        industry: source_meta.industry.clone(),
        trade_date: Some(effective_trade_date.to_string()),
        total_score: None,
        rank: None,
        total: None,
        total_mv_yi: source_meta.total_mv_yi,
        circ_mv_yi: source_meta.circ_mv_yi,
        most_related_concept: source_meta.most_related_concept.clone(),
        concept: source_meta.concept.clone(),
    }
}

fn detail_kline_panels_from_compiled(
    compiled: &CompiledChartIndicatorConfig,
) -> Vec<DetailKlinePanel> {
    compiled
        .panels
        .iter()
        .map(|panel| {
            let series = panel
                .series
                .iter()
                .map(|series| DetailKlineSeries {
                    key: series.key.clone(),
                    label: series.render.label.clone(),
                    kind: (|kind: ChartSeriesKind| -> &'static str {
                        match kind {
                            ChartSeriesKind::Line => "line",
                            ChartSeriesKind::Bar => "bar",
                            ChartSeriesKind::Histogram => "histogram",
                            ChartSeriesKind::Area => "area",
                            ChartSeriesKind::Band => "band",
                            ChartSeriesKind::Brick => "brick",
                        }
                    })(series.render.kind)
                    .to_string(),
                    color: series.render.color.clone(),
                    color_when: if series.color_rules.is_empty() {
                        None
                    } else {
                        Some(
                            series
                                .color_rules
                                .iter()
                                .map(|rule| DetailKlineColorRule {
                                    when_key: rule.when_key.clone(),
                                    color: rule.color.clone(),
                                })
                                .collect(),
                        )
                    },
                    line_width: series.render.line_width,
                    opacity: series.render.opacity,
                    base_value: series.render.base_value,
                })
                .collect::<Vec<_>>();
            let markers = panel
                .markers
                .iter()
                .map(|marker| DetailKlineMarker {
                    key: marker.key.clone(),
                    label: marker.render.label.clone(),
                    when_key: marker.when_key.clone(),
                    y_key: marker.y_key.clone(),
                    kind: marker
                        .render
                        .kind
                        .map(|kind: ChartMarkerKind| -> &'static str {
                            match kind {
                                ChartMarkerKind::Symbol => "symbol",
                                ChartMarkerKind::VerticalLine => "vertical_line",
                            }
                        })
                        .map(str::to_string),
                    position: marker
                        .render
                        .position
                        .map(|position: ChartMarkerPosition| -> &'static str {
                            match position {
                                ChartMarkerPosition::Above => "above",
                                ChartMarkerPosition::Below => "below",
                                ChartMarkerPosition::Value => "value",
                            }
                        })
                        .map(str::to_string),
                    shape: marker
                        .render
                        .shape
                        .map(|shape: ChartMarkerShape| -> &'static str {
                            match shape {
                                ChartMarkerShape::Dot => "dot",
                                ChartMarkerShape::TriangleUp => "triangle_up",
                                ChartMarkerShape::TriangleDown => "triangle_down",
                                ChartMarkerShape::Flag => "flag",
                                ChartMarkerShape::Square => "square",
                                ChartMarkerShape::Diamond => "diamond",
                                ChartMarkerShape::Star => "star",
                            }
                        })
                        .map(str::to_string),
                    color: marker.render.color.clone(),
                    text: marker.render.text.clone(),
                    line_style: marker
                        .render
                        .line_style
                        .map(|style: ChartMarkerLineStyle| -> &'static str {
                            match style {
                                ChartMarkerLineStyle::Solid => "solid",
                                ChartMarkerLineStyle::Dashed => "dashed",
                                ChartMarkerLineStyle::Dotted => "dotted",
                            }
                        })
                        .map(str::to_string),
                    line_width: marker.render.line_width,
                    opacity: marker.render.opacity,
                })
                .collect::<Vec<_>>();
            DetailKlinePanel {
                key: panel.key.clone(),
                label: panel.label.clone(),
                role: Some(
                    (|role: ChartPanelRole| -> &'static str {
                        match role {
                            ChartPanelRole::Main => "main",
                            ChartPanelRole::Sub => "sub",
                        }
                    })(panel.role)
                    .to_string(),
                ),
                kind: Some(
                    (|kind: ChartPanelKind| -> &'static str {
                        match kind {
                            ChartPanelKind::Candles => "candles",
                            ChartPanelKind::Line => "line",
                            ChartPanelKind::Bar => "bar",
                            ChartPanelKind::Brick => "brick",
                        }
                    })(panel.kind)
                    .to_string(),
                ),
                series: Some(series),
                markers: Some(markers),
                tooltips: Some(
                    panel
                        .tooltips
                        .iter()
                        .map(|tooltip| DetailKlineTooltip {
                            key: tooltip.key.clone(),
                            label: tooltip.render.label.clone(),
                            value_key: tooltip.value_key.clone(),
                            format: tooltip
                                .render
                                .format
                                .map(|format: ChartTooltipFormat| -> &'static str {
                                    match format {
                                        ChartTooltipFormat::Number => "number",
                                        ChartTooltipFormat::Percent => "percent",
                                        ChartTooltipFormat::Ratio => "ratio",
                                    }
                                })
                                .map(str::to_string),
                        })
                        .collect(),
                ),
            }
        })
        .collect()
}

fn load_stock_data_columns(source_conn: &Connection) -> Result<HashSet<String>, String> {
    let mut stmt = source_conn
        .prepare("DESCRIBE stock_data")
        .map_err(|e| format!("预编译 stock_data 列查询失败: {e}"))?;
    let mut rows = stmt
        .query([])
        .map_err(|e| format!("查询 stock_data 列失败: {e}"))?;
    let mut columns = HashSet::new();
    while let Some(row) = rows
        .next()
        .map_err(|e| format!("读取 stock_data 列失败: {e}"))?
    {
        let name: String = row
            .get(0)
            .map_err(|e| format!("读取 stock_data 列名失败: {e}"))?;
        columns.insert(name);
    }
    Ok(columns)
}

fn build_case_insensitive_column_lookup(columns: &HashSet<String>) -> HashMap<String, String> {
    columns
        .iter()
        .map(|column| (column.to_ascii_lowercase(), column.clone()))
        .collect()
}

fn resolve_kline_base_columns(
    column_lookup: &HashMap<String, String>,
) -> Result<Vec<(String, String)>, String> {
    let pairs = [
        ("open", "O"),
        ("high", "H"),
        ("low", "L"),
        ("close", "C"),
        ("vol", "V"),
        ("amount", "AMOUNT"),
        ("pre_close", "PRE_CLOSE"),
        ("change", "CHANGE"),
        ("pct_chg", "PCT_CHG"),
        ("tor", "TOR"),
    ];

    pairs
        .into_iter()
        .map(|(db_col, runtime_key)| {
            let Some(actual) = column_lookup.get(db_col).cloned() else {
                return Err(format!("stock_data 缺少基础列: {db_col}"));
            };
            Ok((actual, runtime_key.to_string()))
        })
        .collect()
}

fn quote_sql_ident(identifier: &str) -> String {
    format!("\"{}\"", identifier.replace('"', "\"\""))
}

fn apply_chart_indicator_execution(
    items: &mut [DetailKlineRow],
    values: HashMap<String, Vec<serde_json::Value>>,
) {
    for (key, series) in values {
        if (|key: &str| -> bool {
            matches!(
                key.trim().to_ascii_lowercase().as_str(),
                "trade_date"
                    | "open"
                    | "high"
                    | "low"
                    | "close"
                    | "vol"
                    | "amount"
                    | "tor"
                    | "is_realtime"
                    | "realtime_color_hint"
            )
        })(&key)
        {
            continue;
        }
        for (item, value) in items.iter_mut().zip(series) {
            item.indicators.insert(key.clone(), value);
        }
    }
}

fn inject_chart_indicator_extra_runtime_fields(
    row_data: &mut RowData,
    source_path: &str,
    ts_code: &str,
    input_fields: &HashSet<String>,
) -> Result<(), String> {
    crate::data::chip_fields::CyqChenFieldInjector::new(source_path, input_fields)
        .inject(row_data, ts_code);
    crate::data::fundamental_fields::FundamentalFieldInjector::new(source_path, input_fields)
        .inject(row_data, ts_code)?;
    crate::data::sector_fields::SectorFieldInjector::new(source_path, input_fields)
        .inject(row_data, ts_code)?;
    crate::data::five_day_fields::FiveDayFieldInjector::new(source_path, input_fields)
        .inject(row_data, ts_code)?;
    crate::data::panel::inject_fields(
        &crate::data::open_db_readonly(source_db_path(source_path)).map_err(|e| e.to_string())?,
        source_path,
        ts_code,
        row_data,
        input_fields,
    )?;
    if input_fields.contains("TOR_R") {
        if let Ok(reader) =
            crate::data::DataReader::new_with_optional_tor_r(source_path, None, true)
        {
            reader.inject_tor_r(ts_code, row_data);
        } else {
            row_data
                .cols
                .insert("TOR_R".into(), vec![None; row_data.trade_dates.len()]);
        }
    }
    if input_fields.contains("ZHANG")
        || input_fields.contains("BOARD_ID")
        || input_fields.contains("TOTAL_MV_YI")
    {
        let is_st = input_fields.contains("ZHANG")
            && load_st_list(source_path)
                .unwrap_or_default()
                .contains(ts_code);
        inject_stock_extra_fields(row_data, ts_code, is_st, None)?;
    }
    if input_fields.contains("RANK") || input_fields.contains("SCORE") {
        let len = row_data.trade_dates.len();
        let rank_series = vec![None; len];
        let score_series = vec![None; len];
        row_data.cols.insert("RANK".to_string(), rank_series);
        row_data.cols.insert("SCORE".to_string(), score_series);
    }
    if crate::data::SIMILARITY_RUNTIME_FIELDS
        .iter()
        .any(|key| input_fields.contains(*key))
    {
        SimilarityRankFieldInjector::new(source_path, true).inject(row_data, ts_code)?;
    }
    row_data.validate()
}

pub(crate) fn query_kline(
    source_conn: &Connection,
    source_path: &str,
    ts_code: &str,
    default_window_days: usize,
    watermark_name: Option<String>,
) -> Result<DetailKlinePayload, String> {
    (|source_conn: &Connection,
      source_path: &str,
      ts_code: &str,
      default_window_days: usize,
      watermark_name: Option<String>,
      execute_indicators: bool|
     -> Result<DetailKlinePayload, String> {
        query_kline_with_compiled(
            source_conn,
            source_path,
            ts_code,
            default_window_days,
            watermark_name,
            execute_indicators,
        )
        .map(|(payload, _)| payload)
    })(
        source_conn,
        source_path,
        ts_code,
        default_window_days,
        watermark_name,
        true,
    )
}

fn query_kline_base(
    source_conn: &Connection,
    ts_code: &str,
    default_window_days: usize,
    watermark_name: Option<String>,
) -> Result<DetailKlinePayload, String> {
    query_kline_base_for_adj_type(
        source_conn,
        ts_code,
        DEFAULT_ADJ_TYPE,
        default_window_days,
        watermark_name,
    )
}

fn query_kline_base_for_adj_type(
    source_conn: &Connection,
    ts_code: &str,
    adj_type: &str,
    default_window_days: usize,
    watermark_name: Option<String>,
) -> Result<DetailKlinePayload, String> {
    let db_columns = load_stock_data_columns(source_conn)?;
    let (items, _) = query_kline_rows(source_conn, ts_code, adj_type, &db_columns, &[])?;

    Ok(DetailKlinePayload {
        items: Some(items),
        panels: None,
        default_window: Some(default_window_days as u32),
        chart_height: Some(820),
        watermark_name,
        watermark_code: Some(split_ts_code(ts_code)),
    })
}

fn query_kline_with_compiled(
    source_conn: &Connection,
    source_path: &str,
    ts_code: &str,
    default_window_days: usize,
    watermark_name: Option<String>,
    execute_indicators: bool,
) -> Result<(DetailKlinePayload, CompiledChartIndicatorConfig), String> {
    query_kline_with_compiled_for_adj_type(
        source_conn,
        source_path,
        ts_code,
        DEFAULT_ADJ_TYPE,
        default_window_days,
        watermark_name,
        execute_indicators,
    )
}

fn query_kline_with_compiled_for_adj_type(
    source_conn: &Connection,
    source_path: &str,
    ts_code: &str,
    adj_type: &str,
    default_window_days: usize,
    watermark_name: Option<String>,
    execute_indicators: bool,
) -> Result<(DetailKlinePayload, CompiledChartIndicatorConfig), String> {
    let mut db_columns = load_stock_data_columns(source_conn)?;
    let panel_fields = crate::data::panel::configured_fields(source_path)?
        .into_iter()
        .map(|(name, _)| name)
        .collect::<HashSet<_>>();
    let five_day_fields = crate::data::five_day_fields::five_day_indicator_names(source_path)
        .into_iter()
        .map(|name| name.to_ascii_uppercase())
        .collect::<HashSet<_>>();
    db_columns.extend(panel_fields.iter().cloned());
    db_columns.extend(five_day_fields.iter().cloned());
    let compiled = load_compiled_chart_indicator_config(source_path, Some(&db_columns))?;
    let panels = detail_kline_panels_from_compiled(&compiled);

    let column_lookup = build_case_insensitive_column_lookup(&db_columns);
    let base_columns = resolve_kline_base_columns(&column_lookup)?;
    let dependency_columns = compiled
        .database_indicator_columns
        .iter()
        .filter(|db_col| !panel_fields.contains(&db_col.to_ascii_uppercase()))
        .filter(|db_col| !five_day_fields.contains(&db_col.to_ascii_uppercase()))
        .filter(|db_col| {
            !base_columns
                .iter()
                .any(|(base_db_col, _)| base_db_col.eq_ignore_ascii_case(db_col))
        })
        .cloned()
        .collect::<Vec<_>>();
    let (mut items, mut row_data) = query_kline_rows(
        source_conn,
        ts_code,
        adj_type,
        &db_columns,
        &dependency_columns,
    )?;

    if execute_indicators {
        inject_chart_indicator_extra_runtime_fields(
            &mut row_data,
            source_path,
            ts_code,
            &compiled.runtime_input_fields,
        )?;
        let execution = execute_chart_indicator_config(&compiled, row_data)?;
        apply_chart_indicator_execution(&mut items, execution.values);
    }

    Ok((
        DetailKlinePayload {
            items: Some(items),
            panels: Some(panels),
            default_window: Some(default_window_days as u32),
            chart_height: Some(820),
            watermark_name,
            watermark_code: Some(split_ts_code(ts_code)),
        },
        compiled,
    ))
}

fn query_kline_rows(
    source_conn: &Connection,
    ts_code: &str,
    adj_type: &str,
    db_columns: &HashSet<String>,
    dependency_columns: &[String],
) -> Result<(Vec<DetailKlineRow>, RowData), String> {
    let column_lookup = build_case_insensitive_column_lookup(db_columns);
    let base_columns = resolve_kline_base_columns(&column_lookup)?;
    let mut select_cols = vec!["trade_date".to_string()];
    for (db_col, _) in &base_columns {
        select_cols.push(format!(
            "TRY_CAST({} AS DOUBLE) AS {}",
            quote_sql_ident(db_col),
            quote_sql_ident(db_col)
        ));
    }
    for db_col in dependency_columns {
        select_cols.push(format!(
            "TRY_CAST({} AS DOUBLE) AS {}",
            quote_sql_ident(db_col),
            quote_sql_ident(db_col)
        ));
    }
    let query_sql = format!(
        r#"
            SELECT
                {}
            FROM stock_data
            WHERE ts_code = ? AND adj_type = ?
            ORDER BY trade_date ASC
            "#,
        select_cols.join(",\n")
    );

    let mut stmt = source_conn
        .prepare(&query_sql)
        .map_err(|e| format!("预编译K线查询失败: {e}"))?;
    let mut rows = stmt
        .query(params![ts_code, adj_type])
        .map_err(|e| format!("查询K线数据失败: {e}"))?;

    let mut items = Vec::new();
    let mut row_data = RowData {
        trade_dates: Vec::new(),
        cols: HashMap::new(),
    };
    for (_, runtime_key) in &base_columns {
        row_data.cols.insert(runtime_key.clone(), Vec::new());
    }
    for db_col in dependency_columns {
        row_data
            .cols
            .entry(db_col.to_ascii_uppercase())
            .or_default();
    }

    while let Some(row) = rows.next().map_err(|e| format!("读取K线数据失败: {e}"))? {
        let trade_date: String = row.get(0).map_err(|e| format!("读取K线日期失败: {e}"))?;
        row_data.trade_dates.push(trade_date.clone());
        let mut open = None;
        let mut high = None;
        let mut low = None;
        let mut close = None;
        let mut vol = None;
        let mut amount = None;
        let mut tor = None;
        for (index, (_, runtime_key)) in base_columns.iter().enumerate() {
            let value: Option<f64> = row
                .get(index + 1)
                .map_err(|e| format!("读取 {runtime_key} 失败: {e}"))?;
            match runtime_key.as_str() {
                "O" => open = value,
                "H" => high = value,
                "L" => low = value,
                "C" => close = value,
                "V" => vol = value,
                "AMOUNT" => amount = value,
                "TOR" => tor = value,
                _ => {}
            }
            row_data
                .cols
                .get_mut(runtime_key)
                .expect("base runtime key should exist")
                .push(value);
        }
        let dependency_start = 1 + base_columns.len();
        let mut runtime_values = HashMap::new();
        for (index, db_col) in dependency_columns.iter().enumerate() {
            let value: Option<f64> = row
                .get(dependency_start + index)
                .map_err(|e| format!("读取 {db_col} 失败: {e}"))?;
            row_data
                .cols
                .entry(db_col.to_ascii_uppercase())
                .or_default()
                .push(value);
            runtime_values.insert(db_col.to_ascii_uppercase(), value);
        }

        items.push(DetailKlineRow {
            trade_date,
            open,
            high,
            low,
            close,
            vol,
            virtual_vol: None,
            amount,
            tor,
            is_realtime: None,
            realtime_color_hint: None,
            indicators: HashMap::new(),
            runtime_values,
        });
    }
    Ok((items, row_data))
}

fn rerun_realtime_chart_indicators(
    source_path: &str,
    ts_code: &str,
    items: &mut [DetailKlineRow],
    realtime_pre_close: f64,
    compiled: &CompiledChartIndicatorConfig,
) -> Result<(), String> {
    if items.is_empty() || items.last().and_then(|row| row.is_realtime) != Some(true) {
        return Ok(());
    }

    let ind_cache = cache_ind_build(source_path)?;
    let mut chart_fields = compiled.runtime_input_fields.clone();
    let mut input_fields = HashSet::new();
    let mut selected = vec![false; ind_cache.len()];
    // Programs share a runtime: an earlier assignment can feed a later indicator,
    // even when that earlier indicator's published name is not referenced.
    for (index, ind) in ind_cache.iter().enumerate().rev() {
        let mut outputs = ind.assigned_identifiers.clone();
        outputs.insert(ind.name.clone());
        let chart_uses_output = chart_fields.remove(&ind.name.to_ascii_uppercase());
        if !chart_uses_output && outputs.is_disjoint(&input_fields) {
            continue;
        }
        selected[index] = true;
        input_fields.retain(|name| !outputs.contains(name));
        input_fields.extend(ind.input_identifiers.iter().cloned());
    }
    // Only published outputs are copied back to the chart input. Assignments
    // inside a custom indicator must not replace the chart's database fields.
    input_fields.extend(chart_fields);
    let ind_cache = ind_cache
        .into_iter()
        .zip(selected)
        .filter_map(|(ind, selected)| selected.then_some(ind))
        .collect::<Vec<_>>();

    let mut row_data = (|items: &[DetailKlineRow],
                         source_path: &str,
                         ts_code: &str,
                         realtime_pre_close: Option<f64>,
                         compiled: &CompiledChartIndicatorConfig|
     -> Result<RowData, String> {
        if items.is_empty() {
            return Err("详情图指标计算失败: items为空".to_string());
        }

        let mut trade_dates = Vec::with_capacity(items.len());
        let mut cols = HashMap::with_capacity(10 + compiled.database_indicator_columns.len());
        for key in [
            "O",
            "H",
            "L",
            "C",
            "V",
            "AMOUNT",
            "PRE_CLOSE",
            "CHANGE",
            "PCT_CHG",
            "TOR",
        ] {
            cols.insert(key.to_string(), Vec::with_capacity(items.len()));
        }
        for db_col in &compiled.database_indicator_columns {
            cols.entry(db_col.to_ascii_uppercase())
                .or_insert_with(|| Vec::with_capacity(items.len()));
        }

        let mut prev_close = None;
        let last_index = items.len().saturating_sub(1);
        for (index, item) in items.iter().enumerate() {
            trade_dates.push(item.trade_date.clone());

            let pre_close = if index == last_index && item.is_realtime == Some(true) {
                realtime_pre_close.or(prev_close)
            } else {
                prev_close
            };
            let change = match (item.close, pre_close) {
                (Some(close), Some(previous)) => Some(close - previous),
                _ => None,
            };
            let pct_chg = match (change, pre_close) {
                (Some(change_value), Some(previous)) if previous.abs() > f64::EPSILON => {
                    Some(change_value / previous * 100.0)
                }
                _ => None,
            };

            cols.get_mut("O").expect("O should exist").push(item.open);
            cols.get_mut("H").expect("H should exist").push(item.high);
            cols.get_mut("L").expect("L should exist").push(item.low);
            cols.get_mut("C").expect("C should exist").push(item.close);
            cols.get_mut("V").expect("V should exist").push(item.vol);
            cols.get_mut("AMOUNT")
                .expect("AMOUNT should exist")
                .push(item.amount);
            cols.get_mut("PRE_CLOSE")
                .expect("PRE_CLOSE should exist")
                .push(pre_close);
            cols.get_mut("CHANGE")
                .expect("CHANGE should exist")
                .push(change);
            cols.get_mut("PCT_CHG")
                .expect("PCT_CHG should exist")
                .push(pct_chg);
            cols.get_mut("TOR")
                .expect("TOR should exist")
                .push(item.tor);
            for db_col in &compiled.database_indicator_columns {
                let normalized = db_col.to_ascii_uppercase();
                let value = item
                    .runtime_values
                    .get(&normalized)
                    .copied()
                    .flatten()
                    .or_else(|| {
                        (|item: &DetailKlineRow, normalized_key: &str| -> Option<f64> {
                            item.indicators.iter().find_map(|(key, value)| {
                                if key.to_ascii_uppercase() == normalized_key {
                                    value.as_f64()
                                } else {
                                    None
                                }
                            })
                        })(item, &normalized)
                    });
                cols.entry(normalized).or_default().push(value);
            }

            prev_close = item.close;
        }

        let mut row_data = RowData { trade_dates, cols };
        inject_chart_indicator_extra_runtime_fields(
            &mut row_data,
            source_path,
            ts_code,
            &input_fields,
        )?;
        Ok(row_data)
    })(
        items,
        source_path,
        ts_code,
        Some(realtime_pre_close),
        compiled,
    )?;
    if !ind_cache.is_empty() {
        for (name, series) in calc_inds_with_cache(&ind_cache, row_data.clone())? {
            row_data.cols.insert(name, series);
        }
    }
    let execution = execute_chart_indicator_config(compiled, row_data)?;

    for item in items.iter_mut() {
        for panel in &compiled.panels {
            for series in &panel.series {
                item.indicators.remove(&series.key);
                for rule in &series.color_rules {
                    item.indicators.remove(&rule.when_key);
                }
            }
            for marker in &panel.markers {
                item.indicators.remove(&marker.when_key);
            }
            for tooltip in &panel.tooltips {
                item.indicators.remove(&tooltip.value_key);
            }
        }
    }
    apply_chart_indicator_execution(items, execution.values);
    Ok(())
}

fn merge_realtime_kline(
    mut kline: DetailKlinePayload,
    quote: &crate::crawler::SinaQuote,
) -> (DetailKlinePayload, bool) {
    let Some(items) = kline.items.as_mut() else {
        return (kline, false);
    };
    let Some(trade_date) = normalize_quote_trade_date(&quote.date) else {
        return (kline, false);
    };
    let recent_vols: Vec<f64> = items
        .iter()
        .rev()
        .filter(|row| row.trade_date != trade_date)
        .take(5)
        .filter_map(|row| row.vol.filter(|v| v.is_finite() && *v > 0.0))
        .collect();
    let average_volume = (recent_vols.len() == 5).then(|| recent_vols.iter().sum::<f64>() / 5.0);
    let is_st = quote.name.to_ascii_uppercase().contains("ST");
    let (virtual_vol, _) =
        lianghua_app_market::all_market_monitor::estimate_realtime_virtual_volume(
            &quote.ts_code,
            is_st,
            &quote.time,
            quote.vol,
            quote.amount,
            quote.change_pct,
            average_volume,
        );
    let realtime_color_hint = match quote.change_pct {
        Some(value) if value > 0.0 => Some("up".to_string()),
        Some(value) if value < 0.0 => Some("down".to_string()),
        _ => Some("flat".to_string()),
    };
    let mut realtime_row = DetailKlineRow {
        trade_date,
        open: Some(quote.open),
        high: Some(quote.high),
        low: Some(quote.low),
        close: Some(quote.price),
        vol: Some(quote.vol),
        virtual_vol,
        amount: Some(quote.amount),
        tor: None,
        is_realtime: Some(true),
        realtime_color_hint,
        indicators: HashMap::new(),
        runtime_values: HashMap::new(),
    };

    if let Some(last_row) = items.last_mut() {
        if last_row.trade_date == realtime_row.trade_date {
            last_row.open = realtime_row.open;
            last_row.high = realtime_row.high;
            last_row.low = realtime_row.low;
            last_row.close = realtime_row.close;
            last_row.vol = realtime_row.vol;
            last_row.virtual_vol = realtime_row.virtual_vol;
            last_row.amount = realtime_row.amount;
            last_row.is_realtime = realtime_row.is_realtime;
            realtime_row.realtime_color_hint = None;
            last_row.realtime_color_hint = realtime_row.realtime_color_hint;
            return (kline, true);
        }
    }

    items.push(realtime_row);
    (kline, false)
}

pub fn get_stock_detail_page(
    source_path: String,
    trade_date: Option<String>,
    ts_code: String,
    chart_window_days: Option<u32>,
    _prev_rank_days: Option<u32>,
) -> Result<StockDetailPageData, String> {
    let normalized_ts_code = canonical_ts_code(&ts_code);
    let source_conn = open_source_conn(&source_path)?;
    let result_conn = if result_db_path(&source_path).exists() {
        open_result_conn(&source_path).ok()
    } else {
        None
    };
    let requested_trade_date = trade_date
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string);
    let effective_trade_date = if let Some(value) = requested_trade_date {
        value
    } else if let Some(conn) = result_conn.as_ref() {
        resolve_trade_date(conn, None)
            .or_else(|_| query_latest_kline_trade_date(&source_conn, &normalized_ts_code))?
    } else {
        query_latest_kline_trade_date(&source_conn, &normalized_ts_code)?
    };
    let kline = query_kline_base(
        &source_conn,
        &normalized_ts_code,
        chart_window_days.unwrap_or(280) as usize,
        None,
    )?;

    Ok(StockDetailPageData {
        resolved_trade_date: Some(effective_trade_date),
        resolved_ts_code: Some(normalized_ts_code),
        overview: None,
        prev_ranks: None,
        kline: Some(kline),
        strategy_triggers: None,
        strategy_scenes: None,
    })
}

pub fn get_stock_detail_overview(
    source_path: String,
    trade_date: String,
    ts_code: String,
) -> Result<StockDetailOverviewData, String> {
    let normalized_ts_code = canonical_ts_code(&ts_code);
    let effective_trade_date = trade_date.trim().to_string();
    if effective_trade_date.is_empty() {
        return Err("详情交易日为空".to_string());
    }
    let source_meta = DetailSourceMeta::load(&source_path, &normalized_ts_code);
    let overview =
        build_basic_detail_overview(&source_meta, &effective_trade_date, &normalized_ts_code);

    Ok(StockDetailOverviewData {
        resolved_trade_date: effective_trade_date,
        resolved_ts_code: normalized_ts_code,
        overview,
    })
}

pub fn get_stock_detail_kline_indicators(
    source_path: String,
    ts_code: String,
    chart_window_days: Option<u32>,
    watermark_name: Option<String>,
) -> Result<StockDetailKlineIndicatorsData, String> {
    let normalized_ts_code = canonical_ts_code(&ts_code);
    let source_conn = open_source_conn(&source_path)?;
    let kline = query_kline(
        &source_conn,
        &source_path,
        &normalized_ts_code,
        chart_window_days.unwrap_or(280) as usize,
        watermark_name.filter(|value| !value.trim().is_empty()),
    )?;

    Ok(StockDetailKlineIndicatorsData {
        resolved_ts_code: normalized_ts_code,
        kline,
    })
}

fn resolve_local_index_db_code(
    source_conn: &Connection,
    ts_code: &str,
) -> Result<Option<String>, String> {
    let mut candidates = vec![ts_code];
    match ts_code {
        "000300.SH" => candidates.push("399300.SZ"),
        "399300.SZ" => candidates.push("000300.SH"),
        "000905.SH" => candidates.push("399905.SZ"),
        "399905.SZ" => candidates.push("000905.SH"),
        _ => {}
    }

    let mut stmt = source_conn
        .prepare(
            r#"
            SELECT 1
            FROM stock_data
            WHERE ts_code = ? AND adj_type = ?
            LIMIT 1
            "#,
        )
        .map_err(|e| format!("预编译本地指数存在性查询失败: {e}"))?;

    for candidate in candidates {
        let mut rows = stmt
            .query(params![candidate, INDEX_ADJ_TYPE])
            .map_err(|e| format!("查询本地指数存在性失败: {e}"))?;
        if rows
            .next()
            .map_err(|e| format!("读取本地指数存在性失败: {e}"))?
            .is_some()
        {
            return Ok(Some(candidate.to_string()));
        }
    }

    Ok(None)
}

fn fetch_index_kline_via_crawler(
    source_path: &str,
    ts_code: &str,
    window_days: usize,
    watermark_name: Option<String>,
) -> Result<(DetailKlinePayload, Option<String>), String> {
    let http = reqwest::blocking::Client::builder()
        .no_proxy()
        .connect_timeout(Duration::from_secs(6))
        .timeout(Duration::from_secs(12))
        .build()
        .map_err(|e| format!("创建指数日K客户端失败: {e}"))?;
    let bars = fetch_tencent_daily_kline(&http, ts_code, window_days.max(320))?;

    let mut items = Vec::with_capacity(bars.len());
    let mut row_data = RowData {
        trade_dates: Vec::with_capacity(bars.len()),
        cols: HashMap::new(),
    };
    for key in ["O", "H", "L", "C", "V", "AMOUNT", "TOR"] {
        row_data
            .cols
            .insert(key.to_string(), Vec::with_capacity(bars.len()));
    }
    for bar in bars {
        row_data.trade_dates.push(bar.trade_date.clone());
        row_data.cols.get_mut("O").unwrap().push(Some(bar.open));
        row_data.cols.get_mut("H").unwrap().push(Some(bar.high));
        row_data.cols.get_mut("L").unwrap().push(Some(bar.low));
        row_data.cols.get_mut("C").unwrap().push(Some(bar.close));
        row_data.cols.get_mut("V").unwrap().push(Some(bar.vol));
        row_data.cols.get_mut("AMOUNT").unwrap().push(bar.amount);
        row_data.cols.get_mut("TOR").unwrap().push(bar.tor);
        items.push(DetailKlineRow {
            trade_date: bar.trade_date,
            open: Some(bar.open),
            high: Some(bar.high),
            low: Some(bar.low),
            close: Some(bar.close),
            vol: Some(bar.vol),
            virtual_vol: None,
            amount: bar.amount,
            tor: bar.tor,
            is_realtime: None,
            realtime_color_hint: None,
            runtime_values: HashMap::new(),
            indicators: HashMap::new(),
        });
    }

    let mut notice = "本地库未下载该指数，已回退拉取腾讯在线日K".to_string();
    let panels = match load_compiled_chart_indicator_config(source_path, None) {
        Ok(compiled) => {
            let panels = detail_kline_panels_from_compiled(&compiled);
            match execute_chart_indicator_config(&compiled, row_data) {
                Ok(execution) => {
                    apply_chart_indicator_execution(&mut items, execution.values);
                    Some(panels)
                }
                Err(indicator_err) => {
                    notice.push_str(&format!("；部分指标暂不适用：{indicator_err}"));
                    None
                }
            }
        }
        Err(_) => None,
    };

    Ok((
        DetailKlinePayload {
            items: Some(items),
            panels,
            default_window: Some(window_days as u32),
            chart_height: Some(820),
            watermark_name,
            watermark_code: Some(split_ts_code(ts_code)),
        },
        Some(notice),
    ))
}

pub fn get_index_detail_kline(
    source_path: String,
    ts_code: String,
    name: Option<String>,
    chart_window_days: Option<u32>,
) -> Result<IndexDetailKlineData, String> {
    let normalized_ts_code = canonical_ts_code(&ts_code);
    let window_days = chart_window_days.unwrap_or(280) as usize;
    let watermark_name = name
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty());

    let local_db_code = open_source_conn(&source_path).ok().and_then(|conn| {
        resolve_local_index_db_code(&conn, &normalized_ts_code)
            .ok()
            .flatten()
            .map(|db_code| (conn, db_code))
    });

    let (mut kline, indicators_notice) = if let Some((source_conn, db_ts_code)) = local_db_code {
        match query_kline_with_compiled_for_adj_type(
            &source_conn,
            &source_path,
            &db_ts_code,
            INDEX_ADJ_TYPE,
            window_days,
            watermark_name.clone(),
            true,
        ) {
            Ok((payload, _)) => (payload, None),
            Err(indicator_err) => {
                let base = query_kline_base_for_adj_type(
                    &source_conn,
                    &db_ts_code,
                    INDEX_ADJ_TYPE,
                    window_days,
                    watermark_name,
                )?;
                (
                    base,
                    Some(format!(
                        "部分指标暂不适用于指数，已仅展示基础K线：{indicator_err}"
                    )),
                )
            }
        }
    } else {
        fetch_index_kline_via_crawler(
            &source_path,
            &normalized_ts_code,
            window_days,
            watermark_name,
        )?
    };

    kline.watermark_code = Some(split_ts_code(&normalized_ts_code));
    let resolved_trade_date = kline
        .items
        .as_ref()
        .and_then(|items| items.last())
        .map(|row| row.trade_date.clone())
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| format!("未获取到 {normalized_ts_code} 的指数日K数据"))?;

    Ok(IndexDetailKlineData {
        resolved_ts_code: normalized_ts_code,
        resolved_trade_date,
        kline,
        indicators_notice,
    })
}

pub fn get_stock_detail_prev_opportunities(
    source_path: String,
    trade_date: Option<String>,
    ts_code: String,
    limit_days: Option<u32>,
) -> Result<StockDetailPrevOpportunitiesData, String> {
    let normalized_ts_code = canonical_ts_code(&ts_code);
    if !result_db_path(&source_path).exists() {
        return Ok(StockDetailPrevOpportunitiesData {
            resolved_trade_date: trade_date
                .as_deref()
                .map(str::trim)
                .filter(|v| !v.is_empty())
                .map(str::to_string),
            resolved_ts_code: Some(normalized_ts_code),
            days: Vec::new(),
        });
    }

    let result_conn = open_result_conn(&source_path)?;
    let effective_trade_date = resolve_trade_date(&result_conn, trade_date)?;
    let max_days = limit_days.unwrap_or(60).clamp(1, 365) as usize;

    let mut rule_tags_by_id: HashMap<String, Vec<String>> = HashMap::new();
    let mut rule_tags_by_name: HashMap<String, Vec<String>> = HashMap::new();
    if let Ok(cfg) = ScoreConfig::load(&source_path) {
        for rule in cfg.rule {
            rule_tags_by_id.insert(rule.effective_id().to_string(), rule.tags.clone());
            rule_tags_by_name.insert(rule.name, rule.tags);
        }
    }

    // Trading-day distance map relative to effective_trade_date (0 = reference day, 1 = T-1, ...)
    let mut trading_day_gap: HashMap<String, i64> = HashMap::new();
    {
        let mut cal_stmt = result_conn
            .prepare(
                r#"
                SELECT DISTINCT trade_date
                FROM strategy_triggers
                WHERE trade_date <= ?
                ORDER BY trade_date DESC
                "#,
            )
            .map_err(|e| format!("预编译机会交易日序失败: {e}"))?;
        let mut cal_rows = cal_stmt
            .query(params![&effective_trade_date])
            .map_err(|e| format!("查询机会交易日序失败: {e}"))?;
        let mut gap = 0i64;
        let mut saw_ref = false;
        while let Some(row) = cal_rows
            .next()
            .map_err(|e| format!("读取机会交易日序失败: {e}"))?
        {
            let td: String = row.get(0).map_err(|e| format!("读取交易日失败: {e}"))?;
            if gap == 0 && td != effective_trade_date {
                gap = 1;
            }
            if td == effective_trade_date {
                saw_ref = true;
            }
            trading_day_gap.insert(td, gap);
            gap += 1;
        }
        let _ = saw_ref;
    }

    let mut stmt = result_conn
        .prepare(
            r#"
            SELECT trade_date, rule_id, rule_name, streak, fields_json
            FROM strategy_triggers
            WHERE ts_code = ? AND trade_date <= ?
            ORDER BY trade_date DESC, rule_id ASC
            "#,
        )
        .map_err(|e| format!("预编译前日机会查询失败: {e}"))?;
    let mut rows = stmt
        .query(params![&normalized_ts_code, &effective_trade_date])
        .map_err(|e| format!("执行前日机会查询失败: {e}"))?;

    let mut days: Vec<DetailPrevOpportunityDay> = Vec::new();
    while let Some(row) = rows.next().map_err(|e| format!("读取前日机会失败: {e}"))? {
        let td: String = row
            .get(0)
            .map_err(|e| format!("读取 trade_date 失败: {e}"))?;
        let rule_id: String = row.get(1).map_err(|e| format!("读取 rule_id 失败: {e}"))?;
        let rule_name: String = row
            .get(2)
            .map_err(|e| format!("读取 rule_name 失败: {e}"))?;
        let streak: i32 = row.get(3).map_err(|e| format!("读取 streak 失败: {e}"))?;
        let fields_json: Option<String> = row
            .get(4)
            .map_err(|e| format!("读取 fields_json 失败: {e}"))?;
        let fields: BTreeMap<String, serde_json::Value> = fields_json
            .as_deref()
            .and_then(|raw| serde_json::from_str(raw).ok())
            .unwrap_or_default();
        let tags = rule_tags_by_id
            .get(&rule_id)
            .or_else(|| rule_tags_by_name.get(&rule_name))
            .cloned()
            .unwrap_or_default();

        let item = DetailPrevOpportunityItem {
            rule_id,
            rule_name,
            streak,
            tags,
            fields,
        };

        if let Some(last) = days.last_mut()
            && last.trade_date == td
        {
            last.items.push(item);
        } else {
            if days.len() >= max_days {
                break;
            }
            let gap_trading_days = trading_day_gap.get(&td).copied();
            days.push(DetailPrevOpportunityDay {
                trade_date: td,
                gap_trading_days,
                items: vec![item],
            });
        }
    }

    Ok(StockDetailPrevOpportunitiesData {
        resolved_trade_date: Some(effective_trade_date),
        resolved_ts_code: Some(normalized_ts_code),
        days,
    })
}

fn fill_detail_cyq_chen_bins_on_demand(
    source_path: &str,
    ts_code: &str,
    snapshots: &mut [DetailCyqSnapshot],
    snapshot_index_by_trade_date: &HashMap<String, usize>,
) -> Result<(), String> {
    let (Some(first), Some(last)) = (snapshots.first(), snapshots.last()) else {
        return Ok(());
    };
    let start_date = first.trade_date.as_str();
    let end_date = last.trade_date.as_str();
    let compiled = lianghua_data::data::cyq_chen::load_compiled_chip_change_config(source_path)?;
    let required_keys = lianghua_data::data::cyq_chen::collect_chen_chip_runtime_keys(&compiled);
    let reader =
        lianghua_data::data::DataReader::new_with_runtime_keys(source_path, &required_keys)?;
    let mut row_data = reader.load_one(ts_code, DEFAULT_ADJ_TYPE, "00000000", end_date)?;
    if row_data.trade_dates.is_empty() {
        return Ok(());
    }
    let st_list = lianghua_data::data::extras::load_st_list(source_path).unwrap_or_default();
    let total_share_map =
        lianghua_data::data::extras::load_total_share_map(source_path).unwrap_or_default();
    lianghua_data::data::extras::inject_stock_extra_fields(
        &mut row_data,
        ts_code,
        st_list.contains(ts_code),
        total_share_map.get(ts_code).copied(),
    )?;
    let mut feature_state = lianghua_data::data::cyq_chen::ChenChipFeatureState::default();
    let computed =
        lianghua_data::data::cyq_chen::compute_chen_chip_snapshots_with_compiled_config_with_features(
            &row_data,
            start_date,
            &compiled,
            lianghua_data::data::cyq_chen::ChenChipConfig::default(),
            &mut feature_state,
        )?;
    let pct = |value: f64, total: f64| {
        if total.abs() <= f64::EPSILON {
            0.0
        } else {
            value / total
        }
    };
    for mut snap in computed {
        lianghua_data::data::cyq_chen::round_chen_chip_snapshot(&mut snap);
        let Some(date) = snap.trade_date.as_deref() else {
            continue;
        };
        let Some(&idx) = snapshot_index_by_trade_date.get(date) else {
            continue;
        };
        let main_total = snapshots[idx].main_total.unwrap_or(snap.main_total);
        let retail_total = snapshots[idx].retail_total.unwrap_or(snap.retail_total);
        let total_chips = snapshots[idx].total_chips.unwrap_or(snap.total_chips);
        snapshots[idx].bins = snap
            .bins
            .into_iter()
            .map(|bin| DetailCyqBin {
                price: bin.price,
                price_low: bin.price_low,
                price_high: bin.price_high,
                chip: bin.total_chip,
                chip_pct: pct(bin.total_chip, total_chips),
                main_chip: Some(bin.main_chip),
                main_chip_pct: Some(pct(bin.main_chip, main_total)),
                retail_chip: Some(bin.retail_chip),
                retail_chip_pct: Some(pct(bin.retail_chip, retail_total)),
                total_chip: Some(bin.total_chip),
                total_chip_pct: Some(pct(bin.total_chip, total_chips)),
            })
            .collect();
    }
    Ok(())
}

pub fn get_stock_detail_cyq(
    source_path: String,
    ts_code: String,
    chip_model: Option<String>,
    trade_date: Option<String>,
) -> Result<StockDetailCyqData, String> {
    if source_path.trim().is_empty() {
        return Err("数据目录为空，请先到数据管理页确认当前目录".to_string());
    }
    if ts_code.trim().is_empty() {
        return Err("股票代码不能为空".to_string());
    }
    match chip_model
        .as_deref()
        .unwrap_or("legacy")
        .trim()
        .to_ascii_lowercase()
        .as_str()
    {
        "chen" | "new" => {
            (|source_path: &str, ts_code: &str| -> Result<StockDetailCyqData, String> {
                let normalized_ts_code = canonical_ts_code(ts_code);
                let Some(conn) = (|source_path: &str| -> Result<Option<Connection>, String> {
                    let cyq_chen_db = cyq_chen_db_path(source_path);
                    if !cyq_chen_db.exists() {
                        return Ok(None);
                    }
                    let cyq_chen_db_str = cyq_chen_db
                        .to_str()
                        .ok_or_else(|| "新筹码库路径不是有效UTF-8".to_string())?;
                    let config = Config::default()
                        .access_mode(AccessMode::ReadOnly)
                        .map_err(|e| format!("配置新筹码库只读模式失败: {e}"))?;
                    Connection::open_with_flags(cyq_chen_db_str, config)
                        .map(Some)
                        .map_err(|e| format!("打开新筹码库失败: {e}"))
                })(source_path)?
                else {
                    return Ok(StockDetailCyqData {
                        resolved_ts_code: normalized_ts_code,
                        model: "chen".to_string(),
                        factor: None,
                        snapshots: Vec::new(),
                        cost_series: Vec::new(),
                        has_earlier_snapshots: false,
                        has_later_snapshots: false,
                    });
                };
                if !cyq_table_exists(&conn, "cyq_chen_snapshot")? {
                    return Ok(StockDetailCyqData {
                        resolved_ts_code: normalized_ts_code,
                        model: "chen".to_string(),
                        factor: None,
                        snapshots: Vec::new(),
                        cost_series: Vec::new(),
                        has_earlier_snapshots: false,
                        has_later_snapshots: false,
                    });
                }

                let mut snapshot_stmt = conn
                .prepare(
                    r#"
            SELECT trade_date, close, min_price, max_price, main_total, retail_total,
                   main_total + retail_total AS total_chips, total_profit_ratio, total_trapped_ratio, main_avg_cost,
                   chip_peak_price,
                   percent_70_price_low, percent_70_price_high, percent_70_concentration,
                   percent_90_price_low, percent_90_price_high, percent_90_concentration,
                   main_profit_ratio, main_trapped_ratio,
                   main_known_total, main_cost_gap, upper_cost_burden
            FROM cyq_chen_snapshot
            WHERE ts_code = ? AND adj_type = ?
            ORDER BY trade_date ASC
            "#,
                )
                .map_err(|e| format!("预编译新筹码摘要查询失败: {e}"))?;
                let mut snapshot_rows = snapshot_stmt
                    .query(params![&normalized_ts_code, DEFAULT_ADJ_TYPE])
                    .map_err(|e| format!("查询新筹码摘要失败: {e}"))?;

                let mut snapshots = Vec::new();
                while let Some(row) = snapshot_rows
                    .next()
                    .map_err(|e| format!("读取新筹码摘要失败: {e}"))?
                {
                    let trade_date: String = row
                        .get(0)
                        .map_err(|e| format!("读取新筹码摘要日期失败: {e}"))?;
                    let close: Option<f64> = row
                        .get(1)
                        .map_err(|e| format!("读取新筹码摘要收盘价失败: {e}"))?;
                    snapshots.push(DetailCyqSnapshot {
                        trade_date,
                        close: close.unwrap_or(0.0),
                        min_price: row
                            .get(2)
                            .map_err(|e| format!("读取新筹码最低价失败: {e}"))?,
                        max_price: row
                            .get(3)
                            .map_err(|e| format!("读取新筹码最高价失败: {e}"))?,
                        main_total: row
                            .get(4)
                            .map_err(|e| format!("读取新筹码主力总量失败: {e}"))?,
                        retail_total: row
                            .get(5)
                            .map_err(|e| format!("读取新筹码散户总量失败: {e}"))?,
                        total_chips: row.get(6).map_err(|e| format!("读取新筹码总量失败: {e}"))?,
                        total_profit_ratio: row
                            .get(7)
                            .map_err(|e| format!("读取新筹码获利比例失败: {e}"))?,
                        total_trapped_ratio: row
                            .get(8)
                            .map_err(|e| format!("读取新筹码套牢比例失败: {e}"))?,
                        main_profit_ratio: row
                            .get(17)
                            .map_err(|e| format!("读取新筹码主力获利比例失败: {e}"))?,
                        main_trapped_ratio: row
                            .get(18)
                            .map_err(|e| format!("读取新筹码主力套牢比例失败: {e}"))?,
                        main_avg_cost: row
                            .get(9)
                            .map_err(|e| format!("读取新筹码主力平均成本失败: {e}"))?,
                        main_known_total: row
                            .get(19)
                            .map_err(|e| format!("读取新筹码主力已知量失败: {e}"))?,
                        main_cost_gap: row
                            .get(20)
                            .map_err(|e| format!("读取新筹码主力成本差失败: {e}"))?,
                        upper_cost_burden: row
                            .get(21)
                            .map_err(|e| format!("读取新筹码上方套牢负担失败: {e}"))?,
                        chip_peak_price: row
                            .get(10)
                            .map_err(|e| format!("读取新筹码峰值价格失败: {e}"))?,
                        percent_70_price_low: row
                            .get(11)
                            .map_err(|e| format!("读取新筹码70%下沿失败: {e}"))?,
                        percent_70_price_high: row
                            .get(12)
                            .map_err(|e| format!("读取新筹码70%上沿失败: {e}"))?,
                        percent_70_concentration: row
                            .get(13)
                            .map_err(|e| format!("读取新筹码70%集中度失败: {e}"))?,
                        percent_90_price_low: row
                            .get(14)
                            .map_err(|e| format!("读取新筹码90%下沿失败: {e}"))?,
                        percent_90_price_high: row
                            .get(15)
                            .map_err(|e| format!("读取新筹码90%上沿失败: {e}"))?,
                        percent_90_concentration: row
                            .get(16)
                            .map_err(|e| format!("读取新筹码90%集中度失败: {e}"))?,
                        bins: Vec::new(),
                    });
                }

                if snapshots.is_empty() {
                    return Ok(StockDetailCyqData {
                        resolved_ts_code: normalized_ts_code,
                        model: "chen".to_string(),
                        factor: None,
                        snapshots,
                        cost_series: Vec::new(),
                        has_earlier_snapshots: false,
                        has_later_snapshots: false,
                    });
                }

                let cost_series = snapshots
                    .iter()
                    .filter_map(|snapshot| {
                        let main_avg_cost = snapshot
                            .main_avg_cost
                            .filter(|cost| cost.is_finite() && *cost > 0.0);
                        let main_known_total = snapshot
                            .main_known_total
                            .filter(|ratio| ratio.is_finite() && *ratio >= 0.0);
                        if main_avg_cost.is_none() && main_known_total.is_none() {
                            return None;
                        }
                        Some(DetailCyqCostPoint {
                            trade_date: snapshot.trade_date.clone(),
                            main_avg_cost,
                            main_known_total,
                        })
                    })
                    .collect();

                let selected_index = trade_date
                    .as_deref()
                    .map(str::trim)
                    .filter(|date| !date.is_empty())
                    .map(|date| {
                        snapshots
                            .partition_point(|snapshot| snapshot.trade_date.as_str() <= date)
                            .saturating_sub(1)
                    })
                    .unwrap_or(snapshots.len() - 1);
                // Keep 60 days for scaling, plus 60 days in either direction for cursor movement.
                let prefetch_days =
                    lianghua_model::resource::ResourcePlan::detect().batch(1 << 20, 180);
                let window_start = selected_index.saturating_sub(59 + prefetch_days);
                let window_end = (selected_index + 1 + prefetch_days).min(snapshots.len());
                let has_earlier_snapshots = window_start > 0;
                let has_later_snapshots = window_end < snapshots.len();
                snapshots = snapshots.drain(window_start..window_end).collect();

                let mut snapshot_index_by_trade_date = HashMap::with_capacity(snapshots.len());
                for (index, snapshot) in snapshots.iter().enumerate() {
                    snapshot_index_by_trade_date.insert(snapshot.trade_date.clone(), index);
                }

                let mut loaded_any_bin = false;
                if cyq_table_exists(&conn, "cyq_chen_bin")? {
                    let mut bin_stmt = conn
                        .prepare(
                            r#"
            SELECT trade_date, price, price_low, price_high,
                   main_chip, retail_chip, total_chip
            FROM cyq_chen_bin
            WHERE ts_code = ? AND adj_type = ?
              AND trade_date BETWEEN ? AND ?
            ORDER BY trade_date ASC, bin_index ASC
            "#,
                        )
                        .map_err(|e| format!("预编译新筹码分布查询失败: {e}"))?;
                    let mut bin_rows = bin_stmt
                        .query(params![
                            &normalized_ts_code,
                            DEFAULT_ADJ_TYPE,
                            &snapshots[0].trade_date,
                            &snapshots[snapshots.len() - 1].trade_date
                        ])
                        .map_err(|e| format!("查询新筹码分布失败: {e}"))?;

                    while let Some(row) = bin_rows
                        .next()
                        .map_err(|e| format!("读取新筹码分布失败: {e}"))?
                    {
                        let trade_date: String = row
                            .get(0)
                            .map_err(|e| format!("读取新筹码分布日期失败: {e}"))?;
                        let Some(snapshot_index) =
                            snapshot_index_by_trade_date.get(&trade_date).copied()
                        else {
                            continue;
                        };
                        let main_chip: f64 = row
                            .get(4)
                            .map_err(|e| format!("读取新筹码主力值失败: {e}"))?;
                        let retail_chip: f64 = row
                            .get(5)
                            .map_err(|e| format!("读取新筹码散户值失败: {e}"))?;
                        let total_chip: f64 = row
                            .get(6)
                            .map_err(|e| format!("读取新筹码混合值失败: {e}"))?;
                        let main_total = snapshots[snapshot_index].main_total.unwrap_or(0.0);
                        let retail_total = snapshots[snapshot_index].retail_total.unwrap_or(0.0);
                        let total_chips = snapshots[snapshot_index].total_chips.unwrap_or(0.0);
                        let pct = |value: f64, total: f64| {
                            if total.abs() <= f64::EPSILON {
                                0.0
                            } else {
                                value / total
                            }
                        };

                        loaded_any_bin = true;
                        snapshots[snapshot_index].bins.push(DetailCyqBin {
                            price: row.get(1).map_err(|e| format!("读取新筹码价格失败: {e}"))?,
                            price_low: row
                                .get(2)
                                .map_err(|e| format!("读取新筹码价格下沿失败: {e}"))?,
                            price_high: row
                                .get(3)
                                .map_err(|e| format!("读取新筹码价格上沿失败: {e}"))?,
                            chip: total_chip,
                            chip_pct: pct(total_chip, total_chips),
                            main_chip: Some(main_chip),
                            main_chip_pct: Some(pct(main_chip, main_total)),
                            retail_chip: Some(retail_chip),
                            retail_chip_pct: Some(pct(retail_chip, retail_total)),
                            total_chip: Some(total_chip),
                            total_chip_pct: Some(pct(total_chip, total_chips)),
                        });
                    }
                }

                if !loaded_any_bin {
                    // 新版筹码库不再全历史落盘 cyq_chen_bin，单股详情页按需实时重算当前窗口分桶。
                    let _ = fill_detail_cyq_chen_bins_on_demand(
                        source_path,
                        &normalized_ts_code,
                        &mut snapshots,
                        &snapshot_index_by_trade_date,
                    );
                }

                Ok(StockDetailCyqData {
                    resolved_ts_code: normalized_ts_code,
                    model: "chen".to_string(),
                    factor: None,
                    snapshots,
                    cost_series,
                    has_earlier_snapshots,
                    has_later_snapshots,
                })
            })(&source_path, &ts_code)
        }
        _ => (|source_path: &str, ts_code: &str| -> Result<StockDetailCyqData, String> {
            let normalized_ts_code = canonical_ts_code(ts_code);
            let Some(conn) = (|source_path: &str| -> Result<Option<Connection>, String> {
                let cyq_db = cyq_db_path(source_path);
                if !cyq_db.exists() {
                    return Ok(None);
                }
                let cyq_db_str = cyq_db
                    .to_str()
                    .ok_or_else(|| "筹码库路径不是有效UTF-8".to_string())?;
                Connection::open(cyq_db_str)
                    .map(Some)
                    .map_err(|e| format!("打开筹码库失败: {e}"))
            })(source_path)?
            else {
                return Ok(StockDetailCyqData {
                    resolved_ts_code: normalized_ts_code,
                    model: "legacy".to_string(),
                    factor: None,
                    snapshots: Vec::new(),
                    cost_series: Vec::new(),
                    has_earlier_snapshots: false,
                    has_later_snapshots: false,
                });
            };
            if !cyq_table_exists(&conn, "cyq_snapshot")? || !cyq_table_exists(&conn, "cyq_bin")? {
                return Ok(StockDetailCyqData {
                    resolved_ts_code: normalized_ts_code,
                    model: "legacy".to_string(),
                    factor: None,
                    snapshots: Vec::new(),
                    cost_series: Vec::new(),
                    has_earlier_snapshots: false,
                    has_later_snapshots: false,
                });
            }

            let mut factor_stmt = conn
                .prepare("SELECT MAX(factor) FROM cyq_snapshot WHERE ts_code = ? AND adj_type = ?")
                .map_err(|e| format!("预编译筹码分桶查询失败: {e}"))?;
            let mut factor_rows = factor_stmt
                .query(params![&normalized_ts_code, DEFAULT_ADJ_TYPE])
                .map_err(|e| format!("查询筹码分桶失败: {e}"))?;
            let factor = if let Some(row) = factor_rows
                .next()
                .map_err(|e| format!("读取筹码分桶失败: {e}"))?
            {
                let value: Option<i64> =
                    row.get(0).map_err(|e| format!("读取筹码分桶值失败: {e}"))?;
                value.and_then(|item| u32::try_from(item.max(0)).ok())
            } else {
                None
            };

            let mut snapshot_stmt = conn
                .prepare(
                    r#"
            SELECT trade_date, close, min_price, max_price, total_chips, benefit_part,
                   percent_70_price_low, percent_70_price_high, percent_70_concentration,
                   percent_90_price_low, percent_90_price_high, percent_90_concentration
            FROM cyq_snapshot
            WHERE ts_code = ? AND adj_type = ?
            ORDER BY trade_date ASC
            "#,
                )
                .map_err(|e| format!("预编译筹码摘要查询失败: {e}"))?;
            let mut snapshot_rows = snapshot_stmt
                .query(params![&normalized_ts_code, DEFAULT_ADJ_TYPE])
                .map_err(|e| format!("查询筹码摘要失败: {e}"))?;

            let mut snapshots = Vec::new();
            while let Some(row) = snapshot_rows
                .next()
                .map_err(|e| format!("读取筹码摘要失败: {e}"))?
            {
                let trade_date: String = row
                    .get(0)
                    .map_err(|e| format!("读取筹码摘要日期失败: {e}"))?;
                let close: Option<f64> = row
                    .get(1)
                    .map_err(|e| format!("读取筹码摘要收盘价失败: {e}"))?;
                snapshots.push(DetailCyqSnapshot {
                    trade_date,
                    close: close.unwrap_or(0.0),
                    min_price: row.get(2).map_err(|e| format!("读取筹码最低价失败: {e}"))?,
                    max_price: row.get(3).map_err(|e| format!("读取筹码最高价失败: {e}"))?,
                    main_total: None,
                    retail_total: None,
                    total_chips: row.get(4).map_err(|e| format!("读取筹码总量失败: {e}"))?,
                    total_profit_ratio: row
                        .get(5)
                        .map_err(|e| format!("读取筹码获利比例失败: {e}"))?,
                    total_trapped_ratio: None,
                    main_profit_ratio: None,
                    main_trapped_ratio: None,
                    main_avg_cost: None,
                    main_known_total: None,
                    main_cost_gap: None,
                    upper_cost_burden: None,
                    chip_peak_price: None,
                    percent_70_price_low: row
                        .get(6)
                        .map_err(|e| format!("读取70%筹码下沿失败: {e}"))?,
                    percent_70_price_high: row
                        .get(7)
                        .map_err(|e| format!("读取70%筹码上沿失败: {e}"))?,
                    percent_70_concentration: row
                        .get(8)
                        .map_err(|e| format!("读取70%筹码集中度失败: {e}"))?,
                    percent_90_price_low: row
                        .get(9)
                        .map_err(|e| format!("读取90%筹码下沿失败: {e}"))?,
                    percent_90_price_high: row
                        .get(10)
                        .map_err(|e| format!("读取90%筹码上沿失败: {e}"))?,
                    percent_90_concentration: row
                        .get(11)
                        .map_err(|e| format!("读取90%筹码集中度失败: {e}"))?,
                    bins: Vec::new(),
                });
            }

            if snapshots.is_empty() {
                return Ok(StockDetailCyqData {
                    resolved_ts_code: normalized_ts_code,
                    model: "legacy".to_string(),
                    factor,
                    snapshots,
                    cost_series: Vec::new(),
                    has_earlier_snapshots: false,
                    has_later_snapshots: false,
                });
            }

            let selected_index = trade_date
                .as_deref()
                .map(str::trim)
                .filter(|date| !date.is_empty())
                .map(|date| {
                    snapshots
                        .partition_point(|snapshot| snapshot.trade_date.as_str() <= date)
                        .saturating_sub(1)
                })
                .unwrap_or(snapshots.len() - 1);
            // Keep 60 days for scaling, plus 60 days in either direction for cursor movement.
            let prefetch_days =
                lianghua_model::resource::ResourcePlan::detect().batch(1 << 20, 180);
            let window_start = selected_index.saturating_sub(59 + prefetch_days);
            let window_end = (selected_index + 1 + prefetch_days).min(snapshots.len());
            let has_earlier_snapshots = window_start > 0;
            let has_later_snapshots = window_end < snapshots.len();
            snapshots = snapshots.drain(window_start..window_end).collect();

            let mut snapshot_index_by_trade_date = HashMap::with_capacity(snapshots.len());
            for (index, snapshot) in snapshots.iter().enumerate() {
                snapshot_index_by_trade_date.insert(snapshot.trade_date.clone(), index);
            }

            let mut bin_stmt = conn
                .prepare(
                    r#"
            SELECT trade_date, price, price_low, price_high, chip, chip_pct
            FROM cyq_bin
            WHERE ts_code = ? AND adj_type = ?
              AND trade_date BETWEEN ? AND ?
            ORDER BY trade_date ASC, bin_index ASC
            "#,
                )
                .map_err(|e| format!("预编译筹码分布查询失败: {e}"))?;
            let mut bin_rows = bin_stmt
                .query(params![
                    &normalized_ts_code,
                    DEFAULT_ADJ_TYPE,
                    &snapshots[0].trade_date,
                    &snapshots[snapshots.len() - 1].trade_date
                ])
                .map_err(|e| format!("查询筹码分布失败: {e}"))?;

            while let Some(row) = bin_rows
                .next()
                .map_err(|e| format!("读取筹码分布失败: {e}"))?
            {
                let trade_date: String = row
                    .get(0)
                    .map_err(|e| format!("读取筹码分布日期失败: {e}"))?;
                let Some(snapshot_index) = snapshot_index_by_trade_date.get(&trade_date).copied()
                else {
                    continue;
                };
                snapshots[snapshot_index].bins.push(DetailCyqBin {
                    price: row.get(1).map_err(|e| format!("读取筹码价格失败: {e}"))?,
                    price_low: row
                        .get(2)
                        .map_err(|e| format!("读取筹码价格下沿失败: {e}"))?,
                    price_high: row
                        .get(3)
                        .map_err(|e| format!("读取筹码价格上沿失败: {e}"))?,
                    chip: row.get(4).map_err(|e| format!("读取筹码值失败: {e}"))?,
                    chip_pct: row.get(5).map_err(|e| format!("读取筹码占比失败: {e}"))?,
                    main_chip: None,
                    main_chip_pct: None,
                    retail_chip: None,
                    retail_chip_pct: None,
                    total_chip: None,
                    total_chip_pct: None,
                });
            }

            Ok(StockDetailCyqData {
                resolved_ts_code: normalized_ts_code,
                model: "legacy".to_string(),
                factor,
                snapshots,
                cost_series: Vec::new(),
                has_earlier_snapshots,
                has_later_snapshots,
            })
        })(&source_path, &ts_code),
    }
}

pub fn get_stock_detail_realtime(
    source_path: String,
    ts_code: String,
    chart_window_days: Option<u32>,
    realtime_provider: Option<String>,
    prefer_monitor_cache: Option<bool>,
) -> Result<StockDetailRealtimeData, String> {
    let normalized_ts_code = canonical_ts_code(&ts_code);
    let (quote_map, fetch_meta) = if prefer_monitor_cache == Some(true)
        && let Some((quote, meta)) =
            lianghua_app_market::all_market_monitor::lookup_latest_monitor_quote(
                &normalized_ts_code,
            ) {
        (HashMap::from([(normalized_ts_code.clone(), quote)]), meta)
    } else {
        fetch_realtime_quote_map_with_provider(
            std::slice::from_ref(&normalized_ts_code),
            realtime_provider.as_deref(),
        )?
    };
    build_stock_detail_realtime_from_quote_map(
        source_path,
        normalized_ts_code,
        chart_window_days,
        quote_map,
        fetch_meta,
    )
}

static INTRADAY_SOURCE_SEQUENCE: AtomicUsize = AtomicUsize::new(0);

pub fn get_stock_detail_intraday(
    source_path: String,
    ts_code: String,
) -> Result<TencentIntradayData, String> {
    let normalized_ts_code = canonical_ts_code(&ts_code);
    if normalized_ts_code.trim().is_empty() {
        return Err("股票代码不能为空".to_string());
    }

    let http = reqwest::blocking::Client::builder()
        .no_proxy()
        .connect_timeout(Duration::from_secs(6))
        .timeout(Duration::from_secs(12))
        .build()
        .map_err(|e| format!("创建分时行情客户端失败: {e}"))?;
    #[derive(Clone, Copy)]
    enum DetailIntradaySource {
        Tencent,
        Eastmoney,
        Provider(IntradayVolumeSource),
    }

    enum FetchedIntradayRaw {
        TencentText(String),
        SourceJson(IntradayVolumeSource, serde_json::Value),
    }

    let has_eastmoney_session =
        lianghua_app_market::volume_ratio::volume_ratio_session_fetch("eastmoney")
            .ok()
            .flatten()
            .is_some();
    let mut primary = vec![
        DetailIntradaySource::Tencent,
        DetailIntradaySource::Provider(IntradayVolumeSource::Tonghuashun),
    ];
    if normalized_ts_code.ends_with(".SH") {
        primary.push(DetailIntradaySource::Provider(IntradayVolumeSource::Sse));
    } else if normalized_ts_code.ends_with(".SZ") {
        primary.push(DetailIntradaySource::Provider(IntradayVolumeSource::Szse));
    }
    if has_eastmoney_session {
        primary.push(DetailIntradaySource::Eastmoney);
    }
    let start = INTRADAY_SOURCE_SEQUENCE.fetch_add(1, Ordering::Relaxed) % primary.len();
    primary.rotate_left(start);
    if !has_eastmoney_session {
        primary.push(DetailIntradaySource::Eastmoney);
    }

    let mut errors = Vec::new();
    let mut selected = None;
    for source in primary {
        let fetched = match source {
            DetailIntradaySource::Tencent => {
                fetch_tencent_intraday_text(&http, &normalized_ts_code).and_then(|raw| {
                    let mut intraday = parse_tencent_intraday_text(&raw, &normalized_ts_code)?;
                    intraday.source = "tencent";
                    Ok((FetchedIntradayRaw::TencentText(raw), intraday))
                })
            }
            DetailIntradaySource::Eastmoney => {
                lianghua_app_market::volume_ratio::fetch_eastmoney_intraday_text(
                    &http,
                    &normalized_ts_code,
                )
                .and_then(|raw| normalize_eastmoney_intraday_text(&raw, &normalized_ts_code))
                .and_then(|raw| {
                    let mut intraday = parse_tencent_intraday_text(&raw, &normalized_ts_code)?;
                    intraday.source = "eastmoney";
                    Ok((FetchedIntradayRaw::TencentText(raw), intraday))
                })
            }
            DetailIntradaySource::Provider(provider) => {
                let json = if matches!(provider, IntradayVolumeSource::Tonghuashun) {
                    match lianghua_app_market::volume_ratio::volume_ratio_session_fetch(
                        "tonghuashun",
                    ) {
                        Ok(Some(fetch)) => fetch(&normalized_ts_code).and_then(|raw| {
                            serde_json::from_str(&raw)
                                .map_err(|_| "同花顺分时响应格式异常".to_string())
                        }),
                        _ => fetch_intraday_json_from_source(&http, provider, &normalized_ts_code),
                    }
                } else {
                    fetch_intraday_json_from_source(&http, provider, &normalized_ts_code)
                };
                json.and_then(|value| {
                    let intraday =
                        parse_intraday_from_source(&value, provider, &normalized_ts_code)?;
                    Ok((FetchedIntradayRaw::SourceJson(provider, value), intraday))
                })
            }
        };
        match fetched.and_then(|(raw, intraday)| {
            if intraday.points.is_empty() {
                return Err("分时响应为空".to_string());
            }
            Ok((raw, intraday))
        }) {
            Ok(data) => {
                selected = Some(data);
                break;
            }
            Err(error) => errors.push(error),
        }
    }
    let (raw, mut intraday) = selected.ok_or_else(|| errors.join("；"))?;
    let volume_ratio = load_volume_ratio_averages(
        &source_path,
        &intraday.trade_date,
        Some(&normalized_ts_code),
    )
    .and_then(|averages| {
        let average = averages
            .get(&normalized_ts_code)
            .copied()
            .ok_or_else(|| "该股票缺少前五个交易日的完整成交量基准".to_string())?;
        match &raw {
            FetchedIntradayRaw::TencentText(text) => {
                parse_tencent_volume_ratio(text, &normalized_ts_code, average)
            }
            FetchedIntradayRaw::SourceJson(provider, value) => {
                parse_volume_ratio_from_source(value, *provider, &normalized_ts_code, average)
            }
        }
    });
    match volume_ratio {
        Ok(data) => intraday.volume_ratio_points = data.points,
        Err(error) => intraday.volume_ratio_error = Some(error),
    }
    Ok(intraday)
}

pub fn build_stock_detail_realtime_from_quote_map(
    source_path: String,
    normalized_ts_code: String,
    chart_window_days: Option<u32>,
    quote_map: HashMap<String, crate::crawler::SinaQuote>,
    fetch_meta: RealtimeFetchMeta,
) -> Result<StockDetailRealtimeData, String> {
    let source_conn = open_source_conn(&source_path)?;
    let quote = quote_map
        .get(&normalized_ts_code)
        .ok_or_else(|| format!("未获取到 {} 的实时行情", normalized_ts_code))?;
    let watermark_name = Some(quote.name.clone()).filter(|value| !value.trim().is_empty());
    let (kline, compiled) = query_kline_with_compiled(
        &source_conn,
        &source_path,
        &normalized_ts_code,
        chart_window_days.unwrap_or(280) as usize,
        watermark_name,
        false,
    )?;
    let (mut kline, has_database_trade_date) = merge_realtime_kline(kline, quote);
    if let Some(items) = kline.items.as_mut() {
        rerun_realtime_chart_indicators(
            &source_path,
            &normalized_ts_code,
            items,
            quote.pre_close,
            &compiled,
        )?;
    }

    Ok(StockDetailRealtimeData {
        ts_code: normalized_ts_code,
        refreshed_at: fetch_meta.refreshed_at,
        quote_trade_date: fetch_meta.quote_trade_date,
        quote_time: fetch_meta.quote_time,
        has_database_trade_date,
        kline,
    })
}

#[cfg(test)]
mod tests {
    use std::{
        fs,
        time::{SystemTime, UNIX_EPOCH},
    };

    use duckdb::{Connection, params};

    use super::*;

    #[test]
    fn detail_cyq_loads_bounded_windows_for_both_models() {
        let source_dir = unique_temp_dir("details_cyq_window");
        fs::create_dir_all(&source_dir).unwrap();
        let source_path = source_dir.to_str().unwrap();
        crate::data::cyq_chen_data::init_cyq_chen_db(&cyq_chen_db_path(source_path)).unwrap();
        let conn = Connection::open(cyq_chen_db_path(source_path)).unwrap();
        conn.execute_batch(&format!(
            r#"
            INSERT INTO cyq_chen_snapshot
                (ts_code, trade_date, adj_type, close, min_price, max_price,
                 main_total, retail_total)
            SELECT '000001.SZ', strftime(DATE '2025-01-01' + i::INTEGER, '%Y%m%d'),
                   'qfq', 10, 9, 11, 20, 10 FROM range(400) t(i);
            INSERT INTO cyq_chen_bin
            SELECT ts_code, trade_date, adj_type, i::INTEGER, 9 + i, 8.5 + i, 9.5 + i,
                   10, 5, 15 FROM cyq_chen_snapshot CROSS JOIN range(2) t(i);
            ATTACH '{}' AS legacy;
            CREATE TABLE legacy.cyq_snapshot AS
            SELECT ts_code, trade_date, adj_type, 1::BIGINT AS factor, close,
                   min_price, max_price, main_total + retail_total AS total_chips, total_profit_ratio AS benefit_part,
                   percent_70_price_low, percent_70_price_high, percent_70_concentration,
                   percent_90_price_low, percent_90_price_high, percent_90_concentration
            FROM cyq_chen_snapshot;
            CREATE TABLE legacy.cyq_bin AS
            SELECT ts_code, trade_date, adj_type, bin_index, price, price_low, price_high,
                   total_chip AS chip, 0.5::DOUBLE AS chip_pct FROM cyq_chen_bin;
            DETACH legacy;
            "#,
            cyq_db_path(source_path)
                .to_string_lossy()
                .replace('\'', "''")
        ))
        .unwrap();
        drop(conn);
        for model in ["chen", "legacy"] {
            for selected_day in [None, Some(200), Some(10)] {
                let selected_date = selected_day.map(|day| {
                    (chrono::NaiveDate::from_ymd_opt(2025, 1, 1).unwrap()
                        + chrono::Duration::days(day))
                    .format("%Y%m%d")
                    .to_string()
                });
                let data = get_stock_detail_cyq(
                    source_path.to_string(),
                    "000001".into(),
                    Some(model.into()),
                    selected_date,
                )
                .unwrap();
                let selected = selected_day.unwrap_or(399) as usize;
                let expected_start =
                    chrono::NaiveDate::parse_from_str(&data.snapshots[0].trade_date, "%Y%m%d")
                        .unwrap()
                        .signed_duration_since(chrono::NaiveDate::from_ymd_opt(2025, 1, 1).unwrap())
                        .num_days() as usize;
                let expected_end = expected_start + data.snapshots.len();
                assert!(expected_start <= selected.saturating_sub(59));
                assert!(expected_end > selected);
                assert!(data.snapshots.len() <= 420);
                assert_eq!(data.has_earlier_snapshots, expected_start > 0);
                assert_eq!(data.has_later_snapshots, expected_end < 400);
                for (day, snapshot) in (expected_start..expected_end).zip(&data.snapshots) {
                    assert_eq!(
                        snapshot.trade_date,
                        (chrono::NaiveDate::from_ymd_opt(2025, 1, 1).unwrap()
                            + chrono::Duration::days(day as i64))
                        .format("%Y%m%d")
                        .to_string()
                    );
                    assert_eq!(snapshot.bins.len(), 2);
                    assert_eq!(snapshot.bins[0].chip, 15.0);
                    assert_eq!(snapshot.bins[0].chip_pct, 0.5);
                    if model == "chen" {
                        assert_eq!(snapshot.bins[0].main_chip_pct, Some(0.5));
                        assert_eq!(snapshot.bins[0].retail_chip_pct, Some(0.5));
                    }
                }
            }
        }
        fs::remove_dir_all(source_dir).unwrap();
    }

    #[test]
    fn query_kline_default_config_runs_chart_indicator_runtime() {
        let source_path = unique_temp_dir("details_chart_default");
        fs::create_dir_all(&source_path).expect("temp dir should be created");
        let conn = build_test_stock_data_conn(Some(&source_path));

        let payload = query_kline(
            &conn,
            source_path.to_str().expect("temp path should be utf8"),
            "000001.SZ",
            280,
            Some("测试股".to_string()),
        )
        .expect("kline should query");

        let items = payload.items.expect("items should exist");
        assert_eq!(items.len(), 2);

        let panels = payload.panels.expect("panels should exist");
        assert_eq!(panels.len(), 1);
        assert_eq!(panels[0].key, "price");
        assert_eq!(panels[0].role.as_deref(), Some("main"));
        assert!(
            panels[0]
                .series
                .as_ref()
                .is_some_and(|series| series.is_empty())
        );

        drop(conn);
        fs::remove_dir_all(source_path).ok();
    }

    #[test]
    fn query_kline_base_returns_candles_without_indicator_work() {
        let conn = build_test_stock_data_conn(None);
        let payload = query_kline_base(&conn, "000001.SZ", 280, Some("测试股".to_string()))
            .expect("base kline should query");

        let items = payload.items.expect("items should exist");
        assert_eq!(items.len(), 2);
        assert!(items.iter().all(|item| item.indicators.is_empty()));
        assert!(payload.panels.is_none());
        assert_eq!(payload.watermark_name.as_deref(), Some("测试股"));
    }

    #[test]
    fn query_kline_external_config_overrides_default_chart_indicators() {
        let source_path = unique_temp_dir("details_chart_external");
        fs::create_dir_all(&source_path).expect("temp dir should be created");
        let conn = build_test_stock_data_conn(Some(&source_path));
        write_ma2_chart_config(&source_path);

        let payload = query_kline(
            &conn,
            source_path.to_str().expect("temp path should be utf8"),
            "000001.SZ",
            280,
            None,
        )
        .expect("kline should query");

        let items = payload.items.expect("items should exist");
        assert_eq!(
            items[0].indicators.get("ma2"),
            Some(&serde_json::Value::Null)
        );
        assert_eq!(
            items[1].indicators.get("ma2"),
            Some(&serde_json::json!(10.5))
        );

        let panels = payload.panels.expect("panels should exist");
        assert_eq!(panels.len(), 1);
        assert_eq!(
            panels[0].series.as_ref().map(|series| series
                .iter()
                .map(|row| row.key.as_str())
                .collect::<Vec<_>>()),
            Some(vec!["ma2"])
        );

        drop(conn);
        fs::remove_dir_all(source_path).ok();
    }

    #[test]
    fn query_kline_chart_indicators_inject_similarity_cyq_and_null_legacy_rank_score() {
        let source_path = unique_temp_dir("details_chart_injected_fields");
        fs::create_dir_all(&source_path).expect("temp dir should be created");
        let source_str = source_path.to_str().expect("temp path should be utf8");
        let conn = build_test_stock_data_conn(Some(&source_path));

        let sim_conn =
            Connection::open(crate::data::similarity_db_path(source_str)).expect("similarity db");
        sim_conn
            .execute_batch(
                r#"
                CREATE TABLE strategy_trigger_similarity_active_config (
                    id INTEGER,
                    algorithm_version VARCHAR
                );
                CREATE TABLE strategy_trigger_similarity_summary (
                    trade_date VARCHAR,
                    ts_code VARCHAR,
                    rank BIGINT
                );
                "#,
            )
            .expect("similarity tables should be created");
        sim_conn
            .execute(
                "INSERT INTO strategy_trigger_similarity_active_config VALUES (1, ?)",
                params![crate::data::SIMILARITY_ALGORITHM_VERSION],
            )
            .expect("active config should insert");
        sim_conn
            .execute(
                "INSERT INTO strategy_trigger_similarity_summary VALUES (?, ?, ?), (?, ?, ?)",
                params![
                    "20240101",
                    "000001.SZ",
                    11_i64,
                    "20240102",
                    "000001.SZ",
                    7_i64
                ],
            )
            .expect("similarity rows should insert");
        drop(sim_conn);

        let cyq_conn = Connection::open(cyq_chen_db_path(source_str)).expect("cyq db");
        cyq_conn
            .execute_batch(&format!(
                "CREATE TABLE cyq_chen_meta (key VARCHAR, value VARCHAR);
                 INSERT INTO cyq_chen_meta VALUES ('feature_version', '{0}');
                 CREATE TABLE cyq_chen_snapshot (
                     ts_code VARCHAR,
                     trade_date VARCHAR,
                     adj_type VARCHAR,
                     main_total DOUBLE,
                     feature_version INTEGER
                 );
                 INSERT INTO cyq_chen_snapshot VALUES
                     ('000001.SZ', '20240101', 'qfq', 40.0, {0}),
                     ('000001.SZ', '20240102', 'qfq', 60.0, {0});",
                crate::data::cyq_chen::CYQ_CHEN_FEATURE_VERSION
            ))
            .expect("cyq rows should insert");
        drop(cyq_conn);

        fs::write(
            source_path.join("chart_indicators.toml"),
            r##"
version = 1

[[panel]]
key = "price"
label = "Price"
role = "main"
kind = "candles"

[[panel.series]]
key = "s_rank_line"
label = "SRank"
expr = "S_RANK"
kind = "line"

[[panel.series]]
key = "cyq_mt_line"
label = "CyqMt"
expr = "CYQ_MT"
kind = "line"

[[panel.series]]
key = "rank_line"
label = "Rank"
expr = "RANK"
kind = "line"

[[panel.series]]
key = "score_line"
label = "Score"
expr = "SCORE"
kind = "line"
"##,
        )
        .expect("config should be written");

        let payload =
            query_kline(&conn, source_str, "000001.SZ", 280, None).expect("kline should query");

        let items = payload.items.expect("items should exist");
        assert_eq!(
            items[0].indicators.get("s_rank_line"),
            Some(&serde_json::json!(11.0))
        );
        assert_eq!(
            items[1].indicators.get("s_rank_line"),
            Some(&serde_json::json!(7.0))
        );
        assert_eq!(
            items[0].indicators.get("cyq_mt_line"),
            Some(&serde_json::json!(40.0))
        );
        assert_eq!(
            items[1].indicators.get("cyq_mt_line"),
            Some(&serde_json::json!(60.0))
        );
        assert_eq!(
            items[0].indicators.get("rank_line"),
            Some(&serde_json::Value::Null)
        );
        assert_eq!(
            items[0].indicators.get("score_line"),
            Some(&serde_json::Value::Null)
        );
        assert_eq!(
            items[1].indicators.get("rank_line"),
            Some(&serde_json::Value::Null)
        );
        assert_eq!(
            items[1].indicators.get("score_line"),
            Some(&serde_json::Value::Null)
        );

        drop(conn);
        fs::remove_dir_all(source_path).ok();
    }

    #[test]
    fn realtime_chart_indicators_rerun_same_runtime_after_append() {
        let source_path = unique_temp_dir("details_chart_realtime");
        fs::create_dir_all(&source_path).expect("temp dir should be created");
        let conn = build_test_stock_data_conn(Some(&source_path));
        write_ma2_chart_config(&source_path);

        let (payload, compiled) = query_kline_with_compiled(
            &conn,
            source_path.to_str().expect("temp path should be utf8"),
            "000001.SZ",
            280,
            None,
            false,
        )
        .expect("kline should query");
        assert!(
            payload
                .items
                .as_ref()
                .is_some_and(|items| items.iter().all(|item| item.indicators.is_empty()))
        );
        let quote = crate::crawler::SinaQuote {
            date: "2024-01-03".to_string(),
            time: "10:00:00".to_string(),
            ts_code: "000001.SZ".to_string(),
            name: "测试股".to_string(),
            open: 11.0,
            high: 13.2,
            low: 10.8,
            pre_close: 11.0,
            price: 13.0,
            vol: 150.0,
            amount: 1500.0,
            change_pct: Some(18.18),
        };
        let (mut payload, has_database_trade_date) = merge_realtime_kline(payload, &quote);
        assert!(!has_database_trade_date);
        let items = payload.items.as_mut().expect("items should exist");

        rerun_realtime_chart_indicators(
            source_path.to_str().expect("temp path should be utf8"),
            "000001.SZ",
            items,
            quote.pre_close,
            &compiled,
        )
        .expect("realtime chart indicators should rerun");

        let latest = items.last().expect("latest row should exist");
        assert_eq!(latest.trade_date, "20240103");
        assert_eq!(latest.indicators.get("ma2"), Some(&serde_json::json!(12.0)));

        drop(conn);
        fs::remove_dir_all(source_path).ok();
    }

    #[test]
    fn realtime_chart_indicators_can_use_ind_toml_outputs() {
        let source_path = unique_temp_dir("details_chart_realtime_ind_toml");
        fs::create_dir_all(&source_path).expect("temp dir should be created");
        let conn = build_test_stock_data_conn(Some(&source_path));
        fs::write(
            source_path.join("ind.toml"),
            r#"
version = 1

[[ind]]
name = "BASE"
expr = "MA(C, 2)"
prec = 2

[[ind]]
name = "SIDE_EFFECT"
expr = "HELPER := BASE; HELPER"
prec = 2

[[ind]]
name = "J"
expr = "SIDE_EFFECT"
prec = 2
"#,
        )
        .expect("ind config should be written");
        fs::write(
            source_path.join("chart_indicators.toml"),
            r##"
version = 1

[[panel]]
key = "price"
label = "Price"
role = "main"
kind = "candles"

[[panel.series]]
key = "j_line"
label = "J"
expr = "J"
kind = "line"

[[panel.tooltip]]
key = "s_rank"
expr = "S_RANK"
"##,
        )
        .expect("config should be written");

        let (payload, compiled) = query_kline_with_compiled(
            &conn,
            source_path.to_str().expect("temp path should be utf8"),
            "000001.SZ",
            280,
            None,
            false,
        )
        .expect("kline should query");
        let quote = crate::crawler::SinaQuote {
            date: "2024-01-03".to_string(),
            time: "10:00:00".to_string(),
            ts_code: "000001.SZ".to_string(),
            name: "测试股".to_string(),
            open: 11.0,
            high: 13.2,
            low: 10.8,
            pre_close: 11.0,
            price: 13.0,
            vol: 150.0,
            amount: 1500.0,
            change_pct: Some(18.18),
        };
        let (mut payload, has_database_trade_date) = merge_realtime_kline(payload, &quote);
        assert!(!has_database_trade_date);
        let items = payload.items.as_mut().expect("items should exist");

        rerun_realtime_chart_indicators(
            source_path.to_str().expect("temp path should be utf8"),
            "000001.SZ",
            items,
            quote.pre_close,
            &compiled,
        )
        .expect("realtime chart indicators should rerun");

        let latest = items.last().expect("latest row should exist");
        assert_eq!(latest.trade_date, "20240103");
        assert_eq!(
            latest.indicators.get("j_line"),
            Some(&serde_json::json!(12.0))
        );
        assert_eq!(
            latest.indicators.get("__tooltip_price_s_rank"),
            Some(&serde_json::Value::Null)
        );

        drop(conn);
        fs::remove_dir_all(source_path).ok();
    }

    fn write_ma2_chart_config(source_path: &std::path::Path) {
        fs::write(
            source_path.join("chart_indicators.toml"),
            r##"
version = 1

[[panel]]
key = "price"
label = "Price"
role = "main"
kind = "candles"

[[panel.series]]
key = "ma2"
label = "MA2"
expr = "MA(C, 2)"
kind = "line"
"##,
        )
        .expect("config should be written");
    }

    fn build_test_stock_data_conn(source_path: Option<&std::path::Path>) -> Connection {
        let conn = match source_path {
            Some(dir) => Connection::open(source_db_path(dir.to_str().expect("utf8 path")))
                .expect("test stock_data db should open"),
            None => Connection::open_in_memory().expect("in-memory db should open"),
        };
        conn.execute_batch(
            r#"
            CREATE TABLE stock_data (
                ts_code TEXT,
                adj_type TEXT,
                trade_date TEXT,
                open DOUBLE,
                high DOUBLE,
                low DOUBLE,
                close DOUBLE,
                vol DOUBLE,
                amount DOUBLE,
                pre_close DOUBLE,
                change DOUBLE,
                pct_chg DOUBLE,
                tor DOUBLE,
                brick DOUBLE,
                j DOUBLE,
                duokong_short DOUBLE,
                duokong_long DOUBLE,
                bupiao_short DOUBLE,
                bupiao_long DOUBLE,
                VOL_SIGMA DOUBLE
            );
            INSERT INTO stock_data VALUES
                ('000001.SZ', 'qfq', '20240101', 9.0, 10.5, 8.8, 10.0, 100.0, 1000.0, 9.5, 0.5, 5.0, 1.1, 1.0, 20.0, 9.5, 9.0, 8.5, 8.0, 0.5),
                ('000001.SZ', 'qfq', '20240102', 10.0, 11.5, 9.8, 11.0, 120.0, 1200.0, 10.0, 1.0, 10.0, 1.2, 2.0, 30.0, 10.5, 9.8, 8.8, 8.2, 0.7);
            "#,
        )
        .expect("test table should be created");
        match source_path {
            Some(dir) => {
                drop(conn);
                open_source_conn(dir.to_str().expect("utf8 path"))
                    .expect("readonly test stock_data db should open")
            }
            None => conn,
        }
    }

    fn unique_temp_dir(prefix: &str) -> std::path::PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system time should be after epoch")
            .as_nanos();
        std::env::temp_dir().join(format!("{prefix}_{nanos}"))
    }
}
