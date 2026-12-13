use lianghua_model::resource::MemoryCache;
use std::{
    collections::{HashMap, HashSet},
    fs,
    path::{Path, PathBuf},
    sync::{Arc, Mutex, OnceLock},
    time::UNIX_EPOCH,
};

use serde::{Deserialize, Serialize};

use crate::{
    data::RowData,
    expr::{
        eval::{Runtime, Value},
        parser::Stmts,
        validation::expression_input_identifiers,
    },
};

pub const CHART_INDICATORS_FILE_NAME: &str = "chart_indicators.toml";

static CHART_INDICATOR_COMPILE_CACHE: OnceLock<
    Mutex<MemoryCache<ChartIndicatorCacheKey, CompiledChartIndicatorConfig>>,
> = OnceLock::new();

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq)]
pub struct ChartIndicatorConfig {
    pub version: u32,
    #[serde(rename = "panel")]
    pub panels: Vec<ChartPanelConfig>,
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq)]
pub struct ChartPanelConfig {
    pub key: String,
    pub label: String,
    pub role: ChartPanelRole,
    pub kind: ChartPanelKind,
    #[serde(default, rename = "series")]
    pub series: Vec<ChartSeriesConfig>,
    #[serde(default, rename = "marker")]
    pub markers: Vec<ChartMarkerConfig>,
    #[serde(default, rename = "tooltip")]
    pub tooltips: Vec<ChartTooltipConfig>,
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq)]
pub struct ChartSeriesConfig {
    pub key: String,
    pub label: Option<String>,
    pub expr: String,
    pub kind: ChartSeriesKind,
    pub color: Option<String>,
    #[serde(default)]
    pub color_when: Vec<ChartColorRule>,
    pub line_width: Option<f64>,
    pub opacity: Option<f64>,
    pub base_value: Option<f64>,
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq)]
pub struct ChartMarkerConfig {
    pub key: String,
    pub label: Option<String>,
    pub when: String,
    pub y: Option<String>,
    pub kind: Option<ChartMarkerKind>,
    pub position: Option<ChartMarkerPosition>,
    pub shape: Option<ChartMarkerShape>,
    pub color: Option<String>,
    pub text: Option<String>,
    pub line_style: Option<ChartMarkerLineStyle>,
    pub line_width: Option<f64>,
    pub opacity: Option<f64>,
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq)]
pub struct ChartTooltipConfig {
    pub key: String,
    pub label: Option<String>,
    pub expr: String,
    pub format: Option<ChartTooltipFormat>,
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq)]
pub struct ChartColorRule {
    pub when: String,
    pub color: String,
}

#[derive(Debug, Clone)]
pub struct CompiledChartIndicatorConfig {
    pub panels: Vec<CompiledChartPanel>,
    pub database_indicator_columns: Vec<String>,
    pub runtime_input_fields: HashSet<String>,
}

#[derive(Debug, Clone)]
pub struct CompiledChartPanel {
    pub key: String,
    pub label: String,
    pub role: ChartPanelRole,
    pub kind: ChartPanelKind,
    pub series: Vec<CompiledChartSeries>,
    pub markers: Vec<CompiledChartMarker>,
    pub tooltips: Vec<CompiledChartTooltip>,
}

#[derive(Debug, Clone)]
pub struct CompiledChartSeries {
    pub key: String,
    pub expr: Stmts,
    pub render: ChartSeriesRenderConfig,
    pub color_rules: Vec<CompiledChartColorRule>,
}

#[derive(Debug, Clone)]
pub struct CompiledChartMarker {
    pub key: String,
    pub when_key: String,
    pub when_expr: Stmts,
    pub y_key: Option<String>,
    pub render: ChartMarkerRenderConfig,
}

#[derive(Debug, Clone)]
pub struct CompiledChartTooltip {
    pub key: String,
    pub value_key: String,
    pub expr: Stmts,
    pub render: ChartTooltipRenderConfig,
}

#[derive(Debug, Clone)]
pub struct CompiledChartColorRule {
    pub when_key: String,
    pub when_expr: Stmts,
    pub color: String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ChartSeriesRenderConfig {
    pub label: Option<String>,
    pub kind: ChartSeriesKind,
    pub color: Option<String>,
    pub line_width: Option<f64>,
    pub opacity: Option<f64>,
    pub base_value: Option<f64>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ChartMarkerRenderConfig {
    pub label: Option<String>,
    pub kind: Option<ChartMarkerKind>,
    pub position: Option<ChartMarkerPosition>,
    pub shape: Option<ChartMarkerShape>,
    pub color: Option<String>,
    pub text: Option<String>,
    pub line_style: Option<ChartMarkerLineStyle>,
    pub line_width: Option<f64>,
    pub opacity: Option<f64>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ChartTooltipRenderConfig {
    pub label: Option<String>,
    pub format: Option<ChartTooltipFormat>,
}

#[derive(Debug, Clone)]
pub struct ChartIndicatorExecution {
    pub values: HashMap<String, Vec<serde_json::Value>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct ChartIndicatorCacheKey {
    config_path: PathBuf,
    file_stamp: ChartIndicatorFileStamp,
    db_columns: Option<Vec<String>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum ChartIndicatorFileStamp {
    Missing,
    File { len: u64, modified_millis: u128 },
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ChartPanelRole {
    Main,
    Sub,
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ChartPanelKind {
    Candles,
    Line,
    Bar,
    Brick,
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ChartSeriesKind {
    Line,
    Bar,
    Histogram,
    Area,
    Band,
    Brick,
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ChartMarkerKind {
    Symbol,
    VerticalLine,
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ChartMarkerPosition {
    Above,
    Below,
    Value,
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ChartMarkerShape {
    Dot,
    TriangleUp,
    TriangleDown,
    Flag,
    Square,
    Diamond,
    Star,
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ChartMarkerLineStyle {
    Solid,
    Dashed,
    Dotted,
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ChartTooltipFormat {
    Number,
    Percent,
    Ratio,
}

pub fn chart_indicator_config_path(source_path: impl AsRef<Path>) -> PathBuf {
    source_path.as_ref().join(CHART_INDICATORS_FILE_NAME)
}

pub fn default_chart_indicator_config() -> ChartIndicatorConfig {
    ChartIndicatorConfig {
        version: 1,
        panels: vec![ChartPanelConfig {
            key: "price".to_string(),
            label: "主K".to_string(),
            role: ChartPanelRole::Main,
            kind: ChartPanelKind::Candles,
            series: Vec::new(),
            markers: Vec::new(),
            tooltips: vec![
                ChartTooltipConfig {
                    key: "change_pct".to_string(),
                    label: Some("涨幅".to_string()),
                    expr: "DIV(C - REF(C, 1), REF(C, 1)) * 100".to_string(),
                    format: Some(ChartTooltipFormat::Percent),
                },
                ChartTooltipConfig {
                    key: "turnover".to_string(),
                    label: Some("换手".to_string()),
                    expr: "TOR".to_string(),
                    format: Some(ChartTooltipFormat::Percent),
                },
                ChartTooltipConfig {
                    key: "close".to_string(),
                    label: Some("C".to_string()),
                    expr: "C".to_string(),
                    format: Some(ChartTooltipFormat::Number),
                },
                ChartTooltipConfig {
                    key: "open".to_string(),
                    label: Some("O".to_string()),
                    expr: "O".to_string(),
                    format: Some(ChartTooltipFormat::Number),
                },
                ChartTooltipConfig {
                    key: "high".to_string(),
                    label: Some("H".to_string()),
                    expr: "H".to_string(),
                    format: Some(ChartTooltipFormat::Number),
                },
                ChartTooltipConfig {
                    key: "low".to_string(),
                    label: Some("L".to_string()),
                    expr: "L".to_string(),
                    format: Some(ChartTooltipFormat::Number),
                },
            ],
        }],
    }
}

pub fn normalize_chart_indicator_config(config: &ChartIndicatorConfig) -> ChartIndicatorConfig {
    let mut normalized = config.clone();
    let main_count = normalized
        .panels
        .iter()
        .filter(|panel| panel.role == ChartPanelRole::Main)
        .count();

    if main_count == 0 {
        let mut default_config = default_chart_indicator_config();
        normalized.panels.insert(0, default_config.panels.remove(0));
    }

    for panel in &mut normalized.panels {
        if panel.role == ChartPanelRole::Main {
            panel.kind = ChartPanelKind::Candles;
        } else if panel
            .series
            .iter()
            .any(|series| series.kind == ChartSeriesKind::Brick)
        {
            panel.kind = ChartPanelKind::Brick;
        } else if panel
            .series
            .iter()
            .any(|series| series.kind == ChartSeriesKind::Bar)
        {
            panel.kind = ChartPanelKind::Bar;
        } else {
            panel.kind = ChartPanelKind::Line;
        }
    }

    normalized
}

pub fn parse_chart_indicator_config(text: &str) -> Result<ChartIndicatorConfig, String> {
    let config: ChartIndicatorConfig =
        toml::from_str(text).map_err(|error| format!("parse chart indicators failed: {error}"))?;
    let config = normalize_chart_indicator_config(&config);
    validate_chart_indicator_config(&config)?;
    Ok(config)
}

pub fn load_chart_indicator_config(
    source_path: impl AsRef<Path>,
) -> Result<ChartIndicatorConfig, String> {
    let path = chart_indicator_config_path(source_path);
    if !path.exists() {
        let config = default_chart_indicator_config();
        validate_chart_indicator_config(&config)?;
        return Ok(config);
    }
    if !path.is_file() {
        return Err(format!(
            "chart indicator config path is not a file: {}",
            path.display()
        ));
    }

    let text = fs::read_to_string(&path).map_err(|error| {
        format!(
            "read chart indicator config failed: {}, {error}",
            path.display()
        )
    })?;
    parse_chart_indicator_config(&text)
}

pub fn load_compiled_chart_indicator_config(
    source_path: impl AsRef<Path>,
    available_db_columns: Option<&HashSet<String>>,
) -> Result<CompiledChartIndicatorConfig, String> {
    let source_path = source_path.as_ref();
    let mut columns = available_db_columns.cloned();
    if let Some(columns) = &mut columns {
        columns.extend(
            crate::data::panel::configured_fields(
                source_path.to_str().ok_or("数据路径不是UTF-8")?,
            )?
            .into_iter()
            .map(|(name, _)| name),
        );
    }
    let available_db_columns = columns.as_ref();
    let config_path = chart_indicator_config_path(source_path);
    let cache_key = ChartIndicatorCacheKey {
        file_stamp: (|path: &Path| -> Result<ChartIndicatorFileStamp, String> {
            if !path.exists() {
                return Ok(ChartIndicatorFileStamp::Missing);
            }
            if !path.is_file() {
                return Err(format!(
                    "chart indicator config path is not a file: {}",
                    path.display()
                ));
            }

            let metadata = fs::metadata(path).map_err(|error| {
                format!(
                    "read chart indicator config metadata failed: {}, {error}",
                    path.display()
                )
            })?;
            let modified_millis = metadata
                .modified()
                .ok()
                .and_then(|modified| modified.duration_since(UNIX_EPOCH).ok())
                .map(|duration| duration.as_millis())
                .unwrap_or(0);

            Ok(ChartIndicatorFileStamp::File {
                len: metadata.len(),
                modified_millis,
            })
        })(&config_path)?,
        config_path,
        db_columns: available_db_columns.map(|columns: &HashSet<String>| -> Vec<String> {
            let mut columns = columns
                .iter()
                .map(|column| column.to_string())
                .collect::<Vec<_>>();
            columns.sort();
            columns
        }),
    };

    let cache = CHART_INDICATOR_COMPILE_CACHE.get_or_init(|| Mutex::new(MemoryCache::default()));
    if let Some(compiled) = cache
        .lock()
        .map_err(|_| "chart indicator compile cache poisoned".to_string())?
        .get(&cache_key)
        .cloned()
    {
        return Ok(compiled);
    }

    let config = load_chart_indicator_config(source_path)?;
    let compiled = compile_chart_indicator_config(&config, available_db_columns)?;
    let bytes = std::fs::metadata(&cache_key.config_path)
        .map_or(4096, |m| m.len())
        .saturating_mul(16);
    cache
        .lock()
        .map_err(|_| "chart indicator compile cache poisoned".to_string())?
        .insert(cache_key, compiled.clone(), bytes);

    Ok(compiled)
}

pub fn validate_chart_indicator_config(config: &ChartIndicatorConfig) -> Result<(), String> {
    if config.version != 1 {
        return Err(format!(
            "unsupported chart indicator config version: {}",
            config.version
        ));
    }

    let mut panel_keys = HashSet::new();
    let mut series_keys = HashSet::new();
    let mut main_count = 0usize;

    for panel in &config.panels {
        validate_key("panel.key", &panel.key)?;
        if !panel_keys.insert(panel.key.as_str()) {
            return Err(format!("duplicate panel.key: {}", panel.key));
        }
        if panel.role == ChartPanelRole::Main {
            main_count += 1;
            if panel.kind != ChartPanelKind::Candles {
                return Err(format!("main panel must use candles kind: {}", panel.key));
            }
        }

        let mut panel_marker_keys = HashSet::new();
        let mut panel_tooltip_keys = HashSet::new();
        for series in &panel.series {
            validate_key("series.key", &series.key)?;
            if !series_keys.insert(series.key.as_str()) {
                return Err(format!("duplicate series.key: {}", series.key));
            }
            if let Some(color) = series.color.as_deref() {
                validate_color(
                    &format!("panel.{}.series.{}.color", panel.key, series.key),
                    color,
                )?;
            }
            for (index, rule) in series.color_when.iter().enumerate() {
                validate_color(
                    &format!(
                        "panel.{}.series.{}.color_when[{}].color",
                        panel.key, series.key, index
                    ),
                    &rule.color,
                )?;
            }
        }

        for marker in &panel.markers {
            validate_key("marker.key", &marker.key)?;
            if !panel_marker_keys.insert(marker.key.as_str()) {
                return Err(format!(
                    "duplicate marker.key in panel {}: {}",
                    panel.key, marker.key
                ));
            }
            if let Some(color) = marker.color.as_deref() {
                validate_color(
                    &format!("panel.{}.marker.{}.color", panel.key, marker.key),
                    color,
                )?;
            }
            if let Some(line_width) = marker.line_width {
                if !line_width.is_finite() || !(0.5..=6.0).contains(&line_width) {
                    return Err(format!(
                        "panel.{}.marker.{}.line_width must be between 0.5 and 6",
                        panel.key, marker.key
                    ));
                }
            }
            if let Some(opacity) = marker.opacity {
                if !opacity.is_finite() || !(0.0..=1.0).contains(&opacity) {
                    return Err(format!(
                        "panel.{}.marker.{}.opacity must be between 0 and 1",
                        panel.key, marker.key
                    ));
                }
            }
        }

        for tooltip in &panel.tooltips {
            validate_key("tooltip.key", &tooltip.key)?;
            if !panel_tooltip_keys.insert(tooltip.key.as_str()) {
                return Err(format!(
                    "duplicate tooltip.key in panel {}: {}",
                    panel.key, tooltip.key
                ));
            }
            if tooltip.expr.trim().is_empty() {
                return Err(format!(
                    "panel.{}.tooltip.{}.expr must not be empty",
                    panel.key, tooltip.key
                ));
            }
        }

        (|panel: &ChartPanelConfig| -> Result<(), String> {
            if panel.role == ChartPanelRole::Main {
                for series in &panel.series {
                    if series.kind != ChartSeriesKind::Line {
                        return Err(format!(
                            "main panel {} only supports line overlay series: {}",
                            panel.key, series.key
                        ));
                    }
                }
                return Ok(());
            }

            let brick_count = panel
                .series
                .iter()
                .filter(|series| series.kind == ChartSeriesKind::Brick)
                .count();
            if brick_count > 0 {
                if panel.series.len() != 1 || brick_count != 1 {
                    return Err(format!(
                        "brick series in panel {} must be the only series",
                        panel.key
                    ));
                }
                return Ok(());
            }

            for series in &panel.series {
                if !matches!(series.kind, ChartSeriesKind::Bar | ChartSeriesKind::Line) {
                    return Err(format!(
                        "sub panel {} does not support {:?} series: {}",
                        panel.key, series.kind, series.key
                    ));
                }
            }

            Ok(())
        })(panel)?;
    }

    if main_count != 1 {
        return Err(format!(
            "chart indicator config must contain exactly one main panel, got {main_count}"
        ));
    }

    Ok(())
}

pub fn compile_chart_indicator_config(
    config: &ChartIndicatorConfig,
    available_db_columns: Option<&HashSet<String>>,
) -> Result<CompiledChartIndicatorConfig, String> {
    let config = normalize_chart_indicator_config(config);
    validate_chart_indicator_config(&config)?;

    let db_column_lookup =
        available_db_columns.map(|columns: &HashSet<String>| -> HashMap<String, String> {
            columns
                .iter()
                .map(|column| (normalize_identifier(column), column.clone()))
                .collect()
        });
    let all_series_keys = (|config: &ChartIndicatorConfig| -> HashSet<String> {
        config
            .panels
            .iter()
            .flat_map(|panel| panel.series.iter())
            .map(|series| normalize_identifier(&series.key))
            .collect()
    })(&config);
    let mut available_series_keys = HashSet::new();
    let mut database_indicator_columns = HashSet::new();
    let mut runtime_input_fields = HashSet::new();
    let mut compiled_panels = Vec::with_capacity(config.panels.len());

    for panel in &config.panels {
        let mut compiled_series = Vec::with_capacity(panel.series.len());
        for series in &panel.series {
            let expr = compile_expression(
                &series.expr,
                &format!("panel.{}.series.{}.expr", panel.key, series.key),
            )?;
            collect_database_dependencies(
                &expr,
                &format!("panel.{}.series.{}.expr", panel.key, series.key),
                &all_series_keys,
                &available_series_keys,
                db_column_lookup.as_ref(),
                &mut database_indicator_columns,
                &mut runtime_input_fields,
            )?;

            let series_key = normalize_identifier(&series.key);
            available_series_keys.insert(series_key);

            let mut compiled_color_rules = Vec::with_capacity(series.color_when.len());
            for (index, rule) in series.color_when.iter().enumerate() {
                let when_expr = compile_expression(
                    &rule.when,
                    &format!(
                        "panel.{}.series.{}.color_when[{}].when",
                        panel.key, series.key, index
                    ),
                )?;
                collect_database_dependencies(
                    &when_expr,
                    &format!(
                        "panel.{}.series.{}.color_when[{}].when",
                        panel.key, series.key, index
                    ),
                    &all_series_keys,
                    &available_series_keys,
                    db_column_lookup.as_ref(),
                    &mut database_indicator_columns,
                    &mut runtime_input_fields,
                )?;
                compiled_color_rules.push(CompiledChartColorRule {
                    when_key: format!("__color_{}_{}_{}", panel.key, series.key, index),
                    when_expr,
                    color: rule.color.clone(),
                });
            }

            compiled_series.push(CompiledChartSeries {
                key: series.key.clone(),
                expr,
                render: ChartSeriesRenderConfig {
                    label: series.label.clone(),
                    kind: series.kind,
                    color: series.color.clone(),
                    line_width: series.line_width,
                    opacity: series.opacity,
                    base_value: series.base_value,
                },
                color_rules: compiled_color_rules,
            });
        }

        let mut compiled_markers = Vec::with_capacity(panel.markers.len());
        for marker in &panel.markers {
            let when_expr = compile_expression(
                &marker.when,
                &format!("panel.{}.marker.{}.when", panel.key, marker.key),
            )?;
            collect_database_dependencies(
                &when_expr,
                &format!("panel.{}.marker.{}.when", panel.key, marker.key),
                &all_series_keys,
                &available_series_keys,
                db_column_lookup.as_ref(),
                &mut database_indicator_columns,
                &mut runtime_input_fields,
            )?;
            let is_vertical_line = marker.kind == Some(ChartMarkerKind::VerticalLine);
            if !is_vertical_line && let Some(y_key) = marker.y.as_deref() {
                (|y_key: &str,
                  path: &str,
                  all_series_keys: &HashSet<String>,
                  available_series_keys: &HashSet<String>,
                  db_column_lookup: Option<&HashMap<String, String>>,
                  database_indicator_columns: &mut HashSet<String>|
                 -> Result<(), String> {
                    validate_key(path, y_key)?;
                    let normalized = normalize_identifier(y_key);
                    if is_base_runtime_key(&normalized) {
                        runtime_input_fields.insert(normalized);
                        return Ok(());
                    }
                    if available_series_keys.contains(&normalized) {
                        return Ok(());
                    }
                    if let Some(db_dependency) = injected_runtime_db_dependency(&normalized) {
                        if let Some(db_column_lookup) = db_column_lookup {
                            if let Some(column) = db_column_lookup.get(db_dependency) {
                                database_indicator_columns.insert(column.clone());
                            }
                        }
                        return Ok(());
                    }
                    if is_injected_runtime_key(&normalized) {
                        runtime_input_fields.insert(normalized);
                        return Ok(());
                    }
                    if let Some(db_column_lookup) = db_column_lookup {
                        if let Some(column) = db_column_lookup.get(&normalized) {
                            database_indicator_columns.insert(column.clone());
                            runtime_input_fields.insert(normalized);
                            return Ok(());
                        }
                        if all_series_keys.contains(&normalized) {
                            return Err(format!(
                                "{path} references series `{y_key}` before it is declared"
                            ));
                        }
                        return Err(format!(
                            "{path} references unknown database indicator column `{y_key}`"
                        ));
                    }

                    database_indicator_columns.insert(y_key.to_string());
                    runtime_input_fields.insert(normalized);
                    Ok(())
                })(
                    y_key,
                    &format!("panel.{}.marker.{}.y", panel.key, marker.key),
                    &all_series_keys,
                    &available_series_keys,
                    db_column_lookup.as_ref(),
                    &mut database_indicator_columns,
                )?;
            }
            compiled_markers.push(CompiledChartMarker {
                key: marker.key.clone(),
                when_key: format!("__marker_{}_{}", panel.key, marker.key),
                when_expr,
                y_key: if is_vertical_line {
                    None
                } else {
                    marker.y.clone()
                },
                render: ChartMarkerRenderConfig {
                    label: marker.label.clone(),
                    kind: marker.kind,
                    position: marker.position,
                    shape: marker.shape,
                    color: marker.color.clone(),
                    text: marker.text.clone(),
                    line_style: marker.line_style,
                    line_width: marker.line_width,
                    opacity: marker.opacity,
                },
            });
        }

        let mut compiled_tooltips = Vec::with_capacity(panel.tooltips.len());
        for tooltip in &panel.tooltips {
            let expr = compile_expression(
                &tooltip.expr,
                &format!("panel.{}.tooltip.{}.expr", panel.key, tooltip.key),
            )?;
            collect_database_dependencies(
                &expr,
                &format!("panel.{}.tooltip.{}.expr", panel.key, tooltip.key),
                &all_series_keys,
                &available_series_keys,
                db_column_lookup.as_ref(),
                &mut database_indicator_columns,
                &mut runtime_input_fields,
            )?;
            compiled_tooltips.push(CompiledChartTooltip {
                key: tooltip.key.clone(),
                value_key: format!("__tooltip_{}_{}", panel.key, tooltip.key),
                expr,
                render: ChartTooltipRenderConfig {
                    label: tooltip.label.clone(),
                    format: tooltip.format,
                },
            });
        }

        compiled_panels.push(CompiledChartPanel {
            key: panel.key.clone(),
            label: panel.label.clone(),
            role: panel.role,
            kind: panel.kind,
            series: compiled_series,
            markers: compiled_markers,
            tooltips: compiled_tooltips,
        });
    }

    let mut database_indicator_columns = database_indicator_columns.into_iter().collect::<Vec<_>>();
    database_indicator_columns.sort();

    Ok(CompiledChartIndicatorConfig {
        panels: compiled_panels,
        database_indicator_columns,
        runtime_input_fields,
    })
}

pub fn execute_chart_indicator_config(
    compiled: &CompiledChartIndicatorConfig,
    row_data: RowData,
) -> Result<ChartIndicatorExecution, String> {
    let series_len = row_data.trade_dates.len();
    let mut runtime = (|row_data: RowData| -> Result<Runtime, String> {
        row_data.validate()?;
        let mut runtime = Runtime::default();

        for (name, series) in row_data.cols {
            insert_runtime_series_aliases(&mut runtime, &name, series);
        }

        insert_existing_runtime_alias(&mut runtime, "O", "OPEN");
        insert_existing_runtime_alias(&mut runtime, "H", "HIGH");
        insert_existing_runtime_alias(&mut runtime, "L", "LOW");
        insert_existing_runtime_alias(&mut runtime, "C", "CLOSE");
        insert_existing_runtime_alias(&mut runtime, "V", "VOL");

        Ok(runtime)
    })(row_data)?;
    let mut values = HashMap::new();

    for panel in &compiled.panels {
        for series in &panel.series {
            let value = runtime.eval_program(&series.expr).map_err(|error| {
                format!("chart series {} compute failed: {}", series.key, error.msg)
            })?;
            let num_series = value.into_num_series(series_len).map_err(|error| {
                format!(
                    "chart series {} result is not numeric series: {}",
                    series.key, error.msg
                )
            })?;
            values.insert(series.key.clone(), num_series_to_json_values(&num_series));
            insert_runtime_series_aliases(&mut runtime, &series.key, num_series);

            for rule in &series.color_rules {
                let value = runtime.eval_program(&rule.when_expr).map_err(|error| {
                    format!(
                        "chart color rule {} compute failed: {}",
                        rule.when_key, error.msg
                    )
                })?;
                let bool_series = Value::as_bool_series(&value, series_len).map_err(|error| {
                    format!(
                        "chart color rule {} result is not bool series: {}",
                        rule.when_key, error.msg
                    )
                })?;
                values.insert(
                    rule.when_key.clone(),
                    bool_series_to_json_values(&bool_series),
                );
            }
        }

        for marker in &panel.markers {
            let value = runtime.eval_program(&marker.when_expr).map_err(|error| {
                format!(
                    "chart marker {} compute failed: {}",
                    marker.when_key, error.msg
                )
            })?;
            let bool_series = Value::as_bool_series(&value, series_len).map_err(|error| {
                format!(
                    "chart marker {} result is not bool series: {}",
                    marker.when_key, error.msg
                )
            })?;
            values.insert(
                marker.when_key.clone(),
                bool_series_to_json_values(&bool_series),
            );

            if let Some(y_key) = marker.y_key.as_deref() {
                (|y_key: &str,
                  runtime: &Runtime,
                  series_len: usize,
                  values: &mut HashMap<String, Vec<serde_json::Value>>|
                 -> Result<(), String> {
                    if is_base_runtime_key(&normalize_identifier(y_key))
                        || values.contains_key(y_key)
                    {
                        return Ok(());
                    }

                    let value = runtime
                        .vars
                        .get(y_key)
                        .or_else(|| runtime.vars.get(&normalize_identifier(y_key)))
                        .cloned();
                    let Some(value) = value else {
                        return Ok(());
                    };
                    let num_series = Value::as_num_series(&value, series_len).map_err(|error| {
                        format!(
                            "chart marker y `{y_key}` is not numeric series: {}",
                            error.msg
                        )
                    })?;
                    values.insert(y_key.to_string(), num_series_to_json_values(&num_series));
                    Ok(())
                })(y_key, &runtime, series_len, &mut values)?;
            }
        }

        for tooltip in &panel.tooltips {
            let value = runtime.eval_program(&tooltip.expr).map_err(|error| {
                format!(
                    "chart tooltip {} compute failed: {}",
                    tooltip.value_key, error.msg
                )
            })?;
            let num_series = Value::as_num_series(&value, series_len).map_err(|error| {
                format!(
                    "chart tooltip {} result is not numeric series: {}",
                    tooltip.value_key, error.msg
                )
            })?;
            values.insert(
                tooltip.value_key.clone(),
                num_series_to_json_values(&num_series),
            );
        }
    }

    Ok(ChartIndicatorExecution { values })
}

fn insert_runtime_series_aliases(runtime: &mut Runtime, key: &str, series: Vec<Option<f64>>) {
    let value = Value::SharedNumSeries(Arc::new(series));
    let normalized = normalize_identifier(key);
    if key != normalized {
        runtime.vars.insert(key.to_string(), value.clone());
    }
    runtime.vars.insert(normalized, value);
}

fn insert_existing_runtime_alias(runtime: &mut Runtime, from: &str, to: &str) {
    if let Some(value) = runtime.vars.get(from).cloned() {
        runtime.vars.entry(to.to_string()).or_insert(value);
    }
    if let Some(value) = runtime.vars.get(to).cloned() {
        runtime.vars.entry(from.to_string()).or_insert(value);
    }
}

fn num_series_to_json_values(series: &[Option<f64>]) -> Vec<serde_json::Value> {
    series
        .iter()
        .map(|value| match value {
            Some(value) if value.is_finite() => serde_json::json!(value),
            _ => serde_json::Value::Null,
        })
        .collect()
}

fn bool_series_to_json_values(series: &[bool]) -> Vec<serde_json::Value> {
    series
        .iter()
        .map(|value| serde_json::json!(value))
        .collect()
}

fn compile_expression(expr: &str, path: &str) -> Result<Stmts, String> {
    let validator = crate::data::expr_validation::RegionValidationContext::new(
        crate::data::expr_validation::ExpressionRegion::ChartIndicator,
        None,
        None,
    );
    let (stmts, _) = validator
        .validate_expression(expr)
        .map_err(|error| format!("{path} {error}"))?;
    Ok(stmts)
}

fn collect_database_dependencies(
    stmts: &Stmts,
    path: &str,
    all_series_keys: &HashSet<String>,
    available_series_keys: &HashSet<String>,
    db_column_lookup: Option<&HashMap<String, String>>,
    database_indicator_columns: &mut HashSet<String>,
    runtime_input_fields: &mut HashSet<String>,
) -> Result<(), String> {
    let identifiers = expression_input_identifiers(stmts);
    for identifier in identifiers {
        let normalized = normalize_identifier(&identifier);
        if is_base_runtime_key(&normalized) {
            runtime_input_fields.insert(normalized);
            continue;
        }
        if let Some(db_dependency) = injected_runtime_db_dependency(&normalized) {
            if let Some(db_column_lookup) = db_column_lookup {
                if let Some(column) = db_column_lookup.get(db_dependency) {
                    database_indicator_columns.insert(column.clone());
                }
            }
            continue;
        }
        if is_injected_runtime_key(&normalized) {
            runtime_input_fields.insert(normalized);
            continue;
        }
        if available_series_keys.contains(&normalized) {
            continue;
        }
        if let Some(db_column_lookup) = db_column_lookup {
            if let Some(column) = db_column_lookup.get(&normalized) {
                database_indicator_columns.insert(column.clone());
                runtime_input_fields.insert(normalized);
                continue;
            }
            if all_series_keys.contains(&normalized) {
                return Err(format!(
                    "{path} references series `{identifier}` before it is declared"
                ));
            }
            return Err(format!(
                "{path} references unknown database indicator column `{identifier}`"
            ));
        }
        database_indicator_columns.insert(identifier);
        runtime_input_fields.insert(normalized);
    }

    Ok(())
}

fn normalize_identifier(identifier: &str) -> String {
    identifier.trim().to_ascii_uppercase()
}

fn is_injected_runtime_key(key: &str) -> bool {
    (["RANK", "SCORE", "S_RANK", "ZHANG", "TOTAL_MV_YI"]).contains(&key)
        || crate::data::chip_fields::cyq_chen_runtime_key_names().contains(&key)
        || crate::data::fundamental_fields::fundamental_runtime_key_names().contains(&key)
}

fn injected_runtime_db_dependency(key: &str) -> Option<&'static str> {
    let _ = key;
    None
}

fn is_base_runtime_key(key: &str) -> bool {
    matches!(
        key,
        "O" | "H"
            | "L"
            | "C"
            | "V"
            | "OPEN"
            | "HIGH"
            | "LOW"
            | "CLOSE"
            | "VOL"
            | "AMOUNT"
            | "PRE_CLOSE"
            | "CHANGE"
            | "PCT_CHG"
            | "TOR"
            | "TOR_R"
    )
}

fn validate_key(path: &str, key: &str) -> Result<(), String> {
    let mut chars = key.chars();
    let Some(first) = chars.next() else {
        return Err(format!("{path} cannot be empty"));
    };
    if !(first.is_ascii_alphabetic() || first == '_') {
        return Err(format!("{path} must match [A-Za-z_][A-Za-z0-9_]*: {key}"));
    }
    if !chars.all(|ch| ch.is_ascii_alphanumeric() || ch == '_') {
        return Err(format!("{path} must match [A-Za-z_][A-Za-z0-9_]*: {key}"));
    }
    Ok(())
}

fn validate_color(path: &str, color: &str) -> Result<(), String> {
    let bytes = color.as_bytes();
    if bytes.len() != 7 || bytes.first() != Some(&b'#') {
        return Err(format!("{path} must be a #RRGGBB color: {color}"));
    }
    if !bytes[1..].iter().all(|byte| byte.is_ascii_hexdigit()) {
        return Err(format!("{path} must be a #RRGGBB color: {color}"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::{
        fs,
        time::{SystemTime, UNIX_EPOCH},
    };

    use super::*;

    #[test]
    fn default_config_validates_and_covers_existing_panels() {
        let config = default_chart_indicator_config();

        validate_chart_indicator_config(&config).expect("default config should validate");

        assert_eq!(config.panels.len(), 1);
        assert_eq!(config.panels[0].key, "price");
        assert_eq!(config.panels[0].role, ChartPanelRole::Main);
        assert_eq!(config.panels[0].kind, ChartPanelKind::Candles);
        assert!(config.panels[0].series.is_empty());
        assert_eq!(config.panels[0].tooltips.len(), 6);
    }

    #[test]
    fn example_config_matches_builtin_default_config() {
        let example = r##"
version = 1

[[panel]]
key = "price"
label = "主K"
role = "main"
kind = "candles"

[[panel.tooltip]]
key = "change_pct"
label = "涨幅"
expr = "DIV(C - REF(C, 1), REF(C, 1)) * 100"
format = "percent"

[[panel.tooltip]]
key = "turnover"
label = "换手"
expr = "TOR"
format = "percent"

[[panel.tooltip]]
key = "close"
label = "C"
expr = "C"
format = "number"

[[panel.tooltip]]
key = "open"
label = "O"
expr = "O"
format = "number"

[[panel.tooltip]]
key = "high"
label = "H"
expr = "H"
format = "number"

[[panel.tooltip]]
key = "low"
label = "L"
expr = "L"
format = "number"
"##;

        let config = parse_chart_indicator_config(example).expect("example config should parse");

        assert_eq!(config, default_chart_indicator_config());
    }

    #[test]
    fn default_config_compiles_and_collects_database_dependencies() {
        let compiled = compile_chart_indicator_config(
            &default_chart_indicator_config(),
            Some(&HashSet::new()),
        )
        .expect("default config should compile");

        assert!(compiled.database_indicator_columns.is_empty());
        assert_eq!(compiled.panels.len(), 1);
        assert!(compiled.panels[0].series.is_empty());
        assert_eq!(compiled.panels[0].tooltips.len(), 6);
    }

    #[test]
    fn later_series_can_reference_previous_series_without_database_dependency() {
        let config = parse_chart_indicator_config(
            r##"
version = 1

[[panel]]
key = "price"
label = "Price"
role = "main"
kind = "candles"

[[panel.series]]
key = "ma5"
expr = "MA(C, 5)"
kind = "line"

[[panel.series]]
key = "ma5_delta"
expr = "C - ma5"
kind = "line"
"##,
        )
        .expect("config should parse");

        let compiled = compile_chart_indicator_config(&config, Some(&HashSet::new()))
            .expect("previous series reference should compile");

        assert!(compiled.database_indicator_columns.is_empty());
    }

    #[test]
    fn snapshot_fields_compile_without_stock_data_columns() {
        let mut config = default_chart_indicator_config();
        config.panels[0].tooltips[0].expr = "MA(CYQ_MT,5) + CYQ_MPR * 100".into();
        let compiled = compile_chart_indicator_config(&config, Some(&HashSet::new())).unwrap();
        assert!(compiled.runtime_input_fields.contains("CYQ_MT"));
        assert!(compiled.runtime_input_fields.contains("CYQ_MPR"));
        assert!(
            !compiled
                .database_indicator_columns
                .iter()
                .any(|key| key.starts_with("CYQ_"))
        );
    }

    #[test]
    fn snapshot_chart_reads_chip_database_and_computes_series_in_memory() {
        let directory = std::env::temp_dir().join(format!(
            "lianghua-chart-snapshot-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&directory).unwrap();
        let conn = duckdb::Connection::open(directory.join("cyq_chen.db")).unwrap();
        conn.execute_batch(&format!("CREATE TABLE cyq_chen_meta(key VARCHAR,value VARCHAR); INSERT INTO cyq_chen_meta VALUES ('feature_version','{0}'); CREATE TABLE cyq_chen_snapshot(ts_code VARCHAR,trade_date VARCHAR,adj_type VARCHAR,main_total DOUBLE,feature_version INTEGER); INSERT INTO cyq_chen_snapshot VALUES ('A','20240102','qfq',40,{0}),('A','20240103','qfq',60,{0});", crate::data::cyq_chen::CYQ_CHEN_FEATURE_VERSION)).unwrap();
        drop(conn);
        let config = parse_chart_indicator_config(
            r#"
version=1
[[panel]]
key="price"
label="价格"
role="main"
kind="candles"
[[panel]]
key="holding"
label="主力持仓"
role="sub"
kind="line"
[[panel.series]]
key="holding_pct"
expr="CYQ_MT"
kind="line"
[[panel.series]]
key="holding_ma2"
expr="MA(CYQ_MT,2)"
kind="line"
"#,
        )
        .unwrap();
        let compiled = compile_chart_indicator_config(&config, Some(&HashSet::new())).unwrap();
        let mut row = RowData {
            trade_dates: vec!["20240102".into(), "20240103".into(), "20240104".into()],
            cols: HashMap::new(),
        };
        crate::data::chip_fields::CyqChenFieldInjector::new(
            directory.to_str().unwrap(),
            &compiled.runtime_input_fields,
        )
        .inject(&mut row, "A");
        let execution = execute_chart_indicator_config(&compiled, row).unwrap();
        assert_eq!(
            execution.values["holding_pct"],
            vec![
                serde_json::json!(40.),
                serde_json::json!(60.),
                serde_json::Value::Null
            ]
        );
        assert_eq!(execution.values["holding_ma2"][1], serde_json::json!(50.));
        assert!(!directory.join("stock_data.db").exists());
        std::fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn future_series_reference_is_rejected_when_not_a_database_column() {
        let config = parse_chart_indicator_config(
            r##"
version = 1

[[panel]]
key = "price"
label = "Price"
role = "main"
kind = "candles"

[[panel.series]]
key = "ma10_delta"
expr = "C - ma10"
kind = "line"

[[panel.series]]
key = "ma10"
expr = "MA(C, 10)"
kind = "line"
"##,
        )
        .expect("config should parse");

        let error = compile_chart_indicator_config(&config, Some(&HashSet::new()))
            .expect_err("future series reference should fail");

        assert!(error.contains("panel.price.series.ma10_delta.expr"));
        assert!(error.contains("before it is declared"));
    }

    #[test]
    fn unknown_database_dependency_is_rejected_with_path() {
        let config = parse_chart_indicator_config(
            r##"
version = 1

[[panel]]
key = "price"
label = "Price"
role = "main"
kind = "candles"

[[panel.series]]
key = "mystery"
expr = "MYSTERY_COL"
kind = "line"
"##,
        )
        .expect("config should parse");

        let error = compile_chart_indicator_config(&config, Some(&HashSet::new()))
            .expect_err("unknown db column should fail");

        assert!(error.contains("panel.price.series.mystery.expr"));
        assert!(error.contains("MYSTERY_COL"));
    }

    #[test]
    fn marker_y_collects_and_exposes_database_dependency() {
        let config = parse_chart_indicator_config(
            r##"
version = 1

[[panel]]
key = "price"
label = "Price"
role = "main"
kind = "candles"

[[panel.marker]]
key = "flag_j"
when = "CROSS(C, J)"
y = "j"
shape = "flag"
"##,
        )
        .expect("config should parse");
        let compiled = compile_chart_indicator_config(
            &config,
            Some(&["J"].into_iter().map(str::to_string).collect()),
        )
        .expect("marker y dependency should compile");

        assert_eq!(compiled.database_indicator_columns, vec!["J".to_string()]);

        let execution = execute_chart_indicator_config(
            &compiled,
            RowData {
                trade_dates: vec!["20240101".to_string(), "20240102".to_string()],
                cols: HashMap::from([
                    ("C".to_string(), vec![Some(9.0), Some(11.0)]),
                    ("J".to_string(), vec![Some(10.0), Some(10.0)]),
                ]),
            },
        )
        .expect("marker should execute");

        assert_eq!(
            execution.values.get("j"),
            Some(&vec![serde_json::json!(10.0), serde_json::json!(10.0)])
        );
        assert_eq!(
            execution.values.get("__marker_price_flag_j"),
            Some(&vec![serde_json::json!(false), serde_json::json!(true)])
        );
    }

    #[test]
    fn vertical_line_marker_render_options_compile() {
        let config = parse_chart_indicator_config(
            r##"
version = 1

[[panel]]
key = "price"
label = "Price"
role = "main"
kind = "candles"

[[panel.marker]]
key = "breakout"
label = "Breakout"
when = "CROSS(C, MA(C, 5))"
y = "IGNORED_FOR_VERTICAL_LINE"
kind = "vertical_line"
color = "#7c3aed"
text = "B"
line_style = "dotted"
line_width = 2.5
opacity = 0.65
"##,
        )
        .expect("vertical line marker should parse");
        let compiled = compile_chart_indicator_config(&config, Some(&HashSet::new()))
            .expect("vertical line marker should compile");
        let marker = &compiled.panels[0].markers[0];

        assert_eq!(marker.y_key, None);
        assert_eq!(marker.render.kind, Some(ChartMarkerKind::VerticalLine));
        assert_eq!(marker.render.line_style, Some(ChartMarkerLineStyle::Dotted));
        assert_eq!(marker.render.line_width, Some(2.5));
        assert_eq!(marker.render.opacity, Some(0.65));
        assert_eq!(marker.render.text.as_deref(), Some("B"));
    }

    #[test]
    fn marker_render_ranges_are_validated() {
        let error = parse_chart_indicator_config(
            r##"
version = 1

[[panel]]
key = "price"
label = "Price"
role = "main"
kind = "candles"

[[panel.marker]]
key = "invalid"
when = "C > O"
kind = "vertical_line"
line_width = 8
opacity = 1.2
"##,
        )
        .expect_err("invalid marker render ranges should fail");

        assert!(error.contains("line_width"));
    }

    #[test]
    fn tooltip_expr_executes_as_internal_value() {
        let config = parse_chart_indicator_config(
            r##"
version = 1

[[panel]]
key = "price"
label = "Price"
role = "main"
kind = "candles"

[[panel]]
key = "volume"
label = "Volume"
role = "sub"
kind = "bar"

[[panel.series]]
key = "vol"
expr = "V"
kind = "bar"

[[panel.tooltip]]
key = "vol_ratio"
label = "量比"
expr = "DIV(V, REF(V, 1))"
format = "ratio"
"##,
        )
        .expect("config should parse");
        let compiled = compile_chart_indicator_config(&config, Some(&HashSet::new()))
            .expect("tooltip should compile");

        assert_eq!(
            compiled.panels[1].tooltips[0].value_key,
            "__tooltip_volume_vol_ratio"
        );

        let execution = execute_chart_indicator_config(
            &compiled,
            RowData {
                trade_dates: vec!["20240101".to_string(), "20240102".to_string()],
                cols: HashMap::from([("V".to_string(), vec![Some(100.0), Some(150.0)])]),
            },
        )
        .expect("tooltip should execute");

        assert_eq!(
            execution.values.get("__tooltip_volume_vol_ratio"),
            Some(&vec![serde_json::Value::Null, serde_json::json!(1.5)])
        );
    }

    #[test]
    fn injected_runtime_keys_compile_without_database_columns() {
        let config = parse_chart_indicator_config(
            r##"
version = 1

[[panel]]
key = "price"
label = "Price"
role = "main"
kind = "candles"

[[panel.series]]
key = "rank_line"
expr = "RANK"
kind = "line"

[[panel.series]]
key = "score_line"
expr = "SCORE"
kind = "line"

[[panel.series]]
key = "similarity_rank_line"
expr = "S_RANK"
kind = "line"

[[panel.tooltip]]
key = "limit_up"
label = "涨停幅"
expr = "ZHANG * 100"
format = "percent"

[[panel.tooltip]]
key = "mv"
label = "总市值"
expr = "TOTAL_MV_YI"
format = "number"
"##,
        )
        .expect("config should parse");
        let compiled = compile_chart_indicator_config(&config, Some(&HashSet::new()))
            .expect("injected runtime fields should compile");

        assert!(compiled.database_indicator_columns.is_empty());
        assert_eq!(
            compiled.runtime_input_fields,
            ["RANK", "SCORE", "S_RANK", "ZHANG", "TOTAL_MV_YI"]
                .into_iter()
                .map(str::to_string)
                .collect()
        );
    }

    #[test]
    fn parse_errors_include_config_path() {
        let config = parse_chart_indicator_config(
            r##"
version = 1

[[panel]]
key = "price"
label = "Price"
role = "main"
kind = "candles"

[[panel.series]]
key = "bad"
expr = "MA(C,"
kind = "line"
"##,
        )
        .expect("config structure should parse");

        let error = compile_chart_indicator_config(&config, Some(&HashSet::new()))
            .expect_err("bad expression should fail");

        assert!(error.contains("panel.price.series.bad.expr"));
        assert!(error.contains("parse failed"));
    }

    #[test]
    fn unknown_expression_function_is_rejected() {
        let config = parse_chart_indicator_config(
            r##"
version = 1

[[panel]]
key = "price"
label = "Price"
role = "main"
kind = "candles"

[[panel.series]]
key = "bad"
expr = "NOT_A_FUNCTION(C)"
kind = "line"
"##,
        )
        .expect("config structure should parse");

        let error = compile_chart_indicator_config(&config, Some(&HashSet::new()))
            .expect_err("unknown function should fail");

        assert!(error.contains("panel.price.series.bad.expr"));
        assert!(error.contains("unknown function"));
    }

    #[test]
    fn missing_external_file_falls_back_to_default_config() {
        let temp_dir = unique_temp_dir("chart_indicator_missing");
        fs::create_dir_all(&temp_dir).expect("temp dir should be created");

        let config = load_chart_indicator_config(&temp_dir).expect("default should load");

        assert_eq!(config, default_chart_indicator_config());
        fs::remove_dir_all(temp_dir).ok();
    }

    #[test]
    fn external_file_takes_priority_over_default_config() {
        let temp_dir = unique_temp_dir("chart_indicator_external");
        fs::create_dir_all(&temp_dir).expect("temp dir should be created");
        fs::write(
            temp_dir.join(CHART_INDICATORS_FILE_NAME),
            r##"
version = 1

[[panel]]
key = "main"
label = "Main"
role = "main"
kind = "candles"

[[panel.series]]
key = "ma5"
expr = "MA(C, 5)"
kind = "line"
color = "#123abc"
"##,
        )
        .expect("config should be written");

        let config = load_chart_indicator_config(&temp_dir).expect("external config should load");

        assert_eq!(config.panels.len(), 1);
        assert_eq!(config.panels[0].key, "main");
        assert_eq!(config.panels[0].series[0].key, "ma5");
        fs::remove_dir_all(temp_dir).ok();
    }

    #[test]
    fn duplicate_panel_keys_are_rejected() {
        let error = parse_chart_indicator_config(
            r##"
version = 1

[[panel]]
key = "price"
label = "Price"
role = "main"
kind = "candles"

[[panel]]
key = "price"
label = "Other"
role = "sub"
kind = "line"
"##,
        )
        .expect_err("duplicate panel key should fail");

        assert!(error.contains("duplicate panel.key"));
    }

    #[test]
    fn duplicate_series_keys_are_rejected_globally() {
        let error = parse_chart_indicator_config(
            r##"
version = 1

[[panel]]
key = "price"
label = "Price"
role = "main"
kind = "candles"

[[panel.series]]
key = "ma"
expr = "MA(C, 5)"
kind = "line"

[[panel]]
key = "indicator"
label = "Indicator"
role = "sub"
kind = "line"

[[panel.series]]
key = "ma"
expr = "MA(C, 10)"
kind = "line"
"##,
        )
        .expect_err("duplicate series key should fail");

        assert!(error.contains("duplicate series.key"));
    }

    #[test]
    fn missing_main_panel_gets_fixed_price_panel() {
        let config = parse_chart_indicator_config(
            r##"
version = 1

[[panel]]
key = "a"
label = "A"
role = "sub"
kind = "line"
"##,
        )
        .expect("missing main panel should be normalized");

        assert_eq!(config.panels.len(), 2);
        assert_eq!(config.panels[0].key, "price");
        assert_eq!(config.panels[0].role, ChartPanelRole::Main);
        assert_eq!(config.panels[0].kind, ChartPanelKind::Candles);
        assert_eq!(config.panels[1].key, "a");
    }

    #[test]
    fn main_panel_kind_is_fixed_to_candles() {
        let config = parse_chart_indicator_config(
            r##"
version = 1

[[panel]]
key = "price"
label = "Price"
role = "main"
kind = "line"
"##,
        )
        .expect("main panel kind should be normalized");

        assert_eq!(config.panels[0].kind, ChartPanelKind::Candles);
    }

    #[test]
    fn invalid_color_is_rejected() {
        let error = parse_chart_indicator_config(
            r##"
version = 1

[[panel]]
key = "price"
label = "Price"
role = "main"
kind = "candles"

[[panel.series]]
key = "ma"
expr = "MA(C, 5)"
kind = "line"
color = "red"
"##,
        )
        .expect_err("invalid color should fail");

        assert!(error.contains("#RRGGBB"));
    }

    #[test]
    fn panel_series_combination_is_checked() {
        let error = parse_chart_indicator_config(
            r##"
version = 1

[[panel]]
key = "price"
label = "Price"
role = "main"
kind = "candles"

[[panel.series]]
key = "vol"
expr = "VOL"
kind = "bar"
"##,
        )
        .expect_err("invalid candles series should fail");

        assert!(error.contains("main panel"));
        assert!(error.contains("line overlay series"));

        let error = parse_chart_indicator_config(
            r##"
version = 1

[[panel]]
key = "price"
label = "Price"
role = "main"
kind = "candles"

[[panel]]
key = "indicator"
label = "Indicator"
role = "sub"
kind = "line"

[[panel.series]]
key = "area"
expr = "C"
kind = "area"
"##,
        )
        .expect_err("area series should be rejected in phase one");

        assert!(error.contains("sub panel"));
        assert!(error.contains("does not support"));
    }

    fn unique_temp_dir(prefix: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system time should be after epoch")
            .as_nanos();
        std::env::temp_dir().join(format!("{prefix}_{nanos}"))
    }
}
