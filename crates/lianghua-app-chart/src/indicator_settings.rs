use std::{
    collections::HashSet,
    fs,
    path::{Path, PathBuf},
};

use serde::{Deserialize, Serialize};

use crate::{
    data::{open_db_readonly, source_db_path},
    indicator::{
        ChartIndicatorConfig, ChartMarkerKind, ChartMarkerLineStyle, ChartPanelConfig,
        ChartPanelKind, ChartPanelRole, ChartSeriesKind, ChartTooltipFormat,
        chart_indicator_config_path, compile_chart_indicator_config,
        default_chart_indicator_config, normalize_chart_indicator_config,
        parse_chart_indicator_config,
    },
};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChartIndicatorSettingsSummary {
    pub panel_count: usize,
    pub series_count: usize,
    pub marker_count: usize,
    pub tooltip_count: usize,
    pub database_indicator_columns: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChartIndicatorSettingsPayload {
    pub source_path: String,
    pub file_path: String,
    pub exists: bool,
    pub text: String,
    pub config: ChartIndicatorConfig,
    pub summary: ChartIndicatorSettingsSummary,
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChartIndicatorValidationResult {
    pub ok: bool,
    pub error: Option<String>,
    pub config: Option<ChartIndicatorConfig>,
    pub summary: Option<ChartIndicatorSettingsSummary>,
}

pub fn get_chart_indicator_settings(
    source_path: &str,
) -> Result<ChartIndicatorSettingsPayload, String> {
    let source_path = normalize_source_path(source_path)?;
    let config_path = chart_indicator_config_path(&source_path);
    let exists = config_path.exists();
    let text = if exists {
        fs::read_to_string(&config_path).map_err(|error| {
            format!(
                "读取图表指标配置失败: path={}, err={error}",
                config_path.display()
            )
        })?
    } else {
        serialize_chart_indicator_config(&default_chart_indicator_config())?
    };

    match parse_and_compile_chart_indicator_settings(&source_path, &text) {
        Ok((config, summary)) => Ok(ChartIndicatorSettingsPayload {
            source_path,
            file_path: config_path.display().to_string(),
            exists,
            text,
            config,
            summary,
            error: None,
        }),
        Err(error) => {
            let fallback_config = default_chart_indicator_config();
            let summary = (|source_path: &str,
                            config: &ChartIndicatorConfig|
             -> Result<ChartIndicatorSettingsSummary, String> {
                summarize_chart_indicator_config_with_columns(
                    source_path,
                    config,
                    load_stock_data_columns_if_available(source_path)?,
                )
            })(&source_path, &fallback_config)?;
            Ok(ChartIndicatorSettingsPayload {
                source_path,
                file_path: config_path.display().to_string(),
                exists,
                text,
                config: fallback_config,
                summary,
                error: Some(error),
            })
        }
    }
}

pub fn validate_chart_indicator_settings(
    source_path: &str,
    text: &str,
) -> Result<ChartIndicatorValidationResult, String> {
    let source_path = normalize_source_path(source_path)?;
    match parse_and_compile_chart_indicator_settings(&source_path, text) {
        Ok((config, summary)) => Ok(ChartIndicatorValidationResult {
            ok: true,
            error: None,
            config: Some(config),
            summary: Some(summary),
        }),
        Err(error) => Ok(ChartIndicatorValidationResult {
            ok: false,
            error: Some(error),
            config: None,
            summary: None,
        }),
    }
}

pub fn save_chart_indicator_settings(
    source_path: &str,
    text: &str,
) -> Result<ChartIndicatorSettingsPayload, String> {
    let source_path = normalize_source_path(source_path)?;
    parse_and_compile_chart_indicator_settings(&source_path, text)?;

    let config_path = chart_indicator_config_path(&source_path);
    atomic_write_text(&config_path, text)?;
    get_chart_indicator_settings(&source_path)
}

pub fn reset_chart_indicator_settings(
    source_path: &str,
) -> Result<ChartIndicatorSettingsPayload, String> {
    let source_path = normalize_source_path(source_path)?;
    let text = serialize_chart_indicator_config(&default_chart_indicator_config())?;
    let config_path = chart_indicator_config_path(&source_path);
    atomic_write_text(&config_path, &text)?;
    get_chart_indicator_settings(&source_path)
}

fn parse_and_compile_chart_indicator_settings(
    source_path: &str,
    text: &str,
) -> Result<(ChartIndicatorConfig, ChartIndicatorSettingsSummary), String> {
    let config = parse_chart_indicator_config(text)?;
    let mut db_columns = load_stock_data_columns_if_available(source_path)?;
    if let Some(columns) = &mut db_columns {
        columns.extend(
            crate::data::panel::configured_fields(source_path)?
                .into_iter()
                .map(|(name, _)| name),
        );
    }
    compile_chart_indicator_config(&config, db_columns.as_ref())?;
    let summary = summarize_chart_indicator_config_with_columns(source_path, &config, db_columns)?;
    Ok((config, summary))
}

fn summarize_chart_indicator_config_with_columns(
    source_path: &str,
    config: &ChartIndicatorConfig,
    db_columns: Option<HashSet<String>>,
) -> Result<ChartIndicatorSettingsSummary, String> {
    let panel_count = config.panels.len();
    let series_count = config
        .panels
        .iter()
        .map(|panel| panel.series.len())
        .sum::<usize>();
    let marker_count = config
        .panels
        .iter()
        .map(|panel| panel.markers.len())
        .sum::<usize>();
    let tooltip_count = config
        .panels
        .iter()
        .map(|panel| panel.tooltips.len())
        .sum::<usize>();
    let mut database_indicator_columns = match db_columns {
        Some(columns) => (|columns: HashSet<String>| -> Vec<String> {
            let mut indicator_columns = columns
                .into_iter()
                .filter(|name| {
                    !(&[
                        "ts_code",
                        "trade_date",
                        "open",
                        "high",
                        "low",
                        "close",
                        "pre_close",
                        "change",
                        "pct_chg",
                        "vol",
                        "amount",
                        "tor",
                        "adj_type",
                    ])
                        .iter()
                        .any(|base| name.eq_ignore_ascii_case(base))
                })
                .collect::<Vec<_>>();
            indicator_columns.sort();
            indicator_columns
        })(columns),
        None => {
            let db_path = source_db_path(source_path);
            if db_path.exists() {
                return Err(format!("读取 stock_data 指标列失败: {}", db_path.display()));
            }
            Vec::new()
        }
    };
    database_indicator_columns.extend(
        crate::data::panel::configured_fields(source_path)?
            .into_iter()
            .map(|(name, _)| name),
    );
    database_indicator_columns.extend(
        crate::data::chip_fields::cyq_chen_runtime_key_names()
            .into_iter()
            .map(str::to_string),
    );
    database_indicator_columns.sort();
    database_indicator_columns.dedup();

    Ok(ChartIndicatorSettingsSummary {
        panel_count,
        series_count,
        marker_count,
        tooltip_count,
        database_indicator_columns,
    })
}

fn serialize_chart_indicator_config(config: &ChartIndicatorConfig) -> Result<String, String> {
    let config = normalize_chart_indicator_config(config);
    let mut lines = vec!["version = 1".to_string(), String::new()];

    for panel in &config.panels {
        lines.push("[[panel]]".to_string());
        lines.push(format!("key = {}", toml_string(&panel.key)?));
        lines.push(format!("label = {}", toml_string(&panel.label)?));
        lines.push(format!(
            "role = {}",
            toml_string((|role: ChartPanelRole| -> &'static str {
                match role {
                    ChartPanelRole::Main => "main",
                    ChartPanelRole::Sub => "sub",
                }
            })(panel.role))?
        ));
        lines.push(format!(
            "kind = {}",
            toml_string((|kind: ChartPanelKind| -> &'static str {
                match kind {
                    ChartPanelKind::Candles => "candles",
                    ChartPanelKind::Line => "line",
                    ChartPanelKind::Bar => "bar",
                    ChartPanelKind::Brick => "brick",
                }
            })(
                (|panel: &ChartPanelConfig| -> ChartPanelKind {
                    if panel.role == ChartPanelRole::Main {
                        return ChartPanelKind::Candles;
                    }
                    if panel
                        .series
                        .iter()
                        .any(|series| series.kind == ChartSeriesKind::Brick)
                    {
                        return ChartPanelKind::Brick;
                    }
                    if panel
                        .series
                        .iter()
                        .any(|series| series.kind == ChartSeriesKind::Bar)
                    {
                        return ChartPanelKind::Bar;
                    }
                    ChartPanelKind::Line
                })(panel)
            ))?
        ));
        lines.push(String::new());

        for series in &panel.series {
            lines.push("[[panel.series]]".to_string());
            lines.push(format!("key = {}", toml_string(&series.key)?));
            if let Some(label) = series
                .label
                .as_deref()
                .filter(|value| !value.trim().is_empty())
            {
                lines.push(format!("label = {}", toml_string(label)?));
            }
            lines.push(format!("expr = {}", toml_string(&series.expr)?));
            lines.push(format!(
                "kind = {}",
                toml_string((|kind: ChartSeriesKind| -> &'static str {
                    match kind {
                        ChartSeriesKind::Line => "line",
                        ChartSeriesKind::Bar => "bar",
                        ChartSeriesKind::Histogram => "histogram",
                        ChartSeriesKind::Area => "area",
                        ChartSeriesKind::Band => "band",
                        ChartSeriesKind::Brick => "brick",
                    }
                })(series.kind))?
            ));
            if let Some(color) = series
                .color
                .as_deref()
                .filter(|value| !value.trim().is_empty())
            {
                lines.push(format!("color = {}", toml_string(color)?));
            }
            if let Some(line_width) = series.line_width {
                lines.push(format!("line_width = {}", format_number(line_width)));
            }
            if let Some(opacity) = series.opacity {
                lines.push(format!("opacity = {}", format_number(opacity)));
            }
            if let Some(base_value) = series.base_value {
                lines.push(format!("base_value = {}", format_number(base_value)));
            }
            if !series.color_when.is_empty() {
                lines.push("color_when = [".to_string());
                for rule in &series.color_when {
                    lines.push(format!(
                        "  {{ when = {}, color = {} }},",
                        toml_string(&rule.when)?,
                        toml_string(&rule.color)?
                    ));
                }
                lines.push("]".to_string());
            }
            lines.push(String::new());
        }

        for marker in &panel.markers {
            let is_vertical_line = marker.kind == Some(ChartMarkerKind::VerticalLine);
            lines.push("[[panel.marker]]".to_string());
            lines.push(format!("key = {}", toml_string(&marker.key)?));
            if let Some(label) = marker
                .label
                .as_deref()
                .filter(|value| !value.trim().is_empty())
            {
                lines.push(format!("label = {}", toml_string(label)?));
            }
            lines.push(format!("when = {}", toml_string(&marker.when)?));
            if !is_vertical_line
                && let Some(y) = marker.y.as_deref().filter(|value| !value.trim().is_empty())
            {
                lines.push(format!("y = {}", toml_string(y)?));
            }
            if let Some(kind) = marker.kind {
                lines.push(format!(
                    "kind = {}",
                    toml_string(match kind {
                        ChartMarkerKind::Symbol => "symbol",
                        ChartMarkerKind::VerticalLine => "vertical_line",
                    })?
                ));
            }
            if !is_vertical_line && let Some(position) = marker.position {
                lines.push(format!(
                    "position = {}",
                    toml_string(match position {
                        crate::indicator::ChartMarkerPosition::Above => "above",
                        crate::indicator::ChartMarkerPosition::Below => "below",
                        crate::indicator::ChartMarkerPosition::Value => "value",
                    })?
                ));
            }
            if !is_vertical_line && let Some(shape) = marker.shape {
                lines.push(format!(
                    "shape = {}",
                    toml_string(match shape {
                        crate::indicator::ChartMarkerShape::Dot => "dot",
                        crate::indicator::ChartMarkerShape::TriangleUp => "triangle_up",
                        crate::indicator::ChartMarkerShape::TriangleDown => "triangle_down",
                        crate::indicator::ChartMarkerShape::Flag => "flag",
                        crate::indicator::ChartMarkerShape::Square => "square",
                        crate::indicator::ChartMarkerShape::Diamond => "diamond",
                        crate::indicator::ChartMarkerShape::Star => "star",
                    })?
                ));
            }
            if let Some(color) = marker
                .color
                .as_deref()
                .filter(|value| !value.trim().is_empty())
            {
                lines.push(format!("color = {}", toml_string(color)?));
            }
            if let Some(text) = marker
                .text
                .as_deref()
                .filter(|value| !value.trim().is_empty())
            {
                lines.push(format!("text = {}", toml_string(text)?));
            }
            if is_vertical_line && let Some(line_style) = marker.line_style {
                lines.push(format!(
                    "line_style = {}",
                    toml_string(match line_style {
                        ChartMarkerLineStyle::Solid => "solid",
                        ChartMarkerLineStyle::Dashed => "dashed",
                        ChartMarkerLineStyle::Dotted => "dotted",
                    })?
                ));
            }
            if is_vertical_line && let Some(line_width) = marker.line_width {
                lines.push(format!("line_width = {}", format_number(line_width)));
            }
            if let Some(opacity) = marker.opacity {
                lines.push(format!("opacity = {}", format_number(opacity)));
            }
            lines.push(String::new());
        }

        for tooltip in &panel.tooltips {
            lines.push("[[panel.tooltip]]".to_string());
            lines.push(format!("key = {}", toml_string(&tooltip.key)?));
            if let Some(label) = tooltip
                .label
                .as_deref()
                .filter(|value| !value.trim().is_empty())
            {
                lines.push(format!("label = {}", toml_string(label)?));
            }
            lines.push(format!("expr = {}", toml_string(&tooltip.expr)?));
            if let Some(format) = tooltip.format {
                lines.push(format!(
                    "format = {}",
                    toml_string(match format {
                        ChartTooltipFormat::Number => "number",
                        ChartTooltipFormat::Percent => "percent",
                        ChartTooltipFormat::Ratio => "ratio",
                    })?
                ));
            }
            lines.push(String::new());
        }
    }

    Ok(format!("{}\n", lines.join("\n").trim_end()))
}

fn toml_string(value: &str) -> Result<String, String> {
    serde_json::to_string(value).map_err(|error| format!("序列化图表指标配置失败: {error}"))
}

fn format_number(value: f64) -> String {
    if value.fract() == 0.0 {
        format!("{value:.0}")
    } else {
        value.to_string()
    }
}

fn normalize_source_path(source_path: &str) -> Result<String, String> {
    let trimmed = source_path.trim();
    if trimmed.is_empty() {
        return Err("数据源路径不能为空".to_string());
    }
    Ok(trimmed.to_string())
}

fn atomic_write_text(path: &Path, text: &str) -> Result<(), String> {
    let parent = path
        .parent()
        .ok_or_else(|| format!("图表指标配置路径缺少父目录: {}", path.display()))?;
    fs::create_dir_all(parent)
        .map_err(|error| format!("创建图表指标配置目录失败: {}, {error}", parent.display()))?;

    let tmp_path = (|path: &Path| -> PathBuf {
        let mut tmp_path = path.to_path_buf();
        tmp_path.set_extension("toml.tmp");
        tmp_path
    })(path);
    fs::write(&tmp_path, text).map_err(|error| {
        format!(
            "写入图表指标配置临时文件失败: {}, {error}",
            tmp_path.display()
        )
    })?;
    fs::rename(&tmp_path, path)
        .map_err(|error| format!("保存图表指标配置失败: {}, {error}", path.display()))
}

fn load_stock_data_columns_if_available(
    source_path: &str,
) -> Result<Option<HashSet<String>>, String> {
    let db_path = source_db_path(source_path);
    if !db_path.exists() {
        return Ok(None);
    }

    let conn = open_db_readonly(&db_path).map_err(|error| {
        format!(
            "打开 stock_data.db 失败: path={}, err={error}",
            db_path.display()
        )
    })?;
    let mut stmt = conn
        .prepare("DESCRIBE stock_data")
        .map_err(|error| format!("预编译 stock_data 列查询失败: {error}"))?;
    let mut rows = stmt
        .query([])
        .map_err(|error| format!("查询 stock_data 列失败: {error}"))?;

    let mut columns = HashSet::new();
    while let Some(row) = rows
        .next()
        .map_err(|error| format!("读取 stock_data 列失败: {error}"))?
    {
        let name: String = row
            .get(0)
            .map_err(|error| format!("读取 stock_data 列名失败: {error}"))?;
        columns.insert(name);
    }

    Ok(Some(columns))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn column_query_does_not_checkpoint_active_writer() {
        let source_dir = std::env::temp_dir().join(format!(
            "lianghua-chart-columns-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(&source_dir).unwrap();
        let db_path = source_db_path(source_dir.to_str().unwrap());
        let writer = duckdb::Connection::open(&db_path).unwrap();
        writer
            .execute_batch(
                "CREATE TABLE stock_data (close DOUBLE); INSERT INTO stock_data VALUES (10);",
            )
            .unwrap();
        let db_before = fs::read(&db_path).unwrap();
        let wal_path = db_path.with_extension("db.wal");
        let wal_before = fs::read(&wal_path).unwrap();

        let columns = load_stock_data_columns_if_available(source_dir.to_str().unwrap())
            .unwrap()
            .unwrap();
        assert!(columns.contains("close"));
        assert_eq!(fs::read(&db_path).unwrap(), db_before);
        assert_eq!(fs::read(&wal_path).unwrap(), wal_before);
        writer
            .execute("INSERT INTO stock_data VALUES (20)", [])
            .unwrap();
        drop(writer);
        let reader = open_db_readonly(&db_path).unwrap();
        assert_eq!(
            reader
                .query_row("SELECT sum(close) FROM stock_data", [], |row| row
                    .get::<_, f64>(0))
                .unwrap(),
            30.0
        );
        drop(reader);
        fs::remove_dir_all(source_dir).unwrap();
    }

    #[test]
    fn marker_provider_render_fields_round_trip_through_settings_text() {
        let config = parse_chart_indicator_config(
            r##"
version = 1

[[panel]]
key = "price"
label = "主K"
role = "main"
kind = "candles"

[[panel.marker]]
key = "trigger_line"
label = "触发线"
when = "C > O"
kind = "vertical_line"
color = "#7c3aed"
text = "触发"
line_style = "dashed"
line_width = 2.2
opacity = 0.75
"##,
        )
        .expect("config should parse");

        let serialized =
            serialize_chart_indicator_config(&config).expect("config should serialize");
        let reparsed =
            parse_chart_indicator_config(&serialized).expect("serialized config should parse");

        assert_eq!(reparsed, config);
        assert!(serialized.contains("kind = \"vertical_line\""));
        assert!(serialized.contains("line_style = \"dashed\""));
        assert!(serialized.contains("line_width = 2.2"));
        assert!(serialized.contains("opacity = 0.75"));
    }
}
