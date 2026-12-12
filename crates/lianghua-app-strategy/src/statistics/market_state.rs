use duckdb::params;
use lianghua_app_shared::open_source_conn;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs;
use std::path::{Path, PathBuf};

pub const MARKET_PANEL_FILE_NAME: &str = "market_panel.toml";

pub const DEFAULT_MARKET_PANEL_TOML: &str = r#"version = 1
title = "市场状态分析"
delta_sessions = 5

# 自由定义数值列（数量、key、表头均可修改；primary = true 的列作为摘要卡主值及默认变化基准）
[[column]]
key = "w20"
label = "20日背景"
short_label = "20日"

[[column]]
key = "w10"
label = "10日运行"
short_label = "10日"
primary = true

[[column]]
key = "w5"
label = "5日短期"
short_label = "5日"

# 可选：自定义状态标签（按表达式求值，满足条件时显示在顶部；tone 支持 up / down / neutral）
# [[tag]]
# label = "10日普涨"
# expr = "MKT_WIN_UP_SHARE10 >= 66.67"
# tone = "up"

[[group]]
key = "overall"
title = "整体方向与参与"
description = "全市场等权方向、推进效率与个股参与面"

[[group.metric]]
key = "all_ret"
label = "整体收益"
unit = "%"
delta_unit = "pp"
precision = 2
summary = true
tone = "signed"
values = { w20 = "MKT_ALL_RET20", w10 = "MKT_ALL_RET10", w5 = "MKT_ALL_RET5" }

[[group.metric]]
key = "all_eff"
label = "推进效率"
unit = ""
delta_unit = ""
precision = 2
summary = true
tone = "signed"
values = { w20 = "MKT_ALL_EFF20", w10 = "MKT_D10", w5 = "MKT_ALL_EFF5" }

[[group.metric]]
key = "stock_med"
label = "典型个股收益"
unit = "%"
delta_unit = "pp"
precision = 2
summary = false
tone = "signed"
values = { w20 = "MKT_WIN_MED20", w10 = "MKT_WIN_MED10" }

[[group.metric]]
key = "stock_up"
label = "上涨股票比例"
unit = "%"
delta_unit = "pp"
precision = 1
summary = true
tone = "neutral"
values = { w20 = "MKT_WIN_UP_SHARE20", w10 = "MKT_WIN_UP_SHARE10" }

[[group]]
key = "size"
title = "大小盘相对强弱"
description = "小票(<100亿)与大票(>=500亿)各自及相对路径"

[[group.metric]]
key = "small_ret"
label = "小票收益"
unit = "%"
delta_unit = "pp"
precision = 2
summary = false
tone = "signed"
values = { w20 = "MKT_SMALL_RET20", w10 = "MKT_SMALL_RET10", w5 = "MKT_SMALL_RET5" }

[[group.metric]]
key = "large_ret"
label = "大票收益"
unit = "%"
delta_unit = "pp"
precision = 2
summary = false
tone = "signed"
values = { w20 = "MKT_LARGE_RET20", w10 = "MKT_LARGE_RET10", w5 = "MKT_LARGE_RET5" }

[[group.metric]]
key = "size_rel_ret"
label = "小盘相对收益"
unit = "%"
delta_unit = "pp"
precision = 2
summary = true
tone = "signed"
values = { w20 = "100 * ((1 + MKT_SMALL_RET20 / 100) / (1 + MKT_LARGE_RET20 / 100) - 1)", w10 = "100 * ((1 + MKT_SMALL_RET10 / 100) / (1 + MKT_LARGE_RET10 / 100) - 1)", w5 = "100 * ((1 + MKT_SMALL_RET5 / 100) / (1 + MKT_LARGE_RET5 / 100) - 1)" }

[[group.metric]]
key = "size_rel_eff"
label = "相对推进效率"
unit = ""
delta_unit = ""
precision = 2
summary = true
tone = "signed"
values = { w20 = "MKT_SIZE_EFF20", w10 = "MKT_SIZE_EFF10", w5 = "MKT_SIZE_EFF5" }

[[group]]
key = "leadership"
title = "主线延续与扩散"
description = "概念与行业相邻两段领先保留、原领先表现与上涨组面"

[[group.metric]]
key = "con_keep"
label = "概念领先保留"
unit = "%"
delta_unit = "pp"
precision = 1
summary = true
tone = "neutral"
values = { w20 = "MKT_CON_LEAD_KEEP20", w10 = "MKT_CON_LEAD_KEEP10" }

[[group.metric]]
key = "con_former_ret"
label = "概念原领先收益"
unit = "%"
delta_unit = "pp"
precision = 2
summary = false
tone = "signed"
values = { w20 = "MKT_CON_FORMER_RET20", w10 = "MKT_CON_FORMER_RET10" }

[[group.metric]]
key = "con_former_excess"
label = "概念原领先超额"
unit = "pp"
delta_unit = "pp"
precision = 2
summary = false
tone = "signed"
values = { w20 = "MKT_CON_FORMER_EXCESS20", w10 = "MKT_CON_FORMER_EXCESS10" }

[[group.metric]]
key = "con_up"
label = "概念上涨组比例"
unit = "%"
delta_unit = "pp"
precision = 1
summary = true
tone = "neutral"
values = { w20 = "MKT_CON_UP20", w10 = "MKT_CON_UP10" }

[[group.metric]]
key = "con_groups"
label = "概念有效组数"
unit = "组"
delta_unit = "组"
precision = 0
summary = false
tone = "neutral"
values = { w20 = "MKT_CON_PAIR_GROUPS20", w10 = "MKT_CON_PAIR_GROUPS10" }

[[group.metric]]
key = "ind_keep"
label = "行业领先保留"
unit = "%"
delta_unit = "pp"
precision = 1
summary = false
tone = "neutral"
values = { w20 = "MKT_IND_LEAD_KEEP20", w10 = "MKT_IND_LEAD_KEEP10" }

[[group.metric]]
key = "ind_former_ret"
label = "行业原领先收益"
unit = "%"
delta_unit = "pp"
precision = 2
summary = false
tone = "signed"
values = { w20 = "MKT_IND_FORMER_RET20", w10 = "MKT_IND_FORMER_RET10" }

[[group.metric]]
key = "ind_former_excess"
label = "行业原领先超额"
unit = "pp"
delta_unit = "pp"
precision = 2
summary = false
tone = "signed"
values = { w20 = "MKT_IND_FORMER_EXCESS20", w10 = "MKT_IND_FORMER_EXCESS10" }

[[group.metric]]
key = "ind_up"
label = "行业上涨组比例"
unit = "%"
delta_unit = "pp"
precision = 1
summary = true
tone = "neutral"
values = { w20 = "MKT_IND_UP20", w10 = "MKT_IND_UP10" }

[[group.metric]]
key = "ind_groups"
label = "行业有效组数"
unit = "组"
delta_unit = "组"
precision = 0
summary = false
tone = "neutral"
values = { w20 = "MKT_IND_PAIR_GROUPS20", w10 = "MKT_IND_PAIR_GROUPS10" }

[[group]]
key = "activity"
title = "活跃度与运行风险"
description = "典型股票相对量能、整体路径最大回撤与日收益波动"

[[group.metric]]
key = "amt_rel"
label = "相对量能"
unit = "倍"
delta_unit = "倍"
precision = 2
summary = true
tone = "neutral"
values = { w20 = "MKT_AMT_REL20", w10 = "MKT_AMT_REL10", w5 = "MKT_AMT_REL5" }

[[group.metric]]
key = "all_dd"
label = "路径最大回撤"
unit = "%"
delta_unit = "pp"
precision = 2
summary = true
tone = "neutral"
values = { w20 = "MKT_ALL_DD20", w10 = "MKT_ALL_DD10" }

[[group.metric]]
key = "all_vol"
label = "日收益标准差"
unit = "pp"
delta_unit = "pp"
precision = 2
summary = false
tone = "neutral"
values = { w20 = "MKT_ALL_VOL20", w10 = "MKT_ALL_VOL10" }
"#;

fn default_version() -> u32 {
    1
}

fn default_title() -> String {
    "市场状态分析".to_string()
}

fn default_delta_sessions() -> usize {
    5
}

fn default_precision() -> usize {
    2
}

fn default_tag_tone() -> String {
    "neutral".to_string()
}

fn default_metric_tone() -> String {
    "signed".to_string()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MarketPanelConfig {
    #[serde(default = "default_version")]
    pub version: u32,
    #[serde(default = "default_title")]
    pub title: String,
    #[serde(default = "default_delta_sessions")]
    pub delta_sessions: usize,
    #[serde(default)]
    pub delta_label: Option<String>,
    #[serde(default)]
    pub column: Vec<MarketPanelColumnConfig>,
    #[serde(default)]
    pub tag: Vec<MarketPanelTagConfig>,
    #[serde(default)]
    pub group: Vec<MarketPanelGroupConfig>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MarketPanelColumnConfig {
    pub key: String,
    pub label: String,
    #[serde(default)]
    pub short_label: Option<String>,
    #[serde(default)]
    pub primary: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MarketPanelTagConfig {
    pub label: String,
    pub expr: String,
    #[serde(default = "default_tag_tone")]
    pub tone: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MarketPanelGroupConfig {
    pub key: String,
    pub title: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub metric: Vec<MarketPanelMetricConfig>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MarketPanelMetricConfig {
    pub key: String,
    pub label: String,
    #[serde(default)]
    pub unit: String,
    #[serde(default)]
    pub delta_unit: String,
    #[serde(default = "default_precision")]
    pub precision: usize,
    #[serde(default)]
    pub summary: bool,
    #[serde(default = "default_metric_tone")]
    pub tone: String,
    #[serde(default)]
    pub delta_col: Option<String>,
    #[serde(default)]
    pub values: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct MarketStateColumn {
    pub key: String,
    pub label: String,
    pub short_label: String,
    pub primary: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct MarketStateTag {
    pub label: String,
    pub tone: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct MarketStateMetric {
    pub key: String,
    pub label: String,
    pub unit: String,
    pub delta_unit: String,
    pub precision: usize,
    pub summary: bool,
    pub tone: String,
    pub values: BTreeMap<String, Option<f64>>,
    pub delta: Option<f64>,
}

#[derive(Debug, Clone, Serialize)]
pub struct MarketStateGroup {
    pub key: String,
    pub title: String,
    pub description: String,
    pub metrics: Vec<MarketStateMetric>,
}

#[derive(Debug, Clone, Serialize)]
pub struct MarketStatePanelData {
    pub status: String,
    pub message: Option<String>,
    pub title: String,
    pub config_source: String,
    pub reference_trade_date: Option<String>,
    pub resolved_trade_date: Option<String>,
    pub latest_trade_date: Option<String>,
    pub delta_trade_date: Option<String>,
    pub delta_sessions: usize,
    pub delta_label: String,
    pub columns: Vec<MarketStateColumn>,
    pub tags: Vec<MarketStateTag>,
    pub groups: Vec<MarketStateGroup>,
    pub missing_indicators: Vec<String>,
    pub available_indicator_count: usize,
}

#[derive(Debug, Clone, Serialize)]
pub struct MarketPanelConfigData {
    pub config_path: String,
    pub is_custom: bool,
    pub raw_toml: String,
    pub config: MarketPanelConfig,
    pub available_indicators: Vec<String>,
}

fn config_file_path(source_path: &str) -> PathBuf {
    Path::new(source_path.trim()).join(MARKET_PANEL_FILE_NAME)
}

fn load_panel_config(source_path: &str) -> Result<(MarketPanelConfig, String, bool), String> {
    let path = config_file_path(source_path);
    if path.exists() {
        let raw =
            fs::read_to_string(&path).map_err(|e| format!("读取 {} 失败: {e}", path.display()))?;
        let parsed = parse_and_validate_config(&raw)?;
        Ok((parsed, raw, true))
    } else {
        let parsed = parse_and_validate_config(DEFAULT_MARKET_PANEL_TOML)?;
        Ok((parsed, DEFAULT_MARKET_PANEL_TOML.to_string(), false))
    }
}

fn validate_config(config: &MarketPanelConfig) -> Result<(), String> {
    if config.version != 1 {
        return Err(format!(
            "不支持的配置版本: {}（当前支持 version = 1）",
            config.version
        ));
    }
    if config.column.is_empty() {
        return Err("配置至少需要包含一个 [[column]] 列定义".to_string());
    }
    let mut col_keys = BTreeSet::new();
    for col in &config.column {
        let key = col.key.trim();
        if key.is_empty() || col.label.trim().is_empty() {
            return Err("每个 [[column]] 必须包含非空的 key 与 label".to_string());
        }
        if !col_keys.insert(key.to_string()) {
            return Err(format!("存在重复的列 key: `{key}`"));
        }
    }
    if config.group.is_empty() {
        return Err("配置至少需要包含一个 [[group]] 分组".to_string());
    }
    for group in &config.group {
        if group.key.trim().is_empty() || group.title.trim().is_empty() {
            return Err("每个 [[group]] 必须包含非空的 key 与 title".to_string());
        }
        for metric in &group.metric {
            if metric.key.trim().is_empty() || metric.label.trim().is_empty() {
                return Err(format!(
                    "分组 {} 存在缺少 key 或 label 的指标项",
                    group.title
                ));
            }
            if !matches!(metric.tone.as_str(), "signed" | "neutral") {
                return Err(format!(
                    "指标 {}.{} 的 tone 仅支持 signed 或 neutral（当前为 `{}`）",
                    group.key, metric.key, metric.tone
                ));
            }
            if let Some(delta_col) = metric.delta_col.as_deref().map(str::trim) {
                if !delta_col.is_empty() && delta_col != "none" && !col_keys.contains(delta_col) {
                    return Err(format!(
                        "指标 {}.{} 的 delta_col `{delta_col}` 未在 [[column]] 中定义",
                        group.key, metric.key
                    ));
                }
            }
            for (col_key, expr) in &metric.values {
                if !col_keys.contains(col_key.as_str()) {
                    return Err(format!(
                        "指标 {}.{} 引用了未在 [[column]] 中定义的列 `{col_key}`",
                        group.key, metric.key
                    ));
                }
                let trimmed = expr.trim();
                if !trimmed.is_empty() {
                    Expr::parse(trimmed).map_err(|e| {
                        format!(
                            "指标 {}.{}.{} 表达式 `{trimmed}` 语法错误: {e}",
                            group.key, metric.key, col_key
                        )
                    })?;
                }
            }
        }
    }
    for tag in &config.tag {
        if tag.label.trim().is_empty() {
            return Err("每个 [[tag]] 必须包含非空的 label".to_string());
        }
        Expr::parse(tag.expr.trim())
            .map_err(|e| format!("标签 `{}` 表达式 `{}` 语法错误: {e}", tag.label, tag.expr))?;
    }
    Ok(())
}

fn parse_and_validate_config(raw: &str) -> Result<MarketPanelConfig, String> {
    let config: MarketPanelConfig =
        toml::from_str(raw).map_err(|e| format!("解析 market_panel.toml 失败: {e}"))?;
    validate_config(&config)?;
    Ok(config)
}

fn normalize_trade_date(value: Option<String>) -> Option<String> {
    let cleaned = value?.trim().replace('-', "").replace('/', "");
    if cleaned.len() == 8 && cleaned.chars().all(|c| c.is_ascii_digit()) {
        Some(cleaned)
    } else {
        None
    }
}

fn query_available_market_indicators(conn: &duckdb::Connection) -> Vec<String> {
    let Ok(mut stmt) = conn.prepare(
        "SELECT DISTINCT name FROM indicator_panel_values WHERE ts_code = '' ORDER BY name",
    ) else {
        return Vec::new();
    };
    let Ok(rows) = stmt.query_map([], |row| row.get::<_, String>(0)) else {
        return Vec::new();
    };
    rows.flatten().collect()
}

fn query_market_sessions(conn: &duckdb::Connection) -> Result<Vec<String>, String> {
    let mut stmt = match conn
        .prepare("SELECT trade_date FROM indicator_panel_sessions ORDER BY trade_date ASC")
    {
        Ok(stmt) => stmt,
        Err(_) => return Ok(Vec::new()),
    };
    let rows = stmt
        .query_map([], |row| row.get::<_, String>(0))
        .map_err(|e| format!("读取市场指标交易日失败: {e}"))?;
    let mut sessions = Vec::new();
    for row in rows {
        if let Ok(date) = row {
            sessions.push(date);
        }
    }
    Ok(sessions)
}

fn query_market_values_on_date(
    conn: &duckdb::Connection,
    trade_date: &str,
) -> Result<HashMap<String, f64>, String> {
    let mut stmt = conn
        .prepare(
            "SELECT name, value FROM indicator_panel_values WHERE ts_code = '' AND trade_date = ?",
        )
        .map_err(|e| format!("查询市场指标失败: {e}"))?;
    let rows = stmt
        .query_map(params![trade_date], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, Option<f64>>(1)?))
        })
        .map_err(|e| format!("读取市场指标失败: {e}"))?;
    let mut map = HashMap::new();
    for row in rows {
        if let Ok((name, Some(value))) = row {
            if value.is_finite() {
                map.insert(name.to_ascii_uppercase(), value);
            }
        }
    }
    Ok(map)
}

pub fn get_market_panel_config(source_path: String) -> Result<MarketPanelConfigData, String> {
    let trimmed = source_path.trim();
    if trimmed.is_empty() {
        return Err("数据目录不能为空".to_string());
    }
    let (config, raw_toml, is_custom) = load_panel_config(trimmed)?;
    let available_indicators = open_source_conn(trimmed)
        .map(|conn| query_available_market_indicators(&conn))
        .unwrap_or_default();
    Ok(MarketPanelConfigData {
        config_path: config_file_path(trimmed).to_string_lossy().to_string(),
        is_custom,
        raw_toml,
        config,
        available_indicators,
    })
}

pub fn save_market_panel_config(
    source_path: String,
    raw_toml: String,
) -> Result<MarketPanelConfigData, String> {
    let trimmed = source_path.trim();
    if trimmed.is_empty() {
        return Err("数据目录不能为空".to_string());
    }
    parse_and_validate_config(&raw_toml)?;
    let path = config_file_path(trimmed);
    fs::write(&path, &raw_toml).map_err(|e| format!("写入 {} 失败: {e}", path.display()))?;
    get_market_panel_config(trimmed.to_string())
}

pub fn save_market_panel_config_structured(
    source_path: String,
    mut config: MarketPanelConfig,
) -> Result<MarketPanelConfigData, String> {
    let trimmed = source_path.trim();
    if trimmed.is_empty() {
        return Err("数据目录不能为空".to_string());
    }
    if config.version == 0 {
        config.version = 1;
    }
    if config
        .delta_label
        .as_deref()
        .is_some_and(|s| s.trim().is_empty())
    {
        config.delta_label = None;
    }
    for col in &mut config.column {
        if col
            .short_label
            .as_deref()
            .is_some_and(|s| s.trim().is_empty())
        {
            col.short_label = None;
        }
    }
    for group in &mut config.group {
        for metric in &mut group.metric {
            metric.values.retain(|_, v| !v.trim().is_empty());
            if metric
                .delta_col
                .as_deref()
                .is_some_and(|s| s.trim().is_empty())
            {
                metric.delta_col = None;
            }
        }
    }
    validate_config(&config)?;
    let raw_toml = toml::to_string_pretty(&config)
        .map_err(|e| format!("序列化 market_panel.toml 失败: {e}"))?;
    let path = config_file_path(trimmed);
    fs::write(&path, &raw_toml).map_err(|e| format!("写入 {} 失败: {e}", path.display()))?;
    get_market_panel_config(trimmed.to_string())
}

pub fn reset_market_panel_config(source_path: String) -> Result<MarketPanelConfigData, String> {
    let trimmed = source_path.trim();
    if trimmed.is_empty() {
        return Err("数据目录不能为空".to_string());
    }
    let path = config_file_path(trimmed);
    if path.exists() {
        fs::remove_file(&path).map_err(|e| format!("删除 {} 失败: {e}", path.display()))?;
    }
    get_market_panel_config(trimmed.to_string())
}

pub fn get_market_state_panel(
    source_path: String,
    reference_trade_date: Option<String>,
) -> Result<MarketStatePanelData, String> {
    let trimmed = source_path.trim();
    if trimmed.is_empty() {
        return Err("数据目录不能为空".to_string());
    }
    let (config, _, is_custom) = load_panel_config(trimmed)?;
    let config_source = if is_custom { "custom" } else { "default" }.to_string();
    let ref_date = normalize_trade_date(reference_trade_date);
    let delta_label = config
        .delta_label
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| s.to_string())
        .unwrap_or_else(|| format!("较{}日前", config.delta_sessions));

    let primary_col_key = config
        .column
        .iter()
        .find(|c| c.primary)
        .or_else(|| config.column.first())
        .map(|c| c.key.trim().to_string())
        .unwrap_or_default();

    let columns: Vec<MarketStateColumn> = config
        .column
        .iter()
        .map(|c| {
            let key = c.key.trim().to_string();
            let label = c.label.trim().to_string();
            let short_label = c
                .short_label
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(|s| s.to_string())
                .unwrap_or_else(|| label.clone());
            MarketStateColumn {
                primary: key == primary_col_key,
                key,
                label,
                short_label,
            }
        })
        .collect();

    let conn = open_source_conn(trimmed)?;
    let available = query_available_market_indicators(&conn);
    let available_set: BTreeSet<String> =
        available.iter().map(|s| s.to_ascii_uppercase()).collect();
    let sessions = query_market_sessions(&conn)?;

    if sessions.is_empty() {
        return Ok(MarketStatePanelData {
            status: "empty".to_string(),
            message: Some(
                "当前行情库尚未生成市场指标数据，请先在「下载/计算」页执行指标列补算。".to_string(),
            ),
            title: config.title,
            config_source,
            reference_trade_date: ref_date,
            resolved_trade_date: None,
            latest_trade_date: None,
            delta_trade_date: None,
            delta_sessions: config.delta_sessions,
            delta_label,
            columns,
            tags: Vec::new(),
            groups: Vec::new(),
            missing_indicators: Vec::new(),
            available_indicator_count: available.len(),
        });
    }

    let latest_trade_date = sessions.last().cloned();
    let resolved_idx = match &ref_date {
        Some(target) => match sessions.binary_search(target) {
            Ok(idx) => Some(idx),
            Err(0) => None,
            Err(idx) => Some(idx - 1),
        },
        None => Some(sessions.len() - 1),
    };

    let Some(resolved_idx) = resolved_idx else {
        return Ok(MarketStatePanelData {
            status: "empty".to_string(),
            message: Some(format!(
                "参考日 {} 早于最早已计算市场指标日期 {}。",
                ref_date.as_deref().unwrap_or("--"),
                sessions[0]
            )),
            title: config.title,
            config_source,
            reference_trade_date: ref_date,
            resolved_trade_date: None,
            latest_trade_date,
            delta_trade_date: None,
            delta_sessions: config.delta_sessions,
            delta_label,
            columns,
            tags: Vec::new(),
            groups: Vec::new(),
            missing_indicators: Vec::new(),
            available_indicator_count: available.len(),
        });
    };

    let resolved_trade_date = sessions[resolved_idx].clone();
    let delta_trade_date = if config.delta_sessions > 0 && resolved_idx >= config.delta_sessions {
        Some(sessions[resolved_idx - config.delta_sessions].clone())
    } else {
        None
    };

    let cur_values = query_market_values_on_date(&conn, &resolved_trade_date)?;
    let prev_values = match &delta_trade_date {
        Some(date) => Some(query_market_values_on_date(&conn, date)?),
        None => None,
    };

    let mut referenced_vars = BTreeSet::new();

    let eval_raw = |raw_opt: Option<&str>,
                    values: &HashMap<String, f64>,
                    refs: &mut BTreeSet<String>|
     -> Option<f64> {
        let raw = raw_opt?.trim();
        if raw.is_empty() {
            return None;
        }
        let parsed = Expr::parse(raw).ok()?;
        parsed.collect_vars(refs);
        parsed.eval(values)
    };

    let mut groups = Vec::with_capacity(config.group.len());
    for group in &config.group {
        let mut metrics = Vec::with_capacity(group.metric.len());
        for metric in &group.metric {
            let mut metric_values = BTreeMap::new();
            for col in &columns {
                let val = eval_raw(
                    metric.values.get(&col.key).map(String::as_str),
                    &cur_values,
                    &mut referenced_vars,
                );
                metric_values.insert(col.key.clone(), val);
            }

            let delta_col_key = match metric.delta_col.as_deref().map(str::trim) {
                Some("none") => None,
                Some(k) if !k.is_empty() => Some(k),
                _ => Some(primary_col_key.as_str()),
            };

            let delta = match (delta_col_key, &prev_values) {
                (Some(col_key), Some(prev_map)) => {
                    let cur_base = metric_values.get(col_key).copied().flatten();
                    match cur_base {
                        Some(cur) => eval_raw(
                            metric.values.get(col_key).map(String::as_str),
                            prev_map,
                            &mut referenced_vars,
                        )
                        .and_then(|prev| {
                            let diff = cur - prev;
                            if diff.is_finite() { Some(diff) } else { None }
                        }),
                        None => None,
                    }
                }
                _ => None,
            };

            let delta_unit = if metric.delta_unit.is_empty() {
                metric.unit.clone()
            } else {
                metric.delta_unit.clone()
            };

            metrics.push(MarketStateMetric {
                key: metric.key.clone(),
                label: metric.label.clone(),
                unit: metric.unit.clone(),
                delta_unit,
                precision: metric.precision,
                summary: metric.summary,
                tone: metric.tone.clone(),
                values: metric_values,
                delta,
            });
        }
        groups.push(MarketStateGroup {
            key: group.key.clone(),
            title: group.title.clone(),
            description: group.description.clone(),
            metrics,
        });
    }

    let mut tags = Vec::new();
    for tag in &config.tag {
        if let Ok(parsed) = Expr::parse(tag.expr.trim()) {
            parsed.collect_vars(&mut referenced_vars);
            if parsed.eval(&cur_values).is_some_and(|v| v != 0.0) {
                tags.push(MarketStateTag {
                    label: tag.label.clone(),
                    tone: tag.tone.clone(),
                });
            }
        }
    }

    let missing_indicators: Vec<String> = referenced_vars
        .into_iter()
        .filter(|var| !available_set.contains(var))
        .collect();

    let message = if !missing_indicators.is_empty() {
        Some(format!(
            "行情库缺少 {} 项配置引用的市场指标（例如 {}），请确认 ind.toml 并执行指标列补算。",
            missing_indicators.len(),
            missing_indicators
                .iter()
                .take(4)
                .cloned()
                .collect::<Vec<_>>()
                .join("、")
        ))
    } else {
        None
    };

    Ok(MarketStatePanelData {
        status: "ok".to_string(),
        message,
        title: config.title,
        config_source,
        reference_trade_date: ref_date,
        resolved_trade_date: Some(resolved_trade_date),
        latest_trade_date,
        delta_trade_date,
        delta_sessions: config.delta_sessions,
        delta_label,
        columns,
        tags,
        groups,
        missing_indicators,
        available_indicator_count: available.len(),
    })
}

#[derive(Debug, Clone)]
enum Token {
    Number(f64),
    Ident(String),
    Plus,
    Minus,
    Star,
    Slash,
    LParen,
    RParen,
    Gt,
    Ge,
    Lt,
    Le,
    Eq,
    Ne,
    And,
    Or,
    Not,
}

#[derive(Debug, Clone)]
enum Expr {
    Number(f64),
    Var(String),
    Unary {
        op: UnaryOp,
        inner: Box<Expr>,
    },
    Binary {
        op: BinaryOp,
        left: Box<Expr>,
        right: Box<Expr>,
    },
    Abs(Box<Expr>),
}

#[derive(Debug, Clone, Copy)]
enum UnaryOp {
    Neg,
    Not,
}

#[derive(Debug, Clone, Copy)]
enum BinaryOp {
    Add,
    Sub,
    Mul,
    Div,
    Gt,
    Ge,
    Lt,
    Le,
    Eq,
    Ne,
    And,
    Or,
}

impl Expr {
    fn parse(input: &str) -> Result<Self, String> {
        let tokens = tokenize(input)?;
        let mut parser = Parser { tokens, pos: 0 };
        let expr = parser.parse_or()?;
        if parser.pos < parser.tokens.len() {
            return Err("存在多余的符号".to_string());
        }
        Ok(expr)
    }

    fn collect_vars(&self, out: &mut BTreeSet<String>) {
        match self {
            Expr::Number(_) => {}
            Expr::Var(name) => {
                out.insert(name.clone());
            }
            Expr::Unary { inner, .. } | Expr::Abs(inner) => inner.collect_vars(out),
            Expr::Binary { left, right, .. } => {
                left.collect_vars(out);
                right.collect_vars(out);
            }
        }
    }

    fn eval(&self, values: &HashMap<String, f64>) -> Option<f64> {
        let res = match self {
            Expr::Number(v) => *v,
            Expr::Var(name) => *values.get(name)?,
            Expr::Abs(inner) => inner.eval(values)?.abs(),
            Expr::Unary { op, inner } => {
                let v = inner.eval(values)?;
                match op {
                    UnaryOp::Neg => -v,
                    UnaryOp::Not => {
                        if v == 0.0 {
                            1.0
                        } else {
                            0.0
                        }
                    }
                }
            }
            Expr::Binary { op, left, right } => {
                let l = left.eval(values)?;
                let r = right.eval(values)?;
                match op {
                    BinaryOp::Add => l + r,
                    BinaryOp::Sub => l - r,
                    BinaryOp::Mul => l * r,
                    BinaryOp::Div => {
                        if r == 0.0 {
                            return None;
                        }
                        l / r
                    }
                    BinaryOp::Gt => f64::from(l > r),
                    BinaryOp::Ge => f64::from(l >= r),
                    BinaryOp::Lt => f64::from(l < r),
                    BinaryOp::Le => f64::from(l <= r),
                    BinaryOp::Eq => f64::from((l - r).abs() <= 1e-12),
                    BinaryOp::Ne => f64::from((l - r).abs() > 1e-12),
                    BinaryOp::And => f64::from(l != 0.0 && r != 0.0),
                    BinaryOp::Or => f64::from(l != 0.0 || r != 0.0),
                }
            }
        };
        if res.is_finite() { Some(res) } else { None }
    }
}

fn tokenize(input: &str) -> Result<Vec<Token>, String> {
    let chars: Vec<char> = input.chars().collect();
    let mut i = 0;
    let mut tokens = Vec::new();
    while i < chars.len() {
        let ch = chars[i];
        if ch.is_whitespace() {
            i += 1;
            continue;
        }
        if ch.is_ascii_digit()
            || (ch == '.' && i + 1 < chars.len() && chars[i + 1].is_ascii_digit())
        {
            let start = i;
            while i < chars.len() && (chars[i].is_ascii_digit() || chars[i] == '.') {
                i += 1;
            }
            let raw: String = chars[start..i].iter().collect();
            let num = raw
                .parse::<f64>()
                .map_err(|_| format!("无效数字 `{raw}`"))?;
            tokens.push(Token::Number(num));
            continue;
        }
        if ch.is_ascii_alphabetic() || ch == '_' {
            let start = i;
            while i < chars.len() && (chars[i].is_ascii_alphanumeric() || chars[i] == '_') {
                i += 1;
            }
            let ident: String = chars[start..i].iter().collect();
            let upper = ident.to_ascii_uppercase();
            match upper.as_str() {
                "AND" => tokens.push(Token::And),
                "OR" => tokens.push(Token::Or),
                "NOT" => tokens.push(Token::Not),
                _ => tokens.push(Token::Ident(upper)),
            }
            continue;
        }
        let next = chars.get(i + 1).copied();
        match (ch, next) {
            ('>', Some('=')) => {
                tokens.push(Token::Ge);
                i += 2;
            }
            ('<', Some('=')) => {
                tokens.push(Token::Le);
                i += 2;
            }
            ('=', Some('=')) => {
                tokens.push(Token::Eq);
                i += 2;
            }
            ('!', Some('=')) => {
                tokens.push(Token::Ne);
                i += 2;
            }
            ('&', Some('&')) => {
                tokens.push(Token::And);
                i += 2;
            }
            ('|', Some('|')) => {
                tokens.push(Token::Or);
                i += 2;
            }
            ('+', _) => {
                tokens.push(Token::Plus);
                i += 1;
            }
            ('-', _) => {
                tokens.push(Token::Minus);
                i += 1;
            }
            ('*', _) => {
                tokens.push(Token::Star);
                i += 1;
            }
            ('/', _) => {
                tokens.push(Token::Slash);
                i += 1;
            }
            ('(', _) => {
                tokens.push(Token::LParen);
                i += 1;
            }
            (')', _) => {
                tokens.push(Token::RParen);
                i += 1;
            }
            ('>', _) => {
                tokens.push(Token::Gt);
                i += 1;
            }
            ('<', _) => {
                tokens.push(Token::Lt);
                i += 1;
            }
            ('!', _) => {
                tokens.push(Token::Not);
                i += 1;
            }
            _ => return Err(format!("无法识别的字符 `{ch}`")),
        }
    }
    if tokens.is_empty() {
        return Err("表达式为空".to_string());
    }
    Ok(tokens)
}

struct Parser {
    tokens: Vec<Token>,
    pos: usize,
}

impl Parser {
    fn peek(&self) -> Option<&Token> {
        self.tokens.get(self.pos)
    }

    fn next(&mut self) -> Option<Token> {
        let tok = self.tokens.get(self.pos).cloned()?;
        self.pos += 1;
        Some(tok)
    }

    fn parse_or(&mut self) -> Result<Expr, String> {
        let mut left = self.parse_and()?;
        while matches!(self.peek(), Some(Token::Or)) {
            self.next();
            let right = self.parse_and()?;
            left = Expr::Binary {
                op: BinaryOp::Or,
                left: Box::new(left),
                right: Box::new(right),
            };
        }
        Ok(left)
    }

    fn parse_and(&mut self) -> Result<Expr, String> {
        let mut left = self.parse_cmp()?;
        while matches!(self.peek(), Some(Token::And)) {
            self.next();
            let right = self.parse_cmp()?;
            left = Expr::Binary {
                op: BinaryOp::And,
                left: Box::new(left),
                right: Box::new(right),
            };
        }
        Ok(left)
    }

    fn parse_cmp(&mut self) -> Result<Expr, String> {
        let mut left = self.parse_add()?;
        loop {
            let op = match self.peek() {
                Some(Token::Gt) => BinaryOp::Gt,
                Some(Token::Ge) => BinaryOp::Ge,
                Some(Token::Lt) => BinaryOp::Lt,
                Some(Token::Le) => BinaryOp::Le,
                Some(Token::Eq) => BinaryOp::Eq,
                Some(Token::Ne) => BinaryOp::Ne,
                _ => break,
            };
            self.next();
            let right = self.parse_add()?;
            left = Expr::Binary {
                op,
                left: Box::new(left),
                right: Box::new(right),
            };
        }
        Ok(left)
    }

    fn parse_add(&mut self) -> Result<Expr, String> {
        let mut left = self.parse_mul()?;
        loop {
            let op = match self.peek() {
                Some(Token::Plus) => BinaryOp::Add,
                Some(Token::Minus) => BinaryOp::Sub,
                _ => break,
            };
            self.next();
            let right = self.parse_mul()?;
            left = Expr::Binary {
                op,
                left: Box::new(left),
                right: Box::new(right),
            };
        }
        Ok(left)
    }

    fn parse_mul(&mut self) -> Result<Expr, String> {
        let mut left = self.parse_unary()?;
        loop {
            let op = match self.peek() {
                Some(Token::Star) => BinaryOp::Mul,
                Some(Token::Slash) => BinaryOp::Div,
                _ => break,
            };
            self.next();
            let right = self.parse_unary()?;
            left = Expr::Binary {
                op,
                left: Box::new(left),
                right: Box::new(right),
            };
        }
        Ok(left)
    }

    fn parse_unary(&mut self) -> Result<Expr, String> {
        match self.peek() {
            Some(Token::Plus) => {
                self.next();
                self.parse_unary()
            }
            Some(Token::Minus) => {
                self.next();
                Ok(Expr::Unary {
                    op: UnaryOp::Neg,
                    inner: Box::new(self.parse_unary()?),
                })
            }
            Some(Token::Not) => {
                self.next();
                Ok(Expr::Unary {
                    op: UnaryOp::Not,
                    inner: Box::new(self.parse_unary()?),
                })
            }
            _ => self.parse_primary(),
        }
    }

    fn parse_primary(&mut self) -> Result<Expr, String> {
        match self.next() {
            Some(Token::Number(n)) => Ok(Expr::Number(n)),
            Some(Token::Ident(name)) => {
                if name == "ABS" && matches!(self.peek(), Some(Token::LParen)) {
                    self.next();
                    let arg = self.parse_or()?;
                    if !matches!(self.next(), Some(Token::RParen)) {
                        return Err("ABS(...) 缺少右括号".to_string());
                    }
                    Ok(Expr::Abs(Box::new(arg)))
                } else {
                    Ok(Expr::Var(name))
                }
            }
            Some(Token::LParen) => {
                let inner = self.parse_or()?;
                if !matches!(self.next(), Some(Token::RParen)) {
                    return Err("缺少右括号".to_string());
                }
                Ok(inner)
            }
            _ => Err("缺少操作数".to_string()),
        }
    }
}
