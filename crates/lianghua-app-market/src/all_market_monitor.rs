use crate::{
    daily_baseline::{self, DailyBaseline},
    open_monitor_result_conn as open_result_conn,
};
use std::{
    collections::{HashMap, HashSet, hash_map::DefaultHasher},
    hash::{Hash, Hasher},
    sync::{Arc, Mutex, OnceLock},
    time::Instant,
};

use chrono::{FixedOffset, NaiveDateTime, Timelike, Utc};
use duckdb::{Connection, params};
use rayon::prelude::*;
use serde::Serialize;

use crate::{
    crawler::{SinaQuote, default_realtime_index_ts_codes},
    data::tools::{
        CyqChenFieldInjector, FiveDayFieldInjector, FundamentalFieldInjector, SectorFieldInjector,
        SimilarityRankFieldInjector, calc_zhang_pct,
        collect_used_five_day_runtime_keys_with_source, collect_used_fundamental_runtime_keys,
        collect_used_sector_runtime_keys, inject_stock_extra_fields, rt_max_len,
    },
    data::{
        DataReader, RowData, SIMILARITY_RUNTIME_FIELDS, five_day_intraday_db_path, ind_toml_path,
        load_stock_list, load_trade_date_list, result_db_path, score_rule_path,
        similarity_active_config_key, similarity_db_path, source_db_path,
    },
    download::ind_calc::{IndsCache, cache_ind_build, calc_inds_into_rt_lossy},
    expr::{
        eval::{Runtime, Value},
        parser::{Expr, Stmt, Stmts},
        validation::estimate_expression_warmup,
    },
    utils::utils::board_category,
};
use crate::{
    intraday_monitor::{
        CompiledIntradayMonitorTemplate, DEFAULT_ADJ_TYPE, IntradayMonitorTemplate,
        RUNTIME_INPUT_KEYS, ReadyIntradayMonitorTemplate, add_indicator_input_runtime_keys,
        collect_intraday_template_cyq_chen_keys, collect_intraday_template_runtime_keys,
        compile_intraday_templates, normalize_runtime_row_data,
    },
    realtime::{
        RealtimeFetchMeta, fetch_all_market_mixed_realtime_quote_map_for_codes,
        fetch_all_market_realtime_quote_map_for_codes,
        fetch_all_market_tencent_realtime_quote_map_for_codes, normalize_quote_time,
    },
};
use lianghua_app_expression::{
    RT_AVERAGE_PRICE, RT_FALL_FROM_HIGH_PCT, RT_MARKET_AVG_PCT, RT_MARKET_MEDIAN_PCT,
    RT_OPEN_CHANGE_PCT, RT_OPENING_VOLUME_RATIO_HIGH, RT_REBOUND_FROM_LOW_PCT,
    RT_SEC_CONCEPT_CHANGE_PCT, RT_SEC_CONCEPT_RANK, RT_SEC_INDUSTRY_CHANGE_PCT,
    RT_SEC_INDUSTRY_RANK, RT_TRADING_MINUTES, RT_VIRTUAL_AMOUNT, RT_VIRTUAL_VOLUME,
    RT_VIRTUAL_VOLUME_RATIO, RT_VOLUME_RATIO,
};
use lianghua_app_shared::{build_concepts_map, build_core_concepts_map, concept_source_stamp};
use lianghua_data::data::sector_fields::{SECTOR_RUNTIME_FIELDS, is_pseudo_concept};

#[derive(Debug, Clone)]
struct StockMeta {
    ts_code: String,
    name: String,
    board: String,
    industry: String,
    total_mv_yi: Option<f64>,
    concept: String,
    core_concept: String,
}

#[derive(Debug, Clone)]
pub(super) struct SourceMetaCacheEntry {
    stocks: Vec<StockMeta>,
    warning: Option<String>,
}

#[derive(Debug, Clone, Copy, Default)]
struct SimilaritySnapshot {
    rank: Option<i64>,
    defense_rank: Option<i64>,
    adv_score: Option<f64>,
    def_score: Option<f64>,
    bmv: Option<f64>,
    dd8: Option<f64>,
    s15: Option<f64>,
    peak: Option<f64>,
}

impl SimilaritySnapshot {
    fn value_at(&self, idx: usize) -> Option<f64> {
        match idx {
            0 => self.rank.map(|v| v as f64),
            1 => self.defense_rank.map(|v| v as f64),
            2 => self.adv_score,
            3 => self.def_score,
            4 => self.bmv,
            5 => self.dd8,
            6 => self.s15,
            7 => self.peak,
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Default)]
struct RuleMetricHints {
    progress_hint: Option<String>,
    intraday_watch_hint: Option<String>,
    similarity_score_hint: Option<String>,
    five_day_score_hint: Option<String>,
    sector_score_hint: Option<String>,
    composite_hint: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct AllMarketStrategyTrigger {
    pub rule_id: String,
    pub rule_name: String,
    pub tags: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub progress_hint: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub intraday_watch_hint: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub similarity_score_hint: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub five_day_score_hint: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sector_score_hint: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub composite_hint: Option<String>,
    pub trade_date: String,
    pub days_ago: usize,
    pub progress: Option<f64>,
    pub intraday_watch: Option<f64>,
    pub similarity_score: Option<f64>,
    pub five_day_score: Option<f64>,
    pub sector_score: Option<f64>,
    pub composite_score: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub composite_weights: Option<[f64; 5]>,
}

#[derive(Debug, Clone, Default)]
struct RankContext {
    strategy_triggers: Vec<AllMarketStrategyTrigger>,
    max_trigger_progress: Option<f64>,
    similarity_rank: Option<i64>,
    similarity_defense_rank: Option<i64>,
    similarity: SimilaritySnapshot,
}

#[derive(Debug, Clone)]
struct RankCacheEntry {
    source_stamp: String,
    rank_date: String,
    ranks: Arc<HashMap<String, RankContext>>,
}

#[derive(Debug, Clone, Serialize)]
pub struct AllMarketTemplateHit {
    pub template_id: String,
    pub template_name: String,
}

#[derive(Debug, Serialize)]
pub struct AllMarketMonitorRow {
    pub ts_code: String,
    pub name: String,
    pub board: String,
    pub industry: String,
    pub concept: String,
    pub core_concept: String,
    pub strategy_triggers: Vec<AllMarketStrategyTrigger>,
    pub max_trigger_progress: Option<f64>,
    pub max_intraday_watch: Option<f64>,
    pub max_similarity_score: Option<f64>,
    pub max_five_day_score: Option<f64>,
    pub max_sector_score: Option<f64>,
    pub composite_score: Option<f64>,
    pub similarity_rank: Option<i64>,
    pub similarity_defense_rank: Option<i64>,
    #[serde(skip)]
    similarity_metrics: SimilaritySnapshot,
    pub realtime_trade_date: Option<String>,
    pub realtime_price: Option<f64>,
    pub realtime_open: Option<f64>,
    pub realtime_high: Option<f64>,
    pub realtime_low: Option<f64>,
    pub realtime_pre_close: Option<f64>,
    pub realtime_avg_price: Option<f64>,
    pub realtime_change_pct: Option<f64>,
    pub realtime_change_open_pct: Option<f64>,
    pub realtime_vol: Option<f64>,
    pub realtime_amount: Option<f64>,
    pub realtime_vol_ratio: Option<f64>,
    pub realtime_vol_ratio_high: Option<f64>,
    pub realtime_vol_ratio_opening_high: Option<f64>,
    pub return_5d_pct: Option<f64>,
    pub other_sort_value: Option<f64>,
    pub template_hits: Option<Vec<AllMarketTemplateHit>>,
    pub total_mv_yi: Option<f64>,
    pub refreshed_at: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct AllMarketIndexRow {
    pub ts_code: String,
    pub name: String,
    pub realtime_trade_date: Option<String>,
    pub realtime_price: Option<f64>,
    pub realtime_change_pct: Option<f64>,
    pub realtime_amount: Option<f64>,
}

#[derive(Debug, Default, Serialize)]
pub struct AllMarketMonitorTimings {
    pub metadata_ms: f64,
    pub quotes_ms: f64,
    pub volume_ratio_ms: f64,
    pub rows_ms: f64,
    pub templates_ms: f64,
    pub other_sort_ms: f64,
    pub indices_ms: f64,
    pub total_ms: f64,
}

#[derive(Debug, Serialize)]
pub struct AllMarketMonitorSnapshotData {
    pub rows: Vec<AllMarketMonitorRow>,
    pub index_rows: Vec<AllMarketIndexRow>,
    pub data_version: Option<String>,
    pub has_new_data: bool,
    pub market_active: bool,
    pub market_status_message: Option<String>,
    pub refreshed_at: Option<String>,
    pub rank_date: Option<String>,
    pub requested_count: usize,
    pub fetched_count: usize,
    pub template_warning_message: Option<String>,
    pub volume_ratio_status_message: Option<String>,
    pub volume_ratio_has_tasks: bool,
    pub volume_ratio_source_statuses: Vec<super::volume_ratio::VolumeRatioSourceStatus>,
    pub realtime_source_statuses: Vec<super::realtime::RealtimeSourceStatus>,
    pub timings: AllMarketMonitorTimings,
}

pub(crate) fn check_market_activity(
    now: NaiveDateTime,
    quotes: &HashMap<String, SinaQuote>,
    calendar_trading_day: impl FnOnce() -> Option<bool>,
) -> (bool, Option<String>) {
    let seconds = now.time().num_seconds_from_midnight();
    let session_start = if (9 * 3600 + 30 * 60..11 * 3600 + 30 * 60).contains(&seconds) {
        9 * 3600 + 30 * 60
    } else if (13 * 3600..15 * 3600).contains(&seconds) {
        13 * 3600
    } else {
        return (
            false,
            Some("非连续交易时段，已刷新一次并暂停爬虫".to_string()),
        );
    };
    let mut available = 0;
    let mut fresh = 0;
    let mut freshness_by_timestamp = HashMap::new();
    for quote in quotes
        .values()
        .filter(|quote| quote.price.is_finite() && quote.price > 0.0)
    {
        available += 1;
        let is_fresh = freshness_by_timestamp
            .entry((quote.date.as_str(), quote.time.as_str()))
            .or_insert_with(|| {
                let timestamp = normalize_quote_trade_date(&quote.date)
                    .zip(normalize_quote_time(&quote.time))
                    .and_then(|(date, time)| {
                        NaiveDateTime::parse_from_str(&format!("{date} {time}"), "%Y%m%d %H:%M:%S")
                            .ok()
                    });
                timestamp.is_some_and(|timestamp| {
                    let age = (now - timestamp).num_seconds();
                    timestamp.date() == now.date()
                        && timestamp.time().num_seconds_from_midnight() >= session_start
                        && (0..=180).contains(&age)
                })
            });
        fresh += usize::from(*is_fresh);
    }
    if available > 0 && fresh * 2 > available {
        // 当天多数有效行情能纠正缺失、过期或误标休市的本地交易日历。
        return (true, None);
    }
    let reason = if calendar_trading_day() == Some(false) {
        "本地日历未标为交易日，且行情未确认当前正在交易"
    } else {
        "行情日期或更新时间未确认当前正在交易"
    };
    (false, Some(format!("{reason}，已刷新一次并暂停爬虫")))
}

static SOURCE_META_CACHE: OnceLock<Mutex<HashMap<String, Arc<SourceMetaCacheEntry>>>> =
    OnceLock::new();
static RANK_CONTEXT_CACHE: OnceLock<Mutex<HashMap<String, RankCacheEntry>>> = OnceLock::new();
static TEMPLATE_RUNTIME_CACHE: OnceLock<
    Mutex<HashMap<String, Arc<AllMarketTemplateRuntimeCacheEntry>>>,
> = OnceLock::new();
static OTHER_SORT_DAILY_VALUE_CACHE: OnceLock<
    Mutex<HashMap<String, Arc<HashMap<String, Option<f64>>>>>,
> = OnceLock::new();
static SCORE_RULE_LAYER_CACHE: OnceLock<Mutex<HashMap<String, Arc<ScoreRuleLayerCacheEntry>>>> =
    OnceLock::new();
static LATEST_MONITOR_QUOTES: OnceLock<
    Mutex<Option<(Instant, HashMap<String, SinaQuote>, RealtimeFetchMeta)>>,
> = OnceLock::new();

pub fn lookup_latest_monitor_quote(ts_code: &str) -> Option<(SinaQuote, RealtimeFetchMeta)> {
    let cache = LATEST_MONITOR_QUOTES.get()?;
    let guard = cache.lock().ok()?;
    let (captured_at, quotes, meta) = guard.as_ref()?;
    if captured_at.elapsed() > std::time::Duration::from_secs(30) {
        return None;
    }
    let quote = quotes.get(ts_code)?.clone();
    Some((quote, meta.clone()))
}

struct ScoreRuleLayerCacheEntry {
    stamp: Option<(Option<std::time::SystemTime>, u64)>,
    watch_templates: Arc<Vec<IntradayMonitorTemplate>>,
    similarity_templates: Arc<Vec<IntradayMonitorTemplate>>,
    five_day_templates: Arc<Vec<IntradayMonitorTemplate>>,
    sector_templates: Arc<Vec<IntradayMonitorTemplate>>,
    composite_weights: Arc<HashMap<String, [f64; 5]>>,
}

#[derive(Debug, Clone, Default)]
struct UsedTemplateFields {
    quote_cols_mask: u16,
    rt_open_change_pct: bool,
    rt_fall_from_high_pct: bool,
    rt_rebound_from_low_pct: bool,
    rt_volume_ratio: bool,
    rt_opening_volume_ratio_high: bool,
    rt_average_price: bool,
    rt_virtual_volume: bool,
    rt_virtual_amount: bool,
    rt_virtual_volume_ratio: bool,
    rt_market_avg_pct: bool,
    rt_market_median_pct: bool,
    rt_trading_minutes: bool,
    rt_sec_concept_change_pct: bool,
    rt_sec_concept_rank: bool,
    rt_sec_industry_change_pct: bool,
    rt_sec_industry_rank: bool,
    similarity_fields_mask: u8,
    zhang: bool,
    board_id: bool,
    total_mv_yi: bool,
}

impl UsedTemplateFields {
    fn from_programs(
        programs: &[&Stmts],
        indicator_cache: &[IndsCache],
        include_all_rt_for_tests: bool,
    ) -> Self {
        let mut idents = HashSet::new();
        for program in programs {
            collect_program_idents(program, &mut idents);
        }
        for ind in indicator_cache {
            collect_program_idents(&ind.expr, &mut idents);
        }
        let mut out = Self::default();
        if !indicator_cache.is_empty() || include_all_rt_for_tests {
            out.quote_cols_mask = (1u16 << RUNTIME_INPUT_KEYS.len()) - 1;
        } else {
            for (idx, key) in RUNTIME_INPUT_KEYS.iter().enumerate() {
                if idents.contains(*key) {
                    out.quote_cols_mask |= 1u16 << idx;
                }
            }
        }
        let has = |key: &str| include_all_rt_for_tests || idents.contains(key);
        out.rt_open_change_pct = has(RT_OPEN_CHANGE_PCT);
        out.rt_fall_from_high_pct = has(RT_FALL_FROM_HIGH_PCT);
        out.rt_rebound_from_low_pct = has(RT_REBOUND_FROM_LOW_PCT);
        out.rt_volume_ratio = has(RT_VOLUME_RATIO);
        out.rt_opening_volume_ratio_high = has(RT_OPENING_VOLUME_RATIO_HIGH);
        out.rt_average_price = has(RT_AVERAGE_PRICE);
        out.rt_virtual_volume = has(RT_VIRTUAL_VOLUME);
        out.rt_virtual_amount = has(RT_VIRTUAL_AMOUNT);
        out.rt_virtual_volume_ratio = has(RT_VIRTUAL_VOLUME_RATIO);
        out.rt_market_avg_pct = has(RT_MARKET_AVG_PCT);
        out.rt_market_median_pct = has(RT_MARKET_MEDIAN_PCT);
        out.rt_trading_minutes = has(RT_TRADING_MINUTES);
        out.rt_sec_concept_change_pct = has(RT_SEC_CONCEPT_CHANGE_PCT);
        out.rt_sec_concept_rank = has(RT_SEC_CONCEPT_RANK);
        out.rt_sec_industry_change_pct = has(RT_SEC_INDUSTRY_CHANGE_PCT);
        out.rt_sec_industry_rank = has(RT_SEC_INDUSTRY_RANK);
        for (idx, key) in SIMILARITY_RUNTIME_FIELDS.iter().enumerate() {
            if has(key) {
                out.similarity_fields_mask |= 1u8 << idx;
            }
        }
        out.zhang = has("ZHANG");
        out.board_id = has("BOARD_ID");
        out.total_mv_yi = has("TOTAL_MV_YI");
        out
    }

    fn needs_quote_col(&self, idx: usize) -> bool {
        (self.quote_cols_mask & (1u16 << idx)) != 0
    }

    fn needs_similarity_field(&self, idx: usize) -> bool {
        (self.similarity_fields_mask & (1u8 << idx)) != 0
    }

    fn needs_virtual_vol(&self) -> bool {
        self.rt_virtual_volume || self.rt_virtual_amount || self.rt_virtual_volume_ratio
    }
}

/// 缓存的单股历史基座：静态列与可变价量列均以 `Arc` 共享，盘中刷新零拷贝覆盖末位。
struct CachedStockRuntimeBase {
    last_trade_date: Option<String>,
    base_len: usize,
    static_cols: Vec<(String, Arc<Vec<Option<f64>>>)>,
    mutable_cols: Vec<(usize, Arc<Vec<Option<f64>>>)>,
    similarity_histories: [Option<Arc<Vec<Option<f64>>>>; 8],
}

impl CachedStockRuntimeBase {
    fn from_row_data(mut row_data: RowData, used_fields: &UsedTemplateFields) -> Self {
        let base_len = row_data.trade_dates.len();
        let last_trade_date = row_data.trade_dates.pop();
        let mut mutable_cols = Vec::new();
        for (idx, key) in RUNTIME_INPUT_KEYS.iter().enumerate() {
            if let Some(series) = row_data.cols.remove(*key)
                && used_fields.needs_quote_col(idx)
            {
                mutable_cols.push((idx, Arc::new(series)));
            }
        }
        let similarity_histories: [Option<Arc<Vec<Option<f64>>>>; 8] = std::array::from_fn(|idx| {
            let key = SIMILARITY_RUNTIME_FIELDS[idx];
            if used_fields.needs_similarity_field(idx) {
                row_data.cols.remove(key).map(Arc::new)
            } else {
                row_data.cols.remove(key);
                None
            }
        });
        let mut static_cols = Vec::with_capacity(row_data.cols.len());
        for (name, mut series) in row_data.cols {
            let is_constant = name == "ZHANG" || name == "BOARD_ID";
            let keep = match name.as_str() {
                "ZHANG" => used_fields.zhang,
                "BOARD_ID" => used_fields.board_id,
                "TOTAL_MV_YI" => used_fields.total_mv_yi,
                _ => true,
            };
            if !keep {
                continue;
            }
            let pad = if is_constant {
                series.last().copied().flatten()
            } else {
                None
            };
            series.push(pad);
            static_cols.push((name, Arc::new(series)));
        }
        Self {
            last_trade_date,
            base_len,
            static_cols,
            mutable_cols,
            similarity_histories,
        }
    }
}

struct AllMarketTemplateRuntimeCacheEntry {
    cache_key: String,
    cache_prefix: String,
    template_order: Vec<String>,
    compiled_templates: HashMap<String, CompiledIntradayMonitorTemplate>,
    base_stocks: HashMap<String, CachedStockRuntimeBase>,
    used_fields: UsedTemplateFields,
    indicator_cache: Vec<IndsCache>,
    cyq_chen_runtime_keys: HashSet<String>,
    warning_messages: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum TemplateRuntimeDataMode {
    QuoteOnly,
    History,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RealtimeQuoteProvider {
    Sina,
    Tencent,
    Mixed,
}

impl RealtimeQuoteProvider {
    fn parse(raw: Option<&str>) -> Result<Self, String> {
        let normalized = raw
            .map(|value| value.trim().to_ascii_lowercase())
            .unwrap_or_else(|| "sina".to_string());
        match normalized.as_str() {
            "" | "sina" | "sinajs" => Ok(Self::Sina),
            "tencent" | "qq" | "gtimg" => Ok(Self::Tencent),
            "mixed" => Ok(Self::Mixed),
            _ => Err("实时行情源仅支持 sina、tencent 或 mixed".to_string()),
        }
    }

    fn opposite(self) -> Self {
        match self {
            Self::Sina => Self::Tencent,
            Self::Tencent | Self::Mixed => Self::Sina,
        }
    }
}

pub(super) fn source_meta_cache() -> &'static Mutex<HashMap<String, Arc<SourceMetaCacheEntry>>> {
    SOURCE_META_CACHE.get_or_init(|| Mutex::new(HashMap::new()))
}

fn rank_context_cache() -> &'static Mutex<HashMap<String, RankCacheEntry>> {
    RANK_CONTEXT_CACHE.get_or_init(|| Mutex::new(HashMap::new()))
}

fn load_rank_context(
    conn: &Connection,
    lookback_days: usize,
    rule_tags_map: &HashMap<String, Vec<String>>,
    rule_hints_map: &HashMap<String, RuleMetricHints>,
    quote_trade_date: Option<&str>,
) -> Result<RankCacheEntry, String> {
    let lookback_days = lookback_days.clamp(1, 20);
    let cutoff_date = quote_trade_date
        .map(str::trim)
        .filter(|value| !value.is_empty());
    let mut rank_date = String::new();
    let mut ranks: HashMap<String, RankContext> = HashMap::new();

    let has_triggers = conn
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM information_schema.tables WHERE table_schema='main' AND table_name='strategy_triggers')",
            [],
            |row| row.get::<_, bool>(0),
        )
        .unwrap_or(false);
    if has_triggers {
        let mut recent_dates: Vec<String> = Vec::with_capacity(lookback_days);
        if let Some(cutoff) = cutoff_date {
            let mut date_stmt = conn
                .prepare(
                    "SELECT DISTINCT trade_date FROM strategy_triggers WHERE trade_date IS NOT NULL AND trade_date < ? ORDER BY trade_date DESC LIMIT ?",
                )
                .map_err(|e| format!("预编译监控触发日期失败: {e}"))?;
            let mut date_rows = date_stmt
                .query(params![cutoff, lookback_days as i64])
                .map_err(|e| format!("查询监控触发日期失败: {e}"))?;
            while let Some(row) = date_rows
                .next()
                .map_err(|e| format!("读取监控触发日期失败: {e}"))?
            {
                let td: String = row.get(0).map_err(|e| format!("读取触发日期失败: {e}"))?;
                if !td.trim().is_empty() {
                    recent_dates.push(td);
                }
            }
        } else {
            let mut date_stmt = conn
                .prepare(
                    "SELECT DISTINCT trade_date FROM strategy_triggers WHERE trade_date IS NOT NULL ORDER BY trade_date DESC LIMIT ?",
                )
                .map_err(|e| format!("预编译监控触发日期失败: {e}"))?;
            let mut date_rows = date_stmt
                .query([lookback_days as i64])
                .map_err(|e| format!("查询监控触发日期失败: {e}"))?;
            while let Some(row) = date_rows
                .next()
                .map_err(|e| format!("读取监控触发日期失败: {e}"))?
            {
                let td: String = row.get(0).map_err(|e| format!("读取触发日期失败: {e}"))?;
                if !td.trim().is_empty() {
                    recent_dates.push(td);
                }
            }
        }

        if let Some(latest) = recent_dates.first() {
            rank_date = latest.clone();
            let date_to_days_ago: HashMap<String, usize> = recent_dates
                .iter()
                .enumerate()
                .map(|(idx, td)| (td.clone(), idx))
                .collect();
            let placeholders = vec!["?"; recent_dates.len()].join(", ");
            let sql = format!(
                "SELECT trade_date, ts_code, rule_id, rule_name, fields_json FROM strategy_triggers WHERE trade_date IN ({placeholders})"
            );
            let mut stmt = conn
                .prepare(&sql)
                .map_err(|e| format!("预编译监控策略触发失败: {e}"))?;
            let param_refs: Vec<&dyn duckdb::ToSql> = recent_dates
                .iter()
                .map(|d| d as &dyn duckdb::ToSql)
                .collect();
            let mut rows = stmt
                .query(param_refs.as_slice())
                .map_err(|e| format!("查询监控策略触发失败: {e}"))?;
            while let Some(row) = rows
                .next()
                .map_err(|e| format!("读取监控策略触发失败: {e}"))?
            {
                let trade_date: String = row
                    .get::<_, Option<String>>(0)
                    .map_err(|e| format!("读取触发日期失败: {e}"))?
                    .unwrap_or_default();
                let Some(&days_ago) = date_to_days_ago.get(&trade_date) else {
                    continue;
                };
                let ts_code: String = row.get(1).map_err(|e| format!("读取触发代码失败: {e}"))?;
                if ts_code.trim().is_empty() {
                    continue;
                }
                let rule_id: String = row.get(2).map_err(|e| format!("读取策略ID失败: {e}"))?;
                let rule_name: String = row.get(3).map_err(|e| format!("读取策略名称失败: {e}"))?;
                let fields_json: String = row.get(4).unwrap_or_default();
                let progress = serde_json::from_str::<serde_json::Value>(&fields_json)
                    .ok()
                    .and_then(|val| val.get("progress").and_then(|v| v.as_f64()))
                    .filter(|v| v.is_finite());

                let tags = rule_tags_map.get(&rule_id).cloned().unwrap_or_default();
                let hints = rule_hints_map.get(&rule_id).cloned().unwrap_or_default();
                let entry = ranks.entry(ts_code).or_default();
                if let Some(existing) = entry
                    .strategy_triggers
                    .iter_mut()
                    .find(|item| item.rule_id == rule_id)
                {
                    let prefer_new = match (progress, existing.progress) {
                        (Some(pn), Some(pe)) => {
                            pn > pe || (pn == pe && days_ago < existing.days_ago)
                        }
                        (Some(_), None) => true,
                        (None, Some(_)) => false,
                        (None, None) => days_ago < existing.days_ago,
                    };
                    if prefer_new {
                        existing.rule_name = rule_name;
                        existing.tags = tags;
                        existing.progress_hint = hints.progress_hint;
                        existing.intraday_watch_hint = hints.intraday_watch_hint;
                        existing.similarity_score_hint = hints.similarity_score_hint;
                        existing.five_day_score_hint = hints.five_day_score_hint;
                        existing.sector_score_hint = hints.sector_score_hint;
                        existing.composite_hint = hints.composite_hint;
                        existing.trade_date = trade_date;
                        existing.days_ago = days_ago;
                        existing.progress = progress;
                    }
                } else {
                    entry.strategy_triggers.push(AllMarketStrategyTrigger {
                        rule_id,
                        rule_name,
                        tags,
                        progress_hint: hints.progress_hint,
                        intraday_watch_hint: hints.intraday_watch_hint,
                        similarity_score_hint: hints.similarity_score_hint,
                        five_day_score_hint: hints.five_day_score_hint,
                        sector_score_hint: hints.sector_score_hint,
                        composite_hint: hints.composite_hint,
                        trade_date,
                        days_ago,
                        progress,
                        intraday_watch: None,
                        similarity_score: None,
                        five_day_score: None,
                        sector_score: None,
                        composite_score: None,
                        composite_weights: None,
                    });
                }
            }
            for ctx in ranks.values_mut() {
                ctx.strategy_triggers.sort_by(|a, b| {
                    match (a.progress, b.progress) {
                        (Some(pa), Some(pb)) => pb.total_cmp(&pa),
                        (Some(_), None) => std::cmp::Ordering::Less,
                        (None, Some(_)) => std::cmp::Ordering::Greater,
                        (None, None) => std::cmp::Ordering::Equal,
                    }
                    .then_with(|| a.days_ago.cmp(&b.days_ago))
                    .then_with(|| a.rule_name.cmp(&b.rule_name))
                });
                ctx.max_trigger_progress = ctx
                    .strategy_triggers
                    .iter()
                    .filter_map(|t| t.progress)
                    .reduce(f64::max);
            }
        }
    }

    let similarity_current =
        crate::data::similarity_algorithm_is_current(conn, "similarity_db").unwrap_or(false);
    if similarity_current {
        let active_config_key = similarity_active_config_key(conn, "similarity_db")
            .ok()
            .flatten();
        let has_full_rank_table = active_config_key.is_some()
            && conn
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM information_schema.columns WHERE table_catalog='similarity_db' AND table_schema='main' AND table_name='strategy_trigger_similarity_rank' AND column_name='defense_score')",
                    [],
                    |row| row.get::<_, bool>(0),
                )
                .unwrap_or(false);
        if has_full_rank_table && let Some(config_key) = active_config_key {
            let sql = if cutoff_date.is_some() {
                r#"
                SELECT trade_date, ts_code, rank, defense_rank, ranking_score, defense_score,
                       prediction_signal, defense_signal, expected_s15_rate, expected_peak_close_pct
                FROM similarity_db.main.strategy_trigger_similarity_rank
                WHERE config_key = ?
                  AND trade_date = (
                      SELECT MAX(trade_date)
                      FROM similarity_db.main.strategy_trigger_similarity_rank
                      WHERE config_key = ? AND trade_date < ?
                  )
                "#
            } else {
                r#"
                SELECT trade_date, ts_code, rank, defense_rank, ranking_score, defense_score,
                       prediction_signal, defense_signal, expected_s15_rate, expected_peak_close_pct
                FROM similarity_db.main.strategy_trigger_similarity_rank
                WHERE config_key = ?
                  AND trade_date = (
                      SELECT MAX(trade_date)
                      FROM similarity_db.main.strategy_trigger_similarity_rank
                      WHERE config_key = ?
                  )
                "#
            };
            let mut stmt = conn
                .prepare(sql)
                .map_err(|e| format!("预编译监控相似指标失败: {e}"))?;
            let mut rows = match cutoff_date {
                Some(cutoff) => stmt.query(params![config_key, config_key, cutoff]),
                None => stmt.query(params![config_key, config_key]),
            }
            .map_err(|e| format!("查询监控相似指标失败: {e}"))?;
            while let Some(row) = rows
                .next()
                .map_err(|e| format!("读取监控相似指标失败: {e}"))?
            {
                let ts_code: String = row.get(1).map_err(|e| format!("读取排名代码失败: {e}"))?;
                if ts_code.trim().is_empty() {
                    continue;
                }
                if rank_date.is_empty() {
                    rank_date = row
                        .get::<_, Option<String>>(0)
                        .map_err(|e| format!("读取最新相似榜日期失败: {e}"))?
                        .unwrap_or_default();
                }
                let rank_val: Option<i64> =
                    row.get(2).map_err(|e| format!("读取相似排名失败: {e}"))?;
                let def_rank_val: Option<i64> = row
                    .get(3)
                    .map_err(|e| format!("读取相似排雷排名失败: {e}"))?;
                let snap = SimilaritySnapshot {
                    rank: rank_val,
                    defense_rank: def_rank_val,
                    adv_score: row.get(4).map_err(|e| format!("读取同波优势分失败: {e}"))?,
                    def_score: row.get(5).map_err(|e| format!("读取防守排雷分失败: {e}"))?,
                    bmv: row.get(6).map_err(|e| format!("读取收缩超额失败: {e}"))?,
                    dd8: row.get(7).map_err(|e| format!("读取收缩爆雷率失败: {e}"))?,
                    s15: row.get(8).map_err(|e| format!("读取冲高15%率失败: {e}"))?,
                    peak: row
                        .get(9)
                        .map_err(|e| format!("读取峰值收盘涨幅失败: {e}"))?,
                };
                if rank_val.is_none() && def_rank_val.is_none() && snap.adv_score.is_none() {
                    continue;
                }
                let entry = ranks.entry(ts_code).or_default();
                entry.similarity_rank = rank_val;
                entry.similarity_defense_rank = def_rank_val;
                entry.similarity = snap;
            }
        } else {
            let similarity_summary = conn
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM information_schema.tables WHERE table_catalog='similarity_db' AND table_schema='main' AND table_name='strategy_trigger_similarity_summary')",
                    [],
                    |row| row.get::<_, bool>(0),
                )
                .unwrap_or(false);
            if similarity_summary {
                let has_defense_rank = conn
                    .query_row(
                        "SELECT EXISTS(SELECT 1 FROM information_schema.columns WHERE table_catalog='similarity_db' AND table_schema='main' AND table_name='strategy_trigger_similarity_summary' AND column_name='defense_rank')",
                        [],
                        |row| row.get::<_, bool>(0),
                    )
                    .unwrap_or(false);
                let def_col = if has_defense_rank {
                    "defense_rank"
                } else {
                    "CAST(NULL AS BIGINT)"
                };
                let (sql, cutoff_param) = if let Some(cutoff) = cutoff_date {
                    (
                        format!(
                            r#"
                        SELECT trade_date, ts_code, rank, {def_col}
                        FROM similarity_db.main.strategy_trigger_similarity_summary
                        WHERE trade_date = (
                            SELECT MAX(trade_date)
                            FROM similarity_db.main.strategy_trigger_similarity_summary
                            WHERE trade_date < ?
                        )
                            AND (rank IS NOT NULL OR {def_col} IS NOT NULL)
                        "#
                        ),
                        Some(cutoff),
                    )
                } else {
                    (
                        format!(
                            r#"
                        SELECT trade_date, ts_code, rank, {def_col}
                        FROM similarity_db.main.strategy_trigger_similarity_summary
                        WHERE trade_date = (SELECT MAX(trade_date) FROM similarity_db.main.strategy_trigger_similarity_summary)
                            AND (rank IS NOT NULL OR {def_col} IS NOT NULL)
                        "#
                        ),
                        None,
                    )
                };
                let mut stmt = conn
                    .prepare(&sql)
                    .map_err(|e| format!("预编译监控相似排名失败: {e}"))?;
                let mut rows = match cutoff_param {
                    Some(cutoff) => stmt.query([cutoff]),
                    None => stmt.query([]),
                }
                .map_err(|e| format!("查询监控相似排名失败: {e}"))?;
                while let Some(row) = rows
                    .next()
                    .map_err(|e| format!("读取监控相似排名失败: {e}"))?
                {
                    let ts_code: String =
                        row.get(1).map_err(|e| format!("读取排名代码失败: {e}"))?;
                    if ts_code.trim().is_empty() {
                        continue;
                    }
                    if rank_date.is_empty() {
                        rank_date = row
                            .get::<_, Option<String>>(0)
                            .map_err(|e| format!("读取最新相似榜日期失败: {e}"))?
                            .unwrap_or_default();
                    }
                    let rank_val: Option<i64> =
                        row.get(2).map_err(|e| format!("读取相似排名失败: {e}"))?;
                    let def_rank_val: Option<i64> = row
                        .get(3)
                        .map_err(|e| format!("读取相似排雷排名失败: {e}"))?;
                    let entry = ranks.entry(ts_code).or_default();
                    entry.similarity_rank = rank_val;
                    entry.similarity_defense_rank = def_rank_val;
                    entry.similarity.rank = rank_val;
                    entry.similarity.defense_rank = def_rank_val;
                }
            }
        }
    }
    Ok(RankCacheEntry {
        source_stamp: String::new(),
        rank_date,
        ranks: Arc::new(ranks),
    })
}

fn template_runtime_cache()
-> &'static Mutex<HashMap<String, Arc<AllMarketTemplateRuntimeCacheEntry>>> {
    TEMPLATE_RUNTIME_CACHE.get_or_init(|| Mutex::new(HashMap::new()))
}

fn other_sort_daily_value_cache()
-> &'static Mutex<HashMap<String, Arc<HashMap<String, Option<f64>>>>> {
    OTHER_SORT_DAILY_VALUE_CACHE.get_or_init(|| Mutex::new(HashMap::new()))
}

use crate::calc_return_pct;

fn normalize_quote_trade_date(raw: &str) -> Option<String> {
    let digits: String = raw.chars().filter(|ch| ch.is_ascii_digit()).collect();
    if digits.len() == 8 {
        Some(digits)
    } else {
        None
    }
}

fn hash_to_hex<T: Hash>(value: &T) -> String {
    let mut hasher = DefaultHasher::new();
    value.hash(&mut hasher);
    format!("{:016x}", hasher.finish())
}

fn collect_expr_idents(expr: &Expr, out: &mut HashSet<String>) {
    match expr {
        Expr::Ident(name) => {
            out.insert(name.to_ascii_uppercase());
        }
        Expr::Call { args, .. } => {
            for arg in args {
                collect_expr_idents(arg, out);
            }
        }
        Expr::Unary { rhs, .. } => collect_expr_idents(rhs, out),
        Expr::Binary { lhs, rhs, .. } => {
            collect_expr_idents(lhs, out);
            collect_expr_idents(rhs, out);
        }
        Expr::Number(_) => {}
    }
}

fn collect_program_idents(program: &Stmts, out: &mut HashSet<String>) {
    for stmt in &program.item {
        match stmt {
            Stmt::Expr(expr) => collect_expr_idents(expr, out),
            Stmt::Assign { value, .. } => collect_expr_idents(value, out),
        }
    }
}

fn cached_score_rule_layers(source_path: &str) -> Arc<ScoreRuleLayerCacheEntry> {
    let stamp = std::fs::metadata(score_rule_path(source_path))
        .ok()
        .map(|metadata| (metadata.modified().ok(), metadata.len()));
    let cache = SCORE_RULE_LAYER_CACHE.get_or_init(|| Mutex::new(HashMap::new()));
    if let Ok(guard) = cache.lock()
        && let Some(entry) = guard.get(source_path)
        && entry.stamp == stamp
    {
        return Arc::clone(entry);
    }
    let mut watch_templates = Vec::new();
    let mut similarity_templates = Vec::new();
    let mut five_day_templates = Vec::new();
    let mut sector_templates = Vec::new();
    let mut composite_weights = HashMap::new();
    if let Ok(cfg) = crate::data::ScoreConfig::load(source_path) {
        for r in cfg.rule.into_iter().filter(|r| r.enabled) {
            let id = r.effective_id().to_string();
            if let Some(expr) = r
                .intraday_watch
                .as_deref()
                .map(str::trim)
                .filter(|expr| !expr.is_empty())
            {
                watch_templates.push(IntradayMonitorTemplate {
                    id: id.clone(),
                    name: r.name.clone(),
                    expression: expr.to_string(),
                });
            }
            if let Some(expr) = r
                .similarity_score
                .as_deref()
                .map(str::trim)
                .filter(|expr| !expr.is_empty())
            {
                similarity_templates.push(IntradayMonitorTemplate {
                    id: id.clone(),
                    name: r.name.clone(),
                    expression: expr.to_string(),
                });
            }
            if let Some(expr) = r
                .five_day_score
                .as_deref()
                .map(str::trim)
                .filter(|expr| !expr.is_empty())
            {
                five_day_templates.push(IntradayMonitorTemplate {
                    id: id.clone(),
                    name: r.name.clone(),
                    expression: expr.to_string(),
                });
            }
            if let Some(expr) = r
                .sector_score
                .as_deref()
                .map(str::trim)
                .filter(|expr| !expr.is_empty())
            {
                sector_templates.push(IntradayMonitorTemplate {
                    id: id.clone(),
                    name: r.name.clone(),
                    expression: expr.to_string(),
                });
            }
            composite_weights.insert(id, r.composite_weights.unwrap_or([1.0, 1.0, 1.0, 0.0, 0.0]));
        }
    }
    let entry = Arc::new(ScoreRuleLayerCacheEntry {
        stamp,
        watch_templates: Arc::new(watch_templates),
        similarity_templates: Arc::new(similarity_templates),
        five_day_templates: Arc::new(five_day_templates),
        sector_templates: Arc::new(sector_templates),
        composite_weights: Arc::new(composite_weights),
    });
    if let Ok(mut guard) = cache.lock() {
        guard.insert(source_path.to_string(), Arc::clone(&entry));
    }
    entry
}

fn compute_trigger_composite_score(
    progress: Option<f64>,
    intraday_watch: Option<f64>,
    similarity_score: Option<f64>,
    five_day_score: Option<f64>,
    sector_score: Option<f64>,
    weights: [f64; 5],
) -> Option<f64> {
    let mut weighted_sum = 0.0_f64;
    let mut active_weight = 0.0_f64;
    for (val, weight) in [
        (progress, weights[0]),
        (intraday_watch, weights[1]),
        (similarity_score, weights[2]),
        (five_day_score, weights[3]),
        (sector_score, weights[4]),
    ] {
        if weight.is_finite()
            && weight > 0.0
            && let Some(v) = val
            && v.is_finite()
        {
            weighted_sum += v * weight;
            active_weight += weight;
        }
    }
    (active_weight > 0.0).then_some(weighted_sum / active_weight)
}

fn expr_uses_ident(expr: &Expr, targets: &HashSet<&str>) -> bool {
    match expr {
        Expr::Ident(name) => targets.contains(name.to_ascii_uppercase().as_str()),
        Expr::Call { args, .. } => args.iter().any(|arg| expr_uses_ident(arg, targets)),
        Expr::Unary { rhs, .. } => expr_uses_ident(rhs, targets),
        Expr::Binary { lhs, rhs, .. } => {
            expr_uses_ident(lhs, targets) || expr_uses_ident(rhs, targets)
        }
        Expr::Number(_) => false,
    }
}

fn program_uses_ident(program: &Stmts, targets: &HashSet<&str>) -> bool {
    program.item.iter().any(|stmt| match stmt {
        Stmt::Expr(expr) => expr_uses_ident(expr, targets),
        Stmt::Assign { value, .. } => expr_uses_ident(value, targets),
    })
}

fn build_template_warning_message(messages: Vec<String>) -> Option<String> {
    let normalized = messages
        .into_iter()
        .map(|message| message.trim().to_string())
        .filter(|message| !message.is_empty())
        .collect::<Vec<_>>();

    match normalized.as_slice() {
        [] => None,
        [first] => Some(format!("模板计算异常: {first}")),
        [first, ..] => Some(format!(
            "模板计算异常共 {} 条，首条: {}",
            normalized.len(),
            first
        )),
    }
}

fn cached_template_runtime(
    source_path: &str,
    stocks: &[StockMeta],
    templates: &[IntradayMonitorTemplate],
    data_mode: TemplateRuntimeDataMode,
) -> Result<Arc<AllMarketTemplateRuntimeCacheEntry>, String> {
    let lookup_prefix = format!(
        "{}|tpl:{}|mode:{:?}|",
        source_path,
        hash_to_hex(
            &templates
                .iter()
                .map(|item| (item.id.trim(), item.name.trim(), item.expression.trim(),))
                .collect::<Vec<_>>()
        ),
        data_mode,
    );
    let source_stamps = [
        source_db_path(source_path),
        result_db_path(source_path),
        ind_toml_path(source_path),
        similarity_db_path(source_path),
        five_day_intraday_db_path(source_path),
    ]
    .map(|path| {
        std::fs::metadata(path)
            .ok()
            .map(|metadata| (metadata.modified().ok(), metadata.len()))
    });
    let stock_fingerprint = hash_to_hex(
        &stocks
            .iter()
            .map(|stock| (stock.ts_code.as_str(), stock.board.as_str()))
            .collect::<Vec<_>>(),
    );
    let today = Utc::now()
        .with_timezone(&FixedOffset::east_opt(8 * 3600).unwrap())
        .date_naive();
    let lookup_key = format!(
        "{lookup_prefix}stocks:{stock_fingerprint}|source:{}|date:{today}",
        hash_to_hex(&source_stamps)
    );
    // 命中时连编译、字段依赖分析和指标预热估算也一并跳过。
    if let Some(entry) = template_runtime_cache()
        .lock()
        .map_err(|_| "模板预热缓存锁已损坏".to_string())?
        .get(&lookup_key)
        .cloned()
    {
        return Ok(entry);
    }

    let compiled_templates = compile_intraday_templates(templates);
    let template_order = (|templates: &[IntradayMonitorTemplate]| -> Vec<String> {
        let mut seen = HashSet::new();
        let mut out = Vec::new();
        for template in templates {
            let id = template.id.trim();
            if id.is_empty() || !seen.insert(id.to_string()) {
                continue;
            }
            out.push(id.to_string());
        }
        out
    })(templates);
    let ready_programs = compiled_templates
        .values()
        .filter_map(|item| match item {
            CompiledIntradayMonitorTemplate::Ready(template) => Some(&template.ast),
            CompiledIntradayMonitorTemplate::Invalid { .. } => None,
        })
        .collect::<Vec<_>>();
    let mut required_runtime_keys = collect_intraday_template_runtime_keys(&ready_programs);
    let cyq_chen_runtime_keys = collect_intraday_template_cyq_chen_keys(&ready_programs);
    let fundamental_runtime_keys = collect_used_fundamental_runtime_keys(&ready_programs);
    let sector_runtime_keys = collect_used_sector_runtime_keys(&ready_programs);
    let five_day_runtime_keys =
        collect_used_five_day_runtime_keys_with_source(source_path, &ready_programs);
    required_runtime_keys.retain(|k| !five_day_runtime_keys.contains(k));
    let similarity_rank_keys = SIMILARITY_RUNTIME_FIELDS
        .iter()
        .copied()
        .collect::<HashSet<_>>();
    let uses_similarity_rank = ready_programs
        .iter()
        .any(|program| program_uses_ident(program, &similarity_rank_keys));
    let template_warmup_need = compiled_templates
        .values()
        .filter_map(|item| match item {
            CompiledIntradayMonitorTemplate::Ready(template) => Some(template.warmup_need),
            CompiledIntradayMonitorTemplate::Invalid { .. } => None,
        })
        .max()
        .unwrap_or(0);
    let indicator_cache = (|indicator_cache: Vec<IndsCache>,
                            required_runtime_keys: &HashSet<String>|
     -> Vec<IndsCache> {
        if required_runtime_keys.is_empty() {
            return Vec::new();
        }
        indicator_cache
            .into_iter()
            .filter(|item| required_runtime_keys.contains(item.name.trim()))
            .collect()
    })(
        cache_ind_build(source_path).unwrap_or_default(),
        &required_runtime_keys,
    );
    let indicator_warmup_need = if indicator_cache.is_empty() {
        0
    } else {
        add_indicator_input_runtime_keys(&mut required_runtime_keys);
        indicator_cache
            .iter()
            .filter_map(|ind| estimate_expression_warmup(&ind.expr).ok())
            .max()
            .unwrap_or(0)
    };
    let used_fields = UsedTemplateFields::from_programs(&ready_programs, &indicator_cache, false);
    let needs_history = data_mode == TemplateRuntimeDataMode::History
        || template_warmup_need > 0
        || indicator_warmup_need > 0
        || uses_similarity_rank
        || !cyq_chen_runtime_keys.is_empty()
        || !fundamental_runtime_keys.is_empty()
        || !sector_runtime_keys.is_empty()
        || !five_day_runtime_keys.is_empty();
    let need_rows = template_warmup_need.max(indicator_warmup_need) + 1;
    let ts_codes = stocks
        .iter()
        .map(|item| item.ts_code.clone())
        .collect::<Vec<_>>();

    let warning_messages = template_order
        .iter()
        .filter_map(|template_id| match compiled_templates.get(template_id) {
            Some(CompiledIntradayMonitorTemplate::Invalid { name, message }) => {
                Some(format!("{name}: {message}"))
            }
            _ => None,
        })
        .collect::<Vec<_>>();

    let has_ready_template = compiled_templates
        .values()
        .any(|item| matches!(item, CompiledIntradayMonitorTemplate::Ready(_)));
    if !has_ready_template || !needs_history {
        let entry = Arc::new(AllMarketTemplateRuntimeCacheEntry {
            cache_key: lookup_key.clone(),
            cache_prefix: lookup_prefix.clone(),
            template_order,
            compiled_templates,
            base_stocks: HashMap::new(),
            used_fields,
            indicator_cache,
            cyq_chen_runtime_keys,
            warning_messages,
        });
        let mut cache = template_runtime_cache()
            .lock()
            .map_err(|_| "模板预热缓存锁已损坏".to_string())?;
        cache.retain(|key, _| !key.starts_with(&lookup_prefix));
        cache.insert(lookup_key, entry.clone());
        return Ok(entry);
    }

    let needs_stock_db_rows = data_mode == TemplateRuntimeDataMode::QuoteOnly
        || template_warmup_need > 0
        || !indicator_cache.is_empty()
        || required_runtime_keys.iter().any(|k| {
            !SECTOR_RUNTIME_FIELDS.contains(&k.as_str())
                && !five_day_runtime_keys.contains(k)
                && !cyq_chen_runtime_keys.contains(k)
                && !fundamental_runtime_keys.contains(k)
                && !similarity_rank_keys.contains(k.as_str())
        });

    let (start_date, mut prepared_rows) = if needs_stock_db_rows {
        let mut reader = DataReader::new_with_runtime_keys(source_path, &required_runtime_keys)
            .map_err(|e| format!("模板预热初始化日K读取器失败: {e}"))?;
        let (start_date, end_date) =
            (|conn: &Connection, need_rows: usize| -> Result<(String, String), String> {
                let mut stmt = conn
                    .prepare(
                        r#"
            SELECT trade_date
            FROM (
                SELECT DISTINCT trade_date
                FROM stock_data
                WHERE adj_type = ?
                ORDER BY trade_date DESC
                LIMIT ?
            ) recent_dates
            ORDER BY trade_date ASC
            "#,
                    )
                    .map_err(|e| format!("预编译模板预热交易日窗口失败: {e}"))?;
                let mut rows = stmt
                    .query(params![DEFAULT_ADJ_TYPE, need_rows.max(1) as i64])
                    .map_err(|e| format!("查询模板预热交易日窗口失败: {e}"))?;
                let mut dates = Vec::new();

                while let Some(row) = rows
                    .next()
                    .map_err(|e| format!("读取模板预热交易日窗口失败: {e}"))?
                {
                    let trade_date: String = row
                        .get(0)
                        .map_err(|e| format!("读取模板预热交易日失败: {e}"))?;
                    if !trade_date.trim().is_empty() {
                        dates.push(trade_date);
                    }
                }

                let start_date = dates
                    .first()
                    .cloned()
                    .ok_or_else(|| "stock_data 没有可用于模板预热的交易日".to_string())?;
                let end_date = dates
                    .last()
                    .cloned()
                    .ok_or_else(|| "stock_data 没有可用于模板预热的交易日".to_string())?;
                Ok((start_date, end_date))
            })(&reader.conn, need_rows)?;
        reader.preload_market_cache(&start_date, &end_date)?;
        let raw_rows = reader.load_batch(&ts_codes, DEFAULT_ADJ_TYPE, &start_date, &end_date)?;
        let stock_board_map = stocks
            .iter()
            .map(|item| (item.ts_code.as_str(), item.board.as_str()))
            .collect::<HashMap<_, _>>();
        let prepared = raw_rows
            .into_par_iter()
            .map(|(ts_code, row_data)| -> Result<(String, RowData), String> {
                let mut row_data = normalize_runtime_row_data(row_data)?;
                let is_st = stock_board_map
                    .get(ts_code.as_str())
                    .map(|board| board.trim() == "ST")
                    .unwrap_or(false);
                inject_stock_extra_fields(&mut row_data, &ts_code, is_st, None)?;
                Ok((ts_code, row_data))
            })
            .collect::<Result<Vec<_>, _>>()?;
        (start_date, prepared)
    } else {
        // 纯外部特征层（如仅用 SEC_RESON_MIX 或 F5_* 且无需日K预热）直接跳过 6GB stock_data.db 扫描，
        // 仅读取最新交易日构造单行骨架供特征注入器填充。
        let latest_trade_date = (|source_path: &str| -> Result<String, String> {
            let conn = lianghua_app_shared::open_source_conn(source_path)?;
            let dt: Option<String> = conn
                .query_row(
                    "SELECT MAX(trade_date) FROM stock_data WHERE adj_type = ?",
                    params![DEFAULT_ADJ_TYPE],
                    |row| row.get(0),
                )
                .map_err(|e| format!("读取最新交易日失败: {e}"))?;
            dt.filter(|v| !v.trim().is_empty())
                .ok_or_else(|| "stock_data 没有可用于模板预热的交易日".to_string())
        })(source_path)?;
        let prepared = ts_codes
            .iter()
            .map(|ts_code| {
                (
                    ts_code.clone(),
                    RowData {
                        trade_dates: vec![latest_trade_date.clone()],
                        cols: HashMap::new(),
                    },
                )
            })
            .collect::<Vec<_>>();
        (latest_trade_date, prepared)
    };
    let cyq_injector = CyqChenFieldInjector::new(source_path, &cyq_chen_runtime_keys);
    let fundamental_injector =
        FundamentalFieldInjector::new(source_path, &fundamental_runtime_keys);
    let sector_injector =
        SectorFieldInjector::new_for_date_range(source_path, &sector_runtime_keys, Some(&start_date));
    let five_day_injector = FiveDayFieldInjector::new(source_path, &five_day_runtime_keys);
    let similarity_rank_injector =
        SimilarityRankFieldInjector::new(source_path, uses_similarity_rank);

    if uses_similarity_rank {
        similarity_rank_injector.inject_batch(&mut prepared_rows)?;
    }

    if !cyq_chen_runtime_keys.is_empty() {
        let _ = cyq_injector.inject_batch(&mut prepared_rows);
    }

    if !fundamental_runtime_keys.is_empty() {
        for (ts_code, row_data) in &mut prepared_rows {
            let _ = fundamental_injector.inject(row_data, ts_code);
        }
    }

    if !sector_runtime_keys.is_empty() {
        let _ = sector_injector.inject_batch(&mut prepared_rows);
    }

    if !five_day_runtime_keys.is_empty() {
        let _ = five_day_injector.inject_batch(&mut prepared_rows);
    }

    let base_stocks: HashMap<String, CachedStockRuntimeBase> = prepared_rows
        .into_par_iter()
        .map(
            |(ts_code, row_data)| -> Result<(String, CachedStockRuntimeBase), String> {
                row_data.validate()?;
                let base = CachedStockRuntimeBase::from_row_data(row_data, &used_fields);
                Ok((ts_code, base))
            },
        )
        .collect::<Result<HashMap<_, _>, _>>()?;

    let entry = Arc::new(AllMarketTemplateRuntimeCacheEntry {
        cache_key: lookup_key.clone(),
        cache_prefix: lookup_prefix.clone(),
        template_order,
        compiled_templates,
        base_stocks,
        used_fields,
        indicator_cache,
        cyq_chen_runtime_keys,
        warning_messages,
    });
    let mut cache = template_runtime_cache()
        .lock()
        .map_err(|_| "模板预热缓存锁已损坏".to_string())?;
    cache.retain(|key, _| !key.starts_with(&lookup_prefix));
    cache.insert(lookup_key, entry.clone());
    Ok(entry)
}

#[inline]
fn insert_latest_rt_field(
    runtime: &mut Runtime,
    key: &'static str,
    value: Option<f64>,
    series_len: usize,
) {
    let val = Value::LatestNum {
        len: series_len.max(1),
        value,
    };
    if let Some(slot) = runtime.vars.get_mut(key) {
        *slot = val;
    } else {
        runtime.vars.insert(key.to_string(), val);
    }
}

#[inline]
fn set_runtime_var(runtime: &mut Runtime, key: &str, val: Value) {
    if let Some(slot) = runtime.vars.get_mut(key) {
        *slot = val;
    } else {
        runtime.vars.insert(key.to_string(), val);
    }
}

fn build_historical_runtime(
    entry: &AllMarketTemplateRuntimeCacheEntry,
    base: &CachedStockRuntimeBase,
) -> (Runtime, usize) {
    let series_len = base.base_len;
    let mut runtime = Runtime {
        vars: HashMap::with_capacity(
            base.static_cols.len()
                + base.mutable_cols.len()
                + base
                    .similarity_histories
                    .iter()
                    .filter(|item| item.is_some())
                    .count()
                + entry.indicator_cache.len(),
        ),
    };
    for (name, arc) in &base.static_cols {
        runtime.vars.insert(
            name.clone(),
            Value::NumWindow {
                values: Arc::clone(arc),
                range: 0..series_len,
            },
        );
    }
    for (idx, hist) in &base.mutable_cols {
        runtime.vars.insert(
            RUNTIME_INPUT_KEYS[*idx].to_string(),
            Value::SharedNumSeries(Arc::clone(hist)),
        );
    }
    for (idx, hist) in base.similarity_histories.iter().enumerate() {
        if let Some(hist) = hist {
            runtime.vars.insert(
                SIMILARITY_RUNTIME_FIELDS[idx].to_string(),
                Value::SharedNumSeries(Arc::clone(hist)),
            );
        }
    }
    if !entry.indicator_cache.is_empty() {
        calc_inds_into_rt_lossy(&entry.indicator_cache, &mut runtime, series_len);
    }
    (runtime, series_len)
}

#[derive(Debug, Clone, Copy, Default)]
struct RealtimeSectorStats {
    con_chg: Option<f64>,
    con_rk: Option<f64>,
    ind_chg: Option<f64>,
    ind_rk: Option<f64>,
}

fn compute_realtime_sector_stats(
    rows: &[AllMarketMonitorRow],
) -> HashMap<String, RealtimeSectorStats> {
    fn build_ranked_map(
        agg: HashMap<String, (f64, usize)>,
        min_count: usize,
    ) -> HashMap<String, (f64, f64)> {
        let mut items: Vec<(String, f64)> = agg
            .into_iter()
            .filter_map(|(name, (sum, cnt))| {
                (cnt >= min_count).then(|| (name, sum / cnt as f64))
            })
            .collect();
        items.sort_by(|a, b| a.1.total_cmp(&b.1).then_with(|| a.0.cmp(&b.0)));
        let n = items.len();
        let mut out = HashMap::with_capacity(n);
        let mut i = 0;
        while i < n {
            let mut j = i + 1;
            while j < n && (items[j].1 - items[i].1).abs() <= 1e-12 {
                j += 1;
            }
            let rk = if n <= 1 {
                50.0
            } else {
                ((i + j - 1) as f64 * 0.5) / ((n - 1) as f64) * 100.0
            };
            for (name, avg) in &items[i..j] {
                out.insert(name.clone(), (*avg, rk));
            }
            i = j;
        }
        out
    }

    let mut ind_agg: HashMap<String, (f64, usize)> = HashMap::new();
    let mut con_agg: HashMap<String, (f64, usize)> = HashMap::new();
    let mut row_concepts: Vec<(&str, Vec<&str>)> = Vec::with_capacity(rows.len());

    for row in rows {
        let mut seen = HashSet::new();
        let mut concepts = Vec::new();
        for raw in row.concept.split([',', '，', ';', '；']) {
            let name = raw.trim();
            if !name.is_empty() && !is_pseudo_concept(name) && seen.insert(name) {
                concepts.push(name);
            }
        }
        if let Some(chg) = row.realtime_change_pct.filter(|v| v.is_finite()) {
            let ind = row.industry.trim();
            if !ind.is_empty() {
                let entry = ind_agg.entry(ind.to_string()).or_insert((0.0, 0));
                entry.0 += chg;
                entry.1 += 1;
            }
            for &name in &concepts {
                let entry = con_agg.entry(name.to_string()).or_insert((0.0, 0));
                entry.0 += chg;
                entry.1 += 1;
            }
        }
        row_concepts.push((row.ts_code.as_str(), concepts));
    }

    let ind_ranked = build_ranked_map(ind_agg, 1);
    let con_ranked = build_ranked_map(con_agg, 2);

    let mut out = HashMap::with_capacity(rows.len());
    for (row, (_, concepts)) in rows.iter().zip(row_concepts) {
        let (ind_chg, ind_rk) = ind_ranked
            .get(row.industry.trim())
            .map(|&(chg, rk)| (Some(chg), Some(rk)))
            .unwrap_or((None, None));
        let mut con_chg_sum = 0.0;
        let mut con_rk_sum = 0.0;
        let mut con_cnt = 0usize;
        for name in concepts {
            if let Some(&(chg, rk)) = con_ranked.get(name) {
                con_chg_sum += chg;
                con_rk_sum += rk;
                con_cnt += 1;
            }
        }
        let (con_chg, con_rk) = if con_cnt > 0 {
            (
                Some(con_chg_sum / con_cnt as f64),
                Some(con_rk_sum / con_cnt as f64),
            )
        } else {
            (None, None)
        };
        out.insert(
            row.ts_code.clone(),
            RealtimeSectorStats {
                con_chg,
                con_rk,
                ind_chg,
                ind_rk,
            },
        );
    }
    out
}

fn populate_template_runtime(
    runtime: &mut Runtime,
    entry: &AllMarketTemplateRuntimeCacheEntry,
    row: &AllMarketMonitorRow,
    quote: &SinaQuote,
    average_volume: Option<f64>,
    market_stats: (Option<f64>, Option<f64>),
    sector_stats: Option<RealtimeSectorStats>,
) -> Result<usize, String> {
    let trade_date = if let Some(value) = row
        .realtime_trade_date
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
    {
        std::borrow::Cow::Borrowed(value)
    } else {
        std::borrow::Cow::Owned(
            normalize_quote_trade_date(&quote.date)
                .ok_or_else(|| format!("{} 缺少实时行情日期", row.ts_code))?,
        )
    };

    let change = quote.price - quote.pre_close;
    let pct_chg = if quote.pre_close.abs() > f64::EPSILON {
        Some(change / quote.pre_close * 100.0)
    } else {
        quote.change_pct
    };
    let quote_vals: [Option<f64>; 10] = [
        Some(quote.open),
        Some(quote.high),
        Some(quote.low),
        Some(quote.price),
        Some(quote.vol),
        Some(quote.amount),
        Some(quote.pre_close),
        Some(change),
        pct_chg,
        None,
    ];

    let used = &entry.used_fields;
    let series_len = if let Some(base) = entry.base_stocks.get(&row.ts_code) {
        let replace_last = base.last_trade_date.as_deref() == Some(trade_date.as_ref());
        let (head_len, series_len) = if replace_last {
            (base.base_len.saturating_sub(1), base.base_len)
        } else {
            (base.base_len, base.base_len + 1)
        };
        for (name, arc) in &base.static_cols {
            let val = if replace_last {
                Value::NumWindow {
                    values: Arc::clone(arc),
                    range: 0..series_len,
                }
            } else {
                Value::SharedNumSeries(Arc::clone(arc))
            };
            set_runtime_var(runtime, name, val);
        }
        for (idx, hist) in &base.mutable_cols {
            set_runtime_var(
                runtime,
                RUNTIME_INPUT_KEYS[*idx],
                Value::SeriesWithTail {
                    head: Arc::clone(hist),
                    head_len,
                    tail: quote_vals[*idx],
                },
            );
        }
        for (idx, key) in SIMILARITY_RUNTIME_FIELDS.iter().enumerate() {
            if !used.needs_similarity_field(idx) {
                continue;
            }
            let latest = row.similarity_metrics.value_at(idx);
            if let Some(hist) = &base.similarity_histories[idx] {
                set_runtime_var(
                    runtime,
                    key,
                    Value::SeriesWithTail {
                        head: Arc::clone(hist),
                        head_len,
                        tail: latest,
                    },
                );
            } else {
                insert_latest_rt_field(runtime, key, latest, series_len);
            }
        }
        series_len
    } else {
        let series_len = 1usize;
        for (idx, key) in RUNTIME_INPUT_KEYS.iter().enumerate() {
            if used.needs_quote_col(idx) {
                insert_latest_rt_field(runtime, key, quote_vals[idx], 1);
            }
        }
        for key in &entry.cyq_chen_runtime_keys {
            set_runtime_var(
                runtime,
                key,
                Value::LatestNum {
                    len: 1,
                    value: None,
                },
            );
        }
        if used.zhang {
            let zhang = calc_zhang_pct(&row.ts_code, row.board.trim() == "ST");
            set_runtime_var(runtime, "ZHANG", Value::Num(zhang));
        }
        if used.board_id {
            let board_id = match board_category(&row.ts_code, None) {
                "主板" => Some(1.0),
                "创业板" => Some(2.0),
                "科创板" => Some(3.0),
                "北交所" => Some(4.0),
                _ => None,
            };
            insert_latest_rt_field(runtime, "BOARD_ID", board_id, 1);
        }
        if used.total_mv_yi {
            insert_latest_rt_field(runtime, "TOTAL_MV_YI", row.total_mv_yi, 1);
        }
        for (idx, key) in SIMILARITY_RUNTIME_FIELDS.iter().enumerate() {
            if used.needs_similarity_field(idx) {
                insert_latest_rt_field(runtime, key, row.similarity_metrics.value_at(idx), 1);
            }
        }
        series_len
    };

    if used.rt_open_change_pct {
        insert_latest_rt_field(
            runtime,
            RT_OPEN_CHANGE_PCT,
            row.realtime_change_open_pct,
            series_len,
        );
    }
    if used.rt_fall_from_high_pct {
        let fall = if quote.high > 0.0 {
            Some(((quote.high - quote.price) / quote.high).max(0.0) * 100.0)
        } else {
            None
        };
        insert_latest_rt_field(runtime, RT_FALL_FROM_HIGH_PCT, fall, series_len);
    }
    if used.rt_rebound_from_low_pct {
        let rebound = if quote.pre_close > 0.0
            && quote.low.is_finite()
            && quote.low > 0.0
            && quote.price.is_finite()
        {
            Some(((quote.price - quote.low) / quote.pre_close).max(0.0) * 100.0)
        } else {
            None
        };
        insert_latest_rt_field(runtime, RT_REBOUND_FROM_LOW_PCT, rebound, series_len);
    }
    if used.rt_volume_ratio {
        insert_latest_rt_field(runtime, RT_VOLUME_RATIO, row.realtime_vol_ratio, series_len);
    }
    if used.rt_opening_volume_ratio_high {
        insert_latest_rt_field(
            runtime,
            RT_OPENING_VOLUME_RATIO_HIGH,
            row.realtime_vol_ratio_opening_high,
            series_len,
        );
    }
    if used.rt_average_price {
        insert_latest_rt_field(
            runtime,
            RT_AVERAGE_PRICE,
            row.realtime_avg_price,
            series_len,
        );
    }
    if used.needs_virtual_vol() {
        let (virtual_vol, virtual_amount) = estimate_realtime_virtual_volume(
            &row.ts_code,
            row.board.trim() == "ST",
            &quote.time,
            quote.vol,
            quote.amount,
            pct_chg,
            average_volume,
        );
        if used.rt_virtual_volume {
            insert_latest_rt_field(runtime, RT_VIRTUAL_VOLUME, virtual_vol, series_len);
        }
        if used.rt_virtual_amount {
            insert_latest_rt_field(runtime, RT_VIRTUAL_AMOUNT, virtual_amount, series_len);
        }
        if used.rt_virtual_volume_ratio {
            let virtual_vol_ratio = virtual_vol
                .zip(average_volume.filter(|v| v.is_finite() && *v > 0.0))
                .map(|(vvol, ma5)| vvol / ma5);
            insert_latest_rt_field(
                runtime,
                RT_VIRTUAL_VOLUME_RATIO,
                virtual_vol_ratio,
                series_len,
            );
        }
    }
    if used.rt_market_avg_pct {
        insert_latest_rt_field(runtime, RT_MARKET_AVG_PCT, market_stats.0, series_len);
    }
    if used.rt_market_median_pct {
        insert_latest_rt_field(runtime, RT_MARKET_MEDIAN_PCT, market_stats.1, series_len);
    }
    if used.rt_trading_minutes {
        insert_latest_rt_field(
            runtime,
            RT_TRADING_MINUTES,
            calc_realtime_trading_minutes(&quote.time),
            series_len,
        );
    }
    if used.rt_sec_concept_change_pct {
        insert_latest_rt_field(
            runtime,
            RT_SEC_CONCEPT_CHANGE_PCT,
            sector_stats.and_then(|s| s.con_chg),
            series_len,
        );
    }
    if used.rt_sec_concept_rank {
        insert_latest_rt_field(
            runtime,
            RT_SEC_CONCEPT_RANK,
            sector_stats.and_then(|s| s.con_rk),
            series_len,
        );
    }
    if used.rt_sec_industry_change_pct {
        insert_latest_rt_field(
            runtime,
            RT_SEC_INDUSTRY_CHANGE_PCT,
            sector_stats.and_then(|s| s.ind_chg),
            series_len,
        );
    }
    if used.rt_sec_industry_rank {
        insert_latest_rt_field(
            runtime,
            RT_SEC_INDUSTRY_RANK,
            sector_stats.and_then(|s| s.ind_rk),
            series_len,
        );
    }

    if !entry.indicator_cache.is_empty() {
        calc_inds_into_rt_lossy(&entry.indicator_cache, runtime, series_len);
    }

    Ok(series_len)
}

pub fn calc_realtime_trading_minutes(quote_time: &str) -> Option<f64> {
    let normalized = normalize_quote_time(quote_time)?;
    let hour: u32 = normalized[0..2].parse().ok()?;
    let minute: u32 = normalized[3..5].parse().ok()?;
    let second: u32 = normalized[6..8].parse().ok()?;
    if hour > 23 || minute > 59 || second > 59 {
        return None;
    }
    let seconds = hour * 3600 + minute * 60 + second;
    match seconds {
        0..34200 => None,
        34200..=41400 => Some((seconds - 34200) as f64 / 60.0),
        41401..46800 => Some(120.0),
        46800..=54000 => Some(120.0 + (seconds - 46800) as f64 / 60.0),
        _ => Some(240.0),
    }
}

pub fn estimate_realtime_virtual_volume(
    ts_code: &str,
    is_st: bool,
    quote_time: &str,
    vol: f64,
    amount: f64,
    pct_chg: Option<f64>,
    average_volume: Option<f64>,
) -> (Option<f64>, Option<f64>) {
    let elapsed_and_share = calc_realtime_trading_minutes(quote_time).map(|raw_elapsed| {
        if raw_elapsed >= 240.0 {
            return (240.0, 1.0);
        }
        let elapsed_minutes = raw_elapsed.max(1.0);
        let knots = [
            (0.0, 0.0000),
            (1.0, 0.0256),
            (2.0, 0.0400),
            (3.0, 0.0534),
            (5.0, 0.0779),
            (8.0, 0.1101),
            (10.0, 0.1286),
            (15.0, 0.1736),
            (20.0, 0.2120),
            (30.0, 0.2804),
            (45.0, 0.3610),
            (60.0, 0.4256),
            (90.0, 0.5361),
            (120.0, 0.6196),
            (150.0, 0.7123),
            (180.0, 0.7902),
            (210.0, 0.8735),
            (225.0, 0.9249),
            (235.0, 0.9748),
            (240.0, 1.0000),
        ];
        for pair in knots.windows(2) {
            let (t0, w0) = pair[0];
            let (t1, w1) = pair[1];
            if elapsed_minutes <= t1 {
                let frac = (elapsed_minutes - t0) / (t1 - t0);
                return (elapsed_minutes, w0 + (w1 - w0) * frac);
            }
        }
        (240.0, 1.0)
    });
    match elapsed_and_share {
        Some((elapsed, w)) if vol.is_finite() && vol >= 0.0 => {
            let vvol = if w >= 1.0 || vol == 0.0 {
                vol
            } else {
                let v_ext = vol / w;
                let alpha = (0.30 + 0.40 * (elapsed / 240.0)).clamp(0.30, 0.70);
                let expected_rate = match average_volume.filter(|v| v.is_finite() && *v > 0.0) {
                    Some(ma5) => v_ext.powf(alpha) * ma5.powf(1.0 - alpha),
                    None => v_ext,
                };
                let zhang_pct = calc_zhang_pct(ts_code, is_st) * 100.0;
                let limit_mult = match pct_chg {
                    Some(p) if p.is_finite() && p.abs() >= zhang_pct => 0.25,
                    _ => 1.0,
                };
                vol + expected_rate * (1.0 - w) * limit_mult
            };
            let vamt = (amount.is_finite() && amount >= 0.0).then(|| {
                if w >= 1.0 || vol == 0.0 {
                    amount
                } else {
                    amount * (vvol / vol)
                }
            });
            (Some(vvol), vamt)
        }
        _ => (None, None),
    }
}

fn eval_other_sort_value(
    runtime: &mut Runtime,
    template: &ReadyIntradayMonitorTemplate,
    series_len: usize,
) -> Result<Option<f64>, String> {
    if let Some(value) = runtime
        .eval_program_value_at(&template.ast, series_len.saturating_sub(1))
        .map_err(|error| format!("表达式计算错误:{}", error.msg))?
    {
        return match value {
            Value::Num(v) => Ok(v.is_finite().then_some(v)),
            Value::Bool(v) => Ok(v.as_num()),
            _ => Ok(None),
        };
    }
    let value = template
        .compiled
        .evaluate(runtime)
        .map_err(|error| format!("表达式计算错误:{}", error.msg))?;
    let len = rt_max_len(runtime);
    (|value: &Value, len: usize| -> Result<Option<f64>, String> {
        match value {
            Value::Num(value) => Ok(value.is_finite().then_some(*value)),
            Value::Bool(value) => Ok(value.as_num()),
            Value::NumSeries(_)
            | Value::SharedNumSeries(_)
            | Value::NumWindow { .. }
            | Value::LatestNum { .. }
            | Value::SeriesWithTail { .. } => {
                let series = Value::as_num_series(value, len)
                    .map_err(|error| format!("表达式返回值非数值:{}", error.msg))?;
                Ok(series
                    .last()
                    .copied()
                    .flatten()
                    .filter(|value| value.is_finite()))
            }
            Value::BoolSeries(_) => {
                let series = Value::as_truth_series(value, len)
                    .map_err(|error| format!("表达式返回值非布尔:{}", error.msg))?;
                Ok(series.last().and_then(|value| value.as_num()))
            }
        }
    })(&value, len)
}

fn build_other_sort_template(expression: &str) -> IntradayMonitorTemplate {
    IntradayMonitorTemplate {
        id: "__all_market_other_sort__".to_string(),
        name: "其他排序".to_string(),
        expression: expression.trim().to_string(),
    }
}

fn build_other_sort_warning(messages: Vec<String>) -> Option<String> {
    let normalized = messages
        .into_iter()
        .map(|message| message.trim().to_string())
        .filter(|message| !message.is_empty())
        .collect::<Vec<_>>();

    match normalized.as_slice() {
        [] => None,
        [first] => Some(format!("其他排序异常: {first}")),
        [first, ..] => Some(format!(
            "其他排序异常共 {} 条，首条: {}",
            normalized.len(),
            first
        )),
    }
}

fn build_rows(
    meta: &SourceMetaCacheEntry,
    ranks: &HashMap<String, RankContext>,
    quotes: &HashMap<String, SinaQuote>,
    volume_ratio_map: &HashMap<String, f64>,
    avg_price_map: &HashMap<String, f64>,
    return_5d_map: &HashMap<String, DailyBaseline>,
    fetch_meta: &RealtimeFetchMeta,
) -> Vec<AllMarketMonitorRow> {
    meta.stocks
        .iter()
        .map(|stock| {
            let quote = quotes.get(&stock.ts_code);
            let rank = ranks.get(&stock.ts_code);
            let return_5d = return_5d_map.get(&stock.ts_code);
            let return_5d_pct = if let Some(quote) = quote {
                calc_return_pct(
                    Some(quote.price),
                    return_5d.and_then(|item| item.realtime_base_close),
                )
            } else {
                calc_return_pct(
                    return_5d.and_then(|item| item.latest_close),
                    return_5d.and_then(|item| item.daily_base_close),
                )
            };
            AllMarketMonitorRow {
                ts_code: stock.ts_code.clone(),
                name: quote
                    .map(|item| item.name.trim())
                    .filter(|value| !value.is_empty())
                    .unwrap_or(stock.name.as_str())
                    .to_string(),
                board: stock.board.clone(),
                industry: stock.industry.clone(),
                concept: stock.concept.clone(),
                core_concept: stock.core_concept.clone(),
                strategy_triggers: rank
                    .map(|item| item.strategy_triggers.clone())
                    .unwrap_or_default(),
                max_trigger_progress: rank.and_then(|item| item.max_trigger_progress),
                max_intraday_watch: None,
                max_similarity_score: None,
                max_five_day_score: None,
                max_sector_score: None,
                composite_score: None,
                similarity_rank: rank.and_then(|item| item.similarity_rank),
                similarity_defense_rank: rank.and_then(|item| item.similarity_defense_rank),
                similarity_metrics: rank.map(|item| item.similarity).unwrap_or_default(),
                realtime_trade_date: quote.and_then(|item| normalize_quote_trade_date(&item.date)),
                realtime_price: quote.map(|item| item.price),
                realtime_open: quote.map(|item| item.open),
                realtime_high: quote.map(|item| item.high),
                realtime_low: quote.map(|item| item.low),
                realtime_pre_close: quote.map(|item| item.pre_close),
                realtime_avg_price: avg_price_map.get(&stock.ts_code).copied().or_else(|| {
                    quote.and_then(|q| {
                        (q.vol.is_finite() && q.vol > 0.0 && q.amount.is_finite() && q.amount > 0.0)
                            .then(|| q.amount / (q.vol * 100.0))
                            .filter(|v| v.is_finite() && *v > 0.0)
                    })
                }),
                realtime_change_pct: quote.and_then(|item| item.change_pct),
                realtime_change_open_pct: quote.and_then(|quote: &SinaQuote| -> Option<f64> {
                    if quote.pre_close > 0.0 && quote.open.is_finite() && quote.price.is_finite() {
                        Some((quote.price - quote.open) / quote.pre_close * 100.0)
                    } else {
                        None
                    }
                }),
                realtime_vol: quote.map(|item| item.vol),
                realtime_amount: quote.map(|item| item.amount),
                realtime_vol_ratio: volume_ratio_map.get(&stock.ts_code).copied(),
                realtime_vol_ratio_high: None,
                realtime_vol_ratio_opening_high: None,
                return_5d_pct,
                other_sort_value: None,
                template_hits: None,
                total_mv_yi: stock.total_mv_yi,
                refreshed_at: fetch_meta.refreshed_at.clone(),
            }
        })
        .collect()
}

fn has_new_realtime_data(last_data_version: Option<&str>, data_version: Option<&str>) -> bool {
    let last_data_version = last_data_version
        .map(str::trim)
        .filter(|value| !value.is_empty());
    let data_version = data_version
        .map(str::trim)
        .filter(|value| !value.is_empty());

    match (last_data_version, data_version) {
        (_, None) => false,
        (None, Some(_)) => true,
        (Some(last), Some(current)) => {
            let (last_ts, last_rest) = last.split_once('|').unwrap_or((last, ""));
            let (curr_ts, curr_rest) = current.split_once('|').unwrap_or((current, ""));
            match curr_ts.cmp(last_ts) {
                std::cmp::Ordering::Greater => true,
                std::cmp::Ordering::Less => false,
                std::cmp::Ordering::Equal => curr_rest != last_rest,
            }
        }
    }
}

pub fn get_all_market_monitor_snapshot(
    source_path: &str,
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
    let started = Instant::now();
    let mut stage_started = started;
    let mut timings = AllMarketMonitorTimings::default();
    let mut meta = (|source_path: &str| -> Result<Arc<SourceMetaCacheEntry>, String> {
        let meta_cache_key = format!("{source_path}\0{}", concept_source_stamp(source_path));
        if let Some(entry) = source_meta_cache()
            .lock()
            .map_err(|_| "股票基础信息缓存锁已损坏".to_string())?
            .get(&meta_cache_key)
            .cloned()
        {
            return Ok(entry);
        }

        let entry = (|source_path: &str| -> Result<SourceMetaCacheEntry, String> {
            let mut stocks = Vec::new();
            let (concepts_map, warning) = match build_concepts_map(source_path) {
                Ok(concepts) => (concepts, None),
                Err(error) => (
                    HashMap::new(),
                    Some(format!("读取概念资料失败，概念榜暂不可用: {error}")),
                ),
            };
            let core_concepts_map = build_core_concepts_map(source_path).unwrap_or_default();
            for cols in load_stock_list(source_path)? {
                if lianghua_data::data::stock_list_row_is_delisted(&cols) {
                    continue;
                }
                let Some(ts_code) = cols.first().map(|value| value.trim()) else {
                    continue;
                };
                if ts_code.is_empty() {
                    continue;
                }
                let name = cols.get(2).map(|value| value.trim()).unwrap_or_default();
                stocks.push(StockMeta {
                    ts_code: ts_code.to_string(),
                    name: name.to_string(),
                    board: board_category(ts_code, Some(name)).to_string(),
                    industry: cols
                        .get(4)
                        .map(|value| value.trim())
                        .unwrap_or_default()
                        .to_string(),
                    total_mv_yi: (|raw: Option<&String>| -> Option<f64> {
                        raw?.trim()
                            .parse::<f64>()
                            .ok()
                            .filter(|value| value.is_finite())
                            .map(|value| value / 1e4)
                    })(cols.get(9)),
                    concept: concepts_map.get(ts_code).cloned().unwrap_or_default(),
                    core_concept: core_concepts_map.get(ts_code).cloned().unwrap_or_default(),
                });
            }
            Ok(SourceMetaCacheEntry { stocks, warning })
        })(source_path)?;
        let entry = Arc::new(entry);
        if entry.warning.is_none() {
            let mut cache = source_meta_cache()
                .lock()
                .map_err(|_| "股票基础信息缓存锁已损坏".to_string())?;
            let prefix = format!("{source_path}\0");
            cache.retain(|k, _| !k.starts_with(&prefix));
            cache.insert(meta_cache_key, entry.clone());
        }
        Ok(entry)
    })(source_path)?;
    if let Some(ref codes) = ts_codes {
        let code_set: HashSet<&str> = codes.iter().map(|s| s.as_str()).collect();
        Arc::make_mut(&mut meta)
            .stocks
            .retain(|s| code_set.contains(s.ts_code.as_str()));
    }
    let ts_codes = meta
        .stocks
        .iter()
        .map(|item| item.ts_code.clone())
        .collect::<Vec<_>>();
    let provider = RealtimeQuoteProvider::parse(realtime_provider.as_deref())?;
    timings.metadata_ms = stage_started.elapsed().as_secs_f64() * 1000.0;
    // Index quotes use a separate source; start them alongside stock quotes.
    let ((quotes_result, quotes_ms), (index_rows, indices_ms)) = std::thread::scope(|scope| {
        let indices = scope.spawn(|| {
            let started = Instant::now();
            let index_rows = (|provider: RealtimeQuoteProvider| -> Vec<AllMarketIndexRow> {
                let index_ts_codes = default_realtime_index_ts_codes();
                let quote_result = match provider {
                    RealtimeQuoteProvider::Sina | RealtimeQuoteProvider::Mixed => {
                        fetch_all_market_realtime_quote_map_for_codes(&index_ts_codes)
                            .map(|(quotes, _)| quotes)
                    }
                    RealtimeQuoteProvider::Tencent => {
                        fetch_all_market_tencent_realtime_quote_map_for_codes(&index_ts_codes).map(
                            |(quotes, _)| {
                                quotes
                                    .into_iter()
                                    .map(|(ts_code, quote)| (ts_code, quote.into_sina_quote()))
                                    .collect::<HashMap<_, _>>()
                            },
                        )
                    }
                };

                quote_result
                    .map(|quotes| {
                        (|quotes: &HashMap<String, SinaQuote>| -> Vec<AllMarketIndexRow> {
                            default_realtime_index_ts_codes()
                                .into_iter()
                                .map(|ts_code| {
                                    let quote = quotes.get(&ts_code);
                                    AllMarketIndexRow {
                                        ts_code: ts_code.clone(),
                                        name: quote
                                            .map(|item| item.name.trim())
                                            .filter(|value| !value.is_empty())
                                            .unwrap_or(ts_code.as_str())
                                            .to_string(),
                                        realtime_trade_date: quote.and_then(|item| {
                                            normalize_quote_trade_date(&item.date)
                                        }),
                                        realtime_price: quote.map(|item| item.price),
                                        realtime_change_pct: quote.and_then(|item| item.change_pct),
                                        realtime_amount: quote
                                            .map(|item| item.amount)
                                            .filter(|value| value.is_finite() && *value >= 0.0),
                                    }
                                })
                                .collect()
                        })(&quotes)
                    })
                    .unwrap_or_else(|_| Vec::new())
            })(provider.opposite());
            (index_rows, started.elapsed().as_secs_f64() * 1000.0)
        });
        let started = Instant::now();
        let quotes_result = (|| -> Result<_, String> {
            Ok(match provider {
                RealtimeQuoteProvider::Sina => {
                    let (quotes, fetch_meta) =
                        fetch_all_market_realtime_quote_map_for_codes(&ts_codes)?;
                    let source_statuses = vec![
                        super::realtime::RealtimeSourceStatus {
                            source: "tencent",
                            state: "paused",
                        },
                        super::realtime::RealtimeSourceStatus {
                            source: "sina",
                            state: "available",
                        },
                        super::realtime::RealtimeSourceStatus {
                            source: "wscn",
                            state: "paused",
                        },
                    ];
                    (
                        quotes,
                        HashMap::new(),
                        HashMap::new(),
                        fetch_meta,
                        source_statuses,
                    )
                }
                RealtimeQuoteProvider::Tencent | RealtimeQuoteProvider::Mixed => {
                    let (tencent_quotes, fetch_meta, source_statuses) =
                        if provider == RealtimeQuoteProvider::Mixed {
                            fetch_all_market_mixed_realtime_quote_map_for_codes(&ts_codes)?
                        } else {
                            let (quotes, fetch_meta) =
                                fetch_all_market_tencent_realtime_quote_map_for_codes(&ts_codes)?;
                            let statuses = vec![
                                super::realtime::RealtimeSourceStatus {
                                    source: "tencent",
                                    state: "available",
                                },
                                super::realtime::RealtimeSourceStatus {
                                    source: "sina",
                                    state: "paused",
                                },
                                super::realtime::RealtimeSourceStatus {
                                    source: "wscn",
                                    state: "paused",
                                },
                            ];
                            (quotes, fetch_meta, statuses)
                        };
                    let mut volume_ratio_map = HashMap::with_capacity(tencent_quotes.len());
                    let mut avg_price_map = HashMap::with_capacity(tencent_quotes.len());
                    let mut quotes = HashMap::with_capacity(tencent_quotes.len());
                    for (ts_code, quote) in tencent_quotes {
                        if let Some(value) = quote.volume_ratio {
                            volume_ratio_map.insert(ts_code.clone(), value);
                        }
                        if let Some(value) = quote.avg_price {
                            avg_price_map.insert(ts_code.clone(), value);
                        }
                        quotes.insert(ts_code, quote.into_sina_quote());
                    }
                    (
                        quotes,
                        volume_ratio_map,
                        avg_price_map,
                        fetch_meta,
                        source_statuses,
                    )
                }
            })
        })();
        let quotes_ms = started.elapsed().as_secs_f64() * 1000.0;
        (
            (quotes_result, quotes_ms),
            indices.join().expect("index quote worker panicked"),
        )
    });
    let (quotes, mut volume_ratio_map, avg_price_map, fetch_meta, realtime_source_statuses) =
        quotes_result?;
    if let Ok(mut guard) = LATEST_MONITOR_QUOTES
        .get_or_init(|| Mutex::new(None))
        .lock()
    {
        *guard = Some((Instant::now(), quotes.clone(), fetch_meta.clone()));
    }
    timings.quotes_ms = quotes_ms;
    timings.indices_ms = indices_ms;
    stage_started = Instant::now();
    let now = Utc::now()
        .with_timezone(&FixedOffset::east_opt(8 * 3600).expect("valid China offset"))
        .naive_local();
    let (market_active, market_status_message) = check_market_activity(now, &quotes, || {
        let today = now.format("%Y%m%d").to_string();
        load_trade_date_list(source_path).ok().map(|dates| {
            dates
                .iter()
                .any(|date| normalize_quote_trade_date(date).as_deref() == Some(today.as_str()))
        })
    });
    // 手动补齐可以在休市后拉取行情所带日期；分时响应仍严格校验日期。
    let mut volume_ratio_source_statuses = Vec::new();
    let volume_ratios = if (market_active || volume_ratio_fetch_enabled.unwrap_or(false))
        && matches!(
            provider,
            RealtimeQuoteProvider::Tencent | RealtimeQuoteProvider::Mixed
        ) {
        fetch_meta.quote_trade_date.as_deref().and_then(|date| {
            match super::volume_ratio::snapshot(source_path, &quotes, date) {
                Ok(snapshot) => Some(snapshot),
                Err(_) => {
                    // 量比本地检查失败只停止补齐，行情和原榜单继续刷新。
                    let _ = super::volume_ratio::set_fetch_paused(true);
                    volume_ratio_source_statuses = super::volume_ratio::VOLUME_RATIO_SOURCES
                        .into_iter()
                        .chain(std::iter::once("local"))
                        .map(|source| super::volume_ratio::VolumeRatioSourceStatus {
                            source,
                            state: if source == "local" {
                                "blocked"
                            } else {
                                "paused"
                            },
                        })
                        .collect();
                    None
                }
            }
        })
    } else {
        None
    };
    if let Some(snapshot) = &volume_ratios {
        volume_ratio_source_statuses = snapshot.source_statuses.clone();
        for (code, value) in &snapshot.values {
            volume_ratio_map.insert(code.clone(), value.current);
        }
    }
    timings.volume_ratio_ms = stage_started.elapsed().as_secs_f64() * 1000.0;
    stage_started = Instant::now();
    let rank_source_stamp = {
        let result_db = result_db_path(source_path);
        let similarity_db = similarity_db_path(source_path);
        let five_day_db = five_day_intraday_db_path(source_path);
        let stamps = [
            result_db.with_extension("db.wal"),
            result_db,
            similarity_db.with_extension("db.wal"),
            similarity_db,
            five_day_db.with_extension("db.wal"),
            five_day_db,
            score_rule_path(source_path),
        ]
        .map(|path| {
            std::fs::metadata(path)
                .ok()
                .map(|metadata| (metadata.modified().ok(), metadata.len()))
        });
        hash_to_hex(&stamps)
    };
    let data_version = fetch_meta.refreshed_at.as_ref().map(|version| {
        format!(
            "{version}|volume-ratio:{}|rank:{rank_source_stamp}",
            volume_ratios
                .as_ref()
                .map_or(0, |snapshot| snapshot.revision)
        )
    });
    let mut volume_ratio_status_message = volume_ratios
        .as_ref()
        .and_then(|snapshot| snapshot.status.clone());
    if meta.warning.is_some() {
        if let Some(local) = volume_ratio_source_statuses
            .iter_mut()
            .find(|item| item.source == "local")
        {
            if local.state == "available" {
                local.state = "incomplete";
            }
        } else {
            volume_ratio_source_statuses.push(super::volume_ratio::VolumeRatioSourceStatus {
                source: "local",
                state: "incomplete",
            });
        }
    }
    if !has_new_realtime_data(last_data_version.as_deref(), data_version.as_deref()) {
        timings.total_ms = started.elapsed().as_secs_f64() * 1000.0;
        return Ok(AllMarketMonitorSnapshotData {
            rows: Vec::new(),
            index_rows: Vec::new(),
            data_version,
            has_new_data: false,
            market_active,
            market_status_message,
            refreshed_at: fetch_meta.refreshed_at,
            rank_date: None,
            requested_count: fetch_meta.requested_count,
            fetched_count: fetch_meta.fetched_count,
            template_warning_message: None,
            volume_ratio_status_message,
            volume_ratio_has_tasks: volume_ratios
                .as_ref()
                .is_some_and(|snapshot| snapshot.has_tasks),
            volume_ratio_source_statuses,
            realtime_source_statuses,
            timings,
        });
    }

    let lookback_days = trigger_lookback_days.unwrap_or(1).clamp(1, 20);
    let quote_trade_date = fetch_meta.quote_trade_date.as_deref();
    let baseline_ref_date = quote_trade_date
        .map(str::to_string)
        .unwrap_or_else(|| now.format("%Y%m%d").to_string());
    let rank_cache_key = format!(
        "{source_path}::{lookback_days}::{}",
        quote_trade_date.unwrap_or("")
    );
    let (rank_context, daily_baselines) = std::thread::scope(|scope| {
        let baseline_handle =
            scope.spawn(|| daily_baseline::load(source_path, &baseline_ref_date, false));
        let rank_result = (|| -> Result<RankCacheEntry, String> {
            let mut cache = rank_context_cache()
                .lock()
                .map_err(|_| "排名缓存锁已损坏".to_string())?;
            if let Some(entry) = cache
                .get(&rank_cache_key)
                .filter(|entry| entry.source_stamp == rank_source_stamp)
            {
                return Ok(entry.clone());
            }
            let mut rule_tags_map = HashMap::new();
            let mut rule_hints_map = HashMap::new();
            let clean_hint = |opt: Option<&str>| {
                opt.map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(ToOwned::to_owned)
            };
            if let Ok(cfg) = crate::data::ScoreConfig::load(source_path) {
                for r in cfg.rule {
                    let rid = r.effective_id().to_string();
                    let hints = RuleMetricHints {
                        progress_hint: clean_hint(r.progress_hint.as_deref()),
                        intraday_watch_hint: clean_hint(r.intraday_watch_hint.as_deref()),
                        similarity_score_hint: clean_hint(r.similarity_score_hint.as_deref()),
                        five_day_score_hint: clean_hint(r.five_day_score_hint.as_deref()),
                        sector_score_hint: clean_hint(r.sector_score_hint.as_deref()),
                        composite_hint: clean_hint(r.composite_hint.as_deref()),
                    };
                    rule_hints_map.insert(rid.clone(), hints);
                    rule_tags_map.insert(rid, r.tags);
                }
            }
            let mut entry = load_rank_context(
                &open_result_conn(source_path)?,
                lookback_days,
                &rule_tags_map,
                &rule_hints_map,
                quote_trade_date,
            )?;
            entry.source_stamp = rank_source_stamp.clone();
            if !entry.rank_date.is_empty() {
                cache.insert(rank_cache_key.clone(), entry.clone());
            }
            Ok(entry)
        })();
        let baselines = baseline_handle
            .join()
            .unwrap_or_else(|_| Err("加载本地日线基准线程异常".to_string()));
        (rank_result, baselines)
    });
    let rank_context = rank_context?;
    let daily_baselines = match daily_baselines {
        Ok(baselines) => baselines,
        Err(_) => {
            volume_ratio_status_message = Some("本地日线基准不可用，五日涨幅暂不可用".to_string());
            if let Some(local) = volume_ratio_source_statuses
                .iter_mut()
                .find(|item| item.source == "local")
            {
                if local.state != "blocked" {
                    local.state = "data_unavailable";
                }
            } else {
                volume_ratio_source_statuses.push(super::volume_ratio::VolumeRatioSourceStatus {
                    source: "local",
                    state: "data_unavailable",
                });
            }
            Default::default()
        }
    };
    // Sina has no vendor volume ratio. Current ratio needs daily volume, not a minute download.
    if provider == RealtimeQuoteProvider::Mixed {
        for (code, quote) in &quotes {
            if !volume_ratio_map.contains_key(code)
                && normalize_quote_trade_date(&quote.date).as_deref()
                    == fetch_meta.quote_trade_date.as_deref()
                && let Some(average) = daily_baselines
                    .rows
                    .get(code)
                    .and_then(|row| row.average_volume)
                && let Some(value) = super::volume_ratio::current_volume_ratio(quote, average, 1.0)
            {
                volume_ratio_map.insert(code.clone(), value);
            }
        }
    }
    let mut rows = build_rows(
        &meta,
        &rank_context.ranks,
        &quotes,
        &volume_ratio_map,
        &avg_price_map,
        &daily_baselines.rows,
        &fetch_meta,
    );
    if let Some(snapshot) = &volume_ratios {
        for row in &mut rows {
            if let Some(value) = snapshot.values.get(&row.ts_code) {
                row.realtime_vol_ratio_high = Some(value.high);
                row.realtime_vol_ratio_opening_high = value.opening_high;
            }
        }
    }
    let market_stats = {
        let mut pcts: Vec<f64> = rows
            .iter()
            .filter_map(|row| row.realtime_change_pct.filter(|v| v.is_finite()))
            .collect();
        if pcts.is_empty() {
            (None, None)
        } else {
            let avg = pcts.iter().sum::<f64>() / pcts.len() as f64;
            pcts.sort_by(|a, b| a.total_cmp(b));
            let mid = pcts.len() / 2;
            let med = if pcts.len() % 2 == 1 {
                pcts[mid]
            } else {
                (pcts[mid - 1] + pcts[mid]) * 0.5
            };
            (Some(avg), Some(med))
        }
    };
    let sector_stats_map = compute_realtime_sector_stats(&rows);
    let has_any_triggers = rows.iter().any(|row| !row.strategy_triggers.is_empty());
    let rule_layers = if has_any_triggers {
        Some(cached_score_rule_layers(source_path))
    } else {
        None
    };
    let triggered_stocks: Vec<StockMeta> = if has_any_triggers {
        let triggered_codes: HashSet<&str> = rows
            .iter()
            .filter(|row| !row.strategy_triggers.is_empty())
            .map(|row| row.ts_code.as_str())
            .collect();
        meta.stocks
            .iter()
            .filter(|stock| triggered_codes.contains(stock.ts_code.as_str()))
            .cloned()
            .collect()
    } else {
        Vec::new()
    };
    if let Some(layers) = &rule_layers
        && !layers.watch_templates.is_empty()
        && !triggered_stocks.is_empty()
        && let Ok(entry) = cached_template_runtime(
            source_path,
            &triggered_stocks,
            &layers.watch_templates,
            TemplateRuntimeDataMode::QuoteOnly,
        )
    {
        rows.par_iter_mut()
            .for_each_init(Runtime::default, |runtime, row| {
                let has_watch_trigger = row.strategy_triggers.iter().any(|trigger| {
                    matches!(
                        entry.compiled_templates.get(&trigger.rule_id),
                        Some(CompiledIntradayMonitorTemplate::Ready(_))
                    )
                });
                if !has_watch_trigger {
                    return;
                }
                let Some(quote) = quotes.get(&row.ts_code) else {
                    return;
                };
                let avg_vol = daily_baselines
                    .rows
                    .get(&row.ts_code)
                    .and_then(|baseline| baseline.average_volume);
                runtime.vars.clear();
                let Ok(series_len) = populate_template_runtime(
                    runtime,
                    &entry,
                    row,
                    quote,
                    avg_vol,
                    market_stats,
                    sector_stats_map.get(&row.ts_code).copied(),
                ) else {
                    return;
                };
                for trigger in &mut row.strategy_triggers {
                    let Some(CompiledIntradayMonitorTemplate::Ready(compiled)) =
                        entry.compiled_templates.get(&trigger.rule_id)
                    else {
                        continue;
                    };
                    if let Ok(Some(value)) =
                        runtime.eval_program_value_at(&compiled.ast, series_len.saturating_sub(1))
                    {
                        trigger.intraday_watch = match value {
                            Value::Num(v) => v.is_finite().then_some(v),
                            Value::Bool(v) => v.as_num(),
                            _ => None,
                        };
                        continue;
                    }
                    let snapshots = compiled
                        .assigned_names
                        .iter()
                        .map(|name| (name, runtime.vars.get(name).cloned()))
                        .collect::<Vec<_>>();
                    let value = eval_other_sort_value(runtime, compiled, series_len)
                        .ok()
                        .flatten();
                    for (name, previous) in snapshots {
                        match previous {
                            Some(prev) => {
                                runtime.vars.insert(name.clone(), prev);
                            }
                            None => {
                                runtime.vars.remove(name);
                            }
                        }
                    }
                    trigger.intraday_watch = value;
                }
                row.max_intraday_watch = row
                    .strategy_triggers
                    .iter()
                    .filter_map(|trigger| trigger.intraday_watch)
                    .reduce(f64::max);
            });
    }
    if let Some(layers) = &rule_layers
        && !layers.similarity_templates.is_empty()
        && !triggered_stocks.is_empty()
    {
        let compiled_sim = compile_intraday_templates(&layers.similarity_templates);
        let ready_sim_programs = compiled_sim
            .values()
            .filter_map(|item| match item {
                CompiledIntradayMonitorTemplate::Ready(template) => Some(&template.ast),
                CompiledIntradayMonitorTemplate::Invalid { .. } => None,
            })
            .collect::<Vec<_>>();
        let sim_warmup = compiled_sim
            .values()
            .filter_map(|item| match item {
                CompiledIntradayMonitorTemplate::Ready(template) => Some(template.warmup_need),
                CompiledIntradayMonitorTemplate::Invalid { .. } => None,
            })
            .max()
            .unwrap_or(0);
        let mut sim_runtime_keys = collect_intraday_template_runtime_keys(&ready_sim_programs);
        let sim_cyq_keys = collect_intraday_template_cyq_chen_keys(&ready_sim_programs);
        let sim_fund_keys = collect_used_fundamental_runtime_keys(&ready_sim_programs);
        let sim_sector_keys = collect_used_sector_runtime_keys(&ready_sim_programs);
        let sim_five_day_keys =
            collect_used_five_day_runtime_keys_with_source(source_path, &ready_sim_programs);
        sim_runtime_keys.retain(|k| !sim_five_day_keys.contains(k));
        let needs_history_for_sim = sim_warmup > 0
            || !sim_runtime_keys.is_empty()
            || !sim_cyq_keys.is_empty()
            || !sim_fund_keys.is_empty()
            || !sim_sector_keys.is_empty()
            || !sim_five_day_keys.is_empty();

        if needs_history_for_sim {
            if let Ok(entry) = cached_template_runtime(
                source_path,
                &triggered_stocks,
                &layers.similarity_templates,
                TemplateRuntimeDataMode::History,
            ) {
                rows.par_iter_mut().for_each(|row| {
                    let has_sim_trigger = row.strategy_triggers.iter().any(|trigger| {
                        matches!(
                            entry.compiled_templates.get(&trigger.rule_id),
                            Some(CompiledIntradayMonitorTemplate::Ready(_))
                        )
                    });
                    if !has_sim_trigger {
                        return;
                    }
                    let Some(base) = entry.base_stocks.get(&row.ts_code) else {
                        return;
                    };
                    let (mut runtime, series_len) = build_historical_runtime(&entry, base);
                    for trigger in &mut row.strategy_triggers {
                        let Some(CompiledIntradayMonitorTemplate::Ready(compiled)) =
                            entry.compiled_templates.get(&trigger.rule_id)
                        else {
                            continue;
                        };
                        trigger.similarity_score =
                            eval_other_sort_value(&mut runtime, compiled, series_len)
                                .ok()
                                .flatten();
                    }
                });
            }
        } else {
            let used_sim = UsedTemplateFields::from_programs(&ready_sim_programs, &[], false);
            rows.par_iter_mut()
                .for_each_init(Runtime::default, |runtime, row| {
                    let has_sim_trigger = row.strategy_triggers.iter().any(|trigger| {
                        matches!(
                            compiled_sim.get(&trigger.rule_id),
                            Some(CompiledIntradayMonitorTemplate::Ready(_))
                        )
                    });
                    if !has_sim_trigger {
                        return;
                    }
                    runtime.vars.clear();
                    for (idx, key) in SIMILARITY_RUNTIME_FIELDS.iter().enumerate() {
                        if used_sim.needs_similarity_field(idx) {
                            insert_latest_rt_field(
                                runtime,
                                key,
                                row.similarity_metrics.value_at(idx),
                                1,
                            );
                        }
                    }
                    if used_sim.zhang {
                        let zhang = calc_zhang_pct(&row.ts_code, row.board.trim() == "ST");
                        set_runtime_var(runtime, "ZHANG", Value::Num(zhang));
                    }
                    if used_sim.board_id {
                        let board_id = match board_category(&row.ts_code, None) {
                            "主板" => Some(1.0),
                            "创业板" => Some(2.0),
                            "科创板" => Some(3.0),
                            "北交所" => Some(4.0),
                            _ => None,
                        };
                        insert_latest_rt_field(runtime, "BOARD_ID", board_id, 1);
                    }
                    if used_sim.total_mv_yi {
                        insert_latest_rt_field(runtime, "TOTAL_MV_YI", row.total_mv_yi, 1);
                    }
                    for trigger in &mut row.strategy_triggers {
                        let Some(CompiledIntradayMonitorTemplate::Ready(compiled)) =
                            compiled_sim.get(&trigger.rule_id)
                        else {
                            continue;
                        };
                        if let Ok(Some(value)) = runtime.eval_program_value_at(&compiled.ast, 0) {
                            trigger.similarity_score = match value {
                                Value::Num(v) => v.is_finite().then_some(v),
                                Value::Bool(v) => v.as_num(),
                                _ => None,
                            };
                            continue;
                        }
                        let snapshots = compiled
                            .assigned_names
                            .iter()
                            .map(|name| (name, runtime.vars.get(name).cloned()))
                            .collect::<Vec<_>>();
                        let value = eval_other_sort_value(runtime, compiled, 1).ok().flatten();
                        for (name, previous) in snapshots {
                            match previous {
                                Some(prev) => {
                                    runtime.vars.insert(name.clone(), prev);
                                }
                                None => {
                                    runtime.vars.remove(name);
                                }
                            }
                        }
                        trigger.similarity_score = value;
                    }
                });
        }
    }
    if let Some(layers) = &rule_layers
        && !layers.five_day_templates.is_empty()
        && !triggered_stocks.is_empty()
        && let Ok(entry) = cached_template_runtime(
            source_path,
            &triggered_stocks,
            &layers.five_day_templates,
            TemplateRuntimeDataMode::History,
        )
    {
        rows.par_iter_mut().for_each(|row| {
            let has_five_day_trigger = row.strategy_triggers.iter().any(|trigger| {
                matches!(
                    entry.compiled_templates.get(&trigger.rule_id),
                    Some(CompiledIntradayMonitorTemplate::Ready(_))
                )
            });
            if !has_five_day_trigger {
                return;
            }
            let Some(base) = entry.base_stocks.get(&row.ts_code) else {
                return;
            };
            let (mut runtime, series_len) = build_historical_runtime(&entry, base);
            for trigger in &mut row.strategy_triggers {
                let Some(CompiledIntradayMonitorTemplate::Ready(compiled)) =
                    entry.compiled_templates.get(&trigger.rule_id)
                else {
                    continue;
                };
                trigger.five_day_score = eval_other_sort_value(&mut runtime, compiled, series_len)
                    .ok()
                    .flatten();
            }
        });
    }
    if let Some(layers) = &rule_layers
        && !layers.sector_templates.is_empty()
        && !triggered_stocks.is_empty()
        && let Ok(entry) = cached_template_runtime(
            source_path,
            &triggered_stocks,
            &layers.sector_templates,
            TemplateRuntimeDataMode::History,
        )
    {
        rows.par_iter_mut().for_each(|row| {
            let has_sector_trigger = row.strategy_triggers.iter().any(|trigger| {
                matches!(
                    entry.compiled_templates.get(&trigger.rule_id),
                    Some(CompiledIntradayMonitorTemplate::Ready(_))
                )
            });
            if !has_sector_trigger {
                return;
            }
            let Some(base) = entry.base_stocks.get(&row.ts_code) else {
                return;
            };
            let (mut runtime, series_len) = build_historical_runtime(&entry, base);
            for trigger in &mut row.strategy_triggers {
                let Some(CompiledIntradayMonitorTemplate::Ready(compiled)) =
                    entry.compiled_templates.get(&trigger.rule_id)
                else {
                    continue;
                };
                trigger.sector_score = eval_other_sort_value(&mut runtime, compiled, series_len)
                    .ok()
                    .flatten();
            }
        });
    }
    if let Some(layers) = &rule_layers {
        for row in &mut rows {
            if row.strategy_triggers.is_empty() {
                continue;
            }
            for trigger in &mut row.strategy_triggers {
                let weights = layers
                    .composite_weights
                    .get(&trigger.rule_id)
                    .copied()
                    .unwrap_or([1.0, 1.0, 1.0, 0.0, 0.0]);
                trigger.composite_weights = Some(weights);
                trigger.composite_score = compute_trigger_composite_score(
                    trigger.progress,
                    trigger.intraday_watch,
                    trigger.similarity_score,
                    trigger.five_day_score,
                    trigger.sector_score,
                    weights,
                );
            }
            row.max_similarity_score = row
                .strategy_triggers
                .iter()
                .filter_map(|trigger| trigger.similarity_score)
                .reduce(f64::max);
            row.max_five_day_score = row
                .strategy_triggers
                .iter()
                .filter_map(|trigger| trigger.five_day_score)
                .reduce(f64::max);
            row.max_sector_score = row
                .strategy_triggers
                .iter()
                .filter_map(|trigger| trigger.sector_score)
                .reduce(f64::max);
            row.composite_score = row
                .strategy_triggers
                .iter()
                .filter_map(|trigger| trigger.composite_score)
                .reduce(f64::max);
        }
    }
    timings.rows_ms = stage_started.elapsed().as_secs_f64() * 1000.0;
    stage_started = Instant::now();
    let template_warning_message = if template_enabled.unwrap_or(false) {
        (|source_path: &str,
          stocks: &[StockMeta],
          rows: &mut [AllMarketMonitorRow],
          quotes: &HashMap<String, SinaQuote>,
          templates: &[IntradayMonitorTemplate]|
         -> Option<String> {
            for row in rows.iter_mut() {
                row.template_hits = Some(Vec::new());
            }

            if templates.is_empty() {
                return None;
            }

            let entry = match cached_template_runtime(
                source_path,
                stocks,
                templates,
                TemplateRuntimeDataMode::QuoteOnly,
            ) {
                Ok(entry) => entry,
                Err(err) => {
                    return Some(format!("模板计算异常: runtime 初始化失败: {err}"));
                }
            };

            let mut warning_messages = entry.warning_messages.clone();

            let ready_templates = entry
                .template_order
                .iter()
                .filter_map(|id| match entry.compiled_templates.get(id) {
                    Some(CompiledIntradayMonitorTemplate::Ready(template)) => Some((id, template)),
                    _ => None,
                })
                .collect::<Vec<_>>();
            if ready_templates.is_empty() {
                return build_template_warning_message(warning_messages);
            }

            // 按工作线程复用 Runtime 哈希表，零拷贝挂载历史列并完成全部模板求值。
            let eval_warnings = rows
                .par_iter_mut()
                .map_init(Runtime::default, |runtime, row| {
                    let quote = quotes.get(&row.ts_code)?;
                    let avg_vol = daily_baselines
                        .rows
                        .get(&row.ts_code)
                        .and_then(|baseline| baseline.average_volume);
                    runtime.vars.clear();
                    let series_len = match populate_template_runtime(
                        runtime,
                        &entry,
                        row,
                        quote,
                        avg_vol,
                        market_stats,
                        sector_stats_map.get(&row.ts_code).copied(),
                    ) {
                        Ok(len) => len,
                        Err(error) => return Some(vec![format!("{}: {}", row.ts_code, error)]),
                    };
                    let mut warnings = Vec::new();
                    for (id, template) in &ready_templates {
                        let hit = (|| -> Result<bool, String> {
                            if let Some(hit) = runtime
                                .eval_program_bool_at(&template.ast, series_len.saturating_sub(1))
                                .map_err(|error| format!("表达式计算错误:{}", error.msg))?
                            {
                                return Ok(hit);
                            }
                            // 含函数的程序复用编译期 CSE 计划，仅快照/恢复本模板赋值变量，避免克隆整份 runtime。
                            let snapshots = template
                                .assigned_names
                                .iter()
                                .map(|name| (name, runtime.vars.get(name).cloned()))
                                .collect::<Vec<_>>();
                            let eval_result = template
                                .compiled
                                .evaluate(runtime)
                                .map_err(|error| format!("表达式计算错误:{}", error.msg));
                            let len = rt_max_len(runtime);
                            for (name, previous) in snapshots {
                                match previous {
                                    Some(value) => {
                                        runtime.vars.insert(name.clone(), value);
                                    }
                                    None => {
                                        runtime.vars.remove(name);
                                    }
                                }
                            }
                            let value = eval_result?;
                            let series = Value::as_bool_series(&value, len)
                                .map_err(|error| format!("表达式返回值非布尔:{}", error.msg))?;
                            Ok(series.last().copied().unwrap_or(false))
                        })();
                        match hit {
                            Ok(true) => {
                                row.template_hits
                                    .as_mut()
                                    .unwrap()
                                    .push(AllMarketTemplateHit {
                                        template_id: (*id).clone(),
                                        template_name: template.name.clone(),
                                    })
                            }
                            Ok(false) => {}
                            Err(error) => warnings
                                .push(format!("{}: {} · {}", row.ts_code, template.name, error)),
                        }
                    }
                    if warnings.is_empty() {
                        None
                    } else {
                        Some(warnings)
                    }
                })
                .flatten()
                .collect::<Vec<_>>();
            warning_messages.extend(eval_warnings.into_iter().flatten());

            build_template_warning_message(warning_messages)
        })(
            source_path,
            &meta.stocks,
            &mut rows,
            &quotes,
            templates.as_deref().unwrap_or(&[]),
        )
    } else {
        None
    };
    timings.templates_ms = stage_started.elapsed().as_secs_f64() * 1000.0;
    stage_started = Instant::now();
    let other_sort_warning_message = (|source_path: &str,
                                       stocks: &[StockMeta],
                                       rows: &mut [AllMarketMonitorRow],
                                       quotes: &HashMap<String, SinaQuote>,
                                       expression: Option<&str>,
                                       use_realtime: bool|
     -> Option<String> {
        let expression = expression
            .map(str::trim)
            .filter(|value| !value.is_empty())?;
        if !use_realtime {
            return match (|source_path: &str,
                           stocks: &[StockMeta],
                           expression: &str|
             -> Result<
                (Arc<HashMap<String, Option<f64>>>, Option<String>),
                String,
            > {
                let template = build_other_sort_template(expression);
                let templates = vec![template.clone()];
                let entry = cached_template_runtime(
                    source_path,
                    stocks,
                    &templates,
                    TemplateRuntimeDataMode::History,
                )?;
                let lookup_key = format!("{}|other-sort-daily", entry.cache_key);
                if let Some(values) = other_sort_daily_value_cache()
                    .lock()
                    .map_err(|_| "其他排序日K缓存锁已损坏".to_string())?
                    .get(&lookup_key)
                    .cloned()
                {
                    return Ok((
                        values,
                        build_other_sort_warning(entry.warning_messages.clone()),
                    ));
                }

                let Some(CompiledIntradayMonitorTemplate::Ready(compiled)) =
                    entry.compiled_templates.get(&template.id)
                else {
                    return Ok((
                        Arc::new(HashMap::new()),
                        build_other_sort_warning(entry.warning_messages.clone()),
                    ));
                };

                let eval_results = stocks
                    .par_iter()
                    .filter_map(|stock| {
                        let base = entry.base_stocks.get(&stock.ts_code)?;
                        let (mut runtime, series_len) = build_historical_runtime(&entry, base);
                        Some(
                            eval_other_sort_value(&mut runtime, compiled, series_len)
                                .map(|value| (stock.ts_code.clone(), value))
                                .map_err(|error| format!("{}: {}", stock.ts_code, error)),
                        )
                    })
                    .collect::<Vec<_>>();

                let mut values = HashMap::new();
                let mut warnings = entry.warning_messages.clone();
                for result in eval_results {
                    match result {
                        Ok((ts_code, value)) => {
                            values.insert(ts_code, value);
                        }
                        Err(error) => warnings.push(error),
                    }
                }

                let values = Arc::new(values);
                let mut cache = other_sort_daily_value_cache()
                    .lock()
                    .map_err(|_| "其他排序日K缓存锁已损坏".to_string())?;
                cache.retain(|key, _| !key.starts_with(&entry.cache_prefix));
                cache.insert(lookup_key, values.clone());
                Ok((values, build_other_sort_warning(warnings)))
            })(source_path, stocks, expression)
            {
                Ok((values, warning)) => {
                    for row in rows.iter_mut() {
                        row.other_sort_value = values.get(&row.ts_code).copied().flatten();
                    }
                    warning
                }
                Err(error) => Some(format!("其他排序异常: {error}")),
            };
        }

        let template = build_other_sort_template(expression);
        let templates = vec![template.clone()];
        let entry = match cached_template_runtime(
            source_path,
            stocks,
            &templates,
            TemplateRuntimeDataMode::QuoteOnly,
        ) {
            Ok(entry) => entry,
            Err(error) => return Some(format!("其他排序异常: runtime 初始化失败: {error}")),
        };

        let Some(CompiledIntradayMonitorTemplate::Ready(compiled)) =
            entry.compiled_templates.get(&template.id)
        else {
            return build_other_sort_warning(entry.warning_messages.clone());
        };

        let build_results = rows
            .par_iter()
            .enumerate()
            .map_init(Runtime::default, |runtime, (row_index, row)| {
                let quote = quotes.get(&row.ts_code)?;
                let avg_vol = daily_baselines
                    .rows
                    .get(&row.ts_code)
                    .and_then(|baseline| baseline.average_volume);
                runtime.vars.clear();
                let series_len = match populate_template_runtime(
                    runtime,
                    &entry,
                    row,
                    quote,
                    avg_vol,
                    market_stats,
                    sector_stats_map.get(&row.ts_code).copied(),
                ) {
                    Ok(len) => len,
                    Err(error) => return Some(Err(format!("{}: {}", row.ts_code, error))),
                };
                Some(
                    eval_other_sort_value(runtime, compiled, series_len)
                        .map(|value| (row_index, value))
                        .map_err(|error| format!("{}: {}", row.ts_code, error)),
                )
            })
            .flatten()
            .collect::<Vec<_>>();

        let mut warnings = entry.warning_messages.clone();
        for result in build_results {
            match result {
                Ok((row_index, value)) => rows[row_index].other_sort_value = value,
                Err(error) => warnings.push(error),
            }
        }

        build_other_sort_warning(warnings)
    })(
        source_path,
        &meta.stocks,
        &mut rows,
        &quotes,
        other_sort_expression.as_deref(),
        other_sort_use_realtime.unwrap_or(true),
    );
    let template_warning_message = match (template_warning_message, other_sort_warning_message) {
        (Some(left), Some(right)) => Some(format!("{left}；{right}")),
        (Some(message), None) | (None, Some(message)) => Some(message),
        (None, None) => None,
    };
    timings.other_sort_ms = stage_started.elapsed().as_secs_f64() * 1000.0;
    timings.total_ms = started.elapsed().as_secs_f64() * 1000.0;
    Ok(AllMarketMonitorSnapshotData {
        rows,
        index_rows,
        data_version,
        has_new_data: true,
        market_active,
        market_status_message,
        refreshed_at: fetch_meta.refreshed_at,
        rank_date: (!rank_context.rank_date.is_empty()).then_some(rank_context.rank_date),
        requested_count: fetch_meta.requested_count,
        fetched_count: fetch_meta.fetched_count,
        template_warning_message,
        volume_ratio_status_message,
        volume_ratio_has_tasks: volume_ratios
            .as_ref()
            .is_some_and(|snapshot| snapshot.has_tasks),
        volume_ratio_source_statuses,
        realtime_source_statuses,
        timings,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        expr::parser::{Parser, lex_all},
        intraday_monitor::compile_intraday_templates,
    };

    fn parse_program(expr: &str) -> Stmts {
        let mut parser = Parser::new(lex_all(expr));
        parser.parse_main().expect("expression should parse")
    }

    #[test]
    fn similarity_ranks_load_and_respect_algorithm_version() {
        let conn = Connection::open_in_memory().unwrap();
        let empty_tags = HashMap::new();
        let empty_hints = HashMap::new();
        let empty = load_rank_context(&conn, 1, &empty_tags, &empty_hints, None).unwrap();
        assert!(empty.rank_date.is_empty());
        assert!(empty.ranks.is_empty());

        conn.execute_batch(
            "ATTACH ':memory:' AS similarity_db;
            CREATE TABLE similarity_db.strategy_trigger_similarity_summary
                (trade_date VARCHAR, ts_code VARCHAR, rank BIGINT);
            INSERT INTO similarity_db.strategy_trigger_similarity_summary VALUES
                ('20261012','a',99), ('20261013','a',7),
                ('20261013','similarity_only',1);
            CREATE TABLE similarity_db.strategy_trigger_similarity_active_config(id INTEGER, algorithm_version VARCHAR);",
        )
        .unwrap();
        conn.execute(
            "INSERT INTO similarity_db.strategy_trigger_similarity_active_config VALUES (1, ?)",
            [crate::data::SIMILARITY_ALGORITHM_VERSION],
        )
        .unwrap();

        conn.execute_batch(
            "CREATE TABLE strategy_triggers(
                ts_code VARCHAR, trade_date VARCHAR, rule_id VARCHAR, rule_name VARCHAR, streak INTEGER, fields_json VARCHAR
            );
            INSERT INTO strategy_triggers VALUES
                ('a','20261012','r0','旧日策略',1,'{\"progress\":90}'),
                ('a','20261013','r1','新高无量',1,'{\"progress\":78.5}'),
                ('a','20261013','r2','单针洗盘',2,'{\"progress\":52.0}');",
        )
        .unwrap();

        let rule_tags = HashMap::from([
            ("r1".to_string(), vec!["主升".to_string()]),
            ("r2".to_string(), vec!["洗盘".to_string()]),
        ]);
        let context = load_rank_context(&conn, 1, &rule_tags, &empty_hints, None).unwrap();
        assert_eq!(context.rank_date, "20261013");
        assert_eq!(context.ranks["a"].strategy_triggers.len(), 2);
        assert_eq!(
            context.ranks["a"].strategy_triggers[0].rule_name,
            "新高无量"
        );
        assert_eq!(context.ranks["a"].strategy_triggers[0].tags, vec!["主升"]);
        assert_eq!(context.ranks["a"].strategy_triggers[0].days_ago, 0);
        assert_eq!(context.ranks["a"].max_trigger_progress, Some(78.5));
        assert_eq!(context.ranks["a"].similarity_rank, Some(7));
        assert_eq!(context.ranks["similarity_only"].similarity_rank, Some(1));

        let prior =
            load_rank_context(&conn, 1, &rule_tags, &empty_hints, Some("20261013")).unwrap();
        assert_eq!(prior.rank_date, "20261012");
        assert_eq!(prior.ranks["a"].strategy_triggers.len(), 1);
        assert_eq!(prior.ranks["a"].strategy_triggers[0].rule_name, "旧日策略");
        assert_eq!(prior.ranks["a"].similarity_rank, Some(99));

        let lookback = load_rank_context(&conn, 3, &rule_tags, &empty_hints, None).unwrap();
        assert_eq!(lookback.rank_date, "20261013");
        assert_eq!(lookback.ranks["a"].strategy_triggers.len(), 3);
        assert_eq!(
            lookback.ranks["a"].strategy_triggers[0].rule_name,
            "旧日策略"
        );
        assert_eq!(lookback.ranks["a"].strategy_triggers[0].days_ago, 1);
        assert_eq!(
            lookback.ranks["a"].strategy_triggers[0].trade_date,
            "20261012"
        );
        assert_eq!(
            lookback.ranks["a"].strategy_triggers[1].rule_name,
            "新高无量"
        );
        assert_eq!(lookback.ranks["a"].strategy_triggers[1].days_ago, 0);
        assert_eq!(lookback.ranks["a"].max_trigger_progress, Some(90.0));

        conn.execute(
            "UPDATE similarity_db.strategy_trigger_similarity_active_config SET algorithm_version='old'",
            [],
        )
        .unwrap();
        let stale = load_rank_context(&conn, 1, &rule_tags, &empty_hints, None).unwrap();
        assert_eq!(stale.ranks["a"].similarity_rank, None);
        assert_eq!(stale.ranks["a"].strategy_triggers.len(), 2);
        assert!(!stale.ranks.contains_key("similarity_only"));
    }

    #[test]
    fn market_activity_requires_session_and_fresh_quote_majority() {
        let quote = SinaQuote {
            date: "20261009".to_string(),
            time: "10:00:00".to_string(),
            ts_code: "000001.SZ".to_string(),
            name: "test".to_string(),
            open: 10.0,
            high: 10.0,
            low: 10.0,
            pre_close: 10.0,
            price: 10.0,
            vol: 100.0,
            amount: 1000.0,
            change_pct: Some(0.0),
        };
        for (now, date, time, calendar, expected) in [
            (
                "20261009 10:01:00",
                "20261009",
                "10:00:00",
                Some(true),
                true,
            ),
            (
                "20261009 10:01:00",
                "20261009",
                "10:00:00",
                Some(false),
                true,
            ),
            ("20261009 10:01:00", "20261009", "10:00:00", None, true),
            (
                "20261009 09:29:59",
                "20261009",
                "09:29:59",
                Some(true),
                false,
            ),
            (
                "20261009 09:30:00",
                "20261009",
                "09:30:00",
                Some(true),
                true,
            ),
            (
                "20261009 11:30:00",
                "20261009",
                "11:30:00",
                Some(true),
                false,
            ),
            (
                "20261009 13:00:00",
                "20261009",
                "11:30:00",
                Some(true),
                false,
            ),
            (
                "20261009 13:00:00",
                "20261009",
                "13:00:00",
                Some(true),
                true,
            ),
            (
                "20261009 15:00:00",
                "20261009",
                "15:00:00",
                Some(true),
                false,
            ),
            (
                "20261010 10:01:00",
                "20261009",
                "10:00:00",
                Some(true),
                false,
            ),
            (
                "20261009 10:04:00",
                "20261009",
                "10:00:00",
                Some(true),
                false,
            ),
            (
                "20261009 10:01:00",
                "20261009",
                "10:02:00",
                Some(true),
                false,
            ),
        ] {
            let now = NaiveDateTime::parse_from_str(now, "%Y%m%d %H:%M:%S").unwrap();
            let mut quote = quote.clone();
            quote.date = date.to_string();
            quote.time = time.to_string();
            let quotes = HashMap::from([(quote.ts_code.clone(), quote)]);
            assert_eq!(
                check_market_activity(now, &quotes, || calendar).0,
                expected,
                "{now}"
            );
        }
        let now = NaiveDateTime::parse_from_str("20261009 10:01:00", "%Y%m%d %H:%M:%S").unwrap();
        assert!(!check_market_activity(now, &HashMap::new(), || Some(true)).0);
        let mut quotes = HashMap::from([(quote.ts_code.clone(), quote.clone())]);
        let mut stale = quote.clone();
        stale.date = "20261008".to_string();
        quotes.insert("stale".to_string(), stale);
        assert!(!check_market_activity(now, &quotes, || Some(true)).0);
        quotes.insert("fresh".to_string(), quote);
        assert!(check_market_activity(now, &quotes, || Some(false)).0);
        assert!(
            check_market_activity(now, &quotes, || panic!(
                "fresh quotes must not read calendar"
            ))
            .0
        );
        let closed = NaiveDateTime::parse_from_str("20261009 15:00:00", "%Y%m%d %H:%M:%S").unwrap();
        assert!(
            !check_market_activity(closed, &quotes, || panic!(
                "closed session must not read calendar"
            ))
            .0
        );
    }

    #[test]
    fn similarity_rank_dependency_detection_matches_s_rank_only() {
        let targets = HashSet::from(["S_RANK"]);
        assert!(program_uses_ident(
            &parse_program("S_RANK <= 100 AND RT_OP > 1"),
            &targets
        ));
        assert!(!program_uses_ident(
            &parse_program("RT_OP > 1 AND C > O"),
            &targets
        ));
    }

    #[test]
    fn compiled_intraday_template_reports_ref_warmup() {
        let templates = vec![IntradayMonitorTemplate {
            id: "sort".to_string(),
            name: "其他排序".to_string(),
            expression: "REF(C, 1)".to_string(),
        }];
        let compiled = compile_intraday_templates(&templates);
        let Some(CompiledIntradayMonitorTemplate::Ready(template)) = compiled.get("sort") else {
            panic!("template should compile");
        };
        assert_eq!(template.warmup_need, 1);
    }

    #[test]
    fn realtime_data_only_refreshes_when_version_changes() {
        assert!(!has_new_realtime_data(
            Some("20240603 09:31:00"),
            Some("20240603 09:31:00"),
        ));
        assert!(!has_new_realtime_data(
            Some("20240603 09:31:00"),
            Some("20240603 09:30:59"),
        ));
        assert!(has_new_realtime_data(
            Some("20240603 09:31:00"),
            Some("20240603 09:31:01"),
        ));
        assert!(has_new_realtime_data(None, Some("20240603 09:31:00"),));
        assert!(!has_new_realtime_data(Some("20240603 09:31:00"), None));
        assert!(has_new_realtime_data(
            Some("20240603 15:00:00|volume-ratio:0|rank:ffffffff"),
            Some("20240603 15:00:00|volume-ratio:0|rank:00000001"),
        ));
        assert!(!has_new_realtime_data(
            Some("20240603 15:00:00|volume-ratio:0|rank:00000001"),
            Some("20240603 15:00:00|volume-ratio:0|rank:00000001"),
        ));
    }

    #[test]
    fn build_rows_keeps_unranked_and_unquoted_stocks() {
        let mut ranks = HashMap::new();
        ranks.insert(
            "000001.SZ".to_string(),
            RankContext {
                strategy_triggers: vec![AllMarketStrategyTrigger {
                    rule_id: "r1".to_string(),
                    rule_name: "新高无量".to_string(),
                    tags: vec!["主升".to_string()],
                    progress_hint: None,
                    intraday_watch_hint: None,
                    similarity_score_hint: None,
                    five_day_score_hint: None,
                    sector_score_hint: None,
                    composite_hint: None,
                    trade_date: "20240603".to_string(),
                    days_ago: 0,
                    progress: Some(82.0),
                    intraday_watch: None,
                    similarity_score: None,
                    five_day_score: None,
                    sector_score: None,
                    composite_score: None,
                    composite_weights: None,
                }],
                max_trigger_progress: Some(82.0),
                similarity_rank: Some(3),
                similarity_defense_rank: Some(5),
                similarity: SimilaritySnapshot {
                    rank: Some(3),
                    defense_rank: Some(5),
                    ..Default::default()
                },
            },
        );
        let mut quotes = HashMap::new();
        quotes.insert(
            "000001.SZ".to_string(),
            SinaQuote {
                date: "2024-06-03".to_string(),
                time: "09:31:00".to_string(),
                ts_code: "000001.SZ".to_string(),
                name: "平安银行".to_string(),
                open: 10.0,
                high: 10.2,
                low: 9.9,
                pre_close: 9.8,
                price: 10.1,
                vol: 1000.0,
                amount: 10_000.0,
                change_pct: Some(1.02),
            },
        );

        let mut rows = build_rows(
            &(|| -> SourceMetaCacheEntry {
                SourceMetaCacheEntry {
                    stocks: vec![
                        StockMeta {
                            ts_code: "000001.SZ".to_string(),
                            name: "平安银行".to_string(),
                            board: "主板".to_string(),
                            industry: "银行".to_string(),
                            total_mv_yi: Some(100.0),
                            concept: "银行;互联金融".to_string(),
                            core_concept: String::new(),
                        },
                        StockMeta {
                            ts_code: "300001.SZ".to_string(),
                            name: "特锐德".to_string(),
                            board: "创业板".to_string(),
                            industry: "电气设备".to_string(),
                            total_mv_yi: None,
                            concept: String::new(),
                            core_concept: String::new(),
                        },
                    ],
                    warning: None,
                }
            })(),
            &ranks,
            &quotes,
            &HashMap::new(),
            &HashMap::new(),
            &HashMap::new(),
            &(|| -> RealtimeFetchMeta {
                RealtimeFetchMeta {
                    requested_count: 2,
                    effective_count: 2,
                    fetched_count: 1,
                    truncated: false,
                    refreshed_at: Some("20240603 09:31:00".to_string()),
                    quote_trade_date: Some("20240603".to_string()),
                    quote_time: Some("09:31:00".to_string()),
                }
            })(),
        );

        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].strategy_triggers.len(), 1);
        assert_eq!(rows[0].strategy_triggers[0].rule_name, "新高无量");
        assert_eq!(rows[0].max_trigger_progress, Some(82.0));
        assert_eq!(rows[0].similarity_rank, Some(3));
        assert_eq!(rows[0].concept, "银行;互联金融");
        assert_eq!(rows[0].realtime_trade_date.as_deref(), Some("20240603"));
        let change_open_pct = rows[0]
            .realtime_change_open_pct
            .expect("open change should exist");
        assert!((change_open_pct - 1.0204081632653061).abs() < 1e-9);
        assert!(rows[1].strategy_triggers.is_empty());
        assert_eq!(rows[1].max_trigger_progress, None);
        assert_eq!(rows[1].realtime_price, None);

        let used_all = UsedTemplateFields::from_programs(&[], &[], true);
        let base_row = normalize_runtime_row_data(RowData {
            trade_dates: vec!["20240531".to_string()],
            cols: HashMap::new(),
        })
        .unwrap();
        let entry = AllMarketTemplateRuntimeCacheEntry {
            cache_key: String::new(),
            cache_prefix: String::new(),
            template_order: Vec::new(),
            compiled_templates: HashMap::new(),
            base_stocks: HashMap::from([(
                rows[0].ts_code.clone(),
                CachedStockRuntimeBase::from_row_data(base_row, &used_all),
            )]),
            used_fields: used_all,
            indicator_cache: Vec::new(),
            cyq_chen_runtime_keys: HashSet::new(),
            warning_messages: Vec::new(),
        };
        let program = parse_program("RT_VR > RT_VR5H");
        rows[0].realtime_vol_ratio = Some(3.0);
        for (opening_high, expected) in [(Some(2.0), true), (Some(4.0), false), (None, false)] {
            rows[0].realtime_vol_ratio_opening_high = opening_high;
            let mut runtime = Runtime::default();
            let series_len = populate_template_runtime(
                &mut runtime,
                &entry,
                &rows[0],
                &quotes["000001.SZ"],
                None,
                (None, None),
                None,
            )
            .unwrap();
            assert_eq!(series_len, 2);
            assert_eq!(
                Value::as_num_series(&runtime.vars[RT_OPENING_VOLUME_RATIO_HIGH], 2)
                    .unwrap()
                    .as_ref(),
                &[None, opening_high]
            );
            let value = runtime.eval_program(&program).unwrap();
            assert_eq!(
                Value::as_bool_series(&value, 2).unwrap(),
                vec![false, expected]
            );
        }

        // 20节点U型分时曲线 + 线性时变对数收缩 + 涨跌停封板折扣，及 RT_VVR/RT_RL/RT_MKT/RT_MINS 核对
        for (time, price, ma5, expected_vvol, expected_mins) in [
            ("09:25:00", 9.9, Some(2000.0), None, None),
            (
                "10:00:00",
                9.9,
                Some(2000.0),
                Some(
                    1000.0
                        + (1000.0_f64 / 0.2804).powf(0.35) * 2000.0_f64.powf(0.65) * (1.0 - 0.2804),
                ),
                Some(30.0),
            ),
            ("10:00:00", 9.9, None, Some(1000.0 / 0.2804), Some(30.0)),
            // 主板涨停封板（+10%）：剩余成交量按 0.25 折扣
            (
                "10:00:00",
                11.0,
                Some(2000.0),
                Some(
                    1000.0
                        + (1000.0_f64 / 0.2804).powf(0.35)
                            * 2000.0_f64.powf(0.65)
                            * (1.0 - 0.2804)
                            * 0.25,
                ),
                Some(30.0),
            ),
            (
                "12:00:00",
                9.9,
                Some(2000.0),
                Some(
                    1000.0
                        + (1000.0_f64 / 0.6196).powf(0.50) * 2000.0_f64.powf(0.50) * (1.0 - 0.6196),
                ),
                Some(120.0),
            ),
            (
                "14:00:00",
                9.9,
                Some(2000.0),
                Some(
                    1000.0
                        + (1000.0_f64 / 0.7902).powf(0.60) * 2000.0_f64.powf(0.40) * (1.0 - 0.7902),
                ),
                Some(180.0),
            ),
            ("15:00:03", 9.9, Some(2000.0), Some(1000.0), Some(240.0)),
        ] {
            let mut quote = quotes["000001.SZ"].clone();
            quote.time = time.to_string();
            quote.pre_close = 10.0;
            quote.low = 9.7;
            quote.price = price;
            quote.vol = 1000.0;
            quote.amount = 1_200_000.0;
            let mut runtime = Runtime::default();
            let series_len = populate_template_runtime(
                &mut runtime,
                &entry,
                &rows[0],
                &quote,
                ma5,
                (Some(-0.8), Some(-0.6)),
                Some(RealtimeSectorStats {
                    con_chg: Some(2.4),
                    con_rk: Some(82.5),
                    ind_chg: Some(1.1),
                    ind_rk: Some(64.0),
                }),
            )
            .unwrap();
            assert_eq!(series_len, 2);
            let get_last = |key: &str| Value::as_num_series(&runtime.vars[key], 2).unwrap()[1];
            assert_eq!(get_last("V"), Some(1000.0));
            assert_eq!(get_last("AMOUNT"), Some(1_200_000.0));
            assert!(
                (get_last(RT_REBOUND_FROM_LOW_PCT).unwrap() - ((price - 9.7) / 10.0 * 100.0)).abs()
                    < 1e-6
            );
            assert_eq!(get_last(RT_MARKET_AVG_PCT), Some(-0.8));
            assert_eq!(get_last(RT_MARKET_MEDIAN_PCT), Some(-0.6));
            assert_eq!(get_last(RT_TRADING_MINUTES), expected_mins);
            assert_eq!(get_last(RT_SEC_CONCEPT_CHANGE_PCT), Some(2.4));
            assert_eq!(get_last(RT_SEC_CONCEPT_RANK), Some(82.5));
            assert_eq!(get_last(RT_SEC_INDUSTRY_CHANGE_PCT), Some(1.1));
            assert_eq!(get_last(RT_SEC_INDUSTRY_RANK), Some(64.0));
            let actual_vvol = get_last(RT_VIRTUAL_VOLUME);
            let actual_vamt = get_last(RT_VIRTUAL_AMOUNT);
            let actual_vvr = get_last(RT_VIRTUAL_VOLUME_RATIO);
            match expected_vvol {
                Some(expected) => {
                    assert!((actual_vvol.unwrap() - expected).abs() < 1e-6);
                    assert!(
                        (actual_vamt.unwrap() - 1_200_000.0 * (expected / 1000.0)).abs() < 1e-3
                    );
                    match ma5 {
                        Some(m) => assert!((actual_vvr.unwrap() - expected / m).abs() < 1e-6),
                        None => assert_eq!(actual_vvr, None),
                    }
                }
                None => {
                    assert_eq!(actual_vvol, None);
                    assert_eq!(actual_vamt, None);
                    assert_eq!(actual_vvr, None);
                }
            }
        }
    }

    #[test]
    fn template_runtime_plan_is_reused_and_invalidated_by_indicator_edits() {
        let directory = std::env::temp_dir().join(format!(
            "lianghua-template-cache-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos(),
        ));
        std::fs::create_dir_all(&directory).unwrap();
        let source_path = directory.to_str().unwrap();
        let templates = vec![IntradayMonitorTemplate {
            id: "rt".to_string(),
            name: "实时条件".to_string(),
            expression: "RT_OP > 1 AND RT_VR > 2".to_string(),
        }];
        let first = cached_template_runtime(
            source_path,
            &[],
            &templates,
            TemplateRuntimeDataMode::QuoteOnly,
        )
        .unwrap();
        let second = cached_template_runtime(
            source_path,
            &[],
            &templates,
            TemplateRuntimeDataMode::QuoteOnly,
        )
        .unwrap();
        assert!(Arc::ptr_eq(&first, &second));
        std::fs::write(ind_toml_path(source_path), "version = 1\n").unwrap();
        let revised = cached_template_runtime(
            source_path,
            &[],
            &templates,
            TemplateRuntimeDataMode::QuoteOnly,
        )
        .unwrap();
        assert!(!Arc::ptr_eq(&first, &revised));
        assert_ne!(first.cache_key, revised.cache_key);
        let cache = template_runtime_cache().lock().unwrap();
        assert_eq!(
            cache
                .keys()
                .filter(|key| key.starts_with(&first.cache_prefix))
                .count(),
            1
        );
        drop(cache);
        std::fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn intraday_watch_supports_ref_market_panel_fields() {
        let directory = std::env::temp_dir().join(format!(
            "lianghua-watch-mkt-panel-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos(),
        ));
        std::fs::create_dir_all(&directory).unwrap();
        let source_path = directory.to_str().unwrap();
        let ind_text = "version = 1\n[[ind]]\nname = 'MKT_ALL_DD20'\nscope = 'market'\nexpr = 'CS_MEAN(PCT_CHG)'\nprec = 4\n";
        std::fs::write(ind_toml_path(source_path), ind_text).unwrap();
        let inds = crate::data::IndsData::parse_from_text(ind_text).unwrap();
        let signature = crate::data::panel::config_signature(source_path, &inds).unwrap();

        let conn = Connection::open(source_db_path(source_path)).unwrap();
        conn.execute_batch(
            "CREATE TABLE stock_data (ts_code VARCHAR, trade_date VARCHAR, adj_type VARCHAR, open DOUBLE, high DOUBLE, low DOUBLE, close DOUBLE, pre_close DOUBLE, pct_chg DOUBLE, vol DOUBLE, amount DOUBLE, tor DOUBLE);
             INSERT INTO stock_data VALUES
               ('000001.SZ', '20240603', 'qfq', 10.0, 10.2, 9.9, 10.1, 10.0, 1.0, 1000.0, 1010000.0, 1.0),
               ('000001.SZ', '20240604', 'qfq', 10.1, 10.3, 10.0, 10.2, 10.1, 0.99, 1100.0, 1122000.0, 1.1);
             CREATE TABLE indicator_panel_values (name VARCHAR, ts_code VARCHAR, trade_date VARCHAR, value DOUBLE);
             CREATE TABLE indicator_panel_sessions (trade_date VARCHAR PRIMARY KEY);
             CREATE TABLE indicator_panel_state (id INTEGER PRIMARY KEY, version INTEGER, signature VARCHAR, dirty_from VARCHAR);
             INSERT INTO indicator_panel_sessions VALUES ('20240603'), ('20240604');
             INSERT INTO indicator_panel_values VALUES
               ('MKT_ALL_DD20', '', '20240603', 3.5),
               ('MKT_ALL_DD20', '', '20240604', 6.25);",
        )
        .unwrap();
        conn.execute(
            "INSERT INTO indicator_panel_state VALUES (1, 1, ?, NULL)",
            [signature],
        )
        .unwrap();
        drop(conn);

        let stocks = vec![StockMeta {
            ts_code: "000001.SZ".to_string(),
            name: "平安银行".to_string(),
            board: "主板".to_string(),
            industry: "银行".to_string(),
            total_mv_yi: Some(100.0),
            concept: String::new(),
            core_concept: String::new(),
        }];
        let templates = vec![IntradayMonitorTemplate {
            id: "w1".to_string(),
            name: "市场面板观察".to_string(),
            expression: "REF(MKT_ALL_DD20, 1) * 2 + RT_MKT_AVG".to_string(),
        }];
        let entry = cached_template_runtime(
            source_path,
            &stocks,
            &templates,
            TemplateRuntimeDataMode::QuoteOnly,
        )
        .unwrap();
        let quote = SinaQuote {
            date: "2024-06-05".to_string(),
            time: "14:55:00".to_string(),
            ts_code: "000001.SZ".to_string(),
            name: "平安银行".to_string(),
            open: 10.2,
            high: 10.4,
            low: 10.1,
            price: 10.3,
            pre_close: 10.2,
            vol: 1200.0,
            amount: 1_236_000.0,
            change_pct: Some(0.98),
        };
        let meta = SourceMetaCacheEntry {
            stocks: stocks.clone(),
            warning: None,
        };
        let rows = build_rows(
            &meta,
            &HashMap::new(),
            &HashMap::from([("000001.SZ".to_string(), quote.clone())]),
            &HashMap::new(),
            &HashMap::new(),
            &HashMap::new(),
            &RealtimeFetchMeta {
                requested_count: 1,
                effective_count: 1,
                fetched_count: 1,
                truncated: false,
                refreshed_at: Some("20240605 14:55:00".to_string()),
                quote_trade_date: Some("20240605".to_string()),
                quote_time: Some("14:55:00".to_string()),
            },
        );
        let mut runtime = Runtime::default();
        let series_len = populate_template_runtime(
            &mut runtime,
            &entry,
            &rows[0],
            &quote,
            Some(1050.0),
            (Some(1.5), Some(1.2)),
            None,
        )
        .unwrap();
        let CompiledIntradayMonitorTemplate::Ready(compiled) =
            entry.compiled_templates.get("w1").unwrap()
        else {
            panic!("template should compile");
        };
        let value = eval_other_sort_value(&mut runtime, compiled, series_len)
            .unwrap()
            .unwrap();
        // 20240604 的 MKT_ALL_DD20 = 6.25，当日 RT_MKT_AVG = 1.5 => 6.25 * 2 + 1.5 = 14.0
        assert!((value - 14.0).abs() < 1e-6, "unexpected value: {value}");

        std::fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn intraday_watch_replace_last_preserves_ref_ma_warmup() {
        let directory = std::env::temp_dir().join(format!(
            "lianghua_watch_replace_last_{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&directory);
        std::fs::create_dir_all(&directory).unwrap();

        let source_db = source_db_path(directory.to_str().unwrap());
        let conn = Connection::open(&source_db).unwrap();
        conn.execute_batch(
            "CREATE TABLE stock_data (
                ts_code VARCHAR, trade_date VARCHAR, adj_type VARCHAR,
                open DOUBLE, high DOUBLE, low DOUBLE, close DOUBLE, pre_close DOUBLE,
                change DOUBLE, pct_chg DOUBLE, vol DOUBLE, amount DOUBLE, tor DOUBLE
            );",
        )
        .unwrap();
        // 插入 6 个交易日，最新日为 20240606；REF(MA(V, 5), 1) 的 warmup=5，需要 6 行
        for (i, td) in [
            "20240601", "20240602", "20240603", "20240604", "20240605", "20240606",
        ]
        .iter()
        .enumerate()
        {
            let v = 100.0 * (i as f64 + 1.0);
            conn.execute(
                "INSERT INTO stock_data VALUES ('000001.SZ', ?, 'qfq', 10, 10.5, 9.8, 10.2, 10.0, 0.2, 2.0, ?, 1000, 1.0)",
                params![td, v],
            )
            .unwrap();
        }
        drop(conn);

        let stocks = vec![StockMeta {
            ts_code: "000001.SZ".to_string(),
            name: "平安银行".to_string(),
            board: "主板".to_string(),
            industry: String::new(),
            total_mv_yi: Some(2000.0),
            concept: String::new(),
            core_concept: String::new(),
        }];
        let templates = vec![IntradayMonitorTemplate {
            id: "w_ref_ma".to_string(),
            name: "w_ref_ma".to_string(),
            expression: "DIV(V, MAX(REF(MA(V, 5), 1), 1))".to_string(),
        }];
        let entry = cached_template_runtime(
            directory.to_str().unwrap(),
            &stocks,
            &templates,
            TemplateRuntimeDataMode::QuoteOnly,
        )
        .unwrap();
        // 模拟盘后/周末刷新：quote.date == base.last_trade_date (20240606) => replace_last = true
        let quote = SinaQuote {
            ts_code: "000001.SZ".to_string(),
            name: "平安银行".to_string(),
            date: "2024-06-06".to_string(),
            time: "15:00:00".to_string(),
            open: 10.0,
            high: 10.5,
            low: 9.8,
            price: 10.2,
            pre_close: 10.0,
            vol: 600.0,
            amount: 1000.0,
            change_pct: Some(2.0),
        };
        let meta = SourceMetaCacheEntry {
            stocks: stocks.clone(),
            warning: None,
        };
        let rows = build_rows(
            &meta,
            &HashMap::new(),
            &HashMap::from([("000001.SZ".to_string(), quote.clone())]),
            &HashMap::new(),
            &HashMap::new(),
            &HashMap::new(),
            &RealtimeFetchMeta {
                requested_count: 1,
                effective_count: 1,
                fetched_count: 1,
                truncated: false,
                refreshed_at: Some("20240606 15:00:00".to_string()),
                quote_trade_date: Some("20240606".to_string()),
                quote_time: Some("15:00:00".to_string()),
            },
        );
        let mut runtime = Runtime::default();
        let series_len = populate_template_runtime(
            &mut runtime,
            &entry,
            &rows[0],
            &quote,
            Some(300.0),
            (Some(0.0), Some(0.0)),
            None,
        )
        .unwrap();
        let CompiledIntradayMonitorTemplate::Ready(compiled) =
            entry.compiled_templates.get("w_ref_ma").unwrap()
        else {
            panic!("template should compile");
        };
        let val = runtime
            .eval_program_value_at(&compiled.ast, series_len.saturating_sub(1))
            .ok()
            .flatten()
            .and_then(|v| match v {
                Value::Num(n) if n.is_finite() => Some(n),
                _ => None,
            })
            .or_else(|| {
                eval_other_sort_value(&mut runtime, compiled, series_len)
                    .ok()
                    .flatten()
            });
        // 前 5 日 V = [100, 200, 300, 400, 500], MA = 300; 当日 V = 600 => 600 / 300 = 2.0
        assert!(
            val.is_some_and(|v| (v - 2.0).abs() < 1e-6),
            "replace_last=true 应正常算出 REF(MA(V,5),1)，实际={val:?}"
        );
        std::fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn compute_trigger_composite_score_respects_rule_weights_and_missing_dims() {
        let full = compute_trigger_composite_score(
            Some(60.0),
            Some(50.0),
            Some(80.0),
            Some(40.0),
            Some(30.0),
            [2.0, 2.0, 1.0, 0.0, 0.0],
        );
        assert!((full.unwrap() - 60.0).abs() < 1e-9);
        let with_f5_and_sec = compute_trigger_composite_score(
            Some(60.0),
            Some(50.0),
            Some(80.0),
            Some(40.0),
            Some(50.0),
            [2.0, 2.0, 1.0, 1.0, 1.0],
        );
        assert!((with_f5_and_sec.unwrap() - 390.0 / 7.0).abs() < 1e-9);
        let pre_open = compute_trigger_composite_score(
            Some(60.0),
            None,
            Some(90.0),
            None,
            None,
            [2.0, 2.0, 1.0, 1.0, 1.0],
        );
        assert!((pre_open.unwrap() - 70.0).abs() < 1e-9);
        let no_watch = compute_trigger_composite_score(
            Some(60.0),
            Some(10.0),
            Some(90.0),
            None,
            None,
            [2.0, 0.0, 1.0, 0.0, 0.0],
        );
        assert!((no_watch.unwrap() - 70.0).abs() < 1e-9);
        assert_eq!(
            compute_trigger_composite_score(
                None,
                None,
                None,
                None,
                None,
                [2.0, 2.0, 1.0, 1.0, 1.0]
            ),
            None
        );
    }

    #[test]
    fn compute_realtime_sector_stats_filters_pseudo_and_averages_concepts() {
        let make_row = |code: &str, ind: &str, con: &str, chg: f64| -> AllMarketMonitorRow {
            AllMarketMonitorRow {
                ts_code: code.to_string(),
                name: code.to_string(),
                board: "主板".to_string(),
                industry: ind.to_string(),
                concept: con.to_string(),
                core_concept: String::new(),
                strategy_triggers: Vec::new(),
                max_trigger_progress: None,
                max_intraday_watch: None,
                max_similarity_score: None,
                max_five_day_score: None,
                max_sector_score: None,
                composite_score: None,
                similarity_rank: None,
                similarity_defense_rank: None,
                similarity_metrics: SimilaritySnapshot::default(),
                realtime_trade_date: None,
                realtime_price: Some(10.0),
                realtime_open: None,
                realtime_high: None,
                realtime_low: None,
                realtime_pre_close: None,
                realtime_avg_price: None,
                realtime_change_pct: Some(chg),
                realtime_change_open_pct: None,
                realtime_vol: None,
                realtime_amount: None,
                realtime_vol_ratio: None,
                realtime_vol_ratio_high: None,
                realtime_vol_ratio_opening_high: None,
                return_5d_pct: None,
                other_sort_value: None,
                template_hits: None,
                total_mv_yi: None,
                refreshed_at: None,
            }
        };
        let rows = vec![
            make_row("000001.SZ", "算力", "AI;融资融券", 4.0),
            make_row("000002.SZ", "算力", "AI;芯片", 2.0),
            make_row("000003.SZ", "半导体", "芯片;独苗概念", -2.0),
        ];
        // 行业: 算力=+3.0 (rk=100), 半导体=-2.0 (rk=0)
        // 概念(min_count=2, 剔除融资融券): AI=+3.0 (rk=100), 芯片=0.0 (rk=0); 独苗概念仅1只被剔除
        let stats = compute_realtime_sector_stats(&rows);
        let s1 = stats["000001.SZ"];
        assert!((s1.con_chg.unwrap() - 3.0).abs() < 1e-9);
        assert!((s1.con_rk.unwrap() - 100.0).abs() < 1e-9);
        assert!((s1.ind_chg.unwrap() - 3.0).abs() < 1e-9);
        assert!((s1.ind_rk.unwrap() - 100.0).abs() < 1e-9);

        // 000002.SZ 同时属于 AI(+3.0, rk=100) 与 芯片(0.0, rk=0) -> 取均值 (+1.5, rk=50)
        let s2 = stats["000002.SZ"];
        assert!((s2.con_chg.unwrap() - 1.5).abs() < 1e-9);
        assert!((s2.con_rk.unwrap() - 50.0).abs() < 1e-9);

        // 000003.SZ 仅有效概念 芯片(0.0, rk=0)，独苗概念被过滤
        let s3 = stats["000003.SZ"];
        assert!((s3.con_chg.unwrap() - 0.0).abs() < 1e-9);
        assert!((s3.con_rk.unwrap() - 0.0).abs() < 1e-9);
        assert!((s3.ind_chg.unwrap() - (-2.0)).abs() < 1e-9);
        assert!((s3.ind_rk.unwrap() - 0.0).abs() < 1e-9);
    }
}
