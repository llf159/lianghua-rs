use crate::trigger_similarity::ranking::samples::{
    assign_ranks, build_ranking_samples_for_stock_batch, load_history_anchors,
};
use crate::trigger_similarity::ranking::store::{
    config_key, ensure_ranking_tables, load_active_config_record, load_data_signature,
    parse_active_config_key, parse_config_key, stable_content_signature,
};
use crate::trigger_similarity::*;

use super::store::open_ranking_conn;
use super::*;
use crate::data::ind_toml_path;
use crate::data::similarity_db_path;
use crate::trigger_similarity::channel::FusedCandidateMatrix;
use crate::trigger_similarity::channel::PackedChannelMatrix;
use crate::trigger_similarity::channel::final_similarity;
use crate::trigger_similarity::channel::indicator_channel_groups;
use crate::trigger_similarity::load::load_all_trade_dates;
use crate::trigger_similarity::load::load_market_schema;
use crate::trigger_similarity::load::resolve_benchmark_index_code;
use crate::trigger_similarity::load::resolve_existing_trade_date;
use crate::trigger_similarity::sample::{load_benchmark_rows, load_board_mv_benchmarks};
use duckdb::Connection;
use duckdb::params;
use lianghua_app_shared::build_concepts_map;
use lianghua_app_shared::build_industry_map;
use lianghua_app_shared::build_name_map;
use lianghua_app_shared::normalize_trade_date;

use rayon::prelude::*;
use std::collections::{HashMap, HashSet};
use std::sync::Mutex;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering as AtomicOrdering;
use std::time::Instant;
#[allow(clippy::too_many_arguments)]
pub fn run_strategy_trigger_similarity_ranking(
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
    compute_strategy_trigger_similarity_ranking(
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
        None,
    )?
    .0
    .ok_or_else(|| "排行榜未生成".to_string())
}

pub fn recompute_strategy_trigger_similarity_samples(
    source_path: &str,
    date: &str,
    config_key: &str,
    codes: &[String],
) -> Result<Vec<StrategyTriggerRankingRow>, String> {
    let config = parse_active_config_key(config_key, String::new())
        .ok_or_else(|| "保存的相似度参数无法解析".to_string())?
        .config;
    if config.algorithm_version != ALGORITHM_VERSION {
        return Err("保存的相似度算法版本与当前不同，不能直接重算比对".to_string());
    }
    compute_strategy_trigger_similarity_ranking(
        source_path.to_string(),
        Some(date.to_string()),
        Some(config.window_trade_days as u32),
        Some(config.pool_segments as u32),
        Some(config.outcome_trade_days as u32),
        Some(config.benchmark_index_code),
        None,
        None,
        None,
        None,
        None,
        Some(config.sample_gap_trade_days as u32),
        Some(codes),
    )
    .map(|result| result.1)
}

struct BatchSharedContext {
    all_trade_dates: Vec<String>,
    schema: MarketSchema,
    indicator_groups: Vec<u8>,
    benchmark_rows: HashMap<String, BenchmarkObservation>,
    board_mv_benchmarks: HashMap<String, BoardMvDayBenchmark>,
    name_map: HashMap<String, String>,
    industry_map: HashMap<String, String>,
    concept_map: HashMap<String, String>,
    initial_signature: String,
    scope_signature: String,
    config_key: String,
    cache_key: String,
    window_trade_days: usize,
    pool_segments: usize,
    outcome_trade_days: usize,
    sample_gap_trade_days: usize,
    candidate_gap_trade_days: usize,
    benchmark_index_code: String,
    shared_prep_ms: u64,
}

struct DayComputeResult {
    universe_count: usize,
    ranked_count: usize,
    evaluated_anchor_count: usize,
    sample_rows: Vec<StrategyTriggerRankingRow>,
}

type AnchorKey = (String, String, String);

struct BatchCandidatePool {
    samples: HashMap<AnchorKey, RankingSample>,
    newly_built_keys: HashSet<AnchorKey>,
    last_anchors: Vec<Anchor>,
    last_trade_date: Option<String>,
}

impl BatchCandidatePool {
    fn new() -> Self {
        Self {
            samples: HashMap::new(),
            newly_built_keys: HashSet::new(),
            last_anchors: Vec::new(),
            last_trade_date: None,
        }
    }

    fn key_of(anchor: &Anchor) -> AnchorKey {
        (
            anchor.ts_code.clone(),
            anchor.start_trade_date.clone(),
            anchor.end_trade_date.clone(),
        )
    }
}

#[allow(clippy::too_many_arguments)]
fn prepare_batch_shared_context(
    conn: &Connection,
    source_path: &str,
    max_trade_date: &str,
    window_trade_days: Option<u32>,
    pool_segments: Option<u32>,
    outcome_trade_days: Option<u32>,
    benchmark_index_code: Option<String>,
    sample_gap_trade_days: Option<u32>,
) -> Result<BatchSharedContext, String> {
    let active_config = get_strategy_trigger_similarity_active_config(conn)?;
    let window_trade_days = window_trade_days
        .map(|v| v as usize)
        .filter(|v| *v >= 3)
        .or_else(|| {
            active_config
                .as_ref()
                .map(|config| config.window_trade_days)
        })
        .unwrap_or(DEFAULT_WINDOW_TRADE_DAYS);
    let pool_segments = pool_segments
        .map(|v| v as usize)
        .filter(|v| *v > 0)
        .or_else(|| active_config.as_ref().map(|config| config.pool_segments))
        .unwrap_or(DEFAULT_POOL_SEGMENTS)
        .min(MAX_POOL_SEGMENTS)
        .min(window_trade_days);
    let outcome_trade_days = outcome_trade_days
        .map(|v| v as usize)
        .filter(|v| *v > 0)
        .or_else(|| {
            active_config
                .as_ref()
                .map(|config| config.outcome_trade_days)
        })
        .unwrap_or(DEFAULT_OUTCOME_TRADE_DAYS);
    let sample_gap_trade_days = sample_gap_trade_days
        .map(|v| v as usize)
        .or_else(|| {
            active_config
                .as_ref()
                .map(|config| config.sample_gap_trade_days)
        })
        .unwrap_or(MIN_SAMPLE_GAP_TRADE_DAYS);
    let benchmark_index_code =
        resolve_benchmark_index_code(benchmark_index_code.as_deref().or_else(|| {
            active_config
                .as_ref()
                .map(|config| config.benchmark_index_code.as_str())
        }))?;
    let initial_signature = load_data_signature(conn, source_path, max_trade_date)?;
    let phase = Instant::now();
    let all_trade_dates = load_all_trade_dates(conn)?;
    let candidate_gap_trade_days = outcome_trade_days.max(sample_gap_trade_days);
    let schema = load_market_schema(conn)?;
    let first_date = all_trade_dates
        .first()
        .map(String::as_str)
        .unwrap_or(max_trade_date);
    let benchmark_rows =
        load_benchmark_rows(conn, first_date, max_trade_date, &benchmark_index_code)?;
    let board_mv_benchmarks = load_board_mv_benchmarks(
        conn,
        first_date,
        max_trade_date,
        outcome_trade_days,
        &schema,
    )?;
    let name_map = build_name_map(source_path).unwrap_or_default();
    let industry_map = build_industry_map(source_path).unwrap_or_default();
    let concept_map = build_concepts_map(source_path).unwrap_or_default();
    let indicator_groups = indicator_channel_groups(&schema.indicator_columns);
    let key = config_key(
        window_trade_days,
        pool_segments,
        outcome_trade_days,
        sample_gap_trade_days,
        &benchmark_index_code,
    );
    let cache_key = format!("{key}|{}", schema.indicator_columns.join(","));
    let indicator_signature = stable_content_signature(&ind_toml_path(source_path))?;
    let scope_signature = format!(
        "{SEMANTIC_DEFINITION_SIGNATURE_PREFIX}features=v23-objective-pv-ind-decoupled|indicator={indicator_signature}|columns={}",
        schema.indicator_columns.join("\u{1f}")
    );
    Ok(BatchSharedContext {
        all_trade_dates,
        schema,
        indicator_groups,
        benchmark_rows,
        board_mv_benchmarks,
        name_map,
        industry_map,
        concept_map,
        initial_signature,
        scope_signature,
        config_key: key,
        cache_key,
        window_trade_days,
        pool_segments,
        outcome_trade_days,
        sample_gap_trade_days,
        candidate_gap_trade_days,
        benchmark_index_code,
        shared_prep_ms: elapsed_ms(phase),
    })
}

#[allow(clippy::too_many_arguments)]
pub fn run_strategy_trigger_similarity_ranking_range(
    source_path: String,
    start_date: String,
    end_date: String,
    window_trade_days: Option<u32>,
    pool_segments: Option<u32>,
    outcome_trade_days: Option<u32>,
    benchmark_index_code: Option<String>,
    sample_gap_trade_days: Option<u32>,
) -> Result<StrategyTriggerRankingBatchResult, String> {
    let _guard = RANKING_COMPUTE_LOCK
        .get_or_init(|| Mutex::new(()))
        .try_lock()
        .map_err(|_| "全市场相似排行榜正在计算，请等待当前任务完成".to_string())?;
    let started = Instant::now();
    *RANKING_PROGRESS
        .get_or_init(|| Mutex::new(None))
        .lock()
        .expect("相似排行榜进度锁被污染") = None;
    clear_ranking_batch_context();
    struct BatchContextGuard;
    impl Drop for BatchContextGuard {
        fn drop(&mut self) {
            clear_ranking_batch_context();
        }
    }
    let _batch_ctx_guard = BatchContextGuard;

    let source_path = source_path.trim().to_string();
    if source_path.is_empty() {
        return Err("source_path 不能为空".to_string());
    }
    let normalized_start = normalize_trade_date(&start_date)
        .ok_or_else(|| "开始日期格式无效，应为 YYYYMMDD 或 YYYY-MM-DD".to_string())?;
    let normalized_end = normalize_trade_date(&end_date)
        .ok_or_else(|| "结束日期格式无效，应为 YYYYMMDD 或 YYYY-MM-DD".to_string())?;
    if normalized_start > normalized_end {
        return Err("开始日期不能晚于结束日期".to_string());
    }
    super::set_ranking_progress("prepare", "准备批量行情基准与横截面", 0, 0);
    crate::data::download_state::ensure_stock_data_ready_for_derived(&source_path)?;

    let mut conn = open_ranking_conn(&source_path)?;
    let all_dates_preview = load_all_trade_dates(&conn)?;
    let selected_dates: Vec<(usize, String)> = all_dates_preview
        .iter()
        .enumerate()
        .filter(|(_, date)| {
            date.as_str() >= normalized_start.as_str() && date.as_str() <= normalized_end.as_str()
        })
        .map(|(idx, date)| (idx, date.clone()))
        .collect();
    if selected_dates.is_empty() {
        return Err(format!(
            "区间 {normalized_start} 至 {normalized_end} 内没有可用行情交易日"
        ));
    }
    let max_selected_date = selected_dates.last().unwrap().1.clone();
    let shared = prepare_batch_shared_context(
        &conn,
        &source_path,
        &max_selected_date,
        window_trade_days,
        pool_segments,
        outcome_trade_days,
        benchmark_index_code,
        sample_gap_trade_days,
    )?;

    let mut run_dates = Vec::with_capacity(selected_dates.len());
    let mut skipped_early_days = 0usize;
    for (idx, date) in selected_dates {
        if idx < shared.candidate_gap_trade_days {
            skipped_early_days += 1;
        } else {
            run_dates.push(date);
        }
    }
    if run_dates.is_empty() {
        return Err(format!(
            "区间 {normalized_start} 至 {normalized_end} 内所有交易日前均不足 {} 个交易日，无法隔离最近样本",
            shared.candidate_gap_trade_days
        ));
    }

    let total_days = run_dates.len();
    let mut warnings = Vec::new();
    if skipped_early_days > 0 {
        warnings.push(format!(
            "区间开头有 {skipped_early_days} 个交易日前置历史不足 {} 日，已自动跳过，实际从 {} 开始计算。",
            shared.candidate_gap_trade_days,
            run_dates[0]
        ));
    }

    let mut last_result = DayComputeResult {
        universe_count: 0,
        ranked_count: 0,
        evaluated_anchor_count: 0,
        sample_rows: Vec::new(),
    };
    let mut batch_pool = (total_days > 1).then(BatchCandidatePool::new);
    for (day_idx, trade_date) in run_dates.iter().enumerate() {
        lianghua_model::task::checkpoint()?;
        set_ranking_batch_context(day_idx + 1, total_days, trade_date);
        last_result = compute_and_commit_single_day(
            &source_path,
            &mut conn,
            &shared,
            trade_date,
            None,
            batch_pool.as_mut(),
        )?;
    }

    if let Some(pool) = batch_pool
        && let Some(last_date) = pool.last_trade_date.as_deref()
        && !pool.newly_built_keys.is_empty()
    {
        set_ranking_progress(
            "candidate-fingerprints",
            "正在汇总写入批量历史指纹缓存",
            0,
            pool.newly_built_keys.len(),
        );
        let mut cache = super::cache::FingerprintCache::open(
            &conn,
            &source_path,
            &shared.cache_key,
            last_date,
            &pool.last_anchors,
        )?;
        let to_store: Vec<RankingSample> = pool
            .samples
            .into_iter()
            .filter_map(|(key, sample)| pool.newly_built_keys.contains(&key).then_some(sample))
            .collect();
        if !to_store.is_empty() {
            cache.store(&to_store)?;
        }
        cache.release_connection()?;
        cache.finish()?;
    }

    clear_ranking_batch_context();
    super::set_ranking_progress(
        "completed",
        &format!("走势相似排行榜批量计算完成（共 {total_days} 个交易日）"),
        total_days,
        total_days,
    );
    Ok(StrategyTriggerRankingBatchResult {
        start_date: normalized_start,
        end_date: normalized_end,
        first_computed_date: run_dates.first().cloned().unwrap_or_default(),
        last_computed_date: run_dates.last().cloned().unwrap_or_default(),
        computed_days: total_days,
        skipped_early_days,
        last_universe_count: last_result.universe_count,
        last_ranked_count: last_result.ranked_count,
        last_evaluated_anchor_count: last_result.evaluated_anchor_count,
        elapsed_ms: elapsed_ms(started),
        warnings,
    })
}

#[allow(clippy::too_many_arguments)]
fn compute_strategy_trigger_similarity_ranking(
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
    sample_codes: Option<&[String]>,
) -> Result<
    (
        Option<StrategyTriggerRankingPageData>,
        Vec<StrategyTriggerRankingRow>,
    ),
    String,
> {
    let _guard = RANKING_COMPUTE_LOCK
        .get_or_init(|| Mutex::new(()))
        .try_lock()
        .map_err(|_| "全市场相似排行榜正在计算，请等待当前任务完成".to_string())?;
    if sample_codes.is_none() {
        *RANKING_PROGRESS
            .get_or_init(|| Mutex::new(None))
            .lock()
            .expect("相似排行榜进度锁被污染") = None;
        clear_ranking_batch_context();
    }
    if sample_codes.is_none() {
        super::set_ranking_progress("prepare", "读取行情、策略触发和市场环境", 0, 0);
    }
    let source_path = source_path.trim().to_string();
    if source_path.is_empty() {
        return Err("source_path 不能为空".to_string());
    }
    if sample_codes.is_none() {
        crate::data::download_state::ensure_stock_data_ready_for_derived(&source_path)?;
    }
    let mut conn = open_ranking_conn(&source_path)?;
    let resolved_trade_date = resolve_existing_trade_date(&conn, trade_date)?;
    if sample_codes.is_none() {
        set_ranking_batch_context(1, 1, &resolved_trade_date);
    }
    struct SingleDayContextGuard(bool);
    impl Drop for SingleDayContextGuard {
        fn drop(&mut self) {
            if self.0 {
                clear_ranking_batch_context();
            }
        }
    }
    let _single_ctx_guard = SingleDayContextGuard(sample_codes.is_none());

    let shared = prepare_batch_shared_context(
        &conn,
        &source_path,
        &resolved_trade_date,
        window_trade_days,
        pool_segments,
        outcome_trade_days,
        benchmark_index_code,
        sample_gap_trade_days,
    )?;
    let day_result = compute_and_commit_single_day(
        &source_path,
        &mut conn,
        &shared,
        &resolved_trade_date,
        sample_codes,
        None,
    )?;
    if sample_codes.is_some() {
        return Ok((None, day_result.sample_rows));
    }
    drop(conn);
    super::set_ranking_progress("read-result", "正在读取排行榜结果", 0, 0);
    let page = get_strategy_trigger_similarity_ranking_page(
        source_path,
        Some(resolved_trade_date),
        Some(shared.window_trade_days as u32),
        Some(shared.pool_segments as u32),
        Some(shared.outcome_trade_days as u32),
        Some(shared.benchmark_index_code.clone()),
        limit,
        boards,
        exclude_st_board,
        total_mv_min,
        total_mv_max,
        None,
        Some(shared.sample_gap_trade_days as u32),
        None,
    )?;
    super::set_ranking_progress("completed", "走势相似排行榜计算完成", 1, 1);
    Ok((Some(page), Vec::new()))
}

fn compute_and_commit_single_day(
    source_path: &str,
    conn: &mut Connection,
    shared: &BatchSharedContext,
    resolved_trade_date: &str,
    sample_codes: Option<&[String]>,
    mut batch_pool: Option<&mut BatchCandidatePool>,
) -> Result<DayComputeResult, String> {
    let started = Instant::now();
    let set_ranking_progress = |phase: &str, message: &str, completed: usize, total: usize| {
        if sample_codes.is_none() {
            super::set_ranking_progress(phase, message, completed, total);
        }
    };
    let all_trade_dates = &shared.all_trade_dates;
    let target_index = all_trade_dates
        .binary_search(&resolved_trade_date.to_string())
        .map_err(|_| format!("参考日不在行情交易日中: {resolved_trade_date}"))?;
    let window_trade_days = shared.window_trade_days;
    let pool_segments = shared.pool_segments;
    let outcome_trade_days = shared.outcome_trade_days;
    let candidate_gap_trade_days = shared.candidate_gap_trade_days;
    if target_index < candidate_gap_trade_days {
        return Err(format!(
            "参考日前不足 {candidate_gap_trade_days} 个交易日，无法隔离最近样本"
        ));
    }
    let target_start_index = (target_index + 1).saturating_sub(window_trade_days);
    let target_start_date = all_trade_dates[target_start_index].clone();
    let historical_cutoff_date = all_trade_dates[target_index - candidate_gap_trade_days].clone();
    let earliest_candidate_date = all_trade_dates
        .get(window_trade_days.saturating_sub(1))
        .map(String::as_str)
        .unwrap_or(&all_trade_dates[0]);
    let schema = &shared.schema;
    let benchmark_rows = &shared.benchmark_rows;
    let board_mv_benchmarks = &shared.board_mv_benchmarks;
    let name_map = &shared.name_map;
    let industry_map = &shared.industry_map;
    let concept_map = &shared.concept_map;
    let indicator_groups = &shared.indicator_groups;

    let mut timings = vec![StrategyTriggerRankingTiming {
        label: "行情基准与横截面".to_string(),
        elapsed_ms: shared.shared_prep_ms,
    }];

    let phase = Instant::now();
    set_ranking_progress("select-templates", "正在抽取历史客观样本", 0, 0);
    let (candidate_anchors, candidate_universe_count) = load_history_anchors(
        conn,
        earliest_candidate_date,
        &historical_cutoff_date,
        all_trade_dates,
        window_trade_days,
    )?;
    let candidate_anchor_count = candidate_anchors.len();
    let use_in_memory_pool = batch_pool
        .as_ref()
        .is_some_and(|pool| !pool.samples.is_empty());
    let mut fingerprint_cache = if sample_codes.is_none() && !use_in_memory_pool {
        set_ranking_progress(
            "candidate-fingerprints",
            "正在校验历史指纹缓存",
            0,
            candidate_anchor_count,
        );
        Some(super::cache::FingerprintCache::open(
            conn,
            source_path,
            &shared.cache_key,
            resolved_trade_date,
            &candidate_anchors,
        )?)
    } else {
        None
    };
    let mut reused_fingerprints = 0;
    let mut candidates = Vec::with_capacity(candidate_anchor_count);
    let mut missing_anchors = Vec::new();
    let mut candidate_completed = 0;
    let saved_last_anchors = if batch_pool.is_some() {
        candidate_anchors.clone()
    } else {
        Vec::new()
    };
    if use_in_memory_pool {
        set_ranking_progress(
            "candidate-fingerprints",
            "正在复用内存历史指纹池",
            0,
            candidate_anchor_count,
        );
        let pool = batch_pool.as_mut().unwrap();
        for anchor in candidate_anchors {
            let key = BatchCandidatePool::key_of(&anchor);
            if let Some(mut cached) = pool.samples.remove(&key) {
                cached.anchor.id = anchor.id;
                candidates.push(cached);
                reused_fingerprints += 1;
                candidate_completed += 1;
            } else {
                missing_anchors.push(anchor);
            }
        }
        pool.samples.clear();
        set_ranking_progress(
            "candidate-fingerprints",
            "正在复用内存历史指纹池",
            candidate_completed.min(candidate_anchor_count),
            candidate_anchor_count,
        );
    } else if let Some(cache) = &fingerprint_cache {
        set_ranking_progress(
            "candidate-fingerprints",
            "正在读取已缓存历史指纹",
            0,
            candidate_anchor_count,
        );
        let mut candidate_anchor_iter = candidate_anchors.into_iter();
        loop {
            lianghua_model::task::checkpoint()?;
            let mut chunk = candidate_anchor_iter
                .by_ref()
                .take(ANCHOR_CHUNK_SIZE)
                .collect::<Vec<_>>();
            if chunk.is_empty() {
                break;
            }
            let reused = cache.load(&mut chunk, resolved_trade_date)?;
            reused_fingerprints += reused.len();
            candidate_completed += reused.len();
            candidates.extend(reused);
            missing_anchors.extend(chunk);
            set_ranking_progress(
                "candidate-fingerprints",
                "正在读取已缓存历史指纹",
                candidate_completed.min(candidate_anchor_count),
                candidate_anchor_count,
            );
        }
    } else {
        missing_anchors = candidate_anchors;
    }

    let built_missing = !missing_anchors.is_empty();
    if built_missing {
        missing_anchors.sort_unstable_by(|a, b| {
            a.ts_code
                .cmp(&b.ts_code)
                .then_with(|| a.start_trade_date.cmp(&b.start_trade_date))
                .then_with(|| a.end_trade_date.cmp(&b.end_trade_date))
        });
        set_ranking_progress(
            "candidate-fingerprints",
            "正在计算历史样本指纹",
            candidate_completed.min(candidate_anchor_count),
            candidate_anchor_count,
        );
        let stock_batch_size = lianghua_model::resource::ResourcePlan::detect()
            .batch(2 << 20, 256)
            .clamp(32, 256);
        let mut stocks_since_reset = 0usize;
        let mut iter = missing_anchors.into_iter().peekable();
        while iter.peek().is_some() {
            lianghua_model::task::checkpoint()?;
            let mut batch = Vec::new();
            let mut stocks_in_batch = 0usize;
            while let Some(next) = iter.peek() {
                if stocks_in_batch >= stock_batch_size
                    && batch
                        .last()
                        .is_some_and(|prev: &Anchor| prev.ts_code != next.ts_code)
                {
                    break;
                }
                let anchor = iter.next().unwrap();
                if batch
                    .last()
                    .is_none_or(|prev: &Anchor| prev.ts_code != anchor.ts_code)
                {
                    stocks_in_batch += 1;
                }
                batch.push(anchor);
            }
            let batch_len = batch.len();
            let batch_samples = build_ranking_samples_for_stock_batch(
                conn,
                batch,
                schema,
                indicator_groups,
                benchmark_rows,
                Some(board_mv_benchmarks),
                pool_segments,
                outcome_trade_days,
                resolved_trade_date,
                true,
                None,
                Some((
                    "candidate-fingerprints",
                    candidate_completed,
                    candidate_anchor_count,
                )),
            )?;
            if let Some(cache) = &mut fingerprint_cache {
                cache.store(&batch_samples)?;
            } else if use_in_memory_pool && let Some(pool) = batch_pool.as_mut() {
                for sample in &batch_samples {
                    pool.newly_built_keys
                        .insert(BatchCandidatePool::key_of(&sample.anchor));
                }
            }
            candidates.extend(batch_samples);
            candidate_completed += batch_len;
            stocks_since_reset += stocks_in_batch;
            if stocks_since_reset >= 256 && iter.peek().is_some() {
                if let Some(cache) = &mut fingerprint_cache {
                    cache.release_connection()?;
                }
                *conn = open_ranking_conn(source_path)?;
                stocks_since_reset = 0;
            }
            set_ranking_progress(
                "candidate-fingerprints",
                "正在计算历史样本指纹",
                candidate_completed.min(candidate_anchor_count),
                candidate_anchor_count,
            );
        }
    }
    if let Some(cache) = &mut fingerprint_cache {
        cache.release_connection()?;
    }
    if built_missing {
        *conn = open_ranking_conn(source_path)?;
    }
    candidates.sort_unstable_by_key(|sample| sample.anchor.id);
    log::info!(
        "相似榜历史指纹({resolved_trade_date}): reused={}, built={}",
        reused_fingerprints,
        candidates.len() - reused_fingerprints
    );
    let evaluated_anchor_count = candidates.len();
    timings.push(StrategyTriggerRankingTiming {
        label: format!("历史样本与指纹（复用 {reused_fingerprints}）"),
        elapsed_ms: elapsed_ms(phase),
    });

    let phase = Instant::now();
    let mut target_anchors = (|conn: &Connection,
                               target_date: &str,
                               start_date: &str|
     -> Result<Vec<Anchor>, String> {
        let mut stmt = conn
        .prepare(
            "SELECT DISTINCT ts_code FROM trigger_market_db.stock_data WHERE trade_date = ? AND adj_type = 'qfq' ORDER BY ts_code",
        )
        .map_err(|e| format!("预编译当日股票池失败: {e}"))?;
        let rows = stmt
            .query_map(params![target_date], |row| row.get::<_, String>(0))
            .map_err(|e| format!("查询当日股票池失败: {e}"))?;
        rows.enumerate()
            .map(|(id, row)| {
                row.map(|ts_code| Anchor {
                    id,
                    ts_code,
                    start_trade_date: start_date.to_string(),
                    end_trade_date: target_date.to_string(),
                })
                .map_err(|e| format!("读取当日股票池失败: {e}"))
            })
            .collect()
    })(conn, resolved_trade_date, &target_start_date)?;
    if let Some(codes) = sample_codes {
        target_anchors.retain(|anchor| codes.contains(&anchor.ts_code));
    }
    let target_anchor_count = target_anchors.len();
    set_ranking_progress(
        "target-fingerprints",
        "正在计算当日股票指纹",
        0,
        target_anchor_count,
    );
    let uniform_target_range = sample_codes
        .is_none()
        .then_some((target_start_date.as_str(), resolved_trade_date));
    let targets = build_ranking_samples_for_stock_batch(
        conn,
        target_anchors,
        schema,
        indicator_groups,
        benchmark_rows,
        None,
        pool_segments,
        outcome_trade_days,
        resolved_trade_date,
        false,
        uniform_target_range,
        Some(("target-fingerprints", 0, target_anchor_count)),
    )?;
    set_ranking_progress(
        "target-fingerprints",
        "正在计算当日股票指纹",
        target_anchor_count,
        target_anchor_count,
    );
    timings.push(StrategyTriggerRankingTiming {
        label: "当日全市场指纹".to_string(),
        elapsed_ms: elapsed_ms(phase),
    });

    let phase = Instant::now();
    let ranking_completed = AtomicUsize::new(0);
    let prune_counters = RankingPruneCounters::default();
    log::info!(
        "相似榜精排开始({resolved_trade_date}): stocks={}, candidates={}, window_days={}, indicator_columns={}",
        targets.len(),
        candidates.len(),
        window_trade_days,
        schema.indicator_columns.len(),
    );
    let packed_matrices = PackedCandidateMatrices {
        price_volume: PackedChannelMatrix::build(candidates.len(), |i| {
            &candidates[i].fingerprint.price_volume
        }),
        indicators: PackedChannelMatrix::build(candidates.len(), |i| {
            &candidates[i].fingerprint.indicators
        }),
    };
    let fused_candidates = FusedCandidateMatrix::build(
        &packed_matrices.price_volume,
        &packed_matrices.indicators,
        candidates.len(),
    );
    // 单日模式下释放已被紧凑 f32 矩阵接管的 f64 候选向量，避免移动端精排期双份常驻内存；
    // 多日批量模式下保留 f64 向量以便跨日增量复用候选池并最终回写缓存。
    if batch_pool.is_none() {
        for (i, candidate) in candidates.iter_mut().enumerate() {
            if !packed_matrices.price_volume.uses_fallback(i) {
                candidate.fingerprint.price_volume.normalized_values = Vec::new();
            }
            if !packed_matrices.indicators.uses_fallback(i) {
                candidate.fingerprint.indicators.normalized_values = Vec::new();
            }
        }
    }

    let mut fast_targets = Vec::with_capacity(targets.len());
    let mut slow_target_indices = Vec::new();
    for (target_index, target) in targets.iter().enumerate() {
        let packed_pv = packed_matrices
            .price_volume
            .prepare_target(&target.fingerprint.price_volume);
        let packed_ind = packed_matrices
            .indicators
            .prepare_target(&target.fingerprint.indicators);
        let mut fused_vec = Vec::new();
        if let Some(state_val) =
            fused_candidates.try_pack_target(&packed_pv, &packed_ind, &mut fused_vec)
        {
            fast_targets.push(PreparedFastTarget {
                target_index,
                packed_pv,
                packed_ind,
                fused_vec,
                state_val,
            });
        } else {
            slow_target_indices.push(target_index);
        }
    }

    let target_block_size = lianghua_model::resource::ResourcePlan::detect()
        .batch(1 << 20, 64)
        .clamp(16, 64);
    let (dd8_hits, dd8_total) =
        candidates
            .iter()
            .fold((0usize, 0usize), |(hits, total), sample| {
                if let Some(outcome) = sample.outcome.as_ref() {
                    (hits + usize::from(outcome.mae_pct <= -8.0), total + 1)
                } else {
                    (hits, total)
                }
            });
    let pool_prior_dd8_rate = if dd8_total > 0 {
        dd8_hits as f64 / dd8_total as f64 * 100.0
    } else {
        0.0
    };
    let mut indexed_rows = Vec::with_capacity(targets.len());

    if !fast_targets.is_empty() {
        let fast_block_results = fast_targets
            .par_chunks(target_block_size)
            .map(|block| {
                lianghua_model::task::checkpoint()?;
                let block_started = Instant::now();
                let (rows, prune_stats) = score_fast_target_block(
                    block,
                    &targets,
                    &candidates,
                    &packed_matrices,
                    &fused_candidates,
                    all_trade_dates,
                    window_trade_days,
                    outcome_trade_days,
                    pool_prior_dd8_rate,
                    name_map,
                    industry_map,
                    concept_map,
                )?;
                for (counter, value) in [
                    (&prune_counters.price_evaluated, prune_stats.price_evaluated),
                    (&prune_counters.price_pruned, prune_stats.price_pruned),
                    (
                        &prune_counters.indicator_evaluated,
                        prune_stats.indicator_evaluated,
                    ),
                    (&prune_counters.scored, prune_stats.scored),
                ] {
                    counter.fetch_add(value, AtomicOrdering::Relaxed);
                }
                let completed = ranking_completed.fetch_add(block.len(), AtomicOrdering::Relaxed)
                    + block.len();
                if block_started.elapsed().as_secs() >= 5 {
                    log::info!(
                        "相似榜慢批次: block_len={}, elapsed_ms={}, candidate_pool={}, completed={}/{}",
                        block.len(),
                        block_started.elapsed().as_millis(),
                        candidates.len(),
                        completed,
                        targets.len(),
                    );
                }
                if let Some(last) = block.last() {
                    set_ranking_progress(
                        "ranking",
                        &format!(
                            "已完成 {} 的近邻精排",
                            targets[last.target_index].anchor.ts_code
                        ),
                        completed,
                        targets.len(),
                    );
                }
                Ok::<_, String>(rows)
            })
            .collect::<Result<Vec<_>, _>>()?;
        for block_rows in fast_block_results {
            indexed_rows.extend(block_rows);
        }
    }

    if !slow_target_indices.is_empty() {
        let slow_rows = slow_target_indices
            .par_iter()
            .map(|&target_index| {
                lianghua_model::task::checkpoint()?;
                let target = &targets[target_index];
                let target_started = Instant::now();
                let (row, prune_stats) = RANKING_TARGET_SCRATCH.with(|scratch| {
                    score_ranking_target(
                        target,
                        &candidates,
                        &packed_matrices,
                        all_trade_dates,
                        window_trade_days,
                        outcome_trade_days,
                        pool_prior_dd8_rate,
                        name_map,
                        industry_map,
                        concept_map,
                        &mut scratch.borrow_mut(),
                    )
                });
                lianghua_model::task::checkpoint()?;
                for (counter, value) in [
                    (&prune_counters.price_evaluated, prune_stats.price_evaluated),
                    (&prune_counters.price_pruned, prune_stats.price_pruned),
                    (
                        &prune_counters.indicator_evaluated,
                        prune_stats.indicator_evaluated,
                    ),
                    (&prune_counters.scored, prune_stats.scored),
                ] {
                    counter.fetch_add(value, AtomicOrdering::Relaxed);
                }
                let completed = ranking_completed.fetch_add(1, AtomicOrdering::Relaxed) + 1;
                if target_started.elapsed().as_secs() >= 5 {
                    log::info!(
                        "相似榜慢股票: stock={}, elapsed_ms={}, candidate_pool={}, completed={}/{}",
                        target.anchor.ts_code,
                        target_started.elapsed().as_millis(),
                        candidates.len(),
                        completed,
                        targets.len(),
                    );
                }
                if completed % 64 == 0 || completed == targets.len() {
                    set_ranking_progress(
                        "ranking",
                        &format!("已完成 {} 的近邻精排", target.anchor.ts_code),
                        completed,
                        targets.len(),
                    );
                }
                Ok::<_, String>((target_index, row))
            })
            .collect::<Result<Vec<_>, _>>()?;
        indexed_rows.extend(slow_rows);
    }

    indexed_rows.sort_unstable_by_key(|(index, _)| *index);
    let mut ranking_rows = indexed_rows
        .into_iter()
        .map(|(_, row)| row)
        .collect::<Vec<_>>();
    drop(fused_candidates);
    log::info!(
        "相似榜精排剪枝统计({resolved_trade_date}): price_evaluated={}, price_pruned={}, indicator_evaluated={}, scored={}",
        prune_counters.price_evaluated.load(AtomicOrdering::Relaxed),
        prune_counters.price_pruned.load(AtomicOrdering::Relaxed),
        prune_counters
            .indicator_evaluated
            .load(AtomicOrdering::Relaxed),
        prune_counters.scored.load(AtomicOrdering::Relaxed),
    );
    assign_ranks(&mut ranking_rows);
    let ranked_count = ranking_rows.iter().filter(|row| row.rank.is_some()).count();
    timings.push(StrategyTriggerRankingTiming {
        label: "全市场近邻精排与后验聚合".to_string(),
        elapsed_ms: elapsed_ms(phase),
    });

    lianghua_model::task::checkpoint()?;
    set_ranking_progress("validate", "正在校验计算期间的数据一致性", 0, 0);
    let final_signature = load_data_signature(conn, source_path, resolved_trade_date)?;
    if final_signature != shared.initial_signature {
        return Err("计算期间行情数据库发生更新，已放弃提交旧排行榜，请重新计算".to_string());
    }
    if let Some(cache) = fingerprint_cache {
        cache.finish()?;
    }
    drop(packed_matrices);
    if let Some(pool) = batch_pool {
        pool.samples.reserve(candidates.len());
        for sample in candidates {
            let key = BatchCandidatePool::key_of(&sample.anchor);
            pool.samples.insert(key, sample);
        }
        pool.last_anchors = saved_last_anchors;
        pool.last_trade_date = Some(resolved_trade_date.to_string());
    }
    if sample_codes.is_some() {
        return Ok(DayComputeResult {
            universe_count: target_anchor_count,
            ranked_count,
            evaluated_anchor_count,
            sample_rows: ranking_rows,
        });
    }
    let before_write_elapsed = elapsed_ms(started);
    let phase = Instant::now();
    lianghua_model::task::checkpoint()?;
    set_ranking_progress("write", "正在写入走势相似排行榜", 0, 0);
    (|source_path: &str,
      trade_date: &str,
      config_key: &str,
      signature: &str,
      scope_signature: &str,
      historical_cutoff_date: &str,
      rows: &[StrategyTriggerRankingRow],
      universe_count: usize,
      candidate_universe_count: usize,
      candidate_anchor_count: usize,
      evaluated_anchor_count: usize,
      total_elapsed_ms: u64,
      timings: &[StrategyTriggerRankingTiming]|
     -> Result<(), String> {
        let (
            window_trade_days,
            pool_segments,
            outcome_trade_days,
            sample_gap_trade_days,
            benchmark_index_code,
        ) = parse_config_key(config_key)
            .ok_or_else(|| format!("无法解析走势相似排行配置: {config_key}"))?;
        let result_path = similarity_db_path(source_path);
        let mut conn = Connection::open(&result_path)
            .map_err(|e| format!("打开结果库写入相似排行榜失败: {e}"))?;
        ensure_ranking_tables(&conn)?;
        let tx = conn
            .transaction()
            .map_err(|e| format!("创建相似排行榜事务失败: {e}"))?;
        let previous_active = load_active_config_record(&tx)?;
        if let Some(previous) = previous_active.as_ref() {
            let semantics_changed = previous.config_key != config_key
                || (previous
                    .scope_signature
                    .starts_with(SEMANTIC_DEFINITION_SIGNATURE_PREFIX)
                    && previous.scope_signature != scope_signature);
            if semantics_changed {
                tx.execute(
                    "DELETE FROM strategy_trigger_similarity_rank WHERE config_key=?",
                    params![previous.config_key],
                )
                .map_err(|e| format!("策略或指标变化后清理相似排行失败: {e}"))?;
                tx.execute(
                    "DELETE FROM strategy_trigger_similarity_rank_meta WHERE config_key=?",
                    params![previous.config_key],
                )
                .map_err(|e| format!("策略或指标变化后清理相似排行元数据失败: {e}"))?;
                tx.execute("DELETE FROM strategy_trigger_similarity_summary", [])
                    .map_err(|e| format!("相似榜口径变化后清理历史汇总失败: {e}"))?;
            }
        }
        tx.execute(
            "DELETE FROM strategy_trigger_similarity_rank WHERE config_key<>?",
            params![config_key],
        )
        .map_err(|e| format!("清理非生效相似排行配置失败: {e}"))?;
        tx.execute(
            "DELETE FROM strategy_trigger_similarity_rank_meta WHERE config_key<>?",
            params![config_key],
        )
        .map_err(|e| format!("清理非生效相似排行配置元数据失败: {e}"))?;
        tx.execute(
            "DELETE FROM strategy_trigger_similarity_rank WHERE trade_date=? AND config_key=?",
            params![trade_date, config_key],
        )
        .map_err(|e| format!("清理旧相似排行失败: {e}"))?;
        tx.execute(
            "DELETE FROM strategy_trigger_similarity_rank_meta WHERE trade_date=? AND config_key=?",
            params![trade_date, config_key],
        )
        .map_err(|e| format!("清理旧相似排行元数据失败: {e}"))?;
        tx.execute(
            "DELETE FROM strategy_trigger_similarity_summary WHERE trade_date=?",
            params![trade_date],
        )
        .map_err(|e| format!("清理旧相似排行汇总失败: {e}"))?;
        {
            let mut appender = tx
                .appender("strategy_trigger_similarity_rank")
                .map_err(|e| format!("创建相似排行写入器失败: {e}"))?;
            for row in rows {
                let pos = row.top_matches.iter().find(|m| m.template_class > 0);
                let neg = row.top_matches.iter().find(|m| m.template_class < 0);
                appender
                    .append_row(params![
                        trade_date,
                        config_key,
                        row.rank.map(|value| value as i64),
                        row.defense_rank.map(|value| value as i64),
                        row.ts_code,
                        row.name,
                        row.industry,
                        row.concept,
                        row.original_score,
                        row.original_rank,
                        row.ranking_score,
                        row.defense_score,
                        row.prediction_signal,
                        row.defense_signal,
                        row.confidence,
                        row.sample_count as i64,
                        row.effective_sample_count,
                        row.expected_return_pct,
                        row.expected_excess_return_pct,
                        row.expected_board_mv_excess_pct,
                        row.shrunk_excess_return_pct,
                        row.excess_positive_rate,
                        row.expected_mfe_pct,
                        row.expected_peak_close_pct,
                        row.expected_mae_pct,
                        row.expected_dd8_rate,
                        row.expected_s15_rate,
                        row.average_similarity,
                        row.best_similarity,
                        row.trigger_count as i64,
                        row.diagnostics.status,
                        row.diagnostics.background_similarity_p90,
                        row.diagnostics.similarity_lift,
                        row.diagnostics.excess_return_std_pct,
                        row.diagnostics.outcome_period_count as i64,
                        pos.map(|m| m.ts_code.as_str()),
                        pos.and_then(|m| m.name.as_deref()),
                        pos.map(|m| m.candidate_end_trade_date.as_str()),
                        pos.map(|m| m.outcome_start_trade_date.as_str()),
                        pos.map(|m| m.outcome_end_trade_date.as_str()),
                        pos.map(|m| m.similarity_score),
                        pos.and_then(|m| m.forward_excess_return_pct),
                        neg.map(|m| m.ts_code.as_str()),
                        neg.and_then(|m| m.name.as_deref()),
                        neg.map(|m| m.candidate_end_trade_date.as_str()),
                        neg.map(|m| m.outcome_start_trade_date.as_str()),
                        neg.map(|m| m.outcome_end_trade_date.as_str()),
                        neg.map(|m| m.similarity_score),
                        neg.and_then(|m| m.forward_excess_return_pct),
                    ])
                    .map_err(|e| format!("写入相似排行失败 {}: {e}", row.ts_code))?;
            }
            // Flush before deriving the summary in the same transaction.
            appender
                .flush()
                .map_err(|e| format!("刷新相似排行失败: {e}"))?;
        }
        tx.execute(
            "INSERT INTO strategy_trigger_similarity_summary (trade_date, ts_code, rank, defense_rank)
             SELECT trade_date, ts_code, rank, defense_rank FROM strategy_trigger_similarity_rank
             WHERE trade_date=? AND config_key=?",
            params![trade_date, config_key],
        )
        .map_err(|e| format!("写入相似排行汇总失败: {e}"))?;
        let timings_json =
            serde_json::to_string(timings).map_err(|e| format!("序列化相似排行计时失败: {e}"))?;
        tx.execute(
        "INSERT INTO strategy_trigger_similarity_rank_meta VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        params![
            trade_date,
            config_key,
            signature,
            now_epoch_seconds(),
            historical_cutoff_date,
            universe_count as i64,
            rows.iter().filter(|row| row.rank.is_some()).count() as i64,
            candidate_universe_count as i64,
            candidate_anchor_count as i64,
            evaluated_anchor_count as i64,
            total_elapsed_ms as i64,
            timings_json,
        ],
    )
    .map_err(|e| format!("写入相似排行元数据失败: {e}"))?;
        tx.execute(
            "DELETE FROM strategy_trigger_similarity_active_config WHERE id=1",
            [],
        )
        .map_err(|e| format!("清理旧相似排行生效配置失败: {e}"))?;
        tx.execute(
            r#"
        INSERT INTO strategy_trigger_similarity_active_config (
            id, config_key, algorithm_version, window_trade_days, pool_segments,
            outcome_trade_days, sample_gap_trade_days, benchmark_index_code, scope_trade_date,
            scope_signature, updated_at_epoch_seconds
        ) VALUES (1, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        "#,
            params![
                config_key,
                ALGORITHM_VERSION,
                window_trade_days as i64,
                pool_segments as i64,
                outcome_trade_days as i64,
                sample_gap_trade_days as i64,
                benchmark_index_code,
                trade_date,
                scope_signature,
                now_epoch_seconds()
            ],
        )
        .map_err(|e| format!("写入相似排行生效配置失败: {e}"))?;
        lianghua_model::task::checkpoint()?;
        tx.commit().map_err(|e| format!("提交相似排行榜失败: {e}"))
    })(
        source_path,
        resolved_trade_date,
        &shared.config_key,
        &shared.initial_signature,
        &shared.scope_signature,
        &historical_cutoff_date,
        &ranking_rows,
        target_anchor_count,
        candidate_universe_count,
        candidate_anchor_count,
        evaluated_anchor_count,
        before_write_elapsed,
        &timings,
    )?;
    let _ = elapsed_ms(phase);
    Ok(DayComputeResult {
        universe_count: target_anchor_count,
        ranked_count,
        evaluated_anchor_count,
        sample_rows: Vec::new(),
    })
}

struct PackedCandidateMatrices {
    price_volume: PackedChannelMatrix,
    indicators: PackedChannelMatrix,
}

struct PreparedFastTarget {
    target_index: usize,
    packed_pv: crate::trigger_similarity::channel::PackedTargetChannel,
    packed_ind: crate::trigger_similarity::channel::PackedTargetChannel,
    fused_vec: Vec<f32>,
    state_val: [f32; 2],
}

fn compute_background_p90(
    target: &RankingSample,
    candidates: &[RankingSample],
    packed: &PackedCandidateMatrices,
    packed_price_target: &crate::trigger_similarity::channel::PackedTargetChannel,
    packed_indicator_target: &crate::trigger_similarity::channel::PackedTargetChannel,
) -> Option<f64> {
    // v22 纯客观双通道（PV_clean 50% + IND_clean 50%）：原位从全候选池抽取至多 128 个背景样本。
    let mut bg_heap = std::collections::BinaryHeap::<(u64, usize)>::with_capacity(129);
    for (index, candidate) in candidates.iter().enumerate() {
        if candidate.anchor.ts_code == target.anchor.ts_code {
            continue;
        }
        let key = (index as u64).wrapping_mul(0x9e3779b97f4a7c15);
        if bg_heap.len() < 128 {
            bg_heap.push((key, index));
        } else if let Some(&(max_key, _)) = bg_heap.peek()
            && key < max_key
        {
            bg_heap.pop();
            bg_heap.push((key, index));
        }
    }
    let mut background = bg_heap
        .into_iter()
        .map(|(_, index)| {
            let candidate = &candidates[index];
            final_similarity(
                packed.price_volume.similarity(
                    packed_price_target,
                    &target.fingerprint.price_volume,
                    index,
                    &candidate.fingerprint.price_volume,
                ),
                packed.indicators.similarity(
                    packed_indicator_target,
                    &target.fingerprint.indicators,
                    index,
                    &candidate.fingerprint.indicators,
                ),
            )
        })
        .collect::<Vec<_>>();
    background.sort_unstable_by(f64::total_cmp);
    (!background.is_empty()).then(|| background[(background.len() - 1) * 9 / 10])
}

#[allow(clippy::too_many_arguments)]
fn finalize_ranking_row(
    target: &RankingSample,
    candidates: &[RankingSample],
    mut scored_candidates: Vec<ScoredCandidate>,
    background_p90: Option<f64>,
    all_trade_dates: &[String],
    window_trade_days: usize,
    outcome_trade_days: usize,
    pool_prior_dd8_rate: f64,
    name_map: &HashMap<String, String>,
    industry_map: &HashMap<String, String>,
    concept_map: &HashMap<String, String>,
) -> StrategyTriggerRankingRow {
    scored_candidates.sort_by(|left, right| right.cmp(left));
    let rating_candidates = crate::trigger_similarity::sample::select_rating_indices(
        scored_candidates
            .iter()
            .enumerate()
            .filter_map(|(index, scored)| {
                let candidate = &candidates[scored.candidate_index];
                let outcome = candidate.outcome.as_ref()?;
                outcome.excess_return_pct?;
                Some(crate::trigger_similarity::sample::RatingWindow {
                    index,
                    ts_code: &candidate.anchor.ts_code,
                    anchor_end: &candidate.anchor.end_trade_date,
                    outcome_start: &outcome.start_trade_date,
                    outcome_end: &outcome.end_trade_date,
                })
            }),
        all_trade_dates,
        window_trade_days,
        outcome_trade_days,
    )
    .into_iter()
    .map(|index| scored_candidates[index])
    .collect::<Vec<_>>();
    let matched = super::samples::summarize_ranking_matches(
        &rating_candidates,
        candidates,
        background_p90,
        pool_prior_dd8_rate,
    );
    let mut top_matches = Vec::with_capacity(2);
    for want_positive in [true, false] {
        if let Some(matched_item) = rating_candidates.iter().find_map(|scored| {
            let candidate = &candidates[scored.candidate_index];
            let matches_sign = if want_positive {
                candidate.template_class > 0
            } else {
                candidate.template_class < 0
            };
            if !matches_sign {
                return None;
            }
            let outcome = candidate.outcome.as_ref()?;
            Some(StrategyTriggerRankingMatch {
                ts_code: candidate.anchor.ts_code.clone(),
                name: name_map.get(&candidate.anchor.ts_code).cloned(),
                candidate_start_trade_date: candidate.anchor.start_trade_date.clone(),
                candidate_end_trade_date: candidate.anchor.end_trade_date.clone(),
                outcome_start_trade_date: outcome.start_trade_date.clone(),
                outcome_end_trade_date: outcome.end_trade_date.clone(),
                template_class: candidate.template_class,
                similarity_score: scored.score,
                forward_excess_return_pct: outcome.excess_return_pct,
                mfe_pct: outcome.mfe_pct,
                peak_close_return_pct: Some(outcome.peak_close_return_pct),
                mae_pct: outcome.mae_pct,
            })
        }) {
            top_matches.push(matched_item);
        }
    }
    StrategyTriggerRankingRow {
        rank: None,
        defense_rank: None,
        ts_code: target.anchor.ts_code.clone(),
        name: name_map.get(&target.anchor.ts_code).cloned(),
        industry: industry_map.get(&target.anchor.ts_code).cloned(),
        concept: concept_map.get(&target.anchor.ts_code).cloned(),
        core_concept: None,
        board: None,
        total_mv_yi: None,
        original_score: target.total_score,
        original_rank: target.original_rank,
        recent_triggers_3d: Vec::new(),
        ranking_score: None,
        defense_score: None,
        prediction_signal: matched.prediction_signal,
        defense_signal: matched.defense_signal,
        confidence: matched.confidence,
        sample_count: matched.summary.sample_count,
        effective_sample_count: matched.summary.effective_sample_count,
        expected_return_pct: matched.summary.weighted_return_pct,
        expected_excess_return_pct: matched.summary.weighted_excess_return_pct,
        expected_board_mv_excess_pct: matched.expected_board_mv_excess_pct,
        shrunk_excess_return_pct: matched.summary.shrunk_excess_return_pct,
        excess_positive_rate: matched.summary.weighted_excess_positive_rate,
        expected_mfe_pct: matched.summary.weighted_mfe_pct,
        expected_peak_close_pct: matched.summary.weighted_peak_close_pct,
        expected_mae_pct: matched.summary.weighted_mae_pct,
        expected_dd8_rate: matched.summary.weighted_dd8_rate,
        expected_s15_rate: matched.summary.weighted_s15_rate,
        average_similarity: matched.average_similarity,
        best_similarity: rating_candidates.first().map(|row| row.score),
        trigger_count: 0,
        top_matches,
        diagnostics: matched.diagnostics,
    }
}

#[allow(clippy::too_many_arguments)]
fn score_fast_target_block(
    block: &[PreparedFastTarget],
    targets: &[RankingSample],
    candidates: &[RankingSample],
    packed: &PackedCandidateMatrices,
    fused: &FusedCandidateMatrix,
    all_trade_dates: &[String],
    window_trade_days: usize,
    outcome_trade_days: usize,
    pool_prior_dd8_rate: f64,
    name_map: &HashMap<String, String>,
    industry_map: &HashMap<String, String>,
    concept_map: &HashMap<String, String>,
) -> Result<(Vec<(usize, StrategyTriggerRankingRow)>, RankingPruneStats), String> {
    const CANDIDATE_LIMIT: usize = 256;
    const K_TILE: usize = 4096;

    let b_len = block.len();
    let stride = fused.fused_stride();
    let mut target_matrix = Vec::with_capacity(b_len * stride);
    for item in block {
        target_matrix.extend_from_slice(&item.fused_vec);
    }

    let mut heaps: Vec<std::collections::BinaryHeap<std::cmp::Reverse<ScoredCandidate>>> = (0
        ..b_len)
        .map(|_| std::collections::BinaryHeap::with_capacity(CANDIDATE_LIMIT + 1))
        .collect();
    let fast_indices = fused.fast_orig_indices();
    let fast_len = fast_indices.len();
    let has_state = fused.has_state();
    let state_vals = fused.state_vals();
    let base_const = fused.base_const();
    let state_weight = fused.state_weight();
    let max_state_contrib = if has_state { state_weight * 100.0 } else { 0.0 };

    let mut out_dots = vec![0.0f32; b_len * K_TILE.min(fast_len.max(1))];
    let mut prune_stats = RankingPruneStats::default();

    for tile_start in (0..fast_len).step_by(K_TILE) {
        lianghua_model::task::checkpoint()?;
        let tile_len = (fast_len - tile_start).min(K_TILE);
        fused.sgemm_tile(&target_matrix, b_len, tile_start, tile_len, &mut out_dots);
        let tile_orig = &fast_indices[tile_start..tile_start + tile_len];
        let tile_states = if has_state {
            &state_vals[tile_start..tile_start + tile_len]
        } else {
            &[]
        };

        for (b, item) in block.iter().enumerate() {
            let target_code = targets[item.target_index].anchor.ts_code.as_str();
            let t_st = item.state_val;
            let row_dots = &out_dots[b * tile_len..(b + 1) * tile_len];
            let heap = &mut heaps[b];
            let mut cutoff = if heap.len() >= CANDIDATE_LIMIT {
                heap.peek().map_or(f64::NEG_INFINITY, |r| r.0.score)
            } else {
                f64::NEG_INFINITY
            };

            for j in 0..tile_len {
                let base = base_const + row_dots[j] as f64;
                if base + max_state_contrib < cutoff {
                    continue;
                }
                let orig_idx = tile_orig[j];
                if candidates[orig_idx].anchor.ts_code == target_code {
                    continue;
                }
                let score = if has_state {
                    let c_st = tile_states[j];
                    let dist = ((t_st[0] - c_st[0]) as f64).hypot((t_st[1] - c_st[1]) as f64);
                    (base + state_weight * (100.0 / (1.0 + dist))).clamp(0.0, 100.0)
                } else {
                    base.clamp(0.0, 100.0)
                };
                if score < cutoff {
                    continue;
                }
                push_top_candidate(
                    heap,
                    ScoredCandidate {
                        score,
                        candidate_index: orig_idx,
                    },
                    CANDIDATE_LIMIT,
                );
                if heap.len() >= CANDIDATE_LIMIT {
                    cutoff = heap.peek().map_or(f64::NEG_INFINITY, |r| r.0.score);
                }
            }
        }
    }
    prune_stats.price_evaluated += b_len * fast_len;
    prune_stats.indicator_evaluated += b_len * fast_len;
    prune_stats.scored += b_len * fast_len;

    // 补充极少数缺失通道/回退候选的精确评估
    let slow_indices = fused.slow_orig_indices();
    if !slow_indices.is_empty() {
        for (b, item) in block.iter().enumerate() {
            let target = &targets[item.target_index];
            let heap = &mut heaps[b];
            for &candidate_index in slow_indices {
                let candidate = &candidates[candidate_index];
                if candidate.anchor.ts_code == target.anchor.ts_code {
                    continue;
                }
                let pv_sim = candidate
                    .fingerprint
                    .price_volume
                    .has_vectors
                    .then(|| {
                        prune_stats.price_evaluated += 1;
                        packed.price_volume.similarity(
                            &item.packed_pv,
                            &target.fingerprint.price_volume,
                            candidate_index,
                            &candidate.fingerprint.price_volume,
                        )
                    })
                    .flatten();
                let ind_sim = candidate
                    .fingerprint
                    .indicators
                    .has_vectors
                    .then(|| {
                        prune_stats.indicator_evaluated += 1;
                        packed.indicators.similarity(
                            &item.packed_ind,
                            &target.fingerprint.indicators,
                            candidate_index,
                            &candidate.fingerprint.indicators,
                        )
                    })
                    .flatten();
                if pv_sim.is_none() && ind_sim.is_none() {
                    continue;
                }
                prune_stats.scored += 1;
                push_top_candidate(
                    heap,
                    ScoredCandidate {
                        score: final_similarity(pv_sim, ind_sim),
                        candidate_index,
                    },
                    CANDIDATE_LIMIT,
                );
            }
        }
    }

    let mut rows = Vec::with_capacity(b_len);
    for (item, heap) in block.iter().zip(heaps) {
        let target = &targets[item.target_index];
        let background_p90 = compute_background_p90(
            target,
            candidates,
            packed,
            &item.packed_pv,
            &item.packed_ind,
        );
        let scored_candidates = heap.into_iter().map(|entry| entry.0).collect::<Vec<_>>();
        let row = finalize_ranking_row(
            target,
            candidates,
            scored_candidates,
            background_p90,
            all_trade_dates,
            window_trade_days,
            outcome_trade_days,
            pool_prior_dd8_rate,
            name_map,
            industry_map,
            concept_map,
        );
        rows.push((item.target_index, row));
    }
    Ok((rows, prune_stats))
}

#[allow(clippy::too_many_arguments)]
fn score_ranking_target(
    target: &RankingSample,
    candidates: &[RankingSample],
    packed: &PackedCandidateMatrices,
    all_trade_dates: &[String],
    window_trade_days: usize,
    outcome_trade_days: usize,
    pool_prior_dd8_rate: f64,
    name_map: &HashMap<String, String>,
    industry_map: &HashMap<String, String>,
    concept_map: &HashMap<String, String>,
    scratch: &mut RankingTargetScratch,
) -> (StrategyTriggerRankingRow, RankingPruneStats) {
    let candidate_limit = 256;
    scratch.prepare(candidate_limit);

    let packed_price_target = packed
        .price_volume
        .prepare_target(&target.fingerprint.price_volume);
    let packed_indicator_target = packed
        .indicators
        .prepare_target(&target.fingerprint.indicators);

    let background_p90 = compute_background_p90(
        target,
        candidates,
        packed,
        &packed_price_target,
        &packed_indicator_target,
    );

    let target_has_price = target.fingerprint.price_volume.has_vectors;
    let target_has_indicator = target.fingerprint.indicators.has_vectors;

    for (candidate_index, candidate) in candidates.iter().enumerate() {
        if candidate_index % 256 == 0 && lianghua_model::task::checkpoint().is_err() {
            break;
        }
        if candidate.anchor.ts_code == target.anchor.ts_code {
            continue;
        }
        let price_available = target_has_price && candidate.fingerprint.price_volume.has_vectors;
        let indicator_available =
            target_has_indicator && candidate.fingerprint.indicators.has_vectors;
        let total_weight = if price_available {
            PRICE_VOLUME_SIMILARITY_WEIGHT
        } else {
            0.0
        } + if indicator_available {
            INDICATOR_SIMILARITY_WEIGHT
        } else {
            0.0
        };
        if total_weight <= EPS {
            continue;
        }
        let cutoff = (scratch.heap.len() >= candidate_limit).then(|| {
            scratch
                .heap
                .peek()
                .map_or(f64::NEG_INFINITY, |row| row.0.score)
        });

        let mut channel_weighted_score = 0.0;
        let mut remaining_weight = total_weight;

        let price_volume_similarity = price_available
            .then(|| {
                scratch.prune_stats.price_evaluated += 1;
                packed.price_volume.similarity(
                    &packed_price_target,
                    &target.fingerprint.price_volume,
                    candidate_index,
                    &candidate.fingerprint.price_volume,
                )
            })
            .flatten();
        if let Some(score) = price_volume_similarity {
            channel_weighted_score += score * PRICE_VOLUME_SIMILARITY_WEIGHT;
            remaining_weight -= PRICE_VOLUME_SIMILARITY_WEIGHT;
        }
        if can_prune_exact_candidate(
            (channel_weighted_score + remaining_weight * 100.0) / total_weight,
            cutoff,
        ) {
            scratch.prune_stats.price_pruned += 1;
            continue;
        }

        let indicator_similarity = indicator_available
            .then(|| {
                scratch.prune_stats.indicator_evaluated += 1;
                packed.indicators.similarity(
                    &packed_indicator_target,
                    &target.fingerprint.indicators,
                    candidate_index,
                    &candidate.fingerprint.indicators,
                )
            })
            .flatten();
        let scored = ScoredCandidate {
            score: final_similarity(price_volume_similarity, indicator_similarity),
            candidate_index,
        };
        scratch.prune_stats.scored += 1;
        push_top_candidate(&mut scratch.heap, scored, candidate_limit);
    }

    let scored_candidates = scratch.heap.drain().map(|item| item.0).collect::<Vec<_>>();
    let row = finalize_ranking_row(
        target,
        candidates,
        scored_candidates,
        background_p90,
        all_trade_dates,
        window_trade_days,
        outcome_trade_days,
        pool_prior_dd8_rate,
        name_map,
        industry_map,
        concept_map,
    );
    (row, scratch.prune_stats)
}

#[cfg(test)]
mod tests {
    use crate::trigger_similarity::ranking::page::get_strategy_trigger_similarity_ranking_page;
    use crate::trigger_similarity::ranking::run::run_strategy_trigger_similarity_ranking;
    use crate::trigger_similarity::ranking::store::get_strategy_trigger_similarity_active_config;
    use duckdb::Connection;
    use duckdb::params;
    use std::fs;
    use std::time::SystemTime;
    use std::time::UNIX_EPOCH;

    #[test]
    #[ignore = "requires LIANGHUA_BENCH_DATA_DIR and writes the real ranking tables"]
    fn benchmark_real_full_ranking() {
        let source_path = std::env::var("LIANGHUA_BENCH_DATA_DIR")
            .expect("set LIANGHUA_BENCH_DATA_DIR to a real source directory");
        let started = std::time::Instant::now();
        let page = run_strategy_trigger_similarity_ranking(
            source_path,
            None,
            Some(20),
            Some(5),
            Some(5),
            Some("000001.SH".to_string()),
            Some(100),
            None,
            None,
            None,
            None,
            None,
        )
        .expect("compute real full-market ranking");
        eprintln!(
            "real full ranking: elapsed={:?}, universe={}, ranked={}, candidates={}/{}, timings={:?}",
            started.elapsed(),
            page.universe_count,
            page.ranked_count,
            page.evaluated_anchor_count,
            page.candidate_anchor_count,
            page.timings
        );
        assert!(page.is_fresh);
    }

    #[test]
    fn ranking_round_trip_writes_and_revalidates_data_signature() {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let source_dir = std::env::temp_dir().join(format!(
            "lianghua-strategy-sim-rank-{}-{nonce}",
            std::process::id()
        ));
        fs::create_dir_all(&source_dir).expect("create test source directory");
        fs::write(source_dir.join("score_rule.toml"), "version = 1\n")
            .expect("write strategy definition");
        fs::write(source_dir.join("ind.toml"), "[[indicator]]\nname = 'J'\n")
            .expect("write indicator definition");
        fs::write(source_dir.join("stock_list.csv"), "ts_code,symbol,name,area,industry,list_date\nTARGET.SZ,1,target,,,20240101\nC0.SZ,2,c0,,,20240101\nC1.SZ,3,c1,,,20240101\nC2.SZ,4,c2,,,20240101\nC3.SZ,5,c3,,,20240101\nC4.SZ,6,c4,,,20240101\nC5.SZ,7,c5,,,20240101\n").expect("write listing dates");
        let market_path = source_dir.join("stock_data.db");
        let result_path = source_dir.join("scoring_result.db");
        let market = Connection::open(&market_path).expect("open market db");
        market
            .execute_batch(
                r#"
                CREATE TABLE stock_data (
                    ts_code VARCHAR, trade_date VARCHAR, adj_type VARCHAR,
                    open DOUBLE, high DOUBLE, low DOUBLE, close DOUBLE,
                    pct_chg DOUBLE, vol DOUBLE, amount DOUBLE, tor DOUBLE, net_mf_v DOUBLE
                );
                "#,
            )
            .expect("create market table");
        let stocks = [
            "TARGET.SZ",
            "C0.SZ",
            "C1.SZ",
            "C2.SZ",
            "C3.SZ",
            "C4.SZ",
            "C5.SZ",
        ];
        {
            let mut insert = market
                .prepare("INSERT INTO stock_data VALUES (?, ?, 'qfq', ?, ?, ?, ?, ?, ?, ?, ?, ?)")
                .expect("prepare market rows");
            for (stock_index, stock) in stocks.iter().enumerate() {
                for day in 1..=10 {
                    let base = 10.0 + stock_index as f64 + day as f64 * 0.1;
                    insert
                        .execute(params![
                            stock,
                            format!("202401{day:02}"),
                            base,
                            base * 1.03,
                            base * 0.98,
                            base * 1.01,
                            day as f64 * 0.1,
                            1_000.0 + day as f64,
                            10_000.0 + day as f64,
                            2.0,
                            10.0,
                        ])
                        .expect("insert market row");
                }
            }
            let mut insert_index = market
                .prepare("INSERT INTO stock_data VALUES ('000001.SH', ?, 'ind', ?, ?, ?, ?, ?, 0, 0, 0, 0)")
                .expect("prepare benchmark rows");
            for day in 1..=10 {
                let base = 3_000.0 + day as f64;
                insert_index
                    .execute(params![
                        format!("202401{day:02}"),
                        base,
                        base,
                        base,
                        base,
                        0.1
                    ])
                    .expect("insert benchmark row");
            }
        }
        drop(market);

        let result = Connection::open(&result_path).expect("open result db");
        result
            .execute_batch(
                r#"
                CREATE TABLE strategy_triggers (
                    ts_code VARCHAR, trade_date VARCHAR, rule_id VARCHAR, rule_name VARCHAR, streak INTEGER, fields_json VARCHAR
                );
                "#,
            )
            .expect("create result tables");
        {
            let mut insert_cal = result
                .prepare("INSERT INTO strategy_triggers VALUES (?, ?, '日历', '日历', 1, '{}')")
                .expect("prepare calendar rows");
            for day in 1..=8 {
                insert_cal
                    .execute(params!["CALENDAR.SZ", format!("202401{day:02}")])
                    .expect("insert calendar date");
            }
            for day in [9, 10] {
                for stock in &stocks {
                    insert_cal
                        .execute(params![stock, format!("202401{day:02}")])
                        .expect("insert universe row");
                }
            }
            let mut insert_rule = result
                .prepare(
                    "INSERT INTO strategy_triggers VALUES (?, ?, '启动规则', '启动规则', 1, '{}')",
                )
                .expect("prepare rule rows");
            for (index, stock) in stocks.iter().skip(1).enumerate() {
                insert_rule
                    .execute(params![stock, format!("202401{:02}", index + 2)])
                    .expect("insert historical trigger");
            }
            insert_rule
                .execute(params!["TARGET.SZ", "20240110"])
                .expect("insert target trigger");
        }
        drop(result);

        let source_path = source_dir.to_string_lossy().to_string();
        let scoring_before = fs::read(&result_path).unwrap();
        run_strategy_trigger_similarity_ranking(
            source_path.clone(),
            Some("20240109".to_string()),
            Some(3),
            Some(2),
            Some(2),
            Some("000001.SH".to_string()),
            Some(100),
            None,
            None,
            None,
            None,
            Some(0),
        )
        .expect("compute first historical ranking snapshot");
        assert_eq!(scoring_before, fs::read(&result_path).unwrap());
        assert!(source_dir.join("strategy_similarity.db").exists());

        let market = Connection::open(source_dir.join("stock_data.db"))
            .expect("reopen market db for daily qfq rebuild simulation");
        market
            .execute(
                "UPDATE stock_data SET close=close+0.01 WHERE ts_code='C0.SZ' AND trade_date='20240102' AND adj_type='qfq'",
                [],
            )
            .expect("simulate recalculated historical qfq value");
        market.execute_batch("CREATE TABLE pending_derived_rebuild(component VARCHAR PRIMARY KEY, start_date VARCHAR, end_date VARCHAR);
            INSERT INTO pending_derived_rebuild VALUES ('similarity','20240101','20240110'), ('ranking','20240101','20240109')").unwrap();
        drop(market);
        let result = Connection::open(source_dir.join("scoring_result.db"))
            .expect("reopen result db for daily scoring rebuild simulation");
        result
            .execute(
                "UPDATE strategy_triggers SET streak=streak+1 WHERE ts_code='C0.SZ' AND trade_date='20240102'",
                [],
            )
            .expect("simulate recalculated historical rule result");
        drop(result);
        let computed = run_strategy_trigger_similarity_ranking(
            source_path.clone(),
            Some("20240110".to_string()),
            None,
            None,
            None,
            None,
            Some(100),
            None,
            None,
            None,
            None,
            Some(0),
        )
        .expect("compute ranking");
        assert!(computed.is_fresh);
        assert_eq!(computed.universe_count, stocks.len());
        assert!(computed.evaluated_anchor_count > 0);
        assert!(computed.items.iter().any(|row| row.ts_code == "TARGET.SZ"));
        let repeated = run_strategy_trigger_similarity_ranking(
            source_path.clone(),
            Some("20240110".into()),
            None,
            None,
            None,
            None,
            Some(100),
            None,
            None,
            None,
            None,
            Some(0),
        )
        .expect("reuse historical fingerprints");
        assert_eq!(
            serde_json::to_value(&computed.items).unwrap(),
            serde_json::to_value(&repeated.items).unwrap()
        );
        assert!(repeated.timings.iter().any(|timing| timing.label
            == format!("历史样本与指纹（复用 {}）", computed.evaluated_anchor_count)));
        let market_before = fs::read(&market_path).unwrap();
        let result_before = fs::read(&result_path).unwrap();
        let sampled = super::recompute_strategy_trigger_similarity_samples(
            &source_path,
            "20240110",
            &super::config_key(3, 2, 2, 0, "000001.SH"),
            &["TARGET.SZ".to_string()],
        )
        .expect("recompute one target without writing");
        assert_eq!(sampled.len(), 1);
        let saved = computed
            .items
            .iter()
            .find(|row| row.ts_code == "TARGET.SZ")
            .unwrap();
        assert_eq!(sampled[0].confidence, saved.confidence);
        assert_eq!(
            sampled[0].effective_sample_count,
            saved.effective_sample_count
        );
        assert!(
            (sampled[0].prediction_signal.unwrap() - saved.prediction_signal.unwrap()).abs()
                < 1e-12
        );
        assert_eq!(sampled[0].best_similarity, saved.best_similarity);
        assert_eq!(market_before, fs::read(&market_path).unwrap());
        assert_eq!(result_before, fs::read(&result_path).unwrap());
        let result = Connection::open(source_dir.join("strategy_similarity.db"))
            .expect("reopen result db for active config assertions");
        let summary_difference: i64 = result.query_row(
            "SELECT COUNT(*) FROM (
                (SELECT trade_date, ts_code, rank, defense_rank FROM strategy_trigger_similarity_summary
                 EXCEPT ALL SELECT trade_date, ts_code, rank, defense_rank FROM strategy_trigger_similarity_rank)
                UNION ALL
                (SELECT trade_date, ts_code, rank, defense_rank FROM strategy_trigger_similarity_rank
                 EXCEPT ALL SELECT trade_date, ts_code, rank, defense_rank FROM strategy_trigger_similarity_summary)
             ) differences", [], |row| row.get(0),
        ).unwrap();
        assert_eq!(
            summary_difference, 0,
            "汇总应保留全部日期和 NULL 排名，且无重复行"
        );
        let active = get_strategy_trigger_similarity_active_config(&result)
            .expect("read active config")
            .expect("active config should exist");
        assert_eq!(active.window_trade_days, 3);
        assert_eq!(active.pool_segments, 2);
        assert_eq!(active.outcome_trade_days, 2);
        assert_eq!(active.benchmark_index_code, "000001.SH");
        assert_eq!(
            result
                .query_row(
                    "SELECT COUNT(DISTINCT trade_date) FROM strategy_trigger_similarity_rank_meta",
                    [],
                    |row| row.get::<_, i64>(0),
                )
                .expect("count retained snapshots"),
            2,
            "daily qfq and scoring rebuilds must not delete older snapshots"
        );
        assert_eq!(
            result
                .query_row(
                    "SELECT COUNT(DISTINCT trade_date) FROM strategy_trigger_similarity_summary",
                    [],
                    |row| row.get::<_, i64>(0),
                )
                .expect("count retained summary snapshots"),
            2
        );
        drop(result);

        let reread = get_strategy_trigger_similarity_ranking_page(
            source_path.clone(),
            Some("20240110".to_string()),
            Some(3),
            Some(2),
            Some(2),
            Some("000001.SH".to_string()),
            Some(100),
            None,
            None,
            None,
            None,
            None,
            Some(0),
            None,
        )
        .expect("read ranking");
        assert!(reread.is_fresh);
        assert_eq!(reread.items.len(), computed.items.len());
        let reread_def = get_strategy_trigger_similarity_ranking_page(
            source_path.clone(),
            Some("20240110".to_string()),
            Some(3),
            Some(2),
            Some(2),
            Some("000001.SH".to_string()),
            Some(100),
            None,
            None,
            None,
            None,
            None,
            Some(0),
            Some("defense".to_string()),
        )
        .expect("read defense ranking");
        assert!(reread_def.is_fresh);
        assert_eq!(reread_def.items.len(), computed.items.len());

        let searched = get_strategy_trigger_similarity_ranking_page(
            source_path.clone(),
            Some("20240110".to_string()),
            Some(3),
            Some(2),
            Some(2),
            Some("000001.SH".to_string()),
            Some(100),
            None,
            None,
            None,
            None,
            Some("TARGET.SZ".to_string()),
            Some(0),
            None,
        )
        .expect("filter ranking by stock code");
        assert_eq!(searched.items.len(), 1);
        assert_eq!(searched.items[0].ts_code, "TARGET.SZ");

        let result = Connection::open(source_dir.join("scoring_result.db"))
            .expect("reopen result db for mutation");
        result
            .execute(
                "UPDATE strategy_triggers SET streak=2 WHERE ts_code='TARGET.SZ' AND trade_date='20240110'",
                [],
            )
            .expect("mutate strategy trigger data");
        drop(result);
        let still_fresh = get_strategy_trigger_similarity_ranking_page(
            source_dir.to_string_lossy().to_string(),
            Some("20240110".to_string()),
            Some(3),
            Some(2),
            Some(2),
            Some("000001.SH".to_string()),
            Some(100),
            None,
            None,
            None,
            None,
            None,
            Some(0),
            None,
        )
        .expect("strategy trigger change must not invalidate objective similarity ranking");
        assert!(still_fresh.is_fresh);

        let market = Connection::open(source_dir.join("stock_data.db"))
            .expect("reopen market db for mutation");
        market
            .execute(
                "UPDATE stock_data SET close=close + 0.01 WHERE ts_code='TARGET.SZ' AND trade_date='20240110'",
                [],
            )
            .expect("mutate market data");
        market
            .execute_batch("CHECKPOINT")
            .expect("checkpoint market db");
        drop(market);
        let stale = get_strategy_trigger_similarity_ranking_page(
            source_dir.to_string_lossy().to_string(),
            Some("20240110".to_string()),
            Some(3),
            Some(2),
            Some(2),
            Some("000001.SH".to_string()),
            Some(100),
            None,
            None,
            None,
            None,
            None,
            Some(0),
            None,
        )
        .expect("revalidate changed ranking");
        assert!(!stale.is_fresh);
        assert!(stale.items.is_empty());

        fs::write(source_dir.join("ind.toml"), "version = 2\n")
            .expect("change indicator definition");

        run_strategy_trigger_similarity_ranking(
            source_dir.to_string_lossy().to_string(),
            Some("20240110".to_string()),
            None,
            None,
            None,
            None,
            Some(100),
            None,
            None,
            None,
            None,
            Some(0),
        )
        .expect("recompute after strategy change");
        let result = Connection::open(source_dir.join("strategy_similarity.db"))
            .expect("reopen result db after strategy change");
        assert_eq!(
            result
                .query_row(
                    "SELECT COUNT(DISTINCT trade_date) FROM strategy_trigger_similarity_rank_meta",
                    [],
                    |row| row.get::<_, i64>(0),
                )
                .expect("count snapshots after strategy change"),
            1,
            "strategy changes must clear old snapshots before writing the replacement"
        );
        assert_eq!(
            result
                .query_row(
                    "SELECT COUNT(DISTINCT trade_date) FROM strategy_trigger_similarity_summary",
                    [],
                    |row| row.get::<_, i64>(0),
                )
                .expect("count summary snapshots after strategy change"),
            1
        );
        drop(result);

        run_strategy_trigger_similarity_ranking(
            source_dir.to_string_lossy().to_string(),
            Some("20240110".to_string()),
            Some(3),
            Some(3),
            Some(2),
            Some("000001.SH".to_string()),
            Some(100),
            None,
            None,
            None,
            None,
            Some(0),
        )
        .expect("switch active pool configuration");
        let result = Connection::open(source_dir.join("strategy_similarity.db"))
            .expect("reopen result db after config switch");
        let (config_count, active_pool): (i64, i64) = result
            .query_row(
                "SELECT (SELECT COUNT(DISTINCT config_key) FROM strategy_trigger_similarity_rank_meta), pool_segments \
                 FROM strategy_trigger_similarity_active_config WHERE id=1",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .expect("read switched active config");
        assert_eq!(config_count, 1);
        assert_eq!(active_pool, 3);
        drop(result);

        let snapshot_source = run_strategy_trigger_similarity_ranking(
            source_dir.to_string_lossy().to_string(),
            Some("20240110".to_string()),
            Some(3),
            Some(3),
            Some(2),
            Some("000001.SH".to_string()),
            Some(100),
            None,
            None,
            None,
            None,
            Some(2),
        )
        .expect("compute snapshot before compacting local history");
        let result = Connection::open(source_dir.join("scoring_result.db"))
            .expect("reopen result db for compact snapshot simulation");
        result
            .execute(
                "DELETE FROM strategy_triggers WHERE trade_date < '20240110'",
                [],
            )
            .expect("keep only the synced trigger day");
        drop(result);
        let synced_snapshot = get_strategy_trigger_similarity_ranking_page(
            source_dir.to_string_lossy().to_string(),
            Some("20240110".to_string()),
            None,
            None,
            None,
            None,
            Some(100),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
        )
        .expect("read saved snapshot without full local history");
        assert!(synced_snapshot.is_fresh);
        assert!(!synced_snapshot.input_signature_verified);
        assert_eq!(synced_snapshot.items.len(), snapshot_source.items.len());

        // 相似榜单日快照与本机总榜日期不一致，也应读取保存的最新相似榜。
        let result = Connection::open(&result_path).unwrap();
        result
            .execute("UPDATE strategy_triggers SET trade_date='20240109'", [])
            .unwrap();
        drop(result);
        let latest = get_strategy_trigger_similarity_ranking_page(
            source_path.clone(),
            None,
            None,
            None,
            None,
            None,
            Some(100),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
        )
        .expect("read latest similarity snapshot independently of score dates");
        assert_eq!(latest.resolved_trade_date, "20240110");
        assert_eq!(
            latest.available_trade_dates.first().map(String::as_str),
            Some("20240110")
        );
        assert!(latest.is_fresh);
        assert!(!latest.input_signature_verified);
        assert_eq!(latest.items.len(), snapshot_source.items.len());

        let missing = get_strategy_trigger_similarity_ranking_page(
            source_path.clone(),
            Some("20240111".into()),
            None,
            None,
            None,
            None,
            Some(100),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
        )
        .expect("missing similarity day returns promptly with no historical validation");
        assert_eq!(missing.resolved_trade_date, "20240111");
        assert!(!missing.is_fresh);
        assert!(missing.items.is_empty());
        assert!(missing.stale_reason.unwrap().contains("尚未计算"));

        let saved = Connection::open(source_dir.join("strategy_similarity.db")).unwrap();
        saved
            .execute(
                "UPDATE strategy_trigger_similarity_active_config SET algorithm_version='old'",
                [],
            )
            .unwrap();
        drop(saved);
        let old = get_strategy_trigger_similarity_ranking_page(
            source_path,
            Some("20240110".into()),
            None,
            None,
            None,
            None,
            Some(100),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
        )
        .unwrap();
        assert!(!old.is_fresh);
        assert!(old.items.is_empty());
        assert!(old.stale_reason.unwrap().contains("升级"));
        fs::remove_dir_all(&source_dir).expect("remove test source directory");
    }
}
