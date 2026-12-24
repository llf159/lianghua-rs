use crate::trigger_similarity::ranking::samples::{
    assign_ranks, build_ranking_samples_for_stock_batch, load_history_anchors,
};
use crate::trigger_similarity::ranking::store::{
    config_key, ensure_ranking_tables, load_active_config_record, load_data_signature,
    parse_active_config_key, parse_config_key, stable_content_signature,
    stable_score_rule_signature,
};
use crate::trigger_similarity::*;

use super::store::open_ranking_conn;
use super::*;
use crate::data::ind_toml_path;
use crate::data::score_rule_path;
use crate::data::similarity_db_path;
use crate::trigger_similarity::channel::PackedChannelMatrix;
use crate::trigger_similarity::channel::build_environment_fingerprint_map;
use crate::trigger_similarity::channel::cached_channel_similarity;
use crate::trigger_similarity::channel::final_similarity;
use crate::trigger_similarity::channel::indicator_channel_groups;
use crate::trigger_similarity::channel::share_environment_fingerprints;
use crate::trigger_similarity::fingerprint::combine_trigger_similarity;
use crate::trigger_similarity::fingerprint::load_rule_idf_weights;
use crate::trigger_similarity::fingerprint::rule_weight;
use crate::trigger_similarity::fingerprint::trigger_aggregate_similarity;
use crate::trigger_similarity::fingerprint::trigger_rule_weight_sum;
use crate::trigger_similarity::fingerprint::weighted_rule_set_similarity_from_masses;
use crate::trigger_similarity::fingerprint::weighted_rule_timing_similarity_with_masses;
use crate::trigger_similarity::load::has_chip_snapshot_table;
use crate::trigger_similarity::load::load_all_trade_dates;
use crate::trigger_similarity::load::load_market_environment;
use crate::trigger_similarity::load::load_market_schema;
use crate::trigger_similarity::load::resolve_benchmark_index_code;
use crate::trigger_similarity::load::resolve_existing_trade_date;
use crate::trigger_similarity::sample::{load_benchmark_rows, load_board_mv_benchmarks};
use duckdb::Connection;
use duckdb::params;
use lianghua_app_shared::build_concepts_map;
use lianghua_app_shared::build_industry_map;
use lianghua_app_shared::build_name_map;

use rayon::prelude::*;
use std::collections::HashMap;
use std::sync::Arc;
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
    board: Option<String>,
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
        board,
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

fn compute_strategy_trigger_similarity_ranking(
    source_path: String,
    trade_date: Option<String>,
    window_trade_days: Option<u32>,
    pool_segments: Option<u32>,
    outcome_trade_days: Option<u32>,
    benchmark_index_code: Option<String>,
    limit: Option<u32>,
    board: Option<String>,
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
    let started = Instant::now();
    if sample_codes.is_none() {
        *RANKING_PROGRESS
            .get_or_init(|| Mutex::new(None))
            .lock()
            .expect("相似排行榜进度锁被污染") = None;
    }
    let set_ranking_progress = |phase: &str, message: &str, completed: usize, total: usize| {
        if sample_codes.is_none() {
            super::set_ranking_progress(phase, message, completed, total);
        }
    };
    set_ranking_progress("prepare", "读取行情、策略触发和市场环境", 0, 0);
    let source_path = source_path.trim().to_string();
    if source_path.is_empty() {
        return Err("source_path 不能为空".to_string());
    }
    if sample_codes.is_none() {
        crate::data::download_state::ensure_stock_data_ready_for_derived(&source_path)?;
    }
    let mut conn = open_ranking_conn(&source_path)?;
    let resolved_trade_date = resolve_existing_trade_date(&conn, trade_date)?;
    let active_config = get_strategy_trigger_similarity_active_config(&conn)?;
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
    let initial_signature = load_data_signature(&conn, &source_path, &resolved_trade_date)?;
    let mut timings = Vec::new();

    let phase = Instant::now();
    let all_trade_dates = load_all_trade_dates(&conn)?;
    let target_index = all_trade_dates
        .binary_search(&resolved_trade_date)
        .map_err(|_| format!("参考日不在评分交易日中: {resolved_trade_date}"))?;
    let candidate_gap_trade_days = outcome_trade_days.max(sample_gap_trade_days);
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
    let schema = load_market_schema(&conn)?;
    let first_date = all_trade_dates
        .first()
        .map(String::as_str)
        .unwrap_or(&target_start_date);
    let environment = load_market_environment(&conn, first_date, &resolved_trade_date, &schema)?;
    let environment_fingerprints =
        share_environment_fingerprints(build_environment_fingerprint_map(
            &environment,
            &all_trade_dates,
            window_trade_days,
            pool_segments,
        ));
    let benchmark_rows = load_benchmark_rows(
        &conn,
        first_date,
        &resolved_trade_date,
        &benchmark_index_code,
    )?;
    let board_mv_benchmarks = load_board_mv_benchmarks(
        &conn,
        first_date,
        &resolved_trade_date,
        outcome_trade_days,
        &schema,
    )?;
    let name_map = build_name_map(&source_path).unwrap_or_default();
    timings.push(StrategyTriggerRankingTiming {
        label: "市场环境与基准".to_string(),
        elapsed_ms: elapsed_ms(phase),
    });

    let phase = Instant::now();
    set_ranking_progress("select-templates", "正在按历史资格和触发抽取样本", 0, 0);
    let (candidate_anchors, candidate_universe_count) = load_history_anchors(
        &conn,
        earliest_candidate_date,
        &historical_cutoff_date,
        &all_trade_dates,
        window_trade_days,
    )?;
    let candidate_anchor_count = candidate_anchors.len();
    let mut fingerprint_cache = if sample_codes.is_none() {
        set_ranking_progress(
            "candidate-fingerprints",
            "正在校验历史指纹缓存",
            0,
            candidate_anchor_count,
        );
        let cache_key = format!(
            "{}|{}",
            config_key(
                window_trade_days,
                pool_segments,
                outcome_trade_days,
                sample_gap_trade_days,
                &benchmark_index_code
            ),
            schema.indicator_columns.join(",")
        );
        Some(super::cache::FingerprintCache::open(
            &conn,
            &source_path,
            &cache_key,
            &resolved_trade_date,
            &candidate_anchors,
        )?)
    } else {
        None
    };
    let mut reused_fingerprints = 0;
    let mut rule_catalog = RuleCatalog::default();
    {
        let mut stmt = conn.prepare("SELECT DISTINCT rule_name FROM strategy_triggers WHERE trade_date <= ? ORDER BY rule_name")
            .map_err(|e| e.to_string())?;
        let names = stmt
            .query_map([&resolved_trade_date], |row| row.get::<_, String>(0))
            .map_err(|e| e.to_string())?;
        for name in names {
            rule_catalog.intern(name.map_err(|e| e.to_string())?);
        }
    }
    let has_chip_table = has_chip_snapshot_table(&conn);
    let indicator_groups = indicator_channel_groups(&schema.indicator_columns);
    let mut candidates = Vec::with_capacity(candidate_anchor_count);
    set_ranking_progress(
        "candidate-fingerprints",
        "正在读取已缓存历史指纹",
        0,
        candidate_anchor_count,
    );
    let mut missing_anchors = Vec::new();
    let mut candidate_completed = 0;
    if let Some(cache) = &fingerprint_cache {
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
            let reused = cache.load(
                &mut chunk,
                &environment_fingerprints,
                &mut rule_catalog,
                &resolved_trade_date,
            )?;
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
                &conn,
                batch,
                &schema,
                &indicator_groups,
                has_chip_table,
                &all_trade_dates,
                &environment_fingerprints,
                &benchmark_rows,
                Some(&board_mv_benchmarks),
                pool_segments,
                outcome_trade_days,
                &resolved_trade_date,
                true,
                None,
                Some((
                    "candidate-fingerprints",
                    candidate_completed,
                    candidate_anchor_count,
                )),
                &mut rule_catalog,
            )?;
            if let Some(cache) = &mut fingerprint_cache {
                cache.store(&batch_samples, &rule_catalog)?;
            }
            candidates.extend(batch_samples);
            candidate_completed += batch_len;
            stocks_since_reset += stocks_in_batch;
            if stocks_since_reset >= 256 && iter.peek().is_some() {
                if let Some(cache) = &mut fingerprint_cache {
                    cache.release_connection()?;
                }
                drop(conn);
                conn = open_ranking_conn(&source_path)?;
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
        drop(conn);
        conn = open_ranking_conn(&source_path)?;
    }
    candidates.sort_unstable_by_key(|sample| sample.anchor.id);
    log::info!(
        "相似榜历史指纹: reused={}, built={}",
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
    })(&conn, &resolved_trade_date, &target_start_date)?;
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
        .then_some((target_start_date.as_str(), resolved_trade_date.as_str()));
    let targets = build_ranking_samples_for_stock_batch(
        &conn,
        target_anchors,
        &schema,
        &indicator_groups,
        has_chip_table,
        &all_trade_dates,
        &environment_fingerprints,
        &benchmark_rows,
        None,
        pool_segments,
        outcome_trade_days,
        &resolved_trade_date,
        false,
        uniform_target_range,
        Some(("target-fingerprints", 0, target_anchor_count)),
        &mut rule_catalog,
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
    set_ranking_progress("candidate-index", "正在建立历史样本的规则倒排索引", 0, 0);
    let mut candidate_by_rule = vec![Vec::<CandidateRulePosting>::new(); rule_catalog.names.len()];
    for (index, candidate) in candidates.iter().enumerate() {
        for (rule_name, hits) in &candidate.fingerprint.trigger.by_rule {
            candidate_by_rule[*rule_name].push(CandidateRulePosting {
                candidate_index: index,
                hit_count: hits.len(),
            });
        }
    }
    let industry_map = build_industry_map(&source_path).unwrap_or_default();
    let concept_map = build_concepts_map(&source_path).unwrap_or_default();
    set_ranking_progress("candidate-index", "正在读取并计算规则权重", 0, 0);
    let rule_weights = load_rule_idf_weights(
        &conn,
        earliest_candidate_date,
        &historical_cutoff_date,
        &mut rule_catalog,
    )?;
    let candidate_rule_weight_sums = candidates
        .par_iter()
        .map(|candidate| trigger_rule_weight_sum(&candidate.fingerprint.trigger, &rule_weights))
        .collect::<Vec<_>>();

    timings.push(StrategyTriggerRankingTiming {
        label: "规则倒排索引与权重".to_string(),
        elapsed_ms: elapsed_ms(phase),
    });

    let phase = Instant::now();
    let ranking_completed = AtomicUsize::new(0);
    let prune_counters = RankingPruneCounters::default();
    log::info!(
        "相似榜精排开始: stocks={}, candidates={}, window_days={}, indicator_columns={}",
        targets.len(),
        candidates.len(),
        window_trade_days,
        schema.indicator_columns.len(),
    );
    set_ranking_progress("ranking", "正在计算候选市场相似度", 0, targets.len());
    let candidate_market_similarities =
        (|targets: &[RankingSample], candidates: &[RankingSample]| -> Vec<Option<f64>> {
            let Some(target) = targets.first() else {
                return vec![None; candidates.len()];
            };
            debug_assert!(targets.iter().all(|other| {
                other.anchor.end_trade_date == target.anchor.end_trade_date
                    && Arc::ptr_eq(&other.fingerprint.market, &target.fingerprint.market)
            }));

            let mut similarity_by_date = HashMap::<&str, Option<f64>>::new();
            for candidate in candidates {
                similarity_by_date
                    .entry(candidate.anchor.end_trade_date.as_str())
                    .or_insert_with(|| {
                        cached_channel_similarity(
                            &target.fingerprint.market,
                            &candidate.fingerprint.market,
                        )
                    });
            }
            candidates
                .iter()
                .map(|candidate| {
                    similarity_by_date
                        .get(candidate.anchor.end_trade_date.as_str())
                        .copied()
                        .flatten()
                })
                .collect()
        })(&targets, &candidates);
    let mut no_trigger_candidates_by_market = Vec::new();
    let mut has_trigger_candidates_by_market = Vec::new();
    for (i, candidate) in candidates.iter().enumerate() {
        if candidate.fingerprint.trigger.by_rule.is_empty() {
            no_trigger_candidates_by_market.push(i);
        } else {
            has_trigger_candidates_by_market.push(i);
        }
    }
    let sort_by_market_desc = |indices: &mut Vec<usize>| {
        indices.sort_unstable_by(|&a, &b| match (
            candidate_market_similarities[a],
            candidate_market_similarities[b],
        ) {
            (None, None) => a.cmp(&b),
            (None, Some(_)) => std::cmp::Ordering::Less,
            (Some(_), None) => std::cmp::Ordering::Greater,
            (Some(ma), Some(mb)) => mb.total_cmp(&ma).then_with(|| a.cmp(&b)),
        });
    };
    sort_by_market_desc(&mut no_trigger_candidates_by_market);
    sort_by_market_desc(&mut has_trigger_candidates_by_market);
    let packed_matrices = PackedCandidateMatrices {
        chip: PackedChannelMatrix::build(candidates.len(), |i| &candidates[i].fingerprint.chip),
        price_volume: PackedChannelMatrix::build(candidates.len(), |i| {
            &candidates[i].fingerprint.price_volume
        }),
        indicators: PackedChannelMatrix::build(candidates.len(), |i| {
            &candidates[i].fingerprint.indicators
        }),
    };
    // 释放已被紧凑 f32 矩阵接管的 f64 候选向量，避免精排期双份常驻内存。
    for (i, candidate) in candidates.iter_mut().enumerate() {
        if !packed_matrices.chip.uses_fallback(i) {
            candidate.fingerprint.chip.normalized_values = Vec::new();
        }
        if !packed_matrices.price_volume.uses_fallback(i) {
            candidate.fingerprint.price_volume.normalized_values = Vec::new();
        }
        if !packed_matrices.indicators.uses_fallback(i) {
            candidate.fingerprint.indicators.normalized_values = Vec::new();
        }
    }
    let mut ranking_rows = targets
        .par_iter()
        .map(|target| {
            lianghua_model::task::checkpoint()?;
            let target_started = Instant::now();
            let (row, prune_stats) = RANKING_TARGET_SCRATCH.with(|scratch| {
                score_ranking_target(
                    target,
                    &candidates,
                    &packed_matrices,
                    &candidate_market_similarities,
                    &no_trigger_candidates_by_market,
                    &has_trigger_candidates_by_market,
                    &candidate_rule_weight_sums,
                    &candidate_by_rule,
                    &all_trade_dates,
                    window_trade_days,
                    outcome_trade_days,
                    &name_map,
                    &industry_map,
                    &concept_map,
                    &rule_weights,
                    &mut scratch.borrow_mut(),
                )
            });
            lianghua_model::task::checkpoint()?;
            for (counter, value) in [
                (&prune_counters.overlap_candidates, prune_stats.overlap_candidates),
                (&prune_counters.market_pruned, prune_stats.market_pruned),
                (&prune_counters.price_evaluated, prune_stats.price_evaluated),
                (&prune_counters.price_pruned, prune_stats.price_pruned),
                (&prune_counters.chip_pruned, prune_stats.chip_pruned),
                (
                    &prune_counters.indicator_evaluated,
                    prune_stats.indicator_evaluated,
                ),
                (&prune_counters.indicator_pruned, prune_stats.indicator_pruned),
                (&prune_counters.timing_evaluated, prune_stats.timing_evaluated),
                (&prune_counters.timing_pruned, prune_stats.timing_pruned),
                (&prune_counters.scored, prune_stats.scored),
            ] {
                counter.fetch_add(value, AtomicOrdering::Relaxed);
            }
            let completed = ranking_completed.fetch_add(1, AtomicOrdering::Relaxed) + 1;
            if target_started.elapsed().as_secs() >= 5 {
                log::info!(
                    "相似榜慢股票: stock={}, elapsed_ms={}, triggers={}, candidate_pool={}, completed={}/{}",
                    target.anchor.ts_code,
                    target_started.elapsed().as_millis(),
                    target.trigger_count,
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
            Ok::<_, String>(row)
        })
        .collect::<Result<Vec<_>, _>>()?;
    log::info!(
        "相似榜精排剪枝统计: overlap={}, market_pruned={}, price_evaluated={}, price_pruned={}, chip_pruned={}, indicator_evaluated={}, indicator_pruned={}, timing_evaluated={}, timing_pruned={}, scored={}",
        prune_counters
            .overlap_candidates
            .load(AtomicOrdering::Relaxed),
        prune_counters.market_pruned.load(AtomicOrdering::Relaxed),
        prune_counters.price_evaluated.load(AtomicOrdering::Relaxed),
        prune_counters.price_pruned.load(AtomicOrdering::Relaxed),
        prune_counters.chip_pruned.load(AtomicOrdering::Relaxed),
        prune_counters
            .indicator_evaluated
            .load(AtomicOrdering::Relaxed),
        prune_counters
            .indicator_pruned
            .load(AtomicOrdering::Relaxed),
        prune_counters
            .timing_evaluated
            .load(AtomicOrdering::Relaxed),
        prune_counters.timing_pruned.load(AtomicOrdering::Relaxed),
        prune_counters.scored.load(AtomicOrdering::Relaxed),
    );
    assign_ranks(&mut ranking_rows);
    timings.push(StrategyTriggerRankingTiming {
        label: "全市场近邻精排与后验聚合".to_string(),
        elapsed_ms: elapsed_ms(phase),
    });

    lianghua_model::task::checkpoint()?;
    set_ranking_progress("validate", "正在校验计算期间的数据一致性", 0, 0);
    let final_signature = load_data_signature(&conn, &source_path, &resolved_trade_date)?;
    if final_signature != initial_signature {
        return Err(
            "计算期间行情或策略触发数据库发生更新，已放弃提交旧排行榜，请重新计算".to_string(),
        );
    }
    if let Some(cache) = fingerprint_cache {
        cache.finish()?;
    }
    if sample_codes.is_some() {
        return Ok((None, ranking_rows));
    }
    let scope_signature = (|source_path: &str,
                            indicator_columns: &[String]|
     -> Result<String, String> {
        let strategy_signature = stable_score_rule_signature(&score_rule_path(source_path))?;
        let indicator_signature = stable_content_signature(&ind_toml_path(source_path))?;
        Ok(format!(
            "{SEMANTIC_DEFINITION_SIGNATURE_PREFIX}features=market-cap+code-board+indicator-families+market-levels|strategy={strategy_signature}|indicator={indicator_signature}|columns={}",
            indicator_columns.join("\u{1f}")
        ))
    })(&source_path, &schema.indicator_columns)?;
    drop(conn);
    let before_write_elapsed = elapsed_ms(started);
    let phase = Instant::now();
    lianghua_model::task::checkpoint()?;
    set_ranking_progress("write", "正在写入走势相似排行榜", 0, 0);
    let key = config_key(
        window_trade_days,
        pool_segments,
        outcome_trade_days,
        sample_gap_trade_days,
        &benchmark_index_code,
    );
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
                let top_matches_json = serde_json::to_string(&RankingEvidence {
                    matches: row.top_matches.clone(),
                    diagnostics: row.diagnostics.clone(),
                })
                .map_err(|e| format!("序列化相似事件失败: {e}"))?;
                appender
                    .append_row(params![
                        trade_date,
                        config_key,
                        row.rank.map(|value| value as i64),
                        row.ts_code,
                        row.name,
                        row.industry,
                        row.concept,
                        row.original_score,
                        row.original_rank,
                        row.ranking_score,
                        row.prediction_signal,
                        row.confidence,
                        row.sample_count as i64,
                        row.effective_sample_count,
                        row.expected_return_pct,
                        row.expected_excess_return_pct,
                        row.shrunk_excess_return_pct,
                        row.excess_positive_rate,
                        row.expected_mfe_pct,
                        row.expected_mae_pct,
                        row.average_similarity,
                        row.best_similarity,
                        row.trigger_count as i64,
                        top_matches_json,
                    ])
                    .map_err(|e| format!("写入相似排行失败 {}: {e}", row.ts_code))?;
            }
            // Flush before deriving the summary in the same transaction.
            appender
                .flush()
                .map_err(|e| format!("刷新相似排行失败: {e}"))?;
        }
        tx.execute(
            "INSERT INTO strategy_trigger_similarity_summary (trade_date, ts_code, rank)
             SELECT trade_date, ts_code, rank FROM strategy_trigger_similarity_rank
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
        &source_path,
        &resolved_trade_date,
        &key,
        &initial_signature,
        &scope_signature,
        &historical_cutoff_date,
        &ranking_rows,
        target_anchor_count,
        candidate_universe_count,
        candidate_anchor_count,
        evaluated_anchor_count,
        before_write_elapsed,
        &timings,
    )?;
    timings.push(StrategyTriggerRankingTiming {
        label: "原子写入排行榜".to_string(),
        elapsed_ms: elapsed_ms(phase),
    });
    set_ranking_progress("read-result", "正在读取排行榜结果", 0, 0);

    let page = get_strategy_trigger_similarity_ranking_page(
        source_path.clone(),
        Some(resolved_trade_date),
        Some(window_trade_days as u32),
        Some(pool_segments as u32),
        Some(outcome_trade_days as u32),
        Some(benchmark_index_code),
        limit,
        board,
        exclude_st_board,
        total_mv_min,
        total_mv_max,
        None,
        Some(sample_gap_trade_days as u32),
    )?;
    set_ranking_progress("completed", "走势相似排行榜计算完成", 1, 1);
    Ok((Some(page), Vec::new()))
}

struct PackedCandidateMatrices {
    chip: PackedChannelMatrix,
    price_volume: PackedChannelMatrix,
    indicators: PackedChannelMatrix,
}

#[allow(clippy::too_many_arguments)]
fn score_ranking_target(
    target: &RankingSample,
    candidates: &[RankingSample],
    packed: &PackedCandidateMatrices,
    candidate_market_similarities: &[Option<f64>],
    no_trigger_candidates_by_market: &[usize],
    has_trigger_candidates_by_market: &[usize],
    candidate_rule_weight_sums: &[f64],
    candidate_by_rule: &[Vec<CandidateRulePosting>],
    all_trade_dates: &[String],
    window_trade_days: usize,
    outcome_trade_days: usize,
    name_map: &HashMap<String, String>,
    industry_map: &HashMap<String, String>,
    concept_map: &HashMap<String, String>,
    rule_weights: &[f64],
    scratch: &mut RankingTargetScratch,
) -> (StrategyTriggerRankingRow, RankingPruneStats) {
    let target_has_trigger = !target.fingerprint.trigger.by_rule.is_empty();
    let target_rule_weight_sum = if target_has_trigger {
        trigger_rule_weight_sum(&target.fingerprint.trigger, rule_weights)
    } else {
        0.0
    };
    let candidate_limit = 256;
    scratch.prepare(candidates.len(), candidate_limit);
    if target_has_trigger {
        for (rule_name, target_hits) in &target.fingerprint.trigger.by_rule {
            let Some(indices) = candidate_by_rule.get(*rule_name) else {
                continue;
            };
            let weight = rule_weight(rule_weights, *rule_name);
            for posting in indices {
                let smaller = target_hits.len().min(posting.hit_count) as f64;
                let larger = target_hits.len().max(posting.hit_count) as f64;
                scratch.add_candidate_rule_weight(
                    posting.candidate_index,
                    weight,
                    smaller / larger,
                );
            }
        }

        for position in 0..scratch.candidate_indices.len() {
            if position % 256 == 0 && lianghua_model::task::checkpoint().is_err() {
                break;
            }
            let candidate_index = scratch.candidate_indices[position];
            let candidate = &candidates[candidate_index];
            if candidate.anchor.ts_code == target.anchor.ts_code {
                continue;
            }
            let intersection_weight = scratch.candidate_intersection_weights[candidate_index];
            let timing_upper = if intersection_weight <= EPS {
                0.0
            } else {
                (scratch.candidate_timing_upper_weights[candidate_index] / intersection_weight)
                    .clamp(0.0, 1.0)
            };
            let rule_set = weighted_rule_set_similarity_from_masses(
                target_rule_weight_sum,
                candidate_rule_weight_sums[candidate_index],
                intersection_weight,
            );
            scratch.candidate_rule_set_similarities[candidate_index] = rule_set;
            let aggregate = trigger_aggregate_similarity(
                &target.fingerprint.trigger,
                &candidate.fingerprint.trigger,
            );
            scratch.candidate_aggregate_similarities[candidate_index] = aggregate;
            let trigger_upper = combine_trigger_similarity(rule_set, timing_upper, aggregate);
            scratch.candidate_trigger_upper_bounds[candidate_index] = trigger_upper;
            let chip_available =
                target.fingerprint.chip.has_vectors && candidate.fingerprint.chip.has_vectors;
            let price_available = target.fingerprint.price_volume.has_vectors
                && candidate.fingerprint.price_volume.has_vectors;
            let indicator_available = target.fingerprint.indicators.has_vectors
                && candidate.fingerprint.indicators.has_vectors;
            let market_available =
                target.fingerprint.market.has_vectors && candidate.fingerprint.market.has_vectors;
            let total_weight = TRIGGER_SIMILARITY_WEIGHT
                + if chip_available {
                    CHIP_SIMILARITY_WEIGHT
                } else {
                    0.0
                }
                + if price_available {
                    PRICE_VOLUME_SIMILARITY_WEIGHT
                } else {
                    0.0
                }
                + if indicator_available {
                    INDICATOR_SIMILARITY_WEIGHT
                } else {
                    0.0
                }
                + if market_available {
                    MARKET_SIMILARITY_WEIGHT
                } else {
                    0.0
                };
            let remaining_weight = total_weight - TRIGGER_SIMILARITY_WEIGHT;
            let market_similarity = market_available
                .then(|| candidate_market_similarities[candidate_index])
                .flatten();
            let market_upper_score = market_similarity.map_or(remaining_weight * 100.0, |score| {
                score * MARKET_SIMILARITY_WEIGHT
                    + (remaining_weight - MARKET_SIMILARITY_WEIGHT) * 100.0
            });
            let final_upper =
                (trigger_upper * TRIGGER_SIMILARITY_WEIGHT + market_upper_score) / total_weight;
            let buckets = &mut scratch.candidate_upper_buckets;
            buckets[final_upper.clamp(0.0, 100.0).floor() as usize].push(candidate_index);
        }
        scratch.candidate_indices.clear();
        for bucket_index in (0..=100).rev() {
            scratch
                .candidate_indices
                .append(&mut scratch.candidate_upper_buckets[bucket_index]);
        }
        scratch.prune_stats.overlap_candidates = scratch.candidate_indices.len();
    }

    let packed_chip_target = packed.chip.prepare_target(&target.fingerprint.chip);
    let packed_price_target = packed
        .price_volume
        .prepare_target(&target.fingerprint.price_volume);
    let packed_indicator_target = packed
        .indicators
        .prepare_target(&target.fingerprint.indicators);

    // 原位选出哈希值最小的至多 128 个背景样本；有触发且共享规则候选足够时在共享池抽样，
    // 否则在全候选池抽样以保证无触发与冷门规则样本也有稳定背景分布。
    let mut bg_heap = std::collections::BinaryHeap::<(u64, usize)>::with_capacity(129);
    if target_has_trigger && scratch.candidate_indices.len() >= 128 {
        for &index in &scratch.candidate_indices {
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
    } else {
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
    }
    let mut background = bg_heap
        .into_iter()
        .map(|(_, index)| {
            let candidate = &candidates[index];
            let trigger_opt = if !target_has_trigger && candidate.fingerprint.trigger.by_rule.is_empty()
            {
                None
            } else {
                Some(
                    crate::trigger_similarity::fingerprint::trigger_fingerprint_similarity(
                        &target.fingerprint.trigger,
                        &candidate.fingerprint.trigger,
                        rule_weights,
                    ),
                )
            };
            final_similarity(
                trigger_opt,
                packed.chip.similarity(
                    &packed_chip_target,
                    &target.fingerprint.chip,
                    index,
                    &candidate.fingerprint.chip,
                ),
                packed.price_volume.similarity(
                    &packed_price_target,
                    &target.fingerprint.price_volume,
                    index,
                    &candidate.fingerprint.price_volume,
                ),
                packed.indicators.similarity(
                    &packed_indicator_target,
                    &target.fingerprint.indicators,
                    index,
                    &candidate.fingerprint.indicators,
                ),
                candidate_market_similarities[index],
            )
        })
        .collect::<Vec<_>>();
    background.sort_unstable_by(f64::total_cmp);
    let background_p90 =
        (!background.is_empty()).then(|| background[(background.len() - 1) * 9 / 10]);

    for candidate_position in 0..scratch.candidate_indices.len() {
        if candidate_position % 256 == 0 && lianghua_model::task::checkpoint().is_err() {
            break;
        }
        let candidate_index = scratch.candidate_indices[candidate_position];
        let candidate = &candidates[candidate_index];
        let chip_available =
            target.fingerprint.chip.has_vectors && candidate.fingerprint.chip.has_vectors;
        let price_available = target.fingerprint.price_volume.has_vectors
            && candidate.fingerprint.price_volume.has_vectors;
        let indicator_available = target.fingerprint.indicators.has_vectors
            && candidate.fingerprint.indicators.has_vectors;
        let market_available =
            target.fingerprint.market.has_vectors && candidate.fingerprint.market.has_vectors;
        let total_weight = TRIGGER_SIMILARITY_WEIGHT
            + if chip_available {
                CHIP_SIMILARITY_WEIGHT
            } else {
                0.0
            }
            + if price_available {
                PRICE_VOLUME_SIMILARITY_WEIGHT
            } else {
                0.0
            }
            + if indicator_available {
                INDICATOR_SIMILARITY_WEIGHT
            } else {
                0.0
            }
            + if market_available {
                MARKET_SIMILARITY_WEIGHT
            } else {
                0.0
            };
        let cutoff = (scratch.heap.len() >= candidate_limit).then(|| {
            scratch
                .heap
                .peek()
                .map_or(f64::NEG_INFINITY, |row| row.0.score)
        });
        let rule_set = scratch.candidate_rule_set_similarities[candidate_index];
        let aggregate = scratch.candidate_aggregate_similarities[candidate_index];
        let trigger_upper_bound = scratch.candidate_trigger_upper_bounds[candidate_index];
        let market_similarity = market_available
            .then(|| candidate_market_similarities[candidate_index])
            .flatten();
        let remaining_weight = total_weight - TRIGGER_SIMILARITY_WEIGHT;
        let market_upper_score = market_similarity.map_or(remaining_weight * 100.0, |score| {
            score * MARKET_SIMILARITY_WEIGHT + (remaining_weight - MARKET_SIMILARITY_WEIGHT) * 100.0
        });
        if can_prune_exact_candidate(
            (trigger_upper_bound * TRIGGER_SIMILARITY_WEIGHT + market_upper_score) / total_weight,
            cutoff,
        ) {
            scratch.prune_stats.market_pruned += 1;
            continue;
        }
        let mut channel_weighted_score = 0.0;
        let mut remaining_weight = total_weight - TRIGGER_SIMILARITY_WEIGHT;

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
        if let Some(score) = market_similarity {
            channel_weighted_score += score * MARKET_SIMILARITY_WEIGHT;
            remaining_weight -= MARKET_SIMILARITY_WEIGHT;
        }
        if can_prune_exact_candidate(
            (trigger_upper_bound * TRIGGER_SIMILARITY_WEIGHT
                + channel_weighted_score
                + remaining_weight * 100.0)
                / total_weight,
            cutoff,
        ) {
            scratch.prune_stats.price_pruned += 1;
            continue;
        }

        let chip_similarity = chip_available
            .then(|| {
                packed.chip.similarity(
                    &packed_chip_target,
                    &target.fingerprint.chip,
                    candidate_index,
                    &candidate.fingerprint.chip,
                )
            })
            .flatten();
        if let Some(score) = chip_similarity {
            channel_weighted_score += score * CHIP_SIMILARITY_WEIGHT;
            remaining_weight -= CHIP_SIMILARITY_WEIGHT;
        }
        if can_prune_exact_candidate(
            (trigger_upper_bound * TRIGGER_SIMILARITY_WEIGHT
                + channel_weighted_score
                + remaining_weight * 100.0)
                / total_weight,
            cutoff,
        ) {
            scratch.prune_stats.chip_pruned += 1;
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
        if let Some(score) = indicator_similarity {
            channel_weighted_score += score * INDICATOR_SIMILARITY_WEIGHT;
            remaining_weight -= INDICATOR_SIMILARITY_WEIGHT;
        }
        if can_prune_exact_candidate(
            (trigger_upper_bound * TRIGGER_SIMILARITY_WEIGHT
                + channel_weighted_score
                + remaining_weight * 100.0)
                / total_weight,
            cutoff,
        ) {
            scratch.prune_stats.indicator_pruned += 1;
            continue;
        }

        let minimum_timing = cutoff.map_or(f64::NEG_INFINITY, |minimum_score| {
            let minimum_trigger =
                (minimum_score * total_weight - channel_weighted_score) / TRIGGER_SIMILARITY_WEIGHT;
            (minimum_trigger / 100.0
                - rule_set * TRIGGER_RULE_SET_WEIGHT
                - aggregate * TRIGGER_AGGREGATE_RHYTHM_WEIGHT)
                / TRIGGER_RULE_TIMING_WEIGHT
        });
        scratch.prune_stats.timing_evaluated += 1;
        let Some(timing) = weighted_rule_timing_similarity_with_masses(
            &target.fingerprint.trigger,
            &candidate.fingerprint.trigger,
            rule_weights,
            minimum_timing,
            scratch.candidate_intersection_weights[candidate_index],
            scratch.candidate_timing_upper_weights[candidate_index],
        ) else {
            scratch.prune_stats.timing_pruned += 1;
            continue;
        };
        let trigger_similarity = combine_trigger_similarity(rule_set, timing, aggregate);
        let scored = ScoredCandidate {
            score: final_similarity(
                Some(trigger_similarity),
                chip_similarity,
                price_volume_similarity,
                indicator_similarity,
                market_similarity,
            ),
            candidate_index,
        };
        scratch.prune_stats.scored += 1;
        push_top_candidate(&mut scratch.heap, scored, candidate_limit);
    }

    // 遍历未在规则倒排中命中（或无策略触发）的候选，按市场相似度降序利用精确上界早停。
    let non_overlap_groups: &[(&[usize], bool)] = if target_has_trigger {
        &[
            (no_trigger_candidates_by_market, true),
            (has_trigger_candidates_by_market, true),
        ]
    } else {
        &[
            (no_trigger_candidates_by_market, false),
            (has_trigger_candidates_by_market, true),
        ]
    };
    let max_non_trigger_weight = CHIP_SIMILARITY_WEIGHT
        + PRICE_VOLUME_SIMILARITY_WEIGHT
        + INDICATOR_SIMILARITY_WEIGHT
        + MARKET_SIMILARITY_WEIGHT;
    let non_market_rest_max =
        CHIP_SIMILARITY_WEIGHT + PRICE_VOLUME_SIMILARITY_WEIGHT + INDICATOR_SIMILARITY_WEIGHT;
    for &(ordered_indices, include_zero_trigger) in non_overlap_groups {
        let trigger_weight = if include_zero_trigger {
            TRIGGER_SIMILARITY_WEIGHT
        } else {
            0.0
        };
        let max_group_weight = trigger_weight + max_non_trigger_weight;
        for (pos, &candidate_index) in ordered_indices.iter().enumerate() {
            if pos % 256 == 0 && lianghua_model::task::checkpoint().is_err() {
                break;
            }
            let cutoff = (scratch.heap.len() >= candidate_limit).then(|| {
                scratch
                    .heap
                    .peek()
                    .map_or(f64::NEG_INFINITY, |row| row.0.score)
            });
            let market_sim_raw = candidate_market_similarities[candidate_index];
            if let Some(ms) = market_sim_raw
                && target.fingerprint.market.has_vectors
            {
                let group_upper =
                    (ms * MARKET_SIMILARITY_WEIGHT + non_market_rest_max * 100.0) / max_group_weight;
                if can_prune_exact_candidate(group_upper, cutoff) {
                    scratch.prune_stats.market_pruned += ordered_indices.len() - pos;
                    break;
                }
            }
            if target_has_trigger && scratch.candidate_generations[candidate_index] == scratch.generation
            {
                continue;
            }
            let candidate = &candidates[candidate_index];
            if candidate.anchor.ts_code == target.anchor.ts_code {
                continue;
            }
            let chip_available =
                target.fingerprint.chip.has_vectors && candidate.fingerprint.chip.has_vectors;
            let price_available = target.fingerprint.price_volume.has_vectors
                && candidate.fingerprint.price_volume.has_vectors;
            let indicator_available = target.fingerprint.indicators.has_vectors
                && candidate.fingerprint.indicators.has_vectors;
            let market_available =
                target.fingerprint.market.has_vectors && candidate.fingerprint.market.has_vectors;
            let total_weight = trigger_weight
                + if chip_available {
                    CHIP_SIMILARITY_WEIGHT
                } else {
                    0.0
                }
                + if price_available {
                    PRICE_VOLUME_SIMILARITY_WEIGHT
                } else {
                    0.0
                }
                + if indicator_available {
                    INDICATOR_SIMILARITY_WEIGHT
                } else {
                    0.0
                }
                + if market_available {
                    MARKET_SIMILARITY_WEIGHT
                } else {
                    0.0
                };
            if total_weight <= EPS {
                continue;
            }
            let market_similarity = market_available.then_some(market_sim_raw).flatten();
            let mut channel_weighted_score = 0.0;
            let mut remaining_weight = total_weight - trigger_weight;
            if let Some(score) = market_similarity {
                channel_weighted_score += score * MARKET_SIMILARITY_WEIGHT;
                remaining_weight -= MARKET_SIMILARITY_WEIGHT;
            }
            if can_prune_exact_candidate(
                (channel_weighted_score + remaining_weight * 100.0) / total_weight,
                cutoff,
            ) {
                scratch.prune_stats.market_pruned += 1;
                continue;
            }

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

            let chip_similarity = chip_available
                .then(|| {
                    packed.chip.similarity(
                        &packed_chip_target,
                        &target.fingerprint.chip,
                        candidate_index,
                        &candidate.fingerprint.chip,
                    )
                })
                .flatten();
            if let Some(score) = chip_similarity {
                channel_weighted_score += score * CHIP_SIMILARITY_WEIGHT;
                remaining_weight -= CHIP_SIMILARITY_WEIGHT;
            }
            if can_prune_exact_candidate(
                (channel_weighted_score + remaining_weight * 100.0) / total_weight,
                cutoff,
            ) {
                scratch.prune_stats.chip_pruned += 1;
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
            let trigger_opt = include_zero_trigger.then_some(0.0);
            let scored = ScoredCandidate {
                score: final_similarity(
                    trigger_opt,
                    chip_similarity,
                    price_volume_similarity,
                    indicator_similarity,
                    market_similarity,
                ),
                candidate_index,
            };
            scratch.prune_stats.scored += 1;
            push_top_candidate(&mut scratch.heap, scored, candidate_limit);
        }
    }

    let mut scored_candidates = scratch.heap.drain().map(|item| item.0).collect::<Vec<_>>();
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
    let (summary, confidence, prediction_signal, average_similarity, diagnostics) =
        super::samples::summarize_ranking_matches(&rating_candidates, candidates, background_p90);
    let top_matches = rating_candidates
        .iter()
        .filter_map(|scored| {
            let candidate = &candidates[scored.candidate_index];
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
        })
        .collect();
    let row = StrategyTriggerRankingRow {
        rank: None,
        ts_code: target.anchor.ts_code.clone(),
        name: name_map.get(&target.anchor.ts_code).cloned(),
        industry: industry_map.get(&target.anchor.ts_code).cloned(),
        concept: concept_map.get(&target.anchor.ts_code).cloned(),
        board: None,
        total_mv_yi: None,
        original_score: target.total_score,
        original_rank: target.original_rank,
        recent_triggers_3d: Vec::new(),
        ranking_score: None,
        prediction_signal,
        confidence,
        sample_count: summary.sample_count,
        effective_sample_count: summary.effective_sample_count,
        expected_return_pct: summary.weighted_return_pct,
        expected_excess_return_pct: summary.weighted_excess_return_pct,
        shrunk_excess_return_pct: summary.shrunk_excess_return_pct,
        excess_positive_rate: summary.weighted_excess_positive_rate,
        expected_mfe_pct: summary.weighted_mfe_pct,
        expected_mae_pct: summary.weighted_mae_pct,
        average_similarity,
        best_similarity: rating_candidates.first().map(|row| row.score),
        trigger_count: target.trigger_count,
        top_matches,
        diagnostics,
    };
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
        assert_eq!(sampled[0].prediction_signal, saved.prediction_signal);
        assert_eq!(sampled[0].best_similarity, saved.best_similarity);
        assert_eq!(market_before, fs::read(&market_path).unwrap());
        assert_eq!(result_before, fs::read(&result_path).unwrap());
        let result = Connection::open(source_dir.join("strategy_similarity.db"))
            .expect("reopen result db for active config assertions");
        let summary_difference: i64 = result.query_row(
            "SELECT COUNT(*) FROM (
                (SELECT trade_date, ts_code, rank FROM strategy_trigger_similarity_summary
                 EXCEPT ALL SELECT trade_date, ts_code, rank FROM strategy_trigger_similarity_rank)
                UNION ALL
                (SELECT trade_date, ts_code, rank FROM strategy_trigger_similarity_rank
                 EXCEPT ALL SELECT trade_date, ts_code, rank FROM strategy_trigger_similarity_summary)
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
        )
        .expect("read ranking");
        assert!(reread.is_fresh);
        assert_eq!(reread.items.len(), computed.items.len());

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
        )
        .expect("revalidate changed ranking");
        assert!(!stale.is_fresh);
        assert!(stale.items.is_empty());

        fs::write(source_dir.join("score_rule.toml"), "version = 2\n")
            .expect("change strategy definition");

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
        )
        .unwrap();
        assert!(!old.is_fresh);
        assert!(old.items.is_empty());
        assert!(old.stale_reason.unwrap().contains("升级"));
        fs::remove_dir_all(&source_dir).expect("remove test source directory");
    }
}
