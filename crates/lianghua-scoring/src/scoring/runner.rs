use lianghua_model::scoring::{
    CompactRuleScore, RankingSortSettings, SceneBacktestRow, SceneDetails, ScoreBatch,
    ScoreDetails, ScoreSummary, ScoreWriteMessage, ScoreWriteProfile, TieBreakWay,
    TrackingScoreState,
};
use lianghua_model::{DownloadProgress, DownloadProgressCallback};
use rayon::prelude::*;
use std::{
    collections::{HashMap, HashSet, hash_map::DefaultHasher},
    hash::{Hash, Hasher},
    sync::mpsc::{channel, sync_channel},
    sync::{Arc, Mutex},
    thread, time,
};

use crate::data::{
    DataReader, RowData, RuntimeKeyCollectOptions, ScoreRule, ScoreScene,
    collect_runtime_keys_from_expr_programs, expr_program_uses_runtime_key, result_db_path,
    runtime::row_into_rt,
    scoring_store::{
        init_result_db, load_ranking_sort_settings, rank_scene_rows, ranking_sort_indicators,
        score_compute_checkpoint_matches, write_score_batches_from_channel,
    },
    source_db_path,
};
use crate::scoring::{
    CachedRule, RuleSceneMeta, build_scene_score_series,
    result_build::{
        build_compact_rule_scores, build_scene_backtest_rows, build_scene_details,
        build_score_details, build_score_summaries,
    },
    rule_cache::cache_rule_build,
    scoring_rules_details_cache, scoring_rules_total_cache,
    tools::{
        CyqChenFieldInjector, SimilarityRankFieldInjector, calc_query_need_rows,
        calc_query_start_date, collect_used_cyq_chen_runtime_keys, cyq_chen_runtime_key_names,
        inject_optional_cyq_chen_fields, inject_stock_extra_fields, load_st_list,
        load_total_share_map, preview_optional_cyq_chen_injection_warnings, warmup_rows_estimate,
    },
};

use super::tracking::ScoringTrackingPlan;
use lianghua_core::expr::eval::Value;

fn emit_scoring_progress(
    progress_cb: Option<&DownloadProgressCallback<'_>>,
    phase: &str,
    finished: usize,
    total: usize,
    message: impl Into<String>,
) {
    if let Some(cb) = progress_cb {
        cb(DownloadProgress {
            phase: phase.to_string(),
            finished,
            total,
            current_label: None,
            message: message.into(),
        });
    }
}

#[derive(Debug, Clone, Copy)]
pub enum ScoringMemoryMode {
    All,
    SummaryOnly,
    SummaryAndDetails,
    RuleBacktest,
    SceneOnly,
}

#[derive(Debug, Default, Clone)]
pub struct ScoringRunProfile {
    pub total_ms: u64,
    pub init_result_db_ms: u64,
    pub prepare_ms: u64,
    pub compute_and_send_batches_ms: u64,
    pub stock_count: usize,
    pub writer: ScoreWriteProfile,
    pub warnings: Vec<String>,
    pub rule_names: Vec<String>,
}

fn format_elapsed_ms(elapsed_ms: u64) -> String {
    if elapsed_ms < 1_000 {
        return format!("{elapsed_ms}ms");
    }

    format!("{:.3}s", elapsed_ms as f64 / 1_000.0)
}

fn rank_summary_rows_preserving_order(
    rows: &mut [ScoreSummary],
    source_dir: &str,
    adj_type: &str,
    settings: &RankingSortSettings,
) -> Result<(), String> {
    if rows.len() > u32::MAX as usize {
        return Err("评分结果过多，无法构建排名索引".to_string());
    }
    if rows.iter().any(|row| !row.total_score.is_finite()) {
        return Err("评分含非有限值，无法安全构建内存排名".to_string());
    }
    let mut order = (0..rows.len())
        .map(|index| index as u32)
        .collect::<Vec<_>>();
    order.par_sort_unstable_by(|&left, &right| {
        let left = &rows[left as usize];
        let right = &rows[right as usize];
        left.trade_date
            .cmp(&right.trade_date)
            .then_with(|| {
                right
                    .total_score
                    .partial_cmp(&left.total_score)
                    .unwrap_or(std::cmp::Ordering::Equal)
            })
            .then_with(|| left.ts_code.cmp(&right.ts_code))
    });

    // Batch adjacent dates rather than querying each day and each 512-stock slice.
    // Keep only requested ties in memory; read the source indicator once per bounded date block.
    let mut conn = None;
    let column = format!("\"{}\"", settings.indicator.replace('"', "\"\""));
    let mut block_start = 0;
    while block_start < order.len() {
        let mut block_end = block_start;
        let mut ties = Vec::new();
        let mut day_ranges = Vec::new();
        loop {
            let day_start = block_end;
            let date = &rows[order[day_start] as usize].trade_date;
            block_end += 1;
            while block_end < order.len() && &rows[order[block_end] as usize].trade_date == date {
                block_end += 1;
            }
            day_ranges.push((day_start, block_end));
            let mut group_start = day_start;
            while group_start < block_end {
                let score = rows[order[group_start] as usize].total_score;
                let mut group_end = group_start + 1;
                while group_end < block_end && rows[order[group_end] as usize].total_score == score
                {
                    group_end += 1;
                }
                if group_end - group_start > 1 {
                    ties.push((group_start, group_end));
                }
                group_start = group_end;
            }
            if block_end == order.len()
                || block_end - block_start >= 131_072
                || day_ranges.len() == 32
            {
                break;
            }
        }
        if !ties.is_empty() {
            if conn.is_none() {
                let path = source_db_path(source_dir);
                let path = path
                    .to_str()
                    .ok_or_else(|| "原始库路径不是有效UTF-8".to_string())?;
                conn = Some(
                    crate::data::open_db_readonly(path)
                        .map_err(|e| format!("打开原始库读取同分指标失败: {e}"))?,
                );
            }
            let db = conn.as_ref().expect("connection initialized");
            let requested = ties
                .iter()
                .flat_map(|(start, end)| order[*start..*end].iter())
                .map(|&index| {
                    let row = &rows[index as usize];
                    ((row.ts_code.as_str(), row.trade_date.as_str()), index)
                })
                .collect::<HashMap<_, _>>();
            let mut indicator_values = HashMap::<u32, f64>::new();
            let mut stmt = db.prepare(&format!("SELECT ts_code, trade_date, CAST({column} AS DOUBLE) FROM stock_data WHERE adj_type = ? AND trade_date BETWEEN ? AND ?")).map_err(|e| format!("准备同分指标查询失败: {e}"))?;
            stmt.execute(duckdb::params![
                adj_type,
                rows[order[block_start] as usize].trade_date,
                rows[order[block_end - 1] as usize].trade_date
            ])
            .map_err(|e| format!("查询同分指标失败: {e}"))?;
            use duckdb::arrow::{
                array::{Array, Float64Array, StringArray},
                record_batch::RecordBatch,
            };
            while let Some(array) = stmt.step().map_err(|e| format!("读取同分指标失败: {e}"))?
            {
                let batch = RecordBatch::from(&array);
                let codes = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .ok_or("同分指标股票列不是字符串")?;
                let dates = batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .ok_or("同分指标日期列不是字符串")?;
                let values = batch
                    .column(2)
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .ok_or("同分指标不是DOUBLE")?;
                for index in 0..batch.num_rows() {
                    if codes.is_null(index) || dates.is_null(index) || values.is_null(index) {
                        continue;
                    }
                    if let Some(&row_id) = requested.get(&(codes.value(index), dates.value(index)))
                    {
                        indicator_values.insert(row_id, values.value(index));
                    }
                }
            }
            drop(requested);
            let mut remaining = &mut order[block_start..block_end];
            let mut cursor = block_start;
            let mut groups = Vec::with_capacity(ties.len());
            for (start, end) in ties {
                let (_, tail) = remaining.split_at_mut(start - cursor);
                let (group, tail) = tail.split_at_mut(end - start);
                groups.push(group);
                remaining = tail;
                cursor = end;
            }
            groups.into_par_iter().for_each(|group| {
                group.sort_unstable_by(|left, right| {
                    let (first, second) = (indicator_values.get(left), indicator_values.get(right));
                    let by_indicator = match (first, second) {
                        (Some(a), Some(b)) => {
                            let order = a
                                .partial_cmp(b)
                                .unwrap_or_else(|| a.is_nan().cmp(&b.is_nan()));
                            if settings.descending {
                                order.reverse()
                            } else {
                                order
                            }
                        }
                        (Some(_), None) => std::cmp::Ordering::Less,
                        (None, Some(_)) => std::cmp::Ordering::Greater,
                        (None, None) => std::cmp::Ordering::Equal,
                    };
                    by_indicator.then_with(|| {
                        rows[*left as usize]
                            .ts_code
                            .cmp(&rows[*right as usize].ts_code)
                    })
                });
            });
        }
        for (start, end) in day_ranges {
            for (rank, row_id) in order[start..end].iter().enumerate() {
                rows[*row_id as usize].rank = Some(rank as i64 + 1);
            }
        }
        block_start = block_end;
    }
    Ok(())
}

fn scoring_single_core(
    mut row_data: RowData,
    ts_code: &str,
    score_start_date: &str,
    rules_cache: &[CachedRule],
    rule_scene_meta: &[RuleSceneMeta],
    scenes: &[ScoreScene],
    memory_mode: ScoringMemoryMode,
    tracking: &ScoringTrackingPlan,
) -> Result<
    (
        Vec<ScoreSummary>,
        Vec<ScoreDetails>,
        Vec<CompactRuleScore>,
        Vec<SceneDetails>,
        Vec<SceneBacktestRow>,
        Vec<TrackingScoreState>,
    ),
    String,
> {
    let trade_dates = std::mem::take(&mut row_data.trade_dates);
    let mut rt = row_into_rt(row_data)?;
    if !tracking.is_empty() {
        for value in rt.vars.values_mut() {
            if let Value::NumSeries(series) = value {
                *value = Value::SharedNumSeries(Arc::new(std::mem::take(series)));
            }
        }
    }

    let keep_from = trade_dates
        .binary_search_by(|d| d.as_str().cmp(score_start_date))
        .unwrap_or_else(|i| i);

    if keep_from >= trade_dates.len() && tracking.is_empty() {
        return Ok((
            Vec::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
        ));
    }

    let kept_trade_dates = &trade_dates[keep_from..];

    if matches!(memory_mode, ScoringMemoryMode::SummaryOnly) && tracking.is_empty() {
        let total_scores = scoring_rules_total_cache(&mut rt, rules_cache)?;
        let kept_scores = &total_scores[keep_from..];
        let summary = build_score_summaries(ts_code, kept_trade_dates, kept_scores);
        return Ok((
            summary,
            Vec::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
        ));
    }

    let result = scoring_rules_details_cache(&mut rt, rules_cache)?;
    let (mut total_scores, mut details_series) = (result.0, result.1);
    let tracking_states = tracking.apply(
        &rt,
        &trade_dates,
        score_start_date,
        ts_code,
        &mut total_scores,
        &mut details_series,
        !matches!(
            memory_mode,
            ScoringMemoryMode::RuleBacktest | ScoringMemoryMode::SceneOnly
        ),
    )?;
    let kept_scores = &total_scores[keep_from..];

    if keep_from > 0 {
        for rule in &mut details_series {
            rule.series.drain(..keep_from);
            rule.triggered.drain(..keep_from);
        }
    }

    let summary = if matches!(
        memory_mode,
        ScoringMemoryMode::All
            | ScoringMemoryMode::SummaryOnly
            | ScoringMemoryMode::SummaryAndDetails
            | ScoringMemoryMode::RuleBacktest
    ) {
        build_score_summaries(ts_code, kept_trade_dates, kept_scores)
    } else {
        Vec::new()
    };
    let details = if matches!(
        memory_mode,
        ScoringMemoryMode::All | ScoringMemoryMode::SummaryAndDetails
    ) {
        build_score_details(ts_code, kept_trade_dates, &details_series)
    } else {
        Vec::new()
    };
    let compact_rule_rows = if matches!(memory_mode, ScoringMemoryMode::RuleBacktest) {
        build_compact_rule_scores(&details_series)
    } else {
        Vec::new()
    };
    let (scene_details, scene_backtest_rows) = if matches!(
        memory_mode,
        ScoringMemoryMode::All | ScoringMemoryMode::SceneOnly
    ) {
        let scene_series = build_scene_score_series(rule_scene_meta, &details_series, scenes);
        if matches!(memory_mode, ScoringMemoryMode::SceneOnly) {
            (
                Vec::new(),
                build_scene_backtest_rows(ts_code, kept_trade_dates, &scene_series),
            )
        } else {
            (
                build_scene_details(ts_code, kept_trade_dates, kept_scores, &scene_series),
                Vec::new(),
            )
        }
    } else {
        (Vec::new(), Vec::new())
    };

    Ok((
        summary,
        details,
        compact_rule_rows,
        scene_details,
        scene_backtest_rows,
        tracking_states,
    ))
}

fn collect_scoring_runtime_keys(rules_cache: &[CachedRule]) -> HashSet<String> {
    let programs = rules_cache
        .iter()
        .flat_map(CachedRule::expression_programs)
        .collect::<Vec<_>>();
    let cyq_chen_keys = cyq_chen_runtime_key_names();
    let injected_keys = (["ZHANG", "TOTAL_MV_YI", "S_RANK"])
        .iter()
        .copied()
        .chain(cyq_chen_keys)
        .collect::<Vec<_>>();

    collect_runtime_keys_from_expr_programs(
        &programs,
        RuntimeKeyCollectOptions {
            always_keys: &[],
            injected_keys: &injected_keys,
            aliases: &([]),
        },
    )
}

fn scoring_uses_similarity_rank(rules_cache: &[CachedRule]) -> bool {
    rules_cache
        .iter()
        .flat_map(CachedRule::expression_programs)
        .any(|program| expr_program_uses_runtime_key(program, "S_RANK"))
}

fn collect_scoring_used_cyq_chen_runtime_keys(rules_cache: &[CachedRule]) -> HashSet<String> {
    let programs = rules_cache
        .iter()
        .flat_map(CachedRule::expression_programs)
        .collect::<Vec<_>>();
    collect_used_cyq_chen_runtime_keys(&programs)
}

#[cfg(test)]
fn ensure_scoring_dependencies_ready(
    source_dir: &str,
    rules: &[CachedRule],
    used_chip_keys: &HashSet<String>,
    start_date: &str,
    end_date: &str,
    warmup_need: usize,
    ts_code: Option<&str>,
    adj_type: &str,
) -> Result<(), String> {
    let programs = rules
        .iter()
        .flat_map(CachedRule::expression_programs)
        .collect::<Vec<_>>();
    ensure_expression_dependencies_ready(
        source_dir,
        &programs,
        used_chip_keys,
        start_date,
        end_date,
        warmup_need,
        ts_code,
        adj_type,
    )
}

pub fn ensure_expression_dependencies_ready(
    source_dir: &str,
    programs: &[&crate::expr::parser::Stmts],
    used_chip_keys: &HashSet<String>,
    start_date: &str,
    end_date: &str,
    warmup_need: usize,
    ts_code: Option<&str>,
    adj_type: &str,
) -> Result<(), String> {
    if adj_type != "qfq" {
        return Ok(());
    }
    let uses_similarity = programs
        .iter()
        .any(|program| expr_program_uses_runtime_key(program, "S_RANK"));
    if used_chip_keys.is_empty() && !uses_similarity {
        return Ok(());
    }
    let source = crate::data::download_state::open_source_db_readonly(source_dir)?;
    let pending_chips = if used_chip_keys.is_empty() {
        Vec::new()
    } else {
        crate::data::download_state::load_pending_chip_repairs_for_model(&source, "chen")?
    };
    let pending_similarity = if uses_similarity {
        crate::data::download_state::load_pending_derived_rebuilds(&source)?
            .into_iter()
            .filter(|item| item.component == "similarity")
            .collect::<Vec<_>>()
    } else {
        Vec::new()
    };
    if pending_chips.is_empty() && pending_similarity.is_empty() {
        return Ok(());
    }
    let query_start = calc_query_start_date(source_dir, warmup_need, start_date)?;
    let need_rows = calc_query_need_rows(source_dir, warmup_need, start_date, end_date)?;
    let conn = duckdb::Connection::open_in_memory().map_err(|e| e.to_string())?;
    conn.execute_batch(&format!(
        "ATTACH '{}' AS source (READ_ONLY)",
        source_db_path(source_dir)
            .to_string_lossy()
            .replace('\'', "''")
    ))
    .map_err(|e| e.to_string())?;
    // 与正式加载一致：本次股票池、预热区间和停牌股票的尾部补足行都参与检查。
    conn.execute("CREATE TEMP TABLE scoring_inputs AS WITH ranked AS (
        SELECT ts_code, trade_date, ROW_NUMBER() OVER (PARTITION BY ts_code ORDER BY trade_date DESC) AS tail_index
        FROM source.stock_data WHERE adj_type='qfq' AND trade_date<=? AND (? IS NULL OR ts_code=?)
        AND ts_code IN (SELECT DISTINCT ts_code FROM source.stock_data WHERE adj_type='qfq' AND trade_date BETWEEN ? AND ?)
    ) SELECT ts_code, trade_date FROM ranked WHERE trade_date>=? OR tail_index<=?",
        duckdb::params![end_date, ts_code, ts_code, start_date, end_date, query_start, need_rows as i64])
        .map_err(|e| format!("读取评分实际输入日期失败: {e}"))?;
    for (alias, path, table) in [
        (
            "chips",
            crate::data::cyq_chen_db_path(source_dir),
            "cyq_chen_snapshot",
        ),
        (
            "similarity",
            crate::data::similarity_db_path(source_dir),
            "strategy_trigger_similarity_summary",
        ),
    ] {
        if !path.exists()
            || (alias == "chips" && pending_chips.is_empty())
            || (alias == "similarity" && pending_similarity.is_empty())
        {
            continue;
        }
        conn.execute_batch(&format!(
            "ATTACH '{}' AS {alias} (READ_ONLY)",
            path.to_string_lossy().replace('\'', "''")
        ))
        .map_err(|e| e.to_string())?;
        let exists: bool = conn.query_row("SELECT EXISTS(SELECT 1 FROM information_schema.tables WHERE table_catalog=? AND table_name=?)", [alias, table], |row| row.get(0)).map_err(|e| e.to_string())?;
        if !exists
            || (alias == "similarity"
                && !crate::data::similarity_algorithm_is_current(&conn, alias)?)
        {
            continue;
        }
        if alias == "chips" {
            let has_start: bool = source.query_row("SELECT EXISTS(SELECT 1 FROM information_schema.columns WHERE table_name='pending_chip_repair' AND column_name='start_date')", [], |row| row.get(0)).map_err(|e| e.to_string())?;
            let has_model_start: bool = source.query_row("SELECT EXISTS(SELECT 1 FROM information_schema.columns WHERE table_name='pending_chip_repair' AND column_name='chen_start_date')", [], |row| row.get(0)).map_err(|e| e.to_string())?;
            for code in &pending_chips {
                let changed_start: String = if has_model_start {
                    source.query_row("SELECT COALESCE(chen_start_date, '00000000') FROM pending_chip_repair WHERE ts_code=?", [code], |row| row.get(0)).map_err(|e| e.to_string())?
                } else if has_start {
                    source.query_row("SELECT COALESCE(start_date, '00000000') FROM pending_chip_repair WHERE ts_code=?", [code], |row| row.get(0)).map_err(|e| e.to_string())?
                } else {
                    "00000000".to_string()
                };
                let affected: bool = conn.query_row("SELECT EXISTS(SELECT 1 FROM chips.cyq_chen_snapshot saved JOIN scoring_inputs input USING(ts_code, trade_date) WHERE saved.adj_type='qfq' AND saved.ts_code=? AND saved.trade_date>=?)", [code, &changed_start], |row| row.get(0)).map_err(|e| e.to_string())?;
                if affected {
                    return Err(format!(
                        "本次评分会读取 {code} 的待修复新筹码（变更起点 {changed_start}，00000000 表示旧记录起点未知），请先修复该股票的新筹码。"
                    ));
                }
            }
        } else {
            for pending in &pending_similarity {
                let affected: bool = conn.query_row("SELECT EXISTS(SELECT 1 FROM similarity.strategy_trigger_similarity_summary saved JOIN scoring_inputs input USING(ts_code, trade_date) WHERE saved.trade_date BETWEEN ? AND ?)", [&pending.start_date, &pending.end_date], |row| row.get(0)).map_err(|e| e.to_string())?;
                if affected {
                    return Err(format!(
                        "本次评分使用 S_RANK，实际输入与相似度待重算区间 {} 至 {} 重叠；请先使用不依赖 S_RANK 的策略重建所需评分及相似度。",
                        pending.start_date, pending.end_date
                    ));
                }
            }
        }
    }
    Ok(())
}

pub fn preview_scoring_runtime_warnings(
    source_dir: &str,
    strategy_path: Option<&str>,
    start_date: &str,
    end_date: &str,
) -> Result<Vec<String>, String> {
    let rules_cache = cache_rule_build(source_dir, strategy_path)?;
    let tracking = ScoringTrackingPlan::load(source_dir, strategy_path, end_date)?;
    let warmup_need = tracking.warmup_need(warmup_rows_estimate(source_dir, strategy_path)?)?;
    let mut used_cyq_chen_keys = collect_scoring_used_cyq_chen_runtime_keys(&rules_cache);
    let programs = rules_cache
        .iter()
        .flat_map(CachedRule::expression_programs)
        .chain(tracking.expressions())
        .collect::<Vec<_>>();
    used_cyq_chen_keys.extend(collect_used_cyq_chen_runtime_keys(&programs));
    ensure_expression_dependencies_ready(
        source_dir,
        &programs,
        &used_cyq_chen_keys,
        start_date,
        end_date,
        warmup_need,
        None,
        "qfq",
    )?;
    Ok(preview_optional_cyq_chen_injection_warnings(
        source_dir,
        start_date,
        end_date,
        warmup_need,
        &used_cyq_chen_keys,
    ))
}

fn scoring_stock_group_batch(
    worker_reader: &DataReader,
    adj_type: &str,
    score_start_date: &str,
    end_date: &str,
    query_start_date: &str,
    need_rows: usize,
    rules_cache: &[CachedRule],
    rule_scene_meta: &[RuleSceneMeta],
    scenes: &[ScoreScene],
    st_list: &HashSet<String>,
    total_share_map: &HashMap<String, f64>,
    cyq_chen_injector: &CyqChenFieldInjector,
    similarity_rank_injector: &SimilarityRankFieldInjector,
    uses_similarity_rank: bool,
    ts_group: &[String],
    memory_mode: ScoringMemoryMode,
    tracking: &ScoringTrackingPlan,
    check_stop: bool,
) -> Result<ScoreBatch, String> {
    let mut rows_map = worker_reader.load_batch(ts_group, adj_type, query_start_date, end_date)?;
    let mut group_batch = ScoreBatch::default();
    let mut stock_rows = Vec::with_capacity(ts_group.len());

    for ts_code in ts_group {
        if check_stop {
            lianghua_model::task::checkpoint()?;
        }
        let mut row = match rows_map.remove(ts_code.as_str()) {
            Some(r) => r,
            None => RowData {
                trade_dates: Vec::new(),
                cols: HashMap::new(),
            },
        };
        if row.trade_dates.len() < need_rows {
            let tail = worker_reader.load_one_tail_rows(ts_code, adj_type, end_date, need_rows)?;
            if !tail.trade_dates.is_empty() {
                row = tail;
            }
        }
        if row.trade_dates.is_empty() {
            continue;
        }
        stock_rows.push((ts_code.clone(), row));
    }

    let _ = cyq_chen_injector.inject_batch(&mut stock_rows);
    if uses_similarity_rank {
        similarity_rank_injector.inject_batch(&mut stock_rows)?;
    }

    for (ts_code, row) in stock_rows {
        if check_stop {
            lianghua_model::task::checkpoint()?;
        }
        let batch = (|mut row: RowData,
                      score_start_date: &str,
                      rules_cache: &[CachedRule],
                      rule_scene_meta: &[RuleSceneMeta],
                      scenes: &[ScoreScene],
                      ts_code: &str,
                      st_list: &HashSet<String>,
                      total_share_map: &HashMap<String, f64>,
                      memory_mode: ScoringMemoryMode|
         -> Result<ScoreBatch, String> {
            inject_stock_extra_fields(
                &mut row,
                ts_code,
                st_list.contains(ts_code),
                total_share_map.get(ts_code).copied(),
            )?;
            let (
                summary_rows,
                detail_rows,
                compact_rule_rows,
                scene_rows,
                scene_backtest_rows,
                tracking_states,
            ) = scoring_single_core(
                row,
                ts_code,
                score_start_date,
                rules_cache,
                rule_scene_meta,
                scenes,
                memory_mode,
                tracking,
            )?;

            Ok(ScoreBatch {
                summary_rows,
                detail_rows,
                compact_rule_rows,
                scene_rows,
                scene_backtest_rows,
                tracking_states,
            })
        })(
            row,
            score_start_date,
            rules_cache,
            rule_scene_meta,
            scenes,
            &ts_code,
            st_list,
            total_share_map,
            memory_mode,
        )?;
        group_batch.extend(batch);
    }
    Ok(group_batch)
}

// Shared by execution and the status page so only matching input generations are offered.
pub fn scoring_compute_resume_key(
    source_dir: &str,
    strategy_path: Option<&str>,
    adj_type: &str,
    start_date: &str,
    end_date: &str,
) -> Result<String, String> {
    // Bump the format tag when scoring semantics change without changing the strategy.
    let mut hash = DefaultHasher::new();
    (
        "score-compute-stage-v3-independent-tracking",
        adj_type,
        start_date,
        end_date,
    )
        .hash(&mut hash);
    std::fs::read_to_string(crate::data::resolve_strategy_path(
        source_dir,
        strategy_path,
    ))
    .map_err(|e| e.to_string())?
    .replace("\r\n", "\n")
    .hash(&mut hash);
    let mut inputs = std::fs::read_dir(source_dir)
        .map_err(|e| e.to_string())?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| e.to_string())?;
    inputs.sort_by_key(|entry| entry.file_name());
    for entry in inputs {
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if name.starts_with("scoring_result.db")
            || ![".db", ".db.wal", ".csv", ".toml"]
                .iter()
                .any(|suffix| name.ends_with(suffix))
        {
            continue;
        }
        let metadata = entry.metadata().map_err(|e| e.to_string())?;
        if !metadata.is_file() {
            continue;
        }
        name.hash(&mut hash);
        metadata.len().hash(&mut hash);
        metadata
            .modified()
            .map_err(|e| e.to_string())?
            .hash(&mut hash);
    }
    Ok(hash.finish().to_string())
}

pub fn scoring_all_to_db(
    source_dir: &str,
    strategy_path: Option<&str>,
    adj_type: &str,
    start_date: &str,
    end_date: &str,
    progress_cb: Option<&DownloadProgressCallback<'_>>,
) -> Result<ScoringRunProfile, String> {
    let sort_settings = load_ranking_sort_settings(source_dir)?;
    crate::data::download_state::ensure_stock_data_ready_for_derived(source_dir)?;
    if !ranking_sort_indicators(source_dir)?
        .iter()
        .any(|indicator| indicator.eq_ignore_ascii_case(&sort_settings.indicator))
    {
        return Err(format!(
            "原始行情库中没有总榜同分指标 {}，请在计算设置中选择现有指标",
            sort_settings.indicator
        ));
    }
    let total_started_at = time::Instant::now();
    let out_db = result_db_path(source_dir);
    let init_result_db_started_at = time::Instant::now();
    init_result_db(&out_db)?;
    let init_result_db_ms = init_result_db_started_at.elapsed().as_millis() as u64;
    emit_scoring_progress(
        progress_cb,
        "score_prepare",
        0,
        0,
        "结果库初始化完成，正在准备评分数据。",
    );

    let prepare_started_at = time::Instant::now();
    let st_list = load_st_list(source_dir)?;
    let total_share_map = load_total_share_map(source_dir).unwrap_or_default();
    let rules_cache = cache_rule_build(source_dir, strategy_path)?;
    let tracking = ScoringTrackingPlan::load(source_dir, strategy_path, end_date)?;
    let warmup_need = tracking.warmup_need(warmup_rows_estimate(source_dir, strategy_path)?)?;
    let query_start_date = calc_query_start_date(source_dir, warmup_need, start_date)?;
    let need_rows = calc_query_need_rows(source_dir, warmup_need, start_date, end_date)?;
    let mut used_cyq_chen_keys = collect_scoring_used_cyq_chen_runtime_keys(&rules_cache);
    let programs = rules_cache
        .iter()
        .flat_map(CachedRule::expression_programs)
        .chain(tracking.expressions())
        .collect::<Vec<_>>();
    used_cyq_chen_keys.extend(collect_used_cyq_chen_runtime_keys(&programs));
    ensure_expression_dependencies_ready(
        source_dir,
        &programs,
        &used_cyq_chen_keys,
        start_date,
        end_date,
        warmup_need,
        None,
        adj_type,
    )?;
    let uses_similarity_rank = scoring_uses_similarity_rank(&rules_cache)
        || tracking
            .expressions()
            .iter()
            .any(|program| expr_program_uses_runtime_key(program, "S_RANK"));
    let warnings = preview_optional_cyq_chen_injection_warnings(
        source_dir,
        start_date,
        end_date,
        warmup_need,
        &used_cyq_chen_keys,
    );
    let mut required_runtime_keys = collect_scoring_runtime_keys(&rules_cache);
    required_runtime_keys.extend(tracking.runtime_keys());
    let dr = DataReader::new_with_runtime_keys(source_dir, &required_runtime_keys)?;
    let tc_list = DataReader::list_ts_code(&dr, adj_type, start_date, end_date)?;
    let mut rule_scene_meta: Vec<RuleSceneMeta> =
        ScoreRule::load_rules_with_strategy_path(source_dir, strategy_path)?
            .into_iter()
            .map(|rule| RuleSceneMeta {
                scene_name: rule.scene_name,
                stage: rule.stage,
            })
            .collect();
    tracking.extend_scene_meta(&mut rule_scene_meta);
    let scenes = ScoreScene::load_scenes_with_strategy_path(source_dir, strategy_path)?;
    let prepare_ms = prepare_started_at.elapsed().as_millis() as u64;

    let out_db_path = out_db
        .to_str()
        .ok_or_else(|| "结果数据库路径不是有效UTF-8".to_string())?;
    let source_db = source_db_path(source_dir);
    let source_db_path = source_db
        .to_str()
        .ok_or_else(|| "原始数据库路径不是有效UTF-8".to_string())?;

    let strategy_snapshot = std::fs::read_to_string(crate::data::resolve_strategy_path(
        source_dir,
        strategy_path,
    ))
    .map_err(|e| format!("读取评分策略快照失败:{e}"))?
    .replace("\r\n", "\n");
    let compute_resume_key =
        || scoring_compute_resume_key(source_dir, strategy_path, adj_type, start_date, end_date);
    let resume_key = compute_resume_key()?;
    let resume = score_compute_checkpoint_matches(out_db_path, &resume_key)?;
    let tracking_calendar = serde_json::to_string(&tracking.calendar).map_err(|e| e.to_string())?;
    let queue_memory = lianghua_model::resource::ByteBudget::new(32, 256 << 20);
    let (tx, rx) = sync_channel(2);
    let abort_tx = tx.clone();
    let db_path = out_db_path.to_string();
    let source_db_path = source_db_path.to_string();
    let adj_type_owned = adj_type.to_string();
    let start_date_owned = start_date.to_string();
    let end_date_owned = end_date.to_string();
    let (progress_tx, progress_rx) = channel();
    let writer_handle = thread::spawn(move || {
        let writer_progress = move |progress| {
            let _ = progress_tx.send(progress);
        };
        write_score_batches_from_channel(
            &db_path,
            Some(&source_db_path),
            &adj_type_owned,
            TieBreakWay::Indicator(sort_settings),
            &start_date_owned,
            &end_date_owned,
            rx,
            Some(&writer_progress),
        )
    });

    tx.send(ScoreWriteMessage::Begin {
        resume_key: resume_key.clone(),
        resume,
    })
    .map_err(|e| format!("发送评分阶段状态失败:{e}"))?;
    let compute_started_at = time::Instant::now();
    let compute_result = if resume {
        emit_scoring_progress(
            progress_cb,
            "score_write",
            0,
            0,
            "发现已提交的评分、触发计算断点，跳过逐股重算，直接继续排名。",
        );
        Ok(())
    } else {
        tx.send(ScoreWriteMessage::StrategySnapshot(strategy_snapshot))
            .map_err(|e| format!("发送评分策略快照失败:{e}"))?;
        tx.send(ScoreWriteMessage::TrackingCalendar(tracking_calendar))
            .map_err(|e| format!("发送跟踪日历失败:{e}"))?;
        let progress_counter = Mutex::new(0_usize);
        let total_stock_count = tc_list.len();
        emit_scoring_progress(
            progress_cb,
            "score_compute",
            0,
            total_stock_count,
            format!("评分数据准备完成，开始计算 {total_stock_count} 只股票。"),
        );
        let group_size = lianghua_model::resource::ResourcePlan::detect().batch(
            need_rows
                .max(1)
                .saturating_mul((rules_cache.len() + 8).saturating_mul(64)),
            128,
        );
        let worker_sources = Mutex::new((
            dr,
            CyqChenFieldInjector::new(source_dir, &used_cyq_chen_keys),
            SimilarityRankFieldInjector::new(source_dir, uses_similarity_rank),
        ));
        let compute_pool = crate::data::resource::compute_pool(128 << 20)?;
        let compute_result = compute_pool.install(|| {
            tc_list.par_chunks(group_size).try_for_each_init(
                || -> Result<_, String> {
                    let sources = worker_sources.lock().map_err(|e| e.to_string())?;
                    Ok((
                        tx.clone(),
                        sources.0.try_clone()?,
                        sources.1.try_clone()?,
                        sources.2.try_clone()?,
                    ))
                },
                |worker, ts_group| -> Result<(), String> {
                    lianghua_model::task::checkpoint()?;
                    let (sender, worker_reader, cyq_chen_injector, similarity_rank_injector) =
                        worker.as_ref().map_err(Clone::clone)?;
                    let batch = scoring_stock_group_batch(
                        worker_reader,
                        adj_type,
                        start_date,
                        end_date,
                        &query_start_date,
                        need_rows,
                        &rules_cache,
                        &rule_scene_meta,
                        &scenes,
                        &st_list,
                        &total_share_map,
                        cyq_chen_injector,
                        similarity_rank_injector,
                        uses_similarity_rank,
                        ts_group,
                        ScoringMemoryMode::All,
                        &tracking,
                        true,
                    )?;
                    let queue_permit = queue_memory.acquire(batch.memory_bytes() as u64)?;
                    sender
                        .send(ScoreWriteMessage::BudgetedBatch(batch, queue_permit))
                        .map_err(|e| format!("发送评分批次失败:{e}"))?;
                    let mut processed = progress_counter.lock().expect("评分进度锁被污染");
                    *processed += ts_group.len();
                    let processed = *processed;
                    emit_scoring_progress(
                        progress_cb,
                        "score_compute",
                        processed,
                        total_stock_count,
                        format!("已完成 {processed}/{total_stock_count} 只股票评分。"),
                    );
                    Ok(())
                },
            )
        });
        drop(worker_sources);
        compute_result
    };
    let compute_result = compute_result.and_then(|()| {
        tracking.ensure_unchanged(source_dir)?;
        if compute_resume_key()? != resume_key {
            return Err("计算期间行情或策略发生变化，评分断点未确认，请重新计算".into());
        }
        Ok(())
    });
    let compute_and_send_batches_ms = compute_started_at.elapsed().as_millis() as u64;
    emit_scoring_progress(
        progress_cb,
        "score_write",
        0,
        0,
        "评分计算完成，正在等待剩余批次写入，随后计算排名。",
    );

    if let Err(err) = &compute_result {
        let _ = abort_tx.send(ScoreWriteMessage::Abort(err.clone()));
    } else {
        tx.send(ScoreWriteMessage::Finish)
            .map_err(|e| format!("确认评分计算完成失败:{e}"))?;
    }
    drop(abort_tx);
    drop(tx);

    for progress in progress_rx {
        if let Some(cb) = progress_cb {
            cb(progress);
        }
    }
    let writer_result = match writer_handle.join() {
        Ok(result) => result,
        Err(_) => Err("结果库写线程异常退出".to_string()),
    };

    compute_result?;
    let writer = writer_result?;

    let profile = ScoringRunProfile {
        total_ms: total_started_at.elapsed().as_millis() as u64,
        init_result_db_ms,
        prepare_ms,
        compute_and_send_batches_ms,
        stock_count: tc_list.len(),
        writer,
        warnings,
        rule_names: rules_cache
            .iter()
            .map(|rule| rule.name.clone())
            .chain(tracking.score_rule_names())
            .collect(),
    };
    (|profile: &ScoringRunProfile| {
        println!(
            "排名计算耗时: 总计={}；初始化={}；准备={}；评分={}；写库={}",
            format_elapsed_ms(profile.total_ms),
            format_elapsed_ms(profile.init_result_db_ms),
            format_elapsed_ms(profile.prepare_ms),
            format_elapsed_ms(profile.compute_and_send_batches_ms),
            format_elapsed_ms(profile.writer.total_ms),
        );
        println!(
            "写库明细: 删索引={}；附加原始库={}；删旧数据={}；接收+写入批次(含等待)={}；场景排名={}；总榜排名写入={}；最终落盘={}；提交={}；卸载原始库={}；建索引={}；批次={}",
            format_elapsed_ms(profile.writer.drop_indexes_ms),
            profile
                .writer
                .attach_source_db_ms
                .map(format_elapsed_ms)
                .unwrap_or_else(|| "-".to_string()),
            format_elapsed_ms(profile.writer.delete_range_ms),
            format_elapsed_ms(profile.writer.receive_and_append_batches_ms),
            format_elapsed_ms(profile.writer.scene_rank_ms),
            format_elapsed_ms(profile.writer.summary_rank_ms),
            format_elapsed_ms(profile.writer.checkpoint_ms),
            format_elapsed_ms(profile.writer.commit_ms),
            profile
                .writer
                .detach_source_db_ms
                .map(format_elapsed_ms)
                .unwrap_or_else(|| "-".to_string()),
            format_elapsed_ms(profile.writer.recreate_indexes_ms),
            profile.writer.batch_count,
        );
    })(&profile);
    if adj_type == "qfq" {
        let tracking_inputs_unchanged = tracking.ensure_unchanged(source_dir).is_ok();
        crate::data::download_state::clear_pending_derived_rebuild(
            source_dir, "ranking", start_date, end_date,
        )?;
        if tracking_inputs_unchanged {
            tracking.refresh_stamp_after_maintenance(source_dir)?;
        }
    }
    Ok(profile)
}

pub fn scoring_all_to_memory(
    source_dir: &str,
    strategy_path: Option<&str>,
    adj_type: &str,
    start_date: &str,
    end_date: &str,
) -> Result<(ScoreBatch, ScoringRunProfile), String> {
    scoring_all_to_memory_with_mode(
        source_dir,
        strategy_path,
        adj_type,
        start_date,
        end_date,
        ScoringMemoryMode::All,
        None,
    )
}

pub fn scoring_all_to_memory_with_mode(
    source_dir: &str,
    strategy_path: Option<&str>,
    adj_type: &str,
    start_date: &str,
    end_date: &str,
    memory_mode: ScoringMemoryMode,
    progress: Option<&(dyn Fn(usize, usize) -> Result<(), String> + Sync)>,
) -> Result<(ScoreBatch, ScoringRunProfile), String> {
    crate::data::download_state::ensure_stock_data_ready_for_derived(source_dir)?;
    let total_started_at = time::Instant::now();
    let prepare_started_at = time::Instant::now();
    let st_list = load_st_list(source_dir)?;
    let total_share_map = load_total_share_map(source_dir).unwrap_or_default();
    let rules_cache = cache_rule_build(source_dir, strategy_path)?;
    let tracking = ScoringTrackingPlan::load(source_dir, strategy_path, end_date)?;
    let warmup_need = tracking.warmup_need(warmup_rows_estimate(source_dir, strategy_path)?)?;
    let query_start_date = calc_query_start_date(source_dir, warmup_need, start_date)?;
    let need_rows = calc_query_need_rows(source_dir, warmup_need, start_date, end_date)?;
    let mut used_cyq_chen_keys = collect_scoring_used_cyq_chen_runtime_keys(&rules_cache);
    let programs = rules_cache
        .iter()
        .flat_map(CachedRule::expression_programs)
        .chain(tracking.expressions())
        .collect::<Vec<_>>();
    used_cyq_chen_keys.extend(collect_used_cyq_chen_runtime_keys(&programs));
    ensure_expression_dependencies_ready(
        source_dir,
        &programs,
        &used_cyq_chen_keys,
        start_date,
        end_date,
        warmup_need,
        None,
        adj_type,
    )?;
    let uses_similarity_rank = scoring_uses_similarity_rank(&rules_cache)
        || tracking
            .expressions()
            .iter()
            .any(|program| expr_program_uses_runtime_key(program, "S_RANK"));
    let warnings = preview_optional_cyq_chen_injection_warnings(
        source_dir,
        start_date,
        end_date,
        warmup_need,
        &used_cyq_chen_keys,
    );
    let mut required_runtime_keys = collect_scoring_runtime_keys(&rules_cache);
    required_runtime_keys.extend(tracking.runtime_keys());
    let dr = DataReader::new_with_runtime_keys(source_dir, &required_runtime_keys)?;
    let tc_list = DataReader::list_ts_code(&dr, adj_type, start_date, end_date)?;
    let mut rule_scene_meta: Vec<RuleSceneMeta> =
        ScoreRule::load_rules_with_strategy_path(source_dir, strategy_path)?
            .into_iter()
            .map(|rule| RuleSceneMeta {
                scene_name: rule.scene_name,
                stage: rule.stage,
            })
            .collect();
    tracking.extend_scene_meta(&mut rule_scene_meta);
    let scenes = ScoreScene::load_scenes_with_strategy_path(source_dir, strategy_path)?;
    let prepare_ms = prepare_started_at.elapsed().as_millis() as u64;

    let compute_started_at = time::Instant::now();
    let progress_counter = Mutex::new(0_usize);
    if let Some(progress) = progress {
        progress(0, tc_list.len())?;
    }
    let group_size = lianghua_model::resource::ResourcePlan::detect().batch(
        need_rows
            .max(1)
            .saturating_mul((rules_cache.len() + 8).saturating_mul(64)),
        128,
    );
    let worker_sources = Mutex::new((
        dr,
        CyqChenFieldInjector::new(source_dir, &used_cyq_chen_keys),
        SimilarityRankFieldInjector::new(source_dir, uses_similarity_rank),
    ));
    let compute_pool = crate::data::resource::compute_pool(128 << 20)?;
    let batch = compute_pool.install(|| {
        tc_list
            .par_chunks(group_size)
            .map_init(
                || -> Result<_, String> {
                    let sources = worker_sources.lock().map_err(|e| e.to_string())?;
                    Ok((
                        sources.0.try_clone()?,
                        sources.1.try_clone()?,
                        sources.2.try_clone()?,
                    ))
                },
                |worker, ts_group| -> Result<ScoreBatch, String> {
                    let (worker_reader, cyq_chen_injector, similarity_rank_injector) =
                        worker.as_ref().map_err(Clone::clone)?;
                    let batch = scoring_stock_group_batch(
                        worker_reader,
                        adj_type,
                        start_date,
                        end_date,
                        &query_start_date,
                        need_rows,
                        &rules_cache,
                        &rule_scene_meta,
                        &scenes,
                        &st_list,
                        &total_share_map,
                        cyq_chen_injector,
                        similarity_rank_injector,
                        uses_similarity_rank,
                        ts_group,
                        memory_mode,
                        &tracking,
                        false,
                    )?;
                    if let Some(progress) = progress {
                        let mut finished =
                            progress_counter.lock().map_err(|_| "评分进度锁已损坏")?;
                        *finished += ts_group.len();
                        progress(*finished, tc_list.len())?;
                    }
                    Ok(batch)
                },
            )
            .try_reduce(ScoreBatch::default, |mut left, right| {
                left.extend(right);
                Ok(left)
            })
    })?;
    drop(worker_sources);
    let compute_and_send_batches_ms = compute_started_at.elapsed().as_millis() as u64;

    let batch_count = tc_list.len().div_ceil(group_size);

    let mut batch = batch;
    if !batch.summary_rows.is_empty() {
        rank_summary_rows_preserving_order(
            &mut batch.summary_rows,
            source_dir,
            adj_type,
            &load_ranking_sort_settings(source_dir)?,
        )?;
        if !matches!(memory_mode, ScoringMemoryMode::RuleBacktest) {
            batch.summary_rows.sort_unstable_by(|a, b| {
                a.trade_date
                    .cmp(&b.trade_date)
                    .then_with(|| a.rank.cmp(&b.rank))
            });
        }
    }
    if !batch.scene_rows.is_empty() {
        rank_scene_rows(&mut batch.scene_rows);
    }

    tracking.ensure_unchanged(source_dir)?;
    let profile = ScoringRunProfile {
        total_ms: total_started_at.elapsed().as_millis() as u64,
        init_result_db_ms: 0,
        prepare_ms,
        compute_and_send_batches_ms,
        stock_count: tc_list.len(),
        writer: ScoreWriteProfile {
            batch_count,
            ..ScoreWriteProfile::default()
        },
        warnings,
        rule_names: rules_cache
            .iter()
            .map(|rule| rule.name.clone())
            .chain(tracking.score_rule_names())
            .collect(),
    };
    Ok((batch, profile))
}

pub fn scoring_single_period(
    source_dir: &str,
    strategy_path: Option<&str>,
    ts_code: &str,
    adj_type: &str,
    start_date: &str,
    end_date: &str,
) -> Result<(Vec<ScoreSummary>, Vec<ScoreDetails>, Vec<SceneDetails>), String> {
    let st_list = load_st_list(source_dir)?;
    let total_share_map = load_total_share_map(source_dir).unwrap_or_default();
    let rules_cache = cache_rule_build(source_dir, strategy_path)?;
    let tracking = ScoringTrackingPlan::load(source_dir, strategy_path, end_date)?;
    let warmup_need = tracking.warmup_need(warmup_rows_estimate(source_dir, strategy_path)?)?;
    let query_start_date = calc_query_start_date(source_dir, warmup_need, start_date)?;
    let need_rows = calc_query_need_rows(source_dir, warmup_need, start_date, end_date)?;
    let mut used_cyq_chen_keys = collect_scoring_used_cyq_chen_runtime_keys(&rules_cache);
    let programs = rules_cache
        .iter()
        .flat_map(CachedRule::expression_programs)
        .chain(tracking.expressions())
        .collect::<Vec<_>>();
    used_cyq_chen_keys.extend(collect_used_cyq_chen_runtime_keys(&programs));
    ensure_expression_dependencies_ready(
        source_dir,
        &programs,
        &used_cyq_chen_keys,
        start_date,
        end_date,
        warmup_need,
        Some(ts_code),
        adj_type,
    )?;
    let uses_similarity_rank = scoring_uses_similarity_rank(&rules_cache)
        || tracking
            .expressions()
            .iter()
            .any(|program| expr_program_uses_runtime_key(program, "S_RANK"));
    let mut required_runtime_keys = collect_scoring_runtime_keys(&rules_cache);
    required_runtime_keys.extend(tracking.runtime_keys());
    let dr = DataReader::new_with_runtime_keys(source_dir, &required_runtime_keys)?;

    let mut row_data = DataReader::load_one(&dr, ts_code, adj_type, &query_start_date, end_date)?;
    if row_data.trade_dates.len() < need_rows {
        let tail = DataReader::load_one_tail_rows(&dr, ts_code, adj_type, end_date, need_rows)?;
        if !tail.trade_dates.is_empty() {
            row_data = tail;
        }
    }
    let _ =
        inject_optional_cyq_chen_fields(&mut row_data, source_dir, ts_code, &used_cyq_chen_keys);
    if uses_similarity_rank {
        SimilarityRankFieldInjector::new(source_dir, true).inject(&mut row_data, ts_code)?;
    }
    inject_stock_extra_fields(
        &mut row_data,
        ts_code,
        st_list.contains(ts_code),
        total_share_map.get(ts_code).copied(),
    )?;
    let mut rule_scene_meta: Vec<RuleSceneMeta> =
        ScoreRule::load_rules_with_strategy_path(source_dir, strategy_path)?
            .into_iter()
            .map(|rule| RuleSceneMeta {
                scene_name: rule.scene_name,
                stage: rule.stage,
            })
            .collect();
    tracking.extend_scene_meta(&mut rule_scene_meta);
    let scenes = ScoreScene::load_scenes_with_strategy_path(source_dir, strategy_path)?;
    let (summary, details, _, scenes, _, _) = scoring_single_core(
        row_data,
        ts_code,
        start_date,
        &rules_cache,
        &rule_scene_meta,
        &scenes,
        ScoringMemoryMode::All,
        &tracking,
    )?;
    tracking.ensure_unchanged(source_dir)?;
    Ok((summary, details, scenes))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        data::{RuleTag, collect_assigned_names_from_expr_program},
        expr::parser::{Parser, lex_all},
    };

    fn cached_rule(name: &str, expression: &str) -> CachedRule {
        let tokens = lex_all(expression);
        let mut parser = Parser::new(tokens);
        let when_ast = parser.parse_main().expect("expression should parse");
        let assigned_names = collect_assigned_names_from_expr_program(&when_ast);

        CachedRule {
            name: name.to_string(),
            tag: RuleTag::Normal,
            score_src: expression.to_string(),
            score_ast: when_ast,
            assigned_names,
        }
    }

    #[test]
    fn in_memory_rank_matches_production_tiebreak_without_reordering_rows() {
        let directory = std::env::temp_dir().join(format!(
            "lianghua-memory-rank-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&directory).unwrap();
        let source = duckdb::Connection::open(source_db_path(directory.to_str().unwrap())).unwrap();
        source.execute_batch("CREATE TABLE stock_data(ts_code VARCHAR, trade_date VARCHAR, adj_type VARCHAR, j DOUBLE);
            INSERT INTO stock_data VALUES ('A','20260105','qfq',9),('B','20260105','qfq',1),('C','20260105','qfq',NULL),('D','20260105','qfq',1),('A','20260106','qfq',9),('B','20260106','qfq',1),('A','20260105','hfq',-10)").unwrap();
        source.execute_batch("INSERT INTO stock_data SELECT ts_code, strftime(DATE '2026-02-01' + CAST(i AS INTEGER), '%Y%m%d'), adj_type, j FROM stock_data, range(65) AS days(i) WHERE trade_date='20260105'").unwrap();
        source
            .execute_batch(
                "ALTER TABLE stock_data ADD COLUMN custom_indicator DOUBLE;
            UPDATE stock_data SET custom_indicator = j * 2",
            )
            .unwrap();
        drop(source);
        let mut rows = [
            ("C", "20260105", 5.0),
            ("A", "20260105", 5.0),
            ("B", "20260105", 5.0),
            ("D", "20260105", 5.0),
            ("A", "20260106", 6.0),
            ("B", "20260106", 5.0),
        ]
        .into_iter()
        .map(|(code, date, score)| ScoreSummary {
            ts_code: code.into(),
            trade_date: date.into(),
            total_score: score,
            rank: None,
        })
        .collect::<Vec<_>>();
        rank_summary_rows_preserving_order(
            &mut rows,
            directory.to_str().unwrap(),
            "qfq",
            &Default::default(),
        )
        .unwrap();
        assert_eq!(
            rows.iter()
                .map(|row| (
                    row.ts_code.as_str(),
                    row.trade_date.as_str(),
                    row.rank.unwrap()
                ))
                .collect::<Vec<_>>(),
            vec![
                ("C", "20260105", 4),
                ("A", "20260105", 3),
                ("B", "20260105", 1),
                ("D", "20260105", 2),
                ("A", "20260106", 1),
                ("B", "20260106", 2)
            ]
        );
        // Cross multiple date-block boundaries and compare every rank against production.
        let source = crate::data::open_db_readonly(
            source_db_path(directory.to_str().unwrap())
                .to_str()
                .unwrap(),
        )
        .unwrap();
        rows.extend(source.prepare("SELECT ts_code, trade_date FROM stock_data WHERE adj_type='qfq' AND trade_date>='20260201' ORDER BY trade_date DESC, ts_code DESC").unwrap().query_map([], |row| Ok(ScoreSummary {
            ts_code: row.get(0)?, trade_date: row.get(1)?, total_score: 5.0, rank: None,
        })).unwrap().collect::<Result<Vec<_>,_>>().unwrap());
        drop(source);
        let original_order = rows
            .iter()
            .map(|row| (row.ts_code.clone(), row.trade_date.clone(), row.total_score))
            .collect::<Vec<_>>();
        let source_dir = directory.to_str().unwrap();
        let settings = RankingSortSettings {
            indicator: "custom_indicator".into(),
            descending: true,
        };
        crate::data::scoring_store::save_ranking_sort_settings(source_dir, &settings).unwrap();
        assert_eq!(load_ranking_sort_settings(source_dir).unwrap(), settings);
        rank_summary_rows_preserving_order(&mut rows, source_dir, "qfq", &settings).unwrap();
        assert_eq!(
            rows[..6]
                .iter()
                .map(|row| row.rank.unwrap())
                .collect::<Vec<_>>(),
            [4, 1, 2, 3, 1, 2],
        );
        assert!(rows.iter().zip(&original_order).all(|(row, original)| (
            &row.ts_code,
            &row.trade_date,
            row.total_score
        ) == (
            &original.0,
            &original.1,
            original.2
        )));
        let result_path = directory.join("comparison.db");
        let saved = duckdb::Connection::open(&result_path).unwrap();
        saved.execute_batch("CREATE TABLE score_summary(ts_code VARCHAR, trade_date VARCHAR, total_score DOUBLE, rank INTEGER)").unwrap();
        for row in &rows {
            saved
                .execute(
                    "INSERT INTO score_summary VALUES (?, ?, ?, NULL)",
                    duckdb::params![row.ts_code, row.trade_date, row.total_score],
                )
                .unwrap();
        }
        drop(saved);
        crate::data::scoring_store::build_rank_tiebreak(
            result_path.to_str().unwrap(),
            source_db_path(directory.to_str().unwrap())
                .to_str()
                .unwrap(),
            "qfq",
            TieBreakWay::Indicator(settings),
        )
        .unwrap();
        let saved = duckdb::Connection::open(&result_path).unwrap();
        for row in &rows {
            let stored: i64 = saved
                .query_row(
                    "SELECT rank FROM score_summary WHERE ts_code = ? AND trade_date = ?",
                    duckdb::params![row.ts_code, row.trade_date],
                    |item| item.get(0),
                )
                .unwrap();
            assert_eq!(row.rank, Some(stored));
        }
        drop(saved);
        std::fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn dependency_gate_only_blocks_saved_inputs_in_the_actual_stock_and_date_scope() {
        let directory = std::env::temp_dir().join(format!(
            "lianghua-scoring-scope-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&directory).unwrap();
        let path = directory.to_str().unwrap();
        std::fs::write(
            directory.join("trade_calendar.csv"),
            "cal_date\n20260105\n20260106\n20260107\n20260108\n20260109\n",
        )
        .unwrap();
        let source = duckdb::Connection::open(source_db_path(path)).unwrap();
        source.execute_batch("CREATE TABLE stock_data(ts_code VARCHAR, trade_date VARCHAR, adj_type VARCHAR);
            INSERT INTO stock_data VALUES ('A','20260105','qfq'),('A','20260109','qfq'),('B','20260109','qfq');
            CREATE TABLE pending_derived_rebuild(component VARCHAR, start_date VARCHAR, end_date VARCHAR);
            INSERT INTO pending_derived_rebuild VALUES ('similarity','20260105','20260105');
            CREATE TABLE pending_chip_repair(ts_code VARCHAR PRIMARY KEY, start_date VARCHAR);
            INSERT INTO pending_chip_repair VALUES ('A','20260109')").unwrap();
        drop(source);
        let saved = duckdb::Connection::open(crate::data::similarity_db_path(path)).unwrap();
        saved.execute_batch("CREATE TABLE strategy_trigger_similarity_summary(ts_code VARCHAR, trade_date VARCHAR, rank INTEGER);
            INSERT INTO strategy_trigger_similarity_summary VALUES ('A','20260105',1),('A','20260109',1)").unwrap();
        saved.execute_batch("CREATE TABLE strategy_trigger_similarity_active_config(id INTEGER, algorithm_version VARCHAR)").unwrap();
        saved
            .execute(
                "INSERT INTO strategy_trigger_similarity_active_config VALUES (1, ?)",
                [crate::data::SIMILARITY_ALGORITHM_VERSION],
            )
            .unwrap();
        drop(saved);
        let saved = duckdb::Connection::open(crate::data::cyq_chen_db_path(path)).unwrap();
        saved.execute_batch("CREATE TABLE cyq_chen_snapshot(ts_code VARCHAR, trade_date VARCHAR, adj_type VARCHAR);
            INSERT INTO cyq_chen_snapshot VALUES ('A','20260105','qfq'),('A','20260109','qfq')").unwrap();
        drop(saved);
        let rules = vec![cached_rule("similarity", "S_RANK > 0")];
        // 不读取早期日期不会受早期欠账影响；停牌预热回退到该日期时仍阻止。
        ensure_scoring_dependencies_ready(
            path,
            &rules,
            &HashSet::new(),
            "20260109",
            "20260109",
            0,
            Some("A"),
            "qfq",
        )
        .unwrap();
        assert!(
            ensure_scoring_dependencies_ready(
                path,
                &rules,
                &HashSet::new(),
                "20260109",
                "20260109",
                1,
                Some("A"),
                "qfq"
            )
            .unwrap_err()
            .contains("S_RANK")
        );
        let chip_keys = HashSet::from(["CYQ_TPR".to_string()]);
        ensure_scoring_dependencies_ready(
            path,
            &[],
            &chip_keys,
            "20260105",
            "20260105",
            0,
            Some("A"),
            "qfq",
        )
        .unwrap();
        ensure_scoring_dependencies_ready(
            path,
            &[],
            &chip_keys,
            "20260109",
            "20260109",
            0,
            Some("B"),
            "qfq",
        )
        .unwrap();
        assert!(
            ensure_scoring_dependencies_ready(
                path,
                &[],
                &chip_keys,
                "20260109",
                "20260109",
                0,
                Some("A"),
                "qfq"
            )
            .unwrap_err()
            .contains("新筹码")
        );
        let source = duckdb::Connection::open(source_db_path(path)).unwrap();
        source.execute_batch("ALTER TABLE pending_chip_repair ADD COLUMN chen_start_date VARCHAR; UPDATE pending_chip_repair SET chen_start_date='20260110'").unwrap();
        drop(source);
        // 新模型已经修好的早期数据，不继承旧模型更早的欠账。
        ensure_scoring_dependencies_ready(
            path,
            &[],
            &chip_keys,
            "20260109",
            "20260109",
            0,
            Some("A"),
            "qfq",
        )
        .unwrap();
        let source = duckdb::Connection::open(source_db_path(path)).unwrap();
        source
            .execute(
                "UPDATE pending_chip_repair SET chen_start_date='20260109'",
                [],
            )
            .unwrap();
        drop(source);
        // 缺结果沿用空值注入；并非读取失效的旧值。
        let saved = duckdb::Connection::open(crate::data::cyq_chen_db_path(path)).unwrap();
        saved
            .execute(
                "DELETE FROM cyq_chen_snapshot WHERE trade_date='20260109'",
                [],
            )
            .unwrap();
        drop(saved);
        ensure_scoring_dependencies_ready(
            path,
            &[],
            &chip_keys,
            "20260109",
            "20260109",
            0,
            Some("A"),
            "qfq",
        )
        .unwrap();
        std::fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn scoring_runtime_key_collection_skips_injected_fields() {
        let rules = vec![cached_rule(
            "rule_a",
            "M := MA(C, 5); M > MY_SCORE_IND AND ZHANG > 0 AND TOTAL_MV_YI <= 300 AND S_RANK <= 100 AND CYQ_TPR > 0.6",
        )];

        let keys = collect_scoring_runtime_keys(&rules);

        for required_key in ["C", "MY_SCORE_IND"] {
            assert!(keys.contains(required_key), "missing {required_key}");
        }
        assert!(!keys.contains("TOTAL_MV"));
        for injected_key in ["ZHANG", "TOTAL_MV_YI", "S_RANK", "CYQ_TPR"] {
            assert!(!keys.contains(injected_key), "unexpected {injected_key}");
        }
        assert!(!keys.contains("O"));
    }
}
