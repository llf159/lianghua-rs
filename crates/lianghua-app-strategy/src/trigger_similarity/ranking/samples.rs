use crate::trigger_similarity::*;

use super::*;
#[cfg(test)]
use crate::trigger_similarity::channel::indicator_channel_groups;
use crate::trigger_similarity::channel::{
    build_channel_fingerprint, build_chip_fingerprint_soa, build_indicator_fingerprint_soa,
    build_price_volume_fingerprint_soa, market_category_features,
};
use crate::trigger_similarity::fingerprint::{
    build_trigger_fingerprint, get_temporal_kernel_weights,
};
#[cfg(test)]
use crate::trigger_similarity::load::has_chip_snapshot_table;
use crate::trigger_similarity::load::{
    StockBatchRange, load_chip_series_arrow, load_market_series_arrow, load_rule_series_arrow,
    prepare_stock_batch_table,
};
use crate::trigger_similarity::sample::{
    OutcomeSummarySample, build_outcome_from_series, summarize_outcomes, window_dates_for_anchor,
};
use duckdb::Connection;
use duckdb::params;
use rayon::prelude::*;
use std::cmp::Ordering;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::OnceLock;

#[cfg(test)]
#[allow(clippy::too_many_arguments)]
pub(in crate::trigger_similarity) fn build_ranking_samples_for_chunk(
    conn: &Connection,
    anchors: Vec<Anchor>,
    schema: &MarketSchema,
    all_trade_dates: &[String],
    environment_fingerprints: &HashMap<String, Arc<ChannelFingerprint>>,
    benchmark_rows: &HashMap<String, BenchmarkObservation>,
    board_mv_benchmarks: Option<&HashMap<String, BoardMvDayBenchmark>>,
    pool_segments: usize,
    outcome_trade_days: usize,
    target_trade_date: &str,
    include_outcome: bool,
    progress: Option<(&str, usize, usize)>,
    rule_catalog: &mut RuleCatalog,
) -> Result<Vec<RankingSample>, String> {
    let has_chip_table = has_chip_snapshot_table(conn);
    let indicator_groups = indicator_channel_groups(&schema.indicator_columns);
    build_ranking_samples_for_stock_batch(
        conn,
        anchors,
        schema,
        &indicator_groups,
        has_chip_table,
        all_trade_dates,
        environment_fingerprints,
        benchmark_rows,
        board_mv_benchmarks,
        pool_segments,
        outcome_trade_days,
        target_trade_date,
        include_outcome,
        None,
        progress,
        rule_catalog,
    )
}

#[allow(clippy::too_many_arguments)]
pub(in crate::trigger_similarity) fn build_ranking_samples_for_stock_batch(
    conn: &Connection,
    anchors: Vec<Anchor>,
    schema: &MarketSchema,
    indicator_groups: &[u8],
    has_chip_table: bool,
    all_trade_dates: &[String],
    environment_fingerprints: &HashMap<String, Arc<ChannelFingerprint>>,
    benchmark_rows: &HashMap<String, BenchmarkObservation>,
    board_mv_benchmarks: Option<&HashMap<String, BoardMvDayBenchmark>>,
    pool_segments: usize,
    outcome_trade_days: usize,
    target_trade_date: &str,
    include_outcome: bool,
    uniform_date_range: Option<(&str, &str)>,
    progress: Option<(&str, usize, usize)>,
    rule_catalog: &mut RuleCatalog,
) -> Result<Vec<RankingSample>, String> {
    if anchors.is_empty() {
        return Ok(Vec::new());
    }
    lianghua_model::task::checkpoint()?;
    if uniform_date_range.is_none() {
        let mut stock_bounds = HashMap::<&str, (&str, &str)>::new();
        for anchor in &anchors {
            stock_bounds
                .entry(anchor.ts_code.as_str())
                .and_modify(|(min_s, max_e)| {
                    if anchor.start_trade_date.as_str() < *min_s {
                        *min_s = anchor.start_trade_date.as_str();
                    }
                    if anchor.end_trade_date.as_str() > *max_e {
                        *max_e = anchor.end_trade_date.as_str();
                    }
                })
                .or_insert((
                    anchor.start_trade_date.as_str(),
                    anchor.end_trade_date.as_str(),
                ));
        }
        let ranges = stock_bounds
            .into_iter()
            .map(
                |(ts_code, (min_start_date, max_end_date))| StockBatchRange {
                    ts_code,
                    min_start_date,
                    max_end_date,
                    market_max_date: if include_outcome {
                        target_trade_date
                    } else {
                        max_end_date
                    },
                },
            )
            .collect::<Vec<_>>();
        prepare_stock_batch_table(conn, &ranges)?;
    }

    if let Some((phase, completed, total)) = progress {
        set_ranking_progress(phase, "正在读取本批股票的行情和指标窗口", completed, total);
    }
    let market_by_stock = load_market_series_arrow(conn, schema, uniform_date_range)?;
    lianghua_model::task::checkpoint()?;
    if let Some((phase, completed, total)) = progress {
        set_ranking_progress(phase, "正在读取本批股票的筹码三维窗口", completed, total);
    }
    let chip_by_stock = load_chip_series_arrow(conn, has_chip_table, uniform_date_range)?;
    lianghua_model::task::checkpoint()?;
    if let Some((phase, completed, total)) = progress {
        set_ranking_progress(phase, "正在读取本批股票的策略触发窗口", completed, total);
    }
    let rules_by_stock = load_rule_series_arrow(conn, rule_catalog, uniform_date_range)?;
    lianghua_model::task::checkpoint()?;
    if let Some((phase, completed, total)) = progress {
        set_ranking_progress(phase, "正在构建本批股票的指纹", completed, total);
    }
    Ok(anchors
        .into_par_iter()
        .map_init(Vec::<f64>::new, |scratch, anchor| {
            let series = market_by_stock.get(&anchor.ts_code)?;
            let start = series
                .trade_dates
                .partition_point(|d| d.as_str() < anchor.start_trade_date.as_str());
            let end = series
                .trade_dates
                .partition_point(|d| d.as_str() <= anchor.end_trade_date.as_str());
            if end.saturating_sub(start) < 3
                || series.trade_dates[end - 1].as_str() != anchor.end_trade_date.as_str()
            {
                return None;
            }
            let outcome = if include_outcome {
                build_outcome_from_series(
                    &anchor.ts_code,
                    series,
                    end - 1,
                    end,
                    outcome_trade_days,
                    target_trade_date,
                    benchmark_rows,
                    board_mv_benchmarks,
                )
            } else {
                None
            };
            if include_outcome
                && outcome
                    .as_ref()
                    .and_then(|item| item.excess_return_pct)
                    .is_none()
            {
                return None;
            }
            let rules = rules_by_stock
                .get(&anchor.ts_code)
                .map(|events| {
                    let r_start = events.partition_point(|e| {
                        e.trade_date.as_str() < anchor.start_trade_date.as_str()
                    });
                    let r_end = events.partition_point(|e| {
                        e.trade_date.as_str() <= anchor.end_trade_date.as_str()
                    });
                    &events[r_start..r_end]
                })
                .unwrap_or(&[]);
            if rules.is_empty() {
                return None;
            }
            let window_dates = window_dates_for_anchor(&anchor, all_trade_dates);
            let trigger = build_trigger_fingerprint(rules, window_dates, pool_segments);
            if trigger.by_rule.is_empty() {
                return None;
            }
            let chip = if let Some(chip_series) = chip_by_stock.get(&anchor.ts_code) {
                let c_start = chip_series
                    .trade_dates
                    .partition_point(|d| d.as_str() < anchor.start_trade_date.as_str());
                let c_end = chip_series
                    .trade_dates
                    .partition_point(|d| d.as_str() <= anchor.end_trade_date.as_str());
                build_chip_fingerprint_soa(
                    &chip_series.q[c_start..c_end],
                    &chip_series.g[c_start..c_end],
                    &chip_series.u[c_start..c_end],
                    pool_segments,
                )
            } else {
                build_channel_fingerprint(Vec::new())
            };
            let weights = get_temporal_kernel_weights(end - start);
            let price_volume = build_price_volume_fingerprint_soa(
                &series.open[start..end],
                &series.high[start..end],
                &series.low[start..end],
                &series.close[start..end],
                &series.pct_chg[start..end],
                &series.vol[start..end],
                &series.amount[start..end],
                &series.turnover[start..end],
                &series.net_flow[start..end],
                pool_segments,
                market_category_features(&anchor.ts_code, None),
                &weights,
                scratch,
            );
            let indicators = build_indicator_fingerprint_soa(
                &series.indicators,
                start,
                end,
                indicator_groups,
                pool_segments,
                &weights,
            );
            let template_class = outcome
                .as_ref()
                .and_then(|item| item.excess_return_pct)
                .map_or(0, |value| {
                    if value > EPS {
                        1
                    } else if value < -EPS {
                        -1
                    } else {
                        0
                    }
                });
            Some(RankingSample {
                fingerprint: RankingFingerprint {
                    trigger,
                    chip,
                    price_volume,
                    indicators,
                    market: environment_fingerprints
                        .get(&anchor.end_trade_date)
                        .cloned()
                        .unwrap_or_else(|| -> Arc<ChannelFingerprint> {
                            static EMPTY: OnceLock<Arc<ChannelFingerprint>> = OnceLock::new();
                            Arc::clone(
                                EMPTY.get_or_init(|| {
                                    Arc::new(build_channel_fingerprint(Vec::new()))
                                }),
                            )
                        }),
                },
                trigger_count: rules.len(),
                outcome,
                total_score: None,
                original_rank: None,
                template_class,
                anchor,
            })
        })
        .filter_map(|item| item)
        .collect())
}

// 入池只依赖当时已知的行情交易日和窗口内触发，不查看未来收益。
// 采用“近期优先 + 老历史保底”分层抽样（上限 80,000）：近 500 个交易日与更早历史各占 40,000 配额，
// 若单侧不足 40,000 则由另一侧自动补足，保持确定性哈希排序以复用历史指纹缓存。
pub(in crate::trigger_similarity) fn load_history_anchors(
    conn: &Connection,
    earliest_date: &str,
    cutoff_date: &str,
    all_trade_dates: &[String],
    window_trade_days: usize,
) -> Result<(Vec<Anchor>, usize), String> {
    let cutoff_pos = all_trade_dates
        .binary_search(&cutoff_date.to_string())
        .unwrap_or_else(|idx| idx.saturating_sub(1));
    let recent_split_date = all_trade_dates[cutoff_pos.saturating_sub(500)].as_str();
    // 窗口内是否有触发只需检查最近一次触发，避免区间 EXISTS 展开同股历史配对。
    let mut stmt = conn
        .prepare(
            r#"
        WITH calendar AS (
            SELECT trade_date, row_number() OVER (ORDER BY trade_date) AS day_index
            FROM (SELECT DISTINCT trade_date FROM trigger_market_db.stock_data WHERE adj_type = 'qfq')
        ), triggers AS (
            SELECT DISTINCT r.ts_code, c.day_index
            FROM strategy_triggers r JOIN calendar c USING(trade_date)
            WHERE r.trade_date <= ?
        ), scored AS (
            SELECT DISTINCT s.ts_code, s.trade_date, c.day_index
            FROM trigger_market_db.stock_data s JOIN calendar c USING(trade_date)
            WHERE s.adj_type = 'qfq' AND s.trade_date BETWEEN ? AND ?
        ), eligible AS (
            SELECT s.ts_code, s.trade_date,
                   CASE WHEN s.trade_date >= ? THEN 0 ELSE 1 END AS stratum
            FROM scored s ASOF JOIN triggers r
                ON s.ts_code = r.ts_code AND s.day_index >= r.day_index
            WHERE r.day_index >= s.day_index - ? + 1
        ), ranked AS (
            SELECT ts_code, trade_date, stratum,
                   row_number() OVER (PARTITION BY stratum ORDER BY hash(ts_code, trade_date), ts_code, trade_date) AS rn,
                   count(*) OVER () AS universe_count
            FROM eligible
        )
        SELECT ts_code, trade_date, universe_count
        FROM ranked
        ORDER BY CASE WHEN rn <= 40000 THEN 0 ELSE 1 END,
                 rn, stratum, ts_code, trade_date
        LIMIT 80000
    "#,
        )
        .map_err(|e| format!("预编译历史样本抽样失败: {e}"))?;
    let mut rows = stmt
        .query(params![
            cutoff_date,
            earliest_date,
            cutoff_date,
            recent_split_date,
            window_trade_days as i64
        ])
        .map_err(|e| format!("读取历史样本失败: {e}"))?;
    let mut anchors = Vec::new();
    let mut universe_count = 0;
    while let Some(row) = rows
        .next()
        .map_err(|e| format!("读取历史样本行失败: {e}"))?
    {
        let ts_code: String = row.get(0).map_err(|e| e.to_string())?;
        let end_trade_date: String = row.get(1).map_err(|e| e.to_string())?;
        universe_count = row.get::<_, i64>(2).map_err(|e| e.to_string())?.max(0) as usize;
        let end_index = all_trade_dates
            .binary_search(&end_trade_date)
            .map_err(|_| format!("样本日期不在交易日历: {end_trade_date}"))?;
        anchors.push(Anchor {
            id: anchors.len(),
            ts_code,
            end_trade_date,
            start_trade_date: all_trade_dates[(end_index + 1).saturating_sub(window_trade_days)]
                .clone(),
        });
    }
    Ok((anchors, universe_count))
}

pub(super) fn summarize_ranking_matches(
    rating_candidates: &[ScoredCandidate],
    candidates: &[RankingSample],
    background_similarity_p90: Option<f64>,
) -> (
    StrategyTriggerSimilarityOutcomeSummary,
    f64,
    Option<f64>,
    Option<f64>,
    RankingDiagnostics,
) {
    let summary = summarize_outcomes(rating_candidates.iter().filter_map(|scored| {
        let outcome = candidates[scored.candidate_index].outcome.as_ref()?;
        Some(OutcomeSummarySample {
            similarity_score: scored.score,
            return_pct: outcome.return_pct,
            excess_return_pct: outcome.excess_return_pct,
            mfe_pct: outcome.mfe_pct,
            mae_pct: outcome.mae_pct,
        })
    }));
    let confidence = (summary.effective_sample_count
        / (summary.effective_sample_count + SHRINKAGE_STRENGTH))
        .max(0.0)
        .sqrt();
    let average_similarity = (!rating_candidates.is_empty()).then(|| {
        rating_candidates.iter().map(|row| row.score).sum::<f64>() / rating_candidates.len() as f64
    });
    let weight_sum = rating_candidates
        .iter()
        .map(|row| (row.score / 100.0).powi(2))
        .sum::<f64>();
    let excess_return_std_pct = summary
        .weighted_excess_return_pct
        .filter(|_| weight_sum > EPS)
        .map(|mean| {
            (rating_candidates
                .iter()
                .filter_map(|row| {
                    candidates[row.candidate_index]
                        .outcome
                        .as_ref()
                        .and_then(|outcome| outcome.excess_return_pct)
                        .map(|value| (row.score / 100.0).powi(2) * (value - mean).powi(2))
                })
                .sum::<f64>()
                / weight_sum)
                .sqrt()
        });
    let similarity_lift = average_similarity
        .zip(background_similarity_p90)
        .map(|(near, background)| near - background);
    let supported = summary.effective_sample_count + EPS >= SHRINKAGE_STRENGTH;
    let bayesian_shrinkage =
        summary.effective_sample_count / (summary.effective_sample_count + 12.0);
    // 风险调整残差排雷分：优先使用同板块同市值横截面残差（缺省回退指数超额/绝对收益），
    // 叠加 0.5 × MAE 回撤惩罚，并乘以经验贝叶斯收缩系数压制小样本噪声。
    let prediction_signal = (supported && weight_sum > EPS).then(|| {
        let weighted_residual_and_dd = rating_candidates
            .iter()
            .filter_map(|row| {
                let outcome = candidates[row.candidate_index].outcome.as_ref()?;
                let residual = outcome
                    .board_mv_excess_return_pct
                    .or(outcome.excess_return_pct)
                    .unwrap_or(outcome.return_pct);
                let weight = (row.score / 100.0).powi(2);
                Some((residual + 0.5 * outcome.mae_pct) * weight)
            })
            .sum::<f64>();
        (weighted_residual_and_dd / weight_sum) * bayesian_shrinkage
    });
    let mut periods = rating_candidates
        .iter()
        .filter_map(|row| {
            let outcome = candidates[row.candidate_index].outcome.as_ref()?;
            Some((
                outcome.end_trade_date.as_str(),
                outcome.start_trade_date.as_str(),
            ))
        })
        .collect::<Vec<_>>();
    // 按真实后验结束日贪心选取最多的不重叠区间，停牌不会被压成固定交易日数。
    periods.sort_unstable();
    let mut period_count = 0;
    let mut last_period = None;
    for (end, start) in periods {
        if last_period.is_none_or(|previous| start > previous) {
            period_count += 1;
            last_period = Some(end);
        }
    }
    let diagnostics = RankingDiagnostics {
        status: if !supported {
            "insufficient_samples"
        } else {
            "available"
        }
        .into(),
        background_similarity_p90: background_similarity_p90,
        similarity_lift,
        excess_return_std_pct,
        outcome_period_count: period_count,
    };
    (
        summary,
        confidence,
        prediction_signal,
        average_similarity,
        diagnostics,
    )
}

pub(super) fn assign_ranks(rows: &mut [StrategyTriggerRankingRow]) {
    rows.sort_by(
        |left, right| match (left.prediction_signal, right.prediction_signal) {
            (Some(left_signal), Some(right_signal)) => right_signal
                .total_cmp(&left_signal)
                .then_with(|| {
                    right
                        .expected_mfe_pct
                        .unwrap_or(f64::NEG_INFINITY)
                        .total_cmp(&left.expected_mfe_pct.unwrap_or(f64::NEG_INFINITY))
                })
                .then_with(|| {
                    right
                        .best_similarity
                        .unwrap_or(f64::NEG_INFINITY)
                        .total_cmp(&left.best_similarity.unwrap_or(f64::NEG_INFINITY))
                })
                .then_with(|| left.ts_code.cmp(&right.ts_code)),
            (Some(_), None) => Ordering::Less,
            (None, Some(_)) => Ordering::Greater,
            (None, None) => left.ts_code.cmp(&right.ts_code),
        },
    );
    let ranked_count = rows
        .iter()
        .filter(|row| row.prediction_signal.is_some())
        .count();
    for (index, row) in rows.iter_mut().take(ranked_count).enumerate() {
        row.rank = Some(index + 1);
        row.ranking_score = Some(if ranked_count <= 1 {
            100.0
        } else {
            100.0 * (ranked_count - 1 - index) as f64 / (ranked_count - 1) as f64
        });
    }
}

#[cfg(test)]
mod tests {
    use crate::trigger_similarity::load::load_all_trade_dates;
    use crate::trigger_similarity::load::load_market_schema;
    use crate::trigger_similarity::load::open_result_conn;
    use crate::trigger_similarity::ranking::StrategyTriggerRankingRow;
    use crate::trigger_similarity::ranking::samples::assign_ranks;
    use crate::trigger_similarity::ranking::samples::build_ranking_samples_for_chunk;
    use crate::trigger_similarity::ranking::samples::load_history_anchors;
    use std::collections::HashMap;

    fn empty_row(code: &str, signal: Option<f64>) -> StrategyTriggerRankingRow {
        StrategyTriggerRankingRow {
            rank: None,
            ts_code: code.to_string(),
            name: None,
            industry: None,
            concept: None,
            board: None,
            original_score: None,
            original_rank: None,
            best_rank_3d: None,
            ranking_score: None,
            prediction_signal: signal,
            confidence: 0.0,
            sample_count: 0,
            effective_sample_count: 0.0,
            expected_return_pct: None,
            expected_excess_return_pct: None,
            shrunk_excess_return_pct: None,
            excess_positive_rate: None,
            expected_mfe_pct: None,
            expected_mae_pct: None,
            average_similarity: None,
            best_similarity: None,
            trigger_count: 0,
            total_mv_yi: None,
            top_matches: Vec::new(),
            diagnostics: Default::default(),
        }
    }

    #[test]
    fn sample_builders_skip_unused_summary_and_preloaded_rule_queries() {
        let conn = duckdb::Connection::open_in_memory().unwrap();
        conn.execute_batch("ATTACH ':memory:' AS trigger_market_db;
            CREATE TABLE trigger_market_db.stock_data(ts_code VARCHAR, trade_date VARCHAR, adj_type VARCHAR, open DOUBLE, high DOUBLE, low DOUBLE, close DOUBLE);
            INSERT INTO trigger_market_db.stock_data VALUES
            ('A', '20240101', 'qfq', 10, 12, 9, 11),
            ('A', '20240102', 'qfq', 11, 13, 10, 12),
            ('A', '20240103', 'qfq', 12, 14, 11, 13),
            ('A', '20240104', 'qfq', 13, 15, 12, 14);
            CREATE TABLE strategy_triggers(ts_code VARCHAR, trade_date VARCHAR, rule_id VARCHAR, rule_name VARCHAR, streak INTEGER, fields_json VARCHAR);
            INSERT INTO strategy_triggers VALUES ('A', '20240103', '启动', '启动', 1, '{}');").unwrap();
        let schema = load_market_schema(&conn).unwrap();
        let dates = (1..=4)
            .map(|day| format!("202401{day:02}"))
            .collect::<Vec<_>>();
        let anchor = crate::trigger_similarity::Anchor {
            id: 7,
            ts_code: "A".into(),
            start_trade_date: dates[0].clone(),
            end_trade_date: dates[2].clone(),
        };
        let benchmark = HashMap::from([(
            dates[3].clone(),
            crate::trigger_similarity::BenchmarkObservation {
                open: 10.0,
                close: 11.0,
            },
        )]);
        let environment = HashMap::new();
        let mut catalog = crate::trigger_similarity::RuleCatalog::default();
        let historical = build_ranking_samples_for_chunk(
            &conn,
            vec![anchor.clone()],
            &schema,
            &dates,
            &environment,
            &benchmark,
            None,
            2,
            1,
            &dates[3],
            true,
            None,
            &mut catalog,
        )
        .unwrap();
        assert_eq!(historical.len(), 1);
        assert!(historical[0].total_score.is_none());
        assert!(historical[0].original_rank.is_none());
        assert!(historical[0].outcome.is_some());
        let rules = crate::trigger_similarity::load::load_rule_rows(
            &conn,
            std::slice::from_ref(&anchor),
            &mut catalog,
        )
        .unwrap();
        let context = crate::trigger_similarity::sample::SampleBuildContext {
            schema: &schema,
            all_trade_dates: &dates,
            environment_fingerprints: &environment,
            benchmark_rows: &benchmark,
            pool_segments: 2,
            outcome_trade_days: 1,
            target_trade_date: &dates[3],
            include_outcome: false,
        };
        let original = crate::trigger_similarity::sample::build_samples_for_chunk(
            &conn,
            vec![anchor.clone()],
            &context,
            &mut catalog,
            None,
        )
        .unwrap();
        conn.execute_batch("DROP TABLE strategy_triggers").unwrap();
        let reused = crate::trigger_similarity::sample::build_samples_for_chunk(
            &conn,
            vec![anchor],
            &context,
            &mut catalog,
            Some(rules),
        )
        .unwrap();
        assert_eq!(reused.len(), 1);
        assert_eq!(reused[0].trigger_count, original[0].trigger_count);
        assert_eq!(
            reused[0].fingerprint.dimension(),
            original[0].fingerprint.dimension()
        );
        assert!(
            (crate::trigger_similarity::fingerprint::trigger_fingerprint_similarity(
                &reused[0].fingerprint.trigger,
                &original[0].fingerprint.trigger,
                &[]
            ) - 100.0)
                .abs()
                < 1e-9
        );
    }

    #[test]
    fn historical_sampling_does_not_require_or_select_by_future_prices() {
        let conn = duckdb::Connection::open_in_memory().unwrap();
        conn.execute_batch("ATTACH ':memory:' AS trigger_market_db;
            CREATE TABLE trigger_market_db.stock_data(ts_code VARCHAR, trade_date VARCHAR, adj_type VARCHAR);
            INSERT INTO trigger_market_db.stock_data VALUES
                ('A','20240101','qfq'),('A','20240102','qfq'),('A','20240103','qfq'),
                ('B','20240101','qfq'),('B','20240102','qfq'),('B','20240103','qfq'),
                ('C','20240101','qfq'),('C','20240102','qfq'),('C','20240103','qfq'),
                ('D','20240102','qfq'),('D','20240103','qfq'),('E','20240103','qfq');
            CREATE TABLE strategy_triggers(ts_code VARCHAR, trade_date VARCHAR, rule_id VARCHAR, rule_name VARCHAR, streak INTEGER, fields_json VARCHAR);
            INSERT INTO strategy_triggers VALUES
                ('A','20240101','r','r',1,'{}'),
                ('B','20240102','r','r',1,'{}'),
                ('D','20240104','r','r',1,'{}'),
                ('E','20240103','r','r',1,'{}');").unwrap();
        let dates: Vec<String> = vec!["20240101".into(), "20240102".into(), "20240103".into()];
        let (anchors, count) =
            load_history_anchors(&conn, &dates[1], &dates[2], &dates, 2).unwrap();
        assert_eq!(count, 4);
        let mut keys = anchors
            .iter()
            .map(|row| (row.ts_code.as_str(), row.end_trade_date.as_str()))
            .collect::<Vec<_>>();
        keys.sort_unstable();
        assert_eq!(
            keys,
            vec![
                ("A", "20240102"),
                ("B", "20240102"),
                ("B", "20240103"),
                ("E", "20240103")
            ]
        );
    }

    #[test]
    fn prediction_uses_peak_hit_share_and_keeps_matching_diagnostic_only() {
        use super::*;
        let dates = (1..=10)
            .map(|day| format!("202401{day:02}"))
            .collect::<Vec<_>>();
        let empty_channel = build_channel_fingerprint(Vec::new());
        let mut candidates = (0..8)
            .map(|index| RankingSample {
                anchor: Anchor {
                    id: index,
                    ts_code: format!("C{index}"),
                    start_trade_date: dates[0].clone(),
                    end_trade_date: dates[index].clone(),
                },
                fingerprint: RankingFingerprint {
                    trigger: build_trigger_fingerprint(&[], &dates, 2),
                    chip: empty_channel.clone(),
                    price_volume: empty_channel.clone(),
                    indicators: empty_channel.clone(),
                    market: Arc::new(empty_channel.clone()),
                },
                trigger_count: 1,
                outcome: Some(Outcome {
                    start_trade_date: dates[index + 1].clone(),
                    end_trade_date: dates[index + 1].clone(),
                    return_pct: 2.0,
                    excess_return_pct: Some(2.0),
                    board_mv_excess_return_pct: Some(4.0),
                    mfe_pct: 100.0 * (index + 1) as f64,
                    peak_close_return_pct: 20.0 * index as f64,
                    mae_pct: -6.0,
                }),
                total_score: None,
                original_rank: None,
                template_class: 0,
            })
            .collect::<Vec<_>>();
        let mut matches = (0..8)
            .map(|index| ScoredCandidate {
                score: 90.0,
                candidate_index: index,
            })
            .collect::<Vec<_>>();
        let (summary, confidence, signal, _, diagnostics) =
            summarize_ranking_matches(&matches, &candidates, Some(60.0));
        // (4.0 + 0.5 * -6.0) * (8.0 / (8.0 + 12.0)) = 1.0 * 0.4 = 0.4
        assert!((summary.effective_sample_count - 8.0).abs() < 1e-12);
        assert!((signal.unwrap() - 0.4).abs() < 1e-12);
        assert_eq!(diagnostics.status, "available");
        assert_eq!(diagnostics.outcome_period_count, 8);
        assert_eq!(diagnostics.excess_return_std_pct, Some(0.0));
        for row in &mut matches {
            row.score = 50.0;
        }
        let (_, flat_confidence, signal, _, diagnostics) =
            summarize_ranking_matches(&matches, &candidates, Some(50.0));
        assert!((confidence - flat_confidence).abs() < 1e-12);
        assert!((signal.unwrap() - 0.4).abs() < 1e-12);
        assert_eq!(diagnostics.status, "available");
        assert_eq!(diagnostics.similarity_lift, Some(0.0));
        let (_, _, signal, _, diagnostics) =
            summarize_ranking_matches(&matches, &candidates, Some(60.0));
        assert!((signal.unwrap() - 0.4).abs() < 1e-12);
        assert_eq!(diagnostics.similarity_lift, Some(-10.0));
        let (_, _, signal, _, diagnostics) = summarize_ranking_matches(&matches, &candidates, None);
        assert!((signal.unwrap() - 0.4).abs() < 1e-12);
        assert_eq!(diagnostics.similarity_lift, None);
        // 回退链路：无 board_mv 残差与指数超额时回退绝对收益，且更大回撤会压低得分。
        for candidate in &mut candidates {
            let oc = candidate.outcome.as_mut().unwrap();
            oc.excess_return_pct = None;
            oc.board_mv_excess_return_pct = None;
            oc.mae_pct = -10.0;
        }
        let (summary, _, signal, _, _) = summarize_ranking_matches(&matches, &candidates, None);
        assert_eq!(summary.shrunk_excess_return_pct, None);
        // (2.0 + 0.5 * -10.0) * 0.4 = -1.2
        assert!((signal.unwrap() - (-1.2)).abs() < 1e-12);
        candidates[0].outcome.as_mut().unwrap().end_trade_date = dates[8].clone();
        let (_, _, _, _, diagnostics) =
            summarize_ranking_matches(&matches, &candidates, Some(50.0));
        assert_eq!(diagnostics.outcome_period_count, 7);
        matches.pop();
        let (_, _, signal, _, diagnostics) =
            summarize_ranking_matches(&matches, &candidates, Some(20.0));
        assert_eq!(signal, None);
        assert_eq!(diagnostics.status, "insufficient_samples");
    }

    #[test]
    fn rank_assignment_puts_unrated_rows_last() {
        let mut rows = vec![
            empty_row("B", None),
            empty_row("A", Some(2.0)),
            empty_row("C", Some(1.0)),
        ];
        assign_ranks(&mut rows);
        assert_eq!(
            rows.iter()
                .map(|row| row.ts_code.as_str())
                .collect::<Vec<_>>(),
            vec!["A", "C", "B"]
        );
        assert_eq!(rows[0].rank, Some(1));
        assert_eq!(rows[2].rank, None);
    }

    #[test]
    fn soa_arrow_builder_matches_row_based_fingerprints_and_outcomes() {
        let conn = duckdb::Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "ATTACH ':memory:' AS trigger_market_db;
             ATTACH ':memory:' AS trigger_chip_db;
             CREATE TABLE trigger_market_db.stock_data(
                 ts_code VARCHAR, trade_date VARCHAR, adj_type VARCHAR,
                 open DOUBLE, high DOUBLE, low DOUBLE, close DOUBLE,
                 pct_chg DOUBLE, vol DOUBLE, amount DOUBLE, tor DOUBLE, net_mf_v DOUBLE,
                 ma5 DOUBLE, rsi14 DOUBLE, custom_f DOUBLE
             );
             INSERT INTO trigger_market_db.stock_data VALUES
                 ('000001.SZ','20240101','qfq',10.0,10.5,9.8,10.2,1.2,1000,10200,1.5,50,10.1,52.0,1.0),
                 ('000001.SZ','20240102','qfq',10.3,10.8,10.1,10.6,3.9,1500,15900,2.1,-20,10.3,61.0,NULL),
                 ('000001.SZ','20240103','qfq',10.6,11.0,10.4,10.9,2.8,1800,19620,2.6,80,10.5,68.0,2.5),
                 ('000001.SZ','20240104','qfq',11.0,11.2,10.5,10.7,-1.8,1200,12840,1.7,-40,10.6,60.0,3.0),
                 ('000001.SZ','20240105','qfq',10.8,11.5,10.7,11.4,6.5,2400,27360,3.4,150,10.8,74.0,4.2),
                 ('000001.SZ','20240108','qfq',11.5,12.0,11.3,11.8,3.5,2100,24780,2.9,90,11.1,78.0,5.0),
                 ('300001.SZ','20240101','qfq',20.0,21.0,19.5,20.5,2.5,500,10250,3.0,10,20.2,55.0,0.5),
                 ('300001.SZ','20240102','qfq',20.6,21.2,20.0,20.2,-1.5,400,8080,2.2,-5,20.3,50.0,0.8),
                 ('300001.SZ','20240103','qfq',20.3,20.8,19.8,20.7,2.4,600,12420,3.1,15,20.4,57.0,1.1),
                 ('300001.SZ','20240104','qfq',NULL,21.0,20.0,20.9,1.0,550,11495,2.8,12,20.5,59.0,1.2),
                 ('300001.SZ','20240105','qfq',21.0,21.6,20.8,21.4,2.4,700,14980,3.5,20,20.7,63.0,1.4);
             CREATE TABLE trigger_chip_db.cyq_chen_snapshot(
                 ts_code VARCHAR, trade_date VARCHAR,
                 main_known_total DOUBLE, main_cost_gap DOUBLE, upper_cost_burden DOUBLE
             );
             INSERT INTO trigger_chip_db.cyq_chen_snapshot VALUES
                 ('000001.SZ','20240101',12.0,-3.0,45.0),
                 ('000001.SZ','20240102',15.0,1.0,38.0),
                 ('000001.SZ','20240103',18.5,4.2,30.0),
                 ('000001.SZ','20240104',17.0,2.5,33.0);
             CREATE TABLE strategy_triggers(
                 ts_code VARCHAR, trade_date VARCHAR, rule_id VARCHAR,
                 rule_name VARCHAR, streak INTEGER, fields_json VARCHAR
             );
             INSERT INTO strategy_triggers VALUES
                 ('000001.SZ','20240102','r1','突破',1,'{}'),
                 ('000001.SZ','20240103','r1','突破',2,'{}'),
                 ('000001.SZ','20240104','r2','放量',1,'{}'),
                 ('300001.SZ','20240103','r1','突破',1,'{}');",
        )
        .unwrap();
        let schema = load_market_schema(&conn).unwrap();
        let dates: Vec<String> = vec![
            "20240101".into(),
            "20240102".into(),
            "20240103".into(),
            "20240104".into(),
            "20240105".into(),
            "20240108".into(),
        ];
        // 同股两个重叠窗口 + 一只后验含 NULL 的股票（应被过滤）
        let anchors = vec![
            crate::trigger_similarity::Anchor {
                id: 0,
                ts_code: "000001.SZ".into(),
                start_trade_date: "20240101".into(),
                end_trade_date: "20240103".into(),
            },
            crate::trigger_similarity::Anchor {
                id: 1,
                ts_code: "000001.SZ".into(),
                start_trade_date: "20240102".into(),
                end_trade_date: "20240104".into(),
            },
            crate::trigger_similarity::Anchor {
                id: 2,
                ts_code: "300001.SZ".into(),
                start_trade_date: "20240101".into(),
                end_trade_date: "20240103".into(),
            },
        ];
        let benchmark = HashMap::from([
            (
                "20240104".to_string(),
                crate::trigger_similarity::BenchmarkObservation {
                    open: 3000.0,
                    close: 3010.0,
                },
            ),
            (
                "20240105".to_string(),
                crate::trigger_similarity::BenchmarkObservation {
                    open: 3015.0,
                    close: 3060.0,
                },
            ),
            (
                "20240108".to_string(),
                crate::trigger_similarity::BenchmarkObservation {
                    open: 3060.0,
                    close: 3090.0,
                },
            ),
        ]);
        let environment = HashMap::new();
        let mut catalog_new = crate::trigger_similarity::RuleCatalog::default();
        let mut catalog_old = crate::trigger_similarity::RuleCatalog::default();
        let mut new_samples = build_ranking_samples_for_chunk(
            &conn,
            anchors.clone(),
            &schema,
            &dates,
            &environment,
            &benchmark,
            None,
            3,
            2,
            "20240108",
            true,
            None,
            &mut catalog_new,
        )
        .unwrap();
        let context = crate::trigger_similarity::sample::SampleBuildContext {
            schema: &schema,
            all_trade_dates: &dates,
            environment_fingerprints: &environment,
            benchmark_rows: &benchmark,
            pool_segments: 3,
            outcome_trade_days: 2,
            target_trade_date: "20240108",
            include_outcome: true,
        };
        let mut old_samples = crate::trigger_similarity::sample::build_samples_for_chunk(
            &conn,
            anchors,
            &context,
            &mut catalog_old,
            None,
        )
        .unwrap();
        new_samples.sort_by_key(|s| s.anchor.id);
        old_samples.sort_by_key(|s| s.anchor.id);
        assert_eq!(new_samples.len(), 2);
        assert_eq!(old_samples.len(), 2);

        let assert_channel_eq =
            |a: &crate::trigger_similarity::ChannelFingerprint,
             b: &crate::trigger_similarity::ChannelFingerprint| {
                assert_eq!(a.channel_offsets, b.channel_offsets);
                assert_eq!(a.channel_groups, b.channel_groups);
                assert_eq!(a.channel_states, b.channel_states);
                assert_eq!(a.dimension, b.dimension);
                assert_eq!(a.has_vectors, b.has_vectors);
                assert_eq!(a.all_channels_nonzero, b.all_channels_nonzero);
                assert_eq!(a.normalized_values.len(), b.normalized_values.len());
                for (x, y) in a.normalized_values.iter().zip(&b.normalized_values) {
                    assert!((x - y).abs() < 1e-12, "value diff: {x} vs {y}");
                }
                assert_eq!(a.state_values.len(), b.state_values.len());
                for (x, y) in a.state_values.iter().zip(&b.state_values) {
                    match (x, y) {
                        (Some(u), Some(v)) => {
                            assert!((u[0] - v[0]).abs() < 1e-12);
                            assert!((u[1] - v[1]).abs() < 1e-12);
                        }
                        (None, None) => {}
                        _ => panic!("state mismatch: {x:?} vs {y:?}"),
                    }
                }
            };

        for (n, o) in new_samples.iter().zip(&old_samples) {
            assert_eq!(n.anchor.id, o.anchor.id);
            assert_eq!(n.trigger_count, o.trigger_count);
            assert_channel_eq(&n.fingerprint.chip, &o.fingerprint.chip);
            assert_channel_eq(&n.fingerprint.price_volume, &o.fingerprint.price_volume);
            assert_channel_eq(&n.fingerprint.indicators, &o.fingerprint.indicators);
            let no = n.outcome.as_ref().unwrap();
            let oo = o.outcome.as_ref().unwrap();
            assert_eq!(no.start_trade_date, oo.start_trade_date);
            assert_eq!(no.end_trade_date, oo.end_trade_date);
            assert!((no.return_pct - oo.return_pct).abs() < 1e-12);
            assert!((no.excess_return_pct.unwrap() - oo.excess_return_pct.unwrap()).abs() < 1e-12);
            assert!((no.mfe_pct - oo.mfe_pct).abs() < 1e-12);
            assert!((no.peak_close_return_pct - oo.peak_close_return_pct).abs() < 1e-12);
            assert!((no.mae_pct - oo.mae_pct).abs() < 1e-12);
        }
    }

    #[test]
    #[ignore = "requires LIANGHUA_BENCH_DATA_DIR and a real dataset"]
    fn benchmark_real_outcome_anchor_scan() {
        let source_path = std::env::var("LIANGHUA_BENCH_DATA_DIR")
            .expect("set LIANGHUA_BENCH_DATA_DIR to a real source directory");
        let conn = open_result_conn(&source_path).expect("open real source databases");
        let all_trade_dates = load_all_trade_dates(&conn).expect("load scoring calendar");
        let horizon = 5;
        let cutoff_index = all_trade_dates.len() - 1 - horizon;
        let earliest_date = all_trade_dates[19].clone();
        let cutoff_date = all_trade_dates[cutoff_index].clone();
        let started = std::time::Instant::now();
        let (anchors, universe_count) =
            load_history_anchors(&conn, &earliest_date, &cutoff_date, &all_trade_dates, 20)
                .expect("scan real outcome labels");
        eprintln!(
            "real outcome scan: elapsed={:?}, selected={}, universe={}",
            started.elapsed(),
            anchors.len(),
            universe_count
        );
        assert!(!anchors.is_empty());
    }
}
