use crate::trigger_similarity::channel::{
    build_channel_fingerprint, build_chip_fingerprint, build_indicator_fingerprint,
    build_price_volume_channels, market_category_features,
};
use crate::trigger_similarity::fingerprint::build_trigger_fingerprint;
use crate::trigger_similarity::load::{
    StockMarketSeries, load_chip_rows, load_future_rows, load_market_rows, load_rule_rows,
};
use crate::trigger_similarity::{
    Anchor, BenchmarkObservation, BoardMvDayBenchmark, ChannelFingerprint, EPS, EventFingerprint,
    EventSample, FutureObservation, MarketObservation, MarketSchema, Outcome,
    RATING_MAX_PER_OUTCOME_WINDOW, RATING_SAMPLE_LIMIT, RuleCatalog, RuleEvent, SHRINKAGE_STRENGTH,
    StrategyTriggerSimilarityOutcomeSummary, StrategyTriggerSimilarityRow,
};

use duckdb::Connection;
use duckdb::params;
use rayon::prelude::*;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::OnceLock;
pub(super) fn window_dates_for_anchor<'a>(anchor: &Anchor, dates: &'a [String]) -> &'a [String] {
    let start = dates.binary_search(&anchor.start_trade_date).unwrap_or(0);
    let end = dates
        .binary_search(&anchor.end_trade_date)
        .map(|i| i + 1)
        .unwrap_or(dates.len());
    &dates[start.min(end)..end]
}

pub(super) fn is_wide_board_code(ts_code: &str) -> bool {
    ts_code.starts_with("30")
        || ts_code.starts_with("68")
        || ts_code.starts_with('8')
        || ts_code.starts_with("92")
        || ts_code.starts_with('4')
}

pub(super) fn build_outcome(
    ts_code: &str,
    market_rows: &[MarketObservation],
    future_rows: &[FutureObservation],
    horizon: usize,
    benchmark_rows: &HashMap<String, BenchmarkObservation>,
    board_mv_benchmarks: Option<&HashMap<String, BoardMvDayBenchmark>>,
) -> Option<Outcome> {
    if future_rows.len() != horizon {
        return None;
    }
    let first = future_rows.first()?;
    let entry = (first.open.abs() > EPS).then_some(first.open)?;
    let last = future_rows.last()?;
    let return_pct = (last.close / entry - 1.0) * 100.0;
    let mfe_pct = future_rows
        .iter()
        .map(|r| (r.high / entry - 1.0) * 100.0)
        .fold(f64::NEG_INFINITY, f64::max);
    let peak_close_return_pct = future_rows
        .iter()
        .map(|row| (row.close / entry - 1.0) * 100.0)
        .fold(f64::NEG_INFINITY, f64::max);
    let mae_pct = future_rows
        .iter()
        .map(|r| (r.low / entry - 1.0) * 100.0)
        .fold(f64::INFINITY, f64::min);
    let excess_return_pct = match (
        benchmark_rows.get(&first.trade_date),
        benchmark_rows.get(&last.trade_date),
    ) {
        (Some(start), Some(end)) if start.open.abs() > EPS => {
            Some(return_pct - (end.close / start.open - 1.0) * 100.0)
        }
        _ => None,
    };
    let board_mv_excess_return_pct = board_mv_benchmarks.and_then(|map| {
        let anchor_obs = market_rows.last()?;
        let bench = map.get(&anchor_obs.trade_date)?;
        let board_idx = usize::from(is_wide_board_code(ts_code));
        let float_mv = match (anchor_obs.amount, anchor_obs.turnover) {
            (Some(amt), Some(tor))
                if amt.is_finite() && tor.is_finite() && amt > 0.0 && tor > 0.0 =>
            {
                Some(amt / tor)
            }
            _ => None,
        };
        let cell_mean = float_mv
            .zip(bench.q33)
            .zip(bench.q66)
            .and_then(|((mv, q33), q66)| {
                let mv_bin = if mv <= q33 {
                    0
                } else if mv <= q66 {
                    1
                } else {
                    2
                };
                bench.cell_means[board_idx][mv_bin]
            })
            .or(bench.market_mean);
        cell_mean.map(|mean| return_pct - mean)
    });
    Some(Outcome {
        start_trade_date: first.trade_date.clone(),
        end_trade_date: last.trade_date.clone(),
        return_pct,
        excess_return_pct,
        board_mv_excess_return_pct,
        mfe_pct,
        peak_close_return_pct,
        mae_pct,
    })
}

#[allow(clippy::too_many_arguments)]
pub(super) fn build_outcome_from_series(
    ts_code: &str,
    series: &StockMarketSeries,
    anchor_last_idx: usize,
    future_start: usize,
    horizon: usize,
    target_trade_date: &str,
    benchmark_rows: &HashMap<String, BenchmarkObservation>,
    board_mv_benchmarks: Option<&HashMap<String, BoardMvDayBenchmark>>,
) -> Option<Outcome> {
    if horizon == 0 {
        return None;
    }
    let future_end = future_start.checked_add(horizon)?;
    if future_end > series.len() {
        return None;
    }
    let last_idx = future_end - 1;
    if series.trade_dates[last_idx].as_str() > target_trade_date {
        return None;
    }
    for i in future_start..future_end {
        if !series.open[i].is_finite()
            || !series.close[i].is_finite()
            || !series.high[i].is_finite()
            || !series.low[i].is_finite()
        {
            return None;
        }
    }
    let entry = series.open[future_start];
    if entry.abs() <= EPS {
        return None;
    }
    let return_pct = (series.close[last_idx] / entry - 1.0) * 100.0;
    let mut mfe_pct = f64::NEG_INFINITY;
    let mut peak_close_return_pct = f64::NEG_INFINITY;
    let mut mae_pct = f64::INFINITY;
    for i in future_start..future_end {
        mfe_pct = mfe_pct.max((series.high[i] / entry - 1.0) * 100.0);
        peak_close_return_pct = peak_close_return_pct.max((series.close[i] / entry - 1.0) * 100.0);
        mae_pct = mae_pct.min((series.low[i] / entry - 1.0) * 100.0);
    }
    let first_date = &series.trade_dates[future_start];
    let last_date = &series.trade_dates[last_idx];
    let excess_return_pct = match (
        benchmark_rows.get(first_date),
        benchmark_rows.get(last_date),
    ) {
        (Some(start), Some(end)) if start.open.abs() > EPS => {
            Some(return_pct - (end.close / start.open - 1.0) * 100.0)
        }
        _ => None,
    };
    let board_mv_excess_return_pct = board_mv_benchmarks.and_then(|map| {
        let bench = map.get(&series.trade_dates[anchor_last_idx])?;
        let board_idx = usize::from(is_wide_board_code(ts_code));
        let amt = series.amount[anchor_last_idx];
        let tor = series.turnover[anchor_last_idx];
        let float_mv =
            (amt.is_finite() && tor.is_finite() && amt > 0.0 && tor > 0.0).then_some(amt / tor);
        let cell_mean = float_mv
            .zip(bench.q33)
            .zip(bench.q66)
            .and_then(|((mv, q33), q66)| {
                let mv_bin = if mv <= q33 {
                    0
                } else if mv <= q66 {
                    1
                } else {
                    2
                };
                bench.cell_means[board_idx][mv_bin]
            })
            .or(bench.market_mean);
        cell_mean.map(|mean| return_pct - mean)
    });
    Some(Outcome {
        start_trade_date: first_date.clone(),
        end_trade_date: last_date.clone(),
        return_pct,
        excess_return_pct,
        board_mv_excess_return_pct,
        mfe_pct,
        peak_close_return_pct,
        mae_pct,
    })
}

pub(super) fn load_board_mv_benchmarks(
    conn: &Connection,
    start: &str,
    end: &str,
    horizon: usize,
    schema: &MarketSchema,
) -> Result<HashMap<String, BoardMvDayBenchmark>, String> {
    if horizon == 0 {
        return Ok(HashMap::new());
    }
    let amt_col = schema.columns.get("amount");
    let tor_col = schema
        .columns
        .get("tor")
        .or_else(|| schema.columns.get("turnover"))
        .or_else(|| schema.columns.get("turnover_rate"));
    let has_mv = amt_col.is_some() && tor_col.is_some();
    let mv_expr = if let (Some(amt_col), Some(tor_col)) = (amt_col, tor_col) {
        let amt = crate::trigger_similarity::load::quote_ident(amt_col);
        let tor = crate::trigger_similarity::load::quote_ident(tor_col);
        format!(
            "CASE WHEN TRY_CAST(s.{amt} AS DOUBLE) > 0 AND TRY_CAST(s.{tor} AS DOUBLE) > 0 \
             THEN TRY_CAST(s.{amt} AS DOUBLE) / TRY_CAST(s.{tor} AS DOUBLE) ELSE NULL END"
        )
    } else {
        "CAST(NULL AS DOUBLE)".to_string()
    };
    let sql = format!(
        r#"
        WITH cal AS (
            SELECT trade_date, row_number() OVER (ORDER BY trade_date) AS di
            FROM (SELECT DISTINCT trade_date FROM trigger_market_db.stock_data WHERE adj_type='qfq')
        ),
        bars AS (
            SELECT s.ts_code, s.trade_date, c.di,
                   CASE WHEN s.ts_code LIKE '30%' OR s.ts_code LIKE '68%' OR s.ts_code LIKE '8%'
                          OR s.ts_code LIKE '92%' OR s.ts_code LIKE '4%'
                        THEN 1 ELSE 0 END AS is_wide,
                   {mv_expr} AS float_mv,
                   lead(TRY_CAST(s.open AS DOUBLE), 1) OVER (PARTITION BY s.ts_code ORDER BY c.di) AS next_open,
                   lead(TRY_CAST(s.close AS DOUBLE), {horizon}) OVER (PARTITION BY s.ts_code ORDER BY c.di) AS fwd_close
            FROM trigger_market_db.stock_data s
            JOIN cal c USING (trade_date)
            WHERE s.adj_type='qfq' AND s.trade_date >= ? AND s.trade_date <= ?
        ),
        valid_bars AS (
            SELECT trade_date, is_wide, float_mv,
                   (fwd_close / next_open - 1.0) * 100.0 AS ret_h
            FROM bars
            WHERE next_open > 0 AND fwd_close > 0 AND isfinite(next_open) AND isfinite(fwd_close)
        ),
        day_stats AS (
            SELECT trade_date,
                   AVG(ret_h) AS mkt_mean,
                   quantile_cont(float_mv, 0.3333333) AS q33,
                   quantile_cont(float_mv, 0.6666667) AS q66
            FROM valid_bars
            GROUP BY trade_date
        ),
        binned AS (
            SELECT v.trade_date, v.is_wide,
                   CASE
                       WHEN v.float_mv IS NULL OR d.q33 IS NULL OR d.q66 IS NULL THEN -1
                       WHEN v.float_mv <= d.q33 THEN 0
                       WHEN v.float_mv <= d.q66 THEN 1
                       ELSE 2
                   END AS mv_bin,
                   v.ret_h
            FROM valid_bars v
            JOIN day_stats d USING (trade_date)
        ),
        cell_stats AS (
            SELECT trade_date, is_wide, mv_bin, AVG(ret_h) AS cell_mean
            FROM binned
            WHERE mv_bin >= 0
            GROUP BY trade_date, is_wide, mv_bin
        )
        SELECT d.trade_date, d.q33, d.q66, d.mkt_mean, c.is_wide, c.mv_bin, c.cell_mean
        FROM day_stats d
        LEFT JOIN cell_stats c USING (trade_date)
        "#
    );
    let mut stmt = conn
        .prepare(&sql)
        .map_err(|e| format!("预编译板块市值横截面基准查询失败: {e}"))?;
    let mut rows = stmt
        .query(params![start, end])
        .map_err(|e| format!("查询板块市值横截面基准失败: {e}"))?;
    let mut out = HashMap::<String, BoardMvDayBenchmark>::new();
    while let Some(row) = rows
        .next()
        .map_err(|e| format!("读取板块市值横截面基准失败: {e}"))?
    {
        let date: String = row.get(0).map_err(|e| e.to_string())?;
        let q33: Option<f64> = row.get(1).map_err(|e| e.to_string())?;
        let q66: Option<f64> = row.get(2).map_err(|e| e.to_string())?;
        let mkt_mean: Option<f64> = row.get(3).map_err(|e| e.to_string())?;
        let is_wide: Option<i64> = row.get(4).map_err(|e| e.to_string())?;
        let mv_bin: Option<i64> = row.get(5).map_err(|e| e.to_string())?;
        let cell_mean: Option<f64> = row.get(6).map_err(|e| e.to_string())?;
        let entry = out.entry(date).or_default();
        if has_mv {
            entry.q33 = q33.filter(|v| v.is_finite());
            entry.q66 = q66.filter(|v| v.is_finite());
        }
        entry.market_mean = mkt_mean.filter(|v| v.is_finite());
        if let (Some(w), Some(b), Some(mean)) =
            (is_wide, mv_bin, cell_mean.filter(|v| v.is_finite()))
            && (0..=1).contains(&w)
            && (0..=2).contains(&b)
        {
            entry.cell_means[w as usize][b as usize] = Some(mean);
        }
    }
    Ok(out)
}

pub(super) fn load_benchmark_rows(
    conn: &Connection,
    start: &str,
    end: &str,
    benchmark_index_code: &str,
) -> Result<HashMap<String, BenchmarkObservation>, String> {
    let mut stmt = conn
        .prepare(
            "SELECT trade_date, TRY_CAST(open AS DOUBLE), TRY_CAST(close AS DOUBLE) \
             FROM trigger_market_db.stock_data \
             WHERE adj_type='ind' AND ts_code=? AND trade_date>=? AND trade_date<=?",
        )
        .map_err(|e| format!("预编译基准指数行情查询失败: {e}"))?;
    let mut rows = stmt
        .query(params![benchmark_index_code, start, end])
        .map_err(|e| format!("查询基准指数行情失败: {e}"))?;
    let mut out = HashMap::new();
    while let Some(row) = rows
        .next()
        .map_err(|e| format!("读取基准指数行情失败: {e}"))?
    {
        let date: String = row.get(0).map_err(|e| format!("读取指数日期失败: {e}"))?;
        let open: Option<f64> = row.get(1).map_err(|e| format!("读取指数开盘价失败: {e}"))?;
        let close: Option<f64> = row.get(2).map_err(|e| format!("读取指数收盘价失败: {e}"))?;
        if let (Some(open), Some(close)) = (
            open.filter(|value| value.is_finite()),
            close.filter(|value| value.is_finite()),
        ) {
            out.insert(date, BenchmarkObservation { open, close });
        }
    }
    Ok(out)
}

#[derive(Clone, Copy)]
pub(super) struct SampleBuildContext<'a> {
    pub(super) schema: &'a MarketSchema,
    pub(super) all_trade_dates: &'a [String],
    pub(super) environment_fingerprints: &'a HashMap<String, Arc<ChannelFingerprint>>,
    pub(super) benchmark_rows: &'a HashMap<String, BenchmarkObservation>,
    pub(super) pool_segments: usize,
    pub(super) outcome_trade_days: usize,
    pub(super) target_trade_date: &'a str,
    pub(super) include_outcome: bool,
}

pub(super) fn build_samples_for_chunk(
    conn: &Connection,
    anchors: Vec<Anchor>,
    context: &SampleBuildContext<'_>,
    rule_catalog: &mut RuleCatalog,
    preloaded_rules: Option<HashMap<usize, Vec<RuleEvent>>>,
) -> Result<Vec<EventSample>, String> {
    let market_by_anchor = load_market_rows(conn, &anchors, context.schema)?;
    let chip_by_anchor = load_chip_rows(conn, &anchors)?;
    let rules_by_anchor = match preloaded_rules {
        Some(rules) => rules,
        None => load_rule_rows(conn, &anchors, rule_catalog)?,
    };
    let future_by_anchor = if context.include_outcome {
        load_future_rows(
            conn,
            &anchors,
            context.outcome_trade_days,
            context.target_trade_date,
        )?
    } else {
        HashMap::new()
    };
    let samples = anchors
        .into_par_iter()
        .filter_map(|anchor| {
            let market_rows = market_by_anchor.get(&anchor.id)?;
            if market_rows.len() < 3
                || market_rows.last().map(|r| r.trade_date.as_str())
                    != Some(anchor.end_trade_date.as_str())
            {
                return None;
            }
            let rules = rules_by_anchor
                .get(&anchor.id)
                .map(Vec::as_slice)
                .unwrap_or(&[]);
            let chip_rows = chip_by_anchor
                .get(&anchor.id)
                .map(Vec::as_slice)
                .unwrap_or(&[]);
            let window_dates = window_dates_for_anchor(&anchor, context.all_trade_dates);
            let trigger = build_trigger_fingerprint(rules, window_dates, context.pool_segments);
            let fingerprint = EventFingerprint {
                trigger,
                chip: build_chip_fingerprint(chip_rows, context.pool_segments),
                price_volume: build_channel_fingerprint(build_price_volume_channels(
                    market_rows,
                    context.pool_segments,
                    market_category_features(&anchor.ts_code, None),
                )),
                indicators: build_indicator_fingerprint(
                    market_rows,
                    &context.schema.indicator_columns,
                    context.pool_segments,
                ),
                market: context
                    .environment_fingerprints
                    .get(&anchor.end_trade_date)
                    .cloned()
                    .unwrap_or_else(|| -> Arc<ChannelFingerprint> {
                        static EMPTY: OnceLock<Arc<ChannelFingerprint>> = OnceLock::new();
                        Arc::clone(
                            EMPTY.get_or_init(|| Arc::new(build_channel_fingerprint(Vec::new()))),
                        )
                    }),
            };
            let outcome = if context.include_outcome {
                build_outcome(
                    &anchor.ts_code,
                    market_rows,
                    future_by_anchor
                        .get(&anchor.id)
                        .map(Vec::as_slice)
                        .unwrap_or(&[]),
                    context.outcome_trade_days,
                    context.benchmark_rows,
                    None,
                )
            } else {
                None
            };
            if context.include_outcome && outcome.is_none() {
                return None;
            }
            Some(EventSample {
                fingerprint,
                trigger_count: rules.len(),
                outcome,
                anchor,
            })
        })
        .collect();
    Ok(samples)
}

pub(super) fn weighted_quantile(values: &[(f64, f64)], quantile: f64) -> Option<f64> {
    let mut finite = values
        .iter()
        .copied()
        .filter(|(value, weight)| value.is_finite() && weight.is_finite() && *weight > EPS)
        .collect::<Vec<_>>();
    if finite.is_empty() {
        return None;
    }
    finite.sort_by(|a, b| a.0.total_cmp(&b.0));
    let total_weight = finite.iter().map(|(_, weight)| weight).sum::<f64>();
    let target_weight = quantile.clamp(0.0, 1.0) * total_weight;
    let mut cumulative_weight = 0.0;
    for (value, weight) in &finite {
        cumulative_weight += weight;
        if cumulative_weight + EPS >= target_weight {
            return Some(*value);
        }
    }
    finite.last().map(|(value, _)| *value)
}

pub(super) fn weighted_winsorized_mean(values: &[(f64, f64)], tail_fraction: f64) -> Option<f64> {
    let lower = weighted_quantile(values, tail_fraction)?;
    let upper = weighted_quantile(values, 1.0 - tail_fraction)?;
    let (weighted_sum, weight_sum) = values
        .iter()
        .filter(|(value, weight)| value.is_finite() && weight.is_finite() && *weight > EPS)
        .fold((0.0, 0.0), |(sum, total), (value, weight)| {
            (sum + value.clamp(lower, upper) * weight, total + weight)
        });
    (weight_sum > EPS).then_some(weighted_sum / weight_sum)
}

#[derive(Clone, Copy)]
pub(super) struct OutcomeSummarySample {
    pub(super) similarity_score: f64,
    pub(super) return_pct: f64,
    pub(super) excess_return_pct: Option<f64>,
    pub(super) mfe_pct: f64,
    pub(super) mae_pct: f64,
}

pub(super) fn summarize_outcomes(
    items: impl IntoIterator<Item = OutcomeSummarySample>,
) -> StrategyTriggerSimilarityOutcomeSummary {
    let weighted = items
        .into_iter()
        .map(|item| (item, (item.similarity_score / 100.0).powi(2)))
        .filter(|(_, w)| *w > EPS)
        .collect::<Vec<_>>();
    let weight_sum = weighted.iter().map(|(_, w)| w).sum::<f64>();
    let weight_sq_sum = weighted.iter().map(|(_, w)| w * w).sum::<f64>();
    if weight_sum <= EPS {
        return StrategyTriggerSimilarityOutcomeSummary {
            sample_count: 0,
            effective_sample_count: 0.0,
            weighted_return_pct: None,
            weighted_excess_return_pct: None,
            shrunk_excess_return_pct: None,
            weighted_positive_rate: None,
            weighted_median_excess_return_pct: None,
            winsorized_excess_return_pct: None,
            weighted_excess_positive_rate: None,
            weighted_mfe_pct: None,
            weighted_mae_pct: None,
        };
    }
    let average = |f: fn(&OutcomeSummarySample) -> f64| {
        weighted.iter().map(|(i, w)| f(i) * w).sum::<f64>() / weight_sum
    };
    let excess = weighted
        .iter()
        .filter_map(|(i, w)| i.excess_return_pct.map(|v| (v, *w)))
        .collect::<Vec<_>>();
    let excess_weight = excess.iter().map(|(_, w)| w).sum::<f64>();
    let weighted_excess = (excess_weight > EPS)
        .then(|| excess.iter().map(|(v, w)| v * w).sum::<f64>() / excess_weight);
    let weighted_median_excess = weighted_quantile(&excess, 0.5);
    let winsorized_excess = weighted_winsorized_mean(&excess, 0.1);
    let weighted_excess_positive_rate = (excess_weight > EPS).then(|| {
        excess
            .iter()
            .map(|(value, weight)| (*value > 0.0) as u8 as f64 * weight)
            .sum::<f64>()
            / excess_weight
            * 100.0
    });
    let effective = weight_sum * weight_sum / weight_sq_sum.max(EPS);
    StrategyTriggerSimilarityOutcomeSummary {
        sample_count: weighted.len(),
        effective_sample_count: effective,
        weighted_return_pct: Some(average(|i| i.return_pct)),
        weighted_excess_return_pct: weighted_excess,
        shrunk_excess_return_pct: weighted_excess
            .map(|v| v * effective / (effective + SHRINKAGE_STRENGTH)),
        weighted_positive_rate: Some(average(|i| (i.return_pct > 0.0) as u8 as f64) * 100.0),
        weighted_median_excess_return_pct: weighted_median_excess,
        winsorized_excess_return_pct: winsorized_excess,
        weighted_excess_positive_rate,
        weighted_mfe_pct: Some(average(|i| i.mfe_pct)),
        weighted_mae_pct: Some(average(|i| i.mae_pct)),
    }
}

pub(super) struct RatingWindow<'a> {
    pub index: usize,
    pub ts_code: &'a str,
    pub anchor_end: &'a str,
    pub outcome_start: &'a str,
    pub outcome_end: &'a str,
}

pub(super) fn select_rating_indices<'a>(
    windows: impl IntoIterator<Item = RatingWindow<'a>>,
    all_trade_dates: &[String],
    window_trade_days: usize,
    outcome_trade_days: usize,
) -> Vec<usize> {
    let same_stock_exclusion = window_trade_days.max(outcome_trade_days).max(1);
    let mut selected = Vec::<(RatingWindow<'_>, usize)>::with_capacity(RATING_SAMPLE_LIMIT);
    for window in windows {
        if window.outcome_start.is_empty() || window.outcome_start > window.outcome_end {
            continue;
        }
        let Ok(end_index) =
            all_trade_dates.binary_search_by(|date| date.as_str().cmp(window.anchor_end))
        else {
            continue;
        };
        let nearby_outcome_count = selected
            .iter()
            .filter(|(previous, _)| {
                previous.outcome_start <= window.outcome_end
                    && window.outcome_start <= previous.outcome_end
            })
            .count();
        if nearby_outcome_count >= RATING_MAX_PER_OUTCOME_WINDOW {
            continue;
        }
        if selected.iter().any(|(previous, previous_index)| {
            previous.ts_code == window.ts_code
                && (previous_index.abs_diff(end_index) < same_stock_exclusion
                    || (previous.outcome_start <= window.outcome_end
                        && window.outcome_start <= previous.outcome_end))
        }) {
            continue;
        }
        selected.push((window, end_index));
        if selected.len() >= RATING_SAMPLE_LIMIT {
            break;
        }
    }
    selected
        .into_iter()
        .map(|(window, _)| window.index)
        .collect()
}

pub(super) fn build_rating_sample(
    sorted_items: &[StrategyTriggerSimilarityRow],
    all_trade_dates: &[String],
    window_trade_days: usize,
    outcome_trade_days: usize,
) -> Vec<StrategyTriggerSimilarityRow> {
    select_rating_indices(
        sorted_items.iter().enumerate().filter_map(|(index, item)| {
            item.forward_excess_return_pct?;
            Some(RatingWindow {
                index,
                ts_code: &item.ts_code,
                anchor_end: &item.candidate_end_trade_date,
                outcome_start: &item.outcome_start_trade_date,
                outcome_end: &item.outcome_end_trade_date,
            })
        }),
        all_trade_dates,
        window_trade_days,
        outcome_trade_days,
    )
    .into_iter()
    .map(|index| sorted_items[index].clone())
    .collect()
}

#[cfg(test)]
mod tests {
    use crate::trigger_similarity::BenchmarkObservation;
    use crate::trigger_similarity::FutureObservation;
    use crate::trigger_similarity::sample::build_outcome;
    use crate::trigger_similarity::sample::build_rating_sample;
    use crate::trigger_similarity::sample::weighted_quantile;
    use crate::trigger_similarity::sample::weighted_winsorized_mean;
    use crate::trigger_similarity::test_support::*;

    #[test]
    fn robust_outcome_statistics_resist_large_positive_outlier() {
        let values = (0..9)
            .map(|value| (value as f64, 1.0))
            .chain(std::iter::once((100.0, 1.0)))
            .collect::<Vec<_>>();
        assert_eq!(weighted_quantile(&values, 0.5), Some(4.0));
        assert_eq!(weighted_quantile(&values, 0.9), Some(8.0));
        let winsorized = weighted_winsorized_mean(&values, 0.1).expect("winsorized mean");
        assert!((winsorized - 4.4).abs() < 1e-12);
    }

    #[test]
    fn outcome_uses_next_day_open_for_stock_and_benchmark() {
        let future = vec![
            FutureObservation {
                trade_date: "20240102".to_string(),
                open: 100.0,
                close: 105.0,
                high: 110.0,
                low: 95.0,
            },
            FutureObservation {
                trade_date: "20240103".to_string(),
                open: 106.0,
                close: 121.0,
                high: 125.0,
                low: 104.0,
            },
        ];
        let benchmark = std::collections::HashMap::from([
            (
                "20240102".to_string(),
                BenchmarkObservation {
                    open: 100.0,
                    close: 103.0,
                },
            ),
            (
                "20240103".to_string(),
                BenchmarkObservation {
                    open: 104.0,
                    close: 110.0,
                },
            ),
        ]);
        let outcome =
            build_outcome("000001.SZ", &[], &future, 2, &benchmark, None).expect("outcome");
        assert_eq!(outcome.start_trade_date, "20240102");
        assert!((outcome.return_pct - 21.0).abs() < 1e-9);
        assert!((outcome.excess_return_pct.expect("excess") - 11.0).abs() < 1e-9);
        assert!((outcome.mfe_pct - 25.0).abs() < 1e-9);
        assert!((outcome.peak_close_return_pct - 21.0).abs() < 1e-9);
        assert!((outcome.mae_pct + 5.0).abs() < 1e-9);
        let mut wick_only = future.clone();
        wick_only[1].close = 110.0;
        let outcome =
            build_outcome("000001.SZ", &[], &wick_only, 2, &benchmark, None).expect("wick outcome");
        assert!((outcome.mfe_pct - 25.0).abs() < 1e-9);
        assert!((outcome.peak_close_return_pct - 10.0).abs() < 1e-9);
    }

    #[test]
    fn rating_sample_rejects_overlapping_stock_and_market_windows() {
        let dates = (1..=12)
            .map(|day| format!("202401{day:02}"))
            .collect::<Vec<_>>();
        let rows = vec![
            similarity_row("A", "20240105"),
            similarity_row("A", "20240106"),
            similarity_row("B", "20240105"),
            similarity_row("C", "20240105"),
            similarity_row("D", "20240105"),
            similarity_row("E", "20240110"),
        ];
        let selected = build_rating_sample(&rows, &dates, 5, 3);
        assert_eq!(
            selected
                .iter()
                .map(|item| item.ts_code.as_str())
                .collect::<Vec<_>>(),
            vec!["A", "B", "C", "E"]
        );
    }

    #[test]
    fn rating_sample_uses_actual_outcome_dates_after_suspension() {
        let dates = (1..=30)
            .map(|day| format!("202401{day:02}"))
            .collect::<Vec<_>>();
        let rows = [
            ("A", 1, 2, 20),
            ("A", 8, 9, 13),
            ("B", 6, 7, 22),
            ("C", 11, 12, 24),
            ("D", 16, 17, 21),
            ("E", 21, 22, 26),
        ]
        .into_iter()
        .map(|(code, anchor, start, end)| {
            let mut row = similarity_row(code, &dates[anchor - 1]);
            row.outcome_start_trade_date = dates[start - 1].clone();
            row.outcome_end_trade_date = dates[end - 1].clone();
            row
        })
        .collect::<Vec<_>>();
        let selected = build_rating_sample(&rows, &dates, 5, 3);
        assert_eq!(
            selected
                .iter()
                .map(|row| row.ts_code.as_str())
                .collect::<Vec<_>>(),
            vec!["A", "B", "C", "E"]
        );
    }
}
