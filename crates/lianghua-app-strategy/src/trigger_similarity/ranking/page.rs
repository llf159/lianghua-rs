use crate::trigger_similarity::ranking::store::{
    config_key, get_strategy_trigger_similarity_active_config, has_legacy_ranking_schema,
    load_data_signature, parse_config_key, table_exists,
};
use crate::trigger_similarity::ranking::{
    ALGORITHM_VERSION, RankingDiagnostics, RankingMeta, StrategyTriggerRankingMatch,
    StrategyTriggerRankingPageData, StrategyTriggerRankingRow,
};
use crate::trigger_similarity::*;

use super::store::open_ranking_conn;
use crate::trigger_similarity::load::resolve_benchmark_index_code;
use crate::utils::utils::board_category;
use duckdb::Connection;
use duckdb::params;
use lianghua_app_shared::{
    build_concepts_map, build_core_concepts_map, build_name_map, build_total_mv_map,
};
#[allow(clippy::too_many_arguments)]
pub fn get_strategy_trigger_similarity_ranking_page(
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
    ts_code: Option<String>,
    sample_gap_trade_days: Option<u32>,
    sort_mode: Option<String>,
) -> Result<StrategyTriggerRankingPageData, String> {
    let source_path = source_path.trim().to_string();
    if source_path.is_empty() {
        return Err("source_path 不能为空".to_string());
    }
    let conn = open_ranking_conn(&source_path)?;
    let available_trade_dates = if table_exists(&conn, "strategy_trigger_similarity_rank_meta")? {
        let mut stmt = conn
            .prepare("SELECT DISTINCT trade_date FROM strategy_trigger_similarity_rank_meta ORDER BY trade_date DESC")
            .map_err(|e| format!("预编译相似榜日期失败: {e}"))?;
        stmt.query_map([], |row| row.get::<_, String>(0))
            .map_err(|e| format!("查询相似榜日期失败: {e}"))?
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| format!("读取相似榜日期失败: {e}"))?
    } else {
        Vec::new()
    };
    // 展示保存的榜单，不把相似榜日期回退到另一份评分快照的日期。
    let resolved_trade_date = match trade_date.filter(|value| !value.trim().is_empty()) {
        Some(date) => lianghua_app_shared::normalize_trade_date(&date)
            .ok_or_else(|| format!("排名日期格式无效: {date}"))?,
        None => available_trade_dates.first().cloned().unwrap_or_default(),
    };
    let use_latest_config = window_trade_days.is_none()
        && pool_segments.is_none()
        && outcome_trade_days.is_none()
        && benchmark_index_code.is_none();
    let latest_config = if use_latest_config {
        get_strategy_trigger_similarity_active_config(&conn)?
            .map(|config| {
                (
                    config.window_trade_days,
                    config.pool_segments,
                    config.outcome_trade_days,
                    config.sample_gap_trade_days,
                    config.benchmark_index_code,
                )
            })
            .or_else(|| {
                (|conn: &Connection, trade_date: &str| -> Result<Option<String>, String> {
                    if !table_exists(conn, "strategy_trigger_similarity_rank_meta")? {
                        return Ok(None);
                    }
                    let mut stmt = conn
                        .prepare(
                            "SELECT config_key FROM strategy_trigger_similarity_rank_meta \
             WHERE trade_date=? AND config_key LIKE ? \
             ORDER BY generated_at_epoch_seconds DESC LIMIT 1",
                        )
                        .map_err(|e| format!("预编译最新走势相似配置读取失败: {e}"))?;
                    let mut rows = stmt
                        .query(params![trade_date, format!("{ALGORITHM_VERSION}:%")])
                        .map_err(|e| format!("查询最新走势相似配置失败: {e}"))?;
                    let Some(row) = rows
                        .next()
                        .map_err(|e| format!("读取最新走势相似配置失败: {e}"))?
                    else {
                        return Ok(None);
                    };
                    row.get(0)
                        .map(Some)
                        .map_err(|e| format!("读取最新走势相似配置键失败: {e}"))
                })(&conn, &resolved_trade_date)
                .ok()
                .and_then(|key| key.as_deref().and_then(parse_config_key))
            })
    } else {
        None
    };
    let window_trade_days = latest_config
        .as_ref()
        .map(|value| value.0)
        .or_else(|| window_trade_days.map(|v| v as usize).filter(|v| *v >= 3))
        .unwrap_or(DEFAULT_WINDOW_TRADE_DAYS);
    let pool_segments = latest_config
        .as_ref()
        .map(|value| value.1)
        .or_else(|| pool_segments.map(|v| v as usize).filter(|v| *v > 0))
        .unwrap_or(DEFAULT_POOL_SEGMENTS)
        .min(MAX_POOL_SEGMENTS)
        .min(window_trade_days);
    let outcome_trade_days = latest_config
        .as_ref()
        .map(|value| value.2)
        .or_else(|| outcome_trade_days.map(|v| v as usize).filter(|v| *v > 0))
        .unwrap_or(DEFAULT_OUTCOME_TRADE_DAYS);
    let sample_gap_trade_days = sample_gap_trade_days
        .map(|v| v as usize)
        .or_else(|| latest_config.as_ref().map(|value| value.3))
        .unwrap_or(MIN_SAMPLE_GAP_TRADE_DAYS);
    let benchmark_index_code = resolve_benchmark_index_code(
        latest_config
            .as_ref()
            .map(|value| value.4.as_str())
            .or(benchmark_index_code.as_deref()),
    )?;
    let limit = limit
        .map(|v| v as usize)
        .filter(|v| *v > 0)
        .unwrap_or(100)
        .min(5_000);
    let ts_code = ts_code
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
        .map(|value| value.to_uppercase());
    let key = config_key(
        window_trade_days,
        pool_segments,
        outcome_trade_days,
        sample_gap_trade_days,
        &benchmark_index_code,
    );
    let meta = (|conn: &Connection,
                 trade_date: &str,
                 config_key: &str|
     -> Result<Option<RankingMeta>, String> {
        if !table_exists(conn, "strategy_trigger_similarity_rank_meta")? {
            return Ok(None);
        }
        let mut stmt = conn
            .prepare(
                r#"
            SELECT data_signature, generated_at_epoch_seconds, historical_cutoff_date,
                   universe_count, ranked_count, candidate_universe_count,
                   candidate_anchor_count, evaluated_anchor_count, elapsed_ms, timings_json
            FROM strategy_trigger_similarity_rank_meta
            WHERE trade_date=? AND config_key=?
            ORDER BY generated_at_epoch_seconds DESC LIMIT 1
            "#,
            )
            .map_err(|e| format!("预编译相似排行元数据读取失败: {e}"))?;
        let mut rows = stmt
            .query(params![trade_date, config_key])
            .map_err(|e| format!("查询相似排行元数据失败: {e}"))?;
        let Some(row) = rows
            .next()
            .map_err(|e| format!("读取相似排行元数据失败: {e}"))?
        else {
            return Ok(None);
        };
        let timings_json: String = row.get(9).map_err(|e| format!("读取计时信息失败: {e}"))?;
        Ok(Some(RankingMeta {
            data_signature: row.get(0).map_err(|e| format!("读取数据签名失败: {e}"))?,
            generated_at_epoch_seconds: row.get(1).map_err(|e| format!("读取生成时间失败: {e}"))?,
            historical_cutoff_date: row.get(2).map_err(|e| format!("读取历史截止日失败: {e}"))?,
            universe_count: row
                .get::<_, i64>(3)
                .map_err(|e| format!("读取股票池数量失败: {e}"))?
                .max(0) as usize,
            ranked_count: row
                .get::<_, i64>(4)
                .map_err(|e| format!("读取排行数量失败: {e}"))?
                .max(0) as usize,
            candidate_universe_count: row
                .get::<_, i64>(5)
                .map_err(|e| format!("读取候选全集失败: {e}"))?
                .max(0) as usize,
            candidate_anchor_count: row
                .get::<_, i64>(6)
                .map_err(|e| format!("读取候选锚点失败: {e}"))?
                .max(0) as usize,
            evaluated_anchor_count: row
                .get::<_, i64>(7)
                .map_err(|e| format!("读取有效锚点失败: {e}"))?
                .max(0) as usize,
            elapsed_ms: row
                .get::<_, i64>(8)
                .map_err(|e| format!("读取计算耗时失败: {e}"))?
                .max(0) as u64,
            timings: serde_json::from_str(&timings_json).unwrap_or_default(),
        }))
    })(&conn, &resolved_trade_date, &key)?;
    let candidate_gap_trade_days = outcome_trade_days.max(sample_gap_trade_days);
    let local_historical_cutoff_date = if meta.is_some() {
        let (cutoff, count, latest): (Option<String>, i64, Option<String>) = conn
            .query_row(
                "SELECT MIN(trade_date), COUNT(*), MAX(trade_date) FROM (
                    SELECT DISTINCT trade_date FROM strategy_triggers
                    WHERE trade_date <= ? ORDER BY trade_date DESC LIMIT ?
                )",
                params![
                    resolved_trade_date,
                    candidate_gap_trade_days.saturating_add(1) as i64
                ],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .map_err(|e| format!("读取相似榜本地历史范围失败: {e}"))?;
        if count as usize > candidate_gap_trade_days
            && latest.as_deref() == Some(&resolved_trade_date)
        {
            cutoff
        } else {
            None
        }
    } else {
        None
    };
    let input_signature_verified = local_historical_cutoff_date.is_some();
    let current_signature = if input_signature_verified {
        load_data_signature(&conn, &source_path, &resolved_trade_date)?
    } else {
        meta.as_ref()
            .map(|value| value.data_signature.clone())
            .unwrap_or_default()
    };
    let version_matches = get_strategy_trigger_similarity_active_config(&conn)?
        .map_or(meta.is_none(), |config| {
            config.algorithm_version == ALGORITHM_VERSION
        });
    let legacy_schema = has_legacy_ranking_schema(&conn)?;
    let is_fresh = !legacy_schema
        && version_matches
        && meta.as_ref().is_some_and(|value| {
            !input_signature_verified || value.data_signature == current_signature
        });
    let stale_reason = if legacy_schema {
        Some("相似榜表结构已升级为攻守分化双榜列，请重新计算后使用".to_string())
    } else if !version_matches {
        Some("相似榜算法已升级，请重新计算后使用".to_string())
    } else {
        match &meta {
            None => Some("尚未计算该日期的全市场排行榜".to_string()),
            Some(value)
                if input_signature_verified && value.data_signature != current_signature =>
            {
                Some("行情或策略触发数据已更新，已存排行榜自动失效".to_string())
            }
            Some(_) => None,
        }
    };
    let order_clause = match sort_mode.as_deref().map(str::trim) {
        Some("defense") => "defense_rank NULLS LAST, ts_code",
        Some("upside") => {
            "expected_peak_close_pct DESC NULLS LAST, expected_s15_rate DESC NULLS LAST, ts_code"
        }
        _ => "rank NULLS LAST, ts_code",
    };
    let outer_order_clause = match sort_mode.as_deref().map(str::trim) {
        Some("defense") => "r.defense_rank NULLS LAST, r.ts_code",
        Some("upside") => {
            "r.expected_peak_close_pct DESC NULLS LAST, r.expected_s15_rate DESC NULLS LAST, r.ts_code"
        }
        _ => "r.rank NULLS LAST, r.ts_code",
    };
    let items = if is_fresh {
        (|conn: &Connection,
          trade_date: &str,
          config_key: &str,
          limit: usize|
         -> Result<Vec<StrategyTriggerRankingRow>, String> {
            if !table_exists(conn, "strategy_trigger_similarity_rank")? {
                return Ok(Vec::new());
            }
            let sql = format!(
                r#"
            WITH ranked AS (
                SELECT rank, defense_rank, ts_code, name, industry, concept, original_score, original_rank,
                       ranking_score, defense_score, prediction_signal, defense_signal, confidence, sample_count,
                       effective_sample_count, expected_return_pct, expected_excess_return_pct,
                       expected_board_mv_excess_pct, shrunk_excess_return_pct, excess_positive_rate,
                       expected_mfe_pct, expected_peak_close_pct, expected_mae_pct,
                       expected_dd8_rate, expected_s15_rate, average_similarity, best_similarity, trigger_count,
                       diag_status, diag_background_p90, diag_similarity_lift,
                       diag_excess_return_std_pct, diag_outcome_period_count,
                       pos_ts_code, pos_name, pos_candidate_end_date, pos_outcome_start_date,
                       pos_outcome_end_date, pos_similarity_score, pos_forward_excess_return_pct,
                       neg_ts_code, neg_name, neg_candidate_end_date, neg_outcome_start_date,
                       neg_outcome_end_date, neg_similarity_score, neg_forward_excess_return_pct
                FROM strategy_trigger_similarity_rank
                WHERE trade_date=? AND config_key=?
                  AND (
                    COALESCE(?, '') = ''
                    OR UPPER(ts_code) = ?
                  )
                ORDER BY {order_clause}
                LIMIT ?
            ),
            recent_dates AS (
                SELECT DISTINCT trade_date
                FROM strategy_triggers
                WHERE trade_date <= ?
                ORDER BY trade_date DESC
                LIMIT 3
            ),
            recent_triggers AS (
                SELECT ts_code,
                       STRING_AGG(rule_name, chr(31) ORDER BY last_trade_date DESC, rule_name ASC) AS recent_triggers_3d
                FROM (
                    SELECT st.ts_code,
                           st.rule_name,
                           MAX(st.trade_date) AS last_trade_date
                    FROM strategy_triggers st
                    JOIN recent_dates rd ON rd.trade_date = st.trade_date
                    JOIN ranked r ON r.ts_code = st.ts_code
                    WHERE COALESCE(TRIM(st.rule_name), '') <> ''
                    GROUP BY st.ts_code, st.rule_name
                )
                GROUP BY ts_code
            )
            SELECT r.*, rt.recent_triggers_3d
            FROM ranked r
            LEFT JOIN recent_triggers rt ON rt.ts_code = r.ts_code
            ORDER BY {outer_order_clause}
            "#
            );
            let mut stmt = conn
                .prepare(&sql)
                .map_err(|e| format!("预编译相似排行读取失败: {e}"))?;
            let mut rows = stmt
                .query(params![
                    trade_date,
                    config_key,
                    ts_code,
                    ts_code,
                    limit as i64,
                    trade_date
                ])
                .map_err(|e| format!("查询相似排行失败: {e}"))?;
            let mut out = Vec::new();
            while let Some(row) = rows.next().map_err(|e| format!("读取相似排行失败: {e}"))?
            {
                let diagnostics = RankingDiagnostics {
                    status: row.get(28).map_err(|e| format!("读取诊断状态失败: {e}"))?,
                    background_similarity_p90: row
                        .get(29)
                        .map_err(|e| format!("读取背景分位失败: {e}"))?,
                    similarity_lift: row.get(30).map_err(|e| format!("读取匹配提升失败: {e}"))?,
                    excess_return_std_pct: row
                        .get(31)
                        .map_err(|e| format!("读取超额分歧失败: {e}"))?,
                    outcome_period_count: row
                        .get::<_, i64>(32)
                        .map_err(|e| format!("读取后验期数失败: {e}"))?
                        .max(0) as usize,
                };
                let mut top_matches = Vec::with_capacity(2);
                for (base_idx, template_class) in [(33usize, 1i8), (40usize, -1i8)] {
                    if let Some(match_ts_code) = row
                        .get::<_, Option<String>>(base_idx)
                        .map_err(|e| format!("读取代表案例代码失败: {e}"))?
                    {
                        top_matches.push(StrategyTriggerRankingMatch {
                            ts_code: match_ts_code,
                            name: row
                                .get(base_idx + 1)
                                .map_err(|e| format!("读取代表案例名称失败: {e}"))?,
                            candidate_start_trade_date: String::new(),
                            candidate_end_trade_date: row
                                .get::<_, Option<String>>(base_idx + 2)
                                .map_err(|e| format!("读取代表案例结束日失败: {e}"))?
                                .unwrap_or_default(),
                            outcome_start_trade_date: row
                                .get::<_, Option<String>>(base_idx + 3)
                                .map_err(|e| format!("读取代表案例后验起日失败: {e}"))?
                                .unwrap_or_default(),
                            outcome_end_trade_date: row
                                .get::<_, Option<String>>(base_idx + 4)
                                .map_err(|e| format!("读取代表案例后验止日失败: {e}"))?
                                .unwrap_or_default(),
                            template_class,
                            similarity_score: row
                                .get::<_, Option<f64>>(base_idx + 5)
                                .map_err(|e| format!("读取代表案例相似度失败: {e}"))?
                                .unwrap_or(0.0),
                            forward_excess_return_pct: row
                                .get(base_idx + 6)
                                .map_err(|e| format!("读取代表案例超额失败: {e}"))?,
                            mfe_pct: 0.0,
                            peak_close_return_pct: None,
                            mae_pct: 0.0,
                        });
                    }
                }
                out.push(StrategyTriggerRankingRow {
                    rank: row
                        .get::<_, Option<i64>>(0)
                        .map_err(|e| format!("读取排名失败: {e}"))?
                        .map(|value| value.max(0) as usize),
                    defense_rank: row
                        .get::<_, Option<i64>>(1)
                        .map_err(|e| format!("读取排雷排名失败: {e}"))?
                        .map(|value| value.max(0) as usize),
                    ts_code: row.get(2).map_err(|e| format!("读取代码失败: {e}"))?,
                    name: row.get(3).map_err(|e| format!("读取名称失败: {e}"))?,
                    industry: row.get(4).map_err(|e| format!("读取行业失败: {e}"))?,
                    concept: row.get(5).map_err(|e| format!("读取概念失败: {e}"))?,
                    core_concept: None,
                    board: None,
                    original_score: row.get(6).map_err(|e| format!("读取原始分失败: {e}"))?,
                    original_rank: row.get(7).map_err(|e| format!("读取原始排名失败: {e}"))?,
                    recent_triggers_3d: row
                        .get::<_, Option<String>>(47)
                        .map_err(|e| format!("读取三日内触发策略失败: {e}"))?
                        .map(|joined| {
                            joined
                                .split('\x1f')
                                .filter(|name| !name.is_empty())
                                .map(str::to_string)
                                .collect()
                        })
                        .unwrap_or_default(),
                    ranking_score: row.get(8).map_err(|e| format!("读取排行分失败: {e}"))?,
                    defense_score: row.get(9).map_err(|e| format!("读取排雷分失败: {e}"))?,
                    prediction_signal: row.get(10).map_err(|e| format!("读取预测信号失败: {e}"))?,
                    defense_signal: row.get(11).map_err(|e| format!("读取排雷信号失败: {e}"))?,
                    confidence: row.get(12).map_err(|e| format!("读取样本支持失败: {e}"))?,
                    sample_count: row
                        .get::<_, i64>(13)
                        .map_err(|e| format!("读取样本数失败: {e}"))?
                        .max(0) as usize,
                    effective_sample_count: row
                        .get(14)
                        .map_err(|e| format!("读取有效样本失败: {e}"))?,
                    expected_return_pct: row
                        .get(15)
                        .map_err(|e| format!("读取预期收益失败: {e}"))?,
                    expected_excess_return_pct: row
                        .get(16)
                        .map_err(|e| format!("读取预期超额失败: {e}"))?,
                    expected_board_mv_excess_pct: row
                        .get(17)
                        .map_err(|e| format!("读取同板同市值超额失败: {e}"))?,
                    shrunk_excess_return_pct: row
                        .get(18)
                        .map_err(|e| format!("读取收缩超额失败: {e}"))?,
                    excess_positive_rate: row
                        .get(19)
                        .map_err(|e| format!("读取超额胜率失败: {e}"))?,
                    expected_mfe_pct: row.get(20).map_err(|e| format!("读取MFE失败: {e}"))?,
                    expected_peak_close_pct: row
                        .get(21)
                        .map_err(|e| format!("读取收盘峰值失败: {e}"))?,
                    expected_mae_pct: row.get(22).map_err(|e| format!("读取MAE失败: {e}"))?,
                    expected_dd8_rate: row
                        .get(23)
                        .map_err(|e| format!("读取爆雷发生率失败: {e}"))?,
                    expected_s15_rate: row
                        .get(24)
                        .map_err(|e| format!("读取冲高15%发生率失败: {e}"))?,
                    average_similarity: row
                        .get(25)
                        .map_err(|e| format!("读取平均相似度失败: {e}"))?,
                    best_similarity: row
                        .get(26)
                        .map_err(|e| format!("读取最佳相似度失败: {e}"))?,
                    trigger_count: row
                        .get::<_, i64>(27)
                        .map_err(|e| format!("读取触发数失败: {e}"))?
                        .max(0) as usize,
                    total_mv_yi: None,
                    top_matches,
                    diagnostics,
                });
            }
            Ok(out)
        })(&conn, &resolved_trade_date, &key, limit)?
    } else {
        Vec::new()
    };
    let name_map = build_name_map(&source_path).unwrap_or_default();
    let total_mv_map = build_total_mv_map(&source_path).unwrap_or_default();
    let concept_map = build_concepts_map(&source_path).unwrap_or_default();
    let core_concept_map = build_core_concepts_map(&source_path).unwrap_or_default();
    let exclude_st_board = exclude_st_board.unwrap_or(false);
    let board_filters: Vec<String> = boards
        .unwrap_or_default()
        .into_iter()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty() && value != "全部")
        .collect();
    let mut items = items;
    items = items
        .into_iter()
        .filter_map(|mut row| {
            let board_value = board_category(
                &row.ts_code,
                name_map.get(&row.ts_code).map(|value| value.as_str()),
            )
            .to_string();
            if exclude_st_board && board_value == "ST" {
                return None;
            }
            if !board_filters.is_empty() && !board_filters.iter().any(|b| b == &board_value) {
                return None;
            }
            let total_mv = total_mv_map.get(&row.ts_code).copied();
            if let Some(min_v) = total_mv_min {
                if total_mv.unwrap_or(f64::NEG_INFINITY) < min_v {
                    return None;
                }
            }
            if let Some(max_v) = total_mv_max {
                if total_mv.unwrap_or(f64::NEG_INFINITY) > max_v {
                    return None;
                }
            }
            row.board = Some(board_value);
            row.total_mv_yi = total_mv;
            if let Some(active_concept) = concept_map.get(&row.ts_code) {
                row.concept = Some(active_concept.clone());
            }
            row.core_concept = core_concept_map.get(&row.ts_code).cloned();
            Some(row)
        })
        .collect();
    Ok(StrategyTriggerRankingPageData {
        available_trade_dates,
        resolved_trade_date,
        historical_cutoff_date: meta
            .as_ref()
            .map(|value| value.historical_cutoff_date.clone())
            .or(local_historical_cutoff_date)
            .unwrap_or_default(),
        window_trade_days,
        pool_segments,
        outcome_trade_days,
        benchmark_index_code,
        algorithm_version: ALGORITHM_VERSION.to_string(),
        data_signature: current_signature,
        generated_at_epoch_seconds: meta.as_ref().map(|value| value.generated_at_epoch_seconds),
        is_fresh,
        input_signature_verified,
        stale_reason,
        universe_count: meta.as_ref().map_or(0, |value| value.universe_count),
        ranked_count: meta.as_ref().map_or(0, |value| value.ranked_count),
        candidate_universe_count: meta
            .as_ref()
            .map_or(0, |value| value.candidate_universe_count),
        candidate_anchor_count: meta
            .as_ref()
            .map_or(0, |value| value.candidate_anchor_count),
        evaluated_anchor_count: meta
            .as_ref()
            .map_or(0, |value| value.evaluated_anchor_count),
        elapsed_ms: meta.as_ref().map(|value| value.elapsed_ms),
        timings: meta.map_or_else(Vec::new, |value| value.timings),
        items,
    })
}
