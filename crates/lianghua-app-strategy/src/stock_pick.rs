use std::collections::{HashMap, HashSet};

use duckdb::params;
use rayon::prelude::*;
use serde::Serialize;

use crate::{
    data::tools::{
        CyqChenFieldInjector, FiveDayFieldInjector, FundamentalFieldInjector, SectorFieldInjector,
        SimilarityRankFieldInjector, calc_query_need_rows, calc_query_start_date,
        collect_used_cyq_chen_runtime_keys, collect_used_five_day_runtime_keys_with_source,
        collect_used_fundamental_runtime_keys, collect_used_sector_runtime_keys,
        cyq_chen_runtime_key_names, fundamental_runtime_key_names, inject_stock_extra_fields,
        load_st_list, load_total_share_map, rt_max_len, sector_keys_need_close,
        sector_keys_need_stock_mf5, sector_runtime_key_names,
    },
    data::{
        DataReader, RuntimeKeyCollectOptions, ScoreRule, collect_runtime_keys_from_expr_programs,
        expr_program_uses_runtime_key, result_db_path, runtime::row_into_rt,
    },
    expr::{
        eval::Value,
        parser::Stmts,
        validation::{
            estimate_expression_warmup, parse_expression_program, validate_expression_functions,
        },
    },
    utils::utils::board_category,
};

use lianghua_app_shared::{
    build_area_map, build_concepts_map, build_core_concepts_map, build_industry_map,
    build_name_map, build_total_mv_map, filter_mv,
};

const DEFAULT_ADJ_TYPE: &str = "qfq";
const BOARD_ALL: &str = "全部";
const BOARD_ST: &str = "ST";

#[derive(Debug, Clone, Copy)]
enum PickScopeWay {
    Last,
    Any,
    Each,
    Recent,
    Consec(usize),
}

#[derive(Debug, Serialize)]
pub struct StockPickOptionsData {
    pub trade_date_options: Vec<String>,
    pub latest_trade_date: Option<String>,
    pub score_trade_date_options: Vec<String>,
    pub latest_score_trade_date: Option<String>,
    pub concept_options: Vec<String>,
    pub area_options: Vec<String>,
    pub industry_options: Vec<String>,
    pub strategy_options: Vec<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct StockPickRow {
    pub ts_code: String,
    pub name: Option<String>,
    pub board: String,
    pub concept: Option<String>,
    pub core_concept: Option<String>,
    pub latest_trigger_trade_date: Option<String>,
    pub pick_note: String,
}

#[derive(Debug, Serialize)]
pub struct StockPickResultData {
    pub rows: Vec<StockPickRow>,
    pub resolved_start_date: Option<String>,
    pub resolved_end_date: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct ExpressionStockPickTemplateValidationData {
    pub normalized_expression: String,
    pub warmup_need: usize,
    pub message: String,
}

#[derive(Debug)]
enum ScopeHit {
    Bool(bool),
    Count(usize),
    Recent(Option<usize>),
}

#[derive(Debug, Clone, Copy, Default)]
struct RankScoreInfo {
    rank: Option<f64>,
    score: Option<f64>,
}

fn parse_scope_way(
    scope_way: &str,
    consec_threshold: Option<usize>,
) -> Result<PickScopeWay, String> {
    match scope_way.trim().to_ascii_uppercase().as_str() {
        "LAST" => Ok(PickScopeWay::Last),
        "ANY" => Ok(PickScopeWay::Any),
        "EACH" => Ok(PickScopeWay::Each),
        "RECENT" => Ok(PickScopeWay::Recent),
        "CONSEC" => {
            let threshold = consec_threshold.unwrap_or(2);
            if threshold == 0 {
                return Err("连续命中阈值必须 >= 1".to_string());
            }
            Ok(PickScopeWay::Consec(threshold))
        }
        other => Err(format!("不支持的选股方法: {other}")),
    }
}

fn load_trade_date_options(source_path: &str) -> Result<Vec<String>, String> {
    let source_db = crate::data::source_db_path(source_path);
    let source_db_str = source_db
        .to_str()
        .ok_or_else(|| "原始库路径不是有效UTF-8".to_string())?;
    let conn =
        crate::data::open_db_readonly(source_db_str).map_err(|e| format!("打开原始库失败: {e}"))?;
    let mut stmt = conn
        .prepare(
            r#"
            SELECT DISTINCT trade_date
            FROM stock_data
            WHERE adj_type = ?
            ORDER BY trade_date ASC
            "#,
        )
        .map_err(|e| format!("预编译交易日查询失败: {e}"))?;
    let mut rows = stmt
        .query(params![DEFAULT_ADJ_TYPE])
        .map_err(|e| format!("读取交易日失败: {e}"))?;

    let mut out = Vec::new();
    while let Some(row) = rows.next().map_err(|e| format!("读取交易日行失败: {e}"))? {
        let trade_date: String = row.get(0).map_err(|e| format!("读取交易日字段失败: {e}"))?;
        out.push(trade_date);
    }
    Ok(out)
}

fn split_concept_items(value: &str) -> Vec<String> {
    let normalized = value.trim();
    if normalized.is_empty() {
        return Vec::new();
    }

    let parts: Vec<String> = normalized
        .split(|ch| matches!(ch, ';' | ',' | '，' | '；' | '|' | '、' | '/' | '\n'))
        .map(str::trim)
        .filter(|item| !item.is_empty())
        .map(ToOwned::to_owned)
        .collect();

    if parts.is_empty() {
        vec![normalized.to_string()]
    } else {
        let mut uniq = Vec::new();
        let mut seen = HashSet::new();
        for item in parts {
            if seen.insert(item.clone()) {
                uniq.push(item);
            }
        }
        uniq
    }
}

fn unique_sorted_options(values: impl IntoIterator<Item = String>) -> Vec<String> {
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for value in values {
        let trimmed = value.trim().to_string();
        if trimmed.is_empty() || !seen.insert(trimmed.clone()) {
            continue;
        }
        out.push(trimmed);
    }
    out.sort();
    out
}

pub fn get_stock_pick_options(source_path: &str) -> Result<StockPickOptionsData, String> {
    let trade_date_options = load_trade_date_options(source_path)?;
    let latest_trade_date = trade_date_options.last().cloned();
    let score_trade_date_options = {
        let result_db = result_db_path(source_path);
        if !result_db.exists() {
            Vec::new()
        } else {
            let result_db_str = result_db
                .to_str()
                .ok_or_else(|| "结果库路径不是有效UTF-8".to_string())?;
            let conn = crate::data::open_db_readonly(result_db_str)
                .map_err(|e| format!("打开结果库失败: {e}"))?;
            let mut stmt = conn
                .prepare(
                    "SELECT DISTINCT trade_date FROM strategy_triggers ORDER BY trade_date ASC",
                )
                .map_err(|e| format!("预编译评分交易日查询失败: {e}"))?;
            let mut rows = stmt
                .query([])
                .map_err(|e| format!("读取评分交易日失败: {e}"))?;

            let mut out = Vec::new();
            while let Some(row) = rows
                .next()
                .map_err(|e| format!("读取评分交易日行失败: {e}"))?
            {
                let trade_date: String = row
                    .get(0)
                    .map_err(|e| format!("读取评分交易日字段失败: {e}"))?;
                out.push(trade_date);
            }
            out
        }
    };
    let latest_score_trade_date = score_trade_date_options.last().cloned();
    let mut concept_options = build_concepts_map(source_path)
        .unwrap_or_default()
        .into_values()
        .flat_map(|value| split_concept_items(&value))
        .collect::<HashSet<_>>()
        .into_iter()
        .collect::<Vec<_>>();
    concept_options.sort();
    let area_options = unique_sorted_options(build_area_map(source_path)?.into_values());
    let industry_options = unique_sorted_options(build_industry_map(source_path)?.into_values());
    let strategy_options = ScoreRule::load_rules(source_path)?
        .into_iter()
        .map(|rule| rule.name)
        .collect();

    Ok(StockPickOptionsData {
        trade_date_options,
        latest_trade_date,
        score_trade_date_options,
        latest_score_trade_date,
        concept_options,
        area_options,
        industry_options,
        strategy_options,
    })
}

fn estimate_custom_warmup(stmts: &Stmts, scope_way: PickScopeWay) -> Result<usize, String> {
    let expression_need = estimate_expression_warmup(stmts)?;

    let extra_need = match scope_way {
        PickScopeWay::Last => 0,
        PickScopeWay::Any | PickScopeWay::Each | PickScopeWay::Recent => 0,
        PickScopeWay::Consec(threshold) => threshold.saturating_sub(1),
    };

    Ok(expression_need + extra_need)
}

fn collect_expression_stock_pick_runtime_keys(stmts: &Stmts) -> HashSet<String> {
    let cyq_chen_keys = cyq_chen_runtime_key_names();
    let fundamental_keys = fundamental_runtime_key_names();
    let sector_keys = sector_runtime_key_names();
    let used_fundamental = collect_used_fundamental_runtime_keys(&[stmts]);
    let used_sector = collect_used_sector_runtime_keys(&[stmts]);
    let injected_keys = (["RANK", "SCORE", "ZHANG", "TOTAL_MV_YI"])
        .iter()
        .copied()
        .chain(crate::data::SIMILARITY_RUNTIME_FIELDS)
        .chain(cyq_chen_keys)
        .chain(fundamental_keys)
        .chain(sector_keys)
        .collect::<Vec<_>>();

    let mut keys = collect_runtime_keys_from_expr_programs(
        &[stmts],
        RuntimeKeyCollectOptions {
            always_keys: &[],
            injected_keys: &injected_keys,
            aliases: &([]),
        },
    );
    if used_fundamental.contains("FREE_MV") || sector_keys_need_close(&used_sector) {
        keys.insert("C".to_string());
    }
    if sector_keys_need_stock_mf5(&used_sector) {
        for dep in ["AMOUNT", "B_LG_A", "S_LG_A", "B_ELG_A", "S_ELG_A"] {
            keys.insert(dep.to_string());
        }
    }
    keys
}

pub fn validate_expression_stock_pick_template_expression(
    source_path: &str,
    expression: String,
) -> Result<ExpressionStockPickTemplateValidationData, String> {
    let normalized_expression = expression.trim().to_string();
    if normalized_expression.is_empty() {
        return Err("表达式不能为空".to_string());
    }

    let validator = crate::data::expr_validation::RegionValidationContext::new(
        crate::data::expr_validation::ExpressionRegion::ExpressionStockPick,
        Some(source_path),
        None,
    );
    let (stmts, _) = validator.validate_expression(&normalized_expression)?;
    let warmup_need = estimate_custom_warmup(&stmts, PickScopeWay::Last)?;

    Ok(ExpressionStockPickTemplateValidationData {
        normalized_expression,
        warmup_need,
        message: "表达式可用于表达式选股模板".to_string(),
    })
}

fn load_rank_score_series_map(
    _source_path: &str,
    _start_date: &str,
    _end_date: &str,
) -> HashMap<String, HashMap<String, RankScoreInfo>> {
    HashMap::new()
}

fn inject_runtime_rank_score_series(
    row_data: &mut crate::data::RowData,
    ts_code: &str,
    rank_score_series_map: &HashMap<String, HashMap<String, RankScoreInfo>>,
) -> Result<(), String> {
    let len = row_data.trade_dates.len();
    let mut rank_series = vec![None; len];
    let mut score_series = vec![None; len];

    if let Some(date_to_values) = rank_score_series_map.get(ts_code) {
        for (index, trade_date) in row_data.trade_dates.iter().enumerate() {
            if let Some(values) = date_to_values.get(trade_date).copied() {
                rank_series[index] = values.rank;
                score_series[index] = values.score;
            }
        }
    }

    row_data.cols.insert("RANK".to_string(), rank_series);
    row_data.cols.insert("SCORE".to_string(), score_series);
    row_data.validate()
}

fn normalize_board_filters(boards: Option<Vec<String>>) -> Vec<String> {
    boards
        .unwrap_or_default()
        .into_iter()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty() && value != BOARD_ALL)
        .collect()
}

fn filter_board(
    ts_code: &str,
    stock_name: Option<&str>,
    boards: &[String],
    exclude_st_board: bool,
) -> bool {
    let current_board = board_category(ts_code, stock_name);
    if exclude_st_board && current_board == BOARD_ST {
        return false;
    }

    if boards.is_empty() {
        return true;
    }
    boards.iter().any(|board| board == current_board)
}

pub fn run_expression_stock_pick(
    source_path: &str,
    boards: Option<Vec<String>>,
    exclude_st_board: Option<bool>,
    reference_trade_date: Option<String>,
    lookback_periods: Option<usize>,
    scope_way: String,
    expression: String,
    consec_threshold: Option<usize>,
) -> Result<StockPickResultData, String> {
    let trade_date_options = load_trade_date_options(source_path)?;
    let parsed_scope_way = parse_scope_way(&scope_way, consec_threshold)?;
    let (resolved_start_date, resolved_end_date) = (|trade_date_options: &[String],
                                                     reference_trade_date: Option<String>,
                                                     lookback_periods: Option<usize>,
                                                     scope_way: PickScopeWay|
     -> Result<(String, String), String> {
        let resolved_reference_trade_date = (|trade_date_options: &[String],
                                              trade_date: Option<String>|
         -> Result<String, String> {
            let Some(latest_trade_date) = trade_date_options.last().cloned() else {
                return Err("没有可用交易日".to_string());
            };
            let resolved = trade_date
                .map(|value| value.trim().to_string())
                .filter(|value| !value.is_empty())
                .unwrap_or(latest_trade_date);
            if trade_date_options.iter().any(|item| item == &resolved) {
                Ok(resolved)
            } else {
                Err(format!("交易日不存在: {resolved}"))
            }
        })(trade_date_options, reference_trade_date)?;
        let reference_index = trade_date_options
            .iter()
            .position(|item| item == &resolved_reference_trade_date)
            .ok_or_else(|| format!("交易日不存在: {resolved_reference_trade_date}"))?;

        let resolved_start_index = match scope_way {
            PickScopeWay::Last => reference_index,
            _ => {
                let periods = lookback_periods.unwrap_or(1);
                if periods == 0 {
                    return Err("前推周期数必须 >= 1".to_string());
                }
                reference_index.saturating_sub(periods.saturating_sub(1))
            }
        };

        Ok((
            trade_date_options[resolved_start_index].clone(),
            resolved_reference_trade_date,
        ))
    })(
        &trade_date_options,
        reference_trade_date,
        lookback_periods,
        parsed_scope_way,
    )?;

    let expression = expression.trim();
    if expression.is_empty() {
        return Err("表达式不能为空".to_string());
    }

    let stmts = parse_expression_program(expression)
        .map_err(|e| format!("表达式解析错误在{}:{}", e.idx, e.msg))?;
    validate_expression_functions(&stmts)?;

    let warmup_need = estimate_custom_warmup(&stmts, parsed_scope_way)?;
    let mut required_runtime_keys = collect_expression_stock_pick_runtime_keys(&stmts);
    let used_cyq_chen_keys = collect_used_cyq_chen_runtime_keys(&[&stmts]);
    let used_fundamental_keys = collect_used_fundamental_runtime_keys(&[&stmts]);
    let used_sector_keys = collect_used_sector_runtime_keys(&[&stmts]);
    let used_five_day_keys = collect_used_five_day_runtime_keys_with_source(source_path, &[&stmts]);
    required_runtime_keys.retain(|k| !used_five_day_keys.contains(k));
    let needs_rank_score = expr_program_uses_runtime_key(&stmts, "RANK")
        || expr_program_uses_runtime_key(&stmts, "SCORE");
    let needs_similarity_rank = crate::data::SIMILARITY_RUNTIME_FIELDS
        .iter()
        .any(|key| expr_program_uses_runtime_key(&stmts, key));
    let query_start_date = calc_query_start_date(source_path, warmup_need, &resolved_start_date)?;
    let need_rows = calc_query_need_rows(
        source_path,
        warmup_need,
        &resolved_start_date,
        &resolved_end_date,
    )?;

    let reader = DataReader::new_with_runtime_keys(source_path, &required_runtime_keys)?;
    let ts_codes = DataReader::list_ts_code(
        &reader,
        DEFAULT_ADJ_TYPE,
        &resolved_start_date,
        &resolved_end_date,
    )?;
    let board_filters = normalize_board_filters(boards);
    let exclude_st_board = exclude_st_board.unwrap_or(false);
    let st_list = load_st_list(source_path)?;
    let name_map = build_name_map(source_path).unwrap_or_default();
    let concept_map = build_concepts_map(source_path).unwrap_or_default();
    let core_concept_map = build_core_concepts_map(source_path).unwrap_or_default();
    let total_share_map = load_total_share_map(source_path).unwrap_or_default();
    let rank_score_series_map = if needs_rank_score {
        load_rank_score_series_map(source_path, &query_start_date, &resolved_end_date)
    } else {
        HashMap::new()
    };
    let filtered_ts_codes = ts_codes
        .into_iter()
        .filter(|ts_code| {
            let stock_name = name_map.get(ts_code).map(|value| value.as_str());
            filter_board(ts_code, stock_name, &board_filters, exclude_st_board)
        })
        .collect::<Vec<_>>();

    let worker_sources = std::sync::Mutex::new((
        reader,
        CyqChenFieldInjector::new(source_path, &used_cyq_chen_keys),
        SimilarityRankFieldInjector::new(source_path, needs_similarity_rank),
        FundamentalFieldInjector::new(source_path, &used_fundamental_keys),
        FiveDayFieldInjector::new(source_path, &used_five_day_keys),
        SectorFieldInjector::new_for_date_range(
            source_path,
            &used_sector_keys,
            Some(&query_start_date),
        ),
    ));
    let compute_pool = crate::data::resource::compute_pool(128 << 20)?;
    let rows = compute_pool
        .install(|| {
            filtered_ts_codes
                .par_chunks(128)
                .map_init(
                    || -> Result<_, String> {
                        let sources = worker_sources.lock().map_err(|e| e.to_string())?;
                        Ok((
                            sources.0.try_clone()?,
                            sources.1.try_clone()?,
                            sources.2.try_clone()?,
                            sources.3.try_clone()?,
                            sources.4.try_clone()?,
                            sources.5.try_clone()?,
                        ))
                    },
                    |worker, ts_group| -> Result<Vec<StockPickRow>, String> {
                        lianghua_model::task::checkpoint()?;
                        let (
                            worker_reader,
                            cyq_chen_injector,
                            similarity_rank_injector,
                            fundamental_injector,
                            five_day_injector,
                            sector_injector,
                        ) = worker.as_ref().map_err(Clone::clone)?;
                        let mut loaded = worker_reader.load_batch_tail_rows(
                            ts_group,
                            DEFAULT_ADJ_TYPE,
                            &resolved_end_date,
                            need_rows,
                        )?;
                        let mut stock_rows = ts_group
                            .iter()
                            .filter_map(|ts_code| {
                                loaded
                                    .remove(ts_code)
                                    .map(|row_data| (ts_code.clone(), row_data))
                            })
                            .collect::<Vec<_>>();
                        let _ = cyq_chen_injector.inject_batch(&mut stock_rows);
                        let _ = fundamental_injector.inject_batch(&mut stock_rows);
                        let _ = sector_injector.inject_batch(&mut stock_rows);
                        let _ = five_day_injector.inject_batch(&mut stock_rows);
                        if needs_similarity_rank {
                            similarity_rank_injector.inject_batch(&mut stock_rows)?;
                        }
                        let mut group_rows = Vec::new();

                        for (ts_code, mut row_data) in stock_rows {
                            let ts_code = &ts_code;
                            inject_stock_extra_fields(
                                &mut row_data,
                                ts_code,
                                st_list.contains(ts_code),
                                total_share_map.get(ts_code).copied(),
                            )?;
                            if needs_rank_score {
                                inject_runtime_rank_score_series(
                                    &mut row_data,
                                    ts_code,
                                    &rank_score_series_map,
                                )?;
                            }
                            let trade_dates = row_data.trade_dates.clone();
                            let keep_from = trade_dates
                                .binary_search_by(|d| d.as_str().cmp(&resolved_start_date))
                                .unwrap_or_else(|index| index);
                            if keep_from >= trade_dates.len() {
                                continue;
                            }

                            let mut runtime = row_into_rt(row_data)?;
                            let value = runtime
                                .eval_program(&stmts)
                                .map_err(|e| format!("表达式计算错误:{}", e.msg))?;
                            let len = rt_max_len(&runtime);
                            let bool_series = Value::as_bool_series(&value, len)
                                .map_err(|e| format!("表达式返回值非布尔:{}", e.msg))?;
                            let kept_series = &bool_series[keep_from..];
                            let hit = (|scope_way: PickScopeWay, bs: &[bool]| -> ScopeHit {
                                if bs.is_empty() {
                                    return match scope_way {
                                        PickScopeWay::Each => ScopeHit::Count(0),
                                        PickScopeWay::Recent => ScopeHit::Recent(None),
                                        _ => ScopeHit::Bool(false),
                                    };
                                }

                                match scope_way {
                                    PickScopeWay::Last => {
                                        ScopeHit::Bool(bs.last().copied().unwrap_or(false))
                                    }
                                    PickScopeWay::Any => {
                                        ScopeHit::Bool(bs.iter().any(|item| *item))
                                    }
                                    PickScopeWay::Each => {
                                        ScopeHit::Count(bs.iter().filter(|item| **item).count())
                                    }
                                    PickScopeWay::Recent => {
                                        let end_index = bs.len() - 1;
                                        for index in (0..=end_index).rev() {
                                            if bs[index] {
                                                return ScopeHit::Recent(Some(end_index - index));
                                            }
                                        }
                                        ScopeHit::Recent(None)
                                    }
                                    PickScopeWay::Consec(threshold) => {
                                        let mut best = 0usize;
                                        let mut current = 0usize;
                                        for item in bs {
                                            if *item {
                                                current += 1;
                                                best = best.max(current);
                                            } else {
                                                current = 0;
                                            }
                                        }
                                        ScopeHit::Bool(best >= threshold)
                                    }
                                }
                            })(parsed_scope_way, kept_series);
                            if !(|hit: &ScopeHit| -> bool {
                                match hit {
                                    ScopeHit::Bool(value) => *value,
                                    ScopeHit::Count(value) => *value > 0,
                                    ScopeHit::Recent(value) => value.is_some(),
                                }
                            })(&hit)
                            {
                                continue;
                            }
                            let latest_trigger_trade_date =
                                (|trade_dates: &[String],
                                  keep_from: usize,
                                  bs: &[bool]|
                                 -> Option<String> {
                                    if keep_from >= trade_dates.len()
                                        || trade_dates.len() != bs.len()
                                    {
                                        return None;
                                    }

                                    for index in (keep_from..bs.len()).rev() {
                                        if bs[index] {
                                            return trade_dates.get(index).cloned();
                                        }
                                    }

                                    None
                                })(
                                    &trade_dates, keep_from, &bool_series
                                );

                            group_rows.push(StockPickRow {
                                ts_code: ts_code.clone(),
                                name: name_map.get(ts_code).cloned(),
                                board: board_category(
                                    ts_code,
                                    name_map.get(ts_code).map(|value| value.as_str()),
                                )
                                .to_string(),
                                concept: concept_map.get(ts_code).cloned(),
                                core_concept: core_concept_map.get(ts_code).cloned(),
                                latest_trigger_trade_date,
                                pick_note: (|hit: &ScopeHit, scope_way: PickScopeWay| -> String {
                                    match (scope_way, hit) {
                                        (PickScopeWay::Last, ScopeHit::Bool(true)) => {
                                            "当日命中".to_string()
                                        }
                                        (PickScopeWay::Any, ScopeHit::Bool(true)) => {
                                            "周期内命中".to_string()
                                        }
                                        (PickScopeWay::Consec(threshold), ScopeHit::Bool(true)) => {
                                            format!("连续命中>={threshold}")
                                        }
                                        (PickScopeWay::Each, ScopeHit::Count(value)) => {
                                            format!("命中 {value} 次")
                                        }
                                        (PickScopeWay::Recent, ScopeHit::Recent(Some(value))) => {
                                            format!("最近命中距今 {value} 个交易日")
                                        }
                                        _ => "--".to_string(),
                                    }
                                })(
                                    &hit, parsed_scope_way
                                ),
                            });
                        }

                        Ok(group_rows)
                    },
                )
                .collect::<Result<Vec<_>, _>>()
        })?
        .into_iter()
        .flatten()
        .collect::<Vec<_>>();

    let mut rows = rows;
    rows.sort_by(|left, right| left.ts_code.cmp(&right.ts_code));

    Ok(StockPickResultData {
        rows,
        resolved_start_date: Some(resolved_start_date),
        resolved_end_date: Some(resolved_end_date),
    })
}

pub fn run_concept_stock_pick(
    source_path: &str,
    boards: Option<Vec<String>>,
    exclude_st_board: Option<bool>,
    trade_date: Option<String>,
    include_areas: Vec<String>,
    include_industries: Vec<String>,
    total_mv_min: Option<f64>,
    total_mv_max: Option<f64>,
    include_concepts: Vec<String>,
    exclude_concepts: Vec<String>,
    match_mode: String,
) -> Result<StockPickResultData, String> {
    let trade_date_options = load_trade_date_options(source_path)?;
    let (_, resolved_trade_date) = (|trade_date_options: &[String],
                                     start_date: Option<String>,
                                     end_date: Option<String>|
     -> Result<(String, String), String> {
        let Some(latest_trade_date) = trade_date_options.last().cloned() else {
            return Err("没有可用交易日".to_string());
        };

        let resolved_start = start_date
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty())
            .unwrap_or_else(|| latest_trade_date.clone());
        let resolved_end = end_date
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty())
            .unwrap_or_else(|| latest_trade_date.clone());

        if resolved_start > resolved_end {
            return Err("起始日期不能晚于结束日期".to_string());
        }

        Ok((resolved_start, resolved_end))
    })(&trade_date_options, trade_date.clone(), trade_date)?;
    let include_concepts: Vec<String> = include_concepts
        .into_iter()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
        .collect();
    let include_industries: Vec<String> = include_industries
        .into_iter()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
        .collect();
    let include_areas: Vec<String> = include_areas
        .into_iter()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty() && value != BOARD_ALL)
        .collect();
    let exclude_concepts: Vec<String> = exclude_concepts
        .into_iter()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
        .collect();
    let match_mode = match_mode.trim().to_ascii_uppercase();
    let name_map = build_name_map(source_path).unwrap_or_default();
    let concept_map = build_concepts_map(source_path).unwrap_or_default();
    let core_concept_map = build_core_concepts_map(source_path).unwrap_or_default();
    let area_map = build_area_map(source_path).unwrap_or_default();
    let industry_map = build_industry_map(source_path).unwrap_or_default();
    let total_mv_map = build_total_mv_map(source_path).unwrap_or_default();
    let board_filters = normalize_board_filters(boards);
    let exclude_st_board = exclude_st_board.unwrap_or(false);

    let industry_filters = include_industries.iter().cloned().collect::<HashSet<_>>();
    let area_filters = include_areas.iter().cloned().collect::<HashSet<_>>();
    let ts_codes = name_map.keys().cloned().collect::<Vec<_>>();

    let mut rows = ts_codes
        .into_iter()
        .filter_map(|ts_code| {
            let stock_name = name_map.get(&ts_code).map(|value| value.as_str());
            if !filter_board(&ts_code, stock_name, &board_filters, exclude_st_board) {
                return None;
            }

            let name = name_map.get(&ts_code).cloned();
            let concept_text = concept_map.get(&ts_code).cloned();
            if !area_filters.is_empty() {
                let matched = area_map
                    .get(&ts_code)
                    .map(|item| area_filters.contains(item))
                    .unwrap_or(false);
                if !matched {
                    return None;
                }
            }
            if !industry_filters.is_empty() {
                let matched = industry_map
                    .get(&ts_code)
                    .map(|item| industry_filters.contains(item))
                    .unwrap_or(false);
                if !matched {
                    return None;
                }
            }
            if !filter_mv(&total_mv_map, &ts_code, total_mv_min, total_mv_max) {
                return None;
            }
            if !(|concept_text: Option<&str>,
                  include_concepts: &[String],
                  match_mode: &str|
             -> bool {
                if include_concepts.is_empty() {
                    return true;
                }
                let items = concept_text.map(split_concept_items).unwrap_or_default();
                if match_mode == "AND" {
                    include_concepts
                        .iter()
                        .all(|item| items.iter().any(|value| value == item))
                } else {
                    include_concepts
                        .iter()
                        .any(|item| items.iter().any(|value| value == item))
                }
            })(
                concept_text.as_deref(),
                &include_concepts,
                match_mode.as_str(),
            ) {
                return None;
            }
            if (|concept_text: Option<&str>, exclude_concepts: &[String]| -> bool {
                if exclude_concepts.is_empty() {
                    return false;
                }
                let items = concept_text.map(split_concept_items).unwrap_or_default();
                exclude_concepts
                    .iter()
                    .any(|item| items.iter().any(|value| value == item))
            })(concept_text.as_deref(), &exclude_concepts)
            {
                return None;
            }

            let mut notes = Vec::new();
            if include_concepts.is_empty() {
                notes.push("概念不限".to_string());
            } else {
                notes.push(format!(
                    "概念{}匹配",
                    if match_mode == "AND" { "AND" } else { "OR" }
                ));
            }
            if !include_industries.is_empty() {
                notes.push(format!("行业命中{}项", include_industries.len()));
            }
            if !include_areas.is_empty() {
                notes.push(format!("地区命中{}项", include_areas.len()));
            }
            if total_mv_min.is_some() || total_mv_max.is_some() {
                let min_text = total_mv_min
                    .map(|value| format!("{value}"))
                    .unwrap_or_else(|| "-inf".to_string());
                let max_text = total_mv_max
                    .map(|value| format!("{value}"))
                    .unwrap_or_else(|| "+inf".to_string());
                notes.push(format!("总市值[{min_text}, {max_text}]亿"));
            }
            let pick_note = notes.join("；");
            Some(StockPickRow {
                ts_code: ts_code.clone(),
                name: name.clone(),
                board: board_category(&ts_code, name.as_deref()).to_string(),
                concept: concept_text,
                core_concept: core_concept_map.get(&ts_code).cloned(),
                latest_trigger_trade_date: Some(resolved_trade_date.clone()),
                pick_note: if exclude_concepts.is_empty() {
                    pick_note
                } else {
                    format!("{pick_note}，排除{}项", exclude_concepts.len())
                },
            })
        })
        .collect::<Vec<_>>();

    rows.sort_by(|left, right| left.ts_code.cmp(&right.ts_code));

    Ok(StockPickResultData {
        rows,
        resolved_start_date: Some(resolved_trade_date.clone()),
        resolved_end_date: Some(resolved_trade_date),
    })
}

#[cfg(test)]
mod tests {
    use std::{
        fs,
        time::{SystemTime, UNIX_EPOCH},
    };

    use duckdb::Connection;

    use super::*;

    #[test]
    fn expression_stock_pick_runtime_key_collection_skips_injected_fields() {
        let program = parse_expression_program(
            "M := MA(C, 5); M > MY_IND AND ZHANG > 0 AND TOTAL_MV_YI <= 300 AND S_RANK <= 100 AND CYQ_TPR > 0.6",
        )
        .expect("expression should parse");

        let keys = collect_expression_stock_pick_runtime_keys(&program);

        for required_key in ["C", "MY_IND"] {
            assert!(keys.contains(required_key), "missing {required_key}");
        }
        assert!(!keys.contains("TOTAL_MV"));
        for injected_key in ["ZHANG", "TOTAL_MV_YI", "S_RANK", "CYQ_TPR"] {
            assert!(!keys.contains(injected_key), "unexpected {injected_key}");
        }
        assert!(!keys.contains("O"));
        assert!(expr_program_uses_runtime_key(&program, "S_RANK"));
    }

    #[test]
    fn run_expression_stock_pick_filters_by_expression_board_and_st() {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system time")
            .as_nanos();
        let source_dir = std::env::temp_dir().join(format!(
            "lianghua_stock_pick_test_{}_{nanos}",
            std::process::id()
        ));
        fs::create_dir_all(&source_dir).expect("create temp dir");
        let source_path = source_dir.to_str().expect("utf8 path");

        fs::write(
            crate::data::trade_calendar_path(source_path),
            "cal_date\n20240101\n20240102\n20240103\n",
        )
        .expect("write trade_calendar");
        fs::write(
            crate::data::stock_list_path(source_path),
            "ts_code,symbol,name,area,industry,list_date,trade_date\n\
             000001.SZ,000001,平安银行,深圳,银行,19910403,20240103\n\
             300001.SZ,300001,特锐德,青岛,电气,20091030,20240103\n\
             000002.SZ,000002,*ST测试,深圳,地产,19910129,20240103\n\
             600000.SH,600000,浦发银行,上海,银行,19991110,20240103\n",
        )
        .expect("write stock_list");

        let conn = Connection::open(crate::data::source_db_path(source_path)).expect("open db");
        conn.execute_batch(
            r#"
            CREATE TABLE stock_data (
                ts_code VARCHAR,
                adj_type VARCHAR,
                trade_date VARCHAR,
                open DOUBLE,
                high DOUBLE,
                low DOUBLE,
                close DOUBLE,
                vol DOUBLE,
                amount DOUBLE,
                pre_close DOUBLE,
                change DOUBLE,
                pct_chg DOUBLE,
                tor DOUBLE
            );
            INSERT INTO stock_data VALUES
                ('000001.SZ', 'qfq', '20240101', 9.9, 10.1, 9.8, 10.0, 100, 1000, 9.9, 0.1, 1.0, 1.0),
                ('000001.SZ', 'qfq', '20240102', 10.0, 10.6, 9.9, 10.5, 110, 1100, 10.0, 0.5, 5.0, 1.1),
                ('000001.SZ', 'qfq', '20240103', 10.6, 11.4, 10.5, 11.2, 120, 1300, 10.5, 0.7, 6.7, 1.2),
                ('300001.SZ', 'qfq', '20240101', 9.9, 10.1, 9.8, 10.0, 100, 1000, 9.9, 0.1, 1.0, 1.0),
                ('300001.SZ', 'qfq', '20240102', 10.1, 10.9, 10.0, 10.8, 110, 1100, 10.0, 0.8, 8.0, 1.1),
                ('300001.SZ', 'qfq', '20240103', 10.9, 12.1, 10.8, 12.0, 130, 1500, 10.8, 1.2, 11.1, 1.3),
                ('000002.SZ', 'qfq', '20240101', 9.9, 10.1, 9.8, 10.0, 100, 1000, 9.9, 0.1, 1.0, 1.0),
                ('000002.SZ', 'qfq', '20240102', 10.1, 10.9, 10.0, 10.8, 110, 1100, 10.0, 0.8, 8.0, 1.1),
                ('000002.SZ', 'qfq', '20240103', 10.9, 11.6, 10.8, 11.5, 120, 1350, 10.8, 0.7, 6.5, 1.2),
                ('600000.SH', 'qfq', '20240101', 11.1, 11.2, 10.9, 11.0, 100, 1000, 11.0, 0.0, 0.0, 1.0),
                ('600000.SH', 'qfq', '20240102', 11.0, 11.0, 10.7, 10.8, 100, 1000, 11.0, -0.2, -1.8, 1.0),
                ('600000.SH', 'qfq', '20240103', 10.7, 10.8, 10.1, 10.2, 100, 1000, 10.8, -0.6, -5.5, 1.0);
            "#,
        )
        .expect("populate stock_data");
        drop(conn);

        let all_non_st = run_expression_stock_pick(
            source_path,
            None,
            Some(true),
            Some("20240103".to_string()),
            Some(1),
            "LAST".to_string(),
            "C > REF(C, 1) AND C > 10.5".to_string(),
            None,
        )
        .expect("stock pick should succeed");
        assert_eq!(all_non_st.resolved_start_date.as_deref(), Some("20240103"));
        assert_eq!(all_non_st.resolved_end_date.as_deref(), Some("20240103"));
        assert_eq!(
            all_non_st
                .rows
                .iter()
                .map(|row| row.ts_code.as_str())
                .collect::<Vec<_>>(),
            vec!["000001.SZ", "300001.SZ"]
        );

        let main_board_only = run_expression_stock_pick(
            source_path,
            Some(vec!["主板".to_string()]),
            Some(true),
            Some("20240103".to_string()),
            Some(1),
            "LAST".to_string(),
            "C > REF(C, 1) AND C > 10.5".to_string(),
            None,
        )
        .expect("main board stock pick should succeed");
        assert_eq!(main_board_only.rows.len(), 1);
        assert_eq!(main_board_only.rows[0].ts_code, "000001.SZ");
        assert_eq!(
            main_board_only.rows[0].latest_trigger_trade_date.as_deref(),
            Some("20240103")
        );

        let multi_board = run_expression_stock_pick(
            source_path,
            Some(vec!["主板".to_string(), "创业板".to_string()]),
            Some(true),
            Some("20240103".to_string()),
            Some(1),
            "LAST".to_string(),
            "C > REF(C, 1) AND C > 10.5".to_string(),
            None,
        )
        .expect("multi board stock pick should succeed");
        assert_eq!(
            multi_board
                .rows
                .iter()
                .map(|row| row.ts_code.as_str())
                .collect::<Vec<_>>(),
            vec!["000001.SZ", "300001.SZ"]
        );

        fs::remove_dir_all(source_dir).ok();
    }
}
