use std::{
    collections::{BTreeMap, HashMap, HashSet},
    fs,
    path::PathBuf,
    time::Instant,
};

use duckdb::params;
use lianghua_app_shared::{build_name_map, open_result_conn};
use lianghua_core::expr::eval::{Runtime, Truth, Value};
use lianghua_model::scoring::TriggerFieldValue;
use rayon::prelude::*;

use crate::{
    data::{
        DataReader, RowData, RuntimeKeyCollectOptions, ScoreConfig, ScoreRule,
        chip_change_rule_path, collect_runtime_keys_from_expr_programs,
        cyq_chen::{
            ChenChipConfig, ChipChangeConfig, ChipSellFallback, collect_chen_chip_runtime_keys,
            compute_chen_chip_snapshots_with_compiled_config,
        },
        cyq_chen_db_path, open_db_readonly,
        runtime::row_into_rt,
        source_db_path,
        tools::{
            CyqChenFieldInjector, FiveDayFieldInjector, FundamentalFieldInjector,
            SectorFieldInjector, collect_used_cyq_chen_runtime_keys,
            collect_used_five_day_runtime_keys_with_source, collect_used_fundamental_runtime_keys,
            collect_used_sector_runtime_keys, cyq_chen_runtime_key_names,
            fundamental_runtime_key_names, inject_stock_extra_fields, load_st_list,
            load_total_share_map, sector_keys_need_close, sector_keys_need_stock_mf5,
            sector_runtime_key_names,
        },
    },
    research::{
        panel::{
            ResearchPanel, compute_objective_labels, get_or_load_panel, load_stock_date_bounds,
        },
        stats::{
            ResearchHit, build_period_board_mv_splits, build_samples, compute_chip_zones,
            compute_factor_scan, compute_heatmap_2d, compute_response_1d, compute_split_metrics,
            default_periods,
        },
        types::{
            ChipResearchRequest, ChipStockTraceRequest, ChipStockTraceResult, ChipTraceDayRow,
            CrossDayChainRow, CrossDayMatrixRequest, MarketBinRow, MarketDateSampleRow,
            MarketDistSummary, MarketExprStudyRequest, MarketExprStudyResult, MarketLinkageRow,
            MarketProfileStatRow, MarketResearchRequest, MarketReturnDistRow, MarketTimelinePoint,
            OpportunityResearchRequest, ResearchInitMeta, ResearchObjectiveConfig, ResearchPeriod,
            ResearchPreset, ResearchRuleSummary, ResearchRunResult, ResearchSampleKlineData,
            RuleOverlapRow, SampleKlineBar, SampleKlineRequest,
        },
    },
    scoring::{CachedRule, evaluate_cached_rule_triggers, rule_cache::cache_rules},
};

const RESEARCH_PRESETS_FILE: &str = "research_presets.json";

fn presets_path(source_path: &str) -> PathBuf {
    PathBuf::from(source_path).join(RESEARCH_PRESETS_FILE)
}

fn load_presets(source_path: &str) -> Vec<ResearchPreset> {
    let path = presets_path(source_path);
    if !path.exists() {
        return Vec::new();
    }
    fs::read_to_string(&path)
        .ok()
        .and_then(|txt| serde_json::from_str::<Vec<ResearchPreset>>(&txt).ok())
        .unwrap_or_default()
}

pub fn save_research_preset(
    source_path: &str,
    preset: ResearchPreset,
) -> Result<Vec<ResearchPreset>, String> {
    let mut presets = load_presets(source_path);
    if let Some(pos) = presets.iter().position(|p| p.id == preset.id) {
        presets[pos] = preset;
    } else {
        presets.push(preset);
    }
    let path = presets_path(source_path);
    let text =
        serde_json::to_string_pretty(&presets).map_err(|e| format!("序列化研究方案失败: {e}"))?;
    fs::write(&path, text).map_err(|e| format!("写入研究方案失败: {e}"))?;
    Ok(presets)
}

pub fn delete_research_preset(
    source_path: &str,
    preset_id: &str,
) -> Result<Vec<ResearchPreset>, String> {
    let mut presets = load_presets(source_path);
    presets.retain(|p| p.id != preset_id);
    let path = presets_path(source_path);
    let text =
        serde_json::to_string_pretty(&presets).map_err(|e| format!("序列化研究方案失败: {e}"))?;
    fs::write(&path, text).map_err(|e| format!("写入研究方案失败: {e}"))?;
    Ok(presets)
}

pub fn get_research_init_meta(source_path: &str) -> Result<ResearchInitMeta, String> {
    let rules = ScoreConfig::load(source_path)
        .map(|cfg| {
            cfg.rule
                .into_iter()
                .map(|r| ResearchRuleSummary {
                    id: r.effective_id().to_string(),
                    name: r.name,
                    enabled: r.enabled,
                    tags: r.tags,
                    explain: r.explain,
                    when: r.when,
                    fields: r.fields,
                })
                .collect()
        })
        .unwrap_or_default();

    let chip_strategies = {
        let path = chip_change_rule_path(source_path);
        if path.exists() {
            fs::read_to_string(&path)
                .ok()
                .and_then(|txt| toml::from_str::<ChipChangeConfig>(&txt).ok())
                .map(|cfg| cfg.strategy)
                .unwrap_or_default()
        } else {
            Vec::new()
        }
    };

    let mut market_indicators = Vec::new();
    let db_path = source_db_path(source_path);
    if let Some(db_str) = db_path.to_str()
        && let Ok(conn) = open_db_readonly(db_str)
        && let Ok(mut stmt) = conn.prepare(
            "SELECT DISTINCT name FROM indicator_panel_values WHERE ts_code = '' ORDER BY name",
        )
        && let Ok(mut rows) = stmt.query([])
    {
        while let Ok(Some(r)) = rows.next() {
            if let Ok(name) = r.get::<_, String>(0) {
                market_indicators.push(name);
            }
        }
    }

    let (stock_date_min, stock_date_max) = load_stock_date_bounds(source_path);
    let presets = load_presets(source_path);

    Ok(ResearchInitMeta {
        rules,
        chip_strategies,
        market_indicators,
        presets,
        default_periods: default_periods(),
        stock_date_min,
        stock_date_max,
    })
}

fn resolve_periods(periods: Vec<ResearchPeriod>) -> Vec<ResearchPeriod> {
    if periods.is_empty() {
        default_periods()
    } else {
        periods
    }
}

fn collect_rule_runtime_keys(rule: &CachedRule) -> HashSet<String> {
    let programs = rule.expression_programs();
    let cyq_keys = cyq_chen_runtime_key_names();
    let fundamental_keys = fundamental_runtime_key_names();
    let sector_keys = sector_runtime_key_names();
    let used_fundamental = collect_used_fundamental_runtime_keys(&programs);
    let used_sector = collect_used_sector_runtime_keys(&programs);
    let injected_keys = ["ZHANG", "TOTAL_MV_YI"]
        .iter()
        .copied()
        .chain(cyq_keys)
        .chain(fundamental_keys)
        .chain(sector_keys)
        .collect::<Vec<_>>();
    let mut keys = collect_runtime_keys_from_expr_programs(
        &programs,
        RuntimeKeyCollectOptions {
            always_keys: &[],
            injected_keys: &injected_keys,
            aliases: &[],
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

fn load_stored_rule_triggers_map(
    source_path: &str,
    rule_id: &str,
    panel: &ResearchPanel,
) -> Result<HashMap<usize, Vec<usize>>, String> {
    let conn = open_result_conn(source_path)?;
    let mut stmt = conn
        .prepare("SELECT ts_code, trade_date FROM strategy_triggers WHERE rule_id = ?")
        .map_err(|e| format!("查询前置规则触发失败: {e}"))?;
    let mut rows = stmt
        .query(params![rule_id])
        .map_err(|e| format!("执行前置规则触发查询失败: {e}"))?;
    let mut out: HashMap<usize, Vec<usize>> = HashMap::new();
    while let Some(r) = rows.next().map_err(|e| e.to_string())? {
        if let (Ok(ts), Ok(td)) = (r.get::<_, String>(0), r.get::<_, String>(1))
            && let Some(&s_idx) = panel.ts_to_idx.get(&ts)
            && let Some(&d_idx) = panel.stocks[s_idx].date_to_idx.get(&td)
        {
            out.entry(s_idx).or_default().push(d_idx);
        }
    }
    for v in out.values_mut() {
        v.sort_unstable();
        v.dedup();
    }
    Ok(out)
}

fn load_recent_rules_for_samples(
    source_path: &str,
    sample_pairs: &[(String, String)],
    panel: &ResearchPanel,
) -> HashMap<String, Vec<String>> {
    let mut out = HashMap::new();
    if sample_pairs.is_empty() {
        return out;
    }
    let Ok(conn) = open_result_conn(source_path) else {
        return out;
    };
    let mut ts_set: Vec<String> = sample_pairs.iter().map(|(ts, _)| ts.clone()).collect();
    ts_set.sort();
    ts_set.dedup();

    let placeholders = vec!["?"; ts_set.len()].join(",");
    let sql = format!(
        "SELECT ts_code, trade_date, rule_name FROM strategy_triggers WHERE ts_code IN ({placeholders})"
    );
    let Ok(mut stmt) = conn.prepare(&sql) else {
        return out;
    };
    let param_refs: Vec<&dyn duckdb::ToSql> =
        ts_set.iter().map(|s| s as &dyn duckdb::ToSql).collect();
    let Ok(mut rows) = stmt.query(param_refs.as_slice()) else {
        return out;
    };

    let mut by_stock: HashMap<String, Vec<(usize, String)>> = HashMap::new();
    while let Ok(Some(r)) = rows.next() {
        if let (Ok(ts), Ok(td), Ok(rname)) = (
            r.get::<_, String>(0),
            r.get::<_, String>(1),
            r.get::<_, String>(2),
        ) && let Some(&s_idx) = panel.ts_to_idx.get(&ts)
            && let Some(&d_idx) = panel.stocks[s_idx].date_to_idx.get(&td)
        {
            by_stock.entry(ts).or_default().push((d_idx, rname));
        }
    }

    for (ts, td) in sample_pairs {
        let Some(&s_idx) = panel.ts_to_idx.get(ts) else {
            continue;
        };
        let Some(&d_idx) = panel.stocks[s_idx].date_to_idx.get(td) else {
            continue;
        };
        if let Some(entries) = by_stock.get(ts) {
            let mut tags = Vec::new();
            for (pd_idx, rname) in entries {
                if *pd_idx < d_idx && d_idx - *pd_idx <= 15 {
                    let gap = d_idx - *pd_idx;
                    tags.push((gap, format!("{rname}(-{gap}d)")));
                }
            }
            tags.sort_by_key(|(g, _)| *g);
            let mut deduped = Vec::new();
            for (_, t) in tags {
                if !deduped.contains(&t) {
                    deduped.push(t);
                }
                if deduped.len() >= 4 {
                    break;
                }
            }
            if !deduped.is_empty() {
                out.insert(format!("{ts}|{td}"), deduped);
            }
        }
    }
    out
}

pub fn run_opportunity_research(
    req: OpportunityResearchRequest,
) -> Result<ResearchRunResult, String> {
    let started = Instant::now();
    let periods = resolve_periods(req.periods);
    let panel = get_or_load_panel(&req.source_path, &req.sample_tier)?;
    let labels = compute_objective_labels(&panel, &req.objective);
    let mut warnings = Vec::new();

    let mut hits: Vec<ResearchHit> = if req.eval_mode == "stored" {
        let rule_id = req
            .rule_id
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .ok_or_else(|| "读库模式需要指定 rule_id".to_string())?;
        let conn = open_result_conn(&req.source_path)?;
        let mut stmt = conn
            .prepare(
                "SELECT ts_code, trade_date, streak, fields_json
                 FROM strategy_triggers
                 WHERE rule_id = ?",
            )
            .map_err(|e| format!("查询 strategy_triggers 失败: {e}"))?;
        let mut rows = stmt
            .query(params![rule_id])
            .map_err(|e| format!("执行 strategy_triggers 查询失败: {e}"))?;
        let mut list = Vec::new();
        while let Some(r) = rows.next().map_err(|e| e.to_string())? {
            let ts: String = r.get(0).map_err(|e| e.to_string())?;
            let td: String = r.get(1).map_err(|e| e.to_string())?;
            let streak: i32 = r.get(2).map_err(|e| e.to_string())?;
            if req.first_only && streak != 1 {
                continue;
            }
            let Some(&s_idx) = panel.ts_to_idx.get(&ts) else {
                continue;
            };
            let Some(&d_idx) = panel.stocks[s_idx].date_to_idx.get(&td) else {
                continue;
            };
            let fields_json: String = r.get(3).unwrap_or_default();
            let parsed: BTreeMap<String, TriggerFieldValue> =
                serde_json::from_str(&fields_json).unwrap_or_default();
            let mut extra = HashMap::new();
            let mut prog = None;
            for (k, v) in parsed {
                let num = match v {
                    TriggerFieldValue::Num(x) if x.is_finite() => Some(x),
                    TriggerFieldValue::Bool(b) => Some(if b { 1.0 } else { 0.0 }),
                    _ => None,
                };
                if let Some(x) = num {
                    if k == "progress" {
                        prog = Some(x);
                    }
                    extra.insert(k, x);
                }
            }
            list.push(ResearchHit {
                stock_idx: s_idx,
                day_idx: d_idx,
                progress: prog,
                extra_fields: extra,
                cyq_q_override: None,
                cyq_g_override: None,
                cyq_u_override: None,
            });
        }
        list
    } else {
        // Live draft evaluation in parallel using lianghua_scoring
        if req.when_expr.trim().is_empty() {
            return Err("触发表达式 when 不能为空".to_string());
        }
        let draft_rule = ScoreRule {
            id: req
                .rule_id
                .clone()
                .or_else(|| Some("draft_rule".to_string())),
            name: req
                .rule_name
                .clone()
                .unwrap_or_else(|| "草稿规则".to_string()),
            enabled: true,
            tags: Vec::new(),
            explain: String::new(),
            when: req.when_expr.clone(),
            fields: req.fields.clone(),
            progress_hint: None,
            intraday_watch: None,
            intraday_watch_hint: None,
            similarity_score: None,
            similarity_score_hint: None,
            five_day_score: None,
            five_day_score_hint: None,
            sector_score: None,
            sector_score_hint: None,
            composite_weights: None,
            composite_hint: None,
        };
        let cached = cache_rules(vec![draft_rule])?;
        let rule = &cached[0];
        let mut req_keys = collect_rule_runtime_keys(rule);
        let st_list = load_st_list(&req.source_path).unwrap_or_default();
        let total_share_map = load_total_share_map(&req.source_path).unwrap_or_default();
        let used_cyq_keys = collect_used_cyq_chen_runtime_keys(&rule.expression_programs());
        let used_fundamental_keys =
            collect_used_fundamental_runtime_keys(&rule.expression_programs());
        let used_sector_keys = collect_used_sector_runtime_keys(&rule.expression_programs());
        let used_five_day_keys = collect_used_five_day_runtime_keys_with_source(
            &req.source_path,
            &rule.expression_programs(),
        );
        req_keys.retain(|k| !used_five_day_keys.contains(k));

        let min_date = periods
            .iter()
            .map(|p| p.start_date.as_str())
            .min()
            .unwrap_or("20110101");
        let max_date = periods
            .iter()
            .map(|p| p.end_date.as_str())
            .max()
            .unwrap_or("20991231");

        let stock_codes: Vec<String> = panel.stocks.iter().map(|s| s.ts_code.clone()).collect();
        let groups: Vec<Vec<String>> = stock_codes.chunks(24).map(|c| c.to_vec()).collect();

        let source_path = req.source_path.clone();
        let first_only = req.first_only;
        let eval_results: Result<Vec<Vec<ResearchHit>>, String> = groups
            .into_par_iter()
            .map(|group| {
                let reader = DataReader::new_with_runtime_keys(&source_path, &req_keys)?;
                let cyq_injector = CyqChenFieldInjector::new(&source_path, &used_cyq_keys);
                let fundamental_injector =
                    FundamentalFieldInjector::new(&source_path, &used_fundamental_keys);
                let sector_injector = SectorFieldInjector::new(&source_path, &used_sector_keys);
                let five_day_injector =
                    FiveDayFieldInjector::new(&source_path, &used_five_day_keys);
                let mut rows_map = reader.load_batch(&group, "qfq", "20100101", max_date)?;
                let mut stock_rows: Vec<(String, RowData)> = Vec::with_capacity(group.len());
                for ts in &group {
                    if let Some(row) = rows_map.remove(ts.as_str())
                        && !row.trade_dates.is_empty()
                    {
                        stock_rows.push((ts.clone(), row));
                    }
                }
                let _ = cyq_injector.inject_batch(&mut stock_rows);
                let _ = fundamental_injector.inject_batch(&mut stock_rows);
                let _ = sector_injector.inject_batch(&mut stock_rows);
                let _ = five_day_injector.inject_batch(&mut stock_rows);

                let mut local_hits = Vec::new();
                for (ts, mut row) in stock_rows {
                    let Some(&s_idx) = panel.ts_to_idx.get(&ts) else {
                        continue;
                    };
                    inject_stock_extra_fields(
                        &mut row,
                        &ts,
                        st_list.contains(&ts),
                        total_share_map.get(&ts).copied(),
                    )?;
                    let trade_dates = std::mem::take(&mut row.trade_dates);
                    let keep_from = trade_dates
                        .binary_search_by(|d| d.as_str().cmp(min_date))
                        .unwrap_or_else(|i| i);
                    if keep_from >= trade_dates.len() {
                        continue;
                    }
                    let mut rt = row_into_rt(row)?;
                    let triggered =
                        evaluate_cached_rule_triggers(rule, &ts, &trade_dates, keep_from, &mut rt)?;
                    for trig in triggered {
                        if first_only && trig.streak != 1 {
                            continue;
                        }
                        let Some(&d_idx) = panel.stocks[s_idx].date_to_idx.get(&trig.trade_date)
                        else {
                            continue;
                        };
                        let parsed: BTreeMap<String, TriggerFieldValue> =
                            serde_json::from_str(&trig.fields_json).unwrap_or_default();
                        let mut extra = HashMap::new();
                        let mut prog = None;
                        for (k, v) in parsed {
                            let num = match v {
                                TriggerFieldValue::Num(x) if x.is_finite() => Some(x),
                                TriggerFieldValue::Bool(b) => Some(if b { 1.0 } else { 0.0 }),
                                _ => None,
                            };
                            if let Some(x) = num {
                                if k == "progress" {
                                    prog = Some(x);
                                }
                                extra.insert(k, x);
                            }
                        }
                        local_hits.push(ResearchHit {
                            stock_idx: s_idx,
                            day_idx: d_idx,
                            progress: prog,
                            extra_fields: extra,
                            cyq_q_override: None,
                            cyq_g_override: None,
                            cyq_u_override: None,
                        });
                    }
                }
                Ok(local_hits)
            })
            .collect();

        eval_results?.into_iter().flatten().collect()
    };

    // Optional cross-day predecessor filter A -> B (1..=pre_window_days) + optional hold ratio
    if let Some(pre_id) = req
        .pre_rule_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty() && *s != "none")
    {
        let pre_map = load_stored_rule_triggers_map(&req.source_path, pre_id, &panel)?;
        let win = req.pre_window_days.max(1);
        let hold_ratio = req.hold_ratio;
        hits.retain(|hit| {
            let Some(pre_days) = pre_map.get(&hit.stock_idx) else {
                return false;
            };
            // Find latest pre trigger strictly before hit.day_idx within win days
            let pos = pre_days.partition_point(|&d| d < hit.day_idx);
            if pos == 0 {
                return false;
            }
            let pre_d = pre_days[pos - 1];
            if hit.day_idx - pre_d > win {
                return false;
            }
            if let Some(hr) = hold_ratio {
                let stock = &panel.stocks[hit.stock_idx];
                let ref_low = stock.low[pre_d] * hr;
                for k in (pre_d + 1)..=hit.day_idx {
                    if stock.close[k] < ref_low {
                        return false;
                    }
                }
            }
            true
        });
        if hits.is_empty() {
            warnings.push(format!("叠加前置规则 {pre_id} 后当前样本池命中数为 0"));
        }
    }

    build_final_result(
        "opportunity",
        started,
        &panel,
        &labels,
        &hits,
        &req.objective,
        &periods,
        &req.view,
        req.baseline_keys.as_deref(),
        Vec::new(),
        Vec::new(),
        Vec::new(),
        None,
        warnings,
    )
}

pub fn run_chip_research(req: ChipResearchRequest) -> Result<ResearchRunResult, String> {
    let started = Instant::now();
    let periods = resolve_periods(req.periods);
    let tier = match req.sample_tier.as_str() {
        "fast" => "chip_fast",
        "std" => "fast", // 128 stocks for live chip replay
        _ => "std",      // 512 stocks for stored DB read
    };
    let panel = get_or_load_panel(&req.source_path, tier)?;
    let labels = compute_objective_labels(&panel, &req.objective);
    let mut warnings = Vec::new();

    let hits: Vec<ResearchHit> = if req.sample_tier == "stored" || req.strategies.is_empty() {
        let mut out = Vec::new();
        for (s_idx, stock) in panel.stocks.iter().enumerate() {
            for d_idx in 0..stock.trade_dates.len() {
                if stock.cyq_q[d_idx].is_some() {
                    out.push(ResearchHit {
                        stock_idx: s_idx,
                        day_idx: d_idx,
                        progress: stock.cyq_q[d_idx],
                        extra_fields: HashMap::new(),
                        cyq_q_override: None,
                        cyq_g_override: None,
                        cyq_u_override: None,
                    });
                }
            }
        }
        out
    } else {
        // Live native parallel chip replay
        let chip_cfg = ChipChangeConfig {
            version: 5,
            sell_fallback: Some(ChipSellFallback::Proportional),
            strategy: req.strategies.clone(),
        };
        let compiled = chip_cfg.compile()?;
        let req_keys = collect_chen_chip_runtime_keys(&compiled);
        let st_list = load_st_list(&req.source_path).unwrap_or_default();
        let total_share_map = load_total_share_map(&req.source_path).unwrap_or_default();
        let chen_cfg = ChenChipConfig {
            bucket_pct: req.bucket_pct.clamp(0.2, 5.0),
            warmup_days: req.warmup_days.clamp(30, 360),
            ..ChenChipConfig::default()
        };

        let min_date = periods
            .iter()
            .map(|p| p.start_date.as_str())
            .min()
            .unwrap_or("20110101")
            .to_string();
        let max_date = periods
            .iter()
            .map(|p| p.end_date.as_str())
            .max()
            .unwrap_or("20991231")
            .to_string();

        let stock_codes: Vec<String> = panel.stocks.iter().map(|s| s.ts_code.clone()).collect();
        let groups: Vec<Vec<String>> = stock_codes.chunks(8).map(|c| c.to_vec()).collect();
        let source_path = req.source_path.clone();

        let replayed: Result<Vec<Vec<ResearchHit>>, String> = groups
            .into_par_iter()
            .map(|group| {
                let reader = DataReader::new_with_runtime_keys(&source_path, &req_keys)?;
                let mut rows_map = reader.load_batch(&group, "qfq", "20100101", &max_date)?;
                let mut local = Vec::new();
                for ts in &group {
                    let Some(mut row) = rows_map.remove(ts.as_str()) else {
                        continue;
                    };
                    if row.trade_dates.len() <= chen_cfg.warmup_days {
                        continue;
                    }
                    let Some(&s_idx) = panel.ts_to_idx.get(ts) else {
                        continue;
                    };
                    inject_stock_extra_fields(
                        &mut row,
                        ts,
                        st_list.contains(ts),
                        total_share_map.get(ts).copied(),
                    )?;
                    let min_idx = row
                        .trade_dates
                        .binary_search_by(|d| d.as_str().cmp(min_date.as_str()))
                        .unwrap_or_else(|i| i);
                    let start_idx = chen_cfg.warmup_days.max(min_idx);
                    let Some(out_start) = row.trade_dates.get(start_idx).map(|s| s.as_str()) else {
                        continue;
                    };
                    let snaps = match compute_chen_chip_snapshots_with_compiled_config(
                        &row, out_start, &compiled, chen_cfg,
                    ) {
                        Ok(s) => s,
                        Err(_) => continue,
                    };
                    for snap in snaps {
                        if let Some(ref td) = snap.trade_date
                            && let Some(&d_idx) = panel.stocks[s_idx].date_to_idx.get(td)
                        {
                            local.push(ResearchHit {
                                stock_idx: s_idx,
                                day_idx: d_idx,
                                progress: snap.main_known_total,
                                extra_fields: HashMap::new(),
                                cyq_q_override: snap.main_known_total,
                                cyq_g_override: snap.main_cost_gap,
                                cyq_u_override: snap.upper_cost_burden,
                            });
                        }
                    }
                }
                Ok(local)
            })
            .collect();

        replayed?.into_iter().flatten().collect()
    };

    if hits.is_empty() {
        warnings.push("当前筹码回放未产生有效快照".to_string());
    }
    let (chip_zones, q_med) = compute_chip_zones(&hits, &panel, &labels, &periods);

    build_final_result(
        "chip",
        started,
        &panel,
        &labels,
        &hits,
        &req.objective,
        &periods,
        &req.view,
        None,
        chip_zones,
        Vec::new(),
        Vec::new(),
        q_med,
        warnings,
    )
}

pub fn run_market_research(req: MarketResearchRequest) -> Result<ResearchRunResult, String> {
    let started = Instant::now();
    let periods = resolve_periods(req.periods);
    let panel = get_or_load_panel(&req.source_path, &req.sample_tier)?;
    let labels = compute_objective_labels(&panel, &req.objective);
    let mut warnings = Vec::new();

    if req.market_expr.trim().is_empty() {
        return Err("市场切片表达式不能为空".to_string());
    }

    // Build Runtime over all market trade dates
    let dates = &panel.all_trade_dates;
    let n_days = dates.len();
    if n_days == 0 {
        return Err("市场指标库为空，请先计算市场指标".to_string());
    }

    let mut rt = Runtime::default();
    for ind_name in &panel.market_indicator_names {
        let mut series = Vec::with_capacity(n_days);
        for d in dates {
            let v = panel
                .market_by_date
                .get(d)
                .and_then(|m| m.get(ind_name).copied());
            series.push(v);
        }
        rt.vars.insert(ind_name.clone(), Value::NumSeries(series));
    }

    let prog = lianghua_core::tracking::TrackExpression::compile(&req.market_expr, &HashSet::new())
        .map_err(|e| format!("市场表达式语法错误: {e}"))?;
    let val = rt
        .eval_program(prog.program())
        .map_err(|e| format!("市场表达式求值失败: {}", e.msg))?;
    let matched_vec: Vec<bool> = match val {
        Value::Bool(t) => vec![matches!(t, Truth::True); n_days],
        Value::BoolSeries(ts) => ts.into_iter().map(|t| matches!(t, Truth::True)).collect(),
        Value::Num(x) => vec![x.is_finite() && x != 0.0; n_days],
        Value::NumSeries(xs) => xs
            .into_iter()
            .map(|x| x.map(|v| v != 0.0).unwrap_or(false))
            .collect(),
        Value::SharedNumSeries(xs) => xs
            .iter()
            .map(|x| x.map(|v| v != 0.0).unwrap_or(false))
            .collect(),
        Value::NumWindow { values, range } => values[range]
            .iter()
            .map(|x| x.map(|v| v != 0.0).unwrap_or(false))
            .collect(),
        other @ (Value::LatestNum { .. } | Value::SeriesWithTail { .. }) => {
            Value::as_bool_series(&other, n_days)
                .map(|s| s.into_owned())
                .unwrap_or_else(|_| vec![false; n_days])
        }
    };

    let mut matched_dates: HashSet<&str> = HashSet::new();
    let mut market_timeline = Vec::new();
    // Keep up to 400 recent points for responsive plotting
    let start_plot = n_days.saturating_sub(400);
    for (i, d) in dates.iter().enumerate() {
        let is_match = matched_vec.get(i).copied().unwrap_or(false);
        if is_match {
            matched_dates.insert(d.as_str());
        }
        if i >= start_plot {
            let plot_val = panel
                .market_by_date
                .get(d)
                .and_then(|m| m.get(&req.plot_indicator).copied());
            let fwd = labels.date_pool_ret.get(d).copied();
            market_timeline.push(MarketTimelinePoint {
                trade_date: d.clone(),
                value: plot_val,
                matched: is_match,
                fwd_ret: fwd,
                bench_open: None,
                bench_high: None,
                bench_low: None,
                bench_close: None,
                all_eq_nav: None,
                small_nav: None,
                large_nav: None,
            });
        }
    }

    if matched_dates.is_empty() {
        warnings.push("当前市场表达式未匹配到任何交易日".to_string());
    }

    // Collect stock-day hits on matched market dates (sampled every stock in panel)
    let mut hits = Vec::new();
    for (s_idx, stock) in panel.stocks.iter().enumerate() {
        for (d_idx, td) in stock.trade_dates.iter().enumerate() {
            if matched_dates.contains(td.as_str()) {
                hits.push(ResearchHit {
                    stock_idx: s_idx,
                    day_idx: d_idx,
                    progress: panel
                        .market_by_date
                        .get(td)
                        .and_then(|m| m.get(&req.plot_indicator).copied()),
                    extra_fields: HashMap::new(),
                    cyq_q_override: None,
                    cyq_g_override: None,
                    cyq_u_override: None,
                });
            }
        }
    }

    // Cross-tab stored opportunity rules on these matched market dates
    let mut market_linkage = Vec::new();
    if let Ok(conn) = open_result_conn(&req.source_path)
        && let Ok(mut stmt) =
            conn.prepare("SELECT ts_code, trade_date, rule_name FROM strategy_triggers")
        && let Ok(mut rows) = stmt.query([])
    {
        let mut by_rule: BTreeMap<String, Vec<(usize, usize)>> = BTreeMap::new();
        while let Ok(Some(r)) = rows.next() {
            if let (Ok(ts), Ok(td), Ok(rname)) = (
                r.get::<_, String>(0),
                r.get::<_, String>(1),
                r.get::<_, String>(2),
            ) && matched_dates.contains(td.as_str())
                && let Some(&s_idx) = panel.ts_to_idx.get(&ts)
                && let Some(&d_idx) = panel.stocks[s_idx].date_to_idx.get(&td)
            {
                by_rule.entry(rname).or_default().push((s_idx, d_idx));
            }
        }
        for (rname, pairs) in by_rule {
            if pairs.len() < 10 {
                continue;
            }
            let mut p_res = Vec::with_capacity(periods.len());
            let mut p_surge = Vec::with_capacity(periods.len());
            let mut big_loss = 0usize;
            let mut raw_cnt = 0usize;
            for period in &periods {
                let mut sr = 0.0;
                let mut cr = 0usize;
                let mut ss = 0.0;
                let mut cs = 0usize;
                for &(s_idx, d_idx) in &pairs {
                    let td = panel.stocks[s_idx].trade_dates[d_idx].as_str();
                    if td < period.start_date.as_str() || td > period.end_date.as_str() {
                        continue;
                    }
                    if let Some(r) = labels.fwd_ret[s_idx][d_idx] {
                        sr += r;
                        cr += 1;
                    }
                    if let Some(s) = labels.surge_excess[s_idx][d_idx] {
                        ss += s;
                        cs += 1;
                    }
                }
                p_res.push((cr > 0).then(|| sr / (cr as f64)));
                p_surge.push((cs > 0).then(|| ss / (cs as f64)));
            }
            for &(s_idx, d_idx) in &pairs {
                if let Some(raw) = labels.raw_ret[s_idx][d_idx] {
                    raw_cnt += 1;
                    if raw <= req.objective.big_loss_pct {
                        big_loss += 1;
                    }
                }
            }
            market_linkage.push(MarketLinkageRow {
                label: rname,
                count: pairs.len(),
                period_res: p_res,
                period_surge: p_surge,
                big_loss_rate: (raw_cnt > 0).then(|| (big_loss as f64) * 100.0 / (raw_cnt as f64)),
            });
        }
        market_linkage.sort_by(|a, b| {
            let av = a.period_res.last().copied().flatten().unwrap_or(-999.0);
            let bv = b.period_res.last().copied().flatten().unwrap_or(-999.0);
            bv.total_cmp(&av)
        });
    }

    build_final_result(
        "market",
        started,
        &panel,
        &labels,
        &hits,
        &req.objective,
        &periods,
        &req.view,
        None,
        Vec::new(),
        market_linkage,
        market_timeline,
        None,
        warnings,
    )
}

pub fn run_cross_day_matrix(req: CrossDayMatrixRequest) -> Result<Vec<CrossDayChainRow>, String> {
    let periods = resolve_periods(req.periods);
    let panel = get_or_load_panel(&req.source_path, "std")?;
    let labels = compute_objective_labels(&panel, &req.objective);

    let conn = open_result_conn(&req.source_path)?;
    let mut stmt = conn
        .prepare("SELECT ts_code, trade_date, rule_id, rule_name FROM strategy_triggers")
        .map_err(|e| format!("查询 strategy_triggers 失败: {e}"))?;
    let mut rows = stmt
        .query([])
        .map_err(|e| format!("读取 strategy_triggers 失败: {e}"))?;

    // Map rule_id -> rule_name, and stock_idx -> Vec<(day_idx, rule_id)>
    let mut rule_names: HashMap<String, String> = HashMap::new();
    let mut by_stock: HashMap<usize, Vec<(usize, String)>> = HashMap::new();
    let mut single_rule_res: HashMap<String, (f64, usize)> = HashMap::new();

    while let Some(r) = rows.next().map_err(|e| e.to_string())? {
        let ts: String = r.get(0).map_err(|e| e.to_string())?;
        let td: String = r.get(1).map_err(|e| e.to_string())?;
        let rid: String = r.get(2).map_err(|e| e.to_string())?;
        let rname: String = r.get(3).map_err(|e| e.to_string())?;
        let Some(&s_idx) = panel.ts_to_idx.get(&ts) else {
            continue;
        };
        let Some(&d_idx) = panel.stocks[s_idx].date_to_idx.get(&td) else {
            continue;
        };
        rule_names.entry(rid.clone()).or_insert(rname);
        if let Some(ret) = labels.fwd_ret[s_idx][d_idx] {
            let e = single_rule_res.entry(rid.clone()).or_insert((0.0, 0));
            e.0 += ret;
            e.1 += 1;
        }
        by_stock.entry(s_idx).or_default().push((d_idx, rid));
    }

    let base_mean: HashMap<String, f64> = single_rule_res
        .into_iter()
        .filter(|(_, (_, c))| *c > 0)
        .map(|(k, (s, c))| (k, s / (c as f64)))
        .collect();

    // Accumulate pairs (pre_id, target_id) -> Vec<(s_idx, d_idx_b)>
    let mut pair_hits: HashMap<(String, String), Vec<(usize, usize)>> = HashMap::new();
    let win = req.window_days;

    for (s_idx, mut events) in by_stock {
        events.sort_by_key(|(d, _)| *d);
        let stock = &panel.stocks[s_idx];
        for i in 0..events.len() {
            let (d_b, ref rid_b) = events[i];
            let mut seen_pre: HashSet<&str> = HashSet::new();
            // Walk backwards from i
            for j in (0..i).rev() {
                let (d_a, ref rid_a) = events[j];
                if rid_a == rid_b {
                    continue;
                }
                let gap = d_b.saturating_sub(d_a);
                if win == 0 {
                    if gap > 0 {
                        break;
                    }
                } else {
                    if gap == 0 {
                        continue;
                    }
                    if gap > win {
                        break;
                    }
                }
                if !seen_pre.insert(rid_a.as_str()) {
                    continue;
                }
                if let Some(hr) = req.hold_ratio
                    && gap > 0
                {
                    let ref_low = stock.low[d_a] * hr;
                    let mut ok = true;
                    for k in (d_a + 1)..=d_b {
                        if stock.close[k] < ref_low {
                            ok = false;
                            break;
                        }
                    }
                    if !ok {
                        continue;
                    }
                }
                pair_hits
                    .entry((rid_a.clone(), rid_b.clone()))
                    .or_default()
                    .push((s_idx, d_b));
            }
        }
    }

    let mut out = Vec::new();
    for ((pre_id, tgt_id), hits) in pair_hits {
        if hits.len() < 20 {
            continue;
        }
        let mut sum_all = 0.0;
        let mut cnt_all = 0usize;
        let mut big_loss = 0usize;
        let mut raw_cnt = 0usize;
        let mut p_res = Vec::with_capacity(periods.len());
        let mut p_surge = Vec::with_capacity(periods.len());

        for period in &periods {
            let mut sr = 0.0;
            let mut cr = 0usize;
            let mut ss = 0.0;
            let mut cs = 0usize;
            for &(s_idx, d_idx) in &hits {
                let td = panel.stocks[s_idx].trade_dates[d_idx].as_str();
                if td < period.start_date.as_str() || td > period.end_date.as_str() {
                    continue;
                }
                if let Some(r) = labels.fwd_ret[s_idx][d_idx] {
                    sr += r;
                    cr += 1;
                }
                if let Some(s) = labels.surge_excess[s_idx][d_idx] {
                    ss += s;
                    cs += 1;
                }
            }
            p_res.push((cr > 0).then(|| sr / (cr as f64)));
            p_surge.push((cs > 0).then(|| ss / (cs as f64)));
        }
        for &(s_idx, d_idx) in &hits {
            if let Some(r) = labels.fwd_ret[s_idx][d_idx] {
                sum_all += r;
                cnt_all += 1;
            }
            if let Some(raw) = labels.raw_ret[s_idx][d_idx] {
                raw_cnt += 1;
                if raw <= req.objective.big_loss_pct {
                    big_loss += 1;
                }
            }
        }
        let mean_res = (cnt_all > 0).then(|| sum_all / (cnt_all as f64));
        let base_a = base_mean.get(&pre_id).copied();
        let base_b = base_mean.get(&tgt_id).copied();
        let max_ab = match (base_a, base_b) {
            (Some(a), Some(b)) => Some(a.max(b)),
            (Some(a), None) => Some(a),
            (None, Some(b)) => Some(b),
            _ => None,
        };
        let lift_vs_max = match (mean_res, max_ab) {
            (Some(m), Some(mx)) => Some(m - mx),
            _ => None,
        };
        let all_p_pos = p_res.iter().all(|v| matches!(v, Some(x) if *x > 0.0));
        let is_true_gain = all_p_pos && matches!(lift_vs_max, Some(l) if l > 0.15);

        out.push(CrossDayChainRow {
            pre_rule_name: rule_names
                .get(&pre_id)
                .cloned()
                .unwrap_or_else(|| pre_id.clone()),
            target_rule_name: rule_names
                .get(&tgt_id)
                .cloned()
                .unwrap_or_else(|| tgt_id.clone()),
            pre_rule_id: pre_id,
            target_rule_id: tgt_id,
            count: hits.len(),
            period_res: p_res,
            period_surge: p_surge,
            mean_res,
            base_b_res: base_b,
            lift_vs_max,
            big_loss_rate: (raw_cnt > 0).then(|| (big_loss as f64) * 100.0 / (raw_cnt as f64)),
            is_true_gain,
        });
    }

    out.sort_by(|a, b| {
        b.is_true_gain.cmp(&a.is_true_gain).then_with(|| {
            b.lift_vs_max
                .unwrap_or(-999.0)
                .total_cmp(&a.lift_vs_max.unwrap_or(-999.0))
        })
    });
    out.truncate(30);
    Ok(out)
}

pub fn get_research_sample_kline(
    req: SampleKlineRequest,
) -> Result<ResearchSampleKlineData, String> {
    let db_path = source_db_path(&req.source_path);
    let db_str = db_path
        .to_str()
        .ok_or_else(|| "stock_data.db 路径无效".to_string())?;
    let conn = open_db_readonly(db_str).map_err(|e| format!("打开 stock_data.db 失败: {e}"))?;

    let mut stmt = conn
        .prepare(
            "SELECT trade_date, open, high, low, close, vol
             FROM stock_data
             WHERE ts_code = ? AND adj_type = 'qfq' AND close IS NOT NULL
             ORDER BY trade_date ASC",
        )
        .map_err(|e| format!("查询样本K线失败: {e}"))?;
    let mut rows = stmt
        .query(params![&req.ts_code])
        .map_err(|e| format!("执行样本K线查询失败: {e}"))?;

    let mut all_bars = Vec::new();
    while let Some(r) = rows.next().map_err(|e| e.to_string())? {
        let td: String = r.get(0).map_err(|e| e.to_string())?;
        let close: f64 = r.get(4).map_err(|e| e.to_string())?;
        let open: f64 = r.get::<_, Option<f64>>(1).ok().flatten().unwrap_or(close);
        let high: f64 = r.get::<_, Option<f64>>(2).ok().flatten().unwrap_or(close);
        let low: f64 = r.get::<_, Option<f64>>(3).ok().flatten().unwrap_or(close);
        let vol: f64 = r.get::<_, Option<f64>>(5).ok().flatten().unwrap_or(0.0);
        all_bars.push(SampleKlineBar {
            trade_date: td,
            open,
            high,
            low,
            close,
            vol,
            cyq_mac: None,
            cyq_q: None,
        });
    }

    let trig_pos = all_bars
        .binary_search_by(|b| b.trade_date.as_str().cmp(req.trigger_date.as_str()))
        .ok();
    let (start_i, end_i, rel_trig) = if let Some(pos) = trig_pos {
        let s = pos.saturating_sub(req.pre_bars);
        let e = (pos + 1 + req.post_bars).min(all_bars.len());
        (s, e, Some(pos - s))
    } else {
        let e = all_bars.len();
        let s = e.saturating_sub(req.pre_bars + req.post_bars + 1);
        (s, e, None)
    };
    let mut bars = all_bars[start_i..end_i].to_vec();

    let mut cyq_q = None;
    let mut cyq_g = None;
    let mut cyq_u = None;
    let cyq_path = cyq_chen_db_path(&req.source_path);
    if cyq_path.exists()
        && let Some(cyq_str) = cyq_path.to_str()
        && let Ok(cyq_conn) = open_db_readonly(cyq_str)
        && !bars.is_empty()
    {
        let first_d = bars.first().unwrap().trade_date.clone();
        let last_d = bars.last().unwrap().trade_date.clone();
        if let Ok(mut cstmt) = cyq_conn.prepare(
            "SELECT trade_date, main_avg_cost, main_known_total, main_cost_gap, upper_cost_burden
             FROM cyq_chen_snapshot
             WHERE ts_code = ? AND trade_date >= ? AND trade_date <= ?",
        ) && let Ok(mut crows) = cstmt.query(params![&req.ts_code, &first_d, &last_d])
        {
            let mut map: HashMap<String, (Option<f64>, Option<f64>, Option<f64>, Option<f64>)> =
                HashMap::new();
            while let Ok(Some(r)) = crows.next() {
                if let Ok(td) = r.get::<_, String>(0) {
                    map.insert(
                        td,
                        (
                            r.get::<_, Option<f64>>(1).ok().flatten(),
                            r.get::<_, Option<f64>>(2).ok().flatten(),
                            r.get::<_, Option<f64>>(3).ok().flatten(),
                            r.get::<_, Option<f64>>(4).ok().flatten(),
                        ),
                    );
                }
            }
            for b in &mut bars {
                if let Some(&(mac, q, g, u)) = map.get(&b.trade_date) {
                    b.cyq_mac = mac;
                    b.cyq_q = q;
                    if b.trade_date == req.trigger_date {
                        cyq_q = q;
                        cyq_g = g;
                        cyq_u = u;
                    }
                }
            }
        }
    }

    // Load key market indicators on trigger_date
    let mut market_snapshot = BTreeMap::new();
    if let Ok(mut mstmt) = conn.prepare(
        "SELECT name, value FROM indicator_panel_values
         WHERE ts_code = '' AND trade_date = ?
           AND name IN ('MKT_ALL_RET20', 'MKT_ALL_DD20', 'MKT_D10', 'MKT_SIZE_EFF10', 'MKT_AMT_REL10')",
    ) && let Ok(mut mrows) = mstmt.query(params![&req.trigger_date])
    {
        while let Ok(Some(r)) = mrows.next() {
            if let (Ok(k), Ok(v)) = (r.get::<_, String>(0), r.get::<_, f64>(1))
                && v.is_finite()
            {
                market_snapshot.insert(k, v);
            }
        }
    }

    // Load recent rules (within 15 bars before trigger_date)
    let mut recent_rules = Vec::new();
    if let (Some(pos), Ok(rconn)) = (trig_pos, open_result_conn(&req.source_path))
        && let Ok(mut rstmt) = rconn.prepare(
            "SELECT trade_date, rule_name FROM strategy_triggers
             WHERE ts_code = ? AND trade_date < ?
             ORDER BY trade_date DESC LIMIT 30",
        )
        && let Ok(mut rrows) = rstmt.query(params![&req.ts_code, &req.trigger_date])
    {
        let mut date_to_pos: HashMap<&str, usize> = HashMap::new();
        for (i, b) in all_bars.iter().enumerate() {
            date_to_pos.insert(b.trade_date.as_str(), i);
        }
        while let Ok(Some(r)) = rrows.next() {
            if let (Ok(td), Ok(rname)) = (r.get::<_, String>(0), r.get::<_, String>(1))
                && let Some(&p_idx) = date_to_pos.get(td.as_str())
                && pos > p_idx
                && pos - p_idx <= 15
            {
                let tag = format!("{rname}(-{}d)", pos - p_idx);
                if !recent_rules.contains(&tag) {
                    recent_rules.push(tag);
                }
                if recent_rules.len() >= 6 {
                    break;
                }
            }
        }
    }

    let name = build_name_map(&req.source_path)
        .ok()
        .and_then(|m| m.get(&req.ts_code).cloned())
        .unwrap_or_default();

    Ok(ResearchSampleKlineData {
        ts_code: req.ts_code,
        name,
        trigger_date: req.trigger_date,
        trigger_index: rel_trig,
        bars,
        cyq_q,
        cyq_g,
        cyq_u,
        market_snapshot,
        recent_rules,
    })
}

#[allow(clippy::too_many_arguments)]
fn build_final_result(
    domain: &str,
    started: Instant,
    panel: &ResearchPanel,
    labels: &crate::research::panel::ObjectiveLabels,
    hits: &[ResearchHit],
    obj: &crate::research::types::ResearchObjectiveConfig,
    periods: &[ResearchPeriod],
    view: &crate::research::types::ResearchViewConfig,
    baseline_keys: Option<&[String]>,
    chip_zones: Vec<crate::research::types::ChipZoneRow>,
    market_linkage: Vec<MarketLinkageRow>,
    market_timeline: Vec<MarketTimelinePoint>,
    q_med: Option<f64>,
    warnings: Vec<String>,
) -> Result<ResearchRunResult, String> {
    let all_refs: Vec<&ResearchHit> = hits.iter().collect();
    let overall = compute_split_metrics("全期".to_string(), &all_refs, panel, labels, obj);
    let (period_rows, board_rows, mv_rows) =
        build_period_board_mv_splits(hits, panel, labels, obj, periods);
    let response_1d = compute_response_1d(hits, panel, labels, obj, periods, view);
    let (heatmap_2d, cell_map) = compute_heatmap_2d(hits, panel, labels, periods, view);
    let factor_scan = compute_factor_scan(hits, panel, labels, periods);

    let drill_indices = view
        .drill_cell
        .as_deref()
        .and_then(|k| cell_map.get(k))
        .map(|v| v.as_slice());

    // Pre-collect recent rules for up to 160 candidate samples
    let mut sample_pairs = Vec::new();
    let (mut samples, swap_in_count, swap_out_count, hit_keys) = build_samples(
        hits,
        panel,
        labels,
        baseline_keys,
        drill_indices,
        &HashMap::new(),
    );
    for s in &samples {
        sample_pairs.push((s.ts_code.clone(), s.trade_date.clone()));
    }
    let recent_map = load_recent_rules_for_samples(&panel.source_path, &sample_pairs, panel);
    for s in &mut samples {
        if let Some(rr) = recent_map.get(&s.key) {
            s.recent_rules = rr.clone();
        }
    }

    let overlap_rows = if domain == "opportunity" && !hits.is_empty() {
        compute_rule_overlaps(&panel.source_path, hits, panel)
    } else {
        Vec::new()
    };

    let unique_days: HashSet<&str> = hits.iter().map(|h| h.trade_date(panel)).collect();
    let avg_daily_hits = if unique_days.is_empty() {
        0.0
    } else {
        hits.len() as f64 / unique_days.len() as f64
    };

    Ok(ResearchRunResult {
        domain: domain.to_string(),
        elapsed_ms: started.elapsed().as_millis() as u64,
        stock_pool_size: panel.stocks.len(),
        total_hits: hits.len(),
        avg_daily_hits,
        swap_in_count,
        swap_out_count,
        overall_mean_ret: overall.mean_ret,
        overall_surge_pp: overall.surge_pp,
        overall_big_loss_rate: overall.big_loss_rate,
        quarter_pos: overall.quarter_pos,
        quarter_total: overall.quarter_total,
        q_med,
        period_rows,
        board_rows,
        mv_rows,
        response_1d,
        heatmap_2d,
        factor_scan,
        overlap_rows,
        chip_zones,
        market_linkage,
        market_timeline,
        samples,
        hit_keys,
        warnings,
    })
}

fn compute_rule_overlaps(
    source_path: &str,
    hits: &[ResearchHit],
    panel: &ResearchPanel,
) -> Vec<RuleOverlapRow> {
    let Ok(conn) = open_result_conn(source_path) else {
        return Vec::new();
    };
    let Ok(mut stmt) =
        conn.prepare("SELECT ts_code, trade_date, rule_id, rule_name FROM strategy_triggers")
    else {
        return Vec::new();
    };
    let Ok(mut rows) = stmt.query([]) else {
        return Vec::new();
    };

    let mut hit_by_stock: HashMap<usize, Vec<usize>> = HashMap::new();
    for h in hits {
        hit_by_stock.entry(h.stock_idx).or_default().push(h.day_idx);
    }
    for v in hit_by_stock.values_mut() {
        v.sort_unstable();
        v.dedup();
    }

    let mut rule_names: HashMap<String, String> = HashMap::new();
    // rule_id -> (same_day_hits, win3_hits)
    let mut same_day_set: HashMap<String, HashSet<(usize, usize)>> = HashMap::new();
    let mut win3_set: HashMap<String, HashSet<(usize, usize)>> = HashMap::new();

    while let Ok(Some(r)) = rows.next() {
        if let (Ok(ts), Ok(td), Ok(rid), Ok(rname)) = (
            r.get::<_, String>(0),
            r.get::<_, String>(1),
            r.get::<_, String>(2),
            r.get::<_, String>(3),
        ) && let Some(&s_idx) = panel.ts_to_idx.get(&ts)
            && let Some(target_days) = hit_by_stock.get(&s_idx)
            && let Some(&d_idx) = panel.stocks[s_idx].date_to_idx.get(&td)
        {
            rule_names.entry(rid.clone()).or_insert(rname);
            // Check binary search around d_idx within ±3 bars
            let lo = d_idx.saturating_sub(3);
            let hi = d_idx + 3;
            let pos = target_days.partition_point(|&x| x < lo);
            for &td_idx in &target_days[pos..] {
                if td_idx > hi {
                    break;
                }
                if td_idx == d_idx {
                    same_day_set
                        .entry(rid.clone())
                        .or_default()
                        .insert((s_idx, td_idx));
                }
                win3_set
                    .entry(rid.clone())
                    .or_default()
                    .insert((s_idx, td_idx));
            }
        }
    }

    let denom = hits.len().max(1) as f64;
    let mut out: Vec<RuleOverlapRow> = rule_names
        .into_iter()
        .filter_map(|(rid, rname)| {
            let w3 = win3_set.get(&rid).map(|s| s.len()).unwrap_or(0);
            if w3 == 0 {
                return None;
            }
            let sd = same_day_set.get(&rid).map(|s| s.len()).unwrap_or(0);
            Some(RuleOverlapRow {
                rule_id: rid,
                rule_name: rname,
                same_day_overlap_pct: sd as f64 * 100.0 / denom,
                window3_cover_pct: w3 as f64 * 100.0 / denom,
                overlap_count: w3,
            })
        })
        .collect();
    out.sort_by(|a, b| b.window3_cover_pct.total_cmp(&a.window3_cover_pct));
    out.truncate(15);
    out
}

pub fn run_chip_stock_trace(req: ChipStockTraceRequest) -> Result<ChipStockTraceResult, String> {
    let started = Instant::now();
    let ts_code = lianghua_app_shared::normalize_ts_code(&req.ts_code)
        .ok_or_else(|| format!("股票代码格式无效: {}", req.ts_code))?;

    let chip_cfg = ChipChangeConfig {
        version: 5,
        sell_fallback: Some(ChipSellFallback::Proportional),
        strategy: req.strategies.clone(),
    };
    let compiled = chip_cfg.compile()?;
    let mut req_keys = collect_chen_chip_runtime_keys(&compiled);

    let compiled_base = if let Some(ref b_strats) = req.baseline_strategies {
        let bcfg = ChipChangeConfig {
            version: 5,
            sell_fallback: Some(ChipSellFallback::Proportional),
            strategy: b_strats.clone(),
        };
        let bc = bcfg.compile()?;
        req_keys.extend(collect_chen_chip_runtime_keys(&bc));
        Some(bc)
    } else {
        None
    };
    for k in ["O", "H", "L", "C", "V"] {
        req_keys.insert(k.to_string());
    }

    let reader = DataReader::new_with_runtime_keys(&req.source_path, &req_keys)?;
    let start_query = "20100101";
    let end_query = req.end_date.as_deref().unwrap_or("20991231");
    let mut rows_map = reader.load_batch(&[ts_code.clone()], "qfq", start_query, end_query)?;
    let mut row = rows_map
        .remove(ts_code.as_str())
        .ok_or_else(|| format!("未找到股票 {ts_code} 的行情数据"))?;

    let st_list = load_st_list(&req.source_path).unwrap_or_default();
    let total_share_map = load_total_share_map(&req.source_path).unwrap_or_default();
    inject_stock_extra_fields(
        &mut row,
        &ts_code,
        st_list.contains(&ts_code),
        total_share_map.get(&ts_code).copied(),
    )?;

    let chen_cfg = ChenChipConfig {
        bucket_pct: req.bucket_pct.clamp(0.2, 5.0),
        warmup_days: req.warmup_days.clamp(30, 360),
        ..ChenChipConfig::default()
    };
    let req_start = req.start_date.as_deref().unwrap_or("20220101");
    let min_idx = row
        .trade_dates
        .binary_search_by(|d| d.as_str().cmp(req_start))
        .unwrap_or_else(|i| i);
    let start_idx = chen_cfg.warmup_days.max(min_idx);
    let out_start = row
        .trade_dates
        .get(start_idx)
        .ok_or_else(|| "可用交易日不足以完成预热期".to_string())?
        .clone();

    let snaps =
        compute_chen_chip_snapshots_with_compiled_config(&row, &out_start, &compiled, chen_cfg)?;
    let base_map: HashMap<String, (Option<f64>, Option<f64>)> = if let Some(ref bc) = compiled_base
    {
        compute_chen_chip_snapshots_with_compiled_config(&row, &out_start, bc, chen_cfg)
            .unwrap_or_default()
            .into_iter()
            .filter_map(|s| {
                s.trade_date
                    .map(|td| (td, (s.main_known_total, s.main_avg_cost)))
            })
            .collect()
    } else {
        HashMap::new()
    };

    // Evaluate which non-chip-state strategies triggered on each day for diagnostics
    let mut rule_hit_counts: BTreeMap<String, usize> = BTreeMap::new();
    let mut daily_rules: HashMap<String, Vec<String>> = HashMap::new();
    if let Ok(mut rt) = row_into_rt(row.clone()) {
        let n_len = row.trade_dates.len();
        for strat in &req.strategies {
            if let Ok(prog) =
                lianghua_core::tracking::TrackExpression::compile(&strat.when, &HashSet::new())
                && let Ok(val) = rt.eval_program(prog.program())
            {
                let bools: Vec<bool> = match val {
                    Value::Bool(t) => vec![matches!(t, Truth::True); n_len],
                    Value::BoolSeries(ts) => {
                        ts.into_iter().map(|t| matches!(t, Truth::True)).collect()
                    }
                    _ => Vec::new(),
                };
                for (i, &hit) in bools.iter().enumerate().skip(start_idx) {
                    if hit && let Some(td) = row.trade_dates.get(i) {
                        *rule_hit_counts.entry(strat.name.clone()).or_insert(0) += 1;
                        daily_rules
                            .entry(td.clone())
                            .or_default()
                            .push(strat.name.clone());
                    }
                }
            }
        }
    }

    let opens = row.cols.get("O");
    let highs = row.cols.get("H");
    let lows = row.cols.get("L");
    let closes = row.cols.get("C");
    let vols = row.cols.get("V");
    let date_to_idx: HashMap<&str, usize> = row
        .trade_dates
        .iter()
        .enumerate()
        .map(|(i, d)| (d.as_str(), i))
        .collect();

    let mut out_rows = Vec::with_capacity(snaps.len());
    for snap in snaps {
        let Some(td) = snap.trade_date else {
            continue;
        };
        let Some(&idx) = date_to_idx.get(td.as_str()) else {
            continue;
        };
        let close = closes
            .and_then(|c| c.get(idx).copied().flatten())
            .unwrap_or(snap.close);
        let open = opens
            .and_then(|c| c.get(idx).copied().flatten())
            .unwrap_or(close);
        let high = highs
            .and_then(|c| c.get(idx).copied().flatten())
            .unwrap_or(close);
        let low = lows
            .and_then(|c| c.get(idx).copied().flatten())
            .unwrap_or(close);
        let vol = vols
            .and_then(|c| c.get(idx).copied().flatten())
            .unwrap_or(0.0);
        let (base_q, base_mac) = base_map.get(&td).copied().unwrap_or((None, None));
        let main_net_buy = snap.flow.as_ref().map(|f| f.main_bought - f.main_sold);
        out_rows.push(ChipTraceDayRow {
            triggered_rules: daily_rules.remove(&td).unwrap_or_default(),
            trade_date: td,
            open,
            high,
            low,
            close,
            vol,
            cyq_q: snap.main_known_total,
            cyq_g: snap.main_cost_gap,
            cyq_u: snap.upper_cost_burden,
            cyq_mac: snap.main_avg_cost,
            base_q,
            base_mac,
            main_net_buy,
        });
    }

    let name = build_name_map(&req.source_path)
        .ok()
        .and_then(|m| m.get(&ts_code).cloned())
        .unwrap_or_default();

    Ok(ChipStockTraceResult {
        ts_code,
        name,
        elapsed_ms: started.elapsed().as_millis() as u64,
        rows: out_rows,
        rule_hit_counts,
    })
}

fn eval_market_val_to_f64(val: Value, n_days: usize) -> Vec<Option<f64>> {
    match val {
        Value::Num(x) => vec![x.is_finite().then_some(x); n_days],
        Value::NumSeries(xs) => xs
            .into_iter()
            .map(|o| o.filter(|v| v.is_finite()))
            .collect(),
        Value::SharedNumSeries(xs) => xs.iter().map(|o| o.filter(|v| v.is_finite())).collect(),
        Value::NumWindow { values, range } => values[range]
            .iter()
            .map(|o| o.filter(|v| v.is_finite()))
            .collect(),
        other @ (Value::LatestNum { .. } | Value::SeriesWithTail { .. }) => other
            .into_num_series(n_days)
            .unwrap_or_else(|_| vec![None; n_days])
            .into_iter()
            .map(|o| o.filter(|v| v.is_finite()))
            .collect(),
        Value::Bool(t) => vec![
            match t {
                Truth::True => Some(1.0),
                Truth::False => Some(0.0),
                Truth::Unknown => None,
            };
            n_days
        ],
        Value::BoolSeries(ts) => ts
            .into_iter()
            .map(|t| match t {
                Truth::True => Some(1.0),
                Truth::False => Some(0.0),
                Truth::Unknown => None,
            })
            .collect(),
    }
}

fn autocorr_lag(series: &[Option<f64>], lag: usize) -> Option<f64> {
    if series.len() <= lag + 10 {
        return None;
    }
    let mut xs = Vec::new();
    let mut ys = Vec::new();
    for i in lag..series.len() {
        if let (Some(a), Some(b)) = (series[i - lag], series[i]) {
            xs.push(a);
            ys.push(b);
        }
    }
    if xs.len() < 15 {
        return None;
    }
    let n = xs.len() as f64;
    let mx = xs.iter().sum::<f64>() / n;
    let my = ys.iter().sum::<f64>() / n;
    let mut num = 0.0;
    let mut dx = 0.0;
    let mut dy = 0.0;
    for (&x, &y) in xs.iter().zip(ys.iter()) {
        let a = x - mx;
        let b = y - my;
        num += a * b;
        dx += a * a;
        dy += b * b;
    }
    let denom = (dx * dy).sqrt();
    (denom > 1e-12).then(|| num / denom)
}

pub fn run_market_expr_study(req: MarketExprStudyRequest) -> Result<MarketExprStudyResult, String> {
    let started = Instant::now();
    let periods = resolve_periods(req.periods);
    let panel = get_or_load_panel(&req.source_path, "fast")?;
    let dates = &panel.all_trade_dates;
    let n_days = dates.len();
    if n_days == 0 {
        return Err("市场指标库为空，请先计算市场指标".to_string());
    }
    if req.expr.trim().is_empty() {
        return Err("市场研究表达式不能为空".to_string());
    }

    let mut rt = Runtime::default();
    for ind_name in &panel.market_indicator_names {
        let mut s = Vec::with_capacity(n_days);
        for d in dates {
            s.push(
                panel
                    .market_by_date
                    .get(d)
                    .and_then(|m| m.get(ind_name).copied()),
            );
        }
        rt.vars.insert(ind_name.clone(), Value::NumSeries(s));
    }

    let prog = lianghua_core::tracking::TrackExpression::compile(&req.expr, &HashSet::new())
        .map_err(|e| format!("市场表达式语法错误: {e}"))?;
    let val = rt
        .eval_program(prog.program())
        .map_err(|e| format!("市场表达式求值失败: {}", e.msg))?;
    let expr_series = eval_market_val_to_f64(val, n_days);

    let matched_vec: Vec<bool> = if let Some(cond) = req
        .condition_expr
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let cprog = lianghua_core::tracking::TrackExpression::compile(cond, &HashSet::new())
            .map_err(|e| format!("条件表达式语法错误: {e}"))?;
        let cval = rt
            .eval_program(cprog.program())
            .map_err(|e| format!("条件表达式求值失败: {}", e.msg))?;
        eval_market_val_to_f64(cval, n_days)
            .into_iter()
            .map(|o| o.map(|v| v != 0.0).unwrap_or(false))
            .collect()
    } else {
        expr_series
            .iter()
            .map(|o| o.map(|v| v > 0.0).unwrap_or(false))
            .collect()
    };

    // Compute forward 5 / 10 / 15d equal-weight pool returns & 10d surge rate
    let mut obj5 = ResearchObjectiveConfig::default();
    obj5.horizon = 5;
    obj5.benchmark = "abs".to_string();
    let lab5 = compute_objective_labels(&panel, &obj5);

    let mut obj10 = ResearchObjectiveConfig::default();
    obj10.horizon = 10;
    obj10.benchmark = "abs".to_string();
    let lab10 = compute_objective_labels(&panel, &obj10);

    let mut obj15 = ResearchObjectiveConfig::default();
    obj15.horizon = 15;
    obj15.benchmark = "abs".to_string();
    let lab15 = compute_objective_labels(&panel, &obj15);

    let mut valid_vals: Vec<f64> = expr_series.iter().copied().flatten().collect();
    valid_vals.sort_by(|a, b| a.total_cmp(b));
    let q_at = |p: f64| -> Option<f64> {
        if valid_vals.is_empty() {
            return None;
        }
        let idx = ((valid_vals.len() - 1) as f64 * p).round() as usize;
        Some(valid_vals[idx])
    };
    let mean = (!valid_vals.is_empty())
        .then(|| valid_vals.iter().sum::<f64>() / (valid_vals.len() as f64));
    let std = mean.map(|m| {
        let var = valid_vals.iter().map(|&v| (v - m).powi(2)).sum::<f64>()
            / (valid_vals.len().max(1) as f64);
        var.sqrt()
    });

    let matched_days = matched_vec.iter().filter(|&&b| b).count();
    let summary = MarketDistSummary {
        total_days: n_days,
        valid_days: valid_vals.len(),
        matched_days,
        mean,
        std,
        min: q_at(0.0),
        p10: q_at(0.10),
        p25: q_at(0.25),
        p50: q_at(0.50),
        p75: q_at(0.75),
        p90: q_at(0.90),
        max: q_at(1.0),
        autocorr_1: autocorr_lag(&expr_series, 1),
        autocorr_5: autocorr_lag(&expr_series, 5),
        autocorr_10: autocorr_lag(&expr_series, 10),
        autocorr_20: autocorr_lag(&expr_series, 20),
    };

    // Quantile binning for continuous 1D forward market response
    let n_bins = req.bins.clamp(2, 10);
    let mut edges = Vec::new();
    if !valid_vals.is_empty() {
        for i in 1..n_bins {
            let idx =
                ((valid_vals.len() - 1) as f64 * (i as f64) / (n_bins as f64)).round() as usize;
            edges.push(valid_vals[idx]);
        }
    }
    let bin_of = |v: f64| -> usize {
        for (i, &e) in edges.iter().enumerate() {
            if v <= e {
                return i;
            }
        }
        edges.len()
    };
    let mut bin_labels = Vec::with_capacity(edges.len() + 1);
    if edges.is_empty() {
        bin_labels.push("全部".to_string());
    } else {
        bin_labels.push(format!("≤{:.2}", edges[0]));
        for i in 1..edges.len() {
            bin_labels.push(format!("{:.2}~{:.2}", edges[i - 1], edges[i]));
        }
        bin_labels.push(format!(">{:.2}", edges[edges.len() - 1]));
    }

    let make_bin_row = |label: String, idxs: &[usize]| -> MarketBinRow {
        let mut s5 = 0.0;
        let mut c5 = 0usize;
        let mut s10 = 0.0;
        let mut c10 = 0usize;
        let mut s15 = 0.0;
        let mut c15 = 0usize;
        let mut ssg = 0.0;
        let mut csg = 0usize;
        let mut p10 = vec![(0.0, 0usize); periods.len()];
        for &i in idxs {
            let d = dates[i].as_str();
            if let Some(&v) = lab5.date_pool_ret.get(d) {
                s5 += v;
                c5 += 1;
            }
            if let Some(&v) = lab10.date_pool_ret.get(d) {
                s10 += v;
                c10 += 1;
                for (pi, p) in periods.iter().enumerate() {
                    if d >= p.start_date.as_str() && d <= p.end_date.as_str() {
                        p10[pi].0 += v;
                        p10[pi].1 += 1;
                    }
                }
            }
            if let Some(&v) = lab15.date_pool_ret.get(d) {
                s15 += v;
                c15 += 1;
            }
            if let Some(&v) = lab10.date_pool_surge.get(d) {
                ssg += v;
                csg += 1;
            }
        }
        MarketBinRow {
            bin_label: label,
            days: idxs.len(),
            fwd5_ret: (c5 > 0).then(|| s5 / (c5 as f64)),
            fwd10_ret: (c10 > 0).then(|| s10 / (c10 as f64)),
            fwd15_ret: (c15 > 0).then(|| s15 / (c15 as f64)),
            fwd10_surge: (csg > 0).then(|| ssg / (csg as f64)),
            period_fwd10: p10
                .into_iter()
                .map(|(s, c)| (c > 0).then(|| s / (c as f64)))
                .collect(),
        }
    };

    let mut bin_idxs: Vec<Vec<usize>> = vec![Vec::new(); bin_labels.len()];
    let mut matched_idxs = Vec::new();
    for i in 0..n_days {
        if let Some(v) = expr_series[i] {
            bin_idxs[bin_of(v)].push(i);
        }
        if matched_vec[i] {
            matched_idxs.push(i);
        }
    }
    let bins: Vec<MarketBinRow> = bin_labels
        .into_iter()
        .enumerate()
        .map(|(bi, lb)| make_bin_row(lb, &bin_idxs[bi]))
        .collect();
    let condition_summary =
        (!matched_idxs.is_empty()).then(|| make_bin_row("条件命中日".to_string(), &matched_idxs));

    // Load real index OHLC for benchmark comparison (adj_type = 'ind')
    let bench_code = if req.benchmark_code.trim().is_empty() {
        "000001.SH"
    } else {
        req.benchmark_code.trim()
    };
    let mut bench_ohlc: HashMap<String, (f64, f64, f64, f64)> = HashMap::new();
    if bench_code != "ALL_EQ" {
        let db_path = source_db_path(&req.source_path);
        if let Some(db_str) = db_path.to_str()
            && let Ok(conn) = open_db_readonly(db_str)
            && let Ok(mut stmt) = conn.prepare(
                "SELECT trade_date, open, high, low, close
                 FROM stock_data
                 WHERE ts_code = ? AND adj_type = 'ind' AND close IS NOT NULL
                 ORDER BY trade_date ASC",
            )
            && let Ok(mut rows) = stmt.query(params![bench_code])
        {
            while let Ok(Some(r)) = rows.next() {
                if let (Ok(td), Ok(c)) = (r.get::<_, String>(0), r.get::<_, f64>(4)) {
                    let o = r.get::<_, Option<f64>>(1).ok().flatten().unwrap_or(c);
                    let h = r.get::<_, Option<f64>>(2).ok().flatten().unwrap_or(c);
                    let l = r.get::<_, Option<f64>>(3).ok().flatten().unwrap_or(c);
                    bench_ohlc.insert(td, (o, h, l, c));
                }
            }
        }
    }

    // Compute equal-weight all-market, small-cap, and large-cap cumulative NAVs
    let mut all_eq_nav_vec = vec![None; n_days];
    let mut small_nav_vec = vec![None; n_days];
    let mut large_nav_vec = vec![None; n_days];
    let mut nav = 1.0f64;
    let mut s_nav = 1.0f64;
    let mut l_nav = 1.0f64;
    for (i, d) in dates.iter().enumerate() {
        if let Some(m) = panel.market_by_date.get(d) {
            if let Some(&r) = m.get("MKT_ALL_DAY")
                && r.is_finite()
            {
                nav *= 1.0 + r / 100.0;
            }
            if let Some(&r) = m.get("MKT_SMALL_RET")
                && r.is_finite()
            {
                s_nav *= 1.0 + r / 100.0;
            }
            if let Some(&r) = m.get("MKT_LARGE_RET")
                && r.is_finite()
            {
                l_nav *= 1.0 + r / 100.0;
            }
        }
        all_eq_nav_vec[i] = Some(nav);
        small_nav_vec[i] = Some(s_nav);
        large_nav_vec[i] = Some(l_nav);
    }

    // Contemporaneous 4-axis market structure profile (matched days vs full history)
    let profile_specs = [
        ("方向与参与", "MKT_ALL_RET10", "10日整体等权收益", "%"),
        ("方向与参与", "MKT_ALL_RET20", "20日整体等权收益", "%"),
        ("方向与参与", "MKT_WIN_MED10", "10日个股收益中位数", "%"),
        ("方向与参与", "MKT_WIN_UP_SHARE10", "10日上涨股票占比", "%"),
        ("方向与参与", "MKT_D10", "10日路径推进效率", ""),
        ("大小盘风格", "MKT_SMALL_RET10", "小盘10日累计收益", "%"),
        ("大小盘风格", "MKT_LARGE_RET10", "大盘10日累计收益", "%"),
        ("大小盘风格", "MKT_SIZE_EFF10", "10日大小盘相对效率", ""),
        ("主线延续", "MKT_CON_LEAD_KEEP10", "概念10日领先保留率", "%"),
        (
            "主线延续",
            "MKT_CON_FORMER_EXCESS10",
            "概念原领先相对优势",
            "pp",
        ),
        ("主线延续", "MKT_CON_UP10", "概念当段上涨组比例", "%"),
        ("主线延续", "MKT_IND_UP10", "行业当段上涨组比例", "%"),
        ("活跃与风险", "MKT_AMT_REL10", "10日典型股相对量能", "倍"),
        ("活跃与风险", "MKT_ALL_DD20", "20日整体最大回撤", "%"),
        ("活跃与风险", "MKT_ALL_VOL10", "10日整体日波动率", "%"),
    ];

    let calc_mean_med = |vals: &mut Vec<f64>| -> (Option<f64>, Option<f64>) {
        if vals.is_empty() {
            return (None, None);
        }
        let mean = vals.iter().sum::<f64>() / (vals.len() as f64);
        vals.sort_by(|a, b| a.total_cmp(b));
        let med = vals[vals.len() / 2];
        (Some(mean), Some(med))
    };

    let mut market_profile = Vec::new();
    for (axis, key, label, unit) in profile_specs {
        let mut m_vals = Vec::new();
        let mut a_vals = Vec::new();
        for (i, d) in dates.iter().enumerate() {
            if let Some(&v) = panel.market_by_date.get(d).and_then(|m| m.get(key))
                && v.is_finite()
            {
                a_vals.push(v);
                if matched_vec[i] {
                    m_vals.push(v);
                }
            }
        }
        if a_vals.is_empty() {
            continue;
        }
        let (mm, mmed) = calc_mean_med(&mut m_vals);
        let (am, amed) = calc_mean_med(&mut a_vals);
        market_profile.push(MarketProfileStatRow {
            axis: axis.to_string(),
            metric_key: key.to_string(),
            label: label.to_string(),
            unit: unit.to_string(),
            matched_mean: mm,
            matched_median: mmed,
            all_mean: am,
            all_median: amed,
        });
    }

    // Full return distribution statistics for 5 / 10 / 15 days
    let build_ret_dist = |h_label: &str, map: &HashMap<String, f64>| -> MarketReturnDistRow {
        let mut mv = Vec::new();
        let mut av = Vec::new();
        for (i, d) in dates.iter().enumerate() {
            if let Some(&r) = map.get(d)
                && r.is_finite()
            {
                av.push(r);
                if matched_vec[i] {
                    mv.push(r);
                }
            }
        }
        mv.sort_by(|a, b| a.total_cmp(b));
        let m_mean = (!mv.is_empty()).then(|| mv.iter().sum::<f64>() / (mv.len() as f64));
        let m_med = (!mv.is_empty()).then(|| mv[mv.len() / 2]);
        let m_win = (!mv.is_empty())
            .then(|| mv.iter().filter(|&&x| x > 0.0).count() as f64 * 100.0 / (mv.len() as f64));
        let m_p10 = (!mv.is_empty()).then(|| mv[((mv.len() - 1) as f64 * 0.10).round() as usize]);
        let m_p90 = (!mv.is_empty()).then(|| mv[((mv.len() - 1) as f64 * 0.90).round() as usize]);
        let a_mean = (!av.is_empty()).then(|| av.iter().sum::<f64>() / (av.len() as f64));
        let a_win = (!av.is_empty())
            .then(|| av.iter().filter(|&&x| x > 0.0).count() as f64 * 100.0 / (av.len() as f64));
        MarketReturnDistRow {
            horizon_label: h_label.to_string(),
            matched_mean: m_mean,
            matched_median: m_med,
            matched_win_rate: m_win,
            matched_p10: m_p10,
            matched_p90: m_p90,
            all_mean: a_mean,
            all_win_rate: a_win,
        }
    };
    let return_stats = vec![
        build_ret_dist("未来 5 日全市场等权收益", &lab5.date_pool_ret),
        build_ret_dist("未来 10 日全市场等权收益", &lab10.date_pool_ret),
        build_ret_dist("未来 15 日全市场等权收益", &lab15.date_pool_ret),
    ];

    let tl_start = req
        .start_date
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let tl_end = req
        .end_date
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let mut timeline = Vec::new();
    for i in 0..n_days {
        let d = &dates[i];
        if let Some(s) = tl_start
            && d.as_str() < s
        {
            continue;
        }
        if let Some(e) = tl_end
            && d.as_str() > e
        {
            continue;
        }
        let (bo, bh, bl, bc) = bench_ohlc
            .get(d)
            .map(|&(o, h, l, c)| (Some(o), Some(h), Some(l), Some(c)))
            .unwrap_or((None, None, None, None));
        timeline.push(MarketTimelinePoint {
            trade_date: d.clone(),
            value: expr_series[i],
            matched: matched_vec[i],
            fwd_ret: lab10.date_pool_ret.get(d).copied(),
            bench_open: bo,
            bench_high: bh,
            bench_low: bl,
            bench_close: bc,
            all_eq_nav: all_eq_nav_vec[i],
            small_nav: small_nav_vec[i],
            large_nav: large_nav_vec[i],
        });
    }
    // If no date range specified and > 750 days, default to recent 500 days unless explicitly requested
    if tl_start.is_none() && tl_end.is_none() && timeline.len() > 500 {
        timeline = timeline.split_off(timeline.len() - 500);
    }

    let make_date_row = |i: usize| -> MarketDateSampleRow {
        let d = &dates[i];
        let m = panel.market_by_date.get(d);
        let s10 = m.and_then(|x| x.get("MKT_SMALL_RET10").copied());
        let l10 = m.and_then(|x| x.get("MKT_LARGE_RET10").copied());
        MarketDateSampleRow {
            trade_date: d.clone(),
            expr_val: expr_series[i],
            matched: matched_vec[i],
            ret10: m.and_then(|x| x.get("MKT_ALL_RET10").copied()),
            up_share10: m.and_then(|x| x.get("MKT_WIN_UP_SHARE10").copied()),
            small_minus_large10: match (s10, l10) {
                (Some(s), Some(l)) => Some(s - l),
                _ => None,
            },
            dd20: m.and_then(|x| x.get("MKT_ALL_DD20").copied()),
            amt_rel10: m.and_then(|x| x.get("MKT_AMT_REL10").copied()),
            fwd5_ret: lab5.date_pool_ret.get(d).copied(),
            fwd10_ret: lab10.date_pool_ret.get(d).copied(),
            fwd15_ret: lab15.date_pool_ret.get(d).copied(),
            fwd10_surge: lab10.date_pool_surge.get(d).copied(),
        }
    };

    let mut valid_idx: Vec<usize> = (0..n_days).filter(|&i| expr_series[i].is_some()).collect();
    valid_idx.sort_by(|&a, &b| expr_series[b].unwrap().total_cmp(&expr_series[a].unwrap()));
    let top_dates: Vec<MarketDateSampleRow> = valid_idx
        .iter()
        .take(20)
        .map(|&i| make_date_row(i))
        .collect();
    let bottom_dates: Vec<MarketDateSampleRow> = valid_idx
        .iter()
        .rev()
        .take(20)
        .map(|&i| make_date_row(i))
        .collect();
    let recent_matched_dates: Vec<MarketDateSampleRow> = matched_idxs
        .iter()
        .rev()
        .take(30)
        .map(|&i| make_date_row(i))
        .collect();

    Ok(MarketExprStudyResult {
        elapsed_ms: started.elapsed().as_millis() as u64,
        summary,
        market_profile,
        return_stats,
        bins,
        condition_summary,
        timeline,
        top_dates,
        bottom_dates,
        recent_matched_dates,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        overview::get_strategy_trigger_overview_page,
        research::types::{ResearchObjectiveConfig, ResearchViewConfig},
    };

    #[test]
    #[ignore]
    fn e2e_research_workflow_on_local_data() {
        let src = "/run/media/lmingyuanl/mingyuan-1Tsg/lianghua/lianghua-data/source";
        if !std::path::Path::new(src).exists() {
            println!("skipping: local data dir not found");
            return;
        }

        // 1. Init meta
        let meta = get_research_init_meta(src).expect("get_research_init_meta");
        println!(
            "[1] init_meta: rules={}, chip_strategies={}, mkt_inds={}, dates={:?}..{:?}",
            meta.rules.len(),
            meta.chip_strategies.len(),
            meta.market_indicators.len(),
            meta.stock_date_min,
            meta.stock_date_max
        );
        assert!(!meta.rules.is_empty(), "rules should not be empty");
        assert!(
            !meta.chip_strategies.is_empty(),
            "chip_strategies should not be empty"
        );
        assert!(
            !meta.market_indicators.is_empty(),
            "market_indicators should not be empty"
        );

        let first_rule = meta
            .rules
            .iter()
            .find(|r| r.enabled)
            .unwrap_or(&meta.rules[0]);

        // 2. Opportunity stored mode (fast 128 stocks)
        let opp_stored = run_opportunity_research(OpportunityResearchRequest {
            source_path: src.to_string(),
            sample_tier: "fast".to_string(),
            eval_mode: "stored".to_string(),
            rule_id: Some(first_rule.id.clone()),
            rule_name: Some(first_rule.name.clone()),
            when_expr: first_rule.when.clone(),
            fields: first_rule.fields.clone(),
            first_only: false,
            pre_rule_id: None,
            pre_window_days: 10,
            hold_ratio: None,
            baseline_keys: None,
            objective: ResearchObjectiveConfig::default(),
            periods: Vec::new(),
            view: ResearchViewConfig::default(),
        })
        .expect("opp stored");
        println!(
            "[2] opp_stored ({}): elapsed={}ms, pool={}, hits={}, mean={:?}, surge={:?}, q={}/{}, samples={}",
            first_rule.name,
            opp_stored.elapsed_ms,
            opp_stored.stock_pool_size,
            opp_stored.total_hits,
            opp_stored.overall_mean_ret,
            opp_stored.overall_surge_pp,
            opp_stored.quarter_pos,
            opp_stored.quarter_total,
            opp_stored.samples.len()
        );

        // 3. Opportunity draft mode with baseline_keys diff
        let opp_draft = run_opportunity_research(OpportunityResearchRequest {
            source_path: src.to_string(),
            sample_tier: "fast".to_string(),
            eval_mode: "draft".to_string(),
            rule_id: Some(first_rule.id.clone()),
            rule_name: Some(first_rule.name.clone()),
            when_expr: first_rule.when.clone(),
            fields: first_rule.fields.clone(),
            first_only: true,
            pre_rule_id: None,
            pre_window_days: 10,
            hold_ratio: None,
            baseline_keys: Some(opp_stored.hit_keys.clone()),
            objective: ResearchObjectiveConfig::default(),
            periods: Vec::new(),
            view: ResearchViewConfig::default(),
        })
        .expect("opp draft");
        println!(
            "[3] opp_draft (first_only): elapsed={}ms, hits={}, swap_in={}, swap_out={}, factor_scan={}",
            opp_draft.elapsed_ms,
            opp_draft.total_hits,
            opp_draft.swap_in_count,
            opp_draft.swap_out_count,
            opp_draft.factor_scan.len()
        );

        // 4. Chip research (stored 512 + live fast 64)
        let chip_stored = run_chip_research(ChipResearchRequest {
            source_path: src.to_string(),
            sample_tier: "stored".to_string(),
            strategies: Vec::new(),
            bucket_pct: 1.0,
            warmup_days: 180,
            focus_ts_code: None,
            objective: ResearchObjectiveConfig::default(),
            periods: Vec::new(),
            view: ResearchViewConfig::default(),
        })
        .expect("chip stored");
        println!(
            "[4a] chip_stored: elapsed={}ms, hits={}, q_med={:?}, zones={}",
            chip_stored.elapsed_ms,
            chip_stored.total_hits,
            chip_stored.q_med,
            chip_stored.chip_zones.len()
        );

        let chip_live = run_chip_research(ChipResearchRequest {
            source_path: src.to_string(),
            sample_tier: "fast".to_string(),
            strategies: meta.chip_strategies.clone(),
            bucket_pct: 1.0,
            warmup_days: 180,
            focus_ts_code: None,
            objective: ResearchObjectiveConfig::default(),
            periods: Vec::new(),
            view: ResearchViewConfig::default(),
        })
        .expect("chip live");
        println!(
            "[4b] chip_live (64 stocks): elapsed={}ms, hits={}, q_med={:?}, zones={}",
            chip_live.elapsed_ms,
            chip_live.total_hits,
            chip_live.q_med,
            chip_live.chip_zones.len()
        );

        // 5. Market research
        let mkt = run_market_research(MarketResearchRequest {
            source_path: src.to_string(),
            sample_tier: "fast".to_string(),
            market_expr: "MKT_ALL_RET20 > -2 AND MKT_ALL_DD20 < 12 AND MKT_D10 > 0.05".to_string(),
            plot_indicator: "MKT_ALL_RET20".to_string(),
            objective: ResearchObjectiveConfig::default(),
            periods: Vec::new(),
            view: ResearchViewConfig::default(),
        })
        .expect("market research");
        println!(
            "[5] market: elapsed={}ms, hits={}, timeline={}, linkage={}",
            mkt.elapsed_ms,
            mkt.total_hits,
            mkt.market_timeline.len(),
            mkt.market_linkage.len()
        );

        // 6. Cross-day matrix
        let cross = run_cross_day_matrix(CrossDayMatrixRequest {
            source_path: src.to_string(),
            window_days: 10,
            hold_ratio: Some(0.97),
            objective: ResearchObjectiveConfig::default(),
            periods: Vec::new(),
        })
        .expect("cross day matrix");
        println!(
            "[6] cross_day_matrix: chains={}, top={:?}",
            cross.len(),
            cross.first().map(|c| (
                &c.pre_rule_name,
                &c.target_rule_name,
                c.count,
                c.is_true_gain
            ))
        );

        // 7. Sample K-line
        if let Some(sample) = opp_stored.samples.first() {
            let kline = get_research_sample_kline(SampleKlineRequest {
                source_path: src.to_string(),
                ts_code: sample.ts_code.clone(),
                trigger_date: sample.trade_date.clone(),
                pre_bars: 50,
                post_bars: 15,
            })
            .expect("sample kline");
            println!(
                "[7] sample_kline ({} @ {}): bars={}, trig_idx={:?}, cyq_q={:?}, mkt_keys={}, recent={:?}",
                kline.ts_code,
                kline.trigger_date,
                kline.bars.len(),
                kline.trigger_index,
                kline.cyq_q,
                kline.market_snapshot.len(),
                kline.recent_rules
            );
            assert!(!kline.bars.is_empty());
        }

        // 8. Triggers overview with recent_rules
        let ov = get_strategy_trigger_overview_page(src, None, None, None, None, None)
            .expect("triggers overview");
        let with_recent = ov
            .rows
            .iter()
            .filter(|r| !r.recent_rules.is_empty())
            .count();
        println!(
            "[8] triggers_overview ({:?}): rows={}, with_recent_rules={}",
            ov.resolved_trade_date,
            ov.rows.len(),
            with_recent
        );
    }

    #[test]
    #[ignore]
    fn e2e_three_independent_from0_workflows() {
        let src = "/run/media/lmingyuanl/mingyuan-1Tsg/lianghua/lianghua-data/source";
        if !std::path::Path::new(src).exists() {
            return;
        }
        let meta = get_research_init_meta(src).expect("meta");

        // 1. From-0 Combo: brand new bare expression + overlap check
        let combo = run_opportunity_research(OpportunityResearchRequest {
            source_path: src.to_string(),
            sample_tier: "fast".to_string(),
            eval_mode: "draft".to_string(),
            rule_id: None,
            rule_name: Some("从0裸骨架测试".to_string()),
            when_expr: "MA(TOR, 5) <= REF(MA(TOR, 60), 5) * 0.70 AND C > MA(C, 20)".to_string(),
            fields: BTreeMap::new(),
            first_only: true,
            pre_rule_id: None,
            pre_window_days: 10,
            hold_ratio: None,
            baseline_keys: None,
            objective: ResearchObjectiveConfig::default(),
            periods: Vec::new(),
            view: ResearchViewConfig::default(),
        })
        .expect("from0 combo");
        println!(
            "[Combo From-0] elapsed={}ms, hits={}, avg_daily={:.2}, mean={:?}, overlaps={}, top_overlap={:?}",
            combo.elapsed_ms,
            combo.total_hits,
            combo.avg_daily_hits,
            combo.overall_mean_ret,
            combo.overlap_rows.len(),
            combo
                .overlap_rows
                .first()
                .map(|o| (&o.rule_name, o.window3_cover_pct))
        );
        assert!(combo.total_hits > 0);

        // 2. Independent Market From-0 Expression Study
        let mkt = run_market_expr_study(MarketExprStudyRequest {
            source_path: src.to_string(),
            expr: "MKT_ALL_RET10 - REF(MKT_ALL_RET10, 5)".to_string(),
            condition_expr: Some("MKT_ALL_DD20 < 12 AND MKT_D10 > 0.05".to_string()),
            benchmark_code: "000001.SH".to_string(),
            start_date: None,
            end_date: None,
            bins: 6,
            periods: Vec::new(),
        })
        .expect("from0 market expr");
        println!(
            "[Market From-0] elapsed={}ms, valid_days={}, matched={}, ac1={:?}, ac10={:?}, bins={}, timeline={}",
            mkt.elapsed_ms,
            mkt.summary.valid_days,
            mkt.summary.matched_days,
            mkt.summary.autocorr_1,
            mkt.summary.autocorr_10,
            mkt.bins.len(),
            mkt.timeline.len()
        );
        assert!(mkt.summary.valid_days > 100);
        assert_eq!(mkt.bins.len(), 6);

        // 3. Independent Chip From-0 Single-Stock Trace (with 1 brand-new custom rule + baseline overlay)
        let custom_rule = lianghua_data::data::cyq_chen::ChipChangeStrategy {
            name: "测试新建主力买".to_string(),
            holder: lianghua_data::data::cyq_chen::ChipHolder::Main,
            direction: lianghua_data::data::cyq_chen::ChipDirection::Buy,
            when: "C > REF(C, 1) * 1.03 AND V > REF(MA(V, 20), 1) * 1.3".to_string(),
            bias: 0.8,
            market_response: None,
        };
        let trace = run_chip_stock_trace(ChipStockTraceRequest {
            source_path: src.to_string(),
            ts_code: "000001.SZ".to_string(),
            start_date: Some("20240101".to_string()),
            end_date: None,
            bucket_pct: 1.0,
            warmup_days: 180,
            strategies: vec![custom_rule],
            baseline_strategies: Some(meta.chip_strategies),
        })
        .expect("from0 chip trace");
        println!(
            "[Chip From-0 Trace] elapsed={}ms, stock={} ({}), days={}, rule_hits={:?}",
            trace.elapsed_ms,
            trace.name,
            trace.ts_code,
            trace.rows.len(),
            trace.rule_hit_counts
        );
        assert!(!trace.rows.is_empty());
    }

    #[test]
    fn synthetic_sandbox_workflow_runs_init_opportunity_and_market_research() {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("system time")
            .as_nanos();
        let source_dir = std::env::temp_dir().join(format!(
            "lianghua_research_sandbox_{}_{nanos}",
            std::process::id()
        ));
        fs::create_dir_all(&source_dir).expect("create temp dir");
        let src = source_dir.to_str().expect("utf8 path");

        fs::write(
            crate::data::stock_list_path(src),
            "ts_code,symbol,name,area,industry,list_date,trade_date\n\
             000001.SZ,000001,平安银行,深圳,银行,19910403,20240115\n\
             600000.SH,600000,浦发银行,上海,银行,19991110,20240115\n",
        )
        .expect("write stock_list");

        let conn = duckdb::Connection::open(source_db_path(src)).expect("open stock_data.db");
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
            CREATE TABLE indicator_panel_values (
                ts_code VARCHAR,
                trade_date VARCHAR,
                name VARCHAR,
                value DOUBLE
            );
            "#,
        )
        .expect("create tables");

        for day in 1..=15_u32 {
            let td = format!("202401{day:02}");
            let close_a = 10.0 + day as f64 * 0.4;
            let close_b = 12.0 - day as f64 * 0.1;
            conn.execute(
                "INSERT INTO stock_data VALUES (?, 'qfq', ?, ?, ?, ?, ?, 1000, 10000, ?, 0.4, 3.0, 2.0)",
                params!["000001.SZ", &td, close_a - 0.1, close_a + 0.2, close_a - 0.2, close_a, close_a - 0.4],
            )
            .expect("insert stock A");
            conn.execute(
                "INSERT INTO stock_data VALUES (?, 'qfq', ?, ?, ?, ?, ?, 1000, 10000, ?, -0.1, -0.8, 1.5)",
                params!["600000.SH", &td, close_b + 0.1, close_b + 0.2, close_b - 0.2, close_b, close_b + 0.1],
            )
            .expect("insert stock B");
            conn.execute(
                "INSERT INTO indicator_panel_values VALUES ('', ?, 'MKT_RET', ?)",
                params![&td, if day % 2 == 0 { 1.5_f64 } else { -0.5_f64 }],
            )
            .expect("insert market indicator");
        }
        drop(conn);

        let meta = get_research_init_meta(src).expect("init meta");
        assert_eq!(meta.market_indicators, vec!["MKT_RET".to_string()]);
        assert_eq!(meta.stock_date_min.as_deref(), Some("20240101"));
        assert_eq!(meta.stock_date_max.as_deref(), Some("20240115"));

        let periods = vec![ResearchPeriod {
            id: "all".to_string(),
            name: "全部".to_string(),
            start_date: "20240101".to_string(),
            end_date: "20240115".to_string(),
        }];
        let objective = ResearchObjectiveConfig {
            horizon: 3,
            surge_window: 3,
            ..ResearchObjectiveConfig::default()
        };

        let opp = run_opportunity_research(OpportunityResearchRequest {
            source_path: src.to_string(),
            sample_tier: "fast".to_string(),
            eval_mode: "draft".to_string(),
            rule_id: None,
            rule_name: Some("上涨草稿".to_string()),
            when_expr: "C > REF(C, 1)".to_string(),
            fields: BTreeMap::new(),
            first_only: false,
            pre_rule_id: None,
            pre_window_days: 5,
            hold_ratio: None,
            baseline_keys: None,
            objective: objective.clone(),
            periods: periods.clone(),
            view: ResearchViewConfig::default(),
        })
        .expect("opportunity research");
        assert_eq!(opp.stock_pool_size, 2);
        assert!(opp.total_hits > 0);
        assert!(opp.samples.iter().all(|s| s.ts_code == "000001.SZ"));

        let mkt = run_market_research(MarketResearchRequest {
            source_path: src.to_string(),
            sample_tier: "fast".to_string(),
            market_expr: "MKT_RET > 0".to_string(),
            plot_indicator: "MKT_RET".to_string(),
            objective,
            periods,
            view: ResearchViewConfig::default(),
        })
        .expect("market research");
        assert_eq!(mkt.market_timeline.len(), 15);
        assert_eq!(mkt.market_timeline.iter().filter(|p| p.matched).count(), 7);
        assert_eq!(mkt.total_hits, 14);

        fs::remove_dir_all(source_dir).ok();
    }
}
