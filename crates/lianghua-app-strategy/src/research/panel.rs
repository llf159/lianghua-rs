use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, Mutex, OnceLock},
};

use duckdb::params;
use lianghua_app_shared::{build_name_map, build_total_mv_map};

use crate::{
    data::{cyq_chen_db_path, open_db_readonly, source_db_path},
    research::types::ResearchObjectiveConfig,
    utils::utils::board_category,
};

#[derive(Debug, Clone)]
pub struct StockSeriesPanel {
    pub ts_code: String,
    pub name: String,
    pub board: String,
    pub is_wide_board: bool,
    pub total_mv_yi: Option<f64>,
    pub trade_dates: Vec<String>,
    pub date_to_idx: HashMap<String, usize>,
    pub close: Vec<f64>,
    pub low: Vec<f64>,
    pub pct_chg: Vec<Option<f64>>,
    pub cyq_q: Vec<Option<f64>>,
    pub cyq_g: Vec<Option<f64>>,
    pub cyq_u: Vec<Option<f64>>,
}

#[derive(Debug, Clone)]
pub struct ResearchPanel {
    pub source_path: String,
    pub sample_tier: String,
    pub stocks: Vec<StockSeriesPanel>,
    pub ts_to_idx: HashMap<String, usize>,
    /// trade_date -> indicator_name -> value (from indicator_panel_values where ts_code='')
    pub market_by_date: BTreeMap<String, HashMap<String, f64>>,
    pub market_indicator_names: Vec<String>,
    pub all_trade_dates: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct ObjectiveLabels {
    /// Per-stock, per-day adjusted forward return (already benchmark-adjusted if requested)
    pub fwd_ret: Vec<Vec<Option<f64>>>,
    /// Per-stock, per-day raw forward return (for big-loss rate)
    pub raw_ret: Vec<Vec<Option<f64>>>,
    /// Per-stock, per-day surge excess (100.0 - pool_mean or 0.0 - pool_mean, or raw 0/100)
    pub surge_excess: Vec<Vec<Option<f64>>>,
    /// Per-stock, per-day raw surge bool
    pub surge_hit: Vec<Vec<Option<bool>>>,
    /// Per-date pool average raw forward return (for market distribution)
    pub date_pool_ret: HashMap<String, f64>,
    /// Per-date pool average surge rate (%)
    pub date_pool_surge: HashMap<String, f64>,
}

static PANEL_CACHE: OnceLock<Mutex<HashMap<(String, String), Arc<ResearchPanel>>>> =
    OnceLock::new();

pub fn get_or_load_panel(
    source_path: &str,
    sample_tier: &str,
) -> Result<Arc<ResearchPanel>, String> {
    let key = (source_path.to_string(), sample_tier.to_string());
    let cache = PANEL_CACHE.get_or_init(|| Mutex::new(HashMap::new()));
    if let Ok(guard) = cache.lock()
        && let Some(existing) = guard.get(&key)
    {
        return Ok(Arc::clone(existing));
    }

    let loaded = Arc::new(build_panel(source_path, sample_tier)?);
    if let Ok(mut guard) = cache.lock() {
        // Keep cache bounded (at most 4 panels)
        if guard.len() >= 4 {
            guard.clear();
        }
        guard.insert(key, Arc::clone(&loaded));
    }
    Ok(loaded)
}

fn select_stratified_stocks(all_codes: &[String], target: usize) -> Vec<String> {
    if target == 0 || all_codes.len() <= target {
        return all_codes.to_vec();
    }
    let mut sorted = all_codes.to_vec();
    sorted.sort();
    let step = sorted.len() as f64 / target as f64;
    let mut out = Vec::with_capacity(target);
    for i in 0..target {
        let idx = ((i as f64) * step).floor() as usize;
        if let Some(code) = sorted.get(idx.min(sorted.len() - 1)) {
            out.push(code.clone());
        }
    }
    out.sort();
    out.dedup();
    out
}

fn build_panel(source_path: &str, sample_tier: &str) -> Result<ResearchPanel, String> {
    let db_path = source_db_path(source_path);
    let db_str = db_path
        .to_str()
        .ok_or_else(|| "stock_data.db 路径无效".to_string())?;
    let conn = open_db_readonly(db_str).map_err(|e| format!("打开 stock_data.db 失败: {e}"))?;

    // 1. List available stock codes in qfq
    let mut code_stmt = conn
        .prepare("SELECT DISTINCT ts_code FROM stock_data WHERE adj_type = 'qfq' ORDER BY ts_code")
        .map_err(|e| format!("查询股票列表失败: {e}"))?;
    let mut code_rows = code_stmt
        .query([])
        .map_err(|e| format!("读取股票列表失败: {e}"))?;
    let mut all_codes = Vec::new();
    while let Some(r) = code_rows.next().map_err(|e| e.to_string())? {
        if let Ok(c) = r.get::<_, String>(0) {
            all_codes.push(c);
        }
    }

    let target_n = match sample_tier {
        "chip_fast" => 64,
        "fast" => 128,
        "std" => 512,
        _ => 0, // full
    };
    let selected_codes = select_stratified_stocks(&all_codes, target_n);

    let name_map = build_name_map(source_path).unwrap_or_default();
    let total_mv_map = build_total_mv_map(source_path).unwrap_or_default();

    // 2. Load OHLC close/low for selected stocks
    let mut stock_map: HashMap<String, (Vec<String>, Vec<f64>, Vec<f64>)> =
        HashMap::with_capacity(selected_codes.len());
    for chunk in selected_codes.chunks(250) {
        let placeholders = vec!["?"; chunk.len()].join(",");
        let sql = format!(
            "SELECT ts_code, trade_date, close, low
             FROM stock_data
             WHERE adj_type = 'qfq' AND ts_code IN ({placeholders}) AND close IS NOT NULL
             ORDER BY ts_code, trade_date"
        );
        let mut stmt = conn
            .prepare(&sql)
            .map_err(|e| format!("预编译行情面板查询失败: {e}"))?;
        let param_refs: Vec<&dyn duckdb::ToSql> =
            chunk.iter().map(|s| s as &dyn duckdb::ToSql).collect();
        let mut rows = stmt
            .query(param_refs.as_slice())
            .map_err(|e| format!("查询行情面板失败: {e}"))?;
        while let Some(r) = rows.next().map_err(|e| e.to_string())? {
            let ts: String = r.get(0).map_err(|e| e.to_string())?;
            let td: String = r.get(1).map_err(|e| e.to_string())?;
            let close: f64 = r.get(2).map_err(|e| e.to_string())?;
            let low: f64 = r.get::<_, Option<f64>>(3).ok().flatten().unwrap_or(close);
            let entry = stock_map
                .entry(ts)
                .or_insert_with(|| (Vec::new(), Vec::new(), Vec::new()));
            entry.0.push(td);
            entry.1.push(close);
            entry.2.push(low);
        }
    }

    let mut stocks = Vec::with_capacity(selected_codes.len());
    let mut ts_to_idx = HashMap::with_capacity(selected_codes.len());
    for ts in &selected_codes {
        let Some((dates, closes, lows)) = stock_map.remove(ts) else {
            continue;
        };
        if dates.is_empty() {
            continue;
        }
        let n = dates.len();
        let mut date_to_idx = HashMap::with_capacity(n);
        let mut pct_chg = Vec::with_capacity(n);
        for i in 0..n {
            date_to_idx.insert(dates[i].clone(), i);
            if i > 0 && closes[i - 1] > 0.0 {
                pct_chg.push(Some((closes[i] / closes[i - 1] - 1.0) * 100.0));
            } else {
                pct_chg.push(None);
            }
        }
        let name = name_map.get(ts).cloned().unwrap_or_default();
        let board = board_category(ts, Some(name.as_str())).to_string();
        let is_wide_board =
            board.contains("创业") || board.contains("科创") || board.contains("北");
        let total_mv_yi = total_mv_map.get(ts).copied();
        let idx = stocks.len();
        ts_to_idx.insert(ts.clone(), idx);
        stocks.push(StockSeriesPanel {
            ts_code: ts.clone(),
            name,
            board,
            is_wide_board,
            total_mv_yi,
            trade_dates: dates,
            date_to_idx,
            close: closes,
            low: lows,
            pct_chg,
            cyq_q: vec![None; n],
            cyq_g: vec![None; n],
            cyq_u: vec![None; n],
        });
    }

    // 3. Load CYQ_Q / CYQ_G / CYQ_U from cyq_chen.db (if present)
    let cyq_path = cyq_chen_db_path(source_path);
    if cyq_path.exists()
        && let Some(cyq_str) = cyq_path.to_str()
        && let Ok(cyq_conn) = open_db_readonly(cyq_str)
    {
        for chunk in selected_codes.chunks(250) {
            let placeholders = vec!["?"; chunk.len()].join(",");
            let sql = format!(
                "SELECT ts_code, trade_date, main_known_total, main_cost_gap, upper_cost_burden
                 FROM cyq_chen_snapshot
                 WHERE ts_code IN ({placeholders})"
            );
            if let Ok(mut stmt) = cyq_conn.prepare(&sql) {
                let param_refs: Vec<&dyn duckdb::ToSql> =
                    chunk.iter().map(|s| s as &dyn duckdb::ToSql).collect();
                if let Ok(mut rows) = stmt.query(param_refs.as_slice()) {
                    while let Ok(Some(r)) = rows.next() {
                        if let (Ok(ts), Ok(td)) = (r.get::<_, String>(0), r.get::<_, String>(1))
                            && let Some(&s_idx) = ts_to_idx.get(&ts)
                            && let Some(&d_idx) = stocks[s_idx].date_to_idx.get(&td)
                        {
                            stocks[s_idx].cyq_q[d_idx] = r.get::<_, Option<f64>>(2).ok().flatten();
                            stocks[s_idx].cyq_g[d_idx] = r.get::<_, Option<f64>>(3).ok().flatten();
                            stocks[s_idx].cyq_u[d_idx] = r.get::<_, Option<f64>>(4).ok().flatten();
                        }
                    }
                }
            }
        }
    }

    // 4. Load market indicators from indicator_panel_values (ts_code = '')
    let mut market_by_date: BTreeMap<String, HashMap<String, f64>> = BTreeMap::new();
    let mut ind_names_set = std::collections::BTreeSet::new();
    if let Ok(mut stmt) = conn.prepare(
        "SELECT trade_date, name, value
         FROM indicator_panel_values
         WHERE ts_code = '' AND value IS NOT NULL",
    ) && let Ok(mut rows) = stmt.query([])
    {
        while let Ok(Some(r)) = rows.next() {
            if let (Ok(td), Ok(name), Ok(val)) = (
                r.get::<_, String>(0),
                r.get::<_, String>(1),
                r.get::<_, f64>(2),
            ) && val.is_finite()
            {
                ind_names_set.insert(name.clone());
                market_by_date.entry(td).or_default().insert(name, val);
            }
        }
    }
    let all_trade_dates = market_by_date.keys().cloned().collect::<Vec<_>>();
    let market_indicator_names = ind_names_set.into_iter().collect::<Vec<_>>();

    Ok(ResearchPanel {
        source_path: source_path.to_string(),
        sample_tier: sample_tier.to_string(),
        stocks,
        ts_to_idx,
        market_by_date,
        market_indicator_names,
        all_trade_dates,
    })
}

/// Compute forward returns, surge15 hits, and benchmark-adjusted excess labels dynamically
/// for any user-specified `ResearchObjectiveConfig`.
pub fn compute_objective_labels(
    panel: &ResearchPanel,
    obj: &ResearchObjectiveConfig,
) -> ObjectiveLabels {
    let h = obj.horizon.max(1);
    let sw = obj.surge_window.max(3);
    let surge_thr = obj.surge_pct / 100.0;

    let n_stocks = panel.stocks.len();
    let mut raw_ret: Vec<Vec<Option<f64>>> = Vec::with_capacity(n_stocks);
    let mut surge_hit: Vec<Vec<Option<bool>>> = Vec::with_capacity(n_stocks);

    // Date-level pool accumulators: date -> (sum_ret, cnt_ret, sum_surge, cnt_surge)
    let mut pool_acc: HashMap<&str, (f64, usize, f64, usize)> = HashMap::new();
    // Board-level accumulators for "board_mv" benchmark: (date, is_wide) -> (sum_ret, cnt_ret, sum_surge, cnt_surge)
    let mut board_acc: HashMap<(&str, bool), (f64, usize, f64, usize)> = HashMap::new();

    for stock in &panel.stocks {
        let len = stock.close.len();
        let mut s_ret = vec![None; len];
        let mut s_surge = vec![None; len];

        for i in 0..len {
            let c0 = stock.close[i];
            if c0 <= 0.0 {
                continue;
            }
            let d = stock.trade_dates[i].as_str();
            if i + h < len {
                let r = (stock.close[i + h] / c0 - 1.0) * 100.0;
                if r.is_finite() {
                    s_ret[i] = Some(r);
                    let e = pool_acc.entry(d).or_insert((0.0, 0, 0.0, 0));
                    e.0 += r;
                    e.1 += 1;
                    let be = board_acc
                        .entry((d, stock.is_wide_board))
                        .or_insert((0.0, 0, 0.0, 0));
                    be.0 += r;
                    be.1 += 1;
                }
            }

            // 4-close 3-leg surge check within sw days after signal
            if i + 3 < len {
                let max_k = (i + sw).min(len - 1);
                let mut hit = false;
                if max_k >= i + 3 {
                    for k in (i + 3)..=max_k {
                        let c1 = stock.close[k - 3];
                        let c2 = stock.close[k - 2];
                        let c3 = stock.close[k - 1];
                        let c4 = stock.close[k];
                        if c1 > 0.0 && c2 > 0.0 && c3 > 0.0 && (c4 / c1 - 1.0) >= surge_thr {
                            if !obj.continuous_push || !stock.is_wide_board {
                                hit = true;
                                break;
                            }
                            let r1 = c2 / c1 - 1.0;
                            let r2 = c3 / c2 - 1.0;
                            let r3 = c4 / c3 - 1.0;
                            let pos_cnt = (r1 > 0.0) as u8 + (r2 > 0.0) as u8 + (r3 > 0.0) as u8;
                            let pos_sum = r1.max(0.0) + r2.max(0.0) + r3.max(0.0);
                            let max_leg = r1.max(r2).max(r3).max(0.0);
                            if pos_cnt >= 2 && pos_sum > 0.0 && max_leg <= 0.60 * pos_sum {
                                hit = true;
                                break;
                            }
                        }
                    }
                }
                s_surge[i] = Some(hit);
                let val = if hit { 100.0 } else { 0.0 };
                let e = pool_acc.entry(d).or_insert((0.0, 0, 0.0, 0));
                e.2 += val;
                e.3 += 1;
                let be = board_acc
                    .entry((d, stock.is_wide_board))
                    .or_insert((0.0, 0, 0.0, 0));
                be.2 += val;
                be.3 += 1;
            }
        }
        raw_ret.push(s_ret);
        surge_hit.push(s_surge);
    }

    let mut date_pool_ret = HashMap::with_capacity(pool_acc.len());
    let mut date_pool_surge = HashMap::with_capacity(pool_acc.len());
    for (d, (sr, cr, ss, cs)) in &pool_acc {
        if *cr > 0 {
            date_pool_ret.insert((*d).to_string(), sr / (*cr as f64));
        }
        if *cs > 0 {
            date_pool_surge.insert((*d).to_string(), ss / (*cs as f64));
        }
    }

    let mut fwd_ret = Vec::with_capacity(n_stocks);
    let mut surge_excess = Vec::with_capacity(n_stocks);

    for (s_idx, stock) in panel.stocks.iter().enumerate() {
        let len = stock.close.len();
        let mut adj_r = vec![None; len];
        let mut adj_s = vec![None; len];
        for i in 0..len {
            let d = stock.trade_dates[i].as_str();
            if let Some(r) = raw_ret[s_idx][i] {
                let bench = match obj.benchmark.as_str() {
                    "abs" => 0.0,
                    "board_mv" => board_acc
                        .get(&(d, stock.is_wide_board))
                        .filter(|x| x.1 > 0)
                        .map(|x| x.0 / (x.1 as f64))
                        .unwrap_or(0.0),
                    _ => date_pool_ret.get(d).copied().unwrap_or(0.0),
                };
                adj_r[i] = Some(r - bench);
            }
            if let Some(hit) = surge_hit[s_idx][i] {
                let val = if hit { 100.0 } else { 0.0 };
                let bench = match obj.benchmark.as_str() {
                    "abs" => 0.0,
                    "board_mv" => board_acc
                        .get(&(d, stock.is_wide_board))
                        .filter(|x| x.3 > 0)
                        .map(|x| x.2 / (x.3 as f64))
                        .unwrap_or(0.0),
                    _ => date_pool_surge.get(d).copied().unwrap_or(0.0),
                };
                adj_s[i] = Some(val - bench);
            }
        }
        fwd_ret.push(adj_r);
        surge_excess.push(adj_s);
    }

    ObjectiveLabels {
        fwd_ret,
        raw_ret,
        surge_excess,
        surge_hit,
        date_pool_ret,
        date_pool_surge,
    }
}

pub fn load_stock_date_bounds(source_path: &str) -> (Option<String>, Option<String>) {
    let db_path = source_db_path(source_path);
    let Some(db_str) = db_path.to_str() else {
        return (None, None);
    };
    let Ok(conn) = open_db_readonly(db_str) else {
        return (None, None);
    };
    conn.query_row(
        "SELECT MIN(trade_date), MAX(trade_date) FROM stock_data WHERE adj_type = ?",
        params!["qfq"],
        |r| {
            Ok((
                r.get::<_, Option<String>>(0)?,
                r.get::<_, Option<String>>(1)?,
            ))
        },
    )
    .unwrap_or((None, None))
}
