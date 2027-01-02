use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock, RwLock};
use std::time::UNIX_EPOCH;

use duckdb::params;

use super::{
    RowData, concept_performance_db_path, load_ths_concepts_list, load_trade_date_list,
    multi_concepts_path, open_db_readonly, source_db_path, stock_list_path,
};
use crate::expr::parser::Stmts;

pub const DEFAULT_CONCEPT_SOURCE: &str = "cls";

pub const SECTOR_RUNTIME_FIELDS: [&str; 22] = [
    // 行业零前视基础字段
    "SEC_IND_RK5",
    "SEC_IND_RK20",
    "SEC_IND_RK60",
    "SEC_REL_IND20",
    "SEC_REL_IND60",
    "SEC_IND_MF5_RK",
    "SEC_IND_MF10_RK",
    "SEC_REL_IND_MF5",
    // 概念全均值基础字段（防多概念 MAX 膨胀）
    "SEC_CON_MEAN_RK5",
    "SEC_CON_MEAN_RK20",
    "SEC_CON_MEAN_RK60",
    "SEC_CON_MEAN_MF5_RK",
    "SEC_CON_MEAN_MF10_RK",
    // 概念主/核心龙头辅助字段（兼容保留）
    "SEC_CON_RK20",
    "SEC_CORE_CON_RK20",
    "SEC_IS_CORE_CON",
    "SEC_REL_CON20",
    "SEC_CON_MF5_RK",
    "SEC_REL_CON_MF5",
    // 提纯三元共振组合字段（0..100，导出即用）
    "SEC_IND_RESON",
    "SEC_CON_RESON",
    "SEC_RESON_MIX",
];

pub fn sector_runtime_key_names() -> Vec<&'static str> {
    SECTOR_RUNTIME_FIELDS.to_vec()
}

pub fn collect_used_sector_runtime_keys(programs: &[&Stmts]) -> HashSet<String> {
    let mut out = HashSet::new();
    for runtime_key in SECTOR_RUNTIME_FIELDS {
        if programs
            .iter()
            .any(|program| crate::data::expr_program_uses_runtime_key(program, runtime_key))
        {
            out.insert(runtime_key.to_string());
        }
    }
    out
}

pub fn sector_keys_need_close(used_keys: &HashSet<String>) -> bool {
    used_keys.contains("SEC_REL_IND20")
        || used_keys.contains("SEC_REL_IND60")
        || used_keys.contains("SEC_REL_CON20")
}

pub fn sector_keys_need_stock_mf5(used_keys: &HashSet<String>) -> bool {
    used_keys.contains("SEC_REL_IND_MF5") || used_keys.contains("SEC_REL_CON_MF5")
}

pub fn concept_source_config_path(source_dir: &str) -> PathBuf {
    Path::new(source_dir).join("concept_source.toml")
}

pub fn normalize_concept_source(raw: &str) -> Result<&'static str, String> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "cls" => Ok("cls"),
        "ths" => Ok("ths"),
        "eastmoney" | "em" => Ok("eastmoney"),
        other => Err(format!(
            "不支持的概念数据源: {other}（可选 cls / ths / eastmoney）"
        )),
    }
}

pub fn load_active_concept_source(source_dir: &str) -> String {
    let path = concept_source_config_path(source_dir);
    let Ok(text) = fs::read_to_string(&path) else {
        return DEFAULT_CONCEPT_SOURCE.to_string();
    };
    for line in text.lines() {
        let trimmed = line.trim();
        if let Some(rest) = trimmed.strip_prefix("active_source") {
            if let Some((_, val)) = rest.split_once('=') {
                let cleaned = val.trim().trim_matches('"').trim_matches('\'');
                if let Ok(norm) = normalize_concept_source(cleaned) {
                    return norm.to_string();
                }
            }
        }
    }
    DEFAULT_CONCEPT_SOURCE.to_string()
}

pub fn save_active_concept_source(source_dir: &str, source: &str) -> Result<String, String> {
    let norm = normalize_concept_source(source)?;
    let path = concept_source_config_path(source_dir);
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).map_err(|e| format!("创建概念源配置目录失败: {e}"))?;
    }
    let tmp = path.with_extension("toml.tmp");
    let content = format!(
        "# 默认概念数据源配置（可选: cls / ths / eastmoney）\nactive_source = \"{norm}\"\n"
    );
    fs::write(&tmp, content).map_err(|e| format!("写入概念源配置失败: {e}"))?;
    fs::rename(&tmp, &path).map_err(|e| format!("保存概念源配置失败: {e}"))?;
    Ok(norm.to_string())
}

pub fn is_pseudo_concept(name: &str) -> bool {
    const EXCLUDED_TOKENS: [&str; 22] = [
        "预增",
        "预亏",
        "季报",
        "年报",
        "中报",
        "业绩",
        "昨日",
        "连板",
        "首板",
        "新股",
        "次新",
        "ST",
        "退市",
        "融资融券",
        "深股通",
        "沪股通",
        "标普",
        "富时",
        "MSCI",
        "百元股",
        "低价股",
        "破净",
    ];
    let trimmed = name.trim();
    if trimmed.is_empty() {
        return true;
    }
    EXCLUDED_TOKENS.iter().any(|tok| trimmed.contains(tok))
}

fn split_concepts(raw: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    for part in raw.split([',', '，', ';', '；']) {
        let item = part.trim();
        if !item.is_empty() && seen.insert(item.to_string()) {
            out.push(item.to_string());
        }
    }
    out
}

/// Loads `(all_concepts_by_stock, core_concepts_by_stock)` for the requested source
/// from `stock_concepts_multi.csv` (falling back to `stock_concepts.csv` when needed).
pub fn load_multi_concept_maps(
    source_dir: &str,
    source: &str,
) -> (HashMap<String, Vec<String>>, HashMap<String, Vec<String>>) {
    let norm = normalize_concept_source(source).unwrap_or(DEFAULT_CONCEPT_SOURCE);
    let mut all_map: HashMap<String, Vec<String>> = HashMap::new();
    let mut core_map: HashMap<String, Vec<String>> = HashMap::new();

    let multi_path = multi_concepts_path(source_dir);
    if multi_path.is_file() {
        if let Ok(mut reader) = csv::ReaderBuilder::new()
            .has_headers(true)
            .from_path(&multi_path)
        {
            for rec in reader.records().flatten() {
                let row_src = rec.get(0).map(str::trim).unwrap_or("");
                if !row_src.eq_ignore_ascii_case(norm) {
                    continue;
                }
                let Some(ts_code) = rec.get(1).map(str::trim).filter(|s| !s.is_empty()) else {
                    continue;
                };
                let all_list = split_concepts(rec.get(3).unwrap_or(""));
                if !all_list.is_empty() {
                    all_map.insert(ts_code.to_string(), all_list);
                }
                let core_list = split_concepts(rec.get(4).unwrap_or(""));
                if !core_list.is_empty() {
                    core_map.insert(ts_code.to_string(), core_list);
                }
            }
        }
    }

    if all_map.is_empty() {
        if let Ok(rows) = load_ths_concepts_list(source_dir) {
            for cols in rows {
                let Some(ts_code) = cols.first().map(|s| s.trim()).filter(|s| !s.is_empty()) else {
                    continue;
                };
                let all_list = split_concepts(cols.get(2).map(String::as_str).unwrap_or(""));
                if !all_list.is_empty() {
                    all_map.insert(ts_code.to_string(), all_list);
                }
                let core_list = split_concepts(cols.get(3).map(String::as_str).unwrap_or(""));
                if !core_list.is_empty() {
                    core_map.insert(ts_code.to_string(), core_list);
                }
            }
        }
    }

    (all_map, core_map)
}

/// Loads `core_concept` map strictly from `stock_concepts_multi.csv` for the requested source
/// (no fallback to legacy `stock_concepts.csv`).
pub fn load_multi_core_concept_map(source_dir: &str, source: &str) -> HashMap<String, String> {
    let norm = normalize_concept_source(source).unwrap_or(DEFAULT_CONCEPT_SOURCE);
    let mut out = HashMap::new();
    let multi_path = multi_concepts_path(source_dir);
    if !multi_path.is_file() {
        return out;
    }
    if let Ok(mut reader) = csv::ReaderBuilder::new()
        .has_headers(true)
        .from_path(&multi_path)
    {
        for rec in reader.records().flatten() {
            let row_src = rec.get(0).map(str::trim).unwrap_or("");
            if !row_src.eq_ignore_ascii_case(norm) {
                continue;
            }
            let Some(ts_code) = rec.get(1).map(str::trim).filter(|s| !s.is_empty()) else {
                continue;
            };
            let core = rec.get(4).map(str::trim).unwrap_or("");
            if !core.is_empty() {
                out.insert(ts_code.to_string(), core.to_string());
            }
        }
    }
    out
}

/// trade_date -> sector_name -> (val, rk_0_100)
type SectorRankTable = HashMap<String, HashMap<String, (f64, f64)>>;

#[inline]
fn table_get(table: &SectorRankTable, name: &str, dt: &str) -> Option<(f64, f64)> {
    table.get(dt).and_then(|by_name| by_name.get(name)).copied()
}

#[derive(Default)]
struct SectorCache {
    stock_industry: HashMap<String, String>,
    stock_concepts: HashMap<String, Vec<String>>,
    stock_core_concepts: HashMap<String, Vec<String>>,
    ind_5: SectorRankTable,
    ind_20: SectorRankTable,
    ind_60: SectorRankTable,
    con_5: SectorRankTable,
    con_20: SectorRankTable,
    con_60: SectorRankTable,
    ind_mf5: SectorRankTable,
    ind_mf10: SectorRankTable,
    con_mf5: SectorRankTable,
    con_mf10: SectorRankTable,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct CacheKey {
    source_dir: String,
    active_source: String,
    perf_sig: (u64, u64),
    multi_sig: (u64, u64),
    stock_list_sig: (u64, u64),
    /// `None` 表示全历史；`Some(yyyymmdd)` 表示只加载该日期及之后的数据（已含预热缓冲）
    min_trade_date: Option<String>,
}

fn required_sector_warmup_trading_days(used_keys: &HashSet<String>) -> usize {
    let mut need = 0usize;
    for key in used_keys {
        let days = match key.as_str() {
            "SEC_IND_RK60" | "SEC_CON_MEAN_RK60" | "SEC_REL_IND60" | "SEC_IND_RESON"
            | "SEC_CON_RESON" | "SEC_RESON_MIX" => 60,
            "SEC_IND_RK20" | "SEC_CON_MEAN_RK20" | "SEC_REL_IND20" | "SEC_CON_RK20"
            | "SEC_CORE_CON_RK20" | "SEC_REL_CON20" | "SEC_CON_MF5_RK" | "SEC_REL_CON_MF5" => 20,
            "SEC_IND_MF10_RK" | "SEC_CON_MEAN_MF10_RK" => 10,
            "SEC_IND_RK5" | "SEC_CON_MEAN_RK5" | "SEC_IND_MF5_RK" | "SEC_CON_MEAN_MF5_RK"
            | "SEC_REL_IND_MF5" => 5,
            _ => 0,
        };
        if days > need {
            need = days;
        }
    }
    need
}

fn resolve_warmup_min_trade_date(
    source_dir: &str,
    start_date: &str,
    warmup_trading_days: usize,
) -> Option<String> {
    let digits: String = start_date.chars().filter(|c| c.is_ascii_digit()).collect();
    if digits.len() < 8 {
        return None;
    }
    let normalized = &digits[0..8];
    if warmup_trading_days == 0 {
        return Some(normalized.to_string());
    }
    // 优先按 trade_calendar.csv 精确倒推所需交易日数
    if let Ok(mut trade_dates) = load_trade_date_list(source_dir) {
        trade_dates.sort();
        if !trade_dates.is_empty() {
            let pos = match trade_dates.binary_search_by(|d| d.as_str().cmp(normalized)) {
                Ok(idx) => idx,
                Err(idx) => idx.saturating_sub(1),
            };
            let target_idx = pos.saturating_sub(warmup_trading_days);
            return Some(trade_dates[target_idx].clone());
        }
    }
    // 兜底：无交易日历时按所需交易日数动态折算自然日（约 2 倍 + 15 天节假日缓冲）
    let y: i32 = normalized[0..4].parse().ok()?;
    let m: i32 = normalized[4..6].parse().ok()?;
    let d: i32 = normalized[6..8].parse().ok()?;
    let approx_months = ((warmup_trading_days as i32 * 2 + 15) + 29) / 30;
    let total_months = y * 12 + (m - 1) - approx_months;
    let ny = total_months.div_euclid(12);
    let nm = total_months.rem_euclid(12) + 1;
    let nd = d.min(28);
    Some(format!("{ny:04}{nm:02}{nd:02}"))
}

fn file_sig(path: &Path) -> (u64, u64) {
    let Ok(meta) = fs::metadata(path) else {
        return (0, 0);
    };
    let mtime = meta
        .modified()
        .ok()
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map(|d| d.as_secs())
        .unwrap_or(0);
    (mtime, meta.len())
}

fn global_sector_cache() -> &'static RwLock<HashMap<CacheKey, Arc<SectorCache>>> {
    static CACHE: OnceLock<RwLock<HashMap<CacheKey, Arc<SectorCache>>>> = OnceLock::new();
    CACHE.get_or_init(|| RwLock::new(HashMap::new()))
}

fn sector_cache_build_lock() -> &'static Mutex<()> {
    static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| Mutex::new(()))
}

fn lookup_compatible_cache(
    guard: &HashMap<CacheKey, Arc<SectorCache>>,
    key: &CacheKey,
) -> Option<Arc<SectorCache>> {
    if let Some(hit) = guard.get(key) {
        return Some(Arc::clone(hit));
    }
    // 若已有覆盖范围更宽（如全历史 None 或更早起始日）的同签名缓存，直接复用
    for (k, v) in guard {
        if k.source_dir == key.source_dir
            && k.active_source == key.active_source
            && k.perf_sig == key.perf_sig
            && k.multi_sig == key.multi_sig
            && k.stock_list_sig == key.stock_list_sig
        {
            match (&k.min_trade_date, &key.min_trade_date) {
                (None, _) => return Some(Arc::clone(v)),
                (Some(cached_min), Some(req_min)) if cached_min <= req_min => {
                    return Some(Arc::clone(v));
                }
                _ => {}
            }
        }
    }
    None
}

fn get_or_build_sector_cache(
    source_dir: &str,
    min_trade_date: Option<&str>,
) -> Arc<SectorCache> {
    let active_source = load_active_concept_source(source_dir);
    let key = CacheKey {
        source_dir: source_dir.to_string(),
        active_source: active_source.clone(),
        perf_sig: file_sig(&concept_performance_db_path(source_dir)),
        multi_sig: file_sig(&multi_concepts_path(source_dir)),
        stock_list_sig: file_sig(&stock_list_path(source_dir)),
        min_trade_date: min_trade_date.map(str::to_string),
    };

    if let Ok(guard) = global_sector_cache().read() {
        if let Some(hit) = lookup_compatible_cache(&guard, &key) {
            return hit;
        }
    }

    // 单飞锁：防止实时监控轮询并发触发多次 209 万行重算雪崩
    let _build_guard = sector_cache_build_lock().lock();

    if let Ok(guard) = global_sector_cache().read() {
        if let Some(hit) = lookup_compatible_cache(&guard, &key) {
            return hit;
        }
    }

    let built = Arc::new(build_full_sector_cache(
        source_dir,
        &active_source,
        key.min_trade_date.as_deref(),
    ));
    if let Ok(mut guard) = global_sector_cache().write() {
        // 清理同一 source_dir 的旧签名或被当前更宽范围覆盖的缓存
        guard.retain(|k, _| {
            if k.source_dir != key.source_dir {
                return true;
            }
            if k.active_source != key.active_source
                || k.perf_sig != key.perf_sig
                || k.multi_sig != key.multi_sig
                || k.stock_list_sig != key.stock_list_sig
            {
                return false;
            }
            match (&key.min_trade_date, &k.min_trade_date) {
                (None, _) => false,
                (Some(new_min), Some(old_min)) if new_min <= old_min => false,
                _ => true,
            }
        });
        guard.insert(key, Arc::clone(&built));
    }
    built
}

fn load_stock_industry_map(source_dir: &str) -> HashMap<String, String> {
    let path = stock_list_path(source_dir);
    let Ok(mut reader) = csv::ReaderBuilder::new().has_headers(true).from_path(&path) else {
        return HashMap::new();
    };
    let Ok(headers) = reader.headers().cloned() else {
        return HashMap::new();
    };
    let ts_idx = headers
        .iter()
        .position(|h| h.trim().eq_ignore_ascii_case("ts_code"))
        .unwrap_or(0);
    let Some(ind_idx) = headers
        .iter()
        .position(|h| h.trim().eq_ignore_ascii_case("industry"))
    else {
        return HashMap::new();
    };

    let mut out = HashMap::new();
    for rec in reader.records().flatten() {
        let Some(code) = rec.get(ts_idx).map(str::trim).filter(|v| !v.is_empty()) else {
            continue;
        };
        let Some(ind) = rec.get(ind_idx).map(str::trim).filter(|v| !v.is_empty()) else {
            continue;
        };
        out.insert(code.to_string(), ind.to_string());
    }
    out
}

fn compute_rolling_compounded_returns(
    by_name: &HashMap<String, Vec<(String, f64)>>,
    window: usize,
) -> HashMap<String, Vec<(String, f64)>> {
    let mut by_date: HashMap<String, Vec<(String, f64)>> = HashMap::new();
    if window == 0 {
        return by_date;
    }

    for (name, series) in by_name {
        if series.len() < window {
            continue;
        }
        let mut prefix_log = Vec::with_capacity(series.len() + 1);
        prefix_log.push(0.0_f64);
        let mut bad_prefix = Vec::with_capacity(series.len() + 1);
        bad_prefix.push(0usize);

        for &(_, pct) in series {
            let factor = 1.0 + pct / 100.0;
            if factor.is_finite() && factor > 0.0 {
                prefix_log.push(prefix_log.last().copied().unwrap_or(0.0) + factor.ln());
                bad_prefix.push(bad_prefix.last().copied().unwrap_or(0));
            } else {
                prefix_log.push(prefix_log.last().copied().unwrap_or(0.0));
                bad_prefix.push(bad_prefix.last().copied().unwrap_or(0) + 1);
            }
        }

        for i in (window - 1)..series.len() {
            let start = i + 1 - window;
            if bad_prefix[i + 1] != bad_prefix[start] {
                continue;
            }
            let ret_pct = ((prefix_log[i + 1] - prefix_log[start]).exp() - 1.0) * 100.0;
            if ret_pct.is_finite() {
                by_date
                    .entry(series[i].0.clone())
                    .or_default()
                    .push((name.clone(), ret_pct));
            }
        }
    }
    by_date
}

fn assign_percentile_ranks(by_date: HashMap<String, Vec<(String, f64)>>) -> SectorRankTable {
    let mut out: SectorRankTable = HashMap::with_capacity(by_date.len());
    for (trade_date, mut items) in by_date {
        let n = items.len();
        if n == 0 {
            continue;
        }
        items.sort_by(|a, b| a.1.total_cmp(&b.1));
        let mut day_map = HashMap::with_capacity(n);
        if n == 1 {
            let (name, val) = items.into_iter().next().unwrap();
            day_map.insert(name, (val, 50.0));
            out.insert(trade_date, day_map);
            continue;
        }
        let denom = (n - 1) as f64;
        let mut idx = 0usize;
        while idx < n {
            let mut end = idx + 1;
            while end < n && (items[end].1 - items[idx].1).abs() < 1e-12 {
                end += 1;
            }
            let avg_rank = ((idx + end - 1) as f64) * 0.5;
            let pct_rank = (avg_rank / denom) * 100.0;
            for item in &items[idx..end] {
                day_map.insert(item.0.clone(), (item.1, pct_rank));
            }
            idx = end;
        }
        out.insert(trade_date, day_map);
    }
    out
}

fn compute_rolling_mf_ratios(
    daily_totals: &HashMap<String, Vec<(String, f64, f64)>>,
    window: usize,
) -> SectorRankTable {
    let mut by_date: HashMap<String, Vec<(String, f64)>> = HashMap::new();
    let min_periods = if window >= 10 {
        5
    } else if window >= 5 {
        3
    } else {
        1
    };
    for (name, series) in daily_totals {
        let n = series.len();
        if n == 0 {
            continue;
        }
        let mut pref_net = vec![0.0_f64; n + 1];
        let mut pref_amt = vec![0.0_f64; n + 1];
        for i in 0..n {
            pref_net[i + 1] = pref_net[i] + series[i].1;
            pref_amt[i + 1] = pref_amt[i] + series[i].2;
        }
        for i in 0..n {
            let start = (i + 1).saturating_sub(window);
            if i + 1 - start < min_periods {
                continue;
            }
            let sum_amt = pref_amt[i + 1] - pref_amt[start];
            if sum_amt > 1.0 {
                let ratio = (pref_net[i + 1] - pref_net[start]) / sum_amt * 100.0;
                if ratio.is_finite() {
                    by_date
                        .entry(series[i].0.clone())
                        .or_default()
                        .push((name.clone(), ratio));
                }
            }
        }
    }
    assign_percentile_ranks(by_date)
}

fn fallback_load_mf_from_stock_db(
    source_dir: &str,
    stock_industry: &HashMap<String, String>,
    stock_concepts: &HashMap<String, Vec<String>>,
    min_trade_date: Option<&str>,
) -> (
    HashMap<String, Vec<(String, f64, f64)>>,
    HashMap<String, Vec<(String, f64, f64)>>,
) {
    let mut ind_acc: HashMap<(String, String), (f64, f64)> = HashMap::new();
    let mut con_acc: HashMap<(String, String), (f64, f64)> = HashMap::new();

    let sdb_path = source_db_path(source_dir);
    if sdb_path.is_file() {
        if let Ok(conn) = open_db_readonly(&sdb_path) {
            let date_filter = if min_trade_date.is_some() {
                " AND trade_date >= ?"
            } else {
                ""
            };
            let sql = format!(
                "SELECT ts_code, trade_date,
                        CAST(amount AS DOUBLE) / 10.0 AS amt_wan,
                        (CAST(b_lg_a AS DOUBLE) - CAST(s_lg_a AS DOUBLE)
                         + CAST(b_elg_a AS DOUBLE) - CAST(s_elg_a AS DOUBLE)) AS main_net_wan
                 FROM stock_data
                 WHERE adj_type = 'qfq'{date_filter}
                   AND b_lg_a IS NOT NULL AND s_lg_a IS NOT NULL
                   AND b_elg_a IS NOT NULL AND s_elg_a IS NOT NULL
                   AND amount > 0"
            );
            if let Ok(mut stmt) = conn.prepare(&sql) {
                let mut rows_opt = if let Some(min_dt) = min_trade_date {
                    stmt.query(params![min_dt]).ok()
                } else {
                    stmt.query(params![]).ok()
                };
                if let Some(ref mut rows) = rows_opt {
                    while let Ok(Some(row)) = rows.next() {
                        let Ok(code) = row.get::<_, String>(0) else {
                            continue;
                        };
                        let Ok(dt) = row.get::<_, String>(1) else {
                            continue;
                        };
                        let Ok(amt_wan) = row.get::<_, f64>(2) else {
                            continue;
                        };
                        let Ok(net_wan) = row.get::<_, f64>(3) else {
                            continue;
                        };
                        if !(amt_wan.is_finite() && net_wan.is_finite() && amt_wan > 0.0) {
                            continue;
                        }
                        if let Some(ind) = stock_industry.get(&code) {
                            let entry = ind_acc
                                .entry((ind.clone(), dt.clone()))
                                .or_insert((0.0, 0.0));
                            entry.0 += net_wan;
                            entry.1 += amt_wan;
                        }
                        if let Some(cons) = stock_concepts.get(&code) {
                            for con_name in cons {
                                let entry = con_acc
                                    .entry((con_name.clone(), dt.clone()))
                                    .or_insert((0.0, 0.0));
                                entry.0 += net_wan;
                                entry.1 += amt_wan;
                            }
                        }
                    }
                }
            }
        }
    }

    let mut by_ind: HashMap<String, Vec<(String, f64, f64)>> = HashMap::new();
    for ((ind, dt), (net, amt)) in ind_acc {
        by_ind.entry(ind).or_default().push((dt, net, amt));
    }
    for v in by_ind.values_mut() {
        v.sort_by(|a, b| a.0.cmp(&b.0));
    }

    let mut by_con: HashMap<String, Vec<(String, f64, f64)>> = HashMap::new();
    for ((con_name, dt), (net, amt)) in con_acc {
        by_con.entry(con_name).or_default().push((dt, net, amt));
    }
    for v in by_con.values_mut() {
        v.sort_by(|a, b| a.0.cmp(&b.0));
    }

    (by_ind, by_con)
}

fn build_full_sector_cache(
    source_dir: &str,
    active_source: &str,
    min_trade_date: Option<&str>,
) -> SectorCache {
    let mut cache = SectorCache::default();
    cache.stock_industry = load_stock_industry_map(source_dir);

    let (all_map, core_map) = load_multi_concept_maps(source_dir, active_source);
    cache.stock_concepts = all_map
        .into_iter()
        .map(|(k, v)| {
            let filtered = v.into_iter().filter(|c| !is_pseudo_concept(c)).collect();
            (k, filtered)
        })
        .collect();
    cache.stock_core_concepts = core_map
        .into_iter()
        .map(|(k, v)| {
            let filtered = v.into_iter().filter(|c| !is_pseudo_concept(c)).collect();
            (k, filtered)
        })
        .collect();

    let mut ind_series: HashMap<String, Vec<(String, f64)>> = HashMap::new();
    let mut con_series: HashMap<String, Vec<(String, f64)>> = HashMap::new();
    let mut ind_mf_daily: HashMap<String, Vec<(String, f64, f64)>> = HashMap::new();
    let mut con_mf_daily: HashMap<String, Vec<(String, f64, f64)>> = HashMap::new();
    let mut has_persisted_l2 = false;

    let db_path = concept_performance_db_path(source_dir);
    if db_path.is_file() {
        if let Ok(conn) = open_db_readonly(&db_path) {
            let has_l2_cols: bool = conn
                .query_row(
                    "SELECT COUNT(*) >= 2
                     FROM information_schema.columns
                     WHERE table_name = 'concept_performance'
                       AND column_name IN ('main_net_wan', 'amt_wan')",
                    [],
                    |row| row.get(0),
                )
                .unwrap_or(false);

            let date_filter = if min_trade_date.is_some() {
                " AND trade_date >= ?"
            } else {
                ""
            };
            let sql = if has_l2_cols {
                format!(
                    "SELECT performance_type, concept, trade_date, performance_pct, main_net_wan, amt_wan
                     FROM concept_performance
                     WHERE performance_pct IS NOT NULL{date_filter}
                     ORDER BY performance_type, concept, trade_date"
                )
            } else {
                format!(
                    "SELECT performance_type, concept, trade_date, performance_pct, NULL::DOUBLE, NULL::DOUBLE
                     FROM concept_performance
                     WHERE performance_pct IS NOT NULL{date_filter}
                     ORDER BY performance_type, concept, trade_date"
                )
            };

            if let Ok(mut stmt) = conn.prepare(&sql) {
                let mut rows_opt = if let Some(min_dt) = min_trade_date {
                    stmt.query(params![min_dt]).ok()
                } else {
                    stmt.query(params![]).ok()
                };
                if let Some(ref mut rows) = rows_opt {
                    while let Ok(Some(row)) = rows.next() {
                        let Ok(ptype) = row.get::<_, String>(0) else {
                            continue;
                        };
                        let Ok(name) = row.get::<_, String>(1) else {
                            continue;
                        };
                        let Ok(dt) = row.get::<_, String>(2) else {
                            continue;
                        };
                        let Ok(pct) = row.get::<_, f64>(3) else {
                            continue;
                        };
                        let net_opt = row.get::<_, Option<f64>>(4).ok().flatten();
                        let amt_opt = row.get::<_, Option<f64>>(5).ok().flatten();
                        if !pct.is_finite() {
                            continue;
                        }
                        if ptype == "industry" {
                            ind_series
                                .entry(name.clone())
                                .or_default()
                                .push((dt.clone(), pct));
                            if let (Some(net), Some(amt)) = (net_opt, amt_opt) {
                                if net.is_finite() && amt.is_finite() && amt > 0.0 {
                                    has_persisted_l2 = true;
                                    ind_mf_daily.entry(name).or_default().push((dt, net, amt));
                                }
                            }
                        } else if ptype == "concept" && !is_pseudo_concept(&name) {
                            con_series
                                .entry(name.clone())
                                .or_default()
                                .push((dt.clone(), pct));
                            if let (Some(net), Some(amt)) = (net_opt, amt_opt) {
                                if net.is_finite() && amt.is_finite() && amt > 0.0 {
                                    has_persisted_l2 = true;
                                    con_mf_daily.entry(name).or_default().push((dt, net, amt));
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    cache.ind_5 = assign_percentile_ranks(compute_rolling_compounded_returns(&ind_series, 5));
    cache.ind_20 = assign_percentile_ranks(compute_rolling_compounded_returns(&ind_series, 20));
    cache.ind_60 = assign_percentile_ranks(compute_rolling_compounded_returns(&ind_series, 60));

    cache.con_5 = assign_percentile_ranks(compute_rolling_compounded_returns(&con_series, 5));
    cache.con_20 = assign_percentile_ranks(compute_rolling_compounded_returns(&con_series, 20));
    cache.con_60 = assign_percentile_ranks(compute_rolling_compounded_returns(&con_series, 60));

    if !has_persisted_l2 {
        let (fb_ind, fb_con) = fallback_load_mf_from_stock_db(
            source_dir,
            &cache.stock_industry,
            &cache.stock_concepts,
            min_trade_date,
        );
        ind_mf_daily = fb_ind;
        con_mf_daily = fb_con;
    }

    cache.ind_mf5 = compute_rolling_mf_ratios(&ind_mf_daily, 5);
    cache.ind_mf10 = compute_rolling_mf_ratios(&ind_mf_daily, 10);
    cache.con_mf5 = compute_rolling_mf_ratios(&con_mf_daily, 5);
    cache.con_mf10 = compute_rolling_mf_ratios(&con_mf_daily, 10);

    cache
}

#[inline]
fn clip01(v: f64) -> f64 {
    v.clamp(0.0, 1.0)
}

/// 提纯版纯板块/概念三元共振组合分（0..100）：
///   30% 避60日过热 + 25% 5日刚点火加速度(rk5 - rk20) + 45% 5/10日L2净流入均值
#[inline]
fn calc_purified_resonance(
    rk5: Option<f64>,
    rk20: Option<f64>,
    rk60: Option<f64>,
    mf5_rk: Option<f64>,
    mf10_rk: Option<f64>,
) -> Option<f64> {
    if rk20.is_none() && mf5_rk.is_none() && mf10_rk.is_none() {
        return None;
    }
    let s_no_ov60 = clip01((85.0 - rk60.unwrap_or(50.0)) / 70.0);
    let accel = match (rk5, rk20) {
        (Some(r5), Some(r20)) => r5 - r20,
        _ => 0.0,
    };
    let s_accel = clip01((accel + 30.0) / 60.0);
    let s_mf5 = clip01((mf5_rk.unwrap_or(50.0) - 15.0) / 70.0);
    let s_mf10 = clip01((mf10_rk.unwrap_or(50.0) - 15.0) / 70.0);
    let s_imf = 0.5 * s_mf5 + 0.5 * s_mf10;
    Some((0.30 * s_no_ov60 + 0.25 * s_accel + 0.45 * s_imf) * 100.0)
}

pub struct SectorFieldInjector {
    used_keys: HashSet<String>,
    cache: Option<Arc<SectorCache>>,
}

impl SectorFieldInjector {
    pub fn new(source_dir: &str, used_keys: &HashSet<String>) -> Self {
        Self::new_for_date_range(source_dir, used_keys, None)
    }

    /// 按 `used_keys` 所需最大滚动窗口与 `trade_calendar.csv` 精确倒推预热起始日，避免多读无关历史。
    pub fn new_for_date_range(
        source_dir: &str,
        used_keys: &HashSet<String>,
        start_date: Option<&str>,
    ) -> Self {
        let filtered = used_keys
            .iter()
            .filter(|k| SECTOR_RUNTIME_FIELDS.contains(&k.as_str()))
            .cloned()
            .collect::<HashSet<_>>();
        let cache = if filtered.is_empty() {
            None
        } else {
            let warmup_days = required_sector_warmup_trading_days(&filtered);
            let min_dt =
                start_date.and_then(|dt| resolve_warmup_min_trade_date(source_dir, dt, warmup_days));
            Some(get_or_build_sector_cache(source_dir, min_dt.as_deref()))
        };
        Self {
            used_keys: filtered,
            cache,
        }
    }

    pub fn try_clone(&self) -> Result<Self, String> {
        Ok(Self {
            used_keys: self.used_keys.clone(),
            cache: self.cache.clone(),
        })
    }

    fn best_concept_name_and_entry<'a>(
        concepts: Option<&'a Vec<String>>,
        dt: &str,
        con_20: &SectorRankTable,
    ) -> Option<(&'a String, f64, f64)> {
        let list = concepts?;
        let day_map = con_20.get(dt)?;
        let mut best: Option<(&'a String, f64, f64)> = None;
        for name in list {
            if let Some(&(ret20, rk20)) = day_map.get(name.as_str()) {
                match best {
                    Some((_, _, cur_rk)) if rk20 <= cur_rk => {}
                    _ => best = Some((name, ret20, rk20)),
                }
            }
        }
        best
    }

    fn best_concept_entry(
        concepts: Option<&Vec<String>>,
        dt: &str,
        con_20: &SectorRankTable,
    ) -> Option<(f64, f64)> {
        Self::best_concept_name_and_entry(concepts, dt, con_20).map(|(_, r, rk)| (r, rk))
    }

    fn mean_concept_rank(
        concepts: Option<&Vec<String>>,
        dt: &str,
        table: &SectorRankTable,
    ) -> Option<f64> {
        let list = concepts?;
        let day_map = table.get(dt)?;
        let mut sum = 0.0_f64;
        let mut cnt = 0usize;
        for name in list {
            if let Some(&(_, rk)) = day_map.get(name.as_str()) {
                sum += rk;
                cnt += 1;
            }
        }
        if cnt > 0 {
            Some(sum / cnt as f64)
        } else {
            None
        }
    }

    fn compute_stock_mf5_series(row_data: &RowData) -> Vec<Option<f64>> {
        let n = row_data.trade_dates.len();
        let mut out = vec![None; n];
        let (Some(amt), Some(blg), Some(slg), Some(belg), Some(selg)) = (
            row_data.cols.get("AMOUNT"),
            row_data.cols.get("B_LG_A"),
            row_data.cols.get("S_LG_A"),
            row_data.cols.get("B_ELG_A"),
            row_data.cols.get("S_ELG_A"),
        ) else {
            return out;
        };
        let mut pref_net = vec![0.0_f64; n + 1];
        let mut pref_amt = vec![0.0_f64; n + 1];
        let mut pref_valid = vec![0usize; n + 1];
        for i in 0..n {
            if let (Some(a), Some(b1), Some(s1), Some(b2), Some(s2)) =
                (amt[i], blg[i], slg[i], belg[i], selg[i])
            {
                let a_wan = a / 10.0;
                let net_wan = (b1 - s1) + (b2 - s2);
                if a_wan.is_finite() && net_wan.is_finite() && a_wan > 0.0 {
                    pref_net[i + 1] = pref_net[i] + net_wan;
                    pref_amt[i + 1] = pref_amt[i] + a_wan;
                    pref_valid[i + 1] = pref_valid[i] + 1;
                    continue;
                }
            }
            pref_net[i + 1] = pref_net[i];
            pref_amt[i + 1] = pref_amt[i];
            pref_valid[i + 1] = pref_valid[i];
        }
        for i in 0..n {
            let start = (i + 1).saturating_sub(5);
            if pref_valid[i + 1] - pref_valid[start] >= 3 {
                let sum_amt = pref_amt[i + 1] - pref_amt[start];
                if sum_amt > 1.0 {
                    out[i] = Some((pref_net[i + 1] - pref_net[start]) / sum_amt * 100.0);
                }
            }
        }
        out
    }

    pub fn inject(&self, row_data: &mut RowData, ts_code: &str) -> Result<(), String> {
        if self.used_keys.is_empty() {
            return Ok(());
        }
        let n = row_data.trade_dates.len();
        let Some(cache) = self.cache.as_deref() else {
            for key in &self.used_keys {
                row_data.cols.insert(key.clone(), vec![None; n]);
            }
            return Ok(());
        };

        let industry = cache.stock_industry.get(ts_code);
        let all_concepts = cache.stock_concepts.get(ts_code);
        let core_concepts = cache.stock_core_concepts.get(ts_code);

        let need_ind_reson =
            self.used_keys.contains("SEC_IND_RESON") || self.used_keys.contains("SEC_RESON_MIX");
        let need_con_reson =
            self.used_keys.contains("SEC_CON_RESON") || self.used_keys.contains("SEC_RESON_MIX");

        let mut inserted: Vec<(&'static str, Vec<Option<f64>>)> = Vec::new();
        {
            let closes = row_data.cols.get("C");

            // --- 行业基础序列 ---
            let ind_rk5 = if self.used_keys.contains("SEC_IND_RK5") || need_ind_reson {
                let mut s = vec![None; n];
                if let Some(ind) = industry {
                    for (i, dt) in row_data.trade_dates.iter().enumerate() {
                        if let Some((_, rk)) = table_get(&cache.ind_5, ind, dt) {
                            s[i] = Some(rk);
                        }
                    }
                }
                Some(s)
            } else {
                None
            };

            let ind_rk20 = if self.used_keys.contains("SEC_IND_RK20") || need_ind_reson {
                let mut s = vec![None; n];
                if let Some(ind) = industry {
                    for (i, dt) in row_data.trade_dates.iter().enumerate() {
                        if let Some((_, rk)) = table_get(&cache.ind_20, ind, dt) {
                            s[i] = Some(rk);
                        }
                    }
                }
                Some(s)
            } else {
                None
            };

            let ind_rk60 = if self.used_keys.contains("SEC_IND_RK60") || need_ind_reson {
                let mut s = vec![None; n];
                if let Some(ind) = industry {
                    for (i, dt) in row_data.trade_dates.iter().enumerate() {
                        if let Some((_, rk)) = table_get(&cache.ind_60, ind, dt) {
                            s[i] = Some(rk);
                        }
                    }
                }
                Some(s)
            } else {
                None
            };

            let ind_mf5_rk = if self.used_keys.contains("SEC_IND_MF5_RK") || need_ind_reson {
                let mut s = vec![None; n];
                if let Some(ind) = industry {
                    for (i, dt) in row_data.trade_dates.iter().enumerate() {
                        if let Some((_, rk)) = table_get(&cache.ind_mf5, ind, dt) {
                            s[i] = Some(rk);
                        }
                    }
                }
                Some(s)
            } else {
                None
            };

            let ind_mf10_rk = if self.used_keys.contains("SEC_IND_MF10_RK") || need_ind_reson {
                let mut s = vec![None; n];
                if let Some(ind) = industry {
                    for (i, dt) in row_data.trade_dates.iter().enumerate() {
                        if let Some((_, rk)) = table_get(&cache.ind_mf10, ind, dt) {
                            s[i] = Some(rk);
                        }
                    }
                }
                Some(s)
            } else {
                None
            };

            // --- 概念全均值序列 ---
            let con_m_rk5 = if self.used_keys.contains("SEC_CON_MEAN_RK5") || need_con_reson {
                let mut s = vec![None; n];
                for (i, dt) in row_data.trade_dates.iter().enumerate() {
                    s[i] = Self::mean_concept_rank(all_concepts, dt, &cache.con_5);
                }
                Some(s)
            } else {
                None
            };

            let con_m_rk20 = if self.used_keys.contains("SEC_CON_MEAN_RK20") || need_con_reson {
                let mut s = vec![None; n];
                for (i, dt) in row_data.trade_dates.iter().enumerate() {
                    s[i] = Self::mean_concept_rank(all_concepts, dt, &cache.con_20);
                }
                Some(s)
            } else {
                None
            };

            let con_m_rk60 = if self.used_keys.contains("SEC_CON_MEAN_RK60") || need_con_reson {
                let mut s = vec![None; n];
                for (i, dt) in row_data.trade_dates.iter().enumerate() {
                    s[i] = Self::mean_concept_rank(all_concepts, dt, &cache.con_60);
                }
                Some(s)
            } else {
                None
            };

            let con_m_mf5_rk = if self.used_keys.contains("SEC_CON_MEAN_MF5_RK") || need_con_reson {
                let mut s = vec![None; n];
                for (i, dt) in row_data.trade_dates.iter().enumerate() {
                    s[i] = Self::mean_concept_rank(all_concepts, dt, &cache.con_mf5);
                }
                Some(s)
            } else {
                None
            };

            let con_m_mf10_rk = if self.used_keys.contains("SEC_CON_MEAN_MF10_RK") || need_con_reson
            {
                let mut s = vec![None; n];
                for (i, dt) in row_data.trade_dates.iter().enumerate() {
                    s[i] = Self::mean_concept_rank(all_concepts, dt, &cache.con_mf10);
                }
                Some(s)
            } else {
                None
            };

            // --- 提纯组合分 ---
            let ind_reson = if need_ind_reson {
                let (r5, r20, r60, m5, m10) = (
                    ind_rk5.as_ref().unwrap(),
                    ind_rk20.as_ref().unwrap(),
                    ind_rk60.as_ref().unwrap(),
                    ind_mf5_rk.as_ref().unwrap(),
                    ind_mf10_rk.as_ref().unwrap(),
                );
                let mut s = vec![None; n];
                for i in 0..n {
                    s[i] = calc_purified_resonance(r5[i], r20[i], r60[i], m5[i], m10[i]);
                }
                Some(s)
            } else {
                None
            };

            let con_reson = if need_con_reson {
                let (r5, r20, r60, m5, m10) = (
                    con_m_rk5.as_ref().unwrap(),
                    con_m_rk20.as_ref().unwrap(),
                    con_m_rk60.as_ref().unwrap(),
                    con_m_mf5_rk.as_ref().unwrap(),
                    con_m_mf10_rk.as_ref().unwrap(),
                );
                let mut s = vec![None; n];
                for i in 0..n {
                    s[i] = calc_purified_resonance(r5[i], r20[i], r60[i], m5[i], m10[i]);
                }
                Some(s)
            } else {
                None
            };

            if self.used_keys.contains("SEC_RESON_MIX") {
                let ir = ind_reson.as_ref().unwrap();
                let cr = con_reson.as_ref().unwrap();
                let mut s = vec![None; n];
                for i in 0..n {
                    s[i] = match (ir[i], cr[i]) {
                        (Some(a), Some(b)) => Some(0.5 * a + 0.5 * b),
                        (Some(a), None) => Some(a),
                        (None, Some(b)) => Some(b),
                        (None, None) => None,
                    };
                }
                inserted.push(("SEC_RESON_MIX", s));
            }

            // 将需要输出的序列推入 inserted
            if self.used_keys.contains("SEC_IND_RK5") {
                inserted.push(("SEC_IND_RK5", ind_rk5.unwrap()));
            }
            if self.used_keys.contains("SEC_IND_RK20") {
                inserted.push(("SEC_IND_RK20", ind_rk20.unwrap()));
            }
            if self.used_keys.contains("SEC_IND_RK60") {
                inserted.push(("SEC_IND_RK60", ind_rk60.unwrap()));
            }
            if self.used_keys.contains("SEC_IND_MF5_RK") {
                inserted.push(("SEC_IND_MF5_RK", ind_mf5_rk.unwrap()));
            }
            if self.used_keys.contains("SEC_IND_MF10_RK") {
                inserted.push(("SEC_IND_MF10_RK", ind_mf10_rk.unwrap()));
            }
            if self.used_keys.contains("SEC_CON_MEAN_RK5") {
                inserted.push(("SEC_CON_MEAN_RK5", con_m_rk5.unwrap()));
            }
            if self.used_keys.contains("SEC_CON_MEAN_RK20") {
                inserted.push(("SEC_CON_MEAN_RK20", con_m_rk20.unwrap()));
            }
            if self.used_keys.contains("SEC_CON_MEAN_RK60") {
                inserted.push(("SEC_CON_MEAN_RK60", con_m_rk60.unwrap()));
            }
            if self.used_keys.contains("SEC_CON_MEAN_MF5_RK") {
                inserted.push(("SEC_CON_MEAN_MF5_RK", con_m_mf5_rk.unwrap()));
            }
            if self.used_keys.contains("SEC_CON_MEAN_MF10_RK") {
                inserted.push(("SEC_CON_MEAN_MF10_RK", con_m_mf10_rk.unwrap()));
            }
            if self.used_keys.contains("SEC_IND_RESON") {
                inserted.push(("SEC_IND_RESON", ind_reson.unwrap()));
            }
            if self.used_keys.contains("SEC_CON_RESON") {
                inserted.push(("SEC_CON_RESON", con_reson.unwrap()));
            }

            // --- 兼容保留字段 ---
            if self.used_keys.contains("SEC_REL_IND20") {
                let mut series = vec![None; n];
                if let (Some(ind), Some(c_vec)) = (industry, closes) {
                    for i in 20..n {
                        if let (Some(c_now), Some(c_prev)) = (c_vec[i], c_vec[i - 20]) {
                            if c_now.is_finite() && c_prev.is_finite() && c_prev > 0.0 {
                                let dt = &row_data.trade_dates[i];
                                if let Some((ind_ret, _)) = table_get(&cache.ind_20, ind, dt) {
                                    let stk_ret = (c_now / c_prev - 1.0) * 100.0;
                                    series[i] = Some(stk_ret - ind_ret);
                                }
                            }
                        }
                    }
                }
                inserted.push(("SEC_REL_IND20", series));
            }

            if self.used_keys.contains("SEC_REL_IND60") {
                let mut series = vec![None; n];
                if let (Some(ind), Some(c_vec)) = (industry, closes) {
                    for i in 60..n {
                        if let (Some(c_now), Some(c_prev)) = (c_vec[i], c_vec[i - 60]) {
                            if c_now.is_finite() && c_prev.is_finite() && c_prev > 0.0 {
                                let dt = &row_data.trade_dates[i];
                                if let Some((ind_ret, _)) = table_get(&cache.ind_60, ind, dt) {
                                    let stk_ret = (c_now / c_prev - 1.0) * 100.0;
                                    series[i] = Some(stk_ret - ind_ret);
                                }
                            }
                        }
                    }
                }
                inserted.push(("SEC_REL_IND60", series));
            }

            if self.used_keys.contains("SEC_CON_RK20") {
                let mut series = vec![None; n];
                for (i, dt) in row_data.trade_dates.iter().enumerate() {
                    if let Some((_, rk)) = Self::best_concept_entry(all_concepts, dt, &cache.con_20)
                    {
                        series[i] = Some(rk);
                    }
                }
                inserted.push(("SEC_CON_RK20", series));
            }

            if self.used_keys.contains("SEC_CORE_CON_RK20") {
                let mut series = vec![None; n];
                for (i, dt) in row_data.trade_dates.iter().enumerate() {
                    if let Some((_, rk)) =
                        Self::best_concept_entry(core_concepts, dt, &cache.con_20)
                    {
                        series[i] = Some(rk);
                    }
                }
                inserted.push(("SEC_CORE_CON_RK20", series));
            }

            if self.used_keys.contains("SEC_IS_CORE_CON") {
                let has_core = core_concepts.map(|v| !v.is_empty()).unwrap_or(false);
                let val = if has_core { 1.0 } else { 0.0 };
                inserted.push(("SEC_IS_CORE_CON", vec![Some(val); n]));
            }

            if self.used_keys.contains("SEC_REL_CON20") {
                let mut series = vec![None; n];
                if let Some(c_vec) = closes {
                    for i in 20..n {
                        if let (Some(c_now), Some(c_prev)) = (c_vec[i], c_vec[i - 20]) {
                            if c_now.is_finite() && c_prev.is_finite() && c_prev > 0.0 {
                                let dt = &row_data.trade_dates[i];
                                let con_entry =
                                    Self::best_concept_entry(core_concepts, dt, &cache.con_20)
                                        .or_else(|| {
                                            Self::best_concept_entry(
                                                all_concepts,
                                                dt,
                                                &cache.con_20,
                                            )
                                        });
                                if let Some((con_ret, _)) = con_entry {
                                    let stk_ret = (c_now / c_prev - 1.0) * 100.0;
                                    series[i] = Some(stk_ret - con_ret);
                                }
                            }
                        }
                    }
                }
                inserted.push(("SEC_REL_CON20", series));
            }

            let need_stk_mf5 = self.used_keys.contains("SEC_REL_IND_MF5")
                || self.used_keys.contains("SEC_REL_CON_MF5");
            let stk_mf5 = if need_stk_mf5 {
                Some(Self::compute_stock_mf5_series(row_data))
            } else {
                None
            };

            if self.used_keys.contains("SEC_REL_IND_MF5") {
                let mut series = vec![None; n];
                if let (Some(ind), Some(smf)) = (industry, stk_mf5.as_ref()) {
                    for (i, dt) in row_data.trade_dates.iter().enumerate() {
                        if let (Some(s_val), Some((ind_val, _))) =
                            (smf[i], table_get(&cache.ind_mf5, ind, dt))
                        {
                            series[i] = Some(s_val - ind_val);
                        }
                    }
                }
                inserted.push(("SEC_REL_IND_MF5", series));
            }

            if self.used_keys.contains("SEC_CON_MF5_RK") {
                let mut series = vec![None; n];
                for (i, dt) in row_data.trade_dates.iter().enumerate() {
                    let chosen = Self::best_concept_name_and_entry(core_concepts, dt, &cache.con_20)
                        .or_else(|| {
                            Self::best_concept_name_and_entry(all_concepts, dt, &cache.con_20)
                        });
                    if let Some((con_name, _, _)) = chosen {
                        if let Some((_, rk)) = table_get(&cache.con_mf5, con_name, dt) {
                            series[i] = Some(rk);
                        }
                    }
                }
                inserted.push(("SEC_CON_MF5_RK", series));
            }

            if self.used_keys.contains("SEC_REL_CON_MF5") {
                let mut series = vec![None; n];
                if let Some(smf) = stk_mf5.as_ref() {
                    for (i, dt) in row_data.trade_dates.iter().enumerate() {
                        let Some(s_val) = smf[i] else {
                            continue;
                        };
                        let chosen =
                            Self::best_concept_name_and_entry(core_concepts, dt, &cache.con_20)
                                .or_else(|| {
                                    Self::best_concept_name_and_entry(
                                        all_concepts,
                                        dt,
                                        &cache.con_20,
                                    )
                                });
                        if let Some((con_name, _, _)) = chosen {
                            if let Some((con_val, _)) = table_get(&cache.con_mf5, con_name, dt) {
                                series[i] = Some(s_val - con_val);
                            }
                        }
                    }
                }
                inserted.push(("SEC_REL_CON_MF5", series));
            }
        }

        for (key, series) in inserted {
            row_data.cols.insert(key.to_string(), series);
        }

        Ok(())
    }

    pub fn inject_batch(&self, stock_rows: &mut [(String, RowData)]) -> Result<(), String> {
        if self.used_keys.is_empty() || stock_rows.is_empty() {
            return Ok(());
        }
        for (ts_code, row_data) in stock_rows {
            self.inject(row_data, ts_code)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::data::concept_performance_data::init_concept_performance_db;

    #[test]
    fn injects_persisted_l2_and_purified_resonance_fields() {
        let dir = std::env::temp_dir().join(format!(
            "lianghua-sector-injector-v2-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let src = dir.to_str().unwrap();

        assert_eq!(load_active_concept_source(src), "cls");
        save_active_concept_source(src, "cls").unwrap();

        fs::write(
            dir.join("stock_list.csv"),
            "ts_code,name,industry\n000001.SZ,测试A,半导体\n000002.SZ,测试B,银行\n",
        )
        .unwrap();
        fs::write(
            dir.join("stock_concepts_multi.csv"),
            "source,ts_code,name,concept,core_concept\n\
             cls,000001.SZ,测试A,\"CPO,光通信\",CPO\n\
             cls,000002.SZ,测试B,\"低空经济,2025三季报预增\",\n\
             ths,000001.SZ,测试A,汽车拆解,汽车拆解\n",
        )
        .unwrap();

        // 直接写入带 L2 资金列的 concept_performance.db，无需 stock_data.db 即可毫秒级加载
        let db_path = concept_performance_db_path(src);
        init_concept_performance_db(&db_path).unwrap();
        let conn = duckdb::Connection::open(&db_path).unwrap();

        let mut dates = Vec::new();
        for d in 1..=25 {
            let dt = format!("202501{:02}", d);
            dates.push(dt.clone());
            conn.execute(
                "INSERT INTO concept_performance VALUES (?, 'industry', '半导体', 1.0, 100.0, 1000.0)",
                params![&dt],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO concept_performance VALUES (?, 'industry', '银行', 0.0, -100.0, 1000.0)",
                params![&dt],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO concept_performance VALUES (?, 'concept', 'CPO', 1.5, 100.0, 1000.0)",
                params![&dt],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO concept_performance VALUES (?, 'concept', '光通信', 1.0, 100.0, 1000.0)",
                params![&dt],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO concept_performance VALUES (?, 'concept', '低空经济', 0.5, -100.0, 1000.0)",
                params![&dt],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO concept_performance VALUES (?, 'concept', '2025三季报预增', 5.0, 500.0, 1000.0)",
                params![&dt],
            )
            .unwrap();
        }
        drop(conn);

        let keys: HashSet<String> = SECTOR_RUNTIME_FIELDS
            .iter()
            .map(|s| (*s).to_string())
            .collect();
        let injector = SectorFieldInjector::new(src, &keys);

        let mut closes = Vec::new();
        for i in 0..25 {
            closes.push(Some(10.0 * 1.02_f64.powi(i)));
        }
        let mut row_a = RowData {
            trade_dates: dates.clone(),
            cols: HashMap::from([
                ("C".to_string(), closes),
                ("AMOUNT".to_string(), vec![Some(10000.0); 25]),
                ("B_LG_A".to_string(), vec![Some(200.0); 25]),
                ("S_LG_A".to_string(), vec![Some(150.0); 25]),
                ("B_ELG_A".to_string(), vec![Some(100.0); 25]),
                ("S_ELG_A".to_string(), vec![Some(50.0); 25]),
            ]),
        };
        let mut row_b = RowData {
            trade_dates: dates,
            cols: HashMap::from([
                ("C".to_string(), vec![Some(10.0); 25]),
                ("AMOUNT".to_string(), vec![Some(10000.0); 25]),
                ("B_LG_A".to_string(), vec![Some(100.0); 25]),
                ("S_LG_A".to_string(), vec![Some(150.0); 25]),
                ("B_ELG_A".to_string(), vec![Some(50.0); 25]),
                ("S_ELG_A".to_string(), vec![Some(100.0); 25]),
            ]),
        };

        injector.inject(&mut row_a, "000001.SZ").unwrap();
        injector.inject(&mut row_b, "000002.SZ").unwrap();

        // 行业 5/20 日与 L2 5/10 日排名
        assert!((row_a.cols["SEC_IND_RK5"][20].unwrap() - 100.0).abs() < 1e-6);
        assert!((row_a.cols["SEC_IND_RK20"][20].unwrap() - 100.0).abs() < 1e-6);
        assert!((row_a.cols["SEC_IND_MF5_RK"][20].unwrap() - 100.0).abs() < 1e-6);
        assert!((row_a.cols["SEC_IND_MF10_RK"][20].unwrap() - 100.0).abs() < 1e-6);
        assert!((row_b.cols["SEC_IND_MF10_RK"][20].unwrap() - 0.0).abs() < 1e-6);

        // 概念全均值（CPO=100, 光通信=50 -> mean=75.0；MF5/10 均 tied=75.0）
        assert!((row_a.cols["SEC_CON_MEAN_RK20"][20].unwrap() - 75.0).abs() < 1e-6);
        assert!((row_a.cols["SEC_CON_MEAN_MF5_RK"][20].unwrap() - 75.0).abs() < 1e-6);
        assert!((row_a.cols["SEC_CON_MEAN_MF10_RK"][20].unwrap() - 75.0).abs() < 1e-6);

        // 提纯三元组合分（0..100，A 显著高于 B）
        let ind_a = row_a.cols["SEC_IND_RESON"][20].unwrap();
        let ind_b = row_b.cols["SEC_IND_RESON"][20].unwrap();
        let con_a = row_a.cols["SEC_CON_RESON"][20].unwrap();
        let mix_a = row_a.cols["SEC_RESON_MIX"][20].unwrap();
        assert!(ind_a > ind_b + 30.0);
        assert!((mix_a - 0.5 * (ind_a + con_a)).abs() < 1e-6);

        // 验证进程缓存命中同一份 Arc
        let injector2 = SectorFieldInjector::new(src, &keys);
        assert!(Arc::ptr_eq(
            injector.cache.as_ref().unwrap(),
            injector2.cache.as_ref().unwrap()
        ));

        let _ = fs::remove_dir_all(&dir);
    }
}
