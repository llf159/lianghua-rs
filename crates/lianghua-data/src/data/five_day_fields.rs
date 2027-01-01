use std::collections::{HashMap, HashSet};

use duckdb::{Connection, params, params_from_iter};
use lianghua_core::expr::{
    eval::{Runtime, Value},
    parser::{Parser, Stmts, lex_all},
};
use lianghua_provider::crawler::five_day_intraday::FiveDayIntradayData;

use super::{
    IndData, IndicatorScope, IndsData, RowData, five_day_intraday_db_path, open_db_readonly,
};

/// `scope = "five_day"` 分时指标在分钟序列求值上下文中的可用输入字段。
pub const FIVE_DAY_BAR_INPUT_FIELDS: [&str; 17] = [
    "P",
    "O",
    "H",
    "L",
    "V",
    "AMT",
    "AVG",
    "RET",
    "HHMM",
    "DAY_IDX",
    "IS_D0",
    "IS_DAY_END",
    "PRE_C",
    "DAY_O",
    "DAY_H",
    "DAY_L",
    "DAY_C",
];

/// 将 `FiveDayIntradayData`（多日分钟 bar）组装为统一一维分钟序列并按顺序求值 `scope = "five_day"` 指标。
pub fn eval_five_day_indicators(
    item: &FiveDayIntradayData,
    defs: &[IndData],
) -> Vec<(String, f64)> {
    let five_day_defs: Vec<&IndData> = defs
        .iter()
        .filter(|d| d.scope == IndicatorScope::FiveDay)
        .collect();
    if five_day_defs.is_empty() || item.days.is_empty() {
        return Vec::new();
    }

    let cap = item.days.len() * 241;
    let mut p_vec: Vec<Option<f64>> = Vec::with_capacity(cap);
    let mut o_vec: Vec<Option<f64>> = Vec::with_capacity(cap);
    let mut h_vec: Vec<Option<f64>> = Vec::with_capacity(cap);
    let mut l_vec: Vec<Option<f64>> = Vec::with_capacity(cap);
    let mut v_vec: Vec<Option<f64>> = Vec::with_capacity(cap);
    let mut amt_vec: Vec<Option<f64>> = Vec::with_capacity(cap);
    let mut avg_vec: Vec<Option<f64>> = Vec::with_capacity(cap);
    let mut ret_vec: Vec<Option<f64>> = Vec::with_capacity(cap);
    let mut hhmm_vec: Vec<Option<f64>> = Vec::with_capacity(cap);
    let mut day_idx_vec: Vec<Option<f64>> = Vec::with_capacity(cap);
    let mut is_d0_vec: Vec<Option<f64>> = Vec::with_capacity(cap);
    let mut is_day_end_vec: Vec<Option<f64>> = Vec::with_capacity(cap);
    let mut pre_c_vec: Vec<Option<f64>> = Vec::with_capacity(cap);
    let mut day_o_vec: Vec<Option<f64>> = Vec::with_capacity(cap);
    let mut day_h_vec: Vec<Option<f64>> = Vec::with_capacity(cap);
    let mut day_l_vec: Vec<Option<f64>> = Vec::with_capacity(cap);
    let mut day_c_vec: Vec<Option<f64>> = Vec::with_capacity(cap);

    let last_day_idx = item.days.len().saturating_sub(1);
    for (day_idx, day) in item.days.iter().enumerate() {
        let valid_bars: Vec<_> = day
            .bars
            .iter()
            .filter(|b| b.price.is_finite() && b.price > 0.0)
            .collect();
        if valid_bars.is_empty() {
            continue;
        }
        let day_o = valid_bars.first().map(|b| {
            b.open
                .filter(|v| v.is_finite() && *v > 0.0)
                .unwrap_or(b.price)
        });
        let day_c = valid_bars.last().map(|b| b.price);
        let day_h = valid_bars
            .iter()
            .map(|b| {
                b.high
                    .filter(|v| v.is_finite() && *v > 0.0)
                    .unwrap_or(b.price)
            })
            .fold(f64::NEG_INFINITY, f64::max);
        let day_l = valid_bars
            .iter()
            .map(|b| {
                b.low
                    .filter(|v| v.is_finite() && *v > 0.0)
                    .unwrap_or(b.price)
            })
            .fold(f64::INFINITY, f64::min);
        let pre_c = day.pre_close.filter(|v| v.is_finite() && *v > 0.0);
        let is_d0 = if day_idx == last_day_idx { 1.0 } else { 0.0 };

        let mut prev_px: Option<f64> = None;
        let mut cum_pv = 0.0f64;
        let mut cum_v = 0.0f64;
        let last_bar_idx = valid_bars.len().saturating_sub(1);
        for (bar_idx, b) in valid_bars.iter().enumerate() {
            let v = if b.vol_shares.is_finite() && b.vol_shares >= 0.0 {
                b.vol_shares
            } else {
                0.0
            };
            cum_pv += b.price * v;
            cum_v += v;
            let amt = b
                .amount
                .filter(|a| a.is_finite() && *a >= 0.0)
                .unwrap_or(v * b.price);
            let avg = b
                .avg_price
                .filter(|a| a.is_finite() && *a > 0.0)
                .or_else(|| (cum_v > 0.0).then(|| cum_pv / cum_v));
            let ret = prev_px
                .filter(|&p0| p0 > 0.0)
                .map(|p0| (b.price / p0 - 1.0) * 100.0);
            prev_px = Some(b.price);
            let hhmm = b.minute.parse::<f64>().ok();

            let bar_o = b
                .open
                .filter(|v| v.is_finite() && *v > 0.0)
                .unwrap_or(b.price);
            let bar_h = b
                .high
                .filter(|v| v.is_finite() && *v > 0.0)
                .unwrap_or(b.price);
            let bar_l = b
                .low
                .filter(|v| v.is_finite() && *v > 0.0)
                .unwrap_or(b.price);

            p_vec.push(Some(b.price));
            o_vec.push(Some(bar_o));
            h_vec.push(Some(bar_h));
            l_vec.push(Some(bar_l));
            v_vec.push(Some(v));
            amt_vec.push(Some(amt));
            avg_vec.push(avg);
            ret_vec.push(ret);
            hhmm_vec.push(hhmm);
            day_idx_vec.push(Some(day_idx as f64));
            is_d0_vec.push(Some(is_d0));
            is_day_end_vec.push(Some(if bar_idx == last_bar_idx { 1.0 } else { 0.0 }));
            pre_c_vec.push(pre_c);
            day_o_vec.push(day_o);
            day_h_vec.push(day_h.is_finite().then_some(day_h));
            day_l_vec.push(day_l.is_finite().then_some(day_l));
            day_c_vec.push(day_c);
        }
    }

    if p_vec.is_empty() {
        return Vec::new();
    }

    let mut rt = Runtime::default();
    rt.vars.insert("P".into(), Value::NumSeries(p_vec));
    rt.vars.insert("O".into(), Value::NumSeries(o_vec));
    rt.vars.insert("H".into(), Value::NumSeries(h_vec));
    rt.vars.insert("L".into(), Value::NumSeries(l_vec));
    rt.vars.insert("V".into(), Value::NumSeries(v_vec));
    rt.vars.insert("AMT".into(), Value::NumSeries(amt_vec));
    rt.vars.insert("AVG".into(), Value::NumSeries(avg_vec));
    rt.vars.insert("RET".into(), Value::NumSeries(ret_vec));
    rt.vars.insert("HHMM".into(), Value::NumSeries(hhmm_vec));
    rt.vars
        .insert("DAY_IDX".into(), Value::NumSeries(day_idx_vec));
    rt.vars.insert("IS_D0".into(), Value::NumSeries(is_d0_vec));
    rt.vars
        .insert("IS_DAY_END".into(), Value::NumSeries(is_day_end_vec));
    rt.vars.insert("PRE_C".into(), Value::NumSeries(pre_c_vec));
    rt.vars.insert("DAY_O".into(), Value::NumSeries(day_o_vec));
    rt.vars.insert("DAY_H".into(), Value::NumSeries(day_h_vec));
    rt.vars.insert("DAY_L".into(), Value::NumSeries(day_l_vec));
    rt.vars.insert("DAY_C".into(), Value::NumSeries(day_c_vec));

    let mut out = Vec::with_capacity(five_day_defs.len());
    for def in five_day_defs {
        let Ok(program) = Parser::new(lex_all(&def.expr)).parse_main() else {
            continue;
        };
        let Ok(val) = rt.eval_program(&program) else {
            continue;
        };
        let scalar = match &val {
            Value::Num(n) => n.is_finite().then_some(*n),
            Value::LatestNum { value, .. } => value.filter(|v| v.is_finite()),
            other => {
                let len = Value::len_of(other);
                if len == 0 {
                    None
                } else {
                    Value::as_num_series(other, len)
                        .ok()
                        .and_then(|s| s.last().copied().flatten())
                        .filter(|v| v.is_finite())
                }
            }
        };
        if let Some(mut v) = scalar {
            if def.prec <= 10 {
                let factor = 10_f64.powi(def.prec as i32);
                v = (v * factor).round() / factor;
            }
            rt.vars.insert(def.name.clone(), Value::Num(v));
            out.push((def.name.clone(), v));
        }
    }
    out
}

pub fn load_five_day_indicator_defs(source_dir: &str) -> Vec<IndData> {
    IndsData::load_inds(source_dir)
        .unwrap_or_default()
        .into_iter()
        .filter(|d| d.scope == IndicatorScope::FiveDay)
        .collect()
}

pub fn five_day_indicator_names(source_dir: &str) -> Vec<String> {
    load_five_day_indicator_defs(source_dir)
        .into_iter()
        .map(|d| d.name)
        .collect()
}

pub fn collect_used_five_day_runtime_keys_with_source(
    source_dir: &str,
    programs: &[&Stmts],
) -> HashSet<String> {
    let mut out = HashSet::new();
    for def in load_five_day_indicator_defs(source_dir) {
        if programs
            .iter()
            .any(|program| crate::data::expr_program_uses_runtime_key(program, &def.name))
        {
            out.insert(def.name);
        }
    }
    out
}

fn table_exists(conn: &Connection, table_name: &str) -> bool {
    conn.query_row(
        "SELECT COUNT(*) > 0 FROM information_schema.tables WHERE table_schema='main' AND table_name=?",
        params![table_name],
        |row| row.get::<_, bool>(0),
    )
    .unwrap_or(false)
}

pub struct FiveDayFieldInjector {
    used_keys: Vec<String>,
    conn: Option<Connection>,
}

impl FiveDayFieldInjector {
    pub fn new(source_dir: &str, used_keys: &HashSet<String>) -> Self {
        let allowed: HashSet<String> = load_five_day_indicator_defs(source_dir)
            .into_iter()
            .map(|d| d.name)
            .collect();
        let mut keys: Vec<String> = used_keys
            .iter()
            .filter(|k| allowed.contains(*k))
            .cloned()
            .collect();
        keys.sort();
        keys.dedup();
        let conn = if keys.is_empty() {
            None
        } else {
            let db_path = five_day_intraday_db_path(source_dir);
            if db_path.exists() {
                open_db_readonly(&db_path)
                    .ok()
                    .filter(|c| table_exists(c, "minute_intraday_ind"))
            } else {
                None
            }
        };
        Self {
            used_keys: keys,
            conn,
        }
    }

    pub fn try_clone(&self) -> Result<Self, String> {
        Ok(Self {
            used_keys: self.used_keys.clone(),
            conn: self
                .conn
                .as_ref()
                .map(Connection::try_clone)
                .transpose()
                .map_err(|e| format!("克隆五日分钟特征读取连接失败:{e}"))?,
        })
    }

    pub fn is_enabled(&self) -> bool {
        !self.used_keys.is_empty()
    }

    pub fn inject(&self, row_data: &mut RowData, ts_code: &str) -> Result<(), String> {
        if !self.is_enabled() {
            return Ok(());
        }
        let owned = std::mem::replace(
            row_data,
            RowData {
                trade_dates: Vec::new(),
                cols: HashMap::new(),
            },
        );
        let mut single = vec![(ts_code.to_string(), owned)];
        let res = self.inject_batch(&mut single);
        if let Some((_, r)) = single.pop() {
            *row_data = r;
        }
        res
    }

    pub fn inject_batch(&self, stock_rows: &mut [(String, RowData)]) -> Result<(), String> {
        if !self.is_enabled() || stock_rows.is_empty() {
            return Ok(());
        }
        let Some(conn) = &self.conn else {
            for (_, row_data) in stock_rows.iter_mut() {
                let n = row_data.trade_dates.len();
                for key in &self.used_keys {
                    row_data.cols.insert(key.clone(), vec![None; n]);
                }
            }
            return Ok(());
        };

        let mut ts_codes: Vec<&str> = stock_rows.iter().map(|(c, _)| c.as_str()).collect();
        ts_codes.sort_unstable();
        ts_codes.dedup();
        let placeholders = vec!["?"; ts_codes.len()].join(",");

        let mut dyn_by_key: HashMap<(String, String, String), f64> = HashMap::new();
        let ind_sql = format!(
            "SELECT ts_code, trade_date, name, value \
             FROM minute_intraday_ind WHERE ts_code IN ({placeholders})"
        );
        if let Ok(mut stmt) = conn.prepare(&ind_sql)
            && let Ok(mut rows) = stmt.query(params_from_iter(ts_codes.iter().copied()))
        {
            while let Ok(Some(row)) = rows.next() {
                if let (Ok(ts_code), Ok(trade_date), Ok(name), Ok(val)) = (
                    row.get::<_, String>(0),
                    row.get::<_, String>(1),
                    row.get::<_, String>(2),
                    row.get::<_, f64>(3),
                ) && val.is_finite()
                {
                    dyn_by_key.insert((ts_code, trade_date, name), val);
                }
            }
        }

        for (ts_code, row_data) in stock_rows.iter_mut() {
            let n = row_data.trade_dates.len();
            for key in &self.used_keys {
                let mut series = vec![None; n];
                for (idx, td) in row_data.trade_dates.iter().enumerate() {
                    if let Some(&v) = dyn_by_key.get(&(ts_code.clone(), td.clone(), key.clone())) {
                        series[idx] = Some(v);
                    }
                }
                row_data.cols.insert(key.clone(), series);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use lianghua_provider::crawler::five_day_intraday::{
        FiveDayIntradayDay, FiveDayIntradaySource, FiveDayMinuteBar,
    };

    #[test]
    fn evaluates_five_day_exprs_with_day_pick_and_avg_fallback() {
        let mut bars = Vec::new();
        for m in 31..=59 {
            bars.push(FiveDayMinuteBar {
                minute: format!("09{m:02}"),
                price: 10.0 + (m - 31) as f64 * 0.01,
                open: None,
                high: None,
                low: None,
                vol_shares: 10_000.0,
                amount: Some(100_000.0),
                avg_price: None,
            });
        }
        for m in 0..=29 {
            let delta = if m % 2 == 0 { 0.05 } else { -0.05 };
            bars.push(FiveDayMinuteBar {
                minute: format!("13{m:02}"),
                price: 10.3 + delta,
                open: None,
                high: None,
                low: None,
                vol_shares: 10_000.0,
                amount: Some(100_000.0),
                avg_price: None,
            });
        }
        for m in 30..=57 {
            bars.push(FiveDayMinuteBar {
                minute: format!("14{m:02}"),
                price: 10.4 + (m - 30) as f64 * 0.01,
                open: None,
                high: None,
                low: None,
                vol_shares: 10_000.0,
                amount: Some(100_000.0),
                avg_price: None,
            });
        }
        let item = FiveDayIntradayData {
            source: FiveDayIntradaySource::Eastmoney,
            ts_code: "000001.SZ".into(),
            days: vec![FiveDayIntradayDay {
                trade_date: "20261225".into(),
                pre_close: Some(10.0),
                bars,
            }],
        };

        let defs = vec![
            IndData {
                scope: IndicatorScope::FiveDay,
                name: "F5_OPEN30_RET".into(),
                expr: "P1000 := DAY_LAST(P, HHMM <= 1000); ALL_SUM((P1000 / DAY_O - 1) * 100, IS_DAY_END > 0.5)".into(),
                prec: 4,
            },
            IndData {
                scope: IndicatorScope::FiveDay,
                name: "F5_TAIL30_RET".into(),
                expr: "P1430 := DAY_FIRST(P, HHMM >= 1430); P1457 := DAY_LAST(P, HHMM <= 1457); ALL_SUM((P1457 / P1430 - 1) * 100, IS_DAY_END > 0.5)".into(),
                prec: 4,
            },
            IndData {
                scope: IndicatorScope::FiveDay,
                name: "F5_D0_VWAP_DEV".into(),
                expr: "ALL_MEAN((DAY_C / AVG - 1) * 100, IS_D0 > 0.5 AND IS_DAY_END > 0.5)".into(),
                prec: 4,
            },
            IndData {
                scope: IndicatorScope::FiveDay,
                name: "F5_PM_AM_VOL".into(),
                expr: "AM := HHMM >= 931 AND HHMM <= 1130; PM := HHMM >= 1300 AND HHMM <= 1457; ALL_STD(RET, PM) / (ALL_STD(RET, AM) + 0.0001)".into(),
                prec: 4,
            },
            IndData {
                scope: IndicatorScope::FiveDay,
                name: "F5_RET_AC".into(),
                expr: "CONT := (HHMM >= 931 AND HHMM <= 1130) OR (HHMM >= 1300 AND HHMM <= 1457); ALL_CORR(REF(RET, 1), RET, CONT AND DAY_IDX = REF(DAY_IDX, 1))".into(),
                prec: 4,
            },
        ];
        let vals: HashMap<_, _> = eval_five_day_indicators(&item, &defs).into_iter().collect();
        assert_eq!(vals.len(), 5);
        assert!(vals["F5_OPEN30_RET"] > 2.5);
        assert!(vals["F5_TAIL30_RET"] > 2.0);
        assert!(vals["F5_D0_VWAP_DEV"] > 0.0);
        assert!(vals["F5_PM_AM_VOL"] > 1.0);
        assert!(vals["F5_RET_AC"] < -0.5);
    }
}
