use std::collections::{HashMap, HashSet};

use duckdb::{Connection, params, params_from_iter};
use lianghua_core::expr::{
    eval::{Runtime, Value},
    parser::{Parser, Stmts, lex_all},
};
use lianghua_provider::crawler::five_day_intraday::{FiveDayIntradayData, FiveDayIntradayDay};

use super::{IndData, IndicatorScope, IndsData, RowData, five_day_intraday_db_path, open_db_readonly};

/// `scope = "five_day"` 分时指标在分钟序列求值上下文中的可用输入字段。
pub const FIVE_DAY_BAR_INPUT_FIELDS: [&str; 13] = [
    "P",
    "V",
    "AMT",
    "AVG",
    "RET",
    "HHMM",
    "IS_D0",
    "IS_DAY_END",
    "PRE_C",
    "DAY_O",
    "DAY_H",
    "DAY_L",
    "DAY_C",
];

/// 五日分钟微观结构纯客观字段（零拟合权重，由策略层表达式自由组合）。
pub const FIVE_DAY_RUNTIME_FIELDS: [&str; 17] = [
    "F5_KURT",
    "F5_VOL_CV",
    "F5_DN_DAMP",
    "F5_ROLLER",
    "F5_D0_WICK",
    "F5_D0_TOP_DWELL",
    "F5_D0_TOP_DUMP",
    "F5_D0_WORST_1M",
    "F5_PULSE_ASYM",
    "F5_DN_PULSE",
    "F5_VWAP_DEV",
    "F5_D0_VWAP_DEV",
    "F5_MED_AMT",
    "F5_OPEN30_RET",
    "F5_TAIL30_RET",
    "F5_PM_AM_VOL",
    "F5_RET_AC",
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
    let mut v_vec: Vec<Option<f64>> = Vec::with_capacity(cap);
    let mut amt_vec: Vec<Option<f64>> = Vec::with_capacity(cap);
    let mut avg_vec: Vec<Option<f64>> = Vec::with_capacity(cap);
    let mut ret_vec: Vec<Option<f64>> = Vec::with_capacity(cap);
    let mut hhmm_vec: Vec<Option<f64>> = Vec::with_capacity(cap);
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
        let day_o = valid_bars.first().map(|b| b.price);
        let day_c = valid_bars.last().map(|b| b.price);
        let day_h = valid_bars
            .iter()
            .map(|b| b.price)
            .fold(f64::NEG_INFINITY, f64::max);
        let day_l = valid_bars
            .iter()
            .map(|b| b.price)
            .fold(f64::INFINITY, f64::min);
        let pre_c = day.pre_close.filter(|v| v.is_finite() && *v > 0.0);
        let is_d0 = if day_idx == last_day_idx { 1.0 } else { 0.0 };

        let mut prev_px: Option<f64> = None;
        let last_bar_idx = valid_bars.len().saturating_sub(1);
        for (bar_idx, b) in valid_bars.iter().enumerate() {
            let v = if b.vol_shares.is_finite() && b.vol_shares >= 0.0 {
                b.vol_shares
            } else {
                0.0
            };
            let amt = b
                .amount
                .filter(|a| a.is_finite() && *a >= 0.0)
                .unwrap_or(v * b.price);
            let avg = b.avg_price.filter(|a| a.is_finite() && *a > 0.0);
            let ret = prev_px
                .filter(|&p0| p0 > 0.0)
                .map(|p0| (b.price / p0 - 1.0) * 100.0);
            prev_px = Some(b.price);
            let hhmm = b.minute.parse::<f64>().ok();

            p_vec.push(Some(b.price));
            v_vec.push(Some(v));
            amt_vec.push(Some(amt));
            avg_vec.push(avg);
            ret_vec.push(ret);
            hhmm_vec.push(hhmm);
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
    rt.vars.insert("V".into(), Value::NumSeries(v_vec));
    rt.vars.insert("AMT".into(), Value::NumSeries(amt_vec));
    rt.vars.insert("AVG".into(), Value::NumSeries(avg_vec));
    rt.vars.insert("RET".into(), Value::NumSeries(ret_vec));
    rt.vars.insert("HHMM".into(), Value::NumSeries(hhmm_vec));
    rt.vars.insert("IS_D0".into(), Value::NumSeries(is_d0_vec));
    rt.vars.insert("IS_DAY_END".into(), Value::NumSeries(is_day_end_vec));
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

pub fn five_day_runtime_key_names() -> Vec<&'static str> {
    FIVE_DAY_RUNTIME_FIELDS.to_vec()
}

pub fn collect_used_five_day_runtime_keys(programs: &[&Stmts]) -> HashSet<String> {
    let mut out = HashSet::new();
    for runtime_key in FIVE_DAY_RUNTIME_FIELDS {
        if programs
            .iter()
            .any(|program| crate::data::expr_program_uses_runtime_key(program, runtime_key))
        {
            out.insert(runtime_key.to_string());
        }
    }
    out
}

pub fn collect_used_five_day_runtime_keys_with_source(
    source_dir: &str,
    programs: &[&Stmts],
) -> HashSet<String> {
    let mut out = collect_used_five_day_runtime_keys(programs);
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

#[derive(Debug, Clone)]
pub struct FiveDayFeatureRow {
    pub ts_code: String,
    pub trade_date: String,
    pub kurt: f64,
    pub vol_cv: f64,
    pub dn_damp: f64,
    pub roller: f64,
    pub d0_wick: f64,
    pub d0_top_dwell: f64,
    pub d0_top_dump: f64,
    pub d0_worst_1m: f64,
    pub pulse_asym: f64,
    pub dn_pulse: f64,
    pub vwap_dev: f64,
    pub d0_vwap_dev: f64,
    pub med_amt: f64,
    pub open30_ret: f64,
    pub tail30_ret: f64,
    pub pm_am_vol: f64,
    pub ret_ac: f64,
}

impl FiveDayFeatureRow {
    fn get_by_key(&self, key: &str) -> Option<f64> {
        let v = match key {
            "F5_KURT" => self.kurt,
            "F5_VOL_CV" => self.vol_cv,
            "F5_DN_DAMP" => self.dn_damp,
            "F5_ROLLER" => self.roller,
            "F5_D0_WICK" => self.d0_wick,
            "F5_D0_TOP_DWELL" => self.d0_top_dwell,
            "F5_D0_TOP_DUMP" => self.d0_top_dump,
            "F5_D0_WORST_1M" => self.d0_worst_1m,
            "F5_PULSE_ASYM" => self.pulse_asym,
            "F5_DN_PULSE" => self.dn_pulse,
            "F5_VWAP_DEV" => self.vwap_dev,
            "F5_D0_VWAP_DEV" => self.d0_vwap_dev,
            "F5_MED_AMT" => self.med_amt,
            "F5_OPEN30_RET" => self.open30_ret,
            "F5_TAIL30_RET" => self.tail30_ret,
            "F5_PM_AM_VOL" => self.pm_am_vol,
            "F5_RET_AC" => self.ret_ac,
            _ => return None,
        };
        v.is_finite().then_some(v)
    }
}

/// 连续竞价时段 `09:31..=11:30` 与 `13:00..=14:57`（剔除 09:30 开盘竞价与 14:58–15:00 收盘竞价）。
fn is_active_continuous_minute(minute: &str) -> bool {
    ("0931"..="1130").contains(&minute) || ("1300"..="1457").contains(&minute)
}

fn median_f64(values: &mut [f64]) -> f64 {
    if values.is_empty() {
        return 0.0;
    }
    values.sort_by(|a, b| a.total_cmp(b));
    let n = values.len();
    if n % 2 == 1 {
        values[n / 2]
    } else {
        0.5 * (values[n / 2 - 1] + values[n / 2])
    }
}

fn day_vwap_end(day: &FiveDayIntradayDay) -> Option<f64> {
    if let Some(last_avg) = day
        .bars
        .last()
        .and_then(|b| b.avg_price)
        .filter(|v| v.is_finite() && *v > 0.0)
    {
        return Some(last_avg);
    }
    let mut sum_pv = 0.0;
    let mut sum_v = 0.0;
    for b in &day.bars {
        if b.price.is_finite() && b.price > 0.0 && b.vol_shares.is_finite() && b.vol_shares > 0.0 {
            sum_pv += b.price * b.vol_shares;
            sum_v += b.vol_shares;
        }
    }
    (sum_v > 0.0).then(|| sum_pv / sum_v)
}

/// 从 `FiveDayIntradayData` 计算 17 项纯客观五日分钟特征，落库日期取最新交易日 `days.last().trade_date`。
pub fn compute_five_day_features(item: &FiveDayIntradayData) -> Option<FiveDayFeatureRow> {
    let last_day = item.days.last()?;
    if last_day.trade_date.is_empty() || last_day.bars.is_empty() {
        return None;
    }

    let mut all_v: Vec<f64> = Vec::with_capacity(item.days.len() * 240);
    let mut all_r: Vec<f64> = Vec::with_capacity(item.days.len() * 240);
    let mut all_amt_wan: Vec<f64> = Vec::with_capacity(item.days.len() * 240);
    let mut am_r: Vec<f64> = Vec::with_capacity(item.days.len() * 120);
    let mut pm_r: Vec<f64> = Vec::with_capacity(item.days.len() * 120);
    let mut ac_pairs: Vec<(f64, f64)> = Vec::with_capacity(item.days.len() * 235);

    let mut roller_vals: Vec<f64> = Vec::with_capacity(item.days.len());
    let mut vwap_dev_vals: Vec<f64> = Vec::with_capacity(item.days.len());
    let mut open30_ret_sum = 0.0f64;
    let mut tail30_ret_sum = 0.0f64;

    for day in &item.days {
        if day.bars.is_empty() {
            continue;
        }
        let mut day_hi = f64::NEG_INFINITY;
        let mut day_lo = f64::INFINITY;
        let mut open_px = 0.0f64;
        let mut close_px = 0.0f64;
        let mut px_1000 = 0.0f64;
        let mut px_1430 = 0.0f64;
        let mut px_1457 = 0.0f64;

        let mut prev_active_px: Option<f64> = None;
        let mut prev_active_ret: Option<f64> = None;
        for b in &day.bars {
            if !(b.price.is_finite() && b.price > 0.0) {
                continue;
            }
            if open_px == 0.0 {
                open_px = b.price;
            }
            close_px = b.price;
            day_hi = day_hi.max(b.price);
            day_lo = day_lo.min(b.price);

            if b.minute.as_str() <= "1000" {
                px_1000 = b.price;
            }
            if px_1430 == 0.0 && b.minute.as_str() >= "1430" {
                px_1430 = b.price;
            }
            if b.minute.as_str() <= "1457" {
                px_1457 = b.price;
            }

            if is_active_continuous_minute(&b.minute) {
                let v = if b.vol_shares.is_finite() && b.vol_shares > 0.0 {
                    b.vol_shares
                } else {
                    0.0
                };
                let amt_yuan = b
                    .amount
                    .filter(|a| a.is_finite() && *a >= 0.0)
                    .unwrap_or(v * b.price);
                let has_prev = prev_active_px.is_some_and(|p0| p0 > 0.0);
                let ret = match prev_active_px {
                    Some(p0) if p0 > 0.0 => (b.price / p0 - 1.0) * 100.0,
                    _ => 0.0,
                };
                prev_active_px = Some(b.price);
                all_v.push(v);
                all_r.push(ret);
                all_amt_wan.push(amt_yuan / 10_000.0);
                if b.minute.as_str() <= "1130" {
                    am_r.push(ret);
                } else {
                    pm_r.push(ret);
                }
                if has_prev {
                    if let Some(r_prev) = prev_active_ret {
                        ac_pairs.push((r_prev, ret));
                    }
                    prev_active_ret = Some(ret);
                }
            }
        }

        if open_px > 0.0 && close_px > 0.0 && day_lo > 0.0 && day_hi.is_finite() {
            let amp = (day_hi / day_lo - 1.0) * 100.0;
            let net = ((close_px / open_px - 1.0) * 100.0).abs();
            roller_vals.push(amp - net);
        }
        if let Some(vw) = day_vwap_end(day)
            && vw > 0.0
            && close_px > 0.0
        {
            vwap_dev_vals.push((close_px / vw - 1.0) * 100.0);
        }
        if open_px > 0.0 && px_1000 > 0.0 {
            open30_ret_sum += (px_1000 / open_px - 1.0) * 100.0;
        }
        if px_1430 > 0.0 && px_1457 > 0.0 {
            tail30_ret_sum += (px_1457 / px_1430 - 1.0) * 100.0;
        }
    }

    if all_v.is_empty() {
        return None;
    }
    let tot_v: f64 = all_v.iter().sum();
    if !(tot_v.is_finite() && tot_v > 0.0) {
        return None;
    }
    let n_f = all_v.len() as f64;
    let mean_v = tot_v / n_f;
    if !(mean_v.is_finite() && mean_v > 0.0) {
        return None;
    }

    // F5_VOL_CV = std(v / mean_v)
    let mut var_vr = 0.0f64;
    let mut v_mild_sum = 0.0f64;
    let mut v_mild_cnt = 0usize;
    let mut v_deep_sum = 0.0f64;
    let mut v_deep_cnt = 0usize;
    let mut v_up_pulse = 0.0f64;
    let mut v_dn_pulse = 0.0f64;
    let mut dn_pulse_cnt = 0usize;

    for (&v, &r) in all_v.iter().zip(all_r.iter()) {
        let vr = v / mean_v;
        let dv = vr - 1.0;
        var_vr += dv * dv;
        if (-0.25..-0.05).contains(&r) {
            v_mild_sum += vr;
            v_mild_cnt += 1;
        } else if r < -0.25 {
            v_deep_sum += vr;
            v_deep_cnt += 1;
        }
        if vr >= 5.0 {
            if r > 0.10 {
                v_up_pulse += v;
            } else if r < -0.10 {
                v_dn_pulse += v;
                dn_pulse_cnt += 1;
            }
        }
    }
    let vol_cv = (var_vr / n_f).sqrt();
    let v_mild_mean = if v_mild_cnt > 0 {
        v_mild_sum / (v_mild_cnt as f64)
    } else {
        1.0
    };
    let v_deep_mean = if v_deep_cnt > 0 {
        v_deep_sum / (v_deep_cnt as f64)
    } else {
        1.0
    };
    let dn_damp = ((v_mild_mean + 0.1) / (v_deep_mean + 0.1)).ln();
    let pulse_asym = (v_up_pulse - v_dn_pulse) / (v_up_pulse + v_dn_pulse + 1e-9);

    // F5_KURT
    let r_mean = all_r.iter().sum::<f64>() / n_f;
    let r_var = all_r
        .iter()
        .map(|&r| {
            let d = r - r_mean;
            d * d
        })
        .sum::<f64>()
        / n_f;
    let r_std = r_var.sqrt();
    let kurt = if r_std > 1e-6 {
        all_r
            .iter()
            .map(|&r| ((r - r_mean) / r_std).powi(4))
            .sum::<f64>()
            / n_f
    } else {
        3.0
    };

    let roller = if roller_vals.is_empty() {
        0.0
    } else {
        roller_vals.iter().sum::<f64>() / (roller_vals.len() as f64)
    };
    let vwap_dev = if vwap_dev_vals.is_empty() {
        0.0
    } else {
        vwap_dev_vals.iter().sum::<f64>() / (vwap_dev_vals.len() as f64)
    };
    let d0_vwap_dev = vwap_dev_vals.last().copied().unwrap_or(0.0);
    let med_amt = median_f64(&mut all_amt_wan);

    // F5_PM_AM_VOL = std(pm_r) / (std(am_r) + 1e-4)
    let pm_am_vol = if !am_r.is_empty() && !pm_r.is_empty() {
        let am_mean = am_r.iter().sum::<f64>() / (am_r.len() as f64);
        let am_std = (am_r.iter().map(|&x| (x - am_mean).powi(2)).sum::<f64>()
            / (am_r.len() as f64))
            .sqrt();
        let pm_mean = pm_r.iter().sum::<f64>() / (pm_r.len() as f64);
        let pm_std = (pm_r.iter().map(|&x| (x - pm_mean).powi(2)).sum::<f64>()
            / (pm_r.len() as f64))
            .sqrt();
        pm_std / (am_std + 1e-4)
    } else {
        1.0
    };

    // F5_RET_AC = lag-1 Pearson autocorrelation of same-day 1m active returns
    let ret_ac = if ac_pairs.len() >= 2 {
        let m = ac_pairs.len() as f64;
        let mx = ac_pairs.iter().map(|(x, _)| *x).sum::<f64>() / m;
        let my = ac_pairs.iter().map(|(_, y)| *y).sum::<f64>() / m;
        let mut cov = 0.0f64;
        let mut vx = 0.0f64;
        let mut vy = 0.0f64;
        for &(x, y) in &ac_pairs {
            let dx = x - mx;
            let dy = y - my;
            cov += dx * dy;
            vx += dx * dx;
            vy += dy * dy;
        }
        let sx = (vx / m).sqrt();
        let sy = (vy / m).sqrt();
        if sx > 1e-6 && sy > 1e-6 {
            (cov / m) / (sx * sy)
        } else {
            0.0
        }
    } else {
        0.0
    };

    // Latest day (T0) upper-wick / peak anatomy
    let active_d0: Vec<(f64, f64)> = last_day
        .bars
        .iter()
        .filter(|b| b.price.is_finite() && b.price > 0.0 && is_active_continuous_minute(&b.minute))
        .map(|b| (b.price, b.vol_shares.max(0.0)))
        .collect();

    let (d0_wick, d0_top_dwell, d0_top_dump, d0_worst_1m) = if !active_d0.is_empty() {
        let mut pk_idx = 0usize;
        let mut hi = f64::NEG_INFINITY;
        let mut lo = f64::INFINITY;
        let mut day_v = 0.0f64;
        for (i, &(p, v)) in active_d0.iter().enumerate() {
            if p > hi {
                hi = p;
                pk_idx = i;
            }
            if p < lo {
                lo = p;
            }
            day_v += v;
        }
        let cls_px = last_day
            .bars
            .last()
            .map(|b| b.price)
            .filter(|p| p.is_finite() && *p > 0.0)
            .unwrap_or_else(|| active_d0.last().unwrap().0);
        let wick = if hi > 0.0 {
            ((1.0 - cls_px / hi) * 100.0).max(0.0)
        } else {
            0.0
        };

        let top_thresh = lo + 0.80 * (hi - lo);
        let mut top_dwell = 0usize;
        let mut top_vol = 0.0f64;
        for &(p, v) in &active_d0 {
            if p >= top_thresh {
                top_dwell += 1;
                top_vol += v;
            }
        }
        let n_act = active_d0.len() as f64;
        let top_vol_share = if day_v > 0.0 { top_vol / day_v } else { 0.0 };
        let top_dump = top_vol_share / ((top_dwell.max(1) as f64) / n_act);

        let mut worst_1m = 0.0f64;
        if pk_idx + 1 < active_d0.len() {
            for i in (pk_idx + 1)..active_d0.len() {
                let p_prev = active_d0[i - 1].0;
                let p_cur = active_d0[i].0;
                if p_prev > 0.0 {
                    let r1 = (p_cur / p_prev - 1.0) * 100.0;
                    if r1 < worst_1m {
                        worst_1m = r1;
                    }
                }
            }
        }
        (wick, top_dwell as f64, top_dump, worst_1m)
    } else {
        (0.0, 0.0, 0.0, 0.0)
    };

    Some(FiveDayFeatureRow {
        ts_code: item.ts_code.clone(),
        trade_date: last_day.trade_date.clone(),
        kurt,
        vol_cv,
        dn_damp,
        roller,
        d0_wick,
        d0_top_dwell,
        d0_top_dump,
        d0_worst_1m,
        pulse_asym,
        dn_pulse: dn_pulse_cnt as f64,
        vwap_dev,
        d0_vwap_dev,
        med_amt,
        open30_ret: open30_ret_sum,
        tail30_ret: tail30_ret_sum,
        pm_am_vol,
        ret_ac,
    })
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
        let mut allowed: HashSet<String> = FIVE_DAY_RUNTIME_FIELDS
            .iter()
            .map(|&k| k.to_string())
            .collect();
        for def in load_five_day_indicator_defs(source_dir) {
            allowed.insert(def.name);
        }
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
                open_db_readonly(&db_path).ok().filter(|c| {
                    table_exists(c, "five_day_intraday_features")
                        || table_exists(c, "five_day_intraday_ind")
                })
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
        let sql = format!(
            "SELECT ts_code, trade_date, f5_kurt, f5_vol_cv, f5_dn_damp, f5_roller, \
                    f5_d0_wick, f5_d0_top_dwell, f5_d0_top_dump, f5_d0_worst_1m, \
                    f5_pulse_asym, f5_dn_pulse, f5_vwap_dev, f5_d0_vwap_dev, \
                    f5_med_amt, f5_open30_ret, f5_tail30_ret, f5_pm_am_vol, f5_ret_ac \
             FROM five_day_intraday_features WHERE ts_code IN ({placeholders})"
        );

        let mut by_key: HashMap<(String, String), FiveDayFeatureRow> = HashMap::new();
        if table_exists(conn, "five_day_intraday_features")
            && let Ok(mut stmt) = conn.prepare(&sql)
            && let Ok(mut rows) = stmt.query(params_from_iter(ts_codes.iter().copied()))
        {
            while let Ok(Some(row)) = rows.next() {
                let Ok(ts_code) = row.get::<_, String>(0) else {
                    continue;
                };
                let Ok(trade_date) = row.get::<_, String>(1) else {
                    continue;
                };
                let feat = FiveDayFeatureRow {
                    ts_code: ts_code.clone(),
                    trade_date: trade_date.clone(),
                    kurt: row.get(2).unwrap_or(f64::NAN),
                    vol_cv: row.get(3).unwrap_or(f64::NAN),
                    dn_damp: row.get(4).unwrap_or(f64::NAN),
                    roller: row.get(5).unwrap_or(f64::NAN),
                    d0_wick: row.get(6).unwrap_or(f64::NAN),
                    d0_top_dwell: row.get(7).unwrap_or(f64::NAN),
                    d0_top_dump: row.get(8).unwrap_or(f64::NAN),
                    d0_worst_1m: row.get(9).unwrap_or(f64::NAN),
                    pulse_asym: row.get(10).unwrap_or(f64::NAN),
                    dn_pulse: row.get(11).unwrap_or(f64::NAN),
                    vwap_dev: row.get(12).unwrap_or(f64::NAN),
                    d0_vwap_dev: row.get(13).unwrap_or(f64::NAN),
                    med_amt: row.get(14).unwrap_or(f64::NAN),
                    open30_ret: row.get(15).unwrap_or(f64::NAN),
                    tail30_ret: row.get(16).unwrap_or(f64::NAN),
                    pm_am_vol: row.get(17).unwrap_or(f64::NAN),
                    ret_ac: row.get(18).unwrap_or(f64::NAN),
                };
                by_key.insert((ts_code, trade_date), feat);
            }
        }

        let mut dyn_by_key: HashMap<(String, String, String), f64> = HashMap::new();
        if table_exists(conn, "five_day_intraday_ind") {
            let ind_sql = format!(
                "SELECT ts_code, trade_date, name, value \
                 FROM five_day_intraday_ind WHERE ts_code IN ({placeholders})"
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
        }

        for (ts_code, row_data) in stock_rows.iter_mut() {
            let n = row_data.trade_dates.len();
            for key in &self.used_keys {
                let mut series = vec![None; n];
                for (idx, td) in row_data.trade_dates.iter().enumerate() {
                    if let Some(&v) = dyn_by_key.get(&(ts_code.clone(), td.clone(), key.clone())) {
                        series[idx] = Some(v);
                    } else if let Some(feat) = by_key.get(&(ts_code.clone(), td.clone())) {
                        series[idx] = feat.get_by_key(key);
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
    use lianghua_provider::crawler::five_day_intraday::{FiveDayIntradaySource, FiveDayMinuteBar};

    #[test]
    fn computes_17_features_and_distinguishes_smooth_vs_spike() {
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
                avg_price: Some(10.1),
            });
        }
        // Add afternoon mean-reverting oscillations to verify F5_PM_AM_VOL & F5_RET_AC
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
                avg_price: Some(10.2),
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
        let feat = compute_five_day_features(&item).expect("feature row");
        assert_eq!(feat.trade_date, "20261225");
        assert!(feat.vol_cv.abs() < 1e-6);
        assert!((feat.med_amt - 10.0).abs() < 1e-6);
        assert!(feat.open30_ret > 2.0);
        assert!(feat.pm_am_vol > 1.0);
        assert!(feat.ret_ac < -0.5);

        let defs = vec![
            IndData {
                scope: IndicatorScope::FiveDay,
                name: "F5_EXPR_PM_AM".into(),
                expr: "AM := HHMM >= 931 AND HHMM <= 1130; PM := HHMM >= 1300 AND HHMM <= 1457; ALL_STD(RET, PM) / (ALL_STD(RET, AM) + 0.0001)".into(),
                prec: 4,
            },
            IndData {
                scope: IndicatorScope::FiveDay,
                name: "F5_EXPR_AC".into(),
                expr: "CONT := (HHMM >= 931 AND HHMM <= 1130) OR (HHMM >= 1300 AND HHMM <= 1457); ALL_CORR(REF(RET, 1), RET, CONT)".into(),
                prec: 4,
            },
        ];
        let vals = eval_five_day_indicators(&item, &defs);
        assert_eq!(vals.len(), 2);
        assert!(vals[0].1 > 1.0);
        assert!(vals[1].1 < -0.5);
    }
}
