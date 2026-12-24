//! One settlement entry for full replay and checkpoint continuation.
//! Every rule sees the pre-trade inventory; only yesterday's inventory is sold.
use super::buckets::{normalize_buckets, sanitize_buckets};
use super::simulate::{
    SellScratch, apply_buy_for_day, apply_sell_for_day, holder_chip_totals,
    set_num_series_arc_with_alias, set_num_with_alias, write_main_ratio_for_day,
};
use super::{
    ChenChipBar, ChenChipFeatureState, ChenChipFlow, ChipBucket, CompiledChipChangeConfig, EPS,
};
use crate::expr::eval::Runtime;
use std::{collections::HashMap, sync::Arc};

#[derive(Default)]
pub(super) struct ChipInventoryLedger {
    before: Vec<f64>,
    after_sell: Vec<f64>,
    after_buy: Vec<f64>,
    sell_scratch: SellScratch,
    main_cost_series: Arc<Vec<Option<f64>>>,
    main_known_series: Arc<Vec<Option<f64>>>,
    main_recent20_total_series: Arc<Vec<Option<f64>>>,
    main_recent20_cost_series: Arc<Vec<Option<f64>>>,
    retail_cost_series: Arc<Vec<Option<f64>>>,
    retail_profit_ratio_series: Arc<Vec<Option<f64>>>,
    retail_overhang20_series: Arc<Vec<Option<f64>>>,
    retail_recent10_total_series: Arc<Vec<Option<f64>>>,
    retail_sold_ratio_series: Arc<Vec<Option<f64>>>,
}

impl ChipInventoryLedger {
    pub(super) fn settle_day(
        &mut self,
        buckets: &mut [ChipBucket],
        bars: &[Option<ChenChipBar>],
        sell_runtime: &mut Runtime,
        buy_runtime: &mut Runtime,
        config: &CompiledChipChangeConfig,
        main_ratio_history: &mut [Arc<Vec<Option<f64>>>],
        index: usize,
        point_rates: bool,
        features: &mut ChenChipFeatureState,
        mut attribution: Option<&mut super::attribution::ChenChipAttributionCapture>,
    ) -> Result<ChenChipFlow, String> {
        let bar = bars[index].as_ref().ok_or("结算日缺少有效报价")?;
        features.align(buckets)?;
        if features.holder_ages.is_none() && features.observed_days > 0 {
            return Err("V5检查点缺少主散年龄账本，须重建筹码".into());
        }
        let day = features.observed_days + 1;
        let ages = features.holder_ages.get_or_insert_with(Default::default);
        if config.sell_uses_age && !ages.exact_ages {
            if day > 1 {
                return Err("AGE规则需要从原模拟起点重建精确年龄账本".into());
            }
            ages.exact_ages = true;
            ages.age_boundaries = config.age_boundaries.clone();
        }
        if ages.exact_ages && config.sell_uses_age && ages.age_boundaries != config.age_boundaries {
            return Err("AGE条件的年龄分组已改变，请从原模拟起点重建筹码".into());
        }
        ages.align(buckets, day)?;
        if let Some(capture) = attribution.as_deref_mut() {
            capture.begin_day(buckets, ages, day);
        }
        let (main_before, retail_before) = holder_chip_totals(buckets);
        for (enabled, use_series, key, alias, history, series) in [
            (
                config.uses_main_cost_history,
                config.main_cost_uses_series,
                "CYQ_MAC",
                "cyq_mac",
                &features.main_cost_history,
                &mut self.main_cost_series,
            ),
            (
                config.uses_main_recent20_history,
                true,
                "CYQ_MAIN_RECENT20_COST",
                "cyq_main_recent20_cost",
                &features.main_recent20_cost_history,
                &mut self.main_recent20_cost_series,
            ),
        ] {
            if !enabled {
                continue;
            }
            if !use_series {
                if let Some((_, val)) = history.last() {
                    for runtime in [&mut *buy_runtime, &mut *sell_runtime] {
                        if let Some(v) = val {
                            set_num_with_alias(runtime, key, alias, *v);
                        } else {
                            runtime.vars.remove(key);
                            runtime.vars.remove(alias);
                        }
                    }
                    continue;
                }
            }
            if series.is_empty() {
                let required_len = features.observed_days.min(config.history_keep_days);
                if history.len() < required_len
                    || history.last().map(|(date, _)| date) != features.trade_date.as_ref()
                {
                    return Err(format!("{key}缺少连续历史，请从原模拟起点重建筹码"));
                }
                let values = history
                    .iter()
                    .map(|(date, value)| (date.as_str(), *value))
                    .collect::<HashMap<_, _>>();
                let mut restored = vec![None; bars.len()];
                for i in 1..bars.len() {
                    restored[i] = bars[i - 1]
                        .as_ref()
                        .and_then(|bar| values.get(bar.trade_date.as_str()).copied().flatten());
                }
                *series = Arc::new(restored);
            }
            for runtime in [&mut *buy_runtime, &mut *sell_runtime] {
                runtime.vars.remove(key);
                runtime.vars.remove(alias);
            }
            Arc::make_mut(series)[index] = history.last().and_then(|(_, value)| *value);
            for runtime in [&mut *buy_runtime, &mut *sell_runtime] {
                set_num_series_arc_with_alias(runtime, key, alias, Arc::clone(series));
            }
        }
        for (enabled, use_series, key, alias, history, series) in [
            (
                config.uses_main_known_history,
                true,
                "CYQ_MAIN_KNOWN",
                "cyq_main_known",
                &features.main_known_history,
                &mut self.main_known_series,
            ),
            (
                config.uses_main_recent20_history,
                true,
                "CYQ_MAIN_RECENT20",
                "cyq_main_recent20",
                &features.main_recent20_total_history,
                &mut self.main_recent20_total_series,
            ),
            (
                config.uses_retail_cost_history,
                config.retail_opponent_uses_series,
                "CYQ_RAC",
                "cyq_rac",
                &features.retail_cost_history,
                &mut self.retail_cost_series,
            ),
            (
                config.uses_retail_profit_history,
                config.retail_opponent_uses_series,
                "CYQ_R_PROFIT",
                "cyq_r_profit",
                &features.retail_profit_ratio_history,
                &mut self.retail_profit_ratio_series,
            ),
            (
                config.uses_retail_overhang20_history,
                config.retail_opponent_uses_series,
                "CYQ_R_OVERHANG20",
                "cyq_r_overhang20",
                &features.retail_overhang20_history,
                &mut self.retail_overhang20_series,
            ),
            (
                config.uses_retail_recent10_history,
                config.retail_opponent_uses_series,
                "CYQ_R_RECENT10",
                "cyq_r_recent10",
                &features.retail_recent10_total_history,
                &mut self.retail_recent10_total_series,
            ),
            (
                config.uses_retail_sold_ratio_history,
                config.retail_opponent_uses_series,
                "CYQ_R_SOLD_RATIO",
                "cyq_r_sold_ratio",
                &features.retail_sold_ratio_history,
                &mut self.retail_sold_ratio_series,
            ),
        ] {
            if !enabled {
                continue;
            }
            if !use_series {
                if let Some((_, val)) = history.last() {
                    for runtime in [&mut *buy_runtime, &mut *sell_runtime] {
                        set_num_with_alias(runtime, key, alias, *val);
                    }
                    continue;
                }
            }
            if series.is_empty() {
                let required_len = features.observed_days.min(config.history_keep_days);
                if history.len() < required_len
                    || history.last().map(|(date, _)| date) != features.trade_date.as_ref()
                {
                    return Err(format!("{key}缺少连续历史，请从原模拟起点重建筹码"));
                }
                let values = history
                    .iter()
                    .map(|(date, value)| (date.as_str(), *value))
                    .collect::<HashMap<_, _>>();
                let mut restored = vec![None; bars.len()];
                for i in 1..bars.len() {
                    restored[i] = bars[i - 1]
                        .as_ref()
                        .and_then(|bar| values.get(bar.trade_date.as_str()).copied());
                }
                *series = Arc::new(restored);
            }
            // Drop the runtime aliases before advancing the shared history.
            for runtime in [&mut *buy_runtime, &mut *sell_runtime] {
                runtime.vars.remove(key);
                runtime.vars.remove(alias);
            }
            Arc::make_mut(series)[index] = history.last().map(|(_, value)| *value);
            for runtime in [&mut *buy_runtime, &mut *sell_runtime] {
                set_num_series_arc_with_alias(runtime, key, alias, Arc::clone(series));
            }
        }
        for (key, alias, value) in [
            ("MAIN_CHIP_TOTAL", "main_chip_total", main_before),
            ("RETAIL_CHIP_TOTAL", "retail_chip_total", retail_before),
            (
                "MAIN_CHIP_RATIO",
                "main_chip_ratio",
                main_before / (main_before + retail_before),
            ),
        ] {
            set_num_with_alias(buy_runtime, key, alias, value);
        }
        // O(1) 标量派生对手盘跨日变化指标，避免表达式层对动态序列调用 REF/MA/HHV 触发 O(T^2) 整列重算。
        if config.uses_retail_cost_history {
            let chg10 = if features.retail_cost_history.len() > 10 {
                let cur = features.retail_cost_history.last().unwrap().1;
                let prev = features.retail_cost_history[features.retail_cost_history.len() - 11].1;
                if prev > EPS {
                    (cur / prev - 1.0) * 100.0
                } else {
                    0.0
                }
            } else {
                0.0
            };
            for rt in [&mut *buy_runtime, &mut *sell_runtime] {
                set_num_with_alias(rt, "CYQ_RAC_CHG10", "cyq_rac_chg10", chg10);
            }
        }
        if config.uses_retail_profit_history {
            let chg10 = if features.retail_profit_ratio_history.len() > 10 {
                let cur = features.retail_profit_ratio_history.last().unwrap().1;
                let prev = features.retail_profit_ratio_history
                    [features.retail_profit_ratio_history.len() - 11]
                    .1;
                cur - prev
            } else {
                0.0
            };
            for rt in [&mut *buy_runtime, &mut *sell_runtime] {
                set_num_with_alias(rt, "CYQ_R_PROFIT_CHG10", "cyq_r_profit_chg10", chg10);
            }
        }
        if config.uses_retail_overhang20_history {
            let h = &features.retail_overhang20_history;
            let chg5 = if h.len() > 5 {
                h.last().unwrap().1 - h[h.len() - 6].1
            } else {
                0.0
            };
            let rel20 = if h.len() > 1 {
                let cur = h.last().unwrap().1;
                let start = h.len().saturating_sub(21);
                let prev_max = h[start..h.len() - 1]
                    .iter()
                    .map(|(_, v)| *v)
                    .fold(0.0_f64, f64::max);
                if prev_max > EPS { cur / prev_max } else { 1.0 }
            } else {
                1.0
            };
            for rt in [&mut *buy_runtime, &mut *sell_runtime] {
                set_num_with_alias(rt, "CYQ_R_OVERHANG20_CHG5", "cyq_r_overhang20_chg5", chg5);
                set_num_with_alias(
                    rt,
                    "CYQ_R_OVERHANG20_REL20",
                    "cyq_r_overhang20_rel20",
                    rel20,
                );
            }
        }
        if config.uses_retail_recent10_history {
            let h = &features.retail_recent10_total_history;
            let chg3 = if h.len() > 3 {
                h.last().unwrap().1 - h[h.len() - 4].1
            } else {
                0.0
            };
            let rel15 = if h.len() > 1 {
                let cur = h.last().unwrap().1;
                let start = h.len().saturating_sub(16);
                let prev_max = h[start..h.len() - 1]
                    .iter()
                    .map(|(_, v)| *v)
                    .fold(0.0_f64, f64::max);
                if prev_max > EPS { cur / prev_max } else { 1.0 }
            } else {
                1.0
            };
            for rt in [&mut *buy_runtime, &mut *sell_runtime] {
                set_num_with_alias(rt, "CYQ_R_RECENT10_CHG3", "cyq_r_recent10_chg3", chg3);
                set_num_with_alias(rt, "CYQ_R_RECENT10_REL15", "cyq_r_recent10_rel15", rel15);
            }
        }
        if config.uses_retail_sold_ratio_history {
            let h = &features.retail_sold_ratio_history;
            let ma5 = if !h.is_empty() {
                let start = h.len().saturating_sub(5);
                let slice = &h[start..];
                slice.iter().map(|(_, v)| *v).sum::<f64>() / slice.len() as f64
            } else {
                0.0
            };
            for rt in [&mut *buy_runtime, &mut *sell_runtime] {
                set_num_with_alias(rt, "CYQ_R_SOLD_MA5", "cyq_r_sold_ma5", ma5);
            }
        }
        self.before.clear();
        self.before
            .extend(buckets.iter().map(ChipBucket::total_chip));
        write_main_ratio_for_day(buckets, main_ratio_history, index);
        let (rule_sold, fallback_sold) = apply_sell_for_day(
            buckets,
            bars,
            sell_runtime,
            config,
            main_ratio_history,
            &mut self.sell_scratch,
            index,
            bar.model_turnover_rate,
            point_rates,
            Some((&mut *ages, day)),
            attribution.as_deref_mut().map(|c| &mut c.day_triggers),
        )?;
        sanitize_buckets(buckets)?;
        ages.update(buckets, day, false)?;
        if let Some(capture) = attribution.as_deref_mut() {
            capture.record_sell(buckets, ages, config, day)?;
        }
        self.after_sell.clear();
        self.after_sell
            .extend(buckets.iter().map(ChipBucket::total_chip));
        let main_after_sell = buckets.iter().map(|bucket| bucket.main_chip).sum::<f64>();
        // No sell call occurs after this point: today's new lots are T+1 inventory.
        apply_buy_for_day(
            buckets,
            bar,
            buy_runtime,
            config,
            bars.len(),
            index,
            bar.model_turnover_rate,
        )?;
        if let Some(capture) = attribution.as_deref_mut() {
            capture.record_buy(buckets, buy_runtime, config, bars.len(), index, day)?;
        }
        ages.update(buckets, day, true)?;
        self.after_buy.clear();
        self.after_buy
            .extend(buckets.iter().map(ChipBucket::total_chip));
        let main_after_buy = buckets.iter().map(|bucket| bucket.main_chip).sum::<f64>();
        // 清理当日无新买入且单桶单方 < 0.02%（万二）的极少量残余筹码，避免古老死桶长期参与逐桶卖方求值与检查点存储。
        let surviving_total = buckets
            .iter()
            .enumerate()
            .map(|(index, bucket)| {
                let bought_today = self.after_buy[index] > self.after_sell[index] + EPS;
                (if bought_today || bucket.main_chip >= 0.02 {
                    bucket.main_chip
                } else {
                    0.0
                }) + (if bought_today || bucket.retail_chip >= 0.02 {
                    bucket.retail_chip
                } else {
                    0.0
                })
            })
            .sum::<f64>();
        if surviving_total > 50.0 {
            for (index, bucket) in buckets.iter_mut().enumerate() {
                if self.after_buy[index] > self.after_sell[index] + EPS {
                    continue;
                }
                if bucket.main_chip > 0.0 && bucket.main_chip < 0.02 {
                    bucket.main_chip = 0.0;
                    if let Some(origin) = &mut bucket.origin {
                        origin.initial_main = 0.0;
                    }
                }
                if bucket.retail_chip > 0.0 && bucket.retail_chip < 0.02 {
                    bucket.retail_chip = 0.0;
                    if let Some(origin) = &mut bucket.origin {
                        origin.initial_retail = 0.0;
                    }
                }
            }
        }
        normalize_buckets(buckets)?;
        ages.normalize(buckets);
        if let Some(capture) = attribution.as_deref_mut() {
            capture.normalize(buckets);
        }
        features.observe(
            bar,
            buckets,
            &self.before,
            &self.after_sell,
            &self.after_buy,
        )?;
        let trim_history = |history: &mut Vec<(String, f64)>| {
            if history.len() > config.history_keep_days {
                let excess = history.len() - config.history_keep_days;
                history.drain(..excess);
            }
        };
        let trim_opt_history = |history: &mut Vec<(String, Option<f64>)>| {
            if history.len() > config.history_keep_days {
                let excess = history.len() - config.history_keep_days;
                history.drain(..excess);
            }
        };
        if config.uses_main_cost_history {
            let mut known_main = 0.0;
            let mut weighted_cost = 0.0;
            for bucket in buckets.iter() {
                let known = match bucket.origin {
                    Some(orig) => (bucket.main_chip - orig.initial_main).max(0.0),
                    None => bucket.main_chip,
                };
                known_main += known;
                weighted_cost += bucket.price() * known;
            }
            let cost = (known_main >= 3.0).then(|| weighted_cost / known_main);
            features
                .main_cost_history
                .push((bar.trade_date.clone(), cost));
            trim_opt_history(&mut features.main_cost_history);
        }
        if config.uses_main_known_history {
            let mut known = 0.0;
            for bucket in buckets.iter() {
                known += bucket.main_chip
                    - bucket
                        .origin
                        .ok_or("已知主力库存缺少初始来源账本")?
                        .initial_main;
            }
            features
                .main_known_history
                .push((bar.trade_date.clone(), known.max(0.0)));
            trim_history(&mut features.main_known_history);
        }
        if config.uses_main_recent20_history {
            let (quantity, cost) = features
                .holder_ages
                .as_ref()
                .ok_or("近期主力成本缺少年龄账本")?
                .recent_main_position(day, 20);
            features
                .main_recent20_total_history
                .push((bar.trade_date.clone(), quantity));
            trim_history(&mut features.main_recent20_total_history);
            features
                .main_recent20_cost_history
                .push((bar.trade_date.clone(), cost));
            trim_opt_history(&mut features.main_recent20_cost_history);
        }
        let flow = ChenChipFlow {
            rule_sold,
            fallback_sold,
            main_sold: (main_before - main_after_sell).max(0.0),
            retail_sold: (bar.model_turnover_rate - main_before + main_after_sell).max(0.0),
            main_bought: (main_after_buy - main_after_sell).max(0.0),
            retail_bought: (bar.model_turnover_rate - main_after_buy + main_after_sell).max(0.0),
        };
        if (flow.main_sold + flow.retail_sold - bar.model_turnover_rate).abs() > EPS
            || (flow.main_bought + flow.retail_bought - bar.model_turnover_rate).abs() > EPS
        {
            return Err("筹码结算成交不守恒".into());
        }
        if config.uses_retail_cost_history
            || config.uses_retail_profit_history
            || config.uses_retail_overhang20_history
        {
            let mut retail_total = 0.0;
            let mut retail_weighted_cost = 0.0;
            let mut retail_profit = 0.0;
            let mut retail_overhang20 = 0.0;
            let close = bar.close;
            let upper20 = close * 1.20;
            for bucket in buckets.iter() {
                let r = bucket.retail_chip;
                if r <= 0.0 {
                    continue;
                }
                let p = bucket.price();
                retail_total += r;
                retail_weighted_cost += p * r;
                if p <= close {
                    retail_profit += r;
                } else if p <= upper20 {
                    retail_overhang20 += r;
                }
            }
            if config.uses_retail_cost_history {
                let rac = if retail_total > EPS {
                    retail_weighted_cost / retail_total
                } else {
                    0.0
                };
                features
                    .retail_cost_history
                    .push((bar.trade_date.clone(), rac));
                trim_history(&mut features.retail_cost_history);
            }
            if config.uses_retail_profit_history {
                let profit_ratio = if retail_total > EPS {
                    (retail_profit / retail_total) * 100.0
                } else {
                    0.0
                };
                features
                    .retail_profit_ratio_history
                    .push((bar.trade_date.clone(), profit_ratio));
                trim_history(&mut features.retail_profit_ratio_history);
            }
            if config.uses_retail_overhang20_history {
                features
                    .retail_overhang20_history
                    .push((bar.trade_date.clone(), retail_overhang20));
                trim_history(&mut features.retail_overhang20_history);
            }
        }
        if config.uses_retail_recent10_history {
            let (quantity, _) = features
                .holder_ages
                .as_ref()
                .ok_or("近期散户筹码缺少年龄账本")?
                .recent_holder_position(1, day, 10);
            features
                .retail_recent10_total_history
                .push((bar.trade_date.clone(), quantity));
            trim_history(&mut features.retail_recent10_total_history);
        }
        if config.uses_retail_sold_ratio_history {
            let sold_ratio = if bar.model_turnover_rate > EPS {
                (flow.retail_sold / bar.model_turnover_rate) * 100.0
            } else {
                0.0
            };
            features
                .retail_sold_ratio_history
                .push((bar.trade_date.clone(), sold_ratio));
            trim_history(&mut features.retail_sold_ratio_history);
        }
        Ok(flow)
    }
}

#[cfg(test)]
mod tests {
    use super::super::{
        ChenChipConfig, ChipChangeConfig,
        compute_chen_chip_snapshots_from_initial_bins_with_compiled_config_with_features,
        compute_chen_chip_snapshots_with_compiled_config_with_features,
        test_support::{assert_close, sample_row_data},
    };
    use super::*;

    #[test]
    fn cost_injection_is_lagged_history_and_resumes_continuously() {
        let text = r#"
version=5
sell_fallback="proportional"
[[strategy]]
name="main sell"
holder="main"
direction="sell"
when="C>0"
bias=1.0
[[strategy]]
name="retail buy"
holder="retail"
direction="buy"
when="C>0"
bias=1.0
[[strategy]]
name="first quote has no cost"
holder="main"
direction="buy"
when="ISVALID(MA(CYQ_MAC,2))=0"
bias=1.0
[[strategy]]
name="previous quote cost"
holder="main"
direction="buy"
when="cyq_mac>=9.8 AND cyq_mac<=10.2 AND REF(CYQ_MAC,1)>=9.8 AND COUNT(CYQ_MAC>0,2)=2 AND cyq_main_known>=0.4 AND REF(CYQ_MAIN_KNOWN,1)>=0.4 AND CYQ_MAIN_RECENT20>=0.4 AND CYQ_MAIN_RECENT20_COST>=9.8 AND REF(CYQ_MAIN_RECENT20_COST,1)<=10.2"
bias=3.0
"#;
        let config = ChipChangeConfig::from_toml_str(text)
            .unwrap()
            .compile()
            .unwrap();
        assert!(!super::super::collect_chen_chip_runtime_keys(&config).contains("CYQ_MAC"));
        assert!(!super::super::collect_chen_chip_runtime_keys(&config).contains("CYQ_MAIN_KNOWN"));
        let mut row_clean = sample_row_data();
        let mut tor = vec![Some(10.0); row_clean.trade_dates.len()];
        tor[0] = Some(1.0);
        row_clean.cols.insert("TOR".into(), tor);
        for key in ["O", "H", "L", "C"] {
            row_clean
                .cols
                .insert(key.into(), vec![Some(10.0); row_clean.trade_dates.len()]);
        }
        // An externally supplied old/today cost must not replace the injected lag.
        let mut row = row_clean.clone();
        row.cols
            .insert("CYQ_MAC".into(), vec![Some(999.0); row.trade_dates.len()]);
        let compute = ChenChipConfig {
            warmup_days: 0,
            bucket_pct: 1.0,
        };
        let mut state = ChenChipFeatureState::default();
        let full = compute_chen_chip_snapshots_with_compiled_config_with_features(
            &row,
            &row.trade_dates[0],
            &config,
            compute,
            &mut state,
        )
        .unwrap();
        let clean = compute_chen_chip_snapshots_with_compiled_config_with_features(
            &row_clean,
            &row_clean.trade_dates[0],
            &config,
            compute,
            &mut ChenChipFeatureState::default(),
        )
        .unwrap();
        assert_eq!(
            serde_json::to_string(&full).unwrap(),
            serde_json::to_string(&clean).unwrap()
        );
        // Day 0 has known main < 3%, so main_avg_cost/profit/trapped ratios and main_cost_gap are None.
        // Day 1 builds known main >= 3%; from Day 3 onward two consecutive valid lagged CYQ_MAC
        // values exist and raise main buy share above the 50/50 split on Day 0..2.
        assert!(full[0].main_avg_cost.is_none());
        assert!(full[0].main_profit_ratio.is_none());
        assert!(full[0].main_trapped_ratio.is_none());
        assert!(full[0].main_cost_gap.is_none());
        assert!(full[1].main_avg_cost.unwrap() > 0.0);
        assert_close(
            full[1].main_profit_ratio.unwrap() + full[1].main_trapped_ratio.unwrap(),
            1.0,
        );
        assert!(full[1].main_cost_gap.is_some());
        let buy_share = |idx: usize| {
            let flow = full[idx].flow.as_ref().unwrap();
            flow.main_bought / (flow.main_bought + flow.retail_bought)
        };
        assert_close(buy_share(0), 0.5);
        assert_close(buy_share(1), 0.5);
        assert_close(buy_share(2), 0.5);
        assert!(buy_share(3) > 0.5 + 1e-4);
        for snapshot in &full {
            assert_close(snapshot.total_chips, 100.0);
            assert_close(
                snapshot.main_known_total.unwrap(),
                snapshot.main_total - snapshot.origin.unwrap().initial_main,
            );
        }
        let mut prefix = row.clone();
        prefix.trade_dates.truncate(2);
        for values in prefix.cols.values_mut() {
            values.truncate(2);
        }
        let mut prefix_state = ChenChipFeatureState::default();
        let first = compute_chen_chip_snapshots_with_compiled_config_with_features(
            &prefix,
            &row.trade_dates[0],
            &config,
            compute,
            &mut prefix_state,
        )
        .unwrap();
        let mut restored =
            serde_json::from_str(&serde_json::to_string(&prefix_state).unwrap()).unwrap();
        let tail =
            compute_chen_chip_snapshots_from_initial_bins_with_compiled_config_with_features(
                &row,
                &row.trade_dates[2],
                &first[1].bins,
                &[],
                &config,
                compute,
                &mut restored,
            )
            .unwrap();
        for (expected, actual) in full[2..].iter().zip(tail) {
            assert_close(expected.main_total, actual.main_total);
            assert_close(
                expected.main_avg_cost.unwrap(),
                actual.main_avg_cost.unwrap(),
            );
        }
    }

    #[test]
    fn preference_ledger_freezes_pretrade_inventory_and_settles_t1_books() {
        let config = ChipChangeConfig::from_toml_str(
            r#"
version=5
sell_fallback="proportional"
[[strategy]]
name="卖出昨日主力"
holder="main"
direction="sell"
when="1"
bias = 1.0
[[strategy]]
name="读取交易前库存"
holder="main"
direction="buy"
when="MAIN_CHIP_TOTAL=50 AND RETAIL_CHIP_TOTAL=50 AND MAIN_CHIP_RATIO=0.5"
bias = 0.25
"#,
        )
        .unwrap()
        .compile()
        .unwrap();
        let mut row = sample_row_data();
        row.cols
            .insert("TOR".into(), vec![Some(100.0); row.trade_dates.len()]);
        let mut state = ChenChipFeatureState::default();
        let compute = ChenChipConfig {
            warmup_days: 0,
            bucket_pct: 5.0,
        };
        let full = compute_chen_chip_snapshots_with_compiled_config_with_features(
            &row,
            &row.trade_dates[0],
            &config,
            compute,
            &mut state,
        )
        .unwrap();
        let turnover = super::super::CHEN_NORMAL_TURNOVER;
        let flow = full[0].flow.as_ref().unwrap();
        assert_close(flow.main_sold, turnover);
        assert_close(flow.main_bought, turnover);
        assert_close(flow.rule_sold, turnover);
        assert_close(flow.fallback_sold, 0.0);
        assert_close(full[0].main_total, 50.0);
        assert_close(full[1].flow.as_ref().unwrap().main_sold, turnover);
        for snapshot in &full {
            assert_close(snapshot.total_chips, 100.0);
            let origin = snapshot.origin.unwrap();
            assert!(origin.initial_main + origin.initial_retail > 0.0);
            assert!(origin.initial_main + origin.initial_retail <= 100.0 - turnover + 1e-8);
            let flow = snapshot.flow.as_ref().unwrap();
            assert_close(flow.main_sold + flow.retail_sold, turnover);
            assert_close(flow.main_bought + flow.retail_bought, turnover);
            assert!(snapshot.age_summary.as_ref().unwrap().initial_pct > 0.0);
            assert!(snapshot.age_summary.as_ref().unwrap().initial_pct <= 100.0 - turnover + 1e-8);
        }
        state
            .validate(
                full.last().unwrap().trade_date.as_deref().unwrap(),
                &full.last().unwrap().bins,
            )
            .unwrap();
        let mut prefix = row.clone();
        prefix.trade_dates.truncate(1);
        for values in prefix.cols.values_mut() {
            values.truncate(1);
        }
        let mut prefix_state = ChenChipFeatureState::default();
        let first = compute_chen_chip_snapshots_with_compiled_config_with_features(
            &prefix,
            &row.trade_dates[0],
            &config,
            compute,
            &mut prefix_state,
        )
        .unwrap();
        let mut restored =
            serde_json::from_str(&serde_json::to_string(&prefix_state).unwrap()).unwrap();
        let tail =
            compute_chen_chip_snapshots_from_initial_bins_with_compiled_config_with_features(
                &row,
                &row.trade_dates[1],
                &first[0].bins,
                &[],
                &config,
                compute,
                &mut restored,
            )
            .unwrap();
        for (expected, actual) in full[1..].iter().zip(&tail) {
            assert_close(expected.main_total, actual.main_total);
            assert_close(
                expected.flow.as_ref().unwrap().main_sold,
                actual.flow.as_ref().unwrap().main_sold,
            );
            assert_eq!(expected.holder_age_pcts, actual.holder_age_pcts);
        }
    }

    #[test]
    fn retail_opponent_history_is_lagged_and_resumes_continuously() {
        let text = r#"
version=5
sell_fallback="proportional"
[[strategy]]
name="retail sell"
holder="retail"
direction="sell"
when="C>0"
bias=1.0
[[strategy]]
name="main buy on opponent"
holder="main"
direction="buy"
when="CYQ_RAC>0 AND REF(CYQ_RAC,1)>0 AND CYQ_R_PROFIT>=0 AND CYQ_R_OVERHANG20>=0 AND CYQ_R_RECENT10>=0 AND CYQ_R_SOLD_RATIO>=0"
bias=2.0
[[strategy]]
name="retail buy"
holder="retail"
direction="buy"
when="C>0"
bias=1.0
"#;
        let config = ChipChangeConfig::from_toml_str(text)
            .unwrap()
            .compile()
            .unwrap();
        let row = sample_row_data();
        let n = row.trade_dates.len();
        let compute = ChenChipConfig {
            warmup_days: 0,
            bucket_pct: 5.0,
        };
        let mut full_state = ChenChipFeatureState::default();
        let full = compute_chen_chip_snapshots_with_compiled_config_with_features(
            &row,
            &row.trade_dates[0],
            &config,
            compute,
            &mut full_state,
        )
        .unwrap();
        assert_eq!(full_state.retail_cost_history.len(), n);
        assert_eq!(full_state.retail_profit_ratio_history.len(), n);
        assert_eq!(full_state.retail_overhang20_history.len(), n);
        assert_eq!(full_state.retail_recent10_total_history.len(), n);
        assert_eq!(full_state.retail_sold_ratio_history.len(), n);

        let mut prefix = row.clone();
        prefix.trade_dates.truncate(2);
        for values in prefix.cols.values_mut() {
            values.truncate(2);
        }
        let mut prefix_state = ChenChipFeatureState::default();
        let head = compute_chen_chip_snapshots_with_compiled_config_with_features(
            &prefix,
            &row.trade_dates[0],
            &config,
            compute,
            &mut prefix_state,
        )
        .unwrap();
        let encoded =
            crate::data::cyq_chen_data::encode_cyq_chen_checkpoint_state(&prefix_state).unwrap();
        let encoded_bins =
            crate::data::cyq_chen_data::encode_cyq_chen_checkpoint_bins(&head[1].bins).unwrap();
        let (decoded_bins, mut restored) = crate::data::cyq_chen_data::decode_cyq_chen_checkpoint(
            &row.trade_dates[1],
            &encoded_bins,
            Some(&encoded),
        )
        .unwrap();
        let tail =
            compute_chen_chip_snapshots_from_initial_bins_with_compiled_config_with_features(
                &row,
                &row.trade_dates[2],
                &decoded_bins,
                &[],
                &config,
                compute,
                &mut restored,
            )
            .unwrap();
        for (expected, actual) in full[2..].iter().zip(&tail) {
            assert_close(expected.main_total, actual.main_total);
            assert_close(
                expected.flow.as_ref().unwrap().main_bought,
                actual.flow.as_ref().unwrap().main_bought,
            );
        }
    }
}
