//! One settlement entry for full replay and checkpoint continuation.
//! Every rule sees the pre-trade inventory; only yesterday's inventory is sold.
use super::buckets::{normalize_buckets, sanitize_buckets};
use super::simulate::{
    SellBiasHistory, apply_buy_for_day, apply_sell_for_day, holder_chip_totals,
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
    main_cost_series: Arc<Vec<Option<f64>>>,
    main_known_series: Arc<Vec<Option<f64>>>,
    main_recent20_total_series: Arc<Vec<Option<f64>>>,
    main_recent20_cost_series: Arc<Vec<Option<f64>>>,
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
        sell_bias_cache: &mut HashMap<(u64, u64), SellBiasHistory>,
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
        for (enabled, key, alias, history, series) in [
            (
                config.uses_main_cost_history,
                "CYQ_MAC",
                "cyq_mac",
                &features.main_cost_history,
                &mut self.main_cost_series,
            ),
            (
                config.uses_main_known_history,
                "CYQ_MAIN_KNOWN",
                "cyq_main_known",
                &features.main_known_history,
                &mut self.main_known_series,
            ),
            (
                config.uses_main_recent20_history,
                "CYQ_MAIN_RECENT20",
                "cyq_main_recent20",
                &features.main_recent20_total_history,
                &mut self.main_recent20_total_series,
            ),
            (
                config.uses_main_recent20_history,
                "CYQ_MAIN_RECENT20_COST",
                "cyq_main_recent20_cost",
                &features.main_recent20_cost_history,
                &mut self.main_recent20_cost_series,
            ),
        ] {
            if !enabled {
                continue;
            }
            if series.is_empty() {
                if history.len() != features.observed_days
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
            sell_bias_cache,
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
        normalize_buckets(buckets)?;
        ages.normalize(buckets);
        features.observe(
            bar,
            buckets,
            &self.before,
            &self.after_sell,
            &self.after_buy,
        )?;
        if config.uses_main_cost_history {
            let main = buckets.iter().map(|bucket| bucket.main_chip).sum::<f64>();
            let cost = if main > EPS {
                buckets
                    .iter()
                    .map(|bucket| bucket.price() * bucket.main_chip)
                    .sum::<f64>()
                    / main
            } else {
                0.0
            };
            features
                .main_cost_history
                .push((bar.trade_date.clone(), cost));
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
            features
                .main_recent20_cost_history
                .push((bar.trade_date.clone(), cost));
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
when="cyq_mac>=9.8 AND cyq_mac<=10.2 AND REF(CYQ_MAC,1)>=9.8 AND COUNT(CYQ_MAC>0,2)=2 AND cyq_main_known>=1.5 AND REF(CYQ_MAIN_KNOWN,1)>=1.5 AND CYQ_MAIN_RECENT20>=1.5 AND CYQ_MAIN_RECENT20_COST>=9.8 AND REF(CYQ_MAIN_RECENT20_COST,1)<=10.2"
bias=3.0
"#;
        let config = ChipChangeConfig::from_toml_str(text)
            .unwrap()
            .compile()
            .unwrap();
        assert!(!super::super::collect_chen_chip_runtime_keys(&config).contains("CYQ_MAC"));
        assert!(!super::super::collect_chen_chip_runtime_keys(&config).contains("CYQ_MAIN_KNOWN"));
        let mut row = sample_row_data();
        row.cols
            .insert("TOR".into(), vec![Some(100.0); row.trade_dates.len()]);
        for key in ["O", "H", "L", "C"] {
            row.cols
                .insert(key.into(), vec![Some(10.0); row.trade_dates.len()]);
        }
        // An externally supplied old/today cost must not replace the injected lag.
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
        for (snapshot, expected) in full.iter().zip([48.5, 47.0, 46.25, 45.5, 44.75]) {
            assert_close(snapshot.main_total, expected);
        }
        for ((_, known), snapshot) in state.main_known_history.iter().zip(&full) {
            assert_close(
                *known,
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
            assert_close(expected.main_avg_cost, actual.main_avg_cost);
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
    fn removed_retail_supply_fields_are_rejected() {
        for field in [
            "RETAIL_KNOWN_TOTAL",
            "RETAIL_KNOWN_OVERHANG5",
            "retail_known_profit20",
        ] {
            for direction in ["buy", "sell"] {
                let text = format!(
                    "version=5\n[[strategy]]\nname='removed'\nholder='main'\ndirection='{direction}'\nwhen='X:={field};X>0'\nbias=1"
                );
                assert!(
                    ChipChangeConfig::from_toml_str(&text)
                        .unwrap_err()
                        .contains("散户供给字段")
                );
            }
        }
    }

    #[test]
    fn preference_rejects_old_protocols_and_removed_rule_fields() {
        let baseline = "version = 5\nsell_fallback = \"proportional\"\nstrategy = []\n";
        for old in [1, 2, 3, 4] {
            assert!(
                ChipChangeConfig::from_toml_str(
                    &baseline.replace("version = 5", &format!("version = {old}"))
                )
                .unwrap_err()
                .contains("仅支持新协议V5")
            );
        }
        let old_effect = baseline.replace("strategy = []", "")
            + "\n[[strategy]]\nname=\"old\"\nholder=\"main\"\ndirection=\"buy\"\nwhen=\"C>0\"\neffect={kind=\"evidence\",value=1.0}\n";
        assert!(ChipChangeConfig::from_toml_str(&old_effect).is_err());
        let old_event = old_effect.replace(
            "effect={kind=\"evidence\",value=1.0}",
            "bias=1.0\nevent={start=\"C>0\",ttl=5}",
        );
        assert!(
            ChipChangeConfig::from_toml_str(&old_event)
                .unwrap_err()
                .contains("event")
        );
    }
}
