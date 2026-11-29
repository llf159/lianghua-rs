//! One settlement entry for full replay and checkpoint continuation.
//! Every rule sees the pre-trade inventory; only yesterday's inventory is sold.
use super::buckets::{normalize_buckets, sanitize_buckets};
use super::simulate::{
    SellBiasHistory, apply_buy_for_day, apply_sell_for_day, holder_chip_totals, set_num_with_alias,
    write_main_ratio_for_day,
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
    ) -> Result<ChenChipFlow, String> {
        let bar = bars[index].as_ref().ok_or("结算日缺少有效报价")?;
        features.align(buckets)?;
        if features.holder_ages.is_none() && features.observed_days > 0 {
            return Err("V5检查点缺少主散年龄账本，须重建筹码".into());
        }
        let day = features.observed_days + 1;
        let ages = features.holder_ages.get_or_insert_with(Default::default);
        ages.align(buckets, day)?;
        ages.inject(sell_runtime, day, None, &config.age_keys);
        ages.inject(buy_runtime, day, None, &config.age_keys);
        let (main_before, retail_before) = holder_chip_totals(buckets);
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
            bar.turnover_rate,
            point_rates,
            Some((ages, day)),
        )?;
        sanitize_buckets(buckets)?;
        ages.update(buckets, day, false)?;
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
            bar.turnover_rate,
        )?;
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
        let flow = ChenChipFlow {
            rule_sold,
            fallback_sold,
            main_sold: (main_before - main_after_sell).max(0.0),
            retail_sold: (bar.turnover_rate - main_before + main_after_sell).max(0.0),
            main_bought: (main_after_buy - main_after_sell).max(0.0),
            retail_bought: (bar.turnover_rate - main_after_buy + main_after_sell).max(0.0),
        };
        if (flow.main_sold + flow.retail_sold - bar.turnover_rate).abs() > EPS
            || (flow.main_bought + flow.retail_bought - bar.turnover_rate).abs() > EPS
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
    fn preference_ledger_freezes_pretrade_inventory_and_settles_t1_books() {
        let config = ChipChangeConfig::from_toml_str(
            r#"
version=5
sell_fallback="proportional"
[[strategy]]
name="卖出昨日主力"
holder="main"
direction="sell"
when="C>0"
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
        let flow = full[0].flow.as_ref().unwrap();
        assert_close(flow.main_sold, 50.0);
        assert_close(flow.main_bought, 100.0);
        assert_close(flow.rule_sold, 50.0);
        assert_close(flow.fallback_sold, 50.0);
        assert_close(full[0].main_total, 100.0);
        assert_close(full[1].flow.as_ref().unwrap().main_sold, 100.0);
        for snapshot in &full {
            assert_close(snapshot.total_chips, 100.0);
            let origin = snapshot.origin.unwrap();
            assert_close(origin.initial_main + origin.initial_retail, 0.0);
            assert_close(snapshot.age_summary.as_ref().unwrap().initial_pct, 0.0);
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
