use crate::data::cyq_chen::config::round_ratio;
use crate::data::cyq_chen::{
    ChenChipBar, ChenChipBin, ChenChipPercentRange, ChenChipSnapshot, ChipBucket, ChipHolder, EPS,
    SellEntry,
};

pub(super) fn holder_chip_entries(buckets: &[ChipBucket], holder: ChipHolder) -> Vec<SellEntry> {
    buckets
        .iter()
        .enumerate()
        .filter_map(|(bucket_index, bucket)| {
            let chip = bucket.chip(holder);
            if chip > EPS {
                Some(SellEntry {
                    bucket_index,
                    holder,
                    weight: chip,
                })
            } else {
                None
            }
        })
        .collect()
}

pub(super) fn apply_weighted_sell(
    buckets: &mut [ChipBucket],
    mut active: Vec<SellEntry>,
    amount: f64,
) -> Result<f64, String> {
    if amount <= EPS || active.is_empty() {
        return Ok(amount.max(0.0));
    }

    active.retain(|entry| entry.weight.is_finite() && entry.weight > EPS);
    let mut remaining = amount;

    while remaining > EPS && !active.is_empty() {
        let total_weight = active.iter().map(|entry| entry.weight).sum::<f64>();
        if !total_weight.is_finite() {
            return Err("卖出倾向权重出现非有限数值".to_string());
        }
        if total_weight <= EPS {
            break;
        }

        let mut write_idx = 0usize;
        let mut removed = 0.0;

        for read_idx in 0..active.len() {
            let entry = active[read_idx].clone();
            let available = buckets[entry.bucket_index].chip(entry.holder);
            if available <= EPS {
                continue;
            }

            let target = remaining * entry.weight / total_weight;
            let sell_amount = target.min(available);
            // EPS bounds the total remainder, not each bucket's share of it.
            // Dropping small allocations can leave their sum above EPS forever.
            if sell_amount > 0.0 {
                buckets[entry.bucket_index].apply_trade(entry.holder, -sell_amount)?;
                removed += sell_amount;
            }

            if available - sell_amount > EPS {
                active[write_idx] = entry;
                write_idx += 1;
            }
        }
        active.truncate(write_idx);

        if removed <= 0.0 {
            break;
        }
        remaining = (remaining - removed).max(0.0);
    }

    Ok(remaining)
}

pub(super) fn apply_weighted_sell_groups(
    groups: &mut [[f64; 2]],
    active: &mut Vec<SellEntry>,
    amount: f64,
) -> Result<f64, String> {
    if amount <= EPS || active.is_empty() {
        return Ok(amount.max(0.0));
    }

    let mut remaining = amount;
    let mut first_pass = true;

    while remaining > EPS && !active.is_empty() {
        let mut total_weight = 0.0;
        for entry in active.iter() {
            total_weight += entry.weight;
        }
        if !total_weight.is_finite() {
            return Err("卖出倾向权重出现非有限数值".to_string());
        }
        if total_weight <= EPS {
            break;
        }

        let scale = remaining / total_weight;
        if first_pass {
            // Fast path for the common case where no group is capped: single scan, zero compaction.
            let mut any_capped = false;
            for entry in active.iter() {
                let holder = usize::from(entry.holder == ChipHolder::Retail);
                let available = groups[entry.bucket_index][holder];
                if entry.weight * scale >= available - EPS {
                    any_capped = true;
                    break;
                }
            }
            if !any_capped {
                for entry in active.iter() {
                    let holder = usize::from(entry.holder == ChipHolder::Retail);
                    let sell_amount = entry.weight * scale;
                    groups[entry.bucket_index][holder] -= sell_amount;
                }
                return Ok(0.0);
            }
            first_pass = false;
        }

        let mut write_idx = 0usize;
        let mut removed = 0.0;

        for read_idx in 0..active.len() {
            let entry = active[read_idx].clone();
            if !entry.weight.is_finite() || entry.weight <= EPS {
                continue;
            }
            let holder = usize::from(entry.holder == ChipHolder::Retail);
            let available = groups[entry.bucket_index][holder];
            if available <= EPS {
                continue;
            }

            let target = entry.weight * scale;
            let sell_amount = target.min(available);
            if sell_amount > 0.0 {
                groups[entry.bucket_index][holder] = (available - sell_amount).max(0.0);
                removed += sell_amount;
            }

            if available - sell_amount > EPS {
                active[write_idx] = entry;
                write_idx += 1;
            }
        }
        active.truncate(write_idx);

        if removed <= 0.0 {
            break;
        }
        remaining = (remaining - removed).max(0.0);
    }

    Ok(remaining)
}

pub(super) fn find_bucket_containing_price(buckets: &[ChipBucket], price: f64) -> Option<usize> {
    buckets
        .iter()
        .position(|bucket| bucket.price_low <= price + EPS && price <= bucket.price_high + EPS)
}

pub(super) fn nearest_bucket_index(buckets: &[ChipBucket], price: f64) -> usize {
    let mut best_index = 0usize;
    let mut best_distance = f64::INFINITY;
    for (index, bucket) in buckets.iter().enumerate() {
        let distance = (bucket.price() - price).abs();
        if distance < best_distance {
            best_distance = distance;
            best_index = index;
        }
    }
    best_index
}

pub(super) fn sanitize_buckets(buckets: &mut [ChipBucket]) -> Result<(), String> {
    for bucket in buckets {
        if !bucket.price_low.is_finite()
            || !bucket.price_high.is_finite()
            || !bucket.main_chip.is_finite()
            || !bucket.retail_chip.is_finite()
        {
            return Err("筹码分桶出现非有限数值".to_string());
        }
        if bucket.main_chip.abs() <= EPS {
            bucket.main_chip = 0.0;
        }
        if bucket.retail_chip.abs() <= EPS {
            bucket.retail_chip = 0.0;
        }
        if bucket.main_chip < -EPS || bucket.retail_chip < -EPS {
            return Err("筹码分桶出现负筹码".to_string());
        }
        if let Some(origin) = &mut bucket.origin {
            origin.validate(bucket.main_chip, bucket.retail_chip)?;
            if bucket.main_chip == 0.0 {
                origin.initial_main = 0.0;
            }
            if bucket.retail_chip == 0.0 {
                origin.initial_retail = 0.0;
            }
        } else if bucket.total_chip() == 0.0 {
            // Once legacy inventory is exhausted, subsequent buys have a known origin.
            bucket.origin = Some(Default::default());
        }
    }
    Ok(())
}

pub(super) fn normalize_buckets(buckets: &mut [ChipBucket]) -> Result<(), String> {
    sanitize_buckets(buckets)?;
    let total = buckets.iter().map(ChipBucket::total_chip).sum::<f64>();
    if !total.is_finite() {
        return Err("筹码总量出现非有限数值".to_string());
    }
    if total <= EPS {
        return Err("筹码总量为0，无法归一化".to_string());
    }

    let scale = 100.0 / total;
    for bucket in buckets.iter_mut() {
        bucket.main_chip *= scale;
        bucket.retail_chip *= scale;
        if let Some(origin) = &mut bucket.origin {
            origin.initial_main *= scale;
            origin.initial_retail *= scale;
        }
    }
    sanitize_buckets(buckets)?;
    Ok(())
}

pub(super) fn build_percent_range_pair(
    buckets: &[ChipBucket],
    total_chips: f64,
) -> (ChenChipPercentRange, ChenChipPercentRange) {
    let make_range = |percent: f64, low: f64, high: f64| {
        let concentration = if (low + high).abs() < EPS {
            0.0
        } else {
            (high - low) / (low + high)
        };
        ChenChipPercentRange {
            percent,
            price_low: low,
            price_high: high,
            concentration: round_ratio(concentration),
        }
    };
    if total_chips <= EPS || buckets.is_empty() {
        return (make_range(0.7, 0.0, 0.0), make_range(0.9, 0.0, 0.0));
    }
    let last_price = buckets.last().map(ChipBucket::price).unwrap_or(0.0);
    let t90_low = total_chips * 0.05;
    let t70_low = total_chips * 0.15;
    let t70_high = total_chips * 0.85;
    let t90_high = total_chips * 0.95;
    let mut p90_low = None;
    let mut p70_low = None;
    let mut p70_high = None;
    let mut p90_high = None;
    let mut sum = 0.0;
    for bucket in buckets {
        let next = sum + bucket.total_chip();
        let price = bucket.price();
        if p90_low.is_none() && next > t90_low {
            p90_low = Some(price);
        }
        if p70_low.is_none() && next > t70_low {
            p70_low = Some(price);
        }
        if p70_high.is_none() && next > t70_high {
            p70_high = Some(price);
        }
        if p90_high.is_none() && next > t90_high {
            p90_high = Some(price);
            break;
        }
        sum = next;
    }
    (
        make_range(
            0.7,
            p70_low.unwrap_or(last_price),
            p70_high.unwrap_or(last_price),
        ),
        make_range(
            0.9,
            p90_low.unwrap_or(last_price),
            p90_high.unwrap_or(last_price),
        ),
    )
}

pub(super) fn build_snapshot(
    bar: &ChenChipBar,
    buckets: &[ChipBucket],
) -> Result<ChenChipSnapshot, String> {
    build_snapshot_with_bins(bar, buckets, true)
}

pub(super) fn build_snapshot_with_bins(
    bar: &ChenChipBar,
    buckets: &[ChipBucket],
    include_bins: bool,
) -> Result<ChenChipSnapshot, String> {
    let min_price = buckets
        .first()
        .map(|bucket| bucket.price_low)
        .ok_or_else(|| "价格分桶为空，无法输出快照".to_string())?;
    let max_price = buckets
        .last()
        .map(|bucket| bucket.price_high)
        .ok_or_else(|| "价格分桶为空，无法输出快照".to_string())?;

    let mut bins = if include_bins {
        Vec::with_capacity(buckets.len())
    } else {
        Vec::new()
    };
    let close_valid = bar.close > EPS && bar.close.is_finite();
    let profit_limit = bar.close + EPS;

    let mut main_total = 0.0;
    let mut main_known_total_raw = 0.0;
    let mut retail_total = 0.0;
    let mut profit_chips = 0.0;
    let mut main_profit_chips = 0.0;
    let mut main_weighted_cost = 0.0;
    let mut upper_burden = 0.0;
    let mut upper_main_burden_sum = 0.0;
    let mut upper_retail_burden_sum = 0.0;
    let mut best_peak_chip = f64::NEG_INFINITY;
    let mut chip_peak_price = 0.0;
    let mut has_peak = false;
    let mut origin_acc = Some(super::ChenChipOrigin::default());

    for (index, bucket) in buckets.iter().enumerate() {
        let price = bucket.price();
        let total_chip = bucket.total_chip();
        let known_main = match bucket.origin {
            Some(orig) => (bucket.main_chip - orig.initial_main).max(0.0),
            None => bucket.main_chip,
        };
        if include_bins {
            bins.push(ChenChipBin {
                origin: bucket.origin,
                index,
                price: finite_value(price)?,
                price_low: finite_value(bucket.price_low)?,
                price_high: finite_value(bucket.price_high)?,
                main_chip: finite_value(bucket.main_chip)?,
                retail_chip: finite_value(bucket.retail_chip)?,
                total_chip: finite_value(total_chip)?,
            });
        }
        main_total += bucket.main_chip;
        main_known_total_raw += known_main;
        retail_total += bucket.retail_chip;
        main_weighted_cost += price * known_main;
        if price <= profit_limit {
            profit_chips += total_chip;
            main_profit_chips += known_main;
        } else if close_valid && price <= bar.close * 1.30 + EPS {
            upper_burden += total_chip;
            upper_main_burden_sum += known_main;
            upper_retail_burden_sum += (total_chip - known_main).max(0.0);
        }
        if !has_peak
            || total_chip > best_peak_chip + EPS
            || ((total_chip - best_peak_chip).abs() <= EPS && price < chip_peak_price)
        {
            has_peak = true;
            best_peak_chip = total_chip;
            chip_peak_price = price;
        }
        if let Some(acc) = origin_acc.as_mut() {
            if let Some(orig) = bucket.origin {
                acc.initial_main += orig.initial_main;
                acc.initial_retail += orig.initial_retail;
            } else {
                origin_acc = None;
            }
        }
    }

    let total_chips = main_total + retail_total;
    let total_profit_ratio = if total_chips <= EPS {
        0.0
    } else {
        profit_chips / total_chips
    };
    let total_trapped_ratio = if total_chips <= EPS {
        0.0
    } else {
        1.0 - total_profit_ratio
    };
    let main_profit_ratio = if main_known_total_raw >= 3.0 {
        Some(finite_value(round_ratio(
            main_profit_chips / main_known_total_raw,
        ))?)
    } else {
        None
    };
    let main_trapped_ratio = main_profit_ratio
        .map(|profit| finite_value(round_ratio(1.0 - profit)))
        .transpose()?;
    let main_avg_cost = if main_known_total_raw >= 3.0 {
        Some(finite_value(main_weighted_cost / main_known_total_raw)?)
    } else {
        None
    };
    let main_known_total = origin_acc
        .map(|origin| finite_value((main_total - origin.initial_main).max(0.0)))
        .transpose()?;
    let main_cost_gap = match main_avg_cost {
        Some(cost) if cost > EPS && bar.close.is_finite() => {
            Some(finite_value(100.0 * (bar.close / cost - 1.0))?)
        }
        _ => None,
    };
    let upper_cost_burden = if close_valid {
        Some(finite_value(upper_burden)?)
    } else {
        None
    };
    let upper_main_burden = if close_valid {
        Some(finite_value(upper_main_burden_sum)?)
    } else {
        None
    };
    let upper_retail_burden = if close_valid {
        Some(finite_value(upper_retail_burden_sum)?)
    } else {
        None
    };
    let (percent_70, percent_90) = build_percent_range_pair(buckets, total_chips);

    Ok(ChenChipSnapshot {
        origin: origin_acc,
        flow: None,
        trap_coef: None,
        real_loss20: None,
        feature_version: None,
        age_summary: None,
        holder_age_pcts: None,
        feature_days: None,
        unknown_trapped: None,
        trade_date: Some(bar.trade_date.clone()),
        close: finite_value(bar.close)?,
        min_price: finite_value(min_price)?,
        max_price: finite_value(max_price)?,
        main_total: finite_value(main_total)?,
        retail_total: finite_value(retail_total)?,
        total_chips: finite_value(total_chips)?,
        total_profit_ratio: finite_value(round_ratio(total_profit_ratio))?,
        total_trapped_ratio: finite_value(round_ratio(total_trapped_ratio))?,
        main_profit_ratio,
        main_trapped_ratio,
        main_avg_cost,
        main_known_total,
        main_cost_gap,
        upper_cost_burden,
        upper_main_burden,
        upper_retail_burden,
        chip_peak_price: finite_value(chip_peak_price)?,
        percent_70,
        percent_90,
        bins,
    })
}

pub(super) fn finite_value(value: f64) -> Result<f64, String> {
    if !value.is_finite() {
        return Err("输出快照出现非有限数值".to_string());
    }
    if value.abs() <= EPS {
        Ok(0.0)
    } else {
        Ok(value)
    }
}

impl ChipBucket {
    pub(super) fn apply_trade(&mut self, holder: ChipHolder, delta: f64) -> Result<(), String> {
        let before = self.chip(holder);
        if !delta.is_finite() || before + delta < -EPS {
            return Err("筹码交易超过可卖库存或金额非法".into());
        }
        if delta < 0.0 {
            let survival = if before > EPS {
                ((before + delta) / before).clamp(0.0, 1.0)
            } else {
                0.0
            };
            if let Some(origin) = &mut self.origin {
                match holder {
                    ChipHolder::Main => origin.initial_main *= survival,
                    ChipHolder::Retail => origin.initial_retail *= survival,
                }
            }
        }
        *self.chip_mut(holder) = (before + delta).max(0.0);
        Ok(())
    }

    pub(super) fn price(&self) -> f64 {
        (self.price_low + self.price_high) / 2.0
    }

    pub(super) fn total_chip(&self) -> f64 {
        self.main_chip + self.retail_chip
    }

    fn chip(&self, holder: ChipHolder) -> f64 {
        match holder {
            ChipHolder::Main => self.main_chip,
            ChipHolder::Retail => self.retail_chip,
        }
    }

    fn chip_mut(&mut self, holder: ChipHolder) -> &mut f64 {
        match holder {
            ChipHolder::Main => &mut self.main_chip,
            ChipHolder::Retail => &mut self.retail_chip,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{apply_weighted_sell, holder_chip_entries};
    use crate::data::RowData;
    use crate::data::cyq_chen::ChenChipBar;
    use crate::data::cyq_chen::ChipBucket;
    use crate::data::cyq_chen::ChipChangeConfig;
    use crate::data::cyq_chen::simulate::apply_sell_for_day;
    use crate::data::cyq_chen::test_support::*;
    use crate::data::runtime::row_into_rt;
    use std::collections::HashMap;
    use std::sync::Arc;

    #[test]
    fn weighted_sell_keeps_sub_epsilon_allocations() {
        for amount in [super::EPS * 2.0, 1.0, 100.0, 101.0] {
            let mut buckets = (0..4)
                .map(|_| ChipBucket {
                    price_low: 9.0,
                    price_high: 10.0,
                    main_chip: 25.0,
                    retail_chip: 0.0,
                    origin: Some(super::super::ChenChipOrigin {
                        initial_main: 25.0,
                        initial_retail: 0.0,
                    }),
                    rateo: None,
                    rateh: None,
                    ratel: None,
                    ratec: None,
                    sell_bias: None,
                })
                .collect::<Vec<_>>();
            let entries = holder_chip_entries(&buckets, super::ChipHolder::Main);
            let remaining = apply_weighted_sell(&mut buckets, entries, amount).unwrap();
            assert!((remaining - (amount - 100.0).max(0.0)).abs() < super::EPS * 0.01);
            for bucket in buckets {
                let expected = 25.0 - amount.min(100.0) / 4.0;
                assert!((bucket.main_chip - expected).abs() < super::EPS * 0.01);
                assert!((bucket.origin.unwrap().initial_main - expected).abs() < super::EPS * 0.01);
            }
        }
    }

    #[test]
    fn sell_shortfall_uses_retail_trapped_chips_before_other_fallbacks() {
        let chip_config = ChipChangeConfig::from_toml_str(
            r#"
    version = 5
    sell_fallback="retail_first"

[[strategy]]
    name = "main sell"
    holder = "main"
    direction = "sell"
    when = "C > 0"
    bias = 1.0
    "#,
        )
        .expect("config should parse")
        .compile()
        .expect("config should compile");
        let row_data = RowData {
            trade_dates: vec!["20240102".to_string()],
            cols: HashMap::from([
                ("O".to_string(), vec![Some(10.0)]),
                ("H".to_string(), vec![Some(10.2)]),
                ("L".to_string(), vec![Some(9.8)]),
                ("C".to_string(), vec![Some(10.0)]),
                ("TOR".to_string(), vec![Some(1.0)]),
            ]),
        };
        let bars = vec![Some(ChenChipBar {
            trade_date: "20240102".to_string(),
            open: 10.0,
            high: 10.2,
            low: 9.8,
            close: 10.0,
            turnover_rate: 1.0,
            model_turnover_rate: 1.0,
        })];
        let mut base_runtime = row_into_rt(row_data).expect("runtime should build");
        crate::data::cyq_chen::simulate::inject_strategy_expression_caches(
            &mut base_runtime,
            &chip_config,
            crate::data::cyq_chen::ChipDirection::Sell,
        )
        .expect("prepare sell conditions");
        let main_ratio_history = vec![Arc::new(vec![Some(0.0)]), Arc::new(vec![Some(0.0)])];
        let mut buckets = vec![
            ChipBucket {
                price_low: 9.0,
                price_high: 10.0,
                main_chip: 0.1,
                retail_chip: 10.0,

                origin: None,
                rateo: None,
                rateh: None,
                ratel: None,
                ratec: None,
                sell_bias: None,
            },
            ChipBucket {
                price_low: 10.0,
                price_high: 11.0,
                main_chip: 0.1,
                retail_chip: 10.0,

                origin: None,
                rateo: None,
                rateh: None,
                ratel: None,
                ratec: None,
                sell_bias: None,
            },
        ];

        apply_sell_for_day(
            &mut buckets,
            &bars,
            &mut base_runtime,
            &chip_config,
            &main_ratio_history,
            &mut crate::data::cyq_chen::simulate::SellScratch::default(),
            0,
            1.0,
            true,
            None,
            None,
        )
        .expect("sell should apply");

        assert_close(buckets[0].main_chip, 0.0);
        assert_close(buckets[1].main_chip, 0.0);
        assert_close(buckets[0].retail_chip, 10.0);
        assert_close(buckets[1].retail_chip, 9.2);
    }
}
