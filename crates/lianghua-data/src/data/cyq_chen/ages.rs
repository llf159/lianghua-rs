use super::{ChipBucket, EPS};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, VecDeque};

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub(super) struct HolderAgeState {
    buckets: Vec<HolderAgeBucket>,
    #[serde(default)]
    pub(super) exact_ages: bool,
    #[serde(default)]
    pub(super) age_boundaries: Option<Vec<usize>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
struct HolderAgeBucket {
    low: f64,
    high: f64,
    initial: [f64; 2],
    mature: [f64; 2],
    cohorts: VecDeque<(usize, [f64; 2])>,
    scale: [f64; 2],
    #[serde(skip)]
    cohort_total: Option<[f64; 2]>,
}

impl Default for HolderAgeBucket {
    fn default() -> Self {
        Self {
            low: 0.0,
            high: 0.0,
            initial: [0.0; 2],
            mature: [0.0; 2],
            cohorts: VecDeque::new(),
            scale: [1.0; 2],
            cohort_total: None,
        }
    }
}

impl HolderAgeState {
    pub(super) fn align(&mut self, buckets: &[ChipBucket], day: usize) -> Result<(), String> {
        let same_layout = self.buckets.len() == buckets.len()
            && self.buckets.iter().zip(buckets).all(|(state, bucket)| {
                state.low.to_bits() == bucket.price_low.to_bits()
                    && state.high.to_bits() == bucket.price_high.to_bits()
            });
        if !same_layout {
            let old_len = self.buckets.len();
            let contiguous_offset = if old_len == 0 {
                Some(0)
            } else if old_len <= buckets.len() {
                let first_low = self.buckets[0].low.to_bits();
                let first_high = self.buckets[0].high.to_bits();
                buckets.iter().position(|b| {
                    b.price_low.to_bits() == first_low && b.price_high.to_bits() == first_high
                }).filter(|&offset| {
                    offset + old_len <= buckets.len()
                        && self.buckets.iter().zip(&buckets[offset..offset + old_len]).all(
                            |(s, b)| {
                                s.low.to_bits() == b.price_low.to_bits()
                                    && s.high.to_bits() == b.price_high.to_bits()
                            },
                        )
                })
            } else {
                None
            };
            if let Some(offset) = contiguous_offset {
                let old = std::mem::take(&mut self.buckets);
                let mut rebuilt = Vec::with_capacity(buckets.len());
                for bucket in &buckets[..offset] {
                    rebuilt.push(HolderAgeBucket {
                        low: bucket.price_low,
                        high: bucket.price_high,
                        initial: [bucket.main_chip, bucket.retail_chip],
                        ..Default::default()
                    });
                }
                rebuilt.extend(old);
                for bucket in &buckets[offset + old_len..] {
                    rebuilt.push(HolderAgeBucket {
                        low: bucket.price_low,
                        high: bucket.price_high,
                        initial: [bucket.main_chip, bucket.retail_chip],
                        ..Default::default()
                    });
                }
                self.buckets = rebuilt;
            } else {
                let mut previous = std::mem::take(&mut self.buckets)
                    .into_iter()
                    .map(|b| ((b.low.to_bits(), b.high.to_bits()), b))
                    .collect::<HashMap<_, _>>();
                for bucket in buckets {
                    let state = previous
                        .remove(&(bucket.price_low.to_bits(), bucket.price_high.to_bits()))
                        .unwrap_or_else(|| HolderAgeBucket {
                            low: bucket.price_low,
                            high: bucket.price_high,
                            initial: [bucket.main_chip, bucket.retail_chip],
                            ..Default::default()
                        });
                    self.buckets.push(state);
                }
                if !previous.is_empty() {
                    return Err("持有人年龄账本扩容丢失已有成本桶".into());
                }
            }
        }
        let horizon = if self.exact_ages {
            self.age_boundaries
                .as_ref()
                .and_then(|b| b.last())
                .map(|age| (*age).max(120))
        } else {
            Some(120)
        };
        for state in &mut self.buckets {
            if self.exact_ages && self.age_boundaries.is_none() {
                state.cohorts.retain(|(_, q)| q[0] > 0.0 || q[1] > 0.0);
            }
            state.cohort_total.get_or_insert_with(|| {
                state.cohorts.iter().fold([0.0; 2], |mut total, (_, q)| {
                    for holder in 0..2 {
                        total[holder] += q[holder];
                    }
                    total
                })
            });
            while state
                .cohorts
                .front()
                .is_some_and(|(born, _)| horizon.is_some_and(|horizon| day - born >= horizon))
            {
                let (_, mass) = state.cohorts.pop_front().unwrap();
                for holder in 0..2 {
                    state.mature[holder] += mass[holder] * state.scale[holder];
                    state.cohort_total.as_mut().unwrap()[holder] -= mass[holder];
                }
            }
            if state.cohorts.is_empty() {
                state.cohort_total = Some([0.0; 2]);
            }
        }
        Ok(())
    }

    // Sparse daily lots; initial inventory has no known age.
    pub(super) fn sell_groups(
        &self,
        index: usize,
        day: usize,
        groups: &mut Vec<(Option<usize>, [f64; 2])>,
    ) {
        let state = &self.buckets[index];
        groups.clear();
        if let Some(boundaries) = &self.age_boundaries {
            groups.extend(boundaries.iter().map(|age| (Some(*age), [0.0; 2])));
            groups.last_mut().unwrap().1 = state.mature;
            // Lots are ordered oldest first, so the group cursor only moves backwards.
            let mut group = boundaries.len() - 1;
            for (born, q) in &state.cohorts {
                while boundaries[group] > day - born {
                    group -= 1;
                }
                for holder in 0..2 {
                    groups[group].1[holder] += q[holder] * state.scale[holder];
                }
            }
        } else {
            groups.extend(state.cohorts.iter().map(|(born, q)| {
                (
                    Some(day - born),
                    [q[0] * state.scale[0], q[1] * state.scale[1]],
                )
            }));
        }
        groups.push((None, state.initial));
    }

    pub(super) fn settle_sell_groups(
        &mut self,
        buckets: &mut [ChipBucket],
        day: usize,
        offsets: &[usize],
        remaining: &[ChipBucket],
        quantities: &mut [[f64; 2]],
    ) -> Result<(), String> {
        for (index, bucket) in buckets.iter_mut().enumerate() {
            let groups = &remaining[offsets[index]..offsets[index + 1]];
            if groups.is_empty() {
                continue;
            }
            let survival = &mut quantities[offsets[index]..offsets[index + 1]];
            if groups.iter().zip(survival.iter()).all(|(after, before)| {
                after.main_chip == before[0] && after.retail_chip == before[1]
            }) {
                continue;
            }
            if groups.len() == 1 {
                // This is a whole bucket, or only its initial unknown class exists.
                // update(false) can apply the lazy uniform scale without a rewrite.
                bucket.apply_trade(
                    super::ChipHolder::Main,
                    groups[0].main_chip - bucket.main_chip,
                )?;
                bucket.apply_trade(
                    super::ChipHolder::Retail,
                    groups[0].retail_chip - bucket.retail_chip,
                )?;
                continue;
            }
            // Reuse the pre-sale masses as survival ratios; no second aggregation.
            for (q, after) in survival.iter_mut().zip(groups) {
                for (holder, current) in
                    [after.main_chip, after.retail_chip].into_iter().enumerate()
                {
                    q[holder] = if q[holder] > 0.0 {
                        (current / q[holder]).clamp(0.0, 1.0)
                    } else {
                        0.0
                    };
                }
            }
            let state = &mut self.buckets[index];
            let mut total = [0.0; 2];
            let mut group = self.age_boundaries.as_ref().map_or(0, |b| b.len() - 1);
            for (lot, (born, quantity)) in state.cohorts.iter_mut().enumerate() {
                if let Some(boundaries) = &self.age_boundaries {
                    while boundaries[group] > day - *born {
                        group -= 1;
                    }
                } else {
                    group = lot;
                }
                for holder in 0..2 {
                    quantity[holder] *= survival[group][holder];
                    total[holder] += quantity[holder];
                }
            }
            state.cohort_total = Some(total);
            if let Some(boundaries) = &self.age_boundaries {
                for holder in 0..2 {
                    state.mature[holder] *= survival[boundaries.len() - 1][holder];
                }
            }
            let initial = groups.last().unwrap();
            state.initial = [initial.main_chip, initial.retail_chip];
            bucket.main_chip = groups.iter().map(|b| b.main_chip).sum();
            bucket.retail_chip = groups.iter().map(|b| b.retail_chip).sum();
            if let Some(origin) = &mut bucket.origin {
                origin.initial_main = state.initial[0];
                origin.initial_retail = state.initial[1];
            }
        }
        Ok(())
    }

    pub(super) fn update(
        &mut self,
        buckets: &[ChipBucket],
        day: usize,
        buying: bool,
    ) -> Result<(), String> {
        for (state, bucket) in self.buckets.iter_mut().zip(buckets) {
            for (holder, current) in [bucket.main_chip, bucket.retail_chip]
                .into_iter()
                .enumerate()
            {
                let previous = state.initial[holder]
                    + state.mature[holder]
                    + state.cohort_total.unwrap()[holder] * state.scale[holder];
                if buying {
                    let added = current - previous;
                    if added < -1e-8 {
                        return Err("持有人年龄账本买入阶段库存减少".into());
                    }
                    if added > 0.0 {
                        if state.cohorts.back().is_none_or(|(born, _)| *born != day) {
                            state.cohorts.push_back((day, [0.0; 2]));
                        }
                        let quantity = added / state.scale[holder];
                        state.cohorts.back_mut().unwrap().1[holder] += quantity;
                        state.cohort_total.as_mut().unwrap()[holder] += quantity;
                    }
                } else {
                    if current > previous + 1e-8 {
                        return Err("持有人年龄账本出库阶段库存增加".into());
                    }
                    let ratio = if previous > EPS {
                        (current / previous).clamp(0.0, 1.0)
                    } else {
                        0.0
                    };
                    state.initial[holder] *= ratio;
                    state.mature[holder] *= ratio;
                    state.scale[holder] *= ratio;
                    if state.scale[holder] < 1e-100 || state.scale[holder] > 1e100 {
                        for (_, mass) in &mut state.cohorts {
                            mass[holder] *= state.scale[holder];
                        }
                        state.cohort_total.as_mut().unwrap()[holder] =
                            state.cohorts.iter().map(|(_, q)| q[holder]).sum();
                        state.scale[holder] = 1.0;
                    }
                }
            }
        }
        Ok(())
    }

    pub(super) fn validate(&self, bins: &[super::ChenChipBin], day: usize) -> Result<(), String> {
        if self.buckets.len() != bins.len() {
            return Err("持有人年龄检查点成本桶数量不匹配，请重建筹码".into());
        }
        let horizon = if self.exact_ages {
            self.age_boundaries
                .as_ref()
                .and_then(|b| b.last())
                .map(|age| (*age).max(120))
        } else {
            Some(120)
        };
        if self
            .age_boundaries
            .as_ref()
            .is_some_and(|b| b.first() != Some(&0) || b.windows(2).any(|w| w[0] >= w[1]))
        {
            return Err("年龄分组检查点无效，请重建筹码".into());
        }
        for (state, bin) in self.buckets.iter().zip(bins) {
            if state.low.to_bits() != bin.price_low.to_bits()
                || state.high.to_bits() != bin.price_high.to_bits()
                || state.scale.iter().any(|v| !v.is_finite() || *v <= 0.0)
                || horizon.is_some_and(|horizon| state.cohorts.len() > horizon)
                || state.cohorts.iter().any(|(born, q)| {
                    *born == 0
                        || *born > day
                        || horizon.is_some_and(|horizon| day - born >= horizon)
                        || q.iter().any(|v| !v.is_finite() || *v < 0.0)
                })
                || state
                    .cohorts
                    .iter()
                    .zip(state.cohorts.iter().skip(1))
                    .any(|(a, b)| a.0 >= b.0)
                || (self.exact_ages
                    && self.age_boundaries.is_none()
                    && state.mature.iter().any(|q| *q != 0.0))
                || state
                    .initial
                    .iter()
                    .chain(&state.mature)
                    .any(|v| !v.is_finite() || *v < 0.0)
            {
                return Err("持有人年龄检查点无效，请重建筹码".into());
            }
            for (holder, actual) in [bin.main_chip, bin.retail_chip].into_iter().enumerate() {
                let total = state.initial[holder]
                    + state.mature[holder]
                    + state.cohorts.iter().map(|(_, q)| q[holder]).sum::<f64>()
                        * state.scale[holder];
                if (actual - total).abs() > 1e-8 {
                    return Err("持有人年龄检查点库存不守恒，请重建筹码".into());
                }
            }
        }
        Ok(())
    }

    pub(super) fn normalize(&mut self, buckets: &[ChipBucket]) {
        for (state, bucket) in self.buckets.iter_mut().zip(buckets) {
            for (holder, current) in [bucket.main_chip, bucket.retail_chip]
                .into_iter()
                .enumerate()
            {
                let total = state.initial[holder]
                    + state.mature[holder]
                    + state.cohort_total.unwrap()[holder] * state.scale[holder];
                let ratio = if total > 0.0 { current / total } else { 0.0 };
                state.initial[holder] *= ratio;
                state.mature[holder] *= ratio;
                if ratio > 0.0 {
                    state.scale[holder] *= ratio;
                } else {
                    for (_, mass) in &mut state.cohorts {
                        mass[holder] = 0.0;
                    }
                    state.cohort_total.as_mut().unwrap()[holder] = 0.0;
                    state.scale[holder] = 1.0;
                }
            }
        }
    }

    pub(super) fn masses(&self, day: usize, bucket_index: Option<usize>) -> [[f64; 6]; 2] {
        let mut mass = [[0.0; 6]; 2];
        for state in bucket_index.map_or(self.buckets.as_slice(), |index| {
            &self.buckets[index..=index]
        }) {
            for holder in 0..2 {
                mass[holder][4] += state.mature[holder];
                mass[holder][5] += state.initial[holder];
            }
            for (born, q) in &state.cohorts {
                let band = match day - born {
                    0..=4 => 0,
                    5..=19 => 1,
                    20..=59 => 2,
                    60..=119 => 3,
                    _ => 4,
                };
                for holder in 0..2 {
                    mass[holder][band] += q[holder] * state.scale[holder];
                }
            }
        }
        mass
    }

    pub(super) fn recent_main_position(&self, day: usize, window: usize) -> (f64, f64) {
        let mut quantity = 0.0;
        let mut value = 0.0;
        for state in &self.buckets {
            let recent = state
                .cohorts
                .iter()
                .rev()
                .take_while(|(born, _)| day - born < window)
                .map(|(_, mass)| mass[0] * state.scale[0])
                .sum::<f64>();
            quantity += recent;
            value += recent * (state.low + state.high) / 2.0;
        }
        (
            quantity,
            if quantity > EPS {
                value / quantity
            } else {
                0.0
            },
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::data::{RowData, cyq_chen::*};

    #[test]
    fn recent_main_position_excludes_seed_and_expired_lots() {
        let ages = HolderAgeState {
            buckets: vec![
                HolderAgeBucket {
                    low: 9.0,
                    high: 11.0,
                    initial: [50.0, 0.0],
                    mature: [20.0, 0.0],
                    cohorts: VecDeque::from([(1, [4.0, 0.0]), (10, [3.0, 0.0]), (20, [2.0, 0.0])]),
                    scale: [2.0, 1.0],
                    ..Default::default()
                },
                HolderAgeBucket {
                    low: 12.0,
                    high: 14.0,
                    cohorts: VecDeque::from([(20, [1.0, 0.0])]),
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        let (quantity, cost) = ages.recent_main_position(20, 20);
        assert_eq!(quantity, 19.0);
        assert!((cost - 193.0 / 19.0).abs() < 1e-12);
        let (quantity, cost) = ages.recent_main_position(21, 20);
        assert_eq!(quantity, 11.0);
        assert!((cost - 113.0 / 11.0).abs() < 1e-12);
        assert_eq!(ages.recent_main_position(40, 20), (0.0, 0.0));
    }

    #[test]
    fn holder_age_selective_sell_preserves_young_lots_and_fallback_accounting() {
        for (condition, amount, base_bias, expected) in [
            ("AGE>=3", 15.0, 0.0, [15.0, 20.0, 10.0, 40.0]),
            ("AGE>=2 AND AGE<=2", 15.0, 0.0, [30.0, 5.0, 10.0, 40.0]),
            ("AGE+1>=4", 15.0, 0.0, [15.0, 20.0, 10.0, 40.0]),
            (
                "age>=3",
                40.0,
                0.0,
                [0.0, 120.0 / 7.0, 60.0 / 7.0, 240.0 / 7.0],
            ),
            ("AGE>=3", 15.0, 1.0, [30.0, 10.0, 5.0, 40.0]),
        ] {
            let text = format!(
                r#"
version=5
sell_fallback="proportional"
[[strategy]]
name="base"
holder="main"
direction="sell"
when="C>0"
bias={base_bias}
[[strategy]]
name="age"
holder="main"
direction="sell"
when="{condition}"
bias={}
"#,
                if base_bias > 0.0 { -1.0 } else { 1.0 }
            );
            let config = ChipChangeConfig::from_toml_str(&text)
                .unwrap()
                .compile()
                .unwrap();
            let row = super::super::test_support::sample_row_data();
            let bars = super::super::bars::build_validated_bars(&row, 0).unwrap();
            let mut runtime = crate::data::runtime::row_into_rt(row).unwrap();
            super::super::simulate::inject_strategy_expression_caches(
                &mut runtime,
                &config,
                ChipDirection::Sell,
            )
            .unwrap();
            let mut buckets = vec![ChipBucket {
                price_low: 9.0,
                price_high: 10.0,
                main_chip: 60.0,
                retail_chip: 40.0,
                origin: Some(ChenChipOrigin {
                    initial_main: 0.0,
                    initial_retail: 40.0,
                }),
                rateo: None,
                rateh: None,
                ratel: None,
                ratec: None,
            }];
            let mut state = HolderAgeState {
                exact_ages: true,
                age_boundaries: config.age_boundaries.clone(),
                buckets: vec![HolderAgeBucket {
                    low: 9.0,
                    high: 10.0,
                    initial: [0.0, 40.0],
                    cohorts: [(1, [30.0, 0.0]), (2, [20.0, 0.0]), (3, [10.0, 0.0])].into(),
                    ..Default::default()
                }],
            };
            state.align(&buckets, 4).unwrap();
            let (sold, fallback) = super::super::simulate::apply_sell_for_day(
                &mut buckets,
                &bars,
                &mut runtime,
                &config,
                &[],
                &mut HashMap::new(),
                0,
                amount,
                false,
                Some((&mut state, 4)),
                None,
            )
            .unwrap();
            state.update(&buckets, 4, false).unwrap();
            assert!((sold - amount.min(30.0)).abs() < 1e-8);
            assert!((fallback - (amount - 30.0).max(0.0)).abs() < 1e-8);
            for (lot, expected) in state.buckets[0].cohorts.iter().zip(expected) {
                assert!(
                    (lot.1[0] * state.buckets[0].scale[0] - expected).abs() < 1e-8,
                    "{condition}"
                );
            }
            assert!((state.buckets[0].initial[1] - expected[3]).abs() < 1e-8);
            assert!((buckets[0].origin.unwrap().initial_retail - expected[3]).abs() < 1e-8);
        }
    }

    #[test]
    fn holder_age_partition_matches_exact_lots_beyond_120_and_resumes() {
        let text = r#"
version=5
sell_fallback="proportional"
[[strategy]]
name="buy"
holder="main"
direction="buy"
when="C>0"
bias=1
[[strategy]]
name="sell"
holder="main"
direction="sell"
when="AGE>=150 AND RATEC>-100 AND C>REF(C,1)*0.9"
bias=1
[[strategy]]
name="retail sell"
holder="retail"
direction="sell"
when="C>0"
bias=1
"#;
        let config = ChipChangeConfig::from_toml_str(text)
            .unwrap()
            .compile()
            .unwrap();
        let exact = ChipChangeConfig::from_toml_str(&text.replace("AGE>=150", "AGE+0>=150"))
            .unwrap()
            .compile()
            .unwrap();
        assert!(config.age_boundaries.is_some());
        assert!(exact.age_boundaries.is_none());
        let row = RowData {
            trade_dates: (0..280)
                .map(|d| {
                    (chrono::NaiveDate::from_ymd_opt(2025, 1, 1).unwrap()
                        + chrono::Duration::days(d))
                    .format("%Y%m%d")
                    .to_string()
                })
                .collect(),
            cols: ["O", "H", "L", "C", "TOR"]
                .into_iter()
                .map(|key| {
                    (
                        key.into(),
                        vec![Some(if key == "TOR" { 2.0 } else { 10.0 }); 280],
                    )
                })
                .collect(),
        };
        let settings = ChenChipConfig {
            warmup_days: 0,
            bucket_pct: 5.0,
        };
        let mut state = ChenChipFeatureState::default();
        let grouped = compute_chen_chip_snapshots_with_compiled_config_with_features(
            &row,
            &row.trade_dates[0],
            &config,
            settings,
            &mut state,
        )
        .unwrap();
        let dense = compute_chen_chip_snapshots_with_compiled_config(
            &row,
            &row.trade_dates[0],
            &exact,
            settings,
        )
        .unwrap();
        for (left, right) in grouped.iter().zip(&dense) {
            assert!((left.main_total - right.main_total).abs() < 1e-8);
            for (left, right) in left
                .holder_age_pcts
                .unwrap()
                .into_iter()
                .flatten()
                .zip(right.holder_age_pcts.unwrap().into_iter().flatten())
            {
                match (left, right) {
                    (Some(left), Some(right)) => assert!((left - right).abs() < 1e-8),
                    _ => assert_eq!(left, right),
                }
            }
        }
        let mut prefix = row.clone();
        prefix.trade_dates.truncate(200);
        for values in prefix.cols.values_mut() {
            values.truncate(200);
        }
        for cfg in [&config, &exact] {
            let mut checkpoint = ChenChipFeatureState::default();
            let first = compute_chen_chip_snapshots_with_compiled_config_with_features(
                &prefix,
                &row.trade_dates[0],
                cfg,
                settings,
                &mut checkpoint,
            )
            .unwrap();
            let mut checkpoint: ChenChipFeatureState =
                serde_json::from_str(&serde_json::to_string(&checkpoint).unwrap()).unwrap();
            checkpoint
                .validate(&row.trade_dates[199], &first.last().unwrap().bins)
                .unwrap();
            let tail =
                compute_chen_chip_snapshots_from_initial_bins_with_compiled_config_with_features(
                    &row,
                    &row.trade_dates[200],
                    &first.last().unwrap().bins,
                    &[],
                    cfg,
                    settings,
                    &mut checkpoint,
                )
                .unwrap();
            for (left, right) in grouped[200..].iter().zip(tail) {
                assert!((left.main_total - right.main_total).abs() < 1e-8);
            }
        }
        for expression in ["REF(AGE,1)>3", "X:=AGE; MA(X,2)>3"] {
            assert!(
                ChipChangeConfig::from_toml_str(&text.replace("AGE>=150", expression))
                    .unwrap()
                    .compile()
                    .is_err()
            );
        }
        assert!(
            ChipChangeConfig::from_toml_str(&text.replace("when=\"C>0\"", "when=\"AGE>3\""))
                .unwrap()
                .compile()
                .is_err()
        );
    }

    #[test]
    fn holder_age_lazy_scaling_matches_dense_ledger_and_checkpoint_resume() {
        let mut buckets = (0..4)
            .map(|index| ChipBucket {
                price_low: 9.0 + index as f64,
                price_high: 10.0 + index as f64,
                main_chip: 12.5,
                retail_chip: 12.5,

                origin: None,
                rateo: None,
                rateh: None,
                ratel: None,
                ratec: None,
            })
            .collect::<Vec<_>>();
        let mut state = HolderAgeState::default();
        let mut dense = vec![[[0.0; 2]; 121]; 4];
        let mut initial = [[12.5; 2]; 4];
        for day in 1..=700 {
            state.align(&buckets, day).unwrap();
            for ages in &mut dense {
                for holder in 0..2 {
                    ages[120][holder] += ages[119][holder];
                }
                ages.copy_within(0..119, 1);
                ages[0] = [0.0; 2];
            }
            for (index, bucket) in buckets.iter_mut().enumerate() {
                for (holder, current) in [&mut bucket.main_chip, &mut bucket.retail_chip]
                    .into_iter()
                    .enumerate()
                {
                    let survival = if day % 173 == 0 {
                        0.0
                    } else if (200..330).contains(&day) {
                        1e-4
                    } else {
                        0.95 + holder as f64 * 0.02
                    };
                    *current *= survival;
                    initial[index][holder] *= survival;
                    for mass in &mut dense[index] {
                        mass[holder] *= survival;
                    }
                }
            }
            state.update(&buckets, day, false).unwrap();
            for (index, bucket) in buckets.iter_mut().enumerate() {
                let bought = [0.3 + (day % 7) as f64 * 0.1, 0.6];
                bucket.main_chip += bought[0];
                bucket.retail_chip += bought[1];
                dense[index][0] = bought;
            }
            state.update(&buckets, day, true).unwrap();
            let normalization = 100.0 / buckets.iter().map(ChipBucket::total_chip).sum::<f64>();
            for (index, bucket) in buckets.iter_mut().enumerate() {
                bucket.main_chip *= normalization;
                bucket.retail_chip *= normalization;
                for holder in 0..2 {
                    initial[index][holder] *= normalization;
                    for mass in &mut dense[index] {
                        mass[holder] *= normalization;
                    }
                }
            }
            state.normalize(&buckets);
            for index in 0..buckets.len() {
                let mut expected = [[0.0; 6]; 2];
                for holder in 0..2 {
                    expected[holder][5] = initial[index][holder];
                    for (age, mass) in dense[index].iter().enumerate() {
                        let band = match age {
                            0..=4 => 0,
                            5..=19 => 1,
                            20..=59 => 2,
                            60..=119 => 3,
                            _ => 4,
                        };
                        expected[holder][band] += mass[holder];
                    }
                }
                let actual = state.masses(day, Some(index));
                for holder in 0..2 {
                    for band in 0..6 {
                        assert!(
                            (actual[holder][band] - expected[holder][band]).abs() < 1e-8,
                            "day={day}, bucket={index}, holder={holder}, band={band}"
                        );
                    }
                }
            }
            if day == 137 || day == 350 {
                // Old checkpoints stored physical cohort quantities without a scale.
            } else if day == 400 {
                state = serde_json::from_str(&serde_json::to_string(&state).unwrap()).unwrap();
            }
        }
    }

    #[test]
    fn holder_age_rules_replay_resume_and_preserve_unknown() {
        let mut row = RowData {
            trade_dates: (1..=26).map(|d| format!("202601{d:02}")).collect(),
            cols: ["O", "H", "L", "C", "TOR"]
                .into_iter()
                .map(|key| (key.into(), vec![Some(10.0); 26]))
                .collect(),
        };
        row.cols.get_mut("TOR").unwrap()[25] = Some(0.0);
        let text = r#"
version=5
[[strategy]]
name="main buy"
holder="main"
direction="buy"
when="C>0"
bias = 1
[[strategy]]
name="retail buy"
holder="retail"
direction="buy"
when="C>0"
bias = 1
[[strategy]]
name="main sell"
holder="main"
direction="sell"
when="C>0"
bias = 1
[[strategy]]
name="retail sell"
holder="retail"
direction="sell"
when="C>0"
bias = 1
[[strategy]]
name="age sell"
holder="main"
direction="sell"
when="AGE>=20"
bias = 2
"#;
        let cfg = ChipChangeConfig::from_toml_str(text)
            .unwrap()
            .compile()
            .unwrap();
        assert!(cfg.sell_uses_bucket_dynamic_state);
        assert!(!cfg.sell_uses_point_rates);
        let mut state = ChenChipFeatureState::default();
        let settings = ChenChipConfig {
            warmup_days: 0,
            bucket_pct: 1.0,
        };
        let full = compute_chen_chip_snapshots_with_compiled_config_with_features(
            &row, "20260101", &cfg, settings, &mut state,
        )
        .unwrap();
        let baseline = ChipChangeConfig::from_toml_str(&text.replace("bias = 2", "bias = 0"))
            .unwrap()
            .compile()
            .unwrap();
        let old =
            compute_chen_chip_snapshots_with_compiled_config(&row, "20260101", &baseline, settings)
                .unwrap();
        assert!((full[19].main_total - old[19].main_total).abs() < 1e-9);
        assert!((full[20].main_total - old[20].main_total).abs() > 1e-4);
        let mut partial = row.clone();
        partial.trade_dates.truncate(20);
        for values in partial.cols.values_mut() {
            values.truncate(20);
        }
        let mut checkpoint = ChenChipFeatureState::default();
        let first = compute_chen_chip_snapshots_with_compiled_config_with_features(
            &partial,
            "20260101",
            &cfg,
            settings,
            &mut checkpoint,
        )
        .unwrap();
        checkpoint = serde_json::from_str(&serde_json::to_string(&checkpoint).unwrap()).unwrap();
        checkpoint
            .validate("20260120", &first.last().unwrap().bins)
            .unwrap();
        let continued =
            compute_chen_chip_snapshots_from_initial_bins_with_compiled_config_with_features(
                &row,
                "20260121",
                &first.last().unwrap().bins,
                &[],
                &cfg,
                settings,
                &mut checkpoint,
            )
            .unwrap();
        assert_eq!(full[0].holder_age_pcts.unwrap()[0][0], None);
        for (a, b) in full[20..].iter().zip(&continued) {
            assert!((a.main_total - b.main_total).abs() < 1e-8);
            for (left, right) in a
                .holder_age_pcts
                .unwrap()
                .into_iter()
                .flatten()
                .zip(b.holder_age_pcts.unwrap().into_iter().flatten())
            {
                assert!((left.unwrap() - right.unwrap()).abs() < 1e-8);
            }
            for ages in a.holder_age_pcts.unwrap() {
                assert!(
                    ages.into_iter()
                        .flatten()
                        .all(|v| (0.0..=100.0).contains(&v))
                );
                assert!(ages.into_iter().flatten().sum::<f64>() <= 100.0 + 1e-8);
            }
        }
        assert_eq!(checkpoint.observed_days, 26);
        assert_eq!(
            continued.last().unwrap().flow.as_ref().unwrap().main_bought,
            0.0
        );
    }

    #[test]
    fn holder_age_inactive_rules_match_forced_age_splitting() {
        for (condition, base_bias, gated) in [
            ("AGE>=3 AND C>10.5 AND RATEC>-5", 0, true),
            ("AGE>=3 AND C>10.5 AND RATEC>-5", 1, true),
            ("AGE+0>=3 AND C>10.5 AND RATEC>-5", 0, true),
            ("AGE+0>=3 AND C>10.5 AND RATEC>-5", 1, true),
            ("X:=RATEC; Y:=AGE>=3; Y AND X>-5 AND C>10.5", 1, true),
            ("X:=RATEC; X:=AGE; X>=3 AND C>10.5", 1, false),
            ("(AGE>=3 AND RATEC>-5 OR RATEC>5) AND C>10.5", 1, false),
            ("AGE>=3 AND COUNT(RATEC<0,5)>0 AND C>10.5", 1, true),
            ("AGE>=3 AND MAIN_CHIP_RATIO>0.4 AND C>10.5", 1, true),
        ] {
            let text = format!(
                r#"
version=5
sell_fallback="proportional"
[[strategy]]
name="buy main"
holder="main"
direction="buy"
when="C>0"
bias=1
[[strategy]]
name="buy retail"
holder="retail"
direction="buy"
when="C>0"
bias=1
[[strategy]]
name="base main"
holder="main"
direction="sell"
when="C>0"
bias={base_bias}
[[strategy]]
name="select old"
holder="main"
direction="sell"
when="{condition}"
bias=1.2
[[strategy]]
name="dynamic tail"
holder="main"
direction="sell"
when="MAIN_CHIP_TOTAL>0"
bias=-0.2
[[strategy]]
name="retail loss"
holder="retail"
direction="sell"
when="RATEC<0"
bias=1
"#
            );
            let config = ChipChangeConfig::from_toml_str(&text)
                .unwrap()
                .compile()
                .unwrap();
            let mut forced = config.clone();
            for rule in &mut forced.strategies {
                if rule.sell_uses_age {
                    assert!(rule.stock_gate.is_some());
                    assert_eq!(rule.age_condition.is_some(), gated, "{condition}");
                    rule.stock_gate = None;
                    rule.age_condition = None;
                }
            }
            let row = RowData {
                trade_dates: (0..64)
                    .map(|d| {
                        (chrono::NaiveDate::from_ymd_opt(2025, 1, 1).unwrap()
                            + chrono::Duration::days(d))
                        .format("%Y%m%d")
                        .to_string()
                    })
                    .collect(),
                cols: ["O", "H", "L", "C", "TOR"]
                    .into_iter()
                    .map(|key| {
                        (
                            key.into(),
                            (0..64)
                                .map(|day| {
                                    Some(if key == "TOR" {
                                        6.0
                                    } else {
                                        [10.0, 11.0, 12.0, 9.0][(day / 4) % 4]
                                    })
                                })
                                .collect(),
                        )
                    })
                    .collect(),
            };
            let settings = ChenChipConfig {
                warmup_days: 0,
                bucket_pct: 5.0,
            };
            let mut optimized_state = ChenChipFeatureState::default();
            let mut forced_state = ChenChipFeatureState::default();
            let optimized = compute_chen_chip_snapshots_with_compiled_config_with_features(
                &row,
                &row.trade_dates[0],
                &config,
                settings,
                &mut optimized_state,
            )
            .unwrap();
            let reference = compute_chen_chip_snapshots_with_compiled_config_with_features(
                &row,
                &row.trade_dates[0],
                &forced,
                settings,
                &mut forced_state,
            )
            .unwrap();
            for (actual, expected) in optimized.iter().zip(&reference) {
                assert_eq!(actual.bins.len(), expected.bins.len());
                for (actual, expected) in actual.bins.iter().zip(&expected.bins) {
                    assert!((actual.main_chip - expected.main_chip).abs() < 1e-8);
                    assert!((actual.retail_chip - expected.retail_chip).abs() < 1e-8);
                    for (actual, expected) in [
                        actual.origin.unwrap().initial_main,
                        actual.origin.unwrap().initial_retail,
                    ]
                    .into_iter()
                    .zip([
                        expected.origin.unwrap().initial_main,
                        expected.origin.unwrap().initial_retail,
                    ]) {
                        assert!((actual - expected).abs() < 1e-8);
                    }
                }
                for (actual, expected) in actual
                    .holder_age_pcts
                    .unwrap()
                    .into_iter()
                    .flatten()
                    .zip(expected.holder_age_pcts.unwrap().into_iter().flatten())
                {
                    match (actual, expected) {
                        (Some(actual), Some(expected)) => assert!((actual - expected).abs() < 1e-8),
                        _ => assert_eq!(actual, expected),
                    }
                }
            }
            optimized_state
                .validate(&row.trade_dates[63], &optimized.last().unwrap().bins)
                .unwrap();
        }
    }

    #[test]
    fn holder_age_minimal_boundaries_match_exact_integer_comparisons() {
        for (condition, expected) in [
            ("AGE>=3", vec![0, 3]),
            ("AGE>3", vec![0, 4]),
            ("AGE<=3", vec![0, 4]),
            ("AGE<3", vec![0, 3]),
            ("3>=AGE", vec![0, 4]),
            ("3>AGE", vec![0, 3]),
            ("3<=AGE", vec![0, 3]),
            ("3<AGE", vec![0, 4]),
            ("AGE=3", vec![0, 3, 4]),
            ("3!=AGE", vec![0, 3, 4]),
            ("AGE>=3.5", vec![0, 4]),
            ("AGE>3.5", vec![0, 4]),
            ("AGE<=3.5", vec![0, 4]),
            ("AGE<3.5", vec![0, 4]),
            ("AGE=3.5", vec![0]),
            ("AGE!=3.5", vec![0]),
            ("AGE>=0", vec![0]),
            ("AGE<=0", vec![0, 1]),
        ] {
            let text = format!(
                r#"version=5
sell_fallback="proportional"
[[strategy]]
name="buy"
holder="main"
direction="buy"
when="C>0"
bias=1
[[strategy]]
name="sell"
holder="main"
direction="sell"
when="{condition}"
bias=1
"#
            );
            let config = ChipChangeConfig::from_toml_str(&text)
                .unwrap()
                .compile()
                .unwrap();
            assert_eq!(config.age_boundaries, Some(expected), "{condition}");
            let exact = ChipChangeConfig::from_toml_str(&text.replace("AGE", "(AGE+0)"))
                .unwrap()
                .compile()
                .unwrap();
            let row = super::super::test_support::sample_row_data();
            let settings = ChenChipConfig {
                warmup_days: 0,
                bucket_pct: 5.0,
            };
            let mut state = ChenChipFeatureState::default();
            let grouped = compute_chen_chip_snapshots_with_compiled_config_with_features(
                &row,
                &row.trade_dates[0],
                &config,
                settings,
                &mut state,
            )
            .unwrap();
            let reference = compute_chen_chip_snapshots_with_compiled_config(
                &row,
                &row.trade_dates[0],
                &exact,
                settings,
            )
            .unwrap();
            for (actual, expected) in grouped.iter().zip(reference) {
                for (actual, expected) in actual.bins.iter().zip(expected.bins) {
                    assert!(
                        (actual.main_chip - expected.main_chip).abs() < 1e-8,
                        "{condition}"
                    );
                    assert!(
                        (actual.retail_chip - expected.retail_chip).abs() < 1e-8,
                        "{condition}"
                    );
                }
                for (actual, expected) in actual
                    .holder_age_pcts
                    .unwrap()
                    .into_iter()
                    .flatten()
                    .zip(expected.holder_age_pcts.unwrap().into_iter().flatten())
                {
                    match (actual, expected) {
                        (Some(actual), Some(expected)) => {
                            assert!((actual - expected).abs() < 1e-8, "{condition}")
                        }
                        _ => assert_eq!(actual, expected),
                    }
                }
            }
            state
                .validate(
                    row.trade_dates.last().unwrap(),
                    &grouped.last().unwrap().bins,
                )
                .unwrap();
        }
    }

    #[test]
    fn holder_age_rejects_removed_distribution_fields() {
        for field in [
            "MAIN_AGE_NEW5",
            "retail_age_initial",
            "BUCKET_MAIN_AGE_KNOWN_GE20",
            "BUCKET_RETAIL_AGE_5_19",
        ] {
            let text = format!(
                "version=5\n[[strategy]]\nname='removed'\nholder='main'\ndirection='sell'\nwhen='X:={field};X>0'\nbias=1"
            );
            assert!(
                ChipChangeConfig::from_toml_str(&text)
                    .unwrap_err()
                    .contains("已移除")
            );
        }
        let config = ChipChangeConfig::from_toml_str("version=5\n[[strategy]]\nname='age'\nholder='main'\ndirection='sell'\nwhen='AGE>=3 AND REF(C,1)>0'\nbias=1").unwrap().compile().unwrap();
        assert!(!collect_chen_chip_runtime_keys(&config).contains("AGE"));
    }
}
