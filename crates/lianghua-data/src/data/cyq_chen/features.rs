use super::{ChenChipAgeSummary, ChenChipBar, ChenChipSnapshot, ChipBucket, EPS};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, VecDeque};

pub const CYQ_CHEN_FEATURE_VERSION: u32 = 3;
pub const CYQ_CHEN_AGE_SUMMARY_VERSION: u32 = 1;

#[derive(
    Debug, Clone, Default, Serialize, Deserialize, bincode_next::Encode, bincode_next::Decode,
)]
pub struct ChenChipFeatureState {
    pub version: u32,
    pub trade_date: Option<String>,
    pub observed_days: usize,
    #[serde(default)]
    pub observation_start_date: Option<String>,
    pub(super) buckets: Vec<FeatureBucket>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) holder_ages: Option<super::ages::HolderAgeState>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) main_cost_history: Vec<(String, Option<f64>)>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) main_known_history: Vec<(String, f64)>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) main_recent20_total_history: Vec<(String, f64)>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) main_recent20_cost_history: Vec<(String, Option<f64>)>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) retail_cost_history: Vec<(String, f64)>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) retail_profit_ratio_history: Vec<(String, f64)>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) retail_overhang20_history: Vec<(String, f64)>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) retail_recent10_total_history: Vec<(String, f64)>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) retail_sold_ratio_history: Vec<(String, f64)>,
    losses: Vec<f64>,
}

#[derive(Debug, Clone, Default, bincode_next::Decode)]
pub(in crate::data) struct LegacyChenChipFeatureStateV1 {
    pub version: u32,
    pub trade_date: Option<String>,
    pub observed_days: usize,
    pub observation_start_date: Option<String>,
    buckets: Vec<FeatureBucket>,
    holder_ages: Option<super::ages::HolderAgeState>,
    main_cost_history: Vec<(String, f64)>,
    main_known_history: Vec<(String, f64)>,
    main_recent20_total_history: Vec<(String, f64)>,
    main_recent20_cost_history: Vec<(String, f64)>,
    losses: Vec<f64>,
}

impl From<LegacyChenChipFeatureStateV1> for ChenChipFeatureState {
    fn from(old: LegacyChenChipFeatureStateV1) -> Self {
        Self {
            version: old.version,
            trade_date: old.trade_date,
            observed_days: old.observed_days,
            observation_start_date: old.observation_start_date,
            buckets: old.buckets,
            holder_ages: old.holder_ages,
            main_cost_history: old
                .main_cost_history
                .into_iter()
                .map(|(date, value)| (date, (value > 0.0).then_some(value)))
                .collect(),
            main_known_history: old.main_known_history,
            main_recent20_total_history: old.main_recent20_total_history,
            main_recent20_cost_history: old
                .main_recent20_cost_history
                .into_iter()
                .map(|(date, value)| (date, (value > 0.0).then_some(value)))
                .collect(),
            retail_cost_history: Vec::new(),
            retail_profit_ratio_history: Vec::new(),
            retail_overhang20_history: Vec::new(),
            retail_recent10_total_history: Vec::new(),
            retail_sold_ratio_history: Vec::new(),
            losses: old.losses,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, bincode_next::Encode, bincode_next::Decode)]
#[serde(default)]
pub(super) struct FeatureBucket {
    pub(super) low: f64,
    pub(super) high: f64,
    // Fixed quote-date ordinals; elapsed quote updates are derived, never shifted daily.
    #[serde(default, skip_serializing_if = "VecDeque::is_empty")]
    cohorts: VecDeque<(usize, f64)>,
    #[serde(default)]
    mature: f64,
    scale: f64,
    pub(super) initial: f64,
    loss_run: usize,
    recovered: bool,
    #[serde(skip)]
    cohort_total: Option<f64>,
}

impl Default for FeatureBucket {
    fn default() -> Self {
        Self {
            low: 0.0,
            high: 0.0,
            cohorts: VecDeque::new(),
            mature: 0.0,
            scale: 1.0,
            initial: 0.0,
            loss_run: 0,
            recovered: false,
            cohort_total: None,
        }
    }
}

impl FeatureBucket {
    pub(super) fn age_mass(&self, observed_days: usize, range: std::ops::Range<usize>) -> f64 {
        let mut mass = if range.contains(&120) {
            self.mature
        } else {
            0.0
        };
        for &(born, quantity) in &self.cohorts {
            if range.contains(&observed_days.saturating_sub(born)) {
                mass += quantity * self.scale;
            }
        }
        mass
    }

    fn total(&self) -> f64 {
        self.initial
            + self.mature
            + self
                .cohort_total
                .unwrap_or_else(|| self.cohorts.iter().map(|lot| lot.1).sum::<f64>())
                * self.scale
    }
}

impl ChenChipFeatureState {
    pub fn validate(&self, trade_date: &str, bins: &[super::ChenChipBin]) -> Result<(), String> {
        let total_chip = bins.iter().map(|bin| bin.total_chip).sum::<f64>();
        if bins.is_empty() || !total_chip.is_finite() || (total_chip - 100.0).abs() > 1e-8 {
            return Err("筹码检查点总库存不守恒，请重建该股票筹码".into());
        }
        for (index, bin) in bins.iter().enumerate() {
            if let Some(origin) = bin.origin {
                origin.validate(bin.main_chip, bin.retail_chip)?;
            }
            if bin.index != index
                || !bin.price_low.is_finite()
                || !bin.price_high.is_finite()
                || !bin.price.is_finite()
                || bin.price_low <= 0.0
                || bin.price_high <= bin.price_low + EPS
                || bin.price < bin.price_low
                || bin.price > bin.price_high
                || !bin.main_chip.is_finite()
                || !bin.retail_chip.is_finite()
                || bin.main_chip < 0.0
                || bin.retail_chip < 0.0
                || !bin.total_chip.is_finite()
                || (bin.total_chip - bin.main_chip - bin.retail_chip).abs() > 1e-8
                || (index > 0 && bins[index - 1].price_high > bin.price_low + EPS)
            {
                return Err(format!(
                    "筹码检查点分桶或后验库存非法，bin={index}，请重建该股票筹码"
                ));
            }
        }
        if self.version != CYQ_CHEN_FEATURE_VERSION
            || self.trade_date.as_deref() != Some(trade_date)
            || self.observed_days == 0
            || self.observation_start_date.is_none()
            || self.losses.len() != self.observed_days.min(20)
            || self
                .losses
                .iter()
                .any(|loss| !loss.is_finite() || *loss < 0.0)
            || self.buckets.len() != bins.len()
        {
            return Err("筹码特征检查点版本、日期或窗口不兼容，请重建该股票筹码".into());
        }
        for (index, (state, bin)) in self.buckets.iter().zip(bins).enumerate() {
            let total = state.initial
                + state.mature
                + state
                    .cohorts
                    .iter()
                    .map(|lot| lot.1 * state.scale)
                    .sum::<f64>();
            if state.low.to_bits() != bin.price_low.to_bits()
                || state.high.to_bits() != bin.price_high.to_bits()
                || !state.scale.is_finite()
                || state.scale <= 0.0
                || !state.mature.is_finite()
                || state.mature < 0.0
                || state.cohorts.len() > 120
                || state.cohorts.iter().any(|&(born, q)| {
                    born == 0
                        || born > self.observed_days
                        || self.observed_days - born >= 120
                        || !q.is_finite()
                        || q <= 0.0
                })
                || state
                    .cohorts
                    .iter()
                    .zip(state.cohorts.iter().skip(1))
                    .any(|(a, b)| a.0 >= b.0)
                || !state.initial.is_finite()
                || state.initial < 0.0
                || !total.is_finite()
                || (total - bin.main_chip - bin.retail_chip).abs() > 1e-8
                || state.loss_run > 120
            {
                return Err(format!(
                    "筹码特征检查点库存或边界不一致，bin={index}, feature_total={total}, bin_total={}, feature_range=[{}, {}], bin_range=[{}, {}]，请重建该股票筹码",
                    bin.main_chip + bin.retail_chip,
                    state.low,
                    state.high,
                    bin.price_low,
                    bin.price_high
                ));
            }
        }
        if let Some(ages) = &self.holder_ages {
            ages.validate(bins, self.observed_days)?;
        }
        Ok(())
    }

    pub(super) fn align(&mut self, buckets: &[ChipBucket]) -> Result<(), String> {
        let same_layout = self.buckets.len() == buckets.len()
            && self.buckets.iter().zip(buckets).all(|(state, bucket)| {
                state.low.to_bits() == bucket.price_low.to_bits()
                    && state.high.to_bits() == bucket.price_high.to_bits()
            });
        if !same_layout {
            let old_len = self.buckets.len();
            // 快速路径：价格扩容时旧桶通常是新桶的连续子区间，直接线性重组避免 HashMap 分配。
            let contiguous_offset = if old_len == 0 {
                Some(0)
            } else if old_len <= buckets.len() {
                let first_low = self.buckets[0].low.to_bits();
                let first_high = self.buckets[0].high.to_bits();
                buckets
                    .iter()
                    .position(|b| {
                        b.price_low.to_bits() == first_low && b.price_high.to_bits() == first_high
                    })
                    .filter(|&offset| {
                        offset + old_len <= buckets.len()
                            && self
                                .buckets
                                .iter()
                                .zip(&buckets[offset..offset + old_len])
                                .all(|(s, b)| {
                                    s.low.to_bits() == b.price_low.to_bits()
                                        && s.high.to_bits() == b.price_high.to_bits()
                                })
                    })
            } else {
                None
            };
            if let Some(offset) = contiguous_offset {
                let old = std::mem::take(&mut self.buckets);
                let mut rebuilt = Vec::with_capacity(buckets.len());
                for bucket in &buckets[..offset] {
                    rebuilt.push(FeatureBucket {
                        low: bucket.price_low,
                        high: bucket.price_high,
                        initial: bucket.total_chip(),
                        ..FeatureBucket::default()
                    });
                }
                rebuilt.extend(old);
                for bucket in &buckets[offset + old_len..] {
                    rebuilt.push(FeatureBucket {
                        low: bucket.price_low,
                        high: bucket.price_high,
                        initial: bucket.total_chip(),
                        ..FeatureBucket::default()
                    });
                }
                self.buckets = rebuilt;
            } else {
                let mut previous = std::mem::take(&mut self.buckets)
                    .into_iter()
                    .map(|bucket| ((bucket.low.to_bits(), bucket.high.to_bits()), bucket))
                    .collect::<HashMap<_, _>>();
                for bucket in buckets {
                    let key = (bucket.price_low.to_bits(), bucket.price_high.to_bits());
                    let state = previous.remove(&key).unwrap_or_else(|| FeatureBucket {
                        low: bucket.price_low,
                        high: bucket.price_high,
                        initial: bucket.total_chip(),
                        ..FeatureBucket::default()
                    });
                    self.buckets.push(state);
                }
                if !previous.is_empty() {
                    return Err("筹码扩容丢失了已有特征桶".into());
                }
            }
        }
        for (state, bucket) in self.buckets.iter_mut().zip(buckets) {
            state
                .cohort_total
                .get_or_insert_with(|| state.cohorts.iter().map(|lot| lot.1).sum());
            if self.observed_days > 0 && (state.total() - bucket.total_chip()).abs() > 1e-8 {
                return Err("筹码特征库存与引擎库存不一致".into());
            }
        }
        Ok(())
    }

    pub(super) fn observe(
        &mut self,
        bar: &ChenChipBar,
        buckets: &[ChipBucket],
        before: &[f64],
        after_sell: &[f64],
        after_buy: &[f64],
    ) -> Result<(), String> {
        if self
            .trade_date
            .as_deref()
            .is_some_and(|date| date >= bar.trade_date.as_str())
        {
            return Err("筹码特征日期必须递增，不能用最新检查点倒算历史".into());
        }
        let mass = before.iter().sum::<f64>();
        if mass <= EPS {
            return Err("筹码特征卖出前总量无效".into());
        }
        let execution = (bar.open + bar.high + bar.low + bar.close) / 4.0;
        let mut loss = 0.0;
        for (index, (state, bucket)) in self.buckets.iter_mut().zip(buckets).enumerate() {
            let sold = before[index] - after_sell[index];
            let bought = after_buy[index] - after_sell[index];
            if sold < -EPS || bought < -EPS {
                return Err("筹码观察阶段出现负卖出或负买入".into());
            }
            loss += sold.max(0.0) / mass
                * ((bucket.price() - execution) / (bucket.price() + execution)).max(0.0);
            let survival = if before[index] > EPS {
                (after_sell[index] / before[index]).clamp(0.0, 1.0)
            } else {
                0.0
            };
            state.initial *= survival;
            state.mature *= survival;
            if survival == 0.0 {
                state.cohorts.clear();
                state.cohort_total = Some(0.0);
                state.scale = 1.0;
            } else {
                state.scale *= survival;
                // Rebase rarely, before division can overflow or the shared scale underflows.
                if state.scale < 1e-100 || state.scale > 1e100 {
                    for (_, q) in &mut state.cohorts {
                        *q *= state.scale;
                    }
                    state.cohorts.retain(|lot| lot.1 > 0.0);
                    state.cohort_total = Some(state.cohorts.iter().map(|lot| lot.1).sum());
                    state.scale = 1.0;
                }
            }
            let today = self.observed_days + 1;
            while state
                .cohorts
                .front()
                .is_some_and(|lot| today - lot.0 >= 120)
            {
                let (_, quantity) = state.cohorts.pop_front().unwrap();
                state.mature += quantity * state.scale;
                *state.cohort_total.as_mut().unwrap() -= quantity;
            }
            if state.cohorts.is_empty() {
                state.cohort_total = Some(0.0);
            }
            if bought > 0.0 {
                let quantity = bought / state.scale;
                state.cohorts.push_back((today, quantity));
                *state.cohort_total.as_mut().unwrap() += quantity;
            }
            let total = state.total();
            let current = bucket.total_chip();
            if current > EPS && total <= EPS {
                return Err("筹码特征缺少可追踪的库存".into());
            }
            let scale = if total > EPS { current / total } else { 0.0 };
            state.initial *= scale;
            state.mature *= scale;
            if scale == 0.0 {
                state.cohorts.clear();
                state.cohort_total = Some(0.0);
                state.scale = 1.0;
            } else {
                state.scale *= scale;
            }
            if bucket.price() > bar.close {
                state.loss_run = (state.loss_run + 1).min(120);
            } else {
                state.loss_run = 0;
                state.recovered = true;
            }
        }
        self.losses.push(loss);
        if self.losses.len() > 20 {
            self.losses.remove(0);
        }
        if self.observed_days == 0 {
            self.observation_start_date = Some(bar.trade_date.clone());
        }
        self.observed_days += 1;
        self.version = CYQ_CHEN_FEATURE_VERSION;
        self.trade_date = Some(bar.trade_date.clone());
        Ok(())
    }

    pub(super) fn fill_snapshot(&self, snapshot: &mut ChenChipSnapshot) {
        let mass = snapshot.total_chips;
        let mut masses = [0.0; 6];
        let mut weighted = 0.0;
        let mut unknown = 0.0;
        let observed = self.observed_days;
        let inv_close = if snapshot.close > EPS {
            1.0 / snapshot.close
        } else {
            0.0
        };
        for bucket in &self.buckets {
            if bucket.cohorts.is_empty() && bucket.mature == 0.0 && bucket.initial == 0.0 {
                continue;
            }
            let scale = bucket.scale;
            let loss_run = bucket.loss_run;
            if loss_run == 0 {
                if !bucket.cohorts.is_empty() {
                    let mut raw = [0.0; 4];
                    let (head, tail) = bucket.cohorts.as_slices();
                    for &(born, quantity) in head.iter().chain(tail) {
                        let age = observed - born;
                        let slot = if age <= 4 {
                            0
                        } else if age <= 19 {
                            1
                        } else if age <= 59 {
                            2
                        } else {
                            3
                        };
                        raw[slot] += quantity;
                    }
                    masses[0] += raw[0] * scale;
                    masses[1] += raw[1] * scale;
                    masses[2] += raw[2] * scale;
                    masses[3] += raw[3] * scale;
                }
                masses[4] += bucket.mature;
                masses[5] += bucket.initial;
            } else {
                let depth = ((((bucket.low + bucket.high) * 0.5) * inv_close) - 1.0).max(0.0);
                let depth_div_120 = depth / 120.0;
                if !bucket.cohorts.is_empty() {
                    let mut raw = [0.0; 4];
                    let mut raw_weighted = 0.0;
                    let (head, tail) = bucket.cohorts.as_slices();
                    for &(born, quantity) in head.iter().chain(tail) {
                        let age = observed - born;
                        let slot = if age <= 4 {
                            0
                        } else if age <= 19 {
                            1
                        } else if age <= 59 {
                            2
                        } else {
                            3
                        };
                        raw[slot] += quantity;
                        raw_weighted += quantity * (age + 1).min(loss_run) as f64;
                    }
                    masses[0] += raw[0] * scale;
                    masses[1] += raw[1] * scale;
                    masses[2] += raw[2] * scale;
                    masses[3] += raw[3] * scale;
                    weighted += raw_weighted * scale * depth_div_120;
                }
                masses[4] += bucket.mature;
                masses[5] += bucket.initial;
                weighted += (bucket.mature + bucket.initial) * depth_div_120 * loss_run as f64;
                if !bucket.recovered && loss_run < 120 {
                    unknown += bucket.initial;
                }
            }
        }
        snapshot.holder_age_pcts = self.holder_ages.as_ref().map(|ages| {
            ages.snapshot_holder_totals(self.observed_days)
                .map(|[new5, ge20, init, total]| {
                    [
                        (total > EPS && self.observed_days >= 5).then(|| 100.0 * new5 / total),
                        (total > EPS && self.observed_days >= 21).then(|| 100.0 * ge20 / total),
                        (total > EPS).then(|| 100.0 * init / total),
                    ]
                })
        });
        snapshot.age_summary =
            (self.version == CYQ_CHEN_FEATURE_VERSION && self.observed_days > 0 && mass > EPS)
                .then(|| ChenChipAgeSummary {
                    version: CYQ_CHEN_AGE_SUMMARY_VERSION,
                    trade_date: self.trade_date.clone().unwrap_or_default(),
                    observation_start_date: self.observation_start_date.clone(),
                    observed_days: self.observed_days,
                    clock: "quoteUpdates".into(),
                    model: "mixedProportionalSurvival".into(),
                    total_mass: mass,
                    masses,
                    new5_pct: (self.observed_days >= 5).then_some(masses[0] / mass * 100.0),
                    known_ge20_pct: (self.observed_days >= 21)
                        .then_some(masses[2..5].iter().sum::<f64>() / mass * 100.0),
                    initial_pct: masses[5] / mass * 100.0,
                    holder_age_pcts: snapshot.holder_age_pcts,
                });
        snapshot.feature_version = Some(self.version);
        snapshot.feature_days = Some(self.observed_days);
        snapshot.unknown_trapped = (mass > EPS).then_some(unknown / mass);
        snapshot.trap_coef = (mass > EPS
            && snapshot.close > EPS
            && weighted.is_finite()
            && self.observed_days >= 120
            && unknown <= EPS)
            .then_some(weighted / mass);
        snapshot.real_loss20 =
            (self.losses.len() == 20).then(|| self.losses.iter().sum::<f64>() / 20.0);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::data::RowData;
    use crate::data::cyq_chen::buckets::build_snapshot;
    use crate::data::cyq_chen::test_support::{assert_close, sample_config};
    use crate::data::cyq_chen::{
        ChenChipConfig,
        compute_chen_chip_snapshots_from_initial_bins_with_compiled_config_with_features,
        compute_chen_chip_snapshots_with_compiled_config_with_features,
    };

    #[test]
    fn dated_cohorts_match_dense_ledger_and_checkpoint_resume() {
        let mut buckets = (0..12)
            .map(|index| ChipBucket {
                price_low: 8.0 + index as f64,
                price_high: 9.0 + index as f64,
                main_chip: 50.0 / 12.0,
                retail_chip: 50.0 / 12.0,

                origin: None,
                rateo: None,
                rateh: None,
                ratel: None,
                ratec: None,
                sell_bias: None,
            })
            .collect::<Vec<_>>();
        let mut state = ChenChipFeatureState::default();
        state.align(&buckets).unwrap();
        let mut dense = vec![(vec![0.0; 121], 100.0 / 12.0); buckets.len()];
        for day in 0..700 {
            state.align(&buckets).unwrap();
            let before = buckets
                .iter()
                .map(ChipBucket::total_chip)
                .collect::<Vec<_>>();
            let survival = if day % 173 == 172 {
                0.0
            } else if day % 17 == 0 {
                1.0
            } else if (200..330).contains(&day) {
                // Drive the shared scale across its rebase threshold while one bucket keeps trading.
                1e-4
            } else {
                0.97
            };
            let after_sell = before.iter().map(|q| q * survival).collect::<Vec<_>>();
            let sold = before.iter().sum::<f64>() - after_sell.iter().sum::<f64>();
            let mut after_buy = after_sell.clone();
            after_buy[(day / 31) % buckets.len()] += sold;
            let normalization = 100.0 / after_buy.iter().sum::<f64>();
            for (bucket, q) in buckets.iter_mut().zip(&after_buy) {
                bucket.main_chip = q * normalization * 0.5;
                bucket.retail_chip = q * normalization * 0.5;
            }
            for (index, (ages, initial)) in dense.iter_mut().enumerate() {
                let survival = if before[index] > EPS {
                    (after_sell[index] / before[index]).clamp(0.0, 1.0)
                } else {
                    0.0
                };
                // Independent reference: the original dense age update.
                *initial *= survival;
                for q in ages.iter_mut() {
                    *q *= survival;
                }
                ages[120] += ages[119];
                ages.copy_within(0..119, 1);
                ages[0] = (after_buy[index] - after_sell[index]).max(0.0);
                let total = ages.iter().sum::<f64>() + *initial;
                let scale = if total > EPS {
                    buckets[index].total_chip() / total
                } else {
                    0.0
                };
                *initial *= scale;
                for q in ages.iter_mut() {
                    *q *= scale;
                }
            }
            let bar = ChenChipBar {
                trade_date: format!("{day:08}"),
                open: 12.0,
                high: 13.0,
                low: 11.0,
                close: if day % 151 < 130 { 10.0 } else { 20.0 },
                turnover_rate: (1.0 - survival) * 100.0,
                model_turnover_rate: (1.0 - survival) * 100.0,
            };
            state
                .observe(&bar, &buckets, &before, &after_sell, &after_buy)
                .unwrap();
            for (actual, (ages, initial)) in state.buckets.iter().zip(&dense) {
                for (age, expected) in ages.iter().enumerate() {
                    assert_close(
                        actual.age_mass(state.observed_days, age..age + 1),
                        *expected,
                    );
                }
                assert_close(actual.initial, *initial);
            }
            let mut snapshot = build_snapshot(&bar, &buckets).unwrap();
            state.fill_snapshot(&mut snapshot);
            let mut masses = [0.0; 6];
            let mut weighted = 0.0;
            for ((ages, initial), bucket) in dense.iter().zip(&state.buckets) {
                for (slot, range) in [0..5, 5..20, 20..60, 60..120, 120..121]
                    .into_iter()
                    .enumerate()
                {
                    masses[slot] += ages[range].iter().sum::<f64>();
                }
                masses[5] += initial;
                if bucket.loss_run > 0 {
                    let depth = (((bucket.low + bucket.high) / 2.0) / bar.close - 1.0).max(0.0);
                    for (age, q) in ages.iter().enumerate() {
                        weighted +=
                            q * depth * (age + 1).min(bucket.loss_run).min(120) as f64 / 120.0;
                    }
                    weighted += initial * depth * bucket.loss_run as f64 / 120.0;
                }
            }
            for (actual, expected) in snapshot
                .age_summary
                .as_ref()
                .unwrap()
                .masses
                .iter()
                .zip(masses)
            {
                assert_close(*actual, expected);
            }
            if let Some(trap) = snapshot.trap_coef {
                assert_close(trap, weighted / snapshot.total_chips);
            }
            if day % 97 == 96 {
                let encoded = serde_json::to_string(&state).unwrap();
                assert!(!encoded.contains("\"ages\""));
                state = serde_json::from_str(&encoded).unwrap();
                state.validate(&bar.trade_date, &snapshot.bins).unwrap();
            }
        }
    }

    #[test]
    fn coefficient_tracks_known_time_resets_and_unknown_saturation() {
        let mut buckets = vec![ChipBucket {
            price_low: 11.0,
            price_high: 13.0,
            main_chip: 50.0,
            retail_chip: 50.0,

            origin: None,
            rateo: None,
            rateh: None,
            ratel: None,
            ratec: None,
            sell_bias: None,
        }];
        let mut state = ChenChipFeatureState::default();
        let mut bar = ChenChipBar {
            trade_date: "00000001".into(),
            open: 10.0,
            high: 10.0,
            low: 10.0,
            close: 10.0,
            turnover_rate: 0.0,
            model_turnover_rate: 0.0,
        };
        for day in 1..=120 {
            bar.trade_date = format!("{day:08}");
            state.align(&buckets).unwrap();
            state
                .observe(&bar, &buckets, &[100.0], &[100.0], &[100.0])
                .unwrap();
            let mut snapshot = build_snapshot(&bar, &buckets).unwrap();
            state.fill_snapshot(&mut snapshot);
            if day == 1 {
                let age = snapshot.age_summary.as_ref().unwrap();
                assert_eq!(age.new5_pct, None);
                assert_eq!(age.known_ge20_pct, None);
                assert_close(age.initial_pct, 100.0);
            }
            if day == 19 {
                assert!(snapshot.real_loss20.is_none());
            }
            if day == 20 {
                assert_eq!(snapshot.real_loss20, Some(0.0));
            }
            if day == 119 {
                assert!(snapshot.trap_coef.is_none());
                assert_close(snapshot.unknown_trapped.unwrap(), 1.0);
            }
            if day == 120 {
                assert_close(snapshot.trap_coef.unwrap(), 0.2);
                assert_close(snapshot.unknown_trapped.unwrap(), 0.0);
                assert_eq!(snapshot.real_loss20, Some(0.0));
            }
        }
        for (day, price, expected) in [
            (121, 12.0, 0.0),
            (122, 10.0, 0.2 / 120.0),
            (123, 10.0, 0.2 * 2.0 / 120.0),
        ] {
            bar.trade_date = format!("{day:08}");
            bar.close = price;
            state.align(&buckets).unwrap();
            state
                .observe(&bar, &buckets, &[100.0], &[100.0], &[100.0])
                .unwrap();
            let mut snapshot = build_snapshot(&bar, &buckets).unwrap();
            state.fill_snapshot(&mut snapshot);
            assert_close(snapshot.trap_coef.unwrap(), expected);
        }
        bar.trade_date = "00000124".into();
        state.align(&buckets).unwrap();
        state
            .observe(&bar, &buckets, &[100.0], &[50.0], &[100.0])
            .unwrap();
        let mut snapshot = build_snapshot(&bar, &buckets).unwrap();
        state.fill_snapshot(&mut snapshot);
        assert_close(
            snapshot.trap_coef.unwrap(),
            0.2 * (0.5 * 3.0 / 120.0 + 0.5 / 120.0),
        );
        assert_close(snapshot.real_loss20.unwrap(), 0.5 * (2.0 / 22.0) / 20.0);
        let age = snapshot.age_summary.as_ref().unwrap();
        assert_close(age.masses[0], 50.0);
        assert_close(age.masses[5], 50.0);
        assert_close(age.initial_pct, 50.0);
        assert_eq!(age.observation_start_date.as_deref(), Some("00000001"));
        assert_close(state.buckets[0].total(), 100.0);
        buckets[0].main_chip = 20.0;
        buckets[0].retail_chip = 80.0;
        bar.trade_date = "00000125".into();
        state.align(&buckets).unwrap();
        state
            .observe(&bar, &buckets, &[100.0], &[100.0], &[100.0])
            .unwrap();
        assert_close(*state.losses.last().unwrap(), 0.0);
    }

    #[test]
    fn coefficient_weights_depth_and_time_per_lot_without_market_size_bias() {
        let buckets = vec![
            ChipBucket {
                price_low: 11.0,
                price_high: 13.0,
                main_chip: 60.0,
                retail_chip: 0.0,

                origin: None,
                rateo: None,
                rateh: None,
                ratel: None,
                ratec: None,
                sell_bias: None,
            },
            ChipBucket {
                price_low: 19.0,
                price_high: 21.0,
                main_chip: 40.0,
                retail_chip: 0.0,

                origin: None,
                rateo: None,
                rateh: None,
                ratel: None,
                ratec: None,
                sell_bias: None,
            },
        ];
        let bar = ChenChipBar {
            trade_date: "20240101".into(),
            open: 10.0,
            high: 10.0,
            low: 10.0,
            close: 10.0,
            turnover_rate: 0.0,
            model_turnover_rate: 0.0,
        };
        let mut state = ChenChipFeatureState::default();
        state.align(&buckets).unwrap();
        state.version = CYQ_CHEN_FEATURE_VERSION;
        state.observed_days = 120;
        state.buckets[0].loss_run = 120;
        state.buckets[0].initial = 0.0;
        state.buckets[0].cohorts.push_back((91, 60.0));
        state.buckets[0].cohort_total = Some(60.0);
        state.buckets[1].loss_run = 120;
        let mut snapshot = build_snapshot(&bar, &buckets).unwrap();
        state.fill_snapshot(&mut snapshot);
        assert_close(snapshot.trap_coef.unwrap(), 0.6 * 0.2 * 0.25 + 0.4 * 1.0);
        let mut scaled = state.clone();
        for bucket in &mut scaled.buckets {
            bucket.low *= 10.0;
            bucket.high *= 10.0;
            bucket.initial *= 10.0;
            bucket.scale *= 10.0;
            bucket.mature *= 10.0;
        }
        snapshot.close *= 10.0;
        snapshot.total_chips *= 10.0;
        scaled.fill_snapshot(&mut snapshot);
        assert_close(snapshot.trap_coef.unwrap(), 0.43);
        snapshot.close = 10.0;
        snapshot.total_chips = 100.0;
        state.buckets[0].low = 13.0;
        state.buckets[0].high = 15.0;
        state.fill_snapshot(&mut snapshot);
        assert_close(snapshot.trap_coef.unwrap(), 0.46);
        state.buckets[1].loss_run = 60;
        state.buckets[1].recovered = true;
        state.fill_snapshot(&mut snapshot);
        assert_close(snapshot.trap_coef.unwrap(), 0.26);
        state.buckets[0].initial = 60.0;
        state.buckets[0].cohorts.clear();
        state.buckets[0].cohort_total = Some(0.0);
        for bucket in &mut state.buckets {
            bucket.low = 49.0;
            bucket.high = 51.0;
            bucket.loss_run = 120;
        }
        state.fill_snapshot(&mut snapshot);
        assert_close(snapshot.trap_coef.unwrap(), 4.0);
    }

    #[test]
    fn feature_checkpoint_resume_matches_replay_with_expansion_and_zero_turnover() {
        let dates = (0..150)
            .map(|day| {
                (chrono::NaiveDate::from_ymd_opt(2024, 1, 1).unwrap() + chrono::Duration::days(day))
                    .format("%Y%m%d")
                    .to_string()
            })
            .collect::<Vec<_>>();
        let prices = (0..150)
            .map(|day| {
                Some(if day < 125 {
                    12.0
                } else if day < 140 {
                    8.0
                } else {
                    15.0
                })
            })
            .collect::<Vec<_>>();
        let row = RowData {
            trade_dates: dates,
            cols: HashMap::from([
                ("O".into(), prices.clone()),
                ("H".into(), prices.clone()),
                ("L".into(), prices.clone()),
                ("C".into(), prices),
                (
                    "TOR".into(),
                    (0..150)
                        .map(|day| {
                            Some(if day == 130 {
                                0.0
                            } else if day == 135 {
                                100.0
                            } else {
                                10.0
                            })
                        })
                        .collect(),
                ),
            ]),
        };
        let config = ChenChipConfig {
            warmup_days: 120,
            bucket_pct: 0.3,
        };
        let chip = sample_config().compile().unwrap();
        let mut full_state = ChenChipFeatureState::default();
        let full = compute_chen_chip_snapshots_with_compiled_config_with_features(
            &row,
            &row.trade_dates[120],
            &chip,
            config,
            &mut full_state,
        )
        .unwrap();
        let split = RowData {
            trade_dates: row.trade_dates[..133].to_vec(),
            cols: row
                .cols
                .iter()
                .map(|(key, values)| (key.clone(), values[..133].to_vec()))
                .collect(),
        };
        let mut split_state = ChenChipFeatureState::default();
        let head = compute_chen_chip_snapshots_with_compiled_config_with_features(
            &split,
            &split.trade_dates[120],
            &chip,
            config,
            &mut split_state,
        )
        .unwrap();
        let last = head.last().unwrap();
        let encoded = serde_json::to_string(&split_state).unwrap();
        let mut restored: ChenChipFeatureState = serde_json::from_str(&encoded).unwrap();
        restored
            .validate(last.trade_date.as_deref().unwrap(), &last.bins)
            .unwrap();
        let tail =
            compute_chen_chip_snapshots_from_initial_bins_with_compiled_config_with_features(
                &row,
                &row.trade_dates[133],
                &last.bins,
                &[],
                &chip,
                config,
                &mut restored,
            )
            .unwrap();
        for (actual, expected) in head.iter().chain(&tail).zip(&full) {
            assert_close(actual.trap_coef.unwrap(), expected.trap_coef.unwrap());
            assert_close(actual.real_loss20.unwrap(), expected.real_loss20.unwrap());
            assert_eq!(actual.feature_days, expected.feature_days);
            let actual_age = actual.age_summary.as_ref().unwrap();
            let expected_age = expected.age_summary.as_ref().unwrap();
            for (a, b) in actual_age.masses.iter().zip(expected_age.masses) {
                assert_close(*a, b);
            }
            assert_eq!(actual_age.observed_days, expected_age.observed_days);
            assert_close(actual.total_chips, expected.total_chips);
        }
        assert_eq!(restored.losses, full_state.losses);
        assert_eq!(restored.trade_date, full_state.trade_date);
        restored.version = 1;
        assert!(
            restored
                .validate(
                    full.last().unwrap().trade_date.as_deref().unwrap(),
                    &full.last().unwrap().bins
                )
                .is_err()
        );
    }
}
