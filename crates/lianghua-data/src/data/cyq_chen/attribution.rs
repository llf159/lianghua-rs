//! Optional test-only source ledger. It observes settlement; it never changes orders.
use super::{ages::HolderAgeState, simulate::strategy_bias_at, *};
use std::collections::HashMap;

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ChenChipAttribution {
    pub anchor_date: String,
    pub unavailable_reason: Option<String>,
    pub days: Vec<ChenChipAttributionDay>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ChenChipAttributionDay {
    pub trade_date: String,
    pub sources: Vec<ChenChipAttributionSource>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub triggers: Vec<ChenChipRuleTrigger>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ChenChipRuleTrigger {
    pub rule_index: usize,
    pub name: String,
    pub holder: ChipHolder,
    pub direction: ChipDirection,
    pub bias: f64,
    pub effective_bias: f64,
    pub triggered_buckets: usize,
    pub total_buckets: usize,
    pub volume: f64,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ChenChipAttributionSource {
    pub name: String,
    pub holder: ChipHolder,
    pub kind: String,
    pub rule_index: Option<usize>,
    pub bought: f64,
    pub sold: f64,
    pub total_bought: f64,
    pub total_sold: f64,
    pub remaining: f64,
    pub anchor_mass: Option<f64>,
    pub old_remaining: Option<f64>,
    pub added_remaining: Option<f64>,
}

struct SourceLot {
    born: Option<usize>,
    source: usize,
    quantity: f64,
    old: bool,
}

#[derive(Default)]
struct SourceBucket {
    lots: Vec<SourceLot>,
    before: Vec<(Option<usize>, [f64; 2])>,
    after_sell: [f64; 2],
}

pub(in crate::data) struct ChenChipAttributionCapture {
    pub result: ChenChipAttribution,
    pub(super) day_triggers: Vec<ChenChipRuleTrigger>,
    sources: Vec<ChenChipAttributionSource>,
    buckets: HashMap<(u64, u64), SourceBucket>,
    anchored: bool,
    uses_age: bool,
    merge_age: Option<usize>,
}

impl ChenChipAttributionCapture {
    pub(super) fn new(config: &CompiledChipChangeConfig, anchor_date: &str) -> Self {
        let mut sources = config
            .strategies
            .iter()
            .enumerate()
            .filter(|(_, rule)| rule.direction == ChipDirection::Buy)
            .map(|(index, rule)| (rule.name.clone(), rule.holder, "rule", Some(index)))
            .collect::<Vec<_>>();
        for holder in [ChipHolder::Main, ChipHolder::Retail] {
            sources.push(("初始未知库存".into(), holder, "initial", None));
            sources.push(("无买方偏好承接".into(), holder, "fallback", None));
        }
        Self {
            result: ChenChipAttribution {
                anchor_date: anchor_date.into(),
                unavailable_reason: Some(
                    "基准日不在本次输出的有效报价中，请选择快照日期后重新计算".into(),
                ),
                days: Vec::new(),
            },
            day_triggers: Vec::new(),
            sources: sources
                .into_iter()
                .map(
                    |(name, holder, kind, rule_index)| ChenChipAttributionSource {
                        name,
                        holder,
                        kind: kind.into(),
                        rule_index,
                        bought: 0.0,
                        sold: 0.0,
                        total_bought: 0.0,
                        total_sold: 0.0,
                        remaining: 0.0,
                        anchor_mass: None,
                        old_remaining: None,
                        added_remaining: None,
                    },
                )
                .collect(),
            buckets: HashMap::new(),
            anchored: false,
            uses_age: config.strategies.iter().any(|rule| rule.sell_uses_age),
            merge_age: if config.strategies.iter().any(|rule| rule.sell_uses_age) {
                config
                    .age_boundaries
                    .as_ref()
                    .and_then(|ages| ages.last().copied())
            } else {
                Some(0)
            },
        }
    }

    pub(super) fn begin_day(&mut self, buckets: &[ChipBucket], ages: &HolderAgeState, day: usize) {
        self.day_triggers.clear();
        for source in &mut self.sources {
            source.bought = 0.0;
            source.sold = 0.0;
        }
        for (index, bucket) in buckets.iter().enumerate() {
            let state = self
                .buckets
                .entry((bucket.price_low.to_bits(), bucket.price_high.to_bits()))
                .or_insert_with(|| SourceBucket {
                    lots: self
                        .sources
                        .iter()
                        .enumerate()
                        .filter(|(_, s)| s.kind == "initial")
                        .map(|(source, s)| SourceLot {
                            born: None,
                            source,
                            old: false,
                            quantity: if s.holder == ChipHolder::Main {
                                bucket.main_chip
                            } else {
                                bucket.retail_chip
                            },
                        })
                        .filter(|lot| lot.quantity > 0.0)
                        .collect(),
                    ..Default::default()
                });
            if self.uses_age {
                ages.sell_groups(index, day, &mut state.before);
            } else {
                state.before.clear();
                state
                    .before
                    .push((Some(0), [bucket.main_chip, bucket.retail_chip]));
            }
        }
    }

    pub(super) fn record_sell(
        &mut self,
        buckets: &[ChipBucket],
        ages: &HolderAgeState,
        config: &CompiledChipChangeConfig,
        day: usize,
    ) -> Result<(), String> {
        let mut after = Vec::new();
        for (index, bucket) in buckets.iter().enumerate() {
            let state = self
                .buckets
                .get_mut(&(bucket.price_low.to_bits(), bucket.price_high.to_bits()))
                .unwrap();
            if self.uses_age {
                ages.sell_groups(index, day, &mut after);
            } else {
                after.clear();
                after.push((Some(0), [bucket.main_chip, bucket.retail_chip]));
            }
            for lot in &mut state.lots {
                let group = if self.uses_age {
                    lot.born.map(|born| {
                        config
                            .age_boundaries
                            .as_ref()
                            .map_or(day - born, |boundaries| {
                                *boundaries
                                    .iter()
                                    .rev()
                                    .find(|age| **age <= day - born)
                                    .unwrap()
                            })
                    })
                } else {
                    Some(0)
                };
                let source = &mut self.sources[lot.source];
                let holder = usize::from(source.holder == ChipHolder::Retail);
                let before = state
                    .before
                    .iter()
                    .find(|(age, _)| *age == group)
                    .map_or(0.0, |(_, q)| q[holder]);
                let remaining = after
                    .iter()
                    .find(|(age, _)| *age == group)
                    .map_or(0.0, |(_, q)| q[holder]);
                if before <= 0.0 && lot.quantity > EPS {
                    return Err("行为批次缺少对应年龄库存".into());
                }
                let sold = lot.quantity
                    * if before > 0.0 {
                        (1.0 - remaining / before).clamp(0.0, 1.0)
                    } else {
                        0.0
                    };
                lot.quantity -= sold;
                source.sold += sold;
                source.total_sold += sold;
            }
            state.lots.retain(|lot| lot.quantity > 0.0);
            state.after_sell = [bucket.main_chip, bucket.retail_chip];
        }
        Ok(())
    }

    pub(super) fn record_buy(
        &mut self,
        buckets: &[ChipBucket],
        runtime: &mut Runtime,
        config: &CompiledChipChangeConfig,
        len: usize,
        index: usize,
        day: usize,
    ) -> Result<(), String> {
        let mut positive = vec![0.0; self.sources.len()];
        let mut raw_biases: Vec<Option<f64>> = vec![None; self.sources.len()];
        let mut totals = [0.0; 2];
        for (source_index, source) in self.sources.iter().enumerate() {
            if let Some(rule) = source.rule_index {
                let eff = strategy_bias_at(runtime, &config.strategies[rule], len, index)?;
                raw_biases[source_index] = eff;
                positive[source_index] = eff.unwrap_or(0.0).max(0.0);
                totals[usize::from(source.holder == ChipHolder::Retail)] += positive[source_index];
            }
        }
        for bucket in buckets {
            let state = self
                .buckets
                .get_mut(&(bucket.price_low.to_bits(), bucket.price_high.to_bits()))
                .unwrap();
            for (holder, current) in [bucket.main_chip, bucket.retail_chip]
                .into_iter()
                .enumerate()
            {
                let bought = (current - state.after_sell[holder]).max(0.0);
                for (source_index, source) in self.sources.iter_mut().enumerate() {
                    if usize::from(source.holder == ChipHolder::Retail) != holder {
                        continue;
                    }
                    let share = if totals[holder] > 0.0 {
                        positive[source_index] / totals[holder]
                    } else {
                        if source.kind == "fallback" { 1.0 } else { 0.0 }
                    };
                    let quantity = bought * share;
                    if quantity > 0.0 {
                        state.lots.push(SourceLot {
                            born: Some(day),
                            source: source_index,
                            quantity,
                            old: false,
                        });
                        source.bought += quantity;
                        source.total_bought += quantity;
                    }
                }
            }
        }
        for (source_index, source) in self.sources.iter().enumerate() {
            if let (Some(rule_index), Some(effective_bias)) =
                (source.rule_index, raw_biases[source_index])
            {
                let rule = &config.strategies[rule_index];
                self.day_triggers.push(ChenChipRuleTrigger {
                    rule_index,
                    name: rule.name.clone(),
                    holder: rule.holder,
                    direction: ChipDirection::Buy,
                    bias: rule.value,
                    effective_bias,
                    triggered_buckets: 1,
                    total_buckets: 1,
                    volume: source.bought,
                });
            }
        }
        Ok(())
    }

    pub(super) fn normalize(&mut self, buckets: &[ChipBucket]) {
        for bucket in buckets {
            let Some(state) = self
                .buckets
                .get_mut(&(bucket.price_low.to_bits(), bucket.price_high.to_bits()))
            else {
                continue;
            };
            for (holder, current) in [bucket.main_chip, bucket.retail_chip]
                .into_iter()
                .enumerate()
            {
                let tracked = state
                    .lots
                    .iter()
                    .filter(|lot| {
                        usize::from(self.sources[lot.source].holder == ChipHolder::Retail) == holder
                    })
                    .map(|lot| lot.quantity)
                    .sum::<f64>();
                let ratio = if tracked > 0.0 {
                    current / tracked
                } else {
                    0.0
                };
                for lot in &mut state.lots {
                    if usize::from(self.sources[lot.source].holder == ChipHolder::Retail) == holder
                    {
                        lot.quantity *= ratio;
                    }
                }
            }
            state.lots.retain(|lot| lot.quantity > 0.0);
        }
    }

    pub(super) fn finish_day(
        &mut self,
        buckets: &[ChipBucket],
        date: &str,
        output_start: &str,
        day: usize,
    ) -> Result<(), String> {
        if date == self.result.anchor_date && date >= output_start {
            self.anchored = true;
            self.result.unavailable_reason = None;
            for state in self.buckets.values_mut() {
                for lot in &mut state.lots {
                    lot.old = true;
                }
            }
        }
        for source in &mut self.sources {
            source.remaining = 0.0;
            source.old_remaining = self.anchored.then_some(0.0);
            source.added_remaining = self.anchored.then_some(0.0);
        }
        for bucket in buckets {
            let state = self
                .buckets
                .get_mut(&(bucket.price_low.to_bits(), bucket.price_high.to_bits()))
                .unwrap();
            for (holder, current) in [bucket.main_chip, bucket.retail_chip]
                .into_iter()
                .enumerate()
            {
                let tracked = state
                    .lots
                    .iter()
                    .filter(|lot| {
                        usize::from(self.sources[lot.source].holder == ChipHolder::Retail) == holder
                    })
                    .map(|lot| lot.quantity)
                    .sum::<f64>();
                if (tracked - current).abs() > 1e-8 {
                    return Err("行为批次与原生库存不一致".into());
                }
                for lot in &mut state.lots {
                    let source = &mut self.sources[lot.source];
                    if usize::from(source.holder == ChipHolder::Retail) != holder {
                        continue;
                    }
                    lot.quantity *= if tracked > 0.0 {
                        current / tracked
                    } else {
                        0.0
                    };
                    source.remaining += lot.quantity;
                    if self.anchored {
                        if lot.old {
                            *source.old_remaining.as_mut().unwrap() += lot.quantity;
                        } else {
                            *source.added_remaining.as_mut().unwrap() += lot.quantity;
                        }
                    }
                }
            }
        }
        // After the final age boundary, future sell preferences cannot distinguish
        // acquisition days. Merge only within the same source and anchor side.
        if let Some(age) = self.merge_age {
            for state in self.buckets.values_mut() {
                let mut mature = HashMap::<(usize, bool), f64>::new();
                state.lots.retain(|lot| {
                    if lot.born.is_some_and(|born| day - born >= age) {
                        *mature.entry((lot.source, lot.old)).or_default() += lot.quantity;
                        false
                    } else {
                        true
                    }
                });
                state.lots.extend(
                    mature
                        .into_iter()
                        .map(|((source, old), quantity)| SourceLot {
                            born: Some(day.saturating_sub(age)),
                            source,
                            old,
                            quantity,
                        }),
                );
            }
        }
        if date == self.result.anchor_date && self.anchored {
            for source in &mut self.sources {
                source.anchor_mass = Some(source.remaining);
            }
        }
        if date >= output_start {
            self.result.days.push(ChenChipAttributionDay {
                trade_date: date.into(),
                sources: self.sources.clone(),
                triggers: std::mem::take(&mut self.day_triggers),
            });
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::super::test_support::{assert_close, sample_row_data};
    use super::*;

    #[test]
    fn attribution_preserves_trades_and_tracks_age_selective_sources() {
        let mut row = sample_row_data();
        for field in ["O", "H", "L", "C"] {
            row.cols
                .insert(field.into(), vec![Some(10.0); row.trade_dates.len()]);
        }
        row.cols
            .insert("TOR".into(), vec![Some(20.0); row.trade_dates.len()]);
        for age_condition in ["AGE>=2", "AGE+0>=2", "C>0"] {
            let config = ChipChangeConfig::from_toml_str(&format!(
                r#"
version=5
sell_fallback="proportional"
[[strategy]]
name="source one"
holder="main"
direction="buy"
when="C>0"
bias=1
[[strategy]]
name="source two"
holder="main"
direction="buy"
when="C>0"
bias=2
[[strategy]]
name="negative preference"
holder="main"
direction="buy"
when="C>0"
bias=-1
[[strategy]]
name="retail demand"
holder="retail"
direction="buy"
when="C>0"
bias=1
[[strategy]]
name="older main sell"
holder="main"
direction="sell"
when="{age_condition}"
bias=4
[[strategy]]
name="retail supply"
holder="retail"
direction="sell"
when="C>0"
bias=1
"#
            ))
            .unwrap()
            .compile()
            .unwrap();
            let compute = ChenChipConfig {
                warmup_days: 0,
                bucket_pct: 1.0,
            };
            let plain = compute_chen_chip_snapshots_with_compiled_config(
                &row,
                &row.trade_dates[0],
                &config,
                compute,
            )
            .unwrap();
            let (snapshots, _, attribution) = compute_chen_chip_test(
                &row,
                &row.trade_dates[0],
                &config,
                compute,
                None,
                Some(&row.trade_dates[1]),
            )
            .unwrap();
            let attribution = attribution.unwrap();
            assert!(attribution.unavailable_reason.is_none());
            let day0_main_bought = snapshots[0].flow.as_ref().unwrap().main_bought;
            assert_close(
                attribution.days[0].sources[0].bought,
                day0_main_bought / 3.0,
            );
            assert_close(
                attribution.days[0].sources[1].bought,
                day0_main_bought * 2.0 / 3.0,
            );
            for ((snapshot, expected), day) in snapshots.iter().zip(&plain).zip(&attribution.days) {
                assert_close(snapshot.main_total, expected.main_total);
                match (snapshot.main_avg_cost, expected.main_avg_cost) {
                    (Some(a), Some(b)) => assert_close(a, b),
                    (None, None) => {}
                    (a, b) => panic!("main_avg_cost mismatch: {a:?} vs {b:?}"),
                }
                for holder in [ChipHolder::Main, ChipHolder::Retail] {
                    let sources = day
                        .sources
                        .iter()
                        .filter(|source| source.holder == holder)
                        .collect::<Vec<_>>();
                    assert_close(
                        sources.iter().map(|s| s.remaining).sum(),
                        if holder == ChipHolder::Main {
                            snapshot.main_total
                        } else {
                            snapshot.retail_total
                        },
                    );
                    let flow = snapshot.flow.as_ref().unwrap();
                    assert_close(
                        sources.iter().map(|s| s.bought).sum(),
                        if holder == ChipHolder::Main {
                            flow.main_bought
                        } else {
                            flow.retail_bought
                        },
                    );
                    assert_close(
                        sources.iter().map(|s| s.sold).sum(),
                        if holder == ChipHolder::Main {
                            flow.main_sold
                        } else {
                            flow.retail_sold
                        },
                    );
                }
                assert_close(day.sources[2].total_bought, 0.0);
                assert_close(day.sources[1].remaining, day.sources[0].remaining * 2.0);
                for source in &day.sources {
                    if let Some(old) = source.old_remaining {
                        assert_close(old + source.added_remaining.unwrap(), source.remaining);
                        assert!(old <= source.anchor_mass.unwrap() + 1e-8);
                    }
                    let initial = if source.kind == "initial" { 50.0 } else { 0.0 };
                    assert_close(
                        initial + source.total_bought - source.total_sold,
                        source.remaining,
                    );
                }
            }
            let last = attribution.days.last().unwrap();
            assert!(last.sources[0].old_remaining.unwrap() < last.sources[0].anchor_mass.unwrap());
            assert!(last.sources[0].added_remaining.unwrap() > 0.0);
            if age_condition.contains("AGE") {
                // Unknown seed is not old known inventory; age rules leave it separate.
                assert_close(
                    last.sources
                        .iter()
                        .find(|s| s.kind == "initial" && s.holder == ChipHolder::Main)
                        .unwrap()
                        .remaining,
                    50.0,
                );
            }
        }
        // No demand uses the engine's retail fallback, not a fabricated rule source.
        let empty =
            ChipChangeConfig::from_toml_str("version=5\nsell_fallback='proportional'\nstrategy=[]")
                .unwrap()
                .compile()
                .unwrap();
        let (_, _, attribution) = compute_chen_chip_test(
            &row,
            &row.trade_dates[0],
            &empty,
            ChenChipConfig {
                warmup_days: 0,
                bucket_pct: 1.0,
            },
            None,
            Some(&row.trade_dates[1]),
        )
        .unwrap();
        assert_close(
            attribution.unwrap().days[0]
                .sources
                .iter()
                .find(|s| s.kind == "fallback" && s.holder == ChipHolder::Retail)
                .unwrap()
                .bought,
            super::super::CHEN_NORMAL_TURNOVER,
        );
    }

    #[test]
    fn attribution_records_four_dim_triggers_and_volumes() {
        let mut row = sample_row_data();
        for field in ["O", "H", "L", "C"] {
            row.cols
                .insert(field.into(), vec![Some(10.0); row.trade_dates.len()]);
        }
        row.cols
            .insert("TOR".into(), vec![Some(20.0); row.trade_dates.len()]);
        let config = ChipChangeConfig::from_toml_str(
            r#"
version=5
sell_fallback="proportional"
[[strategy]]
name="main_buy_a"
holder="main"
direction="buy"
when="C>0"
bias=2
[[strategy]]
name="retail_buy_a"
holder="retail"
direction="buy"
when="C>0"
bias=1
[[strategy]]
name="main_sell_a"
holder="main"
direction="sell"
when="C>0"
bias=3
[[strategy]]
name="retail_sell_a"
holder="retail"
direction="sell"
when="C>0"
bias=1
"#,
        )
        .unwrap()
        .compile()
        .unwrap();
        let (snapshots, _, attribution) = compute_chen_chip_test(
            &row,
            &row.trade_dates[0],
            &config,
            ChenChipConfig {
                warmup_days: 0,
                bucket_pct: 1.0,
            },
            None,
            Some(&row.trade_dates[0]),
        )
        .unwrap();
        let day0 = &attribution.unwrap().days[0];
        let flow0 = snapshots[0].flow.as_ref().unwrap();
        assert_eq!(day0.triggers.len(), 4);
        let buy_sum: f64 = day0
            .triggers
            .iter()
            .filter(|t| t.direction == ChipDirection::Buy)
            .map(|t| t.volume)
            .sum();
        let sell_sum: f64 = day0
            .triggers
            .iter()
            .filter(|t| t.direction == ChipDirection::Sell)
            .map(|t| t.volume)
            .sum();
        assert_close(buy_sum, flow0.main_bought + flow0.retail_bought);
        assert_close(sell_sum, flow0.rule_sold);
        for t in day0
            .triggers
            .iter()
            .filter(|t| t.direction == ChipDirection::Sell)
        {
            assert!(t.triggered_buckets > 0);
            assert_eq!(t.triggered_buckets, t.total_buckets);
        }
    }
}
