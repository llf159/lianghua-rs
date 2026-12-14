use crate::data::cyq_chen::bars::compute_bucket_rate_series;
use crate::data::cyq_chen::buckets::{
    apply_weighted_sell, find_bucket_containing_price, holder_chip_entries, nearest_bucket_index,
};
use crate::data::cyq_chen::{
    ChenChipBar, ChipBucket, ChipDirection, ChipHolder, CompiledChipChangeConfig, EPS, SellEntry,
};

use crate::expr::eval::Runtime;
use crate::expr::eval::Value;
use crate::expr::parser::Stmts;
use std::collections::HashMap;
use std::sync::Arc;
pub(super) struct SellBiasHistory {
    biases: Vec<(f64, f64)>,
    rule_triggers: Vec<Vec<usize>>,
    // Keep static trigger masks after the first dynamic rule to preserve bias addition order.
    tail_triggers: Vec<(usize, Option<Vec<bool>>)>,
    expression_caches: Vec<(String, Value)>,
}

pub(super) fn write_main_ratio_for_day(
    buckets: &[ChipBucket],
    main_ratio_history: &mut [Arc<Vec<Option<f64>>>],
    day_index: usize,
) {
    for (bucket, history) in buckets.iter().zip(main_ratio_history.iter_mut()) {
        let total = bucket.total_chip();
        let history_mut = Arc::make_mut(history);
        history_mut[day_index] = if total > EPS {
            Some(bucket.main_chip / total)
        } else {
            Some(0.0)
        };
    }
}

pub(super) fn apply_sell_for_day(
    buckets: &mut [ChipBucket],
    bars: &[Option<ChenChipBar>],
    bucket_runtime: &mut Runtime,
    chip_config: &CompiledChipChangeConfig,
    main_ratio_history: &[Arc<Vec<Option<f64>>>],
    sell_bias_cache: &mut HashMap<(u64, u64), SellBiasHistory>,
    day_index: usize,
    turnover_rate: f64,
    point_rates: bool,
    mut holder_ages: Option<(&mut super::ages::HolderAgeState, usize)>,
    sell_triggers: Option<&mut Vec<super::attribution::ChenChipRuleTrigger>>,
) -> Result<(f64, f64), String> {
    if turnover_rate <= EPS {
        return Ok((0.0, 0.0));
    }

    let track_triggers = sell_triggers.is_some();
    let mut triggered_buckets = if track_triggers {
        vec![0usize; chip_config.strategies.len()]
    } else {
        Vec::new()
    };
    let mut rule_volumes = if track_triggers {
        vec![0.0f64; chip_config.strategies.len()]
    } else {
        Vec::new()
    };
    let mut active_buckets = [0usize; 2];
    let mut bucket_fired: Vec<(usize, [Vec<usize>; 2])> = Vec::new();

    if chip_config.sell_uses_age
        && holder_ages
            .as_ref()
            .is_none_or(|(ages, _)| !ages.exact_ages)
    {
        return Err("AGE规则缺少精确年龄账本，请重建筹码".into());
    }
    let mut grouped_buckets = Vec::new();
    let mut group_quantities = Vec::new();
    let mut age_groups = Vec::new();
    let mut scoped_biases = Vec::new();
    let mut entries = Vec::new();
    let mut has_main_bias = false;
    let mut has_retail_bias = false;
    let (main_chip_total, retail_chip_total) = holder_chip_totals(buckets);
    let stock_gates = chip_config
        .strategies
        .iter()
        .map(|strategy| {
            strategy.stock_gate.as_ref().map_or(Ok(true), |gate| {
                bucket_runtime
                    .eval_program_bool_at(gate, day_index)
                    .map(|value| value.unwrap_or(false))
                    .map_err(|error| format!("策略 {} 背景计算错误: {}", strategy.name, error.msg))
            })
        })
        .collect::<Result<Vec<_>, String>>()?;

    // AGE rules whose stock background is false cannot change any age preference.
    // Use the original whole-bucket allocator for that day, with lazy age scaling.
    let age_scoped = chip_config
        .strategies
        .iter()
        .zip(&stock_gates)
        .any(|(rule, active)| rule.sell_uses_age && *active);
    let mut group_offsets = if age_scoped {
        vec![0; buckets.len() + 1]
    } else {
        Vec::new()
    };

    let mut point_strategies = Vec::new();
    if point_rates {
        if chip_config.sell_uses_bucket_dynamic_state {
            if !main_chip_total.is_finite() || !retail_chip_total.is_finite() {
                return Err("主力/散户总筹码出现非有限数值".to_string());
            }
            set_num_with_alias(
                bucket_runtime,
                "MAIN_CHIP_TOTAL",
                "main_chip_total",
                main_chip_total,
            );
            set_num_with_alias(
                bucket_runtime,
                "RETAIL_CHIP_TOTAL",
                "retail_chip_total",
                retail_chip_total,
            );
        }
        for (strategy_index, strategy) in chip_config
            .strategies
            .iter()
            .enumerate()
            .filter(|(_, strategy)| strategy.direction == ChipDirection::Sell)
        {
            if !stock_gates[strategy_index] {
                continue;
            }
            if strategy.sell_uses_age
                || strategy.sell_uses_bucket_state
                || condition_triggered_at(
                    bucket_runtime,
                    &strategy.optimized_when_ast,
                    &strategy.assigned_names,
                    &strategy.name,
                    bars.len(),
                    day_index,
                )?
            {
                point_strategies.push((strategy_index, strategy));
            }
        }
    }

    for bucket_index in 0..buckets.len() {
        if age_scoped {
            group_offsets[bucket_index + 1] = grouped_buckets.len();
        }
        if buckets[bucket_index].main_chip <= EPS && buckets[bucket_index].retail_chip <= EPS {
            continue;
        }
        if track_triggers {
            if buckets[bucket_index].main_chip > EPS {
                active_buckets[0] += 1;
            }
            if buckets[bucket_index].retail_chip > EPS {
                active_buckets[1] += 1;
            }
        }

        let cache_key = (
            buckets[bucket_index].price_low.to_bits(),
            buckets[bucket_index].price_high.to_bits(),
        );
        if point_rates {
            let bucket = &buckets[bucket_index];
            let bar = bars[day_index]
                .as_ref()
                .ok_or_else(|| format!("第{day_index}根K线缺少有效数据"))?;
            let cost = bucket.price();
            for (needed, (key, alias, price)) in chip_config.sell_rate_fields.iter().zip([
                ("RATEO", "rateo", bar.open),
                ("RATEH", "rateh", bar.high),
                ("RATEL", "ratel", bar.low),
                ("RATEC", "ratec", bar.close),
            ]) {
                if *needed {
                    set_num_with_alias(bucket_runtime, key, alias, (price - cost) / cost * 100.0);
                }
            }
            for &(_, strategy) in &point_strategies {
                for cached in &strategy.bucket_cached_exprs {
                    let value = bucket_runtime
                        .eval_program_value_at(&cached.program, day_index)
                        .map_err(|error| {
                            format!("策略 {} 成本桶单点计算错误: {}", strategy.name, error.msg)
                        })?
                        .ok_or_else(|| format!("策略 {} 成本桶单点计算回退失败", strategy.name))?;
                    set_runtime_value(bucket_runtime, &cached.key, value);
                }
            }
        } else if chip_config.sell_uses_bucket_dynamic_state
            || !sell_bias_cache.contains_key(&cache_key)
        {
            let bucket = &buckets[bucket_index];
            if !bucket.price().is_finite() || bucket.price() <= 0.0 {
                return Err("价格分桶中点价非法".to_string());
            }
            if !main_chip_total.is_finite() || !retail_chip_total.is_finite() {
                return Err("主力/散户总筹码出现非有限数值".to_string());
            }
            if chip_config.sell_rate_fields.iter().any(|needed| *needed) {
                let rates = [&bucket.rateo, &bucket.rateh, &bucket.ratel, &bucket.ratec];
                let missing =
                    std::array::from_fn(|i| chip_config.sell_rate_fields[i] && rates[i].is_none());
                let computed = if missing.iter().any(|needed| *needed) {
                    compute_bucket_rate_series(bars, bucket.price(), missing)
                } else {
                    [None, None, None, None]
                };
                for (index, (key, alias)) in [
                    ("RATEO", "rateo"),
                    ("RATEH", "rateh"),
                    ("RATEL", "ratel"),
                    ("RATEC", "ratec"),
                ]
                .into_iter()
                .enumerate()
                {
                    if let Some(series) = rates[index].as_ref().or(computed[index].as_ref()) {
                        set_num_series_arc_with_alias(
                            bucket_runtime,
                            key,
                            alias,
                            Arc::clone(series),
                        );
                    }
                }
            }
            if chip_config.sell_uses_bucket_dynamic_state {
                if let Some(history) = main_ratio_history.get(bucket_index) {
                    set_num_series_arc_with_alias(
                        bucket_runtime,
                        "MAIN_CHIP_RATIO",
                        "main_chip_ratio",
                        Arc::clone(history),
                    );
                }
                set_num_with_alias(
                    bucket_runtime,
                    "MAIN_CHIP_TOTAL",
                    "main_chip_total",
                    main_chip_total,
                );
                set_num_with_alias(
                    bucket_runtime,
                    "RETAIL_CHIP_TOTAL",
                    "retail_chip_total",
                    retail_chip_total,
                );
            }
        }
        scoped_biases.clear();
        let mut base_fired = Vec::new();
        let (main_bias, retail_bias) = if point_rates {
            let mut main = 0.0;
            let mut retail = 0.0;
            let mut seen_dynamic = false;
            for &(strategy_index, strategy) in &point_strategies {
                if strategy.sell_uses_dynamic_state {
                    seen_dynamic = true;
                }
                if strategy.sell_uses_age {
                    if let Some(condition) = &strategy.age_condition {
                        if !condition_triggered_at(
                            bucket_runtime,
                            &condition.gate,
                            &condition.gate_assigned_names,
                            &strategy.name,
                            bars.len(),
                            day_index,
                        )? {
                            continue;
                        }
                    }
                    scoped_biases.push((strategy_index, strategy));
                    continue;
                }
                if !strategy.sell_uses_bucket_state
                    || condition_triggered_at(
                        bucket_runtime,
                        &strategy.optimized_when_ast,
                        &strategy.assigned_names,
                        &strategy.name,
                        bars.len(),
                        day_index,
                    )?
                {
                    if age_scoped && seen_dynamic {
                        scoped_biases.push((strategy_index, strategy));
                    } else {
                        if track_triggers {
                            base_fired.push(strategy_index);
                        }
                        match strategy.holder {
                            ChipHolder::Main => main += strategy.value,
                            ChipHolder::Retail => retail += strategy.value,
                        }
                    }
                }
            }
            (main, retail)
        } else {
            if !sell_bias_cache.contains_key(&cache_key) {
                let mut expression_caches = Vec::new();
                for strategy in chip_config
                    .strategies
                    .iter()
                    .filter(|strategy| strategy.direction == ChipDirection::Sell)
                {
                    for cached in &strategy.bucket_cached_exprs {
                        let value = eval_program_scoped(
                            bucket_runtime,
                            &cached.program,
                            &cached.assigned_names,
                        )
                        .map_err(|error| {
                            format!("策略 {} 成本桶历史计算错误: {}", strategy.name, error.msg)
                        })?
                        .into_shared();
                        set_runtime_value(bucket_runtime, &cached.key, value.clone());
                        expression_caches.push((cached.key.clone(), value));
                    }
                }
                let mut biases = vec![(0.0, 0.0); bars.len()];
                let mut rule_triggers = if track_triggers {
                    vec![Vec::new(); bars.len()]
                } else {
                    Vec::new()
                };
                let mut tail_triggers = Vec::new();
                let mut dynamic_tail = false;
                for (strategy_index, strategy) in chip_config
                    .strategies
                    .iter()
                    .enumerate()
                    .filter(|(_, strategy)| strategy.direction == ChipDirection::Sell)
                {
                    if strategy.sell_uses_dynamic_state {
                        dynamic_tail = true;
                        tail_triggers.push((strategy_index, None));
                        continue;
                    }
                    let value = eval_program_scoped(
                        bucket_runtime,
                        &strategy.optimized_when_ast,
                        &strategy.assigned_names,
                    )
                    .map_err(|error| {
                        format!("策略 {} 表达式计算错误: {}", strategy.name, error.msg)
                    })?;
                    let triggers = Value::as_truth_series(&value, bars.len()).map_err(|error| {
                        format!("策略 {} 表达式返回值非布尔: {}", strategy.name, error.msg)
                    })?;
                    if dynamic_tail {
                        tail_triggers.push((
                            strategy_index,
                            Some(
                                triggers
                                    .iter()
                                    .map(|triggered| triggered.is_true())
                                    .collect(),
                            ),
                        ));
                        continue;
                    }
                    for (index, triggered) in triggers.iter().enumerate() {
                        if triggered.is_true() {
                            if track_triggers {
                                rule_triggers[index].push(strategy_index);
                            }
                            match strategy.holder {
                                ChipHolder::Main => biases[index].0 += strategy.value,
                                ChipHolder::Retail => biases[index].1 += strategy.value,
                            }
                        }
                    }
                }
                sell_bias_cache.insert(
                    cache_key,
                    SellBiasHistory {
                        biases,
                        rule_triggers,
                        expression_caches: if tail_triggers.is_empty() {
                            Vec::new()
                        } else {
                            expression_caches
                        },
                        tail_triggers,
                    },
                );
            }
            let history = &sell_bias_cache[&cache_key];
            if track_triggers && !history.rule_triggers.is_empty() {
                base_fired.extend_from_slice(&history.rule_triggers[day_index]);
            }
            if !history.tail_triggers.is_empty() {
                for (key, value) in &history.expression_caches {
                    set_runtime_value(bucket_runtime, key, value.clone());
                }
            }
            let (mut main, mut retail) = history.biases[day_index];
            for (strategy_index, triggers) in &history.tail_triggers {
                let strategy = &chip_config.strategies[*strategy_index];
                if !stock_gates[*strategy_index] {
                    continue;
                }
                if strategy.sell_uses_age {
                    if let Some(condition) = &strategy.age_condition {
                        if !condition_triggered_at(
                            bucket_runtime,
                            &condition.gate,
                            &condition.gate_assigned_names,
                            &strategy.name,
                            bars.len(),
                            day_index,
                        )? {
                            continue;
                        }
                    }
                    scoped_biases.push((*strategy_index, strategy));
                    continue;
                }
                let triggered = if let Some(triggers) = triggers {
                    triggers[day_index]
                } else {
                    condition_triggered_at(
                        bucket_runtime,
                        &strategy.optimized_when_ast,
                        &strategy.assigned_names,
                        &strategy.name,
                        bars.len(),
                        day_index,
                    )?
                };
                if triggered {
                    if !age_scoped {
                        if track_triggers {
                            base_fired.push(*strategy_index);
                        }
                        match strategy.holder {
                            ChipHolder::Main => main += strategy.value,
                            ChipHolder::Retail => retail += strategy.value,
                        }
                    } else {
                        scoped_biases.push((*strategy_index, strategy));
                    }
                }
            }
            (main, retail)
        };
        if age_scoped {
            if main_bias <= 0.0
                && retail_bias <= 0.0
                && scoped_biases.iter().all(|(_, rule)| rule.value <= 0.0)
            {
                if track_triggers {
                    for &rule_index in &base_fired {
                        let holder = chip_config.strategies[rule_index].holder;
                        if (holder == ChipHolder::Main && buckets[bucket_index].main_chip > EPS)
                            || (holder == ChipHolder::Retail
                                && buckets[bucket_index].retail_chip > EPS)
                        {
                            triggered_buckets[rule_index] += 1;
                        }
                    }
                }
                // No rule can give this bucket a positive selling weight.
                continue;
            }
            let (ages, day) = holder_ages.as_ref().unwrap();
            if scoped_biases.iter().any(|(_, rule)| rule.sell_uses_age) {
                ages.sell_groups(bucket_index, *day, &mut age_groups);
            } else {
                // This bucket's AGE rules failed their cost/inventory gates.
                // Keep it whole; the ledger will apply the lazy uniform age scale.
                age_groups.clear();
                age_groups.push((
                    None,
                    [
                        buckets[bucket_index].main_chip,
                        buckets[bucket_index].retail_chip,
                    ],
                ));
            }
            let mut bucket_seen = if track_triggers {
                vec![false; chip_config.strategies.len()]
            } else {
                Vec::new()
            };
            for &(age, quantity) in &age_groups {
                let group_index = grouped_buckets.len();
                group_quantities.push(quantity);
                grouped_buckets.push(ChipBucket {
                    price_low: buckets[bucket_index].price_low,
                    price_high: buckets[bucket_index].price_high,
                    main_chip: quantity[0],
                    retail_chip: quantity[1],
                    origin: None,
                    rateo: None,
                    rateh: None,
                    ratel: None,
                    ratec: None,
                });
                if quantity[0] <= 0.0 && quantity[1] <= 0.0 {
                    continue;
                }
                let mut biases = [main_bias, retail_bias];
                let mut group_fired = if track_triggers {
                    let mut m = Vec::new();
                    let mut r = Vec::new();
                    for &rule_index in &base_fired {
                        if chip_config.strategies[rule_index].holder == ChipHolder::Main {
                            if quantity[0] > EPS {
                                m.push(rule_index);
                                bucket_seen[rule_index] = true;
                            }
                        } else if quantity[1] > EPS {
                            r.push(rule_index);
                            bucket_seen[rule_index] = true;
                        }
                    }
                    [m, r]
                } else {
                    [Vec::new(), Vec::new()]
                };
                let age_value = age.map_or(Value::Bool(crate::expr::eval::Truth::Unknown), |age| {
                    Value::Num(age as f64)
                });
                set_runtime_value(bucket_runtime, "AGE", age_value.clone());
                set_runtime_value(bucket_runtime, "age", age_value);
                for &(rule_index, rule) in &scoped_biases {
                    let (program, names) = rule.age_condition.as_ref().map_or(
                        (&rule.optimized_when_ast, rule.assigned_names.as_slice()),
                        |condition| (&condition.when, condition.assigned_names.as_slice()),
                    );
                    if !rule.sell_uses_age
                        || condition_triggered_at(
                            bucket_runtime,
                            program,
                            names,
                            &rule.name,
                            bars.len(),
                            day_index,
                        )?
                    {
                        let h = usize::from(rule.holder == ChipHolder::Retail);
                        biases[h] += rule.value;
                        if track_triggers && quantity[h] > EPS {
                            group_fired[h].push(rule_index);
                            bucket_seen[rule_index] = true;
                        }
                    }
                }
                if track_triggers && (!group_fired[0].is_empty() || !group_fired[1].is_empty()) {
                    bucket_fired.push((group_index, group_fired));
                }
                for (holder, identity) in [ChipHolder::Main, ChipHolder::Retail]
                    .into_iter()
                    .enumerate()
                {
                    let weight = quantity[holder] * biases[holder].max(0.0);
                    if weight > EPS {
                        if holder == 0 {
                            has_main_bias = true;
                        } else {
                            has_retail_bias = true;
                        }
                        entries.push(SellEntry {
                            bucket_index: group_index,
                            holder: identity,
                            weight,
                        });
                    }
                }
            }
            if track_triggers {
                for (rule_index, seen) in bucket_seen.into_iter().enumerate() {
                    if seen {
                        triggered_buckets[rule_index] += 1;
                    }
                }
            }
            group_offsets[bucket_index + 1] = grouped_buckets.len();
            continue;
        }
        if track_triggers && !base_fired.is_empty() {
            let mut m = Vec::new();
            let mut r = Vec::new();
            for rule_index in base_fired {
                if chip_config.strategies[rule_index].holder == ChipHolder::Main {
                    if buckets[bucket_index].main_chip > EPS {
                        triggered_buckets[rule_index] += 1;
                        m.push(rule_index);
                    }
                } else if buckets[bucket_index].retail_chip > EPS {
                    triggered_buckets[rule_index] += 1;
                    r.push(rule_index);
                }
            }
            if !m.is_empty() || !r.is_empty() {
                bucket_fired.push((bucket_index, [m, r]));
            }
        }
        let main_effective = main_bias.max(0.0);
        let retail_effective = retail_bias.max(0.0);

        if main_effective > EPS && buckets[bucket_index].main_chip > EPS {
            has_main_bias = true;
            entries.push(SellEntry {
                bucket_index,
                holder: ChipHolder::Main,
                weight: buckets[bucket_index].main_chip * main_effective,
            });
        }
        if retail_effective > EPS && buckets[bucket_index].retail_chip > EPS {
            has_retail_bias = true;
            entries.push(SellEntry {
                bucket_index,
                holder: ChipHolder::Retail,
                weight: buckets[bucket_index].retail_chip * retail_effective,
            });
        }
    }

    bucket_runtime.vars.remove("MAIN_CHIP_RATIO");
    bucket_runtime.vars.remove("main_chip_ratio");
    if !point_rates && !chip_config.sell_uses_bucket_dynamic_state {
        for key in [
            "RATEO", "rateo", "RATEH", "rateh", "RATEL", "ratel", "RATEC", "ratec",
        ] {
            bucket_runtime.vars.remove(key);
        }
    }

    let no_rule_entries = entries.is_empty();
    let before_chips = if track_triggers && !no_rule_entries && !age_scoped {
        buckets
            .iter()
            .map(|b| [b.main_chip, b.retail_chip])
            .collect::<Vec<_>>()
    } else {
        Vec::new()
    };
    let mut remaining = if no_rule_entries
        && chip_config.sell_fallback != Some(super::ChipSellFallback::RetailFirst)
    {
        turnover_rate
    } else if no_rule_entries {
        let retail_entries = holder_chip_entries(buckets, ChipHolder::Retail);
        apply_weighted_sell(buckets, retail_entries, turnover_rate)?
    } else if !age_scoped {
        let rem = apply_weighted_sell(buckets, entries, turnover_rate)?;
        if track_triggers {
            for (idx, fired) in &bucket_fired {
                let sold = [
                    (before_chips[*idx][0] - buckets[*idx].main_chip).max(0.0),
                    (before_chips[*idx][1] - buckets[*idx].retail_chip).max(0.0),
                ];
                for h in 0..2 {
                    if sold[h] > EPS {
                        let pos_sum: f64 = fired[h]
                            .iter()
                            .map(|&r| chip_config.strategies[r].value.max(0.0))
                            .sum();
                        if pos_sum > EPS {
                            for &r in &fired[h] {
                                let v = chip_config.strategies[r].value;
                                if v > 0.0 {
                                    rule_volumes[r] += sold[h] * (v / pos_sum);
                                }
                            }
                        }
                    }
                }
            }
        }
        rem
    } else {
        let remaining = apply_weighted_sell(&mut grouped_buckets, entries, turnover_rate)?;
        if track_triggers {
            for (idx, fired) in &bucket_fired {
                let sold = [
                    (group_quantities[*idx][0] - grouped_buckets[*idx].main_chip).max(0.0),
                    (group_quantities[*idx][1] - grouped_buckets[*idx].retail_chip).max(0.0),
                ];
                for h in 0..2 {
                    if sold[h] > EPS {
                        let pos_sum: f64 = fired[h]
                            .iter()
                            .map(|&r| chip_config.strategies[r].value.max(0.0))
                            .sum();
                        if pos_sum > EPS {
                            for &r in &fired[h] {
                                let v = chip_config.strategies[r].value;
                                if v > 0.0 {
                                    rule_volumes[r] += sold[h] * (v / pos_sum);
                                }
                            }
                        }
                    }
                }
            }
        }
        let (ages, day) = holder_ages.as_mut().unwrap();
        ages.settle_sell_groups(
            buckets,
            *day,
            &group_offsets,
            &grouped_buckets,
            &mut group_quantities,
        )?;
        remaining
    };

    if let Some(out) = sell_triggers {
        for (rule_index, strategy) in chip_config.strategies.iter().enumerate() {
            if strategy.direction == ChipDirection::Sell && triggered_buckets[rule_index] > 0 {
                let h = usize::from(strategy.holder == ChipHolder::Retail);
                out.push(super::attribution::ChenChipRuleTrigger {
                    rule_index,
                    name: strategy.name.clone(),
                    holder: strategy.holder,
                    direction: ChipDirection::Sell,
                    bias: strategy.value,
                    effective_bias: strategy.value,
                    triggered_buckets: triggered_buckets[rule_index],
                    total_buckets: active_buckets[h],
                    volume: rule_volumes[rule_index],
                });
            }
        }
    }

    let rule_sold = if no_rule_entries {
        0.0
    } else {
        turnover_rate - remaining
    };
    if chip_config.sell_fallback != Some(super::ChipSellFallback::RetailFirst) && remaining > EPS {
        let mut all = holder_chip_entries(buckets, ChipHolder::Main);
        all.extend(holder_chip_entries(buckets, ChipHolder::Retail));
        let leftover = apply_weighted_sell(buckets, all, remaining)?;
        if leftover > EPS {
            return Err("剩余库存不足以完成当天换手".into());
        }
        return Ok((rule_sold, turnover_rate - rule_sold));
    }
    if remaining <= EPS {
        return Ok((rule_sold, turnover_rate - rule_sold));
    }

    let bar = bars[day_index]
        .as_ref()
        .ok_or_else(|| format!("第{day_index}根K线缺少有效数据"))?;
    let retail_trapped_entries = (|buckets: &[ChipBucket], close: f64| -> Vec<SellEntry> {
        buckets
            .iter()
            .enumerate()
            .filter_map(|(bucket_index, bucket)| {
                if bucket.price() > close + EPS && bucket.retail_chip > EPS {
                    Some(SellEntry {
                        bucket_index,
                        holder: ChipHolder::Retail,
                        weight: 1.0,
                    })
                } else {
                    None
                }
            })
            .collect()
    })(buckets, bar.close);
    remaining = apply_weighted_sell(buckets, retail_trapped_entries, remaining)?;

    if remaining <= EPS {
        return Ok((rule_sold, turnover_rate - rule_sold));
    }

    if has_main_bias && !has_retail_bias {
        let retail_entries = holder_chip_entries(buckets, ChipHolder::Retail);
        remaining = apply_weighted_sell(buckets, retail_entries, remaining)?;
    } else if has_retail_bias && !has_main_bias {
        let main_entries = holder_chip_entries(buckets, ChipHolder::Main);
        remaining = apply_weighted_sell(buckets, main_entries, remaining)?;
    } else if !has_main_bias && !has_retail_bias {
        let main_entries = holder_chip_entries(buckets, ChipHolder::Main);
        remaining = apply_weighted_sell(buckets, main_entries, remaining)?;
    }

    if remaining > EPS {
        let all_entries = (|buckets: &[ChipBucket]| -> Vec<SellEntry> {
            let mut entries = Vec::with_capacity(buckets.len() * 2);
            entries.extend(holder_chip_entries(buckets, ChipHolder::Main));
            entries.extend(holder_chip_entries(buckets, ChipHolder::Retail));
            entries
        })(buckets);
        let leftover = apply_weighted_sell(buckets, all_entries, remaining)?;
        if leftover > EPS {
            return Err("剩余库存不足以完成当天换手".into());
        }
    }

    Ok((rule_sold, turnover_rate - rule_sold))
}

pub(super) fn buy_price_weights(
    buckets: &[ChipBucket],
    bar: &ChenChipBar,
) -> Result<Vec<(usize, f64)>, String> {
    if buckets.is_empty() {
        return Ok(Vec::new());
    }

    if (bar.high - bar.low).abs() <= EPS {
        let index = find_bucket_containing_price(buckets, bar.close)
            .or_else(|| find_bucket_containing_price(buckets, bar.low))
            .unwrap_or_else(|| nearest_bucket_index(buckets, bar.close));
        return Ok(vec![(index, 1.0)]);
    }

    let center = (bar.open + bar.high + bar.low + bar.close) / 4.0;
    let center = center.clamp(bar.low, bar.high);
    let start_index = buckets.partition_point(|bucket| bucket.price_high <= bar.low + EPS);
    let mut weights = Vec::new();

    for (index, bucket) in buckets.iter().enumerate().skip(start_index) {
        if bucket.price_low >= bar.high - EPS {
            break;
        }
        let overlap_low = bucket.price_low.max(bar.low);
        let overlap_high = bucket.price_high.min(bar.high);
        if overlap_high <= overlap_low + EPS {
            continue;
        }
        let midpoint = (overlap_low + overlap_high) / 2.0;
        let height = (|price: f64, low: f64, center: f64, high: f64| -> f64 {
            let slope = 2.0 / (high - low);
            if price <= center {
                if (center - low).abs() <= EPS {
                    slope
                } else {
                    (price - low) / (center - low) * slope
                }
            } else if (high - center).abs() <= EPS {
                slope
            } else {
                (high - price) / (high - center) * slope
            }
        })(midpoint, bar.low, center, bar.high);
        let width = overlap_high - overlap_low;
        let weight = (height * width).max(0.0);
        if weight > EPS {
            weights.push((index, weight));
        }
    }

    let total_weight = weights.iter().map(|(_, weight)| *weight).sum::<f64>();
    if !total_weight.is_finite() {
        return Err("成交价格分布权重出现非有限数值".to_string());
    }
    if total_weight <= EPS {
        let index = find_bucket_containing_price(buckets, center)
            .unwrap_or_else(|| nearest_bucket_index(buckets, center));
        weights.push((index, 1.0));
    }

    Ok(weights)
}

pub(super) fn apply_buy_for_day(
    buckets: &mut [ChipBucket],
    bar: &ChenChipBar,
    buy_runtime: &mut Runtime,
    chip_config: &CompiledChipChangeConfig,
    runtime_len: usize,
    day_index: usize,
    turnover_rate: f64,
) -> Result<(), String> {
    if turnover_rate <= EPS {
        return Ok(());
    }

    let weights = buy_price_weights(buckets, bar)?;
    let total_weight = weights.iter().map(|(_, weight)| *weight).sum::<f64>();
    if total_weight <= EPS {
        return Ok(());
    }
    let (main_bias, retail_bias) = strategy_biases_at(
        buy_runtime,
        chip_config,
        ChipDirection::Buy,
        runtime_len,
        day_index,
    )?;
    let main = main_bias.max(0.0);
    let retail = retail_bias.max(0.0);
    // Preserve the original four-preference model: absent buy demand belongs to retail.
    let main_share = if main > EPS && retail > EPS {
        let scale = main.max(retail);
        (main / scale) / (main / scale + retail / scale)
    } else if main > EPS {
        1.0
    } else {
        0.0
    };
    let retail_share = 1.0 - main_share;

    for (bucket_index, weight) in weights {
        let bucket_buy_amount = turnover_rate * weight / total_weight;

        buckets[bucket_index].apply_trade(ChipHolder::Main, bucket_buy_amount * main_share)?;
        buckets[bucket_index].apply_trade(ChipHolder::Retail, bucket_buy_amount * retail_share)?;
    }

    Ok(())
}

pub(super) fn build_new_participant_buy_runtime(
    base_runtime: &Runtime,
    bars: &[Option<ChenChipBar>],
    fields: [bool; 4],
) -> Result<Runtime, String> {
    let mut runtime = base_runtime.clone();
    if !fields.iter().any(|needed| *needed) {
        return Ok(runtime);
    }
    let mut rates = fields.map(|needed| needed.then(|| Vec::with_capacity(bars.len())));
    let mut last_close = None;
    for bar in bars {
        let Some(bar) = bar else {
            for values in rates.iter_mut().flatten() {
                values.push(None);
            }
            continue;
        };
        let reference = last_close.unwrap_or(bar.open);
        if !reference.is_finite() || reference <= 0.0 {
            return Err("新进买方参考价非法".to_string());
        }
        for (values, price) in rates
            .iter_mut()
            .zip([bar.open, bar.high, bar.low, bar.close])
        {
            if let Some(values) = values {
                values.push(Some((price - reference) / reference * 100.0));
            }
        }
        last_close = Some(bar.close);
    }
    for (values, (key, alias)) in rates.into_iter().zip([
        ("RATEO", "rateo"),
        ("RATEH", "rateh"),
        ("RATEL", "ratel"),
        ("RATEC", "ratec"),
    ]) {
        if let Some(values) = values {
            set_num_series_with_alias(&mut runtime, key, alias, values);
        }
    }
    Ok(runtime)
}

pub(super) fn inject_strategy_expression_caches(
    runtime: &mut Runtime,
    chip_config: &CompiledChipChangeConfig,
    direction: ChipDirection,
) -> Result<(), String> {
    for strategy in chip_config
        .strategies
        .iter()
        .filter(|strategy| strategy.direction == direction)
    {
        for cached_expr in &strategy.cached_exprs {
            let value =
                if let Some(key) = &cached_expr.reuse_key {
                    runtime.vars.get(key).cloned().ok_or_else(|| {
                        format!("策略 {} 公共表达式缓存缺失: {key}", strategy.name)
                    })?
                } else {
                    eval_program_scoped(runtime, &cached_expr.program, &cached_expr.assigned_names)
                        .map_err(|error| {
                            format!("策略 {} 公共表达式预计算错误: {}", strategy.name, error.msg)
                        })?
                        .into_shared()
                };
            runtime.vars.insert(cached_expr.key.clone(), value);
        }
    }
    Ok(())
}

pub(super) fn eval_program_scoped(
    runtime: &mut Runtime,
    program: &Stmts,
    assigned_names: &[String],
) -> Result<Value, crate::expr::eval::EvalErr> {
    let snapshots = assigned_names
        .iter()
        .map(|name| runtime.vars.get(name).cloned())
        .collect::<Vec<_>>();
    let result = runtime.eval_program(program);
    for (name, snapshot) in assigned_names.iter().zip(snapshots) {
        match snapshot {
            Some(value) => {
                if let Some(current) = runtime.vars.get_mut(name) {
                    *current = value;
                } else {
                    runtime.vars.insert(name.clone(), value);
                }
            }
            None => {
                runtime.vars.remove(name);
            }
        }
    }
    result
}

pub(super) fn set_runtime_value(runtime: &mut Runtime, key: &str, value: Value) {
    if let Some(current) = runtime.vars.get_mut(key) {
        *current = value;
    } else {
        runtime.vars.insert(key.to_string(), value);
    }
}

pub(super) fn set_num_with_alias(runtime: &mut Runtime, key: &str, alias: &str, value: f64) {
    set_runtime_value(runtime, key, Value::Num(value));
    set_runtime_value(runtime, alias, Value::Num(value));
}

pub(super) fn set_num_series_arc_with_alias(
    runtime: &mut Runtime,
    key: &str,
    alias: &str,
    series: Arc<Vec<Option<f64>>>,
) {
    set_runtime_value(runtime, key, Value::SharedNumSeries(Arc::clone(&series)));
    set_runtime_value(runtime, alias, Value::SharedNumSeries(series));
}

pub(super) fn set_num_series_with_alias(
    runtime: &mut Runtime,
    key: &str,
    alias: &str,
    series: Vec<Option<f64>>,
) {
    let series = Arc::new(series);
    set_num_series_arc_with_alias(runtime, key, alias, series);
}

fn condition_triggered_at(
    runtime: &mut Runtime,
    program: &Stmts,
    assigned_names: &[String],
    strategy_name: &str,
    len: usize,
    day_index: usize,
) -> Result<bool, String> {
    match runtime.eval_program_bool_at(program, day_index) {
        Err(error) => Err(format!(
            "策略 {} 表达式计算错误: {}",
            strategy_name, error.msg
        )),
        Ok(Some(triggered)) => Ok(triggered),
        Ok(None) => eval_program_scoped(runtime, program, assigned_names)
            .map_err(|error| format!("策略 {} 表达式计算错误: {}", strategy_name, error.msg))
            .and_then(|value| {
                Value::as_bool_series(&value, len)
                    .map_err(|error| {
                        format!("策略 {} 表达式返回值非布尔: {}", strategy_name, error.msg)
                    })
                    .map(|triggers| triggers.get(day_index).copied().unwrap_or(false))
            }),
    }
}

pub(super) fn strategy_biases_at(
    bucket_runtime: &mut Runtime,
    chip_config: &CompiledChipChangeConfig,
    direction: ChipDirection,
    len: usize,
    day_index: usize,
) -> Result<(f64, f64), String> {
    let mut main_bias = 0.0;
    let mut retail_bias = 0.0;

    for strategy in chip_config
        .strategies
        .iter()
        .filter(|strategy| strategy.direction == direction)
    {
        if let Some(bias) = strategy_bias_at(bucket_runtime, strategy, len, day_index)? {
            match strategy.holder {
                ChipHolder::Main => main_bias += bias,
                ChipHolder::Retail => retail_bias += bias,
            }
        }
    }

    if !main_bias.is_finite() || !retail_bias.is_finite() {
        return Err("买入偏好系数合计必须为有限数值".into());
    }
    Ok((main_bias, retail_bias))
}

pub(super) fn strategy_bias_at(
    runtime: &mut Runtime,
    strategy: &super::CompiledChipChangeStrategy,
    len: usize,
    day_index: usize,
) -> Result<Option<f64>, String> {
    if !condition_triggered_at(
        runtime,
        &strategy.optimized_when_ast,
        &strategy.assigned_names,
        &strategy.name,
        len,
        day_index,
    )? {
        return Ok(None);
    }
    let bias = strategy.value
        + strategy.market_response.map_or(0.0, |response| {
            response.adjustment_at(runtime, len, day_index)
        });
    if !bias.is_finite() {
        return Err(format!("策略 {} 买入偏好必须为有限数值", strategy.name));
    }
    Ok(Some(bias))
}

pub(super) fn holder_chip_totals(buckets: &[ChipBucket]) -> (f64, f64) {
    let main_chip_total = buckets.iter().map(|bucket| bucket.main_chip).sum::<f64>();
    let retail_chip_total = buckets.iter().map(|bucket| bucket.retail_chip).sum::<f64>();
    let total = main_chip_total + retail_chip_total;
    if total <= EPS || !total.is_finite() {
        return (0.0, 0.0);
    }
    let scale = 100.0 / total;
    (main_chip_total * scale, retail_chip_total * scale)
}

#[cfg(test)]
mod tests {
    use crate::data::RowData;
    use crate::data::cyq_chen::ChenChipConfig;
    use crate::data::cyq_chen::ChenChipFeatureState;
    use crate::data::cyq_chen::ChipChangeConfig;
    use crate::data::cyq_chen::test_support::*;

    #[test]
    fn point_rate_dynamic_age_sell_matches_full_replay_and_exact_evaluation() {
        use super::super::{
            compute_chen_chip_snapshots_from_initial_bins_with_compiled_config_with_features,
            compute_chen_chip_snapshots_with_compiled_config_with_features,
        };
        let text = r#"
version = 5
sell_fallback = "proportional"

[[strategy]]
name = "buy main"
holder = "main"
direction = "buy"
when = "C > 0"
bias = 1.0
[[strategy]]
name = "buy retail"
holder = "retail"
direction = "buy"
when = "C > 0"
bias = 1.0
[[strategy]]
name = "static prefix sell"
holder = "main"
direction = "sell"
when = "RATEC > -50"
bias = 0.2
[[strategy]]
name = "gated dynamic age sell"
holder = "main"
direction = "sell"
when = "C >= 10 AND MAIN_CHIP_TOTAL > 10 AND ABS(RATEC) + MAX(RATEH, -100) > -10 AND AGE >= 3"
bias = 1.1
[[strategy]]
name = "post dynamic static sell"
holder = "main"
direction = "sell"
when = "RATEL < 100"
bias = -0.15
[[strategy]]
name = "retail dynamic sell"
holder = "retail"
direction = "sell"
when = "RETAIL_CHIP_TOTAL > 10 AND RATEC > -50"
bias = 0.4
"#;
        let config = ChipChangeConfig::from_toml_str(text)
            .unwrap()
            .compile()
            .unwrap();
        let mut exact =
            ChipChangeConfig::from_toml_str(&text.replace("AGE >= 3", "(AGE + 0) >= 3"))
                .unwrap()
                .compile()
                .unwrap();
        exact.sell_uses_point_rates = false;

        let row = RowData {
            trade_dates: (0..40)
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
                        (0..40)
                            .map(|day| {
                                let base = [9.5, 10.2, 11.0, 10.6, 9.8][day % 5];
                                Some(match key {
                                    "O" => base,
                                    "H" => base + 0.4,
                                    "L" => base - 0.3,
                                    "C" => base + 0.1,
                                    _ => 3.0 + (day % 4) as f64,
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

        let full = compute_chen_chip_snapshots_with_compiled_config_with_features(
            &row,
            &row.trade_dates[0],
            &config,
            settings,
            &mut ChenChipFeatureState::default(),
        )
        .unwrap();
        let exact_full = compute_chen_chip_snapshots_with_compiled_config_with_features(
            &row,
            &row.trade_dates[0],
            &exact,
            settings,
            &mut ChenChipFeatureState::default(),
        )
        .unwrap();
        for (actual, expected) in full.iter().zip(&exact_full) {
            assert_close(actual.total_chips, 100.0);
            assert_close(actual.main_total, expected.main_total);
            assert_close(actual.main_avg_cost, expected.main_avg_cost);
            assert_eq!(
                actual.holder_age_pcts.is_some(),
                expected.holder_age_pcts.is_some()
            );
            if let (Some(left), Some(right)) = (actual.holder_age_pcts, expected.holder_age_pcts) {
                for (l_row, r_row) in left.iter().zip(&right) {
                    for (l, r) in l_row.iter().zip(r_row) {
                        match (l, r) {
                            (Some(lv), Some(rv)) => assert_close(*lv, *rv),
                            (None, None) => {}
                            _ => panic!("holder_age_pcts mismatch: {left:?} vs {right:?}"),
                        }
                    }
                }
            }
        }

        // Resume only the final 5 of 40 days so production selects the short-span point-rate path.
        let mut prefix = row.clone();
        prefix.trade_dates.truncate(35);
        for values in prefix.cols.values_mut() {
            values.truncate(35);
        }
        let mut checkpoint = ChenChipFeatureState::default();
        let head = compute_chen_chip_snapshots_with_compiled_config_with_features(
            &prefix,
            &prefix.trade_dates[0],
            &config,
            settings,
            &mut checkpoint,
        )
        .unwrap();
        let mut point_state: ChenChipFeatureState =
            serde_json::from_str(&serde_json::to_string(&checkpoint).unwrap()).unwrap();
        let resumed_point =
            compute_chen_chip_snapshots_from_initial_bins_with_compiled_config_with_features(
                &row,
                &row.trade_dates[35],
                &head.last().unwrap().bins,
                &[],
                &config,
                settings,
                &mut point_state,
            )
            .unwrap();
        let mut non_point = config.clone();
        non_point.sell_uses_point_rates = false;
        let mut non_point_state: ChenChipFeatureState =
            serde_json::from_str(&serde_json::to_string(&checkpoint).unwrap()).unwrap();
        let resumed_non_point =
            compute_chen_chip_snapshots_from_initial_bins_with_compiled_config_with_features(
                &row,
                &row.trade_dates[35],
                &head.last().unwrap().bins,
                &[],
                &non_point,
                settings,
                &mut non_point_state,
            )
            .unwrap();
        assert_eq!(
            serde_json::to_string(&resumed_point).unwrap(),
            serde_json::to_string(&resumed_non_point).unwrap()
        );
        for (actual, expected) in resumed_point.iter().zip(&full[35..]) {
            assert_close(actual.total_chips, 100.0);
            assert_close(actual.main_total, expected.main_total);
            assert_close(actual.main_avg_cost, expected.main_avg_cost);
            assert_eq!(
                actual.holder_age_pcts.is_some(),
                expected.holder_age_pcts.is_some()
            );
            if let (Some(left), Some(right)) = (actual.holder_age_pcts, expected.holder_age_pcts) {
                for (l_row, r_row) in left.iter().zip(&right) {
                    for (l, r) in l_row.iter().zip(r_row) {
                        match (l, r) {
                            (Some(lv), Some(rv)) => assert_close(*lv, *rv),
                            (None, None) => {}
                            _ => panic!("holder_age_pcts mismatch: {left:?} vs {right:?}"),
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn retail_buy_competes_for_turnover_and_preserves_resume() {
        for (main_preference, retail_preference, expected_main_buy) in [
            (0.0, 0.0, 0.0),
            (1.0, 0.0, 1.0),
            (0.0, 1.0, 0.0),
            (2.0, 1.0, 2.0 / 3.0),
            (20.0, 10.0, 2.0 / 3.0),
            (-1.0, 1.0, 0.0),
            (1.0, -1.0, 1.0),
            (1e308, 1e308, 0.5),
        ] {
            let config = ChipChangeConfig::from_toml_str(&format!(
                r#"
version = 5
[[strategy]]
name = "main demand"
holder = "main"
direction = "buy"
when = "C > 0"
bias = {main_preference:e}
[[strategy]]
name = "retail demand"
holder = "retail"
direction = "buy"
when = "C > 0"
bias = {retail_preference:e}
"#
            ))
            .unwrap()
            .compile()
            .unwrap();
            let mut row = sample_row_data();
            row.cols.get_mut("TOR").unwrap()[2] = Some(0.0);
            let compute = ChenChipConfig {
                warmup_days: 0,
                bucket_pct: 5.0,
            };
            let full = super::super::compute_chen_chip_snapshots_with_compiled_config(
                &row,
                &row.trade_dates[0],
                &config,
                compute,
            )
            .unwrap();
            assert_close(
                full[0].flow.as_ref().unwrap().main_bought,
                expected_main_buy,
            );
            assert_close(
                full[0].flow.as_ref().unwrap().retail_bought,
                1.0 - expected_main_buy,
            );
            for (index, snapshot) in full.iter().enumerate() {
                let flow = snapshot.flow.as_ref().unwrap();
                assert_close(
                    flow.main_bought + flow.retail_bought,
                    [1.0, 1.0, 0.0, 1.5, 4.0 / 3.0][index],
                );
                assert_close(snapshot.total_chips, 100.0);
                assert!(
                    snapshot
                        .bins
                        .iter()
                        .all(|bin| bin.main_chip >= 0.0 && bin.retail_chip >= 0.0)
                );
            }
            assert_close(full[2].main_total, full[1].main_total);
            let resumed =
                super::super::compute_chen_chip_snapshots_from_initial_bins_with_compiled_config(
                    &row,
                    &row.trade_dates[3],
                    &full[2].bins,
                    &[],
                    &config,
                    compute,
                )
                .unwrap();
            for (actual, expected) in resumed.iter().zip(&full[3..]) {
                assert_close(actual.main_total, expected.main_total);
                assert_close(
                    actual.flow.as_ref().unwrap().retail_bought,
                    expected.flow.as_ref().unwrap().retail_bought,
                );
            }
        }
    }

    #[test]
    fn retail_buy_uses_strong_candle_and_market_response() {
        use super::super::{
            ChenChipFeatureState, ChipHolder,
            compute_chen_chip_snapshots_from_initial_bins_with_compiled_config_with_features,
            compute_chen_chip_snapshots_with_compiled_config_with_features,
        };
        let config = ChipChangeConfig::from_toml_str(
            r#"
version = 5
[[strategy]]
name = "retail follows strong candle"
holder = "retail"
direction = "buy"
when = "C / O > 1.04 AND RETAIL_CHIP_TOTAL > 0"
bias = 0.05
[strategy.market_response]
indicator = "f5"
mean = 0
std = 1
coefficient = 0.05
[[strategy]]
name = "main baseline"
holder = "main"
direction = "buy"
when = "C > 0"
bias = 1.0
"#,
        )
        .unwrap();
        let restored = ChipChangeConfig::from_toml_str(&toml::to_string(&config).unwrap()).unwrap();
        assert_eq!(restored.strategy[0].holder, ChipHolder::Retail);
        let compiled = restored.compile().unwrap();
        assert!(
            super::super::collect_chen_chip_runtime_keys(&compiled).contains("CYQ_MKT_F5_TODAY")
        );
        let mut row = sample_row_data();
        let compute = ChenChipConfig {
            warmup_days: 0,
            bucket_pct: 5.0,
        };
        let missing_market = compute_chen_chip_snapshots_with_compiled_config_with_features(
            &row,
            &row.trade_dates[0],
            &compiled,
            compute,
            &mut ChenChipFeatureState::default(),
        )
        .unwrap();
        assert_close(
            missing_market[2].flow.as_ref().unwrap().retail_bought,
            1.0 * 0.05 / 1.05,
        );
        row.cols
            .insert("CYQ_MKT_F5_TODAY".into(), vec![Some(1.0); 5]);
        let full = compute_chen_chip_snapshots_with_compiled_config_with_features(
            &row,
            &row.trade_dates[0],
            &compiled,
            compute,
            &mut ChenChipFeatureState::default(),
        )
        .unwrap();
        assert_close(full[0].flow.as_ref().unwrap().retail_bought, 0.0);
        assert_close(full[1].flow.as_ref().unwrap().retail_bought, 0.0);
        assert_close(
            full[2].flow.as_ref().unwrap().retail_bought,
            1.0 * 0.10 / 1.10,
        );
        let mut prefix = row.clone();
        prefix.trade_dates.truncate(3);
        for values in prefix.cols.values_mut() {
            values.truncate(3);
        }
        let mut state = ChenChipFeatureState::default();
        let prefix = compute_chen_chip_snapshots_with_compiled_config_with_features(
            &prefix,
            &row.trade_dates[0],
            &compiled,
            compute,
            &mut state,
        )
        .unwrap();
        let mut restored = serde_json::from_str(&serde_json::to_string(&state).unwrap()).unwrap();
        let resumed =
            compute_chen_chip_snapshots_from_initial_bins_with_compiled_config_with_features(
                &row,
                &row.trade_dates[3],
                &prefix.last().unwrap().bins,
                &[],
                &compiled,
                compute,
                &mut restored,
            )
            .unwrap();
        for (actual, expected) in resumed.iter().zip(&full[3..]) {
            assert_close(actual.main_total, expected.main_total);
            assert_close(
                actual.flow.as_ref().unwrap().retail_bought,
                expected.flow.as_ref().unwrap().retail_bought,
            );
        }
    }
}

#[cfg(test)]
mod foundation_tests {
    use super::*;
    use crate::data::cyq_chen::{
        ChipChangeConfig,
        bars::build_initial_buckets,
        test_support::{assert_close, sample_row_data},
    };

    #[test]
    fn chip_foundation_fallback_preserves_turnover_and_reports_rule_share() {
        let row = sample_row_data();
        let bars = super::super::bars::build_validated_bars(&row, 0).unwrap();
        for (policy, weight, gate, expected_main, expected_rule) in [
            ("proportional", 0.0, 1, 45.0, 0.0),
            ("retail_first", 0.0, 1, 50.0, 0.0),
            ("proportional", 1.0, 1, 40.0, 10.0),
            ("proportional", 1.0, 0, 45.0, 0.0),
        ] {
            let chip = ChipChangeConfig::from_toml_str(&format!(
                r#"
version = 5
sell_fallback = "{policy}"

[[strategy]]
name = "主力卖出"
holder = "main"
direction = "sell"
when = "C > 0 AND {gate} = 1"
bias = {weight}
"#
            ))
            .unwrap()
            .compile()
            .unwrap();
            let mut buckets = build_initial_buckets(9.8, 10.2, 1.01).unwrap();
            let mut runtime = crate::data::runtime::row_to_shared_rt(&row);
            inject_strategy_expression_caches(&mut runtime, &chip, ChipDirection::Sell).unwrap();
            let flow = apply_sell_for_day(
                &mut buckets,
                &bars,
                &mut runtime,
                &chip,
                &[],
                &mut HashMap::new(),
                0,
                10.0,
                false,
                None,
                None,
            )
            .unwrap();
            assert_close(
                buckets.iter().map(|bucket| bucket.main_chip).sum(),
                expected_main,
            );
            assert_close(buckets.iter().map(ChipBucket::total_chip).sum(), 90.0);
            assert_close(flow.0, expected_rule);
            assert_close(flow.0 + flow.1, 10.0);
        }
    }
}
