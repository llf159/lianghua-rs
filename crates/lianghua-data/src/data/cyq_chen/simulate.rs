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
    // Keep static trigger masks after the first dynamic rule to preserve bias addition order.
    tail_triggers: Vec<(usize, Option<Vec<bool>>)>,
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
    holder_ages: Option<(&super::ages::HolderAgeState, usize)>,
) -> Result<(f64, f64), String> {
    if turnover_rate <= EPS {
        return Ok((0.0, 0.0));
    }

    let mut entries = Vec::new();
    let mut has_main_bias = false;
    let mut has_retail_bias = false;
    let (main_chip_total, retail_chip_total) = holder_chip_totals(buckets);

    let mut point_strategies = Vec::new();
    if point_rates {
        for strategy in chip_config
            .strategies
            .iter()
            .filter(|strategy| strategy.direction == ChipDirection::Sell)
        {
            if strategy.sell_uses_bucket_state
                || strategy_triggered_at(bucket_runtime, strategy, bars.len(), day_index)?
            {
                point_strategies.push(strategy);
            }
        }
    }

    for bucket_index in 0..buckets.len() {
        if buckets[bucket_index].main_chip <= EPS && buckets[bucket_index].retail_chip <= EPS {
            continue;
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
        if chip_config
            .age_keys
            .iter()
            .any(|key| key.starts_with("BUCKET_"))
        {
            if let Some((ages, day)) = holder_ages {
                ages.inject(
                    bucket_runtime,
                    day,
                    Some(bucket_index),
                    &chip_config.age_keys,
                );
            }
        }
        let (main_bias, retail_bias) = if point_rates {
            let mut main = 0.0;
            let mut retail = 0.0;
            for strategy in &point_strategies {
                if !strategy.sell_uses_bucket_state
                    || strategy_triggered_at(bucket_runtime, strategy, bars.len(), day_index)?
                {
                    match strategy.holder {
                        ChipHolder::Main => main += strategy.value,
                        ChipHolder::Retail => retail += strategy.value,
                    }
                }
            }
            (main, retail)
        } else {
            if !sell_bias_cache.contains_key(&cache_key) {
                let mut main_biases = vec![0.0; bars.len()];
                let mut retail_biases = vec![0.0; bars.len()];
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
                            match strategy.holder {
                                ChipHolder::Main => main_biases[index] += strategy.value,
                                ChipHolder::Retail => retail_biases[index] += strategy.value,
                            }
                        }
                    }
                }
                sell_bias_cache.insert(
                    cache_key,
                    SellBiasHistory {
                        biases: main_biases.into_iter().zip(retail_biases).collect(),
                        tail_triggers,
                    },
                );
            }
            let history = &sell_bias_cache[&cache_key];
            let (mut main, mut retail) = history.biases[day_index];
            for (strategy_index, triggers) in &history.tail_triggers {
                let strategy = &chip_config.strategies[*strategy_index];
                let triggered = if let Some(triggers) = triggers {
                    triggers[day_index]
                } else {
                    strategy_triggered_at(bucket_runtime, strategy, bars.len(), day_index)?
                };
                if triggered {
                    match strategy.holder {
                        ChipHolder::Main => main += strategy.value,
                        ChipHolder::Retail => retail += strategy.value,
                    }
                }
            }
            (main, retail)
        };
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

    let no_rule_entries = entries.is_empty();
    let mut remaining = if no_rule_entries
        && chip_config.sell_fallback != Some(super::ChipSellFallback::RetailFirst)
    {
        turnover_rate
    } else if no_rule_entries {
        let retail_entries = holder_chip_entries(buckets, ChipHolder::Retail);
        apply_weighted_sell(buckets, retail_entries, turnover_rate)?
    } else {
        apply_weighted_sell(buckets, entries, turnover_rate)?
    };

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
    main_before_sell: f64,
) -> Result<(), String> {
    if turnover_rate <= EPS {
        return Ok(());
    }

    let weights = buy_price_weights(buckets, bar)?;
    let total_weight = weights.iter().map(|(_, weight)| *weight).sum::<f64>();
    if total_weight <= EPS {
        return Ok(());
    }
    let (main_bias, _, positive_adjustment) = strategy_biases_at(
        buy_runtime,
        chip_config,
        ChipDirection::Buy,
        runtime_len,
        day_index,
    )?;
    let model = chip_config
        .independent_buy
        .expect("compiled V4 buyer config");
    let (main_share, retail_share) = {
        let adjustment = positive_adjustment
            + model.positive_market_response.map_or(0.0, |response| {
                response.adjustment_at(buy_runtime, runtime_len, day_index)
            });
        let positive_strength = if adjustment != 0.0
            && model.positive_strength > 0.0
            && model.positive_strength < 1.0
        {
            1.0 / (1.0
                + (-(model.positive_strength / (1.0 - model.positive_strength)).ln() - adjustment)
                    .exp())
        } else {
            model.positive_strength
        };
        let main = (main_before_sell / 100.0
            + positive_strength * (4.0 * main_bias).clamp(0.0, 1.0)
            - model.negative_strength * (-4.0 * main_bias).clamp(0.0, 1.0))
        .clamp(0.0, 1.0);
        (main, 1.0 - main)
    };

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

fn strategy_triggered_at(
    runtime: &mut Runtime,
    strategy: &super::CompiledChipChangeStrategy,
    len: usize,
    day_index: usize,
) -> Result<bool, String> {
    if strategy.event_key.as_ref().is_some_and(
        |key| !matches!(runtime.vars.get(key), Some(Value::Num(value)) if *value != 0.0),
    ) {
        return Ok(false);
    }
    match runtime
        .eval_program_bool_at(&strategy.optimized_when_ast, day_index)
        .map_err(|error| format!("策略 {} 表达式计算错误: {}", strategy.name, error.msg))?
    {
        Some(triggered) => Ok(triggered),
        None => {
            let value = eval_program_scoped(
                runtime,
                &strategy.optimized_when_ast,
                &strategy.assigned_names,
            )
            .map_err(|error| format!("策略 {} 表达式计算错误: {}", strategy.name, error.msg))?;
            let triggers = Value::as_bool_series(&value, len).map_err(|error| {
                format!("策略 {} 表达式返回值非布尔: {}", strategy.name, error.msg)
            })?;
            Ok(triggers.get(day_index).copied().unwrap_or(false))
        }
    }
}

pub(super) fn strategy_biases_at(
    bucket_runtime: &mut Runtime,
    chip_config: &CompiledChipChangeConfig,
    direction: ChipDirection,
    len: usize,
    day_index: usize,
) -> Result<(f64, f64, f64), String> {
    let mut main_bias = 0.0;
    let mut positive_adjustment = 0.0;
    let mut retail_bias = 0.0;
    let mut negative_evidence_ceiling = 0.0;

    for strategy in chip_config
        .strategies
        .iter()
        .filter(|strategy| strategy.direction == direction)
    {
        let triggered = strategy_triggered_at(bucket_runtime, strategy, len, day_index)?;

        if triggered {
            let bias = strategy.value
                + strategy.market_response.map_or(0.0, |response| {
                    response.adjustment_at(bucket_runtime, len, day_index)
                });
            if strategy.response_target == Some(super::ChipMarketTarget::PositiveStrength) {
                positive_adjustment += bias;
                continue;
            }
            if strategy.response_target == Some(super::ChipMarketTarget::NegativeEvidenceCeiling) {
                negative_evidence_ceiling += strategy.value;
            }
            match strategy.holder {
                ChipHolder::Main => main_bias += bias,
                ChipHolder::Retail => retail_bias += bias,
            }
        }
    }

    if negative_evidence_ceiling < 0.0 {
        main_bias = main_bias.min(negative_evidence_ceiling);
    }
    Ok((main_bias, retail_bias, positive_adjustment))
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
    use crate::data::cyq_chen::ChenChipConfig;
    use crate::data::cyq_chen::ChipBucket;
    use crate::data::cyq_chen::ChipChangeConfig;
    use crate::data::cyq_chen::test_support::*;
    use crate::data::runtime::row_into_rt;
    use std::collections::HashMap;

    #[test]
    fn sell_releases_history_before_next_day_update() {
        let compiled = ChipChangeConfig::from_toml_str(
            r#"
version = 4
[independent_buy]
positive_strength=0.1
negative_strength=0.1
initial_main_pct=50.0

[[strategy]]
name = "sell"
holder = "main"
direction = "sell"
when = "MAIN_CHIP_RATIO > 0"
effect = { kind = "sell_weight", value = 1.0 }
"#,
        )
        .unwrap()
        .compile()
        .unwrap();
        assert!(compiled.sell_uses_main_ratio_history);
        let row = sample_row_data();
        let bars = super::super::bars::build_validated_bars(&row, 0).unwrap();
        let mut runtime = row_into_rt(row).unwrap();
        let mut buckets = vec![ChipBucket {
            price_low: 9.0,
            price_high: 12.0,
            main_chip: 50.0,
            retail_chip: 50.0,

            origin: None,
            rateo: None,
            rateh: None,
            ratel: None,
            ratec: None,
        }];
        let mut history = vec![std::sync::Arc::new(vec![None; bars.len()])];
        super::write_main_ratio_for_day(&buckets, &mut history, 0);
        let original = std::sync::Arc::as_ptr(&history[0]);
        super::apply_sell_for_day(
            &mut buckets,
            &bars,
            &mut runtime,
            &compiled,
            &history,
            &mut HashMap::new(),
            0,
            10.0,
            false,
            None,
        )
        .unwrap();
        assert_close(buckets[0].main_chip, 40.0);
        assert_eq!(std::sync::Arc::strong_count(&history[0]), 1);
        super::write_main_ratio_for_day(&buckets, &mut history, 1);
        assert_eq!(std::sync::Arc::as_ptr(&history[0]), original);
        assert_eq!(history[0][0], Some(0.5));
        assert_close(history[0][1].unwrap(), 40.0 / 90.0);
    }

    #[test]
    fn independent_buy_preserves_initialization_and_resume_without_sell_replenishment() {
        for (evidence, expected_buy) in [(0.0, 2.0), (0.25, 4.0), (-0.25, 0.0)] {
            let config = ChipChangeConfig::from_toml_str(&format!(
                r#"
version = 4
[independent_buy]
positive_strength = 0.2
negative_strength = 0.7
initial_main_pct = 20
[[strategy]]
name = "direction"
holder = "main"
direction = "buy"
when = "C > 0"
effect = {{ kind = "evidence", value = {evidence} }}
[[strategy]]
name = "main sells"
holder = "main"
direction = "sell"
when = "C > 0"
effect = {{ kind = "sell_weight", value = 1 }}
[[strategy]]
name = "retail sells"
holder = "retail"
direction = "sell"
when = "C > 0"
effect = {{ kind = "sell_weight", value = 3 }}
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
            assert_close(full[0].flow.as_ref().unwrap().main_bought, expected_buy);
            assert_close(
                full[0].main_total,
                20.0 - 10.0 * 20.0 / 260.0 + expected_buy,
            );
            assert_close(full[2].main_total, full[1].main_total);
            let resumed =
                super::super::compute_chen_chip_snapshots_from_initial_bins_with_compiled_config(
                    &row,
                    &row.trade_dates[2],
                    &full[1].bins,
                    &[],
                    &config,
                    compute,
                )
                .unwrap();
            for (actual, expected) in resumed.iter().zip(&full[2..]) {
                assert_close(actual.main_total, expected.main_total);
                assert_close(actual.total_chips, 100.0);
                assert_close(
                    actual.origin.unwrap().initial_main,
                    expected.origin.unwrap().initial_main,
                );
                assert!(
                    actual
                        .bins
                        .iter()
                        .all(|b| b.main_chip >= 0.0 && b.retail_chip >= 0.0)
                );
            }
        }
    }
    #[test]
    fn negative_evidence_ceiling_prioritizes_failures_and_preserves_resume() {
        let config = ChipChangeConfig::from_toml_str(
            r#"
version = 4
[independent_buy]
positive_strength = 0.2
negative_strength = 0.7
initial_main_pct = 20.0
[[strategy]]
name = "positive evidence"
holder = "main"
direction = "buy"
when = "C > 0"
effect = { kind = "evidence", value = 1.0 }
[[strategy]]
name = "first failure"
holder = "main"
direction = "buy"
when = "C > 10.2 AND C < 11.5"
effect = { kind = "negative_ceiling", value = -0.06 }

[[strategy]]
name = "second failure"
holder = "main"
direction = "buy"
when = "C > 11 AND C < 11.5"
effect = { kind = "negative_ceiling", value = -0.08 }

[[strategy]]
name = "main sell"
holder = "main"
direction = "sell"
when = "C > 0"
effect = { kind = "sell_weight", value = 1.0 }
[[strategy]]
name = "retail sell"
holder = "retail"
direction = "sell"
when = "C > 0"
effect = { kind = "sell_weight", value = 1.0 }
"#,
        )
        .unwrap();
        let restored = ChipChangeConfig::from_toml_str(&toml::to_string(&config).unwrap()).unwrap();
        assert_eq!(restored.strategy[1].target(), config.strategy[1].target());
        let compiled = restored.compile().unwrap();
        let row = sample_row_data();
        let compute = ChenChipConfig {
            warmup_days: 0,
            bucket_pct: 5.0,
        };
        let full = super::super::compute_chen_chip_snapshots_with_compiled_config(
            &row,
            &row.trade_dates[0],
            &compiled,
            compute,
        )
        .unwrap();
        assert!(
            full[0].flow.as_ref().unwrap().main_bought > full[0].flow.as_ref().unwrap().main_sold
        );
        assert!(
            full[2].flow.as_ref().unwrap().main_bought < full[2].flow.as_ref().unwrap().main_sold
        );
        assert_close(full[3].flow.as_ref().unwrap().main_bought, 0.0);
        assert!(
            full[4].flow.as_ref().unwrap().main_bought > full[4].flow.as_ref().unwrap().main_sold
        );
        let resumed =
            super::super::compute_chen_chip_snapshots_from_initial_bins_with_compiled_config(
                &row,
                &row.trade_dates[3],
                &full[2].bins,
                &[],
                &compiled,
                compute,
            )
            .unwrap();
        for (actual, expected) in resumed.iter().zip(&full[3..]) {
            assert_close(actual.main_total, expected.main_total);
            assert_close(
                actual.flow.as_ref().unwrap().main_bought,
                expected.flow.as_ref().unwrap().main_bought,
            );
        }
        let mut invalid = config;
        invalid.strategy[1].effect = super::super::ChipRuleEffect::NegativeCeiling(0.06);
        assert!(invalid.compile().unwrap_err().contains("固定负值"));
    }

    #[test]
    fn market_response_modulates_buying_and_preserves_resume_and_missing_fallback() {
        use super::super::{ChipMarketIndicator, ChipMarketResponse, IndependentBuyConfig};
        let mut config = super::super::test_support::sample_config();
        config.version = 4;
        config.independent_buy = Some(IndependentBuyConfig {
            positive_strength: 0.2,
            negative_strength: 0.7,
            initial_main_pct: 20.0,
            positive_market_response: Some(ChipMarketResponse {
                indicator: ChipMarketIndicator::Is5,
                mean: 0.0,
                std: 1.0,
                coefficient: 2.0_f64.ln(),
            }),
        });
        config.strategy[0].effect = super::super::ChipRuleEffect::Evidence(0.05);
        config.strategy[0].market_response = Some(ChipMarketResponse {
            indicator: ChipMarketIndicator::F5,
            mean: 0.0,
            std: 1.0,
            coefficient: 0.1,
        });
        let restored = ChipChangeConfig::from_toml_str(&toml::to_string(&config).unwrap()).unwrap();
        assert_eq!(restored.independent_buy, config.independent_buy);
        assert_eq!(
            restored.strategy[0].market_response,
            config.strategy[0].market_response
        );
        let compiled = config.compile().unwrap();
        let keys = super::super::collect_chen_chip_runtime_keys(&compiled);
        assert!(keys.contains("CYQ_MKT_IS5_TODAY") && keys.contains("CYQ_MKT_F5_TODAY"));
        let mut row = sample_row_data();
        let compute = ChenChipConfig {
            warmup_days: 0,
            bucket_pct: 5.0,
        };
        let fallback = super::super::compute_chen_chip_snapshots_with_compiled_config(
            &row,
            &row.trade_dates[0],
            &compiled,
            compute,
        )
        .unwrap();
        assert_close(fallback[0].flow.as_ref().unwrap().main_bought, 2.4);
        row.cols
            .insert("CYQ_MKT_IS5_TODAY".into(), vec![Some(1.0); 5]);
        row.cols
            .insert("CYQ_MKT_F5_TODAY".into(), vec![Some(1.0); 5]);
        let full = super::super::compute_chen_chip_snapshots_with_compiled_config(
            &row,
            &row.trade_dates[0],
            &compiled,
            compute,
        )
        .unwrap();
        assert_close(full[0].flow.as_ref().unwrap().main_bought, 4.0);
        let mut gated = config.clone();
        let mut strength_rule = gated.strategy[0].clone();
        strength_rule.name = "gated positive strength".into();
        strength_rule.effect = super::super::ChipRuleEffect::StrengthAdjustment(0.0);
        strength_rule.market_response = Some(ChipMarketResponse {
            indicator: ChipMarketIndicator::Is5,
            mean: 0.0,
            std: 1.0,
            coefficient: 2.0_f64.ln(),
        });
        gated.strategy.push(strength_rule);
        let restored = ChipChangeConfig::from_toml_str(&toml::to_string(&gated).unwrap()).unwrap();
        assert_eq!(restored.strategy[1].target(), gated.strategy[1].target());
        let gated = super::super::compute_chen_chip_snapshots_with_compiled_config(
            &row,
            &row.trade_dates[0],
            &gated.compile().unwrap(),
            compute,
        )
        .unwrap();
        assert_close(gated[0].flow.as_ref().unwrap().main_bought, 5.0);

        let resumed =
            super::super::compute_chen_chip_snapshots_from_initial_bins_with_compiled_config(
                &row,
                &row.trade_dates[2],
                &full[1].bins,
                &[],
                &compiled,
                compute,
            )
            .unwrap();
        for (a, b) in resumed.iter().zip(&full[2..]) {
            assert_close(a.main_total, b.main_total);
            assert_close(a.total_chips, 100.0);
        }
        config
            .independent_buy
            .as_mut()
            .unwrap()
            .positive_market_response
            .as_mut()
            .unwrap()
            .std = 0.0;
        assert!(config.compile().is_err());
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
        for (policy, weight, enabled, expected_main, expected_rule) in [
            ("proportional", 0.0, true, 45.0, 0.0),
            ("retail_first", 0.0, true, 50.0, 0.0),
            ("proportional", 1.0, true, 40.0, 10.0),
            ("proportional", 1.0, false, 45.0, 0.0),
        ] {
            let chip = ChipChangeConfig::from_toml_str(&format!(
                r#"
version = 4
sell_fallback = "{policy}"
[independent_buy]
positive_strength=0.1
negative_strength=0.1
initial_main_pct=50.0

[[strategy]]
name = "主力卖出"
holder = "main"
direction = "sell"
when = "C > 0"
effect = {{ kind = "sell_weight", value = {weight} }}
[strategy.event]
start = "C > 0"
ttl = 5
"#
            ))
            .unwrap()
            .compile()
            .unwrap();
            let mut buckets = build_initial_buckets(9.8, 10.2, 1.01).unwrap();
            let mut runtime = crate::data::runtime::row_to_shared_rt(&row);
            // Exercise the uncached event gate on the sell path.
            runtime.vars.insert(
                chip.strategies[0].event_key.clone().unwrap(),
                Value::Num(if enabled { 1.0 } else { 0.0 }),
            );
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
