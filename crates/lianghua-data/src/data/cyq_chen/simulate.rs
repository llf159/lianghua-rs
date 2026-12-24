use crate::data::cyq_chen::bars::compute_bucket_rate_series;
use crate::data::cyq_chen::buckets::{
    apply_weighted_sell, apply_weighted_sell_groups, find_bucket_containing_price,
    holder_chip_entries, nearest_bucket_index,
};
use crate::data::cyq_chen::{
    ChenChipBar, ChipBucket, ChipDirection, ChipHolder, CompiledChipChangeConfig, EPS, SellEntry,
};

use crate::expr::eval::Runtime;
use crate::expr::eval::Value;
use crate::expr::parser::Stmts;
use std::sync::Arc;

#[derive(Default)]
struct FlatColScratch {
    stack: Vec<ColBuf>,
    locals: Vec<ColBuf>,
    rates: [Vec<f64>; 4],
}

#[derive(Default, Clone)]
struct ColBuf {
    is_bool: bool,
    nums: Vec<f64>,
    truths: Vec<u8>, // 0 = False, 1 = True, 2 = Unknown
}

impl ColBuf {
    fn as_nums<'a>(&'a mut self, span: usize) -> &'a [f64] {
        if self.is_bool {
            self.nums.resize(span, f64::NAN);
            for (dst, &t) in self.nums[..span].iter_mut().zip(&self.truths[..span]) {
                *dst = match t {
                    0 => 0.0,
                    1 => 1.0,
                    _ => f64::NAN,
                };
            }
            self.is_bool = false;
        }
        &self.nums[..span]
    }

    fn as_truths<'a>(&'a mut self, span: usize) -> &'a [u8] {
        if !self.is_bool {
            self.truths.resize(span, 2);
            for (dst, &v) in self.truths[..span].iter_mut().zip(&self.nums[..span]) {
                *dst = if v.is_finite() { u8::from(v != 0.0) } else { 2 };
            }
            self.is_bool = true;
        }
        &self.truths[..span]
    }
}

#[derive(Default)]
pub(super) struct SellScratch {
    grouped_chips: Vec<[f64; 2]>,
    group_quantities: Vec<[f64; 2]>,
    group_offsets: Vec<usize>,
    age_groups: Vec<(Option<usize>, [f64; 2])>,
    entries: Vec<SellEntry>,
    stock_gates: Vec<bool>,
    day_fired: Vec<usize>,
    scoped_biases: Vec<usize>,
    flat: FlatColScratch,
}

#[derive(Debug)]
pub(super) struct SellBiasHistory {
    start_day: usize,
    biases: Vec<(f64, f64)>,
    rule_triggers: Vec<Vec<usize>>,
    age_biases: Vec<(f64, f64)>,
    // bit 0: main bias identical across all age groups; bit 1: retail bias identical across all age groups.
    age_uniform_mask: Vec<u8>,
    tail_rules: Vec<usize>,
    expression_caches: Vec<(String, Value)>,
}

const EVAL_EPS: f64 = 1e-12;

enum FlatVar<'a> {
    Num(f64),
    Bool(u8),
    NumSlice(&'a [Option<f64>]),
    BoolSlice(&'a [crate::expr::eval::Truth]),
}

fn eval_flat_prog_columnar<'a>(
    prog: &super::config::FlatProg,
    vars: &[FlatVar<'_>],
    rates: &[Vec<f64>; 4],
    cost: f64,
    age: Option<f64>,
    start_day: usize,
    span: usize,
    stack: &'a mut Vec<ColBuf>,
    locals: &mut Vec<ColBuf>,
) -> &'a [u8] {
    use super::config::FlatOp;
    use crate::expr::eval::Truth;
    let mut sp = 0usize;
    let ensure = |stack: &mut Vec<ColBuf>, idx: usize| {
        if stack.len() <= idx {
            stack.resize_with(idx + 1, ColBuf::default);
        }
    };
    for op in &prog.ops {
        match *op {
            FlatOp::Num(n) => {
                ensure(stack, sp);
                let slot = &mut stack[sp];
                slot.is_bool = false;
                slot.nums.clear();
                slot.nums
                    .resize(span, if n.is_finite() { n } else { f64::NAN });
                sp += 1;
            }
            FlatOp::Var(idx) => {
                ensure(stack, sp);
                let slot = &mut stack[sp];
                match vars[idx as usize] {
                    FlatVar::Num(n) => {
                        slot.is_bool = false;
                        slot.nums.clear();
                        slot.nums
                            .resize(span, if n.is_finite() { n } else { f64::NAN });
                    }
                    FlatVar::Bool(t) => {
                        slot.is_bool = true;
                        slot.truths.clear();
                        slot.truths.resize(span, t);
                    }
                    FlatVar::NumSlice(s) => {
                        slot.is_bool = false;
                        slot.nums.clear();
                        slot.nums.reserve(span);
                        for v in &s[start_day..start_day + span] {
                            slot.nums.push(match v {
                                Some(x) if x.is_finite() => *x,
                                _ => f64::NAN,
                            });
                        }
                    }
                    FlatVar::BoolSlice(s) => {
                        slot.is_bool = true;
                        slot.truths.clear();
                        slot.truths.reserve(span);
                        for t in &s[start_day..start_day + span] {
                            slot.truths.push(match t {
                                Truth::False => 0,
                                Truth::True => 1,
                                Truth::Unknown => 2,
                            });
                        }
                    }
                }
                sp += 1;
            }
            FlatOp::Rate(r) => {
                ensure(stack, sp);
                let slot = &mut stack[sp];
                slot.is_bool = false;
                slot.nums.clear();
                slot.nums.extend_from_slice(&rates[r as usize][..span]);
                sp += 1;
            }
            FlatOp::Cost => {
                ensure(stack, sp);
                let slot = &mut stack[sp];
                slot.is_bool = false;
                slot.nums.clear();
                slot.nums.resize(span, cost);
                sp += 1;
            }
            FlatOp::Age => {
                ensure(stack, sp);
                let slot = &mut stack[sp];
                if let Some(a) = age {
                    slot.is_bool = false;
                    slot.nums.clear();
                    slot.nums.resize(span, a);
                } else {
                    slot.is_bool = true;
                    slot.truths.clear();
                    slot.truths.resize(span, 2);
                }
                sp += 1;
            }
            FlatOp::LoadLocal(slot_idx) => {
                ensure(stack, sp);
                let src = &locals[slot_idx as usize];
                let dst = &mut stack[sp];
                dst.is_bool = src.is_bool;
                if src.is_bool {
                    dst.truths.clear();
                    dst.truths.extend_from_slice(&src.truths[..span]);
                } else {
                    dst.nums.clear();
                    dst.nums.extend_from_slice(&src.nums[..span]);
                }
                sp += 1;
            }
            FlatOp::StoreLocal(slot_idx) => {
                sp -= 1;
                let idx = slot_idx as usize;
                if locals.len() <= idx {
                    locals.resize_with(idx + 1, ColBuf::default);
                }
                std::mem::swap(&mut locals[idx], &mut stack[sp]);
            }
            FlatOp::Pop => {
                sp -= 1;
            }
            FlatOp::Neg => {
                let s = &mut stack[sp - 1];
                let _ = s.as_nums(span);
                for v in &mut s.nums[..span] {
                    *v = -*v;
                }
            }
            FlatOp::Not => {
                let s = &mut stack[sp - 1];
                let _ = s.as_truths(span);
                for t in &mut s.truths[..span] {
                    *t = match *t {
                        0 => 1,
                        1 => 0,
                        _ => 2,
                    };
                }
            }
            FlatOp::Abs => {
                let s = &mut stack[sp - 1];
                let _ = s.as_nums(span);
                for v in &mut s.nums[..span] {
                    *v = v.abs();
                }
            }
            FlatOp::Min | FlatOp::Max | FlatOp::Add | FlatOp::Sub | FlatOp::Mul | FlatOp::Div => {
                sp -= 1;
                let (left_slice, right_slice) = stack.split_at_mut(sp);
                let lhs = &mut left_slice[sp - 1];
                let rhs = &mut right_slice[0];
                let _ = lhs.as_nums(span);
                let rb = rhs.as_nums(span);
                let la = &mut lhs.nums[..span];
                match *op {
                    FlatOp::Add => {
                        for (a, &b) in la.iter_mut().zip(rb) {
                            let r = *a + b;
                            *a = if r.is_finite() { r } else { f64::NAN };
                        }
                    }
                    FlatOp::Sub => {
                        for (a, &b) in la.iter_mut().zip(rb) {
                            let r = *a - b;
                            *a = if r.is_finite() { r } else { f64::NAN };
                        }
                    }
                    FlatOp::Mul => {
                        for (a, &b) in la.iter_mut().zip(rb) {
                            let r = *a * b;
                            *a = if r.is_finite() { r } else { f64::NAN };
                        }
                    }
                    FlatOp::Div => {
                        for (a, &b) in la.iter_mut().zip(rb) {
                            *a = if a.is_finite() && b.is_finite() {
                                if b.abs() < EVAL_EPS {
                                    0.0
                                } else {
                                    let r = *a / b;
                                    if r.is_finite() { r } else { f64::NAN }
                                }
                            } else {
                                f64::NAN
                            };
                        }
                    }
                    FlatOp::Min => {
                        for (a, &b) in la.iter_mut().zip(rb) {
                            *a = if a.is_finite() && b.is_finite() {
                                a.min(b)
                            } else {
                                f64::NAN
                            };
                        }
                    }
                    FlatOp::Max => {
                        for (a, &b) in la.iter_mut().zip(rb) {
                            *a = if a.is_finite() && b.is_finite() {
                                a.max(b)
                            } else {
                                f64::NAN
                            };
                        }
                    }
                    _ => unreachable!(),
                }
            }
            FlatOp::Eq | FlatOp::Ne | FlatOp::Lt | FlatOp::Le | FlatOp::Gt | FlatOp::Ge => {
                sp -= 1;
                let (left_slice, right_slice) = stack.split_at_mut(sp);
                let lhs = &mut left_slice[sp - 1];
                let rhs = &mut right_slice[0];
                let _ = lhs.as_nums(span);
                let rb = rhs.as_nums(span);
                lhs.truths.resize(span, 2);
                let out = &mut lhs.truths[..span];
                let la = &lhs.nums[..span];
                match *op {
                    FlatOp::Eq => {
                        for ((dst, &a), &b) in out.iter_mut().zip(la).zip(rb) {
                            *dst = if a.is_finite() && b.is_finite() {
                                u8::from((a - b).abs() <= EVAL_EPS)
                            } else {
                                2
                            };
                        }
                    }
                    FlatOp::Ne => {
                        for ((dst, &a), &b) in out.iter_mut().zip(la).zip(rb) {
                            *dst = if a.is_finite() && b.is_finite() {
                                u8::from((a - b).abs() > EVAL_EPS)
                            } else {
                                2
                            };
                        }
                    }
                    FlatOp::Lt => {
                        for ((dst, &a), &b) in out.iter_mut().zip(la).zip(rb) {
                            *dst = if a.is_finite() && b.is_finite() {
                                u8::from(a < b - EVAL_EPS)
                            } else {
                                2
                            };
                        }
                    }
                    FlatOp::Le => {
                        for ((dst, &a), &b) in out.iter_mut().zip(la).zip(rb) {
                            *dst = if a.is_finite() && b.is_finite() {
                                u8::from(a <= b + EVAL_EPS)
                            } else {
                                2
                            };
                        }
                    }
                    FlatOp::Gt => {
                        for ((dst, &a), &b) in out.iter_mut().zip(la).zip(rb) {
                            *dst = if a.is_finite() && b.is_finite() {
                                u8::from(a > b + EVAL_EPS)
                            } else {
                                2
                            };
                        }
                    }
                    FlatOp::Ge => {
                        for ((dst, &a), &b) in out.iter_mut().zip(la).zip(rb) {
                            *dst = if a.is_finite() && b.is_finite() {
                                u8::from(a >= b - EVAL_EPS)
                            } else {
                                2
                            };
                        }
                    }
                    _ => unreachable!(),
                }
                lhs.is_bool = true;
            }
            FlatOp::And => {
                sp -= 1;
                let (left_slice, right_slice) = stack.split_at_mut(sp);
                let lhs = &mut left_slice[sp - 1];
                let rhs = &mut right_slice[0];
                let _ = lhs.as_truths(span);
                let rb = rhs.as_truths(span);
                for (a, &b) in lhs.truths[..span].iter_mut().zip(rb) {
                    *a = if *a == 0 || b == 0 {
                        0
                    } else if *a == 1 && b == 1 {
                        1
                    } else {
                        2
                    };
                }
            }
            FlatOp::Or => {
                sp -= 1;
                let (left_slice, right_slice) = stack.split_at_mut(sp);
                let lhs = &mut left_slice[sp - 1];
                let rhs = &mut right_slice[0];
                let _ = lhs.as_truths(span);
                let rb = rhs.as_truths(span);
                for (a, &b) in lhs.truths[..span].iter_mut().zip(rb) {
                    *a = if *a == 1 || b == 1 {
                        1
                    } else if *a == 0 && b == 0 {
                        0
                    } else {
                        2
                    };
                }
            }
        }
    }
    stack[0].as_truths(span)
}

fn build_flat_sell_bias_history(
    plan: &super::config::FlatSellPlan,
    runtime: &Runtime,
    bars: &[Option<ChenChipBar>],
    start_day: usize,
    cost: f64,
    rate_fields: [bool; 4],
    age_boundaries: Option<&[usize]>,
    has_static_age: bool,
    scratch: &mut FlatColScratch,
) -> Result<SellBiasHistory, String> {
    use super::config::FlatSellRuleKind;
    use crate::expr::eval::Truth;
    let vars = plan
        .var_names
        .iter()
        .map(|name| match runtime.vars.get(name) {
            None => Err(format!("变量不存在:{name}")),
            Some(Value::Num(n)) => Ok(FlatVar::Num(*n)),
            Some(Value::Bool(t)) => Ok(FlatVar::Bool(match t {
                Truth::False => 0,
                Truth::True => 1,
                Truth::Unknown => 2,
            })),
            Some(Value::NumSeries(s)) => Ok(FlatVar::NumSlice(s.as_slice())),
            Some(Value::SharedNumSeries(s)) => Ok(FlatVar::NumSlice(s.as_slice())),
            Some(Value::NumWindow { values, range }) => {
                Ok(FlatVar::NumSlice(&values[range.clone()]))
            }
            Some(Value::LatestNum { .. } | Value::SeriesWithTail { .. }) => {
                Err(format!("筹码表达式暂不支持虚拟序列变量 {name}"))
            }
            Some(Value::BoolSeries(s)) => Ok(FlatVar::BoolSlice(s.as_slice())),
        })
        .collect::<Result<Vec<_>, _>>()?;

    let span = bars.len().saturating_sub(start_day);
    let inv_cost_100 = 100.0 / cost;
    for (idx, needed) in rate_fields.into_iter().enumerate() {
        if needed {
            let buf = &mut scratch.rates[idx];
            buf.clear();
            buf.reserve(span);
            for bar in &bars[start_day..start_day + span] {
                buf.push(match bar {
                    Some(b) => {
                        let p = match idx {
                            0 => b.open,
                            1 => b.high,
                            2 => b.low,
                            _ => b.close,
                        };
                        (p - cost) * inv_cost_100
                    }
                    None => f64::NAN,
                });
            }
        }
    }

    let group_count = age_boundaries.map_or(0, |b| b.len() + 1);
    let mut biases = vec![(0.0, 0.0); span];
    let mut age_biases = if has_static_age {
        vec![(0.0, 0.0); span * group_count]
    } else {
        Vec::new()
    };

    for rule in &plan.rules {
        match &rule.kind {
            FlatSellRuleKind::Static(prog) => {
                let triggers = eval_flat_prog_columnar(
                    prog,
                    &vars,
                    &scratch.rates,
                    cost,
                    None,
                    start_day,
                    span,
                    &mut scratch.stack,
                    &mut scratch.locals,
                );
                match rule.holder {
                    ChipHolder::Main => {
                        for (b, &t) in biases.iter_mut().zip(triggers) {
                            if t == 1 {
                                b.0 += rule.value;
                            }
                        }
                    }
                    ChipHolder::Retail => {
                        for (b, &t) in biases.iter_mut().zip(triggers) {
                            if t == 1 {
                                b.1 += rule.value;
                            }
                        }
                    }
                }
            }
            FlatSellRuleKind::StaticAgeMask { gate, mask } => {
                if let Some(prog) = gate {
                    let triggers = eval_flat_prog_columnar(
                        prog,
                        &vars,
                        &scratch.rates,
                        cost,
                        None,
                        start_day,
                        span,
                        &mut scratch.stack,
                        &mut scratch.locals,
                    );
                    for (local_d, &t) in triggers.iter().enumerate() {
                        if t == 1 {
                            let row =
                                &mut age_biases[local_d * group_count..(local_d + 1) * group_count];
                            for (g, slot) in row.iter_mut().enumerate() {
                                if (mask >> g) & 1 != 0 {
                                    match rule.holder {
                                        ChipHolder::Main => slot.0 += rule.value,
                                        ChipHolder::Retail => slot.1 += rule.value,
                                    }
                                }
                            }
                        }
                    }
                } else {
                    for local_d in 0..span {
                        let row =
                            &mut age_biases[local_d * group_count..(local_d + 1) * group_count];
                        for (g, slot) in row.iter_mut().enumerate() {
                            if (mask >> g) & 1 != 0 {
                                match rule.holder {
                                    ChipHolder::Main => slot.0 += rule.value,
                                    ChipHolder::Retail => slot.1 += rule.value,
                                }
                            }
                        }
                    }
                }
            }
            FlatSellRuleKind::StaticAgeEval(prog) => {
                let boundaries = age_boundaries.unwrap();
                for g in 0..group_count {
                    let age_val = boundaries.get(g).map(|&a| a as f64);
                    let triggers = eval_flat_prog_columnar(
                        prog,
                        &vars,
                        &scratch.rates,
                        cost,
                        age_val,
                        start_day,
                        span,
                        &mut scratch.stack,
                        &mut scratch.locals,
                    );
                    for (local_d, &t) in triggers.iter().enumerate() {
                        if t == 1 {
                            let slot = &mut age_biases[local_d * group_count + g];
                            match rule.holder {
                                ChipHolder::Main => slot.0 += rule.value,
                                ChipHolder::Retail => slot.1 += rule.value,
                            }
                        }
                    }
                }
            }
        }
    }

    let age_uniform_mask = if has_static_age {
        (0..span)
            .map(|local_d| {
                let row = &age_biases[local_d * group_count..(local_d + 1) * group_count];
                let first = row[0];
                let main_u = row[1..].iter().all(|b| b.0 == first.0);
                let retail_u = row[1..].iter().all(|b| b.1 == first.1);
                u8::from(main_u) | (u8::from(retail_u) << 1)
            })
            .collect()
    } else {
        Vec::new()
    };

    Ok(SellBiasHistory {
        start_day,
        biases,
        rule_triggers: Vec::new(),
        age_biases,
        age_uniform_mask,
        tail_rules: Vec::new(),
        expression_caches: Vec::new(),
    })
}

fn inject_bucket_rate_series(
    bucket: &ChipBucket,
    bars: &[Option<ChenChipBar>],
    rate_fields: [bool; 4],
    runtime: &mut Runtime,
) -> bool {
    if !rate_fields.iter().any(|needed| *needed) {
        return false;
    }
    let rates = [&bucket.rateo, &bucket.rateh, &bucket.ratel, &bucket.ratec];
    let missing = std::array::from_fn(|i| rate_fields[i] && rates[i].is_none());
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
            set_num_series_arc_with_alias(runtime, key, alias, Arc::clone(series));
        }
    }
    true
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
    scratch: &mut SellScratch,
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
    scratch.grouped_chips.clear();
    scratch.group_quantities.clear();
    scratch.age_groups.clear();
    scratch.scoped_biases.clear();
    scratch.entries.clear();
    let mut has_main_bias = false;
    let mut has_retail_bias = false;
    let (main_chip_total, retail_chip_total) = holder_chip_totals(buckets);
    if chip_config.sell_uses_stock_totals {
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

    scratch.stock_gates.clear();
    scratch.stock_gates.reserve(chip_config.strategies.len());
    for strategy in &chip_config.strategies {
        if strategy.direction != ChipDirection::Sell {
            scratch.stock_gates.push(true);
            continue;
        }
        let mut active = match strategy.stock_gate.as_ref() {
            Some(gate) => bucket_runtime
                .eval_program_bool_at(gate, day_index)
                .map(|value| value.unwrap_or(false))
                .map_err(|error| format!("策略 {} 背景计算错误: {}", strategy.name, error.msg))?,
            None => true,
        };
        if active && let Some(dyn_gate) = strategy.stock_dynamic_gate.as_ref() {
            active = condition_triggered_at(
                bucket_runtime,
                dyn_gate,
                &strategy.stock_dynamic_gate_assigned_names,
                &strategy.name,
                bars.len(),
                day_index,
            )?;
        }
        scratch.stock_gates.push(active);
    }

    // Evaluate stock-level dynamic rules (e.g. CYQ_MAC, MAIN_CHIP_TOTAL without RATE/AGE) once per day.
    let mut day_main_bias = 0.0;
    let mut day_retail_bias = 0.0;
    scratch.day_fired.clear();
    for (strategy_index, strategy) in chip_config
        .strategies
        .iter()
        .enumerate()
        .filter(|(_, strategy)| strategy.sell_uses_stock_dynamic_only)
    {
        if !scratch.stock_gates[strategy_index] {
            continue;
        }
        if condition_triggered_at(
            bucket_runtime,
            &strategy.optimized_when_ast,
            &strategy.assigned_names,
            &strategy.name,
            bars.len(),
            day_index,
        )? {
            if track_triggers {
                scratch.day_fired.push(strategy_index);
            }
            match strategy.holder {
                ChipHolder::Main => day_main_bias += strategy.value,
                ChipHolder::Retail => day_retail_bias += strategy.value,
            }
        }
    }

    // AGE rules whose stock background is false cannot change any age preference.
    // Use the original whole-bucket allocator for that day, with lazy age scaling.
    let age_scoped = chip_config
        .strategies
        .iter()
        .zip(&scratch.stock_gates)
        .any(|(rule, active)| rule.sell_uses_age && *active);
    scratch.group_offsets.clear();
    if age_scoped {
        scratch.group_offsets.resize(buckets.len() + 1, 0);
    }

    let static_age_group_count = chip_config
        .age_boundaries
        .as_ref()
        .map_or(0, |b| b.len() + 1);
    let mut point_strategies = Vec::new();
    if point_rates {
        for (strategy_index, strategy) in
            chip_config
                .strategies
                .iter()
                .enumerate()
                .filter(|(_, strategy)| {
                    strategy.direction == ChipDirection::Sell
                        && !strategy.sell_uses_stock_dynamic_only
                })
        {
            if !scratch.stock_gates[strategy_index] {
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

    let mut base_fired = Vec::new();
    let mut rate_injected_for_cache = false;
    for bucket_index in 0..buckets.len() {
        if age_scoped {
            scratch.group_offsets[bucket_index + 1] = scratch.grouped_chips.len();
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

        scratch.scoped_biases.clear();
        if track_triggers {
            base_fired.clear();
            base_fired.extend_from_slice(&scratch.day_fired);
        }

        let (mut main_bias, mut retail_bias, static_age_uniform) = if point_rates {
            let bucket = &buckets[bucket_index];
            let bar = bars[day_index]
                .as_ref()
                .ok_or_else(|| format!("第{day_index}根K线缺少有效数据"))?;
            let cost = bucket.price();
            if chip_config.sell_uses_bucket_cost {
                set_runtime_value(
                    bucket_runtime,
                    super::config::BUCKET_COST_RUNTIME_KEY,
                    Value::Num(cost),
                );
            }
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
            let mut main = day_main_bias;
            let mut retail = day_retail_bias;
            for &(strategy_index, strategy) in &point_strategies {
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
                    scratch.scoped_biases.push(strategy_index);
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
                    if track_triggers {
                        base_fired.push(strategy_index);
                    }
                    match strategy.holder {
                        ChipHolder::Main => main += strategy.value,
                        ChipHolder::Retail => retail += strategy.value,
                    }
                }
            }
            (main, retail, 3u8)
        } else {
            if buckets[bucket_index].sell_bias.is_none() {
                let bucket = &buckets[bucket_index];
                if !bucket.price().is_finite() || bucket.price() <= 0.0 {
                    return Err("价格分桶中点价非法".to_string());
                }
                if !track_triggers && let Some(plan) = &chip_config.flat_sell_plan {
                    let mut history = build_flat_sell_bias_history(
                        plan,
                        bucket_runtime,
                        bars,
                        day_index,
                        bucket.price(),
                        chip_config.sell_rate_fields,
                        chip_config.age_boundaries.as_deref(),
                        chip_config.sell_has_static_age,
                        &mut scratch.flat,
                    )?;
                    history.tail_rules = chip_config
                        .strategies
                        .iter()
                        .enumerate()
                        .filter(|(_, s)| s.sell_uses_bucket_dynamic)
                        .map(|(i, _)| i)
                        .collect();
                    buckets[bucket_index].sell_bias = Some(Box::new(history));
                } else {
                    if chip_config.sell_uses_bucket_cost {
                        set_runtime_value(
                            bucket_runtime,
                            super::config::BUCKET_COST_RUNTIME_KEY,
                            Value::Num(bucket.price()),
                        );
                    }
                    if inject_bucket_rate_series(
                        bucket,
                        bars,
                        chip_config.sell_rate_fields,
                        bucket_runtime,
                    ) {
                        rate_injected_for_cache = true;
                    }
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
                    let mut age_biases = if !track_triggers && chip_config.sell_has_static_age {
                        vec![(0.0, 0.0); bars.len() * static_age_group_count]
                    } else {
                        Vec::new()
                    };
                    let mut tail_rules = Vec::new();
                    for (strategy_index, strategy) in chip_config
                        .strategies
                        .iter()
                        .enumerate()
                        .filter(|(_, strategy)| {
                            strategy.direction == ChipDirection::Sell
                                && !strategy.sell_uses_stock_dynamic_only
                        })
                    {
                        if !strategy.sell_uses_dynamic_state {
                            let value = eval_program_scoped(
                                bucket_runtime,
                                &strategy.optimized_when_ast,
                                &strategy.assigned_names,
                            )
                            .map_err(|error| {
                                format!("策略 {} 表达式计算错误: {}", strategy.name, error.msg)
                            })?;
                            let triggers =
                                Value::as_truth_series(&value, bars.len()).map_err(|error| {
                                    format!(
                                        "策略 {} 表达式返回值非布尔: {}",
                                        strategy.name, error.msg
                                    )
                                })?;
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
                        } else if !track_triggers && strategy.sell_uses_static_age {
                            let boundaries = chip_config.age_boundaries.as_ref().unwrap();
                            if let Some(mask) = strategy.static_age_mask {
                                let gate_value = if let Some(cond) = &strategy.age_condition {
                                    Some(
                                        eval_program_scoped(
                                            bucket_runtime,
                                            &cond.gate,
                                            &cond.gate_assigned_names,
                                        )
                                        .map_err(
                                            |error| {
                                                format!(
                                                    "策略 {} 表达式计算错误: {}",
                                                    strategy.name, error.msg
                                                )
                                            },
                                        )?,
                                    )
                                } else if let Some(gate) = &strategy.stock_gate {
                                    Some(eval_program_scoped(bucket_runtime, gate, &[]).map_err(
                                        |error| {
                                            format!(
                                                "策略 {} 背景计算错误: {}",
                                                strategy.name, error.msg
                                            )
                                        },
                                    )?)
                                } else {
                                    None
                                };
                                let gate_triggers = gate_value
                                    .as_ref()
                                    .map(|value| {
                                        Value::as_truth_series(value, bars.len()).map_err(|error| {
                                            format!(
                                                "策略 {} 表达式返回值非布尔: {}",
                                                strategy.name, error.msg
                                            )
                                        })
                                    })
                                    .transpose()?;
                                for d in 0..bars.len() {
                                    if gate_triggers
                                        .as_ref()
                                        .is_none_or(|triggers| triggers[d].is_true())
                                    {
                                        let row = &mut age_biases[d * static_age_group_count
                                            ..(d + 1) * static_age_group_count];
                                        for (g, slot) in row.iter_mut().enumerate() {
                                            if (mask >> g) & 1 != 0 {
                                                match strategy.holder {
                                                    ChipHolder::Main => slot.0 += strategy.value,
                                                    ChipHolder::Retail => slot.1 += strategy.value,
                                                }
                                            }
                                        }
                                    }
                                }
                            } else {
                                for g in 0..static_age_group_count {
                                    let age_value = boundaries.get(g).map_or(
                                        Value::Bool(crate::expr::eval::Truth::Unknown),
                                        |&age| Value::Num(age as f64),
                                    );
                                    set_runtime_value(bucket_runtime, "AGE", age_value.clone());
                                    set_runtime_value(bucket_runtime, "age", age_value);
                                    let value = eval_program_scoped(
                                        bucket_runtime,
                                        &strategy.optimized_when_ast,
                                        &strategy.assigned_names,
                                    )
                                    .map_err(|error| {
                                        format!(
                                            "策略 {} 表达式计算错误: {}",
                                            strategy.name, error.msg
                                        )
                                    })?;
                                    let triggers = Value::as_truth_series(&value, bars.len())
                                        .map_err(|error| {
                                            format!(
                                                "策略 {} 表达式返回值非布尔: {}",
                                                strategy.name, error.msg
                                            )
                                        })?;
                                    for (d, triggered) in triggers.iter().enumerate() {
                                        if triggered.is_true() {
                                            let slot =
                                                &mut age_biases[d * static_age_group_count + g];
                                            match strategy.holder {
                                                ChipHolder::Main => slot.0 += strategy.value,
                                                ChipHolder::Retail => slot.1 += strategy.value,
                                            }
                                        }
                                    }
                                }
                                bucket_runtime.vars.remove("AGE");
                                bucket_runtime.vars.remove("age");
                            }
                        } else {
                            tail_rules.push(strategy_index);
                        }
                    }
                    let age_uniform_mask = if !age_biases.is_empty() {
                        (0..bars.len())
                            .map(|d| {
                                let row = &age_biases
                                    [d * static_age_group_count..(d + 1) * static_age_group_count];
                                let first = row[0];
                                let main_u = row[1..].iter().all(|b| b.0 == first.0);
                                let retail_u = row[1..].iter().all(|b| b.1 == first.1);
                                u8::from(main_u) | (u8::from(retail_u) << 1)
                            })
                            .collect()
                    } else {
                        Vec::new()
                    };
                    buckets[bucket_index].sell_bias = Some(Box::new(SellBiasHistory {
                        start_day: 0,
                        biases,
                        rule_triggers,
                        age_biases,
                        age_uniform_mask,
                        expression_caches: if tail_rules.is_empty() {
                            Vec::new()
                        } else {
                            expression_caches
                        },
                        tail_rules,
                    }));
                }
            }
            let bucket = &buckets[bucket_index];
            let history = bucket.sell_bias.as_deref().unwrap();
            let local_day = day_index - history.start_day;
            if track_triggers && !history.rule_triggers.is_empty() {
                base_fired.extend_from_slice(&history.rule_triggers[local_day]);
            }
            let mut main = history.biases[local_day].0 + day_main_bias;
            let mut retail = history.biases[local_day].1 + day_retail_bias;
            if !history.tail_rules.is_empty()
                && history.tail_rules.iter().any(|&i| scratch.stock_gates[i])
            {
                if chip_config.sell_uses_bucket_cost {
                    set_runtime_value(
                        bucket_runtime,
                        super::config::BUCKET_COST_RUNTIME_KEY,
                        Value::Num(bucket.price()),
                    );
                }
                if chip_config.tail_sell_uses_point_rates {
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
                            set_num_with_alias(
                                bucket_runtime,
                                key,
                                alias,
                                (price - cost) / cost * 100.0,
                            );
                        }
                    }
                    rate_injected_for_cache = true;
                } else if inject_bucket_rate_series(
                    bucket,
                    bars,
                    chip_config.sell_rate_fields,
                    bucket_runtime,
                ) {
                    rate_injected_for_cache = true;
                }
                if chip_config.sell_uses_main_ratio_history
                    && let Some(history_series) = main_ratio_history.get(bucket_index)
                {
                    set_num_series_arc_with_alias(
                        bucket_runtime,
                        "MAIN_CHIP_RATIO",
                        "main_chip_ratio",
                        Arc::clone(history_series),
                    );
                }
                for (key, value) in &history.expression_caches {
                    set_runtime_value(bucket_runtime, key, value.clone());
                }
                for &strategy_index in &history.tail_rules {
                    let strategy = &chip_config.strategies[strategy_index];
                    if !scratch.stock_gates[strategy_index] {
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
                        scratch.scoped_biases.push(strategy_index);
                        continue;
                    }
                    if condition_triggered_at(
                        bucket_runtime,
                        &strategy.optimized_when_ast,
                        &strategy.assigned_names,
                        &strategy.name,
                        bars.len(),
                        day_index,
                    )? {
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
            let uniform_mask = history
                .age_uniform_mask
                .get(local_day)
                .copied()
                .unwrap_or(3u8);
            (main, retail, uniform_mask)
        };

        if age_scoped {
            let static_age_slice = if !point_rates {
                buckets[bucket_index]
                    .sell_bias
                    .as_deref()
                    .filter(|h| !h.age_biases.is_empty())
                    .map(|h| {
                        let local_day = day_index - h.start_day;
                        &h.age_biases[local_day * static_age_group_count
                            ..(local_day + 1) * static_age_group_count]
                    })
            } else {
                None
            };
            let active_holders_uniform = (buckets[bucket_index].main_chip <= EPS
                || (static_age_uniform & 1) != 0)
                && (buckets[bucket_index].retail_chip <= EPS || (static_age_uniform & 2) != 0);
            if active_holders_uniform && scratch.scoped_biases.is_empty() {
                if let Some(slice) = static_age_slice {
                    if (static_age_uniform & 1) != 0 {
                        main_bias += slice[0].0;
                    }
                    if (static_age_uniform & 2) != 0 {
                        retail_bias += slice[0].1;
                    }
                }
                if main_bias <= 0.0 && retail_bias <= 0.0 {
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
                    continue;
                }
                let group_index = scratch.grouped_chips.len();
                let quantity = [
                    buckets[bucket_index].main_chip,
                    buckets[bucket_index].retail_chip,
                ];
                scratch.group_quantities.push(quantity);
                scratch.grouped_chips.push(quantity);
                if track_triggers && !base_fired.is_empty() {
                    let mut m = Vec::new();
                    let mut r = Vec::new();
                    for &rule_index in &base_fired {
                        if chip_config.strategies[rule_index].holder == ChipHolder::Main {
                            if quantity[0] > EPS {
                                triggered_buckets[rule_index] += 1;
                                m.push(rule_index);
                            }
                        } else if quantity[1] > EPS {
                            triggered_buckets[rule_index] += 1;
                            r.push(rule_index);
                        }
                    }
                    if !m.is_empty() || !r.is_empty() {
                        bucket_fired.push((group_index, [m, r]));
                    }
                }
                let main_effective = main_bias.max(0.0);
                let retail_effective = retail_bias.max(0.0);
                if main_effective > EPS && quantity[0] > EPS {
                    has_main_bias = true;
                    scratch.entries.push(SellEntry {
                        bucket_index: group_index,
                        holder: ChipHolder::Main,
                        weight: quantity[0] * main_effective,
                    });
                }
                if retail_effective > EPS && quantity[1] > EPS {
                    has_retail_bias = true;
                    scratch.entries.push(SellEntry {
                        bucket_index: group_index,
                        holder: ChipHolder::Retail,
                        weight: quantity[1] * retail_effective,
                    });
                }
                scratch.group_offsets[bucket_index + 1] = scratch.grouped_chips.len();
                continue;
            }

            let has_positive_age = static_age_slice
                .is_some_and(|slice| slice.iter().any(|&(m, r)| m > 0.0 || r > 0.0))
                || scratch
                    .scoped_biases
                    .iter()
                    .any(|&idx| chip_config.strategies[idx].value > 0.0);
            if main_bias <= 0.0 && retail_bias <= 0.0 && !has_positive_age {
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
                continue;
            }

            let (ages, day) = holder_ages.as_ref().unwrap();
            ages.sell_groups(bucket_index, *day, &mut scratch.age_groups);
            let mut bucket_seen = if track_triggers {
                vec![false; chip_config.strategies.len()]
            } else {
                Vec::new()
            };
            let needs_runtime_age = scratch
                .scoped_biases
                .iter()
                .any(|&idx| chip_config.strategies[idx].static_age_mask.is_none());
            for (age_group_idx, &(age, quantity)) in scratch.age_groups.iter().enumerate() {
                let group_index = scratch.grouped_chips.len();
                scratch.group_quantities.push(quantity);
                scratch.grouped_chips.push(quantity);
                if quantity[0] <= 0.0 && quantity[1] <= 0.0 {
                    continue;
                }
                let mut biases = [main_bias, retail_bias];
                if let Some(slice) = static_age_slice {
                    biases[0] += slice[age_group_idx].0;
                    biases[1] += slice[age_group_idx].1;
                }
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
                if !scratch.scoped_biases.is_empty() {
                    if needs_runtime_age {
                        let age_value = age
                            .map_or(Value::Bool(crate::expr::eval::Truth::Unknown), |age| {
                                Value::Num(age as f64)
                            });
                        set_runtime_value(bucket_runtime, "AGE", age_value.clone());
                        set_runtime_value(bucket_runtime, "age", age_value);
                    }
                    for &rule_index in &scratch.scoped_biases {
                        let rule = &chip_config.strategies[rule_index];
                        let triggered = if let Some(mask) = rule.static_age_mask {
                            (mask >> age_group_idx) & 1 != 0
                        } else {
                            let (program, names) = rule.age_condition.as_ref().map_or(
                                (&rule.optimized_when_ast, rule.assigned_names.as_slice()),
                                |condition| (&condition.when, condition.assigned_names.as_slice()),
                            );
                            condition_triggered_at(
                                bucket_runtime,
                                program,
                                names,
                                &rule.name,
                                bars.len(),
                                day_index,
                            )?
                        };
                        if triggered {
                            let h = usize::from(rule.holder == ChipHolder::Retail);
                            biases[h] += rule.value;
                            if track_triggers && quantity[h] > EPS {
                                group_fired[h].push(rule_index);
                                bucket_seen[rule_index] = true;
                            }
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
                        scratch.entries.push(SellEntry {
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
            scratch.group_offsets[bucket_index + 1] = scratch.grouped_chips.len();
            continue;
        }
        if track_triggers && !base_fired.is_empty() {
            let mut m = Vec::new();
            let mut r = Vec::new();
            for &rule_index in &base_fired {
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
            scratch.entries.push(SellEntry {
                bucket_index,
                holder: ChipHolder::Main,
                weight: buckets[bucket_index].main_chip * main_effective,
            });
        }
        if retail_effective > EPS && buckets[bucket_index].retail_chip > EPS {
            has_retail_bias = true;
            scratch.entries.push(SellEntry {
                bucket_index,
                holder: ChipHolder::Retail,
                weight: buckets[bucket_index].retail_chip * retail_effective,
            });
        }
    }

    if chip_config.sell_uses_main_ratio_history {
        bucket_runtime.vars.remove("MAIN_CHIP_RATIO");
        bucket_runtime.vars.remove("main_chip_ratio");
    }
    if chip_config.sell_uses_bucket_cost {
        bucket_runtime
            .vars
            .remove(super::config::BUCKET_COST_RUNTIME_KEY);
    }
    if rate_injected_for_cache && !chip_config.sell_uses_bucket_dynamic_state {
        for key in [
            "RATEO", "rateo", "RATEH", "rateh", "RATEL", "ratel", "RATEC", "ratec",
        ] {
            bucket_runtime.vars.remove(key);
        }
    }

    let no_rule_entries = scratch.entries.is_empty();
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
        let entries = std::mem::take(&mut scratch.entries);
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
        let remaining = apply_weighted_sell_groups(
            &mut scratch.grouped_chips,
            &mut scratch.entries,
            turnover_rate,
        )?;
        if track_triggers {
            for (idx, fired) in &bucket_fired {
                let sold = [
                    (scratch.group_quantities[*idx][0] - scratch.grouped_chips[*idx][0]).max(0.0),
                    (scratch.group_quantities[*idx][1] - scratch.grouped_chips[*idx][1]).max(0.0),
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
            &scratch.group_offsets,
            &scratch.grouped_chips,
            &mut scratch.group_quantities,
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
    if let Some(gate) = strategy.stock_gate.as_ref() {
        let active = runtime
            .eval_program_bool_at(gate, day_index)
            .map(|value| value.unwrap_or(false))
            .map_err(|error| format!("策略 {} 背景计算错误: {}", strategy.name, error.msg))?;
        if !active {
            return Ok(None);
        }
    }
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
            match (actual.main_avg_cost, expected.main_avg_cost) {
                (Some(a), Some(b)) => assert_close(a, b),
                (None, None) => {}
                (a, b) => panic!("main_avg_cost mismatch: {a:?} vs {b:?}"),
            }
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
            match (actual.main_avg_cost, expected.main_avg_cost) {
                (Some(a), Some(b)) => assert_close(a, b),
                (None, None) => {}
                (a, b) => panic!("main_avg_cost mismatch: {a:?} vs {b:?}"),
            }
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
                &mut SellScratch::default(),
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

    #[test]
    fn static_age_prefold_and_stock_dynamic_rules_match_exact_evaluation() {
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
name = "static before age"
holder = "retail"
direction = "sell"
when = "RATEC >= 0"
bias = 0.6

[[strategy]]
name = "static age mask"
holder = "retail"
direction = "sell"
when = "RATEC >= 2 AND AGE < 5"
bias = 1.4

[[strategy]]
name = "static after age with window"
holder = "retail"
direction = "sell"
when = "RATEC < 0 AND LLV(RATEC, 5) <= -3"
bias = 0.9

[[strategy]]
name = "static age or without mask"
holder = "main"
direction = "sell"
when = "(AGE >= 10 AND RATEC < 0) OR RATEC < -8"
bias = 0.8

[[strategy]]
name = "stock dynamic mac"
holder = "main"
direction = "sell"
when = "C > CYQ_MAC AND CYQ_MAC > 0"
bias = 0.5

[[strategy]]
name = "base main sell"
holder = "main"
direction = "sell"
when = "1"
bias = 0.4
"#;
        let fast = ChipChangeConfig::from_toml_str(text)
            .unwrap()
            .compile()
            .unwrap();
        assert!(fast.sell_has_static_age);
        assert!(!fast.sell_uses_bucket_dynamic_state);
        assert!(
            fast.strategies
                .iter()
                .any(|s| s.sell_uses_stock_dynamic_only)
        );

        let exact = ChipChangeConfig::from_toml_str(
            &text
                .replace("AGE < 5", "(AGE + 0) < 5")
                .replace("AGE >= 10", "(AGE + 0) >= 10"),
        )
        .unwrap()
        .compile()
        .unwrap();
        assert!(!exact.sell_has_static_age);

        let row = crate::data::RowData {
            trade_dates: (0..60)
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
                        (0..60)
                            .map(|day| {
                                let wave = ((day as f64) * 0.35).sin() * 1.4;
                                let base = 10.0 + wave;
                                Some(match key {
                                    "O" => base,
                                    "H" => base + 0.35,
                                    "L" => base - 0.35,
                                    "C" => base + 0.1,
                                    _ => 2.5 + (day % 6) as f64,
                                })
                            })
                            .collect(),
                    )
                })
                .collect(),
        };
        let cfg = crate::data::cyq_chen::ChenChipConfig {
            warmup_days: 0,
            bucket_pct: 2.0,
        };
        let mut fast_state = crate::data::cyq_chen::ChenChipFeatureState::default();
        let mut exact_state = crate::data::cyq_chen::ChenChipFeatureState::default();
        let fast_snaps =
            crate::data::cyq_chen::compute_chen_chip_snapshots_with_compiled_config_with_features(
                &row,
                &row.trade_dates[0],
                &fast,
                cfg,
                &mut fast_state,
            )
            .unwrap();
        let exact_snaps =
            crate::data::cyq_chen::compute_chen_chip_snapshots_with_compiled_config_with_features(
                &row,
                &row.trade_dates[0],
                &exact,
                cfg,
                &mut exact_state,
            )
            .unwrap();
        assert_eq!(fast_snaps.len(), exact_snaps.len());
        for (a, b) in fast_snaps.iter().zip(&exact_snaps) {
            assert_close(a.main_total, b.main_total);
            match (a.main_avg_cost, b.main_avg_cost) {
                (Some(lv), Some(rv)) => assert_close(lv, rv),
                (None, None) => {}
                (lv, rv) => panic!("main_avg_cost mismatch: {lv:?} vs {rv:?}"),
            }
            assert_close(a.total_profit_ratio, b.total_profit_ratio);
            let fa = a.flow.as_ref().unwrap();
            let fb = b.flow.as_ref().unwrap();
            assert_close(fa.main_sold, fb.main_sold);
            assert_close(fa.retail_sold, fb.retail_sold);
            assert_close(fa.main_bought, fb.main_bought);
            assert_close(fa.rule_sold, fb.rule_sold);
            assert_eq!(a.holder_age_pcts.is_some(), b.holder_age_pcts.is_some());
            if let (Some(la), Some(lb)) = (a.holder_age_pcts, b.holder_age_pcts) {
                for (ra, rb) in la.iter().flatten().zip(lb.iter().flatten()) {
                    match (ra, rb) {
                        (Some(x), Some(y)) => assert_close(*x, *y),
                        _ => assert_eq!(ra, rb),
                    }
                }
            }
        }
    }
}
