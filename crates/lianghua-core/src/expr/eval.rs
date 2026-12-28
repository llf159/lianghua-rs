use crate::expr::parser::{BinaryOp, Expr, Stmt, Stmts, UnaryOp};
use std::borrow::Cow;
use std::collections::{HashMap, VecDeque};
use std::ops::Range;
use std::sync::Arc;

const EPS: f64 = 1e-12;

#[derive(Debug, Clone)]
pub struct EvalErr {
    pub msg: String,
}

#[derive(Debug, Default, Clone)]
pub struct Runtime {
    pub vars: HashMap<String, Value>,
}

/// Boolean results retain missing evidence until the final match boundary.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Truth {
    False,
    True,
    Unknown,
}

impl From<bool> for Truth {
    fn from(value: bool) -> Self {
        if value { Self::True } else { Self::False }
    }
}

impl Truth {
    pub fn from_num(value: Option<f64>) -> Self {
        match value.filter(|value| value.is_finite()) {
            Some(value) => (value != 0.0).into(),
            None => Self::Unknown,
        }
    }

    pub fn as_num(self) -> Option<f64> {
        match self {
            Self::True => Some(1.0),
            Self::False => Some(0.0),
            Self::Unknown => None,
        }
    }

    pub fn is_true(self) -> bool {
        self == Self::True
    }
    pub fn is_known(self) -> bool {
        self != Self::Unknown
    }

    fn and(self, rhs: Self) -> Self {
        match (self, rhs) {
            (Self::False, _) | (_, Self::False) => Self::False,
            (Self::True, Self::True) => Self::True,
            _ => Self::Unknown,
        }
    }

    fn or(self, rhs: Self) -> Self {
        match (self, rhs) {
            (Self::True, _) | (_, Self::True) => Self::True,
            (Self::False, Self::False) => Self::False,
            _ => Self::Unknown,
        }
    }
}

impl std::ops::Not for Truth {
    type Output = Self;
    fn not(self) -> Self {
        match self {
            Self::True => Self::False,
            Self::False => Self::True,
            Self::Unknown => Self::Unknown,
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) enum DayValue {
    Unset,
    Num(Option<f64>),
    Bool(Truth),
}

pub(crate) fn day_value_as_num(value: DayValue) -> Option<f64> {
    match value {
        DayValue::Unset => None,
        DayValue::Num(value) => value.filter(|value| value.is_finite()),
        DayValue::Bool(value) => value.as_num(),
    }
}

fn day_value_as_truth(value: DayValue) -> Truth {
    Truth::from_num(day_value_as_num(value))
}

fn expr_uses_any_local(expr: &Expr, locals: &HashMap<String, DayValue>) -> bool {
    if locals.is_empty() {
        return false;
    }
    match expr {
        Expr::Number(_) => false,
        Expr::Ident(name) => locals.contains_key(name),
        Expr::Call { args, .. } => args.iter().any(|arg| expr_uses_any_local(arg, locals)),
        Expr::Unary { rhs, .. } => expr_uses_any_local(rhs, locals),
        Expr::Binary { lhs, rhs, .. } => {
            expr_uses_any_local(lhs, locals) || expr_uses_any_local(rhs, locals)
        }
    }
}

#[inline(always)]
fn eval_day_binary(op: &BinaryOp, lhs: DayValue, rhs: DayValue) -> DayValue {
    if matches!(op, BinaryOp::And) {
        return DayValue::Bool(day_value_as_truth(lhs).and(day_value_as_truth(rhs)));
    }
    if matches!(op, BinaryOp::Or) {
        return DayValue::Bool(day_value_as_truth(lhs).or(day_value_as_truth(rhs)));
    }
    let pair = day_value_as_num(lhs).zip(day_value_as_num(rhs));
    match op {
        BinaryOp::Add => DayValue::Num(pair.map(|(a, b)| a + b)),
        BinaryOp::Sub => DayValue::Num(pair.map(|(a, b)| a - b)),
        BinaryOp::Mul => DayValue::Num(pair.map(|(a, b)| a * b)),
        BinaryOp::Div => DayValue::Num(pair.map(|(a, b)| if b.abs() < EPS { 0.0 } else { a / b })),
        _ => DayValue::Bool(
            pair.map(|(a, b)| match op {
                BinaryOp::Ge => a > b + EPS || (a - b).abs() <= EPS,
                BinaryOp::Gt => a > b + EPS,
                BinaryOp::Le => a < b - EPS || (a - b).abs() <= EPS,
                BinaryOp::Lt => a < b - EPS,
                BinaryOp::Eq => (a - b).abs() <= EPS,
                BinaryOp::Ne => (a - b).abs() > EPS,
                _ => unreachable!(),
            })
            .map(Truth::from)
            .unwrap_or(Truth::Unknown),
        ),
    }
}

impl Runtime {
    fn dynamic_limit(&mut self, arg: &Expr, fn_name: &str) -> Result<usize, EvalErr> {
        let limit = Value::as_num(&self.eval_expr(arg)?)?;
        if !limit.is_finite() || limit <= 0.0 || limit.fract().abs() > EPS {
            return Err(EvalErr {
                msg: format!("{fn_name}动态周期上限必须是正整数"),
            });
        }
        Ok(limit as usize)
    }

    fn dynamic_period_series(
        &self,
        period: Value,
        len: usize,
        max_period: usize,
        min_period: usize,
    ) -> Result<Vec<Option<usize>>, EvalErr> {
        let period_series = Value::as_num_series(&period, len)?;
        Ok(period_series
            .iter()
            .copied()
            .map(|value| {
                let value = value?;
                if !value.is_finite() {
                    return None;
                }

                if value > max_period as f64 {
                    return None;
                }

                let period = if value as i64 <= 0 {
                    min_period
                } else {
                    value as usize
                };
                Some(period)
            })
            .collect())
    }

    fn dynamic_num_window_args(
        &mut self,
        args: &[Expr],
        fn_name: &str,
    ) -> Result<(Value, Vec<Option<usize>>, usize), EvalErr> {
        if args.len() != 3 {
            return Err(EvalErr {
                msg: format!("{fn_name}需要三个参数"),
            });
        }

        let value = self.eval_expr(&args[0])?;
        let period = self.eval_expr(&args[1])?;
        let len = Value::len_of(&value).max(Value::len_of(&period));
        let max_period = self.dynamic_limit(&args[2], fn_name)?;
        let period_series = self.dynamic_period_series(period, len, max_period, 1)?;

        Ok((value, period_series, len))
    }

    fn impl_extremed(
        &mut self,
        args: &[Expr],
        fn_name: &str,
        greater: bool,
    ) -> Result<Value, EvalErr> {
        let (value, period_series, len) = self.dynamic_num_window_args(args, fn_name)?;
        let num_series = Value::as_num_series(&value, len)?;
        let mut out = Vec::with_capacity(len);

        for i in 0..len {
            let Some(period) = period_series[i] else {
                out.push(None);
                continue;
            };
            if i + 1 < period {
                out.push(None);
                continue;
            }

            let start = i + 1 - period;
            let mut best = match num_series[start] {
                Some(v) => v,
                None => {
                    out.push(None);
                    continue;
                }
            };

            let mut complete = true;
            for value in num_series.iter().take(i + 1).skip(start) {
                let Some(value) = value else {
                    complete = false;
                    break;
                };
                if (greater && *value > best) || (!greater && *value < best) {
                    best = *value;
                }
            }
            out.push(complete.then_some(best));
        }

        Ok(Value::NumSeries(out))
    }

    fn impl_window_sumd(&mut self, args: &[Expr], average: bool) -> Result<Value, EvalErr> {
        let (value, period_series, len) =
            self.dynamic_num_window_args(args, if average { "MAD" } else { "SUMD" })?;
        let num_series = Value::as_num_series(&value, len)?;
        let mut out = Vec::with_capacity(len);

        for i in 0..len {
            let Some(period) = period_series[i] else {
                out.push(None);
                continue;
            };
            if i + 1 < period {
                out.push(None);
                continue;
            }

            let start = i + 1 - period;
            let mut sum = 0.0;
            let mut has_none = false;
            for value in num_series.iter().take(i + 1).skip(start) {
                match value {
                    Some(value) => sum += value,
                    None => {
                        has_none = true;
                        break;
                    }
                }
            }

            if has_none {
                out.push(None);
            } else if average {
                out.push(Some(sum / period as f64));
            } else {
                out.push(Some(sum));
            }
        }

        Ok(Value::NumSeries(out))
    }

    fn impl_stdd(&mut self, args: &[Expr]) -> Result<Value, EvalErr> {
        let (value, period_series, len) = self.dynamic_num_window_args(args, "STDD")?;
        let num_series = Value::as_num_series(&value, len)?;
        let mut out = Vec::with_capacity(len);

        for i in 0..len {
            let Some(period) = period_series[i] else {
                out.push(None);
                continue;
            };
            if i + 1 < period {
                out.push(None);
                continue;
            }

            let start = i + 1 - period;
            let mut sum = 0.0;
            let mut has_none = false;
            for value in num_series.iter().take(i + 1).skip(start) {
                match value {
                    Some(value) => sum += value,
                    None => {
                        has_none = true;
                        break;
                    }
                }
            }
            if has_none {
                out.push(None);
                continue;
            }

            let mean = sum / period as f64;
            let mut sum_sq = 0.0;
            for value in num_series.iter().take(i + 1).skip(start) {
                if let Some(value) = value {
                    sum_sq += (value - mean).powi(2);
                }
            }
            out.push(Some((sum_sq / period as f64).sqrt()));
        }

        Ok(Value::NumSeries(out))
    }

    fn impl_rankd(
        &mut self,
        args: &[Expr],
        fn_name: &str,
        greater_first: bool,
    ) -> Result<Value, EvalErr> {
        let (value, period_series, len) = self.dynamic_num_window_args(args, fn_name)?;
        let num_series = Value::as_num_series(&value, len)?;
        let mut out = Vec::with_capacity(len);

        for i in 0..len {
            let Some(period) = period_series[i] else {
                out.push(None);
                continue;
            };
            if i + 1 < period {
                out.push(None);
                continue;
            }

            let start = i + 1 - period;
            let curr = match num_series[i] {
                Some(v) => v,
                None => {
                    out.push(None);
                    continue;
                }
            };
            let mut count = 1usize;
            let mut bad = false;
            for history in num_series.iter().take(i).skip(start) {
                let Some(history) = history else {
                    bad = true;
                    break;
                };
                if (greater_first && (*history > curr + EPS || (*history - curr).abs() <= EPS))
                    || (!greater_first && (*history < curr - EPS || (*history - curr).abs() <= EPS))
                {
                    count += 1;
                }
            }

            if bad {
                out.push(None);
            } else {
                out.push(Some(count as f64));
            }
        }

        Ok(Value::NumSeries(out))
    }

    fn impl_abs(&mut self, args: &[Expr]) -> Result<Value, EvalErr> {
        if args.len() != 1 {
            return Err(EvalErr {
                msg: "ABS需要一个参数".to_string(),
            });
        }

        let v = self.eval_expr(&args[0])?;
        if matches!(v, Value::Num(_) | Value::Bool(_)) {
            let scalar = match v {
                Value::Num(n) => Some(n),
                Value::Bool(b) => b.as_num(),
                _ => unreachable!(),
            };
            return Ok(scalar
                .filter(|n| n.is_finite())
                .map(|n| Value::Num(n.abs()))
                .unwrap_or(Value::Bool(Truth::Unknown)));
        }
        let len = Value::len_of(&v);
        let vs = Value::as_num_series(&v, len)?;
        let mut out = Vec::with_capacity(len);
        for x in vs.iter().take(len) {
            out.push(x.map(|x| x.abs()));
        }
        Ok(Value::NumSeries(out))
    }

    fn impl_condition_window(
        &mut self,
        args: &[Expr],
        dynamic: bool,
        exists: bool,
    ) -> Result<Value, EvalErr> {
        let name = match (dynamic, exists) {
            (true, true) => "EXISTD",
            (true, false) => "COUNTD",
            (false, true) => "EXIST",
            (false, false) => "COUNT",
        };
        if args.len() != if dynamic { 3 } else { 2 } {
            return Err(EvalErr {
                msg: format!("{name}参数数量错误"),
            });
        }
        let condition = self.eval_expr(&args[0])?;
        let period = self.eval_expr(&args[1])?;
        let len = if dynamic {
            Value::len_of(&condition).max(Value::len_of(&period))
        } else {
            Value::len_of(&condition)
        };
        let conditions = Value::as_truth_series(&condition, len)?;
        let periods = if dynamic {
            let limit = self.dynamic_limit(&args[2], name)?;
            self.dynamic_period_series(period, len, limit, 1)?
        } else {
            let period = Value::as_num(&period)?;
            vec![
                Some(if period as i64 <= 0 {
                    1
                } else {
                    period as usize
                });
                len
            ]
        };
        let mut prefix = Vec::with_capacity(len + 1);
        prefix.push((0usize, 0usize));
        for truth in conditions.iter() {
            let (hits, missing) = *prefix.last().unwrap();
            prefix.push((
                hits + usize::from(truth.is_true()),
                missing + usize::from(!truth.is_known()),
            ));
        }
        let mut counts = Vec::with_capacity(if exists { 0 } else { len });
        let mut truths = Vec::with_capacity(if exists { len } else { 0 });
        for (day, period) in periods.into_iter().enumerate() {
            let Some(period) = period else {
                if exists {
                    truths.push(Truth::Unknown);
                } else {
                    counts.push(None);
                }
                continue;
            };
            let start = (day + 1).saturating_sub(period);
            let hits = prefix[day + 1].0 - prefix[start].0;
            let missing = day + 1 < period || prefix[day + 1].1 != prefix[start].1;
            if exists {
                truths.push(if hits > 0 {
                    Truth::True
                } else if missing {
                    Truth::Unknown
                } else {
                    Truth::False
                });
            } else {
                counts.push((!missing).then_some(hits as f64));
            }
        }
        Ok(if exists {
            Value::BoolSeries(truths)
        } else {
            Value::NumSeries(counts)
        })
    }

    fn impl_countd(&mut self, args: &[Expr]) -> Result<Value, EvalErr> {
        self.impl_condition_window(args, true, false)
    }
    fn impl_existd(&mut self, args: &[Expr]) -> Result<Value, EvalErr> {
        self.impl_condition_window(args, true, true)
    }

    fn impl_max(&mut self, args: &[Expr]) -> Result<Value, EvalErr> {
        if args.len() != 2 {
            return Err(EvalErr {
                msg: "MAX需要两个参数".to_string(),
            });
        }

        let a = self.eval_expr(&args[0])?;
        let b = self.eval_expr(&args[1])?;
        if matches!(a, Value::Num(_) | Value::Bool(_))
            && matches!(b, Value::Num(_) | Value::Bool(_))
        {
            let l = match a {
                Value::Num(n) => Some(n),
                Value::Bool(t) => t.as_num(),
                _ => unreachable!(),
            }
            .filter(|n| n.is_finite());
            let r = match b {
                Value::Num(n) => Some(n),
                Value::Bool(t) => t.as_num(),
                _ => unreachable!(),
            }
            .filter(|n| n.is_finite());
            return Ok(match (l, r) {
                (Some(x), Some(y)) => Value::Num(x.max(y)),
                _ => Value::Bool(Truth::Unknown),
            });
        }
        let len = usize::max(Value::len_of(&a), Value::len_of(&b));
        let a_series = Value::as_num_series(&a, len)?;
        let b_series = Value::as_num_series(&b, len)?;
        let mut out = Vec::with_capacity(len);
        for i in 0..len {
            match (a_series[i], b_series[i]) {
                (Some(x), Some(y)) => out.push(Some(x.max(y))),
                _ => out.push(None),
            }
        }
        Ok(Value::NumSeries(out))
    }

    fn impl_refd(&mut self, args: &[Expr]) -> Result<Value, EvalErr> {
        if args.len() != 3 {
            return Err(EvalErr {
                msg: "REFD需要三个参数".to_string(),
            });
        }

        let v = self.eval_expr(&args[0])?;
        let period = self.eval_expr(&args[1])?;
        let len = Value::len_of(&v).max(Value::len_of(&period));
        let num_series = Value::as_num_series(&v, len)?;
        let max_period = self.dynamic_limit(&args[2], "REFD")?;
        let period_series = self.dynamic_period_series(period, len, max_period, 0)?;
        let mut out = Vec::with_capacity(len);

        for i in 0..len {
            let Some(period) = period_series[i] else {
                out.push(None);
                continue;
            };
            if i < period {
                out.push(None);
            } else {
                out.push(num_series[i - period]);
            }
        }

        Ok(Value::NumSeries(out))
    }

    fn impl_min(&mut self, args: &[Expr]) -> Result<Value, EvalErr> {
        if args.len() != 2 {
            return Err(EvalErr {
                msg: "MIN需要两个参数".to_string(),
            });
        }

        let a = self.eval_expr(&args[0])?;
        let b = self.eval_expr(&args[1])?;
        if matches!(a, Value::Num(_) | Value::Bool(_))
            && matches!(b, Value::Num(_) | Value::Bool(_))
        {
            let l = match a {
                Value::Num(n) => Some(n),
                Value::Bool(t) => t.as_num(),
                _ => unreachable!(),
            }
            .filter(|n| n.is_finite());
            let r = match b {
                Value::Num(n) => Some(n),
                Value::Bool(t) => t.as_num(),
                _ => unreachable!(),
            }
            .filter(|n| n.is_finite());
            return Ok(match (l, r) {
                (Some(x), Some(y)) => Value::Num(x.min(y)),
                _ => Value::Bool(Truth::Unknown),
            });
        }
        let len = usize::max(Value::len_of(&a), Value::len_of(&b));
        let as_ = Value::as_num_series(&a, len)?;
        let bs_ = Value::as_num_series(&b, len)?;
        let mut out = Vec::with_capacity(len);
        for i in 0..len {
            match (as_[i], bs_[i]) {
                (Some(x), Some(y)) => out.push(Some(x.min(y))),
                _ => out.push(None),
            }
        }
        Ok(Value::NumSeries(out))
    }

    fn impl_hhvd(&mut self, args: &[Expr]) -> Result<Value, EvalErr> {
        self.impl_extremed(args, "HHVD", true)
    }

    fn impl_llvd(&mut self, args: &[Expr]) -> Result<Value, EvalErr> {
        self.impl_extremed(args, "LLVD", false)
    }

    fn impl_div(&mut self, args: &[Expr]) -> Result<Value, EvalErr> {
        if args.len() != 2 {
            return Err(EvalErr {
                msg: "DIV需要两个参数".to_string(),
            });
        }

        let a = self.eval_expr(&args[0])?;
        let b = self.eval_expr(&args[1])?;

        if matches!(a, Value::Num(_) | Value::Bool(_))
            && matches!(b, Value::Num(_) | Value::Bool(_))
        {
            let l = match a {
                Value::Num(n) => Some(n),
                Value::Bool(t) => t.as_num(),
                _ => unreachable!(),
            }
            .filter(|n| n.is_finite());
            let r = match b {
                Value::Num(n) => Some(n),
                Value::Bool(t) => t.as_num(),
                _ => unreachable!(),
            }
            .filter(|n| n.is_finite());
            return Ok(match (l, r) {
                (Some(l), Some(r)) => {
                    if r.abs() < EPS {
                        Value::Num(0.0)
                    } else {
                        Value::Num(l / r)
                    }
                }
                _ => Value::Bool(Truth::Unknown),
            });
        }

        let len = usize::max(Value::len_of(&a), Value::len_of(&b));
        let ls = Value::as_num_series(&a, len)?;
        let rs = Value::as_num_series(&b, len)?;
        let mut out: Vec<Option<f64>> = Vec::with_capacity(len);

        for i in 0..len {
            match (ls[i], rs[i]) {
                (Some(l), Some(r)) => {
                    if r.abs() < EPS {
                        out.push(Some(0.0));
                    } else {
                        out.push(Some(l / r));
                    }
                }
                _ => out.push(None),
            }
        }

        Ok(Value::NumSeries(out))
    }

    fn impl_count(&mut self, args: &[Expr]) -> Result<Value, EvalErr> {
        self.impl_condition_window(args, false, false)
    }
    fn impl_exist(&mut self, args: &[Expr]) -> Result<Value, EvalErr> {
        self.impl_condition_window(args, false, true)
    }

    fn impl_ma(&mut self, args: &[Expr]) -> Result<Value, EvalErr> {
        if args.len() != 2 {
            return Err(EvalErr {
                msg: "MA需要两个参数".to_string(),
            });
        }

        let values = self.eval_expr(&args[0])?;
        let len = Value::len_of(&values);

        let ori_n = Value::as_num(&self.eval_expr(&args[1])?)?;
        let std_n = { if ori_n as i64 <= 0 { 1 } else { ori_n as usize } };
        let num_series = Value::as_num_series(&values, len)?;
        let mut out = Vec::with_capacity(len);
        for i in 0..len {
            if i + 1 < std_n {
                out.push(None);
                continue;
            }

            let start = i + 1 - std_n;
            let mut sum = 0.0;
            let mut has_none = false;

            for v in &num_series[start..=i] {
                match v {
                    Some(v) => sum += v,
                    None => {
                        has_none = true;
                        break;
                    }
                }
            }
            if has_none {
                out.push(None);
            } else {
                out.push(Some(sum / std_n as f64));
            }
        }

        Ok(Value::NumSeries(out))
    }

    fn impl_ref(&mut self, args: &[Expr]) -> Result<Value, EvalErr> {
        if args.len() != 2 {
            return Err(EvalErr {
                msg: "REF需要两个参数".to_string(),
            });
        }

        let v = self.eval_expr(&args[0])?;
        let len = Value::len_of(&v);
        let num_series = Value::as_num_series(&v, len)?;
        let mut out = Vec::with_capacity(len);
        let ori_n = Value::as_num(&self.eval_expr(&args[1])?)?;
        let std_n = { if ori_n as i64 <= 0 { 0 } else { ori_n as usize } };

        for i in 0..len {
            if i < std_n {
                out.push(None);
            } else {
                out.push(num_series[i - std_n])
            }
        }
        Ok(Value::NumSeries(out))
    }

    fn impl_last(&mut self, args: &[Expr]) -> Result<Value, EvalErr> {
        if args.len() != 2 {
            return Err(EvalErr {
                msg: "LAST需要两个参数".to_string(),
            });
        }

        let v = self.eval_expr(&args[0])?;
        let ori_n = Value::as_num(&self.eval_expr(&args[1])?)?;
        let std_n = if ori_n as i64 <= 0 { 0 } else { ori_n as usize };

        let len = Value::len_of(&v);

        if std_n >= len {
            return Err(EvalErr {
                msg: format!("LAST偏移越界: 序列长度={len}, 偏移={std_n}"),
            });
        }

        let idx = len - 1 - std_n;
        match v {
            Value::Num(n) => Ok(Value::Num(n)),
            Value::Bool(b) => Ok(Value::Bool(b)),
            Value::NumSeries(ns) => match ns[idx] {
                Some(n) => Ok(Value::Num(n)),
                None => Ok(Value::Bool(Truth::Unknown)),
            },
            Value::NumWindow { values, range } => match values[range.start + idx] {
                Some(n) => Ok(Value::Num(n)),
                None => Ok(Value::Bool(Truth::Unknown)),
            },
            Value::LatestNum { len: vlen, value } => {
                match if idx + 1 == vlen { value } else { None } {
                    Some(n) => Ok(Value::Num(n)),
                    None => Ok(Value::Bool(Truth::Unknown)),
                }
            }
            Value::SeriesWithTail {
                head,
                head_len,
                tail,
            } => match if idx == head_len { tail } else { head[idx] } {
                Some(n) => Ok(Value::Num(n)),
                None => Ok(Value::Bool(Truth::Unknown)),
            },
            Value::SharedNumSeries(ns) => match ns[idx] {
                Some(n) => Ok(Value::Num(n)),
                None => Ok(Value::Bool(Truth::Unknown)),
            },
            Value::BoolSeries(bs) => Ok(Value::Bool(bs[idx])),
        }
    }

    fn impl_hhv(&mut self, args: &[Expr]) -> Result<Value, EvalErr> {
        self.impl_fixed_extreme(args, "HHV", true)
    }

    fn impl_llv(&mut self, args: &[Expr]) -> Result<Value, EvalErr> {
        self.impl_fixed_extreme(args, "LLV", false)
    }

    fn impl_fixed_extreme(
        &mut self,
        args: &[Expr],
        name: &str,
        highest: bool,
    ) -> Result<Value, EvalErr> {
        if args.len() != 2 {
            return Err(EvalErr {
                msg: format!("{name}需要两个参数"),
            });
        }
        let value = self.eval_expr(&args[0])?;
        let len = Value::len_of(&value);
        let values = Value::as_num_series(&value, len)?;
        let ori_n = Value::as_num(&self.eval_expr(&args[1])?)?;
        let period = if ori_n as i64 <= 0 { 1 } else { ori_n as usize };
        if period == 1 {
            return Ok(Value::NumSeries(values.into_owned()));
        }
        if period > len {
            return Ok(Value::NumSeries(vec![None; len]));
        }
        let mut out = Vec::with_capacity(len);
        // Small windows cost less to scan than to maintain a deque.
        if period <= 8 {
            for i in 0..len {
                if i + 1 < period {
                    out.push(None);
                    continue;
                }
                let window = &values[i + 1 - period..=i];
                let mut extreme = window[0];
                for value in window {
                    match (extreme, value) {
                        (Some(previous), Some(value)) => {
                            if if highest {
                                *value > previous
                            } else {
                                *value < previous
                            } {
                                extreme = Some(*value);
                            }
                        }
                        _ => {
                            extreme = None;
                            break;
                        }
                    }
                }
                out.push(extreme);
            }
            return Ok(Value::NumSeries(out));
        }
        let mut extrema = VecDeque::<(usize, f64)>::new();
        let mut missing = 0usize;
        for i in 0..len {
            let start = (i + 1).saturating_sub(period);
            if i >= period {
                missing -= usize::from(values[i - period].is_none());
            }
            while extrema.front().is_some_and(|&(day, _)| day < start) {
                extrema.pop_front();
            }
            match values[i] {
                None => missing += 1,
                Some(value) if !value.is_nan() => {
                    // Strict comparison retains the oldest equal value, including signed zero.
                    while extrema.back().is_some_and(|&(_, previous)| {
                        if highest {
                            previous < value
                        } else {
                            previous > value
                        }
                    }) {
                        extrema.pop_back();
                    }
                    extrema.push_back((i, value));
                }
                Some(_) => {}
            }
            out.push(if i + 1 < period || missing > 0 {
                None
            } else if values[start].is_some_and(f64::is_nan) {
                // The original scan starts at the first value: a leading NaN stays NaN.
                values[start]
            } else {
                extrema.front().map(|&(_, value)| value)
            });
        }
        Ok(Value::NumSeries(out))
    }

    fn impl_sum(&mut self, args: &[Expr]) -> Result<Value, EvalErr> {
        if args.len() != 2 {
            return Err(EvalErr {
                msg: "SUM需要两个参数".to_string(),
            });
        }

        let v = self.eval_expr(&args[0])?;
        let len = Value::len_of(&v);
        let num_series = Value::as_num_series(&v, len)?;
        let mut out = Vec::with_capacity(len);
        let ori_n = Value::as_num(&self.eval_expr(&args[1])?)?;
        let std_n = { if ori_n as i64 <= 0 { 1 } else { ori_n as usize } };

        for i in 0..len {
            if i + 1 < std_n {
                out.push(None);
                continue;
            }

            let start = i + 1 - std_n;
            let mut has_none = false;
            let mut sum = 0.0;

            for j in start..=i {
                match num_series[j] {
                    Some(a) => sum += a,
                    None => {
                        has_none = true;
                        break;
                    }
                }
            }
            if has_none {
                out.push(None);
            } else {
                out.push(Some(sum));
            }
        }
        Ok(Value::NumSeries(out))
    }

    fn impl_std(&mut self, args: &[Expr]) -> Result<Value, EvalErr> {
        if args.len() != 2 {
            return Err(EvalErr {
                msg: "STD需要两个参数".to_string(),
            });
        }

        let v = self.eval_expr(&args[0])?;
        let len = Value::len_of(&v);
        let num_series = Value::as_num_series(&v, len)?;
        let mut out = Vec::with_capacity(len);
        let ori_n = Value::as_num(&self.eval_expr(&args[1])?)?;
        let std_n = { if ori_n as i64 <= 0 { 1 } else { ori_n as usize } };

        for i in 0..len {
            if i + 1 < std_n {
                out.push(None);
                continue;
            }
            let start = i + 1 - std_n;
            let mut sum = 0.0;
            let mut has_none = false;

            for j in start..=i {
                match num_series[j] {
                    Some(x) => sum += x,
                    None => {
                        has_none = true;
                        break;
                    }
                }
            }
            if has_none {
                out.push(None);
                continue;
            }

            let mean = sum / std_n as f64;
            let mut sum_sq = 0.0;
            for j in start..=i {
                if let Some(x) = num_series[j] {
                    sum_sq += (x - mean).powi(2);
                }
            }
            out.push(Some((sum_sq / std_n as f64).sqrt()));
        }
        Ok(Value::NumSeries(out))
    }

    fn eval_window_int_arg(
        &mut self,
        fn_name: &str,
        expr: &Expr,
        min_val: usize,
    ) -> Result<usize, EvalErr> {
        let raw = Value::as_num(&self.eval_expr(expr)?)?;
        if !raw.is_finite()
            || raw < min_val as f64
            || raw.fract().abs() > EPS
            || raw > usize::MAX as f64
        {
            return Err(EvalErr {
                msg: format!("{fn_name}窗口/步长参数应为不小于{min_val}的整数"),
            });
        }
        Ok(raw.round() as usize)
    }

    fn impl_delta(&mut self, args: &[Expr], divide_by_n: bool) -> Result<Value, EvalErr> {
        let fn_name = if divide_by_n { "DERIV" } else { "DELTA" };
        if args.len() != 2 {
            return Err(EvalErr {
                msg: format!("{fn_name}需要两个参数"),
            });
        }
        let v = self.eval_expr(&args[0])?;
        let len = Value::len_of(&v);
        let num_series = Value::as_num_series(&v, len)?;
        let n = self.eval_window_int_arg(fn_name, &args[1], 1)?;
        let denom = if divide_by_n { n as f64 } else { 1.0 };
        let mut out = vec![None; len];
        for i in n..len {
            if let (Some(cur), Some(prev)) = (
                num_series[i].filter(|x| x.is_finite()),
                num_series[i - n].filter(|x| x.is_finite()),
            ) {
                let res = (cur - prev) / denom;
                if res.is_finite() {
                    out[i] = Some(res);
                }
            }
        }
        Ok(Value::NumSeries(out))
    }

    fn impl_deriv2(&mut self, args: &[Expr]) -> Result<Value, EvalErr> {
        if args.len() != 2 {
            return Err(EvalErr {
                msg: "DERIV2需要两个参数".to_string(),
            });
        }
        let v = self.eval_expr(&args[0])?;
        let len = Value::len_of(&v);
        let num_series = Value::as_num_series(&v, len)?;
        let n = self.eval_window_int_arg("DERIV2", &args[1], 1)?;
        let n2 = n.saturating_mul(2);
        let denom = (n as f64) * (n as f64);
        let mut out = vec![None; len];
        for i in n2..len {
            if let (Some(a), Some(b), Some(c)) = (
                num_series[i].filter(|x| x.is_finite()),
                num_series[i - n].filter(|x| x.is_finite()),
                num_series[i - n2].filter(|x| x.is_finite()),
            ) {
                let res = (a - 2.0 * b + c) / denom;
                if res.is_finite() {
                    out[i] = Some(res);
                }
            }
        }
        Ok(Value::NumSeries(out))
    }

    fn impl_slope(&mut self, args: &[Expr]) -> Result<Value, EvalErr> {
        if args.len() != 2 {
            return Err(EvalErr {
                msg: "SLOPE需要两个参数".to_string(),
            });
        }
        let v = self.eval_expr(&args[0])?;
        let len = Value::len_of(&v);
        let num_series = Value::as_num_series(&v, len)?;
        let n = self.eval_window_int_arg("SLOPE", &args[1], 2)?;
        let nf = n as f64;
        let mean_x = (nf - 1.0) * 0.5;
        let denom = nf * (nf * nf - 1.0) / 12.0;
        let mut out = vec![None; len];
        for i in (n - 1)..len {
            let start = i + 1 - n;
            let mut sum_xy = 0.0;
            let mut valid = true;
            for k in 0..n {
                match num_series[start + k].filter(|x| x.is_finite()) {
                    Some(y) => {
                        sum_xy += (k as f64 - mean_x) * y;
                    }
                    None => {
                        valid = false;
                        break;
                    }
                }
            }
            if valid {
                let res = sum_xy / denom;
                if res.is_finite() {
                    out[i] = Some(res);
                }
            }
        }
        Ok(Value::NumSeries(out))
    }

    fn impl_integral(&mut self, args: &[Expr]) -> Result<Value, EvalErr> {
        if args.len() != 2 {
            return Err(EvalErr {
                msg: "INTEGRAL需要两个参数".to_string(),
            });
        }
        let v = self.eval_expr(&args[0])?;
        let len = Value::len_of(&v);
        let num_series = Value::as_num_series(&v, len)?;
        let n = self.eval_window_int_arg("INTEGRAL", &args[1], 2)?;
        let mut out = vec![None; len];
        for i in (n - 1)..len {
            let start = i + 1 - n;
            let mut area = 0.0;
            let mut valid = true;
            for k in 0..n {
                match num_series[start + k].filter(|x| x.is_finite()) {
                    Some(y) => {
                        let w = if k == 0 || k + 1 == n { 0.5 } else { 1.0 };
                        area += w * y;
                    }
                    None => {
                        valid = false;
                        break;
                    }
                }
            }
            if valid && area.is_finite() {
                out[i] = Some(area);
            }
        }
        Ok(Value::NumSeries(out))
    }

    fn impl_all_agg(&mut self, func: ExpressionFunction, args: &[Expr]) -> Result<Value, EvalErr> {
        if !(1..=2).contains(&args.len()) {
            return Err(EvalErr {
                msg: format!("{}需要1或2个参数：序列[, 条件]", func.name()),
            });
        }
        let val = self.eval_expr(&args[0])?;
        let cond_val = if args.len() == 2 {
            Some(self.eval_expr(&args[1])?)
        } else {
            None
        };
        let len = match &cond_val {
            Some(c) => Value::len_of(&val).max(Value::len_of(c)),
            None => Value::len_of(&val),
        };
        let series = Value::as_num_series(&val, len)?;
        let cond = match &cond_val {
            Some(c) => Some(Value::as_bool_series(c, len)?),
            None => None,
        };

        let mut samples: Vec<f64> = Vec::new();
        for i in 0..len {
            if let Some(mask) = &cond
                && !mask[i]
            {
                continue;
            }
            if let Some(x) = series[i].filter(|v| v.is_finite()) {
                samples.push(x);
            }
        }
        if samples.is_empty() {
            return Ok(Value::Num(f64::NAN));
        }

        let res = match func {
            ExpressionFunction::AllSum => samples.iter().sum::<f64>(),
            ExpressionFunction::AllMean => samples.iter().sum::<f64>() / samples.len() as f64,
            ExpressionFunction::AllMin => samples.iter().copied().fold(f64::INFINITY, f64::min),
            ExpressionFunction::AllMax => {
                samples.iter().copied().fold(f64::NEG_INFINITY, f64::max)
            }
            ExpressionFunction::AllMedian => {
                samples.sort_by(|a, b| a.total_cmp(b));
                let n = samples.len();
                if n % 2 == 1 {
                    samples[n / 2]
                } else {
                    0.5 * (samples[n / 2 - 1] + samples[n / 2])
                }
            }
            ExpressionFunction::AllStd => {
                let n = samples.len() as f64;
                let mean = samples.iter().sum::<f64>() / n;
                let var = samples.iter().map(|&x| (x - mean).powi(2)).sum::<f64>() / n;
                var.sqrt()
            }
            ExpressionFunction::AllKurt => {
                let n = samples.len() as f64;
                let mean = samples.iter().sum::<f64>() / n;
                let var = samples.iter().map(|&x| (x - mean).powi(2)).sum::<f64>() / n;
                let std = var.sqrt();
                if std > 1e-6 {
                    samples
                        .iter()
                        .map(|&x| ((x - mean) / std).powi(4))
                        .sum::<f64>()
                        / n
                } else {
                    3.0
                }
            }
            _ => f64::NAN,
        };
        Ok(Value::Num(res))
    }

    fn impl_all_count(&mut self, args: &[Expr]) -> Result<Value, EvalErr> {
        if args.len() != 1 {
            return Err(EvalErr {
                msg: "ALL_COUNT需要1个参数：条件".to_string(),
            });
        }
        let cond_val = self.eval_expr(&args[0])?;
        let len = Value::len_of(&cond_val);
        let cond = Value::as_bool_series(&cond_val, len)?;
        let cnt = cond.iter().filter(|&&b| b).count();
        Ok(Value::Num(cnt as f64))
    }

    fn impl_all_corr(&mut self, args: &[Expr]) -> Result<Value, EvalErr> {
        if !(2..=3).contains(&args.len()) {
            return Err(EvalErr {
                msg: "ALL_CORR需要2或3个参数：序列X, 序列Y[, 条件]".to_string(),
            });
        }
        let vx = self.eval_expr(&args[0])?;
        let vy = self.eval_expr(&args[1])?;
        let cond_val = if args.len() == 3 {
            Some(self.eval_expr(&args[2])?)
        } else {
            None
        };
        let mut len = Value::len_of(&vx).max(Value::len_of(&vy));
        if let Some(c) = &cond_val {
            len = len.max(Value::len_of(c));
        }
        let sx = Value::as_num_series(&vx, len)?;
        let sy = Value::as_num_series(&vy, len)?;
        let cond = match &cond_val {
            Some(c) => Some(Value::as_bool_series(c, len)?),
            None => None,
        };
        let mut xs = Vec::new();
        let mut ys = Vec::new();
        for i in 0..len {
            if let Some(mask) = &cond
                && !mask[i]
            {
                continue;
            }
            if let (Some(x), Some(y)) = (
                sx[i].filter(|v| v.is_finite()),
                sy[i].filter(|v| v.is_finite()),
            ) {
                xs.push(x);
                ys.push(y);
            }
        }
        if xs.len() < 3 {
            return Ok(Value::Num(f64::NAN));
        }
        let n = xs.len() as f64;
        let mx = xs.iter().sum::<f64>() / n;
        let my = ys.iter().sum::<f64>() / n;
        let mut cov = 0.0;
        let mut vx_sum = 0.0;
        let mut vy_sum = 0.0;
        for (&x, &y) in xs.iter().zip(ys.iter()) {
            let dx = x - mx;
            let dy = y - my;
            cov += dx * dy;
            vx_sum += dx * dx;
            vy_sum += dy * dy;
        }
        let denom = (vx_sum * vy_sum).sqrt();
        if denom > 1e-12 {
            Ok(Value::Num((cov / denom).clamp(-1.0, 1.0)))
        } else {
            Ok(Value::Num(0.0))
        }
    }

    fn impl_day_pick(&mut self, func: ExpressionFunction, args: &[Expr]) -> Result<Value, EvalErr> {
        if !(1..=2).contains(&args.len()) {
            return Err(EvalErr {
                msg: format!("{}需要1或2个参数：序列[, 条件]", func.name()),
            });
        }
        let val = self.eval_expr(&args[0])?;
        let cond_val = if args.len() == 2 {
            Some(self.eval_expr(&args[1])?)
        } else {
            None
        };
        let mut len = Value::len_of(&val);
        if let Some(c) = &cond_val {
            len = len.max(Value::len_of(c));
        }
        let day_series = match self.vars.get("DAY_IDX") {
            Some(v) => {
                len = len.max(Value::len_of(v));
                Some(Value::as_num_series(v, len)?)
            }
            None => None,
        };
        let series = Value::as_num_series(&val, len)?;
        let cond = match &cond_val {
            Some(c) => Some(Value::as_bool_series(c, len)?),
            None => None,
        };
        let take_first = matches!(func, ExpressionFunction::DayFirst);
        let mut picked: std::collections::HashMap<i64, f64> = std::collections::HashMap::new();
        for i in 0..len {
            if let Some(mask) = &cond
                && !mask[i]
            {
                continue;
            }
            let Some(x) = series[i].filter(|v| v.is_finite()) else {
                continue;
            };
            let day_key = day_series
                .as_ref()
                .and_then(|ds| ds[i])
                .filter(|d| d.is_finite())
                .map(|d| d.round() as i64)
                .unwrap_or(0);
            if take_first {
                picked.entry(day_key).or_insert(x);
            } else {
                picked.insert(day_key, x);
            }
        }
        let mut out = Vec::with_capacity(len);
        for i in 0..len {
            let day_key = day_series
                .as_ref()
                .and_then(|ds| ds[i])
                .filter(|d| d.is_finite())
                .map(|d| d.round() as i64)
                .unwrap_or(0);
            out.push(picked.get(&day_key).copied());
        }
        Ok(Value::NumSeries(out))
    }

    fn impl_if(&mut self, args: &[Expr]) -> Result<Value, EvalErr> {
        if args.len() != 3 {
            return Err(EvalErr {
                msg: "IF需要三个参数".to_string(),
            });
        }

        let cond = self.eval_expr(&args[0])?;
        let l = self.eval_expr(&args[1])?;
        let r = self.eval_expr(&args[2])?;
        let len_cond = Value::len_of(&cond);
        let len_l = Value::len_of(&l);
        let len_r = Value::len_of(&r);
        let len = len_cond.max(len_l).max(len_r);

        let b_series = TruthOperand::from_value(&cond, len)?;
        let l_series = NumOperand::from_value(&l, len)?;
        let r_series = NumOperand::from_value(&r, len)?;
        let mut out = Vec::with_capacity(len);

        for i in 0..len {
            out.push(match b_series.get(i) {
                Truth::True => l_series.get(i),
                Truth::False => r_series.get(i),
                Truth::Unknown => None,
            });
        }
        Ok(Value::NumSeries(out))
    }

    fn impl_cross(&mut self, args: &[Expr]) -> Result<Value, EvalErr> {
        if args.len() != 2 {
            return Err(EvalErr {
                msg: "CROSS需要两个参数".to_string(),
            });
        }

        let l = self.eval_expr(&args[0])?;
        let r = self.eval_expr(&args[1])?;
        let len_l = Value::len_of(&l);
        let len_r = Value::len_of(&r);
        let len = len_l.max(len_r);
        let l_series = Value::as_num_series(&l, len)?;
        let r_series = Value::as_num_series(&r, len)?;
        let mut out = Vec::with_capacity(len);

        if len > 0 {
            out.push(Truth::Unknown);
        }
        for i in 1..len {
            let hit = match (l_series[i], r_series[i], l_series[i - 1], r_series[i - 1]) {
                (Some(a), Some(b), Some(pa), Some(pb))
                    if [a, b, pa, pb].iter().all(|n| n.is_finite()) =>
                {
                    (a > b + EPS && (pa < pb - EPS || (pa - pb).abs() <= EPS)).into()
                }
                _ => Truth::Unknown,
            };
            out.push(hit);
        }
        Ok(Value::BoolSeries(out))
    }

    fn impl_ema(&mut self, args: &[Expr]) -> Result<Value, EvalErr> {
        if args.len() != 2 {
            return Err(EvalErr {
                msg: "EMA需要两个参数".to_string(),
            });
        }

        let v = self.eval_expr(&args[0])?;
        let len = Value::len_of(&v);
        let n_series = Value::as_num_series(&v, len)?;
        let ori_n = Value::as_num(&self.eval_expr(&args[1])?)?;
        let std_n = { if ori_n as i64 <= 0 { 1 } else { ori_n as usize } };
        let alpha = 2.0 / (std_n as f64 + 1.0);
        let mut out = Vec::with_capacity(len);
        let mut prev: Option<f64> = None;

        for i in 0..len {
            match n_series[i] {
                None => {
                    out.push(None);
                    prev = None;
                }
                Some(x) => {
                    let ema = match prev {
                        None => x,
                        Some(p) => alpha * x + (1.0 - alpha) * p,
                    };
                    out.push(Some(ema));
                    prev = Some(ema);
                }
            }
        }
        Ok(Value::NumSeries(out))
    }

    fn impl_sma(&mut self, args: &[Expr]) -> Result<Value, EvalErr> {
        if args.len() != 3 {
            return Err(EvalErr {
                msg: "SMA需要三个参数".to_string(),
            });
        }

        let v = self.eval_expr(&args[0])?;
        let len = Value::len_of(&v);
        let n_series = Value::as_num_series(&v, len)?;
        let ori_n = Value::as_num(&self.eval_expr(&args[1])?)?;
        let ori_m = Value::as_num(&self.eval_expr(&args[2])?)?;
        let std_n = { if ori_n as i64 <= 0 { 1.0 } else { ori_n } };
        let std_m = if ori_m < 0.0 { 0.0 } else { ori_m };
        let alpha = (std_m / std_n).clamp(0.0, 1.0);
        let mut out = Vec::with_capacity(len);
        let mut prev: Option<f64> = None;

        for i in 0..len {
            match n_series[i] {
                None => {
                    out.push(None);
                    prev = None;
                }
                Some(x) => {
                    let ema = match prev {
                        None => x,
                        Some(p) => alpha * x + (1.0 - alpha) * p,
                    };
                    out.push(Some(ema));
                    prev = Some(ema);
                }
            }
        }
        Ok(Value::NumSeries(out))
    }

    fn impl_barslast(&mut self, args: &[Expr]) -> Result<Value, EvalErr> {
        if args.len() != 1 {
            return Err(EvalErr {
                msg: "BARSLAST需要一个参数".to_string(),
            });
        }

        let v = self.eval_expr(&args[0])?;
        let len = Value::len_of(&v);
        let b_series = Value::as_truth_series(&v, len)?;
        let mut out = Vec::with_capacity(len);
        let mut age: Option<usize> = None;
        for truth in b_series.iter() {
            age = match truth {
                Truth::True => Some(0),
                Truth::False => age.map(|age| age + 1),
                Truth::Unknown => None,
            };
            out.push(age.map(|age| age as f64));
        }
        Ok(Value::NumSeries(out))
    }

    fn impl_rsv(&mut self, args: &[Expr]) -> Result<Value, EvalErr> {
        if args.len() != 4 {
            return Err(EvalErr {
                msg: "RSV需要四个参数".to_string(),
            });
        }

        let c = self.eval_expr(&args[0])?;
        let h = self.eval_expr(&args[1])?;
        let l = self.eval_expr(&args[2])?;
        let ori_n = Value::as_num(&self.eval_expr(&args[3])?)?;
        let std_n = { if ori_n as i64 <= 0 { 1 } else { ori_n as usize } };

        let len = Value::len_of(&c)
            .max(Value::len_of(&h))
            .max(Value::len_of(&l));
        let c_s = Value::as_num_series(&c, len)?;
        let h_s = Value::as_num_series(&h, len)?;
        let l_s = Value::as_num_series(&l, len)?;
        let mut out = Vec::with_capacity(len);

        for i in 0..len {
            if i + 1 < std_n {
                out.push(None);
                continue;
            }
            let start = i + 1 - std_n;

            let c = match c_s[i] {
                Some(v) => v,
                None => {
                    out.push(None);
                    continue;
                }
            };

            let mut llv = f64::INFINITY;
            let mut hhv = f64::NEG_INFINITY;
            let mut bad = false;

            for j in start..=i {
                match (l_s[j], h_s[j]) {
                    (Some(l), Some(h)) => {
                        if l < llv {
                            llv = l;
                        }
                        if h > hhv {
                            hhv = h;
                        }
                    }
                    _ => {
                        bad = true;
                        break;
                    }
                }
            }
            if bad {
                out.push(None);
                continue;
            }

            let den = hhv - llv;
            if den.abs() < 1e-12 {
                out.push(Some(0.0));
            } else {
                out.push(Some(100.0 * (c - llv) / den));
            }
        }

        Ok(Value::NumSeries(out))
    }

    fn impl_rsvd(&mut self, args: &[Expr]) -> Result<Value, EvalErr> {
        if args.len() != 5 {
            return Err(EvalErr {
                msg: "RSVD需要五个参数".to_string(),
            });
        }

        let c = self.eval_expr(&args[0])?;
        let h = self.eval_expr(&args[1])?;
        let l = self.eval_expr(&args[2])?;
        let period = self.eval_expr(&args[3])?;
        let len = Value::len_of(&c)
            .max(Value::len_of(&h))
            .max(Value::len_of(&l))
            .max(Value::len_of(&period));
        let c_s = Value::as_num_series(&c, len)?;
        let h_s = Value::as_num_series(&h, len)?;
        let l_s = Value::as_num_series(&l, len)?;
        let max_period = self.dynamic_limit(&args[4], "RSVD")?;
        let period_series = self.dynamic_period_series(period, len, max_period, 1)?;
        let mut out = Vec::with_capacity(len);

        for i in 0..len {
            let Some(period) = period_series[i] else {
                out.push(None);
                continue;
            };
            if i + 1 < period {
                out.push(None);
                continue;
            }
            let start = i + 1 - period;
            let c = match c_s[i] {
                Some(v) => v,
                None => {
                    out.push(None);
                    continue;
                }
            };

            let mut llv = f64::INFINITY;
            let mut hhv = f64::NEG_INFINITY;
            let mut bad = false;
            for j in start..=i {
                match (l_s[j], h_s[j]) {
                    (Some(l), Some(h)) => {
                        if l < llv {
                            llv = l;
                        }
                        if h > hhv {
                            hhv = h;
                        }
                    }
                    _ => {
                        bad = true;
                        break;
                    }
                }
            }
            if bad {
                out.push(None);
                continue;
            }

            let den = hhv - llv;
            if den.abs() < EPS {
                out.push(Some(0.0));
            } else {
                out.push(Some(100.0 * (c - llv) / den));
            }
        }

        Ok(Value::NumSeries(out))
    }

    fn impl_grank(&mut self, args: &[Expr]) -> Result<Value, EvalErr> {
        if args.len() != 2 {
            return Err(EvalErr {
                msg: "RANK需要两个参数".to_string(),
            });
        }

        let v = self.eval_expr(&args[0])?;
        let len = Value::len_of(&v);
        let n_series = Value::as_num_series(&v, len)?;
        let ori_n = Value::as_num(&self.eval_expr(&args[1])?)?;
        let std_n = { if ori_n as i64 <= 0 { 1 } else { ori_n as usize } };
        let mut out = Vec::with_capacity(len);

        for i in 0..len {
            if i + 1 < std_n {
                out.push(None);
                continue;
            }
            let start = i + 1 - std_n;
            let mut count: usize = 1;
            let mut bad = false;
            let curr = match n_series[i] {
                Some(v) => v,
                None => {
                    out.push(None);
                    continue;
                }
            };
            for j in start..i {
                let history = match n_series[j] {
                    Some(v) => v,
                    None => {
                        bad = true;
                        break;
                    }
                };
                if history > curr + EPS || (history - curr).abs() <= EPS {
                    count += 1;
                }
            }
            if bad {
                out.push(None);
            } else {
                out.push(Some(count as f64));
            }
        }
        Ok(Value::NumSeries(out))
    }

    fn impl_rank_topcount(
        &mut self,
        args: &[Expr],
        greater_first: bool,
        fn_name: &str,
    ) -> Result<Value, EvalErr> {
        if args.len() != 4 {
            return Err(EvalErr {
                msg: format!("{fn_name}需要四个参数"),
            });
        }

        let value = self.eval_expr(&args[0])?;
        let cond = self.eval_expr(&args[1])?;
        let len = Value::len_of(&value).max(Value::len_of(&cond));
        let value_series = Value::as_num_series(&value, len)?;
        let cond_series = Value::as_truth_series(&cond, len)?;
        let ori_win = Value::as_num(&self.eval_expr(&args[2])?)?;
        let ori_topn = Value::as_num(&self.eval_expr(&args[3])?)?;
        let std_win = if ori_win as i64 <= 0 {
            1
        } else {
            ori_win as usize
        };
        let std_topn = if ori_topn as i64 <= 0 {
            1
        } else {
            ori_topn as usize
        };

        let mut out = Vec::with_capacity(len);
        for i in 0..len {
            if i + 1 < std_win {
                out.push(None);
                continue;
            }

            let start = i + 1 - std_win;
            let mut rows: Vec<(usize, f64, Truth)> = Vec::with_capacity(std_win);
            let mut has_none = false;
            for j in start..=i {
                match value_series[j] {
                    Some(v) => rows.push((j, v, cond_series[j])),
                    None => {
                        has_none = true;
                        break;
                    }
                }
            }

            if has_none {
                out.push(None);
                continue;
            }

            rows.sort_by(|a, b| {
                let primary = if greater_first {
                    b.1.partial_cmp(&a.1)
                } else {
                    a.1.partial_cmp(&b.1)
                };

                primary
                    .unwrap_or(std::cmp::Ordering::Equal)
                    .then_with(|| b.0.cmp(&a.0))
            });

            let keep_n = rows.len().min(std_topn);
            let selected = &rows[..keep_n];
            out.push(
                selected
                    .iter()
                    .all(|(_, _, truth)| truth.is_known())
                    .then(|| {
                        selected
                            .iter()
                            .filter(|(_, _, truth)| truth.is_true())
                            .count() as f64
                    }),
            );
        }

        Ok(Value::NumSeries(out))
    }

    fn impl_rank_topcountd(
        &mut self,
        args: &[Expr],
        greater_first: bool,
        fn_name: &str,
    ) -> Result<Value, EvalErr> {
        if args.len() != 5 {
            return Err(EvalErr {
                msg: format!("{fn_name}需要五个参数"),
            });
        }

        let value = self.eval_expr(&args[0])?;
        let cond = self.eval_expr(&args[1])?;
        let period = self.eval_expr(&args[2])?;
        let len = Value::len_of(&value)
            .max(Value::len_of(&cond))
            .max(Value::len_of(&period));
        let value_series = Value::as_num_series(&value, len)?;
        let cond_series = Value::as_truth_series(&cond, len)?;
        let max_period = self.dynamic_limit(&args[4], fn_name)?;
        let period_series = self.dynamic_period_series(period, len, max_period, 1)?;
        let ori_topn = Value::as_num(&self.eval_expr(&args[3])?)?;
        let std_topn = if ori_topn as i64 <= 0 {
            1
        } else {
            ori_topn as usize
        };

        let mut out = Vec::with_capacity(len);
        for i in 0..len {
            let Some(period) = period_series[i] else {
                out.push(None);
                continue;
            };
            if i + 1 < period {
                out.push(None);
                continue;
            }

            let start = i + 1 - period;
            let mut rows: Vec<(usize, f64, Truth)> = Vec::with_capacity(period);
            let mut has_none = false;
            for j in start..=i {
                match value_series[j] {
                    Some(v) => rows.push((j, v, cond_series[j])),
                    None => {
                        has_none = true;
                        break;
                    }
                }
            }
            if has_none {
                out.push(None);
                continue;
            }

            rows.sort_by(|a, b| {
                let primary = if greater_first {
                    b.1.partial_cmp(&a.1)
                } else {
                    a.1.partial_cmp(&b.1)
                };

                primary
                    .unwrap_or(std::cmp::Ordering::Equal)
                    .then_with(|| b.0.cmp(&a.0))
            });

            let keep_n = rows.len().min(std_topn);
            let selected = &rows[..keep_n];
            out.push(
                selected
                    .iter()
                    .all(|(_, _, truth)| truth.is_known())
                    .then(|| {
                        selected
                            .iter()
                            .filter(|(_, _, truth)| truth.is_true())
                            .count() as f64
                    }),
            );
        }

        Ok(Value::NumSeries(out))
    }

    fn impl_gtopcount(&mut self, args: &[Expr]) -> Result<Value, EvalErr> {
        self.impl_rank_topcount(args, true, "GTOPCOUNT")
    }

    fn impl_ltopcount(&mut self, args: &[Expr]) -> Result<Value, EvalErr> {
        self.impl_rank_topcount(args, false, "LTOPCOUNT")
    }

    fn impl_gtopcountd(&mut self, args: &[Expr]) -> Result<Value, EvalErr> {
        self.impl_rank_topcountd(args, true, "GTOPCOUNTD")
    }

    fn impl_ltopcountd(&mut self, args: &[Expr]) -> Result<Value, EvalErr> {
        self.impl_rank_topcountd(args, false, "LTOPCOUNTD")
    }

    fn impl_lrank(&mut self, args: &[Expr]) -> Result<Value, EvalErr> {
        if args.len() != 2 {
            return Err(EvalErr {
                msg: "RANK需要两个参数".to_string(),
            });
        }

        let v = self.eval_expr(&args[0])?;
        let len = Value::len_of(&v);
        let n_series = Value::as_num_series(&v, len)?;
        let ori_n = Value::as_num(&self.eval_expr(&args[1])?)?;
        let std_n = { if ori_n as i64 <= 0 { 1 } else { ori_n as usize } };
        let mut out = Vec::with_capacity(len);

        for i in 0..len {
            if i + 1 < std_n {
                out.push(None);
                continue;
            }
            let start = i + 1 - std_n;
            let mut count: usize = 1;
            let mut bad = false;
            let a = match n_series[i] {
                Some(v) => v,
                None => {
                    out.push(None);
                    continue;
                }
            };
            for j in start..i {
                let b = match n_series[j] {
                    Some(v) => v,
                    None => {
                        bad = true;
                        break;
                    }
                };
                if b < a - EPS || (b - a).abs() <= EPS {
                    count += 1;
                }
            }
            if bad {
                out.push(None);
            } else {
                out.push(Some(count as f64));
            }
        }
        Ok(Value::NumSeries(out))
    }

    fn impl_get(&mut self, args: &[Expr]) -> Result<Value, EvalErr> {
        if args.len() != 3 {
            return Err(EvalErr {
                msg: "GET需要三个参数".to_string(),
            });
        }

        let cond = self.eval_expr(&args[0])?;
        let v = self.eval_expr(&args[1])?;
        let len = Value::len_of(&cond).max(Value::len_of(&v));
        let cond_series = Value::as_truth_series(&cond, len)?;
        let v_series = Value::as_num_series(&v, len)?;
        let ori_n = Value::as_num(&self.eval_expr(&args[2])?)?;
        let std_n = { if ori_n as i64 <= 0 { 1 } else { ori_n as usize } };
        let mut out = Vec::with_capacity(len);
        let mut last_non_false: Option<usize> = None;

        for i in 0..len {
            let start = i.saturating_sub(std_n);
            let value = match last_non_false {
                Some(j) if j >= start && cond_series[j] == Truth::True => v_series[j],
                _ => None,
            };
            out.push(value);
            if cond_series[i] != Truth::False {
                last_non_false = Some(i);
            }
        }

        Ok(Value::NumSeries(out))
    }

    fn impl_getd(&mut self, args: &[Expr]) -> Result<Value, EvalErr> {
        if args.len() != 4 {
            return Err(EvalErr {
                msg: "GETD需要四个参数".to_string(),
            });
        }

        let cond = self.eval_expr(&args[0])?;
        let v = self.eval_expr(&args[1])?;
        let period = self.eval_expr(&args[2])?;
        let len = Value::len_of(&cond)
            .max(Value::len_of(&v))
            .max(Value::len_of(&period));
        let cond_series = Value::as_truth_series(&cond, len)?;
        let v_series = Value::as_num_series(&v, len)?;
        let max_period = self.dynamic_limit(&args[3], "GETD")?;
        let period_series = self.dynamic_period_series(period, len, max_period, 1)?;
        let mut out = Vec::with_capacity(len);
        let mut last_non_false: Option<usize> = None;

        for i in 0..len {
            let value = match period_series[i] {
                Some(period) => {
                    let start = i.saturating_sub(period);
                    match last_non_false {
                        Some(j) if j >= start && cond_series[j] == Truth::True => v_series[j],
                        _ => None,
                    }
                }
                None => None,
            };
            out.push(value);
            if cond_series[i] != Truth::False {
                last_non_false = Some(i);
            }
        }

        Ok(Value::NumSeries(out))
    }
}

macro_rules! define_expression_functions {
    ($($variant:ident => $name:literal),+ $(,)?) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        pub(crate) enum ExpressionFunction {
            $($variant),+
        }

        impl ExpressionFunction {
            const ALL: &'static [Self] = &[$(Self::$variant),+];

            pub(crate) fn parse(name: &str) -> Option<Self> {
                let trimmed = name.trim();
                let bytes = trimmed.as_bytes();
                if bytes.len() > 32 || !bytes.is_ascii() {
                    return None;
                }
                let mut buf = [0u8; 32];
                for (dst, &src) in buf.iter_mut().zip(bytes) {
                    *dst = src.to_ascii_uppercase();
                }
                let upper = std::str::from_utf8(&buf[..bytes.len()]).ok()?;
                match upper {
                    $($name => Some(Self::$variant),)+
                    _ => None,
                }
            }

            pub(crate) const fn name(self) -> &'static str {
                match self {
                    $(Self::$variant => $name),+
                }
            }
        }
    };
}

define_expression_functions! {
    Abs => "ABS",
    CsMean => "CS_MEAN",
    CsSum => "CS_SUM",
    CsCount => "CS_COUNT",
    CsMin => "CS_MIN",
    CsMax => "CS_MAX",
    CsMedian => "CS_MEDIAN",
    CsStd => "CS_STD",
    CsVar => "CS_VAR",
    CsQuantile => "CS_QUANTILE",
    CsRank => "CS_RANK",
    CsGroupRank => "CS_GROUP_RANK",
    CsZscore => "CS_ZSCORE",
    CsCorr => "CS_CORR",
    CsSpearman => "CS_SPEARMAN",
    CsWmean => "CS_WMEAN",
    CsTopshare => "CS_TOPSHARE",
    Ln => "LN",
    Exp => "EXP",
    Sqrt => "SQRT",
    Isvalid => "ISVALID",
    Null => "NULL",
    Max => "MAX",
    Min => "MIN",
    Div => "DIV",
    Hhv => "HHV",
    Hhvd => "HHVD",
    Llv => "LLV",
    Llvd => "LLVD",
    Count => "COUNT",
    Countd => "COUNTD",
    Exist => "EXIST",
    Existd => "EXISTD",
    Ma => "MA",
    Mad => "MAD",
    Ref => "REF",
    Refd => "REFD",
    Last => "LAST",
    Sum => "SUM",
    Sumd => "SUMD",
    Std => "STD",
    MddRet => "MDD_RET",
    Stdd => "STDD",
    If => "IF",
    Cross => "CROSS",
    Ema => "EMA",
    Sma => "SMA",
    Barslast => "BARSLAST",
    Rsv => "RSV",
    Rsvd => "RSVD",
    Grank => "GRANK",
    Grankd => "GRANKD",
    Gtopcount => "GTOPCOUNT",
    Gtopcountd => "GTOPCOUNTD",
    Ltopcount => "LTOPCOUNT",
    Ltopcountd => "LTOPCOUNTD",
    Lrank => "LRANK",
    Lrankd => "LRANKD",
    Get => "GET",
    Getd => "GETD",
    Delta => "DELTA",
    Deriv => "DERIV",
    Deriv2 => "DERIV2",
    Slope => "SLOPE",
    Integral => "INTEGRAL",
    AllSum => "ALL_SUM",
    AllMean => "ALL_MEAN",
    AllStd => "ALL_STD",
    AllMedian => "ALL_MEDIAN",
    AllMin => "ALL_MIN",
    AllMax => "ALL_MAX",
    AllCount => "ALL_COUNT",
    AllKurt => "ALL_KURT",
    AllCorr => "ALL_CORR",
    DayFirst => "DAY_FIRST",
    DayLast => "DAY_LAST",
}

pub fn supported_expression_functions() -> impl ExactSizeIterator<Item = &'static str> {
    ExpressionFunction::ALL
        .iter()
        .copied()
        .map(ExpressionFunction::name)
}

pub fn is_supported_expression_function(name: &str) -> bool {
    ExpressionFunction::parse(name).is_some()
}

impl Runtime {
    fn eval_expr(&mut self, expr: &Expr) -> Result<Value, EvalErr> {
        match expr {
            Expr::Number(n) => Ok(Value::Num(*n)),
            Expr::Ident(name) => self.vars.get(name).cloned().ok_or_else(|| EvalErr {
                msg: format!("变量不存在:{}", name),
            }),
            Expr::Call { name, args } => self.eval_call(name, args),
            Expr::Unary { op, rhs } => self.eval_unary(op, rhs),
            Expr::Binary { op, lhs, rhs } => self.eval_binary(op, lhs, rhs),
        }
    }

    fn eval_assign(&mut self, name: &str, value: &Expr) -> Result<Value, EvalErr> {
        let v = match self.eval_expr(value)? {
            Value::NumSeries(series) => Value::SharedNumSeries(Arc::new(series)),
            value => value,
        };
        if let Some(slot) = self.vars.get_mut(name) {
            *slot = v.clone();
        } else {
            self.vars.insert(name.to_string(), v.clone());
        }
        Ok(v)
    }

    fn eval_call(&mut self, name: &str, args: &[Expr]) -> Result<Value, EvalErr> {
        let Some(function) = ExpressionFunction::parse(name) else {
            return Err(EvalErr {
                msg: format!("未定义函数:{:?}", name.to_ascii_uppercase()),
            });
        };
        match function {
            ExpressionFunction::Ln
            | ExpressionFunction::Exp
            | ExpressionFunction::Sqrt
            | ExpressionFunction::Isvalid
            | ExpressionFunction::Null => {
                if function == ExpressionFunction::Null {
                    if !args.is_empty() {
                        return Err(EvalErr {
                            msg: "NULL不接受参数".into(),
                        });
                    }
                    return Ok(Value::Bool(Truth::Unknown));
                }
                if args.len() != 1 {
                    return Err(EvalErr {
                        msg: format!("{}需要一个参数", function.name()),
                    });
                }
                let value = self.eval_expr(&args[0])?;
                let apply = |v: Option<f64>| -> Option<f64> {
                    if function == ExpressionFunction::Isvalid {
                        return Some(if v.is_some_and(f64::is_finite) {
                            1.
                        } else {
                            0.
                        });
                    }
                    let v = v.filter(|v| v.is_finite())?;
                    let result = match function {
                        ExpressionFunction::Ln => v.ln(),
                        ExpressionFunction::Exp => v.exp(),
                        ExpressionFunction::Sqrt => v.sqrt(),
                        _ => unreachable!(),
                    };
                    result.is_finite().then_some(result)
                };
                if matches!(value, Value::Num(_) | Value::Bool(_)) {
                    let scalar = match value {
                        Value::Num(v) => Some(v),
                        Value::Bool(v) => v.as_num(),
                        _ => unreachable!(),
                    };
                    return Ok(apply(scalar)
                        .map(Value::Num)
                        .unwrap_or(Value::Bool(Truth::Unknown)));
                }
                Ok(Value::NumSeries(
                    Value::as_num_series(&value, Value::len_of(&value))?
                        .iter()
                        .map(|v| apply(*v))
                        .collect(),
                ))
            }
            ExpressionFunction::CsMean
            | ExpressionFunction::CsSum
            | ExpressionFunction::CsCount
            | ExpressionFunction::CsMin
            | ExpressionFunction::CsMax
            | ExpressionFunction::CsMedian
            | ExpressionFunction::CsStd
            | ExpressionFunction::CsVar
            | ExpressionFunction::CsQuantile
            | ExpressionFunction::CsRank
            | ExpressionFunction::CsGroupRank
            | ExpressionFunction::CsZscore
            | ExpressionFunction::CsCorr
            | ExpressionFunction::CsSpearman
            | ExpressionFunction::CsWmean
            | ExpressionFunction::CsTopshare => Err(EvalErr {
                msg: format!(
                    "{}需要全市场上下文，请在指标管理中选择市场或横截面范围后补算",
                    function.name()
                ),
            }),
            ExpressionFunction::Abs => self.impl_abs(args),
            ExpressionFunction::Max => self.impl_max(args),
            ExpressionFunction::Min => self.impl_min(args),
            ExpressionFunction::Div => self.impl_div(args),
            ExpressionFunction::Hhv => self.impl_hhv(args),
            ExpressionFunction::Hhvd => self.impl_hhvd(args),
            ExpressionFunction::Llv => self.impl_llv(args),
            ExpressionFunction::Llvd => self.impl_llvd(args),
            ExpressionFunction::Count => self.impl_count(args),
            ExpressionFunction::Countd => self.impl_countd(args),
            ExpressionFunction::Exist => self.impl_exist(args),
            ExpressionFunction::Existd => self.impl_existd(args),
            ExpressionFunction::Ma => self.impl_ma(args),
            ExpressionFunction::Mad => self.impl_window_sumd(args, true),
            ExpressionFunction::Ref => self.impl_ref(args),
            ExpressionFunction::Refd => self.impl_refd(args),
            ExpressionFunction::Last => self.impl_last(args),
            ExpressionFunction::Sum => self.impl_sum(args),
            ExpressionFunction::Sumd => self.impl_window_sumd(args, false),
            ExpressionFunction::Std => self.impl_std(args),
            ExpressionFunction::Delta => self.impl_delta(args, false),
            ExpressionFunction::Deriv => self.impl_delta(args, true),
            ExpressionFunction::Deriv2 => self.impl_deriv2(args),
            ExpressionFunction::Slope => self.impl_slope(args),
            ExpressionFunction::Integral => self.impl_integral(args),
            ExpressionFunction::AllSum
            | ExpressionFunction::AllMean
            | ExpressionFunction::AllStd
            | ExpressionFunction::AllMedian
            | ExpressionFunction::AllMin
            | ExpressionFunction::AllMax
            | ExpressionFunction::AllKurt => self.impl_all_agg(function, args),
            ExpressionFunction::AllCount => self.impl_all_count(args),
            ExpressionFunction::AllCorr => self.impl_all_corr(args),
            ExpressionFunction::DayFirst | ExpressionFunction::DayLast => {
                self.impl_day_pick(function, args)
            }
            ExpressionFunction::MddRet => {
                if args.len() != 2 {
                    return Err(EvalErr {
                        msg: "MDD_RET需要两个参数：日收益百分比、窗口长度".into(),
                    });
                }
                let values = self.eval_expr(&args[0])?;
                let period = Value::as_num(&self.eval_expr(&args[1])?)?;
                if !period.is_finite()
                    || period < 1.
                    || period.fract() != 0.
                    || period > usize::MAX as f64
                {
                    return Err(EvalErr {
                        msg: "MDD_RET窗口长度应为正整数常量".into(),
                    });
                }
                let period = period as usize;
                let values = Value::as_num_series(&values, Value::len_of(&values))?;
                let mut out = vec![None; values.len()];
                for end in period.saturating_sub(1)..values.len() {
                    let mut nav = 1_f64;
                    let mut peak = 1_f64;
                    let mut drawdown = 0_f64;
                    let mut valid = true;
                    for value in &values[end + 1 - period..=end] {
                        let Some(ret) = value.filter(|ret| ret.is_finite() && *ret >= -100.) else {
                            valid = false;
                            break;
                        };
                        nav *= 1. + ret / 100.;
                        if !nav.is_finite() {
                            valid = false;
                            break;
                        }
                        peak = peak.max(nav);
                        drawdown = drawdown.max((peak - nav) / peak);
                    }
                    out[end] = valid.then_some(drawdown * 100.);
                }
                Ok(Value::NumSeries(out))
            }
            ExpressionFunction::Stdd => self.impl_stdd(args),
            ExpressionFunction::If => self.impl_if(args),
            ExpressionFunction::Cross => self.impl_cross(args),
            ExpressionFunction::Ema => self.impl_ema(args),
            ExpressionFunction::Sma => self.impl_sma(args),
            ExpressionFunction::Barslast => self.impl_barslast(args),
            ExpressionFunction::Rsv => self.impl_rsv(args),
            ExpressionFunction::Rsvd => self.impl_rsvd(args),
            ExpressionFunction::Grank => self.impl_grank(args),
            ExpressionFunction::Grankd => self.impl_rankd(args, "GRANKD", true),
            ExpressionFunction::Gtopcount => self.impl_gtopcount(args),
            ExpressionFunction::Gtopcountd => self.impl_gtopcountd(args),
            ExpressionFunction::Ltopcount => self.impl_ltopcount(args),
            ExpressionFunction::Ltopcountd => self.impl_ltopcountd(args),
            ExpressionFunction::Lrank => self.impl_lrank(args),
            ExpressionFunction::Lrankd => self.impl_rankd(args, "LRANKD", false),
            ExpressionFunction::Get => self.impl_get(args),
            ExpressionFunction::Getd => self.impl_getd(args),
        }
    }

    fn eval_unary(&mut self, op: &UnaryOp, rhs: &Expr) -> Result<Value, EvalErr> {
        let value = self.eval_expr(rhs)?;
        if let Value::Num(number) = value {
            return Ok(match op {
                UnaryOp::Neg => Value::Num(-number),
                UnaryOp::Not => Value::Bool(!Truth::from_num(Some(number))),
            });
        }
        if let Value::Bool(truth) = value {
            return Ok(match op {
                UnaryOp::Neg => truth
                    .as_num()
                    .map(|n| Value::Num(-n))
                    .unwrap_or(Value::Bool(Truth::Unknown)),
                UnaryOp::Not => Value::Bool(!truth),
            });
        }
        if let Value::BoolSeries(series) = value {
            return Ok(match op {
                UnaryOp::Neg => Value::NumSeries(
                    series
                        .into_iter()
                        .map(|truth| truth.as_num().map(|n| -n))
                        .collect(),
                ),
                UnaryOp::Not => Value::BoolSeries(series.into_iter().map(|truth| !truth).collect()),
            });
        }
        let series = Value::as_num_series(&value, Value::len_of(&value))?;
        Ok(match op {
            UnaryOp::Neg => {
                Value::NumSeries(series.iter().map(|value| value.map(|n| -n)).collect())
            }
            UnaryOp::Not => Value::BoolSeries(
                series
                    .iter()
                    .map(|value| !Truth::from_num(*value))
                    .collect(),
            ),
        })
    }

    fn eval_binary(&mut self, op: &BinaryOp, lhs: &Expr, rhs: &Expr) -> Result<Value, EvalErr> {
        let lhs = self.eval_expr(lhs)?;
        let rhs = self.eval_expr(rhs)?;
        if matches!(lhs, Value::Num(_) | Value::Bool(_))
            && matches!(rhs, Value::Num(_) | Value::Bool(_))
        {
            let left = match lhs {
                Value::Num(n) => DayValue::Num(Some(n)),
                Value::Bool(b) => DayValue::Bool(b),
                _ => unreachable!(),
            };
            let right = match rhs {
                Value::Num(n) => DayValue::Num(Some(n)),
                Value::Bool(b) => DayValue::Bool(b),
                _ => unreachable!(),
            };
            return Ok(match eval_day_binary(op, left, right) {
                DayValue::Num(Some(n)) => Value::Num(n),
                DayValue::Bool(b) => Value::Bool(b),
                _ => Value::Bool(Truth::Unknown),
            });
        }
        let len = Value::len_of(&lhs).max(Value::len_of(&rhs));
        if matches!(op, BinaryOp::And | BinaryOp::Or) {
            let left = TruthOperand::from_value(&lhs, len)?;
            let right = TruthOperand::from_value(&rhs, len)?;
            let is_and = matches!(op, BinaryOp::And);
            return Ok(Value::BoolSeries(
                (0..len)
                    .map(|i| {
                        let (l, r) = (left.get(i), right.get(i));
                        if is_and { l.and(r) } else { l.or(r) }
                    })
                    .collect(),
            ));
        }
        let left = NumOperand::from_value(&lhs, len)?;
        let right = NumOperand::from_value(&rhs, len)?;
        // Dispatch once for the whole series rather than once per element.
        macro_rules! numeric_series {
            ($calculate:expr) => {
                Value::NumSeries(
                    (0..len)
                        .map(|i| {
                            left.get(i)
                                .filter(|v| v.is_finite())
                                .zip(right.get(i).filter(|v| v.is_finite()))
                                .map(|(a, b)| ($calculate)(a, b))
                                .filter(|v| v.is_finite())
                        })
                        .collect(),
                )
            };
        }
        macro_rules! comparison_series {
            ($compare:expr) => {
                Value::BoolSeries(
                    (0..len)
                        .map(|i| {
                            left.get(i)
                                .filter(|v| v.is_finite())
                                .zip(right.get(i).filter(|v| v.is_finite()))
                                .map(|(a, b)| Truth::from(($compare)(a, b)))
                                .unwrap_or(Truth::Unknown)
                        })
                        .collect(),
                )
            };
        }
        Ok(match op {
            BinaryOp::Add => numeric_series!(|a, b| a + b),
            BinaryOp::Sub => numeric_series!(|a, b| a - b),
            BinaryOp::Mul => numeric_series!(|a, b| a * b),
            BinaryOp::Div => numeric_series!(|a, b: f64| if b.abs() < EPS { 0.0 } else { a / b }),
            BinaryOp::Ge => {
                comparison_series!(|a: f64, b: f64| a > b + EPS || (a - b).abs() <= EPS)
            }
            BinaryOp::Gt => comparison_series!(|a, b| a > b + EPS),
            BinaryOp::Le => {
                comparison_series!(|a: f64, b: f64| a < b - EPS || (a - b).abs() <= EPS)
            }
            BinaryOp::Lt => comparison_series!(|a, b| a < b - EPS),
            BinaryOp::Eq => comparison_series!(|a: f64, b: f64| (a - b).abs() <= EPS),
            BinaryOp::Ne => comparison_series!(|a: f64, b: f64| (a - b).abs() > EPS),
            BinaryOp::And | BinaryOp::Or => unreachable!(),
        })
    }

    fn eval_stmt(&mut self, stmt: &Stmt) -> Result<Value, EvalErr> {
        match stmt {
            Stmt::Expr(e) => self.eval_expr(e),
            Stmt::Assign { name, value } => self.eval_assign(name, value),
        }
    }

    fn day_value(&self, name: &str, day_index: usize) -> Result<DayValue, EvalErr> {
        let value = self.vars.get(name).ok_or_else(|| EvalErr {
            msg: format!("变量不存在:{name}"),
        })?;
        match value {
            Value::Num(value) => Ok(DayValue::Num(Some(*value))),
            Value::Bool(value) => Ok(DayValue::Bool(*value)),
            Value::NumSeries(series) => Ok(DayValue::Num(series.get(day_index).copied().flatten())),
            Value::NumWindow { values, range } => Ok(DayValue::Num(
                values[range.clone()].get(day_index).copied().flatten(),
            )),
            Value::LatestNum { len, value } => Ok(DayValue::Num(if day_index + 1 == *len {
                *value
            } else {
                None
            })),
            Value::SeriesWithTail {
                head,
                head_len,
                tail,
            } => Ok(DayValue::Num(if day_index == *head_len {
                *tail
            } else if day_index < *head_len {
                head.get(day_index).copied().flatten()
            } else {
                None
            })),
            Value::SharedNumSeries(series) => {
                Ok(DayValue::Num(series.get(day_index).copied().flatten()))
            }
            Value::BoolSeries(series) => Ok(DayValue::Bool(
                series.get(day_index).copied().unwrap_or(Truth::Unknown),
            )),
        }
    }

    fn num_view(&self, name: &str) -> Option<NumSeriesView<'_>> {
        match self.vars.get(name)? {
            Value::NumSeries(series) => Some(NumSeriesView::Slice(series.as_slice())),
            Value::SharedNumSeries(series) => Some(NumSeriesView::Slice(series.as_slice())),
            Value::NumWindow { values, range } => {
                Some(NumSeriesView::Slice(&values[range.clone()]))
            }
            Value::LatestNum { len, value } => Some(NumSeriesView::Latest {
                len: *len,
                value: *value,
            }),
            Value::SeriesWithTail {
                head,
                head_len,
                tail,
            } => Some(NumSeriesView::WithTail {
                head: &head[..*head_len],
                tail: *tail,
            }),
            _ => None,
        }
    }

    fn eval_window_num_at(
        &self,
        expr: &Expr,
        d: usize,
        empty_locals: &HashMap<String, DayValue>,
    ) -> Result<Option<Option<f64>>, EvalErr> {
        let Some(val) = self.eval_expr_bool_at(expr, empty_locals, d)? else {
            return Ok(None);
        };
        Ok(Some(day_value_as_num(val)))
    }

    fn eval_expr_bool_at(
        &self,
        expr: &Expr,
        locals: &HashMap<String, DayValue>,
        day_index: usize,
    ) -> Result<Option<DayValue>, EvalErr> {
        match expr {
            Expr::Number(value) => Ok(Some(DayValue::Num(Some(*value)))),
            Expr::Ident(name) => {
                if let Some(value) = locals
                    .get(name)
                    .copied()
                    .filter(|value| !matches!(value, DayValue::Unset))
                {
                    Ok(Some(value))
                } else {
                    self.day_value(name, day_index).map(Some)
                }
            }
            Expr::Call { name, args } => {
                let function = ExpressionFunction::parse(name);
                match function {
                    Some(ExpressionFunction::Abs) => {
                        if args.len() != 1 {
                            return Err(EvalErr {
                                msg: format!("{name}需要1个参数"),
                            });
                        }
                        let Some(lhs) = self.eval_expr_bool_at(&args[0], locals, day_index)? else {
                            return Ok(None);
                        };
                        Ok(Some(DayValue::Num(day_value_as_num(lhs).map(f64::abs))))
                    }
                    Some(ExpressionFunction::Min | ExpressionFunction::Max) => {
                        if args.len() != 2 {
                            return Err(EvalErr {
                                msg: format!("{name}需要2个参数"),
                            });
                        }
                        let Some(lhs) = self.eval_expr_bool_at(&args[0], locals, day_index)? else {
                            return Ok(None);
                        };
                        let Some(rhs) = self.eval_expr_bool_at(&args[1], locals, day_index)? else {
                            return Ok(None);
                        };
                        let value =
                            day_value_as_num(lhs)
                                .zip(day_value_as_num(rhs))
                                .map(|(x, y)| {
                                    if function == Some(ExpressionFunction::Min) {
                                        x.min(y)
                                    } else {
                                        x.max(y)
                                    }
                                });
                        Ok(Some(DayValue::Num(value)))
                    }
                    Some(ExpressionFunction::Div) => {
                        if args.len() != 2 {
                            return Err(EvalErr {
                                msg: "DIV需要两个参数".to_string(),
                            });
                        }
                        let Some(lhs) = self.eval_expr_bool_at(&args[0], locals, day_index)? else {
                            return Ok(None);
                        };
                        let Some(rhs) = self.eval_expr_bool_at(&args[1], locals, day_index)? else {
                            return Ok(None);
                        };
                        let value = day_value_as_num(lhs)
                            .zip(day_value_as_num(rhs))
                            .map(|(l, r)| if r.abs() < EPS { 0.0 } else { l / r });
                        Ok(Some(DayValue::Num(value)))
                    }
                    Some(ExpressionFunction::If) => {
                        if args.len() != 3 {
                            return Err(EvalErr {
                                msg: "IF需要三个参数".to_string(),
                            });
                        }
                        let Some(cond) = self.eval_expr_bool_at(&args[0], locals, day_index)?
                        else {
                            return Ok(None);
                        };
                        match day_value_as_truth(cond) {
                            Truth::True => {
                                let Some(v) =
                                    self.eval_expr_bool_at(&args[1], locals, day_index)?
                                else {
                                    return Ok(None);
                                };
                                Ok(Some(DayValue::Num(day_value_as_num(v))))
                            }
                            Truth::False => {
                                let Some(v) =
                                    self.eval_expr_bool_at(&args[2], locals, day_index)?
                                else {
                                    return Ok(None);
                                };
                                Ok(Some(DayValue::Num(day_value_as_num(v))))
                            }
                            Truth::Unknown => Ok(Some(DayValue::Num(None))),
                        }
                    }
                    Some(ExpressionFunction::Ref) => {
                        if args.len() != 2 {
                            return Err(EvalErr {
                                msg: "REF需要两个参数".to_string(),
                            });
                        }
                        let Expr::Number(ori_n) = args[1] else {
                            return Ok(None);
                        };
                        if !ori_n.is_finite() {
                            return Ok(None);
                        }
                        let std_n = if ori_n as i64 <= 0 { 0 } else { ori_n as usize };
                        if let Expr::Ident(key) = &args[0]
                            && !locals.contains_key(key)
                        {
                            if let Some(view) = self.num_view(key) {
                                let val =
                                    day_index.checked_sub(std_n).and_then(|idx| view.get(idx));
                                return Ok(Some(DayValue::Num(val)));
                            }
                            if matches!(self.vars.get(key), Some(Value::BoolSeries(_))) {
                                let val = day_index
                                    .checked_sub(std_n)
                                    .map(|idx| self.day_value(key, idx))
                                    .transpose()?
                                    .and_then(day_value_as_num);
                                return Ok(Some(DayValue::Num(val)));
                            }
                            return Ok(None);
                        }
                        if expr_uses_any_local(&args[0], locals) {
                            return Ok(None);
                        }
                        let Some(target_idx) = day_index.checked_sub(std_n) else {
                            return Ok(Some(DayValue::Num(None)));
                        };
                        let empty = HashMap::new();
                        let Some(v) = self.eval_expr_bool_at(&args[0], &empty, target_idx)? else {
                            return Ok(None);
                        };
                        Ok(Some(DayValue::Num(day_value_as_num(v))))
                    }
                    Some(ExpressionFunction::Ma | ExpressionFunction::Sum) => {
                        let is_ma = function == Some(ExpressionFunction::Ma);
                        if args.len() != 2 {
                            return Err(EvalErr {
                                msg: format!("{name}需要两个参数"),
                            });
                        }
                        let Expr::Number(ori_n) = args[1] else {
                            return Ok(None);
                        };
                        if !ori_n.is_finite() {
                            return Ok(None);
                        }
                        let period = if ori_n as i64 <= 0 { 1 } else { ori_n as usize };
                        if day_index + 1 < period {
                            return Ok(Some(DayValue::Num(None)));
                        }
                        let start = day_index + 1 - period;
                        if let Expr::Ident(key) = &args[0]
                            && !locals.contains_key(key)
                        {
                            let Some(view) = self.num_view(key) else {
                                return Ok(None);
                            };
                            if day_index >= view.len() {
                                return Ok(Some(DayValue::Num(None)));
                            }
                            let mut sum = 0.0;
                            for d in start..=day_index {
                                match view.get(d) {
                                    Some(x) => sum += x,
                                    None => return Ok(Some(DayValue::Num(None))),
                                }
                            }
                            let res = if is_ma { sum / period as f64 } else { sum };
                            return Ok(Some(DayValue::Num(Some(res))));
                        }
                        if expr_uses_any_local(&args[0], locals) {
                            return Ok(None);
                        }
                        let empty = HashMap::new();
                        let mut sum = 0.0;
                        for d in start..=day_index {
                            let Some(val) = self.eval_window_num_at(&args[0], d, &empty)? else {
                                return Ok(None);
                            };
                            match val {
                                Some(x) => sum += x,
                                None => return Ok(Some(DayValue::Num(None))),
                            }
                        }
                        let res = if is_ma { sum / period as f64 } else { sum };
                        Ok(Some(DayValue::Num(Some(res))))
                    }
                    Some(ExpressionFunction::Hhv | ExpressionFunction::Llv) => {
                        let highest = function == Some(ExpressionFunction::Hhv);
                        if args.len() != 2 {
                            return Err(EvalErr {
                                msg: format!("{name}需要两个参数"),
                            });
                        }
                        let Expr::Number(ori_n) = args[1] else {
                            return Ok(None);
                        };
                        if !ori_n.is_finite() {
                            return Ok(None);
                        }
                        let period = if ori_n as i64 <= 0 { 1 } else { ori_n as usize };
                        if day_index + 1 < period {
                            return Ok(Some(DayValue::Num(None)));
                        }
                        let start = day_index + 1 - period;
                        if let Expr::Ident(key) = &args[0]
                            && !locals.contains_key(key)
                        {
                            let Some(view) = self.num_view(key) else {
                                return Ok(None);
                            };
                            if day_index >= view.len() {
                                return Ok(Some(DayValue::Num(None)));
                            }
                            let Some(mut extreme) = view.get(start) else {
                                return Ok(Some(DayValue::Num(None)));
                            };
                            for d in start + 1..=day_index {
                                match view.get(d) {
                                    Some(x) => {
                                        if (highest && x > extreme) || (!highest && x < extreme) {
                                            extreme = x;
                                        }
                                    }
                                    None => return Ok(Some(DayValue::Num(None))),
                                }
                            }
                            return Ok(Some(DayValue::Num(Some(extreme))));
                        }
                        if expr_uses_any_local(&args[0], locals) {
                            return Ok(None);
                        }
                        let empty = HashMap::new();
                        let Some(first) = self.eval_window_num_at(&args[0], start, &empty)? else {
                            return Ok(None);
                        };
                        let Some(mut extreme) = first else {
                            return Ok(Some(DayValue::Num(None)));
                        };
                        for d in start + 1..=day_index {
                            let Some(val) = self.eval_window_num_at(&args[0], d, &empty)? else {
                                return Ok(None);
                            };
                            match val {
                                Some(x) => {
                                    if (highest && x > extreme) || (!highest && x < extreme) {
                                        extreme = x;
                                    }
                                }
                                None => return Ok(Some(DayValue::Num(None))),
                            }
                        }
                        Ok(Some(DayValue::Num(Some(extreme))))
                    }
                    Some(ExpressionFunction::Std) => {
                        if args.len() != 2 {
                            return Err(EvalErr {
                                msg: "STD需要两个参数".to_string(),
                            });
                        }
                        let Expr::Number(ori_n) = args[1] else {
                            return Ok(None);
                        };
                        if !ori_n.is_finite() {
                            return Ok(None);
                        }
                        let period = if ori_n as i64 <= 0 { 1 } else { ori_n as usize };
                        if day_index + 1 < period {
                            return Ok(Some(DayValue::Num(None)));
                        }
                        let start = day_index + 1 - period;
                        if let Expr::Ident(key) = &args[0]
                            && !locals.contains_key(key)
                        {
                            let Some(view) = self.num_view(key) else {
                                return Ok(None);
                            };
                            if day_index >= view.len() {
                                return Ok(Some(DayValue::Num(None)));
                            }
                            let mut sum = 0.0;
                            for d in start..=day_index {
                                match view.get(d) {
                                    Some(x) => sum += x,
                                    None => return Ok(Some(DayValue::Num(None))),
                                }
                            }
                            let mean = sum / period as f64;
                            let mut sum_sq = 0.0;
                            for d in start..=day_index {
                                if let Some(x) = view.get(d) {
                                    sum_sq += (x - mean).powi(2);
                                }
                            }
                            return Ok(Some(DayValue::Num(Some((sum_sq / period as f64).sqrt()))));
                        }
                        if expr_uses_any_local(&args[0], locals) {
                            return Ok(None);
                        }
                        let empty = HashMap::new();
                        let mut vals = Vec::with_capacity(period);
                        let mut sum = 0.0;
                        for d in start..=day_index {
                            let Some(val) = self.eval_window_num_at(&args[0], d, &empty)? else {
                                return Ok(None);
                            };
                            match val {
                                Some(x) => {
                                    sum += x;
                                    vals.push(x);
                                }
                                None => return Ok(Some(DayValue::Num(None))),
                            }
                        }
                        let mean = sum / period as f64;
                        let sum_sq: f64 = vals.iter().map(|x| (x - mean).powi(2)).sum();
                        Ok(Some(DayValue::Num(Some((sum_sq / period as f64).sqrt()))))
                    }
                    Some(ExpressionFunction::Count | ExpressionFunction::Exist) => {
                        let exists = function == Some(ExpressionFunction::Exist);
                        if args.len() != 2 {
                            return Err(EvalErr {
                                msg: format!("{name}参数数量错误"),
                            });
                        }
                        let Expr::Number(ori_n) = args[1] else {
                            return Ok(None);
                        };
                        if !ori_n.is_finite() {
                            return Ok(None);
                        }
                        let period = if ori_n as i64 <= 0 { 1 } else { ori_n as usize };
                        if expr_uses_any_local(&args[0], locals) {
                            return Ok(None);
                        }
                        let empty = HashMap::new();
                        let start = (day_index + 1).saturating_sub(period);
                        let mut missing = day_index + 1 < period;
                        if exists {
                            for d in (start..=day_index).rev() {
                                let Some(val) = self.eval_expr_bool_at(&args[0], &empty, d)? else {
                                    return Ok(None);
                                };
                                let truth = day_value_as_truth(val);
                                if truth.is_true() {
                                    return Ok(Some(DayValue::Bool(Truth::True)));
                                }
                                if !truth.is_known() {
                                    missing = true;
                                }
                            }
                            Ok(Some(DayValue::Bool(if missing {
                                Truth::Unknown
                            } else {
                                Truth::False
                            })))
                        } else {
                            if missing {
                                return Ok(Some(DayValue::Num(None)));
                            }
                            let mut hits = 0usize;
                            for d in start..=day_index {
                                let Some(val) = self.eval_expr_bool_at(&args[0], &empty, d)? else {
                                    return Ok(None);
                                };
                                let truth = day_value_as_truth(val);
                                if !truth.is_known() {
                                    return Ok(Some(DayValue::Num(None)));
                                }
                                hits += usize::from(truth.is_true());
                            }
                            Ok(Some(DayValue::Num(Some(hits as f64))))
                        }
                    }
                    Some(ExpressionFunction::Cross) => {
                        if args.len() != 2 {
                            return Err(EvalErr {
                                msg: "CROSS需要两个参数".to_string(),
                            });
                        }
                        if day_index == 0 {
                            return Ok(Some(DayValue::Bool(Truth::Unknown)));
                        }
                        if expr_uses_any_local(&args[0], locals)
                            || expr_uses_any_local(&args[1], locals)
                        {
                            return Ok(None);
                        }
                        let empty = HashMap::new();
                        let Some(a) = self.eval_window_num_at(&args[0], day_index, &empty)? else {
                            return Ok(None);
                        };
                        let Some(b) = self.eval_window_num_at(&args[1], day_index, &empty)? else {
                            return Ok(None);
                        };
                        let Some(pa) = self.eval_window_num_at(&args[0], day_index - 1, &empty)?
                        else {
                            return Ok(None);
                        };
                        let Some(pb) = self.eval_window_num_at(&args[1], day_index - 1, &empty)?
                        else {
                            return Ok(None);
                        };
                        let hit = match (a, b, pa, pb) {
                            (Some(a), Some(b), Some(pa), Some(pb))
                                if [a, b, pa, pb].iter().all(|n| n.is_finite()) =>
                            {
                                (a > b + EPS && (pa < pb - EPS || (pa - pb).abs() <= EPS)).into()
                            }
                            _ => Truth::Unknown,
                        };
                        Ok(Some(DayValue::Bool(hit)))
                    }
                    _ => Ok(None),
                }
            }
            Expr::Unary { op, rhs } => {
                let Some(rhs) = self.eval_expr_bool_at(rhs, locals, day_index)? else {
                    return Ok(None);
                };
                Ok(Some(match op {
                    UnaryOp::Neg => DayValue::Num(day_value_as_num(rhs).map(|value| -value)),
                    UnaryOp::Not => DayValue::Bool(!day_value_as_truth(rhs)),
                }))
            }
            Expr::Binary { op, lhs, rhs } => match op {
                BinaryOp::And => {
                    let lhs_val = self.eval_expr_bool_at(lhs, locals, day_index)?;
                    if let Some(l) = lhs_val
                        && day_value_as_truth(l) == Truth::False
                    {
                        return Ok(Some(DayValue::Bool(Truth::False)));
                    }
                    let rhs_val = self.eval_expr_bool_at(rhs, locals, day_index)?;
                    if let Some(r) = rhs_val
                        && day_value_as_truth(r) == Truth::False
                    {
                        return Ok(Some(DayValue::Bool(Truth::False)));
                    }
                    match (lhs_val, rhs_val) {
                        (Some(l), Some(r)) => Ok(Some(eval_day_binary(op, l, r))),
                        _ => Ok(None),
                    }
                }
                BinaryOp::Or => {
                    let lhs_val = self.eval_expr_bool_at(lhs, locals, day_index)?;
                    if let Some(l) = lhs_val
                        && day_value_as_truth(l) == Truth::True
                    {
                        return Ok(Some(DayValue::Bool(Truth::True)));
                    }
                    let rhs_val = self.eval_expr_bool_at(rhs, locals, day_index)?;
                    if let Some(r) = rhs_val
                        && day_value_as_truth(r) == Truth::True
                    {
                        return Ok(Some(DayValue::Bool(Truth::True)));
                    }
                    match (lhs_val, rhs_val) {
                        (Some(l), Some(r)) => Ok(Some(eval_day_binary(op, l, r))),
                        _ => Ok(None),
                    }
                }
                _ => {
                    let Some(lhs) = self.eval_expr_bool_at(lhs, locals, day_index)? else {
                        return Ok(None);
                    };
                    let Some(rhs) = self.eval_expr_bool_at(rhs, locals, day_index)? else {
                        return Ok(None);
                    };
                    let value = eval_day_binary(op, lhs, rhs);
                    Ok(Some(value))
                }
            },
        }
    }

    pub(crate) fn eval_program_scalar_at(
        &self,
        stmts: &Stmts,
        day_index: usize,
        locals: &mut HashMap<String, DayValue>,
    ) -> Result<Option<DayValue>, EvalErr> {
        let mut last = DayValue::Num(Some(0.0));
        for stmt in &stmts.item {
            let (name, expr) = match stmt {
                Stmt::Assign { name, value } => (Some(name), value),
                Stmt::Expr(expr) => (None, expr),
            };
            let Some(value) = self.eval_expr_bool_at(expr, locals, day_index)? else {
                return Ok(None);
            };
            if let Some(name) = name {
                if let Some(slot) = locals.get_mut(name) {
                    *slot = value;
                } else {
                    locals.insert(name.clone(), value);
                }
            }
            last = value;
        }
        Ok(Some(last))
    }

    pub fn eval_program_bool_at(
        &self,
        stmts: &Stmts,
        day_index: usize,
    ) -> Result<Option<bool>, EvalErr> {
        self.eval_program_scalar_at(stmts, day_index, &mut HashMap::new())
            .map(|value| value.map(|value| day_value_as_truth(value).is_true()))
    }

    pub fn eval_program_value_at(
        &self,
        stmts: &Stmts,
        day_index: usize,
    ) -> Result<Option<Value>, EvalErr> {
        self.eval_program_scalar_at(stmts, day_index, &mut HashMap::new())
            .map(|value| {
                value.map(|v| match v {
                    DayValue::Num(Some(n)) => Value::Num(n),
                    DayValue::Num(None) | DayValue::Unset => Value::Bool(Truth::Unknown),
                    DayValue::Bool(t) => Value::Bool(t),
                })
            })
    }

    pub fn eval_program(&mut self, stmts: &Stmts) -> Result<Value, EvalErr> {
        let mut last = Value::Num(0.0);
        for stmt in &stmts.item {
            last = self.eval_stmt(stmt)?;
        }
        Ok(last)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    Num(f64),
    NumSeries(Vec<Option<f64>>),
    SharedNumSeries(Arc<Vec<Option<f64>>>),
    NumWindow {
        values: Arc<Vec<Option<f64>>>,
        range: Range<usize>,
    },
    /// Length-`len` series where indices `0..len-1` are `None` and index `len-1` is `value`.
    LatestNum {
        len: usize,
        value: Option<f64>,
    },
    /// Length-`head_len + 1` series sharing `head[..head_len]` with a single overridden `tail`.
    SeriesWithTail {
        head: Arc<Vec<Option<f64>>>,
        head_len: usize,
        tail: Option<f64>,
    },
    Bool(Truth),
    BoolSeries(Vec<Truth>),
}

enum NumSeriesView<'a> {
    Slice(&'a [Option<f64>]),
    WithTail {
        head: &'a [Option<f64>],
        tail: Option<f64>,
    },
    Latest {
        len: usize,
        value: Option<f64>,
    },
}

impl<'a> NumSeriesView<'a> {
    #[inline(always)]
    fn len(&self) -> usize {
        match self {
            Self::Slice(s) => s.len(),
            Self::WithTail { head, .. } => head.len() + 1,
            Self::Latest { len, .. } => *len,
        }
    }

    #[inline(always)]
    fn get(&self, i: usize) -> Option<f64> {
        match self {
            Self::Slice(s) => s.get(i).copied().flatten(),
            Self::WithTail { head, tail } => {
                if i == head.len() {
                    *tail
                } else {
                    head.get(i).copied().flatten()
                }
            }
            Self::Latest { len, value } => {
                if i + 1 == *len {
                    *value
                } else {
                    None
                }
            }
        }
    }
}

impl Value {
    /// Share immutable expression inputs and assignment results without copying on reads.
    pub fn into_shared(self) -> Self {
        match self {
            Self::NumSeries(series) => Self::SharedNumSeries(Arc::new(series)),
            Self::BoolSeries(series) => {
                Self::SharedNumSeries(Arc::new(series.into_iter().map(Truth::as_num).collect()))
            }
            other => other,
        }
    }

    pub fn len_of(v: &Value) -> usize {
        match v {
            Value::Num(_) => 1,
            Value::Bool(_) => 1,
            Value::NumSeries(n) => n.len(),
            Value::SharedNumSeries(n) => n.len(),
            Value::NumWindow { range, .. } => range.len(),
            Value::LatestNum { len, .. } => *len,
            Value::SeriesWithTail { head_len, .. } => head_len + 1,
            Value::BoolSeries(b) => b.len(),
        }
    }

    pub fn as_num(v: &Value) -> Result<f64, EvalErr> {
        match v {
            Value::Num(n) => Ok(*n),
            Value::Bool(b) => b.as_num().ok_or_else(|| EvalErr {
                msg: "布尔值未知".into(),
            }),
            Value::NumSeries(_)
            | Value::SharedNumSeries(_)
            | Value::NumWindow { .. }
            | Value::LatestNum { .. }
            | Value::SeriesWithTail { .. } => Err(EvalErr {
                msg: "需要标量数字，但拿到数值序列，可用LAST函数转换".to_string(),
            }),
            Value::BoolSeries(_) => Err(EvalErr {
                msg: "需要标量数字，但拿到布尔序列".to_string(),
            }),
        }
    }

    pub fn as_bool(v: &Value) -> Result<bool, EvalErr> {
        match v {
            Value::Num(n) => Ok(Truth::from_num(Some(*n)).is_true()),
            Value::Bool(b) => Ok(b.is_true()),
            Value::NumSeries(_)
            | Value::SharedNumSeries(_)
            | Value::NumWindow { .. }
            | Value::LatestNum { .. }
            | Value::SeriesWithTail { .. } => Err(EvalErr {
                msg: "需要布尔，但拿到数值序列".to_string(),
            }),
            Value::BoolSeries(_) => Err(EvalErr {
                msg: "需要布尔，但拿到布尔序列，可用LAST函数转换".to_string(),
            }),
        }
    }

    pub fn as_num_series(v: &Value, len: usize) -> Result<Cow<'_, [Option<f64>]>, EvalErr> {
        let series = match v {
            Value::Num(n) => return Ok(Cow::Owned(vec![Some(*n); len])),
            Value::Bool(b) => return Ok(Cow::Owned(vec![b.as_num(); len])),
            Value::NumSeries(ns) => ns.as_slice(),
            Value::SharedNumSeries(ns) => ns.as_slice(),
            Value::NumWindow { values, range } => &values[range.clone()],
            Value::LatestNum { len: vlen, value } => {
                if *vlen != len {
                    return Err(EvalErr {
                        msg: "数值序列长度不对".to_string(),
                    });
                }
                let mut out = vec![None; len];
                if let Some(last) = out.last_mut() {
                    *last = *value;
                }
                return Ok(Cow::Owned(out));
            }
            Value::SeriesWithTail {
                head,
                head_len,
                tail,
            } => {
                if head_len + 1 != len {
                    return Err(EvalErr {
                        msg: "数值序列长度不对".to_string(),
                    });
                }
                let mut out = Vec::with_capacity(len);
                out.extend_from_slice(&head[..*head_len]);
                out.push(*tail);
                return Ok(Cow::Owned(out));
            }
            Value::BoolSeries(bs) => {
                if bs.len() != len {
                    return Err(EvalErr {
                        msg: "布尔序列长度不对".to_string(),
                    });
                }
                return Ok(Cow::Owned(bs.iter().copied().map(Truth::as_num).collect()));
            }
        };
        if series.len() != len {
            return Err(EvalErr {
                msg: "数值序列长度不对".to_string(),
            });
        }
        Ok(Cow::Borrowed(series))
    }

    pub fn into_num_series(self, len: usize) -> Result<Vec<Option<f64>>, EvalErr> {
        match self {
            Value::Num(n) => Ok(vec![Some(n); len]),
            Value::Bool(b) => Ok(vec![b.as_num(); len]),
            Value::NumSeries(ns) => {
                if ns.len() == len {
                    Ok(ns)
                } else {
                    Err(EvalErr {
                        msg: "数值序列长度不对".to_string(),
                    })
                }
            }
            Value::SharedNumSeries(ns) => {
                if ns.len() == len {
                    Ok(Arc::try_unwrap(ns).unwrap_or_else(|ns| ns.as_ref().clone()))
                } else {
                    Err(EvalErr {
                        msg: "数值序列长度不对".to_string(),
                    })
                }
            }
            Value::NumWindow { values, range } => {
                if range.len() == len {
                    Ok(values[range].to_vec())
                } else {
                    Err(EvalErr {
                        msg: "数值序列长度不对".to_string(),
                    })
                }
            }
            Value::LatestNum { len: vlen, value } => {
                if vlen == len {
                    let mut out = vec![None; len];
                    if let Some(last) = out.last_mut() {
                        *last = value;
                    }
                    Ok(out)
                } else {
                    Err(EvalErr {
                        msg: "数值序列长度不对".to_string(),
                    })
                }
            }
            Value::SeriesWithTail {
                head,
                head_len,
                tail,
            } => {
                if head_len + 1 == len {
                    let mut out = Vec::with_capacity(len);
                    out.extend_from_slice(&head[..head_len]);
                    out.push(tail);
                    Ok(out)
                } else {
                    Err(EvalErr {
                        msg: "数值序列长度不对".to_string(),
                    })
                }
            }
            Value::BoolSeries(bs) => {
                if bs.len() == len {
                    Ok(bs.into_iter().map(Truth::as_num).collect())
                } else {
                    Err(EvalErr {
                        msg: "布尔序列长度不对".to_string(),
                    })
                }
            }
        }
    }

    pub fn into_truth_series(self, len: usize) -> Result<Vec<Truth>, EvalErr> {
        if let Self::BoolSeries(series) = self {
            if series.len() != len {
                return Err(EvalErr {
                    msg: "布尔序列长度不对".into(),
                });
            }
            Ok(series)
        } else {
            Self::as_truth_series(&self, len).map(Cow::into_owned)
        }
    }

    pub fn into_bool_series(self, len: usize) -> Result<Vec<bool>, EvalErr> {
        Self::as_truth_series(&self, len)
            .map(|series| series.iter().map(|truth| truth.is_true()).collect())
    }

    /// Only final matching boundaries may collapse Unknown to false.
    pub fn as_bool_series(v: &Value, len: usize) -> Result<Cow<'_, [bool]>, EvalErr> {
        Ok(Cow::Owned(
            Self::as_truth_series(v, len)?
                .iter()
                .map(|truth| truth.is_true())
                .collect(),
        ))
    }

    pub fn as_truth_series(v: &Value, len: usize) -> Result<Cow<'_, [Truth]>, EvalErr> {
        match v {
            Value::Num(n) => Ok(Cow::Owned(vec![Truth::from_num(Some(*n)); len])),
            Value::Bool(b) => Ok(Cow::Owned(vec![*b; len])),
            Value::BoolSeries(series) => {
                if series.len() != len {
                    return Err(EvalErr {
                        msg: "布尔序列长度不对".into(),
                    });
                }
                Ok(Cow::Borrowed(series))
            }
            _ => Ok(Cow::Owned(
                Self::as_num_series(v, len)?
                    .iter()
                    .copied()
                    .map(Truth::from_num)
                    .collect(),
            )),
        }
    }
}

enum NumOperand<'a> {
    Scalar(Option<f64>),
    Series(&'a [Option<f64>]),
    Latest {
        len: usize,
        value: Option<f64>,
    },
    WithTail {
        head: &'a [Option<f64>],
        tail: Option<f64>,
    },
    BoolSeries(&'a [Truth]),
}

impl<'a> NumOperand<'a> {
    fn from_value(v: &'a Value, len: usize) -> Result<Self, EvalErr> {
        match v {
            Value::Num(n) => Ok(Self::Scalar(Some(*n))),
            Value::Bool(b) => Ok(Self::Scalar(b.as_num())),
            Value::NumSeries(ns) => Self::checked_series(ns.as_slice(), len),
            Value::SharedNumSeries(ns) => Self::checked_series(ns.as_slice(), len),
            Value::NumWindow { values, range } => Self::checked_series(&values[range.clone()], len),
            Value::LatestNum { len: vlen, value } => {
                if *vlen != len {
                    return Err(EvalErr {
                        msg: "数值序列长度不对".to_string(),
                    });
                }
                Ok(Self::Latest { len, value: *value })
            }
            Value::SeriesWithTail {
                head,
                head_len,
                tail,
            } => {
                if head_len + 1 != len {
                    return Err(EvalErr {
                        msg: "数值序列长度不对".to_string(),
                    });
                }
                Ok(Self::WithTail {
                    head: &head[..*head_len],
                    tail: *tail,
                })
            }
            Value::BoolSeries(bs) => {
                if bs.len() != len {
                    return Err(EvalErr {
                        msg: "布尔序列长度不对".to_string(),
                    });
                }
                Ok(Self::BoolSeries(bs.as_slice()))
            }
        }
    }

    fn checked_series(series: &'a [Option<f64>], len: usize) -> Result<Self, EvalErr> {
        if series.len() != len {
            return Err(EvalErr {
                msg: "数值序列长度不对".to_string(),
            });
        }
        Ok(Self::Series(series))
    }

    #[inline(always)]
    fn get(&self, i: usize) -> Option<f64> {
        match self {
            Self::Scalar(v) => *v,
            Self::Series(s) => s[i],
            Self::Latest { len, value } => {
                if i + 1 == *len {
                    *value
                } else {
                    None
                }
            }
            Self::WithTail { head, tail } => {
                if i == head.len() {
                    *tail
                } else {
                    head[i]
                }
            }
            Self::BoolSeries(bs) => bs[i].as_num(),
        }
    }
}

enum TruthOperand<'a> {
    Scalar(Truth),
    Series(&'a [Truth]),
    NumSeries(&'a [Option<f64>]),
    Latest {
        len: usize,
        value: Truth,
    },
    WithTail {
        head: &'a [Option<f64>],
        tail: Truth,
    },
}

impl<'a> TruthOperand<'a> {
    fn from_value(v: &'a Value, len: usize) -> Result<Self, EvalErr> {
        match v {
            Value::Num(n) => Ok(Self::Scalar(Truth::from_num(Some(*n)))),
            Value::Bool(b) => Ok(Self::Scalar(*b)),
            Value::BoolSeries(bs) => {
                if bs.len() != len {
                    return Err(EvalErr {
                        msg: "布尔序列长度不对".into(),
                    });
                }
                Ok(Self::Series(bs.as_slice()))
            }
            Value::NumSeries(ns) => Self::checked_num(ns.as_slice(), len),
            Value::SharedNumSeries(ns) => Self::checked_num(ns.as_slice(), len),
            Value::NumWindow { values, range } => Self::checked_num(&values[range.clone()], len),
            Value::LatestNum { len: vlen, value } => {
                if *vlen != len {
                    return Err(EvalErr {
                        msg: "数值序列长度不对".to_string(),
                    });
                }
                Ok(Self::Latest {
                    len,
                    value: Truth::from_num(*value),
                })
            }
            Value::SeriesWithTail {
                head,
                head_len,
                tail,
            } => {
                if head_len + 1 != len {
                    return Err(EvalErr {
                        msg: "数值序列长度不对".to_string(),
                    });
                }
                Ok(Self::WithTail {
                    head: &head[..*head_len],
                    tail: Truth::from_num(*tail),
                })
            }
        }
    }

    fn checked_num(series: &'a [Option<f64>], len: usize) -> Result<Self, EvalErr> {
        if series.len() != len {
            return Err(EvalErr {
                msg: "数值序列长度不对".to_string(),
            });
        }
        Ok(Self::NumSeries(series))
    }

    #[inline(always)]
    fn get(&self, i: usize) -> Truth {
        match self {
            Self::Scalar(t) => *t,
            Self::Series(s) => s[i],
            Self::NumSeries(ns) => Truth::from_num(ns[i]),
            Self::Latest { len, value } => {
                if i + 1 == *len {
                    *value
                } else {
                    Truth::Unknown
                }
            }
            Self::WithTail { head, tail } => {
                if i == head.len() {
                    *tail
                } else {
                    Truth::from_num(head[i])
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::expr::validation::{estimate_expression_warmup, parse_expression_program};

    fn eval_with(expr: &str, vars: &[(&str, Vec<Option<f64>>)]) -> Result<Value, EvalErr> {
        let program = parse_expression_program(expr).expect("parse failed");
        let mut rt = Runtime::default();
        for (name, series) in vars {
            rt.vars
                .insert((*name).to_string(), Value::NumSeries(series.clone()));
        }
        rt.eval_program(&program)
    }

    #[test]
    fn new_market_operators_drawdown_includes_window_start() {
        let program = parse_expression_program("MDD_RET(R,2)").unwrap();
        assert_eq!(estimate_expression_warmup(&program).unwrap(), 1);
        for (input, expected) in [
            (vec![Some(-10.), Some(10.)], Some(10.)),
            (vec![Some(10.), Some(-5.)], Some(5.)),
            (vec![Some(10.), Some(5.)], Some(0.)),
            (vec![Some(-100.), Some(10.)], Some(100.)),
            (vec![Some(10.), None], None),
            (vec![Some(-101.), Some(10.)], None),
        ] {
            let value = eval_with("MDD_RET(R,2)", &[("R", input)])
                .unwrap()
                .into_num_series(2)
                .unwrap();
            assert_eq!(value[0], None);
            match (value[1], expected) {
                (Some(actual), Some(expected)) => assert!((actual - expected).abs() < 1e-10),
                (None, None) => {}
                other => panic!("{other:?}"),
            }
        }
        let result = eval_with(
            "MDD_RET(R,3)",
            &[("R", vec![Some(10.), Some(-5.), Some(1.)])],
        )
        .unwrap()
        .into_num_series(3)
        .unwrap();
        assert!((result[2].unwrap() - 5.).abs() < 1e-10);
        assert!(eval_with("MDD_RET(R,0)", &[("R", vec![Some(10.), Some(-5.)])]).is_err());
    }

    #[test]
    fn fixed_extrema_match_scan_bit_for_bit() {
        let mut values = (0..256)
            .map(|i| match i % 19 {
                0 => None,
                1 => Some(f64::NAN),
                2 => Some(-0.0),
                3 => Some(0.0),
                4 => Some(f64::INFINITY),
                5 => Some(f64::NEG_INFINITY),
                _ => Some(((i * 73) % 101) as f64 - 50.0),
            })
            .collect::<Vec<_>>();
        values.extend((0..80).map(|i| Some(if i % 2 == 0 { -0.0 } else { 0.0 })));
        values.extend((0..80).map(|i| Some(f64::from_bits(0x7ff8_0000_0000_0001 + i))));
        values.extend((0..128).map(|i| Some(((i * 73) % 101) as f64 - 50.0)));
        let mut runtime = Runtime::default();
        runtime
            .vars
            .insert("C".into(), Value::NumSeries(values.clone()));
        for period in [0, 1, 2, 3, 7, 8, 9, 18, 19, 64, 300, 600] {
            for highest in [false, true] {
                let name = if highest { "HHV" } else { "LLV" };
                let program = parse_expression_program(&format!("{name}(C, {period})")).unwrap();
                let actual = runtime.eval_program(&program).unwrap();
                let actual = Value::as_num_series(&actual, values.len()).unwrap();
                for (i, actual) in actual.iter().enumerate() {
                    let period = period.max(1);
                    let expected = if i + 1 < period {
                        None
                    } else {
                        let window = &values[i + 1 - period..=i];
                        if window.iter().any(Option::is_none) {
                            None
                        } else {
                            let mut extreme = window[0].unwrap();
                            for value in window.iter().flatten() {
                                if if highest {
                                    *value > extreme
                                } else {
                                    *value < extreme
                                } {
                                    extreme = *value;
                                }
                            }
                            Some(extreme)
                        }
                    };
                    assert_eq!(
                        actual.map(f64::to_bits),
                        expected.map(f64::to_bits),
                        "{name}, period={period}, day={i}"
                    );
                }
            }
        }
    }

    #[test]
    fn binary_series_matches_scalar_with_missing_nonfinite_and_epsilon_values() {
        let values = vec![
            None,
            Some(f64::NAN),
            Some(f64::INFINITY),
            Some(-0.0),
            Some(0.0),
            Some(EPS / 2.0),
            Some(EPS),
            Some(1.0),
            Some(1.0 + EPS),
            Some(f64::MAX),
        ];
        let mut rt = Runtime::default();
        rt.vars.insert("A".into(), Value::NumSeries(values.clone()));
        for op in [
            BinaryOp::Add,
            BinaryOp::Sub,
            BinaryOp::Mul,
            BinaryOp::Div,
            BinaryOp::Ge,
            BinaryOp::Gt,
            BinaryOp::Le,
            BinaryOp::Lt,
            BinaryOp::Eq,
            BinaryOp::Ne,
        ] {
            for rhs in &values {
                rt.vars
                    .insert("B".into(), Value::NumSeries(vec![*rhs; values.len()]));
                let actual = rt
                    .eval_binary(&op, &Expr::Ident("A".into()), &Expr::Ident("B".into()))
                    .unwrap();
                for (index, lhs) in values.iter().enumerate() {
                    match (
                        eval_day_binary(&op, DayValue::Num(*lhs), DayValue::Num(*rhs)),
                        &actual,
                    ) {
                        (DayValue::Num(expected), Value::NumSeries(series)) => {
                            assert_eq!(
                                series[index].map(f64::to_bits),
                                day_value_as_num(DayValue::Num(expected)).map(f64::to_bits)
                            )
                        }
                        (DayValue::Bool(expected), Value::BoolSeries(series)) => {
                            assert_eq!(series[index], expected)
                        }
                        _ => panic!("binary result type changed"),
                    }
                }
            }
        }
    }

    #[test]
    fn scalar_binary_keeps_scalar() {
        let series: Vec<Option<f64>> = (1..=25).map(|x| Some(x as f64)).collect();
        let out = eval_with("WINDOW := 10 + 10; REF(C, WINDOW);", &[("C", series)]).unwrap();
        let ns = out.into_num_series(25).unwrap();
        assert_eq!(ns[19], None);
        assert_eq!(ns[20], Some(1.0));
        assert_eq!(ns[24], Some(5.0));
    }

    #[test]
    fn eval_program_bool_at_matches_full_series_with_pointwise_functions() {
        let stmts = parse_expression_program(
            "spread := MAX(C - O, MIN(ABS(RATEC), 2)); RATEC > 1 AND spread > 0 AND MAIN_CHIP_RATIO >= 0.5 AND REF(C,1)>0 AND REF(C,0)=C",
        )
        .unwrap();

        let mut rt = Runtime::default();
        rt.vars.insert(
            "C".into(),
            Value::NumSeries(vec![Some(10.0), Some(11.0), Some(12.0), Some(13.0)]),
        );
        rt.vars.insert(
            "O".into(),
            Value::NumSeries(vec![Some(10.1), Some(10.0), Some(11.0), Some(12.0)]),
        );
        rt.vars.insert(
            "RATEC".into(),
            Value::NumSeries(vec![Some(0.5), Some(1.5), None, Some(2.0)]),
        );
        rt.vars.insert(
            "MAIN_CHIP_RATIO".into(),
            Value::NumSeries(vec![Some(0.4), Some(0.6), Some(0.8), Some(0.3)]),
        );

        for day_index in 0..4 {
            let fast = rt
                .eval_program_bool_at(&stmts, day_index)
                .unwrap()
                .expect("call-free expression should use fast path");
            let mut full_rt = rt.clone();
            let full_value = full_rt.eval_program(&stmts).unwrap();
            let full = Value::as_bool_series(&full_value, 4).unwrap()[day_index];
            assert_eq!(fast, full, "day_index={day_index}");
        }
    }

    #[test]
    fn eval_program_bool_at_defers_programs_with_calls() {
        let stmts = parse_expression_program("C > EMA(C, 3)").unwrap();
        let mut rt = Runtime::default();
        rt.vars.insert(
            "C".into(),
            Value::NumSeries(vec![Some(1.0), Some(2.0), Some(3.0), Some(4.0)]),
        );
        assert_eq!(rt.eval_program_bool_at(&stmts, 3).unwrap(), None);
    }

    #[test]
    fn eval_program_bool_at_matches_full_series_for_rolling_and_short_circuit() {
        let mut rt = Runtime::default();
        rt.vars.insert(
            "C".into(),
            Value::NumSeries(vec![
                Some(10.0),
                Some(10.5),
                None,
                Some(11.0),
                Some(11.2),
                Some(12.0),
                Some(11.8),
                Some(12.5),
            ]),
        );
        rt.vars.insert(
            "O".into(),
            Value::NumSeries(vec![
                Some(9.9),
                Some(10.6),
                Some(10.4),
                Some(10.8),
                Some(11.3),
                Some(11.5),
                Some(12.1),
                Some(12.0),
            ]),
        );
        rt.vars.insert(
            "H".into(),
            Value::NumSeries(vec![
                Some(10.2),
                Some(10.8),
                Some(10.7),
                Some(11.2),
                Some(11.5),
                Some(12.2),
                Some(12.3),
                Some(12.7),
            ]),
        );
        rt.vars.insert(
            "L".into(),
            Value::NumSeries(vec![
                Some(9.8),
                Some(10.2),
                Some(10.1),
                Some(10.6),
                Some(10.9),
                Some(11.4),
                Some(11.6),
                Some(11.9),
            ]),
        );
        rt.vars.insert(
            "V".into(),
            Value::NumSeries(vec![
                Some(100.0),
                Some(120.0),
                Some(110.0),
                Some(150.0),
                Some(130.0),
                Some(200.0),
                Some(180.0),
                Some(220.0),
            ]),
        );
        let expressions = [
            "C > MA(C, 3) AND MA(C, 2) > MA(C, 4)",
            "C >= HHV(H, 3) * 0.98 AND LLV(L, 3) > 9.5",
            "SUM(V, 3) > SUM(REF(V, 2), 3)",
            "COUNT(C > O, 3) >= 2 AND EXIST(C > 12.0, 3)",
            "CROSS(C, MA(C, 3))",
            "IF(C > O, DIV(C - O, O), 0) > 0.01",
            "STD(C, 3) / MA(C, 3) < 0.05",
            "C < 0 AND C > EMA(C, 3)",
            "C > EMA(C, 3) AND C < 0",
            "C > 0 OR C > EMA(C, 3)",
        ];
        for expr in expressions {
            let stmts = parse_expression_program(expr).unwrap();
            let mut full_rt = rt.clone();
            let full_val = full_rt.eval_program(&stmts).unwrap();
            let full_bools = Value::as_bool_series(&full_val, 8).unwrap();
            for day_index in 0..8 {
                let fast = rt.eval_program_bool_at(&stmts, day_index).unwrap();
                if day_index != 2 || !expr.contains("EMA") {
                    let b = fast.unwrap_or_else(|| {
                        panic!("expected fast path for `{expr}` day={day_index}")
                    });
                    assert_eq!(b, full_bools[day_index], "expr=`{expr}` day={day_index}");
                } else if let Some(b) = fast {
                    assert_eq!(b, full_bools[day_index], "expr=`{expr}` day={day_index}");
                }
            }
        }
    }

    #[test]
    fn gtopcount_and_ltopcount_anchor_to_current_window() {
        let g = eval_with(
            "GTOPCOUNT(V, C > REF(C, 1), 5, 3);",
            &[
                (
                    "V",
                    vec![Some(1.0), Some(5.0), Some(2.0), Some(4.0), Some(3.0)],
                ),
                (
                    "C",
                    vec![Some(1.0), Some(2.0), Some(1.0), Some(3.0), Some(2.0)],
                ),
            ],
        )
        .unwrap()
        .into_num_series(5)
        .unwrap();
        assert_eq!(g, vec![None, None, None, None, Some(2.0)]);

        let l = eval_with(
            "LTOPCOUNT(V, C > REF(C, 1), 5, 3);",
            &[
                (
                    "V",
                    vec![Some(5.0), Some(1.0), Some(4.0), Some(2.0), Some(3.0)],
                ),
                (
                    "C",
                    vec![Some(1.0), Some(2.0), Some(1.0), Some(3.0), Some(4.0)],
                ),
            ],
        )
        .unwrap()
        .into_num_series(5)
        .unwrap();
        assert_eq!(l, vec![None, None, None, None, Some(3.0)]);
    }

    #[test]
    fn repeated_ref_comparisons_keep_the_same_reference_low_per_bar() {
        let out = eval_with(
            "C >= REF(L, 4) AND REF(C, 1) >= REF(L, 4) AND REF(C, 2) >= REF(L, 4);",
            &[
                (
                    "L",
                    vec![
                        Some(10.0),
                        Some(9.0),
                        Some(8.0),
                        Some(7.0),
                        Some(6.0),
                        Some(5.0),
                        Some(4.0),
                    ],
                ),
                (
                    "C",
                    vec![
                        Some(10.0),
                        Some(9.0),
                        Some(8.0),
                        Some(9.0),
                        Some(8.0),
                        Some(8.0),
                        Some(8.0),
                    ],
                ),
            ],
        )
        .unwrap();
        let bs = Value::as_bool_series(&out, 7).unwrap();
        assert!(!bs[5]);
        assert!(bs[6]);
    }

    #[test]
    fn last_returns_latest_or_offset_scalar_for_num_and_bool_series() {
        let series = vec![Some(1.0), Some(2.0), Some(3.0), Some(4.0), Some(5.0)];
        assert_eq!(
            eval_with(
                "A := LAST(C, 0); B := LAST(C, 2); A - B;",
                &[("C", series.clone())]
            )
            .unwrap(),
            Value::Num(2.0)
        );
        assert_eq!(
            eval_with("LAST(C > 2, 1);", &[("C", series)]).unwrap(),
            Value::Bool(Truth::True)
        );
    }

    #[test]
    fn in_range_supports_inclusive_exclusive_and_expression_bounds() {
        let out = eval_with(
            "A := C IN [2, 4]; B := C IN (2, 4); A AND NOT(B);",
            &[(
                "C",
                vec![Some(1.0), Some(2.0), Some(3.0), Some(4.0), Some(5.0)],
            )],
        )
        .unwrap();
        assert_eq!(
            out,
            Value::BoolSeries(vec![
                Truth::False,
                Truth::True,
                Truth::False,
                Truth::True,
                Truth::False,
            ])
        );

        let expr_bounds = eval_with(
            "C IN [MA(C, 2), HHV(C, 3)]",
            &[(
                "C",
                vec![Some(1.0), Some(2.0), Some(3.0), Some(2.0), Some(4.0)],
            )],
        )
        .unwrap();
        assert_eq!(
            expr_bounds,
            Value::BoolSeries(vec![
                Truth::Unknown,
                Truth::Unknown,
                Truth::True,
                Truth::False,
                Truth::True,
            ])
        );
    }

    #[test]
    fn exist_and_dynamic_window_operators_enforce_bounds_and_caps() {
        let exist = eval_with(
            "EXIST(C > 2, 3);",
            &[(
                "C",
                vec![
                    Some(1.0),
                    Some(3.0),
                    Some(1.0),
                    Some(1.0),
                    Some(4.0),
                    Some(1.0),
                ],
            )],
        )
        .unwrap();
        assert_eq!(
            exist,
            Value::BoolSeries(vec![
                Truth::Unknown,
                Truth::True,
                Truth::True,
                Truth::True,
                Truth::True,
                Truth::True,
            ])
        );

        let refd = eval_with(
            "GAP := REF(BARSLAST(C > 3), 1); REFD(H, GAP + 1, 5);",
            &[
                (
                    "C",
                    vec![Some(1.0), Some(2.0), Some(4.0), Some(1.0), Some(1.0)],
                ),
                (
                    "H",
                    vec![Some(10.0), Some(20.0), Some(30.0), Some(40.0), Some(50.0)],
                ),
            ],
        )
        .unwrap();
        assert_eq!(
            refd,
            Value::NumSeries(vec![None, None, None, Some(30.0), Some(30.0)])
        );

        let countd = eval_with(
            "COUNTD(C > 0, N, 3);",
            &[
                ("C", vec![Some(1.0); 5]),
                (
                    "N",
                    vec![Some(1.0), Some(2.0), Some(3.0), Some(4.0), Some(f64::NAN)],
                ),
            ],
        )
        .unwrap();
        assert_eq!(
            countd,
            Value::NumSeries(vec![Some(1.0), Some(2.0), Some(3.0), None, None])
        );

        let existd = eval_with(
            "EXISTD(C > 2, N, 3);",
            &[
                (
                    "C",
                    vec![
                        Some(1.0),
                        Some(3.0),
                        Some(1.0),
                        Some(1.0),
                        Some(4.0),
                        Some(1.0),
                    ],
                ),
                (
                    "N",
                    vec![
                        Some(1.0),
                        Some(1.0),
                        Some(2.0),
                        Some(3.0),
                        Some(4.0),
                        Some(f64::NAN),
                    ],
                ),
            ],
        )
        .unwrap();
        assert_eq!(
            existd,
            Value::BoolSeries(vec![
                Truth::False,
                Truth::True,
                Truth::True,
                Truth::True,
                Truth::Unknown,
                Truth::Unknown,
            ])
        );

        let hhvd_vars = [
            (
                "C",
                vec![Some(1.0), Some(5.0), Some(3.0), Some(4.0), Some(2.0)],
            ),
            (
                "N",
                vec![Some(1.0), Some(2.0), Some(3.0), Some(2.0), Some(4.0)],
            ),
        ];
        assert_eq!(
            eval_with("HHVD(C, N, 3);", &hhvd_vars).unwrap(),
            Value::NumSeries(vec![Some(1.0), Some(5.0), Some(5.0), Some(4.0), None])
        );
        assert_eq!(
            eval_with("V := HHVD(C, N, 3); (V > 0) OR (V < 0);", &hhvd_vars).unwrap(),
            Value::BoolSeries(vec![
                Truth::True,
                Truth::True,
                Truth::True,
                Truth::True,
                Truth::Unknown,
            ])
        );

        assert!(eval_with("HHVD(C, N, 0.5);", &hhvd_vars).is_err());
    }

    #[test]
    fn unknown_survives_negation_functions_and_scalar_evaluation() {
        use Truth::{False as F, True as T, Unknown as U};
        let base = Runtime {
            vars: HashMap::from([(
                "C".into(),
                Value::NumSeries(vec![None, Some(9.0), Some(12.0)]),
            )]),
        };
        for (text, expected, scalar) in [
            ("!(C > 10)", [U, T, F], true),
            ("X := C > 10; !X", [U, T, F], true),
            ("(C > 10) OR 1", [T, T, T], true),
            ("(C > 10) AND 0", [F, F, F], true),
            ("!(C > 10 OR 0)", [U, T, F], true),
            ("IF(C > 10,1,2) > 0", [U, T, T], false),
            ("IF(0,C,1) > 0", [T, T, T], false),
            ("!(COUNT(C > 10,2) > 0)", [U, U, F], false),
            ("!EXIST(C > 10,2)", [U, U, F], false),
            ("!CROSS(C,10)", [U, U, F], false),
            ("!(BARSLAST(C > 10) > 0)", [U, U, T], false),
            ("!(GET(C > 10,C,2) > 0)", [U, U, U], false),
            ("!(HHV(C,2) > 10)", [U, U, F], false),
            ("!(MAX(C,10) > 0)", [U, F, F], false),
        ] {
            let program = parse_expression_program(text).unwrap();
            let value = base.clone().eval_program(&program).unwrap();
            assert_eq!(
                Value::as_truth_series(&value, 3).unwrap().as_ref(),
                expected,
                "{text}"
            );
            let matches = Value::as_bool_series(&value, 3).unwrap();
            for day in 0..3 {
                assert_eq!(matches[day], expected[day].is_true(), "{text} day {day}");
                if scalar {
                    let actual = base
                        .eval_program_scalar_at(&program, day, &mut HashMap::new())
                        .unwrap()
                        .unwrap();
                    assert_eq!(
                        day_value_as_truth(actual),
                        expected[day],
                        "{text} scalar day {day}"
                    );
                }
            }
        }
    }

    #[test]
    fn rolling_ma_sum_std_satisfy_window_invariants() {
        let c = vec![Some(10.0), Some(20.0), Some(30.0), Some(40.0), Some(50.0)];
        let sum = eval_with("SUM(C, 3)", &[("C", c.clone())])
            .unwrap()
            .into_num_series(5)
            .unwrap();
        let ma = eval_with("MA(C, 3)", &[("C", c.clone())])
            .unwrap()
            .into_num_series(5)
            .unwrap();
        assert_eq!(sum, vec![None, None, Some(60.0), Some(90.0), Some(120.0)]);
        for i in 0..5 {
            assert_eq!(ma[i], sum[i].map(|v| v / 3.0));
        }

        let const_std = eval_with("STD(C, 3)", &[("C", vec![Some(5.0); 4])])
            .unwrap()
            .into_num_series(4)
            .unwrap();
        assert_eq!(const_std, vec![None, None, Some(0.0), Some(0.0)]);

        let std_base = eval_with("STD(C, 3)", &[("C", c.clone())])
            .unwrap()
            .into_num_series(5)
            .unwrap();
        let std_shifted = eval_with("STD(C + 100, 3)", &[("C", c.clone())])
            .unwrap()
            .into_num_series(5)
            .unwrap();
        let std_scaled = eval_with("STD(C * 2, 3)", &[("C", c)])
            .unwrap()
            .into_num_series(5)
            .unwrap();
        for i in 2..5 {
            let base = std_base[i].unwrap();
            assert!(base > 0.0);
            assert!((std_shifted[i].unwrap() - base).abs() < 1e-10);
            assert!((std_scaled[i].unwrap() - 2.0 * base).abs() < 1e-10);
        }

        let with_gap = vec![Some(1.0), None, Some(3.0), Some(4.0)];
        for expr in ["MA(C, 2)", "SUM(C, 2)", "STD(C, 2)"] {
            let out = eval_with(expr, &[("C", with_gap.clone())])
                .unwrap()
                .into_num_series(4)
                .unwrap();
            assert_eq!(out[1], None, "{expr}");
            assert_eq!(out[2], None, "{expr}");
            assert!(out[3].is_some(), "{expr}");
        }
    }

    #[test]
    fn recursive_ema_and_sma_converge_and_reset_on_missing() {
        let constant = vec![Some(7.0); 4];
        assert_eq!(
            eval_with("EMA(C, 5)", &[("C", constant.clone())])
                .unwrap()
                .into_num_series(4)
                .unwrap(),
            constant
        );
        assert_eq!(
            eval_with("SMA(C, 5, 2)", &[("C", constant.clone())])
                .unwrap()
                .into_num_series(4)
                .unwrap(),
            constant
        );

        let step = vec![Some(0.0), Some(10.0), Some(10.0), Some(10.0), Some(10.0)];
        let ema = eval_with("EMA(C, 3)", &[("C", step.clone())])
            .unwrap()
            .into_num_series(5)
            .unwrap();
        let sma = eval_with("SMA(C, 2, 1)", &[("C", step)])
            .unwrap()
            .into_num_series(5)
            .unwrap();
        for i in 0..5 {
            let e = ema[i].unwrap();
            let s = sma[i].unwrap();
            assert!((e - s).abs() < 1e-12);
            assert!((0.0..=10.0).contains(&e));
            if i > 0 {
                assert!(e > ema[i - 1].unwrap());
            }
        }

        let with_gap = vec![Some(10.0), Some(20.0), None, Some(30.0)];
        for expr in ["EMA(C, 3)", "SMA(C, 3, 1)"] {
            let out = eval_with(expr, &[("C", with_gap.clone())])
                .unwrap()
                .into_num_series(4)
                .unwrap();
            assert_eq!(out[2], None, "{expr}");
            assert_eq!(out[3], Some(30.0), "{expr}");
        }
    }

    #[test]
    fn rsv_cross_div_and_get_contracts() {
        let rsv = eval_with(
            "RSV(C, H, L, 3)",
            &[
                (
                    "C",
                    vec![Some(10.0), Some(12.0), Some(15.0), Some(8.0), Some(10.0)],
                ),
                (
                    "H",
                    vec![Some(11.0), Some(13.0), Some(15.0), Some(14.0), Some(10.0)],
                ),
                (
                    "L",
                    vec![Some(9.0), Some(10.0), Some(11.0), Some(8.0), Some(10.0)],
                ),
            ],
        )
        .unwrap()
        .into_num_series(5)
        .unwrap();
        assert_eq!(rsv[0], None);
        assert_eq!(rsv[1], None);
        assert!((rsv[2].unwrap() - 100.0).abs() < 1e-10);
        assert!((rsv[3].unwrap() - 0.0).abs() < 1e-10);
        assert!((0.0..=100.0).contains(&rsv[4].unwrap()));

        let flat_rsv = eval_with(
            "RSV(C, C, C, 2)",
            &[("C", vec![Some(5.0), Some(5.0), Some(5.0)])],
        )
        .unwrap()
        .into_num_series(3)
        .unwrap();
        assert_eq!(flat_rsv, vec![None, Some(0.0), Some(0.0)]);

        let cross = eval_with(
            "CROSS(A, B)",
            &[
                (
                    "A",
                    vec![Some(1.0), Some(2.0), Some(3.0), Some(2.0), Some(4.0)],
                ),
                (
                    "B",
                    vec![Some(2.0), Some(2.0), Some(2.0), Some(3.0), Some(3.0)],
                ),
            ],
        )
        .unwrap();
        assert_eq!(
            cross,
            Value::BoolSeries(vec![
                Truth::Unknown,
                Truth::False,
                Truth::True,
                Truth::False,
                Truth::True,
            ])
        );

        assert_eq!(eval_with("DIV(10, 0)", &[]).unwrap(), Value::Num(0.0));
        assert_eq!(eval_with("DIV(10, 2)", &[]).unwrap(), Value::Num(5.0));
        assert_eq!(
            eval_with(
                "DIV(A, B)",
                &[
                    ("A", vec![Some(10.0), Some(10.0), None]),
                    ("B", vec![Some(2.0), Some(0.0), Some(2.0)]),
                ],
            )
            .unwrap(),
            Value::NumSeries(vec![Some(5.0), Some(0.0), None])
        );

        let got = eval_with(
            "GET(C > 10, V, 2)",
            &[
                (
                    "C",
                    vec![Some(5.0), Some(12.0), Some(8.0), Some(9.0), Some(7.0)],
                ),
                (
                    "V",
                    vec![
                        Some(100.0),
                        Some(200.0),
                        Some(300.0),
                        Some(400.0),
                        Some(500.0),
                    ],
                ),
            ],
        )
        .unwrap();
        assert_eq!(
            got,
            Value::NumSeries(vec![None, None, Some(200.0), Some(200.0), None])
        );
    }

    #[test]
    fn grank_and_lrank_partition_window_ordering() {
        let c = vec![Some(30.0), Some(10.0), Some(40.0), Some(20.0), Some(50.0)];
        let gr = eval_with("GRANK(C, 3)", &[("C", c.clone())])
            .unwrap()
            .into_num_series(5)
            .unwrap();
        let lr = eval_with("LRANK(C, 3)", &[("C", c)])
            .unwrap()
            .into_num_series(5)
            .unwrap();
        assert_eq!(gr[0], None);
        assert_eq!(gr[1], None);
        assert_eq!(gr[2], Some(1.0));
        assert_eq!(lr[2], Some(3.0));
        for i in 2..5 {
            assert_eq!(gr[i].unwrap() + lr[i].unwrap(), 4.0);
        }
    }

    #[test]
    fn math_validity_and_length_mismatch_contracts() {
        assert_eq!(
            eval_with("NULL()", &[]).unwrap(),
            Value::Bool(Truth::Unknown)
        );
        assert_eq!(eval_with("ISVALID(NULL())", &[]).unwrap(), Value::Num(0.0));
        assert_eq!(eval_with("ISVALID(5)", &[]).unwrap(), Value::Num(1.0));

        let c = vec![Some(1.0), Some(4.0), None, Some(-1.0)];
        assert_eq!(
            eval_with("ISVALID(C)", &[("C", c.clone())]).unwrap(),
            Value::NumSeries(vec![Some(1.0), Some(1.0), Some(0.0), Some(1.0)])
        );
        assert_eq!(
            eval_with("SQRT(C)", &[("C", c.clone())]).unwrap(),
            Value::NumSeries(vec![Some(1.0), Some(2.0), None, None])
        );
        let roundtrip = eval_with("LN(EXP(C))", &[("C", c.clone())])
            .unwrap()
            .into_num_series(4)
            .unwrap();
        for (actual, expected) in roundtrip.iter().zip(c.iter()) {
            match (actual, expected) {
                (Some(a), Some(e)) => assert!((a - e).abs() < 1e-10),
                (None, None) => {}
                other => panic!("unexpected roundtrip: {other:?}"),
            }
        }
        let ln_vals = eval_with("LN(C)", &[("C", c)])
            .unwrap()
            .into_num_series(4)
            .unwrap();
        assert_eq!(ln_vals[2], None);
        assert_eq!(ln_vals[3], None);

        assert!(
            eval_with(
                "A + B",
                &[("A", vec![Some(1.0); 3]), ("B", vec![Some(1.0); 4])],
            )
            .is_err()
        );
    }

    #[test]
    fn discrete_calculus_functions_work() {
        // y = t^2: [0, 1, 4, 9, 16, 25]
        let x: Vec<Option<f64>> = (0..6).map(|t| Some((t * t) as f64)).collect();

        // DELTA(X, 2): [None, None, 4, 8, 12, 16]
        let delta = eval_with("DELTA(X, 2)", &[("X", x.clone())])
            .unwrap()
            .into_num_series(6)
            .unwrap();
        assert_eq!(
            delta,
            vec![None, None, Some(4.0), Some(8.0), Some(12.0), Some(16.0)]
        );

        // DERIV(X, 2): [None, None, 2, 4, 6, 8]
        let deriv = eval_with("DERIV(X, 2)", &[("X", x.clone())])
            .unwrap()
            .into_num_series(6)
            .unwrap();
        assert_eq!(
            deriv,
            vec![None, None, Some(2.0), Some(4.0), Some(6.0), Some(8.0)]
        );

        // DERIV2(X, 1) on t^2 is constant 2.0 from index 2 onward
        let deriv2 = eval_with("DERIV2(X, 1)", &[("X", x.clone())])
            .unwrap()
            .into_num_series(6)
            .unwrap();
        assert_eq!(
            deriv2,
            vec![None, None, Some(2.0), Some(2.0), Some(2.0), Some(2.0)]
        );

        // DERIV2(X, 2) on t^2 is constant 2.0 from index 4 onward
        let deriv2_step2 = eval_with("DERIV2(X, 2)", &[("X", x.clone())])
            .unwrap()
            .into_num_series(6)
            .unwrap();
        assert_eq!(
            deriv2_step2,
            vec![None, None, None, None, Some(2.0), Some(2.0)]
        );

        // SLOPE on linear series y = 3*t + 1 is exact 3.0
        let lin: Vec<Option<f64>> = (0..5).map(|t| Some(3.0 * t as f64 + 1.0)).collect();
        let slope = eval_with("SLOPE(X, 4)", &[("X", lin)])
            .unwrap()
            .into_num_series(5)
            .unwrap();
        assert_eq!(slope[0..3], [None, None, None]);
        assert!((slope[3].unwrap() - 3.0).abs() < 1e-10);
        assert!((slope[4].unwrap() - 3.0).abs() < 1e-10);

        // INTEGRAL(X, 3) trapezoidal rule on [0, 1, 4, 9]:
        // i=2: 0.5*0 + 1 + 0.5*4 = 3.0; i=3: 0.5*1 + 4 + 0.5*9 = 9.0
        let integ = eval_with("INTEGRAL(X, 3)", &[("X", x)])
            .unwrap()
            .into_num_series(6)
            .unwrap();
        assert_eq!(integ[0..2], [None, None]);
        assert!((integ[2].unwrap() - 3.0).abs() < 1e-10);
        assert!((integ[3].unwrap() - 9.0).abs() < 1e-10);

        // Validation & warmup contracts
        let opts = crate::expr::validation::ExpressionValidationOptions {
            check_warmup: true,
            ..Default::default()
        };
        let (_, s_delta) =
            crate::expr::validation::validate_expression_str("DELTA(C, 5)", &opts).unwrap();
        assert_eq!(s_delta.warmup, 5);
        let (_, s_deriv2) =
            crate::expr::validation::validate_expression_str("DERIV2(C, 5)", &opts).unwrap();
        assert_eq!(s_deriv2.warmup, 10);
        let (_, s_slope) =
            crate::expr::validation::validate_expression_str("SLOPE(C, 5)", &opts).unwrap();
        assert_eq!(s_slope.warmup, 4);
        let (_, s_int) =
            crate::expr::validation::validate_expression_str("INTEGRAL(C, 5)", &opts).unwrap();
        assert_eq!(s_int.warmup, 4);
        assert!(crate::expr::validation::validate_expression_str("SLOPE(C, 1)", &opts).is_err());
        assert!(crate::expr::validation::validate_expression_str("INTEGRAL(C, 1)", &opts).is_err());
    }
}
