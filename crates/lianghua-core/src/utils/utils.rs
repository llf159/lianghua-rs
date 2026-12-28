use std::collections::HashMap;

use crate::expr::{
    eval::ExpressionFunction,
    parser::{BinaryOp, Expr},
};

const EPS: f64 = 1e-12;

pub fn round_f64_to_scale(value: f64, scale: u32) -> f64 {
    if !value.is_finite() || value == 0.0 {
        return value;
    }
    if scale >= 1074 {
        return value;
    }
    if scale > 8 {
        let Ok(precision) = usize::try_from(scale) else {
            return value;
        };
        return format!("{value:.precision$}")
            .parse::<f64>()
            .unwrap_or(value);
    }

    if value.abs()
        >= match scale {
            0 => 4_503_599_627_370_496.0,
            1 => 562_949_953_421_312.0,
            2 => 70_368_744_177_664.0,
            3 => 8_796_093_022_208.0,
            4 => 549_755_813_888.0,
            5 => 68_719_476_736.0,
            6 => 8_589_934_592.0,
            7 => 536_870_912.0,
            8 => 67_108_864.0,
            _ => unreachable!(),
        }
    {
        return value;
    }

    let scale_factor = 10_u128.pow(scale);
    let bits = value.to_bits();
    let negative = bits >> 63 != 0;
    let exponent_bits = ((bits >> 52) & 0x7ff) as i32;
    let fraction = bits & ((1_u64 << 52) - 1);
    let (mantissa, exponent) = if exponent_bits == 0 {
        (fraction, -1074)
    } else {
        ((1_u64 << 52) | fraction, exponent_bits - 1023 - 52)
    };

    if exponent >= 0 {
        return value;
    }

    let numerator = u128::from(mantissa) * scale_factor;
    let shift = (-exponent) as u32;
    let rounded_scaled = if shift >= u128::BITS {
        0
    } else {
        let quotient = numerator >> shift;
        let denominator = 1_u128 << shift;
        let remainder = numerator & (denominator - 1);
        match (remainder * 2).cmp(&denominator) {
            std::cmp::Ordering::Greater => quotient + 1,
            std::cmp::Ordering::Equal if quotient & 1 == 1 => quotient + 1,
            _ => quotient,
        }
    };
    let rounded = rounded_scaled as f64 / scale_factor as f64;
    if negative { -rounded } else { rounded }
}

pub fn eval_binary_for_warmup(
    op: &BinaryOp,
    lhs: &Expr,
    rhs: &Expr,
    consts: &HashMap<String, usize>,
) -> Result<Option<f64>, String> {
    let mut out = 0.0;
    let const_pair = match (&*lhs, &*rhs) {
        (Expr::Number(l), Expr::Number(r)) => Some((*l, *r)),
        (Expr::Ident(l), Expr::Number(r)) => consts.get(l).copied().map(|lv| (lv as f64, *r)),
        (Expr::Number(l), Expr::Ident(r)) => consts.get(r).copied().map(|rv| (*l, rv as f64)),
        (Expr::Ident(l), Expr::Ident(r)) => {
            match (consts.get(l).copied(), consts.get(r).copied()) {
                (Some(lv), Some(rv)) => Some((lv as f64, rv as f64)),
                _ => None,
            }
        }
        _ => None,
    };

    if const_pair.is_none() {
        return Ok(None);
    }

    if let Some((v_lhs, v_rhs)) = const_pair {
        out = match op {
            BinaryOp::Add => v_lhs + v_rhs,
            BinaryOp::Sub => v_lhs - v_rhs,
            BinaryOp::Mul => v_lhs * v_rhs,
            BinaryOp::Div => {
                if v_rhs.abs() < f64::EPSILON {
                    return Err("表达式常量赋值不支持除以0".to_string());
                }
                v_lhs / v_rhs
            }
            _ => {
                return Err("表达式常量赋值只支持加减乘除".to_string());
            }
        };

        if out < 0.0 {
            return Err("表达式常量赋值结果不能为负数".to_string());
        }
    }
    Ok(Some(out))
}

fn eval_dynamic_max_for_warmup(
    fn_name: &str,
    expr: Expr,
    consts: &HashMap<String, usize>,
) -> Result<usize, String> {
    let value = match expr {
        Expr::Number(v) => v,
        Expr::Ident(ident) => consts
            .get(&ident)
            .copied()
            .map(|v| v as f64)
            .ok_or_else(|| format!("{fn_name}动态周期上限必须是常量"))?,
        Expr::Binary { op, lhs, rhs } => eval_binary_for_warmup(&op, &lhs, &rhs, consts)?
            .ok_or_else(|| format!("{fn_name}动态周期上限必须是常量"))?,
        _ => return Err(format!("{fn_name}动态周期上限必须是常量")),
    };

    if !value.is_finite() || value <= 0.0 || value.fract().abs() > EPS {
        return Err(format!("{fn_name}动态周期上限必须是正整数"));
    }

    Ok(value as usize)
}

pub fn impl_expr_warmup(
    expr: Expr,
    locals: &HashMap<String, usize>,
    consts: &HashMap<String, usize>,
) -> Result<usize, String> {
    let mut max_need = 0;
    match expr {
        Expr::Binary { op: _, lhs, rhs } => {
            let l_need = impl_expr_warmup(*lhs, locals, consts)?;
            let r_need = impl_expr_warmup(*rhs, locals, consts)?;
            let out = l_need.max(r_need);
            max_need = out;
        }
        Expr::Unary { op: _, rhs } => {
            let r_need = impl_expr_warmup(*rhs, locals, consts)?;
            max_need = r_need;
        }
        Expr::Call { name, args } => {
            let name = name.to_ascii_uppercase();
            let Some(function) = ExpressionFunction::parse(&name) else {
                return Ok(0);
            };
            match function {
                ExpressionFunction::Ref
                | ExpressionFunction::Last
                | ExpressionFunction::Delta
                | ExpressionFunction::Deriv => {
                    let mut it = args.into_iter();
                    let src = it
                        .next()
                        .ok_or_else(|| format!("{name}缺少第1个参数: src"))?;
                    let win = it
                        .next()
                        .ok_or_else(|| format!("{name}缺少第2个参数: win"))?;

                    let src_need = impl_expr_warmup(src, locals, consts)?;
                    let win_need = match win {
                        Expr::Number(v) => v as usize,
                        Expr::Ident(name) => {
                            let mut ident_need = 0;
                            if let Some(v) = consts.get(&name) {
                                ident_need = *v
                            }
                            ident_need
                        }
                        Expr::Binary { op, lhs, rhs } => {
                            match eval_binary_for_warmup(&op, &*lhs, &*rhs, consts)? {
                                Some(v) => v as usize,
                                None => return Err("REF参数warmup解析错误".to_string()),
                            }
                        }
                        _ => return Err("REF参数warmup解析错误".to_string()),
                    };

                    max_need = src_need + win_need;
                }
                ExpressionFunction::Deriv2 => {
                    let mut it = args.into_iter();
                    let src = it
                        .next()
                        .ok_or_else(|| format!("{name}缺少第1个参数: src"))?;
                    let win = it
                        .next()
                        .ok_or_else(|| format!("{name}缺少第2个参数: win"))?;

                    let src_need = impl_expr_warmup(src, locals, consts)?;
                    let win_need = match win {
                        Expr::Number(v) => v as usize,
                        Expr::Ident(name) => consts.get(&name).copied().unwrap_or(0),
                        Expr::Binary { op, lhs, rhs } => {
                            match eval_binary_for_warmup(&op, &*lhs, &*rhs, consts)? {
                                Some(v) => v as usize,
                                None => return Err("DERIV2参数warmup解析错误".to_string()),
                            }
                        }
                        _ => return Err("DERIV2参数warmup解析错误".to_string()),
                    };

                    max_need = src_need + win_need.saturating_mul(2);
                }
                ExpressionFunction::AllSum
                | ExpressionFunction::AllMean
                | ExpressionFunction::AllStd
                | ExpressionFunction::AllMedian
                | ExpressionFunction::AllMin
                | ExpressionFunction::AllMax
                | ExpressionFunction::AllCount
                | ExpressionFunction::AllKurt
                | ExpressionFunction::AllCorr
                | ExpressionFunction::DayFirst
                | ExpressionFunction::DayLast => {
                    for arg in args {
                        max_need = max_need.max(impl_expr_warmup(arg, locals, consts)?);
                    }
                }
                ExpressionFunction::Hhv
                | ExpressionFunction::Llv
                | ExpressionFunction::Ma
                | ExpressionFunction::Sum
                | ExpressionFunction::Std
                | ExpressionFunction::Slope
                | ExpressionFunction::Integral
                | ExpressionFunction::MddRet
                | ExpressionFunction::Count
                | ExpressionFunction::Exist
                | ExpressionFunction::Lrank
                | ExpressionFunction::Grank => {
                    let mut it = args.into_iter();
                    let src = it
                        .next()
                        .ok_or_else(|| format!("{name}缺少第1个参数: src"))?;
                    let win = it
                        .next()
                        .ok_or_else(|| format!("{name}缺少第2个参数: win"))?;

                    let src_need = impl_expr_warmup(src, locals, consts)?;
                    let win_need = match win {
                        Expr::Number(v) => v as usize,
                        Expr::Ident(name) => {
                            let mut ident_need = 0;
                            if let Some(v) = consts.get(&name) {
                                ident_need = *v
                            }
                            ident_need
                        }
                        Expr::Binary { op, lhs, rhs } => {
                            match eval_binary_for_warmup(&op, &*lhs, &*rhs, consts)? {
                                Some(v) => v as usize,
                                None => return Err(format!("{name}参数warmup解析错误")),
                            }
                        }
                        _ => return Err(format!("{name}参数warmup解析错误")),
                    };

                    max_need = (src_need + win_need).saturating_sub(1);
                }
                ExpressionFunction::Refd => {
                    let mut it = args.into_iter();
                    let src = it
                        .next()
                        .ok_or_else(|| format!("{name}缺少第1个参数: src"))?;
                    let win = it
                        .next()
                        .ok_or_else(|| format!("{name}缺少第2个参数: win"))?;
                    let max_win = it
                        .next()
                        .ok_or_else(|| format!("{name}缺少第3个参数: max_win"))?;

                    let src_need = impl_expr_warmup(src, locals, consts)?;
                    let win_need = impl_expr_warmup(win, locals, consts)?;
                    let max_win = eval_dynamic_max_for_warmup(&name, max_win, consts)?;

                    max_need = win_need.max(src_need + max_win);
                }
                ExpressionFunction::Hhvd
                | ExpressionFunction::Llvd
                | ExpressionFunction::Mad
                | ExpressionFunction::Sumd
                | ExpressionFunction::Stdd
                | ExpressionFunction::Countd
                | ExpressionFunction::Existd
                | ExpressionFunction::Lrankd
                | ExpressionFunction::Grankd => {
                    let mut it = args.into_iter();
                    let src = it
                        .next()
                        .ok_or_else(|| format!("{name}缺少第1个参数: src"))?;
                    let win = it
                        .next()
                        .ok_or_else(|| format!("{name}缺少第2个参数: win"))?;
                    let max_win = it
                        .next()
                        .ok_or_else(|| format!("{name}缺少第3个参数: max_win"))?;

                    let src_need = impl_expr_warmup(src, locals, consts)?;
                    let win_need = impl_expr_warmup(win, locals, consts)?;
                    let max_win = eval_dynamic_max_for_warmup(&name, max_win, consts)?;

                    max_need = win_need.max(src_need + max_win.saturating_sub(1));
                }
                ExpressionFunction::Gtopcountd | ExpressionFunction::Ltopcountd => {
                    let mut it = args.into_iter();
                    let value = it
                        .next()
                        .ok_or_else(|| format!("{name}缺少第1个参数: value"))?;
                    let cond = it
                        .next()
                        .ok_or_else(|| format!("{name}缺少第2个参数: cond"))?;
                    let win = it
                        .next()
                        .ok_or_else(|| format!("{name}缺少第3个参数: win"))?;
                    let _topn = it
                        .next()
                        .ok_or_else(|| format!("{name}缺少第4个参数: topn"))?;
                    let max_win = it
                        .next()
                        .ok_or_else(|| format!("{name}缺少第5个参数: max_win"))?;

                    let value_need = impl_expr_warmup(value, locals, consts)?;
                    let cond_need = impl_expr_warmup(cond, locals, consts)?;
                    let win_need = impl_expr_warmup(win, locals, consts)?;
                    let max_win = eval_dynamic_max_for_warmup(&name, max_win, consts)?;

                    max_need = win_need.max(value_need.max(cond_need) + max_win.saturating_sub(1));
                }
                ExpressionFunction::Gtopcount | ExpressionFunction::Ltopcount => {
                    let mut it = args.into_iter();
                    let value = it
                        .next()
                        .ok_or_else(|| format!("{name}缺少第1个参数: value"))?;
                    let cond = it
                        .next()
                        .ok_or_else(|| format!("{name}缺少第2个参数: cond"))?;
                    let win = it
                        .next()
                        .ok_or_else(|| format!("{name}缺少第3个参数: win"))?;
                    let _topn = it
                        .next()
                        .ok_or_else(|| format!("{name}缺少第4个参数: topn"))?;

                    let value_need = impl_expr_warmup(value, locals, consts)?;
                    let cond_need = impl_expr_warmup(cond, locals, consts)?;
                    let win_need = match win {
                        Expr::Number(v) => v as usize,
                        Expr::Ident(name) => {
                            let mut ident_need = 0;
                            if let Some(v) = consts.get(&name) {
                                ident_need = *v
                            }
                            ident_need
                        }
                        Expr::Binary { op, lhs, rhs } => {
                            match eval_binary_for_warmup(&op, &*lhs, &*rhs, consts)? {
                                Some(v) => v as usize,
                                None => return Err(format!("{name}参数warmup解析错误")),
                            }
                        }
                        _ => return Err(format!("{name}参数warmup解析错误")),
                    };

                    max_need = value_need.max(cond_need) + win_need.saturating_sub(1);
                }
                ExpressionFunction::Cross => {
                    let mut it = args.into_iter();
                    let left = it
                        .next()
                        .ok_or_else(|| format!("{name}缺少第1个参数: left"))?;
                    let right = it
                        .next()
                        .ok_or_else(|| format!("{name}缺少第2个参数: right"))?;

                    let l_need = impl_expr_warmup(left, locals, consts)?;
                    let r_need = impl_expr_warmup(right, locals, consts)?;

                    max_need = l_need.max(r_need) + 1;
                }
                ExpressionFunction::Get => {
                    let mut it = args.into_iter();
                    let cond = it
                        .next()
                        .ok_or_else(|| format!("{name}缺少第1个参数: cond"))?;
                    let value = it
                        .next()
                        .ok_or_else(|| format!("{name}缺少第2个参数: value"))?;
                    let win = it
                        .next()
                        .ok_or_else(|| format!("{name}缺少第3个参数: win"))?;

                    let cond_need = impl_expr_warmup(cond, locals, consts)?;
                    let value_need = impl_expr_warmup(value, locals, consts)?;
                    let win_need = match win {
                        Expr::Number(v) => v as usize,
                        Expr::Ident(name) => {
                            let mut ident_need = 0;
                            if let Some(v) = consts.get(&name) {
                                ident_need = *v
                            }
                            ident_need
                        }
                        Expr::Binary { op, lhs, rhs } => {
                            match eval_binary_for_warmup(&op, &*lhs, &*rhs, consts)? {
                                Some(v) => v as usize,
                                None => return Err("GET参数warmup解析错误".to_string()),
                            }
                        }
                        _ => return Err("GET参数warmup解析错误".to_string()),
                    };
                    max_need = cond_need.max(value_need) + win_need;
                }
                ExpressionFunction::Getd => {
                    let mut it = args.into_iter();
                    let cond = it
                        .next()
                        .ok_or_else(|| format!("{name}缺少第1个参数: cond"))?;
                    let value = it
                        .next()
                        .ok_or_else(|| format!("{name}缺少第2个参数: value"))?;
                    let win = it
                        .next()
                        .ok_or_else(|| format!("{name}缺少第3个参数: win"))?;
                    let max_win = it
                        .next()
                        .ok_or_else(|| format!("{name}缺少第4个参数: max_win"))?;

                    let cond_need = impl_expr_warmup(cond, locals, consts)?;
                    let value_need = impl_expr_warmup(value, locals, consts)?;
                    let win_need = impl_expr_warmup(win, locals, consts)?;
                    let max_win = eval_dynamic_max_for_warmup(&name, max_win, consts)?;

                    max_need = win_need.max(cond_need.max(value_need) + max_win);
                }
                ExpressionFunction::Ln
                | ExpressionFunction::Exp
                | ExpressionFunction::Sqrt
                | ExpressionFunction::Isvalid
                | ExpressionFunction::Null
                | ExpressionFunction::CsMean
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
                | ExpressionFunction::CsTopshare => {
                    for arg in args {
                        max_need = max_need.max(impl_expr_warmup(arg, locals, consts)?);
                    }
                }
                ExpressionFunction::Abs => {
                    let mut it = args.into_iter();
                    let src = it
                        .next()
                        .ok_or_else(|| format!("{name}缺少第1个参数: src"))?;
                    max_need = impl_expr_warmup(src, locals, consts)?;
                }

                ExpressionFunction::Max | ExpressionFunction::Min | ExpressionFunction::Div => {
                    let mut it = args.into_iter();
                    let left = it
                        .next()
                        .ok_or_else(|| format!("{name}缺少第1个参数: left"))?;
                    let right = it
                        .next()
                        .ok_or_else(|| format!("{name}缺少第2个参数: right"))?;

                    let l_need = impl_expr_warmup(left, locals, consts)?;
                    let r_need = impl_expr_warmup(right, locals, consts)?;

                    max_need = l_need.max(r_need);
                }

                ExpressionFunction::If => {
                    let mut it = args.into_iter();
                    let cond = it
                        .next()
                        .ok_or_else(|| format!("{name}缺少第1个参数: cond"))?;
                    let left = it
                        .next()
                        .ok_or_else(|| format!("{name}缺少第2个参数: left"))?;
                    let right = it
                        .next()
                        .ok_or_else(|| format!("{name}缺少第3个参数: right"))?;

                    let c_need = impl_expr_warmup(cond, locals, consts)?;
                    let l_need = impl_expr_warmup(left, locals, consts)?;
                    let r_need = impl_expr_warmup(right, locals, consts)?;

                    max_need = c_need.max(l_need).max(r_need);
                }

                ExpressionFunction::Ema | ExpressionFunction::Sma => {
                    let mut it = args.into_iter();
                    let src = it
                        .next()
                        .ok_or_else(|| format!("{name}缺少第1个参数: src"))?;

                    max_need = impl_expr_warmup(src, locals, consts)?;
                }

                ExpressionFunction::Barslast => {
                    let mut it = args.into_iter();
                    let cond = it
                        .next()
                        .ok_or_else(|| format!("{name}缺少第1个参数: cond"))?;

                    max_need = impl_expr_warmup(cond, locals, consts)?;
                }

                ExpressionFunction::Rsv => {
                    let mut it = args.into_iter();
                    let c = it.next().ok_or_else(|| format!("{name}缺少第1个参数: c"))?;
                    let h = it.next().ok_or_else(|| format!("{name}缺少第2个参数: h"))?;
                    let l = it.next().ok_or_else(|| format!("{name}缺少第3个参数: l"))?;
                    let win = it
                        .next()
                        .ok_or_else(|| format!("{name}缺少第4个参数: win"))?;

                    let c_need = impl_expr_warmup(c, locals, consts)?;
                    let h_need = impl_expr_warmup(h, locals, consts)?;
                    let l_need = impl_expr_warmup(l, locals, consts)?;
                    let win_need = match win {
                        Expr::Number(v) => v as usize,
                        Expr::Ident(name) => {
                            let mut ident_need = 0;
                            if let Some(v) = consts.get(&name) {
                                ident_need = *v
                            }
                            ident_need
                        }
                        Expr::Binary { op, lhs, rhs } => {
                            match eval_binary_for_warmup(&op, &*lhs, &*rhs, consts)? {
                                Some(v) => v as usize,
                                None => return Err(format!("{name}参数warmup解析错误")),
                            }
                        }
                        _ => return Err(format!("{name}参数warmup解析错误")),
                    };

                    max_need = c_need.max(h_need.max(l_need) + win_need.saturating_sub(1));
                }
                ExpressionFunction::Rsvd => {
                    let mut it = args.into_iter();
                    let c = it.next().ok_or_else(|| format!("{name}缺少第1个参数: c"))?;
                    let h = it.next().ok_or_else(|| format!("{name}缺少第2个参数: h"))?;
                    let l = it.next().ok_or_else(|| format!("{name}缺少第3个参数: l"))?;
                    let win = it
                        .next()
                        .ok_or_else(|| format!("{name}缺少第4个参数: win"))?;
                    let max_win = it
                        .next()
                        .ok_or_else(|| format!("{name}缺少第5个参数: max_win"))?;

                    let c_need = impl_expr_warmup(c, locals, consts)?;
                    let h_need = impl_expr_warmup(h, locals, consts)?;
                    let l_need = impl_expr_warmup(l, locals, consts)?;
                    let win_need = impl_expr_warmup(win, locals, consts)?;
                    let max_win = eval_dynamic_max_for_warmup(&name, max_win, consts)?;

                    max_need =
                        win_need.max(c_need.max(h_need.max(l_need) + max_win.saturating_sub(1)));
                }
            }
        }
        Expr::Number(_) => {}
        Expr::Ident(name) => {
            if let Some(need) = locals.get(&name) {
                max_need = *need
            }
        }
    }
    Ok(max_need)
}

pub fn board_category(ts_code: &str, stock_name: Option<&str>) -> &'static str {
    if let Some(st_board) = (|stock_name: Option<&str>| -> Option<&'static str> {
        let normalized = stock_name
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(|value| {
                value
                    .to_ascii_uppercase()
                    .replace(' ', "")
                    .replace('＊', "*")
            })?;

        if normalized.starts_with("*ST")
            || normalized.starts_with("ST")
            || normalized.starts_with("退市")
            || normalized.ends_with('退')
        {
            Some("ST")
        } else {
            None
        }
    })(stock_name)
    {
        return st_board;
    }

    let ts = ts_code.trim().to_ascii_uppercase();
    if ts.ends_with(".BJ") {
        return "北交所";
    }
    if ts.ends_with(".SH") && (ts.starts_with("688") || ts.starts_with("689")) {
        return "科创板";
    }
    if ts.ends_with(".SZ") && ts.starts_with("30") {
        return "创业板";
    }
    if ts.ends_with(".SH") || ts.ends_with(".SZ") {
        return "主板";
    }
    "其他"
}

#[cfg(test)]
mod tests {
    use crate::expr::validation::{estimate_expression_warmup, parse_expression_program};

    use super::{board_category, round_f64_to_scale};

    fn estimate_program_warmup(expr: &str) -> usize {
        let program = parse_expression_program(expr).expect("parse should succeed");
        estimate_expression_warmup(&program).expect("warmup should evaluate")
    }

    #[test]
    fn board_category_classifies_st_delisting_and_market_boards() {
        for (code, name, expected) in [
            ("000001.SZ", Some("*ST样例"), "ST"),
            ("000001.SZ", Some("ST样例"), "ST"),
            ("000001.SZ", Some(" ＊ST 样例 "), "ST"),
            ("000001.SZ", Some("退市海创"), "ST"),
            ("600001.SH", Some(" 退市整理 "), "ST"),
            ("300001.SZ", Some("海创退"), "ST"),
            ("688001.SH", Some(" 海创退 "), "ST"),
            ("000001.SZ", Some("平安银行"), "主板"),
            ("600001.SH", None, "主板"),
            ("300001.SZ", Some("测试股份"), "创业板"),
            ("300001.SZ", None, "创业板"),
            ("688001.SH", Some("测试股份"), "科创板"),
            ("689001.SH", None, "科创板"),
            ("830001.BJ", Some("测试股份"), "北交所"),
            ("830001.BJ", None, "北交所"),
            ("00700.HK", None, "其他"),
        ] {
            assert_eq!(board_category(code, name), expected, "{code} {name:?}");
        }
    }

    #[test]
    fn round_f64_to_scale_matches_format_and_preserves_signed_zero() {
        for value in [
            2.675,
            1.045,
            1.055,
            -2.675,
            -1.045,
            0.005,
            -0.005,
            99.995,
            100.005,
            0.015625,
            0.046875,
            70_368_744_177_664.0,
        ] {
            let expected = format!("{value:.2}")
                .parse::<f64>()
                .expect("formatted value should parse");
            assert_eq!(
                round_f64_to_scale(value, 2).to_bits(),
                expected.to_bits(),
                "value={value:.17}"
            );
        }

        assert_eq!(round_f64_to_scale(-0.0, 2).to_bits(), (-0.0_f64).to_bits());
        assert_eq!(round_f64_to_scale(-0.5, 0).to_bits(), (-0.0_f64).to_bits());
        assert!(round_f64_to_scale(f64::NAN, 2).is_nan());
        assert_eq!(round_f64_to_scale(f64::INFINITY, 2), f64::INFINITY);

        let mut state = 0x9876_5432_10fe_dcba_u64;
        for _ in 0..20_000 {
            state = state
                .wrapping_mul(2_862_933_555_777_941_757)
                .wrapping_add(3_037_000_493);
            let fraction_and_sign = state & !(0x7ff_u64 << 52);
            let exponent = ((state >> 1) % 2047) << 52;
            let value = f64::from_bits(fraction_and_sign | exponent);
            if !value.is_finite() {
                continue;
            }
            let expected = format!("{value:.2}")
                .parse::<f64>()
                .expect("formatted value should parse");
            assert_eq!(
                round_f64_to_scale(value, 2).to_bits(),
                expected.to_bits(),
                "value={value:.17e}"
            );
        }
    }

    #[test]
    fn round_f64_to_scale_handles_large_scales_without_panic() {
        let value = 123.456_789_012_345_67;
        for scale in [9_u32, 12, 23, 39, 1074, u32::MAX] {
            let rounded = round_f64_to_scale(value, scale);
            assert!(rounded.is_finite(), "scale={scale}");
            assert!((rounded - value).abs() <= 1e-8, "scale={scale}");
        }
        assert_eq!(
            round_f64_to_scale(f64::from_bits(1), 1074).to_bits(),
            f64::from_bits(1).to_bits()
        );
    }

    #[test]
    fn dynamic_functions_use_explicit_max_for_warmup() {
        let expr = "GAP := REF(BARSLAST(C > 1), 1); REFD(H, GAP + 1, 20);";
        assert_eq!(estimate_program_warmup(expr), 20);

        let expr = "GAP := REF(BARSLAST(C > 1), 1); COUNTD(REF(C > 1, 1), GAP, 10);";
        assert_eq!(estimate_program_warmup(expr), 10);

        let expr = "GAP := REF(BARSLAST(C > 1), 1); EXISTD(REF(C > 1, 1), GAP, 10);";
        assert_eq!(estimate_program_warmup(expr), 10);
    }

    #[test]
    fn exist_uses_count_like_window_for_warmup() {
        assert_eq!(estimate_program_warmup("EXIST(C > 1, 5);"), 4);
        assert_eq!(estimate_program_warmup("EXIST(REF(C > 1, 2), 5);"), 6);
    }

    #[test]
    fn dynamic_warmup_rejects_fractional_upper_bound() {
        let program = parse_expression_program("COUNTD(C > 0, N, 0.5)").unwrap();
        assert!(estimate_expression_warmup(&program).is_err());
    }
}
