use std::collections::{HashMap, HashSet};

use super::{
    eval::{ExpressionFunction, is_supported_expression_function},
    panel::is_cross_section_function,
    parser::{BinaryOp, Expr, ParseErr, Parser, Stmt, Stmts, UnaryOp, lex_all},
};
use crate::utils::utils::{eval_binary_for_warmup, impl_expr_warmup};

const EPS: f64 = 1e-12;

#[derive(Debug, Clone, Default)]
pub struct ExpressionValidationOptions<'a> {
    pub allow_cross_section: bool,
    pub allow_last: bool,
    /// When `Some`, external (unassigned) identifiers must exist in `allowed_fields`
    /// or match `index_prefixes` / `allowed_index_suffixes`.
    pub allowed_fields: Option<&'a HashSet<String>>,
    /// Index shorthand prefixes (e.g. `I`, `I300`).
    pub index_prefixes: &'a [&'a str],
    /// Allowed suffixes after `<prefix>_`. When `None`, any non-empty uppercase suffix is accepted.
    pub allowed_index_suffixes: Option<&'a HashSet<String>>,
    /// Foreign field hints `(field_name, region_label)` for cross-region errors.
    pub foreign_field_hints: &'a [(&'a str, &'a str)],
    pub check_warmup: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExpressionValidationSummary {
    pub inputs: HashSet<String>,
    pub warmup: usize,
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum StaticValue {
    ConstNum(f64),
    Scalar,
    Series,
}

pub fn parse_expression_program(expression: &str) -> Result<Stmts, ParseErr> {
    Parser::new(lex_all(expression)).parse_main()
}

pub fn validate_expression_str(
    expression: &str,
    options: &ExpressionValidationOptions<'_>,
) -> Result<(Stmts, ExpressionValidationSummary), String> {
    let trimmed = expression.trim();
    if trimmed.is_empty() {
        return Err("表达式不能为空".to_string());
    }
    let stmts = parse_expression_program(trimmed)
        .map_err(|e| format!("表达式解析错误在{}:{}", e.idx, e.msg))?;
    let summary = validate_expression_program(&stmts, options)?;
    Ok((stmts, summary))
}

pub fn validate_expression_program(
    stmts: &Stmts,
    options: &ExpressionValidationOptions<'_>,
) -> Result<ExpressionValidationSummary, String> {
    if stmts.item.is_empty() {
        return Err("表达式不能为空".to_string());
    }

    let mut locals: HashMap<String, StaticValue> = HashMap::new();
    let mut inputs: HashSet<String> = HashSet::new();

    for stmt in &stmts.item {
        match stmt {
            Stmt::Assign { name, value } => {
                let evaluated = validate_expr(value, &locals, &mut inputs, options)?;
                locals.insert(name.clone(), evaluated);
            }
            Stmt::Expr(expr) => {
                validate_expr(expr, &locals, &mut inputs, options)?;
            }
        }
    }

    let warmup = if options.check_warmup {
        estimate_expression_warmup(stmts)?
    } else {
        0
    };

    Ok(ExpressionValidationSummary { inputs, warmup })
}

fn is_allowed_index_field(
    name: &str,
    index_prefixes: &[&str],
    allowed_suffixes: Option<&HashSet<String>>,
) -> bool {
    if index_prefixes.is_empty() {
        return false;
    }
    if index_prefixes.contains(&name) {
        return true;
    }
    let Some((prefix, suffix)) = name.split_once('_') else {
        return false;
    };
    if suffix.is_empty() || !index_prefixes.contains(&prefix) {
        return false;
    }
    match allowed_suffixes {
        Some(suffixes) => suffixes.contains(suffix),
        None => true,
    }
}

fn validate_external_identifier(
    name: &str,
    options: &ExpressionValidationOptions<'_>,
) -> Result<(), String> {
    let is_allowed = match options.allowed_fields {
        Some(allowed) => {
            allowed.contains(name)
                || is_allowed_index_field(
                    name,
                    options.index_prefixes,
                    options.allowed_index_suffixes,
                )
        }
        None => true,
    };

    if is_allowed {
        if options.allowed_fields.is_none() {
            if let Some((_, region)) = options
                .foreign_field_hints
                .iter()
                .find(|(field, _)| *field == name)
            {
                return Err(format!("字段 `{name}` 仅在{region}可用，当前区域不可用"));
            }
        }
        return Ok(());
    }

    if let Some((_, region)) = options
        .foreign_field_hints
        .iter()
        .find(|(field, _)| *field == name)
    {
        return Err(format!("字段 `{name}` 仅在{region}可用，当前区域不可用"));
    }

    let upper = name.to_ascii_uppercase();
    if upper != name {
        if let Some(allowed) = options.allowed_fields {
            if allowed.contains(&upper)
                || is_allowed_index_field(
                    &upper,
                    options.index_prefixes,
                    options.allowed_index_suffixes,
                )
            {
                return Err(format!(
                    "未知字段 `{name}`（字段名区分大小写，是否应为 `{upper}`？）"
                ));
            }
        }
        if let Some((_, region)) = options
            .foreign_field_hints
            .iter()
            .find(|(field, _)| *field == upper)
        {
            return Err(format!("字段 `{name}` 仅在{region}可用，当前区域不可用"));
        }
    }

    Err(format!("未知字段 `{name}`"))
}

fn eval_const_binary(op: &BinaryOp, a: f64, b: f64) -> StaticValue {
    let result = match op {
        BinaryOp::Add => Some(a + b),
        BinaryOp::Sub => Some(a - b),
        BinaryOp::Mul => Some(a * b),
        BinaryOp::Div => Some(if b.abs() < EPS { 0.0 } else { a / b }),
        BinaryOp::Ge => Some(if a > b + EPS || (a - b).abs() <= EPS {
            1.0
        } else {
            0.0
        }),
        BinaryOp::Gt => Some(if a > b + EPS { 1.0 } else { 0.0 }),
        BinaryOp::Le => Some(if a < b - EPS || (a - b).abs() <= EPS {
            1.0
        } else {
            0.0
        }),
        BinaryOp::Lt => Some(if a < b - EPS { 1.0 } else { 0.0 }),
        BinaryOp::Eq => Some(if (a - b).abs() <= EPS { 1.0 } else { 0.0 }),
        BinaryOp::Ne => Some(if (a - b).abs() > EPS { 1.0 } else { 0.0 }),
        BinaryOp::And => Some(if a != 0.0 && b != 0.0 { 1.0 } else { 0.0 }),
        BinaryOp::Or => Some(if a != 0.0 || b != 0.0 { 1.0 } else { 0.0 }),
    };
    match result.filter(|v| v.is_finite()) {
        Some(v) => StaticValue::ConstNum(v),
        None => StaticValue::Scalar,
    }
}

fn require_scalar_arg(fn_name: &str, arg_pos: usize, value: StaticValue) -> Result<(), String> {
    if value == StaticValue::Series {
        return Err(format!(
            "{fn_name}的第{arg_pos}个参数必须是标量常数，不能是序列"
        ));
    }
    Ok(())
}

fn require_positive_int_arg(
    fn_name: &str,
    arg_pos: usize,
    value: StaticValue,
    err_msg: &str,
) -> Result<(), String> {
    require_scalar_arg(fn_name, arg_pos, value)?;
    if let StaticValue::ConstNum(n) = value {
        if !n.is_finite() || n <= 0.0 || n.fract().abs() > EPS || n > usize::MAX as f64 {
            return Err(err_msg.to_string());
        }
    }
    Ok(())
}

fn validate_expr(
    expr: &Expr,
    locals: &HashMap<String, StaticValue>,
    inputs: &mut HashSet<String>,
    options: &ExpressionValidationOptions<'_>,
) -> Result<StaticValue, String> {
    match expr {
        Expr::Number(n) => {
            if !n.is_finite() {
                return Err("表达式包含非有限数值".to_string());
            }
            Ok(StaticValue::ConstNum(*n))
        }
        Expr::Ident(name) => {
            if let Some(local) = locals.get(name) {
                return Ok(*local);
            }
            inputs.insert(name.clone());
            validate_external_identifier(name, options)?;
            Ok(StaticValue::Series)
        }
        Expr::Unary { op, rhs } => {
            let value = validate_expr(rhs, locals, inputs, options)?;
            Ok(match (op, value) {
                (UnaryOp::Neg, StaticValue::ConstNum(n)) => StaticValue::ConstNum(-n),
                (UnaryOp::Not, StaticValue::ConstNum(n)) => {
                    StaticValue::ConstNum(if n == 0.0 { 1.0 } else { 0.0 })
                }
                (_, other) => other,
            })
        }
        Expr::Binary { op, lhs, rhs } => {
            let l = validate_expr(lhs, locals, inputs, options)?;
            let r = validate_expr(rhs, locals, inputs, options)?;
            Ok(match (l, r) {
                (StaticValue::ConstNum(a), StaticValue::ConstNum(b)) => eval_const_binary(op, a, b),
                (StaticValue::Series, _) | (_, StaticValue::Series) => StaticValue::Series,
                _ => StaticValue::Scalar,
            })
        }
        Expr::Call { name, args } => {
            let Some(function) = ExpressionFunction::parse(name) else {
                return Err(format!("表达式引用未知函数: {name}"));
            };
            let canonical = function.name();
            if is_cross_section_function(canonical) && !options.allow_cross_section {
                return Err(format!(
                    "{canonical}需要全市场上下文，请在指标管理中选择市场或横截面范围后补算"
                ));
            }
            if function == ExpressionFunction::Last && !options.allow_last {
                return Err("当前区域不能使用LAST，请使用REF".to_string());
            }

            let mut arg_values = Vec::with_capacity(args.len());
            for arg in args {
                arg_values.push(validate_expr(arg, locals, inputs, options)?);
            }

            match function {
                ExpressionFunction::Null => {
                    if !arg_values.is_empty() {
                        return Err("NULL不接受参数".to_string());
                    }
                    Ok(StaticValue::Scalar)
                }
                ExpressionFunction::Ln
                | ExpressionFunction::Exp
                | ExpressionFunction::Sqrt
                | ExpressionFunction::Isvalid => {
                    if arg_values.len() != 1 {
                        return Err(format!("{canonical}需要1个参数"));
                    }
                    Ok(match arg_values[0] {
                        StaticValue::Series => StaticValue::Series,
                        _ => StaticValue::Scalar,
                    })
                }
                ExpressionFunction::Abs | ExpressionFunction::Barslast => {
                    if arg_values.len() != 1 {
                        return Err(format!("{canonical}需要1个参数"));
                    }
                    Ok(StaticValue::Series)
                }
                ExpressionFunction::Max | ExpressionFunction::Min | ExpressionFunction::Cross => {
                    if arg_values.len() != 2 {
                        return Err(format!("{canonical}需要2个参数"));
                    }
                    Ok(StaticValue::Series)
                }
                ExpressionFunction::Div => {
                    if arg_values.len() != 2 {
                        return Err("DIV需要2个参数".to_string());
                    }
                    Ok(match (arg_values[0], arg_values[1]) {
                        (StaticValue::ConstNum(a), StaticValue::ConstNum(b)) => {
                            eval_const_binary(&BinaryOp::Div, a, b)
                        }
                        (StaticValue::Series, _) | (_, StaticValue::Series) => StaticValue::Series,
                        _ => StaticValue::Scalar,
                    })
                }
                ExpressionFunction::Ma
                | ExpressionFunction::Hhv
                | ExpressionFunction::Llv
                | ExpressionFunction::Sum
                | ExpressionFunction::Std
                | ExpressionFunction::Ema
                | ExpressionFunction::Grank
                | ExpressionFunction::Lrank
                | ExpressionFunction::Count
                | ExpressionFunction::Exist
                | ExpressionFunction::Ref => {
                    if arg_values.len() != 2 {
                        return Err(format!("{canonical}需要2个参数"));
                    }
                    require_scalar_arg(canonical, 2, arg_values[1])?;
                    Ok(StaticValue::Series)
                }
                ExpressionFunction::Last => {
                    if arg_values.len() != 2 {
                        return Err("LAST需要2个参数".to_string());
                    }
                    require_scalar_arg(canonical, 2, arg_values[1])?;
                    Ok(StaticValue::Scalar)
                }
                ExpressionFunction::MddRet => {
                    if arg_values.len() != 2 {
                        return Err("MDD_RET需要2个参数：日收益百分比、窗口长度".to_string());
                    }
                    require_positive_int_arg(
                        canonical,
                        2,
                        arg_values[1],
                        "MDD_RET窗口长度应为正整数常量",
                    )?;
                    Ok(StaticValue::Series)
                }
                ExpressionFunction::Delta
                | ExpressionFunction::Deriv
                | ExpressionFunction::Deriv2 => {
                    if arg_values.len() != 2 {
                        return Err(format!("{canonical}需要2个参数"));
                    }
                    require_positive_int_arg(
                        canonical,
                        2,
                        arg_values[1],
                        &format!("{canonical}步长必须是正整数常量"),
                    )?;
                    Ok(StaticValue::Series)
                }
                ExpressionFunction::Slope | ExpressionFunction::Integral => {
                    if arg_values.len() != 2 {
                        return Err(format!("{canonical}需要2个参数"));
                    }
                    require_positive_int_arg(
                        canonical,
                        2,
                        arg_values[1],
                        &format!("{canonical}窗口长度必须是大于等于2的整数常量"),
                    )?;
                    if let StaticValue::ConstNum(n) = arg_values[1]
                        && n < 2.0 - EPS
                    {
                        return Err(format!("{canonical}窗口长度必须大于等于2"));
                    }
                    Ok(StaticValue::Series)
                }
                ExpressionFunction::AllSum
                | ExpressionFunction::AllMean
                | ExpressionFunction::AllStd
                | ExpressionFunction::AllMedian
                | ExpressionFunction::AllMin
                | ExpressionFunction::AllMax
                | ExpressionFunction::AllKurt => {
                    if !(1..=2).contains(&arg_values.len()) {
                        return Err(format!("{canonical}需要1或2个参数"));
                    }
                    Ok(StaticValue::Scalar)
                }
                ExpressionFunction::AllCount => {
                    if arg_values.len() != 1 {
                        return Err("ALL_COUNT需要1个参数".to_string());
                    }
                    Ok(StaticValue::Scalar)
                }
                ExpressionFunction::AllCorr => {
                    if !(2..=3).contains(&arg_values.len()) {
                        return Err("ALL_CORR需要2或3个参数".to_string());
                    }
                    Ok(StaticValue::Scalar)
                }
                ExpressionFunction::DayFirst | ExpressionFunction::DayLast => {
                    if !(1..=2).contains(&arg_values.len()) {
                        return Err(format!("{canonical}需要1或2个参数"));
                    }
                    Ok(StaticValue::Series)
                }
                ExpressionFunction::If => {
                    if arg_values.len() != 3 {
                        return Err("IF需要3个参数".to_string());
                    }
                    Ok(StaticValue::Series)
                }
                ExpressionFunction::Sma => {
                    if arg_values.len() != 3 {
                        return Err("SMA需要3个参数".to_string());
                    }
                    require_scalar_arg(canonical, 2, arg_values[1])?;
                    require_scalar_arg(canonical, 3, arg_values[2])?;
                    Ok(StaticValue::Series)
                }
                ExpressionFunction::Get => {
                    if arg_values.len() != 3 {
                        return Err("GET需要3个参数".to_string());
                    }
                    require_scalar_arg(canonical, 3, arg_values[2])?;
                    Ok(StaticValue::Series)
                }
                ExpressionFunction::Refd
                | ExpressionFunction::Hhvd
                | ExpressionFunction::Llvd
                | ExpressionFunction::Mad
                | ExpressionFunction::Sumd
                | ExpressionFunction::Stdd
                | ExpressionFunction::Grankd
                | ExpressionFunction::Lrankd
                | ExpressionFunction::Countd
                | ExpressionFunction::Existd => {
                    if arg_values.len() != 3 {
                        return Err(format!("{canonical}需要3个参数"));
                    }
                    require_positive_int_arg(
                        canonical,
                        3,
                        arg_values[2],
                        &format!("{canonical}动态周期上限必须是正整数"),
                    )?;
                    Ok(StaticValue::Series)
                }
                ExpressionFunction::Rsv => {
                    if arg_values.len() != 4 {
                        return Err("RSV需要4个参数".to_string());
                    }
                    require_scalar_arg(canonical, 4, arg_values[3])?;
                    Ok(StaticValue::Series)
                }
                ExpressionFunction::Gtopcount | ExpressionFunction::Ltopcount => {
                    if arg_values.len() != 4 {
                        return Err(format!("{canonical}需要4个参数"));
                    }
                    require_scalar_arg(canonical, 3, arg_values[2])?;
                    require_scalar_arg(canonical, 4, arg_values[3])?;
                    Ok(StaticValue::Series)
                }
                ExpressionFunction::Getd => {
                    if arg_values.len() != 4 {
                        return Err("GETD需要4个参数".to_string());
                    }
                    require_positive_int_arg(
                        canonical,
                        4,
                        arg_values[3],
                        "GETD动态周期上限必须是正整数",
                    )?;
                    Ok(StaticValue::Series)
                }
                ExpressionFunction::Rsvd => {
                    if arg_values.len() != 5 {
                        return Err("RSVD需要5个参数".to_string());
                    }
                    require_positive_int_arg(
                        canonical,
                        5,
                        arg_values[4],
                        "RSVD动态周期上限必须是正整数",
                    )?;
                    Ok(StaticValue::Series)
                }
                ExpressionFunction::Gtopcountd | ExpressionFunction::Ltopcountd => {
                    if arg_values.len() != 5 {
                        return Err(format!("{canonical}需要5个参数"));
                    }
                    require_scalar_arg(canonical, 4, arg_values[3])?;
                    require_positive_int_arg(
                        canonical,
                        5,
                        arg_values[4],
                        &format!("{canonical}动态周期上限必须是正整数"),
                    )?;
                    Ok(StaticValue::Series)
                }
                ExpressionFunction::CsGroupRank => {
                    if arg_values.len() != 3 {
                        return Err(
                            "CS_GROUP_RANK需要3个参数：组统计值、纳入条件、分组键".to_string()
                        );
                    }
                    Ok(StaticValue::Series)
                }
                ExpressionFunction::CsMean
                | ExpressionFunction::CsSum
                | ExpressionFunction::CsCount
                | ExpressionFunction::CsMin
                | ExpressionFunction::CsMax
                | ExpressionFunction::CsMedian
                | ExpressionFunction::CsStd
                | ExpressionFunction::CsVar
                | ExpressionFunction::CsRank
                | ExpressionFunction::CsZscore => {
                    if !(1..=3).contains(&arg_values.len()) {
                        return Err(format!(
                            "{canonical}需要1至3个参数：数据、可选筛选、可选分组"
                        ));
                    }
                    Ok(StaticValue::Series)
                }
                ExpressionFunction::CsCorr
                | ExpressionFunction::CsSpearman
                | ExpressionFunction::CsWmean => {
                    if !(2..=4).contains(&arg_values.len()) {
                        return Err(format!(
                            "{canonical}需要2至4个参数：数据对、可选筛选、可选分组"
                        ));
                    }
                    Ok(StaticValue::Series)
                }
                ExpressionFunction::CsQuantile | ExpressionFunction::CsTopshare => {
                    if !(2..=4).contains(&arg_values.len()) {
                        return Err(format!(
                            "{canonical}需要2至4个参数：数据、分位/比例、可选筛选、可选分组"
                        ));
                    }
                    require_scalar_arg(canonical, 2, arg_values[1])?;
                    if let StaticValue::ConstNum(q) = arg_values[1] {
                        if !q.is_finite() || !(0.0..=1.0).contains(&q) {
                            return Err(format!("{canonical}第2个参数必须是[0,1]内常数"));
                        }
                    }
                    Ok(StaticValue::Series)
                }
            }
        }
    }
}

/// Identifiers read before an assignment in this program supplies their value.
pub fn expression_input_identifiers(stmts: &Stmts) -> HashSet<String> {
    let mut locals = HashSet::new();
    let mut identifiers = HashSet::new();
    for stmt in &stmts.item {
        match stmt {
            Stmt::Assign { name, value } => {
                collect_expr_identifiers(value, &locals, &mut identifiers);
                locals.insert(name.clone());
            }
            Stmt::Expr(expr) => collect_expr_identifiers(expr, &locals, &mut identifiers),
        }
    }
    identifiers
}

fn collect_expr_identifiers(
    expr: &Expr,
    locals: &HashSet<String>,
    identifiers: &mut HashSet<String>,
) {
    match expr {
        Expr::Number(_) => {}
        Expr::Ident(name) => {
            if !locals.contains(name) {
                identifiers.insert(name.clone());
            }
        }
        Expr::Call { args, .. } => {
            for arg in args {
                collect_expr_identifiers(arg, locals, identifiers);
            }
        }
        Expr::Unary { rhs, .. } => collect_expr_identifiers(rhs, locals, identifiers),
        Expr::Binary { lhs, rhs, .. } => {
            collect_expr_identifiers(lhs, locals, identifiers);
            collect_expr_identifiers(rhs, locals, identifiers);
        }
    }
}

pub fn validate_expression_functions(stmts: &Stmts) -> Result<(), String> {
    if let Some(name) = first_unsupported_expression_function(stmts) {
        return Err(format!("表达式引用未知函数: {name}"));
    }
    Ok(())
}

pub fn first_unsupported_expression_function(stmts: &Stmts) -> Option<&str> {
    for stmt in &stmts.item {
        let unsupported = match stmt {
            Stmt::Assign { value, .. } => first_unsupported_expr_function(value),
            Stmt::Expr(expr) => first_unsupported_expr_function(expr),
        };
        if unsupported.is_some() {
            return unsupported;
        }
    }
    None
}

fn first_unsupported_expr_function(expr: &Expr) -> Option<&str> {
    match expr {
        Expr::Number(_) | Expr::Ident(_) => None,
        Expr::Call { name, args } => {
            if !is_supported_expression_function(name) {
                return Some(name);
            }
            for arg in args {
                if let Some(name) = first_unsupported_expr_function(arg) {
                    return Some(name);
                }
            }
            None
        }
        Expr::Unary { rhs, .. } => first_unsupported_expr_function(rhs),
        Expr::Binary { lhs, rhs, .. } => {
            first_unsupported_expr_function(lhs).or_else(|| first_unsupported_expr_function(rhs))
        }
    }
}

pub fn estimate_expression_warmup(stmts: &Stmts) -> Result<usize, String> {
    let mut locals = HashMap::new();
    let mut consts: HashMap<String, usize> = HashMap::new();
    let mut expression_need = 0usize;

    for stmt in &stmts.item {
        match stmt {
            Stmt::Assign { name, value } => match value.clone() {
                Expr::Number(value) => {
                    if !value.is_finite() || value < 0.0 {
                        return Err("表达式常量赋值结果不能为负数或非有限值".to_string());
                    }
                    locals.remove(name);
                    consts.insert(name.clone(), value as usize);
                }
                Expr::Binary { op, lhs, rhs } => {
                    if let Some(value) = eval_binary_for_warmup(&op, &lhs, &rhs, &consts)? {
                        locals.remove(name);
                        consts.insert(name.clone(), value as usize);
                    } else {
                        let need =
                            impl_expr_warmup(Expr::Binary { op, lhs, rhs }, &locals, &consts)?;
                        consts.remove(name);
                        locals.insert(name.clone(), need);
                    }
                }
                other => {
                    let need = impl_expr_warmup(other, &locals, &consts)?;
                    consts.remove(name);
                    locals.insert(name.clone(), need);
                }
            },
            Stmt::Expr(expr) => {
                expression_need =
                    expression_need.max(impl_expr_warmup(expr.clone(), &locals, &consts)?);
            }
        }
    }

    // eval_program also returns the value of a final assignment.
    if let Some(Stmt::Assign { name, .. }) = stmts.item.last() {
        expression_need = expression_need.max(locals.get(name).copied().unwrap_or(0));
    }

    Ok(expression_need)
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use super::{
        ExpressionValidationOptions, estimate_expression_warmup, parse_expression_program,
        validate_expression_functions, validate_expression_str,
    };
    use crate::expr::parser::{Expr, Stmt, Stmts};

    #[test]
    fn estimates_assignments_and_reassignments_consistently() {
        let program = parse_expression_program(
            "N := 5; X := MA(C, N); N := REF(C, 2); X := REF(X, 1); X > N",
        )
        .expect("expression should parse");
        assert_eq!(estimate_expression_warmup(&program), Ok(5));

        let program = parse_expression_program("N := 5; X := MA(C, N); X := REF(X, 1)")
            .expect("assignment output should parse");
        assert_eq!(estimate_expression_warmup(&program), Ok(5));
    }

    #[test]
    fn rejects_unknown_functions_and_non_finite_constant_assignments() {
        let program = parse_expression_program("UNKNOWN(C, 5) > 0")
            .expect("unknown calls are syntactically valid");
        assert!(validate_expression_functions(&program).is_err());

        let non_finite = Stmts {
            item: vec![
                Stmt::Assign {
                    name: "N".to_string(),
                    value: Expr::Number(f64::INFINITY),
                },
                Stmt::Expr(Expr::Ident("N".to_string())),
            ],
        };
        assert!(estimate_expression_warmup(&non_finite).is_err());
    }

    #[test]
    fn validates_allowed_fields_case_sensitivity_and_index_rules() {
        let allowed = HashSet::from(["C".to_string(), "V".to_string()]);
        let suffixes = HashSet::from(["C".to_string(), "MA5".to_string()]);
        let opts = ExpressionValidationOptions {
            allowed_fields: Some(&allowed),
            index_prefixes: &["I", "I300"],
            allowed_index_suffixes: Some(&suffixes),
            foreign_field_hints: &[("SCORE", "评分阶段")],
            check_warmup: true,
            ..Default::default()
        };

        let (_, summary) =
            validate_expression_str("X := MA(C, 5); X > I_C AND I300_MA5 > 0 AND I > 0", &opts)
                .expect("valid fields and index shorthands should pass");
        assert_eq!(summary.warmup, 4);
        assert!(summary.inputs.contains("C"));
        assert!(summary.inputs.contains("I_C"));
        assert!(!summary.inputs.contains("X"));

        for invalid in [
            "",
            "   ",
            "c > 0",
            "UNKNOWN_COL > 0",
            "SCORE > 0",
            "I_UNKNOWN > 0",
            "I999_C > 0",
        ] {
            assert!(
                validate_expression_str(invalid, &opts).is_err(),
                "expected rejection for: {invalid}"
            );
        }
    }

    #[test]
    fn gates_cross_section_last_arity_and_quantile_bounds() {
        let base = ExpressionValidationOptions::default();
        assert!(validate_expression_str("CS_MEAN(C)", &base).is_err());
        assert!(validate_expression_str("LAST(C, 0)", &base).is_err());

        let cs_opts = ExpressionValidationOptions {
            allow_cross_section: true,
            allow_last: true,
            ..Default::default()
        };
        assert!(validate_expression_str("CS_MEAN(C)", &cs_opts).is_ok());
        assert!(validate_expression_str("LAST(C, 0)", &cs_opts).is_ok());
        assert!(validate_expression_str("CS_QUANTILE(C, 0.5)", &cs_opts).is_ok());
        assert!(validate_expression_str("CS_QUANTILE(C, 0)", &cs_opts).is_ok());
        assert!(validate_expression_str("CS_QUANTILE(C, 1)", &cs_opts).is_ok());

        for invalid in [
            "MA(C)",
            "MA(C, 5, 1)",
            "MA(C, C)",
            "IF(C > 0, 1)",
            "NULL(1)",
            "CS_QUANTILE(C, -0.1)",
            "CS_QUANTILE(C, 1.1)",
            "CS_QUANTILE(C, C)",
        ] {
            assert!(
                validate_expression_str(invalid, &cs_opts).is_err(),
                "expected rejection for: {invalid}"
            );
        }
    }
}
