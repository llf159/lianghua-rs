use crate::data::cyq_chen::{
    ChenChipConfig, ChipChangeConfig, ChipDirection, CompiledChipCachedExpr,
    CompiledChipChangeConfig, CompiledChipChangeStrategy,
};

use crate::data::RuntimeKeyCollectOptions;
use crate::data::chip_change_rule_path;
use crate::data::collect_assigned_names_from_expr_program;
use crate::data::collect_runtime_keys_from_expr_programs;
use crate::expr::parser::Expr;
use crate::expr::parser::Stmt;
use crate::expr::parser::Stmts;
use crate::expr::validation::estimate_expression_warmup;
use crate::expr::validation::parse_expression_program;
use crate::expr::validation::validate_expression_functions;
use std::collections::HashMap;
use std::collections::HashSet;
impl CompiledChipChangeConfig {
    pub(super) fn sell_uses_point_rates_for_span(
        &self,
        input_days: usize,
        processed_days: usize,
    ) -> bool {
        // Long replays amortize vector evaluation; short continuations avoid constructing
        // bucket history for input days that will not actually advance inventory.
        self.sell_uses_point_rates && processed_days.saturating_mul(4) <= input_days
    }
}

impl ChipChangeConfig {
    pub fn load(source_dir: &str) -> Result<Self, String> {
        let path = chip_change_rule_path(source_dir);
        let text = std::fs::read_to_string(&path).map_err(|error| {
            format!(
                "筹码变化策略文件不存在或不可读: path={}, err={error}",
                path.display()
            )
        })?;
        Self::from_toml_str(&text)
    }

    pub fn from_toml_str(text: &str) -> Result<Self, String> {
        let mut config: ChipChangeConfig =
            toml::from_str(text).map_err(|error| format!("筹码变化策略文件格式错误: {error}"))?;
        config.normalize_and_validate()?;
        Ok(config)
    }

    pub fn compile(&self) -> Result<CompiledChipChangeConfig, String> {
        self.validate()?;

        let age_names = super::ages::age_runtime_keys();
        let age_refs = age_names.iter().map(String::as_str).collect::<Vec<_>>();
        let mut strategies = Vec::with_capacity(self.strategy.len());
        let events = self
            .strategy
            .iter()
            .enumerate()
            .map(|(index, strategy)| {
                strategy
                    .event
                    .as_ref()
                    .map(|event| event.compile(index))
                    .transpose()
            })
            .collect::<Result<Vec<_>, _>>()?;
        for (index, strategy) in self.strategy.iter().enumerate() {
            let n = index + 1;
            let when_ast = parse_strategy_expression(&strategy.when, n, &strategy.name)?;
            let event_key = strategy
                .event
                .as_ref()
                .map(|_| format!("__CYQ_EVENT_{index}"));
            let direction = strategy.direction;
            if direction == ChipDirection::Buy
                && program_depends_on_runtime_keys(
                    &when_ast,
                    &age_refs
                        .iter()
                        .copied()
                        .filter(|key| key.starts_with("BUCKET_"))
                        .collect::<Vec<_>>(),
                )
            {
                return Err(format!(
                    "筹码规则 {}：BUCKET_年龄仅供卖方当前成本桶使用，买方使用MAIN_AGE_/RETAIL_AGE_",
                    strategy.name
                ));
            }
            let mut age_locals = HashMap::new();
            for stmt in &when_ast.item {
                let expr = match stmt {
                    Stmt::Assign { value, .. } => value,
                    Stmt::Expr(expr) => expr,
                };
                validate_age_expression(expr, &age_locals, &age_refs)?;
                if let Stmt::Assign { name, value } = stmt {
                    age_locals.insert(
                        name.clone(),
                        expr_depends_on_dynamic(value, &age_locals, &age_refs),
                    );
                }
            }
            let (mut optimized_when_ast, mut cached_exprs) =
                (|program: &Stmts,
                  direction: ChipDirection,
                  strategy_index: usize|
                 -> (Stmts, Vec<CompiledChipCachedExpr>) {
                    let dynamic_runtime_keys = [
                        match direction {
                            ChipDirection::Buy => {
                                (["MAIN_CHIP_RATIO", "MAIN_CHIP_TOTAL", "RETAIL_CHIP_TOTAL"])
                                    .as_slice()
                            }
                            ChipDirection::Sell => ([
                                "RATEO",
                                "RATEH",
                                "RATEL",
                                "RATEC",
                                "MAIN_CHIP_RATIO",
                                "MAIN_CHIP_TOTAL",
                                "RETAIL_CHIP_TOTAL",
                            ])
                            .as_slice(),
                        },
                        age_refs.as_slice(),
                    ]
                    .concat();
                    let dynamic_runtime_keys = dynamic_runtime_keys.as_slice();
                    let mut local_dynamic = HashMap::<String, bool>::new();
                    let mut static_prefix = Vec::<Stmt>::new();
                    let mut cached_exprs = Vec::<CompiledChipCachedExpr>::new();
                    let mut optimized_items = Vec::with_capacity(program.item.len());

                    for stmt in &program.item {
                        match stmt {
                            Stmt::Assign { name, value } => {
                                let is_dynamic = expr_depends_on_dynamic(
                                    value,
                                    &local_dynamic,
                                    dynamic_runtime_keys,
                                );
                                let optimized_value = optimize_strategy_expr(
                                    value,
                                    &local_dynamic,
                                    dynamic_runtime_keys,
                                    &static_prefix,
                                    strategy_index,
                                    &mut cached_exprs,
                                );
                                optimized_items.push(Stmt::Assign {
                                    name: name.clone(),
                                    value: optimized_value,
                                });
                                local_dynamic.insert(name.clone(), is_dynamic);
                                if !is_dynamic {
                                    static_prefix.push(stmt.clone());
                                }
                            }
                            Stmt::Expr(expr) => {
                                optimized_items.push(Stmt::Expr(optimize_strategy_expr(
                                    expr,
                                    &local_dynamic,
                                    dynamic_runtime_keys,
                                    &static_prefix,
                                    strategy_index,
                                    &mut cached_exprs,
                                )));
                            }
                        }
                    }

                    (
                        Stmts {
                            item: optimized_items,
                        },
                        cached_exprs,
                    )
                })(&when_ast, direction, index);
            let sell_uses_bucket_state = direction == ChipDirection::Sell
                && program_depends_on_runtime_keys(
                    &when_ast,
                    &[
                        &[
                            "RATEO",
                            "RATEH",
                            "RATEL",
                            "RATEC",
                            "MAIN_CHIP_RATIO",
                            "MAIN_CHIP_TOTAL",
                            "RETAIL_CHIP_TOTAL",
                        ][..],
                        age_refs.as_slice(),
                    ]
                    .concat(),
                );
            // Buy RATEs describe new participants, so they are stock-only inputs.
            let stock_only = match direction {
                ChipDirection::Sell => !sell_uses_bucket_state,
                ChipDirection::Buy => !program_depends_on_runtime_keys(
                    &when_ast,
                    &[
                        &["MAIN_CHIP_RATIO", "MAIN_CHIP_TOTAL", "RETAIL_CHIP_TOTAL"][..],
                        age_refs.as_slice(),
                    ]
                    .concat(),
                ),
            };
            if stock_only {
                let key = format!("__CYQ_CHEN_STOCK_RULE_{index}");
                cached_exprs = vec![CompiledChipCachedExpr {
                    key: key.clone(),
                    reuse_key: None,
                    program: when_ast.clone(),
                    assigned_names: collect_assigned_names_from_expr_program(&when_ast),
                }];
                optimized_when_ast = Stmts {
                    item: vec![Stmt::Expr(Expr::Ident(key))],
                };
            }
            let assigned_names = collect_assigned_names_from_expr_program(&optimized_when_ast);
            let sell_uses_dynamic_state = direction == ChipDirection::Sell
                && (event_key.is_some()
                    || program_depends_on_runtime_keys(
                        &when_ast,
                        &[
                            &["MAIN_CHIP_RATIO", "MAIN_CHIP_TOTAL", "RETAIL_CHIP_TOTAL"][..],
                            age_refs.as_slice(),
                        ]
                        .concat(),
                    ));
            strategies.push(CompiledChipChangeStrategy {
                event_key,
                event: strategy.event.clone(),
                name: strategy.name.trim().to_string(),
                holder: strategy.holder,
                direction,
                when: strategy.when.trim().to_string(),
                value: strategy.effect_value()?,
                effect: strategy.effect,
                market_response: strategy.market_response,
                response_target: Some(strategy.target()),
                when_ast,
                optimized_when_ast,
                cached_exprs,
                assigned_names,
                sell_uses_bucket_state,
                sell_uses_dynamic_state,
            });
        }

        // Compare programs once at compilation, not once per stock.
        let mut shared: Vec<(ChipDirection, Stmts, String)> = Vec::new();
        for strategy in &mut strategies {
            for cached in &mut strategy.cached_exprs {
                if let Some((_, _, key)) = shared.iter().find(|(direction, program, _)| {
                    *direction == strategy.direction && program.item == cached.program.item
                }) {
                    cached.reuse_key = Some(key.clone());
                } else {
                    shared.push((
                        strategy.direction,
                        cached.program.clone(),
                        cached.key.clone(),
                    ));
                }
            }
        }

        let buy_rate_fields = ["RATEO", "RATEH", "RATEL", "RATEC"].map(|key| {
            strategies.iter().any(|strategy| {
                strategy.direction == ChipDirection::Buy
                    && program_depends_on_runtime_keys(&strategy.when_ast, &[key])
            })
        });
        let sell_rate_fields = ["RATEO", "RATEH", "RATEL", "RATEC"].map(|key| {
            strategies.iter().any(|strategy| {
                strategy.direction == ChipDirection::Sell
                    && program_depends_on_runtime_keys(&strategy.when_ast, &[key])
            })
        });
        let sell_uses_main_ratio_history = strategies.iter().any(|strategy| {
            strategy.direction == ChipDirection::Sell
                && ["MAIN_CHIP_RATIO", "main_chip_ratio"]
                    .iter()
                    .any(|key| crate::data::expr_program_uses_runtime_key(&strategy.when_ast, key))
        });
        let age_keys = age_names
            .into_iter()
            .filter(|key| {
                strategies.iter().any(|strategy| {
                    crate::data::expr_program_uses_runtime_key(&strategy.when_ast, key)
                        || crate::data::expr_program_uses_runtime_key(
                            &strategy.when_ast,
                            &key.to_ascii_lowercase(),
                        )
                })
            })
            .collect::<Vec<_>>();
        let sell_uses_bucket_dynamic_state = strategies
            .iter()
            .any(|strategy| strategy.sell_uses_dynamic_state);
        let sell_uses_point_rates = !sell_uses_bucket_dynamic_state
            && strategies
                .iter()
                .filter(|strategy| strategy.direction == ChipDirection::Sell)
                .all(|strategy| {
                    strategy.optimized_when_ast.item.iter().all(|stmt| {
                        expr_supports_point_evaluation(match stmt {
                            Stmt::Assign { value, .. } => value,
                            Stmt::Expr(expr) => expr,
                        })
                    })
                });
        Ok(CompiledChipChangeConfig {
            version: self.version,
            sell_fallback: self.sell_fallback,
            events,
            independent_buy: self.independent_buy,
            strategies,
            sell_rate_fields,
            buy_rate_fields,
            age_keys,
            sell_uses_point_rates,
            sell_uses_main_ratio_history,
            sell_uses_bucket_dynamic_state,
        })
    }

    fn normalize_and_validate(&mut self) -> Result<(), String> {
        for strategy in &mut self.strategy {
            strategy.name = strategy.name.trim().to_string();
            strategy.when = strategy.when.trim().to_string();
        }
        self.validate()
    }

    fn validate(&self) -> Result<(), String> {
        if self.version != 4 {
            return Err(format!(
                "筹码生成仅支持新协议V4，旧策略不可使用；当前版本为 {}",
                self.version
            ));
        }
        let model = self
            .independent_buy
            .ok_or("V4必须显式配置independent_buy")?;
        if !model.positive_strength.is_finite()
            || !(0.0..=1.0).contains(&model.positive_strength)
            || !model.negative_strength.is_finite()
            || !(0.0..=1.0).contains(&model.negative_strength)
            || !model.initial_main_pct.is_finite()
            || !(0.0..=100.0).contains(&model.initial_main_pct)
        {
            return Err("正负承接力度须在0—1，初始主力占比须在0—100".into());
        }
        if let Some(response) = model.positive_market_response {
            response.validate()?;
        }
        for (index, strategy) in self.strategy.iter().enumerate() {
            let value = strategy.effect_value()?;
            if strategy.name.trim().is_empty() || strategy.when.trim().is_empty() {
                return Err("规则名称和条件不能为空".into());
            }
            if strategy.name.trim().starts_with("RESEARCH_") {
                return Err("研究标记规则不能导入生产".into());
            }
            parse_strategy_expression(&strategy.when, index + 1, &strategy.name)?;
            if strategy.target() == super::ChipMarketTarget::NegativeEvidenceCeiling
                && (value >= 0.0 || strategy.market_response.is_some())
            {
                return Err("负证据上限必须为固定负值，不能叠加市场响应".into());
            }
            if let Some(response) = strategy.market_response {
                if strategy.direction != ChipDirection::Buy {
                    return Err("市场响应仅支持主力买方规则".into());
                }
                response.validate()?;
            }
            if let Some(event) = &strategy.event {
                event.compile(index)?;
            }
        }
        Ok(())
    }
}

pub(super) fn round_ratio(value: f64) -> f64 {
    (value * 1_000_000_000.0).round() / 1_000_000_000.0
}

pub fn load_compiled_chip_change_config(
    source_dir: &str,
) -> Result<CompiledChipChangeConfig, String> {
    ChipChangeConfig::load(source_dir)?.compile()
}

pub fn collect_chen_chip_runtime_keys(chip_config: &CompiledChipChangeConfig) -> HashSet<String> {
    let mut programs = chip_config
        .strategies
        .iter()
        .map(|strategy| &strategy.when_ast)
        .collect::<Vec<_>>();

    for (_, program) in chip_config.events.iter().flatten() {
        programs.extend(program.expressions().into_iter().map(|expr| expr.program()));
    }
    let age_names = super::ages::age_runtime_keys();
    let mut keys = collect_runtime_keys_from_expr_programs(
        &programs,
        RuntimeKeyCollectOptions {
            always_keys: &(["O", "H", "L", "C", "TOR"]),
            injected_keys: &[
                &[
                    "RATEO",
                    "RATEH",
                    "RATEL",
                    "RATEC",
                    "MAIN_CHIP_RATIO",
                    "MAIN_CHIP_TOTAL",
                    "RETAIL_CHIP_TOTAL",
                    "ZHANG",
                    "TOTAL_MV_YI",
                ][..],
                age_names
                    .iter()
                    .map(String::as_str)
                    .collect::<Vec<_>>()
                    .as_slice(),
            ]
            .concat(),
            aliases: &[],
        },
    );
    for strategy in &chip_config.strategies {
        if let Some(key) = &strategy.event_key {
            keys.remove(key);
        }
    }
    for (_, program) in chip_config.events.iter().flatten() {
        for key in &program.context {
            keys.remove(key);
        }
    }
    for response in chip_config
        .strategies
        .iter()
        .filter_map(|strategy| strategy.market_response)
        .chain(
            chip_config
                .independent_buy
                .and_then(|model| model.positive_market_response),
        )
    {
        keys.insert(response.runtime_key().to_string());
    }
    keys
}

pub fn estimate_chen_chip_expression_warmup(
    chip_config: &CompiledChipChangeConfig,
) -> Result<usize, String> {
    let mut max_warmup = 0usize;

    for strategy in &chip_config.strategies {
        max_warmup = max_warmup.max(estimate_expression_warmup(&strategy.when_ast)?);
    }

    for (_, program) in chip_config.events.iter().flatten() {
        for expression in program.expressions() {
            max_warmup = max_warmup.max(estimate_expression_warmup(expression.program())?);
        }
    }
    Ok(max_warmup)
}

pub(super) fn parse_strategy_expression(
    expression: &str,
    strategy_index: usize,
    strategy_name: &str,
) -> Result<Stmts, String> {
    let program = parse_expression_program(expression).map_err(|error| {
        format!(
            "第{strategy_index}个strategy({strategy_name})表达式解析错误在{}:{}",
            error.idx, error.msg
        )
    })?;
    validate_expression_functions(&program)
        .map_err(|error| format!("第{strategy_index}个strategy({strategy_name}){error}"))?;
    Ok(program)
}

pub(super) fn optimize_strategy_expr(
    expr: &Expr,
    local_dynamic: &HashMap<String, bool>,
    dynamic_runtime_keys: &[&str],
    static_prefix: &[Stmt],
    strategy_index: usize,
    cached_exprs: &mut Vec<CompiledChipCachedExpr>,
) -> Expr {
    if expr_contains_call(expr)
        && !expr_depends_on_dynamic(expr, local_dynamic, dynamic_runtime_keys)
    {
        let cache_index = cached_exprs.len();
        let key = format!("__CYQ_CHEN_CACHE_{strategy_index}_{cache_index}");
        let mut items = Vec::with_capacity(static_prefix.len() + 1);
        items.extend_from_slice(static_prefix);
        items.push(Stmt::Expr(expr.clone()));
        let program = Stmts { item: items };
        let assigned_names = collect_assigned_names_from_expr_program(&program);
        cached_exprs.push(CompiledChipCachedExpr {
            key: key.clone(),
            reuse_key: None,
            program,
            assigned_names,
        });
        return Expr::Ident(key);
    }

    match expr {
        Expr::Number(_) | Expr::Ident(_) => expr.clone(),
        Expr::Call { name, args } => Expr::Call {
            name: name.clone(),
            args: args
                .iter()
                .map(|arg| {
                    optimize_strategy_expr(
                        arg,
                        local_dynamic,
                        dynamic_runtime_keys,
                        static_prefix,
                        strategy_index,
                        cached_exprs,
                    )
                })
                .collect(),
        },
        Expr::Unary { op, rhs } => Expr::Unary {
            op: op.clone(),
            rhs: Box::new(optimize_strategy_expr(
                rhs,
                local_dynamic,
                dynamic_runtime_keys,
                static_prefix,
                strategy_index,
                cached_exprs,
            )),
        },
        Expr::Binary { op, lhs, rhs } => Expr::Binary {
            op: op.clone(),
            lhs: Box::new(optimize_strategy_expr(
                lhs,
                local_dynamic,
                dynamic_runtime_keys,
                static_prefix,
                strategy_index,
                cached_exprs,
            )),
            rhs: Box::new(optimize_strategy_expr(
                rhs,
                local_dynamic,
                dynamic_runtime_keys,
                static_prefix,
                strategy_index,
                cached_exprs,
            )),
        },
    }
}

pub(super) fn expr_contains_call(expr: &Expr) -> bool {
    match expr {
        Expr::Call { .. } => true,
        Expr::Unary { rhs, .. } => expr_contains_call(rhs),
        Expr::Binary { lhs, rhs, .. } => expr_contains_call(lhs) || expr_contains_call(rhs),
        Expr::Number(_) | Expr::Ident(_) => false,
    }
}

pub(super) fn expr_depends_on_dynamic(
    expr: &Expr,
    local_dynamic: &HashMap<String, bool>,
    dynamic_runtime_keys: &[&str],
) -> bool {
    match expr {
        Expr::Number(_) => false,
        Expr::Ident(name) => local_dynamic.get(name).copied().unwrap_or_else(|| {
            let runtime_key = name.to_ascii_uppercase();
            dynamic_runtime_keys.contains(&runtime_key.as_str())
        }),
        Expr::Call { args, .. } => args
            .iter()
            .any(|arg| expr_depends_on_dynamic(arg, local_dynamic, dynamic_runtime_keys)),
        Expr::Unary { rhs, .. } => {
            expr_depends_on_dynamic(rhs, local_dynamic, dynamic_runtime_keys)
        }
        Expr::Binary { lhs, rhs, .. } => {
            expr_depends_on_dynamic(lhs, local_dynamic, dynamic_runtime_keys)
                || expr_depends_on_dynamic(rhs, local_dynamic, dynamic_runtime_keys)
        }
    }
}

fn program_depends_on_runtime_keys(program: &Stmts, runtime_keys: &[&str]) -> bool {
    let mut locals = HashMap::new();
    for stmt in &program.item {
        let (name, expr) = match stmt {
            Stmt::Assign { name, value } => (Some(name), value),
            Stmt::Expr(expr) => (None, expr),
        };
        let dependent = expr_depends_on_dynamic(expr, &locals, runtime_keys);
        if dependent {
            return true;
        }
        if let Some(name) = name {
            locals.insert(name.clone(), false);
        }
    }
    false
}

fn validate_age_expression(
    expr: &Expr,
    locals: &HashMap<String, bool>,
    keys: &[&str],
) -> Result<(), String> {
    match expr {
        Expr::Call { name, args } => {
            if expr_depends_on_dynamic(expr, locals, keys)
                && !matches!(
                    name.to_ascii_uppercase().as_str(),
                    "ABS"
                        | "MIN"
                        | "MAX"
                        | "IF"
                        | "ISVALID"
                        | "DIV"
                        | "NULL"
                        | "EXP"
                        | "LN"
                        | "LOG"
                        | "SQRT"
                        | "POW"
                )
            {
                return Err(format!(
                    "持有人年龄是当前交易前状态，不能使用{name}时序调用；请直接使用年龄分档条件"
                ));
            }
            for arg in args {
                validate_age_expression(arg, locals, keys)?;
            }
        }
        Expr::Unary { rhs, .. } => validate_age_expression(rhs, locals, keys)?,
        Expr::Binary { lhs, rhs, .. } => {
            validate_age_expression(lhs, locals, keys)?;
            validate_age_expression(rhs, locals, keys)?;
        }
        _ => {}
    }
    Ok(())
}

fn expr_supports_point_evaluation(expr: &Expr) -> bool {
    match expr {
        Expr::Call { name, args } => {
            matches!(name.to_ascii_uppercase().as_str(), "ABS" | "MIN" | "MAX")
                && args.iter().all(expr_supports_point_evaluation)
        }
        Expr::Unary { rhs, .. } => expr_supports_point_evaluation(rhs),
        Expr::Binary { lhs, rhs, .. } => {
            expr_supports_point_evaluation(lhs) && expr_supports_point_evaluation(rhs)
        }
        Expr::Number(_) | Expr::Ident(_) => true,
    }
}

pub(super) fn validate_compute_config(config: ChenChipConfig) -> Result<(), String> {
    if !config.bucket_pct.is_finite() || config.bucket_pct <= 0.0 {
        return Err("bucket_pct必须是有限正数".to_string());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use crate::data::cyq_chen::ChenChipConfig;
    use crate::data::cyq_chen::ChipChangeConfig;
    use crate::data::cyq_chen::ChipDirection;
    use crate::data::cyq_chen::ChipHolder;
    use crate::data::cyq_chen::test_support::*;

    #[test]
    fn chip_strategy_caches_static_history_subexpressions_but_not_rate_history() {
        let config = ChipChangeConfig::from_toml_str(
            r#"
    version = 4
    [independent_buy]
positive_strength=0.1
negative_strength=0.1
initial_main_pct=50.0

[[strategy]]
    name = "mixed static history"
    holder = "main"
    direction = "sell"
    when = "M := 2; RATEH > 20 AND HHV(H, M) > REF(C, 1)"
    effect = { kind = "sell_weight", value = 1.0 }

    [[strategy]]
    name = "bucket history"
    holder = "main"
    direction = "sell"
    when = "HHV(RATEO, 10) > 30 AND REF(C, 1) > 0"
    effect = { kind = "sell_weight", value = 1.0 }
    "#,
        )
        .expect("config should parse")
        .compile()
        .expect("config should compile");

        let mixed = &config.strategies[0];
        assert_eq!(mixed.cached_exprs.len(), 1);
        assert!(!program_contains_call(&mixed.optimized_when_ast));

        let bucket_history = &config.strategies[1];
        assert_eq!(bucket_history.cached_exprs.len(), 1);
        assert!(program_contains_call(&bucket_history.optimized_when_ast));
    }

    #[test]
    fn mixed_sell_history_cache_preserves_dynamic_rules_and_sum_order() {
        let config = ChipChangeConfig::from_toml_str(
            r#"
version=4
[independent_buy]
positive_strength=0.1
negative_strength=0.1
initial_main_pct=50.0

[[strategy]]
name="static prefix"
holder="main"
direction="sell"
when="RATEC > -5"
effect = { kind = "sell_weight", value = 0.1 }
[[strategy]]
name="age rule"
holder="main"
direction="sell"
when="BUCKET_MAIN_AGE_NEW5 >= 0 AND RATEC < 10"
effect = { kind = "sell_weight", value = 0.2 }
[[strategy]]
name="static history tail"
holder="main"
direction="sell"
when="HHV(RATEH,2) > 0"
effect = { kind = "sell_weight", value = 0.3 }
[[strategy]]
name="inventory rule"
holder="retail"
direction="sell"
when="MAIN_CHIP_RATIO >= 0 AND MAIN_CHIP_TOTAL > 0"
effect = { kind = "sell_weight", value = 0.4 }
[[strategy]]
name="static stock tail"
holder="retail"
direction="sell"
when="C > REF(C,1)"
effect = { kind = "sell_weight", value = 0.5 }
[[strategy]]
name="buy"
holder="main"
direction="buy"
when="C > 0"
effect = { kind = "evidence", value = 1 }
"#,
        )
        .unwrap()
        .compile()
        .unwrap();
        assert_eq!(
            config
                .strategies
                .iter()
                .map(|s| s.sell_uses_dynamic_state)
                .collect::<Vec<_>>(),
            vec![false, true, false, true, false, false]
        );
        let mut uncached = config.clone();
        for strategy in &mut uncached.strategies {
            if strategy.direction == ChipDirection::Sell {
                strategy.sell_uses_dynamic_state = true;
            }
        }
        let row = sample_row_data();
        let settings = ChenChipConfig {
            warmup_days: 0,
            bucket_pct: 2.0,
        };
        let cached = crate::data::cyq_chen::compute_chen_chip_snapshots_with_compiled_config(
            &row, "20240102", &config, settings,
        )
        .unwrap();
        let reference = crate::data::cyq_chen::compute_chen_chip_snapshots_with_compiled_config(
            &row, "20240102", &uncached, settings,
        )
        .unwrap();
        assert_eq!(
            serde_json::to_string(&cached).unwrap(),
            serde_json::to_string(&reference).unwrap()
        );
    }

    #[test]
    fn cached_static_subexpressions_preserve_chip_results() {
        let config = ChipChangeConfig::from_toml_str(
            r#"
    version = 4
    [independent_buy]
positive_strength=0.1
negative_strength=0.1
initial_main_pct=50.0

[[strategy]]
    name = "mixed sell"
    holder = "retail"
    direction = "sell"
    when = "M := 2; RATEH > 5 AND HHV(H, M) > REF(C, 1)"
    effect = { kind = "sell_weight", value = 1.0 }

    [[strategy]]
    name = "history buy"
    holder = "main"
    direction = "buy"
    when = "COUNT(C > O, 2) > 0"
    effect = { kind = "evidence", value = 1.0 }
    "#,
        )
        .expect("config should parse")
        .compile()
        .expect("config should compile");
        let mut uncached_config = config.clone();
        uncached_config.sell_uses_point_rates = false;
        for strategy in &mut uncached_config.strategies {
            strategy.optimized_when_ast = strategy.when_ast.clone();
            strategy.cached_exprs.clear();
        }
        let row_data = sample_row_data();
        let compute_config = ChenChipConfig {
            warmup_days: 2,
            bucket_pct: 5.0,
        };

        let cached = crate::data::cyq_chen::compute_chen_chip_snapshots_with_compiled_config(
            &row_data,
            "20240104",
            &config,
            compute_config,
        )
        .expect("cached compute should succeed");
        let uncached = crate::data::cyq_chen::compute_chen_chip_snapshots_with_compiled_config(
            &row_data,
            "20240104",
            &uncached_config,
            compute_config,
        )
        .expect("uncached compute should succeed");

        assert_eq!(
            serde_json::to_string(&cached).expect("serialize cached"),
            serde_json::to_string(&uncached).expect("serialize uncached")
        );
    }

    #[test]
    fn point_rates_preserve_snapshots_and_production_selects_by_replay_span() {
        let production = ChipChangeConfig::from_toml_str("version = 4\nsell_fallback = \"proportional\"\nstrategy = []\n[independent_buy]\npositive_strength = 0.1\nnegative_strength = 0.1\ninitial_main_pct = 50.0\n")
        .unwrap()
        .compile()
        .unwrap();
        assert!(production.sell_uses_point_rates);
        assert!(production.sell_uses_point_rates_for_span(240, 1));
        assert!(!production.sell_uses_point_rates_for_span(1342, 1037));
        assert_eq!(production.sell_rate_fields, [false, false, false, false]);

        let config = ChipChangeConfig::from_toml_str(
            r#"
version = 4
[independent_buy]
positive_strength=0.1
negative_strength=0.1
initial_main_pct=50.0

[[strategy]]
name = "stock main"
holder = "main"
direction = "sell"
when = "C > O"
effect = { kind = "sell_weight", value = 0.3 }
[[strategy]]
name = "bucket main"
holder = "main"
direction = "sell"
when = "R := RATEC; R >= MAX(-5, MIN(5, RATEH)) OR ABS(RATEL) > 1"
effect = { kind = "sell_weight", value = 0.7 }
[[strategy]]
name = "stock retail"
holder = "retail"
direction = "sell"
when = "C > O"
effect = { kind = "sell_weight", value = 0.9 }
[[strategy]]
name = "bucket retail"
holder = "retail"
direction = "sell"
when = "RATEO > REF(C, 1) / C - 1"
effect = { kind = "sell_weight", value = -0.1 }
[[strategy]]
name = "buy"
holder = "main"
direction = "buy"
when = "C > REF(C, 1)"
effect = { kind = "evidence", value = 0.7 }
"#,
        )
        .unwrap()
        .compile()
        .unwrap();
        assert!(config.sell_uses_point_rates);
        let mut historical = config.clone();
        historical.sell_uses_point_rates = false;
        let row = sample_row_data();
        let settings = ChenChipConfig {
            warmup_days: 0,
            bucket_pct: 1.0,
        };
        let start = row.trade_dates.last().unwrap();
        let point = crate::data::cyq_chen::compute_chen_chip_snapshots_with_compiled_config(
            &row, start, &config, settings,
        )
        .unwrap();
        let full = crate::data::cyq_chen::compute_chen_chip_snapshots_with_compiled_config(
            &row,
            start,
            &historical,
            settings,
        )
        .unwrap();
        assert!(!point.is_empty());
        assert_eq!(
            serde_json::to_string(&point).unwrap(),
            serde_json::to_string(&full).unwrap()
        );
    }

    #[test]
    fn chip_change_config_parses_and_validates_expression() {
        let config = ChipChangeConfig::from_toml_str(
            r#"
    version = 4
    [independent_buy]
positive_strength=0.1
negative_strength=0.1
initial_main_pct=50.0

[[strategy]]
    name = "主力低位承接"
    holder = "main"
    direction = "buy"
    when = "RATEL < -8 AND C > O"
    effect = { kind = "evidence", value = 1.5 }
    "#,
        )
        .expect("config should parse");

        assert_eq!(config.strategy.len(), 1);
        assert_eq!(config.strategy[0].holder, ChipHolder::Main);
        assert_eq!(config.strategy[0].direction, ChipDirection::Buy);
        assert_eq!(config.compile().expect("compile").strategies.len(), 1);
    }

    #[test]
    fn chip_change_config_rejects_bad_version() {
        let version_error = ChipChangeConfig::from_toml_str(
            r#"
    version = 4
    strategy = []
    "#,
        )
        .expect_err("version should fail");
        assert!(version_error.contains("V4"));
    }

    #[test]
    fn chip_change_config_allows_negative_buy_bias() {
        let config = ChipChangeConfig::from_toml_str(
            r#"
    version = 4
    [independent_buy]
positive_strength=0.1
negative_strength=0.1
initial_main_pct=50.0

[[strategy]]
    name = "bad"
    holder = "main"
    direction = "buy"
    when = "C > O"
    effect = { kind = "evidence", value = -0.5 }
    "#,
        )
        .expect("negative buy bias should parse");

        assert_eq!(config.strategy[0].effect_value().unwrap(), -0.5);
    }

    #[test]
    fn chip_change_config_rejects_bad_expression() {
        let error = ChipChangeConfig::from_toml_str(
            r#"
    version = 4
    [independent_buy]
positive_strength=0.1
negative_strength=0.1
initial_main_pct=50.0

[[strategy]]
    name = "bad expr"
    holder = "retail"
    direction = "sell"
    when = "C >"
    effect = { kind = "sell_weight", value = 1.0 }
    "#,
        )
        .expect_err("expression should fail");
        assert!(error.contains("表达式解析错误"));
    }

    #[test]
    fn independent_buy_requires_explicit_valid_parameters_and_direction_rules() {
        let mut config = super::super::test_support::sample_config();
        config.independent_buy = None;
        assert!(config.compile().unwrap_err().contains("independent_buy"));
        config.independent_buy = Some(super::super::IndependentBuyConfig {
            positive_strength: 0.2,
            negative_strength: 0.7,
            initial_main_pct: 20.0,
            positive_market_response: None,
        });
        assert!(config.compile().is_ok());
        let restored = ChipChangeConfig::from_toml_str(&toml::to_string(&config).unwrap()).unwrap();
        assert_eq!(restored.independent_buy, config.independent_buy);
        for bad in [-1.0, 1.1, f64::NAN, f64::INFINITY] {
            config.independent_buy.as_mut().unwrap().positive_strength = bad;
            assert!(config.compile().is_err());
        }
        config.independent_buy.as_mut().unwrap().positive_strength = 0.2;
        config.independent_buy.as_mut().unwrap().initial_main_pct = 101.0;
        assert!(config.compile().is_err());
        config.independent_buy.as_mut().unwrap().initial_main_pct = 0.0;
        config.strategy[0].holder = super::super::ChipHolder::Retail;
        assert!(config.compile().unwrap_err().contains("不匹配"));
        config.version = 2;
        assert!(config.compile().unwrap_err().contains("仅支持新协议V4"));
    }
}
