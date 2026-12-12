use crate::data::cyq_chen::{
    ChenChipConfig, ChipChangeConfig, ChipDirection, CompiledChipAgeCondition,
    CompiledChipCachedExpr, CompiledChipChangeConfig, CompiledChipChangeStrategy,
};
use crate::expr::optimize::expr_depends_on_dynamic;
use crate::expr::optimize::prune_unused_assignments;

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
pub(crate) const INVENTORY_RUNTIME_KEYS: &[&str] = &[
    "MAIN_CHIP_RATIO",
    "MAIN_CHIP_TOTAL",
    "RETAIL_CHIP_TOTAL",
    "CYQ_MAC",
    "CYQ_MAIN_KNOWN",
    "CYQ_MAIN_RECENT20",
    "CYQ_MAIN_RECENT20_COST",
];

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

        let age_refs = ["AGE", "age"];
        let mut strategies = Vec::with_capacity(self.strategy.len());
        for (index, strategy) in self.strategy.iter().enumerate() {
            let n = index + 1;
            let when_ast = parse_strategy_expression(&strategy.when, n, &strategy.name)?;
            let direction = strategy.direction;
            let point_state_refs = age_refs.as_slice();
            let mut age_locals = HashMap::new();
            for stmt in &when_ast.item {
                let expr = match stmt {
                    Stmt::Assign { value, .. } => value,
                    Stmt::Expr(expr) => expr,
                };
                validate_age_expression(expr, &age_locals, &point_state_refs)?;
                if let Stmt::Assign { name, value } = stmt {
                    age_locals.insert(
                        name.clone(),
                        expr_depends_on_dynamic(value, &age_locals, &point_state_refs),
                    );
                }
            }
            let (mut optimized_when_ast, mut cached_exprs) =
                (|program: &Stmts,
                  direction: ChipDirection,
                  strategy_index: usize|
                 -> (Stmts, Vec<CompiledChipCachedExpr>) {
                    let dynamic_runtime_keys = [
                        INVENTORY_RUNTIME_KEYS,
                        if direction == ChipDirection::Sell {
                            &["RATEO", "RATEH", "RATEL", "RATEC"][..]
                        } else {
                            &[][..]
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

                    (prune_unused_assignments(optimized_items), cached_exprs)
                })(&when_ast, direction, index);
            let sell_uses_bucket_state = direction == ChipDirection::Sell
                && program_depends_on_runtime_keys(
                    &when_ast,
                    &[
                        &["RATEO", "RATEH", "RATEL", "RATEC"][..],
                        INVENTORY_RUNTIME_KEYS,
                        age_refs.as_slice(),
                    ]
                    .concat(),
                );
            // Buy RATEs describe new participants, so they are stock-only inputs.
            let stock_only = match direction {
                ChipDirection::Sell => !sell_uses_bucket_state,
                ChipDirection::Buy => !program_depends_on_runtime_keys(
                    &when_ast,
                    &[INVENTORY_RUNTIME_KEYS, age_refs.as_slice()].concat(),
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
            let sell_uses_dynamic_state = direction == ChipDirection::Sell
                && program_depends_on_runtime_keys(
                    &when_ast,
                    &[INVENTORY_RUNTIME_KEYS, age_refs.as_slice()].concat(),
                );
            let mut bucket_cached_exprs = Vec::new();
            if sell_uses_dynamic_state {
                let dynamic_keys = [INVENTORY_RUNTIME_KEYS, age_refs.as_slice()].concat();
                let mut locals = HashMap::new();
                let mut prefix = Vec::new();
                let mut items = Vec::with_capacity(optimized_when_ast.item.len());
                for stmt in &optimized_when_ast.item {
                    match stmt {
                        Stmt::Assign { name, value } => {
                            let dynamic = expr_depends_on_dynamic(value, &locals, &dynamic_keys);
                            let value = optimize_strategy_expr(
                                value,
                                &locals,
                                &dynamic_keys,
                                &prefix,
                                self.strategy.len() + index,
                                &mut bucket_cached_exprs,
                            );
                            items.push(Stmt::Assign {
                                name: name.clone(),
                                value,
                            });
                            locals.insert(name.clone(), dynamic);
                            if !dynamic {
                                prefix.push(stmt.clone());
                            }
                        }
                        Stmt::Expr(expr) => items.push(Stmt::Expr(optimize_strategy_expr(
                            expr,
                            &locals,
                            &dynamic_keys,
                            &prefix,
                            self.strategy.len() + index,
                            &mut bucket_cached_exprs,
                        ))),
                    }
                }
                optimized_when_ast = prune_unused_assignments(items);
            }
            let assigned_names = collect_assigned_names_from_expr_program(&optimized_when_ast);
            // A dynamic holding condition still needs its stock background to be true.
            // Cache the stock-only AND terms once, then skip the bucket work on other days.
            let mut stock_gate = None;
            if sell_uses_dynamic_state {
                let dynamic_keys = [
                    INVENTORY_RUNTIME_KEYS,
                    &["RATEO", "RATEH", "RATEL", "RATEC"],
                    age_refs.as_slice(),
                ]
                .concat();
                let mut locals = HashMap::new();
                let mut prefix = Vec::new();
                for stmt in when_ast
                    .item
                    .iter()
                    .take(when_ast.item.len().saturating_sub(1))
                {
                    if let Stmt::Assign { name, value } = stmt {
                        let dynamic = expr_depends_on_dynamic(value, &locals, &dynamic_keys);
                        locals.insert(name.clone(), dynamic);
                        if !dynamic {
                            prefix.push(stmt.clone());
                        }
                    }
                }
                if let Some(Stmt::Expr(expr)) = when_ast.item.last() {
                    let mut pending = vec![expr];
                    let mut terms = Vec::new();
                    while let Some(expr) = pending.pop() {
                        if let Expr::Binary {
                            op: crate::expr::parser::BinaryOp::And,
                            lhs,
                            rhs,
                        } = expr
                        {
                            pending.push(rhs);
                            pending.push(lhs);
                        } else if !expr_depends_on_dynamic(expr, &locals, &dynamic_keys) {
                            terms.push(expr.clone());
                        }
                    }
                    if let Some(gate) = terms.into_iter().reduce(|lhs, rhs| Expr::Binary {
                        op: crate::expr::parser::BinaryOp::And,
                        lhs: Box::new(lhs),
                        rhs: Box::new(rhs),
                    }) {
                        prefix.push(Stmt::Expr(gate));
                        let program = Stmts { item: prefix };
                        let key = format!("__CYQ_CHEN_STOCK_GATE_{index}");
                        cached_exprs.push(CompiledChipCachedExpr {
                            key: key.clone(),
                            reuse_key: None,
                            assigned_names: collect_assigned_names_from_expr_program(&program),
                            program,
                        });
                        stock_gate = Some(Stmts {
                            item: vec![Stmt::Expr(Expr::Ident(key))],
                        });
                    }
                }
            }
            let sell_uses_age = program_depends_on_runtime_keys(&when_ast, &["AGE", "age"]);
            if sell_uses_age && direction != ChipDirection::Sell {
                return Err("AGE仅供卖方读取当前年龄批次，买方不能使用AGE".into());
            }
            // A cost/inventory condition is constant across all ages in this bucket.
            // Extract only required AND terms; an OR branch cannot act as a gate.
            let mut age_condition = None;
            if sell_uses_age {
                let mut locals = HashMap::new();
                let mut prefix = Vec::new();
                for stmt in optimized_when_ast
                    .item
                    .iter()
                    .take(optimized_when_ast.item.len().saturating_sub(1))
                {
                    if let Stmt::Assign { name, value } = stmt {
                        let dynamic = expr_depends_on_dynamic(value, &locals, &age_refs);
                        locals.insert(name.clone(), dynamic);
                        if !dynamic {
                            prefix.push(stmt.clone());
                        }
                    }
                }
                if let Some(Stmt::Expr(expr)) = optimized_when_ast.item.last() {
                    let mut pending = vec![expr];
                    let mut terms = Vec::new();
                    let mut age_terms = Vec::new();
                    while let Some(expr) = pending.pop() {
                        if let Expr::Binary {
                            op: crate::expr::parser::BinaryOp::And,
                            lhs,
                            rhs,
                        } = expr
                        {
                            pending.push(rhs);
                            pending.push(lhs);
                        } else if !expr_depends_on_dynamic(expr, &locals, &age_refs) {
                            terms.push(expr.clone());
                        } else {
                            age_terms.push(expr.clone());
                        }
                    }
                    if let Some(gate) = terms.into_iter().reduce(|lhs, rhs| Expr::Binary {
                        op: crate::expr::parser::BinaryOp::And,
                        lhs: Box::new(lhs),
                        rhs: Box::new(rhs),
                    }) {
                        prefix.push(Stmt::Expr(gate));
                        let program = prune_unused_assignments(prefix);
                        let bucket_keys = INVENTORY_RUNTIME_KEYS
                            .iter()
                            .copied()
                            .chain(["RATEO", "RATEH", "RATEL", "RATEC"])
                            .chain(bucket_cached_exprs.iter().map(|expr| expr.key.as_str()))
                            .collect::<Vec<_>>();
                        // Stock-only gates were already checked once for the whole day.
                        if program_depends_on_runtime_keys(&program, &bucket_keys) {
                            let mut when = optimized_when_ast.clone();
                            if let Some(expr) =
                                age_terms.into_iter().reduce(|lhs, rhs| Expr::Binary {
                                    op: crate::expr::parser::BinaryOp::And,
                                    lhs: Box::new(lhs),
                                    rhs: Box::new(rhs),
                                })
                            {
                                *when.item.last_mut().unwrap() = Stmt::Expr(expr);
                            }
                            let when = prune_unused_assignments(when.item);
                            age_condition = Some(CompiledChipAgeCondition {
                                gate_assigned_names: collect_assigned_names_from_expr_program(
                                    &program,
                                ),
                                gate: program,
                                assigned_names: collect_assigned_names_from_expr_program(&when),
                                when,
                            });
                        }
                    }
                }
            }
            strategies.push(CompiledChipChangeStrategy {
                name: strategy.name.trim().to_string(),
                holder: strategy.holder,
                direction,
                when: strategy.when.trim().to_string(),
                value: strategy.bias,
                market_response: strategy.market_response,
                when_ast,
                optimized_when_ast,
                cached_exprs,
                bucket_cached_exprs,
                stock_gate,
                age_condition,
                assigned_names,
                sell_uses_bucket_state,
                sell_uses_dynamic_state,
                sell_uses_age,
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
        // Only direct comparisons with literals admit a fixed age partition.
        // Other AGE expressions retain sparse exact lots and use their real ages.
        let mut age_boundaries = Some(vec![0]);
        for strategy in strategies.iter().filter(|rule| rule.sell_uses_age) {
            let mut pending = strategy
                .when_ast
                .item
                .iter()
                .map(|stmt| match stmt {
                    Stmt::Assign { value, .. } | Stmt::Expr(value) => value,
                })
                .collect::<Vec<_>>();
            while let Some(expr) = pending.pop() {
                match expr {
                    Expr::Binary { op, lhs, rhs } => {
                        if matches!(
                            op,
                            crate::expr::parser::BinaryOp::Gt
                                | crate::expr::parser::BinaryOp::Ge
                                | crate::expr::parser::BinaryOp::Lt
                                | crate::expr::parser::BinaryOp::Le
                                | crate::expr::parser::BinaryOp::Eq
                                | crate::expr::parser::BinaryOp::Ne
                        ) {
                            let literal = match (lhs.as_ref(), rhs.as_ref()) {
                                (Expr::Ident(key), Expr::Number(n))
                                | (Expr::Number(n), Expr::Ident(key))
                                    if key.eq_ignore_ascii_case("AGE")
                                        && n.is_finite()
                                        && *n >= 0.0
                                        && *n < (usize::MAX / 2) as f64 =>
                                {
                                    Some(*n)
                                }
                                _ => None,
                            };
                            if let Some(n) = literal {
                                if let Some(boundaries) = &mut age_boundaries {
                                    use crate::expr::parser::BinaryOp::*;
                                    let age_left = matches!(lhs.as_ref(), Expr::Ident(key) if key.eq_ignore_ascii_case("AGE"));
                                    match (op, age_left) {
                                        (Eq | Ne, _) if n.fract() == 0.0 => {
                                            boundaries.extend([n as usize, n as usize + 1]);
                                        }
                                        (Eq | Ne, _) => {} // Integer ages never equal a fraction.
                                        (Gt | Le, true) | (Lt | Ge, false) => {
                                            boundaries.push(n.floor() as usize + 1);
                                        }
                                        _ => boundaries.push(n.ceil() as usize),
                                    }
                                }
                                continue;
                            }
                        }
                        pending.extend([lhs.as_ref(), rhs.as_ref()]);
                    }
                    Expr::Call { args, .. } => pending.extend(args),
                    Expr::Unary { rhs, .. } => pending.push(rhs),
                    Expr::Ident(key) if key.eq_ignore_ascii_case("AGE") => age_boundaries = None,
                    _ => {}
                }
            }
        }
        if let Some(boundaries) = &mut age_boundaries {
            boundaries.sort_unstable();
            boundaries.dedup();
        }
        let uses_main_cost_history = strategies
            .iter()
            .any(|strategy| program_depends_on_runtime_keys(&strategy.when_ast, &["CYQ_MAC"]));
        let uses_main_known_history = strategies.iter().any(|strategy| {
            program_depends_on_runtime_keys(&strategy.when_ast, &["CYQ_MAIN_KNOWN"])
        });
        let uses_main_recent20_history = strategies.iter().any(|strategy| {
            program_depends_on_runtime_keys(
                &strategy.when_ast,
                &["CYQ_MAIN_RECENT20", "CYQ_MAIN_RECENT20_COST"],
            )
        });
        Ok(CompiledChipChangeConfig {
            version: self.version,
            sell_fallback: self.sell_fallback,
            sell_uses_age: strategies.iter().any(|rule| rule.sell_uses_age),
            strategies,
            sell_rate_fields,
            buy_rate_fields,
            age_boundaries,
            sell_uses_point_rates,
            sell_uses_main_ratio_history,
            sell_uses_bucket_dynamic_state,
            uses_main_cost_history,
            uses_main_known_history,
            uses_main_recent20_history,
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
        self.validate_with_source(None)
    }

    pub fn validate_with_source(&self, source_dir: Option<&str>) -> Result<(), String> {
        if self.version != 5 {
            return Err(format!(
                "筹码生成仅支持新协议V5，旧策略不可使用；当前版本为 {}",
                self.version
            ));
        }
        let buy_validator = crate::data::expr_validation::RegionValidationContext::new(
            crate::data::expr_validation::ExpressionRegion::ChipChangeBuy,
            source_dir,
            None,
        );
        let sell_validator = crate::data::expr_validation::RegionValidationContext::new(
            crate::data::expr_validation::ExpressionRegion::ChipChangeSell,
            source_dir,
            None,
        );
        for (index, strategy) in self.strategy.iter().enumerate() {
            if !strategy.bias.is_finite() {
                return Err("偏好系数必须为有限数值".into());
            }
            if strategy.name.trim().is_empty() || strategy.when.trim().is_empty() {
                return Err("规则名称和条件不能为空".into());
            }
            if strategy.name.trim().starts_with("RESEARCH_") {
                return Err("研究标记规则不能导入生产".into());
            }
            let program = parse_strategy_expression(&strategy.when, index + 1, &strategy.name)?;
            let validator = match strategy.direction {
                ChipDirection::Buy => &buy_validator,
                ChipDirection::Sell => &sell_validator,
            };
            validator.validate_program(&program).map_err(|error| {
                format!(
                    "第{}个strategy({})：{error}",
                    index + 1,
                    strategy.name
                )
            })?;
            if let Some(response) = strategy.market_response {
                if strategy.direction != ChipDirection::Buy {
                    return Err("市场响应仅支持买方规则".into());
                }
                response.validate()?;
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
    let programs = chip_config
        .strategies
        .iter()
        .map(|strategy| &strategy.when_ast)
        .collect::<Vec<_>>();

    let mut keys = collect_runtime_keys_from_expr_programs(
        &programs,
        RuntimeKeyCollectOptions {
            always_keys: &(["O", "H", "L", "C", "TOR"]),
            injected_keys: &[
                &["RATEO", "RATEH", "RATEL", "RATEC", "ZHANG", "TOTAL_MV_YI"][..],
                INVENTORY_RUNTIME_KEYS,
                &["AGE", "age"],
            ]
            .concat(),
            aliases: &[],
        },
    );
    for response in chip_config
        .strategies
        .iter()
        .filter_map(|strategy| strategy.market_response)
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
    let mut pending = program
        .item
        .iter()
        .map(|stmt| match stmt {
            Stmt::Assign { value, .. } | Stmt::Expr(value) => value,
        })
        .collect::<Vec<_>>();
    while let Some(expr) = pending.pop() {
        match expr {
            Expr::Ident(key) => {
                let upper = key.to_ascii_uppercase();
                if matches!(
                    upper.as_str(),
                    "RETAIL_KNOWN_TOTAL" | "RETAIL_KNOWN_OVERHANG5" | "RETAIL_KNOWN_PROFIT20"
                ) {
                    return Err(format!(
                        "筹码规则{strategy_name}：散户供给字段{key}已移除，请直接使用成本与AGE条件描述卖出行为"
                    ));
                }
                if [
                    "MAIN_AGE_",
                    "RETAIL_AGE_",
                    "BUCKET_MAIN_AGE_",
                    "BUCKET_RETAIL_AGE_",
                ]
                .iter()
                .any(|prefix| upper.starts_with(prefix))
                {
                    return Err(format!(
                        "筹码规则{strategy_name}：年龄结构占比字段{key}已移除，请用AGE直接限定待卖筹码年龄；不能将占比阈值直接当作年龄阈值"
                    ));
                }
            }
            Expr::Binary { lhs, rhs, .. } => pending.extend([lhs.as_ref(), rhs.as_ref()]),
            Expr::Unary { rhs, .. } => pending.push(rhs),
            Expr::Call { args, .. } => pending.extend(args),
            _ => {}
        }
    }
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
    let result = crate::expr::optimize::cache_static_subexpressions(
        expr.clone(),
        &|expr| !expr_depends_on_dynamic(expr, local_dynamic, dynamic_runtime_keys),
        &mut |expr| {
            let key = format!("__CYQ_CHEN_CACHE_{strategy_index}_{}", cached_exprs.len());
            let mut items = static_prefix.to_vec();
            items.push(Stmt::Expr(expr));
            let program = Stmts { item: items };
            let assigned_names = collect_assigned_names_from_expr_program(&program);
            cached_exprs.push(CompiledChipCachedExpr {
                key: key.clone(),
                reuse_key: None,
                program,
                assigned_names,
            });
            Ok::<_, std::convert::Infallible>(Expr::Ident(key))
        },
    );
    match result {
        Ok(expr) => expr,
        Err(never) => match never {},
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
                    "筹码年龄是当前批次状态，不能使用{name}时序调用；请直接使用当日状态条件"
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
    fn bucket_history_and_stock_gate_preserve_replay_and_resume() {
        use crate::data::cyq_chen::{
            ChenChipFeatureState,
            compute_chen_chip_snapshots_from_initial_bins_with_compiled_config_with_features,
            compute_chen_chip_snapshots_with_compiled_config_with_features,
        };
        for (when, gated) in [
            (
                "C>REF(C,1) AND MAIN_CHIP_TOTAL>=0 AND (RATEC>=0 OR COUNT(RATEC<0,3)<=2)",
                true,
            ),
            (
                "(C>REF(C,1) AND COUNT(RATEC<0,3)<=2) OR MAIN_CHIP_TOTAL>20",
                false,
            ),
        ] {
            let config = ChipChangeConfig::from_toml_str(&format!(
                r#"
version=5
[[strategy]]
name="buy"
holder="main"
direction="buy"
when="C>0"
bias=1
[[strategy]]
name="mixed"
holder="main"
direction="sell"
when="{when}"
bias=0.7
"#
            ))
            .unwrap()
            .compile()
            .unwrap();
            assert!(!config.strategies[1].bucket_cached_exprs.is_empty());
            assert_eq!(config.strategies[1].stock_gate.is_some(), gated);
            assert!(!program_contains_call(
                &config.strategies[1].optimized_when_ast
            ));
            let mut original = config.clone();
            for strategy in &mut original.strategies {
                strategy.optimized_when_ast = strategy.when_ast.clone();
                strategy.assigned_names =
                    crate::data::collect_assigned_names_from_expr_program(&strategy.when_ast);
                strategy.cached_exprs.clear();
                strategy.bucket_cached_exprs.clear();
                strategy.stock_gate = None;
                strategy.age_condition = None;
            }
            let row = sample_row_data();
            let settings = ChenChipConfig {
                warmup_days: 0,
                bucket_pct: 1.0,
            };
            let mut state = ChenChipFeatureState::default();
            let full = compute_chen_chip_snapshots_with_compiled_config_with_features(
                &row,
                &row.trade_dates[0],
                &config,
                settings,
                &mut state,
            )
            .unwrap();
            let reference = compute_chen_chip_snapshots_with_compiled_config_with_features(
                &row,
                &row.trade_dates[0],
                &original,
                settings,
                &mut ChenChipFeatureState::default(),
            )
            .unwrap();
            assert_eq!(
                serde_json::to_string(&full).unwrap(),
                serde_json::to_string(&reference).unwrap()
            );
            let mut prefix = row.clone();
            prefix.trade_dates.truncate(3);
            for values in prefix.cols.values_mut() {
                values.truncate(3);
            }
            let mut state = ChenChipFeatureState::default();
            let head = compute_chen_chip_snapshots_with_compiled_config_with_features(
                &prefix,
                &prefix.trade_dates[0],
                &config,
                settings,
                &mut state,
            )
            .unwrap();
            let mut restored =
                serde_json::from_str(&serde_json::to_string(&state).unwrap()).unwrap();
            let mut reference_state =
                serde_json::from_str(&serde_json::to_string(&state).unwrap()).unwrap();
            let tail =
                compute_chen_chip_snapshots_from_initial_bins_with_compiled_config_with_features(
                    &row,
                    &row.trade_dates[3],
                    &head.last().unwrap().bins,
                    &[],
                    &config,
                    settings,
                    &mut restored,
                )
                .unwrap();
            assert_eq!(
                serde_json::to_string(&tail).unwrap(),
                serde_json::to_string(
                    &compute_chen_chip_snapshots_from_initial_bins_with_compiled_config_with_features(
                        &row, &row.trade_dates[3], &head.last().unwrap().bins, &[],
                        &original, settings, &mut reference_state,
                    ).unwrap()
                ).unwrap()
            );
            for (resumed, expected) in tail.iter().zip(&full[3..]) {
                assert_close(resumed.main_total, expected.main_total);
                assert_close(resumed.main_avg_cost, expected.main_avg_cost);
            }
        }
    }

    #[test]
    fn cached_locals_drop_dead_inputs_and_preserve_reassignment() {
        for when in [
            "M:=2; TOP:=HHV(H,M); UNUSED:=HHV(H,M); X:=RATEC; X:=X+1; X>1 AND TOP>0",
            "M:=2; UNUSED:=HHV(H,M); X:=RATEC; X:=X+1",
            "M:=2; UNUSED:=HHV(H,M); TOP:=MA(H,M); TOP:=TOP+REF(TOP,1); R:=LLV(TOP,M); RATEC>0 AND R>0",
        ] {
            let config = ChipChangeConfig::from_toml_str(&format!(
                "version=5\n[[strategy]]\nname=\"locals\"\nholder=\"main\"\ndirection=\"sell\"\nwhen=\"{when}\"\nbias=1\n"
            ))
            .unwrap()
            .compile()
            .unwrap();
            assert!(
                config.strategies[0].optimized_when_ast.item.len()
                    < config.strategies[0].when_ast.item.len()
            );
            let mut original = config.clone();
            original.strategies[0].cached_exprs.clear();
            original.strategies[0].bucket_cached_exprs.clear();
            original.strategies[0].stock_gate = None;
            original.strategies[0].optimized_when_ast = original.strategies[0].when_ast.clone();
            original.strategies[0].assigned_names =
                crate::data::collect_assigned_names_from_expr_program(
                    &original.strategies[0].when_ast,
                );
            let row = sample_row_data();
            let settings = ChenChipConfig {
                warmup_days: 0,
                bucket_pct: 2.0,
            };
            let optimized =
                crate::data::cyq_chen::compute_chen_chip_snapshots_with_compiled_config(
                    &row, "20240102", &config, settings,
                )
                .unwrap();
            let reference =
                crate::data::cyq_chen::compute_chen_chip_snapshots_with_compiled_config(
                    &row, "20240102", &original, settings,
                )
                .unwrap();
            assert_eq!(
                serde_json::to_string(&optimized).unwrap(),
                serde_json::to_string(&reference).unwrap()
            );
        }
    }

    #[test]
    fn chip_strategy_caches_static_history_subexpressions_but_not_rate_history() {
        let config = ChipChangeConfig::from_toml_str(
            r#"
    version = 5

[[strategy]]
    name = "mixed static history"
    holder = "main"
    direction = "sell"
    when = "M := 2; RATEH > 20 AND HHV(H, M) > REF(C, 1)"
    bias = 1.0

    [[strategy]]
    name = "bucket history"
    holder = "main"
    direction = "sell"
    when = "HHV(RATEO, 10) > 30 AND REF(C, 1) > 0"
    bias = 1.0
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
version=5

[[strategy]]
name="static prefix"
holder="main"
direction="sell"
when="RATEC > -5"
bias = 0.1
[[strategy]]
name="age rule"
holder="main"
direction="sell"
when="MAIN_CHIP_TOTAL >= 0 AND RATEC < 10"
bias = 0.2
[[strategy]]
name="static history tail"
holder="main"
direction="sell"
when="HHV(RATEH,2) > 0"
bias = 0.3
[[strategy]]
name="inventory rule"
holder="retail"
direction="sell"
when="MAIN_CHIP_RATIO >= 0 AND MAIN_CHIP_TOTAL > 0"
bias = 0.4
[[strategy]]
name="static stock tail"
holder="retail"
direction="sell"
when="C > REF(C,1)"
bias = 0.5
[[strategy]]
name="buy"
holder="main"
direction="buy"
when="C > 0"
bias = 1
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
    version = 5

[[strategy]]
    name = "mixed sell"
    holder = "retail"
    direction = "sell"
    when = "M := 2; RATEH > 5 AND HHV(H, M) > REF(C, 1)"
    bias = 1.0

    [[strategy]]
    name = "history buy"
    holder = "main"
    direction = "buy"
    when = "COUNT(C > O, 2) > 0"
    bias = 1.0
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
            strategy.bucket_cached_exprs.clear();
            strategy.stock_gate = None;
            strategy.age_condition = None;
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
        let production = ChipChangeConfig::from_toml_str(
            "version = 5\nsell_fallback = \"proportional\"\nstrategy = []\n",
        )
        .unwrap()
        .compile()
        .unwrap();
        assert!(production.sell_uses_point_rates);
        assert!(production.sell_uses_point_rates_for_span(240, 1));
        assert!(!production.sell_uses_point_rates_for_span(1342, 1037));
        assert_eq!(production.sell_rate_fields, [false, false, false, false]);

        let config = ChipChangeConfig::from_toml_str(
            r#"
version = 5

[[strategy]]
name = "stock main"
holder = "main"
direction = "sell"
when = "C > O"
bias = 0.3
[[strategy]]
name = "bucket main"
holder = "main"
direction = "sell"
when = "R := RATEC; R >= MAX(-5, MIN(5, RATEH)) OR ABS(RATEL) > 1"
bias = 0.7
[[strategy]]
name = "stock retail"
holder = "retail"
direction = "sell"
when = "C > O"
bias = 0.9
[[strategy]]
name = "bucket retail"
holder = "retail"
direction = "sell"
when = "RATEO > REF(C, 1) / C - 1"
bias = -0.1
[[strategy]]
name = "buy"
holder = "main"
direction = "buy"
when = "C > REF(C, 1)"
bias = 0.7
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
    version = 5

[[strategy]]
    name = "主力低位承接"
    holder = "main"
    direction = "buy"
    when = "RATEL < -8 AND C > O"
    bias = 1.5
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
        assert!(version_error.contains("V5"));
    }

    #[test]
    fn chip_change_config_allows_negative_buy_bias() {
        let config = ChipChangeConfig::from_toml_str(
            r#"
    version = 5

[[strategy]]
    name = "bad"
    holder = "main"
    direction = "buy"
    when = "C > O"
    bias = -0.5
    "#,
        )
        .expect("negative buy bias should parse");

        assert_eq!(config.strategy[0].bias, -0.5);
    }

    #[test]
    fn chip_change_config_rejects_bad_expression() {
        let error = ChipChangeConfig::from_toml_str(
            r#"
    version = 5

[[strategy]]
    name = "bad expr"
    holder = "retail"
    direction = "sell"
    when = "C >"
    bias = 1.0
    "#,
        )
        .expect_err("expression should fail");
        assert!(error.contains("表达式解析错误"));
    }

    #[test]
    fn preference_rules_require_finite_bias() {
        let mut config = super::super::test_support::sample_config();
        for bad in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            config.strategy[0].bias = bad;
            assert!(config.compile().unwrap_err().contains("偏好系数"));
        }
        config.strategy[0].bias = -0.5;
        assert!(config.compile().is_ok());
        let restored = ChipChangeConfig::from_toml_str(&toml::to_string(&config).unwrap()).unwrap();
        assert_eq!(restored.strategy[0].bias, -0.5);
    }
}
