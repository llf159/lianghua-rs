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
pub(super) const BUCKET_COST_RUNTIME_KEY: &str = "__CYQ_BUCKET_COST";

#[derive(Debug, Clone)]
pub(super) enum FlatOp {
    Num(f64),
    Var(u16),
    Rate(u8),
    Cost,
    Age,
    LoadLocal(u8),
    StoreLocal(u8),
    Pop,
    Neg,
    Not,
    Abs,
    Min,
    Max,
    Add,
    Sub,
    Mul,
    Div,
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    And,
    Or,
}

#[derive(Debug, Clone)]
pub(super) struct FlatProg {
    pub(super) ops: Vec<FlatOp>,
}

#[derive(Debug, Clone)]
pub(super) enum FlatSellRuleKind {
    Static(FlatProg),
    StaticAgeMask { gate: Option<FlatProg>, mask: u64 },
    StaticAgeEval(FlatProg),
}

#[derive(Debug, Clone)]
pub(super) struct FlatSellRule {
    pub(super) holder: super::ChipHolder,
    pub(super) value: f64,
    pub(super) kind: FlatSellRuleKind,
}

#[derive(Debug, Clone)]
pub(super) struct FlatSellPlan {
    pub(super) var_names: Vec<String>,
    pub(super) rules: Vec<FlatSellRule>,
}

pub(crate) const INVENTORY_RUNTIME_KEYS: &[&str] = &[
    "MAIN_CHIP_RATIO",
    "MAIN_CHIP_TOTAL",
    "RETAIL_CHIP_TOTAL",
    "CYQ_MAC",
    "CYQ_MAIN_KNOWN",
    "CYQ_MAIN_RECENT20",
    "CYQ_MAIN_RECENT20_COST",
    "CYQ_RAC",
    "CYQ_RAC_CHG10",
    "CYQ_R_PROFIT",
    "CYQ_R_PROFIT_CHG10",
    "CYQ_R_OVERHANG20",
    "CYQ_R_OVERHANG20_CHG5",
    "CYQ_R_OVERHANG20_REL20",
    "CYQ_R_RECENT10",
    "CYQ_R_RECENT10_CHG3",
    "CYQ_R_RECENT10_REL15",
    "CYQ_R_SOLD_RATIO",
    "CYQ_R_SOLD_MA5",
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
            let working_ast = if direction == ChipDirection::Sell {
                rewrite_sell_rate_window_calls(&when_ast)
            } else {
                when_ast.clone()
            };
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
                            &["RATEO", "RATEH", "RATEL", "RATEC", BUCKET_COST_RUNTIME_KEY][..]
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
                })(&working_ast, direction, index);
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
            let buy_uses_dynamic_state = direction == ChipDirection::Buy
                && program_depends_on_runtime_keys(&when_ast, INVENTORY_RUNTIME_KEYS);
            let mut stock_gate = None;
            if sell_uses_dynamic_state || buy_uses_dynamic_state {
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
            let mut stock_dynamic_gate = None;
            let mut stock_dynamic_gate_assigned_names = Vec::new();
            if sell_uses_dynamic_state {
                let bucket_only_keys = [
                    &["MAIN_CHIP_RATIO", "RATEO", "RATEH", "RATEL", "RATEC"][..],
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
                        let is_bucket = expr_depends_on_dynamic(value, &locals, &bucket_only_keys);
                        locals.insert(name.clone(), is_bucket);
                        if !is_bucket {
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
                        } else if !expr_depends_on_dynamic(expr, &locals, &bucket_only_keys) {
                            terms.push(expr.clone());
                        }
                    }
                    if let Some(gate) = terms.into_iter().reduce(|lhs, rhs| Expr::Binary {
                        op: crate::expr::parser::BinaryOp::And,
                        lhs: Box::new(lhs),
                        rhs: Box::new(rhs),
                    }) {
                        prefix.push(Stmt::Expr(gate));
                        let program = prune_unused_assignments(prefix);
                        if program_depends_on_runtime_keys(&program, INVENTORY_RUNTIME_KEYS) {
                            stock_dynamic_gate_assigned_names =
                                collect_assigned_names_from_expr_program(&program);
                            stock_dynamic_gate = Some(program);
                        }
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
                            .chain(["RATEO", "RATEH", "RATEL", "RATEC", BUCKET_COST_RUNTIME_KEY])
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
                stock_dynamic_gate,
                stock_dynamic_gate_assigned_names,
                age_condition,
                static_age_mask: None,
                assigned_names,
                sell_uses_bucket_state,
                sell_uses_dynamic_state,
                sell_uses_stock_dynamic_only: false,
                sell_uses_static_age: false,
                sell_uses_bucket_dynamic: false,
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
        let sell_uses_stock_totals = strategies.iter().any(|strategy| {
            strategy.direction == ChipDirection::Sell
                && program_depends_on_runtime_keys(
                    &strategy.when_ast,
                    &["MAIN_CHIP_TOTAL", "RETAIL_CHIP_TOTAL"],
                )
        });
        let sell_uses_bucket_cost = strategies.iter().any(|strategy| {
            strategy.direction == ChipDirection::Sell
                && (program_depends_on_runtime_keys(
                    &strategy.optimized_when_ast,
                    &[BUCKET_COST_RUNTIME_KEY],
                ) || strategy.bucket_cached_exprs.iter().any(|cached| {
                    program_depends_on_runtime_keys(&cached.program, &[BUCKET_COST_RUNTIME_KEY])
                }))
        });
        let sell_uses_point_rates = !sell_uses_main_ratio_history
            && strategies
                .iter()
                .filter(|strategy| strategy.direction == ChipDirection::Sell)
                .all(|strategy| {
                    strategy.optimized_when_ast.item.iter().all(|stmt| {
                        expr_supports_point_evaluation(match stmt {
                            Stmt::Assign { value, .. } => value,
                            Stmt::Expr(expr) => expr,
                        })
                    }) && strategy.bucket_cached_exprs.iter().all(|cached| {
                        cached.program.item.iter().all(|stmt| {
                            expr_supports_point_evaluation(match stmt {
                                Stmt::Assign { value, .. } => value,
                                Stmt::Expr(expr) => expr,
                            })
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
        for strategy in &mut strategies {
            if strategy.direction != ChipDirection::Sell {
                continue;
            }
            let uses_rate = program_depends_on_runtime_keys(
                &strategy.when_ast,
                &["RATEO", "RATEH", "RATEL", "RATEC"],
            );
            let uses_main_ratio = ["MAIN_CHIP_RATIO", "main_chip_ratio"]
                .iter()
                .any(|key| crate::data::expr_program_uses_runtime_key(&strategy.when_ast, key));
            let uses_inventory =
                program_depends_on_runtime_keys(&strategy.when_ast, INVENTORY_RUNTIME_KEYS);
            strategy.sell_uses_stock_dynamic_only = strategy.sell_uses_dynamic_state
                && !strategy.sell_uses_age
                && !uses_rate
                && !uses_main_ratio;
            strategy.sell_uses_static_age =
                strategy.sell_uses_age && !uses_inventory && age_boundaries.is_some();
            strategy.sell_uses_bucket_dynamic = strategy.sell_uses_dynamic_state
                && !strategy.sell_uses_stock_dynamic_only
                && !strategy.sell_uses_static_age;
            if strategy.sell_uses_age
                && let Some(boundaries) = &age_boundaries
                && boundaries.len() < 64
            {
                let age_program = strategy
                    .age_condition
                    .as_ref()
                    .map_or(&strategy.optimized_when_ast, |cond| &cond.when);
                let external_keys = collect_runtime_keys_from_expr_programs(
                    &[age_program],
                    RuntimeKeyCollectOptions {
                        always_keys: &[],
                        injected_keys: &["AGE", "age"],
                        aliases: &[],
                    },
                );
                if external_keys.is_empty() {
                    let mut rt = crate::expr::eval::Runtime::default();
                    let mut mask = 0u64;
                    let mut ok = true;
                    for group_index in 0..=boundaries.len() {
                        let value = if let Some(&age) = boundaries.get(group_index) {
                            crate::expr::eval::Value::Num(age as f64)
                        } else {
                            crate::expr::eval::Value::Bool(crate::expr::eval::Truth::Unknown)
                        };
                        rt.vars.insert("AGE".to_string(), value.clone());
                        rt.vars.insert("age".to_string(), value);
                        match rt.eval_program_bool_at(age_program, 0) {
                            Ok(Some(true)) => mask |= 1u64 << group_index,
                            Ok(Some(false)) => {}
                            Ok(None) => match rt.eval_program(age_program) {
                                Ok(v) if crate::expr::eval::Value::as_bool(&v).unwrap_or(false) => {
                                    mask |= 1u64 << group_index;
                                }
                                Ok(_) => {}
                                Err(_) => {
                                    ok = false;
                                    break;
                                }
                            },
                            Err(_) => {
                                ok = false;
                                break;
                            }
                        }
                    }
                    if ok {
                        strategy.static_age_mask = Some(mask);
                    }
                }
            }
        }
        let sell_has_static_age = strategies.iter().any(|rule| rule.sell_uses_static_age);
        let sell_uses_bucket_dynamic_state = strategies
            .iter()
            .any(|strategy| strategy.sell_uses_bucket_dynamic);
        let uses_main_cost_history = strategies
            .iter()
            .any(|strategy| program_depends_on_runtime_keys(&strategy.when_ast, &["CYQ_MAC"]));
        let main_cost_uses_series = uses_main_cost_history
            && strategies
                .iter()
                .any(|strategy| program_uses_keys_in_window_call(&strategy.when_ast, &["CYQ_MAC"]));
        let uses_main_known_history = strategies.iter().any(|strategy| {
            program_depends_on_runtime_keys(&strategy.when_ast, &["CYQ_MAIN_KNOWN"])
        });
        let uses_main_recent20_history = strategies.iter().any(|strategy| {
            program_depends_on_runtime_keys(
                &strategy.when_ast,
                &["CYQ_MAIN_RECENT20", "CYQ_MAIN_RECENT20_COST"],
            )
        });
        let uses_retail_cost_history = strategies.iter().any(|strategy| {
            program_depends_on_runtime_keys(&strategy.when_ast, &["CYQ_RAC", "CYQ_RAC_CHG10"])
        });
        let uses_retail_profit_history = strategies.iter().any(|strategy| {
            program_depends_on_runtime_keys(
                &strategy.when_ast,
                &["CYQ_R_PROFIT", "CYQ_R_PROFIT_CHG10"],
            )
        });
        let uses_retail_overhang20_history = strategies.iter().any(|strategy| {
            program_depends_on_runtime_keys(
                &strategy.when_ast,
                &[
                    "CYQ_R_OVERHANG20",
                    "CYQ_R_OVERHANG20_CHG5",
                    "CYQ_R_OVERHANG20_REL20",
                ],
            )
        });
        let uses_retail_recent10_history = strategies.iter().any(|strategy| {
            program_depends_on_runtime_keys(
                &strategy.when_ast,
                &[
                    "CYQ_R_RECENT10",
                    "CYQ_R_RECENT10_CHG3",
                    "CYQ_R_RECENT10_REL15",
                ],
            )
        });
        let uses_retail_sold_ratio_history = strategies.iter().any(|strategy| {
            program_depends_on_runtime_keys(
                &strategy.when_ast,
                &["CYQ_R_SOLD_RATIO", "CYQ_R_SOLD_MA5"],
            )
        });
        let retail_opponent_uses_series = (uses_retail_cost_history
            || uses_retail_profit_history
            || uses_retail_overhang20_history
            || uses_retail_recent10_history
            || uses_retail_sold_ratio_history)
            && strategies.iter().any(|strategy| {
                program_uses_keys_in_window_call(
                    &strategy.when_ast,
                    &[
                        "CYQ_RAC",
                        "CYQ_R_PROFIT",
                        "CYQ_R_OVERHANG20",
                        "CYQ_R_RECENT10",
                        "CYQ_R_SOLD_RATIO",
                    ],
                )
            });
        let history_keep_days = {
            let mut has_recursive = false;
            let mut max_warmup = 0usize;
            for strategy in &strategies {
                max_warmup = max_warmup.max(estimate_expression_warmup(&strategy.when_ast)?);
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
                        Expr::Call { name, args } => {
                            if matches!(
                                name.to_ascii_uppercase().as_str(),
                                "EMA" | "SMA" | "BARSLAST" | "LAST"
                            ) {
                                has_recursive = true;
                            }
                            pending.extend(args);
                        }
                        Expr::Unary { rhs, .. } => pending.push(rhs),
                        Expr::Binary { lhs, rhs, .. } => {
                            pending.push(lhs);
                            pending.push(rhs);
                        }
                        Expr::Number(_) | Expr::Ident(_) => {}
                    }
                }
            }
            if has_recursive {
                usize::MAX
            } else {
                max_warmup
                    .max(super::CHEN_TURNOVER_HISTORY_DAYS)
                    .saturating_add(32)
            }
        };
        let tail_sell_uses_point_rates = !sell_uses_main_ratio_history
            && strategies
                .iter()
                .filter(|strategy| strategy.sell_uses_bucket_dynamic)
                .all(|strategy| {
                    strategy.optimized_when_ast.item.iter().all(|stmt| {
                        expr_supports_point_evaluation(match stmt {
                            Stmt::Assign { value, .. } => value,
                            Stmt::Expr(expr) => expr,
                        })
                    }) && strategy.bucket_cached_exprs.iter().all(|cached| {
                        cached.program.item.iter().all(|stmt| {
                            expr_supports_point_evaluation(match stmt {
                                Stmt::Assign { value, .. } => value,
                                Stmt::Expr(expr) => expr,
                            })
                        })
                    })
                });
        let dynamic_sell_uses_bucket_cache = strategies
            .iter()
            .any(|s| s.sell_uses_bucket_dynamic && !s.bucket_cached_exprs.is_empty());
        let flat_sell_plan = if !dynamic_sell_uses_bucket_cache && !sell_uses_main_ratio_history {
            compile_flat_sell_plan(&strategies)
        } else {
            None
        };
        Ok(CompiledChipChangeConfig {
            version: self.version,
            sell_fallback: self.sell_fallback,
            sell_uses_age: strategies.iter().any(|rule| rule.sell_uses_age),
            sell_has_static_age,
            sell_uses_stock_totals,
            sell_uses_bucket_cost,
            strategies,
            sell_rate_fields,
            buy_rate_fields,
            age_boundaries,
            sell_uses_point_rates,
            tail_sell_uses_point_rates,
            flat_sell_plan,
            sell_uses_main_ratio_history,
            sell_uses_bucket_dynamic_state,
            uses_main_cost_history,
            main_cost_uses_series,
            uses_main_known_history,
            uses_main_recent20_history,
            uses_retail_cost_history,
            uses_retail_profit_history,
            uses_retail_overhang20_history,
            uses_retail_recent10_history,
            uses_retail_sold_ratio_history,
            retail_opponent_uses_series,
            history_keep_days,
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
                format!("第{}个strategy({})：{error}", index + 1, strategy.name)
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

fn program_uses_keys_in_window_call(program: &Stmts, keys: &[&str]) -> bool {
    let mut locals: HashMap<String, bool> = HashMap::new();
    let mut in_window = false;
    fn expr_has_key(expr: &Expr, locals: &HashMap<String, bool>, keys: &[&str]) -> bool {
        match expr {
            Expr::Ident(name) => {
                locals.get(name).copied().unwrap_or(false)
                    || keys.iter().any(|k| name.eq_ignore_ascii_case(k))
            }
            Expr::Unary { rhs, .. } => expr_has_key(rhs, locals, keys),
            Expr::Binary { lhs, rhs, .. } => {
                expr_has_key(lhs, locals, keys) || expr_has_key(rhs, locals, keys)
            }
            Expr::Call { args, .. } => args.iter().any(|a| expr_has_key(a, locals, keys)),
            Expr::Number(_) => false,
        }
    }
    fn walk(expr: &Expr, locals: &HashMap<String, bool>, keys: &[&str], in_window: &mut bool) {
        if *in_window {
            return;
        }
        match expr {
            Expr::Call { name, args } => {
                let is_point = matches!(
                    name.to_ascii_uppercase().as_str(),
                    "ABS"
                        | "MAX"
                        | "MIN"
                        | "DIV"
                        | "IF"
                        | "NOT"
                        | "ISVALID"
                        | "ROUND"
                        | "FLOOR"
                        | "CEIL"
                );
                if !is_point && args.iter().any(|a| expr_has_key(a, locals, keys)) {
                    *in_window = true;
                    return;
                }
                for a in args {
                    walk(a, locals, keys, in_window);
                }
            }
            Expr::Unary { rhs, .. } => walk(rhs, locals, keys, in_window),
            Expr::Binary { lhs, rhs, .. } => {
                walk(lhs, locals, keys, in_window);
                walk(rhs, locals, keys, in_window);
            }
            Expr::Number(_) | Expr::Ident(_) => {}
        }
    }
    for stmt in &program.item {
        match stmt {
            Stmt::Assign { name, value } => {
                walk(value, &locals, keys, &mut in_window);
                if in_window {
                    return true;
                }
                let dep = expr_has_key(value, &locals, keys);
                locals.insert(name.clone(), dep);
            }
            Stmt::Expr(expr) => {
                walk(expr, &locals, keys, &mut in_window);
                if in_window {
                    return true;
                }
            }
        }
    }
    in_window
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

/// For positive constant bucket cost, LLV/HHV/REF on RATE{O,H,L,C} is monotonically linear in
/// the underlying price series, so lifting the window to stock-level price avoids per-bucket scans.
fn rewrite_sell_rate_window_calls(program: &Stmts) -> Stmts {
    fn rewrite_expr(expr: &Expr, shadowed: &HashSet<String>) -> Expr {
        match expr {
            Expr::Call { name, args } => {
                let rewritten_args = args
                    .iter()
                    .map(|arg| rewrite_expr(arg, shadowed))
                    .collect::<Vec<_>>();
                let upper = name.to_ascii_uppercase();
                if matches!(upper.as_str(), "LLV" | "HHV" | "REF")
                    && rewritten_args.len() == 2
                    && let Expr::Ident(ident) = &rewritten_args[0]
                    && !shadowed.contains(ident)
                {
                    let price_key = match ident.to_ascii_uppercase().as_str() {
                        "RATEO" => Some("O"),
                        "RATEH" => Some("H"),
                        "RATEL" => Some("L"),
                        "RATEC" => Some("C"),
                        _ => None,
                    };
                    if let Some(price_key) = price_key {
                        let lifted_call = Expr::Call {
                            name: name.clone(),
                            args: vec![
                                Expr::Ident(price_key.to_string()),
                                rewritten_args[1].clone(),
                            ],
                        };
                        let cost_ident = Expr::Ident(BUCKET_COST_RUNTIME_KEY.to_string());
                        return Expr::Binary {
                            op: crate::expr::parser::BinaryOp::Mul,
                            lhs: Box::new(Expr::Binary {
                                op: crate::expr::parser::BinaryOp::Div,
                                lhs: Box::new(Expr::Binary {
                                    op: crate::expr::parser::BinaryOp::Sub,
                                    lhs: Box::new(lifted_call),
                                    rhs: Box::new(cost_ident.clone()),
                                }),
                                rhs: Box::new(cost_ident),
                            }),
                            rhs: Box::new(Expr::Number(100.0)),
                        };
                    }
                }
                Expr::Call {
                    name: name.clone(),
                    args: rewritten_args,
                }
            }
            Expr::Unary { op, rhs } => Expr::Unary {
                op: op.clone(),
                rhs: Box::new(rewrite_expr(rhs, shadowed)),
            },
            Expr::Binary { op, lhs, rhs } => Expr::Binary {
                op: op.clone(),
                lhs: Box::new(rewrite_expr(lhs, shadowed)),
                rhs: Box::new(rewrite_expr(rhs, shadowed)),
            },
            Expr::Number(_) | Expr::Ident(_) => expr.clone(),
        }
    }

    let mut shadowed = HashSet::new();
    let mut items = Vec::with_capacity(program.item.len());
    for stmt in &program.item {
        match stmt {
            Stmt::Assign { name, value } => {
                items.push(Stmt::Assign {
                    name: name.clone(),
                    value: rewrite_expr(value, &shadowed),
                });
                shadowed.insert(name.clone());
            }
            Stmt::Expr(expr) => {
                items.push(Stmt::Expr(rewrite_expr(expr, &shadowed)));
            }
        }
    }
    Stmts { item: items }
}

fn compile_flat_sell_plan(strategies: &[CompiledChipChangeStrategy]) -> Option<FlatSellPlan> {
    let mut var_names: Vec<String> = Vec::new();
    let mut var_index: HashMap<String, u16> = HashMap::new();
    let mut rules = Vec::new();

    for strategy in strategies.iter().filter(|s| {
        s.direction == ChipDirection::Sell
            && !s.sell_uses_stock_dynamic_only
            && !s.sell_uses_bucket_dynamic
    }) {
        if !strategy.sell_uses_dynamic_state {
            let prog = compile_flat_prog(
                &strategy.bucket_cached_exprs,
                &strategy.optimized_when_ast,
                &mut var_names,
                &mut var_index,
            )?;
            rules.push(FlatSellRule {
                holder: strategy.holder,
                value: strategy.value,
                kind: FlatSellRuleKind::Static(prog),
            });
        } else if strategy.sell_uses_static_age {
            if let Some(mask) = strategy.static_age_mask {
                let gate = if let Some(cond) = &strategy.age_condition {
                    Some(compile_flat_prog(
                        &strategy.bucket_cached_exprs,
                        &cond.gate,
                        &mut var_names,
                        &mut var_index,
                    )?)
                } else if let Some(stock_gate) = &strategy.stock_gate {
                    Some(compile_flat_prog(
                        &[],
                        stock_gate,
                        &mut var_names,
                        &mut var_index,
                    )?)
                } else {
                    None
                };
                rules.push(FlatSellRule {
                    holder: strategy.holder,
                    value: strategy.value,
                    kind: FlatSellRuleKind::StaticAgeMask { gate, mask },
                });
            } else {
                let prog = compile_flat_prog(
                    &strategy.bucket_cached_exprs,
                    &strategy.optimized_when_ast,
                    &mut var_names,
                    &mut var_index,
                )?;
                rules.push(FlatSellRule {
                    holder: strategy.holder,
                    value: strategy.value,
                    kind: FlatSellRuleKind::StaticAgeEval(prog),
                });
            }
        } else {
            return None;
        }
    }

    Some(FlatSellPlan { var_names, rules })
}

fn compile_flat_prog(
    bucket_cached: &[CompiledChipCachedExpr],
    program: &Stmts,
    var_names: &mut Vec<String>,
    var_index: &mut HashMap<String, u16>,
) -> Option<FlatProg> {
    let mut ops = Vec::new();
    let mut locals: HashMap<String, u8> = HashMap::new();
    let mut depth = 0usize;
    let mut max_stack = 0usize;

    fn push_op(
        ops: &mut Vec<FlatOp>,
        op: FlatOp,
        delta: isize,
        depth: &mut usize,
        max_stack: &mut usize,
    ) {
        ops.push(op);
        *depth = (*depth as isize + delta) as usize;
        *max_stack = (*max_stack).max(*depth);
    }

    fn emit_expr(
        expr: &Expr,
        locals: &HashMap<String, u8>,
        var_names: &mut Vec<String>,
        var_index: &mut HashMap<String, u16>,
        ops: &mut Vec<FlatOp>,
        depth: &mut usize,
        max_stack: &mut usize,
    ) -> Option<()> {
        match expr {
            Expr::Number(n) => {
                ops.push(FlatOp::Num(*n));
                *depth += 1;
                *max_stack = (*max_stack).max(*depth);
            }
            Expr::Ident(name) => {
                if let Some(&slot) = locals.get(name) {
                    ops.push(FlatOp::LoadLocal(slot));
                } else if name == BUCKET_COST_RUNTIME_KEY {
                    ops.push(FlatOp::Cost);
                } else if name.eq_ignore_ascii_case("AGE") {
                    ops.push(FlatOp::Age);
                } else if let Some(rate_idx) = match name.to_ascii_uppercase().as_str() {
                    "RATEO" => Some(0),
                    "RATEH" => Some(1),
                    "RATEL" => Some(2),
                    "RATEC" => Some(3),
                    _ => None,
                } {
                    ops.push(FlatOp::Rate(rate_idx));
                } else {
                    let idx = if let Some(&idx) = var_index.get(name) {
                        idx
                    } else {
                        let idx = u16::try_from(var_names.len()).ok()?;
                        var_names.push(name.clone());
                        var_index.insert(name.clone(), idx);
                        idx
                    };
                    ops.push(FlatOp::Var(idx));
                }
                *depth += 1;
                *max_stack = (*max_stack).max(*depth);
            }
            Expr::Unary { op, rhs } => {
                emit_expr(rhs, locals, var_names, var_index, ops, depth, max_stack)?;
                ops.push(match op {
                    crate::expr::parser::UnaryOp::Neg => FlatOp::Neg,
                    crate::expr::parser::UnaryOp::Not => FlatOp::Not,
                });
            }
            Expr::Binary { op, lhs, rhs } => {
                emit_expr(lhs, locals, var_names, var_index, ops, depth, max_stack)?;
                emit_expr(rhs, locals, var_names, var_index, ops, depth, max_stack)?;
                ops.push(match op {
                    crate::expr::parser::BinaryOp::Add => FlatOp::Add,
                    crate::expr::parser::BinaryOp::Sub => FlatOp::Sub,
                    crate::expr::parser::BinaryOp::Mul => FlatOp::Mul,
                    crate::expr::parser::BinaryOp::Div => FlatOp::Div,
                    crate::expr::parser::BinaryOp::Eq => FlatOp::Eq,
                    crate::expr::parser::BinaryOp::Ne => FlatOp::Ne,
                    crate::expr::parser::BinaryOp::Lt => FlatOp::Lt,
                    crate::expr::parser::BinaryOp::Le => FlatOp::Le,
                    crate::expr::parser::BinaryOp::Gt => FlatOp::Gt,
                    crate::expr::parser::BinaryOp::Ge => FlatOp::Ge,
                    crate::expr::parser::BinaryOp::And => FlatOp::And,
                    crate::expr::parser::BinaryOp::Or => FlatOp::Or,
                });
                *depth -= 1;
            }
            Expr::Call { name, args } => {
                let upper = name.to_ascii_uppercase();
                match (upper.as_str(), args.as_slice()) {
                    ("ABS", [a]) => {
                        emit_expr(a, locals, var_names, var_index, ops, depth, max_stack)?;
                        ops.push(FlatOp::Abs);
                    }
                    ("MIN", [a, b]) => {
                        emit_expr(a, locals, var_names, var_index, ops, depth, max_stack)?;
                        emit_expr(b, locals, var_names, var_index, ops, depth, max_stack)?;
                        ops.push(FlatOp::Min);
                        *depth -= 1;
                    }
                    ("MAX", [a, b]) => {
                        emit_expr(a, locals, var_names, var_index, ops, depth, max_stack)?;
                        emit_expr(b, locals, var_names, var_index, ops, depth, max_stack)?;
                        ops.push(FlatOp::Max);
                        *depth -= 1;
                    }
                    _ => return None,
                }
            }
        }
        Some(())
    }

    for cached in bucket_cached {
        for (i, stmt) in cached.program.item.iter().enumerate() {
            let is_last = i + 1 == cached.program.item.len();
            match stmt {
                Stmt::Assign { name, value } => {
                    emit_expr(
                        value,
                        &locals,
                        var_names,
                        var_index,
                        &mut ops,
                        &mut depth,
                        &mut max_stack,
                    )?;
                    let slot = if let Some(&s) = locals.get(name) {
                        s
                    } else {
                        let s = u8::try_from(locals.len()).ok()?;
                        locals.insert(name.clone(), s);
                        s
                    };
                    if is_last {
                        let cache_slot = if let Some(&s) = locals.get(&cached.key) {
                            s
                        } else {
                            let s = u8::try_from(locals.len()).ok()?;
                            locals.insert(cached.key.clone(), s);
                            s
                        };
                        push_op(
                            &mut ops,
                            FlatOp::StoreLocal(slot),
                            -1,
                            &mut depth,
                            &mut max_stack,
                        );
                        push_op(
                            &mut ops,
                            FlatOp::LoadLocal(slot),
                            1,
                            &mut depth,
                            &mut max_stack,
                        );
                        push_op(
                            &mut ops,
                            FlatOp::StoreLocal(cache_slot),
                            -1,
                            &mut depth,
                            &mut max_stack,
                        );
                    } else {
                        push_op(
                            &mut ops,
                            FlatOp::StoreLocal(slot),
                            -1,
                            &mut depth,
                            &mut max_stack,
                        );
                    }
                }
                Stmt::Expr(expr) => {
                    emit_expr(
                        expr,
                        &locals,
                        var_names,
                        var_index,
                        &mut ops,
                        &mut depth,
                        &mut max_stack,
                    )?;
                    if is_last {
                        let cache_slot = if let Some(&s) = locals.get(&cached.key) {
                            s
                        } else {
                            let s = u8::try_from(locals.len()).ok()?;
                            locals.insert(cached.key.clone(), s);
                            s
                        };
                        push_op(
                            &mut ops,
                            FlatOp::StoreLocal(cache_slot),
                            -1,
                            &mut depth,
                            &mut max_stack,
                        );
                    } else {
                        push_op(&mut ops, FlatOp::Pop, -1, &mut depth, &mut max_stack);
                    }
                }
            }
        }
    }

    if program.item.is_empty() {
        return None;
    }
    for (i, stmt) in program.item.iter().enumerate() {
        let is_last = i + 1 == program.item.len();
        match stmt {
            Stmt::Assign { name, value } => {
                emit_expr(
                    value,
                    &locals,
                    var_names,
                    var_index,
                    &mut ops,
                    &mut depth,
                    &mut max_stack,
                )?;
                let slot = if let Some(&s) = locals.get(name) {
                    s
                } else {
                    let s = u8::try_from(locals.len()).ok()?;
                    locals.insert(name.clone(), s);
                    s
                };
                push_op(
                    &mut ops,
                    FlatOp::StoreLocal(slot),
                    -1,
                    &mut depth,
                    &mut max_stack,
                );
                if is_last {
                    push_op(
                        &mut ops,
                        FlatOp::LoadLocal(slot),
                        1,
                        &mut depth,
                        &mut max_stack,
                    );
                }
            }
            Stmt::Expr(expr) => {
                emit_expr(
                    expr,
                    &locals,
                    var_names,
                    var_index,
                    &mut ops,
                    &mut depth,
                    &mut max_stack,
                )?;
                if !is_last {
                    push_op(&mut ops, FlatOp::Pop, -1, &mut depth, &mut max_stack);
                }
            }
        }
    }
    if depth != 1 || max_stack > 64 || locals.len() > 32 {
        return None;
    }
    Some(FlatProg { ops })
}

pub(super) fn validate_compute_config(config: ChenChipConfig) -> Result<(), String> {
    if !config.bucket_pct.is_finite() || config.bucket_pct <= 0.0 {
        return Err("bucket_pct必须是有限正数".to_string());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use crate::data::cyq_chen::{
        ChenChipConfig, ChenChipFeatureState, ChipChangeConfig, ChipDirection, ChipHolder,
        compute_chen_chip_snapshots_from_initial_bins_with_compiled_config_with_features,
        compute_chen_chip_snapshots_with_compiled_config,
        compute_chen_chip_snapshots_with_compiled_config_with_features, test_support::*,
    };

    #[test]
    fn compiled_optimizations_preserve_snapshots_and_resume() {
        let strategies = [
            // Mixed stock gate, bucket rate history, and dynamic inventory state
            r#"
version = 5
[[strategy]]
name = "buy"
holder = "main"
direction = "buy"
when = "C > 0"
bias = 1
[[strategy]]
name = "gated mixed"
holder = "main"
direction = "sell"
when = "C > REF(C, 1) AND MAIN_CHIP_TOTAL >= 0 AND (RATEC >= 0 OR COUNT(RATEC < 0, 3) <= 2)"
bias = 0.7
"#,
            // Disjunction with dynamic state (ungated)
            r#"
version = 5
[[strategy]]
name = "buy"
holder = "main"
direction = "buy"
when = "C > 0"
bias = 1
[[strategy]]
name = "ungated mixed"
holder = "main"
direction = "sell"
when = "(C > REF(C, 1) AND COUNT(RATEC < 0, 3) <= 2) OR MAIN_CHIP_TOTAL > 20"
bias = 0.7
"#,
            // Dead local inputs and local variable reassignment
            r#"
version = 5
[[strategy]]
name = "locals"
holder = "main"
direction = "sell"
when = "M := 2; UNUSED := HHV(H, M); TOP := MA(H, M); TOP := TOP + REF(TOP, 1); R := LLV(TOP, M); X := RATEC; X := X + 1; X > 1 AND R > 0"
bias = 1
"#,
            // Interleaved static, dynamic, and rate-history sell rules (sum-order preservation)
            r#"
version = 5
[[strategy]]
name = "static prefix"
holder = "main"
direction = "sell"
when = "RATEC > -5"
bias = 0.1
[[strategy]]
name = "dynamic mid"
holder = "main"
direction = "sell"
when = "MAIN_CHIP_TOTAL >= 0 AND RATEC < 10"
bias = 0.2
[[strategy]]
name = "rate history tail"
holder = "main"
direction = "sell"
when = "HHV(RATEH, 2) > 0"
bias = 0.3
[[strategy]]
name = "inventory ratio"
holder = "retail"
direction = "sell"
when = "MAIN_CHIP_RATIO >= 0 AND MAIN_CHIP_TOTAL > 0"
bias = 0.4
[[strategy]]
name = "stock tail"
holder = "retail"
direction = "sell"
when = "C > REF(C, 1)"
bias = 0.5
[[strategy]]
name = "buy"
holder = "main"
direction = "buy"
when = "COUNT(C > O, 2) > 0"
bias = 1
"#,
            // Point-rate eligible sell rules with stock and bucket conditions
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
        ];

        let row = sample_row_data();
        let settings = ChenChipConfig {
            warmup_days: 0,
            bucket_pct: 1.0,
        };
        let mut prefix = row.clone();
        prefix.trade_dates.truncate(3);
        for values in prefix.cols.values_mut() {
            values.truncate(3);
        }

        for toml_text in strategies {
            let config = ChipChangeConfig::from_toml_str(toml_text)
                .unwrap()
                .compile()
                .unwrap();
            let mut unoptimized = config.clone();
            unoptimized.sell_uses_point_rates = false;
            unoptimized.sell_uses_bucket_dynamic_state = true;
            unoptimized.sell_has_static_age = false;
            unoptimized.flat_sell_plan = None;
            unoptimized.sell_rate_fields = [true; 4];
            for strategy in &mut unoptimized.strategies {
                strategy.optimized_when_ast = strategy.when_ast.clone();
                strategy.assigned_names =
                    crate::data::collect_assigned_names_from_expr_program(&strategy.when_ast);
                strategy.cached_exprs.clear();
                strategy.bucket_cached_exprs.clear();
                strategy.stock_gate = None;
                strategy.age_condition = None;
                strategy.static_age_mask = None;
                if strategy.direction == ChipDirection::Sell {
                    strategy.sell_uses_dynamic_state = true;
                    strategy.sell_uses_stock_dynamic_only = false;
                    strategy.sell_uses_static_age = false;
                    strategy.sell_uses_bucket_dynamic = true;
                }
            }

            let full = compute_chen_chip_snapshots_with_compiled_config(
                &row,
                &row.trade_dates[0],
                &config,
                settings,
            )
            .unwrap();
            let reference = compute_chen_chip_snapshots_with_compiled_config(
                &row,
                &row.trade_dates[0],
                &unoptimized,
                settings,
            )
            .unwrap();
            assert_eq!(
                serde_json::to_string(&full).unwrap(),
                serde_json::to_string(&reference).unwrap()
            );

            let mut state = ChenChipFeatureState::default();
            let head = compute_chen_chip_snapshots_with_compiled_config_with_features(
                &prefix,
                &prefix.trade_dates[0],
                &config,
                settings,
                &mut state,
            )
            .unwrap();
            let mut restored: ChenChipFeatureState =
                serde_json::from_str(&serde_json::to_string(&state).unwrap()).unwrap();
            let mut ref_state: ChenChipFeatureState =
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
            let ref_tail =
                compute_chen_chip_snapshots_from_initial_bins_with_compiled_config_with_features(
                    &row,
                    &row.trade_dates[3],
                    &head.last().unwrap().bins,
                    &[],
                    &unoptimized,
                    settings,
                    &mut ref_state,
                )
                .unwrap();
            assert_eq!(
                serde_json::to_string(&tail).unwrap(),
                serde_json::to_string(&ref_tail).unwrap()
            );
            for (resumed, expected) in tail.iter().zip(&full[3..]) {
                assert_close(resumed.main_total, expected.main_total);
                match (resumed.main_avg_cost, expected.main_avg_cost) {
                    (Some(a), Some(b)) => assert_close(a, b),
                    (None, None) => {}
                    (a, b) => panic!("main_avg_cost mismatch: {a:?} vs {b:?}"),
                }
                assert_close(resumed.total_chips, 100.0);
            }
        }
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
    fn chip_change_config_rejects_invalid_protocol_and_expression() {
        for bad_version in [1, 4, 6] {
            assert!(
                ChipChangeConfig::from_toml_str(&format!(
                    "version = {bad_version}\nstrategy = []\n"
                ))
                .is_err()
            );
        }
        assert!(
            ChipChangeConfig::from_toml_str(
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
            .is_err()
        );
    }

    #[test]
    fn preference_rules_require_finite_bias() {
        let mut config = sample_config();
        for bad in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            config.strategy[0].bias = bad;
            assert!(config.compile().is_err());
        }
        config.strategy[0].bias = -0.5;
        assert!(config.compile().is_ok());
        let restored = ChipChangeConfig::from_toml_str(&toml::to_string(&config).unwrap()).unwrap();
        assert_eq!(restored.strategy[0].bias, -0.5);
    }
}
