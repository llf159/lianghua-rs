//! Compilation-only sharing. Values live for one evaluation, never across input changes.
use std::collections::{HashMap, HashSet};

use super::{
    eval::{EvalErr, Runtime, Value},
    parser::{BinaryOp, Expr, Stmt, Stmts, UnaryOp},
    validation::expression_input_identifiers,
};

/// Remove assignments whose values cannot affect this program's return value.
/// Callers publishing assignments to later programs must retain those assignments.
pub fn prune_unused_assignments(items: Vec<Stmt>) -> Stmts {
    let mut needed = HashSet::new();
    let last = items.len().saturating_sub(1);
    let mut retained = Vec::with_capacity(items.len());
    for (index, stmt) in items.into_iter().enumerate().rev() {
        let expr = match &stmt {
            Stmt::Assign { name, value } => {
                if !needed.remove(name) && index != last {
                    continue;
                }
                value
            }
            Stmt::Expr(expr) => expr,
        };
        needed.extend(expression_input_identifiers(&Stmts {
            item: vec![Stmt::Expr(expr.clone())],
        }));
        retained.push(stmt);
    }
    retained.reverse();
    Stmts { item: retained }
}

pub fn expr_contains_call(expr: &Expr) -> bool {
    match expr {
        Expr::Call { .. } => true,
        Expr::Unary { rhs, .. } => expr_contains_call(rhs),
        Expr::Binary { lhs, rhs, .. } => expr_contains_call(lhs) || expr_contains_call(rhs),
        Expr::Number(_) | Expr::Ident(_) => false,
    }
}

pub fn expr_depends_on_dynamic(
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

/// Share the static/dynamic tree walk; callers own the input scope and cache lifetime.
/// The callback runs only on maximal eligible subexpressions containing a call.
pub fn cache_static_subexpressions<E>(
    expr: Expr,
    eligible: &impl Fn(&Expr) -> bool,
    prepare: &mut impl FnMut(Expr) -> Result<Expr, E>,
) -> Result<Expr, E> {
    if expr_contains_call(&expr) && eligible(&expr) {
        return prepare(expr);
    }
    Ok(match expr {
        Expr::Call { name, args } => Expr::Call {
            name,
            args: args
                .into_iter()
                .map(|expr| cache_static_subexpressions(expr, eligible, prepare))
                .collect::<Result<_, _>>()?,
        },
        Expr::Unary { op, rhs } => Expr::Unary {
            op,
            rhs: Box::new(cache_static_subexpressions(*rhs, eligible, prepare)?),
        },
        Expr::Binary { op, lhs, rhs } => Expr::Binary {
            op,
            lhs: Box::new(cache_static_subexpressions(*lhs, eligible, prepare)?),
            rhs: Box::new(cache_static_subexpressions(*rhs, eligible, prepare)?),
        },
        other => other,
    })
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum Node {
    Number(u64),
    // Assignment generation, not just the spelling, identifies an input value.
    Ident(String, usize),
    Call(String, Vec<usize>),
    Unary(UnaryOp, usize),
    Binary(BinaryOp, usize, usize),
}

#[derive(Default)]
struct ExpressionGraph {
    index: HashMap<Node, usize>,
    nodes: Vec<Node>,
    uses: Vec<usize>,
    generations: HashMap<String, usize>,
}

impl ExpressionGraph {
    fn intern(&mut self, expr: &Expr) -> usize {
        let node = match expr {
            Expr::Number(value) => Node::Number(value.to_bits()),
            Expr::Ident(name) => {
                Node::Ident(name.clone(), *self.generations.get(name).unwrap_or(&0))
            }
            Expr::Call { name, args } => Node::Call(
                name.clone(),
                args.iter().map(|expr| self.intern(expr)).collect(),
            ),
            Expr::Unary { op, rhs } => Node::Unary(op.clone(), self.intern(rhs)),
            Expr::Binary { op, lhs, rhs } => {
                Node::Binary(op.clone(), self.intern(lhs), self.intern(rhs))
            }
        };
        if let Some(&id) = self.index.get(&node) {
            self.uses[id] += 1;
            return id;
        }
        let id = self.nodes.len();
        self.index.insert(node.clone(), id);
        self.nodes.push(node);
        self.uses.push(1);
        id
    }

    fn emit(
        &self,
        id: usize,
        names: &mut HashMap<usize, String>,
        occupied: &mut HashSet<String>,
        temporaries: &mut Vec<String>,
        statements: &mut Vec<Stmt>,
    ) -> Expr {
        if let Some(name) = names.get(&id) {
            return Expr::Ident(name.clone());
        }
        let expr = match &self.nodes[id] {
            Node::Number(bits) => Expr::Number(f64::from_bits(*bits)),
            Node::Ident(name, _) => Expr::Ident(name.clone()),
            Node::Call(name, args) => Expr::Call {
                name: name.clone(),
                args: args
                    .iter()
                    .map(|id| self.emit(*id, names, occupied, temporaries, statements))
                    .collect(),
            },
            Node::Unary(op, rhs) => Expr::Unary {
                op: op.clone(),
                rhs: Box::new(self.emit(*rhs, names, occupied, temporaries, statements)),
            },
            Node::Binary(op, lhs, rhs) => Expr::Binary {
                op: op.clone(),
                lhs: Box::new(self.emit(*lhs, names, occupied, temporaries, statements)),
                rhs: Box::new(self.emit(*rhs, names, occupied, temporaries, statements)),
            },
        };
        if self.uses[id] > 1 && matches!(self.nodes[id], Node::Call(_, _)) {
            let mut suffix = occupied.len();
            let name = loop {
                let candidate = format!("__EXPR_CACHE_{suffix}");
                if occupied.insert(candidate.clone()) {
                    break candidate;
                }
                suffix += 1;
            };
            statements.push(Stmt::Assign {
                name: name.clone(),
                value: expr,
            });
            temporaries.push(name.clone());
            names.insert(id, name.clone());
            Expr::Ident(name)
        } else {
            expr
        }
    }
}

#[derive(Debug, Clone)]
pub struct CompiledExpression {
    program: Stmts,
    temporary_names: Vec<String>,
}

impl CompiledExpression {
    /// Compile once and reuse the immutable plan across stocks.
    /// `private_locals` allows dead assignment removal for scoped score/track formulas.
    /// Indicators publishing intermediate assignments must pass false.
    pub fn compile(program: &Stmts, private_locals: bool, reserved: &HashSet<String>) -> Self {
        let source = if private_locals {
            prune_unused_assignments(program.item.clone())
        } else {
            program.clone()
        };
        if source.item.iter().all(|stmt| {
            !expr_contains_call(match stmt {
                Stmt::Assign { value, .. } | Stmt::Expr(value) => value,
            })
        }) {
            return Self {
                program: source,
                temporary_names: Vec::new(),
            };
        }
        let mut occupied = expression_input_identifiers(program);
        occupied.extend(reserved.iter().cloned());
        let mut graph = ExpressionGraph::default();
        let mut roots = Vec::with_capacity(source.item.len());
        for (index, stmt) in source.item.iter().enumerate() {
            let (name, value) = match stmt {
                Stmt::Assign { name, value } => (Some(name), value),
                Stmt::Expr(value) => (None, value),
            };
            roots.push((name.cloned(), graph.intern(value)));
            if let Some(name) = name {
                occupied.insert(name.clone());
                graph.generations.insert(name.clone(), index + 1);
            }
        }
        let mut names = HashMap::new();
        let mut temporary_names = Vec::new();
        let mut items = Vec::with_capacity(source.item.len());
        for (name, id) in roots {
            let value = graph.emit(
                id,
                &mut names,
                &mut occupied,
                &mut temporary_names,
                &mut items,
            );
            items.push(match name {
                Some(name) => Stmt::Assign { name, value },
                None => Stmt::Expr(value),
            });
        }
        Self {
            program: Stmts { item: items },
            temporary_names,
        }
    }

    pub fn program(&self) -> &Stmts {
        &self.program
    }

    /// Retain public assignments, restoring all internal slots even after an error.
    pub fn evaluate(&self, runtime: &mut Runtime) -> Result<Value, EvalErr> {
        let previous = self
            .temporary_names
            .iter()
            .map(|name| runtime.vars.remove(name))
            .collect::<Vec<_>>();
        let result = runtime.eval_program(&self.program);
        for (name, previous) in self.temporary_names.iter().zip(previous) {
            if let Some(value) = previous {
                runtime.vars.insert(name.clone(), value);
            } else {
                runtime.vars.remove(name);
            }
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::expr::validation::parse_expression_program;

    #[test]
    fn compiled_expression_matches_unoptimized_evaluation_across_reassignments() {
        for expression in [
            "MA(C,3)+MA(C,3)+REF(MA(C,3),1)",
            "A:=MA(C,3); B:=MA(C,3); C:=C+1; A+B+MA(C,3)",
            "N:=3; A:=MA(C,N); N:=2; A+MA(C,N)+MA(C,N)",
            "X:=REF(C,1); X:=X+1; REF(X,1)+REF(X,1)",
            "COUNT(C>REF(C,1),3)+COUNT(C>REF(C,1),3)",
            "EXIST(C>0,2) OR EXIST(C>0,2)",
        ] {
            let program = parse_expression_program(expression).unwrap();
            let compiled = CompiledExpression::compile(&program, false, &HashSet::new());
            for offset in [0.0, 10.0] {
                let mut actual = Runtime::default();
                actual.vars.insert(
                    "C".into(),
                    Value::NumSeries(vec![
                        Some(offset + 1.),
                        None,
                        Some(offset + 3.),
                        Some(offset + 4.),
                        Some(offset + 5.),
                    ]),
                );
                let mut expected = actual.clone();
                let left = compiled.evaluate(&mut actual).unwrap();
                let right = expected.eval_program(&program).unwrap();
                assert_eq!(
                    matches!(left, Value::Bool(_) | Value::BoolSeries(_)),
                    matches!(right, Value::Bool(_) | Value::BoolSeries(_)),
                );
                assert_eq!(
                    Value::as_num_series(&left, 5).unwrap(),
                    Value::as_num_series(&right, 5).unwrap(),
                    "{expression}"
                );
                assert_eq!(actual.vars, expected.vars, "{expression}");
            }
        }
    }

    #[test]
    fn private_vs_public_locals_and_reserved_names_are_preserved_across_success_and_error() {
        let program =
            parse_expression_program("UNUSED:=MA(C,100); KEEP:=MA(C,2); KEEP+MA(C,2)").unwrap();
        let reserved = HashSet::from(["GUARDED".to_string()]);
        let public = CompiledExpression::compile(&program, false, &reserved);
        let private = CompiledExpression::compile(&program, true, &reserved);

        let mut base = Runtime::default();
        base.vars.insert(
            "C".into(),
            Value::NumSeries(vec![Some(1.), Some(2.), Some(3.)]),
        );
        base.vars.insert("GUARDED".into(), Value::Num(42.));

        let mut pub_rt = base.clone();
        let pub_val = public.evaluate(&mut pub_rt).unwrap();
        let mut priv_rt = base.clone();
        let priv_val = private.evaluate(&mut priv_rt).unwrap();

        assert_eq!(
            Value::as_num_series(&pub_val, 3).unwrap(),
            Value::as_num_series(&priv_val, 3).unwrap()
        );
        assert!(pub_rt.vars.contains_key("UNUSED"));
        assert!(pub_rt.vars.contains_key("KEEP"));
        assert!(!priv_rt.vars.contains_key("UNUSED"));
        assert!(priv_rt.vars.contains_key("KEEP"));
        assert_eq!(pub_rt.vars.get("GUARDED"), Some(&Value::Num(42.)));
        assert_eq!(priv_rt.vars.get("GUARDED"), Some(&Value::Num(42.)));

        let mut err_rt = Runtime::default();
        err_rt.vars.insert("GUARDED".into(), Value::Num(42.));
        assert!(public.evaluate(&mut err_rt).is_err());
        assert_eq!(err_rt.vars.len(), 1);
        assert_eq!(err_rt.vars.get("GUARDED"), Some(&Value::Num(42.)));
    }
}
