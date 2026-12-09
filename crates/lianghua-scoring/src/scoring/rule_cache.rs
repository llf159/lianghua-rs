use std::collections::HashSet;

use crate::{
    data::{ScoreRule, collect_assigned_names_from_expr_program},
    scoring::{CachedRule, CachedRuleField},
};

pub fn cache_rule_build(
    source_dir: &str,
    strategy_path: Option<&str>,
) -> Result<Vec<CachedRule>, String> {
    cache_rules(ScoreRule::load_rules_with_strategy_path(
        source_dir,
        strategy_path,
    )?)
}

pub fn cache_rules(rules: Vec<ScoreRule>) -> Result<Vec<CachedRule>, String> {
    rules
        .into_iter()
        .map(|rule| {
            if rule.when.trim().is_empty() {
                return Err(format!("策略 {} 的 when 表达式不能为空", rule.name));
            }
            let when_prog = lianghua_core::tracking::TrackExpression::compile(
                &rule.when,
                &HashSet::new(),
            )
            .map_err(|error| format!("策略 {} when：{error}", rule.name))?;
            let when_ast = when_prog.program().clone();
            let when_assigned_names = collect_assigned_names_from_expr_program(&when_ast);

            let id = rule.effective_id().to_string();
            let mut cached_fields = Vec::with_capacity(rule.fields.len());
            for (key, expr_src) in rule.fields {
                if expr_src.trim().is_empty() {
                    return Err(format!("策略 {} fields.{key} 不能为空", rule.name));
                }
                let field_prog = lianghua_core::tracking::TrackExpression::compile(
                    &expr_src,
                    &HashSet::new(),
                )
                .map_err(|error| format!("策略 {} fields.{key}：{error}", rule.name))?;
                let ast = field_prog.program().clone();
                let assigned_names = collect_assigned_names_from_expr_program(&ast);
                cached_fields.push(CachedRuleField {
                    key,
                    expr_src,
                    ast,
                    assigned_names,
                });
            }

            Ok(CachedRule {
                id,
                name: rule.name,
                tags: rule.tags,
                when_src: rule.when,
                when_ast,
                when_assigned_names,
                fields: cached_fields,
            })
        })
        .collect()
}
