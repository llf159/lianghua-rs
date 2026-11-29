use crate::{
    data::{ScoreRule, collect_assigned_names_from_expr_program},
    scoring::CachedRule,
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
            if rule.score.trim().is_empty() {
                return Err(format!("评分公式 {} 不能为空", rule.name));
            }
            let program = lianghua_core::tracking::TrackExpression::compile(
                &rule.score,
                &std::collections::HashSet::new(),
            )
            .map_err(|error| format!("评分公式 {}：{error}", rule.name))?;
            let score_ast = program.program().clone();
            let assigned_names = collect_assigned_names_from_expr_program(&score_ast);
            Ok(CachedRule {
                name: rule.name,
                tag: rule.tag,
                score_src: rule.score,
                score_ast,
                assigned_names,
            })
        })
        .collect()
}
