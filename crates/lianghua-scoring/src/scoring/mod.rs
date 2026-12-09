use std::collections::HashMap;

use lianghua_model::scoring::SceneResolvedStage;

use crate::{
    data::{RuleStage, RuleTag, SceneDirection, ScoreScene},
    expr::{
        eval::{Runtime, Value},
        parser::Stmts,
    },
    scoring::tools::rt_max_len,
};

pub mod result_build;
pub mod rule_cache;
pub mod runner;
pub use crate::data::tools;
pub mod tracking;

#[derive(Debug, Default)]
pub struct RuleScoreSeries {
    pub name: String,
    pub series: Vec<f64>,
    pub triggered: Vec<bool>,
}

#[derive(Debug, Default)]
pub struct SceneScoreSeries {
    pub name: String,
    pub direction: SceneDirection,
    pub stage: Vec<Option<SceneResolvedStage>>,
    pub stage_score: Vec<f64>,
    pub risk_score: Vec<f64>,
    pub confirm_strength: Vec<f64>,
    pub risk_intensity: Vec<f64>,
    pub triggered: Vec<bool>,
}

#[derive(Debug, Clone)]
pub struct RuleSceneMeta {
    pub scene_name: String,
    pub stage: RuleStage,
}

#[derive(Clone)]
pub struct CachedRule {
    pub name: String,
    pub tag: RuleTag,
    pub score_src: String,
    pub score_ast: Stmts,
    pub assigned_names: Vec<String>,
}

impl CachedRule {
    pub fn expression_programs(&self) -> Vec<&Stmts> {
        vec![&self.score_ast]
    }
}

#[derive(Clone)]
enum RuntimeSnapshotEntry {
    Existing(String, Value),
    Missing(String),
}

fn snapshot_runtime_values(rt: &Runtime, names: &[String]) -> Vec<RuntimeSnapshotEntry> {
    names
        .iter()
        .map(|name| match rt.vars.get(name).cloned() {
            Some(value) => RuntimeSnapshotEntry::Existing(name.clone(), value),
            None => RuntimeSnapshotEntry::Missing(name.clone()),
        })
        .collect()
}

fn restore_runtime_values(rt: &mut Runtime, snapshots: &[RuntimeSnapshotEntry]) {
    for snapshot in snapshots {
        match snapshot {
            RuntimeSnapshotEntry::Existing(name, value) => {
                rt.vars.insert(name.clone(), value.clone());
            }
            RuntimeSnapshotEntry::Missing(name) => {
                rt.vars.remove(name);
            }
        }
    }
}

fn scoring_rule_cache(
    rule: &CachedRule,
    rt: &mut Runtime,
    availability: Option<&mut Vec<bool>>,
) -> Result<(Vec<f64>, Vec<bool>), String> {
    let len = rt_max_len(rt);
    let snapshots = snapshot_runtime_values(rt, &rule.assigned_names);
    let result = rt
        .eval_program(&rule.score_ast)
        .map_err(|error| format!("评分公式 {}：{}", rule.name, error.msg));
    restore_runtime_values(rt, &snapshots);
    let value = result?;
    if matches!(value, Value::Bool(_) | Value::BoolSeries(_)) {
        return Err(format!(
            "评分公式 {} 必须输出数值，请用 IF(条件, 分数, 0) 显式转换",
            rule.name
        ));
    }
    let values = Value::as_num_series(&value, len).map_err(|error| error.msg)?;
    if values.len() != len {
        return Err(format!("评分公式 {} 的结果长度与行情不一致", rule.name));
    }
    if let Some(availability) = availability {
        availability.extend(values.iter().map(|value| value.is_some_and(f64::is_finite)));
    }
    let scores = values
        .iter()
        .map(|value| value.filter(|value| value.is_finite()).unwrap_or(0.0))
        .collect::<Vec<_>>();
    let triggered = scores.iter().map(|score| *score != 0.0).collect();
    Ok((scores, triggered))
}

pub fn evaluate_cached_rule_scores(
    rule: &CachedRule,
    rt: &mut Runtime,
) -> Result<(Vec<f64>, Vec<bool>), String> {
    scoring_rule_cache(rule, rt, None)
}

/// Research needs to distinguish an unknown input window from a known non-hit.
/// The numeric expression evaluation is shared with production.
pub fn evaluate_cached_rule_scores_with_availability(
    rule: &CachedRule,
    rt: &mut Runtime,
) -> Result<(Vec<f64>, Vec<bool>, Vec<bool>), String> {
    let mut available = Vec::new();
    let (scores, triggered) = scoring_rule_cache(rule, rt, Some(&mut available))?;
    Ok((scores, triggered, available))
}

pub fn scoring_rules_details_cache(
    rt: &mut Runtime,
    rules_cache: &[CachedRule],
) -> Result<(Vec<f64>, Vec<RuleScoreSeries>), String> {
    let len = rt_max_len(rt);
    let mut total = vec![50.0; len];
    let mut details = Vec::with_capacity(rules_cache.len());

    for rule in rules_cache {
        let (score, triggered) = scoring_rule_cache(&rule, rt, None)?;
        let min_len = usize::min(total.len(), score.len());
        for i in 0..min_len {
            total[i] += score[i];
        }

        details.push(RuleScoreSeries {
            name: rule.name.clone(),
            series: score,
            triggered,
        });
    }

    Ok((total, details))
}

pub fn scoring_rules_total_cache(
    rt: &mut Runtime,
    rules_cache: &[CachedRule],
) -> Result<Vec<f64>, String> {
    let len = rt_max_len(rt);
    let mut total = vec![50.0; len];

    for rule in rules_cache {
        let (score, _) = scoring_rule_cache(rule, rt, None)?;
        let min_len = usize::min(total.len(), score.len());
        for i in 0..min_len {
            total[i] += score[i];
        }
    }

    Ok(total)
}

fn cross_stage_threshold(direction: SceneDirection, score: f64, threshold: f64) -> bool {
    if !score.is_finite() || !threshold.is_finite() {
        return false;
    }
    match direction {
        SceneDirection::Long => score >= threshold,
        SceneDirection::Short => score <= -threshold,
    }
}

fn calc_intensity(score: f64, threshold: f64) -> f64 {
    if !score.is_finite() || !threshold.is_finite() || threshold.abs() < (1e-12) {
        return 0.0;
    }
    score.abs() / threshold.abs()
}

pub fn build_scene_score_series(
    rule_scene_meta: &[RuleSceneMeta],
    rule_details: &[RuleScoreSeries],
    scenes: &[ScoreScene],
) -> Vec<SceneScoreSeries> {
    if scenes.is_empty() || rule_details.is_empty() {
        return Vec::new();
    }

    let len = rule_details
        .first()
        .map(|item| item.series.len())
        .unwrap_or_default();
    let mut scene_index = HashMap::with_capacity(scenes.len());
    let mut out: Vec<SceneScoreSeries> = scenes
        .iter()
        .enumerate()
        .map(|(index, scene)| {
            scene_index.insert(scene.name.clone(), index);
            SceneScoreSeries {
                name: scene.name.clone(),
                direction: scene.direction,
                stage: vec![None; len],
                stage_score: vec![0.0; len],
                risk_score: vec![0.0; len],
                confirm_strength: vec![0.0; len],
                risk_intensity: vec![0.0; len],
                triggered: vec![false; len],
            }
        })
        .collect();

    let mut has_trigger_rule = vec![vec![false; len]; scenes.len()];
    let mut has_confirm_rule = vec![vec![false; len]; scenes.len()];
    let mut has_fail_rule = vec![vec![false; len]; scenes.len()];

    for (rule_meta, detail) in rule_scene_meta.iter().zip(rule_details.iter()) {
        let Some(&scene_pos) = scene_index.get(&rule_meta.scene_name) else {
            continue;
        };
        let scene_row = &mut out[scene_pos];
        let min_len = usize::min(detail.series.len(), detail.triggered.len()).min(len);

        for i in 0..min_len {
            if !detail.triggered[i] {
                continue;
            }

            scene_row.triggered[i] = true;

            match rule_meta.stage {
                RuleStage::Base => {
                    scene_row.stage_score[i] += detail.series[i];
                }
                RuleStage::Trigger => {
                    scene_row.stage_score[i] += detail.series[i];
                    has_trigger_rule[scene_pos][i] = true;
                }
                RuleStage::Confirm => {
                    scene_row.stage_score[i] += detail.series[i];
                    has_confirm_rule[scene_pos][i] = true;
                }
                RuleStage::Risk => {
                    scene_row.risk_score[i] += detail.series[i];
                }
                RuleStage::Fail => {
                    scene_row.risk_score[i] += detail.series[i];
                    has_fail_rule[scene_pos][i] = true;
                }
            }
        }
    }

    for (scene_pos, scene) in scenes.iter().enumerate() {
        for i in 0..len {
            if !out[scene_pos].triggered[i] {
                continue;
            }
            let stage_score = out[scene_pos].stage_score[i];
            let risk_score = out[scene_pos].risk_score[i];
            out[scene_pos].confirm_strength[i] =
                calc_intensity(stage_score, scene.confirm_threshold);
            out[scene_pos].risk_intensity[i] = calc_intensity(risk_score, scene.fail_threshold);
            out[scene_pos].stage[i] = (|scene: &ScoreScene,
                                        stage_score: f64,
                                        risk_score: f64,
                                        has_trigger: bool,
                                        has_confirm: bool,
                                        has_fail: bool|
             -> Option<SceneResolvedStage> {
                if has_fail
                    && (|direction: SceneDirection, risk_score: f64, threshold: f64| -> bool {
                        if !risk_score.is_finite() || !threshold.is_finite() {
                            return false;
                        }
                        match direction {
                            SceneDirection::Long => risk_score <= -threshold,
                            SceneDirection::Short => risk_score >= threshold,
                        }
                    })(scene.direction, risk_score, scene.fail_threshold)
                {
                    return Some(SceneResolvedStage::Fail);
                }
                if has_confirm
                    && cross_stage_threshold(scene.direction, stage_score, scene.confirm_threshold)
                {
                    return Some(SceneResolvedStage::Confirm);
                }
                if has_trigger
                    && cross_stage_threshold(scene.direction, stage_score, scene.trigger_threshold)
                {
                    return Some(SceneResolvedStage::Trigger);
                }
                if has_trigger
                    && cross_stage_threshold(scene.direction, stage_score, scene.observe_threshold)
                {
                    return Some(SceneResolvedStage::Observe);
                }
                None
            })(
                scene,
                stage_score,
                risk_score,
                has_trigger_rule[scene_pos][i],
                has_confirm_rule[scene_pos][i],
                has_fail_rule[scene_pos][i],
            );
        }
    }

    out
}

#[cfg(test)]
mod tests {
    use super::rule_cache::cache_rules;
    use super::*;
    use crate::data::ScoreRule;

    #[test]
    fn numeric_scores_keep_fractional_negative_and_unknown_results() {
        let rule = cache_rules(vec![ScoreRule {
            id: None,
            name: "数值".into(),
            enabled: true,
            scene_name: "趋势".into(),
            stage: RuleStage::Base,
            score: "X := C / MA(C, 2) - 1; X * 3".into(),
            explain: "测试".into(),
            tag: RuleTag::Normal,
        }])
        .unwrap()
        .remove(0);
        let mut rt = Runtime::default();
        rt.vars.insert(
            "C".into(),
            Value::NumSeries(vec![Some(2.0), Some(6.0), Some(2.0), None]),
        );
        let (scores, hits, available) =
            evaluate_cached_rule_scores_with_availability(&rule, &mut rt).unwrap();
        assert_eq!(scores, vec![0.0, 1.5, -1.5, 0.0]);
        assert_eq!(hits, vec![false, true, true, false]);
        assert_eq!(available, vec![false, true, true, false]);
        assert!(!rt.vars.contains_key("X"));
        let (totals, details) = scoring_rules_details_cache(&mut rt, &[rule]).unwrap();
        assert_eq!(totals, vec![50.0, 51.5, 48.5, 50.0]);
        assert_eq!(details[0].series, scores);
    }

    #[test]
    fn numeric_scores_broadcast_constants_restore_inputs_and_reject_boolean_and_last() {
        let mut rule = cache_rules(vec![ScoreRule {
            id: None,
            name: "独立".into(),
            enabled: true,
            scene_name: "趋势".into(),
            stage: RuleStage::Base,
            score: "C := -2.5; C".into(),
            explain: "测试".into(),
            tag: RuleTag::Normal,
        }])
        .unwrap()
        .remove(0);
        let mut rt = Runtime::default();
        rt.vars
            .insert("C".into(), Value::NumSeries(vec![Some(1.0), Some(2.0)]));
        assert_eq!(
            evaluate_cached_rule_scores(&rule, &mut rt).unwrap().0,
            vec![-2.5, -2.5]
        );
        assert_eq!(Value::len_of(&rt.vars["C"]), 2);
        rule.score_ast = crate::expr::validation::parse_expression_program("C > 1").unwrap();
        assert!(
            evaluate_cached_rule_scores(&rule, &mut rt)
                .unwrap_err()
                .contains("必须输出数值")
        );
        assert!(
            lianghua_core::tracking::TrackExpression::compile("LAST(C, 0)", &Default::default())
                .is_err()
        );
    }
}
