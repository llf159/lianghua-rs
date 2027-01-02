use std::collections::BTreeMap;

use lianghua_model::scoring::{StrategyTriggerRow, TriggerFieldValue};

use crate::{
    expr::{
        eval::{Runtime, Truth, Value},
        parser::Stmts,
    },
    scoring::tools::rt_max_len,
};

pub mod rule_cache;
pub mod runner;
pub use crate::data::tools;

#[derive(Clone)]
pub struct CachedRuleField {
    pub key: String,
    pub expr_src: String,
    pub ast: Stmts,
    pub assigned_names: Vec<String>,
}

#[derive(Clone)]
pub struct CachedRule {
    pub id: String,
    pub name: String,
    pub tags: Vec<String>,
    pub when_src: String,
    pub when_ast: Stmts,
    pub when_assigned_names: Vec<String>,
    pub fields: Vec<CachedRuleField>,
}

impl CachedRule {
    pub fn expression_programs(&self) -> Vec<&Stmts> {
        let mut out = Vec::with_capacity(1 + self.fields.len());
        out.push(&self.when_ast);
        for field in &self.fields {
            out.push(&field.ast);
        }
        out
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

fn eval_program_isolated(
    rt: &mut Runtime,
    ast: &Stmts,
    assigned_names: &[String],
    label: &str,
) -> Result<Value, String> {
    let snapshots = snapshot_runtime_values(rt, assigned_names);
    let result = rt
        .eval_program(ast)
        .map_err(|error| format!("策略 {label}：{}", error.msg));
    restore_runtime_values(rt, &snapshots);
    result
}

enum EvaluatedFieldSeries {
    Bool(Vec<Truth>),
    Num(Vec<Option<f64>>),
}

impl EvaluatedFieldSeries {
    fn value_at(&self, index: usize) -> TriggerFieldValue {
        match self {
            Self::Bool(series) => match series.get(index).copied().unwrap_or(Truth::Unknown) {
                Truth::True => TriggerFieldValue::Bool(true),
                Truth::False => TriggerFieldValue::Bool(false),
                Truth::Unknown => TriggerFieldValue::Null,
            },
            Self::Num(series) => match series.get(index).copied().flatten() {
                Some(v) if v.is_finite() => TriggerFieldValue::Num(v),
                _ => TriggerFieldValue::Null,
            },
        }
    }
}

fn eval_field_series(
    field: &CachedRuleField,
    rule_name: &str,
    rt: &mut Runtime,
    len: usize,
) -> Result<EvaluatedFieldSeries, String> {
    let label = format!("{rule_name}.fields.{}", field.key);
    let value = eval_program_isolated(rt, &field.ast, &field.assigned_names, &label)?;
    match value {
        Value::Bool(_) | Value::BoolSeries(_) => {
            let series = Value::as_truth_series(&value, len)
                .map_err(|e| format!("策略 {label}：{}", e.msg))?
                .into_owned();
            Ok(EvaluatedFieldSeries::Bool(series))
        }
        _ => {
            let series = Value::as_num_series(&value, len)
                .map_err(|e| format!("策略 {label}：{}", e.msg))?
                .into_owned();
            Ok(EvaluatedFieldSeries::Num(series))
        }
    }
}

pub fn evaluate_cached_rule_triggers(
    rule: &CachedRule,
    ts_code: &str,
    trade_dates: &[String],
    start_index: usize,
    rt: &mut Runtime,
) -> Result<Vec<StrategyTriggerRow>, String> {
    let len = rt_max_len(rt);
    if len == 0 || start_index >= len || trade_dates.len() != len {
        return Ok(Vec::new());
    }

    let when_label = format!("{}.when", rule.name);
    let when_val =
        eval_program_isolated(rt, &rule.when_ast, &rule.when_assigned_names, &when_label)?;
    let hits = Value::as_bool_series(&when_val, len)
        .map_err(|e| format!("策略 {when_label}：{}", e.msg))?;

    let mut hit_indices = Vec::new();
    let mut streaks = Vec::new();
    let mut current_streak: i32 = 0;
    let mut missed_days: usize = 0;
    for (idx, &is_hit) in hits.iter().enumerate() {
        if is_hit {
            if current_streak > 0 && missed_days <= 3 {
                current_streak += 1;
            } else {
                current_streak = 1;
            }
            missed_days = 0;
            if idx >= start_index {
                hit_indices.push(idx);
                streaks.push(current_streak);
            }
        } else if current_streak > 0 {
            missed_days += 1;
            if missed_days > 3 {
                current_streak = 0;
            }
        }
    }

    if hit_indices.is_empty() {
        return Ok(Vec::new());
    }

    let mut evaluated_fields = Vec::with_capacity(rule.fields.len());
    for field in &rule.fields {
        let series = eval_field_series(field, &rule.name, rt, len)?;
        evaluated_fields.push((field.key.as_str(), series));
    }

    let mut out = Vec::with_capacity(hit_indices.len());
    for (pos, &idx) in hit_indices.iter().enumerate() {
        let fields_json = if evaluated_fields.is_empty() {
            "{}".to_string()
        } else {
            let mut map = BTreeMap::new();
            for (key, series) in &evaluated_fields {
                map.insert(*key, series.value_at(idx));
            }
            serde_json::to_string(&map).map_err(|e| format!("序列化触发字段失败:{e}"))?
        };
        out.push(StrategyTriggerRow {
            ts_code: ts_code.to_string(),
            trade_date: trade_dates[idx].clone(),
            rule_id: rule.id.clone(),
            rule_name: rule.name.clone(),
            streak: streaks[pos],
            fields_json,
        });
    }

    Ok(out)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use serde_json::json;

    use crate::{
        data::ScoreRule,
        expr::eval::{Runtime, Value},
        scoring::{evaluate_cached_rule_triggers, rule_cache::cache_rules},
    };

    fn make_rule(id: &str, when: &str, fields: &[(&str, &str)]) -> ScoreRule {
        ScoreRule {
            id: Some(id.into()),
            name: id.into(),
            enabled: true,
            tags: vec!["测试".into()],
            explain: "测试".into(),
            when: when.into(),
            fields: fields
                .iter()
                .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
                .collect::<BTreeMap<_, _>>(),
            progress_hint: None,
            intraday_watch: None,
            intraday_watch_hint: None,
            similarity_score: None,
            similarity_score_hint: None,
            five_day_score: None,
            five_day_score_hint: None,
            sector_score: None,
            sector_score_hint: None,
            composite_weights: None,
            composite_hint: None,
        }
    }

    #[test]
    fn evaluates_when_streak_and_fields() {
        let rules = cache_rules(vec![make_rule(
            "r1",
            "C >= 10",
            &[("pass", "C > 11"), ("level", "IF(C >= 12, 2, 1)")],
        )])
        .unwrap();

        let mut rt = Runtime::default();
        rt.vars.insert(
            "C".into(),
            Value::NumSeries(vec![
                Some(9.0),  // 0: miss
                Some(10.0), // 1: hit -> streak 1
                Some(12.0), // 2: hit -> streak 2
                Some(8.0),  // 3: miss (gap 1)
                Some(11.0), // 4: hit -> streak 3 (within 3-day gap)
                Some(8.0),  // 5: miss (gap 1)
                Some(8.0),  // 6: miss (gap 2)
                Some(8.0),  // 7: miss (gap 3)
                Some(11.0), // 8: hit -> streak 4 (exact 3-day gap)
                Some(8.0),  // 9: miss (gap 1)
                Some(8.0),  // 10: miss (gap 2)
                Some(8.0),  // 11: miss (gap 3)
                Some(8.0),  // 12: miss (gap 4 -> reset)
                Some(11.0), // 13: hit -> streak 1
            ]),
        );
        let dates: Vec<String> = (1..=14).map(|d| format!("202601{d:02}")).collect();

        let rows =
            evaluate_cached_rule_triggers(&rules[0], "000001.SZ", &dates, 0, &mut rt).unwrap();
        assert_eq!(rows.len(), 5);
        assert_eq!(rows[0].trade_date, "20260102");
        assert_eq!(rows[0].streak, 1);
        assert_eq!(rows[1].trade_date, "20260103");
        assert_eq!(rows[1].streak, 2);
        let parsed: serde_json::Value = serde_json::from_str(&rows[1].fields_json).unwrap();
        assert_eq!(parsed, json!({ "pass": true, "level": 2.0 }));
        assert_eq!(rows[2].trade_date, "20260105");
        assert_eq!(rows[2].streak, 3);
        assert_eq!(rows[3].trade_date, "20260109");
        assert_eq!(rows[3].streak, 4);
        assert_eq!(rows[4].trade_date, "20260114");
        assert_eq!(rows[4].streak, 1);
    }

    #[test]
    fn start_index_preserves_streak_from_warmup_prefix() {
        let rules = cache_rules(vec![make_rule("r1", "C >= 10", &[])]).unwrap();
        let mut rt = Runtime::default();
        rt.vars.insert(
            "C".into(),
            Value::NumSeries(vec![
                Some(10.0), // 0: hit (1)
                Some(9.0),  // 1: miss (gap 1)
                Some(12.0), // 2: hit (2) <- start_index
                Some(9.0),  // 3: miss (gap 1)
                Some(9.0),  // 4: miss (gap 2)
                Some(9.0),  // 5: miss (gap 3)
                Some(9.0),  // 6: miss (gap 4 -> reset)
                Some(13.0), // 7: hit (1)
            ]),
        );
        let dates: Vec<String> = (1..=8).map(|d| format!("2026010{d}")).collect();

        let rows =
            evaluate_cached_rule_triggers(&rules[0], "000001.SZ", &dates, 2, &mut rt).unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].trade_date, "20260103");
        assert_eq!(rows[0].streak, 2);
        assert_eq!(rows[0].fields_json, "{}");
        assert_eq!(rows[1].trade_date, "20260108");
        assert_eq!(rows[1].streak, 1);
    }

    #[test]
    fn isolates_runtime_variables_between_when_fields_and_rules() {
        let rules = cache_rules(vec![
            make_rule(
                "r1",
                "TMP := C + 100; C := C * 2; TMP > 105",
                &[("f1", "TMP := C + 1; C := 999; TMP"), ("f2", "C")],
            ),
            make_rule("r2", "C == 10", &[]),
        ])
        .unwrap();

        let mut rt = Runtime::default();
        let original = Value::NumSeries(vec![Some(10.0), Some(20.0)]);
        rt.vars.insert("C".into(), original.clone());
        let dates = vec!["20260101".to_string(), "20260102".to_string()];

        let r1_rows =
            evaluate_cached_rule_triggers(&rules[0], "000001.SZ", &dates, 0, &mut rt).unwrap();
        assert_eq!(r1_rows.len(), 2);
        let parsed: serde_json::Value = serde_json::from_str(&r1_rows[0].fields_json).unwrap();
        assert_eq!(parsed, json!({ "f1": 11.0, "f2": 10.0 }));
        assert!(!rt.vars.contains_key("TMP"));
        assert_eq!(rt.vars.get("C"), Some(&original));

        let r2_rows =
            evaluate_cached_rule_triggers(&rules[1], "000001.SZ", &dates, 0, &mut rt).unwrap();
        assert_eq!(r2_rows.len(), 1);
        assert_eq!(r2_rows[0].trade_date, "20260101");
    }

    #[test]
    fn serializes_unknown_and_non_finite_fields_as_null_and_short_circuits_zero_hits() {
        let rules = cache_rules(vec![
            make_rule(
                "nulls",
                "C > 0",
                &[
                    ("unk_bool", "X > 0"),
                    ("missing_num", "X"),
                    ("non_finite", "SQRT(-1)"),
                ],
            ),
            make_rule("zero_hits", "C > 100", &[("bad", "MISSING_VAR + 1")]),
        ])
        .unwrap();

        let mut rt = Runtime::default();
        rt.vars
            .insert("C".into(), Value::NumSeries(vec![Some(10.0)]));
        rt.vars.insert("X".into(), Value::NumSeries(vec![None]));
        let dates = vec!["20260101".to_string()];

        let rows =
            evaluate_cached_rule_triggers(&rules[0], "000001.SZ", &dates, 0, &mut rt).unwrap();
        assert_eq!(rows.len(), 1);
        let parsed: serde_json::Value = serde_json::from_str(&rows[0].fields_json).unwrap();
        assert_eq!(
            parsed,
            json!({ "unk_bool": null, "missing_num": null, "non_finite": null })
        );

        let no_hit_rows =
            evaluate_cached_rule_triggers(&rules[1], "000001.SZ", &dates, 0, &mut rt).unwrap();
        assert!(no_hit_rows.is_empty());
    }
}
