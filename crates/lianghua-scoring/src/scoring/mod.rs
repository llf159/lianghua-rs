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
    for (idx, &is_hit) in hits.iter().enumerate() {
        if is_hit {
            current_streak += 1;
            if idx >= start_index {
                hit_indices.push(idx);
                streaks.push(current_streak);
            }
        } else {
            current_streak = 0;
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

    use crate::{
        data::ScoreRule,
        expr::eval::{Runtime, Value},
        scoring::{evaluate_cached_rule_triggers, rule_cache::cache_rules},
    };

    #[test]
    fn evaluates_when_streak_and_fields() {
        let mut fields = BTreeMap::new();
        fields.insert("pass".to_string(), "C > 11".to_string());
        fields.insert("level".to_string(), "IF(C >= 12, 2, 1)".to_string());

        let rules = cache_rules(vec![ScoreRule {
            id: Some("r1".into()),
            name: "测试规则".into(),
            enabled: true,
            tags: vec!["抄底".into()],
            explain: "测试".into(),
            when: "C >= 10".into(),
            fields,
        }])
        .unwrap();

        let mut rt = Runtime::default();
        rt.vars.insert(
            "C".into(),
            Value::NumSeries(vec![
                Some(9.0),
                Some(10.0),
                Some(12.0),
                Some(8.0),
                Some(11.0),
            ]),
        );
        let dates: Vec<String> = ["20260101", "20260102", "20260103", "20260104", "20260105"]
            .into_iter()
            .map(String::from)
            .collect();

        let rows =
            evaluate_cached_rule_triggers(&rules[0], "000001.SZ", &dates, 0, &mut rt).unwrap();
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[0].trade_date, "20260102");
        assert_eq!(rows[0].streak, 1);
        assert_eq!(rows[1].trade_date, "20260103");
        assert_eq!(rows[1].streak, 2);
        assert!(rows[1].fields_json.contains("\"pass\":true"));
        assert!(rows[1].fields_json.contains("\"level\":2.0"));
        assert_eq!(rows[2].trade_date, "20260105");
        assert_eq!(rows[2].streak, 1);
    }
}
