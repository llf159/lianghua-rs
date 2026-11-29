use super::{ChenChipFeatureState, CompiledChipChangeConfig};
use crate::expr::eval::{Runtime, Value};
use lianghua_core::tracking::{
    PreparedTrackProgram, TrackDefinition, TrackProgram, TrackState, TrackStep,
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ChipEventGate {
    #[default]
    Observing,
    Confirmed,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChipEventStep {
    pub name: String,
    pub when: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChipEventConfig {
    pub start: String,
    pub ttl: usize,
    #[serde(default)]
    pub gate: ChipEventGate,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub capture: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub steps: Vec<ChipEventStep>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub invalidate: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub confirm: Option<String>,
}

impl ChipEventConfig {
    pub(super) fn compile(&self, index: usize) -> Result<(TrackDefinition, TrackProgram), String> {
        let definition = TrackDefinition {
            id: format!("chip_{index}"),
            name: format!("筹码事件{index}"),
            enabled: true,
            source: None,
            start: Some(self.start.clone()),
            ttl: self.ttl,
            max_age: None,
            capture: self.capture.clone(),
            invalidate: self.invalidate.clone(),
            eligible: None,
            steps: self
                .steps
                .iter()
                .map(|step| TrackStep {
                    name: step.name.clone(),
                    when: step.when.clone(),
                    points: 0.0,
                })
                .collect(),
            signal: self.confirm.clone(),
            points: 1.0,
            score_until: self.end.clone(),
        };
        let program = TrackProgram::compile(&definition)?;
        for expression in program.expressions() {
            for key in crate::expr::validation::expression_input_identifiers(expression.program()) {
                let key = key.to_ascii_uppercase();
                if key.starts_with("MAIN_")
                    || key.starts_with("RETAIL_")
                    || key.starts_with("BUCKET_")
                    || key.starts_with("RATE")
                    || (key.starts_with("CYQ_") && !key.starts_with("CYQ_MKT_"))
                {
                    return Err(format!(
                        "筹码事件条件仅支持行情与市场指标，不能读取动态库存或筹码结果：{key}；库存条件放在规则when中"
                    ));
                }
            }
        }
        Ok((definition, program))
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ChenChipEventSnapshot {
    pub rule_name: String,
    pub active: bool,
    pub age: usize,
    pub completed_steps: usize,
    pub confirmed: bool,
    pub captured: BTreeMap<String, f64>,
    pub stopped_reason: Option<String>,
}

pub(super) fn prepare_events<'a>(
    config: &'a CompiledChipChangeConfig,
    runtime: &Runtime,
    state: &mut ChenChipFeatureState,
) -> Result<Vec<Option<PreparedTrackProgram<'a>>>, String> {
    if config.events.iter().all(Option::is_none) {
        return Ok(Vec::new());
    }
    if state.events.is_empty() && state.observed_days > 0 {
        return Err("检查点缺少筹码事件状态，请从历史起点重建筹码".into());
    }
    if state.events.is_empty() {
        state
            .events
            .resize_with(config.events.len(), TrackState::default);
    }
    if state.events.len() != config.events.len() {
        return Err("筹码事件状态与策略不匹配，请重建筹码".into());
    }
    config
        .events
        .iter()
        .map(|event| {
            event
                .as_ref()
                .map(|(_, program)| program.prepare(runtime))
                .transpose()
        })
        .collect()
}

pub(super) fn advance_events(
    config: &CompiledChipChangeConfig,
    prepared: &[Option<PreparedTrackProgram<'_>>],
    state: &mut ChenChipFeatureState,
    runtime: &mut Runtime,
    buy_runtime: &mut Runtime,
    day: usize,
) -> Result<Vec<ChenChipEventSnapshot>, String> {
    let mut snapshots = Vec::new();
    for (index, prepared) in prepared.iter().enumerate() {
        let Some(prepared) = prepared else { continue };
        let (definition, _) = config.events[index].as_ref().unwrap();
        let event_state = &mut state.events[index];
        prepared.advance(
            event_state,
            definition,
            state.observed_days,
            Some(day),
            runtime,
            None,
        )?;
        let event = event_state.event.as_ref();
        let confirmed = event.is_some_and(|event| event.first_signal.is_some());
        let active = event.is_some_and(|event| event.stopped.is_none());
        let enabled = active
            && match config.strategies[index].event.as_ref().unwrap().gate {
                ChipEventGate::Observing => true,
                ChipEventGate::Confirmed => confirmed,
            };
        let key = config.strategies[index].event_key.as_ref().unwrap();
        runtime
            .vars
            .insert(key.clone(), Value::Num(if enabled { 1.0 } else { 0.0 }));
        buy_runtime
            .vars
            .insert(key.clone(), Value::Num(if enabled { 1.0 } else { 0.0 }));
        if let Some(event) = event {
            snapshots.push(ChenChipEventSnapshot {
                rule_name: config.strategies[index].name.clone(),
                active,
                age: state.observed_days - event.started,
                completed_steps: event.completed.len(),
                confirmed,
                captured: event.captured.clone(),
                stopped_reason: event.reason.clone(),
            });
        }
    }
    Ok(snapshots)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::data::cyq_chen::{
        ChenChipConfig, ChipChangeConfig,
        compute_chen_chip_snapshots_from_initial_bins_with_compiled_config_with_features,
        compute_chen_chip_snapshots_with_compiled_config_with_features,
        test_support::{assert_close, sample_row_data},
    };

    #[test]
    fn chip_foundation_event_freezes_steps_and_resumes() {
        let chip = ChipChangeConfig::from_toml_str(
            r#"
version = 4
sell_fallback = "proportional"
[independent_buy]
positive_strength=1.0
negative_strength=1.0
initial_main_pct=0.0

[[strategy]]
name = "确认后承接"
holder = "main"
direction = "buy"
when = "C > 0"
[strategy.effect]
kind = "evidence"
value = 1.0
[strategy.event]
start = "C = 10.1"
ttl = 6
gate = "confirmed"
confirm = "C > A_CLOSE * 1.1"
invalidate = "C < A_LOW"
[strategy.event.capture]
A_CLOSE = "C"
A_LOW = "L"
[[strategy.event.steps]]
name = "上涨"
when = "C > A_CLOSE"
"#,
        )
        .unwrap()
        .compile()
        .unwrap();
        let row = sample_row_data();
        let compute = ChenChipConfig {
            warmup_days: 0,
            bucket_pct: 1.0,
        };
        let mut state = ChenChipFeatureState::default();
        let full = compute_chen_chip_snapshots_with_compiled_config_with_features(
            &row,
            &row.trade_dates[0],
            &chip,
            compute,
            &mut state,
        )
        .unwrap();
        assert_eq!(full[1].events[0].age, 1); // Repeated start never renews the anchor.
        assert_eq!(full[2].events[0].completed_steps, 1);
        assert!(!full[2].events[0].confirmed);
        assert_eq!(full[3].events[0].captured["A_CLOSE"], 10.1);
        assert!(full[3].events[0].confirmed);
        assert_close(full[2].flow.as_ref().unwrap().main_bought, 0.0);
        assert_close(full[3].flow.as_ref().unwrap().main_bought, 10.0);
        let mut prefix = row.clone();
        prefix.trade_dates.truncate(3);
        for values in prefix.cols.values_mut() {
            values.truncate(3);
        }
        let mut prefix_state = ChenChipFeatureState::default();
        let prefix = compute_chen_chip_snapshots_with_compiled_config_with_features(
            &prefix,
            &row.trade_dates[0],
            &chip,
            compute,
            &mut prefix_state,
        )
        .unwrap();
        let mut restored =
            serde_json::from_str(&serde_json::to_string(&prefix_state).unwrap()).unwrap();
        let resumed =
            compute_chen_chip_snapshots_from_initial_bins_with_compiled_config_with_features(
                &row,
                &row.trade_dates[3],
                &prefix.last().unwrap().bins,
                &[],
                &chip,
                compute,
                &mut restored,
            )
            .unwrap();
        for (expected, actual) in full[3..].iter().zip(&resumed) {
            assert_close(expected.main_total, actual.main_total);
            assert_eq!(
                serde_json::to_value(&expected.events).unwrap(),
                serde_json::to_value(&actual.events).unwrap()
            );
        }
        let mut missing = prefix_state;
        missing.events.clear();
        assert!(
            compute_chen_chip_snapshots_from_initial_bins_with_compiled_config_with_features(
                &row,
                &row.trade_dates[3],
                &prefix.last().unwrap().bins,
                &[],
                &chip,
                compute,
                &mut missing,
            )
            .unwrap_err()
            .contains("缺少筹码事件状态")
        );
    }

    #[test]
    fn chip_foundation_event_stops_and_restarts_after_expiry() {
        let chip = ChipChangeConfig::from_toml_str(
            r#"
version = 4
[independent_buy]
positive_strength=0.1
negative_strength=0.1
initial_main_pct=50.0

[[strategy]]
name = "观察期间"
holder = "main"
direction = "buy"
when = "C > 0"
effect = { kind = "evidence", value = 1.0 }
[strategy.event]
start = "C > 0"
ttl = 2
end = "C > A_CLOSE"
[strategy.event.capture]
A_CLOSE = "C"
"#,
        )
        .unwrap()
        .compile()
        .unwrap();
        let row = sample_row_data();
        let snapshots = compute_chen_chip_snapshots_with_compiled_config_with_features(
            &row,
            &row.trade_dates[0],
            &chip,
            ChenChipConfig {
                warmup_days: 0,
                bucket_pct: 1.0,
            },
            &mut ChenChipFeatureState::default(),
        )
        .unwrap();
        assert!(snapshots[0].events[0].active);
        assert!(!snapshots[2].events[0].active);
        assert_eq!(
            snapshots[2].events[0].stopped_reason.as_deref(),
            Some("score_ended")
        );
        assert_close(
            snapshots[2].flow.as_ref().unwrap().main_bought,
            snapshots[1].main_total * 0.1,
        );
        assert_eq!(snapshots[3].events[0].age, 0);
        assert_eq!(snapshots[3].events[0].captured["A_CLOSE"], 11.4);
    }

    #[test]
    fn chip_foundation_effect_validation_and_event_inputs() {
        let source = r#"
version = 4
[independent_buy]
positive_strength=0.1
negative_strength=0.1
initial_main_pct=50.0

[[strategy]]
name = "卖出"
holder = "main"
direction = "sell"
when = "C > 0"
[strategy.effect]
kind = "sell_weight"
value = 2.0
"#;
        let config = ChipChangeConfig::from_toml_str(source).unwrap();
        assert_eq!(config.compile().unwrap().strategies[0].value, 2.0);
        let roundtrip =
            ChipChangeConfig::from_toml_str(&toml::to_string(&config).unwrap()).unwrap();
        assert_eq!(roundtrip.compile().unwrap().strategies[0].value, 2.0);
        assert!(
            ChipChangeConfig::from_toml_str(&source.replace("sell_weight", "evidence")).is_err()
        );
        let mut config = config;
        config.strategy[0].effect = super::super::ChipRuleEffect::Evidence(1.0);
        assert!(config.compile().unwrap_err().contains("不匹配"));
        let source =
            source.to_string() + "\n[strategy.event]\nstart=\"main_chip_total>0\"\nttl=5\n";
        assert!(ChipChangeConfig::from_toml_str(&source).is_err());
    }
}
