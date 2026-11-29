use std::collections::{BTreeMap, HashSet};

use serde::{Deserialize, Serialize};

use super::{PreparedTrackExpression, TrackEvent, TrackExpression, TrackState};
use crate::expr::eval::{Runtime, Value};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct TrackDefinition {
    pub id: String,
    pub name: String,
    pub enabled: bool,
    pub scene: String,
    pub stage: String,
    pub explain: String,
    /// Fixed replay origin; changing the requested output range must never change event identity.
    pub initialize_from: String,
    pub start: String,
    pub ttl: usize,
    pub max_age: usize,
    #[serde(default)]
    pub capture: BTreeMap<String, String>,
    #[serde(default)]
    pub steps: Vec<TrackStep>,
    pub signal: String,
    #[serde(default)]
    pub invalidate: Option<String>,
    #[serde(default)]
    pub eligible: Option<String>,
    #[serde(default)]
    pub end: Option<String>,
    pub score: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct TrackStep {
    pub name: String,
    pub when: String,
    #[serde(default)]
    pub capture: BTreeMap<String, String>,
}

impl TrackDefinition {
    pub fn score_name(&self) -> String {
        format!("跟踪·{}", self.name)
    }
}

#[derive(Debug, Clone)]
pub struct TrackProgram {
    pub context: HashSet<String>,
    start: TrackExpression,
    capture: BTreeMap<String, TrackExpression>,
    steps: Vec<(TrackExpression, BTreeMap<String, TrackExpression>)>,
    signal: TrackExpression,
    invalidate: TrackExpression,
    eligible: TrackExpression,
    end: TrackExpression,
    score: TrackExpression,
}

impl TrackProgram {
    pub fn compile(definition: &TrackDefinition) -> Result<Self, String> {
        if definition.id.is_empty()
            || !definition
                .id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
        {
            return Err("跟踪ID只能包含字母、数字、下划线或连字符".into());
        }
        if definition.name.trim().is_empty()
            || definition.scene.trim().is_empty()
            || definition.explain.trim().is_empty()
        {
            return Err("跟踪名称、场景和说明不能为空".into());
        }
        if !["base", "trigger", "confirm", "risk", "fail"].contains(&definition.stage.as_str()) {
            return Err("跟踪评分阶段非法".into());
        }
        let date = &definition.initialize_from;
        if date.len() != 8 || !date.bytes().all(|b| b.is_ascii_digit()) {
            return Err("跟踪初始化日期必须为有效的YYYYMMDD".into());
        }
        let year = date[..4].parse::<usize>().unwrap();
        let month = date[4..6].parse::<usize>().unwrap();
        let day = date[6..].parse::<usize>().unwrap();
        let days = match month {
            4 | 6 | 9 | 11 => 30,
            2 => {
                if year % 400 == 0 || (year % 4 == 0 && year % 100 != 0) {
                    29
                } else {
                    28
                }
            }
            1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
            _ => 0,
        };
        if year == 0 || day == 0 || day > days {
            return Err("跟踪初始化日期必须为有效的YYYYMMDD".into());
        }
        if definition.ttl == 0 || definition.max_age < definition.ttl {
            return Err("观察期限须大于0，总期限须不小于观察期限".into());
        }
        let mut context = ["AGE", "SCORE_AGE", "SIGNAL_AGE", "COMPLETED_STEPS"]
            .map(str::to_string)
            .into_iter()
            .collect::<HashSet<_>>();
        let mut available = context.clone();
        for name in definition
            .capture
            .keys()
            .chain(definition.steps.iter().flat_map(|step| step.capture.keys()))
        {
            if !name.starts_with("A_")
                || !name
                    .bytes()
                    .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_')
                || !context.insert(name.clone())
            {
                return Err(
                    "冻结变量须以A_开头，只含大写字母、数字、下划线，且起点与各步骤不能重名".into(),
                );
            }
        }
        let empty = HashSet::new();
        let start = TrackExpression::compile(&definition.start, &empty)?;
        let mut capture = BTreeMap::new();
        for (name, expression) in &definition.capture {
            let expression = TrackExpression::compile(expression, &empty)?;
            if expression.inputs.iter().any(|key| context.contains(key)) {
                return Err("起点冻结不能读取事件上下文".into());
            }
            capture.insert(name.clone(), expression);
            available.insert(name.clone());
        }
        if start.inputs.iter().any(|key| context.contains(key)) {
            return Err("起点不能读取事件上下文".into());
        }
        let mut names = HashSet::new();
        let mut steps = Vec::new();
        for step in &definition.steps {
            if step.name.trim().is_empty() || !names.insert(&step.name) {
                return Err("步骤名称不能为空或重复".into());
            }
            let when = TrackExpression::compile(&step.when, &context)?;
            let captures = step
                .capture
                .iter()
                .map(|(key, text)| Ok((key.clone(), TrackExpression::compile(text, &context)?)))
                .collect::<Result<BTreeMap<_, _>, String>>()?;
            if std::iter::once(&when).chain(captures.values()).any(|expr| {
                expr.inputs
                    .iter()
                    .any(|key| context.contains(key) && !available.contains(key))
            }) {
                return Err(
                    "步骤只能读取起点及此前已完成步骤的冻结值，不能读取本步或后续冻结值".into(),
                );
            }
            available.extend(step.capture.keys().cloned());
            steps.push((when, captures));
        }
        Ok(Self {
            start,
            capture,
            steps,
            signal: TrackExpression::compile(&definition.signal, &context)?,
            invalidate: TrackExpression::compile(
                definition.invalidate.as_deref().unwrap_or("0"),
                &context,
            )?,
            eligible: TrackExpression::compile(
                definition.eligible.as_deref().unwrap_or("1"),
                &context,
            )?,
            end: TrackExpression::compile(definition.end.as_deref().unwrap_or("0"), &context)?,
            score: TrackExpression::compile(&definition.score, &context)?,
            context,
        })
    }

    pub fn expressions(&self) -> Vec<&TrackExpression> {
        std::iter::once(&self.start)
            .chain(self.capture.values())
            .chain(
                self.steps
                    .iter()
                    .flat_map(|(when, capture)| std::iter::once(when).chain(capture.values())),
            )
            .chain([
                &self.signal,
                &self.invalidate,
                &self.eligible,
                &self.end,
                &self.score,
            ])
            .collect()
    }

    pub fn prepare(
        &self,
        definition: &TrackDefinition,
        input: &Runtime,
        dates: &[String],
    ) -> Result<PreparedTrackProgram, String> {
        // Pin recursive indicator initialization as well as event initialization. Earlier output
        // dates may load extra history; it must not silently change EMA values at the anchor.
        let expressions = self.expressions();
        let warmup = expressions
            .iter()
            .map(|expr| expr.warmup)
            .max()
            .unwrap_or(0);
        let origin = dates
            .partition_point(|date| date < &definition.initialize_from)
            .saturating_sub(warmup);
        let keys = expressions
            .iter()
            .flat_map(|expr| expr.inputs.iter())
            .filter(|key| !self.context.contains(*key))
            .map(String::as_str)
            .chain(std::iter::once("C"))
            .collect::<HashSet<_>>();
        let mut runtime = Runtime::default();
        for key in keys {
            let value = input
                .vars
                .get(key)
                .ok_or_else(|| format!("跟踪引用未知字段：{key}"))?;
            let value = match value {
                Value::NumSeries(values) => {
                    Value::NumSeries(values[origin.min(values.len())..].to_vec()).into_shared()
                }
                Value::SharedNumSeries(values) => Value::NumWindow {
                    values: std::sync::Arc::clone(values),
                    range: origin.min(values.len())..values.len(),
                },
                Value::NumWindow { values, range } => Value::NumWindow {
                    values: std::sync::Arc::clone(values),
                    range: range.start + origin.min(range.len())..range.end,
                },
                Value::BoolSeries(values) => {
                    Value::BoolSeries(values[origin.min(values.len())..].to_vec())
                }
                other => other.clone(),
            };
            runtime.vars.insert(key.into(), value);
        }
        let rt = &runtime;
        Ok(PreparedTrackProgram {
            origin,
            close: rt
                .vars
                .get("C")
                .ok_or("跟踪缺少C行情输入")?
                .clone()
                .into_shared(),
            start: self.start.prepare(rt, &self.context)?,
            capture: self
                .capture
                .iter()
                .map(|(key, expr)| Ok((key.clone(), expr.prepare(rt, &self.context)?)))
                .collect::<Result<_, String>>()?,
            steps: self
                .steps
                .iter()
                .map(|(when, capture)| {
                    Ok((
                        when.prepare(rt, &self.context)?,
                        capture
                            .iter()
                            .map(|(key, expr)| Ok((key.clone(), expr.prepare(rt, &self.context)?)))
                            .collect::<Result<_, String>>()?,
                    ))
                })
                .collect::<Result<_, String>>()?,
            signal: self.signal.prepare(rt, &self.context)?,
            invalidate: self.invalidate.prepare(rt, &self.context)?,
            eligible: self.eligible.prepare(rt, &self.context)?,
            end: self.end.prepare(rt, &self.context)?,
            score: self.score.prepare(rt, &self.context)?,
            context: self.context.clone(),
        })
    }

    pub fn replay(
        &self,
        definition: &TrackDefinition,
        rt: &Runtime,
        dates: &[String],
        calendar: &[String],
        output_start: &str,
        resume: Option<(usize, TrackState)>,
    ) -> Result<(Vec<f64>, TrackState), String> {
        let prepared = self.prepare(definition, rt, dates)?;
        let (begin, mut state) = resume.map_or_else(
            || {
                (
                    calendar.partition_point(|date| date < &definition.initialize_from),
                    TrackState::default(),
                )
            },
            |(session, state)| (session + 1, state),
        );
        let mut scores = vec![0.0; dates.len()];
        let mut index =
            dates.partition_point(|date| calendar.get(begin).is_some_and(|first| date < first));
        for (session, date) in calendar.iter().enumerate().skip(begin) {
            while index < dates.len() && dates[index] < *date {
                index += 1;
            }
            let quoted = (dates.get(index) == Some(date)).then_some(index);
            let score = prepared.advance(&mut state, definition, session, quoted)?;
            if date.as_str() >= output_start
                && let Some(index) = quoted
            {
                scores[index] = score;
            }
        }
        Ok((scores, state))
    }
}

pub struct PreparedTrackProgram {
    origin: usize,
    close: Value,
    start: PreparedTrackExpression,
    capture: BTreeMap<String, PreparedTrackExpression>,
    steps: Vec<(
        PreparedTrackExpression,
        BTreeMap<String, PreparedTrackExpression>,
    )>,
    signal: PreparedTrackExpression,
    invalidate: PreparedTrackExpression,
    eligible: PreparedTrackExpression,
    end: PreparedTrackExpression,
    score: PreparedTrackExpression,
    context: HashSet<String>,
}

impl PreparedTrackProgram {
    pub fn advance(
        &self,
        state: &mut TrackState,
        definition: &TrackDefinition,
        session: usize,
        index: Option<usize>,
    ) -> Result<f64, String> {
        if state.event.as_ref().is_some_and(|event| {
            event.stopped.is_some()
                || session.saturating_sub(event.started) > definition.max_age
                || (session.saturating_sub(event.started) > definition.ttl
                    && event.first_signal.is_none())
        }) {
            state.event = None;
        }
        let Some(index) = index
            .and_then(|index| index.checked_sub(self.origin))
            .filter(|index| super::value_at(&self.close, *index).is_some())
        else {
            if let Some(event) = &mut state.event {
                event.stopped = Some(session);
                event.reason = Some("missing_quote".into());
                event.score = 0.0;
                event.signal_today = false;
                event.eligible_today = false;
            }
            return Ok(0.0);
        };
        if state.event.is_none() {
            if self
                .start
                .evaluate(index, &BTreeMap::new())?
                .is_some_and(|v| v != 0.0)
            {
                let captured = self
                    .capture
                    .iter()
                    .map(|(name, expression)| {
                        expression
                            .evaluate_numeric(index, &BTreeMap::new())
                            .map(|value| value.map(|value| (name.clone(), value)))
                    })
                    .collect::<Result<Option<BTreeMap<_, _>>, _>>()?;
                if let Some(captured) = captured {
                    state.event = Some(TrackEvent {
                        started: session,
                        captured,
                        source_score: None,
                        completed: Vec::new(),
                        stopped: None,
                        reason: None,
                        first_signal: None,
                        signal_today: false,
                        eligible_today: false,
                        score: 0.0,
                        score_started: None,
                    });
                }
            }
        }
        let Some(event) = &mut state.event else {
            return Ok(0.0);
        };
        let mut context = self
            .context
            .iter()
            .map(|name| (name.clone(), f64::NAN))
            .collect::<BTreeMap<_, _>>();
        context.extend(event.captured.clone());
        context.extend([
            ("AGE".into(), (session - event.started) as f64),
            (
                "SCORE_AGE".into(),
                event.score_started.map_or(-1.0, |s| (session - s) as f64),
            ),
            (
                "SIGNAL_AGE".into(),
                event.first_signal.map_or(-1.0, |s| (session - s) as f64),
            ),
            ("COMPLETED_STEPS".into(), event.completed.len() as f64),
        ]);
        event.signal_today = false;
        event.eligible_today = false;
        event.score = 0.0;
        let invalid = self.invalidate.evaluate(index, &context)?;
        let end = self.end.evaluate(index, &context)?;
        if invalid != Some(0.0) || end != Some(0.0) {
            event.stopped = Some(session);
            event.reason = Some(
                if invalid.is_none() || end.is_none() {
                    "missing_evidence"
                } else if invalid != Some(0.0) {
                    "invalidated"
                } else {
                    "ended"
                }
                .into(),
            );
            return Ok(0.0);
        }
        if session > event.started
            && session - event.started <= definition.ttl
            && event.first_signal.is_none()
        {
            let eligible = self.eligible.evaluate(index, &context)?;
            event.eligible_today = eligible.is_some_and(|v| v != 0.0);
            if eligible.is_none() {
                event.stopped = Some(session);
                event.reason = Some("missing_evidence".into());
                return Ok(0.0);
            }
            if event.eligible_today {
                if let Some((when, capture)) = self.steps.get(event.completed.len()) {
                    match when.evaluate(index, &context)? {
                        Some(value) if value != 0.0 => {
                            let frozen = capture
                                .iter()
                                .map(|(name, expr)| {
                                    expr.evaluate_numeric(index, &context)
                                        .map(|value| value.map(|value| (name.clone(), value)))
                                })
                                .collect::<Result<Option<BTreeMap<_, _>>, _>>()?;
                            let Some(frozen) = frozen else {
                                event.stopped = Some(session);
                                event.reason = Some("missing_evidence".into());
                                return Ok(0.0);
                            };
                            event.captured.extend(frozen.clone());
                            context.extend(frozen);
                            event.completed.push(session);
                            context.insert("COMPLETED_STEPS".into(), event.completed.len() as f64);
                        }
                        None => {
                            event.stopped = Some(session);
                            event.reason = Some("missing_evidence".into());
                            return Ok(0.0);
                        }
                        _ => {}
                    }
                } else {
                    match self.signal.evaluate(index, &context)? {
                        Some(value) if value != 0.0 => {
                            event.first_signal = Some(session);
                            event.signal_today = true;
                            context.insert("SIGNAL_AGE".into(), 0.0);
                        }
                        None => {
                            event.stopped = Some(session);
                            event.reason = Some("missing_evidence".into());
                            return Ok(0.0);
                        }
                        _ => {}
                    }
                }
            }
        }
        // Missing score evidence suppresses today's contribution without destroying process memory.
        event.score = self.score.evaluate_numeric(index, &context)?.unwrap_or(0.0);
        if event.score != 0.0 {
            event.score_started.get_or_insert(session);
        }
        Ok(event.score)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn definition() -> TrackDefinition {
        TrackDefinition {
            id: "fixed_process".into(),
            name: "固定过程".into(),
            enabled: true,
            scene: "观察".into(),
            stage: "confirm".into(),
            explain: "测试过程".into(),
            initialize_from: "20240102".into(),
            start: "C > 0".into(),
            ttl: 10,
            max_age: 12,
            capture: BTreeMap::from([("A_LOW".into(), "C".into())]),
            steps: vec![TrackStep {
                name: "整理".into(),
                when: "AGE >= 1".into(),
                capture: BTreeMap::from([("A_HIGH".into(), "C".into())]),
            }],
            signal: "C > A_HIGH".into(),
            invalidate: Some("C < A_LOW".into()),
            eligible: None,
            end: None,
            score: "IF(SIGNAL_AGE >= 0 AND SIGNAL_AGE < 3, 3 - SIGNAL_AGE, 0)".into(),
        }
    }

    #[test]
    fn fixed_identity_step_freeze_daily_score_and_checkpoint_agree() {
        let definition = definition();
        let program = TrackProgram::compile(&definition).unwrap();
        let dates = [
            "20240102", "20240103", "20240104", "20240105", "20240108", "20240109", "20240110",
        ]
        .map(str::to_string);
        let rt = Runtime {
            vars: std::collections::HashMap::from([(
                "C".into(),
                Value::NumSeries((10..17).map(|n| Some(n as f64)).collect()),
            )]),
        };
        let (whole, state) = program
            .replay(&definition, &rt, &dates, &dates, &dates[0], None)
            .unwrap();
        assert_eq!(whole, [0.0, 0.0, 3.0, 2.0, 1.0, 0.0, 0.0]);
        let event = state.event.unwrap();
        assert_eq!(event.started, 0);
        assert_eq!(event.first_signal, Some(2));
        assert_eq!(event.completed, [1]);
        assert_eq!(event.captured["A_LOW"], 10.0);
        assert_eq!(event.captured["A_HIGH"], 11.0);
        // A zero daily score leaves the original event alive and blocks later starts.
        assert_eq!(event.stopped, None);
        let (single, single_state) = program
            .replay(&definition, &rt, &dates, &dates, &dates[6], None)
            .unwrap();
        assert_eq!(single[6], whole[6]);
        assert_eq!(single_state.event.as_ref().unwrap().first_signal, Some(2));
        let (_, checkpoint) = program
            .replay(&definition, &rt, &dates[..4], &dates[..4], &dates[0], None)
            .unwrap();
        let (resumed, resumed_state) = program
            .replay(
                &definition,
                &rt,
                &dates,
                &dates,
                &dates[4],
                Some((3, checkpoint)),
            )
            .unwrap();
        assert_eq!(resumed[4..], whole[4..]);
        assert_eq!(resumed_state.event.unwrap(), event);
    }

    #[test]
    fn endings_rearm_next_day_and_numeric_scores_do_not_latch() {
        let mut definition = definition();
        definition.end = Some("SIGNAL_AGE >= 2".into());
        definition.score = "IF(COMPLETED_STEPS >= 1, (C - A_HIGH) * -0.25, 0)".into();
        let dates = [
            "20240102", "20240103", "20240104", "20240105", "20240108", "20240109",
        ]
        .map(str::to_string);
        let rt = Runtime {
            vars: std::collections::HashMap::from([(
                "C".into(),
                Value::NumSeries((10..16).map(|n| Some(n as f64)).collect()),
            )]),
        };
        let program = TrackProgram::compile(&definition).unwrap();
        let (scores, stopped) = program
            .replay(&definition, &rt, &dates[..5], &dates[..5], &dates[0], None)
            .unwrap();
        assert_eq!(scores, [0.0, 0.0, -0.25, -0.5, 0.0]);
        assert_eq!(
            stopped.event.as_ref().unwrap().reason.as_deref(),
            Some("ended")
        );
        let (_, restarted) = program
            .replay(&definition, &rt, &dates, &dates, &dates[0], None)
            .unwrap();
        assert_eq!(restarted.event.unwrap().started, 5);
        definition.score = "C > A_LOW".into();
        assert!(
            TrackProgram::compile(&definition)
                .unwrap()
                .replay(&definition, &rt, &dates, &dates, &dates[0], None)
                .unwrap_err()
                .contains("score 必须返回数值")
        );
        definition.score = "EXIST(C > 0, 1)".into();
        assert!(
            TrackProgram::compile(&definition)
                .unwrap()
                .replay(&definition, &rt, &dates, &dates, &dates[0], None)
                .unwrap_err()
                .contains("score 必须返回数值")
        );
        definition.score = "LAST(C, 1)".into();
        assert!(TrackProgram::compile(&definition).is_err());
        definition = self::definition();
        definition.steps[0].when = "C > A_HIGH".into();
        assert!(
            TrackProgram::compile(&definition)
                .unwrap_err()
                .contains("本步或后续")
        );
    }

    #[test]
    fn missing_quote_stops_event_but_missing_score_only_suppresses_today() {
        let definition = definition();
        let dates = ["20240102", "20240103", "20240104"].map(str::to_string);
        let rt = Runtime {
            vars: std::collections::HashMap::from([(
                "C".into(),
                Value::NumSeries(vec![Some(10.0), None, Some(12.0)]),
            )]),
        };
        let program = TrackProgram::compile(&definition).unwrap();
        let (_, state) = program
            .replay(&definition, &rt, &dates[..2], &dates[..2], &dates[0], None)
            .unwrap();
        assert_eq!(
            state.event.unwrap().reason.as_deref(),
            Some("missing_quote")
        );
        let mut definition = definition;
        definition.score = "A_HIGH".into();
        let rt = Runtime {
            vars: std::collections::HashMap::from([(
                "C".into(),
                Value::NumSeries(vec![Some(10.0), Some(11.0), Some(12.0)]),
            )]),
        };
        let (scores, state) = TrackProgram::compile(&definition)
            .unwrap()
            .replay(&definition, &rt, &dates, &dates, &dates[0], None)
            .unwrap();
        assert_eq!(scores, [0.0, 11.0, 11.0]);
        assert_eq!(state.event.unwrap().stopped, None);
    }
    #[test]
    fn recursive_indicator_origin_does_not_follow_loaded_history() {
        let mut definition = definition();
        definition.initialize_from = "20240125".into();
        definition.score = "EMA(C,2)".into();
        let program = TrackProgram::compile(&definition).unwrap();
        let dates = (1..=31)
            .map(|day| format!("202401{day:02}"))
            .collect::<Vec<_>>();
        let values = (1..=31)
            .map(|day| Some(if day < 15 { 1000.0 } else { day as f64 }))
            .collect::<Vec<_>>();
        let rt = Runtime {
            vars: std::collections::HashMap::from([("C".into(), Value::NumSeries(values.clone()))]),
        };
        let (full, state) = program
            .replay(&definition, &rt, &dates, &dates, &dates[24], None)
            .unwrap();
        let warmup = program
            .expressions()
            .iter()
            .map(|expr| expr.warmup)
            .max()
            .unwrap();
        let origin = 24usize.saturating_sub(warmup);
        assert!(origin > 0);
        let limited = Runtime {
            vars: std::collections::HashMap::from([(
                "C".into(),
                Value::NumSeries(values[origin..].to_vec()),
            )]),
        };
        let (tail, tail_state) = program
            .replay(
                &definition,
                &limited,
                &dates[origin..],
                &dates,
                &dates[24],
                None,
            )
            .unwrap();
        assert_eq!(full[24..], tail[24 - origin..]);
        assert_eq!(state, tail_state);
    }
}
