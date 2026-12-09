use std::{
    collections::{BTreeMap, HashMap, HashSet, hash_map::DefaultHasher},
    fs,
    hash::{Hash, Hasher},
    path::Path,
    time::{SystemTime, UNIX_EPOCH},
};

use lianghua_core::{
    expr::eval::{Runtime, Value},
    tracking::{
        TrackExpression, TrackState,
        independent::{TrackDefinition, TrackProgram},
    },
};
use lianghua_model::scoring::TrackingScoreState;
use serde::{Deserialize, Serialize};

use super::{RuleSceneMeta, RuleScoreSeries, tools::cyq_chen_runtime_key_names};
use crate::data::{self, RuntimeKeyCollectOptions, ScoreConfig};

pub fn config_hash(config: &str) -> String {
    let mut hash = DefaultHasher::new();
    // Invalidate checkpoints when scoring/event semantics change.
    7u32.hash(&mut hash);
    config.hash(&mut hash);
    hash.finish().to_string()
}
pub fn input_stamp(source: &str) -> Result<u64, String> {
    let mut hash = DefaultHasher::new();
    for file in [
        "stock_data.db",
        "stock_data.db.wal",
        "cyq_chen.db",
        "cyq_chen.db.wal",
        "strategy_similarity.db",
        "strategy_similarity.db.wal",
        "stock_list.csv",
        "trade_calendar.csv",
        "score_rule.toml",
    ] {
        file.hash(&mut hash);
        match fs::metadata(Path::new(source).join(file)) {
            Ok(meta) => {
                meta.len().hash(&mut hash);
                meta.modified()
                    .map_err(|e| e.to_string())?
                    .duration_since(UNIX_EPOCH)
                    .map_err(|e| e.to_string())?
                    .as_nanos()
                    .hash(&mut hash);
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => 0u64.hash(&mut hash),
            Err(error) => return Err(error.to_string()),
        }
    }
    Ok(hash.finish())
}

#[derive(Serialize, Deserialize)]
pub struct RankingTrackCheckpoint {
    pub computed_at: u128,
    pub resumed: bool,
    pub signature: u64,
    pub states: BTreeMap<String, TrackState>,
}

pub struct ScoringTrackingPlan {
    tracks: Vec<(TrackDefinition, TrackProgram)>,
    scene_meta: Vec<RuleSceneMeta>,
    checkpoints: HashMap<String, (String, RankingTrackCheckpoint)>,
    pub(crate) calendar: Vec<String>,
    config_hash: String,
    stamp: String,
    computed_at: u128,
    config_path: std::path::PathBuf,
}

impl ScoringTrackingPlan {
    pub fn load(source: &str, strategy_path: Option<&str>, end: &str) -> Result<Self, String> {
        let cfg = ScoreConfig::load_with_strategy_path(source, strategy_path)?;
        let config = fs::read_to_string(data::resolve_strategy_path(source, strategy_path))
            .map_err(|e| e.to_string())?;
        let mut tracks = Vec::new();
        let mut scene_meta = Vec::new();
        for definition in cfg.track.into_iter().filter(|track| track.enabled) {
            if !cfg
                .scene
                .iter()
                .any(|scene| scene.name == definition.scene && scene.enabled)
            {
                continue;
            }
            scene_meta.push(RuleSceneMeta {
                scene_name: definition.scene.clone(),
                stage: serde_json::from_value(serde_json::Value::String(definition.stage.clone()))
                    .map_err(|e| e.to_string())?,
            });
            let program = TrackProgram::compile(&definition)?;
            tracks.push((definition, program));
        }
        let mut calendar = data::load_trade_date_list(source)?;
        calendar.retain(|date| date.as_str() <= end);
        calendar.sort();
        calendar.dedup();
        let config_hash = config_hash(&config);
        let mut checkpoints = HashMap::new();
        if !tracks.is_empty() && data::result_db_path(source).exists() {
            let conn =
                data::open_db_readonly(data::result_db_path(source)).map_err(|e| e.to_string())?;
            let exists: bool = conn.query_row("SELECT EXISTS(SELECT 1 FROM information_schema.tables WHERE table_name='strategy_tracking_state')", [], |row| row.get(0)).map_err(|e| e.to_string())?;
            if exists {
                let mut query = conn.prepare("SELECT ts_code, trade_date, state_json FROM strategy_tracking_state WHERE config_hash=?").map_err(|e| e.to_string())?;
                let rows = query
                    .query_map([&config_hash], |row| {
                        Ok((
                            row.get::<_, String>(0)?,
                            row.get::<_, String>(1)?,
                            row.get::<_, String>(2)?,
                        ))
                    })
                    .map_err(|e| e.to_string())?;
                for row in rows {
                    let (code, date, json) = row.map_err(|e| e.to_string())?;
                    let checkpoint = serde_json::from_str(&json)
                        .map_err(|e| format!("读取跟踪检查点失败：{e}"))?;
                    checkpoints.insert(code, (date, checkpoint));
                }
            }
        }
        Ok(Self {
            config_path: data::resolve_strategy_path(source, strategy_path),
            tracks,
            scene_meta,
            checkpoints,
            calendar,
            config_hash,
            stamp: input_stamp(source)?.to_string(),
            computed_at: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_err(|e| e.to_string())?
                .as_nanos(),
        })
    }

    pub fn ensure_unchanged(&self, source: &str) -> Result<(), String> {
        if self.is_empty() {
            return Ok(());
        }
        let config = fs::read_to_string(&self.config_path).map_err(|e| e.to_string())?;
        if self.stamp != input_stamp(source)?.to_string()
            || self.config_hash != config_hash(&config)
        {
            return Err("计算期间行情或配置发生变化，排名和跟踪结果均未提交，请重新计算".into());
        }
        Ok(())
    }

    pub fn refresh_stamp_after_maintenance(&self, source: &str) -> Result<(), String> {
        if self.is_empty() {
            return Ok(());
        }
        let stamp = input_stamp(source)?.to_string();
        if stamp != self.stamp {
            let conn = duckdb::Connection::open(data::result_db_path(source))
                .map_err(|e| e.to_string())?;
            conn.execute("UPDATE strategy_tracking_state SET input_stamp=? WHERE input_stamp=? AND config_hash=?", duckdb::params![stamp, self.stamp, self.config_hash])
                .map_err(|e| format!("更新跟踪维护水位失败:{e}"))?;
        }
        Ok(())
    }

    pub fn is_empty(&self) -> bool {
        self.tracks.is_empty()
    }

    pub fn warmup_need(&self, base: usize) -> Result<usize, String> {
        let mut need = base;
        for (definition, program) in &self.tracks {
            let expression_need = program
                .expressions()
                .into_iter()
                .map(|expression| {
                    lianghua_core::expr::validation::estimate_expression_warmup(
                        expression.program(),
                    )
                })
                .collect::<Result<Vec<_>, _>>()?
                .into_iter()
                .max()
                .unwrap_or(0);
            need = need.max(
                self.calendar
                    .len()
                    .saturating_sub(
                        self.calendar
                            .partition_point(|date| date < &definition.initialize_from),
                    )
                    .saturating_add(base.max(expression_need)),
            );
        }
        Ok(need)
    }

    pub fn score_rule_names(&self) -> impl Iterator<Item = String> + '_ {
        self.tracks
            .iter()
            .map(|(definition, _)| definition.score_name())
    }

    pub fn extend_scene_meta(&self, meta: &mut Vec<RuleSceneMeta>) {
        meta.extend(self.scene_meta.iter().cloned());
    }

    pub fn expressions(&self) -> Vec<&crate::expr::parser::Stmts> {
        self.tracks
            .iter()
            .flat_map(|(_, program)| program.expressions())
            .map(TrackExpression::program)
            .collect()
    }

    pub fn runtime_keys(&self) -> HashSet<String> {
        let mut injected = cyq_chen_runtime_key_names()
            .into_iter()
            .map(str::to_string)
            .collect::<Vec<_>>();
        injected.extend(["ZHANG", "TOTAL_MV_YI", "S_RANK"].map(str::to_string));
        injected.extend(
            self.tracks
                .iter()
                .flat_map(|(_, program)| program.context.iter().cloned()),
        );
        data::collect_runtime_keys_from_expr_programs(
            &self.expressions(),
            RuntimeKeyCollectOptions {
                always_keys: if self.is_empty() { &[] } else { &["C"] },
                injected_keys: &injected.iter().map(String::as_str).collect::<Vec<_>>(),
                aliases: &[],
            },
        )
    }

    fn signature_with_sorted_vars(
        &self,
        sorted_vars: &[(&String, &Value)],
        dates: &[String],
        end: &str,
    ) -> u64 {
        let mut hash = DefaultHasher::new();
        let sessions = self.calendar.partition_point(|date| date.as_str() <= end);
        self.calendar[..sessions].hash(&mut hash);
        let count = dates.partition_point(|date| date.as_str() <= end);
        dates[..count].hash(&mut hash);
        for &(key, value) in sorted_vars {
            key.hash(&mut hash);
            match value {
                Value::NumSeries(series) => {
                    let prefix = count.min(series.len());
                    for &v in &series[..prefix] {
                        v.filter(|x| x.is_finite()).map(f64::to_bits).hash(&mut hash);
                    }
                    for _ in prefix..count {
                        None::<u64>.hash(&mut hash);
                    }
                }
                Value::SharedNumSeries(series) => {
                    let prefix = count.min(series.len());
                    for &v in &series[..prefix] {
                        v.filter(|x| x.is_finite()).map(f64::to_bits).hash(&mut hash);
                    }
                    for _ in prefix..count {
                        None::<u64>.hash(&mut hash);
                    }
                }
                Value::NumWindow { values, range } => {
                    let slice = &values[range.clone()];
                    let prefix = count.min(slice.len());
                    for &v in &slice[..prefix] {
                        v.filter(|x| x.is_finite()).map(f64::to_bits).hash(&mut hash);
                    }
                    for _ in prefix..count {
                        None::<u64>.hash(&mut hash);
                    }
                }
                Value::BoolSeries(series) => {
                    let prefix = count.min(series.len());
                    for &v in &series[..prefix] {
                        v.as_num()
                            .filter(|x| x.is_finite())
                            .map(f64::to_bits)
                            .hash(&mut hash);
                    }
                    for _ in prefix..count {
                        None::<u64>.hash(&mut hash);
                    }
                }
                Value::Num(v) => {
                    let bits = v.is_finite().then(|| v.to_bits());
                    for _ in 0..count {
                        bits.hash(&mut hash);
                    }
                }
                Value::Bool(v) => {
                    let bits = v.as_num().filter(|x| x.is_finite()).map(f64::to_bits);
                    for _ in 0..count {
                        bits.hash(&mut hash);
                    }
                }
            }
        }
        hash.finish()
    }

    pub fn apply(
        &self,
        rt: &Runtime,
        dates: &[String],
        start: &str,
        code: &str,
        total: &mut [f64],
        details: &mut Vec<RuleScoreSeries>,
        save_checkpoint: bool,
    ) -> Result<Vec<TrackingScoreState>, String> {
        if self.is_empty() {
            return Ok(Vec::new());
        }
        let Some(as_of) = self.calendar.last() else {
            return Ok(Vec::new());
        };
        let mut sorted_vars: Option<Vec<(&String, &Value)>> = None;
        let resumed = self.checkpoints.get(code).filter(|(date, checkpoint)| {
            if !(date.as_str() < start
                && self.calendar.binary_search(date).is_ok()
                && self
                    .tracks
                    .iter()
                    .all(|(definition, _)| checkpoint.states.contains_key(&definition.id)))
            {
                return false;
            }
            let vars = sorted_vars.get_or_insert_with(|| {
                let mut vars = rt.vars.iter().collect::<Vec<_>>();
                vars.sort_unstable_by(|a, b| a.0.cmp(b.0));
                vars
            });
            checkpoint.signature == self.signature_with_sorted_vars(vars, dates, date)
        });
        let mut states = BTreeMap::new();
        for (definition, program) in &self.tracks {
            let resume = resumed.map(|(date, checkpoint)| {
                (
                    self.calendar.binary_search(date).unwrap(),
                    checkpoint.states[&definition.id].clone(),
                )
            });
            let (scores, state) =
                program.replay(definition, rt, dates, &self.calendar, start, resume)?;
            for (value, score) in total.iter_mut().zip(&scores) {
                *value += score;
            }
            details.push(RuleScoreSeries {
                name: definition.score_name(),
                triggered: scores.iter().map(|score| *score != 0.0).collect(),
                series: scores,
            });
            if save_checkpoint {
                states.insert(definition.id.clone(), state);
            }
        }
        if !save_checkpoint {
            return Ok(Vec::new());
        }
        let vars = sorted_vars.get_or_insert_with(|| {
            let mut vars = rt.vars.iter().collect::<Vec<_>>();
            vars.sort_unstable_by(|a, b| a.0.cmp(b.0));
            vars
        });
        let signature = self.signature_with_sorted_vars(vars, dates, as_of);
        let checkpoint = RankingTrackCheckpoint {
            computed_at: self.computed_at,
            resumed: resumed.is_some(),
            signature,
            states,
        };
        Ok(vec![TrackingScoreState {
            ts_code: code.into(),
            trade_date: as_of.clone(),
            config_hash: self.config_hash.clone(),
            input_stamp: self.stamp.clone(),
            state_json: serde_json::to_string(&checkpoint).map_err(|e| e.to_string())?,
        }])
    }
}
