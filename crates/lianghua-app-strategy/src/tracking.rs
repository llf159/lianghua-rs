use std::{
    collections::{BTreeMap, HashSet, hash_map::DefaultHasher},
    fs,
    hash::{Hash, Hasher},
    path::Path,
    sync::{Arc, Mutex},
    time::{SystemTime, UNIX_EPOCH},
};

use lianghua_core::{
    expr::eval::Value,
    tracking::{
        TrackExpression, TrackState,
        independent::{TrackDefinition, TrackProgram},
        value_at,
    },
};
use serde::{Deserialize, Serialize};

use crate::{
    data::{self, DataReader, RuntimeKeyCollectOptions, ScoreConfig},
    scoring,
};

use scoring::tracking::input_stamp;

static TRACKING_RUN: Mutex<()> = Mutex::new(());
// Bump when expression or event semantics change; cached states must then be replayed.
const TRACKING_VERSION: u32 = 7;

#[derive(Serialize)]
pub struct TrackingRow {
    pub track_id: String,
    pub ts_code: String,
    pub name: String,
    pub started: String,
    pub age: usize,
    pub observing: bool,
    pub captured: BTreeMap<String, f64>,
    pub completed: Vec<String>,
    pub stopped: Option<String>,
    pub reason: Option<String>,
    pub first_signal: Option<String>,
    pub signal_today: bool,
    pub eligible_today: bool,
    pub score: f64,
}

#[derive(Serialize)]
pub struct TrackingPage {
    pub definitions: Vec<TrackDefinition>,
    pub as_of: Option<String>,
    pub stale: bool,
    pub computed_symbols: usize,
    pub resumed_symbols: usize,
    pub warnings: Vec<String>,
    pub rows: Vec<TrackingRow>,
}

#[derive(Serialize, Deserialize)]
struct TrackingCheckpoint {
    signature: u64,
    states: BTreeMap<String, TrackState>,
}

#[derive(Serialize, Deserialize)]
struct TrackingSnapshot {
    version: u32,
    #[serde(default)]
    computed_at: u128,
    config: String,
    stamp: u64,
    as_of: String,
    calendar: Vec<String>,
    resumed_symbols: usize,
    warnings: Vec<String>,
    stocks: BTreeMap<String, TrackingCheckpoint>,
}

fn load_snapshot(source: &str) -> Result<Option<TrackingSnapshot>, String> {
    let mut snapshot = match fs::read(Path::new(source).join("strategy_tracking.json")) {
        Ok(bytes) => {
            let saved: TrackingSnapshot = serde_json::from_slice(&bytes).map_err(|e| {
                format!("跟踪快照损坏，请移走 strategy_tracking.json 后重新计算：{e}")
            })?;
            (saved.version == TRACKING_VERSION).then_some(saved)
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
        Err(error) => return Err(error.to_string()),
    };
    if data::result_db_path(source).exists() {
        let conn =
            data::open_db_readonly(data::result_db_path(source)).map_err(|e| e.to_string())?;
        let exists: bool = conn.query_row("SELECT EXISTS(SELECT 1 FROM information_schema.tables WHERE table_name='strategy_tracking_state')", [], |row| row.get(0)).map_err(|e| e.to_string())?;
        if exists {
            let config =
                fs::read_to_string(data::score_rule_path(source)).map_err(|e| e.to_string())?;
            let calendar_json: Option<String> = conn
                .query_row(
                    "SELECT MAX(calendar_json) FROM strategy_tracking_meta",
                    [],
                    |row| row.get(0),
                )
                .map_err(|e| format!("读取排名跟踪日历失败:{e}"))?;
            let calendar: Vec<String> =
                serde_json::from_str(calendar_json.as_deref().unwrap_or("[]"))
                    .map_err(|e| format!("排名跟踪日历损坏，请重新计算排名：{e}"))?;
            let mut stmt = conn.prepare("SELECT ts_code, trade_date, config_hash, input_stamp, state_json FROM strategy_tracking_state").map_err(|e| e.to_string())?;
            let rows = stmt
                .query_map([], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                        row.get::<_, String>(3)?,
                        row.get::<_, String>(4)?,
                    ))
                })
                .map_err(|e| e.to_string())?;
            let mut ranked: Option<TrackingSnapshot> = None;
            for row in rows {
                let (code, date, hash, stamp, json) = row.map_err(|e| e.to_string())?;
                if hash != scoring::tracking::config_hash(&config) {
                    continue;
                }
                let checkpoint: scoring::tracking::RankingTrackCheckpoint =
                    serde_json::from_str(&json)
                        .map_err(|e| format!("排名跟踪状态损坏，请重新计算排名：{e}"))?;
                let saved = ranked.get_or_insert_with(|| TrackingSnapshot {
                    version: TRACKING_VERSION,
                    computed_at: checkpoint.computed_at,
                    config: if hash == scoring::tracking::config_hash(&config) {
                        config.clone()
                    } else {
                        String::new()
                    },
                    stamp: stamp.parse().unwrap_or(0),
                    as_of: date.clone(),
                    calendar: calendar.clone(),
                    resumed_symbols: 0,
                    warnings: Vec::new(),
                    stocks: BTreeMap::new(),
                });
                if saved.as_of != date || saved.computed_at != checkpoint.computed_at {
                    return Err("排名跟踪快照不一致，请重新计算排名".into());
                }
                saved.resumed_symbols += usize::from(checkpoint.resumed);
                saved.stocks.insert(
                    code,
                    TrackingCheckpoint {
                        signature: checkpoint.signature,
                        states: checkpoint.states,
                    },
                );
            }
            if let Some(ranked) = ranked.filter(|ranked| {
                snapshot
                    .as_ref()
                    .is_none_or(|old| ranked.computed_at >= old.computed_at)
            }) {
                snapshot = Some(ranked);
            }
        }
    }
    if let Some(saved) = &snapshot {
        if saved.calendar.last() != Some(&saved.as_of)
            || saved.stocks.values().any(|stock| {
                stock
                    .states
                    .values()
                    .filter_map(|state| state.event.as_ref())
                    .any(|event| {
                        std::iter::once(event.started)
                            .chain(event.completed.iter().copied())
                            .chain(event.stopped)
                            .chain(event.first_signal)
                            .chain(event.score_started)
                            .any(|index| index >= saved.calendar.len())
                    })
            })
        {
            return Err("跟踪快照的交易日索引损坏，请重新计算跟踪或排名".into());
        }
    }
    Ok(snapshot)
}

pub fn get_strategy_tracking_page(source: &str) -> Result<TrackingPage, String> {
    let cfg = ScoreConfig::load(source)?;
    let config = fs::read_to_string(data::score_rule_path(source)).map_err(|e| e.to_string())?;
    let snapshot = load_snapshot(source)?;
    let names = lianghua_app_shared::build_name_map(source).unwrap_or_default();
    let mut rows = Vec::new();
    if let Some(snapshot) = &snapshot {
        for (code, checkpoint) in &snapshot.stocks {
            for (id, state) in &checkpoint.states {
                let Some(definition) = cfg.track.iter().find(|track| {
                    track.id == *id
                        && track.enabled
                        && cfg
                            .scene
                            .iter()
                            .any(|scene| scene.name == track.scene && scene.enabled)
                }) else {
                    continue;
                };
                let Some(event) = &state.event else {
                    continue;
                };
                rows.push(TrackingRow {
                    track_id: id.clone(),
                    ts_code: code.clone(),
                    name: names.get(code).cloned().unwrap_or_default(),
                    started: snapshot.calendar[event.started].clone(),
                    age: snapshot.calendar.len() - 1 - event.started,
                    observing: snapshot.calendar.len() - 1 - event.started <= definition.ttl,
                    captured: event.captured.clone(),
                    completed: event
                        .completed
                        .iter()
                        .map(|index| snapshot.calendar[*index].clone())
                        .collect(),
                    stopped: event.stopped.map(|index| snapshot.calendar[index].clone()),
                    reason: event.reason.clone(),
                    first_signal: event
                        .first_signal
                        .map(|index| snapshot.calendar[index].clone()),
                    signal_today: event.signal_today,
                    eligible_today: event.eligible_today,
                    score: if event.stopped.is_none() {
                        event.score
                    } else {
                        0.0
                    },
                });
            }
        }
    }
    rows.sort_by(|a, b| {
        b.signal_today
            .cmp(&a.signal_today)
            .then(a.stopped.is_some().cmp(&b.stopped.is_some()))
            .then(a.track_id.cmp(&b.track_id))
            .then(a.ts_code.cmp(&b.ts_code))
    });
    let stamp = input_stamp(source)?;
    Ok(TrackingPage {
        definitions: cfg.track,
        as_of: snapshot.as_ref().map(|s| s.as_of.clone()),
        stale: snapshot
            .as_ref()
            .is_none_or(|s| s.config != config || s.stamp != stamp),
        computed_symbols: snapshot.as_ref().map_or(0, |s| s.stocks.len()),
        resumed_symbols: snapshot.as_ref().map_or(0, |s| s.resumed_symbols),
        warnings: snapshot.map_or_else(Vec::new, |s| s.warnings),
        rows,
    })
}

pub fn save_strategy_track(source: &str, draft: TrackDefinition) -> Result<TrackingPage, String> {
    let _run = TRACKING_RUN.lock().map_err(|e| e.to_string())?;
    let mut file = super::manage::load_rule_file(source)?;
    TrackProgram::compile(&draft)?;
    if let Some(index) = file.track.iter().position(|track| track.id == draft.id) {
        file.track[index] = draft;
    } else {
        file.track.push(draft);
    }
    super::manage::save_rule_file(source, &file)?;
    get_strategy_tracking_page(source)
}

pub fn remove_strategy_track(source: &str, id: &str) -> Result<TrackingPage, String> {
    let _run = TRACKING_RUN.lock().map_err(|e| e.to_string())?;
    let mut file = super::manage::load_rule_file(source)?;
    let before = file.track.len();
    file.track.retain(|track| track.id != id);
    if before == file.track.len() {
        return Err("跟踪策略不存在".into());
    }
    super::manage::save_rule_file(source, &file)?;
    get_strategy_tracking_page(source)
}

pub fn run_strategy_tracking(
    source: &str,
    reference: Option<&str>,
) -> Result<TrackingPage, String> {
    let _run = TRACKING_RUN.lock().map_err(|e| e.to_string())?;
    let stamp = input_stamp(source)?;
    let config = fs::read_to_string(data::score_rule_path(source)).map_err(|e| e.to_string())?;
    let cfg = ScoreConfig::load(source)?;
    let tracks: Vec<_> = cfg
        .track
        .iter()
        .filter(|track| {
            track.enabled
                && cfg
                    .scene
                    .iter()
                    .any(|scene| scene.name == track.scene && scene.enabled)
        })
        .collect();
    if tracks.is_empty() {
        return Err("请先启用至少一个跟踪策略".into());
    }
    data::download_state::ensure_stock_data_ready_for_derived(source)?;
    let conn = data::open_db_readonly(data::source_db_path(source)).map_err(|e| e.to_string())?;
    let latest: Option<String> = conn
        .query_row(
            "SELECT MAX(trade_date) FROM stock_data WHERE adj_type='qfq'",
            [],
            |row| row.get(0),
        )
        .map_err(|e| e.to_string())?;
    drop(conn);
    let latest = latest.ok_or("没有前复权行情")?;
    let reference = match reference.filter(|value| !value.trim().is_empty()) {
        Some(date) => {
            lianghua_app_shared::normalize_trade_date(date).ok_or("日期须为YYYY-MM-DD或YYYYMMDD")?
        }
        None => latest.clone(),
    };
    if reference > latest {
        return Err(format!("参考日超出行情末日 {latest}"));
    }
    let mut calendar = data::load_trade_date_list(source)?;
    calendar.retain(|date| date <= &reference);
    calendar.sort();
    calendar.dedup();
    let as_of = calendar.last().cloned().ok_or("参考日前没有市场交易日")?;
    let previous = load_snapshot(source)?;
    if previous
        .as_ref()
        .is_some_and(|s| s.stamp == stamp && s.config == config && s.as_of == as_of)
    {
        return get_strategy_tracking_page(source);
    }
    let programs = tracks
        .iter()
        .map(|track| TrackProgram::compile(track))
        .collect::<Result<Vec<_>, _>>()?;
    let expressions: Vec<_> = programs
        .iter()
        .flat_map(TrackProgram::expressions)
        .map(TrackExpression::program)
        .collect();
    let chip_keys = scoring::tools::collect_used_cyq_chen_runtime_keys(&expressions);
    let plan = scoring::tracking::ScoringTrackingPlan::load(source, None, &as_of)?;
    let warmup_need = plan.warmup_need(scoring::tools::warmup_rows_estimate(source, None)?)?;
    let query_start = scoring::tools::calc_query_start_date(source, warmup_need, &as_of)?;

    scoring::runner::ensure_expression_dependencies_ready(
        source,
        &expressions,
        &chip_keys,
        &as_of,
        &as_of,
        warmup_need,
        None,
        "qfq",
    )?;
    let mut injected = scoring::tools::cyq_chen_runtime_key_names()
        .into_iter()
        .map(str::to_string)
        .collect::<Vec<_>>();
    injected.extend(["ZHANG", "TOTAL_MV_YI", "S_RANK"].map(str::to_string));
    injected.extend(
        programs
            .iter()
            .flat_map(|program| program.context.iter().cloned()),
    );
    let injected_refs = injected.iter().map(String::as_str).collect::<Vec<_>>();
    let required = data::collect_runtime_keys_from_expr_programs(
        &expressions,
        RuntimeKeyCollectOptions {
            always_keys: &["C"],
            injected_keys: &injected_refs,
            aliases: &[],
        },
    );
    let reader = DataReader::new_with_runtime_keys(source, &required)?;
    let symbols = reader.list_ts_code("qfq", &query_start, &as_of)?;
    let chips = scoring::tools::CyqChenFieldInjector::new(source, &chip_keys);
    let similarity = scoring::tools::SimilarityRankFieldInjector::new(
        source,
        expressions.iter().any(|expr| {
            crate::expr::validation::expression_input_identifiers(expr).contains("S_RANK")
        }),
    );
    let st_list = scoring::tools::load_st_list(source)?;
    let mut warnings = HashSet::new();
    let mut stocks = BTreeMap::new();
    let resumed_symbols = 0;
    for code in symbols {
        let mut row = reader.load_one(&code, "qfq", &query_start, &as_of)?;
        if row.trade_dates.len() < warmup_need.saturating_add(1) {
            row = reader.load_one_tail_rows(&code, "qfq", &as_of, warmup_need.saturating_add(1))?;
        }
        scoring::tools::inject_stock_extra_fields(&mut row, &code, st_list.contains(&code), None)?;
        warnings.extend(chips.inject(&mut row, &code));
        similarity.inject(&mut row, &code)?;
        let dates = row.trade_dates.clone();
        let mut rt = data::runtime::row_into_rt(row)?;
        for value in rt.vars.values_mut() {
            if let Value::NumSeries(series) = value {
                *value = Value::SharedNumSeries(Arc::new(std::mem::take(series)));
            }
        }
        let signature = {
            let mut hash = DefaultHasher::new();
            calendar.hash(&mut hash);
            let count = dates.partition_point(|date| date.as_str() <= as_of.as_str());
            dates[..count].hash(&mut hash);
            let mut keys = rt.vars.keys().collect::<Vec<_>>();
            keys.sort();
            for key in keys {
                key.hash(&mut hash);
                for day in 0..count {
                    value_at(&rt.vars[key], day)
                        .map(f64::to_bits)
                        .hash(&mut hash);
                }
            }
            hash.finish()
        };
        let mut states = BTreeMap::new();
        for (definition, program) in tracks.iter().zip(&programs) {
            let (_, state) = program.replay(definition, &rt, &dates, &calendar, &as_of, None)?;
            states.insert(definition.id.clone(), state);
        }
        stocks.insert(code, TrackingCheckpoint { signature, states });
    }
    if stamp != input_stamp(source)? {
        return Err("计算期间行情或配置发生变化，本次跟踪结果未保存，请重新计算".into());
    }
    let mut warnings = warnings.into_iter().collect::<Vec<_>>();
    warnings.sort();
    let snapshot = TrackingSnapshot {
        version: TRACKING_VERSION,
        computed_at: SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|e| e.to_string())?
            .as_nanos(),
        config,
        stamp,
        as_of,
        calendar,
        resumed_symbols,
        warnings,
        stocks,
    };
    let path = Path::new(source).join("strategy_tracking.json");
    let temp = path.with_extension("json.tmp");
    fs::write(
        &temp,
        serde_json::to_vec(&snapshot).map_err(|e| e.to_string())?,
    )
    .map_err(|e| e.to_string())?;
    fs::rename(&temp, &path).map_err(|e| e.to_string())?;
    get_strategy_tracking_page(source)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn independent_tracking_scores_scenes_resume_and_replay_revised_inputs() {
        let root = std::env::temp_dir().join(format!(
            "lianghua_independent_{}",
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(&root).unwrap();
        let source = root.to_str().unwrap();
        let definition: TrackDefinition = serde_json::from_value(serde_json::json!({
            "id":"process", "name":"独立过程", "enabled":true, "scene":"过程示例", "stage":"confirm", "explain":"独立过程", "initialize_from":"20240102",
            "start":"C > 0", "ttl":10, "max_age":12, "capture":{"A_LOW":"C"},
            "steps":[{"name":"整理","when":"AGE>=1","capture":{"A_HIGH":"C"}}],
            "signal":"C>A_HIGH", "score":"IF(SIGNAL_AGE>=0 AND SIGNAL_AGE<3, 3-SIGNAL_AGE, 0)"
        })).unwrap();
        let mut file: super::super::manage::StrategyRuleFile =
            toml::from_str("version = 2\n[[scene]]\nname = '过程示例'\ndirection = 'long'\nobserve_threshold = 1\ntrigger_threshold = 2\nconfirm_threshold = 3\nfail_threshold = 1\n[[track]]\nid = 'volume_process_example'\nname = '测试'\nenabled = true\nscene = '过程示例'\nstage = 'confirm'\nexplain = '测试'\ninitialize_from = '20210101'\nstart = '1'\nttl = 20\nmax_age = 30\ncapture = { A_LOW = 'L' }\nsignal = '1'\nscore = '1'").unwrap();
        file.track = vec![definition];
        super::super::manage::save_rule_file(source, &file).unwrap();
        fs::write(
            data::stock_list_path(source),
            "ts_code,symbol,name\n000001.SZ,000001,测试股\n",
        )
        .unwrap();
        let dates = [
            "20240102", "20240103", "20240104", "20240105", "20240108", "20240109",
        ]
        .map(str::to_string);
        fs::write(data::trade_calendar_path(source), dates.join("\n")).unwrap();
        let conn = duckdb::Connection::open(data::source_db_path(source)).unwrap();
        conn.execute_batch("CREATE TABLE stock_data(ts_code VARCHAR, trade_date VARCHAR, adj_type VARCHAR, open DOUBLE, high DOUBLE, low DOUBLE, close DOUBLE, vol DOUBLE, amount DOUBLE, pre_close DOUBLE, change DOUBLE, pct_chg DOUBLE, j DOUBLE)").unwrap();
        for (i, date) in dates.iter().enumerate() {
            conn.execute(
                "INSERT INTO stock_data VALUES ('000001.SZ',?,'qfq',10,20,9,?,100,10000,10,0,0,1)",
                duckdb::params![date, (10 + i) as f64],
            )
            .unwrap();
        }
        drop(conn);
        let (whole, details, scenes) = scoring::runner::scoring_single_period(
            source,
            None,
            "000001.SZ",
            "qfq",
            &dates[0],
            &dates[5],
        )
        .unwrap();
        assert_eq!(
            whole.iter().map(|row| row.total_score).collect::<Vec<_>>(),
            [50.0, 50.0, 53.0, 52.0, 51.0, 50.0]
        );
        assert!(
            details
                .iter()
                .any(|row| row.rule_name == "跟踪·独立过程" && row.rule_score == 3.0)
        );
        assert!(scenes.iter().any(|row| row.scene_name == "过程示例"));
        let (single, _, _) = scoring::runner::scoring_single_period(
            source,
            None,
            "000001.SZ",
            "qfq",
            &dates[4],
            &dates[4],
        )
        .unwrap();
        assert_eq!(single[0].total_score, whole[4].total_score);
        let plan = scoring::tracking::ScoringTrackingPlan::load(source, None, &dates[3]).unwrap();
        let rt = crate::expr::eval::Runtime {
            vars: std::collections::HashMap::from([(
                "C".into(),
                Value::NumSeries((10..16).map(|n| Some(n as f64)).collect()),
            )]),
        };
        let saved = plan
            .apply(
                &rt,
                &dates[..4],
                &dates[0],
                "000001.SZ",
                &mut [50.0; 4],
                &mut Vec::new(),
                true,
            )
            .unwrap()
            .remove(0);
        let results = duckdb::Connection::open(data::result_db_path(source)).unwrap();
        results.execute_batch("CREATE TABLE strategy_tracking_state(ts_code VARCHAR, trade_date VARCHAR, config_hash VARCHAR, input_stamp VARCHAR, state_json VARCHAR)").unwrap();
        results
            .execute(
                "INSERT INTO strategy_tracking_state VALUES (?,?,?,?,?)",
                duckdb::params![
                    saved.ts_code,
                    saved.trade_date,
                    saved.config_hash,
                    saved.input_stamp,
                    saved.state_json
                ],
            )
            .unwrap();
        drop(results);
        let plan = scoring::tracking::ScoringTrackingPlan::load(source, None, &dates[5]).unwrap();
        let mut total = [50.0; 6];
        let resumed = plan
            .apply(
                &rt,
                &dates,
                &dates[4],
                "000001.SZ",
                &mut total,
                &mut Vec::new(),
                true,
            )
            .unwrap()
            .remove(0);
        let checkpoint: scoring::tracking::RankingTrackCheckpoint =
            serde_json::from_str(&resumed.state_json).unwrap();
        assert!(checkpoint.resumed);
        assert_eq!(total[4..], [51.0, 50.0]);
        let mut revised = rt.clone();
        revised.vars.insert(
            "C".into(),
            Value::NumSeries(vec![
                Some(10.0),
                Some(30.0),
                Some(12.0),
                Some(13.0),
                Some(14.0),
                Some(15.0),
            ]),
        );
        let mut total = [50.0; 6];
        let replayed = plan
            .apply(
                &revised,
                &dates,
                &dates[4],
                "000001.SZ",
                &mut total,
                &mut Vec::new(),
                true,
            )
            .unwrap()
            .remove(0);
        let checkpoint: scoring::tracking::RankingTrackCheckpoint =
            serde_json::from_str(&replayed.state_json).unwrap();
        assert!(!checkpoint.resumed);
        assert_eq!(total[4..], [50.0, 50.0]);
        assert_eq!(
            checkpoint.states["process"]
                .event
                .as_ref()
                .unwrap()
                .captured["A_HIGH"],
            30.0
        );
        fs::remove_dir_all(root).unwrap();
    }
}
