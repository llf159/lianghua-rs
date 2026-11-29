use std::{
    collections::{HashMap, HashSet},
    fs,
    path::PathBuf,
};

use lianghua_core::tracking::{TrackExpression, independent::TrackDefinition};
use serde::{Deserialize, Serialize};

use crate::expr::eval::Value;
use crate::expr::validation::{estimate_expression_warmup, expression_input_identifiers};
use crate::{
    data::{DataReader, RuleStage, SceneDirection, ScoreConfig, score_rule_path},
    scoring::tools::{
        SimilarityRankFieldInjector, collect_used_cyq_chen_runtime_keys,
        inject_optional_cyq_chen_fields, inject_stock_extra_fields, load_st_list,
        load_total_share_map, rt_max_len,
    },
};

const DEFAULT_ADJ_TYPE: &str = "qfq";

#[derive(Debug, Clone, Serialize)]
pub struct StrategyManageSceneItem {
    pub index: usize,
    pub name: String,
    pub enabled: bool,
    pub direction: String,
    pub observe_threshold: f64,
    pub trigger_threshold: f64,
    pub confirm_threshold: f64,
    pub fail_threshold: f64,
    pub rule_count: usize,
}

#[derive(Debug, Clone, Deserialize)]
pub struct StrategyManageSceneDraft {
    pub name: String,
    #[serde(default = "default_enabled")]
    pub enabled: bool,
    pub direction: String,
    pub observe_threshold: f64,
    pub trigger_threshold: f64,
    pub confirm_threshold: f64,
    pub fail_threshold: f64,
}

#[derive(Debug, Clone, Serialize)]
pub struct StrategyManageRuleItem {
    pub index: usize,
    pub name: String,
    pub enabled: bool,
    pub scene_name: String,
    pub stage: String,
    pub score: String,
    pub explain: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StrategyManageRuleDraft {
    pub name: String,
    #[serde(default = "default_enabled")]
    pub enabled: bool,
    pub scene_name: String,
    pub stage: String,
    pub score: String,
    pub explain: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct StrategyManagePageData {
    pub scenes: Vec<StrategyManageSceneItem>,
    pub rules: Vec<StrategyManageRuleItem>,
    pub tracks: Vec<TrackDefinition>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct StrategyManageRefactorDraft {
    pub scenes: Vec<StrategyManageSceneDraft>,
    pub rules: Vec<StrategyManageRuleDraft>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub(super) struct StrategyRuleFile {
    version: u32,
    scene: Vec<StrategyRuleFileScene>,
    pub(super) rule: Vec<StrategyRuleFileRule>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) track: Vec<TrackDefinition>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
struct StrategyRuleFileScene {
    name: String,
    #[serde(default = "default_enabled", skip_serializing_if = "is_enabled")]
    enabled: bool,
    direction: SceneDirection,
    observe_threshold: f64,
    trigger_threshold: f64,
    confirm_threshold: f64,
    fail_threshold: f64,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct StrategyRuleFileRule {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) id: Option<String>,
    pub(super) name: String,
    #[serde(default = "default_enabled", skip_serializing_if = "is_enabled")]
    enabled: bool,
    #[serde(rename = "scene")]
    scene_name: String,
    stage: RuleStage,
    score: String,
    explain: String,
}

fn default_enabled() -> bool {
    true
}

fn is_enabled(enabled: &bool) -> bool {
    *enabled
}

pub(super) fn load_rule_file(source_path: &str) -> Result<StrategyRuleFile, String> {
    let path = score_rule_path(source_path);
    let text = fs::read_to_string(&path)
        .map_err(|e| format!("读取策略规则文件失败: path={}, err={e}", path.display()))?;
    let file = parse_rule_file_text(&text).map_err(|e| format!("解析策略规则文件失败: {e}"))?;
    if file.version != 2 {
        return Err("普通评分仅支持 version=2，请重写 score 公式".into());
    }
    Ok(file)
}

fn parse_rule_file_text(text: &str) -> Result<StrategyRuleFile, toml::de::Error> {
    toml::from_str(text)
}

pub(super) fn save_rule_file(source_path: &str, file: &StrategyRuleFile) -> Result<(), String> {
    let path = score_rule_path(source_path);
    let text = toml::to_string_pretty(file).map_err(|e| format!("序列化策略规则文件失败: {e}"))?;
    let parsed: ScoreConfig = toml::from_str(&text).map_err(|e| format!("策略配置错误：{e}"))?;
    ScoreConfig::validate(&parsed)?;
    let temp_path = path.with_extension("toml.tmp");
    fs::write(&temp_path, text).map_err(|e| {
        format!(
            "写入策略规则临时文件失败: path={}, err={e}",
            temp_path.display()
        )
    })?;
    fs::rename(&temp_path, &path)
        .map_err(|e| format!("替换策略规则文件失败: path={}, err={e}", path.display()))
}

fn parse_scene_direction(direction: &str) -> Result<SceneDirection, String> {
    match direction.trim().to_ascii_lowercase().as_str() {
        "long" => Ok(SceneDirection::Long),
        "short" => Ok(SceneDirection::Short),
        other => Err(format!(
            "scene direction 不支持: {other}，仅支持 long/short"
        )),
    }
}

fn validate_scene_values(draft: &StrategyManageSceneDraft) -> Result<(), String> {
    let name = draft.name.trim();
    if name.is_empty() {
        return Err("scene 名称不能为空".to_string());
    }
    parse_scene_direction(&draft.direction)?;
    for (label, value) in [
        ("observe_threshold", draft.observe_threshold),
        ("trigger_threshold", draft.trigger_threshold),
        ("confirm_threshold", draft.confirm_threshold),
        ("fail_threshold", draft.fail_threshold),
    ] {
        if !value.is_finite() {
            return Err(format!("{label} 非法"));
        }
    }
    for (label, value) in [
        ("observe_threshold", draft.observe_threshold),
        ("trigger_threshold", draft.trigger_threshold),
        ("confirm_threshold", draft.confirm_threshold),
        ("fail_threshold", draft.fail_threshold),
    ] {
        if value <= 0.0 {
            return Err(format!("{label} 必须 > 0"));
        }
    }
    Ok(())
}

fn validate_scene_draft_basic(
    source_path: &str,
    original_name: Option<&str>,
    draft: &StrategyManageSceneDraft,
) -> Result<String, String> {
    let name = draft.name.trim();
    validate_scene_values(draft)?;

    let config = ScoreConfig::load(source_path)?;
    let original_name = original_name.map(str::trim);
    if config.scene.iter().any(|item| {
        item.name.trim() == name && original_name.is_none_or(|old| old != item.name.trim())
    }) {
        return Err(format!("scene 名称重复: {name}"));
    }

    Ok("scene 草稿检查通过".to_string())
}

fn validate_rule_definition(
    source_path: &str,
    reader: Option<&DataReader>,
    sample_ts_code: Option<&str>,
    latest_trade_date: Option<&str>,
    st_list: Option<&HashSet<String>>,
    total_share_map: Option<&HashMap<String, f64>>,
    rule: &StrategyRuleFileRule,
    scenes: &[StrategyRuleFileScene],
) -> Result<(), String> {
    if rule.name.trim().is_empty() {
        return Err("策略名不能为空".to_string());
    }
    if !scenes
        .iter()
        .any(|scene| scene.name.trim() == rule.scene_name.trim())
    {
        return Err(format!("规则 {} 引用的 scene 不存在", rule.name));
    }
    if rule.explain.trim().is_empty() {
        return Err(format!("策略 {} 的说明不能为空", rule.name));
    }
    if rule.score.trim().is_empty() {
        return Err(format!("策略 {} 的 score 不能为空", rule.name));
    }
    let expression_programs = vec![(
        rule.name.clone(),
        TrackExpression::compile(&rule.score, &HashSet::new())
            .map_err(|error| format!("策略 {}：{error}", rule.name))?
            .program()
            .clone(),
    )];

    if let (
        Some(reader),
        Some(sample_ts_code),
        Some(latest_trade_date),
        Some(st_list),
        Some(total_share_map),
    ) = (
        reader,
        sample_ts_code,
        latest_trade_date,
        st_list,
        total_share_map,
    ) {
        let warmup_need = expression_programs
            .iter()
            .map(|(_, stmts)| estimate_expression_warmup(stmts))
            .collect::<Result<Vec<_>, _>>()?
            .into_iter()
            .max()
            .unwrap_or(0);
        let need_rows = (warmup_need + 1).max(1);
        let mut row_data = reader.load_one_tail_rows(
            sample_ts_code,
            DEFAULT_ADJ_TYPE,
            latest_trade_date,
            need_rows,
        )?;
        if expression_programs
            .iter()
            .any(|(_, program)| expression_input_identifiers(program).contains("TOR_R"))
        {
            DataReader::new_with_optional_tor_r(source_path, None, true)?
                .inject_tor_r(sample_ts_code, &mut row_data);
        }
        inject_stock_extra_fields(
            &mut row_data,
            sample_ts_code,
            st_list.contains(sample_ts_code),
            total_share_map.get(sample_ts_code).copied(),
        )?;
        SimilarityRankFieldInjector::new(source_path, true)
            .inject(&mut row_data, sample_ts_code)?;
        let program_refs = expression_programs
            .iter()
            .map(|(_, stmts)| stmts)
            .collect::<Vec<_>>();
        let used_cyq_chen_keys = collect_used_cyq_chen_runtime_keys(&program_refs);
        inject_optional_cyq_chen_fields(
            &mut row_data,
            source_path,
            sample_ts_code,
            &used_cyq_chen_keys,
        );
        let base_runtime = lianghua_data::data::runtime::row_to_shared_rt(&row_data);
        for (label, stmts) in &expression_programs {
            let mut rt = base_runtime.clone();
            let value = rt
                .eval_program(stmts)
                .map_err(|e| format!("策略 {label} 表达式运行错误:{}", e.msg))?;
            let len = rt_max_len(&rt);
            if matches!(value, Value::Bool(_) | Value::BoolSeries(_)) {
                return Err(format!("策略 {label} 必须输出数值，请用 IF 显式定分"));
            }
            Value::as_num_series(&value, len)
                .map_err(|e| format!("策略 {label} 评分公式返回值非数值:{}", e.msg))?;
        }
    }

    Ok(())
}

fn load_validation_context(
    source_path: &str,
) -> Result<
    (
        DataReader,
        Option<String>,
        Option<String>,
        HashSet<String>,
        HashMap<String, f64>,
    ),
    String,
> {
    let reader = DataReader::new_with_optional_tor_r(source_path, None, false)?;
    let latest_trade_date = reader
        .conn
        .query_row(
            "SELECT MAX(trade_date) FROM stock_data WHERE adj_type = ?",
            [DEFAULT_ADJ_TYPE],
            |row| row.get::<_, Option<String>>(0),
        )
        .map_err(|e| format!("读取最新交易日失败: {e}"))?;

    let sample_ts_code = latest_trade_date.as_deref().and_then(|trade_date| {
        reader
            .conn
            .query_row(
                "SELECT ts_code FROM stock_data WHERE adj_type = ? AND trade_date = ? ORDER BY ts_code LIMIT 1",
                [DEFAULT_ADJ_TYPE, trade_date],
                |row| row.get::<_, String>(0),
            )
            .ok()
    });
    let st_list = load_st_list(source_path)?;
    let total_share_map = load_total_share_map(source_path).unwrap_or_default();
    Ok((
        reader,
        sample_ts_code,
        latest_trade_date,
        st_list,
        total_share_map,
    ))
}

fn draft_to_rule(draft: StrategyManageRuleDraft) -> Result<StrategyRuleFileRule, String> {
    Ok(StrategyRuleFileRule {
        id: None,
        name: draft.name.trim().to_string(),
        enabled: draft.enabled,
        scene_name: draft.scene_name.trim().to_string(),
        stage: (|stage: &str| -> Result<RuleStage, String> {
            match stage.trim().to_ascii_lowercase().as_str() {
                "base" => Ok(RuleStage::Base),
                "trigger" => Ok(RuleStage::Trigger),
                "confirm" => Ok(RuleStage::Confirm),
                "risk" => Ok(RuleStage::Risk),
                "fail" => Ok(RuleStage::Fail),
                other => Err(format!("stage 不支持: {other}")),
            }
        })(&draft.stage)?,
        score: draft.score.trim().to_string(),
        explain: draft.explain.trim().to_string(),
    })
}

fn scene_draft_to_file(draft: StrategyManageSceneDraft) -> Result<StrategyRuleFileScene, String> {
    Ok(StrategyRuleFileScene {
        name: draft.name.trim().to_string(),
        enabled: draft.enabled,
        direction: parse_scene_direction(&draft.direction)?,
        observe_threshold: draft.observe_threshold,
        trigger_threshold: draft.trigger_threshold,
        confirm_threshold: draft.confirm_threshold,
        fail_threshold: draft.fail_threshold,
    })
}

pub fn get_strategy_manage_page(source_path: &str) -> Result<StrategyManagePageData, String> {
    let config = load_rule_file(source_path)?;
    Ok(strategy_manage_page_from_config(&config))
}

fn strategy_manage_page_from_config(config: &StrategyRuleFile) -> StrategyManagePageData {
    let mut rule_count_map: HashMap<&str, usize> = HashMap::new();
    for rule in &config.rule {
        *rule_count_map.entry(rule.scene_name.trim()).or_default() += 1;
    }
    for track in &config.track {
        *rule_count_map.entry(track.scene.trim()).or_default() += 1;
    }

    let scenes = config
        .scene
        .iter()
        .enumerate()
        .map(|(index, scene)| StrategyManageSceneItem {
            index,
            name: scene.name.clone(),
            enabled: scene.enabled,
            direction: scene.direction.as_str().to_string(),
            observe_threshold: scene.observe_threshold,
            trigger_threshold: scene.trigger_threshold,
            confirm_threshold: scene.confirm_threshold,
            fail_threshold: scene.fail_threshold,
            rule_count: rule_count_map.get(scene.name.trim()).copied().unwrap_or(0),
        })
        .collect();

    let rules = config
        .rule
        .iter()
        .enumerate()
        .map(|(index, rule)| StrategyManageRuleItem {
            index,
            name: rule.name.clone(),
            enabled: rule.enabled,
            scene_name: rule.scene_name.clone(),
            stage: (|stage: RuleStage| -> String {
                match stage {
                    RuleStage::Base => "base",
                    RuleStage::Trigger => "trigger",
                    RuleStage::Confirm => "confirm",
                    RuleStage::Risk => "risk",
                    RuleStage::Fail => "fail",
                }
                .to_string()
            })(rule.stage),
            score: rule.score.clone(),
            explain: rule.explain.clone(),
        })
        .collect();

    StrategyManagePageData {
        scenes,
        rules,
        tracks: config.track.clone(),
    }
}

#[derive(Debug, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case")]
pub enum StrategyBacktestEdit {
    Track {
        draft: TrackDefinition,
    },
    RemoveTrack {
        id: String,
    },
    Rule {
        original_name: Option<String>,
        draft: StrategyManageRuleDraft,
    },
    RuleEnabled {
        name: String,
        enabled: bool,
    },
    RemoveRules {
        names: Vec<String>,
    },
    Scene {
        original_name: Option<String>,
        draft: StrategyManageSceneDraft,
    },
    SceneEnabled {
        name: String,
        enabled: bool,
    },
    RemoveScene {
        name: String,
    },
}

#[derive(Serialize)]
pub struct StrategyBacktestConfig {
    pub configuration: String,
    pub page: StrategyManagePageData,
}

pub fn edit_strategy_backtest_config(
    configuration: &str,
    edit: Option<StrategyBacktestEdit>,
) -> Result<StrategyBacktestConfig, String> {
    let mut config =
        parse_rule_file_text(configuration).map_err(|e| format!("解析策略配置失败: {e}"))?;
    if config.version != 2 {
        return Err("普通评分仅支持 version=2".into());
    }
    let changed = edit.is_some();
    match edit {
        Some(StrategyBacktestEdit::Track { draft }) => {
            if let Some(existing) = config.track.iter_mut().find(|track| track.id == draft.id) {
                *existing = draft;
            } else {
                config.track.push(draft);
            }
        }
        Some(StrategyBacktestEdit::RemoveTrack { id }) => {
            config.track.retain(|track| track.id != id);
        }

        Some(StrategyBacktestEdit::Rule {
            original_name,
            draft,
        }) => {
            let mut rule = draft_to_rule(draft)?;
            if config.rule.iter().any(|item| {
                item.name.trim() == rule.name && original_name.as_deref() != Some(item.name.trim())
            }) {
                return Err(format!("规则名称重复: {}", rule.name));
            }
            validate_rule_definition("", None, None, None, None, None, &rule, &config.scene)?;
            if let Some(original_name) = original_name {
                let old = config
                    .rule
                    .iter_mut()
                    .find(|item| item.name.trim() == original_name.trim())
                    .ok_or_else(|| format!("规则不存在: {original_name}"))?;
                rule.id = old.id.clone();
                *old = rule;
            } else {
                config.rule.push(rule);
            }
        }
        Some(StrategyBacktestEdit::RuleEnabled { name, enabled }) => {
            config
                .rule
                .iter_mut()
                .find(|item| item.name == name)
                .ok_or_else(|| format!("规则不存在: {name}"))?
                .enabled = enabled;
        }
        Some(StrategyBacktestEdit::RemoveRules { names }) => {
            config.rule.retain(|rule| !names.contains(&rule.name));
        }
        Some(StrategyBacktestEdit::Scene {
            original_name,
            draft,
        }) => {
            validate_scene_values(&draft)?;
            if config.scene.iter().any(|item| {
                item.name.trim() == draft.name.trim()
                    && original_name.as_deref() != Some(item.name.trim())
            }) {
                return Err(format!("scene 名称重复: {}", draft.name));
            }
            let scene = scene_draft_to_file(draft)?;
            if let Some(original_name) = original_name {
                let old = config
                    .scene
                    .iter_mut()
                    .find(|item| item.name == original_name)
                    .ok_or_else(|| format!("scene 不存在: {original_name}"))?;
                for rule in &mut config.rule {
                    if rule.scene_name == original_name {
                        rule.scene_name = scene.name.clone();
                    }
                }
                for track in &mut config.track {
                    if track.scene == original_name {
                        track.scene = scene.name.clone();
                    }
                }
                *old = scene;
            } else {
                config.scene.push(scene);
            }
        }
        Some(StrategyBacktestEdit::SceneEnabled { name, enabled }) => {
            config
                .scene
                .iter_mut()
                .find(|item| item.name == name)
                .ok_or_else(|| format!("scene 不存在: {name}"))?
                .enabled = enabled;
        }
        Some(StrategyBacktestEdit::RemoveScene { name }) => {
            if config.rule.iter().any(|rule| rule.scene_name == name)
                || config.track.iter().any(|track| track.scene == name)
            {
                return Err(format!("scene 仍被 rule 引用，不能删除: {name}"));
            }
            config.scene.retain(|scene| scene.name != name);
        }
        None => {}
    }
    let text = if changed {
        toml::to_string_pretty(&config).map_err(|e| e.to_string())?
    } else {
        configuration.to_string()
    };
    let parsed: ScoreConfig = toml::from_str(&text).map_err(|e| format!("策略配置错误：{e}"))?;
    ScoreConfig::validate(&parsed)?;
    Ok(StrategyBacktestConfig {
        configuration: text,
        page: strategy_manage_page_from_config(&config),
    })
}

pub fn set_strategy_manage_scene_enabled(
    source_path: &str,
    name: &str,
    enabled: bool,
) -> Result<StrategyManagePageData, String> {
    let mut config = load_rule_file(source_path)?;
    let scene = config
        .scene
        .iter_mut()
        .find(|scene| scene.name == name)
        .ok_or_else(|| format!("scene 不存在: {name}"))?;
    scene.enabled = enabled;
    save_rule_file(source_path, &config)?;
    get_strategy_manage_page(source_path)
}

pub fn set_strategy_manage_rule_enabled(
    source_path: &str,
    name: &str,
    enabled: bool,
) -> Result<StrategyManagePageData, String> {
    let mut config = load_rule_file(source_path)?;
    let rule = config
        .rule
        .iter_mut()
        .find(|rule| rule.name == name)
        .ok_or_else(|| format!("规则不存在: {name}"))?;
    rule.enabled = enabled;
    save_rule_file(source_path, &config)?;
    get_strategy_manage_page(source_path)
}

pub fn check_strategy_manage_scene_draft(
    source_path: &str,
    original_name: Option<&str>,
    draft: StrategyManageSceneDraft,
) -> Result<String, String> {
    validate_scene_draft_basic(source_path, original_name, &draft)
}

pub fn create_strategy_manage_scene(
    source_path: &str,
    draft: StrategyManageSceneDraft,
) -> Result<StrategyManagePageData, String> {
    validate_scene_draft_basic(source_path, None, &draft)?;
    let mut config = load_rule_file(source_path)?;
    config.scene.push(scene_draft_to_file(draft)?);
    save_rule_file(source_path, &config)?;
    get_strategy_manage_page(source_path)
}

pub fn update_strategy_manage_scene(
    source_path: &str,
    original_name: &str,
    draft: StrategyManageSceneDraft,
) -> Result<StrategyManagePageData, String> {
    validate_scene_draft_basic(source_path, Some(original_name), &draft)?;
    let mut config = load_rule_file(source_path)?;
    let Some(scene) = config
        .scene
        .iter_mut()
        .find(|item| item.name.trim() == original_name.trim())
    else {
        return Err(format!("scene 不存在: {}", original_name.trim()));
    };

    let new_name = draft.name.trim().to_string();
    scene.name = new_name.clone();
    scene.enabled = draft.enabled;
    scene.direction = parse_scene_direction(&draft.direction)?;
    scene.observe_threshold = draft.observe_threshold;
    scene.trigger_threshold = draft.trigger_threshold;
    scene.confirm_threshold = draft.confirm_threshold;
    scene.fail_threshold = draft.fail_threshold;

    if new_name != original_name.trim() {
        for track in &mut config.track {
            if track.scene == original_name.trim() {
                track.scene = new_name.clone();
            }
        }
        for rule in &mut config.rule {
            if rule.scene_name.trim() == original_name.trim() {
                rule.scene_name = new_name.clone();
            }
        }
    }

    save_rule_file(source_path, &config)?;
    get_strategy_manage_page(source_path)
}

pub fn remove_strategy_manage_scene(
    source_path: &str,
    name: &str,
) -> Result<StrategyManagePageData, String> {
    let trimmed_name = name.trim();
    if trimmed_name.is_empty() {
        return Err("scene 名称不能为空".to_string());
    }

    let mut config = load_rule_file(source_path)?;
    if config
        .rule
        .iter()
        .any(|item| item.scene_name.trim() == trimmed_name)
        || config
            .track
            .iter()
            .any(|track| track.scene.trim() == trimmed_name)
    {
        return Err(format!("scene 仍被 rule 引用，不能删除: {trimmed_name}"));
    }

    let original_len = config.scene.len();
    config.scene.retain(|item| item.name.trim() != trimmed_name);
    if config.scene.len() == original_len {
        return Err(format!("scene 不存在: {trimmed_name}"));
    }

    save_rule_file(source_path, &config)?;
    get_strategy_manage_page(source_path)
}

pub fn check_strategy_manage_rule_draft(
    source_path: &str,
    original_name: Option<&str>,
    draft: StrategyManageRuleDraft,
) -> Result<String, String> {
    let mut config = load_rule_file(source_path)?;
    let rule = draft_to_rule(draft)?;
    if config.rule.iter().any(|item| {
        item.name.trim() == rule.name.trim()
            && original_name.is_none_or(|old| old != item.name.trim())
    }) {
        return Err(format!("规则名称重复: {}", rule.name));
    }
    let (reader, sample_ts_code, latest_trade_date, st_list, total_share_map) =
        load_validation_context(source_path)?;
    validate_rule_definition(
        source_path,
        Some(&reader),
        sample_ts_code.as_deref(),
        latest_trade_date.as_deref(),
        Some(&st_list),
        Some(&total_share_map),
        &rule,
        &config.scene,
    )?;
    if let Some(old) = config
        .rule
        .iter_mut()
        .find(|item| original_name.is_some_and(|name| item.name.trim() == name.trim()))
    {
        let id = old.id.clone();
        *old = rule;
        old.id = id;
    } else {
        config.rule.push(rule);
    }

    let parsed: ScoreConfig = toml::from_str(&toml::to_string(&config).map_err(|e| e.to_string())?)
        .map_err(|e| format!("策略配置错误：{e}"))?;
    ScoreConfig::validate(&parsed)?;
    Ok("rule 草稿检查通过".to_string())
}

pub fn create_strategy_manage_rule(
    source_path: &str,
    draft: StrategyManageRuleDraft,
) -> Result<StrategyManagePageData, String> {
    check_strategy_manage_rule_draft(source_path, None, draft.clone())?;
    let mut config = load_rule_file(source_path)?;
    config.rule.push(draft_to_rule(draft)?);

    save_rule_file(source_path, &config)?;
    get_strategy_manage_page(source_path)
}

pub fn remove_strategy_manage_rules(
    source_path: &str,
    names: &[String],
) -> Result<StrategyManagePageData, String> {
    let name_set: HashSet<String> = names
        .iter()
        .map(|item| item.trim().to_string())
        .filter(|item| !item.is_empty())
        .collect();
    let mut config = load_rule_file(source_path)?;
    config
        .rule
        .retain(|item| !name_set.contains(item.name.trim()));
    save_rule_file(source_path, &config)?;
    get_strategy_manage_page(source_path)
}

pub fn update_strategy_manage_rule(
    source_path: &str,
    original_name: &str,
    draft: StrategyManageRuleDraft,
) -> Result<StrategyManagePageData, String> {
    check_strategy_manage_rule_draft(source_path, Some(original_name), draft.clone())?;
    let mut config = load_rule_file(source_path)?;
    let Some(rule) = config
        .rule
        .iter_mut()
        .find(|item| item.name.trim() == original_name.trim())
    else {
        return Err(format!("规则不存在: {}", original_name.trim()));
    };
    let id = rule.id.clone();
    *rule = draft_to_rule(draft)?;
    rule.id = id;

    save_rule_file(source_path, &config)?;
    get_strategy_manage_page(source_path)
}

pub fn save_strategy_manage_refactor_file(
    source_path: &str,
    file_name: &str,
    draft: StrategyManageRefactorDraft,
) -> Result<String, String> {
    if draft.scenes.is_empty() {
        return Err("至少需要一个 scene".to_string());
    }
    if draft.rules.is_empty() {
        return Err("至少需要一条 rule".to_string());
    }

    let output_path = (|source_path: &str, file_name: &str| -> Result<PathBuf, String> {
        let trimmed = file_name.trim();
        if trimmed.is_empty() {
            return Err("策略文件名不能为空".to_string());
        }
        if !trimmed.ends_with(".toml") {
            return Err("策略文件名必须以 .toml 结尾".to_string());
        }
        if trimmed.contains('/') || trimmed.contains('\\') {
            return Err("策略文件名不能包含路径分隔符".to_string());
        }
        Ok(std::path::Path::new(source_path).join(trimmed))
    })(source_path, file_name)?;

    let mut scene_name_set: HashSet<String> = HashSet::new();
    let mut scene_items = Vec::with_capacity(draft.scenes.len());
    for scene in draft.scenes {
        let checked = StrategyManageSceneDraft {
            name: scene.name.trim().to_string(),
            enabled: scene.enabled,
            direction: scene.direction.trim().to_string(),
            observe_threshold: scene.observe_threshold,
            trigger_threshold: scene.trigger_threshold,
            confirm_threshold: scene.confirm_threshold,
            fail_threshold: scene.fail_threshold,
        };
        if !scene_name_set.insert(checked.name.clone()) {
            return Err(format!("scene 名称重复: {}", checked.name));
        }
        validate_scene_values(&checked)?;
        scene_items.push(scene_draft_to_file(checked)?);
    }

    let (reader, sample_ts_code, latest_trade_date, st_list, total_share_map) =
        load_validation_context(source_path)?;
    let mut rule_name_set: HashSet<String> = HashSet::new();
    let mut rule_items = Vec::with_capacity(draft.rules.len());
    for rule_draft in draft.rules {
        let rule = draft_to_rule(rule_draft)?;
        if !rule_name_set.insert(rule.name.clone()) {
            return Err(format!("规则名称重复: {}", rule.name));
        }
        validate_rule_definition(
            source_path,
            Some(&reader),
            sample_ts_code.as_deref(),
            latest_trade_date.as_deref(),
            Some(&st_list),
            Some(&total_share_map),
            &rule,
            &scene_items,
        )?;
        rule_items.push(rule);
    }

    let current = load_rule_file(source_path)?;
    for rule in &mut rule_items {
        rule.id = current
            .rule
            .iter()
            .find(|old| old.name == rule.name)
            .and_then(|old| old.id.clone());
    }
    let file = StrategyRuleFile {
        version: 2,
        scene: scene_items,
        rule: rule_items,
        track: current.track,
    };

    let text = toml::to_string_pretty(&file).map_err(|e| format!("序列化策略规则文件失败: {e}"))?;
    let parsed: ScoreConfig = toml::from_str(&text).map_err(|e| e.to_string())?;
    ScoreConfig::validate(&parsed)?;
    fs::write(&output_path, text).map_err(|e| {
        format!(
            "写入策略规则文件失败: path={}, err={e}",
            output_path.display()
        )
    })?;

    Ok(output_path.display().to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn independent_tracking_management_preserves_ownership_without_ordinary_rules() {
        let text =
            "version = 2\n[[scene]]\nname = '过程示例'\ndirection = 'long'\nobserve_threshold = 1\ntrigger_threshold = 2\nconfirm_threshold = 3\nfail_threshold = 1\n[[track]]\nid = 'volume_process_example'\nname = '测试'\nenabled = true\nscene = '过程示例'\nstage = 'confirm'\nexplain = '测试'\ninitialize_from = '20210101'\nstart = '1'\nttl = 20\nmax_age = 30\ncapture = { A_LOW = 'L' }\nsignal = '1'\nscore = '1'".replace("rule = []", "");
        let text = format!(
            "{text}\n[[rule]]\nname='可删除的普通规则'\nscene='过程示例'\nstage='base'\nscore='1.25'\nexplain='普通规则'\n"
        );
        let result = edit_strategy_backtest_config(
            &text,
            Some(StrategyBacktestEdit::RemoveRules {
                names: vec!["可删除的普通规则".into()],
            }),
        )
        .unwrap();
        assert!(result.page.rules.is_empty());
        assert_eq!(result.page.tracks.len(), 1);
        assert_eq!(result.page.scenes[0].rule_count, 1);
        assert!(
            edit_strategy_backtest_config(
                &result.configuration,
                Some(StrategyBacktestEdit::RemoveScene {
                    name: "过程示例".into()
                })
            )
            .is_err()
        );
        let renamed = edit_strategy_backtest_config(
            &result.configuration,
            Some(StrategyBacktestEdit::Scene {
                original_name: Some("过程示例".into()),
                draft: StrategyManageSceneDraft {
                    name: "新场景".into(),
                    enabled: true,
                    direction: "long".into(),
                    observe_threshold: 1.0,
                    trigger_threshold: 2.0,
                    confirm_threshold: 3.0,
                    fail_threshold: 1.0,
                },
            }),
        )
        .unwrap();
        assert_eq!(renamed.page.tracks[0].scene, "新场景");
        let mut track = renamed.page.tracks[0].clone();
        track.score = "IF(SIGNAL_AGE>=0, -0.75, 0)".into();
        let edited = edit_strategy_backtest_config(
            &renamed.configuration,
            Some(StrategyBacktestEdit::Track {
                draft: track.clone(),
            }),
        )
        .unwrap();
        assert_eq!(edited.page.tracks, [track]);
        assert!(
            edit_strategy_backtest_config(
                &edited
                    .configuration
                    .replace("[track.capture]", "source = 'old-rule'\n[track.capture]"),
                None
            )
            .is_err()
        );
        let removed = edit_strategy_backtest_config(
            &edited.configuration,
            Some(StrategyBacktestEdit::RemoveTrack {
                id: "volume_process_example".into(),
            }),
        )
        .unwrap();
        assert!(removed.page.tracks.is_empty());
    }
}
