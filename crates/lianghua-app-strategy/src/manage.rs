use std::{
    collections::{BTreeMap, HashSet},
    fs,
};

use serde::{Deserialize, Serialize};

use crate::data::{ScoreConfig, ScoreRule, score_rule_path};

fn default_enabled() -> bool {
    true
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct StrategyManageRuleItem {
    pub index: usize,
    pub id: Option<String>,
    pub name: String,
    pub enabled: bool,
    pub tags: Vec<String>,
    pub explain: String,
    pub when: String,
    pub fields: BTreeMap<String, String>,
    pub progress_hint: Option<String>,
    pub intraday_watch: Option<String>,
    pub intraday_watch_hint: Option<String>,
    pub similarity_score: Option<String>,
    pub similarity_score_hint: Option<String>,
    pub five_day_score: Option<String>,
    pub five_day_score_hint: Option<String>,
    pub sector_score: Option<String>,
    pub sector_score_hint: Option<String>,
    pub composite_weights: Option<[f64; 5]>,
    pub composite_hint: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StrategyManageRuleDraft {
    #[serde(default)]
    pub id: Option<String>,
    pub name: String,
    #[serde(default = "default_enabled")]
    pub enabled: bool,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default)]
    pub explain: String,
    pub when: String,
    #[serde(default)]
    pub fields: BTreeMap<String, String>,
    #[serde(default)]
    pub progress_hint: Option<String>,
    #[serde(default)]
    pub intraday_watch: Option<String>,
    #[serde(default)]
    pub intraday_watch_hint: Option<String>,
    #[serde(default)]
    pub similarity_score: Option<String>,
    #[serde(default)]
    pub similarity_score_hint: Option<String>,
    #[serde(default)]
    pub five_day_score: Option<String>,
    #[serde(default)]
    pub five_day_score_hint: Option<String>,
    #[serde(default)]
    pub sector_score: Option<String>,
    #[serde(default)]
    pub sector_score_hint: Option<String>,
    #[serde(
        default,
        deserialize_with = "crate::data::deserialize_composite_weights"
    )]
    pub composite_weights: Option<[f64; 5]>,
    #[serde(default)]
    pub composite_hint: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct StrategyManagePageData {
    pub rules: Vec<StrategyManageRuleItem>,
    pub raw_toml: String,
}

fn load_config(source_path: &str) -> Result<(ScoreConfig, String), String> {
    let path = score_rule_path(source_path);
    if !path.exists() {
        let empty = ScoreConfig {
            version: 3,
            rule: Vec::new(),
        };
        let text = toml::to_string_pretty(&empty).map_err(|e| e.to_string())?;
        return Ok((empty, text));
    }
    let text = fs::read_to_string(&path)
        .map_err(|e| format!("读取策略规则文件失败: path={}, err={e}", path.display()))?;
    let cfg: ScoreConfig =
        toml::from_str(&text).map_err(|e| format!("解析策略规则文件失败: {e}"))?;
    ScoreConfig::validate(&cfg)?;
    Ok((cfg, text))
}

fn save_config(source_path: &str, cfg: &ScoreConfig) -> Result<StrategyManagePageData, String> {
    ScoreConfig::validate_with_source(cfg, Some(source_path))?;
    let path = score_rule_path(source_path);
    let text = toml::to_string_pretty(cfg).map_err(|e| format!("序列化策略配置失败: {e}"))?;
    fs::write(&path, &text)
        .map_err(|e| format!("写入策略规则文件失败: path={}, err={e}", path.display()))?;
    Ok(build_page_data(cfg, text))
}

fn build_page_data(cfg: &ScoreConfig, raw_toml: String) -> StrategyManagePageData {
    let rules = cfg
        .rule
        .iter()
        .enumerate()
        .map(|(index, r)| StrategyManageRuleItem {
            index,
            id: r.id.clone(),
            name: r.name.clone(),
            enabled: r.enabled,
            tags: r.tags.clone(),
            explain: r.explain.clone(),
            when: r.when.clone(),
            fields: r.fields.clone(),
            progress_hint: r.progress_hint.clone(),
            intraday_watch: r.intraday_watch.clone(),
            intraday_watch_hint: r.intraday_watch_hint.clone(),
            similarity_score: r.similarity_score.clone(),
            similarity_score_hint: r.similarity_score_hint.clone(),
            five_day_score: r.five_day_score.clone(),
            five_day_score_hint: r.five_day_score_hint.clone(),
            sector_score: r.sector_score.clone(),
            sector_score_hint: r.sector_score_hint.clone(),
            composite_weights: r.composite_weights,
            composite_hint: r.composite_hint.clone(),
        })
        .collect();
    StrategyManagePageData { rules, raw_toml }
}

fn normalize_draft(draft: StrategyManageRuleDraft) -> ScoreRule {
    let id = draft
        .id
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    let tags = draft
        .tags
        .into_iter()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect();
    let fields = draft
        .fields
        .into_iter()
        .filter_map(|(k, v)| {
            let k = k.trim().to_string();
            let v = v.trim().to_string();
            if k.is_empty() || v.is_empty() {
                None
            } else {
                Some((k, v))
            }
        })
        .collect();
    let trim_opt =
        |opt: Option<String>| opt.map(|s| s.trim().to_string()).filter(|s| !s.is_empty());
    ScoreRule {
        id,
        name: draft.name.trim().to_string(),
        enabled: draft.enabled,
        tags,
        explain: draft.explain.trim().to_string(),
        when: draft.when.trim().to_string(),
        fields,
        progress_hint: trim_opt(draft.progress_hint),
        intraday_watch: trim_opt(draft.intraday_watch),
        intraday_watch_hint: trim_opt(draft.intraday_watch_hint),
        similarity_score: trim_opt(draft.similarity_score),
        similarity_score_hint: trim_opt(draft.similarity_score_hint),
        five_day_score: trim_opt(draft.five_day_score),
        five_day_score_hint: trim_opt(draft.five_day_score_hint),
        sector_score: trim_opt(draft.sector_score),
        sector_score_hint: trim_opt(draft.sector_score_hint),
        composite_weights: draft.composite_weights,
        composite_hint: trim_opt(draft.composite_hint),
    }
}

pub fn get_strategy_manage_page(source_path: &str) -> Result<StrategyManagePageData, String> {
    let (cfg, text) = load_config(source_path)?;
    Ok(build_page_data(&cfg, text))
}

pub fn save_strategy_manage_raw_toml(
    source_path: &str,
    raw_toml: &str,
) -> Result<StrategyManagePageData, String> {
    let cfg: ScoreConfig =
        toml::from_str(raw_toml).map_err(|e| format!("策略 TOML 语法错误: {e}"))?;
    ScoreConfig::validate_with_source(&cfg, Some(source_path))?;
    let path = score_rule_path(source_path);
    fs::write(&path, raw_toml)
        .map_err(|e| format!("写入策略规则文件失败: path={}, err={e}", path.display()))?;
    Ok(build_page_data(&cfg, raw_toml.to_string()))
}

pub fn set_strategy_manage_rule_enabled(
    source_path: &str,
    rule_name: &str,
    enabled: bool,
) -> Result<StrategyManagePageData, String> {
    let (mut cfg, _) = load_config(source_path)?;
    let rule = cfg
        .rule
        .iter_mut()
        .find(|r| r.name == rule_name)
        .ok_or_else(|| format!("未找到策略: {rule_name}"))?;
    rule.enabled = enabled;
    save_config(source_path, &cfg)
}

pub fn check_strategy_manage_rule_draft(
    source_path: &str,
    draft: StrategyManageRuleDraft,
    ignore_rule_name: Option<&str>,
) -> Result<(), String> {
    let (mut cfg, _) = load_config(source_path)?;
    let candidate = normalize_draft(draft);
    if let Some(ignore) = ignore_rule_name {
        cfg.rule.retain(|r| r.name != ignore);
    }
    cfg.rule.push(candidate);
    ScoreConfig::validate_with_source(&cfg, Some(source_path))
}

pub fn create_strategy_manage_rule(
    source_path: &str,
    draft: StrategyManageRuleDraft,
) -> Result<StrategyManagePageData, String> {
    let (mut cfg, _) = load_config(source_path)?;
    cfg.rule.push(normalize_draft(draft));
    save_config(source_path, &cfg)
}

pub fn update_strategy_manage_rule(
    source_path: &str,
    old_name: &str,
    draft: StrategyManageRuleDraft,
) -> Result<StrategyManagePageData, String> {
    let (mut cfg, _) = load_config(source_path)?;
    let pos = cfg
        .rule
        .iter()
        .position(|r| r.name == old_name)
        .ok_or_else(|| format!("未找到策略: {old_name}"))?;
    cfg.rule[pos] = normalize_draft(draft);
    save_config(source_path, &cfg)
}

pub fn remove_strategy_manage_rules(
    source_path: &str,
    rule_names: Vec<String>,
) -> Result<StrategyManagePageData, String> {
    let (mut cfg, _) = load_config(source_path)?;
    let remove_set: HashSet<String> = rule_names.into_iter().collect();
    cfg.rule.retain(|r| !remove_set.contains(&r.name));
    save_config(source_path, &cfg)
}
