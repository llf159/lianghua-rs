use crate::data::{ScopeWay, ScoreRule};
use std::collections::HashMap;
#[derive(Debug, Clone)]
pub(in crate::statistics) struct RuleMeta {
    pub(in crate::statistics) when: String,
    pub(in crate::statistics) explain: String,
    pub(in crate::statistics) trigger_mode: String,
}

#[derive(Debug, Clone, Default)]
pub(in crate::statistics) struct RuleDayAgg {
    pub(in crate::statistics) trigger_count: i64,
    pub(in crate::statistics) contribution_score: f64,
    pub(in crate::statistics) top100_trigger_count: i64,
    pub(in crate::statistics) best_rank: Option<i64>,
}

pub(in crate::statistics) use lianghua_app_shared::open_result_conn;

pub(in crate::statistics) fn scope_way_label(scope_way: ScopeWay) -> String {
    match scope_way {
        ScopeWay::Any => "any".to_string(),
        ScopeWay::Last => "last".to_string(),
        ScopeWay::Each => "each".to_string(),
        ScopeWay::Recent => "recent".to_string(),
        ScopeWay::Consec(n) => format!("consec>={n}"),
    }
}

pub(in crate::statistics) fn parse_scope_way_input(
    scope_way_raw: &str,
) -> Result<ScopeWay, String> {
    let normalized = scope_way_raw.trim().to_ascii_uppercase();
    match normalized.as_str() {
        "ANY" => Ok(ScopeWay::Any),
        "LAST" => Ok(ScopeWay::Last),
        "EACH" => Ok(ScopeWay::Each),
        "RECENT" => Ok(ScopeWay::Recent),
        value => {
            let Some(num) = value.strip_prefix("CONSEC>=") else {
                return Err(format!(
                    "scope_way 不支持: {scope_way_raw}，仅支持 ANY/LAST/EACH/RECENT/CONSEC>=N"
                ));
            };
            let threshold = num
                .parse::<usize>()
                .map_err(|_| format!("scope_way 连续阈值非法: {scope_way_raw}"))?;
            if threshold == 0 {
                return Err("scope_way 连续阈值必须 >= 1".to_string());
            }
            Ok(ScopeWay::Consec(threshold))
        }
    }
}

pub(in crate::statistics) fn load_rule_meta(
    source_path: &str,
) -> Result<(Vec<String>, HashMap<String, RuleMeta>), String> {
    let rules = ScoreRule::load_rules(source_path)?;
    let mut order = Vec::with_capacity(rules.len());
    let mut meta_map = HashMap::with_capacity(rules.len());

    for rule in rules {
        order.push(rule.name.clone());
        meta_map.insert(
            rule.name,
            RuleMeta {
                when: rule.score,
                explain: rule.explain,
                trigger_mode: "数值表达式".into(),
            },
        );
    }

    let config = crate::data::ScoreConfig::load(source_path)?;
    for track in config.track.iter().filter(|track| track.enabled) {
        if !config
            .scene
            .iter()
            .any(|scene| scene.name == track.scene && scene.enabled)
        {
            continue;
        }
        let name = track.score_name();
        order.push(name.clone());
        meta_map.insert(
            name,
            RuleMeta {
                when: track.score.clone(),
                explain: track.explain.clone(),
                trigger_mode: "tracking".into(),
            },
        );
    }

    Ok((order, meta_map))
}
