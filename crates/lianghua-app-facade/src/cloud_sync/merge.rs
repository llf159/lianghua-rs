use super::{bundle, database, digest};
use chrono::Utc;
use lianghua_app_market::watch_observe::WatchObserveStoredRow;
use lianghua_app_shared::normalize_ts_code;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct FileDiffItem {
    pub path: String,
    pub active: bool,
    pub status: String,
    pub local_text: Option<String>,
    pub cloud_text: Option<String>,
    pub base_text: Option<String>,
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SlotPreview {
    pub slot: String,
    pub local_hash: Option<String>,
    pub cloud_hash: Option<String>,
    pub cloud_rev: u64,
    pub cloud_updated_at: Option<String>,
    pub base_available: bool,
    pub files: Vec<FileDiffItem>,
    pub local_dates: Vec<String>,
    pub cloud_dates: Vec<String>,
    pub overlap_dates: Vec<String>,
    pub replace_all: bool,
}

#[derive(Clone, Deserialize)]
#[serde(tag = "action", rename_all = "camelCase")]
pub enum SlotResolution {
    UploadLocal,
    DownloadCloud {
        #[serde(default)]
        confirm_replace_all: bool,
    },
    MergeFiles {
        #[serde(default)]
        choices: BTreeMap<String, String>,
    },
    MergeWatchlists,
}

fn to_lossy(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).replace("\r\n", "\n")
}

fn classify_file(
    local: Option<&Vec<u8>>,
    cloud: Option<&Vec<u8>>,
    base: Option<&Vec<u8>>,
    base_available: bool,
) -> &'static str {
    if local == cloud {
        return "same";
    }
    if local.is_some() && cloud.is_none() {
        return "local_only";
    }
    if local.is_none() && cloud.is_some() {
        return "cloud_only";
    }
    if !base_available {
        return "different";
    }
    let local_changed = local != base;
    let cloud_changed = cloud != base;
    match (local_changed, cloud_changed) {
        (true, false) => "local_modified",
        (false, true) => "cloud_modified",
        (true, true) => "both_modified",
        (false, false) => "same",
    }
}

pub(super) fn build_file_diffs(
    slot: &str,
    local: &BTreeMap<String, Vec<u8>>,
    cloud: &BTreeMap<String, Vec<u8>>,
    base: Option<&BTreeMap<String, Vec<u8>>>,
) -> Vec<FileDiffItem> {
    let base_available = base.is_some();
    let mut keys = BTreeSet::new();
    keys.extend(local.keys().cloned());
    keys.extend(cloud.keys().cloned());
    if let Some(base) = base {
        keys.extend(base.keys().cloned());
    }
    let mut items = Vec::new();
    for path in keys {
        let l = local.get(&path);
        let c = cloud.get(&path);
        let b = base.and_then(|m| m.get(&path));
        if l.is_none() && c.is_none() {
            continue;
        }
        let status = classify_file(l, c, b, base_available);
        let active = bundle::is_active_config_path(&path)
            || (slot == "settings" && path.starts_with("settings/"));
        // 策略备份若完全相同无需展开全文，减少前端负载；活动文件和有差异的文件返回正文。
        let include_text = active || status != "same";
        items.push(FileDiffItem {
            path,
            active,
            status: status.to_string(),
            local_text: if include_text {
                l.map(|v| to_lossy(v))
            } else {
                None
            },
            cloud_text: if include_text {
                c.map(|v| to_lossy(v))
            } else {
                None
            },
            base_text: if include_text {
                b.map(|v| to_lossy(v))
            } else {
                None
            },
        });
    }
    items.sort_by(|a, b| b.active.cmp(&a.active).then_with(|| a.path.cmp(&b.path)));
    items
}

pub(super) fn build_db_preview(
    source: &Path,
    slot: &str,
    local_bytes: Option<&[u8]>,
    cloud_bytes: Option<&[u8]>,
    cloud_rev: u64,
    cloud_updated_at: Option<String>,
    base_available: bool,
) -> Result<SlotPreview, String> {
    let local_dates = database::local_date_summary(source, slot)?;
    let cloud_dates = match cloud_bytes {
        Some(bytes) => database::snapshot_dates_from_bytes(slot, bytes)?,
        None => Vec::new(),
    };
    let local_set: BTreeSet<&str> = local_dates.iter().map(String::as_str).collect();
    let overlap_dates = cloud_dates
        .iter()
        .filter(|d| local_set.contains(d.as_str()))
        .cloned()
        .collect();
    let replace_all = match (slot, cloud_bytes) {
        ("triggers", Some(bytes)) => database::triggers_require_replace_all(source, bytes)?,
        _ => false,
    };
    Ok(SlotPreview {
        slot: slot.to_string(),
        local_hash: local_bytes.map(digest),
        cloud_hash: cloud_bytes.map(digest),
        cloud_rev,
        cloud_updated_at,
        base_available,
        files: Vec::new(),
        local_dates,
        cloud_dates,
        overlap_dates,
        replace_all,
    })
}

/// 合并策略或配置分组：
/// - `strategies`：活动策略按 `choices` 逐文件选择（未选中的自动另存为备份），所有历史备份自动取并集。
/// - `configs` / `settings`：按 `choices` 逐文件/逐键选择（未指定时，仅单端存在则保留，两端不同默认取本地）。
pub(super) fn merge_bundle_files(
    slot: &str,
    local: &BTreeMap<String, Vec<u8>>,
    cloud: &BTreeMap<String, Vec<u8>>,
    choices: &BTreeMap<String, String>,
) -> Result<BTreeMap<String, Vec<u8>>, String> {
    if slot == "strategies" {
        return merge_strategy_files(local, cloud, choices);
    }
    let mut merged = BTreeMap::new();
    let mut keys = BTreeSet::new();
    keys.extend(local.keys().cloned());
    keys.extend(cloud.keys().cloned());
    for key in keys {
        let pick = choices.get(&key).map(String::as_str);
        let chosen = match pick {
            Some("cloud") => cloud.get(&key).or_else(|| local.get(&key)),
            Some("local") => local.get(&key).or_else(|| cloud.get(&key)),
            _ => local.get(&key).or_else(|| cloud.get(&key)),
        };
        if let Some(bytes) = chosen {
            merged.insert(key, bytes.clone());
        }
    }
    Ok(merged)
}

fn merge_strategy_files(
    local: &BTreeMap<String, Vec<u8>>,
    cloud: &BTreeMap<String, Vec<u8>>,
    choices: &BTreeMap<String, String>,
) -> Result<BTreeMap<String, Vec<u8>>, String> {
    let mut merged = BTreeMap::<String, Vec<u8>>::new();
    // 1. 历史备份先按云端再按本地取并集，同名但内容不同时将云端副本加哈希前缀另存。
    for files in [cloud, local] {
        let mut groups = BTreeMap::<String, BTreeMap<String, Vec<u8>>>::new();
        for (path, bytes) in files {
            if matches!(
                path.as_str(),
                "source/score_rule.toml"
                    | "source/chip_change_rule.toml"
                    | "source/ind.toml"
                    | "source/market_panel.toml"
            ) {
                continue;
            }
            let parts: Vec<&str> = path.split('/').collect();
            let key = if parts.len() >= 4 {
                parts[..parts.len() - 1].join("/")
            } else if parts.get(1) == Some(&"chip_change_rule_backups") && parts.len() == 3 {
                format!(
                    "source/chip_change_rule_backups/{}",
                    parts[2]
                        .split_once(".toml")
                        .map_or(parts[2], |(stem, _)| stem)
                )
            } else {
                path.rsplit_once('.')
                    .map_or(path.clone(), |(stem, _)| stem.to_string())
            };
            groups
                .entry(key)
                .or_default()
                .insert(path.clone(), bytes.clone());
        }
        for (group, incoming) in groups {
            if incoming
                .iter()
                .any(|(path, bytes)| merged.get(path).is_some_and(|old| old != bytes))
            {
                let old: BTreeMap<_, _> = merged
                    .iter()
                    .filter(|(path, _)| {
                        *path == &group
                            || path.starts_with(&format!("{group}/"))
                            || (incoming
                                .keys()
                                .any(|member| member.starts_with(&format!("{group}.")))
                                && path.starts_with(&format!("{group}.")))
                    })
                    .map(|(p, b)| (p.clone(), b.clone()))
                    .collect();
                let hash = &digest(&serde_json::to_vec(&old).map_err(|e| e.to_string())?)[..12];
                let parent = group.rsplit_once('/').map_or("source", |(p, _)| p);
                for (path, bytes) in old {
                    merged.remove(&path);
                    merged.insert(
                        format!("{parent}/cloud-{hash}{}", &path[group.len()..]),
                        bytes,
                    );
                }
            }
            merged.extend(incoming);
        }
    }
    // 2. 活动策略按 choices 选择，未选中的另一端自动另存为备份。
    for (active, root, file_name) in [
        (
            "source/score_rule.toml",
            "source/strategy_backups",
            "score_rule.toml",
        ),
        (
            "source/chip_change_rule.toml",
            "source/chip_change_rule_backups",
            "chip_change_rule.toml",
        ),
    ] {
        let pick_cloud = choices.get(active).map(String::as_str) == Some("cloud");
        let (winner, loser) = if pick_cloud {
            (cloud.get(active), local.get(active))
        } else {
            (local.get(active), cloud.get(active))
        };
        let Some(chosen) = winner.or(loser) else {
            continue;
        };
        if let (Some(w), Some(l)) = (winner, loser)
            && w != l
        {
            let hash = &digest(l)[..12];
            let (backup, meta) = if file_name == "score_rule.toml" {
                (
                    format!("{root}/cloud-{hash}/{file_name}"),
                    format!("{root}/cloud-{hash}/meta.json"),
                )
            } else {
                (
                    format!("{root}/cloud-{hash}.toml"),
                    format!("{root}/cloud-{hash}.toml.meta.json"),
                )
            };
            merged.entry(backup).or_insert_with(|| l.clone());
            merged.entry(meta).or_insert_with(|| {
                serde_json::to_vec(&serde_json::json!({
                    "version": 1,
                    "createdAt": Utc::now().to_rfc3339(),
                    "sourceKind": "cloud_sync",
                    "sourceFileName": file_name,
                    "description": "云端合并自动保留的另一端策略"
                }))
                .unwrap_or_default()
            });
        }
        merged.insert(active.to_string(), chosen.clone());
    }
    // 3. 市场指标配置按 choices 选择。
    for active in ["source/ind.toml", "source/market_panel.toml"] {
        let pick_cloud = choices.get(active).map(String::as_str) == Some("cloud");
        let chosen = if pick_cloud {
            cloud.get(active).or_else(|| local.get(active))
        } else {
            local.get(active).or_else(|| cloud.get(active))
        };
        if let Some(bytes) = chosen {
            merged.insert(active.to_string(), bytes.clone());
        }
    }
    Ok(merged)
}

pub(super) fn merge_watchlist_files(
    cloud: &BTreeMap<String, Vec<u8>>,
    local: &BTreeMap<String, Vec<u8>>,
) -> Result<(BTreeMap<String, Vec<u8>>, Vec<WatchObserveStoredRow>), String> {
    let mut rows = BTreeMap::<String, WatchObserveStoredRow>::new();
    let mut codes = BTreeSet::new();
    let mut board_filter = "全部".as_bytes().to_vec();
    for files in [cloud, local] {
        if let Some(bytes) = files.get("app/watch_observe.json") {
            let incoming: Vec<WatchObserveStoredRow> =
                serde_json::from_slice(bytes).map_err(|e| format!("自选数据格式无效：{e}"))?;
            for mut row in incoming {
                row.ts_code = normalize_ts_code(&row.ts_code).ok_or("自选股票代码无效")?;
                if let Some(old) = rows.get(&row.ts_code) {
                    if row.name.trim().is_empty() {
                        row.name = old.name.clone();
                    }
                    if row.watch_date.trim().is_empty() {
                        row.watch_date = old.watch_date.clone();
                    }
                    if row.tag.trim().is_empty() {
                        row.tag = old.tag.clone();
                    }
                    if row.concept.trim().is_empty() {
                        row.concept = old.concept.clone();
                    }
                    if row
                        .marked_date
                        .as_ref()
                        .is_none_or(|value| value.trim().is_empty())
                    {
                        row.marked_date = old.marked_date.clone();
                    }
                }
                rows.insert(row.ts_code.clone(), row);
            }
        }
        if let Some(bytes) = files.get("settings/lh_intraday_monitor_watchlist_v1") {
            let incoming: Vec<String> =
                serde_json::from_slice(bytes).map_err(|e| format!("监控自选格式无效：{e}"))?;
            for code in incoming {
                codes.insert(normalize_ts_code(&code).ok_or("监控自选股票代码无效")?);
            }
        }
        if let Some(bytes) = files.get("settings/am_board_filter") {
            let value = std::str::from_utf8(bytes).map_err(|_| "监控板块范围格式无效")?;
            let is_valid = matches!(
                value,
                "全部" | "主板" | "科创板" | "创业板" | "北交所" | "ST" | "自选"
            ) || serde_json::from_str::<Vec<String>>(value).is_ok_and(|items| {
                !items.is_empty()
                    && items.iter().all(|item| {
                        matches!(
                            item.as_str(),
                            "主板" | "科创板" | "创业板" | "北交所" | "ST"
                        )
                    })
            });
            if is_valid {
                board_filter = bytes.clone();
            }
        }
    }
    let watch_rows: Vec<WatchObserveStoredRow> = rows.into_values().collect();
    let merged = BTreeMap::from([
        (
            "app/watch_observe.json".into(),
            serde_json::to_vec(&watch_rows).map_err(|e| e.to_string())?,
        ),
        (
            "settings/lh_intraday_monitor_watchlist_v1".into(),
            serde_json::to_vec(&codes).map_err(|e| e.to_string())?,
        ),
        ("settings/am_board_filter".into(), board_filter),
    ]);
    Ok((merged, watch_rows))
}
