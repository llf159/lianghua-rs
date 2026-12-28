use super::atomic_write;
use chrono::Utc;
use std::{
    collections::BTreeMap,
    fs,
    io::{Cursor, Read, Write},
    path::{Component, Path, PathBuf},
};
use zip::{ZipArchive, ZipWriter, write::SimpleFileOptions};

pub const ALL_SLOTS: &[&str] = &[
    "strategies",
    "settings",
    "watchlists",
    "triggers",
    "similarity",
];

pub const WATCHLIST_SETTING_KEYS: &[&str] =
    &["lh_intraday_monitor_watchlist_v1", "am_board_filter"];

pub const SETTINGS_GROUPS: &[(&str, &[&str])] = &[
    (
        "settings/general.json",
        &[
            "lh_concept_exclusions",
            "lh_exclude_st_board",
            "lh_realtime_quote_provider_v1",
            "lh_detail_cyq_model_v1",
            "lh_details_nav_long_press_interval_seconds_v1",
            "lh_details_similarity_nav_mode_v1",
        ],
    ),
    (
        "settings/chart.json",
        &[
            "lh_chart_main_width_ratio_v1",
            "lh_chart_indicator_width_ratio_v1",
            "lh_chart_main_height_mode_v1",
            "lh_chart_main_percent_pixels_v1",
            "lh_chart_main_percent_min_height_v1",
            "lh_chart_main_percent_max_height_v1",
            "lh_chart_default_visible_bars_v1",
        ],
    ),
    (
        "settings/monitor.json",
        &[
            "lh_intraday_monitor_realtime_templates_v1",
            "am_refresh_seconds",
            "am_volume_body_min",
            "am_volume_body_absolute",
            "am_volume_above_average",
            "am_volume_rank_max",
            "am_volume_strategy_triggered_only",
            "am_volume_ratio_notifications",
            "am_mixed_quotes",
            "am_speed_period",
            "am_speed_threshold",
            "am_speed_min_ticks",
            "am_volume_ratio_threshold",
            "am_rank_highlight_threshold",
            "am_top_limit",
            "am_other_sort_expression",
            "am_other_sort_direction",
            "am_compact_mode",
            "am_side_list_visibility",
            "am_template_display_mode",
        ],
    ),
    (
        "settings/templates.json",
        &["lh_expression_stock_pick_templates_v1"],
    ),
];

pub fn setting_keys() -> &'static [&'static str] {
    &[
        "lh_concept_exclusions",
        "lh_exclude_st_board",
        "lh_realtime_quote_provider_v1",
        "lh_detail_cyq_model_v1",
        "lh_details_nav_long_press_interval_seconds_v1",
        "lh_details_similarity_nav_mode_v1",
        "lh_chart_main_width_ratio_v1",
        "lh_chart_indicator_width_ratio_v1",
        "lh_chart_main_height_mode_v1",
        "lh_chart_main_percent_pixels_v1",
        "lh_chart_main_percent_min_height_v1",
        "lh_chart_main_percent_max_height_v1",
        "lh_chart_default_visible_bars_v1",
        "lh_intraday_monitor_realtime_templates_v1",
        "am_refresh_seconds",
        "am_volume_body_min",
        "am_volume_body_absolute",
        "am_volume_above_average",
        "am_volume_rank_max",
        "am_volume_strategy_triggered_only",
        "am_volume_ratio_notifications",
        "am_mixed_quotes",
        "am_speed_period",
        "am_speed_threshold",
        "am_speed_min_ticks",
        "am_volume_ratio_threshold",
        "am_rank_highlight_threshold",
        "am_top_limit",
        "am_other_sort_expression",
        "am_other_sort_direction",
        "am_compact_mode",
        "am_side_list_visibility",
        "am_template_display_mode",
        "lh_expression_stock_pick_templates_v1",
        "lh_intraday_monitor_watchlist_v1",
        "am_board_filter",
    ]
}

fn group_keys_for_path(path: &str) -> Option<&'static [&'static str]> {
    SETTINGS_GROUPS
        .iter()
        .find(|(group_path, _)| *group_path == path)
        .map(|(_, keys)| *keys)
}

pub fn allowed_setting(key: &str) -> bool {
    setting_keys().contains(&key)
}

pub(super) fn is_active_config_path(path: &str) -> bool {
    matches!(
        path,
        "source/score_rule.toml"
            | "source/chip_change_rule.toml"
            | "source/ind.toml"
            | "source/chart_indicators.toml"
            | "source/market_panel.toml"
    )
}

pub(super) fn slot_for_member(path: &str) -> Option<&'static str> {
    if path.contains('\\')
        || Path::new(path)
            .components()
            .any(|c| !matches!(c, Component::Normal(_)))
    {
        return None;
    }
    if path == "app/watch_observe.json" {
        return Some("watchlists");
    }
    if let Some(key) = path.strip_prefix("settings/") {
        if WATCHLIST_SETTING_KEYS.contains(&key) {
            return Some("watchlists");
        }
        return group_keys_for_path(path).map(|_| "settings");
    }
    if let Some(relative) = path.strip_prefix("source/") {
        if relative == "chart_indicators.toml" {
            return Some("settings");
        }
        if matches!(
            relative,
            "score_rule.toml" | "chip_change_rule.toml" | "ind.toml" | "market_panel.toml"
        ) {
            return Some("strategies");
        }
        if (relative.starts_with("strategy_backups/")
            || relative.starts_with("chip_change_rule_backups/"))
            && matches!(
                Path::new(relative).extension().and_then(|v| v.to_str()),
                Some("toml" | "json")
            )
        {
            return Some("strategies");
        }
    }
    None
}

fn collect_dir_files(
    source: &Path,
    subdir: &str,
    out: &mut BTreeMap<String, Vec<u8>>,
) -> Result<(), String> {
    let root = source.join(subdir);
    if !root.exists() {
        return Ok(());
    }
    let mut dirs = vec![root];
    while let Some(dir) = dirs.pop() {
        for entry in fs::read_dir(dir).map_err(|e| e.to_string())? {
            let entry = entry.map_err(|e| e.to_string())?;
            let kind = entry.file_type().map_err(|e| e.to_string())?;
            if kind.is_dir() {
                dirs.push(entry.path());
            } else if kind.is_file()
                && matches!(
                    entry.path().extension().and_then(|e| e.to_str()),
                    Some("toml" | "json")
                )
                && !entry.file_name().to_string_lossy().starts_with('.')
            {
                let key = format!(
                    "source/{}",
                    entry
                        .path()
                        .strip_prefix(source)
                        .map_err(|e| e.to_string())?
                        .to_string_lossy()
                        .replace('\\', "/")
                );
                if slot_for_member(&key).is_some() {
                    out.insert(key, fs::read(entry.path()).map_err(|e| e.to_string())?);
                }
            }
        }
    }
    Ok(())
}

pub(super) fn collect_slot_files(
    slot: &str,
    app_data: &Path,
    source: &Path,
    settings: &BTreeMap<String, String>,
) -> Result<BTreeMap<String, Vec<u8>>, String> {
    let mut files = BTreeMap::new();
    match slot {
        "strategies" => {
            for name in [
                "score_rule.toml",
                "chip_change_rule.toml",
                "ind.toml",
                "market_panel.toml",
            ] {
                let path = source.join(name);
                if path.exists() {
                    files.insert(
                        format!("source/{name}"),
                        fs::read(path).map_err(|e| e.to_string())?,
                    );
                }
            }
            collect_dir_files(source, "strategy_backups", &mut files)?;
            collect_dir_files(source, "chip_change_rule_backups", &mut files)?;
        }
        "watchlists" => {
            let watch = app_data.join("watch_observe.json");
            if watch.exists() {
                files.insert(
                    "app/watch_observe.json".into(),
                    fs::read(watch).map_err(|e| e.to_string())?,
                );
            }
            for key in WATCHLIST_SETTING_KEYS {
                if let Some(value) = settings.get(*key) {
                    files.insert(format!("settings/{key}"), value.as_bytes().to_vec());
                }
            }
        }
        "settings" => {
            let chart_ind = source.join("chart_indicators.toml");
            if chart_ind.exists() {
                files.insert(
                    "source/chart_indicators.toml".into(),
                    fs::read(chart_ind).map_err(|e| e.to_string())?,
                );
            }
            for (group_path, keys) in SETTINGS_GROUPS {
                let mut grouped = BTreeMap::<&str, &str>::new();
                for key in *keys {
                    if let Some(value) = settings.get(*key) {
                        grouped.insert(*key, value.as_str());
                    }
                }
                if !grouped.is_empty() {
                    let bytes = serde_json::to_vec_pretty(&grouped).map_err(|e| e.to_string())?;
                    files.insert((*group_path).to_string(), bytes);
                }
            }
        }
        _ => return Err(format!("未知配置分组：{slot}")),
    }
    Ok(files)
}

pub(super) fn pack(slot: &str, files: &BTreeMap<String, Vec<u8>>) -> Result<Vec<u8>, String> {
    let mut archive = ZipWriter::new(Cursor::new(Vec::new()));
    for (path, bytes) in files {
        if slot_for_member(path) != Some(slot) {
            return Err(format!("文件 {path} 不属于分组 {slot}"));
        }
        archive
            .start_file(
                path,
                SimpleFileOptions::default().compression_method(zip::CompressionMethod::Stored),
            )
            .map_err(|e| e.to_string())?;
        archive.write_all(bytes).map_err(|e| e.to_string())?;
    }
    let raw = archive.finish().map_err(|e| e.to_string())?.into_inner();
    if raw.len() > 512 * 1024 * 1024 {
        return Err("配置包超过大小限制".into());
    }
    Ok(raw)
}

pub(super) fn unpack(
    slot: &str,
    bytes: &[u8],
    validate_content: bool,
) -> Result<BTreeMap<String, Vec<u8>>, String> {
    let mut archive = ZipArchive::new(Cursor::new(bytes)).map_err(|e| e.to_string())?;
    let mut files = BTreeMap::new();
    let mut total = 0u64;
    for index in 0..archive.len() {
        let entry = archive.by_index(index).map_err(|e| e.to_string())?;
        let path = entry.name().map_err(|e| e.to_string())?.into_owned();
        if slot_for_member(&path) != Some(slot) || files.contains_key(&path) {
            return Err(format!("配置包成员无效或重复：{path}"));
        }
        total = total.checked_add(entry.size()).ok_or("配置包大小无效")?;
        if total > 512 * 1024 * 1024 {
            return Err("配置包展开超过大小限制".into());
        }
        let mut raw = Vec::new();
        entry
            .take(512 * 1024 * 1024 + 1)
            .read_to_end(&mut raw)
            .map_err(|e| e.to_string())?;
        if raw.len() as u64 > 512 * 1024 * 1024 {
            return Err("配置包成员超过大小限制".into());
        }
        if validate_content {
            if is_active_config_path(&path) {
                toml::from_str::<toml::Value>(
                    std::str::from_utf8(&raw).map_err(|_| format!("{path} 不是有效文本"))?,
                )
                .map_err(|e| format!("{path} TOML 语法无效：{e}"))?;
            } else if let Some(allowed_keys) = group_keys_for_path(&path) {
                let map: BTreeMap<String, String> = serde_json::from_slice(&raw)
                    .map_err(|e| format!("{path} 设置分组 JSON 无效：{e}"))?;
                for key in map.keys() {
                    if !allowed_keys.contains(&key.as_str()) {
                        return Err(format!("{path} 包含未授权设置项：{key}"));
                    }
                }
            } else if path.ends_with(".json") {
                serde_json::from_slice::<serde_json::Value>(&raw)
                    .map_err(|e| format!("{path} JSON 无效：{e}"))?;
            } else {
                std::str::from_utf8(&raw).map_err(|_| format!("{path} 不是有效文本"))?;
            }
        }
        files.insert(path, raw);
    }
    Ok(files)
}

fn target_path(app_data: &Path, source: &Path, path: &str) -> Result<PathBuf, String> {
    if path == "app/watch_observe.json" {
        Ok(app_data.join("watch_observe.json"))
    } else if let Some(relative) = path.strip_prefix("source/") {
        Ok(source.join(relative))
    } else {
        Err(format!("不支持写入路径：{path}"))
    }
}

fn backup_before_overwrite(source: &Path, member: &str, existing: &[u8]) -> Result<(), String> {
    let stamp = Utc::now().format("%Y%m%d_%H%M%S_%3f");
    match member {
        "source/score_rule.toml" => {
            let dir = source
                .join("strategy_backups")
                .join(format!("cloud-{stamp}"));
            atomic_write(&dir.join("score_rule.toml"), existing)?;
            atomic_write(
                &dir.join("meta.json"),
                &serde_json::to_vec(&serde_json::json!({
                    "version": 1,
                    "createdAt": Utc::now().to_rfc3339(),
                    "sourceKind": "cloud_sync",
                    "sourceFileName": "score_rule.toml",
                    "description": "云端同步覆盖前自动备份"
                }))
                .map_err(|e| e.to_string())?,
            )?;
        }
        "source/chip_change_rule.toml" => {
            let root = source.join("chip_change_rule_backups");
            atomic_write(&root.join(format!("cloud-{stamp}.toml")), existing)?;
            atomic_write(
                &root.join(format!("cloud-{stamp}.toml.meta.json")),
                &serde_json::to_vec(&serde_json::json!({
                    "version": 1,
                    "createdAt": Utc::now().to_rfc3339(),
                    "sourceKind": "cloud_sync",
                    "sourceFileName": "chip_change_rule.toml",
                    "description": "云端同步覆盖前自动备份"
                }))
                .map_err(|e| e.to_string())?,
            )?;
        }
        "source/ind.toml" | "source/chart_indicators.toml" | "source/market_panel.toml" => {
            let name = member.rsplit('/').next().unwrap_or("config.toml");
            let backup = source
                .join("cloud_sync_backups")
                .join(format!("{stamp}_{name}"));
            atomic_write(&backup, existing)?;
        }
        _ => {}
    }
    Ok(())
}

/// 将解包后的文件写入本地，返回需要回写给前端 localStorage 的设置项。
pub(super) fn apply_files(
    app_data: &Path,
    source: &Path,
    files: &BTreeMap<String, Vec<u8>>,
    backup_active: bool,
) -> Result<BTreeMap<String, String>, String> {
    let mut out_settings = BTreeMap::new();
    for (path, bytes) in files {
        if let Some(allowed_keys) = group_keys_for_path(path) {
            let map: BTreeMap<String, String> = serde_json::from_slice(bytes)
                .map_err(|e| format!("{path} 设置分组 JSON 无效：{e}"))?;
            for (key, value) in map {
                if allowed_keys.contains(&key.as_str()) {
                    out_settings.insert(key, value);
                }
            }
            continue;
        }
        if let Some(key) = path.strip_prefix("settings/") {
            let text = String::from_utf8(bytes.clone()).map_err(|_| "设置项不是有效 UTF-8")?;
            out_settings.insert(key.to_string(), text);
            continue;
        }
        let target = target_path(app_data, source, path)?;
        if backup_active && target.exists() {
            let existing = fs::read(&target).map_err(|e| e.to_string())?;
            if existing != *bytes {
                backup_before_overwrite(source, path, &existing)?;
            }
        }
        atomic_write(&target, bytes)?;
    }
    Ok(out_settings)
}
