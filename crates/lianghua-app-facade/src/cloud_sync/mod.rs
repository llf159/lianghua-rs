mod bundle;
mod database;
mod dav;
mod merge;
#[cfg(test)]
mod tests;

pub use bundle::{ALL_SLOTS, allowed_setting, setting_keys};
pub use merge::{FileDiffItem, SlotPreview, SlotResolution};

use chrono::Utc;
use flate2::{Compression, read::GzDecoder, write::GzEncoder};
use lianghua_app_market::watch_observe::WatchObserveStoredRow;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    io::{Read, Write},
    path::{Path, PathBuf},
    sync::RwLock,
};

// 普通 IPC 任务持共享锁；云端同步在本地快照读取或写入落盘阶段独占。
pub static SOURCE_ACCESS: RwLock<()> = RwLock::new(());

const MANIFEST_FORMAT: u32 = 21;

#[derive(Clone, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WebDavConfig {
    pub endpoint: String,
    pub folder: String,
    pub username: String,
    #[serde(default)]
    pub password: String,
    #[serde(default)]
    pub has_password: bool,
}

impl WebDavConfig {
    fn root_url(&self) -> Result<reqwest::Url, String> {
        let mut url = reqwest::Url::parse(self.endpoint.trim()).map_err(|_| "WebDAV 地址无效")?;
        if url.scheme() != "https"
            && !(url.scheme() == "http"
                && matches!(url.host_str(), Some("localhost" | "127.0.0.1" | "[::1]")))
        {
            return Err("WebDAV 必须使用 HTTPS；仅本机测试允许 HTTP".into());
        }
        if !url.username().is_empty()
            || url.password().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
        {
            return Err("地址中不能包含账号、密码、查询参数或片段".into());
        }
        let folder = self.folder.trim();
        if folder.is_empty() || folder.contains(['/', '\\']) || matches!(folder, "." | "..") {
            return Err("请填写一个子文件夹名称，不能直接使用网盘根目录".into());
        }
        url.path_segments_mut()
            .map_err(|_| "地址不支持目录")?
            .pop_if_empty()
            .push(folder)
            .push("");
        if self.username.trim().is_empty() || self.password.is_empty() {
            return Err("请填写账号和第三方应用密码".into());
        }
        Ok(url)
    }
}

pub fn get_config(app_data: &Path) -> Result<WebDavConfig, String> {
    let path = app_data.join("cloud-webdav.json");
    if !path.exists() {
        return Ok(WebDavConfig {
            endpoint: "https://dav.jianguoyun.com/dav/".into(),
            folder: "lianghua-rs".into(),
            ..Default::default()
        });
    }
    read_json(&path)
}

pub fn save_config(app_data: &Path, mut config: WebDavConfig) -> Result<(), String> {
    let old = get_config(app_data)?;
    if config.password.is_empty()
        && config.endpoint.trim() == old.endpoint
        && config.username.trim() == old.username
    {
        config.password = old.password;
    }
    config.endpoint = config.endpoint.trim().into();
    config.folder = config.folder.trim().into();
    config.username = config.username.trim().into();
    config.root_url()?;
    config.has_password = !config.password.is_empty();
    atomic_write(
        &app_data.join("cloud-webdav.json"),
        &serde_json::to_vec(&config).map_err(|e| e.to_string())?,
    )
}

pub fn test_connection(app_data: &Path) -> Result<(), String> {
    let mut dav = dav::Dav::new(&get_config(app_data)?)?;
    dav.acquire()?;
    dav.release()
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub(super) struct Lease {
    owner: String,
    expires: i64,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct SlotRecord {
    pub rev: u64,
    pub hash: String,
    pub updated_at: String,
    pub size: u64,
    pub compressed_size: u64,
    #[serde(default)]
    pub dates: Vec<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub(super) struct Manifest {
    pub format: u32,
    pub slots: BTreeMap<String, SlotRecord>,
    pub lease: Option<Lease>,
}

impl Default for Manifest {
    fn default() -> Self {
        Self {
            format: MANIFEST_FORMAT,
            slots: BTreeMap::new(),
            lease: None,
        }
    }
}

impl Manifest {
    pub fn validate(&self) -> Result<(), String> {
        if self.format != MANIFEST_FORMAT {
            return Err("云端同步格式不兼容，请更新应用或更换新同步目录".into());
        }
        for (slot, rec) in &self.slots {
            if !ALL_SLOTS.contains(&slot.as_str()) {
                return Err(format!("云端包含未知同步分组：{slot}"));
            }
            if !valid_hash(&rec.hash) {
                return Err(format!("云端分组 {slot} 校验摘要无效"));
            }
        }
        Ok(())
    }
}

#[derive(Clone, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct BaseRecord {
    hash: String,
    #[serde(default)]
    local_hash: Option<String>,
}

#[derive(Clone, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct SyncState {
    #[serde(default)]
    base: BTreeMap<String, BaseRecord>,
}

#[derive(Clone, Copy, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub enum SyncScope {
    #[default]
    All,
    Management,
    Watchlists,
    Strategies,
    Settings,
    Results,
}

impl SyncScope {
    fn slots(self) -> Vec<&'static str> {
        match self {
            Self::All => ALL_SLOTS.to_vec(),
            Self::Management => vec!["strategies", "settings", "triggers", "similarity"],
            Self::Watchlists => vec!["watchlists"],
            Self::Strategies => vec!["strategies"],
            Self::Settings => vec!["settings"],
            Self::Results => vec!["triggers", "similarity"],
        }
    }
}

#[derive(Clone, Copy, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum TransferMode {
    Upload,
    Download,
    Merge,
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CloudSlotInfo {
    pub slot: String,
    pub cloud: Option<SlotRecord>,
    pub base_hash: Option<String>,
    pub remote_changed: bool,
}

#[derive(Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SyncResult {
    pub uploaded: usize,
    pub downloaded: usize,
    pub skipped: usize,
    pub conflicts: Vec<String>,
    pub uploaded_bytes: u64,
    pub downloaded_bytes: u64,
    pub transferred_bytes: u64,
    pub settings: BTreeMap<String, String>,
    pub warnings: Vec<String>,
    pub uploaded_slots: Vec<String>,
    pub downloaded_slots: Vec<String>,
    pub slots: Vec<CloudSlotInfo>,
    pub watch_rows: Option<Vec<WatchObserveStoredRow>>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct UploadSizeItem {
    pub slot: String,
    pub compressed_bytes: u64,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct UploadEstimate {
    pub initial_upload_bytes: u64,
    pub configuration_bytes: u64,
    pub triggers_bytes: u64,
    pub similarity_bytes: u64,
    pub monthly_22_days_bytes: u64,
    pub missing_similarity: bool,
    pub items: Vec<UploadSizeItem>,
}

fn validate_slot(slot: &str) -> Result<(), String> {
    if ALL_SLOTS.contains(&slot) {
        Ok(())
    } else {
        Err(format!("不支持的同步分组：{slot}"))
    }
}

fn local_root(app_data: &Path, source: &Path, config: &WebDavConfig) -> Result<PathBuf, String> {
    let key = digest(
        format!(
            "{}\0{}\0{}\0{}",
            config.endpoint,
            config.folder,
            config.username,
            source.to_string_lossy()
        )
        .as_bytes(),
    );
    let path = app_data.join("cloud-sync-v21").join(key);
    fs::create_dir_all(path.join("objects")).map_err(|e| e.to_string())?;
    Ok(path)
}

fn load_state(local: &Path) -> Result<SyncState, String> {
    let path = local.join("state.json");
    if path.exists() {
        read_json(&path)
    } else {
        Ok(SyncState::default())
    }
}

fn save_state(local: &Path, state: &SyncState) -> Result<(), String> {
    atomic_write(
        &local.join("state.json"),
        &serde_json::to_vec_pretty(state).map_err(|e| e.to_string())?,
    )
}

fn build_slot_infos(manifest: &Manifest, state: &SyncState) -> Vec<CloudSlotInfo> {
    ALL_SLOTS
        .iter()
        .map(|slot| {
            let cloud = manifest.slots.get(*slot).cloned();
            let base_hash = state.base.get(*slot).map(|b| b.hash.clone());
            let remote_changed = cloud
                .as_ref()
                .is_some_and(|c| base_hash.as_deref() != Some(c.hash.as_str()));
            CloudSlotInfo {
                slot: (*slot).to_string(),
                cloud,
                base_hash,
                remote_changed,
            }
        })
        .collect()
}

fn export_local_slot(
    slot: &str,
    app_data: &Path,
    source: &Path,
    settings: &BTreeMap<String, String>,
) -> Result<Option<(Vec<u8>, Vec<String>)>, String> {
    if database::is_db_slot(slot) {
        database::export_slot(source, slot)
    } else {
        let files = bundle::collect_slot_files(slot, app_data, source, settings)?;
        if files.is_empty() {
            Ok(None)
        } else {
            Ok(Some((bundle::pack(slot, &files)?, Vec::new())))
        }
    }
}

fn read_watch_rows(app_data: &Path) -> Option<Vec<WatchObserveStoredRow>> {
    let path = app_data.join("watch_observe.json");
    fs::read(&path)
        .ok()
        .and_then(|bytes| serde_json::from_slice(&bytes).ok())
}

fn write_watch_rows(app_data: &Path, rows: &[WatchObserveStoredRow]) -> Result<(), String> {
    let payload = serde_json::to_vec_pretty(rows).map_err(|e| e.to_string())?;
    atomic_write(&app_data.join("watch_observe.json"), &payload)
}

pub fn list_slots(app_data: &Path, source: &Path) -> Result<Vec<CloudSlotInfo>, String> {
    let config = get_config(app_data)?;
    let local = local_root(app_data, source, &config)?;
    let state = load_state(&local)?;
    let mut dav = dav::Dav::new(&config)?;
    dav.read_manifest()?;
    Ok(build_slot_infos(&dav.manifest, &state))
}

pub fn estimate_upload(
    app_data: &Path,
    source: &Path,
    settings: &BTreeMap<String, String>,
) -> Result<UploadEstimate, String> {
    let _guard = SOURCE_ACCESS
        .try_write()
        .map_err(|_| "下载、计算或数据操作正在进行，请完成后再测算")?;
    let mut initial_upload_bytes = 0u64;
    let mut configuration_bytes = 0u64;
    let mut triggers_bytes = 0u64;
    let mut similarity_bytes = 0u64;
    let mut items = Vec::new();
    for slot in SyncScope::Management.slots() {
        let Some((bytes, _)) = export_local_slot(slot, app_data, source, settings)? else {
            continue;
        };
        let size = encode(&bytes)?.len() as u64;
        initial_upload_bytes += size;
        match slot {
            "triggers" => triggers_bytes = size,
            "similarity" => similarity_bytes = size,
            _ => configuration_bytes += size,
        }
        items.push(UploadSizeItem {
            slot: slot.to_string(),
            compressed_bytes: size,
        });
    }
    Ok(UploadEstimate {
        initial_upload_bytes,
        configuration_bytes,
        triggers_bytes,
        similarity_bytes,
        monthly_22_days_bytes: configuration_bytes + (triggers_bytes + similarity_bytes) * 22,
        missing_similarity: similarity_bytes == 0,
        items,
    })
}

pub fn sync(
    app_data: &Path,
    source: &Path,
    settings: BTreeMap<String, String>,
    download_only: bool,
    progress: impl Fn(&str),
) -> Result<SyncResult, String> {
    sync_scoped(
        app_data,
        source,
        settings,
        download_only,
        SyncScope::All,
        None,
        progress,
    )
}

pub fn sync_scoped(
    app_data: &Path,
    source: &Path,
    settings: BTreeMap<String, String>,
    download_only: bool,
    scope: SyncScope,
    watch_rows_input: Option<Vec<WatchObserveStoredRow>>,
    progress: impl Fn(&str),
) -> Result<SyncResult, String> {
    let config = get_config(app_data)?;
    let local = local_root(app_data, source, &config)?;
    let mut state = load_state(&local)?;
    let slots = scope.slots();

    progress("正在准备本地数据快照");
    let local_snaps: BTreeMap<String, (Vec<u8>, Vec<String>)> = {
        let _guard = SOURCE_ACCESS
            .try_write()
            .map_err(|_| "下载、计算或数据操作正在进行，请完成后再同步")?;
        if let Some(rows) = watch_rows_input.as_ref() {
            write_watch_rows(app_data, rows)?;
        }
        let mut snaps = BTreeMap::new();
        for slot in &slots {
            if let Some(pair) = export_local_slot(slot, app_data, source, &settings)? {
                snaps.insert((*slot).to_string(), pair);
            }
        }
        snaps
    };

    progress(if download_only {
        "正在读取云端目录"
    } else {
        "正在连接云端并取得同步锁"
    });
    let mut dav = dav::Dav::new(&config)?;
    if download_only {
        dav.read_manifest()?;
    } else {
        dav.acquire()?;
    }

    let mut result = SyncResult::default();
    let mut manifest_changed = false;
    let mut obsolete_hashes = BTreeSet::new();
    let mut pending_downloads: Vec<(String, SlotRecord, Vec<u8>)> = Vec::new();

    for slot in &slots {
        let slot_str = (*slot).to_string();
        let local_entry = local_snaps.get(&slot_str);
        let local_hash = local_entry.map(|(b, _)| digest(b));
        let cloud_rec = dav.manifest.slots.get(&slot_str).cloned();
        let base_rec = state.base.get(&slot_str).cloned();

        // 1. 两端内容一致，直接跳过并刷新基线。
        if let (Some(lh), Some(cr)) = (&local_hash, &cloud_rec)
            && lh == &cr.hash
        {
            state.base.insert(
                slot_str,
                BaseRecord {
                    hash: cr.hash.clone(),
                    local_hash: None,
                },
            );
            result.skipped += 1;
            continue;
        }

        let local_unchanged = match (&local_hash, &base_rec) {
            (None, None) => true,
            (Some(lh), Some(br)) => br.local_hash.as_deref().unwrap_or(&br.hash) == lh.as_str(),
            _ => false,
        };
        let cloud_unchanged = match (&cloud_rec, &base_rec) {
            (None, _) => true,
            (Some(cr), Some(br)) => cr.hash == br.hash,
            (Some(_), None) => false,
        };

        if download_only {
            let Some(cr) = cloud_rec else {
                result.skipped += 1;
                continue;
            };
            progress(&format!("正在下载：{slot}"));
            let raw = dav.download(&cr.hash, &local.join("objects"))?;
            pending_downloads.push((slot_str, cr, raw));
            continue;
        }

        // 2. 仅云端有更新（或本机为空）→ 下载
        if local_unchanged && let Some(cr) = cloud_rec {
            progress(&format!("正在下载：{slot}"));
            let raw = dav.download(&cr.hash, &local.join("objects"))?;
            pending_downloads.push((slot_str, cr, raw));
            continue;
        }

        // 3. 仅本地有更新（或云端为空）→ 上传；数据库快照若本地最新日期晚于云端也直接发布。
        let db_newer = database::is_db_slot(slot)
            && match (local_entry, &cloud_rec) {
                (Some((_, ld)), Some(cr)) => ld.iter().max() > cr.dates.iter().max(),
                _ => false,
            };
        if (cloud_unchanged || db_newer)
            && let Some((bytes, dates)) = local_entry
        {
            progress(&format!("正在上传：{slot}"));
            if !database::is_db_slot(slot) {
                bundle::unpack(slot, bytes, true)?;
            }
            let hash = digest(bytes);
            let compressed = encode(bytes)?;
            dav.upload(&hash, &compressed)?;
            atomic_write(
                &local.join("objects").join(format!("{hash}.gz")),
                &compressed,
            )?;
            if let Some(old) = dav.manifest.slots.get(&slot_str)
                && old.hash != hash
            {
                obsolete_hashes.insert(old.hash.clone());
            }
            let next_rev = dav.manifest.slots.get(&slot_str).map_or(1, |r| r.rev + 1);
            dav.manifest.slots.insert(
                slot_str.clone(),
                SlotRecord {
                    rev: next_rev,
                    hash: hash.clone(),
                    updated_at: Utc::now().to_rfc3339(),
                    size: bytes.len() as u64,
                    compressed_size: compressed.len() as u64,
                    dates: dates.clone(),
                },
            );
            state.base.insert(
                slot_str.clone(),
                BaseRecord {
                    hash,
                    local_hash: None,
                },
            );
            manifest_changed = true;
            result.uploaded += 1;
            result.uploaded_slots.push(slot_str);
            continue;
        }

        // 4. 两端均无数据
        if local_entry.is_none() && cloud_rec.is_none() {
            result.skipped += 1;
            continue;
        }

        // 5. 两端均有修改 → 标记冲突，交由用户查看差异并合并/选择。
        result.conflicts.push(slot_str);
    }

    if !download_only {
        if manifest_changed {
            dav.persist()?;
            for old_hash in obsolete_hashes {
                dav.delete_object(&old_hash);
            }
        }
        dav.release()?;
    }

    // 应用下载到本地（独占 SOURCE_ACCESS，避免与计算/编辑冲突）
    if !pending_downloads.is_empty() {
        let _guard = SOURCE_ACCESS
            .try_write()
            .map_err(|_| "下载或计算正在进行，未能应用云端更新，请稍后重试")?;
        for (slot, rec, raw) in pending_downloads {
            if slot == "triggers" && database::triggers_require_replace_all(source, &raw)? {
                result.conflicts.push(slot);
                result
                    .warnings
                    .push("触发结果策略快照不同或来源未知，请点击“查看/选择”确认整库替换".into());
                continue;
            }
            if database::is_db_slot(&slot) {
                database::import_slot(source, &slot, &raw, false)?;
            } else {
                let files = bundle::unpack(&slot, &raw, true)?;
                let applied_settings = bundle::apply_files(app_data, source, &files, true)?;
                result.settings.extend(applied_settings);
                if slot == "watchlists" {
                    result.watch_rows = read_watch_rows(app_data);
                }
            }
            // 重新计算应用后的本地哈希（若产生了自动备份，避免下次同步误判本地已编辑）
            let post_settings = merge_settings_view(&settings, &result.settings);
            let post_hash = export_local_slot(&slot, app_data, source, &post_settings)?
                .map(|(b, _)| digest(&b));
            let local_hash = post_hash.filter(|h| h != &rec.hash);
            state.base.insert(
                slot.clone(),
                BaseRecord {
                    hash: rec.hash,
                    local_hash,
                },
            );
            result.downloaded += 1;
            result.downloaded_slots.push(slot);
        }
    }

    save_state(&local, &state)?;
    result.uploaded_bytes = dav.uploaded_bytes;
    result.downloaded_bytes = dav.downloaded_bytes;
    result.transferred_bytes = dav.uploaded_bytes + dav.downloaded_bytes;
    result.slots = build_slot_infos(&dav.manifest, &state);
    Ok(result)
}

pub fn preview_slot(
    app_data: &Path,
    source: &Path,
    slot: &str,
    settings: &BTreeMap<String, String>,
) -> Result<SlotPreview, String> {
    validate_slot(slot)?;
    let config = get_config(app_data)?;
    let local = local_root(app_data, source, &config)?;
    let state = load_state(&local)?;

    let local_snap = {
        let _guard = SOURCE_ACCESS
            .try_write()
            .map_err(|_| "数据操作正在进行，请稍后查看差异")?;
        export_local_slot(slot, app_data, source, settings)?
    };
    let mut dav = dav::Dav::new(&config)?;
    dav.read_manifest()?;
    let cloud_rec = dav.manifest.slots.get(slot).cloned();
    let cloud_bytes = match &cloud_rec {
        Some(rec) => Some(dav.download(&rec.hash, &local.join("objects"))?),
        None => None,
    };

    let base_bytes = state.base.get(slot).and_then(|base| {
        let path = local.join("objects").join(format!("{}.gz", base.hash));
        let compressed = fs::read(path).ok()?;
        let raw = decode(&compressed, 512 * 1024 * 1024).ok()?;
        (digest(&raw) == base.hash).then_some(raw)
    });

    if database::is_db_slot(slot) {
        let _guard = SOURCE_ACCESS
            .try_write()
            .map_err(|_| "数据操作正在进行，请稍后查看差异")?;
        return merge::build_db_preview(
            source,
            slot,
            local_snap.as_ref().map(|(b, _)| b.as_slice()),
            cloud_bytes.as_deref(),
            cloud_rec.as_ref().map_or(0, |r| r.rev),
            cloud_rec.as_ref().map(|r| r.updated_at.clone()),
            base_bytes.is_some(),
        );
    }

    let local_files = match &local_snap {
        Some((b, _)) => bundle::unpack(slot, b, false)?,
        None => BTreeMap::new(),
    };
    let cloud_files = match &cloud_bytes {
        Some(b) => bundle::unpack(slot, b, false)?,
        None => BTreeMap::new(),
    };
    let base_files = match &base_bytes {
        Some(b) => Some(bundle::unpack(slot, b, false)?),
        None => None,
    };
    let files = merge::build_file_diffs(slot, &local_files, &cloud_files, base_files.as_ref());
    Ok(SlotPreview {
        slot: slot.to_string(),
        local_hash: local_snap.as_ref().map(|(b, _)| digest(b)),
        cloud_hash: cloud_bytes.as_ref().map(|b| digest(b)),
        cloud_rev: cloud_rec.as_ref().map_or(0, |r| r.rev),
        cloud_updated_at: cloud_rec.as_ref().map(|r| r.updated_at.clone()),
        base_available: base_files.is_some(),
        files,
        local_dates: Vec::new(),
        cloud_dates: Vec::new(),
        overlap_dates: Vec::new(),
        replace_all: false,
    })
}

pub fn resolve_slot(
    app_data: &Path,
    source: &Path,
    slot: &str,
    resolution: SlotResolution,
    settings: BTreeMap<String, String>,
    watch_rows_input: Option<Vec<WatchObserveStoredRow>>,
    progress: impl Fn(&str),
) -> Result<SyncResult, String> {
    validate_slot(slot)?;
    let config = get_config(app_data)?;
    let local = local_root(app_data, source, &config)?;
    let mut state = load_state(&local)?;
    let mut result = SyncResult::default();

    let _guard = SOURCE_ACCESS
        .try_write()
        .map_err(|_| "下载、计算或数据操作正在进行，请完成后再操作")?;
    if slot == "watchlists"
        && let Some(rows) = watch_rows_input.as_ref()
    {
        write_watch_rows(app_data, rows)?;
    }

    let mut dav = dav::Dav::new(&config)?;
    match resolution {
        SlotResolution::DownloadCloud {
            confirm_replace_all,
        } => {
            progress("正在读取云端数据");
            dav.read_manifest()?;
            let rec = dav
                .manifest
                .slots
                .get(slot)
                .cloned()
                .ok_or("云端暂无该分组数据")?;
            let raw = dav.download(&rec.hash, &local.join("objects"))?;
            progress("正在写入本地");
            if database::is_db_slot(slot) {
                database::import_slot(source, slot, &raw, confirm_replace_all)?;
            } else {
                let files = bundle::unpack(slot, &raw, true)?;
                result.settings = bundle::apply_files(app_data, source, &files, true)?;
                if slot == "watchlists" {
                    result.watch_rows = read_watch_rows(app_data);
                }
            }
            let post_settings = merge_settings_view(&settings, &result.settings);
            let post_hash =
                export_local_slot(slot, app_data, source, &post_settings)?.map(|(b, _)| digest(&b));
            state.base.insert(
                slot.to_string(),
                BaseRecord {
                    hash: rec.hash.clone(),
                    local_hash: post_hash.filter(|h| h != &rec.hash),
                },
            );
            result.downloaded = 1;
            result.downloaded_slots.push(slot.to_string());
        }
        SlotResolution::UploadLocal => {
            progress("正在打包本地数据");
            let (bytes, dates) = export_local_slot(slot, app_data, source, &settings)?
                .ok_or("本地暂无该分组数据可上传")?;
            if !database::is_db_slot(slot) {
                bundle::unpack(slot, &bytes, true)?;
            }
            progress("正在上传到云端");
            dav.acquire()?;
            let hash = digest(&bytes);
            let compressed = encode(&bytes)?;
            dav.upload(&hash, &compressed)?;
            atomic_write(
                &local.join("objects").join(format!("{hash}.gz")),
                &compressed,
            )?;
            let old_hash = dav
                .manifest
                .slots
                .get(slot)
                .filter(|r| r.hash != hash)
                .map(|r| r.hash.clone());
            let next_rev = dav.manifest.slots.get(slot).map_or(1, |r| r.rev + 1);
            dav.manifest.slots.insert(
                slot.to_string(),
                SlotRecord {
                    rev: next_rev,
                    hash: hash.clone(),
                    updated_at: Utc::now().to_rfc3339(),
                    size: bytes.len() as u64,
                    compressed_size: compressed.len() as u64,
                    dates,
                },
            );
            dav.persist()?;
            if let Some(old) = old_hash {
                dav.delete_object(&old);
            }
            dav.release()?;
            state.base.insert(
                slot.to_string(),
                BaseRecord {
                    hash,
                    local_hash: None,
                },
            );
            result.uploaded = 1;
            result.uploaded_slots.push(slot.to_string());
        }
        SlotResolution::MergeFiles { choices } => {
            if database::is_db_slot(slot) || slot == "watchlists" {
                return Err("该分组不支持逐文件合并".into());
            }
            progress("正在读取云端并合并文件");
            dav.acquire()?;
            let local_files = bundle::collect_slot_files(slot, app_data, source, &settings)?;
            let cloud_files = match dav.manifest.slots.get(slot).cloned() {
                Some(rec) => {
                    let raw = dav.download(&rec.hash, &local.join("objects"))?;
                    bundle::unpack(slot, &raw, false)?
                }
                None => BTreeMap::new(),
            };
            let merged = merge::merge_bundle_files(slot, &local_files, &cloud_files, &choices)?;
            let bytes = bundle::pack(slot, &merged)?;
            bundle::unpack(slot, &bytes, true)?;
            result.settings = bundle::apply_files(app_data, source, &merged, false)?;
            let hash = digest(&bytes);
            let compressed = encode(&bytes)?;
            dav.upload(&hash, &compressed)?;
            atomic_write(
                &local.join("objects").join(format!("{hash}.gz")),
                &compressed,
            )?;
            let old_hash = dav
                .manifest
                .slots
                .get(slot)
                .filter(|r| r.hash != hash)
                .map(|r| r.hash.clone());
            let next_rev = dav.manifest.slots.get(slot).map_or(1, |r| r.rev + 1);
            dav.manifest.slots.insert(
                slot.to_string(),
                SlotRecord {
                    rev: next_rev,
                    hash: hash.clone(),
                    updated_at: Utc::now().to_rfc3339(),
                    size: bytes.len() as u64,
                    compressed_size: compressed.len() as u64,
                    dates: Vec::new(),
                },
            );
            dav.persist()?;
            if let Some(old) = old_hash {
                dav.delete_object(&old);
            }
            dav.release()?;
            state.base.insert(
                slot.to_string(),
                BaseRecord {
                    hash,
                    local_hash: None,
                },
            );
            result.uploaded = 1;
            result.uploaded_slots.push(slot.to_string());
        }
        SlotResolution::MergeWatchlists => {
            if slot != "watchlists" {
                return Err("仅自选分组支持名单合并".into());
            }
            progress("正在合并两端自选");
            dav.acquire()?;
            let local_files =
                bundle::collect_slot_files("watchlists", app_data, source, &settings)?;
            let cloud_files = match dav.manifest.slots.get("watchlists").cloned() {
                Some(rec) => {
                    let raw = dav.download(&rec.hash, &local.join("objects"))?;
                    bundle::unpack("watchlists", &raw, false)?
                }
                None => BTreeMap::new(),
            };
            let (merged, watch_rows) = merge::merge_watchlist_files(&cloud_files, &local_files)?;
            let bytes = bundle::pack("watchlists", &merged)?;
            result.settings = bundle::apply_files(app_data, source, &merged, false)?;
            result.watch_rows = Some(watch_rows);
            let hash = digest(&bytes);
            let compressed = encode(&bytes)?;
            dav.upload(&hash, &compressed)?;
            atomic_write(
                &local.join("objects").join(format!("{hash}.gz")),
                &compressed,
            )?;
            let old_hash = dav
                .manifest
                .slots
                .get("watchlists")
                .filter(|r| r.hash != hash)
                .map(|r| r.hash.clone());
            let next_rev = dav
                .manifest
                .slots
                .get("watchlists")
                .map_or(1, |r| r.rev + 1);
            dav.manifest.slots.insert(
                "watchlists".to_string(),
                SlotRecord {
                    rev: next_rev,
                    hash: hash.clone(),
                    updated_at: Utc::now().to_rfc3339(),
                    size: bytes.len() as u64,
                    compressed_size: compressed.len() as u64,
                    dates: Vec::new(),
                },
            );
            dav.persist()?;
            if let Some(old) = old_hash {
                dav.delete_object(&old);
            }
            dav.release()?;
            state.base.insert(
                "watchlists".to_string(),
                BaseRecord {
                    hash,
                    local_hash: None,
                },
            );
            result.uploaded = 1;
            result.uploaded_slots.push("watchlists".to_string());
        }
    }

    save_state(&local, &state)?;
    result.uploaded_bytes = dav.uploaded_bytes;
    result.downloaded_bytes = dav.downloaded_bytes;
    result.transferred_bytes = dav.uploaded_bytes + dav.downloaded_bytes;
    result.slots = build_slot_infos(&dav.manifest, &state);
    Ok(result)
}

pub fn transfer_slot(
    app_data: &Path,
    source: &Path,
    slot: &str,
    mode: TransferMode,
    settings: BTreeMap<String, String>,
    watch_rows_input: Option<Vec<WatchObserveStoredRow>>,
    progress: impl Fn(&str),
) -> Result<SyncResult, String> {
    let resolution = match mode {
        TransferMode::Upload => SlotResolution::UploadLocal,
        TransferMode::Download => SlotResolution::DownloadCloud {
            confirm_replace_all: false,
        },
        TransferMode::Merge => {
            if slot == "watchlists" {
                SlotResolution::MergeWatchlists
            } else {
                SlotResolution::MergeFiles {
                    choices: BTreeMap::new(),
                }
            }
        }
    };
    resolve_slot(
        app_data,
        source,
        slot,
        resolution,
        settings,
        watch_rows_input,
        progress,
    )
}

fn merge_settings_view(
    base: &BTreeMap<String, String>,
    updates: &BTreeMap<String, String>,
) -> BTreeMap<String, String> {
    let mut merged = base.clone();
    for (k, v) in updates {
        merged.insert(k.clone(), v.clone());
    }
    merged
}

fn valid_hash(hash: &str) -> bool {
    hash.len() == 64 && hash.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

pub(super) fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn read_json<T: serde::de::DeserializeOwned>(path: &Path) -> Result<T, String> {
    serde_json::from_slice(&fs::read(path).map_err(|e| e.to_string())?).map_err(|e| e.to_string())
}

pub(super) fn atomic_write(path: &Path, bytes: &[u8]) -> Result<(), String> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).map_err(|e| e.to_string())?;
    }
    let temp = path.with_extension(format!(
        "tmp.{}.{}",
        std::process::id(),
        Utc::now().timestamp_nanos_opt().unwrap_or_default()
    ));
    fs::write(&temp, bytes).map_err(|e| e.to_string())?;
    fs::rename(&temp, path).map_err(|e| {
        let _ = fs::remove_file(&temp);
        e.to_string()
    })
}

pub(super) fn encode(bytes: &[u8]) -> Result<Vec<u8>, String> {
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(bytes).map_err(|e| e.to_string())?;
    encoder.finish().map_err(|e| e.to_string())
}

pub(super) fn decode(bytes: &[u8], limit: u64) -> Result<Vec<u8>, String> {
    let mut out = Vec::new();
    GzDecoder::new(bytes)
        .take(limit + 1)
        .read_to_end(&mut out)
        .map_err(|e| e.to_string())?;
    if out.len() as u64 > limit {
        return Err("解压内容超过大小限制".into());
    }
    Ok(out)
}
