use lianghua_app_facade::cloud_sync::{
    self, CloudSlotInfo, SlotPreview, SlotResolution, SyncResult, SyncScope, TransferMode,
    UploadEstimate, WebDavConfig,
};
use std::{collections::BTreeMap, sync::Mutex};
use tauri::{Emitter, Manager};

// 防止本机两个窗口同时操作同一个同步状态文件。
static CLOUD_TASK: Mutex<()> = Mutex::new(());

#[tauri::command]
pub fn get_cloud_sync_config(app: tauri::AppHandle) -> Result<WebDavConfig, String> {
    let root = app.path().app_data_dir().map_err(|e| e.to_string())?;
    let mut config = cloud_sync::get_config(&root)?;
    config.has_password = !config.password.is_empty();
    config.password.clear();
    Ok(config)
}

#[tauri::command]
pub fn get_cloud_sync_setting_keys() -> Vec<String> {
    cloud_sync::setting_keys()
        .iter()
        .map(|key| (*key).to_string())
        .collect()
}

#[tauri::command]
pub async fn save_cloud_sync_config(
    app: tauri::AppHandle,
    config: WebDavConfig,
) -> Result<(), String> {
    tauri::async_runtime::spawn_blocking(move || {
        let _guard = CLOUD_TASK
            .try_lock()
            .map_err(|_| "云端操作正在进行，请完成后再修改连接")?;
        cloud_sync::save_config(
            &app.path().app_data_dir().map_err(|e| e.to_string())?,
            config,
        )
    })
    .await
    .map_err(|e| e.to_string())?
}

#[tauri::command]
pub async fn test_cloud_sync_connection(app: tauri::AppHandle) -> Result<(), String> {
    tauri::async_runtime::spawn_blocking(move || {
        let _guard = CLOUD_TASK.try_lock().map_err(|_| "云端操作正在进行")?;
        cloud_sync::test_connection(&app.path().app_data_dir().map_err(|e| e.to_string())?)
    })
    .await
    .map_err(|e| e.to_string())?
}

#[tauri::command]
pub async fn list_cloud_sync_slots(app: tauri::AppHandle) -> Result<Vec<CloudSlotInfo>, String> {
    tauri::async_runtime::spawn_blocking(move || {
        let _guard = CLOUD_TASK.try_lock().map_err(|_| "云端操作正在进行")?;
        let source = crate::warehouse::warehouse_root(&app)?.join("source");
        cloud_sync::list_slots(
            &app.path().app_data_dir().map_err(|e| e.to_string())?,
            &source,
        )
    })
    .await
    .map_err(|e| e.to_string())?
}

#[tauri::command]
pub async fn estimate_cloud_sync_upload(
    app: tauri::AppHandle,
    settings: BTreeMap<String, String>,
) -> Result<UploadEstimate, String> {
    tauri::async_runtime::spawn_blocking(move || {
        let _guard = CLOUD_TASK.try_lock().map_err(|_| "云端操作正在进行")?;
        let source = crate::warehouse::warehouse_root(&app)?.join("source");
        cloud_sync::estimate_upload(
            &app.path().app_data_dir().map_err(|e| e.to_string())?,
            &source,
            &settings,
        )
    })
    .await
    .map_err(|e| e.to_string())?
}

#[tauri::command]
pub async fn run_cloud_sync(
    app: tauri::AppHandle,
    settings: BTreeMap<String, String>,
    download_only: Option<bool>,
    scope: Option<SyncScope>,
    watch_rows: Option<Vec<lianghua_app_market::watch_observe::WatchObserveStoredRow>>,
) -> Result<SyncResult, String> {
    tauri::async_runtime::spawn_blocking(move || {
        let _guard = CLOUD_TASK.try_lock().map_err(|_| "云端操作正在进行")?;
        let source = crate::warehouse::warehouse_root(&app)?.join("source");
        cloud_sync::sync_scoped(
            &app.path().app_data_dir().map_err(|e| e.to_string())?,
            &source,
            settings,
            download_only.unwrap_or(false),
            scope.unwrap_or(SyncScope::Management),
            watch_rows,
            |message| {
                let _ = app.emit("cloud-sync-progress", message);
            },
        )
    })
    .await
    .map_err(|e| e.to_string())?
}

#[tauri::command]
pub async fn preview_cloud_sync_slot(
    app: tauri::AppHandle,
    slot: String,
    settings: BTreeMap<String, String>,
) -> Result<SlotPreview, String> {
    tauri::async_runtime::spawn_blocking(move || {
        let _guard = CLOUD_TASK.try_lock().map_err(|_| "云端操作正在进行")?;
        let source = crate::warehouse::warehouse_root(&app)?.join("source");
        cloud_sync::preview_slot(
            &app.path().app_data_dir().map_err(|e| e.to_string())?,
            &source,
            &slot,
            &settings,
        )
    })
    .await
    .map_err(|e| e.to_string())?
}

#[tauri::command]
pub async fn resolve_cloud_sync_slot(
    app: tauri::AppHandle,
    slot: String,
    resolution: SlotResolution,
    settings: BTreeMap<String, String>,
    watch_rows: Option<Vec<lianghua_app_market::watch_observe::WatchObserveStoredRow>>,
) -> Result<SyncResult, String> {
    tauri::async_runtime::spawn_blocking(move || {
        let _guard = CLOUD_TASK.try_lock().map_err(|_| "云端操作正在进行")?;
        let source = crate::warehouse::warehouse_root(&app)?.join("source");
        cloud_sync::resolve_slot(
            &app.path().app_data_dir().map_err(|e| e.to_string())?,
            &source,
            &slot,
            resolution,
            settings,
            watch_rows,
            |message| {
                let _ = app.emit("cloud-sync-progress", message);
            },
        )
    })
    .await
    .map_err(|e| e.to_string())?
}

#[tauri::command]
pub async fn transfer_cloud_sync_slot(
    app: tauri::AppHandle,
    slot: String,
    mode: TransferMode,
    settings: BTreeMap<String, String>,
    watch_rows: Option<Vec<lianghua_app_market::watch_observe::WatchObserveStoredRow>>,
) -> Result<SyncResult, String> {
    tauri::async_runtime::spawn_blocking(move || {
        let _guard = CLOUD_TASK.try_lock().map_err(|_| "云端操作正在进行")?;
        let source = crate::warehouse::warehouse_root(&app)?.join("source");
        cloud_sync::transfer_slot(
            &app.path().app_data_dir().map_err(|e| e.to_string())?,
            &source,
            &slot,
            mode,
            settings,
            watch_rows,
            |message| {
                let _ = app.emit("cloud-sync-progress", message);
            },
        )
    })
    .await
    .map_err(|e| e.to_string())?
}
