mod app_runtime;
mod cloud_sync_bridge;
mod data_download_bridge;
mod data_source_session;
mod managed_source_bridge;
mod research_bridge;
mod task_control;
mod warehouse;
mod watch_bridge;
#[cfg(target_os = "android")]
mod watch_market;

#[cfg_attr(mobile, tauri::mobile_entry_point)]
pub fn run() {
    app_runtime::run();
}
