#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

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

fn main() {
    #[cfg(target_os = "linux")]
    if std::env::var_os("SNAP").is_some() {
        for key in [
            "GDK_PIXBUF_MODULEDIR",
            "GDK_PIXBUF_MODULE_FILE",
            "GIO_MODULE_DIR",
            "GTK_EXE_PREFIX",
            "GTK_IM_MODULE_FILE",
            "GTK_MODULES",
            "GTK_PATH",
        ] {
            std::env::remove_var(key);
        }
    }

    app_runtime::run();
}
