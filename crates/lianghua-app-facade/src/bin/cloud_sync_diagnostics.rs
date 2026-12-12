use lianghua_app_facade::cloud_sync;
use std::{collections::BTreeMap, env, fs, path::Path};

fn main() -> Result<(), String> {
    let args: Vec<String> = env::args().collect();
    match args.get(1).map(String::as_str) {
        Some("estimate") if args.len() == 4 => {
            let estimate = cloud_sync::estimate_upload(
                Path::new(&args[3]),
                Path::new(&args[2]),
                &BTreeMap::new(),
            )?;
            println!(
                "{}",
                serde_json::to_string_pretty(&estimate).map_err(|e| e.to_string())?
            );
            Ok(())
        }
        Some("test") if args.len() == 3 => {
            let config: cloud_sync::WebDavConfig =
                serde_json::from_slice(&fs::read(&args[2]).map_err(|e| e.to_string())?)
                    .map_err(|e| e.to_string())?;
            if !config.folder.starts_with("lhtest-") {
                return Err("诊断只允许 lhtest- 开头的临时子目录，避免触碰正式云端数据".into());
            }
            let app_a = tempfile::tempdir().map_err(|e| e.to_string())?;
            let source_a = tempfile::tempdir().map_err(|e| e.to_string())?;
            let app_b = tempfile::tempdir().map_err(|e| e.to_string())?;
            let source_b = tempfile::tempdir().map_err(|e| e.to_string())?;
            cloud_sync::save_config(app_a.path(), config.clone())?;
            cloud_sync::save_config(app_b.path(), config)?;
            cloud_sync::test_connection(app_a.path())?;
            fs::write(source_a.path().join("score_rule.toml"), "version = 1\n")
                .map_err(|e| e.to_string())?;
            fs::write(source_a.path().join("market_panel.toml"), "version = 1\n")
                .map_err(|e| e.to_string())?;
            let first = cloud_sync::sync(
                app_a.path(),
                source_a.path(),
                BTreeMap::new(),
                false,
                |stage| eprintln!("{stage}"),
            )?;
            let received = cloud_sync::sync(
                app_b.path(),
                source_b.path(),
                BTreeMap::new(),
                false,
                |stage| eprintln!("{stage}"),
            )?;
            let duplicate = cloud_sync::sync(
                app_a.path(),
                source_a.path(),
                BTreeMap::new(),
                false,
                |_| {},
            )?;
            fs::write(source_a.path().join("score_rule.toml"), "version = 2\n")
                .map_err(|e| e.to_string())?;
            fs::write(source_b.path().join("score_rule.toml"), "version = 3\n")
                .map_err(|e| e.to_string())?;
            let changed = cloud_sync::sync(
                app_a.path(),
                source_a.path(),
                BTreeMap::new(),
                false,
                |_| {},
            )?;
            let conflict = cloud_sync::sync(
                app_b.path(),
                source_b.path(),
                BTreeMap::new(),
                false,
                |_| {},
            )?;
            let resolved = cloud_sync::resolve_slot(
                app_b.path(),
                source_b.path(),
                "strategies",
                cloud_sync::SlotResolution::MergeFiles {
                    choices: BTreeMap::from([("source/score_rule.toml".into(), "cloud".into())]),
                },
                BTreeMap::new(),
                None,
                |_| {},
            )?;
            println!(
                "first={} received={} duplicate_skipped={} changed={} conflicts={:?} resolved_uploaded={}",
                first.uploaded,
                received.downloaded,
                duplicate.skipped,
                changed.uploaded,
                conflict.conflicts,
                resolved.uploaded
            );
            Ok(())
        }
        _ => Err(
            "用法：cloud_sync_diagnostics estimate <source目录> <本机应用目录>；或 test <临时 WebDAV 配置文件>（仅 lhtest- 子目录）"
                .into(),
        ),
    }
}
