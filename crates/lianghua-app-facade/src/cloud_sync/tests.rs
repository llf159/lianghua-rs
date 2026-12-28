use super::*;
use duckdb::Connection;
use lianghua_data::data::{open_db_readonly, scoring_store};
use std::{
    collections::HashMap,
    io::{BufRead, BufReader, Read, Write},
    net::TcpListener,
    sync::{Arc, Mutex},
    thread,
};

struct MockDav {
    url: String,
    _files: Arc<Mutex<HashMap<String, (Vec<u8>, String)>>>,
    _dirs: Arc<Mutex<BTreeSet<String>>>,
}

impl MockDav {
    fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let files: Arc<Mutex<HashMap<String, (Vec<u8>, String)>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let dirs: Arc<Mutex<BTreeSet<String>>> = Arc::new(Mutex::new(BTreeSet::new()));
        let files_bg = Arc::clone(&files);
        let dirs_bg = Arc::clone(&dirs);
        thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                let files = Arc::clone(&files_bg);
                let dirs = Arc::clone(&dirs_bg);
                thread::spawn(move || {
                    let mut reader = BufReader::new(stream);
                    loop {
                        let mut line = String::new();
                        if reader.read_line(&mut line).unwrap_or(0) == 0 {
                            break;
                        }
                        let parts: Vec<&str> = line.split_whitespace().collect();
                        if parts.len() < 2 {
                            break;
                        }
                        let method = parts[0].to_string();
                        let path = parts[1].to_string();
                        let mut len = 0usize;
                        let mut if_match: Option<String> = None;
                        loop {
                            let mut h = String::new();
                            if reader.read_line(&mut h).unwrap_or(0) == 0 || h == "\r\n" {
                                break;
                            }
                            if let Some((k, v)) = h.split_once(':') {
                                let k = k.trim().to_ascii_lowercase();
                                let v = v.trim().to_string();
                                if k == "content-length" {
                                    len = v.parse().unwrap_or(0);
                                } else if k == "if-match" {
                                    if_match = Some(v);
                                }
                            }
                        }
                        let mut body = vec![0u8; len];
                        if len > 0 && reader.read_exact(&mut body).is_err() {
                            break;
                        }
                        let (status, etag, resp_body) = match method.as_str() {
                            "MKCOL" => {
                                let mut d = dirs.lock().unwrap();
                                if d.insert(path) {
                                    ("201 Created", None, Vec::new())
                                } else {
                                    ("405 Method Not Allowed", None, Vec::new())
                                }
                            }
                            "GET" => {
                                let f = files.lock().unwrap();
                                let d = dirs.lock().unwrap();
                                if let Some((data, tag)) = f.get(&path) {
                                    ("200 OK", Some(tag.clone()), data.clone())
                                } else if !d.contains("/dav/lianghua-v2/") {
                                    // 模拟坚果云在同步根目录尚未创建时返回 409 Conflict
                                    ("409 Conflict", None, Vec::new())
                                } else {
                                    ("404 Not Found", None, Vec::new())
                                }
                            }
                            "PUT" => {
                                let mut f = files.lock().unwrap();
                                if let Some(expected) = if_match {
                                    let current = f.get(&path).map(|(_, t)| t.as_str());
                                    if current != Some(expected.as_str()) {
                                        ("412 Precondition Failed", None, Vec::new())
                                    } else {
                                        let tag = format!("\"{}\"", digest(&body));
                                        f.insert(path, (body, tag.clone()));
                                        ("200 OK", Some(tag), Vec::new())
                                    }
                                } else {
                                    let tag = format!("\"{}\"", digest(&body));
                                    f.insert(path, (body, tag.clone()));
                                    ("201 Created", Some(tag), Vec::new())
                                }
                            }
                            "DELETE" => {
                                let mut f = files.lock().unwrap();
                                let mut d = dirs.lock().unwrap();
                                f.remove(&path);
                                d.remove(&path);
                                ("204 No Content", None, Vec::new())
                            }
                            _ => ("405 Method Not Allowed", None, Vec::new()),
                        };
                        let mut resp = format!(
                            "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n",
                            resp_body.len()
                        );
                        if let Some(tag) = etag {
                            resp.push_str(&format!("ETag: {tag}\r\n"));
                        }
                        resp.push_str("\r\n");
                        let stream = reader.get_mut();
                        let _ = stream.write_all(resp.as_bytes());
                        let _ = stream.write_all(&resp_body);
                        let _ = stream.flush();
                        break;
                    }
                });
            }
        });
        Self {
            url: format!("http://{addr}/dav/"),
            _files: files,
            _dirs: dirs,
        }
    }

    fn config(&self) -> WebDavConfig {
        WebDavConfig {
            endpoint: self.url.clone(),
            folder: "lianghua-v2".into(),
            username: "tester".into(),
            password: "secret".into(),
            has_password: true,
        }
    }
}

static CLOUD_SYNC_TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

#[test]
fn syncs_three_strategies_including_market_panel_and_resolves_per_file_conflict() {
    let _guard = CLOUD_SYNC_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let dav = MockDav::start();
    let app_a = tempfile::tempdir().unwrap();
    let src_a = tempfile::tempdir().unwrap();
    let app_b = tempfile::tempdir().unwrap();
    let src_b = tempfile::tempdir().unwrap();
    save_config(app_a.path(), dav.config()).unwrap();
    save_config(app_b.path(), dav.config()).unwrap();

    fs::write(src_a.path().join("ind.toml"), "version = 1\n").unwrap();
    fs::write(src_a.path().join("market_panel.toml"), "title = \"A1\"\n").unwrap();
    fs::write(src_a.path().join("score_rule.toml"), "version = 1\n").unwrap();

    let first = sync(app_a.path(), src_a.path(), BTreeMap::new(), false, |_| {}).unwrap();
    assert_eq!(first.uploaded, 1);
    assert_eq!(first.uploaded_slots, vec!["strategies".to_string()]);
    assert!(first.conflicts.is_empty());

    let pulled = sync(app_b.path(), src_b.path(), BTreeMap::new(), false, |_| {}).unwrap();
    assert_eq!(pulled.downloaded, 1);
    assert_eq!(
        fs::read_to_string(src_b.path().join("market_panel.toml")).unwrap(),
        "title = \"A1\"\n"
    );

    // 两台电脑分别修改不同策略文件：A 改 ind.toml，B 改 market_panel.toml
    fs::write(src_a.path().join("ind.toml"), "version = 2\n").unwrap();
    fs::write(src_b.path().join("market_panel.toml"), "title = \"B2\"\n").unwrap();

    let up_a = sync(app_a.path(), src_a.path(), BTreeMap::new(), false, |_| {}).unwrap();
    assert_eq!(up_a.uploaded, 1);

    let conflict_b = sync(app_b.path(), src_b.path(), BTreeMap::new(), false, |_| {}).unwrap();
    assert_eq!(conflict_b.conflicts, vec!["strategies".to_string()]);

    let preview = preview_slot(app_b.path(), src_b.path(), "strategies", &BTreeMap::new()).unwrap();
    assert!(preview.base_available);
    let ind = preview
        .files
        .iter()
        .find(|f| f.path == "source/ind.toml")
        .unwrap();
    let panel = preview
        .files
        .iter()
        .find(|f| f.path == "source/market_panel.toml")
        .unwrap();
    assert_eq!(ind.status, "cloud_modified");
    assert_eq!(panel.status, "local_modified");

    // 逐文件合并：ind.toml 选云端，market_panel.toml 留本地
    let merged = resolve_slot(
        app_b.path(),
        src_b.path(),
        "strategies",
        SlotResolution::MergeFiles {
            choices: BTreeMap::from([
                ("source/ind.toml".into(), "cloud".into()),
                ("source/market_panel.toml".into(), "local".into()),
            ]),
        },
        BTreeMap::new(),
        None,
        |_| {},
    )
    .unwrap();
    assert_eq!(merged.uploaded, 1);
    assert_eq!(
        fs::read_to_string(src_b.path().join("ind.toml")).unwrap(),
        "version = 2\n"
    );
    assert_eq!(
        fs::read_to_string(src_b.path().join("market_panel.toml")).unwrap(),
        "title = \"B2\"\n"
    );

    // A 再同步自动拉取合并后的两份改动
    let final_a = sync(app_a.path(), src_a.path(), BTreeMap::new(), false, |_| {}).unwrap();
    assert_eq!(final_a.downloaded, 1);
    assert_eq!(
        fs::read_to_string(src_a.path().join("market_panel.toml")).unwrap(),
        "title = \"B2\"\n"
    );
}

#[test]
fn strategy_merge_preserves_unchosen_active_as_backup_and_unions_backups() {
    let _guard = CLOUD_SYNC_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let dav = MockDav::start();
    let app_a = tempfile::tempdir().unwrap();
    let src_a = tempfile::tempdir().unwrap();
    let app_b = tempfile::tempdir().unwrap();
    let src_b = tempfile::tempdir().unwrap();
    save_config(app_a.path(), dav.config()).unwrap();
    save_config(app_b.path(), dav.config()).unwrap();

    fs::write(src_a.path().join("score_rule.toml"), "version = 1\n").unwrap();
    fs::write(src_a.path().join("chip_change_rule.toml"), "version = 1\n").unwrap();
    sync(app_a.path(), src_a.path(), BTreeMap::new(), false, |_| {}).unwrap();
    sync(app_b.path(), src_b.path(), BTreeMap::new(), false, |_| {}).unwrap();

    fs::write(src_a.path().join("score_rule.toml"), "version = 2\n").unwrap();
    fs::write(src_b.path().join("score_rule.toml"), "version = 3\n").unwrap();
    sync(app_a.path(), src_a.path(), BTreeMap::new(), false, |_| {}).unwrap();
    let conflict = sync(app_b.path(), src_b.path(), BTreeMap::new(), false, |_| {}).unwrap();
    assert_eq!(conflict.conflicts, vec!["strategies".to_string()]);

    resolve_slot(
        app_b.path(),
        src_b.path(),
        "strategies",
        SlotResolution::MergeFiles {
            choices: BTreeMap::from([("source/score_rule.toml".into(), "cloud".into())]),
        },
        BTreeMap::new(),
        None,
        |_| {},
    )
    .unwrap();

    assert_eq!(
        fs::read_to_string(src_b.path().join("score_rule.toml")).unwrap(),
        "version = 2\n"
    );
    // B 原先的 version = 3 应被自动保存为备份
    let backups: Vec<_> = fs::read_dir(src_b.path().join("strategy_backups"))
        .unwrap()
        .flatten()
        .collect();
    assert_eq!(backups.len(), 1);
    assert_eq!(
        fs::read_to_string(backups[0].path().join("score_rule.toml")).unwrap(),
        "version = 3\n"
    );
}

#[test]
fn syncs_strategy_triggers_db_and_protects_different_strategy_history() {
    let _guard = CLOUD_SYNC_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let dav = MockDav::start();
    let app_a = tempfile::tempdir().unwrap();
    let src_a = tempfile::tempdir().unwrap();
    let app_b = tempfile::tempdir().unwrap();
    let src_b = tempfile::tempdir().unwrap();
    save_config(app_a.path(), dav.config()).unwrap();
    save_config(app_b.path(), dav.config()).unwrap();

    scoring_store::init_result_db(&src_a.path().join("scoring_result.db")).unwrap();
    {
        let conn = Connection::open(src_a.path().join("scoring_result.db")).unwrap();
        for d in ["20261001", "20261002", "20261003"] {
            conn.execute(
                "INSERT INTO strategy_triggers VALUES ('000001.SZ', ?, 'r1', 'Rule 1', 1, '{}')",
                [d],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO rank_compute_strategy VALUES (?, 'strategy-A')",
                [d],
            )
            .unwrap();
        }
    }

    let up = sync(app_a.path(), src_a.path(), BTreeMap::new(), false, |_| {}).unwrap();
    assert_eq!(up.uploaded_slots, vec!["triggers".to_string()]);

    // B 已有不同策略的本地历史
    scoring_store::init_result_db(&src_b.path().join("scoring_result.db")).unwrap();
    {
        let conn = Connection::open(src_b.path().join("scoring_result.db")).unwrap();
        conn.execute(
            "INSERT INTO strategy_triggers VALUES ('000002.SZ', '20260901', 'r2', 'Rule 2', 1, '{}')",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO rank_compute_strategy VALUES ('20260901', 'strategy-B')",
            [],
        )
        .unwrap();
    }

    // 仅下载遇到不同策略应要求确认，不静默清空
    let dl = sync(app_b.path(), src_b.path(), BTreeMap::new(), true, |_| {}).unwrap();
    assert_eq!(dl.conflicts, vec!["triggers".to_string()]);

    let preview = preview_slot(app_b.path(), src_b.path(), "triggers", &BTreeMap::new()).unwrap();
    assert!(preview.replace_all);
    assert_eq!(preview.local_dates, vec!["20260901"]);
    assert_eq!(
        preview.cloud_dates,
        vec!["20261003", "20261002", "20261001"]
    );

    // 明确确认整库替换
    resolve_slot(
        app_b.path(),
        src_b.path(),
        "triggers",
        SlotResolution::DownloadCloud {
            confirm_replace_all: true,
        },
        BTreeMap::new(),
        None,
        |_| {},
    )
    .unwrap();

    let conn = open_db_readonly(src_b.path().join("scoring_result.db")).unwrap();
    let count: i64 = conn
        .query_row("SELECT COUNT(*) FROM strategy_triggers", [], |r| r.get(0))
        .unwrap();
    assert_eq!(count, 3);
}

#[test]
fn merges_watchlists_by_union() {
    let _guard = CLOUD_SYNC_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let dav = MockDav::start();
    let app_a = tempfile::tempdir().unwrap();
    let src_a = tempfile::tempdir().unwrap();
    let app_b = tempfile::tempdir().unwrap();
    let src_b = tempfile::tempdir().unwrap();
    save_config(app_a.path(), dav.config()).unwrap();
    save_config(app_b.path(), dav.config()).unwrap();

    let row_a = serde_json::json!([
        {"tsCode": "000001.SZ", "name": "平安银行", "watchDate": "2026-10-01", "tag": "A", "concept": "", "markedDate": null}
    ]);
    let row_b = serde_json::json!([
        {"tsCode": "000002.SZ", "name": "万科A", "watchDate": "2026-10-02", "tag": "B", "concept": "", "markedDate": null}
    ]);
    fs::write(app_a.path().join("watch_observe.json"), row_a.to_string()).unwrap();
    fs::write(app_b.path().join("watch_observe.json"), row_b.to_string()).unwrap();

    sync_scoped(
        app_a.path(),
        src_a.path(),
        BTreeMap::new(),
        false,
        SyncScope::Watchlists,
        None,
        |_| {},
    )
    .unwrap();

    let merged = resolve_slot(
        app_b.path(),
        src_b.path(),
        "watchlists",
        SlotResolution::MergeWatchlists,
        BTreeMap::new(),
        None,
        |_| {},
    )
    .unwrap();
    let rows = merged.watch_rows.unwrap();
    assert_eq!(rows.len(), 2);
}

#[test]
fn settings_sync_groups_into_four_json_files_and_ignores_ephemeral_board_filters() {
    let _guard = CLOUD_SYNC_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let dav = MockDav::start();
    let app_a = tempfile::tempdir().unwrap();
    let src_a = tempfile::tempdir().unwrap();
    let app_b = tempfile::tempdir().unwrap();
    let src_b = tempfile::tempdir().unwrap();
    save_config(app_a.path(), dav.config()).unwrap();
    save_config(app_b.path(), dav.config()).unwrap();

    fs::write(src_a.path().join("chart_indicators.toml"), "version = 1\n").unwrap();
    let mut settings_a = BTreeMap::from([
        ("lh_exclude_st_board".into(), "true".into()),
        ("lh_chart_default_visible_bars_v1".into(), "120".into()),
        ("am_refresh_seconds".into(), "5".into()),
        ("lh_expression_stock_pick_templates_v1".into(), "[]".into()),
        // 临时板块筛选不应参与同步
        ("lh_default_board_filter_v1".into(), "主板".into()),
        ("am_volume_board_filter".into(), "创业板".into()),
    ]);

    let up = sync_scoped(
        app_a.path(),
        src_a.path(),
        settings_a.clone(),
        false,
        SyncScope::Settings,
        None,
        |_| {},
    )
    .unwrap();
    assert_eq!(up.uploaded_slots, vec!["settings".to_string()]);

    // 仅调整板块筛选时，settings 不应产生变动
    settings_a.insert("lh_default_board_filter_v1".into(), "科创板".into());
    settings_a.insert("am_volume_board_filter".into(), "全部".into());
    let noop = sync_scoped(
        app_a.path(),
        src_a.path(),
        settings_a.clone(),
        false,
        SyncScope::Settings,
        None,
        |_| {},
    )
    .unwrap();
    assert_eq!(noop.uploaded, 0);
    assert_eq!(noop.skipped, 1);

    let preview = preview_slot(app_b.path(), src_b.path(), "settings", &BTreeMap::new()).unwrap();
    let paths: Vec<&str> = preview.files.iter().map(|f| f.path.as_str()).collect();
    assert_eq!(
        paths,
        vec![
            "settings/chart.json",
            "settings/general.json",
            "settings/monitor.json",
            "settings/templates.json",
            "source/chart_indicators.toml",
        ]
    );

    let down = sync_scoped(
        app_b.path(),
        src_b.path(),
        BTreeMap::new(),
        false,
        SyncScope::Settings,
        None,
        |_| {},
    )
    .unwrap();
    assert_eq!(down.downloaded_slots, vec!["settings".to_string()]);
    assert_eq!(
        down.settings.get("lh_exclude_st_board").map(String::as_str),
        Some("true")
    );
    assert_eq!(
        down.settings.get("am_refresh_seconds").map(String::as_str),
        Some("5")
    );
    assert!(!down.settings.contains_key("lh_default_board_filter_v1"));
    assert_eq!(
        fs::read_to_string(src_b.path().join("chart_indicators.toml")).unwrap(),
        "version = 1\n"
    );
}

#[test]
fn scopes_sync_strategies_settings_and_results_independently() {
    let _guard = CLOUD_SYNC_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let dav = MockDav::start();
    let app_a = tempfile::tempdir().unwrap();
    let src_a = tempfile::tempdir().unwrap();
    let app_b = tempfile::tempdir().unwrap();
    let src_b = tempfile::tempdir().unwrap();
    save_config(app_a.path(), dav.config()).unwrap();
    save_config(app_b.path(), dav.config()).unwrap();

    fs::write(src_a.path().join("score_rule.toml"), "version = 1\n").unwrap();
    fs::write(src_a.path().join("ind.toml"), "version = 1\n").unwrap();
    fs::write(src_a.path().join("chart_indicators.toml"), "version = 1\n").unwrap();

    let strat_up = sync_scoped(
        app_a.path(),
        src_a.path(),
        BTreeMap::new(),
        false,
        SyncScope::Strategies,
        None,
        |_| {},
    )
    .unwrap();
    assert_eq!(strat_up.uploaded_slots, vec!["strategies".to_string()]);

    let settings_up = sync_scoped(
        app_a.path(),
        src_a.path(),
        BTreeMap::new(),
        false,
        SyncScope::Settings,
        None,
        |_| {},
    )
    .unwrap();
    assert_eq!(settings_up.uploaded_slots, vec!["settings".to_string()]);

    let settings_down = sync_scoped(
        app_b.path(),
        src_b.path(),
        BTreeMap::new(),
        false,
        SyncScope::Settings,
        None,
        |_| {},
    )
    .unwrap();
    assert_eq!(settings_down.downloaded_slots, vec!["settings".to_string()]);
    assert!(src_b.path().join("chart_indicators.toml").exists());
    assert!(!src_b.path().join("score_rule.toml").exists());

    let strat_down = sync_scoped(
        app_b.path(),
        src_b.path(),
        BTreeMap::new(),
        false,
        SyncScope::Strategies,
        None,
        |_| {},
    )
    .unwrap();
    assert_eq!(strat_down.downloaded_slots, vec!["strategies".to_string()]);
    assert_eq!(
        fs::read_to_string(src_b.path().join("score_rule.toml")).unwrap(),
        "version = 1\n"
    );
    assert_eq!(
        fs::read_to_string(src_b.path().join("ind.toml")).unwrap(),
        "version = 1\n"
    );
}
