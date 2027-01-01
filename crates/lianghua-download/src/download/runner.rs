use std::{
    collections::{HashMap, HashSet, VecDeque},
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    thread,
    time::Duration,
};

use chrono::{Datelike, Local, NaiveDate, Timelike, Weekday};
use duckdb::Connection;
use rayon::{ThreadPool, ThreadPoolBuilder};

pub use lianghua_model::{DownloadProgress, DownloadProgressCallback};

use crate::{
    crawler::concept::{ThsConceptFetchItem, ThsConceptRow, fetch_one_ths_concept_row},
    data::{
        DataReader,
        concept_performance_data::{
            rebuild_concept_performance_range, sync_concept_performance_incremental,
        },
        download_data::{
            append_stage_pro_bar_rows, checkpoint_stock_data, ensure_indicator_columns,
            flush_stock_data_stage_table, init_stock_data_db, load_latest_close_map_before,
            load_latest_trade_date, reset_stock_data_stage_table, write_stock_list_csv,
            write_ths_concepts_csv,
        },
        download_state::{load_pending_stock_repairs, mark_chip_repairs_required},
        load_stock_list, load_ths_concepts_list, load_trade_date_list, source_db_path,
        stock_list_path, trade_calendar_path,
    },
    download::{
        AdjType, BarFreq, DownloadSummary, DownloadTask, PreparedDownloadBatch,
        PreparedStockDownload, ProBarRow, TushareClient,
        ind_calc::{
            IndsCache, cache_ind_build, calc_increment_inds_from_history,
            incremental_ind_history_need, load_many_tail_rows_with_warmup_need,
            stream_tail_rows_with_warmup_need, warmup_ind_estimate,
        },
        repair_turnover_rates,
    },
};

pub const STALE_STOCK_LIST_CONFIRM_REQUIRED_PREFIX: &str = "STALE_STOCK_LIST_CONFIRM_REQUIRED:";
pub const INDEX_TS_CODES: [&str; 7] = [
    "000001.SH",
    "399001.SZ",
    "399300.SZ",
    "399905.SZ",
    "399006.SZ",
    "000016.SH",
    "000852.SH",
];

#[derive(Debug, Clone)]
pub struct DownloadRuntimeConfig {
    pub source_dir: String,
    pub adj_type: AdjType,
    pub token: String,
    pub start_date: String,
    pub end_date: String,
    pub threads: usize,
    pub retry_times: usize,
    pub limit_calls_per_min: usize,
    pub include_turnover: bool,
    pub allow_stale_stock_list: bool,
}

#[derive(Debug, Clone, Copy)]
pub struct ThsConceptDownloadConfig {
    pub retry_enabled: bool,
    pub retry_times: usize,
    pub retry_interval_secs: u64,
    pub concurrent_enabled: bool,
    pub worker_threads: usize,
}

impl Default for ThsConceptDownloadConfig {
    fn default() -> Self {
        Self {
            retry_enabled: true,
            retry_times: 5usize.saturating_sub(1),
            retry_interval_secs: 30,
            concurrent_enabled: false,
            worker_threads: 4,
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct ThsConceptDownloadSummary {
    pub total_items: usize,
    pub saved_rows: usize,
}

fn trade_calendar_needs_refresh(
    source_dir: &str,
    trade_calendar_start: &str,
    trade_calendar_end: &str,
) -> Result<bool, String> {
    let path = trade_calendar_path(source_dir);
    if !path.exists() {
        return Ok(true);
    }

    let trade_dates = load_trade_date_list(source_dir)?;
    let refresh_cutoff = trade_calendar_refresh_cutoff(trade_calendar_end);
    Ok(match (trade_dates.first(), trade_dates.last()) {
        (Some(first_trade_date), Some(last_trade_date)) => {
            first_trade_date.get(..4) > trade_calendar_start.get(..4)
                || last_trade_date.as_str() < refresh_cutoff.as_str()
        }
        _ => true,
    })
}

fn trade_calendar_refresh_cutoff(trade_calendar_end: &str) -> String {
    let Ok(mut date) = NaiveDate::parse_from_str(trade_calendar_end, "%Y%m%d") else {
        return trade_calendar_end.to_string();
    };

    while matches!(date.weekday(), Weekday::Sat | Weekday::Sun) {
        let Some(previous_date) = date.checked_sub_signed(chrono::Duration::days(1)) else {
            return trade_calendar_end.to_string();
        };
        date = previous_date;
    }

    date.format("%Y%m%d").to_string()
}

fn latest_stock_list_trade_date(source_dir: &str) -> Result<Option<String>, String> {
    let rows = load_stock_list(source_dir)?;
    Ok(rows
        .iter()
        .filter_map(|cols| cols.get(6))
        .map(|value| value.trim())
        .filter(|value| !value.is_empty())
        .max()
        .map(str::to_string))
}

fn stock_list_market_value_snapshot_is_usable(
    result: &crate::download::StockListFetchResult,
) -> bool {
    if result.basic_row_count == 0 {
        return false;
    }

    let min_usable_rows = (result.basic_row_count / 2).max(100);
    result.snapshot_row_count >= min_usable_rows && result.market_value_row_count >= min_usable_rows
}

fn resolve_clock_effective_trade_date(
    trade_dates: &[String],
    today: &str,
    current_hhmm: u32,
) -> Result<(String, bool), String> {
    if let Some(pos) = trade_dates.iter().position(|d| d == today) {
        if current_hhmm >= 1600 {
            return Ok((trade_dates[pos].clone(), true));
        }
        if pos > 0 {
            return Ok((trade_dates[pos - 1].clone(), false));
        }
        return Err("交易日历中没有前一个交易日".to_string());
    }

    match trade_dates.iter().rev().find(|d| d.as_str() < today) {
        Some(date) => Ok((date.clone(), false)),
        None => Err("交易日历中找不到小于今天的交易日".to_string()),
    }
}

fn resolve_effective_trade_date(
    client: &TushareClient,
    trade_dates: &[String],
    progress_cb: Option<&DownloadProgressCallback<'_>>,
) -> Result<String, String> {
    let now = Local::now();
    let today = now.format("%Y%m%d").to_string();
    let current_hhmm = now.hour() * 100 + now.minute();
    let (candidate, is_today_after_close) =
        resolve_clock_effective_trade_date(trade_dates, today.as_str(), current_hhmm)?;

    if !is_today_after_close {
        return Ok(candidate);
    }

    let today_bar_count = client.fetch_market_daily_bar_count(candidate.as_str())?;
    if today_bar_count > 0 {
        return Ok(candidate);
    }

    let pos = trade_dates
        .iter()
        .position(|d| d == &candidate)
        .ok_or_else(|| "交易日历中找不到当前候选交易日".to_string())?;
    if pos == 0 {
        return Err("今日行情尚未更新，且交易日历中没有前一个交易日".to_string());
    }

    let fallback = trade_dates[pos - 1].clone();
    emit_progress(
        progress_cb,
        "prepare_trade_calendar",
        1,
        1,
        Some(fallback.clone()),
        format!(
            "{} 已过 16:00 但 Tushare daily 尚无当日行情，自动回退到上一交易日 {}。",
            candidate, fallback
        ),
    );
    Ok(fallback)
}

fn emit_progress(
    progress_cb: Option<&DownloadProgressCallback<'_>>,
    phase: &str,
    finished: usize,
    total: usize,
    current_label: Option<String>,
    message: impl Into<String>,
) {
    if let Some(cb) = progress_cb {
        cb(DownloadProgress {
            phase: phase.to_string(),
            finished,
            total,
            current_label,
            message: message.into(),
        });
    }
}

fn build_ths_concept_http_client() -> Result<reqwest::blocking::Client, String> {
    let builder = reqwest::blocking::Client::builder().http1_only();

    #[cfg(target_os = "android")]
    let builder = {
        let root_store = rustls::RootCertStore {
            roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
        };
        let mut tls_config = rustls::ClientConfig::builder()
            .with_root_certificates(root_store)
            .with_no_client_auth();
        tls_config.alpn_protocols = vec![b"http/1.1".to_vec()];
        builder.use_preconfigured_tls(tls_config)
    };

    builder
        .build()
        .map_err(|e| format!("创建同花顺概念 HTTP 客户端失败: {e}"))
}

fn sync_gaini_bx_range(
    source_writer: Connection,
    source_dir: &str,
    start_date: &str,
    end_date: &str,
    progress_cb: Option<&DownloadProgressCallback<'_>>,
) -> Result<usize, String> {
    drop(source_writer);
    emit_progress(
        progress_cb,
        "rebuild_concept_performance",
        0,
        1,
        Some(format!("{start_date}-{end_date}")),
        format!("开始重建概念表现区间 {} ~ {}。", start_date, end_date),
    );
    let bx_row_count = rebuild_concept_performance_range(source_dir, start_date, end_date)
        .map_err(|error| format!("行情已提交，但概念/行业表现 {start_date} 至 {end_date} 重建失败；再次运行增量更新可自动补齐。{error}"))?;
    emit_progress(
        progress_cb,
        "rebuild_concept_performance",
        1,
        1,
        Some(format!("{start_date}-{end_date}")),
        format!(
            "概念表现区间 {} ~ {} 重建完成，共写入 {} 行。",
            start_date, end_date, bx_row_count
        ),
    );
    Ok(bx_row_count)
}

fn sync_gaini_bx_incremental(
    source_writer: Connection,
    source_dir: &str,
    progress_cb: Option<&DownloadProgressCallback<'_>>,
) -> Result<usize, String> {
    drop(source_writer);
    emit_progress(
        progress_cb,
        "rebuild_concept_performance",
        0,
        1,
        None,
        "正在增量同步概念/行业表现。".to_string(),
    );
    let bx_row_count = sync_concept_performance_incremental(source_dir).map_err(|error| {
        format!("行情已提交，但概念/行业表现增量同步失败；再次运行增量更新可自动补齐。{error}")
    })?;
    emit_progress(
        progress_cb,
        "rebuild_concept_performance",
        1,
        1,
        None,
        if bx_row_count > 0 {
            format!("概念/行业表现增量同步完成，共写入 {} 行。", bx_row_count)
        } else {
            "概念/行业表现已是最新，无需同步。".to_string()
        },
    );
    Ok(bx_row_count)
}

fn maintain_panel_indicators(
    conn: &Connection,
    source_dir: &str,
    progress_cb: Option<&DownloadProgressCallback<'_>>,
) -> Result<(), String> {
    emit_progress(
        progress_cb,
        "panel_indicators",
        0,
        1,
        None,
        "正在更新原始库跨股票指标。".to_string(),
    );
    let report = |finished: usize, total: usize, name: &str| {
        emit_progress(
            progress_cb,
            "panel_indicators",
            finished,
            total,
            Some(name.to_string()),
            format!("跨股票指标 {finished}/{total}：{name}"),
        )
    };
    let days = crate::data::panel::refresh_new_dates_with_progress(conn, source_dir, Some(&report))
        .map_err(|e| {
            format!(
                "行情已提交，跨股票指标补算失败；待补算区间保留，可在数据管理中执行指标列补算：{e}"
            )
        })?;
    emit_progress(
        progress_cb,
        "panel_indicators",
        1,
        1,
        None,
        format!("跨股票指标已更新，共{days}个交易日。"),
    );
    Ok(())
}

fn build_missing_ths_concept_items(
    source_dir: &str,
) -> Result<
    (
        Vec<ThsConceptFetchItem>,
        Vec<ThsConceptFetchItem>,
        HashMap<String, ThsConceptRow>,
    ),
    String,
> {
    let stock_list = load_stock_list(source_dir)?;
    let existing_map = (|source_dir: &str| -> Result<HashMap<String, ThsConceptRow>, String> {
        let mut out = HashMap::new();
        let rows = match load_ths_concepts_list(source_dir) {
            Ok(rows) => rows,
            Err(error) if error.contains("打开stock_concepts.csv失败") => return Ok(out),
            Err(error) => return Err(error),
        };

        for cols in rows {
            let Some(ts_code) = cols.first().map(|value| value.trim()) else {
                continue;
            };
            let Some(name) = cols.get(1).map(|value| value.trim()) else {
                continue;
            };
            let Some(concept) = cols.get(2).map(|value| value.trim()) else {
                continue;
            };
            if ts_code.is_empty() || concept.is_empty() {
                continue;
            }

            out.insert(
                ts_code.to_string(),
                ThsConceptRow {
                    ts_code: ts_code.to_string(),
                    name: name.to_string(),
                    concept: concept.to_string(),
                },
            );
        }

        Ok(out)
    })(source_dir)?;
    let mut all_items = Vec::new();
    let mut missing_items = Vec::new();

    for cols in stock_list {
        if crate::data::stock_list_row_is_delisted(&cols) {
            continue;
        }
        let Some(ts_code) = cols.first().map(|value| value.trim()) else {
            continue;
        };
        let Some(name) = cols.get(2).map(|value| value.trim()) else {
            continue;
        };
        if ts_code.is_empty() || name.is_empty() {
            continue;
        }

        let item = ThsConceptFetchItem {
            ts_code: ts_code.to_string(),
            name: name.to_string(),
        };
        if !existing_map.contains_key(ts_code) {
            missing_items.push(item.clone());
        }
        all_items.push(item);
    }

    Ok((all_items, missing_items, existing_map))
}

fn build_ordered_ths_concept_rows(
    all_items: &[ThsConceptFetchItem],
    concept_map: &HashMap<String, ThsConceptRow>,
) -> Vec<ThsConceptRow> {
    let mut rows = Vec::with_capacity(all_items.len());

    for item in all_items {
        let Some(existing) = concept_map.get(&item.ts_code) else {
            continue;
        };
        rows.push(ThsConceptRow {
            ts_code: item.ts_code.clone(),
            name: item.name.clone(),
            concept: existing.concept.clone(),
        });
    }

    rows
}

enum ThsConceptConcurrentMessage {
    Success {
        item: ThsConceptFetchItem,
        row: ThsConceptRow,
    },
    Failure {
        item: Option<ThsConceptFetchItem>,
        error: String,
    },
}

pub fn download_ths_concepts(
    source_dir: &str,
    download_config: ThsConceptDownloadConfig,
    progress_cb: Option<&DownloadProgressCallback<'_>>,
) -> Result<ThsConceptDownloadSummary, String> {
    let retry_total = if download_config.retry_enabled {
        download_config.retry_times.saturating_add(1).max(1)
    } else {
        1
    };

    for attempt_idx in 0..retry_total {
        lianghua_model::task::checkpoint()?;
        let attempt_result = if download_config.concurrent_enabled {
            (|source_dir: &str,
              worker_threads: usize,
              progress_cb: Option<&DownloadProgressCallback<'_>>|
             -> Result<ThsConceptDownloadSummary, String> {
                let (all_items, missing_items, mut concept_map) =
                    build_missing_ths_concept_items(source_dir)?;
                let existing_count = all_items.len().saturating_sub(missing_items.len());

                emit_progress(
                    progress_cb,
                    "prepare_ths_concepts",
                    existing_count,
                    all_items.len(),
                    None,
                    format!(
                        "同花顺概念已存在 {} 只，待补抓 {} 只，并行线程 {}。",
                        existing_count,
                        missing_items.len(),
                        worker_threads.max(1)
                    ),
                );

                if all_items.is_empty() {
                    emit_progress(
                        progress_cb,
                        "done_ths_concepts",
                        0,
                        0,
                        None,
                        "股票列表为空，跳过同花顺概念同步。",
                    );
                    return Ok(ThsConceptDownloadSummary::default());
                }

                if missing_items.is_empty() {
                    emit_progress(
                        progress_cb,
                        "done_ths_concepts",
                        all_items.len(),
                        all_items.len(),
                        None,
                        "同花顺概念已完整，跳过同步。",
                    );
                    return Ok(ThsConceptDownloadSummary {
                        total_items: all_items.len(),
                        saved_rows: all_items.len(),
                    });
                }

                let worker_count = worker_threads.max(1).min(missing_items.len().max(1));
                let total = all_items.len();
                let mut completed = existing_count;
                let queue = Arc::new(Mutex::new(VecDeque::from(missing_items.clone())));
                let stop_flag = Arc::new(AtomicBool::new(false));
                let (tx, rx) = mpsc::channel::<ThsConceptConcurrentMessage>();
                let mut handles = Vec::with_capacity(worker_count);

                for worker_idx in 0..worker_count {
                    let queue = Arc::clone(&queue);
                    let stop_flag = Arc::clone(&stop_flag);
                    let tx = tx.clone();
                    let handle = thread::Builder::new()
                        .name(format!("ths-concept-worker-{worker_idx}"))
                        .spawn(move || {
                            let http = match build_ths_concept_http_client() {
                                Ok(client) => client,
                                Err(error) => {
                                    let _ = tx.send(ThsConceptConcurrentMessage::Failure {
                                        item: None,
                                        error,
                                    });
                                    stop_flag.store(true, Ordering::Release);
                                    return;
                                }
                            };

                            loop {
                                if stop_flag.load(Ordering::Acquire)
                                    || lianghua_model::task::checkpoint().is_err()
                                {
                                    break;
                                }

                                let item = match queue.lock() {
                                    Ok(mut pending) => pending.pop_front(),
                                    Err(_) => {
                                        let _ = tx.send(ThsConceptConcurrentMessage::Failure {
                                            item: None,
                                            error: "概念下载任务队列锁已损坏".to_string(),
                                        });
                                        stop_flag.store(true, Ordering::Release);
                                        break;
                                    }
                                };

                                let Some(item) = item else {
                                    break;
                                };

                                if stop_flag.load(Ordering::Acquire) {
                                    break;
                                }

                                match fetch_one_ths_concept_row(&http, &item.ts_code, &item.name) {
                                    Ok(row) => {
                                        if tx
                                            .send(ThsConceptConcurrentMessage::Success {
                                                item,
                                                row,
                                            })
                                            .is_err()
                                        {
                                            break;
                                        }
                                    }
                                    Err(error) => {
                                        stop_flag.store(true, Ordering::Release);
                                        let _ = tx.send(ThsConceptConcurrentMessage::Failure {
                                            item: Some(item),
                                            error,
                                        });
                                        break;
                                    }
                                }
                            }
                        })
                        .map_err(|error| format!("创建概念下载线程失败: {error}"))?;
                    handles.push(handle);
                }
                drop(tx);

                let mut fatal_error = None;

                while completed < total {
                    let message = match rx.recv() {
                        Ok(message) => message,
                        Err(_) => break,
                    };

                    match message {
                        ThsConceptConcurrentMessage::Success { item, row } => {
                            concept_map.insert(row.ts_code.clone(), row);
                            let ordered_rows =
                                build_ordered_ths_concept_rows(&all_items, &concept_map);
                            emit_progress(
                                progress_cb,
                                "write_ths_concepts",
                                completed,
                                total,
                                Some(item.ts_code.clone()),
                                format!(
                                    "并行抓取完成，正在写入 stock_concepts.csv，当前共 {} 只。",
                                    ordered_rows.len()
                                ),
                            );
                            if let Err(error) = write_ths_concepts_csv(source_dir, &ordered_rows) {
                                stop_flag.store(true, Ordering::Release);
                                fatal_error = Some(error);
                                break;
                            }

                            completed += 1;
                            emit_progress(
                                progress_cb,
                                "fetch_ths_concept",
                                completed,
                                total,
                                Some(item.ts_code.clone()),
                                format!(
                                    "并行已完成 {}/{}: {} {}",
                                    completed, total, item.ts_code, item.name
                                ),
                            );
                        }
                        ThsConceptConcurrentMessage::Failure { item, error } => {
                            stop_flag.store(true, Ordering::Release);
                            let current_label = item.as_ref().map(|value| value.ts_code.clone());
                            let message = match item {
                                Some(item) => {
                                    format!(
                                        "{} {} 抓取失败并停止: {}",
                                        item.ts_code, item.name, error
                                    )
                                }
                                None => format!("概念并行任务初始化失败并停止: {error}"),
                            };
                            emit_progress(
                                progress_cb,
                                "failed_ths_concept",
                                completed,
                                total,
                                current_label,
                                message,
                            );
                            fatal_error = Some(error);
                            break;
                        }
                    }
                }

                stop_flag.store(true, Ordering::Release);
                for handle in handles {
                    handle
                        .join()
                        .map_err(|_| "概念下载线程异常退出".to_string())?;
                }

                if let Some(error) = fatal_error {
                    return Err(error);
                }

                if completed < total {
                    return Err(format!(
                        "概念并行下载提前结束: 已完成 {} / {}",
                        completed, total
                    ));
                }

                emit_progress(
                    progress_cb,
                    "done_ths_concepts",
                    completed,
                    total,
                    None,
                    format!("同花顺概念同步完成，共 {} 只。", completed),
                );

                Ok(ThsConceptDownloadSummary {
                    total_items: total,
                    saved_rows: completed,
                })
            })(source_dir, download_config.worker_threads, progress_cb)
        } else {
            (|source_dir: &str,
              progress_cb: Option<&DownloadProgressCallback<'_>>|
             -> Result<ThsConceptDownloadSummary, String> {
                let (all_items, missing_items, mut concept_map) =
                    build_missing_ths_concept_items(source_dir)?;

                emit_progress(
                    progress_cb,
                    "prepare_ths_concepts",
                    all_items.len().saturating_sub(missing_items.len()),
                    all_items.len(),
                    None,
                    format!(
                        "同花顺概念已存在 {} 只，待补抓 {} 只。",
                        all_items.len().saturating_sub(missing_items.len()),
                        missing_items.len()
                    ),
                );

                if all_items.is_empty() {
                    emit_progress(
                        progress_cb,
                        "done_ths_concepts",
                        0,
                        0,
                        None,
                        "股票列表为空，跳过同花顺概念同步。",
                    );
                    return Ok(ThsConceptDownloadSummary::default());
                }

                if missing_items.is_empty() {
                    emit_progress(
                        progress_cb,
                        "done_ths_concepts",
                        all_items.len(),
                        all_items.len(),
                        None,
                        "同花顺概念已完整，跳过同步。",
                    );
                    return Ok(ThsConceptDownloadSummary {
                        total_items: all_items.len(),
                        saved_rows: all_items.len(),
                    });
                }

                let http = build_ths_concept_http_client()?;

                let mut completed = all_items.len().saturating_sub(missing_items.len());
                let total = all_items.len();

                for item in &missing_items {
                    lianghua_model::task::checkpoint()?;
                    emit_progress(
                        progress_cb,
                        "fetch_ths_concept",
                        completed,
                        total,
                        Some(item.ts_code.clone()),
                        format!(
                            "正在抓取 {}/{}: {} {}",
                            completed + 1,
                            total,
                            item.ts_code,
                            item.name
                        ),
                    );

                    let row = fetch_one_ths_concept_row(&http, &item.ts_code, &item.name).map_err(
                        |error| {
                            emit_progress(
                                progress_cb,
                                "failed_ths_concept",
                                completed,
                                total,
                                Some(item.ts_code.clone()),
                                format!("{} {} 抓取失败并停止: {}", item.ts_code, item.name, error),
                            );
                            format!(
                                "抓取中断: ts_code={}, name={}, err={}",
                                item.ts_code, item.name, error
                            )
                        },
                    )?;

                    concept_map.insert(row.ts_code.clone(), row);
                    let ordered_rows = build_ordered_ths_concept_rows(&all_items, &concept_map);
                    emit_progress(
                        progress_cb,
                        "write_ths_concepts",
                        completed,
                        total,
                        Some(item.ts_code.clone()),
                        format!(
                            "正在写入 stock_concepts.csv，当前共 {} 只。",
                            ordered_rows.len()
                        ),
                    );
                    write_ths_concepts_csv(source_dir, &ordered_rows)?;
                    completed += 1;
                    emit_progress(
                        progress_cb,
                        "fetch_ths_concept",
                        completed,
                        total,
                        Some(item.ts_code.clone()),
                        format!(
                            "已完成 {}/{}: {} {}",
                            completed, total, item.ts_code, item.name
                        ),
                    );
                }

                emit_progress(
                    progress_cb,
                    "done_ths_concepts",
                    completed,
                    total,
                    None,
                    format!("同花顺概念同步完成，共 {} 只。", completed),
                );

                Ok(ThsConceptDownloadSummary {
                    total_items: total,
                    saved_rows: completed,
                })
            })(source_dir, progress_cb)
        };

        match attempt_result {
            Ok(summary) => return Ok(summary),
            Err(error) => {
                let attempt = attempt_idx + 1;
                if attempt >= retry_total {
                    return Err(format!(
                        "同花顺概念同步失败，已达到最大重试次数 {}: {}",
                        retry_total, error
                    ));
                }

                emit_progress(
                    progress_cb,
                    "retry_ths_concepts",
                    0,
                    0,
                    None,
                    format!(
                        "同花顺概念{}同步第 {}/{} 次失败，{} 秒后整体重试: {}",
                        if download_config.concurrent_enabled {
                            format!("并发({}线程)", download_config.worker_threads.max(1))
                        } else {
                            "串行".to_string()
                        },
                        attempt,
                        retry_total,
                        download_config.retry_interval_secs,
                        error
                    ),
                );
                if download_config.retry_interval_secs > 0 {
                    lianghua_model::task::wait(Duration::from_secs(
                        download_config.retry_interval_secs,
                    ))?;
                }
            }
        }
    }

    Err("同花顺概念同步进入未知重试状态".to_string())
}

pub fn init_stock_basic_data(
    config: &DownloadRuntimeConfig,
    progress_cb: Option<&DownloadProgressCallback<'_>>,
) -> Result<String, String> {
    let source_dir = config.source_dir.as_str();
    let client = TushareClient::new(config.token.clone(), config.limit_calls_per_min)?;

    let now = Local::now();
    let trade_calendar_end = format!("{:04}1231", now.year());

    if trade_calendar_needs_refresh(
        source_dir,
        config.start_date.as_str(),
        trade_calendar_end.as_str(),
    )? {
        emit_progress(
            progress_cb,
            "prepare_trade_calendar",
            0,
            1,
            Some("trade_calendar.csv".to_string()),
            "正在刷新交易日历。",
        );
        client.download_trade_calendar_csv(
            source_dir,
            config.start_date.as_str(),
            trade_calendar_end.as_str(),
        )?;
        emit_progress(
            progress_cb,
            "prepare_trade_calendar",
            1,
            1,
            Some("trade_calendar.csv".to_string()),
            "交易日历刷新完成。",
        );
    } else {
        emit_progress(
            progress_cb,
            "prepare_trade_calendar",
            1,
            1,
            Some("trade_calendar.csv".to_string()),
            "交易日历已覆盖到当年年末，跳过刷新。",
        );
    }

    let trade_dates = crate::data::load_trade_date_list(source_dir)?;

    let effective_trade_date = resolve_effective_trade_date(&client, &trade_dates, progress_cb)?;

    if (|source_dir: &str, effective_trade_date: &str| -> Result<bool, String> {
        let path = stock_list_path(source_dir);
        if !path.exists() {
            return Ok(true);
        }

        let rows = load_stock_list(source_dir)?;
        let latest_trade_date = rows
            .iter()
            .filter_map(|cols| cols.get(6))
            .map(|value| value.trim())
            .filter(|value| !value.is_empty())
            .max();

        Ok(match latest_trade_date {
            Some(trade_date) => trade_date < effective_trade_date,
            None => true,
        })
    })(source_dir, effective_trade_date.as_str())?
    {
        emit_progress(
            progress_cb,
            "prepare_stock_list",
            0,
            1,
            Some(effective_trade_date.clone()),
            format!("正在刷新股票列表，交易日 {}。", effective_trade_date),
        );
        let stock_list_result =
            client.fetch_stock_list_rows_with_snapshot_stats(effective_trade_date.as_str())?;
        if stock_list_market_value_snapshot_is_usable(&stock_list_result) {
            let row_count = stock_list_result.rows.len();
            write_stock_list_csv(source_dir, &stock_list_result.rows)?;
            emit_progress(
                progress_cb,
                "prepare_stock_list",
                1,
                1,
                Some(effective_trade_date.clone()),
                format!(
                    "股票列表刷新完成，交易日 {}，写入 {} 行，可用市值 {} 行。",
                    effective_trade_date, row_count, stock_list_result.market_value_row_count
                ),
            );
        } else if stock_list_path(source_dir).exists() {
            if !config.allow_stale_stock_list {
                return Err((|source_dir: &str,
                             effective_trade_date: &str,
                             result: &crate::download::StockListFetchResult|
                 -> String {
                    let current_list_date = latest_stock_list_trade_date(source_dir)
                        .ok()
                        .flatten()
                        .unwrap_or_else(|| "未知".to_string());

                    format!(
                        "{}股票列表市值数据尚未更新。目标交易日 {} 的 daily_basic 快照返回 {} 行，其中可用市值 {} 行；当前本地 stock_list.csv 最新交易日为 {}。为避免覆盖掉现有市值数据，本次没有写入新的 stock_list.csv。是否沿用现有股票列表继续下载行情？",
                        STALE_STOCK_LIST_CONFIRM_REQUIRED_PREFIX,
                        effective_trade_date,
                        result.snapshot_row_count,
                        result.market_value_row_count,
                        current_list_date
                    )
                })(
                    source_dir,
                    effective_trade_date.as_str(),
                    &stock_list_result,
                ));
            }

            emit_progress(
                progress_cb,
                "prepare_stock_list",
                1,
                1,
                latest_stock_list_trade_date(source_dir)?,
                format!(
                    "交易日 {} 的股票列表市值数据尚未更新，已按用户确认保留现有 stock_list.csv 继续。",
                    effective_trade_date
                ),
            );
        } else {
            return Err(format!(
                "交易日 {} 的股票列表市值数据尚未更新，且本地没有可沿用的 stock_list.csv；请稍后重试。",
                effective_trade_date
            ));
        }
    } else {
        emit_progress(
            progress_cb,
            "prepare_stock_list",
            1,
            1,
            Some(effective_trade_date.clone()),
            format!(
                "股票列表已是交易日 {} 的最新版本，跳过刷新。",
                effective_trade_date
            ),
        );
    }

    Ok(effective_trade_date)
}

pub fn build_download_task<'a>(
    ts_codes: &'a [String],
    start_date: &'a str,
    end_date: &'a str,
    adj_type: AdjType,
    with_factors: bool,
) -> Vec<DownloadTask> {
    let mut tasks = Vec::with_capacity(ts_codes.len());

    for ts_code in ts_codes {
        tasks.push(DownloadTask {
            ts_code: ts_code.as_str().to_string(),
            start_date: start_date.to_string(),
            end_date: end_date.to_string(),
            list_date: None,
            fetch_start_date: None,
            freq: BarFreq::Daily,
            adj_type,
            with_factors,
        });
    }

    tasks
}

fn build_download_task_with_list_dates(
    ts_codes: &[String],
    start_date: &str,
    end_date: &str,
    adj_type: AdjType,
    with_factors: bool,
    list_dates: &HashMap<String, String>,
    delist_dates: &HashMap<String, String>,
) -> Vec<DownloadTask> {
    let mut tasks = Vec::with_capacity(ts_codes.len());

    for ts_code in ts_codes {
        if let Some(delist_date) = delist_dates.get(ts_code)
            && delist_date.as_str() < start_date
        {
            continue;
        }
        let adjusted_start = list_dates
            .get(ts_code)
            .filter(|list_date| list_date.as_str() > start_date)
            .map_or_else(|| start_date.to_string(), Clone::clone);
        if adjusted_start.as_str() > end_date {
            continue;
        }

        tasks.push(DownloadTask {
            ts_code: ts_code.clone(),
            start_date: adjusted_start,
            end_date: end_date.to_string(),
            list_date: list_dates.get(ts_code).cloned(),
            fetch_start_date: None,
            freq: BarFreq::Daily,
            adj_type,
            with_factors,
        });
    }

    tasks
}

fn build_download_task_from_stock_list_dates(
    source_dir: &str,
    ts_codes: &[String],
    start_date: &str,
    end_date: &str,
    adj_type: AdjType,
    with_factors: bool,
) -> Result<Vec<DownloadTask>, String> {
    let (list_dates, delist_dates) =
        (|source_dir: &str| -> Result<(HashMap<String, String>, HashMap<String, String>), String> {
            let rows = load_stock_list(source_dir)?;
            let mut list_out = HashMap::with_capacity(rows.len());
            let mut delist_out = HashMap::new();

            for row in rows {
                let Some(ts_code) = row.first().map(|value| value.trim()) else {
                    continue;
                };
                if ts_code.is_empty() {
                    continue;
                }
                if let Some(list_date) = row.get(5).and_then(|value| {
                    let trimmed = value.trim();
                    (trimmed.len() == 8 && trimmed.chars().all(|ch| ch.is_ascii_digit()))
                        .then_some(trimmed.to_string())
                }) {
                    list_out.insert(ts_code.to_string(), list_date);
                }
                if let Some(delist_date) = crate::data::stock_list_row_delist_date(&row) {
                    delist_out.insert(ts_code.to_string(), delist_date.to_string());
                }
            }

            Ok((list_out, delist_out))
        })(source_dir)?;
    Ok(build_download_task_with_list_dates(
        ts_codes,
        start_date,
        end_date,
        adj_type,
        with_factors,
        &list_dates,
        &delist_dates,
    ))
}

fn apply_pending_stock_repairs(
    conn: &Connection,
    tasks: &mut [DownloadTask],
) -> Result<(), String> {
    let pending_repairs = load_pending_stock_repairs(conn)?;
    for task in tasks {
        if let Some(pending) = pending_repairs
            .iter()
            .find(|item| item.ts_code == task.ts_code)
        {
            task.start_date = pending.start_date.clone();
            task.end_date = task.end_date.clone().max(pending.end_date.clone());
            if let Some(list_date) = task
                .list_date
                .as_ref()
                .filter(|date| **date > task.start_date && **date <= task.end_date)
            {
                let has_older_rows: bool = conn.query_row(
                    "SELECT EXISTS(SELECT 1 FROM stock_data WHERE ts_code=? AND adj_type=? AND trade_date >= ? AND trade_date < ?)",
                    duckdb::params![task.ts_code, match task.adj_type { AdjType::Qfq => "qfq", AdjType::Hfq => "hfq", AdjType::Raw => "raw", AdjType::Ind => "ind" }, task.start_date, list_date],
                    |row| row.get(0),
                ).map_err(|e| format!("检查待补救历史行情失败: {e}"))?;
                if !has_older_rows {
                    task.fetch_start_date = Some(list_date.clone());
                }
            }
        }
    }
    Ok(())
}

fn merge_summary(total: &mut DownloadSummary, batch: DownloadSummary) {
    total.success_count += batch.success_count;
    total.failed_count += batch.failed_count;
    total.saved_rows += batch.saved_rows;
    total.concept_performance_rows += batch.concept_performance_rows;
    total.recovered_stock_count += batch.recovered_stock_count;
    total
        .recovered_stock_codes
        .extend(batch.recovered_stock_codes);
    total.failed_items.extend(batch.failed_items);
}

fn write_prepared_stock_batch(
    conn: &Connection,
    prepared_items: &[PreparedStockDownload],
    mark_chip_repair: bool,
) -> Result<(), String> {
    if prepared_items.is_empty() {
        return Ok(());
    }

    with_transaction(conn, |tx| {
        let pending_repairs = load_pending_stock_repairs(tx)?;
        let mut chip_repairs = HashSet::<String>::new();
        let indicator_names = (|prepared_items: &[PreparedStockDownload]| -> Vec<String> {
            let mut names = HashSet::new();
            let mut ordered = Vec::new();

            for item in prepared_items {
                for name in item.indicators.keys() {
                    if names.insert(name.clone()) {
                        ordered.push(name.clone());
                    }
                }
            }

            ordered
        })(prepared_items);
        ensure_indicator_columns(tx, &indicator_names)?;
        reset_stock_data_stage_table(tx)?;

        for item in prepared_items {
            append_stage_pro_bar_rows(tx, item.adj_type, &item.rows, &item.indicators)?;
            if item.adj_type == AdjType::Qfq {
                let pending = pending_repairs
                    .iter()
                    .find(|pending| pending.ts_code == item.ts_code);
                let overwrites_history = if mark_chip_repair || pending.is_some() {
                    true
                } else {
                    tx.query_row(
                        "SELECT EXISTS(SELECT 1 FROM stock_data WHERE ts_code=? AND adj_type='qfq' AND trade_date BETWEEN ? AND ?)",
                        duckdb::params![item.ts_code, item.start_date, item.end_date],
                        |row| row.get(0),
                    )
                    .map_err(|e| format!("检查股票历史覆盖状态失败: {e}"))?
                };
                if overwrites_history {
                    chip_repairs.insert(item.ts_code.clone());
                }
            }

            tx.execute(
                "DELETE FROM stock_data WHERE ts_code=? AND adj_type=? AND trade_date BETWEEN ? AND ?",
                duckdb::params![
                    item.ts_code,
                    match item.adj_type {
                        AdjType::Qfq => "qfq",
                        AdjType::Hfq => "hfq",
                        AdjType::Raw => "raw",
                        AdjType::Ind => "ind",
                    },
                    item.start_date,
                    item.end_date
                ],
            )
            .map_err(|e| format!("替换股票旧行情失败:{e}"))?;
        }

        flush_stock_data_stage_table(tx)?;
        mark_chip_repairs_required(tx, &chip_repairs)?;
        for item in prepared_items {
            if item.adj_type == AdjType::Qfq && !item.rows.is_empty() {
                if let Some(pending) = pending_repairs
                    .iter()
                    .find(|pending| pending.ts_code == item.ts_code)
                {
                    if item.start_date <= pending.start_date && item.end_date >= pending.end_date {
                        tx.execute(
                            "DELETE FROM pending_stock_repair WHERE ts_code = ?",
                            [item.ts_code.as_str()],
                        )
                        .map_err(|e| format!("清除行情待补救记录失败: {e}"))?;
                    }
                }
            }
        }
        Ok(())
    })
}

fn build_download_pool(threads: usize) -> Result<ThreadPool, String> {
    ThreadPoolBuilder::new()
        .num_threads(threads.max(1))
        .build()
        .map_err(|e| format!("创建下载线程池失败: {e}"))
}

struct PendingTradeDateBatch {
    trade_date: String,
    rows: Vec<ProBarRow>,
    indicators: HashMap<String, Vec<Option<f64>>>,
}

fn with_transaction<T, F>(conn: &Connection, action: F) -> Result<T, String>
where
    F: FnOnce(&Connection) -> Result<T, String>,
{
    lianghua_model::task::checkpoint()?;
    conn.execute_batch("BEGIN TRANSACTION")
        .map_err(|e| format!("开启事务失败: {e}"))?;

    match action(conn).and_then(|value| lianghua_model::task::checkpoint().map(|_| value)) {
        Ok(value) => match conn.execute_batch("COMMIT") {
            Ok(()) => Ok(value),
            Err(commit_error) => match conn.execute_batch("ROLLBACK") {
                Ok(()) => Err(format!("提交事务失败，已回滚: {commit_error}")),
                Err(rollback_error) => Err(format!(
                    "提交事务失败且回滚失败: commit={commit_error}; rollback={rollback_error}"
                )),
            },
        },
        Err(action_error) => match conn.execute_batch("ROLLBACK") {
            Ok(()) => Err(format!("{action_error}；本步骤数据库事务已回滚")),
            Err(rollback_error) => Err(format!(
                "{action_error}；本步骤数据库事务回滚失败: {rollback_error}"
            )),
        },
    }
}

fn prepare_stock_repairs(
    conn: &Connection,
    ts_codes: &HashSet<String>,
    adj_type: AdjType,
    start_date: &str,
    end_date: &str,
    mark_chip_repair: bool,
) -> Result<(), String> {
    if ts_codes.is_empty() {
        return Ok(());
    }

    with_transaction(conn, |tx| {
        tx.execute_batch("CREATE TABLE IF NOT EXISTS pending_stock_repair (ts_code VARCHAR PRIMARY KEY, start_date VARCHAR NOT NULL, end_date VARCHAR NOT NULL)")
            .map_err(|e| format!("创建行情待补救记录失败: {e}"))?;
        for ts_code in ts_codes {
            tx.execute(
                "INSERT INTO pending_stock_repair
                 SELECT ?, LEAST(COALESCE(MIN(trade_date) FILTER (WHERE try_strptime(trade_date, '%Y%m%d') IS NOT NULL), ?), ?), GREATEST(COALESCE(MAX(trade_date) FILTER (WHERE try_strptime(trade_date, '%Y%m%d') IS NOT NULL), ?), ?) FROM stock_data WHERE ts_code = ? AND adj_type = 'qfq'
                 ON CONFLICT (ts_code) DO UPDATE SET start_date = LEAST(pending_stock_repair.start_date, excluded.start_date), end_date = GREATEST(pending_stock_repair.end_date, excluded.end_date)",
                duckdb::params![ts_code, start_date, start_date, end_date, end_date, ts_code],
            ).map_err(|e| format!("记录行情待补救股票失败: {e}"))?;
        }
        if mark_chip_repair && adj_type == AdjType::Qfq {
            mark_chip_repairs_required(tx, ts_codes)?;
        }
        Ok(())
    })
}

fn write_incremental_trade_date_batches<F>(
    conn: &Connection,
    batches: &[PendingTradeDateBatch],
    adj_type: AdjType,
    indicator_names: &[String],
    mut on_batch_written: F,
) -> Result<(), String>
where
    F: FnMut(&PendingTradeDateBatch),
{
    if batches.is_empty() {
        return Ok(());
    }

    with_transaction(conn, |tx| {
        ensure_indicator_columns(tx, indicator_names)?;
        reset_stock_data_stage_table(tx)?;

        for batch in batches {
            append_stage_pro_bar_rows(tx, adj_type, &batch.rows, &batch.indicators)?;
            tx.execute(
                "DELETE FROM stock_data WHERE adj_type=? AND trade_date=?",
                duckdb::params![
                    match adj_type {
                        AdjType::Qfq => "qfq",
                        AdjType::Hfq => "hfq",
                        AdjType::Raw => "raw",
                        AdjType::Ind => "ind",
                    },
                    batch.trade_date
                ],
            )
            .map_err(|e| format!("替换交易日旧行情失败:{e}"))?;
        }

        flush_stock_data_stage_table(tx)?;
        Ok(())
    })?;

    for batch in batches {
        on_batch_written(batch);
    }
    Ok(())
}

fn keep_failed_tasks(
    pending_tasks: Vec<DownloadTask>,
    failed_items: &[(String, String)],
) -> Vec<DownloadTask> {
    let failed_ts_codes: HashSet<&str> = failed_items
        .iter()
        .map(|(ts_code, _)| ts_code.as_str())
        .collect();

    pending_tasks
        .into_iter()
        .filter(|task| failed_ts_codes.contains(task.ts_code.as_str()))
        .collect()
}

fn download_first_all_market_after_basic_data(
    config: &DownloadRuntimeConfig,
    effective_trade_date: &str,
    progress_cb: Option<&DownloadProgressCallback<'_>>,
) -> Result<DownloadSummary, String> {
    let adj_type = config.adj_type;
    let source_dir = config.source_dir.as_str();
    let start_date = config.start_date.as_str();
    let end_date = if config.end_date.eq_ignore_ascii_case("today") {
        effective_trade_date
    } else {
        config.end_date.as_str()
    };
    let with_factors = config.include_turnover;

    let client = TushareClient::new(config.token.clone(), config.limit_calls_per_min)?;
    let pool = build_download_pool(config.threads)?;
    let db_path = source_db_path(source_dir);
    let db_path_str = db_path
        .to_str()
        .ok_or_else(|| "source_db路径不是有效UTF-8".to_string())?;
    init_stock_data_db(db_path_str)?;
    let conn = Connection::open(db_path_str).map_err(|e| format!("数据库连接错误:{e}"))?;

    let ts_codes = (|source_dir: &str| -> Result<Vec<String>, String> {
        let rows = load_stock_list(source_dir)?;
        Ok(rows
            .into_iter()
            .filter_map(|row| row.first().cloned())
            .collect())
    })(source_dir)?;

    let mut summary = download_selected_stocks_with_context(
        source_dir,
        &effective_trade_date,
        &client,
        &pool,
        &conn,
        &ts_codes,
        start_date,
        end_date,
        adj_type,
        with_factors,
        config.retry_times,
        "首次全量下载开始",
        "首次全量下载结束",
        progress_cb,
    )?;
    if adj_type == AdjType::Qfq && summary.saved_rows > 0 {
        summary.concept_performance_rows +=
            sync_gaini_bx_range(conn, source_dir, start_date, end_date, progress_cb)?;
    }
    emit_progress(
        progress_cb,
        "done",
        ts_codes.len(),
        ts_codes.len(),
        Some(effective_trade_date.to_string()),
        "首次全量下载结束。",
    );
    Ok(summary)
}

#[allow(clippy::too_many_arguments)]
fn download_selected_stocks_with_context(
    source_dir: &str,
    effective_trade_date: &str,
    client: &TushareClient,
    pool: &ThreadPool,
    conn: &Connection,
    ts_codes: &[String],
    start_date: &str,
    end_date: &str,
    adj_type: AdjType,
    with_factors: bool,
    retry_times: usize,
    start_message: &str,
    done_message: &str,
    progress_cb: Option<&DownloadProgressCallback<'_>>,
) -> Result<DownloadSummary, String> {
    if ts_codes.is_empty() {
        emit_progress(
            progress_cb,
            "download_bars",
            0,
            0,
            Some(effective_trade_date.to_string()),
            "没有需要处理的股票。",
        );
        return Ok(DownloadSummary::default());
    }

    let bulk = crate::data::bulk_write::BulkWriteSettings::apply(conn)?;
    let result = (|| {
        let mut total = DownloadSummary::default();
        let delisted_codes = load_stock_list(source_dir)?
            .into_iter()
            .filter(|row| crate::data::stock_list_row_is_delisted(row))
            .filter_map(|row| row.first().map(|code| code.trim().to_string()))
            .filter(|code| !code.is_empty())
            .collect::<HashSet<_>>();
        let sync_empty_delisted = |items: &[PreparedStockDownload]| -> Result<(), String> {
            if adj_type != AdjType::Qfq || delisted_codes.is_empty() {
                return Ok(());
            }
            let empty_entries = items
                .iter()
                .filter(|item| item.rows.is_empty() && delisted_codes.contains(&item.ts_code))
                .map(|item| (item.ts_code.as_str(), item.start_date.as_str()))
                .collect::<Vec<_>>();
            let non_empty_codes = items
                .iter()
                .filter(|item| !item.rows.is_empty() && delisted_codes.contains(&item.ts_code))
                .map(|item| item.ts_code.as_str())
                .collect::<Vec<_>>();
            crate::data::download_state::sync_confirmed_empty_delisted_stocks(
                conn,
                &empty_entries,
                &non_empty_codes,
            )
        };
        let mut tasks = build_download_task_from_stock_list_dates(
            source_dir,
            ts_codes,
            start_date,
            end_date,
            adj_type,
            with_factors,
        )?;
        apply_pending_stock_repairs(conn, &mut tasks)?;
        let total_tasks = tasks.len();
        if tasks.is_empty() {
            emit_progress(
                progress_cb,
                "download_bars",
                0,
                0,
                Some(effective_trade_date.to_string()),
                "没有需要处理的股票。",
            );
            return Ok(DownloadSummary::default());
        }

        let mut committed_tasks = 0usize;
        emit_progress(
            progress_cb,
            "download_bars",
            0,
            total_tasks,
            None,
            format!("{start_message}，共 {total_tasks} 只股票待处理。"),
        );

        for (batch_idx, batch) in tasks.chunks(pool.current_num_threads().max(1)).enumerate() {
            lianghua_model::task::checkpoint()?;
            let prepared_batch = pool.install(|| client.prepare_stock_downloads(source_dir, batch));
            for (code, error) in &prepared_batch.failed_items {
                if error.contains("换手率修复待后续数据") {
                    prepare_stock_repairs(
                        conn,
                        &HashSet::from([code.clone()]),
                        adj_type,
                        start_date,
                        effective_trade_date,
                        false,
                    )?;
                }
            }
            let batch_summary = prepared_batch.summary();
            emit_progress(
                progress_cb,
                "write_db",
                committed_tasks,
                total_tasks,
                Some(format!("第 {} 批", batch_idx + 1)),
                format!(
                    "第 {} 批下载完成，正在写入数据库，本批 {} 只。",
                    batch_idx + 1,
                    batch.len()
                ),
            );
            write_prepared_stock_batch(conn, &prepared_batch.prepared_items, false)?;
            sync_empty_delisted(&prepared_batch.prepared_items)?;
            committed_tasks += batch_summary.success_count;
            merge_summary(&mut total, batch_summary);
            emit_progress(
                progress_cb,
                "download_bars",
                committed_tasks,
                total_tasks,
                Some(format!("第 {} 批", batch_idx + 1)),
                format!("已成功提交 {} / {} 只股票。", committed_tasks, total_tasks),
            );
        }

        if !total.failed_items.is_empty() && retry_times > 0 {
            let failed_tasks = keep_failed_tasks(tasks, &total.failed_items);
            let retry_task_count = failed_tasks.len();
            emit_progress(
                progress_cb,
                "retry_failed",
                committed_tasks,
                total_tasks,
                Some(format!("待重试 {} 只", retry_task_count)),
                format!("共有 {} 只股票失败，准备进入重试阶段。", retry_task_count),
            );
            let retry_batch = (|client: &TushareClient,
                                source_dir: &str,
                                tasks: Vec<DownloadTask>,
                                retry_times: usize,
                                pool: &ThreadPool,
                                committed_tasks: usize,
                                total_tasks: usize,
                                progress_cb: Option<&DownloadProgressCallback<'_>>|
             -> PreparedDownloadBatch {
                let mut merged_batch = PreparedDownloadBatch::default();
                let mut pending_tasks = tasks;

                for attempt_idx in 0..retry_times {
                    if lianghua_model::task::checkpoint().is_err() {
                        break;
                    }
                    if pending_tasks.is_empty() {
                        break;
                    }

                    let retry_batch =
                        pool.install(|| client.prepare_stock_downloads(source_dir, &pending_tasks));
                    let retry_summary = retry_batch.summary();

                    merged_batch
                        .prepared_items
                        .extend(retry_batch.prepared_items.into_iter());

                    if retry_summary.failed_items.is_empty() {
                        emit_progress(
                            progress_cb,
                            "retry_failed",
                            committed_tasks,
                            total_tasks,
                            Some(format!("第 {} 轮重试", attempt_idx + 1)),
                            format!(
                                "第 {} 轮重试已拉取全部失败项，等待写入提交。",
                                attempt_idx + 1
                            ),
                        );
                        return merged_batch;
                    }

                    pending_tasks = keep_failed_tasks(pending_tasks, &retry_summary.failed_items);
                    emit_progress(
                        progress_cb,
                        "retry_failed",
                        committed_tasks,
                        total_tasks,
                        Some(format!("第 {} 轮重试", attempt_idx + 1)),
                        format!(
                            "失败补救进行中，第 {} 轮后仍有 {} 只股票待重试。",
                            attempt_idx + 1,
                            pending_tasks.len()
                        ),
                    );

                    if attempt_idx + 1 == retry_times {
                        merged_batch.failed_items = retry_summary.failed_items;
                    }
                }

                merged_batch
            })(
                client,
                source_dir,
                failed_tasks,
                retry_times,
                pool,
                committed_tasks,
                total_tasks,
                progress_cb,
            );
            let retry_summary = retry_batch.summary();
            emit_progress(
                progress_cb,
                "write_db",
                committed_tasks,
                total_tasks,
                Some("重试结果".to_string()),
                format!(
                    "重试阶段完成，正在写入 {} 只重试成功股票。",
                    retry_batch.prepared_items.len()
                ),
            );
            write_prepared_stock_batch(conn, &retry_batch.prepared_items, false)?;
            sync_empty_delisted(&retry_batch.prepared_items)?;
            committed_tasks += retry_summary.success_count;
            emit_progress(
                progress_cb,
                "retry_failed",
                committed_tasks,
                total_tasks,
                Some("重试结果".to_string()),
                format!("重试结果已提交，已成功提交 {committed_tasks} / {total_tasks} 只股票。"),
            );

            total.success_count += retry_summary.success_count;
            total.saved_rows += retry_summary.saved_rows;
            total.failed_count = retry_summary.failed_count;
            total.failed_items = retry_summary.failed_items;
        }

        checkpoint_stock_data(conn)?;
        if total.failed_count > 0 {
            return Err(format!(
                "行情下载仍有 {} 只股票失败，已停止后续计算；成功写入的数据已保留，请先执行缺失股票补全。失败原因：{}",
                total.failed_count,
                total
                    .failed_items
                    .iter()
                    .take(3)
                    .map(|(code, error)| format!("{code}: {error}"))
                    .collect::<Vec<_>>()
                    .join("；")
            ));
        }

        emit_progress(
            progress_cb,
            "download_bars",
            total_tasks,
            total_tasks,
            Some(effective_trade_date.to_string()),
            format!(
                "{done_message}，成功 {} 只，失败 {} 只。",
                total.success_count, total.failed_count
            ),
        );

        Ok(total)
    })();
    bulk.finish(conn, result)
}

pub fn download_selected_stocks(
    config: &DownloadRuntimeConfig,
    ts_codes: &[String],
    progress_cb: Option<&DownloadProgressCallback<'_>>,
) -> Result<DownloadSummary, String> {
    download_selected_stocks_with_mode(config, ts_codes, false, progress_cb)
}

pub fn repair_selected_stock_history(
    config: &DownloadRuntimeConfig,
    ts_codes: &[String],
    progress_cb: Option<&DownloadProgressCallback<'_>>,
) -> Result<DownloadSummary, String> {
    download_selected_stocks_with_mode(config, ts_codes, true, progress_cb)
}

fn download_selected_stocks_with_mode(
    config: &DownloadRuntimeConfig,
    ts_codes: &[String],
    repair_history: bool,
    progress_cb: Option<&DownloadProgressCallback<'_>>,
) -> Result<DownloadSummary, String> {
    let effective_trade_date = init_stock_basic_data(config, progress_cb)?;
    let adj_type = config.adj_type;
    let source_dir = config.source_dir.as_str();
    let start_date = config.start_date.as_str();
    let end_date = if config.end_date.eq_ignore_ascii_case("today") {
        effective_trade_date.as_str()
    } else {
        config.end_date.as_str()
    };
    let with_factors = config.include_turnover;
    let client = TushareClient::new(config.token.clone(), config.limit_calls_per_min)?;
    let pool = build_download_pool(config.threads)?;
    let db_path = source_db_path(source_dir);
    let db_path_str = db_path
        .to_str()
        .ok_or_else(|| "source_db路径不是有效UTF-8".to_string())?;
    init_stock_data_db(db_path_str)?;
    let conn = Connection::open(db_path_str).map_err(|e| format!("数据库连接错误:{e}"))?;

    if repair_history {
        // 先持久记录整个计划；旧行情保留到单只写入事务里按输入差异替换，未完成计划阻断派生计算。
        prepare_stock_repairs(
            &conn,
            &ts_codes.iter().cloned().collect(),
            adj_type,
            start_date,
            end_date,
            false,
        )?;
        checkpoint_stock_data(&conn)?;
        let mut total = DownloadSummary::default();
        emit_progress(
            progress_cb,
            "download_bars",
            0,
            ts_codes.len(),
            None,
            format!("针对性股票修复开始，共 {} 只股票待处理。", ts_codes.len()),
        );
        for (finished, code) in ts_codes.iter().enumerate() {
            lianghua_model::task::checkpoint()?;
            prepare_stock_repairs(
                &conn,
                &HashSet::from([code.clone()]),
                adj_type,
                start_date,
                end_date,
                true,
            )?;
            checkpoint_stock_data(&conn)?;
            let callback = |mut progress: DownloadProgress| {
                if progress.phase == "done" {
                    return;
                }
                // 内层只处理一只股票，提示也要转换为整轮进度，不能反复显示“共 1 只”。
                progress.message =
                    if progress.phase == "download_bars" && progress.current_label.is_none() {
                        format!(
                            "正在下载 {code} 的完整历史（第 {} / {} 只）。",
                            finished + 1,
                            ts_codes.len()
                        )
                    } else {
                        format!(
                            "当前股票 {code}（第 {} / {} 只）：{}",
                            finished + 1,
                            ts_codes.len(),
                            progress.message
                        )
                    };
                progress.finished = finished;
                progress.total = ts_codes.len();
                progress.current_label = Some(code.clone());
                if let Some(cb) = progress_cb {
                    cb(progress);
                }
            };
            let batch = download_selected_stocks_with_context(
                source_dir,
                &effective_trade_date,
                &client,
                &pool,
                &conn,
                std::slice::from_ref(code),
                start_date,
                end_date,
                adj_type,
                with_factors,
                config.retry_times,
                "针对性股票修复开始",
                "针对性股票修复结束",
                Some(&callback),
            )?;
            if load_pending_stock_repairs(&conn)?
                .iter()
                .any(|item| &item.ts_code == code)
            {
                return Err(format!(
                    "{code} 未返回完整历史，待补救记录已保留，请复查后继续修复。"
                ));
            }
            merge_summary(&mut total, batch);
            emit_progress(
                progress_cb,
                "download_bars",
                finished + 1,
                ts_codes.len(),
                Some(code.clone()),
                format!(
                    "{code} 修复已提交，累计完成 {} / {} 只股票。",
                    finished + 1,
                    ts_codes.len()
                ),
            );
        }
        if adj_type == AdjType::Qfq {
            maintain_panel_indicators(&conn, source_dir, progress_cb)?;
        }
        emit_progress(
            progress_cb,
            "done",
            ts_codes.len(),
            ts_codes.len(),
            None,
            "所选股票完整历史修复已提交，后续数据库仍需分别重算。",
        );
        return Ok(total);
    }
    let mut summary = download_selected_stocks_with_context(
        source_dir,
        &effective_trade_date,
        &client,
        &pool,
        &conn,
        ts_codes,
        start_date,
        end_date,
        adj_type,
        with_factors,
        config.retry_times,
        "缺失股票补全开始",
        "缺失股票补全结束",
        progress_cb,
    )?;
    if adj_type == AdjType::Qfq {
        maintain_panel_indicators(&conn, source_dir, progress_cb)?;
        summary.concept_performance_rows +=
            sync_gaini_bx_incremental(conn, source_dir, progress_cb)?;
    }
    emit_progress(
        progress_cb,
        "done",
        ts_codes.len(),
        ts_codes.len(),
        Some(effective_trade_date.to_string()),
        "缺失股票补全结束。",
    );
    Ok(summary)
}

pub fn download_selected_indices(
    config: &DownloadRuntimeConfig,
    ts_codes: &[String],
    start_date: &str,
    end_date: &str,
    progress_cb: Option<&DownloadProgressCallback<'_>>,
) -> Result<DownloadSummary, String> {
    download_index_ranges(
        config,
        &ts_codes
            .iter()
            .map(|code| (code.clone(), start_date.to_string()))
            .collect::<Vec<_>>(),
        end_date,
        progress_cb,
    )
}

fn download_index_ranges(
    config: &DownloadRuntimeConfig,
    ranges: &[(String, String)],
    end_date: &str,
    progress_cb: Option<&DownloadProgressCallback<'_>>,
) -> Result<DownloadSummary, String> {
    let effective_trade_date = end_date.to_string();
    let source_dir = config.source_dir.as_str();
    let db_path = source_db_path(source_dir);
    let db_path_str = db_path
        .to_str()
        .ok_or_else(|| "source_db路径不是有效UTF-8".to_string())?;
    init_stock_data_db(db_path_str)?;
    let conn = Connection::open(db_path_str).map_err(|e| format!("数据库连接错误:{e}"))?;

    if ranges.is_empty() {
        emit_progress(
            progress_cb,
            "done",
            0,
            0,
            Some(effective_trade_date),
            "指数行情已是最新，准备更新市场及横截面指标。".to_string(),
        );
        maintain_panel_indicators(&conn, source_dir, progress_cb)?;
        return Ok(DownloadSummary::default());
    }

    let total_tasks = ranges.len();
    let total = crate::data::bulk_write::BulkWriteSettings::run(&conn, || {
        let client = TushareClient::new(config.token.clone(), config.limit_calls_per_min)?;
        let pool = build_download_pool(config.threads)?;
        let mut committed_tasks = 0usize;
        let mut total = DownloadSummary::default();
        emit_progress(
            progress_cb,
            "download_index_bars",
            0,
            total_tasks,
            None,
            format!("指数下载开始，共 {total_tasks} 只指数待处理。"),
        );

        for (batch_idx, batch) in ranges.chunks(pool.current_num_threads().max(1)).enumerate() {
            let mut prepared_batch =
                pool.install(|| client.prepare_index_downloads(source_dir, batch, end_date));
            (|source_dir: &str,
              prepared_items: &mut [PreparedStockDownload]|
             -> Result<(), String> {
                if prepared_items.is_empty() {
                    return Ok(());
                }

                let inds_cache = cache_ind_build(source_dir)?;
                if inds_cache.is_empty() {
                    for item in prepared_items {
                        item.indicators.clear();
                    }
                    return Ok(());
                }

                let warmup_need =
                    incremental_ind_history_need(&inds_cache, warmup_ind_estimate(source_dir)?);
                // 各指数从自身末日之后续传，最晚起点涵盖每只指数已保存的预热历史。
                let history_anchor_date = prepared_items
                    .iter()
                    .map(|item| item.start_date.as_str())
                    .max()
                    .ok_or_else(|| "缺少指数增量起始日期".to_string())?;
                let latest_map_before =
                    load_latest_close_map_before(source_dir, "ind", history_anchor_date)?;
                let history_end_dates = latest_map_before
                    .iter()
                    .map(|(ts_code, latest)| (ts_code.clone(), latest.trade_date.clone()))
                    .collect::<HashMap<_, _>>();
                let dr = DataReader::new_with_optional_tor_r(
                    source_dir,
                    None,
                    inds_cache
                        .iter()
                        .any(|ind| ind.input_identifiers.contains("TOR_R")),
                )?;
                let reports = dr.load_tor_r_reports(
                    &prepared_items
                        .iter()
                        .map(|item| item.ts_code.clone())
                        .collect::<Vec<_>>(),
                );
                let history_rows_by_stock = load_many_tail_rows_with_warmup_need(
                    &dr,
                    "ind",
                    &history_end_dates,
                    warmup_need,
                    &inds_cache,
                )?;

                for item in prepared_items {
                    item.indicators = calc_increment_inds_from_history(
                        &dr,
                        &item.ts_code,
                        &reports,
                        &inds_cache,
                        history_rows_by_stock.get(&item.ts_code).cloned(),
                        &item.rows,
                    )?;
                }

                Ok(())
            })(source_dir, prepared_batch.prepared_items.as_mut_slice())?;
            let batch_summary = prepared_batch.summary();
            emit_progress(
                progress_cb,
                "write_db",
                committed_tasks,
                total_tasks,
                Some(format!("指数第 {} 批", batch_idx + 1)),
                format!(
                    "指数第 {} 批下载完成，正在写入数据库，本批 {} 只。",
                    batch_idx + 1,
                    batch.len()
                ),
            );
            write_prepared_stock_batch(&conn, &prepared_batch.prepared_items, false)?;
            committed_tasks += batch_summary.success_count;
            merge_summary(&mut total, batch_summary);
            emit_progress(
                progress_cb,
                "download_index_bars",
                committed_tasks,
                total_tasks,
                Some(format!("指数第 {} 批", batch_idx + 1)),
                format!("已成功提交 {} / {} 只指数。", committed_tasks, total_tasks),
            );
        }

        Ok(total)
    })?;
    emit_progress(
        progress_cb,
        "done",
        total_tasks,
        total_tasks,
        Some(effective_trade_date.clone()),
        format!(
            "指数下载结束，成功 {} 只，失败 {} 只。",
            total.success_count, total.failed_count
        ),
    );
    if total.failed_count == 0 {
        maintain_panel_indicators(&conn, source_dir, progress_cb)?;
    }

    Ok(total)
}

pub fn download_indices(
    config: &DownloadRuntimeConfig,
    progress_cb: Option<&DownloadProgressCallback<'_>>,
) -> Result<DownloadSummary, String> {
    let effective_trade_date = (|config: &DownloadRuntimeConfig,
                                 progress_cb: Option<&DownloadProgressCallback<'_>>|
     -> Result<String, String> {
        let source_dir = config.source_dir.as_str();
        let client = TushareClient::new(config.token.clone(), config.limit_calls_per_min)?;

        let now = Local::now();
        let trade_calendar_end = format!("{:04}1231", now.year());

        if trade_calendar_needs_refresh(
            source_dir,
            config.start_date.as_str(),
            trade_calendar_end.as_str(),
        )? {
            emit_progress(
                progress_cb,
                "prepare_trade_calendar",
                0,
                1,
                Some("trade_calendar.csv".to_string()),
                "正在刷新交易日历。",
            );
            client.download_trade_calendar_csv(
                source_dir,
                config.start_date.as_str(),
                trade_calendar_end.as_str(),
            )?;
            emit_progress(
                progress_cb,
                "prepare_trade_calendar",
                1,
                1,
                Some("trade_calendar.csv".to_string()),
                "交易日历刷新完成。",
            );
        } else {
            emit_progress(
                progress_cb,
                "prepare_trade_calendar",
                1,
                1,
                Some("trade_calendar.csv".to_string()),
                "交易日历已覆盖到当年年末，跳过刷新。",
            );
        }

        let trade_dates = crate::data::load_trade_date_list(source_dir)?;
        let effective_trade_date =
            resolve_effective_trade_date(&client, &trade_dates, progress_cb)?;

        emit_progress(
            progress_cb,
            "prepare_index_list",
            1,
            1,
            Some(effective_trade_date.clone()),
            format!("指数下载使用内置指数池，交易日 {}。", effective_trade_date),
        );

        Ok(effective_trade_date)
    })(config, progress_cb)?;
    download_indices_after_basic_data(config, effective_trade_date.as_str(), progress_cb)
}

pub fn download_indices_after_basic_data(
    config: &DownloadRuntimeConfig,
    effective_trade_date: &str,
    progress_cb: Option<&DownloadProgressCallback<'_>>,
) -> Result<DownloadSummary, String> {
    let source_dir = config.source_dir.as_str();
    emit_progress(
        progress_cb,
        "prepare_index_list",
        1,
        1,
        Some(effective_trade_date.to_string()),
        format!(
            "指数下载复用开头基础数据检查结果，交易日 {}。",
            effective_trade_date
        ),
    );

    let ranges = if source_db_path(source_dir).exists() {
        let conn = crate::data::open_db_readonly(source_db_path(source_dir))
            .map_err(|e| format!("数据库连接错误:{e}"))?;
        let mut stmt = conn
            .prepare("SELECT ts_code, MAX(trade_date) FROM stock_data WHERE adj_type='ind' GROUP BY ts_code")
            .map_err(|e| format!("读取指数进度失败:{e}"))?;
        let latest_dates = stmt
            .query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })
            .map_err(|e| format!("读取指数进度失败:{e}"))?
            .collect::<Result<HashMap<_, _>, _>>()
            .map_err(|e| format!("读取指数进度失败:{e}"))?;
        let trade_dates = load_trade_date_list(source_dir)?;
        INDEX_TS_CODES
            .iter()
            .filter_map(|code| {
                let start_date = match latest_dates.get(*code) {
                    Some(last) => trade_dates
                        .iter()
                        .find(|date| *date > last && date.as_str() <= effective_trade_date)
                        .cloned(),
                    None => Some(config.start_date.clone()),
                }?;
                (start_date.as_str() <= effective_trade_date)
                    .then(|| (code.to_string(), start_date))
            })
            .collect::<Vec<_>>()
    } else {
        INDEX_TS_CODES
            .iter()
            .filter(|_| config.start_date.as_str() <= effective_trade_date)
            .map(|code| (code.to_string(), config.start_date.clone()))
            .collect()
    };
    // 已追平的指数跳过请求，缺失及落后的指数各自续传；最后统一维护面板。
    download_index_ranges(config, &ranges, effective_trade_date, progress_cb)
}

pub fn download_pending_all_market(
    config: &DownloadRuntimeConfig,
    progress_cb: Option<&DownloadProgressCallback<'_>>,
) -> Result<DownloadSummary, String> {
    let effective_trade_date = init_stock_basic_data(config, progress_cb)?;
    let summary = download_pending_all_market_after_basic_data(
        config,
        effective_trade_date.as_str(),
        progress_cb,
    )?;
    let conn = Connection::open(source_db_path(&config.source_dir)).map_err(|e| e.to_string())?;
    maintain_panel_indicators(&conn, &config.source_dir, progress_cb)?;
    Ok(summary)
}

#[allow(clippy::too_many_arguments)]
fn recover_pending_stock_repairs(
    client: &TushareClient,
    source_dir: &str,
    ts_codes: &[String],
    start_date: &str,
    trade_date: &str,
    adj_type: AdjType,
    with_factors: bool,
    retry_times: usize,
    pool: &ThreadPool,
    conn: &Connection,
    progress_cb: Option<&DownloadProgressCallback<'_>>,
) -> Result<DownloadSummary, String> {
    if ts_codes.is_empty() {
        return Ok(DownloadSummary::default());
    }

    let mut tasks = build_download_task_from_stock_list_dates(
        source_dir,
        ts_codes,
        start_date,
        trade_date,
        adj_type,
        with_factors,
    )?;
    apply_pending_stock_repairs(conn, &mut tasks)?;
    let total_tasks = tasks.len();
    if total_tasks == 0 {
        return Ok(DownloadSummary::default());
    }

    emit_progress(
        progress_cb,
        "recover_failed_stocks",
        0,
        total_tasks,
        None,
        format!(
            "开始逐只整段补救 {} 只断点股票，每只股票独立提交。",
            total_tasks
        ),
    );

    let recovered = crate::data::bulk_write::BulkWriteSettings::run(conn, || {
        let mut total = DownloadSummary::default();
        let mut remaining_tasks = tasks;
        let mut last_failed_items: Vec<(String, String)> = Vec::new();

        for attempt in 0..=retry_times {
            lianghua_model::task::checkpoint()?;
            if remaining_tasks.is_empty() {
                break;
            }
            if attempt > 0 {
                emit_progress(
                    progress_cb,
                    "recover_failed_stocks",
                    total.recovered_stock_count,
                    total_tasks,
                    Some(format!("第 {} 轮重试", attempt)),
                    format!(
                        "断点股票补救进入第 {}/{} 轮重试，剩余 {} 只。",
                        attempt,
                        retry_times,
                        remaining_tasks.len()
                    ),
                );
            }
            let mut next_failed_tasks = Vec::new();
            let mut round_failed_items = Vec::new();

            for task in remaining_tasks {
                lianghua_model::task::checkpoint()?;
                emit_progress(
                    progress_cb,
                    "recover_failed_stocks",
                    total.recovered_stock_count,
                    total_tasks,
                    Some(task.ts_code.clone()),
                    format!(
                        "正在整段补救重下 {}，进度 {}/{}。",
                        task.ts_code, total.recovered_stock_count, total_tasks
                    ),
                );
                let one_batch = pool.install(|| {
                    client.prepare_stock_downloads(source_dir, std::slice::from_ref(&task))
                });
                let one_summary = one_batch.summary();
                if !one_batch.prepared_items.is_empty() {
                    write_prepared_stock_batch(conn, &one_batch.prepared_items, true)?;
                    total.recovered_stock_count += one_batch.prepared_items.len();
                    total.success_count += one_summary.success_count;
                    total.saved_rows += one_summary.saved_rows;
                    total.recovered_stock_codes.extend(
                        one_batch
                            .prepared_items
                            .iter()
                            .map(|item| item.ts_code.clone()),
                    );
                    emit_progress(
                        progress_cb,
                        "recover_failed_stocks",
                        total.recovered_stock_count,
                        total_tasks,
                        Some(task.ts_code.clone()),
                        format!(
                            "整段补救重下 {} 已提交，已完成 {}/{}。",
                            task.ts_code, total.recovered_stock_count, total_tasks
                        ),
                    );
                } else {
                    if one_summary.failed_items.is_empty() {
                        round_failed_items
                            .push((task.ts_code.clone(), "未返回可提交的行情数据".to_string()));
                    } else {
                        round_failed_items.extend(one_summary.failed_items);
                    }
                    next_failed_tasks.push(task);
                }
            }

            remaining_tasks = next_failed_tasks;
            last_failed_items = round_failed_items;
            if remaining_tasks.is_empty() {
                break;
            }
        }

        total.failed_count = last_failed_items.len();
        total.failed_items = last_failed_items;
        Ok(total)
    })?;

    emit_progress(
        progress_cb,
        "recover_failed_stocks",
        recovered.recovered_stock_count,
        total_tasks,
        None,
        format!(
            "逐只补救完成，成功 {} 只，失败 {} 只；成功股票均已独立提交。",
            recovered.recovered_stock_count, recovered.failed_count
        ),
    );
    Ok(recovered)
}

fn download_pending_all_market_after_basic_data(
    config: &DownloadRuntimeConfig,
    effective_trade_date: &str,
    progress_cb: Option<&DownloadProgressCallback<'_>>,
) -> Result<DownloadSummary, String> {
    let source_dir = config.source_dir.as_str();
    let start_date = config.start_date.as_str();
    let with_factors = config.include_turnover;
    let adj_type = config.adj_type;
    if adj_type != AdjType::Qfq {
        return Err("当前增量pre_close校验只支持 qfq".to_string());
    }
    let db_path = source_db_path(source_dir);
    let db_path_str = db_path
        .to_str()
        .ok_or_else(|| "source_db路径不是有效UTF-8".to_string())?;
    init_stock_data_db(db_path_str)?;

    let mut total = DownloadSummary::default();
    let client = TushareClient::new(config.token.clone(), config.limit_calls_per_min)?;
    let pool = build_download_pool(config.threads)?;

    // 自动续跑上次中断遗留的断点股票，无需手动切到“缺失股票补全”。
    let leftover_repairs = {
        let check_conn = crate::data::download_state::open_source_db_readonly(source_dir)?;
        load_pending_stock_repairs(&check_conn)?
    };
    if !leftover_repairs.is_empty() {
        let codes = leftover_repairs
            .iter()
            .map(|item| item.ts_code.clone())
            .collect::<Vec<_>>();
        let repair_conn =
            Connection::open(db_path_str).map_err(|e| format!("数据库连接错误:{e}"))?;
        let recovered = recover_pending_stock_repairs(
            &client,
            source_dir,
            &codes,
            start_date,
            effective_trade_date,
            adj_type,
            with_factors,
            config.retry_times,
            &pool,
            &repair_conn,
            progress_cb,
        )?;
        checkpoint_stock_data(&repair_conn)?;
        merge_summary(&mut total, recovered);
        if total.failed_count > 0 {
            return Err(format!(
                "上次遗留的待补救股票仍有 {} 只未补回，已停止后续计算；成功写入的数据和剩余待补救记录已保留，可直接再次运行增量更新续跑。失败原因：{}",
                total.failed_count,
                total
                    .failed_items
                    .iter()
                    .take(3)
                    .map(|(code, error)| format!("{code}: {error}"))
                    .collect::<Vec<_>>()
                    .join("；")
            ));
        }
    }

    let last_saved_trade_date = load_latest_trade_date(source_dir, adj_type)?
        .ok_or_else(|| "数据库里还没有可用于增量的历史数据，请先做首次下载".to_string())?;

    let pending_trade_dates = if last_saved_trade_date.as_str() >= effective_trade_date {
        Vec::new()
    } else {
        load_trade_date_list(source_dir)?
            .into_iter()
            .filter(|date| date > &last_saved_trade_date && date.as_str() <= effective_trade_date)
            .collect::<Vec<_>>()
    };

    if pending_trade_dates.is_empty() {
        let conn = Connection::open(db_path_str).map_err(|e| format!("数据库连接错误:{e}"))?;
        total.concept_performance_rows += sync_gaini_bx_incremental(conn, source_dir, progress_cb)?;
        return Ok(total);
    }
    let total_trade_dates = pending_trade_dates.len();
    emit_progress(
        progress_cb,
        "download_pending_trade_dates",
        0,
        total_trade_dates,
        None,
        format!("增量更新开始，共 {} 个交易日待处理。", total_trade_dates),
    );

    let inds_cache = cache_ind_build(source_dir)?;
    let warmup_need = incremental_ind_history_need(&inds_cache, warmup_ind_estimate(source_dir)?);
    let indicator_names = inds_cache
        .iter()
        .map(|ind| ind.name.clone())
        .collect::<Vec<_>>();

    emit_progress(
        progress_cb,
        "download_pending_trade_dates",
        0,
        total_trade_dates,
        Some("加载历史收盘基线".to_string()),
        format!(
            "正在为 {} 个待处理交易日加载增量校验基线。",
            total_trade_dates
        ),
    );
    let latest_map_before =
        load_latest_close_map_before(source_dir, "qfq", pending_trade_dates[0].as_str())?;
    let history_end_dates = latest_map_before
        .iter()
        .map(|(ts_code, latest)| (ts_code.clone(), latest.trade_date.clone()))
        .collect::<HashMap<_, _>>();
    let mut fetched_trade_dates = Vec::with_capacity(total_trade_dates);

    for (trade_date_idx, trade_date) in pending_trade_dates.iter().enumerate() {
        lianghua_model::task::checkpoint()?;
        emit_progress(
            progress_cb,
            "download_pending_trade_dates",
            trade_date_idx,
            total_trade_dates,
            Some(format!("{trade_date} · 拉取全市场行情")),
            format!("正在拉取交易日 {} 的全市场行情。", trade_date),
        );
        let rows = client.fetch_market_daily(trade_date.as_str(), with_factors)?;
        total.success_count += rows.len();
        emit_progress(
            progress_cb,
            "download_pending_trade_dates",
            trade_date_idx + 1,
            total_trade_dates,
            Some(trade_date.clone()),
            format!(
                "交易日 {} 全市场行情拉取完成，共 {} 条，进度 {}/{}。",
                trade_date,
                rows.len(),
                trade_date_idx + 1,
                total_trade_dates
            ),
        );
        fetched_trade_dates.push(PendingTradeDateBatch {
            trade_date: trade_date.clone(),
            rows,
            indicators: HashMap::new(),
        });
    }

    emit_progress(
        progress_cb,
        "validate_pending_trade_dates",
        0,
        total_trade_dates,
        None,
        format!(
            "全市场行情已拉取完成，开始按时间顺序统一校验 {} 个缺失交易日。",
            total_trade_dates
        ),
    );

    let mut latest_close_map = latest_map_before
        .iter()
        .map(|(ts_code, latest)| (ts_code.clone(), (latest.trade_date.clone(), latest.close)))
        .collect::<HashMap<_, _>>();
    let mut failed_ts_codes = HashSet::new();
    let mut failed_items = Vec::new();
    let mut passed_rows_by_stock: HashMap<String, Vec<ProBarRow>> = HashMap::new();

    for (trade_date_idx, pending) in fetched_trade_dates.iter().enumerate() {
        lianghua_model::task::checkpoint()?;
        let mut passed_count = 0usize;
        let mut skipped_count = 0usize;

        for row in &pending.rows {
            if failed_ts_codes.contains(&row.ts_code) {
                skipped_count += 1;
                continue;
            }

            let validation_failed = match latest_close_map.get(&row.ts_code) {
                Some((latest_trade_date, latest_close))
                    if !(|ref_close: f64, pre_close: f64| -> bool {
                        (ref_close - pre_close).abs() < 0.001
                    })(*latest_close, row.pre_close) =>
                {
                    Some(format!(
                        "trade_date={} pre_close校验失败: db_latest_date={}, db_close={}, daily_pre_close={}",
                        row.trade_date, latest_trade_date, latest_close, row.pre_close
                    ))
                }
                _ => None,
            };

            if let Some(error) = validation_failed {
                failed_ts_codes.insert(row.ts_code.clone());
                passed_rows_by_stock.remove(&row.ts_code);
                failed_items.push((row.ts_code.clone(), error));
                continue;
            }

            latest_close_map.insert(row.ts_code.clone(), (row.trade_date.clone(), row.close));
            passed_rows_by_stock
                .entry(row.ts_code.clone())
                .or_default()
                .push(row.clone());
            passed_count += 1;
        }

        emit_progress(
            progress_cb,
            "validate_pending_trade_dates",
            trade_date_idx + 1,
            total_trade_dates,
            Some(pending.trade_date.clone()),
            format!(
                "交易日 {} 校验完成，通过 {} 条，待整段补救 {} 只股票，已跳过 {} 条后续重复校验记录。",
                pending.trade_date,
                passed_count,
                failed_ts_codes.len(),
                skipped_count
            ),
        );
    }

    if with_factors {
        passed_rows_by_stock.retain(|code, rows| {
            if let Err(error) = repair_turnover_rates(rows) {
                failed_ts_codes.insert(code.clone());
                failed_items.push((code.clone(), error));
                false
            } else {
                true
            }
        });
    }

    let mut passed_prepared_items = Vec::new();
    if !passed_rows_by_stock.is_empty() {
        emit_progress(
            progress_cb,
            "calc_incremental_indicators",
            0,
            passed_rows_by_stock.len(),
            None,
            format!(
                "统一校验完成，开始按股票整段计算 {} 只通过校验股票的增量指标。",
                passed_rows_by_stock.len()
            ),
        );
        passed_prepared_items = (|pool: &ThreadPool,
                                  source_dir: &str,
                                  adj_type: AdjType,
                                  inds_cache: &[IndsCache],
                                  warmup_need: usize,
                                  history_end_dates: &HashMap<String, String>,
                                  passed_rows_by_stock: &HashMap<String, Vec<ProBarRow>>,
                                  progress_cb: Option<&DownloadProgressCallback<'_>>|
         -> Result<Vec<PreparedStockDownload>, String> {
            if passed_rows_by_stock.is_empty() {
                return Ok(Vec::new());
            }

            if inds_cache.is_empty() {
                let mut out = Vec::with_capacity(passed_rows_by_stock.len());
                for (ts_code, rows) in passed_rows_by_stock {
                    let start_date = rows
                        .first()
                        .map(|row| row.trade_date.clone())
                        .ok_or_else(|| format!("缺少通过校验的增量行: ts_code={ts_code}"))?;
                    let end_date = rows
                        .last()
                        .map(|row| row.trade_date.clone())
                        .ok_or_else(|| format!("缺少通过校验的增量行: ts_code={ts_code}"))?;
                    out.push(PreparedStockDownload {
                        ts_code: ts_code.clone(),
                        start_date,
                        end_date,
                        adj_type,
                        rows: rows.clone(),
                        indicators: HashMap::new(),
                    });
                }
                out.sort_by(|a, b| a.ts_code.cmp(&b.ts_code));
                return Ok(out);
            }

            let total_stocks = passed_rows_by_stock.len();
            let finished_stocks = std::sync::atomic::AtomicUsize::new(0);
            let uses_tor_r = inds_cache
                .iter()
                .any(|ind| ind.input_identifiers.contains("TOR_R"));
            let stream_dr = DataReader::new_with_optional_tor_r(source_dir, None, uses_tor_r)?;
            let all_codes = passed_rows_by_stock.keys().cloned().collect::<Vec<_>>();
            let reports = if uses_tor_r {
                stream_dr.load_tor_r_reports(&all_codes)
            } else {
                HashMap::new()
            };
            let target_end_dates = passed_rows_by_stock
                .keys()
                .filter_map(|ts_code| {
                    history_end_dates
                        .get(ts_code)
                        .map(|end_date| (ts_code.clone(), end_date.clone()))
                })
                .collect::<HashMap<_, _>>();
            let adj_type_str = match adj_type {
                AdjType::Qfq => "qfq",
                AdjType::Hfq => "hfq",
                AdjType::Raw => "raw",
                AdjType::Ind => "ind",
            };

            let worker_count = pool.current_num_threads().max(1);
            let mut worker_readers = Vec::with_capacity(worker_count);
            for _ in 0..worker_count {
                worker_readers.push(stream_dr.try_clone()?);
            }

            let (tx, rx) = std::sync::mpsc::sync_channel::<
                Vec<(String, Option<crate::data::RowData>)>,
            >(worker_count.max(4));
            let rx = std::sync::Mutex::new(Some(rx));
            let first_error = std::sync::Mutex::new(None::<String>);
            let abort = std::sync::atomic::AtomicBool::new(false);
            let worker_outputs =
                std::sync::Mutex::new(Vec::<PreparedStockDownload>::with_capacity(total_stocks));
            let mut producer_result = Ok(());

            pool.scope(|s| {
                for worker_dr in worker_readers {
                    let rx = &rx;
                    let first_error = &first_error;
                    let abort = &abort;
                    let worker_outputs = &worker_outputs;
                    let reports = &reports;
                    let finished_stocks = &finished_stocks;
                    s.spawn(move |_| {
                        let mut local_out = Vec::new();
                        loop {
                            if abort.load(Ordering::Relaxed) {
                                break;
                            }
                            let next_batch = {
                                let Ok(guard) = rx.lock() else {
                                    break;
                                };
                                match guard.as_ref() {
                                    Some(receiver) => receiver.recv().ok(),
                                    None => None,
                                }
                            };
                            let Some(batch) = next_batch else {
                                break;
                            };
                            let batch_len = batch.len();
                            let last_code = batch.last().map(|(ts_code, _)| ts_code.clone());
                            for (ts_code, history) in batch {
                                if let Err(err) = lianghua_model::task::checkpoint() {
                                    abort.store(true, Ordering::Relaxed);
                                    if let Ok(mut err_guard) = first_error.lock() {
                                        if err_guard.is_none() {
                                            *err_guard = Some(err);
                                        }
                                    }
                                    if let Ok(mut rx_guard) = rx.lock() {
                                        rx_guard.take();
                                    }
                                    return;
                                }
                                let Some(rows) = passed_rows_by_stock.get(&ts_code) else {
                                    continue;
                                };
                                let indicators = match calc_increment_inds_from_history(
                                    &worker_dr,
                                    &ts_code,
                                    reports,
                                    inds_cache,
                                    history,
                                    rows.as_slice(),
                                ) {
                                    Ok(indicators) => indicators,
                                    Err(err) => {
                                        abort.store(true, Ordering::Relaxed);
                                        if let Ok(mut err_guard) = first_error.lock() {
                                            if err_guard.is_none() {
                                                *err_guard = Some(err);
                                            }
                                        }
                                        if let Ok(mut rx_guard) = rx.lock() {
                                            rx_guard.take();
                                        }
                                        return;
                                    }
                                };
                                let (Some(first_row), Some(last_row)) = (rows.first(), rows.last())
                                else {
                                    abort.store(true, Ordering::Relaxed);
                                    if let Ok(mut err_guard) = first_error.lock() {
                                        if err_guard.is_none() {
                                            *err_guard =
                                                Some(format!("缺少通过校验的增量行: ts_code={ts_code}"));
                                        }
                                    }
                                    if let Ok(mut rx_guard) = rx.lock() {
                                        rx_guard.take();
                                    }
                                    return;
                                };
                                local_out.push(PreparedStockDownload {
                                    ts_code,
                                    start_date: first_row.trade_date.clone(),
                                    end_date: last_row.trade_date.clone(),
                                    adj_type,
                                    rows: rows.clone(),
                                    indicators,
                                });
                            }
                            let finished =
                                finished_stocks.fetch_add(batch_len, Ordering::Relaxed) + batch_len;
                            emit_progress(
                                progress_cb,
                                "calc_incremental_indicators",
                                finished,
                                total_stocks,
                                last_code,
                                format!(
                                    "增量指标已计算 {finished} / {total_stocks} 只股票，行情尚待提交。"
                                ),
                            );
                        }
                        if !local_out.is_empty() {
                            if let Ok(mut out_guard) = worker_outputs.lock() {
                                out_guard.extend(local_out);
                            }
                        }
                    });
                }

                let stream_dr = stream_dr;
                let mut seen_stocks = HashSet::with_capacity(total_stocks);
                let mut pending_batch = Vec::with_capacity(64);
                producer_result = (|| -> Result<(), String> {
                    stream_tail_rows_with_warmup_need(
                        &stream_dr,
                        adj_type_str,
                        &target_end_dates,
                        warmup_need,
                        inds_cache,
                        |ts_code, row_data| {
                            if abort.load(Ordering::Relaxed) {
                                return Err("stopped".to_string());
                            }
                            lianghua_model::task::checkpoint()?;
                            seen_stocks.insert(ts_code.clone());
                            pending_batch.push((ts_code, Some(row_data)));
                            if pending_batch.len() >= 64 {
                                let batch =
                                    std::mem::replace(&mut pending_batch, Vec::with_capacity(64));
                                if tx.send(batch).is_err() {
                                    return Err("stopped".to_string());
                                }
                            }
                            Ok(())
                        },
                    )?;

                    for ts_code in passed_rows_by_stock.keys() {
                        if seen_stocks.contains(ts_code) {
                            continue;
                        }
                        if abort.load(Ordering::Relaxed) {
                            return Err("stopped".to_string());
                        }
                        lianghua_model::task::checkpoint()?;
                        pending_batch.push((ts_code.clone(), None));
                        if pending_batch.len() >= 64 {
                            let batch =
                                std::mem::replace(&mut pending_batch, Vec::with_capacity(64));
                            if tx.send(batch).is_err() {
                                return Err("stopped".to_string());
                            }
                        }
                    }

                    if !pending_batch.is_empty() && tx.send(pending_batch).is_err() {
                        return Err("stopped".to_string());
                    }
                    Ok(())
                })();
                if producer_result.is_err() {
                    abort.store(true, Ordering::Relaxed);
                }
                drop(tx);
            });

            if let Some(err) = first_error
                .into_inner()
                .map_err(|_| "增量指标计算错误状态锁异常".to_string())?
            {
                return Err(err);
            }
            producer_result?;

            let mut out = worker_outputs
                .into_inner()
                .map_err(|_| "增量指标结果汇总锁异常".to_string())?;
            out.sort_by(|a, b| a.ts_code.cmp(&b.ts_code));

            Ok(out)
        })(
            &pool,
            source_dir,
            adj_type,
            &inds_cache,
            warmup_need,
            &history_end_dates,
            &passed_rows_by_stock,
            progress_cb,
        )?;
        emit_progress(
            progress_cb,
            "calc_incremental_indicators",
            passed_prepared_items.len(),
            passed_rows_by_stock.len(),
            None,
            format!(
                "通过校验股票的整段增量指标计算完成，共 {} 只。",
                passed_prepared_items.len()
            ),
        );
    }

    let passed_write_batches = (|prepared_items : & [PreparedStockDownload]| -> Result < Vec < PendingTradeDateBatch > , String > {
    let mut rows_map = HashMap::<String, Vec<ProBarRow>>::new();
    let mut indicator_map = HashMap::<String, HashMap<String, Vec<Option<f64>>>>::new();

    for item in prepared_items {
        for series in item.indicators.values() {
            if series.len() != item.rows.len() {
                return Err(format!(
                    "按交易日重组写库批次失败: ts_code={} 指标长度与行数不一致",
                    item.ts_code
                ));
            }
        }

        for (row_idx, row) in item.rows.iter().enumerate() {
            rows_map
                .entry(row.trade_date.clone())
                .or_default()
                .push(row.clone());

            let trade_date_indicators = indicator_map.entry(row.trade_date.clone()).or_default();
            for (name, series) in &item.indicators {
                trade_date_indicators
                    .entry(name.clone())
                    .or_default()
                    .push(series[row_idx]);
            }
        }
    }

    let mut trade_dates = rows_map.keys().cloned().collect::<Vec<_>>();
    trade_dates.sort();

    let mut out = Vec::with_capacity(trade_dates.len());
    for trade_date in trade_dates {
        let rows = rows_map.remove(&trade_date).unwrap_or_default();
        let mut indicators = indicator_map.remove(&trade_date).unwrap_or_default();

        let mut order = rows
            .iter()
            .enumerate()
            .map(|(idx, row)| (idx, row.ts_code.clone()))
            .collect::<Vec<_>>();
        order.sort_by(|a, b| a.1.cmp(&b.1));

        let reordered_rows = order
            .iter()
            .map(|(idx, _)| rows[*idx].clone())
            .collect::<Vec<_>>();

        for series in indicators.values_mut() {
            let reordered_series = order
                .iter()
                .map(|(idx, _)| series[*idx])
                .collect::<Vec<_>>();
            *series = reordered_series;
        }

        out.push(PendingTradeDateBatch {
            trade_date,
            rows: reordered_rows,
            indicators,
        });
    }

    Ok(out)
})(&passed_prepared_items)?;
    if passed_write_batches.is_empty() && failed_items.is_empty() {
        return Ok(total);
    }

    let passed_saved_rows = passed_write_batches
        .iter()
        .map(|batch| batch.rows.len())
        .sum::<usize>();
    let write_total = passed_write_batches.len();

    let conn = Connection::open(db_path_str).map_err(|e| format!("数据库连接错误:{e}"))?;
    emit_progress(
        progress_cb,
        "write_db",
        0,
        write_total,
        None,
        format!(
            "增量校验完成，准备写入 {} 个交易日批次，并逐只补救 {} 只断点股票。",
            passed_write_batches.len(),
            failed_items.len()
        ),
    );

    let mut written_steps = 0usize;
    if !failed_ts_codes.is_empty() {
        prepare_stock_repairs(
            &conn,
            &failed_ts_codes,
            adj_type,
            start_date,
            effective_trade_date,
            false,
        )?;
        emit_progress(
            progress_cb,
            "write_db",
            written_steps,
            write_total,
            Some(format!("登记 {} 只断点股票", failed_ts_codes.len())),
            format!(
                "已持久登记 {} 只断点股票待补救，后续逐只拉取并在提交时替换旧行情。",
                failed_ts_codes.len()
            ),
        );
    }

    if !passed_write_batches.is_empty() {
        write_incremental_trade_date_batches(
            &conn,
            &passed_write_batches,
            adj_type,
            &indicator_names,
            |batch| {
                written_steps += 1;
                emit_progress(
                    progress_cb,
                    "write_db",
                    written_steps,
                    write_total,
                    Some(batch.trade_date.clone()),
                    format!(
                        "已提交 {}/{} 个交易日批次，当前交易日 {}。",
                        written_steps, write_total, batch.trade_date
                    ),
                );
            },
        )?;
        total.saved_rows += passed_saved_rows;
    }

    if !failed_items.is_empty() {
        let failed_ts_codes = failed_items
            .iter()
            .map(|(ts_code, _)| ts_code.clone())
            .collect::<Vec<_>>();
        let recovered = recover_pending_stock_repairs(
            &client,
            source_dir,
            &failed_ts_codes,
            start_date,
            effective_trade_date,
            adj_type,
            with_factors,
            config.retry_times,
            &pool,
            &conn,
            progress_cb,
        )?;
        total.saved_rows += recovered.saved_rows;
        total.failed_count += recovered.failed_count;
        total.failed_items.extend(recovered.failed_items);
        total.recovered_stock_count += recovered.recovered_stock_count;
        total
            .recovered_stock_codes
            .extend(recovered.recovered_stock_codes);
    }

    checkpoint_stock_data(&conn)?;
    if total.failed_count > 0 {
        return Err(format!(
            "复权异常股票仍有 {} 只未补回，已停止后续计算；待补救记录和成功写入的数据已保留，可直接再次运行增量更新续跑。失败原因：{}",
            total.failed_count,
            total
                .failed_items
                .iter()
                .take(3)
                .map(|(code, error)| format!("{code}: {error}"))
                .collect::<Vec<_>>()
                .join("；")
        ));
    }
    total.concept_performance_rows += sync_gaini_bx_incremental(conn, source_dir, progress_cb)?;

    emit_progress(
        progress_cb,
        "done",
        total_trade_dates,
        total_trade_dates,
        Some(effective_trade_date.to_string()),
        format!(
            "增量更新完成，共处理 {} 个交易日，写入 {} 行，整段补救 {} 只股票。",
            total_trade_dates,
            total.saved_rows,
            failed_items.len()
        ),
    );

    Ok(total)
}

pub fn download(
    config: &DownloadRuntimeConfig,
    progress_cb: Option<&DownloadProgressCallback<'_>>,
) -> Result<DownloadSummary, String> {
    let effective_trade_date = init_stock_basic_data(config, progress_cb)?;
    let summary = download_after_basic_data(config, effective_trade_date.as_str(), progress_cb)?;
    if config.adj_type == AdjType::Qfq {
        let conn =
            Connection::open(source_db_path(&config.source_dir)).map_err(|e| e.to_string())?;
        maintain_panel_indicators(&conn, &config.source_dir, progress_cb)?;
    }
    Ok(summary)
}

/// Stock phase of a combined download. Finish with
/// `download_indices_after_basic_data` to publish cross-stock indicators only
/// after both stock and index inputs have been committed.
pub fn download_after_basic_data(
    config: &DownloadRuntimeConfig,
    effective_trade_date: &str,
    progress_cb: Option<&DownloadProgressCallback<'_>>,
) -> Result<DownloadSummary, String> {
    let adj_type = config.adj_type;
    let source_dir = config.source_dir.as_str();
    let db_path = source_db_path(source_dir);

    if !Path::new(&db_path).exists() {
        return download_first_all_market_after_basic_data(
            config,
            effective_trade_date,
            progress_cb,
        );
    }

    match load_latest_trade_date(source_dir, adj_type)? {
        Some(_) => {
            download_pending_all_market_after_basic_data(config, effective_trade_date, progress_cb)
        }
        None => {
            download_first_all_market_after_basic_data(config, effective_trade_date, progress_cb)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        fs,
        path::PathBuf,
        time::{SystemTime, UNIX_EPOCH},
    };

    struct TempDir(PathBuf);

    impl TempDir {
        fn new(prefix: &str) -> Self {
            let nanos = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("system time should be after unix epoch")
                .as_nanos();
            Self(std::env::temp_dir().join(format!(
                "lianghua_runner_{prefix}_{}_{nanos}",
                std::process::id()
            )))
        }

        fn path(&self) -> &Path {
            &self.0
        }

        fn str(&self) -> &str {
            self.0.to_str().expect("utf8 path")
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn write_trade_calendar(source_dir: &Path, dates: &[&str]) {
        fs::create_dir_all(source_dir).expect("create temp source dir");
        let mut text = String::from("cal_date\n");
        for date in dates {
            text.push_str(date);
            text.push('\n');
        }
        fs::write(
            trade_calendar_path(source_dir.to_str().expect("utf8 path")),
            text,
        )
        .expect("write trade_calendar.csv");
    }

    fn stock_list_fetch_result(
        basic_row_count: usize,
        snapshot_row_count: usize,
        market_value_row_count: usize,
    ) -> crate::download::StockListFetchResult {
        crate::download::StockListFetchResult {
            rows: Vec::new(),
            basic_row_count,
            snapshot_row_count,
            market_value_row_count,
        }
    }

    #[test]
    fn ths_concept_download_retries_cached_empty_concepts() {
        let directory = TempDir::new("ths-empty-concepts");
        fs::create_dir_all(directory.path()).unwrap();
        fs::write(
            directory.path().join("stock_list.csv"),
            "ts_code,symbol,name\n000001.SZ,000001,平安银行\n600519.SH,600519,贵州茅台\n000002.SZ,000002,万科A\n",
        )
        .unwrap();
        fs::write(
            directory.path().join("stock_concepts.csv"),
            "ts_code,name,concept\n000001.SZ,平安银行,\n600519.SH,贵州茅台,白酒概念\n000002.SZ,万科A,   \n",
        )
        .unwrap();

        let (all_items, missing_items, existing_map) =
            build_missing_ths_concept_items(directory.str()).unwrap();

        assert_eq!(all_items.len(), 3);
        assert_eq!(
            missing_items
                .iter()
                .map(|item| item.ts_code.as_str())
                .collect::<Vec<_>>(),
            vec!["000001.SZ", "000002.SZ"]
        );
        assert_eq!(existing_map.len(), 1);
        assert_eq!(existing_map["600519.SH"].concept, "白酒概念");
    }

    #[test]
    fn panel_refresh_waits_for_indexes_and_preserves_assignment_warmup() {
        let directory = TempDir::new("panel-index-order");
        let dates = (1..=11)
            .map(|day| format!("202501{day:02}"))
            .collect::<Vec<_>>();
        write_trade_calendar(
            directory.path(),
            &dates.iter().map(String::as_str).collect::<Vec<_>>(),
        );
        let source = directory.str();
        fs::write(
            stock_list_path(source),
            "ts_code,list_date\n000001.SZ,20250101\n",
        )
        .unwrap();
        fs::write(
            crate::data::ind_toml_path(source),
            r#"version=1
[[ind]]
name="TEST_BASE"
scope="market"
expr="CS_MEAN(PCT_CHG-I)"
prec=6
[[ind]]
name="TEST_MA"
scope="market"
expr="X := MA(TEST_BASE,5)"
prec=6
"#,
        )
        .unwrap();
        init_stock_data_db(source_db_path(source).to_str().unwrap()).unwrap();
        let conn = Connection::open(source_db_path(source)).unwrap();
        for (day, date) in dates.iter().take(10).enumerate() {
            conn.execute("INSERT INTO stock_data(ts_code,trade_date,adj_type,pct_chg) VALUES ('000001.SZ',?,'qfq',?),('000001.SH',?,'ind',0)", duckdb::params![date, day + 1, date]).unwrap();
        }
        assert_eq!(
            crate::data::panel::refresh(&conn, source, false).unwrap(),
            10
        );
        let mut row = ProBarRow {
            ts_code: "000001.SZ".into(),
            trade_date: dates[10].clone(),
            open: 10.,
            high: 11.,
            low: 9.,
            close: 11.,
            pre_close: 10.,
            change: 1.,
            pct_chg: 11.,
            vol: 100.,
            amount: 1000.,
            turnover_rate: Some(1.),
            volume_ratio: None,
            moneyflow: None,
        };
        crate::data::download_data::insert_pro_bar_rows(
            &conn,
            AdjType::Qfq,
            std::slice::from_ref(&row),
        )
        .unwrap();
        drop(conn);

        let config = DownloadRuntimeConfig {
            source_dir: source.into(),
            adj_type: AdjType::Qfq,
            token: String::new(),
            start_date: dates[0].clone(),
            end_date: dates[10].clone(),
            threads: 1,
            retry_times: 0,
            limit_calls_per_min: 1,
            include_turnover: true,
            allow_stale_stock_list: false,
        };
        // The combined stock phase must not publish a result while today's
        // index quote is still missing, even when no stock download is needed.
        download_after_basic_data(&config, &dates[10], None).unwrap();
        let conn = Connection::open(source_db_path(source)).unwrap();
        assert_eq!(
            conn.query_row(
                "SELECT max(trade_date) FROM indicator_panel_sessions",
                [],
                |r| r.get::<_, String>(0)
            )
            .unwrap(),
            dates[9]
        );
        row.ts_code = "000001.SH".into();
        row.pct_chg = 0.;
        let mut index = PreparedStockDownload {
            ts_code: row.ts_code.clone(),
            start_date: row.trade_date.clone(),
            end_date: row.trade_date.clone(),
            adj_type: AdjType::Ind,
            rows: vec![row],
            indicators: HashMap::new(),
        };
        write_prepared_stock_batch(&conn, std::slice::from_ref(&index), false).unwrap();
        for code in INDEX_TS_CODES.iter().filter(|code| **code != "000001.SH") {
            conn.execute(
                "INSERT INTO stock_data(ts_code,trade_date,adj_type,pct_chg) SELECT ?,trade_date,adj_type,pct_chg FROM stock_data WHERE ts_code='000001.SH' AND adj_type='ind'",
                [code],
            ).unwrap();
        }
        drop(conn);
        // No network requests: all indexes are now current, but the final phase
        // must still consume the dirty range left by the stock/index writes.
        download_indices_after_basic_data(&config, &dates[10], None).unwrap();
        let reader = DataReader::new(source).unwrap();
        let values = reader
            .load_one_tail_rows("000001.SZ", "qfq", &dates[10], 1)
            .unwrap();
        assert_eq!(values.cols["TEST_BASE"], vec![Some(11.)]);
        assert_eq!(values.cols["TEST_MA"], vec![Some(9.)]);
        drop(reader);

        // Historical replacements, including adjustment repairs, must not turn
        // ordinary daily maintenance into a replay. Rebuild is explicit.
        let conn = Connection::open(source_db_path(source)).unwrap();
        let repaired_rows = dates
            .iter()
            .enumerate()
            .map(|(day, date)| {
                let mut row = index.rows[0].clone();
                row.ts_code = "000001.SZ".into();
                row.trade_date = date.clone();
                row.pct_chg = (day + 1) as f64;
                row.open *= 0.5;
                row.high *= 0.5;
                row.low *= 0.5;
                row.close *= 0.5;
                row
            })
            .collect();
        let repaired_stock = PreparedStockDownload {
            ts_code: "000001.SZ".into(),
            start_date: dates[0].clone(),
            end_date: dates[10].clone(),
            adj_type: AdjType::Qfq,
            rows: repaired_rows,
            indicators: HashMap::new(),
        };
        write_prepared_stock_batch(&conn, &[repaired_stock], false).unwrap();
        assert_eq!(
            crate::data::panel::refresh_new_dates_with_progress(&conn, source, None).unwrap(),
            0
        );
        index.start_date = dates[9].clone();
        index.end_date = dates[9].clone();
        index.rows[0].trade_date = dates[9].clone();
        index.rows[0].pct_chg = 5.;
        write_prepared_stock_batch(&conn, std::slice::from_ref(&index), false).unwrap();
        let requested = vec!["TEST_BASE".into(), "TEST_MA".into()];
        assert!(
            !crate::data::panel::load_values(&conn, source, &requested, &[], &dates[9], &dates[10])
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            crate::data::panel::refresh(&conn, source, false).unwrap(),
            0
        );
        drop(conn);
        download_indices_after_basic_data(&config, &dates[10], None).unwrap();
        let reader = DataReader::new(source).unwrap();
        let repaired = reader
            .load_one_tail_rows("000001.SZ", "qfq", &dates[10], 1)
            .unwrap();
        assert_eq!(repaired.cols["TEST_MA"], vec![Some(9.)]);
        drop(reader);
        let conn = Connection::open(source_db_path(source)).unwrap();
        crate::data::panel::invalidate(&conn, &dates[0]).unwrap();
        assert!(crate::data::panel::refresh_new_dates_with_progress(&conn, source, None).is_err());
        assert_eq!(
            conn.query_row(
                "SELECT max(trade_date) FROM indicator_panel_sessions",
                [],
                |r| r.get::<_, String>(0)
            )
            .unwrap(),
            dates[10]
        );
        crate::data::panel::refresh(&conn, source, true).unwrap();
        drop(conn);
        let reader = DataReader::new(source).unwrap();
        let rebuilt = reader
            .load_one_tail_rows("000001.SZ", "qfq", &dates[10], 1)
            .unwrap();
        assert_eq!(rebuilt.cols["TEST_MA"], vec![Some(8.)]);
    }

    #[test]
    fn trade_calendar_needs_refresh_checks_coverage_and_year_end_cutoffs() {
        assert_eq!(trade_calendar_refresh_cutoff("20261231"), "20261231");
        assert_eq!(trade_calendar_refresh_cutoff("20221231"), "20221230");
        assert_eq!(trade_calendar_refresh_cutoff("20231231"), "20231229");

        let source_dir = TempDir::new("calendar_refresh");
        // Missing file requires refresh.
        assert!(trade_calendar_needs_refresh(source_dir.str(), "20220101", "20261231").unwrap());

        // Empty file requires refresh.
        write_trade_calendar(source_dir.path(), &[]);
        assert!(trade_calendar_needs_refresh(source_dir.str(), "20220101", "20261231").unwrap());

        // Weekend year-end (20221231 -> 20221230): stale when stopping before cutoff, fresh when covering it.
        write_trade_calendar(source_dir.path(), &["20221229"]);
        assert!(trade_calendar_needs_refresh(source_dir.str(), "20220101", "20221231").unwrap());
        write_trade_calendar(source_dir.path(), &["20221229", "20221230"]);
        assert!(!trade_calendar_needs_refresh(source_dir.str(), "20220101", "20221231").unwrap());

        // Earlier requested history start triggers refresh even when year-end is covered.
        write_trade_calendar(source_dir.path(), &["20210104", "20261231"]);
        assert!(!trade_calendar_needs_refresh(source_dir.str(), "20220101", "20261231").unwrap());
        assert!(trade_calendar_needs_refresh(source_dir.str(), "20100101", "20261231").unwrap());
    }

    #[test]
    fn clock_effective_trade_date_uses_previous_trade_day_before_close() {
        let trade_dates = vec!["20260512".to_string(), "20260513".to_string()];
        let (effective_trade_date, needs_today_probe) =
            resolve_clock_effective_trade_date(&trade_dates, "20260513", 1559).expect("resolve");

        assert_eq!(effective_trade_date, "20260512");
        assert!(!needs_today_probe);
    }

    #[test]
    fn clock_effective_trade_date_marks_today_after_close_for_probe() {
        let trade_dates = vec!["20260512".to_string(), "20260513".to_string()];
        let (effective_trade_date, needs_today_probe) =
            resolve_clock_effective_trade_date(&trade_dates, "20260513", 1600).expect("resolve");

        assert_eq!(effective_trade_date, "20260513");
        assert!(needs_today_probe);
    }

    #[test]
    fn stock_list_snapshot_requires_usable_market_value_coverage() {
        assert!(stock_list_market_value_snapshot_is_usable(
            &stock_list_fetch_result(5000, 4200, 4100)
        ));
        assert!(!stock_list_market_value_snapshot_is_usable(
            &stock_list_fetch_result(5000, 4200, 20)
        ));
        assert!(!stock_list_market_value_snapshot_is_usable(
            &stock_list_fetch_result(5000, 20, 20)
        ));
    }

    #[test]
    fn stock_download_tasks_clamp_to_list_date_and_skip_unlisted() {
        let ts_codes = vec![
            "000001.SZ".to_string(),
            "000003.SZ".to_string(),
            "000004.SZ".to_string(),
            "301999.SZ".to_string(),
            "302000.SZ".to_string(),
        ];
        let list_dates = HashMap::from([
            ("000001.SZ".to_string(), "19910403".to_string()),
            ("000003.SZ".to_string(), "19910703".to_string()),
            ("000004.SZ".to_string(), "19910114".to_string()),
            ("301999.SZ".to_string(), "20250115".to_string()),
            ("302000.SZ".to_string(), "20250201".to_string()),
        ]);
        let delist_dates = HashMap::from([
            ("000003.SZ".to_string(), "20020614".to_string()),
            ("000004.SZ".to_string(), "20240801".to_string()),
        ]);

        let tasks = build_download_task_with_list_dates(
            &ts_codes,
            "20240101",
            "20250131",
            AdjType::Qfq,
            true,
            &list_dates,
            &delist_dates,
        );

        assert_eq!(tasks.len(), 3);
        assert_eq!(tasks[0].ts_code, "000001.SZ");
        assert_eq!(tasks[0].start_date, "20240101");
        assert_eq!(tasks[1].ts_code, "000004.SZ");
        assert_eq!(tasks[1].start_date, "20240101");
        assert_eq!(tasks[2].ts_code, "301999.SZ");
        assert_eq!(tasks[2].start_date, "20250115");
    }

    #[test]
    fn pending_repair_keeps_coverage_and_respects_listing_without_discarding_history() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch("CREATE TABLE stock_data(ts_code VARCHAR, adj_type VARCHAR, trade_date VARCHAR); CREATE TABLE pending_stock_repair(ts_code VARCHAR, start_date VARCHAR, end_date VARCHAR); INSERT INTO pending_stock_repair VALUES ('920726.BJ','20100101','20261030')").unwrap();
        let codes = vec!["920726.BJ".to_string()];
        let dates = HashMap::from([("920726.BJ".to_string(), "20210527".to_string())]);
        let delist_dates = HashMap::new();
        let mut tasks = build_download_task_with_list_dates(
            &codes,
            "20100101",
            "20261031",
            AdjType::Qfq,
            true,
            &dates,
            &delist_dates,
        );
        apply_pending_stock_repairs(&conn, &mut tasks).unwrap();
        assert_eq!(tasks[0].start_date, "20100101");
        assert_eq!(tasks[0].end_date, "20261031");
        assert_eq!(tasks[0].fetch_start_date.as_deref(), Some("20210527"));
        conn.execute_batch("INSERT INTO stock_data VALUES ('920726.BJ','qfq','20160930')")
            .unwrap();
        let mut tasks = build_download_task_with_list_dates(
            &codes,
            "20100101",
            "20261030",
            AdjType::Qfq,
            true,
            &dates,
            &delist_dates,
        );
        apply_pending_stock_repairs(&conn, &mut tasks).unwrap();
        assert_eq!(tasks[0].fetch_start_date, None);
    }

    #[test]
    fn incremental_daily_commit_survives_later_stock_repair_failure() {
        let source_dir = TempDir::new("incremental_repair_transaction_boundaries");
        fs::create_dir_all(source_dir.path()).expect("create temp source dir");
        let db_path = source_dir.path().join("stock_data.db");
        init_stock_data_db(db_path.to_str().expect("utf8 db path")).expect("init stock db");
        let conn = Connection::open(&db_path).expect("open stock db");
        conn.execute_batch(
            r#"
            INSERT INTO stock_data (
                ts_code, trade_date, adj_type, open, high, low, close, pre_close,
                change, pct_chg, vol, amount, tor
            ) VALUES
                ('000001.SZ', '20260102', 'qfq', 10, 11, 9, 10.5, 10, 0.5, 5, 1000, 10000, 1.2),
                ('000001.SZ', '20260105', 'qfq', 11, 12, 10, 11.5, 10.5, 1, 9.5, 1100, 11000, 1.3),
                ('000001.SZ', '20260102', 'hfq', 20, 21, 19, 20.5, 20, 0.5, 2.5, 1000, 10000, 1.2),
                ('000002.SZ', '20260105', 'qfq', 30, 31, 29, 30.5, 30, 0.5, 1.7, 1200, 12000, 1.4);
            "#,
        )
        .expect("seed stock rows");

        prepare_stock_repairs(
            &conn,
            &HashSet::from(["000001.SZ".to_string()]),
            AdjType::Qfq,
            "20260102",
            "20260106",
            false,
        )
        .expect("persist repair plan before any stock is replaced");
        assert_eq!(load_pending_stock_repairs(&conn).unwrap().len(), 1);
        let retained: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM stock_data WHERE ts_code='000001.SZ' AND adj_type='qfq'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(retained, 2);

        prepare_stock_repairs(
            &conn,
            &HashSet::from(["000001.SZ".to_string()]),
            AdjType::Qfq,
            "20260102",
            "20260106",
            true,
        )
        .expect("register chip repair for the stock being repaired");
        assert_eq!(
            crate::data::download_state::load_pending_chip_repairs(&conn).unwrap(),
            vec!["000001.SZ"]
        );

        let pending = load_pending_stock_repairs(&conn).expect("persist pending repair plan");
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].start_date, "20260102");
        assert_eq!(pending[0].end_date, "20260106");
        let source_path = source_dir.str();
        let concept_db = crate::data::concept_performance_db_path(source_path);
        crate::data::concept_performance_data::init_concept_performance_db(&concept_db).unwrap();
        let concept_conn = Connection::open(&concept_db).unwrap();
        concept_conn
            .execute(
                "INSERT INTO concept_performance VALUES ('20260106', 'industry', '旧行业数据', 1)",
                [],
            )
            .unwrap();
        rebuild_concept_performance_range(source_path, "20260102", "20260106").expect_err(
            "pending repair must block industry computation before changing the derived db",
        );
        let retained: i64 = concept_conn
            .query_row(
                "SELECT COUNT(*) FROM concept_performance WHERE concept = '旧行业数据'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(retained, 1);

        let broken_qfq_rows = conn
            .query_row(
                "SELECT COUNT(*) FROM stock_data WHERE ts_code = '000001.SZ' AND adj_type = 'qfq'",
                [],
                |row| row.get::<_, i64>(0),
            )
            .expect("count broken qfq rows");
        let preserved_hfq_rows = conn
            .query_row(
                "SELECT COUNT(*) FROM stock_data WHERE ts_code = '000001.SZ' AND adj_type = 'hfq'",
                [],
                |row| row.get::<_, i64>(0),
            )
            .expect("count preserved hfq rows");
        // 旧行情保留到修复写入事务，失败时不丢数据；计划本身阻断派生计算。
        assert_eq!(broken_qfq_rows, 2);
        assert_eq!(preserved_hfq_rows, 1);

        let daily_batch = PendingTradeDateBatch {
            trade_date: "20260106".to_string(),
            rows: vec![ProBarRow {
                ts_code: "000002.SZ".to_string(),
                trade_date: "20260106".to_string(),
                open: 30.5,
                high: 32.0,
                low: 30.0,
                close: 31.5,
                pre_close: 30.5,
                change: 1.0,
                pct_chg: 3.28,
                vol: 1300.0,
                amount: 13000.0,
                turnover_rate: Some(1.5),
                volume_ratio: None,
                moneyflow: None,
            }],
            indicators: HashMap::new(),
        };
        let mut committed_batches = 0;
        write_incremental_trade_date_batches(
            &conn,
            std::slice::from_ref(&daily_batch),
            AdjType::Qfq,
            &[],
            |_| {
                // 若回调仍位于写入事务内，BEGIN 会因嵌套事务而失败。
                conn.execute_batch("BEGIN TRANSACTION; ROLLBACK;")
                    .expect("completion callback must run after commit");
                committed_batches += 1;
            },
        )
        .expect("commit daily increment");
        assert_eq!(committed_batches, 1);

        let invalid_daily_batch = PendingTradeDateBatch {
            trade_date: daily_batch.trade_date.clone(),
            rows: daily_batch.rows.clone(),
            indicators: HashMap::from([("MA5".to_string(), Vec::new())]),
        };
        write_incremental_trade_date_batches(
            &conn,
            &[daily_batch, invalid_daily_batch],
            AdjType::Qfq,
            &[],
            |_| committed_batches += 1,
        )
        .expect_err("failed transaction must not report completed batches");
        assert_eq!(committed_batches, 1);

        let invalid_repair = PreparedStockDownload {
            ts_code: "000001.SZ".to_string(),
            start_date: "20260102".to_string(),
            end_date: "20260106".to_string(),
            adj_type: AdjType::Qfq,
            rows: vec![ProBarRow {
                ts_code: "000001.SZ".to_string(),
                trade_date: "20260102".to_string(),
                open: 10.0,
                high: 11.0,
                low: 9.0,
                close: 10.5,
                pre_close: 10.0,
                change: 0.5,
                pct_chg: 5.0,
                vol: 1000.0,
                amount: 10000.0,
                turnover_rate: Some(1.2),
                volume_ratio: None,
                moneyflow: None,
            }],
            indicators: HashMap::from([("MA5".to_string(), Vec::new())]),
        };
        let mut valid_repair = invalid_repair.clone();
        valid_repair.indicators.clear();
        write_prepared_stock_batch(&conn, &[invalid_repair], true)
            .expect_err("repair write should fail independently");
        let pending_table_count: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM information_schema.tables WHERE table_name = 'pending_chip_repair'",
                [],
                |row| row.get(0),
            )
            .expect("check pending repair rollback");
        // 登记修复时已记账；后续写入失败不能丢掉这条修复记录。
        assert_eq!(pending_table_count, 1);
        assert_eq!(
            crate::data::download_state::load_pending_chip_repairs(&conn).unwrap(),
            vec!["000001.SZ"]
        );

        let committed_daily_rows = conn
            .query_row(
                "SELECT COUNT(*) FROM stock_data WHERE ts_code = '000002.SZ' AND trade_date = '20260106' AND adj_type = 'qfq'",
                [],
                |row| row.get::<_, i64>(0),
            )
            .expect("count committed daily rows");
        let broken_stock_rows = conn
            .query_row(
                "SELECT COUNT(*) FROM stock_data WHERE ts_code = '000001.SZ' AND adj_type = 'qfq'",
                [],
                |row| row.get::<_, i64>(0),
            )
            .expect("count failed repair rows");
        assert_eq!(committed_daily_rows, 1);
        assert_eq!(broken_stock_rows, 2);

        assert!(
            crate::data::download_state::ensure_stock_data_ready_for_derived(source_path).is_err()
        );
        drop(conn);
        let conn = Connection::open(&db_path).unwrap();
        assert_eq!(load_pending_stock_repairs(&conn).unwrap().len(), 1);
        let mut partial_repair = valid_repair.clone();
        partial_repair.start_date = "20260105".to_string();
        partial_repair.rows[0].trade_date = "20260105".to_string();
        write_prepared_stock_batch(&conn, &[partial_repair], false).unwrap();
        assert_eq!(load_pending_stock_repairs(&conn).unwrap().len(), 1);
        assert!(
            crate::data::download_state::ensure_stock_data_ready_for_derived(source_path).is_err()
        );

        write_prepared_stock_batch(&conn, &[valid_repair], true)
            .expect("commit stock repair and pending marker");
        let pending_code: String = conn
            .query_row("SELECT ts_code FROM pending_chip_repair", [], |row| {
                row.get(0)
            })
            .expect("read pending repair marker");
        assert_eq!(pending_code, "000001.SZ");
        assert!(load_pending_stock_repairs(&conn).unwrap().is_empty());
        checkpoint_stock_data(&conn).unwrap();
        crate::data::download_state::ensure_stock_data_ready_for_derived(source_path)
            .expect("full repair unblocks computation");
        fs::write(source_dir.path().join("stock_list.csv"), "ts_code,symbol,name,area,industry,list_date,trade_date,total_share,float_share,total_mv\n000001.SZ,1,A,,X,19900101,20260106,1,1,100\n000002.SZ,2,B,,X,19900101,20260106,1,1,100\n").unwrap();
        let source_rows: i64 = conn
            .query_row("SELECT COUNT(*) FROM stock_data", [], |row| row.get(0))
            .unwrap();
        assert!(sync_gaini_bx_range(conn, source_path, "20260102", "20260106", None).unwrap() > 0);
        let conn = Connection::open(&db_path).unwrap();
        assert_eq!(
            conn.query_row("SELECT COUNT(*) FROM stock_data", [], |row| row
                .get::<_, i64>(0))
                .unwrap(),
            source_rows
        );
    }

    #[test]
    fn stock_batch_failure_rolls_back_rows_and_indicator_columns() {
        let source_dir = TempDir::new("stock_batch_rollback");
        fs::create_dir_all(source_dir.path()).expect("create temp source dir");
        let db_path = source_dir.path().join("stock_data.db");
        init_stock_data_db(db_path.to_str().expect("utf8 db path")).expect("init stock db");
        let conn = Connection::open(&db_path).expect("open stock db");
        conn.execute(
            r#"
            INSERT INTO stock_data (
                ts_code, trade_date, adj_type, open, high, low, close, pre_close,
                change, pct_chg, vol, amount, tor
            ) VALUES (
                '000001.SZ', '20260105', 'qfq', 10, 11, 9, 10.5, 10,
                0.5, 5, 1000, 10000, 1.2
            )
            "#,
            [],
        )
        .expect("seed stock row");

        let prepared = PreparedStockDownload {
            ts_code: "000001.SZ".to_string(),
            start_date: "20260105".to_string(),
            end_date: "20260105".to_string(),
            adj_type: AdjType::Qfq,
            rows: vec![ProBarRow {
                ts_code: "000001.SZ".to_string(),
                trade_date: "20260105".to_string(),
                open: 20.0,
                high: 21.0,
                low: 19.0,
                close: 20.5,
                pre_close: 20.0,
                change: 0.5,
                pct_chg: 2.5,
                vol: 2000.0,
                amount: 20000.0,
                turnover_rate: Some(2.0),
                volume_ratio: None,
                moneyflow: None,
            }],
            indicators: HashMap::from([("MA5".to_string(), Vec::new())]),
        };

        let mut valid = prepared.clone();
        valid.indicators.clear();
        assert!(write_prepared_stock_batch(&conn, &[prepared], false).is_err());

        let close = conn
            .query_row(
                "SELECT CAST(close AS DOUBLE) FROM stock_data WHERE ts_code = '000001.SZ' AND trade_date = '20260105' AND adj_type = 'qfq'",
                [],
                |row| row.get::<_, f64>(0),
            )
            .expect("read preserved close");
        assert_eq!(close, 10.5);

        let ma5_columns = conn
            .query_row(
                "SELECT COUNT(*) FROM information_schema.columns WHERE table_name = 'stock_data' AND column_name = 'MA5'",
                [],
                |row| row.get::<_, i64>(0),
            )
            .expect("count MA5 columns");
        assert_eq!(ma5_columns, 0);
        assert!(
            crate::data::download_state::load_pending_chip_repairs(&conn)
                .unwrap()
                .is_empty()
        );
        conn.execute_batch("INSERT INTO stock_data(ts_code, trade_date, adj_type, close) VALUES ('000001.SZ','20260109','qfq',10)").unwrap();
        write_prepared_stock_batch(&conn, &[valid], false).unwrap();
        assert_eq!(
            crate::data::download_state::load_pending_chip_repairs(&conn).unwrap(),
            vec!["000001.SZ"]
        );
    }
}
