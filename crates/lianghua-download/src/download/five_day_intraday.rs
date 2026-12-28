use std::{
    collections::HashMap,
    sync::{
        Mutex, OnceLock,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

pub use lianghua_provider::crawler::five_day_intraday::FiveDaySourceStatus;
use lianghua_provider::crawler::five_day_intraday::{
    FiveDayBatchConfig, FiveDayIntradayData, FiveDayIntradaySource,
    fetch_five_day_intraday_batch_with_status,
};

use crate::{
    data::{
        five_day_fields::{eval_five_day_indicators, load_five_day_indicator_defs},
        five_day_intraday_data::{
            checkpoint_five_day_intraday, open_five_day_intraday_db,
            replace_five_day_intraday_batch_precomputed,
        },
        load_stock_list, load_trade_date_list,
    },
    download::runner::{DownloadProgress, DownloadProgressCallback},
};

static LATEST_FIVE_DAY_SOURCE_STATUSES: OnceLock<Mutex<Vec<FiveDaySourceStatus>>> = OnceLock::new();

fn update_five_day_source_statuses(statuses: Vec<FiveDaySourceStatus>) {
    if let Ok(mut guard) = LATEST_FIVE_DAY_SOURCE_STATUSES
        .get_or_init(|| Mutex::new(Vec::new()))
        .lock()
    {
        *guard = statuses;
    }
}

pub fn latest_five_day_source_statuses() -> Vec<FiveDaySourceStatus> {
    LATEST_FIVE_DAY_SOURCE_STATUSES
        .get_or_init(|| Mutex::new(Vec::new()))
        .lock()
        .map(|guard| guard.clone())
        .unwrap_or_default()
}

#[derive(Debug, Clone)]
pub struct FiveDayIntradayDownloadConfig {
    pub source_dir: String,
    pub workers_per_source: usize,
    pub min_interval_ms: u64,
    pub cooldown_secs: u64,
    pub include_tonghuashun: bool,
}

impl Default for FiveDayIntradayDownloadConfig {
    fn default() -> Self {
        Self {
            source_dir: String::new(),
            workers_per_source: 4,
            min_interval_ms: 60,
            cooldown_secs: 20,
            include_tonghuashun: false,
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct FiveDayIntradayDownloadSummary {
    pub total_stocks: usize,
    pub succeeded_stocks: usize,
    pub failed_stocks: usize,
    pub saved_bars: usize,
    pub saved_ind_rows: usize,
    pub succeeded_by_source: HashMap<FiveDayIntradaySource, usize>,
    pub failed_items: Vec<String>,
}

fn emit_progress(
    progress_cb: Option<&DownloadProgressCallback<'_>>,
    phase: &str,
    finished: usize,
    total: usize,
    current_label: Option<String>,
    message: String,
) {
    if let Some(cb) = progress_cb {
        cb(DownloadProgress {
            phase: phase.to_string(),
            finished,
            total,
            current_label,
            message,
        });
    }
}

pub fn download_five_day_intraday(
    config: &FiveDayIntradayDownloadConfig,
    progress_cb: Option<&DownloadProgressCallback<'_>>,
) -> Result<FiveDayIntradayDownloadSummary, String> {
    let stock_rows = load_stock_list(config.source_dir.as_str())?;
    let mut ts_codes: Vec<String> = stock_rows
        .into_iter()
        .filter_map(|row| row.into_iter().next())
        .map(|code| code.trim().to_string())
        .filter(|code| !code.is_empty())
        .collect();
    ts_codes.sort();
    ts_codes.dedup();
    if ts_codes.is_empty() {
        return Err("未在 stock_list.csv 中读取到股票列表，请先下载主行情数据。".to_string());
    }

    let mut sources = vec![
        FiveDayIntradaySource::Eastmoney,
        FiveDayIntradaySource::Tencent,
        FiveDayIntradaySource::Sina,
        FiveDayIntradaySource::Wscn,
    ];
    let trade_dates = if config.include_tonghuashun {
        sources.push(FiveDayIntradaySource::Tonghuashun);
        load_trade_date_list(config.source_dir.as_str()).ok()
    } else {
        None
    };

    update_five_day_source_statuses(
        sources
            .iter()
            .map(|s| FiveDaySourceStatus {
                source: s.key(),
                state: "waiting",
                succeeded: 0,
                errors: 0,
            })
            .collect(),
    );

    let batch_config = FiveDayBatchConfig {
        sources,
        workers_per_source: config.workers_per_source.max(1),
        min_interval: Duration::from_millis(config.min_interval_ms.max(10)),
        cooldown_on_throttle: Duration::from_secs(config.cooldown_secs.max(1)),
        timeout: Duration::from_secs(10),
        trade_dates,
    };

    let conn = Mutex::new(open_five_day_intraday_db(config.source_dir.as_str())?);
    let five_day_ind_defs = load_five_day_indicator_defs(config.source_dir.as_str());
    let ind_def_count = five_day_ind_defs.len();

    let total = ts_codes.len();
    emit_progress(
        progress_cb,
        "download_five_day_intraday",
        0,
        total,
        None,
        if ind_def_count > 0 {
            format!(
                "开始多源并发下载五日分钟走势并边下边算 {ind_def_count} 项五日指标，共 {total} 只股票"
            )
        } else {
            format!("开始多源并发下载五日分钟走势，共 {total} 只股票")
        },
    );

    let buffer: Mutex<Vec<(FiveDayIntradayData, Vec<(String, f64)>)>> =
        Mutex::new(Vec::with_capacity(64));
    let failed_items: Mutex<Vec<String>> = Mutex::new(Vec::new());
    let write_error: Mutex<Option<String>> = Mutex::new(None);
    let saved_bars = AtomicUsize::new(0);
    let saved_ind_rows = AtomicUsize::new(0);
    let computed_ind_stocks = AtomicUsize::new(0);
    let processed = AtomicUsize::new(0);

    let batch_summary =
        fetch_five_day_intraday_batch_with_status(&ts_codes, &batch_config, |res, statuses| {
            update_five_day_source_statuses(statuses);
            let done = processed.fetch_add(1, Ordering::Relaxed) + 1;
            let current_code = match res {
                Ok(data) => {
                    let code = data.ts_code.clone();
                    // 在下载工作线程内无锁并发计算五日指标，充分利用空闲 CPU 且不阻塞写库锁。
                    let ind_values = if five_day_ind_defs.is_empty() {
                        Vec::new()
                    } else {
                        let vals = eval_five_day_indicators(&data, &five_day_ind_defs);
                        if !vals.is_empty() {
                            computed_ind_stocks.fetch_add(1, Ordering::Relaxed);
                        }
                        vals
                    };
                    let flush_batch = {
                        let mut buf = buffer.lock().unwrap();
                        buf.push((data, ind_values));
                        if buf.len() >= 64 {
                            Some(std::mem::take(&mut *buf))
                        } else {
                            None
                        }
                    };
                    if let Some(batch) = flush_batch {
                        let mut guard = conn.lock().unwrap();
                        match replace_five_day_intraday_batch_precomputed(&mut guard, &batch) {
                            Ok((bars, inds)) => {
                                saved_bars.fetch_add(bars, Ordering::Relaxed);
                                saved_ind_rows.fetch_add(inds, Ordering::Relaxed);
                            }
                            Err(err) => {
                                let mut err_slot = write_error.lock().unwrap();
                                if err_slot.is_none() {
                                    *err_slot = Some(err);
                                }
                            }
                        }
                    }
                    code
                }
                Err((code, err)) => {
                    let mut failed = failed_items.lock().unwrap();
                    if failed.len() < 100 {
                        failed.push(format!("{code}: {err}"));
                    }
                    code
                }
            };

            if done % 20 == 0 || done == total {
                let bars_now = saved_bars.load(Ordering::Relaxed);
                let inds_now = saved_ind_rows.load(Ordering::Relaxed);
                let computed_now = computed_ind_stocks.load(Ordering::Relaxed);
                let msg = if ind_def_count > 0 {
                    format!(
                        "五日分钟下载并计算指标：{done}/{total}，已算 {computed_now} 只、已写入 {bars_now} 条分钟 / {inds_now} 条指标"
                    )
                } else {
                    format!("五日分钟下载中：{done}/{total}，已写入 {bars_now} 条分钟记录")
                };
                emit_progress(
                    progress_cb,
                    "download_five_day_intraday",
                    done,
                    total,
                    Some(current_code),
                    msg,
                );
            }
        });

    emit_progress(
        progress_cb,
        "checkpoint_five_day_intraday",
        0,
        1,
        None,
        "正在写入剩余五日分钟与指标并整理数据库...".to_string(),
    );

    {
        let remaining = std::mem::take(&mut *buffer.lock().unwrap());
        let mut guard = conn.lock().unwrap();
        if !remaining.is_empty() {
            let (bars, inds) = replace_five_day_intraday_batch_precomputed(&mut guard, &remaining)?;
            saved_bars.fetch_add(bars, Ordering::Relaxed);
            saved_ind_rows.fetch_add(inds, Ordering::Relaxed);
        }
        checkpoint_five_day_intraday(&guard)?;
    }

    if let Some(err) = write_error.into_inner().unwrap() {
        return Err(err);
    }

    let total_bars = saved_bars.load(Ordering::Relaxed);
    let total_inds = saved_ind_rows.load(Ordering::Relaxed);
    emit_progress(
        progress_cb,
        "five_day_intraday_done",
        total,
        total,
        None,
        if ind_def_count > 0 {
            format!(
                "五日分钟下载与指标计算完成：成功 {}/{} 只，写入 {} 条分钟、{} 条指标",
                batch_summary.succeeded, total, total_bars, total_inds
            )
        } else {
            format!(
                "五日分钟下载完成：成功 {}/{} 只，写入 {} 条分钟记录",
                batch_summary.succeeded, total, total_bars
            )
        },
    );

    Ok(FiveDayIntradayDownloadSummary {
        total_stocks: total,
        succeeded_stocks: batch_summary.succeeded,
        failed_stocks: batch_summary.failed,
        saved_bars: total_bars,
        saved_ind_rows: total_inds,
        succeeded_by_source: batch_summary.succeeded_by_source,
        failed_items: failed_items.into_inner().unwrap(),
    })
}
