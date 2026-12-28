use std::{
    collections::HashMap,
    sync::{
        Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use lianghua_provider::crawler::five_day_intraday::{
    FiveDayBatchConfig, FiveDayIntradayData, FiveDayIntradaySource, fetch_five_day_intraday_batch,
};

use crate::{
    data::{
        five_day_fields::load_five_day_indicator_defs,
        five_day_intraday_data::{
            checkpoint_five_day_intraday, open_five_day_intraday_db,
            replace_five_day_intraday_batch_with_inds,
        },
        load_stock_list, load_trade_date_list,
    },
    download::runner::{DownloadProgress, DownloadProgressCallback},
};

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

    let batch_config = FiveDayBatchConfig {
        sources,
        workers_per_source: config.workers_per_source.max(1),
        min_interval: Duration::from_millis(config.min_interval_ms.max(10)),
        cooldown_on_throttle: Duration::from_secs(config.cooldown_secs.max(1)),
        timeout: Duration::from_secs(10),
        trade_dates,
    };

    let total = ts_codes.len();
    emit_progress(
        progress_cb,
        "download_five_day_intraday",
        0,
        total,
        None,
        format!("开始多源并发下载五日分钟走势，共 {total} 只股票"),
    );

    let conn = Mutex::new(open_five_day_intraday_db(config.source_dir.as_str())?);
    let five_day_ind_defs = load_five_day_indicator_defs(config.source_dir.as_str());
    let buffer: Mutex<Vec<FiveDayIntradayData>> = Mutex::new(Vec::with_capacity(64));
    let failed_items: Mutex<Vec<String>> = Mutex::new(Vec::new());
    let write_error: Mutex<Option<String>> = Mutex::new(None);
    let saved_bars = AtomicUsize::new(0);
    let processed = AtomicUsize::new(0);

    let batch_summary = fetch_five_day_intraday_batch(&ts_codes, &batch_config, |res| {
        let done = processed.fetch_add(1, Ordering::Relaxed) + 1;
        let current_code = match res {
            Ok(data) => {
                let code = data.ts_code.clone();
                let flush_batch = {
                    let mut buf = buffer.lock().unwrap();
                    buf.push(data);
                    if buf.len() >= 64 {
                        Some(std::mem::take(&mut *buf))
                    } else {
                        None
                    }
                };
                if let Some(batch) = flush_batch {
                    let mut guard = conn.lock().unwrap();
                    match replace_five_day_intraday_batch_with_inds(
                        &mut guard,
                        &batch,
                        &five_day_ind_defs,
                    ) {
                        Ok(n) => {
                            saved_bars.fetch_add(n, Ordering::Relaxed);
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
            emit_progress(
                progress_cb,
                "download_five_day_intraday",
                done,
                total,
                Some(current_code),
                format!(
                    "五日分钟下载中：{done}/{total}，已写入 {} 条分钟记录",
                    saved_bars.load(Ordering::Relaxed)
                ),
            );
        }
    });

    {
        let remaining = std::mem::take(&mut *buffer.lock().unwrap());
        let mut guard = conn.lock().unwrap();
        if !remaining.is_empty() {
            let n = replace_five_day_intraday_batch_with_inds(
                &mut guard,
                &remaining,
                &five_day_ind_defs,
            )?;
            saved_bars.fetch_add(n, Ordering::Relaxed);
        }
        checkpoint_five_day_intraday(&guard)?;
    }

    if let Some(err) = write_error.into_inner().unwrap() {
        return Err(err);
    }

    let total_bars = saved_bars.load(Ordering::Relaxed);
    emit_progress(
        progress_cb,
        "five_day_intraday_done",
        total,
        total,
        None,
        format!(
            "五日分钟下载完成：成功 {}/{} 只，写入 {} 条分钟记录",
            batch_summary.succeeded, total, total_bars
        ),
    );

    Ok(FiveDayIntradayDownloadSummary {
        total_stocks: total,
        succeeded_stocks: batch_summary.succeeded,
        failed_stocks: batch_summary.failed,
        saved_bars: total_bars,
        succeeded_by_source: batch_summary.succeeded_by_source,
        failed_items: failed_items.into_inner().unwrap(),
    })
}
