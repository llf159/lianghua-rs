use std::{
    collections::{BTreeSet, HashMap},
    sync::{
        Mutex, OnceLock,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use chrono::{Local, Timelike};
pub use lianghua_provider::crawler::five_day_intraday::FiveDaySourceStatus;
use lianghua_provider::crawler::five_day_intraday::{
    FiveDayBatchConfig, FiveDayIntradayData, FiveDayIntradaySource,
    fetch_five_day_intraday_batch_with_status,
};

use crate::{
    data::{
        five_day_fields::load_five_day_indicator_defs,
        five_day_intraday_data::{
            checkpoint_five_day_intraday, open_five_day_intraday_db, query_stock_max_trade_dates,
            recompute_minute_indicators_for_updates, upsert_minute_intraday_batch,
        },
        load_stock_list, load_trade_date_list,
    },
    download::runner::{DownloadProgress, DownloadProgressCallback},
};

const INITIAL_SEED_DAYS: usize = 40;
const MAX_BACKFILL_DAYS: usize = 40;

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

/// 按每只股票本地最新日期与交易日历分别计算缺口天数，避免单只股票偶发失败后中间漏日：
/// - 尚未入库的标的：拉最近 5 个交易日作为初始种子；
/// - 正常日更（缺口 <= 1 天）：仅拉最近 1 个交易日；
/// - 断档（>= 2 天）：按各自缺口天数精准回补，最多一次 40 个交易日。
fn infer_per_stock_fetch_days(
    ts_codes: &[String],
    stock_max_dates: &HashMap<String, String>,
    trade_dates: Option<&[String]>,
) -> HashMap<String, usize> {
    let today = Local::now().format("%Y%m%d").to_string();
    let mut out = HashMap::with_capacity(ts_codes.len());
    for code in ts_codes {
        let days = match stock_max_dates.get(code) {
            None => INITIAL_SEED_DAYS,
            Some(max_date) => {
                if let Some(dates) = trade_dates {
                    let gap = dates
                        .iter()
                        .filter(|d| d.as_str() > max_date.as_str() && d.as_str() <= today.as_str())
                        .count();
                    if gap <= 1 {
                        1
                    } else {
                        gap.min(MAX_BACKFILL_DAYS)
                    }
                } else if max_date.as_str() >= today.as_str() {
                    1
                } else {
                    INITIAL_SEED_DAYS
                }
            }
        };
        out.insert(code.clone(), days);
    }
    out
}

pub fn download_five_day_intraday(
    config: &FiveDayIntradayDownloadConfig,
    progress_cb: Option<&DownloadProgressCallback<'_>>,
) -> Result<FiveDayIntradayDownloadSummary, String> {
    lianghua_model::task::checkpoint()?;
    let stock_rows = load_stock_list(config.source_dir.as_str())?;
    let mut ts_codes: Vec<String> = stock_rows
        .into_iter()
        .filter(|row| !crate::data::stock_list_row_is_delisted(row))
        .filter_map(|row| row.into_iter().next())
        .map(|code| code.trim().to_string())
        .filter(|code| !code.is_empty())
        .collect();
    ts_codes.sort();
    ts_codes.dedup();
    if ts_codes.is_empty() {
        return Err("未在 stock_list.csv 中读取到股票列表，请先下载主行情数据。".to_string());
    }

    let conn = Mutex::new(open_five_day_intraday_db(config.source_dir.as_str())?);
    let stock_max_dates = {
        let guard = conn.lock().unwrap();
        query_stock_max_trade_dates(&guard).unwrap_or_default()
    };
    let trade_dates = load_trade_date_list(config.source_dir.as_str()).ok();
    let per_stock_fetch_days =
        infer_per_stock_fetch_days(&ts_codes, &stock_max_dates, trade_dates.as_deref());
    let max_fetch_days = per_stock_fetch_days
        .values()
        .copied()
        .max()
        .unwrap_or(INITIAL_SEED_DAYS);
    let min_fetch_days = per_stock_fetch_days
        .values()
        .copied()
        .min()
        .unwrap_or(INITIAL_SEED_DAYS);

    // 统一优先使用完整 1m OHLC 数据源；存在长断档或显式启用时附加同花顺兜底。
    let mut sources = if max_fetch_days <= 1 {
        vec![
            FiveDayIntradaySource::Eastmoney,
            FiveDayIntradaySource::Wscn,
            FiveDayIntradaySource::Sina,
        ]
    } else {
        vec![
            FiveDayIntradaySource::Wscn,
            FiveDayIntradaySource::Sina,
            FiveDayIntradaySource::Eastmoney,
        ]
    };
    let ths_dates = if config.include_tonghuashun {
        sources.push(FiveDayIntradaySource::Tonghuashun);
        let today = Local::now().format("%Y%m%d").to_string();
        trade_dates.map(|dates| {
            dates
                .into_iter()
                .filter(|d| d.as_str() <= today.as_str())
                .collect::<Vec<_>>()
        })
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
        fetch_days: max_fetch_days,
        per_stock_fetch_days: Some(per_stock_fetch_days),
        trade_dates: ths_dates,
    };

    let five_day_ind_defs = load_five_day_indicator_defs(config.source_dir.as_str());
    let ind_def_count = five_day_ind_defs.len();

    let total = ts_codes.len();
    let mode_label = if max_fetch_days <= 1 {
        "日更 1 日".to_string()
    } else if min_fetch_days == max_fetch_days {
        format!("回补最近 {max_fetch_days} 日")
    } else {
        format!("按股补齐 {min_fetch_days}~{max_fetch_days} 日")
    };
    emit_progress(
        progress_cb,
        "download_five_day_intraday",
        0,
        total,
        None,
        format!("开始多源并发同步分钟行情（{mode_label}，完整 OHLC），共 {total} 只股票"),
    );

    let now_local = Local::now();
    let today_ymd = now_local.format("%Y%m%d").to_string();
    let secs_today = now_local.time().num_seconds_from_midnight();
    let skip_incomplete_today = (9 * 3600 + 15 * 60..15 * 3600 + 5 * 60).contains(&secs_today);

    let buffer: Mutex<Vec<FiveDayIntradayData>> = Mutex::new(Vec::with_capacity(64));
    let updated_dates: Mutex<HashMap<String, BTreeSet<i32>>> = Mutex::new(HashMap::new());
    let failed_items: Mutex<Vec<String>> = Mutex::new(Vec::new());
    let write_error: Mutex<Option<String>> = Mutex::new(None);
    let saved_bars = AtomicUsize::new(0);
    let processed = AtomicUsize::new(0);

    let controls = lianghua_model::task::current_controls();
    let should_stop = {
        let controls = controls.clone();
        move || controls.iter().any(|c| c.check().is_err())
    };

    let batch_summary = fetch_five_day_intraday_batch_with_status(
        &ts_codes,
        &batch_config,
        should_stop,
        |res, statuses| {
            if controls.iter().any(|c| c.check().is_err()) {
                return;
            }
            update_five_day_source_statuses(statuses);
            let done = processed.fetch_add(1, Ordering::Relaxed) + 1;
            let current_code = match res {
                Ok(mut data) => {
                    let code = data.ts_code.clone();
                    if skip_incomplete_today {
                        data.days.retain(|d| d.trade_date != today_ymd);
                    }
                    if data.days.is_empty() {
                        code
                    } else {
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
                            match upsert_minute_intraday_batch(&mut guard, &batch) {
                                Ok((bars, dates_map)) => {
                                    saved_bars.fetch_add(bars, Ordering::Relaxed);
                                    let mut acc = updated_dates.lock().unwrap();
                                    for (k, set) in dates_map {
                                        acc.entry(k).or_default().extend(set);
                                    }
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
                emit_progress(
                    progress_cb,
                    "download_five_day_intraday",
                    done,
                    total,
                    Some(current_code),
                    format!(
                        "分钟行情同步中（{mode_label}）：{done}/{total}，已写入 {bars_now} 条分钟记录"
                    ),
                );
            }
        },
    );

    lianghua_model::task::checkpoint()?;

    emit_progress(
        progress_cb,
        "checkpoint_five_day_intraday",
        0,
        1,
        None,
        if ind_def_count > 0 {
            format!("正在写入剩余分钟记录并滑窗更新 {ind_def_count} 项分时指标...")
        } else {
            "正在写入剩余分钟记录并整理数据库...".to_string()
        },
    );

    let total_inds = {
        let remaining = std::mem::take(&mut *buffer.lock().unwrap());
        let mut guard = conn.lock().unwrap();
        if !remaining.is_empty() {
            let (bars, dates_map) = upsert_minute_intraday_batch(&mut guard, &remaining)?;
            saved_bars.fetch_add(bars, Ordering::Relaxed);
            let mut acc = updated_dates.lock().unwrap();
            for (k, set) in dates_map {
                acc.entry(k).or_default().extend(set);
            }
        }
        let dates_to_recompute = std::mem::take(&mut *updated_dates.lock().unwrap());
        let (_, inds_written) = if ind_def_count > 0 && !dates_to_recompute.is_empty() {
            recompute_minute_indicators_for_updates(
                &mut guard,
                &dates_to_recompute,
                &five_day_ind_defs,
            )?
        } else {
            (0, 0)
        };
        checkpoint_five_day_intraday(&guard)?;
        inds_written
    };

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
        if ind_def_count > 0 {
            format!(
                "分钟行情同步与指标更新完成（{mode_label}）：成功 {}/{} 只，写入 {} 条分钟、{} 条指标",
                batch_summary.succeeded, total, total_bars, total_inds
            )
        } else {
            format!(
                "分钟行情同步完成（{mode_label}）：成功 {}/{} 只，写入 {} 条分钟记录",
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[ignore = "manual sync into LIANGHUA_SOURCE_DIR"]
    fn sync_minute_intraday_from_env() {
        let source_dir =
            std::env::var("LIANGHUA_SOURCE_DIR").expect("请设置环境变量 LIANGHUA_SOURCE_DIR");
        let cfg = FiveDayIntradayDownloadConfig {
            source_dir,
            workers_per_source: 6,
            min_interval_ms: 40,
            cooldown_secs: 15,
            include_tonghuashun: false,
        };
        let cb = |p: DownloadProgress| {
            if p.finished % 200 == 0 || p.finished == p.total {
                println!("[{}] {}/{} {}", p.phase, p.finished, p.total, p.message);
            }
        };
        let summary = download_five_day_intraday(&cfg, Some(&cb)).expect("同步分钟库失败");
        println!(
            "DONE: total={} ok={} fail={} bars={} inds={} by_source={:?}",
            summary.total_stocks,
            summary.succeeded_stocks,
            summary.failed_stocks,
            summary.saved_bars,
            summary.saved_ind_rows,
            summary.succeeded_by_source
        );
        if !summary.failed_items.is_empty() {
            println!(
                "sample_failures={:?}",
                &summary.failed_items[..summary.failed_items.len().min(10)]
            );
        }
    }
}
