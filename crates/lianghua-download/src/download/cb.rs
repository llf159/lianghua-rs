use std::{collections::HashSet, thread::sleep, time::Duration};

use chrono::Local;

use crate::{
    data::{
        cb_data::{
            checkpoint_cb_db, load_synced_cb_trade_dates, open_cb_db, replace_cb_basic,
            replace_cb_daily_trade_date,
        },
        load_trade_date_list,
    },
    download::{
        TushareClient,
        runner::{DownloadProgress, DownloadProgressCallback},
    },
};

pub const CB_FIRST_DATE: &str = "20180101";

#[derive(Debug, Clone)]
pub struct CbDownloadConfig {
    pub source_dir: String,
    pub token: String,
    pub start_date: String,
    pub end_date: String,
    pub retry_times: usize,
    pub limit_calls_per_min: usize,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CbDownloadSummary {
    pub basic_rows: usize,
    pub planned_trade_dates: usize,
    pub synced_trade_dates: usize,
    pub skipped_trade_dates: usize,
    pub deferred_trade_dates: usize,
    pub daily_rows: usize,
}

fn pending_trade_dates(
    trade_dates: &[String],
    synced_dates: &HashSet<String>,
    start_date: &str,
    end_date: &str,
) -> Vec<String> {
    let effective_start = start_date.max(CB_FIRST_DATE);
    trade_dates
        .iter()
        .filter(|date| date.as_str() >= effective_start)
        .filter(|date| date.as_str() <= end_date)
        .filter(|date| !synced_dates.contains(date.as_str()))
        .cloned()
        .collect()
}

fn fetch_with_retries<T, F>(label: &str, retry_times: usize, mut fetch: F) -> Result<T, String>
where
    F: FnMut() -> Result<T, String>,
{
    let mut last_error = None;
    for attempt in 0..=retry_times {
        match fetch() {
            Ok(value) => return Ok(value),
            Err(error) => {
                last_error = Some(error);
                if attempt < retry_times {
                    sleep(Duration::from_secs(2u64.pow((attempt as u32).min(4))));
                }
            }
        }
    }

    Err(format!(
        "{label} 下载失败: {}",
        last_error.unwrap_or_else(|| "未知错误".to_string())
    ))
}

pub fn download_cb(
    config: &CbDownloadConfig,
    progress_cb: Option<&DownloadProgressCallback<'_>>,
) -> Result<CbDownloadSummary, String> {
    let end_date = if config.end_date.eq_ignore_ascii_case("today") {
        Local::now().format("%Y%m%d").to_string()
    } else {
        config.end_date.clone()
    };
    if config.start_date.as_str() > end_date.as_str() {
        return Err("可转债开始日期不能晚于结束日期".to_string());
    }

    let trade_dates = load_trade_date_list(config.source_dir.as_str())?;
    let mut conn = open_cb_db(config.source_dir.as_str())?;
    let client = TushareClient::new(config.token.clone(), config.limit_calls_per_min.max(1))?;

    let basic_rows =
        fetch_with_retries("cb_basic", config.retry_times, || client.fetch_cb_basic())?;
    replace_cb_basic(&mut conn, &basic_rows)?;

    let synced_dates = load_synced_cb_trade_dates(&conn)?;
    let pending_dates = pending_trade_dates(
        &trade_dates,
        &synced_dates,
        config.start_date.as_str(),
        end_date.as_str(),
    );
    let in_range_count = trade_dates
        .iter()
        .filter(|date| date.as_str() >= config.start_date.as_str().max(CB_FIRST_DATE))
        .filter(|date| date.as_str() <= end_date.as_str())
        .count();

    let mut summary = CbDownloadSummary {
        basic_rows: basic_rows.len(),
        planned_trade_dates: pending_dates.len(),
        skipped_trade_dates: in_range_count.saturating_sub(pending_dates.len()),
        ..CbDownloadSummary::default()
    };

    if pending_dates.is_empty() {
        checkpoint_cb_db(&conn)?;
        if let Some(cb) = progress_cb {
            cb(DownloadProgress {
                phase: "cb_done".to_string(),
                finished: 0,
                total: 0,
                current_label: None,
                message: format!(
                    "可转债基础信息已更新 {} 条，指定区间日线均已同步。",
                    summary.basic_rows
                ),
            });
        }
        return Ok(summary);
    }

    if let Some(cb) = progress_cb {
        cb(DownloadProgress {
            phase: "download_cb".to_string(),
            finished: 0,
            total: pending_dates.len(),
            current_label: pending_dates.first().cloned(),
            message: format!(
                "cb_basic 更新 {} 条，开始同步 {} 个交易日（已跳过 {} 天）。",
                summary.basic_rows,
                pending_dates.len(),
                summary.skipped_trade_dates
            ),
        });
    }

    let today = Local::now().format("%Y%m%d").to_string();
    for (index, trade_date) in pending_dates.iter().enumerate() {
        lianghua_model::task::checkpoint()?;
        let rows = fetch_with_retries(
            &format!("cb_daily {trade_date}"),
            config.retry_times,
            || client.fetch_cb_daily_by_trade_date(trade_date),
        )?;

        if trade_date == &today && rows.is_empty() {
            summary.deferred_trade_dates += 1;
            continue;
        }

        replace_cb_daily_trade_date(&mut conn, trade_date, &rows)?;
        summary.synced_trade_dates += 1;
        summary.daily_rows += rows.len();

        if (index + 1) % 100 == 0 {
            checkpoint_cb_db(&conn)?;
        }

        if let Some(cb) = progress_cb {
            cb(DownloadProgress {
                phase: "write_cb".to_string(),
                finished: index + 1,
                total: pending_dates.len(),
                current_label: Some(trade_date.clone()),
                message: format!(
                    "{trade_date} 写入 {} 行 ({}/{})",
                    rows.len(),
                    index + 1,
                    pending_dates.len()
                ),
            });
        }
    }

    checkpoint_cb_db(&conn)?;
    if let Some(cb) = progress_cb {
        cb(DownloadProgress {
            phase: "cb_done".to_string(),
            finished: summary.synced_trade_dates + summary.deferred_trade_dates,
            total: summary.planned_trade_dates,
            current_label: pending_dates.last().cloned(),
            message: format!(
                "可转债下载完成：基础信息 {} 条，同步 {} 天，日线 {} 行。",
                summary.basic_rows, summary.synced_trade_dates, summary.daily_rows
            ),
        });
    }
    Ok(summary)
}
