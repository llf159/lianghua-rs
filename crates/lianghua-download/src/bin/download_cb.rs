use std::env;

use lianghua_download::download::cb::{CbDownloadConfig, download_cb};

fn main() {
    let args: Vec<String> = env::args().collect();
    let mut source_dir =
        "/run/media/lmingyuanl/mingyuan-1Tsg/lianghua/lianghua-data/source".to_string();
    let mut start_date = "20180101".to_string();
    let mut end_date = "today".to_string();
    let mut limit_calls_per_min: usize = 180;
    let mut retry_times: usize = 4;

    let mut i = 1;
    while i < args.len() {
        match args[i].as_str() {
            "--source-dir" if i + 1 < args.len() => {
                source_dir = args[i + 1].clone();
                i += 2;
            }
            "--start-date" if i + 1 < args.len() => {
                start_date = args[i + 1].clone();
                i += 2;
            }
            "--end-date" if i + 1 < args.len() => {
                end_date = args[i + 1].clone();
                i += 2;
            }
            "--limit-calls-per-min" if i + 1 < args.len() => {
                limit_calls_per_min = args[i + 1].parse().expect("invalid limit-calls-per-min");
                i += 2;
            }
            "--retry-times" if i + 1 < args.len() => {
                retry_times = args[i + 1].parse().expect("invalid retry-times");
                i += 2;
            }
            other => {
                eprintln!("未知参数: {other}");
                std::process::exit(2);
            }
        }
    }

    let token = env::var("TUSHARE_TOKEN").unwrap_or_else(|_| {
        eprintln!("缺少环境变量 TUSHARE_TOKEN");
        std::process::exit(2);
    });

    let config = CbDownloadConfig {
        source_dir,
        token,
        start_date,
        end_date,
        retry_times,
        limit_calls_per_min,
    };

    let cb = |p: lianghua_model::DownloadProgress| {
        if p.phase == "cb_done"
            || p.phase == "download_cb"
            || p.finished % 50 == 0
            || p.finished == p.total
        {
            println!("[{}] {}", p.phase, p.message);
        }
    };

    match download_cb(&config, Some(&cb)) {
        Ok(summary) => {
            println!("SUMMARY: {summary:?}");
        }
        Err(err) => {
            eprintln!("ERROR: {err}");
            std::process::exit(1);
        }
    }
}
