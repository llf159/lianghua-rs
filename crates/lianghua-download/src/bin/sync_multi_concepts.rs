use std::env;
use std::time::Instant;

use lianghua_data::data::concept_performance_data::rebuild_concept_performance_all;
use lianghua_data::data::sector_fields::load_active_concept_source;
use lianghua_download::download::multi_concept::{ConceptSource, sync_single_source_concepts};

fn main() {
    let args: Vec<String> = env::args().collect();
    let mut source_dir =
        "/run/media/lmingyuanl/mingyuan-1Tsg/lianghua/lianghua-data/source".to_string();
    let mut sources: Vec<ConceptSource> = Vec::new();
    let mut rebuild_perf = false;

    let mut i = 1;
    while i < args.len() {
        match args[i].as_str() {
            "--source-dir" if i + 1 < args.len() => {
                source_dir = args[i + 1].clone();
                i += 2;
            }
            "--source" if i + 1 < args.len() => {
                match ConceptSource::parse(&args[i + 1]) {
                    Ok(src) => sources.push(src),
                    Err(e) => {
                        eprintln!("{e}");
                        std::process::exit(2);
                    }
                }
                i += 2;
            }
            "--rebuild-perf" => {
                rebuild_perf = true;
                i += 1;
            }
            other => {
                eprintln!("未知参数: {other}");
                std::process::exit(2);
            }
        }
    }

    if sources.is_empty() && !rebuild_perf {
        sources = vec![
            ConceptSource::Ths,
            ConceptSource::Cls,
            ConceptSource::EastMoney,
        ];
    }

    for src in sources {
        match sync_single_source_concepts(&source_dir, src) {
            Ok(s) => {
                println!(
                    "[{}] 同步完成 -> {} | 有效={} 只 / 跳过空白={} 只 (总股票={}) | 板块={} (失败={}) | CSV总行={}",
                    s.source,
                    s.output_path,
                    s.non_empty_rows,
                    s.skipped_empty_count,
                    s.stock_list_total,
                    s.plates_total,
                    s.plates_failed,
                    s.total_csv_rows
                );
            }
            Err(err) => {
                eprintln!("[{}] 同步失败: {err}", src.as_str());
            }
        }
    }

    if rebuild_perf {
        let active = load_active_concept_source(&source_dir);
        let t0 = Instant::now();
        println!("[concept_performance] 开始全量重算 (active_source={active})...");
        match rebuild_concept_performance_all(&source_dir) {
            Ok(rows) => {
                println!(
                    "[concept_performance] 重算完成: 写入 {rows} 行，耗时 {:.1}s",
                    t0.elapsed().as_secs_f64()
                );
            }
            Err(err) => {
                eprintln!("[concept_performance] 重算失败: {err}");
                std::process::exit(1);
            }
        }
    }
}
