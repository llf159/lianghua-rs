use std::{
    collections::{HashMap, HashSet, hash_map::DefaultHasher},
    hash::{Hash, Hasher},
    sync::{
        Mutex,
        mpsc::{channel, sync_channel},
    },
    thread, time,
};

use lianghua_model::scoring::{TriggerBatch, TriggerWriteMessage, TriggerWriteProfile};
use lianghua_model::{DownloadProgress, DownloadProgressCallback};
use rayon::prelude::*;

use crate::data::{
    DataReader, RowData, RuntimeKeyCollectOptions, collect_runtime_keys_from_expr_programs,
    result_db_path,
    runtime::row_into_rt,
    scoring_store::{
        init_result_db, score_compute_checkpoint_matches, write_trigger_batches_from_channel,
    },
};
use crate::scoring::{
    CachedRule, evaluate_cached_rule_triggers,
    rule_cache::cache_rule_build,
    tools::{
        CyqChenFieldInjector, FiveDayFieldInjector, FundamentalFieldInjector, SectorFieldInjector,
        calc_query_need_rows, calc_query_start_date, collect_used_cyq_chen_runtime_keys,
        collect_used_five_day_runtime_keys_with_source, collect_used_fundamental_runtime_keys,
        collect_used_sector_runtime_keys, cyq_chen_runtime_key_names,
        fundamental_runtime_key_names, inject_stock_extra_fields, load_st_list,
        load_total_share_map, preview_optional_cyq_chen_injection_warnings,
        sector_runtime_key_names, warmup_rows_estimate,
    },
};

fn emit_scoring_progress(
    progress_cb: Option<&DownloadProgressCallback<'_>>,
    phase: &str,
    finished: usize,
    total: usize,
    message: impl Into<String>,
) {
    if let Some(cb) = progress_cb {
        cb(DownloadProgress {
            phase: phase.to_string(),
            finished,
            total,
            current_label: None,
            message: message.into(),
        });
    }
}

#[derive(Debug, Default, Clone)]
pub struct ScoringRunProfile {
    pub total_ms: u64,
    pub init_result_db_ms: u64,
    pub prepare_ms: u64,
    pub compute_and_send_batches_ms: u64,
    pub stock_count: usize,
    pub writer: TriggerWriteProfile,
    pub warnings: Vec<String>,
    pub rule_names: Vec<String>,
}

fn collect_scoring_runtime_keys(rules_cache: &[CachedRule]) -> HashSet<String> {
    let programs = rules_cache
        .iter()
        .flat_map(CachedRule::expression_programs)
        .collect::<Vec<_>>();
    let cyq_chen_keys = cyq_chen_runtime_key_names();
    let fundamental_keys = fundamental_runtime_key_names();
    let used_fundamental = collect_used_fundamental_runtime_keys(&programs);
    let sector_keys = sector_runtime_key_names();
    let used_sector = collect_used_sector_runtime_keys(&programs);
    let injected_keys = ["ZHANG", "TOTAL_MV_YI"]
        .iter()
        .copied()
        .chain(cyq_chen_keys)
        .chain(fundamental_keys)
        .chain(sector_keys)
        .collect::<Vec<_>>();

    let mut keys = collect_runtime_keys_from_expr_programs(
        &programs,
        RuntimeKeyCollectOptions {
            always_keys: &[],
            injected_keys: &injected_keys,
            aliases: &[],
        },
    );
    if used_fundamental.contains("FREE_MV")
        || used_sector.contains("SEC_REL_IND20")
        || used_sector.contains("SEC_REL_IND60")
        || used_sector.contains("SEC_REL_CON20")
    {
        keys.insert("C".to_string());
    }
    if used_sector.contains("SEC_REL_IND_MF5") || used_sector.contains("SEC_REL_CON_MF5") {
        for mf_key in ["AMOUNT", "B_LG_A", "S_LG_A", "B_ELG_A", "S_ELG_A"] {
            keys.insert(mf_key.to_string());
        }
    }
    keys
}

pub fn preview_scoring_runtime_warnings(
    source_dir: &str,
    strategy_path: Option<&str>,
    start_date: &str,
    end_date: &str,
) -> Result<Vec<String>, String> {
    let rules_cache = cache_rule_build(source_dir, strategy_path)?;
    let warmup_need = warmup_rows_estimate(source_dir, strategy_path)?;
    let programs = rules_cache
        .iter()
        .flat_map(CachedRule::expression_programs)
        .collect::<Vec<_>>();
    let used_cyq_chen_keys = collect_used_cyq_chen_runtime_keys(&programs);
    Ok(preview_optional_cyq_chen_injection_warnings(
        source_dir,
        start_date,
        end_date,
        warmup_need,
        &used_cyq_chen_keys,
    ))
}

pub fn scoring_compute_resume_key(
    source_dir: &str,
    strategy_path: Option<&str>,
    adj_type: &str,
    start_date: &str,
    end_date: &str,
) -> Result<String, String> {
    let mut hash = DefaultHasher::new();
    (
        "trigger-compute-v4-gap3-streak",
        adj_type,
        start_date,
        end_date,
    )
        .hash(&mut hash);
    std::fs::read_to_string(crate::data::resolve_strategy_path(
        source_dir,
        strategy_path,
    ))
    .map_err(|e| e.to_string())?
    .replace("\r\n", "\n")
    .hash(&mut hash);
    let mut inputs = std::fs::read_dir(source_dir)
        .map_err(|e| e.to_string())?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| e.to_string())?;
    inputs.sort_by_key(|entry| entry.file_name());
    for entry in inputs {
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if name.starts_with("scoring_result.db")
            || ![".db", ".db.wal", ".csv", ".toml"]
                .iter()
                .any(|suffix| name.ends_with(suffix))
        {
            continue;
        }
        let metadata = entry.metadata().map_err(|e| e.to_string())?;
        if !metadata.is_file() {
            continue;
        }
        name.hash(&mut hash);
        metadata.len().hash(&mut hash);
        metadata
            .modified()
            .map_err(|e| e.to_string())?
            .hash(&mut hash);
    }
    Ok(hash.finish().to_string())
}

fn eval_stock_group_batch(
    worker_reader: &DataReader,
    adj_type: &str,
    start_date: &str,
    end_date: &str,
    query_start_date: &str,
    need_rows: usize,
    rules_cache: &[CachedRule],
    st_list: &HashSet<String>,
    total_share_map: &HashMap<String, f64>,
    cyq_chen_injector: &CyqChenFieldInjector,
    fundamental_injector: &FundamentalFieldInjector,
    five_day_injector: &FiveDayFieldInjector,
    sector_injector: &SectorFieldInjector,
    ts_group: &[String],
    check_stop: bool,
) -> Result<TriggerBatch, String> {
    let mut rows_map = worker_reader.load_batch(ts_group, adj_type, query_start_date, end_date)?;
    let mut stock_rows = Vec::with_capacity(ts_group.len());

    for ts_code in ts_group {
        if check_stop {
            lianghua_model::task::checkpoint()?;
        }
        let mut row = match rows_map.remove(ts_code.as_str()) {
            Some(r) => r,
            None => RowData {
                trade_dates: Vec::new(),
                cols: HashMap::new(),
            },
        };
        if row.trade_dates.len() < need_rows {
            let tail = worker_reader.load_one_tail_rows(ts_code, adj_type, end_date, need_rows)?;
            if !tail.trade_dates.is_empty() {
                row = tail;
            }
        }
        if row.trade_dates.is_empty() {
            continue;
        }
        stock_rows.push((ts_code.clone(), row));
    }

    let _ = cyq_chen_injector.inject_batch(&mut stock_rows);
    let _ = fundamental_injector.inject_batch(&mut stock_rows);
    let _ = five_day_injector.inject_batch(&mut stock_rows);
    let _ = sector_injector.inject_batch(&mut stock_rows);

    let mut group_batch = TriggerBatch::default();
    for (ts_code, mut row) in stock_rows {
        if check_stop {
            lianghua_model::task::checkpoint()?;
        }
        inject_stock_extra_fields(
            &mut row,
            &ts_code,
            st_list.contains(&ts_code),
            total_share_map.get(&ts_code).copied(),
        )?;
        let trade_dates = std::mem::take(&mut row.trade_dates);
        let keep_from = trade_dates
            .binary_search_by(|d| d.as_str().cmp(start_date))
            .unwrap_or_else(|i| i);
        if keep_from >= trade_dates.len() {
            continue;
        }
        let mut rt = row_into_rt(row)?;
        for rule in rules_cache {
            let rows =
                evaluate_cached_rule_triggers(rule, &ts_code, &trade_dates, keep_from, &mut rt)?;
            group_batch.rows.extend(rows);
        }
    }

    Ok(group_batch)
}

pub fn scoring_all_to_db(
    source_dir: &str,
    strategy_path: Option<&str>,
    adj_type: &str,
    start_date: &str,
    end_date: &str,
    progress_cb: Option<&DownloadProgressCallback<'_>>,
) -> Result<ScoringRunProfile, String> {
    crate::data::download_state::ensure_stock_data_ready_for_derived(source_dir)?;
    let total_started_at = time::Instant::now();
    let out_db = result_db_path(source_dir);
    let init_started = time::Instant::now();
    init_result_db(&out_db)?;
    let init_result_db_ms = init_started.elapsed().as_millis() as u64;

    emit_scoring_progress(
        progress_cb,
        "trigger_prepare",
        0,
        0,
        "结果库初始化完成，正在准备策略触发数据。",
    );

    let prepare_started = time::Instant::now();
    let st_list = load_st_list(source_dir)?;
    let total_share_map = load_total_share_map(source_dir).unwrap_or_default();
    let rules_cache = cache_rule_build(source_dir, strategy_path)?;
    let warmup_need = warmup_rows_estimate(source_dir, strategy_path)?;
    let query_start_date = calc_query_start_date(source_dir, warmup_need, start_date)?;
    let need_rows = calc_query_need_rows(source_dir, warmup_need, start_date, end_date)?;
    let programs = rules_cache
        .iter()
        .flat_map(CachedRule::expression_programs)
        .collect::<Vec<_>>();
    let used_cyq_chen_keys = collect_used_cyq_chen_runtime_keys(&programs);
    let used_fundamental_keys = collect_used_fundamental_runtime_keys(&programs);
    let used_sector_keys = collect_used_sector_runtime_keys(&programs);
    let used_five_day_keys = collect_used_five_day_runtime_keys_with_source(source_dir, &programs);
    let warnings = preview_optional_cyq_chen_injection_warnings(
        source_dir,
        start_date,
        end_date,
        warmup_need,
        &used_cyq_chen_keys,
    );
    let mut required_runtime_keys = collect_scoring_runtime_keys(&rules_cache);
    required_runtime_keys.retain(|k| !used_five_day_keys.contains(k));
    let mut dr = DataReader::new_with_runtime_keys(source_dir, &required_runtime_keys)?;
    dr.ensure_panel_ready(end_date)?;
    let tc_list = DataReader::list_ts_code(&dr, adj_type, start_date, end_date)?;
    let computed_trade_dates = dr.list_trade_dates(adj_type, start_date, end_date)?;
    let prepare_ms = prepare_started.elapsed().as_millis() as u64;

    let out_db_path = out_db
        .to_str()
        .ok_or_else(|| "结果数据库路径不是有效UTF-8".to_string())?;
    let strategy_snapshot = std::fs::read_to_string(crate::data::resolve_strategy_path(
        source_dir,
        strategy_path,
    ))
    .map_err(|e| format!("读取策略快照失败:{e}"))?
    .replace("\r\n", "\n");
    let compute_resume_key =
        || scoring_compute_resume_key(source_dir, strategy_path, adj_type, start_date, end_date);
    let resume_key = compute_resume_key()?;
    let resume = score_compute_checkpoint_matches(out_db_path, &resume_key)?;

    let queue_memory = lianghua_model::resource::ByteBudget::new(32);
    let (tx, rx) = sync_channel(2);
    let abort_tx = tx.clone();
    let db_path = out_db_path.to_string();
    let adj_type_owned = adj_type.to_string();
    let start_date_owned = start_date.to_string();
    let end_date_owned = end_date.to_string();
    let (progress_tx, progress_rx) = channel();
    let writer_handle = thread::spawn(move || {
        let writer_progress = move |progress| {
            let _ = progress_tx.send(progress);
        };
        write_trigger_batches_from_channel(
            &db_path,
            &adj_type_owned,
            &start_date_owned,
            &end_date_owned,
            rx,
            Some(&writer_progress),
        )
    });

    tx.send(TriggerWriteMessage::Begin {
        resume_key: resume_key.clone(),
        resume,
    })
    .map_err(|e| format!("发送触发计算开始信号失败:{e}"))?;
    tx.send(TriggerWriteMessage::StrategySnapshot(strategy_snapshot))
        .map_err(|e| format!("发送策略快照失败:{e}"))?;
    tx.send(TriggerWriteMessage::ComputedTradeDates(
        computed_trade_dates,
    ))
    .map_err(|e| format!("发送计算交易日列表失败:{e}"))?;

    let compute_started = time::Instant::now();
    let compute_result = if resume {
        emit_scoring_progress(
            progress_cb,
            "trigger_write",
            0,
            0,
            "发现一致的断点暂存，跳过逐股重算，直接提交。",
        );
        Ok(())
    } else {
        let progress_counter = Mutex::new(0_usize);
        let total_stock_count = tc_list.len();
        emit_scoring_progress(
            progress_cb,
            "trigger_compute",
            0,
            total_stock_count,
            format!("准备完成，开始计算 {total_stock_count} 只股票的策略触发。"),
        );
        let group_size = lianghua_model::resource::ResourcePlan::detect().batch(
            need_rows
                .max(1)
                .saturating_mul((rules_cache.len() + 8).saturating_mul(64)),
            128,
        );
        dr.preload_market_cache(&query_start_date, end_date)?;
        let worker_sources = Mutex::new((
            dr,
            CyqChenFieldInjector::new(source_dir, &used_cyq_chen_keys),
            FundamentalFieldInjector::new(source_dir, &used_fundamental_keys),
            FiveDayFieldInjector::new(source_dir, &used_five_day_keys),
            SectorFieldInjector::new_for_date_range(
                source_dir,
                &used_sector_keys,
                Some(&query_start_date),
            ),
        ));
        let compute_pool = crate::data::resource::compute_pool(128 << 20)?;
        let res = compute_pool.install(|| {
            tc_list.par_chunks(group_size).try_for_each_init(
                || -> Result<_, String> {
                    let sources = worker_sources.lock().map_err(|e| e.to_string())?;
                    Ok((
                        tx.clone(),
                        sources.0.try_clone()?,
                        sources.1.try_clone()?,
                        sources.2.try_clone()?,
                        sources.3.try_clone()?,
                        sources.4.try_clone()?,
                    ))
                },
                |worker, ts_group| -> Result<(), String> {
                    lianghua_model::task::checkpoint()?;
                    let (
                        sender,
                        worker_reader,
                        cyq_chen_injector,
                        fundamental_injector,
                        five_day_injector,
                        sector_injector,
                    ) = worker.as_ref().map_err(Clone::clone)?;
                    let batch = eval_stock_group_batch(
                        worker_reader,
                        adj_type,
                        start_date,
                        end_date,
                        &query_start_date,
                        need_rows,
                        &rules_cache,
                        &st_list,
                        &total_share_map,
                        cyq_chen_injector,
                        fundamental_injector,
                        five_day_injector,
                        sector_injector,
                        ts_group,
                        true,
                    )?;
                    let permit = queue_memory.acquire(batch.memory_bytes() as u64)?;
                    sender
                        .send(TriggerWriteMessage::BudgetedBatch(batch, permit))
                        .map_err(|e| format!("发送触发批次失败:{e}"))?;
                    let mut processed = progress_counter.lock().expect("进度锁被污染");
                    *processed += ts_group.len();
                    let processed = *processed;
                    emit_scoring_progress(
                        progress_cb,
                        "trigger_compute",
                        processed,
                        total_stock_count,
                        format!("已完成 {processed}/{total_stock_count} 只股票策略触发计算。"),
                    );
                    Ok(())
                },
            )
        });
        drop(worker_sources);
        res
    };

    let compute_result = compute_result.and_then(|()| {
        if compute_resume_key()? != resume_key {
            return Err("计算期间行情或策略发生变化，断点未确认，请重新计算".into());
        }
        Ok(())
    });
    let compute_and_send_batches_ms = compute_started.elapsed().as_millis() as u64;

    if let Err(err) = &compute_result {
        let _ = abort_tx.send(TriggerWriteMessage::Abort(err.clone()));
    } else {
        tx.send(TriggerWriteMessage::Finish)
            .map_err(|e| format!("发送触发计算结束信号失败:{e}"))?;
    }
    drop(abort_tx);
    drop(tx);

    for progress in progress_rx {
        if let Some(cb) = progress_cb {
            cb(progress);
        }
    }
    let writer_result = match writer_handle.join() {
        Ok(result) => result,
        Err(_) => Err("结果库写线程异常退出".to_string()),
    };

    compute_result?;
    let writer = writer_result?;

    Ok(ScoringRunProfile {
        total_ms: total_started_at.elapsed().as_millis() as u64,
        init_result_db_ms,
        prepare_ms,
        compute_and_send_batches_ms,
        stock_count: tc_list.len(),
        writer,
        warnings,
        rule_names: rules_cache.into_iter().map(|r| r.name).collect(),
    })
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::{collect_scoring_runtime_keys, scoring_compute_resume_key};
    use crate::{data::ScoreRule, scoring::rule_cache::cache_rules};

    #[test]
    fn collect_scoring_runtime_keys_filters_injected_and_adds_close_for_free_mv() {
        let rules = cache_rules(vec![ScoreRule {
            id: Some("r1".into()),
            name: "r1".into(),
            enabled: true,
            tags: vec![],
            explain: String::new(),
            when: "FREE_MV > 10 AND ZHANG > 0 AND TOTAL_MV_YI > 50".into(),
            fields: BTreeMap::from([("vol".to_string(), "V".to_string())]),
            progress_hint: None,
            intraday_watch: None,
            intraday_watch_hint: None,
            similarity_score: None,
            similarity_score_hint: None,
            five_day_score: None,
            five_day_score_hint: None,
            sector_score: None,
            sector_score_hint: None,
            composite_weights: None,
            composite_hint: None,
        }])
        .unwrap();

        let keys = collect_scoring_runtime_keys(&rules);
        assert!(keys.contains("C"), "FREE_MV requires C");
        assert!(keys.contains("V"));
        assert!(!keys.contains("FREE_MV"));
        assert!(!keys.contains("ZHANG"));
        assert!(!keys.contains("TOTAL_MV_YI"));
    }

    #[test]
    fn scoring_compute_resume_key_normalizes_crlf_and_tracks_inputs() {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!(
            "lianghua_resume_key_test_{}_{nanos}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let dir_str = dir.to_str().unwrap();

        let strat_lf = dir.join("strategy_lf.toml");
        let strat_crlf = dir.join("strategy_crlf.toml");
        std::fs::write(&strat_lf, "a = 1\nb = 2\n").unwrap();
        std::fs::write(&strat_crlf, "a = 1\r\nb = 2\r\n").unwrap();

        let k_lf = scoring_compute_resume_key(
            dir_str,
            Some(strat_lf.to_str().unwrap()),
            "qfq",
            "20260101",
            "20260131",
        )
        .unwrap();
        let k_crlf = scoring_compute_resume_key(
            dir_str,
            Some(strat_crlf.to_str().unwrap()),
            "qfq",
            "20260101",
            "20260131",
        )
        .unwrap();
        assert_eq!(k_lf, k_crlf);

        let k_adj = scoring_compute_resume_key(
            dir_str,
            Some(strat_lf.to_str().unwrap()),
            "hfq",
            "20260101",
            "20260131",
        )
        .unwrap();
        assert_ne!(k_lf, k_adj);

        let k_dates = scoring_compute_resume_key(
            dir_str,
            Some(strat_lf.to_str().unwrap()),
            "qfq",
            "20260102",
            "20260131",
        )
        .unwrap();
        assert_ne!(k_lf, k_dates);

        // Result database changes must not invalidate the resume key.
        std::fs::write(dir.join("scoring_result.db"), b"result").unwrap();
        let k_after_result = scoring_compute_resume_key(
            dir_str,
            Some(strat_lf.to_str().unwrap()),
            "qfq",
            "20260101",
            "20260131",
        )
        .unwrap();
        assert_eq!(k_lf, k_after_result);

        // Adding a source input file must change the resume key.
        std::fs::write(dir.join("stock_data.db"), b"data").unwrap();
        let k_after_input = scoring_compute_resume_key(
            dir_str,
            Some(strat_lf.to_str().unwrap()),
            "qfq",
            "20260101",
            "20260131",
        )
        .unwrap();
        assert_ne!(k_lf, k_after_input);

        let _ = std::fs::remove_dir_all(&dir);
    }
}
