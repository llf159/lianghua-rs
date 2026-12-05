use std::{collections::HashSet, path::Path, time::Instant};

use serde::Serialize;

use crate::{
    data::{
        concept_performance_data::rebuild_concept_performance_all,
        concept_performance_db_path,
        cyq::CyqConfig,
        cyq_chen::ChenChipConfig,
        cyq_chen_data::rebuild_cyq_chen_all_with_progress,
        cyq_chen_db_path,
        cyq_data::rebuild_cyq_all_with_progress,
        cyq_db_path, load_trade_date_list, result_db_path,
        scoring_store::{
            ScoreComputeCheckpoint, ScoreComputeParameters, build_rank_tiebreak,
            load_ranking_sort_settings, read_score_compute_checkpoint,
        },
        source_db_path,
    },
    download::runner::DownloadProgressCallback,
    scoring::runner::{
        ScoringRunProfile, preview_scoring_runtime_warnings, scoring_all_to_db,
        scoring_compute_resume_key,
    },
    scoring_model::{RankTiebreakProfile, TieBreakWay},
};

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ConceptPerformanceComputeResult {
    pub action: String,
    pub elapsed_ms: u64,
    pub saved_rows: usize,
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CyqComputeResult {
    pub action: String,
    pub start_date: Option<String>,
    pub end_date: Option<String>,
    pub elapsed_ms: u64,
    pub snapshot_rows: usize,
    pub bin_rows: usize,
    pub factor: usize,
    pub range: usize,
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CyqChenComputeResult {
    pub action: String,
    pub start_date: Option<String>,
    pub end_date: Option<String>,
    pub elapsed_ms: u64,
    pub snapshot_rows: usize,
    pub bin_rows: usize,
    pub warmup_days: usize,
    pub bucket_pct: f64,
}

use super::trigger_similarity::ranking::get_strategy_trigger_similarity_active_config;
use lianghua_app_shared::normalize_trade_date;

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RankComputeDbRange {
    pub file_name: String,
    pub table_name: String,
    pub exists: bool,
    pub min_trade_date: Option<String>,
    pub max_trade_date: Option<String>,
    pub distinct_trade_dates: u64,
    pub row_count: u64,
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RankComputeResultContinuity {
    pub checked: bool,
    pub is_continuous: bool,
    pub range_start: Option<String>,
    pub range_end: Option<String>,
    pub expected_trade_dates: u64,
    pub actual_trade_dates: u64,
    pub missing_trade_dates_count: u64,
    pub missing_trade_dates_sample: Vec<String>,
    pub unexpected_trade_dates_count: u64,
    pub unexpected_trade_dates_sample: Vec<String>,
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RankComputeStatus {
    pub source_path: String,
    pub similarity_active_config:
        Option<super::trigger_similarity::ranking::StrategyTriggerSimilarityActiveConfig>,
    pub strategy_path: String,
    pub source_db: RankComputeDbRange,
    pub result_db: RankComputeDbRange,
    pub score_resume: Option<ScoreComputeParameters>,
    pub similarity_rank_db: RankComputeDbRange,
    pub concept_performance_db: RankComputeDbRange,
    pub result_db_continuity: RankComputeResultContinuity,
    pub cyq_db: RankComputeDbRange,
    pub cyq_bin_row_count: u64,
    pub cyq_factor: Option<u64>,
    pub cyq_chen_db: RankComputeDbRange,
    pub cyq_chen_bin_row_count: u64,
    pub cyq_chen_warmup_days: Option<u64>,
    pub cyq_chen_bucket_pct: Option<f64>,
    pub cyq_chen_rebuild: Option<crate::data::cyq_chen_data::CyqChenRebuildStatus>,
    pub cyq_chen_rebuild_errors: Vec<crate::data::cyq_chen_data::CyqChenRebuildError>,
    pub suggested_start_date: Option<String>,
    pub suggested_end_date: Option<String>,
    pub pending_ranking_rebuilds: Vec<crate::data::download_state::PendingDerivedRebuild>,
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RankComputeRunResult {
    pub action: String,
    pub start_date: Option<String>,
    pub end_date: Option<String>,
    pub elapsed_ms: u64,
    pub timings: Vec<RankComputeTimingItem>,
    pub warnings: Vec<String>,
    pub status: RankComputeStatus,
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RankComputeTimingItem {
    pub key: String,
    pub label: String,
    pub elapsed_ms: u64,
    pub note: Option<String>,
}

fn timing_item(
    key: &str,
    label: &str,
    elapsed_ms: u64,
    note: impl Into<Option<String>>,
) -> RankComputeTimingItem {
    RankComputeTimingItem {
        key: key.to_string(),
        label: label.to_string(),
        elapsed_ms,
        note: note.into(),
    }
}

fn normalize_rank_compute_date(raw: &str, field_name: &str) -> Result<String, String> {
    normalize_trade_date(raw)
        .ok_or_else(|| format!("{field_name} 格式无效，应为 YYYYMMDD 或 YYYY-MM-DD"))
}

fn query_trade_date_range(
    db_path: &Path,
    file_name: &str,
    table_name: &str,
) -> Result<RankComputeDbRange, String> {
    if !db_path.exists() {
        return Ok(RankComputeDbRange {
            file_name: file_name.to_string(),
            table_name: table_name.to_string(),
            exists: false,
            min_trade_date: None,
            max_trade_date: None,
            distinct_trade_dates: 0,
            row_count: 0,
        });
    }

    let db_path_str = db_path
        .to_str()
        .ok_or_else(|| format!("{file_name} 路径不是有效 UTF-8"))?;
    let conn = crate::data::open_db_readonly(db_path_str)
        .map_err(|e| format!("打开 {file_name} 失败: {e}"))?;
    let table_exists = conn
        .query_row(
            "SELECT COUNT(*) FROM information_schema.tables WHERE table_name = ?",
            [table_name],
            |row| row.get::<_, i64>(0),
        )
        .map_err(|e| format!("检查 {file_name} 表结构失败: {e}"))?;
    if table_exists <= 0 {
        return Ok(RankComputeDbRange {
            file_name: file_name.to_string(),
            table_name: table_name.to_string(),
            exists: true,
            min_trade_date: None,
            max_trade_date: None,
            distinct_trade_dates: 0,
            row_count: 0,
        });
    }

    let filter = if table_name == "stock_data" {
        " WHERE adj_type='qfq'"
    } else {
        ""
    };
    let sql = format!(
        "SELECT MIN(trade_date), MAX(trade_date), COUNT(DISTINCT trade_date), COUNT(*) FROM {table_name}{filter}"
    );
    let mut stmt = conn
        .prepare(&sql)
        .map_err(|e| format!("查询 {file_name} 日期范围失败: {e}"))?;
    let mut rows = stmt
        .query([])
        .map_err(|e| format!("读取 {file_name} 日期范围失败: {e}"))?;

    if let Some(row) = rows
        .next()
        .map_err(|e| format!("读取 {file_name} 日期范围行失败: {e}"))?
    {
        let min_trade_date: Option<String> = row
            .get(0)
            .map_err(|e| format!("读取 {file_name} 最小日期失败: {e}"))?;
        let max_trade_date: Option<String> = row
            .get(1)
            .map_err(|e| format!("读取 {file_name} 最大日期失败: {e}"))?;
        let distinct_trade_dates_i64: i64 = row
            .get(2)
            .map_err(|e| format!("读取 {file_name} 交易日数量失败: {e}"))?;
        let row_count_i64: i64 = row
            .get(3)
            .map_err(|e| format!("读取 {file_name} 行数失败: {e}"))?;
        return Ok(RankComputeDbRange {
            file_name: file_name.to_string(),
            table_name: table_name.to_string(),
            exists: true,
            min_trade_date,
            max_trade_date,
            distinct_trade_dates: distinct_trade_dates_i64.max(0) as u64,
            row_count: row_count_i64.max(0) as u64,
        });
    }

    Ok(RankComputeDbRange {
        file_name: file_name.to_string(),
        table_name: table_name.to_string(),
        exists: true,
        min_trade_date: None,
        max_trade_date: None,
        distinct_trade_dates: 0,
        row_count: 0,
    })
}

fn query_table_row_count(db_path: &Path, file_name: &str, table_name: &str) -> Result<u64, String> {
    if !db_path.exists() {
        return Ok(0);
    }

    let db_path_str = db_path
        .to_str()
        .ok_or_else(|| format!("{file_name} 路径不是有效 UTF-8"))?;
    let conn = crate::data::open_db_readonly(db_path_str)
        .map_err(|e| format!("打开 {file_name} 失败: {e}"))?;
    let table_exists = conn
        .query_row(
            "SELECT COUNT(*) FROM information_schema.tables WHERE table_name = ?",
            [table_name],
            |row| row.get::<_, i64>(0),
        )
        .map_err(|e| format!("检查 {file_name} 表结构失败: {e}"))?;
    if table_exists <= 0 {
        return Ok(0);
    }

    conn.query_row(&format!("SELECT COUNT(*) FROM {table_name}"), [], |row| {
        row.get::<_, i64>(0)
    })
    .map(|value| value.max(0) as u64)
    .map_err(|e| format!("读取 {file_name} 行数失败: {e}"))
}

fn sample_trade_dates(values: &[String], limit: usize) -> Vec<String> {
    values.iter().take(limit).cloned().collect()
}

fn get_rank_compute_status_inner(
    source_path: &str,
    strategy_path: Option<&str>,
) -> Result<RankComputeStatus, String> {
    let source_db = source_db_path(source_path);
    let result_db = result_db_path(source_path);
    let cyq_db = cyq_db_path(source_path);
    let cyq_chen_db = cyq_chen_db_path(source_path);
    let source_db_range = query_trade_date_range(&source_db, "stock_data.db", "stock_data")?;
    let result_db_range = query_trade_date_range(&result_db, "scoring_result.db", "score_summary")?;
    let checkpoint = if result_db.exists() {
        let conn = crate::data::open_db_readonly(&result_db)
            .map_err(|e| format!("打开评分断点失败:{e}"))?;
        read_score_compute_checkpoint(&conn)?
    } else {
        None
    };
    let score_resume = match checkpoint {
        Some(ScoreComputeCheckpoint {
            resume_key,
            parameters: Some(parameters),
        }) if parameters.adj_type == "qfq" => scoring_compute_resume_key(
            source_path,
            strategy_path,
            &parameters.adj_type,
            &parameters.start_date,
            &parameters.end_date,
        )
        .is_ok_and(|current_key| current_key == resume_key)
        .then_some(parameters),
        _ => None,
    };
    let result_db_continuity = (|source_path: &str,
                                 result_db_range: &RankComputeDbRange|
     -> Result<RankComputeResultContinuity, String> {
        if !result_db_range.exists {
            return Ok(RankComputeResultContinuity {
                checked: false,
                is_continuous: false,
                range_start: None,
                range_end: None,
                expected_trade_dates: 0,
                actual_trade_dates: 0,
                missing_trade_dates_count: 0,
                missing_trade_dates_sample: Vec::new(),
                unexpected_trade_dates_count: 0,
                unexpected_trade_dates_sample: Vec::new(),
            });
        }

        let Some(range_start) = result_db_range.min_trade_date.clone() else {
            return Ok(RankComputeResultContinuity {
                checked: false,
                is_continuous: false,
                range_start: None,
                range_end: None,
                expected_trade_dates: 0,
                actual_trade_dates: 0,
                missing_trade_dates_count: 0,
                missing_trade_dates_sample: Vec::new(),
                unexpected_trade_dates_count: 0,
                unexpected_trade_dates_sample: Vec::new(),
            });
        };
        let Some(range_end) = result_db_range.max_trade_date.clone() else {
            return Ok(RankComputeResultContinuity {
                checked: false,
                is_continuous: false,
                range_start: None,
                range_end: None,
                expected_trade_dates: 0,
                actual_trade_dates: 0,
                missing_trade_dates_count: 0,
                missing_trade_dates_sample: Vec::new(),
                unexpected_trade_dates_count: 0,
                unexpected_trade_dates_sample: Vec::new(),
            });
        };

        let expected_dates: Vec<String> = load_trade_date_list(source_path)?
            .into_iter()
            .filter(|trade_date| trade_date >= &range_start && trade_date <= &range_end)
            .collect();
        let expected_set: HashSet<&str> = expected_dates.iter().map(String::as_str).collect();
        let result_db = result_db_path(source_path);
        let actual_dates = (|db_path: &Path,
                             file_name: &str,
                             table_name: &str|
         -> Result<Vec<String>, String> {
            if !db_path.exists() {
                return Ok(Vec::new());
            }

            let db_path_str = db_path
                .to_str()
                .ok_or_else(|| format!("{file_name} 路径不是有效 UTF-8"))?;
            let conn = crate::data::open_db_readonly(db_path_str)
                .map_err(|e| format!("打开 {file_name} 失败: {e}"))?;
            let table_exists = conn
                .query_row(
                    "SELECT COUNT(*) FROM information_schema.tables WHERE table_name = ?",
                    [table_name],
                    |row| row.get::<_, i64>(0),
                )
                .map_err(|e| format!("检查 {file_name} 表结构失败: {e}"))?;
            if table_exists <= 0 {
                return Ok(Vec::new());
            }

            let sql = format!(
                "SELECT DISTINCT trade_date FROM {table_name} WHERE trade_date IS NOT NULL ORDER BY trade_date"
            );
            let mut stmt = conn
                .prepare(&sql)
                .map_err(|e| format!("准备 {file_name} 交易日列表失败: {e}"))?;
            let mut rows = stmt
                .query([])
                .map_err(|e| format!("读取 {file_name} 交易日列表失败: {e}"))?;
            let mut trade_dates = Vec::new();
            while let Some(row) = rows
                .next()
                .map_err(|e| format!("遍历 {file_name} 交易日列表失败: {e}"))?
            {
                let trade_date: String = row
                    .get(0)
                    .map_err(|e| format!("读取 {file_name} 交易日失败: {e}"))?;
                trade_dates.push(trade_date);
            }
            Ok(trade_dates)
        })(&result_db, "scoring_result.db", "score_summary")?;
        let actual_set: HashSet<&str> = actual_dates.iter().map(String::as_str).collect();

        let missing_dates: Vec<String> = expected_dates
            .iter()
            .filter(|trade_date| !actual_set.contains(trade_date.as_str()))
            .cloned()
            .collect();
        let unexpected_dates: Vec<String> = actual_dates
            .iter()
            .filter(|trade_date| !expected_set.contains(trade_date.as_str()))
            .cloned()
            .collect();

        Ok(RankComputeResultContinuity {
            checked: true,
            is_continuous: missing_dates.is_empty() && unexpected_dates.is_empty(),
            range_start: Some(range_start),
            range_end: Some(range_end),
            expected_trade_dates: expected_dates.len() as u64,
            actual_trade_dates: actual_dates.len() as u64,
            missing_trade_dates_count: missing_dates.len() as u64,
            missing_trade_dates_sample: sample_trade_dates(&missing_dates, 8),
            unexpected_trade_dates_count: unexpected_dates.len() as u64,
            unexpected_trade_dates_sample: sample_trade_dates(&unexpected_dates, 8),
        })
    })(source_path, &result_db_range)?;
    let cyq_db_range = query_trade_date_range(&cyq_db, "cyq.db", "cyq_snapshot")?;
    let (similarity_rank_db, similarity_active_config) = (|db_path: &Path| -> Result<
        (
            RankComputeDbRange,
            Option<super::trigger_similarity::ranking::StrategyTriggerSimilarityActiveConfig>,
        ),
        String,
    > {
        let empty_range = |exists: bool| RankComputeDbRange {
            file_name: "strategy_similarity.db".to_string(),
            table_name: "strategy_trigger_similarity_rank".to_string(),
            exists,
            min_trade_date: None,
            max_trade_date: None,
            distinct_trade_dates: 0,
            row_count: 0,
        };
        if !db_path.exists() {
            return Ok((empty_range(false), None));
        }
        let db_path_str = db_path
            .to_str()
            .ok_or_else(|| "strategy_similarity.db 路径不是有效 UTF-8".to_string())?;
        let conn = crate::data::open_db_readonly(db_path_str)
            .map_err(|e| format!("打开 strategy_similarity.db 失败: {e}"))?;
        let table_exists = conn
        .query_row(
            "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='main' AND table_name='strategy_trigger_similarity_rank'",
            [],
            |row| row.get::<_, i64>(0),
        )
        .map_err(|e| format!("检查走势相似排名表失败: {e}"))? > 0;
        let active_config = get_strategy_trigger_similarity_active_config(&conn)?;
        let Some(config) = active_config.clone() else {
            return Ok((empty_range(table_exists), None));
        };
        if !table_exists {
            return Ok((empty_range(false), Some(config)));
        }
        let config_key = format!(
            "{}:w{}:p{}:h{}:g{}:b{}",
            config.algorithm_version,
            config.window_trade_days,
            config.pool_segments,
            config.outcome_trade_days,
            config.sample_gap_trade_days,
            config.benchmark_index_code
        );
        let range = conn
            .query_row(
                "SELECT MIN(trade_date), MAX(trade_date), COUNT(DISTINCT trade_date), COUNT(*) \
             FROM strategy_trigger_similarity_rank WHERE config_key=?",
                [&config_key],
                |row| {
                    Ok(RankComputeDbRange {
                        file_name: "strategy_similarity.db".to_string(),
                        table_name: "strategy_trigger_similarity_rank".to_string(),
                        exists: true,
                        min_trade_date: row.get(0)?,
                        max_trade_date: row.get(1)?,
                        distinct_trade_dates: row.get::<_, Option<i64>>(2)?.unwrap_or(0) as u64,
                        row_count: row.get::<_, Option<i64>>(3)?.unwrap_or(0) as u64,
                    })
                },
            )
            .map_err(|e| format!("读取走势相似排名库状态失败: {e}"))?;
        Ok((range, Some(config)))
    })(&crate::data::similarity_db_path(
        source_path,
    ))?;
    let cyq_bin_row_count = query_table_row_count(&cyq_db, "cyq.db", "cyq_bin")?;
    let cyq_factor = (|db_path: &Path| -> Result<Option<u64>, String> {
        if !db_path.exists() {
            return Ok(None);
        }

        let db_path_str = db_path
            .to_str()
            .ok_or_else(|| "cyq.db 路径不是有效 UTF-8".to_string())?;
        let conn = crate::data::open_db_readonly(db_path_str)
            .map_err(|e| format!("打开 cyq.db 失败: {e}"))?;
        let table_exists = conn
            .query_row(
                "SELECT COUNT(*) FROM information_schema.tables WHERE table_name = 'cyq_snapshot'",
                [],
                |row| row.get::<_, i64>(0),
            )
            .map_err(|e| format!("检查 cyq.db 表结构失败: {e}"))?;
        if table_exists <= 0 {
            return Ok(None);
        }

        conn.query_row("SELECT MAX(factor) FROM cyq_snapshot", [], |row| {
            row.get::<_, Option<i64>>(0)
        })
        .map(|value| value.map(|item| item.max(0) as u64))
        .map_err(|e| format!("读取 cyq.db 分桶数失败: {e}"))
    })(&cyq_db)?;
    let concept_performance_db = query_trade_date_range(
        &concept_performance_db_path(source_path),
        "concept_performance.db",
        "concept_performance",
    )?;
    let cyq_chen_db_range =
        query_trade_date_range(&cyq_chen_db, "cyq_chen.db", "cyq_chen_snapshot")?;
    let cyq_chen_bin_row_count =
        query_table_row_count(&cyq_chen_db, "cyq_chen.db", "cyq_chen_bin")?;
    let (cyq_chen_warmup_days, cyq_chen_bucket_pct) =
        (|db_path: &Path| -> Result<(Option<u64>, Option<f64>), String> {
            if !db_path.exists() {
                return Ok((None, None));
            }

            let db_path_str = db_path
                .to_str()
                .ok_or_else(|| "cyq_chen.db 路径不是有效 UTF-8".to_string())?;
            let conn = crate::data::open_db_readonly(db_path_str)
                .map_err(|e| format!("打开 cyq_chen.db 失败: {e}"))?;
            let table_exists = conn
        .query_row(
            "SELECT COUNT(*) FROM information_schema.tables WHERE table_name = 'cyq_chen_snapshot'",
            [],
            |row| row.get::<_, i64>(0),
        )
        .map_err(|e| format!("检查 cyq_chen.db 表结构失败: {e}"))?;
            if table_exists <= 0 {
                return Ok((None, None));
            }

            conn.query_row(
                "SELECT MAX(warmup_days), MAX(bucket_pct) FROM cyq_chen_snapshot",
                [],
                |row| {
                    let warmup_days = row.get::<_, Option<i64>>(0)?;
                    let bucket_pct = row.get::<_, Option<f64>>(1)?;
                    Ok((warmup_days.map(|value| value.max(0) as u64), bucket_pct))
                },
            )
            .map_err(|e| format!("读取 cyq_chen.db 参数失败: {e}"))
        })(&cyq_chen_db)?;

    let pending_ranking_rebuilds = if source_db.exists() {
        crate::data::download_state::load_pending_derived_rebuild_ranges(source_path, "ranking")?
    } else {
        Vec::new()
    };
    let suggested_end_date = source_db_range
        .max_trade_date
        .iter()
        .chain(pending_ranking_rebuilds.iter().map(|item| &item.end_date))
        .max()
        .cloned();
    let suggested_start_date = match (
        source_db_range.min_trade_date.as_deref(),
        source_db_range.max_trade_date.as_deref(),
        result_db_range.max_trade_date.as_deref(),
    ) {
        (_, None, _) => None,
        (Some(source_min), Some(_), None) => Some(source_min.to_string()),
        (_, Some(source_max), Some(result_max)) if result_max < source_max => {
            (|db_path: &Path, after_trade_date: &str| -> Result<Option<String>, String> {
                if !db_path.exists() {
                    return Ok(None);
                }

                let db_path_str = db_path
                    .to_str()
                    .ok_or_else(|| "原始库路径不是有效 UTF-8".to_string())?;
                let conn = crate::data::open_db_readonly(db_path_str)
                    .map_err(|e| format!("打开 stock_data.db 失败: {e}"))?;
                let table_exists = conn
        .query_row(
            "SELECT COUNT(*) FROM information_schema.tables WHERE table_name = 'stock_data'",
            [],
            |row| row.get::<_, i64>(0),
        )
        .map_err(|e| format!("检查 stock_data.db 表结构失败: {e}"))?;
                if table_exists <= 0 {
                    return Ok(None);
                }

                conn.query_row(
                    "SELECT MIN(trade_date) FROM stock_data WHERE adj_type='qfq' AND trade_date > ?",
                    [after_trade_date],
                    |row| row.get::<_, Option<String>>(0),
                )
                .map_err(|e| format!("查询下一个交易日失败: {e}"))
            })(&source_db, result_max)?
            .or_else(|| Some(source_max.to_string()))
        }
        (_, Some(source_max), _) => Some(source_max.to_string()),
    };

    Ok(RankComputeStatus {
        source_path: source_path.trim().to_string(),
        similarity_active_config,
        strategy_path: (|source_path: &str, strategy_path: Option<&str>| -> String {
            crate::data::resolve_strategy_path(source_path, strategy_path)
                .display()
                .to_string()
        })(source_path, strategy_path),
        source_db: source_db_range,
        result_db: result_db_range,
        score_resume,
        similarity_rank_db,
        concept_performance_db,
        result_db_continuity,
        cyq_db: cyq_db_range,
        cyq_bin_row_count,
        cyq_factor,
        cyq_chen_db: cyq_chen_db_range,
        cyq_chen_bin_row_count,
        cyq_chen_warmup_days,
        cyq_chen_bucket_pct,
        cyq_chen_rebuild: crate::data::cyq_chen_data::query_cyq_chen_rebuild_status(source_path)?,
        cyq_chen_rebuild_errors: crate::data::cyq_chen_data::query_cyq_chen_rebuild_errors(
            source_path,
        )?,
        suggested_start_date,
        suggested_end_date,
        pending_ranking_rebuilds,
    })
}

pub fn get_ranking_compute_status(
    source_path: &str,
    strategy_path: Option<&str>,
) -> Result<RankComputeStatus, String> {
    let trimmed = source_path.trim();
    if trimmed.is_empty() {
        return Err("数据目录为空，请先到数据管理页确认当前目录".to_string());
    }
    get_rank_compute_status_inner(trimmed, strategy_path)
}

pub fn run_ranking_score_calculation(
    source_path: &str,
    strategy_path: Option<&str>,
    start_date: &str,
    end_date: &str,
    progress_cb: Option<&DownloadProgressCallback<'_>>,
) -> Result<RankComputeRunResult, String> {
    let source_path = source_path.trim().to_string();
    if source_path.is_empty() {
        return Err("数据目录为空，请先到数据管理页确认当前目录".to_string());
    }

    let start_date = normalize_rank_compute_date(start_date, "开始日期")?;
    let end_date = normalize_rank_compute_date(end_date, "结束日期")?;
    if start_date > end_date {
        return Err("开始日期不能晚于结束日期".to_string());
    }

    let started_at = Instant::now();
    let delays = [250, 500, 1_000];
    let mut retries = 0;
    let profile = loop {
        lianghua_model::task::checkpoint()?;
        match scoring_all_to_db(
            &source_path,
            strategy_path,
            "qfq",
            &start_date,
            &end_date,
            progress_cb,
        ) {
            Ok(profile) => break profile,
            Err(error) => {
                let rank_write_failed =
                    ["写入场景排名失败:", "写入总榜排名失败:"]
                        .iter()
                        .any(|prefix| {
                            error.strip_prefix(prefix).is_some_and(|detail| {
                                detail.starts_with("INTERNAL Error:")
                                    || detail.starts_with(
                                        "FATAL Error: Failed: database has been invalidated",
                                    )
                            })
                        });
                let Some(&delay) = delays.get(retries).filter(|_| rank_write_failed) else {
                    return Err(error);
                };
                retries += 1;
                let message = format!(
                    "DuckDB 排名写入失败，将重新打开数据库并重试 {retries}/{}。",
                    delays.len()
                );
                eprintln!("{message} {}", error.lines().next().unwrap_or(&error));
                if let Some(cb) = progress_cb {
                    cb(lianghua_model::DownloadProgress {
                        phase: "score_prepare".to_string(),
                        finished: 0,
                        total: 0,
                        current_label: None,
                        message,
                    });
                }
                std::thread::sleep(std::time::Duration::from_millis(delay));
            }
        }
    };
    let status = get_rank_compute_status_inner(&source_path, strategy_path)?;
    Ok(RankComputeRunResult {
        action: "score".to_string(),
        start_date: Some(start_date),
        end_date: Some(end_date),
        elapsed_ms: started_at.elapsed().as_millis() as u64,
        timings: (|profile: &ScoringRunProfile| -> Vec<RankComputeTimingItem> {
            vec![
                timing_item("init-result-db", "初始化", profile.init_result_db_ms, None),
                timing_item("prepare", "准备", profile.prepare_ms, None),
                timing_item(
                    "compute-and-send-batches",
                    "评分",
                    profile.compute_and_send_batches_ms,
                    None,
                ),
                timing_item(
                    "writer-total",
                    "写库",
                    profile.writer.total_ms,
                    Some("包含等待评分批次".to_string()),
                ),
                timing_item(
                    "writer-drop-indexes",
                    "写库-删索引",
                    profile.writer.drop_indexes_ms,
                    None,
                ),
                timing_item(
                    "writer-attach-source-db",
                    "写库-附加原始库",
                    profile.writer.attach_source_db_ms.unwrap_or_default(),
                    None,
                ),
                timing_item(
                    "writer-delete-range",
                    "写库-删旧数据",
                    profile.writer.delete_range_ms,
                    None,
                ),
                timing_item(
                    "writer-append-batches",
                    "写库-接收/批量写入",
                    profile.writer.receive_and_append_batches_ms,
                    Some(format!("批次 {}", profile.writer.batch_count)),
                ),
                timing_item(
                    "writer-summary-rank",
                    "写库-总榜排名写入",
                    profile.writer.summary_rank_ms,
                    None,
                ),
                timing_item("writer-commit", "写库-提交", profile.writer.commit_ms, None),
                timing_item(
                    "writer-detach-source-db",
                    "写库-卸载原始库",
                    profile.writer.detach_source_db_ms.unwrap_or_default(),
                    None,
                ),
                timing_item(
                    "writer-recreate-indexes",
                    "写库-结果键校验",
                    profile.writer.recreate_indexes_ms,
                    None,
                ),
            ]
        })(&profile),
        warnings: profile.warnings,
        status,
    })
}

pub fn preview_ranking_score_calculation_warnings(
    source_path: &str,
    strategy_path: Option<&str>,
    start_date: &str,
    end_date: &str,
) -> Result<Vec<String>, String> {
    let source_path = source_path.trim().to_string();
    if source_path.is_empty() {
        return Err("数据目录为空，请先到数据管理页确认当前目录".to_string());
    }

    let start_date = normalize_rank_compute_date(start_date, "开始日期")?;
    let end_date = normalize_rank_compute_date(end_date, "结束日期")?;
    if start_date > end_date {
        return Err("开始日期不能晚于结束日期".to_string());
    }

    preview_scoring_runtime_warnings(&source_path, strategy_path, &start_date, &end_date)
}

pub fn run_concept_performance_compute(
    source_path: &str,
) -> Result<ConceptPerformanceComputeResult, String> {
    let source_path = source_path.trim().to_string();
    if source_path.is_empty() {
        return Err("数据目录为空，请先到数据管理页确认当前目录".to_string());
    }

    let started_at = Instant::now();
    let saved_rows = rebuild_concept_performance_all(&source_path)?;
    Ok(ConceptPerformanceComputeResult {
        action: "concept-performance".to_string(),
        elapsed_ms: started_at.elapsed().as_millis() as u64,
        saved_rows,
    })
}

pub fn run_cyq_compute(source_path: &str, factor: usize) -> Result<CyqComputeResult, String> {
    run_cyq_compute_with_range(source_path, factor, None, None)
}

pub fn run_cyq_compute_with_range(
    source_path: &str,
    factor: usize,
    start_date: Option<&str>,
    end_date: Option<&str>,
) -> Result<CyqComputeResult, String> {
    run_cyq_compute_with_range_and_progress(source_path, factor, start_date, end_date, None)
}

pub fn run_cyq_compute_with_range_and_progress(
    source_path: &str,
    factor: usize,
    start_date: Option<&str>,
    end_date: Option<&str>,
    progress_cb: Option<&DownloadProgressCallback<'_>>,
) -> Result<CyqComputeResult, String> {
    let source_path = source_path.trim().to_string();
    if source_path.is_empty() {
        return Err("数据目录为空，请先到数据管理页确认当前目录".to_string());
    }
    if factor < 2 {
        return Err("分桶数必须大于等于 2".to_string());
    }

    let start_date = start_date
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(|value| normalize_rank_compute_date(value, "开始日期"))
        .transpose()?;
    let end_date = end_date
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(|value| normalize_rank_compute_date(value, "结束日期"))
        .transpose()?;
    if let (Some(start_date), Some(end_date)) = (start_date.as_deref(), end_date.as_deref()) {
        if start_date > end_date {
            return Err("开始日期不能晚于结束日期".to_string());
        }
    }

    let started_at = Instant::now();
    let summary = rebuild_cyq_all_with_progress(
        &source_path,
        CyqConfig {
            factor,
            ..CyqConfig::default()
        },
        start_date.as_deref(),
        end_date.as_deref(),
        progress_cb,
    )?;
    Ok(CyqComputeResult {
        action: "cyq".to_string(),
        start_date: summary.start_date,
        end_date: summary.end_date,
        elapsed_ms: started_at.elapsed().as_millis() as u64,
        snapshot_rows: summary.snapshot_rows,
        bin_rows: summary.bin_rows,
        factor: summary.factor,
        range: summary.range,
    })
}

pub fn run_cyq_chen_compute_with_range(
    source_path: &str,
    warmup_days: usize,
    bucket_pct: f64,
    start_date: Option<&str>,
    end_date: Option<&str>,
) -> Result<CyqChenComputeResult, String> {
    run_cyq_chen_compute_with_range_and_progress(
        source_path,
        warmup_days,
        bucket_pct,
        start_date,
        end_date,
        None,
    )
}

pub fn run_cyq_chen_compute_with_range_and_progress(
    source_path: &str,
    warmup_days: usize,
    bucket_pct: f64,
    start_date: Option<&str>,
    end_date: Option<&str>,
    progress_cb: Option<&DownloadProgressCallback<'_>>,
) -> Result<CyqChenComputeResult, String> {
    let source_path = source_path.trim().to_string();
    if source_path.is_empty() {
        return Err("数据目录为空，请先到数据管理页确认当前目录".to_string());
    }
    if !bucket_pct.is_finite() || bucket_pct <= 0.0 {
        return Err("分桶百分比必须是正数".to_string());
    }

    let start_date = start_date
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(|value| normalize_rank_compute_date(value, "开始日期"))
        .transpose()?;
    let end_date = end_date
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(|value| normalize_rank_compute_date(value, "结束日期"))
        .transpose()?;
    if let (Some(start_date), Some(end_date)) = (start_date.as_deref(), end_date.as_deref()) {
        if start_date > end_date {
            return Err("开始日期不能晚于结束日期".to_string());
        }
    }

    let config = ChenChipConfig {
        warmup_days,
        bucket_pct,
    };
    let started_at = Instant::now();
    let summary = rebuild_cyq_chen_all_with_progress(
        &source_path,
        config,
        start_date.as_deref(),
        end_date.as_deref(),
        progress_cb,
    )?;
    Ok(CyqChenComputeResult {
        action: "cyq-chen".to_string(),
        start_date: summary.start_date,
        end_date: summary.end_date,
        elapsed_ms: started_at.elapsed().as_millis() as u64,
        snapshot_rows: summary.snapshot_rows,
        bin_rows: summary.bin_rows,
        warmup_days: summary.warmup_days,
        bucket_pct: summary.bucket_pct,
    })
}

pub fn run_ranking_tiebreak_fill(
    source_path: &str,
    strategy_path: Option<&str>,
) -> Result<RankComputeRunResult, String> {
    let source_path = source_path.trim().to_string();
    if source_path.is_empty() {
        return Err("数据目录为空，请先到数据管理页确认当前目录".to_string());
    }

    let started_at = Instant::now();
    let result_db = result_db_path(&source_path);
    let source_db = source_db_path(&source_path);
    let result_db_str = result_db
        .to_str()
        .ok_or_else(|| "结果库路径不是有效 UTF-8".to_string())?;
    let source_db_str = source_db
        .to_str()
        .ok_or_else(|| "原始库路径不是有效 UTF-8".to_string())?;

    let profile = build_rank_tiebreak(
        result_db_str,
        source_db_str,
        "qfq",
        TieBreakWay::Indicator(load_ranking_sort_settings(&source_path)?),
    )?;
    let status = get_rank_compute_status_inner(&source_path, strategy_path)?;
    Ok(RankComputeRunResult {
        action: "tiebreak".to_string(),
        start_date: None,
        end_date: None,
        elapsed_ms: started_at.elapsed().as_millis() as u64,
        timings: (|profile: &RankTiebreakProfile| -> Vec<RankComputeTimingItem> {
            vec![timing_item("update-rank", "补排名", profile.total_ms, None)]
        })(&profile),
        warnings: Vec::new(),
        status,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ranking_suggestions_stay_incremental_with_historical_rebuild_debt() {
        let directory = std::env::temp_dir().join(format!(
            "lianghua-ranking-debt-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&directory).unwrap();
        let source = directory.to_str().unwrap();
        std::fs::write(
            directory.join("trade_calendar.csv"),
            "cal_date\n20260102\n20260105\n20260106\n20260109\n20260112\n",
        )
        .unwrap();
        let conn = duckdb::Connection::open(source_db_path(source)).unwrap();
        conn.execute_batch("CREATE TABLE stock_data(ts_code VARCHAR, trade_date VARCHAR, adj_type VARCHAR);
            INSERT INTO stock_data VALUES ('A','20260102','qfq'),('A','20260105','qfq'),('A','20260106','qfq'),('A','20260109','qfq'),('A','20260112','qfq'),('INDEX','20100101','ind');
            CREATE TABLE pending_derived_rebuild(component VARCHAR PRIMARY KEY, start_date VARCHAR, end_date VARCHAR);
            INSERT INTO pending_derived_rebuild VALUES ('ranking','20260101','20260111')").unwrap();
        drop(conn);
        let results = duckdb::Connection::open(result_db_path(source)).unwrap();
        results
            .execute_batch(
                "CREATE TABLE score_summary(trade_date VARCHAR);
            INSERT INTO score_summary VALUES ('20260105'),('20260106'),('20260109')",
            )
            .unwrap();
        drop(results);
        let status = get_ranking_compute_status(source, None).unwrap();
        assert_eq!(status.suggested_start_date.as_deref(), Some("20260112"));
        assert_eq!(status.suggested_end_date.as_deref(), Some("20260112"));
        assert_eq!(status.source_db.min_trade_date.as_deref(), Some("20260102"));
        assert_eq!(status.pending_ranking_rebuilds.len(), 1);
        assert!(status.result_db_continuity.is_continuous);
        assert_eq!(status.result_db_continuity.missing_trade_dates_count, 0);
        assert_eq!(status.result_db_continuity.expected_trade_dates, 3);
        crate::data::download_state::clear_pending_derived_rebuild(
            source, "ranking", "20260102", "20260109",
        )
        .unwrap();
        let status = get_ranking_compute_status(source, None).unwrap();
        assert!(status.pending_ranking_rebuilds.is_empty());
        assert_eq!(status.suggested_start_date.as_deref(), Some("20260112"));
        let results = duckdb::Connection::open(result_db_path(source)).unwrap();
        results
            .execute("DELETE FROM score_summary WHERE trade_date='20260106'", [])
            .unwrap();
        drop(results);
        let status = get_ranking_compute_status(source, None).unwrap();
        assert!(!status.result_db_continuity.is_continuous);
        assert_eq!(
            status.result_db_continuity.missing_trade_dates_sample,
            vec!["20260106"]
        );
        assert!(status.score_resume.is_none());
        std::fs::write(directory.join("score_rule.toml"), "rules = []\n").unwrap();
        let key = scoring_compute_resume_key(source, None, "qfq", "20260101", "20260111").unwrap();
        let results = duckdb::Connection::open(result_db_path(source)).unwrap();
        results.execute_batch("CREATE TABLE score_compute_checkpoint(resume_key VARCHAR, start_date VARCHAR, end_date VARCHAR, adj_type VARCHAR)").unwrap();
        results
            .execute(
                "INSERT INTO score_compute_checkpoint VALUES (?, '20260101', '20260111', 'qfq')",
                [key],
            )
            .unwrap();
        drop(results);
        let status = get_ranking_compute_status(source, None).unwrap();
        let parameters = status.score_resume.unwrap();
        assert_eq!(parameters.start_date, "20260101");
        assert_eq!(parameters.end_date, "20260111");
        assert_eq!(status.suggested_start_date.as_deref(), Some("20260112"));
        // A changed input must not offer the old half-finished run as resumable.
        std::fs::write(directory.join("score_rule.toml"), "rules = []\n# changed\n").unwrap();
        let status = get_ranking_compute_status(source, None).unwrap();
        assert!(status.score_resume.is_none());
        std::fs::remove_dir_all(directory).unwrap();
    }
}
