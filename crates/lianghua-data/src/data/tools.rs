use std::collections::HashMap;

use duckdb::{AccessMode, Config, Connection, params, params_from_iter};

pub use crate::data::extras::{
    calc_zhang_pct, inject_constant_num_fields, inject_latest_num_fields,
    inject_stock_extra_fields, load_st_list, load_total_share_map,
};
use crate::data::{
    RowData, SIMILARITY_RUNTIME_FIELDS, ScoreRule, load_trade_date_list,
    similarity_active_config_key, similarity_db_path,
};
use crate::expr::eval::{Runtime, Value};
use crate::expr::validation::{
    estimate_expression_warmup, parse_expression_program, validate_expression_functions,
};

pub use crate::data::chip_fields::*;
pub use crate::data::five_day_fields::*;
pub use crate::data::fundamental_fields::*;
pub use crate::data::sector_fields::*;

#[derive(Clone, Copy, PartialEq, Eq)]
enum SimilaritySourceMode {
    None,
    RankTable,
    SummaryWithDefense,
    SummaryRankOnly,
}

pub struct SimilarityRankFieldInjector {
    conn: Option<Connection>,
    mode: SimilaritySourceMode,
    active_config_key: Option<String>,
}

impl SimilarityRankFieldInjector {
    pub fn try_clone(&self) -> Result<Self, String> {
        Ok(Self {
            conn: self
                .conn
                .as_ref()
                .map(Connection::try_clone)
                .transpose()
                .map_err(|e| format!("克隆相似度读取连接失败:{e}"))?,
            mode: self.mode,
            active_config_key: self.active_config_key.clone(),
        })
    }

    pub fn new(source_dir: &str, enabled: bool) -> Self {
        if !enabled {
            return Self {
                conn: None,
                mode: SimilaritySourceMode::None,
                active_config_key: None,
            };
        }
        let db_path = similarity_db_path(source_dir);
        let conn = db_path
            .exists()
            .then(|| {
                Config::default()
                    .access_mode(AccessMode::ReadOnly)
                    .ok()
                    .and_then(|config| Connection::open_with_flags(db_path, config).ok())
            })
            .flatten()
            .filter(|conn| crate::data::similarity_algorithm_is_current(conn, "").unwrap_or(false));
        let Some(conn) = conn else {
            return Self {
                conn: None,
                mode: SimilaritySourceMode::None,
                active_config_key: None,
            };
        };

        let active_config_key = similarity_active_config_key(&conn, "").ok().flatten();
        let has_rank_table = active_config_key.is_some()
            && conn
                .query_row(
                    "SELECT COUNT(*) > 0 FROM information_schema.columns WHERE table_schema='main' AND table_name='strategy_trigger_similarity_rank' AND column_name='defense_score'",
                    [],
                    |row| row.get::<_, bool>(0),
                )
                .unwrap_or(false);
        if has_rank_table {
            return Self {
                conn: Some(conn),
                mode: SimilaritySourceMode::RankTable,
                active_config_key,
            };
        }

        let has_summary = conn
            .query_row(
                "SELECT COUNT(*) > 0 FROM information_schema.tables WHERE table_schema='main' AND table_name='strategy_trigger_similarity_summary'",
                [],
                |row| row.get::<_, bool>(0),
            )
            .unwrap_or(false);
        if !has_summary {
            return Self {
                conn: None,
                mode: SimilaritySourceMode::None,
                active_config_key: None,
            };
        }
        let has_defense_rank = conn
            .query_row(
                "SELECT COUNT(*) > 0 FROM information_schema.columns WHERE table_schema='main' AND table_name='strategy_trigger_similarity_summary' AND column_name='defense_rank'",
                [],
                |row| row.get::<_, bool>(0),
            )
            .unwrap_or(false);
        Self {
            conn: Some(conn),
            mode: if has_defense_rank {
                SimilaritySourceMode::SummaryWithDefense
            } else {
                SimilaritySourceMode::SummaryRankOnly
            },
            active_config_key: None,
        }
    }

    pub fn inject(&self, row_data: &mut RowData, ts_code: &str) -> Result<(), String> {
        let len = row_data.trade_dates.len();
        let mut cols: [Vec<Option<f64>>; 8] = std::array::from_fn(|_| vec![None; len]);
        if let (Some(conn), Some(first_date), Some(last_date)) = (
            &self.conn,
            row_data.trade_dates.first(),
            row_data.trade_dates.last(),
        ) {
            let date_index = row_data
                .trade_dates
                .iter()
                .enumerate()
                .map(|(index, trade_date)| (trade_date.as_str(), index))
                .collect::<HashMap<_, _>>();
            match self.mode {
                SimilaritySourceMode::None => {}
                SimilaritySourceMode::RankTable => {
                    if let Some(config_key) = self.active_config_key.as_deref()
                        && let Ok(mut stmt) = conn.prepare_cached(
                            "SELECT trade_date, rank, defense_rank, ranking_score, defense_score, \
                             prediction_signal, defense_signal, expected_s15_rate, expected_peak_close_pct \
                             FROM strategy_trigger_similarity_rank \
                             WHERE config_key=? AND ts_code=? AND trade_date>=? AND trade_date<=?",
                        )
                        && let Ok(mut rows) =
                            stmt.query(params![config_key, ts_code, first_date, last_date])
                    {
                        while let Ok(Some(row)) = rows.next() {
                            let Ok(trade_date) = row.get::<_, String>(0) else {
                                continue;
                            };
                            let Some(index) = date_index.get(trade_date.as_str()).copied() else {
                                continue;
                            };
                            cols[0][index] =
                                row.get::<_, Option<i64>>(1).ok().flatten().map(|v| v as f64);
                            cols[1][index] =
                                row.get::<_, Option<i64>>(2).ok().flatten().map(|v| v as f64);
                            cols[2][index] = row.get::<_, Option<f64>>(3).ok().flatten();
                            cols[3][index] = row.get::<_, Option<f64>>(4).ok().flatten();
                            cols[4][index] = row.get::<_, Option<f64>>(5).ok().flatten();
                            cols[5][index] = row.get::<_, Option<f64>>(6).ok().flatten();
                            cols[6][index] = row.get::<_, Option<f64>>(7).ok().flatten();
                            cols[7][index] = row.get::<_, Option<f64>>(8).ok().flatten();
                        }
                    }
                }
                SimilaritySourceMode::SummaryWithDefense | SimilaritySourceMode::SummaryRankOnly => {
                    let sql = if self.mode == SimilaritySourceMode::SummaryWithDefense {
                        "SELECT trade_date, rank, defense_rank FROM strategy_trigger_similarity_summary WHERE ts_code=? AND trade_date>=? AND trade_date<=?"
                    } else {
                        "SELECT trade_date, rank, CAST(NULL AS BIGINT) FROM strategy_trigger_similarity_summary WHERE ts_code=? AND trade_date>=? AND trade_date<=?"
                    };
                    if let Ok(mut stmt) = conn.prepare_cached(sql)
                        && let Ok(mut rows) = stmt.query(params![ts_code, first_date, last_date])
                    {
                        while let Ok(Some(row)) = rows.next() {
                            let (Ok(trade_date), Ok(rank), Ok(defense_rank)) = (
                                row.get::<_, String>(0),
                                row.get::<_, Option<i64>>(1),
                                row.get::<_, Option<i64>>(2),
                            ) else {
                                continue;
                            };
                            if let Some(index) = date_index.get(trade_date.as_str()).copied() {
                                cols[0][index] = rank.map(|value| value as f64);
                                cols[1][index] = defense_rank.map(|value| value as f64);
                            }
                        }
                    }
                }
            }
        }
        for (key, series) in SIMILARITY_RUNTIME_FIELDS.into_iter().zip(cols) {
            row_data.cols.insert(key.to_string(), series);
        }
        row_data.validate()
    }

    pub fn inject_batch(&self, stock_rows: &mut [(String, RowData)]) -> Result<(), String> {
        for (_, row_data) in stock_rows.iter_mut() {
            let len = row_data.trade_dates.len();
            for key in SIMILARITY_RUNTIME_FIELDS {
                row_data.cols.insert(key.to_string(), vec![None; len]);
            }
        }
        let Some(conn) = &self.conn else {
            return Ok(());
        };
        if self.mode == SimilaritySourceMode::None {
            return Ok(());
        }
        let Some(first_date) = stock_rows
            .iter()
            .filter_map(|(_, row)| row.trade_dates.first())
            .min()
            .cloned()
        else {
            return Ok(());
        };
        let Some(last_date) = stock_rows
            .iter()
            .filter_map(|(_, row)| row.trade_dates.last())
            .max()
            .cloned()
        else {
            return Ok(());
        };
        let placeholders = std::iter::repeat_n("?", stock_rows.len())
            .collect::<Vec<_>>()
            .join(", ");
        let stock_index = stock_rows
            .iter()
            .enumerate()
            .map(|(index, (ts_code, _))| (ts_code.clone(), index))
            .collect::<HashMap<_, _>>();

        match self.mode {
            SimilaritySourceMode::None => {}
            SimilaritySourceMode::RankTable => {
                let Some(config_key) = self.active_config_key.as_deref() else {
                    return Ok(());
                };
                let sql = format!(
                    "SELECT ts_code, trade_date, rank, defense_rank, ranking_score, defense_score, \
                     prediction_signal, defense_signal, expected_s15_rate, expected_peak_close_pct \
                     FROM strategy_trigger_similarity_rank \
                     WHERE config_key=? AND ts_code IN ({placeholders}) AND trade_date>=? AND trade_date<=?"
                );
                let mut query_params = Vec::with_capacity(stock_rows.len() + 3);
                query_params.push(config_key.to_string());
                query_params.extend(stock_rows.iter().map(|(ts_code, _)| ts_code.clone()));
                query_params.push(first_date);
                query_params.push(last_date);
                let mut stmt = conn
                    .prepare(&sql)
                    .map_err(|e| format!("预编译批量相似指标查询失败: {e}"))?;
                let mut rows = stmt
                    .query(params_from_iter(query_params.iter()))
                    .map_err(|e| format!("批量查询相似指标失败: {e}"))?;
                while let Some(row) = rows
                    .next()
                    .map_err(|e| format!("读取批量相似指标失败: {e}"))?
                {
                    let ts_code: String = row
                        .get(0)
                        .map_err(|e| format!("读取相似指标代码失败: {e}"))?;
                    let trade_date: String = row
                        .get(1)
                        .map_err(|e| format!("读取相似指标日期失败: {e}"))?;
                    let Some((_, row_data)) = stock_index
                        .get(&ts_code)
                        .and_then(|index| stock_rows.get_mut(*index))
                    else {
                        continue;
                    };
                    if let Ok(index) = row_data.trade_dates.binary_search(&trade_date) {
                        let vals: [Option<f64>; 8] = [
                            row.get::<_, Option<i64>>(2)
                                .map_err(|e| format!("读取相似排名失败: {e}"))?
                                .map(|v| v as f64),
                            row.get::<_, Option<i64>>(3)
                                .map_err(|e| format!("读取防守相似排名失败: {e}"))?
                                .map(|v| v as f64),
                            row.get::<_, Option<f64>>(4)
                                .map_err(|e| format!("读取同波优势分失败: {e}"))?,
                            row.get::<_, Option<f64>>(5)
                                .map_err(|e| format!("读取防守排雷分失败: {e}"))?,
                            row.get::<_, Option<f64>>(6)
                                .map_err(|e| format!("读取收缩超额失败: {e}"))?,
                            row.get::<_, Option<f64>>(7)
                                .map_err(|e| format!("读取爆雷率失败: {e}"))?,
                            row.get::<_, Option<f64>>(8)
                                .map_err(|e| format!("读取冲高15%率失败: {e}"))?,
                            row.get::<_, Option<f64>>(9)
                                .map_err(|e| format!("读取峰值收盘涨幅失败: {e}"))?,
                        ];
                        for (key, val) in SIMILARITY_RUNTIME_FIELDS.into_iter().zip(vals) {
                            if let Some(series) = row_data.cols.get_mut(key) {
                                series[index] = val;
                            }
                        }
                    }
                }
            }
            SimilaritySourceMode::SummaryWithDefense | SimilaritySourceMode::SummaryRankOnly => {
                let def_expr = if self.mode == SimilaritySourceMode::SummaryWithDefense {
                    "defense_rank"
                } else {
                    "CAST(NULL AS BIGINT)"
                };
                let sql = format!(
                    "SELECT ts_code, trade_date, rank, {def_expr} FROM strategy_trigger_similarity_summary \
                     WHERE ts_code IN ({placeholders}) AND trade_date>=? AND trade_date<=?"
                );
                let mut query_params = stock_rows
                    .iter()
                    .map(|(ts_code, _)| ts_code.clone())
                    .collect::<Vec<_>>();
                query_params.push(first_date);
                query_params.push(last_date);
                let mut stmt = conn
                    .prepare(&sql)
                    .map_err(|e| format!("预编译批量相似排名查询失败: {e}"))?;
                let mut rows = stmt
                    .query(params_from_iter(query_params.iter()))
                    .map_err(|e| format!("批量查询相似排名失败: {e}"))?;
                while let Some(row) = rows
                    .next()
                    .map_err(|e| format!("读取批量相似排名失败: {e}"))?
                {
                    let ts_code: String = row
                        .get(0)
                        .map_err(|e| format!("读取相似排名代码失败: {e}"))?;
                    let trade_date: String = row
                        .get(1)
                        .map_err(|e| format!("读取相似排名日期失败: {e}"))?;
                    let rank: Option<i64> =
                        row.get(2).map_err(|e| format!("读取相似排名失败: {e}"))?;
                    let defense_rank: Option<i64> = row
                        .get(3)
                        .map_err(|e| format!("读取防守相似排名失败: {e}"))?;
                    let Some((_, row_data)) = stock_index
                        .get(&ts_code)
                        .and_then(|index| stock_rows.get_mut(*index))
                    else {
                        continue;
                    };
                    if let Ok(index) = row_data.trade_dates.binary_search(&trade_date) {
                        if let Some(series) = row_data.cols.get_mut("S_RANK") {
                            series[index] = rank.map(|value| value as f64);
                        }
                        if let Some(series) = row_data.cols.get_mut("S_DEF_RANK") {
                            series[index] = defense_rank.map(|value| value as f64);
                        }
                    }
                }
            }
        }
        for (_, row_data) in stock_rows {
            row_data.validate()?;
        }
        Ok(())
    }
}

pub fn warmup_rows_estimate(
    source_dir: &str,
    strategy_path: Option<&str>,
) -> Result<usize, String> {
    let rules = ScoreRule::load_rules_with_strategy_path(source_dir, strategy_path)?;
    let mut all_expr_max_need = 0;

    for rule in rules {
        for expr_src in
            std::iter::once(rule.when.as_str()).chain(rule.fields.values().map(String::as_str))
        {
            let stmts = parse_expression_program(expr_src)
                .map_err(|e| format!("表达式解析错误在{}:{}", e.idx, e.msg))?;
            validate_expression_functions(&stmts)?;
            all_expr_max_need = all_expr_max_need.max(estimate_expression_warmup(&stmts)?);
        }
    }

    Ok(all_expr_max_need)
}

pub fn calc_query_start_date(
    source_dir: &str,
    warmup_need: usize,
    ori_start_date: &str,
) -> Result<String, String> {
    let trade_dates = load_trade_date_list(source_dir)?;
    let anchor_idx = match trade_dates.binary_search_by(|d| d.as_str().cmp(ori_start_date)) {
        Ok(i) => i,
        Err(i) => i,
    };

    if anchor_idx >= trade_dates.len() {
        return Err(format!("起始日期{ori_start_date}晚于交易日历最后一天"));
    }

    let start_idx = anchor_idx.saturating_sub(warmup_need);
    Ok(trade_dates[start_idx].clone())
}

pub fn calc_query_need_rows(
    source_dir: &str,
    warmup_need: usize,
    start_date: &str,
    end_date: &str,
) -> Result<usize, String> {
    let trade_dates = load_trade_date_list(source_dir)?;
    let start_idx = match trade_dates.binary_search_by(|d| d.as_str().cmp(start_date)) {
        Ok(i) => i,
        Err(i) => i,
    };

    if start_idx >= trade_dates.len() {
        return Err(format!("起始日期{start_date}晚于交易日历最后一天"));
    }

    let end_exclusive = match trade_dates.binary_search_by(|d| d.as_str().cmp(end_date)) {
        Ok(i) => i + 1,
        Err(i) => i,
    };

    let range_need = end_exclusive.saturating_sub(start_idx);
    Ok((warmup_need + range_need).max(1))
}

pub fn rt_max_len(rt: &Runtime) -> usize {
    let mut max_len = 1;
    for v in rt.vars.values() {
        let len = Value::len_of(v);
        if len > max_len {
            max_len = len;
        }
    }
    max_len
}

#[cfg(test)]
mod tests {
    use std::collections::{HashMap, HashSet};

    use super::{
        CyqChenFieldInjector, SimilarityRankFieldInjector, inject_optional_cyq_chen_fields,
        inject_stock_extra_fields,
    };
    use crate::data::RowData;

    #[test]
    fn stock_extra_fields_does_not_estimate_market_cap_without_price_anchor() {
        let mut row_data = RowData {
            trade_dates: vec!["20240102".to_string(), "20240103".to_string()],
            cols: HashMap::from([("C".to_string(), vec![Some(10.0), Some(12.0)])]),
        };

        inject_stock_extra_fields(&mut row_data, "000001.SZ", false, Some(20_000.0))
            .expect("inject stock extra fields");

        assert_eq!(
            row_data.cols.get("TOTAL_MV_YI").map(Vec::as_slice),
            Some([None, None].as_slice())
        );
    }

    #[test]
    fn stock_extra_fields_preserves_estimated_market_cap_when_share_count_differs() {
        let mut row_data = RowData {
            trade_dates: vec!["20240102".to_string(), "20240103".to_string()],
            cols: HashMap::from([
                ("C".to_string(), vec![Some(10.0), Some(12.0)]),
                ("TOTAL_SHARE".to_string(), vec![Some(30_000.0), None]),
                ("TOTAL_MV_YI".to_string(), vec![Some(100.0), Some(120.0)]),
            ]),
        };

        inject_stock_extra_fields(&mut row_data, "000001.SZ", false, Some(20_000.0))
            .expect("inject stock extra fields");

        assert_eq!(
            row_data.cols.get("TOTAL_MV_YI").map(Vec::as_slice),
            Some([Some(100.0), Some(120.0)].as_slice())
        );
    }

    #[test]
    fn stock_extra_fields_distinguishes_board_ids_and_keeps_unknown_empty() {
        for (ts_code, expected) in [
            ("600000.SH", Some(1.0)),
            ("300001.SZ", Some(2.0)),
            ("688001.SH", Some(3.0)),
            ("830001.BJ", Some(4.0)),
            ("000001.HK", None),
        ] {
            let mut row_data = RowData {
                trade_dates: vec!["20240102".to_string()],
                cols: HashMap::from([("C".to_string(), vec![Some(10.0)])]),
            };
            inject_stock_extra_fields(&mut row_data, ts_code, false, None)
                .expect("inject stock extra fields");
            assert_eq!(row_data.cols["BOARD_ID"], [expected]);
        }
    }

    #[test]
    fn similarity_rank_field_aligns_saved_daily_summary_by_trade_date() {
        let source_dir = std::env::temp_dir().join(format!(
            "lianghua-similarity-rank-injector-{}",
            std::process::id()
        ));
        std::fs::create_dir_all(&source_dir).expect("create temp source directory");
        let source_path = source_dir.to_str().expect("utf8 path");
        let mut missing_row = RowData {
            trade_dates: vec!["20240102".to_string(), "20240103".to_string()],
            cols: HashMap::from([("C".to_string(), vec![Some(10.0), Some(11.0)])]),
        };
        SimilarityRankFieldInjector::new(source_path, true)
            .inject(&mut missing_row, "000001.SZ")
            .expect("missing similarity db does not block injection");
        assert_eq!(missing_row.cols["S_RANK"], vec![None, None]);
        assert!(!source_dir.join("strategy_similarity.db").exists());

        let conn = duckdb::Connection::open(source_dir.join("strategy_similarity.db"))
            .expect("open similarity db");
        drop(conn);
        let mut missing_batch = vec![("000001.SZ".to_string(), missing_row)];
        SimilarityRankFieldInjector::new(source_path, true)
            .inject_batch(&mut missing_batch)
            .expect("missing similarity table does not block injection");
        assert_eq!(missing_batch[0].1.cols["S_RANK"], vec![None, None]);
        let mut runtime = crate::data::runtime::row_into_rt(missing_batch.pop().unwrap().1)
            .expect("runtime accepts missing similarity ranks");
        runtime
            .eval_program(&super::parse_expression_program("S_RANK <= 100 OR C > 0").unwrap())
            .expect("expression accepts missing similarity ranks");

        let conn = duckdb::Connection::open(source_dir.join("strategy_similarity.db"))
            .expect("reopen similarity db");
        conn.execute_batch(
            "CREATE TABLE strategy_trigger_similarity_summary (trade_date VARCHAR, ts_code VARCHAR, rank BIGINT);\
             INSERT INTO strategy_trigger_similarity_summary VALUES ('20240103', '000001.SZ', 7);",
        )
        .expect("seed similarity summary");
        conn.execute_batch("CREATE TABLE strategy_trigger_similarity_active_config(id INTEGER, algorithm_version VARCHAR)").unwrap();
        conn.execute(
            "INSERT INTO strategy_trigger_similarity_active_config VALUES (1, ?)",
            [crate::data::SIMILARITY_ALGORITHM_VERSION],
        )
        .unwrap();
        drop(conn);

        let mut row_data = RowData {
            trade_dates: vec!["20240102".to_string(), "20240103".to_string()],
            cols: HashMap::from([("C".to_string(), vec![Some(10.0), Some(11.0)])]),
        };
        let mut stock_rows = vec![("000001.SZ".to_string(), row_data)];
        SimilarityRankFieldInjector::new(source_dir.to_str().expect("utf8 path"), true)
            .inject_batch(&mut stock_rows)
            .expect("inject similarity rank");
        row_data = stock_rows.pop().expect("one stock").1;

        assert_eq!(
            row_data.cols.get("S_RANK").map(Vec::as_slice),
            Some([None, Some(7.0)].as_slice())
        );
        let conn = duckdb::Connection::open(source_dir.join("strategy_similarity.db")).unwrap();
        conn.execute_batch(
            "DROP TABLE strategy_trigger_similarity_active_config; \
             CREATE TABLE strategy_trigger_similarity_active_config(id INTEGER, config_key VARCHAR, algorithm_version VARCHAR); \
             CREATE TABLE strategy_trigger_similarity_rank( \
                 trade_date VARCHAR, config_key VARCHAR, ts_code VARCHAR, \
                 rank BIGINT, defense_rank BIGINT, ranking_score DOUBLE, defense_score DOUBLE, \
                 prediction_signal DOUBLE, defense_signal DOUBLE, expected_s15_rate DOUBLE, expected_peak_close_pct DOUBLE \
             );",
        )
        .unwrap();
        conn.execute(
            "INSERT INTO strategy_trigger_similarity_active_config VALUES (1, 'cfg1', ?)",
            [crate::data::SIMILARITY_ALGORITHM_VERSION],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO strategy_trigger_similarity_rank VALUES ('20240103', 'cfg1', '000001.SZ', 5, 12, 88.5, 76.0, 1.45, 0.18, 0.22, 9.5)",
            [],
        )
        .unwrap();
        drop(conn);

        let mut full_rows = vec![(
            "000001.SZ".to_string(),
            RowData {
                trade_dates: vec!["20240102".to_string(), "20240103".to_string()],
                cols: HashMap::from([("C".to_string(), vec![Some(10.0), Some(11.0)])]),
            },
        )];
        SimilarityRankFieldInjector::new(source_path, true)
            .inject_batch(&mut full_rows)
            .expect("inject full 8 similarity fields");
        let full = &full_rows[0].1;
        assert_eq!(full.cols["S_RANK"], vec![None, Some(5.0)]);
        assert_eq!(full.cols["S_DEF_RANK"], vec![None, Some(12.0)]);
        assert_eq!(full.cols["S_ADV_SCORE"], vec![None, Some(88.5)]);
        assert_eq!(full.cols["S_DEF_SCORE"], vec![None, Some(76.0)]);
        assert_eq!(full.cols["S_BMV"], vec![None, Some(1.45)]);
        assert_eq!(full.cols["S_DD8"], vec![None, Some(0.18)]);
        assert_eq!(full.cols["S_S15"], vec![None, Some(0.22)]);
        assert_eq!(full.cols["S_PEAK"], vec![None, Some(9.5)]);

        let conn = duckdb::Connection::open(source_dir.join("strategy_similarity.db")).unwrap();
        conn.execute(
            "UPDATE strategy_trigger_similarity_active_config SET algorithm_version='old'",
            [],
        )
        .unwrap();
        drop(conn);
        SimilarityRankFieldInjector::new(source_path, true)
            .inject(&mut row_data, "000001.SZ")
            .unwrap();
        assert_eq!(row_data.cols["S_RANK"], vec![None, None]);
        assert_eq!(row_data.cols["S_ADV_SCORE"], vec![None, None]);
        std::fs::remove_dir_all(source_dir).expect("remove temp source directory");
    }

    #[test]
    fn chip_features_inject_nulls_versions_and_batch_alignment() {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let directory = std::env::temp_dir().join(format!(
            "lianghua-chip-features-{}-{nanos}",
            std::process::id()
        ));
        std::fs::create_dir_all(&directory).unwrap();
        let db_path = directory.join("cyq_chen.db");
        crate::data::cyq_chen_data::init_cyq_chen_db(&db_path).unwrap();
        let conn = duckdb::Connection::open(&db_path).unwrap();
        let age_v1 = r#"{"version":1,"tradeDate":"20240102","observedDays":1,"clock":"quoteUpdates","model":"mixedProportionalSurvival","totalMass":100,"masses":[0,0,0,0,0,100],"new5Pct":0,"knownGe20Pct":null,"initialPct":100,"holderAgePcts":[[25,null,75],[10,null,90]]}"#;
        let age_bad_ver = r#"{"version":99,"tradeDate":"20240103","observedDays":2,"clock":"quoteUpdates","model":"mixedProportionalSurvival","totalMass":100,"masses":[5,0,90,0,0,5],"new5Pct":5,"knownGe20Pct":90,"initialPct":5,"holderAgePcts":[[50,40,10],[20,60,20]]}"#;
        conn.execute(
            "INSERT INTO cyq_chen_meta VALUES ('feature_version', ?)",
            [crate::data::cyq_chen::CYQ_CHEN_FEATURE_VERSION.to_string()],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO cyq_chen_snapshot(ts_code, trade_date, adj_type, total_profit_ratio, trap_coef, real_loss20, feature_version, age_summary, main_bought, main_sold) VALUES
             ('000001.SZ','20240102','qfq',0.6,2.5,NULL,?,?,2,1),
             ('000001.SZ','20240103','qfq',0.7,0.8,0.4,1,?,NULL,NULL),
             ('000002.SZ','20240103','qfq',0.4,0.5,0.01,?,NULL,NULL,NULL)",
            duckdb::params![
                crate::data::cyq_chen::CYQ_CHEN_FEATURE_VERSION,
                age_v1,
                age_bad_ver,
                crate::data::cyq_chen::CYQ_CHEN_FEATURE_VERSION,
            ],
        )
        .unwrap();
        drop(conn);

        let row = || RowData {
            trade_dates: vec![
                "20240102".to_string(),
                "20240103".to_string(),
                "20240104".to_string(),
            ],
            cols: HashMap::new(),
        };

        let keys = HashSet::from([
            "CYQ_TPR".to_string(),
            "CYQ_TRAP_COEF".to_string(),
            "CYQ_REAL_LOSS20".to_string(),
            "CYQ_AGE_NEW5".to_string(),
            "CYQ_AGE_KNOWN_GE20".to_string(),
            "CYQ_AGE_INITIAL".to_string(),
            "CYQ_MAIN_AGE_NEW5".to_string(),
            "CYQ_RETAIL_AGE_NEW5".to_string(),
            "CYQ_MAIN_BOUGHT".to_string(),
            "CYQ_MAIN_SOLD".to_string(),
        ]);
        let injector = CyqChenFieldInjector::new(directory.to_str().unwrap(), &keys);
        let mut single = row();
        assert!(injector.inject(&mut single, "000001.SZ").is_empty());
        let mut batch = vec![
            ("000001.SZ".to_string(), row()),
            ("000002.SZ".to_string(), row()),
        ];
        assert!(injector.inject_batch(&mut batch).is_empty());
        assert_eq!(single.cols, batch[0].1.cols);
        assert_eq!(single.cols["CYQ_TPR"], vec![Some(0.6), None, None]);
        assert_eq!(batch[1].1.cols["CYQ_TPR"], vec![None, Some(0.4), None]);
        assert_eq!(single.cols["CYQ_TRAP_COEF"], vec![Some(2.5), None, None]);
        assert_eq!(single.cols["CYQ_REAL_LOSS20"], vec![None, None, None]);
        assert_eq!(
            batch[1].1.cols["CYQ_REAL_LOSS20"],
            vec![None, Some(0.01), None]
        );
        assert_eq!(single.cols["CYQ_AGE_NEW5"], vec![Some(0.0), None, None]);
        assert_eq!(
            single.cols["CYQ_AGE_INITIAL"],
            vec![Some(100.0), None, None]
        );
        assert_eq!(single.cols["CYQ_AGE_KNOWN_GE20"], vec![None, None, None]);
        assert_eq!(
            single.cols["CYQ_MAIN_AGE_NEW5"],
            vec![Some(25.0), None, None]
        );
        assert_eq!(
            single.cols["CYQ_RETAIL_AGE_NEW5"],
            vec![Some(10.0), None, None]
        );
        assert_eq!(single.cols["CYQ_MAIN_BOUGHT"], vec![Some(2.0), None, None]);
        assert_eq!(single.cols["CYQ_MAIN_SOLD"], vec![Some(1.0), None, None]);

        let program = crate::expr::validation::parse_expression_program(
            "CYQ_TRAP_COEF > 0.2 AND CYQ_AGE_NEW5 < 30 AND CYQ_AGE_KNOWN_GE20 > 40 AND CYQ_AGE_INITIAL < 10",
        )
        .unwrap();
        assert_eq!(
            super::collect_used_cyq_chen_runtime_keys(&[&program]),
            HashSet::from([
                "CYQ_TRAP_COEF".into(),
                "CYQ_AGE_NEW5".into(),
                "CYQ_AGE_KNOWN_GE20".into(),
                "CYQ_AGE_INITIAL".into(),
            ])
        );
        drop(injector);

        // Stale feature_version emits warning and yields null series.
        let conn = duckdb::Connection::open(&db_path).unwrap();
        conn.execute("UPDATE cyq_chen_meta SET value = '1'", [])
            .unwrap();
        drop(conn);
        let mut stale = row();
        let stale_keys = HashSet::from(["CYQ_TRAP_COEF".to_string()]);
        assert!(
            !CyqChenFieldInjector::new(directory.to_str().unwrap(), &stale_keys)
                .inject(&mut stale, "000001.SZ")
                .is_empty()
        );
        assert_eq!(stale.cols["CYQ_TRAP_COEF"], vec![None, None, None]);
        std::fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn optional_cyq_chen_fields_inject_empty_series_when_db_is_missing() {
        let mut row_data = RowData {
            trade_dates: vec!["20240102".to_string(), "20240103".to_string()],
            cols: HashMap::from([("C".to_string(), vec![Some(10.0), Some(12.0)])]),
        };
        let used_keys = HashSet::from(["CYQ_TPR".to_string()]);
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let missing_source_dir = std::env::temp_dir().join(format!(
            "lianghua-missing-cyq-chen-{}-{nanos}",
            std::process::id()
        ));

        let warnings = inject_optional_cyq_chen_fields(
            &mut row_data,
            missing_source_dir.to_str().expect("utf8 temp path"),
            "000001.SZ",
            &used_keys,
        );

        assert!(!warnings.is_empty());
        assert_eq!(
            row_data.cols.get("CYQ_TPR").map(Vec::as_slice),
            Some([None, None].as_slice())
        );
        row_data.validate().expect("row shape remains valid");
    }
}
