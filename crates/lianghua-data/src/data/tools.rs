use std::collections::HashMap;

use duckdb::{AccessMode, Config, Connection, params, params_from_iter};

pub use crate::data::extras::{
    calc_zhang_pct, inject_constant_num_fields, inject_latest_num_fields,
    inject_stock_extra_fields, load_st_list, load_total_share_map,
};
use crate::data::{RowData, ScoreRule, load_trade_date_list, similarity_db_path};
use crate::expr::eval::{Runtime, Value};
use crate::expr::validation::{
    estimate_expression_warmup, parse_expression_program, validate_expression_functions,
};

pub use crate::data::chip_fields::*;
pub use crate::data::fundamental_fields::*;

pub struct SimilarityRankFieldInjector {
    conn: Option<Connection>,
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
        })
    }

    pub fn new(source_dir: &str, enabled: bool) -> Self {
        if !enabled {
            return Self { conn: None };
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
            .flatten();
        let conn = conn.filter(|conn| {
                if !crate::data::similarity_algorithm_is_current(conn, "").unwrap_or(false) { return false; }
            conn.query_row(
                "SELECT COUNT(*) > 0 FROM information_schema.tables WHERE table_schema='main' AND table_name='strategy_trigger_similarity_summary'",
                [],
                |row| row.get::<_, bool>(0),
            )
            .unwrap_or(false)
        });
        Self { conn }
    }

    pub fn inject(&self, row_data: &mut RowData, ts_code: &str) -> Result<(), String> {
        let mut series = vec![None; row_data.trade_dates.len()];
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
            if let Ok(mut stmt) = conn.prepare_cached(
                "SELECT trade_date, rank FROM strategy_trigger_similarity_summary WHERE ts_code=? AND trade_date>=? AND trade_date<=?",
            ) && let Ok(mut rows) = stmt.query(params![ts_code, first_date, last_date]) {
                while let Ok(Some(row)) = rows.next() {
                    let (Ok(trade_date), Ok(rank)) = (
                        row.get::<_, String>(0),
                        row.get::<_, Option<i64>>(1),
                    ) else {
                        continue;
                    };
                    if let Some(index) = date_index.get(trade_date.as_str()).copied() {
                        series[index] = rank.map(|value| value as f64);
                    }
                }
            }
        }
        row_data.cols.insert("S_RANK".to_string(), series);
        row_data.validate()
    }

    pub fn inject_batch(&self, stock_rows: &mut [(String, RowData)]) -> Result<(), String> {
        for (_, row_data) in stock_rows.iter_mut() {
            row_data
                .cols
                .insert("S_RANK".to_string(), vec![None; row_data.trade_dates.len()]);
        }
        let Some(conn) = &self.conn else {
            return Ok(());
        };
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
        let sql = format!(
            "SELECT ts_code, trade_date, rank FROM strategy_trigger_similarity_summary \
             WHERE ts_code IN ({placeholders}) AND trade_date>=? AND trade_date<=?"
        );
        let mut query_params = stock_rows
            .iter()
            .map(|(ts_code, _)| ts_code.clone())
            .collect::<Vec<_>>();
        query_params.push(first_date);
        query_params.push(last_date);
        let stock_index = stock_rows
            .iter()
            .enumerate()
            .map(|(index, (ts_code, _))| (ts_code.clone(), index))
            .collect::<HashMap<_, _>>();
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
            let rank: Option<i64> = row.get(2).map_err(|e| format!("读取相似排名失败: {e}"))?;
            let Some((_, row_data)) = stock_index
                .get(&ts_code)
                .and_then(|index| stock_rows.get_mut(*index))
            else {
                continue;
            };
            if let Ok(index) = row_data.trade_dates.binary_search(&trade_date)
                && let Some(series) = row_data.cols.get_mut("S_RANK")
            {
                series[index] = rank.map(|value| value as f64);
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
        std::fs::remove_dir_all(source_dir).expect("remove temp source directory");
    }

    #[test]
    fn cyq_chen_batch_injection_aligns_stocks_and_dates() {
        let source_dir = std::env::temp_dir().join(format!(
            "lianghua-cyq-chen-batch-injector-{}",
            std::process::id()
        ));
        std::fs::create_dir_all(&source_dir).expect("create temp source directory");
        let conn = duckdb::Connection::open(source_dir.join("cyq_chen.db")).expect("open chip db");
        conn.execute_batch(
            "CREATE TABLE cyq_chen_meta(key VARCHAR,value VARCHAR); INSERT INTO cyq_chen_meta VALUES('feature_version','3'); CREATE TABLE cyq_chen_snapshot (ts_code VARCHAR, trade_date VARCHAR, adj_type VARCHAR, total_profit_ratio DOUBLE, feature_version INTEGER DEFAULT 3);\
             INSERT INTO cyq_chen_snapshot(ts_code,trade_date,adj_type,total_profit_ratio) VALUES ('000001.SZ', '20240103', 'qfq', 0.7), ('000002.SZ', '20240102', 'qfq', 0.4);",
        )
        .expect("seed chip snapshots");
        drop(conn);

        let row = || RowData {
            trade_dates: vec!["20240102".to_string(), "20240103".to_string()],
            cols: HashMap::from([("C".to_string(), vec![Some(10.0), Some(11.0)])]),
        };
        let mut stock_rows = vec![
            ("000001.SZ".to_string(), row()),
            ("000002.SZ".to_string(), row()),
        ];
        let injector = CyqChenFieldInjector::new(
            source_dir.to_str().expect("utf8 path"),
            &HashSet::from(["CYQ_TPR".to_string()]),
        );
        assert!(injector.inject_batch(&mut stock_rows).is_empty());

        assert_eq!(
            stock_rows[0].1.cols.get("CYQ_TPR").map(Vec::as_slice),
            Some([None, Some(0.7)].as_slice())
        );
        assert_eq!(
            stock_rows[1].1.cols.get("CYQ_TPR").map(Vec::as_slice),
            Some([Some(0.4), None].as_slice())
        );
        std::fs::remove_dir_all(source_dir).expect("remove temp source directory");
    }

    #[test]
    fn chip_features_inject_nulls_versions_and_batch_alignment() {
        let directory =
            std::env::temp_dir().join(format!("lianghua-chip-features-{}", std::process::id()));
        std::fs::create_dir_all(&directory).unwrap();
        let conn = duckdb::Connection::open(directory.join("cyq_chen.db")).unwrap();
        conn.execute_batch("CREATE TABLE cyq_chen_meta(key VARCHAR, value VARCHAR); INSERT INTO cyq_chen_meta VALUES('feature_version', '3');
            CREATE TABLE cyq_chen_snapshot(ts_code VARCHAR, trade_date VARCHAR, adj_type VARCHAR, trap_coef DOUBLE, real_loss20 DOUBLE, feature_version INTEGER);
            INSERT INTO cyq_chen_snapshot VALUES('000001.SZ','20240102','qfq',2.5,NULL,3), ('000001.SZ','20240103','qfq',0.8,0.4,1), ('000002.SZ','20240103','qfq',0.5,0.01,3);").unwrap();
        drop(conn);
        let keys = HashSet::from(["CYQ_TRAP_COEF".to_string(), "CYQ_REAL_LOSS20".to_string()]);
        let row = || RowData {
            trade_dates: vec![
                "20240102".to_string(),
                "20240103".to_string(),
                "20240104".to_string(),
            ],
            cols: HashMap::new(),
        };
        let injector = CyqChenFieldInjector::new(directory.to_str().unwrap(), &keys);
        let mut single = row();
        assert!(injector.inject(&mut single, "000001.SZ").is_empty());
        let mut batch = vec![
            ("000001.SZ".to_string(), row()),
            ("000002.SZ".to_string(), row()),
        ];
        assert!(injector.inject_batch(&mut batch).is_empty());
        assert_eq!(single.cols, batch[0].1.cols);
        assert_eq!(single.cols["CYQ_TRAP_COEF"], vec![Some(2.5), None, None]);
        assert_eq!(single.cols["CYQ_REAL_LOSS20"], vec![None, None, None]);
        assert_eq!(
            batch[1].1.cols["CYQ_REAL_LOSS20"],
            vec![None, Some(0.01), None]
        );
        let program = crate::expr::validation::parse_expression_program(
            "CYQ_TRAP_COEF > 0.2 AND CYQ_REAL_LOSS20 < 0.02",
        )
        .unwrap();
        assert_eq!(super::collect_used_cyq_chen_runtime_keys(&[&program]), keys);
        drop(injector);
        let conn = duckdb::Connection::open(directory.join("cyq_chen.db")).unwrap();
        conn.execute("UPDATE cyq_chen_meta SET value = '1'", [])
            .unwrap();
        drop(conn);
        let mut stale = row();
        assert!(
            !CyqChenFieldInjector::new(directory.to_str().unwrap(), &keys)
                .inject(&mut stale, "000001.SZ")
                .is_empty()
        );
        assert_eq!(stale.cols["CYQ_TRAP_COEF"], vec![None, None, None]);
        let age_keys = HashSet::from([
            "CYQ_AGE_NEW5".into(),
            "CYQ_AGE_KNOWN_GE20".into(),
            "CYQ_AGE_INITIAL".into(),
        ]);
        let mut missing = row();
        CyqChenFieldInjector::new(directory.to_str().unwrap(), &age_keys)
            .inject(&mut missing, "000001.SZ");
        assert!(
            missing
                .cols
                .values()
                .all(|values| values.iter().all(Option::is_none))
        );
        let conn = duckdb::Connection::open(directory.join("cyq_chen.db")).unwrap();
        conn.execute_batch("UPDATE cyq_chen_meta SET value='3' WHERE key='feature_version'; ALTER TABLE cyq_chen_snapshot ADD COLUMN age_summary_version INTEGER;
            ALTER TABLE cyq_chen_snapshot ADD COLUMN age_new5 DOUBLE;
            ALTER TABLE cyq_chen_snapshot ADD COLUMN age_known_ge20 DOUBLE;
            ALTER TABLE cyq_chen_snapshot ADD COLUMN age_initial DOUBLE;
            UPDATE cyq_chen_snapshot SET age_summary_version=1, age_new5=0, age_known_ge20=NULL, age_initial=100 WHERE trade_date='20240102';
            UPDATE cyq_chen_snapshot SET age_summary_version=99, age_new5=5, age_known_ge20=90, age_initial=5 WHERE trade_date='20240103';").unwrap();
        drop(conn);
        let injector = CyqChenFieldInjector::new(directory.to_str().unwrap(), &age_keys);
        let mut single = row();
        let mut batch = vec![("000001.SZ".into(), row())];
        assert!(injector.inject(&mut single, "000001.SZ").is_empty());
        assert!(injector.inject_batch(&mut batch).is_empty());
        assert_eq!(single.cols, batch[0].1.cols);
        assert_eq!(single.cols["CYQ_AGE_NEW5"], vec![Some(0.0), None, None]);
        assert_eq!(
            single.cols["CYQ_AGE_INITIAL"],
            vec![Some(100.0), None, None]
        );
        assert_eq!(single.cols["CYQ_AGE_KNOWN_GE20"], vec![None, None, None]);
        let conn = duckdb::Connection::open(directory.join("cyq_chen.db")).unwrap();
        conn.execute_batch("ALTER TABLE cyq_chen_snapshot ADD COLUMN main_age_new5 DOUBLE;
            ALTER TABLE cyq_chen_snapshot ADD COLUMN retail_age_new5 DOUBLE;
            ALTER TABLE cyq_chen_snapshot ADD COLUMN main_bought DOUBLE;
            ALTER TABLE cyq_chen_snapshot ADD COLUMN main_sold DOUBLE;
            UPDATE cyq_chen_snapshot SET main_age_new5=25, retail_age_new5=10, main_bought=2, main_sold=1 WHERE trade_date='20240102';
            UPDATE cyq_chen_snapshot SET main_age_new5=50 WHERE trade_date='20240103';").unwrap();
        drop(conn);
        let process_keys = HashSet::from([
            "CYQ_MAIN_AGE_NEW5".into(),
            "CYQ_RETAIL_AGE_NEW5".into(),
            "CYQ_MAIN_BOUGHT".into(),
            "CYQ_MAIN_SOLD".into(),
        ]);
        let process = CyqChenFieldInjector::new(directory.to_str().unwrap(), &process_keys);
        let mut process_single = row();
        let mut process_batch = vec![("000001.SZ".into(), row())];
        assert!(process.inject(&mut process_single, "000001.SZ").is_empty());
        assert!(process.inject_batch(&mut process_batch).is_empty());
        assert_eq!(process_single.cols, process_batch[0].1.cols);
        assert_eq!(
            process_single.cols["CYQ_MAIN_AGE_NEW5"],
            vec![Some(25.0), None, None]
        );
        assert_eq!(
            process_single.cols["CYQ_RETAIL_AGE_NEW5"],
            vec![Some(10.0), None, None]
        );
        assert_eq!(
            process_single.cols["CYQ_MAIN_BOUGHT"],
            vec![Some(2.0), None, None]
        );
        assert_eq!(
            process_single.cols["CYQ_MAIN_SOLD"],
            vec![Some(1.0), None, None]
        );
        let program = crate::expr::validation::parse_expression_program(
            "CYQ_AGE_NEW5 < 30 AND CYQ_AGE_KNOWN_GE20 > 40 AND CYQ_AGE_INITIAL < 10",
        )
        .unwrap();
        assert_eq!(
            super::collect_used_cyq_chen_runtime_keys(&[&program]),
            age_keys
        );
        drop(injector);
        std::fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn optional_cyq_chen_fields_inject_empty_series_when_db_is_missing() {
        let mut row_data = RowData {
            trade_dates: vec!["20240102".to_string(), "20240103".to_string()],
            cols: HashMap::from([("C".to_string(), vec![Some(10.0), Some(12.0)])]),
        };
        let used_keys = HashSet::from(["CYQ_TPR".to_string()]);
        let missing_source_dir =
            std::env::temp_dir().join(format!("lianghua-missing-cyq-chen-{}", std::process::id()));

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
