pub mod bulk_write;
pub mod cb_data;
pub mod chip_fields;
pub mod company_data;
pub mod concept_performance_data;
pub mod cyq;
pub mod cyq_chen;
pub mod cyq_chen_data;
pub mod cyq_data;
pub mod download_data;
pub mod download_state;
pub mod dragon_tiger_data;
pub mod expr_validation;
pub mod extras;
pub mod five_day_fields;
pub mod five_day_intraday_data;
pub mod fundamental_fields;
pub mod panel;
mod panel_scale;
mod read_retry;
pub mod resource;
pub mod runtime;
pub use read_retry::read_with_retry;
pub mod scoring_store;
pub mod sector_fields;
pub mod similarity_data;
pub mod tools;
pub use similarity_data::{
    SIMILARITY_ALGORITHM_VERSION, SIMILARITY_RUNTIME_FIELDS, attach_similarity_db,
    similarity_active_config_key, similarity_algorithm_is_current,
};
mod stock_data_fields;

pub use stock_data_fields::{STOCK_DATA_KEY_COLUMN_DEFS, STOCK_DATA_RUNTIME_FIELDS};

use std::{
    collections::{HashMap, HashSet},
    fs,
    path::{Path, PathBuf},
};

use duckdb::{
    Connection,
    arrow::array::{Array, Float64Array, StringArray},
    params,
};
use serde::Deserialize;

use crate::expr::parser::{Expr, Stmt, Stmts};

// 查询入口显式只读，避免独立打开同文件的实例在关闭时 checkpoint 覆盖写入实例。
pub fn open_db_readonly(path: impl AsRef<Path>) -> Result<Connection, duckdb::Error> {
    read_with_retry(
        &format!("打开只读数据库 {}", path.as_ref().display()),
        || {
            open_db_with_wal_recovery(path.as_ref(), || {
                Connection::open_with_flags(
                    path.as_ref(),
                    duckdb::Config::default().access_mode(duckdb::AccessMode::ReadOnly)?,
                )
            })
        },
    )
}

/// WAL 重放损坏时丢弃未 checkpoint 的数据，只重试一次；锁和权限错误不触发删除。
pub(super) fn open_db_with_wal_recovery(
    path: &Path,
    mut open: impl FnMut() -> Result<Connection, duckdb::Error>,
) -> Result<Connection, duckdb::Error> {
    match open() {
        Err(error) => {
            let message = error.to_string().to_ascii_lowercase();
            if !message.contains("failure while replaying wal file")
                || !(message.contains("corruption")
                    || message.contains("serialization")
                    || message.contains("checksum"))
            {
                return Err(error);
            }
            let mut wal_path = path.as_os_str().to_os_string();
            wal_path.push(".wal");
            let wal_path = PathBuf::from(wal_path);
            match fs::remove_file(&wal_path) {
                Ok(()) => {}
                Err(remove_error) if remove_error.kind() == std::io::ErrorKind::NotFound => {}
                Err(remove_error) => {
                    eprintln!("删除损坏 WAL {} 失败: {remove_error}", wal_path.display());
                    return Err(error);
                }
            }
            eprintln!(
                "已清理损坏 WAL {}，重新打开数据库: {error}",
                wal_path.display()
            );
            open()
        }
        result => result,
    }
}

pub fn source_db_path(source_dir: &str) -> PathBuf {
    Path::new(source_dir).join("stock_data.db")
}

pub fn dragon_tiger_db_path(source_dir: &str) -> PathBuf {
    Path::new(source_dir).join("dragon_tiger.db")
}

pub fn cb_db_path(source_dir: &str) -> PathBuf {
    Path::new(source_dir).join("cb_data.db")
}

pub fn minute_intraday_db_path(source_dir: &str) -> PathBuf {
    Path::new(source_dir).join("minute_intraday.db")
}

pub fn five_day_intraday_db_path(source_dir: &str) -> PathBuf {
    minute_intraday_db_path(source_dir)
}

pub fn result_db_path(source_dir: &str) -> PathBuf {
    Path::new(source_dir).join("scoring_result.db")
}

pub fn similarity_db_path(source_dir: &str) -> PathBuf {
    Path::new(source_dir).join("strategy_similarity.db")
}

pub fn concept_performance_db_path(source_dir: &str) -> PathBuf {
    Path::new(source_dir).join("concept_performance.db")
}

pub fn cyq_db_path(source_dir: &str) -> PathBuf {
    Path::new(source_dir).join("cyq.db")
}

pub fn chip_change_rule_path(source_dir: &str) -> PathBuf {
    Path::new(source_dir).join("chip_change_rule.toml")
}

pub fn cyq_chen_db_path(source_dir: &str) -> PathBuf {
    Path::new(source_dir).join("cyq_chen.db")
}

pub fn ths_concepts_path(source_dir: &str) -> PathBuf {
    Path::new(source_dir).join("stock_concepts.csv")
}

pub fn multi_concepts_path(source_dir: &str) -> PathBuf {
    Path::new(source_dir).join("stock_concepts_multi.csv")
}

pub fn stock_list_path(source_dir: &str) -> PathBuf {
    Path::new(source_dir).join("stock_list.csv")
}

pub fn trade_calendar_path(source_dir: &str) -> PathBuf {
    Path::new(source_dir).join("trade_calendar.csv")
}

pub fn score_rule_path(source_dir: &str) -> PathBuf {
    Path::new(source_dir).join("score_rule.toml")
}

pub fn resolve_strategy_path(source_dir: &str, strategy_path: Option<&str>) -> PathBuf {
    let Some(path) = strategy_path
        .map(str::trim)
        .filter(|value| !value.is_empty())
    else {
        return score_rule_path(source_dir);
    };

    let raw_path = Path::new(path);
    if raw_path.is_absolute() {
        raw_path.to_path_buf()
    } else {
        Path::new(source_dir).join(raw_path)
    }
}

pub fn ind_toml_path(source_dir: &str) -> PathBuf {
    Path::new(source_dir).join("ind.toml")
}

pub fn load_stock_list(source_dir: &str) -> Result<Vec<Vec<String>>, String> {
    let path = stock_list_path(source_dir);
    let mut reader = csv::ReaderBuilder::new()
        .has_headers(true)
        .from_path(&path)
        .map_err(|e| format!("打开stock_list.csv失败:路径:{:?},错误:{e}", path))?;

    let mut rows = Vec::new();
    for row_result in reader.records() {
        let row = row_result.map_err(|e| format!("解析stock_list.csv失败:{e}"))?;
        rows.push(row.iter().map(|value| value.to_string()).collect());
    }

    Ok(rows)
}

pub fn stock_list_row_is_delisted(row: &[String]) -> bool {
    row.get(17)
        .map(|value| value.trim().eq_ignore_ascii_case("D"))
        .unwrap_or(false)
}

pub fn stock_list_row_delist_date(row: &[String]) -> Option<&str> {
    row.get(18).and_then(|value| {
        let trimmed = value.trim();
        (trimmed.len() == 8 && trimmed.chars().all(|ch| ch.is_ascii_digit())).then_some(trimmed)
    })
}

pub fn load_trade_date_list(source_dir: &str) -> Result<Vec<String>, String> {
    let path = trade_calendar_path(source_dir);
    let text = fs::read_to_string(&path).map_err(|e| format!("读取trade_calendar.csv失败:{e}"))?;
    let mut trade_date_list = Vec::with_capacity(1024);

    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() || line.eq_ignore_ascii_case("cal_date") {
            continue;
        }
        trade_date_list.push(line.to_string());
    }

    Ok(trade_date_list)
}

pub fn load_ths_concepts_list(source_dir: &str) -> Result<Vec<Vec<String>>, String> {
    let path = ths_concepts_path(source_dir);

    let mut reader = csv::ReaderBuilder::new()
        .has_headers(true)
        .from_path(&path)
        .map_err(|e| format!("打开stock_concepts.csv失败:路径:{:?},错误:{e}", path))?;

    let mut concept_list = Vec::with_capacity(6000);
    for row_result in reader.records() {
        let row = row_result.map_err(|e| format!("解析stock_concepts.csv失败:{e}"))?;
        concept_list.push(row.iter().map(|value| value.to_string()).collect());
    }

    Ok(concept_list)
}

pub fn load_ths_concepts_named_map(
    source_dir: &str,
    value_column_names: &[&str],
) -> Result<HashMap<String, String>, String> {
    let path = ths_concepts_path(source_dir);
    let mut reader = csv::ReaderBuilder::new()
        .has_headers(true)
        .from_path(&path)
        .map_err(|e| format!("打开stock_concepts.csv失败:路径:{:?},错误:{e}", path))?;

    let headers = reader
        .headers()
        .map_err(|e| format!("读取stock_concepts.csv表头失败:{e}"))?
        .iter()
        .map(|value| value.trim().to_string())
        .collect::<Vec<_>>();

    let ts_code_idx = headers
        .iter()
        .position(|header| header.eq_ignore_ascii_case("ts_code"))
        .unwrap_or(0);
    let Some(value_idx) = value_column_names.iter().find_map(|column_name| {
        headers
            .iter()
            .position(|header| header.eq_ignore_ascii_case(column_name))
    }) else {
        return Ok(HashMap::new());
    };

    let mut out = HashMap::new();
    for row_result in reader.records() {
        let row = row_result.map_err(|e| format!("解析stock_concepts.csv失败:{e}"))?;
        let Some(ts_code) = row
            .get(ts_code_idx)
            .map(str::trim)
            .filter(|value| !value.is_empty())
        else {
            continue;
        };
        let Some(value) = row
            .get(value_idx)
            .map(str::trim)
            .filter(|value| !value.is_empty())
        else {
            continue;
        };

        out.insert(ts_code.to_string(), value.to_string());
    }

    Ok(out)
}

#[derive(Debug, Clone)]
pub struct RowData {
    pub trade_dates: Vec<String>,
    pub cols: HashMap<String, Vec<Option<f64>>>,
}

impl RowData {
    pub fn validate(&self) -> Result<(), String> {
        if self.trade_dates.is_empty() {
            return Err("trade_dates为空".to_string());
        }

        let len = self.trade_dates.len();
        for (name, series) in &self.cols {
            if series.len() != len {
                return Err(format!("{name}列长度与交易日长度有差异,数据缺失"));
            }
        }

        Ok(())
    }
}

#[derive(Debug, Clone, Copy)]
pub struct RuntimeKeyCollectOptions<'a> {
    pub always_keys: &'a [&'a str],
    pub injected_keys: &'a [&'a str],
    pub aliases: &'a [(&'a str, &'a str)],
}

pub fn collect_runtime_keys_from_expr_programs(
    programs: &[&Stmts],
    options: RuntimeKeyCollectOptions<'_>,
) -> HashSet<String> {
    let mut keys = options
        .always_keys
        .iter()
        .map(|key| (*key).to_string())
        .collect::<HashSet<_>>();

    for program in programs {
        (|stmts: &Stmts, options: RuntimeKeyCollectOptions<'_>, keys: &mut HashSet<String>| {
            let mut locals = HashSet::new();

            for stmt in &stmts.item {
                match stmt {
                    Stmt::Assign { name, value } => {
                        collect_expr_runtime_keys(value, &locals, options, keys);
                        locals.insert(name.clone());
                    }
                    Stmt::Expr(expr) => collect_expr_runtime_keys(expr, &locals, options, keys),
                }
            }
        })(program, options, &mut keys);
    }

    keys
}

pub fn expr_program_uses_runtime_key(stmts: &Stmts, target_key: &str) -> bool {
    let mut locals = HashSet::new();

    for stmt in &stmts.item {
        match stmt {
            Stmt::Assign { name, value } => {
                if expr_uses_runtime_key(value, &locals, target_key) {
                    return true;
                }
                locals.insert(name.clone());
            }
            Stmt::Expr(expr) => {
                if expr_uses_runtime_key(expr, &locals, target_key) {
                    return true;
                }
            }
        }
    }

    false
}

pub fn collect_assigned_names_from_expr_program(stmts: &Stmts) -> Vec<String> {
    let mut assigned = HashSet::new();
    for stmt in &stmts.item {
        if let Stmt::Assign { name, .. } = stmt {
            assigned.insert(name.clone());
        }
    }

    let mut out = assigned.into_iter().collect::<Vec<_>>();
    out.sort();
    out
}

fn collect_expr_runtime_keys(
    expr: &Expr,
    locals: &HashSet<String>,
    options: RuntimeKeyCollectOptions<'_>,
    keys: &mut HashSet<String>,
) {
    match expr {
        Expr::Number(_) => {}
        Expr::Ident(name) => {
            if locals.contains(name) {
                return;
            }

            let runtime_key = name.to_ascii_uppercase();
            if runtime_key == "TOTAL_MV_YI" {
                keys.insert("AMOUNT".to_string());
                keys.insert("TOR".to_string());
                return;
            }
            if runtime_key == "BOARD_ID" {
                return;
            }
            if let Some((_, db_key)) = options
                .aliases
                .iter()
                .find(|(from_key, _)| runtime_key == *from_key)
            {
                keys.insert((*db_key).to_string());
                return;
            }
            if options
                .injected_keys
                .iter()
                .any(|injected_key| runtime_key == *injected_key)
            {
                return;
            }
            keys.insert(runtime_key);
        }
        Expr::Call { args, .. } => {
            for arg in args {
                collect_expr_runtime_keys(arg, locals, options, keys);
            }
        }
        Expr::Unary { rhs, .. } => collect_expr_runtime_keys(rhs, locals, options, keys),
        Expr::Binary { lhs, rhs, .. } => {
            collect_expr_runtime_keys(lhs, locals, options, keys);
            collect_expr_runtime_keys(rhs, locals, options, keys);
        }
    }
}

fn expr_uses_runtime_key(expr: &Expr, locals: &HashSet<String>, target_key: &str) -> bool {
    match expr {
        Expr::Number(_) => false,
        Expr::Ident(name) => !locals.contains(name) && name == target_key,
        Expr::Call { args, .. } => args
            .iter()
            .any(|arg| expr_uses_runtime_key(arg, locals, target_key)),
        Expr::Unary { rhs, .. } => expr_uses_runtime_key(rhs, locals, target_key),
        Expr::Binary { lhs, rhs, .. } => {
            expr_uses_runtime_key(lhs, locals, target_key)
                || expr_uses_runtime_key(rhs, locals, target_key)
        }
    }
}

struct PreloadedMarketCache {
    start_date: String,
    end_date: String,
    index_values: Option<HashMap<String, HashMap<String, Option<f64>>>>,
    panel_values: Option<panel::PanelValues>,
}

pub struct DataReader {
    pub conn: Connection,
    pub query_sql: String,
    pub query_tail_rows_sql: String,
    pub cols_table: Vec<(String, String)>,
    pub runtime_index_cols: Vec<RuntimeIndexCol>,
    pub runtime_panel_fields: Vec<String>,
    pub source_dir: String,
    shareholder_conn: Option<Connection>,
    inject_tor_r: bool,
    runtime_panel_all_market: bool,
    market_cache: Option<std::sync::Arc<PreloadedMarketCache>>,
}

#[derive(Debug, Clone)]
pub struct RuntimeIndexCol {
    pub ts_code: &'static str,
    pub runtime_key: String,
    pub db_column: String,
}

pub(crate) const RUNTIME_INDEX_COLS: [(&str, &str); 7] = [
    ("000001.SH", "I"),
    ("399001.SZ", "ISZ"),
    ("399300.SZ", "I300"),
    ("399905.SZ", "I500"),
    ("399006.SZ", "ICY"),
    ("000016.SH", "I50"),
    ("000852.SH", "I1000"),
];

impl DataReader {
    pub fn new(source_dir: &str) -> Result<Self, String> {
        Self::new_inner(source_dir, None, None, Some(true))
    }

    pub fn new_with_connection(source_dir: &str, conn: Connection) -> Result<Self, String> {
        Self::new_inner(source_dir, None, Some(conn), Some(true))
    }

    pub fn new_with_runtime_keys(
        source_dir: &str,
        required_runtime_keys: &HashSet<String>,
    ) -> Result<Self, String> {
        Self::new_inner(source_dir, Some(required_runtime_keys), None, None)
    }

    /// Independent query connections sharing the same read-only database instances and schema.
    pub fn try_clone(&self) -> Result<Self, String> {
        Ok(Self {
            conn: self
                .conn
                .try_clone()
                .map_err(|e| format!("克隆行情读取连接失败:{e}"))?,
            query_sql: self.query_sql.clone(),
            query_tail_rows_sql: self.query_tail_rows_sql.clone(),
            cols_table: self.cols_table.clone(),
            runtime_index_cols: self.runtime_index_cols.clone(),
            runtime_panel_fields: self.runtime_panel_fields.clone(),
            source_dir: self.source_dir.clone(),
            shareholder_conn: self
                .shareholder_conn
                .as_ref()
                .map(Connection::try_clone)
                .transpose()
                .map_err(|e| format!("克隆股东数据读取连接失败:{e}"))?,
            inject_tor_r: self.inject_tor_r,
            runtime_panel_all_market: self.runtime_panel_all_market,
            market_cache: self.market_cache.clone(),
        })
    }

    pub fn ensure_panel_ready(&self, end_date: &str) -> Result<(), String> {
        panel::ensure_ready_for_fields(
            &self.conn,
            &self.source_dir,
            &self.runtime_panel_fields,
            end_date,
        )
    }

    pub fn preload_market_cache(&mut self, start_date: &str, end_date: &str) -> Result<(), String> {
        let preload_index = !self.runtime_index_cols.is_empty();
        let preload_panel = !self.runtime_panel_fields.is_empty() && self.runtime_panel_all_market;
        if !preload_index && !preload_panel {
            return Ok(());
        }
        let index_values = if preload_index {
            Some(self.load_runtime_index_values(start_date, end_date)?)
        } else {
            None
        };
        let panel_values = if preload_panel {
            Some(panel::load_values(
                &self.conn,
                &self.source_dir,
                &self.runtime_panel_fields,
                &[],
                start_date,
                end_date,
            )?)
        } else {
            None
        };
        self.market_cache = Some(std::sync::Arc::new(PreloadedMarketCache {
            start_date: start_date.to_string(),
            end_date: end_date.to_string(),
            index_values,
            panel_values,
        }));
        Ok(())
    }

    pub fn new_with_optional_tor_r(
        source_dir: &str,
        conn: Option<Connection>,
        enabled: bool,
    ) -> Result<Self, String> {
        Self::new_inner(source_dir, None, conn, Some(enabled))
    }

    fn new_inner(
        source_dir: &str,
        required_runtime_keys: Option<&HashSet<String>>,
        conn: Option<Connection>,
        tor_r_override: Option<bool>,
    ) -> Result<Self, String> {
        let conn = match conn {
            Some(conn) => conn,
            None => download_state::open_source_db_readonly(source_dir)?,
        };

        let all_cols_name = read_with_retry("读取行情表结构", || -> Result<_, String> {
            let mut sql_to_colsname = conn
                .prepare("DESCRIBE stock_data")
                .map_err(|e| format!("预编译SQL失败:{e}"))?;
            let mut all_cols = sql_to_colsname
                .query([])
                .map_err(|e| format!("执行查询失败:{e}"))?;

            let mut all_cols_name: Vec<String> = Vec::with_capacity(128);
            while let Some(col) = all_cols.next().map_err(|e| format!("读取表名失败:{e}"))? {
                let name: String = col.get(0).map_err(|e| format!("读取列名失败:{e}"))?;
                all_cols_name.push(name);
            }
            Ok(all_cols_name)
        })?;

        let mut db_cols_table: Vec<(String, String)> = Vec::new();
        if required_runtime_keys.is_none() {
            for field in STOCK_DATA_RUNTIME_FIELDS
                .iter()
                .filter(|field| field.required_in_database)
            {
                if !all_cols_name
                    .iter()
                    .any(|column| column.eq_ignore_ascii_case(field.db_column))
                {
                    return Err(format!("数据库缺少基础列:{}", field.db_column));
                }
            }
        }

        for col in &all_cols_name {
            let Some(runtime_key) = (|db_column: &str| -> Option<String> {
                if STOCK_DATA_KEY_COLUMN_DEFS
                    .iter()
                    .any(|(column, _)| db_column.eq_ignore_ascii_case(column))
                {
                    return None;
                }

                if let Some(field) = STOCK_DATA_RUNTIME_FIELDS
                    .iter()
                    .find(|field| db_column.eq_ignore_ascii_case(field.db_column))
                {
                    return Some(field.runtime_key.to_string());
                }

                Some(db_column.to_ascii_uppercase())
            })(col) else {
                continue;
            };
            if RUNTIME_INDEX_COLS
                .iter()
                .any(|(_, key)| *key == runtime_key)
            {
                continue;
            }
            if required_runtime_keys
                .map(|keys| {
                    !runtime_key_required(keys, &runtime_key)
                        && !matches!(runtime_key.as_str(), "AMOUNT" | "TOR")
                })
                .unwrap_or(false)
            {
                continue;
            }
            db_cols_table.push((col.clone(), runtime_key));
        }

        let configured_panel = panel::configured_fields(source_dir)?;
        let mut runtime_index_cols = Vec::new();
        if let Some(required_runtime_keys) = required_runtime_keys {
            for runtime_key in required_runtime_keys {
                if configured_panel.iter().any(|(name, _)| name == runtime_key) {
                    continue;
                }
                let (prefix, field_name) = runtime_key
                    .split_once('_')
                    .map_or((runtime_key.as_str(), "PCT_CHG"), |(prefix, field)| {
                        (prefix, field)
                    });
                let Some((ts_code, _)) = RUNTIME_INDEX_COLS.iter().find(|(_, key)| *key == prefix)
                else {
                    continue;
                };
                let db_field_name = STOCK_DATA_RUNTIME_FIELDS
                    .iter()
                    .find(|field| field.runtime_key == field_name)
                    .map_or(field_name, |field| field.db_column);
                let Some(db_column) = all_cols_name.iter().find(|column| {
                    column.eq_ignore_ascii_case(db_field_name)
                        && !STOCK_DATA_KEY_COLUMN_DEFS
                            .iter()
                            .any(|(key, _)| column.eq_ignore_ascii_case(key))
                }) else {
                    return Err(format!("数据库缺少指数表达式所需列: {runtime_key}"));
                };
                runtime_index_cols.push(RuntimeIndexCol {
                    ts_code,
                    runtime_key: runtime_key.clone(),
                    db_column: db_column.clone(),
                });
            }
        }
        let include_panel = required_runtime_keys.is_none();
        let selected_panel = configured_panel
            .iter()
            .filter(|(key, _)| {
                required_runtime_keys
                    .map_or(include_panel && !key.starts_with("CYQ_MKT_"), |keys| {
                        keys.contains(key)
                    })
            })
            .collect::<Vec<_>>();
        let runtime_panel_all_market = selected_panel
            .iter()
            .all(|(_, scope)| *scope == IndicatorScope::Market);
        let runtime_panel_fields = selected_panel
            .into_iter()
            .map(|(key, _)| key.clone())
            .collect::<Vec<_>>();
        if let Some(required_runtime_keys) = required_runtime_keys {
            let mut selected_runtime_keys = db_cols_table
                .iter()
                .map(|(_, runtime_key)| runtime_key.clone())
                .collect::<HashSet<_>>();
            for index_col in &runtime_index_cols {
                selected_runtime_keys.insert(index_col.runtime_key.clone());
            }
            selected_runtime_keys.extend(runtime_panel_fields.iter().cloned());
            selected_runtime_keys.insert("TOTAL_MV_YI".to_string());
            selected_runtime_keys.insert("TOR_R".to_string());
            let mut missing_runtime_keys = required_runtime_keys
                .iter()
                .filter(|runtime_key| !runtime_key_required(&selected_runtime_keys, runtime_key))
                .cloned()
                .collect::<Vec<_>>();
            missing_runtime_keys.sort();

            if !missing_runtime_keys.is_empty() {
                return Err(format!(
                    "数据库缺少表达式所需列: {}",
                    missing_runtime_keys.join(", ")
                ));
            }
        }

        let mut select_cols = vec!["trade_date".to_string()];
        for (db_col, _) in &db_cols_table {
            select_cols.push(format!(
                "TRY_CAST(\"{}\" AS DOUBLE) AS \"{}\"",
                db_col, db_col
            ));
        }

        let query_sql = format!(
            r#"
                SELECT
                    {}
                FROM stock_data
                WHERE ts_code = ?
                  AND adj_type = ?
                  AND trade_date >= ?
                  AND trade_date <= ?
                ORDER BY trade_date ASC
            "#,
            select_cols.join(",\n")
        );

        let query_tail_rows_sql = format!(
            r#"
                SELECT
                    {}
                FROM stock_data
                WHERE ts_code = ?
                  AND adj_type = ?
                  AND trade_date <= ?
                ORDER BY trade_date DESC
                LIMIT ?
            "#,
            select_cols.join(",\n")
        );

        let inject_tor_r = tor_r_override
            .unwrap_or_else(|| required_runtime_keys.is_none_or(|keys| keys.contains("TOR_R")));
        let shareholder_path =
            Path::new(source_dir).join(company_data::CompanyDbKind::Fundamentals.file_name());
        let shareholder_conn = if inject_tor_r && shareholder_path.is_file() {
            duckdb::Config::default()
                .access_mode(duckdb::AccessMode::ReadOnly)
                .ok()
                .and_then(|config| Connection::open_with_flags(shareholder_path, config).ok())
        } else {
            None
        };
        Ok(Self {
            conn,
            shareholder_conn,
            inject_tor_r,
            runtime_panel_all_market,
            market_cache: None,
            query_sql,
            query_tail_rows_sql,
            cols_table: db_cols_table,
            runtime_index_cols,
            runtime_panel_fields,
            source_dir: source_dir.to_string(),
        })
    }

    pub fn load_one(
        &self,
        ts_code: &str,
        adj_type: &str,
        start_date: &str,
        end_date: &str,
    ) -> Result<RowData, String> {
        let mut out = read_with_retry("读取单股行情", || -> Result<_, String> {
            let mut stmt = self
                .conn
                .prepare_cached(&self.query_sql)
                .map_err(|e| format!("预编译SQL失败:{e}"))?;
            let mut rows = stmt
                .query(params![ts_code, adj_type, start_date, end_date])
                .map_err(|e| format!("执行查询失败:{e}"))?;

            let mut trade_dates = Vec::new();
            let mut cols: HashMap<String, Vec<Option<f64>>> = HashMap::new();
            for (_, key) in &self.cols_table {
                cols.entry(key.clone()).or_default();
            }

            while let Some(row) = rows.next().map_err(|e| format!("读取数据行失败:{e}"))? {
                let trade_date: String =
                    row.get(0).map_err(|e| format!("读取trade_date失败:{e}"))?;
                trade_dates.push(trade_date);

                for (i, (_, key)) in self.cols_table.iter().enumerate() {
                    let value: Option<f64> =
                        row.get(i + 1).map_err(|e| format!("读取{}失败:{e}", key))?;
                    if let Some(series) = cols.get_mut(key) {
                        series.push(value);
                    }
                }
            }
            Ok(RowData { trade_dates, cols })
        })?;
        self.inject_estimated_market_cap(&mut out)?;
        self.inject_tor_r(ts_code, &mut out);
        self.inject_runtime_index(&mut out)?;
        self.inject_panel(ts_code, &mut out)?;
        out.validate()?;
        Ok(out)
    }

    pub fn load_one_tail_rows(
        &self,
        ts_code: &str,
        adj_type: &str,
        end_date: &str,
        need_rows: usize,
    ) -> Result<RowData, String> {
        if need_rows == 0 {
            return Err("need_rows不能为0".to_string());
        }

        let mut out = read_with_retry("读取单股尾部行情", || -> Result<_, String> {
            let mut stmt = self
                .conn
                .prepare_cached(&self.query_tail_rows_sql)
                .map_err(|e| format!("预编译SQL失败:{e}"))?;
            let mut rows = stmt
                .query(params![ts_code, adj_type, end_date, need_rows as i64])
                .map_err(|e| format!("执行查询失败:{e}"))?;

            let mut trade_dates = Vec::new();
            let mut cols: HashMap<String, Vec<Option<f64>>> = HashMap::new();
            for (_, key) in &self.cols_table {
                cols.entry(key.clone()).or_default();
            }

            while let Some(row) = rows.next().map_err(|e| format!("读取数据行失败:{e}"))? {
                let trade_date: String =
                    row.get(0).map_err(|e| format!("读取trade_date失败:{e}"))?;
                trade_dates.push(trade_date);

                for (i, (_, key)) in self.cols_table.iter().enumerate() {
                    let value: Option<f64> =
                        row.get(i + 1).map_err(|e| format!("读取{}失败:{e}", key))?;
                    if let Some(series) = cols.get_mut(key) {
                        series.push(value);
                    }
                }
            }

            trade_dates.reverse();
            for series in cols.values_mut() {
                series.reverse();
            }
            Ok(RowData { trade_dates, cols })
        })?;
        self.inject_estimated_market_cap(&mut out)?;
        self.inject_tor_r(ts_code, &mut out);
        self.inject_runtime_index(&mut out)?;
        self.inject_panel(ts_code, &mut out)?;
        out.validate()?;
        Ok(out)
    }

    pub fn load_batch(
        &self,
        ts_codes: &[String],
        adj_type: &str,
        start_date: &str,
        end_date: &str,
    ) -> Result<HashMap<String, RowData>, String> {
        self.load_batch_rows(ts_codes, adj_type, start_date, end_date, None)
    }

    /// Keep the same per-stock row-count warmup as load_one_tail_rows, including suspensions.
    pub fn load_batch_tail_rows(
        &self,
        ts_codes: &[String],
        adj_type: &str,
        end_date: &str,
        need_rows: usize,
    ) -> Result<HashMap<String, RowData>, String> {
        if need_rows == 0 {
            return Err("need_rows不能为0".to_string());
        }
        self.load_batch_rows(ts_codes, adj_type, "", end_date, Some(need_rows))
    }

    fn load_batch_rows(
        &self,
        ts_codes: &[String],
        adj_type: &str,
        start_date: &str,
        end_date: &str,
        tail_rows: Option<usize>,
    ) -> Result<HashMap<String, RowData>, String> {
        if ts_codes.is_empty() {
            return Ok(HashMap::new());
        }
        let sql = self.batch_query_sql(ts_codes, tail_rows);

        let mut result = read_with_retry("读取批量行情", || -> Result<_, String> {
            let mut stmt = self
                .conn
                .prepare(&sql)
                .map_err(|e| format!("预编译批量查询SQL失败:{e}"))?;
            stmt
            .execute(params![adj_type, start_date, end_date])
            .map_err(|e| {
                format!(
                    "执行批量查询失败: 原始行情库={}, adj_type={adj_type}, 区间={start_date}-{end_date}, 股票={}: {e}",
                    self.conn.path().map_or_else(|| "<内存>".to_string(), |path| path.display().to_string()),
                    ts_codes.join(",")
                )
            })?;

            let col_count = self.cols_table.len();
            let mut raw_rows: HashMap<String, (Vec<String>, Vec<Vec<Option<f64>>>)> =
                HashMap::with_capacity(ts_codes.len());
            let mut current_code = String::new();
            let mut current_dates: Vec<String> = Vec::new();
            let mut current_cols: Vec<Vec<Option<f64>>> = Vec::new();

            let flush_current = |code: &mut String,
                                 dates: &mut Vec<String>,
                                 cols: &mut Vec<Vec<Option<f64>>>,
                                 target: &mut HashMap<
                String,
                (Vec<String>, Vec<Vec<Option<f64>>>),
            >| {
                if code.is_empty() {
                    return;
                }
                let moved_code = std::mem::take(code);
                let moved_dates = std::mem::take(dates);
                let moved_cols = std::mem::take(cols);
                match target.get_mut(&moved_code) {
                    Some((existing_dates, existing_cols)) => {
                        existing_dates.extend(moved_dates);
                        for (dst, src) in existing_cols.iter_mut().zip(moved_cols) {
                            dst.extend(src);
                        }
                    }
                    None => {
                        target.insert(moved_code, (moved_dates, moved_cols));
                    }
                }
            };

            // SQL above fixes numeric columns to DOUBLE; decode each Arrow column
            // once per batch rather than redispatching types for every cell.
            while let Some(array) = stmt
                .step()
                .map_err(|e| format!("读取批量行情数据块失败:{e}"))?
            {
                let batch = duckdb::arrow::record_batch::RecordBatch::from(&array);
                let codes = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .ok_or("批量查询ts_code不是字符串")?;
                let dates = batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .ok_or("批量查询trade_date不是字符串")?;
                let numeric = (0..col_count)
                    .map(|index| {
                        batch
                            .column(index + 2)
                            .as_any()
                            .downcast_ref::<Float64Array>()
                            .ok_or("批量查询数值列不是DOUBLE")
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                for index in 0..batch.num_rows() {
                    if codes.is_null(index) || dates.is_null(index) {
                        return Err("批量行情的股票代码或交易日为空".into());
                    }
                    let code = codes.value(index);
                    if code != current_code {
                        flush_current(
                            &mut current_code,
                            &mut current_dates,
                            &mut current_cols,
                            &mut raw_rows,
                        );
                        current_code.push_str(code);
                        current_cols = (0..col_count).map(|_| Vec::new()).collect();
                    }
                    current_dates.push(dates.value(index).to_string());
                    for (col_vec, column) in current_cols.iter_mut().zip(&numeric) {
                        col_vec.push((!column.is_null(index)).then(|| column.value(index)));
                    }
                }
            }
            flush_current(
                &mut current_code,
                &mut current_dates,
                &mut current_cols,
                &mut raw_rows,
            );
            drop(stmt);
            let result: HashMap<String, RowData> = raw_rows
                .into_iter()
                .map(|(code, (trade_dates, col_vecs))| {
                    let cols = self
                        .cols_table
                        .iter()
                        .zip(col_vecs)
                        .map(|((_, key), values)| (key.clone(), values))
                        .collect();
                    (code, RowData { trade_dates, cols })
                })
                .collect();
            Ok(result)
        })?;

        let start_date = if tail_rows.is_some() {
            result
                .values()
                .filter_map(|row| row.trade_dates.first())
                .min()
                .map(String::as_str)
                .unwrap_or(end_date)
                .to_string()
        } else {
            start_date.to_string()
        };
        let shareholder_reports = self.load_tor_r_reports(ts_codes);
        for (code, row_data) in &mut result {
            self.inject_estimated_market_cap(row_data)?;
            self.apply_tor_r(row_data, shareholder_reports.get(code));
        }
        result.retain(|_, row_data| !row_data.trade_dates.is_empty());
        if !result.is_empty() && !self.runtime_index_cols.is_empty() {
            let cached = self
                .market_cache
                .as_deref()
                .filter(|cache| {
                    cache.start_date.as_str() <= start_date.as_str()
                        && end_date <= cache.end_date.as_str()
                })
                .and_then(|cache| cache.index_values.as_ref());
            let owned;
            let index_values_by_key = match cached {
                Some(values) => values,
                None => {
                    owned = self.load_runtime_index_values(&start_date, end_date)?;
                    &owned
                }
            };
            for row_data in result.values_mut() {
                self.inject_runtime_index_series(row_data, index_values_by_key);
                row_data.validate()?;
            }
        }

        if !result.is_empty() && !self.runtime_panel_fields.is_empty() {
            let cached = self
                .market_cache
                .as_deref()
                .filter(|cache| {
                    cache.start_date.as_str() <= start_date.as_str()
                        && end_date <= cache.end_date.as_str()
                })
                .and_then(|cache| cache.panel_values.as_ref());
            let owned;
            let values = match cached {
                Some(values) => values,
                None => {
                    owned = panel::load_values(
                        &self.conn,
                        &self.source_dir,
                        &self.runtime_panel_fields,
                        ts_codes,
                        &start_date,
                        end_date,
                    )?;
                    &owned
                }
            };
            for (code, row) in result.iter_mut() {
                panel::inject_values(row, code, &self.runtime_panel_fields, values);
                row.validate()?;
            }
        }

        Ok(result)
    }

    /// 单次流式扫描指定日期区间行情，仅保留 `target_codes` 中的股票。
    /// 去掉 SQL 全局排序以避免 DuckDB 排序内存峰值，改为在 Rust 侧按个股校验并按需排序。
    pub fn load_all_in_range(
        &self,
        adj_type: &str,
        load_start_date: &str,
        end_date: &str,
        target_codes: &HashSet<String>,
    ) -> Result<HashMap<String, RowData>, String> {
        if target_codes.is_empty() {
            return Ok(HashMap::new());
        }
        let mut select_cols = vec!["ts_code".to_string(), "trade_date".to_string()];
        for (db_col, _) in &self.cols_table {
            select_cols.push(format!(
                "TRY_CAST(\"{}\" AS DOUBLE) AS \"{}\"",
                db_col, db_col
            ));
        }
        let sql = format!(
            r#"
            SELECT
                {}
            FROM stock_data
            WHERE adj_type = ?
              AND trade_date >= ?
              AND trade_date <= ?
            "#,
            select_cols.join(",\n"),
        );

        let mut result = read_with_retry(
            "单次批量读取全市场行情",
            || -> Result<_, String> {
                let mut stmt = self
                    .conn
                    .prepare(&sql)
                    .map_err(|e| format!("预编译全市场区间查询SQL失败:{e}"))?;
                stmt.execute(params![adj_type, load_start_date, end_date])
                    .map_err(|e| format!("执行全市场区间查询失败:{e}"))?;

                let col_count = self.cols_table.len();
                let mut raw_rows: HashMap<String, (Vec<String>, Vec<Vec<Option<f64>>>)> =
                    HashMap::with_capacity(target_codes.len());

                while let Some(array) = stmt
                    .step()
                    .map_err(|e| format!("读取全市场区间行情数据块失败:{e}"))?
                {
                    lianghua_model::task::checkpoint()?;
                    let batch = duckdb::arrow::record_batch::RecordBatch::from(&array);
                    let codes = batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<StringArray>()
                        .ok_or("全市场查询ts_code不是字符串")?;
                    let dates = batch
                        .column(1)
                        .as_any()
                        .downcast_ref::<StringArray>()
                        .ok_or("全市场查询trade_date不是字符串")?;
                    let numeric = (0..col_count)
                        .map(|index| {
                            batch
                                .column(index + 2)
                                .as_any()
                                .downcast_ref::<Float64Array>()
                                .ok_or("全市场查询数值列不是DOUBLE")
                        })
                        .collect::<Result<Vec<_>, _>>()?;
                    for index in 0..batch.num_rows() {
                        if codes.is_null(index) || dates.is_null(index) {
                            return Err("全市场行情的股票代码或交易日为空".into());
                        }
                        let code = codes.value(index);
                        if !target_codes.contains(code) {
                            continue;
                        }
                        let (dates_vec, col_vecs) = match raw_rows.get_mut(code) {
                            Some(entry) => entry,
                            None => {
                                raw_rows.insert(
                                    code.to_string(),
                                    (
                                        Vec::with_capacity(140),
                                        (0..col_count).map(|_| Vec::with_capacity(140)).collect(),
                                    ),
                                );
                                raw_rows.get_mut(code).expect("inserted code")
                            }
                        };
                        dates_vec.push(dates.value(index).to_string());
                        for (col_vec, column) in col_vecs.iter_mut().zip(&numeric) {
                            col_vec.push((!column.is_null(index)).then(|| column.value(index)));
                        }
                    }
                }
                drop(stmt);
                let mut result: HashMap<String, RowData> = HashMap::with_capacity(raw_rows.len());
                for (code, (mut trade_dates, mut col_vecs)) in raw_rows {
                    let sorted = trade_dates.windows(2).all(|w| w[0] <= w[1]);
                    if !sorted {
                        let mut order: Vec<usize> = (0..trade_dates.len()).collect();
                        order.sort_by(|&a, &b| trade_dates[a].cmp(&trade_dates[b]));
                        trade_dates = order
                            .iter()
                            .map(|&i| std::mem::take(&mut trade_dates[i]))
                            .collect();
                        for col_vec in &mut col_vecs {
                            *col_vec = order.iter().map(|&i| col_vec[i]).collect();
                        }
                    }
                    let cols = self
                        .cols_table
                        .iter()
                        .zip(col_vecs)
                        .map(|((_, key), values)| (key.clone(), values))
                        .collect();
                    result.insert(code, RowData { trade_dates, cols });
                }
                Ok(result)
            },
        )?;

        if result.is_empty() {
            return Ok(result);
        }

        let shareholder_reports = if self.inject_tor_r {
            self.load_all_tor_r_reports()
        } else {
            HashMap::new()
        };
        let cached_index = self
            .market_cache
            .as_deref()
            .filter(|cache| {
                cache.start_date.as_str() <= load_start_date && end_date <= cache.end_date.as_str()
            })
            .and_then(|cache| cache.index_values.as_ref());
        let owned_index = if self.runtime_index_cols.is_empty() || cached_index.is_some() {
            None
        } else {
            Some(self.load_runtime_index_values(load_start_date, end_date)?)
        };
        let index_values_by_key = cached_index.or(owned_index.as_ref());

        let cached_panel = self
            .market_cache
            .as_deref()
            .filter(|cache| {
                cache.start_date.as_str() <= load_start_date && end_date <= cache.end_date.as_str()
            })
            .and_then(|cache| cache.panel_values.as_ref());
        let owned_panel = if self.runtime_panel_fields.is_empty() || cached_panel.is_some() {
            None
        } else {
            let codes = result.keys().cloned().collect::<Vec<_>>();
            Some(panel::load_values(
                &self.conn,
                &self.source_dir,
                &self.runtime_panel_fields,
                &codes,
                load_start_date,
                end_date,
            )?)
        };
        let panel_values = cached_panel.or(owned_panel.as_ref());

        for (code, row_data) in &mut result {
            self.inject_estimated_market_cap(row_data)?;
            self.apply_tor_r(row_data, shareholder_reports.get(code));
            if let Some(values) = index_values_by_key {
                self.inject_runtime_index_series(row_data, values);
            }
            if let Some(values) = panel_values {
                panel::inject_values(row_data, code, &self.runtime_panel_fields, values);
            }
            row_data.validate()?;
        }

        Ok(result)
    }

    fn load_all_tor_r_reports(&self) -> HashMap<String, Vec<(String, String, Option<f64>)>> {
        if !self.inject_tor_r {
            return HashMap::new();
        }
        (|| {
            let conn = self.shareholder_conn.as_ref()?;
            let sql = "SELECT ts_code, end_date, ann_date, CASE WHEN count(*) = count(TRY_CAST(hold_float_ratio AS DOUBLE)) AND count(*) = count(DISTINCT holder_name) AND count(*) BETWEEN 1 AND 10 AND min(TRY_CAST(hold_float_ratio AS DOUBLE)) >= 0 THEN sum(TRY_CAST(hold_float_ratio AS DOUBLE)) ELSE NULL END FROM top10_holders WHERE end_date IS NOT NULL AND ann_date IS NOT NULL GROUP BY ts_code, end_date, ann_date";
            let mut stmt = conn.prepare(sql).ok()?;
            let records = stmt
                .query_map([], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, String>(2)?,
                        r.get::<_, Option<f64>>(3)?,
                    ))
                })
                .ok()?;
            let mut reports = HashMap::<String, Vec<(String, String, Option<f64>)>>::new();
            for record in records {
                let (code, end, announced, ratio) = record.ok()?;
                reports.entry(code).or_default().push((end, announced, ratio));
            }
            for entries in reports.values_mut() {
                entries.sort_by(|a, b| {
                    a.0.as_str()
                        .max(a.1.as_str())
                        .cmp(b.0.as_str().max(b.1.as_str()))
                });
            }
            Some(reports)
        })()
        .unwrap_or_default()
    }

    pub fn load_batch_streaming(
        &self,
        ts_codes: &[String],
        adj_type: &str,
        start_date: &str,
        end_date: &str,
        mut consume: impl FnMut(String, Result<RowData, String>) -> Result<(), String>,
    ) -> Result<(), String> {
        if ts_codes.is_empty() {
            return Ok(());
        }
        let cached_index = self
            .market_cache
            .as_deref()
            .filter(|cache| {
                cache.start_date.as_str() <= start_date && end_date <= cache.end_date.as_str()
            })
            .and_then(|cache| cache.index_values.as_ref());
        let owned_index_values = if self.runtime_index_cols.is_empty() || cached_index.is_some() {
            None
        } else {
            Some(self.load_runtime_index_values(start_date, end_date)?)
        };
        let index_values_by_key = cached_index.or(owned_index_values.as_ref());

        let cached_panel = self
            .market_cache
            .as_deref()
            .filter(|cache| {
                cache.start_date.as_str() <= start_date && end_date <= cache.end_date.as_str()
            })
            .and_then(|cache| cache.panel_values.as_ref());
        let owned_panel_values = if self.runtime_panel_fields.is_empty() || cached_panel.is_some() {
            None
        } else {
            Some(panel::load_values(
                &self.conn,
                &self.source_dir,
                &self.runtime_panel_fields,
                ts_codes,
                start_date,
                end_date,
            )?)
        };
        let panel_values = cached_panel.or(owned_panel_values.as_ref());
        let shareholder_reports = self.load_tor_r_reports(ts_codes);
        let empty_row = || RowData {
            trade_dates: Vec::new(),
            cols: self
                .cols_table
                .iter()
                .map(|(_, key)| (key.clone(), Vec::new()))
                .collect(),
        };
        let finish_row = |ts_code: &str, mut row: RowData| -> Result<RowData, String> {
            self.inject_estimated_market_cap(&mut row)?;
            self.apply_tor_r(&mut row, shareholder_reports.get(ts_code));
            if let Some(values) = &index_values_by_key {
                self.inject_runtime_index_series(&mut row, values);
            }
            if let Some(values) = &panel_values {
                panel::inject_values(&mut row, ts_code, &self.runtime_panel_fields, values);
            }
            row.validate()?;
            Ok(row)
        };
        let mut delivered = HashSet::new();
        let mut consumer_error = None;
        let result = read_with_retry("读取流式批量行情", || -> Result<(), String> {
            let remaining = ts_codes
                .iter()
                .filter(|code| !delivered.contains(code.as_str()))
                .cloned()
                .collect::<Vec<_>>();
            if remaining.is_empty() {
                return Ok(());
            }
            let sql = self.batch_query_sql(&remaining, None);
            let mut stmt = self
                .conn
                .prepare(&sql)
                .map_err(|e| format!("预编译流式批量查询SQL失败:{e}"))?;
            stmt.execute(params![adj_type, start_date, end_date]).map_err(|e| format!(
                "执行流式批量查询失败: 原始行情库={}, adj_type={adj_type}, 区间={start_date}-{end_date}, 股票={}: {e}",
                self.conn.path().map_or_else(|| "<内存>".to_string(), |path| path.display().to_string()), remaining.join(",")
            ))?;
            let mut deliver = |code: String, row: RowData| {
                let row = finish_row(&code, row);
                match consume(code.clone(), row) {
                    Ok(()) => {
                        delivered.insert(code);
                        true
                    }
                    Err(error) => {
                        // 回调可能已经计算或写入，不能因其错误中包含 I/O 文本就重放。
                        consumer_error = Some(error);
                        false
                    }
                }
            };
            let mut current_code: Option<String> = None;
            let mut current_row = empty_row();
            while let Some(array) = stmt
                .step()
                .map_err(|e| format!("读取流式行情数据块失败:{e}"))?
            {
                let batch = duckdb::arrow::record_batch::RecordBatch::from(&array);
                let codes = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .ok_or("流式批量查询ts_code不是字符串")?;
                let dates = batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .ok_or("流式批量查询trade_date不是字符串")?;
                let numeric = (0..self.cols_table.len())
                    .map(|index| {
                        batch
                            .column(index + 2)
                            .as_any()
                            .downcast_ref::<Float64Array>()
                            .ok_or("流式批量查询数值列不是DOUBLE")
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                for index in 0..batch.num_rows() {
                    if codes.is_null(index) || dates.is_null(index) {
                        return Err("流式批量行情的股票代码或交易日为空".into());
                    }
                    let ts_code = codes.value(index);
                    if current_code.as_deref() != Some(ts_code) {
                        if let Some(previous_code) = current_code.replace(ts_code.to_string()) {
                            let previous_row = std::mem::replace(&mut current_row, empty_row());
                            if !deliver(previous_code, previous_row) {
                                return Ok(());
                            }
                        }
                    }
                    current_row.trade_dates.push(dates.value(index).to_string());
                    for ((_, key), column) in self.cols_table.iter().zip(&numeric) {
                        current_row
                            .cols
                            .get_mut(key)
                            .expect("selected column")
                            .push((!column.is_null(index)).then(|| column.value(index)));
                    }
                }
            }
            drop(stmt);
            if let Some(last_code) = current_code {
                if !deliver(last_code, current_row) {
                    return Ok(());
                }
            }
            Ok(())
        });
        match consumer_error {
            Some(error) => Err(error),
            None => result,
        }
    }

    fn batch_query_sql(&self, ts_codes: &[String], tail_rows: Option<usize>) -> String {
        let mut select_cols = vec!["ts_code".to_string(), "trade_date".to_string()];
        for (db_col, _) in &self.cols_table {
            select_cols.push(format!(
                "TRY_CAST(\"{}\" AS DOUBLE) AS \"{}\"",
                db_col, db_col
            ));
        }
        let escaped = ts_codes
            .iter()
            .map(|code| format!("'{}'", code.replace('\'', "''")))
            .collect::<Vec<_>>();
        format!(
            r#"
            SELECT
                {}
            FROM stock_data
            WHERE ts_code IN ({})
              AND adj_type = ?
              AND trade_date >= ?
              AND trade_date <= ?
            {}
            ORDER BY ts_code, trade_date ASC
            "#,
            select_cols.join(",\n"),
            escaped.join(", "),
            tail_rows.map(|count| format!("QUALIFY row_number() OVER (PARTITION BY ts_code ORDER BY trade_date DESC) <= {count}")).unwrap_or_default()
        )
    }

    fn inject_panel(&self, ts_code: &str, row: &mut RowData) -> Result<(), String> {
        if self.runtime_panel_fields.is_empty() {
            return Ok(());
        }
        if let (Some(start), Some(end)) = (row.trade_dates.first(), row.trade_dates.last()) {
            let cached = self
                .market_cache
                .as_deref()
                .filter(|cache| {
                    cache.start_date.as_str() <= start.as_str()
                        && end.as_str() <= cache.end_date.as_str()
                })
                .and_then(|cache| cache.panel_values.as_ref());
            if let Some(values) = cached {
                panel::inject_values(row, ts_code, &self.runtime_panel_fields, values);
            } else {
                let values = panel::load_values(
                    &self.conn,
                    &self.source_dir,
                    &self.runtime_panel_fields,
                    &[ts_code.to_string()],
                    start,
                    end,
                )?;
                panel::inject_values(row, ts_code, &self.runtime_panel_fields, &values);
            }
        }
        Ok(())
    }

    fn inject_estimated_market_cap(&self, row_data: &mut RowData) -> Result<(), String> {
        let amount_col = row_data.cols.get("AMOUNT").map(Vec::as_slice);
        let tor_col = row_data.cols.get("TOR").map(Vec::as_slice);
        let series = (0..row_data.trade_dates.len())
            .map(|index| {
                extras::estimate_market_cap(
                    amount_col.and_then(|v| v[index]),
                    tor_col.and_then(|v| v[index]),
                )
            })
            .collect();
        row_data.cols.insert("TOTAL_MV_YI".to_string(), series);
        Ok(())
    }

    pub fn load_tor_r_reports(
        &self,
        codes: &[String],
    ) -> HashMap<String, Vec<(String, String, Option<f64>)>> {
        if !self.inject_tor_r || codes.is_empty() {
            return HashMap::new();
        }
        (|| {
            let conn = self.shareholder_conn.as_ref()?;
            let placeholders = vec!["?"; codes.len()].join(",");
            let sql = format!("SELECT ts_code, end_date, ann_date, CASE WHEN count(*) = count(TRY_CAST(hold_float_ratio AS DOUBLE)) AND count(*) = count(DISTINCT holder_name) AND count(*) BETWEEN 1 AND 10 AND min(TRY_CAST(hold_float_ratio AS DOUBLE)) >= 0 THEN sum(TRY_CAST(hold_float_ratio AS DOUBLE)) ELSE NULL END FROM top10_holders WHERE ts_code IN ({placeholders}) AND end_date IS NOT NULL AND ann_date IS NOT NULL GROUP BY ts_code, end_date, ann_date");
            let mut stmt = conn.prepare(&sql).ok()?;
            let records = stmt.query_map(duckdb::params_from_iter(codes.iter()), |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, String>(2)?, r.get::<_, Option<f64>>(3)?))).ok()?;
            let mut reports = HashMap::<String, Vec<(String, String, Option<f64>)>>::new();
            for record in records {
                let (code, end, announced, ratio) = record.ok()?;
                reports.entry(code).or_default().push((end, announced, ratio));
            }
            for entries in reports.values_mut() {
                entries.sort_by(|a, b| a.0.as_str().max(a.1.as_str()).cmp(b.0.as_str().max(b.1.as_str())));
            }
            Some(reports)
        })().unwrap_or_default()
    }

    pub fn inject_tor_r(&self, ts_code: &str, row: &mut RowData) {
        let reports = self.load_tor_r_reports(&[ts_code.to_string()]);
        self.apply_tor_r(row, reports.get(ts_code));
    }

    pub fn apply_tor_r(
        &self,
        row: &mut RowData,
        reports: Option<&Vec<(String, String, Option<f64>)>>,
    ) {
        if !self.inject_tor_r {
            return;
        }
        let tor_col = row.cols.get("TOR").map(Vec::as_slice);
        let mut next = 0;
        let mut latest: Option<&(String, String, Option<f64>)> = None;
        let values = row
            .trade_dates
            .iter()
            .enumerate()
            .map(|(index, date)| {
                if let Some(reports) = reports {
                    while next < reports.len()
                        && &reports[next].0 <= date
                        && &reports[next].1 < date
                    {
                        let report = &reports[next];
                        if latest.is_none_or(|old| report.0 >= old.0) {
                            latest = Some(report);
                        }
                        next += 1;
                    }
                }
                let ratio = latest?.2?;
                let tor = tor_col?.get(index).copied().flatten()?;
                (ratio.is_finite()
                    && (0.0..100.0).contains(&ratio)
                    && tor.is_finite()
                    && tor >= 0.0)
                    .then_some(tor / (1.0 - ratio / 100.0))
                    .filter(|value| value.is_finite())
            })
            .collect();
        row.cols.insert("TOR_R".into(), values);
    }

    fn list_distinct_stock_data_col(
        &self,
        col: &str,
        label: &str,
        adj_type: &str,
        start_date: &str,
        end_date: &str,
    ) -> Result<Vec<String>, String> {
        let sql = format!(
            "SELECT DISTINCT {col}
             FROM stock_data
             WHERE adj_type = ?
               AND trade_date >= ?
               AND trade_date <= ?
             ORDER BY {col} ASC"
        );

        read_with_retry(label, || -> Result<_, String> {
            let mut list = Vec::with_capacity(512);
            let mut stmt = self
                .conn
                .prepare(&sql)
                .map_err(|e| format!("sql预编译失败:{e}"))?;
            let mut rows = stmt
                .query(params![adj_type, start_date, end_date])
                .map_err(|e| format!("数据库查询失败:{e}"))?;

            while let Some(row) = rows.next().map_err(|e| format!("{e}"))? {
                let value: String = row.get(0).map_err(|e| format!("{e}"))?;
                list.push(value);
            }

            Ok(list)
        })
    }

    pub fn list_ts_code(
        &self,
        adj_type: &str,
        start_date: &str,
        end_date: &str,
    ) -> Result<Vec<String>, String> {
        self.list_distinct_stock_data_col(
            "ts_code",
            "读取行情股票列表",
            adj_type,
            start_date,
            end_date,
        )
    }

    pub fn list_trade_dates(
        &self,
        adj_type: &str,
        start_date: &str,
        end_date: &str,
    ) -> Result<Vec<String>, String> {
        self.list_distinct_stock_data_col(
            "trade_date",
            "读取行情交易日列表",
            adj_type,
            start_date,
            end_date,
        )
    }

    fn inject_runtime_index(&self, row_data: &mut RowData) -> Result<(), String> {
        if self.runtime_index_cols.is_empty() || row_data.trade_dates.is_empty() {
            return Ok(());
        }

        let start_date = row_data
            .trade_dates
            .first()
            .map(String::as_str)
            .ok_or_else(|| "trade_dates为空".to_string())?;
        let end_date = row_data
            .trade_dates
            .last()
            .map(String::as_str)
            .ok_or_else(|| "trade_dates为空".to_string())?;
        let cached = self
            .market_cache
            .as_deref()
            .filter(|cache| {
                cache.start_date.as_str() <= start_date && end_date <= cache.end_date.as_str()
            })
            .and_then(|cache| cache.index_values.as_ref());
        if let Some(index_values_by_key) = cached {
            self.inject_runtime_index_series(row_data, index_values_by_key);
        } else {
            let index_values_by_key = self.load_runtime_index_values(start_date, end_date)?;
            self.inject_runtime_index_series(row_data, &index_values_by_key);
        }
        Ok(())
    }

    fn load_runtime_index_values(
        &self,
        start_date: &str,
        end_date: &str,
    ) -> Result<HashMap<String, HashMap<String, Option<f64>>>, String> {
        if self.runtime_index_cols.is_empty() {
            return Ok(HashMap::new());
        }
        let escaped_ts_codes = self
            .runtime_index_cols
            .iter()
            .map(|item| format!("'{}'", item.ts_code.replace('\'', "''")))
            .collect::<Vec<_>>()
            .join(", ");
        let selected_columns = self
            .runtime_index_cols
            .iter()
            .map(|item| {
                format!(
                    "TRY_CAST(\"{}\" AS DOUBLE)",
                    item.db_column.replace('"', "\"\"")
                )
            })
            .collect::<Vec<_>>()
            .join(", ");
        let sql = format!(
            r#"
                SELECT ts_code, trade_date, {selected_columns}
                FROM stock_data
                WHERE ts_code IN ({escaped_ts_codes})
                  AND adj_type = ?
                  AND trade_date >= ?
                  AND trade_date <= ?
                ORDER BY ts_code ASC, trade_date ASC
                "#
        );
        read_with_retry("读取指数行情", || -> Result<_, String> {
            let mut stmt = self
                .conn
                .prepare(&sql)
                .map_err(|e| format!("预编译指数运行时列SQL失败:{e}"))?;
            let mut rows = stmt
                .query(params!["ind", start_date, end_date])
                .map_err(|e| format!("查询指数运行时列失败:{e}"))?;

            let mut out = self
                .runtime_index_cols
                .iter()
                .map(|item| (item.runtime_key.clone(), HashMap::new()))
                .collect::<HashMap<_, _>>();
            while let Some(row) = rows
                .next()
                .map_err(|e| format!("读取指数运行时列失败:{e}"))?
            {
                let ts_code: String = row.get(0).map_err(|e| format!("读取指数ts_code失败:{e}"))?;
                let trade_date: String = row
                    .get(1)
                    .map_err(|e| format!("读取指数trade_date失败:{e}"))?;
                for (i, index_col) in self.runtime_index_cols.iter().enumerate() {
                    if ts_code == index_col.ts_code {
                        let value: Option<f64> = row
                            .get(i + 2)
                            .map_err(|e| format!("读取指数{}失败:{e}", index_col.runtime_key))?;
                        if let Some(values_by_date) = out.get_mut(&index_col.runtime_key) {
                            values_by_date.insert(trade_date.clone(), value);
                        }
                    }
                }
            }

            Ok(out)
        })
    }

    fn inject_runtime_index_series(
        &self,
        row_data: &mut RowData,
        index_values_by_key: &HashMap<String, HashMap<String, Option<f64>>>,
    ) {
        for index_col in &self.runtime_index_cols {
            let values_by_date = index_values_by_key.get(&index_col.runtime_key);
            let mut series = Vec::with_capacity(row_data.trade_dates.len());
            for trade_date in &row_data.trade_dates {
                series.push(
                    values_by_date
                        .and_then(|values| values.get(trade_date.as_str()))
                        .copied()
                        .flatten(),
                );
            }
            row_data.cols.insert(index_col.runtime_key.clone(), series);
        }
    }
}

fn runtime_key_required(required_runtime_keys: &HashSet<String>, runtime_key: &str) -> bool {
    required_runtime_keys.contains(runtime_key)
}

#[derive(Debug, Clone, serde::Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScoreConfig {
    pub version: u32,
    #[serde(default)]
    pub rule: Vec<ScoreRule>,
}

fn default_enabled() -> bool {
    true
}

pub fn deserialize_composite_weights<'de, D>(deserializer: D) -> Result<Option<[f64; 5]>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let opt = Option::<Vec<f64>>::deserialize(deserializer)?;
    match opt {
        None => Ok(None),
        Some(v) if v.len() == 3 => Ok(Some([v[0], v[1], v[2], 0.0, 0.0])),
        Some(v) if v.len() == 4 => Ok(Some([v[0], v[1], v[2], v[3], 0.0])),
        Some(v) if v.len() == 5 => Ok(Some([v[0], v[1], v[2], v[3], v[4]])),
        Some(v) => Err(serde::de::Error::custom(format!(
            "composite_weights 须为 3、4 或 5 个数字，当前长度={}",
            v.len()
        ))),
    }
}

#[derive(Debug, Clone, serde::Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScoreRule {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    pub name: String,
    #[serde(default = "default_enabled")]
    pub enabled: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tags: Vec<String>,
    #[serde(default)]
    pub explain: String,
    pub when: String,
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub fields: std::collections::BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub progress_hint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub intraday_watch: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub intraday_watch_hint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub similarity_score: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub similarity_score_hint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub five_day_score: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub five_day_score_hint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sector_score: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sector_score_hint: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_composite_weights"
    )]
    pub composite_weights: Option<[f64; 5]>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub composite_hint: Option<String>,
}

impl ScoreRule {
    pub fn effective_id(&self) -> &str {
        self.id
            .as_deref()
            .map(str::trim)
            .filter(|id| !id.is_empty())
            .unwrap_or_else(|| self.name.trim())
    }
}

/// 剥离 `score_rule.toml` 中不影响历史触发/推进分计算的纯展示、盘中或策略相似合成字段
///（`intraday_watch`、`similarity_score`、`composite_weights`、`watch_hint`、`explain`、`tags`），
/// 并整块剥离 `enabled = false` 的停用 `[[rule]]` 规则（同时忽略显式 `enabled = true` 与默认启用的写法差异），
/// 用于判定策略是否需要重算或阻断工作流。
pub fn strip_score_rule_non_calc_fields(text: &str) -> String {
    let mut sections: Vec<String> = Vec::new();
    let mut current_lines: Vec<&str> = Vec::new();
    let mut is_rule = false;
    let mut in_subtable = false;
    let mut disabled = false;
    let mut multiline_delim: Option<(&str, bool)> = None;
    let mut in_skipped_array = false;

    let flush_section = |sections: &mut Vec<String>, lines: &mut Vec<&str>, disabled: bool| {
        if !disabled {
            let start = lines
                .iter()
                .position(|line| !line.trim().is_empty())
                .unwrap_or(lines.len());
            let end = lines
                .iter()
                .rposition(|line| !line.trim().is_empty())
                .map_or(start, |idx| idx + 1);
            if start < end {
                sections.push(lines[start..end].join("\n"));
            }
        }
        lines.clear();
    };

    for line in text.lines() {
        if let Some((delim, skip)) = multiline_delim {
            if !skip {
                current_lines.push(line);
            }
            if line.contains(delim) {
                multiline_delim = None;
            }
            continue;
        }
        if in_skipped_array {
            if line.contains(']') {
                in_skipped_array = false;
            }
            continue;
        }

        let trimmed = line.trim_start();
        let code = trimmed.split('#').next().unwrap_or("").trim();
        if code == "[[rule]]" {
            flush_section(&mut sections, &mut current_lines, disabled);
            is_rule = true;
            in_subtable = false;
            disabled = false;
            current_lines.push(line);
            continue;
        }
        if is_rule && code.starts_with('[') && code.ends_with(']') && !code.starts_with("[[") {
            in_subtable = true;
            current_lines.push(line);
            continue;
        }

        if is_rule
            && !in_subtable
            && let Some(val) = trimmed
                .strip_prefix("enabled")
                .and_then(|rest| rest.trim_start().strip_prefix('='))
        {
            let val_code = val.split('#').next().unwrap_or("").trim();
            if val_code == "false" {
                disabled = true;
                continue;
            }
            if val_code == "true" {
                continue;
            }
        }

        let matched_non_calc_val = [
            "progress_hint",
            "intraday_watch",
            "intraday_watch_hint",
            "similarity_score",
            "similarity_score_hint",
            "five_day_score",
            "five_day_score_hint",
            "sector_score",
            "sector_score_hint",
            "composite_weights",
            "composite_hint",
            "watch_hint",
            "explain",
            "tags",
        ]
        .iter()
        .find_map(|key| {
            let rest = trimmed.strip_prefix(key)?;
            rest.trim_start().strip_prefix('=')
        });
        if let Some(val) = matched_non_calc_val {
            let val_trimmed = val.trim_start();
            if let Some(after_open) = val_trimmed.strip_prefix("\"\"\"") {
                if !after_open.contains("\"\"\"") {
                    multiline_delim = Some(("\"\"\"", true));
                }
            } else if let Some(after_open) = val_trimmed.strip_prefix("'''") {
                if !after_open.contains("'''") {
                    multiline_delim = Some(("'''", true));
                }
            } else if val_trimmed.starts_with('[') && !val_trimmed.contains(']') {
                in_skipped_array = true;
            }
            continue;
        }

        if let Some((_, val)) = trimmed.split_once('=') {
            let val_trimmed = val.trim_start();
            if let Some(after_open) = val_trimmed.strip_prefix("\"\"\"") {
                if !after_open.contains("\"\"\"") {
                    multiline_delim = Some(("\"\"\"", false));
                }
            } else if let Some(after_open) = val_trimmed.strip_prefix("'''") {
                if !after_open.contains("'''") {
                    multiline_delim = Some(("'''", false));
                }
            }
        }
        current_lines.push(line);
    }

    flush_section(&mut sections, &mut current_lines, disabled);
    sections.join("\n\n")
}

impl ScoreConfig {
    pub fn load(source_dir: &str) -> Result<ScoreConfig, String> {
        Self::load_with_strategy_path(source_dir, None)
    }

    pub fn load_with_strategy_path(
        source_dir: &str,
        strategy_path: Option<&str>,
    ) -> Result<ScoreConfig, String> {
        let rule_path = resolve_strategy_path(source_dir, strategy_path);
        let rule_toml = fs::read_to_string(&rule_path).map_err(|e| {
            format!(
                "规则文件不存在或不可读: path={}, err={e}",
                rule_path.display()
            )
        })?;
        let cfg: ScoreConfig =
            toml::from_str(&rule_toml).map_err(|e| format!("规则文件格式错误: {e}"))?;
        Self::validate(&cfg)?;
        Ok(cfg)
    }

    pub fn validate(cfg: &ScoreConfig) -> Result<(), String> {
        Self::validate_with_source(cfg, None)
    }

    pub fn validate_with_source(cfg: &ScoreConfig, source_dir: Option<&str>) -> Result<(), String> {
        if cfg.version != 3 {
            return Err("策略配置仅支持 version=3（纯 [[rule]] 的 when + fields 协议）".into());
        }
        let validator = expr_validation::RegionValidationContext::new(
            expr_validation::ExpressionRegion::StrategyRule,
            source_dir,
            None,
        );
        let mut intraday_validator = expr_validation::RegionValidationContext::new(
            expr_validation::ExpressionRegion::IntradayMonitor,
            source_dir,
            None,
        );
        let mut similarity_validator = expr_validation::RegionValidationContext::new(
            expr_validation::ExpressionRegion::ExpressionStockPick,
            source_dir,
            None,
        );
        if let Some(dir) = source_dir.map(str::trim).filter(|value| !value.is_empty()) {
            if let Ok(inds) = IndsData::load_inds(dir) {
                for ind in inds {
                    intraday_validator.add_allowed_field(ind.name.clone());
                    similarity_validator.add_allowed_field(ind.name);
                }
            }
        } else {
            intraday_validator = intraday_validator.with_strict_fields(false);
            similarity_validator = similarity_validator.with_strict_fields(false);
        }
        let mut rule_ids = HashSet::new();
        let mut rule_names = HashSet::new();
        for (i, r) in cfg.rule.iter().enumerate() {
            let n = i + 1;
            let name = r.name.trim();
            if name.is_empty() {
                return Err(format!("第{n}条规则 name 不能为空"));
            }
            if !rule_names.insert(name.to_string()) {
                return Err(format!("规则名称重复: {name}"));
            }
            if let Some(id) = &r.id
                && id.trim().is_empty()
            {
                return Err(format!("第{n}条规则({name}) id 不能为空白"));
            }
            let effective_id = r.effective_id();
            if !rule_ids.insert(effective_id.to_string()) {
                return Err(format!("规则ID重复: {effective_id}"));
            }
            if r.when.trim().is_empty() {
                return Err(format!("第{n}条规则({name}) when 不能为空"));
            }
            validator
                .validate_expression(&r.when)
                .map_err(|error| format!("第{n}条规则({name}) when：{error}"))?;
            lianghua_core::tracking::TrackExpression::compile(&r.when, &HashSet::new())
                .map_err(|error| format!("第{n}条规则({name}) when：{error}"))?;
            for (field_name, field_expr) in &r.fields {
                if field_name.trim().is_empty() {
                    return Err(format!("第{n}条规则({name}) fields 存在空列名"));
                }
                if field_expr.trim().is_empty() {
                    return Err(format!("第{n}条规则({name}) fields.{field_name} 不能为空"));
                }
                validator
                    .validate_expression(field_expr)
                    .map_err(|error| format!("第{n}条规则({name}) fields.{field_name}：{error}"))?;
                lianghua_core::tracking::TrackExpression::compile(field_expr, &HashSet::new())
                    .map_err(|error| format!("第{n}条规则({name}) fields.{field_name}：{error}"))?;
            }
            if let Some(intraday_expr) = r
                .intraday_watch
                .as_deref()
                .map(str::trim)
                .filter(|expr| !expr.is_empty())
            {
                intraday_validator
                    .validate_expression(intraday_expr)
                    .map_err(|error| format!("第{n}条规则({name}) intraday_watch：{error}"))?;
                lianghua_core::tracking::TrackExpression::compile(intraday_expr, &HashSet::new())
                    .map_err(|error| format!("第{n}条规则({name}) intraday_watch：{error}"))?;
            }
            if let Some(similarity_expr) = r
                .similarity_score
                .as_deref()
                .map(str::trim)
                .filter(|expr| !expr.is_empty())
            {
                similarity_validator
                    .validate_expression(similarity_expr)
                    .map_err(|error| format!("第{n}条规则({name}) similarity_score：{error}"))?;
                lianghua_core::tracking::TrackExpression::compile(similarity_expr, &HashSet::new())
                    .map_err(|error| format!("第{n}条规则({name}) similarity_score：{error}"))?;
            }
            if let Some(five_day_expr) = r
                .five_day_score
                .as_deref()
                .map(str::trim)
                .filter(|expr| !expr.is_empty())
            {
                validator
                    .validate_expression(five_day_expr)
                    .map_err(|error| format!("第{n}条规则({name}) five_day_score：{error}"))?;
                lianghua_core::tracking::TrackExpression::compile(five_day_expr, &HashSet::new())
                    .map_err(|error| format!("第{n}条规则({name}) five_day_score：{error}"))?;
            }
            if let Some(sector_expr) = r
                .sector_score
                .as_deref()
                .map(str::trim)
                .filter(|expr| !expr.is_empty())
            {
                validator
                    .validate_expression(sector_expr)
                    .map_err(|error| format!("第{n}条规则({name}) sector_score：{error}"))?;
                lianghua_core::tracking::TrackExpression::compile(sector_expr, &HashSet::new())
                    .map_err(|error| format!("第{n}条规则({name}) sector_score：{error}"))?;
            }
            if let Some([w_progress, w_watch, w_sim, w_five_day, w_sector]) = r.composite_weights {
                if !w_progress.is_finite()
                    || !w_watch.is_finite()
                    || !w_sim.is_finite()
                    || !w_five_day.is_finite()
                    || !w_sector.is_finite()
                    || w_progress < 0.0
                    || w_watch < 0.0
                    || w_sim < 0.0
                    || w_five_day < 0.0
                    || w_sector < 0.0
                    || (w_progress + w_watch + w_sim + w_five_day + w_sector) <= 0.0
                {
                    return Err(format!(
                        "第{n}条规则({name}) composite_weights 须为非负有限数字且总和大于0"
                    ));
                }
            }
        }
        Ok(())
    }
}

impl ScoreRule {
    pub fn load_rules(source_dir: &str) -> Result<Vec<ScoreRule>, String> {
        Self::load_rules_with_strategy_path(source_dir, None)
    }

    pub fn load_rules_with_strategy_path(
        source_dir: &str,
        strategy_path: Option<&str>,
    ) -> Result<Vec<ScoreRule>, String> {
        let config = ScoreConfig::load_with_strategy_path(source_dir, strategy_path)?;
        Ok(config
            .rule
            .into_iter()
            .filter(|rule| rule.enabled)
            .collect())
    }
}

#[derive(Deserialize)]
pub struct IndsData {
    pub version: u32,
    pub ind: Vec<IndData>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum IndicatorScope {
    #[default]
    Stock,
    Market,
    CrossSection,
    FiveDay,
}

#[derive(Clone, serde::Deserialize, serde::Serialize)]
pub struct IndData {
    #[serde(default)]
    pub scope: IndicatorScope,
    pub name: String,
    pub expr: String,
    pub prec: usize,
}

impl IndsData {
    pub fn parse_from_text(ind_toml: &str) -> Result<Vec<IndData>, String> {
        let mut cfg: IndsData =
            toml::from_str(ind_toml).map_err(|e| format!("指标文件格式错误: {e}"))?;

        for ind in &mut cfg.ind {
            ind.name = ind.name.trim().to_ascii_uppercase();
        }

        Self::validate_inds(&cfg.ind)?;
        Ok(cfg.ind)
    }

    pub fn load_inds(source_dir: &str) -> Result<Vec<IndData>, String> {
        let ind_path = ind_toml_path(source_dir);
        let ind_toml = fs::read_to_string(&ind_path).map_err(|e| {
            format!(
                "指标文件不存在或不可读: path={}, err={e}",
                ind_path.display()
            )
        })?;
        Self::parse_from_text(&ind_toml)
    }

    fn validate_inds(inds: &[IndData]) -> Result<(), String> {
        let mut seen = HashSet::new();

        for (i, ind) in inds.iter().enumerate() {
            let n = i + 1;
            let name = ind.name.trim();
            if name.starts_with("__CS_INTERNAL_") {
                return Err("指标名不能使用内部前缀__CS_INTERNAL_".into());
            }
            if matches!(
                ind.scope,
                IndicatorScope::Market | IndicatorScope::CrossSection
            ) && (STOCK_DATA_RUNTIME_FIELDS.iter().any(|field| {
                field.runtime_key == name || field.db_column.eq_ignore_ascii_case(name)
            }) || RUNTIME_INDEX_COLS.iter().any(|(_, key)| *key == name)
                || SIMILARITY_RUNTIME_FIELDS.contains(&name)
                || matches!(
                    name,
                    "SESSION"
                        | "LISTED_DAYS"
                        | "TOTAL_MV_YI"
                        | "TOR_R"
                        | "RANK"
                        | "SCORE"
                        | "ZHANG"
                        | "BOARD_ID"
                        | "INDUSTRY_ID"
                        | "CONCEPT_ID"
                ))
            {
                return Err(format!("跨股票指标{name}不能覆盖基础输入字段"));
            }

            if name.is_empty() {
                return Err(format!("第{n}个指标的输出名称为空"));
            } else {
                let mut chars = name.chars();

                let Some(first) = chars.next() else {
                    return Err(format!(
                        "第{n}个指标名称非法: {name}，只允许 ASCII 字母/数字/_，且不能以数字开头"
                    ));
                };

                if !(first.is_ascii_alphabetic() || first == '_') {
                    return Err(format!("第{n}个指标名称非法: {name}，不能以数字开头"));
                }

                if !chars.all(|ch| ch.is_ascii_alphanumeric() || ch == '_') {
                    return Err(format!(
                        "第{n}个指标名称非法: {name}，只允许 ASCII 字母/数字/_"
                    ));
                }
            }

            if !seen.insert(name.to_string()) {
                return Err(format!("第{n}个指标名称重复: {name}"));
            }

            if ind.expr.trim().is_empty() {
                return Err(format!("第{n}个指标的表达式为空"));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::fs::{create_dir_all, remove_dir_all};
    use std::path::PathBuf;
    use std::time::{SystemTime, UNIX_EPOCH};

    use super::{
        DataReader, RuntimeKeyCollectOptions, ScoreConfig,
        collect_assigned_names_from_expr_program, collect_runtime_keys_from_expr_programs,
    };
    use crate::expr::validation::parse_expression_program;
    use duckdb::{Connection, params};

    fn temp_dir_path(prefix: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system time")
            .as_nanos();
        std::env::temp_dir().join(format!(
            "lianghua-rs-{prefix}-{}-{nanos}",
            std::process::id()
        ))
    }

    #[test]
    fn wal_recovery_only_removes_corrupt_wal_and_retries_once() {
        let dir = temp_dir_path("wal-recovery");
        create_dir_all(&dir).unwrap();
        let path = dir.join("result.db");
        let wal = dir.join("result.db.wal");
        for (message, expected_calls, keep_wal) in [
            (
                "Data Corruption Error: Failure while replaying WAL file result.db.wal: WAL cannot contain more than one checkpoint marker",
                2,
                false,
            ),
            (
                "IO Error: Failure while replaying WAL file result.db.wal: Permission denied",
                1,
                true,
            ),
            ("Data Corruption Error: invalid database header", 1, true),
            ("IO Error: Could not set lock on file", 1, true),
        ] {
            std::fs::write(&wal, b"wal").unwrap();
            let mut calls = 0;
            let result = super::open_db_with_wal_recovery(&path, || {
                calls += 1;
                Err(duckdb::Error::DuckDBFailure(
                    duckdb::ffi::Error::new(1),
                    Some(message.to_string()),
                ))
            });
            assert!(result.is_err());
            assert_eq!(calls, expected_calls);
            assert_eq!(wal.exists(), keep_wal);
        }
        std::fs::write(&wal, b"wal").unwrap();
        let mut calls = 0;
        let conn = super::open_db_with_wal_recovery(&path, || {
            calls += 1;
            if calls == 1 {
                Err(duckdb::Error::DuckDBFailure(
                    duckdb::ffi::Error::new(1),
                    Some(
                        "Data Corruption Error: Failure while replaying WAL file result.db.wal"
                            .into(),
                    ),
                ))
            } else {
                Connection::open_in_memory()
            }
        })
        .unwrap();
        assert_eq!(calls, 2);
        assert!(!wal.exists());
        drop(conn);
        remove_dir_all(dir).unwrap();
    }

    #[test]
    fn score_config_validates_current_version_and_rejects_old_versions() {
        let valid: ScoreConfig = toml::from_str(
            "version = 3\n[[rule]]\nname = 'r1'\nwhen = 'C > 0'\nexplain = 'test'\n",
        )
        .expect("v3 score config should parse");
        ScoreConfig::validate(&valid).unwrap();
        let old: ScoreConfig = toml::from_str("version = 2\nrule = []\n").unwrap();
        assert!(ScoreConfig::validate(&old).is_err());
    }

    #[test]
    fn preload_market_cache_serves_hits_across_clones_and_falls_back_outside_range() {
        let source_dir = temp_dir_path("preload-market-cache");
        create_dir_all(&source_dir).unwrap();
        let source = source_dir.to_str().unwrap();
        std::fs::write(
            source_dir.join("ind.toml"),
            "version = 1\n[[ind]]\nname = 'MKT_AVG'\nscope = 'market'\nexpr = 'CS_MEAN(PCT_CHG)'\nprec = 4\n",
        )
        .unwrap();
        let conn = Connection::open(source_dir.join("stock_data.db")).unwrap();
        conn.execute_batch(
            "CREATE TABLE stock_data (ts_code VARCHAR, trade_date VARCHAR, adj_type VARCHAR, close DOUBLE, pct_chg DOUBLE);
             INSERT INTO stock_data VALUES
               ('000001.SZ','20240102','qfq',10.0,1.0),
               ('000001.SZ','20240103','qfq',11.0,2.0),
               ('000001.SZ','20240104','qfq',12.0,3.0),
               ('000001.SH','20240102','ind',3000.0,0.5),
               ('000001.SH','20240103','ind',3010.0,0.7),
               ('000001.SH','20240104','ind',3020.0,0.9);
             CREATE TABLE indicator_panel_values(name VARCHAR, ts_code VARCHAR, trade_date VARCHAR, value DOUBLE);
             CREATE TABLE indicator_panel_sessions(trade_date VARCHAR);
             CREATE TABLE indicator_panel_state(id INTEGER, version INTEGER, signature VARCHAR, dirty_from VARCHAR);
             INSERT INTO indicator_panel_sessions VALUES ('20240102'),('20240103'),('20240104');
             INSERT INTO indicator_panel_values VALUES
               ('MKT_AVG','','20240102',10.0),
               ('MKT_AVG','','20240103',11.0),
               ('MKT_AVG','','20240104',12.0);",
        )
        .unwrap();
        let defs = super::panel::definitions(source).unwrap();
        conn.execute(
            "INSERT INTO indicator_panel_state VALUES (1, 1, ?, NULL)",
            [super::panel::config_signature(source, &defs).unwrap()],
        )
        .unwrap();

        let keys = ["C", "I", "MKT_AVG"]
            .into_iter()
            .map(str::to_string)
            .collect();
        let mut reader =
            DataReader::new_inner(source, Some(&keys), Some(conn.try_clone().unwrap()), None)
                .unwrap();
        reader.preload_market_cache("20240102", "20240103").unwrap();
        let cloned = reader.try_clone().unwrap();

        // Mutate underlying DB values after preload so cache hits are observably distinct from DB reads.
        conn.execute_batch(
            "UPDATE stock_data SET pct_chg = 99.0 WHERE ts_code = '000001.SH' AND trade_date IN ('20240102','20240103');
             UPDATE indicator_panel_values SET value = 99.0 WHERE name = 'MKT_AVG' AND trade_date IN ('20240102','20240103');",
        )
        .unwrap();

        // In-range queries hit the preloaded cache on both original and cloned readers.
        let hit_one = cloned
            .load_one("000001.SZ", "qfq", "20240102", "20240103")
            .unwrap();
        assert_eq!(hit_one.cols["I"], vec![Some(0.5), Some(0.7)]);
        assert_eq!(hit_one.cols["MKT_AVG"], vec![Some(10.0), Some(11.0)]);

        let hit_batch = cloned
            .load_batch(&["000001.SZ".into()], "qfq", "20240102", "20240103")
            .unwrap();
        assert_eq!(hit_batch["000001.SZ"].cols["I"], vec![Some(0.5), Some(0.7)]);
        assert_eq!(
            hit_batch["000001.SZ"].cols["MKT_AVG"],
            vec![Some(10.0), Some(11.0)]
        );

        let mut hit_stream = None;
        cloned
            .load_batch_streaming(
                &["000001.SZ".into()],
                "qfq",
                "20240102",
                "20240103",
                |_, row| {
                    hit_stream = Some(row?);
                    Ok(())
                },
            )
            .unwrap();
        let hit_stream = hit_stream.unwrap();
        assert_eq!(hit_stream.cols["I"], vec![Some(0.5), Some(0.7)]);
        assert_eq!(hit_stream.cols["MKT_AVG"], vec![Some(10.0), Some(11.0)]);

        // Out-of-range query falls back to DB and observes updated + uncovered dates.
        let fallback = cloned
            .load_one("000001.SZ", "qfq", "20240102", "20240104")
            .unwrap();
        assert_eq!(fallback.cols["I"], vec![Some(99.0), Some(99.0), Some(0.9)]);
        assert_eq!(
            fallback.cols["MKT_AVG"],
            vec![Some(99.0), Some(99.0), Some(12.0)]
        );

        drop(cloned);
        drop(reader);
        drop(conn);
        let _ = remove_dir_all(source_dir);
    }

    #[test]
    fn cloned_reader_shares_database_but_has_independent_connection() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch("CREATE TABLE stock_data(ts_code VARCHAR,trade_date VARCHAR,adj_type VARCHAR,close DOUBLE)").unwrap();
        let keys = ["C".to_string()].into_iter().collect();
        let reader = DataReader::new_inner("", Some(&keys), Some(conn), None).unwrap();
        let cloned = reader.try_clone().unwrap();
        cloned
            .conn
            .execute_batch("INSERT INTO stock_data VALUES ('A','20240101','qfq',12)")
            .unwrap();
        assert_eq!(
            reader
                .conn
                .query_row("SELECT close FROM stock_data", [], |r| r.get::<_, f64>(0))
                .unwrap(),
            12.0
        );
        drop(reader);
        assert_eq!(
            cloned
                .load_one("A", "qfq", "20240101", "20240101")
                .unwrap()
                .cols["C"],
            vec![Some(12.0)]
        );
    }

    #[test]
    fn tor_r_uses_announced_float_ratios_and_missing_data_is_unknown() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch("CREATE TABLE stock_data (ts_code VARCHAR, trade_date VARCHAR, adj_type VARCHAR, tor DOUBLE)").unwrap();
        let keys = ["TOR_R".to_string()].into_iter().collect();
        let mut reader = DataReader::new_inner("", Some(&keys), Some(conn), None).unwrap();
        let company = Connection::open_in_memory().unwrap();
        company.execute_batch("CREATE TABLE top10_holders (ts_code VARCHAR, end_date VARCHAR, ann_date VARCHAR, holder_name VARCHAR, hold_float_ratio DOUBLE); INSERT INTO top10_holders VALUES ('A','20240331','20240430','one',20), ('A','20240331','20240430','two',30), ('A','20240630','20240801','one',NULL)").unwrap();
        reader.shareholder_conn = Some(company);
        let mut row = super::RowData {
            trade_dates: ["20240430", "20240506", "20240802"]
                .map(str::to_string)
                .to_vec(),
            cols: [("TOR".into(), vec![Some(5.0); 3])].into_iter().collect(),
        };
        reader.inject_tor_r("A", &mut row);
        assert_eq!(row.cols["TOR_R"], vec![None, Some(10.0), None]);
        reader.shareholder_conn.as_ref().unwrap().execute_batch("INSERT INTO top10_holders VALUES ('A','20240331','20240510','one',10), ('A','20240331','20240510','two',30)").unwrap();
        row.trade_dates = ["20240506", "20240510", "20240513"]
            .map(str::to_string)
            .to_vec();
        reader.inject_tor_r("A", &mut row);
        assert_eq!(
            row.cols["TOR_R"],
            vec![Some(10.0), Some(10.0), Some(5.0 / 0.6)]
        );
        // Verify batch streaming TOR_R matches per-stock injection across multiple stocks.
        reader
            .conn
            .execute_batch(
                "INSERT INTO stock_data VALUES
                 ('A','20240506','qfq',5.0),('A','20240510','qfq',5.0),('A','20240513','qfq',5.0),
                 ('B','20240506','qfq',4.0),('B','20240510','qfq',4.0)",
            )
            .unwrap();
        let mut streamed = std::collections::HashMap::new();
        reader
            .load_batch_streaming(
                &["A".into(), "B".into()],
                "qfq",
                "20240506",
                "20240513",
                |code, r| {
                    streamed.insert(code, r?);
                    Ok(())
                },
            )
            .unwrap();
        assert_eq!(
            streamed["A"].cols["TOR_R"],
            vec![Some(10.0), Some(10.0), Some(5.0 / 0.6)]
        );
        assert_eq!(streamed["B"].cols["TOR_R"], vec![None, None]);
        reader.shareholder_conn = None;
        reader.inject_tor_r("A", &mut row);
        assert_eq!(row.cols["TOR_R"], vec![None; 3]);
        reader.inject_tor_r = false;
        row.cols.remove("TOR_R");
        reader.inject_tor_r("A", &mut row);
        assert!(!row.cols.contains_key("TOR_R"));
    }

    #[test]
    fn total_mv_yi_expression_collects_amount_and_turnover_dependencies() {
        use super::{RuntimeKeyCollectOptions, collect_runtime_keys_from_expr_programs};
        use crate::expr::parser::{Parser, lex_all};

        let tokens = lex_all("TOTAL_MV_YI <= 300");
        let mut parser = Parser::new(tokens);
        let program = parser.parse_main().expect("expression should parse");
        let keys = collect_runtime_keys_from_expr_programs(
            &[&program],
            RuntimeKeyCollectOptions {
                always_keys: &[],
                injected_keys: &["TOTAL_MV_YI"],
                aliases: &[],
            },
        );

        assert!(keys.contains("AMOUNT"));
        assert!(keys.contains("TOR"));
        assert!(!keys.contains("C"));
        assert!(!keys.contains("TOTAL_MV"));
        assert!(!keys.contains("TOTAL_MV_YI"));
    }

    #[test]
    fn data_reader_injects_requested_index_runtime_columns() {
        let source_dir = temp_dir_path("runtime-index-pct");
        create_dir_all(&source_dir).expect("create temp dir");
        let db_path = source_dir.join("stock_data.db");
        let conn = Connection::open(&db_path).expect("open db");
        conn.execute_batch(
            r#"
            CREATE TABLE stock_data (
                ts_code VARCHAR,
                trade_date VARCHAR,
                adj_type VARCHAR,
                open DOUBLE,
                close DOUBLE,
                pct_chg DOUBLE,
                vol DOUBLE,
                MA5 DOUBLE
            )
            "#,
        )
        .expect("create stock_data");

        for (ts_code, trade_date, adj_type, open, close, pct_chg, vol, ma5) in [
            ("000001.SZ", "20240102", "qfq", 9.0, 10.0, 1.0, 100.0, 9.5),
            ("000001.SZ", "20240103", "qfq", 10.0, 11.0, 2.0, 110.0, 10.0),
            (
                "000001.SH",
                "20240102",
                "ind",
                2990.0,
                3000.0,
                0.5,
                900.0,
                2980.0,
            ),
            (
                "000001.SH",
                "20240103",
                "ind",
                3000.0,
                3010.0,
                0.7,
                920.0,
                2990.0,
            ),
            (
                "399300.SZ",
                "20240102",
                "ind",
                3490.0,
                3500.0,
                1.5,
                800.0,
                3450.0,
            ),
            (
                "399300.SZ",
                "20240103",
                "ind",
                3510.0,
                3520.0,
                1.7,
                810.0,
                3470.0,
            ),
            (
                "000852.SH",
                "20240103",
                "ind",
                4990.0,
                5000.0,
                -0.2,
                700.0,
                4900.0,
            ),
        ] {
            conn.execute(
                "INSERT INTO stock_data VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                params![
                    ts_code, trade_date, adj_type, open, close, pct_chg, vol, ma5
                ],
            )
            .expect("insert row");
        }

        conn.execute_batch(
            "INSERT INTO stock_data VALUES
            ('000002.SZ','20231229','qfq',9,9.5,NULL,100,NULL),
            ('000002.SZ','20240103','qfq',10,11,1,200,10),
            ('000002.SZ','20240104','qfq',11,12,1,300,11)",
        )
        .unwrap();

        let program = parse_expression_program(
            "C > 0 AND I > 0 AND I300 > 0 AND I1000 > 0 AND I_PCT_CHG > 0 AND I_V > 0 AND I_O > 0 AND I300_C > 0 AND I300_MA5 > 0",
        )
        .expect("parse index expression");
        let required = collect_runtime_keys_from_expr_programs(
            &[&program],
            RuntimeKeyCollectOptions {
                always_keys: &[],
                injected_keys: &[],
                aliases: &[],
            },
        );
        let reader = DataReader::new_with_runtime_keys(
            source_dir.to_str().expect("utf8 source dir"),
            &required,
        )
        .expect("build reader");
        let row_data = reader
            .load_one("000001.SZ", "qfq", "20240102", "20240103")
            .expect("load row");

        assert_eq!(row_data.cols["C"], vec![Some(10.0), Some(11.0)]);
        assert_eq!(row_data.cols["I"], vec![Some(0.5), Some(0.7)]);
        assert_eq!(row_data.cols["I300"], vec![Some(1.5), Some(1.7)]);
        assert_eq!(row_data.cols["I1000"], vec![None, Some(-0.2)]);
        assert_eq!(row_data.cols["I_PCT_CHG"], row_data.cols["I"]);
        assert_eq!(row_data.cols["I_V"], vec![Some(900.0), Some(920.0)]);
        assert_eq!(row_data.cols["I_O"], vec![Some(2990.0), Some(3000.0)]);
        assert_eq!(row_data.cols["I300_C"], vec![Some(3500.0), Some(3520.0)]);
        assert_eq!(row_data.cols["I300_MA5"], vec![Some(3450.0), Some(3470.0)]);
        assert!(!row_data.cols.contains_key("ISZ"));

        let tail = reader
            .load_one_tail_rows("000001.SZ", "qfq", "20240103", 1)
            .expect("load tail");
        assert_eq!(tail.cols["I_V"], vec![Some(920.0)]);
        let batch = reader
            .load_batch(&["000001.SZ".to_string()], "qfq", "20240102", "20240103")
            .expect("load batch");
        assert_eq!(
            batch["000001.SZ"].cols["I300_MA5"],
            row_data.cols["I300_MA5"]
        );
        // Suspension gaps, short histories, missing stocks and index fields must match
        // the original per-stock tail query, rather than a shared calendar cutoff.
        let codes = [
            "000001.SZ".to_string(),
            "000002.SZ".to_string(),
            "missing".to_string(),
        ];
        for count in [1, 2, 9] {
            let tails = reader
                .load_batch_tail_rows(&codes, "qfq", "20240103", count)
                .unwrap();
            assert!(!tails.contains_key("missing"));
            for code in &codes[..2] {
                let expected = reader
                    .load_one_tail_rows(code, "qfq", "20240103", count)
                    .unwrap();
                if expected.trade_dates.is_empty() {
                    assert!(!tails.contains_key(code));
                } else {
                    assert_eq!(tails[code].trade_dates, expected.trade_dates);
                    assert_eq!(tails[code].cols, expected.cols);
                }
            }
        }
        assert!(
            reader
                .load_batch_tail_rows(&codes, "qfq", "20240103", 0)
                .is_err()
        );

        let mut streamed = None;
        reader
            .load_batch_streaming(
                &["000001.SZ".to_string()],
                "qfq",
                "20240102",
                "20240103",
                |ts_code, row| {
                    assert_eq!(ts_code, "000001.SZ");
                    streamed = Some(row?);
                    Ok(())
                },
            )
            .expect("stream batch");
        assert_eq!(
            streamed.expect("streamed row").cols["I300_MA5"],
            row_data.cols["I300_MA5"]
        );

        let mut callback_calls = 0;
        let error = reader
            .load_batch_streaming(
                &["000001.SZ".to_string()],
                "qfq",
                "20240102",
                "20240103",
                |_, _| {
                    callback_calls += 1;
                    Err("IO Error: downstream write failed".to_string())
                },
            )
            .unwrap_err();
        assert_eq!(callback_calls, 1);
        assert_eq!(error, "IO Error: downstream write failed");

        let _ = remove_dir_all(source_dir);
    }

    #[test]
    fn collect_assigned_names_deduplicates_and_sorts() {
        use crate::expr::parser::{Parser, lex_all};

        let tokens = lex_all("TMP := 1; C := REF(C, 1); TMP := 2; C > TMP");
        let mut parser = Parser::new(tokens);
        let program = parser.parse_main().expect("expression should parse");

        assert_eq!(
            collect_assigned_names_from_expr_program(&program),
            vec!["C".to_string(), "TMP".to_string()]
        );
    }

    #[test]
    fn strip_score_rule_non_calc_fields_ignores_disabled_rules() {
        let base = r#"
version = 3

[[rule]]
name = "启用策略"
when = "C > O"
[rule.fields]
progress = "50.0"
"#;
        let with_disabled_rule = r#"
version = 3

[[rule]]
name = "启用策略"
enabled = true
when = "C > O"
[rule.fields]
progress = "50.0"

[[rule]]
name = "停用策略"
enabled = false
when = "C < O"
[rule.fields]
progress = "10.0"
"#;
        let with_edited_disabled_rule = r#"
version = 3

[[rule]]
name = "停用策略改名"
enabled = false # 暂不启用
when = """
H >= HHV(H, 20)
"""
[rule.fields]
progress = "99.0"

[[rule]]
name = "启用策略"
when = "C > O"
[rule.fields]
progress = "50.0"
"#;
        let toggled_enabled = r#"
version = 3

[[rule]]
name = "启用策略"
enabled = false
when = "C > O"
[rule.fields]
progress = "50.0"
"#;

        assert_eq!(
            super::strip_score_rule_non_calc_fields(base),
            super::strip_score_rule_non_calc_fields(with_disabled_rule)
        );
        assert_eq!(
            super::strip_score_rule_non_calc_fields(base),
            super::strip_score_rule_non_calc_fields(with_edited_disabled_rule)
        );
        assert_ne!(
            super::strip_score_rule_non_calc_fields(base),
            super::strip_score_rule_non_calc_fields(toggled_enabled)
        );
    }
}

mod cyq_chen_temp;
