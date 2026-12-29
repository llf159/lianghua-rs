use super::cyq_chen::{CYQ_CHEN_AGE_SUMMARY_VERSION, CYQ_CHEN_FEATURE_VERSION};
use super::{RowData, cyq_chen_db_path, load_trade_date_list};
use crate::expr::parser::Stmts;
use duckdb::arrow::array::{Array, Float64Array, StringArray};
use duckdb::arrow::record_batch::RecordBatch;
use duckdb::{AccessMode, Config, Connection, params, params_from_iter};
use std::collections::{HashMap, HashSet};

pub const CYQ_CHEN_RUNTIME_FIELDS: [(&str, &str); 38] = [
    ("CYQ_MIN", "min_price"),
    ("CYQ_MAX", "max_price"),
    ("CYQ_MT", "main_total"),
    ("CYQ_RT", "retail_total"),
    ("CYQ_Q", "main_known_total"),
    ("CYQ_G", "main_cost_gap"),
    ("CYQ_U", "upper_cost_burden"),
    ("CYQ_UM", "upper_main_burden"),
    ("CYQ_UR", "upper_retail_burden"),
    ("CYQ_TPR", "total_profit_ratio"),
    ("CYQ_TTR", "total_trapped_ratio"),
    ("CYQ_TRAP_COEF", "trap_coef"),
    ("CYQ_REAL_LOSS20", "real_loss20"),
    ("CYQ_AGE_NEW5", "age_new5"),
    ("CYQ_AGE_KNOWN_GE20", "age_known_ge20"),
    ("CYQ_AGE_INITIAL", "age_initial"),
    ("CYQ_MAIN_AGE_NEW5", "main_age_new5"),
    ("CYQ_MAIN_AGE_KNOWN_GE20", "main_age_known_ge20"),
    ("CYQ_MAIN_AGE_INITIAL", "main_age_initial"),
    ("CYQ_RETAIL_AGE_NEW5", "retail_age_new5"),
    ("CYQ_RETAIL_AGE_KNOWN_GE20", "retail_age_known_ge20"),
    ("CYQ_RETAIL_AGE_INITIAL", "retail_age_initial"),
    ("CYQ_MAIN_BOUGHT", "main_bought"),
    ("CYQ_MAIN_SOLD", "main_sold"),
    ("CYQ_RETAIL_BOUGHT", "retail_bought"),
    ("CYQ_RETAIL_SOLD", "retail_sold"),
    ("CYQ_RULE_SOLD", "rule_sold"),
    ("CYQ_FALLBACK_SOLD", "fallback_sold"),
    ("CYQ_MPR", "main_profit_ratio"),
    ("CYQ_MTR", "main_trapped_ratio"),
    ("CYQ_MAC", "main_avg_cost"),
    ("CYQ_PEAK", "chip_peak_price"),
    ("CYQ_P70L", "percent_70_price_low"),
    ("CYQ_P70H", "percent_70_price_high"),
    ("CYQ_P70C", "percent_70_concentration"),
    ("CYQ_P90L", "percent_90_price_low"),
    ("CYQ_P90H", "percent_90_price_high"),
    ("CYQ_P90C", "percent_90_concentration"),
];

const CYQ_CHEN_SNAPSHOT_TABLE: &str = "cyq_chen_snapshot";
const DEFAULT_CYQ_CHEN_ADJ_TYPE: &str = "qfq";

pub fn cyq_chen_runtime_key_names() -> Vec<&'static str> {
    CYQ_CHEN_RUNTIME_FIELDS
        .iter()
        .map(|(runtime_key, _)| *runtime_key)
        .collect()
}

pub fn collect_used_cyq_chen_runtime_keys(programs: &[&Stmts]) -> HashSet<String> {
    let mut out = HashSet::new();
    for (runtime_key, _) in CYQ_CHEN_RUNTIME_FIELDS {
        if programs
            .iter()
            .any(|program| crate::data::expr_program_uses_runtime_key(program, runtime_key))
        {
            out.insert(runtime_key.to_string());
        }
    }
    out
}

fn used_cyq_chen_fields(used_keys: &HashSet<String>) -> Vec<(&'static str, &'static str)> {
    CYQ_CHEN_RUNTIME_FIELDS
        .iter()
        .copied()
        .filter(|(runtime_key, _)| used_keys.contains(*runtime_key))
        .collect()
}

fn cyq_chen_field_available(runtime_key: &str, db_col: &str, columns: &HashSet<String>) -> bool {
    if runtime_key.starts_with("CYQ_AGE_")
        || runtime_key.starts_with("CYQ_MAIN_AGE_")
        || runtime_key.starts_with("CYQ_RETAIL_AGE_")
    {
        columns.contains("age_summary")
    } else if runtime_key == "CYQ_RULE_SOLD" {
        ["main_sold", "retail_sold", "fallback_sold"]
            .iter()
            .all(|name| columns.contains(*name))
    } else {
        columns.contains(db_col)
    }
}

fn insert_empty_cyq_chen_fields(row_data: &mut RowData, fields: &[(&str, &str)]) {
    let len = row_data.trade_dates.len();
    for (runtime_key, _) in fields {
        row_data
            .cols
            .entry((*runtime_key).to_string())
            .or_insert_with(|| vec![None; len]);
    }
}

#[derive(serde::Deserialize)]
struct AgeSummaryExtract {
    version: Option<u32>,
    #[serde(rename = "new5Pct")]
    new5_pct: Option<f64>,
    #[serde(rename = "knownGe20Pct")]
    known_ge20_pct: Option<f64>,
    #[serde(rename = "initialPct")]
    initial_pct: Option<f64>,
    #[serde(rename = "holderAgePcts")]
    holder_age_pcts: Option<Vec<Vec<Option<f64>>>>,
}

fn is_cyq_age_runtime_key(runtime_key: &str) -> bool {
    matches!(
        runtime_key,
        "CYQ_AGE_NEW5"
            | "CYQ_AGE_KNOWN_GE20"
            | "CYQ_AGE_INITIAL"
            | "CYQ_MAIN_AGE_NEW5"
            | "CYQ_MAIN_AGE_KNOWN_GE20"
            | "CYQ_MAIN_AGE_INITIAL"
            | "CYQ_RETAIL_AGE_NEW5"
            | "CYQ_RETAIL_AGE_KNOWN_GE20"
            | "CYQ_RETAIL_AGE_INITIAL"
    )
}

fn apply_age_summary_fields(
    row_data: &mut RowData,
    row_index: usize,
    age_fields: &[&'static str],
    raw_json: Option<&str>,
) {
    let Some(raw) = raw_json else {
        return;
    };
    let Ok(summary) = serde_json::from_str::<AgeSummaryExtract>(raw) else {
        return;
    };
    if summary.version != Some(CYQ_CHEN_AGE_SUMMARY_VERSION) {
        return;
    }
    let holder_pct = |holder: usize, idx: usize| -> Option<f64> {
        summary
            .holder_age_pcts
            .as_ref()?
            .get(holder)?
            .get(idx)
            .copied()
            .flatten()
    };
    for &runtime_key in age_fields {
        let value = match runtime_key {
            "CYQ_AGE_NEW5" => summary.new5_pct,
            "CYQ_AGE_KNOWN_GE20" => summary.known_ge20_pct,
            "CYQ_AGE_INITIAL" => summary.initial_pct,
            "CYQ_MAIN_AGE_NEW5" => holder_pct(0, 0),
            "CYQ_MAIN_AGE_KNOWN_GE20" => holder_pct(0, 1),
            "CYQ_MAIN_AGE_INITIAL" => holder_pct(0, 2),
            "CYQ_RETAIL_AGE_NEW5" => holder_pct(1, 0),
            "CYQ_RETAIL_AGE_KNOWN_GE20" => holder_pct(1, 1),
            "CYQ_RETAIL_AGE_INITIAL" => holder_pct(1, 2),
            _ => None,
        };
        if let Some(series) = row_data.cols.get_mut(runtime_key) {
            if let Some(slot) = series.get_mut(row_index) {
                *slot = value;
            }
        }
    }
}

pub struct CyqChenFieldInjector {
    conn: Option<Connection>,
    fields: Vec<(&'static str, &'static str)>,
    numeric_fields: Vec<(&'static str, &'static str)>,
    age_fields: Vec<&'static str>,
    select_columns: Option<String>,
    unavailable_warning: Option<String>,
}

impl CyqChenFieldInjector {
    pub fn try_clone(&self) -> Result<Self, String> {
        Ok(Self {
            conn: self
                .conn
                .as_ref()
                .map(Connection::try_clone)
                .transpose()
                .map_err(|e| format!("克隆筹码读取连接失败:{e}"))?,
            fields: self.fields.clone(),
            numeric_fields: self.numeric_fields.clone(),
            age_fields: self.age_fields.clone(),
            select_columns: self.select_columns.clone(),
            unavailable_warning: self.unavailable_warning.clone(),
        })
    }

    pub fn new(source_dir: &str, used_keys: &HashSet<String>) -> Self {
        let fields = used_cyq_chen_fields(used_keys);
        if fields.is_empty() {
            return Self {
                conn: None,
                fields,
                numeric_fields: Vec::new(),
                age_fields: Vec::new(),
                select_columns: None,
                unavailable_warning: None,
            };
        }

        let cyq_db = cyq_chen_db_path(source_dir);
        if !cyq_db.exists() {
            return Self::unavailable(fields, "cyq_chen.db 不存在，新筹码字段已按空值注入。");
        }
        let conn = match Config::default()
            .access_mode(AccessMode::ReadOnly)
            .and_then(|config| Connection::open_with_flags(&cyq_db, config))
        {
            Ok(conn) => conn,
            Err(error) => {
                return Self::unavailable(
                    fields,
                    format!("打开 cyq_chen.db 失败: {error}；新筹码字段已按空值注入。"),
                );
            }
        };

        match cyq_chen_table_exists(&conn) {
            Ok(true) => {}
            Ok(false) => {
                return Self::unavailable(
                    fields,
                    "cyq_chen_snapshot 表不存在，新筹码字段已按空值注入。",
                );
            }
            Err(error) => {
                return Self::unavailable(fields, format!("{error}；新筹码字段已按空值注入。"));
            }
        }

        let existing_columns = match cyq_chen_existing_columns(&conn) {
            Ok(columns) => columns,
            Err(error) => {
                return Self::unavailable(fields, format!("{error}；新筹码字段已按空值注入。"));
            }
        };
        let feature_current = conn
            .query_row(
                "SELECT value FROM cyq_chen_meta WHERE key = 'feature_version'",
                [],
                |row| row.get::<_, String>(0),
            )
            .ok()
            .as_deref()
            == Some(CYQ_CHEN_FEATURE_VERSION.to_string().as_str());
        if !feature_current || !existing_columns.contains("feature_version") {
            return Self::unavailable(
                fields,
                "筹码历史不是当前V4结算结果，已按空值注入；请重建筹码历史。",
            );
        }
        let available_fields = fields
            .iter()
            .copied()
            .filter(|(runtime_key, db_col)| {
                cyq_chen_field_available(runtime_key, db_col, &existing_columns)
                    && (!matches!(*runtime_key, "CYQ_TRAP_COEF" | "CYQ_REAL_LOSS20")
                        || (feature_current && existing_columns.contains("feature_version")))
            })
            .collect::<Vec<_>>();
        if available_fields.is_empty() {
            return Self::unavailable(
                fields,
                "cyq_chen_snapshot 缺少请求字段或特征版本过期，已按空值注入；请运行新筹码计算。",
            );
        }

        let mut numeric_fields = Vec::new();
        let mut age_fields = Vec::new();
        for (runtime_key, db_col) in available_fields {
            if is_cyq_age_runtime_key(runtime_key) {
                age_fields.push(runtime_key);
            } else {
                numeric_fields.push((runtime_key, db_col));
            }
        }
        let select_columns = Some({
            let mut select_cols = vec!["snap.trade_date AS trade_date".to_string()];
            for &(runtime_key, db_col) in &numeric_fields {
                select_cols.push(match runtime_key {
                    "CYQ_TRAP_COEF" | "CYQ_REAL_LOSS20" => format!(
                        "CASE WHEN snap.feature_version = {CYQ_CHEN_FEATURE_VERSION} THEN TRY_CAST(snap.\"{db_col}\" AS DOUBLE) ELSE NULL END AS \"{db_col}\""
                    ),
                    "CYQ_RULE_SOLD" => format!(
                        "TRY_CAST(snap.main_sold + snap.retail_sold - snap.fallback_sold AS DOUBLE) AS \"{db_col}\""
                    ),
                    "CYQ_MPR" => format!(
                        "COALESCE(TRY_CAST(snap.\"{db_col}\" AS DOUBLE), {}) AS \"{db_col}\"",
                        cyq_chen_main_profit_ratio_expr()
                    ),
                    "CYQ_MTR" => format!(
                        "COALESCE(TRY_CAST(snap.\"{db_col}\" AS DOUBLE), CASE WHEN snap.main_total > 1e-10 THEN 1.0 - ({}) ELSE 0.0 END) AS \"{db_col}\"",
                        cyq_chen_main_profit_ratio_expr()
                    ),
                    _ => format!("TRY_CAST(snap.\"{db_col}\" AS DOUBLE) AS \"{db_col}\""),
                });
            }
            if !age_fields.is_empty() {
                select_cols.push("snap.age_summary AS age_summary".to_string());
            }
            select_cols.join(", ")
        });
        Self {
            conn: Some(conn),
            fields,
            numeric_fields,
            age_fields,
            select_columns,
            unavailable_warning: None,
        }
    }

    fn unavailable(fields: Vec<(&'static str, &'static str)>, warning: impl Into<String>) -> Self {
        Self {
            conn: None,
            fields,
            numeric_fields: Vec::new(),
            age_fields: Vec::new(),
            select_columns: None,
            unavailable_warning: Some(warning.into()),
        }
    }

    pub fn inject(&self, row_data: &mut RowData, ts_code: &str) -> Vec<String> {
        if self.fields.is_empty() {
            return Vec::new();
        }
        insert_empty_cyq_chen_fields(row_data, &self.fields);
        if row_data.trade_dates.is_empty() {
            return vec!["RowData 为空，新筹码字段已按空值注入。".to_string()];
        }
        if let Some(warning) = &self.unavailable_warning {
            return vec![warning.clone()];
        }

        let Some(conn) = &self.conn else {
            return vec!["新筹码字段不可用，已按空值注入。".to_string()];
        };
        let Some(select_columns) = &self.select_columns else {
            return vec!["新筹码字段查询不可用，已按空值注入。".to_string()];
        };
        let sql = format!(
            r#"
        SELECT {select_columns}
        FROM {CYQ_CHEN_SNAPSHOT_TABLE} AS snap
        WHERE snap.ts_code = ?
          AND snap.adj_type = ? AND snap.feature_version = {CYQ_CHEN_FEATURE_VERSION}
          AND snap.trade_date >= ?
          AND snap.trade_date <= ?
        "#
        );
        let first_date = row_data.trade_dates.first().cloned().unwrap_or_default();
        let last_date = row_data.trade_dates.last().cloned().unwrap_or_default();
        let date_index = row_data
            .trade_dates
            .iter()
            .enumerate()
            .map(|(index, trade_date)| (trade_date.clone(), index))
            .collect::<HashMap<_, _>>();

        let mut stmt = match conn.prepare_cached(&sql) {
            Ok(stmt) => stmt,
            Err(error) => {
                return vec![format!(
                    "预编译新筹码字段查询失败: {error}；新筹码字段已按空值注入。"
                )];
            }
        };
        if let Err(error) = stmt.execute(params![
            ts_code,
            DEFAULT_CYQ_CHEN_ADJ_TYPE,
            first_date.as_str(),
            last_date.as_str()
        ]) {
            return vec![format!(
                "查询新筹码字段失败: {error}；新筹码字段已按空值注入。"
            )];
        }

        let mut row_count = 0usize;
        while let Ok(Some(array)) = stmt.step() {
            let batch = RecordBatch::from(&array);
            let Some(dates) = batch.column(0).as_any().downcast_ref::<StringArray>() else {
                continue;
            };
            let numeric_cols = (0..self.numeric_fields.len())
                .map(|i| batch.column(i + 1).as_any().downcast_ref::<Float64Array>())
                .collect::<Vec<_>>();
            let age_col = if self.age_fields.is_empty() {
                None
            } else {
                batch
                    .column(self.numeric_fields.len() + 1)
                    .as_any()
                    .downcast_ref::<StringArray>()
            };
            for idx in 0..batch.num_rows() {
                if dates.is_null(idx) {
                    continue;
                }
                let Some(&row_index) = date_index.get(dates.value(idx)) else {
                    continue;
                };
                row_count += 1;
                for (field_index, &(runtime_key, _)) in self.numeric_fields.iter().enumerate() {
                    let value = numeric_cols[field_index]
                        .filter(|col| !col.is_null(idx))
                        .map(|col| col.value(idx));
                    if let Some(series) = row_data.cols.get_mut(runtime_key) {
                        if let Some(slot) = series.get_mut(row_index) {
                            *slot = value;
                        }
                    }
                }
                if !self.age_fields.is_empty() {
                    let raw = age_col
                        .filter(|col| !col.is_null(idx))
                        .map(|col| col.value(idx));
                    apply_age_summary_fields(row_data, row_index, &self.age_fields, raw);
                }
            }
        }

        if row_count == 0 {
            vec![format!(
                "{ts_code} 在新筹码库区间 {first_date} 至 {last_date} 没有匹配数据，新筹码字段已按空值注入。"
            )]
        } else {
            Vec::new()
        }
    }

    pub fn inject_batch(&self, stock_rows: &mut [(String, RowData)]) -> Vec<String> {
        if self.fields.is_empty() {
            return Vec::new();
        }
        for (_, row_data) in stock_rows.iter_mut() {
            insert_empty_cyq_chen_fields(row_data, &self.fields);
        }
        if let Some(warning) = &self.unavailable_warning {
            return vec![warning.clone()];
        }
        let (Some(conn), Some(select_columns)) = (&self.conn, &self.select_columns) else {
            return vec!["新筹码字段查询不可用，已按空值注入。".to_string()];
        };
        let Some(first_date) = stock_rows
            .iter()
            .filter_map(|(_, row)| row.trade_dates.first())
            .min()
            .cloned()
        else {
            return Vec::new();
        };
        let Some(last_date) = stock_rows
            .iter()
            .filter_map(|(_, row)| row.trade_dates.last())
            .max()
            .cloned()
        else {
            return Vec::new();
        };
        let use_code_filter = stock_rows.len() <= 512;
        let (sql, query_params) = if use_code_filter {
            let placeholders = std::iter::repeat_n("?", stock_rows.len())
                .collect::<Vec<_>>()
                .join(", ");
            let sql = format!(
                "SELECT snap.ts_code, {select_columns} FROM {CYQ_CHEN_SNAPSHOT_TABLE} AS snap \
                 WHERE snap.ts_code IN ({placeholders}) AND snap.adj_type = ? AND snap.feature_version = {CYQ_CHEN_FEATURE_VERSION} \
                   AND snap.trade_date >= ? AND snap.trade_date <= ?"
            );
            let mut params = stock_rows
                .iter()
                .map(|(ts_code, _)| ts_code.clone())
                .collect::<Vec<_>>();
            params.push(DEFAULT_CYQ_CHEN_ADJ_TYPE.to_string());
            params.push(first_date);
            params.push(last_date);
            (sql, params)
        } else {
            let sql = format!(
                "SELECT snap.ts_code, {select_columns} FROM {CYQ_CHEN_SNAPSHOT_TABLE} AS snap \
                 WHERE snap.adj_type = ? AND snap.feature_version = {CYQ_CHEN_FEATURE_VERSION} \
                   AND snap.trade_date >= ? AND snap.trade_date <= ?"
            );
            let params = vec![DEFAULT_CYQ_CHEN_ADJ_TYPE.to_string(), first_date, last_date];
            (sql, params)
        };
        let stock_index = stock_rows
            .iter()
            .enumerate()
            .map(|(index, (ts_code, _))| (ts_code.clone(), index))
            .collect::<HashMap<_, _>>();
        let mut stmt = match conn.prepare(&sql) {
            Ok(stmt) => stmt,
            Err(error) => {
                return vec![format!(
                    "预编译批量新筹码字段查询失败: {error}；新筹码字段已按空值注入。"
                )];
            }
        };
        if let Err(error) = stmt.execute(params_from_iter(query_params.iter())) {
            return vec![format!(
                "批量查询新筹码字段失败: {error}；新筹码字段已按空值注入。"
            )];
        }
        while let Ok(Some(array)) = stmt.step() {
            let batch = RecordBatch::from(&array);
            let (Some(codes), Some(dates)) = (
                batch.column(0).as_any().downcast_ref::<StringArray>(),
                batch.column(1).as_any().downcast_ref::<StringArray>(),
            ) else {
                continue;
            };
            let numeric_cols = (0..self.numeric_fields.len())
                .map(|i| batch.column(i + 2).as_any().downcast_ref::<Float64Array>())
                .collect::<Vec<_>>();
            let age_col = if self.age_fields.is_empty() {
                None
            } else {
                batch
                    .column(self.numeric_fields.len() + 2)
                    .as_any()
                    .downcast_ref::<StringArray>()
            };
            for idx in 0..batch.num_rows() {
                if codes.is_null(idx) || dates.is_null(idx) {
                    continue;
                }
                let Some((_, row_data)) = stock_index
                    .get(codes.value(idx))
                    .and_then(|index| stock_rows.get_mut(*index))
                else {
                    continue;
                };
                let trade_date = dates.value(idx);
                let Ok(row_index) = row_data
                    .trade_dates
                    .binary_search_by(|d| d.as_str().cmp(trade_date))
                else {
                    continue;
                };
                for (field_index, &(runtime_key, _)) in self.numeric_fields.iter().enumerate() {
                    let value = numeric_cols[field_index]
                        .filter(|col| !col.is_null(idx))
                        .map(|col| col.value(idx));
                    if let Some(series) = row_data.cols.get_mut(runtime_key) {
                        series[row_index] = value;
                    }
                }
                if !self.age_fields.is_empty() {
                    let raw = age_col
                        .filter(|col| !col.is_null(idx))
                        .map(|col| col.value(idx));
                    apply_age_summary_fields(row_data, row_index, &self.age_fields, raw);
                }
            }
        }
        Vec::new()
    }
}

fn cyq_chen_main_profit_ratio_expr() -> &'static str {
    r#"
    CASE
      WHEN snap.main_total > 1e-10 THEN
        COALESCE((
          SELECT SUM(bin.main_chip)
          FROM cyq_chen_bin AS bin
          WHERE bin.ts_code = snap.ts_code
            AND bin.trade_date = snap.trade_date
            AND bin.adj_type = snap.adj_type
            AND bin.price <= snap.close + 1e-10
        ), 0.0) / snap.main_total
      ELSE 0.0
    END
    "#
}

pub fn inject_empty_optional_cyq_chen_fields(
    row_data: &mut RowData,
    used_keys: &HashSet<String>,
) -> Result<(), String> {
    let fields = used_cyq_chen_fields(used_keys);
    insert_empty_cyq_chen_fields(row_data, &fields);
    row_data.validate()
}

fn cyq_chen_table_exists(conn: &Connection) -> Result<bool, String> {
    conn.query_row(
        "SELECT COUNT(*) FROM information_schema.tables WHERE table_name = ?",
        [CYQ_CHEN_SNAPSHOT_TABLE],
        |row| row.get::<_, i64>(0),
    )
    .map(|count| count > 0)
    .map_err(|e| format!("检查 cyq_chen_snapshot 表失败: {e}"))
}

fn cyq_chen_existing_columns(conn: &Connection) -> Result<HashSet<String>, String> {
    let mut stmt = conn
        .prepare("SELECT column_name FROM information_schema.columns WHERE table_name = ?")
        .map_err(|e| format!("预编译 cyq_chen_snapshot 字段查询失败: {e}"))?;
    let mut rows = stmt
        .query([CYQ_CHEN_SNAPSHOT_TABLE])
        .map_err(|e| format!("查询 cyq_chen_snapshot 字段失败: {e}"))?;
    let mut out = HashSet::new();
    while let Some(row) = rows
        .next()
        .map_err(|e| format!("读取 cyq_chen_snapshot 字段失败: {e}"))?
    {
        let name: String = row
            .get(0)
            .map_err(|e| format!("读取 cyq_chen_snapshot 字段名失败: {e}"))?;
        out.insert(name.to_ascii_lowercase());
    }
    Ok(out)
}

pub fn preview_optional_cyq_chen_injection_warnings(
    source_dir: &str,
    start_date: &str,
    end_date: &str,
    warmup_need: usize,
    used_keys: &HashSet<String>,
) -> Vec<String> {
    let fields = used_cyq_chen_fields(used_keys);
    if fields.is_empty() {
        return Vec::new();
    }

    let used_keys_text = (|used_keys: &HashSet<String>| -> String {
        let mut keys = used_keys.iter().cloned().collect::<Vec<_>>();
        keys.sort();
        keys.join(", ")
    })(used_keys);
    let cyq_db = cyq_chen_db_path(source_dir);
    if !cyq_db.exists() {
        return vec![format!(
            "策略使用新筹码字段 {used_keys_text}，但 cyq_chen.db 不存在；本次会按空值注入这些字段。"
        )];
    }

    let mut warnings = Vec::new();
    let conn = match Config::default()
        .access_mode(AccessMode::ReadOnly)
        .and_then(|config| Connection::open_with_flags(&cyq_db, config))
    {
        Ok(conn) => conn,
        Err(error) => {
            return vec![format!(
                "策略使用新筹码字段 {used_keys_text}，但打开 cyq_chen.db 失败: {error}；本次会按空值注入这些字段。"
            )];
        }
    };

    match cyq_chen_table_exists(&conn) {
        Ok(true) => {}
        Ok(false) => {
            return vec![format!(
                "策略使用新筹码字段 {used_keys_text}，但 cyq_chen_snapshot 表不存在；本次会按空值注入这些字段。"
            )];
        }
        Err(error) => {
            return vec![format!(
                "策略使用新筹码字段 {used_keys_text}，但检查 cyq_chen_snapshot 失败: {error}；本次会按空值注入这些字段。"
            )];
        }
    }

    match cyq_chen_existing_columns(&conn) {
        Ok(columns) => {
            let missing = fields
                .iter()
                .filter(|(runtime_key, db_col)| {
                    !matches!(*runtime_key, "CYQ_MPR" | "CYQ_MTR")
                        && !cyq_chen_field_available(runtime_key, db_col, &columns)
                })
                .map(|(runtime_key, _)| *runtime_key)
                .collect::<Vec<_>>();
            if !missing.is_empty() {
                warnings.push(format!(
                    "cyq_chen_snapshot 缺少字段 {}；对应运行时字段本次会按空值注入。",
                    missing.join(", ")
                ));
            }
        }
        Err(error) => warnings.push(format!(
            "检查 cyq_chen_snapshot 字段失败: {error}；新筹码运行时字段可能按空值注入。"
        )),
    }

    if fields
        .iter()
        .any(|(key, _)| matches!(*key, "CYQ_TRAP_COEF" | "CYQ_REAL_LOSS20"))
    {
        let version = conn
            .query_row(
                "SELECT value FROM cyq_chen_meta WHERE key = 'feature_version'",
                [],
                |row| row.get::<_, String>(0),
            )
            .ok();
        if version.as_deref()
            != Some(
                crate::data::cyq_chen::CYQ_CHEN_FEATURE_VERSION
                    .to_string()
                    .as_str(),
            )
        {
            warnings.push(
                "筹码时长特征尚未完成当前版本的历史重建，缺失或过期值保持为空；请运行新筹码计算。"
                    .to_string(),
            );
        }
    }

    let load_start_date = load_trade_date_list(source_dir)
        .ok()
        .and_then(|trade_dates| {
            let anchor = trade_dates
                .binary_search_by(|date| date.as_str().cmp(start_date))
                .unwrap_or_else(|index| index);
            if anchor >= trade_dates.len() {
                return None;
            }
            Some((
                trade_dates[anchor.saturating_sub(warmup_need)].clone(),
                trade_dates
                    .iter()
                    .filter(|date| {
                        let date = date.as_str();
                        date >= trade_dates[anchor.saturating_sub(warmup_need)].as_str()
                            && date <= end_date
                    })
                    .count(),
            ))
        });
    let (load_start_date, expected_trade_dates) =
        load_start_date.unwrap_or_else(|| (start_date.to_string(), 0));

    let range_info = conn.query_row(
        &format!(
            "SELECT MIN(trade_date), MAX(trade_date), COUNT(DISTINCT trade_date) FROM {CYQ_CHEN_SNAPSHOT_TABLE} WHERE adj_type = ? AND trade_date >= ? AND trade_date <= ?"
        ),
        params![DEFAULT_CYQ_CHEN_ADJ_TYPE, load_start_date.as_str(), end_date],
        |row| {
            Ok((
                row.get::<_, Option<String>>(0)?,
                row.get::<_, Option<String>>(1)?,
                row.get::<_, i64>(2)?,
            ))
        },
    );
    match range_info {
        Ok((Some(min_date), Some(max_date), actual_dates)) => {
            if min_date.as_str() > load_start_date.as_str() {
                warnings.push(format!(
                    "新筹码库最早可用日期为 {min_date}，晚于评分历史加载起点 {load_start_date}；更早预热段的新筹码字段会为空。"
                ));
            }
            if max_date.as_str() < end_date {
                warnings.push(format!(
                    "新筹码库最新可用日期为 {max_date}，早于本次结束日期 {end_date}；之后的新筹码字段会为空。"
                ));
            }
            if expected_trade_dates > 0 && (actual_dates.max(0) as usize) < expected_trade_dates {
                warnings.push(format!(
                    "新筹码库在预热/计算区间 {load_start_date} 至 {end_date} 只有 {} 个交易日，交易日历有 {expected_trade_dates} 个；缺口会按空值处理。",
                    actual_dates.max(0)
                ));
            }
        }
        Ok((_, _, _)) => warnings.push(format!(
            "新筹码库在预热/计算区间 {load_start_date} 至 {end_date} 没有数据；相关字段会按空值注入。"
        )),
        Err(error) => warnings.push(format!(
            "读取新筹码库日期范围失败: {error}；相关字段会尽量按空值注入。"
        )),
    }

    warnings
}

pub fn inject_optional_cyq_chen_fields(
    row_data: &mut RowData,
    source_dir: &str,
    ts_code: &str,
    used_keys: &HashSet<String>,
) -> Vec<String> {
    CyqChenFieldInjector::new(source_dir, used_keys).inject(row_data, ts_code)
}
