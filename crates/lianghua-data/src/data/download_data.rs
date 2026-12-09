use std::{collections::HashMap, fs::create_dir_all, path::Path, sync::Arc};

use duckdb::{
    Appender, Connection, ToSql,
    arrow::{
        array::{ArrayRef, Float64Array, StringArray},
        record_batch::RecordBatch,
    },
    params, params_from_iter,
};
use lianghua_model::{AdjType, ProBarRow, StockListRow, TradeCalRow};

use crate::{
    crawler::concept::ThsConceptRow,
    data::{
        STOCK_DATA_KEY_COLUMN_DEFS, STOCK_DATA_RUNTIME_FIELDS, source_db_path, stock_list_path,
        ths_concepts_path, trade_calendar_path,
    },
    utils::utils::round_f64_to_scale,
};

fn adj_type_name(adj_type: AdjType) -> &'static str {
    match adj_type {
        AdjType::Qfq => "qfq",
        AdjType::Hfq => "hfq",
        AdjType::Raw => "raw",
        AdjType::Ind => "ind",
    }
}

fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

const STOCK_DATA_TABLE: &str = "stock_data";
const STOCK_DATA_STAGE_TABLE: &str = "stock_data_stage";
const STOCK_DATA_REBUILD_TABLE: &str = "stock_data_rebuild_tmp";
const STOCK_DATA_INDICATOR_STAGE_TABLE: &str = "stock_data_indicator_stage";

fn stock_data_insert_columns() -> Vec<&'static str> {
    STOCK_DATA_KEY_COLUMN_DEFS
        .iter()
        .map(|(column, _)| *column)
        .chain(
            STOCK_DATA_RUNTIME_FIELDS
                .iter()
                .map(|field| field.db_column),
        )
        .collect()
}

fn is_stock_data_base_column(name: &str) -> bool {
    STOCK_DATA_KEY_COLUMN_DEFS
        .iter()
        .any(|(column, _)| name.eq_ignore_ascii_case(column))
        || STOCK_DATA_RUNTIME_FIELDS
            .iter()
            .any(|field| name.eq_ignore_ascii_case(field.db_column))
}

fn build_stock_data_create_sql(table_name: &str, indicator_columns: &[String]) -> String {
    let mut column_defs = STOCK_DATA_KEY_COLUMN_DEFS
        .iter()
        .map(|(name, ty)| format!("{} {}", quote_ident(name), ty))
        .collect::<Vec<_>>();
    column_defs.extend(
        STOCK_DATA_RUNTIME_FIELDS
            .iter()
            .map(|field| format!("{} {}", quote_ident(field.db_column), field.sql_type)),
    );

    for name in indicator_columns {
        column_defs.push(format!("{} DOUBLE", quote_ident(name)));
    }

    column_defs.push("PRIMARY KEY (ts_code, trade_date, adj_type)".to_string());

    format!(
        "CREATE TABLE IF NOT EXISTS {} ({})",
        quote_ident(table_name),
        column_defs.join(", ")
    )
}

fn load_table_columns(conn: &Connection, table_name: &str) -> Result<Vec<String>, String> {
    let mut stmt = conn
        .prepare(&format!("DESCRIBE {table_name}"))
        .map_err(|e| format!("读取{table_name}表结构失败:{e}"))?;
    let mut rows = stmt
        .query([])
        .map_err(|e| format!("查询{table_name}表结构失败:{e}"))?;
    let mut existing = Vec::with_capacity(64);

    while let Some(row) = rows
        .next()
        .map_err(|e| format!("读取{table_name}列失败:{e}"))?
    {
        let name: String = row.get(0).map_err(|e| format!("读取列名失败:{e}"))?;
        existing.push(name);
    }

    Ok(existing)
}

fn resolve_appender_columns(
    conn: &Connection,
    table_name: &str,
    requested_columns: &[&str],
) -> Result<Vec<String>, String> {
    let existing = load_table_columns(conn, table_name)?;
    let mut resolved = Vec::with_capacity(requested_columns.len());

    for requested in requested_columns {
        if let Some(actual) = existing
            .iter()
            .find(|name| name.eq_ignore_ascii_case(requested))
        {
            resolved.push(actual.clone());
        } else {
            resolved.push((*requested).to_string());
        }
    }

    Ok(resolved)
}

fn append_rows_to_table(
    conn: &Connection,
    table_name: &str,
    adj_type: AdjType,
    rows: &[ProBarRow],
    indicators: Option<&HashMap<String, Vec<Option<f64>>>>,
) -> Result<(), String> {
    if rows.is_empty() {
        return Ok(());
    }

    let indicator_names = match indicators {
        Some(indicators) if !indicators.is_empty() => {
            (|rows: &[ProBarRow],
              indicators: &HashMap<String, Vec<Option<f64>>>|
             -> Result<Vec<String>, String> {
                let mut indicator_names = indicators.keys().cloned().collect::<Vec<_>>();
                indicator_names.sort();

                for name in &indicator_names {
                    let Some(series) = indicators.get(name) else {
                        return Err(format!("缺少指标{name}的数据"));
                    };
                    if series.len() != rows.len() {
                        return Err(format!(
                            "指标{name}长度与行情行数不一致: {} != {}",
                            series.len(),
                            rows.len()
                        ));
                    }
                }

                Ok(indicator_names)
            })(rows, indicators)?
        }
        _ => Vec::new(),
    };
    let adj_type = adj_type_name(adj_type);
    let mut requested_columns = stock_data_insert_columns();
    requested_columns.extend(indicator_names.iter().map(String::as_str));
    let resolved_columns = resolve_appender_columns(conn, table_name, &requested_columns)?;
    let resolved_column_refs = resolved_columns
        .iter()
        .map(String::as_str)
        .collect::<Vec<_>>();

    let mut appender = conn
        .appender_with_columns(table_name, &resolved_column_refs)
        .map_err(|e| format!("创建 {table_name} Appender失败: {e}"))?;

    let indicator_slices = match indicators {
        Some(indicators) => indicator_names
            .iter()
            .map(|name| {
                indicators
                    .get(name)
                    .map(Vec::as_slice)
                    .ok_or_else(|| format!("缺少指标{name}的数据"))
            })
            .collect::<Result<Vec<_>, _>>()?,
        None => Vec::new(),
    };

    let param_capacity = STOCK_DATA_KEY_COLUMN_DEFS.len()
        + STOCK_DATA_RUNTIME_FIELDS.len()
        + indicator_slices.len();

    for (row_idx, row) in rows.iter().enumerate() {
        let runtime_values = STOCK_DATA_RUNTIME_FIELDS.map(|field| {
            let value = (field.value_from_row)(row);
            match field.persisted_scale {
                Some(scale) => value.map(|value| round_f64_to_scale(value, scale)),
                None => value,
            }
        });

        let mut params: Vec<&dyn ToSql> = Vec::with_capacity(param_capacity);
        params.push(&row.ts_code);
        params.push(&row.trade_date);
        params.push(&adj_type);
        for value in &runtime_values {
            params.push(value);
        }
        for series in &indicator_slices {
            params.push(&series[row_idx]);
        }

        appender.append_row(params.as_slice()).map_err(|e| {
            format!(
                "Appender写入 {table_name} 失败, ts_code={}, trade_date={}: {e}",
                row.ts_code, row.trade_date
            )
        })?;
    }

    appender
        .flush()
        .map_err(|e| format!("刷新 {table_name} Appender失败: {e}"))?;
    Ok(())
}

pub fn init_stock_data_db(db_path: &str) -> Result<(), String> {
    let source_path = Path::new(db_path);
    if let Some(source_parent) = source_path.parent() {
        if !source_parent.as_os_str().is_empty() {
            create_dir_all(source_parent).map_err(|e| format!("创建输出目录失败:{e}"))?;
        }
    }
    let conn = Connection::open(db_path).map_err(|e| format!("打开数据库失败:{e}"))?;

    conn.execute_batch(&build_stock_data_create_sql(STOCK_DATA_TABLE, &[]))
        .map_err(|e| format!("创建stock_data失败:{e}"))?;

    let existing = load_table_columns(&conn, STOCK_DATA_TABLE)?;
    for field in STOCK_DATA_RUNTIME_FIELDS
        .iter()
        .filter(|field| !field.required_in_database)
    {
        if !existing
            .iter()
            .any(|name| name.eq_ignore_ascii_case(field.db_column))
        {
            conn.execute_batch(&format!(
                "ALTER TABLE stock_data ADD COLUMN {} {}",
                quote_ident(field.db_column),
                field.sql_type,
            ))
            .map_err(|e| format!("新增行情基础列{}失败:{e}", field.db_column))?;
        }
    }

    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_stock_data_ts_adj_date ON stock_data(ts_code, adj_type, trade_date)",
        [],
    )
    .map_err(|e| format!("创建stock_data索引失败:{e}"))?;
    Ok(())
}

pub fn delete_one_stock_range(
    conn: &Connection,
    ts_code: &str,
    adj_type: AdjType,
    start_date: &str,
    end_date: &str,
) -> Result<(), String> {
    let adj_type = adj_type_name(adj_type);

    conn.execute(
        r#"
        DELETE FROM stock_data
        WHERE ts_code = ?
          AND adj_type = ?
          AND trade_date >= ?
          AND trade_date <= ?
        "#,
        params![ts_code, adj_type, start_date, end_date],
    )
    .map_err(|e| format!("删除旧行情失败: {e}"))?;

    if matches!(adj_type, "qfq" | "ind") {
        crate::data::panel::invalidate(conn, start_date)?;
    }
    Ok(())
}

pub fn insert_pro_bar_rows(
    conn: &Connection,
    adj_type: AdjType,
    rows: &[ProBarRow],
) -> Result<(), String> {
    append_rows_to_table(conn, STOCK_DATA_TABLE, adj_type, rows, None)?;
    if matches!(adj_type, AdjType::Qfq | AdjType::Ind) {
        if let Some(start) = rows.iter().map(|row| row.trade_date.as_str()).min() {
            crate::data::panel::invalidate_new_dates(conn, start)?;
        }
    }
    Ok(())
}

pub fn append_stage_pro_bar_rows(
    conn: &Connection,
    adj_type: AdjType,
    rows: &[ProBarRow],
    indicators: &HashMap<String, Vec<Option<f64>>>,
) -> Result<(), String> {
    append_rows_to_table(
        conn,
        STOCK_DATA_STAGE_TABLE,
        adj_type,
        rows,
        Some(indicators),
    )
}

pub fn reset_stock_data_stage_table(conn: &Connection) -> Result<(), String> {
    conn.execute_batch(&format!(
        "DROP TABLE IF EXISTS {STOCK_DATA_STAGE_TABLE};
         CREATE TEMP TABLE {STOCK_DATA_STAGE_TABLE} AS SELECT * FROM {STOCK_DATA_TABLE} LIMIT 0"
    ))
    .map_err(|e| format!("重建临时写库表失败: {e}"))
}

pub fn flush_stock_data_stage_table(conn: &Connection) -> Result<(), String> {
    let start: Option<String> = conn
        .query_row(
            &format!("SELECT min(trade_date) FROM {STOCK_DATA_STAGE_TABLE} WHERE adj_type IN ('qfq','ind')"),
            [],
            |row| row.get(0),
        )
        .map_err(|e| e.to_string())?;
    conn.execute_batch(&format!(
        "INSERT INTO {STOCK_DATA_TABLE} SELECT * FROM {STOCK_DATA_STAGE_TABLE};
         DROP TABLE IF EXISTS {STOCK_DATA_STAGE_TABLE}"
    ))
    .map_err(|e| format!("提交临时写库表失败: {e}"))?;
    if let Some(start) = start {
        crate::data::panel::invalidate_new_dates(conn, &start)?;
    }
    Ok(())
}

pub fn checkpoint_stock_data(conn: &Connection) -> Result<(), String> {
    conn.execute_batch("CHECKPOINT")
        .map_err(|e| format!("执行数据库CHECKPOINT失败: {e}"))
}

pub fn reset_stock_data_indicator_stage_table(
    conn: &Connection,
    indicator_names: &[String],
) -> Result<(), String> {
    let mut column_defs = vec![
        "ts_code VARCHAR".to_string(),
        "trade_date VARCHAR".to_string(),
        "adj_type VARCHAR".to_string(),
    ];
    for name in indicator_names {
        column_defs.push(format!("{} DOUBLE", quote_ident(name)));
    }

    conn.execute_batch(&format!(
        "DROP TABLE IF EXISTS {table};
         CREATE TEMP TABLE {table} ({columns})",
        table = STOCK_DATA_INDICATOR_STAGE_TABLE,
        columns = column_defs.join(", ")
    ))
    .map_err(|e| format!("重建指标临时表失败: {e}"))
}

pub fn append_stock_data_indicator_stage_rows(
    conn: &Connection,
    indicator_names: &[String],
    ts_code: &str,
    adj_type: AdjType,
    trade_dates: &[String],
    indicators: &HashMap<String, Vec<Option<f64>>>,
) -> Result<(), String> {
    let mut appender =
        create_stock_data_indicator_stage_appender_for_columns(conn, indicator_names)?;
    append_stock_data_indicator_stage_rows_with_appender(
        &mut appender,
        indicator_names,
        ts_code,
        adj_type,
        trade_dates,
        indicators,
    )?;
    appender
        .flush()
        .map_err(|e| format!("刷新指标临时表 Appender 失败: {e}"))?;
    Ok(())
}

pub fn create_stock_data_indicator_stage_appender<'a>(
    conn: &'a Connection,
    indicators: &HashMap<String, Vec<Option<f64>>>,
) -> Result<Appender<'a>, String> {
    let mut indicator_names = indicators.keys().cloned().collect::<Vec<_>>();
    indicator_names.sort();
    create_stock_data_indicator_stage_appender_for_columns(conn, &indicator_names)
}

pub fn create_stock_data_indicator_stage_appender_for_columns<'a>(
    conn: &'a Connection,
    indicator_names: &[String],
) -> Result<Appender<'a>, String> {
    let mut requested_columns = vec!["ts_code", "trade_date", "adj_type"];
    requested_columns.extend(indicator_names.iter().map(String::as_str));
    let resolved_columns =
        resolve_appender_columns(conn, STOCK_DATA_INDICATOR_STAGE_TABLE, &requested_columns)?;
    let resolved_column_refs = resolved_columns
        .iter()
        .map(String::as_str)
        .collect::<Vec<_>>();

    conn.appender_with_columns(STOCK_DATA_INDICATOR_STAGE_TABLE, &resolved_column_refs)
        .map_err(|e| format!("创建指标临时表 Appender 失败: {e}"))
}

pub fn append_stock_data_indicator_stage_rows_with_appender(
    appender: &mut Appender<'_>,
    indicator_names: &[String],
    ts_code: &str,
    adj_type: AdjType,
    trade_dates: &[String],
    indicators: &HashMap<String, Vec<Option<f64>>>,
) -> Result<(), String> {
    if indicators.is_empty() || trade_dates.is_empty() {
        return Ok(());
    }

    let adj_type = adj_type_name(adj_type);

    for name in indicator_names {
        let Some(series) = indicators.get(name) else {
            return Err(format!("缺少指标{name}的数据"));
        };
        if series.len() != trade_dates.len() {
            return Err(format!(
                "指标{name}长度与行情行数不一致: {} != {}",
                series.len(),
                trade_dates.len()
            ));
        }
    }

    // Bound the extra column buffers independently of the stock's history length.
    for (chunk_idx, dates) in trade_dates.chunks(8192).enumerate() {
        let start = chunk_idx * 8192;
        let mut columns = vec![
            (
                "ts_code",
                Arc::new(StringArray::from_iter_values(std::iter::repeat_n(
                    ts_code,
                    dates.len(),
                ))) as ArrayRef,
            ),
            (
                "trade_date",
                Arc::new(StringArray::from_iter_values(
                    dates.iter().map(String::as_str),
                )) as ArrayRef,
            ),
            (
                "adj_type",
                Arc::new(StringArray::from_iter_values(std::iter::repeat_n(
                    adj_type,
                    dates.len(),
                ))) as ArrayRef,
            ),
        ];
        for name in indicator_names {
            let series = &indicators[name];
            columns.push((
                name.as_str(),
                Arc::new(Float64Array::from_iter(
                    series[start..start + dates.len()].iter().copied(),
                )) as ArrayRef,
            ));
        }
        let batch = RecordBatch::try_from_iter(columns)
            .map_err(|e| format!("构造指标临时表 Arrow 批次失败: {e}"))?;
        appender.append_record_batch(batch).map_err(|e| {
            format!(
                "Arrow 写入指标临时表失败, ts_code={ts_code}, trade_date={}: {e}",
                dates[0]
            )
        })?;
    }
    Ok(())
}

pub fn flush_stock_data_indicator_stage_table(
    conn: &Connection,
    indicator_names: &[String],
) -> Result<(), String> {
    if indicator_names.is_empty() {
        conn.execute_batch(&format!(
            "DROP TABLE IF EXISTS {STOCK_DATA_INDICATOR_STAGE_TABLE}"
        ))
        .map_err(|e| format!("删除指标临时表失败: {e}"))?;
        return Ok(());
    }

    let set_clause = indicator_names
        .iter()
        .map(|name| format!("{0} = stage.{0}", quote_ident(name)))
        .collect::<Vec<_>>()
        .join(", ");

    conn.execute_batch(&format!(
        "UPDATE {table} AS data
         SET {set_clause}
         FROM {stage} AS stage
         WHERE data.ts_code = stage.ts_code
           AND data.trade_date = stage.trade_date
           AND data.adj_type = stage.adj_type;
         DROP TABLE IF EXISTS {stage}",
        table = STOCK_DATA_TABLE,
        stage = STOCK_DATA_INDICATOR_STAGE_TABLE,
        set_clause = set_clause
    ))
    .map_err(|e| format!("提交指标临时表失败: {e}"))
}

pub fn replace_one_stock_rows(
    conn: &Connection,
    ts_code: &str,
    adj_type: AdjType,
    start_date: &str,
    end_date: &str,
    rows: &[ProBarRow],
) -> Result<(), String> {
    delete_one_stock_range(conn, ts_code, adj_type, start_date, end_date)?;
    insert_pro_bar_rows(conn, adj_type, rows)?;
    Ok(())
}

pub fn delete_trade_date_rows(
    conn: &Connection,
    adj_type: AdjType,
    trade_date: &str,
) -> Result<(), String> {
    let adj_type_name = adj_type_name(adj_type);

    conn.execute(
        r#"
        DELETE FROM stock_data
        WHERE adj_type = ?
          AND trade_date = ?
        "#,
        params![adj_type_name, trade_date],
    )
    .map_err(|e| format!("删除交易日旧行情失败, trade_date={trade_date}: {e}"))?;
    if matches!(adj_type, AdjType::Qfq | AdjType::Ind) {
        crate::data::panel::invalidate(conn, trade_date)?;
    }

    Ok(())
}

pub fn ensure_indicator_columns(
    conn: &Connection,
    indicator_names: &[String],
) -> Result<(), String> {
    if indicator_names.is_empty() {
        return Ok(());
    }

    let mut stmt = conn
        .prepare("DESCRIBE stock_data")
        .map_err(|e| format!("读取stock_data表结构失败:{e}"))?;
    let mut rows = stmt
        .query([])
        .map_err(|e| format!("查询stock_data表结构失败:{e}"))?;
    let mut existing = Vec::with_capacity(64);
    while let Some(row) = rows
        .next()
        .map_err(|e| format!("读取stock_data列失败:{e}"))?
    {
        let name: String = row.get(0).map_err(|e| format!("读取列名失败:{e}"))?;
        existing.push(name);
    }

    for name in indicator_names {
        if existing.iter().any(|col| col.eq_ignore_ascii_case(name)) {
            continue;
        }

        let sql = format!(
            "ALTER TABLE stock_data ADD COLUMN {} DOUBLE",
            quote_ident(name)
        );
        conn.execute_batch(&sql)
            .map_err(|e| format!("新增指标列{name}失败:{e}"))?;
        existing.push(name.clone());
    }

    Ok(())
}

pub fn list_stock_data_indicator_columns(conn: &Connection) -> Result<Vec<String>, String> {
    let existing = load_table_columns(conn, STOCK_DATA_TABLE)?;
    let mut indicator_columns = Vec::new();

    for name in existing {
        if is_stock_data_base_column(&name) {
            continue;
        }
        indicator_columns.push(name);
    }

    Ok(indicator_columns)
}

pub fn drop_stock_data_columns(conn: &Connection, column_names: &[String]) -> Result<(), String> {
    if column_names.is_empty() {
        return Ok(());
    }

    let existing = load_table_columns(conn, STOCK_DATA_TABLE)?;
    let keep_columns = existing
        .iter()
        .filter(|name| {
            !column_names
                .iter()
                .any(|drop| drop.eq_ignore_ascii_case(name))
        })
        .cloned()
        .collect::<Vec<_>>();

    for base in stock_data_insert_columns() {
        if !keep_columns
            .iter()
            .any(|name| name.eq_ignore_ascii_case(base))
        {
            return Err(format!("不能删除基础行情列{base}"));
        }
    }

    let indicator_columns = keep_columns
        .iter()
        .filter(|name| !is_stock_data_base_column(name))
        .cloned()
        .collect::<Vec<_>>();

    let create_sql = build_stock_data_create_sql(STOCK_DATA_REBUILD_TABLE, &indicator_columns);
    conn.execute_batch(&format!(
        "DROP TABLE IF EXISTS {};
         {};
         INSERT INTO {} ({})
         SELECT {} FROM {};
         DROP TABLE {};
         ALTER TABLE {} RENAME TO {};
         CREATE INDEX IF NOT EXISTS idx_stock_data_ts_adj_date ON {}(ts_code, adj_type, trade_date)",
        quote_ident(STOCK_DATA_REBUILD_TABLE),
        create_sql,
        quote_ident(STOCK_DATA_REBUILD_TABLE),
        keep_columns
            .iter()
            .map(|name| quote_ident(name))
            .collect::<Vec<_>>()
            .join(", "),
        keep_columns
            .iter()
            .map(|name| quote_ident(name))
            .collect::<Vec<_>>()
            .join(", "),
        quote_ident(STOCK_DATA_TABLE),
        quote_ident(STOCK_DATA_TABLE),
        quote_ident(STOCK_DATA_REBUILD_TABLE),
        quote_ident(STOCK_DATA_TABLE),
        quote_ident(STOCK_DATA_TABLE),
    ))
    .map_err(|e| format!("删除指标列失败:{e}"))?;

    Ok(())
}

pub fn update_one_stock_indicator_rows(
    conn: &Connection,
    ts_code: &str,
    adj_type: AdjType,
    rows: &[ProBarRow],
    indicators: &HashMap<String, Vec<Option<f64>>>,
) -> Result<(), String> {
    if indicators.is_empty() || rows.is_empty() {
        return Ok(());
    }

    let adj_type = adj_type_name(adj_type);
    let mut indicator_names = indicators.keys().cloned().collect::<Vec<_>>();
    indicator_names.sort();

    for name in &indicator_names {
        let Some(series) = indicators.get(name) else {
            return Err(format!("缺少指标{name}的数据"));
        };
        if series.len() != rows.len() {
            return Err(format!(
                "指标{name}长度与行情行数不一致: {} != {}",
                series.len(),
                rows.len()
            ));
        }
    }

    let set_clause = indicator_names
        .iter()
        .map(|name| format!("{} = ?", quote_ident(name)))
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!(
        "UPDATE stock_data SET {set_clause} WHERE ts_code = ? AND trade_date = ? AND adj_type = ?"
    );
    let mut stmt = conn
        .prepare(&sql)
        .map_err(|e| format!("预编译批量指标更新SQL失败:{e}"))?;

    for (row_idx, row) in rows.iter().enumerate() {
        let mut values: Vec<&dyn ToSql> = Vec::with_capacity(indicator_names.len() + 3);
        for name in &indicator_names {
            let series = indicators
                .get(name)
                .ok_or_else(|| format!("缺少指标{name}的数据"))?;
            values.push(&series[row_idx]);
        }
        values.push(&ts_code);
        values.push(&row.trade_date);
        values.push(&adj_type);

        stmt.execute(params_from_iter(values)).map_err(|e| {
            format!(
                "批量更新指标失败, ts_code={}, trade_date={}: {e}",
                ts_code, row.trade_date
            )
        })?;
    }

    Ok(())
}

pub fn write_stock_list_csv(source_dir: &str, rows: &[StockListRow]) -> Result<(), String> {
    let path = stock_list_path(source_dir);
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            create_dir_all(parent).map_err(|e| format!("创建stock_list目录失败:{e}"))?;
        }
    }

    let mut writer = csv::Writer::from_path(&path)
        .map_err(|e| format!("创建stock_list.csv失败:路径:{:?},错误:{e}", path))?;

    writer
        .write_record([
            "ts_code",
            "symbol",
            "name",
            "area",
            "industry",
            "list_date",
            "trade_date",
            "total_share",
            "float_share",
            "total_mv",
            "circ_mv",
            "fullname",
            "enname",
            "cnspell",
            "market",
            "exchange",
            "curr_type",
            "list_status",
            "delist_date",
            "is_hs",
            "act_name",
            "act_ent_type",
        ])
        .map_err(|e| format!("写入stock_list.csv表头失败:{e}"))?;

    for row in rows {
        let total_share = row.total_share.map(|v| v.to_string()).unwrap_or_default();
        let float_share = row.float_share.map(|v| v.to_string()).unwrap_or_default();
        let total_mv = row.total_mv.map(|v| v.to_string()).unwrap_or_default();
        let circ_mv = row.circ_mv.map(|v| v.to_string()).unwrap_or_default();

        writer
            .write_record([
                row.ts_code.as_str(),
                row.symbol.as_str(),
                row.name.as_str(),
                row.area.as_str(),
                row.industry.as_str(),
                row.list_date.as_str(),
                row.trade_date.as_str(),
                total_share.as_str(),
                float_share.as_str(),
                total_mv.as_str(),
                circ_mv.as_str(),
                row.fullname.as_str(),
                row.enname.as_str(),
                row.cnspell.as_str(),
                row.market.as_str(),
                row.exchange.as_str(),
                row.curr_type.as_str(),
                row.list_status.as_str(),
                row.delist_date.as_str(),
                row.is_hs.as_str(),
                row.act_name.as_str(),
                row.act_ent_type.as_str(),
            ])
            .map_err(|e| format!("写入stock_list.csv失败, ts_code={}: {e}", row.ts_code))?;
    }

    writer
        .flush()
        .map_err(|e| format!("刷新stock_list.csv失败:{e}"))?;

    Ok(())
}

pub fn write_trade_calendar_csv(source_dir: &str, rows: &[TradeCalRow]) -> Result<(), String> {
    let path = trade_calendar_path(source_dir);
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            create_dir_all(parent).map_err(|e| format!("创建trade_calendar目录失败:{e}"))?;
        }
    }

    let mut writer = csv::Writer::from_path(&path)
        .map_err(|e| format!("创建trade_calendar.csv失败:路径:{:?},错误:{e}", path))?;

    writer
        .write_record(["cal_date"])
        .map_err(|e| format!("写入trade_calendar.csv表头失败:{e}"))?;

    for row in rows {
        writer
            .write_record([row.cal_date.as_str()])
            .map_err(|e| format!("写入trade_calendar.csv失败, cal_date={}: {e}", row.cal_date))?;
    }

    writer
        .flush()
        .map_err(|e| format!("刷新trade_calendar.csv失败:{e}"))?;

    Ok(())
}

pub fn write_ths_concepts_csv(source_dir: &str, rows: &[ThsConceptRow]) -> Result<(), String> {
    let path = ths_concepts_path(source_dir);
    (|path: &Path, rows: &[ThsConceptRow]| -> Result<(), String> {
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                create_dir_all(parent).map_err(|e| format!("创建概念目录失败:{e}"))?;
            }
        }

        let mut writer = csv::Writer::from_path(path)
            .map_err(|e| format!("创建概念CSV失败:路径:{:?},错误:{e}", path))?;

        writer
            .write_record(["ts_code", "name", "concept"])
            .map_err(|e| format!("写入概念CSV表头失败:{e}"))?;

        for row in rows {
            writer
                .write_record([
                    row.ts_code.as_str(),
                    row.name.as_str(),
                    row.concept.as_str(),
                ])
                .map_err(|e| format!("写入概念CSV失败, ts_code={}: {e}", row.ts_code))?;
        }

        writer.flush().map_err(|e| format!("刷新概念CSV失败:{e}"))?;

        Ok(())
    })(&path, rows)
}

pub struct LatestCloseRow {
    pub ts_code: String,
    pub trade_date: String,
    pub close: f64,
}

pub fn load_latest_close_map_before(
    source_dir: &str,
    adj_type: &str,
    trade_date: &str,
) -> Result<HashMap<String, LatestCloseRow>, String> {
    let db_path = source_db_path(source_dir);
    let db_path_str = db_path
        .to_str()
        .ok_or_else(|| "source_db路径不是有效UTF-8".to_string())?;
    let conn =
        crate::data::open_db_readonly(db_path_str).map_err(|e| format!("数据库连接错误:{e}"))?;

    let sql = r#"
        SELECT
            d.ts_code,
            d.trade_date,
            CAST(d.close AS DOUBLE)
        FROM stock_data AS d
        INNER JOIN (
            SELECT
                ts_code,
                MAX(trade_date) AS max_trade_date
            FROM stock_data
            WHERE adj_type = ?
              AND trade_date < ?
            GROUP BY ts_code
        ) AS latest
            ON d.ts_code = latest.ts_code
           AND d.trade_date = latest.max_trade_date
        WHERE d.adj_type = ?
    "#;

    let mut stmt = conn
        .prepare(sql)
        .map_err(|e| format!("sql预编译失败:{e}"))?;
    let mut rows = stmt
        .query(params![adj_type, trade_date, adj_type])
        .map_err(|e| format!("数据库查询失败:{e}"))?;

    let mut out = HashMap::new();

    while let Some(row) = rows.next().map_err(|e| format!("读取数据行失败:{e}"))? {
        let ts_code: String = row.get(0).map_err(|e| format!("读取ts_code失败:{e}"))?;
        let trade_date: String = row.get(1).map_err(|e| format!("读取trade_date失败:{e}"))?;
        let close: f64 = row.get(2).map_err(|e| format!("读取close失败:{e}"))?;

        if out.contains_key(&ts_code) {
            return Err(format!("latest close 结果出现重复 ts_code: {ts_code}"));
        }

        out.insert(
            ts_code.clone(),
            LatestCloseRow {
                ts_code,
                trade_date,
                close,
            },
        );
    }

    Ok(out)
}

pub fn load_latest_trade_date(
    source_dir: &str,
    adj_type: AdjType,
) -> Result<Option<String>, String> {
    let db_path = source_db_path(source_dir);
    let db_path_str = db_path
        .to_str()
        .ok_or_else(|| "source_db路径不是有效UTF-8".to_string())?;
    let conn =
        crate::data::open_db_readonly(db_path_str).map_err(|e| format!("数据库连接错误:{e}"))?;

    let table_exists = conn
        .query_row(
            "SELECT COUNT(*) FROM information_schema.tables WHERE table_name = 'stock_data'",
            [],
            |row| row.get::<_, i64>(0),
        )
        .map_err(|e| format!("检查stock_data表结构失败:{e}"))?;
    if table_exists <= 0 {
        return Ok(None);
    }

    let adj_type = adj_type_name(adj_type);

    let mut stmt = conn
        .prepare("SELECT MAX(trade_date) FROM stock_data WHERE adj_type = ?")
        .map_err(|e| format!("sql预编译失败:{e}"))?;
    let mut rows = stmt
        .query(params![adj_type])
        .map_err(|e| format!("数据库查询失败:{e}"))?;

    let Some(row) = rows.next().map_err(|e| format!("读取数据行失败:{e}"))? else {
        return Ok(None);
    };

    let latest_trade_date: Option<String> = row
        .get(0)
        .map_err(|e| format!("读取latest_trade_date失败:{e}"))?;
    Ok(latest_trade_date)
}

pub fn replace_trade_date_rows(
    conn: &Connection,
    adj_type: AdjType,
    trade_date: &str,
    rows: &[ProBarRow],
) -> Result<(), String> {
    delete_trade_date_rows(conn, adj_type, trade_date)?;
    insert_pro_bar_rows(conn, adj_type, rows)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        fs::{create_dir_all, remove_dir_all},
        path::PathBuf,
        time::{SystemTime, UNIX_EPOCH},
    };

    fn temp_dir_path(prefix: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system time")
            .as_nanos();
        std::env::temp_dir().join(format!("lianghua-rs-{prefix}-{nanos}"))
    }

    #[test]
    fn indicator_arrow_chunks_preserve_nulls_column_order_and_rollback() {
        let conn = Connection::open_in_memory().unwrap();
        // Deliberately use another physical order and mixed-case indicator names.
        conn.execute_batch("CREATE TEMP TABLE stock_data_indicator_stage(MA5 DOUBLE, adj_type VARCHAR, trade_date VARCHAR, ts_code VARCHAR, signal DOUBLE)").unwrap();
        let names = vec!["signal".to_string(), "ma5".to_string()];
        let dates = (0..8193).map(|i| format!("{i:08}")).collect::<Vec<_>>();
        let indicators = HashMap::from([
            (
                "signal".to_string(),
                (0..8193)
                    .map(|i| (i % 3 != 0).then_some(i as f64))
                    .collect(),
            ),
            ("ma5".to_string(), vec![Some(1.0000000000000002); 8193]),
        ]);
        conn.execute_batch("BEGIN").unwrap();
        {
            let mut app =
                create_stock_data_indicator_stage_appender_for_columns(&conn, &names).unwrap();
            append_stock_data_indicator_stage_rows_with_appender(
                &mut app,
                &names,
                "000001.SZ",
                AdjType::Qfq,
                &dates,
                &indicators,
            )
            .unwrap();
            app.flush().unwrap();
        }
        let counts: (i64, i64) = conn
            .query_row(
                "SELECT count(*), count(signal) FROM stock_data_indicator_stage",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(counts, (8193, 5462));
        let tail: (String, String, f64, f64) = conn.query_row(
            "SELECT ts_code, adj_type, MA5, signal FROM stock_data_indicator_stage WHERE trade_date='00008192'", [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        ).unwrap();
        assert_eq!(
            tail,
            ("000001.SZ".into(), "qfq".into(), 1.0000000000000002, 8192.0)
        );
        conn.execute_batch("ROLLBACK").unwrap();
        let count: i64 = conn
            .query_row(
                "SELECT count(*) FROM stock_data_indicator_stage",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(count, 0);
    }

    #[test]
    fn stock_data_init_adds_moneyflow_amounts_without_filling_old_rows() {
        let source_dir = temp_dir_path("stock-data-moneyflow-migration");
        create_dir_all(&source_dir).unwrap();
        let db_path = source_dir.join("stock_data.db");
        let conn = Connection::open(&db_path).unwrap();
        conn.execute_batch(
            "CREATE TABLE stock_data (
            ts_code VARCHAR, trade_date VARCHAR, adj_type VARCHAR,
            close DOUBLE, b_lg_v DOUBLE, CUSTOM_IND DOUBLE);
            INSERT INTO stock_data VALUES ('000001.SZ','20240102','qfq',10.2,9,123)",
        )
        .unwrap();
        drop(conn);

        init_stock_data_db(db_path.to_str().unwrap()).unwrap();
        init_stock_data_db(db_path.to_str().unwrap()).unwrap();
        let conn = Connection::open(&db_path).unwrap();
        let row: (f64, f64, f64, Option<f64>, Option<f64>) = conn
            .query_row(
                "SELECT close,b_lg_v,CUSTOM_IND,b_lg_a,net_mf_a FROM stock_data",
                [],
                |row| {
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                    ))
                },
            )
            .unwrap();
        assert_eq!(row, (10.2, 9.0, 123.0, None, None));
        assert!(
            !list_stock_data_indicator_columns(&conn)
                .unwrap()
                .contains(&"b_lg_a".into())
        );
        drop(conn);
        let _ = remove_dir_all(source_dir);
    }

    #[test]
    fn stock_data_rows_persist_attached_moneyflow_fields() {
        let source_dir = temp_dir_path("stock-data-moneyflow");
        create_dir_all(&source_dir).expect("create temp dir");
        let db_path = source_dir.join("stock_data.db");
        init_stock_data_db(db_path.to_str().expect("utf8 path")).expect("init stock_data");
        let conn = Connection::open(&db_path).expect("open db");

        insert_pro_bar_rows(
            &conn,
            AdjType::Qfq,
            &[ProBarRow {
                ts_code: "000001.SZ".to_string(),
                trade_date: "20240102".to_string(),
                open: 10.0,
                high: 10.5,
                low: 9.8,
                close: 10.2,
                pre_close: 10.0,
                change: 0.2,
                pct_chg: 2.0,
                vol: 1000.0,
                amount: 10000.0,
                turnover_rate: Some(1.2),
                volume_ratio: None,
                moneyflow: Some(lianghua_model::MoneyflowRow {
                    ts_code: "000001.SZ".to_string(),
                    trade_date: "20240102".to_string(),
                    b_sm_v: Some(1.0),
                    s_sm_v: Some(3.0),
                    b_md_v: Some(5.0),
                    s_md_v: Some(7.0),
                    b_lg_v: Some(9.0),
                    s_lg_v: Some(11.0),
                    b_elg_v: Some(13.0),
                    s_elg_v: Some(15.0),
                    net_mf_v: Some(17.0),
                    b_sm_a: Some(100.0),
                    s_sm_a: None,
                    b_md_a: Some(100.2),
                    s_md_a: Some(100.3),
                    b_lg_a: Some(100.4),
                    s_lg_a: Some(100.5),
                    b_elg_a: Some(100.6),
                    s_elg_a: Some(100.7),
                    net_mf_a: Some(100.8),
                }),
            }],
        )
        .expect("write stock row");

        let (b_sm_v, net_mf_v): (f64, f64) = conn
            .query_row(
                "SELECT b_sm_v, net_mf_v FROM stock_data WHERE ts_code = '000001.SZ'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .expect("read moneyflow fields");
        assert_eq!(b_sm_v, 1.0);
        assert_eq!(net_mf_v, 17.0);

        for (column, expected) in [
            ("b_sm_a", Some(100.0)),
            ("s_sm_a", None),
            ("b_md_a", Some(100.2)),
            ("s_md_a", Some(100.3)),
            ("b_lg_a", Some(100.4)),
            ("s_lg_a", Some(100.5)),
            ("b_elg_a", Some(100.6)),
            ("s_elg_a", Some(100.7)),
            ("net_mf_a", Some(100.8)),
        ] {
            let actual: Option<f64> = conn
                .query_row(&format!("SELECT {column} FROM stock_data"), [], |row| {
                    row.get(0)
                })
                .expect("read moneyflow amount");
            assert_eq!(actual, expected, "{column}");
        }

        drop(conn);
        let _ = remove_dir_all(source_dir);
    }

    #[test]
    fn drop_stock_data_columns_rebuilds_table_and_keeps_remaining_data() {
        let source_dir = temp_dir_path("drop-stock-data-columns");
        create_dir_all(&source_dir).expect("create temp dir");

        let db_path = source_dir.join("stock_data.db");
        init_stock_data_db(db_path.to_str().expect("utf8 path")).expect("init stock_data");

        let conn = Connection::open(&db_path).expect("open db");
        ensure_indicator_columns(&conn, &["MA5".to_string(), "MA10".to_string()])
            .expect("add indicator columns");
        conn.execute(
            r#"
            INSERT INTO stock_data (
                ts_code, trade_date, adj_type, open, high, low, close, pre_close,
                change, pct_chg, vol, amount, tor, MA5, MA10
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            "#,
            params![
                "000001.SZ",
                "20240102",
                "qfq",
                10.0_f64,
                11.0_f64,
                9.5_f64,
                10.5_f64,
                10.0_f64,
                0.5_f64,
                5.0_f64,
                1000.0_f64,
                10_000.0_f64,
                1.2_f64,
                10.2_f64,
                10.1_f64
            ],
        )
        .expect("insert stock_data row");

        drop_stock_data_columns(&conn, &["MA10".to_string()]).expect("drop indicator column");

        let columns = load_table_columns(&conn, STOCK_DATA_TABLE).expect("load columns");
        assert!(columns.iter().any(|name| name == "MA5"));
        assert!(!columns.iter().any(|name| name == "MA10"));

        let value: f64 = conn
            .query_row(
                "SELECT CAST(MA5 AS DOUBLE) FROM stock_data WHERE ts_code = ? AND trade_date = ? AND adj_type = ?",
                params!["000001.SZ", "20240102", "qfq"],
                |row| row.get(0),
            )
            .expect("query MA5");
        assert_eq!(value, 10.2_f64);

        let _ = remove_dir_all(source_dir);
    }
}
