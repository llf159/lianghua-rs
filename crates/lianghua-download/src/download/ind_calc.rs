use lianghua_model::resource::MemoryCache;
use std::{
    collections::{HashMap, HashSet},
    fs,
    path::Path,
    sync::{Arc, Mutex, OnceLock},
    time::SystemTime,
};

use duckdb::{
    arrow::{
        array::{Array, Float64Array, StringArray},
        record_batch::RecordBatch,
    },
    params, params_from_iter,
};

use crate::{
    data::{
        DataReader, IndicatorScope, IndsData, RowData, STOCK_DATA_RUNTIME_FIELDS, ind_toml_path,
        runtime::row_into_rt,
    },
    download::ProBarRow,
    expr::eval::{Runtime, Value},
    expr::{
        optimize::CompiledExpression,
        parser::{Expr, Stmt, Stmts},
        validation::{
            estimate_expression_warmup, expression_input_identifiers, parse_expression_program,
            validate_expression_functions,
        },
    },
};

#[derive(Clone)]
pub struct IndsCache {
    pub name: String,
    pub expr: Stmts,
    pub compiled_expr: CompiledExpression,
    pub perc: usize,
    pub input_identifiers: HashSet<String>,
    pub assigned_identifiers: HashSet<String>,
}

#[derive(Clone, PartialEq, Eq)]
struct IndicatorFileStamp {
    modified: Option<SystemTime>,
    len: u64,
}

#[derive(Clone)]
struct IndicatorCacheEntry {
    stamp: IndicatorFileStamp,
    caches: Vec<IndsCache>,
}

static INDICATOR_CACHE: OnceLock<Mutex<MemoryCache<String, IndicatorCacheEntry>>> = OnceLock::new();

fn round_series(mut series: Vec<Option<f64>>, scale: usize) -> Vec<Option<f64>> {
    let factor = 10_f64.powi(scale as i32);
    for value in &mut series {
        if let Some(number) = value {
            *number = (*number * factor).round() / factor;
        }
    }
    series
}

fn collect_calculated_indicators(
    indicators: HashMap<String, Arc<Vec<Option<f64>>>>,
) -> HashMap<String, Vec<Option<f64>>> {
    indicators
        .into_iter()
        .map(|(name, series)| {
            let series = Arc::try_unwrap(series).unwrap_or_else(|series| series.as_ref().clone());
            (name, series)
        })
        .collect()
}

fn compile_indicator_defs(inds: Vec<crate::data::IndData>) -> Result<Vec<IndsCache>, String> {
    crate::data::panel::validate_definitions(&inds)?;
    let mut out = Vec::with_capacity(128);
    for ind in inds
        .into_iter()
        .filter(|ind| ind.scope == IndicatorScope::Stock)
    {
        let stmt = parse_expression_program(&ind.expr)
            .map_err(|e| format!("表达式解析错误在{}:{}", e.idx, e.msg))?;
        validate_expression_functions(&stmt)?;
        let input_identifiers = expression_input_identifiers(&stmt);
        let assigned_identifiers = stmt
            .item
            .iter()
            .filter_map(|stmt| match stmt {
                Stmt::Assign { name, .. } => Some(name.clone()),
                Stmt::Expr(_) => None,
            })
            .collect();
        out.push(IndsCache {
            name: ind.name,
            compiled_expr: CompiledExpression::compile(&stmt, false, &HashSet::new()),
            expr: stmt,
            perc: ind.prec,
            input_identifiers,
            assigned_identifiers,
        });
    }
    Ok(out)
}

fn load_optional_inds(source_dir: &str) -> Result<Option<Vec<crate::data::IndData>>, String> {
    let ind_path = ind_toml_path(source_dir);
    if !ind_path.exists() {
        return Ok(None);
    }

    let raw = fs::read_to_string(&ind_path).map_err(|e| {
        format!(
            "指标文件不存在或不可读: path={}, err={e}",
            ind_path.display()
        )
    })?;
    if raw.trim().is_empty() {
        return Ok(None);
    }

    IndsData::load_inds(source_dir).map(Some)
}

pub fn cache_ind_build(source_dir: &str) -> Result<Vec<IndsCache>, String> {
    let path = ind_toml_path(source_dir);
    if !path.exists() {
        return Ok(Vec::new());
    }
    cache_ind_build_from_path(&path)
}

pub fn cache_ind_build_from_path(indicator_path: &Path) -> Result<Vec<IndsCache>, String> {
    let stamp = (|path: &Path| -> Result<IndicatorFileStamp, String> {
        let metadata = fs::metadata(path)
            .map_err(|e| format!("读取指标文件元数据失败: path={}, err={e}", path.display()))?;
        let modified = metadata.modified().ok();

        Ok(IndicatorFileStamp {
            modified,
            len: metadata.len(),
        })
    })(indicator_path)?;
    let cache_key = indicator_path.to_string_lossy().to_string();
    let cache_store = (|| -> &'static Mutex<MemoryCache<String, IndicatorCacheEntry>> {
        INDICATOR_CACHE.get_or_init(|| Mutex::new(MemoryCache::default()))
    })();

    {
        let mut cache_map = cache_store
            .lock()
            .map_err(|_| "指标缓存锁已中毒".to_string())?;
        if let Some(entry) = cache_map.get(&cache_key) {
            if entry.stamp == stamp {
                return Ok(entry.caches.clone());
            }
        }
    }

    let text = fs::read_to_string(indicator_path).map_err(|e| {
        format!(
            "读取指标文件失败: path={}, err={e}",
            indicator_path.display()
        )
    })?;
    if text.trim().is_empty() {
        return Ok(Vec::new());
    }

    let inds = IndsData::parse_from_text(&text)?;
    let caches = compile_indicator_defs(inds)?;

    let mut cache_map = cache_store
        .lock()
        .map_err(|_| "指标缓存锁已中毒".to_string())?;
    cache_map.insert(
        cache_key,
        IndicatorCacheEntry {
            stamp,
            caches: caches.clone(),
        },
        (text.len().saturating_mul(16)) as u64,
    );

    Ok(caches)
}

pub fn warmup_ind_estimate(source_dir: &str) -> Result<usize, String> {
    let Some(inds) = load_optional_inds(source_dir)? else {
        return Ok(0);
    };
    let mut all_ind_max_need = 0;

    for ind in inds {
        let stmts = parse_expression_program(&ind.expr)
            .map_err(|e| format!("表达式解析错误在{}:{}", e.idx, e.msg))?;
        validate_expression_functions(&stmts)?;
        all_ind_max_need = all_ind_max_need.max(estimate_expression_warmup(&stmts)?);
    }

    Ok(all_ind_max_need)
}

/// Stateful formulas must replay their original prefix to preserve initial values.
pub fn incremental_ind_history_need(inds_cache: &[IndsCache], warmup_need: usize) -> usize {
    let mut pending = inds_cache
        .iter()
        .flat_map(|ind| &ind.expr.item)
        .map(|stmt| match stmt {
            Stmt::Assign { value, .. } => value,
            Stmt::Expr(expr) => expr,
        })
        .collect::<Vec<_>>();
    while let Some(expr) = pending.pop() {
        match expr {
            Expr::Call { name, args } => {
                if matches!(
                    name.to_ascii_uppercase().as_str(),
                    "EMA" | "SMA" | "BARSLAST" | "LAST"
                ) {
                    // Both history readers use a SQL row limit; keep it within BIGINT.
                    return i64::MAX as usize;
                }
                pending.extend(args);
            }
            Expr::Unary { rhs, .. } => pending.push(rhs),
            Expr::Binary { lhs, rhs, .. } => {
                pending.push(lhs);
                pending.push(rhs);
            }
            Expr::Number(_) | Expr::Ident(_) => {}
        }
    }
    warmup_need
}

pub fn select_required_field_indices(inds_cache: &[IndsCache]) -> Vec<usize> {
    let mut required_keys = HashSet::<&str>::new();
    for ind in inds_cache {
        for ident in &ind.input_identifiers {
            required_keys.insert(ident.as_str());
        }
    }
    if required_keys.contains("TOR_R") {
        required_keys.insert("TOR");
    }
    STOCK_DATA_RUNTIME_FIELDS
        .iter()
        .enumerate()
        .filter_map(|(idx, field)| required_keys.contains(field.runtime_key).then_some(idx))
        .collect()
}

fn build_history_select_exprs(
    dr: &DataReader,
    field_indices: &[usize],
    table_prefix: &str,
) -> Vec<String> {
    let runtime_to_db = dr
        .cols_table
        .iter()
        .map(|(db_col, key)| (key.as_str(), db_col.as_str()))
        .collect::<HashMap<_, _>>();
    field_indices
        .iter()
        .map(|&idx| {
            let field = &STOCK_DATA_RUNTIME_FIELDS[idx];
            match runtime_to_db.get(field.runtime_key) {
                Some(db_col) => format!(
                    "TRY_CAST({table_prefix}\"{db_col}\" AS DOUBLE) AS \"{}\"",
                    field.runtime_key
                ),
                None => format!("CAST(NULL AS DOUBLE) AS \"{}\"", field.runtime_key),
            }
        })
        .collect()
}

fn stream_history_stmt<F>(
    stmt: &mut duckdb::Statement<'_>,
    field_indices: &[usize],
    end_dates: &HashMap<String, String>,
    warmup_need: usize,
    mut on_stock: F,
) -> Result<(), String>
where
    F: FnMut(String, RowData) -> Result<(), String>,
{
    let field_count = field_indices.len();
    let mut current_code = String::new();
    let mut current_end_date: Option<&str> = None;
    let mut current_dates: Vec<String> = Vec::new();
    let mut current_cols: Vec<Vec<Option<f64>>> = Vec::new();

    let flush_current = |code: &mut String,
                         end_date: &mut Option<&str>,
                         dates: &mut Vec<String>,
                         cols: &mut Vec<Vec<Option<f64>>>,
                         on_stock: &mut F|
     -> Result<(), String> {
        if end_date.is_none() || dates.is_empty() {
            code.clear();
            *end_date = None;
            dates.clear();
            cols.clear();
            return Ok(());
        }
        let moved_code = std::mem::take(code);
        *end_date = None;
        let mut moved_dates = std::mem::take(dates);
        let mut moved_cols = std::mem::take(cols);
        if warmup_need < i64::MAX as usize && moved_dates.len() > warmup_need {
            let drop_len = moved_dates.len() - warmup_need;
            moved_dates.drain(..drop_len);
            for col_vec in &mut moved_cols {
                col_vec.drain(..drop_len);
            }
        }
        let col_map = field_indices
            .iter()
            .zip(moved_cols)
            .map(|(&idx, values)| {
                (
                    STOCK_DATA_RUNTIME_FIELDS[idx].runtime_key.to_string(),
                    values,
                )
            })
            .collect::<HashMap<_, _>>();
        let row_data = RowData {
            trade_dates: moved_dates,
            cols: col_map,
        };
        row_data.validate()?;
        on_stock(moved_code, row_data)
    };

    while let Some(array) = stmt
        .step()
        .map_err(|e| format!("读取批量warmup历史数据块失败: {e}"))?
    {
        let batch = RecordBatch::from(&array);
        let codes = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or("批量warmup查询ts_code不是字符串")?;
        let dates = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or("批量warmup查询trade_date不是字符串")?;
        let numeric = (0..field_count)
            .map(|idx| {
                batch
                    .column(idx + 2)
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .ok_or("批量warmup查询数值列不是DOUBLE")
            })
            .collect::<Result<Vec<_>, _>>()?;

        for row_idx in 0..batch.num_rows() {
            if codes.is_null(row_idx) || dates.is_null(row_idx) {
                return Err("批量warmup查询的ts_code或trade_date为空".to_string());
            }
            let code = codes.value(row_idx);
            if code != current_code {
                flush_current(
                    &mut current_code,
                    &mut current_end_date,
                    &mut current_dates,
                    &mut current_cols,
                    &mut on_stock,
                )?;
                current_code.push_str(code);
                current_end_date = end_dates
                    .get(code)
                    .map(|d| d.trim())
                    .filter(|d| !d.is_empty());
                if current_end_date.is_some() {
                    current_cols = (0..field_count).map(|_| Vec::new()).collect();
                }
            }
            let Some(end_date) = current_end_date else {
                continue;
            };
            let date = dates.value(row_idx);
            if date > end_date {
                continue;
            }
            current_dates.push(date.to_string());
            for (col_vec, column) in current_cols.iter_mut().zip(&numeric) {
                col_vec.push((!column.is_null(row_idx)).then(|| column.value(row_idx)));
            }
        }
    }

    flush_current(
        &mut current_code,
        &mut current_end_date,
        &mut current_dates,
        &mut current_cols,
        &mut on_stock,
    )?;

    Ok(())
}

pub fn load_many_tail_rows_with_warmup_need(
    dr: &DataReader,
    adj_type: &str,
    end_dates: &HashMap<String, String>,
    warmup_need: usize,
    inds_cache: &[IndsCache],
) -> Result<HashMap<String, RowData>, String> {
    if warmup_need == 0 || end_dates.is_empty() || inds_cache.is_empty() {
        return Ok(HashMap::new());
    }

    let mut requests = end_dates
        .iter()
        .filter_map(|(ts_code, end_date)| {
            let end_date = end_date.trim();
            if end_date.is_empty() {
                None
            } else {
                Some((ts_code.clone(), end_date.to_string()))
            }
        })
        .collect::<Vec<_>>();
    requests.sort_by(|a, b| a.0.cmp(&b.0));
    if requests.is_empty() {
        return Ok(HashMap::new());
    }

    let field_indices = select_required_field_indices(inds_cache);
    let input_selects = build_history_select_exprs(dr, &field_indices, "stock_data.");
    let extra_select = if input_selects.is_empty() {
        String::new()
    } else {
        format!(
            ",\n                {}",
            input_selects.join(",\n                ")
        )
    };
    let values_sql = std::iter::repeat_n("(?, ?)", requests.len())
        .collect::<Vec<_>>()
        .join(", ");
    let qualify_sql = if warmup_need < i64::MAX as usize {
        format!(
            "QUALIFY ROW_NUMBER() OVER (PARTITION BY stock_data.ts_code ORDER BY stock_data.trade_date DESC) <= {warmup_need}"
        )
    } else {
        String::new()
    };
    let sql = format!(
        r#"
        WITH requested(ts_code, end_date) AS (
            VALUES {values_sql}
        )
        SELECT
            stock_data.ts_code,
            stock_data.trade_date{extra_select}
        FROM stock_data
        INNER JOIN requested
            ON requested.ts_code = stock_data.ts_code
        WHERE stock_data.adj_type = ?
          AND stock_data.trade_date <= requested.end_date
        {qualify_sql}
        ORDER BY stock_data.ts_code ASC, stock_data.trade_date ASC
        "#,
    );

    let mut params = Vec::with_capacity(requests.len() * 2 + 1);
    for (ts_code, end_date) in &requests {
        params.push(ts_code.clone());
        params.push(end_date.clone());
    }
    params.push(adj_type.to_string());

    let mut stmt = dr
        .conn
        .prepare(&sql)
        .map_err(|e| format!("预编译批量warmup历史查询失败: {e}"))?;
    stmt.execute(params_from_iter(params.iter()))
        .map_err(|e| format!("执行批量warmup历史查询失败: {e}"))?;

    let mut out = HashMap::with_capacity(requests.len());
    stream_history_stmt(
        &mut stmt,
        &field_indices,
        end_dates,
        warmup_need,
        |ts_code, row_data| {
            out.insert(ts_code, row_data);
            Ok(())
        },
    )?;

    Ok(out)
}

/// Stream full-market history in a single DuckDB scan ordered by (ts_code, trade_date),
/// invoking `on_stock` for each stock present in `end_dates`.
pub fn stream_tail_rows_with_warmup_need<F>(
    dr: &DataReader,
    adj_type: &str,
    end_dates: &HashMap<String, String>,
    warmup_need: usize,
    inds_cache: &[IndsCache],
    on_stock: F,
) -> Result<(), String>
where
    F: FnMut(String, RowData) -> Result<(), String>,
{
    if warmup_need == 0 || end_dates.is_empty() || inds_cache.is_empty() {
        return Ok(());
    }
    let Some(max_end_date) = end_dates
        .values()
        .map(|d| d.trim())
        .filter(|d| !d.is_empty())
        .max()
    else {
        return Ok(());
    };

    let field_indices = select_required_field_indices(inds_cache);
    let input_selects = build_history_select_exprs(dr, &field_indices, "");
    let extra_select = if input_selects.is_empty() {
        String::new()
    } else {
        format!(",\n            {}", input_selects.join(",\n            "))
    };
    let sql = format!(
        r#"
        SELECT
            ts_code,
            trade_date{extra_select}
        FROM stock_data
        WHERE adj_type = ?
          AND trade_date <= ?
        ORDER BY ts_code ASC, trade_date ASC
        "#,
    );

    let mut stmt = dr
        .conn
        .prepare(&sql)
        .map_err(|e| format!("预编译全市场warmup流式历史查询失败: {e}"))?;
    stmt.execute(params![adj_type, max_end_date])
        .map_err(|e| format!("执行全市场warmup流式历史查询失败: {e}"))?;

    stream_history_stmt(&mut stmt, &field_indices, end_dates, warmup_need, on_stock)
}

fn pro_bar_rows_to_row_data_for_fields(
    rows: &[ProBarRow],
    field_indices: &[usize],
) -> Result<RowData, String> {
    let mut trade_dates = Vec::with_capacity(rows.len());
    let mut col_vecs = (0..field_indices.len())
        .map(|_| Vec::with_capacity(rows.len()))
        .collect::<Vec<_>>();

    for row in rows {
        trade_dates.push(row.trade_date.clone());
        for (col_vec, &idx) in col_vecs.iter_mut().zip(field_indices) {
            col_vec.push((STOCK_DATA_RUNTIME_FIELDS[idx].value_from_row)(row));
        }
    }

    let cols = field_indices
        .iter()
        .zip(col_vecs)
        .map(|(&idx, values)| {
            (
                STOCK_DATA_RUNTIME_FIELDS[idx].runtime_key.to_string(),
                values,
            )
        })
        .collect::<HashMap<_, _>>();

    let row_data = RowData { trade_dates, cols };
    row_data.validate()?;
    Ok(row_data)
}

pub fn calc_increment_inds_from_history(
    dr: &DataReader,
    ts_code: &str,
    reports: &HashMap<String, Vec<(String, String, Option<f64>)>>,
    inds_cache: &[IndsCache],
    history: Option<RowData>,
    new_rows: &[ProBarRow],
) -> Result<HashMap<String, Vec<Option<f64>>>, String> {
    if new_rows.is_empty() {
        return Err("增量指标计算失败: new_rows为空".to_string());
    }
    if inds_cache.is_empty() {
        return Ok(HashMap::new());
    }

    let field_indices = select_required_field_indices(inds_cache);
    let mut combined =
        (|history: Option<RowData>, rows: &[ProBarRow]| -> Result<RowData, String> {
            let current = pro_bar_rows_to_row_data_for_fields(rows, &field_indices)?;

            let Some(mut history) = history else {
                return Ok(current);
            };

            let required_keys = field_indices
                .iter()
                .map(|&idx| STOCK_DATA_RUNTIME_FIELDS[idx].runtime_key)
                .collect::<HashSet<_>>();
            if history.cols.len() > required_keys.len() {
                history
                    .cols
                    .retain(|key, _| required_keys.contains(key.as_str()));
            }
            for &idx in &field_indices {
                let key = STOCK_DATA_RUNTIME_FIELDS[idx].runtime_key;
                let src = current
                    .cols
                    .get(key)
                    .ok_or_else(|| format!("缺少指标输入列:{key}"))?;
                let dst = history
                    .cols
                    .get_mut(key)
                    .ok_or_else(|| format!("历史数据缺少指标输入列:{key}"))?;
                dst.extend_from_slice(src);
            }
            history.trade_dates.extend(current.trade_dates);
            history.validate()?;
            Ok(history)
        })(history, new_rows)?;
    dr.apply_tor_r(&mut combined, reports.get(ts_code));
    let indicators = calc_inds_with_cache(inds_cache, combined)?;
    let keep_len = new_rows.len();
    let mut out = HashMap::with_capacity(indicators.len());

    for (name, series) in indicators {
        if series.len() < keep_len {
            return Err(format!(
                "指标{}长度不足以切出增量结果: {} < {}",
                name,
                series.len(),
                keep_len
            ));
        }
        out.insert(name, series[series.len() - keep_len..].to_vec());
    }

    Ok(out)
}

pub fn calc_inds_with_cache(
    inds_cache: &[IndsCache],
    row_data: RowData,
) -> Result<HashMap<String, Vec<Option<f64>>>, String> {
    let series_len = row_data.trade_dates.len();
    let mut rt = row_into_rt(row_data)?;
    let mut calculated = HashMap::with_capacity(inds_cache.len());

    for ind in inds_cache {
        let value = ind
            .compiled_expr
            .evaluate(&mut rt)
            .map_err(|e| format!("指标{}计算失败: {}", ind.name, e.msg))?;
        let series = value
            .into_num_series(series_len)
            .map_err(|e| format!("指标{}结果转序列失败: {}", ind.name, e.msg))?;
        let rounded_series = round_series(series, ind.perc);

        let rounded_series = Arc::new(rounded_series);
        rt.vars.insert(
            ind.name.clone(),
            Value::SharedNumSeries(Arc::clone(&rounded_series)),
        );
        calculated.insert(ind.name.clone(), rounded_series);
    }

    drop(rt);
    Ok(collect_calculated_indicators(calculated))
}

pub fn calc_inds_into_rt_lossy(inds_cache: &[IndsCache], rt: &mut Runtime, series_len: usize) {
    for ind in inds_cache {
        let Ok(value) = ind.compiled_expr.evaluate(rt) else {
            continue;
        };
        let Ok(series) = value.into_num_series(series_len) else {
            continue;
        };
        let rounded_series = round_series(series, ind.perc);
        rt.vars.insert(
            ind.name.clone(),
            Value::SharedNumSeries(Arc::new(rounded_series)),
        );
    }
}

pub fn calc_inds_with_cache_lossy(
    inds_cache: &[IndsCache],
    row_data: &RowData,
) -> HashMap<String, Vec<Option<f64>>> {
    let series_len = row_data.trade_dates.len();
    let mut rt = lianghua_data::data::runtime::row_to_shared_rt(row_data);
    let mut calculated = HashMap::with_capacity(inds_cache.len());

    for ind in inds_cache {
        let Ok(value) = ind.compiled_expr.evaluate(&mut rt) else {
            continue;
        };
        let Ok(series) = value.into_num_series(series_len) else {
            continue;
        };
        let rounded_series = round_series(series, ind.perc);

        let rounded_series = Arc::new(rounded_series);
        rt.vars.insert(
            ind.name.clone(),
            Value::SharedNumSeries(Arc::clone(&rounded_series)),
        );
        calculated.insert(ind.name.clone(), rounded_series);
    }

    drop(rt);
    collect_calculated_indicators(calculated)
}

pub fn calc_increment_one_stock_inds(
    dr: &DataReader,
    inds_cache: &[IndsCache],
    warmup_need: usize,
    ts_code: &str,
    adj_type: &str,
    history_end_date: Option<&str>,
    new_rows: &[ProBarRow],
) -> Result<HashMap<String, Vec<Option<f64>>>, String> {
    let warmup_need = incremental_ind_history_need(inds_cache, warmup_need);
    let history = match history_end_date {
        Some(end_date) => (|dr: &DataReader,
                            ts_code: &str,
                            adj_type: &str,
                            end_date: &str,
                            warmup_need: usize|
         -> Result<Option<RowData>, String> {
            if warmup_need == 0 {
                return Ok(None);
            }

            match dr.load_one_tail_rows(ts_code, adj_type, end_date, warmup_need) {
                Ok(row_data) => Ok(Some((|row_data: RowData| -> Result<RowData, String> {
                    let len = row_data.trade_dates.len();
                    let mut cols = HashMap::with_capacity(STOCK_DATA_RUNTIME_FIELDS.len());

                    for field in STOCK_DATA_RUNTIME_FIELDS {
                        let series = row_data
                            .cols
                            .get(field.runtime_key)
                            .cloned()
                            .unwrap_or_else(|| vec![None; len]);
                        cols.insert(field.runtime_key.to_string(), series);
                    }

                    let out = RowData {
                        trade_dates: row_data.trade_dates,
                        cols,
                    };
                    out.validate()?;
                    Ok(out)
                })(row_data)?)),
                Err(err) if err.contains("trade_dates为空") => Ok(None),
                Err(err) => Err(err),
            }
        })(dr, ts_code, adj_type, end_date, warmup_need)?,
        None => None,
    };
    let reports = dr.load_tor_r_reports(&[ts_code.to_string()]);
    calc_increment_inds_from_history(dr, ts_code, &reports, inds_cache, history, new_rows)
}

pub fn calc_inds_for_rows_with_cache(
    inds_cache: &[IndsCache],
    rows: &[ProBarRow],
) -> Result<HashMap<String, Vec<Option<f64>>>, String> {
    if rows.is_empty() {
        return Err("指标计算失败: rows为空".to_string());
    }
    if inds_cache.is_empty() {
        return Ok(HashMap::new());
    }

    let field_indices = select_required_field_indices(inds_cache);
    calc_inds_with_cache(
        inds_cache,
        pro_bar_rows_to_row_data_for_fields(rows, &field_indices)?,
    )
}

pub fn calc_one_stock_inds_with_cache(
    source_dir: &str,
    inds_cache: &[IndsCache],
    rows: &[ProBarRow],
) -> Result<HashMap<String, Vec<Option<f64>>>, String> {
    if rows.is_empty() {
        return Err("单股指标计算失败: rows为空".to_string());
    }
    if inds_cache.is_empty() {
        return Ok(HashMap::new());
    }
    let field_indices = select_required_field_indices(inds_cache);
    let mut data = pro_bar_rows_to_row_data_for_fields(rows, &field_indices)?;
    if inds_cache
        .iter()
        .any(|ind| ind.input_identifiers.contains("TOR_R"))
    {
        if let Ok(reader) = DataReader::new_with_optional_tor_r(source_dir, None, true) {
            reader.inject_tor_r(&rows[0].ts_code, &mut data);
        } else {
            data.cols.insert("TOR_R".into(), vec![None; rows.len()]);
        }
    }
    calc_inds_with_cache(inds_cache, data)
}

pub fn calc_one_stock_inds(
    source_dir: &str,
    rows: &[ProBarRow],
) -> Result<HashMap<String, Vec<Option<f64>>>, String> {
    if rows.is_empty() {
        return Err("单股指标计算失败: rows为空".to_string());
    }

    let inds_cache = cache_ind_build(source_dir)?;
    calc_one_stock_inds_with_cache(source_dir, &inds_cache, rows)
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::{calc_inds_for_rows_with_cache, calc_inds_with_cache, compile_indicator_defs};
    use crate::data::{IndsData, RowData};
    use crate::download::{MoneyflowRow, ProBarRow};

    #[test]
    fn incremental_history_preserves_stateful_formulas() {
        for expression in [
            "EMA(C, 520)",
            "F := EMA(C,240); S := EMA(C,520); F-S",
            "-SMA(C, 61, 1)",
            "IF(C>0, BARSLAST(C>20), 0)",
            "LAST(C, 20)",
            "MA(ema(C, 520), 5)",
        ] {
            let cache = compile_indicator_defs(vec![crate::data::IndData {
                name: "TEST".into(),
                expr: expression.into(),
                prec: 4,
                scope: crate::data::IndicatorScope::Stock,
            }])
            .unwrap();
            assert_eq!(
                super::incremental_ind_history_need(&cache, 169),
                i64::MAX as usize,
                "{expression}"
            );
        }
        let cache = compile_indicator_defs(vec![crate::data::IndData {
            name: "TEST".into(),
            expr: "MA(C, 20) + REF(C, 5)".into(),
            prec: 4,
            scope: crate::data::IndicatorScope::Stock,
        }])
        .unwrap();
        assert_eq!(super::incremental_ind_history_need(&cache, 19), 19);
        assert_eq!(super::incremental_ind_history_need(&[], 0), 0);
    }

    #[test]
    fn incremental_monthly_dif_matches_full_history_across_downloads() {
        let cache = compile_indicator_defs(
            IndsData::parse_from_text(
                r#"version = 1
                [[ind]]
                name = "DIF_M"
                expr = "F := EMA(C,240); S := EMA(C,520); F-S+2/13*(C-F)-2/27*(C-S)"
                prec = 4
                [[ind]]
                name = "DEA_M"
                expr = "F := EMA(C,240); S := EMA(C,520); X := F-S+2/13*(C-F)-2/27*(C-S); A := EMA(X,180); A+0.1*(X-A)"
                prec = 4
                [[ind]]
                name = "SMOOTH"
                expr = "SMA(C,61,1)"
                prec = 4
                "#,
            )
            .unwrap(),
        )
        .unwrap();
        let rows = (0..600)
            .map(|i| {
                let close = 10.0 + i as f64 * 0.01 + (i % 71) as f64 * 0.1;
                ProBarRow {
                    ts_code: "001216.SZ".into(),
                    trade_date: (chrono::NaiveDate::from_ymd_opt(2024, 1, 1).unwrap()
                        + chrono::Duration::days(i))
                    .format("%Y%m%d")
                    .to_string(),
                    open: close,
                    high: close,
                    low: close,
                    close,
                    pre_close: close,
                    change: 0.0,
                    pct_chg: 0.0,
                    vol: 1000.0,
                    amount: 10000.0,
                    turnover_rate: None,
                    volume_ratio: None,
                    moneyflow: None,
                }
            })
            .collect::<Vec<_>>();
        let expected = calc_inds_for_rows_with_cache(&cache, &rows).unwrap();
        let conn = duckdb::Connection::open_in_memory().unwrap();
        conn.execute_batch("CREATE TABLE stock_data (ts_code VARCHAR, trade_date VARCHAR, adj_type VARCHAR, open DOUBLE, high DOUBLE, low DOUBLE, close DOUBLE, pre_close DOUBLE, change DOUBLE, pct_chg DOUBLE, vol DOUBLE, amount DOUBLE, tor DOUBLE)").unwrap();
        let reader =
            crate::data::DataReader::new_with_optional_tor_r("", Some(conn), false).unwrap();
        for (i, row) in rows.iter().enumerate() {
            if i >= 597 {
                let end_dates =
                    HashMap::from([(row.ts_code.clone(), rows[i - 1].trade_date.clone())]);
                let mut history = super::load_many_tail_rows_with_warmup_need(
                    &reader,
                    "qfq",
                    &end_dates,
                    super::incremental_ind_history_need(&cache, 169),
                    &cache,
                )
                .unwrap();
                assert_eq!(history[&row.ts_code].trade_dates.len(), i);
                let batch = super::calc_increment_inds_from_history(
                    &reader,
                    &row.ts_code,
                    &HashMap::new(),
                    &cache,
                    history.remove(&row.ts_code),
                    std::slice::from_ref(row),
                )
                .unwrap();
                let single = super::calc_increment_one_stock_inds(
                    &reader,
                    &cache,
                    169,
                    &row.ts_code,
                    "qfq",
                    Some(&rows[i - 1].trade_date),
                    std::slice::from_ref(row),
                )
                .unwrap();
                for (name, series) in &expected {
                    assert_eq!(batch[name], vec![series[i]], "{name} at {i}");
                    assert_eq!(single[name], vec![series[i]], "{name} at {i}");
                }
            }
            reader.conn.execute(
                "INSERT INTO stock_data (ts_code, trade_date, adj_type, close) VALUES (?, ?, 'qfq', ?)",
                duckdb::params![row.ts_code, row.trade_date, row.close],
            ).unwrap();
        }
    }

    #[test]
    fn calculated_indicator_remains_available_to_later_indicators() {
        let definitions = IndsData::parse_from_text(
            r#"
            version = 1

            [[ind]]
            name = "A"
            expr = "C + 0.01"
            prec = 2

            [[ind]]
            name = "B"
            expr = "A * 2"
            prec = 2

            [[ind]]
            name = "D"
            expr = "A := 99; B"
            prec = 2
            "#,
        )
        .expect("parse indicators");
        let cache = compile_indicator_defs(definitions).expect("compile indicators");
        let row_data = RowData {
            trade_dates: vec!["20260101".to_string(), "20260102".to_string()],
            cols: HashMap::from([("C".to_string(), vec![Some(1.23), Some(2.34)])]),
        };

        let borrowed = super::calc_inds_with_cache_lossy(&cache, &row_data);
        let result = calc_inds_with_cache(&cache, row_data).expect("calculate indicators");
        assert_eq!(result, borrowed);

        assert_eq!(result.get("A"), Some(&vec![Some(1.24), Some(2.35)]));
        assert_eq!(result.get("B"), Some(&vec![Some(2.48), Some(4.7)]));
        assert_eq!(result.get("D"), Some(&vec![Some(2.48), Some(4.7)]));
    }

    #[test]
    fn downloaded_rows_expose_moneyflow_to_indicators() {
        let definitions = IndsData::parse_from_text(
            r#"
            version = 1

            [[ind]]
            name = "FLOW_SUM"
            expr = "B_SM_V + NET_MF_V + B_LG_A + NET_MF_A"
            prec = 2
            "#,
        )
        .expect("parse indicators");
        let cache = compile_indicator_defs(definitions).expect("compile indicators");
        let rows = vec![ProBarRow {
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
            moneyflow: Some(MoneyflowRow {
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
        }];

        let result = calc_inds_for_rows_with_cache(&cache, &rows).expect("calculate indicators");

        assert_eq!(result.get("FLOW_SUM"), Some(&vec![Some(219.2)]));
    }

    #[test]
    fn incremental_indicators_apply_tor_r_reports_and_default_to_none() {
        let rows = vec![ProBarRow {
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
            moneyflow: None,
        }];
        let conn = duckdb::Connection::open_in_memory().unwrap();
        conn.execute_batch("CREATE TABLE stock_data (ts_code VARCHAR, trade_date VARCHAR, adj_type VARCHAR, open DOUBLE, high DOUBLE, low DOUBLE, close DOUBLE, pre_close DOUBLE, change DOUBLE, pct_chg DOUBLE, vol DOUBLE, amount DOUBLE, tor DOUBLE)").unwrap();
        let reader =
            crate::data::DataReader::new_with_optional_tor_r("", Some(conn), true).unwrap();
        let reports = [(
            "000001.SZ".into(),
            vec![("20231231".into(), "20240101".into(), Some(40.0))],
        )]
        .into_iter()
        .collect();
        let defs = IndsData::parse_from_text(
            "version = 1\n[[ind]]\nname = \"ADJ\"\nexpr = \"TOR_R\"\nprec = 2",
        )
        .unwrap();
        let cache = compile_indicator_defs(defs).unwrap();
        let result = super::calc_increment_inds_from_history(
            &reader,
            "000001.SZ",
            &reports,
            &cache,
            None,
            &rows,
        )
        .unwrap();
        assert_eq!(result["ADJ"], vec![Some(2.0)]);
        let result = super::calc_increment_inds_from_history(
            &reader,
            "000001.SZ",
            &HashMap::new(),
            &cache,
            None,
            &rows,
        )
        .unwrap();
        assert_eq!(result["ADJ"], vec![None]);
    }

    #[test]
    fn calc_inds_with_cache_lossy_skips_failing_indicator_and_keeps_valid_ones() {
        let defs = IndsData::parse_from_text(
            r#"
            version = 1

            [[ind]]
            name = "BAD"
            expr = "H + 1"
            prec = 2

            [[ind]]
            name = "GOOD"
            expr = "C * 2"
            prec = 2
            "#,
        )
        .unwrap();
        let cache = compile_indicator_defs(defs).unwrap();
        let row_data = RowData {
            trade_dates: vec!["20260101".to_string(), "20260102".to_string()],
            cols: HashMap::from([("C".to_string(), vec![Some(1.5), Some(2.5)])]),
        };

        assert!(calc_inds_with_cache(&cache, row_data.clone()).is_err());
        let lossy = super::calc_inds_with_cache_lossy(&cache, &row_data);
        assert!(!lossy.contains_key("BAD"));
        assert_eq!(lossy.get("GOOD"), Some(&vec![Some(3.0), Some(5.0)]));
    }

    #[test]
    fn stream_tail_rows_matches_batch_loader_and_prunes_columns() {
        let defs = IndsData::parse_from_text(
            r#"
            version = 1
            [[ind]]
            name = "M2"
            expr = "MA(C, 2)"
            prec = 2
            "#,
        )
        .unwrap();
        let cache = compile_indicator_defs(defs).unwrap();
        let conn = duckdb::Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE TABLE stock_data (ts_code VARCHAR, trade_date VARCHAR, adj_type VARCHAR, open DOUBLE, high DOUBLE, low DOUBLE, close DOUBLE, pre_close DOUBLE, change DOUBLE, pct_chg DOUBLE, vol DOUBLE, amount DOUBLE)",
        )
        .unwrap();
        for (code, dates) in [
            (
                "000001.SZ",
                &["20260101", "20260102", "20260103", "20260104"][..],
            ),
            ("000002.SZ", &["20260101", "20260102", "20260103"][..]),
            ("000003.SZ", &["20260101", "20260102"][..]),
        ] {
            for (idx, date) in dates.iter().enumerate() {
                conn.execute(
                    "INSERT INTO stock_data (ts_code, trade_date, adj_type, open, close) VALUES (?, ?, 'qfq', ?, ?)",
                    duckdb::params![code, date, 10.0 + idx as f64, 20.0 + idx as f64],
                )
                .unwrap();
            }
        }
        let reader =
            crate::data::DataReader::new_with_optional_tor_r("", Some(conn), false).unwrap();
        let end_dates = HashMap::from([
            ("000001.SZ".to_string(), "20260103".to_string()),
            ("000002.SZ".to_string(), "20260102".to_string()),
        ]);

        for warmup in [2usize, i64::MAX as usize] {
            let expected = super::load_many_tail_rows_with_warmup_need(
                &reader, "qfq", &end_dates, warmup, &cache,
            )
            .unwrap();
            let mut streamed = HashMap::new();
            super::stream_tail_rows_with_warmup_need(
                &reader,
                "qfq",
                &end_dates,
                warmup,
                &cache,
                |code, row_data| {
                    streamed.insert(code, row_data);
                    Ok(())
                },
            )
            .unwrap();

            assert_eq!(streamed.len(), 2);
            assert!(!streamed.contains_key("000003.SZ"));
            for (code, exp) in &expected {
                let got = &streamed[code];
                assert_eq!(got.trade_dates, exp.trade_dates);
                assert_eq!(got.cols, exp.cols);
                assert_eq!(got.cols.len(), 1);
                assert!(got.cols.contains_key("C"));
            }
        }
    }
}
