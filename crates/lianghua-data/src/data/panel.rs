use super::{
    DataReader, IndData, IndicatorScope, IndsData, RowData, ind_toml_path, load_trade_date_list,
    stock_list_path,
};
use crate::expr::{
    eval::Value,
    panel::{PanelRuntime, PanelSource, PanelValue, StockMatrix, is_cross_section_function},
    parser::{Expr, Stmt, Stmts},
    validation::{
        estimate_expression_warmup, expression_input_identifiers, parse_expression_program,
        validate_expression_functions,
    },
};
use duckdb::{
    Connection, OptionalExt,
    arrow::{
        array::{Array, ArrayRef, Float64Array, StringArray, builder::StringBuilder},
        record_batch::RecordBatch,
    },
    params,
};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::Arc,
};

pub fn definitions(source: &str) -> Result<Vec<IndData>, String> {
    let path = ind_toml_path(source);
    let text = if path.exists() {
        std::fs::read_to_string(path).map_err(|e| e.to_string())?
    } else {
        String::new()
    };
    if text.trim().is_empty() {
        return Ok(Vec::new());
    }
    let defs = IndsData::parse_from_text(&text)?;
    validate_definitions(&defs)?;
    Ok(defs)
}

pub fn validate_definitions(defs: &[IndData]) -> Result<(), String> {
    validate_definitions_with_source(defs, None)
}

pub fn validate_definitions_with_source(
    defs: &[IndData],
    source_dir: Option<&str>,
) -> Result<(), String> {
    let names = defs
        .iter()
        .map(|d| (d.name.clone(), d.scope))
        .collect::<HashMap<_, _>>();
    let mut stock_validator = super::expr_validation::RegionValidationContext::new(
        super::expr_validation::ExpressionRegion::IndicatorStock,
        None,
        None,
    );
    let mut market_validator = super::expr_validation::RegionValidationContext::new(
        super::expr_validation::ExpressionRegion::IndicatorMarket,
        source_dir,
        None,
    );
    let mut cross_section_validator = super::expr_validation::RegionValidationContext::new(
        super::expr_validation::ExpressionRegion::IndicatorCrossSection,
        source_dir,
        None,
    );
    let mut five_day_validator = super::expr_validation::RegionValidationContext::new(
        super::expr_validation::ExpressionRegion::IndicatorFiveDay,
        source_dir,
        None,
    );
    let mut available = HashSet::new();
    let mut scales = HashMap::new();
    for def in defs {
        let program = parse_expression_program(&def.expr)
            .map_err(|e| format!("指标{}解析失败:{}", def.name, e.msg))?;
        validate_expression_functions(&program)?;
        if expression_input_identifiers(&program)
            .iter()
            .any(|key| key.starts_with("__CS_INTERNAL_"))
            || program.item.iter().any(
                |stmt| matches!(stmt,Stmt::Assign{name,..} if name.starts_with("__CS_INTERNAL_")),
            )
        {
            return Err("表达式不能使用内部前缀__CS_INTERNAL_".into());
        }
        if matches!(
            def.scope,
            IndicatorScope::Market | IndicatorScope::CrossSection | IndicatorScope::FiveDay
        ) && program.item.iter().any(|stmt| match stmt {
            Stmt::Expr(e) | Stmt::Assign { value: e, .. } => contains_last(e),
        }) {
            return Err(format!(
                "指标{}不能使用LAST：它将区间末日广播到历史，请使用REF",
                def.name
            ));
        }
        if matches!(def.scope, IndicatorScope::Stock | IndicatorScope::FiveDay)
            && expression_input_identifiers(&program)
                .iter()
                .any(|key| matches!(key.as_str(), "INDUSTRY_ID" | "CONCEPT_ID"))
        {
            return Err(format!(
                "指标{}使用分类分组输入，请选择市场或横截面范围",
                def.name
            ));
        }
        if matches!(def.scope, IndicatorScope::Stock | IndicatorScope::FiveDay)
            && program.item.iter().any(|s| match s {
                Stmt::Expr(e) | Stmt::Assign { value: e, .. } => uses_context(e, false),
            })
        {
            return Err(format!(
                "指标{}使用CS_*函数，请选择市场或横截面范围",
                def.name
            ));
        }
        for key in expression_input_identifiers(&program) {
            if let Some(scope) = names.get(&key) {
                if !available.contains(&key) {
                    return Err(format!(
                        "指标{}引用尚未定义的{key}，请调整配置顺序",
                        def.name
                    ));
                }
                if def.scope == IndicatorScope::Stock
                    && matches!(
                        *scope,
                        IndicatorScope::Market | IndicatorScope::CrossSection
                    )
                {
                    return Err(format!(
                        "指标{}依赖跨股票指标{key}，请将范围改为横截面",
                        def.name
                    ));
                }
                if def.scope == IndicatorScope::FiveDay && *scope != IndicatorScope::FiveDay {
                    return Err(format!(
                        "五日分时指标{}不能引用日线/截面指标{key}，仅可引用分钟序列及前序五日分时指标",
                        def.name
                    ));
                }
            }
        }
        let validator = match def.scope {
            IndicatorScope::Stock => &stock_validator,
            IndicatorScope::Market => &market_validator,
            IndicatorScope::CrossSection => &cross_section_validator,
            IndicatorScope::FiveDay => &five_day_validator,
        };
        validator
            .validate_program(&program)
            .map_err(|error| format!("指标{}：{error}", def.name))?;
        if matches!(
            def.scope,
            IndicatorScope::Market | IndicatorScope::CrossSection
        ) {
            let scale = super::panel_scale::program_scale(&program, &scales);
            if scale != Some([0.; 8]) {
                return Err(format!(
                    "市场/横截面指标{}未消除或无法确认价格尺度；请在截面聚合前使用C/O、(C-O)/O等相对表达式",
                    def.name
                ));
            }
            scales.insert(def.name.clone(), scale);
        } else if def.scope == IndicatorScope::Stock {
            let scale = super::panel_scale::program_scale(&program, &scales);
            scales.insert(def.name.clone(), scale);
        }
        available.insert(def.name.clone());
        match def.scope {
            IndicatorScope::Stock => {
                stock_validator.add_allowed_field(def.name.clone());
                market_validator.add_allowed_field(def.name.clone());
                cross_section_validator.add_allowed_field(def.name.clone());
            }
            IndicatorScope::Market | IndicatorScope::CrossSection => {
                market_validator.add_allowed_field(def.name.clone());
                cross_section_validator.add_allowed_field(def.name.clone());
            }
            IndicatorScope::FiveDay => {
                five_day_validator.add_allowed_field(def.name.clone());
            }
        }
    }
    Ok(())
}

fn contains_last(expr: &Expr) -> bool {
    match expr {
        Expr::Call { name, args } => {
            name.eq_ignore_ascii_case("LAST") || args.iter().any(contains_last)
        }
        Expr::Unary { rhs, .. } => contains_last(rhs),
        Expr::Binary { lhs, rhs, .. } => contains_last(lhs) || contains_last(rhs),
        _ => false,
    }
}

// Stateful temporal functions require the original prefix, not a guessed warmup.
fn uses_context(expr: &Expr, recursive: bool) -> bool {
    match expr {
        Expr::Call { name, args } => {
            (if recursive {
                matches!(
                    name.to_ascii_uppercase().as_str(),
                    "EMA" | "SMA" | "BARSLAST" | "LAST"
                )
            } else {
                is_cross_section_function(name)
            }) || args.iter().any(|e| uses_context(e, recursive))
        }
        Expr::Unary { rhs, .. } => uses_context(rhs, recursive),
        Expr::Binary { lhs, rhs, .. } => {
            uses_context(lhs, recursive) || uses_context(rhs, recursive)
        }
        _ => false,
    }
}

fn load_group_labels(
    source: &str,
    definitions: &[IndData],
) -> Result<BTreeMap<String, BTreeMap<String, String>>, String> {
    let mut inputs = HashSet::new();
    for def in definitions.iter().filter(|def| {
        matches!(
            def.scope,
            IndicatorScope::Market | IndicatorScope::CrossSection
        )
    }) {
        inputs.extend(expression_input_identifiers(
            &parse_expression_program(&def.expr).map_err(|e| e.msg)?,
        ));
    }
    let mut groups = BTreeMap::new();
    if inputs.contains("INDUSTRY_ID") {
        let path = stock_list_path(source);
        let labels = groups
            .entry("INDUSTRY_ID".to_string())
            .or_insert_with(BTreeMap::new);
        if let Some(file) = match std::fs::File::open(&path) {
            Ok(file) => Some(file),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
            Err(error) => return Err(format!("读取分组资料{}失败:{error}", path.display())),
        } {
            let mut reader = csv::Reader::from_reader(file);
            let headers = reader.headers().map_err(|e| e.to_string())?.clone();
            if let (Some(code), Some(value)) = (
                headers.iter().position(|name| name.trim() == "ts_code"),
                headers.iter().position(|name| name.trim() == "industry"),
            ) {
                for row in reader.records() {
                    let row = row.map_err(|e| format!("解析分组资料{}失败:{e}", path.display()))?;
                    let code = row.get(code).unwrap_or_default().trim();
                    let label = row.get(value).unwrap_or_default().trim();
                    if !code.is_empty() && !label.is_empty() {
                        labels.insert(code.to_string(), label.to_string());
                    }
                }
            }
        }
    }
    if inputs.contains("CONCEPT_ID") {
        let labels = groups
            .entry("CONCEPT_ID".to_string())
            .or_insert_with(BTreeMap::new);
        let active_source = super::sector_fields::load_active_concept_source(source);
        let (_, core_map) = super::sector_fields::load_multi_concept_maps(source, &active_source);
        for (code, items) in core_map {
            if let Some(first) = items.into_iter().next() {
                let first = first.trim().to_string();
                if !code.is_empty() && !first.is_empty() {
                    labels.insert(code, first);
                }
            }
        }
    }
    Ok(groups)
}

fn panel_signature_definitions(definitions: &[IndData]) -> Vec<&IndData> {
    definitions
        .iter()
        .filter(|d| d.scope != IndicatorScope::FiveDay)
        .collect()
}

pub fn config_signature(_source: &str, definitions: &[IndData]) -> Result<String, String> {
    // Signature covers stock/market/cross-section indicator definitions and calculation version only;
    // scope = "five_day" indicators live in minute_intraday.db and do not affect panel values.
    serde_json::to_string(&("panel-v2", panel_signature_definitions(definitions)))
        .map_err(|e| e.to_string())
}

pub fn parse_signature_definitions(saved: &str) -> Option<Vec<IndData>> {
    if let Ok((tag, defs)) = serde_json::from_str::<(String, Vec<IndData>)>(saved)
        && tag == "panel-v2"
    {
        return Some(defs);
    }
    if let Ok((tag, old_defs, _groups)) = serde_json::from_str::<(
        String,
        Vec<IndData>,
        BTreeMap<String, BTreeMap<String, String>>,
    )>(saved)
        && tag == "panel-v2-groups-v1"
    {
        return Some(old_defs);
    }
    None
}

pub fn signature_matches(saved: &str, expected: &str) -> bool {
    if saved == expected {
        return true;
    }
    if let Some(old_defs) = parse_signature_definitions(saved)
        && let Ok(unpacked) =
            serde_json::to_string(&("panel-v2", panel_signature_definitions(&old_defs)))
    {
        return unpacked == expected;
    }
    false
}

pub fn configured_fields(source: &str) -> Result<Vec<(String, IndicatorScope)>, String> {
    let mut fields = definitions(source)?
        .into_iter()
        .filter(|d| {
            matches!(
                d.scope,
                IndicatorScope::Market | IndicatorScope::CrossSection
            )
        })
        .map(|d| (d.name, d.scope))
        .collect::<Vec<_>>();
    // Chip responses use the same market session; PREV aliases retain explicit lag semantics.
    for key in [
        "CYQ_MKT_IS5_PREV",
        "CYQ_MKT_F5_PREV",
        "CYQ_MKT_D10_PREV",
        "CYQ_MKT_CF20_PREV",
        "CYQ_MKT_IS5_TODAY",
        "CYQ_MKT_F5_TODAY",
        "CYQ_MKT_D10_TODAY",
        "CYQ_MKT_CF20_TODAY",
    ] {
        if fields.iter().any(|(name, _)| name == key) {
            return Err(format!("{key} 是筹码市场输入的保留名称"));
        }
        fields.push((key.into(), IndicatorScope::Market));
    }
    Ok(fields)
}

pub fn has_values(conn: &Connection) -> Result<bool, String> {
    super::read_with_retry("读取跨股票指标表状态", || {
        conn.query_row("SELECT count(*)>0 FROM information_schema.tables WHERE table_name='indicator_panel_values'",[],|r|r.get(0)).map_err(|e|e.to_string())
    })
}

pub fn invalidate(conn: &Connection, start: &str) -> Result<(), String> {
    if has_values(conn)? {
        conn.execute("UPDATE indicator_panel_state SET dirty_from=least(coalesce(dirty_from,?),?) WHERE id=1",params![start,start]).map_err(|e|e.to_string())?;
    }
    Ok(())
}

// A quote replacement is not a historical panel repair. Daily maintenance only
// owes sessions beyond the last published date; explicit deletion still uses
// invalidate(), and deliberate historical corrections use the rebuild entry.
pub fn invalidate_new_dates(conn: &Connection, start: &str) -> Result<(), String> {
    if has_values(conn)? {
        let first: Option<String> = conn.query_row(
            "SELECT min(trade_date) FROM stock_data WHERE adj_type='qfq' AND trade_date>=? AND trade_date>coalesce((SELECT max(trade_date) FROM indicator_panel_sessions),'')",
            [start], |r| r.get(0),
        ).map_err(|e| format!("读取跨股票指标新增日期失败:{e}"))?;
        if let Some(first) = first {
            invalidate(conn, &first)?;
        }
    }
    Ok(())
}

pub type PanelValues = HashMap<String, HashMap<String, HashMap<String, Option<f64>>>>;

fn cached_config_signature(source: &str) -> Result<std::sync::Arc<String>, String> {
    static CACHE: std::sync::OnceLock<
        std::sync::Mutex<HashMap<String, (String, std::sync::Arc<String>)>>,
    > = std::sync::OnceLock::new();

    let ind_path = ind_toml_path(source);
    let ind_toml = if ind_path.exists() {
        std::fs::read_to_string(&ind_path).map_err(|e| format!("读取ind.toml失败:{e}"))?
    } else {
        String::new()
    };

    let cache = CACHE.get_or_init(|| std::sync::Mutex::new(HashMap::new()));
    if let Ok(guard) = cache.lock()
        && let Some((cached_toml, cached_sig)) = guard.get(source)
        && *cached_toml == ind_toml
    {
        return Ok(cached_sig.clone());
    }

    let sig = std::sync::Arc::new(config_signature(source, &definitions(source)?)?);
    if let Ok(mut guard) = cache.lock() {
        guard.insert(source.to_string(), (ind_toml, sig.clone()));
    }
    Ok(sig)
}

pub fn ensure_ready_for_fields(
    conn: &Connection,
    source: &str,
    fields: &[String],
    end_date: &str,
) -> Result<(), String> {
    if fields.is_empty() {
        return Ok(());
    }
    let sample = fields
        .iter()
        .take(5)
        .cloned()
        .collect::<Vec<_>>()
        .join(", ");
    let suffix = if fields.len() > 5 {
        format!(" 等 {} 项", fields.len())
    } else {
        String::new()
    };
    if !has_values(conn)? {
        return Err(format!(
            "策略引用了跨股票/市场指标（{sample}{suffix}），但行情库尚未生成跨股票指标面板，请先计算/刷新指标后再运行。"
        ));
    }
    let expected = cached_config_signature(source)?;
    let state: Option<(String, Option<String>)> =
        super::read_with_retry("校验跨股票指标签名", || {
            conn.query_row(
                "SELECT signature, dirty_from FROM indicator_panel_state WHERE id=1 AND version=1",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()
            .map_err(|e| format!("读取跨股票指标状态失败:{e}"))
        })?;
    let Some((saved_sig, dirty_from)) = state else {
        return Err(format!(
            "策略引用了跨股票/市场指标（{sample}{suffix}），但 indicator_panel_state 缺少有效状态记录，请先重算指标后再运行。"
        ));
    };
    if saved_sig != *expected {
        return Err(format!(
            "策略引用了跨股票/市场指标（{sample}{suffix}），但当前 ind.toml 与行情库 indicator_panel_state 签名不一致（继续运行会导致这些指标静默全空），请先刷新/重算指标后再运行。"
        ));
    }
    if let Some(dirty) = dirty_from
        && !dirty.is_empty()
        && (end_date.is_empty() || dirty.as_str() <= end_date)
    {
        return Err(format!(
            "策略引用了跨股票/市场指标（{sample}{suffix}），但指标面板自 {dirty} 起处于待刷新状态（本次计算截至 {end_date}），请先刷新指标后再运行。"
        ));
    }
    Ok(())
}

pub fn load_values(
    conn: &Connection,
    source: &str,
    fields: &[String],
    stocks: &[String],
    start: &str,
    end: &str,
) -> Result<PanelValues, String> {
    if fields.is_empty() {
        return Ok(HashMap::new());
    }
    if !has_values(conn)? {
        return Ok(HashMap::new());
    }
    let signature = cached_config_signature(source)?;
    let names = fields
        .iter()
        .map(|s| format!("'{}'", s.replace('\'', "''")))
        .collect::<Vec<_>>()
        .join(",");
    let codes = std::iter::once(String::new())
        .chain(stocks.iter().cloned())
        .map(|s| format!("'{}'", s.replace('\'', "''")))
        .collect::<Vec<_>>()
        .join(",");
    let sql = if fields.iter().any(|key| {
        matches!(
            key.as_str(),
            "CYQ_MKT_IS5_PREV"
                | "CYQ_MKT_F5_PREV"
                | "CYQ_MKT_D10_PREV"
                | "CYQ_MKT_CF20_PREV"
                | "CYQ_MKT_IS5_TODAY"
                | "CYQ_MKT_F5_TODAY"
                | "CYQ_MKT_D10_TODAY"
                | "CYQ_MKT_CF20_TODAY"
        )
    }) {
        format!(
            "WITH request(signature,start_date,end_date) AS (VALUES (?::VARCHAR,?::VARCHAR,?::VARCHAR)), calendar AS (SELECT trade_date,lag(trade_date) OVER (ORDER BY trade_date) AS previous_date FROM indicator_panel_sessions WHERE trade_date<=(SELECT end_date FROM request)), aliases(name,source_name,is_today) AS (VALUES ('CYQ_MKT_IS5_PREV','MKT_IS5',false),('CYQ_MKT_F5_PREV','MKT_F5',false),('CYQ_MKT_D10_PREV','MKT_D10',false),('CYQ_MKT_CF20_PREV','MKT_CF20',false),('CYQ_MKT_IS5_TODAY','MKT_IS5',true),('CYQ_MKT_F5_TODAY','MKT_F5',true),('CYQ_MKT_D10_TODAY','MKT_D10',true),('CYQ_MKT_CF20_TODAY','MKT_CF20',true)), targets AS (SELECT a.name,a.source_name,c.trade_date,CASE WHEN a.is_today THEN c.trade_date ELSE c.previous_date END AS lookup_date FROM calendar c CROSS JOIN aliases a CROSS JOIN request r WHERE a.name IN({names}) AND c.trade_date BETWEEN r.start_date AND r.end_date) SELECT v.name,v.ts_code,v.trade_date,v.value FROM indicator_panel_values v JOIN indicator_panel_state s ON s.id=1 AND s.version=1 CROSS JOIN request r WHERE s.signature=r.signature AND v.name IN({names}) AND v.ts_code IN({codes}) AND v.trade_date BETWEEN r.start_date AND r.end_date AND (s.dirty_from IS NULL OR v.trade_date<s.dirty_from) UNION ALL SELECT t.name,'' AS ts_code,t.trade_date,v.value FROM targets t CROSS JOIN request r JOIN indicator_panel_state s ON s.id=1 AND s.version=1 AND s.signature=r.signature LEFT JOIN indicator_panel_values v ON v.name=t.source_name AND v.ts_code='' AND v.trade_date=t.lookup_date WHERE s.dirty_from IS NULL OR t.lookup_date<s.dirty_from"
        )
    } else {
        format!(
            "SELECT v.name,v.ts_code,v.trade_date,v.value FROM indicator_panel_values v JOIN indicator_panel_state s ON s.id=1 AND s.version=1 AND s.signature=? WHERE v.name IN({names}) AND v.ts_code IN({codes}) AND v.trade_date BETWEEN ? AND ? AND (s.dirty_from IS NULL OR v.trade_date<s.dirty_from)"
        )
    };
    super::read_with_retry("读取跨股票指标", || -> Result<_, String> {
        let mut stmt = conn.prepare(&sql).map_err(|e| e.to_string())?;
        stmt.execute(params![signature.as_str(), start, end])
            .map_err(|e| e.to_string())?;
        let mut out = PanelValues::new();
        while let Some(array) = stmt
            .step()
            .map_err(|e| format!("读取跨股票指标数据块失败:{e}"))?
        {
            let batch = RecordBatch::from(&array);
            let strings = (0..3)
                .map(|i| {
                    batch
                        .column(i)
                        .as_any()
                        .downcast_ref::<StringArray>()
                        .ok_or("指标结果标识列不是字符串")
                })
                .collect::<Result<Vec<_>, _>>()?;
            let values = batch
                .column(3)
                .as_any()
                .downcast_ref::<Float64Array>()
                .ok_or("指标结果数值列不是DOUBLE")?;
            for row in 0..batch.num_rows() {
                if strings.iter().any(|column| column.is_null(row)) {
                    return Err("指标结果的名称、股票代码或日期为空".into());
                }
                let name = strings[0].value(row);
                let stock = strings[1].value(row);
                // Borrow repeated identifiers from Arrow; allocate map keys only
                // on their first occurrence, rather than twice for every value.
                if !out.contains_key(name) {
                    out.insert(name.to_owned(), HashMap::new());
                }
                let stocks = out.get_mut(name).expect("inserted field");
                if !stocks.contains_key(stock) {
                    stocks.insert(stock.to_owned(), HashMap::new());
                }
                stocks.get_mut(stock).expect("inserted stock").insert(
                    strings[2].value(row).to_owned(),
                    (!values.is_null(row))
                        .then(|| values.value(row))
                        .filter(|v| v.is_finite()),
                );
            }
        }
        Ok(out)
    })
}

pub fn inject_values(row: &mut RowData, stock: &str, fields: &[String], values: &PanelValues) {
    for field in fields {
        let dates = values
            .get(field)
            .and_then(|stocks| stocks.get(stock).or_else(|| stocks.get("")));
        row.cols.insert(
            field.clone(),
            row.trade_dates
                .iter()
                .map(|date| dates.and_then(|map| map.get(date)).copied().flatten())
                .collect(),
        );
    }
}

pub fn inject_fields(
    conn: &Connection,
    source: &str,
    stock: &str,
    row: &mut RowData,
    requested: &HashSet<String>,
) -> Result<(), String> {
    let fields = configured_fields(source)?
        .into_iter()
        .filter(|(key, _)| requested.contains(key))
        .map(|(key, _)| key)
        .collect::<Vec<_>>();
    if fields.is_empty() {
        return Ok(());
    }
    if let (Some(start), Some(end)) = (row.trade_dates.first(), row.trade_dates.last()) {
        let values = load_values(conn, source, &fields, &[stock.to_string()], start, end)?;
        inject_values(row, stock, &fields, &values);
    }
    Ok(())
}

struct Source {
    reader: DataReader,
    input_columns: Vec<(String, String)>,
    index_columns: Vec<super::RuntimeIndexCol>,
    dates: Vec<String>,
    day_lookup: HashMap<String, usize>,
    sessions: Vec<usize>,
    stocks: Vec<String>,
    presence: Vec<Vec<bool>>,
    listed: BTreeMap<String, usize>,
    group_keys: HashMap<String, HashMap<String, f64>>,
    cached_inputs: HashMap<String, PanelValue>,
}

impl Source {
    fn cache_inputs(&mut self, inputs: &HashSet<String>) -> Result<(), String> {
        let indexes = self
            .reader
            .load_runtime_index_values(&self.dates[0], self.dates.last().expect("dates"))?;
        for (key, by_date) in indexes {
            let values = self
                .dates
                .iter()
                .map(|date| {
                    by_date
                        .get(date)
                        .copied()
                        .flatten()
                        .filter(|v| v.is_finite())
                        .unwrap_or(f64::NAN)
                })
                .collect();
            self.cached_inputs
                .insert(key, PanelValue::Market(Arc::new(values)));
        }
        self.reader.runtime_index_cols.clear();
        let inputs = inputs
            .iter()
            .filter(|key| !self.cached_inputs.contains_key(*key))
            .collect::<Vec<_>>();
        // Bound the extra raw-input matrices, not the complete runtime. A full
        // history can exceed this budget and must continue to stream instead.
        let bytes = self
            .stocks
            .len()
            .saturating_mul(self.dates.len())
            .saturating_mul(inputs.len())
            .saturating_mul(std::mem::size_of::<f64>());
        if inputs.is_empty()
            || bytes > (lianghua_model::resource::ResourcePlan::detect().bytes / 32) as usize
        {
            return Ok(());
        }
        let mut columns = inputs
            .iter()
            .map(|key| {
                (
                    (*key).clone(),
                    StockMatrix::filled(self.stocks.len(), self.dates.len(), f64::NAN),
                )
            })
            .collect::<HashMap<_, _>>();
        let lookup = self
            .stocks
            .iter()
            .enumerate()
            .map(|(i, code)| (code.as_str(), i))
            .collect::<HashMap<_, _>>();
        self.reader.load_batch_streaming(
            &self.stocks,
            "qfq",
            &self.dates[0],
            self.dates.last().expect("dates"),
            |code, row| {
                let row = row?;
                let stock = lookup[code.as_str()];
                for (key, matrix) in &mut columns {
                    if let Some(values) = row.cols.get(key) {
                        for (date, value) in row.trade_dates.iter().zip(values) {
                            matrix[(stock, self.day_lookup[date])] =
                                value.filter(|v| v.is_finite()).unwrap_or(f64::NAN);
                        }
                    }
                }
                Ok(())
            },
        )?;
        self.cached_inputs.extend(
            columns
                .into_iter()
                .map(|(key, values)| (key, PanelValue::Stocks(Arc::new(values)))),
        );
        Ok(())
    }
}

impl PanelSource for Source {
    fn date_count(&self) -> usize {
        self.dates.len()
    }
    fn stock_count(&self) -> usize {
        self.stocks.len()
    }
    fn present(&self, stock: usize, day: usize) -> bool {
        self.presence[stock][day]
    }
    fn eval_stock(
        &mut self,
        expr: &Expr,
        vars: &HashMap<String, PanelValue>,
    ) -> Result<PanelValue, String> {
        let program = Stmts {
            item: vec![Stmt::Expr(expr.clone())],
        };
        let identifiers = expression_input_identifiers(&program);
        if let Expr::Ident(name) = expr {
            if let Some(value) = vars.get(name) {
                return Ok(value.clone());
            }
            if let Some(value) = self.cached_inputs.get(name) {
                return Ok(match value {
                    PanelValue::Market(series) => {
                        let mut matrix =
                            StockMatrix::filled(self.stocks.len(), self.dates.len(), f64::NAN);
                        for (stock, present) in self.presence.iter().enumerate() {
                            for (day, (&present, &value)) in
                                present.iter().zip(series.iter()).enumerate()
                            {
                                if present {
                                    matrix[(stock, day)] = value;
                                }
                            }
                        }
                        PanelValue::Stocks(Arc::new(matrix))
                    }
                    _ => value.clone(),
                });
            }
        }
        let required = identifiers
            .iter()
            .filter(|k| {
                !vars.contains_key(*k)
                    && !self.cached_inputs.contains_key(*k)
                    && !matches!(
                        k.as_str(),
                        "SESSION" | "LISTED_DAYS" | "INDUSTRY_ID" | "CONCEPT_ID"
                    )
            })
            .cloned()
            .collect::<HashSet<_>>();
        self.reader.inject_tor_r = required.contains("TOR_R");
        self.reader.cols_table = self
            .input_columns
            .iter()
            .filter(|(_, key)| required.contains(key) || matches!(key.as_str(), "AMOUNT" | "TOR"))
            .cloned()
            .collect();
        self.reader.runtime_index_cols = self
            .index_columns
            .iter()
            .filter(|column| required.contains(&column.runtime_key))
            .cloned()
            .collect();
        let all_days = (0..self.dates.len()).collect::<Vec<_>>();
        let mut out = StockMatrix::filled(self.stocks.len(), self.dates.len(), f64::NAN);
        let lookup = self
            .stocks
            .iter()
            .enumerate()
            .map(|(i, code)| (code.as_str(), i))
            .collect::<HashMap<_, _>>();
        let mut evaluate = |code: &str, row: Option<RowData>| -> Result<(), String> {
            let stock = lookup[code];
            let mut rt = crate::expr::eval::Runtime::default();
            if let Some(mut row) = row {
                let days = row
                    .trade_dates
                    .iter()
                    .map(|date| self.day_lookup[date])
                    .collect::<Vec<_>>();
                if let Expr::Ident(name) = expr
                    && let Some(column) = row.cols.remove(name)
                {
                    for (&day, value) in days.iter().zip(column) {
                        out[(stock, day)] = value.filter(|v| v.is_finite()).unwrap_or(f64::NAN);
                    }
                    return Ok(());
                }
                for (name, column) in row.cols {
                    let mut full = vec![None; self.dates.len()];
                    for (&day, value) in days.iter().zip(column) {
                        full[day] = value;
                    }
                    rt.vars.insert(name, Value::NumSeries(full));
                }
            }
            if identifiers.contains("SESSION") {
                rt.vars.insert(
                    "SESSION".into(),
                    Value::NumSeries(self.sessions.iter().map(|&day| Some(day as f64)).collect()),
                );
            }
            if identifiers.contains("LISTED_DAYS") {
                let listed = self.listed.get(code).copied().unwrap_or(0);
                rt.vars.insert(
                    "LISTED_DAYS".into(),
                    Value::NumSeries(
                        self.sessions
                            .iter()
                            .map(|&day| Some(day as f64 - listed as f64 + 1.))
                            .collect(),
                    ),
                );
            }
            for key in &identifiers {
                if let Some(value) = vars.get(key) {
                    rt.vars
                        .insert(key.clone(), value.runtime_value(stock, &all_days));
                } else if let Some(groups) = self.group_keys.get(key) {
                    rt.vars.insert(
                        key.clone(),
                        Value::NumSeries(vec![groups.get(code).copied(); self.dates.len()]),
                    );
                } else if let Some(value) = self.cached_inputs.get(key) {
                    let mut series = value.runtime_value(stock, &all_days);
                    // Raw index inputs used to be injected only on this
                    // stock's quote dates. Keep that padding semantics even
                    // though their stored cache is shared across stocks.
                    if matches!(value, PanelValue::Market(_))
                        && let Value::NumSeries(series) = &mut series
                    {
                        for (day, item) in series.iter_mut().enumerate() {
                            if !self.presence[stock][day] {
                                *item = None;
                            }
                        }
                    }
                    rt.vars.insert(key.clone(), series);
                }
            }
            let values = rt
                .eval_program(&program)
                .map_err(|e| e.msg)?
                .into_num_series(self.dates.len())
                .map_err(|e| e.msg)?;
            for (day, value) in values.into_iter().enumerate() {
                if self.presence[stock][day] {
                    out[(stock, day)] = value.filter(|v| v.is_finite()).unwrap_or(f64::NAN);
                }
            }
            Ok(())
        };
        if required.is_empty() {
            for code in &self.stocks {
                evaluate(code, None)?;
            }
        } else {
            // One streaming query for all stocks and one shared index query,
            // even when a full-history input is too large to cache.
            self.reader.load_batch_streaming(
                &self.stocks,
                "qfq",
                &self.dates[0],
                self.dates.last().expect("dates"),
                |code, row| evaluate(&code, Some(row?)),
            )?;
        }
        Ok(PanelValue::Stocks(Arc::new(out)))
    }
}

pub fn refresh(conn: &Connection, source: &str, rebuild: bool) -> Result<usize, String> {
    refresh_with_progress(conn, source, rebuild, None)
}

pub fn refresh_with_progress(
    conn: &Connection,
    source: &str,
    rebuild: bool,
    progress: Option<&dyn Fn(usize, usize, &str)>,
) -> Result<usize, String> {
    refresh_inner(conn, source, rebuild, false, progress)
}

pub fn refresh_new_dates_with_progress(
    conn: &Connection,
    source: &str,
    progress: Option<&dyn Fn(usize, usize, &str)>,
) -> Result<usize, String> {
    refresh_inner(conn, source, false, true, progress)
}

fn refresh_inner(
    conn: &Connection,
    source: &str,
    rebuild: bool,
    new_dates_only: bool,
    progress: Option<&dyn Fn(usize, usize, &str)>,
) -> Result<usize, String> {
    let defs = definitions(source)?;
    let panel_defs = defs
        .iter()
        .filter(|d| {
            matches!(
                d.scope,
                IndicatorScope::Market | IndicatorScope::CrossSection
            )
        })
        .collect::<Vec<_>>();
    if panel_defs.is_empty() && !has_values(conn)? {
        return Ok(0);
    }
    conn.execute_batch("CREATE TABLE IF NOT EXISTS indicator_panel_values(name VARCHAR,ts_code VARCHAR,trade_date VARCHAR,value DOUBLE,PRIMARY KEY(name,ts_code,trade_date)); CREATE TABLE IF NOT EXISTS indicator_panel_sessions(trade_date VARCHAR PRIMARY KEY); CREATE TABLE IF NOT EXISTS indicator_panel_state(id INTEGER PRIMARY KEY,version INTEGER,signature VARCHAR,dirty_from VARCHAR,listing_json VARCHAR,calendar_json VARCHAR,groups_json VARCHAR);").map_err(|e|e.to_string())?;
    let has_groups_col: bool = conn
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM information_schema.columns WHERE table_name='indicator_panel_state' AND column_name='groups_json')",
            [],
            |r| r.get(0),
        )
        .map_err(|e| e.to_string())?;
    if !has_groups_col {
        conn.execute_batch(
            "ALTER TABLE indicator_panel_state ADD COLUMN groups_json VARCHAR DEFAULT '{}'",
        )
        .map_err(|e| e.to_string())?;
    }
    conn.execute_batch("INSERT INTO indicator_panel_state(id,version,signature,dirty_from,listing_json,calendar_json,groups_json) VALUES(1,1,'',NULL,'{}','[]','{}') ON CONFLICT DO NOTHING;")
        .map_err(|e| e.to_string())?;
    let signature = config_signature(source, &defs)?;
    let mut groups = load_group_labels(source, &defs)?;
    if panel_defs.is_empty() {
        conn.execute_batch("BEGIN;DELETE FROM indicator_panel_values;DELETE FROM indicator_panel_sessions;DROP TABLE IF EXISTS market_environment;DROP TABLE IF EXISTS market_environment_state;COMMIT;").map_err(|e|e.to_string())?;
        return Ok(0);
    }
    let (first, last): (Option<String>, Option<String>) = conn
        .query_row(
            "SELECT min(trade_date),max(trade_date) FROM stock_data WHERE adj_type='qfq'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .map_err(|e| e.to_string())?;
    let (Some(first), Some(last)) = (first, last) else {
        return Ok(0);
    };
    let mut calendar = load_trade_date_list(source)?;
    calendar.sort();
    calendar.dedup();
    if !calendar.contains(&first) || !calendar.contains(&last) {
        return Err("交易日历未覆盖行情起止日期".into());
    }
    let mut listing = BTreeMap::new();
    let mut csv = csv::Reader::from_path(stock_list_path(source)).map_err(|e| e.to_string())?;
    let head = csv.headers().map_err(|e| e.to_string())?.clone();
    let code = head
        .iter()
        .position(|s| s == "ts_code")
        .ok_or("股票列表缺少ts_code")?;
    let date = head
        .iter()
        .position(|s| s == "list_date")
        .ok_or("股票列表缺少list_date")?;
    for row in csv.records() {
        let row = row.map_err(|e| e.to_string())?;
        listing.insert(row[code].to_string(), row[date].to_string());
    }
    let (version, old_signature, dirty, old_listing, old_calendar, old_groups_raw): (
        i64,
        String,
        Option<String>,
        String,
        String,
        Option<String>,
    ) = conn
        .query_row(
            "SELECT version,signature,dirty_from,listing_json,calendar_json,groups_json FROM indicator_panel_state WHERE id=1",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?, r.get(5)?)),
        )
        .map_err(|e| e.to_string())?;
    // Seamlessly unpack legacy combined signature ("panel-v2-groups-v1", defs, groups).
    let (old_def_signature, old_groups): (String, BTreeMap<String, BTreeMap<String, String>>) =
        if let Ok((tag, old_defs, legacy_groups)) = serde_json::from_str::<(
            String,
            Vec<IndData>,
            BTreeMap<String, BTreeMap<String, String>>,
        )>(&old_signature)
            && tag == "panel-v2-groups-v1"
        {
            (
                serde_json::to_string(&("panel-v2", panel_signature_definitions(&old_defs)))
                    .map_err(|e| e.to_string())?,
                legacy_groups,
            )
        } else {
            let parsed_groups = old_groups_raw
                .as_deref()
                .filter(|raw| !raw.trim().is_empty())
                .map(serde_json::from_str)
                .transpose()
                .map_err(|e| e.to_string())?
                .unwrap_or_default();
            let normalized = parse_signature_definitions(&old_signature)
                .and_then(|defs| {
                    serde_json::to_string(&("panel-v2", panel_signature_definitions(&defs))).ok()
                })
                .unwrap_or_else(|| old_signature.clone());
            (normalized, parsed_groups)
        };
    let mut stmt = conn
        .prepare("SELECT trade_date FROM indicator_panel_sessions")
        .map_err(|e| e.to_string())?;
    let saved = stmt
        .query_map([], |r| r.get::<_, String>(0))
        .map_err(|e| e.to_string())?
        .collect::<Result<HashSet<_>, _>>()
        .map_err(|e| e.to_string())?;
    let saved_last = saved.iter().max();
    let old_calendar: Vec<String> =
        serde_json::from_str(&old_calendar).map_err(|e| e.to_string())?;
    let old_listing: BTreeMap<String, String> =
        serde_json::from_str(&old_listing).map_err(|e| e.to_string())?;
    // The current download list omits delisted stocks. Their historical quotes
    // still participate, so retain the listing dates and group labels used by published results.
    // Explicit values in the current list take precedence, including corrections.
    for (code, date) in &old_listing {
        listing.entry(code.clone()).or_insert_with(|| date.clone());
    }
    for (group_key, cur_map) in &mut groups {
        if let Some(old_map) = old_groups.get(group_key) {
            for (code, label) in old_map {
                cur_map.entry(code.clone()).or_insert_with(|| label.clone());
            }
        }
    }
    let groups_changed = saved_last.is_some_and(|end| {
        let old_keys: HashSet<&str> = old_groups.keys().map(String::as_str).collect();
        let cur_keys: HashSet<&str> = groups.keys().map(String::as_str).collect();
        if old_keys != cur_keys {
            return true;
        }
        groups.iter().any(|(group_key, cur_map)| {
            let Some(old_map) = old_groups.get(group_key) else {
                return true;
            };
            old_map
                .iter()
                .any(|(code, label)| cur_map.get(code) != Some(label))
                || cur_map.keys().any(|code| {
                    !old_map.contains_key(code)
                        && listing.get(code).is_none_or(|listed| {
                            listed.is_empty() || listed.as_str() <= end.as_str()
                        })
                })
        })
    });
    let metadata_changed = old_listing.iter().any(|(k, v)| listing.get(k) != Some(v))
        || listing.iter().any(|(k, v)| {
            !old_listing.contains_key(k) && saved_last.is_some_and(|end| v.is_empty() || v <= end)
        })
        || groups_changed
        || saved_last.is_some_and(|end| {
            calendar
                .iter()
                .filter(|d| *d <= end)
                .cloned()
                .collect::<Vec<_>>()
                != old_calendar
        });
    let missing = calendar
        .iter()
        .find(|d| *d >= &first && *d <= &last && !saved.contains(*d))
        .cloned();
    let start = if rebuild || version != 1 || old_def_signature != signature || metadata_changed {
        Some(first.clone())
    } else {
        match (dirty.clone(), missing) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        }
    };
    let Some(start) = start else {
        if old_signature != signature {
            conn.execute(
                "UPDATE indicator_panel_state SET signature=?, groups_json=? WHERE id=1",
                params![
                    signature,
                    serde_json::to_string(&groups).map_err(|e| e.to_string())?
                ],
            )
            .map_err(|e| e.to_string())?;
        }
        return Ok(0);
    };
    if new_dates_only && saved_last.is_some_and(|end| &start <= end) {
        let mut reasons = Vec::new();
        if version != 1 {
            reasons.push("指标存储版本变化".to_string());
        }
        if old_def_signature != signature {
            reasons.push("指标配置或计算口径版本变化".to_string());
        }
        if old_listing.iter().any(|(k, v)| listing.get(k) != Some(v)) {
            reasons.push("已有股票的上市日期变化".to_string());
        }
        if listing.iter().any(|(k, v)| {
            !old_listing.contains_key(k) && saved_last.is_some_and(|end| v.is_empty() || v <= end)
        }) {
            reasons.push("股票列表新增了历史已上市股票（或上市日期为空）".to_string());
        }
        if groups_changed {
            reasons.push("已有历史股票的行业/概念分组变化".to_string());
        }
        if saved_last.is_some_and(|end| {
            calendar
                .iter()
                .filter(|d| *d <= end)
                .cloned()
                .collect::<Vec<_>>()
                != old_calendar
        }) {
            reasons.push("已计算区间的交易日历变化".to_string());
        }
        if let Some(dirty) = dirty {
            reasons.push(format!("存在待修复记录，起点{dirty}"));
        }
        if let Some(missing) = calendar.iter().find(|d| {
            *d >= &first && saved_last.is_some_and(|end| *d <= end) && !saved.contains(*d)
        }) {
            reasons.push(format!("历史指标缺少交易日{missing}"));
        }
        return Err(format!(
            "跨股票指标需要从{start}修复历史（原因：{}）；日常增量不会自动回退重算，请在数据管理中手动执行指标列补算",
            reasons.join("；")
        ));
    }
    let end_index = calendar.partition_point(|d| d <= &last);
    let output_index = calendar.partition_point(|d| d < &start).min(end_index);
    // Resolve all external inputs before any large history calculation.
    let panel_names = panel_defs
        .iter()
        .map(|def| def.name.as_str())
        .collect::<HashSet<_>>();
    let programs = panel_defs
        .iter()
        .map(|def| parse_expression_program(&def.expr).map_err(|e| e.msg))
        .collect::<Result<Vec<_>, _>>()?;
    let compiled_programs = programs
        .iter()
        .map(|program| {
            crate::expr::optimize::CompiledExpression::compile(program, true, &HashSet::new())
        })
        .collect::<Vec<_>>();
    let mut raw_inputs = HashSet::new();
    let mut last_use = HashMap::new();
    let mut needs = HashMap::new();
    let mut warmup = 0usize;
    let mut full = false;
    for (index, (def, program)) in panel_defs.iter().zip(&programs).enumerate() {
        lianghua_model::task::checkpoint()?;
        let inputs = expression_input_identifiers(program);
        let inherited = inputs
            .iter()
            .filter_map(|key| needs.get(key))
            .copied()
            .max()
            .unwrap_or(0usize);
        let need = inherited
            .checked_add(estimate_expression_warmup(program)?)
            .ok_or("指标预热长度溢出")?;
        needs.insert(def.name.clone(), need);
        warmup = warmup.max(need);
        full |= program.item.iter().any(|stmt| match stmt {
            Stmt::Expr(e) | Stmt::Assign { value: e, .. } => uses_context(e, true),
        });
        for key in &inputs {
            if panel_names.contains(key.as_str()) {
                last_use.insert(key.clone(), index);
            }
        }
        raw_inputs.extend(inputs.into_iter().filter(|key| {
            !panel_names.contains(key.as_str())
                && !matches!(
                    key.as_str(),
                    "SESSION" | "LISTED_DAYS" | "INDUSTRY_ID" | "CONCEPT_ID"
                )
        }));
    }
    let reader = DataReader::new_inner(
        source,
        Some(&raw_inputs),
        Some(conn.try_clone().map_err(|e| e.to_string())?),
        None,
    )?;
    let warm_index = if full {
        calendar.partition_point(|d| d < &first)
    } else {
        output_index.saturating_sub(warmup.max(1))
    };
    let dates = calendar[warm_index..end_index].to_vec();
    if dates.is_empty() {
        return Ok(0);
    }
    if let Some(cb) = progress {
        cb(
            0,
            panel_defs.len(),
            &format!(
                "输出{}~{}；读取{}~{}（含预热）",
                start, last, dates[0], last
            ),
        );
    }
    // Batched stock predicates use sequential scans in DuckDB. Materialize a
    // suffix once, so each subexpression/batch scans only its warmup range.
    // Keep full replays streaming from the original table to avoid copying
    // the complete history into a second table.
    if warm_index > calendar.partition_point(|d| d < &first) && !raw_inputs.is_empty() {
        let mut columns = vec![
            "ts_code".to_string(),
            "trade_date".to_string(),
            "adj_type".to_string(),
        ];
        columns.extend(reader.cols_table.iter().map(|(column, _)| column.clone()));
        columns.extend(
            reader
                .runtime_index_cols
                .iter()
                .map(|column| column.db_column.clone()),
        );
        columns.sort();
        columns.dedup();
        let columns = columns
            .iter()
            .map(|column| format!("\"{}\"", column.replace('"', "\"\"")))
            .collect::<Vec<_>>()
            .join(",");
        // The shadow table belongs only to this reader's session. Writers and
        // the original connection continue to see the persistent stock_data.
        reader.conn.execute(
            &format!("CREATE TEMP TABLE stock_data AS SELECT {columns} FROM stock_data WHERE adj_type IN ('qfq','ind') AND trade_date BETWEEN ? AND ?"),
            params![dates[0], last],
        ).map_err(|e| format!("准备跨股票指标增量行情失败: {e}"))?;
    }
    let day_lookup = dates
        .iter()
        .enumerate()
        .map(|(i, d)| (d.clone(), i))
        .collect::<HashMap<_, _>>();
    let stocks = super::read_with_retry(
        "读取跨股票指标股票列表",
        || -> Result<_, String> {
            let mut stmt=reader.conn.prepare("SELECT DISTINCT ts_code FROM stock_data WHERE adj_type='qfq' AND trade_date BETWEEN ? AND ? ORDER BY ts_code").map_err(|e|e.to_string())?;
            let stocks = stmt
                .query_map(params![dates[0], last], |r| r.get::<_, String>(0))
                .map_err(|e| e.to_string())?
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| e.to_string())?;
            Ok(stocks)
        },
    )?;
    let stock_lookup = stocks
        .iter()
        .enumerate()
        .map(|(i, s)| (s.clone(), i))
        .collect::<HashMap<_, _>>();
    let presence = super::read_with_retry(
        "读取跨股票指标行情日期",
        || -> Result<_, String> {
            let mut presence = vec![vec![false; dates.len()]; stocks.len()];
            let mut stmt=reader.conn.prepare("SELECT ts_code,trade_date FROM stock_data WHERE adj_type='qfq' AND trade_date BETWEEN ? AND ?").map_err(|e|e.to_string())?;
            stmt.execute(params![dates[0], last])
                .map_err(|e| e.to_string())?;
            while let Some(array) = stmt
                .step()
                .map_err(|e| format!("读取跨股票指标行情日期数据块失败:{e}"))?
            {
                let batch = RecordBatch::from(&array);
                let codes = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .ok_or("行情股票代码不是字符串")?;
                let dates = batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .ok_or("行情交易日不是字符串")?;
                for row in 0..batch.num_rows() {
                    if codes.is_null(row) || dates.is_null(row) {
                        return Err("行情的股票代码或交易日为空".into());
                    }
                    if let Some(&day) = day_lookup.get(dates.value(row)) {
                        presence[stock_lookup[codes.value(row)]][day] = true;
                    }
                }
            }
            drop(stmt);
            Ok(presence)
        },
    )?;
    let mut source_data = Source {
        input_columns: reader.cols_table.clone(),
        index_columns: reader.runtime_index_cols.clone(),
        reader,
        dates,
        day_lookup,
        sessions: (warm_index..end_index).collect(),
        stocks,
        presence,
        cached_inputs: HashMap::new(),
        group_keys: groups
            .iter()
            .map(|(key, labels)| {
                let names = labels
                    .values()
                    .cloned()
                    .collect::<std::collections::BTreeSet<_>>()
                    .into_iter()
                    .enumerate()
                    .map(|(i, name)| (name, (i + 1) as f64))
                    .collect::<HashMap<_, _>>();
                (
                    key.clone(),
                    labels
                        .iter()
                        .map(|(code, name)| (code.clone(), names[name]))
                        .collect(),
                )
            })
            .collect(),
        listed: listing
            .iter()
            .map(|(k, v)| {
                (
                    k.clone(),
                    if v.is_empty() {
                        0
                    } else {
                        calendar.partition_point(|d| d < v)
                    },
                )
            })
            .collect(),
    };
    if let Some(cb) = progress {
        cb(0, panel_defs.len(), "准备共享行情输入");
    }
    let input_started = std::time::Instant::now();
    source_data.cache_inputs(&raw_inputs)?;
    if let Some(cb) = progress {
        cb(
            0,
            panel_defs.len(),
            &format!(
                "输入准备{:.3}秒；共享缓存{}个字段",
                input_started.elapsed().as_secs_f64(),
                source_data.cached_inputs.len()
            ),
        );
    }
    let mut rt = PanelRuntime::new(source_data);
    // Hide the output range before the first short write. Partial writes remain
    // invisible until the final metadata publication; retries replace the range.
    conn.execute_batch("BEGIN").map_err(|e| e.to_string())?;
    let prepare = (|| -> Result<(), String> {
        conn.execute("UPDATE indicator_panel_state SET dirty_from=least(coalesce(dirty_from,?),?) WHERE id=1",params![start,start]).map_err(|e|e.to_string())?;
        conn.execute(
            "DELETE FROM indicator_panel_values WHERE trade_date>=?",
            [&start],
        )
        .map_err(|e| e.to_string())?;
        conn.execute(
            "DELETE FROM indicator_panel_sessions WHERE trade_date>=?",
            [&start],
        )
        .map_err(|e| e.to_string())?;
        if old_def_signature != signature {
            conn.execute("DELETE FROM indicator_panel_values", [])
                .map_err(|e| e.to_string())?;
        }
        conn.execute_batch("COMMIT").map_err(|e| e.to_string())?;
        Ok(())
    })();
    if prepare.is_err() {
        let _ = conn.execute_batch("ROLLBACK");
    }
    prepare?;
    let bulk = crate::data::bulk_write::BulkWriteSettings::apply(conn)?;
    let write_result = (|| -> Result<usize, String> {
        let count = panel_defs.len();
        let output_day = output_index.saturating_sub(warm_index);
        for (index, def) in panel_defs.iter().enumerate() {
            lianghua_model::task::checkpoint()?;
            if let Some(cb) = progress {
                cb(index, count, &def.name);
            }
            let published = rt.vars.clone();
            let mut value = rt
                .eval_program(compiled_programs[index].program())
                .map_err(|e| format!("指标{}计算失败:{e}", def.name))?;
            // Discard local assignments before rounding, so a unique output can be
            // rounded in place instead of cloning its entire stock/date matrix.
            rt.vars = published;
            rt.vars
                .retain(|key, _| last_use.get(key).is_some_and(|&last| last > index));
            if def.scope == IndicatorScope::Market && matches!(value, PanelValue::Stocks(_)) {
                return Err(format!(
                    "市场指标{}仍包含逐股结果，请使用CS_MEAN等聚合，或改为横截面范围",
                    def.name
                ));
            }
            let scale = 10_f64.powi(def.prec as i32);
            let round = |v: &mut f64| {
                *v = if v.is_finite() {
                    (*v * scale).round() / scale
                } else {
                    f64::NAN
                };
            };
            match &mut value {
                PanelValue::Scalar(v) => round(v),
                PanelValue::Market(v) => Arc::make_mut(v).iter_mut().for_each(round),
                PanelValue::Stocks(v) => Arc::make_mut(v).data.iter_mut().for_each(round),
            }
            if let Some(cb) = progress {
                cb(index, count, &format!("保存{}", def.name));
            }
            let stock_count = if def.scope == IndicatorScope::Market {
                1
            } else {
                rt.source.stocks.len()
            };
            let save_batch = lianghua_model::resource::ResourcePlan::detect().batch(
                (rt.source.dates.len() - output_day).saturating_mul(64 + def.name.len()),
                512,
            );
            for chunk_start in (0..stock_count).step_by(save_batch) {
                lianghua_model::task::checkpoint()?;
                let chunk_end = (chunk_start + save_batch).min(stock_count);
                let capacity = (chunk_end - chunk_start) * (rt.source.dates.len() - output_day);
                let mut names = StringBuilder::with_capacity(capacity, capacity * def.name.len());
                let mut codes = StringBuilder::with_capacity(capacity, capacity * 9);
                let mut dates = StringBuilder::with_capacity(capacity, capacity * 8);
                let mut values = Vec::with_capacity(capacity);
                for stock in chunk_start..chunk_end {
                    for day in output_day..rt.source.dates.len() {
                        if def.scope == IndicatorScope::Market || rt.source.presence[stock][day] {
                            names.append_value(&def.name);
                            codes.append_value(if def.scope == IndicatorScope::Market {
                                ""
                            } else {
                                &rt.source.stocks[stock]
                            });
                            dates.append_value(&rt.source.dates[day]);
                            values.push(value.at(stock, day));
                        }
                    }
                }
                let batch = RecordBatch::try_from_iter([
                    ("name", Arc::new(names.finish()) as ArrayRef),
                    ("ts_code", Arc::new(codes.finish()) as ArrayRef),
                    ("trade_date", Arc::new(dates.finish()) as ArrayRef),
                    ("value", Arc::new(Float64Array::from(values)) as ArrayRef),
                ])
                .map_err(|e| e.to_string())?;
                conn.execute_batch("BEGIN").map_err(|e| e.to_string())?;
                let write = (|| -> Result<(), String> {
                    let mut app = conn
                        .appender("indicator_panel_values")
                        .map_err(|e| e.to_string())?;
                    app.append_record_batch(batch).map_err(|e| e.to_string())?;
                    app.flush().map_err(|e| e.to_string())?;
                    drop(app);
                    conn.execute_batch("COMMIT").map_err(|e| e.to_string())
                })();
                if write.is_err() {
                    let _ = conn.execute_batch("ROLLBACK");
                }
                write?;
            }
            // Saved outputs need memory only while a later indicator depends on
            // them. Partial rows remain hidden by dirty_from until publication.
            if last_use.get(&def.name).is_some_and(|&last| last > index) {
                rt.vars.insert(def.name.clone(), value);
            }
            if let Some(cb) = progress {
                cb(index + 1, count, &def.name);
            }
        }
        conn.execute_batch("BEGIN").map_err(|e| e.to_string())?;
        let publish = (|| -> Result<(), String> {
            let mut app = conn
                .appender("indicator_panel_sessions")
                .map_err(|e| e.to_string())?;
            for date in &calendar[output_index..end_index] {
                app.append_row(params![date]).map_err(|e| e.to_string())?;
            }
            app.flush().map_err(|e| e.to_string())?;
            drop(app);
            conn.execute("UPDATE indicator_panel_state SET version=1,signature=?,dirty_from=NULL,listing_json=?,calendar_json=?,groups_json=? WHERE id=1",params![signature,serde_json::to_string(&listing).map_err(|e|e.to_string())?,serde_json::to_string(&calendar[..end_index]).map_err(|e|e.to_string())?,serde_json::to_string(&groups).map_err(|e|e.to_string())?]).map_err(|e|e.to_string())?;
            conn.execute_batch("DROP TABLE IF EXISTS market_environment;DROP TABLE IF EXISTS market_environment_state;COMMIT;").map_err(|e|e.to_string())?;
            Ok(())
        })();
        if publish.is_err() {
            let _ = conn.execute_batch("ROLLBACK");
        }
        publish?;
        Ok(end_index - output_index)
    })();
    let rows = bulk.checkpoint_and_finish(conn, write_result)?;
    if let Some(cb) = progress {
        cb(panel_defs.len(), panel_defs.len(), "完成");
    }
    Ok(rows)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::data::{
        download_data::{delete_one_stock_range, init_stock_data_db},
        runtime::row_into_rt,
    };
    use lianghua_model::AdjType;

    #[test]
    fn optional_classification_inputs_join_by_stock_code() {
        let path = std::env::temp_dir().join(format!(
            "panel-classification-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&path).unwrap();
        let source = path.to_str().unwrap();
        std::fs::write(
            path.join("trade_calendar.csv"),
            "cal_date\n20240102\n20240103\n",
        )
        .unwrap();
        std::fs::write(stock_list_path(source), "industry,list_date,ts_code\n银行,20000101,B\n半导体,20000101,C\n,20000101,D\n 银行 ,20000101,A\n").unwrap();
        std::fs::write(super::super::ths_concepts_path(source), "ts_code,name,concepts,most_related_concept\nC,C,机器人,人工智能\nA,A,机器人, 人工智能 \nD,D,机器人,\nB,B,人工智能,机器人\n").unwrap();
        std::fs::write(
            ind_toml_path(source),
            r#"version=1
[[ind]]
name="BY_INDUSTRY"
scope="cross_section"
expr="CS_MEAN(PCT_CHG,1,INDUSTRY_ID)"
prec=6
[[ind]]
name="BY_CONCEPT"
scope="cross_section"
expr="CS_MEAN(PCT_CHG,1,CONCEPT_ID)"
prec=6
[[ind]]
name="MEAN_ALL"
scope="market"
expr="CS_MEAN(PCT_CHG)"
prec=6
[[ind]]
name="GROUP_COVERAGE"
scope="market"
expr="CS_MEAN(ISVALID(CONCEPT_ID))"
prec=6
"#,
        )
        .unwrap();
        init_stock_data_db(super::super::source_db_path(source).to_str().unwrap()).unwrap();
        let conn = Connection::open(super::super::source_db_path(source)).unwrap();
        conn.execute_batch("INSERT INTO stock_data(ts_code,trade_date,adj_type,pct_chg) VALUES ('A','20240102','qfq',2),('B','20240102','qfq',4),('C','20240102','qfq',-3),('D','20240102','qfq',9),('B','20240103','qfq',4),('C','20240103','qfq',-3),('D','20240103','qfq',9)").unwrap();
        assert_eq!(refresh(&conn, source, false).unwrap(), 2);
        for (name, code, day, expected) in [
            ("BY_INDUSTRY", "A", "20240102", Some(3.)),
            ("BY_INDUSTRY", "B", "20240102", Some(3.)),
            ("BY_INDUSTRY", "C", "20240102", Some(-3.)),
            ("BY_INDUSTRY", "D", "20240102", None),
            ("BY_CONCEPT", "A", "20240102", Some(-0.5)),
            ("BY_CONCEPT", "C", "20240102", Some(-0.5)),
            ("BY_CONCEPT", "B", "20240102", Some(4.)),
            ("BY_CONCEPT", "D", "20240102", None),
            ("BY_INDUSTRY", "B", "20240103", Some(4.)),
            ("BY_CONCEPT", "C", "20240103", Some(-3.)),
            ("MEAN_ALL", "", "20240102", Some(3.)),
            ("GROUP_COVERAGE", "", "20240102", Some(0.75)),
        ] {
            let value: Option<f64> = conn.query_row(
                "SELECT value FROM indicator_panel_values WHERE name=? AND ts_code=? AND trade_date=?",
                params![name, code, day], |row| row.get(0),
            ).unwrap();
            assert_eq!(value, expected, "{name}/{code}/{day}");
        }
        assert_eq!(refresh(&conn, source, false).unwrap(), 0);
        std::fs::remove_file(super::super::ths_concepts_path(source)).unwrap();
        // Existing stocks retain previously saved group labels across incremental refresh.
        assert_eq!(refresh(&conn, source, false).unwrap(), 0);
        // On a clean panel state, missing classification files or columns produce empty group outputs.
        conn.execute_batch("DELETE FROM indicator_panel_state; DELETE FROM indicator_panel_values; DELETE FROM indicator_panel_sessions;").unwrap();
        assert_eq!(refresh(&conn, source, false).unwrap(), 2);
        assert_eq!(
            conn.query_row(
                "SELECT count(value) FROM indicator_panel_values WHERE name='BY_CONCEPT'",
                [],
                |row| row.get::<_, usize>(0)
            )
            .unwrap(),
            0
        );
        assert_eq!(conn.query_row("SELECT value FROM indicator_panel_values WHERE name='MEAN_ALL' AND trade_date='20240102'", [], |row| row.get::<_, f64>(0)).unwrap(), 3.);
        // A missing column has the same empty-input semantics as a missing file.
        std::fs::write(
            super::super::ths_concepts_path(source),
            "ts_code,name,concepts\nA,A,人工智能\n",
        )
        .unwrap();
        std::fs::write(
            stock_list_path(source),
            "ts_code,list_date\nA,20000101\nB,20000101\nC,20000101\nD,20000101\n",
        )
        .unwrap();
        conn.execute_batch("DELETE FROM indicator_panel_state; DELETE FROM indicator_panel_values; DELETE FROM indicator_panel_sessions;").unwrap();
        assert_eq!(refresh(&conn, source, false).unwrap(), 2);
        assert_eq!(conn.query_row("SELECT count(value) FROM indicator_panel_values WHERE name IN ('BY_CONCEPT','BY_INDUSTRY')", [], |row| row.get::<_, usize>(0)).unwrap(), 0);
        drop(conn);
        std::fs::remove_dir_all(path).unwrap();
    }

    #[test]
    fn configured_panel_functions_persistence_and_repair() {
        let path = std::env::temp_dir().join(format!(
            "panel-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&path).unwrap();
        let source = path.to_str().unwrap();
        let dates = (0..100)
            .map(|day| {
                (chrono::NaiveDate::from_ymd_opt(2025, 1, 1).unwrap() + chrono::Duration::days(day))
                    .format("%Y%m%d")
                    .to_string()
            })
            .collect::<Vec<_>>();
        std::fs::write(
            path.join("trade_calendar.csv"),
            format!("cal_date\n{}\n", dates.join("\n")),
        )
        .unwrap();
        std::fs::write(
            path.join("stock_list.csv"),
            "ts_code,list_date\nA,20250101\nB,20250101\nC,20250101\nD,20250101\n",
        )
        .unwrap();
        let config = r#"version=1
[[ind]]
name="MY_MEAN"
scope="market"
expr="CS_MEAN(PCT_CHG,LISTED_DAYS>=60)"
prec=12
[[ind]]
name="MY_RANK"
scope="cross_section"
expr="CS_RANK(PCT_CHG)"
prec=12
[[ind]]
name="MY_GROUP"
scope="cross_section"
expr="CS_MEAN(PCT_CHG,1,IF(TOTAL_MV_YI<0.25,1,2))"
prec=12
[[ind]]
name="MY_STRONG"
scope="market"
expr="MA(CS_MEAN(PCT_CHG,MY_RANK>0.8),3)"
prec=12
[[ind]]
name="MY_NESTED"
scope="market"
expr="P:=PCT_CHG; CS_MEAN(P,CS_RANK(P)>0.8)"
prec=12
[[ind]]
name="MY_EMA"
scope="market"
expr="EMA(MY_MEAN,3)"
prec=12
[[ind]]
name="MY_INDEX"
scope="market"
expr="CS_MEAN(PCT_CHG+I_PCT_CHG)"
prec=12
[[ind]]
name="MY_ZERO"
scope="market"
expr="cs_count(1,PCT_CHG>10)"
prec=12
[[ind]]
name="MY_STATS"
scope="market"
expr="CS_SUM(PCT_CHG)+CS_MIN(PCT_CHG)+CS_MAX(PCT_CHG)+CS_MEDIAN(PCT_CHG)+CS_VAR(PCT_CHG)+CS_STD(PCT_CHG)+CS_QUANTILE(PCT_CHG,0.25)+CS_WMEAN(PCT_CHG,AMOUNT)+CS_TOPSHARE(AMOUNT,0.5)+CS_CORR(PCT_CHG,AMOUNT)+CS_SPEARMAN(PCT_CHG,AMOUNT)"
prec=12
[[ind]]
name="MY_Z"
scope="cross_section"
expr="CS_ZSCORE(PCT_CHG)"
prec=12
[[ind]]
name="I_CUSTOM"
scope="market"
expr="N:=IF(1,1,2); LN(EXP(N))+SQRT(4)+ISVALID(NULL())"
prec=12
"#;
        std::fs::write(ind_toml_path(source), config).unwrap();
        init_stock_data_db(super::super::source_db_path(source).to_str().unwrap()).unwrap();
        let conn = Connection::open(super::super::source_db_path(source)).unwrap();
        for (day, date) in dates.iter().enumerate().skip(80) {
            conn.execute(
                "INSERT INTO stock_data(ts_code,trade_date,adj_type,pct_chg) VALUES('000001.SH',?,'ind',?)",
                params![date, 100. + (day - 80) as f64],
            ).unwrap();
            for (stock, code) in ["A", "B", "C", "D"].iter().enumerate() {
                if stock == 3 && day == 88 {
                    continue;
                }
                conn.execute("INSERT INTO stock_data(ts_code,trade_date,adj_type,open,high,low,close,pct_chg,amount,tor) VALUES(?,?,'qfq',10,12,9,11,?,?,1)",params![code,date,[1.,1.,3.,5.][stock]+(day-80) as f64*0.001,(stock+1) as f64*100.]).unwrap();
            }
        }
        assert_eq!(refresh(&conn, source, false).unwrap(), 20);
        // Shared raw fields and indexes remain usable without querying quotes
        // again, including reuse between the value and filter expressions.
        {
            let inputs = HashSet::from(["PCT_CHG".to_string(), "I_PCT_CHG".to_string()]);
            let reader =
                DataReader::new_inner(source, Some(&inputs), Some(conn.try_clone().unwrap()), None)
                    .unwrap();
            let mut cached = Source {
                input_columns: reader.cols_table.clone(),
                index_columns: reader.runtime_index_cols.clone(),
                reader,
                dates: dates[80..].to_vec(),
                day_lookup: dates[80..]
                    .iter()
                    .enumerate()
                    .map(|(i, d)| (d.clone(), i))
                    .collect(),
                sessions: (80..100).collect(),
                stocks: vec!["A".into()],
                presence: vec![vec![true; 20]],
                listed: BTreeMap::new(),
                group_keys: HashMap::new(),
                cached_inputs: HashMap::new(),
            };
            cached.cache_inputs(&inputs).unwrap();
            cached
                .reader
                .conn
                .execute_batch("CREATE TEMP TABLE stock_data AS SELECT * FROM stock_data LIMIT 0")
                .unwrap();
            let mut runtime = PanelRuntime::new(cached);
            let expression =
                parse_expression_program("CS_MEAN(PCT_CHG+I_PCT_CHG,PCT_CHG>0)").unwrap();
            assert_eq!(
                runtime.eval_program(&expression).unwrap().at(0, 0),
                Some(101.)
            );
        }
        // A repair can precede the remaining quotes' first date (for example,
        // after removing an early quote); full replay still starts at first.
        invalidate(&conn, &dates[0]).unwrap();
        assert_eq!(refresh(&conn, source, false).unwrap(), 100);
        assert_eq!(refresh(&conn, source, false).unwrap(), 0);
        let reader = DataReader::new_with_connection(source, conn.try_clone().unwrap()).unwrap();
        let row = reader.load_one("A", "qfq", &dates[80], &dates[99]).unwrap();
        let mut runtime = row_into_rt(row.clone()).unwrap();
        let condition =
            parse_expression_program("MY_RANK > 0.3 AND MY_GROUP = 1 AND I_CUSTOM = 3").unwrap();
        let value = runtime.eval_program(&condition).unwrap();
        assert!(Value::as_bool_series(&value, row.trade_dates.len()).unwrap()[0]);
        runtime
            .vars
            .insert("GAP".into(), Value::NumSeries(vec![Some(1.), None]));
        let missing = parse_expression_program("HHV(IF(ISVALID(GAP),GAP,NULL()),2)").unwrap();
        assert_eq!(
            runtime
                .eval_program(&missing)
                .unwrap()
                .into_num_series(2)
                .unwrap(),
            vec![None, None]
        );

        let requested = HashSet::from(["I_CUSTOM".to_string()]);
        let selected = DataReader::new_inner(
            source,
            Some(&requested),
            Some(conn.try_clone().unwrap()),
            None,
        )
        .unwrap();
        assert_eq!(
            selected
                .load_one_tail_rows("A", "qfq", &dates[99], 1)
                .unwrap()
                .cols["I_CUSTOM"][0],
            Some(3.)
        );
        drop(selected);
        assert_eq!(row.cols["MY_MEAN"][0], Some(2.5));
        assert_eq!(row.cols["MY_INDEX"][0], Some(102.5));
        assert_eq!(row.cols["MY_RANK"][0], Some(0.375));
        assert_eq!(row.cols["MY_GROUP"][0], Some(1.));
        assert_eq!(row.cols["MY_NESTED"][0], Some(5.));
        assert_eq!(row.cols["MY_ZERO"][0], Some(0.));
        assert_eq!(row.cols["I_CUSTOM"][0], Some(3.));
        assert!((row.cols["MY_Z"][0].unwrap() + 1.5 / (11_f64 / 3.).sqrt()).abs() < 1e-11);
        let stats = 10.
            + 1.
            + 5.
            + 2.
            + 11. / 3.
            + (11_f64 / 3.).sqrt()
            + 1.
            + 3.2
            + 0.7
            + (49_f64 / 55.).sqrt()
            + (0.9_f64).sqrt();
        assert!(
            (row.cols["MY_STATS"][0].unwrap() - stats).abs() < 1e-11,
            "stats: {} != {stats}",
            row.cols["MY_STATS"][0].unwrap()
        );
        let other = reader.load_one("D", "qfq", &dates[80], &dates[99]).unwrap();
        assert_eq!(other.cols["MY_GROUP"][0], Some(4.));
        assert_eq!(other.cols["MY_MEAN"][0], row.cols["MY_MEAN"][0]);
        conn.execute_batch("BEGIN").unwrap();
        delete_one_stock_range(&conn, "D", AdjType::Qfq, &dates[90], &dates[90]).unwrap();
        conn.execute_batch("ROLLBACK").unwrap();
        assert!(
            reader
                .load_one_tail_rows("A", "qfq", &dates[99], 1)
                .unwrap()
                .cols["MY_MEAN"][0]
                .is_some()
        );
        delete_one_stock_range(&conn, "D", AdjType::Qfq, &dates[90], &dates[90]).unwrap();
        assert!(
            reader
                .load_one_tail_rows("A", "qfq", &dates[99], 1)
                .unwrap()
                .cols["MY_MEAN"][0]
                .is_none()
        );
        assert_eq!(refresh(&conn, source, false).unwrap(), 10);
        let incremental = reader.load_one("A", "qfq", &dates[80], &dates[99]).unwrap();
        refresh(&conn, source, true).unwrap();
        let full = reader.load_one("A", "qfq", &dates[80], &dates[99]).unwrap();
        for name in &reader.runtime_panel_fields {
            for (a, b) in incremental.cols[name].iter().zip(&full.cols[name]) {
                assert_eq!(a.is_some(), b.is_some());
                if let (Some(a), Some(b)) = (a, b) {
                    assert!((a - b).abs() < 1e-11, "{name}: {a} != {b}");
                }
            }
        }
        // A finite-window configuration also supports suffix-only repair.
        let finite = config.replace("EMA(MY_MEAN,3)", "MA(MY_MEAN,3)");
        std::fs::write(ind_toml_path(source), &finite).unwrap();
        assert!(
            reader
                .load_one_tail_rows("A", "qfq", &dates[99], 1)
                .unwrap()
                .cols["MY_MEAN"][0]
                .is_none()
        );
        refresh(&conn, source, false).unwrap();
        invalidate(&conn, &dates[95]).unwrap();
        assert!(refresh_new_dates_with_progress(&conn, source, None).is_err());
        assert_eq!(refresh(&conn, source, false).unwrap(), 5);
        // The incremental reader's temporary stock_data must neither hide nor
        // replace persistent history (including index inputs) for the caller.
        assert_eq!(
            conn.query_row("SELECT count(*) FROM stock_data", [], |r| r
                .get::<_, i64>(0))
                .unwrap(),
            98
        );
        let partial = reader.load_one("A", "qfq", &dates[80], &dates[99]).unwrap();
        refresh(&conn, source, true).unwrap();
        let full = reader.load_one("A", "qfq", &dates[80], &dates[99]).unwrap();
        for name in &reader.runtime_panel_fields {
            for (a, b) in partial.cols[name].iter().zip(&full.cols[name]) {
                assert_eq!(a, b, "{name}");
            }
        }
        let invalid = IndsData::parse_from_text(
            &config.replace("CS_MEAN(PCT_CHG,LISTED_DAYS>=60)", "LAST(C,0)"),
        )
        .unwrap();
        assert!(validate_definitions(&invalid).is_err());
        let invalid =
            IndsData::parse_from_text(&config.replacen("scope=\"market\"", "scope=\"stock\"", 1))
                .unwrap();
        assert!(validate_definitions(&invalid).is_err());

        // Cross a write-batch boundary and exercise a matrix alias with its own
        // precision: rounding the alias must not mutate its published input.
        conn.execute(
            "INSERT INTO stock_data(ts_code,trade_date,adj_type,pct_chg,amount,tor) SELECT 'X'||i,?,'qfq',i,100,1 FROM range(65) t(i)",
            [&dates[99]],
        ).unwrap();
        let batched = r#"version=1
[[ind]]
name="MY_BASE"
scope="cross_section"
expr="CS_RANK(PCT_CHG)"
prec=12
[[ind]]
name="MY_ALIAS"
scope="cross_section"
expr="MY_BASE"
prec=2
[[ind]]
name="MY_COPY"
scope="cross_section"
expr="MY_BASE"
prec=12
"#;
        std::fs::write(ind_toml_path(source), batched).unwrap();
        refresh(&conn, source, false).unwrap();
        let (base, alias, copy): (f64, f64, f64) = conn.query_row(
            "SELECT max(value) FILTER(WHERE name='MY_BASE'),max(value) FILTER(WHERE name='MY_ALIAS'),max(value) FILTER(WHERE name='MY_COPY') FROM indicator_panel_values WHERE ts_code='X0'",
            [], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        ).unwrap();
        assert!((base - 1. / 69.).abs() < 1e-12);
        assert_eq!(alias, 0.01);
        assert_eq!(base, copy);
        conn.execute_batch(
            "CREATE TEMP TABLE expected_panel AS SELECT * FROM indicator_panel_values",
        )
        .unwrap();
        let failing = format!(
            "{batched}\n[[ind]]\nname=\"MY_BAD\"\nscope=\"market\"\nexpr=\"CS_QUANTILE(PCT_CHG,2)\"\nprec=12\n"
        );
        std::fs::write(ind_toml_path(source), failing).unwrap();
        assert!(refresh(&conn, source, false).is_err());
        assert!(
            conn.query_row("SELECT count(*)>0 FROM indicator_panel_values", [], |r| {
                r.get::<_, bool>(0)
            })
            .unwrap()
        );
        assert!(
            load_values(
                &conn,
                source,
                &["MY_BASE".into()],
                &["X0".into()],
                &dates[80],
                &dates[99]
            )
            .is_err()
        );
        std::fs::write(ind_toml_path(source), batched).unwrap();
        refresh(&conn, source, false).unwrap();
        assert_eq!(conn.query_row(
            "SELECT count(*) FROM ((SELECT * FROM expected_panel EXCEPT SELECT * FROM indicator_panel_values) UNION ALL (SELECT * FROM indicator_panel_values EXCEPT SELECT * FROM expected_panel))",
            [], |r| r.get::<_, usize>(0),
        ).unwrap(), 0);
        drop(reader);
        drop(conn);
        std::fs::remove_dir_all(path).unwrap();
    }
    #[test]
    fn removed_stock_retains_listing_date_without_historical_repair() {
        let path = std::env::temp_dir().join(format!(
            "panel-delist-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&path).unwrap();
        let source = path.to_str().unwrap();
        std::fs::write(
            path.join("trade_calendar.csv"),
            "cal_date\n20240102\n20240103\n20240104\n",
        )
        .unwrap();
        std::fs::write(
            path.join("stock_list.csv"),
            "ts_code,list_date\nA,20240103\nB,20240102\n",
        )
        .unwrap();
        std::fs::write(ind_toml_path(source), "version=1\n[[ind]]\nname='AGE_MEAN'\nscope='market'\nexpr='CS_MEAN(PCT_CHG,LISTED_DAYS>=2)'\nprec=6\n").unwrap();
        init_stock_data_db(super::super::source_db_path(source).to_str().unwrap()).unwrap();
        let conn = Connection::open(super::super::source_db_path(source)).unwrap();
        conn.execute_batch("INSERT INTO stock_data(ts_code,trade_date,adj_type,pct_chg) VALUES ('B','20240102','qfq',2),('B','20240103','qfq',2),('A','20240103','qfq',10)").unwrap();
        assert_eq!(refresh(&conn, source, false).unwrap(), 2);
        std::fs::write(
            path.join("stock_list.csv"),
            "ts_code,list_date\nB,20240102\n",
        )
        .unwrap();
        assert_eq!(
            refresh_new_dates_with_progress(&conn, source, None).unwrap(),
            0
        );
        conn.execute_batch("INSERT INTO stock_data(ts_code,trade_date,adj_type,pct_chg) VALUES ('B','20240104','qfq',2)").unwrap();
        invalidate(&conn, "20240104").unwrap();
        assert_eq!(
            refresh_new_dates_with_progress(&conn, source, None).unwrap(),
            1
        );
        let listing: String = conn
            .query_row(
                "SELECT listing_json FROM indicator_panel_state WHERE id=1",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(
            serde_json::from_str::<BTreeMap<String, String>>(&listing).unwrap()["A"],
            "20240103"
        );
        assert_eq!(refresh(&conn, source, true).unwrap(), 3);
        let value: f64 = conn.query_row("SELECT value FROM indicator_panel_values WHERE name='AGE_MEAN' AND trade_date='20240103'", [], |r| r.get(0)).unwrap();
        assert_eq!(value, 2.);
        std::fs::write(
            path.join("stock_list.csv"),
            "ts_code,list_date\nA,20240102\nB,20240102\n",
        )
        .unwrap();
        assert!(refresh_new_dates_with_progress(&conn, source, None).is_err());
        drop(conn);
        std::fs::remove_dir_all(path).unwrap();
    }

    #[test]
    fn market_response_uses_same_market_session_across_stock_gaps() {
        let path = std::env::temp_dir().join(format!(
            "chip-market-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&path).unwrap();
        std::fs::write(
            path.join("ind.toml"),
            "version=1\n[[ind]]\nname='MKT_IS5'\nscope='market'\nexpr='CS_MEAN(PCT_CHG)'\nprec=6\n",
        )
        .unwrap();
        let source = path.to_str().unwrap();
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch("CREATE TABLE indicator_panel_values(name VARCHAR, ts_code VARCHAR, trade_date VARCHAR, value DOUBLE); CREATE TABLE indicator_panel_sessions(trade_date VARCHAR); CREATE TABLE indicator_panel_state(id INTEGER, version INTEGER, signature VARCHAR, dirty_from VARCHAR); INSERT INTO indicator_panel_sessions VALUES ('20240102'),('20240103'),('20240104'); INSERT INTO indicator_panel_values VALUES ('MKT_IS5','','20240102',1.0),('MKT_IS5','','20240103',2.0),('MKT_IS5','','20240104',3.0);").unwrap();
        conn.execute(
            "INSERT INTO indicator_panel_state VALUES(1,1,?,NULL)",
            [config_signature(source, &definitions(source).unwrap()).unwrap()],
        )
        .unwrap();
        let mut row = RowData {
            trade_dates: vec!["20240102".into(), "20240104".into()],
            cols: HashMap::new(),
        };
        inject_fields(
            &conn,
            source,
            "X",
            &mut row,
            &HashSet::from(["CYQ_MKT_IS5_TODAY".into()]),
        )
        .unwrap();
        assert_eq!(row.cols["CYQ_MKT_IS5_TODAY"], vec![Some(1.0), Some(3.0)]);
        conn.execute("UPDATE indicator_panel_state SET dirty_from='20240103'", [])
            .unwrap();
        inject_fields(
            &conn,
            source,
            "X",
            &mut row,
            &HashSet::from(["CYQ_MKT_IS5_TODAY".into()]),
        )
        .unwrap();
        assert_eq!(row.cols["CYQ_MKT_IS5_TODAY"], vec![Some(1.0), None]);
        std::fs::remove_dir_all(path).unwrap();
    }

    #[test]
    fn incremental_panel_tolerates_new_ipo_and_delisted_industry_changes() {
        let path = std::env::temp_dir().join(format!(
            "panel-ipo-delist-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&path).unwrap();
        let source = path.to_str().unwrap();
        std::fs::write(
            path.join("ind.toml"),
            "version=1\n[[ind]]\nname='IND_MEAN'\nscope='cross_section'\nexpr='CS_MEAN(PCT_CHG,1,INDUSTRY_ID)'\nprec=4\n",
        )
        .unwrap();
        std::fs::write(
            path.join("trade_calendar.csv"),
            "cal_date\n20240102\n20240103\n",
        )
        .unwrap();
        std::fs::write(
            path.join("stock_list.csv"),
            "ts_code,industry,list_date\nA,银行,20240102\nDELIST,元器件,20240102\n",
        )
        .unwrap();
        let db = path.join("stock_data.db");
        init_stock_data_db(db.to_str().unwrap()).unwrap();
        let conn = Connection::open(&db).unwrap();
        conn.execute_batch(
            "INSERT INTO stock_data(ts_code,trade_date,adj_type,open,high,low,close,pre_close,change,pct_chg,vol,amount,tor) VALUES
             ('A','20240102','qfq',10,10,10,10,10,0,1.0,100,1000,1),
             ('DELIST','20240102','qfq',10,10,10,10,10,0,3.0,100,1000,1)",
        )
        .unwrap();
        assert_eq!(refresh(&conn, source, false).unwrap(), 1);

        // Day 2: DELIST drops from active stock_list.csv, IPO lists on 20240103.
        std::fs::write(
            path.join("stock_list.csv"),
            "ts_code,industry,list_date\nA,银行,20240102\nIPO,文教休闲,20240103\n",
        )
        .unwrap();
        conn.execute_batch(
            "INSERT INTO stock_data(ts_code,trade_date,adj_type,open,high,low,close,pre_close,change,pct_chg,vol,amount,tor) VALUES
             ('A','20240103','qfq',10,10,10,10,10,0,2.0,100,1000,1),
             ('IPO','20240103','qfq',10,10,10,10,10,0,4.0,100,1000,1)",
        )
        .unwrap();
        // Incremental refresh must succeed for 20240103 without falsely claiming strategy change.
        assert_eq!(
            refresh_new_dates_with_progress(&conn, source, None).unwrap(),
            1
        );

        // Changing an existing historical stock's industry still flags historical group change.
        std::fs::write(
            path.join("stock_list.csv"),
            "ts_code,industry,list_date\nA,证券,20240102\nIPO,文教休闲,20240103\n",
        )
        .unwrap();
        assert!(refresh_new_dates_with_progress(&conn, source, None).is_err());

        drop(conn);
        std::fs::remove_dir_all(path).unwrap();
    }

    #[test]
    fn ensure_ready_for_fields_blocks_mismatch_and_dirty() {
        let path = std::env::temp_dir().join(format!(
            "lh_panel_ready_check_{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&path).unwrap();
        let source = path.to_str().unwrap();
        std::fs::write(
            path.join("ind.toml"),
            "version=1\n[[ind]]\nname='MKT_A'\nscope='market'\nexpr='CS_MEAN(PCT_CHG)'\nprec=4\n",
        )
        .unwrap();
        let conn = Connection::open_in_memory().unwrap();
        let req = vec!["MKT_A".to_string()];

        // Empty panel fields always pass
        assert!(ensure_ready_for_fields(&conn, source, &[], "20240105").is_ok());
        // Missing indicator_panel_values table blocks
        assert!(ensure_ready_for_fields(&conn, source, &req, "20240105").is_err());

        conn.execute_batch(
            "CREATE TABLE indicator_panel_values(name VARCHAR, ts_code VARCHAR, trade_date VARCHAR, value DOUBLE);
             CREATE TABLE indicator_panel_state(id INTEGER, version INTEGER, signature VARCHAR, dirty_from VARCHAR);",
        )
        .unwrap();
        let expected_sig = config_signature(source, &definitions(source).unwrap()).unwrap();
        conn.execute(
            "INSERT INTO indicator_panel_state VALUES (1, 1, ?, NULL)",
            [&expected_sig],
        )
        .unwrap();
        assert!(ensure_ready_for_fields(&conn, source, &req, "20240105").is_ok());

        // Dirty from <= end_date blocks, dirty_from > end_date passes
        conn.execute(
            "UPDATE indicator_panel_state SET dirty_from='20240104' WHERE id=1",
            [],
        )
        .unwrap();
        assert!(ensure_ready_for_fields(&conn, source, &req, "20240105").is_err());
        assert!(ensure_ready_for_fields(&conn, source, &req, "20240103").is_ok());

        // Signature mismatch blocks
        conn.execute(
            "UPDATE indicator_panel_state SET signature='stale', dirty_from=NULL WHERE id=1",
            [],
        )
        .unwrap();
        assert!(ensure_ready_for_fields(&conn, source, &req, "20240105").is_err());

        drop(conn);
        std::fs::remove_dir_all(path).unwrap();
    }
}
