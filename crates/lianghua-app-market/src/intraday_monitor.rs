use std::collections::{HashMap, HashSet};

use serde::{Deserialize, Serialize};

use crate::{
    crawler::SinaQuote,
    data::{
        RowData, RuntimeKeyCollectOptions, collect_runtime_keys_from_expr_programs,
        tools::{
            collect_used_cyq_chen_runtime_keys, collect_used_fundamental_runtime_keys,
            cyq_chen_runtime_key_names, fundamental_runtime_key_names,
        },
    },
    expr::{
        optimize::CompiledExpression,
        parser::{Stmt, Stmts},
        validation::{
            estimate_expression_warmup, parse_expression_program, validate_expression_functions,
        },
    },
};
use lianghua_app_expression::INTRADAY_REALTIME_FIELDS;

pub(crate) const DEFAULT_ADJ_TYPE: &str = "qfq";
const RUNTIME_INPUT_KEYS: [&str; 10] = [
    "O",
    "H",
    "L",
    "C",
    "V",
    "AMOUNT",
    "PRE_CLOSE",
    "CHANGE",
    "PCT_CHG",
    "TOR",
];

#[derive(Debug, Serialize, Deserialize, Clone)]
#[serde(rename_all = "camelCase")]
pub struct IntradayMonitorTemplateValidationData {
    pub normalized_expression: String,
    pub warmup_need: usize,
    pub message: String,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
#[serde(rename_all = "camelCase")]
pub struct IntradayMonitorTemplate {
    pub id: String,
    pub name: String,
    pub expression: String,
}

#[derive(Debug, Clone)]
pub(crate) struct ReadyIntradayMonitorTemplate {
    pub(crate) name: String,
    pub(crate) ast: Stmts,
    pub(crate) compiled: CompiledExpression,
    pub(crate) assigned_names: Vec<String>,
    pub(crate) warmup_need: usize,
}

#[derive(Debug, Clone)]
pub(crate) enum CompiledIntradayMonitorTemplate {
    Ready(ReadyIntradayMonitorTemplate),
    Invalid { name: String, message: String },
}

pub(crate) fn collect_intraday_template_runtime_keys(programs: &[&Stmts]) -> HashSet<String> {
    let cyq_chen_keys = cyq_chen_runtime_key_names();
    let fundamental_keys = fundamental_runtime_key_names();
    let used_fundamental = collect_used_fundamental_runtime_keys(programs);
    let injected_keys = (["RANK", "SCORE", "S_RANK", "ZHANG", "TOTAL_MV_YI"])
        .iter()
        .copied()
        .chain(INTRADAY_REALTIME_FIELDS.iter().map(|field| field.name))
        .chain(cyq_chen_keys)
        .chain(fundamental_keys)
        .collect::<Vec<_>>();

    let mut keys = collect_runtime_keys_from_expr_programs(
        programs,
        RuntimeKeyCollectOptions {
            always_keys: &[],
            injected_keys: &injected_keys,
            aliases: &([]),
        },
    );
    if used_fundamental.contains("FREE_MV") {
        keys.insert("C".to_string());
    }
    keys
}

pub(crate) fn collect_intraday_template_cyq_chen_keys(programs: &[&Stmts]) -> HashSet<String> {
    collect_used_cyq_chen_runtime_keys(programs)
}

pub(crate) fn add_indicator_input_runtime_keys(keys: &mut HashSet<String>) {
    keys.extend(RUNTIME_INPUT_KEYS.iter().map(|key| (*key).to_string()));
}

pub(crate) fn compile_intraday_templates(
    templates: &[IntradayMonitorTemplate],
) -> HashMap<String, CompiledIntradayMonitorTemplate> {
    let mut out = HashMap::with_capacity(templates.len());

    for template in templates {
        let id = template.id.trim();
        if id.is_empty() {
            continue;
        }

        let name = (|raw: &str| -> String {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                "未命名模板".to_string()
            } else {
                trimmed.to_string()
            }
        })(&template.name);
        let expression = template.expression.trim();
        if expression.is_empty() {
            out.insert(
                id.to_string(),
                CompiledIntradayMonitorTemplate::Invalid {
                    name,
                    message: "表达式不能为空".to_string(),
                },
            );
            continue;
        }

        let compiled = (|| -> Result<ReadyIntradayMonitorTemplate, String> {
            let ast = parse_expression_program(expression)
                .map_err(|e| format!("表达式解析错误在{}:{}", e.idx, e.msg))?;
            validate_expression_functions(&ast)?;
            let warmup_need = estimate_expression_warmup(&ast)?;
            let compiled = CompiledExpression::compile(&ast, true, &HashSet::new());
            let mut seen_assigned = HashSet::new();
            let mut assigned_names = Vec::new();
            for stmt in &compiled.program().item {
                if let Stmt::Assign { name, .. } = stmt
                    && seen_assigned.insert(name.clone())
                {
                    assigned_names.push(name.clone());
                }
            }
            Ok(ReadyIntradayMonitorTemplate {
                name: name.clone(),
                ast,
                compiled,
                assigned_names,
                warmup_need,
            })
        })();

        match compiled {
            Ok(template) => {
                out.insert(
                    id.to_string(),
                    CompiledIntradayMonitorTemplate::Ready(template),
                );
            }
            Err(err) => {
                out.insert(
                    id.to_string(),
                    CompiledIntradayMonitorTemplate::Invalid { name, message: err },
                );
            }
        }
    }

    out
}

pub fn validate_intraday_monitor_template_expression(
    source_path: Option<&str>,
    expression: String,
) -> Result<IntradayMonitorTemplateValidationData, String> {
    let normalized = expression.trim().to_string();
    if normalized.is_empty() {
        return Err("表达式不能为空".to_string());
    }

    let mut validator = crate::data::expr_validation::RegionValidationContext::new(
        crate::data::expr_validation::ExpressionRegion::IntradayMonitor,
        source_path,
        None,
    );
    if let Some(dir) = source_path.map(str::trim).filter(|value| !value.is_empty()) {
        if let Ok(inds) = crate::data::IndsData::load_inds(dir) {
            for ind in inds {
                validator.add_allowed_field(ind.name);
            }
        }
    }
    let (_, summary) = validator.validate_expression(&normalized)?;

    Ok(IntradayMonitorTemplateValidationData {
        normalized_expression: normalized,
        warmup_need: summary.warmup,
        message: "表达式可用于实时模板".to_string(),
    })
}

pub(crate) fn normalize_runtime_row_data(row_data: RowData) -> Result<RowData, String> {
    let len = row_data.trade_dates.len();
    let mut cols = row_data.cols;

    for key in RUNTIME_INPUT_KEYS {
        cols.entry(key.to_string())
            .or_insert_with(|| vec![None; len]);
    }

    let out = RowData {
        trade_dates: row_data.trade_dates,
        cols,
    };
    out.validate()?;
    Ok(out)
}

pub(crate) fn build_quote_only_runtime_row_data(
    quote: &SinaQuote,
    trade_date: &str,
) -> Result<RowData, String> {
    let trade_date = trade_date.trim();
    if trade_date.is_empty() {
        return Err("缺少可用日期，无法仅用实时行情构建 runtime".to_string());
    }
    let change = quote.price - quote.pre_close;
    let pct_chg = if quote.pre_close.abs() > f64::EPSILON {
        Some(change / quote.pre_close * 100.0)
    } else {
        quote.change_pct
    };
    let mut cols = HashMap::with_capacity(RUNTIME_INPUT_KEYS.len());
    cols.insert("O".to_string(), vec![Some(quote.open)]);
    cols.insert("H".to_string(), vec![Some(quote.high)]);
    cols.insert("L".to_string(), vec![Some(quote.low)]);
    cols.insert("C".to_string(), vec![Some(quote.price)]);
    cols.insert("V".to_string(), vec![Some(quote.vol)]);
    cols.insert("AMOUNT".to_string(), vec![Some(quote.amount)]);
    cols.insert("PRE_CLOSE".to_string(), vec![Some(quote.pre_close)]);
    cols.insert("CHANGE".to_string(), vec![Some(change)]);
    cols.insert("PCT_CHG".to_string(), vec![pct_chg]);
    cols.insert("TOR".to_string(), vec![None]);

    let out = RowData {
        trade_dates: vec![trade_date.to_string()],
        cols,
    };
    out.validate()?;
    Ok(out)
}

pub(crate) fn merge_realtime_quote_into_row_data(
    row_data: &mut RowData,
    quote: &SinaQuote,
    trade_date: &str,
) -> Result<(), String> {
    let trade_date = trade_date.trim();
    if trade_date.is_empty() {
        return Err("缺少可用日期，无法拼接实时行情".to_string());
    }
    let replace_last = row_data
        .trade_dates
        .last()
        .map(|value| value == trade_date)
        .unwrap_or(false);

    if !replace_last {
        row_data.trade_dates.push(trade_date.to_string());
        for series in row_data.cols.values_mut() {
            series.push(None);
        }
    }

    let last_index = row_data.trade_dates.len().saturating_sub(1);
    let change = quote.price - quote.pre_close;
    let pct_chg = if quote.pre_close.abs() > f64::EPSILON {
        Some(change / quote.pre_close * 100.0)
    } else {
        quote.change_pct
    };

    for (key, value) in [
        ("O", Some(quote.open)),
        ("H", Some(quote.high)),
        ("L", Some(quote.low)),
        ("C", Some(quote.price)),
        ("V", Some(quote.vol)),
        ("AMOUNT", Some(quote.amount)),
        ("PRE_CLOSE", Some(quote.pre_close)),
        ("CHANGE", Some(change)),
        ("PCT_CHG", pct_chg),
        ("TOR", None),
    ] {
        let series = row_data
            .cols
            .entry(key.to_string())
            .or_insert_with(|| vec![None; row_data.trade_dates.len()]);
        if series.len() < row_data.trade_dates.len() {
            series.resize(row_data.trade_dates.len(), None);
        }
        series[last_index] = value;
    }

    row_data.validate()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn template_validation_supports_current_realtime_and_injected_fields() {
        validate_intraday_monitor_template_expression(
            None,
            "S_RANK <= 100 AND RT_OP >= 1 AND RT_FH <= 1 AND RT_RL >= 1 AND RT_VR > RT_VR5H AND RT_VVOL > REF(V, 1) AND RT_VAMT > 0 AND RT_VVR < 1.8 AND RT_MKT_AVG <= -0.5 AND RT_MKT_MED <= -0.5 AND CYQ_TPR >= 0"
                .to_string(),
        )
        .expect("current realtime and injected fields should validate");

        let error =
            validate_intraday_monitor_template_expression(None, "s_rank <= 100".to_string())
                .expect_err("lowercase s_rank should not be injected");
        assert!(error.contains("s_rank"));
    }

    #[test]
    fn intraday_template_runtime_key_collection_skips_injected_fields() {
        let program = parse_expression_program(
            "M := MA(C, 5); M > MY_RT_IND AND S_RANK <= 50 AND RT_VR > RT_VR5H AND RT_VVOL > 0 AND RT_VAMT > 0 AND RT_VVR < 1.8 AND RT_RL >= 1 AND RT_MKT_AVG <= 0 AND RT_MKT_MED <= 0 AND TOTAL_MV_YI > 10 AND CYQ_TPR > 0.6",
        )
        .expect("expression should parse");

        let keys = collect_intraday_template_runtime_keys(&[&program]);

        for required_key in ["C", "MY_RT_IND"] {
            assert!(keys.contains(required_key), "missing {required_key}");
        }
        assert!(!keys.contains("TOTAL_MV"));
        for injected_key in [
            "S_RANK",
            "RT_VR",
            "RT_VR5H",
            "RT_VVOL",
            "RT_VAMT",
            "RT_VVR",
            "RT_RL",
            "RT_MKT_AVG",
            "RT_MKT_MED",
            "TOTAL_MV_YI",
            "ZHANG",
            "CYQ_TPR",
        ] {
            assert!(!keys.contains(injected_key), "unexpected {injected_key}");
        }
        assert!(!keys.contains("O"));
    }
}
