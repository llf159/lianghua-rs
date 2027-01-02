use serde::Serialize;

use crate::expr::eval::supported_expression_functions;

pub const RT_OPEN_CHANGE_PCT: &str = "RT_OP";
pub const RT_FALL_FROM_HIGH_PCT: &str = "RT_FH";
pub const RT_VOLUME_RATIO: &str = "RT_VR";
pub const RT_OPENING_VOLUME_RATIO_HIGH: &str = "RT_VR5H";
pub const RT_AVERAGE_PRICE: &str = "RT_AVG";
pub const RT_VIRTUAL_VOLUME: &str = "RT_VVOL";
pub const RT_VIRTUAL_AMOUNT: &str = "RT_VAMT";
pub const RT_VIRTUAL_VOLUME_RATIO: &str = "RT_VVR";
pub const RT_REBOUND_FROM_LOW_PCT: &str = "RT_RL";
pub const RT_MARKET_AVG_PCT: &str = "RT_MKT_AVG";
pub const RT_MARKET_MEDIAN_PCT: &str = "RT_MKT_MED";
pub const RT_TRADING_MINUTES: &str = "RT_MINS";
pub const RT_SEC_CONCEPT_CHANGE_PCT: &str = "RT_SEC_CON_CHG";
pub const RT_SEC_CONCEPT_RANK: &str = "RT_SEC_CON_RK";
pub const RT_SEC_INDUSTRY_CHANGE_PCT: &str = "RT_SEC_IND_CHG";
pub const RT_SEC_INDUSTRY_RANK: &str = "RT_SEC_IND_RK";

#[derive(Debug, Clone, Copy)]
pub struct ExpressionFieldDefinition {
    pub name: &'static str,
    pub description: &'static str,
    pub example: &'static str,
}

pub const INTRADAY_REALTIME_FIELDS: &[ExpressionFieldDefinition] = &[
    ExpressionFieldDefinition {
        name: RT_OPEN_CHANGE_PCT,
        description: "实体涨幅，计算口径为 (当前价 - 今开) / 昨收 × 100%，单位是百分比。",
        example: "RT_OP >= 2",
    },
    ExpressionFieldDefinition {
        name: RT_FALL_FROM_HIGH_PCT,
        description: "当前价相对于今日高点的回落幅度，单位是百分比；返回值恒为非负数。",
        example: "RT_FH <= 1.5",
    },
    ExpressionFieldDefinition {
        name: RT_VOLUME_RATIO,
        description: "盘中量比；监控量比基准补齐后使用本地五日日均量计算值，否则使用行情源返回值。新浪源没有该字段时为空。",
        example: "RT_VR >= 2",
    },
    ExpressionFieldDefinition {
        name: RT_OPENING_VOLUME_RATIO_HIGH,
        description: "监控专用：开盘前五分钟（09:30–09:35，含端点）的最高量比，基于本地前五个交易日日均量及腾讯分时计算；仅腾讯行情源可用，窗口未结束或数据未补齐时为空，历史日为空。",
        example: "RT_VR > RT_VR5H",
    },
    ExpressionFieldDefinition {
        name: RT_AVERAGE_PRICE,
        description: "盘中分时均价（VWAP）；优先使用行情源返回均价，缺失时按当日成交额 ÷ (成交量手数 × 100) 兜底计算。",
        example: "C > RT_AVG",
    },
    ExpressionFieldDefinition {
        name: RT_VIRTUAL_VOLUME,
        description: "盘中虚拟成交量（手），按 20 节点 A 股 U 型分时累计成交占比曲线与本地五日均量做时变对数收缩外推全天，触及涨跌停封板时对剩余成交量按 0.25 折扣；缺少本地五日均量时退化为纯 U 型分时占比外推，午休沿用 11:30 占比，收盘后等于当日真实成交量，开盘前及历史日为空。",
        example: "RT_VVOL / REF(V, 1) >= 1.5",
    },
    ExpressionFieldDefinition {
        name: RT_VIRTUAL_AMOUNT,
        description: "盘中虚拟成交额（元），按盘中均价与 RT_VVOL 同比例外推全天，收盘后等于当日真实成交额，开盘前及历史日为空。",
        example: "RT_VAMT >= 500000000",
    },
    ExpressionFieldDefinition {
        name: RT_VIRTUAL_VOLUME_RATIO,
        description: "盘中虚拟量比，计算口径为 RT_VVOL ÷ 本地前五个交易日日均量；缺少本地五日均量或开盘前为空，适合盘中排除爆量。",
        example: "RT_VVR < 1.8",
    },
    ExpressionFieldDefinition {
        name: RT_REBOUND_FROM_LOW_PCT,
        description: "当前价相对于今日低点的反弹幅度，计算口径为 (当前价 - 今低) / 昨收 × 100%，单位是百分比；返回值恒为非负数。",
        example: "RT_RL >= 1.5",
    },
    ExpressionFieldDefinition {
        name: RT_MARKET_AVG_PCT,
        description: "本轮全市场有效股票的实时等权平均涨幅（%），所有股票共享同一读数，用于区分当日大盘强弱环境。",
        example: "RT_MKT_AVG <= -0.5",
    },
    ExpressionFieldDefinition {
        name: RT_MARKET_MEDIAN_PCT,
        description: "本轮全市场有效股票的实时涨幅中位数（%），所有股票共享同一读数，用于区分当日多数个股强弱环境。",
        example: "RT_MKT_MED >= 0.5",
    },
    ExpressionFieldDefinition {
        name: RT_TRADING_MINUTES,
        description: "当前已连续交易分钟数（0～240，不含午休：09:30=0、10:00=30、11:30/午休=120、14:00=180、14:50=230、15:00及盘后=240；开盘前及历史日为空），用于盘中观察分按上午/下午分时段切换。",
        example: "RT_MINS <= 90",
    },
    ExpressionFieldDefinition {
        name: RT_SEC_CONCEPT_CHANGE_PCT,
        description: "该股所属全部有效概念（按当前概念源并剔除伪概念）当日盘中等权涨幅的均值（%），多概念取均值防膨胀，反映概念盘中实时强度。",
        example: "RT_SEC_CON_CHG >= 1.5",
    },
    ExpressionFieldDefinition {
        name: RT_SEC_CONCEPT_RANK,
        description: "该股所属全部有效概念在当日盘中全市场有效概念涨幅榜中的百分位排名均值（0～100，越大越强）。",
        example: "RT_SEC_CON_RK >= 70",
    },
    ExpressionFieldDefinition {
        name: RT_SEC_INDUSTRY_CHANGE_PCT,
        description: "该股所属行业当日盘中等权平均涨幅（%），反映行业盘中实时强度。",
        example: "RT_SEC_IND_CHG >= 1.0",
    },
    ExpressionFieldDefinition {
        name: RT_SEC_INDUSTRY_RANK,
        description: "该股所属行业在当日盘中全市场行业涨幅榜中的百分位排名（0～100，越大越强）。",
        example: "RT_SEC_IND_RK >= 70",
    },
];

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ExpressionFieldData {
    pub name: String,
    pub description: String,
    pub example: String,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ExpressionCapabilitiesData {
    pub supported_functions: Vec<String>,
    pub intraday_realtime_fields: Vec<ExpressionFieldData>,
}

pub fn get_expression_capabilities() -> ExpressionCapabilitiesData {
    ExpressionCapabilitiesData {
        supported_functions: supported_expression_functions()
            .map(str::to_string)
            .collect(),
        intraday_realtime_fields: INTRADAY_REALTIME_FIELDS
            .iter()
            .map(|field| ExpressionFieldData {
                name: field.name.to_string(),
                description: field.description.to_string(),
                example: field.example.to_string(),
            })
            .collect(),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use super::get_expression_capabilities;

    #[test]
    fn capabilities_expose_unique_core_functions_and_realtime_fields() {
        let capabilities = get_expression_capabilities();

        assert!(!capabilities.supported_functions.is_empty());
        let fn_names: HashSet<&str> = capabilities
            .supported_functions
            .iter()
            .map(String::as_str)
            .collect();
        assert_eq!(fn_names.len(), capabilities.supported_functions.len());
        for core_fn in ["MA", "REF", "CROSS"] {
            assert!(
                fn_names.contains(core_fn),
                "missing core function {core_fn}"
            );
        }

        assert!(!capabilities.intraday_realtime_fields.is_empty());
        let mut field_names = HashSet::new();
        for field in &capabilities.intraday_realtime_fields {
            assert!(!field.name.trim().is_empty());
            assert!(!field.description.trim().is_empty());
            assert!(!field.example.trim().is_empty());
            assert!(
                field_names.insert(field.name.as_str()),
                "duplicate realtime field {}",
                field.name
            );
        }
        for core_field in [
            "RT_OP",
            "RT_FH",
            "RT_VR",
            "RT_VR5H",
            "RT_AVG",
            "RT_VVOL",
            "RT_VAMT",
            "RT_VVR",
            "RT_RL",
            "RT_MKT_AVG",
            "RT_MKT_MED",
            "RT_MINS",
            "RT_SEC_CON_CHG",
            "RT_SEC_CON_RK",
            "RT_SEC_IND_CHG",
            "RT_SEC_IND_RK",
        ] {
            assert!(
                field_names.contains(core_field),
                "missing realtime field {core_field}"
            );
        }
    }
}
