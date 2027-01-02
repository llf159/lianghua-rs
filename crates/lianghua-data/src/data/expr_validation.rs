use std::collections::HashSet;

use lianghua_core::expr::{
    parser::Stmts,
    validation::{
        ExpressionValidationOptions, ExpressionValidationSummary, validate_expression_program,
        validate_expression_str,
    },
};

use super::{
    RUNTIME_INDEX_COLS, STOCK_DATA_KEY_COLUMN_DEFS, STOCK_DATA_RUNTIME_FIELDS,
    chip_fields::CYQ_CHEN_RUNTIME_FIELDS,
    download_state,
    five_day_fields::{FIVE_DAY_BAR_INPUT_FIELDS, load_five_day_indicator_defs},
    fundamental_fields::FUNDAMENTAL_RUNTIME_FIELDS,
    panel, read_with_retry,
    sector_fields::SECTOR_RUNTIME_FIELDS,
    source_db_path,
};

const INDEX_PREFIXES: &[&str] = &["I", "ISZ", "I300", "I500", "ICY", "I50", "I1000"];

const INTRADAY_REALTIME_FIELD_NAMES: &[&str] = &[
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
];

const CHIP_RATE_FIELDS: &[&str] = &["RATEO", "RATEH", "RATEL", "RATEC"];

const PANEL_SPECIAL_FIELDS: &[&str] = &["SESSION", "LISTED_DAYS", "INDUSTRY_ID", "CONCEPT_ID"];

const SCOPED_FIELD_HINTS: &[(&str, &str)] = &[
    ("RT_OP", "实时监控模板"),
    ("RT_FH", "实时监控模板"),
    ("RT_VR", "实时监控模板"),
    ("RT_VR5H", "实时监控模板"),
    ("RT_AVG", "实时监控模板"),
    ("RT_VVOL", "实时监控模板"),
    ("RT_VAMT", "实时监控模板"),
    ("RT_VVR", "实时监控模板"),
    ("RT_RL", "实时监控模板"),
    ("RT_MKT_AVG", "实时监控模板"),
    ("RT_MKT_MED", "实时监控模板"),
    ("RT_MINS", "实时监控模板"),
    ("RT_SEC_CON_CHG", "实时监控模板"),
    ("RT_SEC_CON_RK", "实时监控模板"),
    ("RT_SEC_IND_CHG", "实时监控模板"),
    ("RT_SEC_IND_RK", "实时监控模板"),
    ("RANK", "表达式选股 / 实时监控 / 详情图表"),
    ("SCORE", "表达式选股 / 实时监控 / 详情图表"),
    ("S_RANK", "策略相似层 / 表达式选股 / 实时监控 / 详情图表"),
    (
        "S_DEF_RANK",
        "策略相似层 / 表达式选股 / 实时监控 / 详情图表",
    ),
    (
        "S_ADV_SCORE",
        "策略相似层 / 表达式选股 / 实时监控 / 详情图表",
    ),
    (
        "S_DEF_SCORE",
        "策略相似层 / 表达式选股 / 实时监控 / 详情图表",
    ),
    ("S_BMV", "策略相似层 / 表达式选股 / 实时监控 / 详情图表"),
    ("S_DD8", "策略相似层 / 表达式选股 / 实时监控 / 详情图表"),
    ("S_S15", "策略相似层 / 表达式选股 / 实时监控 / 详情图表"),
    ("S_PEAK", "策略相似层 / 表达式选股 / 实时监控 / 详情图表"),
    ("SESSION", "市场 / 横截面指标"),
    ("LISTED_DAYS", "市场 / 横截面指标"),
    ("INDUSTRY_ID", "市场 / 横截面指标"),
    ("CONCEPT_ID", "市场 / 横截面指标"),
    ("RATEO", "筹码变动策略"),
    ("RATEH", "筹码变动策略"),
    ("RATEL", "筹码变动策略"),
    ("RATEC", "筹码变动策略"),
    ("MAIN_CHIP_RATIO", "筹码变动策略"),
    ("MAIN_CHIP_TOTAL", "筹码变动策略"),
    ("RETAIL_CHIP_TOTAL", "筹码变动策略"),
    ("CYQ_MAIN_KNOWN", "筹码变动策略"),
    ("CYQ_MAIN_RECENT20", "筹码变动策略"),
    ("CYQ_MAIN_RECENT20_COST", "筹码变动策略"),
    ("AGE", "筹码变动卖方策略"),
    ("ZHANG", "机会策略 / 选股 / 实时监控 / 筹码策略 / 详情图表"),
    (
        "BOARD_ID",
        "机会策略 / 选股 / 实时监控 / 筹码策略 / 详情图表",
    ),
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExpressionRegion {
    StrategyRule,
    ExpressionStockPick,
    IntradayMonitor,
    IndicatorStock,
    IndicatorMarket,
    IndicatorCrossSection,
    IndicatorFiveDay,
    ChipChangeBuy,
    ChipChangeSell,
    ChartIndicator,
}

impl ExpressionRegion {
    fn uses_database_indicator_columns(self) -> bool {
        !matches!(self, Self::IndicatorStock)
    }

    fn allows_index_fields(self) -> bool {
        !matches!(self, Self::IndicatorStock | Self::IndicatorFiveDay)
    }

    fn allows_cross_section(self) -> bool {
        matches!(self, Self::IndicatorMarket | Self::IndicatorCrossSection)
    }

    fn allows_last(self) -> bool {
        !matches!(
            self,
            Self::StrategyRule
                | Self::IndicatorMarket
                | Self::IndicatorCrossSection
                | Self::IndicatorFiveDay
        )
    }
}

pub struct RegionValidationContext {
    region: ExpressionRegion,
    strict_fields: bool,
    allowed_fields: HashSet<String>,
    allowed_index_suffixes: Option<HashSet<String>>,
    foreign_hints: Vec<(&'static str, &'static str)>,
    check_warmup: bool,
}

impl RegionValidationContext {
    pub fn new(
        region: ExpressionRegion,
        source_dir: Option<&str>,
        extra_allowed: Option<&HashSet<String>>,
    ) -> Self {
        let mut allowed_fields = HashSet::new();
        if region == ExpressionRegion::IndicatorFiveDay {
            for key in FIVE_DAY_BAR_INPUT_FIELDS {
                allowed_fields.insert((*key).to_string());
            }
        } else {
            for field in STOCK_DATA_RUNTIME_FIELDS {
                allowed_fields.insert(field.runtime_key.to_string());
            }
            allowed_fields.insert("TOR_R".to_string());
            allowed_fields.insert("TOTAL_MV_YI".to_string());
        }

        match region {
            ExpressionRegion::StrategyRule => {
                allowed_fields.insert("ZHANG".to_string());
                allowed_fields.insert("BOARD_ID".to_string());
                for (key, _) in CYQ_CHEN_RUNTIME_FIELDS {
                    allowed_fields.insert((*key).to_string());
                }
                for key in FUNDAMENTAL_RUNTIME_FIELDS {
                    allowed_fields.insert((*key).to_string());
                }
                for key in SECTOR_RUNTIME_FIELDS {
                    allowed_fields.insert((*key).to_string());
                }
            }
            ExpressionRegion::ExpressionStockPick | ExpressionRegion::ChartIndicator => {
                allowed_fields.insert("ZHANG".to_string());
                allowed_fields.insert("BOARD_ID".to_string());
                allowed_fields.insert("RANK".to_string());
                allowed_fields.insert("SCORE".to_string());
                for key in crate::data::SIMILARITY_RUNTIME_FIELDS {
                    allowed_fields.insert(key.to_string());
                }
                for (key, _) in CYQ_CHEN_RUNTIME_FIELDS {
                    allowed_fields.insert((*key).to_string());
                }
                for key in FUNDAMENTAL_RUNTIME_FIELDS {
                    allowed_fields.insert((*key).to_string());
                }
                for key in SECTOR_RUNTIME_FIELDS {
                    allowed_fields.insert((*key).to_string());
                }
            }
            ExpressionRegion::IntradayMonitor => {
                allowed_fields.insert("ZHANG".to_string());
                allowed_fields.insert("BOARD_ID".to_string());
                allowed_fields.insert("RANK".to_string());
                allowed_fields.insert("SCORE".to_string());
                for key in crate::data::SIMILARITY_RUNTIME_FIELDS {
                    allowed_fields.insert(key.to_string());
                }
                for key in INTRADAY_REALTIME_FIELD_NAMES {
                    allowed_fields.insert((*key).to_string());
                }
                for (key, _) in CYQ_CHEN_RUNTIME_FIELDS {
                    allowed_fields.insert((*key).to_string());
                }
                for key in FUNDAMENTAL_RUNTIME_FIELDS {
                    allowed_fields.insert((*key).to_string());
                }
                for key in SECTOR_RUNTIME_FIELDS {
                    allowed_fields.insert((*key).to_string());
                }
            }
            ExpressionRegion::IndicatorStock | ExpressionRegion::IndicatorFiveDay => {}
            ExpressionRegion::IndicatorMarket | ExpressionRegion::IndicatorCrossSection => {
                for key in PANEL_SPECIAL_FIELDS {
                    allowed_fields.insert((*key).to_string());
                }
            }
            ExpressionRegion::ChipChangeBuy => {
                allowed_fields.insert("ZHANG".to_string());
                allowed_fields.insert("BOARD_ID".to_string());
                for key in CHIP_RATE_FIELDS {
                    allowed_fields.insert((*key).to_string());
                }
                for key in super::cyq_chen::config::INVENTORY_RUNTIME_KEYS {
                    allowed_fields.insert((*key).to_string());
                }
            }
            ExpressionRegion::ChipChangeSell => {
                allowed_fields.insert("ZHANG".to_string());
                allowed_fields.insert("BOARD_ID".to_string());
                for key in CHIP_RATE_FIELDS {
                    allowed_fields.insert((*key).to_string());
                }
                for key in super::cyq_chen::config::INVENTORY_RUNTIME_KEYS {
                    allowed_fields.insert((*key).to_string());
                }
                allowed_fields.insert("AGE".to_string());
            }
        }

        if let Some(extra) = extra_allowed {
            for key in extra {
                allowed_fields.insert(key.clone());
            }
        }

        let mut allowed_index_suffixes = None;
        let strict_fields = if !region.uses_database_indicator_columns() {
            true
        } else if let Some(dir) = source_dir.map(str::trim).filter(|s| !s.is_empty()) {
            if let Some((db_cols, index_suffixes)) = load_source_runtime_columns(dir) {
                allowed_fields.extend(db_cols);
                allowed_index_suffixes = Some(index_suffixes);
                true
            } else {
                matches!(
                    region,
                    ExpressionRegion::IntradayMonitor | ExpressionRegion::ExpressionStockPick
                )
            }
        } else {
            matches!(
                region,
                ExpressionRegion::IntradayMonitor | ExpressionRegion::ExpressionStockPick
            )
        };

        let mut foreign_hints = SCOPED_FIELD_HINTS
            .iter()
            .copied()
            .filter(|(field, _)| !allowed_fields.contains(*field))
            .collect::<Vec<_>>();
        for (cyq_key, _) in CYQ_CHEN_RUNTIME_FIELDS {
            if !allowed_fields.contains(cyq_key) {
                foreign_hints.push((cyq_key, "机会策略 / 选股 / 实时监控 / 详情图表"));
            }
        }

        Self {
            region,
            strict_fields,
            allowed_fields,
            allowed_index_suffixes,
            foreign_hints,
            check_warmup: true,
        }
    }

    pub fn with_check_warmup(mut self, check_warmup: bool) -> Self {
        self.check_warmup = check_warmup;
        self
    }

    pub fn with_strict_fields(mut self, strict_fields: bool) -> Self {
        self.strict_fields = strict_fields;
        self
    }

    pub fn add_allowed_field(&mut self, name: impl Into<String>) {
        let name = name.into();
        self.foreign_hints.retain(|(field, _)| *field != name);
        self.allowed_fields.insert(name);
    }

    fn options(&self) -> ExpressionValidationOptions<'_> {
        ExpressionValidationOptions {
            allow_cross_section: self.region.allows_cross_section(),
            allow_last: self.region.allows_last(),
            allowed_fields: self.strict_fields.then_some(&self.allowed_fields),
            index_prefixes: if self.region.allows_index_fields() {
                INDEX_PREFIXES
            } else {
                &[]
            },
            allowed_index_suffixes: self.allowed_index_suffixes.as_ref(),
            foreign_field_hints: &self.foreign_hints,
            check_warmup: self.check_warmup,
        }
    }

    pub fn validate_expression(
        &self,
        expression: &str,
    ) -> Result<(Stmts, ExpressionValidationSummary), String> {
        validate_expression_str(expression, &self.options())
    }

    pub fn validate_program(&self, stmts: &Stmts) -> Result<ExpressionValidationSummary, String> {
        validate_expression_program(stmts, &self.options())
    }
}

fn load_source_runtime_columns(source_dir: &str) -> Option<(HashSet<String>, HashSet<String>)> {
    if !source_db_path(source_dir).exists() {
        return None;
    }
    let conn = download_state::open_source_db_readonly(source_dir).ok()?;
    let db_cols = read_with_retry(
        "读取行情表结构",
        || -> Result<Vec<String>, String> {
            let mut stmt = conn
                .prepare("DESCRIBE stock_data")
                .map_err(|e| format!("预编译SQL失败:{e}"))?;
            let mut rows = stmt.query([]).map_err(|e| format!("执行查询失败:{e}"))?;
            let mut names = Vec::with_capacity(128);
            while let Some(row) = rows.next().map_err(|e| format!("读取列名失败:{e}"))? {
                let name: String = row.get(0).map_err(|e| format!("读取列名失败:{e}"))?;
                names.push(name);
            }
            Ok(names)
        },
    )
    .ok()?;

    let mut runtime_keys = HashSet::new();
    let mut index_suffixes = HashSet::new();
    for field in STOCK_DATA_RUNTIME_FIELDS {
        index_suffixes.insert(field.runtime_key.to_string());
    }

    for col in db_cols {
        if STOCK_DATA_KEY_COLUMN_DEFS
            .iter()
            .any(|(key, _)| col.eq_ignore_ascii_case(key))
        {
            continue;
        }
        let runtime_key = STOCK_DATA_RUNTIME_FIELDS
            .iter()
            .find(|field| col.eq_ignore_ascii_case(field.db_column))
            .map(|field| field.runtime_key.to_string())
            .unwrap_or_else(|| col.to_ascii_uppercase());
        index_suffixes.insert(runtime_key.clone());
        if !RUNTIME_INDEX_COLS
            .iter()
            .any(|(_, key)| *key == runtime_key)
        {
            runtime_keys.insert(runtime_key);
        }
    }

    if let Ok(configured_panel) = panel::configured_fields(source_dir) {
        for (name, _) in configured_panel {
            runtime_keys.insert(name);
        }
    }
    for def in load_five_day_indicator_defs(source_dir) {
        runtime_keys.insert(def.name);
    }

    Some((runtime_keys, index_suffixes))
}

#[cfg(test)]
mod tests {
    use super::{ExpressionRegion, RegionValidationContext};

    #[test]
    fn tracks_local_assignments_and_constant_propagation() {
        let ctx = RegionValidationContext::new(ExpressionRegion::IntradayMonitor, None, None);
        let (_, summary) = ctx
            .validate_expression("n := 5; ma5 := MA(C, n + 1); ma5 > O AND RT_OP >= 1")
            .expect("local assignment and constant window should pass");
        assert!(summary.inputs.contains("C"));
        assert!(summary.inputs.contains("O"));
        assert!(summary.inputs.contains("RT_OP"));
        assert!(!summary.inputs.contains("n"));
        assert!(!summary.inputs.contains("ma5"));
        assert_eq!(summary.warmup, 5);
    }

    #[test]
    fn rejects_cross_region_fields_and_case_mismatches() {
        let strategy = RegionValidationContext::new(ExpressionRegion::StrategyRule, None, None);
        let err = strategy
            .validate_expression("RT_OP >= 2")
            .expect_err("RT_OP is intraday-only");
        assert!(err.contains("实时监控"));

        let err = strategy
            .validate_expression("AGE >= 3")
            .expect_err("AGE is chip-sell-only");
        assert!(err.contains("筹码变动卖方"));

        let err = strategy
            .validate_expression("CS_MEAN(PCT_CHG) > 0")
            .expect_err("CS_* is panel-only");
        assert!(err.contains("全市场上下文"));

        let err = strategy
            .validate_expression("LAST(C, 0) > 10")
            .expect_err("LAST is forbidden in strategy rules");
        assert!(err.contains("LAST"));

        let intraday = RegionValidationContext::new(ExpressionRegion::IntradayMonitor, None, None);
        let err = intraday
            .validate_expression("c > O")
            .expect_err("lowercase c should fail with case hint");
        assert!(err.contains("区分大小写") && err.contains("`C`"));
    }

    #[test]
    fn validates_function_arity_and_scalar_constraints() {
        let ctx = RegionValidationContext::new(ExpressionRegion::ExpressionStockPick, None, None);
        assert!(ctx.validate_expression("IF(C > O, 1)").is_err());
        assert!(ctx.validate_expression("ABS(C, 1)").is_err());
        assert!(ctx.validate_expression("MA(C, V)").is_err());
        assert!(ctx.validate_expression("MDD_RET(PCT_CHG, 0)").is_err());
        assert!(ctx.validate_expression("HHVD(C, 5, 0)").is_err());

        let market = RegionValidationContext::new(ExpressionRegion::IndicatorMarket, None, None);
        assert!(
            market
                .validate_expression("CS_QUANTILE(PCT_CHG, 1.5)")
                .is_err()
        );
        assert!(
            market
                .validate_expression("CS_GROUP_RANK(PCT_CHG, 1)")
                .is_err()
        );
        assert!(
            market
                .validate_expression("CS_MEAN(PCT_CHG, LISTED_DAYS >= 60, INDUSTRY_ID)")
                .is_ok()
        );
    }

    #[test]
    fn distinguishes_chip_buy_and_sell_regions() {
        let buy = RegionValidationContext::new(ExpressionRegion::ChipChangeBuy, None, None);
        let sell = RegionValidationContext::new(ExpressionRegion::ChipChangeSell, None, None);
        assert!(
            buy.validate_expression("RATEC > 5 AND MAIN_CHIP_RATIO > 0.5")
                .is_ok()
        );
        assert!(buy.validate_expression("AGE >= 3 AND RATEC > 0").is_err());
        assert!(sell.validate_expression("AGE >= 3 AND RATEC > 0").is_ok());
    }
}
