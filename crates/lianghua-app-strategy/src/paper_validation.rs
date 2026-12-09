use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::Mutex,
};

use chrono::{Days, NaiveDate};
use duckdb::{Connection, params};
use rand::{Rng, SeedableRng, rngs::StdRng};
use rayon::prelude::*;
use serde::Serialize;

use crate::{
    data::{
        DataReader, RowData, RuntimeKeyCollectOptions, collect_runtime_keys_from_expr_programs,
        expr_program_uses_runtime_key, load_stock_list, load_trade_date_list, result_db_path,
        runtime::row_into_rt, stock_list_path,
    },
    expr::{
        eval::{Runtime, Value},
        parser::Stmts,
        validation::{
            estimate_expression_warmup,
            parse_expression_program as parse_shared_expression_program,
            validate_expression_functions,
        },
    },
    scoring::tools::{
        CyqChenFieldInjector, SimilarityRankFieldInjector, calc_query_need_rows,
        calc_query_start_date, collect_used_cyq_chen_runtime_keys, cyq_chen_runtime_key_names,
        inject_stock_extra_fields, load_st_list, load_total_share_map, rt_max_len,
    },
    simulate::DEFAULT_BACKTEST_MIN_LISTED_TRADE_DAYS,
    utils::utils::board_category,
};
use lianghua_app_shared::{build_name_map, normalize_ts_code};

const DEFAULT_ADJ_TYPE: &str = "qfq";
const DEFAULT_INDEX_TS_CODE: &str = "000001.SH";
const PRICE_EPS: f64 = 1e-12;
const PAPER_VALIDATION_INJECTED_RUNTIME_KEYS: [&str; 8] = [
    "RANK",
    "SCORE",
    "S_RANK",
    "ZHANG",
    "TIME",
    "RATEO",
    "RATEH",
    "TOTAL_MV_YI",
];
const PAPER_VALIDATION_RUNTIME_ALIASES: [(&str, &str); 0] = [];
const PAPER_VALIDATION_INPUT_KEYS: [&str; 10] = [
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

#[derive(Debug, Clone, serde::Deserialize, Serialize)]
pub struct PaperResearchSelection {
    pub run_id: String,
    pub side: String,
    pub top_k: usize,
}

#[derive(Debug, Clone, serde::Deserialize, Serialize)]
pub struct PaperAccountSettings {
    pub initial_capital: f64,
    pub commission_pct: f64,
    pub sell_tax_pct: f64,
    pub sell_slippage_pct: f64,
}
impl Default for PaperAccountSettings {
    fn default() -> Self {
        Self {
            initial_capital: 100000.,
            commission_pct: 0.,
            sell_tax_pct: 0.,
            sell_slippage_pct: 0.,
        }
    }
}
#[derive(Debug, Clone, Serialize)]
pub struct PaperAccountPoint {
    pub trade_date: String,
    pub cash: f64,
    pub equity: f64,
    pub net_value: f64,
    pub drawdown: f64,
}

#[derive(Debug, Clone, Serialize)]
pub struct StrategyPaperValidationDefaultsData {
    pub latest_trade_date: Option<String>,
    pub start_date: Option<String>,
    pub end_date: Option<String>,
    pub min_listed_trade_days: usize,
    pub index_ts_code: String,
    pub buy_price_basis: String,
    pub slippage_pct: f64,
    pub max_position_count: usize,
    pub buy_selection_mode: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct StrategyPaperValidationSummaryData {
    pub buy_signal_count: usize,
    pub total_trade_count: usize,
    pub closed_trade_count: usize,
    pub open_trade_count: usize,
    pub win_rate: Option<f64>,
    pub avg_return_pct: Option<f64>,
    pub avg_hold_days: Option<f64>,
    pub best_return_pct: Option<f64>,
    pub worst_return_pct: Option<f64>,
}

#[derive(Debug, Clone, Serialize)]
pub struct StrategyPaperValidationTradeRow {
    pub ts_code: String,
    pub name: Option<String>,
    pub buy_date: String,
    pub sell_date: Option<String>,
    pub buy_rank: Option<i64>,
    pub hold_days: usize,
    pub buy_price_basis: String,
    pub buy_basis_price: Option<f64>,
    pub buy_cost_price: Option<f64>,
    pub sell_price: Option<f64>,
    pub open_return_pct: Option<f64>,
    pub high_return_pct: Option<f64>,
    pub close_return_pct: Option<f64>,
    pub realized_return_pct: Option<f64>,
    pub daily_holding_close_returns: Vec<StrategyPaperValidationDailyHoldingCloseReturn>,
    pub status: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct StrategyPaperValidationDailyHoldingCloseReturn {
    pub trade_date: String,
    pub close_return_pct: f64,
    pub daily_return_pct: f64,
}

#[derive(Debug, Clone, Serialize)]
pub struct StrategyPaperValidationIndexDailyReturn {
    pub trade_date: String,
    pub pct_chg: f64,
}

#[derive(Debug, Clone, Serialize)]
pub struct StrategyPaperValidationData {
    pub research_selection: Option<PaperResearchSelection>,
    pub account_settings: PaperAccountSettings,
    pub account_points: Vec<PaperAccountPoint>,
    pub account_status: String,
    pub archive_run_id: Option<String>,
    pub latest_trade_date: Option<String>,
    pub start_date: String,
    pub end_date: String,
    pub min_listed_trade_days: usize,
    pub index_ts_code: String,
    pub resolved_board: Option<String>,
    pub test_ts_code: Option<String>,
    pub test_stock_name: Option<String>,
    pub buy_price_basis: String,
    pub slippage_pct: f64,
    pub max_position_count: usize,
    pub buy_selection_mode: String,
    pub buy_expression: String,
    pub sell_expression: String,
    pub summary: StrategyPaperValidationSummaryData,
    pub trades: Vec<StrategyPaperValidationTradeRow>,
    pub index_daily_returns: Vec<StrategyPaperValidationIndexDailyReturn>,
}

#[derive(Debug, Clone, Serialize)]
pub struct StrategyPaperValidationTemplateValidationData {
    pub normalized_buy_expression: String,
    pub normalized_sell_expression: String,
    pub buy_warmup_need: usize,
    pub sell_warmup_need: usize,
    pub warmup_need: usize,
    pub message: String,
}

#[derive(Debug, Clone, Copy)]
enum BuyPriceBasis {
    Open,
    Close,
    NextOpen,
}

#[derive(Debug, Clone, Copy)]
enum BuySelectionMode {
    RankTop,
    Random,
}

#[derive(Debug, Clone, Copy)]
enum TradeDateResolveMode {
    Start,
    End,
}

impl BuyPriceBasis {
    fn parse(raw: &str) -> Result<Self, String> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "open" => Ok(Self::Open),
            "close" => Ok(Self::Close),
            "next_open" => Ok(Self::NextOpen),
            other => Err(format!("不支持的买点基准: {other}")),
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Open => "open",
            Self::Close => "close",
            Self::NextOpen => "next_open",
        }
    }
}

impl BuySelectionMode {
    fn parse(raw: &str) -> Result<Self, String> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "rank_top" | "rank" | "top" | "排名靠前优先" => Ok(Self::RankTop),
            "random" | "随机" => Ok(Self::Random),
            other => Err(format!(
                "不支持的买入选择模式: {other}，可选值为 rank_top 或 random"
            )),
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::RankTop => "rank_top",
            Self::Random => "random",
        }
    }
}

#[derive(Debug, Clone)]
struct OpenPosition {
    buy_date: String,
    buy_index: usize,
    buy_rank: Option<i64>,
    buy_basis_price: f64,
    buy_cost_price: f64,
    last_sell_runtime_index: usize,
    pending_sell: bool,
    sell_runtime: Runtime,
}

#[derive(Debug, Clone)]
struct PortfolioOpenPosition {
    stock_index: usize,
    position: OpenPosition,
}

#[derive(Debug, Clone)]
struct PreparedPaperStock {
    ts_code: String,
    name: Option<String>,
    trade_dates: Vec<String>,
    base_runtime: Runtime,
    buy_signal_series: Vec<bool>,
    open_series: Vec<Option<f64>>,
    high_series: Vec<Option<f64>>,
    close_series: Vec<Option<f64>>,
    pre_close_series: Vec<Option<f64>>,
    zhang_series: Vec<Option<f64>>,
    rank_series: Option<Vec<Option<f64>>>,
    keep_from: usize,
}

#[derive(Debug, Clone)]
struct PaperBuyCandidate {
    stock_index: usize,
    ts_code: String,
    signal_date: String,
    buy_date: String,
    buy_index: usize,
    buy_rank: Option<i64>,
    buy_basis_price: f64,
    buy_cost_price: f64,
}

#[derive(Debug, Clone, Default)]
struct PaperTradeEligibility {
    trade_date_to_index: HashMap<String, usize>,
    listed_trade_index_by_ts: HashMap<String, usize>,
    min_listed_trade_days: usize,
}

impl PaperTradeEligibility {
    fn allows_buy(&self, ts_code: &str, trade_date: &str) -> bool {
        if self.min_listed_trade_days == 0 {
            return true;
        }

        let Some(sample_index) = self.trade_date_to_index.get(trade_date).copied() else {
            return false;
        };
        let Some(listed_index) = self.listed_trade_index_by_ts.get(ts_code).copied() else {
            return true;
        };

        sample_index + 1 >= listed_index + self.min_listed_trade_days
    }
}

pub fn get_strategy_paper_validation_defaults(
    source_path: &str,
) -> Result<StrategyPaperValidationDefaultsData, String> {
    let source_path = source_path.trim();
    if source_path.is_empty() {
        return Err("source_path 不能为空".to_string());
    }

    let trade_date_options = load_trade_date_options(source_path)?;
    let latest_trade_date = trade_date_options.last().cloned();
    let end_date = latest_trade_date.clone();
    let start_date = end_date.as_deref().and_then(|value| {
        (|trade_date_options: &[String], end_date: &str| -> Option<String> {
            let end_date = NaiveDate::parse_from_str(end_date, "%Y%m%d").ok()?;
            let target = end_date
                .checked_sub_days(Days::new(365))
                .unwrap_or(end_date);
            let target_text = target.format("%Y%m%d").to_string();

            let index = match trade_date_options
                .binary_search_by(|value| value.as_str().cmp(&target_text))
            {
                Ok(index) => index,
                Err(index) if index < trade_date_options.len() => index,
                Err(_) => trade_date_options.len().saturating_sub(1),
            };

            trade_date_options.get(index).cloned()
        })(&trade_date_options, value)
    });

    Ok(StrategyPaperValidationDefaultsData {
        latest_trade_date,
        start_date,
        end_date,
        min_listed_trade_days: DEFAULT_BACKTEST_MIN_LISTED_TRADE_DAYS,
        index_ts_code: DEFAULT_INDEX_TS_CODE.to_string(),
        buy_price_basis: ("open").to_string(),
        slippage_pct: 0.0,
        max_position_count: (5),
        buy_selection_mode: ("random").to_string(),
    })
}

pub fn run_strategy_paper_validation(
    source_path: &str,
    start_date: Option<String>,
    end_date: Option<String>,
    min_listed_trade_days: Option<usize>,
    index_ts_code: Option<String>,
    test_ts_code: Option<String>,
    board: Option<String>,
    buy_price_basis: String,
    slippage_pct: Option<f64>,
    max_position_count: Option<usize>,
    buy_selection_mode: Option<String>,
    buy_expression: String,
    sell_expression: String,
    research_selection: Option<PaperResearchSelection>,
    account_settings: Option<PaperAccountSettings>,
) -> Result<StrategyPaperValidationData, String> {
    let source_path = source_path.trim();
    if source_path.is_empty() {
        return Err("source_path 不能为空".to_string());
    }

    let account_settings = account_settings.unwrap_or_default();
    if !account_settings.initial_capital.is_finite()
        || account_settings.initial_capital <= 0.
        || [
            account_settings.commission_pct,
            account_settings.sell_tax_pct,
            account_settings.sell_slippage_pct,
        ]
        .iter()
        .any(|value| !value.is_finite() || *value < 0. || *value >= 100.)
        || account_settings.commission_pct + account_settings.sell_tax_pct >= 100.
    {
        return Err("资金须大于零，交易成本须为非负有限百分数且卖出成本合计小于100%".into());
    }
    let defaults = get_strategy_paper_validation_defaults(source_path)?;
    let trade_date_options = load_trade_date_options(source_path)?;
    let resolved_end_date = normalize_trade_date_input(
        &trade_date_options,
        end_date,
        defaults.end_date.clone(),
        "结束日期",
        TradeDateResolveMode::End,
    )?;
    let resolved_start_date = normalize_trade_date_input(
        &trade_date_options,
        start_date,
        defaults
            .start_date
            .clone()
            .or_else(|| defaults.end_date.clone()),
        "开始日期",
        TradeDateResolveMode::Start,
    )?;

    if resolved_start_date > resolved_end_date {
        return Err("开始日期不能晚于结束日期".to_string());
    }

    let buy_expression = buy_expression.trim().to_string();
    if buy_expression.is_empty() {
        return Err("买点方程不能为空".to_string());
    }
    let sell_expression = sell_expression.trim().to_string();
    if sell_expression.is_empty() {
        return Err("卖点方程不能为空".to_string());
    }

    let parsed_buy_price_basis = BuyPriceBasis::parse(&buy_price_basis)?;
    let resolved_slippage_pct = slippage_pct.unwrap_or(0.0);
    if !resolved_slippage_pct.is_finite() || resolved_slippage_pct < 0. {
        return Err("滑点系数必须是有限数字".to_string());
    }
    let resolved_max_position_count = max_position_count.unwrap_or(defaults.max_position_count);
    let parsed_buy_selection_mode = BuySelectionMode::parse(
        buy_selection_mode
            .as_deref()
            .unwrap_or(defaults.buy_selection_mode.as_str()),
    )?;
    let normalized_test_ts_code = test_ts_code
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(|value| {
            normalize_ts_code(value)
                .ok_or_else(|| "测试股票格式无效，请输入 6 位代码或标准 ts_code".to_string())
        })
        .transpose()?;
    let resolved_board = board
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty());
    let resolved_index_ts_code = index_ts_code
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| DEFAULT_INDEX_TS_CODE.to_string());

    let buy_program = parse_expression_program(&buy_expression, "买点方程")?;
    let sell_program = parse_expression_program(&sell_expression, "卖点方程")?;
    let warmup_need =
        estimate_expression_warmup(&buy_program)?.max(estimate_expression_warmup(&sell_program)?);
    let required_runtime_keys = collect_paper_validation_runtime_keys(&buy_program, &sell_program);
    let used_cyq_chen_keys = (|buy_program: &Stmts, sell_program: &Stmts| -> HashSet<String> {
        collect_used_cyq_chen_runtime_keys(&[buy_program, sell_program])
    })(&buy_program, &sell_program);
    let sell_runtime_keys = (|sell_program: &Stmts| -> HashSet<String> {
        let cyq_chen_keys = cyq_chen_runtime_key_names();
        let injected_keys = PAPER_VALIDATION_INJECTED_RUNTIME_KEYS
            .iter()
            .copied()
            .chain(cyq_chen_keys.clone())
            .collect::<Vec<_>>();
        let mut keys = collect_runtime_keys_from_expr_programs(
            &[sell_program],
            RuntimeKeyCollectOptions {
                always_keys: &[],
                injected_keys: &injected_keys,
                aliases: &PAPER_VALIDATION_RUNTIME_ALIASES,
            },
        );
        keys.extend(
            PAPER_VALIDATION_INJECTED_RUNTIME_KEYS
                .iter()
                .map(|key| key.to_string()),
        );
        keys.extend(cyq_chen_keys.into_iter().map(|key| key.to_string()));
        keys
    })(&sell_program);
    let needs_rank_score = matches!(parsed_buy_selection_mode, BuySelectionMode::RankTop)
        || expr_program_uses_runtime_key(&buy_program, "RANK")
        || expr_program_uses_runtime_key(&sell_program, "RANK")
        || expr_program_uses_runtime_key(&buy_program, "SCORE")
        || expr_program_uses_runtime_key(&sell_program, "SCORE");
    let needs_similarity_rank = expr_program_uses_runtime_key(&buy_program, "S_RANK")
        || expr_program_uses_runtime_key(&sell_program, "S_RANK");
    let query_start_date = calc_query_start_date(source_path, warmup_need, &resolved_start_date)?;
    let need_rows = calc_query_need_rows(
        source_path,
        warmup_need,
        &resolved_start_date,
        &resolved_end_date,
    )?;

    let reader = DataReader::new_with_runtime_keys(source_path, &required_runtime_keys)?;
    let st_list = load_st_list(source_path)?;
    let name_map = build_name_map(source_path).unwrap_or_default();
    let total_share_map = load_total_share_map(source_path).unwrap_or_default();
    let ts_codes = if let Some(ts_code) = normalized_test_ts_code.as_ref() {
        vec![ts_code.clone()]
    } else {
        DataReader::list_ts_code(
            &reader,
            DEFAULT_ADJ_TYPE,
            &resolved_start_date,
            &resolved_end_date,
        )?
    };
    let ts_codes = ts_codes
        .into_iter()
        .filter(|ts_code| {
            let Some(selected_board) = resolved_board.as_deref() else {
                return true;
            };
            board_category(ts_code, name_map.get(ts_code).map(|value| value.as_str()))
                == selected_board
        })
        .collect::<Vec<_>>();
    let test_stock_name = normalized_test_ts_code
        .as_ref()
        .and_then(|ts_code| name_map.get(ts_code).cloned());
    let eligibility = (|source_path: &str,
                        min_listed_trade_days: usize|
     -> Result<PaperTradeEligibility, String> {
        if min_listed_trade_days == 0 {
            return Ok(PaperTradeEligibility::default());
        }

        let trade_dates = load_trade_date_list(source_path)?;
        let mut trade_date_to_index = HashMap::with_capacity(trade_dates.len());
        for (index, trade_date) in trade_dates.iter().enumerate() {
            trade_date_to_index.insert(trade_date.clone(), index);
        }

        let stock_list = stock_list_path(source_path);
        let mut reader = csv::ReaderBuilder::new()
            .has_headers(true)
            .from_path(&stock_list)
            .map_err(|e| format!("打开stock_list.csv失败:路径:{:?},错误:{e}", stock_list))?;
        let headers = reader
            .headers()
            .map_err(|e| format!("读取stock_list.csv表头失败:{e}"))?
            .iter()
            .map(|value| value.trim().to_string())
            .collect::<Vec<_>>();

        let Some(ts_code_index) = headers
            .iter()
            .position(|header| header.eq_ignore_ascii_case("ts_code"))
        else {
            return Ok(PaperTradeEligibility {
                trade_date_to_index,
                listed_trade_index_by_ts: HashMap::new(),
                min_listed_trade_days,
            });
        };
        let Some(list_date_index) = headers
            .iter()
            .position(|header| header.eq_ignore_ascii_case("list_date"))
        else {
            return Ok(PaperTradeEligibility {
                trade_date_to_index,
                listed_trade_index_by_ts: HashMap::new(),
                min_listed_trade_days,
            });
        };

        let mut listed_trade_index_by_ts = HashMap::new();
        for row_result in reader.records() {
            let row = row_result.map_err(|e| format!("解析stock_list.csv失败:{e}"))?;
            let Some(ts_code) = row
                .get(ts_code_index)
                .map(str::trim)
                .filter(|value| !value.is_empty())
            else {
                continue;
            };
            let Some(list_date) = row
                .get(list_date_index)
                .map(str::trim)
                .filter(|value| !value.is_empty())
            else {
                continue;
            };

            let listed_index =
                match trade_dates.binary_search_by(|value| value.as_str().cmp(list_date)) {
                    Ok(index) => index,
                    Err(index) if index < trade_dates.len() => index,
                    Err(_) => continue,
                };
            listed_trade_index_by_ts.insert(ts_code.to_string(), listed_index);
        }

        Ok(PaperTradeEligibility {
            trade_date_to_index,
            listed_trade_index_by_ts,
            min_listed_trade_days,
        })
    })(
        source_path,
        min_listed_trade_days.unwrap_or(DEFAULT_BACKTEST_MIN_LISTED_TRADE_DAYS),
    )?;
    let mut research_pool = None;
    let rank_score_series_map = if let Some(selection) = research_selection.as_ref() {
        if !matches!(selection.side.as_str(), "baseline" | "candidate")
            || !matches!(selection.top_k, 100 | 500 | 1000)
        {
            return Err("研究候选池须选择基线/候选及Top100/500/1000".into());
        }
        if !matches!(parsed_buy_price_basis, BuyPriceBasis::NextOpen) {
            return Err("保存的排名在信号收盘后可用，研究候选池须使用次日开盘买入".into());
        }
        if needs_similarity_rank {
            return Err("研究运行未保存S_RANK，不能混用当前相似榜".into());
        }
        let run = crate::research_archive::read_research_archive(source_path, &selection.run_id)?;
        if run.header.status != "completed"
            || run.header.kind != "rank_comparison"
            || !run.header.membership_saved
        {
            return Err("所选运行没有完整排名成员".into());
        }
        let settings = run
            .configuration
            .get("settings")
            .ok_or("所选运行缺少配置")?;
        let saved_start = settings
            .get("start_date")
            .and_then(serde_json::Value::as_str)
            .ok_or("所选运行缺少开始日期")?;
        let saved_end = settings
            .get("end_date")
            .and_then(serde_json::Value::as_str)
            .ok_or("所选运行缺少结束日期")?;
        if resolved_start_date.as_str() < saved_start || resolved_end_date.as_str() > saved_end {
            return Err("模拟区间必须在所选研究的评分区间内".into());
        }
        let db = crate::data::open_db_readonly(crate::research_archive::research_artifact_path(
            source_path,
            &selection.run_id,
            "members.db",
        )?)
        .map_err(|e| e.to_string())?;
        let mut stmt=db.prepare("SELECT ts_code,trade_date,rank,score FROM ranking_members WHERE side=? AND trade_date BETWEEN ? AND ?").map_err(|e|e.to_string())?;
        let mut rows = stmt
            .query(duckdb::params![
                selection.side,
                query_start_date,
                resolved_end_date
            ])
            .map_err(|e| e.to_string())?;
        let mut values = HashMap::<String, HashMap<String, RankScoreInfo>>::new();
        while let Some(row) = rows.next().map_err(|e| e.to_string())? {
            values
                .entry(row.get(0).map_err(|e| e.to_string())?)
                .or_default()
                .insert(
                    row.get(1).map_err(|e| e.to_string())?,
                    RankScoreInfo {
                        rank: row
                            .get::<_, Option<i64>>(2)
                            .map_err(|e| e.to_string())?
                            .map(|value| value as f64),
                        score: row.get(3).map_err(|e| e.to_string())?,
                    },
                );
        }
        drop(rows);
        drop(stmt);
        let mut stmt=db.prepare("SELECT ts_code,trade_date FROM (SELECT ts_code,trade_date,row_number() OVER(PARTITION BY trade_date ORDER BY rank,ts_code) AS pos FROM ranking_members WHERE side=? AND eligibility=1 AND rank>0 AND isfinite(score)) WHERE pos<=?").map_err(|e|e.to_string())?;
        research_pool = Some(
            stmt.query_map(
                duckdb::params![selection.side, selection.top_k as i64],
                |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
            )
            .map_err(|e| e.to_string())?
            .collect::<Result<HashSet<_>, _>>()
            .map_err(|e| e.to_string())?,
        );
        values
    } else if needs_rank_score {
        load_rank_score_series_map(source_path, &query_start_date, &resolved_end_date)
    } else {
        HashMap::new()
    };

    let worker_sources = std::sync::Mutex::new((
        reader,
        CyqChenFieldInjector::new(source_path, &used_cyq_chen_keys),
        SimilarityRankFieldInjector::new(source_path, needs_similarity_rank),
    ));
    let prepared_stocks = Mutex::new(Vec::new());
    ts_codes
        .par_chunks(128)
        .try_for_each(|ts_group| -> Result<(), String> {
            let (worker_reader, cyq_chen_injector, similarity_rank_injector) = {
                let sources = worker_sources.lock().map_err(|e| e.to_string())?;
                (
                    sources.0.try_clone()?,
                    sources.1.try_clone()?,
                    sources.2.try_clone()?,
                )
            };
            let mut out = Vec::new();

            for ts_code in ts_group {
                if let Some(stock) =
                    (|reader: &DataReader,
                      ts_code: &str,
                      stock_name: Option<&String>,
                      is_st: bool,
                      total_share: Option<f64>,
                      buy_program: &Stmts,
                      sell_runtime_keys: &HashSet<String>,
                      rank_score_series_map: &HashMap<String, HashMap<String, RankScoreInfo>>,
                      needs_rank_score: bool,
                      cyq_chen_injector: &CyqChenFieldInjector,
                      similarity_rank_injector: &SimilarityRankFieldInjector,
                      needs_similarity_rank: bool,
                      start_date: &str,
                      end_date: &str,
                      query_start_date: &str,
                      warmup_need: usize,
                      need_rows: usize|
                     -> Result<Option<PreparedPaperStock>, String> {
                        let mut row_data = (|reader: &DataReader,
                                             ts_code: &str,
                                             query_start_date: &str,
                                             start_date: &str,
                                             end_date: &str,
                                             warmup_need: usize,
                                             need_rows: usize|
                         -> Result<RowData, String> {
                            match reader.load_one(
                                ts_code,
                                DEFAULT_ADJ_TYPE,
                                query_start_date,
                                end_date,
                            ) {
                                Ok(row_data)
                                    if (|trade_dates: &[String],
                                         start_date: &str,
                                         warmup_need: usize|
                                     -> bool {
                                        let keep_from = trade_dates
                                            .binary_search_by(|value| {
                                                value.as_str().cmp(start_date)
                                            })
                                            .unwrap_or_else(|index| index);

                                        keep_from < trade_dates.len() && keep_from >= warmup_need
                                    })(
                                        &row_data.trade_dates, start_date, warmup_need
                                    ) =>
                                {
                                    Ok(row_data)
                                }
                                Ok(row_data)
                                    if row_data
                                        .trade_dates
                                        .binary_search_by(|value| value.as_str().cmp(start_date))
                                        .unwrap_or_else(|index| index)
                                        >= row_data.trade_dates.len() =>
                                {
                                    Ok(row_data)
                                }
                                Ok(_) => reader.load_one_tail_rows(
                                    ts_code,
                                    DEFAULT_ADJ_TYPE,
                                    end_date,
                                    need_rows,
                                ),
                                Err(error) if error == "trade_dates为空" => reader
                                    .load_one_tail_rows(
                                        ts_code,
                                        DEFAULT_ADJ_TYPE,
                                        end_date,
                                        need_rows,
                                    ),
                                Err(error) => Err(error),
                            }
                        })(
                            reader,
                            ts_code,
                            query_start_date,
                            start_date,
                            end_date,
                            warmup_need,
                            need_rows,
                        )?;
                        if row_data.trade_dates.is_empty() {
                            return Ok(None);
                        }

                        inject_stock_extra_fields(&mut row_data, ts_code, is_st, total_share)?;
                        let _ = cyq_chen_injector.inject(&mut row_data, ts_code);
                        if needs_similarity_rank {
                            similarity_rank_injector.inject(&mut row_data, ts_code)?;
                        }
                        if needs_rank_score {
                            inject_runtime_rank_score_series(
                                &mut row_data,
                                ts_code,
                                rank_score_series_map,
                            )?;
                        }

                        let trade_dates = std::mem::take(&mut row_data.trade_dates);
                        let keep_from = trade_dates
                            .binary_search_by(|value| value.as_str().cmp(start_date))
                            .unwrap_or_else(|index| index);
                        if keep_from >= trade_dates.len() {
                            return Ok(None);
                        }

                        let mut base_runtime = row_into_rt(row_data)?;
                        let mut buy_runtime = base_runtime.clone();
                        let mut buy_signal_series =
                            evaluate_program_as_bool_series(&mut buy_runtime, buy_program)
                                .map_err(|error| format!("{ts_code} 买点方程执行失败: {error}"))?;
                        if let Some(pool) = research_pool.as_ref() {
                            for (index, day) in trade_dates.iter().enumerate() {
                                if let Some(hit) = buy_signal_series.get_mut(index) {
                                    *hit &= pool.contains(&(ts_code.to_string(), day.clone()));
                                }
                            }
                        }
                        if !buy_signal_series
                            .get(keep_from..)
                            .unwrap_or_default()
                            .iter()
                            .any(|hit| *hit)
                        {
                            return Ok(None);
                        }

                        let open_series = runtime_num_series(&base_runtime, "O")
                            .map_err(|error| format!("{ts_code} {error}"))?
                            .to_vec();
                        let high_series = runtime_num_series(&base_runtime, "H")
                            .map_err(|error| format!("{ts_code} {error}"))?
                            .to_vec();
                        let close_series = runtime_num_series(&base_runtime, "C")
                            .map_err(|error| format!("{ts_code} {error}"))?
                            .to_vec();
                        let pre_close_series = runtime_num_series(&base_runtime, "PRE_CLOSE")
                            .map_err(|error| format!("{ts_code} {error}"))?
                            .to_vec();
                        let zhang_series = runtime_num_series(&base_runtime, "ZHANG")
                            .map_err(|error| format!("{ts_code} {error}"))?
                            .to_vec();
                        let rank_series = runtime_num_series_optional(&base_runtime, "RANK")
                            .map(|series| series.to_vec());
                        base_runtime
                            .vars
                            .retain(|key, _| sell_runtime_keys.contains(key));

                        Ok(Some(PreparedPaperStock {
                            ts_code: ts_code.to_string(),
                            name: stock_name.cloned(),
                            trade_dates,
                            open_series,
                            high_series,
                            close_series,
                            pre_close_series,
                            zhang_series,
                            rank_series,
                            base_runtime,
                            buy_signal_series,
                            keep_from,
                        }))
                    })(
                        &worker_reader,
                        ts_code,
                        name_map.get(ts_code),
                        st_list.contains(ts_code),
                        total_share_map.get(ts_code).copied(),
                        &buy_program,
                        &sell_runtime_keys,
                        &rank_score_series_map,
                        needs_rank_score,
                        &cyq_chen_injector,
                        &similarity_rank_injector,
                        needs_similarity_rank,
                        &resolved_start_date,
                        &resolved_end_date,
                        &query_start_date,
                        warmup_need,
                        need_rows,
                    )?
                {
                    out.push(stock);
                }
            }

            if !out.is_empty() {
                prepared_stocks
                    .lock()
                    .map_err(|_| "写入策略回测股票缓存失败:锁已损坏".to_string())?
                    .extend(out);
            }

            Ok(())
        })?;

    let mut prepared_stocks = prepared_stocks
        .into_inner()
        .map_err(|_| "读取策略回测股票缓存失败:锁已损坏".to_string())?;
    prepared_stocks.sort_by(|left, right| left.ts_code.cmp(&right.ts_code));

    let mut trades = simulate_portfolio_trade_rows(
        &prepared_stocks,
        &trade_date_options,
        &sell_program,
        &eligibility,
        &resolved_start_date,
        &resolved_end_date,
        parsed_buy_price_basis,
        resolved_slippage_pct,
        resolved_max_position_count,
        parsed_buy_selection_mode,
    )?;
    trades.sort_by(|left, right| {
        left.buy_date
            .cmp(&right.buy_date)
            .then_with(|| left.ts_code.cmp(&right.ts_code))
            .then_with(|| left.sell_date.cmp(&right.sell_date))
    });

    let summary =
        (|trades: &[StrategyPaperValidationTradeRow]| -> StrategyPaperValidationSummaryData {
            let mut closed_trade_count = 0usize;
            let mut open_trade_count = 0usize;
            let mut win_count = 0usize;
            let mut return_sum = 0.0;
            let mut return_count = 0usize;
            let mut hold_days_sum = 0usize;
            let mut best_return: Option<f64> = None;
            let mut worst_return: Option<f64> = None;

            for trade in trades {
                if trade.status == "open" {
                    open_trade_count += 1;
                    continue;
                }
                if trade.status != "closed" {
                    continue;
                }
                closed_trade_count += 1;
                let Some(return_pct) = trade.realized_return_pct else {
                    continue;
                };
                if return_pct > 0.0 {
                    win_count += 1;
                }
                return_sum += return_pct;
                return_count += 1;
                hold_days_sum += trade.hold_days;
                best_return = Some(best_return.map_or(return_pct, |value| value.max(return_pct)));
                worst_return = Some(worst_return.map_or(return_pct, |value| value.min(return_pct)));
            }

            StrategyPaperValidationSummaryData {
                buy_signal_count: trades.len(),
                total_trade_count: trades.len(),
                closed_trade_count,
                open_trade_count,
                win_rate: if return_count == 0 {
                    None
                } else {
                    Some(win_count as f64 / return_count as f64)
                },
                avg_return_pct: if return_count == 0 {
                    None
                } else {
                    Some(return_sum / return_count as f64)
                },
                avg_hold_days: if return_count == 0 {
                    None
                } else {
                    Some(hold_days_sum as f64 / return_count as f64)
                },
                best_return_pct: best_return,
                worst_return_pct: worst_return,
            }
        })(&trades);
    let index_daily_returns = load_index_daily_returns(
        source_path,
        &resolved_index_ts_code,
        &resolved_start_date,
        &resolved_end_date,
    )?;

    let mut cash = account_settings.initial_capital;
    let mut active = std::collections::BTreeMap::<usize, (f64, f64)>::new();
    let mut account_points = Vec::new();
    let mut peak = account_settings.initial_capital;
    let capacity = resolved_max_position_count.max(1);
    let account_status = if resolved_max_position_count == 0 {
        "unbounded_position_count"
    } else if trades
        .iter()
        .any(|trade| trade.daily_holding_close_returns.is_empty())
    {
        "missing_price_path"
    } else {
        "fractional_shares_no_lots_or_liquidity"
    }
    .to_string();
    for day in trade_date_options.iter().filter(|day| {
        *day >= &resolved_start_date
            && *day <= &resolved_end_date
            && account_status == "fractional_shares_no_lots_or_liquidity"
    }) {
        let settle = |active: &mut std::collections::BTreeMap<usize, (f64, f64)>,
                      cash: &mut f64| {
            let closing = active
                .keys()
                .copied()
                .filter(|index| trades[*index].sell_date.as_deref() == Some(day.as_str()))
                .collect::<Vec<_>>();
            for index in closing {
                if let Some((shares, _)) = active.remove(&index) {
                    let price = trades[index].sell_price.unwrap_or(0.);
                    *cash += shares
                        * price
                        * (1. - account_settings.sell_slippage_pct / 100.)
                        * (1.
                            - (account_settings.commission_pct + account_settings.sell_tax_pct)
                                / 100.);
                }
            }
        };
        if !matches!(parsed_buy_price_basis, BuyPriceBasis::NextOpen) {
            settle(&mut active, &mut cash);
        }
        let entering = trades
            .iter()
            .enumerate()
            .filter(|(_, trade)| trade.buy_date == *day)
            .map(|(index, _)| index)
            .collect::<Vec<_>>();
        for (position, index) in entering.iter().enumerate() {
            let price = trades[*index]
                .buy_cost_price
                .filter(|price| price.is_finite() && *price > 0.)
                .ok_or("交易缺少有效买入成本")?;
            let remaining_slots = capacity
                .saturating_sub(active.len())
                .max(entering.len() - position)
                .max(1);
            let budget = cash / remaining_slots as f64;
            let shares = budget / (price * (1. + account_settings.commission_pct / 100.));
            cash -= budget;
            active.insert(*index, (shares, price));
        }
        if matches!(parsed_buy_price_basis, BuyPriceBasis::NextOpen) {
            settle(&mut active, &mut cash);
        }
        for (index, (_, mark)) in &mut active {
            if let Some(point) = trades[*index]
                .daily_holding_close_returns
                .iter()
                .find(|point| point.trade_date == *day)
            {
                *mark = trades[*index].buy_cost_price.unwrap_or(*mark)
                    * (1. + point.close_return_pct / 100.);
            }
        }
        let equity = cash
            + active
                .values()
                .map(|(shares, mark)| shares * mark)
                .sum::<f64>();
        peak = peak.max(equity);
        account_points.push(PaperAccountPoint {
            trade_date: day.clone(),
            cash,
            equity,
            net_value: equity / account_settings.initial_capital,
            drawdown: if peak > 0. { equity / peak - 1. } else { 0. },
        });
    }
    if account_status == "missing_price_path" {
        account_points.clear();
    }
    Ok(StrategyPaperValidationData {
        account_status,
        research_selection,
        account_settings,
        account_points,
        archive_run_id: None,
        latest_trade_date: defaults.latest_trade_date,
        start_date: resolved_start_date,
        end_date: resolved_end_date,
        min_listed_trade_days: eligibility.min_listed_trade_days,
        index_ts_code: resolved_index_ts_code,
        resolved_board,
        test_ts_code: normalized_test_ts_code,
        test_stock_name,
        buy_price_basis: parsed_buy_price_basis.as_str().to_string(),
        slippage_pct: resolved_slippage_pct,
        max_position_count: resolved_max_position_count,
        buy_selection_mode: parsed_buy_selection_mode.as_str().to_string(),
        buy_expression,
        sell_expression,
        summary,
        trades,
        index_daily_returns,
    })
}

pub fn validate_strategy_paper_validation_template_expressions(
    buy_expression: String,
    sell_expression: String,
) -> Result<StrategyPaperValidationTemplateValidationData, String> {
    let normalized_buy_expression = buy_expression.trim().to_string();
    if normalized_buy_expression.is_empty() {
        return Err("买点方程不能为空".to_string());
    }

    let normalized_sell_expression = sell_expression.trim().to_string();
    if normalized_sell_expression.is_empty() {
        return Err("卖点方程不能为空".to_string());
    }

    let buy_program = parse_expression_program(&normalized_buy_expression, "买点方程")?;
    let sell_program = parse_expression_program(&normalized_sell_expression, "卖点方程")?;
    let buy_warmup_need = estimate_expression_warmup(&buy_program)?;
    let sell_warmup_need = estimate_expression_warmup(&sell_program)?;

    let mut buy_runtime = build_template_validation_runtime(buy_warmup_need, false);
    evaluate_program_as_bool_series(&mut buy_runtime, &buy_program)
        .map_err(|error| format!("买点方程运行失败: {error}"))?;

    let mut sell_runtime = build_template_validation_runtime(sell_warmup_need, true);
    evaluate_program_as_bool_series(&mut sell_runtime, &sell_program)
        .map_err(|error| format!("卖点方程运行失败: {error}"))?;

    Ok(StrategyPaperValidationTemplateValidationData {
        normalized_buy_expression,
        normalized_sell_expression,
        buy_warmup_need,
        sell_warmup_need,
        warmup_need: buy_warmup_need.max(sell_warmup_need),
        message: "买点/卖点方程可用于策略模拟盘验证".to_string(),
    })
}

fn build_template_validation_runtime(warmup_need: usize, include_sell_fields: bool) -> Runtime {
    let len = (warmup_need + 2).max(8);
    let mut vars = HashMap::with_capacity(PAPER_VALIDATION_INPUT_KEYS.len() + 10);

    for key in PAPER_VALIDATION_INPUT_KEYS {
        let series = (0..len)
            .map(|index| Some(index as f64 + 1.0))
            .collect::<Vec<_>>();
        vars.insert(key.to_string(), Value::NumSeries(series));
    }

    let rank_series = (0..len)
        .map(|index| Some((index + 1) as f64))
        .collect::<Vec<_>>();
    vars.insert("RANK".to_string(), Value::NumSeries(rank_series.clone()));
    let score_series = (0..len)
        .map(|index| Some(100.0 - index as f64))
        .collect::<Vec<_>>();
    vars.insert("SCORE".to_string(), Value::NumSeries(score_series));
    vars.insert("S_RANK".to_string(), Value::NumSeries(rank_series.clone()));
    vars.insert(
        "ZHANG".to_string(),
        Value::NumSeries(vec![Some(0.095); len]),
    );
    vars.insert(
        "TOTAL_MV_YI".to_string(),
        Value::NumSeries(vec![Some(100.0); len]),
    );
    for key in cyq_chen_runtime_key_names() {
        vars.insert(key.to_string(), Value::NumSeries(vec![Some(1.0); len]));
    }

    if include_sell_fields {
        let time_series = (0..len).map(|index| Some(index as f64)).collect::<Vec<_>>();
        let rateo_series = (0..len)
            .map(|index| Some(index as f64 - 2.0))
            .collect::<Vec<_>>();
        let rateh_series = (0..len)
            .map(|index| Some(index as f64 + 1.0))
            .collect::<Vec<_>>();
        vars.insert("TIME".to_string(), Value::NumSeries(time_series.clone()));
        vars.insert("time".to_string(), Value::NumSeries(time_series));
        vars.insert("RATEO".to_string(), Value::NumSeries(rateo_series.clone()));
        vars.insert("rateo".to_string(), Value::NumSeries(rateo_series));
        vars.insert("RATEH".to_string(), Value::NumSeries(rateh_series.clone()));
        vars.insert("rateh".to_string(), Value::NumSeries(rateh_series));
    }

    Runtime { vars }
}

#[allow(clippy::too_many_arguments)]
fn simulate_portfolio_trade_rows(
    stocks: &[PreparedPaperStock],
    trade_date_options: &[String],
    sell_program: &Stmts,
    eligibility: &PaperTradeEligibility,
    start_date: &str,
    end_date: &str,
    buy_price_basis: BuyPriceBasis,
    slippage_pct: f64,
    max_position_count: usize,
    buy_selection_mode: BuySelectionMode,
) -> Result<Vec<StrategyPaperValidationTradeRow>, String> {
    let global_trade_dates = trade_date_options
        .iter()
        .filter(|trade_date| trade_date.as_str() >= start_date && trade_date.as_str() <= end_date)
        .collect::<Vec<_>>();
    let mut pending_candidates: BTreeMap<String, Vec<PaperBuyCandidate>> = BTreeMap::new();
    let mut open_positions: Vec<PortfolioOpenPosition> = Vec::new();
    let mut trades = Vec::new();
    let mut rng = StdRng::seed_from_u64(0x4c48_5056_2026_0509);

    let execute_entries =
        |trade_date: &String,
         open_positions: &mut Vec<PortfolioOpenPosition>,
         pending_candidates: &mut std::collections::BTreeMap<String, Vec<PaperBuyCandidate>>,
         rng: &mut StdRng|
         -> Result<(), String> {
            let Some(mut due_candidates) = pending_candidates.remove(trade_date.as_str()) else {
                return Ok(());
            };
            (|candidates: &mut [PaperBuyCandidate],
              buy_selection_mode: BuySelectionMode,
              rng: &mut StdRng| {
                candidates.sort_by(|left, right| {
                    left.buy_date
                        .cmp(&right.buy_date)
                        .then_with(|| left.signal_date.cmp(&right.signal_date))
                        .then_with(|| left.ts_code.cmp(&right.ts_code))
                });

                match buy_selection_mode {
                    BuySelectionMode::RankTop => candidates.sort_by(|left, right| {
                        match (left.buy_rank, right.buy_rank) {
                            (Some(left_rank), Some(right_rank)) => left_rank.cmp(&right_rank),
                            (Some(_), None) => std::cmp::Ordering::Less,
                            (None, Some(_)) => std::cmp::Ordering::Greater,
                            (None, None) => std::cmp::Ordering::Equal,
                        }
                        .then_with(|| left.signal_date.cmp(&right.signal_date))
                        .then_with(|| left.ts_code.cmp(&right.ts_code))
                    }),
                    BuySelectionMode::Random => {
                        if candidates.len() > 1 {
                            for index in (1..candidates.len()).rev() {
                                let swap_index = rng.random_range(0..=index);
                                candidates.swap(index, swap_index);
                            }
                        }
                    }
                }
            })(&mut due_candidates, buy_selection_mode, rng);

            let mut held_ts_codes = open_positions
                .iter()
                .map(|item| stocks[item.stock_index].ts_code.as_str())
                .collect::<HashSet<_>>();
            let mut available_slots = if max_position_count == 0 {
                usize::MAX
            } else {
                max_position_count.saturating_sub(open_positions.len())
            };
            if available_slots == 0 {
                return Ok(());
            }

            for candidate in due_candidates {
                if available_slots == 0 {
                    break;
                }
                if held_ts_codes.contains(candidate.ts_code.as_str()) {
                    continue;
                }

                let stock = &stocks[candidate.stock_index];
                let sell_runtime = init_sell_runtime(
                    &stock.base_runtime,
                    stock.trade_dates.len(),
                    &stock.open_series,
                    &stock.high_series,
                    candidate.buy_index,
                    candidate.buy_cost_price,
                )?;
                open_positions.push(PortfolioOpenPosition {
                    stock_index: candidate.stock_index,
                    position: OpenPosition {
                        buy_date: candidate.buy_date,
                        buy_index: candidate.buy_index,
                        buy_rank: candidate.buy_rank,
                        buy_basis_price: candidate.buy_basis_price,
                        buy_cost_price: candidate.buy_cost_price,
                        last_sell_runtime_index: candidate.buy_index,
                        pending_sell: false,
                        sell_runtime,
                    },
                });
                held_ts_codes.insert(stock.ts_code.as_str());
                available_slots = available_slots.saturating_sub(1);
            }
            Ok(())
        };
    for trade_date in global_trade_dates {
        if matches!(buy_price_basis, BuyPriceBasis::NextOpen) {
            execute_entries(
                trade_date,
                &mut open_positions,
                &mut pending_candidates,
                &mut rng,
            )?;
        }
        (|stocks: &[PreparedPaperStock],
          sell_program: &Stmts,
          trade_date: &str,
          open_positions: &mut Vec<PortfolioOpenPosition>,
          trades: &mut Vec<StrategyPaperValidationTradeRow>,
          buy_price_basis: BuyPriceBasis|
         -> Result<(), String> {
            let mut remaining_positions = Vec::with_capacity(open_positions.len());

            for mut item in open_positions.drain(..) {
                let stock = &stocks[item.stock_index];
                let Ok(scan_index) = stock
                    .trade_dates
                    .binary_search_by(|value| value.as_str().cmp(trade_date))
                else {
                    remaining_positions.push(item);
                    continue;
                };
                if scan_index <= item.position.buy_index {
                    remaining_positions.push(item);
                    continue;
                }

                if item.position.last_sell_runtime_index < scan_index {
                    extend_sell_runtime_series(
                        &mut item.position.sell_runtime,
                        &stock.open_series,
                        &stock.high_series,
                        item.position.buy_index,
                        item.position.buy_cost_price,
                        item.position.last_sell_runtime_index + 1,
                        scan_index,
                    )?;
                    item.position.last_sell_runtime_index = scan_index;
                }

                let sell_hit = if item.position.pending_sell {
                    true
                } else {
                    evaluate_sell_hit(&mut item.position.sell_runtime, sell_program, scan_index)
                        .map_err(|error| format!("{} 卖点方程执行失败: {error}", stock.ts_code))?
                };
                let sell_price = resolve_normal_sell_price(
                    stock.close_series.get(scan_index).copied().flatten(),
                    stock.open_series.get(scan_index).copied().flatten(),
                );
                let pre_close = stock.pre_close_series.get(scan_index).copied().flatten();
                let zhang_pct = stock.zhang_series.get(scan_index).copied().flatten();
                let sell_executable = is_sell_price_executable(sell_price, pre_close, zhang_pct);

                if sell_hit && sell_executable {
                    trades.push((|stock: &PreparedPaperStock,
                                  position: OpenPosition,
                                  sell_index: usize,
                                  buy_price_basis: BuyPriceBasis|
                     -> StrategyPaperValidationTradeRow {
                        let sell_price = resolve_normal_sell_price(
                            stock.close_series.get(sell_index).copied().flatten(),
                            stock.open_series.get(sell_index).copied().flatten(),
                        );
                        StrategyPaperValidationTradeRow {
                            ts_code: stock.ts_code.clone(),
                            name: stock.name.clone(),
                            buy_date: position.buy_date,
                            sell_date: stock.trade_dates.get(sell_index).cloned(),
                            buy_rank: position.buy_rank,
                            hold_days: sell_index.saturating_sub(position.buy_index),
                            buy_price_basis: buy_price_basis.as_str().to_string(),
                            buy_basis_price: Some(position.buy_basis_price),
                            buy_cost_price: Some(position.buy_cost_price),
                            sell_price,
                            open_return_pct: calc_return_pct(
                                stock.open_series.get(sell_index).copied().flatten(),
                                position.buy_cost_price,
                            ),
                            high_return_pct: calc_return_pct(
                                stock.high_series.get(sell_index).copied().flatten(),
                                position.buy_cost_price,
                            ),
                            close_return_pct: calc_return_pct(
                                stock.close_series.get(sell_index).copied().flatten(),
                                position.buy_cost_price,
                            ),
                            realized_return_pct: calc_return_pct(
                                sell_price,
                                position.buy_cost_price,
                            ),
                            daily_holding_close_returns: build_daily_holding_close_returns(
                                &stock.trade_dates,
                                &stock.close_series,
                                position.buy_index,
                                sell_index,
                                position.buy_cost_price,
                            ),
                            status: "closed".to_string(),
                        }
                    })(
                        stock, item.position, scan_index, buy_price_basis
                    ));
                } else {
                    if sell_hit {
                        item.position.pending_sell = true;
                    }
                    remaining_positions.push(item);
                }
            }

            *open_positions = remaining_positions;
            Ok(())
        })(
            stocks,
            sell_program,
            trade_date,
            &mut open_positions,
            &mut trades,
            buy_price_basis,
        )?;

        let held_ts_codes = open_positions
            .iter()
            .map(|item| stocks[item.stock_index].ts_code.as_str())
            .collect::<HashSet<_>>();

        for (stock_index, stock) in stocks.iter().enumerate() {
            if held_ts_codes.contains(stock.ts_code.as_str()) {
                continue;
            }

            let Ok(scan_index) = stock
                .trade_dates
                .binary_search_by(|value| value.as_str().cmp(trade_date))
            else {
                continue;
            };
            if scan_index < stock.keep_from
                || !stock
                    .buy_signal_series
                    .get(scan_index)
                    .copied()
                    .unwrap_or(false)
            {
                continue;
            }

            let buy_index = match buy_price_basis {
                BuyPriceBasis::NextOpen => scan_index + 1,
                BuyPriceBasis::Open | BuyPriceBasis::Close => scan_index,
            };
            let Some(buy_date) = stock.trade_dates.get(buy_index) else {
                continue;
            };
            if buy_date.as_str() > end_date || !eligibility.allows_buy(&stock.ts_code, buy_date) {
                continue;
            }

            let basis_price = match buy_price_basis {
                BuyPriceBasis::Open | BuyPriceBasis::NextOpen => {
                    stock.open_series.get(buy_index).copied().flatten()
                }
                BuyPriceBasis::Close => stock.close_series.get(buy_index).copied().flatten(),
            };
            let Some(basis_price) = normalize_valid_price(basis_price) else {
                continue;
            };
            let pre_close = stock.pre_close_series.get(buy_index).copied().flatten();
            let zhang_pct = stock.zhang_series.get(buy_index).copied().flatten();
            if !is_buy_basis_executable(basis_price, pre_close, zhang_pct) {
                continue;
            }

            let buy_cost_price = basis_price * (1.0 + slippage_pct / 100.0);
            if !buy_cost_price.is_finite() || buy_cost_price <= PRICE_EPS {
                continue;
            }

            pending_candidates
                .entry(buy_date.clone())
                .or_default()
                .push(PaperBuyCandidate {
                    stock_index,
                    ts_code: stock.ts_code.clone(),
                    signal_date: trade_date.clone(),
                    buy_date: buy_date.clone(),
                    buy_index,
                    buy_rank: stock
                        .rank_series
                        .as_ref()
                        .and_then(|series| series.get(scan_index))
                        .copied()
                        .flatten()
                        .map(|value| value.round() as i64),
                    buy_basis_price: basis_price,
                    buy_cost_price,
                });
        }

        if !matches!(buy_price_basis, BuyPriceBasis::NextOpen) {
            execute_entries(
                trade_date,
                &mut open_positions,
                &mut pending_candidates,
                &mut rng,
            )?;
        }
    }

    (|stocks: &[PreparedPaperStock],
      open_positions: Vec<PortfolioOpenPosition>,
      trades: &mut Vec<StrategyPaperValidationTradeRow>,
      buy_price_basis: BuyPriceBasis| {
        for item in open_positions {
            let stock = &stocks[item.stock_index];
            let last_index = stock.trade_dates.len().saturating_sub(1);
            let position = item.position;
            trades.push(StrategyPaperValidationTradeRow {
                ts_code: stock.ts_code.clone(),
                name: stock.name.clone(),
                buy_date: position.buy_date,
                sell_date: None,
                buy_rank: position.buy_rank,
                hold_days: last_index.saturating_sub(position.buy_index),
                buy_price_basis: buy_price_basis.as_str().to_string(),
                buy_basis_price: Some(position.buy_basis_price),
                buy_cost_price: Some(position.buy_cost_price),
                sell_price: None,
                open_return_pct: calc_return_pct(
                    stock.open_series.get(last_index).copied().flatten(),
                    position.buy_cost_price,
                ),
                high_return_pct: calc_return_pct(
                    stock.high_series.get(last_index).copied().flatten(),
                    position.buy_cost_price,
                ),
                close_return_pct: calc_return_pct(
                    stock.close_series.get(last_index).copied().flatten(),
                    position.buy_cost_price,
                ),
                realized_return_pct: calc_return_pct(
                    stock.close_series.get(last_index).copied().flatten(),
                    position.buy_cost_price,
                ),
                daily_holding_close_returns: build_daily_holding_close_returns(
                    &stock.trade_dates,
                    &stock.close_series,
                    position.buy_index,
                    last_index,
                    position.buy_cost_price,
                ),
                status: "open".to_string(),
            });
        }
    })(stocks, open_positions, &mut trades, buy_price_basis);
    Ok(trades)
}

fn evaluate_sell_hit(
    runtime: &mut Runtime,
    sell_program: &Stmts,
    scan_index: usize,
) -> Result<bool, String> {
    let value = runtime
        .eval_program(sell_program)
        .map_err(|error| format!("表达式计算错误: {}", error.msg))?;
    let len = rt_max_len(&runtime);
    let bool_series = Value::as_bool_series(&value, len)
        .map_err(|error| format!("表达式返回值非布尔: {}", error.msg))?;
    Ok(bool_series.get(scan_index).copied().unwrap_or(false))
}

fn init_sell_runtime(
    base_runtime: &Runtime,
    len: usize,
    open_series: &[Option<f64>],
    high_series: &[Option<f64>],
    buy_index: usize,
    buy_cost_price: f64,
) -> Result<Runtime, String> {
    let mut runtime = base_runtime.clone();
    runtime
        .vars
        .insert("TIME".to_string(), Value::NumSeries(vec![None; len]));
    runtime
        .vars
        .insert("time".to_string(), Value::NumSeries(vec![None; len]));
    runtime
        .vars
        .insert("RATEO".to_string(), Value::NumSeries(vec![None; len]));
    runtime
        .vars
        .insert("rateo".to_string(), Value::NumSeries(vec![None; len]));
    runtime
        .vars
        .insert("RATEH".to_string(), Value::NumSeries(vec![None; len]));
    runtime
        .vars
        .insert("rateh".to_string(), Value::NumSeries(vec![None; len]));
    extend_sell_runtime_series(
        &mut runtime,
        open_series,
        high_series,
        buy_index,
        buy_cost_price,
        buy_index,
        buy_index,
    )?;
    Ok(runtime)
}

fn extend_sell_runtime_series(
    runtime: &mut Runtime,
    open_series: &[Option<f64>],
    high_series: &[Option<f64>],
    buy_index: usize,
    buy_cost_price: f64,
    update_from_index: usize,
    scan_index: usize,
) -> Result<(), String> {
    let len = open_series.len().max(high_series.len());
    if buy_index >= len || scan_index >= len {
        return Err("卖点扫描索引越界".to_string());
    }
    let start_index = update_from_index.max(buy_index);
    if start_index > scan_index {
        return Ok(());
    }

    for index in start_index..=scan_index {
        let time_value = Some((index - buy_index) as f64);
        let rateo_value =
            calc_return_pct(open_series.get(index).copied().flatten(), buy_cost_price);
        let rateh_value =
            calc_return_pct(high_series.get(index).copied().flatten(), buy_cost_price);
        set_runtime_num_series_value(runtime, "TIME", index, time_value)?;
        set_runtime_num_series_value(runtime, "time", index, time_value)?;
        set_runtime_num_series_value(runtime, "RATEO", index, rateo_value)?;
        set_runtime_num_series_value(runtime, "rateo", index, rateo_value)?;
        set_runtime_num_series_value(runtime, "RATEH", index, rateh_value)?;
        set_runtime_num_series_value(runtime, "rateh", index, rateh_value)?;
    }
    Ok(())
}

fn is_buy_basis_executable(
    basis_price: f64,
    pre_close: Option<f64>,
    zhang_pct: Option<f64>,
) -> bool {
    (|pre_close: Option<f64>, zhang_pct: Option<f64>| -> Option<f64> {
        let pre_close = normalize_valid_price(pre_close)?;
        let zhang_pct = zhang_pct.filter(|value| value.is_finite() && *value >= 0.0)?;
        let limit_up = pre_close * (1.0 + zhang_pct);
        if limit_up.is_finite() && limit_up > PRICE_EPS {
            Some(limit_up)
        } else {
            None
        }
    })(pre_close, zhang_pct)
    .map(|limit_up| basis_price < limit_up - PRICE_EPS)
    .unwrap_or(true)
}

fn resolve_normal_sell_price(close_price: Option<f64>, open_price: Option<f64>) -> Option<f64> {
    normalize_valid_price(close_price).or_else(|| normalize_valid_price(open_price))
}

fn is_sell_price_executable(
    sell_price: Option<f64>,
    pre_close: Option<f64>,
    zhang_pct: Option<f64>,
) -> bool {
    let Some(sell_price) = sell_price else {
        return false;
    };

    (|pre_close: Option<f64>, zhang_pct: Option<f64>| -> Option<f64> {
        let pre_close = normalize_valid_price(pre_close)?;
        let zhang_pct = zhang_pct.filter(|value| value.is_finite() && *value >= 0.0)?;
        let limit_down = pre_close * (1.0 - zhang_pct);
        if limit_down.is_finite() && limit_down > PRICE_EPS {
            Some(limit_down)
        } else {
            None
        }
    })(pre_close, zhang_pct)
    .map(|limit_down| sell_price > limit_down + PRICE_EPS)
    .unwrap_or(true)
}

fn calc_return_pct(price: Option<f64>, buy_cost_price: f64) -> Option<f64> {
    calc_return_pct_from_base(price, buy_cost_price)
}

fn calc_return_pct_from_base(price: Option<f64>, base_price: f64) -> Option<f64> {
    let price = normalize_valid_price(price)?;
    if !base_price.is_finite() || base_price.abs() < PRICE_EPS {
        return None;
    }
    Some((price / base_price - 1.0) * 100.0)
}

fn build_daily_holding_close_returns(
    trade_dates: &[String],
    close_series: &[Option<f64>],
    buy_index: usize,
    end_index: usize,
    buy_cost_price: f64,
) -> Vec<StrategyPaperValidationDailyHoldingCloseReturn> {
    if buy_index > end_index || end_index >= trade_dates.len() || end_index >= close_series.len() {
        return Vec::new();
    }

    let mut out = Vec::with_capacity(end_index - buy_index + 1);
    for index in buy_index..=end_index {
        let Some(trade_date) = trade_dates.get(index) else {
            return Vec::new();
        };
        let Some(close_return_pct) =
            calc_return_pct(close_series.get(index).copied().flatten(), buy_cost_price)
        else {
            return Vec::new();
        };
        let Some(daily_return_pct) = (if index == buy_index {
            Some(close_return_pct)
        } else {
            match close_series.get(index - 1).copied().flatten() {
                Some(previous_close) => calc_return_pct_from_base(
                    close_series.get(index).copied().flatten(),
                    previous_close,
                ),
                None => None,
            }
        }) else {
            return Vec::new();
        };

        out.push(StrategyPaperValidationDailyHoldingCloseReturn {
            trade_date: trade_date.clone(),
            close_return_pct,
            daily_return_pct,
        });
    }

    out
}

fn normalize_valid_price(price: Option<f64>) -> Option<f64> {
    let value = price?;
    if value.is_finite() && value > PRICE_EPS {
        Some(value)
    } else {
        None
    }
}

fn parse_expression_program(expression: &str, label: &str) -> Result<Stmts, String> {
    let program = parse_shared_expression_program(expression)
        .map_err(|error| format!("{label}解析错误在{}:{}", error.idx, error.msg))?;
    validate_expression_functions(&program).map_err(|error| format!("{label}{error}"))?;
    Ok(program)
}

fn evaluate_program_as_bool_series(
    runtime: &mut Runtime,
    program: &Stmts,
) -> Result<Vec<bool>, String> {
    let value = runtime
        .eval_program(program)
        .map_err(|error| format!("表达式计算错误: {}", error.msg))?;
    let len = rt_max_len(&runtime);
    value
        .into_bool_series(len)
        .map_err(|error| format!("表达式返回值非布尔: {}", error.msg))
}

fn collect_paper_validation_runtime_keys(
    buy_program: &Stmts,
    sell_program: &Stmts,
) -> std::collections::HashSet<String> {
    let cyq_chen_keys = cyq_chen_runtime_key_names();
    let injected_keys = PAPER_VALIDATION_INJECTED_RUNTIME_KEYS
        .iter()
        .copied()
        .chain(cyq_chen_keys)
        .collect::<Vec<_>>();

    collect_runtime_keys_from_expr_programs(
        &[buy_program, sell_program],
        RuntimeKeyCollectOptions {
            always_keys: &(["O", "H", "C", "PRE_CLOSE"]),
            injected_keys: &injected_keys,
            aliases: &PAPER_VALIDATION_RUNTIME_ALIASES,
        },
    )
}

fn load_trade_date_options(source_path: &str) -> Result<Vec<String>, String> {
    let source_db = crate::data::source_db_path(source_path);
    let source_db_str = source_db
        .to_str()
        .ok_or_else(|| "原始库路径不是有效UTF-8".to_string())?;
    let conn =
        crate::data::open_db_readonly(source_db_str).map_err(|e| format!("打开原始库失败: {e}"))?;
    let mut stmt = conn
        .prepare(
            r#"
            SELECT DISTINCT trade_date
            FROM stock_data
            WHERE adj_type = ?
            ORDER BY trade_date ASC
            "#,
        )
        .map_err(|e| format!("预编译交易日查询失败: {e}"))?;
    let mut rows = stmt
        .query(params![DEFAULT_ADJ_TYPE])
        .map_err(|e| format!("读取交易日失败: {e}"))?;

    let mut out = Vec::new();
    while let Some(row) = rows.next().map_err(|e| format!("读取交易日行失败: {e}"))? {
        let trade_date: String = row.get(0).map_err(|e| format!("读取交易日字段失败: {e}"))?;
        out.push(trade_date);
    }
    Ok(out)
}

fn load_index_daily_returns(
    source_path: &str,
    index_ts_code: &str,
    start_date: &str,
    end_date: &str,
) -> Result<Vec<StrategyPaperValidationIndexDailyReturn>, String> {
    let source_db = crate::data::source_db_path(source_path);
    let source_db_str = source_db
        .to_str()
        .ok_or_else(|| "原始库路径不是有效UTF-8".to_string())?;
    let conn =
        crate::data::open_db_readonly(source_db_str).map_err(|e| format!("打开原始库失败: {e}"))?;
    let mut stmt = conn
        .prepare(
            r#"
            SELECT
                trade_date,
                TRY_CAST(pct_chg AS DOUBLE)
            FROM stock_data
            WHERE ts_code = ?
              AND adj_type = 'ind'
              AND trade_date >= ?
              AND trade_date <= ?
            ORDER BY trade_date ASC
            "#,
        )
        .map_err(|e| format!("预编译指数涨跌幅查询失败: {e}"))?;
    let mut rows = stmt
        .query(params![index_ts_code, start_date, end_date])
        .map_err(|e| format!("查询指数涨跌幅失败: {e}"))?;

    let mut out = Vec::new();
    while let Some(row) = rows
        .next()
        .map_err(|e| format!("读取指数涨跌幅行失败: {e}"))?
    {
        let trade_date: String = row.get(0).map_err(|e| format!("读取交易日字段失败: {e}"))?;
        let pct_chg: Option<f64> = row.get(1).map_err(|e| format!("读取pct_chg失败: {e}"))?;

        let Some(pct_chg) = pct_chg.filter(|value| value.is_finite()) else {
            continue;
        };

        out.push(StrategyPaperValidationIndexDailyReturn {
            trade_date,
            pct_chg,
        });
    }

    Ok(out)
}

fn normalize_trade_date_input(
    trade_date_options: &[String],
    input: Option<String>,
    default_value: Option<String>,
    field_name: &str,
    mode: TradeDateResolveMode,
) -> Result<String, String> {
    if trade_date_options.is_empty() {
        return Err("没有可用交易日".to_string());
    }

    let raw = input
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
        .or(default_value)
        .ok_or_else(|| format!("{field_name}不能为空"))?;

    let digits = raw
        .chars()
        .filter(|ch| ch.is_ascii_digit())
        .collect::<String>();
    if digits.len() != 8 {
        return Err(format!("{field_name}格式无效: {raw}"));
    }

    match trade_date_options.binary_search_by(|value| value.as_str().cmp(&digits)) {
        Ok(index) => Ok(trade_date_options[index].clone()),
        Err(index) => match mode {
            TradeDateResolveMode::Start if index < trade_date_options.len() => {
                Ok(trade_date_options[index].clone())
            }
            TradeDateResolveMode::Start => {
                Err(format!("{field_name}晚于交易日历最后一天: {digits}"))
            }
            TradeDateResolveMode::End if index > 0 => Ok(trade_date_options[index - 1].clone()),
            TradeDateResolveMode::End => Err(format!("{field_name}早于交易日历第一天: {digits}")),
        },
    }
}

#[derive(Debug, Clone, Copy, Default)]
struct RankScoreInfo {
    rank: Option<f64>,
    score: Option<f64>,
}

fn load_rank_score_series_map(
    source_path: &str,
    start_date: &str,
    end_date: &str,
) -> HashMap<String, HashMap<String, RankScoreInfo>> {
    let result_db = result_db_path(source_path);
    if !result_db.exists() {
        return HashMap::new();
    }

    let Some(result_db_str) = result_db.to_str() else {
        return HashMap::new();
    };
    let Ok(conn) = Connection::open(result_db_str) else {
        return HashMap::new();
    };
    let Ok(mut stmt) = conn.prepare(
        r#"
        SELECT ts_code, trade_date, rank, total_score
        FROM score_summary
        WHERE trade_date >= ? AND trade_date <= ?
        "#,
    ) else {
        return HashMap::new();
    };
    let Ok(mut rows) = stmt.query(params![start_date, end_date]) else {
        return HashMap::new();
    };

    let mut out: HashMap<String, HashMap<String, RankScoreInfo>> = HashMap::new();
    while let Ok(Some(row)) = rows.next() {
        let Ok(ts_code) = row.get::<_, String>(0) else {
            continue;
        };
        let Ok(trade_date) = row.get::<_, String>(1) else {
            continue;
        };
        let rank = row
            .get::<_, Option<i64>>(2)
            .ok()
            .flatten()
            .map(|value| value as f64);
        let score = row.get::<_, Option<f64>>(3).ok().flatten();
        out.entry(ts_code)
            .or_default()
            .insert(trade_date, RankScoreInfo { rank, score });
    }

    out
}

fn inject_runtime_rank_score_series(
    row_data: &mut crate::data::RowData,
    ts_code: &str,
    rank_score_series_map: &HashMap<String, HashMap<String, RankScoreInfo>>,
) -> Result<(), String> {
    let len = row_data.trade_dates.len();
    let mut rank_series = vec![None; len];
    let mut score_series = vec![None; len];

    if let Some(date_to_values) = rank_score_series_map.get(ts_code) {
        for (index, trade_date) in row_data.trade_dates.iter().enumerate() {
            if let Some(values) = date_to_values.get(trade_date).copied() {
                rank_series[index] = values.rank;
                score_series[index] = values.score;
            }
        }
    }

    row_data.cols.insert("RANK".to_string(), rank_series);
    row_data.cols.insert("SCORE".to_string(), score_series);
    row_data.validate()
}

fn runtime_num_series<'a>(runtime: &'a Runtime, name: &str) -> Result<&'a [Option<f64>], String> {
    match runtime.vars.get(name) {
        Some(Value::NumSeries(series)) => Ok(series.as_slice()),
        Some(Value::SharedNumSeries(series)) => Ok(series.as_slice()),
        Some(_) => Err(format!("{name} 不是数值序列")),
        None => Err(format!("缺少{name}序列")),
    }
}

fn runtime_num_series_optional<'a>(runtime: &'a Runtime, name: &str) -> Option<&'a [Option<f64>]> {
    match runtime.vars.get(name) {
        Some(Value::NumSeries(series)) => Some(series.as_slice()),
        Some(Value::SharedNumSeries(series)) => Some(series.as_slice()),
        _ => None,
    }
}

fn set_runtime_num_series_value(
    runtime: &mut Runtime,
    name: &str,
    index: usize,
    value: Option<f64>,
) -> Result<(), String> {
    let Some(series_value) = runtime.vars.get_mut(name) else {
        return Err(format!("缺少{name}序列"));
    };
    let series = match series_value {
        Value::NumSeries(series) => series,
        Value::SharedNumSeries(series) => std::sync::Arc::make_mut(series),
        _ => return Err(format!("{name} 不是数值序列")),
    };
    let Some(slot) = series.get_mut(index) else {
        return Err(format!("{name} 序列索引越界"));
    };
    *slot = value;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        collections::HashMap,
        fs::{create_dir_all, remove_dir_all},
        path::PathBuf,
        time::{SystemTime, UNIX_EPOCH},
    };

    use duckdb::{Connection, params};

    use crate::{data::RowData, scoring::tools::calc_zhang_pct};

    #[derive(Clone, Copy)]
    struct SampleBar {
        trade_date: &'static str,
        open: f64,
        high: f64,
        low: f64,
        close: f64,
        pre_close: f64,
    }

    fn build_sample_row_data(ts_code: &str, bars: &[SampleBar]) -> RowData {
        let mut cols = HashMap::new();
        let zhang_pct = calc_zhang_pct(ts_code, false);
        let trade_dates = bars
            .iter()
            .map(|bar| bar.trade_date.to_string())
            .collect::<Vec<_>>();
        let open_series = bars.iter().map(|bar| Some(bar.open)).collect::<Vec<_>>();
        let high_series = bars.iter().map(|bar| Some(bar.high)).collect::<Vec<_>>();
        let low_series = bars.iter().map(|bar| Some(bar.low)).collect::<Vec<_>>();
        let close_series = bars.iter().map(|bar| Some(bar.close)).collect::<Vec<_>>();
        let pre_close_series = bars
            .iter()
            .map(|bar| Some(bar.pre_close))
            .collect::<Vec<_>>();
        let change_series = bars
            .iter()
            .map(|bar| Some(bar.close - bar.pre_close))
            .collect::<Vec<_>>();
        let pct_chg_series = bars
            .iter()
            .map(|bar| Some((bar.close / bar.pre_close - 1.0) * 100.0))
            .collect::<Vec<_>>();
        let len = bars.len();

        cols.insert("O".to_string(), open_series);
        cols.insert("H".to_string(), high_series);
        cols.insert("L".to_string(), low_series);
        cols.insert("C".to_string(), close_series);
        cols.insert("V".to_string(), vec![Some(100.0); len]);
        cols.insert("AMOUNT".to_string(), vec![Some(1000.0); len]);
        cols.insert("PRE_CLOSE".to_string(), pre_close_series);
        cols.insert("CHANGE".to_string(), change_series);
        cols.insert("PCT_CHG".to_string(), pct_chg_series);
        cols.insert("TOR".to_string(), vec![Some(1.0); len]);
        cols.insert("ZHANG".to_string(), vec![Some(zhang_pct); len]);

        RowData { trade_dates, cols }
    }

    fn run_runtime_trade_simulation(
        ts_code: &str,
        bars: &[SampleBar],
        buy_expression: &str,
        sell_expression: &str,
        buy_price_basis: BuyPriceBasis,
    ) -> Vec<StrategyPaperValidationTradeRow> {
        let row_data = build_sample_row_data(ts_code, bars);
        row_data
            .validate()
            .expect("sample row data should be valid");
        let trade_dates = row_data.trade_dates.clone();
        let runtime = row_into_rt(row_data).expect("runtime should build");
        let buy_program = parse_expression_program(buy_expression, "买点方程")
            .expect("buy expression should parse");
        let sell_program = parse_expression_program(sell_expression, "卖点方程")
            .expect("sell expression should parse");

        (|ts_code: &str,
          stock_name: Option<&String>,
          trade_dates: &[String],
          base_runtime: &Runtime,
          buy_program: &Stmts,
          sell_program: &Stmts,
          eligibility: &PaperTradeEligibility,
          keep_from: usize,
          buy_price_basis: BuyPriceBasis,
          slippage_pct: f64|
         -> Result<Vec<StrategyPaperValidationTradeRow>, String> {
            let mut buy_runtime = base_runtime.clone();
            let buy_signal_series = evaluate_program_as_bool_series(&mut buy_runtime, buy_program)
                .map_err(|error| format!("{ts_code} 买点方程执行失败: {error}"))?;
            let open_series = runtime_num_series(base_runtime, "O")
                .map_err(|error| format!("{ts_code} {error}"))?;
            let high_series = runtime_num_series(base_runtime, "H")
                .map_err(|error| format!("{ts_code} {error}"))?;
            let close_series = runtime_num_series(base_runtime, "C")
                .map_err(|error| format!("{ts_code} {error}"))?;
            let pre_close_series = runtime_num_series(base_runtime, "PRE_CLOSE")
                .map_err(|error| format!("{ts_code} {error}"))?;
            let zhang_series = runtime_num_series(base_runtime, "ZHANG")
                .map_err(|error| format!("{ts_code} {error}"))?;
            let rank_series = runtime_num_series_optional(base_runtime, "RANK");

            let mut open_positions = Vec::new();
            let mut trades = Vec::new();

            for scan_index in keep_from..trade_dates.len() {
                let trade_date = &trade_dates[scan_index];

                if open_positions.is_empty()
                    && buy_signal_series.get(scan_index).copied().unwrap_or(false)
                {
                    let buy_index = match buy_price_basis {
                        BuyPriceBasis::NextOpen => scan_index + 1,
                        BuyPriceBasis::Open | BuyPriceBasis::Close => scan_index,
                    };
                    let Some(buy_date) = trade_dates.get(buy_index) else {
                        continue;
                    };
                    if !eligibility.allows_buy(ts_code, buy_date) {
                        continue;
                    }
                    let basis_price = match buy_price_basis {
                        BuyPriceBasis::Open | BuyPriceBasis::NextOpen => {
                            open_series.get(buy_index).copied().flatten()
                        }
                        BuyPriceBasis::Close => close_series.get(buy_index).copied().flatten(),
                    };
                    if let Some(basis_price) = normalize_valid_price(basis_price) {
                        let pre_close = pre_close_series.get(buy_index).copied().flatten();
                        let zhang_pct = zhang_series.get(buy_index).copied().flatten();
                        if is_buy_basis_executable(basis_price, pre_close, zhang_pct) {
                            let buy_cost_price = basis_price * (1.0 + slippage_pct / 100.0);
                            if buy_cost_price.is_finite() && buy_cost_price > PRICE_EPS {
                                let sell_runtime = init_sell_runtime(
                                    base_runtime,
                                    trade_dates.len(),
                                    open_series,
                                    high_series,
                                    buy_index,
                                    buy_cost_price,
                                )?;
                                open_positions.push(OpenPosition {
                                    buy_date: buy_date.clone(),
                                    buy_index,
                                    buy_rank: rank_series
                                        .and_then(|series| series.get(scan_index))
                                        .copied()
                                        .flatten()
                                        .map(|value| value.round() as i64),
                                    buy_basis_price: basis_price,
                                    buy_cost_price,
                                    last_sell_runtime_index: buy_index,
                                    pending_sell: false,
                                    sell_runtime,
                                });
                            }
                        }
                    }
                }

                if open_positions.is_empty() {
                    continue;
                }

                let mut remaining_positions = Vec::with_capacity(open_positions.len());
                for mut position in open_positions.drain(..) {
                    if scan_index < position.buy_index {
                        remaining_positions.push(position);
                        continue;
                    }

                    if position.last_sell_runtime_index < scan_index {
                        extend_sell_runtime_series(
                            &mut position.sell_runtime,
                            open_series,
                            high_series,
                            position.buy_index,
                            position.buy_cost_price,
                            position.last_sell_runtime_index + 1,
                            scan_index,
                        )?;
                        position.last_sell_runtime_index = scan_index;
                    }

                    let sell_hit = if position.pending_sell {
                        true
                    } else {
                        evaluate_sell_hit(&mut position.sell_runtime, sell_program, scan_index)
                            .map_err(|error| format!("{ts_code} 卖点方程执行失败: {error}"))?
                    };
                    let sell_price = resolve_normal_sell_price(
                        close_series.get(scan_index).copied().flatten(),
                        open_series.get(scan_index).copied().flatten(),
                    );
                    let pre_close = pre_close_series.get(scan_index).copied().flatten();
                    let zhang_pct = zhang_series.get(scan_index).copied().flatten();
                    let sell_executable =
                        is_sell_price_executable(sell_price, pre_close, zhang_pct);

                    if sell_hit && sell_executable {
                        let open_return_pct = calc_return_pct(
                            open_series.get(scan_index).copied().flatten(),
                            position.buy_cost_price,
                        );
                        let high_return_pct = calc_return_pct(
                            high_series.get(scan_index).copied().flatten(),
                            position.buy_cost_price,
                        );
                        let close_return_pct = calc_return_pct(
                            close_series.get(scan_index).copied().flatten(),
                            position.buy_cost_price,
                        );
                        let daily_holding_close_returns = build_daily_holding_close_returns(
                            trade_dates,
                            close_series,
                            position.buy_index,
                            scan_index,
                            position.buy_cost_price,
                        );

                        trades.push(StrategyPaperValidationTradeRow {
                            ts_code: ts_code.to_string(),
                            name: stock_name.cloned(),
                            buy_date: position.buy_date,
                            sell_date: Some(trade_date.clone()),
                            buy_rank: position.buy_rank,
                            hold_days: scan_index.saturating_sub(position.buy_index),
                            buy_price_basis: buy_price_basis.as_str().to_string(),
                            buy_basis_price: Some(position.buy_basis_price),
                            buy_cost_price: Some(position.buy_cost_price),
                            sell_price,
                            open_return_pct,
                            high_return_pct,
                            close_return_pct,
                            realized_return_pct: calc_return_pct(
                                sell_price,
                                position.buy_cost_price,
                            ),
                            daily_holding_close_returns,
                            status: "closed".to_string(),
                        });
                    } else {
                        if sell_hit {
                            position.pending_sell = true;
                        }
                        remaining_positions.push(position);
                    }
                }
                open_positions = remaining_positions;
            }

            let last_index = trade_dates.len().saturating_sub(1);
            for position in open_positions {
                let daily_holding_close_returns = build_daily_holding_close_returns(
                    trade_dates,
                    close_series,
                    position.buy_index,
                    last_index,
                    position.buy_cost_price,
                );
                trades.push(StrategyPaperValidationTradeRow {
                    ts_code: ts_code.to_string(),
                    name: stock_name.cloned(),
                    buy_date: position.buy_date,
                    sell_date: None,
                    buy_rank: position.buy_rank,
                    hold_days: last_index.saturating_sub(position.buy_index),
                    buy_price_basis: buy_price_basis.as_str().to_string(),
                    buy_basis_price: Some(position.buy_basis_price),
                    buy_cost_price: Some(position.buy_cost_price),
                    sell_price: None,
                    open_return_pct: calc_return_pct(
                        open_series.get(last_index).copied().flatten(),
                        position.buy_cost_price,
                    ),
                    high_return_pct: calc_return_pct(
                        high_series.get(last_index).copied().flatten(),
                        position.buy_cost_price,
                    ),
                    close_return_pct: calc_return_pct(
                        close_series.get(last_index).copied().flatten(),
                        position.buy_cost_price,
                    ),
                    realized_return_pct: calc_return_pct(
                        close_series.get(last_index).copied().flatten(),
                        position.buy_cost_price,
                    ),
                    daily_holding_close_returns,
                    status: "open".to_string(),
                });
            }

            Ok(trades)
        })(
            ts_code,
            None,
            &trade_dates,
            &runtime,
            &buy_program,
            &sell_program,
            &PaperTradeEligibility::default(),
            0,
            buy_price_basis,
            0.0,
        )
        .expect("simulation should succeed")
    }

    fn build_prepared_portfolio_stock(
        ts_code: &str,
        bars: &[SampleBar],
        buy_expression: &str,
        rank: i64,
    ) -> PreparedPaperStock {
        let mut row_data = build_sample_row_data(ts_code, bars);
        row_data
            .cols
            .insert("RANK".to_string(), vec![Some(rank as f64); bars.len()]);
        row_data
            .validate()
            .expect("sample row data should be valid");
        let trade_dates = row_data.trade_dates.clone();
        let base_runtime = row_into_rt(row_data).expect("runtime should build");
        let buy_program = parse_expression_program(buy_expression, "买点方程")
            .expect("buy expression should parse");
        let mut buy_runtime = base_runtime.clone();
        let buy_signal_series = evaluate_program_as_bool_series(&mut buy_runtime, &buy_program)
            .expect("buy expression should evaluate");

        PreparedPaperStock {
            ts_code: ts_code.to_string(),
            name: None,
            trade_dates,
            open_series: runtime_num_series(&base_runtime, "O").unwrap().to_vec(),
            high_series: runtime_num_series(&base_runtime, "H").unwrap().to_vec(),
            close_series: runtime_num_series(&base_runtime, "C").unwrap().to_vec(),
            pre_close_series: runtime_num_series(&base_runtime, "PRE_CLOSE")
                .unwrap()
                .to_vec(),
            zhang_series: runtime_num_series(&base_runtime, "ZHANG").unwrap().to_vec(),
            rank_series: runtime_num_series_optional(&base_runtime, "RANK")
                .map(|series| series.to_vec()),
            base_runtime,
            buy_signal_series,
            keep_from: 0,
        }
    }

    fn temp_source_dir() -> PathBuf {
        let unique = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock")
            .as_nanos();
        std::env::temp_dir().join(format!("lianghua_strategy_paper_validation_{unique}"))
    }

    fn prepare_source_db(source_dir: &str) -> Connection {
        create_dir_all(source_dir).expect("create source dir");
        let db_path = crate::data::source_db_path(source_dir);
        let conn = Connection::open(db_path).expect("open source db");
        conn.execute(
            r#"
            CREATE TABLE stock_data (
                ts_code VARCHAR,
                trade_date VARCHAR,
                adj_type VARCHAR,
                pct_chg DOUBLE
            )
            "#,
            [],
        )
        .expect("create stock_data");
        conn
    }

    #[test]
    fn start_date_input_snaps_to_next_trade_date() {
        let trade_dates = vec![
            "20240102".to_string(),
            "20240103".to_string(),
            "20240105".to_string(),
        ];

        let resolved = normalize_trade_date_input(
            &trade_dates,
            Some("2024-01-04".to_string()),
            None,
            "开始日期",
            TradeDateResolveMode::Start,
        )
        .unwrap();

        assert_eq!(resolved, "20240105");
    }

    #[test]
    fn end_date_input_snaps_to_previous_trade_date() {
        let trade_dates = vec![
            "20240102".to_string(),
            "20240103".to_string(),
            "20240105".to_string(),
        ];

        let resolved = normalize_trade_date_input(
            &trade_dates,
            Some("2024-01-04".to_string()),
            None,
            "结束日期",
            TradeDateResolveMode::End,
        )
        .unwrap();

        assert_eq!(resolved, "20240103");
    }

    #[test]
    fn limit_up_buy_basis_blocks_trade_entry() {
        let trades = run_runtime_trade_simulation(
            "000001.SZ",
            &[SampleBar {
                trade_date: "20240102",
                open: 10.0,
                high: 10.95,
                low: 10.0,
                close: 10.95,
                pre_close: 10.0,
            }],
            "C > 0",
            "TIME > 10",
            BuyPriceBasis::Close,
        );

        assert!(trades.is_empty());
    }

    #[test]
    fn limit_down_sell_latches_until_first_later_executable_day() {
        let trades = run_runtime_trade_simulation(
            "000001.SZ",
            &[
                SampleBar {
                    trade_date: "20240102",
                    open: 10.0,
                    high: 10.1,
                    low: 9.9,
                    close: 10.0,
                    pre_close: 10.0,
                },
                SampleBar {
                    trade_date: "20240103",
                    open: 9.5,
                    high: 9.5,
                    low: 9.05,
                    close: 9.05,
                    pre_close: 10.0,
                },
                SampleBar {
                    trade_date: "20240104",
                    open: 9.15,
                    high: 9.25,
                    low: 9.1,
                    close: 9.2,
                    pre_close: 9.05,
                },
            ],
            "C > 0",
            "TIME == 1",
            BuyPriceBasis::Open,
        );

        assert_eq!(trades.len(), 1);
        let trade = &trades[0];
        assert_eq!(trade.status, "closed");
        assert_eq!(trade.buy_date, "20240102");
        assert_eq!(trade.sell_date.as_deref(), Some("20240104"));
        assert_eq!(trade.hold_days, 2);
        assert_eq!(trade.sell_price, Some(9.2));
        assert_eq!(trade.realized_return_pct, Some(-8.000000000000007));
        assert_eq!(
            trade
                .daily_holding_close_returns
                .iter()
                .map(|item| item.trade_date.as_str())
                .collect::<Vec<_>>(),
            vec!["20240102", "20240103", "20240104"]
        );
        assert!((trade.daily_holding_close_returns[0].close_return_pct - 0.0).abs() < 1e-9);
        assert!((trade.daily_holding_close_returns[1].close_return_pct + 9.5).abs() < 1e-9);
        assert!((trade.daily_holding_close_returns[2].close_return_pct + 8.0).abs() < 1e-9);
        assert!((trade.daily_holding_close_returns[0].daily_return_pct - 0.0).abs() < 1e-9);
        assert!((trade.daily_holding_close_returns[1].daily_return_pct + 9.5).abs() < 1e-9);
        assert!(
            (trade.daily_holding_close_returns[2].daily_return_pct - 1.6574585635359114).abs()
                < 1e-9
        );
    }

    #[test]
    fn next_open_buy_aligns_buy_date_price_and_time() {
        let trades = run_runtime_trade_simulation(
            "000001.SZ",
            &[
                SampleBar {
                    trade_date: "20240102",
                    open: 10.0,
                    high: 10.2,
                    low: 9.9,
                    close: 10.0,
                    pre_close: 9.8,
                },
                SampleBar {
                    trade_date: "20240103",
                    open: 10.9,
                    high: 11.4,
                    low: 10.8,
                    close: 11.2,
                    pre_close: 10.0,
                },
                SampleBar {
                    trade_date: "20240104",
                    open: 11.3,
                    high: 12.4,
                    low: 11.4,
                    close: 12.0,
                    pre_close: 11.2,
                },
            ],
            "C > 0",
            "TIME == 1",
            BuyPriceBasis::NextOpen,
        );

        assert_eq!(trades.len(), 1);
        let trade = &trades[0];
        assert_eq!(trade.status, "closed");
        assert_eq!(trade.buy_date, "20240103");
        assert_eq!(trade.sell_date.as_deref(), Some("20240104"));
        assert_eq!(trade.hold_days, 1);
        assert_eq!(trade.buy_price_basis, "next_open");
        assert_eq!(trade.buy_basis_price, Some(10.9));
        assert_eq!(trade.buy_cost_price, Some(10.9));
        assert_eq!(trade.sell_price, Some(12.0));
        assert!((trade.realized_return_pct.unwrap() - 10.09174311926605).abs() < 1e-9);
        assert_eq!(
            trade
                .daily_holding_close_returns
                .iter()
                .map(|item| item.trade_date.as_str())
                .collect::<Vec<_>>(),
            vec!["20240103", "20240104"]
        );
    }

    #[test]
    fn portfolio_cost_account_keeps_cash_and_charges_both_sides() {
        let root = temp_source_dir();
        let source = root.to_str().unwrap();
        create_dir_all(&root).unwrap();
        std::fs::write(
            root.join("trade_calendar.csv"),
            "cal_date\n20240102\n20240103\n20240104\n",
        )
        .unwrap();
        std::fs::write(
            root.join("stock_list.csv"),
            "ts_code,unused,name\n000001.SZ,,样本\n",
        )
        .unwrap();
        let db = Connection::open(crate::data::source_db_path(source)).unwrap();
        db.execute_batch("CREATE TABLE stock_data(ts_code VARCHAR,trade_date VARCHAR,adj_type VARCHAR,open DOUBLE,high DOUBLE,low DOUBLE,close DOUBLE,vol DOUBLE,amount DOUBLE,pre_close DOUBLE,change DOUBLE,pct_chg DOUBLE,tor DOUBLE); INSERT INTO stock_data VALUES ('000001.SZ','20240102','qfq',10,10.02,9.98,10,1000,10000,10,0,0,1),('000001.SZ','20240103','qfq',10.1,10.12,10.08,10.1,1000,10000,10,0.1,1,1),('000001.SZ','20240104','qfq',10.2,10.22,10.18,10.2,1000,10000,10.1,0.1,0.99,1)").unwrap();
        drop(db);
        let result = run_strategy_paper_validation(
            source,
            Some("20240102".into()),
            Some("20240104".into()),
            Some(0),
            None,
            None,
            None,
            "next_open".into(),
            Some(0.),
            Some(1),
            Some("random".into()),
            "C > 0".into(),
            "TIME >= 1".into(),
            None,
            Some(PaperAccountSettings {
                initial_capital: 100000.,
                commission_pct: 1.,
                sell_tax_pct: 1.,
                sell_slippage_pct: 1.,
            }),
        )
        .unwrap();
        assert_eq!(result.trades.len(), 1);
        assert_eq!(result.trades[0].sell_date.as_deref(), Some("20240104"));
        let expected = 100000. / (10.1 * 1.01) * 10.2 * 0.99 * 0.98;
        let last = result.account_points.last().unwrap();
        assert!((last.equity - expected).abs() < 1e-6);
        assert!((last.cash - last.equity).abs() < 1e-6);
        assert!(
            result
                .account_points
                .iter()
                .all(|point| point.cash >= -1e-8)
        );
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn portfolio_next_open_cannot_use_a_seat_released_at_that_days_close() {
        let bars = [
            SampleBar {
                trade_date: "20240102",
                open: 10.,
                high: 10.02,
                low: 9.98,
                close: 10.,
                pre_close: 10.,
            },
            SampleBar {
                trade_date: "20240103",
                open: 10.1,
                high: 10.12,
                low: 10.08,
                close: 10.1,
                pre_close: 10.,
            },
            SampleBar {
                trade_date: "20240104",
                open: 10.2,
                high: 10.22,
                low: 10.18,
                close: 10.2,
                pre_close: 10.1,
            },
            SampleBar {
                trade_date: "20240105",
                open: 10.3,
                high: 10.32,
                low: 10.28,
                close: 10.3,
                pre_close: 10.2,
            },
        ];
        let stocks = vec![
            build_prepared_portfolio_stock("000001.SZ", &bars, "C < 10.05", 1),
            build_prepared_portfolio_stock("000002.SZ", &bars, "C > 10.05 AND C < 10.15", 2),
        ];
        let calendar = bars
            .iter()
            .map(|bar| bar.trade_date.to_string())
            .collect::<Vec<_>>();
        let sell = parse_expression_program("TIME >= 1", "卖点").unwrap();
        let rows = simulate_portfolio_trade_rows(
            &stocks,
            &calendar,
            &sell,
            &PaperTradeEligibility::default(),
            "20240102",
            "20240105",
            BuyPriceBasis::NextOpen,
            0.,
            1,
            BuySelectionMode::RankTop,
        )
        .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].ts_code, "000001.SZ");
        assert_eq!(rows[0].buy_date, "20240103");
        assert_eq!(rows[0].sell_date.as_deref(), Some("20240104"));
    }

    #[test]
    fn portfolio_rank_top_respects_position_cap() {
        let bars = [SampleBar {
            trade_date: "20240102",
            open: 10.0,
            high: 10.2,
            low: 9.9,
            close: 10.0,
            pre_close: 9.8,
        }];
        let stocks = vec![
            build_prepared_portfolio_stock("000001.SZ", &bars, "C > 0", 3),
            build_prepared_portfolio_stock("000002.SZ", &bars, "C > 0", 1),
            build_prepared_portfolio_stock("000003.SZ", &bars, "C > 0", 2),
        ];
        let sell_program = parse_expression_program("TIME >= 10", "卖点方程")
            .expect("sell expression should parse");

        let trades = simulate_portfolio_trade_rows(
            &stocks,
            &["20240102".to_string()],
            &sell_program,
            &PaperTradeEligibility::default(),
            "20240102",
            "20240102",
            BuyPriceBasis::Open,
            0.0,
            2,
            BuySelectionMode::RankTop,
        )
        .expect("portfolio simulation should succeed");

        assert_eq!(trades.len(), 2);
        assert_eq!(
            trades
                .iter()
                .map(|trade| (trade.ts_code.as_str(), trade.buy_rank))
                .collect::<Vec<_>>(),
            vec![("000002.SZ", Some(1)), ("000003.SZ", Some(2))]
        );
        assert!(trades.iter().all(|trade| trade.status == "open"));
    }

    #[test]
    fn pending_limit_down_sell_stays_open_when_window_ends() {
        let trades = run_runtime_trade_simulation(
            "000001.SZ",
            &[
                SampleBar {
                    trade_date: "20240102",
                    open: 10.0,
                    high: 10.1,
                    low: 9.9,
                    close: 10.0,
                    pre_close: 10.0,
                },
                SampleBar {
                    trade_date: "20240103",
                    open: 9.5,
                    high: 9.5,
                    low: 9.05,
                    close: 9.05,
                    pre_close: 10.0,
                },
            ],
            "C > 0",
            "TIME == 1",
            BuyPriceBasis::Open,
        );

        assert_eq!(trades.len(), 1);
        let trade = &trades[0];
        assert_eq!(trade.status, "open");
        assert_eq!(trade.sell_date, None);
        assert_eq!(trade.sell_price, None);
        assert!((trade.realized_return_pct.unwrap() + 9.5).abs() < 1e-9);
        assert_eq!(trade.hold_days, 1);
        assert_eq!(
            trade
                .daily_holding_close_returns
                .iter()
                .map(|item| item.trade_date.as_str())
                .collect::<Vec<_>>(),
            vec!["20240102", "20240103"]
        );
        assert!((trade.daily_holding_close_returns[0].close_return_pct - 0.0).abs() < 1e-9);
        assert!((trade.daily_holding_close_returns[1].close_return_pct + 9.5).abs() < 1e-9);
        assert!((trade.daily_holding_close_returns[0].daily_return_pct - 0.0).abs() < 1e-9);
        assert!((trade.daily_holding_close_returns[1].daily_return_pct + 9.5).abs() < 1e-9);
    }

    #[test]
    fn daily_holding_close_returns_is_empty_when_any_close_point_is_missing() {
        let series = build_daily_holding_close_returns(
            &[
                "20240102".to_string(),
                "20240103".to_string(),
                "20240104".to_string(),
            ],
            &[Some(10.0), None, Some(10.5)],
            0,
            2,
            10.0,
        );

        assert!(series.is_empty());
    }

    #[test]
    fn load_index_daily_returns_returns_sorted_ind_series() {
        let source_dir = temp_source_dir();
        let source_dir_str = source_dir.to_str().expect("utf8 source dir");
        let conn = prepare_source_db(source_dir_str);

        conn.execute(
            "INSERT INTO stock_data (ts_code, trade_date, adj_type, pct_chg) VALUES (?, ?, ?, ?)",
            params!["000001.SH", "20240103", "ind", 1.5_f64],
        )
        .expect("insert first index row");
        conn.execute(
            "INSERT INTO stock_data (ts_code, trade_date, adj_type, pct_chg) VALUES (?, ?, ?, ?)",
            params!["000001.SH", "20240102", "ind", 0.5_f64],
        )
        .expect("insert second index row");
        conn.execute(
            "INSERT INTO stock_data (ts_code, trade_date, adj_type, pct_chg) VALUES (?, ?, ?, ?)",
            params!["000001.SH", "20240102", "qfq", 99.0_f64],
        )
        .expect("insert non-index row");

        let series = load_index_daily_returns(source_dir_str, "000001.SH", "20240101", "20240131")
            .expect("load index series");

        assert_eq!(
            series
                .iter()
                .map(|item| (item.trade_date.as_str(), item.pct_chg))
                .collect::<Vec<_>>(),
            vec![("20240102", 0.5_f64), ("20240103", 1.5_f64)]
        );

        drop(conn);
        remove_dir_all(&source_dir).expect("cleanup temp dir");
    }

    #[test]
    fn load_index_daily_returns_returns_empty_when_missing() {
        let source_dir = temp_source_dir();
        let source_dir_str = source_dir.to_str().expect("utf8 source dir");
        let conn = prepare_source_db(source_dir_str);

        let series = load_index_daily_returns(source_dir_str, "000001.SH", "20240101", "20240131")
            .expect("load empty index series");

        assert!(series.is_empty());

        drop(conn);
        remove_dir_all(&source_dir).expect("cleanup temp dir");
    }

    #[test]
    fn template_validation_only_injects_uppercase_rank() {
        validate_strategy_paper_validation_template_expressions(
            "RANK <= 100 AND CYQ_TPR >= 0".to_string(),
            "TIME >= 1".to_string(),
        )
        .expect("uppercase RANK should validate");

        let error = validate_strategy_paper_validation_template_expressions(
            "rank <= 100".to_string(),
            "TIME >= 1".to_string(),
        )
        .expect_err("lowercase rank should not be injected");
        assert!(error.contains("变量不存在:rank"));
    }

    #[test]
    fn runtime_key_collection_skips_injected_validation_fields() {
        let buy_program = parse_expression_program(
            "M := MA(C, 5); M > REF(C, 1) AND RANK <= 100 AND SCORE > 0 AND TOTAL_MV_YI > 20 AND CYQ_TPR > 0.6",
            "买点方程",
        )
        .expect("buy expression should parse");
        let sell_program = parse_expression_program("TIME >= 2 OR RATEH > 3", "卖点方程")
            .expect("sell expression should parse");

        let keys = collect_paper_validation_runtime_keys(&buy_program, &sell_program);

        for required_key in ["O", "H", "C", "PRE_CLOSE"] {
            assert!(keys.contains(required_key), "missing {required_key}");
        }
        assert!(!keys.contains("TOTAL_MV"));
        for injected_key in ["RANK", "SCORE", "TIME", "RATEH", "TOTAL_MV_YI", "CYQ_TPR"] {
            assert!(!keys.contains(injected_key), "unexpected {injected_key}");
        }
        assert!(!keys.contains("V"));
        assert!(!keys.contains("AMOUNT"));
        assert!(expr_program_uses_runtime_key(&buy_program, "RANK"));
        assert!(!expr_program_uses_runtime_key(&sell_program, "RANK"));
    }

    #[test]
    fn rank_usage_detection_ignores_local_assignments() {
        let program =
            parse_expression_program("RANK := 1; RANK > 0", "买点方程").expect("expression parses");

        assert!(!expr_program_uses_runtime_key(&program, "RANK"));
    }
}

#[allow(dead_code)]
fn _load_stock_name_map(source_path: &str) -> Result<HashMap<String, String>, String> {
    let rows = load_stock_list(source_path)?;
    let mut out = HashMap::with_capacity(rows.len());
    for cols in rows {
        let Some(ts_code) = cols.first().map(|value| value.trim()) else {
            continue;
        };
        let Some(name) = cols.get(2).map(|value| value.trim()) else {
            continue;
        };
        if !ts_code.is_empty() && !name.is_empty() {
            out.insert(ts_code.to_string(), name.to_string());
        }
    }
    Ok(out)
}
