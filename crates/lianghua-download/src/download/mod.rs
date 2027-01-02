pub mod cb;
pub mod company;
pub mod dragon_tiger;
pub mod five_day_intraday;
pub mod ind_calc;
pub mod multi_concept;
pub mod runner;
pub mod simulate;

use rayon::prelude::*;
use std::{
    collections::HashMap,
    sync::Mutex,
    time::{Duration, Instant},
};

use serde::{Deserialize, Serialize};

pub use lianghua_model::{
    AdjFactorRow, AdjType, BarFreq, BarRow, CbBasicRow, CbDailyRow, DailyBasicRow,
    DailyBasicSnapshotRow, MoneyflowRow, ProBarRow, StockBasicRow, StockListRow, TopInstRow,
    TopListRow, TradeCalRow,
};

use crate::data::download_data::{write_stock_list_csv, write_trade_calendar_csv};
use crate::download::ind_calc::{
    IndsCache, cache_ind_build, calc_one_stock_inds, calc_one_stock_inds_with_cache,
};
use crate::utils::utils::round_f64_to_scale;

pub struct DownloadConfig {
    pub start_date: String,
    pub end_date: String,
    pub adj_type: AdjType,
    pub token: String,
    pub source_dir: String,
    pub stock_list: Vec<String>,
}

#[derive(Serialize)]
struct DailyParams<'a> {
    ts_code: &'a str,
    start_date: &'a str,
    end_date: &'a str,
}

#[derive(Serialize)]
struct TradeDateParams<'a> {
    trade_date: &'a str,
}

#[derive(Serialize)]
struct CbBasicParams<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    exchange: Option<&'a str>,
}

const CB_BASIC_FIELDS: &str = "ts_code,bond_full_name,bond_short_name,cb_type,cb_code,stk_code,stk_short_name,maturity,par,issue_price,issue_size,remain_size,value_date,maturity_date,rate_type,coupon_rate,add_rate,pay_per_year,list_date,delist_date,exchange,conv_start_date,conv_end_date,conv_stop_date,first_conv_price,conv_price,rate_clause,put_clause,call_clause,conv_clause,reset_clause,rating_comp,issue_rating,newest_rating,maturity_call_price";

const CB_DAILY_FIELDS: &str = "ts_code,trade_date,pre_close,open,high,low,close,change,pct_chg,vol,amount,cb_value,bond_value,cb_over_rate,bond_over_rate";

#[derive(Serialize)]
struct StockBasicParams<'a> {
    exchange: &'a str,
    list_status: &'a str,
}

#[derive(Serialize)]
struct DailyBasicTradeDateParams<'a> {
    trade_date: &'a str,
}

#[derive(Serialize)]
struct MoneyflowTradeDateParams<'a> {
    trade_date: &'a str,
}

const MONEYFLOW_FIELDS: &str = "ts_code,trade_date,buy_sm_vol,sell_sm_vol,buy_md_vol,sell_md_vol,buy_lg_vol,sell_lg_vol,buy_elg_vol,sell_elg_vol,net_mf_vol,buy_sm_amount,sell_sm_amount,buy_md_amount,sell_md_amount,buy_lg_amount,sell_lg_amount,buy_elg_amount,sell_elg_amount,net_mf_amount";

#[derive(Debug, Clone)]
pub struct StockListFetchResult {
    pub rows: Vec<StockListRow>,
    pub basic_row_count: usize,
    pub snapshot_row_count: usize,
    pub market_value_row_count: usize,
}

#[derive(Serialize)]
struct TradeCalParams<'a> {
    exchange: &'a str,
    start_date: &'a str,
    end_date: &'a str,
    is_open: &'a str,
}

pub struct TushareClient {
    pub base_url: String,
    pub token: String,
    pub http: reqwest::blocking::Client,
    pub limiter: RateLimiter,
}

pub struct RateLimiter {
    pub min_interval: Duration,
    pub next_allowed_at: Mutex<HashMap<String, Instant>>,
}

impl RateLimiter {
    pub fn new(calls_per_min: usize) -> Result<Self, String> {
        if calls_per_min == 0 {
            return Err("calls_per_min 不能为 0".to_string());
        }

        let interval_ms = 60_000u64 / calls_per_min as u64;

        Ok(Self {
            min_interval: Duration::from_millis(interval_ms.max(1)),
            next_allowed_at: Mutex::new(HashMap::new()),
        })
    }

    pub fn wait(&self, api_name: &str) -> Result<(), String> {
        self.wait_with_interval(api_name, self.min_interval)
    }

    fn wait_with_interval(&self, api_name: &str, min_interval: Duration) -> Result<(), String> {
        let now = Instant::now();
        let sleep_for = {
            let mut next_allowed_at = self
                .next_allowed_at
                .lock()
                .map_err(|_| "限频器锁已中毒".to_string())?;

            let reserved_at = match next_allowed_at.get(api_name).copied() {
                Some(next_at) if next_at > now => next_at,
                _ => now,
            };

            next_allowed_at.insert(api_name.to_string(), reserved_at + min_interval);
            reserved_at.saturating_duration_since(now)
        };

        if !sleep_for.is_zero() {
            lianghua_model::task::wait(sleep_for)?;
        }

        Ok(())
    }
}

#[derive(Serialize, Default)]
struct TushareRequest<'a, T> {
    api_name: &'a str,
    token: &'a str,
    params: T,
    fields: &'a str,
}

#[derive(Deserialize)]
struct TushareEnvelope {
    code: i32,
    msg: Option<String>,
    data: Option<TushareTable>,
}

#[derive(Deserialize)]
pub struct TushareTable {
    pub fields: Vec<String>,
    pub items: Vec<Vec<serde_json::Value>>,
}

#[derive(Debug, Default)]
pub struct DownloadSummary {
    pub success_count: usize,
    pub failed_count: usize,
    pub saved_rows: usize,
    pub concept_performance_rows: usize,
    pub failed_items: Vec<(String, String)>,
    pub recovered_stock_count: usize,
    pub recovered_stock_codes: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct PreparedStockDownload {
    pub ts_code: String,
    pub start_date: String,
    pub end_date: String,
    pub adj_type: AdjType,
    pub rows: Vec<ProBarRow>,
    pub indicators: HashMap<String, Vec<Option<f64>>>,
}

#[derive(Debug, Default)]
pub struct PreparedDownloadBatch {
    pub prepared_items: Vec<PreparedStockDownload>,
    pub failed_items: Vec<(String, String)>,
}

impl PreparedDownloadBatch {
    pub fn summary(&self) -> DownloadSummary {
        DownloadSummary {
            success_count: self.prepared_items.len(),
            failed_count: self.failed_items.len(),
            saved_rows: self.prepared_items.iter().map(|item| item.rows.len()).sum(),
            concept_performance_rows: 0,
            failed_items: self.failed_items.clone(),
            recovered_stock_count: 0,
            recovered_stock_codes: Vec::new(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct DownloadTask {
    pub ts_code: String,
    pub start_date: String,
    pub end_date: String,
    pub list_date: Option<String>,
    pub fetch_start_date: Option<String>,
    pub freq: BarFreq,
    pub adj_type: AdjType,
    pub with_factors: bool,
}

impl TushareClient {
    pub fn new(token: String, calls_per_min: usize) -> Result<Self, String> {
        let http = reqwest::blocking::Client::builder()
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(60))
            .build()
            .map_err(|e| format!("创建HTTP客户端失败: {e}"))?;
        Ok(Self {
            base_url: "https://api.tushare.pro".to_string(),
            token,
            http,
            limiter: RateLimiter::new(calls_per_min)?,
        })
    }

    fn post_table<P: Serialize>(
        &self,
        api_name: &str,
        params: &P,
        fields: &str,
    ) -> Result<TushareTable, String> {
        lianghua_model::task::checkpoint()?;
        if api_name == "stk_holdertrade" {
            self.limiter.wait_with_interval(
                api_name,
                self.limiter.min_interval.max(Duration::from_millis(625)),
            )?;
        } else {
            self.limiter.wait(api_name)?;
        }
        lianghua_model::task::checkpoint()?;

        let json_body = TushareRequest {
            api_name,
            token: &self.token,
            params,
            fields,
        };
        let envelope: TushareEnvelope = self
            .http
            .post(&self.base_url)
            .json(&json_body)
            .send()
            .map_err(|e| format!("请求 {api_name} 失败: {e}"))?
            .error_for_status()
            .map_err(|e| format!("{api_name} 返回 HTTP 错误: {e}"))?
            .json()
            .map_err(|e| format!("解析 {api_name} 响应失败: {e}"))?;

        if envelope.code != 0 {
            return Err(format!(
                "Tushare接口 {} 返回业务错误: code={}, msg={}",
                api_name,
                envelope.code,
                envelope.msg.unwrap_or_default()
            ));
        }

        envelope
            .data
            .ok_or_else(|| format!("Tushare接口 {} 没有返回 data", api_name))
    }

    pub fn fetch_stock_basic_table(
        &self,
        exchange: &str,
        list_status: &str,
    ) -> Result<TushareTable, String> {
        let params = StockBasicParams {
            exchange,
            list_status,
        };

        self.post_table(
            "stock_basic",
            &params,
            "ts_code,symbol,name,area,industry,fullname,enname,cnspell,market,exchange,curr_type,list_status,list_date,delist_date,is_hs,act_name,act_ent_type",
        )
    }

    pub fn fetch_all_stock_basic_rows(&self) -> Result<Vec<StockBasicRow>, String> {
        let mut by_ts_code: HashMap<String, StockBasicRow> = HashMap::new();

        for list_status in ["D", "P", "L"] {
            let table = self.fetch_stock_basic_table("", list_status)?;
            let rows = parse_stock_basic_rows(&table)?;

            for row in rows {
                by_ts_code.insert(row.ts_code.clone(), row);
            }
        }

        let mut rows: Vec<StockBasicRow> = by_ts_code.into_values().collect();
        rows.sort_by(|a, b| a.ts_code.cmp(&b.ts_code));
        Ok(rows)
    }

    pub fn fetch_daily_basic_snapshot_table(
        &self,
        trade_date: &str,
    ) -> Result<TushareTable, String> {
        let params = DailyBasicTradeDateParams { trade_date };

        self.post_table(
            "daily_basic",
            &params,
            "ts_code,trade_date,total_share,float_share,total_mv,circ_mv",
        )
    }

    pub fn fetch_stock_list_rows(&self, trade_date: &str) -> Result<Vec<StockListRow>, String> {
        Ok(self
            .fetch_stock_list_rows_with_snapshot_stats(trade_date)?
            .rows)
    }

    pub fn fetch_stock_list_rows_with_snapshot_stats(
        &self,
        trade_date: &str,
    ) -> Result<StockListFetchResult, String> {
        let basic_rows = self.fetch_all_stock_basic_rows()?;
        let basic_row_count = basic_rows
            .iter()
            .filter(|row| !row.list_status.eq_ignore_ascii_case("D"))
            .count();
        let snap_table = self.fetch_daily_basic_snapshot_table(trade_date)?;
        let snap_rows = parse_daily_basic_snapshot_rows(&snap_table)?;
        let snapshot_row_count = snap_rows.len();
        let market_value_row_count = snap_rows
            .iter()
            .filter(|row| {
                row.trade_date == trade_date
                    && matches!(row.total_mv, Some(value) if value.is_finite() && value > 0.0)
                    && matches!(row.circ_mv, Some(value) if value.is_finite() && value > 0.0)
            })
            .count();
        let snap_map = build_daily_basic_snapshot_map(snap_rows)?;
        let rows = merge_stock_list_rows(basic_rows, &snap_map, trade_date)?;

        Ok(StockListFetchResult {
            rows,
            basic_row_count,
            snapshot_row_count,
            market_value_row_count,
        })
    }

    pub fn download_stock_list_csv(
        &self,
        source_dir: &str,
        trade_date: &str,
    ) -> Result<usize, String> {
        let rows = self.fetch_stock_list_rows(trade_date)?;
        write_stock_list_csv(source_dir, &rows)?;
        Ok(rows.len())
    }

    pub fn fetch_market_daily_bar_count(&self, trade_date: &str) -> Result<usize, String> {
        let table = self.fetch_daily_by_trade_date(trade_date)?;
        Ok(table.items.len())
    }

    pub fn fetch_trade_cal_table(
        &self,
        exchange: &str,
        start_date: &str,
        end_date: &str,
        is_open: &str,
    ) -> Result<TushareTable, String> {
        let params = TradeCalParams {
            exchange,
            start_date,
            end_date,
            is_open,
        };

        self.post_table(
            "trade_cal",
            &params,
            "exchange,cal_date,is_open,pretrade_date",
        )
    }

    fn fetch_open_trade_cal_rows(
        &self,
        start_date: &str,
        end_date: &str,
    ) -> Result<Vec<TradeCalRow>, String> {
        let table = self.fetch_trade_cal_table("", start_date, end_date, "1")?;
        let mut rows = parse_trade_cal_rows(&table)?;
        rows.sort_by(|a, b| a.cal_date.cmp(&b.cal_date));
        rows.dedup_by(|a, b| a.cal_date == b.cal_date);
        Ok(rows)
    }

    pub fn download_trade_calendar_csv(
        &self,
        source_dir: &str,
        start_date: &str,
        end_date: &str,
    ) -> Result<usize, String> {
        let rows = self.fetch_open_trade_cal_rows(start_date, end_date)?;
        write_trade_calendar_csv(source_dir, &rows)?;
        Ok(rows.len())
    }

    fn fetch_single_daily_all(
        &self,
        ts_code: &str,
        start_date: &str,
        end_date: &str,
    ) -> Result<TushareTable, String> {
        let params = DailyParams {
            ts_code,
            start_date,
            end_date,
        };

        self.post_table(
            "daily",
            &params,
            "ts_code,trade_date,open,high,low,close,pre_close,change,pct_chg,vol,amount",
        )
    }

    fn fetch_single_index_daily_all(
        &self,
        ts_code: &str,
        start_date: &str,
        end_date: &str,
    ) -> Result<TushareTable, String> {
        let params = DailyParams {
            ts_code,
            start_date,
            end_date,
        };

        self.post_table(
            "index_daily",
            &params,
            "ts_code,trade_date,open,high,low,close,pre_close,change,pct_chg,vol,amount",
        )
    }

    fn fetch_single_adj_factor(
        &self,
        ts_code: &str,
        start_date: &str,
        end_date: &str,
    ) -> Result<TushareTable, String> {
        let params = DailyParams {
            ts_code,
            start_date,
            end_date,
        };

        self.post_table("adj_factor", &params, "ts_code,trade_date,adj_factor")
    }

    fn fetch_single_daily_basic_all(
        &self,
        ts_code: &str,
        start_date: &str,
        end_date: &str,
    ) -> Result<TushareTable, String> {
        let params = DailyParams {
            ts_code,
            start_date,
            end_date,
        };

        self.post_table(
            "daily_basic",
            &params,
            "ts_code,trade_date,turnover_rate,volume_ratio",
        )
    }

    fn fetch_single_moneyflow_all(
        &self,
        ts_code: &str,
        start_date: &str,
        end_date: &str,
    ) -> Result<TushareTable, String> {
        let params = DailyParams {
            ts_code,
            start_date,
            end_date,
        };

        self.post_table("moneyflow", &params, MONEYFLOW_FIELDS)
    }

    fn fetch_single_weekly_all(
        &self,
        ts_code: &str,
        start_date: &str,
        end_date: &str,
    ) -> Result<TushareTable, String> {
        let params = DailyParams {
            ts_code,
            start_date,
            end_date,
        };

        self.post_table(
            "weekly",
            &params,
            "ts_code,trade_date,open,high,low,close,pre_close,change,pct_chg,vol,amount",
        )
    }

    fn fetch_single_monthly_all(
        &self,
        ts_code: &str,
        start_date: &str,
        end_date: &str,
    ) -> Result<TushareTable, String> {
        let params = DailyParams {
            ts_code,
            start_date,
            end_date,
        };

        self.post_table(
            "monthly",
            &params,
            "ts_code,trade_date,open,high,low,close,pre_close,change,pct_chg,vol,amount",
        )
    }

    fn fetch_base_bar_table(
        &self,
        ts_code: &str,
        start_date: &str,
        end_date: &str,
        freq: BarFreq,
    ) -> Result<TushareTable, String> {
        match freq {
            BarFreq::Daily => self.fetch_single_daily_all(ts_code, start_date, end_date),
            BarFreq::Weekly => self.fetch_single_weekly_all(ts_code, start_date, end_date),
            BarFreq::Monthly => self.fetch_single_monthly_all(ts_code, start_date, end_date),
        }
    }

    pub fn fetch_single_pro_bar(
        &self,
        ts_code: &str,
        start_date: &str,
        end_date: &str,
        freq: BarFreq,
        adj_type: AdjType,
        with_factors: bool,
    ) -> Result<Vec<ProBarRow>, String> {
        let bar_table = self.fetch_base_bar_table(ts_code, start_date, end_date, freq)?;
        let bar_rows = parse_bar_rows(&bar_table)?;
        if bar_rows.is_empty() {
            return Ok(Vec::new());
        }

        let mut rows = if with_factors && freq == BarFreq::Daily {
            let basic_table = self.fetch_single_daily_basic_all(ts_code, start_date, end_date)?;
            let basic_rows = parse_daily_basic_rows(&basic_table)?;
            let basic_map = build_single_basic_map(basic_rows)?;
            build_single_basic_with_basiccol(bar_rows, &basic_map)?
        } else {
            build_pro_bar_rows(bar_rows)
        };

        rows.sort_by(|a, b| a.trade_date.cmp(&b.trade_date));
        if with_factors && freq == BarFreq::Daily {
            repair_turnover_rates(&mut rows)?;
        }
        if adj_type != AdjType::Raw {
            let adj_table = self.fetch_single_adj_factor(ts_code, start_date, end_date)?;
            let adj_rows = parse_adj_factor_rows(&adj_table)?;
            let adj_map = build_adj_factor_map(adj_rows)?;
            apply_adj_to_rows(&mut rows, &adj_type, &adj_map)?;
        }

        if freq == BarFreq::Daily {
            let moneyflow_table = self.fetch_single_moneyflow_all(ts_code, start_date, end_date)?;
            let moneyflow_rows = parse_moneyflow_rows(&moneyflow_table)?;
            let moneyflow_map = build_single_moneyflow_map(moneyflow_rows)?;
            attach_single_moneyflow(&mut rows, &moneyflow_map)?;
        }

        normalize_stock_rows_like_pro_bar(&mut rows);

        Ok(rows)
    }

    pub fn fetch_single_index_bar(
        &self,
        ts_code: &str,
        start_date: &str,
        end_date: &str,
    ) -> Result<Vec<ProBarRow>, String> {
        let bar_table = self.fetch_single_index_daily_all(ts_code, start_date, end_date)?;
        let bar_rows = parse_bar_rows(&bar_table)?;
        let mut rows = build_pro_bar_rows(bar_rows);
        rows.sort_by(|a, b| a.trade_date.cmp(&b.trade_date));
        (|rows: &mut [ProBarRow]| {
            for row in rows.iter_mut() {
                row.change = row.close - row.pre_close;
                row.pct_chg = if row.pre_close.abs() < f64::EPSILON {
                    0.0
                } else {
                    row.change / row.pre_close * 100.0
                };
            }
        })(&mut rows);
        Ok(rows)
    }

    pub fn prepare_one_stock_download(
        &self,
        source_dir: String,
        ts_code: String,
        start_date: String,
        end_date: String,
        freq: BarFreq,
        adj_type: AdjType,
        with_factors: bool,
    ) -> Result<PreparedStockDownload, String> {
        let rows = self.fetch_single_pro_bar(
            &ts_code,
            &start_date,
            &end_date,
            freq,
            adj_type,
            with_factors,
        )?;
        let indicators = if rows.is_empty() {
            HashMap::new()
        } else {
            calc_one_stock_inds(&source_dir, &rows)?
        };

        println!("下载完成:{:?}", &ts_code);
        Ok(PreparedStockDownload {
            ts_code: ts_code.to_string(),
            start_date: start_date.to_string(),
            end_date: end_date.to_string(),
            adj_type,
            rows,
            indicators,
        })
    }

    pub fn prepare_one_index_download(
        &self,
        source_dir: String,
        ts_code: String,
        start_date: String,
        end_date: String,
    ) -> Result<PreparedStockDownload, String> {
        let rows = self.fetch_single_index_bar(&ts_code, &start_date, &end_date)?;
        let indicators = if rows.is_empty() {
            HashMap::new()
        } else {
            calc_one_stock_inds(&source_dir, &rows)?
        };

        println!("指数下载完成:{:?}", &ts_code);
        Ok(PreparedStockDownload {
            ts_code,
            start_date,
            end_date,
            adj_type: AdjType::Ind,
            rows,
            indicators,
        })
    }

    fn prepare_one_stock_download_with_cache(
        &self,
        source_dir: &str,
        inds_cache: &[IndsCache],
        ts_code: String,
        start_date: String,
        end_date: String,
        freq: BarFreq,
        adj_type: AdjType,
        with_factors: bool,
    ) -> Result<PreparedStockDownload, String> {
        let rows = self.fetch_single_pro_bar(
            &ts_code,
            &start_date,
            &end_date,
            freq,
            adj_type,
            with_factors,
        )?;
        let indicators = if rows.is_empty() {
            HashMap::new()
        } else {
            calc_one_stock_inds_with_cache(source_dir, inds_cache, &rows)?
        };

        println!("下载完成:{:?}", &ts_code);
        Ok(PreparedStockDownload {
            ts_code,
            start_date,
            end_date,
            adj_type,
            rows,
            indicators,
        })
    }

    pub fn prepare_stock_downloads(
        &self,
        source_dir: &str,
        tasks: &[DownloadTask],
    ) -> PreparedDownloadBatch {
        let inds_cache = match cache_ind_build(source_dir) {
            Ok(cache) => cache,
            Err(err) => {
                return PreparedDownloadBatch {
                    prepared_items: Vec::new(),
                    failed_items: tasks
                        .iter()
                        .map(|task| (task.ts_code.clone(), err.clone()))
                        .collect(),
                };
            }
        };
        let results = tasks
            .par_iter()
            .map(|task| {
                self.prepare_one_stock_download_with_cache(
                    source_dir,
                    &inds_cache,
                    task.ts_code.to_string(),
                    task.fetch_start_date
                        .as_ref()
                        .unwrap_or(&task.start_date)
                        .to_string(),
                    task.end_date.to_string(),
                    task.freq,
                    task.adj_type,
                    task.with_factors,
                )
                .map(|mut prepared| {
                    prepared.start_date = task.start_date.clone();
                    prepared
                })
                .map_err(|err| (task.ts_code.to_string(), err))
            })
            .collect::<Vec<_>>();

        let mut batch = PreparedDownloadBatch::default();
        for result in results {
            match result {
                Ok(prepared) => {
                    batch.prepared_items.push(prepared);
                }
                Err((ts_code, err)) => {
                    batch.failed_items.push((ts_code, err));
                }
            }
        }

        batch
    }

    pub fn prepare_index_downloads(
        &self,
        source_dir: &str,
        ranges: &[(String, String)],
        end_date: &str,
    ) -> PreparedDownloadBatch {
        let inds_cache = match cache_ind_build(source_dir) {
            Ok(cache) => cache,
            Err(err) => {
                return PreparedDownloadBatch {
                    prepared_items: Vec::new(),
                    failed_items: ranges
                        .iter()
                        .map(|(ts_code, _)| (ts_code.clone(), err.clone()))
                        .collect(),
                };
            }
        };
        let results = ranges
            .par_iter()
            .map(|(ts_code, start_date)| {
                let rows = self
                    .fetch_single_index_bar(ts_code, start_date, end_date)
                    .map_err(|err| (ts_code.to_string(), err))?;
                let indicators = if rows.is_empty() {
                    HashMap::new()
                } else {
                    calc_one_stock_inds_with_cache(source_dir, &inds_cache, &rows)
                        .map_err(|err| (ts_code.to_string(), err))?
                };
                println!("指数下载完成:{:?}", ts_code);
                Ok(PreparedStockDownload {
                    ts_code: ts_code.to_string(),
                    start_date: start_date.to_string(),
                    end_date: end_date.to_string(),
                    adj_type: AdjType::Ind,
                    rows,
                    indicators,
                })
            })
            .collect::<Vec<_>>();

        let mut batch = PreparedDownloadBatch::default();
        for result in results {
            match result {
                Ok(prepared) => batch.prepared_items.push(prepared),
                Err((ts_code, err)) => batch.failed_items.push((ts_code, err)),
            }
        }

        batch
    }

    fn fetch_daily_by_trade_date(&self, trade_date: &str) -> Result<TushareTable, String> {
        let params = TradeDateParams { trade_date };

        self.post_table(
            "daily",
            &params,
            "ts_code,trade_date,open,high,low,close,pre_close,change,pct_chg,vol,amount",
        )
    }

    fn fetch_daily_basic_by_trade_date(&self, trade_date: &str) -> Result<TushareTable, String> {
        let params = TradeDateParams { trade_date };

        self.post_table(
            "daily_basic",
            &params,
            "ts_code,trade_date,turnover_rate,volume_ratio",
        )
    }

    pub fn fetch_market_daily(
        &self,
        trade_date: &str,
        with_factors: bool,
    ) -> Result<Vec<ProBarRow>, String> {
        let bar_table = self.fetch_daily_by_trade_date(trade_date)?;
        let bar_rows = parse_bar_rows(&bar_table)?;

        let mut rows = if with_factors {
            let basic_table = self.fetch_daily_basic_by_trade_date(trade_date)?;
            let basic_rows = parse_daily_basic_rows(&basic_table)?;
            let basic_map = build_market_basic_map(basic_rows)?;
            build_market_basic_with_basiccol(bar_rows, &basic_map)?
        } else {
            build_pro_bar_rows(bar_rows)
        };

        let moneyflow_rows = self.fetch_moneyflow_by_trade_date(trade_date)?;
        let moneyflow_map = build_market_moneyflow_map(moneyflow_rows)?;
        attach_market_moneyflow(&mut rows, &moneyflow_map)?;
        normalize_stock_rows_like_pro_bar(&mut rows);
        Ok(rows)
    }

    pub fn fetch_moneyflow_by_trade_date(
        &self,
        trade_date: &str,
    ) -> Result<Vec<MoneyflowRow>, String> {
        let params = MoneyflowTradeDateParams { trade_date };
        let table = self.post_table("moneyflow", &params, MONEYFLOW_FIELDS)?;
        parse_moneyflow_rows(&table)
    }

    pub fn fetch_top_list_by_trade_date(
        &self,
        trade_date: &str,
    ) -> Result<Vec<TopListRow>, String> {
        let params = TradeDateParams { trade_date };
        let table = self.post_table("top_list", &params, "trade_date,ts_code,name,close,pct_change,turnover_rate,amount,l_sell,l_buy,l_amount,net_amount,net_rate,amount_rate,float_values,reason")?;
        parse_top_list_rows(&table)
    }

    pub fn fetch_top_inst_by_trade_date(
        &self,
        trade_date: &str,
    ) -> Result<Vec<TopInstRow>, String> {
        let params = TradeDateParams { trade_date };
        let table = self.post_table(
            "top_inst",
            &params,
            "trade_date,ts_code,exalter,buy,buy_rate,sell,sell_rate,net_buy,side,reason",
        )?;
        parse_top_inst_rows(&table)
    }

    pub fn fetch_cb_basic(&self) -> Result<Vec<CbBasicRow>, String> {
        let table = self.post_table(
            "cb_basic",
            &CbBasicParams { exchange: None },
            CB_BASIC_FIELDS,
        )?;
        let rows = parse_cb_basic_rows(&table)?;
        if rows.len() < 2000 {
            return Ok(rows);
        }
        // 单次触及 2000 条上限时按交易所分批拉取并去重
        let mut merged = HashMap::with_capacity(rows.len() + 500);
        for exchange in ["SSE", "SZSE", "BSE"] {
            let sub_table = self.post_table(
                "cb_basic",
                &CbBasicParams {
                    exchange: Some(exchange),
                },
                CB_BASIC_FIELDS,
            )?;
            for row in parse_cb_basic_rows(&sub_table)? {
                merged.insert(row.ts_code.clone(), row);
            }
        }
        let mut out: Vec<CbBasicRow> = merged.into_values().collect();
        out.sort_by(|a, b| a.ts_code.cmp(&b.ts_code));
        Ok(out)
    }

    pub fn fetch_cb_daily_by_trade_date(
        &self,
        trade_date: &str,
    ) -> Result<Vec<CbDailyRow>, String> {
        let params = TradeDateParams { trade_date };
        let table = self.post_table("cb_daily", &params, CB_DAILY_FIELDS)?;
        parse_cb_daily_rows(&table)
    }
}

impl TushareTable {
    fn field_index(&self, field_name: &str) -> Result<usize, String> {
        self.fields
            .iter()
            .position(|name| name == field_name)
            .ok_or_else(|| format!("Tushare返回缺少字段: {field_name}"))
    }

    fn value_as_string(value: &serde_json::Value, field_name: &str) -> Result<String, String> {
        if value.is_null() {
            return Ok(String::new());
        }
        if let Some(v) = value.as_str() {
            return Ok(v.to_string());
        }
        if let Some(v) = value.as_i64() {
            return Ok(v.to_string());
        }
        if let Some(v) = value.as_u64() {
            return Ok(v.to_string());
        }
        if let Some(v) = value.as_f64() {
            return Ok(v.to_string());
        }
        if let Some(v) = value.as_bool() {
            return Ok(v.to_string());
        }

        Err(format!("{field_name} 不是可转字符串的值"))
    }

    fn value_as_f64(value: &serde_json::Value, field_name: &str) -> Result<f64, String> {
        value
            .as_f64()
            .ok_or_else(|| format!("{field_name} 不是数字"))
    }

    fn value_as_opt_f64(
        value: &serde_json::Value,
        field_name: &str,
    ) -> Result<Option<f64>, String> {
        if value.is_null() {
            return Ok(None);
        }
        if let Some(v) = value.as_f64() {
            return Ok(Some(v));
        }
        if let Some(s) = value.as_str() {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                return Ok(None);
            }
            if let Ok(v) = trimmed.parse::<f64>() {
                return Ok(Some(v));
            }
        }

        Err(format!("{field_name} 不是数字或null"))
    }
}

pub fn parse_cb_basic_rows(table: &TushareTable) -> Result<Vec<CbBasicRow>, String> {
    let idx = |name: &str| table.field_index(name);
    let ts_code_idx = idx("ts_code")?;
    let bond_full_name_idx = idx("bond_full_name")?;
    let bond_short_name_idx = idx("bond_short_name")?;
    let cb_type_idx = idx("cb_type")?;
    let cb_code_idx = idx("cb_code")?;
    let stk_code_idx = idx("stk_code")?;
    let stk_short_name_idx = idx("stk_short_name")?;
    let maturity_idx = idx("maturity")?;
    let par_idx = idx("par")?;
    let issue_price_idx = idx("issue_price")?;
    let issue_size_idx = idx("issue_size")?;
    let remain_size_idx = idx("remain_size")?;
    let value_date_idx = idx("value_date")?;
    let maturity_date_idx = idx("maturity_date")?;
    let rate_type_idx = idx("rate_type")?;
    let coupon_rate_idx = idx("coupon_rate")?;
    let add_rate_idx = idx("add_rate")?;
    let pay_per_year_idx = idx("pay_per_year")?;
    let list_date_idx = idx("list_date")?;
    let delist_date_idx = idx("delist_date")?;
    let exchange_idx = idx("exchange")?;
    let conv_start_date_idx = idx("conv_start_date")?;
    let conv_end_date_idx = idx("conv_end_date")?;
    let conv_stop_date_idx = idx("conv_stop_date")?;
    let first_conv_price_idx = idx("first_conv_price")?;
    let conv_price_idx = idx("conv_price")?;
    let rate_clause_idx = idx("rate_clause")?;
    let put_clause_idx = idx("put_clause")?;
    let call_clause_idx = idx("call_clause")?;
    let conv_clause_idx = idx("conv_clause")?;
    let reset_clause_idx = idx("reset_clause")?;
    let rating_comp_idx = idx("rating_comp")?;
    let issue_rating_idx = idx("issue_rating")?;
    let newest_rating_idx = idx("newest_rating")?;
    let maturity_call_price_idx = idx("maturity_call_price")?;

    let mut rows = Vec::with_capacity(table.items.len());
    for item in &table.items {
        rows.push(CbBasicRow {
            ts_code: TushareTable::value_as_string(&item[ts_code_idx], "ts_code")?,
            bond_full_name: TushareTable::value_as_string(
                &item[bond_full_name_idx],
                "bond_full_name",
            )?,
            bond_short_name: TushareTable::value_as_string(
                &item[bond_short_name_idx],
                "bond_short_name",
            )?,
            cb_type: TushareTable::value_as_string(&item[cb_type_idx], "cb_type")?,
            cb_code: TushareTable::value_as_string(&item[cb_code_idx], "cb_code")?,
            stk_code: TushareTable::value_as_string(&item[stk_code_idx], "stk_code")?,
            stk_short_name: TushareTable::value_as_string(
                &item[stk_short_name_idx],
                "stk_short_name",
            )?,
            maturity: TushareTable::value_as_opt_f64(&item[maturity_idx], "maturity")?,
            par: TushareTable::value_as_opt_f64(&item[par_idx], "par")?,
            issue_price: TushareTable::value_as_opt_f64(&item[issue_price_idx], "issue_price")?,
            issue_size: TushareTable::value_as_opt_f64(&item[issue_size_idx], "issue_size")?,
            remain_size: TushareTable::value_as_opt_f64(&item[remain_size_idx], "remain_size")?,
            value_date: TushareTable::value_as_string(&item[value_date_idx], "value_date")?,
            maturity_date: TushareTable::value_as_string(
                &item[maturity_date_idx],
                "maturity_date",
            )?,
            rate_type: TushareTable::value_as_string(&item[rate_type_idx], "rate_type")?,
            coupon_rate: TushareTable::value_as_opt_f64(&item[coupon_rate_idx], "coupon_rate")?,
            add_rate: TushareTable::value_as_opt_f64(&item[add_rate_idx], "add_rate")?,
            pay_per_year: TushareTable::value_as_opt_f64(&item[pay_per_year_idx], "pay_per_year")?,
            list_date: TushareTable::value_as_string(&item[list_date_idx], "list_date")?,
            delist_date: TushareTable::value_as_string(&item[delist_date_idx], "delist_date")?,
            exchange: TushareTable::value_as_string(&item[exchange_idx], "exchange")?,
            conv_start_date: TushareTable::value_as_string(
                &item[conv_start_date_idx],
                "conv_start_date",
            )?,
            conv_end_date: TushareTable::value_as_string(
                &item[conv_end_date_idx],
                "conv_end_date",
            )?,
            conv_stop_date: TushareTable::value_as_string(
                &item[conv_stop_date_idx],
                "conv_stop_date",
            )?,
            first_conv_price: TushareTable::value_as_opt_f64(
                &item[first_conv_price_idx],
                "first_conv_price",
            )?,
            conv_price: TushareTable::value_as_opt_f64(&item[conv_price_idx], "conv_price")?,
            rate_clause: TushareTable::value_as_string(&item[rate_clause_idx], "rate_clause")?,
            put_clause: TushareTable::value_as_string(&item[put_clause_idx], "put_clause")?,
            call_clause: TushareTable::value_as_string(&item[call_clause_idx], "call_clause")?,
            conv_clause: TushareTable::value_as_string(&item[conv_clause_idx], "conv_clause")?,
            reset_clause: TushareTable::value_as_string(&item[reset_clause_idx], "reset_clause")?,
            rating_comp: TushareTable::value_as_string(&item[rating_comp_idx], "rating_comp")?,
            issue_rating: TushareTable::value_as_string(&item[issue_rating_idx], "issue_rating")?,
            newest_rating: TushareTable::value_as_string(
                &item[newest_rating_idx],
                "newest_rating",
            )?,
            maturity_call_price: TushareTable::value_as_opt_f64(
                &item[maturity_call_price_idx],
                "maturity_call_price",
            )?,
        });
    }
    Ok(rows)
}

pub fn parse_cb_daily_rows(table: &TushareTable) -> Result<Vec<CbDailyRow>, String> {
    let idx = |name: &str| table.field_index(name);
    let ts_code_idx = idx("ts_code")?;
    let trade_date_idx = idx("trade_date")?;
    let pre_close_idx = idx("pre_close")?;
    let open_idx = idx("open")?;
    let high_idx = idx("high")?;
    let low_idx = idx("low")?;
    let close_idx = idx("close")?;
    let change_idx = idx("change")?;
    let pct_chg_idx = idx("pct_chg")?;
    let vol_idx = idx("vol")?;
    let amount_idx = idx("amount")?;
    let cb_value_idx = idx("cb_value")?;
    let bond_value_idx = idx("bond_value")?;
    let cb_over_rate_idx = idx("cb_over_rate")?;
    let bond_over_rate_idx = idx("bond_over_rate")?;

    let mut rows = Vec::with_capacity(table.items.len());
    for item in &table.items {
        rows.push(CbDailyRow {
            ts_code: TushareTable::value_as_string(&item[ts_code_idx], "ts_code")?,
            trade_date: TushareTable::value_as_string(&item[trade_date_idx], "trade_date")?,
            pre_close: TushareTable::value_as_opt_f64(&item[pre_close_idx], "pre_close")?,
            open: TushareTable::value_as_opt_f64(&item[open_idx], "open")?,
            high: TushareTable::value_as_opt_f64(&item[high_idx], "high")?,
            low: TushareTable::value_as_opt_f64(&item[low_idx], "low")?,
            close: TushareTable::value_as_opt_f64(&item[close_idx], "close")?,
            change: TushareTable::value_as_opt_f64(&item[change_idx], "change")?,
            pct_chg: TushareTable::value_as_opt_f64(&item[pct_chg_idx], "pct_chg")?,
            vol: TushareTable::value_as_opt_f64(&item[vol_idx], "vol")?,
            amount: TushareTable::value_as_opt_f64(&item[amount_idx], "amount")?,
            cb_value: TushareTable::value_as_opt_f64(&item[cb_value_idx], "cb_value")?,
            bond_value: TushareTable::value_as_opt_f64(&item[bond_value_idx], "bond_value")?,
            cb_over_rate: TushareTable::value_as_opt_f64(&item[cb_over_rate_idx], "cb_over_rate")?,
            bond_over_rate: TushareTable::value_as_opt_f64(
                &item[bond_over_rate_idx],
                "bond_over_rate",
            )?,
        });
    }
    Ok(rows)
}

pub fn parse_bar_rows(table: &TushareTable) -> Result<Vec<BarRow>, String> {
    let ts_code_idx = table.field_index("ts_code")?;
    let trade_date_idx = table.field_index("trade_date")?;
    let open_idx = table.field_index("open")?;
    let high_idx = table.field_index("high")?;
    let low_idx = table.field_index("low")?;
    let close_idx = table.field_index("close")?;
    let pre_close_idx = table.field_index("pre_close")?;
    let change_idx = table.field_index("change")?;
    let pct_chg_idx = table.field_index("pct_chg")?;
    let vol_idx = table.field_index("vol")?;
    let amount_idx = table.field_index("amount")?;

    let mut rows = Vec::with_capacity(table.items.len());

    for item in &table.items {
        let ts_code = TushareTable::value_as_string(&item[ts_code_idx], "ts_code")?;
        let trade_date = TushareTable::value_as_string(&item[trade_date_idx], "trade_date")?;
        let close = TushareTable::value_as_f64(&item[close_idx], "close")?;
        // 基日占位只有 1000 点收盘，无交易行情；实际日线自次日发布开始。
        // https://www.szse.cn/disclosure/notice/general/t20100531_500454.html
        if ts_code == "399006.SZ"
            && trade_date == "20100531"
            && close == 1000.0
            && [
                open_idx,
                high_idx,
                low_idx,
                pre_close_idx,
                change_idx,
                pct_chg_idx,
                vol_idx,
                amount_idx,
            ]
            .iter()
            .all(|index| item[*index].is_null())
        {
            continue;
        }
        let pre_close = if item[pre_close_idx].is_null() {
            item[change_idx].as_f64().map(|change| close - change)
                .filter(|value| value.is_finite() && *value > 0.0)
                .ok_or_else(|| format!("{ts_code} {trade_date}: pre_close 为 null，无法从 close={} 和 change={} 推算，pct_chg={}", item[close_idx], item[change_idx], item[pct_chg_idx]))?
        } else {
            TushareTable::value_as_f64(&item[pre_close_idx], "pre_close").map_err(|err| {
                format!(
                    "{ts_code} {trade_date}: {err}，上游返回 {}，close={}，change={}，pct_chg={}",
                    item[pre_close_idx], item[close_idx], item[change_idx], item[pct_chg_idx]
                )
            })?
        };
        rows.push(BarRow {
            ts_code,
            trade_date,
            open: TushareTable::value_as_f64(&item[open_idx], "open")?,
            high: TushareTable::value_as_f64(&item[high_idx], "high")?,
            low: TushareTable::value_as_f64(&item[low_idx], "low")?,
            close,
            pre_close,
            change: TushareTable::value_as_f64(&item[change_idx], "change")?,
            pct_chg: TushareTable::value_as_f64(&item[pct_chg_idx], "pct_chg")?,
            vol: TushareTable::value_as_f64(&item[vol_idx], "vol")?,
            amount: TushareTable::value_as_f64(&item[amount_idx], "amount")?,
        });
    }

    Ok(rows)
}

pub fn parse_adj_factor_rows(table: &TushareTable) -> Result<Vec<AdjFactorRow>, String> {
    let ts_code_idx = table.field_index("ts_code")?;
    let trade_date_idx = table.field_index("trade_date")?;
    let adj_factor_idx = table.field_index("adj_factor")?;

    let mut rows = Vec::with_capacity(table.items.len());

    for item in &table.items {
        rows.push(AdjFactorRow {
            ts_code: TushareTable::value_as_string(&item[ts_code_idx], "ts_code")?,
            trade_date: TushareTable::value_as_string(&item[trade_date_idx], "trade_date")?,
            adj_factor: TushareTable::value_as_f64(&item[adj_factor_idx], "adj_factor")?,
        });
    }

    Ok(rows)
}

pub fn parse_moneyflow_rows(table: &TushareTable) -> Result<Vec<MoneyflowRow>, String> {
    let ts_code_idx = table.field_index("ts_code")?;
    let trade_date_idx = table.field_index("trade_date")?;
    let numeric_fields = [
        "buy_sm_vol",
        "sell_sm_vol",
        "buy_md_vol",
        "sell_md_vol",
        "buy_lg_vol",
        "sell_lg_vol",
        "buy_elg_vol",
        "sell_elg_vol",
        "net_mf_vol",
        "buy_sm_amount",
        "sell_sm_amount",
        "buy_md_amount",
        "sell_md_amount",
        "buy_lg_amount",
        "sell_lg_amount",
        "buy_elg_amount",
        "sell_elg_amount",
        "net_mf_amount",
    ];
    let numeric_indexes = numeric_fields
        .iter()
        .map(|field| table.field_index(field))
        .collect::<Result<Vec<_>, _>>()?;
    let mut rows = Vec::with_capacity(table.items.len());

    for item in &table.items {
        if item.len() < table.fields.len() {
            return Err(format!(
                "moneyflow 返回行列数不足: {} < {}",
                item.len(),
                table.fields.len()
            ));
        }
        let mut values = numeric_indexes
            .iter()
            .zip(numeric_fields)
            .map(|(idx, field)| TushareTable::value_as_opt_f64(&item[*idx], field));

        rows.push(MoneyflowRow {
            ts_code: TushareTable::value_as_string(&item[ts_code_idx], "ts_code")?,
            trade_date: TushareTable::value_as_string(&item[trade_date_idx], "trade_date")?,
            b_sm_v: values.next().transpose()?.flatten(),
            s_sm_v: values.next().transpose()?.flatten(),
            b_md_v: values.next().transpose()?.flatten(),
            s_md_v: values.next().transpose()?.flatten(),
            b_lg_v: values.next().transpose()?.flatten(),
            s_lg_v: values.next().transpose()?.flatten(),
            b_elg_v: values.next().transpose()?.flatten(),
            s_elg_v: values.next().transpose()?.flatten(),
            net_mf_v: values.next().transpose()?.flatten(),
            b_sm_a: values.next().transpose()?.flatten(),
            s_sm_a: values.next().transpose()?.flatten(),
            b_md_a: values.next().transpose()?.flatten(),
            s_md_a: values.next().transpose()?.flatten(),
            b_lg_a: values.next().transpose()?.flatten(),
            s_lg_a: values.next().transpose()?.flatten(),
            b_elg_a: values.next().transpose()?.flatten(),
            s_elg_a: values.next().transpose()?.flatten(),
            net_mf_a: values.next().transpose()?.flatten(),
        });
    }

    Ok(rows)
}

pub fn parse_top_list_rows(table: &TushareTable) -> Result<Vec<TopListRow>, String> {
    let trade_date_idx = table.field_index("trade_date")?;
    let ts_code_idx = table.field_index("ts_code")?;
    let name_idx = table.field_index("name")?;
    let close_idx = table.field_index("close")?;
    let pct_change_idx = table.field_index("pct_change")?;
    let turnover_rate_idx = table.field_index("turnover_rate")?;
    let amount_idx = table.field_index("amount")?;
    let l_sell_idx = table.field_index("l_sell")?;
    let l_buy_idx = table.field_index("l_buy")?;
    let l_amount_idx = table.field_index("l_amount")?;
    let net_amount_idx = table.field_index("net_amount")?;
    let net_rate_idx = table.field_index("net_rate")?;
    let amount_rate_idx = table.field_index("amount_rate")?;
    let float_values_idx = table.field_index("float_values")?;
    let reason_idx = table.field_index("reason")?;
    let mut rows = Vec::with_capacity(table.items.len());

    for item in &table.items {
        if item.len() < table.fields.len() {
            return Err(format!(
                "top_list 返回行列数不足: {} < {}",
                item.len(),
                table.fields.len()
            ));
        }
        rows.push(TopListRow {
            trade_date: TushareTable::value_as_string(&item[trade_date_idx], "trade_date")?,
            ts_code: TushareTable::value_as_string(&item[ts_code_idx], "ts_code")?,
            name: TushareTable::value_as_string(&item[name_idx], "name")?,
            close: TushareTable::value_as_opt_f64(&item[close_idx], "close")?,
            pct_change: TushareTable::value_as_opt_f64(&item[pct_change_idx], "pct_change")?,
            turnover_rate: TushareTable::value_as_opt_f64(
                &item[turnover_rate_idx],
                "turnover_rate",
            )?,
            amount: TushareTable::value_as_opt_f64(&item[amount_idx], "amount")?,
            l_sell: TushareTable::value_as_opt_f64(&item[l_sell_idx], "l_sell")?,
            l_buy: TushareTable::value_as_opt_f64(&item[l_buy_idx], "l_buy")?,
            l_amount: TushareTable::value_as_opt_f64(&item[l_amount_idx], "l_amount")?,
            net_amount: TushareTable::value_as_opt_f64(&item[net_amount_idx], "net_amount")?,
            net_rate: TushareTable::value_as_opt_f64(&item[net_rate_idx], "net_rate")?,
            amount_rate: TushareTable::value_as_opt_f64(&item[amount_rate_idx], "amount_rate")?,
            float_values: TushareTable::value_as_opt_f64(&item[float_values_idx], "float_values")?,
            reason: TushareTable::value_as_string(&item[reason_idx], "reason")?,
        });
    }

    Ok(rows)
}

pub fn parse_top_inst_rows(table: &TushareTable) -> Result<Vec<TopInstRow>, String> {
    let trade_date_idx = table.field_index("trade_date")?;
    let ts_code_idx = table.field_index("ts_code")?;
    let exalter_idx = table.field_index("exalter")?;
    let buy_idx = table.field_index("buy")?;
    let buy_rate_idx = table.field_index("buy_rate")?;
    let sell_idx = table.field_index("sell")?;
    let sell_rate_idx = table.field_index("sell_rate")?;
    let net_buy_idx = table.field_index("net_buy")?;
    let side_idx = table.field_index("side")?;
    let reason_idx = table.field_index("reason")?;
    let mut rows = Vec::with_capacity(table.items.len());

    for item in &table.items {
        if item.len() < table.fields.len() {
            return Err(format!(
                "top_inst 返回行列数不足: {} < {}",
                item.len(),
                table.fields.len()
            ));
        }
        rows.push(TopInstRow {
            trade_date: TushareTable::value_as_string(&item[trade_date_idx], "trade_date")?,
            ts_code: TushareTable::value_as_string(&item[ts_code_idx], "ts_code")?,
            exalter: TushareTable::value_as_string(&item[exalter_idx], "exalter")?,
            buy: TushareTable::value_as_opt_f64(&item[buy_idx], "buy")?,
            buy_rate: TushareTable::value_as_opt_f64(&item[buy_rate_idx], "buy_rate")?,
            sell: TushareTable::value_as_opt_f64(&item[sell_idx], "sell")?,
            sell_rate: TushareTable::value_as_opt_f64(&item[sell_rate_idx], "sell_rate")?,
            net_buy: TushareTable::value_as_opt_f64(&item[net_buy_idx], "net_buy")?,
            side: TushareTable::value_as_string(&item[side_idx], "side")?,
            reason: TushareTable::value_as_string(&item[reason_idx], "reason")?,
        });
    }

    Ok(rows)
}

pub fn parse_daily_basic_rows(table: &TushareTable) -> Result<Vec<DailyBasicRow>, String> {
    let ts_code_idx = table.field_index("ts_code")?;
    let trade_date_idx = table.field_index("trade_date")?;
    let turnover_rate_idx = table.field_index("turnover_rate")?;
    let volume_ratio_idx = table.field_index("volume_ratio")?;

    let mut rows = Vec::with_capacity(table.items.len());

    for item in &table.items {
        rows.push(DailyBasicRow {
            ts_code: TushareTable::value_as_string(&item[ts_code_idx], "ts_code")?,
            trade_date: TushareTable::value_as_string(&item[trade_date_idx], "trade_date")?,
            turnover_rate: TushareTable::value_as_opt_f64(
                &item[turnover_rate_idx],
                "turnover_rate",
            )?,
            volume_ratio: TushareTable::value_as_opt_f64(&item[volume_ratio_idx], "volume_ratio")?,
        });
    }

    Ok(rows)
}

pub fn parse_daily_basic_snapshot_rows(
    table: &TushareTable,
) -> Result<Vec<DailyBasicSnapshotRow>, String> {
    let ts_code_idx = table.field_index("ts_code")?;
    let trade_date_idx = table.field_index("trade_date")?;
    let total_share_idx = table.field_index("total_share")?;
    let float_share_idx = table.field_index("float_share")?;
    let total_mv_idx = table.field_index("total_mv")?;
    let circ_mv_idx = table.field_index("circ_mv")?;

    let mut rows = Vec::with_capacity(table.items.len());

    for item in &table.items {
        rows.push(DailyBasicSnapshotRow {
            ts_code: TushareTable::value_as_string(&item[ts_code_idx], "ts_code")?,
            trade_date: TushareTable::value_as_string(&item[trade_date_idx], "trade_date")?,
            total_share: TushareTable::value_as_opt_f64(&item[total_share_idx], "total_share")?,
            float_share: TushareTable::value_as_opt_f64(&item[float_share_idx], "float_share")?,
            total_mv: TushareTable::value_as_opt_f64(&item[total_mv_idx], "total_mv")?,
            circ_mv: TushareTable::value_as_opt_f64(&item[circ_mv_idx], "circ_mv")?,
        });
    }

    Ok(rows)
}

pub fn parse_stock_basic_rows(table: &TushareTable) -> Result<Vec<StockBasicRow>, String> {
    let ts_code_idx = table.field_index("ts_code")?;
    let symbol_idx = table.field_index("symbol")?;
    let name_idx = table.field_index("name")?;
    let area_idx = table.field_index("area")?;
    let industry_idx = table.field_index("industry")?;
    let fullname_idx = table.field_index("fullname")?;
    let enname_idx = table.field_index("enname")?;
    let cnspell_idx = table.field_index("cnspell")?;
    let market_idx = table.field_index("market")?;
    let exchange_idx = table.field_index("exchange")?;
    let curr_type_idx = table.field_index("curr_type")?;
    let list_status_idx = table.field_index("list_status")?;
    let list_date_idx = table.field_index("list_date")?;
    let delist_date_idx = table.field_index("delist_date")?;
    let is_hs_idx = table.field_index("is_hs")?;
    let act_name_idx = table.field_index("act_name")?;
    let act_ent_type_idx = table.field_index("act_ent_type")?;

    let mut rows = Vec::with_capacity(table.items.len());

    for item in &table.items {
        rows.push(StockBasicRow {
            ts_code: TushareTable::value_as_string(&item[ts_code_idx], "ts_code")?,
            symbol: TushareTable::value_as_string(&item[symbol_idx], "symbol")?,
            name: TushareTable::value_as_string(&item[name_idx], "name")?,
            area: TushareTable::value_as_string(&item[area_idx], "area")?,
            industry: TushareTable::value_as_string(&item[industry_idx], "industry")?,
            fullname: TushareTable::value_as_string(&item[fullname_idx], "fullname")?,
            enname: TushareTable::value_as_string(&item[enname_idx], "enname")?,
            cnspell: TushareTable::value_as_string(&item[cnspell_idx], "cnspell")?,
            market: TushareTable::value_as_string(&item[market_idx], "market")?,
            exchange: TushareTable::value_as_string(&item[exchange_idx], "exchange")?,
            curr_type: TushareTable::value_as_string(&item[curr_type_idx], "curr_type")?,
            list_status: TushareTable::value_as_string(&item[list_status_idx], "list_status")?,
            list_date: TushareTable::value_as_string(&item[list_date_idx], "list_date")?,
            delist_date: TushareTable::value_as_string(&item[delist_date_idx], "delist_date")?,
            is_hs: TushareTable::value_as_string(&item[is_hs_idx], "is_hs")?,
            act_name: TushareTable::value_as_string(&item[act_name_idx], "act_name")?,
            act_ent_type: TushareTable::value_as_string(&item[act_ent_type_idx], "act_ent_type")?,
        });
    }

    Ok(rows)
}

pub fn build_daily_basic_snapshot_map(
    rows: Vec<DailyBasicSnapshotRow>,
) -> Result<HashMap<String, DailyBasicSnapshotRow>, String> {
    let mut map = HashMap::with_capacity(rows.len());

    for row in rows {
        if map.contains_key(&row.ts_code) {
            return Err(format!(
                "daily_basic snapshot 出现重复 ts_code: {}",
                row.ts_code
            ));
        }
        map.insert(row.ts_code.clone(), row);
    }

    Ok(map)
}

pub fn merge_stock_list_rows(
    basic_rows: Vec<StockBasicRow>,
    snap_map: &HashMap<String, DailyBasicSnapshotRow>,
    fallback_trade_date: &str,
) -> Result<Vec<StockListRow>, String> {
    let mut out = Vec::with_capacity(basic_rows.len());

    for row in basic_rows {
        let snap = snap_map.get(&row.ts_code);
        let trade_date = snap
            .map(|item| item.trade_date.clone())
            .unwrap_or_else(|| fallback_trade_date.to_string());
        let total_share = snap.and_then(|item| item.total_share);
        let float_share = snap.and_then(|item| item.float_share);
        let total_mv = snap.and_then(|item| item.total_mv);
        let circ_mv = snap.and_then(|item| item.circ_mv);

        out.push(StockListRow {
            ts_code: row.ts_code,
            symbol: row.symbol,
            name: row.name,
            area: row.area,
            industry: row.industry,
            list_date: row.list_date,
            trade_date,
            total_share,
            float_share,
            total_mv,
            circ_mv,
            fullname: row.fullname,
            enname: row.enname,
            cnspell: row.cnspell,
            market: row.market,
            exchange: row.exchange,
            curr_type: row.curr_type,
            list_status: row.list_status,
            delist_date: row.delist_date,
            is_hs: row.is_hs,
            act_name: row.act_name,
            act_ent_type: row.act_ent_type,
        });
    }

    Ok(out)
}

pub fn parse_trade_cal_rows(table: &TushareTable) -> Result<Vec<TradeCalRow>, String> {
    let exchange_idx = table.field_index("exchange")?;
    let cal_date_idx = table.field_index("cal_date")?;
    let is_open_idx = table.field_index("is_open")?;
    let pretrade_date_idx = table.field_index("pretrade_date")?;

    let mut rows = Vec::with_capacity(table.items.len());

    for item in &table.items {
        rows.push(TradeCalRow {
            exchange: TushareTable::value_as_string(&item[exchange_idx], "exchange")?,
            cal_date: TushareTable::value_as_string(&item[cal_date_idx], "cal_date")?,
            is_open: TushareTable::value_as_string(&item[is_open_idx], "is_open")?,
            pretrade_date: TushareTable::value_as_string(
                &item[pretrade_date_idx],
                "pretrade_date",
            )?,
        });
    }

    Ok(rows)
}

pub fn build_single_moneyflow_map(
    rows: Vec<MoneyflowRow>,
) -> Result<HashMap<String, MoneyflowRow>, String> {
    let mut map = HashMap::with_capacity(rows.len());

    for row in rows {
        let trade_date = row.trade_date.clone();
        if map.insert(trade_date.clone(), row).is_some() {
            return Err(format!("moneyflow 出现重复 trade_date: {trade_date}"));
        }
    }

    Ok(map)
}

pub fn attach_single_moneyflow(
    rows: &mut [ProBarRow],
    moneyflow_map: &HashMap<String, MoneyflowRow>,
) -> Result<(), String> {
    for row in rows {
        if let Some(moneyflow) = moneyflow_map.get(&row.trade_date) {
            if moneyflow.ts_code != row.ts_code {
                return Err(format!(
                    "trade_date={} 的 moneyflow ts_code 不匹配: {} != {}",
                    row.trade_date, moneyflow.ts_code, row.ts_code
                ));
            }
            row.moneyflow = Some(moneyflow.clone());
        }
    }

    Ok(())
}

pub fn build_market_moneyflow_map(
    rows: Vec<MoneyflowRow>,
) -> Result<HashMap<String, MoneyflowRow>, String> {
    let mut map = HashMap::with_capacity(rows.len());

    for row in rows {
        let ts_code = row.ts_code.clone();
        if map.insert(ts_code.clone(), row).is_some() {
            return Err(format!("moneyflow 出现重复 ts_code: {ts_code}"));
        }
    }

    Ok(map)
}

pub fn attach_market_moneyflow(
    rows: &mut [ProBarRow],
    moneyflow_map: &HashMap<String, MoneyflowRow>,
) -> Result<(), String> {
    for row in rows {
        if let Some(moneyflow) = moneyflow_map.get(&row.ts_code) {
            if moneyflow.trade_date != row.trade_date {
                return Err(format!(
                    "ts_code={} 的 moneyflow trade_date 不匹配: {} != {}",
                    row.ts_code, moneyflow.trade_date, row.trade_date
                ));
            }
            row.moneyflow = Some(moneyflow.clone());
        }
    }

    Ok(())
}

pub fn build_single_basic_map(
    rows: Vec<DailyBasicRow>,
) -> Result<HashMap<String, DailyBasicRow>, String> {
    let mut map = HashMap::with_capacity(rows.len());

    for row in rows {
        let trade_date = row.trade_date.clone();

        if map.contains_key(&trade_date) {
            return Err(format!("daily_basic 出现重复 trade_date: {trade_date}"));
        }

        map.insert(trade_date, row);
    }

    Ok(map)
}

pub fn build_single_basic_with_basiccol(
    bar_rows: Vec<BarRow>,
    basic_map: &HashMap<String, DailyBasicRow>,
) -> Result<Vec<ProBarRow>, String> {
    let mut out = Vec::with_capacity(bar_rows.len());

    for bar in bar_rows {
        let (turnover_rate, volume_ratio) = match basic_map.get(&bar.trade_date) {
            Some(basic) => {
                if basic.ts_code != bar.ts_code {
                    return Err(format!(
                        "trade_date={} 的 daily_basic ts_code 不匹配: {} != {}",
                        bar.trade_date, basic.ts_code, bar.ts_code
                    ));
                }

                (basic.turnover_rate, basic.volume_ratio)
            }
            None => (None, None),
        };

        out.push(ProBarRow {
            ts_code: bar.ts_code,
            trade_date: bar.trade_date,
            open: bar.open,
            high: bar.high,
            low: bar.low,
            close: bar.close,
            pre_close: bar.pre_close,
            change: bar.change,
            pct_chg: bar.pct_chg,
            vol: bar.vol,
            amount: bar.amount,
            turnover_rate,
            volume_ratio,
            moneyflow: None,
        });
    }

    Ok(out)
}

pub fn build_adj_factor_map(
    rows: Vec<AdjFactorRow>,
) -> Result<HashMap<String, AdjFactorRow>, String> {
    let mut map = HashMap::with_capacity(rows.len());

    for row in rows {
        let trade_date = row.trade_date.clone();

        if map.contains_key(&trade_date) {
            return Err(format!("adj_factor 出现重复 trade_date: {trade_date}"));
        }

        map.insert(trade_date, row);
    }

    Ok(map)
}

pub fn build_pro_bar_rows(bar_rows: Vec<BarRow>) -> Vec<ProBarRow> {
    let mut out = Vec::with_capacity(bar_rows.len());

    for bar in bar_rows {
        out.push(ProBarRow {
            ts_code: bar.ts_code,
            trade_date: bar.trade_date,
            open: bar.open,
            high: bar.high,
            low: bar.low,
            close: bar.close,
            pre_close: bar.pre_close,
            change: bar.change,
            pct_chg: bar.pct_chg,
            vol: bar.vol,
            amount: bar.amount,
            turnover_rate: None,
            volume_ratio: None,
            moneyflow: None,
        });
    }

    out
}

pub fn resolve_qfq_base_factor(
    rows: &[ProBarRow],
    adj_map: &HashMap<String, AdjFactorRow>,
) -> Result<f64, String> {
    let last_row = rows
        .last()
        .ok_or_else(|| "没有可用于前复权的行情数据".to_string())?;

    let factor_row = adj_map
        .get(&last_row.trade_date)
        .ok_or_else(|| format!("缺少前复权基准日期的 adj_factor: {}", last_row.trade_date))?;

    if factor_row.ts_code != last_row.ts_code {
        return Err(format!(
            "前复权基准日 ts_code 不匹配: {} != {}",
            factor_row.ts_code, last_row.ts_code
        ));
    }

    Ok(factor_row.adj_factor)
}

pub fn apply_adj_to_rows(
    rows: &mut [ProBarRow],
    adj_type: &AdjType,
    adj_map: &HashMap<String, AdjFactorRow>,
) -> Result<(), String> {
    let factors = (|rows: &[ProBarRow],
                    adj_map: &HashMap<String, AdjFactorRow>|
     -> Result<Vec<f64>, String> {
        let mut factors = Vec::with_capacity(rows.len());

        for row in rows {
            let factor = adj_map.get(&row.trade_date).map(|v| {
                if v.ts_code != row.ts_code {
                    return Err(format!(
                        "adj_factor ts_code 不匹配: {} != {}",
                        v.ts_code, row.ts_code
                    ));
                }
                Ok(v.adj_factor)
            });

            match factor {
                Some(v) => factors.push(Some(v?)),
                None => factors.push(None),
            }
        }

        for i in (0..factors.len()).rev() {
            if factors[i].is_none() {
                if i + 1 < factors.len() {
                    factors[i] = factors[i + 1];
                }
            }
        }

        let mut out = Vec::with_capacity(factors.len());
        for (idx, factor) in factors.into_iter().enumerate() {
            let Some(factor) = factor else {
                return Err(format!(
                    "无法为 trade_date={} 补齐 adj_factor",
                    rows[idx].trade_date
                ));
            };
            out.push(factor);
        }

        Ok(out)
    })(rows, adj_map)?;

    let qfq_base = match adj_type {
        AdjType::Qfq => Some(
            *factors
                .last()
                .ok_or_else(|| "没有可用于前复权的因子".to_string())?,
        ),
        AdjType::Hfq | AdjType::Raw | AdjType::Ind => None,
    };

    for (row, factor) in rows.iter_mut().zip(factors.into_iter()) {
        let scale = match adj_type {
            AdjType::Raw => 1.0,
            AdjType::Hfq => factor,
            AdjType::Qfq => factor / qfq_base.expect("qfq_base should exist"),
            AdjType::Ind => 1.0,
        };

        row.open *= scale;
        row.high *= scale;
        row.low *= scale;
        row.close *= scale;
        row.pre_close *= scale;
    }
    Ok(())
}

fn pro_bar_format(value: f64, scale: usize) -> f64 {
    round_f64_to_scale(value, scale as u32)
}

fn normalize_stock_rows_like_pro_bar(rows: &mut [ProBarRow]) {
    (|rows: &mut [ProBarRow]| {
        for row in rows {
            row.open = pro_bar_format(row.open, 2);
            row.high = pro_bar_format(row.high, 2);
            row.low = pro_bar_format(row.low, 2);
            row.close = pro_bar_format(row.close, 2);
            row.pre_close = pro_bar_format(row.pre_close, 2);
        }
    })(rows);

    for row in rows.iter_mut() {
        let change = row.close - row.pre_close;
        row.change = pro_bar_format(change, 2);
        // 保留数据源涨幅；按分取整后的复权价格反算会随复权基准变化。
    }
}

pub fn build_daily_basic_map(
    rows: Vec<DailyBasicRow>,
) -> Result<HashMap<String, DailyBasicRow>, String> {
    let mut map = HashMap::with_capacity(rows.len());

    for row in rows {
        if map.contains_key(&row.ts_code) {
            return Err(format!("daily_basic 出现重复 ts_code: {}", row.ts_code));
        }
        map.insert(row.ts_code.clone(), row);
    }

    Ok(map)
}

pub fn build_daily_basic_with_basiccol(
    bar_rows: Vec<BarRow>,
    basic_map: &HashMap<String, DailyBasicRow>,
) -> Result<Vec<ProBarRow>, String> {
    let mut out = Vec::with_capacity(bar_rows.len());

    for bar in bar_rows {
        let (turnover_rate, volume_ratio) = match basic_map.get(&bar.ts_code) {
            Some(basic) => {
                if basic.trade_date != bar.trade_date {
                    return Err(format!(
                        "ts_code={} 的 trade_date 不匹配: {} != {}",
                        bar.ts_code, basic.trade_date, bar.trade_date
                    ));
                }

                (basic.turnover_rate, basic.volume_ratio)
            }
            None => (None, None),
        };

        out.push(ProBarRow {
            ts_code: bar.ts_code,
            trade_date: bar.trade_date,
            open: bar.open,
            high: bar.high,
            low: bar.low,
            close: bar.close,
            pre_close: bar.pre_close,
            change: bar.change,
            pct_chg: bar.pct_chg,
            vol: bar.vol,
            amount: bar.amount,
            turnover_rate,
            volume_ratio,
            moneyflow: None,
        });
    }

    Ok(out)
}

pub fn build_market_basic_map(
    rows: Vec<DailyBasicRow>,
) -> Result<HashMap<String, DailyBasicRow>, String> {
    build_daily_basic_map(rows)
}

pub fn build_market_basic_with_basiccol(
    bar_rows: Vec<BarRow>,
    basic_map: &HashMap<String, DailyBasicRow>,
) -> Result<Vec<ProBarRow>, String> {
    build_daily_basic_with_basiccol(bar_rows, basic_map)
}

// 输入为同一股票的升序日线；逆序推进使连续异常复用已修复的后续报价。
pub(super) fn repair_turnover_rates(rows: &mut [ProBarRow]) -> Result<(), String> {
    let mut unresolved = None;
    for index in (0..rows.len()).rev() {
        let Some(original) = rows[index].turnover_rate else {
            continue;
        };
        if original.is_finite() && (0.0..=100.0).contains(&original) {
            continue;
        }
        let mut repaired = None;
        if rows[index].vol.is_finite() && rows[index].vol >= 0.0 {
            for next in &rows[index + 1..] {
                let Some(rate) = next.turnover_rate else {
                    continue;
                };
                if next.vol.is_finite()
                    && next.vol > 0.0
                    && rate.is_finite()
                    && rate > 0.0
                    && rate <= 100.0
                {
                    let estimate = (rows[index].vol / next.vol) * rate;
                    if estimate.is_finite() && (0.0..=100.0).contains(&estimate) {
                        repaired = Some((estimate, next.trade_date.clone()));
                        break;
                    }
                }
            }
        }
        if let Some((rate, reference_date)) = repaired {
            eprintln!(
                "换手率估算修复: {} {} 原值={}%，修复值={}%，后续参照日={}",
                rows[index].ts_code, rows[index].trade_date, original, rate, reference_date
            );
            rows[index].turnover_rate = Some(rate);
        } else {
            unresolved = Some(format!(
                "换手率修复待后续数据: {} {} 原值={}%，已检查本次全部后续报价，等待有效成交量和换手率参照",
                rows[index].ts_code, rows[index].trade_date, original
            ));
        }
    }
    unresolved.map_or(Ok(()), Err)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{Duration, Instant};

    #[test]
    fn missing_pre_close_requires_numeric_change() {
        let mut table = TushareTable {
            fields: "ts_code,trade_date,open,high,low,close,pre_close,change,pct_chg,vol,amount"
                .split(',')
                .map(str::to_owned)
                .collect(),
            items: vec![
                serde_json::json!([
                    "920726.BJ",
                    "20160930",
                    10,
                    11,
                    9,
                    10.5,
                    null,
                    0.5,
                    5,
                    100,
                    1000
                ])
                .as_array()
                .unwrap()
                .clone(),
            ],
        };
        assert_eq!(parse_bar_rows(&table).unwrap()[0].pre_close, 10.0);
        table.items[0][7] = serde_json::Value::Null;
        assert!(parse_bar_rows(&table).unwrap_err().contains("change=null"));
    }

    #[test]
    fn chinext_base_placeholder_is_skipped_only_at_official_base() {
        let mut table = TushareTable {
            fields: "ts_code,trade_date,open,high,low,close,pre_close,change,pct_chg,vol,amount"
                .split(',')
                .map(str::to_owned)
                .collect(),
            items: vec![
                serde_json::json!([
                    "399006.SZ",
                    "20100531",
                    null,
                    null,
                    null,
                    1000,
                    null,
                    null,
                    null,
                    null,
                    null
                ])
                .as_array()
                .unwrap()
                .clone(),
            ],
        };
        assert!(parse_bar_rows(&table).unwrap().is_empty());
        table.items[0][1] = serde_json::json!("20100601");
        assert!(parse_bar_rows(&table).is_err());
        table.items[0][1] = serde_json::json!("20100531");
        table.items[0][0] = serde_json::json!("399001.SZ");
        assert!(parse_bar_rows(&table).is_err());
        table.items[0][0] = serde_json::json!("399006.SZ");
        table.items[0][5] = serde_json::json!(1001.0);
        assert!(parse_bar_rows(&table).is_err());
        table.items[0][5] = serde_json::json!(1000.0);
        table.items[0][2] = serde_json::json!(1000.0);
        assert!(parse_bar_rows(&table).is_err());
    }

    fn probar_row(ts_code: &str, trade_date: &str, close: f64, pre_close: f64) -> ProBarRow {
        ProBarRow {
            ts_code: ts_code.to_string(),
            trade_date: trade_date.to_string(),
            open: close,
            high: close,
            low: close,
            close,
            pre_close,
            change: close - pre_close,
            pct_chg: 0.0,
            vol: 0.0,
            amount: 0.0,
            turnover_rate: None,
            volume_ratio: None,
            moneyflow: None,
        }
    }

    #[test]
    fn turnover_repair_matches_xianhe_volume_ratio() {
        let mut rows = vec![
            probar_row("603733.SH", "20200805", 25.07, 25.12),
            probar_row("603733.SH", "20200806", 23.95, 25.07),
        ];
        rows[0].vol = 660275.99;
        rows[0].turnover_rate = Some(106.4833);
        rows[1].vol = 534461.65;
        rows[1].turnover_rate = Some(41.9362);
        repair_turnover_rates(&mut rows).unwrap();
        assert!((rows[0].turnover_rate.unwrap() - 51.8081437121597).abs() < 1e-10);
        assert_eq!(rows[1].turnover_rate, Some(41.9362));
    }

    #[test]
    fn turnover_repair_recurses_and_searches_past_unsuitable_references() {
        let mut rows = (1..=6)
            .map(|day| probar_row("603733.SH", &format!("2020080{day}"), 10.0, 10.0))
            .collect::<Vec<_>>();
        for (row, (vol, rate)) in rows.iter_mut().zip([
            (200.0, 120.0),
            (100.0, 130.0),
            (0.0, 0.0),
            (100.0, 80.0),
            (100.0, 0.0),
            (400.0, 100.0),
        ]) {
            row.vol = vol;
            row.turnover_rate = Some(rate);
        }
        repair_turnover_rates(&mut rows).unwrap();
        assert_eq!(rows[1].turnover_rate, Some(80.0));
        // 第2、4日折算均达160%，继续搜索到第6日后得到50%。
        assert_eq!(rows[0].turnover_rate, Some(50.0));
        assert_eq!(rows[2].turnover_rate, Some(0.0));
        assert_eq!(rows[3].turnover_rate, Some(80.0));
    }

    #[test]
    fn turnover_repair_waits_for_a_usable_future_quote() {
        let mut rows = vec![probar_row("603733.SH", "20200805", 25.07, 25.12)];
        rows[0].vol = 660275.99;
        rows[0].turnover_rate = Some(106.4833);
        let error = repair_turnover_rates(&mut rows).unwrap_err();
        assert!(error.contains("20200805"));
        assert_eq!(rows[0].turnover_rate, Some(106.4833));
    }

    #[test]
    fn single_stock_rows_attach_moneyflow_by_trade_date() {
        let mut rows = vec![
            probar_row("000001.SZ", "20240102", 10.0, 9.8),
            probar_row("000001.SZ", "20240103", 10.2, 10.0),
        ];
        let map = build_single_moneyflow_map(vec![(|ts_code: &str,
                                                    trade_date: &str,
                                                    net_mf_v: f64|
         -> MoneyflowRow {
            MoneyflowRow {
                ts_code: ts_code.to_string(),
                trade_date: trade_date.to_string(),
                b_sm_v: Some(1.0),
                s_sm_v: Some(3.0),
                b_md_v: Some(5.0),
                s_md_v: Some(7.0),
                b_lg_v: Some(9.0),
                s_lg_v: Some(11.0),
                b_elg_v: Some(13.0),
                s_elg_v: Some(15.0),
                net_mf_v: Some(net_mf_v),
                b_sm_a: None,
                s_sm_a: None,
                b_md_a: None,
                s_md_a: None,
                b_lg_a: None,
                s_lg_a: None,
                b_elg_a: None,
                s_elg_a: None,
                net_mf_a: None,
            }
        })("000001.SZ", "20240103", 123.45)])
        .expect("build moneyflow map");

        attach_single_moneyflow(&mut rows, &map).expect("attach moneyflow");

        assert!(rows[0].moneyflow.is_none());
        assert_eq!(
            rows[1]
                .moneyflow
                .as_ref()
                .and_then(|moneyflow| moneyflow.net_mf_v),
            Some(123.45)
        );
    }

    #[test]
    fn qfq_price_rounding_preserves_source_pct_chg() {
        let mut rows = vec![
            probar_row("000739.SZ", "20180104", 6.56, 6.50),
            probar_row("000739.SZ", "20260429", 18.47, 18.58),
        ];
        let adj_map = build_adj_factor_map(vec![
            AdjFactorRow {
                ts_code: "000739.SZ".to_string(),
                trade_date: "20180104".to_string(),
                adj_factor: 11.941,
            },
            AdjFactorRow {
                ts_code: "000739.SZ".to_string(),
                trade_date: "20260429".to_string(),
                adj_factor: 13.7498,
            },
        ])
        .expect("adj factor map");

        rows[0].pct_chg = 0.9231;
        apply_adj_to_rows(&mut rows, &AdjType::Qfq, &adj_map).expect("apply qfq");
        normalize_stock_rows_like_pro_bar(&mut rows);

        assert_eq!(rows[0].close, 5.70);
        assert_eq!(rows[0].pre_close, 5.64);
        assert_eq!(rows[0].change, 0.06);
        assert_eq!(rows[0].pct_chg, 0.9231);
    }

    #[test]
    fn apply_adj_to_rows_supports_hfq_raw_backward_fill_and_missing_tail_error() {
        let base_rows = vec![
            probar_row("000001.SZ", "20240102", 10.0, 9.5),
            probar_row("000001.SZ", "20240103", 10.5, 10.0),
        ];
        let adj_map = build_adj_factor_map(vec![AdjFactorRow {
            ts_code: "000001.SZ".to_string(),
            trade_date: "20240103".to_string(),
            adj_factor: 2.0,
        }])
        .unwrap();

        // Missing earlier factor is backward-filled from the next available date.
        let mut hfq_rows = base_rows.clone();
        apply_adj_to_rows(&mut hfq_rows, &AdjType::Hfq, &adj_map).unwrap();
        assert_eq!(hfq_rows[0].close, 20.0);
        assert_eq!(hfq_rows[0].pre_close, 19.0);
        assert_eq!(hfq_rows[1].close, 21.0);

        let mut raw_rows = base_rows.clone();
        apply_adj_to_rows(&mut raw_rows, &AdjType::Raw, &adj_map).unwrap();
        assert_eq!(raw_rows[0].close, 10.0);
        assert_eq!(raw_rows[1].close, 10.5);

        // Missing tail factor cannot be backward-filled.
        let missing_tail = build_adj_factor_map(vec![AdjFactorRow {
            ts_code: "000001.SZ".to_string(),
            trade_date: "20240102".to_string(),
            adj_factor: 2.0,
        }])
        .unwrap();
        let mut err_rows = base_rows.clone();
        assert!(apply_adj_to_rows(&mut err_rows, &AdjType::Qfq, &missing_tail).is_err());

        // Mismatched ts_code in adj_map is rejected.
        let wrong_code = build_adj_factor_map(vec![AdjFactorRow {
            ts_code: "000002.SZ".to_string(),
            trade_date: "20240103".to_string(),
            adj_factor: 2.0,
        }])
        .unwrap();
        let mut mismatch_rows = base_rows;
        assert!(apply_adj_to_rows(&mut mismatch_rows, &AdjType::Hfq, &wrong_code).is_err());
    }

    #[test]
    fn parses_adj_factor_stock_basic_and_trade_cal_rows() {
        let adj_table = TushareTable {
            fields: vec!["ts_code".into(), "trade_date".into(), "adj_factor".into()],
            items: vec![vec![
                serde_json::json!("000001.SZ"),
                serde_json::json!("20240102"),
                serde_json::json!(12.345),
            ]],
        };
        let adj_rows = parse_adj_factor_rows(&adj_table).unwrap();
        assert_eq!(adj_rows.len(), 1);
        assert_eq!(adj_rows[0].ts_code, "000001.SZ");
        assert_eq!(adj_rows[0].adj_factor, 12.345);
        assert!(
            parse_adj_factor_rows(&TushareTable {
                fields: vec!["ts_code".into()],
                items: vec![],
            })
            .is_err()
        );

        let basic_table = TushareTable {
            fields: "ts_code,symbol,name,area,industry,fullname,enname,cnspell,market,exchange,curr_type,list_status,list_date,delist_date,is_hs,act_name,act_ent_type"
                .split(',')
                .map(str::to_owned)
                .collect(),
            items: vec![vec![
                serde_json::json!("000001.SZ"),
                serde_json::json!("000001"),
                serde_json::json!("平安银行"),
                serde_json::json!("深圳"),
                serde_json::json!("银行"),
                serde_json::json!("平安银行股份有限公司"),
                serde_json::Value::Null,
                serde_json::json!("PAYH"),
                serde_json::json!("主板"),
                serde_json::json!("SZSE"),
                serde_json::json!("CNY"),
                serde_json::json!("L"),
                serde_json::json!("19910403"),
                serde_json::Value::Null,
                serde_json::json!("S"),
                serde_json::Value::Null,
                serde_json::Value::Null,
            ]],
        };
        let basic_rows = parse_stock_basic_rows(&basic_table).unwrap();
        assert_eq!(basic_rows.len(), 1);
        assert_eq!(basic_rows[0].ts_code, "000001.SZ");
        assert_eq!(basic_rows[0].enname, "");
        assert_eq!(basic_rows[0].delist_date, "");
        assert_eq!(basic_rows[0].list_date, "19910403");

        let cal_table = TushareTable {
            fields: vec![
                "exchange".into(),
                "cal_date".into(),
                "is_open".into(),
                "pretrade_date".into(),
            ],
            items: vec![vec![
                serde_json::json!("SSE"),
                serde_json::json!("20240102"),
                serde_json::json!(1),
                serde_json::json!("20231229"),
            ]],
        };
        let cal_rows = parse_trade_cal_rows(&cal_table).unwrap();
        assert_eq!(cal_rows.len(), 1);
        assert_eq!(cal_rows[0].cal_date, "20240102");
        assert_eq!(cal_rows[0].is_open, "1");
        assert_eq!(cal_rows[0].pretrade_date, "20231229");
    }

    #[test]
    fn parses_moneyflow_rows_with_nullable_numbers() {
        let fields = [
            "ts_code",
            "trade_date",
            "buy_sm_vol",
            "sell_sm_vol",
            "buy_md_vol",
            "sell_md_vol",
            "buy_lg_vol",
            "sell_lg_vol",
            "buy_elg_vol",
            "sell_elg_vol",
            "net_mf_vol",
            "buy_sm_amount",
            "sell_sm_amount",
            "buy_md_amount",
            "sell_md_amount",
            "buy_lg_amount",
            "sell_lg_amount",
            "buy_elg_amount",
            "sell_elg_amount",
            "net_mf_amount",
        ]
        .into_iter()
        .map(str::to_string)
        .collect();
        let mut table = TushareTable {
            fields,
            items: vec![vec![
                serde_json::json!("000001.SZ"),
                serde_json::json!("20260724"),
                serde_json::json!(1),
                serde_json::Value::Null,
                serde_json::json!(5),
                serde_json::json!(7),
                serde_json::json!(9),
                serde_json::json!(11),
                serde_json::json!(13),
                serde_json::json!(15),
                serde_json::json!(17),
                serde_json::json!(100.0),
                serde_json::Value::Null,
                serde_json::json!(100.2),
                serde_json::json!(100.3),
                serde_json::json!(100.4),
                serde_json::json!(100.5),
                serde_json::json!(100.6),
                serde_json::json!(100.7),
                serde_json::json!(100.8),
            ]],
        };

        table.fields.reverse();
        table.items[0].reverse();
        let rows = parse_moneyflow_rows(&table).expect("parse moneyflow");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].ts_code, "000001.SZ");
        assert_eq!(rows[0].s_sm_v, None);
        assert_eq!(rows[0].net_mf_v, Some(17.0));
        assert_eq!(rows[0].b_sm_a, Some(100.0));
        assert_eq!(rows[0].s_sm_a, None);
        assert_eq!(rows[0].b_md_a, Some(100.2));
        assert_eq!(rows[0].s_md_a, Some(100.3));
        assert_eq!(rows[0].b_lg_a, Some(100.4));
        assert_eq!(rows[0].s_lg_a, Some(100.5));
        assert_eq!(rows[0].b_elg_a, Some(100.6));
        assert_eq!(rows[0].s_elg_a, Some(100.7));
        assert_eq!(rows[0].net_mf_a, Some(100.8));
    }

    #[test]
    fn rate_limiter_spaces_calls_to_the_same_api() {
        let limiter = RateLimiter::new(1200).expect("rate limiter");
        limiter.wait("moneyflow").expect("first reservation");
        let started = Instant::now();
        limiter.wait("moneyflow").expect("second reservation");

        assert!(started.elapsed() >= Duration::from_millis(40));
    }

    #[test]
    fn rate_limiter_does_not_cross_throttle_different_apis() {
        let limiter = RateLimiter::new(60).expect("rate limiter");
        limiter.wait("moneyflow").expect("moneyflow reservation");
        let started = Instant::now();
        limiter.wait("daily").expect("daily reservation");

        assert!(started.elapsed() < Duration::from_millis(100));
    }

    #[test]
    #[ignore = "requires TUSHARE_TOKEN and network access"]
    fn live_moneyflow_requests_obey_configured_rate_limit() {
        let token = std::env::var("TUSHARE_TOKEN").expect("TUSHARE_TOKEN is required");
        let client = TushareClient::new(token, 120).expect("client");
        let started = Instant::now();
        client
            .fetch_moneyflow_by_trade_date("20240102")
            .expect("first moneyflow request");
        client
            .fetch_moneyflow_by_trade_date("20240102")
            .expect("second moneyflow request");

        assert!(started.elapsed() >= Duration::from_millis(450));
    }

    #[test]
    #[ignore = "requires TUSHARE_TOKEN and network access"]
    fn live_single_pro_bar_includes_moneyflow() {
        let token = std::env::var("TUSHARE_TOKEN").expect("TUSHARE_TOKEN is required");
        let client = TushareClient::new(token, 120).expect("client");
        let rows = client
            .fetch_single_pro_bar(
                "000001.SZ",
                "20240102",
                "20240102",
                BarFreq::Daily,
                AdjType::Qfq,
                true,
            )
            .expect("fetch merged pro bar");

        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].trade_date, "20240102");
        assert!(rows[0].moneyflow.is_some());
    }
}
