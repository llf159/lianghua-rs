mod attribution;
pub use attribution::{
    ChenChipAttribution, ChenChipAttributionDay, ChenChipAttributionSource, ChenChipRuleTrigger,
};
mod ages;
mod basis;
pub use basis::{ChenChipBasis, compute_chen_chip_basis};
mod bars;
mod buckets;
pub(crate) mod config;
mod features;
mod ledger;
mod retention;
use retention::ChenChipRetentionCapture;
pub use retention::{ChenChipRetention, ChenChipRetentionRequest, query_chen_chip_retention};
mod simulate;
use crate::data::cyq_chen::bars::{
    bucket_step, build_initial_buckets, build_validated_bars, ensure_bucket_rate_series,
    expand_buckets_for_bar, validate_row_shape,
};
use crate::data::cyq_chen::buckets::{build_snapshot, build_snapshot_with_bins, normalize_buckets};
use crate::data::cyq_chen::config::validate_compute_config;
use crate::data::cyq_chen::simulate::{
    build_new_participant_buy_runtime, inject_strategy_expression_caches,
};
#[cfg(test)]
mod test_support;

pub(in crate::data) use features::LegacyChenChipFeatureStateV1;
pub use features::{CYQ_CHEN_AGE_SUMMARY_VERSION, CYQ_CHEN_FEATURE_VERSION, ChenChipFeatureState};

pub use config::{
    collect_chen_chip_runtime_keys, estimate_chen_chip_expression_warmup,
    load_compiled_chip_change_config,
};

use crate::data::RowData;
use crate::data::runtime::{columns_to_shared_rt, row_to_shared_rt};
use crate::expr::eval::{Runtime, Value};
use crate::expr::parser::Stmts;
use crate::utils::utils::round_f64_to_scale;
use serde::Deserialize;
use serde::Serialize;
use std::{borrow::Cow, sync::Arc};
pub(super) const EPS: f64 = 1e-10;
pub const CHEN_TURNOVER_HISTORY_DAYS: usize = 120;
pub(super) const CHEN_NORMAL_TURNOVER: f64 = 1.0;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChipChangeConfig {
    /// V5 is the only supported generation protocol.
    pub version: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sell_fallback: Option<ChipSellFallback>,
    pub strategy: Vec<ChipChangeStrategy>,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ChipMarketIndicator {
    Is5,
    F5,
    D10,
    Cf20,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChipMarketResponse {
    pub indicator: ChipMarketIndicator,
    pub mean: f64,
    pub std: f64,
    pub coefficient: f64,
}

impl ChipMarketResponse {
    pub fn runtime_key(&self) -> &'static str {
        match self.indicator {
            ChipMarketIndicator::Is5 => "CYQ_MKT_IS5_TODAY",
            ChipMarketIndicator::F5 => "CYQ_MKT_F5_TODAY",
            ChipMarketIndicator::D10 => "CYQ_MKT_D10_TODAY",
            ChipMarketIndicator::Cf20 => "CYQ_MKT_CF20_TODAY",
        }
    }

    fn adjustment_at(&self, runtime: &Runtime, len: usize, day: usize) -> f64 {
        runtime
            .vars
            .get(self.runtime_key())
            .and_then(|value| Value::as_num_series(value, len).ok())
            .and_then(|series| series.get(day).copied().flatten())
            .filter(|value| value.is_finite())
            .map_or(0.0, |value| {
                self.coefficient * ((value - self.mean) / self.std).clamp(-3.0, 3.0)
            })
    }

    fn validate(&self) -> Result<(), String> {
        if self.mean.is_finite()
            && self.std.is_finite()
            && self.std > 0.0
            && self.coefficient.is_finite()
        {
            Ok(())
        } else {
            Err("市场响应需要有限均值、系数及正的有限标准差".into())
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ChipSellFallback {
    RetailFirst,
    Proportional,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChipChangeStrategy {
    pub name: String,
    pub holder: ChipHolder,
    pub direction: ChipDirection,
    pub when: String,
    pub bias: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub market_response: Option<ChipMarketResponse>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ChipHolder {
    Main,
    Retail,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ChipDirection {
    Buy,
    Sell,
}

#[derive(Debug, Clone)]
pub struct CompiledChipChangeConfig {
    pub version: u32,
    pub strategies: Vec<CompiledChipChangeStrategy>,
    pub sell_fallback: Option<ChipSellFallback>,
    sell_rate_fields: [bool; 4],
    buy_rate_fields: [bool; 4],
    age_boundaries: Option<Vec<usize>>,
    sell_uses_age: bool,
    sell_has_static_age: bool,
    sell_uses_stock_totals: bool,
    sell_uses_bucket_cost: bool,
    sell_uses_point_rates: bool,
    tail_sell_uses_point_rates: bool,
    flat_sell_plan: Option<config::FlatSellPlan>,
    uses_main_cost_history: bool,
    main_cost_uses_series: bool,
    uses_main_known_history: bool,
    uses_main_recent20_history: bool,
    uses_retail_cost_history: bool,
    uses_retail_profit_history: bool,
    uses_retail_overhang20_history: bool,
    uses_retail_recent10_history: bool,
    uses_retail_sold_ratio_history: bool,
    retail_opponent_uses_series: bool,
    history_keep_days: usize,
    pub(in crate::data) sell_uses_main_ratio_history: bool,
    pub(in crate::data) sell_uses_bucket_dynamic_state: bool,
}

#[derive(Debug, Clone)]
pub struct CompiledChipChangeStrategy {
    pub name: String,
    pub holder: ChipHolder,
    pub direction: ChipDirection,
    pub when: String,
    pub value: f64,
    pub market_response: Option<ChipMarketResponse>,
    pub when_ast: Stmts,
    optimized_when_ast: Stmts,
    cached_exprs: Vec<CompiledChipCachedExpr>,
    bucket_cached_exprs: Vec<CompiledChipCachedExpr>,
    stock_gate: Option<Stmts>,
    stock_dynamic_gate: Option<Stmts>,
    stock_dynamic_gate_assigned_names: Vec<String>,
    age_condition: Option<CompiledChipAgeCondition>,
    static_age_mask: Option<u64>,
    assigned_names: Vec<String>,
    sell_uses_bucket_state: bool,
    sell_uses_dynamic_state: bool,
    sell_uses_stock_dynamic_only: bool,
    sell_uses_static_age: bool,
    sell_uses_bucket_dynamic: bool,
    sell_uses_age: bool,
}

#[derive(Debug, Clone)]
pub(super) struct CompiledChipAgeCondition {
    gate: Stmts,
    gate_assigned_names: Vec<String>,
    when: Stmts,
    assigned_names: Vec<String>,
}

#[derive(Debug, Clone)]
pub(super) struct CompiledChipCachedExpr {
    key: String,
    reuse_key: Option<String>,
    program: Stmts,
    assigned_names: Vec<String>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChenChipConfig {
    pub warmup_days: usize,
    pub bucket_pct: f64,
}

impl Default for ChenChipConfig {
    fn default() -> Self {
        Self {
            warmup_days: (180),
            bucket_pct: (1.0),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, bincode_next::Encode, bincode_next::Decode)]
#[serde(rename_all = "camelCase")]
pub struct ChenChipBin {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin: Option<ChenChipOrigin>,
    pub index: usize,
    pub price: f64,
    pub price_low: f64,
    pub price_high: f64,
    pub main_chip: f64,
    pub retail_chip: f64,
    pub total_chip: f64,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ChenChipPercentRange {
    pub percent: f64,
    pub price_low: f64,
    pub price_high: f64,
    pub concentration: f64,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ChenChipSnapshot {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub origin: Option<ChenChipOrigin>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub flow: Option<ChenChipFlow>,
    pub age_summary: Option<ChenChipAgeSummary>,
    /// Closing holder ages: new 0–4, known 20+, initial unknown; own-holder percentages.
    pub holder_age_pcts: Option<[[Option<f64>; 3]; 2]>,
    pub trap_coef: Option<f64>,
    pub real_loss20: Option<f64>,
    pub feature_version: Option<u32>,
    pub feature_days: Option<usize>,
    pub unknown_trapped: Option<f64>,
    pub trade_date: Option<String>,
    pub close: f64,
    pub min_price: f64,
    pub max_price: f64,
    pub main_total: f64,
    pub retail_total: f64,
    pub total_chips: f64,
    pub total_profit_ratio: f64,
    pub total_trapped_ratio: f64,
    pub main_profit_ratio: Option<f64>,
    pub main_trapped_ratio: Option<f64>,
    pub main_avg_cost: Option<f64>,
    pub main_known_total: Option<f64>,
    pub main_cost_gap: Option<f64>,
    pub upper_cost_burden: Option<f64>,
    pub upper_main_burden: Option<f64>,
    pub upper_retail_burden: Option<f64>,
    pub chip_peak_price: f64,
    pub percent_70: ChenChipPercentRange,
    pub percent_90: ChenChipPercentRange,
    pub bins: Vec<ChenChipBin>,
}

/// Mixed inventory ages; masses use the model inventory unit, percentages use all inventory.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChenChipAgeSummary {
    pub version: u32,
    pub trade_date: String,
    pub observation_start_date: Option<String>,
    pub observed_days: usize,
    pub clock: String,
    pub model: String,
    pub total_mass: f64,
    /// 0–4, 5–19, 20–59, 60–119, 120+ quote updates, then initial age unknown.
    pub masses: [f64; 6],
    pub new5_pct: Option<f64>,
    pub known_ge20_pct: Option<f64>,
    pub initial_pct: f64,
    /// Main/retail closing percentages: new 0–4, known 20+, initial unknown.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub holder_age_pcts: Option<[[Option<f64>; 3]; 2]>,
}

/// Actual daily transfers in the model, in shares out of 100; reclassification is not trading.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ChenChipFlow {
    pub rule_sold: f64,
    pub fallback_sold: f64,
    pub main_sold: f64,
    pub retail_sold: f64,
    pub main_bought: f64,
    pub retail_bought: f64,
}

/// Surviving pre-simulation inventory, in shares out of 100, independent of holder labels.
/// Missing on legacy checkpoints whose provenance cannot be reconstructed.
#[derive(
    Debug,
    Clone,
    Copy,
    Default,
    PartialEq,
    Serialize,
    Deserialize,
    bincode_next::Encode,
    bincode_next::Decode,
)]
#[serde(rename_all = "camelCase")]
pub struct ChenChipOrigin {
    pub initial_main: f64,
    pub initial_retail: f64,
}

impl ChenChipOrigin {
    pub(super) fn validate(&self, main: f64, retail: f64) -> Result<(), String> {
        if !self.initial_main.is_finite()
            || !self.initial_retail.is_finite()
            || self.initial_main < 0.0
            || self.initial_retail < 0.0
            || self.initial_main > main + EPS
            || self.initial_retail > retail + EPS
        {
            return Err("筹码来源状态非法：初始来源与待确认成交不能超过对应持有人余额".into());
        }
        Ok(())
    }
}

pub fn round_chen_chip_value(value: f64) -> f64 {
    let rounded = round_f64_to_scale(value, 4);
    if rounded == 0.0 { 0.0 } else { rounded }
}

pub fn round_chen_chip_snapshot(snapshot: &mut ChenChipSnapshot) {
    snapshot.close = round_chen_chip_value(snapshot.close);
    snapshot.min_price = round_chen_chip_value(snapshot.min_price);
    snapshot.max_price = round_chen_chip_value(snapshot.max_price);
    snapshot.main_total = round_chen_chip_value(snapshot.main_total);
    snapshot.retail_total = round_chen_chip_value(snapshot.retail_total);
    snapshot.total_chips = round_chen_chip_value(snapshot.total_chips);
    let original_ratio_sum = snapshot.total_profit_ratio + snapshot.total_trapped_ratio;
    snapshot.total_profit_ratio = round_chen_chip_value(snapshot.total_profit_ratio);
    snapshot.total_trapped_ratio = if (original_ratio_sum - 1.0).abs() <= 1e-9 {
        round_chen_chip_value(1.0 - snapshot.total_profit_ratio)
    } else {
        round_chen_chip_value(snapshot.total_trapped_ratio)
    };
    match (snapshot.main_profit_ratio, snapshot.main_trapped_ratio) {
        (Some(profit), Some(trapped)) => {
            let original_main_ratio_sum = profit + trapped;
            let rounded_profit = round_chen_chip_value(profit);
            let rounded_trapped = if (original_main_ratio_sum - 1.0).abs() <= 1e-9 {
                round_chen_chip_value(1.0 - rounded_profit)
            } else {
                round_chen_chip_value(trapped)
            };
            snapshot.main_profit_ratio = Some(rounded_profit);
            snapshot.main_trapped_ratio = Some(rounded_trapped);
        }
        _ => {
            snapshot.main_profit_ratio = snapshot.main_profit_ratio.map(round_chen_chip_value);
            snapshot.main_trapped_ratio = snapshot.main_trapped_ratio.map(round_chen_chip_value);
        }
    }
    snapshot.main_avg_cost = snapshot.main_avg_cost.map(round_chen_chip_value);
    snapshot.main_known_total = snapshot.main_known_total.map(round_chen_chip_value);
    snapshot.main_cost_gap = snapshot.main_cost_gap.map(round_chen_chip_value);
    snapshot.upper_cost_burden = snapshot.upper_cost_burden.map(round_chen_chip_value);
    snapshot.upper_main_burden = snapshot.upper_main_burden.map(round_chen_chip_value);
    snapshot.upper_retail_burden = snapshot.upper_retail_burden.map(round_chen_chip_value);
    snapshot.chip_peak_price = round_chen_chip_value(snapshot.chip_peak_price);
    round_chen_chip_percent_range(&mut snapshot.percent_70);
    round_chen_chip_percent_range(&mut snapshot.percent_90);
    for bin in &mut snapshot.bins {
        (|bin: &mut ChenChipBin| {
            bin.price = round_chen_chip_value(bin.price);
            bin.price_low = round_chen_chip_value(bin.price_low);
            bin.price_high = round_chen_chip_value(bin.price_high);
            bin.main_chip = round_chen_chip_value(bin.main_chip);
            bin.retail_chip = round_chen_chip_value(bin.retail_chip);
            bin.total_chip = round_chen_chip_value(bin.total_chip);
        })(bin);
    }
}

pub(super) fn round_chen_chip_percent_range(range: &mut ChenChipPercentRange) {
    range.percent = round_chen_chip_value(range.percent);
    range.price_low = round_chen_chip_value(range.price_low);
    range.price_high = round_chen_chip_value(range.price_high);
    range.concentration = round_chen_chip_value(range.concentration);
}

#[derive(Debug, Clone)]
pub(super) struct ChenChipBar {
    trade_date: String,
    open: f64,
    high: f64,
    low: f64,
    close: f64,
    turnover_rate: f64,
    model_turnover_rate: f64,
}

#[derive(Debug)]
pub(super) struct ChipBucket {
    origin: Option<ChenChipOrigin>,
    price_low: f64,
    price_high: f64,
    main_chip: f64,
    retail_chip: f64,
    rateo: Option<Arc<Vec<Option<f64>>>>,
    rateh: Option<Arc<Vec<Option<f64>>>>,
    ratel: Option<Arc<Vec<Option<f64>>>>,
    ratec: Option<Arc<Vec<Option<f64>>>>,
    sell_bias: Option<Box<simulate::SellBiasHistory>>,
}

#[derive(Debug, Clone)]
pub(super) struct SellEntry {
    bucket_index: usize,
    holder: ChipHolder,
    weight: f64,
}

pub fn compute_chen_chip_snapshots_from_row_data(
    row_data: &RowData,
    output_start_date: &str,
    chip_config: &ChipChangeConfig,
    config: ChenChipConfig,
) -> Result<Vec<ChenChipSnapshot>, String> {
    let compiled = chip_config.compile()?;
    compute_chen_chip_snapshots_with_compiled_config(row_data, output_start_date, &compiled, config)
}

pub fn compute_chen_chip_snapshots_with_compiled_config(
    row_data: &RowData,
    output_start_date: &str,
    chip_config: &CompiledChipChangeConfig,
    config: ChenChipConfig,
) -> Result<Vec<ChenChipSnapshot>, String> {
    compute_chen_chip_snapshots_with_compiled_config_with_features(
        row_data,
        output_start_date,
        chip_config,
        config,
        &mut ChenChipFeatureState::default(),
    )
}

pub fn compute_chen_chip_snapshots_with_compiled_config_with_features(
    row_data: &RowData,
    output_start_date: &str,
    chip_config: &CompiledChipChangeConfig,
    config: ChenChipConfig,
    feature_state: &mut ChenChipFeatureState,
) -> Result<Vec<ChenChipSnapshot>, String> {
    let mut snapshots = Vec::new();
    replay_chen_chip_snapshots(
        Cow::Borrowed(row_data),
        output_start_date,
        chip_config,
        config,
        feature_state,
        None,
        None,
        true,
        |snapshot| {
            snapshots.push(snapshot);
            Ok(())
        },
    )?;
    Ok(snapshots)
}

/// Capture a single retention event during the same replay that produces chart snapshots.
pub fn compute_chen_chip_snapshots_with_retention(
    row_data: &RowData,
    output_start_date: &str,
    chip_config: &CompiledChipChangeConfig,
    config: ChenChipConfig,
    request: Option<&ChenChipRetentionRequest>,
) -> Result<(Vec<ChenChipSnapshot>, Option<ChenChipRetention>), String> {
    let (snapshots, retention, _) = compute_chen_chip_test(
        row_data,
        output_start_date,
        chip_config,
        config,
        request,
        None,
    )?;
    Ok((snapshots, retention))
}

/// Single-stock software test: attribution only observes the native replay.
pub fn compute_chen_chip_test(
    row_data: &RowData,
    output_start_date: &str,
    chip_config: &CompiledChipChangeConfig,
    config: ChenChipConfig,
    request: Option<&ChenChipRetentionRequest>,
    attribution_anchor_date: Option<&str>,
) -> Result<
    (
        Vec<ChenChipSnapshot>,
        Option<ChenChipRetention>,
        Option<ChenChipAttribution>,
    ),
    String,
> {
    let mut attribution = attribution_anchor_date
        .map(|date| attribution::ChenChipAttributionCapture::new(chip_config, date));
    let mut retention = request
        .map(|request| ChenChipRetention::new(output_start_date, chip_config, config, request))
        .transpose()?;
    let mut snapshots = Vec::new();
    replay_chen_chip_snapshots(
        Cow::Borrowed(row_data),
        output_start_date,
        chip_config,
        config,
        &mut ChenChipFeatureState::default(),
        request
            .zip(retention.as_mut())
            .map(|(request, result)| ChenChipRetentionCapture {
                request,
                result,
                query_only: false,
            }),
        attribution.as_mut(),
        true,
        |snapshot| {
            snapshots.push(snapshot);
            Ok(())
        },
    )?;
    Ok((
        snapshots,
        retention,
        attribution.map(|capture| capture.result),
    ))
}

/// Emit each output snapshot immediately, without retaining its historical bins.
/// Query-only capture skips snapshots and stops at evaluation; chart capture continues replay.
pub(super) fn replay_chen_chip_snapshots(
    row_data: Cow<'_, RowData>,
    output_start_date: &str,
    chip_config: &CompiledChipChangeConfig,
    config: ChenChipConfig,
    feature_state: &mut ChenChipFeatureState,
    mut retention: Option<ChenChipRetentionCapture<'_>>,
    mut attribution: Option<&mut attribution::ChenChipAttributionCapture>,
    include_intermediate_bins: bool,
    mut emit: impl FnMut(ChenChipSnapshot) -> Result<(), String>,
) -> Result<(), String> {
    validate_compute_config(config)?;
    if chip_config.version != 5 {
        return Err(format!(
            "筹码生成仅支持新协议V5，旧策略不可使用；当前版本为 {}",
            chip_config.version
        ));
    }

    let output_start_date = output_start_date.trim();
    if output_start_date.is_empty() {
        return Err("output_start_date不能为空".to_string());
    }

    validate_row_shape(&row_data)?;
    let Some(output_start_index) = row_data
        .trade_dates
        .iter()
        .position(|trade_date| trade_date == output_start_date)
    else {
        return Err(format!(
            "output_start_date 不在 RowData.trade_dates 中: {output_start_date}"
        ));
    };

    let bars = build_validated_bars(&row_data, output_start_index)?;
    let last_valid_bar_index = bars.iter().rposition(|b| b.is_some());
    if output_start_index < config.warmup_days {
        return Ok(());
    }

    let process_start_index = output_start_index.saturating_sub(config.warmup_days);
    let Some(initial_bar) = bars[process_start_index].as_ref() else {
        return Ok(());
    };
    let initial_range = (initial_bar.low, initial_bar.high);
    let step = bucket_step(config.bucket_pct);
    let mut buckets = build_initial_buckets(initial_range.0, initial_range.1, step)?;
    if buckets.is_empty() {
        return Ok(());
    }
    let len = row_data.trade_dates.len();
    let point_rates = chip_config.sell_uses_point_rates_for_span(len, len - process_start_index);
    // 非分桶动态状态模式中，每桶 RATE 仅在首次构造 sell_bias_cache 时用一次，按需计算后即释放。
    let rate_fields = if point_rates || !chip_config.sell_uses_bucket_dynamic_state {
        [false; 4]
    } else {
        chip_config.sell_rate_fields
    };
    if rate_fields.iter().any(|needed| *needed) {
        ensure_bucket_rate_series(&mut buckets, &bars, rate_fields);
    }
    let mut main_ratio_history: Vec<Arc<Vec<Option<f64>>>> =
        if chip_config.sell_uses_main_ratio_history {
            (0..buckets.len())
                .map(|_| Arc::new(vec![None; len]))
                .collect()
        } else {
            Vec::new()
        };
    let (trade_dates, mut base_runtime): (Cow<'_, [String]>, _) = match row_data {
        Cow::Borrowed(row) => (
            Cow::Borrowed(row.trade_dates.as_slice()),
            row_to_shared_rt(row),
        ),
        Cow::Owned(row) => (Cow::Owned(row.trade_dates), columns_to_shared_rt(row.cols)),
    };
    let mut buy_runtime =
        build_new_participant_buy_runtime(&base_runtime, &bars, chip_config.buy_rate_fields)?;
    inject_strategy_expression_caches(&mut base_runtime, chip_config, ChipDirection::Sell)?;
    inject_strategy_expression_caches(&mut buy_runtime, chip_config, ChipDirection::Buy)?;

    let mut ledger = ledger::ChipInventoryLedger::default();
    let mut frozen_bounds = std::collections::HashSet::new();
    for day_index in process_start_index..len {
        lianghua_model::task::checkpoint()?;
        let Some(bar) = bars[day_index].as_ref() else {
            if day_index < output_start_index {
                return Ok(());
            }
            return Err(format!("{} 缺少有效K线数据", trade_dates[day_index]));
        };

        expand_buckets_for_bar(
            &mut buckets,
            &mut main_ratio_history,
            len,
            bar.low,
            bar.high,
            step,
            &bars,
            rate_fields,
        )?;
        let flow = ledger.settle_day(
            &mut buckets,
            &bars,
            &mut base_runtime,
            &mut buy_runtime,
            chip_config,
            &mut main_ratio_history,
            day_index,
            point_rates,
            feature_state,
            attribution.as_deref_mut(),
        )?;
        if let Some(capture) = attribution.as_deref_mut() {
            capture.finish_day(
                &buckets,
                &bar.trade_date,
                output_start_date,
                feature_state.observed_days,
            )?;
        }
        if let Some(capture) = retention.as_mut() {
            let request = capture.request;
            let result = &mut capture.result;
            result
                .simulation_start_date
                .clone_from(&feature_state.observation_start_date);
            if bar.trade_date == request.anchor_date {
                let selected = feature_state
                    .buckets
                    .iter()
                    .filter(|bucket| {
                        bucket.high > request.price_low && bucket.low < request.price_high
                    })
                    .collect::<Vec<_>>();
                result.anchor_observation = Some(feature_state.observed_days);
                result.actual_price_low = selected.first().map(|bucket| bucket.low);
                result.actual_price_high = selected.last().map(|bucket| bucket.high);
                result.anchor_mass = Some(
                    selected
                        .iter()
                        .map(|bucket| {
                            bucket.initial + bucket.age_mass(feature_state.observed_days, 0..121)
                        })
                        .sum(),
                );
                frozen_bounds.extend(
                    selected
                        .iter()
                        .map(|bucket| (bucket.low.to_bits(), bucket.high.to_bits())),
                );
            }
            if bar.trade_date == request.evaluation_date {
                result.evaluation_observation = Some(feature_state.observed_days);
                if let Some(anchor) = result.anchor_observation {
                    let distance = feature_state.observed_days - anchor;
                    result.quote_updates = Some(distance);
                    if distance > 120 {
                        result.unavailable_reason =
                            Some("超过120次报价更新，120+合并档不能区分锚点批次".into());
                    } else if frozen_bounds.is_empty() {
                        result.unavailable_reason = Some("固定区间未覆盖锚点成本桶".into());
                    } else {
                        let selected = feature_state
                            .buckets
                            .iter()
                            .filter(|bucket| {
                                frozen_bounds
                                    .contains(&(bucket.low.to_bits(), bucket.high.to_bits()))
                            })
                            .collect::<Vec<_>>();
                        if selected.len() != frozen_bounds.len() {
                            result.unavailable_reason = Some("锚点桶边界已改变，无法比较".into());
                        } else {
                            let old = selected
                                .iter()
                                .map(|bucket| {
                                    bucket.initial
                                        + bucket
                                            .age_mass(feature_state.observed_days, distance..121)
                                })
                                .sum::<f64>();
                            let total = selected
                                .iter()
                                .map(|bucket| {
                                    bucket.initial
                                        + bucket.age_mass(feature_state.observed_days, 0..121)
                                })
                                .sum::<f64>();
                            result.old_remaining = Some(old);
                            result.current_mass = Some(total);
                            result.added_mass = Some((total - old).max(0.0));
                            result.retention_ratio = result
                                .anchor_mass
                                .filter(|mass| *mass > EPS)
                                .map(|mass| old / mass);
                            result.added_ratio =
                                (total > EPS).then_some((total - old).max(0.0) / total);
                            result.unavailable_reason = None;
                        }
                    }
                } else {
                    result.unavailable_reason = Some("锚点不在本次连续模拟的有效报价中".into());
                }
                if capture.query_only {
                    return Ok(());
                }
            }
        }

        if day_index >= output_start_index
            && retention.as_ref().is_none_or(|capture| !capture.query_only)
        {
            let include_bins = include_intermediate_bins || Some(day_index) == last_valid_bar_index;
            let mut snapshot = build_snapshot_with_bins(bar, &buckets, include_bins)?;

            snapshot.flow = Some(flow);
            feature_state.fill_snapshot(&mut snapshot);
            emit(snapshot)?;
        }
    }

    Ok(())
}

pub fn compute_chen_chip_snapshots_from_initial_bins_with_compiled_config(
    row_data: &RowData,
    output_start_date: &str,
    initial_bins: &[ChenChipBin],
    initial_main_ratio_history: &[Arc<Vec<Option<f64>>>],
    chip_config: &CompiledChipChangeConfig,
    config: ChenChipConfig,
) -> Result<Vec<ChenChipSnapshot>, String> {
    compute_chen_chip_snapshots_from_initial_bins_with_compiled_config_with_features(
        row_data,
        output_start_date,
        initial_bins,
        initial_main_ratio_history,
        chip_config,
        config,
        &mut ChenChipFeatureState::default(),
    )
}

pub fn compute_chen_chip_snapshots_from_initial_bins_with_compiled_config_with_features(
    row_data: &RowData,
    output_start_date: &str,
    initial_bins: &[ChenChipBin],
    initial_main_ratio_history: &[Arc<Vec<Option<f64>>>],
    chip_config: &CompiledChipChangeConfig,
    config: ChenChipConfig,
    feature_state: &mut ChenChipFeatureState,
) -> Result<Vec<ChenChipSnapshot>, String> {
    validate_compute_config(config)?;
    if chip_config.version != 5 {
        return Err(format!(
            "筹码生成仅支持新协议V5，旧策略不可使用；当前版本为 {}",
            chip_config.version
        ));
    }

    let output_start_date = output_start_date.trim();
    if output_start_date.is_empty() {
        return Err("output_start_date不能为空".to_string());
    }
    if initial_bins.is_empty() {
        return Err("初始筹码分桶为空，无法续算".to_string());
    }

    validate_row_shape(row_data)?;
    let Some(output_start_index) = row_data
        .trade_dates
        .iter()
        .position(|trade_date| trade_date == output_start_date)
    else {
        return Err(format!(
            "output_start_date 不在 RowData.trade_dates 中: {output_start_date}"
        ));
    };

    let bars = build_validated_bars(row_data, output_start_index)?;
    let step = bucket_step(config.bucket_pct);
    let mut buckets = (|bins: &[ChenChipBin]| -> Result<Vec<ChipBucket>, String> {
        let mut buckets = Vec::with_capacity(bins.len());
        for bin in bins {
            if let Some(origin) = bin.origin {
                origin.validate(bin.main_chip, bin.retail_chip)?;
            }
            if !bin.price_low.is_finite()
                || !bin.price_high.is_finite()
                || !bin.main_chip.is_finite()
                || !bin.retail_chip.is_finite()
                || bin.price_low <= 0.0
                || bin.price_high <= bin.price_low + EPS
            {
                return Err("初始筹码分桶非法，无法续算".to_string());
            }
            buckets.push(ChipBucket {
                origin: bin.origin,
                price_low: bin.price_low,
                price_high: bin.price_high,
                main_chip: bin.main_chip,
                retail_chip: bin.retail_chip,
                rateo: None,
                rateh: None,
                ratel: None,
                ratec: None,
                sell_bias: None,
            });
        }

        for window in buckets.windows(2) {
            if window[0].price_high > window[1].price_low + EPS {
                return Err("初始筹码分桶价格区间重叠，无法续算".to_string());
            }
        }

        normalize_buckets(&mut buckets)?;
        Ok(buckets)
    })(initial_bins)?;
    let len = row_data.trade_dates.len();
    let point_rates = chip_config.sell_uses_point_rates_for_span(len, len - output_start_index);
    let rate_fields = if point_rates || !chip_config.sell_uses_bucket_dynamic_state {
        [false; 4]
    } else {
        chip_config.sell_rate_fields
    };
    if rate_fields.iter().any(|needed| *needed) {
        ensure_bucket_rate_series(&mut buckets, &bars, rate_fields);
    }
    if !initial_main_ratio_history.is_empty() {
        if initial_main_ratio_history.len() != initial_bins.len() {
            return Err("初始MAIN_CHIP_RATIO历史分桶数不匹配".to_string());
        }
        if initial_main_ratio_history
            .iter()
            .any(|history| history.len() != len)
        {
            return Err("初始MAIN_CHIP_RATIO历史长度不匹配".to_string());
        }
    }
    let mut main_ratio_history = if !chip_config.sell_uses_main_ratio_history {
        Vec::new()
    } else if initial_main_ratio_history.is_empty() {
        (0..initial_bins.len())
            .map(|_| Arc::new(vec![None; len]))
            .collect()
    } else {
        initial_main_ratio_history.to_vec()
    };
    let mut base_runtime = row_to_shared_rt(row_data);
    let mut buy_runtime =
        build_new_participant_buy_runtime(&base_runtime, &bars, chip_config.buy_rate_fields)?;
    inject_strategy_expression_caches(&mut base_runtime, chip_config, ChipDirection::Sell)?;
    inject_strategy_expression_caches(&mut buy_runtime, chip_config, ChipDirection::Buy)?;
    let mut snapshots = Vec::with_capacity(len.saturating_sub(output_start_index));

    let mut ledger = ledger::ChipInventoryLedger::default();
    for day_index in output_start_index..len {
        lianghua_model::task::checkpoint()?;
        let Some(bar) = bars[day_index].as_ref() else {
            return Err(format!(
                "{} 缺少有效K线数据",
                row_data.trade_dates[day_index]
            ));
        };

        expand_buckets_for_bar(
            &mut buckets,
            &mut main_ratio_history,
            len,
            bar.low,
            bar.high,
            step,
            &bars,
            rate_fields,
        )?;
        let flow = ledger.settle_day(
            &mut buckets,
            &bars,
            &mut base_runtime,
            &mut buy_runtime,
            chip_config,
            &mut main_ratio_history,
            day_index,
            point_rates,
            feature_state,
            None,
        )?;

        let mut snapshot = build_snapshot(bar, &buckets)?;

        snapshot.flow = Some(flow);
        feature_state.fill_snapshot(&mut snapshot);
        snapshots.push(snapshot);
    }

    Ok(snapshots)
}

#[cfg(test)]
mod tests {
    use crate::data::RowData;
    use crate::data::cyq_chen::ChenChipConfig;
    use crate::data::cyq_chen::EPS;
    use crate::data::cyq_chen::compute_chen_chip_snapshots_from_row_data;
    use crate::data::cyq_chen::round_chen_chip_value;
    use crate::data::cyq_chen::test_support::*;
    use std::collections::HashMap;

    #[test]
    fn stop_chen_replay_between_days() {
        let control = std::sync::Arc::new(lianghua_model::task::TaskControl::default());
        let _active = lianghua_model::task::ActiveTask::enter_isolated(vec![control.clone()]);
        let row = sample_row_data();
        let mut emitted = 0;
        let error = super::replay_chen_chip_snapshots(
            std::borrow::Cow::Borrowed(&row),
            &row.trade_dates[2],
            &sample_config().compile().unwrap(),
            ChenChipConfig {
                warmup_days: 2,
                bucket_pct: 5.0,
            },
            &mut super::ChenChipFeatureState::default(),
            None,
            None,
            true,
            |_| {
                emitted += 1;
                control.request().unwrap();
                Ok(())
            },
        )
        .unwrap_err();
        assert_eq!(emitted, 1);
        assert_eq!(error, control.check().unwrap_err());
    }

    #[test]
    fn chen_chip_rounding_matches_four_decimal_format_semantics() {
        for value in [
            1.23445,
            1.23455,
            1.23425,
            -1.23445,
            -1.23455,
            0.00005,
            -0.00005,
            99.99995,
            100.00005,
            0.03125,
            0.09375,
            549_755_813_888.0,
        ] {
            let expected = format!("{value:.4}")
                .parse::<f64>()
                .expect("formatted value should parse");
            let expected = if expected == 0.0 { 0.0 } else { expected };
            assert_eq!(
                round_chen_chip_value(value).to_bits(),
                expected.to_bits(),
                "value={value:.17}"
            );
        }

        assert_eq!(round_chen_chip_value(-0.0).to_bits(), 0.0_f64.to_bits());
        assert!(round_chen_chip_value(f64::NAN).is_nan());
        assert_eq!(round_chen_chip_value(f64::INFINITY), f64::INFINITY);

        let mut state = 0x9876_5432_10fe_dcba_u64;
        for _ in 0..20_000 {
            state = state
                .wrapping_mul(2_862_933_555_777_941_757)
                .wrapping_add(3_037_000_493);
            let fraction_and_sign = state & !(0x7ff_u64 << 52);
            let exponent = ((state >> 1) % 2047) << 52;
            let value = f64::from_bits(fraction_and_sign | exponent);
            if !value.is_finite() {
                continue;
            }
            let expected = format!("{value:.4}")
                .parse::<f64>()
                .expect("formatted value should parse");
            let expected = if expected == 0.0 { 0.0 } else { expected };
            assert_eq!(
                round_chen_chip_value(value).to_bits(),
                expected.to_bits(),
                "value={value:.17e}"
            );
        }
    }

    #[test]
    fn chen_chip_returns_empty_when_warmup_is_insufficient() {
        let snapshots = compute_chen_chip_snapshots_from_row_data(
            &sample_row_data(),
            "20240104",
            &sample_config(),
            ChenChipConfig {
                warmup_days: 3,
                bucket_pct: 5.0,
            },
        )
        .expect("compute should not fail");

        assert!(snapshots.is_empty());
    }

    #[test]
    fn chen_chip_requires_output_start_date_in_row_data() {
        let error = compute_chen_chip_snapshots_from_row_data(
            &sample_row_data(),
            "20240109",
            &sample_config(),
            ChenChipConfig {
                warmup_days: 2,
                bucket_pct: 5.0,
            },
        )
        .expect_err("missing output_start_date should fail");

        assert!(error.contains("output_start_date"));
    }

    #[test]
    fn chen_chip_computes_main_retail_snapshots_and_expands_buckets() {
        let snapshots = compute_chen_chip_snapshots_from_row_data(
            &sample_row_data(),
            "20240104",
            &sample_config(),
            ChenChipConfig {
                warmup_days: 2,
                bucket_pct: 5.0,
            },
        )
        .expect("compute should succeed");

        assert_eq!(snapshots.len(), 3);
        assert_eq!(snapshots[0].trade_date.as_deref(), Some("20240104"));
        assert!(snapshots[0].main_total > snapshots[0].retail_total);
        assert_close(snapshots[0].total_chips, 100.0);
        assert_close(
            snapshots[0].main_total + snapshots[0].retail_total,
            snapshots[0].total_chips,
        );
        assert!(snapshots[1].max_price >= 11.6);
        assert!(snapshots[1].bins.iter().all(|bin| bin.main_chip >= 0.0));
        assert!(snapshots[1].bins.iter().all(|bin| bin.retail_chip >= 0.0));
        assert_close(
            snapshots[1].total_profit_ratio + snapshots[1].total_trapped_ratio,
            1.0,
        );
        let main_profit_ratio = snapshots[1].main_profit_ratio.unwrap();
        let main_trapped_ratio = snapshots[1].main_trapped_ratio.unwrap();
        let main_avg_cost = snapshots[1].main_avg_cost.unwrap();
        assert_close(main_profit_ratio + main_trapped_ratio, 1.0);
        assert!(main_profit_ratio >= 0.0);
        assert!(main_profit_ratio <= 1.0);
        assert!(main_avg_cost >= snapshots[1].min_price);
        assert!(main_avg_cost <= snapshots[1].max_price);
        assert!(snapshots[1].chip_peak_price >= snapshots[1].min_price);
        assert!(snapshots[1].chip_peak_price <= snapshots[1].max_price);
        assert!(snapshots[1].percent_70.price_low <= snapshots[1].percent_70.price_high);
        assert!(snapshots[1].percent_90.price_low <= snapshots[1].percent_90.price_high);
        assert!(
            snapshots[1].percent_90.price_low <= snapshots[1].percent_70.price_low
                || (snapshots[1].percent_90.price_low - snapshots[1].percent_70.price_low).abs()
                    <= EPS
        );
        assert!(
            snapshots[1].percent_90.price_high >= snapshots[1].percent_70.price_high
                || (snapshots[1].percent_90.price_high - snapshots[1].percent_70.price_high).abs()
                    <= EPS
        );
        assert!(
            snapshots[1]
                .bins
                .iter()
                .any(|bin| bin.price_high > 11.0 && bin.total_chip > 0.0)
        );
    }

    #[test]
    fn chen_chip_initial_state_does_not_use_later_warmup_prices() {
        let row_data = RowData {
            trade_dates: vec![
                "20240102".to_string(),
                "20240103".to_string(),
                "20240104".to_string(),
            ],
            cols: HashMap::from([
                ("O".to_string(), vec![Some(10.0), Some(100.0), Some(100.0)]),
                ("H".to_string(), vec![Some(10.2), Some(102.0), Some(102.0)]),
                ("L".to_string(), vec![Some(9.8), Some(98.0), Some(98.0)]),
                ("C".to_string(), vec![Some(10.0), Some(100.0), Some(100.0)]),
                ("TOR".to_string(), vec![Some(0.0), Some(0.0), Some(0.0)]),
            ]),
        };

        let snapshots = compute_chen_chip_snapshots_from_row_data(
            &row_data,
            "20240104",
            &sample_config(),
            ChenChipConfig {
                warmup_days: 2,
                bucket_pct: 5.0,
            },
        )
        .expect("compute should succeed");

        assert_eq!(snapshots.len(), 1);
        assert!(snapshots[0].max_price >= 102.0);
        assert!(snapshots[0].percent_90.price_high < 20.0);
    }

    #[test]
    fn chen_chip_rejects_invalid_output_turnover() {
        let mut row_data = sample_row_data();
        row_data
            .cols
            .get_mut("TOR")
            .expect("tor")
            .get_mut(2)
            .map(|value| *value = Some(101.0));

        let error = compute_chen_chip_snapshots_from_row_data(
            &row_data,
            "20240104",
            &sample_config(),
            ChenChipConfig {
                warmup_days: 2,
                bucket_pct: 5.0,
            },
        )
        .expect_err("invalid turnover should fail");

        assert!(error.contains("换手率"));
    }
}
