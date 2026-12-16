use crate::trigger_similarity::fingerprint::{
    TemporalKernelWeights, append_temporal_signature_f64, get_temporal_kernel_weights,
    temporal_signature,
};
use crate::trigger_similarity::{
    CHIP_SIMILARITY_WEIGHT, ChannelFingerprint, ChipObservation, EPS, INDICATOR_SIMILARITY_WEIGHT,
    KERNEL_NAMES, MARKET_SIMILARITY_WEIGHT, MarketEnvironment, MarketObservation,
    PRICE_VOLUME_SIMILARITY_WEIGHT, TRIGGER_SIMILARITY_WEIGHT,
};

use std::collections::HashMap;
use std::sync::Arc;
pub(super) fn build_price_volume_channels(
    rows: &[MarketObservation],
    segments: usize,
    market_categories: [f64; 5],
) -> Vec<Option<Vec<f64>>> {
    let mut channels = vec![Vec::new(); 13];
    let mut previous_close: Option<f64> = None;
    for row in rows {
        let normalized_market_cap =
            crate::data::extras::estimate_market_cap(row.amount, row.turnover)
                .map(|value| (value.log10() / 5.0).clamp(0.0, 1.0));
        channels[0].push(row.close.filter(|v| *v > 0.0).map(f64::ln));
        channels[1].push(row.pct_chg);
        channels[2].push(match (row.open, row.close) {
            (Some(o), Some(c)) if o.abs() > EPS => Some((c / o - 1.0) * 100.0),
            _ => None,
        });
        channels[3].push(match (row.low, row.high) {
            (Some(l), Some(h)) if l.abs() > EPS => Some((h / l - 1.0) * 100.0),
            _ => None,
        });
        channels[4].push(match (row.low, row.high, row.close) {
            (Some(l), Some(h), Some(c)) if (h - l).abs() > EPS => Some((c - l) / (h - l)),
            _ => None,
        });
        channels[5].push(row.vol.filter(|v| *v >= 0.0).map(|v| (1.0 + v).ln()));
        channels[6].push(row.amount.filter(|v| *v >= 0.0).map(|v| (1.0 + v).ln()));
        channels[7].push(row.turnover);
        channels[8].push(match (row.net_flow, row.vol) {
            (Some(f), Some(v)) if v.abs() > EPS => Some(f / v),
            _ => None,
        });
        channels[9].push(match (previous_close, row.open) {
            (Some(previous), Some(open)) if previous.abs() > EPS && open.abs() > EPS => {
                Some((open / previous - 1.0) * 100.0)
            }
            _ => None,
        });
        channels[10].push(match (row.open, row.close, row.low, row.high) {
            (Some(open), Some(close), Some(low), Some(high))
                if (high - low).abs() > EPS && high >= open.max(close) =>
            {
                Some((high - open.max(close)) / (high - low))
            }
            _ => None,
        });
        channels[11].push(match (row.open, row.close, row.low, row.high) {
            (Some(open), Some(close), Some(low), Some(high))
                if (high - low).abs() > EPS && low <= open.min(close) =>
            {
                Some((open.min(close) - low) / (high - low))
            }
            _ => None,
        });
        channels[12].push(normalized_market_cap);
        previous_close = row.close.filter(|value| value.is_finite());
    }
    let standardize = [
        true, false, false, false, false, true, true, false, false, false, false, false, false,
    ];
    let mut fingerprints = channels
        .iter()
        .zip(standardize)
        .map(|(series, standardize)| temporal_signature(series, segments, standardize))
        .collect::<Vec<_>>();
    fingerprints.push(Some(market_categories.to_vec()));
    fingerprints
}

pub(super) fn market_category_features(ts_code: &str, stock_name: Option<&str>) -> [f64; 5] {
    let mut features = [0.0; 5];
    let index = match crate::utils::utils::board_category(ts_code, stock_name) {
        "主板" => Some(0),
        "科创板" => Some(1),
        "创业板" => Some(2),
        "北交所" => Some(3),
        "ST" => Some(4),
        _ => None,
    };
    if let Some(index) = index {
        features[index] = 1.0;
    }
    features
}

pub(super) fn build_chip_fingerprint(
    rows: &[ChipObservation],
    segments: usize,
) -> ChannelFingerprint {
    if rows.is_empty() {
        return build_channel_fingerprint(Vec::new());
    }
    let series_list = [
        rows.iter().map(|row| row.q).collect::<Vec<_>>(),
        rows.iter().map(|row| row.g).collect::<Vec<_>>(),
        rows.iter().map(|row| row.u).collect::<Vec<_>>(),
    ];
    // 筹码三维（CYQ_Q / CYQ_G / CYQ_U）既比较窗口内演变形态，也按物理尺度保留绝对区间位置
    // （如成本水下与浮盈区间的同一库存/套牢语义不同）。
    let scales = [(15.0, 10.0), (0.0, 15.0), (50.0, 30.0)];
    let mut channels = Vec::with_capacity(3);
    let mut state_values = Vec::with_capacity(3);
    for (series, (center, scale)) in series_list.iter().zip(scales) {
        channels.push(temporal_signature(series, segments, true));
        let finite = series
            .iter()
            .flatten()
            .copied()
            .filter(|v| v.is_finite())
            .collect::<Vec<_>>();
        let state = if finite.is_empty() {
            None
        } else {
            let mean = finite.iter().sum::<f64>() / finite.len() as f64;
            let latest = *finite.last().unwrap_or(&mean);
            Some([(latest - center) / scale, (mean - center) / scale])
        };
        state_values.push(state);
    }
    let mut fingerprint = build_channel_fingerprint(channels);
    fingerprint.dimension += state_values.iter().flatten().count() * 2;
    fingerprint.has_vectors |= state_values.iter().any(Option::is_some);
    fingerprint.state_values = state_values;
    fingerprint
}

pub(super) fn build_indicator_channels(
    rows: &[MarketObservation],
    count: usize,
    segments: usize,
) -> Vec<Option<Vec<f64>>> {
    (0..count)
        .map(|index| {
            let series = rows
                .iter()
                .map(|row| row.indicators.get(index).copied().flatten())
                .collect::<Vec<_>>();
            temporal_signature(&series, segments, false)
        })
        .collect()
}

pub(super) fn indicator_channel_groups(columns: &[String]) -> Vec<u8> {
    // 已知指标按经济含义归组，自定义字段作为一组；不让字段数量改变组间权重。
    columns
        .iter()
        .map(|name| {
            let name = name.to_ascii_lowercase();
            let family = name
                .split(['_', '.', '('])
                .next()
                .unwrap_or(&name)
                .trim_end_matches(|c: char| c.is_ascii_digit());
            match family {
                "ma" | "ema" | "sma" | "macd" | "dif" | "dea" | "trix" | "dmi" | "adx" => 0,
                "kdj" | "k" | "d" | "j" | "rsi" | "wr" | "cci" | "bias" | "roc" | "mtm" => 1,
                "atr" | "boll" | "std" | "stddev" | "hv" | "volatility" => 2,
                "obv" | "vr" | "vma" | "volume" | "turnover" => 3,
                "flow" | "moneyflow" | "netflow" | "mf" => 4,
                "cyq" | "chip" | "winner" | "cost" => 5,
                _ => 6,
            }
        })
        .collect()
}

pub(super) fn build_indicator_fingerprint(
    rows: &[MarketObservation],
    columns: &[String],
    segments: usize,
) -> ChannelFingerprint {
    let mut fingerprint =
        build_channel_fingerprint(build_indicator_channels(rows, columns.len(), segments));
    fingerprint.channel_groups = indicator_channel_groups(columns);
    fingerprint
}

struct ChannelBuilder {
    channel_offsets: Vec<usize>,
    normalized_values: Vec<f64>,
    channel_states: Vec<u8>,
    dimension: usize,
    has_vectors: bool,
    all_channels_nonzero: bool,
}

impl ChannelBuilder {
    fn with_capacity(channel_count: usize, value_capacity: usize) -> Self {
        let mut channel_offsets = Vec::with_capacity(channel_count + 1);
        channel_offsets.push(0);
        Self {
            channel_offsets,
            normalized_values: Vec::with_capacity(value_capacity),
            channel_states: Vec::with_capacity(channel_count),
            dimension: 0,
            has_vectors: false,
            all_channels_nonzero: channel_count > 0,
        }
    }

    fn push_temporal_f64(
        &mut self,
        values: &[f64],
        segments: usize,
        standardize: bool,
        weights: &TemporalKernelWeights,
    ) {
        let start = self.normalized_values.len();
        if !append_temporal_signature_f64(
            values,
            segments,
            standardize,
            weights,
            &mut self.normalized_values,
        ) {
            self.channel_states.push(0);
            self.all_channels_nonzero = false;
            self.channel_offsets.push(start);
            return;
        }
        let slice = &mut self.normalized_values[start..];
        self.has_vectors = true;
        self.dimension += slice.len();
        let norm = vector_norm(slice);
        if norm <= EPS {
            self.channel_states.push(1);
            self.all_channels_nonzero = false;
            slice.fill(0.0);
        } else {
            self.channel_states.push(2);
            let inv_norm = 1.0 / norm;
            for v in slice.iter_mut() {
                *v *= inv_norm;
            }
        }
        self.channel_offsets.push(self.normalized_values.len());
    }

    fn push_raw_slice(&mut self, values: &[f64]) {
        let start = self.normalized_values.len();
        self.has_vectors = true;
        self.dimension += values.len();
        let norm = vector_norm(values);
        if norm <= EPS {
            self.channel_states.push(1);
            self.all_channels_nonzero = false;
            self.normalized_values
                .extend(std::iter::repeat_n(0.0, values.len()));
        } else {
            self.channel_states.push(2);
            let inv_norm = 1.0 / norm;
            self.normalized_values
                .extend(values.iter().map(|&v| v * inv_norm));
        }
        let _ = start;
        self.channel_offsets.push(self.normalized_values.len());
    }

    fn finish(
        self,
        channel_groups: Vec<u8>,
        state_values: Vec<Option<[f64; 2]>>,
    ) -> ChannelFingerprint {
        let state_dim = state_values.iter().flatten().count() * 2;
        let has_state = state_values.iter().any(Option::is_some);
        ChannelFingerprint {
            channel_groups,
            channel_offsets: self.channel_offsets,
            normalized_values: self.normalized_values,
            state_values,
            channel_states: self.channel_states,
            dimension: self.dimension + state_dim,
            has_vectors: self.has_vectors || has_state,
            all_channels_nonzero: self.all_channels_nonzero,
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn build_price_volume_fingerprint_soa(
    open: &[f64],
    high: &[f64],
    low: &[f64],
    close: &[f64],
    pct_chg: &[f64],
    vol: &[f64],
    amount: &[f64],
    turnover: &[f64],
    net_flow: &[f64],
    segments: usize,
    market_categories: [f64; 5],
    weights: &TemporalKernelWeights,
    scratch: &mut Vec<f64>,
) -> ChannelFingerprint {
    let len = close.len();
    let sig_len = segments + KERNEL_NAMES.len() + 1;
    let mut builder = ChannelBuilder::with_capacity(14, 13 * sig_len + 5);
    scratch.resize(len, f64::NAN);

    // 0: ln(close), standardize=true
    for i in 0..len {
        let c = close[i];
        scratch[i] = if c > 0.0 { c.ln() } else { f64::NAN };
    }
    builder.push_temporal_f64(scratch, segments, true, weights);

    // 1: pct_chg
    builder.push_temporal_f64(pct_chg, segments, false, weights);

    // 2: (close / open - 1) * 100
    for i in 0..len {
        let o = open[i];
        let c = close[i];
        scratch[i] = if o.is_finite() && c.is_finite() && o.abs() > EPS {
            (c / o - 1.0) * 100.0
        } else {
            f64::NAN
        };
    }
    builder.push_temporal_f64(scratch, segments, false, weights);

    // 3: (high / low - 1) * 100
    for i in 0..len {
        let l = low[i];
        let h = high[i];
        scratch[i] = if l.is_finite() && h.is_finite() && l.abs() > EPS {
            (h / l - 1.0) * 100.0
        } else {
            f64::NAN
        };
    }
    builder.push_temporal_f64(scratch, segments, false, weights);

    // 4: (close - low) / (high - low)
    for i in 0..len {
        let l = low[i];
        let h = high[i];
        let c = close[i];
        scratch[i] = if l.is_finite() && h.is_finite() && c.is_finite() && (h - l).abs() > EPS {
            (c - l) / (h - l)
        } else {
            f64::NAN
        };
    }
    builder.push_temporal_f64(scratch, segments, false, weights);

    // 5: ln(1 + vol), standardize=true
    for i in 0..len {
        let v = vol[i];
        scratch[i] = if v >= 0.0 { (1.0 + v).ln() } else { f64::NAN };
    }
    builder.push_temporal_f64(scratch, segments, true, weights);

    // 6: ln(1 + amount), standardize=true
    for i in 0..len {
        let a = amount[i];
        scratch[i] = if a >= 0.0 { (1.0 + a).ln() } else { f64::NAN };
    }
    builder.push_temporal_f64(scratch, segments, true, weights);

    // 7: turnover
    builder.push_temporal_f64(turnover, segments, false, weights);

    // 8: net_flow / vol
    for i in 0..len {
        let f = net_flow[i];
        let v = vol[i];
        scratch[i] = if f.is_finite() && v.is_finite() && v.abs() > EPS {
            f / v
        } else {
            f64::NAN
        };
    }
    builder.push_temporal_f64(scratch, segments, false, weights);

    // 9: gap (open / prev_close - 1) * 100, 首日 prev_close 为 None
    let mut prev_close = f64::NAN;
    for i in 0..len {
        let o = open[i];
        scratch[i] =
            if prev_close.is_finite() && o.is_finite() && prev_close.abs() > EPS && o.abs() > EPS {
                (o / prev_close - 1.0) * 100.0
            } else {
                f64::NAN
            };
        prev_close = if close[i].is_finite() {
            close[i]
        } else {
            f64::NAN
        };
    }
    builder.push_temporal_f64(scratch, segments, false, weights);

    // 10: upper shadow
    for i in 0..len {
        let o = open[i];
        let c = close[i];
        let l = low[i];
        let h = high[i];
        let body_top = o.max(c);
        scratch[i] = if o.is_finite()
            && c.is_finite()
            && l.is_finite()
            && h.is_finite()
            && (h - l).abs() > EPS
            && h >= body_top
        {
            (h - body_top) / (h - l)
        } else {
            f64::NAN
        };
    }
    builder.push_temporal_f64(scratch, segments, false, weights);

    // 11: lower shadow
    for i in 0..len {
        let o = open[i];
        let c = close[i];
        let l = low[i];
        let h = high[i];
        let body_bot = o.min(c);
        scratch[i] = if o.is_finite()
            && c.is_finite()
            && l.is_finite()
            && h.is_finite()
            && (h - l).abs() > EPS
            && l <= body_bot
        {
            (body_bot - l) / (h - l)
        } else {
            f64::NAN
        };
    }
    builder.push_temporal_f64(scratch, segments, false, weights);

    // 12: normalized_market_cap
    for i in 0..len {
        let a = amount[i];
        let t = turnover[i];
        scratch[i] = crate::data::extras::estimate_market_cap(
            a.is_finite().then_some(a),
            t.is_finite().then_some(t),
        )
        .map(|value| (value.log10() / 5.0).clamp(0.0, 1.0))
        .unwrap_or(f64::NAN);
    }
    builder.push_temporal_f64(scratch, segments, false, weights);

    // 13: market categories
    builder.push_raw_slice(&market_categories);
    builder.finish(vec![0; 14], Vec::new())
}

pub(super) fn build_chip_fingerprint_soa(
    q: &[f64],
    g: &[f64],
    u: &[f64],
    segments: usize,
) -> ChannelFingerprint {
    if q.is_empty() {
        return build_channel_fingerprint(Vec::new());
    }
    let weights = get_temporal_kernel_weights(q.len());
    let sig_len = segments + KERNEL_NAMES.len() + 1;
    let mut builder = ChannelBuilder::with_capacity(3, 3 * sig_len);
    let scales = [(15.0, 10.0), (0.0, 15.0), (50.0, 30.0)];
    let mut state_values = Vec::with_capacity(3);
    for (series, (center, scale)) in [q, g, u].into_iter().zip(scales) {
        builder.push_temporal_f64(series, segments, true, &weights);
        let mut sum = 0.0;
        let mut count = 0usize;
        let mut latest = f64::NAN;
        for &v in series {
            if v.is_finite() {
                sum += v;
                count += 1;
                latest = v;
            }
        }
        let state = if count == 0 {
            None
        } else {
            let mean = sum / count as f64;
            Some([(latest - center) / scale, (mean - center) / scale])
        };
        state_values.push(state);
    }
    builder.finish(vec![0; 3], state_values)
}

pub(super) fn build_indicator_fingerprint_soa(
    indicators: &[Vec<f64>],
    start: usize,
    end: usize,
    channel_groups: &[u8],
    segments: usize,
    weights: &TemporalKernelWeights,
) -> ChannelFingerprint {
    let count = indicators.len();
    let sig_len = segments + KERNEL_NAMES.len() + 1;
    let mut builder = ChannelBuilder::with_capacity(count, count * sig_len);
    for series in indicators {
        builder.push_temporal_f64(&series[start..end], segments, false, weights);
    }
    builder.finish(channel_groups.to_vec(), Vec::new())
}

pub(super) fn build_environment_fingerprint_map(
    environment: &MarketEnvironment,
    all_trade_dates: &[String],
    window_trade_days: usize,
    segments: usize,
) -> HashMap<String, ChannelFingerprint> {
    all_trade_dates
        .iter()
        .enumerate()
        .map(|(end_index, end_date)| {
            let start_index = (end_index + 1).saturating_sub(window_trade_days);
            (end_date.clone(), {
                let window_dates = &all_trade_dates[start_index..=end_index];
                let mut channels = Vec::with_capacity(environment.channel_count);
                let mut state_values = Vec::with_capacity(environment.channel_count);
                for index in 0..environment.channel_count {
                    let series = window_dates
                        .iter()
                        .map(|date| {
                            environment
                                .by_date
                                .get(date)
                                .and_then(|values| values.get(index))
                                .copied()
                                .flatten()
                        })
                        .collect::<Vec<_>>();
                    channels.push(temporal_signature(&series, segments, true));
                    let values = series
                        .iter()
                        .flatten()
                        .copied()
                        .filter(|value| {
                            value.is_finite() && (!matches!(index, 2 | 6) || *value >= 0.0)
                        })
                        .map(|value| {
                            if matches!(index, 2 | 6) {
                                value.ln_1p()
                            } else {
                                value
                            }
                        })
                        .collect::<Vec<_>>();
                    let state = if values.len() < 2 {
                        None
                    } else {
                        let mean = values.iter().sum::<f64>() / values.len() as f64;
                        let std = (values
                            .iter()
                            .map(|value| (value - mean).powi(2))
                            .sum::<f64>()
                            / values.len() as f64)
                            .sqrt();
                        // 状态保留数值幅度，绝对涨跌与换手率用log1p压缩长尾，不做窗口归一化。
                        // 成交额仍使用窗口之前的历史基线，避免长期市场扩容让绝对量额不可比。
                        let (center, scale) = match index {
                            3 => (0.5, 0.25),
                            4 => (0.0, 0.1),
                            5 => {
                                let previous = all_trade_dates
                                    [start_index.saturating_sub(252)..start_index]
                                    .iter()
                                    .filter_map(|date| {
                                        environment
                                            .by_date
                                            .get(date)
                                            .and_then(|values| values.get(index))
                                            .copied()
                                            .flatten()
                                    })
                                    .filter(|value| value.is_finite())
                                    .collect::<Vec<_>>();
                                if previous.is_empty() {
                                    state_values.push(None);
                                    continue;
                                }
                                (previous.iter().sum::<f64>() / previous.len() as f64, 1.0)
                            }
                            _ => (0.0, 1.0),
                        };
                        Some([(mean - center) / scale, std / scale])
                    };
                    state_values.push(state);
                }
                let mut fingerprint = build_channel_fingerprint(channels);
                fingerprint.dimension += state_values.iter().flatten().count() * 2;
                fingerprint.has_vectors |= state_values.iter().any(Option::is_some);
                fingerprint.state_values = state_values;
                fingerprint
            })
        })
        .collect()
}

#[cfg(test)]
pub(super) fn cosine_similarity(left: &[f64], right: &[f64]) -> f64 {
    cosine_similarity_with_norms(left, right, vector_norm(left), vector_norm(right))
}

#[inline]
pub(super) fn scalar_dot_product(left: &[f64], right: &[f64]) -> f64 {
    left.iter().zip(right).map(|(a, b)| a * b).sum()
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn avx2_dot_product(left: &[f64], right: &[f64]) -> f64 {
    use std::arch::x86_64::{
        _mm_add_pd, _mm_cvtsd_f64, _mm_unpackhi_pd, _mm256_add_pd, _mm256_castpd256_pd128,
        _mm256_extractf128_pd, _mm256_loadu_pd, _mm256_mul_pd, _mm256_setzero_pd,
    };

    let len = left.len().min(right.len());
    let vectorized_len = len / 4 * 4;
    let mut accumulator = _mm256_setzero_pd();
    let mut index = 0;
    while index < vectorized_len {
        let left_values = unsafe { _mm256_loadu_pd(left.as_ptr().add(index)) };
        let right_values = unsafe { _mm256_loadu_pd(right.as_ptr().add(index)) };
        accumulator = _mm256_add_pd(accumulator, _mm256_mul_pd(left_values, right_values));
        index += 4;
    }
    let low = _mm256_castpd256_pd128(accumulator);
    let high = _mm256_extractf128_pd(accumulator, 1);
    let pair_sums = _mm_add_pd(low, high);
    let mut sum = _mm_cvtsd_f64(pair_sums) + _mm_cvtsd_f64(_mm_unpackhi_pd(pair_sums, pair_sums));
    while index < len {
        sum += left[index] * right[index];
        index += 1;
    }
    sum
}

#[cfg(target_arch = "x86_64")]
#[inline]
fn has_avx2() -> bool {
    static HAS_AVX2: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *HAS_AVX2.get_or_init(|| std::arch::is_x86_feature_detected!("avx2"))
}

#[inline]
pub(super) fn dot_product(left: &[f64], right: &[f64]) -> f64 {
    #[cfg(target_arch = "x86_64")]
    if has_avx2() {
        return unsafe { avx2_dot_product(left, right) };
    }
    scalar_dot_product(left, right)
}

#[inline]
fn scalar_dot_product_f32(left: &[f32], right: &[f32]) -> f32 {
    left.iter().zip(right).map(|(a, b)| a * b).sum()
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn avx2_dot_product_f32(left: &[f32], right: &[f32]) -> f32 {
    use std::arch::x86_64::{
        _mm_add_ps, _mm_add_ss, _mm_cvtss_f32, _mm_movehl_ps, _mm_shuffle_ps, _mm256_add_ps,
        _mm256_castps256_ps128, _mm256_extractf128_ps, _mm256_loadu_ps, _mm256_mul_ps,
        _mm256_setzero_ps,
    };

    let len = left.len().min(right.len());
    let vectorized_len = len / 8 * 8;
    let mut acc0 = _mm256_setzero_ps();
    let mut acc1 = _mm256_setzero_ps();
    let mut index = 0;
    let unrolled_len = len / 16 * 16;
    while index < unrolled_len {
        let l0 = unsafe { _mm256_loadu_ps(left.as_ptr().add(index)) };
        let r0 = unsafe { _mm256_loadu_ps(right.as_ptr().add(index)) };
        let l1 = unsafe { _mm256_loadu_ps(left.as_ptr().add(index + 8)) };
        let r1 = unsafe { _mm256_loadu_ps(right.as_ptr().add(index + 8)) };
        acc0 = _mm256_add_ps(acc0, _mm256_mul_ps(l0, r0));
        acc1 = _mm256_add_ps(acc1, _mm256_mul_ps(l1, r1));
        index += 16;
    }
    if index < vectorized_len {
        let l0 = unsafe { _mm256_loadu_ps(left.as_ptr().add(index)) };
        let r0 = unsafe { _mm256_loadu_ps(right.as_ptr().add(index)) };
        acc0 = _mm256_add_ps(acc0, _mm256_mul_ps(l0, r0));
        index += 8;
    }
    let acc = _mm256_add_ps(acc0, acc1);
    let low = _mm256_castps256_ps128(acc);
    let high = _mm256_extractf128_ps(acc, 1);
    let sum128 = _mm_add_ps(low, high);
    let shuf = _mm_movehl_ps(sum128, sum128);
    let sums = _mm_add_ps(sum128, shuf);
    let shuf2 = _mm_shuffle_ps(sums, sums, 0x1);
    let mut sum = _mm_cvtss_f32(_mm_add_ss(sums, shuf2));
    while index < len {
        sum += left[index] * right[index];
        index += 1;
    }
    sum
}

#[inline]
pub(super) fn dot_product_f32(left: &[f32], right: &[f32]) -> f32 {
    #[cfg(target_arch = "x86_64")]
    if has_avx2() {
        return unsafe { avx2_dot_product_f32(left, right) };
    }
    scalar_dot_product_f32(left, right)
}

pub(super) fn vector_norm(values: &[f64]) -> f64 {
    dot_product(values, values).sqrt()
}

pub(super) fn cosine_similarity_with_norms(
    left: &[f64],
    right: &[f64],
    left_norm: f64,
    right_norm: f64,
) -> f64 {
    if left.len() != right.len() || left.is_empty() {
        return 0.0;
    }
    let dot = dot_product(left, right);
    if left_norm <= EPS && right_norm <= EPS {
        100.0
    } else if left_norm <= EPS || right_norm <= EPS {
        0.0
    } else {
        (50.0 * (1.0 + dot / (left_norm * right_norm))).clamp(0.0, 100.0)
    }
}

pub(super) fn build_channel_fingerprint(vectors: Vec<Option<Vec<f64>>>) -> ChannelFingerprint {
    let mut channel_offsets = Vec::with_capacity(vectors.len() + 1);
    let mut normalized_values = Vec::with_capacity(
        vectors
            .iter()
            .filter_map(|vector| vector.as_ref().map(Vec::len))
            .sum(),
    );
    let mut channel_states = Vec::with_capacity(vectors.len());
    let mut has_vectors = false;
    let mut all_channels_nonzero = !vectors.is_empty();
    let mut dimension = 0;
    channel_offsets.push(0);
    for vector in vectors {
        let Some(vector) = vector else {
            channel_states.push(0);
            all_channels_nonzero = false;
            channel_offsets.push(normalized_values.len());
            continue;
        };
        has_vectors = true;
        dimension += vector.len();
        let norm = vector_norm(&vector);
        if norm <= EPS {
            channel_states.push(1);
            all_channels_nonzero = false;
            normalized_values.extend(std::iter::repeat_n(0.0, vector.len()));
        } else {
            channel_states.push(2);
            normalized_values.extend(vector.into_iter().map(|value| value / norm));
        }
        channel_offsets.push(normalized_values.len());
    }
    ChannelFingerprint {
        channel_groups: vec![0; channel_states.len()],
        channel_offsets,
        normalized_values,
        state_values: Vec::new(),
        channel_states,
        dimension,
        has_vectors,
        all_channels_nonzero,
    }
}

pub(super) fn share_environment_fingerprints(
    fingerprints: HashMap<String, ChannelFingerprint>,
) -> HashMap<String, Arc<ChannelFingerprint>> {
    fingerprints
        .into_iter()
        .map(|(trade_date, fingerprint)| (trade_date, Arc::new(fingerprint)))
        .collect()
}

pub(super) fn cached_channel_similarity(
    target: &ChannelFingerprint,
    candidate: &ChannelFingerprint,
) -> Option<f64> {
    if target.all_channels_nonzero
        && candidate.all_channels_nonzero
        && target.channel_offsets == candidate.channel_offsets
        && target.channel_groups.iter().all(|group| *group == 0)
        && candidate.channel_groups.iter().all(|group| *group == 0)
    {
        let mut count = target.channel_states.len();
        let mut sum = if count > 0 {
            let cosine_sum = dot_product(&target.normalized_values, &candidate.normalized_values);
            50.0 * (count as f64 + cosine_sum)
        } else {
            0.0
        };
        for (left, right) in target.state_values.iter().zip(&candidate.state_values) {
            if let (Some(left), Some(right)) = (left, right) {
                let distance = (left[0] - right[0]).hypot(left[1] - right[1]);
                sum += 100.0 / (1.0 + distance);
                count += 1;
            }
        }
        return (count > 0).then(|| (sum / count as f64).clamp(0.0, 100.0));
    }

    let mut group_sums = [0.0; 7];
    let mut group_counts = [0_usize; 7];
    for index in 0..target
        .channel_states
        .len()
        .min(candidate.channel_states.len())
    {
        let left_state = target.channel_states[index];
        let right_state = candidate.channel_states[index];
        if left_state == 0 || right_state == 0 {
            continue;
        }
        let left = &target.normalized_values
            [target.channel_offsets[index]..target.channel_offsets[index + 1]];
        let right = &candidate.normalized_values
            [candidate.channel_offsets[index]..candidate.channel_offsets[index + 1]];
        let score = if left.len() != right.len() || left.is_empty() {
            0.0
        } else if left_state == 1 && right_state == 1 {
            100.0
        } else if left_state == 1 || right_state == 1 {
            0.0
        } else {
            (50.0 * (1.0 + dot_product(left, right))).clamp(0.0, 100.0)
        };
        let group = usize::from(target.channel_groups[index]);
        group_sums[group] += score;
        group_counts[group] += 1;
    }
    for (left, right) in target.state_values.iter().zip(&candidate.state_values) {
        if let (Some(left), Some(right)) = (left, right) {
            let distance = (left[0] - right[0]).hypot(left[1] - right[1]);
            group_sums[0] += 100.0 / (1.0 + distance);
            group_counts[0] += 1;
        }
    }
    let groups = group_counts.iter().filter(|count| **count > 0).count();
    (groups > 0).then(|| {
        group_sums
            .iter()
            .zip(group_counts)
            .filter(|(_, count)| *count > 0)
            .map(|(sum, count)| sum / count as f64)
            .sum::<f64>()
            / groups as f64
    })
}

pub(super) fn final_similarity(
    trigger: Option<f64>,
    chip: Option<f64>,
    price: Option<f64>,
    indicator: Option<f64>,
    market: Option<f64>,
) -> f64 {
    let mut total = 0.0;
    let mut weight = 0.0;
    for (score, w) in [
        (trigger, TRIGGER_SIMILARITY_WEIGHT),
        (chip, CHIP_SIMILARITY_WEIGHT),
        (price, PRICE_VOLUME_SIMILARITY_WEIGHT),
        (indicator, INDICATOR_SIMILARITY_WEIGHT),
        (market, MARKET_SIMILARITY_WEIGHT),
    ] {
        if let Some(score) = score {
            total += score * w;
            weight += w;
        }
    }
    if weight <= EPS { 0.0 } else { total / weight }
}

pub(super) struct PackedChannelMatrix {
    num_channels: usize,
    num_states: usize,
    vec_stride: usize,
    channel_offsets: Vec<usize>,
    channel_groups: Vec<u8>,
    all_group_zero: bool,
    group_counts: [usize; 7],
    active_groups: usize,
    values: Vec<f32>,
    states: Vec<u8>,
    state_vals: Vec<[f32; 2]>,
    state_valid: Vec<u8>,
    all_nonzero: Vec<u8>,
    fallback: Vec<u8>,
}

pub(super) struct PackedTargetChannel {
    compatible: bool,
    all_nonzero: bool,
    raw_values: Vec<f32>,
    weighted_values: Vec<f32>,
    states: Vec<u8>,
    state_vals: Vec<[f32; 2]>,
    state_valid: Vec<u8>,
}

impl PackedChannelMatrix {
    pub(super) fn build<'a>(
        count: usize,
        mut get_fp: impl FnMut(usize) -> &'a ChannelFingerprint,
    ) -> Self {
        let mut num_channels = 0usize;
        let mut num_states = 0usize;
        let mut channel_groups = Vec::<u8>::new();
        let mut channel_lens = Vec::<usize>::new();

        for i in 0..count {
            let fp = get_fp(i);
            if !fp.has_vectors {
                continue;
            }
            if num_channels == 0 && !fp.channel_states.is_empty() {
                num_channels = fp.channel_states.len();
                channel_groups = fp.channel_groups.clone();
                channel_lens = vec![0usize; num_channels];
            }
            if num_states == 0 && !fp.state_values.is_empty() {
                num_states = fp.state_values.len();
            }
            if fp.channel_states.len() == num_channels {
                for c in 0..num_channels {
                    let len = fp.channel_offsets[c + 1] - fp.channel_offsets[c];
                    if len > 0 && channel_lens[c] == 0 {
                        channel_lens[c] = len;
                    }
                }
            }
            if num_channels > 0 && channel_lens.iter().all(|&l| l > 0) && num_states > 0 {
                break;
            }
        }

        let mut channel_offsets = Vec::with_capacity(num_channels + 1);
        channel_offsets.push(0);
        for &len in &channel_lens {
            channel_offsets.push(channel_offsets.last().copied().unwrap_or(0) + len);
        }
        let vec_stride = *channel_offsets.last().unwrap_or(&0);
        let mut group_counts = [0usize; 7];
        for &g in &channel_groups {
            group_counts[usize::from(g)] += 1;
        }
        let active_groups = group_counts.iter().filter(|&&c| c > 0).count();
        let all_group_zero = channel_groups.iter().all(|&g| g == 0);

        let mut values = vec![0.0f32; count * vec_stride];
        let mut states = vec![0u8; count * num_channels];
        let mut state_vals = vec![[0.0f32; 2]; count * num_states];
        let mut state_valid = vec![0u8; count * num_states];
        let mut all_nonzero = vec![0u8; count];
        let mut fallback = vec![0u8; count];

        for i in 0..count {
            let fp = get_fp(i);
            if !fp.has_vectors {
                continue;
            }
            if fp.channel_states.len() != num_channels
                || fp.channel_groups != channel_groups
                || fp.state_values.len() != num_states
            {
                fallback[i] = 1;
                continue;
            }
            let mut ok = true;
            let val_base = i * vec_stride;
            let st_base = i * num_channels;
            let mut all_nz = num_channels > 0;
            for c in 0..num_channels {
                let st = fp.channel_states[c];
                states[st_base + c] = st;
                if st != 2 {
                    all_nz = false;
                }
                let src_start = fp.channel_offsets[c];
                let src_end = fp.channel_offsets[c + 1];
                let src_len = src_end - src_start;
                if st == 0 {
                    continue;
                }
                if src_len != channel_lens[c] {
                    ok = false;
                    break;
                }
                if st == 2 {
                    let dst_start = val_base + channel_offsets[c];
                    for (k, &v) in fp.normalized_values[src_start..src_end].iter().enumerate() {
                        values[dst_start + k] = v as f32;
                    }
                }
            }
            if !ok {
                fallback[i] = 1;
                continue;
            }
            all_nonzero[i] = u8::from(all_nz);
            let sv_base = i * num_states;
            for (s, sv) in fp.state_values.iter().enumerate() {
                if let Some(pair) = sv {
                    state_vals[sv_base + s] = [pair[0] as f32, pair[1] as f32];
                    state_valid[sv_base + s] = 1;
                }
            }
        }

        Self {
            num_channels,
            num_states,
            vec_stride,
            channel_offsets,
            channel_groups,
            all_group_zero,
            group_counts,
            active_groups,
            values,
            states,
            state_vals,
            state_valid,
            all_nonzero,
            fallback,
        }
    }

    pub(super) fn prepare_target(&self, fp: &ChannelFingerprint) -> PackedTargetChannel {
        if !fp.has_vectors
            || fp.channel_states.len() != self.num_channels
            || fp.channel_groups != self.channel_groups
            || fp.state_values.len() != self.num_states
        {
            return PackedTargetChannel {
                compatible: false,
                all_nonzero: false,
                raw_values: Vec::new(),
                weighted_values: Vec::new(),
                states: Vec::new(),
                state_vals: Vec::new(),
                state_valid: Vec::new(),
            };
        }
        let mut raw_values = vec![0.0f32; self.vec_stride];
        let mut states = vec![0u8; self.num_channels];
        let mut all_nz = self.num_channels > 0;
        for c in 0..self.num_channels {
            let st = fp.channel_states[c];
            states[c] = st;
            if st != 2 {
                all_nz = false;
            }
            let src_start = fp.channel_offsets[c];
            let src_end = fp.channel_offsets[c + 1];
            let expected_len = self.channel_offsets[c + 1] - self.channel_offsets[c];
            if st == 0 {
                continue;
            }
            if src_end - src_start != expected_len {
                return PackedTargetChannel {
                    compatible: false,
                    all_nonzero: false,
                    raw_values: Vec::new(),
                    weighted_values: Vec::new(),
                    states: Vec::new(),
                    state_vals: Vec::new(),
                    state_valid: Vec::new(),
                };
            }
            if st == 2 {
                let dst_start = self.channel_offsets[c];
                for (k, &v) in fp.normalized_values[src_start..src_end].iter().enumerate() {
                    raw_values[dst_start + k] = v as f32;
                }
            }
        }
        let weighted_values =
            if all_nz && !self.all_group_zero && self.num_states == 0 && self.active_groups > 0 {
                let mut wv = raw_values.clone();
                for c in 0..self.num_channels {
                    let g = usize::from(self.channel_groups[c]);
                    let scale = 50.0f32 / (self.active_groups as f32 * self.group_counts[g] as f32);
                    let start = self.channel_offsets[c];
                    let end = self.channel_offsets[c + 1];
                    for val in &mut wv[start..end] {
                        *val *= scale;
                    }
                }
                wv
            } else {
                Vec::new()
            };
        let mut state_vals = vec![[0.0f32; 2]; self.num_states];
        let mut state_valid = vec![0u8; self.num_states];
        for (s, sv) in fp.state_values.iter().enumerate() {
            if let Some(pair) = sv {
                state_vals[s] = [pair[0] as f32, pair[1] as f32];
                state_valid[s] = 1;
            }
        }
        PackedTargetChannel {
            compatible: true,
            all_nonzero: all_nz,
            raw_values,
            weighted_values,
            states,
            state_vals,
            state_valid,
        }
    }

    #[inline]
    pub(super) fn uses_fallback(&self, candidate_index: usize) -> bool {
        self.fallback[candidate_index] != 0
    }

    #[inline]
    pub(super) fn similarity(
        &self,
        target: &PackedTargetChannel,
        target_fp: &ChannelFingerprint,
        candidate_index: usize,
        candidate_fp: &ChannelFingerprint,
    ) -> Option<f64> {
        if !target.compatible || self.fallback[candidate_index] != 0 {
            return cached_channel_similarity(target_fp, candidate_fp);
        }
        let val_base = candidate_index * self.vec_stride;
        let cand_vals = &self.values[val_base..val_base + self.vec_stride];
        if target.all_nonzero && self.all_nonzero[candidate_index] != 0 {
            if self.all_group_zero {
                let mut count = self.num_channels;
                let mut sum = if count > 0 {
                    let cosine_sum = dot_product_f32(&target.raw_values, cand_vals) as f64;
                    50.0 * (count as f64 + cosine_sum)
                } else {
                    0.0
                };
                if self.num_states > 0 {
                    let sv_base = candidate_index * self.num_states;
                    for s in 0..self.num_states {
                        if target.state_valid[s] != 0 && self.state_valid[sv_base + s] != 0 {
                            let l = target.state_vals[s];
                            let r = self.state_vals[sv_base + s];
                            let dist = ((l[0] - r[0]) as f64).hypot((l[1] - r[1]) as f64);
                            sum += 100.0 / (1.0 + dist);
                            count += 1;
                        }
                    }
                }
                return (count > 0).then(|| (sum / count as f64).clamp(0.0, 100.0));
            } else if !target.weighted_values.is_empty() {
                let weighted_dot = dot_product_f32(&target.weighted_values, cand_vals) as f64;
                return Some((50.0 + weighted_dot).clamp(0.0, 100.0));
            }
        }

        let st_base = candidate_index * self.num_channels;
        let cand_states = &self.states[st_base..st_base + self.num_channels];
        let mut group_sums = [0.0f64; 7];
        let mut group_counts = [0usize; 7];
        for c in 0..self.num_channels {
            let ls = target.states[c];
            let rs = cand_states[c];
            if ls == 0 || rs == 0 {
                continue;
            }
            let start = self.channel_offsets[c];
            let end = self.channel_offsets[c + 1];
            let score = if start == end {
                0.0
            } else if ls == 1 && rs == 1 {
                100.0
            } else if ls == 1 || rs == 1 {
                0.0
            } else {
                let dot =
                    dot_product_f32(&target.raw_values[start..end], &cand_vals[start..end]) as f64;
                (50.0 * (1.0 + dot)).clamp(0.0, 100.0)
            };
            let g = usize::from(self.channel_groups[c]);
            group_sums[g] += score;
            group_counts[g] += 1;
        }
        if self.num_states > 0 {
            let sv_base = candidate_index * self.num_states;
            for s in 0..self.num_states {
                if target.state_valid[s] != 0 && self.state_valid[sv_base + s] != 0 {
                    let l = target.state_vals[s];
                    let r = self.state_vals[sv_base + s];
                    let dist = ((l[0] - r[0]) as f64).hypot((l[1] - r[1]) as f64);
                    group_sums[0] += 100.0 / (1.0 + dist);
                    group_counts[0] += 1;
                }
            }
        }
        let groups = group_counts.iter().filter(|&&c| c > 0).count();
        (groups > 0).then(|| {
            group_sums
                .iter()
                .zip(group_counts)
                .filter(|(_, count)| *count > 0)
                .map(|(sum, count)| sum / count as f64)
                .sum::<f64>()
                / groups as f64
        })
    }
}

#[cfg(test)]
mod tests {
    use crate::trigger_similarity::ANCHOR_CHUNK_SIZE;
    use crate::trigger_similarity::CHIP_SIMILARITY_WEIGHT;
    use crate::trigger_similarity::ChipObservation;
    use crate::trigger_similarity::INDICATOR_SIMILARITY_WEIGHT;
    use crate::trigger_similarity::MARKET_SIMILARITY_WEIGHT;
    use crate::trigger_similarity::MarketObservation;
    use crate::trigger_similarity::PRICE_VOLUME_SIMILARITY_WEIGHT;
    use crate::trigger_similarity::TRIGGER_SIMILARITY_WEIGHT;
    use crate::trigger_similarity::channel::build_channel_fingerprint;
    use crate::trigger_similarity::channel::build_chip_fingerprint;
    use crate::trigger_similarity::channel::build_environment_fingerprint_map;
    use crate::trigger_similarity::channel::build_price_volume_channels;
    use crate::trigger_similarity::channel::cached_channel_similarity;
    use crate::trigger_similarity::channel::cosine_similarity;
    use crate::trigger_similarity::channel::dot_product;
    use crate::trigger_similarity::channel::final_similarity;
    use crate::trigger_similarity::channel::market_category_features;
    use crate::trigger_similarity::channel::scalar_dot_product;
    use crate::trigger_similarity::channel::share_environment_fingerprints;
    use crate::trigger_similarity::load::load_all_trade_dates;
    use crate::trigger_similarity::load::load_market_environment;
    use crate::trigger_similarity::load::load_market_schema;
    use crate::trigger_similarity::load::open_result_conn;
    use crate::trigger_similarity::ranking::samples::build_ranking_samples_for_chunk;
    use crate::trigger_similarity::ranking::samples::load_history_anchors;
    use crate::trigger_similarity::sample::load_benchmark_rows;

    use std::collections::HashMap;

    #[test]
    fn market_fingerprints_retain_level_and_use_only_past_observations() {
        let dates: Vec<String> = (1..=3).map(|day| format!("202401{day:02}")).collect();
        let mut falling = crate::trigger_similarity::MarketEnvironment {
            channel_count: 1,
            by_date: dates
                .iter()
                .enumerate()
                .map(|(index, date)| (date.clone(), vec![Some(index as f64 - 2.0)]))
                .collect(),
        };
        let rising = crate::trigger_similarity::MarketEnvironment {
            channel_count: 1,
            by_date: dates
                .iter()
                .enumerate()
                .map(|(index, date)| (date.clone(), vec![Some(index as f64)]))
                .collect(),
        };
        let left = build_environment_fingerprint_map(&falling, &dates, 3, 2);
        let right = build_environment_fingerprint_map(&rising, &dates, 3, 2);
        assert_eq!(
            left[&dates[2]].normalized_values,
            right[&dates[2]].normalized_values
        );
        assert!(cached_channel_similarity(&left[&dates[2]], &right[&dates[2]]).unwrap() < 99.0);
        falling.by_date.insert(dates[2].clone(), vec![Some(1000.0)]);
        let revised = build_environment_fingerprint_map(&falling, &dates, 3, 2);
        assert_eq!(
            revised[&dates[1]].normalized_values,
            left[&dates[1]].normalized_values
        );
        assert_eq!(
            revised[&dates[1]].state_values,
            left[&dates[1]].state_values
        );
    }

    #[test]
    fn market_states_distinguish_positive_levels_and_volatility() {
        let dates = vec!["20240101".to_string(), "20240102".to_string()];
        for (channel, low, high) in [(2, 1.0, 4.0), (3, 0.3, 0.7), (6, 3.0, 10.0)] {
            let fingerprints = [low, (low + high) / 2.0, high].map(|level| {
                let mut values = vec![None; 7];
                values[channel] = Some(level);
                let environment = crate::trigger_similarity::MarketEnvironment {
                    channel_count: 7,
                    by_date: dates
                        .iter()
                        .map(|date| (date.clone(), values.clone()))
                        .collect(),
                };
                build_environment_fingerprint_map(&environment, &dates, 2, 2)
                    .remove(&dates[1])
                    .unwrap()
            });
            let equal = cached_channel_similarity(&fingerprints[0], &fingerprints[0]).unwrap();
            let near = cached_channel_similarity(&fingerprints[0], &fingerprints[1]).unwrap();
            let far = cached_channel_similarity(&fingerprints[0], &fingerprints[2]).unwrap();
            assert_eq!(equal, 100.0);
            assert!(
                equal > near && near > far && far < 75.0,
                "channel={channel}: {near}, {far}"
            );
        }
        let fingerprints = [1.0, 3.0].map(|amplitude| {
            let environment = crate::trigger_similarity::MarketEnvironment {
                channel_count: 1,
                by_date: HashMap::from([
                    (dates[0].clone(), vec![Some(-amplitude)]),
                    (dates[1].clone(), vec![Some(amplitude)]),
                ]),
            };
            build_environment_fingerprint_map(&environment, &dates, 2, 2)
                .remove(&dates[1])
                .unwrap()
        });
        assert_eq!(
            fingerprints[0].normalized_values,
            fingerprints[1].normalized_values
        );
        assert!(cached_channel_similarity(&fingerprints[0], &fingerprints[1]).unwrap() < 75.0);
    }

    #[test]
    fn duplicate_indicator_columns_do_not_change_family_weights() {
        let mut target =
            build_channel_fingerprint(vec![Some(vec![1.0, 0.0]), Some(vec![0.0, 1.0])]);
        let mut candidate =
            build_channel_fingerprint(vec![Some(vec![1.0, 0.0]), Some(vec![1.0, 0.0])]);
        target.channel_groups = vec![0, 1];
        candidate.channel_groups = vec![0, 1];
        let expected = cached_channel_similarity(&target, &candidate);
        let mut target = build_channel_fingerprint(vec![
            Some(vec![1.0, 0.0]),
            Some(vec![1.0, 0.0]),
            Some(vec![0.0, 1.0]),
        ]);
        let mut candidate = build_channel_fingerprint(vec![
            Some(vec![1.0, 0.0]),
            Some(vec![1.0, 0.0]),
            Some(vec![1.0, 0.0]),
        ]);
        target.channel_groups = vec![0, 0, 1];
        candidate.channel_groups = vec![0, 0, 1];
        assert_eq!(cached_channel_similarity(&target, &candidate), expected);
    }

    #[test]
    fn cached_channels_preserve_missing_zero_and_mismatched_vector_scores() {
        let channels = vec![
            None,
            Some(vec![]),
            Some(vec![0.0; 3]),
            Some(vec![1.0, -2.0, 3.0]),
            Some(vec![-1.0, 2.0, -3.0]),
            Some(vec![1.0, 2.0]),
        ];
        for left in &channels {
            for right in &channels {
                let target = crate::trigger_similarity::channel::build_channel_fingerprint(vec![
                    left.clone(),
                    None,
                    Some(vec![0.0; 3]),
                ]);
                let candidate =
                    crate::trigger_similarity::channel::build_channel_fingerprint(vec![
                        right.clone(),
                        Some(vec![1.0]),
                        Some(vec![1.0; 3]),
                    ]);
                let expected = match (left, right) {
                    (Some(a), Some(b)) => Some((cosine_similarity(a, b) + 0.0) / 2.0),
                    _ => Some(0.0),
                };
                let actual = crate::trigger_similarity::channel::cached_channel_similarity(
                    &target, &candidate,
                )
                .expect("both sides carry the shared channel");
                let expected = expected.expect("shared channel always yields a score");
                assert!(
                    (actual - expected).abs() <= 1e-12,
                    "actual={actual}, expected={expected}"
                );
            }
        }
        let missing = crate::trigger_similarity::channel::build_channel_fingerprint(vec![None]);
        let present =
            crate::trigger_similarity::channel::build_channel_fingerprint(vec![Some(vec![1.0])]);
        assert_eq!(
            crate::trigger_similarity::channel::cached_channel_similarity(&missing, &present),
            None
        );

        let packed_target =
            build_channel_fingerprint(vec![Some(vec![3.0, 4.0]), Some(vec![0.0, 0.0]), None]);
        let packed_candidate = build_channel_fingerprint(vec![
            Some(vec![4.0, 3.0]),
            Some(vec![0.0, 0.0]),
            Some(vec![1.0, 2.0]),
        ]);
        assert!(
            (cached_channel_similarity(&packed_target, &packed_candidate).expect("similarity")
                - 99.0)
                .abs()
                < 1e-9
        );
    }

    #[test]
    fn vectorized_dot_product_keeps_f64_accuracy() {
        for len in 0..=65 {
            let left = (0..len)
                .map(|index| (index as f64 * 0.137).sin() * 1_000.0)
                .collect::<Vec<_>>();
            let right = (0..len)
                .map(|index| (index as f64 * 0.193).cos() / 7.0)
                .collect::<Vec<_>>();
            let scalar = scalar_dot_product(&left, &right);
            let vectorized = dot_product(&left, &right);
            let tolerance = 1e-12 * scalar.abs().max(1.0);
            assert!((vectorized - scalar).abs() <= tolerance);
        }
    }

    #[test]
    fn price_volume_channels_include_gap_and_wick_details() {
        let row =
            |trade_date: &str, open: f64, high: f64, low: f64, close: f64| -> MarketObservation {
                MarketObservation {
                    trade_date: trade_date.to_string(),
                    open: Some(open),
                    high: Some(high),
                    low: Some(low),
                    close: Some(close),
                    pct_chg: Some(1.0),
                    vol: Some(100.0),
                    amount: Some(1_000_000.0),
                    turnover: Some(2.0),
                    net_flow: Some(10.0),
                    indicators: Vec::new(),
                }
            };
        let observations = [
            row("20240101", 10.0, 11.0, 9.0, 10.5),
            row("20240102", 12.0, 12.2, 10.8, 11.0),
            row("20240103", 11.0, 15.0, 10.8, 12.0),
        ];
        let channels = build_price_volume_channels(
            &observations,
            3,
            market_category_features("688001.SH", Some("*ST 测试")),
        );

        let gap = channels[9].as_ref().expect("gap channel");
        assert_eq!(gap[0], 0.0);
        assert!((gap[1] - 14.285714285714286).abs() < 1e-12);
        assert!((gap[2] - 0.0).abs() < 1e-12);

        let upper_wick = channels[10].as_ref().expect("upper wick channel");
        assert!((upper_wick[1] - 0.14285714285714285).abs() < 1e-12);
        assert!((upper_wick[2] - 0.7142857142857143).abs() < 1e-12);

        let lower_wick = channels[11].as_ref().expect("lower wick channel");
        assert!((lower_wick[1] - 0.14285714285714285).abs() < 1e-12);
        assert!((lower_wick[2] - 0.047619047619047616).abs() < 1e-12);

        let market_cap = channels[12].as_ref().expect("market cap channel");
        assert!(market_cap.iter().any(|value| *value > 0.0));
        let mut large_observations = observations.clone();
        for row in &mut large_observations {
            row.amount = Some(100_000_000.0);
        }
        let large_market_cap = build_price_volume_channels(
            &large_observations,
            3,
            market_category_features("688001.SH", Some("*ST 测试")),
        )[12]
            .clone()
            .expect("large market cap channel");
        assert!(cosine_similarity(market_cap, &large_market_cap) < 100.0);
        let mut missing_observations = observations.clone();
        for row in &mut missing_observations {
            row.turnover = None;
        }
        assert!(
            build_price_volume_channels(
                &missing_observations,
                3,
                market_category_features("688001.SH", Some("*ST 测试")),
            )[12]
                .is_none()
        );
        assert_eq!(channels.len(), 14);
        assert_eq!(
            channels[13].as_deref(),
            Some([0.0, 0.0, 0.0, 0.0, 1.0].as_slice())
        );
        let main_board = market_category_features("600000.SH", Some("浦发银行"));
        let growth_board = market_category_features("300001.SZ", Some("特锐德"));
        assert_eq!(cosine_similarity(&main_board, &main_board), 100.0);
        assert_eq!(cosine_similarity(&main_board, &growth_board), 50.0);
    }

    #[test]
    fn cosine_similarity_is_percentage_scaled() {
        assert!((cosine_similarity(&[1.0, 0.0], &[1.0, 0.0]) - 100.0).abs() < 1e-9);
        assert!(cosine_similarity(&[1.0, 0.0], &[-1.0, 0.0]).abs() < 1e-9);
        assert!((cosine_similarity(&[1.0, 0.0], &[0.0, 1.0]) - 50.0).abs() < 1e-9);
    }

    #[test]
    fn calibrated_similarity_weights_sum_to_one_and_renormalize_missing_channels() {
        let weight_sum = TRIGGER_SIMILARITY_WEIGHT
            + CHIP_SIMILARITY_WEIGHT
            + PRICE_VOLUME_SIMILARITY_WEIGHT
            + INDICATOR_SIMILARITY_WEIGHT
            + MARKET_SIMILARITY_WEIGHT;
        assert!((weight_sum - 1.0).abs() < 1e-12);
        let expected = 100.0 * TRIGGER_SIMILARITY_WEIGHT
            / (TRIGGER_SIMILARITY_WEIGHT + PRICE_VOLUME_SIMILARITY_WEIGHT);
        assert!((final_similarity(Some(100.0), None, Some(0.0), None, None) - expected).abs() < 1e-9);
        assert!((final_similarity(None, Some(80.0), Some(60.0), None, None) - 70.0).abs() < 1e-9);
    }

    #[test]
    fn chip_fingerprint_distinguishes_3d_cost_gap_regimes() {
        let make = |g_offset: f64| {
            ["20240101", "20240102", "20240103"]
                .iter()
                .enumerate()
                .map(|(i, d)| ChipObservation {
                    trade_date: (*d).to_string(),
                    q: Some(14.0 + i as f64 * 0.5),
                    g: Some(g_offset + i as f64 * 1.0),
                    u: Some(25.0 - i as f64 * 2.0),
                })
                .collect::<Vec<_>>()
        };
        let underwater = build_chip_fingerprint(&make(-10.0), 3);
        let near_underwater = build_chip_fingerprint(&make(-8.0), 3);
        let floating_profit = build_chip_fingerprint(&make(18.0), 3);
        let self_sim = cached_channel_similarity(&underwater, &underwater).unwrap();
        let near_sim = cached_channel_similarity(&underwater, &near_underwater).unwrap();
        let far_sim = cached_channel_similarity(&underwater, &floating_profit).unwrap();
        assert!((self_sim - 100.0).abs() < 1e-9);
        assert!(self_sim > near_sim && near_sim > far_sim);
    }

    #[test]
    fn channel_fingerprint_supports_more_than_sixty_four_indicators() {
        let target =
            build_channel_fingerprint((0..80).map(|index| Some(vec![index as f64])).collect());
        let candidate =
            build_channel_fingerprint((0..80).map(|index| Some(vec![index as f64])).collect());
        assert!(target.has_vectors);
        assert!(candidate.has_vectors);
        assert!(
            (cached_channel_similarity(&target, &candidate).expect("similarity") - 100.0).abs()
                < 1e-9
        );
    }

    #[test]
    #[ignore = "requires LIANGHUA_BENCH_DATA_DIR and a real dataset"]
    fn benchmark_real_candidate_fingerprints() {
        let source_path = std::env::var("LIANGHUA_BENCH_DATA_DIR")
            .expect("set LIANGHUA_BENCH_DATA_DIR to a real source directory");
        let conn = open_result_conn(&source_path).expect("open real source databases");
        let all_trade_dates = load_all_trade_dates(&conn).expect("load scoring calendar");
        let target_date = all_trade_dates.last().expect("target date").clone();
        let horizon = 5;
        let cutoff_date = all_trade_dates[all_trade_dates.len() - 1 - horizon].clone();
        let earliest_date = all_trade_dates[19].clone();
        let schema = load_market_schema(&conn).expect("load market schema");
        let environment =
            load_market_environment(&conn, &all_trade_dates[0], &target_date, &schema)
                .expect("load environment");
        let environment_fingerprints = share_environment_fingerprints(
            build_environment_fingerprint_map(&environment, &all_trade_dates, 20, 5),
        );
        let benchmark_rows =
            load_benchmark_rows(&conn, &all_trade_dates[0], &target_date, "000001.SH")
                .expect("load benchmark");
        let (anchors, _) =
            load_history_anchors(&conn, &earliest_date, &cutoff_date, &all_trade_dates, 20)
                .expect("load selected anchors");
        let anchor_count = anchors.len();
        let started = std::time::Instant::now();
        let mut built = 0;
        let mut rule_catalog = crate::trigger_similarity::RuleCatalog::default();
        let mut anchor_iter = anchors.into_iter();
        loop {
            let chunk = anchor_iter
                .by_ref()
                .take(ANCHOR_CHUNK_SIZE)
                .collect::<Vec<_>>();
            if chunk.is_empty() {
                break;
            }
            built += build_ranking_samples_for_chunk(
                &conn,
                chunk,
                &schema,
                &all_trade_dates,
                &environment_fingerprints,
                &benchmark_rows,
                None,
                5,
                horizon,
                &target_date,
                true,
                None,
                &mut rule_catalog,
            )
            .expect("build candidate fingerprints")
            .len();
            eprintln!(
                "candidate fingerprints: elapsed={:?}, built={built}/{}",
                started.elapsed(),
                anchor_count
            );
        }
        assert!(built > 0);
    }
}
