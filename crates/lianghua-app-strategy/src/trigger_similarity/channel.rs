use crate::trigger_similarity::fingerprint::{
    TemporalKernelWeights, append_temporal_signature_f64, temporal_signature,
};
use crate::trigger_similarity::{
    ChannelFingerprint, EPS, INDICATOR_SIMILARITY_WEIGHT, KERNEL_NAMES, MarketObservation,
    PRICE_VOLUME_SIMILARITY_WEIGHT,
};
pub(super) fn build_price_volume_channels(
    rows: &[MarketObservation],
    segments: usize,
) -> (Vec<Option<Vec<f64>>>, Vec<Option<[f64; 2]>>) {
    let mut channels = vec![Vec::with_capacity(rows.len()); 10];
    let mut previous_close: Option<f64> = None;
    let mut abs_pct_sum = 0.0;
    let mut abs_pct_count = 0usize;
    for row in rows {
        channels[0].push(row.close.filter(|v| *v > 0.0).map(f64::ln));
        channels[1].push(row.pct_chg);
        if let Some(p) = row.pct_chg.filter(|v| v.is_finite()) {
            abs_pct_sum += p.abs();
            abs_pct_count += 1;
        }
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
        channels[6].push(match (row.net_flow, row.vol) {
            (Some(f), Some(v)) if v.abs() > EPS => Some(f / v),
            _ => None,
        });
        channels[7].push(match (previous_close, row.open) {
            (Some(previous), Some(open)) if previous.abs() > EPS && open.abs() > EPS => {
                Some((open / previous - 1.0) * 100.0)
            }
            _ => None,
        });
        channels[8].push(match (row.open, row.close, row.low, row.high) {
            (Some(open), Some(close), Some(low), Some(high))
                if (high - low).abs() > EPS && high >= open.max(close) =>
            {
                Some((high - open.max(close)) / (high - low))
            }
            _ => None,
        });
        channels[9].push(match (row.open, row.close, row.low, row.high) {
            (Some(open), Some(close), Some(low), Some(high))
                if (high - low).abs() > EPS && low <= open.min(close) =>
            {
                Some((open.min(close) - low) / (high - low))
            }
            _ => None,
        });
        previous_close = row.close.filter(|value| value.is_finite());
    }
    let standardize = [
        true, false, false, false, false, true, false, false, false, false,
    ];
    let fingerprints = channels
        .iter()
        .zip(standardize)
        .map(|(series, standardize)| temporal_signature(series, segments, standardize))
        .collect::<Vec<_>>();
    let c_start = rows
        .first()
        .and_then(|r| r.close)
        .filter(|v| v.is_finite() && *v > EPS);
    let c_end = rows
        .last()
        .and_then(|r| r.close)
        .filter(|v| v.is_finite() && *v > EPS);
    let state = match (c_start, c_end) {
        (Some(cs), Some(ce)) if abs_pct_count > 0 => {
            let ret20 = (ce / cs - 1.0) * 100.0;
            let vol20 = abs_pct_sum / abs_pct_count as f64;
            Some([ret20 / 15.0, (vol20 - 2.5) / 2.0])
        }
        _ => None,
    };
    (fingerprints, vec![state])
}

pub(super) fn build_price_volume_fingerprint(
    rows: &[MarketObservation],
    segments: usize,
) -> ChannelFingerprint {
    let (channels, state_values) = build_price_volume_channels(rows, segments);
    let mut fingerprint = build_channel_fingerprint(channels);
    fingerprint.dimension += state_values.iter().flatten().count() * 2;
    fingerprint.has_vectors |= state_values.iter().any(Option::is_some);
    fingerprint.state_values = state_values;
    fingerprint
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum IndicatorTransform {
    Raw,
    PriceDeviationFromSelf,
    DivByClosePct,
    RelStdToDuokongLong,
    LogPositive,
    ClampTen,
}

pub(super) fn indicator_transform_for_column(name: &str) -> IndicatorTransform {
    match name.to_ascii_lowercase().as_str() {
        "duokong_short" | "duokong_long" => IndicatorTransform::PriceDeviationFromSelf,
        "diff" | "dea" | "dif_w" | "dea_w" | "dif_m" | "dea_m" => IndicatorTransform::DivByClosePct,
        "c_sigma" => IndicatorTransform::RelStdToDuokongLong,
        "vr" | "vr_20" => IndicatorTransform::LogPositive,
        "mfv_r" | "lgv_r" => IndicatorTransform::ClampTen,
        _ => IndicatorTransform::Raw,
    }
}

pub(super) fn find_duokong_long_index(columns: &[String]) -> Option<usize> {
    columns
        .iter()
        .position(|c| c.eq_ignore_ascii_case("duokong_long"))
}

#[inline]
fn apply_indicator_transform(
    transform: IndicatorTransform,
    val: f64,
    close: f64,
    duokong_long: f64,
) -> f64 {
    if !val.is_finite() {
        return f64::NAN;
    }
    match transform {
        IndicatorTransform::Raw => val,
        IndicatorTransform::PriceDeviationFromSelf => {
            if close.is_finite() && val.abs() > EPS {
                (close - val) / val * 100.0
            } else {
                f64::NAN
            }
        }
        IndicatorTransform::DivByClosePct => {
            if close.is_finite() && close.abs() > EPS {
                val / close * 100.0
            } else {
                f64::NAN
            }
        }
        IndicatorTransform::RelStdToDuokongLong => {
            let denom = if duokong_long.is_finite() && duokong_long.abs() > EPS {
                duokong_long
            } else if close.is_finite() && close.abs() > EPS {
                close
            } else {
                return f64::NAN;
            };
            (val - denom) / denom * 100.0
        }
        IndicatorTransform::LogPositive => {
            if val > 0.0 {
                val.max(1e-6).ln()
            } else {
                f64::NAN
            }
        }
        IndicatorTransform::ClampTen => val.clamp(-10.0, 10.0),
    }
}

pub(super) fn build_indicator_channels(
    rows: &[MarketObservation],
    columns: &[String],
    segments: usize,
) -> Vec<Option<Vec<f64>>> {
    let dkl_idx = find_duokong_long_index(columns);
    columns
        .iter()
        .enumerate()
        .map(|(index, col_name)| {
            let transform = indicator_transform_for_column(col_name);
            let series = rows
                .iter()
                .map(|row| {
                    let v = row.indicators.get(index).copied().flatten()?;
                    let c = row.close.unwrap_or(f64::NAN);
                    let dkl = dkl_idx
                        .and_then(|idx| row.indicators.get(idx).copied().flatten())
                        .unwrap_or(f64::NAN);
                    let transformed = apply_indicator_transform(transform, v, c, dkl);
                    transformed.is_finite().then_some(transformed)
                })
                .collect::<Vec<_>>();
            temporal_signature(&series, segments, false)
        })
        .collect()
}

pub(super) fn indicator_channel_groups(columns: &[String]) -> Vec<u8> {
    // v22 纯客观横向可比 4 语义组（兜底自定义归第 5 组）：
    // 0: 中长周期位置（RSV_C30 / RSV_C90 / J_W / J_M）
    // 1: 无量纲趋势偏离（DUOKONG / DIFF / DEA / DIF_W / DEA_W / DIF_M / DEA_M / C_SIGMA / MA / MACD）
    // 2: 摆动与结构（K / D / J / RSI / BRICK / ER / BUPIAO）
    // 3: 相对量能、相对资金流与波动率（VR / ATR / MFV_R / LGV_R / BOLL / STD）
    // 4: 其他自定义无量纲字段
    columns
        .iter()
        .map(|name| {
            let lower = name.to_ascii_lowercase();
            match lower.as_str() {
                "rsv_c30" | "rsv_c90" | "j_w" | "j_m" => return 0,
                "duokong_short" | "duokong_long" | "diff" | "dea" | "dif_w" | "dea_w" | "dif_m"
                | "dea_m" | "c_sigma" => return 1,
                "brick" | "er" | "bupiao_short" | "bupiao_long" => return 2,
                "mfv_r" | "lgv_r" => return 3,
                _ => {}
            }
            let family = lower
                .split(['_', '.', '('])
                .next()
                .unwrap_or(&lower)
                .trim_end_matches(|c: char| c.is_ascii_digit());
            match family {
                "ma" | "ema" | "sma" | "macd" | "dif" | "dea" | "trix" | "dmi" | "adx" => 1,
                "kdj" | "k" | "d" | "j" | "rsi" | "wr" | "cci" | "bias" | "roc" | "mtm" => 2,
                "atr" | "boll" | "std" | "stddev" | "hv" | "volatility" | "obv" | "vr" | "vma"
                | "volume" | "turnover" | "flow" | "moneyflow" | "netflow" | "mf" => 3,
                _ => 4,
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
        build_channel_fingerprint(build_indicator_channels(rows, columns, segments));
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
    net_flow: &[f64],
    segments: usize,
    weights: &TemporalKernelWeights,
    scratch: &mut Vec<f64>,
) -> ChannelFingerprint {
    let len = close.len();
    let sig_len = segments + KERNEL_NAMES.len() + 1;
    let mut builder = ChannelBuilder::with_capacity(10, 10 * sig_len);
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

    // 6: net_flow / vol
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

    // 7: gap (open / prev_close - 1) * 100, 首日 prev_close 为 None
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

    // 8: upper shadow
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

    // 9: lower shadow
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

    let mut abs_pct_sum = 0.0;
    let mut abs_pct_count = 0usize;
    for &p in pct_chg {
        if p.is_finite() {
            abs_pct_sum += p.abs();
            abs_pct_count += 1;
        }
    }
    let state = if len > 0
        && close[0].is_finite()
        && close[0] > EPS
        && close[len - 1].is_finite()
        && close[len - 1] > EPS
        && abs_pct_count > 0
    {
        let ret20 = (close[len - 1] / close[0] - 1.0) * 100.0;
        let vol20 = abs_pct_sum / abs_pct_count as f64;
        Some([ret20 / 15.0, (vol20 - 2.5) / 2.0])
    } else {
        None
    };

    builder.finish(vec![0; 10], vec![state])
}

#[allow(clippy::too_many_arguments)]
pub(super) fn build_indicator_fingerprint_soa(
    indicators: &[Vec<f64>],
    close: &[f64],
    start: usize,
    end: usize,
    transforms: &[IndicatorTransform],
    duokong_long_idx: Option<usize>,
    channel_groups: &[u8],
    segments: usize,
    weights: &TemporalKernelWeights,
    scratch: &mut Vec<f64>,
) -> ChannelFingerprint {
    let count = indicators.len();
    let len = end - start;
    let sig_len = segments + KERNEL_NAMES.len() + 1;
    let mut builder = ChannelBuilder::with_capacity(count, count * sig_len);
    let close_slice = &close[start..end];
    let dkl_slice = duokong_long_idx.map(|idx| &indicators[idx][start..end]);
    for (series, &transform) in indicators.iter().zip(transforms) {
        let src = &series[start..end];
        if transform == IndicatorTransform::Raw {
            builder.push_temporal_f64(src, segments, false, weights);
        } else {
            scratch.resize(len, f64::NAN);
            for i in 0..len {
                let dkl = dkl_slice.map_or(f64::NAN, |s| s[i]);
                scratch[i] = apply_indicator_transform(transform, src[i], close_slice[i], dkl);
            }
            builder.push_temporal_f64(scratch, segments, false, weights);
        }
    }
    builder.finish(channel_groups.to_vec(), Vec::new())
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

#[cfg(test)]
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

pub(super) fn final_similarity(price: Option<f64>, indicator: Option<f64>) -> f64 {
    let mut total = 0.0;
    let mut weight = 0.0;
    for (score, w) in [
        (price, PRICE_VOLUME_SIMILARITY_WEIGHT),
        (indicator, INDICATOR_SIMILARITY_WEIGHT),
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

/// 融合 `PV_clean` 与 `IND_clean` 的紧凑 `f32` 候选矩阵，用于按目标块执行 Cache-Blocked SGEMM。
/// 仅接管两通道均无缺失且非回退的绝大多数候选（约 >98%），其余候选保留在 `slow_orig_indices`
/// 走精确逐通道回退，保证与逐股 `PackedChannelMatrix::similarity` 语义一致。
pub(super) struct FusedCandidateMatrix {
    enabled: bool,
    fused_stride: usize,
    has_state: bool,
    pv_dot_scale: f32,
    ind_weight_frac: f32,
    base_const: f64,
    state_weight: f64,
    fast_orig_indices: Vec<usize>,
    slow_orig_indices: Vec<usize>,
    values: Vec<f32>,
    state_vals: Vec<[f32; 2]>,
}

impl FusedCandidateMatrix {
    pub(super) fn build(
        pv: &PackedChannelMatrix,
        ind: &PackedChannelMatrix,
        candidate_count: usize,
    ) -> Self {
        let total_weight = PRICE_VOLUME_SIMILARITY_WEIGHT + INDICATOR_SIMILARITY_WEIGHT;
        let compatible = candidate_count > 0
            && total_weight > EPS
            && pv.num_channels > 0
            && pv.all_group_zero
            && pv.num_states <= 1
            && pv.vec_stride > 0
            && ind.num_channels > 0
            && !ind.all_group_zero
            && ind.num_states == 0
            && ind.active_groups > 0
            && ind.vec_stride > 0;
        if !compatible {
            return Self {
                enabled: false,
                fused_stride: 0,
                has_state: false,
                pv_dot_scale: 0.0,
                ind_weight_frac: 0.0,
                base_const: 0.0,
                state_weight: 0.0,
                fast_orig_indices: Vec::new(),
                slow_orig_indices: (0..candidate_count).collect(),
                values: Vec::new(),
                state_vals: Vec::new(),
            };
        }

        let fused_stride = pv.vec_stride + ind.vec_stride;
        let has_state = pv.num_states == 1;
        let pv_denom = (pv.num_channels + pv.num_states) as f64;
        let w_pv_frac = PRICE_VOLUME_SIMILARITY_WEIGHT / total_weight;
        let w_ind_frac = INDICATOR_SIMILARITY_WEIGHT / total_weight;
        let pv_dot_scale = (w_pv_frac * 50.0 / pv_denom) as f32;
        let state_weight = if has_state { w_pv_frac / pv_denom } else { 0.0 };
        let base_const = w_pv_frac * (50.0 * pv.num_channels as f64 / pv_denom) + w_ind_frac * 50.0;

        let mut fast_orig_indices = Vec::with_capacity(candidate_count);
        let mut slow_orig_indices = Vec::new();
        for i in 0..candidate_count {
            let pv_ok = pv.fallback[i] == 0
                && pv.all_nonzero[i] != 0
                && (!has_state || pv.state_valid[i] != 0);
            let ind_ok = ind.fallback[i] == 0 && ind.all_nonzero[i] != 0;
            if pv_ok && ind_ok {
                fast_orig_indices.push(i);
            } else {
                slow_orig_indices.push(i);
            }
        }

        let fast_len = fast_orig_indices.len();
        let mut values = Vec::with_capacity(fast_len * fused_stride);
        let mut state_vals = if has_state {
            Vec::with_capacity(fast_len)
        } else {
            Vec::new()
        };
        for &orig in &fast_orig_indices {
            let pv_base = orig * pv.vec_stride;
            values.extend_from_slice(&pv.values[pv_base..pv_base + pv.vec_stride]);
            let ind_base = orig * ind.vec_stride;
            values.extend_from_slice(&ind.values[ind_base..ind_base + ind.vec_stride]);
            if has_state {
                state_vals.push(pv.state_vals[orig]);
            }
        }

        Self {
            enabled: fast_len > 0,
            fused_stride,
            has_state,
            pv_dot_scale,
            ind_weight_frac: w_ind_frac as f32,
            base_const,
            state_weight,
            fast_orig_indices,
            slow_orig_indices,
            values,
            state_vals,
        }
    }

    #[cfg(test)]
    #[inline]
    pub(super) fn is_enabled(&self) -> bool {
        self.enabled
    }

    #[inline]
    pub(super) fn fused_stride(&self) -> usize {
        self.fused_stride
    }

    #[inline]
    pub(super) fn has_state(&self) -> bool {
        self.has_state
    }

    #[inline]
    pub(super) fn base_const(&self) -> f64 {
        self.base_const
    }

    #[inline]
    pub(super) fn state_weight(&self) -> f64 {
        self.state_weight
    }

    #[inline]
    pub(super) fn fast_orig_indices(&self) -> &[usize] {
        &self.fast_orig_indices
    }

    #[inline]
    pub(super) fn slow_orig_indices(&self) -> &[usize] {
        &self.slow_orig_indices
    }

    #[inline]
    pub(super) fn state_vals(&self) -> &[[f32; 2]] {
        &self.state_vals
    }

    /// 将符合快速路径的目标股编码到融合向量中，返回其状态坐标（无状态时为 `[0.0, 0.0]`）。
    pub(super) fn try_pack_target(
        &self,
        pv_target: &PackedTargetChannel,
        ind_target: &PackedTargetChannel,
        out: &mut Vec<f32>,
    ) -> Option<[f32; 2]> {
        if !self.enabled
            || !pv_target.compatible
            || !pv_target.all_nonzero
            || (self.has_state && pv_target.state_valid.first().copied().unwrap_or(0) == 0)
            || !ind_target.compatible
            || !ind_target.all_nonzero
            || ind_target.weighted_values.is_empty()
            || pv_target.raw_values.len() + ind_target.weighted_values.len() != self.fused_stride
        {
            return None;
        }
        let pv_scale = self.pv_dot_scale;
        let ind_scale = self.ind_weight_frac;
        out.reserve(self.fused_stride);
        out.extend(pv_target.raw_values.iter().map(|&v| v * pv_scale));
        out.extend(ind_target.weighted_values.iter().map(|&v| v * ind_scale));
        Some(if self.has_state {
            pv_target.state_vals[0]
        } else {
            [0.0, 0.0]
        })
    }

    /// 计算 `target_block (num_targets × fused_stride)` 与候选分片 `(tile_len × fused_stride)^T` 的点积。
    /// 使用 3×4 AVX2+FMA 寄存器分块微内核（零外部 BLAS 依赖，ARM64/无 FMA 走 4×4 便携回退），
    /// 将候选矩阵留在 L2/L3 缓存内跨目标股复用，消除逐股 GEMV 的内存带宽瓶颈。
    pub(super) fn sgemm_tile(
        &self,
        target_block: &[f32],
        num_targets: usize,
        tile_start: usize,
        tile_len: usize,
        out_dots: &mut [f32],
    ) {
        debug_assert_eq!(target_block.len(), num_targets * self.fused_stride);
        debug_assert!(out_dots.len() >= num_targets * tile_len);
        if num_targets == 0 || tile_len == 0 {
            return;
        }
        let k = self.fused_stride;
        let cand_slice = &self.values[tile_start * k..(tile_start + tile_len) * k];
        #[cfg(target_arch = "x86_64")]
        if has_avx2_fma() {
            unsafe {
                sgemm_nt_avx2_fma(target_block, cand_slice, out_dots, num_targets, tile_len, k);
            }
            return;
        }
        sgemm_nt_portable(target_block, cand_slice, out_dots, num_targets, tile_len, k);
    }
}

#[cfg(target_arch = "x86_64")]
#[inline]
fn has_avx2_fma() -> bool {
    static DETECTED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *DETECTED.get_or_init(|| {
        std::arch::is_x86_feature_detected!("avx2") && std::arch::is_x86_feature_detected!("fma")
    })
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2", enable = "fma")]
#[inline]
unsafe fn hsum256_ps(v: std::arch::x86_64::__m256) -> f32 {
    use std::arch::x86_64::*;
    let lo = _mm256_castps256_ps128(v);
    let hi = _mm256_extractf128_ps(v, 1);
    let sum128 = _mm_add_ps(lo, hi);
    let shuf = _mm_movehdup_ps(sum128);
    let sums = _mm_add_ps(sum128, shuf);
    let shuf2 = _mm_movehl_ps(sums, sums);
    _mm_cvtss_f32(_mm_add_ss(sums, shuf2))
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2", enable = "fma")]
unsafe fn sgemm_nt_avx2_fma(a: &[f32], b: &[f32], c: &mut [f32], m: usize, n: usize, k: usize) {
    use std::arch::x86_64::*;
    let k8 = k & !7;
    let m3 = m - (m % 3);
    let n4 = n & !3;

    // 3×4 寄存器分块微内核：12 个 YMM 累加器 + 3 个 A 寄存器 + 1 个 B 寄存器 = 16 YMM 零溢出
    let mut i = 0;
    while i < m3 {
        let a0 = unsafe { a.as_ptr().add(i * k) };
        let a1 = unsafe { a.as_ptr().add((i + 1) * k) };
        let a2 = unsafe { a.as_ptr().add((i + 2) * k) };

        let mut j = 0;
        while j < n4 {
            let b0 = unsafe { b.as_ptr().add(j * k) };
            let b1 = unsafe { b.as_ptr().add((j + 1) * k) };
            let b2 = unsafe { b.as_ptr().add((j + 2) * k) };
            let b3 = unsafe { b.as_ptr().add((j + 3) * k) };

            let mut c00 = _mm256_setzero_ps();
            let mut c01 = _mm256_setzero_ps();
            let mut c02 = _mm256_setzero_ps();
            let mut c03 = _mm256_setzero_ps();
            let mut c10 = _mm256_setzero_ps();
            let mut c11 = _mm256_setzero_ps();
            let mut c12 = _mm256_setzero_ps();
            let mut c13 = _mm256_setzero_ps();
            let mut c20 = _mm256_setzero_ps();
            let mut c21 = _mm256_setzero_ps();
            let mut c22 = _mm256_setzero_ps();
            let mut c23 = _mm256_setzero_ps();

            let mut kk = 0;
            while kk < k8 {
                let va0 = unsafe { _mm256_loadu_ps(a0.add(kk)) };
                let va1 = unsafe { _mm256_loadu_ps(a1.add(kk)) };
                let va2 = unsafe { _mm256_loadu_ps(a2.add(kk)) };

                let vb0 = unsafe { _mm256_loadu_ps(b0.add(kk)) };
                c00 = _mm256_fmadd_ps(va0, vb0, c00);
                c10 = _mm256_fmadd_ps(va1, vb0, c10);
                c20 = _mm256_fmadd_ps(va2, vb0, c20);

                let vb1 = unsafe { _mm256_loadu_ps(b1.add(kk)) };
                c01 = _mm256_fmadd_ps(va0, vb1, c01);
                c11 = _mm256_fmadd_ps(va1, vb1, c11);
                c21 = _mm256_fmadd_ps(va2, vb1, c21);

                let vb2 = unsafe { _mm256_loadu_ps(b2.add(kk)) };
                c02 = _mm256_fmadd_ps(va0, vb2, c02);
                c12 = _mm256_fmadd_ps(va1, vb2, c12);
                c22 = _mm256_fmadd_ps(va2, vb2, c22);

                let vb3 = unsafe { _mm256_loadu_ps(b3.add(kk)) };
                c03 = _mm256_fmadd_ps(va0, vb3, c03);
                c13 = _mm256_fmadd_ps(va1, vb3, c13);
                c23 = _mm256_fmadd_ps(va2, vb3, c23);

                kk += 8;
            }

            let mut s00 = unsafe { hsum256_ps(c00) };
            let mut s01 = unsafe { hsum256_ps(c01) };
            let mut s02 = unsafe { hsum256_ps(c02) };
            let mut s03 = unsafe { hsum256_ps(c03) };
            let mut s10 = unsafe { hsum256_ps(c10) };
            let mut s11 = unsafe { hsum256_ps(c11) };
            let mut s12 = unsafe { hsum256_ps(c12) };
            let mut s13 = unsafe { hsum256_ps(c13) };
            let mut s20 = unsafe { hsum256_ps(c20) };
            let mut s21 = unsafe { hsum256_ps(c21) };
            let mut s22 = unsafe { hsum256_ps(c22) };
            let mut s23 = unsafe { hsum256_ps(c23) };

            while kk < k {
                let fa0 = unsafe { *a0.add(kk) };
                let fa1 = unsafe { *a1.add(kk) };
                let fa2 = unsafe { *a2.add(kk) };
                let fb0 = unsafe { *b0.add(kk) };
                let fb1 = unsafe { *b1.add(kk) };
                let fb2 = unsafe { *b2.add(kk) };
                let fb3 = unsafe { *b3.add(kk) };
                s00 += fa0 * fb0;
                s01 += fa0 * fb1;
                s02 += fa0 * fb2;
                s03 += fa0 * fb3;
                s10 += fa1 * fb0;
                s11 += fa1 * fb1;
                s12 += fa1 * fb2;
                s13 += fa1 * fb3;
                s20 += fa2 * fb0;
                s21 += fa2 * fb1;
                s22 += fa2 * fb2;
                s23 += fa2 * fb3;
                kk += 1;
            }

            let r0 = i * n + j;
            let r1 = (i + 1) * n + j;
            let r2 = (i + 2) * n + j;
            c[r0] = s00;
            c[r0 + 1] = s01;
            c[r0 + 2] = s02;
            c[r0 + 3] = s03;
            c[r1] = s10;
            c[r1 + 1] = s11;
            c[r1 + 2] = s12;
            c[r1 + 3] = s13;
            c[r2] = s20;
            c[r2 + 1] = s21;
            c[r2 + 2] = s22;
            c[r2 + 3] = s23;
            j += 4;
        }
        while j < n {
            let b_row = &b[j * k..(j + 1) * k];
            c[i * n + j] = dot_product_f32(&a[i * k..(i + 1) * k], b_row);
            c[(i + 1) * n + j] = dot_product_f32(&a[(i + 1) * k..(i + 2) * k], b_row);
            c[(i + 2) * n + j] = dot_product_f32(&a[(i + 2) * k..(i + 3) * k], b_row);
            j += 1;
        }
        i += 3;
    }
    while i < m {
        let a_row = &a[i * k..(i + 1) * k];
        for j in 0..n {
            c[i * n + j] = dot_product_f32(a_row, &b[j * k..(j + 1) * k]);
        }
        i += 1;
    }
}

fn sgemm_nt_portable(a: &[f32], b: &[f32], c: &mut [f32], m: usize, n: usize, k: usize) {
    for i in 0..m {
        let a_row = &a[i * k..(i + 1) * k];
        for j in 0..n {
            c[i * n + j] = dot_product_f32(a_row, &b[j * k..(j + 1) * k]);
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::trigger_similarity::ANCHOR_CHUNK_SIZE;
    use crate::trigger_similarity::INDICATOR_SIMILARITY_WEIGHT;
    use crate::trigger_similarity::MarketObservation;
    use crate::trigger_similarity::PRICE_VOLUME_SIMILARITY_WEIGHT;
    use crate::trigger_similarity::channel::build_channel_fingerprint;
    use crate::trigger_similarity::channel::build_price_volume_channels;
    use crate::trigger_similarity::channel::cached_channel_similarity;
    use crate::trigger_similarity::channel::cosine_similarity;
    use crate::trigger_similarity::channel::dot_product;
    use crate::trigger_similarity::channel::final_similarity;
    use crate::trigger_similarity::channel::scalar_dot_product;
    use crate::trigger_similarity::load::load_all_trade_dates;
    use crate::trigger_similarity::load::load_market_schema;
    use crate::trigger_similarity::load::open_result_conn;
    use crate::trigger_similarity::ranking::samples::build_ranking_samples_for_chunk;
    use crate::trigger_similarity::ranking::samples::load_history_anchors;
    use crate::trigger_similarity::sample::load_benchmark_rows;

    #[test]
    fn fused_candidate_matrix_matches_exact_channel_similarity() {
        let make_pv = |a: f64, b: f64, st: Option<[f64; 2]>| {
            let mut fp =
                build_channel_fingerprint(vec![Some(vec![a, b, 0.5]), Some(vec![-b, a, 0.25])]);
            fp.state_values = vec![st];
            fp
        };
        let make_ind = |a: f64, b: f64, c: f64, missing: bool| {
            let mut fp = build_channel_fingerprint(vec![
                Some(vec![a, b]),
                if missing { None } else { Some(vec![b, c]) },
                Some(vec![c, -a]),
            ]);
            fp.channel_groups = vec![0, 0, 1];
            fp
        };

        let cand_pvs = vec![
            make_pv(0.8, 0.4, Some([0.3, -0.2])),
            make_pv(-0.5, 0.9, Some([-0.8, 0.6])),
            make_pv(0.2, -0.7, None), // slow candidate (missing state)
            make_pv(0.6, 0.1, Some([1.1, 0.4])),
        ];
        let cand_inds = vec![
            make_ind(0.7, 0.2, -0.4, false),
            make_ind(-0.3, 0.8, 0.5, false),
            make_ind(0.4, 0.1, 0.9, false),
            make_ind(0.5, -0.2, 0.3, true), // slow candidate (missing indicator channel)
        ];
        let pv_mat = super::PackedChannelMatrix::build(cand_pvs.len(), |i| &cand_pvs[i]);
        let ind_mat = super::PackedChannelMatrix::build(cand_inds.len(), |i| &cand_inds[i]);
        let fused = super::FusedCandidateMatrix::build(&pv_mat, &ind_mat, cand_pvs.len());
        assert!(fused.is_enabled());
        assert_eq!(fused.fast_orig_indices(), &[0, 1]);
        assert_eq!(fused.slow_orig_indices(), &[2, 3]);

        let tgt_pv = make_pv(0.5, 0.6, Some([0.1, 0.2]));
        let tgt_ind = make_ind(0.6, -0.1, 0.7, false);
        let p_pv = pv_mat.prepare_target(&tgt_pv);
        let p_ind = ind_mat.prepare_target(&tgt_ind);
        let mut t_vec = Vec::new();
        let t_st = fused
            .try_pack_target(&p_pv, &p_ind, &mut t_vec)
            .expect("fast target should pack");
        let mut dots = vec![0.0f32; fused.fast_orig_indices().len()];
        fused.sgemm_tile(&t_vec, 1, 0, fused.fast_orig_indices().len(), &mut dots);

        for (j, &orig_idx) in fused.fast_orig_indices().iter().enumerate() {
            let expected = final_similarity(
                pv_mat.similarity(&p_pv, &tgt_pv, orig_idx, &cand_pvs[orig_idx]),
                ind_mat.similarity(&p_ind, &tgt_ind, orig_idx, &cand_inds[orig_idx]),
            );
            let c_st = fused.state_vals()[j];
            let dist = ((t_st[0] - c_st[0]) as f64).hypot((t_st[1] - c_st[1]) as f64);
            let actual = (fused.base_const()
                + dots[j] as f64
                + fused.state_weight() * (100.0 / (1.0 + dist)))
                .clamp(0.0, 100.0);
            assert!(
                (actual - expected).abs() < 1e-4,
                "idx={orig_idx}: actual={actual} expected={expected}"
            );
        }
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
        let (channels, states) = build_price_volume_channels(&observations, 3);

        let gap = channels[7].as_ref().expect("gap channel");
        assert_eq!(gap[0], 0.0);
        assert!((gap[1] - 14.285714285714286).abs() < 1e-12);
        assert!((gap[2] - 0.0).abs() < 1e-12);

        let upper_wick = channels[8].as_ref().expect("upper wick channel");
        assert!((upper_wick[1] - 0.14285714285714285).abs() < 1e-12);
        assert!((upper_wick[2] - 0.7142857142857143).abs() < 1e-12);

        let lower_wick = channels[9].as_ref().expect("lower wick channel");
        assert!((lower_wick[1] - 0.14285714285714285).abs() < 1e-12);
        assert!((lower_wick[2] - 0.047619047619047616).abs() < 1e-12);

        assert_eq!(channels.len(), 10);
        assert_eq!(states.len(), 1);
        assert!(states[0].is_some());
    }

    #[test]
    fn objective_indicator_transform_is_price_scale_invariant() {
        let make = |scale: f64| {
            [
                ("20240101", 10.0, 9.5, 0.2, 10.2),
                ("20240102", 10.5, 9.8, 0.3, 10.6),
                ("20240103", 11.2, 10.1, 0.45, 11.0),
            ]
            .into_iter()
            .map(|(d, c, dkl, diff, csig)| MarketObservation {
                trade_date: d.to_string(),
                open: Some(c * scale),
                high: Some(c * 1.02 * scale),
                low: Some(c * 0.98 * scale),
                close: Some(c * scale),
                pct_chg: Some(1.0),
                vol: Some(100.0),
                amount: Some(1000.0 * scale),
                turnover: Some(2.0),
                net_flow: Some(10.0),
                indicators: vec![Some(dkl * scale), Some(diff * scale), Some(csig * scale)],
            })
            .collect::<Vec<_>>()
        };
        let cols = vec![
            "DUOKONG_LONG".to_string(),
            "DIFF".to_string(),
            "C_SIGMA".to_string(),
        ];
        let low_price =
            crate::trigger_similarity::channel::build_indicator_fingerprint(&make(1.0), &cols, 3);
        let high_price =
            crate::trigger_similarity::channel::build_indicator_fingerprint(&make(10.0), &cols, 3);
        let sim = cached_channel_similarity(&low_price, &high_price).expect("similarity");
        assert!((sim - 100.0).abs() < 1e-9, "expected 100.0, got {sim}");
    }

    #[test]
    fn cosine_similarity_is_percentage_scaled() {
        assert!((cosine_similarity(&[1.0, 0.0], &[1.0, 0.0]) - 100.0).abs() < 1e-9);
        assert!(cosine_similarity(&[1.0, 0.0], &[-1.0, 0.0]).abs() < 1e-9);
        assert!((cosine_similarity(&[1.0, 0.0], &[0.0, 1.0]) - 50.0).abs() < 1e-9);
    }

    #[test]
    fn calibrated_similarity_weights_sum_to_one_and_renormalize_missing_channels() {
        let weight_sum = PRICE_VOLUME_SIMILARITY_WEIGHT + INDICATOR_SIMILARITY_WEIGHT;
        assert!((weight_sum - 1.0).abs() < 1e-12);
        assert!((final_similarity(Some(80.0), Some(60.0)) - 70.0).abs() < 1e-9);
        assert!((final_similarity(Some(80.0), None) - 80.0).abs() < 1e-9);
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
        let benchmark_rows =
            load_benchmark_rows(&conn, &all_trade_dates[0], &target_date, "000001.SH")
                .expect("load benchmark");
        let (anchors, _) =
            load_history_anchors(&conn, &earliest_date, &cutoff_date, &all_trade_dates, 20)
                .expect("load selected anchors");
        let anchor_count = anchors.len();
        let started = std::time::Instant::now();
        let mut built = 0;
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
                &benchmark_rows,
                None,
                5,
                horizon,
                &target_date,
                true,
                None,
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
