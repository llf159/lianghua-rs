use crate::trigger_similarity::{EPS, KERNEL_NAMES};

use std::borrow::Cow;
use std::cell::RefCell;
use std::collections::HashMap;
use std::sync::Arc;

pub(super) fn pool_series(values: &[Option<f64>], segments: usize) -> Vec<f64> {
    let len = values.len();
    (0..segments)
        .map(|segment| {
            let start = segment * len / segments;
            let end = (segment + 1) * len / segments;
            let (sum, count) = values[start..end]
                .iter()
                .filter_map(|value| value.filter(|number| number.is_finite()))
                .fold((0.0, 0_usize), |(sum, count), value| {
                    (sum + value, count + 1)
                });
            if count == 0 { 0.0 } else { sum / count as f64 }
        })
        .collect()
}

pub(super) fn weighted_projection(values: &[Option<f64>], weights: &[f64]) -> f64 {
    let mut weighted = 0.0;
    let mut weight_sum = 0.0;
    for (value, weight) in values.iter().zip(weights) {
        if let Some(value) = value.filter(|number| number.is_finite()) {
            weighted += value * weight;
            weight_sum += weight.abs();
        }
    }
    if weight_sum <= EPS {
        0.0
    } else {
        weighted / weight_sum
    }
}

pub(super) struct TemporalKernelWeights {
    uniform: Vec<f64>,
    short_exp: Vec<f64>,
    medium_exp: Vec<f64>,
    recent_linear: Vec<f64>,
    turning: Vec<f64>,
}

thread_local! {
    static TEMPORAL_KERNEL_CACHE: RefCell<HashMap<usize, Arc<TemporalKernelWeights>>> =
        RefCell::new(HashMap::new());
}

pub(super) fn get_temporal_kernel_weights(len: usize) -> Arc<TemporalKernelWeights> {
    TEMPORAL_KERNEL_CACHE.with(|cache| {
        let mut cache = cache.borrow_mut();
        Arc::clone(cache.entry(len).or_insert_with(|| {
            let uniform = vec![1.0; len];
            let short_exp = (0..len)
                .map(|index| {
                    let age = len - 1 - index;
                    if age < 10 {
                        0.5_f64.powf(age as f64 / 5.0)
                    } else {
                        0.0
                    }
                })
                .collect::<Vec<_>>();
            let medium_exp = (0..len)
                .map(|index| {
                    let age = len - 1 - index;
                    if age < 30 {
                        0.5_f64.powf(age as f64 / 10.0)
                    } else {
                        0.0
                    }
                })
                .collect::<Vec<_>>();
            let recent_linear = (1..=len).map(|value| value as f64).collect::<Vec<_>>();
            let mut turning = vec![0.0; len];
            if len >= 3 {
                turning[len - 3] = 1.0;
                turning[len - 2] = -2.0;
                turning[len - 1] = 1.0;
            } else if len >= 2 {
                turning[len - 2] = -1.0;
                turning[len - 1] = 1.0;
            }
            Arc::new(TemporalKernelWeights {
                uniform,
                short_exp,
                medium_exp,
                recent_linear,
                turning,
            })
        }))
    })
}

/// 将 `values`（以非有限值 `NaN` 表示缺失）的时序签名直接追加到 `out`，
/// 避免中间 `Vec` 分配与多次遍历。若有效点数不足或标准化方差为零返回 `false`（不修改 `out`）。
pub(super) fn append_temporal_signature_f64(
    values: &[f64],
    segments: usize,
    standardize: bool,
    weights: &TemporalKernelWeights,
    out: &mut Vec<f64>,
) -> bool {
    let len = values.len();
    let mut finite_count = 0usize;
    let mut sum = 0.0;
    for &v in values {
        if v.is_finite() {
            finite_count += 1;
            sum += v;
        }
    }
    if finite_count < 2 {
        return false;
    }
    let (mean, inv_std) = if standardize {
        let mean = sum / finite_count as f64;
        let mut var_sum = 0.0;
        for &v in values {
            if v.is_finite() {
                let d = v - mean;
                var_sum += d * d;
            }
        }
        let std = (var_sum / finite_count as f64).sqrt();
        if std <= EPS {
            return false;
        }
        (mean, 1.0 / std)
    } else {
        (0.0, 1.0)
    };

    out.reserve(segments + KERNEL_NAMES.len() + 1);
    for segment in 0..segments {
        let start = segment * len / segments;
        let end = (segment + 1) * len / segments;
        let mut seg_sum = 0.0;
        let mut seg_count = 0usize;
        for &v in &values[start..end] {
            if v.is_finite() {
                let x = if standardize { (v - mean) * inv_std } else { v };
                seg_sum += x;
                seg_count += 1;
            }
        }
        out.push(if seg_count == 0 {
            0.0
        } else {
            seg_sum / seg_count as f64
        });
    }

    let mut stage_levels = [0.0; 3];
    for (stage, slot) in stage_levels.iter_mut().enumerate() {
        let start = stage * len / 3;
        let end = (stage + 1) * len / 3;
        let mut s_sum = 0.0;
        let mut s_count = 0usize;
        for &v in &values[start..end] {
            if v.is_finite() {
                let x = if standardize { (v - mean) * inv_std } else { v };
                s_sum += x;
                s_count += 1;
            }
        }
        *slot = if s_count == 0 {
            0.0
        } else {
            s_sum / s_count as f64
        };
    }

    let mut u_num = 0.0;
    let mut u_den = 0.0;
    let mut se_num = 0.0;
    let mut se_den = 0.0;
    let mut me_num = 0.0;
    let mut me_den = 0.0;
    let mut rl_num = 0.0;
    let mut rl_den = 0.0;
    let mut tu_num = 0.0;
    let mut tu_den = 0.0;
    for (i, &v) in values.iter().enumerate() {
        if v.is_finite() {
            let x = if standardize { (v - mean) * inv_std } else { v };
            let wu = weights.uniform[i];
            u_num += x * wu;
            u_den += wu.abs();
            let wse = weights.short_exp[i];
            se_num += x * wse;
            se_den += wse.abs();
            let wme = weights.medium_exp[i];
            me_num += x * wme;
            me_den += wme.abs();
            let wrl = weights.recent_linear[i];
            rl_num += x * wrl;
            rl_den += wrl.abs();
            let wtu = weights.turning[i];
            tu_num += x * wtu;
            tu_den += wtu.abs();
        }
    }
    let proj = |num: f64, den: f64| if den <= EPS { 0.0 } else { num / den };
    out.push(proj(u_num, u_den));
    out.push(proj(se_num, se_den));
    out.push(proj(me_num, me_den));
    out.push(proj(rl_num, rl_den));
    out.push(stage_levels[1] - stage_levels[0]);
    out.push(stage_levels[2] - stage_levels[1]);
    out.push(stage_levels[2] - stage_levels[0]);
    out.push(proj(tu_num, tu_den));
    out.push(1.0);
    true
}

pub(super) fn kernel_responses(values: &[Option<f64>]) -> Vec<f64> {
    let weights = get_temporal_kernel_weights(values.len());
    let stage_levels = pool_series(values, 3);
    let front_to_middle = stage_levels[1] - stage_levels[0];
    let middle_to_back = stage_levels[2] - stage_levels[1];
    let front_to_back = stage_levels[2] - stage_levels[0];
    vec![
        weighted_projection(values, &weights.uniform),
        weighted_projection(values, &weights.short_exp),
        weighted_projection(values, &weights.medium_exp),
        weighted_projection(values, &weights.recent_linear),
        front_to_middle,
        middle_to_back,
        front_to_back,
        weighted_projection(values, &weights.turning),
    ]
}

pub(super) fn temporal_signature(
    values: &[Option<f64>],
    segments: usize,
    standardize: bool,
) -> Option<Vec<f64>> {
    let finite_count = values
        .iter()
        .filter_map(|value| value.filter(|number| number.is_finite()))
        .count();
    if finite_count < 2 {
        return None;
    }
    let transformed = if standardize {
        let mean = values
            .iter()
            .filter_map(|value| value.filter(|number| number.is_finite()))
            .sum::<f64>()
            / finite_count as f64;
        let variance = values
            .iter()
            .filter_map(|value| value.filter(|number| number.is_finite()))
            .map(|value| (value - mean).powi(2))
            .sum::<f64>()
            / finite_count as f64;
        let std = variance.sqrt();
        if std <= EPS {
            return None;
        }
        Cow::Owned(
            values
                .iter()
                .map(|value| value.map(|number| (number - mean) / std))
                .collect::<Vec<_>>(),
        )
    } else {
        Cow::Borrowed(values)
    };
    let mut signature = pool_series(&transformed, segments);
    signature.extend(kernel_responses(&transformed));
    signature.push(1.0);
    Some(signature)
}

#[cfg(test)]
mod tests {
    use crate::trigger_similarity::KERNEL_NAMES;
    use crate::trigger_similarity::fingerprint::kernel_responses;
    use crate::trigger_similarity::fingerprint::temporal_signature;

    #[test]
    fn temporal_signature_contains_pool_and_multiple_kernels() {
        let values = (1..=20).map(|value| Some(value as f64)).collect::<Vec<_>>();
        let signature = temporal_signature(&values, 5, true).expect("signature");
        assert_eq!(signature.len(), 5 + KERNEL_NAMES.len() + 1);
    }

    #[test]
    fn kernels_use_bounded_horizons_and_three_equal_position_stages() {
        let mut spike_at_day_0 = vec![Some(0.0); 40];
        spike_at_day_0[0] = Some(10.0);
        let responses = kernel_responses(&spike_at_day_0);
        assert_eq!(responses[1], 0.0);
        assert_eq!(responses[2], 0.0);
        assert!(responses[0] > 0.0);
    }
}
