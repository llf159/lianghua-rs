use crate::data::cyq_chen::{ChenChipBar, ChipBucket, EPS};

use crate::data::RowData;
use std::sync::Arc;
pub(super) fn validate_row_shape(row_data: &RowData) -> Result<(), String> {
    row_data.validate()?;

    for window in row_data.trade_dates.windows(2) {
        if window[0] >= window[1] {
            return Err("RowData.trade_dates必须升序且不可重复".to_string());
        }
    }

    required_series(row_data, "O")?;
    required_series(row_data, "H")?;
    required_series(row_data, "L")?;
    required_series(row_data, "C")?;
    turnover_series(row_data)?;

    Ok(())
}

pub(super) fn required_series<'a>(
    row_data: &'a RowData,
    key: &str,
) -> Result<&'a [Option<f64>], String> {
    row_data
        .cols
        .get(key)
        .map(Vec::as_slice)
        .ok_or_else(|| format!("RowData 缺少 {key} 列"))
}

pub(super) fn turnover_series(row_data: &RowData) -> Result<&[Option<f64>], String> {
    row_data
        .cols
        .get("TOR")
        .map(Vec::as_slice)
        .ok_or_else(|| "RowData 缺少 TOR 列".to_string())
}

pub(super) fn build_validated_bars(
    row_data: &RowData,
    output_start_index: usize,
) -> Result<Vec<Option<ChenChipBar>>, String> {
    let open_series = required_series(row_data, "O")?;
    let high_series = required_series(row_data, "H")?;
    let low_series = required_series(row_data, "L")?;
    let close_series = required_series(row_data, "C")?;
    let turnover_series = turnover_series(row_data)?;

    let mut bars = Vec::with_capacity(row_data.trade_dates.len());
    for index in 0..row_data.trade_dates.len() {
        match (|trade_date: &str,
                open: Option<f64>,
                high: Option<f64>,
                low: Option<f64>,
                close: Option<f64>,
                turnover_rate: Option<f64>|
         -> Result<ChenChipBar, String> {
            let open = required_value(trade_date, "O", open)?;
            let high = required_value(trade_date, "H", high)?;
            let low = required_value(trade_date, "L", low)?;
            let close = required_value(trade_date, "C", close)?;
            let turnover_rate = required_value(trade_date, "TOR", turnover_rate)?;

            for (name, value) in [("O", open), ("H", high), ("L", low), ("C", close)] {
                if !value.is_finite() || value <= 0.0 {
                    return Err(format!("{trade_date} 的{name}必须是有限正数"));
                }
            }
            if high + EPS < low {
                return Err(format!("{trade_date} 的最高价小于最低价"));
            }
            if !turnover_rate.is_finite() || !(0.0..=100.0).contains(&turnover_rate) {
                return Err(format!("{trade_date} 的换手率必须是[0,100]之间的有限数值"));
            }

            Ok(ChenChipBar {
                trade_date: trade_date.to_string(),
                open,
                high,
                low,
                close,
                turnover_rate,
                model_turnover_rate: turnover_rate,
            })
        })(
            row_data.trade_dates[index].as_str(),
            open_series[index],
            high_series[index],
            low_series[index],
            close_series[index],
            turnover_series[index],
        ) {
            Ok(bar) => bars.push(Some(bar)),
            Err(error) if index < output_start_index => {
                let _ = error;
                bars.push(None);
            }
            Err(error) => return Err(error),
        }
    }

    let mut history = std::collections::VecDeque::new();
    let mut turnover_sum = 0.0;
    for bar in bars.iter_mut().flatten() {
        let baseline = if history.is_empty() {
            bar.turnover_rate
        } else {
            turnover_sum / history.len() as f64
        };
        bar.model_turnover_rate = if bar.turnover_rate == 0.0 {
            0.0
        } else if baseline > 0.0 {
            (super::CHEN_NORMAL_TURNOVER * bar.turnover_rate / baseline).min(100.0)
        } else {
            super::CHEN_NORMAL_TURNOVER
        };
        history.push_back(bar.turnover_rate);
        if history.len() > super::CHEN_TURNOVER_HISTORY_DAYS {
            history.pop_front();
        }
        // A short rolling sum also resets exactly after an all-zero window.
        turnover_sum = history.iter().sum::<f64>();
    }
    Ok(bars)
}

pub(super) fn required_value(
    trade_date: &str,
    name: &str,
    value: Option<f64>,
) -> Result<f64, String> {
    value.ok_or_else(|| format!("{trade_date} 缺少 {name}"))
}

pub(super) fn bucket_step(bucket_pct: f64) -> f64 {
    1.0 + bucket_pct / 100.0
}

pub(super) fn build_initial_buckets(
    min_price: f64,
    max_price: f64,
    step: f64,
) -> Result<Vec<ChipBucket>, String> {
    if !min_price.is_finite() || !max_price.is_finite() {
        return Ok(Vec::new());
    }
    if !step.is_finite() || step <= 1.0 {
        return Err("bucket_pct必须是有限正数".to_string());
    }

    let mut boundaries = vec![min_price];
    let mut upper = min_price;
    while upper + EPS < max_price {
        upper *= step;
        if !upper.is_finite() {
            return Err("动态分桶价格边界出现非有限数值".to_string());
        }
        if upper <= *boundaries.last().expect("boundary exists") + EPS {
            return Err("动态分桶价格边界未递增".to_string());
        }
        boundaries.push(upper);
    }

    if boundaries.len() == 1 {
        boundaries.push(min_price * step);
    }

    let bucket_count = boundaries.len() - 1;
    let main_each = 50.0 / bucket_count as f64;
    let retail_each = 50.0 / bucket_count as f64;

    let mut buckets = Vec::with_capacity(bucket_count);
    for index in 0..bucket_count {
        buckets.push(ChipBucket {
            price_low: boundaries[index],
            price_high: boundaries[index + 1],
            main_chip: main_each,
            retail_chip: retail_each,

            origin: Some(super::ChenChipOrigin {
                initial_main: main_each,
                initial_retail: retail_each,
            }),
            rateo: None,
            rateh: None,
            ratel: None,
            ratec: None,
        });
    }

    Ok(buckets)
}

pub(super) fn compute_bucket_rate_series(
    bars: &[Option<ChenChipBar>],
    cost_price: f64,
    fields: [bool; 4],
) -> [Option<Arc<Vec<Option<f64>>>>; 4] {
    std::array::from_fn(|index| {
        fields[index].then(|| {
            Arc::new(
                bars.iter()
                    .map(|bar| {
                        bar.as_ref().map(|bar| {
                            let price = match index {
                                0 => bar.open,
                                1 => bar.high,
                                2 => bar.low,
                                _ => bar.close,
                            };
                            (price - cost_price) / cost_price * 100.0
                        })
                    })
                    .collect(),
            )
        })
    })
}

pub(super) fn ensure_bucket_rate_series(
    buckets: &mut [ChipBucket],
    bars: &[Option<ChenChipBar>],
    fields: [bool; 4],
) {
    for bucket in buckets {
        let [rateo, rateh, ratel, ratec] = compute_bucket_rate_series(bars, bucket.price(), fields);
        bucket.rateo = rateo;
        bucket.rateh = rateh;
        bucket.ratel = ratel;
        bucket.ratec = ratec;
    }
}

pub(super) fn expand_buckets_for_bar(
    buckets: &mut Vec<ChipBucket>,
    main_ratio_history: &mut Vec<Arc<Vec<Option<f64>>>>,
    series_len: usize,
    low: f64,
    high: f64,
    step: f64,
    bars: &[Option<ChenChipBar>],
    rate_fields: [bool; 4],
) -> Result<(), String> {
    if buckets.is_empty() {
        return Err("价格分桶为空，无法计算筹码快照".to_string());
    }

    let track_main_ratio_history = !main_ratio_history.is_empty();
    let first_low = buckets.first().expect("bucket exists").price_low;
    let last_high = buckets.last().expect("bucket exists").price_high;

    let low_expand_count = if low + EPS < first_low {
        let mut boundary = first_low;
        let mut count = 0usize;
        while low + EPS < boundary {
            let new_low = boundary / step;
            if !new_low.is_finite() || new_low <= 0.0 || new_low + EPS >= boundary {
                return Err("向下扩展价格分桶失败".to_string());
            }
            boundary = new_low;
            count += 1;
        }
        count
    } else {
        0
    };

    let high_expand_count = if high > last_high + EPS {
        let mut boundary = last_high;
        let mut count = 0usize;
        while high > boundary + EPS {
            let new_high = boundary * step;
            if !new_high.is_finite() || new_high <= boundary + EPS {
                return Err("向上扩展价格分桶失败".to_string());
            }
            boundary = new_high;
            count += 1;
        }
        count
    } else {
        0
    };

    if low_expand_count > 0 {
        let mut new_boundaries = Vec::with_capacity(low_expand_count + 1);
        new_boundaries.push(first_low);
        for _ in 0..low_expand_count {
            let prev = *new_boundaries.last().expect("boundary exists");
            let new_low = prev / step;
            new_boundaries.push(new_low);
        }
        new_boundaries.reverse();

        let mut new_buckets = Vec::with_capacity(low_expand_count);
        let mut new_histories = Vec::with_capacity(if track_main_ratio_history {
            low_expand_count
        } else {
            0
        });
        for w in new_boundaries.windows(2) {
            let (pl, ph) = (w[0], w[1]);
            let [rateo, rateh, ratel, ratec] =
                compute_bucket_rate_series(bars, (pl + ph) / 2.0, rate_fields);
            new_buckets.push(ChipBucket {
                price_low: pl,
                price_high: ph,
                main_chip: 0.0,
                retail_chip: 0.0,

                origin: Some(Default::default()),
                rateo,
                rateh,
                ratel,
                ratec,
            });
            if track_main_ratio_history {
                new_histories.push(Arc::new(vec![None; series_len]));
            }
        }

        let insert_pos = 0;
        buckets.splice(insert_pos..insert_pos, new_buckets);
        main_ratio_history.splice(insert_pos..insert_pos, new_histories);
    }

    if high_expand_count > 0 {
        let mut boundary = last_high;
        let mut new_buckets = Vec::with_capacity(high_expand_count);
        let mut new_histories = Vec::with_capacity(if track_main_ratio_history {
            high_expand_count
        } else {
            0
        });
        for _ in 0..high_expand_count {
            let new_high = boundary * step;
            let [rateo, rateh, ratel, ratec] =
                compute_bucket_rate_series(bars, (boundary + new_high) / 2.0, rate_fields);
            new_buckets.push(ChipBucket {
                price_low: boundary,
                price_high: new_high,
                main_chip: 0.0,
                retail_chip: 0.0,

                origin: Some(Default::default()),
                rateo,
                rateh,
                ratel,
                ratec,
            });
            if track_main_ratio_history {
                new_histories.push(Arc::new(vec![None; series_len]));
            }
            boundary = new_high;
        }
        buckets.extend(new_buckets);
        main_ratio_history.extend(new_histories);
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use crate::data::cyq_chen::ChenChipBar;
    use crate::data::cyq_chen::ChipBucket;
    use crate::data::cyq_chen::ChipChangeConfig;
    use crate::data::cyq_chen::bars::expand_buckets_for_bar;
    use std::sync::Arc;

    #[test]
    fn normalized_turnover_uses_only_previous_120_valid_bars() {
        use crate::data::cyq_chen::{CHEN_TURNOVER_HISTORY_DAYS, test_support::sample_row_data};
        let mut row = sample_row_data();
        row.trade_dates = (0..123).map(|i| format!("{i:08}")).collect();
        for key in ["O", "H", "L", "C"] {
            row.cols.insert(key.into(), vec![Some(10.0); 123]);
        }
        let mut turnover = vec![Some(2.0); 123];
        turnover[0] = Some(20.0);
        turnover[121] = Some(4.0);
        turnover[122] = Some(0.0);
        row.cols.insert("TOR".into(), turnover);
        let bars = super::build_validated_bars(&row, 0).unwrap();
        assert_eq!(bars[0].as_ref().unwrap().model_turnover_rate, 1.0);
        assert_eq!(
            bars[CHEN_TURNOVER_HISTORY_DAYS + 1]
                .as_ref()
                .unwrap()
                .model_turnover_rate,
            2.0
        );
        assert_eq!(bars[122].as_ref().unwrap().model_turnover_rate, 0.0);
        assert_eq!(bars[121].as_ref().unwrap().turnover_rate, 4.0);
        for value in row.cols.get_mut("TOR").unwrap().iter_mut().flatten() {
            *value *= 0.1;
        }
        let scaled = super::build_validated_bars(&row, 0).unwrap();
        for (a, b) in bars.iter().flatten().zip(scaled.iter().flatten()) {
            assert!((a.model_turnover_rate - b.model_turnover_rate).abs() < 1e-10);
        }
        let mut tail = row.clone();
        tail.trade_dates.remove(0);
        for values in tail.cols.values_mut() {
            values.remove(0);
        }
        let resumed = super::build_validated_bars(&tail, 120).unwrap();
        assert!(
            (resumed[120].as_ref().unwrap().model_turnover_rate
                - scaled[121].as_ref().unwrap().model_turnover_rate)
                .abs()
                < 1e-10
        );
        row.cols.insert("TOR".into(), vec![Some(0.0); 123]);
        row.cols.get_mut("TOR").unwrap()[121] = Some(1.0);
        row.cols.get_mut("TOR").unwrap()[122] = Some(100.0);
        let bars = super::build_validated_bars(&row, 0).unwrap();
        assert_eq!(bars[120].as_ref().unwrap().model_turnover_rate, 0.0);
        assert_eq!(bars[121].as_ref().unwrap().model_turnover_rate, 1.0);
        assert_eq!(bars[122].as_ref().unwrap().model_turnover_rate, 100.0);
    }

    #[test]
    fn sell_bucket_rate_series_are_enabled_only_when_strategy_uses_rate_fields() {
        let no_rate = ChipChangeConfig::from_toml_str(
            r#"
    version = 5

[[strategy]]
    name = "plain sell"
    holder = "main"
    direction = "sell"
    when = "C > O"
    bias = 1.0

    [[strategy]]
    name = "rate buy"
    holder = "main"
    direction = "buy"
    when = "rateh > 1"
    bias = 1.0
    "#,
        )
        .expect("config should parse")
        .compile()
        .expect("config should compile");
        assert_eq!(no_rate.sell_rate_fields, [false; 4]);

        let with_rate = ChipChangeConfig::from_toml_str(
            r#"
    version = 5

[[strategy]]
    name = "rate sell"
    holder = "main"
    direction = "sell"
    when = "HHV(rateo, 2) > 1"
    bias = 1.0
    "#,
        )
        .expect("config should parse")
        .compile()
        .expect("config should compile");
        assert!(!with_rate.sell_uses_point_rates);
        assert_eq!(with_rate.sell_rate_fields, [true, false, false, false]);

        let shadowed_rate = ChipChangeConfig::from_toml_str(
            r#"
    version = 5

[[strategy]]
    name = "local rate name"
    holder = "main"
    direction = "sell"
    when = "RATEH := C; RATEH > O"
    bias = 1.0
    "#,
        )
        .expect("config should parse")
        .compile()
        .expect("config should compile");
        assert_eq!(shadowed_rate.sell_rate_fields, [false; 4]);
    }

    #[test]
    fn rate_history_allocates_only_referenced_fields() {
        let bars = vec![
            Some(ChenChipBar {
                trade_date: "20240102".into(),
                open: 10.0,
                high: 11.0,
                low: 9.0,
                close: 10.5,
                turnover_rate: 1.0,
                model_turnover_rate: 1.0,
            }),
            None,
        ];
        let [open, high, low, close] =
            super::compute_bucket_rate_series(&bars, 10.0, [false, false, false, true]);
        assert!(open.is_none() && high.is_none() && low.is_none());
        assert_eq!(close.unwrap().as_ref(), &vec![Some(5.0), None]);
    }

    #[test]
    fn incremental_bucket_expansion_skips_rate_history_when_unused() {
        let bars = vec![
            Some(ChenChipBar {
                trade_date: "20240102".to_string(),
                open: 10.0,
                high: 10.2,
                low: 9.8,
                close: 10.1,
                turnover_rate: 1.0,
                model_turnover_rate: 1.0,
            }),
            Some(ChenChipBar {
                trade_date: "20240103".to_string(),
                open: 12.0,
                high: 12.2,
                low: 11.8,
                close: 12.1,
                turnover_rate: 1.0,
                model_turnover_rate: 1.0,
            }),
        ];
        let mut buckets = vec![ChipBucket {
            price_low: 9.0,
            price_high: 11.0,
            main_chip: 50.0,
            retail_chip: 50.0,

            origin: None,
            rateo: None,
            rateh: None,
            ratel: None,
            ratec: None,
        }];
        let mut main_ratio_history = vec![Arc::new(vec![None; bars.len()])];

        expand_buckets_for_bar(
            &mut buckets,
            &mut main_ratio_history,
            bars.len(),
            11.8,
            12.2,
            1.1,
            &bars,
            [false; 4],
        )
        .expect("expand buckets");

        assert!(buckets.len() > 1);
        assert!(buckets.iter().all(|bucket| {
            bucket.rateo.is_none()
                && bucket.rateh.is_none()
                && bucket.ratel.is_none()
                && bucket.ratec.is_none()
        }));
    }
}
