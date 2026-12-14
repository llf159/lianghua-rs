use crate::{
    data::{RowData, runtime::row_into_rt},
    download::ind_calc::{cache_ind_build, calc_inds_with_cache},
    expr::eval::Runtime,
};

const EPS: f64 = 1e-12;

#[derive(Debug, Clone)]
pub struct SimulateBarInput {
    pub trade_date: Option<String>,
    pub open_gap_pct: f64,
    pub pct_chg: f64,
    pub pct_chg_relative_to_open: bool,
    pub volume_ratio: f64,
    pub upper_shadow_pct: f64,
    pub lower_shadow_pct: f64,
}

impl SimulateBarInput {
    fn validate(&self) -> Result<(), String> {
        if !self.open_gap_pct.is_finite() {
            return Err("模拟开盘幅度必须是有限数字".to_string());
        }
        if !self.pct_chg.is_finite() {
            return Err("模拟涨幅必须是有限数字".to_string());
        }
        if !self.volume_ratio.is_finite() {
            return Err("模拟量比必须是有限数字".to_string());
        }
        if self.volume_ratio < 0.0 {
            return Err("模拟量比不能小于0".to_string());
        }
        if !self.upper_shadow_pct.is_finite() {
            return Err("模拟上影线必须是有限数字".to_string());
        }
        if self.upper_shadow_pct < 0.0 {
            return Err("模拟上影线不能小于0".to_string());
        }
        if !self.lower_shadow_pct.is_finite() {
            return Err("模拟下影线必须是有限数字".to_string());
        }
        if self.lower_shadow_pct < 0.0 {
            return Err("模拟下影线不能小于0".to_string());
        }
        Ok(())
    }
}

pub fn build_simulated_row_data(
    mut row_data: RowData,
    simulate: &SimulateBarInput,
) -> Result<RowData, String> {
    row_data.validate()?;
    simulate.validate()?;

    let fallback_trade_date = row_data
        .trade_dates
        .last()
        .map(String::as_str)
        .ok_or_else(|| "trade_dates为空".to_string())?;
    let simulated_trade_date = simulate
        .trade_date
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .unwrap_or(fallback_trade_date)
        .to_string();

    let latest_value = |keys: &[&str]| -> Option<f64> {
        for key in keys {
            if let Some(series) = row_data.cols.get(*key) {
                if let Some(value) = series.iter().rev().find_map(|value| *value) {
                    return Some(value);
                }
            }
        }
        None
    };

    let previous_close = latest_value(&["C"]).ok_or_else(|| "模拟数据缺少最近的C".to_string())?;
    let previous_volume = latest_value(&["V"]).unwrap_or(0.0);
    let previous_amount = latest_value(&["AMOUNT"]).unwrap_or(0.0);
    let previous_turnover_rate = latest_value(&["TOR"]);
    let last_turnover_rate = row_data
        .cols
        .get("TOR")
        .and_then(|series| series.last())
        .copied()
        .flatten();

    let simulated_open = previous_close * (1.0 + simulate.open_gap_pct / 100.0);
    let simulated_close = if simulate.pct_chg_relative_to_open {
        simulated_open * (1.0 + simulate.pct_chg / 100.0)
    } else {
        previous_close * (1.0 + simulate.pct_chg / 100.0)
    };
    let body_high = simulated_open.max(simulated_close);
    let body_low = simulated_open.min(simulated_close);
    let simulated_high = body_high * (1.0 + simulate.upper_shadow_pct / 100.0);
    let simulated_low = (body_low * (1.0 - simulate.lower_shadow_pct / 100.0)).max(0.0);
    let simulated_change = simulated_close - previous_close;
    let simulated_pct_chg = if previous_close.abs() >= EPS {
        simulated_change / previous_close * 100.0
    } else {
        0.0
    };
    let simulated_volume = previous_volume * simulate.volume_ratio;
    let simulated_turnover_rate = previous_turnover_rate.map(|value| value * simulate.volume_ratio);

    let simulated_amount = if simulated_volume.abs() < EPS {
        0.0
    } else if previous_volume.abs() >= EPS && previous_amount.abs() >= EPS {
        let previous_avg_price = previous_amount / previous_volume;
        let open_ratio = if previous_close.abs() >= EPS {
            simulated_open / previous_close
        } else {
            1.0
        };
        let close_ratio = if previous_close.abs() >= EPS {
            simulated_close / previous_close
        } else {
            1.0
        };
        simulated_volume * (previous_avg_price * (open_ratio + close_ratio) / 2.0).max(0.0)
    } else {
        simulated_volume * ((simulated_open + simulated_close) / 2.0).max(0.0)
    };

    row_data.trade_dates.push(simulated_trade_date);

    for series in row_data.cols.values_mut() {
        series.push(series.last().copied().flatten());
    }

    let total_len = row_data.trade_dates.len();
    let has_turnover_col = previous_turnover_rate.is_some() || row_data.cols.contains_key("TOR");

    for (key, value) in [
        ("O", Some(simulated_open)),
        ("H", Some(simulated_high)),
        ("L", Some(simulated_low)),
        ("C", Some(simulated_close)),
        ("PRE_CLOSE", Some(previous_close)),
        ("CHANGE", Some(simulated_change)),
        ("PCT_CHG", Some(simulated_pct_chg)),
        ("V", Some(simulated_volume)),
        ("AMOUNT", Some(simulated_amount)),
    ] {
        let series = row_data
            .cols
            .entry(key.to_string())
            .or_insert_with(|| vec![None; total_len]);
        if series.len() < total_len {
            series.resize(total_len, None);
        }
        if let Some(last) = series.last_mut() {
            *last = value;
        }
    }

    if has_turnover_col {
        let series = row_data
            .cols
            .entry("TOR".to_string())
            .or_insert_with(|| vec![None; total_len]);
        if series.len() < total_len {
            series.resize(total_len, None);
        }
        if let Some(last) = series.last_mut() {
            *last = simulated_turnover_rate;
        }
    }

    if let Some(series) = row_data.cols.get_mut("TOR_R") {
        let previous_adjusted = series.get(total_len - 2).copied().flatten();
        let adjusted = previous_adjusted
            .zip(last_turnover_rate)
            .map(|(value, _)| value * simulate.volume_ratio)
            .filter(|value| value.is_finite());
        if let Some(last) = series.last_mut() {
            *last = adjusted;
        }
    }

    if let Some(series) = row_data.cols.get_mut("TOTAL_MV_YI") {
        if let Some(last) = series.last_mut() {
            *last = crate::data::extras::estimate_market_cap(
                Some(simulated_amount),
                simulated_turnover_rate,
            );
        }
    }

    row_data.validate()?;
    Ok(row_data)
}

pub fn build_simulated_runtime(
    source_dir: &str,
    row_data: RowData,
    simulate: &SimulateBarInput,
) -> Result<Runtime, String> {
    let mut row_data = build_simulated_row_data(row_data, simulate)?;
    let indicator_cache = cache_ind_build(source_dir)?;

    if !indicator_cache.is_empty() {
        for (name, series) in calc_inds_with_cache(&indicator_cache, row_data.clone())? {
            row_data.cols.insert(name, series);
        }
    }

    row_into_rt(row_data)
}

#[cfg(test)]
mod tests {
    use super::{SimulateBarInput, build_simulated_row_data, build_simulated_runtime};
    use crate::expr::eval::Value;
    use std::collections::HashMap;

    fn assert_close(left: Option<f64>, right: Option<f64>) {
        match (left, right) {
            (Some(a), Some(b)) => assert!((a - b).abs() < 1e-9, "left={a}, right={b}"),
            (None, None) => {}
            _ => panic!("left={left:?}, right={right:?}"),
        }
    }

    fn sample_row_data() -> crate::data::RowData {
        let mut cols = HashMap::new();
        cols.insert("O".to_string(), vec![Some(9.8), Some(10.0)]);
        cols.insert("H".to_string(), vec![Some(10.1), Some(10.3)]);
        cols.insert("L".to_string(), vec![Some(9.7), Some(9.9)]);
        cols.insert("C".to_string(), vec![Some(10.0), Some(10.2)]);
        cols.insert("V".to_string(), vec![Some(100.0), Some(120.0)]);
        cols.insert("AMOUNT".to_string(), vec![Some(1000.0), Some(1260.0)]);
        cols.insert("PRE_CLOSE".to_string(), vec![Some(9.7), Some(10.0)]);
        cols.insert("CHANGE".to_string(), vec![Some(0.3), Some(0.2)]);
        cols.insert("PCT_CHG".to_string(), vec![Some(3.0928), Some(2.0)]);
        cols.insert("TOR".to_string(), vec![Some(1.0), Some(1.2)]);
        cols.insert("TOTAL_MV_YI".to_string(), vec![Some(1.0), Some(1.05)]);
        cols.insert("ZHANG".to_string(), vec![Some(0.095), Some(0.095)]);

        crate::data::RowData {
            trade_dates: vec!["20260403".to_string(), "20260407".to_string()],
            cols,
        }
    }

    #[test]
    fn build_simulated_row_data_appends_new_tail() {
        let input = SimulateBarInput {
            trade_date: Some("20260408".to_string()),
            open_gap_pct: 0.0,
            pct_chg: 5.0,
            pct_chg_relative_to_open: false,
            volume_ratio: 1.5,
            upper_shadow_pct: 0.0,
            lower_shadow_pct: 0.0,
        };

        let row_data = build_simulated_row_data(sample_row_data(), &input).expect("simulate row");

        assert_eq!(
            row_data.trade_dates.last().map(String::as_str),
            Some("20260408")
        );
        assert_eq!(
            row_data.cols["PRE_CLOSE"].last().copied().flatten(),
            Some(10.2)
        );
        assert_close(row_data.cols["C"].last().copied().flatten(), Some(10.71));
        assert_close(row_data.cols["V"].last().copied().flatten(), Some(180.0));
        assert_close(
            row_data.cols["TOTAL_MV_YI"].last().copied().flatten(),
            Some(1.07625),
        );
        assert_close(row_data.cols["TOR"].last().copied().flatten(), Some(1.8));
        assert_close(
            row_data.cols["ZHANG"].last().copied().flatten(),
            Some(0.095),
        );
    }

    #[test]
    fn build_simulated_runtime_keeps_latest_tail_values() {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("system time")
            .as_nanos();
        let temp_dir = std::env::temp_dir().join(format!(
            "lianghua-simulate-test-{}-{nanos}",
            std::process::id()
        ));
        std::fs::create_dir_all(&temp_dir).expect("create temp dir");
        let source_dir = temp_dir.to_str().expect("utf8 path");
        std::fs::write(
            crate::data::ind_toml_path(source_dir),
            "version = 1\n[[ind]]\nname = \"SIM_DIFF\"\nexpr = \"C - O\"\nprec = 4\n",
        )
        .expect("write ind.toml");

        let input = SimulateBarInput {
            trade_date: Some("20260408".to_string()),
            open_gap_pct: 0.0,
            pct_chg: -2.0,
            pct_chg_relative_to_open: false,
            volume_ratio: 0.5,
            upper_shadow_pct: 0.0,
            lower_shadow_pct: 0.0,
        };

        let runtime = build_simulated_runtime(source_dir, sample_row_data(), &input);
        let _ = std::fs::remove_dir_all(&temp_dir);
        let runtime = runtime.expect("simulate runtime");

        let close_series = match runtime.vars.get("C") {
            Some(Value::NumSeries(series)) => series.as_slice(),
            Some(Value::SharedNumSeries(series)) => series.as_slice(),
            _ => panic!("missing close series"),
        };
        let volume_series = match runtime.vars.get("V") {
            Some(Value::NumSeries(series)) => series.as_slice(),
            Some(Value::SharedNumSeries(series)) => series.as_slice(),
            _ => panic!("missing volume series"),
        };
        let diff_series = match runtime.vars.get("SIM_DIFF") {
            Some(Value::NumSeries(series)) => series.as_slice(),
            Some(Value::SharedNumSeries(series)) => series.as_slice(),
            _ => panic!("missing indicator series"),
        };

        assert_close(close_series.last().copied().flatten(), Some(9.996));
        assert_close(volume_series.last().copied().flatten(), Some(60.0));
        assert_close(diff_series.last().copied().flatten(), Some(-0.204));
    }

    #[test]
    fn build_simulated_row_data_supports_gap_and_shadows() {
        let input = SimulateBarInput {
            trade_date: Some("20260408".to_string()),
            open_gap_pct: 2.0,
            pct_chg: 3.0,
            pct_chg_relative_to_open: true,
            volume_ratio: 1.0,
            upper_shadow_pct: 1.5,
            lower_shadow_pct: 2.0,
        };

        let row_data = build_simulated_row_data(sample_row_data(), &input).expect("simulate row");

        assert_close(row_data.cols["O"].last().copied().flatten(), Some(10.404));
        assert_close(row_data.cols["C"].last().copied().flatten(), Some(10.71612));
        assert_close(
            row_data.cols["H"].last().copied().flatten(),
            Some(10.8768618),
        );
        assert_close(row_data.cols["L"].last().copied().flatten(), Some(10.19592));
        assert_close(
            row_data.cols["PCT_CHG"].last().copied().flatten(),
            Some(5.06),
        );
    }

    #[test]
    fn build_simulated_row_data_validates_inputs_and_handles_edge_cases() {
        let base = SimulateBarInput {
            trade_date: None,
            open_gap_pct: 0.0,
            pct_chg: 0.0,
            pct_chg_relative_to_open: false,
            volume_ratio: 1.0,
            upper_shadow_pct: 0.0,
            lower_shadow_pct: 0.0,
        };

        for invalid in [
            SimulateBarInput {
                open_gap_pct: f64::NAN,
                ..base.clone()
            },
            SimulateBarInput {
                pct_chg: f64::INFINITY,
                ..base.clone()
            },
            SimulateBarInput {
                volume_ratio: f64::NAN,
                ..base.clone()
            },
            SimulateBarInput {
                volume_ratio: -0.1,
                ..base.clone()
            },
            SimulateBarInput {
                upper_shadow_pct: f64::INFINITY,
                ..base.clone()
            },
            SimulateBarInput {
                upper_shadow_pct: -1.0,
                ..base.clone()
            },
            SimulateBarInput {
                lower_shadow_pct: f64::NAN,
                ..base.clone()
            },
            SimulateBarInput {
                lower_shadow_pct: -1.0,
                ..base.clone()
            },
        ] {
            assert!(invalid.validate().is_err());
            assert!(build_simulated_row_data(sample_row_data(), &invalid).is_err());
        }

        let edge = SimulateBarInput {
            trade_date: None,
            volume_ratio: 0.0,
            lower_shadow_pct: 150.0,
            ..base
        };
        let row_data = build_simulated_row_data(sample_row_data(), &edge).expect("edge case");
        assert_eq!(
            row_data.trade_dates.last().map(String::as_str),
            Some("20260407")
        );
        assert_close(row_data.cols["V"].last().copied().flatten(), Some(0.0));
        assert_close(row_data.cols["AMOUNT"].last().copied().flatten(), Some(0.0));
        assert_close(row_data.cols["L"].last().copied().flatten(), Some(0.0));
    }
}
