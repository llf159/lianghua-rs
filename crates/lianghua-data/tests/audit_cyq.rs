use std::collections::HashMap;

use lianghua_data::data::{
    RowData,
    cyq::{CyqBar, CyqConfig, compute_cyq_snapshot},
    cyq_chen::{
        ChenChipConfig, ChenChipFeatureState, ChipChangeConfig,
        compute_chen_chip_snapshots_from_initial_bins_with_compiled_config_with_features,
        compute_chen_chip_snapshots_with_compiled_config_with_features,
    },
};

#[test]
fn cyq_chen_conservation_sell_buy_and_checkpoint_equivalence() {
    let row = RowData {
        trade_dates: vec![
            "20260101".into(),
            "20260102".into(),
            "20260103".into(),
            "20260104".into(),
            "20260105".into(),
        ],
        cols: HashMap::from([
            (
                "O".into(),
                vec![Some(10.0), Some(10.2), Some(10.8), Some(11.4), Some(11.0)],
            ),
            (
                "H".into(),
                vec![Some(10.5), Some(11.0), Some(11.6), Some(12.0), Some(11.5)],
            ),
            (
                "L".into(),
                vec![Some(9.8), Some(10.0), Some(10.5), Some(11.0), Some(10.4)],
            ),
            (
                "C".into(),
                vec![Some(10.2), Some(10.8), Some(11.5), Some(11.2), Some(10.6)],
            ),
            (
                "TOR".into(),
                vec![Some(10.0), Some(20.0), Some(25.0), Some(15.0), Some(30.0)],
            ),
        ]),
    };

    let chip_cfg = ChipChangeConfig::from_toml_str(
        r#"
version = 5
sell_fallback = "proportional"

[[strategy]]
name = "profit_main_sell"
holder = "main"
direction = "sell"
when = "RATEC > 5"
bias = 2.0

[[strategy]]
name = "retail_sell"
holder = "retail"
direction = "sell"
when = "C > 0"
bias = 1.0

[[strategy]]
name = "up_main_buy"
holder = "main"
direction = "buy"
when = "C >= O"
bias = 3.0

[[strategy]]
name = "base_retail_buy"
holder = "retail"
direction = "buy"
when = "C > 0"
bias = 1.0
"#,
    )
    .unwrap()
    .compile()
    .unwrap();

    let cfg = ChenChipConfig {
        warmup_days: 0,
        bucket_pct: 5.0,
    };

    let mut full_state = ChenChipFeatureState::default();
    let full_snaps = compute_chen_chip_snapshots_with_compiled_config_with_features(
        &row,
        "20260101",
        &chip_cfg,
        cfg,
        &mut full_state,
    )
    .unwrap();
    assert_eq!(full_snaps.len(), 5);

    // Check independent mathematical invariants on every snapshot
    for snap in &full_snaps {
        let bin_main: f64 = snap.bins.iter().map(|b| b.main_chip).sum();
        let bin_retail: f64 = snap.bins.iter().map(|b| b.retail_chip).sum();
        let bin_total: f64 = snap.bins.iter().map(|b| b.total_chip).sum();
        assert!((bin_total - 100.0).abs() < 1e-8);
        assert!((snap.main_total - bin_main).abs() < 1e-8);
        assert!((snap.retail_total - bin_retail).abs() < 1e-8);
        assert!((snap.total_profit_ratio + snap.total_trapped_ratio - 1.0).abs() < 1e-8);
        match (snap.main_profit_ratio, snap.main_trapped_ratio) {
            (Some(p), Some(t)) => {
                assert!((p + t - 1.0).abs() < 1e-8);
                assert!(snap.main_avg_cost.is_some());
            }
            (None, None) => {
                assert!(snap.main_avg_cost.is_none());
            }
            (p, t) => panic!("main ratio nullability mismatch: {p:?} vs {t:?}"),
        }
        assert!(snap.percent_90.price_low <= snap.percent_70.price_low + 1e-9);
        assert!(snap.percent_70.price_low <= snap.percent_70.price_high + 1e-9);
        assert!(snap.percent_70.price_high <= snap.percent_90.price_high + 1e-9);
        // Daily flow conservation: main_bought + retail_bought == main_sold + retail_sold
        if let Some(flow) = &snap.flow {
            assert!(
                ((flow.main_bought + flow.retail_bought) - (flow.main_sold + flow.retail_sold))
                    .abs()
                    < 1e-8
            );
        }
    }

    // Verify incremental checkpoint continuation from day 2 matches full replay on days 3..5
    let prefix_row = RowData {
        trade_dates: row.trade_dates[..2].to_vec(),
        cols: row
            .cols
            .iter()
            .map(|(k, v)| (k.clone(), v[..2].to_vec()))
            .collect(),
    };
    let mut prefix_state = ChenChipFeatureState::default();
    let prefix_snaps = compute_chen_chip_snapshots_with_compiled_config_with_features(
        &prefix_row,
        "20260101",
        &chip_cfg,
        cfg,
        &mut prefix_state,
    )
    .unwrap();
    let mut resumed_state = prefix_state.clone();
    let resumed_snaps =
        compute_chen_chip_snapshots_from_initial_bins_with_compiled_config_with_features(
            &row,
            "20260103",
            &prefix_snaps[1].bins,
            &[],
            &chip_cfg,
            cfg,
            &mut resumed_state,
        )
        .unwrap();

    assert_eq!(resumed_snaps.len(), 3);
    for (r, f) in resumed_snaps.iter().zip(full_snaps[2..].iter()) {
        assert_eq!(r.trade_date, f.trade_date);
        assert!((r.main_total - f.main_total).abs() < 1e-8);
        match (r.main_avg_cost, f.main_avg_cost) {
            (Some(rv), Some(fv)) => assert!((rv - fv).abs() < 1e-8),
            (None, None) => {}
            (rv, fv) => panic!("main_avg_cost mismatch: {rv:?} vs {fv:?}"),
        }
        assert!((r.total_profit_ratio - f.total_profit_ratio).abs() < 1e-8);
        assert!(
            (r.flow.as_ref().unwrap().main_bought - f.flow.as_ref().unwrap().main_bought).abs()
                < 1e-8
        );
    }
}

#[test]
fn cyq_classic_preserves_turnover_when_narrow_bar_falls_between_grid_points() {
    // Window min=10.0, max=20.0, factor=50 => accuracy = 10/49 ≈ 0.20408.
    // Bar 1 has [low=10.05, high=10.15] between grid 0 (10.0) and grid 1 (10.20408):
    // low_index > high_index now falls back to single-bin placement at avg_index.
    let bars = vec![
        CyqBar {
            trade_date: Some("20260101".into()),
            open: 15.0,
            high: 20.0,
            low: 10.0,
            close: 15.0,
            turnover_rate: 10.0,
        },
        CyqBar {
            trade_date: Some("20260102".into()),
            open: 10.10,
            high: 10.15,
            low: 10.05,
            close: 10.10,
            turnover_rate: 100.0,
        },
    ];
    let snap = compute_cyq_snapshot(&bars, 1, CyqConfig::default()).unwrap();
    assert!(
        snap.total_chips > 0.0,
        "Expected classic CYQ to preserve turnover chips when low_index > high_index"
    );
    assert!((snap.avg_cost - 10.0).abs() <= snap.accuracy);
    assert!((snap.benefit_part - 1.0).abs() < 1e-9);
}
