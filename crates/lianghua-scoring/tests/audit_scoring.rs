use std::collections::BTreeMap;

use lianghua_scoring::{
    data::ScoreRule,
    expr::eval::{Runtime, Value},
    scoring::{evaluate_cached_rule_triggers, rule_cache::cache_rules},
};
use serde_json::json;

#[test]
fn scoring_complex_rules_match_independent_calculation() {
    // 8 trading days of synthetic OHLCV
    let dates: Vec<String> = (1..=8).map(|d| format!("2026010{d}")).collect();
    let c = vec![
        Some(10.0),
        Some(10.5),
        Some(11.0),
        Some(10.8),
        Some(11.5),
        Some(12.0),
        Some(12.2),
        Some(11.8),
    ];
    let v = vec![
        Some(100.0),
        Some(120.0),
        Some(150.0),
        Some(90.0),
        Some(200.0),
        Some(220.0),
        Some(180.0),
        Some(110.0),
    ];

    let rules = cache_rules(vec![
        ScoreRule {
            id: Some("breakout".into()),
            name: "放量均线突破".into(),
            enabled: true,
            tags: vec!["趋势".into()],
            explain: "独立校验规则".into(),
            // Multi-statement expression with MA, HHV, REF, IN, DIV
            when: r#"
                M3 := MA(C, 3);
                VR := DIV(V, REF(V, 1));
                (C > M3) AND (C >= REF(HHV(C, 3), 1)) AND (VR IN [0.8, 3.0])
            "#
            .into(),
            fields: BTreeMap::from([
                ("ma3".into(), "MA(C, 3)".into()),
                ("vr".into(), "DIV(V, REF(V, 1))".into()),
                ("above_12".into(), "C >= 12".into()),
            ]),
            progress_hint: None,
            intraday_watch: None,
            intraday_watch_hint: None,
            similarity_score: None,
            similarity_score_hint: None,
            five_day_score: None,
            five_day_score_hint: None,
            sector_score: None,
            sector_score_hint: None,
            composite_weights: None,
            composite_hint: None,
        },
        ScoreRule {
            id: Some("streak_reset".into()),
            name: "缺失重置连板".into(),
            enabled: true,
            tags: vec![],
            explain: String::new(),
            when: "X > 0".into(),
            fields: BTreeMap::new(),
            progress_hint: None,
            intraday_watch: None,
            intraday_watch_hint: None,
            similarity_score: None,
            similarity_score_hint: None,
            five_day_score: None,
            five_day_score_hint: None,
            sector_score: None,
            sector_score_hint: None,
            composite_weights: None,
            composite_hint: None,
        },
    ])
    .unwrap();

    let mut rt = Runtime::default();
    rt.vars.insert("C".into(), Value::NumSeries(c.clone()));
    rt.vars.insert("V".into(), Value::NumSeries(v.clone()));
    rt.vars.insert(
        "X".into(),
        Value::NumSeries(vec![
            Some(1.0),
            Some(2.0),
            None, // Unknown collapses to false; 1-day gap still continues streak
            Some(3.0),
            Some(4.0),
            Some(5.0),
            Some(-1.0),
            Some(6.0),
        ]),
    );

    // Independent manual check for rule 0:
    // i=0,1,2: REF(HHV(C,3),1) is None (needs i>=3)
    // i=3: C=10.8, M3=(10.5+11+10.8)/3=10.7667 (C>M3 T), prev HHV3=11.0 (10.8>=11 F) -> false
    // i=4: C=11.5, M3=(11+10.8+11.5)/3=11.1 (T), prev HHV3=max(10.5,11,10.8)=11.0 (T), VR=200/90=2.222 in [0.8,3] (T) -> HIT (streak 1)
    // i=5: C=12.0, M3=(10.8+11.5+12)/3=11.4333 (T), prev HHV3=max(11,10.8,11.5)=11.5 (T), VR=220/200=1.1 in [0.8,3] (T) -> HIT (streak 2)
    // i=6: C=12.2, M3=(11.5+12+12.2)/3=11.9 (T), prev HHV3=max(10.8,11.5,12)=12.0 (T), VR=180/220=0.8182 in [0.8,3] (T) -> HIT (streak 3)
    // i=7: C=11.8, M3=12.0 (F) -> false
    let rows0 = evaluate_cached_rule_triggers(&rules[0], "000001.SZ", &dates, 3, &mut rt).unwrap();
    assert_eq!(rows0.len(), 3);
    assert_eq!(
        rows0
            .iter()
            .map(|r| (r.trade_date.as_str(), r.streak))
            .collect::<Vec<_>>(),
        vec![("20260105", 1), ("20260106", 2), ("20260107", 3)]
    );
    let f5: serde_json::Value = serde_json::from_str(&rows0[1].fields_json).unwrap();
    assert_eq!(f5["above_12"], json!(true));
    assert!((f5["vr"].as_f64().unwrap() - 1.1).abs() < 1e-12);
    assert!((f5["ma3"].as_f64().unwrap() - (34.3 / 3.0)).abs() < 1e-12);

    // Ensure local variables M3 / VR did not leak into Runtime
    assert!(!rt.vars.contains_key("M3"));
    assert!(!rt.vars.contains_key("VR"));

    // Rule 1: start_index = 2, i=0,1 hit (streak 1,2), None at i=2 is a 1-day gap (<=3),
    // so i=3,4,5 continue as 3,4,5; i=6 is another 1-day gap, so i=7 continues as 6.
    let rows1 = evaluate_cached_rule_triggers(&rules[1], "000001.SZ", &dates, 2, &mut rt).unwrap();
    assert_eq!(
        rows1
            .iter()
            .map(|r| (r.trade_date.as_str(), r.streak))
            .collect::<Vec<_>>(),
        vec![
            ("20260104", 3),
            ("20260105", 4),
            ("20260106", 5),
            ("20260108", 6)
        ]
    );
}
