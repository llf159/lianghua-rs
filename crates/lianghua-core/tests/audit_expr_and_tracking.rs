use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use lianghua_core::expr::{
    eval::{Runtime, Truth, Value},
    optimize::CompiledExpression,
    panel::{PanelRuntime, PanelSource, PanelValue, StockMatrix},
    parser::Expr,
    validation::parse_expression_program,
};
use lianghua_core::tracking::{TrackDefinition, TrackProgram, TrackStep};

fn assert_series_close(actual: &[Option<f64>], expected: &[Option<f64>], tol: f64, label: &str) {
    assert_eq!(actual.len(), expected.len(), "{label}: length mismatch");
    for (i, (a, e)) in actual.iter().zip(expected.iter()).enumerate() {
        match (a, e) {
            (None, None) => {}
            (Some(av), Some(ev)) => {
                assert!(
                    (av - ev).abs() <= tol,
                    "{label}[{i}]: actual={av}, expected={ev}, diff={}",
                    (av - ev).abs()
                );
            }
            _ => panic!("{label}[{i}]: actual={a:?}, expected={e:?}"),
        }
    }
}

fn eval_num_series(rt: &mut Runtime, expr: &str, len: usize) -> Vec<Option<f64>> {
    let prog = parse_expression_program(expr).unwrap_or_else(|e| panic!("{expr}: {}", e.msg));
    let val = rt
        .eval_program(&prog)
        .unwrap_or_else(|e| panic!("{expr}: {}", e.msg));
    Value::as_num_series(&val, len).unwrap().into_owned()
}

fn eval_truth_series(rt: &mut Runtime, expr: &str, len: usize) -> Vec<Truth> {
    let prog = parse_expression_program(expr).unwrap_or_else(|e| panic!("{expr}: {}", e.msg));
    let val = rt
        .eval_program(&prog)
        .unwrap_or_else(|e| panic!("{expr}: {}", e.msg));
    Value::as_truth_series(&val, len).unwrap().into_owned()
}

#[test]
fn expr_precedence_ranges_math_and_three_valued_logic() {
    let mut rt = Runtime::default();
    rt.vars.insert(
        "C".into(),
        Value::NumSeries(vec![Some(10.0), Some(20.0), None, Some(0.0), Some(15.0)]),
    );

    // Operator precedence: * / before + -, comparisons before AND before OR, unary - and NOT
    let arith = eval_num_series(&mut rt, "1 + 2 * 3 - 4 / 2 + -1", 5);
    assert_series_close(&arith, &[Some(4.0); 5], 1e-12, "arith precedence");

    // IN closed/open/half-open intervals
    assert_eq!(
        eval_truth_series(&mut rt, "C IN [10, 20]", 5),
        vec![
            Truth::True,
            Truth::True,
            Truth::Unknown,
            Truth::False,
            Truth::True
        ]
    );
    assert_eq!(
        eval_truth_series(&mut rt, "C IN (10, 20)", 5),
        vec![
            Truth::False,
            Truth::False,
            Truth::Unknown,
            Truth::False,
            Truth::True
        ]
    );
    assert_eq!(
        eval_truth_series(&mut rt, "C IN [10, 20)", 5),
        vec![
            Truth::True,
            Truth::False,
            Truth::Unknown,
            Truth::False,
            Truth::True
        ]
    );

    // 3-valued logic: False AND Unknown => False; True OR Unknown => True; NOT Unknown => Unknown
    assert_eq!(
        eval_truth_series(&mut rt, "(C == 999) AND (C > 0)", 5),
        vec![
            Truth::False,
            Truth::False,
            Truth::Unknown,
            Truth::False,
            Truth::False
        ]
    );
    assert_eq!(
        eval_truth_series(&mut rt, "(0 == 1) AND (C > 0)", 5),
        vec![Truth::False; 5]
    );
    assert_eq!(
        eval_truth_series(&mut rt, "(1 == 1) OR (C > 0)", 5),
        vec![Truth::True; 5]
    );
    assert_eq!(
        eval_truth_series(&mut rt, "NOT (C > 12)", 5),
        vec![
            Truth::True,
            Truth::False,
            Truth::Unknown,
            Truth::True,
            Truth::False
        ]
    );

    // ISVALID, NULL(), LN, EXP, SQRT, ABS, MAX, MIN, DIV, IF
    assert_series_close(
        &eval_num_series(&mut rt, "ISVALID(C)", 5),
        &[Some(1.0), Some(1.0), Some(0.0), Some(1.0), Some(1.0)],
        1e-12,
        "ISVALID",
    );
    assert_series_close(
        &eval_num_series(&mut rt, "LN(EXP(2)) + SQRT(9) + ABS(-4)", 5),
        &[Some(9.0); 5],
        1e-12,
        "LN/EXP/SQRT/ABS",
    );
    assert_series_close(
        &eval_num_series(&mut rt, "SQRT(-1)", 1),
        &[None],
        1e-12,
        "SQRT(-1) -> None",
    );
    assert_series_close(
        &eval_num_series(&mut rt, "LN(0)", 1),
        &[None],
        1e-12,
        "LN(0) -> None",
    );
    // Division by zero returns 0.0 for both / and DIV
    assert_series_close(
        &eval_num_series(&mut rt, "10 / C", 5),
        &[Some(1.0), Some(0.5), None, Some(0.0), Some(10.0 / 15.0)],
        1e-12,
        "10 / C",
    );
    assert_series_close(
        &eval_num_series(&mut rt, "DIV(10, C)", 5),
        &[Some(1.0), Some(0.5), None, Some(0.0), Some(10.0 / 15.0)],
        1e-12,
        "DIV(10, C)",
    );
    assert_series_close(
        &eval_num_series(&mut rt, "IF(C > 12, MAX(C, 18), MIN(C, 5))", 5),
        &[Some(5.0), Some(20.0), None, Some(0.0), Some(18.0)],
        1e-12,
        "IF/MAX/MIN",
    );
}

#[test]
fn expr_fixed_and_dynamic_window_functions_match_hand_calculation() {
    // 10-bar series so we exercise both small-window (<=8) and deque (>8) HHV/LLV paths.
    let c = vec![
        Some(10.0),
        Some(12.0),
        Some(11.0),
        Some(14.0),
        Some(14.0),
        Some(13.0),
        Some(16.0),
        Some(15.0),
        Some(18.0),
        Some(17.0),
    ];
    let h = vec![
        Some(11.0),
        Some(13.0),
        Some(12.0),
        Some(15.0),
        Some(15.0),
        Some(14.0),
        Some(17.0),
        Some(16.0),
        Some(19.0),
        Some(18.0),
    ];
    let l = vec![
        Some(9.0),
        Some(10.0),
        Some(10.0),
        Some(12.0),
        Some(13.0),
        Some(12.0),
        Some(14.0),
        Some(14.0),
        Some(16.0),
        Some(15.0),
    ];
    let n = c.len();
    let mut rt = Runtime::default();
    rt.vars.insert("C".into(), Value::NumSeries(c.clone()));
    rt.vars.insert("H".into(), Value::NumSeries(h.clone()));
    rt.vars.insert("L".into(), Value::NumSeries(l.clone()));
    rt.vars.insert(
        "P".into(),
        Value::NumSeries(vec![
            Some(1.0),
            Some(2.0),
            Some(3.0),
            Some(2.0),
            Some(3.0),
            Some(2.0),
            Some(3.0),
            Some(2.0),
            Some(3.0),
            Some(4.0),
        ]),
    );

    // MA(C, 3) & SUM(C, 3)
    assert_series_close(
        &eval_num_series(&mut rt, "MA(C, 3)", n),
        &[
            None,
            None,
            Some(33.0 / 3.0),
            Some(37.0 / 3.0),
            Some(39.0 / 3.0),
            Some(41.0 / 3.0),
            Some(43.0 / 3.0),
            Some(44.0 / 3.0),
            Some(49.0 / 3.0),
            Some(50.0 / 3.0),
        ],
        1e-12,
        "MA(C,3)",
    );
    assert_series_close(
        &eval_num_series(&mut rt, "SUM(C, 3)", n),
        &[
            None,
            None,
            Some(33.0),
            Some(37.0),
            Some(39.0),
            Some(41.0),
            Some(43.0),
            Some(44.0),
            Some(49.0),
            Some(50.0),
        ],
        1e-12,
        "SUM(C,3)",
    );

    // STD(C, 3) uses population denominator N=3: for [10, 12, 11], mean=11, var=2/3
    let std3 = eval_num_series(&mut rt, "STD(C, 3)", n);
    assert!((std3[2].unwrap() - (2.0_f64 / 3.0).sqrt()).abs() < 1e-12);

    // HHV / LLV both <=8 and >8 (period=9)
    let hhv9 = eval_num_series(&mut rt, "HHV(C, 9)", n);
    let llv9 = eval_num_series(&mut rt, "LLV(C, 9)", n);
    assert_eq!(hhv9[7], None);
    assert_eq!(hhv9[8], Some(18.0));
    assert_eq!(hhv9[9], Some(18.0));
    assert_eq!(llv9[7], None);
    assert_eq!(llv9[8], Some(10.0));
    assert_eq!(llv9[9], Some(11.0));

    // EMA(C, 3): alpha = 2/(3+1) = 0.5; e0=10, e1=11, e2=11, e3=12.5
    let ema3 = eval_num_series(&mut rt, "EMA(C, 3)", n);
    assert_series_close(
        &ema3[..4],
        &[Some(10.0), Some(11.0), Some(11.0), Some(12.5)],
        1e-12,
        "EMA(C,3)",
    );

    // SMA(C, 4, 1): alpha = 0.25; s0=10, s1=10.5, s2=10.625, s3=11.46875
    let sma41 = eval_num_series(&mut rt, "SMA(C, 4, 1)", n);
    assert_series_close(
        &sma41[..4],
        &[Some(10.0), Some(10.5), Some(10.625), Some(11.46875)],
        1e-12,
        "SMA(C,4,1)",
    );

    // RSV(C, H, L, 3) at i=2: LLV(L,3)=9, HHV(H,3)=13, C=11 => 100*(11-9)/(13-9) = 50.0
    let rsv3 = eval_num_series(&mut rt, "RSV(C, H, L, 3)", n);
    assert_eq!(rsv3[1], None);
    assert!((rsv3[2].unwrap() - 50.0).abs() < 1e-12);

    // GRANK / LRANK tie semantics: equal historical values increment rank
    // At i=4, window [11, 14, 14]: curr=14, history=[11, 14] -> one history >= 14 => GRANK=2;
    // history=[11, 14] -> both <= 14 => LRANK=3.
    let grank3 = eval_num_series(&mut rt, "GRANK(C, 3)", n);
    let lrank3 = eval_num_series(&mut rt, "LRANK(C, 3)", n);
    assert_eq!(grank3[4], Some(2.0));
    assert_eq!(lrank3[4], Some(3.0));

    // BARSLAST, COUNT, EXIST, GET
    // C > REF(C,1): [Unk, T, F, T, F, F, T, F, T, F]
    let bl = eval_num_series(&mut rt, "BARSLAST(C > REF(C, 1))", n);
    assert_series_close(
        &bl,
        &[
            None,
            Some(0.0),
            Some(1.0),
            Some(0.0),
            Some(1.0),
            Some(2.0),
            Some(0.0),
            Some(1.0),
            Some(0.0),
            Some(1.0),
        ],
        1e-12,
        "BARSLAST",
    );
    // GET(cond, C, 2) looks strictly at previous 1..=2 bars (excludes current bar)
    let got = eval_num_series(&mut rt, "GET(C > REF(C, 1), C, 2)", n);
    // i=2: prev true at i=1 (C=12); i=3: prev true at i=1 (dist=2, C=12); i=6: prev true at i=3 (dist=3 > 2 => None)
    assert_eq!(got[2], Some(12.0));
    assert_eq!(got[3], Some(12.0));
    assert_eq!(got[6], None);
    assert_eq!(got[7], Some(16.0));

    // GTOPCOUNT / LTOPCOUNT: top 2 of C in window 3 where C > REF(C, 1)
    // At i=4, window indices 2,3,4 have C=[11,14,14], cond=[F,T,F]; tie breaks by newer index (4 before 3)
    // Top 2 are idx 4 (14, F) and idx 3 (14, T) => GTOPCOUNT = 1.0
    let gtop = eval_num_series(&mut rt, "GTOPCOUNT(C, C > REF(C, 1), 3, 2)", n);
    assert_eq!(gtop[4], Some(1.0));

    // Dynamic window D-functions match fixed-window equivalents at matching period
    let mad = eval_num_series(&mut rt, "MAD(C, P, 5)", n);
    let sumd = eval_num_series(&mut rt, "SUMD(C, P, 5)", n);
    let hhvd = eval_num_series(&mut rt, "HHVD(C, P, 5)", n);
    let llvd = eval_num_series(&mut rt, "LLVD(C, P, 5)", n);
    let refd = eval_num_series(&mut rt, "REFD(C, P, 5)", n);
    let rsvd = eval_num_series(&mut rt, "RSVD(C, H, L, P, 5)", n);
    let stdd = eval_num_series(&mut rt, "STDD(C, P, 5)", n);
    let grankd = eval_num_series(&mut rt, "GRANKD(C, P, 5)", n);
    let lrankd = eval_num_series(&mut rt, "LRANKD(C, P, 5)", n);
    let countd = eval_num_series(&mut rt, "COUNTD(C >= 14, P, 5)", n);
    let existd = eval_truth_series(&mut rt, "EXISTD(C >= 18, P, 5)", n);
    let getd = eval_num_series(&mut rt, "GETD(C > REF(C, 1), C, P, 5)", n);
    let gtopd = eval_num_series(&mut rt, "GTOPCOUNTD(C, C > REF(C, 1), P, 2, 5)", n);
    let ltopd = eval_num_series(&mut rt, "LTOPCOUNTD(C, C > REF(C, 1), P, 2, 5)", n);

    assert_eq!(mad[2], Some(11.0)); // P[2]=3
    assert_eq!(sumd[2], Some(33.0));
    assert_eq!(hhvd[9], Some(18.0)); // P[9]=4 -> [16,15,18,17]
    assert_eq!(llvd[9], Some(15.0));
    assert_eq!(refd[9], Some(13.0)); // 9 - 4 = 5 -> C[5]=13
    assert!((rsvd[2].unwrap() - 50.0).abs() < 1e-12);
    assert!((stdd[2].unwrap() - (2.0_f64 / 3.0).sqrt()).abs() < 1e-12);
    assert_eq!(grankd[4], Some(2.0));
    assert_eq!(lrankd[4], Some(3.0));
    assert_eq!(countd[9], Some(4.0));
    assert_eq!(existd[9], Truth::True);
    assert_eq!(getd[7], Some(16.0));
    assert_eq!(gtopd[4], Some(1.0));
    assert_eq!(ltopd[4], Some(0.0)); // bottom 2 of [11(F), 14(T), 14(F)] -> idx2(11,F), idx4(14,F) => 0.0

    // MDD_RET: daily pct returns [10%, -20%, 10%] => NAV: 1.0 -> 1.1 -> 0.88 -> 0.968
    // Max drawdown from peak 1.1 to 0.88 = (1.1 - 0.88)/1.1 = 20.0%
    rt.vars.insert(
        "RET".into(),
        Value::NumSeries(vec![Some(10.0), Some(-20.0), Some(10.0)]),
    );
    let mdd = eval_num_series(&mut rt, "MDD_RET(RET, 3)", 3);
    assert_series_close(&mdd, &[None, None, Some(20.0)], 1e-12, "MDD_RET");

    // CompiledExpression & eval_program_bool_at equivalence
    let prog =
        parse_expression_program("A:=MA(C,3); B:=MA(C,3); (C > A) AND (B > REF(C,1))").unwrap();
    let compiled = CompiledExpression::compile(&prog, true, &HashSet::new());
    let mut rt_a = rt.clone();
    let mut rt_b = rt.clone();
    let va = compiled.evaluate(&mut rt_a).unwrap();
    let vb = rt_b.eval_program(&prog).unwrap();
    assert_eq!(
        Value::as_truth_series(&va, n).unwrap(),
        Value::as_truth_series(&vb, n).unwrap()
    );
    let scalar_prog = parse_expression_program("ABS(C - REF(C, 1)) >= 2 AND C > 12").unwrap();
    let full_bool = eval_truth_series(&mut rt, "ABS(C - REF(C, 1)) >= 2 AND C > 12", n);
    for day in 0..n {
        assert_eq!(
            rt.eval_program_bool_at(&scalar_prog, day).unwrap(),
            Some(full_bool[day].is_true()),
            "scalar fast-path mismatch at day {day}"
        );
    }
}

#[test]
fn expr_div_null_cross_eps_and_scalar_broadcast_work_consistently() {
    let mut rt = Runtime::default();

    // 1. DIV(NULL(), 2) matches NULL() / 2 -> Truth::Unknown
    let slash_val = rt
        .eval_program(&parse_expression_program("NULL() / 2").unwrap())
        .unwrap();
    let div_val = rt
        .eval_program(&parse_expression_program("DIV(NULL(), 2)").unwrap())
        .unwrap();
    assert_eq!(slash_val, Value::Bool(Truth::Unknown));
    assert_eq!(div_val, Value::Bool(Truth::Unknown));
    assert_eq!(
        rt.eval_program(&parse_expression_program("ABS(NULL())").unwrap())
            .unwrap(),
        Value::Bool(Truth::Unknown)
    );
    assert_eq!(
        rt.eval_program(&parse_expression_program("MAX(NULL(), 2)").unwrap())
            .unwrap(),
        Value::Bool(Truth::Unknown)
    );
    assert_eq!(
        rt.eval_program(&parse_expression_program("MIN(1, NULL())").unwrap())
            .unwrap(),
        Value::Bool(Truth::Unknown)
    );

    // 2. CROSS uses EPS tolerance consistent with > and <= (float noise 0.1+0.2 vs 0.3 does not false-trigger)
    rt.vars.insert(
        "A".into(),
        Value::NumSeries(vec![Some(0.3), Some(0.1 + 0.2), Some(0.3001)]),
    );
    rt.vars.insert(
        "B".into(),
        Value::NumSeries(vec![Some(0.3), Some(0.3), Some(0.3)]),
    );
    let gt = eval_truth_series(&mut rt, "A > B", 3);
    let cross = eval_truth_series(&mut rt, "CROSS(A, B)", 3);
    assert_eq!(gt, vec![Truth::False, Truth::False, Truth::True]);
    assert_eq!(cross, vec![Truth::Unknown, Truth::False, Truth::True]);

    // 3. ABS/MAX/MIN on scalars return scalar Value::Num and broadcast with series
    rt.vars.insert(
        "S".into(),
        Value::NumSeries(vec![Some(1.0), Some(2.0), Some(3.0)]),
    );
    assert_series_close(
        &eval_num_series(&mut rt, "S + ABS(-1)", 3),
        &[Some(2.0), Some(3.0), Some(4.0)],
        1e-12,
        "S + ABS(-1)",
    );
    assert_series_close(
        &eval_num_series(&mut rt, "S + MAX(1, 2)", 3),
        &[Some(3.0), Some(4.0), Some(5.0)],
        1e-12,
        "S + MAX(1, 2)",
    );
    assert_series_close(
        &eval_num_series(&mut rt, "S + MIN(1, 2)", 3),
        &[Some(2.0), Some(3.0), Some(4.0)],
        1e-12,
        "S + MIN(1, 2)",
    );
}

#[test]
fn tracking_rolling_scores_and_bool_series_window_bug() {
    // 1. Hand-verified TrackProgram rolling_scores:
    // Start when C >= 10, capture A_C = C, step1 when C >= A_C + 2 (+5 pts), signal when C >= A_C + 3 (+10 pts),
    // invalidate when C < A_C - 2.
    let def = TrackDefinition {
        id: "audit_track".into(),
        name: "审计跟踪".into(),
        enabled: true,
        source: None,
        start: Some("C >= 10".into()),
        ttl: 4,
        max_age: Some(6),
        capture: BTreeMap::from([("A_C".into(), "C".into())]),
        invalidate: Some("C < A_C - 2".into()),
        eligible: None,
        steps: vec![TrackStep {
            name: "突破".into(),
            when: "C >= A_C + 2".into(),
            points: 5.0,
        }],
        signal: Some("C >= A_C + 3".into()),
        points: 10.0,
        score_until: None,
    };
    let prog = TrackProgram::compile(&def).unwrap();
    let dates: Vec<String> = (1..=6).map(|d| format!("2026010{d}")).collect();
    let mut rt = Runtime::default();
    // Day0: 9 (no start)
    // Day1: 10 (start! A_C=10, score=0)
    // Day2: 12 (step1 hit -> 5)
    // Day3: 13 (signal hit -> 5+10=15)
    // Day4: 11 (still active, score held=15)
    // Day5: 7 (< A_C-2=8 -> invalidated -> 0)
    rt.vars.insert(
        "C".into(),
        Value::NumSeries(vec![
            Some(9.0),
            Some(10.0),
            Some(12.0),
            Some(13.0),
            Some(11.0),
            Some(7.0),
        ]),
    );
    let (scores, _) = prog
        .rolling_scores(&def, &rt, &dates, &dates, "20260101", None)
        .unwrap();
    assert_eq!(scores, vec![0.0, 0.0, 5.0, 15.0, 15.0, 0.0]);

    // 2. PreparedTrackExpression properly slices cached BoolSeries for non-scalar track expressions:
    // Start at day1 (C=10, A_C=10). On day2 (C=12 > 10, EXIST(C>10, 2)=True, AGE=1):
    // COUNTD(EXIST(C>10, 2) AND C > A_C, AGE, 4) = 1 >= 1 -> signal triggers (1.0) and holds through day5!
    let bool_slice_def = TrackDefinition {
        id: "bool_slice_ok".into(),
        name: "布尔切片正常".into(),
        enabled: true,
        source: None,
        start: Some("C >= 10".into()),
        ttl: 4,
        max_age: Some(4),
        capture: BTreeMap::from([("A_C".into(), "C".into())]),
        invalidate: None,
        eligible: None,
        steps: vec![],
        signal: Some("COUNTD(EXIST(C > 10, 2) AND C > A_C, AGE, 4) >= 1".into()),
        points: 1.0,
        score_until: None,
    };
    let bool_slice_prog = TrackProgram::compile(&bool_slice_def).unwrap();
    let (bool_scores, _) = bool_slice_prog
        .rolling_scores(&bool_slice_def, &rt, &dates, &dates, "20260101", None)
        .unwrap();
    assert_eq!(bool_scores, vec![0.0, 0.0, 1.0, 1.0, 1.0, 1.0]);
}

#[test]
fn panel_cross_section_grouped_count_and_sample_std() {
    struct SimpleSource(usize, usize);
    impl PanelSource for SimpleSource {
        fn eval_stock(
            &mut self,
            _: &Expr,
            _: &HashMap<String, PanelValue>,
        ) -> Result<PanelValue, String> {
            unreachable!()
        }
        fn stock_count(&self) -> usize {
            self.0
        }
        fn date_count(&self) -> usize {
            self.1
        }
        fn present(&self, _: usize, _: usize) -> bool {
            true
        }
    }

    let mut prt = PanelRuntime::new(SimpleSource(3, 1));
    prt.vars.insert(
        "X".into(),
        PanelValue::Stocks(Arc::new(StockMatrix::from_rows(&[&[2.0], &[4.0], &[6.0]]))),
    );
    prt.vars.insert(
        "G".into(),
        PanelValue::Stocks(Arc::new(StockMatrix::from_rows(&[&[1.0], &[1.0], &[2.0]]))),
    );
    // CS_STD uses sample std (N-1): for [2, 4, 6], mean=4, sum_sq=8, var=8/2=4, std=2.0
    let cs_std = prt
        .eval_program(&parse_expression_program("CS_STD(X)").unwrap())
        .unwrap();
    assert!((cs_std.at(0, 0).unwrap() - 2.0).abs() < 1e-12);

    // Ungrouped CS_COUNT with all-false filter returns 0.0, whereas grouped CS_COUNT returns None (NaN)
    let ungrouped_zero = prt
        .eval_program(&parse_expression_program("CS_COUNT(X, 0)").unwrap())
        .unwrap();
    let grouped_zero = prt
        .eval_program(&parse_expression_program("CS_COUNT(X, 0, G)").unwrap())
        .unwrap();
    assert_eq!(ungrouped_zero.at(0, 0), Some(0.0));
    assert_eq!(grouped_zero.at(0, 0), None);
}
