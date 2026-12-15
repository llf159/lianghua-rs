use std::collections::{BTreeMap, HashMap, HashSet};

use crate::research::{
    panel::{ObjectiveLabels, ResearchPanel},
    types::{
        FactorScanRow, Heatmap2DCell, Heatmap2DResult, ResearchObjectiveConfig, ResearchPeriod,
        ResearchSampleRow, ResearchViewConfig, Response1DResult, Response1DSeries, SplitMetricRow,
    },
};

#[derive(Debug, Clone)]
pub struct ResearchHit {
    pub stock_idx: usize,
    pub day_idx: usize,
    pub progress: Option<f64>,
    pub extra_fields: HashMap<String, f64>,
    /// Optional CYQ overrides (used by chip sandbox live replay)
    pub cyq_q_override: Option<f64>,
    pub cyq_g_override: Option<f64>,
    pub cyq_u_override: Option<f64>,
}

impl ResearchHit {
    pub fn trade_date<'a>(&self, panel: &'a ResearchPanel) -> &'a str {
        &panel.stocks[self.stock_idx].trade_dates[self.day_idx]
    }

    pub fn key(&self, panel: &ResearchPanel) -> String {
        let s = &panel.stocks[self.stock_idx];
        format!("{}|{}", s.ts_code, s.trade_dates[self.day_idx])
    }

    pub fn cyq_q(&self, panel: &ResearchPanel) -> Option<f64> {
        self.cyq_q_override
            .or(panel.stocks[self.stock_idx].cyq_q[self.day_idx])
    }

    pub fn cyq_g(&self, panel: &ResearchPanel) -> Option<f64> {
        self.cyq_g_override
            .or(panel.stocks[self.stock_idx].cyq_g[self.day_idx])
    }

    pub fn cyq_u(&self, panel: &ResearchPanel) -> Option<f64> {
        self.cyq_u_override
            .or(panel.stocks[self.stock_idx].cyq_u[self.day_idx])
    }

    pub fn factor_value(&self, key: &str, panel: &ResearchPanel) -> Option<f64> {
        match key {
            "CYQ_Q" => self.cyq_q(panel),
            "CYQ_G" => self.cyq_g(panel),
            "CYQ_U" => self.cyq_u(panel),
            "progress" => self
                .progress
                .or_else(|| self.extra_fields.get("progress").copied()),
            "PCT_CHG" => panel.stocks[self.stock_idx].pct_chg[self.day_idx],
            other => {
                if let Some(&v) = self.extra_fields.get(other) {
                    return Some(v);
                }
                let td = self.trade_date(panel);
                panel
                    .market_by_date
                    .get(td)
                    .and_then(|m| m.get(other).copied())
            }
        }
    }
}

pub fn default_periods() -> Vec<ResearchPeriod> {
    vec![
        ResearchPeriod {
            id: "p1".to_string(),
            name: "1期(2011-2018)".to_string(),
            start_date: "20110101".to_string(),
            end_date: "20181231".to_string(),
        },
        ResearchPeriod {
            id: "p2".to_string(),
            name: "2期(2019-2022)".to_string(),
            start_date: "20190101".to_string(),
            end_date: "20221231".to_string(),
        },
        ResearchPeriod {
            id: "p3".to_string(),
            name: "3期(2023-今)".to_string(),
            start_date: "20230101".to_string(),
            end_date: "20991231".to_string(),
        },
    ]
}

fn quarter_of_date(d: &str) -> String {
    if d.len() < 6 {
        return "UNKNOWN".to_string();
    }
    let year = &d[0..4];
    let month: u32 = d[4..6].parse().unwrap_or(1);
    let q = (month.saturating_sub(1) / 3) + 1;
    format!("{year}Q{q}")
}

fn in_period(d: &str, p: &ResearchPeriod) -> bool {
    d >= p.start_date.as_str() && d <= p.end_date.as_str()
}

pub fn compute_split_metrics(
    label: String,
    hits: &[&ResearchHit],
    panel: &ResearchPanel,
    labels: &ObjectiveLabels,
    obj: &ResearchObjectiveConfig,
) -> SplitMetricRow {
    let mut sum_ret = 0.0;
    let mut cnt_ret = 0usize;
    let mut sum_surge = 0.0;
    let mut cnt_surge = 0usize;
    let mut big_loss_cnt = 0usize;
    let mut raw_cnt = 0usize;

    let mut qtr_map: HashMap<String, (f64, usize)> = HashMap::new();
    let mut prog_pairs: Vec<(f64, f64)> = Vec::new();

    for hit in hits {
        if let Some(r) = labels.fwd_ret[hit.stock_idx][hit.day_idx] {
            sum_ret += r;
            cnt_ret += 1;
            let q = quarter_of_date(hit.trade_date(panel));
            let qe = qtr_map.entry(q).or_insert((0.0, 0));
            qe.0 += r;
            qe.1 += 1;
            if let Some(p) = hit.factor_value("progress", panel) {
                prog_pairs.push((p, r));
            }
        }
        if let Some(raw) = labels.raw_ret[hit.stock_idx][hit.day_idx] {
            raw_cnt += 1;
            if raw <= obj.big_loss_pct {
                big_loss_cnt += 1;
            }
        }
        if let Some(s) = labels.surge_excess[hit.stock_idx][hit.day_idx] {
            sum_surge += s;
            cnt_surge += 1;
        }
    }

    let quarter_total = qtr_map.len();
    let quarter_pos = qtr_map
        .values()
        .filter(|(s, c)| *c > 0 && (*s / (*c as f64)) > 0.0)
        .count();

    let q4_minus_q1 = compute_q4_minus_q1(&mut prog_pairs);

    SplitMetricRow {
        label,
        count: hits.len(),
        mean_ret: (cnt_ret > 0).then(|| sum_ret / (cnt_ret as f64)),
        surge_pp: (cnt_surge > 0).then(|| sum_surge / (cnt_surge as f64)),
        big_loss_rate: (raw_cnt > 0).then(|| (big_loss_cnt as f64) * 100.0 / (raw_cnt as f64)),
        quarter_pos,
        quarter_total,
        q4_minus_q1,
    }
}

pub fn compute_q4_minus_q1(pairs: &mut [(f64, f64)]) -> Option<f64> {
    if pairs.len() < 16 {
        return None;
    }
    pairs.sort_by(|a, b| a.0.total_cmp(&b.0));
    let q_size = pairs.len() / 4;
    if q_size == 0 {
        return None;
    }
    let q1_mean = pairs[..q_size].iter().map(|x| x.1).sum::<f64>() / (q_size as f64);
    let q4_mean = pairs[pairs.len() - q_size..]
        .iter()
        .map(|x| x.1)
        .sum::<f64>()
        / (q_size as f64);
    Some(q4_mean - q1_mean)
}

fn quantile_edges(values: &[f64], bins: usize) -> Vec<f64> {
    if values.is_empty() || bins <= 1 {
        return Vec::new();
    }
    let mut sorted = values.to_vec();
    sorted.sort_by(|a, b| a.total_cmp(b));
    let mut edges = Vec::with_capacity(bins - 1);
    for i in 1..bins {
        let pos = ((i as f64) / (bins as f64) * ((sorted.len() - 1) as f64)).round() as usize;
        edges.push(sorted[pos]);
    }
    edges
}

fn bin_index(val: f64, edges: &[f64]) -> usize {
    for (i, &edge) in edges.iter().enumerate() {
        if val <= edge {
            return i;
        }
    }
    edges.len()
}

fn format_bin_labels(edges: &[f64]) -> Vec<String> {
    if edges.is_empty() {
        return vec!["全部".to_string()];
    }
    let mut out = Vec::with_capacity(edges.len() + 1);
    out.push(format!("≤{:.1}", edges[0]));
    for i in 1..edges.len() {
        out.push(format!("{:.1}~{:.1}", edges[i - 1], edges[i]));
    }
    out.push(format!(">{:.1}", edges[edges.len() - 1]));
    out
}

pub fn compute_response_1d(
    hits: &[ResearchHit],
    panel: &ResearchPanel,
    labels: &ObjectiveLabels,
    obj: &ResearchObjectiveConfig,
    periods: &[ResearchPeriod],
    view: &ResearchViewConfig,
) -> Response1DResult {
    let bins = view.bins_1d.clamp(2, 10);
    let mut all_x = Vec::new();
    for hit in hits {
        if let Some(x) = hit.factor_value(&view.axis_1d_x, panel)
            && x.is_finite()
        {
            all_x.push(x);
        }
    }
    let edges = quantile_edges(&all_x, bins);
    let bin_labels = format_bin_labels(&edges);
    let n_bins = bin_labels.len();

    let mut series = Vec::with_capacity(periods.len());
    for period in periods {
        let mut sums = vec![0.0; n_bins];
        let mut cnts = vec![0usize; n_bins];
        for hit in hits {
            if !in_period(hit.trade_date(panel), period) {
                continue;
            }
            let Some(x) = hit.factor_value(&view.axis_1d_x, panel) else {
                continue;
            };
            if !x.is_finite() {
                continue;
            }
            let y_val = match view.axis_1d_y.as_str() {
                "surge" => labels.surge_excess[hit.stock_idx][hit.day_idx],
                "loss" => labels.raw_ret[hit.stock_idx][hit.day_idx]
                    .map(|r| if r <= obj.big_loss_pct { 100.0 } else { 0.0 }),
                _ => labels.fwd_ret[hit.stock_idx][hit.day_idx],
            };
            if let Some(y) = y_val {
                let b = bin_index(x, &edges);
                sums[b] += y;
                cnts[b] += 1;
            }
        }
        let values = sums
            .into_iter()
            .zip(cnts.iter())
            .map(|(s, &c)| (c > 0).then(|| s / (c as f64)))
            .collect();
        series.push(Response1DSeries {
            period_name: period.name.clone(),
            values,
            counts: cnts,
        });
    }

    Response1DResult {
        x_key: view.axis_1d_x.clone(),
        y_key: view.axis_1d_y.clone(),
        bin_labels,
        series,
    }
}

pub fn compute_heatmap_2d(
    hits: &[ResearchHit],
    panel: &ResearchPanel,
    labels: &ObjectiveLabels,
    periods: &[ResearchPeriod],
    view: &ResearchViewConfig,
) -> (Heatmap2DResult, HashMap<String, Vec<usize>>) {
    let mut xs = Vec::new();
    let mut ys = Vec::new();
    for hit in hits {
        if let (Some(x), Some(y)) = (
            hit.factor_value(&view.axis_2d_x, panel),
            hit.factor_value(&view.axis_2d_y, panel),
        ) && x.is_finite()
            && y.is_finite()
        {
            xs.push(x);
            ys.push(y);
        }
    }
    let x_edges = quantile_edges(&xs, 4);
    let y_edges = quantile_edges(&ys, 4);
    let col_labels = format_bin_labels(&x_edges);
    let row_labels = format_bin_labels(&y_edges);
    let n_rows = row_labels.len();
    let n_cols = col_labels.len();

    let mut cell_hit_indices: HashMap<String, Vec<usize>> = HashMap::new();
    for (idx, hit) in hits.iter().enumerate() {
        let (Some(x), Some(y)) = (
            hit.factor_value(&view.axis_2d_x, panel),
            hit.factor_value(&view.axis_2d_y, panel),
        ) else {
            continue;
        };
        if !x.is_finite() || !y.is_finite() {
            continue;
        }
        let r = bin_index(y, &y_edges);
        let c = bin_index(x, &x_edges);
        cell_hit_indices
            .entry(format!("{r}:{c}"))
            .or_default()
            .push(idx);
    }

    let mut cells = Vec::with_capacity(n_rows * n_cols);
    for r in 0..n_rows {
        for c in 0..n_cols {
            let cell_key = format!("{r}:{c}");
            let indices = cell_hit_indices
                .get(&cell_key)
                .map(|v| v.as_slice())
                .unwrap_or(&[]);
            let mut sum_ret = 0.0;
            let mut cnt_ret = 0usize;
            let mut sum_surge = 0.0;
            let mut cnt_surge = 0usize;
            let mut p_sums = vec![0.0; periods.len()];
            let mut p_cnts = vec![0usize; periods.len()];

            for &hi in indices {
                let hit = &hits[hi];
                let td = hit.trade_date(panel);
                if let Some(ret) = labels.fwd_ret[hit.stock_idx][hit.day_idx] {
                    sum_ret += ret;
                    cnt_ret += 1;
                    for (pi, period) in periods.iter().enumerate() {
                        if in_period(td, period) {
                            p_sums[pi] += ret;
                            p_cnts[pi] += 1;
                        }
                    }
                }
                if let Some(sg) = labels.surge_excess[hit.stock_idx][hit.day_idx] {
                    sum_surge += sg;
                    cnt_surge += 1;
                }
            }

            let min_period_ret = p_sums
                .iter()
                .zip(p_cnts.iter())
                .filter_map(|(&s, &cnt)| (cnt > 0).then(|| s / (cnt as f64)))
                .reduce(f64::min);

            cells.push(Heatmap2DCell {
                row_idx: r,
                col_idx: c,
                cell_key,
                count: indices.len(),
                min_period_ret,
                mean_ret: (cnt_ret > 0).then(|| sum_ret / (cnt_ret as f64)),
                surge_pp: (cnt_surge > 0).then(|| sum_surge / (cnt_surge as f64)),
            });
        }
    }

    (
        Heatmap2DResult {
            x_key: view.axis_2d_x.clone(),
            y_key: view.axis_2d_y.clone(),
            row_labels,
            col_labels,
            cells,
        },
        cell_hit_indices,
    )
}

pub fn compute_factor_scan(
    hits: &[ResearchHit],
    panel: &ResearchPanel,
    labels: &ObjectiveLabels,
    periods: &[ResearchPeriod],
) -> Vec<FactorScanRow> {
    let candidates = [
        ("progress", "progress (当前推进分)"),
        ("CYQ_Q", "CYQ_Q (主力已知库存)"),
        ("CYQ_G", "CYQ_G (成本浮盈)"),
        ("CYQ_U", "CYQ_U (近端+30%套牢)"),
        ("MKT_ALL_DD20", "MKT_ALL_DD20 (市场20日回撤)"),
        ("MKT_ALL_RET20", "MKT_ALL_RET20 (市场20日收益)"),
        ("MKT_D10", "MKT_D10 (市场10日效率)"),
        ("MKT_SIZE_EFF10", "MKT_SIZE_EFF10 (大小盘效率)"),
        ("MKT_AMT_REL10", "MKT_AMT_REL10 (10日相对量能)"),
        ("PCT_CHG", "PCT_CHG (当日涨跌幅)"),
    ];

    let mut out = Vec::new();
    for (key, label) in candidates {
        let mut p_vals = Vec::with_capacity(periods.len());
        let mut any_valid = false;
        for period in periods {
            let mut pairs = Vec::new();
            for hit in hits {
                if !in_period(hit.trade_date(panel), period) {
                    continue;
                }
                if let (Some(x), Some(y)) = (
                    hit.factor_value(key, panel),
                    labels.fwd_ret[hit.stock_idx][hit.day_idx],
                ) && x.is_finite()
                    && y.is_finite()
                {
                    pairs.push((x, y));
                }
            }
            let diff = compute_q4_minus_q1(&mut pairs);
            if diff.is_some() {
                any_valid = true;
            }
            p_vals.push(diff);
        }
        if !any_valid {
            continue;
        }
        let non_null: Vec<f64> = p_vals.iter().copied().flatten().collect();
        let all_pos = !non_null.is_empty()
            && non_null.len() == periods.len()
            && non_null.iter().all(|&v| v > 0.0);
        let all_neg = !non_null.is_empty()
            && non_null.len() == periods.len()
            && non_null.iter().all(|&v| v < 0.0);
        let direction = if all_pos {
            "全期正向".to_string()
        } else if all_neg {
            "全期负向".to_string()
        } else {
            "分期分叉".to_string()
        };
        out.push(FactorScanRow {
            factor_key: key.to_string(),
            factor_label: label.to_string(),
            period_q4_minus_q1: p_vals,
            same_sign_all_periods: all_pos || all_neg,
            direction,
        });
    }
    out
}

pub fn build_samples(
    hits: &[ResearchHit],
    panel: &ResearchPanel,
    labels: &ObjectiveLabels,
    baseline_keys: Option<&[String]>,
    drill_indices: Option<&[usize]>,
    recent_map: &HashMap<String, Vec<String>>,
) -> (Vec<ResearchSampleRow>, usize, usize, Vec<String>) {
    let base_set: HashSet<&str> = baseline_keys
        .map(|ks| ks.iter().map(|s| s.as_str()).collect())
        .unwrap_or_default();
    let has_base = baseline_keys.is_some();

    let track_keys = has_base || hits.len() <= 200_000;
    let mut current_keys = Vec::with_capacity(if track_keys {
        hits.len().min(50_000)
    } else {
        0
    });
    let mut current_set = HashSet::with_capacity(if has_base { hits.len() } else { 0 });

    let mut swap_in_idx = Vec::new();
    let mut common_idx = Vec::new();

    for (idx, hit) in hits.iter().enumerate() {
        if track_keys {
            let k = hit.key(panel);
            if current_keys.len() < 50_000 {
                current_keys.push(k.clone());
            }
            if has_base {
                let in_base = base_set.contains(k.as_str());
                current_set.insert(k);
                if in_base {
                    common_idx.push(idx);
                } else {
                    swap_in_idx.push(idx);
                }
            } else {
                common_idx.push(idx);
            }
        } else {
            common_idx.push(idx);
        }
    }

    let swap_in_count = swap_in_idx.len();
    let mut swap_out_keys = Vec::new();
    if let Some(bkeys) = baseline_keys {
        for bk in bkeys {
            if !current_set.contains(bk.as_str()) {
                swap_out_keys.push(bk.as_str());
            }
        }
    }
    let swap_out_count = swap_out_keys.len();

    let make_row = |hit: &ResearchHit, pool_tag: &str| -> ResearchSampleRow {
        let s = &panel.stocks[hit.stock_idx];
        let td = &s.trade_dates[hit.day_idx];
        let key = format!("{}|{}", s.ts_code, td);
        ResearchSampleRow {
            recent_rules: recent_map.get(&key).cloned().unwrap_or_default(),
            key,
            ts_code: s.ts_code.clone(),
            name: s.name.clone(),
            trade_date: td.clone(),
            board: s.board.clone(),
            pool_tag: pool_tag.to_string(),
            fwd_ret: labels.fwd_ret[hit.stock_idx][hit.day_idx],
            surge_hit: labels.surge_hit[hit.stock_idx][hit.day_idx],
            cyq_q: hit.cyq_q(panel),
            cyq_g: hit.cyq_g(panel),
            cyq_u: hit.cyq_u(panel),
            progress: hit.factor_value("progress", panel),
        }
    };

    let mut samples = Vec::new();
    // Pick up to 40 most recent from swap_in, common, drill, and swap_out
    let take_latest = |indices: &[usize], tag: &str, out: &mut Vec<ResearchSampleRow>| {
        let mut sorted: Vec<usize> = indices.to_vec();
        sorted.sort_by(|&a, &b| hits[b].trade_date(panel).cmp(hits[a].trade_date(panel)));
        for idx in sorted.into_iter().take(40) {
            out.push(make_row(&hits[idx], tag));
        }
    };

    take_latest(&swap_in_idx, "swap_in", &mut samples);
    take_latest(&common_idx, "common", &mut samples);
    if let Some(d_idx) = drill_indices {
        take_latest(d_idx, "drill", &mut samples);
    }

    // Add swap_out rows by looking up baseline keys in panel
    let mut out_pairs: Vec<(usize, usize)> = Vec::new();
    for bk in swap_out_keys {
        if let Some((ts, td)) = bk.split_once('|')
            && let Some(&s_idx) = panel.ts_to_idx.get(ts)
            && let Some(&d_idx) = panel.stocks[s_idx].date_to_idx.get(td)
        {
            out_pairs.push((s_idx, d_idx));
        }
    }
    out_pairs.sort_by(|a, b| {
        panel.stocks[b.0].trade_dates[b.1].cmp(&panel.stocks[a.0].trade_dates[a.1])
    });
    for (s_idx, d_idx) in out_pairs.into_iter().take(40) {
        let hit = ResearchHit {
            stock_idx: s_idx,
            day_idx: d_idx,
            progress: None,
            extra_fields: HashMap::new(),
            cyq_q_override: None,
            cyq_g_override: None,
            cyq_u_override: None,
        };
        samples.push(make_row(&hit, "swap_out"));
    }

    (samples, swap_in_count, swap_out_count, current_keys)
}

pub fn build_period_board_mv_splits(
    hits: &[ResearchHit],
    panel: &ResearchPanel,
    labels: &ObjectiveLabels,
    obj: &ResearchObjectiveConfig,
    periods: &[ResearchPeriod],
) -> (
    Vec<SplitMetricRow>,
    Vec<SplitMetricRow>,
    Vec<SplitMetricRow>,
) {
    let mut period_rows = Vec::with_capacity(periods.len());
    for period in periods {
        let sub: Vec<&ResearchHit> = hits
            .iter()
            .filter(|h| in_period(h.trade_date(panel), period))
            .collect();
        period_rows.push(compute_split_metrics(
            period.name.clone(),
            &sub,
            panel,
            labels,
            obj,
        ));
    }

    let main_hits: Vec<&ResearchHit> = hits
        .iter()
        .filter(|h| !panel.stocks[h.stock_idx].is_wide_board)
        .collect();
    let wide_hits: Vec<&ResearchHit> = hits
        .iter()
        .filter(|h| panel.stocks[h.stock_idx].is_wide_board)
        .collect();
    let board_rows = vec![
        compute_split_metrics("主板".to_string(), &main_hits, panel, labels, obj),
        compute_split_metrics(
            "宽幅板 (创业/科创/北)".to_string(),
            &wide_hits,
            panel,
            labels,
            obj,
        ),
    ];

    let small_hits: Vec<&ResearchHit> = hits
        .iter()
        .filter(|h| matches!(panel.stocks[h.stock_idx].total_mv_yi, Some(mv) if mv < 50.0))
        .collect();
    let mid_hits: Vec<&ResearchHit> = hits
        .iter()
        .filter(|h| matches!(panel.stocks[h.stock_idx].total_mv_yi, Some(mv) if (50.0..200.0).contains(&mv)))
        .collect();
    let large_hits: Vec<&ResearchHit> = hits
        .iter()
        .filter(|h| matches!(panel.stocks[h.stock_idx].total_mv_yi, Some(mv) if mv >= 200.0))
        .collect();
    let mv_rows = vec![
        compute_split_metrics(
            "小市值 (<50亿)".to_string(),
            &small_hits,
            panel,
            labels,
            obj,
        ),
        compute_split_metrics(
            "中市值 (50~200亿)".to_string(),
            &mid_hits,
            panel,
            labels,
            obj,
        ),
        compute_split_metrics(
            "大市值 (≥200亿)".to_string(),
            &large_hits,
            panel,
            labels,
            obj,
        ),
    ];

    (period_rows, board_rows, mv_rows)
}

pub fn median_of(mut vals: Vec<f64>) -> Option<f64> {
    if vals.is_empty() {
        return None;
    }
    vals.sort_by(|a, b| a.total_cmp(b));
    let mid = vals.len() / 2;
    if vals.len() % 2 == 1 {
        Some(vals[mid])
    } else {
        Some((vals[mid - 1] + vals[mid]) / 2.0)
    }
}

pub fn compute_chip_zones(
    hits: &[ResearchHit],
    panel: &ResearchPanel,
    labels: &ObjectiveLabels,
    periods: &[ResearchPeriod],
) -> (Vec<crate::research::types::ChipZoneRow>, Option<f64>) {
    let mut qs: Vec<f64> = hits.iter().filter_map(|h| h.cyq_q(panel)).collect();
    if qs.is_empty() {
        return (Vec::new(), None);
    }
    qs.sort_by(|a, b| a.total_cmp(b));
    let q_med = Some(qs[qs.len() / 2]);
    let q_p80 = qs[((qs.len() - 1) as f64 * 0.80).round() as usize];

    let zones: Vec<(&str, &str, Box<dyn Fn(f64, f64, f64) -> bool>)> = vec![
        (
            "高库存冲高区",
            "Q ≥ P80 & G[10,20] & U < 40",
            Box::new(move |q, g, u| q >= q_p80 && (10.0..=20.0).contains(&g) && u < 40.0),
        ),
        (
            "高位博弈区",
            "Q > 15 & G > 20",
            Box::new(|q, g, _u| q > 15.0 && g > 20.0),
        ),
        (
            "轻装稳健区",
            "Q ≤ 15 & G[-5,15] & U < 40",
            Box::new(|q, g, u| q <= 15.0 && (-5.0..=15.0).contains(&g) && u < 40.0),
        ),
    ];

    let mut out = Vec::new();
    for (name, desc, pred) in zones {
        let matched: Vec<&ResearchHit> = hits
            .iter()
            .filter(|h| {
                if let (Some(q), Some(g), Some(u)) =
                    (h.cyq_q(panel), h.cyq_g(panel), h.cyq_u(panel))
                {
                    pred(q, g, u)
                } else {
                    false
                }
            })
            .collect();

        let mut p_res = Vec::with_capacity(periods.len());
        let mut p_surge = Vec::with_capacity(periods.len());
        let mut qtr_map: BTreeMap<String, (f64, usize)> = BTreeMap::new();

        for period in periods {
            let mut sr = 0.0;
            let mut cr = 0usize;
            let mut ss = 0.0;
            let mut cs = 0usize;
            for h in &matched {
                if !in_period(h.trade_date(panel), period) {
                    continue;
                }
                if let Some(r) = labels.fwd_ret[h.stock_idx][h.day_idx] {
                    sr += r;
                    cr += 1;
                }
                if let Some(s) = labels.surge_excess[h.stock_idx][h.day_idx] {
                    ss += s;
                    cs += 1;
                }
            }
            p_res.push((cr > 0).then(|| sr / (cr as f64)));
            p_surge.push((cs > 0).then(|| ss / (cs as f64)));
        }
        for h in &matched {
            if let Some(s) = labels.surge_excess[h.stock_idx][h.day_idx] {
                let q = quarter_of_date(h.trade_date(panel));
                let e = qtr_map.entry(q).or_insert((0.0, 0));
                e.0 += s;
                e.1 += 1;
            }
        }
        let quarter_total = qtr_map.len();
        let quarter_pos = qtr_map
            .values()
            .filter(|(s, c)| *c > 0 && (*s / (*c as f64)) > 0.0)
            .count();

        out.push(crate::research::types::ChipZoneRow {
            name: name.to_string(),
            rule_desc: desc.to_string(),
            count: matched.len(),
            period_res: p_res,
            period_surge: p_surge,
            quarter_pos,
            quarter_total,
        });
    }
    (out, q_med)
}
