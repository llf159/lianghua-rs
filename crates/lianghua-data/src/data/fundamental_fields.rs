use std::collections::{HashMap, HashSet};
use std::path::Path;

use duckdb::{Connection, params, params_from_iter};

use super::company_data::CompanyDbKind;
use super::{RowData, open_db_readonly};
use crate::expr::parser::Stmts;

pub const FUNDAMENTAL_RUNTIME_FIELDS: [&str; 3] = ["FREE_MV", "HOLDER_CHG1", "HOLDER_CHG2"];

pub fn fundamental_runtime_key_names() -> Vec<&'static str> {
    FUNDAMENTAL_RUNTIME_FIELDS.to_vec()
}

pub fn collect_used_fundamental_runtime_keys(programs: &[&Stmts]) -> HashSet<String> {
    let mut out = HashSet::new();
    for runtime_key in FUNDAMENTAL_RUNTIME_FIELDS {
        if programs
            .iter()
            .any(|program| crate::data::expr_program_uses_runtime_key(program, runtime_key))
        {
            out.insert(runtime_key.to_string());
        }
    }
    out
}

fn table_exists(conn: &Connection, table_name: &str) -> bool {
    conn.query_row(
        "SELECT COUNT(*) > 0 FROM information_schema.tables WHERE table_schema='main' AND table_name=?",
        params![table_name],
        |row| row.get::<_, bool>(0),
    )
    .unwrap_or(false)
}

fn open_optional_table_conn(
    source_dir: &str,
    kind: CompanyDbKind,
    table_name: &str,
) -> Option<Connection> {
    let db_path = Path::new(source_dir).join(kind.file_name());
    if !db_path.exists() {
        return None;
    }
    let conn = open_db_readonly(&db_path).ok()?;
    table_exists(&conn, table_name).then_some(conn)
}

#[derive(Clone, Debug)]
struct HolderEvent {
    ann_date: String,
    end_date: String,
    chg1: Option<f64>,
    chg2: Option<f64>,
}

fn compute_holder_events(raw_rows: Vec<(String, String, f64)>) -> Vec<HolderEvent> {
    // raw_rows: (ann_date, end_date, holder_num)
    // 同 end_date 若有多条公告记录，取 ann_date 最新的一条去重
    let mut dedup: HashMap<String, (String, f64)> = HashMap::new();
    for (ann_date, end_date, hnum) in raw_rows {
        if !(hnum.is_finite() && hnum > 0.0) || ann_date.is_empty() || end_date.is_empty() {
            continue;
        }
        match dedup.get_mut(&end_date) {
            Some((existing_ann, existing_hnum)) => {
                if ann_date > *existing_ann {
                    *existing_ann = ann_date;
                    *existing_hnum = hnum;
                }
            }
            None => {
                dedup.insert(end_date, (ann_date, hnum));
            }
        }
    }

    let mut by_end: Vec<(String, String, f64)> = dedup
        .into_iter()
        .map(|(end_date, (ann_date, hnum))| (end_date, ann_date, hnum))
        .collect();
    by_end.sort_by(|a, b| a.0.cmp(&b.0));

    let mut events = Vec::with_capacity(by_end.len());
    for i in 0..by_end.len() {
        let (ref end_date, ref ann_date, hnum) = by_end[i];
        let chg1 = (i >= 1).then(|| (hnum / by_end[i - 1].2 - 1.0) * 100.0);
        let chg2 = (i >= 2).then(|| (hnum / by_end[i - 2].2 - 1.0) * 100.0);
        if chg1.is_some() || chg2.is_some() {
            events.push(HolderEvent {
                ann_date: ann_date.clone(),
                end_date: end_date.clone(),
                chg1,
                chg2,
            });
        }
    }
    // 严格按公告日升序（同公告日按报告期升序），确保 ASOF 扫描无前视
    events.sort_by(|a, b| {
        a.ann_date
            .cmp(&b.ann_date)
            .then_with(|| a.end_date.cmp(&b.end_date))
    });
    events
}

fn fill_free_mv_series(row_data: &RowData, free_shares: &[(String, f64)]) -> Vec<Option<f64>> {
    let n = row_data.trade_dates.len();
    let mut series = vec![None; n];
    let Some(closes) = row_data.cols.get("C") else {
        return series;
    };
    let mut ptr = 0usize;
    let mut latest_free_share: Option<f64> = None;
    for (idx, trade_date) in row_data.trade_dates.iter().enumerate() {
        while ptr < free_shares.len() && free_shares[ptr].0.as_str() <= trade_date.as_str() {
            latest_free_share = Some(free_shares[ptr].1);
            ptr += 1;
        }
        if let (Some(fs), Some(Some(c))) = (latest_free_share, closes.get(idx))
            && c.is_finite()
            && *c > 0.0
            && fs.is_finite()
            && fs > 0.0
        {
            series[idx] = Some(*c * fs / 10_000.0);
        }
    }
    series
}

fn fill_holder_series(
    trade_dates: &[String],
    events: &[HolderEvent],
    need_chg1: bool,
    need_chg2: bool,
) -> (Option<Vec<Option<f64>>>, Option<Vec<Option<f64>>>) {
    let n = trade_dates.len();
    let mut s1 = need_chg1.then(|| vec![None; n]);
    let mut s2 = need_chg2.then(|| vec![None; n]);
    let mut ptr = 0usize;
    let mut cur1: Option<f64> = None;
    let mut cur2: Option<f64> = None;
    for (idx, trade_date) in trade_dates.iter().enumerate() {
        while ptr < events.len() && events[ptr].ann_date.as_str() <= trade_date.as_str() {
            if events[ptr].chg1.is_some() {
                cur1 = events[ptr].chg1;
            }
            if events[ptr].chg2.is_some() {
                cur2 = events[ptr].chg2;
            }
            ptr += 1;
        }
        if let Some(ref mut v) = s1 {
            v[idx] = cur1;
        }
        if let Some(ref mut v) = s2 {
            v[idx] = cur2;
        }
    }
    (s1, s2)
}

pub struct FundamentalFieldInjector {
    need_free_mv: bool,
    need_holder_chg1: bool,
    need_holder_chg2: bool,
    fundamentals_conn: Option<Connection>,
    shareholder_conn: Option<Connection>,
}

impl FundamentalFieldInjector {
    pub fn new(source_dir: &str, used_keys: &HashSet<String>) -> Self {
        let need_free_mv = used_keys.contains("FREE_MV");
        let need_holder_chg1 = used_keys.contains("HOLDER_CHG1");
        let need_holder_chg2 = used_keys.contains("HOLDER_CHG2");
        let fundamentals_conn = if need_free_mv {
            open_optional_table_conn(source_dir, CompanyDbKind::Fundamentals, "daily_basic")
        } else {
            None
        };
        let shareholder_conn = if need_holder_chg1 || need_holder_chg2 {
            open_optional_table_conn(
                source_dir,
                CompanyDbKind::ShareholderCounts,
                "stk_holdernumber",
            )
        } else {
            None
        };
        Self {
            need_free_mv,
            need_holder_chg1,
            need_holder_chg2,
            fundamentals_conn,
            shareholder_conn,
        }
    }

    pub fn try_clone(&self) -> Result<Self, String> {
        Ok(Self {
            need_free_mv: self.need_free_mv,
            need_holder_chg1: self.need_holder_chg1,
            need_holder_chg2: self.need_holder_chg2,
            fundamentals_conn: self
                .fundamentals_conn
                .as_ref()
                .map(Connection::try_clone)
                .transpose()
                .map_err(|e| format!("克隆基本面读取连接失败:{e}"))?,
            shareholder_conn: self
                .shareholder_conn
                .as_ref()
                .map(Connection::try_clone)
                .transpose()
                .map_err(|e| format!("克隆股东户数读取连接失败:{e}"))?,
        })
    }

    pub fn is_enabled(&self) -> bool {
        self.need_free_mv || self.need_holder_chg1 || self.need_holder_chg2
    }

    pub fn inject(&self, row_data: &mut RowData, ts_code: &str) -> Result<(), String> {
        if !self.is_enabled() {
            return Ok(());
        }
        let n = row_data.trade_dates.len();
        if self.need_free_mv {
            let mut free_shares = Vec::new();
            if let (Some(conn), Some(last_date)) = (&self.fundamentals_conn, row_data.trade_dates.last())
                && let Ok(mut stmt) = conn.prepare_cached(
                    "SELECT trade_date, CAST(free_share AS DOUBLE) FROM daily_basic \
                     WHERE ts_code=? AND trade_date<=? AND free_share IS NOT NULL AND free_share > 0 \
                     ORDER BY trade_date ASC",
                )
                && let Ok(mut rows) = stmt.query(params![ts_code, last_date])
            {
                while let Ok(Some(row)) = rows.next() {
                    if let (Ok(d), Ok(fs)) = (row.get::<_, String>(0), row.get::<_, f64>(1)) {
                        free_shares.push((d, fs));
                    }
                }
            }
            let series = if free_shares.is_empty() {
                vec![None; n]
            } else {
                fill_free_mv_series(row_data, &free_shares)
            };
            row_data.cols.insert("FREE_MV".to_string(), series);
        }

        if self.need_holder_chg1 || self.need_holder_chg2 {
            let mut raw = Vec::new();
            if let (Some(conn), Some(last_date)) =
                (&self.shareholder_conn, row_data.trade_dates.last())
                && let Ok(mut stmt) = conn.prepare_cached(
                    "SELECT ann_date, end_date, CAST(holder_num AS DOUBLE) FROM stk_holdernumber \
                     WHERE ts_code=? AND ann_date IS NOT NULL AND ann_date<=? \
                       AND end_date IS NOT NULL AND holder_num IS NOT NULL AND holder_num > 0",
                )
                && let Ok(mut rows) = stmt.query(params![ts_code, last_date])
            {
                while let Ok(Some(row)) = rows.next() {
                    if let (Ok(ann), Ok(end), Ok(hnum)) = (
                        row.get::<_, String>(0),
                        row.get::<_, String>(1),
                        row.get::<_, f64>(2),
                    ) {
                        raw.push((ann, end, hnum));
                    }
                }
            }
            let events = compute_holder_events(raw);
            let (s1, s2) = fill_holder_series(
                &row_data.trade_dates,
                &events,
                self.need_holder_chg1,
                self.need_holder_chg2,
            );
            if let Some(series) = s1 {
                row_data.cols.insert("HOLDER_CHG1".to_string(), series);
            }
            if let Some(series) = s2 {
                row_data.cols.insert("HOLDER_CHG2".to_string(), series);
            }
        }
        row_data.validate()
    }

    pub fn inject_batch(&self, stock_rows: &mut [(String, RowData)]) -> Result<(), String> {
        if !self.is_enabled() || stock_rows.is_empty() {
            return Ok(());
        }
        let Some(max_last_date) = stock_rows
            .iter()
            .filter_map(|(_, row)| row.trade_dates.last())
            .max()
            .cloned()
        else {
            return Ok(());
        };

        let placeholders = std::iter::repeat_n("?", stock_rows.len())
            .collect::<Vec<_>>()
            .join(", ");

        if self.need_free_mv {
            let mut by_ts: HashMap<String, Vec<(String, f64)>> = HashMap::new();
            if let Some(conn) = &self.fundamentals_conn {
                let sql = format!(
                    "SELECT ts_code, trade_date, CAST(free_share AS DOUBLE) FROM daily_basic \
                     WHERE ts_code IN ({placeholders}) AND trade_date<=? \
                       AND free_share IS NOT NULL AND free_share > 0 \
                     ORDER BY ts_code ASC, trade_date ASC"
                );
                let mut bind_params: Vec<String> =
                    stock_rows.iter().map(|(ts, _)| ts.clone()).collect();
                bind_params.push(max_last_date.clone());
                if let Ok(mut stmt) = conn.prepare(&sql)
                    && let Ok(mut rows) = stmt.query(params_from_iter(bind_params.iter()))
                {
                    while let Ok(Some(row)) = rows.next() {
                        if let (Ok(ts), Ok(d), Ok(fs)) = (
                            row.get::<_, String>(0),
                            row.get::<_, String>(1),
                            row.get::<_, f64>(2),
                        ) {
                            by_ts.entry(ts).or_default().push((d, fs));
                        }
                    }
                }
            }
            for (ts, row_data) in stock_rows.iter_mut() {
                let series = match by_ts.get(ts) {
                    Some(free_shares) => fill_free_mv_series(row_data, free_shares),
                    None => vec![None; row_data.trade_dates.len()],
                };
                row_data.cols.insert("FREE_MV".to_string(), series);
            }
        }

        if self.need_holder_chg1 || self.need_holder_chg2 {
            let mut by_ts: HashMap<String, Vec<(String, String, f64)>> = HashMap::new();
            if let Some(conn) = &self.shareholder_conn {
                let sql = format!(
                    "SELECT ts_code, ann_date, end_date, CAST(holder_num AS DOUBLE) FROM stk_holdernumber \
                     WHERE ts_code IN ({placeholders}) AND ann_date IS NOT NULL AND ann_date<=? \
                       AND end_date IS NOT NULL AND holder_num IS NOT NULL AND holder_num > 0"
                );
                let mut bind_params: Vec<String> =
                    stock_rows.iter().map(|(ts, _)| ts.clone()).collect();
                bind_params.push(max_last_date);
                if let Ok(mut stmt) = conn.prepare(&sql)
                    && let Ok(mut rows) = stmt.query(params_from_iter(bind_params.iter()))
                {
                    while let Ok(Some(row)) = rows.next() {
                        if let (Ok(ts), Ok(ann), Ok(end), Ok(hnum)) = (
                            row.get::<_, String>(0),
                            row.get::<_, String>(1),
                            row.get::<_, String>(2),
                            row.get::<_, f64>(3),
                        ) {
                            by_ts.entry(ts).or_default().push((ann, end, hnum));
                        }
                    }
                }
            }
            for (ts, row_data) in stock_rows.iter_mut() {
                let events = by_ts
                    .remove(ts)
                    .map(compute_holder_events)
                    .unwrap_or_default();
                let (s1, s2) = fill_holder_series(
                    &row_data.trade_dates,
                    &events,
                    self.need_holder_chg1,
                    self.need_holder_chg2,
                );
                if let Some(series) = s1 {
                    row_data.cols.insert("HOLDER_CHG1".to_string(), series);
                }
                if let Some(series) = s2 {
                    row_data.cols.insert("HOLDER_CHG2".to_string(), series);
                }
            }
        }

        for (_, row_data) in stock_rows.iter() {
            row_data.validate()?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn make_row(dates: &[&str], closes: &[f64]) -> RowData {
        let mut cols = HashMap::new();
        cols.insert("C".to_string(), closes.iter().copied().map(Some).collect());
        RowData {
            trade_dates: dates.iter().map(|s| s.to_string()).collect(),
            cols,
        }
    }

    #[test]
    fn injects_free_mv_and_holder_chg_with_strict_asof() {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!("lianghua_fundamental_test_{nanos}"));
        std::fs::create_dir_all(&dir).unwrap();
        let src = dir.to_str().unwrap();

        let cf_conn = Connection::open(dir.join(CompanyDbKind::Fundamentals.file_name())).unwrap();
        cf_conn
            .execute_batch(
                "CREATE TABLE daily_basic (ts_code VARCHAR, trade_date VARCHAR, free_share DOUBLE);
                 INSERT INTO daily_basic VALUES
                   ('000001.SZ', '20260105', 10000.0),
                   ('000001.SZ', '20260108', 12000.0);",
            )
            .unwrap();
        drop(cf_conn);

        let sh_conn =
            Connection::open(dir.join(CompanyDbKind::ShareholderCounts.file_name())).unwrap();
        sh_conn
            .execute_batch(
                "CREATE TABLE stk_holdernumber (ts_code VARCHAR, ann_date VARCHAR, end_date VARCHAR, holder_num DOUBLE);
                 INSERT INTO stk_holdernumber VALUES
                   ('000001.SZ', '20250401', '20250331', 1000.0),
                   ('000001.SZ', '20250701', '20250630', 900.0),
                   ('000001.SZ', '20260107', '20251231', 810.0);",
            )
            .unwrap();
        drop(sh_conn);

        let keys = HashSet::from([
            "FREE_MV".to_string(),
            "HOLDER_CHG1".to_string(),
            "HOLDER_CHG2".to_string(),
        ]);
        let injector = FundamentalFieldInjector::new(src, &keys);

        let mut row = make_row(
            &["20260104", "20260105", "20260106", "20260107", "20260109"],
            &[10.0, 10.0, 11.0, 12.0, 10.0],
        );
        injector.inject(&mut row, "000001.SZ").unwrap();

        let mv = &row.cols["FREE_MV"];
        assert_eq!(mv[0], None); // 20260104 早于首条 free_share
        assert!((mv[1].unwrap() - 10.0).abs() < 1e-9); // 10 * 10000 / 10000 = 10亿
        assert!((mv[2].unwrap() - 11.0).abs() < 1e-9); // ASOF 沿用 20260105 的 10000
        assert!((mv[3].unwrap() - 12.0).abs() < 1e-9);
        assert!((mv[4].unwrap() - 12.0).abs() < 1e-9); // 20260109 ASOF 沿用 20260108 的 12000

        let h1 = &row.cols["HOLDER_CHG1"];
        let h2 = &row.cols["HOLDER_CHG2"];
        // 20260106 之前仅公告到 20250630（900 vs 1000 => -10%，尚无 chg2）
        assert!((h1[2].unwrap() - (-10.0)).abs() < 1e-9);
        assert_eq!(h2[2], None);
        // 20260107 公告 20251231（810 vs 900 => -10%；810 vs 1000 => -19%）
        assert!((h1[3].unwrap() - (-10.0)).abs() < 1e-9);
        assert!((h2[3].unwrap() - (-19.0)).abs() < 1e-9);
        assert!((h2[4].unwrap() - (-19.0)).abs() < 1e-9);

        // 验证 batch 与单股一致
        let mut batch = vec![(
            "000001.SZ".to_string(),
            make_row(
                &["20260104", "20260105", "20260106", "20260107", "20260109"],
                &[10.0, 10.0, 11.0, 12.0, 10.0],
            ),
        )];
        injector.inject_batch(&mut batch).unwrap();
        assert_eq!(batch[0].1.cols["FREE_MV"], row.cols["FREE_MV"]);
        assert_eq!(batch[0].1.cols["HOLDER_CHG2"], row.cols["HOLDER_CHG2"]);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
