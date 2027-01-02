use std::collections::{BTreeMap, BTreeSet, HashMap};

use duckdb::{Connection, params};
use lianghua_app_shared::{
    build_concepts_map, build_core_concepts_map, build_industry_map, build_name_map,
    build_total_mv_map, filter_mv, open_result_conn,
};
use lianghua_model::scoring::TriggerFieldValue;
use serde::Serialize;

use crate::{
    data::{ScoreConfig, cyq_chen_db_path, open_db_readonly},
    utils::utils::board_category,
};

const BOARD_ST: &str = "ST";

#[derive(Debug, Serialize, Clone)]
#[serde(rename_all = "camelCase")]
pub struct TriggerRuleMeta {
    pub rule_id: String,
    pub rule_name: String,
    pub tags: Vec<String>,
    pub field_keys: Vec<String>,
    pub hit_count: usize,
}

#[derive(Debug, Serialize, Clone)]
#[serde(rename_all = "camelCase")]
pub struct StrategyTriggerViewRow {
    pub ts_code: String,
    pub trade_date: String,
    pub rule_id: String,
    pub rule_name: String,
    pub tags: Vec<String>,
    pub streak: i32,
    pub fields: BTreeMap<String, TriggerFieldValue>,
    pub same_day_hit_count: usize,
    pub same_day_rules: Vec<String>,
    pub recent_rules: Vec<String>,
    pub name: String,
    pub board: String,
    pub total_mv_yi: Option<f64>,
    pub industry: String,
    pub concept: String,
    pub core_concept: String,
    pub cyq_q: Option<f64>,
    pub cyq_g: Option<f64>,
    pub cyq_u: Option<f64>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct StrategyTriggerOverviewPageData {
    pub rows: Vec<StrategyTriggerViewRow>,
    pub rules_meta: Vec<TriggerRuleMeta>,
    pub field_keys: Vec<String>,
    pub trade_date_options: Vec<String>,
    pub resolved_trade_date: Option<String>,
}

fn table_exists(conn: &Connection, table_name: &str) -> Result<bool, String> {
    let count: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='main' AND table_name=?",
            params![table_name],
            |r| r.get(0),
        )
        .map_err(|e| format!("检查表 {table_name} 失败: {e}"))?;
    Ok(count > 0)
}

fn query_trigger_trade_date_options_from_conn(conn: &Connection) -> Result<Vec<String>, String> {
    if !table_exists(conn, "strategy_triggers")? {
        return Ok(Vec::new());
    }
    let mut stmt = conn
        .prepare("SELECT DISTINCT trade_date FROM strategy_triggers ORDER BY trade_date DESC")
        .map_err(|e| format!("预编译触发日期列表失败: {e}"))?;
    let mut rows = stmt
        .query([])
        .map_err(|e| format!("查询触发日期列表失败: {e}"))?;
    let mut out = Vec::new();
    while let Some(row) = rows
        .next()
        .map_err(|e| format!("读取触发日期列表失败: {e}"))?
    {
        let trade_date: String = row
            .get(0)
            .map_err(|e| format!("读取触发日期字段失败: {e}"))?;
        if !trade_date.trim().is_empty() {
            out.push(trade_date);
        }
    }
    Ok(out)
}

pub fn get_trigger_trade_date_options(source_path: &str) -> Result<Vec<String>, String> {
    let conn = open_result_conn(source_path)?;
    query_trigger_trade_date_options_from_conn(&conn)
}

fn load_cyq_snapshot_map(
    source_path: &str,
    trade_date: &str,
) -> HashMap<String, (Option<f64>, Option<f64>, Option<f64>)> {
    let db_path = cyq_chen_db_path(source_path);
    if !db_path.exists() {
        return HashMap::new();
    }
    let Some(db_str) = db_path.to_str() else {
        return HashMap::new();
    };
    let Ok(conn) = open_db_readonly(db_str) else {
        return HashMap::new();
    };
    let Ok(mut stmt) = conn.prepare(
        "SELECT ts_code, main_known_total, main_cost_gap, upper_cost_burden
         FROM cyq_chen_snapshot
         WHERE trade_date = ?",
    ) else {
        return HashMap::new();
    };
    let Ok(mut rows) = stmt.query(params![trade_date]) else {
        return HashMap::new();
    };
    let mut out = HashMap::new();
    while let Ok(Some(row)) = rows.next() {
        if let Ok(ts_code) = row.get::<_, String>(0) {
            let q = row.get::<_, Option<f64>>(1).ok().flatten();
            let g = row.get::<_, Option<f64>>(2).ok().flatten();
            let u = row.get::<_, Option<f64>>(3).ok().flatten();
            out.insert(ts_code, (q, g, u));
        }
    }
    out
}

pub fn get_strategy_trigger_overview_page(
    source_path: &str,
    trade_date: Option<String>,
    boards: Option<Vec<String>>,
    exclude_st: Option<bool>,
    total_mv_min: Option<f64>,
    total_mv_max: Option<f64>,
) -> Result<StrategyTriggerOverviewPageData, String> {
    let conn = open_result_conn(source_path)?;
    let trade_date_options = query_trigger_trade_date_options_from_conn(&conn)?;
    let resolved_date = trade_date
        .map(|d| d.trim().to_string())
        .filter(|d| !d.is_empty())
        .or_else(|| trade_date_options.first().cloned());

    let Some(resolved_date) = resolved_date else {
        return Ok(StrategyTriggerOverviewPageData {
            rows: Vec::new(),
            rules_meta: Vec::new(),
            field_keys: Vec::new(),
            trade_date_options,
            resolved_trade_date: None,
        });
    };

    let mut rule_tags_map: HashMap<String, Vec<String>> = HashMap::new();
    let mut rule_order_map: HashMap<String, usize> = HashMap::new();
    if let Ok(cfg) = ScoreConfig::load(source_path) {
        for (idx, r) in cfg.rule.into_iter().enumerate() {
            let rid = r.effective_id().to_string();
            rule_order_map.insert(rid.clone(), idx);
            rule_tags_map.insert(rid, r.tags);
        }
    }

    let mut stmt = conn
        .prepare(
            "SELECT ts_code, trade_date, rule_id, rule_name, streak, fields_json
             FROM strategy_triggers
             WHERE trade_date = ?
             ORDER BY rule_id ASC, streak ASC, ts_code ASC",
        )
        .map_err(|e| format!("预编译策略触发查询失败: {e}"))?;
    let mut db_rows = stmt
        .query(params![&resolved_date])
        .map_err(|e| format!("查询策略触发失败: {e}"))?;

    struct RawTrigger {
        ts_code: String,
        trade_date: String,
        rule_id: String,
        rule_name: String,
        streak: i32,
        fields: BTreeMap<String, TriggerFieldValue>,
    }

    let mut raw_list = Vec::new();
    let mut stock_rules_map: HashMap<String, Vec<String>> = HashMap::new();
    while let Some(row) = db_rows
        .next()
        .map_err(|e| format!("读取策略触发失败: {e}"))?
    {
        let ts_code: String = row.get(0).map_err(|e| e.to_string())?;
        let td: String = row.get(1).map_err(|e| e.to_string())?;
        let rule_id: String = row.get(2).map_err(|e| e.to_string())?;
        let rule_name: String = row.get(3).map_err(|e| e.to_string())?;
        let streak: i32 = row.get(4).map_err(|e| e.to_string())?;
        let fields_json: String = row.get(5).map_err(|e| e.to_string())?;
        let fields: BTreeMap<String, TriggerFieldValue> =
            serde_json::from_str(&fields_json).unwrap_or_default();
        stock_rules_map
            .entry(ts_code.clone())
            .or_default()
            .push(rule_name.clone());
        raw_list.push(RawTrigger {
            ts_code,
            trade_date: td,
            rule_id,
            rule_name,
            streak,
            fields,
        });
    }

    let name_map = build_name_map(source_path)?;
    let industry_map = build_industry_map(source_path).unwrap_or_default();
    let concepts_map = build_concepts_map(source_path)?;
    let core_concepts_map = build_core_concepts_map(source_path).unwrap_or_default();
    let total_mv_map = build_total_mv_map(source_path)?;
    let cyq_map = load_cyq_snapshot_map(source_path, &resolved_date);

    // Load recent 1..10 trading day predecessor triggers for stocks hit today
    let mut recent_rules_map: HashMap<String, Vec<String>> = HashMap::new();
    if let Some(cur_pos) = trade_date_options.iter().position(|d| d == &resolved_date) {
        let recent_dates: Vec<&String> = trade_date_options
            .iter()
            .skip(cur_pos + 1)
            .take(10)
            .collect();
        if !recent_dates.is_empty() && !stock_rules_map.is_empty() {
            let min_recent = recent_dates.last().unwrap().as_str();
            let date_gap: HashMap<&str, usize> = recent_dates
                .iter()
                .enumerate()
                .map(|(i, d)| (d.as_str(), i + 1))
                .collect();
            if let Ok(mut rstmt) = conn.prepare(
                "SELECT ts_code, trade_date, rule_name
                 FROM strategy_triggers
                 WHERE trade_date >= ? AND trade_date < ?
                 ORDER BY trade_date DESC",
            ) && let Ok(mut rrows) = rstmt.query(params![min_recent, &resolved_date])
            {
                while let Ok(Some(r)) = rrows.next() {
                    if let (Ok(ts), Ok(td), Ok(rname)) = (
                        r.get::<_, String>(0),
                        r.get::<_, String>(1),
                        r.get::<_, String>(2),
                    ) && stock_rules_map.contains_key(&ts)
                        && let Some(&gap) = date_gap.get(td.as_str())
                    {
                        let list = recent_rules_map.entry(ts).or_default();
                        let label = format!("{rname}(-{gap}d)");
                        if !list.contains(&label) && list.len() < 6 {
                            list.push(label);
                        }
                    }
                }
            }
        }
    }

    let board_filters: Vec<String> = boards
        .unwrap_or_default()
        .into_iter()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty() && s != "全部")
        .collect();
    let exclude_st = exclude_st.unwrap_or(false);

    let mut all_field_keys: BTreeSet<String> = BTreeSet::new();
    let mut rule_meta_map: BTreeMap<String, (String, Vec<String>, BTreeSet<String>, usize)> =
        BTreeMap::new();
    let mut out_rows = Vec::with_capacity(raw_list.len());

    for item in raw_list {
        let name = name_map.get(&item.ts_code).cloned().unwrap_or_default();
        let row_board = board_category(&item.ts_code, Some(name.as_str())).to_string();
        if exclude_st && row_board == BOARD_ST {
            continue;
        }
        if !board_filters.is_empty() && !board_filters.iter().any(|b| b == &row_board) {
            continue;
        }
        let total_mv_yi = total_mv_map.get(&item.ts_code).copied();
        if !filter_mv(&total_mv_map, &item.ts_code, total_mv_min, total_mv_max) {
            continue;
        }

        let tags = rule_tags_map
            .get(&item.rule_id)
            .cloned()
            .unwrap_or_default();
        let entry = rule_meta_map
            .entry(item.rule_id.clone())
            .or_insert_with(|| (item.rule_name.clone(), tags.clone(), BTreeSet::new(), 0));
        entry.3 += 1;
        for key in item.fields.keys() {
            all_field_keys.insert(key.clone());
            entry.2.insert(key.clone());
        }

        let same_day_rules = stock_rules_map
            .get(&item.ts_code)
            .cloned()
            .unwrap_or_default();
        let same_day_hit_count = same_day_rules.len();
        let recent_rules = recent_rules_map
            .get(&item.ts_code)
            .cloned()
            .unwrap_or_default();
        let (cyq_q, cyq_g, cyq_u) = cyq_map
            .get(&item.ts_code)
            .copied()
            .unwrap_or((None, None, None));
        let industry = industry_map.get(&item.ts_code).cloned().unwrap_or_default();
        let concept = concepts_map.get(&item.ts_code).cloned().unwrap_or_default();
        let core_concept = core_concepts_map
            .get(&item.ts_code)
            .cloned()
            .unwrap_or_default();

        out_rows.push(StrategyTriggerViewRow {
            ts_code: item.ts_code,
            trade_date: item.trade_date,
            rule_id: item.rule_id,
            rule_name: item.rule_name,
            tags,
            streak: item.streak,
            fields: item.fields,
            same_day_hit_count,
            same_day_rules,
            recent_rules,
            name,
            board: row_board,
            total_mv_yi,
            industry,
            concept,
            core_concept,
            cyq_q,
            cyq_g,
            cyq_u,
        });
    }

    let row_progress = |row: &StrategyTriggerViewRow| -> Option<f64> {
        match row.fields.get("progress") {
            Some(TriggerFieldValue::Num(v)) if v.is_finite() => Some(*v),
            _ => None,
        }
    };
    out_rows.sort_by(|a, b| {
        let oa = rule_order_map
            .get(&a.rule_id)
            .copied()
            .unwrap_or(usize::MAX);
        let ob = rule_order_map
            .get(&b.rule_id)
            .copied()
            .unwrap_or(usize::MAX);
        oa.cmp(&ob)
            .then_with(|| a.rule_id.cmp(&b.rule_id))
            .then_with(|| match (row_progress(a), row_progress(b)) {
                (Some(pa), Some(pb)) => pb.total_cmp(&pa),
                (Some(_), None) => std::cmp::Ordering::Less,
                (None, Some(_)) => std::cmp::Ordering::Greater,
                (None, None) => std::cmp::Ordering::Equal,
            })
            .then_with(|| b.same_day_hit_count.cmp(&a.same_day_hit_count))
            .then_with(|| a.ts_code.cmp(&b.ts_code))
    });

    let mut rules_meta: Vec<TriggerRuleMeta> = rule_meta_map
        .into_iter()
        .map(
            |(rule_id, (rule_name, tags, field_set, hit_count))| TriggerRuleMeta {
                rule_id,
                rule_name,
                tags,
                field_keys: field_set.into_iter().collect(),
                hit_count,
            },
        )
        .collect();
    rules_meta.sort_by(|a, b| {
        let oa = rule_order_map
            .get(&a.rule_id)
            .copied()
            .unwrap_or(usize::MAX);
        let ob = rule_order_map
            .get(&b.rule_id)
            .copied()
            .unwrap_or(usize::MAX);
        oa.cmp(&ob).then_with(|| a.rule_id.cmp(&b.rule_id))
    });

    Ok(StrategyTriggerOverviewPageData {
        rows: out_rows,
        rules_meta,
        field_keys: all_field_keys.into_iter().collect(),
        trade_date_options,
        resolved_trade_date: Some(resolved_date),
    })
}
