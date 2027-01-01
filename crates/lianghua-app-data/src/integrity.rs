use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::Path;

use chrono::{Local, Timelike};
use duckdb::{AccessMode, Config, Connection};
use serde::{Deserialize, Serialize};

use crate::data::download_state::{
    load_missing_stock_codes, load_pending_chip_repairs, load_pending_stock_repairs,
};
use crate::data::{IndicatorScope, load_stock_list, load_trade_date_list, panel, source_db_path};
use lianghua_download::download::runner::INDEX_TS_CODES;

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DatabaseIssue {
    pub id: String,
    pub check_id: String,
    pub database: String,
    pub severity: String,
    pub title: String,
    pub comparisons: Vec<DatabaseComparison>,
    pub ts_code: Option<String>,
    pub stock_name: Option<String>,
    pub start_date: Option<String>,
    pub end_date: Option<String>,
    pub repair_action: Option<String>,
    pub blocks_derived: bool,
}

#[derive(Clone, Serialize)]
pub struct DatabaseComparison {
    pub label: String,
    pub expected: String,
    pub actual: String,
}

#[derive(Serialize)]
pub struct DatabaseCheck {
    pub id: String,
    pub title: String,
    pub status: String,
    pub summary: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DatabaseCheckReport {
    pub source_path: String,
    pub checked_at: String,
    pub source_ready: bool,
    pub target_trade_date: Option<String>,
    pub stock_count: usize,
    pub row_count: u64,
    pub checks: Vec<DatabaseCheck>,
    pub issues: Vec<DatabaseIssue>,
    pub limitations: Vec<String>,
}

fn count_calendar_days_after(calendar: &[String], after: &str, up_to: &str) -> usize {
    if after >= up_to {
        return 0;
    }
    calendar
        .iter()
        .filter(|d| d.as_str() > after && d.as_str() <= up_to)
        .count()
}

fn format_date_sample(dates: &[String], limit: usize) -> String {
    if dates.len() <= limit {
        dates.join("、")
    } else {
        format!("{} 等 {} 天", dates[..limit].join("、"), dates.len())
    }
}

// 检查与修复前重新检查共用该入口。所有连接只读，扫描不初始化缺失数据库。
pub fn check_databases(source_path: &str) -> Result<DatabaseCheckReport, String> {
    let source_path = source_path.trim();
    if source_path.is_empty() {
        return Err("数据目录为空".to_string());
    }
    let mut report = DatabaseCheckReport {
        source_path: source_path.to_string(),
        checked_at: Local::now().to_rfc3339(),
        source_ready: false,
        target_trade_date: None,
        stock_count: 0,
        row_count: 0,
        checks: Vec::new(),
        issues: Vec::new(),
        limitations: Vec::new(),
    };

    let stocks = load_stock_list(source_path).unwrap_or_default();
    let names = stocks
        .iter()
        .filter_map(|row| Some((row.first()?.clone(), row.get(2)?.clone())))
        .collect::<HashMap<_, _>>();
    let mut calendar = load_trade_date_list(source_path).unwrap_or_default();
    calendar.sort();
    calendar.dedup();

    let now = Local::now();
    let today = now.format("%Y%m%d").to_string();
    let target = calendar
        .iter()
        .filter(|date| {
            date.as_str() < today.as_str() || (date.as_str() == today.as_str() && now.hour() >= 16)
        })
        .max()
        .cloned();
    report.target_trade_date = target.clone();

    let source_file = source_db_path(source_path);
    let source = open_check_connection(&source_file)?;
    source
        .execute_batch("BEGIN TRANSACTION")
        .map_err(|e| format!("创建只读检查快照失败: {e}"))?;

    // 1. 原始行情（qfq）
    let (row_count, stock_count, first, last): (i64, i64, Option<String>, Option<String>) = source
        .query_row(
            "SELECT COUNT(*), COUNT(DISTINCT ts_code), MIN(trade_date), MAX(trade_date) FROM stock_data WHERE adj_type = 'qfq'",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .map_err(|e| format!("读取行情概览失败: {e}"))?;
    report.row_count = row_count.max(0) as u64;
    report.stock_count = stock_count.max(0) as usize;
    let end = last.clone().into_iter().chain(target.clone()).max();

    let mut qfq_dates = HashSet::new();
    if report.row_count > 0 {
        let mut stmt = source
            .prepare("SELECT DISTINCT trade_date FROM stock_data WHERE adj_type = 'qfq'")
            .map_err(|e| format!("读取行情交易日失败: {e}"))?;
        qfq_dates = stmt
            .query_map([], |row| row.get::<_, String>(0))
            .map_err(|e| format!("查询行情交易日失败: {e}"))?
            .collect::<Result<HashSet<_>, _>>()
            .map_err(|e| format!("解析行情交易日失败: {e}"))?;
    }

    let mut source_status = if report.row_count > 0 {
        "passed"
    } else {
        "error"
    };
    let mut source_summary = match (&first, &last) {
        (Some(f), Some(l)) => format!(
            "{f} 至 {l} · {} 个交易日 · {} 只股票",
            qfq_dates.len(),
            report.stock_count
        ),
        _ => "没有前复权行情，请先下载".to_string(),
    };

    if let (Some(f), Some(l)) = (&first, &last) {
        if !calendar.is_empty() {
            let missing_qfq_dates = calendar
                .iter()
                .filter(|d| *d >= f && *d <= l && !qfq_dates.contains(*d))
                .cloned()
                .collect::<Vec<_>>();
            if !missing_qfq_dates.is_empty() {
                source_status = "warning";
                report.issues.push(DatabaseIssue {
                    id: "source:missing-dates".to_string(),
                    check_id: "source".to_string(),
                    database: "stock_data.db / qfq".to_string(),
                    severity: "warning".to_string(),
                    title: "前复权行情缺少交易日".to_string(),
                    comparisons: vec![DatabaseComparison {
                        label: "缺失交易日".to_string(),
                        expected: "0 天".to_string(),
                        actual: format!(
                            "{} 天（{}）",
                            missing_qfq_dates.len(),
                            format_date_sample(&missing_qfq_dates, 6)
                        ),
                    }],
                    ts_code: None,
                    stock_name: None,
                    start_date: missing_qfq_dates.first().cloned(),
                    end_date: missing_qfq_dates.last().cloned(),
                    repair_action: None,
                    blocks_derived: false,
                });
            }
        }

        // 检查最近 5 个交易日基础字段空值
        let mut null_stmt = source
            .prepare(
                "WITH recent AS (
                    SELECT DISTINCT trade_date FROM stock_data WHERE adj_type = 'qfq' ORDER BY trade_date DESC LIMIT 5
                )
                SELECT trade_date, COUNT(*),
                       COUNT(*) - COUNT(close),
                       COUNT(*) - COUNT(pct_chg),
                       COUNT(*) - COUNT(vol),
                       COUNT(*) - COUNT(amount),
                       COUNT(*) - COUNT(tor)
                FROM stock_data
                WHERE adj_type = 'qfq' AND trade_date IN (SELECT trade_date FROM recent)
                GROUP BY trade_date
                ORDER BY trade_date DESC",
            )
            .map_err(|e| format!("检查近期行情空值失败: {e}"))?;
        let recent_rows = null_stmt
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, i64>(2)?,
                    row.get::<_, i64>(3)?,
                    row.get::<_, i64>(4)?,
                    row.get::<_, i64>(5)?,
                    row.get::<_, i64>(6)?,
                ))
            })
            .map_err(|e| format!("读取近期行情空值失败: {e}"))?
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| format!("解析近期行情空值失败: {e}"))?;
        for (date, total, n_close, n_pct, n_vol, n_amt, n_tor) in recent_rows {
            let mut fields = Vec::new();
            if n_close > 0 {
                fields.push(format!("close({n_close})"));
            }
            if n_pct > 0 {
                fields.push(format!("pct_chg({n_pct})"));
            }
            if n_vol > 0 {
                fields.push(format!("vol({n_vol})"));
            }
            if n_amt > 0 {
                fields.push(format!("amount({n_amt})"));
            }
            if n_tor > 0 {
                fields.push(format!("tor({n_tor})"));
            }
            if !fields.is_empty() {
                source_status = "warning";
                report.issues.push(DatabaseIssue {
                    id: format!("source:nulls:{date}"),
                    check_id: "source".to_string(),
                    database: "stock_data.db / qfq".to_string(),
                    severity: "warning".to_string(),
                    title: format!("{date} 基础行情存在空值"),
                    comparisons: vec![DatabaseComparison {
                        label: format!("{date}（共 {total} 行）"),
                        expected: "基础字段无空值".to_string(),
                        actual: fields.join("、"),
                    }],
                    ts_code: None,
                    stock_name: None,
                    start_date: Some(date.clone()),
                    end_date: Some(date),
                    repair_action: None,
                    blocks_derived: false,
                });
            }
        }
    }
    if source_status == "warning" {
        source_summary.push_str("（存在异常项）");
    }
    report.checks.push(DatabaseCheck {
        id: "source".to_string(),
        title: "原始行情（前复权）".to_string(),
        status: source_status.to_string(),
        summary: source_summary,
    });

    // 2. 断点待补救与缺失股票
    let pending_repairs = load_pending_stock_repairs(&source)?;
    let pending_codes: HashSet<String> = pending_repairs
        .iter()
        .map(|item| item.ts_code.clone())
        .collect();
    for pending in &pending_repairs {
        report.issues.push(DatabaseIssue {
            id: format!("pending-stock:{}", pending.ts_code),
            check_id: "stock_repair".to_string(),
            database: "stock_data.db / qfq".to_string(),
            severity: "error".to_string(),
            title: "复权断点待补救".to_string(),
            comparisons: vec![DatabaseComparison {
                label: "待补救区间".to_string(),
                expected: "已完成补救".to_string(),
                actual: format!("{} 至 {}", pending.start_date, pending.end_date),
            }],
            ts_code: Some(pending.ts_code.clone()),
            stock_name: names.get(&pending.ts_code).cloned(),
            start_date: Some(pending.start_date.clone()),
            end_date: Some(pending.end_date.clone()),
            repair_action: Some("stock".to_string()),
            blocks_derived: true,
        });
    }
    let missing_stocks = if report.row_count > 0 {
        load_missing_stock_codes(source_path, &source)?
            .into_iter()
            .filter(|code| !pending_codes.contains(code))
            .collect::<Vec<_>>()
    } else {
        Vec::new()
    };
    for code in &missing_stocks {
        report.issues.push(DatabaseIssue {
            id: format!("missing-stock:{code}"),
            check_id: "stock_repair".to_string(),
            database: "stock_data.db / qfq".to_string(),
            severity: "warning".to_string(),
            title: "股票列表中存在但行情库缺失".to_string(),
            comparisons: vec![DatabaseComparison {
                label: "行情记录".to_string(),
                expected: "已下载前复权行情".to_string(),
                actual: "0 行".to_string(),
            }],
            ts_code: Some(code.clone()),
            stock_name: names.get(code).cloned(),
            start_date: first.clone(),
            end_date: end.clone(),
            repair_action: Some("stock".to_string()),
            blocks_derived: false,
        });
    }
    report.checks.push(DatabaseCheck {
        id: "stock_repair".to_string(),
        title: "断点待补救与缺失股票".to_string(),
        status: if !pending_repairs.is_empty() {
            "error"
        } else if !missing_stocks.is_empty() {
            "warning"
        } else {
            "passed"
        }
        .to_string(),
        summary: if pending_repairs.is_empty() && missing_stocks.is_empty() {
            "无未完成断点股与缺失股票".to_string()
        } else {
            format!(
                "{} 只断点待补救，{} 只缺失股票",
                pending_repairs.len(),
                missing_stocks.len()
            )
        },
    });

    // 3. 指数行情覆盖
    let mut ind_dates_by_code: HashMap<String, HashSet<String>> = HashMap::new();
    let mut ind_ranges: HashMap<String, (String, String)> = HashMap::new();
    if last.is_some() {
        let mut stmt = source
            .prepare("SELECT ts_code, trade_date FROM stock_data WHERE adj_type = 'ind'")
            .map_err(|e| format!("读取指数日期失败: {e}"))?;
        let rows = stmt
            .query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })
            .map_err(|e| format!("查询指数日期失败: {e}"))?;
        for row in rows {
            let (code, date) = row.map_err(|e| format!("解析指数日期失败: {e}"))?;
            ind_ranges
                .entry(code.clone())
                .and_modify(|(min_d, max_d)| {
                    if date < *min_d {
                        *min_d = date.clone();
                    }
                    if date > *max_d {
                        *max_d = date.clone();
                    }
                })
                .or_insert_with(|| (date.clone(), date.clone()));
            ind_dates_by_code.entry(code).or_default().insert(date);
        }
    }
    for code in INDEX_TS_CODES.into_iter().filter(|_| last.is_some()) {
        let range = ind_ranges.get(code);
        let saved = ind_dates_by_code.get(code);
        let missing_dates = calendar
            .iter()
            .filter(|date| {
                range.is_some_and(|(idx_first, _)| date.as_str() >= idx_first.as_str())
                    && last.as_ref().is_some_and(|l| *date <= l)
                    && saved.is_none_or(|set| !set.contains(*date))
            })
            .cloned()
            .collect::<Vec<_>>();
        let lagging = range
            .map(|(_, idx_last)| last.as_ref().is_some_and(|l| idx_last < l))
            .unwrap_or(true);
        if lagging || !missing_dates.is_empty() {
            let mut comparisons = Vec::new();
            if lagging {
                comparisons.push(DatabaseComparison {
                    label: "最新日期".to_string(),
                    expected: last.clone().unwrap_or_else(|| "无".to_string()),
                    actual: range
                        .map(|(_, l)| l.clone())
                        .unwrap_or_else(|| "无".to_string()),
                });
            }
            if !missing_dates.is_empty() {
                comparisons.push(DatabaseComparison {
                    label: "缺失交易日".to_string(),
                    expected: "0 天".to_string(),
                    actual: format!(
                        "{} 天（{}）",
                        missing_dates.len(),
                        format_date_sample(&missing_dates, 6)
                    ),
                });
            }
            report.issues.push(DatabaseIssue {
                id: format!("index:{code}"),
                check_id: "index".to_string(),
                database: "stock_data.db / ind".to_string(),
                severity: "warning".to_string(),
                title: "指数行情缺失或落后".to_string(),
                comparisons,
                ts_code: Some(code.to_string()),
                stock_name: None,
                start_date: first.clone(),
                end_date: end.clone(),
                repair_action: Some("index".to_string()),
                blocks_derived: false,
            });
        }
    }
    report.checks.push(DatabaseCheck {
        id: "index".to_string(),
        title: "指数行情覆盖".to_string(),
        status: if calendar.is_empty() || last.is_none() {
            "incomplete"
        } else {
            "passed"
        }
        .to_string(),
        summary: if calendar.is_empty() {
            "缺少交易日历，无法核验交易日缺口".to_string()
        } else if let Some(l) = &last {
            format!("{} 个指数 · 对齐目标 {l}", INDEX_TS_CODES.len())
        } else {
            "没有前复权行情，无法核验指数覆盖".to_string()
        },
    });

    // 4. 跨股票指标（市场/横截面）
    let panel_check = (|| -> Result<DatabaseCheck, String> {
        let defs = panel::definitions(source_path)?;
        let panel_defs_count = defs
            .iter()
            .filter(|d| {
                matches!(
                    d.scope,
                    IndicatorScope::Market | IndicatorScope::CrossSection
                )
            })
            .count();
        if panel_defs_count == 0 {
            return Ok(DatabaseCheck {
                id: "panel".to_string(),
                title: "跨股票指标".to_string(),
                status: "skipped".to_string(),
                summary: "ind.toml 未配置跨股票指标".to_string(),
            });
        }
        let (Some(f), Some(l)) = (&first, &last) else {
            return Ok(DatabaseCheck {
                id: "panel".to_string(),
                title: "跨股票指标".to_string(),
                status: "skipped".to_string(),
                summary: "没有前复权行情".to_string(),
            });
        };
        if !panel::has_values(&source)? {
            report.issues.push(DatabaseIssue {
                id: "panel:missing".to_string(),
                check_id: "panel".to_string(),
                database: "stock_data.db / indicator_panel".to_string(),
                severity: "warning".to_string(),
                title: "尚未生成跨股票指标".to_string(),
                comparisons: vec![DatabaseComparison {
                    label: "跨股票指标状态".to_string(),
                    expected: format!("{f} 至 {l}"),
                    actual: "未生成".to_string(),
                }],
                ts_code: None,
                stock_name: None,
                start_date: Some(f.clone()),
                end_date: Some(l.clone()),
                repair_action: Some("panel".to_string()),
                blocks_derived: false,
            });
            return Ok(DatabaseCheck {
                id: "panel".to_string(),
                title: "跨股票指标".to_string(),
                status: "warning".to_string(),
                summary: format!("已配置 {panel_defs_count} 项，尚未生成"),
            });
        }
        let expected_sig = panel::config_signature(source_path, &defs)?;
        let (version, saved_sig, dirty_from): (i64, String, Option<String>) = source
            .query_row(
                "SELECT version, signature, dirty_from FROM indicator_panel_state WHERE id = 1",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .map_err(|e| format!("读取跨股票指标状态失败: {e}"))?;
        let mut stmt = source
            .prepare("SELECT trade_date FROM indicator_panel_sessions")
            .map_err(|e| format!("读取跨股票指标日期失败: {e}"))?;
        let saved_sessions = stmt
            .query_map([], |row| row.get::<_, String>(0))
            .map_err(|e| format!("查询跨股票指标日期失败: {e}"))?
            .collect::<Result<HashSet<_>, _>>()
            .map_err(|e| format!("解析跨股票指标日期失败: {e}"))?;
        let panel_first = saved_sessions.iter().min().cloned();
        let panel_last = saved_sessions.iter().max().cloned();

        let sig_mismatch = version != 1 || !panel::signature_matches(&saved_sig, &expected_sig);
        let missing_sessions = calendar
            .iter()
            .filter(|d| *d >= f && *d <= l && !saved_sessions.contains(*d))
            .cloned()
            .collect::<Vec<_>>();
        let has_historical_gap = panel_last.as_ref().is_some_and(|pl| {
            missing_sessions.iter().any(|d| d <= pl)
                || dirty_from.as_ref().is_some_and(|df| df <= pl)
        });

        if sig_mismatch {
            report.issues.push(DatabaseIssue {
                id: "panel:signature".to_string(),
                check_id: "panel".to_string(),
                database: "stock_data.db / indicator_panel".to_string(),
                severity: "warning".to_string(),
                title: "跨股票指标配置已变化".to_string(),
                comparisons: vec![DatabaseComparison {
                    label: "指标定义版本".to_string(),
                    expected: "与当前 ind.toml 一致".to_string(),
                    actual: "与当前 ind.toml 不一致，请在指标维护中执行指标列补算".to_string(),
                }],
                ts_code: None,
                stock_name: None,
                start_date: Some(f.clone()),
                end_date: Some(l.clone()),
                repair_action: None,
                blocks_derived: false,
            });
        } else if !missing_sessions.is_empty() || dirty_from.is_some() {
            let mut comparisons = Vec::new();
            if !missing_sessions.is_empty() {
                comparisons.push(DatabaseComparison {
                    label: "待补算交易日".to_string(),
                    expected: format!("对齐至 {l}"),
                    actual: format!(
                        "缺 {} 天（{}）",
                        missing_sessions.len(),
                        format_date_sample(&missing_sessions, 6)
                    ),
                });
            }
            if let Some(df) = &dirty_from {
                comparisons.push(DatabaseComparison {
                    label: "待刷新起点".to_string(),
                    expected: "无".to_string(),
                    actual: df.clone(),
                });
            }
            report.issues.push(DatabaseIssue {
                id: "panel:lagging".to_string(),
                check_id: "panel".to_string(),
                database: "stock_data.db / indicator_panel".to_string(),
                severity: "warning".to_string(),
                title: if has_historical_gap {
                    "跨股票指标存在历史缺口（需手动执行指标列补算）".to_string()
                } else {
                    "跨股票指标落后于最新行情".to_string()
                },
                comparisons,
                ts_code: None,
                stock_name: None,
                start_date: missing_sessions.first().cloned().or(dirty_from.clone()),
                end_date: Some(l.clone()),
                repair_action: (!has_historical_gap).then(|| "panel".to_string()),
                blocks_derived: false,
            });
        }

        Ok(DatabaseCheck {
            id: "panel".to_string(),
            title: "跨股票指标".to_string(),
            status: "passed".to_string(),
            summary: match (panel_first, panel_last) {
                (Some(pf), Some(pl)) => {
                    format!(
                        "{pf} 至 {pl} · {} 个交易日 · {panel_defs_count} 项指标",
                        saved_sessions.len()
                    )
                }
                _ => format!("已配置 {panel_defs_count} 项，暂无已发布交易日"),
            },
        })
    })();
    match panel_check {
        Ok(check) => report.checks.push(check),
        Err(error) => {
            report.checks.push(DatabaseCheck {
                id: "panel".to_string(),
                title: "跨股票指标".to_string(),
                status: "incomplete".to_string(),
                summary: "检查失败".to_string(),
            });
            report.issues.push(DatabaseIssue {
                id: "panel:error".to_string(),
                check_id: "panel".to_string(),
                database: "stock_data.db / indicator_panel".to_string(),
                severity: "error".to_string(),
                title: "跨股票指标状态读取失败".to_string(),
                comparisons: vec![DatabaseComparison {
                    label: "读取状态".to_string(),
                    expected: "可读取跨股票指标元数据".to_string(),
                    actual: error,
                }],
                ts_code: None,
                stock_name: None,
                start_date: None,
                end_date: None,
                repair_action: None,
                blocks_derived: false,
            });
        }
    }

    // 5. 派生库可读性与同步水位
    let pending_chip_count = load_pending_chip_repairs(&source)
        .map(|v| v.len())
        .unwrap_or(0);
    for (component, file, table, label, can_repair_lag) in [
        (
            "concept",
            "concept_performance.db",
            "concept_performance",
            "概念／行业表现",
            true,
        ),
        (
            "ranking",
            "scoring_result.db",
            "strategy_triggers",
            "评分／策略触发",
            false,
        ),
        (
            "similarity",
            "strategy_similarity.db",
            "strategy_trigger_similarity_rank",
            "走势相似度",
            false,
        ),
        (
            "cyq_chen",
            "cyq_chen.db",
            "cyq_chen_snapshot",
            "筹码分布（新）",
            false,
        ),
    ] {
        let check_id = format!("derived:{component}");
        let mut check = DatabaseCheck {
            id: check_id.clone(),
            title: label.to_string(),
            status: "skipped".to_string(),
            summary: "数据库未生成".to_string(),
        };
        let path = Path::new(source_path).join(file);
        if !path.exists() {
            report.checks.push(check);
            continue;
        }
        let inspected = (|| -> Result<(), String> {
            let results = open_check_connection(&path)?;
            results
                .execute_batch("BEGIN TRANSACTION")
                .map_err(|e| e.to_string())?;
            let exists: bool = results
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM information_schema.tables WHERE table_name=?)",
                    [table],
                    |row| row.get(0),
                )
                .map_err(|e| e.to_string())?;
            if !exists {
                check.summary = "结果表未生成".to_string();
                return Ok(());
            }
            let (saved_first, saved_last): (Option<String>, Option<String>) = results
                .query_row(
                    &format!("SELECT MIN(trade_date), MAX(trade_date) FROM {table}"),
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .map_err(|e| e.to_string())?;
            let (Some(sf), Some(sl)) = (saved_first, saved_last) else {
                check.summary = "暂无数据".to_string();
                return Ok(());
            };
            let lag_days = last
                .as_deref()
                .map(|qfq_last| count_calendar_days_after(&calendar, &sl, qfq_last))
                .unwrap_or(0);
            check.status = "passed".to_string();
            let mut summary = if lag_days > 0 {
                format!("{sf} 至 {sl} · 落后行情 {lag_days} 个交易日")
            } else {
                format!("{sf} 至 {sl} · 已与行情同步")
            };
            if component == "cyq_chen" && pending_chip_count > 0 {
                summary.push_str(&format!(" · {pending_chip_count} 只股票待重放"));
            }
            check.summary = summary;
            if can_repair_lag && lag_days > 0 {
                report.issues.push(DatabaseIssue {
                    id: format!("lagging:{component}"),
                    check_id: check_id.clone(),
                    database: file.to_string(),
                    severity: "warning".to_string(),
                    title: format!("{label}落后于最新行情"),
                    comparisons: vec![DatabaseComparison {
                        label: "最新交易日".to_string(),
                        expected: last.clone().unwrap_or_default(),
                        actual: format!("{sl}（落后 {lag_days} 个交易日）"),
                    }],
                    ts_code: None,
                    stock_name: None,
                    start_date: Some(sl),
                    end_date: last.clone(),
                    repair_action: Some(component.to_string()),
                    blocks_derived: false,
                });
            }
            Ok(())
        })();
        if let Err(error) = inspected {
            check.status = "error".to_string();
            check.summary = "文件读取失败".to_string();
            report.issues.push(DatabaseIssue {
                id: format!("unreadable:{component}"),
                check_id,
                database: file.to_string(),
                severity: "error".to_string(),
                title: format!("{label}读取失败"),
                comparisons: vec![DatabaseComparison {
                    label: "数据库读取".to_string(),
                    expected: "可正常打开并读取".to_string(),
                    actual: error,
                }],
                ts_code: None,
                stock_name: None,
                start_date: None,
                end_date: None,
                repair_action: None,
                blocks_derived: false,
            });
        }
        report.checks.push(check);
    }

    for check in &mut report.checks {
        if report
            .issues
            .iter()
            .any(|issue| issue.check_id == check.id && issue.severity == "error")
        {
            check.status = "error".to_string();
        } else if report
            .issues
            .iter()
            .any(|issue| issue.check_id == check.id && issue.severity == "warning")
            && check.status == "passed"
        {
            check.status = "warning".to_string();
        }
    }
    report.source_ready = report.row_count > 0 && !report.issues.iter().any(|i| i.blocks_derived);
    Ok(report)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DatabaseRepairInput {
    pub source_path: String,
    pub issue_ids: Vec<String>,
    pub token: String,
    pub threads: usize,
    pub retry_times: usize,
    pub limit_calls_per_min: usize,
    pub include_turnover: bool,
}

pub fn repair_database_issues(
    input: DatabaseRepairInput,
    progress_cb: Option<&lianghua_download::download::runner::DownloadProgressCallback<'_>>,
) -> Result<crate::download::DataDownloadRunResult, String> {
    use crate::data::download_state::ensure_stock_data_ready_for_derived;
    use lianghua_download::download::runner::{
        DownloadProgress, DownloadRuntimeConfig, download_selected_indices,
        repair_selected_stock_history,
    };
    use lianghua_download::download::{AdjType, DownloadSummary};

    let report = check_databases(&input.source_path)?;
    if input.issue_ids.is_empty() {
        return Err("请选择需要修复的问题".to_string());
    }
    let selected = input
        .issue_ids
        .iter()
        .map(|id| {
            report
                .issues
                .iter()
                .find(|issue| &issue.id == id)
                .ok_or_else(|| format!("检查结果已变化，问题 {id} 已不存在，请重新检查。"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let action = selected[0]
        .repair_action
        .as_deref()
        .ok_or_else(|| "该问题不能一键修复，请按提示使用对应计算入口处理。".to_string())?;
    if selected
        .iter()
        .any(|issue| issue.repair_action.as_deref() != Some(action))
    {
        return Err("一次修复只能选择同一种问题类型".to_string());
    }
    if !matches!(action, "stock" | "index") && !report.source_ready {
        return Err("原始行情检查未通过，请先完成未完成的行情修复。".to_string());
    }

    let mut summary = DownloadSummary::default();
    let mut details = Vec::new();
    match action {
        "stock" | "index" => {
            if input.token.trim().is_empty() {
                return Err("请先填写 Tushare Token。".to_string());
            }
            let mut plans = BTreeMap::<String, (String, String)>::new();
            for issue in selected {
                let start = issue
                    .start_date
                    .as_ref()
                    .ok_or_else(|| "缺少可用历史起点，请先下载基础行情。".to_string())?;
                let end = issue
                    .end_date
                    .as_ref()
                    .ok_or_else(|| "缺少可用历史终点，请先刷新交易日历。".to_string())?;
                let code = issue
                    .ts_code
                    .clone()
                    .ok_or_else(|| "缺少受影响代码".to_string())?;
                plans
                    .entry(code)
                    .and_modify(|range| {
                        range.0 = range.0.clone().min(start.clone());
                        range.1 = range.1.clone().max(end.clone());
                    })
                    .or_insert((start.clone(), end.clone()));
            }
            let start_date = plans
                .values()
                .map(|range| range.0.clone())
                .min()
                .ok_or_else(|| "没有可修复代码".to_string())?;
            let end_date = plans
                .values()
                .map(|range| range.1.clone())
                .max()
                .ok_or_else(|| "没有可修复代码".to_string())?;
            let codes = plans.into_keys().collect::<Vec<_>>();
            let phase = if action == "index" {
                "repair_index_history"
            } else {
                "repair_stock_history"
            };
            let config = DownloadRuntimeConfig {
                source_dir: input.source_path.clone(),
                adj_type: if action == "index" {
                    AdjType::Ind
                } else {
                    AdjType::Qfq
                },
                token: input.token.trim().to_string(),
                start_date,
                end_date,
                threads: input.threads.max(1),
                retry_times: input.retry_times,
                limit_calls_per_min: input.limit_calls_per_min.max(1),
                include_turnover: input.include_turnover && action != "index",
                allow_stale_stock_list: false,
            };
            let callback = |mut progress: DownloadProgress| {
                if progress.phase == "done" {
                    return;
                }
                if matches!(
                    progress.phase.as_str(),
                    "prepare_trade_calendar" | "prepare_stock_list" | "prepare_index_list"
                ) {
                    progress.finished = 0;
                    progress.total = codes.len();
                }
                progress.phase = phase.to_string();
                if let Some(cb) = progress_cb {
                    cb(progress);
                }
            };
            let batch = if action == "index" {
                download_selected_indices(
                    &config,
                    &codes,
                    &config.start_date,
                    &config.end_date,
                    Some(&callback),
                )?
            } else {
                repair_selected_stock_history(&config, &codes, Some(&callback))?
            };
            if batch.failed_count > 0 || batch.success_count != codes.len() {
                return Err(format!(
                    "仍有代码未成功补回，成功提交的数据和剩余待补救记录已保留。{}",
                    batch
                        .failed_items
                        .iter()
                        .map(|(code, error)| format!("{code}: {error}"))
                        .collect::<Vec<_>>()
                        .join("；")
                ));
            }
            summary.success_count = batch.success_count;
            summary.saved_rows = batch.saved_rows;
        }
        "panel" => {
            ensure_stock_data_ready_for_derived(&input.source_path)?;
            if let Some(cb) = progress_cb {
                cb(DownloadProgress {
                    phase: "panel_indicators".to_string(),
                    finished: 0,
                    total: 1,
                    current_label: None,
                    message: "正在增量补算跨股票指标。".to_string(),
                });
            }
            let conn = Connection::open(source_db_path(&input.source_path))
                .map_err(|e| format!("打开原始库失败: {e}"))?;
            let report_cb = |finished: usize, total: usize, name: &str| {
                if let Some(cb) = progress_cb {
                    cb(DownloadProgress {
                        phase: "panel_indicators".to_string(),
                        finished,
                        total,
                        current_label: Some(name.to_string()),
                        message: format!("跨股票指标 {finished}/{total}：{name}"),
                    });
                }
            };
            let days = panel::refresh_new_dates_with_progress(
                &conn,
                &input.source_path,
                Some(&report_cb),
            )?;
            summary.success_count = days;
            details.push(format!("跨股票指标已补算 {days} 个交易日"));
        }
        "concept" => {
            ensure_stock_data_ready_for_derived(&input.source_path)?;
            if let Some(cb) = progress_cb {
                cb(DownloadProgress {
                    phase: "rebuild_concept_performance".to_string(),
                    finished: 0,
                    total: 1,
                    current_label: None,
                    message: "正在增量补齐概念/行业表现。".to_string(),
                });
            }
            summary.saved_rows =
                crate::data::concept_performance_data::sync_concept_performance_incremental(
                    &input.source_path,
                )?;
            summary.success_count = 1;
            details.push(format!("概念/行业表现增量写入 {} 行", summary.saved_rows));
        }
        _ => return Err("该结果请使用对应的计算页面重新计算。".to_string()),
    }

    Ok(crate::download::DataDownloadRunResult {
        action: "repair-database".to_string(),
        action_label: "针对性修复".to_string(),
        elapsed_ms: 0,
        summary: crate::download::DataDownloadSummary {
            success_count: summary.success_count as u64,
            failed_count: 0,
            saved_rows: summary.saved_rows as u64,
            concept_performance_rows: summary.concept_performance_rows as u64,
            failed_items: Vec::new(),
        },
        completion_details: details,
        status: crate::download::get_data_download_status(&input.source_path)?,
    })
}

fn open_check_connection(path: &Path) -> Result<Connection, String> {
    if !path.exists() {
        return Err(format!("数据库不存在: {}", path.display()));
    }
    let config = Config::default()
        .access_mode(AccessMode::ReadOnly)
        .map_err(|e| format!("配置只读连接失败: {e}"))?
        .with("threads", "4")
        .map_err(|e| format!("配置检查线程失败: {e}"))?
        .with("memory_limit", "2GB")
        .map_err(|e| format!("配置检查内存上限失败: {e}"))?;
    Connection::open_with_flags(path, config)
        .map_err(|e| format!("打开数据库 {} 失败: {e}", path.display()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn database_check_covers_source_missing_stocks_index_panel_and_derived_lag() {
        let directory = std::env::temp_dir().join(format!(
            "lianghua-integrity-v2-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&directory).unwrap();
        std::fs::write(
            directory.join("stock_list.csv"),
            "ts_code,symbol,name,area,industry,list_date\n000001.SZ,000001,平安银行,深圳,银行,19910403\n000002.SZ,000002,万科A,深圳,地产,19910129\n",
        )
        .unwrap();
        std::fs::write(
            directory.join("trade_calendar.csv"),
            "cal_date\n20260805\n20260806\n20260807\n",
        )
        .unwrap();
        std::fs::write(
            directory.join("ind.toml"),
            "version=1\n[[ind]]\nname='MKT_MEAN'\nscope='market'\nexpr='CS_MEAN(PCT_CHG)'\nprec=4\n",
        )
        .unwrap();

        let source = Connection::open(directory.join("stock_data.db")).unwrap();
        source
            .execute_batch(
                "CREATE TABLE stock_data(ts_code VARCHAR, trade_date VARCHAR, adj_type VARCHAR, open DOUBLE, high DOUBLE, low DOUBLE, close DOUBLE, pre_close DOUBLE, change DOUBLE, pct_chg DOUBLE, vol DOUBLE, amount DOUBLE, tor DOUBLE);
                 INSERT INTO stock_data VALUES
                   ('000001.SZ','20260805','qfq',10,10,10,10,10,0,1.0,100,1000,1.0),
                   ('000001.SZ','20260807','qfq',10,10,10,10,10,0,2.0,100,1000,NULL),
                   ('000001.SH','20260805','ind',3000,3000,3000,3000,3000,0,0,100,1000,NULL),
                   ('000001.SH','20260807','ind',3000,3000,3000,3000,3000,0,0,100,1000,NULL);",
            )
            .unwrap();
        drop(source);

        let concept = Connection::open(directory.join("concept_performance.db")).unwrap();
        concept
            .execute_batch(
                "CREATE TABLE concept_performance(trade_date VARCHAR, performance_type VARCHAR, concept VARCHAR, performance_pct DOUBLE);
                 INSERT INTO concept_performance VALUES ('20260805','industry','银行',1.0);",
            )
            .unwrap();
        drop(concept);

        std::fs::write(directory.join("scoring_result.db"), b"not a database").unwrap();

        let path = directory.to_str().unwrap();
        let report = check_databases(path).unwrap();
        assert!(report.source_ready);
        // Detects missing qfq date (20260806), NULL tor on 20260807, missing stock 000002.SZ,
        // missing/lagging indices, missing panel, lagging concept, unreadable scoring_result.
        assert!(report.issues.iter().any(|i| i.id == "source:missing-dates"));
        assert!(
            report
                .issues
                .iter()
                .any(|i| i.id == "source:nulls:20260807")
        );
        assert!(
            report
                .issues
                .iter()
                .any(|i| i.id == "missing-stock:000002.SZ"
                    && i.repair_action.as_deref() == Some("stock"))
        );
        assert!(
            report
                .issues
                .iter()
                .any(|i| i.id == "index:000001.SH" && i.repair_action.as_deref() == Some("index"))
        );
        assert!(
            report
                .issues
                .iter()
                .any(|i| i.id == "panel:missing" && i.repair_action.as_deref() == Some("panel"))
        );
        assert!(
            report
                .issues
                .iter()
                .any(|i| i.id == "lagging:concept" && i.repair_action.as_deref() == Some("concept"))
        );
        assert!(
            report
                .issues
                .iter()
                .any(|i| i.id == "unreadable:ranking" && i.repair_action.is_none())
        );

        std::fs::remove_dir_all(directory).unwrap();
    }
}
