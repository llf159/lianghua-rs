use lianghua_core::{expr, utils};
use lianghua_data::data;
use lianghua_download::download;
use lianghua_provider::crawler;

pub mod all_market_monitor;
pub mod dragon_tiger;
pub mod intraday_monitor;
pub mod realtime;
pub mod watch_observe;

mod daily_baseline;
pub mod volume_ratio;

pub(crate) fn calc_return_pct(price: Option<f64>, base: Option<f64>) -> Option<f64> {
    match (price, base) {
        (Some(price), Some(base)) if price.is_finite() && base.is_finite() && base > 0.0 => {
            Some((price / base - 1.0) * 100.0)
        }
        _ => None,
    }
}

// 监控只读策略触发与相似榜结果；未计算结果库时不创建磁盘文件。
fn open_monitor_result_conn(source_path: &str) -> Result<duckdb::Connection, String> {
    let result_db = data::result_db_path(source_path);
    let conn = if result_db.exists() {
        data::open_db_readonly(&result_db).map_err(|e| format!("打开结果库失败: {e}"))?
    } else {
        duckdb::Connection::open_in_memory().map_err(|e| format!("打开监控查询连接失败: {e}"))?
    };
    data::attach_similarity_db(&conn, source_path)?;
    Ok(conn)
}
