use duckdb::Connection;
use lianghua_data::data;

mod date;
mod stock_metadata;
mod symbol;

pub use date::{normalize_trade_date, resolve_trade_date};
pub use stock_metadata::{
    build_area_map, build_circ_mv_map, build_concepts_map, build_industry_map,
    build_latest_vol_map, build_most_related_concept_map, build_name_map, build_total_mv_map,
    concept_source_stamp, filter_mv,
};
pub use symbol::{canonical_ts_code, normalize_ts_code};

pub fn open_result_conn(source_path: &str) -> Result<Connection, String> {
    let result_db = data::result_db_path(source_path);
    let result_db_str = result_db
        .to_str()
        .ok_or_else(|| "结果库路径不是有效UTF-8".to_string())?;
    Connection::open(result_db_str).map_err(|e| format!("打开结果库失败: {e}"))
}

pub fn open_source_conn(source_path: &str) -> Result<Connection, String> {
    let source_db = data::source_db_path(source_path);
    let source_db_str = source_db
        .to_str()
        .ok_or_else(|| "原始库路径不是有效UTF-8".to_string())?;
    data::open_db_readonly(source_db_str).map_err(|e| format!("打开原始库失败: {e}"))
}
