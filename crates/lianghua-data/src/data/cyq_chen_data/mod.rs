mod compute;
pub use compute::{compute_cyq_chen_stock_group_batch, resolve_cyq_chen_load_start_date};
mod maintain;
mod maintenance_stage;
mod prepare;
mod store;
#[cfg(test)]
mod test_support;

pub use maintain::{
    maintain_cyq_chen_incremental_if_db_exists, rebuild_cyq_chen_all,
    rebuild_cyq_chen_all_if_db_exists, rebuild_cyq_chen_all_with_progress,
    repair_cyq_chen_stocks_if_db_exists,
};
pub use store::{
    init_cyq_chen_db, query_cyq_chen_meta_strategy_text, query_cyq_chen_rebuild_errors,
    query_cyq_chen_rebuild_status, query_cyq_chen_strategy_maintenance_status,
};

use crate::data::cyq_chen::ChenChipBin;
use crate::data::cyq_chen::ChenChipSnapshot;
use duckdb::arrow::record_batch::RecordBatch;
use std::path::Path;
use std::sync::Arc;
pub(super) const CYQ_CHEN_SNAPSHOT_TABLE: &str = "cyq_chen_snapshot";
pub(super) const CYQ_CHEN_BIN_TABLE: &str = "cyq_chen_bin";
pub(super) const CYQ_CHEN_META_TABLE: &str = "cyq_chen_meta";
pub(super) const DEFAULT_ADJ_TYPE: &str = "qfq";
pub(super) const CYQ_CHEN_SCHEMA_VERSION: &str = "12";

// 在任务边界取样，避免运行中频繁收缩队列或修改共享数据库设置。
#[derive(Clone, Copy)]
pub(super) struct CyqChenWriteBudget {
    queue_scale: usize,
}

impl CyqChenWriteBudget {
    fn detect() -> Self {
        Self::from_available(lianghua_model::resource::DeviceMemory::current().available)
    }

    fn from_available(bytes: u64) -> Self {
        Self {
            queue_scale: (bytes / (8 * 1024 * 1024 * 1024)).clamp(1, 4) as usize,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct CyqChenRebuildSummary {
    pub snapshot_rows: usize,
    pub bin_rows: usize,
    pub warmup_days: usize,
    pub bucket_pct: f64,
    pub start_date: Option<String>,
    pub end_date: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct CyqChenStrategyMaintenanceStatus {
    pub db_exists: bool,
    pub has_data: bool,
    pub strategy_changed: bool,
    pub feature_changed: bool,
    pub change_label: Option<String>,
    pub detail: String,
}

#[derive(Debug, Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CyqChenRebuildStatus {
    pub start_date: String,
    pub end_date: String,
    pub warmup_days: usize,
    pub bucket_pct: f64,
    pub completed_stocks: usize,
    pub total_stocks: usize,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CyqChenRebuildError {
    pub ts_code: String,
    pub error: String,
}

pub fn remove_cyq_chen_storage(source_dir: &str, remove_official: bool) -> Result<(), String> {
    let source_dir = Path::new(source_dir);
    let _lock = crate::data::cyq_chen_temp::lock_rebuild_directory(source_dir)?
        .ok_or_else(|| "新筹码计算正在运行，不能清理或删除筹码库。".to_string())?;
    crate::data::cyq_chen_temp::remove_stale_rebuilds(source_dir)?;
    store::remove_cyq_chen_db_artifacts(&source_dir.join(".cyq_chen.db.resume.tmp"))?;
    store::remove_cyq_chen_db_artifacts(&source_dir.join(".cyq_chen.db.maintenance.tmp"))?;
    if remove_official {
        store::remove_cyq_chen_db_artifacts(&source_dir.join("cyq_chen.db"))?;
    }
    Ok(())
}

#[derive(Debug)]
pub struct ComputedCyqChenStock {
    pub ts_code: String,
    pub snapshots: Vec<ChenChipSnapshot>,
    replace_history: bool,
    feature_state: Option<crate::data::cyq_chen::ChenChipFeatureState>,
}

pub struct CyqChenInitialState {
    state_trade_date: String,
    feature_state: crate::data::cyq_chen::ChenChipFeatureState,
    bins: Vec<ChenChipBin>,
    main_ratio_history: Vec<Arc<Vec<Option<f64>>>>,
}

pub struct CyqChenCheckpointRecovery<'a> {
    source_dir: &'a str,
    first_date: &'a std::sync::OnceLock<Result<String, String>>,
    report: &'a dyn Fn(&str, &str),
}

const CYQ_CHEN_CP_BINCODE_ZLIB_PREFIX: &str = "bz1:";
const CYQ_CHEN_CP_STATE_V2_PREFIX: &str = "bz2:";

fn compress_bytes_with_prefix(prefix: &str, bytes: &[u8]) -> Result<String, String> {
    use base64::Engine as _;
    use flate2::{Compression, write::ZlibEncoder};
    use std::io::Write as _;
    let mut encoder = ZlibEncoder::new(Vec::with_capacity(bytes.len() / 2), Compression::fast());
    encoder
        .write_all(bytes)
        .map_err(|e| format!("检查点压缩写入失败: {e}"))?;
    let compressed = encoder
        .finish()
        .map_err(|e| format!("检查点压缩收尾失败: {e}"))?;
    let encoded_len = prefix.len() + compressed.len().div_ceil(3) * 4;
    let mut out = String::with_capacity(encoded_len);
    out.push_str(prefix);
    base64::engine::general_purpose::STANDARD.encode_string(&compressed, &mut out);
    Ok(out)
}

fn decompress_b64_bytes(b64: &str) -> Result<Vec<u8>, String> {
    use base64::Engine as _;
    use flate2::read::ZlibDecoder;
    use std::io::Read as _;
    let compressed = base64::engine::general_purpose::STANDARD
        .decode(b64)
        .map_err(|e| format!("检查点 base64 解码失败: {e}"))?;
    let mut decoder = ZlibDecoder::new(compressed.as_slice());
    let mut raw = Vec::new();
    decoder
        .read_to_end(&mut raw)
        .map_err(|e| format!("检查点 zlib 解压失败: {e}"))?;
    Ok(raw)
}

pub(super) fn encode_cyq_chen_checkpoint_bins(bins: &[ChenChipBin]) -> Result<String, String> {
    let bytes = bincode_next::encode_to_vec(bins, bincode_next::config::standard())
        .map_err(|e| format!("新筹码分桶检查点编码失败: {e}"))?;
    compress_bytes_with_prefix(CYQ_CHEN_CP_BINCODE_ZLIB_PREFIX, &bytes)
}

pub(super) fn encode_cyq_chen_checkpoint_state(
    state: &crate::data::cyq_chen::ChenChipFeatureState,
) -> Result<String, String> {
    let bytes = bincode_next::encode_to_vec(state, bincode_next::config::standard())
        .map_err(|e| format!("筹码特征检查点编码失败: {e}"))?;
    compress_bytes_with_prefix(CYQ_CHEN_CP_STATE_V2_PREFIX, &bytes)
}

pub(super) fn decode_cyq_chen_checkpoint(
    trade_date: &str,
    bins_raw: &str,
    feature_raw: Option<&str>,
) -> Result<
    (
        Vec<ChenChipBin>,
        crate::data::cyq_chen::ChenChipFeatureState,
    ),
    String,
> {
    let bins: Vec<ChenChipBin> =
        if let Some(b64) = bins_raw.strip_prefix(CYQ_CHEN_CP_BINCODE_ZLIB_PREFIX) {
            let bytes = decompress_b64_bytes(b64)?;
            let (decoded, _) =
                bincode_next::decode_from_slice(&bytes, bincode_next::config::standard())
                    .map_err(|e| format!("新筹码分桶检查点二进制解码失败: {e}"))?;
            decoded
        } else {
            serde_json::from_str(bins_raw).map_err(|e| format!("新筹码分桶检查点损坏: {e}"))?
        };

    let feature_raw = feature_raw.ok_or_else(|| "缺少筹码特征检查点".to_string())?;
    let state: crate::data::cyq_chen::ChenChipFeatureState =
        if let Some(b64) = feature_raw.strip_prefix(CYQ_CHEN_CP_STATE_V2_PREFIX) {
            let bytes = decompress_b64_bytes(b64)?;
            let (decoded, _) =
                bincode_next::decode_from_slice(&bytes, bincode_next::config::standard())
                    .map_err(|e| format!("筹码特征检查点二进制解码失败: {e}"))?;
            decoded
        } else if let Some(b64) = feature_raw.strip_prefix(CYQ_CHEN_CP_BINCODE_ZLIB_PREFIX) {
            let bytes = decompress_b64_bytes(b64)?;
            let (decoded, _): (crate::data::cyq_chen::LegacyChenChipFeatureStateV1, usize) =
                bincode_next::decode_from_slice(&bytes, bincode_next::config::standard())
                    .map_err(|e| format!("旧版筹码特征检查点二进制解码失败: {e}"))?;
            decoded.into()
        } else {
            serde_json::from_str(feature_raw).map_err(|e| format!("筹码特征检查点损坏: {e}"))?
        };
    state.validate(trade_date, &bins)?;
    Ok((bins, state))
}

#[derive(Debug, Default)]
pub struct CyqChenWriteBatch {
    pub stocks: Vec<ComputedCyqChenStock>,
}

#[derive(Debug, Clone)]
pub(super) struct PreparedCyqChenWriteBatch {
    stock_count: usize,
    completed_ts_codes: Vec<String>,
    replace_ts_codes: Vec<String>,
    errors: Vec<CyqChenRebuildError>,
    snapshot_rows: usize,
    bin_rows: usize,
    checkpoints: Vec<(String, String, String, Option<String>)>,
    snapshot_batch: Option<RecordBatch>,
    bin_batch: Option<RecordBatch>,
    memory_permit: Option<Arc<lianghua_model::resource::BytePermit>>,
}

impl PreparedCyqChenWriteBatch {
    fn reserve_memory(
        &mut self,
        budget: &Arc<lianghua_model::resource::ByteBudget>,
    ) -> Result<(), String> {
        let bytes = self
            .snapshot_batch
            .iter()
            .chain(self.bin_batch.iter())
            .map(|batch| batch.get_array_memory_size() as u64)
            .sum::<u64>()
            + self
                .checkpoints
                .iter()
                .map(|row| {
                    (row.0.capacity()
                        + row.1.capacity()
                        + row.2.capacity()
                        + row.3.as_ref().map_or(0, String::capacity)) as u64
                })
                .sum::<u64>();
        self.memory_permit = Some(budget.acquire(bytes)?);
        Ok(())
    }

    pub(super) fn with_error(ts_code: &str, error: String) -> Self {
        Self {
            stock_count: 0,
            completed_ts_codes: Vec::new(),
            replace_ts_codes: Vec::new(),
            errors: vec![CyqChenRebuildError {
                ts_code: ts_code.to_string(),
                error,
            }],
            snapshot_rows: 0,
            bin_rows: 0,
            checkpoints: Vec::new(),
            snapshot_batch: None,
            bin_batch: None,
            memory_permit: None,
        }
    }
}

#[derive(Debug)]
pub(super) enum CyqChenWriteMessage {
    // 正式路径在计算线程预构造批次；测试保留原始批次以验证写入侧失败处理。
    #[cfg(test)]
    Batch(CyqChenWriteBatch),
    PreparedBatch(PreparedCyqChenWriteBatch),
    Abort(String),
    Finish,
}
