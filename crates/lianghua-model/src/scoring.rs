use std::sync::Arc;

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(untagged)]
pub enum TriggerFieldValue {
    Bool(bool),
    Num(f64),
    Null,
}

#[derive(Debug, Default, Clone, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StrategyTriggerRow {
    pub ts_code: String,
    pub trade_date: String,
    pub rule_id: String,
    pub rule_name: String,
    pub streak: i32,
    pub fields_json: String,
}

#[derive(Debug, Default)]
pub struct TriggerBatch {
    pub rows: Vec<StrategyTriggerRow>,
}

impl TriggerBatch {
    pub fn memory_bytes(&self) -> usize {
        self.rows.capacity() * std::mem::size_of::<StrategyTriggerRow>()
            + self
                .rows
                .iter()
                .map(|r| {
                    r.ts_code.capacity()
                        + r.trade_date.capacity()
                        + r.rule_id.capacity()
                        + r.rule_name.capacity()
                        + r.fields_json.capacity()
                })
                .sum::<usize>()
    }

    pub fn extend(&mut self, other: TriggerBatch) {
        self.rows.extend(other.rows);
    }
}

#[derive(Debug)]
pub enum TriggerWriteMessage {
    Begin { resume_key: String, resume: bool },
    Finish,
    StrategySnapshot(String),
    ComputedTradeDates(Vec<String>),
    Batch(TriggerBatch),
    BudgetedBatch(TriggerBatch, Arc<crate::resource::BytePermit>),
    Abort(String),
}

#[derive(Debug, Default, Clone)]
pub struct TriggerWriteProfile {
    pub total_ms: u64,
    pub delete_range_ms: u64,
    pub receive_and_append_batches_ms: u64,
    pub checkpoint_ms: u64,
    pub commit_ms: u64,
    pub batch_count: usize,
    pub written_rows: usize,
}
