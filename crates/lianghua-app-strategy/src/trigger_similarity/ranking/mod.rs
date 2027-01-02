mod cache;
mod page;
mod run;
pub(crate) mod samples;
mod store;
#[cfg(test)]
mod test_support;

pub use page::get_strategy_trigger_similarity_ranking_page;
pub use run::{
    recompute_strategy_trigger_similarity_samples, run_strategy_trigger_similarity_ranking,
    run_strategy_trigger_similarity_ranking_range,
};
pub use store::get_strategy_trigger_similarity_active_config;

use crate::trigger_similarity::*;

pub(super) use lianghua_data::data::SIMILARITY_ALGORITHM_VERSION as ALGORITHM_VERSION;
use serde::Deserialize;
use serde::Serialize;
use std::cell::RefCell;
use std::cmp::Ordering;
use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::sync::Mutex;
use std::sync::OnceLock;
use std::sync::atomic::AtomicUsize;
use std::time::Instant;
use std::time::SystemTime;
use std::time::UNIX_EPOCH;
pub(super) const SEMANTIC_DEFINITION_SIGNATURE_PREFIX: &str = "definitions-v2|";

pub(super) static RANKING_COMPUTE_LOCK: OnceLock<Mutex<()>> = OnceLock::new();
pub(super) static RANKING_PROGRESS: OnceLock<Mutex<Option<StrategyTriggerRankingProgress>>> =
    OnceLock::new();
pub(super) static RANKING_BATCH_CONTEXT: OnceLock<Mutex<Option<(usize, usize, String)>>> =
    OnceLock::new();

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct StrategyTriggerRankingProgress {
    pub phase: String,
    pub message: String,
    pub completed: usize,
    pub total: usize,
    pub started_at_epoch_seconds: i64,
    pub phase_started_at_epoch_seconds: i64,
    pub batch_current_day: usize,
    pub batch_total_days: usize,
    pub current_trade_date: Option<String>,
}

pub(super) fn set_ranking_batch_context(current_day: usize, total_days: usize, trade_date: &str) {
    *RANKING_BATCH_CONTEXT
        .get_or_init(|| Mutex::new(None))
        .lock()
        .expect("相似排行榜批次上下文锁被污染") =
        Some((current_day, total_days, trade_date.to_string()));
}

pub(super) fn clear_ranking_batch_context() {
    *RANKING_BATCH_CONTEXT
        .get_or_init(|| Mutex::new(None))
        .lock()
        .expect("相似排行榜批次上下文锁被污染") = None;
}

pub(super) fn set_ranking_progress(phase: &str, message: &str, completed: usize, total: usize) {
    let batch_ctx = RANKING_BATCH_CONTEXT
        .get_or_init(|| Mutex::new(None))
        .lock()
        .expect("相似排行榜批次上下文锁被污染")
        .clone();
    let (batch_current_day, batch_total_days, current_trade_date) = match batch_ctx {
        Some((curr, tot, date)) => (curr, tot, Some(date)),
        None => (1, 1, None),
    };
    let mut progress = RANKING_PROGRESS
        .get_or_init(|| Mutex::new(None))
        .lock()
        .expect("相似排行榜进度锁被污染");
    if progress.as_ref().is_some_and(|item| {
        item.phase == phase
            && item.total == total
            && item.batch_current_day == batch_current_day
            && completed < item.completed
    }) {
        return;
    }
    let now = now_epoch_seconds();
    let phase_changed = progress
        .as_ref()
        .is_none_or(|item| item.phase != phase || item.batch_current_day != batch_current_day);
    let started_at_epoch_seconds = progress
        .as_ref()
        .map(|item| item.started_at_epoch_seconds)
        .unwrap_or(now);
    let phase_started_at_epoch_seconds = progress
        .as_ref()
        .filter(|item| item.phase == phase && item.batch_current_day == batch_current_day)
        .map(|item| item.phase_started_at_epoch_seconds)
        .unwrap_or(now);
    *progress = Some(StrategyTriggerRankingProgress {
        phase: phase.to_string(),
        message: message.to_string(),
        completed,
        total,
        started_at_epoch_seconds,
        phase_started_at_epoch_seconds,
        batch_current_day,
        batch_total_days,
        current_trade_date,
    });
    drop(progress);
    if phase_changed {
        log::info!(
            "相似榜进入阶段 {phase} ({batch_current_day}/{batch_total_days}): {message}, completed={completed}, total={total}"
        );
    }
}

pub fn get_strategy_trigger_similarity_ranking_progress() -> Option<StrategyTriggerRankingProgress>
{
    RANKING_PROGRESS
        .get_or_init(|| Mutex::new(None))
        .lock()
        .expect("相似排行榜进度锁被污染")
        .clone()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StrategyTriggerRankingMatch {
    pub ts_code: String,
    pub name: Option<String>,
    pub candidate_start_trade_date: String,
    pub candidate_end_trade_date: String,
    pub outcome_start_trade_date: String,
    pub outcome_end_trade_date: String,
    pub template_class: i8,
    pub similarity_score: f64,
    pub forward_excess_return_pct: Option<f64>,
    pub mfe_pct: f64,
    #[serde(default)]
    pub peak_close_return_pct: Option<f64>,
    pub mae_pct: f64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RankingDiagnostics {
    pub status: String,
    pub background_similarity_p90: Option<f64>,
    pub similarity_lift: Option<f64>,
    pub excess_return_std_pct: Option<f64>,
    pub outcome_period_count: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StrategyTriggerRankingRow {
    pub rank: Option<usize>,
    #[serde(default)]
    pub defense_rank: Option<usize>,
    pub ts_code: String,
    pub name: Option<String>,
    pub industry: Option<String>,
    pub concept: Option<String>,
    #[serde(default)]
    pub core_concept: Option<String>,
    pub board: Option<String>,
    pub original_score: Option<f64>,
    pub original_rank: Option<i64>,
    #[serde(default)]
    pub recent_triggers_3d: Vec<String>,
    pub ranking_score: Option<f64>,
    #[serde(default)]
    pub defense_score: Option<f64>,
    /// Pure objective shrunk board-MV excess return: weighted board-mv residual * n_eff / (n_eff + 12).
    pub prediction_signal: Option<f64>,
    /// Empirical-Bayes shrunk tail-crash rate P(MAE <= -8%) in percent (lower is safer).
    #[serde(default)]
    pub defense_signal: Option<f64>,
    pub confidence: f64,
    pub sample_count: usize,
    pub effective_sample_count: f64,
    pub expected_return_pct: Option<f64>,
    pub expected_excess_return_pct: Option<f64>,
    #[serde(default)]
    pub expected_board_mv_excess_pct: Option<f64>,
    pub shrunk_excess_return_pct: Option<f64>,
    pub excess_positive_rate: Option<f64>,
    pub expected_mfe_pct: Option<f64>,
    #[serde(default)]
    pub expected_peak_close_pct: Option<f64>,
    pub expected_mae_pct: Option<f64>,
    #[serde(default)]
    pub expected_dd8_rate: Option<f64>,
    #[serde(default)]
    pub expected_s15_rate: Option<f64>,
    pub average_similarity: Option<f64>,
    pub best_similarity: Option<f64>,
    pub trigger_count: usize,
    pub total_mv_yi: Option<f64>,
    pub top_matches: Vec<StrategyTriggerRankingMatch>,
    #[serde(default)]
    pub diagnostics: RankingDiagnostics,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StrategyTriggerRankingTiming {
    pub label: String,
    pub elapsed_ms: u64,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct StrategyTriggerSimilarityActiveConfig {
    pub algorithm_version: String,
    pub window_trade_days: usize,
    pub pool_segments: usize,
    pub outcome_trade_days: usize,
    pub sample_gap_trade_days: usize,
    pub benchmark_index_code: String,
}

#[derive(Debug, Clone)]
pub(super) struct ActiveConfigRecord {
    config: StrategyTriggerSimilarityActiveConfig,
    config_key: String,
    scope_signature: String,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct StrategyTriggerRankingPageData {
    pub available_trade_dates: Vec<String>,
    pub resolved_trade_date: String,
    pub historical_cutoff_date: String,
    pub window_trade_days: usize,
    pub pool_segments: usize,
    pub outcome_trade_days: usize,
    pub benchmark_index_code: String,
    pub algorithm_version: String,
    pub data_signature: String,
    pub generated_at_epoch_seconds: Option<i64>,
    pub is_fresh: bool,
    pub input_signature_verified: bool,
    pub stale_reason: Option<String>,
    pub universe_count: usize,
    pub ranked_count: usize,
    pub candidate_universe_count: usize,
    pub candidate_anchor_count: usize,
    pub evaluated_anchor_count: usize,
    pub elapsed_ms: Option<u64>,
    pub timings: Vec<StrategyTriggerRankingTiming>,
    pub items: Vec<StrategyTriggerRankingRow>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct StrategyTriggerRankingBatchResult {
    pub start_date: String,
    pub end_date: String,
    pub first_computed_date: String,
    pub last_computed_date: String,
    pub computed_days: usize,
    pub skipped_early_days: usize,
    pub last_universe_count: usize,
    pub last_ranked_count: usize,
    pub last_evaluated_anchor_count: usize,
    pub elapsed_ms: u64,
    pub warnings: Vec<String>,
}

#[derive(Debug, Clone)]
pub(super) struct RankingFingerprint {
    price_volume: ChannelFingerprint,
    indicators: ChannelFingerprint,
}

#[derive(Debug, Clone)]
pub(super) struct RankingSample {
    anchor: Anchor,
    fingerprint: RankingFingerprint,
    outcome: Option<Outcome>,
    total_score: Option<f64>,
    original_rank: Option<i64>,
    template_class: i8,
}

#[derive(Debug, Clone, Copy)]
pub(super) struct ScoredCandidate {
    score: f64,
    candidate_index: usize,
}

#[derive(Debug, Default, Clone, Copy)]
pub(super) struct RankingPruneStats {
    price_evaluated: usize,
    price_pruned: usize,
    indicator_evaluated: usize,
    scored: usize,
}

#[derive(Default)]
pub(super) struct RankingPruneCounters {
    price_evaluated: AtomicUsize,
    price_pruned: AtomicUsize,
    indicator_evaluated: AtomicUsize,
    scored: AtomicUsize,
}

#[derive(Default)]
pub(super) struct RankingTargetScratch {
    heap: BinaryHeap<Reverse<ScoredCandidate>>,
    prune_stats: RankingPruneStats,
}

impl RankingTargetScratch {
    fn prepare(&mut self, candidate_limit: usize) {
        self.prune_stats = RankingPruneStats::default();
        self.heap.clear();
        let required_capacity = candidate_limit + 1;
        if self.heap.capacity() < required_capacity {
            self.heap.reserve(required_capacity);
        }
    }
}

thread_local! {
    static RANKING_TARGET_SCRATCH: RefCell<RankingTargetScratch> =
        RefCell::new(RankingTargetScratch::default());
}

impl PartialEq for ScoredCandidate {
    fn eq(&self, other: &Self) -> bool {
        self.score.total_cmp(&other.score) == Ordering::Equal
            && self.candidate_index == other.candidate_index
    }
}

impl Eq for ScoredCandidate {}

impl PartialOrd for ScoredCandidate {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for ScoredCandidate {
    fn cmp(&self, other: &Self) -> Ordering {
        self.score
            .total_cmp(&other.score)
            .then_with(|| self.candidate_index.cmp(&other.candidate_index))
    }
}

pub(super) fn push_top_candidate(
    heap: &mut BinaryHeap<Reverse<ScoredCandidate>>,
    scored: ScoredCandidate,
    limit: usize,
) {
    if heap.len() < limit {
        heap.push(Reverse(scored));
    } else if heap.peek().is_some_and(|minimum| scored > minimum.0) {
        heap.pop();
        heap.push(Reverse(scored));
    }
}

pub(super) fn can_prune_exact_candidate(upper_bound: f64, cutoff: Option<f64>) -> bool {
    cutoff.is_some_and(|minimum| upper_bound + EPS < minimum)
}

#[derive(Debug, Clone)]
pub(super) struct RankingMeta {
    data_signature: String,
    generated_at_epoch_seconds: i64,
    historical_cutoff_date: String,
    universe_count: usize,
    ranked_count: usize,
    candidate_universe_count: usize,
    candidate_anchor_count: usize,
    evaluated_anchor_count: usize,
    elapsed_ms: u64,
    timings: Vec<StrategyTriggerRankingTiming>,
}

pub(super) fn elapsed_ms(started: Instant) -> u64 {
    started.elapsed().as_millis().min(u128::from(u64::MAX)) as u64
}

pub(super) fn now_epoch_seconds() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
        .min(i64::MAX as u64) as i64
}

#[cfg(test)]
mod tests {
    #[test]
    fn ranking_progress_preserves_phase_time_and_rejects_stale_counts() {
        let _compute = crate::trigger_similarity::ranking::RANKING_COMPUTE_LOCK
            .get_or_init(|| std::sync::Mutex::new(()))
            .lock()
            .unwrap();
        *crate::trigger_similarity::ranking::RANKING_PROGRESS
            .get_or_init(|| std::sync::Mutex::new(None))
            .lock()
            .unwrap() = Some(
            crate::trigger_similarity::ranking::StrategyTriggerRankingProgress {
                phase: "ranking".into(),
                message: "精排".into(),
                completed: 32,
                total: 64,
                started_at_epoch_seconds: 1,
                phase_started_at_epoch_seconds: 2,
                batch_current_day: 1,
                batch_total_days: 1,
                current_trade_date: None,
            },
        );
        crate::trigger_similarity::ranking::set_ranking_progress("ranking", "精排", 16, 64);
        let progress =
            crate::trigger_similarity::ranking::get_strategy_trigger_similarity_ranking_progress()
                .unwrap();
        assert_eq!(progress.completed, 32);
        assert_eq!(progress.phase_started_at_epoch_seconds, 2);
        crate::trigger_similarity::ranking::set_ranking_progress("ranking", "精排", 64, 64);
        let progress =
            crate::trigger_similarity::ranking::get_strategy_trigger_similarity_ranking_progress()
                .unwrap();
        assert_eq!(progress.completed, 64);
        assert_eq!(progress.phase_started_at_epoch_seconds, 2);
        crate::trigger_similarity::ranking::set_ranking_progress("write", "写库", 0, 0);
        let progress =
            crate::trigger_similarity::ranking::get_strategy_trigger_similarity_ranking_progress()
                .unwrap();
        assert_eq!(progress.phase, "write");
        assert_eq!(progress.completed, 0);
        assert_eq!(progress.started_at_epoch_seconds, 1);
        assert!(progress.phase_started_at_epoch_seconds > 2);
        *crate::trigger_similarity::ranking::RANKING_PROGRESS
            .get()
            .unwrap()
            .lock()
            .unwrap() = None;
    }
}
