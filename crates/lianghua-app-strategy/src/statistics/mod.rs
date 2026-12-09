mod market;
mod market_activity;
mod market_state;
mod structure_cycle;
mod universe;

pub use market::{
    MarketAnalysisData, MarketAnalysisSnapshot, MarketContributionData, MarketContributorItem,
    MarketRankItem, get_market_analysis, get_market_contribution,
};
pub use market_state::{
    MARKET_PANEL_FILE_NAME, MarketPanelColumnConfig, MarketPanelConfig, MarketPanelConfigData,
    MarketPanelGroupConfig, MarketPanelMetricConfig, MarketPanelTagConfig, MarketStateColumn,
    MarketStateGroup, MarketStateMetric, MarketStatePanelData, MarketStateTag,
    get_market_panel_config, get_market_state_panel, reset_market_panel_config,
    save_market_panel_config, save_market_panel_config_structured,
};
pub use structure_cycle::{MarketStructureData, StructureEngine, get_market_structure};

#[cfg(test)]
pub(in crate::statistics) mod test_support {
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicUsize, Ordering};

    static COUNTER: AtomicUsize = AtomicUsize::new(0);

    pub(in crate::statistics) fn temp_source_dir() -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "lianghua-statistics-test-{}-{}",
            std::process::id(),
            COUNTER.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).expect("create temp dir");
        dir
    }
}
