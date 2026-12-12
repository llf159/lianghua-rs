import {
  HashRouter,
  Navigate,
  Route,
  Routes,
  useLocation,
} from "react-router-dom";
import type { Location } from "react-router-dom";
import { lazy, Suspense, useEffect, useState } from "react";
import PageDesktop from "./PageDesktop.tsx";
import { ensureManagedSourcePath } from "./apis/managedSource";
import { checkWatchlistCloudAtStartup } from "./apis/cloudSync";
import "./App.css";

const pages = {
  AllMarketMonitor: lazy(() => import("./pages/desktop/AllMarketMonitorPage")),
  ConceptStockPick: lazy(() => import("./pages/desktop/ConceptStockPickPage")),
  DataImport: lazy(() => import("./pages/desktop/DataImportPage")),
  DataViewer: lazy(() => import("./pages/desktop/DataViewerPage")),
  DetailsLinked: lazy(() => import("./pages/desktop/DetailsLinkedPage")),
  DetailsLinkedOverlay: lazy(
    () => import("./shared/DetailsLinkedOverlayRoute"),
  ),
  DownloadCompute: lazy(() => import("./pages/desktop/DownloadComputePage")),
  ExpressionStockPick: lazy(
    () => import("./pages/desktop/ExpressionStockPickPage"),
  ),
  MarketAnalysis: lazy(() => import("./pages/desktop/MarketAnalysisPage")),
  MarketIndicators: lazy(() => import("./pages/desktop/MarketIndicatorsPage")),
  OverviewSimilarityRanking: lazy(
    () => import("./pages/desktop/OverviewSimilarityRankingPage"),
  ),
  RankingOverview: lazy(() => import("./pages/desktop/RankingOverviewPage")),
  ResearchChip: lazy(() => import("./pages/desktop/ResearchChipPage")),
  Settings: lazy(() => import("./pages/desktop/SettingsPage")),
  StockPick: lazy(() => import("./pages/desktop/StockPickPage")),
  StrategyManage: lazy(() => import("./pages/desktop/StrategyManagePage")),
  StrategyRulesManage: lazy(
    () => import("./pages/desktop/StrategyRulesManagePage"),
  ),
  StrategyTriggers: lazy(() => import("./pages/desktop/StrategyTriggersPage")),
  StrategyTriggerSimilarity: lazy(
    () => import("./pages/desktop/StrategyTriggerSimilarityPage"),
  ),
  WatchObserve: lazy(() => import("./pages/desktop/WatchObservePage")),
};

type BackgroundLocationState = {
  backgroundLocation?: Location;
};

function LegacyDetailsRedirect() {
  const location = useLocation();
  return (
    <Navigate
      to={`/details-linked${location.search}`}
      replace
      state={location.state}
    />
  );
}

function AppRoutes() {
  const location = useLocation();
  const [sourcePathReady, setSourcePathReady] = useState(false);

  useEffect(() => {
    let cancelled = false;
    void ensureManagedSourcePath()
      .then(() => {
        void checkWatchlistCloudAtStartup();
      })
      .catch((error) => console.error("解析数据仓库路径失败", error))
      .finally(() => {
        if (!cancelled) {
          setSourcePathReady(true);
        }
      });

    return () => {
      cancelled = true;
    };
  }, []);

  if (!sourcePathReady) {
    return <div>正在加载…</div>;
  }

  const locationState =
    location.state && typeof location.state === "object"
      ? (location.state as BackgroundLocationState)
      : null;
  const backgroundLocation = locationState?.backgroundLocation;

  return (
    <>
      <Suspense fallback={<div>正在加载页面…</div>}>
        <Routes location={backgroundLocation ?? location}>
          <Route path="/" element={<PageDesktop />}>
            <Route index element={<Navigate to="/watch-observe" replace />} />
            <Route path="watch-observe" element={<pages.WatchObserve />} />
            <Route path="overview" element={<pages.RankingOverview />}>
              <Route index element={<Navigate to="/overview/triggers" replace />} />
              <Route path="triggers" element={<pages.StrategyTriggers />} />
              <Route
                path="raw"
                element={<Navigate to="/overview/triggers" replace />}
              />
              <Route
                path="scene"
                element={<Navigate to="/overview/triggers" replace />}
              />
              <Route
                path="convolution"
                element={<pages.OverviewSimilarityRanking />}
              />
            </Route>
            <Route path="details" element={<LegacyDetailsRedirect />} />
            <Route path="details-linked" element={<pages.DetailsLinked />} />
            <Route
              path="data-import"
              element={<Navigate to="/raw-data/data-import" replace />}
            />
            <Route
              path="data-viewer"
              element={<Navigate to="/raw-data/data-viewer" replace />}
            />
            <Route
              path="data-download"
              element={<Navigate to="/raw-data/download-compute" replace />}
            />
            <Route path="stock-pick" element={<pages.StockPick />}>
              <Route
                index
                element={<Navigate to="/stock-pick/expression" replace />}
              />
              <Route
                path="expression"
                element={<pages.ExpressionStockPick />}
              />
              <Route path="concept" element={<pages.ConceptStockPick />} />
            </Route>
            <Route
              path="cyq-chen"
              element={<Navigate to="/research/chip" replace />}
            />
            <Route path="strategy">
              <Route
                index
                element={<Navigate to="/strategy/rules" replace />}
              />
              <Route
                path="manage"
                element={<Navigate to="/strategy/rules" replace />}
              />
              <Route
                path="rules"
                element={<pages.StrategyRulesManage />}
              />
              <Route
                path="chip-change"
                element={<pages.StrategyManage view="chip" />}
              />
              <Route
                path="market-indicators"
                element={<pages.MarketIndicators />}
              />
              <Route
                path="cyq-chen"
                element={<Navigate to="/research/chip" replace />}
              />
            </Route>
            <Route
              path="strategy-trigger-similarity"
              element={<pages.StrategyTriggerSimilarity />}
            />
            <Route path="settings" element={<pages.Settings />} />
            <Route path="raw-data">
              <Route
                index
                element={<Navigate to="/raw-data/data-import" replace />}
              />
              <Route path="data-import" element={<pages.DataImport />} />
              <Route path="data-viewer" element={<pages.DataViewer />} />
              <Route
                path="download-compute"
                element={<pages.DownloadCompute />}
              />
              <Route
                path="data-download"
                element={<Navigate to="/raw-data/download-compute" replace />}
              />
              <Route
                path="ranking-compute"
                element={<Navigate to="/raw-data/download-compute" replace />}
              />
              <Route
                path="strategy-manage"
                element={<Navigate to="/strategy/rules" replace />}
              />
            </Route>
            <Route
              path="intraday-monitor"
              element={<pages.AllMarketMonitor />}
            />
            <Route path="market-analysis" element={<pages.MarketAnalysis />} />
            <Route path="research">
              <Route index element={<Navigate to="/research/chip" replace />} />
              <Route path="chip" element={<pages.ResearchChip />} />
            </Route>
          </Route>
        </Routes>
      </Suspense>

      {backgroundLocation ? (
        <Suspense fallback={<div>正在加载详情页…</div>}>
          <Routes>
            <Route path="/details" element={<LegacyDetailsRedirect />} />
            <Route
              path="/details-linked"
              element={<pages.DetailsLinkedOverlay />}
            />
          </Routes>
        </Suspense>
      ) : null}
    </>
  );
}

export default function App() {
  return (
    <HashRouter>
      <AppRoutes />
    </HashRouter>
  );
}
