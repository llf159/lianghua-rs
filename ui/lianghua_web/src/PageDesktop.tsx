import { NavLink, Outlet, useLocation } from "react-router-dom";
import { useEffect, useLayoutEffect, useRef, useState } from "react";
import GlobalStockSearch from "./shared/GlobalStockSearch";
import { useIsMobile } from "./shared/useViewport";
import "./Desktop.css";

const overviewSubRoutes = [
  { path: "/overview/triggers", label: "策略触发" },
  { path: "/overview/convolution", label: "走势相似排名" },
];

const strategySubRoutes = [
  { path: "/strategy/rules", label: "机会策略" },
  { path: "/strategy/chip-change", label: "筹码策略" },
  { path: "/strategy/market-indicators", label: "市场指标" },
];

const researchSubRoutes = [{ path: "/research/chip", label: "筹码研究" }];

const stockPickSubRoutes = [
  { path: "/stock-pick/expression", label: "表达式选股" },
  { path: "/stock-pick/concept", label: "基础信息选股" },
];

const rawDataSubRoutes = [
  { path: "/raw-data/data-import", label: "管理" },
  { path: "/raw-data/data-viewer", label: "查看" },
  { path: "/raw-data/download-compute", label: "下载/计算" },
];

function getRouteTitle(pathname: string): string {
  if (pathname.startsWith("/watch-observe")) return "自选观察";
  if (pathname.startsWith("/watch-sync")) return "手表看盘";
  if (pathname.startsWith("/intraday-monitor")) return "实时监控";
  if (pathname.startsWith("/overview/triggers")) return "策略触发";
  if (pathname.startsWith("/overview/convolution")) return "走势相似排名";
  if (pathname.startsWith("/overview")) return "信号总览";
  if (pathname.startsWith("/market-analysis")) return "市场分析";
  if (pathname.startsWith("/details")) return "个股详情";
  if (pathname.startsWith("/stock-pick/expression")) return "表达式选股";
  if (pathname.startsWith("/stock-pick/concept")) return "基础信息选股";
  if (pathname.startsWith("/strategy/rules")) return "机会策略";
  if (pathname.startsWith("/strategy/chip-change")) return "筹码策略";
  if (pathname.startsWith("/strategy/market-indicators")) return "市场指标";
  if (pathname.startsWith("/strategy-trigger-similarity")) return "综合相似分析";
  if (pathname.startsWith("/research/chip")) return "筹码研究";
  if (pathname.startsWith("/raw-data/data-import")) return "数据管理";
  if (pathname.startsWith("/raw-data/data-viewer")) return "数据查看";
  if (pathname.startsWith("/raw-data/download-compute")) return "下载与计算";
  if (pathname.startsWith("/settings")) return "设置";
  return "明元量化";
}

export default function PageDesktop() {
  const location = useLocation();
  const isMobile = useIsMobile();
  const [isCollapsed, setIsCollapsed] = useState(false);
  const [isMobileDrawerOpen, setIsMobileDrawerOpen] = useState(false);
  const [isOverviewOpen, setIsOverviewOpen] = useState(true);
  const [isStockPickOpen, setIsStockPickOpen] = useState(true);
  const [isResearchOpen, setIsResearchOpen] = useState(true);
  const [isRawDataOpen, setIsRawDataOpen] = useState(true);
  const [isStrategyOpen, setIsStrategyOpen] = useState(true);
  const contentRef = useRef<HTMLElement | null>(null);
  const scrollPositionsRef = useRef(
    new Map<string, { top: number; left: number }>(),
  );

  const isOverviewActive = location.pathname.startsWith("/overview");
  const isResearchActive = location.pathname.startsWith("/research");
  const isStockPickActive = location.pathname.startsWith("/stock-pick");
  const isRawDataActive = location.pathname.startsWith("/raw-data");
  const isStrategyActive = location.pathname.startsWith("/strategy");

  useEffect(() => {
    setIsMobileDrawerOpen(false);
  }, [location.pathname]);

  useLayoutEffect(() => {
    contentRef.current?.scrollTo({
      top: 0,
      left: 0,
      ...scrollPositionsRef.current.get(location.pathname),
      behavior: "instant",
    });
  }, [location.pathname]);

  const closeDrawer = () => setIsMobileDrawerOpen(false);

  const navContent = (
    <nav className="menu-wrap">
      <div className="menu-section-label">日常看盘</div>

      <NavLink
        to="/watch-observe"
        onClick={closeDrawer}
        className={({ isActive }) =>
          isActive ? "menu-item active" : "menu-item"
        }
      >
        自选观察
      </NavLink>

      <NavLink
        to="/intraday-monitor"
        onClick={closeDrawer}
        className={({ isActive }) =>
          isActive ? "menu-item active" : "menu-item"
        }
      >
        实时监控
      </NavLink>

      <div className="menu-group">
        <button
          className={
            isOverviewActive
              ? "menu-item menu-group-toggle active"
              : "menu-item menu-group-toggle"
          }
          type="button"
          onClick={() => setIsOverviewOpen((value) => !value)}
        >
          <span>信号总览</span>
          <span className="menu-chevron">{isOverviewOpen ? "▾" : "▸"}</span>
        </button>

        {isOverviewOpen ? (
          <div className="submenu-wrap">
            {overviewSubRoutes.map((menuItem) => (
              <NavLink
                key={menuItem.path}
                to={menuItem.path}
                onClick={closeDrawer}
                className={({ isActive }) =>
                  isActive ? "submenu-item active" : "submenu-item"
                }
              >
                {menuItem.label}
              </NavLink>
            ))}
          </div>
        ) : null}
      </div>

      <NavLink
        to="/market-analysis"
        onClick={closeDrawer}
        className={({ isActive }) =>
          isActive ? "menu-item active" : "menu-item"
        }
      >
        市场分析
      </NavLink>

      <NavLink
        to="/watch-sync"
        onClick={closeDrawer}
        className={({ isActive }) =>
          isActive ? "menu-item active" : "menu-item"
        }
      >
        GT5 手表看盘
      </NavLink>

      <div className="menu-section-label">选股与研究</div>

      <div className="menu-group">
        <button
          className={
            isStockPickActive
              ? "menu-item menu-group-toggle active"
              : "menu-item menu-group-toggle"
          }
          type="button"
          onClick={() => setIsStockPickOpen((value) => !value)}
        >
          <span>选股</span>
          <span className="menu-chevron">{isStockPickOpen ? "▾" : "▸"}</span>
        </button>

        {isStockPickOpen ? (
          <div className="submenu-wrap">
            {stockPickSubRoutes.map((menuItem) => (
              <NavLink
                key={menuItem.path}
                to={menuItem.path}
                onClick={closeDrawer}
                className={({ isActive }) =>
                  isActive ? "submenu-item active" : "submenu-item"
                }
              >
                {menuItem.label}
              </NavLink>
            ))}
          </div>
        ) : null}
      </div>

      <NavLink
        to="/strategy-trigger-similarity"
        onClick={closeDrawer}
        className={({ isActive }) =>
          isActive ? "menu-item active" : "menu-item"
        }
      >
        综合相似走势分析
      </NavLink>

      <div className="menu-group">
        <button
          className={
            isResearchActive
              ? "menu-item menu-group-toggle active"
              : "menu-item menu-group-toggle"
          }
          type="button"
          onClick={() => setIsResearchOpen((value) => !value)}
        >
          <span>量化研究</span>
          <span className="menu-chevron">{isResearchOpen ? "▾" : "▸"}</span>
        </button>

        {isResearchOpen ? (
          <div className="submenu-wrap">
            {researchSubRoutes.map((menuItem) => (
              <NavLink
                key={menuItem.path}
                to={menuItem.path}
                onClick={closeDrawer}
                className={({ isActive }) =>
                  isActive ? "submenu-item active" : "submenu-item"
                }
              >
                {menuItem.label}
              </NavLink>
            ))}
          </div>
        ) : null}
      </div>

      <div className="menu-section-label">策略与数据</div>

      <div className="menu-group">
        <button
          className={
            isStrategyActive
              ? "menu-item menu-group-toggle active"
              : "menu-item menu-group-toggle"
          }
          type="button"
          onClick={() => setIsStrategyOpen((value) => !value)}
        >
          <span>策略管理</span>
          <span className="menu-chevron">{isStrategyOpen ? "▾" : "▸"}</span>
        </button>

        {isStrategyOpen ? (
          <div className="submenu-wrap">
            {strategySubRoutes.map((menuItem) => (
              <NavLink
                key={menuItem.path}
                to={menuItem.path}
                onClick={closeDrawer}
                className={({ isActive }) =>
                  isActive ? "submenu-item active" : "submenu-item"
                }
              >
                {menuItem.label}
              </NavLink>
            ))}
          </div>
        ) : null}
      </div>

      <div className="menu-group">
        <button
          className={
            isRawDataActive
              ? "menu-item menu-group-toggle active"
              : "menu-item menu-group-toggle"
          }
          type="button"
          onClick={() => setIsRawDataOpen((value) => !value)}
        >
          <span>原数据管理</span>
          <span className="menu-chevron">{isRawDataOpen ? "▾" : "▸"}</span>
        </button>

        {isRawDataOpen ? (
          <div className="submenu-wrap">
            {rawDataSubRoutes.map((menuItem) => (
              <NavLink
                key={menuItem.path}
                to={menuItem.path}
                onClick={closeDrawer}
                className={({ isActive }) =>
                  isActive ? "submenu-item active" : "submenu-item"
                }
              >
                {menuItem.label}
              </NavLink>
            ))}
          </div>
        ) : null}
      </div>

      <NavLink
        to="/settings"
        onClick={closeDrawer}
        className={({ isActive }) =>
          isActive ? "menu-item active" : "menu-item"
        }
      >
        设置
      </NavLink>
    </nav>
  );

  if (isMobile) {
    return (
      <div className="app-shell app-shell-mobile">
        <header className="mobile-topbar">
          <button
            className="mobile-topbar-menu-btn"
            type="button"
            aria-label="打开导航菜单"
            aria-expanded={isMobileDrawerOpen}
            onClick={() => setIsMobileDrawerOpen((v) => !v)}
          >
            <svg viewBox="0 0 24 24" width="20" height="20" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round">
              <path d="M4 6h16M4 12h16M4 18h16" />
            </svg>
          </button>

          <div className="mobile-topbar-title">{getRouteTitle(location.pathname)}</div>

          <div className="mobile-topbar-actions">
            <GlobalStockSearch
              inline
              inlineLabel={
                <svg
                  viewBox="0 0 24 24"
                  width="18"
                  height="18"
                  fill="none"
                  stroke="currentColor"
                  strokeWidth="2.1"
                  strokeLinecap="round"
                  strokeLinejoin="round"
                  aria-hidden="true"
                >
                  <circle cx="11" cy="11" r="7" />
                  <path d="m20 20-3.5-3.5" />
                </svg>
              }
            />
          </div>
        </header>

        <main
          className="content content-mobile"
          ref={contentRef}
          onScroll={(event) => {
            scrollPositionsRef.current.set(location.pathname, {
              top: event.currentTarget.scrollTop,
              left: event.currentTarget.scrollLeft,
            });
          }}
        >
          <Outlet />
        </main>

        <nav className="mobile-tabbar" aria-label="主导航">
          <NavLink
            to="/watch-observe"
            className={({ isActive }) =>
              isActive ? "mobile-tab-item active" : "mobile-tab-item"
            }
          >
            <svg viewBox="0 0 24 24" width="20" height="20" fill="none" stroke="currentColor" strokeWidth="1.9" strokeLinecap="round" strokeLinejoin="round">
              <polygon points="12 2 15.09 8.26 22 9.27 17 14.14 18.18 21.02 12 17.77 5.82 21.02 7 14.14 2 9.27 8.91 8.26 12 2" />
            </svg>
            <span>自选</span>
          </NavLink>

          <NavLink
            to="/intraday-monitor"
            className={({ isActive }) =>
              isActive ? "mobile-tab-item active" : "mobile-tab-item"
            }
          >
            <svg viewBox="0 0 24 24" width="20" height="20" fill="none" stroke="currentColor" strokeWidth="1.9" strokeLinecap="round" strokeLinejoin="round">
              <polyline points="22 12 18 12 15 21 9 3 6 12 2 12" />
            </svg>
            <span>监控</span>
          </NavLink>

          <NavLink
            to="/overview/triggers"
            className={() =>
              isOverviewActive ? "mobile-tab-item active" : "mobile-tab-item"
            }
          >
            <svg viewBox="0 0 24 24" width="20" height="20" fill="none" stroke="currentColor" strokeWidth="1.9" strokeLinecap="round" strokeLinejoin="round">
              <path d="M13 2L3 14h9l-1 8 10-12h-9l1-8z" />
            </svg>
            <span>信号</span>
          </NavLink>

          <NavLink
            to="/market-analysis"
            className={({ isActive }) =>
              isActive ? "mobile-tab-item active" : "mobile-tab-item"
            }
          >
            <svg viewBox="0 0 24 24" width="20" height="20" fill="none" stroke="currentColor" strokeWidth="1.9" strokeLinecap="round" strokeLinejoin="round">
              <line x1="18" y1="20" x2="18" y2="10" />
              <line x1="12" y1="20" x2="12" y2="4" />
              <line x1="6" y1="20" x2="6" y2="14" />
            </svg>
            <span>市场</span>
          </NavLink>

          <NavLink
            to="/watch-sync"
            className={({ isActive }) =>
              isActive ? "mobile-tab-item active" : "mobile-tab-item"
            }
          >
            <svg viewBox="0 0 24 24" width="20" height="20" fill="none" stroke="currentColor" strokeWidth="1.9" strokeLinecap="round" strokeLinejoin="round">
              <rect x="6" y="6" width="12" height="12" rx="3" />
              <path d="M9 6V3h6v3M9 18v3h6v-3" />
            </svg>
            <span>手表</span>
          </NavLink>

          <NavLink
            to="/raw-data/download-compute"
            className={({ isActive }) =>
              isActive ? "mobile-tab-item active" : "mobile-tab-item"
            }
          >
            <svg viewBox="0 0 24 24" width="20" height="20" fill="none" stroke="currentColor" strokeWidth="1.9" strokeLinecap="round" strokeLinejoin="round">
              <path d="M21 15v4a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2v-4" />
              <polyline points="7 10 12 15 17 10" />
              <line x1="12" y1="15" x2="12" y2="3" />
            </svg>
            <span>下载</span>
          </NavLink>
        </nav>

        {isMobileDrawerOpen ? (
          <div className="mobile-drawer-backdrop" onClick={closeDrawer}>
            <aside
              className="mobile-drawer"
              onClick={(event) => event.stopPropagation()}
            >
              <div className="mobile-drawer-header">
                <div className="brand">明元量化</div>
                <button
                  type="button"
                  className="mobile-drawer-close"
                  aria-label="关闭导航菜单"
                  onClick={closeDrawer}
                >
                  ✕
                </button>
              </div>
              {navContent}
            </aside>
          </div>
        ) : null}
      </div>
    );
  }

  return (
    <div className={isCollapsed ? "desktop-shell collapsed" : "desktop-shell"}>
      <button
        className="sidebar-toggle"
        type="button"
        aria-label={isCollapsed ? "展开导航" : "收起导航"}
        aria-expanded={!isCollapsed}
        onClick={() => setIsCollapsed((value) => !value)}
      >
        {isCollapsed ? "☰" : "✕"}
      </button>
      <aside className="sidebar" inert={isCollapsed}>
        <div className="brand">明元量化</div>
        {navContent}
      </aside>

      <main
        className="content"
        ref={contentRef}
        onScroll={(event) => {
          scrollPositionsRef.current.set(location.pathname, {
            top: event.currentTarget.scrollTop,
            left: event.currentTarget.scrollLeft,
          });
        }}
      >
        <Outlet />
      </main>
      <GlobalStockSearch />
    </div>
  );
}
