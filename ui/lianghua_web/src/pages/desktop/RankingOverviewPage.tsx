import { NavLink, Outlet } from "react-router-dom";
import { useIsMobile } from "../../shared/useViewport";

export default function RankingOverviewPage() {
  const isMobile = useIsMobile();

  return (
    <div className="overview-page">
      {isMobile ? (
        <div className="overview-mobile-subtabs" role="tablist" aria-label="信号总览切换">
          <NavLink
            to="/overview/triggers"
            className={({ isActive }) =>
              isActive ? "overview-mobile-subtab is-active" : "overview-mobile-subtab"
            }
          >
            策略触发
          </NavLink>
          <NavLink
            to="/overview/convolution"
            className={({ isActive }) =>
              isActive ? "overview-mobile-subtab is-active" : "overview-mobile-subtab"
            }
          >
            走势相似排名
          </NavLink>
        </div>
      ) : null}
      <Outlet />
    </div>
  );
}
