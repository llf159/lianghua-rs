import { type ReactNode } from "react";
import { Link, useLocation } from "react-router-dom";
import { buildLinkedDetailsPath, type DetailsRouteInput } from "./detailsRoute";
import type {
  DetailsEvidenceSelection,
  DetailsNavigationItem,
  DetailsLinkLocationState,
  DetailsStrategyCompareSnapshot,
} from "./detailsLinkState";

type DetailsLinkProps = DetailsRouteInput & {
  children: ReactNode;
  className?: string;
  title?: string;
  navigationItems?: DetailsNavigationItem[];
  evidenceSelection?: DetailsEvidenceSelection;
  evidenceNavigationItems?: DetailsNavigationItem[];
  strategyCompareSnapshot?: DetailsStrategyCompareSnapshot | null;
};

export default function DetailsLink({
  tsCode,
  tradeDate,
  intervalStartTradeDate,
  intervalEndTradeDate,
  sourcePath,
  autoIntraday,
  autoRealtime,
  children,
  className,
  title,
  navigationItems,
  evidenceSelection,
  evidenceNavigationItems,
  strategyCompareSnapshot,
}: DetailsLinkProps) {
  const location = useLocation();
  const backgroundLocation =
    location.state &&
    typeof location.state === "object" &&
    "backgroundLocation" in location.state &&
    location.state.backgroundLocation
      ? location.state.backgroundLocation
      : location;

  return (
    <Link
      className={className}
      preventScrollReset
      title={title}
      to={buildLinkedDetailsPath({
        tsCode,
        tradeDate,
        intervalStartTradeDate,
        intervalEndTradeDate,
        sourcePath,
        autoIntraday,
        autoRealtime,
      })}
      state={
        {
          backgroundLocation,
          navigationItems,
          evidenceSelection,
          evidenceNavigationItems,
          strategyCompareSnapshot,
        } satisfies DetailsLinkLocationState
      }
    >
      {children}
    </Link>
  );
}
