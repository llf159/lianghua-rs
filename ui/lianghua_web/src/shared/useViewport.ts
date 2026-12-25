import { useSyncExternalStore } from "react";

export const MOBILE_MAX_WIDTH = 767;
export const TABLET_MAX_WIDTH = 1199;

const MOBILE_QUERY = `(max-width: ${MOBILE_MAX_WIDTH}px)`;
const TABLET_QUERY = `(min-width: ${MOBILE_MAX_WIDTH + 1}px) and (max-width: ${TABLET_MAX_WIDTH}px)`;

function subscribeMediaQuery(query: string, callback: () => void) {
  if (typeof window === "undefined" || typeof window.matchMedia !== "function") {
    return () => {};
  }
  const mql = window.matchMedia(query);
  mql.addEventListener("change", callback);
  return () => mql.removeEventListener("change", callback);
}

function getMediaSnapshot(query: string) {
  if (typeof window === "undefined" || typeof window.matchMedia !== "function") {
    return false;
  }
  return window.matchMedia(query).matches;
}

export function useIsMobile(): boolean {
  return useSyncExternalStore(
    (cb) => subscribeMediaQuery(MOBILE_QUERY, cb),
    () => getMediaSnapshot(MOBILE_QUERY),
    () => false,
  );
}

export function useIsTablet(): boolean {
  return useSyncExternalStore(
    (cb) => subscribeMediaQuery(TABLET_QUERY, cb),
    () => getMediaSnapshot(TABLET_QUERY),
    () => false,
  );
}

export function useViewport() {
  const isMobile = useIsMobile();
  const isTablet = useIsTablet();
  return {
    isMobile,
    isTablet,
    isDesktop: !isMobile && !isTablet,
  };
}
