import { invoke } from "@tauri-apps/api/core";

export type TriggerFieldValue = boolean | number | null;

export type TriggerRuleMeta = {
  ruleId: string;
  ruleName: string;
  tags: string[];
  fieldKeys: string[];
  hitCount: number;
};

export type StrategyTriggerViewRow = {
  tsCode: string;
  tradeDate: string;
  ruleId: string;
  ruleName: string;
  tags: string[];
  streak: number;
  fields: Record<string, TriggerFieldValue>;
  sameDayHitCount: number;
  sameDayRules: string[];
  recentRules?: string[];
  name: string;
  board: string;
  totalMvYi?: number | null;
  industry?: string;
  concept: string;
  coreConcept?: string;
  cyqQ?: number | null;
  cyqG?: number | null;
  cyqU?: number | null;
};

export type StrategyTriggerOverviewPageData = {
  rows: StrategyTriggerViewRow[];
  rulesMeta: TriggerRuleMeta[];
  fieldKeys: string[];
  tradeDateOptions: string[];
  resolvedTradeDate?: string | null;
};

export type StrategyTriggerOverviewQuery = {
  sourcePath: string;
  tradeDate?: string;
  boards?: string[];
  excludeStBoard?: boolean;
  totalMvMin?: number;
  totalMvMax?: number;
};

export async function getTriggerTradeDateOptions(sourcePath: string) {
  return invoke<string[]>("get_trigger_trade_date_options", { sourcePath });
}

export async function getStrategyTriggerOverviewPage(
  query: StrategyTriggerOverviewQuery,
) {
  return invoke<StrategyTriggerOverviewPageData>(
    "get_strategy_trigger_overview_page",
    query,
  );
}
