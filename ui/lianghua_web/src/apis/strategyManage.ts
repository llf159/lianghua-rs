import { invoke } from "@tauri-apps/api/core";

export type StrategyManageRuleItem = {
  index: number;
  id?: string | null;
  name: string;
  enabled: boolean;
  tags: string[];
  explain: string;
  when: string;
  fields: Record<string, string>;
  progressHint?: string | null;
  intradayWatch?: string | null;
  intradayWatchHint?: string | null;
  similarityScore?: string | null;
  similarityScoreHint?: string | null;
  fiveDayScore?: string | null;
  fiveDayScoreHint?: string | null;
  sectorScore?: string | null;
  sectorScoreHint?: string | null;
  compositeWeights?: [number, number, number, number, number] | null;
  compositeHint?: string | null;
};

export type StrategyManageRuleDraft = {
  id?: string | null;
  name: string;
  enabled: boolean;
  tags: string[];
  explain: string;
  when: string;
  fields: Record<string, string>;
  progressHint?: string | null;
  intradayWatch?: string | null;
  intradayWatchHint?: string | null;
  similarityScore?: string | null;
  similarityScoreHint?: string | null;
  fiveDayScore?: string | null;
  fiveDayScoreHint?: string | null;
  sectorScore?: string | null;
  sectorScoreHint?: string | null;
  compositeWeights?: [number, number, number, number, number] | null;
  compositeHint?: string | null;
};

export type StrategyManagePageData = {
  rules: StrategyManageRuleItem[];
  rawToml: string;
};

export async function getStrategyManagePage(sourcePath: string) {
  return invoke<StrategyManagePageData>("get_strategy_manage_page", {
    sourcePath,
  });
}

export async function setStrategyManageRuleEnabled(
  sourcePath: string,
  name: string,
  enabled: boolean,
) {
  return invoke<StrategyManagePageData>("set_strategy_manage_rule_enabled", {
    sourcePath,
    name,
    enabled,
  });
}

export async function checkStrategyManageRuleDraft(
  sourcePath: string,
  draft: StrategyManageRuleDraft,
  originalName?: string,
) {
  return invoke<void>("check_strategy_manage_rule_draft", {
    sourcePath,
    originalName,
    draft,
  });
}

export async function createStrategyManageRule(
  sourcePath: string,
  draft: StrategyManageRuleDraft,
) {
  return invoke<StrategyManagePageData>("create_strategy_manage_rule", {
    sourcePath,
    draft,
  });
}

export async function updateStrategyManageRule(
  sourcePath: string,
  originalName: string,
  draft: StrategyManageRuleDraft,
) {
  return invoke<StrategyManagePageData>("update_strategy_manage_rule", {
    sourcePath,
    originalName,
    draft,
  });
}

export async function removeStrategyManageRules(
  sourcePath: string,
  names: string[],
) {
  return invoke<StrategyManagePageData>("remove_strategy_manage_rules", {
    sourcePath,
    names,
  });
}

export async function saveStrategyManageRawToml(
  sourcePath: string,
  rawToml: string,
) {
  return invoke<StrategyManagePageData>("save_strategy_manage_raw_toml", {
    sourcePath,
    rawToml,
  });
}
