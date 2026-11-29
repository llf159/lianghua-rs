import type { StrategyManageRuleItem } from "../apis/strategyManage";
import type { TrackDefinition } from "../apis/strategyTracking";

export type ResearchRuleDraft = {
  name: string;
  tracking?: TrackDefinition[];
  captureTexts?: Record<string, string>;
};

export function createResearchRuleDraft(rule?: StrategyManageRuleItem): ResearchRuleDraft {
  return { name: rule?.name ?? "", tracking: [], captureTexts: {} };
}
