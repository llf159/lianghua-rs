import { invoke } from "@tauri-apps/api/core";
import type { CyqChenStrategyDraft } from "./cyqChen";

export type ResearchPeriod = {
  id: string;
  name: string;
  startDate: string;
  endDate: string;
};

export type ResearchObjectiveConfig = {
  horizon: number;
  bigLossPct: number;
  surgeWindow: number;
  surgePct: number;
  continuousPush: boolean;
  benchmark: "all" | "board_mv" | "abs";
  resCoefs: [number, number, number];
};

export type ResearchViewConfig = {
  axis1dX: string;
  axis1dY: "res" | "surge" | "loss";
  bins1d: number;
  axis2dX: string;
  axis2dY: string;
  drillCell?: string | null;
};

export type ResearchPreset = {
  id: string;
  name: string;
  domain: "opportunity" | "chip" | "market";
  objective: ResearchObjectiveConfig;
  periods: ResearchPeriod[];
  view: ResearchViewConfig;
};

export type ResearchRuleSummary = {
  id: string;
  name: string;
  enabled: boolean;
  tags: string[];
  explain: string;
  when: string;
  fields: Record<string, string>;
};

export type ResearchInitMeta = {
  rules: ResearchRuleSummary[];
  chipStrategies: CyqChenStrategyDraft[];
  marketIndicators: string[];
  presets: ResearchPreset[];
  defaultPeriods: ResearchPeriod[];
  stockDateMin?: string | null;
  stockDateMax?: string | null;
};

export type OpportunityResearchRequest = {
  sourcePath: string;
  sampleTier: "fast" | "std" | "full";
  evalMode: "stored" | "draft";
  ruleId?: string | null;
  ruleName?: string | null;
  whenExpr: string;
  fields: Record<string, string>;
  firstOnly: boolean;
  preRuleId?: string | null;
  preWindowDays: number;
  holdRatio?: number | null;
  baselineKeys?: string[] | null;
  objective: ResearchObjectiveConfig;
  periods: ResearchPeriod[];
  view: ResearchViewConfig;
};

export type ChipResearchRequest = {
  sourcePath: string;
  sampleTier: "fast" | "std" | "stored";
  strategies: CyqChenStrategyDraft[];
  bucketPct: number;
  warmupDays: number;
  focusTsCode?: string | null;
  objective: ResearchObjectiveConfig;
  periods: ResearchPeriod[];
  view: ResearchViewConfig;
};

export type MarketResearchRequest = {
  sourcePath: string;
  sampleTier: "fast" | "std" | "full";
  marketExpr: string;
  plotIndicator: string;
  objective: ResearchObjectiveConfig;
  periods: ResearchPeriod[];
  view: ResearchViewConfig;
};

export type CrossDayMatrixRequest = {
  sourcePath: string;
  windowDays: number;
  holdRatio?: number | null;
  objective: ResearchObjectiveConfig;
  periods: ResearchPeriod[];
};

export type SampleKlineRequest = {
  sourcePath: string;
  tsCode: string;
  triggerDate: string;
  preBars: number;
  postBars: number;
};

export type SplitMetricRow = {
  label: string;
  count: number;
  meanRet?: number | null;
  surgePp?: number | null;
  bigLossRate?: number | null;
  quarterPos: number;
  quarterTotal: number;
  q4MinusQ1?: number | null;
};

export type Response1DSeries = {
  periodName: string;
  values: Array<number | null>;
  counts: number[];
};

export type Response1DResult = {
  xKey: string;
  yKey: string;
  binLabels: string[];
  series: Response1DSeries[];
};

export type Heatmap2DCell = {
  rowIdx: number;
  colIdx: number;
  cellKey: string;
  count: number;
  minPeriodRet?: number | null;
  meanRet?: number | null;
  surgePp?: number | null;
};

export type Heatmap2DResult = {
  xKey: string;
  yKey: string;
  rowLabels: string[];
  colLabels: string[];
  cells: Heatmap2DCell[];
};

export type FactorScanRow = {
  factorKey: string;
  factorLabel: string;
  periodQ4MinusQ1: Array<number | null>;
  sameSignAllPeriods: boolean;
  direction: string;
};

export type ChipZoneRow = {
  name: string;
  ruleDesc: string;
  count: number;
  periodRes: Array<number | null>;
  periodSurge: Array<number | null>;
  quarterPos: number;
  quarterTotal: number;
};

export type MarketLinkageRow = {
  label: string;
  count: number;
  periodRes: Array<number | null>;
  periodSurge: Array<number | null>;
  bigLossRate?: number | null;
};

export type MarketTimelinePoint = {
  tradeDate: string;
  value?: number | null;
  matched: boolean;
  fwdRet?: number | null;
  benchOpen?: number | null;
  benchHigh?: number | null;
  benchLow?: number | null;
  benchClose?: number | null;
  allEqNav?: number | null;
  smallNav?: number | null;
  largeNav?: number | null;
};

export type ResearchSampleRow = {
  key: string;
  tsCode: string;
  name: string;
  tradeDate: string;
  board: string;
  poolTag: "swap_in" | "swap_out" | "common" | "drill";
  fwdRet?: number | null;
  surgeHit?: boolean | null;
  cyqQ?: number | null;
  cyqG?: number | null;
  cyqU?: number | null;
  progress?: number | null;
  recentRules: string[];
};

export type CrossDayChainRow = {
  preRuleId: string;
  preRuleName: string;
  targetRuleId: string;
  targetRuleName: string;
  count: number;
  periodRes: Array<number | null>;
  periodSurge: Array<number | null>;
  meanRes?: number | null;
  baseBRes?: number | null;
  liftVsMax?: number | null;
  bigLossRate?: number | null;
  isTrueGain: boolean;
};

export type RuleOverlapRow = {
  ruleId: string;
  ruleName: string;
  sameDayOverlapPct: number;
  window3CoverPct: number;
  overlapCount: number;
};

export type ResearchRunResult = {
  domain: "opportunity" | "chip" | "market";
  elapsedMs: number;
  stockPoolSize: number;
  totalHits: number;
  avgDailyHits: number;
  swapInCount: number;
  swapOutCount: number;
  overallMeanRet?: number | null;
  overallSurgePp?: number | null;
  overallBigLossRate?: number | null;
  quarterPos: number;
  quarterTotal: number;
  qMed?: number | null;
  periodRows: SplitMetricRow[];
  boardRows: SplitMetricRow[];
  mvRows: SplitMetricRow[];
  response1d: Response1DResult;
  heatmap2d: Heatmap2DResult;
  factorScan: FactorScanRow[];
  overlapRows: RuleOverlapRow[];
  chipZones: ChipZoneRow[];
  marketLinkage: MarketLinkageRow[];
  marketTimeline: MarketTimelinePoint[];
  samples: ResearchSampleRow[];
  hitKeys: string[];
  warnings: string[];
};

export type SampleKlineBar = {
  tradeDate: string;
  open: number;
  high: number;
  low: number;
  close: number;
  vol: number;
  cyqMac?: number | null;
  cyqQ?: number | null;
};

export type ResearchSampleKlineData = {
  tsCode: string;
  name: string;
  triggerDate: string;
  triggerIndex?: number | null;
  bars: SampleKlineBar[];
  cyqQ?: number | null;
  cyqG?: number | null;
  cyqU?: number | null;
  marketSnapshot: Record<string, number>;
  recentRules: string[];
};

export async function getResearchInitMeta(
  sourcePath: string,
): Promise<ResearchInitMeta> {
  return invoke<ResearchInitMeta>("get_research_init_meta", { sourcePath });
}

export async function runOpportunityResearch(
  request: OpportunityResearchRequest,
): Promise<ResearchRunResult> {
  return invoke<ResearchRunResult>("run_opportunity_research", { request });
}

export async function runChipResearch(
  request: ChipResearchRequest,
): Promise<ResearchRunResult> {
  return invoke<ResearchRunResult>("run_chip_research", { request });
}

export async function runMarketResearch(
  request: MarketResearchRequest,
): Promise<ResearchRunResult> {
  return invoke<ResearchRunResult>("run_market_research", { request });
}

export async function runCrossDayMatrix(
  request: CrossDayMatrixRequest,
): Promise<CrossDayChainRow[]> {
  return invoke<CrossDayChainRow[]>("run_cross_day_matrix", { request });
}

export async function getResearchSampleKline(
  request: SampleKlineRequest,
): Promise<ResearchSampleKlineData> {
  return invoke<ResearchSampleKlineData>("get_research_sample_kline", {
    request,
  });
}

export async function saveResearchPreset(
  sourcePath: string,
  preset: ResearchPreset,
): Promise<ResearchPreset[]> {
  return invoke<ResearchPreset[]>("save_research_preset", {
    sourcePath,
    preset,
  });
}

export type MarketExprStudyRequest = {
  sourcePath: string;
  expr: string;
  conditionExpr?: string | null;
  benchmarkCode?: string;
  startDate?: string | null;
  endDate?: string | null;
  bins: number;
  periods: ResearchPeriod[];
};

export type MarketDistSummary = {
  totalDays: number;
  validDays: number;
  matchedDays: number;
  mean?: number | null;
  std?: number | null;
  min?: number | null;
  p10?: number | null;
  p25?: number | null;
  p50?: number | null;
  p75?: number | null;
  p90?: number | null;
  max?: number | null;
  autocorr1?: number | null;
  autocorr5?: number | null;
  autocorr10?: number | null;
  autocorr20?: number | null;
};

export type MarketBinRow = {
  binLabel: string;
  days: number;
  fwd5Ret?: number | null;
  fwd10Ret?: number | null;
  fwd15Ret?: number | null;
  fwd10Surge?: number | null;
  periodFwd10: Array<number | null>;
};

export type MarketProfileStatRow = {
  axis: string;
  metricKey: string;
  label: string;
  unit: string;
  matchedMean?: number | null;
  matchedMedian?: number | null;
  allMean?: number | null;
  allMedian?: number | null;
};

export type MarketReturnDistRow = {
  horizonLabel: string;
  matchedMean?: number | null;
  matchedMedian?: number | null;
  matchedWinRate?: number | null;
  matchedP10?: number | null;
  matchedP90?: number | null;
  allMean?: number | null;
  allWinRate?: number | null;
};

export type MarketDateSampleRow = {
  tradeDate: string;
  exprVal?: number | null;
  matched: boolean;
  ret10?: number | null;
  upShare10?: number | null;
  smallMinusLarge10?: number | null;
  dd20?: number | null;
  amtRel10?: number | null;
  fwd5Ret?: number | null;
  fwd10Ret?: number | null;
  fwd15Ret?: number | null;
  fwd10Surge?: number | null;
};

export type MarketExprStudyResult = {
  elapsedMs: number;
  summary: MarketDistSummary;
  marketProfile: MarketProfileStatRow[];
  returnStats: MarketReturnDistRow[];
  bins: MarketBinRow[];
  conditionSummary?: MarketBinRow | null;
  timeline: MarketTimelinePoint[];
  topDates: MarketDateSampleRow[];
  bottomDates: MarketDateSampleRow[];
  recentMatchedDates: MarketDateSampleRow[];
};

export async function runMarketExprStudy(
  request: MarketExprStudyRequest,
): Promise<MarketExprStudyResult> {
  return invoke<MarketExprStudyResult>("run_market_expr_study", { request });
}

export async function deleteResearchPreset(
  sourcePath: string,
  presetId: string,
): Promise<ResearchPreset[]> {
  return invoke<ResearchPreset[]>("delete_research_preset", {
    sourcePath,
    presetId,
  });
}
