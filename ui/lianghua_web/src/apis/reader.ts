import { invoke } from "@tauri-apps/api/core";

export type IntradayMonitorTemplate = {
  id: string;
  name: string;
  expression: string;
  enabled: boolean;
};

export type AllMarketTemplateHit = {
  template_id: string;
  template_name: string;
};

export type AllMarketStrategyTrigger = {
  rule_id: string;
  rule_name: string;
  tags?: string[];
  progress_hint?: string | null;
  intraday_watch_hint?: string | null;
  similarity_score_hint?: string | null;
  five_day_score_hint?: string | null;
  sector_score_hint?: string | null;
  composite_hint?: string | null;
  trade_date?: string;
  days_ago?: number;
  progress?: number | null;
  intraday_watch?: number | null;
  similarity_score?: number | null;
  five_day_score?: number | null;
  sector_score?: number | null;
  composite_score?: number | null;
  composite_weights?: [number, number, number, number, number] | null;
};

export type AllMarketMonitorRow = {
  ts_code: string;
  name: string;
  board: string;
  industry?: string;
  concept?: string;
  core_concept?: string;
  strategy_triggers?: AllMarketStrategyTrigger[];
  max_trigger_progress?: number | null;
  max_intraday_watch?: number | null;
  max_similarity_score?: number | null;
  max_five_day_score?: number | null;
  max_sector_score?: number | null;
  composite_score?: number | null;
  similarity_rank?: number | null;
  similarity_defense_rank?: number | null;
  realtime_trade_date?: string | null;
  realtime_price?: number | null;
  realtime_open?: number | null;
  realtime_high?: number | null;
  realtime_low?: number | null;
  realtime_pre_close?: number | null;
  realtime_avg_price?: number | null;
  realtime_change_pct?: number | null;
  realtime_change_open_pct?: number | null;
  realtime_vol?: number | null;
  realtime_amount?: number | null;
  realtime_vol_ratio?: number | null;
  realtime_vol_ratio_high?: number | null;
  realtime_vol_ratio_opening_high?: number | null;
  return_5d_pct?: number | null;
  other_sort_value?: number | null;
  template_hits?: AllMarketTemplateHit[] | null;
  total_mv_yi?: number | null;
  refreshed_at?: string | null;
};

export type AllMarketIndexRow = {
  ts_code: string;
  name: string;
  realtime_trade_date?: string | null;
  realtime_price?: number | null;
  realtime_change_pct?: number | null;
  realtime_amount?: number | null;
};

export type RealtimeSourceStatus = {
  source: "tencent" | "sina" | "wscn";
  state: "paused" | "available" | "retrying" | "waiting";
};

export type VolumeRatioSourceStatus = {
  source: "tencent" | "eastmoney" | "microsoft" | "tonghuashun" | "xueqiu" | "sse" | "szse" | "local";
  state:
    | "paused"
    | "not_ready"
    | "cooling_down"
    | "available"
    | "retrying"
    | "waiting"
    | "data_unavailable"
    | "cache_error"
    | "incomplete"
    | "blocked";
};

export type AllMarketMonitorTimings = {
  metadata_ms: number;
  quotes_ms: number;
  volume_ratio_ms: number;
  rows_ms: number;
  templates_ms: number;
  other_sort_ms: number;
  indices_ms: number;
  total_ms: number;
};

export type AllMarketMonitorSnapshotData = {
  rows: AllMarketMonitorRow[];
  index_rows?: AllMarketIndexRow[];
  data_version?: string | null;
  has_new_data?: boolean;
  market_active?: boolean;
  market_status_message?: string | null;
  refreshed_at?: string | null;
  rank_date?: string | null;
  requested_count: number;
  fetched_count: number;
  template_warning_message?: string | null;
  volume_ratio_status_message?: string | null;
  volume_ratio_has_tasks?: boolean;
  volume_ratio_source_statuses?: VolumeRatioSourceStatus[];
  realtime_source_statuses?: RealtimeSourceStatus[];
  timings?: AllMarketMonitorTimings;
};

export type IntradayMonitorTemplateValidationData = {
  normalizedExpression: string;
  warmupNeed: number;
  message: string;
};

export type ExpressionFieldData = {
  name: string;
  description: string;
  example: string;
};

export type ExpressionCapabilitiesData = {
  supportedFunctions: string[];
  intradayRealtimeFields: ExpressionFieldData[];
};

let expressionCapabilitiesRequest: Promise<ExpressionCapabilitiesData> | null =
  null;

export function getExpressionCapabilities() {
  if (!expressionCapabilitiesRequest) {
    expressionCapabilitiesRequest = invoke<ExpressionCapabilitiesData>(
      "get_expression_capabilities",
    ).catch((error) => {
      expressionCapabilitiesRequest = null;
      throw error;
    });
  }
  return expressionCapabilitiesRequest;
}

export type StockLookupRow = {
  ts_code: string;
  name: string;
  cnspell?: string | null;
};

export async function validateIntradayMonitorTemplateExpression(
  sourcePath: string,
  expression: string,
) {
  return invoke<IntradayMonitorTemplateValidationData>(
    "validate_intraday_monitor_template_expression",
    { sourcePath, expression },
  );
}

export async function getAllMarketMonitorSnapshot(
  sourcePath: string,
  realtimeProvider?: "sina" | "tencent" | "mixed",
  templateEnabled?: boolean,
  templates?: IntradayMonitorTemplate[],
  tsCodes?: string[],
  otherSortExpression?: string,
  otherSortUseRealtime?: boolean,
  lastDataVersion?: string,
  volumeRatioFetchEnabled?: boolean,
  triggerLookbackDays?: number,
) {
  return invoke<AllMarketMonitorSnapshotData>(
    "get_all_market_monitor_snapshot",
    {
      sourcePath,
      realtimeProvider,
      templateEnabled,
      templates,
      tsCodes,
      otherSortExpression,
      otherSortUseRealtime,
      lastDataVersion,
      volumeRatioFetchEnabled,
      triggerLookbackDays,
    },
  );
}

export async function listStockLookupRows(sourcePath: string) {
  return invoke<StockLookupRow[]>("list_stock_lookup_rows", { sourcePath });
}

export async function setAllMarketVolumeRatioPaused(paused: boolean) {
  return invoke<void>("set_all_market_volume_ratio_paused", { paused });
}
