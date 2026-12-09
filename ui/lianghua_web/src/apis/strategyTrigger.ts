import { invoke } from "@tauri-apps/api/core";

export type MarketRankItem = {
  name: string
  value: number
  ts_code?: string | null
  start_date?: string | null
  end_date?: string | null
  concepts?: string | null
  three_day_gain?: number | null
  five_day_gain?: number | null
}

export type MarketAnalysisSnapshot = {
  trade_date?: string | null
  concept_top: MarketRankItem[]
  industry_top: MarketRankItem[]
  concept_money_flow_top: MarketRankItem[]
  industry_money_flow_top: MarketRankItem[]
  concept_money_outflow_top: MarketRankItem[]
  industry_money_outflow_top: MarketRankItem[]
  gain_top: MarketRankItem[]
  sub_interval_gain_top: MarketRankItem[]
}

export type MarketAnalysisData = {
  lookback_period: number
  stock_rank_limit: number
  sub_interval_period: number
  min_board_stock_count: number
  latest_trade_date?: string | null
  resolved_reference_trade_date?: string | null
  board_options: string[]
  resolved_board?: string | null
  interval: MarketAnalysisSnapshot
  daily: MarketAnalysisSnapshot
}

export type MarketStateColumn = {
  key: string
  label: string
  short_label: string
  primary: boolean
}

export type MarketStateTag = {
  label: string
  tone: 'up' | 'down' | 'neutral' | string
}

export type MarketStateMetric = {
  key: string
  label: string
  unit: string
  delta_unit: string
  precision: number
  summary: boolean
  tone: 'signed' | 'neutral' | string
  values: Record<string, number | null>
  delta: number | null
}

export type MarketStateGroup = {
  key: string
  title: string
  description: string
  metrics: MarketStateMetric[]
}

export type MarketStatePanelData = {
  status: 'ok' | 'empty' | string
  message: string | null
  title: string
  config_source: 'default' | 'custom' | string
  reference_trade_date: string | null
  resolved_trade_date: string | null
  latest_trade_date: string | null
  delta_trade_date: string | null
  delta_sessions: number
  delta_label: string
  columns: MarketStateColumn[]
  tags: MarketStateTag[]
  groups: MarketStateGroup[]
  missing_indicators: string[]
  available_indicator_count: number
}

export type MarketPanelColumnConfig = {
  key: string
  label: string
  short_label?: string | null
  primary: boolean
}

export type MarketPanelTagConfig = {
  label: string
  expr: string
  tone: 'up' | 'down' | 'neutral' | string
}

export type MarketPanelMetricConfig = {
  key: string
  label: string
  unit: string
  delta_unit: string
  precision: number
  summary: boolean
  tone: 'signed' | 'neutral' | string
  delta_col?: string | null
  values: Record<string, string>
}

export type MarketPanelGroupConfig = {
  key: string
  title: string
  description: string
  metric: MarketPanelMetricConfig[]
}

export type MarketPanelConfig = {
  version: number
  title: string
  delta_sessions: number
  delta_label?: string | null
  column: MarketPanelColumnConfig[]
  tag: MarketPanelTagConfig[]
  group: MarketPanelGroupConfig[]
}

export type MarketPanelConfigData = {
  config_path: string
  is_custom: boolean
  raw_toml: string
  config: MarketPanelConfig
  available_indicators: string[]
}

export async function getMarketStatePanel(query: {
  sourcePath: string
  referenceTradeDate?: string
}) {
  return invoke<MarketStatePanelData>('get_market_state_panel', query)
}

export async function getMarketPanelConfig(sourcePath: string) {
  return invoke<MarketPanelConfigData>('get_market_panel_config', { sourcePath })
}

export async function saveMarketPanelConfig(sourcePath: string, rawToml: string) {
  return invoke<MarketPanelConfigData>('save_market_panel_config', {
    sourcePath,
    rawToml,
  })
}

export async function saveMarketPanelConfigStructured(
  sourcePath: string,
  config: MarketPanelConfig,
) {
  return invoke<MarketPanelConfigData>('save_market_panel_config_structured', {
    sourcePath,
    config,
  })
}

export async function resetMarketPanelConfig(sourcePath: string) {
  return invoke<MarketPanelConfigData>('reset_market_panel_config', { sourcePath })
}

export type DragonTigerMarketSummary = {
  top_list_rows: number
  stock_count: number
  top_inst_rows: number
  total_l_buy: number
  total_l_sell: number
  total_net_amount: number
}

export type DragonTigerTopListItem = {
  trade_date: string
  ts_code: string
  name: string
  close?: number | null
  pct_change?: number | null
  turnover_rate?: number | null
  amount?: number | null
  l_sell?: number | null
  l_buy?: number | null
  l_amount?: number | null
  net_amount?: number | null
  net_rate?: number | null
  amount_rate?: number | null
  float_values?: number | null
  reason: string
}

export type DragonTigerTopInstItem = {
  trade_date: string
  ts_code: string
  exalter: string
  buy?: number | null
  buy_rate?: number | null
  sell?: number | null
  sell_rate?: number | null
  net_buy?: number | null
  side: string
  reason: string
}

export type DragonTigerMarketData = {
  db_exists: boolean
  latest_sync_trade_date?: string | null
  resolved_trade_date?: string | null
  available_trade_dates: string[]
  summary: DragonTigerMarketSummary
  top_list: DragonTigerTopListItem[]
  top_inst: DragonTigerTopInstItem[]
}

export type DragonTigerStockDetailData = {
  ts_code: string
  name: string
  resolved_trade_date?: string | null
  current_list: DragonTigerTopListItem[]
  seats: DragonTigerTopInstItem[]
  history: DragonTigerTopListItem[]
  history_trade_count: number
  history_record_count: number
}

export type DragonTigerSeatStatisticsSummary = {
  appearance_count: number
  trade_date_count: number
  stock_count: number
  buy_count: number
  sell_count: number
  total_buy: number
  total_sell: number
  total_net_buy: number
}

export type DragonTigerSeatStatisticsRow = {
  trade_date: string
  ts_code: string
  name: string
  buy?: number | null
  sell?: number | null
  net_buy?: number | null
  side: string
  reason: string
}

export type DragonTigerSeatFavoriteStock = {
  ts_code: string
  name: string
  appearance_count: number
  total_buy: number
  total_sell: number
  total_net_buy: number
}

export type DragonTigerSeatStatisticsData = {
  exalter: string
  summary: DragonTigerSeatStatisticsSummary
  favorite_stocks: DragonTigerSeatFavoriteStock[]
  recent_records: DragonTigerSeatStatisticsRow[]
}

export type MarketContributorItem = {
  ts_code: string
  name?: string | null
  industry?: string | null
  contribution_pct: number
}

export type MarketContributionData = {
  scope: string
  kind: string
  name: string
  trade_date?: string | null
  start_date?: string | null
  end_date?: string | null
  lookback_period: number
  contributors: MarketContributorItem[]
}


export async function getMarketAnalysis(query: {
  sourcePath: string
  lookbackPeriod?: number
  referenceTradeDate?: string
  board?: string
  excludeStBoard?: boolean
  minListedTradeDays?: number
  stockRankLimit?: number
  subIntervalPeriod?: number
  minBoardStockCount?: number
}) {
  return invoke<MarketAnalysisData>('get_market_analysis', query)
}

export async function getDragonTigerMarketData(query: {
  sourcePath: string
  referenceTradeDate?: string
}) {
  return invoke<DragonTigerMarketData>('get_dragon_tiger_market_data', query)
}

export async function getDragonTigerStockDetail(query: {
  sourcePath: string
  tsCode: string
  tradeDate: string
}) {
  return invoke<DragonTigerStockDetailData>('get_dragon_tiger_stock_detail', query)
}

export async function getDragonTigerSeatStatistics(query: {
  sourcePath: string
  exalter: string
}) {
  return invoke<DragonTigerSeatStatisticsData>('get_dragon_tiger_seat_statistics', query)
}

export async function getMarketContribution(query: {
  sourcePath: string
  scope: 'interval' | 'daily'
  kind: 'concept' | 'industry'
  name: string
  lookbackPeriod?: number
  referenceTradeDate?: string
}) {
  return invoke<MarketContributionData>('get_market_contribution', query)
}

