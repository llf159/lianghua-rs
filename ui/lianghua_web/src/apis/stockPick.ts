import { invoke } from '@tauri-apps/api/core'

export type StockPickOptionsData = {
  trade_date_options: string[]
  latest_trade_date?: string | null
  score_trade_date_options: string[]
  latest_score_trade_date?: string | null
  concept_options: string[]
  area_options: string[]
  industry_options: string[]
  strategy_options: string[]
}

export type StockPickRow = {
  ts_code: string
  name?: string | null
  board: string
  concept?: string | null
  core_concept?: string | null
  latest_trigger_trade_date?: string | null
  pick_note: string
}

export type StockPickResultData = {
  rows: StockPickRow[]
  resolved_start_date?: string | null
  resolved_end_date?: string | null
}

export type ExpressionStockPickTemplateValidationData = {
  normalized_expression: string
  warmup_need: number
  message: string
}

export type ExpressionStockPickQuery = {
  sourcePath: string
  boards?: string[]
  excludeStBoard?: boolean
  referenceTradeDate?: string
  lookbackPeriods?: number
  scopeWay: string
  expression: string
  consecThreshold?: number
}

export type ConceptStockPickQuery = {
  sourcePath: string
  boards?: string[]
  excludeStBoard?: boolean
  tradeDate?: string
  includeConcepts: string[]
  excludeConcepts: string[]
  includeAreas?: string[]
  includeIndustries?: string[]
  totalMvMin?: number
  totalMvMax?: number
  matchMode: string
}

export async function getStockPickOptions(sourcePath: string) {
  return invoke<StockPickOptionsData>('get_stock_pick_options', { sourcePath })
}

export async function runExpressionStockPick(query: ExpressionStockPickQuery) {
  return invoke<StockPickResultData>('run_expression_stock_pick', query)
}

export async function validateExpressionStockPickTemplateExpression(
  sourcePath: string,
  expression: string,
) {
  return invoke<ExpressionStockPickTemplateValidationData>(
    'validate_expression_stock_pick_template_expression',
    { sourcePath, expression },
  )
}

export async function runConceptStockPick(query: ConceptStockPickQuery) {
  return invoke<StockPickResultData>('run_concept_stock_pick', query)
}
