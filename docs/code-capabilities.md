# 代码能力与数据资产清单（Agent 快速索引）

本文汇总 `lianghua-rs` 工作区已实现的引擎能力、表达式白名单、数据库表结构与入口文件，供后续开发与研究直接查阅。

---

## 1. 工作区 Crate 职责地图

| Crate | 核心职责与关键入口 |
| :--- | :--- |
| `lianghua-core` | 表达式词法/语法/求值器（`expr/eval.rs`）、横截面面板求值器（`expr/panel.rs`）、独立多步状态机跟踪引擎（`tracking.rs`、`tracking/independent.rs`） |
| `lianghua-data` | 行情/指标/筹码/基本面统一加载与表达式区域校验（`data/expr_validation.rs`、`stock_data_fields.rs`、`chip_fields.rs`、`fundamental_fields.rs`）、筹码四方博弈递推引擎（`data/cyq_chen/`） |
| `lianghua-scoring` | 评分规则缓存与批量评分落库（`scoring/mod.rs`、`scoring/runner.rs`、`scoring/rule_cache.rs`） |
| `lianghua-app-strategy` | 策略管理与排名计算（`ranking_compute.rs`）、表达式选股（`stock_pick.rs`）、纯客观双通道历史相似榜引擎（`trigger_similarity/`，v23 攻守分化双榜）、市场状态与统计（`statistics/`） |
| `lianghua-app-market` | 全市场盘中实时监控与虚拟成交量 P0 算法（`all_market_monitor.rs`）、盘中观察（`watch_observe.rs`、`intraday_monitor.rs`）、量比与分时抓取（`volume_ratio.rs`）、龙虎榜（`dragon_tiger.rs`） |
| `lianghua-app-chart` | 图表指标计算与配置（`indicator.rs`、`indicator_settings.rs`） |
| `lianghua-app-expression` | 表达式能力元数据导出（`capabilities.rs`） |
| `lianghua-app-data` | 数据下载、导入、完整性核验与查看器（`download.rs`、`integrity.rs`、`viewer.rs`） |
| `lianghua-app-facade` | 详情聚合、筹码单股测试、坚果云 WebDAV 同步（`details.rs`、`cyq_chen.rs`、`cloud_sync/`） |
| `lianghua-provider` | 行情与分时数据源抓取器（含同花顺 1m 历史分时 `crawler/volume_ratio/sources.rs`） |

---

## 2. 表达式 DSL 完整函数集

定义位置：`crates/lianghua-core/src/expr/eval.rs`（`define_expression_functions!`）与 `crates/lianghua-core/src/expr/panel.rs`。

- **基础数学与条件**：`ABS`, `LN`, `EXP`, `SQRT`, `MIN`, `MAX`, `DIV`, `IF`, `ISVALID`, `NULL`（赋值使用 `:=`，相等比较使用 `=`）
- **时序窗口统计**：`REF`, `REFD`, `LAST`（`StrategyRule`/市场/横截面区域禁用）, `MA`, `MAD`, `EMA`, `SMA`, `SUM`, `SUMD`, `STD`, `STDD`, `HHV`, `HHVD`, `LLV`, `LLVD`, `MDD_RET`
- **计数、事件与定位**：`COUNT`, `COUNTD`, `EXIST`, `EXISTD`, `CROSS`, `BARSLAST`, `GET`, `GETD`（注：`GET` 排除当日，`BARSLAST` 包含当日）
- **排位与微积分算子**：`RSV`, `RSVD`, `GRANK`, `GRANKD`, `LRANK`, `LRANKD`, `GTOPCOUNT`, `GTOPCOUNTD`, `LTOPCOUNT`, `LTOPCOUNTD`, `DELTA`, `DERIV`, `DERIV2`, `SLOPE`, `INTEGRAL`
- **横截面算子**（仅 `IndicatorMarket` / `IndicatorCrossSection` 区域可用，预算后写入 `ind.toml` 指标供策略读取）：
  `CS_MEAN`, `CS_SUM`, `CS_COUNT`, `CS_MIN`, `CS_MAX`, `CS_MEDIAN`, `CS_STD`, `CS_VAR`, `CS_QUANTILE`, `CS_RANK`, `CS_GROUP_RANK`, `CS_ZSCORE`, `CS_CORR`, `CS_SPEARMAN`, `CS_WMEAN`, `CS_TOPSHARE`

---

## 3. 各表达式区域可用变量白名单

定义位置：`crates/lianghua-data/src/data/expr_validation.rs`。

### 3.1 通用行情与资金流字段（28 项，全区域可用）
- **量价**：`O`, `H`, `L`, `C`, `PRE_CLOSE`, `CHANGE`, `PCT_CHG`, `V`, `AMOUNT`, `TOR`
- **订单流**（中小大特大单量/额与净流入）：`B_SM_V`, `S_SM_V`, `B_MD_V`, `S_MD_V`, `B_LG_V`, `S_LG_V`, `B_ELG_V`, `S_ELG_V`, `NET_MF_V`, `B_SM_A`, `S_SM_A`, `B_MD_A`, `S_MD_A`, `B_LG_A`, `S_LG_A`, `B_ELG_A`, `S_ELG_A`, `NET_MF_A`
- **动态注入字段**：`TOR_R`（公告自由流通换手）、`TOTAL_MV_YI`（总市值，亿元）

### 3.2 `stock_data.db` 已预计算指标列（除 `IndicatorStock` 外可直接读取）
`K`, `D`, `J`, `VR`, `VR_20`, `RSI6`, `BUPIAO_SHORT`, `BUPIAO_LONG`, `DUOKONG_SHORT`, `DUOKONG_LONG`, `BRICK`, `DIFF`, `DEA`, `VOL_SIGMA`, `C_SIGMA`, `RSV_C90`, `RSV_C30`, `ER`, `MFV_R`, `LGV_R`, `J_W`, `J_M`, `DIF_W`, `DEA_W`, `DIF_M`, `DEA_M`, `ATR20_PCT`（以及 `indicator_panel_values` 中的市场指标 `MKT_*` 与自定义横截面指标）。

### 3.3 筹码快照字段（36 项，`StrategyRule` / `ExpressionStockPick` / `ChartIndicator` 可用）
定义位置：`crates/lianghua-data/src/data/chip_fields.rs`（`CYQ_CHEN_RUNTIME_FIELDS`）。
- **核心三维与成本**：`CYQ_Q`（主力已知库存%）、`CYQ_G`（主力成本偏离%，`Q<3%` 时为 NULL）、`CYQ_U`（近30%上方压力）、`CYQ_MAC`（主力均价）、`CYQ_PEAK`（筹码峰价）、`CYQ_MIN`, `CYQ_MAX`
- **多空与盈亏分布**：`CYQ_MT`, `CYQ_RT`, `CYQ_TPR`, `CYQ_TTR`, `CYQ_MPR`, `CYQ_MTR`, `CYQ_TRAP_COEF`, `CYQ_REAL_LOSS20`
- **集中度与区间**：`CYQ_P70L`, `CYQ_P70H`, `CYQ_P70C`, `CYQ_P90L`, `CYQ_P90H`, `CYQ_P90C`
- **筹码年龄结构**：`CYQ_AGE_NEW5`, `CYQ_AGE_KNOWN_GE20`, `CYQ_AGE_INITIAL`, `CYQ_MAIN_AGE_NEW5`, `CYQ_MAIN_AGE_KNOWN_GE20`, `CYQ_MAIN_AGE_INITIAL`, `CYQ_RETAIL_AGE_NEW5`, `CYQ_RETAIL_AGE_KNOWN_GE20`, `CYQ_RETAIL_AGE_INITIAL`
- **当日归因流量**：`CYQ_MAIN_BOUGHT`, `CYQ_MAIN_SOLD`, `CYQ_RETAIL_BOUGHT`, `CYQ_RETAIL_SOLD`, `CYQ_RULE_SOLD`, `CYQ_FALLBACK_SOLD`

### 3.4 基本面与特殊上下文变量
- **已接入 `StrategyRule` 的基本面字段**（`fundamental_fields.rs`）：`FREE_MV`（自由流通市值）、`HOLDER_CHG1`（最新一期股东户数变化率）、`HOLDER_CHG2`（上期股东户数变化率）
- **已接入 `StrategyRule` / `ExpressionStockPick` / `IntradayMonitor` / `ChartIndicator` 的五日分钟微观字段**（`five_day_fields.rs`，由 `five_day_intraday.db` 的 `five_day_intraday_features` 按 `(ts_code, trade_date)` 精确注入，无历史日为 `NULL`）：`F5_KURT`、`F5_VOL_CV`、`F5_DN_DAMP`、`F5_ROLLER`、`F5_D0_WICK`、`F5_D0_TOP_DWELL`、`F5_D0_TOP_DUMP`、`F5_D0_WORST_1M`、`F5_PULSE_ASYM`、`F5_DN_PULSE`、`F5_VWAP_DEV`、`F5_D0_VWAP_DEV`、`F5_MED_AMT`、`F5_OPEN30_RET`、`F5_TAIL30_RET`、`F5_PM_AM_VOL`、`F5_RET_AC`
- **板块与涨跌幅约束**：`ZHANG`（涨跌停幅度 0.10/0.20/0.30）、`BOARD_ID`
- **指数序列前缀**（除 `IndicatorStock` 外可用）：`I`, `ISZ`, `I300`, `I500`, `ICY`, `I50`, `I1000`（如 `I300_C`, `I1000_C`）
- **盘中实时监控（`IntradayMonitor` / `intraday_watch`）**：`RT_OP`（开盘至今涨幅 `(C-O)/REF(C,1)*100`；集合竞价高开幅度请直接用 `(DIV(O, MAX(REF(C,1), 0.01)) - 1) * 100`）、`RT_FH`（高点回落）、`RT_RL`（低点反弹）、`RT_VR`（实时量比）、`RT_VR5H`（5日高点量比）、`RT_AVG`（分时均价）、`RT_VVOL`（虚拟全天成交量，P0 对数收缩算法）、`RT_VAMT`（虚拟全天成交额）、`RT_VVR`（虚拟量比）、`RT_MKT_AVG`（市场均值涨幅）、`RT_MKT_MED`（市场中位数涨幅）、`RT_MINS`（当前已连续交易分钟数 0～240，不含午休）；另支持 `RANK`, `SCORE`, `S_RANK`（相似榜同波优势排名）, `S_DEF_RANK`（相似榜防守排雷排名）
- **面板/横截面专用**：`SESSION`, `LISTED_DAYS`, `INDUSTRY_ID`, `CONCEPT_ID`
- **筹码变动策略专用（`ChipChangeBuy` / `ChipChangeSell`）**：`RATEO`, `RATEH`, `RATEL`, `RATEC`, `MAIN_CHIP_RATIO`, `MAIN_CHIP_TOTAL`, `RETAIL_CHIP_TOTAL`, `CYQ_MAIN_KNOWN`, `CYQ_MAIN_RECENT20`, `CYQ_MAIN_RECENT20_COST`, `AGE`

---

## 4. 核心子系统能力速览

1. **多步事件状态机（`[[track]]`）**：支持固定初始化日期重放与检查点续算；完整生命周期 `start` → `capture`（冻结 `A_*`）→ `steps`（有序推进）→ `signal`（锁存确认）→ `invalidate / end`（主动退出）→ 每日数值 `score`（内置 `AGE`, `COMPLETED_STEPS`, `SIGNAL_AGE`, `SCORE_AGE`）。详见 [tracking-strategies.md](tracking-strategies.md)。
2. **自定义指标体系（逐股 / 市场 / 横截面）**：通过 `ind.toml` 定义，横截面指标结果落库至 `stock_data.db` 的 `indicator_panel_values`，策略表达式可直接引用。详见 [indicator-system.md](indicator-system.md)。
3. **历史相似榜（`strategy_similarity` v23）与策略相似层**：算法底座采用纯客观等权双通道（无量纲量价 50% + 无量纲指标 50%，剔除次日一字不可成交样本）与零拟合参数正交分化双榜，对外暴露 8 项客观字段（`S_RANK`、`S_DEF_RANK`、`S_ADV_SCORE`、`S_DEF_SCORE`、`S_BMV`、`S_DD8`、`S_S15`、`S_PEAK`）；消费逻辑通过 `score_rule.toml` 每条规则的 `similarity_score` 与 `composite_weights`（与 `intraday_watch` 平级，纳入非重算白名单）绑定至策略层，由后端监控引擎逐规则求值并直接合成最终综合分。
4. **盘中监控与 1m 历史分时**：双源实时抓取 + P0 无状态 `RT_VVOL` 预测（20 节点 `W(t)` + 对数收缩 + 涨停折扣）+ 2019–2026 同花顺 1m 历史分时回测链路。详见 [realtime-monitor.md](realtime-monitor.md)。

---

## 5. 本地数据目录表结构（`lianghua-data/source/`）

| 数据库文件 | 主要数据表与用途 | 接入策略状态 |
| :--- | :--- | :--- |
| `stock_data.db` | `stock_data`（日线量价、资金流、27 项技术指标）、`indicator_panel_values`（50 项 `MKT_*` 市场指标与横截面指标） | 已全面接入 |
| `cyq_chen.db` | `cyq_chen_snapshot`（`game_v4` schema v11 筹码快照、年龄批次、四方流向） | 核心 Q/G/U 已接入；年龄与集中度字段可直接使用 |
| `scoring_result.db` | `strategy_triggers`（全历史触发记录、`streak`、`fields_json`）、`rank_compute_strategy`、`score_compute_checkpoint` | 生产输出库 |
| `strategy_similarity.db` | `strategy_trigger_similarity_rank`（`rank`, `defense_rank`, `ranking_score`, `defense_score`, `prediction_signal`, `defense_signal`, `expected_dd8_rate`, `expected_s15_rate`, `expected_peak_close_pct` 等）、`strategy_trigger_similarity_summary` | `S_RANK`/`S_DEF_RANK`/`S_ADV_SCORE`/`S_DEF_SCORE`/`S_BMV`/`S_DD8`/`S_S15`/`S_PEAK` 已开放给策略相似层、监控、选股与图表 |
| `company_fundamentals.db` | `daily_basic`（股本）、`share_float`（65.3 万条限售解禁）、`stk_holdertrade`（10.5 万条股东增减持）、`forecast`（业绩预告）、`express`（业绩快报）、`top10_floatholders` / `top10_holders`、`fina_indicator`、`income`、`cashflow`、`balancesheet`、`dividend`、`fina_mainbz` | `FREE_MV` 已接入 DSL；解禁/增减持/业绩预告等表目前仅离线存库 |
| `shareholder_counts.db` | `stk_holdernumber`（20.9 万条股东户数公告） | `HOLDER_CHG1` / `HOLDER_CHG2` 已接入 DSL |
| `concept_performance.db` | `concept_performance`（207 万行概念板块日表现） | 主要用于三因子残差与市场指标 |
| `real_trading_behavior.db` | `behavior_events`（1,910 条）、`holding_checks`（434 条，证监会处罚案例诊断参考） | 离线研究参考库 |
| `intraday_volume_ratio.sqlite3` | 盘中分时量比与基准缓存 | 盘中监控使用 |
| `five_day_intraday.db` | `five_day_intraday_bars`（最新 5 日 1m 价量）、`five_day_intraday_days`、`five_day_intraday_features`（17 项 `F5_*` 逐日累计特征快照） | `F5_*` 已接入 `StrategyRule` / 选股 / 监控 / 沙盒 / 图表 |
