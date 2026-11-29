# lianghua-rs

股票行情、策略评分、盘中监控与回测应用，使用 Rust 工作区和 React + Tauri 界面。

工程代码位于 `crates/`，前端及 Tauri 应用位于 `ui/lianghua_web/`。

## 使用说明

- [打分策略与筹码策略：含义与计算](docs/strategy-meaning.md)
- [普通评分V2：数值表达式配置示例](docs/score-expression-example.toml)

- [实时监控：双源抓取、量比与耗时](docs/realtime-monitor.md)

- [独立跟踪策略：固定事件、步骤冻结与数值评分](docs/tracking-strategies.md)
- [坚果云 WebDAV 同步：配置、备份与故障排查](docs/cloud-sync.md)
- [自定义指标：逐股、市场与横截面](docs/indicator-system.md)
- [市场环境分析：原始行情、覆盖口径与十个维度](docs/market-environment-analysis.md)
- [筹码单股测试：库存记忆、基础成本与旧库存留存](docs/chip-testing.md)
- [V4筹码生成：可导入的中性底座](docs/chip-independent-buy.toml)
- [主力持仓占比分档：旧版评分参考，待重写](docs/chip-main-share.toml)
- [主力持仓与成本联合分档：旧版评分参考，待重写](docs/chip-share-cost.toml)

- [研究回测：实验存档、条件对照、排名增量与交易模拟](docs/research-backtest.md)

## 工程维护

- [项目工程约束](AGENTS.md)
- [组件取舍目录](crates/README.md)
- [前端工程取舍](ui/lianghua_web/AGENTS.md)
- [Tauri 工程取舍](ui/lianghua_web/src-tauri/AGENTS.md)
