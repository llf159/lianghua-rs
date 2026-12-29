# lianghua-rs

股票行情、策略评分、盘中监控与回测应用，使用 Rust 工作区和 React + Tauri 界面。

工程代码位于 `crates/`，前端及 Tauri 应用位于 `ui/lianghua_web/`。

## 使用说明

- [打分策略与筹码策略：含义与计算](docs/strategy-meaning.md)

- [实时监控：双源抓取、量比与耗时](docs/realtime-monitor.md)

- [独立跟踪策略：固定事件、步骤冻结与数值评分](docs/tracking-strategies.md)
- [坚果云 WebDAV 同步：配置、备份与故障排查](docs/cloud-sync.md)
- [自定义指标：逐股、市场与横截面](docs/indicator-system.md)
- [筹码生成与单股测试：四方偏好、年龄批次与行为归因](docs/chip-testing.md)
- [代码能力与数据资产清单（Agent 快速索引）](docs/code-capabilities.md)

## 工程维护

- [Linux 与 Android 构建工作流](docs/build-workflow.md)
- [项目工程约束](AGENTS.md)
- [组件取舍目录](crates/README.md)
- [前端工程取舍](ui/lianghua_web/AGENTS.md)
- [Tauri 工程取舍](ui/lianghua_web/src-tauri/AGENTS.md)
