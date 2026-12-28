# 坚果云 WebDAV 同步

除另有说明外，命令均在项目根目录执行。

在「设置 → WebDAV 云同步」填写地址 `https://dav.jianguoyun.com/dav/`、账号邮箱和[坚果云第三方应用密码](https://help.jianguoyun.com/?p=2064)。默认在网盘下建立 `lianghua-rs` 子文件夹，凭据保存在本机应用目录，不上传。首次同步自动在子文件夹中初始化索引。

## 同步分组

云端维护五个固定分组，每个分组只保留当前单一版本（内容按 SHA-256 寻址，相同内容自动跳过）：

- `strategies`（资产同步，三个策略）：机会策略（`score_rule.toml` 及 `strategy_backups/`）、筹码策略（`chip_change_rule.toml` 及 `chip_change_rule_backups/`）、市场指标（`ind.toml` 与 `market_panel.toml`）。可在「原数据 → 管理」的资产同步分区，或机会策略/筹码策略页及「策略资产中心」同步。
- `settings`（设置同步）：详情图指标（`chart_indicators.toml`）以及聚合为 4 个可读 JSON 的长期前端偏好（`general.json` 通用偏好、`chart.json` 图表布局、`monitor.json` 实时监控参数与模板、`templates.json` 选股模板）。日常板块筛选与各页临时过滤/草稿状态不纳入同步。
- `watchlists`（自选同步）：自选观察名单（`watch_observe.json`）及盘中监控自选与板块筛选，在「自选观察」独立同步。
- `triggers`（结果同步）：策略触发结果库（`scoring_result.db` 中的 `strategy_triggers` 与 `rank_compute_strategy`），按最新结果所用策略导出最近最多 5 个交易日的 Zstandard Parquet 快照。
- `similarity`（结果同步）：走势相似排名库（`strategy_similarity.db`），导出最新 1 个交易日的 Zstandard Parquet 快照。

行情库、筹码库、临时缓存、设备路径和下载凭据不参与同步。

## 同步与冲突处理

- **分区同步**（「原数据 → 管理」）：管理页分为**资产同步**（`strategies`）、**设置同步**（`settings`）和**结果同步**（`triggers` + `similarity`）三个独立分区，各自支持双向同步、仅下载与差异对比/合并。仅一端改动时自动上传或下载；两端均改动时标记冲突，保持本地与云端不变。对于 `triggers` 与 `similarity`，当本地最新交易日晚于云端时直接发布。
- **仅下载云端**：只读访问云端索引与对象，不取得同步锁、不修改云端；适合手机/平板单向接收。
- **逐文件差异对比与合并**：在各分区的「差异对比 / 合并」或「策略资产同步」中，可逐文件查看本地与云端的行级差异（若有本地上次同步缓存，同时标出哪端发生改动），并按文件选择保留本地或采用云端后一键合并上传。资产合并时，未选中的活动机会/筹码策略自动另存为备份，两端历史备份自动取并集。
- **自选同步**：启动时检查一次云端，本地变动或云端有更新时同步；两端冲突时在自选同步弹窗选择上传、下载或合并（按股票代码并集去重，本地非空字段优先）。
- **数据库快照保护**：接收 `triggers` 时，仅当本地所有结果日期均使用同一策略快照时才按日期更新；策略不同或来源未知时要求明确确认整库替换，替换前不创建数据库备份。所有表在同一事务中校验并恢复。
- **限流与并发安全**：进程内共享 16 次突发额度、每 3.2 秒恢复 1 次的请求预算；写入使用强 ETag + `If-Match` 与十分钟租约锁，首次初始化使用 `.bootstrap_v21/` 排他目录。

## 验证与测算

- 最小单元测试：`CARGO_INCREMENTAL=0 LD_LIBRARY_PATH=/usr/local/lib cargo test -p lianghua-app-facade cloud_sync --lib -- --test-threads=1`
- 命令行本机测算（不上传）：`LD_LIBRARY_PATH=/usr/local/lib cargo run -p lianghua-app-facade --bin cloud_sync_diagnostics -- estimate <source目录> <本机应用目录>`
- 真实服务小数据诊断：`LD_LIBRARY_PATH=/usr/local/lib cargo run -p lianghua-app-facade --bin cloud_sync_diagnostics -- test <WebDAV配置JSON文件>`（仅允许 `lhtest-` 开头的临时子目录）
- Android 打包沿用内置 DuckDB parquet 扩展与固定工具链：`cd ui/lianghua_web/src-tauri && ulimit -s 131072 && cargo tauri android build --ci --target aarch64 --apk`
