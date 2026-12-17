# 坚果云 WebDAV 同步

除另有说明外，命令均在项目根目录执行。

在「设置 → WebDAV 云同步」填写地址 `https://dav.jianguoyun.com/dav/`、账号邮箱和[坚果云第三方应用密码](https://help.jianguoyun.com/?p=2064)。默认在网盘下建立 `lianghua-rs` 子文件夹，凭据保存在本机应用目录，不上传。首次同步自动在子文件夹中初始化索引。

## 同步分组

云端维护六个固定分组，每个分组只保留当前单一版本（内容按 SHA-256 寻址，相同内容自动跳过）：

- `strategies`：机会策略（`score_rule.toml`）、筹码策略（`chip_change_rule.toml`）及各自历史备份目录（`strategy_backups/`、`chip_change_rule_backups/`），在机会策略/筹码策略页及「策略资产中心」独立同步。
- `configs`：指标定义（`ind.toml`）、详情图指标（`chart_indicators.toml`）与市场状态面板配置（`market_panel.toml`）。
- `watchlists`：自选观察名单（`watch_observe.json`）及盘中监控自选与板块筛选，在「自选观察」独立同步。
- `settings`：前端白名单偏好设置（包含策略触发页筛选、全市场监控、图表面板布局、选股模板等）。
- `triggers`：策略触发结果库（`scoring_result.db` 中的 `strategy_triggers` 与 `rank_compute_strategy`），按最新结果所用策略导出最近最多 5 个交易日的 Zstandard Parquet 快照。
- `similarity`：走势相似排名库（`strategy_similarity.db`），导出最新 1 个交易日的 Zstandard Parquet 快照。

行情库、筹码库、临时缓存、设备路径和下载凭据不参与同步。

## 同步与冲突处理

- **双向同步**（「原数据 → 管理」）：同步 `configs`、`settings`、`triggers`、`similarity` 四个分组。仅一端改动时自动上传或下载；两端均改动时标记冲突，保持本地与云端不变。对于 `triggers` 与 `similarity`，当本地最新交易日晚于云端时直接发布。
- **仅下载云端**：只读访问云端索引与对象，不取得同步锁、不修改云端；适合手机/平板单向接收。
- **逐文件差异对比与合并**：在「分组对比 / 合并」或「策略同步」中，可逐文件查看本地与云端的行级差异（若有本地上次同步缓存，同时标出哪端发生改动），并按文件选择保留本地或采用云端后一键合并上传。策略合并时，未选中的活动策略自动另存为备份，两端历史备份自动取并集。
- **策略同步**：在机会策略页、筹码策略页顶部或「策略资产中心」手动触发，独立于榜单与配置同步。支持双向同步、整包上传、整包下载及逐文件差异对比合并，覆盖或合并前自动备份被替换的本地活动策略。
- **自选同步**：启动时检查一次云端，本地变动或云端有更新时同步；两端冲突时在自选同步弹窗选择上传、下载或合并（按股票代码并集去重，本地非空字段优先）。
- **数据库快照保护**：接收 `triggers` 时，仅当本地所有结果日期均使用同一策略快照时才按日期更新；策略不同或来源未知时要求明确确认整库替换，替换前不创建数据库备份。所有表在同一事务中校验并恢复。
- **限流与并发安全**：进程内共享 16 次突发额度、每 3.2 秒恢复 1 次的请求预算；写入使用强 ETag + `If-Match` 与十分钟租约锁，首次初始化使用 `.bootstrap_v2/` 排他目录。

## 验证与测算

- 最小单元测试：`CARGO_INCREMENTAL=0 LD_LIBRARY_PATH=/usr/local/lib cargo test -p lianghua-app-facade cloud_sync --lib -- --test-threads=1`
- 命令行本机测算（不上传）：`LD_LIBRARY_PATH=/usr/local/lib cargo run -p lianghua-app-facade --bin cloud_sync_diagnostics -- estimate <source目录> <本机应用目录>`
- 真实服务小数据诊断：`LD_LIBRARY_PATH=/usr/local/lib cargo run -p lianghua-app-facade --bin cloud_sync_diagnostics -- test <WebDAV配置JSON文件>`（仅允许 `lhtest-` 开头的临时子目录）
- Android 打包沿用内置 DuckDB parquet 扩展与固定工具链：`cd ui/lianghua_web/src-tauri && ulimit -s 131072 && cargo tauri android build --ci --target aarch64 --apk`
