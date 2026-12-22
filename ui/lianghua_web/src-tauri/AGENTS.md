后续 agents 请继续维护本文件，只记录难以从代码理解的工程取舍；首次设计与普通 bug 修复不记。

- `[WEBKIT_DMABUF]` Linux WebKitGTK 2.52.6、Mesa 26 与 AMD Renoir 曾被认为在 DMA-BUF 路径下退出崩溃 -> 启动入口保留系统默认 DMA-BUF 路径，允许外部显式设置 `WEBKIT_DISABLE_DMABUF_RENDERER=1` | Ubuntu 26.04 的 WebKitGTK 2.52.6-0ubuntu0.26.04.2、Mesa 26.2.4 与 Renoir 已覆盖窗口最大化、下载/计算页分区切换、页面往返及正常关闭且稳定；其他图形驱动组合崩溃时可临时用该变量启动验证。
- `[WEBVIEW_RECOVERY]` Linux 主界面 WebKit 子进程崩溃后 Rust 任务可能仍运行，重启应用会中断后台任务 -> 主 WebView 崩溃后延迟 250/500/1000 ms 重载，距上次崩溃满 60 秒重置预算，连续失败弹原生对话框 | 保留后台生命周期；短退避供 WebKit 处理退出事件，并限制崩溃循环。
- `[DATA_TASK_CANCEL]` 正式库体积大且跨库任务分批提交，完整撤回需保存大量旧数据 -> 数据任务仅在检查点停止并保留已提交结果，研究任务仅撤回本次独立存档；行情及计算单通道，基本面和股东人数各一独立通道，三者共享数据执行读锁，研究任务持独占锁；每日工作流以父子停止标记串行执行阶段 | 避免取消时复制大型数据库及将停止视为整轮原子回滚；网络请求或单次 SQL 返回后退出；阶段间空闲超 5 分钟自动释放会话，执行中阶段不受空闲计时影响。
- `[RESEARCH_CANCEL_RACE]` 研究任务停止或撤回可能与结果提交同时发生 -> 取消请求与进入提交竞争同一原子状态，提交开始后拒绝新请求；停止保留已取消运行记录，撤回清理半成品后删除本次记录 | 避免界面显示撤回成功后后台提交；已进入提交的任务等待完成后再由用户管理存档。
- `[ANDROID_RUST_STACK]` Android release 的 LLVM 优化在 Rust 1.95.0 下因编译线程栈不足触发 SIGSEGV -> `rust-toolchain.toml`、Android CI 与本机 `cargo-tauri` 统一使用 stable，保留 `RUST_MIN_STACK=134217728` 与 131072 KiB shell 栈上限 | 按用户要求仅保留最新稳定工具链，并保留旧版 LLVM 栈溢出保护；新版是否仍需保护及 Android 构建兼容性尚未验证。
- `[WEB_LOGIN_FALLBACK]` 东财人工验证后外部浏览器恢复，但 Rust 直连仍在 TLS 握手断开，复制 Cookie 无法保证复用验证状态 -> 独立 WebView 手动验证，同窗口官网 EventSource 作为 Rust 试拉失败后的后备；首个完整快照后立即关闭订阅并复用 Rust 严格解析，单股探测成功后才接入补齐；远程页面无应用 IPC 权限 | 保留浏览器会话与网络栈，代价为补齐期间保留验证 WebView；桌面关闭按钮仅隐藏窗口，再次打开恢复；每 200ms 读取异步结果、请求 12 秒超时，沿用后台源限速和监控暂停，验证码不自动处理；Android 验证页使用独立 singleInstance task，返回按钮与系统返回键仅切回监控，避免 MainActivity 的 singleTask 回栈清除验证页；Tao 的 `set_focus` 在 Android 未实现，重新显示须走原生活动 Intent。
- `[COMPUTE_WAKE_LOCK]` 长时间相似度计算被桌面电源策略视为空闲，移动页面可能被系统自动释放唤醒锁 -> Linux 计算使用 `systemd-inhibit --what=idle:sleep`，结束由 RAII 释放，失败仅记录警告；移动 WebView 使用页面级 Screen Wake Lock，重新可见时申请、计算结束释放 | 临时可释放，避免永久电源配置与常驻移动电源权限；申请失败不阻断计算。
- `[ANDROID_JVM_PIN]` Snap 的 Android Studio/JBR 自动升级可能改变构建 JVM，旧组合曾出现 Java 25 HotSpot 崩溃 -> `gen/android/gradle/gradle-daemon-jvm.properties` 固定 daemon 为 Java 21，JDK 路径仅存于用户级 `~/.gradle/gradle.properties`，CI 使用 Temurin 21 | 构建 JVM 独立于 IDE 更新，仓库不写机器路径或 Snap revision 路径；下次先在 `gen/android` 执行 `./gradlew --version` 与 `./gradlew help --no-daemon`，缺少 Java 21 时安装 JDK 21 并更新用户级 Gradle JDK 路径；候选 JVM 连续通过 Debug/Release 且不再产生 `hs_err_pid*.log` 后才考虑解除固定。
- `[ANDROID_KOTLIN_DSL]` AGP 9 默认内置 Kotlin，与工程及插件使用的 `org.jetbrains.kotlin.android` 冲突 -> 保留 `android.builtInKotlin=false` 与 `android.newDsl=false` | 以旧插件/DSL 兼容现有 Tauri Android 工程；生成模板与全部插件完成迁移后单独撤销并验证。
- `[CONSUMER_RULES_FILTER]` 锁定插件的 Android 发布包曾声明未携带的 `consumer-rules.pro`，导致 Release 合并失败 -> 根 `build.gradle.kts` 仅过滤不存在的 library consumer ProGuard 文件 | 缩小绕过范围并保留已有规则与 R8；插件升级且实际解析包携带所声明文件后，删除 `LibraryExtension` import 与过滤块，仅验证一次 aarch64 Release APK；仍缺文件则恢复并定位插件。
- `[RELEASE_LINT_BYPASS]` Release lint 分析字符串形式应用的 Tauri Gradle 脚本时内部崩溃，报 `findFirCompiledSymbol only works on compiled declarations` -> 暂时保留 `lint.checkReleaseBuilds=false` | 绕过分析器故障以允许打包，代价为失去 Release lint 阻断，R8/ProGuard 仍开启；回收时先改为 `apply(from = file("tauri.build.gradle.kts"))`，再删除 lint 绕过并验证一次 aarch64 Release APK；同类内部崩溃仍存在时恢复。
- `[ANDROID_TEMPLATE_MIGRATION]` Tauri 生成的 `gen/android` 已含 Gradle、daemon JVM 与 rustls verifier 等人工迁移，直接重新初始化会覆盖配置 -> 升级模板时在临时 worktree/副本生成后逐文件比较，一次仅撤销一个兼容项 | 增加人工比较成本，保留既有取舍并可定位失败来源；`BuildTask` 的 `ExecOperations` 已是 Gradle 9 API 适配，不作为临时绕过撤销。

兼容项的窄范围验证命令（按本次撤销项只选所需构建）：

```bash
cd ui/lianghua_web/src-tauri
cargo tauri android build --ci --debug --target aarch64 --apk
cargo tauri android build --ci --target aarch64 --apk
```

- `[WAREHOUSE_FS_SCOPE]` 外接数据仓库不在 `$APPDATA` 作用域内，符号链接经 canonicalize 后仍落在外界 -> 启动时按实际仓库根目录调用 `fs_scope().allow_directory`，前端文件操作传绝对路径，前后端共用 `warehouse_root` 入口 | 运行时限定实际目录，避免扩大静态全局文件权限及页面与后台读写不同仓库；仅修改 capabilities 或创建符号链接无法解决 `PathForbidden`。
- `[WAREHOUSE_MOVE_COPY]` 移动数据仓库可能跨文件系统，rename 不适用，复制时数据库连接仍可能写入 -> 复制后校验文件数与总字节再切根目录，目标 `source` 非空时拒绝，不删除源目录 | 保留源数据供校验失败恢复，代价为双份磁盘空间，且校验不保证数据库内容一致快照；复制期间须停止其他页面的数据操作。
- `[CLOUD_SYNC_LOCK]` 云同步截取榜单或恢复数据库快照时，普通 IPC 下载、计算及策略保存可能同时访问同一文件 -> 普通本地 IPC 任务持 `SOURCE_ACCESS` 共享锁，普通同步仅在快照与应用下载时尝试独占，网络传输阶段释放独占锁；手动恢复从读取待保留本地内容到提交恢复持续独占 | 保留任务并行，已有任务运行时提示同步稍后重试，避免网络等待阻塞本地编辑；明确恢复时优先确保本地未同步内容在保留与替换间不被修改；新增访问仓库或持久配置的 IPC 入口继续参与此门禁。
- `[ANDROID_JNI_PIN]` Tauri/Wry 依赖 JNI 0.21，平台证书验证器 0.7 依赖不兼容的 JNI 0.22 -> 平台证书验证器固定 0.6.2 并与 Reqwest 共用，JNI 使用 0.21，`jni-sys` 固定 0.3.0 | 保留 Android 系统证书验证和现有 WebView 调用，避免两代 JNI 同时进入应用；`jni-sys` 0.3.1 经兼容层再依赖 0.4，固定 0.3.0 消除重复；Reqwest 对 0.6 与 0.7 的约束均允许，全量更新可能重新引入 0.7，发现后执行 `cargo update -p rustls-platform-verifier@0.7.1 --precise 0.6.2`；Tauri/Wry 升级后可连同验证器一起更新。
- `[RESEARCH_TASK_GATE]` 跨页面启动多个研究和模拟任务会叠加两套评分及后验内存，页面离开或进程退出可能丢失尝试记录 -> 三类研究入口共用单任务门禁，计算前创建运行日志，成功最后提交完成标记，异常由租约或下次进程识别为中断 | 以并行吞吐换取平板内存余量，旧运行不可覆盖；内容校验期间仍参与仓库独占门禁，未开启时明确不认证输入一致性；导入导出使用文件插件流而非普通路径，兼容 Android 系统文件选择器的 content URI。
- `[DOWNLOAD_STOP_CONTEXT]` 不同下载库可并行，原全局停止标记会使停止一个下载连带中断其他任务 -> 基本面和股东人数按库各限一个任务，下载主线程及 Rayon 线程池绑定各自局部停止上下文，行情及既有计算继续使用原串行上下文 | 三类下载可并发且单独停止，仍阻止研究任务与下载重叠；线程池须继承对应上下文，避免落回全局停止标记。
- `[LOGIN_PROVIDER_UNIFY]` 东财网页登录请求与窗口实现绑定，新增雪球、同花顺后复制整套会话会使登录、暂停和 Android 回栈行为分叉 -> 统一登录窗口、状态查询、单股探测后启用和停用命令，保留原东财命令包装；网页请求复用 provider 的 URL/请求头/请求体定义；Rust 试拉失败后东财网页回退使用 EventSource，另两源使用带 credentials 的 Fetch；Android 三个来源各用独立 singleInstance task，共用原生返回行为 | Cookie 以 WebView 存储为准，启用时经原生接口按目标 URL 读取（含 HttpOnly），仅在 Rust 内存保存快照，携带网页 User-Agent 试拉，成功复用该源 HTTP 连接，失败再试 WebView；Cookie 不写日志或暴露前端；远程窗口无应用 IPC 权限，前端仅指定来源和股票代码；探测成功仅代表分时可用；网页回退受浏览器跨域规则约束，启用前探测会暴露 CORS 或验证失效；停用保留登录窗口并回到原 HTTP 路径；各源启用代次防止迟到探测覆盖后续停用，12 秒网页超时与 200ms 轮询沿用原东财配置；传输仅在启用时选择并返回实际类型及降级原因；不逐股双发或读取浏览器 Cookie，Cookie 过期或网页刷新后需重新启用更新快照；东财实测匿名 Rust 请求可成功，也曾出现连接阶段超时；REST 端点会 302 到 `push2delay`，仅跟随来源域内 HTTPS 跳转（最多五跳），不以单次成功或失败判定必须登录或固定 TLS 不兼容。
