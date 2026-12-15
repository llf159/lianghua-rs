# Tauri crate 取舍

后续 agents 修改本组件时请继续维护本文件，只记录难以从代码理解的工程取舍；首次设计和普通 bug 修复不记，没有合适记录时不要硬写。

- 问题：Linux 的 WebKitGTK 2.52.6、Mesa 26 与 AMD Renoir 曾被认为在 DMA-BUF 路径下退出时崩溃，旧启动入口因此默认设置 `WEBKIT_DISABLE_DMABUF_RENDERER=1`；解决方案选择：启动入口保留系统默认的 DMA-BUF 路径，并继续允许外部显式设置该环境变量；解释：在当前 Ubuntu 26.04 的 WebKitGTK 2.52.6-0ubuntu0.26.04.2、Mesa 26.2.4 与 Renoir 上，已复现窗口最大化、下载/计算页分区切换、页面往返和正常关闭，均稳定；遇到其他图形驱动组合崩溃时可临时用 `WEBKIT_DISABLE_DMABUF_RENDERER=1` 启动验证。

- 问题：Linux 主界面的 WebKit 子进程崩溃后，Rust 任务仍可能在运行，重启应用会中断后台任务；解决方案选择：主 WebView 崩溃后延迟 250/500/1000 ms 重载，距上次崩溃满 60 秒重置预算，连续失败则弹原生对话框；解释：保留后台生命周期，短退避让 WebKit 处理完退出事件，限制连续重载以避免崩溃循环。

- 问题：正式库体积大、跨库任务分批提交，完整撤回需要保存大量旧数据；解决方案选择：数据任务只支持在检查点停止并保留已提交结果，不创建数据库撤回快照；研究任务仅撤回本次独立存档。行情及计算任务保持单通道，基本面和股东人数各有独立通道，三者共享数据执行读锁、研究任务持独占锁；每日工作流通过父子停止标记串行执行阶段；解释：避免为取消复制大型数据库，以及把“停止”误当作整轮原子回滚；网络请求或单次 SQL 仍需返回后退出。工作流阶段间空闲超过 5 分钟自动释放会话，防止 WebView 离开后一直占用执行门禁，正在执行的阶段不受该空闲计时影响。

- 问题：研究任务的停止或撤回可能与结果提交同时发生；解决方案选择：取消请求与进入提交使用同一原子状态竞争，提交开始后拒绝新的请求；停止保留已取消的运行记录，撤回在清理半成品后删除本次记录；解释：避免界面显示撤回成功但后台随后提交结果，已进入提交的任务需要等待完成后再由用户管理存档。

- 问题：Android release 的 LLVM 优化在 Rust 1.95.0 下会因编译线程栈不足触发 SIGSEGV；解决方案选择：`rust-toolchain.toml`、Android CI 和本机 `cargo-tauri` 入口统一使用 stable，并保留 `RUST_MIN_STACK=134217728` 与 131072 KiB 的 shell 栈上限；解释：按用户要求只保留最新稳定工具链，同时保留针对旧版 LLVM 栈溢出的保护；新版是否仍需要该保护及 Android 构建兼容性尚未验证。

- 问题：此前东财人工验证后外部浏览器恢复，但 Rust 直连仍在 TLS 握手阶段断开，复制 Cookie 不能保证复用验证状态；解决方案选择：用户在独立 WebView 手动验证，保留同窗口官网 EventSource 作为 Rust 试拉失败后的后备，取得首个完整快照后立即关闭订阅并复用 Rust 严格解析，只在单股探测成功后接入补齐，不向远程页面授予应用 IPC 权限；解释：保留浏览器会话与网络栈，代价是补齐期间必须保留验证 WebView；桌面关闭按钮仅隐藏窗口以保留会话，再次打开恢复显示；每 200ms 读取一次异步结果、请求 12 秒超时，平衡 WebView 调度开销与补齐延迟，仍沿用后台源限速和监控暂停行为，不自动处理验证码。Android 验证页放在独立 singleInstance task，返回按钮和系统返回键只切回监控，避免 MainActivity 的 singleTask 回栈清掉验证页；Tao 的 set_focus 在 Android 未实现，重新显示验证页须走原生活动 Intent。

- 问题：长时间相似度计算会被桌面电源策略视为空闲，移动页面又可能被系统自动释放唤醒锁；解决方案选择：Linux 计算期间使用 systemd-inhibit --what=idle:sleep，结束由 RAII 释放，申请失败只记录警告；移动 WebView 使用页面级 Screen Wake Lock，重新可见时再申请、计算结束释放；解释：以临时、可释放的申请避免改永久电源配置或申请常驻移动电源权限，申请失败不阻断计算。

- 问题：Snap 的 Android Studio/JBR 自动升级可能改变实际构建 JVM，旧组合曾出现 Java 25 HotSpot 崩溃；解决方案选择：gen/android/gradle/gradle-daemon-jvm.properties 将 daemon 固定为 Java 21，JDK 路径只放用户级 ~/.gradle/gradle.properties，CI 使用 Temurin 21；解释：让构建 JVM 独立于 IDE 更新，不把机器路径或会被 Snap 清理的 revision 路径写进仓库。下次先在 gen/android 执行 ./gradlew --version 和 ./gradlew help --no-daemon；若找不到 Java 21，安装 JDK 21 并更新用户级 Gradle 的 JDK 路径。只有候选 JVM 连续通过 Debug/Release 且不再产生 hs_err_pid*.log 时才考虑解除固定。

- 问题：AGP 9 默认内置 Kotlin 与当前工程及插件使用的 org.jetbrains.kotlin.android 冲突；解决方案选择：保留 android.builtInKotlin=false 与 android.newDsl=false；解释：以继续使用旧插件/DSL 为代价兼容现有 Tauri Android 工程，只有生成模板和全部插件都完成迁移后才单独撤销并验证，不能仅因 Tauri 版本升级就删除。

- 问题：锁定插件的 Android 发布包曾声明未携带的 consumer-rules.pro，Release 合并因此失败；解决方案选择：根 build.gradle.kts 仅过滤不存在的 library consumer ProGuard 文件；解释：缩小绕过范围，保留已有规则与 R8。升级插件并确认实际解析包已携带所声明文件后，删除 LibraryExtension import 与过滤块，只验证一次 aarch64 Release APK；若仍缺文件，恢复该项并定位具体插件。

- 问题：Release lint 曾在分析字符串形式应用的 Tauri Gradle 脚本时内部崩溃，报 findFirCompiledSymbol only works on compiled declarations；解决方案选择：暂时保留 lint.checkReleaseBuilds=false；解释：绕过分析器故障以允许打包，代价是失去 Release lint 阻断，R8/ProGuard 仍开启。回收时先改为 apply(from = file("tauri.build.gradle.kts"))，再删除 lint 绕过并验证一次 aarch64 Release APK；同类内部崩溃仍存在时恢复该项。

- 问题：Tauri 生成的 gen/android 已包含 Gradle、daemon JVM 与 rustls verifier 等人工迁移，直接重新初始化会覆盖这些配置；解决方案选择：升级模板时在临时 worktree/副本生成后逐文件比较，一次只撤销一个兼容项；解释：增加迁移时的人工比较成本，换取已有取舍不丢失及失败来源可定位。BuildTask 的 ExecOperations 已是 Gradle 9 API 适配，不作为临时绕过撤销。

- 问题：外接数据仓库不在 $APPDATA 作用域内，符号链接也会经 canonicalize 落到作用域外；解决方案选择：启动时根据实际仓库根目录调用 fs_scope().allow_directory，前端文件操作传绝对路径，前后端共用 warehouse_root 入口；解释：以运行时限定实际目录替代扩大静态全局文件权限，避免页面与后台读写不同仓库；仅修改 capabilities 或创建符号链接不能解决 PathForbidden。

- 问题：移动数据仓库可能跨文件系统，rename 不适用，而复制时数据库连接仍可能写入；解决方案选择：复制后校验文件数与总字节再切根目录，目标 source 非空时拒绝，不删除源目录；解释：保留源数据以便校验失败时恢复，代价是占用双份磁盘空间，且该校验不保证数据库内容的一致快照；复制期间须停止其他页面的数据操作。

兼容项的窄范围验证命令（按本次撤销项只选所需构建）：

```bash
cd ui/lianghua_web/src-tauri
cargo tauri android build --ci --debug --target aarch64 --apk
cargo tauri android build --ci --target aarch64 --apk
```

- 问题：云同步截取榜单或恢复数据库快照时，普通 IPC 下载、计算及策略保存可能同时访问同一文件；解决方案选择：普通本地 IPC 任务持 SOURCE_ACCESS 共享锁，普通同步只在快照与应用下载时尝试独占，网络传输阶段释放独占锁；手动恢复从读取待保留的本地内容到提交恢复持续独占；解释：保留原有任务之间的并行，让同步在已有任务运行时提示稍后重试，避免普通同步长期网络等待阻塞本地编辑；明确恢复时则优先确保本地未同步内容不会在保留和替换之间被修改。新增访问仓库或持久配置的 IPC 入口需要继续参与此门禁。


- 问题：Tauri/Wry 仍依赖 JNI 0.21，而平台证书验证器 0.7 依赖不兼容的 JNI 0.22；解决方案选择：平台证书验证器固定 0.6.2 并与 Reqwest 共用，JNI 使用 0.21，jni-sys 固定 0.3.0；解释：保留 Android 系统证书验证和现有 WebView 调用，避免两代 JNI 同时进入应用；jni-sys 0.3.1 通过兼容层再依赖 0.4，固定 0.3.0 才能消除重复；Reqwest 对 0.6 与 0.7 的约束均允许，全量更新可能重新引入 0.7；发现后执行 `cargo update -p rustls-platform-verifier@0.7.1 --precise 0.6.2`。待 Tauri/Wry 升级后可连同验证器一起更新。

- 问题：跨页面启动多个研究和模拟任务会叠加两套评分及后验内存，页面离开或进程退出又可能丢失尝试记录；解决方案选择：三类研究入口共用单任务门禁，计算前创建运行日志，成功最后提交完成标记，异常由租约或下次进程识别为中断；解释：以研究任务并行吞吐换取平板内存余量，旧运行保持不可覆盖；内容校验期间仍参与仓库独占门禁，未开启时明确不认证输入一致性。导入导出用文件插件流而非普通路径，兼容Android系统文件选择器的content URI。

- 问题：不同下载库可并行，但原先全局停止标记会让停止其中一个下载连带中断其他任务；解决方案选择：基本面和股东人数按库各限一个任务，下载主线程及 Rayon 线程池绑定各自局部停止上下文，行情及既有计算继续使用原串行上下文；解释：允许三类下载并发且单独停止，仍阻止研究任务与下载重叠；线程池必须继承对应上下文，不能落回全局停止标记。

- 问题：东财网页登录请求与窗口实现绑定，新增雪球、同花顺后复制整套会话会使登录、暂停和 Android 回栈行为各自分叉；解决方案选择：统一登录窗口、状态查询、单股探测后启用和停用命令，保留原东财命令包装；网页请求复用 provider 的 URL/请求头/请求体定义，Rust 试拉失败后，东财网页回退仍使用 EventSource，另两源网页回退使用带 credentials 的 Fetch；Android 三个来源各用独立 singleInstance task，共用原生返回行为；解释：Cookie 以 WebView 存储为准，启用时通过原生接口按目标 URL 读取（包含 HttpOnly）并仅在 Rust 内存中保存快照，携带网页 User-Agent 试拉，成功则复用该源 HTTP 连接，失败再试 WebView；Cookie 不写日志或暴露给前端。远程窗口不授予应用 IPC 权限，前端只指定来源和股票代码，不能指定任意请求 URL；探测成功仅代表分时可用，不声称已经登录。网页回退仍受浏览器跨域规则约束，启用前探测会暴露 CORS 或验证失效；停用保留登录窗口，回到原 HTTP 路径。各源启用代次防止迟到的探测覆盖后来的停用操作，12 秒网页超时和 200ms 轮询沿用原东财配置。传输仅在启用时选择，并返回实际类型及降级原因；不逐股双发或读取浏览器 Cookie，以减少请求及 UI 调度成本，Cookie 过期或网页刷新后需要重新启用来更新快照。东财实测匿名 Rust 请求可成功，也出现过连接阶段超时；其 REST 端点会 302 到 push2delay，因此仅跟随来源域内 HTTPS 跳转（最多五跳），不以一次成功或失败判定必须登录或固定 TLS 不兼容。
