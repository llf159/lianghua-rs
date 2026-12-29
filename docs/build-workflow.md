# Linux 与 Android 构建工作流

本文记录本仓库在 Linux 环境下串行构建桌面端（`.deb`）与 Android（`aarch64` APK）的标准流程、环境依赖、产物路径及常见注意点。涉及 Gradle/JNI/栈上限等长期工程取舍的细则见 [Tauri 工程取舍](../ui/lianghua_web/src-tauri/AGENTS.md)。

## 执行原则

- Linux 与 Android 构建共用 `target/` 锁和 `ui/lianghua_web/dist/` 输出目录，按顺序**串行执行**。
- 涉及大体积 release 构建前，先确认根分区 `/` 与工作区磁盘剩余空间充足。
- 保持 `ui/lianghua_web/src-tauri/gen/android` 现有手工配置（Gradle、daemon JVM、rustls verifier），需要升级模板时在临时副本逐文件对比合并。

## 环境检查

```bash
rustc --version
cargo --version
rustup target list --installed
cargo tauri --version
node --version
npm --version
echo "ANDROID_HOME=${ANDROID_HOME:-} NDK_HOME=${NDK_HOME:-} JAVA_HOME=${JAVA_HOME:-}"
df -h / .
```

本机已验证基线（2026-12-29）：

| 组件 | 已验证版本 / 路径 |
| --- | --- |
| Rust / Cargo | `1.100.1`（含 `x86_64-unknown-linux-gnu`、`aarch64-linux-android`） |
| Tauri CLI | `2.12.4` |
| Node / npm | `v24.14.0` / `11.9.0` |
| DuckDB (Linux) | `/usr/local/lib/libduckdb.so`（2.0.1，`.cargo/config.toml` 已配 `-L native=/usr/local/lib`） |
| JDK | `/home/lmingyuanl/.local/share/jdks/openjdk-21`（OpenJDK `21.0.12`） |
| Android SDK / NDK | `/home/lmingyuanl/Android/Sdk` / NDK `28.2.13676358` |
| Gradle JVM 配置 | `gen/android/gradle/gradle-daemon-jvm.properties` 固定 Java 21，本机路径存于 `~/.gradle/gradle.properties` |

## 1. 构建 Linux Release 包（`.deb`）

```bash
cd ui/lianghua_web
npm run tauri -- build --ci --bundles deb
```

说明：
- 该命令会自动执行 `beforeBuildCommand`（`tsc -b && vite build`），再编译 Rust workspace 中的 `app`（`opt-level = 3`、`lto = "fat"`、`codegen-units = 1`）。
- 仅打 `--bundles deb` 可跳过当前 Linux 环境非必需的 AppImage/RPM 打包步骤。
- 产物路径：`target/release/bundle/deb/mingyuan-lianghua_<version>_amd64.deb`（`0.4.0` 实测约 `16M`，热缓存耗时约 `6m28s`）。

## 2. 构建 Android Release APK（`aarch64`）

```bash
export ANDROID_NDK_HOME="${ANDROID_NDK_HOME:-$NDK_HOME}"
export PATH="$ANDROID_NDK_HOME/toolchains/llvm/prebuilt/linux-x86_64/bin:$PATH"
ulimit -s 131072
cd ui/lianghua_web
npm run tauri -- android build --ci --target aarch64 --apk
```

说明：
- `ANDROID_NDK_HOME` 与 NDK `bin` 目录在部分 shell 中未默认导出，执行前显式补齐。
- `ulimit -s 131072` 用于配合 `.cargo/config.toml` 的 `RUST_MIN_STACK=268435456`，预防 LLVM release 优化线程栈溢出。
- 当前未配置 `gen/android/keystore.properties`，release 产物为未签名 APK；产物名虽在 `universal/release/` 下，实际仅打包 `lib/arm64-v8a/libapp_lib.so` 与 `libc++_shared.so`。
- 产物路径：`ui/lianghua_web/src-tauri/gen/android/app/build/outputs/apk/universal/release/app-universal-release-unsigned.apk`（`0.4.0` 实测约 `114M`，热缓存耗时约 `4m20s`）。

如需 Debug APK，追加 `--debug`：

```bash
cd ui/lianghua_web
npm run tauri -- android build --ci --debug --target aarch64 --apk
```

## 3. 产物验证

```bash
ls -lh target/release/bundle/deb/mingyuan-lianghua_0.4.0_amd64.deb \
  ui/lianghua_web/src-tauri/gen/android/app/build/outputs/apk/universal/release/app-universal-release-unsigned.apk
unzip -l ui/lianghua_web/src-tauri/gen/android/app/build/outputs/apk/universal/release/app-universal-release-unsigned.apk | grep 'lib/'
```

## 4. 安装到本机与 Android 设备

### Linux 安装

```bash
pkexec dpkg -i target/release/bundle/deb/mingyuan-lianghua_0.4.0_amd64.deb
```

### Android 签名与覆盖安装

本机已连接的 `4edbfd88`（`25091RP04C`）上安装的 `com.mingyuan.lianghua` 使用 AOSP `testkey` 签名（SHA-1: `61ed377e85d386a8dfee6b864bd85b0bfaa5af81`，SHA-256: `a40da80a59d170caa950cf15c18c454d47a39b26989d8b640ecd745ba71bf5dc`）。密钥已缓存在 `~/.android/aosp-testkey/`（`testkey.pk8` 与 `testkey.x509.pem`），可直接覆盖安装并保留设备数据：

```bash
export PATH="$JAVA_HOME/bin:$PATH"
KEY_DIR="$HOME/.android/aosp-testkey"
BUILD_TOOLS="$ANDROID_HOME/build-tools/36.0.0"
APK_DIR="ui/lianghua_web/src-tauri/gen/android/app/build/outputs/apk/universal/release"

"$BUILD_TOOLS/zipalign" -f -p 4 "$APK_DIR/app-universal-release-unsigned.apk" "$APK_DIR/app-universal-release-aligned.apk"
"$BUILD_TOOLS/apksigner" sign \
  --key "$KEY_DIR/testkey.pk8" \
  --cert "$KEY_DIR/testkey.x509.pem" \
  --out "$APK_DIR/app-universal-release-signed.apk" \
  "$APK_DIR/app-universal-release-aligned.apk"
rm -f "$APK_DIR/app-universal-release-aligned.apk"
"$BUILD_TOOLS/apksigner" verify --print-certs "$APK_DIR/app-universal-release-signed.apk"
adb install -r "$APK_DIR/app-universal-release-signed.apk"
```

注意：`~/.android/debug.keystore` 与 AOSP `testkey` 指纹不同（`debug.keystore` 为 `56:82:D6:78:...`），混用会触发 `INSTALL_FAILED_UPDATE_INCOMPATIBLE`。若本机缺失 `aosp-testkey`，可从 `aosp-mirror/platform_build` 的 `target/product/security/` 重新获取 `testkey.pk8` 与 `testkey.x509.pem`。

## 已知构建告警与边界

- AGP 9 仍提示 `applicationVariants` / `testVariants` / `unitTestVariants` / `libraryVariants` 为旧 DSL API，依赖 `gen/android/gradle.properties` 中的 `android.builtInKotlin=false` 与 `android.newDsl=false`，当前为预期兼容状态。
- `lint.checkReleaseBuilds=false` 临时绕过 Tauri Gradle 脚本的 Release lint 内部崩溃，R8/ProGuard 仍保持开启。
- Android Release APK 默认未签名；如需直接安装或分发，需额外配置签名密钥或在本机用 `apksigner` / `keystore.properties` 签名。
- 磁盘占用参考（2026-12-29）：`target/` 约 `64G`、`~/.gradle` 约 `8.1G`、`~/.cargo` 约 `4.3G`。
