# MQ Mock Hub

<img src="assets/icon-256.png" alt="MQ Mock Hub 图标" width="128" height="128" align="right" />

用 Rust（egui / eframe）编写的桌面工具：从文本文件读取 mock 报文（每行一条），按固定间隔逐行循环发送到消息队列。
支持配置多个 MQ 连接、每个连接下配置多个 mock 任务，所有配置以 JSON 保存。初版支持 **Kafka**（基于 librdkafka）。

![界面截图](docs/screenshot.png)

## 下载运行（免编译）

到 [Releases](https://github.com/webuilder/mq-mock-hub/releases) 下载最新版本，无需安装 Rust 或 Kafka 客户端：

| 文件 | 说明 |
| --- | --- |
| `mq-mock-hub-vX.Y.Z-windows-x64.zip` | **Windows 推荐**。含 `mq-mock-hub.exe`、`sample-data/` 示例数据、README 和 `docker-compose.yml`，解压后双击 exe 即可运行 |
| `mq-mock-hub-vX.Y.Z-macos-universal.zip` | **macOS 推荐**（Apple Silicon 与 Intel 通用）。含 `MQ Mock Hub.app`（示例数据已内嵌）、README 和 `docker-compose.yml`，解压后拖到「应用程序」即可 |
| `mq-mock-hub.exe` | Windows 单文件程序，不含示例数据 |
| `SHA256SUMS.txt` | 产物 SHA-256 校验和 |

- 支持 Windows 10 / 11 x64 和 macOS 11 及更高版本；配置保存在用户配置目录（Windows：`%APPDATA%\mq-mock-hub\config.json`，macOS：`~/Library/Application Support/mq-mock-hub/config.json`），不写注册表，删除该文件即可重置
- Windows 上若启动时提示缺少 `VCRUNTIME140.dll`，安装一次 [Microsoft Visual C++ 2015-2022 运行库](https://aka.ms/vs/17/release/vc_redist.x64.exe) 即可
- macOS 上首次打开会提示「无法验证“MQ Mock Hub”」（本程序没有 Apple 开发者证书）：打开「系统设置 → 隐私与安全性」，在「安全性」下点击「仍要打开」；或在终端执行一次 `xattr -cr "/Applications/MQ Mock Hub.app"`
- 发布包默认只启用 PLAINTEXT / SASL_PLAINTEXT；需要 SSL / SASL_SSL 请用 `--features kafka-ssl` 自行编译
- 手头没有 Kafka？解压目录自带 `docker-compose.yml`（macOS 在 `.app` 旁边），执行 `docker compose up -d` 即可启动一个本地单节点 Kafka（见下文「启动本地 Kafka（Docker）」）

## 功能

- **多连接**：可创建多个 Kafka 连接（broker 列表、PLAINTEXT / SSL / SASL_PLAINTEXT / SASL_SSL、SASL 账号密码），支持「测试连接」和刷新 Topic 列表
- **多任务**：每个任务指定所属连接、数据文件、Topic、发送间隔，可启动 / 停止 / 重启 / 复制 / 删除，也可「启动全部」「停止全部」
- **发送间隔**：预设 0.5 秒 / 1 秒 / 2 秒 / 5 秒，或自定义（毫秒，50 ms ~ 24 小时）
- **循环发送**：数据文件按行依次发送，发到末尾后回到第一行继续；每条报文同步等待 broker 确认后再计时下一条
- **实时状态**：已发送 / 失败数、当前轮次、下一行、最近报文、最近错误，以及每个任务的运行日志（保留最近 200 条）
- **自动运行**：任务可勾选「程序启动时自动开始」
- **配置持久化**：连接与任务全部保存在 JSON 配置文件中，支持打开其它配置、另存为；关闭窗口时自动保存未保存的修改
- **界面偏好**：主题可跟随系统 / 浅色 / 深色（顶栏右侧随时切换）；下方「运行状态」分栏可拖动上边线调整高度并自动记住，也可一键「恢复自动高度」（自动时按上方内容高度分配，没有选中任务则收成一条）
- **分区引导**：主界面按操作顺序分成三张带序号的卡片——① Mock 任务列表、② 所选任务的任务配置、③ 所选任务的运行状态——标题旁各有一句说明，选中任务后下方两张卡片随之切换
- 架构上预留了 MQ 类型枚举（`BrokerKind`），后续可扩展 RocketMQ / RabbitMQ 等

## 环境要求

| 组件 | 说明 |
| --- | --- |
| Rust 工具链 | 建议 1.88 或更高（已在 1.100.1 stable-x86_64-pc-windows-msvc 验证；发版流程在 Windows 与 macOS 的 GitHub Actions runner 上编译） |
| Windows：Visual Studio Build Tools（含「使用 C++ 的桌面开发」工作负载）+ CMake 3.x（同时装有 Visual Studio 2026 时需 4.1+） | rdkafka 以 `cmake-build` 特性从源码编译 librdkafka |
| macOS：Xcode Command Line Tools（`xcode-select --install`）+ CMake（`brew install cmake`） | 同上 |
| Docker Desktop（可选） | 用于一键启动本地 Kafka |

Windows 上如果既安装了 Visual Studio 2026 又使用 CMake < 4.1，cmake crate 会自动选择 CMake 不认识的 `Visual Studio 18 2026` 生成器导致编译失败。
解决办法二选一：升级 CMake 到 4.1+；或在**用户级** `~/.cargo/config.toml` 中把生成器固定为本机已安装的 VS 版本（不要写进仓库，否则在只装有 VS 2026 的机器 / CI 上会失败）：

```toml
[env]
CMAKE_GENERATOR = { value = "Visual Studio 17 2022", force = false }
```

## 构建与运行

```powershell
# 克隆后在本目录执行
cargo run                       # 开发运行（debug）
cargo build --release           # 发布构建，产物在 target\release\mq-mock-hub.exe（macOS 为 target/release/mq-mock-hub）

# 需要 SSL / SASL_SSL 时
cargo build --release --features kafka-ssl
```

> Debug 构建链接时可能出现 `LNK4098: 默认库“MSVCRTD”与其他库的使用冲突` 警告：CMake 给 librdkafka 的 Debug 配置使用了 /MDd，而 Rust 默认使用动态 CRT。
> 该警告不影响运行；Release 构建不存在此问题。
> `kafka-ssl` 特性会从源码编译 OpenSSL，Windows 上需要 Strawberry Perl 和 NASM。

## 启动本地 Kafka（Docker）

仓库自带 `docker-compose.yml`（apache/kafka 3.9，KRaft 单节点，无需 ZooKeeper，Topic 不存在时自动创建；Release 的 zip 中也包含此文件）：

```powershell
docker compose up -d                                   # 启动，宿主机地址 localhost:9092
docker compose logs -f kafka                           # 看到 "Kafka Server started" 即可

# 验证：列出 / 手动创建 topic，并消费 mq-mock-hub 发出的报文
docker exec mq-mock-hub-kafka /opt/kafka/bin/kafka-topics.sh --list --bootstrap-server localhost:9092
docker exec mq-mock-hub-kafka /opt/kafka/bin/kafka-console-consumer.sh --topic mock-orders --from-beginning --bootstrap-server localhost:9092

docker compose down            # 停止（数据保留在容器卷中）
docker compose down -v         # 停止并清除数据
```

程序首次启动时会自动生成一个指向 `localhost:9092` 的「本地 Kafka (Docker)」连接和一个示例任务，点击「启动」即可向 `mock-orders` 发送 `sample-data/orders.txt`。

## 使用步骤

1. **新建连接**：左侧「MQ 连接」→「+ 新建」，填写名称、broker 地址（如 `localhost:9092` 或 `host1:9092,host2:9092`）、安全协议；点「测试连接」确认在线后保存
2. **新建任务**：右上「+ 新建任务」，填写任务名称、所属连接、数据文件（「浏览…」选择，或直接填路径）、Topic（可从已有 Topic 下拉选择）、发送间隔
3. **启动**：在任务列表点「启动」，或在任务配置区点「启动任务」；下方「运行状态」实时显示进度与日志
4. **保存配置**：点「保存配置」或按 `Ctrl+S`；关闭窗口时若有未保存修改也会自动保存

快捷键：`Ctrl+O` 打开其它配置文件，`Ctrl+S` 保存，`Ctrl+Shift+S` 另存为。

## 配置文件

默认位置：`%APPDATA%\mq-mock-hub\config.json`（Windows；其它系统为用户配置目录下的 `mq-mock-hub/config.json`）。
也可以把配置文件路径作为第一个命令行参数传入：`mq-mock-hub.exe D:\demo\config.json`。

配置文件损坏时会把原文件备份为 `config.bak-时间戳.json` 并回退到默认配置。

```json
{
  "version": 1,
  "connections": [
    {
      "id": "conn-local",
      "name": "本地 Kafka (Docker)",
      "kind": "kafka",
      "kafka": {
        "brokers": "localhost:9092",
        "security_protocol": "plaintext"
      }
    },
    {
      "id": "conn-prod",
      "name": "生产集群",
      "kind": "kafka",
      "kafka": {
        "brokers": "kafka1:9092,kafka2:9092",
        "security_protocol": "sasl_ssl",
        "sasl": { "mechanism": "scram-sha-256", "username": "user", "password": "pass" }
      }
    }
  ],
  "jobs": [
    {
      "id": "job-orders",
      "name": "订单报文示例",
      "connection_id": "conn-local",
      "data_file": "D:/data/orders.txt",
      "topic": "mock-orders",
      "interval": "1s",
      "auto_start": true
    },
    {
      "id": "job-payments",
      "name": "支付回调",
      "connection_id": "conn-local",
      "data_file": "D:/data/payments.txt",
      "topic": "mock-payments",
      "interval": { "custom": { "millis": 300 } },
      "auto_start": false
    }
  ],
  "selected_connection_id": "conn-local",
  "selected_job_id": "job-orders",
  "ui": { "theme": "system" }
}
```

字段说明：

- `security_protocol`：`plaintext` / `ssl` / `sasl_plaintext` / `sasl_ssl`；SASL 时需要 `sasl`（`mechanism`：`plain` / `scram-sha-256` / `scram-sha-512`）
- `interval`：`"500ms"` / `"1s"` / `"2s"` / `"5s"`，或自定义 `{"custom":{"millis":300}}`
- `auto_start`：程序启动或加载该配置时自动开始发送
- `ui.theme`：`system`（跟随系统）/ `light`（浅色）/ `dark`（深色），省略时跟随系统
- `ui.bottom_pane_height`：下方「运行状态」分栏的高度（像素）；省略即按内容自适应。在界面上拖动分隔条时会自动写入，点「恢复自动高度」会删除该项
- 带默认值的字段（`security_protocol`、`interval`、`auto_start`、`version` 等）可以省略

## 数据文件格式

UTF-8 文本（允许 BOM），**每行一条报文**，行尾空白会被去掉，空行会被忽略；文件内容不限格式（JSON、CSV、XML、任意字符串）。
程序不解析报文内容，原样作为 Kafka 消息体（value）发送。示例：

- `sample-data/orders.txt`：每行一个 JSON 订单
- `sample-data/positions.csv`：每行一条 CSV 车辆位置

## 测试

```powershell
cargo test                                                     # 单元测试（配置读写、间隔、数据文件解析、PNG 编码等）
docker compose up -d
cargo test --test kafka_roundtrip -- --ignored --nocapture    # 端到端：发送 → 消费，校验数量与顺序
```

端到端测试默认连接 `localhost:9092`，可用环境变量 `KAFKA_BROKERS` 指定其它地址。

## 项目结构

```
src/
  main.rs     程序入口（窗口、启动失败提示）
  app.rs      egui 界面：连接面板、任务列表、任务配置、运行状态与日志
  config.rs   连接 / 任务 / 间隔数据模型，JSON 读写与损坏恢复
  kafka.rs    librdkafka 客户端配置、同步生产者、元数据探测
  runner.rs   任务发送线程与运行状态、数据文件读取
  fonts.rs    中文字体加载（跟随系统）
  icon.rs     应用图标：窗口标题栏 / 任务栏图标（Windows 用 exe 内嵌 ico 的各尺寸帧）
  util.rs     文本预览、时间格式化、PNG 编码、panic 记录
tests/
  kafka_roundtrip.rs   端到端测试（需要本地 Kafka）
assets/                应用图标：icon.ico（exe）、icon-64.png（窗口）、icon-256.png（文档）、macos.iconset（.app）
tools/make_icon.py     生成上述图标文件（见下文「应用图标」）
build.rs               Windows 构建脚本：把图标和版本信息编译进 exe 资源
sample-data/           示例数据文件
.github/workflows/release.yml  标签触发的自动构建（Windows + macOS）与发版
docker-compose.yml     本地 Kafka
```

## 发布新版本

仓库内置 GitHub Actions（`.github/workflows/release.yml`）：推送 `v*` 格式的标签后，会自动在 Windows 上编译、运行测试、打包，同时在 macOS 上分别原生编译 Apple Silicon 与 Intel 两个架构、用 `lipo` 合并为通用二进制并打成 `.app`（ad-hoc 签名、冒烟启动一次），最后把全部产物发布到 GitHub Release。

```powershell
# 1. 更新 Cargo.toml 的 version（界面标题栏自动跟随）
# 2. 提交后打标签并推送
git tag v0.2.0
git push origin v0.2.0
```

产物：`mq-mock-hub-<tag>-windows-x64.zip`（exe + sample-data + README + docker-compose.yml）、`mq-mock-hub-<tag>-macos-universal.zip`（`MQ Mock Hub.app` + README + docker-compose.yml）、`mq-mock-hub.exe`、`SHA256SUMS.txt`。

> macOS 产物没有 Apple 开发者证书签名（Developer ID 签名 + 公证需要付费开发者账号），用户首次打开需要在「系统设置 → 隐私与安全性」中点「仍要打开」。

## 应用图标

图标源文件在 `assets/`，由 `tools/make_icon.py` 生成（图形是「MQ」字标 + 三个由淡到实的报文块和发送箭头，底板为渐变圆角方块；16 / 24px 的小尺寸帧只保留 MQ 字标，保证标题栏下清晰可辨）。各平台的使用方式：

| 文件 | 用途 |
| --- | --- |
| `assets/icon.ico` | Windows exe 文件图标（16 ~ 256px 共 7 个尺寸），由 `build.rs` 在编译时嵌入 exe；运行时窗口标题栏 / 任务栏也直接用它里面的 16 / 32px 帧 |
| `assets/icon-64.png` | 窗口图标（编译期内嵌，作为各平台的通用后备） |
| `assets/macos.iconset/` | macOS `.app` 的 Dock / Finder 图标，发版流程里用 `iconutil` 转成 `AppIcon.icns` |
| `assets/icon-256.png` | README / 文档展示 |

修改设计后重新生成（需要 Python 3 + Pillow + numpy；MQ 字标用 Windows 自带的 Segoe UI Black，其它系统可用环境变量 `MQ_ICON_FONT` 指定一个粗黑字体文件）：

```powershell
pip install pillow numpy
python tools/make_icon.py --preview   # 重新生成 assets/，并在 %TEMP%\mq-mock-hub-icon 输出多尺寸预览图
```

## 路线图

- [x] Kafka（PLAINTEXT / SSL / SASL）
- [ ] RocketMQ
- [ ] RabbitMQ
- [x] 可调的上下分栏、深色主题切换
