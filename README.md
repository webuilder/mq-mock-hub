# MQ Mock Hub

<img src="assets/icon-256.png" alt="MQ Mock Hub 图标" width="128" height="128" align="right" />

用 Rust（egui / eframe）编写的桌面工具：从文本文件读取 mock 报文（每行一条），按固定间隔逐行循环发送到消息队列。
支持配置多个 MQ 连接、每个连接下配置多个 mock 任务，所有配置以 JSON 保存。支持 **Kafka**（基于 librdkafka）与 **RabbitMQ**（基于 lapin）。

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
- Kafka 默认只启用 PLAINTEXT / SASL_PLAINTEXT；需要 SSL / SASL_SSL 请用 `--features kafka-ssl` 自行编译。RabbitMQ 的 AMQPS（TLS）在发布包里默认可用
- 手头没有消息队列？解压目录自带 `docker-compose.yml`（macOS 在 `.app` 旁边），执行 `docker compose up -d` 即可同时启动一个本地单节点 Kafka 和 RabbitMQ（见下文「启动本地 Kafka / RabbitMQ（Docker）」）
- 各版本的更新内容见 [CHANGELOG.md](CHANGELOG.md)，Release 页面也会直接写明该版本改了什么

## 功能

- **多连接**：可创建多个 Kafka 连接（broker 列表、PLAINTEXT / SSL / SASL_PLAINTEXT / SASL_SSL、SASL 账号密码）和 RabbitMQ 连接（主机、端口、虚拟主机、用户名 / 密码、AMQPS），都支持「测试连接」；Kafka 可刷新 Topic 列表，RabbitMQ 可通过管理接口刷新队列列表
- **多任务**：每个任务指定所属连接、数据文件、发送间隔和目标（Kafka 填 Topic；RabbitMQ 填 Routing Key，可选 Exchange），可启动 / 停止 / 重启 / 复制 / 删除，也可「启动全部」「停止全部」
- **RabbitMQ**：publisher confirm 确认、持久化消息（delivery_mode = 2）、断线自动重连；使用默认交换机时可勾选「自动声明队列」，队列不存在时自动创建为持久化队列；通过自定义 Exchange 发送时由绑定关系决定路由
- **发送间隔**：预设 0.5 秒 / 1 秒 / 2 秒 / 5 秒，或自定义（毫秒，50 ms ~ 24 小时）
- **循环发送**：数据文件按行依次发送，发到末尾后回到第一行继续；每条报文同步等待 broker 确认后再计时下一条
- **实时状态**：已发送 / 失败数、当前轮次、下一行、最近报文、最近错误，以及每个任务的运行日志（保留最近 200 条）
- **自动运行**：任务可勾选「程序启动时自动开始」
- **配置持久化**：连接与任务全部保存在 JSON 配置文件中，支持打开其它配置、另存为；关闭窗口时自动保存未保存的修改
- **界面偏好**：主题可跟随系统 / 浅色 / 深色（顶栏右侧随时切换）；下方「运行状态」分栏可拖动上边线调整高度并自动记住，也可一键「恢复自动高度」（自动时按上方内容高度分配，没有选中任务则收成一条）
- **分区引导**：主界面按操作顺序分成三张带序号的卡片——① Mock 任务列表、② 所选任务的任务配置、③ 所选任务的运行状态——标题旁各有一句说明，选中任务后下方两张卡片随之切换
- 架构上以 MQ 类型枚举（`BrokerKind`）区分连接类型，后续可扩展 RocketMQ 等

## 环境要求

| 组件 | 说明 |
| --- | --- |
| Rust 工具链 | 建议 1.88 或更高（已在 1.100.1 stable-x86_64-pc-windows-msvc 验证；发版流程在 Windows 与 macOS 的 GitHub Actions runner 上编译） |
| Windows：Visual Studio Build Tools（含「使用 C++ 的桌面开发」工作负载）+ CMake 3.x（同时装有 Visual Studio 2026 时需 4.1+） | rdkafka 以 `cmake-build` 特性从源码编译 librdkafka |
| macOS：Xcode Command Line Tools（`xcode-select --install`）+ CMake（`brew install cmake`） | 同上 |
| Docker Desktop（可选） | 用于一键启动本地 Kafka / RabbitMQ |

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

## 启动本地 Kafka / RabbitMQ（Docker）

仓库自带 `docker-compose.yml`（apache/kafka 3.9，KRaft 单节点，无需 ZooKeeper，Topic 不存在时自动创建；rabbitmq:3-management，带管理界面；Release 的 zip 中也包含此文件）：

```powershell
docker compose up -d                                   # 启动两个服务
docker compose logs -f kafka                           # 看到 "Kafka Server started" 即可，宿主机地址 localhost:9092
docker compose logs -f rabbitmq                        # 看到 "Time to start RabbitMQ" 即可，宿主机地址 amqp://localhost:5672

# 验证 Kafka：列出 / 手动创建 topic，并消费 mq-mock-hub 发出的报文
docker exec mq-mock-hub-kafka /opt/kafka/bin/kafka-topics.sh --list --bootstrap-server localhost:9092
docker exec mq-mock-hub-kafka /opt/kafka/bin/kafka-console-consumer.sh --topic mock-orders --from-beginning --bootstrap-server localhost:9092

# 验证 RabbitMQ：列出队列；管理界面 http://localhost:15672（guest / guest）
docker exec mq-mock-hub-rabbitmq rabbitmqctl list_queues

docker compose down            # 停止（RabbitMQ 数据保留在 rabbitmq-data 卷中）
docker compose down -v         # 停止并清除数据
```

程序首次启动时会自动生成一个指向 `localhost:9092` 的「本地 Kafka (Docker)」连接和一个示例任务，点击「启动」即可向 `mock-orders` 发送 `sample-data/orders.txt`。
要用 RabbitMQ：新建一个 RabbitMQ 类型的连接（主机 `localhost`，账号 `guest / guest`），再新建任务，Routing Key 填一个队列名（如 `mock-orders`），保持勾选「自动声明队列」，点「启动」即可。
本机已经装有 RabbitMQ（5672 / 15672 被占用）时，把 `docker-compose.yml` 里 rabbitmq 的端口映射改成 `5673:5672` / `15673:15672`，连接配置里端口填 5673、管理接口地址填 `http://localhost:15673`。

## 使用步骤

1. **新建连接**：左侧「MQ 连接」→「+ 新建」，先选 MQ 类型，再填写名称与连接参数——Kafka：broker 地址（如 `localhost:9092` 或 `host1:9092,host2:9092`）、安全协议；RabbitMQ：主机、端口（默认 5672）、虚拟主机（默认 `/`）、用户名 / 密码，可勾选 AMQPS（TLS），「管理接口地址」用于刷新队列列表（默认 `http://<主机>:15672`）。点「测试连接」确认在线后保存；之后在左侧列表点选某个连接，其卡片内会显示「编辑 / 测试连接 / 刷新 Topic（队列）/ 删除」按钮
2. **新建任务**：右上「+ 新建任务」，填写任务名称、所属连接、数据文件（「浏览…」选择，或直接填路径）、发送间隔，以及目标——Kafka 填 **Topic**（可从已有 Topic 下拉选择）；RabbitMQ 填 **Routing Key**（可从队列列表下拉选择），可选 **Exchange**（留空为默认交换机，此时 Routing Key 就是队列名；可勾选「自动声明队列」，队列不存在时自动创建为持久化队列）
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
    },
    {
      "id": "conn-rabbit",
      "name": "本地 RabbitMQ (Docker)",
      "kind": "rabbitmq",
      "rabbitmq": {
        "host": "localhost",
        "port": 5672,
        "virtual_host": "/",
        "username": "guest",
        "password": "guest",
        "tls": false,
        "management_url": ""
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
    },
    {
      "id": "job-rabbit",
      "name": "RabbitMQ 订单示例",
      "connection_id": "conn-rabbit",
      "data_file": "D:/data/orders.txt",
      "topic": "mock-orders",
      "exchange": "",
      "auto_declare": true,
      "interval": "1s",
      "auto_start": false
    }
  ],
  "selected_connection_id": "conn-local",
  "selected_job_id": "job-orders",
  "ui": { "theme": "system" }
}
```

字段说明：

- `kind`：连接类型，`kafka` / `rabbitmq`（省略为 `kafka`）；对应的连接参数分别放在 `kafka` / `rabbitmq` 字段里
- `kafka.security_protocol`：`plaintext` / `ssl` / `sasl_plaintext` / `sasl_ssl`；SASL 时需要 `kafka.sasl`（`mechanism`：`plain` / `scram-sha-256` / `scram-sha-512`）
- `rabbitmq`：`host`、`port`（省略或 0 时默认 5672，开启 `tls` 时默认 5671）、`virtual_host`（默认 `/`）、`username` / `password`（默认 `guest`）、`tls`（AMQPS，默认 `false`）、`management_url`（管理接口根地址，省略时按 `http://<host>:15672` 推算，开启 TLS 时为 `https`）
- `topic`：Kafka 任务为 Topic 名；RabbitMQ 任务为 Routing Key
- `exchange`：仅 RabbitMQ 任务使用，留空（默认）为默认交换机，此时 Routing Key 就是队列名；填写自定义交换机时由交换机与队列的绑定关系决定路由
- `auto_declare`：仅 RabbitMQ 使用默认交换机时有效，队列不存在时自动声明为持久化队列（默认 `true`）
- `interval`：`"500ms"` / `"1s"` / `"2s"` / `"5s"`，或自定义 `{"custom":{"millis":300}}`
- `auto_start`：程序启动或加载该配置时自动开始发送
- `ui.theme`：`system`（跟随系统）/ `light`（浅色）/ `dark`（深色），省略时跟随系统
- `ui.bottom_pane_height`：下方「运行状态」分栏的高度（像素）；省略即按内容自适应。在界面上拖动分隔条时会自动写入，点「恢复自动高度」会删除该项
- 带默认值的字段（`security_protocol`、`interval`、`auto_start`、`version` 等）可以省略

## 数据文件格式

UTF-8 文本（允许 BOM），**每行一条报文**，行尾空白会被去掉，空行会被忽略；文件内容不限格式（JSON、CSV、XML、任意字符串）。
程序不解析报文内容，原样作为消息体发送（Kafka 的 value / RabbitMQ 的 body）。示例：

- `sample-data/orders.txt`：每行一个 JSON 订单
- `sample-data/positions.csv`：每行一条 CSV 车辆位置

## 测试

```powershell
cargo test                                                     # 单元测试（配置读写、间隔、数据文件解析、PNG 编码等）
docker compose up -d
cargo test --test kafka_roundtrip -- --ignored --nocapture    # Kafka 端到端：发送 → 消费，校验数量与顺序
cargo test --test rabbitmq_roundtrip -- --ignored --nocapture # RabbitMQ 端到端：默认交换机 / 自定义 Exchange / 队列检查 / 管理接口
```

Kafka 端到端测试默认连接 `localhost:9092`，可用环境变量 `KAFKA_BROKERS` 指定其它地址。

RabbitMQ 端到端测试默认连接 `localhost:5672`（guest / guest，vhost `/`），可用环境变量 `RABBITMQ_HOST` / `RABBITMQ_PORT` / `RABBITMQ_USER` / `RABBITMQ_PASSWORD` / `RABBITMQ_VHOST` / `RABBITMQ_MANAGEMENT_URL` 指定。
其中「broker 重启后自动重连」的测试会重启 Docker 容器，需要设置 `RABBITMQ_DOCKER_CONTAINER=<容器名>`（如 `mq-mock-hub-rabbitmq`）才会执行。

## 项目结构

```
src/
  main.rs     程序入口（窗口、启动失败提示）
  app.rs      egui 界面：连接面板、任务列表、任务配置、运行状态与日志
  config.rs   连接 / 任务 / 间隔数据模型，JSON 读写与损坏恢复
  broker.rs   按连接类型分发「测试连接」，统一的 BrokerInfo
  kafka.rs    librdkafka 客户端配置、同步生产者、元数据探测
  rabbitmq.rs lapin 客户端：连接 / confirm 发送 / 队列检查 / 管理接口列队列
  runner.rs   任务发送线程与运行状态、数据文件读取
  fonts.rs    中文字体加载（跟随系统）
  icon.rs     应用图标：窗口标题栏 / 任务栏图标（Windows 用 exe 内嵌 ico 的各尺寸帧）
  util.rs     文本预览、时间格式化、PNG 编码、panic 记录
tests/
  kafka_roundtrip.rs     Kafka 端到端测试（需要本地 Kafka）
  rabbitmq_roundtrip.rs  RabbitMQ 端到端测试（需要本地 RabbitMQ）
assets/                应用图标：icon.ico（exe）、icon-64.png（窗口）、icon-256.png（文档）、macos.iconset（.app）
tools/make_icon.py     生成上述图标文件（见下文「应用图标」）
tools/release-notes.sh  从 CHANGELOG.md 截取指定版本的段落，生成 Release 正文
build.rs               Windows 构建脚本：把图标和版本信息编译进 exe 资源
sample-data/           示例数据文件
CHANGELOG.md           更新日志；Release 正文里的「更新内容」就从这里来
.github/workflows/release.yml  标签触发的自动构建（Windows + macOS）与发版
.github/workflows/release-notes.yml  手动运行：按 CHANGELOG.md 重写某个已发版本的 Release 正文
docker-compose.yml     本地 Kafka + RabbitMQ
```

## 发布新版本

仓库内置 GitHub Actions（`.github/workflows/release.yml`）：推送 `v*` 格式的标签后，先检查 `CHANGELOG.md` 里有没有该版本的段落（没有就直接失败，不会白等编译），再自动在 Windows 上编译、运行测试、打包，同时在 macOS 上分别原生编译 Apple Silicon 与 Intel 两个架构、用 `lipo` 合并为通用二进制并打成 `.app`（ad-hoc 签名、冒烟启动一次），最后把全部产物发布到 GitHub Release。

```powershell
# 1. 把 CHANGELOG.md 的「## [未发布]」改名为「## [v0.2.0] - YYYY-MM-DD」，并在最上方补一个新的空「未发布」段落
# 2. 更新 Cargo.toml 的 version（界面标题栏自动跟随）
# 3. 提交后打标签并推送
git tag v0.2.0
git push origin v0.2.0
```

Release 正文由 `tools/release-notes.sh` 生成：开头是 `CHANGELOG.md` 中该版本的更新内容和与上一版本的提交对比链接，后面是下载 / 使用说明，用户不必再点 Changelog 链接。本机预览：`bash tools/release-notes.sh v0.2.0`（输出到 `release_notes.md`）。

已发版本的更新说明要修正时：改好 `CHANGELOG.md` 后，在 Actions 页面手动运行「Refresh release notes」（`.github/workflows/release-notes.yml`）并填入标签，只会重写 Release 正文，不重新编译、不动产物。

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
- [x] RabbitMQ（PLAIN / AMQPS，默认交换机 / 自定义 Exchange，自动声明队列）
- [ ] RocketMQ
- [x] 可调的上下分栏、深色主题切换
