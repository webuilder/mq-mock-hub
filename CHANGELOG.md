# 更新日志

本文件记录每个版本**对用户可见**的变更，新版本在前，格式参考 [Keep a Changelog](https://keepachangelog.com/zh-CN/1.1.0/)。

发版时 [`tools/release-notes.sh`](tools/release-notes.sh) 会把 `## [vX.Y.Z]` 段落原样放进 GitHub Release 正文的「更新内容」部分，再附上版本对比链接和下载 / 使用说明，用户不必再点 Changelog 链接进去看。

## 发版流程

1. 把下面的「未发布」段落改名为 `## [vX.Y.Z] - YYYY-MM-DD`，并在最上方补一个新的空「未发布」段落
2. 升 `Cargo.toml` 的 `version`（`Cargo.lock` 会随之更新）
3. 提交后打附解标签 `vX.Y.Z` 并推送，GitHub Actions 自动构建并发版

`CHANGELOG.md` 里没有对应 `## [vX.Y.Z]` 段落时，发版工作流会在第一步就失败，不会发出没有更新说明的版本。已发版本的更新说明需要修正时，在 Actions 页面手动运行「Refresh release notes」并填入标签即可，不会重新编译、不碰产物。

## [未发布]

## [v0.1.7] - 2026-12-22

### 变更

- Windows 版 exe 缩小约 3MB：CI 编译 Kafka 客户端底层 C 库（librdkafka）时之前漏掉了 Release 优化参数，现已修正，功能不变

## [v0.1.6] - 2026-12-22

### 修复

- 「MQ 连接配置」对话框：测试连接返回的 topic 很多时，结果文字不再把窗口撑到屏幕外，「保存」按钮始终可见

### 变更

- GitHub Release 页面直接展示该版本的更新内容（来自本文件），不再只有一个 Changelog 对比链接
- 左侧 MQ 连接列表：「编辑 / 测试连接 / 刷新 Topic（队列）/ 删除」按钮从列表底部移到所选连接的卡片内，跟随选中项，不用再跑到列表最下方操作

## [v0.1.5] - 2026-12-21

### 新增

- **RabbitMQ 支持**（AMQP 0-9-1，基于 lapin）
  - 连接配置新增「RabbitMQ」类型：主机 / 端口 / 虚拟主机 / 用户名密码 / AMQPS（TLS）/ 管理接口地址，AMQPS 在发布包里默认可用
  - 任务目标为 Routing Key + 可选 Exchange；使用默认交换机时可勾选「自动声明队列」，队列不存在时自动创建为持久化队列
  - 每条报文等待 publisher confirm，消息持久化；断线后 5 秒窗口内自动重连并补声明队列
  - 「测试连接」通过管理接口列出队列
- `docker-compose.yml` 新增 `rabbitmq:3-management` 服务，`docker compose up -d` 可同时启动 Kafka 与 RabbitMQ

## [v0.1.4] - 2026-12-21

### 新增

- 应用图标（MQ 字标 + 报文流）：窗口标题栏 / 任务栏、Windows `.exe`、macOS `.app` 均已配置

### 修复

- macOS 安装包无法构建的问题

## [v0.1.3] - 2026-12-21

### 新增

- 主题切换：跟随系统 / 浅色 / 深色，顶栏右侧随时切换
- 下方「运行状态」分栏可拖动上边线调整高度并自动记住，也可一键「恢复自动高度」
- 主界面分为三张带序号的分区卡片（① Mock 任务列表、② 任务配置、③ 运行状态），区域边界更清晰

## [v0.1.2] - 2026-12-21

### 修复

- 左侧 MQ 连接列表有多项时，点击某一行无法切换选中项，「编辑 / 测试连接 / 刷新 Topic / 删除」只能作用于固定的一项

## [v0.1.1] - 2026-12-21

### 修复

- 新建连接对话框点「取消」后，再点「+ 新建」只会出现一个只剩标题栏的小窗口，无法操作

## [v0.1.0] - 2026-12-21

### 新增

- 首个版本：Rust（egui / eframe）桌面工具，从文本文件读取 mock 报文（每行一条），按固定间隔逐行循环发送到消息队列
- Kafka 连接：broker 列表、PLAINTEXT / SASL_PLAINTEXT（SSL / SASL_SSL 需 `--features kafka-ssl` 自行编译）、SASL 账号密码；「测试连接」、刷新 Topic 列表
- 多个 mock 任务：指定连接、数据文件、Topic 和发送间隔（0.5 秒 / 1 秒 / 2 秒 / 5 秒 / 自定义毫秒），可启动 / 停止 / 复制 / 删除，可随程序自动开始
- 实时状态：已发送 / 失败数、当前轮次、最近报文、最近错误和运行日志
- 所有配置保存为 JSON 文件，支持打开其它配置、另存为
- GitHub Actions 自动发版：Windows x64 与 macOS 通用（Apple Silicon + Intel）安装包，附 `docker-compose.yml` 一键启动本地 Kafka