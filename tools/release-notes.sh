#!/usr/bin/env bash
# 生成 GitHub Release 正文：CHANGELOG.md 中该版本的段落（更新内容）+ 与上一版本的对比链接 + 固定的下载 / 使用说明
#
# 用法：tools/release-notes.sh <tag> [输出文件]
#   <tag>       形如 v0.1.6。CHANGELOG.md 里必须有以「## [v0.1.6]」开头的段落，否则输出 ::error 并以 1 退出
#   [输出文件]  默认 release_notes.md
#
# 由 .github/workflows/release.yml（发版）和 release-notes.yml（手动刷新）调用，也可在本机直接运行预览。
set -euo pipefail

tag="${1:-}"
out="${2:-release_notes.md}"

fail() {
  # ::error 是 GitHub Actions 的 workflow command；本机运行时只是一行普通输出
  echo "::error title=release-notes.sh::$1"
  exit 1
}

if [ -z "$tag" ]; then
  fail "用法：tools/release-notes.sh <tag> [输出文件]（tag 形如 v0.1.6）"
fi

root="$(cd "$(dirname "$0")/.." && pwd)"
changelog="$root/CHANGELOG.md"
repo="${GITHUB_REPOSITORY:-webuilder/mq-mock-hub}"

if [ ! -f "$changelog" ]; then
  fail "找不到 $changelog"
fi

# 截取「## [<tag>]」到下一个「## [」之间的内容（兼容 CRLF 行尾），并去掉段落开头的空行
section="$(awk -v tag="$tag" '
  { sub(/\r$/, "") }
  index($0, "## [" tag "]") == 1 { found = 1; next }
  found && /^## \[/ { exit }
  found { print }
' "$changelog" | sed '/./,$!d')"

# 段落不存在或只有空白，都视为没写更新内容
if [ -z "$(printf '%s' "$section" | tr -d '[:space:]')" ]; then
  fail "CHANGELOG.md 里没有「## [$tag]」段落（或段落为空）：请先把「未发布」段落改名为「## [$tag] - YYYY-MM-DD」再发版"
fi

# 上一个标签，用于生成对比链接；首个版本找不到时留空
prev="$(git -C "$root" describe --tags --abbrev=0 "$tag^" 2>/dev/null || true)"

{
  echo "## 更新内容"
  echo
  printf '%s\n' "$section"
  if [ -n "$prev" ]; then
    echo
    echo "> 完整提交记录：[$prev...$tag](https://github.com/$repo/compare/$prev...$tag)"
  fi
  echo
  sed "s/__TAG__/$tag/g" <<'TEMPLATE'
## 下载

| 文件 | 说明 |
| --- | --- |
| `mq-mock-hub-__TAG__-windows-x64.zip` | **Windows 10 / 11 x64**：含 `mq-mock-hub.exe`、`sample-data/` 示例数据、README 和 `docker-compose.yml`，解压后双击 exe 即可运行 |
| `mq-mock-hub-__TAG__-macos-universal.zip` | **macOS 11 及更高**（Apple Silicon / Intel 通用）：含 `MQ Mock Hub.app`（示例数据已内嵌）、README 和 `docker-compose.yml`，解压后拖到「应用程序」文件夹 |
| `mq-mock-hub.exe` | Windows 单文件程序（不含示例数据） |
| `SHA256SUMS.txt` | SHA-256 校验和 |

## Windows

1. 解压 zip，双击 `mq-mock-hub.exe`
2. 若提示缺少 `VCRUNTIME140.dll`，安装一次 [Microsoft Visual C++ 2015-2022 运行库](https://aka.ms/vs/17/release/vc_redist.x64.exe)

## macOS

1. 解压后把 `MQ Mock Hub.app` 拖到「应用程序」文件夹，双击打开
2. 本程序没有 Apple 开发者证书，首次打开 macOS 会提示「无法验证…」：打开「系统设置 → 隐私与安全性」，在「安全性」下点击「仍要打开」；或在终端执行一次 `xattr -cr "/Applications/MQ Mock Hub.app"`
3. 没有消息队列的话（需已安装 Docker Desktop）在解压目录执行 `docker compose up -d` 即可同时启动本地单节点 Kafka 和 RabbitMQ（RabbitMQ 管理界面 http://localhost:15672，guest / guest）

## 使用

1. 首次启动会自动创建「本地 Kafka (Docker)」连接和示例任务
2. 在任务列表点「启动」即开始按设定间隔向 topic 发送报文
3. 用 RabbitMQ 的话：新建连接时选「RabbitMQ」（Docker 版填主机 localhost、账号 guest / guest），任务里 Routing Key 填队列名，保持勾选「自动声明队列」即可

> Kafka 默认仅启用 PLAINTEXT / SASL_PLAINTEXT。需要 SSL / SASL_SSL 请克隆仓库后用 `cargo build --release --features kafka-ssl` 自行编译；RabbitMQ 的 AMQPS（TLS）在发布包里默认可用。

完整说明见 [README](https://github.com/webuilder/mq-mock-hub#readme)，全部版本的更新记录见 [CHANGELOG.md](https://github.com/webuilder/mq-mock-hub/blob/main/CHANGELOG.md)。
TEMPLATE
} > "$out"

echo "已生成 ${out}：更新内容来自 CHANGELOG.md 的 [${tag}] 段落${prev:+，对比链接 ${prev}...${tag}}"
