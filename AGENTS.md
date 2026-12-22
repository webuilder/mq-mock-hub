# AI 编程助手工作约定

本仓库由维护者和 AI 编程助手（Codex 等）一起开发，下面是约定好的工作方式，动手之前先读一遍。

## 编译前先结束运行中的 debug 程序

Windows 上正在运行的 exe 会被锁定：`target\debug\mq-mock-hub.exe` 开着的时候，`cargo build` / `cargo run` / `cargo test` 需要重新生成它，就会因为覆盖不了而失败。

**编译前如果发现它在运行，直接结束这个进程，不用再询问维护者**（维护者已授权）。

只结束可执行文件路径位于本仓库 `target\debug\` 下的进程；不要按进程名一刀切，发布包解压目录等其他位置的同名程序不归这里管：

```powershell
$debugDir = [System.IO.Path]::GetFullPath((Join-Path (Get-Location) "target\debug\"))
Get-CimInstance Win32_Process -Filter "Name='mq-mock-hub.exe'" | ForEach-Object {
    if ($_.ExecutablePath -and [System.IO.Path]::GetFullPath($_.ExecutablePath).StartsWith($debugDir, [System.StringComparison]::OrdinalIgnoreCase)) {
        Stop-Process -Id $_.ProcessId -Force
    }
}
```

## 本机环境

- `cargo` 不在 PATH 里，使用前先执行：`$env:Path = "$env:USERPROFILE\.cargo\bin;$env:Path"`
- 界面改动用 `cargo test --lib` 验证：单元测试和 `egui_kittest` 界面测试都不需要窗口，也不会启动程序本身
- `tests/` 下的端到端测试默认 `#[ignore]`，需要先 `docker compose up -d`，再 `cargo test --test <名称> -- --ignored --nocapture`

## 提交约定

- 提交信息用中文，格式「类型：做了什么」，类型有 新增 / 修复 / 优化 / 发版 等
- 提交作者是 `lijian <4362378@qq.com>`
- 文本文件在 Windows 工作区里是 CRLF、无 BOM，`*.sh` 必须是 LF（见 `.gitattributes`）；`cargo` 改写 `Cargo.lock` 后行尾会变成 LF，提交内容不受影响，改回 CRLF 即可保持一致
- bash 脚本里的变量引用一律写成 `${var}`（带花括号）：macOS 自带的 bash 3.2 在 UTF-8 locale 下会把紧跟变量名的中文的首字节算进变量名（如 `$out：` 被当成变量 `out\xEF`），配合 `set -u` 直接报 unbound variable，而 Linux 上的 bash 5 毫无问题；v0.1.6 发版时 `tools/release-notes.sh` 就因此只在 macOS runner 上失败

## 发版

按 [CHANGELOG.md](CHANGELOG.md) 的「发版流程」：把「未发布」段落改名为 `## [vX.Y.Z] - YYYY-MM-DD` → 升 `Cargo.toml` 版本号 → 一次提交 → 打附解标签 `vX.Y.Z` → 推送 main 和标签。GitHub Actions 会自动编译 Windows / macOS 安装包并发布 Release，更新内容直接取自 CHANGELOG.md 对应段落。
