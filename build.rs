//! 构建脚本：在 Windows 上把应用图标和版本信息编译进 exe 资源。
//!
//! 资源管理器、任务栏、快捷方式显示的 exe 图标都来自这里（资源 ID 为 1 的图标组，源文件 assets/icon.ico），
//! 运行时 src/icon.rs 也用同一个 ID 加载各尺寸原图作为窗口图标。其它平台不需要 exe 资源，这里什么都不做。

use std::env;

const ICON: &str = "assets/icon.ico";

fn main() {
    println!("cargo:rerun-if-changed={ICON}");
    if env::var("CARGO_CFG_TARGET_OS").as_deref() != Ok("windows") {
        return;
    }
    let mut res = winresource::WindowsResource::new();
    res.set_icon(ICON);
    // 任务管理器、文件属性、UAC 对话框等处显示的程序名取自 FileDescription
    res.set("FileDescription", "MQ Mock Hub");
    res.set("ProductName", "MQ Mock Hub");
    res.set("CompanyName", "webuilder");
    res.set("LegalCopyright", "Copyright (c) webuilder, MIT License");
    res.set("InternalName", "mq-mock-hub");
    res.set("OriginalFilename", "mq-mock-hub.exe");
    if let Err(e) = res.compile() {
        // 没装 Windows SDK（找不到 rc.exe）等情况只影响图标和版本信息，程序功能不受影响
        println!("cargo:warning=未嵌入 exe 图标 / 版本信息（{e}），程序仍可正常运行");
    }
}
