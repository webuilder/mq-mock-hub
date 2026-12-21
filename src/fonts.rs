//! 为 egui 加载系统中文字体，避免界面中文显示为方块。

use std::path::PathBuf;
use std::sync::Arc;

use egui::{FontData, FontDefinitions, FontFamily};

const FONT_KEY: &str = "cjk";

fn candidate_fonts() -> Vec<PathBuf> {
    let mut list = Vec::new();
    if let Ok(custom) = std::env::var("MQ_MOCK_HUB_FONT") {
        let custom = custom.trim();
        if !custom.is_empty() {
            list.push(PathBuf::from(custom));
        }
    }

    #[cfg(target_os = "windows")]
    const SYSTEM_FONTS: &[&str] = &[
        "C:\\Windows\\Fonts\\msyh.ttc",
        "C:\\Windows\\Fonts\\msyhbd.ttc",
        "C:\\Windows\\Fonts\\msyhl.ttc",
        "C:\\Windows\\Fonts\\simhei.ttf",
        "C:\\Windows\\Fonts\\simsun.ttc",
        "C:\\Windows\\Fonts\\Deng.ttf",
    ];
    #[cfg(target_os = "macos")]
    const SYSTEM_FONTS: &[&str] = &[
        "/System/Library/Fonts/PingFang.ttc",
        "/System/Library/Fonts/STHeiti Light.ttc",
        "/System/Library/Fonts/Hiragino Sans GB.ttc",
        "/Library/Fonts/Arial Unicode.ttf",
    ];
    #[cfg(all(unix, not(target_os = "macos")))]
    const SYSTEM_FONTS: &[&str] = &[
        "/usr/share/fonts/opentype/noto/NotoSansCJK-Regular.ttc",
        "/usr/share/fonts/noto-cjk/NotoSansCJK-Regular.ttc",
        "/usr/share/fonts/truetype/wqy/wqy-microhei.ttc",
        "/usr/share/fonts/truetype/wqy/wqy-zenhei.ttc",
        "/usr/share/fonts/truetype/droid/DroidSansFallbackFull.ttf",
        "/usr/share/fonts/truetype/arphic/uming.ttc",
    ];
    #[cfg(not(any(target_os = "windows", unix)))]
    const SYSTEM_FONTS: &[&str] = &[];

    for p in SYSTEM_FONTS {
        list.push(PathBuf::from(p));
    }
    list
}

pub fn install_cjk_font(ctx: &egui::Context) {
    for path in candidate_fonts() {
        let Ok(bytes) = std::fs::read(&path) else {
            continue;
        };
        let font = FontData::from_owned(bytes);
        let mut fonts = FontDefinitions::default();
        fonts.font_data.insert(FONT_KEY.to_owned(), Arc::new(font));
        for family in [FontFamily::Proportional, FontFamily::Monospace] {
            fonts
                .families
                .entry(family)
                .or_default()
                .push(FONT_KEY.to_owned());
        }
        ctx.set_fonts(fonts);
        return;
    }
    eprintln!(
        "警告：未找到可用的中文字体，界面中文可能显示为方块。可通过环境变量 MQ_MOCK_HUB_FONT 指定字体文件路径。"
    );
}
