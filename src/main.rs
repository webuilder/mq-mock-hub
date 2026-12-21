#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

use std::path::PathBuf;

fn main() {
    mq_mock_hub::util::install_panic_hook();

    // 第一个命令行参数可作为配置文件路径；未指定时使用用户配置目录下的默认文件。
    let cfg_path = std::env::args().nth(1).map(PathBuf::from);

    let mut viewport = egui::ViewportBuilder::default()
        .with_inner_size([1300.0, 900.0])
        .with_min_inner_size([980.0, 660.0])
        .with_title("MQ Mock Hub");
    if let Some(icon) = mq_mock_hub::icon::window_icon() {
        viewport = viewport.with_icon(icon);
    }
    let options = eframe::NativeOptions {
        viewport,
        ..Default::default()
    };

    let result = eframe::run_native(
        "MQ Mock Hub",
        options,
        Box::new(move |cc| {
            mq_mock_hub::fonts::install_cjk_font(&cc.egui_ctx);
            // 窗口已创建：换成 exe 里 ico 的各尺寸专用帧，标题栏 16px 下更清晰
            #[cfg(windows)]
            mq_mock_hub::icon::apply_exe_icon_to_window(cc);
            let cfg_path = cfg_path.clone();
            Ok(Box::new(mq_mock_hub::app::App::new(cc, cfg_path)))
        }),
    );

    if let Err(e) = result {
        let text = format!("MQ Mock Hub 无法启动：{e}\n\n如果显卡驱动不支持，可尝试更新显卡驱动后重试。");
        eprintln!("{text}");
        rfd::MessageDialog::new()
            .set_title("MQ Mock Hub 启动失败")
            .set_description(text)
            .set_level(rfd::MessageLevel::Error)
            .show();
        std::process::exit(1);
    }
}
