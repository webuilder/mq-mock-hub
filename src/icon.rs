//! 应用图标。
//!
//! - 窗口标题栏 / 任务栏图标：`window_icon` 把编译期内嵌的 assets/icon-64.png 解码成 egui 的 IconData，
//!   由 eframe 传给 winit。
//! - Windows 上 winit 只会把这张 64px 图交给系统缩放，标题栏 16px 下细节会糊成一团；所以
//!   `apply_exe_icon_to_window` 再用 build.rs 嵌进 exe 的 assets/icon.ico 里 16 / 32px 的专用帧覆盖窗口图标
//!   （ico 的小尺寸帧是单独设计的简化版）。
//! - exe 文件本身的图标、macOS .app 的 Dock 图标由 assets/ 下的 ico / iconset 决定，见 tools/make_icon.py。

/// 编译期内嵌的 64px 窗口图标 PNG。
const WINDOW_ICON_PNG: &[u8] = include_bytes!("../assets/icon-64.png");

/// 窗口图标（64×64 RGBA）。PNG 是随仓库提交的固定文件，解码失败只会发生在文件损坏时，此时返回 None 让调用方跳过设置。
pub fn window_icon() -> Option<egui::IconData> {
    let rgba = image::load_from_memory(WINDOW_ICON_PNG).ok()?.to_rgba8();
    let (width, height) = (rgba.width(), rgba.height());
    Some(egui::IconData {
        width,
        height,
        rgba: rgba.into_raw(),
    })
}

/// Windows：用 exe 资源里的 ico（build.rs 嵌入，资源 ID 为 1）按当前 DPI 对应的系统尺寸加载
/// 标题栏小图标和任务栏 / Alt+Tab 大图标，覆盖 winit 设置的那一张缩放图。
#[cfg(windows)]
pub fn apply_exe_icon_to_window(handle: &dyn raw_window_handle::HasWindowHandle) {
    use raw_window_handle::RawWindowHandle;
    use windows_sys::Win32::Foundation::{HWND, LPARAM, WPARAM};
    use windows_sys::Win32::System::LibraryLoader::GetModuleHandleW;
    use windows_sys::Win32::UI::WindowsAndMessaging::{
        GetSystemMetrics, LoadImageW, SendMessageW, HICON, ICON_BIG, ICON_SMALL, IMAGE_ICON, LR_SHARED,
        SM_CXICON, SM_CXSMICON, WM_SETICON,
    };

    /// build.rs 里 `set_icon` 用的资源 ID
    const EXE_ICON_ID: usize = 1;

    let Ok(raw) = handle.window_handle() else { return };
    let RawWindowHandle::Win32(win32) = raw.as_raw() else { return };
    let hwnd = win32.hwnd.get() as HWND;
    // SAFETY：参数均为合法值；hinstance 为 null 表示当前 exe 的模块句柄
    let hinstance = unsafe { GetModuleHandleW(std::ptr::null()) };
    if hinstance.is_null() {
        return;
    }
    // SAFETY：hwnd 来自 winit 创建的窗口；LoadImageW 传入资源 ID（不是文件路径）并带 LR_SHARED，
    // 返回的 HICON 由系统管理、无需销毁；WM_SETICON 同步设置后立即返回
    unsafe {
        for (metric, kind) in [(SM_CXSMICON, ICON_SMALL), (SM_CXICON, ICON_BIG)] {
            let px = GetSystemMetrics(metric);
            let hicon: HICON = LoadImageW(
                hinstance,
                EXE_ICON_ID as *const u16,
                IMAGE_ICON,
                px,
                px,
                LR_SHARED,
            );
            if !hicon.is_null() {
                SendMessageW(hwnd, WM_SETICON, kind as WPARAM, hicon as LPARAM);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn window_icon_is_64x64_rgba_with_transparent_corners() {
        let icon = window_icon().expect("内嵌的 icon-64.png 应能解码");
        assert_eq!((icon.width, icon.height), (64, 64));
        assert_eq!(icon.rgba.len(), 64 * 64 * 4);
        // 圆角底板：四个角透明，中心被图形或底板覆盖
        let alpha = |x: usize, y: usize| icon.rgba[(y * 64 + x) * 4 + 3];
        for (x, y) in [(0, 0), (63, 0), (0, 63), (63, 63)] {
            assert_eq!(alpha(x, y), 0, "({x},{y}) 应为透明");
        }
        assert_eq!(alpha(32, 32), 255, "中心应完全不透明");
    }
}

#[cfg(all(test, windows))]
mod windows_tests {
    use super::apply_exe_icon_to_window;
    use raw_window_handle::{RawWindowHandle, Win32WindowHandle, WindowHandle};
    use std::num::NonZeroIsize;
    use windows_sys::Win32::Foundation::{HINSTANCE, HWND, WPARAM};
    use windows_sys::Win32::Graphics::Gdi::{DeleteObject, GetObjectW, BITMAP};
    use windows_sys::Win32::System::LibraryLoader::GetModuleHandleW;
    use windows_sys::Win32::UI::WindowsAndMessaging::*;

    /// build.rs 里 set_icon 用的资源 ID
    const EXE_ICON_ID: usize = 1;

    /// 图标帧的像素尺寸（通过 ICONINFO 里的彩色位图读取）
    fn icon_size(hicon: HICON) -> (i32, i32) {
        // SAFETY：这两个结构体是纯数据，全零是合法的初始值
        let (mut info, mut bm): (ICONINFO, BITMAP) = unsafe { std::mem::zeroed() };
        // SAFETY：hicon 为有效句柄，两个出参指针都指向本函数的栈变量
        unsafe {
            assert_ne!(GetIconInfo(hicon, &mut info), 0, "GetIconInfo 失败");
            assert_ne!(
                GetObjectW(info.hbmColor, size_of::<BITMAP>() as i32, &mut bm as *mut BITMAP as *mut _),
                0,
                "GetObjectW 失败"
            );
            DeleteObject(info.hbmColor);
            DeleteObject(info.hbmMask);
        }
        (bm.bmWidth, bm.bmHeight)
    }

    /// 创建一个不会显示的 message-only 窗口（调用方负责 DestroyWindow）
    fn message_window(hinstance: HINSTANCE) -> HWND {
        let class: Vec<u16> = "mq-mock-hub-icon-test\0".encode_utf16().collect();
        let wc = WNDCLASSW {
            style: 0,
            lpfnWndProc: Some(DefWindowProcW),
            cbClsExtra: 0,
            cbWndExtra: 0,
            hInstance: hinstance,
            hIcon: std::ptr::null_mut(),
            hCursor: std::ptr::null_mut(),
            hbrBackground: std::ptr::null_mut(),
            lpszMenuName: std::ptr::null(),
            lpszClassName: class.as_ptr(),
        };
        // SAFETY：窗口类与参数均为合法值；HWND_MESSAGE 父窗口的窗口没有 UI、不会显示
        unsafe {
            assert_ne!(RegisterClassW(&wc), 0, "RegisterClassW 失败");
            let hwnd = CreateWindowExW(
                0,
                class.as_ptr(),
                std::ptr::null(),
                0,
                0,
                0,
                0,
                0,
                HWND_MESSAGE,
                std::ptr::null_mut(),
                hinstance,
                std::ptr::null(),
            );
            assert!(!hwnd.is_null(), "CreateWindowExW 失败");
            hwnd
        }
    }

    #[test]
    fn exe_contains_icon_group_at_all_sizes() {
        let hinstance = unsafe { GetModuleHandleW(std::ptr::null()) };
        assert!(!hinstance.is_null());
        for px in [16, 24, 32, 48, 64, 128, 256] {
            // SAFETY：按资源 ID（带 LR_SHARED）加载，返回的句柄由系统管理
            let hicon = unsafe { LoadImageW(hinstance, EXE_ICON_ID as *const u16, IMAGE_ICON, px, px, LR_SHARED) };
            assert!(!hicon.is_null(), "exe 资源里应能按 {px}px 加载 ID 为 {EXE_ICON_ID} 的图标（build.rs 嵌入）");
            assert_eq!(icon_size(hicon), (px, px));
        }
    }

    #[test]
    fn window_gets_small_and_big_icon_from_exe_resource() {
        let hinstance = unsafe { GetModuleHandleW(std::ptr::null()) };
        let hwnd = message_window(hinstance);
        // SAFETY：hwnd 是上面刚创建的有效窗口，handle 在窗口销毁前使用完毕
        let handle = unsafe {
            WindowHandle::borrow_raw(RawWindowHandle::Win32(Win32WindowHandle::new(
                NonZeroIsize::new(hwnd as isize).expect("HWND 非空"),
            )))
        };
        apply_exe_icon_to_window(&handle);

        let (small, big) = unsafe {
            (
                SendMessageW(hwnd, WM_GETICON, ICON_SMALL as WPARAM, 0) as HICON,
                SendMessageW(hwnd, WM_GETICON, ICON_BIG as WPARAM, 0) as HICON,
            )
        };
        assert!(!small.is_null() && !big.is_null(), "WM_SETICON 之后 WM_GETICON 应能取回标题栏 / 任务栏图标");
        // 标题栏小图标与任务栏大图标都应与当前 DPI 下的系统尺寸一致（100% 下为 16 / 32px）
        let (small_px, big_px) = unsafe { (GetSystemMetrics(SM_CXSMICON), GetSystemMetrics(SM_CXICON)) };
        assert_eq!(icon_size(small), (small_px, small_px));
        assert_eq!(icon_size(big), (big_px, big_px));
        unsafe { DestroyWindow(hwnd) };
    }
}
