//! 通用小工具：文本预览、时间格式化、打开文件管理器、panic 记录。

use std::fs;
use std::path::Path;
use std::time::{Duration, SystemTime};

use chrono::Local;

/// 按字符数截断文本，超出部分以省略号结尾（不会被截断成半个汉字）。
pub fn preview(s: &str, max_chars: usize) -> String {
    if s.chars().count() <= max_chars {
        return s.to_owned();
    }
    let mut out: String = s.chars().take(max_chars).collect();
    out.push('…');
    out
}

pub fn format_duration(d: Duration) -> String {
    let total = d.as_secs();
    format!("{:02}:{:02}:{:02}", total / 3600, (total % 3600) / 60, total % 60)
}

pub fn format_time(t: SystemTime) -> String {
    chrono::DateTime::<Local>::from(t).format("%H:%M:%S").to_string()
}

pub fn elapsed_since(t: SystemTime) -> Duration {
    SystemTime::now()
        .duration_since(t)
        .unwrap_or(Duration::ZERO)
}

/// 文件的修改时间与大小，用于判断数据文件是否变化、需要重新读取。
pub fn file_signature(path: &Path) -> Option<(Option<SystemTime>, u64)> {
    let meta = fs::metadata(path).ok()?;
    Some((meta.modified().ok(), meta.len()))
}

/// 在系统文件管理器中显示文件 / 目录（不阻塞界面）。
pub fn open_in_file_manager(path: &Path) {
    let path = path.to_path_buf();
    std::thread::spawn(move || {
        #[cfg(target_os = "windows")]
        {
            if path.is_dir() {
                let _ = std::process::Command::new("explorer").arg(&path).spawn();
            } else {
                let _ = std::process::Command::new("explorer")
                    .arg("/select,")
                    .arg(&path)
                    .spawn();
            }
        }
        #[cfg(target_os = "macos")]
        {
            // 目录：在 Finder 中打开；文件：在 Finder 中定位（对应 Windows 的 explorer /select,）
            if path.is_dir() {
                let _ = std::process::Command::new("open").arg(&path).spawn();
            } else {
                let _ = std::process::Command::new("open").arg("-R").arg(&path).spawn();
            }
        }
        #[cfg(all(unix, not(target_os = "macos")))]
        {
            let target = if path.is_dir() {
                path.clone()
            } else {
                path.parent().map(Path::to_path_buf).unwrap_or(path)
            };
            let _ = std::process::Command::new("xdg-open").arg(target).spawn();
        }
        #[cfg(not(any(target_os = "windows", unix)))]
        {
            let _ = path;
        }
    });
}

// ---------------------------------------------------------------------------
// PNG 编码（仅用于保存界面截图；使用 zlib stored 块，不依赖压缩库）
// ---------------------------------------------------------------------------

fn crc_table() -> [u32; 256] {
    let mut table = [0u32; 256];
    for n in 0..256u32 {
        let mut c = n;
        for _ in 0..8 {
            c = if c & 1 != 0 { 0xEDB8_8320 ^ (c >> 1) } else { c >> 1 };
        }
        table[n as usize] = c;
    }
    table
}

fn crc32(data: &[u8]) -> u32 {
    let table = crc_table();
    let mut crc = 0xFFFF_FFFFu32;
    for &b in data {
        crc = table[((crc ^ b as u32) & 0xFF) as usize] ^ (crc >> 8);
    }
    !crc
}

fn adler32(data: &[u8]) -> u32 {
    let mut a: u32 = 1;
    let mut b: u32 = 0;
    for &byte in data {
        a = (a + byte as u32) % 65521;
        b = (b + a) % 65521;
    }
    (b << 16) | a
}

fn png_chunk(out: &mut Vec<u8>, kind: &[u8; 4], data: &[u8]) {
    out.extend_from_slice(&(data.len() as u32).to_be_bytes());
    let start = out.len();
    out.extend_from_slice(kind);
    out.extend_from_slice(data);
    let crc = crc32(&out[start..]);
    out.extend_from_slice(&crc.to_be_bytes());
}

/// 把 RGBA8 像素编码为 PNG（8 位真彩色 + alpha，不压缩）。
pub fn encode_png_rgba8(width: u32, height: u32, rgba: &[u8]) -> Result<Vec<u8>, String> {
    let stride = width as usize * 4;
    let expected = stride * height as usize;
    if rgba.len() != expected {
        return Err(format!(
            "像素数据长度不匹配：期望 {expected} 字节，实际 {}",
            rgba.len()
        ));
    }
    // 原始扫描线：每行前面加一个过滤类型字节 0（不过滤）
    let mut raw = Vec::with_capacity((stride + 1) * height as usize);
    for row in rgba.chunks(stride) {
        raw.push(0);
        raw.extend_from_slice(row);
    }
    // zlib 流（CMF=0x78, FLG=0x01）：若干个 stored 块 + Adler-32 校验
    let mut idat = Vec::with_capacity(raw.len() + raw.len() / 65535 * 5 + 16);
    idat.extend_from_slice(&[0x78, 0x01]);
    let mut offset = 0usize;
    loop {
        let len = (raw.len() - offset).min(65535);
        let last = offset + len == raw.len();
        idat.push(u8::from(last));
        idat.extend_from_slice(&(len as u16).to_le_bytes());
        idat.extend_from_slice(&(!(len as u16)).to_le_bytes());
        idat.extend_from_slice(&raw[offset..offset + len]);
        offset += len;
        if last {
            break;
        }
    }
    idat.extend_from_slice(&adler32(&raw).to_be_bytes());

    let mut out = Vec::new();
    out.extend_from_slice(&[0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A]);
    let mut ihdr = Vec::new();
    ihdr.extend_from_slice(&width.to_be_bytes());
    ihdr.extend_from_slice(&height.to_be_bytes());
    ihdr.extend_from_slice(&[8, 6, 0, 0, 0]); // 8 位/通道，RGBA，默认压缩与过滤，不隔行
    png_chunk(&mut out, b"IHDR", &ihdr);
    png_chunk(&mut out, b"IDAT", &idat);
    png_chunk(&mut out, b"IEND", &[]);
    Ok(out)
}

/// 把 egui 截图（预乘 alpha）保存为 PNG 文件。
pub fn save_png(image: &egui::ColorImage, path: &Path) -> Result<(), String> {
    let [w, h] = image.size;
    let mut rgba = Vec::with_capacity(image.pixels.len() * 4);
    for p in &image.pixels {
        rgba.extend_from_slice(&p.to_srgba_unmultiplied());
    }
    let png = encode_png_rgba8(w as u32, h as u32, &rgba)?;
    fs::write(path, png).map_err(|e| format!("写入截图失败（{}）：{e}", path.display()))
}

/// 记录 panic 到日志文件；界面线程上的 panic 额外弹出提示框。
pub fn install_panic_hook() {
    let default_hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        let payload = info.payload();
        let message = if let Some(s) = payload.downcast_ref::<&str>() {
            (*s).to_owned()
        } else if let Some(s) = payload.downcast_ref::<String>() {
            s.clone()
        } else {
            "未知错误".to_owned()
        };
        let location = info
            .location()
            .map(|l| format!("{}:{}", l.file(), l.line()))
            .unwrap_or_else(|| "未知位置".to_owned());
        let thread = std::thread::current();
        let thread_name = thread.name().unwrap_or("unnamed").to_owned();
        let text = format!(
            "[{}] thread={}\n  message: {}\n  location: {}\n\n",
            Local::now().format("%Y-%m-%d %H:%M:%S"),
            thread_name,
            message,
            location
        );
        if let Some(dir) = dirs::data_local_dir().map(|d| d.join(crate::config::APP_DIR_NAME)) {
            let _ = fs::create_dir_all(&dir);
            let _ = fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(dir.join("panic.log"))
                .and_then(|mut f| {
                    use std::io::Write;
                    f.write_all(text.as_bytes())
                });
        }
        eprintln!("panic: {text}");

        // 发送线程的 panic 由运行状态体现即可；其它线程弹窗告知用户。
        let is_job_thread = thread_name.starts_with("job-");
        if !is_job_thread {
            rfd::MessageDialog::new()
                .set_title("MQ Mock Hub 发生内部错误")
                .set_description(format!(
                    "程序发生内部错误，详细信息已写入 panic.log。\n\n{message}\n（{location}）"
                ))
                .set_level(rfd::MessageLevel::Error)
                .show();
        }
        default_hook(info);
    }));
}

// ---------------------------------------------------------------------------
// 单元测试
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn preview_truncates_by_chars_not_bytes() {
        assert_eq!(preview("abc", 5), "abc");
        assert_eq!(preview("abcdef", 3), "abc…");
        assert_eq!(preview("汉字汉字汉字", 4), "汉字汉字…");
        assert_eq!(preview("", 0), "");
    }

    #[test]
    fn format_duration_and_time() {
        assert_eq!(format_duration(Duration::ZERO), "00:00:00");
        assert_eq!(format_duration(Duration::from_secs(3661)), "01:01:01");
        assert_eq!(format_duration(Duration::from_millis(59_999)), "00:00:59");
        let t = SystemTime::UNIX_EPOCH + Duration::from_secs(0);
        assert_eq!(format_time(t).len(), 8);
        assert!(elapsed_since(SystemTime::now()) < Duration::from_secs(1));
        assert_eq!(elapsed_since(SystemTime::now() + Duration::from_secs(10)), Duration::ZERO);
    }

    /// 解析 PNG chunk，校验 CRC 并返回 (类型, 数据)
    fn chunks(png: &[u8]) -> Vec<(String, Vec<u8>)> {
        assert_eq!(&png[..8], &[0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A]);
        let mut out = Vec::new();
        let mut pos = 8;
        while pos < png.len() {
            let len = u32::from_be_bytes(png[pos..pos + 4].try_into().unwrap()) as usize;
            let kind = String::from_utf8_lossy(&png[pos + 4..pos + 8]).to_string();
            let data = png[pos + 8..pos + 8 + len].to_vec();
            let crc = u32::from_be_bytes(png[pos + 8 + len..pos + 12 + len].try_into().unwrap());
            assert_eq!(crc, crc32(&png[pos + 4..pos + 8 + len]), "bad CRC in {kind}");
            out.push((kind, data));
            pos += 12 + len;
        }
        out
    }

    #[test]
    fn png_encoder_produces_valid_structure() {
        let rgba = [255, 0, 0, 255, 0, 255, 0, 128];
        let png = encode_png_rgba8(2, 1, &rgba).unwrap();
        let chunks = chunks(&png);
        let kinds: Vec<&str> = chunks.iter().map(|(k, _)| k.as_str()).collect();
        assert_eq!(kinds, ["IHDR", "IDAT", "IEND"]);

        let ihdr = &chunks[0].1;
        assert_eq!(&ihdr[..4], &2u32.to_be_bytes()); // 宽
        assert_eq!(&ihdr[4..8], &1u32.to_be_bytes()); // 高
        assert_eq!(&ihdr[8..], &[8, 6, 0, 0, 0]); // 8 位、RGBA、无压缩/过滤/隔行

        // IDAT：zlib 头 + stored 块 + Adler-32；解码后应得到每行前置过滤字节的原始像素
        let idat = &chunks[1].1;
        assert_eq!(&idat[..2], &[0x78, 0x01]);
        let mut p = 2;
        let mut raw = Vec::new();
        loop {
            let last = idat[p] & 1 != 0;
            let len = u16::from_le_bytes([idat[p + 1], idat[p + 2]]);
            let nlen = u16::from_le_bytes([idat[p + 3], idat[p + 4]]);
            assert_eq!(!len, nlen);
            raw.extend_from_slice(&idat[p + 5..p + 5 + len as usize]);
            p += 5 + len as usize;
            if last {
                break;
            }
        }
        // 过滤字节 0 + 第一像素 RGBA + 第二像素 RGBA
        assert_eq!(raw, vec![0, 255, 0, 0, 255, 0, 255, 0, 128]);
        let adler = u32::from_be_bytes(idat[p..p + 4].try_into().unwrap());
        assert_eq!(adler, adler32(&raw));
        assert_eq!(p + 4, idat.len());
    }

    #[test]
    fn png_encoder_rejects_mismatched_buffer() {
        assert!(encode_png_rgba8(2, 2, &[0; 8]).is_err());
        assert!(encode_png_rgba8(1, 1, &[0; 4]).is_ok());
    }

    #[test]
    fn checksums_match_known_values() {
        assert_eq!(crc32(b"123456789"), 0xCBF4_3926);
        assert_eq!(adler32(b"Wikipedia"), 0x11E6_0398);
    }
}
