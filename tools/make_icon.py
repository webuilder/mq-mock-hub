#!/usr/bin/env python3
"""生成 MQ Mock Hub 的应用图标（assets/ 下的全部图标文件）。

用法（在仓库根目录，依赖 Pillow 与 numpy：pip install pillow numpy）：
    python tools/make_icon.py                  # 重新生成 assets/ 下的图标文件
    python tools/make_icon.py --preview        # 生成之外再输出多尺寸预览图（路径见命令输出）
    python tools/make_icon.py --preview-only   # 只输出预览，不改 assets/

图形是「MQ 字标 + 报文流」：上半部分是白色的 MQ 字标，下半部分是三个由淡到实的报文块和一枚向右的
发送箭头，表示"把报文逐条发往 MQ"。输出尺寸小于 28px（标题栏的 16 / 24px）时只保留 MQ 字标，保证小尺寸下依然清晰可辨。
图标是纯几何图形 + 文字，不依赖外部图片素材：底板为对角线渐变的圆角方块（macOS 版本带留白、用超椭圆圆角）。

字体：MQ 字标使用 Segoe UI Black（Windows 自带）。在其它系统上重新生成时，请用环境变量 MQ_ICON_FONT
指定一个粗黑的 .ttf / .otf 字体文件（例如 macOS 的 "/System/Library/Fonts/Supplemental/Arial Black.ttf"）。

输出：
    assets/icon-64.png                  窗口标题栏 / 任务栏图标（运行时 with_icon 加载）
    assets/icon.ico                     Windows exe 图标（16 ~ 256px 共 7 个尺寸）
    assets/icon-256.png                 README / 文档展示用
    assets/macos.iconset/*.png          macOS .app 图标源文件（CI 里用 iconutil 转成 .icns）
"""
from __future__ import annotations

import functools
import math
import os
import struct
import sys
from typing import Callable

import numpy as np
from PIL import Image, ImageDraw, ImageFilter, ImageFont

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
ASSETS = os.path.join(ROOT, "assets")

# ---------- 设计参数 ----------
GRADIENT_FROM = "#6366F1"   # 左上：靛蓝
GRADIENT_MID = "#3B82F6"    # 中段：亮蓝
GRADIENT_TO = "#0EA5E9"     # 右下：天蓝
GLYPH = "#FFFFFF"
HIGHLIGHT_ALPHA = 0.22      # 左上角柔和高光的强度（0 关闭）
GLYPH_SHADOW = 0.20         # 大尺寸下图形下方的柔和投影强度（0 关闭）

SMALL_ICON_PX = 28         # 输出尺寸小于此值（16 / 24px，标题栏尺寸）时只画 MQ 字标
MQ_RATIO = 0.38             # MQ 字号 / 底板边长（完整图形）
MQ_RATIO_SMALL = 0.44       # MQ 字号 / 底板边长（只有字标的小尺寸）
MQ_OFFSET_Y = -0.12         # MQ 字标中心相对底板中心的垂直偏移（/ 底板边长）
STREAM_Y = 0.215            # 报文流中线相对底板中心的垂直偏移（/ 底板边长）
PACKET = 0.125              # 报文块边长（/ 底板边长）
PACKET_GAP = 0.055          # 报文块间距（/ 底板边长）
PACKET_ALPHA = (150, 205, 255)  # 三个报文块的不透明度：由淡到实，表示"正在发出"
ARROW_GAP = 0.02            # 最后一个报文块与箭头之间的间隙（/ 底板边长）

ICO_SIZES = [16, 24, 32, 48, 64, 128, 256]
MACOS_ICONSET = [16, 32, 128, 256, 512]  # 每个尺寸同时输出 1x 与 @2x

FONT_CANDIDATES = (
    os.path.join(os.environ.get("WINDIR", r"C:\Windows"), "Fonts", "seguibl.ttf"),   # Segoe UI Black
    "/System/Library/Fonts/Supplemental/Arial Black.ttf",
    "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf",
)


def rgb(hex_color: str) -> tuple[int, int, int]:
    s = hex_color.lstrip("#")
    return tuple(int(s[i : i + 2], 16) for i in (0, 2, 4))


def clamp(v, lo, hi):
    return max(lo, min(hi, v))


# ---------- MQ 字标 + 报文流 ----------
@functools.lru_cache(maxsize=None)
def load_font(px: int) -> ImageFont.FreeTypeFont:
    """按像素大小加载 MQ 字标用的字体（环境变量 MQ_ICON_FONT 优先，否则在常见粗黑字体里找一个）。"""
    candidates = [os.environ["MQ_ICON_FONT"]] if os.environ.get("MQ_ICON_FONT") else []
    for path in candidates + list(FONT_CANDIDATES):
        if os.path.isfile(path):
            return ImageFont.truetype(path, size=max(8, px))
    raise SystemExit(
        "找不到可用的粗黑字体，请设置环境变量 MQ_ICON_FONT 指向一个 .ttf / .otf 文件，"
        "例如 Windows 的 C:\\Windows\\Fonts\\seguibl.ttf（Segoe UI Black）"
    )


def draw_packet_stream(d: ImageDraw.ImageDraw, x0: float, y: float, P: float, s: float, gap: float) -> None:
    """从 x0 开始向右画三个报文块 + 发送箭头，y 为中线。P 为底板边长，s 为块边长，gap 为块间距。"""
    for i, a in enumerate(PACKET_ALPHA):
        x = x0 + i * (s + gap)
        d.rounded_rectangle([x, y - s / 2, x + s, y + s / 2], radius=s * 0.22, fill=a)
    # 箭头：三角箭头 + 一小段连杆，把最后一个报文块和箭头连起来
    L, hw = s * 0.95, s * 0.8
    base_x = x0 + 3 * s + 2 * gap + ARROW_GAP * P
    tip_x = base_x + L
    d.polygon([(tip_x, y), (base_x, y - hw), (base_x, y + hw)], fill=255)
    stem = max(1, round(max(0.06 * P, 1.4)))
    d.line([(x0 + 3 * s + 2 * gap, y), (base_x + L * 0.4, y)], fill=255, width=stem)


def packet_stream_width(P: float) -> float:
    """完整报文流（三个块 + 间隙 + 箭头）的宽度，用来水平居中。"""
    s, gap = PACKET * P, PACKET_GAP * P
    return 3 * s + 2 * gap + ARROW_GAP * P + s * 0.95


def draw_mq_stream(mask: Image.Image, cx: float, cy: float, plate_px: float, size: int = 256) -> None:
    """在底板中心 (cx, cy) 画 MQ 字标 + 报文流；输出尺寸小于 SMALL_ICON_PX 时只画 MQ 字标。

    plate_px 是工作分辨率下的底板边长，size 是最终输出（缩放后）的图标边长，小尺寸判断以 size 为准。
    """
    d = ImageDraw.Draw(mask)
    P = plate_px
    if size < SMALL_ICON_PX:
        d.text((cx, cy), "MQ", font=load_font(round(MQ_RATIO_SMALL * P)), fill=255, anchor="mm")
        return
    d.text((cx, cy + MQ_OFFSET_Y * P), "MQ", font=load_font(round(MQ_RATIO * P)), fill=255, anchor="mm")
    draw_packet_stream(d, cx - packet_stream_width(P) / 2, cy + STREAM_Y * P, P, PACKET * P, PACKET_GAP * P)


# ---------- 渲染 ----------
_PLATE_CACHE: dict = {}


def gradient_plate(size: int, corner_radius: float, margin: float, squircle: bool) -> tuple[Image.Image, Image.Image]:
    """生成 size×size 的底板：返回 (RGB 颜色, L 不透明度蒙版)。同一参数只计算一次。"""
    key = (size, corner_radius, margin, squircle)
    if key not in _PLATE_CACHE:
        if len(_PLATE_CACHE) >= 4:
            _PLATE_CACHE.clear()
        _PLATE_CACHE[key] = _build_plate(size, corner_radius, margin, squircle)
    color, alpha = _PLATE_CACHE[key]
    return color.copy(), alpha  # color 会被 paste 修改，必须复制


def _build_plate(size: int, corner_radius: float, margin: float, squircle: bool) -> tuple[Image.Image, Image.Image]:
    work = clamp(size * 16, 1024, 4096)
    base = 1024
    # 渐变与高光先在 1024 分辨率下计算，再缩放到工作分辨率（都是平滑图像，缩放无损观感）
    yy, xx = np.mgrid[0:base, 0:base].astype(np.float32) / base
    t = np.clip((xx + yy) / 2.0 * 1.08 - 0.04, 0.0, 1.0)  # (H, W)
    # 沿对角线的三段渐变：GRADIENT_FROM -> GRADIENT_MID -> GRADIENT_TO
    stops = np.array([rgb(c) for c in (GRADIENT_FROM, GRADIENT_MID, GRADIENT_TO)], dtype=np.float32)
    k = t * (len(stops) - 1)
    i0 = np.clip(np.floor(k).astype(np.int32), 0, len(stops) - 2)
    f = (k - i0)[..., None]  # (H, W, 1)，与 stops[i0] 的 (H, W, 3) 对齐
    color = stops[i0] * (1 - f) + stops[i0 + 1] * f
    if HIGHLIGHT_ALPHA > 0:
        hx, hy, hr = 0.28 + margin / 2, 0.16 + margin / 2, 0.85
        dist = np.sqrt((xx - hx) ** 2 + (yy - hy) ** 2) / hr
        glow = (np.clip(1 - dist, 0, 1) ** 1.6 * HIGHLIGHT_ALPHA)[..., None]  # (H, W, 1)
        color = color * (1 - glow) + 255.0 * glow
    plate_img = Image.fromarray(np.clip(color, 0, 255).astype(np.uint8), "RGB")
    if work != base:
        plate_img = plate_img.resize((work, work), Image.BICUBIC)

    lo = margin * work
    hi = work - lo
    mask = Image.new("L", (work, work), 0)
    d = ImageDraw.Draw(mask)
    if squircle:
        # macOS 风格的连续曲率圆角方块：用超椭圆 |2x|^n + |2y|^n = 1 近似
        n = 4.8
        cx = cy = (lo + hi) / 2
        a = (hi - lo) / 2
        pts = []
        for i in range(720):
            th = 2 * math.pi * i / 720
            c, s = math.cos(th), math.sin(th)
            r = a / (abs(c) ** n + abs(s) ** n) ** (1 / n)
            pts.append((cx + r * c, cy + r * s))
        d.polygon(pts, fill=255)
    else:
        d.rounded_rectangle([lo, lo, hi, hi], radius=corner_radius * (hi - lo), fill=255)
    return plate_img, mask


# glyph(mask, cx, cy, plate_px, size)：在 L 蒙版上画图形。255 为白色，0 为透出底板渐变（用来抠细节线），中间值为半透明白。
# cx, cy 为画布中心，plate_px 为底板边长（均为工作分辨率的像素），size 为最终输出的图标边长。
Glyph = Callable[[Image.Image, float, float, float, int], None]


def render(size: int, margin: float = 0.0, corner_radius: float = 0.225, squircle: bool = False, glyph: Glyph | None = None) -> Image.Image:
    """渲染一张 size×size 的 RGBA 图标。margin 为四周留白（相对画布边长），glyph 默认为 MQ 字标 + 报文流。"""
    color, alpha = gradient_plate(size, corner_radius, margin, squircle)
    work = color.size[0]
    plate_px = work * (1 - 2 * margin)
    cx = cy = work / 2
    mask = Image.new("L", (work, work), 0)
    (glyph or draw_mq_stream)(mask, cx, cy, plate_px, size)
    if GLYPH_SHADOW > 0 and size >= 56:
        blur = mask.filter(ImageFilter.GaussianBlur(max(1.0, 0.014 * plate_px)))
        shadow = blur.point(lambda v: int(v * GLYPH_SHADOW))
        color.paste((8, 20, 60), (0, round(0.012 * plate_px)), shadow)
    color.paste(rgb(GLYPH), (0, 0), mask)
    if work != size:
        color = color.resize((size, size), Image.LANCZOS)
        alpha = alpha.resize((size, size), Image.LANCZOS)
    return Image.merge("RGBA", (*color.split(), alpha))


# ---------- 输出 ----------
def write_ico(path: str, frames: list[Image.Image]) -> None:
    """写多尺寸 .ico：小于 256px 用 32 位 BMP 帧，256px 用 PNG 压缩帧（Windows 资源管理器两者都支持）。"""
    entries: list[tuple[int, bytes]] = []
    for img in frames:
        w, h = img.size
        if w >= 256:
            import io

            buf = io.BytesIO()
            img.save(buf, format="PNG", optimize=True)
            data = buf.getvalue()
        else:
            arr = np.array(img.convert("RGBA"))[::-1, :, [2, 1, 0, 3]]  # 自下而上、BGRA
            and_mask = bytes(((w + 31) // 32) * 4 * h)
            header = struct.pack("<IiiHHIIiiII", 40, w, h * 2, 1, 32, 0, arr.nbytes + len(and_mask), 0, 0, 0, 0)
            data = header + arr.tobytes() + and_mask
        entries.append((w, data))

    offset = 6 + 16 * len(entries)
    with open(path, "wb") as f:
        f.write(struct.pack("<HHH", 0, 1, len(entries)))
        for w, data in entries:
            f.write(struct.pack("<BBBBHHII", 0 if w >= 256 else w, 0 if w >= 256 else w, 0, 0, 1, 32, len(data), offset))
            offset += len(data)
        for _, data in entries:
            f.write(data)


def preview(sizes: list[int], zoom: int) -> Image.Image:
    """拼一张预览图：左半浅色底、右半深色底各放一排原尺寸（上），深色底下方放大的小尺寸（下）。"""
    small = [s for r in (16, 32, 48) for s in sizes if s == r]  # 16 / 32 / 48：标题栏、任务栏、资源管理器的常用尺寸
    pad = 24
    half = pad + sum(s + pad for s in sizes)
    zoom_w = pad + sum(s * zoom + pad for s in small)
    width = max(half * 2, half + zoom_w)
    top = pad + 256 + pad
    sheet = Image.new("RGBA", (width, top + max(s * zoom for s in small) + pad), (0, 0, 0, 0))
    sheet.alpha_composite(Image.new("RGBA", sheet.size, (246, 248, 250, 255)), (0, 0))
    sheet.alpha_composite(Image.new("RGBA", sheet.size, (13, 17, 23, 255)), (half, 0))
    for i, s in enumerate(sizes):
        x = pad + sum(v + pad for v in sizes[:i])
        icon = render(s)
        sheet.alpha_composite(icon, (x, pad + (256 - s) // 2))
        sheet.alpha_composite(icon, (half + x, pad + (256 - s) // 2))
    x = half + pad
    for s in small:
        sheet.alpha_composite(render(s).resize((s * zoom, s * zoom), Image.NEAREST), (x, top))
        x += s * zoom + pad
    return sheet


def main() -> int:
    preview_only = "--preview-only" in sys.argv  # 只看预览，不改 assets/
    os.makedirs(ASSETS, exist_ok=True)
    if not preview_only:
        render(64).save(os.path.join(ASSETS, "icon-64.png"), optimize=True)
        render(256).save(os.path.join(ASSETS, "icon-256.png"), optimize=True)
        write_ico(os.path.join(ASSETS, "icon.ico"), [render(s) for s in ICO_SIZES])
        iconset = os.path.join(ASSETS, "macos.iconset")
        os.makedirs(iconset, exist_ok=True)
        for s in MACOS_ICONSET:
            render(s, margin=0.1, squircle=True).save(os.path.join(iconset, f"icon_{s}x{s}.png"), optimize=True)
            render(s * 2, margin=0.1, squircle=True).save(os.path.join(iconset, f"icon_{s}x{s}@2x.png"), optimize=True)
        print("written to", ASSETS)
    if "--preview" in sys.argv or preview_only:
        out_dir = os.path.join(os.environ.get("TEMP", "/tmp"), "mq-mock-hub-icon")
        os.makedirs(out_dir, exist_ok=True)
        for s in (16, 24, 32, 48, 64):
            render(s).resize((s * 8, s * 8), Image.NEAREST).save(os.path.join(out_dir, f"win-{s}-x8.png"))
        for s in (16, 32, 64, 256):
            render(s, margin=0.1, squircle=True).resize((s * 4, s * 4), Image.NEAREST).save(os.path.join(out_dir, f"mac-{s}-x4.png"))
        render(256).save(os.path.join(out_dir, "win-256.png"))
        render(1024, margin=0.1, squircle=True).save(os.path.join(out_dir, "mac-1024.png"))
        preview([256, 128, 64, 48, 32, 24, 16], 6).save(os.path.join(out_dir, "preview.png"))
        print("preview written to", out_dir)
    return 0


if __name__ == "__main__":
    sys.exit(main())
