#!/usr/bin/env python3
"""生成 recency boost 时间衰减曲线 PNG（自包含，白底固定配色）。"""
from pathlib import Path

from PIL import Image, ImageDraw, ImageFont

S = 2  # 2x 高清

# ---- 字体（macOS 中文字体，按顺序回退）----
def load_font(size):
    for path in [
        "/System/Library/Fonts/PingFang.ttc",
        "/System/Library/Fonts/Hiragino Sans GB.ttc",
        "/System/Library/Fonts/STHeiti Light.ttc",
        "/Library/Fonts/Arial Unicode.ttf",
    ]:
        try:
            return ImageFont.truetype(path, size)
        except Exception:
            continue
    return ImageFont.load_default()

F_MAIN = load_font(12 * S)
F_SUB = load_font(12 * S)

W, H = 680 * S, 360 * S
img = Image.new("RGB", (W, H), "#ffffff")
d = ImageDraw.Draw(img)

def P(x, y):
    return (x * S, y * S)

# ---- 颜色 ----
AXIS = "#d1d5db"
GRID = "#e5e7eb"
ASYMPTOTE = "#9ca3af"
CURVE = "#2563eb"
TEXT_MAIN = "#111827"
TEXT_SUB = "#6b7280"

# ---- 坐标轴 ----
d.line([P(60, 310), P(640, 310)], fill=AXIS, width=S)
d.line([P(60, 30), P(60, 310)], fill=AXIS, width=S)

# ---- 参考线（0.95 实心浅灰 + 0.909 渐近虚线）----
d.line([P(60, 170), P(640, 170)], fill=GRID, width=S)
for x in range(60, 640, 12):
    d.line([P(x, 284.5), P(x + 6, 284.5)], fill=ASYMPTOTE, width=S)

# ---- y 轴刻度 ----
d.text(P(48, 34), "1.00", font=F_SUB, fill=TEXT_SUB, anchor="rm")
d.text(P(48, 174), "0.95", font=F_SUB, fill=TEXT_SUB, anchor="rm")
d.text(P(48, 288), "0.909", font=F_SUB, fill=TEXT_SUB, anchor="rm")

# ---- x 轴刻度 ----
d.text(P(60, 322), "0 天", font=F_SUB, fill=TEXT_SUB, anchor="mm")
d.text(P(157, 322), "90", font=F_SUB, fill=TEXT_SUB, anchor="mm")
d.text(P(253, 322), "180", font=F_SUB, fill=TEXT_SUB, anchor="mm")
d.text(P(452, 322), "365", font=F_SUB, fill=TEXT_SUB, anchor="mm")
d.text(P(640, 322), "540", font=F_SUB, fill=TEXT_SUB, anchor="mm")

# ---- 渐近线标签 ----
d.text(P(620, 274), "下限 0.909", font=F_SUB, fill=TEXT_SUB, anchor="rm")

# ---- 曲线 ----
pts = [(60, 30), (92, 82), (108, 105), (124, 124), (157, 157), (205, 195),
       (253, 221), (302, 240), (350, 253), (398, 262), (452, 269), (543, 277), (640, 281)]
pts_px = [P(x, y) for x, y in pts]
d.line(pts_px, fill=CURVE, width=2 * S, joint="curve")

# ---- 标注点 + 数值 ----
for cx, cy, label, lx, ly, anchor in [
    (60, 30, "今天 = 1.0", 70, 20, "lm"),
    (157, 157, "90 天 ≈ 0.95", 165, 138, "lm"),
    (452, 269, "一年 ≈ 0.91", 460, 250, "lm"),
]:
    d.ellipse([P(cx - 4, cy - 4), P(cx + 4, cy + 4)], fill=CURVE)
    d.text(P(lx, ly), label, font=F_MAIN, fill=TEXT_MAIN, anchor=anchor)

OUT = Path(__file__).resolve().parent.parent / "md" / "recency_boost.png"
img.save(OUT)
print(f"已生成 {OUT}", img.size)
