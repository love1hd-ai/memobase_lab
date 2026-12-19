#!/usr/bin/env python3
"""生成 importance boost 曲线 PNG（自包含，白底固定配色）。

factor = floor + (1 - floor) * importance, floor = 0.5
x 轴 = importance（0~1），y 轴 = factor（0.5~1.0）。
额外画出「importance 为空 -> 1.0 中性线」作为参照。
"""
from pathlib import Path

from PIL import Image, ImageDraw, ImageFont

S = 2  # 2x 高清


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
F_SUB = load_font(11 * S)

W, H = 680 * S, 360 * S
img = Image.new("RGB", (W, H), "#ffffff")
d = ImageDraw.Draw(img)


def P(x, y):
    return (x * S, y * S)


AXIS = "#d1d5db"
GRID = "#e5e7eb"
FLOOR_LINE = "#9ca3af"
CURVE = "#2563eb"
NEUTRAL = "#16a34a"
TEXT_MAIN = "#111827"
TEXT_SUB = "#6b7280"

# ---- 映射 ----
LEFT, RIGHT = 64, 640
TOP, BOTTOM = 30, 310


def ix(x):  # importance x[0,1] -> px
    return LEFT + (RIGHT - LEFT) * x


def iy(f):  # factor f[0.5, 1.0] -> px
    return BOTTOM - (BOTTOM - TOP) * ((f - 0.5) / 0.5)


# ---- 坐标轴 ----
d.line([P(LEFT, BOTTOM), P(RIGHT, BOTTOM)], fill=AXIS, width=S)
d.line([P(LEFT, TOP), P(LEFT, BOTTOM)], fill=AXIS, width=S)

# ---- 中性参考线（importance 为空 -> 1.0，绿色虚线）----
for x in range(LEFT, RIGHT, 12):
    d.line([P(x, iy(1.0)), P(x + 6, iy(1.0))], fill=NEUTRAL, width=S)
d.text(P(ix(0.06), iy(1.0) - 14), "空(无信号) → 1.0", font=F_SUB, fill=NEUTRAL, anchor="lm")

# ---- 下限参考线（importance=0 -> 0.5，灰色虚线）----
for x in range(LEFT, RIGHT, 12):
    d.line([P(x, iy(0.5)), P(x + 6, iy(0.5))], fill=FLOOR_LINE, width=S)
d.text(P(RIGHT - 4, iy(0.5) - 8), "下限 0.5", font=F_SUB, fill=TEXT_SUB, anchor="rm")

# ---- y 轴刻度 ----
for f, lab in [(1.0, "1.0"), (0.75, "0.75"), (0.5, "0.5")]:
    d.text(P(LEFT - 12, iy(f) - 4), lab, font=F_SUB, fill=TEXT_SUB, anchor="rm")

# ---- x 轴刻度（只留数字，避免与标注点文字冲突）----
for x, lab in [(0.0, "0.0"), (0.5, "0.5"), (1.0, "1.0")]:
    d.text(P(ix(x), BOTTOM + 12), lab, font=F_SUB, fill=TEXT_SUB, anchor="mm")

# ---- 曲线：直线 (0,0.5) -> (1,1.0) ----
d.line([P(ix(0), iy(0.5)), P(ix(1), iy(1.0))], fill=CURVE, width=2 * S, joint="curve")

# ---- 标注点 + 数值 ----
for cx, cf, label, lx, ly, anchor in [
    (0.0, 0.5, "不重要 = 0.5", ix(0) + 6, iy(0.5) - 12, "lm"),
    (0.5, 0.75, "中性 = 0.75", ix(0.5) + 6, iy(0.75) - 12, "lm"),
    (1.0, 1.0, "重要 = 1.0", ix(1.0) - 6, iy(1.0) + 8, "rm"),
]:
    d.ellipse([P(ix(cx) - 4, iy(cf) - 4), P(ix(cx) + 4, iy(cf) + 4)], fill=CURVE)
    d.text(P(lx, ly), label, font=F_MAIN, fill=TEXT_MAIN, anchor=anchor)

OUT = Path(__file__).resolve().parent.parent / "md" / "importance_boost.png"
img.save(OUT)
print(f"已生成 {OUT}", img.size)
