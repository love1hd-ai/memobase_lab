#!/usr/bin/env python3
"""生成 matching_overview.png：简历匹配评分流程（自包含，白底固定配色）。"""
from pathlib import Path

from PIL import Image, ImageDraw, ImageFont

W, H = 1360, 800
img = Image.new("RGB", (W, H), "#ffffff")
d = ImageDraw.Draw(img)


def font(sz):
    for p in [
        "/System/Library/Fonts/PingFang.ttc",
        "/System/Library/Fonts/Hiragino Sans GB.ttc",
        "/System/Library/Fonts/STHeiti Light.ttc",
        "/Library/Fonts/Arial Unicode.ttf",
    ]:
        try:
            return ImageFont.truetype(p, sz)
        except Exception:
            continue
    return ImageFont.load_default()


F_TITLE = font(27)
F_SUB = font(20)
F_BODY = font(20)
F_SMALL = font(18)

BLUE = "#2563eb"
GREEN = "#16a34a"
AMBER = "#d97706"
PURPLE = "#7c3aed"
TEXT = "#111827"
MUTED = "#6b7280"
LINE = "#d1d5db"


def box(x0, y0, x1, y1, title, lines, fill, stroke, title_color=None):
    d.rounded_rectangle([x0, y0, x1, y1], radius=12, fill=fill, outline=stroke, width=2)
    d.text((x0 + 18, y0 + 12), title, font=F_TITLE, fill=title_color or stroke)
    yy = y0 + 52
    for ln in lines:
        d.text((x0 + 18, yy), ln, font=F_BODY, fill=TEXT)
        yy += 27


def arrow(x0, y, x1, color):
    d.line([x0, y, x1 - 12, y], fill=color, width=3)
    d.polygon([(x1, y), (x1 - 14, y - 7), (x1 - 14, y + 7)], fill=color)


# ---- 标题 ----
d.text((40, 22), "简历匹配评分：硬门槛 → 维度打分 → 聚合排序", font=F_TITLE, fill=TEXT)
d.text((40, 58), "先筛资格，再逐维打分（0~1），最后按可补偿 / 不可补偿规则聚合", font=F_SUB, fill=MUTED)

# ---- 第一段：三段式 ----
box(40, 100, 400, 282, "① 硬门槛（资格）", [
    "· 学历 / 最低年限",
    "· 必备证书 / 城市",
    "· 岗位类型",
    "不满足 → 淘汰或强降权",
], "#eff6ff", BLUE)
box(430, 100, 920, 282, "② 维度打分（0~1）", [
    "· 技能匹配   F1 覆盖率",
    "· 工作经验   语义 + 年限衰减",
    "· 项目经历   职责相似度",
    "· 教育 / 全文语义兜底",
], "#f0fdf4", GREEN)
box(950, 100, 1320, 282, "③ 聚合排序", [
    "· 加权和（可补偿）",
    "· 几何加权（短板惩罚）",
    "· LTR 模型（数据驱动）",
    "输出：总分 + 逐项理由",
], "#fef3c7", AMBER)
arrow(403, 190, 427, BLUE)
arrow(923, 190, 947, GREEN)

# ---- 第二段：权重来源 ----
d.text((40, 300), "权重怎么定：四条路线（冷启动 → 数据驱动）", font=F_TITLE, fill=TEXT)
ws = [
    (40, 350, 350, "人工经验", ["按岗位族配权重", "零数据、可解释"], BLUE),
    (370, 350, 680, "AHP 层次分析", ["两两比较 1~9 标度", "一致性 CR < 0.1"], PURPLE),
    (700, 350, 1010, "数据驱动 LTR", ["LightGBM / LambdaMART", "NDCG@10 回测"], GREEN),
    (1030, 350, 1320, "熵权法 / CRITIC", ["按离散度客观赋权", "常与人工 6:4 混合"], AMBER),
]
for x0, y0, x1, t, lines, c in ws:
    box(x0, y0, x1, y0 + 110, t, ["· " + s for s in lines], "#f9fafb", c, c)

# ---- 第三段：公式对比 ----
d.text((40, 480), "聚合公式对比", font=F_TITLE, fill=TEXT)
cols = [40, 250, 690, 1320]
rows = [570, 620, 670]
headers = ["公式", "表达式", "特性与适用"]
for i, h in enumerate(headers):
    d.text((cols[i] + 12, 528), h, font=F_SUB, fill=MUTED)
d.line([(40, 558), (1320, 558)], fill=LINE, width=2)

data = [
    ("加权和", "S = sum(w_i * s_i)", "可补偿，最简单可解释；通用初筛"),
    ("几何加权", "S = product(s_i ^ w_i)", "不可补偿，短板拖总分；核心技能不能缺"),
    ("混合", "门槛 x (0.7x加权和 + 0.3xmin)", "平滑 + 短板惩罚；实践最常用"),
]
for j, (a, b, c) in enumerate(data):
    y = rows[j] + 8
    d.text((cols[0] + 12, y), a, font=F_BODY, fill=TEXT)
    d.text((cols[1] + 12, y), b, font=F_BODY, fill=BLUE)
    d.text((cols[2] + 12, y), c, font=F_BODY, fill=TEXT)
    d.line([(40, rows[j] + 46), (1320, rows[j] + 46)], fill="#f3f4f6", width=1)

d.text((40, 732), "注意：每个维度分数须先归一化 / 分布校准，否则权重会被不同量纲放大或缩小。", font=F_SMALL, fill=MUTED)
d.text((40, 758), "示意：门槛未通过记为 0 时，加权和仍可达 0.82，几何加权直接为 0。", font=F_SMALL, fill=MUTED)

OUT = Path(__file__).resolve().parent.parent / "md" / "matching_overview.png"
img.save(OUT)
print(f"saved {OUT}")
