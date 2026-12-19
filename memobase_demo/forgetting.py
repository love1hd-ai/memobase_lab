# -*- coding: utf-8 -*-
"""遗忘曲线组件（可选，MEM_FORGETTING=on 启用）—— Ebbinghaus 遗忘 + STM/LTM 双生命周期。

与 recency 的区别（为什么是独立组件，而不是 recency 的加强版）：
  recency 是「纯函数」——只依赖 happened_at（不可变历史），查询时现算，不用落库。
  strength 是「有状态」——依赖「被访问过几次、上次访问什么时候」，必须落库、
  随访问变化、有 STM/LTM 生命周期。所以它做成可选组件：不开就是原来的行为，
  开了才多出一个「访问反馈 + 生命周期」的排序维度。

设计要点（惰性衰减，无定时任务）：
  - 不在写入时算衰减，也不跑 cron 扫表。衰减在「读时」用 last_decayed_at 到 now
    的经过天数现场结算（current_strength），永远不会 stale。
  - 访问反馈：被采用进答案的记忆 touch 时「结算衰减 → 向 1.0 恢复一半 → 写回」，
    访问次数 +1。只有进答案的 top 结果才 touch，防止召回污染计数。
  - STM/LTM：access >= 3 且结算后 strength > 0.7 升级 LTM（慢衰减），单调不降级。

开关：
  MEM_FORGETTING=on 启用；默认 off（本组件不参与任何检索/写入，行为零影响）。

用法：
  from forgetting import ENABLED, current_strength, strength_boost, touch_memory
"""
import math
import os
from datetime import datetime

ENABLED = os.environ.get("MEM_FORGETTING", "off").strip().lower() in ("on", "1", "true", "yes")

STM_HALF_LIFE_DAYS = 30.0      # 短期记忆：一个月不访问掉一半
LTM_HALF_LIFE_DAYS = 365.0     # 长期记忆：一年掉一半（接近不衰减）
UPGRADE_ACCESS = 3             # 访问 >= 3 次才可能升级 LTM
UPGRADE_STRENGTH = 0.7         # 结算后 strength > 0.7 才升级 LTM
RECOVER_RATIO = 0.5            # 访问恢复：向 1.0 恢复一半（越旧恢复越多，边际递减）
STRENGTH_FLOOR = 0.5           # 排序映射留底：strength 0 -> 0.5，永不归零
TOUCH_TOPK = 3                 # 每次查询最多 touch 前 N 条（防止召回污染）


def _parse(d):
    """把 datetime / 'YYYY-MM-DD' 统一成 datetime，解析失败返回 None。"""
    if isinstance(d, datetime):
        return d
    if isinstance(d, str):
        try:
            return datetime.strptime(d, "%Y-%m-%d")
        except ValueError:
            return None
    return None


def decay_rate(tier):
    """tier ∈ {'LTM','STM'} -> 每天衰减常数 lambda（strength *= e^{-lambda*days}）。"""
    half = LTM_HALF_LIFE_DAYS if tier == "LTM" else STM_HALF_LIFE_DAYS
    return math.log(2) / half


def current_strength(base, last_decayed_at, now, tier="STM"):
    """惰性结算当前强度：base * e^(-lambda*days)。days 为负或解析失败都按 0。"""
    if base is None:
        return 1.0
    n, l = _parse(now), _parse(last_decayed_at)
    days = 0.0
    if n and l:
        days = max(0.0, (n - l).days)
    return float(base) * math.exp(-decay_rate(tier) * days)


def strength_boost(mem, now):
    """把当前 strength 映射成排序因子 [STRENGTH_FLOOR, 1]，无字段时返回 1.0（中性）。"""
    if mem.get("base_strength") is None:
        return 1.0
    tier = mem.get("tier") or "STM"
    last = mem.get("last_decayed_at") or mem.get("happened_at")
    s = current_strength(mem["base_strength"], last, now, tier)
    return STRENGTH_FLOOR + (1 - STRENGTH_FLOOR) * s


def touch_memory(mem, now):
    """访问结算：结算衰减 -> 向 1.0 恢复一半 -> 判定是否升级 LTM。

    返回 (base_strength, last_decayed_at, access_count, tier)，由调用方写回 DB。
    本组件保持纯函数，不直接碰存储。
    """
    base = mem.get("base_strength") if mem.get("base_strength") is not None else 1.0
    tier = mem.get("tier") or "STM"
    last = mem.get("last_decayed_at") or mem.get("happened_at")
    acc = (mem.get("access_count") or 0) + 1
    s = current_strength(base, last, now, tier)
    s = min(1.0, s + (1.0 - s) * RECOVER_RATIO)
    new_tier = "LTM" if (acc >= UPGRADE_ACCESS and s > UPGRADE_STRENGTH) else tier
    now_str = now.strftime("%Y-%m-%d") if isinstance(now, datetime) else str(now)
    return s, now_str, acc, new_tier


if __name__ == "__main__":
    # 自检：惰性衰减 + 访问恢复 + 单调升级
    d = lambda s: datetime.strptime(s, "%Y-%m-%d")
    print("开关 ENABLED =", ENABLED)
    print("STM 30天衰减:", round(current_strength(1.0, "2026-11-10", d("2026-12-10"), "STM"), 3), "(应≈0.5)")
    print("LTM 30天衰减:", round(current_strength(1.0, "2026-11-10", d("2026-12-10"), "LTM"), 3), "(应≈0.945)")
    print("boost 无字段:", strength_boost({}, d("2026-12-10")), "(应=1.0 中性)")
    mem = {"base_strength": 1.0, "last_decayed_at": None, "happened_at": "2026-10-10",
           "access_count": 0, "tier": "STM"}
    print("touch 第1次:", [round(x, 3) if isinstance(x, float) else x for x in touch_memory(mem, d("2026-12-10"))])
