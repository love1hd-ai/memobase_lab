# -*- coding: utf-8 -*-
"""管线 ⑤ 回写 Touch —— 查询之后，把「这条记忆被用上了」写回存储。

检索管线的五个阶段：
  ① 召回 Retriever → ② 融合 Fuser → ③ 打分 Stage（有序）→ ④ 重排 Reranker → ⑤ 回写 Touch

检索不只读不写：被采用进答案的记忆会被「touch」一下，之后的排序才会更偏向它。
  touch_access    访问次数 +1、更新最近访问时间（Frequency / Utility 因子用到），在数据层实现
  touch_retention  保持度的访问结算：先结算衰减，再向 1.0 恢复一半，
                  访问满 3 次且保持度足够时从 STM 升级为 LTM（本文件的 touch_retention）

只有排进前 TOUCH_TOPK 的结果才会被 touch，防止大量无关召回污染访问计数。
touch_retention 是纯函数，只算出新的保持度、日期、次数和层级，由调用方写回数据库。
只在 MEM_RETENTION=on 时启用。

用法：
  from pipeline.s005_touch import touch_retention, TOUCH_TOPK
"""
from datetime import datetime

from pipeline.s003_scorers import current_retention, RECOVER_RATIO, UPGRADE_ACCESS, UPGRADE_RETENTION


TOUCH_TOPK = 3                 # 每次查询最多 touch 前 N 条（防止召回污染）


# ---- 保持度：访问结算（有状态因子的「写」一侧，计算见 s003_scorers.py）

def touch_retention(mem, now):
    """访问结算：结算衰减 -> 向 1.0 恢复一半 -> 判定是否升级 LTM。

    返回 (base_retention, last_decayed_at, access_count, tier)，由调用方写回 DB。
    本组件保持纯函数，不直接碰存储。
    """
    base = mem.get("base_retention") if mem.get("base_retention") is not None else 1.0
    tier = mem.get("tier") or "STM"
    last = mem.get("last_decayed_at") or mem.get("happened_at")
    acc = (mem.get("access_count") or 0) + 1
    s = current_retention(base, last, now, tier)
    s = min(1.0, s + (1.0 - s) * RECOVER_RATIO)
    new_tier = "LTM" if (acc >= UPGRADE_ACCESS and s > UPGRADE_RETENTION) else tier
    now_str = now.strftime("%Y-%m-%d") if isinstance(now, datetime) else str(now)
    return s, now_str, acc, new_tier


if __name__ == "__main__":
    d = lambda s: datetime.strptime(s, "%Y-%m-%d")
    mem = {"base_retention": 1.0, "last_decayed_at": None, "happened_at": "2026-10-10",
           "access_count": 0, "tier": "STM"}
    print("touch 第1次:", [round(x, 3) if isinstance(x, float) else x for x in touch_retention(mem, d("2026-12-10"))])
