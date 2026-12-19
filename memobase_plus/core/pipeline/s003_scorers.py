# -*- coding: utf-8 -*-
"""管线 ③ 打分 Stage（有序）—— 各排序因子，按顺序相乘。

检索管线的五个阶段：
  ① 召回 Retriever → ② 融合 Fuser → ③ 打分 Stage（有序）→ ④ 重排 Reranker → ⑤ 回写 Touch

每个因子都是纯函数，输入一条记忆（和当前时间等上下文），输出一个乘数，1.0 表示不影响排序。
search_facts 里按固定顺序把它们逐个乘到融合分上。

开关都用环境变量控制，默认开启，关掉后对应因子恒为 1.0：
  MEM_FREQUENCY / MEM_UTILITY / MEM_NOVELTY / MEM_CONFIDENCE / MEM_INTERFERENCE   开关
  MEM_*_WEIGHT / MEM_FREQUENCY_CAP / MEM_UTILITY_HALF_LIFE_DAYS                 权重与参数
  MEM_TYPE_WEIGHT=off                                                          关闭记忆类型因子
  MEM_TYPE_WEIGHTS="0.6,0.3,0.1"                                               覆盖三类记忆的权重
  MEM_RETENTION=on                                                            开启保持度因子（默认 off）

保持度（retention）和 recency 的区别：recency 只依赖不可变的 happened_at，查询时现算；
保持度依赖「被访问过几次、上次访问什么时候」，必须落库，所以做成可选组件。
被访问后的写回在 s005_touch.py。

用法：
  from pipeline.s003_scorers import recency_boost, importance_boost, retention_boost
"""
import math
import os
import re
from datetime import datetime

from pipeline.s001_retrievers import tokenize


# Frequency / Utility（mem0 另两维评分，作为乘法 boost；默认开启，可单独关闭）
FREQUENCY_ON = os.environ.get("MEM_FREQUENCY", "on").strip().lower() not in ("off", "0", "false")
UTILITY_ON = os.environ.get("MEM_UTILITY", "on").strip().lower() not in ("off", "0", "false")
FREQUENCY_WEIGHT = 0.15       # mem0 权重：访问次数 log 归一、封顶 100
FREQUENCY_CAP = 100
UTILITY_WEIGHT = 0.2          # mem0 权重：距上次访问衰减 + 与 query 的相关性
UTILITY_HALF_LIFE_DAYS = 7    # utility 的时间半衰期（上次访问距今）
try:
    FREQUENCY_WEIGHT = float(os.environ.get("MEM_FREQUENCY_WEIGHT", FREQUENCY_WEIGHT))
    UTILITY_WEIGHT = float(os.environ.get("MEM_UTILITY_WEIGHT", UTILITY_WEIGHT))
    FREQUENCY_CAP = int(os.environ.get("MEM_FREQUENCY_CAP", FREQUENCY_CAP))
    UTILITY_HALF_LIFE_DAYS = int(os.environ.get("MEM_UTILITY_HALF_LIFE_DAYS", UTILITY_HALF_LIFE_DAYS))
except ValueError:
    pass
# Novelty / Confidence / Interference（opencode-mem0 剩余三维评分，乘法 boost，默认开）
NOVELTY_ON = os.environ.get("MEM_NOVELTY", "on").strip().lower() not in ("off", "0", "false")
CONFIDENCE_ON = os.environ.get("MEM_CONFIDENCE", "on").strip().lower() not in ("off", "0", "false")
INTERFERENCE_ON = os.environ.get("MEM_INTERFERENCE", "on").strip().lower() not in ("off", "0", "false")
NOVELTY_WEIGHT = 0.1          # 与同上下文其他记忆相似度取反，奖励独特信息
CONFIDENCE_WEIGHT = 0.1       # 来源置信度：manual > decision > llm > rule
INTERFERENCE_WEIGHT = 0.1     # 矛盾/否定词的惩罚力度（负向）
CONFIDENCE_BY_SRC = {"manual": 1.0, "decision": 0.9, "llm": 0.8, "rule": 0.5}
CONTRADICTION_RE = re.compile(
    r"不再|不是了|改成|改为|换成了|取消了|已取消|已退|撤销|作废|失效|搬离|离职|不买了|不想要了")
try:
    NOVELTY_WEIGHT = float(os.environ.get("MEM_NOVELTY_WEIGHT", NOVELTY_WEIGHT))
    CONFIDENCE_WEIGHT = float(os.environ.get("MEM_CONFIDENCE_WEIGHT", CONFIDENCE_WEIGHT))
    INTERFERENCE_WEIGHT = float(os.environ.get("MEM_INTERFERENCE_WEIGHT", INTERFERENCE_WEIGHT))
except ValueError:
    pass
RECENCY_R = 0.1              # recency boost 强度（mem0 默认 0.1，越接近 0 越温和）
RECENCY_HALF_LIFE_DAYS = 90  # recency 半衰期（天）

IMPORTANCE_FLOOR = 0.5       # 留底映射下限：importance=0 -> 0.5，永不归零


MEM_TYPE_WEIGHTS = {"semantic": 0.6, "episodic": 0.3, "procedural": 0.1}
# MEM_TYPE_WEIGHT=off 关闭该因子；MEM_TYPE_WEIGHTS="0.6,0.3,0.1" 覆盖三类权重（顺序同上）
MEM_TYPE_WEIGHT_ON = os.environ.get("MEM_TYPE_WEIGHT", "on").strip().lower() not in ("off", "0", "false")
_mem_type_override = os.environ.get("MEM_TYPE_WEIGHTS", "")
if _mem_type_override:
    try:
        _ws = [float(x) for x in _mem_type_override.split(",")]
        if len(_ws) == 3 and all(0.0 <= w <= 1.0 for w in _ws):
            MEM_TYPE_WEIGHTS = dict(zip(("semantic", "episodic", "procedural"), _ws))
    except ValueError:
        pass  # 非法配置忽略，沿用默认权重



def type_boost(mem_type, weights=None):
    """mem0 的 type_weight 打分因子：semantic 0.6 / episodic 0.3 / procedural 0.1。

    老库 NULL / 未知类型，或 MEM_TYPE_WEIGHT=off 时返回 1.0（不改变排序）。
    """
    if not MEM_TYPE_WEIGHT_ON:
        return 1.0
    w = (weights or MEM_TYPE_WEIGHTS).get(mem_type)
    return w if w is not None else 1.0



def recency_boost(happened_at, now, r=RECENCY_R, half_life=RECENCY_HALF_LIFE_DAYS):
    """mem0 风格的温和时间衰减：factor = (1 + r*recency) / (1 + r)，范围 (0, 1]。

    老记忆不会被压到 0，只做温和下沉，避免「一年前买了耳机」这类查询
    把正确但较老的事实彻底压没。
    """
    try:
        d = datetime.strptime(happened_at, "%Y-%m-%d")
        age = max(0.0, (now - d).days)
        recency = math.exp(-math.log(2) * age / half_life)
    except Exception:
        recency = 1.0
    return (1 + r * recency) / (1 + r)


def frequency_boost(access_count, weight=None, cap=None):
    """mem0 Frequency：访问次数 log 归一、封顶 100，映射成温和乘法因子 [1, 1+权重]。

    0 次访问 -> 1.0（中性）；100 次及以上 -> 1.15（默认权重）；关掉开关恒为 1.0。
    """
    if not FREQUENCY_ON:
        return 1.0
    n = float(access_count or 0)
    if n <= 0:
        return 1.0
    cap = cap or FREQUENCY_CAP
    w = FREQUENCY_WEIGHT if weight is None else weight
    return 1.0 + w * min(1.0, math.log1p(n) / math.log1p(cap))


def lexical_sim(question, content):
    """无向量时的相关性代理：查询词在记忆内容里的覆盖率（复用 BM25 分词）。"""
    q = set(tokenize(question))
    if not q:
        return 0.0
    return len(q & set(tokenize(content or ""))) / len(q)


def utility_boost(fact, now, question=None, sim=None):
    """mem0 Utility：距上次访问的时间衰减 + 与本次 query 的相关性，因子 ∈ [1, 1.2]。

    last_accessed 为空（老库/从未访问）时以 happened_at 为参考；now 为空或解析失败时
    时间项取中性 0.5。sim 优先用向量余弦，离线时用 lexical_sim() 兜底。
    """
    if not UTILITY_ON:
        return 1.0
    ref = fact.get("last_accessed") or fact.get("happened_at")
    if now is None or not ref:
        time_part = 0.5
    else:
        try:
            days = max(0.0, (now - datetime.strptime(ref, "%Y-%m-%d")).days)
            time_part = math.exp(-math.log(2) * days / UTILITY_HALF_LIFE_DAYS)
        except (TypeError, ValueError):
            time_part = 0.5
    if sim is None:
        sim = lexical_sim(question, fact.get("content")) if question else 0.0
    sim_part = min(1.0, max(0.0, float(sim or 0.0)))
    return 1.0 + UTILITY_WEIGHT * (0.5 * time_part + 0.5 * sim_part)


def content_sim(a, b):
    """两段文本的词覆盖率（对称：较长的那段作分母），用于 Novelty 的同主题邻居相似度。"""
    ta, tb = set(tokenize(a or "")), set(tokenize(b or ""))
    if not ta or not tb:
        return 0.0
    return len(ta & tb) / max(len(ta), len(tb))


def novelty_boost(fact, neighbors, weight=None):
    """mem0 Novelty：与同上下文其他记忆的最大相似度取反，奖励独特信息，因子 ∈ [1, 1+w]。

    neighbors 为本批召回的其他候选事实；孤立候选（无邻居）取中性 1.0，避免误奖。
    """
    if not NOVELTY_ON:
        return 1.0
    peers = [n for n in neighbors if n.get("id") != fact.get("id")]
    if not peers:
        return 1.0
    max_sim = max(content_sim(fact.get("content"), n.get("content")) for n in peers)
    w = NOVELTY_WEIGHT if weight is None else weight
    return 1.0 + w * (1.0 - max_sim)


def confidence_boost(importance_src, weight=None):
    """mem0 Confidence：按来源分级加分，manual(1.0) > decision(0.9) > llm(0.8) > rule(0.5)。

    因子 ∈ [1, 1+w]；未知来源 / 空值取中性 1.0。decision 来源由 LLM 四选一决策写入时标记。
    """
    if not CONFIDENCE_ON:
        return 1.0
    level = CONFIDENCE_BY_SRC.get(importance_src)
    if level is None:
        return 1.0
    w = CONFIDENCE_WEIGHT if weight is None else weight
    return 1.0 + w * level


def interference_boost(fact, conflict_ids, weight=None):
    """mem0 Interference：矛盾对成员或含否定词的事实被惩罚，因子 ∈ [1-w, 1]。

    conflict_ids 来自 fact_conflicts 表（矛盾对维护在写入侧），否定词兜底覆盖老库。
    """
    if not INTERFERENCE_ON:
        return 1.0
    hit = fact.get("id") in (conflict_ids or set())
    if not hit and CONTRADICTION_RE.search(fact.get("content") or ""):
        hit = True
    if not hit:
        return 1.0
    w = INTERFERENCE_WEIGHT if weight is None else weight
    return 1.0 - w


IMPORTANCE_FLOOR = 0.5       # 留底映射下限：importance=0 -> 0.5，永不归零


def importance_boost(importance, floor=IMPORTANCE_FLOOR):
    """内容重要度加权：factor = floor + (1 - floor) * importance，范围 [floor, 1]。

    importance 为空（无信号）-> 1.0，既不升也不降；
    重要(1.0) -> 1.0，不重要(0.0) -> floor=0.5，只温和下沉、永不归零。
    """
    if importance is None:
        return 1.0
    return floor + (1.0 - floor) * importance


# ---- 保持度（有状态因子的「读」一侧，写回见 s005_touch.py）

RETENTION_ENABLED = os.environ.get("MEM_RETENTION", "off").strip().lower() in ("on", "1", "true", "yes")

STM_HALF_LIFE_DAYS = 30.0      # 短期记忆：一个月不访问掉一半
LTM_HALF_LIFE_DAYS = 365.0     # 长期记忆：一年掉一半（接近不衰减）
UPGRADE_ACCESS = 3             # 访问 >= 3 次才可能升级 LTM
UPGRADE_RETENTION = 0.7         # 结算后保持度 > 0.7 才升级 LTM
RECOVER_RATIO = 0.5            # 访问恢复：向 1.0 恢复一半（越旧恢复越多，边际递减）
RETENTION_FLOOR = 0.5           # 排序映射留底：保持度 0 -> 0.5，永不归零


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
    """tier ∈ {'LTM','STM'} -> 每天衰减常数 lambda（retention *= e^{-lambda*days}）。"""
    half = LTM_HALF_LIFE_DAYS if tier == "LTM" else STM_HALF_LIFE_DAYS
    return math.log(2) / half


def current_retention(base, last_decayed_at, now, tier="STM"):
    """惰性结算当前保持度：base * e^(-lambda*days)。days 为负或解析失败都按 0。"""
    if base is None:
        return 1.0
    n, l = _parse(now), _parse(last_decayed_at)
    days = 0.0
    if n and l:
        days = max(0.0, (n - l).days)
    return float(base) * math.exp(-decay_rate(tier) * days)


def retention_boost(mem, now):
    """把当前保持度映射成排序因子 [RETENTION_FLOOR, 1]（记得越牢越接近 1），无字段时返回 1.0（中性）。"""
    if mem.get("base_retention") is None:
        return 1.0
    tier = mem.get("tier") or "STM"
    last = mem.get("last_decayed_at") or mem.get("happened_at")
    s = current_retention(mem["base_retention"], last, now, tier)
    return RETENTION_FLOOR + (1 - RETENTION_FLOOR) * s


if __name__ == "__main__":
    # 自检：惰性衰减 + 中性值
    d = lambda s: datetime.strptime(s, "%Y-%m-%d")
    print("保持度开关 MEM_RETENTION =", RETENTION_ENABLED)
    print("STM 30天衰减:", round(current_retention(1.0, "2026-11-10", d("2026-12-10"), "STM"), 3), "(应≈0.5)")
    print("LTM 30天衰减:", round(current_retention(1.0, "2026-11-10", d("2026-12-10"), "LTM"), 3), "(应≈0.945)")
    print("retention_boost 无字段:", retention_boost({}, d("2026-12-10")), "(应=1.0 中性)")
    print("recency 今天 / 一年前:", round(recency_boost("2026-12-10", d("2026-12-10")), 4), round(recency_boost("2025-12-10", d("2026-12-10")), 4))
    print("importance_boost(0 / 1):", importance_boost(0), importance_boost(1))
