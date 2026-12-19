# Recency Boost（时间新鲜度加权）

> 记忆检索排序里的一层「时间衰减」因子。核心一句话：**语义相关度相同时，越新的记忆排得越靠前，但老记忆不会被彻底压没。**

---

## 1. 为什么需要它

检索链是「多路召回 → RRF 融合 → 排序 → reranker 精排」。但关键词和向量相似度都只衡量**语义多相关**，完全不含**时间多近**。

例：库里同时有「3 年前的 AirPods Pro」和「3 天前的漫步者耳机」，两条语义相关度可能相同。若用户想问「最近」的耳机，应优先 3 天前那条。recency boost 就是给每条记忆乘一个随「距今多久」衰减的系数，补上时间信号。

---

## 2. 公式（两层）

```python
RECENCY_R = 0.1              # 强度：越接近 0 越温和
RECENCY_HALF_LIFE_DAYS = 90  # 半衰期（天）

age     = max(0, (now - happened_at).days)        # 距今多少天
recency = math.exp(-math.log(2) * age / half_life)  # 内层：半衰期 90 天的指数衰减
factor  = (1 + r * recency) / (1 + r)             # 外层：r=0.1 的温和压缩
```

**关键在外层公式的取值下限**：当记忆老到 `recency → 0` 时，`factor → 1/(1+r) ≈ 0.909`，**永不归零**。

| 距今 | recency（内层） | factor（最终） |
|---|---|---|
| 0 天 | 1.000 | 1.000 |
| 90 天 | 0.500 | 0.955 |
| 180 天 | 0.250 | 0.932 |
| 365 天 | 0.060 | 0.915 |
| ∞ | 0 | **0.909（下限）** |

衰减曲线（横轴=距今天数，纵轴=factor）：

![recency boost 时间衰减曲线](recency_boost.png)

从 1.0 平滑下降到渐近线 0.909，昨天（0.999）与一年前（0.914）仅差约 8.5%。

---

## 3. 在检索链中的位置

`search_facts()` 的完整链路，recency boost 是第 4 步：

```
1. keyword 路   按「命中关键词数」降序排名
2. vector 路    按余弦相似度降序排名
3. RRF 融合     1/(k+rank)，只看排名、天然跨路可比
4. recency boost  ← 对 RRF 分数乘 factor，再重排
5. reranker     cross-encoder 精排（可选，`MEM_RERANKER=cross-encoder`，留空关闭）
```

```python
# 3) RRF 融合
fused = rrf_fuse(kw_rank, vec_rank)

# 4) recency boost（now=None 时跳过）
for fid, rrf_score in fused:
    f = facts[fid]
    s = rrf_score
    if now is not None:
        s *= recency_boost(f["happened_at"], now)   # 乘在 RRF 分数上
    scored_facts.append((s, f))
scored_facts.sort(key=lambda x: -x[0])
```

注意：它乘在 **RRF 分数**上、作用在 **reranker 之前**——所以是「召回排序」阶段的修正，不参与最后交给 LLM 的精排。

---

## 4. 两个关键设计点

### 4.1 温和下沉，不归零（对比 mem0 原版）

mem0 原版用纯指数衰减 `exp(-ln2·age/90)`，会随年龄**一路逼近 0**——「一年前买的耳机」这条正确记忆会被乘上几乎为 0 的系数，彻底沉底。

本实现外层套 `(1 + r·recency)/(1 + r)`，把下限托在 0.909，老记忆只是轻微靠后、绝不抹掉，保住「一年前买了什么」这类历史查询。

### 4.2 带明确时间意图时，主动关掉

```python
# ask() 里：
search_now = now if not time_hint else None   # 有 time_hint 就跳过 recency
```

用户已明说「**一年前**买了什么」时，时间过滤（`parse_time_hint` 换算区间）已负责定位。若再叠加 recency 衰减，等于**二次惩罚**那条本该命中的老事实。故一旦检测到时间意图，`now=None` → recency 直接停用。

---

## 5. 与相邻机制的边界

| 机制 | 作用维度 | 何时生效 |
|---|---|---|
| 关键词 / 向量召回 | 语义相关 | 召回阶段 |
| RRF 融合 | 跨路排序（只看排名） | 融合阶段 |
| **recency boost** | **时间新鲜度** | 融合后、精排前 |
| reranker | 语义精排 | 最后一道 |
| parse_time_hint | 硬性时间区间过滤 | 查询入口，命中即跳过 recency |

recency boost 是「软」时间信号（连续加权、有下限），`parse_time_hint` 是「硬」时间过滤（区间裁剪、可排除）。两者**互斥**：软硬不会同时叠加。

---

## 6. 代码位置

| 项 | 位置 |
|---|---|
| 常量 `RECENCY_R` / `RECENCY_HALF_LIFE_DAYS` | `pipeline/s003_scorers.py` |
| 函数 `recency_boost()` | `pipeline/s003_scorers.py` |
| 应用（RRF 后乘因子） | `memory.py:777-786` |
| 时间意图跳过开关 | `memory.py:850` |

`memory_pg.py` 通过 `from memory import ...` 复用，改动一处两版生效。

---

## 7. 调参指南

| 想达到的效果 | 调整 |
|---|---|
| 更强调新鲜度（近期记忆更靠前） | 增大 `RECENCY_R`（如 0.3 → 下限 0.769） |
| 更温和（几乎不看时间） | 减小 `RECENCY_R`（如 0.02 → 下限 0.980） |
| 衰减更快（更早视为「旧」） | 减小 `RECENCY_HALF_LIFE_DAYS`（如 30） |
| 衰减更慢（更久保持「新」） | 增大 `RECENCY_HALF_LIFE_DAYS`（如 180） |

> 下限公式：`floor = 1 / (1 + RECENCY_R)`。r 越大，老记忆被压得越低。
