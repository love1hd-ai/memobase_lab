# 相关性是如何计算的

> 核心一句话：**"相关性"在这套系统里不是一种算法，而是两个阶段、四种度量**——召回阶段用 BM25 / 余弦 / 实体匹配各算各的相关度并经 RRF 融合，打分阶段再把「与 query 的相关性」和「与邻居的差异度」折成乘法因子。所有相关性最终都不单独评分，而是参与总排序。

---

## 1. 全景：两个阶段，四种度量

```
阶段 1 · 多路召回（各算各的相关度）
  ├─ BM25 关键词     IDF × tf 饱和
  ├─ cosine 向量     query·fact 余弦相似度
  └─ 实体匹配        keywords 命中实体（无数值，命中即入列）
           ↓  RRF 融合（只看排名）
阶段 2 · 打分（8 个乘法因子相乘，其中 2 个用到相关性）
  ├─ recency        时间新鲜度
  ├─ importance     重要度
  ├─ type           类型权重
  ├─ frequency      访问频次
  ├─ utility ★      0.5×时间衰减 + 0.5×sim（query 相关性）
  ├─ novelty ★      1 − 与邻居最大词覆盖率（邻居差异度）
  ├─ confidence     来源分级
  └─ interference   矛盾惩罚
```

> ★ 标出的两个才是真正「用到相关性」的因子；其余六个（含 recency / importance）与相关性无关，只是同处一条打分链。

![相关性计算的四种度量与两个阶段](relevance_overview.png)

离线无向量时，utility 里的 `sim` 用**词覆盖率** `lexical_sim()` 兜底。

---

## 2. 阶段 1：召回阶段的"相关度"

### 2.1 三路各自怎么算

| 路 | 算法 | 核心公式 | 位置 |
|---|---|---|---|
| 关键词路 | **BM25**（替代老的 LIKE 命中数） | `idf × tf×(k1+1) / (tf + k1×(1−b+b·dl/avgdl))`，逐 term 求和 | `bm25_search()` :1329 |
| 向量路 | **余弦相似度** | `dot / (‖a‖‖b‖)`，query 与每条事实 embedding 比 | `cosine()` :181 |
| 实体路 | 精确匹配 | `keywords` 命中 `chronicle_entities.entity`，无数值相关度 | `search_entities()` |

BM25 的 IDF 用 Robertson-Sparck Jones 平滑：`log(1 + (n−df+0.5)/(df+0.5))`；参数 `k1=1.5, b=0.75`，取 top 20。

向量路阈值 `SIM_THRESHOLD=0.3`，相似度低于阈值即停（列表已按降序排），取 top 8。

### 2.2 RRF 融合：只看排名，不看分数

```python
def rrf_fuse(*ranked_lists, k=RRF_K, weights=None):
    weights = weights or RRF_WEIGHTS
    scores = {}
    for w, lst in zip(weights, ranked_lists):
        for rank, fid in enumerate(lst, 1):
            scores[fid] = scores.get(fid, 0.0) + w / (k + rank)
    return sorted(scores.items(), key=lambda x: -x[1])
```

`k=60`、三路权重各 `1.0`。**它只用排名不用绝对分数**——这是设计上的关键取巧：余弦值（0~1）和 BM25 分（无上界）量纲完全不同，无法直接相加，转成排名后就能统一融合。

### 2.3 中文分词规则（`tokenize()` :1308）

- 英文 / 数字连续串：整体保留一个小写 term——保住型号、订单号（`AirPods Pro`、`SF1310765`）。
- 中文连续串：切成相邻双字 bigram——"儿童积木" → 儿童 / 童积 / 积木，专有名词即使未进词表也能命中。
- **查询侧和文档侧用同一套规则**，这是词覆盖率类相似度能对齐的前提。

---

## 3. 阶段 2：打分阶段的相关性因子

`search_facts()` 在 RRF 融合后，对每个候选乘一串因子（:1609-1625）：

```python
s = rrf_score
s *= recency_boost(...)          # 时间新鲜度
s *= importance_boost(...)       # 重要度
s *= type_boost(...)             # 记忆类型权重
s *= frequency_boost(...)        # 访问频次
s *= utility_boost(f, now, question, sims.get(fid))  # ← 相关性项①
s *= novelty_boost(f, candidates)                    # ← 相关性项②
s *= confidence_boost(...)       # 来源分级
s *= interference_boost(...)     # 矛盾惩罚
```

其中两个因子用到"相关性"：

### 3.1 Utility 里的 query 相关性（`utility_boost()` :1406）

```python
sim_part = clamp(向量余弦, 0, 1)          # 在线：用阶段 1 算好的 sims[fid]
         = lexical_sim(query, content)   # 离线：词覆盖率兜底

utility 因子 = 1 + 0.2 × (0.5×时间衰减 + 0.5×sim_part)
```

- 时间项：距上次访问天数做半衰期 7 天的指数衰减；`last_accessed` 为空（老库 / 从未访问）时以 `happened_at` 兜底。
- 相关性项：在线直接用向量检索阶段算出的余弦（:1573-1583 算一次，两处复用），不重复计算。
- 因子范围 `[1, 1.2]`；`MEM_UTILITY=off` 关闭。

### 3.2 Novelty 的独特度（`novelty_boost()` :1437）

```python
max_sim = max(content_sim(本条, n) for n in 同批其他候选)
novelty 因子 = 1 + 0.1 × (1 − max_sim)
```

- 与同批召回的其他候选比，**越和别人不一样加分越多**。
- 邻居列表就是本次 `fused` 的全部候选（:1604），天然限定在"同上下文"。
- 孤立候选（无邻居）取中性 1.0，避免误奖。
- 因子范围 `[1, 1.1]`；`MEM_NOVELTY=off` 关闭。

---

## 4. 三种相似度函数的区别

代码里有三个容易混淆的相似度函数，**分母不同、用途不同**：

| 函数 | 公式 | 分母 | 用途 |
|---|---|---|---|
| `cosine(a,b)` :181 | `dot/(‖a‖‖b‖)` | 向量模长 | 向量召回 + Utility 的 sim 项（在线） |
| `lexical_sim(q,content)` :1399 | `|q词 ∩ 内容词| / |q词|` | **查询词数** | Utility 的 sim 项（离线兜底） |
| `content_sim(a,b)` :1429 | `|A∩B| / max(|A|,|B|)` | **较长文本词数**（对称） | Novelty 的邻居相似度 |

关键差异：`lexical_sim` 以 query 为分母，衡量"查询词被覆盖了多少"；`content_sim` 对称化，衡量"两条记忆有多像"，换序结果不变。

---

## 5. 一句话回答

**"用户问题和记忆的相关性怎么算"**：在线用 **embedding 余弦**（`search_facts` :1573-1583 算一次，同时喂给向量召回和 Utility），离线用**词覆盖率**兜底；召回层面另有 **BM25** 负责字面相关，三者经 **RRF 按排名**揉在一起，最后作为乘法因子参与总排序。

---

## 6. 代码位置速查

| 项 | 位置 |
|---|---|
| 常量 `SIM_THRESHOLD` / `SIM_TOPK` | `memory.py:56-57` |
| 常量 `BM25_K1` / `BM25_B` / `BM25_TOPK` | `pipeline/s001_retrievers.py` |
| 常量 `RRF_K` / `RRF_WEIGHTS` | `pipeline/s002_fusers.py` |
| 常量 `UTILITY_WEIGHT` / `UTILITY_HALF_LIFE_DAYS` | `pipeline/s003_scorers.py` |
| 常量 `NOVELTY_WEIGHT` | `pipeline/s003_scorers.py` |
| `cosine()` | `memory.py:181` |
| `tokenize()` | `pipeline/s001_retrievers.py` |
| `bm25_search()` | `pipeline/s001_retrievers.py` |
| `lexical_sim()` | `pipeline/s003_scorers.py` |
| `utility_boost()` | `pipeline/s003_scorers.py` |
| `content_sim()` | `pipeline/s003_scorers.py` |
| `novelty_boost()` | `pipeline/s003_scorers.py` |
| `rrf_fuse()` | `pipeline/s002_fusers.py` |
| 打分循环（各因子相乘） | `memory.py:1609-1625` |

> 行号随代码改动可能漂移，函数名为准。`memory_pg.py` 通过 `from memory import ...` 复用这些函数，改动一处两版生效。

---

## 7. 调参 / 开关

| 想调整 | 改哪里 |
|---|---|
| 向量召回更宽松 / 更严格 | `MEM_SIM_THRESHOLD`（默认 0.3） |
| 向量召回条数 | `SIM_TOPK`（默认 8） |
| 关键词路条数 | `BM25_TOPK`（默认 20） |
| 三路重要性 | `RRF_WEIGHTS`（默认 1:1:1） |
| Utility 中相关性占比 | 固定 50%（`0.5 * time_part + 0.5 * sim_part`），总权重 `MEM_UTILITY_WEIGHT`（默认 0.2） |
| 关掉 Utility / Novelty | `MEM_UTILITY=off` / `MEM_NOVELTY=off` |
