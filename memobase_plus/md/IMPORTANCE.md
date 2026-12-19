# Importance Boost（内容重要度加权）

> 记忆检索排序里与 `recency boost` **正交**的第二个信号。核心一句话：**语义相关度相同时，越「重要」的记忆越靠前（健康/支付等高危信息上浮，闲聊/一次性流水下沉），且三路来源都可空——没有信号就不增不减。**

`recency` 回答「记忆多新」，`importance` 回答「记忆多重要」。两者独立相乘，一起作用在 RRF 融合分上。

---

## 1. 三路重要度来源（均可空）

| 来源 | 谁打分 | 何时算 | 空值语义 |
|---|---|---|---|
| **LLM 打分**（主流） | 抽取模型 | 写入分类时顺带输出 | 模型没填 = 无信号，交给下一路 |
| **规则/启发式**（兜底） | 关键词表 | LLM 没给分时兜底 | 无命中 = 无信号 |
| **手动标注**（覆盖） | 用户 | 写入后主动标记 | 用户没标 = 无信号 |

### 1.1 LLM 打分

`CLASSIFY_SYSTEM` 提示词里新增了 `importance` 字段，让模型在分流时顺带回答「这条记忆对未来问答有多关键」：

- 健康/过敏/确诊/用药、支付/银行卡/身份证/紧急联系人等高危信息 → `0.8~1.0`
- 普通偏好/一般购买 → `0.4~0.6`
- 闲聊/寒暄/一次性流水/物流查询 → `0~0.3`

模型输出的 `importance` 被 `extract_json` 解析后走 `merge_importance`，不填或填非数字则视为无信号。

### 1.2 规则/启发式（opencode-mem0 思路）

关键词兜底，命中高危词加分、命中寒暄词减分：

```python
IMPORTANT_KEYWORDS = ("过敏", "确诊", "疾病", "用药", "紧急", "支付", "银行卡", "身份证", "密码", ...)
TRIVIAL_KEYWORDS  = ("哈哈", "谢谢", "好的", "收到", "寒暄", "闲聊", "天气", "在吗", ...)

def rule_importance(content):
    if any(kw in content for kw in IMPORTANT_KEYWORDS): return 0.9
    if any(kw in content for kw in TRIVIAL_KEYWORDS):  return 0.1
    return None   # 无命中 = 无信号
```

注意它是**兜底**：只在 LLM 没给分时启用（见 2. 合并优先级）。

### 1.3 手动标注

用户主动标记某条记忆重要，写入后覆盖：

```bash
python3 memory_sqlite.py --mark-important "耳机" --score 0.95   # 按关键词匹配事实并标注
python3 memory_sqlite.py --list-facts                            # 查看每条事实的 importance 及来源
```

底层走 `db.set_fact_importance(user_id, fact_id, importance, source="manual")`，其中 `fact_id` 是事实的行 id（`event_chronicle.id`）。

---

## 2. 三路合并：手动 > LLM > 规则

```python
def merge_importance(llm_score=None, rule_score=None, manual_score=None):
    for score, src in ((manual_score, "manual"), (llm_score, "llm"), (rule_score, "rule")):
        if score is None:
            continue
        s = float(score) if 合法数字 else 跳过
        return clamp(s, 0, 1), src      # 第一路非空即胜出
    return None, None                    # 三路全空 = 无信号
```

优先级体现「谁更可信」：**用户主动标的最可信，模型判断次之，关键词兜底最粗**。

---

## 3. 公式（留底映射）

```python
IMPORTANCE_FLOOR = 0.5

def importance_boost(importance, floor=IMPORTANCE_FLOOR):
    if importance is None:
        return 1.0                    # 无信号：不增不减
    return floor + (1.0 - floor) * importance   # [0.5, 1.0]
```

| importance | factor | 含义 |
|---|---|---|
| 空（无信号） | **1.0** | 不参与加权 |
| 1.0（很重要） | 1.0 | 完整保留 |
| 0.5（中性） | 0.75 | 温和下沉 |
| 0.0（不重要） | **0.5（下限）** | 压到一半，但永不归零 |

曲线（横轴=importance，纵轴=factor）：

![importance boost 曲线](importance_boost.png)

与 recency 一样做**留底映射**：不重要 ≠ 归零，只是下沉，保住「宁可多给候选、不彻底抹掉」的原则。

---

## 4. 在检索链中的位置

`search_facts()` 完整链路，importance 是 recency 之后的乘子：

```
1. keyword 路        按「命中关键词数」降序排名
2. vector 路         按余弦相似度降序排名
3. RRF 融合          1/(k+rank)
4. recency boost     factor_recency = (1 + r·recency)/(1 + r)   ∈ (0.909, 1]
5. importance boost  factor_importance = floor + (1-floor)·imp  ∈ [0.5, 1] 或 1.0(空)
6. reranker          cross-encoder 精排（可选，`MEM_RERANKER=cross-encoder`，留空关闭）
```

```python
for fid, rrf_score in fused:
    f = facts[fid]
    s = rrf_score
    if now is not None:
        s *= recency_boost(f["happened_at"], now)
    s *= importance_boost(f.get("importance"))   # 无信号时 = 1，不影响
    scored_facts.append((s, f))
```

**关键差异**：recency 在「带时间意图」时会被主动关闭（避免二次惩罚老事实），importance **始终生效**——它和「多新」无关，和「多重要」有关。

---

## 5. 存储落地

`event_chronicle`（事实表）新增两列，均可空：

```sql
importance     REAL      -- 合并后的最终分 [0,1]，NULL = 无信号
importance_src TEXT      -- 来源：manual | llm | rule
```

- 写入时（`flush`）：`importance = merge(LLM打分, 规则兜底, 手动=None)`，随事实一起落库。
- 手动标注时：`set_fact_importance` 直接 `UPDATE`，覆盖之前的合并值（source 记为 manual）。
- 迁移：老库自动补列（SQLite 用 `PRAGMA table_info` 探测 + `ALTER`，pgsql 用 `ADD COLUMN IF NOT EXISTS`）。

**为什么只加在事实表**：importance 是「多条记忆竞争时的排序信号」，只有 `event_chronicle` 走多路召回+排序。画像（`user_profiles`）是全量取回、流水（`user_events`）是追加展示，不参与排名，故不加（后续若要对画像做「优先展示」，可按同一模式扩展）。

---

## 6. 与相邻机制的边界

| 机制 | 作用维度 | 空/关闭语义 |
|---|---|---|
| 关键词 / 向量召回 | 语义相关 | — |
| RRF 融合 | 跨路排序（只看排名） | — |
| recency boost | 时间新鲜度 | 带时间意图时关闭 |
| **importance boost** | **内容重要度** | **importance 为空 → 1.0（不生效）** |
| reranker | 语义精排 | — |

recency 是「软时间信号」，importance 是「软内容信号」，两者独立相乘、互不替代。

---

## 7. 代码位置

| 项 | 位置 |
|---|---|
| 常量 `IMPORTANCE_FLOOR` | `pipeline/s003_scorers.py` |
| 常量 `IMPORTANCE_RULE_HIGH` / `IMPORTANCE_RULE_LOW` | `memory.py` |
| 关键词表 `IMPORTANT_KEYWORDS` / `TRIVIAL_KEYWORDS` | `memory.py`（`is_process_content` 之后） |
| 函数 `rule_importance()` | `memory.py` |
| 函数 `merge_importance()` | `memory.py` |
| 函数 `importance_boost()` | `pipeline/s003_scorers.py` |
| 提示词 `CLASSIFY_SYSTEM` 增加 `importance` | `memory.py` |
| 表结构 `importance` / `importance_src` | `event_chronicle`（两版 `_init_schema`） |
| 写入合并（`flush` 里） | `memory.py` |
| 检索应用（`search_facts` 里） | `memory.py` + `memory_pg.py` |
| 手动标注 `set_fact_importance()` | 两版 DB 类 |
| CLI `--mark-important` / `--score` / `--list-facts` | 两版 `main()` |
| 曲线图脚本 | `tmp/importance_boost_png.py` |

`memory_pg.py` 通过 `from memory import ...` 复用纯逻辑，改动一处两版生效。

---

## 8. 调参指南

| 想达到的效果 | 调整 |
|---|---|
| 更强调重要度（重要记忆更靠前、不重要更沉） | 减小 `IMPORTANCE_FLOOR`（如 0.3 → 范围 [0.3, 1]） |
| 更温和（几乎不看重要度） | 增大 `IMPORTANCE_FLOOR`（如 0.8 → 范围 [0.8, 1]） |
| 扩大规则命中面 | 往 `IMPORTANT_KEYWORDS` / `TRIVIAL_KEYWORDS` 加词 |
| 调整规则打分强弱 | 改 `IMPORTANCE_RULE_HIGH` / `IMPORTANCE_RULE_LOW` |

> 下限公式：`floor = IMPORTANCE_FLOOR`。floor 越小，低重要度记忆被压得越低。
