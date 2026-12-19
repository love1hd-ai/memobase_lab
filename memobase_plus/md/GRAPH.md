# Graph Memory（实体增强召回）

> 检索排序里继 recency、importance 之后的第三个信号——但它不是「打分」，而是「多一路召回」。核心一句话：**写入时把事实里的实体抽出来建成反向索引，检索时命中实体的记忆作为独立一路参与 RRF 融合，捞回「语义不像、但其实是同一件事」的记忆。**

---

## 1. 它解决什么

向量和关键词都只回答「语义多像」，但很多问题问的是「**和谁有关**」。例：问「Alice 现在和什么项目有关」，两条记忆「我和 Alice 做 Q1 路线图」「Alice 负责产品策略」单独看都和查询语义不像，但它们共享实体 **Alice**。实体反向索引能把它们一起捞出来。

---

## 2. 表结构：`chronicle_entities`

一行 = 一个实体，`linked_fact_ids` 反指回 `event_chronicle.id`（事实的行 id；二部图，无独立边表）：

```sql
CREATE TABLE chronicle_entities (
    id BIGSERIAL PRIMARY KEY,
    user_id TEXT NOT NULL,
    entity TEXT NOT NULL,          -- 实体文本（= event_chronicle.object）
    entity_type TEXT,              -- PRODUCT / MEDICAL / LOCATION / GENERIC
    linked_fact_ids BIGINT[],      -- 反指 event_chronicle.id 的邻接表
    UNIQUE (user_id, entity)
);
```

- **SQLite 版**：`linked_fact_ids` 用 JSON 字符串存整数行 id（无数组类型）；**pgsql 版**：`BIGINT[]`。
- 引用认的是行 id 而不是内容指纹 `fingerprint`：事实被改写时行 id 不变，实体索引不会断链。
- 与 mem0 的 `mem0_entities` 对齐：一行一个实体 + `linked_memory_ids`；但我们用 `linked_fact_ids` 落到自己的行 id 上。

---

## 3. 数据来源：`object` 就是实体（无需额外抽取）

和 mem0 用 spaCy 抽实体不同，我们的 `event_chronicle.object` 在 **flush 的 LLM 分类阶段就已经是结构化实体**（「购买 → AirPods Pro」「过敏 → 青霉素」）。所以 `fact_entities` 只是写入时顺手建的反向索引：

- **主来源**：`event_chronicle.object`
- **跳过**：空 object、太短（<2 字）、以及停用词（`ENTITY_STOPWORDS`：商品/产品/订单/用户…这类「超级通用实体」建了会霸榜）
- **`entity_type`** 从 `relation` 反推（购买/退货/换货→PRODUCT；确诊/过敏→MEDICAL），替代 mem0 的 spaCy NER

```python
def _upsert_entity(user_id, entity, relation, fact_id):
    entity = (entity or "").strip()
    if not entity or len(entity) < 2 or entity in ENTITY_STOPWORDS:
        return
    # 已存在 -> linked_fact_ids 追加（去重）；不存在 -> 新建
```

`insert_fact` 只在 **fact 真正新插入**（非重复跳过）时触发 upsert，避免重复追加。

---

## 4. 检索：RRF 第三路

`search_facts()` 里，实体路和关键词路、向量路并列：

```python
# 3) entity 路：keywords 命中实体 -> linked_fact_ids 作为第三路
ent_rank = []
for e in db.search_entities(user_id, keywords):
    for fid in e["linked_fact_ids"]:
        if fid not in facts:
            facts[fid] = db.get_fact_by_ids([fid])[0]
        if fid not in ent_rank:
            ent_rank.append(fid)

fused = rrf_fuse(kw_rank, vec_rank, ent_rank)   # RRF_WEIGHTS = (1.0, 1.0, 1.0)
```

效果：某条 fact 的 `object` 命中查询词，它就在关键词路 + 实体路**同时**命中，RRF 累加双份分——这就是「实体命中的记忆获得排序加权」。同时实体路还能把 `content` 里没写全实体名、但 `object` 匹配的 fact 也捞进候选池。

---

## 5. 与相邻机制的位置

```
1. keyword 路     relation/object/content 模糊 LIKE
2. vector 路      pgvector / Python 余弦
3. entity 路      ← object 精确结构化字段的反向索引（Graph Memory）
4. RRF 融合       1/(60+rank)，三路等权
5. recency boost  温和时间衰减
6. importance boost  内容重要度
7. reranker       精排
```

实体路是「召回」层、不是「打分」层——它扩大候选 + 给实体命中的事实加权，最终分数仍走 RRF → recency → importance。

---

## 6. 第一版的边界（诚实标注）

| 已做 | 未做（TODO 后续） |
|---|---|
| 实体 = object，写入自动建索引 | 实体向量归一（同名不同写法的合并，mem0 用余弦≥0.95） |
| entity_type 从 relation 反推 | 多实体抽取（一句「买了 A 和 B」只记 object 一个） |
| 实体路 RRF 第三路 | 上位词/别名（「耳机」关联到「AirPods Pro」） |
| 存量回填 `--backfill-entities` | 跨实体多跳（A 关联 B、B 关联 C） |

第一版实体 ≈ object 精确文本，增量价值是「独立的 RRF 信号 + 架构就位」；向量归一和多实体抽取是让它真正发力的下一步。

---

## 7. 代码位置

| 项 | 位置 |
|---|---|
| 常量 `ENTITY_STOPWORDS` | `memory.py` |
| 常量 `RRF_WEIGHTS`(三路) | `pipeline/s002_fusers.py` |
| 函数 `infer_entity_type()` | `memory.py`（`rule_importance` 之后） |
| 表 `chronicle_entities` | 两版 `_init_schema` |
| 写入 `_upsert_entity()` | 两版 DB 类（`insert_fact` 内触发） |
| 查询 `search_entities()` | 两版 DB 类 |
| 回填 `backfill_entities()` | 两版 DB 类 |
| 检索第三路（`search_facts` 里） | 两版 `search_facts` |
| CLI `--backfill-entities` / `--list-entities` | 两版 `main()` |

`memory_pg.py` 通过 `from memory import ...` 复用纯逻辑。
