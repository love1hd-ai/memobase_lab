# TODO —— mem0 还没用到的算法

> 基线：当前实现 = **memobase 三表三流水线骨架** + **mem0 检索层**（关键词+向量双路召回 → RRF → recency boost → importance boost → reranker）。
> 本文件只列「mem0 有、但我们还没用」的部分，按优先级排，供后续逐个落地。

---

## 已实现（划清 TODO 边界，避免重复）

- 事实抽取（LLM 分类 state/fact/flow）
- 语义去重（向量余弦）
- 混合召回：关键词（SQL LIKE）+ 向量（pgvector / Python 余弦）
- RRF 融合
- recency boost（半衰期 90 天，查询时算）
- importance boost（LLM / 规则 / 手动 三路，均可空）
- reranker（bge cross-encoder，可选；LLM listwise 重排已于 2026-12-11 移除，`MEM_RERANKER` 留空即关闭）
- 时间推理（parse_time_hint + profile_history 状态历史）
- 分桶上卷（hot 原文 → warm 周 → cold 月/年）
- 记忆类型 + type_weight（semantic 0.6 / episodic 0.3 / procedural 0.1，规则推断 + 手动覆盖）
- LLM ADD/UPDATE/DELETE/NOOP 决策（规则优先、只在冲突区调 LLM，默认开）
- Frequency + Utility 访问信号（log 频次 + 距上次访问/query 相关性，默认开）
- 滚动摘要上下文（抽取时注入历史摘要，flush 后后台增量更新，默认开）
- agent 事实一等公民（助手确认/推荐/告知也纳入抽取，默认开）
- 7 维评分全部落地：Importance / Recency / Frequency / Utility / Novelty / Confidence / Interference

---

## P0 —— 收益最大，优先落地

- [x] **Graph Memory（实体增强召回）** ✅ 已落地
  - mem0 做什么：写入时抽实体、把「同一实体的记忆」连起来；检索时命中实体的记忆加 `ENTITY_BOOST_WEIGHT=0.5` 增益（并按关联记忆数衰减，防止通用实体霸榜）。
  - 落地方式：新建 `chronicle_entities` 表（`entity`/`entity_type`/`linked_fact_ids`，UNIQUE(user_id,entity)）。写入时从 `event_chronicle.object` 抽实体（跳过空/停用词，`entity_type` 从 relation 反推）；检索时 keywords 命中实体 → `linked_fact_ids` 作为 **RRF 第三路**参与融合。实体向量归一、多实体抽取留待后续。

## P1 —— 补评分维度（7 维里我们只覆盖了 2 维）

- [x] **Frequency（访问频次）**（已落地 2026-12-10，两版同步）
  - mem0：访问次数越多分越高，`log` 归一、封顶 100。权重 0.15。
  - 已落：`frequency_boost()` = `1 + 0.15 × min(1, log1p(access_count)/log1p(100))`，因子 [1, 1.15]。`access_count` 列原保持度组件已建，现由 `ask()` 对采用进答案的 top-3 独立回写 +1（不依赖保持度组件）；`MEM_FREQUENCY=off` 关闭，`MEM_FREQUENCY_WEIGHT` / `MEM_FREQUENCY_CAP` 可调。

- [x] **Utility（实用性）**（已落地 2026-12-10，两版同步）
  - mem0：距上次访问时间 + 与近期上下文（文件/查询）的相关性。权重 0.2。
  - 已落：`event_chronicle` 加 `last_accessed` 列（老库自动迁移），`utility_boost()` = `1 + 0.2 × (0.5×exp(-ln2·距上次访问天数/7) + 0.5×相关性)`，因子 [1, 1.2]。相关性优先用向量余弦，离线时以 `lexical_sim()`（查询词覆盖率）兜底；`last_accessed` 为空时以 `happened_at` 为参考。`ask()` 回写时与 Frequency 共用同一次访问（保持度组件开启时由 `touch_fact` 一并写，不重复 +1）。`MEM_UTILITY=off` 关闭，`MEM_UTILITY_WEIGHT` / `MEM_UTILITY_HALF_LIFE_DAYS` 可调。

- [x] **BM25 替代 LIKE**（已落地 2026-12-10）
  - mem0：关键词路用 BM25 打分，按查询词数自适应 sigmoid 归一化（词越少越陡）。
  - 为什么：专有名词/型号（AirPods、SF1310765、订单号）命中会准很多。
  - 已落：`memory.py` 新增 `tokenize()`（英文/数字整词 + 中文 bigram，免词典）+ `bm25_search()`（Robertson-Sparck Jones IDF 平滑，k1=1.5/b=0.75）；`search_facts` 的 keyword 路改为 `get_all_facts` 全量拉取 → BM25 打分进 RRF。`search_facts_keyword`（LIKE）保留，仅 CLI `--mark-important` 标注用。两版（SQLite/pg）同步。

## P2 —— 结构性升级

- [x] **LLM ADD/UPDATE/DELETE/NOOP 决策**（已落地 2026-12-10，两版同步）
  - mem0：每条候选事实先向量召回 top-K 相似旧记忆，再让 LLM 四选一决定怎么写（而非规则）。
  - 已落：`MEM_LLM_DECISION=on`（默认开，`off` 关闭）。规则优先：余弦 ≥ `DEDUP_THRESHOLD=0.9` 仍直接跳过、零 LLM 调用；相似度落在 `[MEM_CONFLICT_THRESHOLD=0.65, 0.9)` 才把 top-K（`MEM_DECISION_TOPK=3`）相似旧记忆交给 LLM 四选一。
  - UPDATE 保留原 `fact_id` 改写并同步实体反向索引；DELETE 删除旧事实并清理实体索引；NOOP 不动；ADD 走原 INSERT。LLM 调用异常或输出非法自动回退 ADD，不阻断写入。`flush()` 返回 `decisions` 统计，CLI 打印冲突次数与四种决策分布。

- [x] **记忆类型 + type_weight**（已落地 2026-12-10，两版同步）
  - mem0：episodic / semantic / procedural 三类，打分乘 `type_weight`（semantic 0.6 / episodic 0.3 / procedural 0.1）。
  - 已落：`event_chronicle` 加 `mem_type` 列（老库自动迁移）；`infer_mem_type()` 把我们的 fact 规则映射到三类——教程/步骤/用法→procedural，购买/退货/确诊/搬家等一次性经历→episodic，其余（偏好/身份/知识）→semantic；写入时自动推断，`search_facts` 打分乘 `type_boost()`。老库 NULL 行查询时现场兜底推断，也可用 `--backfill-mem-type` 落库、`--set-mem-type` 手动覆盖。权重可用 `MEM_TYPE_WEIGHTS="0.6,0.3,0.1"` 覆盖，`MEM_TYPE_WEIGHT=off` 整体关闭。

- [x] **保持度 retention（按 Ebbinghaus 遗忘曲线衰减）+ STM/LTM 双店生命周期**（已落地 2026-12-10，做成可选组件，代码在 `pipeline/s003_scorers.py` 和 `pipeline/s005_touch.py`，原 `forgetting.py`）
  - mem0/opencode-mem0：`strength *= e^(-decay_rate·days)`，访问越多衰减越慢；`strength>0.7 且 access>3` 升级 LTM（慢衰减/不衰减），否则 STM（快衰减）。
  - 已落：保持度组件（`MEM_RETENTION=on` 启用，默认 off 零影响）。**惰性衰减**（不跑定时任务，读时用 `last_decayed_at` 现场结算）+ 访问恢复（`s += (1-s)×0.5`，向 1.0 恢复一半）+ 单调升级（access≥3 且 s>0.7 → LTM）。`event_chronicle` 加 `base_retention/last_decayed_at/access_count/tier` 四列；`search_facts` 加第四因子 `retention_boost`（floor 0.5 留底）；`ask` 返回前 touch top-3。详见 `RETENTION.md`。

- [x] **多信号加权和融合（可选替代 RRF）**（已落地 2026-12-10，仅 pgsql 版）
  - 已落（2026-12-11）：融合再加一种乘积方式 `MEM_FUSION=product`（`product_fuse()`，在 `pipeline/s002_fusers.py`），各路分数按权重为指数相乘，弱的一路会拖住整体；某一路没召回时按 `PRODUCT_MISS`（默认 0.3，环境变量 `MEM_PRODUCT_MISS`）留底，避免总分归零。仅 pgsql 版。
  - mem0：`score = w_rel·relevance + w_imp·importance + w_rec·recency`（加性融合，保留绝对分）。
  - 已落：`memory_pg.py` 加 `FUSION_MODE` 开关（`MEM_FUSION=rrf|sum|product`，默认 rrf）+ `sum_fuse()` 加权和融合，`sum_fuse` 现在在 `pipeline/s002_fusers.py`（BM25 用 `1-e^{-s}` 饱和、余弦、实体命中按 1.0，三路权重 `FUSION_WEIGHTS=(1,1,1)`）。切换点只在「多路融合」层，boost（recency/importance/retention）两种模式共用乘法。SQLite 版已废弃，不接入。

## P3 —— 抽取与数据源增强

- [x] **滚动摘要上下文**（已落地 2026-12-11，两版同步）
  - mem0：抽取时读 3 源——最新一轮 + 滚动摘要 + 最近 M 条消息；后台异步维护摘要。
  - 已落：`rolling_summary(user_id PK, summary, updated_at)` 每个用户一行覆盖写。`flush()` 抽取前读旧摘要，用 `SUMMARY_CONTEXT_PREFIX` 拼在对话前面注入 prompt（明确「摘要只作背景、不重复抽取」）；flush 尾部把「旧摘要 + 本轮要点」投递到后台单线程队列，由 `SUMMARY_UPDATE_SYSTEM` 增量改写后覆盖写回，不阻塞主写入链路，失败只告警不影响事实入库。
  - 最近 M 条原文窗口**未做**（mem0 当前主链路也不显式传它）：只补了摘要这一源。
  - 开关：`MEM_SUMMARY_CONTEXT=off` 关闭（默认开），`MEM_SUMMARY_MAX_CHARS=1200` 控制摘要长度上限防膨胀。CLI：`--show-summary` / `--clear-summary`。

- [x] **agent 事实一等公民**（已落地 2026-12-11，两版同步）
  - mem0 新版：agent 说的话和用户的话同权重存（旧版会忽略 agent 陈述）。
  - 已落：`blob_text(session, include_agent)` 按 role 拼接（`客服小贝(assistant): …` 带 alias 便于区分来源），`flush_chat_text()` 按开关决定是否纳入助手消息；`SUMMARY_SYSTEM` 明确要求把助手的确认/推荐/告知写成要点并注明来源，分类器也被告知这类要点照常归类、不要丢弃。`offline_summary()` 用关键词识别助手消息（推荐/确认/预约/告知等）。`MEM_AGENT_FACT=off` 回退为只看 user 的旧行为。

- [x] **opencode-mem0 剩余 3 维评分**（已落地 2026-12-11，两版同步）
  - Novelty（0.1）：`novelty_boost()` = `1 + 0.1×(1 − max词覆盖率)`，以本批召回的其他候选为邻居，越独特加分越多；无邻居取中性 1.0。
  - Confidence（0.1）：`confidence_boost()` 复用 `importance_src` 分级 manual(1.0) > decision(0.9) > llm(0.8) > rule(0.5)，因子 [1, 1.1]；LLM UPDATE 决策写入时把来源标为 `decision`。
  - Interference（-0.1）：`interference_boost()` = `1 − 0.1`（命中矛盾对或内容含否定词）。新建 `fact_conflicts(user_id, fact_a, fact_b)` 维护矛盾对（ADD 时新事实与相似旧事实含否定词即登记；DELETE/UPDATE 时清理）；否定词正则兜底覆盖老库。
  - 开关：`MEM_NOVELTY` / `MEM_CONFIDENCE` / `MEM_INTERFERENCE` 默认开、可单独 off；权重 `MEM_NOVELTY_WEIGHT` / `MEM_CONFIDENCE_WEIGHT` / `MEM_INTERFERENCE_WEIGHT` 可调。

---

## 参考：opencode-mem0 的 7 维评分权重

| 因子 | 权重 | 含义 | 现状 |
|---|---|---|---|
| Importance | 0.25 | 内容重要度（关键词/技术词/类型） | ✅ 已做（LLM+规则+手动） |
| Utility | 0.2 | 距上次访问 + 与近期上下文相关性 | ✅ 已做（半衰期 7 天 + query 相关性） |
| Recency | 0.2 | 距创建时间的指数衰减（半衰期 7 天） | ✅ 已做（半衰期 90 天） |
| Frequency | 0.15 | 访问次数 log 归一 | ✅ 已做（封顶 100） |
| Novelty | 0.1 | 与同上下文记忆的差异度 | ✅ 已做（同批候选词覆盖率取反） |
| Confidence | 0.1 | 来源可信度（手动加分） | ✅ 已做（manual>decision>llm>rule） |
| Interference | -0.1 | 矛盾/否定惩罚 | ✅ 已做（矛盾对表 + 否定词兜底） |

---

## 建议落地顺序

1. **Graph Memory**（P0）—— 与现有三元组最契合，收益最大。✅ 已完成
2. **BM25**（P1）—— 专有名词召回质量明显提升。✅ 已完成
3. **Frequency + Utility**（P1）—— 补上 7 维里最缺的两维，只加两列 + 查询后 UPDATE。
4. 其余按需。

> 相关文档：`DESIGN.md`（表结构/流水线）、`BOOST.md`（recency）、`IMPORTANCE.md`（importance）、`GRAPH.md`（实体增强召回）。
