# 记忆系统落地设计

> 在 Memobase 基础上补全「状态/事实/流水分流 + 事件分桶上卷 + 长期事实库」，解决三个短板：
> 1. 画像只覆盖不保留历史 → 加事实库
> 2. 事件只增不减且 21 天窗口一刀切 → 改分桶上卷
> 3. 答不了「一年前买了什么」→ 加永久可检索的事实层

---

## 1. 总体架构

三条流水线串起三张表：

```
            ┌──────────────────────────────────────────────┐
            │              写入（在线 · 事件驱动）            │
            │  对话 → flush → 摘要 → 抽取 → 分流             │
            └───────┬──────────────┬──────────────┬─────────┘
                    ▼              ▼              ▼
              profiles(状态)   facts(事实)    events(流水·热层)
                UPDATE覆盖      APPEND永久       ↓ 定时上卷
                                              warm(周摘要)
                                                ↓
                                              cold(月/年摘要)

            查询（在线）：意图路由 → 命中对应表 → LLM 归纳
```

- **写入**：事件驱动，缓冲区超 1024 token 触发（沿用 Memobase 逻辑）。
- **压缩**：时间驱动，定时任务做分桶上卷（新增）。
- **查询**：意图路由，三类问题各走各的表。

---

## 2. 数据模型

SQLite 起步，生产换 Postgres（加 pgvector 存向量列）。

```sql
-- 画像：状态，主键唯一，UPDATE 覆盖
CREATE TABLE profiles (
  user_id    TEXT NOT NULL,
  topic      TEXT NOT NULL,        -- 主题：基本信息/联系方式/...
  sub_topic  TEXT NOT NULL,        -- 子主题：电话/所在城市/...
  content    TEXT NOT NULL,        -- 内容
  updated_at TEXT NOT NULL,
  PRIMARY KEY (user_id, topic, sub_topic)
);

-- 事实库：事实，追加永久，带结构化字段 + 向量
CREATE TABLE facts (
  user_id     TEXT NOT NULL,
  fact_id     TEXT NOT NULL PRIMARY KEY,
  subject     TEXT NOT NULL,       -- 主体：用户
  relation    TEXT NOT NULL,       -- 关系：购买/喜欢/过敏/退货...
  object      TEXT NOT NULL,       -- 对象：AirPods Pro
  happened_at TEXT NOT NULL,       -- 事实发生时间：2025-03-12
  content     TEXT NOT NULL,       -- 原始事实一句话
  embedding   BLOB,                -- 1536 维向量（NumPy 序列化）
  created_at  TEXT NOT NULL
);
CREATE INDEX idx_facts_user_time ON facts(user_id, happened_at);

-- 事件：流水，分桶上卷
CREATE TABLE events (
  user_id       TEXT NOT NULL,
  event_id      TEXT NOT NULL PRIMARY KEY,
  layer         TEXT NOT NULL,     -- hot / warm / cold
  bucket_id     TEXT NOT NULL,     -- 桶：2026-W49 / 2026-11 / 2026
  content       TEXT NOT NULL,     -- 原文(热) 或 摘要(温/冷)
  happened_at   TEXT NOT NULL,
  summarized_at TEXT               -- NULL=未压缩
);
CREATE INDEX idx_events_layer ON events(user_id, layer, bucket_id);
```

三个语义：**覆盖 / 追加 / 上卷**，分别对应三张表。

---

## 3. 流水线一：写入（在线）

```
flush(对话批次):
  0. 读 rolling_summary 旧摘要（MEM_SUMMARY_CONTEXT=on，默认开）
  0. 对话文本按 role 拼接：user + assistant 均纳入（MEM_AGENT_FACT=on，默认开；off 时只看 user）
  1. 摘要 = LLM(summary_prompt, 历史摘要作背景 + 对话 → 要点列表；助手确认/推荐/告知也写成要点并注明来源)
  2. 抽取 = LLM(extract_prompt, 摘要 → 条目)
  3. 分流 = LLM(classify_prompt, 每条 → 类型 + 结构化字段)
     类型=状态 → profiles UPSERT(覆盖)
     类型=事实 → facts INSERT(追加 + 打 embedding 向量)
     类型=流水 → events INSERT(layer=hot, bucket=本周)
  4. 事件热层同时保留本次摘要原文（用于后续上卷）
  5. 异步排队：旧摘要 + 本轮要点 → 后台单线程 LLM 增量改写 → rolling_summary 覆盖写（失败不影响主链路）
```

关键点：**分流是新增的核心动作**。同一条信息只进一条支路，避免「城市既进画像又进事实」的混乱。

---

## 4. 流水线二：压缩（离线 · 时间驱动）

分桶上卷，每份数据只总结一次、固化：

```
每周一 00:00:  hot 且 happened_at 满 7 天 → 周摘要 → 转 warm
每月 01 号:    4 份 warm 周摘要 → 月摘要 → 转 cold
每年 01 号:    12 份 cold 月摘要 → 年摘要 → 转 cold(更深)
```

实现要点：
- 只处理**新到期**的桶（`summarized_at IS NULL` 且时间达标），已固化的永不重算。
- 上层**只吃下层摘要**，不碰原始对话（避免滑动窗口重复）。
- bucket_id 决定归属：周 `2026-W49`、月 `2026-11`、年 `2026`。

---

## 5. 流水线三：查询（在线）

```
query(问题):
  1. 路由 = LLM(route_prompt, 问题 → 类型)
     状态类 → SELECT profiles WHERE user_id
     流水类 → SELECT events WHERE layer IN (hot,warm) AND 时间窗
     事实类 → 双检索 facts
  2. 事实类双检索:
     a. 结构化: WHERE relation/object 关键词匹配 + happened_at 时间过滤
     b. 向量: embedding(query) 与 facts.embedding 余弦相似度 top-k
     合并去重 → 按时间排序
  3. 归纳 = LLM(answer_prompt, 命中的记忆 + 问题 → 一句话回答)
```

---

## 6. Prompt 设计

### 6.1 分流（写入时判断状态/事实/流水）

```
你是一段对话记忆的分类器。给定一条从对话中抽取的要点，判断它属于哪类：

- 状态(state)：用户当前持续有效的属性或偏好，会随时间变化且只需保留最新。
  例：住址、电话、尺码、偏好。
- 事实(fact)：用户身上发生过的一次性事件，具有时间点，需要永久保留可追溯。
  例：购买了某商品、某天退货、某年确诊过敏。
- 流水(flow)：对话过程本身，既非稳定属性也非需长期追溯的事实。
  例：某次查询物流、某次咨询、闲聊。

输出 JSON：
{"type": "state|fact|flow",
 "topic": "...", "sub_topic": "...",
 "subject": "...", "relation": "...", "object": "...",
 "happened_at": "YYYY-MM-DD", "content": "..."}
```

### 6.2 周/月/年摘要（上卷时，同一模板换粒度）

```
把下面这一「{周|月|年}」的事件要点压缩成一段不超过 5 句的摘要，
保留：关键事件、用户的状态变化、重要偏好。丢弃纯过程性细节（订单号、物流查询等）。
只输出摘要正文。
```

### 6.3 查询意图路由

```
判断用户问题该去哪类记忆里找答案：
- state：问当前属性/偏好（住哪、电话多少、喜欢什么）
- flow：问近期发生的过程（上周退货怎样了）
- fact：问历史事实（哪年买了什么、某年发生了什么）
输出 JSON: {"type": "state|flow|fact", "keywords": ["..."], "time_hint": "..."}
```

### 6.4 事实归纳

```
根据下面检索到的记忆事实，用一句话回答用户问题。
若事实不足以回答，明确说「没有找到相关记录」。
事实：...
问题：...
```

### 6.5 主题归一化（新增，解决画像碎片化）

弱模型会自由命名 topic/sub_topic，导致同一信息落到不同主题（如 `基本信息::所在城市` vs `联系方式::所在城市`、两个电话号码分别躺在不同主题）。解法是**双层归一化**：

1. **分类时约束**：把规范主题词表 `TOPIC_TAXONOMY` 注入分类 prompt，要求模型只从词表里选 topic/sub_topic，不自创名字。
2. **写库时兜底**：`normalize_slot(topic, sub_topic, content, type)` 用「内容关键词规则 → 主题模糊匹配 → 子主题匹配 → 保留原值」四级回退，把模型输出强行归一到规范槽位。事实类的子主题直接跟 `relation`（购买/退货/退款/换货）走。

`TOPIC_TAXONOMY`（电商场景）：基本信息 / 联系方式 / 健康状况 / 家庭情况 / 工作与作息 / 消费偏好 / 兴趣爱好 / 物流偏好 / 售后偏好 / 购物记录。

---

## 7. 检索设计（结构化 + 向量双路）

- **结构化**：`relation`/`object` 精确匹配 + 关键词，`happened_at` 时间过滤。零依赖，兜底可靠。
- **向量**：`text-embedding-3-small`（1536 维）给 `content` 打向量，余弦相似度 top-k（默认阈值 0.3）。
- **融合**：两路结果按事实的行 id（`event_chronicle.id`）去重合并，统一按 `happened_at` 倒序，交给归纳。
- 向量存储：demo 阶段内存 NumPy + 暴力余弦（数据量 < 1w 条足够）；生产换 pgvector。

---

## 8. 任务调度

| 触发 | 类型 | 内容 |
|---|---|---|
| 写入超 1024 token | 事件驱动 | flush（写入流水线） |
| 每周一 / 每月1号 / 每年1号 | 时间驱动 | 上卷（压缩流水线） |

demo 阶段用「模拟时间推进」触发（按数据时间戳走到哪周就上卷哪周）；P1 换 APScheduler / cron。

---

## 9. 接口设计（P1 阶段，已实现于 `server.py`）

```
POST   /users/{uid}/chats         写入一段对话（缓冲，超 1024 token 自动 flush）
POST   /users/{uid}/chats/flush   手动触发该用户 flush
GET    /users/{uid}/profile       查画像
GET    /users/{uid}/events        查事件（?layer=&since=）
GET    /users/{uid}/facts         查事实（?q=&relation=&since=）
POST   /users/{uid}/ask           问答（意图路由 + 双检索 + 归纳）
POST   /admin/rollup              手动触发全量上卷（调试用）
GET    /health                    健康检查（画像/事实/事件计数）
```

技术栈：FastAPI + uvicorn + APScheduler（3.11）。多用户隔离靠 `user_id` 路径参数 + 每用户独立缓冲区；SQLite 单连接 + 全局锁串行化写。定时任务用 APScheduler 每天 00:05 跑一次 `rollup`（内部判断哪些周/月/年桶到期，只上卷新到期的）。

---

## 10. 技术选型

| 项 | demo（本次） | 生产 |
|---|---|---|
| 语言 | Python（复用现有 LLM 封装） | Python / Go |
| chat 模型 | glm-4-flash（dmxapi 中转） | 同 / 更强模型 |
| embedding | text-embedding-3-small（1536 维） | 同 / bge |
| 存储 | SQLite + 内存向量 | Postgres + pgvector |
| 调度 | 模拟时间推进 | APScheduler / cron / 队列 |
| 检索 | 结构化 + NumPy 余弦 | 结构化 + pgvector |

---

## 11. 与 Memobase 原版的差异

| 项 | Memobase | 本方案 |
|---|---|---|
| 画像 | UPDATE 覆盖 | 同 |
| 事件 | 只增不减 + 21 天窗口 | 分桶上卷（热/温/冷） |
| 事实 | 无（混进画像被覆盖） | 独立 facts 表，永久可检索 |
| 查询 | 画像 + 近21天事件 | 意图路由三路 |
| 调度 | 只有事件驱动 | 事件驱动 + 时间驱动 |

---

## 12. 分阶段落地

- **P0（已完成）**：`memory.py` 三表 + 三流水线，SQLite + 内存向量，100 段对话跑通，五类查询演示。
- **P1（已完成）**：`server.py` FastAPI 服务 + APScheduler 定时上卷 + 真实 API + 多用户隔离 + 主题归一化。
- **P2**：Postgres + pgvector + 多用户 + 队列 + 监控。

---

## 13. 已完成的改进项（第二轮，可客观度量）

1. **内容指纹稳定哈希**：`Python hash()` 对字符串每次进程随机化，会导致跨重启后同一条事实生成不同指纹、无法幂等去重。改用 `hashlib.sha1` 的 `stable_id()`，跨进程稳定。这一列现在叫 `fingerprint`（原 `fact_id`），与行 id 分开：行 id 标识这一条事实，改写内容也不变；指纹标识这段内容，同一用户下相同内容只写一条，改写后按新内容重算。
2. **事实去重**：`facts` 写入改 `INSERT OR IGNORE`（幂等）+ 写入时向量相似度去重（新事实与已有事实余弦 ≥ `DEDUP_THRESHOLD=0.9` 则跳过，含批内去重）。
3. **过程性内容过滤**：`PROCESS_KEYWORDS` + `is_process_content()` 把「订单号/物流/保修/优惠券/催发货」等误归 fact 的条目降级为 flow；同时在分类 prompt 里加铁律约束。
4. **记忆质量评测**：`eval.py` + `data/eval.json`，三类可复现打分——画像状态槽位召回 / 事实库召回 / 问答准确率。ground truth 只收「不随数据截止点变化」的稳定事实，便于跨模型/跨参数横向对比。
5. **服务工程化**：`server.py` 加 API 鉴权（`MEM_API_TOKEN`）、缓冲区持久化（`output/buffers.json` 重启恢复）、向量阈值可配置（`MEM_SIM_THRESHOLD`）、事实向量进程内缓存（`_vec_cache`）。
6. **LLM 重试**：`LLMClient._post_retry()` 对 chat/embed 加指数退避重试（1s/2s/4s），应对中转接口偶发超时。
7. **LLM 写入决策**（`MEM_LLM_DECISION=on`，默认开）：规则层 `cosine ≥ 0.9` 仍直接去重；相似度落在 `[0.65, 0.9)` 的疑似冲突才调 LLM 做 ADD/UPDATE/DELETE/NOOP（top-3 旧记忆），异常或解析失败回退 ADD。UPDATE/DELETE 同步维护 `chronicle_entities` 反向索引。阈值可用 `MEM_CONFLICT_THRESHOLD`、`MEM_DECISION_TOPK` 调整。
8. **Frequency + Utility**（`MEM_FREQUENCY` / `MEM_UTILITY`，默认开）：频次因子 `1 + 0.15·log1p(access_count)/log1p(100)`；效用因子 `1 + 0.2·(0.5·时间衰减 + 0.5·query 相关性)`。`event_chronicle` 新增 `last_accessed`（老库自动迁移），`ask()` 对 top-3 命中事实回写 `access_count+1` 与访问日期；保持度组件开启时由 `touch_fact` 一并写，避免重复计数。离线时相关性用词覆盖率兜底。
9. **agent 事实一等公民**（`MEM_AGENT_FACT=on`，默认开）：`blob_text()` 按 role 拼接，`flush` 的对话文本含 assistant 消息（带 alias 标注来源）；摘要 prompt 要求把助手的确认/推荐/告知写成要点并注明「助手告知/确认」，分类器照常归类这类要点。`off` 时回退为只看 user。
10. **Novelty / Confidence / Interference**（`MEM_NOVELTY` / `MEM_CONFIDENCE` / `MEM_INTERFERENCE`，默认开）：7 维评分剩余三维。Novelty = `1 + 0.1·(1 − 与同批候选的最大词覆盖率)`；Confidence 复用 `importance_src` 分级 manual>decision>llm>rule（LLM UPDATE 写入时标 `decision`）；Interference 命中矛盾对或否定词时乘 `0.9`。矛盾对由 `fact_conflicts` 表维护（ADD 时登记、DELETE/UPDATE 时清理），否定词正则兜底老库。三个权重可用 `MEM_*_WEIGHT` 覆盖。至此 7 维评分全部接入 `search_facts` 的乘法 boost 链。

运行评测：`python3 eval.py`（含 LLM 问答）或 `python3 eval.py --no-llm`（只评状态/事实）。

## 14. 模型对比与评测可靠性（第三轮）

### 14.1 关键结论：`gpt-4.1-nano` 并不比 `glm-4-flash` 强

`~/.bashrc` 里 `OPENAI_API_MODEL_CHEAP=gpt-4.1-nano` 的变量名是 **CHEAP**——它是"便宜/极简"档模型，不是更强模型。同口径（60 段对话 + 修正后评测集 + temperature=0）实测：

| 指标 | glm-4-flash | gpt-4.1-nano |
|---|---|---|
| 状态召回 | **83% (5/6)** | 67% (4/6) |
| 事实召回 | 75% (3/4) | 75% (3/4) |
| 问答准确率 | 100% (3/3) | 100% (3/3) |
| 单次运行耗时 | 约 5 分钟 | 约 1 分 20 秒 |

同口径下 **glm-4-flash 反而略优**（状态召回更高），nano 只是更快。**但 nano 有更精细的分类倾向**（把"换大一码"归 `换货` 而非 `退货`、把"寻找夜跑鞋"归 `寻找` 而非 `购买`），这既是优点（分类更准）也曾被不精确的 ground truth 误判为"召回差"。想真正提精度，需要换**更上一档**的模型（如 gpt-4o / claude），本机未配置，待接入。

### 14.2 评测集 ground truth 的修正

初版 ground truth 把源数据里"儿童积木换大一码"误标为 `退货:积木`，把"分期免息咨询"误标为"已购买"——导致"分类粗糙的模型反而高分"。修正原则：**ground truth 必须严格对齐源数据的真实语义**（换货≠退货、寻找≠购买），否则评测会奖励错误的分类。

修正后 `fact_expect`：`购买:AirPods` / `换货:积木` / `退货:SF1330902` / `购买:手机`。

### 14.3 评测必须 temperature=0

实测发现：`temperature=0.2` 时，**同一个模型、同一个库、同一条问题，两次运行答案不同**（nano 对"用什么快递"一次答"没有找到记录"、一次答"偏好顺丰"）。LLM 问答本身有随机性，单次评测分数不可靠。已在 `eval.py` 里把问答阶段 `llm.temperature = 0.0` 保证确定性；`LLMClient.temperature` 也改为实例属性（默认 0.2，评测可覆写）。

**注意**：写入阶段（摘要/分流/上卷）仍用 `temperature=0.2`，所以"抽取出哪些事实"本身也有随机性——本次 flash 抽中了"颜色偏好"、上次没抽中，导致状态召回 83%↔67% 波动。若要完全可复现的写入评测，需把写入阶段也设 `temperature=0` 或多次运行取平均。

### 14.4 仍存的两个一致短板（两模型都未命中）

- **消费偏好::颜色偏好**（用户喜欢蓝色）与 **售后偏好::发票需求**（要电子普通发票）两个状态槽位，两个模型都没抽进画像。前者可能被归到 fact/flow，后者"开发票"被当过程处理——属分类边界的持续难点，非归一化能解决。

---

## 15. 最终表结构定位（6 张核心表）

演进到 pgsql 版后，核心表从 SQLite 版 3 张扩到 6 张，覆盖五个时间维度 + 一个实体维度：

| 现在 | 过去（行为） | 过去（状态） | 最近/概览 |
|---|---|---|---|
| `user_profiles` | `event_chronicle` | `profile_history` | `user_events` + `event_rollup` |
| （画像） | （事实编年） | （版本历史） | （流水原文 + 上卷摘要） |

- **`user_profiles`**（复用官方）——用户**现在**是什么状态，覆盖写。回答「现在住哪/穿多大码」。
- **`event_chronicle`**（自建）——用户**过去做过什么**（一次性行为），追加永久 + pgvector 检索。回答「一年前买了什么」。附带 `mem_type` 列（semantic/episodic/procedural，写入时规则推断），检索打分乘 mem0 风格的 `type_weight`（0.6/0.3/0.1）。
- **`profile_history`**（自建）——画像的**版本历史**，追加有效区间。回答「一年前住在哪」这类状态回溯。
- **`user_events`**（复用官方）——事件**原文**（hot 层，含向量列）。
- **`event_rollup`**（自建）——时间桶**上卷摘要**（warm/cold 层，含向量列）。
- **`chronicle_entities`**（自建）——事实的**实体反向索引**（Graph Memory）。`entity`=object、`entity_type`（从 relation 反推）、`linked_fact_ids`（反指 `event_chronicle.id`，即事实的行 id）。检索时作为 RRF 第三路，命中实体的记忆获得排序加权。回答「和 Alice 有关的所有事」这类实体聚合查询。
- **`rolling_summary`**（自建）——每个用户一行的**长期摘要**（`user_id` 主键，覆盖写）。抽取时作为背景注入 prompt 消解指代，flush 后由后台单线程增量改写，与分桶上卷摘要（`event_rollup`）是不同的东西：前者是用户画像的滚动压缩，后者是时间桶的内容压缩。
- **`fact_conflicts`**（自建）——事实的**矛盾对索引**（Interference 打分用）。`fact_a`/`fact_b` 无序规范化（a<b）避免重复，写入时若新事实与相似旧事实含否定词则登记，DELETE/UPDATE 时清理；打分时命中任一对即施加惩罚，否定词正则兜底老库。

归属划分：`user_profiles`、`user_events` 复用官方 memobase 表；`profile_history`、`event_chronicle`、`event_rollup`、`chronicle_entities`、`rolling_summary`、`fact_conflicts` 为自建的六块（状态历史 + 事实分流 + 时间桶上卷 + 实体反向索引 + 长期摘要 + 矛盾对索引）。

> 与第 2 节的 SQLite 三表（`profiles` / `facts` / `events`）是演进关系：`profiles` → `user_profiles`；`facts` 改名 `event_chronicle`；`events` 拆成 `user_events`（hot）+ `event_rollup`（warm/cold）；并新增 `profile_history`、`chronicle_entities`。SQLite 版对应 5 张（`events` 未拆，靠 `layer` 列区分 hot/warm/cold，同样有 `chronicle_entities`）。
