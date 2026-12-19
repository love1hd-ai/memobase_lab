# 接入 Agent 的方案

> 核心一句话：接入 Agent 本质是定三件事——**何时写、读什么、走哪条链路**。现有 FastAPI 服务（`server.py`）已有 `/chats`（缓冲写入）、`/chats/flush`、`/profile`、`/facts`、`/ask`，接入就是决定怎么组合它们。三种链路：**工具调用（推荐）/ 自动中间件 / 黑盒问答**。

---

## 方案① 工具调用（推荐）

把记忆包成 function tool 交给 Agent，由它自己判断何时调用。

| 工具 | 底层接口 | 说明 |
|---|---|---|
| `remember(messages)` | `POST /users/{uid}/chats` | 把一轮对话写进缓冲 |
| `recall(query, time_hint)` | **需新增** `GET /users/{uid}/recall` | 直接调 `search_facts()` 返回原文条目（带日期 / relation / content / 分数） |
| `get_profile()` | `GET /users/{uid}/profile` | 拿当前画像槽位 |
| `flush()`（可选） | `POST /users/{uid}/chats/flush` | 显式触发抽取 |

### 为什么必须新增 recall 端点

现有两个"读"接口都不能满足 Agent：

- `GET /facts?q=` 只是关键词 AND 匹配（`search_facts_keyword()`），走不到 BM25 + 向量 + 实体三路召回，也没有 RRF 融合、8 因子打分、rerank；
- `POST /ask` 返回的是 LLM 归纳后的**答案文本**，Agent 拿不到原始记忆条目，无法基于事实做多步推理。

新增的 `/recall` 应直接调 `search_facts(db, llm, uid, question, keywords, offline, now)`，返回结构化条目。建议响应字段：

```json
{
  "user_id": "...",
  "query": "用户的收货地址",
  "items": [
    {"id": 12, "fingerprint": "F-3fa81c9d2b7e", "happened_at": "2025-10-15", "relation": "", "object": "",
     "content": "杭州市西湖区xxx", "score": 0.83}
  ]
}
```

要点：
- `keywords` 从 query 抽取（可复用 `ROUTE_SYSTEM` 的路由结果，或让 Agent 直接传）；
- `time_hint` 走 `parse_time_hint()`，支持"去年/最近"这类相对时间；
- top-k 与总 token 设上限，避免一次注入过多；
- 离线模式（`LLM=None`）时 `offline=True`，`search_facts` 会退化为纯关键词/规则，仍返回原文。

### 工具描述怎么写

模型不会天然知道"什么时候该调记忆"，tool schema 的 description 要明确触发条件：

- `remember`：对话中出现用户的个人信息、偏好、过去做过的事时调用；
- `recall`：用户问题涉及"我之前说过 / 我的 X 是什么 / 某时间发生过什么"时调用；
- `get_profile`：需要用户当前稳定属性（住址 / 电话 / 偏好）时调用。

**优点**：Agent 按需读、按需写，符合自主性；记忆作为上下文素材参与推理，而非黑盒吐答案。
**代价**：依赖模型正确调用工具，可能漏调或乱调，需要 prompt + 描述双重引导。

---

## 方案② 自动中间件

包一层 `AgentRunner`，对 Agent 完全透明（类似 mem0 / LangChain 的 middleware）：

1. 每轮 user 消息进来 → 内部先 `recall`，把条目注入 system prompt；
2. Agent 正常回答；
3. 本轮 messages 自动进 `/chats` 缓冲，超 `MAX_BUFFER_TOKENS`（默认 1024）自动 flush。

伪代码：

```python
def agent_turn(uid, user_msg, agent):
    facts = recall(uid, user_msg, top_k=5)          # 自动检索
    ctx = format_memories(facts)                    # 注入上下文
    reply = agent.chat(system=ctx, messages=[user_msg])
    remember(uid, [user_msg, reply])                # 自动写入
    return reply
```

**优点**：零侵入，现有 Agent 代码不用改，体验最接近 mem0。**代价**：每轮都检索，容易注入无关记忆污染上下文、token 膨胀；需仔细调 top-k 和注入总量上限。

---

## 方案③ 黑盒问答

Agent 把问题直接转发给 `POST /users/{uid}/ask`，拿回答案文本。`ask()` 内部已完成「意图路由 → 多路检索 → 重排 → LLM 归纳」。

**优点**：改动最小，一个 HTTP 调用。**代价**：

- 写入还得另调 `/chats`，读写割裂；
- 内部又跑一次 LLM 归纳，Agent 拿不到原始事实，无法基于记忆做多步推理；
- 只适合"问答机器人"，不适合真正带工具的 Agent。

---

## 三种方案对比

| 维度 | ① 工具调用 | ② 自动中间件 | ③ 黑盒问答 |
|---|---|---|---|
| Agent 自主性 | 高（自己决定读/写） | 低（全自动） | 无 |
| 接入改动 | 中（加 recall 端点 + 工具定义） | 中（包 Runner） | 小（一个调用） |
| 能否做多步推理 | 能（拿原始条目） | 能（注入上下文） | 不能（只拿归纳答案） |
| 无关记忆污染风险 | 低（按需调） | 高（每轮都注入） | 无 |
| 适用场景 | 通用 Agent（推荐） | 快速改造现有 Agent | 简单问答机器人 |

> 建议在对话中展示的架构图见对话记录（三列链路：工具调用 / 自动中间件 / 黑盒问答）。

---

## 绕不开的工程点

1. **user_id 映射**：Agent 的 session / conversation id → `uid`，所有端点按它隔离（`server.py` 各接口都是 `/users/{uid}/...`）。
2. **写入时机坑**（重要）：`/chats` 只是缓冲，不会立刻抽取。Agent 刚说完"我叫张三"就问"我叫什么"，可能查不到。解决：在 `recall` 前先自动 `flush` 该用户缓冲，或提高 flush 频率（降低 `MAX_BUFFER_TOKENS`）。
3. **读的粒度**：top-k 限几条、总 token 上限、返回必须带 `happened_at`（否则时间信息丢失，"去年住哪"这类问题无法回答）。
4. **多实例并发**：现在 SQLite + `DB_LOCK` 只适合单进程；多个 Agent worker 要切 `memory_pg.py`，并借鉴 `REDIS.md` 里的用户级任务队列（避免同一用户并发重复 flush）与分布式锁。
5. **异步摘要收尾**：CLI 有 `wait_summary()` 排空队列，服务里是后台 daemon 线程；Agent 进程退出时要考虑排队中的摘要更新，避免丢更新。
6. **离线降级**：无 API key 时服务进 `OFFLINE`，`/chats` 不可写（返回 503），`/ask`、`/recall` 仍可返回检索到的原文；接入层要能处理这种降级。

---

## 建议方案

**方案①为主 + 方案②的自动 flush 辅助**：保留 Agent 的自主决策（按需 recall），同时在 recall 前自动 flush 该用户缓冲，避免"刚写入查不到"的坑。这样既灵活又不会出现写入延迟导致的问答断层。

下一步（待定）：确定方向后落地代码，重点是新增 `GET /users/{uid}/recall` 端点及其工具定义。
