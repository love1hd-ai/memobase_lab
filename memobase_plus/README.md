# memobase_plus

给 Agent 用的长期记忆系统：模仿 memobase 的三表三流水线骨架，检索层吸收 mem0 的算法
（多路召回 + RRF 融合 + 多因子打分 + 可选重排 + 访问回写）。

```python
from memobase_plus import Memory

with Memory() as m:
    m.remember([{"role": "user", "content": "我叫张三，住在杭州"}], user_id="u1")
    print(m.recall("我叫什么", user_id="u1"))
    print(m.profile("u1"))
```

无 API key 时自动进入离线模式（规则抽取 + 关键词检索），流程照跑不报错。

---

## 目录分层

```
memobase_plus/
├── __init__.py          # 包导出：from memobase_plus import Memory
├── server.py            # HTTP 服务（FastAPI），只引用 core/engine.py
├── eval.py              # 评测脚本，只引用 core/engine.py
├── demo.py              # 流程演示（离线 mock 数据）
├── core/                # 被导入的实现
│   ├── engine.py        # 对外门面：Memory 类（缓冲、锁、用户隔离）
│   ├── memory.py        # 共用逻辑：flush / search_facts / ask / rollup、提示词、纯函数
│   ├── memory_sqlite.py # SQLite 实现（MemoryDB）—— 已废弃，仅供学习参考
│   ├── memory_pg.py     # PG 实现（自带 search_facts / ask / rollup），CLI 走这条
│   └── pipeline/        # 检索算法，按阶段编号，前缀即执行顺序
│       ├── s001_retrievers.py  # ① 召回：bm25、tokenize
│       ├── s002_fusers.py     # ② 融合：rrf / sum / product
│       ├── s003_scorers.py    # ③ 打分：9 个 boost 因子
│       ├── s004_rerankers.py  # ④ 重排：cross-encoder（默认关）
│       └── s005_touch.py      # ⑤ 回写：touch_retention
├── data/                # 输入数据（chats.jsonl）
├── output/              # 数据库与运行产物（memory.db、buffers.json、备份）
├── docs/pgsql/          # 各表空表建表脚本（每表一个 .sql）
├── md/                  # 组件文档（RETENTION / BOOST / IMPORTANCE / GRAPH / RELEVANCE …）
└── tmp/                 # 临时脚本（绘图、mock 数据）
```

根目录只放可运行入口；`server.py` / `eval.py` 只引用 `core/engine.py`，不碰 `core/` 内部实现。
`memory.py` 把管线各阶段的函数再导出一次，所以 `from memory import bm25_search` 的旧写法仍可用。

---

## 写入流水线（flush）

```mermaid
flowchart LR
    A[对话进缓冲<br>add / remember] --> B[LLM 摘要<br>要点提炼]
    B --> C{LLM 分流}
    C -->|state| D[user_profiles<br>画像槽位 + 历史]
    C -->|fact| E[向量去重 + LLM 决策]
    C -->|flow| F[仅记入事件热层]
    E --> E1{余弦相似度}
    E1 -->|≥ 0.9| E2[规则跳过]
    E1 -->|0.65 ~ 0.9| E3[LLM 四选一<br>ADD / UPDATE / DELETE / NOOP]
    E2 --> G[event_chronicle<br>事实表]
    E3 --> G
    F --> H[user_events 热层<br>摘要要点原文]
```

要点：

- `remember()` 默认立刻 flush；只攒不抽用 `add()`，之后显式 `flush()`。
- fact 去重分两层：余弦 ≥ 0.9 规则直接跳过（零 LLM 调用）；落在 [0.65, 0.9) 才把 top-3
  相似旧记忆交给 LLM 决定 ADD / UPDATE / DELETE / NOOP。LLM 异常自动回退 ADD，不阻断写入。
- UPDATE 保留行 `id` 改写内容，`fingerprint` 按新正文重算；DELETE 删旧事实并清理实体索引。
- 写入前把「滚动摘要」拼在对话前注入 prompt（只作背景、不重复抽取），flush 尾部后台异步更新摘要。
- 热点事件 id 带 4 位随机后缀（`E-{秒级时间戳}-{随机4位}`），同一秒多次 flush 不撞 id。

## 检索流水线（search_facts）

```mermaid
flowchart LR
    Q[query + keywords] --> R1[① BM25 关键词路]
    Q --> R2[② 向量路 pgvector]
    Q --> R3[③ 实体路 Graph]
    R1 --> F[② RRF 融合<br>只看排名]
    R2 --> F
    R3 --> F
    F --> S[③ 九因子相乘打分]
    S --> RR[④ cross-encoder 重排<br>默认关]
    RR --> T[⑤ 回写 top-3<br>touch_access / touch_retention]
```

要点：

- **三路召回**：BM25（IDF 加权，中文 bigram 免词典）+ 向量（pgvector 余弦，离线时跳过）+
  实体路（keywords 命中实体 → `linked_fact_ids` 作为第三路参与融合）。
- **融合**：RRF 只看排名、天然跨路可比；可换 sum（加权和）或 product（乘积，某路没召回
  按 0.3 留底防归零）。由 `MEM_FUSION` 控制。
- **九因子相乘**（`s003_scorers.py`，各因子倍数范围都很窄，单项不决定排序）：

  | 因子 | 开关 | 含义 |
  |---|---|---|
  | recency | 默认开 | 时间衰减（半衰期 90 天） |
  | importance | 默认开 | 内容重要度（LLM / 规则 / 手动三路） |
  | type | 默认开 | 记忆类型权重（semantic 0.6 / episodic 0.3 / procedural 0.1） |
  | frequency | 默认开 | 访问频次 log 归一（1.0–1.15） |
  | utility | 默认开 | 距上次访问 + 与 query 相关性（1.0–1.2） |
  | novelty | 默认开 | 与同批候选的差异度（1.0–1.1） |
  | confidence | 默认开 | 来源可信度 manual > decision > llm > rule（1.0–1.1） |
  | interference | 默认开 | 矛盾对 / 否定词惩罚（0.9） |
  | retention | `MEM_RETENTION=on` | 保持度，按 Ebbinghaus 遗忘曲线衰减（0.5–1.0） |

- **重排**：`MEM_RERANKER=cross-encoder` 才启用（本地模型，离线也可用）；留空即关闭。
- **回写**：`ask` 被采用进答案的 top-3 +1 访问。保持度组件开启时由 `touch_fact` 一并写，
  避免重复计数。
- `ask()` 完整链：意图路由（LLM 判 state/fact/flow + keywords + time_hint）→ 检索 →
  重排 → LLM 归纳。带时间意图时先算画像历史快照（"去年住哪"这类查询），检索不做
  recency 二次惩罚。

## 数据生命周期

| 层 | 表 | 内容 | 压缩 |
|---|---|---|---|
| 热 | `user_events` | 每次 flush 的摘要要点原文 | 满一周上卷成周摘要 |
| 温 | `event_rollup` | 周摘要 | 满月/年再压缩 |
| 冷 | `event_rollup` | 月摘要、年摘要 | 只留摘要 |
| 事实 | `event_chronicle` | 抽取出的结构化事实（核心表） | 不压缩，按 id/fingerprint 管理 |
| 画像 | `user_profiles` / `profile_history` | 当前槽位 + 历史版本 | 状态查询按时间快照 |

- 事实表：`id` 是行 id（改写不变，删除/标注认它）；`fingerprint` 是内容指纹
  （唯一索引 `(user_id, fingerprint)`，重复抽取相同内容时去重）。
- 配套表：`chronicle_entities`（实体索引，检索第三路）、`fact_conflicts`（矛盾对，Interference 惩罚）。

## 双后端现状

| 入口 | 实际后端 | 说明 |
|---|---|---|
| `engine.py` / `server.py` / `eval.py` | SQLite（`memory_sqlite.py`） | 库在 `output/memory.db` |
| CLI（`python3 memory_pg.py`） | PG（`memory_pg.py`） | 容器 15432 端口，库 `memobase_demo` |

约定上「SQLite 版已废弃、只维护 PG」，但入口层还没切过去——改功能前先确认用哪套后端。
`memory.py` 里的纯函数/常量/Prompt 两边共用；存储层和检索层的新功能只写进 PG 版。

## 可插拔开关

约 25 个 `MEM_*` 环境变量，默认全部保持「原行为」，不破坏现状：

| 类别 | 变量 |
|---|---|
| 融合方式 | `MEM_FUSION=rrf\|sum\|product` |
| 重排 | `MEM_RERANKER=cross-encoder`（留空关闭）、`MEM_RERANK_MODEL` |
| 保持度 | `MEM_RETENTION=on`（默认 off） |
| 各打分因子 | `MEM_FREQUENCY` / `MEM_UTILITY` / `MEM_NOVELTY` / `MEM_CONFIDENCE` / `MEM_INTERFERENCE`（单独 off），权重各自可调 |
| 记忆类型 | `MEM_TYPE_WEIGHTS="0.6,0.3,0.1"`、`MEM_TYPE_WEIGHT=off` |
| LLM 决策 | `MEM_LLM_DECISION=on`（默认开）、`MEM_CONFLICT_THRESHOLD`、`MEM_DECISION_TOPK` |
| 摘要上下文 | `MEM_SUMMARY_CONTEXT=off`、`MEM_SUMMARY_MAX_CHARS` |
| agent 事实 | `MEM_AGENT_FACT=off` |
| 阈值 | `MEM_SIM_THRESHOLD`、`MEM_PRODUCT_MISS` |

## 对外 API（engine.Memory）

| 方法 | 说明 |
|---|---|
| `remember(messages, user_id, created_at)` | 写入并立刻 flush |
| `add(messages, ...)` | 只进缓冲不抽取 |
| `flush(user_id)` / `flush_all()` | 显式触发抽取 |
| `recall(query, top_k, keywords, time_hint)` | 结构化召回（id / fingerprint / 日期 / 分数） |
| `ask(question)` | 完整问答（路由 → 检索 → 重排 → LLM 归纳） |
| `profile()` / `profile_history()` | 画像槽位 / 历史版本 |
| `facts(query, relation)` | 列事实 |
| `events(layer)` | 事件热/温/冷层 |
| `summary()` | 滚动摘要 |
| `rollup()` | 手动触发上卷（一般由定时任务负责） |
| `delete_fact(id)` | 按行 id 删除事实 |
| `stats()` / `users()` | 库统计 / 有数据的用户列表 |
| `pending(user_id)` | 该用户未入库的缓冲段数 |

## 已知问题

- 向量接口 401：当前 key 调对话模型正常，但调 `text-embedding-3-small` 失败，在线写入
  （需要向量去重）会失败，PG 向量路未实际验证。
- 热层事件 id 同秒碰撞已用随机后缀兜底（2026-12-11 修复）。
- `memobase_demo` 目录是前身复刻，未同步 fingerprint 拆分与 retention 改名，按约定不动。

## 文档

`md/` 下每个组件一篇：RETENTION（保持度）、BOOST（recency）、IMPORTANCE（重要度）、
GRAPH（实体增强）、RELEVANCE / MATCHING（检索总览）、TODO（mem0 算法落地清单，全部完成）、
DESIGN（表结构/流水线设计）。
