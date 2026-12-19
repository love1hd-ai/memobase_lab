# memobase 官方是如何用 Redis 的

> 核对对象：`memodb-io/memobase`（本 demo 的来源项目），不是搜索里那个同名的「内存数据库 memobase」。
> 核心结论：**Redis 在 memobase 里只是辅助组件，不是主存储**——主存储是 Postgres。Redis 只承担两件事：后台 flush 的**任务队列 + 分布式锁**，以及豆包 LLM 的 **context 缓存**。

---

## 1. 总览

| 用途 | 源码位置 | Redis 扮演的角色 | 数据是否持久化 |
|---|---|---|---|
| 后台 flush 协调 | `controllers/buffer_background.py` | 每用户一条任务队列 + 互斥锁 | 否（队列/锁是临时的） |
| 豆包 context 复用 | `llms/doubao_cache_llm.py` | system prompt 哈希 → context_id 缓存 | 否（TTL 24h） |

一个容易误解的点：**buffer 的状态机不在 Redis**。idle / processing / done / failed 存在 Postgres 的 `BufferZone` 表里；Redis 里只有「待处理的 buffer id 队列」和「锁」。真正的 buffer 数据也是 PG 持久化的。

---

## 2. 用途一：后台 flush 的任务队列 + 分布式锁

官方是异步 flush：对话先进 buffer，攒够条件后丢后台处理，Redis 负责协调多个 worker。

### 2.1 任务队列

- key 形如：`memobase:user_buffer_queue:{PROJECT_ID}:{scope}:{project_id}:{user_id}`
- 入队：`rpush`，把 buffer id 用 `::` 拼成字符串
- 消费：`lpop`
- 查长度：`llen`
- 每个用户一条独立队列，互不阻塞。

### 2.2 分布式锁

- key 形如：`memobase:user_lock:{PROJECT_ID}:{scope}:{project_id}:{user_id}`
- 抢锁：`SET key value nx ex=300`（同一用户同一时刻只允许一个 worker 在 flush）
- 续期：`expire`
- 释放：**Lua 脚本做 CAS**——先 `get` 到自己的 value 才 `del`，防止误删别人的锁。

这解决了源码里那个著名注释：

```python
# FIXME: parallel calling will cause duplicated flush
```

即并发调用导致同一用户被重复 flush 的问题。

---

## 3. 用途二：豆包 LLM 的 context 复用缓存

### 3.1 key 与逻辑

```
memobase::doubao_context_id::{model}::{md5(system_prompt)}
```

- 抽取 / 合并用的 system prompt 是固定的，所以对 prompt 做 md5 当 key。
- 第一次调用：在豆包侧创建 `common_prefix` context，把返回的 `context_id` 存进 Redis。
- TTL 24 小时，**提前 10 秒过期**；命中时主动续期。
- 后续相同 prompt 的请求直接带上 `context_id`，只传增量部分。

### 3.2 目的

**省 token / 省钱**。日志里会打印 `cached_tokens / total_tokens` 来观测命中效果。这是作者宣传的「LLM Cost」卖点之一。

### 3.3 生效范围

只有走豆包模型时才有这条路；OpenAI 等模型、或显式标记 `no_cache` 时直接调用，不经 Redis。

---

## 4. 连接层（`connectors.py`）

- 连接地址读环境变量 `REDIS_URL`
- 客户端：`redis.asyncio` 异步客户端
- `ConnectionPool.from_url(...)` 连接池，`decode_responses=True`
- 另有 `redis_health_check()` 做健康检查

---

## 5. 为什么会有 doubao（顺带查证的作者背景）

前面两轮对话里用户也问了作者和豆包的由来，结论整理在这里，便于理解 `doubao_cache` 这个命名。

### 5.1 谁写的

- 仓库 `memodb-io/memobase` 归在组织 **memodb** 名下，组织成立于 2024 年 9 月（与仓库同期），描述为 "Build infrastructures to make human remembered by AI"。
- 组织 blog 指向 **alook.ai**，Twitter 是 `alook_ai`——这是背后的中国团队。
- 贡献者高度集中：`gusye1234`（Gus）一人 **408 次提交**，第二名仅 28 次。典型的「一人主导 + 少量社区贡献」。
- 官网 memobase.io，提供托管云服务；License Apache 2.0，约 2971 stars。

### 5.2 豆包是可选优化，不是默认

服务端配置：

```python
llm_style: Literal["openai", "doubao_cache"] = "openai"
best_llm_model: str = "gpt-4o-mini"
```

- 默认走 OpenAI 风格接口；只有把 `llm_style` 配成 `doubao_cache` 才启用豆包路径。
- `doubao_cache` 这个名字的含义：**针对豆包 `common_prefix` context caching 特性的专门优化**——用固定 system prompt 换取更低 token 成本，正是第 3 节那套 Redis 缓存。
- 动机：中国团队做 LLM 应用时，豆包价格低、国内访问快、数据合规更友好，所以作为一等公民接入，同时保留 OpenAI 兼容接口给海外用户。

一句话：memobase 是 Gus（alook.ai 团队）写的；豆包是中国团队加的国产模型选项，`doubao_cache` 特指利用豆包 context 缓存省钱的实现，默认不启用。

---

## 6. 与本 demo 的关系

本 demo 的 `memory_system.py` **没有用 Redis**：

- buffer 是进程内的 `list`，攒到 1024 token 才 flush；
- 滚动摘要更新用后台单线程队列（进程内）；
- 去重靠事实向量相似度 + 稳定 id；
- 部署文档里出现 Redis 镜像只是沿用了官方的 docker-compose。

### 多实例部署时的可借鉴点

如果要上多副本，官方这两处正好是现成思路：

1. 进程内 buffer → 换成 Redis 共享队列（每用户一条）；
2. 内存锁 → 换成 Redis 分布式锁（`SET nx ex` + Lua CAS 释放），否则多个副本会对同一用户并发 flush、重复写入。

---

## 7. 证据来源

核对的是官方仓库 `memodb-io/memobase` main 分支源码，关键文件：

- `src/server/api/memobase_server/controllers/buffer_background.py` —— 队列 / 锁
- `src/server/api/memobase_server/llms/doubao_cache_llm.py` —— context 缓存
- `src/server/api/memobase_server/connectors.py` —— Redis 客户端
- `src/server/api/memobase_server/env.py` —— 模型选择配置
- GitHub org / contributors / readme.md —— 作者背景
