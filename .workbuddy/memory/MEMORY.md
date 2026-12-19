# 项目长期记忆（memobase_demo 记忆系统复刻）

## 关键约定

- **模块划分（2026-12-11 起，仅 memobase_plus）**：`core/memory.py`（原 `memory_system.py`）= 与存储无关的共用逻辑（常量、LLM 客户端、提示词、权重函数、flush、滚动摘要、rollup/search_facts/ask）；`core/memory_sqlite.py` = SQLite 实现（`MemoryDB`、建表语句、pack_vec/unpack_vec、`DB_PATH`、命令行入口 `main()`）；`core/memory_pg.py`（原 `memory_system_pg.py`）= pg 实现。两个实现都 `from memory import`。`engine.py`/`server.py`/`eval.py` 同时导入 `memory` 和 `memory_sqlite`（`MemoryDB`、`DB_PATH`）。命令行写 `python3 memory_sqlite.py` 或 `python3 memory_pg.py`，`memory.py` 本身不能直接运行。`memobase_demo` 目录仍是旧名、未拆分。拆分前的备份在 `memobase_plus/output/backup_before_split_20261211_071616/`。
- **SQLite 版已废弃**：`memory_sqlite.py` 的 `MemoryDB` 已废弃，仅供以后学习参考，**不再维护、不再接入新功能**。后续所有改动只针对 `memory_pg.py`（pgsql 版）。
- 但 `memory.py` 里的**纯函数/常量/Prompt**（rrf_fuse、bm25_search、tokenize、parse_time_hint、recency_boost、importance_boost、infer_entity_type 等）仍被 pgsql 版 `from memory import` 复用，这些纯逻辑可以继续在 memory.py 里增补，但**存储层和检索层的新功能只写进 pgsql 版**；检索算法（召回、融合、打分、重排、回写）的新功能写进 `core/pipeline/` 对应阶段的文件。
- 新功能优先做成**可插拔组件 + 环境变量开关**（参考 `MEM_RETENTION=on`、`MEM_FUSION=rrf|sum|product`、`MEM_RERANKER=cross-encoder`（留空关闭）），默认关闭/默认原行为，不破坏现状。
- **检索管线 `core/pipeline/`（2026-12-11 起）**：按阶段编号（三位数字 s001…s005），前缀就是执行顺序。`s001_retrievers.py` 召回（bm25、tokenize）、`s002_fusers.py` 融合（rrf_fuse、sum_fuse、product_fuse；未召回的一路在 product 里按 `PRODUCT_MISS`=0.3 留底，`MEM_PRODUCT_MISS` 可改）、`s003_scorers.py` 打分因子（recency、importance、type、frequency、utility、novelty、confidence、interference、retention 及权重常量、`MEM_RETENTION` 开关）、`s004_rerankers.py` 重排（rerank、CrossEncoderReranker；`MEM_RERANKER` 留空关闭）、`s005_touch.py` 回写（touch_retention、TOUCH_TOPK）。管线文件只依赖标准库和前面的阶段，不依赖 `memory.py`；`memory.py` 用 `from pipeline.s0X import` 把这些名字再导出，所以 `from memory import` 的旧写法仍然可用。原 `forgetting.py`、`reranker.py` 已并入管线并删除。自检用 `python3 -m pipeline.s003_scorers`（在 core/ 下）。向量路、实体路召回和 `touch_access` 仍与存储耦合，留在数据层；“可自由组装”的 Pipeline 改造尚未实施。备份在 `memobase_plus/output/backup_before_pipeline_20261211_073727/`。

## 数据库

- pgsql：`host=127.0.0.1 port=15432 dbname=memobase_demo user=memobase`，密码读 `/tmp/memobase_src/src/server/.env` 的 `DATABASE_PASSWORD`（或 `MEM_PG_PASSWORD`）。容器名 `memobase-server-db`，本机没有 psql/pg_dump，用 `docker exec`。
- 测试用户 id：`u-chenxiao`。
- 核心 6 表：`user_profiles`、`profile_history`、`user_events`、`event_chronicle`、`event_rollup`、`chronicle_entities`。
- **事实表的 id 与指纹（2026-12-11 起，仅 memobase_plus）**：`event_chronicle.id` 是行 id，`fingerprint` 是内容指纹（原 `fact_id`），唯一索引为 `(user_id, fingerprint)`。实体索引 `linked_fact_ids`、矛盾对 `fact_a/fact_b` 都存行 id。指纹由 `fact_fingerprint()` 计算，改写事实时重算。
- **PG 库 `memobase_demo` 已迁移到上述结构**，它与 `memobase_demo` 目录共用；`memobase_demo/memory_system_pg.py` 尚未同步，连库会报找不到 `fact_id` 列。备份在 `memobase_plus/output/backup_before_fingerprint_20261211_063232/`。

## memobase_plus（升级版目录，与 memobase_demo 同级）

- **分层（2026-12-11 起）**：根目录只放直接运行的入口（`server.py` HTTP 服务、`eval.py` 评测、`demo.py` 流程演示）和包的 `__init__.py`；`core/` 放被导入的实现（`engine.py`、`memory*.py`、`pipeline/`）。
- 对外入口是 `memobase_plus/core/engine.py`（原根目录 `func.py` → `engine.py`），提供 `Memory` 类和 `connect()`；包导出 `from memobase_plus import Memory`，直接导入写 `from memobase_plus.core.engine import Memory`。
- **根目录的 `server.py`、`eval.py` 只引用 `core/engine.py`**，不直接用 `memory` / `memory_sqlite`。为此 engine 补了：`buffer_path` 参数（未 flush 缓冲落盘、重启恢复，对应 `output/buffers.json`）、`pending()`、`users()`、不传用户的 `stats()`（整库条数），以及所有读写都走同一把锁。`server.py` 可用环境变量 `MEM_DB_PATH` 指定数据库。
- 行为变化：server 的 `/ask` 现在会先自动 flush 该用户未处理的缓冲（engine 的约定）。
- `engine.py` 实际用的是 SQLite 版 `MemoryDB`，与上面「SQLite 版已废弃」的约定不一致，改功能前先确认用哪套后端。
- 两个目录的共用逻辑文件基本相同，但已开始分叉（memobase_plus 有指纹拆分和离线摘要修复）；memobase_plus 里叫 `memory.py`，memobase_demo 里仍叫 `memory_system.py`。
- ~~已知问题：同一分钟内第二次 `remember()` 会因热层事件 id 重复而失败~~ **已修复（2026-12-11）**：`parse_date()` 兼容秒/分钟两种时间格式，engine/server 默认时间改到秒精度，热层事件 id 加 4 位随机后缀兜底同秒碰撞。
- 已知环境问题（2026-12-11）：`~/.bashrc` 里的 key 在 dmxapi 上调对话模型正常，但调 `text-embedding-3-small` 返回 401，所以在线模式写入（需要向量）会失败。
- 目录约定（2026-12-11）：`memobase_plus/tmp/` 放临时脚本（如各 `*_png.py` 绘图脚本，图片输出到 `md/`）；`memobase_plus/docs/pgsql/` 放各表的空表建表脚本（每表一个 .sql），表结构改动后要同步更新。

## 检索管线（pgsql 版）

多路召回（BM25 关键词 + pgvector 向量 + 实体）→ 融合（`MEM_FUSION`：rrf 默认 / sum 加权和 / product 乘积，后两者仅 pgsql 版）→ boost（recency × importance × retention[可选]）→ reranker（可选）。

## 检索排序信号

已在 `pipeline/s003_scorers.py` 实现：retention（保持度，0~1，越大记得越牢，按 Ebbinghaus 遗忘曲线衰减；`MEM_RETENTION=on` 才启用）。**命名约定（2026-12-11，用户定）：这个因子统一叫 retention（保持度），不再用 forgetting 或 strength**——开关 `MEM_RETENTION`、常量 `RETENTION_ENABLED`、因子 `retention_boost`、留底 `RETENTION_FLOOR`、函数 `current_retention`、阈值 `UPGRADE_RETENTION`、写回 `touch_retention`、数据库列 `event_chronicle.base_retention`（PG 库已于 2026-12-11 由 `base_strength` 改名，值不变；`docs/pgsql/event_chronicle.sql` 已同步；SQLite 老库打开时自动改名）。旧环境变量 `MEM_FORGETTING` / `MEM_STRENGTH` 均已不生效。文档 `md/RETENTION.md`。`memobase_demo` 目录未同步这次改名（它本来就连不上 PG 库）。BM25 在 `pipeline/s001_retrievers.py`；实体增强（chronicle_entities）在数据层。各 boost 都是相乘，倍数范围很窄（如频率 1.0–1.15），单项不会单独决定排序。
