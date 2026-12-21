# TASK：长期任务状态表（checkpoint / resume）

> 状态：设计待评审
> 定位：**agent 编排层**组件，独立于 memobase 记忆库，不属于本项目的数据模型。
> 本文回答一个问题：长任务跑到一半"忘了目标"或"中断了"，如何让它可以续跑。

---

## 1. 要解决的问题

| 症状 | 正式名称 | 表现 |
|---|---|---|
| 100 步任务第 40 步忘了为什么做 | goal drift / context drift | 原始指令被中间工具结果稀释，开始追局部最优、扩张范围 |
| 中断后接不上 | checkpoint / resume（durable execution） | 只记得目标不够，还得知道做到哪、改了什么、下一步是什么 |

两者都不是记忆问题：**记忆库存"关于用户的事实"，编排层存"某次任务做到哪"**。任务结束后者即可丢弃，前者跨任务长期存在。

## 2. 为什么不复用 `buffer_zones`

原生 memobase 的 `buffer_zones` 表字段：`user_id / blob_id / blob_type / token_size / status / project_id`，状态机 `idle → processing → done / failed`。它有值得借鉴的**状态外置 + CAS 防并发重复处理**，但不能当长期任务表：

| 差距 | 说明 |
|---|---|
| 只有状态没有内容 | 不知道目标、已完成步骤、决策与证据 |
| 状态机单向、失败即终态 | 无 retry / pause / resume，`failed` 后不会回 `running` |
| 粒度是"一段对话" | 每行对应一个 blob，不是一次任务；一个任务跨多行无法表达 |
| 生命周期短 | 处理完 blob 即删（`persistent_chat_blobs=False`），zone 行只是审计残迹 |
| 强绑定记忆域 | 外键指向 `general_blobs`，`blob_type` 只支持 chat；任务行会被 flush 逻辑按 `status=idle` 误捞 |

结论：**另起一张表**，只借鉴它的"状态落库 + 显式状态机 + CAS 防重"。

## 3. 数据模型

三张表，独立数据库（可以是 agent 服务自己的 PG，不必和 memobase 共库）。

```sql
-- 任务主表：goal / constraints / done_criteria 一旦创建不可改写，用于目标锚定
CREATE TABLE task_runs (
    task_id       TEXT PRIMARY KEY,
    goal          TEXT NOT NULL,
    constraints   JSONB NOT NULL DEFAULT '[]',
    done_criteria JSONB NOT NULL DEFAULT '[]',
    status        TEXT NOT NULL DEFAULT 'pending',  -- pending|running|paused|done|failed
    current_step  INTEGER NOT NULL DEFAULT 0,
    total_steps   INTEGER NOT NULL,
    context       JSONB NOT NULL DEFAULT '{}',      -- 累积态：决策、证据、临时产物
    retry_count   INTEGER NOT NULL DEFAULT 0,
    last_error    TEXT,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- 步骤表：断点续跑的最小单位，已完成步骤不重跑
CREATE TABLE task_steps (
    task_id     TEXT NOT NULL REFERENCES task_runs(task_id) ON DELETE CASCADE,
    step_no     INTEGER NOT NULL,
    title       TEXT NOT NULL,
    status      TEXT NOT NULL DEFAULT 'pending',    -- pending|running|done|failed|skipped
    result      JSONB,
    started_at  TIMESTAMPTZ,
    finished_at TIMESTAMPTZ,
    PRIMARY KEY (task_id, step_no)
);

-- 快照表：每完成一步存一份完整状态，恢复时读最新一份
CREATE TABLE task_snapshots (
    task_id     TEXT NOT NULL REFERENCES task_runs(task_id) ON DELETE CASCADE,
    snap_no     INTEGER NOT NULL,
    step_no     INTEGER NOT NULL,
    goal_hash   TEXT NOT NULL,                      -- 锚定校验：检测目标是否被篡改
    state       JSONB NOT NULL,                     -- 目标 + 进度 + 决策 + 证据 + 下一步
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (task_id, snap_no)
);
```

索引：`(status, updated_at)` 供扫描待恢复任务；`(task_id, step_no)` 已由主键覆盖。

## 4. 状态机

```
pending ──claim──> running ──step done──> running ──all done──> done
                     │   │
                     │   ├──pause──> paused ──resume──> running
                     │   └──error──> failed ──retry───> running
                     └──(并发防重) CAS: WHERE status = 'pending'
```

- `done` 为终态；`paused` / `failed` 均可回到 `running`。
- 状态流转一律 CAS：`UPDATE ... WHERE task_id=? AND status=?`，`rowcount=0` 说明被别的 worker 抢先，放弃本次执行。

## 5. 核心机制

1. **目标锚定**：每次调用 step 前，从 `task_runs` 读 `goal + constraints + done_criteria`，拼成固定 prompt 前缀注入。绝不依赖对话历史——一旦触发上下文压缩，藏在历史里的约束会永久丢失。
2. **goal check**：每完成 N 步（默认 5），强制自检三问——原目标是什么、当前是否偏离、下一步如何纠偏；结果写入快照 `state`。
3. **checkpoint**：每完成一步，先写 `task_steps.result`，再写 `task_snapshots`（含完整 state 与 `goal_hash`），最后更新 `current_step`。顺序不可颠倒，避免快照领先于步骤。
4. **resume**：读取最新 snapshot → 校验 `goal_hash` → 从 `current_step + 1` 继续。已 `done` 的步骤直接跳过，不重跑、不重复测试。
5. **恢复触发**：服务启动时扫描 `status IN ('running','paused','failed')` 且 `updated_at` 超时的任务，重新入队。

## 6. 与 memobase 的边界

- 任务表存**执行状态**，任务结束即可归档；memobase 存**用户事实**，长期保留。
- 任务过程中发现的用户偏好/事实 → 显式调用 memobase 写入接口（`engine.remember()`），这是正常记忆写入。
- memobase 不感知 `task_id`，两边零耦合。
- 不要把 `goal` 写进 memobase：一次任务的目标不是跨会话的用户知识。

## 7. 实施清单

- [x] **T1 建表与迁移**：上述三表 DDL + 迁移脚本 + 索引。
- [x] **T2 数据访问层**：CRUD + CAS 状态流转 + 快照读写，独立模块，不碰 `core/`。
- [x] **T3 目标锚定**：step 调用前注入 goal/constraints/done_criteria 的 prompt 模板。
- [x] **T4 goal check**：每 N 步自检，结果落快照。
- [x] **T5 checkpoint 写入**：步骤完成 → 快照 → current_step 的顺序保证。
- [x] **T6 resume 恢复**：读最新快照、校验 goal_hash、跳过已完成步骤。
- [x] **T7 并发防重**：CAS claim + 启动扫描超时任务重新入队。
- [x] **T8 memobase 桥接**：任务内发现事实时的显式写入钩子（单向，编排层 → memobase）。
- [x] **T9 测试**：中断续跑（第 40 步中断后从 41 继续）、目标漂移检测、并发 claim 只有一个成功、failed→retry、goal_hash 篡改告警。
- [x] **T10 文档**：运行手册与状态机说明。

## 8. 验收标准

| 场景 | 期望 |
|---|---|
| 100 步任务在第 40 步中断，重启 | 从第 41 步继续，前 40 步不重跑 |
| 第 50 步开始跑偏 | goal check 检出并记录偏离，人工/自动纠偏 |
| 两个 worker 同时 claim 同一任务 | 只有一个成功，另一个 rowcount=0 放弃 |
| 第 70 步失败后 retry | 状态 failed → running，从失败步重来，已完成步骤保留 |
| 任务中途产生"用户偏好 X" | 仅该偏好写入 memobase，task/goal 不写入 |

## 9. 明确不做

- 不做 TTL 自动清理：任务状态可长期归档，但不进记忆库的淘汰逻辑。
- 不用对话历史保存目标：必须落表外置。
- 不把 `buffer_zones` 改造成任务表：用途不同，强行复用会污染 flush 逻辑。
