# 运行手册（RUNBOOK）

对应 TODO.md 第 4/5/8 节：状态机、核心机制与验收标准。

## 1. 三张表

| 表 | 职责 | 生命周期 |
|---|---|---|
| `task_runs` | 目标（goal/constraints/done_criteria）+ 状态 + 进度 + 累积 context | 任务结束可归档 |
| `task_steps` | 每步状态与结果，断点续跑的最小单位 | 随任务 |
| `task_snapshots` | 每完成一步存一份完整 state + goal_hash | 随任务，取最新一份恢复 |

DDL：`docs/sql/001_create_task_tables.sql`；索引：`002_indexes.sql`。
`goal/constraints/done_criteria` 创建后**不改写**——resume 时现算 hash 与快照比对，检测篡改。

## 2. 状态机

```
pending ──claim(CAS)──> running ──step done──> running ──all done──> done
                          │   │
                          │   ├──pause_after──> paused ──resume──> running
                          │   └──error───────> failed ──retry────> running
                          └──(并发防重) UPDATE ... WHERE status='pending'，rowcount=0 放弃
```

- `done` 终态；`paused` / `failed` 均可回 `running`。
- 所有流转 CAS：`UPDATE ... WHERE task_id=? AND status=?`；`rowcount=0` 表示被别的 worker 抢先，放弃本次执行。
- **恢复抢占**（`resume_claim`）：`paused`/`failed` 按状态 CAS；`running`（进程崩溃残留）必须
  `updated_at < now()-stale_seconds` 才允许接管——否则恒成功的 `running→running` 会让两个
  recover 进程同时恢复同一任务。`paused` 恢复不算重试；`failed`/超时 `running` 恢复递增
  `retry_count`，达到 `max_retries`（默认 3）拒绝。
- 服务启动：`recover_stale(executor)` 扫描 `status IN ('running','paused','failed')` 且 `updated_at` 超时的任务重新入队。
- **lease 续租**：`mark_step_running` 与 `checkpoint` 刷新 `updated_at`；长步骤执行中调用
  `ctx["heartbeat"]()` 续租，避免超过 `stale_seconds` 被扫描器误判超时。
- **僵尸步骤**：崩溃可能让某步骤停留在 `running`。`mark_step_running` 允许接管 `running`
  步骤（任务级 CAS 已保证独占），避免该步被跳过、任务永久卡在 `running`。

## 3. 核心机制（调用顺序不可颠倒）

1. **目标锚定**：每步执行前从 `task_runs` 现读目标三元组，`build_anchor()` 生成固定前缀注入 prompt（不依赖对话历史，避免上下文压缩丢失约束）。
2. **step 执行**：`executor(ctx)` 产出 result；抛错则步骤 failed + 任务 failed。
3. **checkpoint**（一个事务内按序）：
   - ① 写 `task_steps.result`
   - ② 写 `task_snapshots`（完整 state：`goal + 进度 + decisions + evidence + goal_check(s) + next_step`，附 `goal_hash`）
     - `snap_no = MAX+1` 用 `pg_advisory_xact_lock(hashtext(task_id))` 串行化，避免并发撞主键
   - ③ 更新 `task_runs.current_step`
4. **goal check**：每完成 N 步（默认 5）自检三问——原目标 / 是否偏离 / 如何纠偏；结果同时进本次快照的 `state.goal_check` 与累积历史 `state.goal_checks`（偏离记录不会被后续 check 覆盖）。可通过 `Engine(checker_fn=...)` 注入 LLM 检查器替换规则版。
5. **resume**：读最新快照 → 校验 `goal_hash`（不符抛 `GoalTamperedError`）→ 抢占 CAS 回 running → 从 `current_step + 1` 继续；已 done 步骤跳过，不重跑、不重复测试。纠偏提示优先取本次检查结果；恢复后本次为空时，回退到快照 `state.goal_checks` 的累积历史，不中断纠偏。

## 4. 与 memobase 的边界

- 任务表存执行状态，memobase 存用户事实；memobase 不感知 `task_id`，零耦合。
- 任务内发现的用户偏好/事实：executor 返回 `{"remember": [fact,...]}`，由 `Engine(remember_fn=...)` 显式写 memobase。
- **不要**把 `goal` 写进 memobase：一次任务的目标不是跨会话的用户知识。
- 不改造 `buffer_zones` 当任务表；不做 TTL 自动清理。

## 5. 验收对照（TODO.md 第 8 节）

| 场景 | 实现验证 | 结果 |
|---|---|---|
| 100 步第 40 步中断重启 | `executor` 第40步返回 `pause_after`，`resume` 从第41步续跑 | 前40步不重跑 ✓ |
| 第 50 步跑偏 | `{"drift": True}`，goal check 第50步检出 | 快照记录偏离 ✓ |
| 两 worker 同时 claim | 两个线程 barrier 同步抢 | 仅一个 rowcount=1 ✓ |
| 第 70 步失败 retry | 第70步抛错，`retry` 重来 | 1-69 保留 ✓ |
| 中途产生用户偏好 | `{"remember": [...]}` | 仅偏好写 memobase，goal 不写 ✓ |

复跑：`python3 eval.py`（5/5）、`python3 demo.py`、`python3 -m unittest discover -s tests -v`（15 项）。

## 6. 生产接入建议

- 把 `Engine` 放进 agent 服务的编排层；每步真实调用 LLM 时，用 `ctx["prompt"]`（已含锚点）。
- `remember_fn` 接 memobase 的 `engine.remember()`；真实写入前按需做用户身份映射。
- goal check 可注入 LLM 版：`Engine(checker_fn=...)`（接收 payload dict，返回 `deviated`/`correction`/`note`），快照 `goal_check.source='llm'`。
- 长步骤（单步超过 `stale_seconds`）在 executor 内定期调用 `ctx["heartbeat"]()` 续租；否则可能被并发恢复抢占。
- 需要放宽/收紧重试策略用 `Engine(max_retries=...)`；`retry_count` 只在 failed 与崩溃恢复时递增，主动 pause/resume 不计。
- `bootstrap()` 用于本地/首次初始化；生产建议由 DBA 导入 `docs/sql/*.sql`，避免应用账号持有 DDL 权限。
