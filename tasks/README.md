# 长期任务状态表（checkpoint / resume）

按 `TODO.md` 实现的 agent 编排层组件：**长任务跑到一半忘了目标或中断了，让它能续跑**。

> 独立组件：任务表存「某次任务做到哪」，memobase 存「关于用户的事实」。
> 两者唯一耦合点是 `enginee.py` 里可注入的 `remember_fn`（单向：编排层 → memobase）。

## 目录结构

```
.
├── TODO.md                  # 设计与实施清单（来自 memobase_plus/TASK.md）
├── enginee.py               # 对外统一入口（Engine），eval/demo/tests 只依赖它
├── eval.py                  # 验收评测：跑 5 个场景打分
├── demo.py                  # 演示：中断续跑 / 漂移检测 / 并发 claim / retry / 桥接
├── core/                    # 核心实现
│   ├── models.py            # 数据模型 + 状态常量 + goal_hash
│   ├── store_pg.py          # PG 数据访问层（CRUD / CAS / 快照 / 超时扫描）
│   ├── anchoring.py         # T3 目标锚定：goal/constraints/done_criteria 固定前缀
│   ├── goalcheck.py         # T4 goal check：每 N 步自检三问
│   └── orchestrator.py      # T3-T7 编排核心：claim/step/checkpoint/resume/recover
├── data/
│   ├── demo_task.json       # 100 步示例任务 + 场景参数
│   └── eval.json            # 5 个验收场景定义
├── docs/
│   ├── sql/
│   │   ├── 001_create_task_tables.sql   # 三表 DDL（PG）
│   │   └── 002_indexes.sql              # 索引
│   └── RUNBOOK.md           # 运行手册与状态机说明
├── tests/                   # unittest 用例（T9）
└── output/                  # 预留运行产物目录
```

## 快速上手

依赖：`psycopg2`（`pip install psycopg2-binary`）。首次运行建表：

```python
from enginee import Engine, TaskSpec, StepSpec

eng = Engine(
    goal_check_every=5,   # 每 N 步自检一次
    checker_fn=None,      # 可注入 LLM 自检器（接 goal check 三问，返回 deviated/correction）
    max_retries=3,        # failed / 崩溃恢复的重试上限，超限拒绝
    stale_seconds=60.0,   # lease 时长：超过此时间未更新视为可恢复
)
eng.bootstrap()   # 执行 docs/sql 下的建表脚本，幂等

spec = TaskSpec(
    task_id="t1",
    goal="完成 100 步计划",
    steps=[StepSpec(i, f"第{i}步") for i in range(1, 101)],
    constraints=["每步可追溯"],       # 创建后不可改写
    done_criteria=["100步全部done"],
)
eng.create(spec)

def executor(ctx):
    # ctx 含 step_no/title/anchor/prompt/context；anchor 是注入的锚点前缀
    return {"output": f"第{ctx['step_no']}步结果"}

out = eng.run("t1", executor)         # -> RunOutcome(status='done', ...)
print(eng.status("t1"))               # 查看进度、快照、goal_hash
```

中断后续跑：`eng.resume("t1", executor)`；失败重试：`eng.retry("t1", executor)`（递增 `retry_count`，超限拒绝）。

**恢复语义**：`resume` 先校验 `goal_hash`，再按状态抢占——`paused`/`failed` 按状态 CAS；
`running`（进程崩溃残留）必须 `updated_at` 超过 `stale_seconds` 才允许接管，防止误抢活跃 worker。
崩溃时残留 `running` 的步骤会被自动接管重跑，不会卡死。每步执行可用 `ctx["heartbeat"]()`
或 `eng.heartbeat(task_id)` 续租，避免长步骤被 `scan_stale` 误判超时。恢复后纠偏提示从最新
快照的 `goal_checks` 历史继承，不因换了 run 而丢失。

### executor 约定

- 入参 `ctx`：`step_no` / `title` / `payload` / `anchor` / `prompt` / `context` / `resumed` / `heartbeat()`（续租）
- 返回 `dict`：
  - `{"output": ...}` 本步结果，落 `task_steps.result`
  - `{"remember": [fact, ...]}` 任务内发现的用户事实 → 经 `remember_fn` 写 memobase（**不写 task/goal**）
  - `{"pause_after": True}` —— 本步 checkpoint 完成后暂停，精确模拟「进程中断」
  - 带 `drift`/`deviated` 标记或偏离信号词 → goal check 在触发步检出
- 抛异常 → 步骤 failed、任务 `running → failed`，已完成步骤保留

## 运行验证

```bash
python3 eval.py                          # 验收评测（5/5）
python3 demo.py                          # 场景演示
python3 -m unittest discover -s tests -v # 单元测试（15 项）
```

## 数据库连接

DSN 优先级：`Engine(dsn=...)` > 环境变量 `MEM_PG_HOST/PORT/USER/PASSWORD/DB` >
`/tmp/memobase_src/src/server/.env` 的 `DATABASE_*`（默认 `127.0.0.1:15432` / `memobase_demo`）。
建表脚本见 `docs/sql/`，`bootstrap()` 会自动执行；生产可由 DBA 手动导入，二者等价。

## 实施清单对照（TODO.md 第 7 节）

| 项 | 内容 | 实现位置 |
|---|---|---|
| T1 | 建表与迁移 | `docs/sql/*.sql` + `Engine.bootstrap()` |
| T2 | 数据访问层 + CAS | `core/store_pg.py` |
| T3 | 目标锚定 | `core/anchoring.py` |
| T4 | goal check（可注入 LLM `checker_fn`） | `core/goalcheck.py` + `Engine(checker_fn=...)` |
| T5 | checkpoint 顺序 | `core/store_pg.py::checkpoint` |
| T6 | resume 恢复 | `core/orchestrator.py::resume` |
| T7 | 并发防重 + 超时扫描 | `store_pg.claim` + `orchestrator.recover_stale` |
| T8 | memobase 桥接 | `enginee.Engine(remember_fn=...)` |
| T9 | 测试 | `tests/` + `eval.py` |
| T10 | 文档 | `README.md` + `docs/RUNBOOK.md` |
