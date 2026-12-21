# -*- coding: utf-8 -*-
"""长任务 checkpoint/resume 的对外统一入口（编排层，独立于 memobase 记忆库）。

eval.py / demo.py / tests 只引用本文件，不直接使用 core/ 里的其他模块。

快速上手
--------
    from enginee import Engine, TaskSpec, StepSpec

    eng = Engine()                       # 默认连 memobase_demo 库
    eng.bootstrap()                      # 首次运行：建三张表（幂等）
    spec = TaskSpec(
        task_id="t1", goal="完成 100 步计划",
        steps=[StepSpec(i, f"第{i}步") for i in range(1, 101)],
    )
    eng.create(spec)
    eng.run("t1", lambda ctx: {"output": "ok"})

设计约定
--------
- 表结构 = docs/sql/001_create_task_tables.sql；本文件 bootstrap() 读取该 SQL 执行。
- goal/constraints/done_criteria 创建后不可改写：resume 时校验 goal_hash。
- 任一步抛错 -> 任务 failed，已完成步骤保留；resume/retry 从断点继续。
- T8 桥接：executor 结果里带 "remember": [fact, ...] 时，逐个调用注入的
  remember_fn（单向：编排层 -> memobase）；默认 no-op，不写 task/goal。
- PG 连接遵循 MEM_PG_* 环境变量 > memobase .env 的既有约定。
"""
from __future__ import annotations

import sys
from pathlib import Path
from typing import Any, Callable, Iterable

ROOT = Path(__file__).resolve().parent
CORE = ROOT / "core"
if str(CORE) not in sys.path:
    sys.path.insert(0, str(CORE))
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from core.models import (  # noqa: E402
    StepSpec, TaskSpec, TaskRun, TaskStep, Snapshot, compute_goal_hash,
)
from core.store_pg import TaskStore, build_dsn  # noqa: E402
from core.anchoring import build_anchor, wrap_prompt  # noqa: E402
from core.goalcheck import GoalChecker  # noqa: E402
from core.orchestrator import (  # noqa: E402
    Orchestrator, RunOutcome, GoalTamperedError,
)

__all__ = [
    "Engine", "TaskSpec", "StepSpec", "RunOutcome", "GoalTamperedError",
    "build_anchor", "wrap_prompt", "build_dsn",
]

SQL_DIR = ROOT / "docs" / "sql"


class Engine:
    """对外门面：建任务、执行、恢复、扫描、查看状态。"""

    def __init__(
        self,
        dsn: str | None = None,
        *,
        goal_check_every: int = 5,
        checker_fn: Callable[[dict[str, Any]], dict[str, Any]] | None = None,
        remember_fn: Callable[[dict[str, Any]], None] | None = None,
        stale_seconds: float = 60.0,
        max_retries: int = 3,
    ) -> None:
        self.store = TaskStore(dsn)
        checker = GoalChecker(every=goal_check_every, checker_fn=checker_fn)
        self._remember_fn = remember_fn
        self.orch = Orchestrator(
            self.store, goal_checker=checker,
            remember_fn=remember_fn,
            stale_seconds=stale_seconds,
            max_retries=max_retries,
        )

    @property
    def remember_fn(self) -> Callable[[dict[str, Any]], None] | None:
        return self._remember_fn

    @remember_fn.setter
    def remember_fn(self, fn: Callable[[dict[str, Any]], None] | None) -> None:
        """替换桥接钩子时同步给编排器（否则编排器持有旧引用）。"""
        self._remember_fn = fn
        self.orch.remember_fn = fn or (lambda fact: None)

    # ---- 初始化 ----------------------------------------------------------

    def bootstrap(self) -> None:
        """执行 docs/sql 下的建表脚本（幂等）。首次运行调用一次即可。"""
        for name in ("001_create_task_tables.sql", "002_indexes.sql"):
            path = SQL_DIR / name
            if not path.exists():
                raise FileNotFoundError(f"缺少建表脚本：{path}")
            sql = path.read_text(encoding="utf-8")
            conn = self.store._connect()
            try:
                with conn:
                    with conn.cursor() as cur:
                        cur.execute(sql)
            finally:
                conn.close()

    # ---- 生命周期 --------------------------------------------------------

    def create(self, spec: TaskSpec) -> bool:
        return self.orch.create(spec)

    def run(self, task_id: str, executor: Callable, worker_id: str = "") -> RunOutcome:
        return self.orch.run(task_id, executor, worker_id)

    def resume(self, task_id: str, executor: Callable, worker_id: str = "") -> RunOutcome:
        return self.orch.resume(task_id, executor, worker_id)

    def retry(self, task_id: str, executor: Callable, worker_id: str = "") -> RunOutcome:
        return self.orch.retry(task_id, executor, worker_id)

    def pause(self, task_id: str) -> bool:
        return self.orch.pause(task_id)

    def heartbeat(self, task_id: str) -> bool:
        """长步骤执行中续租，防止被 scan_stale 误判超时；也可在 executor 内用 ctx['heartbeat']()。"""
        return self.store.heartbeat(task_id)

    def recover_stale(self, executor: Callable) -> list[RunOutcome]:
        return self.orch.recover_stale(executor)

    # ---- 查询 ------------------------------------------------------------

    def status(self, task_id: str) -> dict[str, Any]:
        run = self.store.get_run(task_id)
        if run is None:
            return {"task_id": task_id, "status": "missing"}
        steps = self.store.list_steps(task_id)
        snap = self.store.latest_snapshot(task_id)
        return {
            "task_id": task_id, "status": run.status,
            "current_step": run.current_step, "total_steps": run.total_steps,
            "retry_count": run.retry_count, "last_error": run.last_error,
            "done_steps": [s.step_no for s in steps if s.status == "done"],
            "failed_steps": [s.step_no for s in steps if s.status == "failed"],
            "latest_snapshot": {
                "snap_no": snap.snap_no, "step_no": snap.step_no,
                "goal_hash": snap.goal_hash,
            } if snap else None,
            "goal_hash": compute_goal_hash(run.goal, run.constraints, run.done_criteria),
        }

    def steps(self, task_id: str) -> list[TaskStep]:
        return self.store.list_steps(task_id)

    def snapshot(self, task_id: str) -> Snapshot | None:
        return self.store.latest_snapshot(task_id)

    def counts(self) -> dict[str, int]:
        return self.store.count()

    def close(self) -> None:
        pass  # 每次操作现开现关连接，无需显式关闭
