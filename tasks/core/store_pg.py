# -*- coding: utf-8 -*-
"""任务状态表的数据访问层（PostgreSQL 版，供本地运行 / 测试 / demo）。

表结构见 docs/sql/001_create_task_tables.sql；本模块只负责读写，不建表
（与现有 memobase_plus/core/memory_pg.py 的约定一致）。

设计要点（对应 TODO.md 第 2/4/5/7 节）：
- 状态落库 + 显式状态机：所有流转走 CAS（UPDATE ... WHERE status=?），rowcount=0 放弃。
- checkpoint 顺序：写步骤结果 -> 写快照 -> 更新 current_step，一个事务内按序执行。
- 快照 goal_hash 用于 resume 时校验目标是否被篡改。
- JSONB 字段用 psycopg2.extras.Json 绑定；TIMESTAMPTZ 用数据库 now()。

连接：环境变量优先（MEM_PG_HOST/PORT/USER/PASSWORD/DB），否则读 memobase 的
.env（DATABASE_USER/DATABASE_PASSWORD/DATABASE_EXPORT_PORT），默认库 memobase_demo。
"""
from __future__ import annotations

import os
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterable

import psycopg2
from psycopg2.extras import Json, RealDictCursor

from models import (
    Snapshot, StepStatus, TaskRun, TaskSpec, TaskStatus, TaskStep,
)

MEMOBASE_ENV = Path("/tmp/memobase_src/src/server/.env")
_RUN_EXTRA_COLS = {"context", "retry_count", "last_error", "current_step"}
_JSON_COLS = {"context"}  # extra 里需要 Json 包装的列


def _read_env_file(path: Path) -> dict[str, str]:
    out: dict[str, str] = {}
    if not path.exists():
        return out
    for line in path.read_text(encoding="utf-8", errors="replace").splitlines():
        m = re.match(r'\s*(?:export\s+)?([A-Z][A-Z0-9_]*)\s*=\s*"?([^"\n]*)"?', line)
        if m:
            out[m.group(1)] = m.group(2).strip()
    return out


def build_dsn(dsn: str | None = None) -> str:
    """DSN：显式 dsn > 环境变量 MEM_PG_* > memobase .env > 默认。"""
    if dsn:
        return dsn
    env = _read_env_file(MEMOBASE_ENV)
    host = os.environ.get("MEM_PG_HOST", "127.0.0.1")
    port = os.environ.get("MEM_PG_PORT") or env.get("DATABASE_EXPORT_PORT", "15432")
    user = os.environ.get("MEM_PG_USER") or env.get("DATABASE_USER", "memobase")
    password = os.environ.get("MEM_PG_PASSWORD") or env.get("DATABASE_PASSWORD", "")
    dbname = os.environ.get("MEM_PG_DB", "memobase_demo")
    return f"host={host} port={port} dbname={dbname} user={user} password={password}"


class TaskStore:
    """三表的 PG 访问对象。每个方法独立连接/游标，可被多线程共享。

    psycopg2 连接不是线程安全的；这里每次操作现开连接、用完即关，
    因此 Orchestrator 单实例可被多个 worker 线程并发调用（CAS 保证防重）。
    """

    def __init__(self, dsn: str | None = None) -> None:
        self.dsn = build_dsn(dsn)

    def _connect(self):
        return psycopg2.connect(self.dsn)

    # ---- 创建 / 读取 -----------------------------------------------------

    @staticmethod
    def _row_to_run(r: dict[str, Any]) -> TaskRun:
        return TaskRun(
            task_id=r["task_id"], goal=r["goal"],
            constraints=r.get("constraints") or [],
            done_criteria=r.get("done_criteria") or [],
            status=r["status"], current_step=r["current_step"],
            total_steps=r["total_steps"], context=r.get("context") or {},
            retry_count=r["retry_count"], last_error=r["last_error"],
            created_at=str(r["created_at"]) if r.get("created_at") else None,
            updated_at=str(r["updated_at"]) if r.get("updated_at") else None,
        )

    @staticmethod
    def _row_to_step(r: dict[str, Any]) -> TaskStep:
        return TaskStep(
            task_id=r["task_id"], step_no=r["step_no"], title=r["title"],
            status=r["status"], result=r.get("result"),
            started_at=str(r["started_at"]) if r.get("started_at") else None,
            finished_at=str(r["finished_at"]) if r.get("finished_at") else None,
        )

    def create_task(self, spec: TaskSpec, goal_hash: str) -> bool:
        """创建任务主表与步骤行；task_id 已存在返回 False（不覆盖）。

        goal_hash 仅存进首份快照？设计里主表无 goal_hash 列——resume 时从
        goal/constraints/done_criteria 现算 hash 与快照比对即可，无需主表存。
        """
        conn = self._connect()
        try:
            with conn:
                with conn.cursor() as cur:
                    cur.execute(
                        """INSERT INTO task_runs
                           (task_id, goal, constraints, done_criteria, status,
                            current_step, total_steps, context, retry_count)
                           VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)
                           ON CONFLICT (task_id) DO NOTHING""",
                        (spec.task_id, spec.goal, Json(spec.constraints),
                         Json(spec.done_criteria), TaskStatus.PENDING, 0,
                         len(spec.steps), Json({}), 0),
                    )
                    if cur.rowcount == 0:
                        return False
                    cur.executemany(
                        """INSERT INTO task_steps (task_id, step_no, title, status)
                           VALUES (%s,%s,%s,%s)
                           ON CONFLICT (task_id, step_no) DO NOTHING""",
                        [(spec.task_id, s.step_no, s.title, StepStatus.PENDING)
                         for s in spec.steps],
                    )
            return True
        finally:
            conn.close()

    def get_run(self, task_id: str) -> TaskRun | None:
        conn = self._connect()
        try:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute("SELECT * FROM task_runs WHERE task_id=%s", (task_id,))
                row = cur.fetchone()
            return self._row_to_run(dict(row)) if row else None
        finally:
            conn.close()

    def list_steps(self, task_id: str) -> list[TaskStep]:
        conn = self._connect()
        try:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute(
                    "SELECT * FROM task_steps WHERE task_id=%s ORDER BY step_no", (task_id,)
                )
                return [self._row_to_step(dict(r)) for r in cur.fetchall()]
        finally:
            conn.close()

    def get_step(self, task_id: str, step_no: int) -> TaskStep | None:
        conn = self._connect()
        try:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute(
                    "SELECT * FROM task_steps WHERE task_id=%s AND step_no=%s",
                    (task_id, step_no),
                )
                row = cur.fetchone()
            return self._row_to_step(dict(row)) if row else None
        finally:
            conn.close()

    # ---- CAS 状态流转 ----------------------------------------------------

    def transition(self, task_id: str, from_status: str, to_status: str, **extra: Any) -> bool:
        """CAS：仅当 status==from_status 才流转；rowcount=0 返回 False。"""
        sets = ["status=%s", "updated_at=now()"]
        vals: list[Any] = [to_status]
        for k, v in extra.items():
            if k not in _RUN_EXTRA_COLS:
                raise ValueError(f"不允许 CAS 更新的列：{k}")
            sets.append(f"{k}=%s")
            vals.append(Json(v) if k in _JSON_COLS else v)
        vals += [task_id, from_status]
        sql = f"UPDATE task_runs SET {', '.join(sets)} WHERE task_id=%s AND status=%s"
        conn = self._connect()
        try:
            with conn:
                with conn.cursor() as cur:
                    cur.execute(sql, vals)
                    return cur.rowcount == 1
        finally:
            conn.close()

    def claim(self, task_id: str, worker_id: str = "") -> bool:
        """并发防重：pending -> running，只有一个 worker 能成功。

        claimed_by 记进 context（Jsonb），保留已有 context 的其他键。
        """
        conn = self._connect()
        try:
            with conn:
                with conn.cursor() as cur:
                    if worker_id:
                        cur.execute(
                            """UPDATE task_runs
                               SET status=%s, updated_at=now(),
                                   context = context || %s::jsonb
                               WHERE task_id=%s AND status=%s""",
                            (TaskStatus.RUNNING, Json({"claimed_by": worker_id}),
                             task_id, TaskStatus.PENDING),
                        )
                    else:
                        cur.execute(
                            """UPDATE task_runs SET status=%s, updated_at=now()
                               WHERE task_id=%s AND status=%s""",
                            (TaskStatus.RUNNING, task_id, TaskStatus.PENDING),
                        )
                    return cur.rowcount == 1
        finally:
            conn.close()

    def mark_step_running(self, task_id: str, step_no: int) -> bool:
        """置步骤为 running；pending / failed / running 均可（后两者为重跑/崩溃回收）。

        任务级 CAS（claim / resume_claim）已保证同一时刻只有一个 worker 拥有任务，
        因此这里的 running 只可能是上次崩溃的残留，可直接接管（修复僵尸步骤卡死）。
        同时刷新任务 updated_at，给本步一个新鲜 lease，避免长步骤被 scan_stale 误判超时。
        """
        conn = self._connect()
        try:
            with conn:
                with conn.cursor() as cur:
                    cur.execute(
                        """UPDATE task_steps
                           SET status=%s, started_at=now(), result=NULL
                           WHERE task_id=%s AND step_no=%s AND status IN (%s,%s,%s)""",
                        (StepStatus.RUNNING, task_id, step_no,
                         StepStatus.PENDING, StepStatus.FAILED, StepStatus.RUNNING),
                    )
                    ok = cur.rowcount == 1
                    if ok:
                        cur.execute(
                            """UPDATE task_runs SET updated_at=now()
                               WHERE task_id=%s AND status=%s""",
                            (task_id, TaskStatus.RUNNING),
                        )
                    return ok
        finally:
            conn.close()

    def resume_claim(
        self, task_id: str, frm: str, stale_seconds: float,
        *, worker_id: str = "", bump_retry: bool = False,
    ) -> bool:
        """恢复抢占 CAS：failed/paused 按状态抢；running 还需 updated_at 超时。

        running→running 若不加 lease 条件会恒成功，两个 recover 进程就能同时恢复
        同一任务。这里对 running 加 `updated_at < now()-stale_seconds`，配合心跳
        续租，保证只有一个 worker 能接手。
        """
        cutoff = datetime.now(timezone.utc) - timedelta(seconds=stale_seconds)
        sets = ["status=%s", "updated_at=now(), last_error=NULL"]
        vals: list[Any] = [TaskStatus.RUNNING]
        if bump_retry:
            sets.append("retry_count=retry_count+1")
        if worker_id:
            sets.append("context = context || %s::jsonb")
            vals.append(Json({"resumed_by": worker_id, "claimed_by": worker_id}))
        vals += [task_id, frm]
        where = "WHERE task_id=%s AND status=%s"
        if frm == TaskStatus.RUNNING:
            where += " AND updated_at < %s"
            vals.append(cutoff)
        sql = f"UPDATE task_runs SET {', '.join(sets)} {where}"
        conn = self._connect()
        try:
            with conn:
                with conn.cursor() as cur:
                    cur.execute(sql, vals)
                    return cur.rowcount == 1
        finally:
            conn.close()

    def heartbeat(self, task_id: str) -> bool:
        """刷新任务 lease；长步骤执行中由 executor 通过 ctx['heartbeat']() 调用。"""
        conn = self._connect()
        try:
            with conn:
                with conn.cursor() as cur:
                    cur.execute(
                        """UPDATE task_runs SET updated_at=now()
                           WHERE task_id=%s AND status=%s""",
                        (task_id, TaskStatus.RUNNING),
                    )
                    return cur.rowcount == 1
        finally:
            conn.close()

    def mark_step_failed(self, task_id: str, step_no: int, error: str) -> None:
        conn = self._connect()
        try:
            with conn:
                with conn.cursor() as cur:
                    cur.execute(
                        """UPDATE task_steps SET status=%s, result=%s, finished_at=now()
                           WHERE task_id=%s AND step_no=%s""",
                        (StepStatus.FAILED, Json({"error": error}), task_id, step_no),
                    )
        finally:
            conn.close()

    # ---- checkpoint：一步一快照 ------------------------------------------

    def checkpoint(
        self, task_id: str, step_no: int, result: dict[str, Any],
        snapshot_state: dict[str, Any], goal_hash: str,
        next_context: dict[str, Any],
    ) -> None:
        """一个事务内按序写：步骤结果 -> 快照 -> current_step。"""
        conn = self._connect()
        try:
            with conn:
                with conn.cursor() as cur:
                    # 1) 步骤结果
                    cur.execute(
                        """UPDATE task_steps SET status=%s, result=%s, finished_at=now()
                           WHERE task_id=%s AND step_no=%s""",
                        (StepStatus.DONE, Json(result), task_id, step_no),
                    )
                    # 2) 快照（snap_no 取当前最大 + 1）。
                    # MAX+1 在并发下会撞主键，这里用 advisory 锁串行化同一任务的
                    # 快照分配；事务结束自动释放，不影响其他任务并发。
                    cur.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", (task_id,))
                    cur.execute(
                        "SELECT COALESCE(MAX(snap_no),0)+1 FROM task_snapshots WHERE task_id=%s",
                        (task_id,),
                    )
                    snap_no = int(cur.fetchone()[0])
                    cur.execute(
                        """INSERT INTO task_snapshots
                           (task_id, snap_no, step_no, goal_hash, state)
                           VALUES (%s,%s,%s,%s,%s)""",
                        (task_id, snap_no, step_no, goal_hash, Json(snapshot_state)),
                    )
                    # 3) current_step 推进
                    cur.execute(
                        """UPDATE task_runs
                           SET current_step=%s, context=%s, updated_at=now()
                           WHERE task_id=%s""",
                        (step_no, Json(next_context), task_id),
                    )
        finally:
            conn.close()

    def latest_snapshot(self, task_id: str) -> Snapshot | None:
        conn = self._connect()
        try:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute(
                    """SELECT * FROM task_snapshots WHERE task_id=%s
                       ORDER BY snap_no DESC LIMIT 1""", (task_id,)
                )
                row = cur.fetchone()
            if not row:
                return None
            r = dict(row)
            return Snapshot(
                task_id=r["task_id"], snap_no=r["snap_no"], step_no=r["step_no"],
                goal_hash=r["goal_hash"], state=r.get("state") or {},
                created_at=str(r["created_at"]) if r.get("created_at") else None,
            )
        finally:
            conn.close()

    # ---- 恢复扫描 --------------------------------------------------------

    def scan_stale(self, statuses: Iterable[str], stale_seconds: float) -> list[str]:
        """扫描状态在 statuses 且 updated_at 超过 stale_seconds 的任务。"""
        statuses = list(statuses)
        if not statuses:
            return []
        cutoff = datetime.now(timezone.utc) - timedelta(seconds=stale_seconds)
        conn = self._connect()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """SELECT task_id FROM task_runs
                       WHERE status = ANY(%s) AND updated_at < %s
                       ORDER BY updated_at""",
                    (statuses, cutoff),
                )
                return [r[0] for r in cur.fetchall()]
        finally:
            conn.close()

    def count(self) -> dict[str, int]:
        """按状态统计，供 eval 打分。"""
        conn = self._connect()
        try:
            with conn.cursor() as cur:
                cur.execute("SELECT status, COUNT(*) FROM task_runs GROUP BY status")
                return {r[0]: int(r[1]) for r in cur.fetchall()}
        finally:
            conn.close()
