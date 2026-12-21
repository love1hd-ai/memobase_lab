# -*- coding: utf-8 -*-
"""任务状态表的数据模型与状态常量（编排层，与 memobase 记忆库无关）。

对应 TODO.md：
- task_runs / task_steps / task_snapshots 三表对应的 Python 数据类
- goal_hash 的计算（目标锚定校验用）
- 状态机里的合法状态与流转
"""
from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from typing import Any


# ---- 状态常量 -----------------------------------------------------------

class TaskStatus:
    PENDING = "pending"
    RUNNING = "running"
    PAUSED = "paused"
    DONE = "done"
    FAILED = "failed"

    ALL = (PENDING, RUNNING, PAUSED, DONE, FAILED)
    # 已完成/可恢复的扫描集合：服务启动时把这些超时任务重新入队
    RESUMABLE = (RUNNING, PAUSED, FAILED)
    TERMINAL = (DONE,)


class StepStatus:
    PENDING = "pending"
    RUNNING = "running"
    DONE = "done"
    FAILED = "failed"
    SKIPPED = "skipped"

    ALL = (PENDING, RUNNING, DONE, FAILED, SKIPPED)


# ---- 数据类 -------------------------------------------------------------

@dataclass
class StepSpec:
    """步骤定义（创建任务时给定，落 task_steps.title）。"""
    step_no: int
    title: str
    payload: dict[str, Any] = field(default_factory=dict)  # 业务自定义参数，原样带回 executor


@dataclass
class TaskSpec:
    """一次长任务的静态定义，goal/constraints/done_criteria 创建后不可改写。"""
    task_id: str
    goal: str
    steps: list[StepSpec]
    constraints: list[str] = field(default_factory=list)
    done_criteria: list[str] = field(default_factory=list)


@dataclass
class TaskRun:
    task_id: str
    goal: str
    constraints: list[str]
    done_criteria: list[str]
    status: str
    current_step: int
    total_steps: int
    context: dict[str, Any]
    retry_count: int = 0
    last_error: str | None = None
    created_at: str | None = None
    updated_at: str | None = None

    @property
    def goal_hash(self) -> str:
        return compute_goal_hash(self.goal, self.constraints, self.done_criteria)


@dataclass
class TaskStep:
    task_id: str
    step_no: int
    title: str
    status: str
    result: dict[str, Any] | None = None
    started_at: str | None = None
    finished_at: str | None = None


@dataclass
class Snapshot:
    task_id: str
    snap_no: int
    step_no: int
    goal_hash: str
    state: dict[str, Any]
    created_at: str | None = None


# ---- goal_hash ----------------------------------------------------------

def compute_goal_hash(goal: str, constraints: list[str], done_criteria: list[str]) -> str:
    """目标锚定的指纹：goal + constraints + done_criteria 的稳定 hash。

    用 sort_keys + separators 保证同一份内容每次结果一致；constraints /
    done_criteria 是列表，顺序本身属于语义的一部分，不打乱。
    """
    payload = json.dumps(
        {"goal": goal, "constraints": constraints, "done_criteria": done_criteria},
        ensure_ascii=False, sort_keys=True, separators=(",", ":"),
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()
