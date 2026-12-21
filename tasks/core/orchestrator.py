# -*- coding: utf-8 -*-
"""编排核心：claim / step / checkpoint / goal check / resume / recover。

对应 TODO.md 第 4/5 节与核心机制。本模块只依赖 core/ 内的存储与辅助模块；
与 memobase 的唯一耦合是构造时注入的 remember_fn（T8 单向桥接），默认 no-op。

执行模型
--------
- 一次 run 先 CAS claim（pending -> running），抢不到直接放弃。
- 每步：现读目标生成锚点 -> 调 executor -> 按序 checkpoint -> 可选 goal check。
- 任一步抛错：步骤置 failed、任务 running -> failed，已完成步骤保留。
- resume：读最新快照 -> 校验 goal_hash -> CAS 回 running -> 从 current_step+1 继续，
  已 done 的步骤跳过，不重跑、不重复测试。
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Callable

from anchoring import anchor_from_run, wrap_prompt
from goalcheck import GoalChecker
from models import (
    StepStatus, TaskRun, TaskSpec, TaskStatus, compute_goal_hash,
)

# executor 收到本步上下文，返回结果 dict（会序列化进 task_steps.result）
# result 里可带 "remember": [fact dict]，由桥接钩子写入 memobase；
# 可带 "drift"/"deviated" 等信号供 goal check 识别。
Executor = Callable[[dict[str, Any]], dict[str, Any]]
RememberFn = Callable[[dict[str, Any]], None]


class GoalTamperedError(RuntimeError):
    """resume 时发现目标被篡改（goal_hash 与快照不一致）。"""


@dataclass
class RunOutcome:
    task_id: str
    status: str
    steps_done: list[int] = field(default_factory=list)
    steps_skipped: list[int] = field(default_factory=list)
    error: str | None = None
    snapshots: int = 0
    goal_checks: list[dict[str, Any]] = field(default_factory=list)
    remembered: int = 0

    @property
    def ok(self) -> bool:
        return self.error is None


class Orchestrator:
    """长任务的编排器；一个实例可被多线程共享（store 内部已加锁）。"""

    def __init__(
        self,
        store: Any,
        goal_checker: GoalChecker | None = None,
        remember_fn: RememberFn | None = None,
        stale_seconds: float = 60.0,
        max_retries: int = 3,
        on_transition: Callable[[str, str, str], None] | None = None,
    ) -> None:
        self.store = store
        self.checker = goal_checker or GoalChecker(every=5)
        self.remember_fn = remember_fn or (lambda fact: None)
        self.stale_seconds = stale_seconds
        self.max_retries = max_retries
        self.on_transition = on_transition  # 可选观测钩子 (task_id, from, to)

    # ---- 生命周期 --------------------------------------------------------

    def create(self, spec: TaskSpec) -> bool:
        """建任务；goal/constraints/done_criteria 创建后不再改写。"""
        return self.store.create_task(spec, compute_goal_hash(
            spec.goal, spec.constraints, spec.done_criteria
        ))

    def claim(self, task_id: str, worker_id: str = "") -> bool:
        ok = self.store.claim(task_id, worker_id)
        if ok and self.on_transition:
            self.on_transition(task_id, TaskStatus.PENDING, TaskStatus.RUNNING)
        return ok

    def pause(self, task_id: str) -> bool:
        return self._transit(task_id, TaskStatus.RUNNING, TaskStatus.PAUSED)

    def _transit(self, task_id: str, frm: str, to: str, **extra: Any) -> bool:
        ok = self.store.transition(task_id, frm, to, **extra)
        if ok and self.on_transition:
            self.on_transition(task_id, frm, to)
        return ok

    # ---- 执行 ------------------------------------------------------------

    def run(
        self, task_id: str, executor: Executor, worker_id: str = "",
        *, auto_claim: bool = True,
    ) -> RunOutcome:
        """执行任务。默认先 CAS claim；auto_claim=False 供 resume 复用已 claim 的任务。"""
        if auto_claim and not self.claim(task_id, worker_id):
            run = self.store.get_run(task_id)
            return RunOutcome(
                task_id, run.status if run else "missing",
                error="claim 失败：任务不存在或已被其他 worker 抢占",
            )
        return self._drive(task_id, executor)

    def resume(self, task_id: str, executor: Executor, worker_id: str = "") -> RunOutcome:
        """恢复：读最新快照校验 goal_hash，CAS 回 running，跳过去掉已完成步骤。"""
        run = self.store.get_run(task_id)
        if run is None:
            return RunOutcome(task_id, "missing", error="任务不存在")

        snap = self.store.latest_snapshot(task_id)
        if snap is None:
            return RunOutcome(task_id, run.status, error="无快照，无法恢复")

        current_hash = compute_goal_hash(run.goal, run.constraints, run.done_criteria)
        if snap.goal_hash != current_hash:
            raise GoalTamperedError(
                f"目标被篡改：快照 {snap.goal_hash[:12]}… 与主表 {current_hash[:12]}… 不一致"
            )

        frm = run.status
        if frm not in TaskStatus.RESUMABLE:
            return RunOutcome(task_id, frm, error=f"状态 {frm} 不可恢复")

        # retry_count 递增 + 上限：只有 failed / 超时 running 的恢复算一次重试，
        # paused（主动暂停）恢复不算。超限直接拒绝，避免无限 retry。
        bump = frm in (TaskStatus.FAILED, TaskStatus.RUNNING)
        if bump and run.retry_count >= self.max_retries:
            return RunOutcome(
                task_id, frm,
                error=f"重试次数已达上限 {self.max_retries}（已重试 {run.retry_count} 次）",
            )

        # resume_claim：failed/paused 按状态抢；running 需 lease 超时，防止两个
        # recover 进程同时恢复同一任务。
        if not self.store.resume_claim(
            task_id, frm, self.stale_seconds,
            worker_id=worker_id, bump_retry=bump,
        ):
            return RunOutcome(task_id, frm, error="resume CAS 失败：状态已被其他 worker 改变或 lease 未超时")
        if self.on_transition:
            self.on_transition(task_id, frm, TaskStatus.RUNNING)

        return self._drive(task_id, executor, resumed=True)

    # retry 与 resume 语义一致：failed -> running，从失败步重来，已完成步骤保留
    def retry(self, task_id: str, executor: Executor, worker_id: str = "") -> RunOutcome:
        return self.resume(task_id, executor, worker_id)

    def _drive(self, task_id: str, executor: Executor, resumed: bool = False) -> RunOutcome:
        outcome = RunOutcome(task_id, TaskStatus.RUNNING)
        steps = self.store.list_steps(task_id)
        spec_by_no = {s.step_no: s for s in steps}
        # resume 时本次 outcome.goal_checks 为空，从最新快照继承历史偏离记录
        snap_for_hint = self.store.latest_snapshot(task_id) if resumed else None

        for step in steps:
            run = self.store.get_run(task_id)  # 每步现读目标（锚定，不缓存）
            if run is None:
                outcome.error = "任务在执行中消失"
                break

            # 已完成步骤直接跳过，不重跑、不重复测试
            if step.status == StepStatus.DONE:
                outcome.steps_skipped.append(step.step_no)
                continue

            # failed 步骤在 resume 时重跑；pending 正常执行
            if not self.store.mark_step_running(task_id, step.step_no):
                outcome.steps_skipped.append(step.step_no)
                continue

            s = spec_by_no[step.step_no]
            anchor = anchor_from_run(run)
            # 纠偏提示：优先本次 run 的检查结果；resume 后本次列表为空，回退到
            # 最新快照 state.goal_checks 的累积历史，避免恢复后纠偏断档。
            checks = list(outcome.goal_checks)
            if snap_for_hint and not any(c.get("deviated") for c in checks):
                checks = list((snap_for_hint.state or {}).get("goal_checks", []))
            last_check = next(
                (c for c in reversed(checks) if c.get("deviated") and c.get("at_step", 0) < s.step_no),
                None,
            )
            prompt = wrap_prompt(
                anchor, s.title,
                next_hint=(last_check or {}).get("correction", ""),
            )
            exec_ctx: dict[str, Any] = {
                "task_id": task_id,
                "step_no": s.step_no,
                "title": s.title,
                "payload": getattr(s, "payload", {}) or {},
                "anchor": anchor,
                "prompt": prompt,
                # 长步骤可主动续租，避免执行超过 stale_seconds 被误判为超时任务
                "heartbeat": lambda tid=task_id: self.store.heartbeat(tid),
                "context": dict(run.context),
                "resumed": resumed,
            }
            try:
                result = executor(exec_ctx) or {}
                if not isinstance(result, dict):
                    result = {"output": result}
            except Exception as e:  # 中断 / 失败：保留之前所有已完成步骤
                err = f"{type(e).__name__}: {e}"
                self.store.mark_step_failed(task_id, s.step_no, err)
                self._transit(task_id, TaskStatus.RUNNING, TaskStatus.FAILED, last_error=err)
                outcome.status = TaskStatus.FAILED
                outcome.error = err
                return outcome

            # checkpoint：写步骤结果 -> 写快照 -> 推进 current_step（store 内按序原子）
            context = dict(run.context)
            context.setdefault("history", {})[str(s.step_no)] = result.get("output", result)
            for k in ("decisions", "evidence"):
                if k in result:
                    context.setdefault(k, []).extend(result[k])

            goal_check = None
            if self.checker.due(s.step_no):
                goal_check = self.checker.check(
                    goal=run.goal, constraints=run.constraints,
                    done_criteria=run.done_criteria, step_no=s.step_no,
                    result=result,
                    progress={"current_step": s.step_no, "total_steps": run.total_steps,
                              "done": outcome.steps_done + [s.step_no]},
                )
                outcome.goal_checks.append(goal_check)
                context["last_goal_check"] = goal_check
                # 累积历史：偏离记录不因后续 check 被覆盖（acceptance：检出并记录）
                context.setdefault("goal_checks", []).append(goal_check)

            state = {
                "goal": run.goal,
                "constraints": run.constraints,
                "done_criteria": run.done_criteria,
                "progress": {
                    "current_step": s.step_no,
                    "total_steps": run.total_steps,
                    "done": outcome.steps_done + [s.step_no],
                    "skipped": list(outcome.steps_skipped),
                },
                "decisions": context.get("decisions", []),
                "evidence": context.get("evidence", []),
                "goal_check": goal_check or context.get("last_goal_check"),
                "goal_checks": context.get("goal_checks", []),
                "next_step": s.step_no + 1,
            }
            self.store.checkpoint(
                task_id, s.step_no, result, state,
                compute_goal_hash(run.goal, run.constraints, run.done_criteria),
                context,
            )
            outcome.steps_done.append(s.step_no)
            outcome.snapshots += 1

            # T8 桥接：只把任务里发现的事实写给 memobase，task/goal 不写
            for fact in result.get("remember", []) or []:
                if isinstance(fact, dict):
                    self.remember_fn(dict(fact))
                    outcome.remembered += 1

            # 步骤主动请求暂停：checkpoint 已落库 -> status=paused 停止循环。
            # 精确建模"某步完成后进程中断"：resume 从 current_step+1 续跑。
            if result.get("pause_after"):
                self._transit(task_id, TaskStatus.RUNNING, TaskStatus.PAUSED)
                outcome.status = TaskStatus.PAUSED
                return outcome

        # 全部分工完成 -> CAS 置 done（终态）
        final = self.store.get_run(task_id)
        if final and final.status == TaskStatus.RUNNING:
            all_settled = all(
                (self.store.get_step(task_id, s.step_no) or _dummy()).status
                in (StepStatus.DONE, StepStatus.SKIPPED)
                for s in steps
            )
            if all_settled:
                self._transit(task_id, TaskStatus.RUNNING, TaskStatus.DONE)
                outcome.status = TaskStatus.DONE
        return outcome

    # ---- 恢复触发 --------------------------------------------------------

    def recover_stale(self, executor: Executor) -> list[RunOutcome]:
        """扫描超时未推进的 running/paused/failed 任务并重新入队恢复。"""
        ids = self.store.scan_stale(TaskStatus.RESUMABLE, self.stale_seconds)
        return [self.resume(tid, executor) for tid in ids]


def _dummy() -> Any:
    class _D:
        status = StepStatus.PENDING
    return _D()
