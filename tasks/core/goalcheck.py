# -*- coding: utf-8 -*-
"""goal check（T4）：每完成 N 步强制自检三问，结果写入快照 state。

三问（TODO.md 第 5 节）：
  1. 原目标是什么？
  2. 当前是否偏离？
  3. 下一步如何纠偏？

离线可用：默认规则版检查器，识别步骤结果里的显式偏离信号；
在线可注入 callable 检查器（接 LLM），签名见 check()。
"""
from __future__ import annotations

from typing import Any, Callable

# 步骤结果里可携带的显式偏离信号；命中即判定跑偏
DRIFT_FLAGS = ("drift", "deviated", "off_goal", "scope_creep")
DEFAULT_SIGNALS = ("扩张范围", "跑偏", "偏离目标", "无关任务", "另起炉灶")

CheckFn = Callable[[dict[str, Any]], dict[str, Any]]


class GoalChecker:
    """目标漂移自检器。"""

    def __init__(
        self,
        every: int = 5,
        signals: tuple[str, ...] = DEFAULT_SIGNALS,
        checker_fn: CheckFn | None = None,
    ) -> None:
        if every < 1:
            raise ValueError("every 必须 >= 1")
        self.every = every
        self.signals = signals
        self.checker_fn = checker_fn

    def due(self, step_no: int) -> bool:
        """每完成 every 步触发一次；第 0 步不触发。"""
        return step_no > 0 and step_no % self.every == 0

    def check(
        self,
        *,
        goal: str,
        constraints: list[str],
        done_criteria: list[str],
        step_no: int,
        result: dict[str, Any],
        progress: dict[str, Any],
    ) -> dict[str, Any]:
        """执行自检，返回可直接写入快照 state 的结构。

        若注入了 checker_fn，优先用它（可接 LLM）；否则用规则版。
        """
        base = {
            "at_step": step_no,
            "original_goal": goal,
            "constraints": list(constraints),
        }
        if self.checker_fn:
            verdict = self.checker_fn({
                "goal": goal, "constraints": constraints,
                "done_criteria": done_criteria, "step_no": step_no,
                "result": result, "progress": progress,
            })
            deviated = bool(verdict.get("deviated", False))
            base.update({
                "deviated": deviated,
                "correction": verdict.get("correction", ""),
                "note": verdict.get("note", ""),
                "source": "llm",
            })
            return base

        deviated, hits = self._rule_detect(result)
        base.update({
            "deviated": deviated,
            "signals": hits,
            "correction": (
                "回到原始目标，撤销跑偏动作，下一步只做完成判据要求的事"
                if deviated else "保持当前方向"
            ),
            "source": "rule",
        })
        return base

    def _rule_detect(self, result: dict[str, Any]) -> tuple[bool, list[str]]:
        """规则版：显式布尔标记 or 文本命中偏离信号词。"""
        hits: list[str] = []
        for flag in DRIFT_FLAGS:
            if result.get(flag) is True:
                hits.append(flag)
        blob = " ".join(str(v) for v in result.values() if isinstance(v, str))
        for sig in self.signals:
            if sig in blob:
                hits.append(sig)
        # 去重保序
        seen: set[str] = set()
        uniq = [h for h in hits if not (h in seen or seen.add(h))]  # type: ignore[misc]
        return (bool(uniq), uniq)
