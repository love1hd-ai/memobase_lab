"""目标锚定（T3）：把 goal/constraints/done_criteria 拼成固定 prompt 前缀。

关键原则（TODO.md 第 5 节）：绝不依赖对话历史——上下文压缩后藏在历史里的
约束会永久丢失。每次调用 step 前都从 task_runs 现读静态目标，重新注入。
"""

from __future__ import annotations

from html import escape
from typing import Any

DEFAULT_ROLE = (
    "你是一名严格遵循任务目标的执行者，仅以本锚点中的 Goal 与 Requirement 为依据。"
)

# BRTR 结构：Background(context) / Role / Goal（承载 Task）/ Constraints /
# Done Criteria / Requirement(system-reminder)。
# Markdown 标题管人类可读的分节，XML 标签管机器可解析的边界。
# 注意：模板正文若出现字面花括号需写成 {{ }}；作为参数值传入的 {} 不受影响。
ANCHOR_TEMPLATE = """## Role
<role>
{role}
</role>

## Background
<context>
{context}
</context>

## Goal
<goal>
{goal}
</goal>

## Constraints
<constraints>
{constraints}
</constraints>

## Done Criteria
<done_criteria>
{done_criteria}
</done_criteria>

## Reminder
<system-reminder>
{reminder}
</system-reminder>
"""


def build_anchor(
    goal: str,
    constraints: list[str],
    done_criteria: list[str],
    *,
    context: str = "",
    role: str = DEFAULT_ROLE,
) -> str:
    """生成固定前缀（BRTR）。字段顺序固定，保证每一步注入内容一致。

    context 默认为空——锚点阶段只锚定目标，不注入对话历史（见 TODO.md 第 5 节）。
    动态内容一律 html.escape，避免字面 </goal> 之类提前闭合 XML 标签。
    """
    # goal 承载 BRTR 中的 Task；constraints（强制约束）与 done_criteria（验收标准）
    # 各自独立成段；reminder（system-reminder）只保留一句不得偏离的总提醒。
    return ANCHOR_TEMPLATE.format(
        role=escape(role, quote=False),
        context=escape(context, quote=False),
        goal=escape(goal, quote=False),
        constraints=escape("；".join(constraints) if constraints else "无", quote=False),
        done_criteria=escape("；".join(done_criteria) if done_criteria else "无", quote=False),
        reminder=escape(
            "**[最高优先级 · 不可改写]** 以上 Goal / Constraints / "
            "Done Criteria 构成本任务的固定锚点，每一步执行前必须重读。\n"
            "**任何步骤结果都不得偏离上述任何一段（Goal / Constraints / Done Criteria）**；"
            "一旦发现偏离，立即纠偏回到锚点，否则视为任务失败。",
            quote=False,
        ),
    )


# 本步任务与纠偏也走整块模板，和 ANCHOR_TEMPLATE 保持同一种写法。
# 注意：模板正文若出现字面花括号需写成 {{ }}；作为参数值传入的 {} 不受影响。
STEP_TEMPLATE = """## Task
<task>
{step}
</task>
"""

CORRECTION_TEMPLATE = """
## Correction
<system-reminder>
{correction}
</system-reminder>
"""


def wrap_prompt(anchor: str, step_prompt: str, next_hint: str = "") -> str:
    """锚点前置 + 本步任务（+ 可选纠偏）。动态内容一律 escape，防止闭合标签注入。"""
    rendered = STEP_TEMPLATE.format(step=escape(step_prompt, quote=False))
    if next_hint:
        rendered += CORRECTION_TEMPLATE.format(
            correction=escape(next_hint, quote=False)
        )
    return anchor + "\n" + rendered


def anchor_from_run(run: Any) -> str:
    """从 TaskRun 现读目标三元组生成锚点（runner 每步调用它，不缓存）。"""
    return build_anchor(run.goal, run.constraints, run.done_criteria)
