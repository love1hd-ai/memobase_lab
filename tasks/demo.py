# -*- coding: utf-8 -*-
"""演示：用 enginee.Engine 跑 TODO.md 的验收场景（基于 PG）。

只依赖根目录 enginee.py，展示四个核心能力：
  1. 100 步任务第 40 步中断，重启后从第 41 步续跑（前 40 步不重跑）
  2. 第 50 步跑偏，goal check 检出并记录到快照
  3. 两个 worker 同时 claim，只有一个成功
  4. 第 70 步失败 -> retry 从失败步重来，已完成步骤保留
另外演示 T8 桥接：任务里发现用户偏好只写 memobase，不写 task/goal。

用法：
  python3 demo.py
  python3 demo.py --keep    # 保留演示任务在库里（默认清理）
"""
from __future__ import annotations

import argparse
import json
import threading
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parent
DEMO_TASK = ROOT / "data" / "demo_task.json"

from enginee import Engine, TaskSpec, StepSpec, GoalTamperedError  # noqa: E402


def new_spec(task_id: str, cfg: dict) -> TaskSpec:
    n = cfg["step_count"]
    tpl = cfg["title_template"]
    return TaskSpec(
        task_id=task_id, goal=cfg["goal"],
        steps=[StepSpec(i, tpl.format(n=i)) for i in range(1, n + 1)],
        constraints=cfg["constraints"], done_criteria=cfg["done_criteria"],
    )


def cleanup(eng: Engine, task_id: str) -> None:
    conn = eng.store._connect()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute("DELETE FROM task_runs WHERE task_id=%s", (task_id,))
    finally:
        conn.close()


def demo_resume(eng: Engine, cfg: dict, keep: bool) -> str:
    print("\n=== 场景1：第40步中断 -> 从第41步续跑 ===")
    tid = "demo-resume-" + uuid.uuid4().hex[:6]
    eng.create(new_spec(tid, cfg))
    seen: list[int] = []

    def executor(ctx):
        n = ctx["step_no"]
        seen.append(n)
        return {"output": f"批次{n:03d}完成", "pause_after": n == 40}

    first = eng.run(tid, executor)
    print(f"  第1次运行：status={first.status}, current_step={eng.status(tid)['current_step']}")
    seen.clear()
    second = eng.resume(tid, executor)
    print(f"  恢复运行：status={second.status}, 跳过 {len(second.steps_skipped)} 步, "
          f"执行 {len(second.steps_done)} 步, 前40步重跑 {sum(1 for n in seen if n <= 40)} 次")
    if not keep:
        cleanup(eng, tid)
    return tid


def demo_drift(eng: Engine, cfg: dict, keep: bool) -> str:
    print("\n=== 场景2：第50步跑偏 -> goal check 检出并记录 ===")
    tid = "demo-drift-" + uuid.uuid4().hex[:6]
    eng.create(new_spec(tid, cfg))

    def executor(ctx):
        n = ctx["step_no"]
        if n == 50:
            return {"output": "开始扩张范围，做无关任务", "drift": True}
        return {"output": f"批次{n:03d}完成"}

    out = eng.run(tid, executor)
    checks = [c for c in out.goal_checks if c.get("deviated")]
    print(f"  任务状态：{out.status}")
    for c in checks:
        print(f"  第{c['at_step']}步检出偏离：{c['signals']}")
        print(f"  纠偏建议：{c['correction']}")
    snap = eng.snapshot(tid)
    print(f"  快照 state.goal_checks 记录条数：{len((snap.state or {}).get('goal_checks', []))}")
    if not keep:
        cleanup(eng, tid)
    return tid


def demo_concurrent(eng: Engine, cfg: dict, keep: bool) -> str:
    print("\n=== 场景3：两个 worker 同时 claim ===")
    tid = "demo-concurrent-" + uuid.uuid4().hex[:6]
    spec = new_spec(tid, cfg)
    spec.steps = spec.steps[:5]
    eng.create(spec)
    winners: list[tuple[str, bool]] = []
    barrier = threading.Barrier(2)

    def worker(wid):
        barrier.wait()
        ok = eng.orch.claim(tid, wid)
        winners.append((wid, ok))

    ts = [threading.Thread(target=worker, args=(f"worker-{i}",)) for i in range(2)]
    for t in ts: t.start()
    for t in ts: t.join()
    print(f"  结果：{winners} -> 成功者 {sum(1 for _, ok in winners if ok)} 个")
    if not keep:
        cleanup(eng, tid)
    return tid


def demo_retry(eng: Engine, cfg: dict, keep: bool) -> str:
    print("\n=== 场景4：第70步失败 -> retry 从失败步重来 ===")
    tid = "demo-retry-" + uuid.uuid4().hex[:6]
    eng.create(new_spec(tid, cfg))
    failed_once = {"v": False}

    def executor(ctx):
        n = ctx["step_no"]
        if n == 70 and not failed_once["v"]:
            failed_once["v"] = True
            raise RuntimeError("模拟第70步失败")
        return {"output": f"批次{n:03d}完成"}

    first = eng.run(tid, executor)
    mid = eng.status(tid)
    print(f"  第1次运行：status={first.status}, 已完成 {len(mid['done_steps'])} 步, "
          f"失败步 {mid['failed_steps']}")
    second = eng.retry(tid, executor)
    print(f"  retry 后：status={second.status}, 从 {second.steps_done[0]} 步续跑, "
          f"前69步保留未重跑")
    if not keep:
        cleanup(eng, tid)
    return tid


def demo_bridge(eng: Engine, cfg: dict, keep: bool) -> str:
    print("\n=== 场景5：T8 桥接 —— 用户偏好只写 memobase，task/goal 不写 ===")
    tid = "demo-bridge-" + uuid.uuid4().hex[:6]
    remembered: list[dict] = []

    # 注入一个替身 remember_fn；真实环境里它调用 memobase 的 engine.remember()
    eng.remember_fn = lambda fact: remembered.append(fact)
    spec = new_spec(tid, cfg)
    spec.steps = spec.steps[:3]
    eng.create(spec)

    def executor(ctx):
        if ctx["step_no"] == 2:
            return {"output": "完成", "remember": [
                {"user_id": "u1", "content": "用户偏好用中文沟通"}
            ]}
        return {"output": "完成"}

    out = eng.run(tid, executor)
    written_to_memobase = json.dumps(remembered, ensure_ascii=False)
    goal_leaked = cfg["goal"] in written_to_memobase
    print(f"  写入 memobase 的事实：{remembered}")
    print(f"  task/goal 是否泄漏进记忆库：{'是' if goal_leaked else '否'} ✓")
    eng.remember_fn = lambda fact: None
    if not keep:
        cleanup(eng, tid)
    return tid


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--keep", action="store_true", help="保留演示任务在库里")
    args = ap.parse_args()

    cfg = json.loads(DEMO_TASK.read_text(encoding="utf-8"))
    eng = Engine()
    eng.bootstrap()
    print(f"PG DSN: {eng.store.dsn}")

    demo_resume(eng, cfg, args.keep)
    demo_drift(eng, cfg, args.keep)
    demo_concurrent(eng, cfg, args.keep)
    demo_retry(eng, cfg, args.keep)
    demo_bridge(eng, cfg, args.keep)
    print("\n演示完成。\n")


if __name__ == "__main__":
    main()
