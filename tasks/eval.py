# -*- coding: utf-8 -*-
"""验收标准评测：按 data/eval.json 跑 TODO.md 第 8 节的 5 个场景并打分。

只通过根目录 enginee.py 的 Engine 读写，不直接依赖 core/。
每个场景用独立 task_id（uuid 前缀），跑完删除，互不污染。

用法（在本目录下）：
  python3 eval.py
  python3 eval.py --dsn 'host=... dbname=...'   # 指定连接串
"""
from __future__ import annotations

import argparse
import json
import uuid
from pathlib import Path
from typing import Any, Callable

ROOT = Path(__file__).resolve().parent
EVAL_SET = ROOT / "data" / "eval.json"


def tid(prefix: str) -> str:
    return f"eval-{prefix}-{uuid.uuid4().hex[:8]}"


def make_spec(task_id: str, n: int = 100):
    from enginee import TaskSpec, StepSpec
    return TaskSpec(
        task_id=task_id,
        goal="完成 100 步流水线并产出报告",
        steps=[StepSpec(i, f"第{i}步") for i in range(1, n + 1)],
        constraints=["结果可追溯"],
        done_criteria=["100步全部done"],
    )


def cleanup(eng, task_id: str) -> None:
    conn = eng.store._connect()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute("DELETE FROM task_runs WHERE task_id=%s", (task_id,))
    finally:
        conn.close()


def case_resume(eng, expect: dict) -> dict:
    """第40步完成后进程中断（pause_after），resume 从第41步续跑，前40步不重跑。"""
    task_id = tid("resume")
    eng.create(make_spec(task_id))
    seen: list[int] = []
    paused = {"done": False}

    def executor(ctx):
        n = ctx["step_no"]
        seen.append(n)
        # 第40步照常完成并 checkpoint，然后请求暂停 = 进程在此中断
        return {"output": f"done-{n}", "pause_after": (n == 40 and not paused["done"])}

    first = eng.run(task_id, executor)
    paused["done"] = True
    seen.clear()  # 重新计数：resume 阶段不该再看到 1..40
    second = eng.resume(task_id, executor)
    ok = (
        first.status == "paused"
        and second.status == "done"
        and second.steps_skipped == list(range(1, 41))
        and second.steps_done == list(range(41, 101))
        and 40 not in seen
    )
    cleanup(eng, task_id)
    return {"pass": ok, "detail": {
        "first_status": first.status,
        "resumed_from": second.steps_done[0] if second.steps_done else None,
        "skipped": len(second.steps_skipped),
        "rerun_1_40": sum(1 for n in seen if n <= 40),
    }}


def case_drift(eng, expect: dict) -> dict:
    """第50步结果带偏离信号，goal check 应在第50步检出并记录。"""
    task_id = tid("drift")
    eng.create(make_spec(task_id))

    def executor(ctx):
        n = ctx["step_no"]
        if n == 50:
            return {"output": "开始扩张范围，做无关任务", "drift": True}
        return {"output": f"done-{n}"}

    out = eng.run(task_id, executor)
    checks = [c for c in out.goal_checks if c.get("deviated")]
    snap = eng.snapshot(task_id)
    state = (snap.state or {}) if snap else {}
    snap_has = any(
        c.get("deviated") and c.get("at_step") == 50
        for c in state.get("goal_checks", [])
    ) or bool(state.get("goal_check", {}).get("deviated")
              and state.get("goal_check", {}).get("at_step") == 50)
    ok = any(c["at_step"] == 50 for c in checks) and snap_has
    cleanup(eng, task_id)
    return {"pass": ok, "detail": {
        "deviated_at": [c["at_step"] for c in checks],
        "snapshot_records_drift": snap_has,
    }}


def case_concurrent(eng, expect: dict) -> dict:
    """两个 worker 同时 claim，CAS 保证只有一个成功。"""
    import threading
    task_id = tid("concurrent")
    eng.create(make_spec(task_id, n=5))
    winners: list[bool] = []
    barrier = threading.Barrier(2)

    def worker(wid):
        barrier.wait()
        winners.append(eng.orch.claim(task_id, wid))

    ts = [threading.Thread(target=worker, args=(f"w{i}",)) for i in range(2)]
    for t in ts: t.start()
    for t in ts: t.join()
    ok = winners.count(True) == 1
    cleanup(eng, task_id)
    return {"pass": ok, "detail": {"winners": winners.count(True), "results": winners}}


def case_retry(eng, expect: dict) -> dict:
    """第70步失败 -> retry 从70重来，1-69 保留不重跑。"""
    task_id = tid("retry")
    eng.create(make_spec(task_id))
    attempts: list[int] = []
    failed_once = {"v": False}

    def executor(ctx):
        n = ctx["step_no"]
        attempts.append(n)
        if n == 70 and not failed_once["v"]:
            failed_once["v"] = True
            raise RuntimeError("模拟第70步失败")
        return {"output": f"done-{n}"}

    first = eng.run(task_id, executor)
    status_mid = eng.status(task_id)
    kept = len(status_mid["done_steps"])
    attempts.clear()
    second = eng.retry(task_id, executor)
    ok = (
        first.status == "failed"
        and kept == 69
        and second.status == "done"
        and second.steps_done[0] == 70
        and all(n >= 70 for n in attempts)
    )
    cleanup(eng, task_id)
    return {"pass": ok, "detail": {
        "first_status": first.status,
        "kept_before_retry": kept,
        "retry_from": second.steps_done[0] if second.steps_done else None,
        "rerun_below_70": sum(1 for n in attempts if n < 70),
    }}


def case_tamper(eng, expect: dict) -> dict:
    """篡改主表 goal 后 resume 应抛 GoalTamperedError。"""
    from enginee import GoalTamperedError
    task_id = tid("tamper")
    eng.create(make_spec(task_id))
    eng.run(task_id, lambda ctx: {"output": "ok"})
    # 直接改主表 goal，制造与主表 hash 不一致
    conn = eng.store._connect()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute("UPDATE task_runs SET goal=%s WHERE task_id=%s",
                            ("被篡改的目标", task_id))
    finally:
        conn.close()
    raised = ""
    try:
        eng.resume(task_id, lambda ctx: {"output": "ok"})
    except GoalTamperedError:
        raised = "GoalTamperedError"
    cleanup(eng, task_id)
    return {"pass": raised == "GoalTamperedError", "detail": {"raises": raised or "none"}}


CASES: dict[str, Callable] = {
    "resume_at_40": case_resume,
    "goal_drift_at_50": case_drift,
    "concurrent_claim": case_concurrent,
    "failed_retry_at_70": case_retry,
    "goal_hash_tamper": case_tamper,
}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dsn", default="", help="PG 连接串，默认走环境变量/.env")
    args = ap.parse_args()

    from enginee import Engine
    eng = Engine(args.dsn or None)
    eng.bootstrap()
    cases = json.loads(EVAL_SET.read_text(encoding="utf-8"))["cases"]

    results = []
    for c in cases:
        fn = CASES.get(c["id"])
        if not fn:
            results.append({"id": c["id"], "pass": False, "detail": "未实现的场景"})
            continue
        try:
            r = fn(eng, c["expect"])
        except Exception as e:
            r = {"pass": False, "detail": f"{type(e).__name__}: {e}"}
        results.append({"id": c["id"], "name": c["name"], **r})

    passed = sum(1 for r in results if r["pass"])
    print(f"\n验收评测：{passed}/{len(results)} 通过\n")
    for r in results:
        mark = "PASS" if r["pass"] else "FAIL"
        print(f"[{mark}] {r.get('name', r['id'])}  {r.get('detail','')}")
    print()
    if passed != len(results):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
