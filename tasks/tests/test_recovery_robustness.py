# -*- coding: utf-8 -*-
"""恢复健壮性测试：僵尸步骤、retry 上限、纠偏继承、并发恢复、checker 注入、心跳、快照并发。"""
from __future__ import annotations

import sys
import threading
import unittest
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from enginee import Engine, StepSpec, TaskSpec  # noqa: E402
from core.goalcheck import GoalChecker  # noqa: E402
from core.models import compute_goal_hash  # noqa: E402


def spec(task_id: str, n: int, goal: str = "完成N步") -> TaskSpec:
    return TaskSpec(
        task_id=task_id, goal=goal,
        steps=[StepSpec(i, f"第{i}步") for i in range(1, n + 1)],
        constraints=["结果可追溯"], done_criteria=["全部done"],
    )


class BaseCase(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.eng = Engine()
        cls.eng.bootstrap()

    def setUp(self):
        self.tid = "robust-" + uuid.uuid4().hex[:8]

    def tearDown(self):
        self.cleanup(self.tid)

    def cleanup(self, tid):
        conn = self.eng.store._connect()
        try:
            with conn:
                with conn.cursor() as cur:
                    cur.execute("DELETE FROM task_runs WHERE task_id=%s", (tid,))
        finally:
            conn.close()

    def sql(self, statement, params=()):
        conn = self.eng.store._connect()
        try:
            with conn:
                with conn.cursor() as cur:
                    cur.execute(statement, params)
        finally:
            conn.close()

    def age_task(self, seconds=120):
        self.sql(
            "UPDATE task_runs SET updated_at=now()-interval '%s second' WHERE task_id=%s",
            (seconds, self.tid),
        )


class TestZombieStep(BaseCase):
    def test_crashed_running_step_is_reclaimed(self):
        """步骤残留 running（进程崩溃）+ 任务超时 -> resume 接管该步，任务最终 done。"""
        self.eng.create(spec(self.tid, 3))
        self.eng.store.claim(self.tid, "w1")
        self.eng.store.checkpoint(
            self.tid, 1, {"output": "ok"}, {"progress": {"current_step": 1}},
            compute_goal_hash("完成N步", ["结果可追溯"], ["全部done"]), {},
        )
        self.sql(
            "UPDATE task_steps SET status='running', started_at=now() "
            "WHERE task_id=%s AND step_no=2", (self.tid,),
        )
        self.age_task()
        out = self.eng.resume(self.tid, lambda ctx: {"output": "ok"})
        self.assertEqual(out.status, "done")
        self.assertIn(2, out.steps_done)
        st = self.eng.status(self.tid)
        self.assertEqual(st["status"], "done")
        self.assertTrue(all(s.status == "done" for s in self.eng.steps(self.tid)))

    def test_live_running_step_not_stolen_within_lease(self):
        """lease 未超时时，running 任务不允许被抢，避免误抢活跃 worker。"""
        self.eng.create(spec(self.tid, 3))
        self.eng.store.claim(self.tid, "w1")
        self.eng.store.checkpoint(
            self.tid, 1, {"output": "ok"}, {"progress": {"current_step": 1}},
            compute_goal_hash("完成N步", ["结果可追溯"], ["全部done"]), {},
        )
        out = self.eng.resume(self.tid, lambda ctx: {"output": "ok"}, worker_id="w2")
        self.assertEqual(out.status, "running")
        self.assertIn("lease 未超时", out.error or out.status + (out.error or ""))


class TestRetryLimit(BaseCase):
    def test_retry_count_increments_and_halts_at_limit(self):
        """failed->retry 每次递增 retry_count，达到 max_retries 后拒绝。"""
        eng = Engine(max_retries=2)
        tid = "limit-" + uuid.uuid4().hex[:8]
        try:
            eng.create(spec(tid, 2))

            def boom(ctx):
                if ctx["step_no"] == 2:
                    raise RuntimeError("boom")
                return {"output": "ok"}

            eng.run(tid, boom)
            self.assertEqual(eng.status(tid)["retry_count"], 0)
            eng.retry(tid, boom)
            self.assertEqual(eng.status(tid)["retry_count"], 1)
            eng.retry(tid, boom)
            self.assertEqual(eng.status(tid)["retry_count"], 2)
            out = eng.retry(tid, boom)
            self.assertIn("上限", out.error or "")
            self.assertEqual(eng.status(tid)["retry_count"], 2)
        finally:
            self.cleanup(tid)


class TestCorrectionInheritance(BaseCase):
    def test_resume_inherits_correction_from_snapshot(self):
        """resume 后本次 goal_checks 为空，纠偏提示应来自快照的累积历史。"""
        self.eng.create(spec(self.tid, 8))
        self.eng.orch.checker = GoalChecker(every=1)  # 每步自检，确保第3步偏离被记录

        def first(ctx):
            if ctx["step_no"] == 3:
                return {"output": "扩张范围", "pause_after": True}
            return {"output": "ok"}

        self.eng.run(self.tid, first)
        snap = self.eng.snapshot(self.tid)
        self.assertTrue(any(c.get("deviated") for c in snap.state["goal_checks"]))

        seen = []

        def second(ctx):
            seen.append(ctx["step_no"])
            self.assertIn("<system-reminder>", ctx["prompt"])
            self.assertIn("纠偏", ctx["prompt"])
            return {"output": "ok"}

        out = self.eng.resume(self.tid, second)
        self.assertEqual(out.status, "done")
        self.assertIn(4, seen)

    def test_checker_fn_injection(self):
        """Engine(checker_fn=...) 注入 LLM 检查器，快照 source=llm。"""
        tid = "inject-" + uuid.uuid4().hex[:8]
        calls = []

        def my_checker(payload):
            calls.append(payload["step_no"])
            return {"deviated": False, "note": "llm"}

        eng = Engine(goal_check_every=2, checker_fn=my_checker)
        try:
            eng.create(spec(tid, 4))
            eng.run(tid, lambda ctx: {"output": "ok"})
            self.assertEqual(calls, [2, 4])
            self.assertEqual(eng.snapshot(tid).state["goal_check"]["source"], "llm")
        finally:
            self.cleanup(tid)


class TestConcurrentRecovery(BaseCase):
    def test_only_one_worker_resumes_stale_task(self):
        """两个 worker 同时恢复超时任务，只有一个 CAS 成功。"""
        self.eng.create(spec(self.tid, 3))
        self.eng.store.claim(self.tid, "w1")
        self.eng.store.checkpoint(
            self.tid, 1, {"output": "ok"}, {"progress": {"current_step": 1}},
            compute_goal_hash("完成N步", ["结果可追溯"], ["全部done"]), {},
        )
        self.age_task()
        barrier = threading.Barrier(2)
        results = []

        def worker(w):
            barrier.wait()
            results.append(self.eng.resume(self.tid, lambda ctx: {"output": "ok"}, worker_id=w))

        threads = [threading.Thread(target=worker, args=(f"w{i}",)) for i in range(2)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(sum(1 for r in results if r.status == "done"), 1)
        self.assertEqual(self.eng.status(self.tid)["status"], "done")


class TestHeartbeat(BaseCase):
    def test_heartbeat_refreshes_lease(self):
        """心跳刷新 updated_at，使超时任务重新进入 lease 内。"""
        self.eng.create(spec(self.tid, 3))
        self.eng.store.claim(self.tid, "w1")
        self.age_task(seconds=120)
        conn = self.eng.store._connect()
        try:
            with conn.cursor() as cur:
                cur.execute("SELECT updated_at FROM task_runs WHERE task_id=%s", (self.tid,))
                old = cur.fetchone()[0]
        finally:
            conn.close()
        self.assertTrue(self.eng.heartbeat(self.tid))
        conn = self.eng.store._connect()
        try:
            with conn.cursor() as cur:
                cur.execute("SELECT updated_at FROM task_runs WHERE task_id=%s", (self.tid,))
                new = cur.fetchone()[0]
        finally:
            conn.close()
        self.assertGreater(new, old)


if __name__ == "__main__":
    unittest.main()
