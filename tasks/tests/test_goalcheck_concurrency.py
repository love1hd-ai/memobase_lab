# -*- coding: utf-8 -*-
"""T9 测试：目标漂移检测、并发 claim 唯一、memobase 桥接隔离。"""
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


def spec(task_id: str, n: int) -> TaskSpec:
    return TaskSpec(
        task_id=task_id, goal="完成N步",
        steps=[StepSpec(i, f"第{i}步") for i in range(1, n + 1)],
    )


class BaseCase(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.eng = Engine()
        cls.eng.bootstrap()

    def setUp(self):
        self.tid = "test-" + uuid.uuid4().hex[:8]

    def tearDown(self):
        conn = self.eng.store._connect()
        try:
            with conn:
                with conn.cursor() as cur:
                    cur.execute("DELETE FROM task_runs WHERE task_id=%s", (self.tid,))
        finally:
            conn.close()


class TestGoalCheck(BaseCase):
    def test_drift_detected_at_50_and_recorded_in_snapshot(self):
        self.eng.create(spec(self.tid, 60))

        def executor(ctx):
            if ctx["step_no"] == 50:
                return {"output": "扩张范围，无关任务", "drift": True}
            return {"output": "ok"}

        out = self.eng.run(self.tid, executor)
        deviated = [c for c in out.goal_checks if c.get("deviated")]
        self.assertTrue(any(c["at_step"] == 50 for c in deviated))
        state = self.eng.snapshot(self.tid).state
        self.assertTrue(any(
            c.get("deviated") and c.get("at_step") == 50
            for c in state.get("goal_checks", [])
        ))

    def test_no_drift_when_on_track(self):
        self.eng.create(spec(self.tid, 10))
        out = self.eng.run(self.tid, lambda ctx: {"output": "按目标完成"})
        self.assertFalse(any(c.get("deviated") for c in out.goal_checks))


class TestConcurrency(BaseCase):
    def test_only_one_worker_claims(self):
        self.eng.create(spec(self.tid, 5))
        results = []
        barrier = threading.Barrier(2)

        def worker(wid):
            barrier.wait()
            results.append(self.eng.orch.claim(self.tid, wid))

        threads = [threading.Thread(target=worker, args=(f"w{i}",)) for i in range(2)]
        for t in threads: t.start()
        for t in threads: t.join()
        self.assertEqual(results.count(True), 1)
        self.assertEqual(self.eng.status(self.tid)["status"], "running")


class TestBridge(BaseCase):
    def test_remember_only_facts_not_goal(self):
        remembered = []
        self.eng.remember_fn = lambda fact: remembered.append(fact)
        try:
            self.eng.create(spec(self.tid, 3))

            def executor(ctx):
                if ctx["step_no"] == 2:
                    return {"output": "ok", "remember": [
                        {"user_id": "u1", "content": "偏好中文"}
                    ]}
                return {"output": "ok"}

            self.eng.run(self.tid, executor)
            self.assertEqual(len(remembered), 1)
            self.assertEqual(remembered[0]["content"], "偏好中文")
            self.assertNotIn("完成N步", str(remembered))
        finally:
            self.eng.remember_fn = None


if __name__ == "__main__":
    unittest.main()
