# -*- coding: utf-8 -*-
"""T9 测试：中断续跑、快照顺序、failed→retry、goal_hash 篡改告警。"""
from __future__ import annotations

import sys
import unittest
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from enginee import Engine, GoalTamperedError, StepSpec, TaskSpec  # noqa: E402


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
        self.tid = "test-" + uuid.uuid4().hex[:8]

    def tearDown(self):
        conn = self.eng.store._connect()
        try:
            with conn:
                with conn.cursor() as cur:
                    cur.execute("DELETE FROM task_runs WHERE task_id=%s", (self.tid,))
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


class TestCheckpointResume(BaseCase):
    def test_checkpoint_order_step_result_then_snapshot_then_cursor(self):
        """每完成一步：step.result、snapshot、current_step 三者都落库且一致。"""
        self.eng.create(spec(self.tid, 5))
        self.eng.run(self.tid, lambda ctx: {"output": f"o{ctx['step_no']}"})
        st = self.eng.status(self.tid)
        self.assertEqual(st["status"], "done")
        self.assertEqual(st["current_step"], 5)
        self.assertEqual(len(st["done_steps"]), 5)
        snap = self.eng.snapshot(self.tid)
        self.assertIsNotNone(snap)
        self.assertEqual(snap.step_no, 5)
        self.assertEqual(snap.snap_no, 5)
        self.assertEqual(snap.state["progress"]["current_step"], 5)
        # 每步都有结果
        for step in self.eng.steps(self.tid):
            self.assertIsNotNone(step.result)
            self.assertIn("output", step.result)

    def test_resume_from_41_skips_first_40(self):
        """第40步完成后中断（pause_after），resume 从第41步续跑，前40步不重跑。"""
        self.eng.create(spec(self.tid, 100))
        seen = []

        def executor(ctx):
            n = ctx["step_no"]
            seen.append(n)
            return {"output": n, "pause_after": n == 40}

        first = self.eng.run(self.tid, executor)
        self.assertEqual(first.status, "paused")
        self.assertEqual(self.eng.status(self.tid)["current_step"], 40)
        seen.clear()
        second = self.eng.resume(self.tid, executor)
        self.assertEqual(second.status, "done")
        self.assertEqual(second.steps_skipped, list(range(1, 41)))
        self.assertEqual(second.steps_done, list(range(41, 101)))
        self.assertNotIn(40, seen)

    def test_failed_retry_keeps_done_steps(self):
        """第70步失败 -> retry 从70重来，1-69 保留。"""
        self.eng.create(spec(self.tid, 100))
        state = {"failed": False}

        def executor(ctx):
            n = ctx["step_no"]
            if n == 70 and not state["failed"]:
                state["failed"] = True
                raise RuntimeError("boom")
            return {"output": n}

        first = self.eng.run(self.tid, executor)
        self.assertEqual(first.status, "failed")
        self.assertEqual(len(self.eng.status(self.tid)["done_steps"]), 69)
        second = self.eng.retry(self.tid, executor)
        self.assertEqual(second.status, "done")
        self.assertEqual(second.steps_done[0], 70)

    def test_goal_hash_tamper_raises(self):
        """篡改 goal 后 resume 抛 GoalTamperedError。"""
        self.eng.create(spec(self.tid, 10))
        self.eng.run(self.tid, lambda ctx: {"output": "ok"})
        self.sql("UPDATE task_runs SET goal=%s WHERE task_id=%s", ("篡改", self.tid))
        with self.assertRaises(GoalTamperedError):
            self.eng.resume(self.tid, lambda ctx: {"output": "ok"})


if __name__ == "__main__":
    unittest.main()
