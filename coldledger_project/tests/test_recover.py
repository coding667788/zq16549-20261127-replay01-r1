"""recover 规划、约束与可恢复执行测试。"""

import os
import tempfile
import unittest

from coldledger import fixtures
from coldledger.recover import (
    MAX_ACTIONS,
    apply_plan,
    build_candidates,
    build_plan,
    resume_run,
)
from coldledger.storage import (
    ST_COMMITTED,
    ST_SEALED,
    Ledger,
)


class RecoverPlanTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="cl_rec_")
        self.db = os.path.join(self.tmp, "ledger.sqlite3")
        self.info = fixtures.build_sample_ledger(self.db)
        self.ledger = Ledger(self.db)
        # 先清掉悬挂 prepared，模拟新进程恢复扫描之后
        self.ledger.recovery_scan()

    def tearDown(self):
        self.ledger.close()

    def test_plan_feasible_and_cost_ordering(self):
        plan = build_plan(self.ledger)
        self.assertTrue(plan["feasible"])
        # 样本台账剩一个 committed 未发布（源未撤销、无回执），
        # 最优应为代价更低的 seal(2) 而非 republish(4)
        self.assertEqual(plan["total_cost"], 2)
        self.assertEqual(plan["action_count"], 1)
        self.assertEqual(plan["actions"][0]["type"], "seal_committed")

    def test_republish_when_no_receipt_and_source_active(self):
        # 单独构造：只有一个 committed 写、源有效、无回执
        db2 = os.path.join(self.tmp, "one.sqlite3")
        led = Ledger(db2)
        led.register_policy(
            "pol_std", fixtures.synthetic_policy("std", 2)["policy_obj"]
        )
        led.register_approver(
            "ap_01", fixtures.synthetic_approver(1)["display_name"]
        )
        s = fixtures.synthetic_source(9)
        led.register_source(
            s["source_id"], s["version"], s["content_sha256"]
        )
        p = led.prepare(
            s["source_id"], "pa", 1, "ap_01", "pol_std",
            fixtures.digest_body_for(s["source_id"], "pa", 1),
        )
        led.commit(p["write_id"])
        candidates = build_candidates(led)
        types = {a["type"] for grp in candidates for a in grp}
        self.assertIn("republish", types)
        self.assertIn("seal_committed", types)
        plan = build_plan(led)
        # 最低代价仍是 seal
        self.assertEqual(plan["actions"][0]["type"], "seal_committed")
        led.close()

    def test_revoked_source_cannot_republish(self):
        db3 = os.path.join(self.tmp, "rev.sqlite3")
        led = Ledger(db3)
        led.register_policy(
            "pol_std", fixtures.synthetic_policy("std", 2)["policy_obj"]
        )
        led.register_approver(
            "ap_01", fixtures.synthetic_approver(1)["display_name"]
        )
        s = fixtures.synthetic_source(10)
        led.register_source(
            s["source_id"], s["version"], s["content_sha256"]
        )
        p = led.prepare(
            s["source_id"], "pa", 1, "ap_01", "pol_std",
            fixtures.digest_body_for(s["source_id"], "pa", 1),
        )
        led.commit(p["write_id"])
        led.revoke_source(s["source_id"], "撤销后禁止补发")
        # 撤销已在同一原子事务把 committed 写封存，恢复侧不再有候选；
        # 关键是 republish 绝不能出现在候选集合里
        candidates = build_candidates(led)
        types = {a["type"] for grp in candidates for a in grp}
        self.assertNotIn("republish", types)
        plan = build_plan(led)
        self.assertTrue(plan["feasible"])
        self.assertEqual(plan["actions"], [])
        self.assertEqual(led.get_write(p["write_id"])["state"], ST_SEALED)
        led.close()

    def test_apply_plan_resumable_and_digest_readable(self):
        plan = build_plan(self.ledger)
        result = apply_plan(self.ledger, plan)
        self.assertFalse(result["crashed"])
        target = plan["actions"][0]["target_write_id"]
        self.assertEqual(
            self.ledger.get_write(target)["state"], ST_SEALED
        )
        # 强制摘要可读
        dg_id = plan["actions"][0]["digest_id"]
        dg = self.ledger.get_digest(dg_id)
        self.assertEqual(dg["state"], ST_SEALED)
        self.assertIsInstance(dg["digest_body"], dict)

    def test_resume_skips_done_steps(self):
        # 构造两个待修复写，第一步后模拟崩溃
        db4 = os.path.join(self.tmp, "resume.sqlite3")
        led = Ledger(db4)
        led.register_policy(
            "pol_std", fixtures.synthetic_policy("std", 2)["policy_obj"]
        )
        led.register_approver(
            "ap_01", fixtures.synthetic_approver(1)["display_name"]
        )
        writes = []
        for idx in (11, 12):
            s = fixtures.synthetic_source(idx)
            led.register_source(
                s["source_id"], s["version"], s["content_sha256"]
            )
            p = led.prepare(
                s["source_id"], "pa", 1, "ap_01", "pol_std",
                fixtures.digest_body_for(s["source_id"], "pa", 1),
            )
            led.commit(p["write_id"])
            writes.append(p["write_id"])
        plan = build_plan(led)
        self.assertEqual(plan["action_count"], 2)
        crashed = apply_plan(led, plan, crash_after=1)
        self.assertTrue(crashed["crashed"])
        # 第一个已封存，第二个仍 committed
        self.assertEqual(
            led.get_write(writes[0])["state"], ST_SEALED
        )
        self.assertEqual(
            led.get_write(writes[1])["state"], ST_COMMITTED
        )
        # 换“进程”：重开句柄续跑
        led.close()
        led2 = Ledger(db4)
        run_id = crashed["run_id"]
        resumed = resume_run(led2, run_id)
        self.assertEqual(resumed["already_done"], [0])
        self.assertEqual(
            [s["step_no"] for s in resumed["executed_steps"]], [1]
        )
        self.assertEqual(
            led2.get_write(writes[1])["state"], ST_SEALED
        )
        led2.close()

    def test_limit_over_14_is_infeasible(self):
        db5 = os.path.join(self.tmp, "many.sqlite3")
        led = Ledger(db5)
        led.register_policy(
            "pol_std", fixtures.synthetic_policy("std", 2)["policy_obj"]
        )
        led.register_approver(
            "ap_01", fixtures.synthetic_approver(1)["display_name"]
        )
        for idx in range(20, 20 + MAX_ACTIONS + 1):  # 15 个
            s = fixtures.synthetic_source(idx)
            led.register_source(
                s["source_id"], s["version"], s["content_sha256"]
            )
            p = led.prepare(
                s["source_id"], "pa", 1, "ap_01", "pol_std",
                fixtures.digest_body_for(s["source_id"], "pa", 1),
            )
            led.commit(p["write_id"])
        plan = build_plan(led)
        self.assertFalse(plan["feasible"])
        self.assertEqual(plan["action_count"], MAX_ACTIONS + 1)
        led.close()

    def test_deterministic_action_ids(self):
        plan1 = build_plan(self.ledger)
        # 重新打开再规划，ID 应一致（不依赖随机熵）
        self.ledger.close()
        led2 = Ledger(self.db)
        led2.recovery_scan()
        plan2 = build_plan(led2)
        self.assertEqual(
            [a["action_id"] for a in plan1["actions"]],
            [a["action_id"] for a in plan2["actions"]],
        )
        led2.close()
        self.ledger = Ledger(self.db)


if __name__ == "__main__":
    unittest.main()
