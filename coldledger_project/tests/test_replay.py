"""replay CASE LOG 三档判定与首次不安全前缀测试。"""

import os
import tempfile
import unittest

from coldledger import fixtures
from coldledger.replay import (
    V_SAFE,
    V_UNCONFIRMABLE,
    V_VIOLATION,
    replay_case,
)
from coldledger.storage import Ledger


class ReplayFixtureTest(unittest.TestCase):
    def setUp(self):
        self.cases = fixtures.build_case_logs()

    def test_safe_case(self):
        res = replay_case(self.cases["safe"])
        self.assertEqual(res["overall_verdict"], V_SAFE)
        self.assertIsNone(res["first_unsafe_prefix"])
        self.assertTrue(
            all(p["verdict"] == V_SAFE for p in res["prefixes"])
        )

    def test_unconfirmable_case(self):
        res = replay_case(self.cases["unconfirmable"])
        self.assertEqual(res["overall_verdict"], V_UNCONFIRMABLE)
        fup = res["first_unsafe_prefix"]
        self.assertEqual(fup["prefix_length"], 1)
        self.assertEqual(fup["verdict"], V_UNCONFIRMABLE)
        self.assertTrue(
            res["final_state"]["unresolved_missing"]
        )

    def test_missing_acks_resolved_by_later_boundary(self):
        res = replay_case(self.cases["resolved_missing"])
        # 逐前缀：先不可确认，publish 后补齐
        self.assertEqual(
            [p["verdict"] for p in res["prefixes"]],
            [V_SAFE, V_UNCONFIRMABLE, V_UNCONFIRMABLE, V_SAFE],
        )
        self.assertEqual(res["overall_verdict"], V_SAFE)
        self.assertFalse(res["final_state"]["unresolved_missing"])
        self.assertEqual(
            res["prefixes"][-1].get("resolved_missing_acks"), [1, 2]
        )

    def test_double_publish_violation(self):
        res = replay_case(
            self.cases["violation_double_publish"]
        )
        self.assertEqual(res["overall_verdict"], V_VIOLATION)
        fup = res["first_unsafe_prefix"]
        self.assertEqual(fup["prefix_length"], 7)
        self.assertEqual(
            fup["evidence"]["violation_code"], "double_publish"
        )

    def test_open_after_revoke_violation(self):
        res = replay_case(
            self.cases["violation_open_after_revoke"]
        )
        self.assertEqual(res["overall_verdict"], V_VIOLATION)
        fup = res["first_unsafe_prefix"]
        self.assertEqual(
            fup["evidence"]["violation_code"], "open_after_revoke"
        )

    def test_enforced_denial_after_revoke_is_safe(self):
        case = self.cases["violation_open_after_revoke"]
        fixed = {
            "case_id": "enforced_denial",
            "entries": [
                dict(e) if e["op"] != "open" else
                {**e, "allowed": False, "reason": "enforced_denial"}
                for e in case["entries"]
            ],
        }
        res = replay_case(fixed)
        self.assertEqual(res["overall_verdict"], V_SAFE)
        self.assertTrue(res["prefixes"][-1]["evidence"]["enforced_denial"])

    def test_publish_without_commit_is_violation(self):
        case = {
            "case_id": "no_commit",
            "entries": [
                {"seq": 1, "op": "register_source", "ack": "source",
                 "source_id": "s", "version": 1, "content_sha256": "x"},
                {"seq": 2, "op": "publish", "ack": "publish",
                 "write_id": "ghost", "source_id": "s",
                 "receipt_id": "r", "digest_id": "d"},
            ],
        }
        res = replay_case(case)
        self.assertEqual(res["overall_verdict"], V_VIOLATION)
        self.assertEqual(
            res["first_unsafe_prefix"]["evidence"]["violation_code"],
            "publish_without_commit",
        )


class ReplayLedgerCrossCheckTest(unittest.TestCase):
    """与真实 SQLite 台账交叉核验：稳定证据必须对得上。"""

    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="cl_xcheck_")
        self.db = os.path.join(self.tmp, "ledger.sqlite3")
        self.info = fixtures.build_sample_ledger(self.db)
        self.ledger = Ledger(self.db)
        self.case = self.ledger.export_case_log()

    def tearDown(self):
        self.ledger.close()

    def test_exported_log_matches_ledger(self):
        res = replay_case(self.case, ledger=self.ledger)
        self.assertEqual(res["overall_verdict"], V_SAFE)

    def test_tampered_ack_detected_as_mismatch(self):
        tampered = {
            "case_id": "tampered",
            "entries": [dict(e) for e in self.case["entries"]],
        }
        # 把一条 publish 的 receipt_id 改成不存在的值
        for e in tampered["entries"]:
            if e["op"] == "publish":
                e["receipt_id"] = "rc_forged_0000"
                break
        res = replay_case(tampered, ledger=self.ledger)
        self.assertEqual(res["overall_verdict"], V_VIOLATION)
        self.assertEqual(
            res["first_unsafe_prefix"]["evidence"]["violation_code"],
            "ledger_mismatch",
        )

    def test_stable_evidence_contains_event_seq(self):
        res = replay_case(self.case, ledger=self.ledger)
        for p in res["prefixes"]:
            # 来自导出日志的条目都带 event_seq 稳定证据
            self.assertIn("entry_seq", p["evidence"])

    def test_multiple_opens_grant_then_deny_all_match(self):
        # 样本台账里 src_002 先发布后撤销，存在放行与拒绝两类打开，
        # 导出日志与台账交叉核验必须逐行对齐、整体判 safe
        opens = [
            e for e in self.case["entries"] if e["op"] == "open"
        ]
        self.assertGreaterEqual(len(opens), 2)
        allowed_flags = {bool(e["allowed"]) for e in opens}
        self.assertEqual(allowed_flags, {True, False})
        res = replay_case(self.case, ledger=self.ledger)
        self.assertEqual(res["overall_verdict"], V_SAFE)


if __name__ == "__main__":
    unittest.main()
