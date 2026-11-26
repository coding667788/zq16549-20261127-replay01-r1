"""核心生命周期与三道持久化边界测试。"""

import os
import tempfile
import unittest

from coldledger import fixtures
from coldledger.errors import LedgerError
from coldledger.storage import (
    ST_ABORTED,
    ST_COMMITTED,
    ST_PREPARED,
    ST_PUBLISHED,
    ST_SEALED,
    Ledger,
)
from tests.reference import ReferenceModel, normalize_ledger_snapshot


class LedgerLifecycleTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="cl_test_")
        self.db = os.path.join(self.tmp, "ledger.sqlite3")
        self.ledger = Ledger(self.db)
        self.ledger.register_policy(
            "pol_std", fixtures.synthetic_policy("std", 2)["policy_obj"]
        )
        self.ledger.register_approver(
            "ap_01", fixtures.synthetic_approver(1)["display_name"]
        )
        self.ledger.register_approver(
            "ap_02", fixtures.synthetic_approver(2)["display_name"]
        )

    def tearDown(self):
        self.ledger.close()

    def _src(self, idx):
        s = fixtures.synthetic_source(idx)
        self.ledger.register_source(
            s["source_id"], s["version"], s["content_sha256"]
        )
        return s

    def test_three_boundaries_state_progression(self):
        s = self._src(1)
        p = self.ledger.prepare(
            s["source_id"], "part_a", 1, "ap_01", "pol_std",
            fixtures.digest_body_for(s["source_id"], "part_a", 1),
        )
        self.assertEqual(
            self.ledger.get_write(p["write_id"])["state"], ST_PREPARED
        )
        c = self.ledger.commit(p["write_id"])
        self.assertEqual(c["state"], ST_COMMITTED)
        r = self.ledger.publish(p["write_id"], "通过理由")
        self.assertEqual(r["reason"], "通过理由")
        w = self.ledger.get_write(p["write_id"])
        self.assertEqual(w["state"], ST_PUBLISHED)
        self.assertEqual(w["receipt_id"], r["receipt_id"])
        # 回执 ID 确定性派生
        from coldledger.ids import receipt_id
        self.assertEqual(r["receipt_id"], receipt_id(p["write_id"]))

    def test_cannot_publish_without_commit(self):
        s = self._src(2)
        p = self.ledger.prepare(
            s["source_id"], "part_a", 1, "ap_01", "pol_std",
            fixtures.digest_body_for(s["source_id"], "part_a", 1),
        )
        with self.assertRaises(LedgerError) as ctx:
            self.ledger.publish(p["write_id"], "x")
        self.assertEqual(ctx.exception.code, "BAD_STATE")

    def test_one_public_receipt_per_source(self):
        s = self._src(3)
        p1 = self.ledger.prepare(
            s["source_id"], "part_a", 1, "ap_01", "pol_std",
            fixtures.digest_body_for(s["source_id"], "part_a", 1),
        )
        self.ledger.commit(p1["write_id"])
        self.ledger.publish(p1["write_id"], "第一次")
        p2 = self.ledger.prepare(
            s["source_id"], "part_b", 1, "ap_02", "pol_std",
            fixtures.digest_body_for(s["source_id"], "part_b", 1),
        )
        self.ledger.commit(p2["write_id"])
        with self.assertRaises(LedgerError) as ctx:
            self.ledger.publish(p2["write_id"], "第二次")
        self.assertEqual(ctx.exception.code, "CONFLICT")

    def test_open_binds_version_approver_policy(self):
        s = self._src(4)
        p = self.ledger.prepare(
            s["source_id"], "part_a", 1, "ap_01", "pol_std",
            fixtures.digest_body_for(s["source_id"], "part_a", 1),
        )
        self.ledger.commit(p["write_id"])
        self.ledger.publish(p["write_id"], "理由")
        out = self.ledger.open_digest(
            s["source_id"], p["digest_id"], "ap_02", "pol_std"
        )
        self.assertTrue(out["allowed"])
        self.assertEqual(out["source_version"], 1)
        self.assertEqual(out["approver_id"], "ap_02")
        self.assertIn("policy_digest", out)

    def test_revoke_blocks_unfinished_and_future_open_keeps_receipt(self):
        s = self._src(5)
        # 已发布：回执保留
        p1 = self.ledger.prepare(
            s["source_id"], "part_a", 1, "ap_01", "pol_std",
            fixtures.digest_body_for(s["source_id"], "part_a", 1),
        )
        self.ledger.commit(p1["write_id"])
        rc = self.ledger.publish(p1["write_id"], "撤销前原始理由")
        # 已提交未发布：撤销时封存
        p2 = self.ledger.prepare(
            s["source_id"], "part_b", 1, "ap_02", "pol_std",
            fixtures.digest_body_for(s["source_id"], "part_b", 1),
        )
        self.ledger.commit(p2["write_id"])
        # 仅 prepared：撤销时中止
        p3 = self.ledger.prepare(
            s["source_id"], "part_c", 1, "ap_01", "pol_std",
            fixtures.digest_body_for(s["source_id"], "part_c", 1),
        )
        result = self.ledger.revoke_source(s["source_id"], "密级调整")
        states = {b["write_id"]: b["state"] for b in result["blocked_writes"]}
        self.assertEqual(states[p1["write_id"]], ST_PUBLISHED)
        self.assertEqual(states[p2["write_id"]], ST_SEALED)
        self.assertEqual(states[p3["write_id"]], ST_ABORTED)
        # 旧回执保留原始理由
        kept = self.ledger.get_receipt(rc["receipt_id"])
        self.assertEqual(kept["reason"], "撤销前原始理由")
        self.assertTrue(kept["retained_after_revoke"])
        # 后续打开被阻断并留证
        denied = self.ledger.open_digest(
            s["source_id"], p1["digest_id"], "ap_01", "pol_std"
        )
        self.assertFalse(denied["allowed"])
        # 撤销后不能再 prepare / commit / publish
        with self.assertRaises(LedgerError) as ctx:
            self.ledger.prepare(
                s["source_id"], "part_d", 1, "ap_01", "pol_std", {},
            )
        self.assertEqual(ctx.exception.code, "SOURCE_REVOKED")

    def test_forced_digest_stays_readable_after_revoke(self):
        s = self._src(6)
        p = self.ledger.prepare(
            s["source_id"], "part_a", 1, "ap_01", "pol_std",
            fixtures.digest_body_for(s["source_id"], "part_a", 1),
        )
        self.ledger.commit(p["write_id"])
        self.ledger.revoke_source(s["source_id"], "封存测试")
        dg = self.ledger.get_digest(p["digest_id"])
        self.assertEqual(dg["state"], ST_SEALED)
        self.assertTrue(dg["digest_body"]["synthetic"] in (True,))

    def test_recovery_scan_aborts_only_dangling_prepared(self):
        s = self._src(7)
        p_pre = self.ledger.prepare(
            s["source_id"], "part_a", 1, "ap_01", "pol_std",
            fixtures.digest_body_for(s["source_id"], "part_a", 1),
        )
        p_com = self.ledger.prepare(
            s["source_id"], "part_b", 1, "ap_01", "pol_std",
            fixtures.digest_body_for(s["source_id"], "part_b", 1),
        )
        self.ledger.commit(p_com["write_id"])
        # 模拟新进程：关掉再打开
        self.ledger.close()
        ledger2 = Ledger(self.db)
        scan = ledger2.recovery_scan()
        self.assertEqual(scan["aborted_prepared"], [p_pre["write_id"]])
        self.assertEqual(
            ledger2.get_write(p_pre["write_id"])["state"], ST_ABORTED
        )
        # committed 写保持稳定，不被扫描中止
        self.assertEqual(
            ledger2.get_write(p_com["write_id"])["state"], ST_COMMITTED
        )
        # 幂等：再扫一次没有新中止
        scan2 = ledger2.recovery_scan()
        self.assertEqual(scan2["aborted_prepared"], [])
        ledger2.close()
        self.ledger = Ledger(self.db)

    def test_events_persist_atomic_boundaries(self):
        s = self._src(8)
        p = self.ledger.prepare(
            s["source_id"], "part_a", 1, "ap_01", "pol_std",
            fixtures.digest_body_for(s["source_id"], "part_a", 1),
        )
        self.ledger.commit(p["write_id"])
        self.ledger.publish(p["write_id"], "x")
        boundaries = [
            (e["event_type"], e["boundary"])
            for e in self.ledger.list_events()
        ]
        self.assertIn(("write.prepared", "prepare"), boundaries)
        self.assertIn(("write.committed", "commit"), boundaries)
        self.assertIn(("write.published", "publish"), boundaries)
        seqs = [e["seq"] for e in self.ledger.list_events()]
        self.assertEqual(seqs, sorted(seqs))


class ReferenceMatchTest(unittest.TestCase):
    """短交错序列：真实台账与纯 Python 参考模型逐状态比对。"""

    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="cl_ref_")
        self.db = os.path.join(self.tmp, "ledger.sqlite3")
        self.ledger = Ledger(self.db)
        self.ledger.register_policy(
            "pol_std", fixtures.synthetic_policy("std", 2)["policy_obj"]
        )
        self.ledger.register_approver(
            "ap_01", fixtures.synthetic_approver(1)["display_name"]
        )
        self.ref = ReferenceModel()

    def tearDown(self):
        self.ledger.close()

    def _assert_match(self):
        actual = normalize_ledger_snapshot(self.ledger.snapshot())
        expected = self.ref.snapshot()
        # 回执 ID 两侧生成方式不同，单独按集合结构比对
        self.assertEqual(
            [(r["source_id"], r["partition"], r["retained_after_revoke"])
             for r in actual["receipts"]],
            [(r["source_id"], r["partition"], r["retained_after_revoke"])
             for r in expected["receipts"]],
        )
        self.assertEqual(actual["sources"], expected["sources"])
        self.assertEqual(
            [(w["digest_id"], w["state"], w["source_id"],
              w["partition"], w["receipt_id"] is not None)
             for w in actual["writes"]],
            [(w["digest_id"], w["state"], w["source_id"],
              w["partition"], w["receipt_id"] is not None)
             for w in expected["writes"]],
        )
        self.assertEqual(
            sorted(actual["opens"], key=lambda o: o["digest_id"]),
            sorted(expected["opens"], key=lambda o: o["digest_id"]),
        )

    def test_interleaved_sequence_matches_reference(self):
        s1, s2 = fixtures.synthetic_source(1), fixtures.synthetic_source(2)
        for s in (s1, s2):
            self.ledger.register_source(
                s["source_id"], s["version"], s["content_sha256"]
            )
            self.ref.register_source(s["source_id"], s["version"])
        self._assert_match()

        # 交错：src1 prepare -> src2 prepare -> src1 commit ...
        dg1a = self.ledger.prepare(
            s1["source_id"], "pa", 1, "ap_01", "pol_std",
            fixtures.digest_body_for(s1["source_id"], "pa", 1),
        )["digest_id"]
        self.ref.prepare(s1["source_id"], "pa", 1)
        self._assert_match()

        dg2a = self.ledger.prepare(
            s2["source_id"], "pa", 1, "ap_01", "pol_std",
            fixtures.digest_body_for(s2["source_id"], "pa", 1),
        )["digest_id"]
        self.ref.prepare(s2["source_id"], "pa", 1)
        self._assert_match()

        self.ledger.commit(
            self.ledger._get_row("writes", {"digest_id": dg1a})[
                "write_id"
            ]
        )
        self.ref.commit(dg1a)
        self._assert_match()

        self.ledger.publish(
            self.ledger._get_row("writes", {"digest_id": dg1a})[
                "write_id"
            ],
            "r1",
        )
        self.ref.publish(dg1a)
        self._assert_match()

        # 撤销 src2：其 prepared 被中止
        self.ledger.revoke_source(s2["source_id"], "ref 测试撤销")
        self.ref.revoke(s2["source_id"])
        self._assert_match()

        # 撤销后打开 src2 被拒；正常打开 src1
        denied = self.ledger.open_digest(
            s2["source_id"], dg2a, "ap_01", "pol_std"
        )
        self.ref.open(s2["source_id"], dg2a, False)
        self.assertFalse(denied["allowed"])
        granted = self.ledger.open_digest(
            s1["source_id"], dg1a, "ap_01", "pol_std"
        )
        self.ref.open(s1["source_id"], dg1a, True)
        self.assertTrue(granted["allowed"])
        self._assert_match()


if __name__ == "__main__":
    unittest.main()
