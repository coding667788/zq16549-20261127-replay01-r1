"""真实子进程崩溃与换进程恢复测试。

关键要求：在可控持久点真正退出子进程（os._exit），
随后由一个全新的 Python 进程打开同一 SQLite 文件恢复。
本测试通过 subprocess 启动 `python -I run.py crash-run ...`，
断言退出码、崩溃后磁盘状态、恢复扫描与续跑结果。
"""

import json
import os
import subprocess
import sys
import tempfile
import unittest

from coldledger import fixtures
from coldledger.storage import (
    ST_PUBLISHED,
    ST_SEALED,
    Ledger,
)

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RUNNER = os.path.join(PROJECT_ROOT, "run.py")


def _run_cli(args, expect_code=0):
    proc = subprocess.run(
        [sys.executable, "-I", RUNNER, *args],
        cwd=PROJECT_ROOT,
        capture_output=True,
        text=True,
        encoding="utf-8",
    )
    if proc.returncode != expect_code:
        raise AssertionError(
            f"CLI 退出码 {proc.returncode} != {expect_code}\n"
            f"stdout={proc.stdout}\nstderr={proc.stderr}"
        )
    out = proc.stdout.strip()
    return json.loads(out) if out else {}


class SubprocessCrashTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="cl_subproc_")

    def _req(self, name, payload):
        path = os.path.join(self.tmp, f"{name}.json")
        with open(path, "w", encoding="utf-8") as fh:
            json.dump(payload, fh, ensure_ascii=False)
        return path

    def _crash_run(self, scenario, db_name):
        db = os.path.join(self.tmp, db_name)
        req = self._req(scenario, {"scenario": scenario})
        proc = subprocess.run(
            [sys.executable, "-I", RUNNER, "crash-run",
             "--db", db, "--input", req],
            cwd=PROJECT_ROOT,
            capture_output=True,
            text=True,
            encoding="utf-8",
        )
        self.assertEqual(proc.returncode, fixtures.CRASH_EXIT_CODE)
        return db

    def test_crash_after_prepare_new_process_aborts(self):
        db = self._crash_run("crash_after_prepare", "c1.sqlite3")
        # 全新进程打开：prepare 边界已落盘，状态为 prepared
        led = Ledger(db)
        counts = led.status()["counts"]["writes"]
        self.assertEqual(counts["prepared"], 1)
        led.close()

        led = Ledger(db)
        scan = led.recovery_scan()
        self.assertEqual(len(scan["aborted_prepared"]), 1)
        self.assertEqual(
            led.status()["counts"]["writes"]["prepared"], 0
        )
        self.assertEqual(
            led.status()["counts"]["writes"]["aborted"], 1
        )
        # 旧有效阶段稳定读仍可用（此场景暂无回执，列表为空但不报错）
        self.assertIsInstance(led.list_readable(), list)
        led.close()

    def test_crash_after_commit_keeps_committed_stable(self):
        db = self._crash_run("crash_after_commit", "c2.sqlite3")
        led = Ledger(db)
        led.recovery_scan()
        # committed 写不被恢复扫描中止，保持稳定
        self.assertEqual(
            led.status()["counts"]["writes"]["committed"], 1
        )
        plan = led.build_plan if hasattr(led, "build_plan") else None
        from coldledger.recover import build_plan
        p = build_plan(led)
        self.assertTrue(p["feasible"])
        self.assertEqual(p["actions"][0]["type"], "seal_committed")
        led.close()

    def test_crash_during_recovery_resume_in_new_process(self):
        db = self._crash_run(
            "crash_during_recovery", "c3.sqlite3"
        )
        led = Ledger(db)
        # 崩溃发生在恢复第 1 步后：run 仍登记为 running
        run_row = led._conn.execute(
            "SELECT run_id, next_step, status FROM recovery_runs"
        ).fetchone()
        self.assertIsNotNone(run_row)
        run_id = run_row["run_id"]
        self.assertEqual(run_row["next_step"], 1)
        led.close()

        # 全新进程续跑
        req = self._req("resume", {"run_id": run_id})
        out = _run_cli(
            ["recover-resume", "--db", db, "--input", req]
        )
        self.assertTrue(out["ok"])
        self.assertEqual(out["resume"]["already_done"], [0])
        self.assertEqual(
            [s["step_no"] for s in out["resume"]["executed_steps"]],
            [1],
        )
        led = Ledger(db)
        counts = led.status()["counts"]["writes"]
        self.assertEqual(counts["committed"], 0)
        self.assertEqual(counts["sealed"] + counts["aborted"], 2)
        led.close()

    def test_recovering_flag_blocks_mutation_allows_stable_read(self):
        db = self._crash_run("crash_after_prepare", "c4.sqlite3")
        led = Ledger(db)
        # 手动置位 recovering=1，模拟崩溃发生在恢复扫描事务中间
        with led._tx() as conn:
            led._set_meta(conn, "recovering", "1")
        led.close()

        led = Ledger(db)
        self.assertTrue(led.is_recovering())
        # 稳定读不报错
        _ = led.list_readable()
        # 变更类操作被明确拒绝为 RECOVERING
        from coldledger.errors import LedgerError
        s = fixtures.synthetic_source(99)
        with self.assertRaises(LedgerError) as ctx:
            led.register_source(
                s["source_id"], s["version"], s["content_sha256"]
            )
        self.assertEqual(ctx.exception.code, "RECOVERING")
        # 完成扫描后恢复正常
        led.recovery_scan()
        self.assertFalse(led.is_recovering())
        led.register_source(
            s["source_id"], s["version"], s["content_sha256"]
        )
        led.close()


class SharedSourceOrderingTest(unittest.TestCase):
    """共享源撤销 与 另一摘要已提交未发回执 的次序（重点场景）。"""

    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="cl_shared_")
        self.db = os.path.join(self.tmp, "shared.sqlite3")

    def test_shared_source_revoke_ordering_in_process(self):
        from coldledger.scenario import run_shared_source_scenario

        led = Ledger(self.db)
        trace = run_shared_source_scenario(led)
        ops = [t["op"] for t in trace]
        self.assertEqual(
            ops,
            ["register", "prepare", "commit", "publish",
             "prepare", "commit", "revoke", "open_denied"],
        )
        revoke = next(t for t in trace if t["op"] == "revoke")
        # 同一撤销事务：已发布保持 published，committed 无回执被封存
        blocked = {b["state"] for b in revoke["blocked"]}
        self.assertIn(ST_PUBLISHED, blocked)
        self.assertIn(ST_SEALED, blocked)
        # 撤销前回执保留
        self.assertEqual(len(revoke["retained"]), 1)
        rc_id = revoke["retained"][0]
        rc = led.get_receipt(rc_id)
        self.assertEqual(rc["reason"], "alpha 分区原始通过理由")
        self.assertTrue(rc["retained_after_revoke"])
        # 撤销后打开被阻断
        self.assertEqual(trace[-1]["op"], "open_denied")
        last_open = led._conn.execute(
            "SELECT allowed FROM opens ORDER BY event_seq DESC LIMIT 1"
        ).fetchone()
        self.assertEqual(last_open["allowed"], 0)
        # 两个分区摘要都仍可读（强制摘要可读）
        digests = led._conn.execute(
            "SELECT digest_id, state FROM writes"
        ).fetchall()
        states = {r["state"] for r in digests}
        self.assertTrue({ST_PUBLISHED, ST_SEALED}.issubset(states))
        led.close()

    def test_shared_scenario_via_cli_subprocess(self):
        out = _run_cli(
            ["shared-scenario", "--db", self.db]
        )
        self.assertTrue(out["ok"])
        snap = out["snapshot"]
        # 源已撤销
        self.assertTrue(snap["sources"][0]["revoked"])
        # 一张回执且标记保留
        self.assertEqual(len(snap["receipts"]), 1)
        self.assertTrue(
            snap["receipts"][0]["retained_after_revoke"]
        )
        write_states = sorted(w["state"] for w in snap["writes"])
        self.assertEqual(write_states, [ST_PUBLISHED, ST_SEALED])
        # 撤销后打开被拒绝
        self.assertEqual(snap["opens"][0]["allowed"], 0)


if __name__ == "__main__":
    unittest.main()
