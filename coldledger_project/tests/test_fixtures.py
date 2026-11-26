"""合成夹具落盘与确定性测试。"""

import json
import os
import tempfile
import unittest

from coldledger import fixtures
from coldledger.ids import digest_id, sha256_hex
from coldledger.storage import Ledger


class FixtureTest(unittest.TestCase):
    def test_fixture_files_written_utf8(self):
        tmp = tempfile.mkdtemp(prefix="cl_fix_")
        written = fixtures.write_fixture_files(tmp)
        for path in written:
            self.assertTrue(os.path.exists(path))
            with open(path, "rb") as fh:
                raw = fh.read()
            # UTF-8 可解码且 JSON 合法
            json.loads(raw.decode("utf-8"))
        manifest = os.path.join(tmp, "fixtures_manifest.json")
        with open(manifest, encoding="utf-8") as fh:
            meta = json.load(fh)
        self.assertIn("safe", meta["cases"])
        self.assertIn(
            "crash_after_prepare", meta["crash_scenarios"]
        )
        # 落盘文件名带 case_ 前缀
        self.assertTrue(
            os.path.exists(os.path.join(tmp, "case_safe.json"))
        )

    def test_synthetic_data_deterministic(self):
        s1 = fixtures.synthetic_source(7)
        s2 = fixtures.synthetic_source(7)
        self.assertEqual(s1["content_sha256"], s2["content_sha256"])
        self.assertEqual(
            s1["content_sha256"], sha256_hex(s1["content"])
        )
        dg1 = digest_id("src_1", "pa", 1)
        dg2 = digest_id("src_1", "pa", 1)
        self.assertEqual(dg1, dg2)
        self.assertNotEqual(
            digest_id("src_1", "pa", 1),
            digest_id("src_1", "pb", 1),
        )

    def test_sample_ledger_structure(self):
        tmp = tempfile.mkdtemp(prefix="cl_sample_")
        db = os.path.join(tmp, "sample.sqlite3")
        info = fixtures.build_sample_ledger(db)
        led = Ledger(db)
        counts = led.status()["counts"]
        self.assertEqual(counts["sources"], 3)
        self.assertEqual(counts["revoked_sources"], 1)
        self.assertEqual(counts["receipts"], 2)
        self.assertEqual(counts["writes"]["prepared"], 1)
        self.assertEqual(counts["writes"]["committed"], 1)
        self.assertEqual(counts["writes"]["published"], 2)
        # 导出的 CASE LOG 全部带确认
        case = led.export_case_log()
        self.assertTrue(case["entries"])
        self.assertTrue(all("ack" in e for e in case["entries"]))
        led.close()
        # 重新构建结果路径稳定（确定性 ID）
        info2 = fixtures.build_sample_ledger(db)
        self.assertEqual(
            info["ids"]["digest_published"],
            info2["ids"]["digest_published"],
        )


if __name__ == "__main__":
    unittest.main()
