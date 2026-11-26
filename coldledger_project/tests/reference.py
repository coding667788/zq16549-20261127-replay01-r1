"""逐状态参考模型。

独立于 storage.py，用纯 Python 字典重放同一组短交错操作，
只保留可比较的确定性状态（剔除时间戳与随机 ID）。
test_reference_match 在每个操作后比对真实 Ledger 快照与参考状态。
"""

from coldledger import ids
from coldledger.storage import (
    ST_ABORTED,
    ST_COMMITTED,
    ST_PREPARED,
    ST_PUBLISHED,
    ST_SEALED,
)


class ReferenceModel:
    """与 Ledger 操作序列一一对应的内存参考实现。"""

    def __init__(self):
        self.sources = {}          # sid -> {version, revoked}
        self.writes = {}           # digest_id -> {state, sid, partition}
        self.receipts = {}         # receipt_id -> {sid, partition, retained}
        self.opens = []            # [{sid, digest_id, allowed}]
        self.recovering = False
        self._last_digest = None

    def register_source(self, sid, version):
        self.sources[sid] = {"version": version, "revoked": False}

    def prepare(self, sid, partition, round_no):
        dg = ids.digest_id(sid, partition, round_no)
        self.writes[dg] = {
            "state": ST_PREPARED, "sid": sid, "partition": partition
        }
        self._last_digest = dg
        return dg

    def commit(self, dg=None):
        dg = dg or self._last_digest
        assert self.writes[dg]["state"] == ST_PREPARED
        self.writes[dg]["state"] = ST_COMMITTED

    def publish(self, dg=None, reason="r"):
        dg = dg or self._last_digest
        sid = self.writes[dg]["sid"]
        assert self.writes[dg]["state"] == ST_COMMITTED
        rc = ids.receipt_id("wr-ref-" + dg)
        self.receipts[rc] = {
            "sid": sid,
            "partition": self.writes[dg]["partition"],
            "retained": False,
        }
        self.writes[dg]["state"] = ST_PUBLISHED

    def revoke(self, sid):
        self.sources[sid]["revoked"] = True
        for dg, w in self.writes.items():
            if w["sid"] != sid:
                continue
            if w["state"] == ST_PREPARED:
                w["state"] = ST_ABORTED
            elif w["state"] == ST_COMMITTED:
                w["state"] = ST_SEALED
        for rc in self.receipts.values():
            if rc["sid"] == sid:
                rc["retained"] = True

    def open(self, sid, dg, allowed):
        self.opens.append({"sid": sid, "digest_id": dg,
                           "allowed": 1 if allowed else 0})

    def recovery_scan_abort(self, digests):
        """参考侧模拟恢复扫描：prepared -> aborted。"""
        for dg in digests:
            if self.writes[dg]["state"] == ST_PREPARED:
                self.writes[dg]["state"] = ST_ABORTED

    def seal(self, dg):
        assert self.writes[dg]["state"] == ST_COMMITTED
        self.writes[dg]["state"] = ST_SEALED

    def snapshot(self):
        return {
            "recovering": self.recovering,
            "sources": [
                {"source_id": sid, "version": v["version"],
                 "revoked": 1 if v["revoked"] else 0}
                for sid, v in sorted(self.sources.items())
            ],
            "writes": [
                {"source_id": w["sid"], "partition": w["partition"],
                 "digest_id": dg, "state": w["state"],
                 "receipt_id": (
                     ids.receipt_id("wr-ref-" + dg)
                     if w["state"] == ST_PUBLISHED else None
                 )}
                for dg, w in sorted(self.writes.items())
            ],
            "receipts": [
                {"receipt_id": rc, "source_id": v["sid"],
                 "partition": v["partition"],
                 "retained_after_revoke": 1 if v["retained"] else 0}
                for rc, v in sorted(self.receipts.items())
            ],
            "opens": [dict(o) for o in self.opens],
        }


def normalize_ledger_snapshot(snap):
    """把 Ledger.snapshot() 归一化到参考模型的可比形状。"""
    return {
        "recovering": snap["recovering"],
        "sources": [
            {"source_id": s["source_id"], "version": s["version"],
             "revoked": 1 if s["revoked"] else 0}
            for s in sorted(snap["sources"], key=lambda x: x["source_id"])
        ],
        "writes": [
            {
                "source_id": w["source_id"],
                "partition": w["partition"],
                "digest_id": w["digest_id"],
                "state": w["state"],
                "receipt_id": w["receipt_id"],
            }
            for w in sorted(snap["writes"], key=lambda x: x["digest_id"])
        ],
        "receipts": [
            {
                "receipt_id": r["receipt_id"],
                "source_id": r["source_id"],
                "partition": r["partition"],
                "retained_after_revoke": (
                    1 if r["retained_after_revoke"] else 0
                ),
            }
            for r in sorted(snap["receipts"],
                            key=lambda x: x["receipt_id"])
        ],
        "opens": [
            {"sid": o["source_id"], "digest_id": o["digest_id"],
             "allowed": 1 if o["allowed"] else 0}
            for o in sorted(snap["opens"],
                            key=lambda x: (x["source_id"],
                                           x["digest_id"]))
        ],
    }
