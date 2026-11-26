"""SQLite 持久化层。

三道持久化边界各自对应一个立即事务（BEGIN IMMEDIATE ... COMMIT）：
  1. prepare  准备摘要（write.prepared）
  2. commit   提交对象（write.committed）
  3. publish  发布回执（write.published + receipts 落盘，同一事务）

进程中断后，只认已 COMMIT 的原子边界：停在 prepared 的写操作会在
新进程的恢复扫描中被原子 abort；已 committed 未 published 的写操作
保持稳定，可由 recover 模块修复。

WAL + synchronous=FULL 保证跨进程崩溃后的持久性；events 表为
仅追加审计日志，与状态变更在同一事务内写入。
"""

import json
import os
import sqlite3
from contextlib import contextmanager

from . import ids
from .errors import (
    CODE_BAD_INPUT,
    CODE_BAD_STATE,
    CODE_CONFLICT,
    CODE_CORRUPT,
    CODE_NOT_FOUND,
    CODE_RECOVERING,
    CODE_REVOKED,
    LedgerError,
)

SCHEMA_VERSION = "1"

# 写操作状态机
ST_PREPARED = "prepared"
ST_COMMITTED = "committed"
ST_PUBLISHED = "published"
ST_SEALED = "sealed"
ST_ABORTED = "aborted"

# 三道边界名，同时写入 events.boundary
BND_SOURCE = "source"
BND_PREPARE = "prepare"
BND_COMMIT = "commit"
BND_PUBLISH = "publish"
BND_REVOKE = "revoke"
BND_RECOVERY = "recovery"
BND_OPEN = "open"

_DDL = [
    """CREATE TABLE IF NOT EXISTS meta (
        k TEXT PRIMARY KEY,
        v TEXT NOT NULL
    )""",
    """CREATE TABLE IF NOT EXISTS sources (
        source_id TEXT PRIMARY KEY,
        version INTEGER NOT NULL,
        content_sha256 TEXT NOT NULL,
        content_ref TEXT,
        registered_at TEXT NOT NULL,
        revoked INTEGER NOT NULL DEFAULT 0,
        revoked_at TEXT,
        revoke_reason TEXT,
        revoke_seq INTEGER
    )""",
    """CREATE TABLE IF NOT EXISTS policies (
        policy_id TEXT PRIMARY KEY,
        policy_json TEXT NOT NULL,
        policy_digest TEXT NOT NULL,
        registered_at TEXT NOT NULL
    )""",
    """CREATE TABLE IF NOT EXISTS approvers (
        approver_id TEXT PRIMARY KEY,
        display_name TEXT NOT NULL,
        registered_at TEXT NOT NULL
    )""",
    """CREATE TABLE IF NOT EXISTS writes (
        write_id TEXT PRIMARY KEY,
        source_id TEXT NOT NULL,
        source_version INTEGER NOT NULL,
        partition TEXT NOT NULL,
        round_no INTEGER NOT NULL,
        digest_id TEXT NOT NULL UNIQUE,
        digest_body TEXT NOT NULL,
        policy_id TEXT NOT NULL,
        policy_digest TEXT NOT NULL,
        approver_id TEXT NOT NULL,
        state TEXT NOT NULL,
        prepared_at TEXT,
        committed_at TEXT,
        published_at TEXT,
        sealed_at TEXT,
        aborted_at TEXT,
        reason TEXT,
        receipt_id TEXT UNIQUE,
        recovery_run_id TEXT
    )""",
    """CREATE TABLE IF NOT EXISTS receipts (
        receipt_id TEXT PRIMARY KEY,
        write_id TEXT NOT NULL UNIQUE,
        source_id TEXT NOT NULL,
        source_version INTEGER NOT NULL,
        partition TEXT NOT NULL,
        digest_id TEXT NOT NULL,
        approver_id TEXT NOT NULL,
        policy_digest TEXT NOT NULL,
        reason TEXT NOT NULL,
        issued_at TEXT NOT NULL,
        event_seq INTEGER NOT NULL,
        retained_after_revoke INTEGER NOT NULL DEFAULT 0
    )""",
    """CREATE TABLE IF NOT EXISTS opens (
        open_id TEXT PRIMARY KEY,
        source_id TEXT NOT NULL,
        source_version INTEGER NOT NULL,
        digest_id TEXT NOT NULL,
        approver_id TEXT NOT NULL,
        policy_id TEXT NOT NULL,
        policy_digest TEXT NOT NULL,
        allowed INTEGER NOT NULL,
        reason TEXT,
        opened_at TEXT NOT NULL,
        event_seq INTEGER NOT NULL
    )""",
    """CREATE TABLE IF NOT EXISTS events (
        seq INTEGER PRIMARY KEY AUTOINCREMENT,
        event_type TEXT NOT NULL,
        occurred_at TEXT NOT NULL,
        payload_json TEXT NOT NULL,
        boundary TEXT NOT NULL,
        recovery_run_id TEXT
    )""",
    """CREATE TABLE IF NOT EXISTS recovery_runs (
        run_id TEXT PRIMARY KEY,
        started_at TEXT NOT NULL,
        finished_at TEXT,
        status TEXT NOT NULL,
        plan_json TEXT NOT NULL,
        total_cost INTEGER NOT NULL,
        action_count INTEGER NOT NULL,
        crash_after INTEGER,
        next_step INTEGER NOT NULL DEFAULT 0
    )""",
    """CREATE TABLE IF NOT EXISTS recovery_steps (
        step_no INTEGER NOT NULL,
        run_id TEXT NOT NULL,
        action_id TEXT NOT NULL,
        action_type TEXT NOT NULL,
        target_write_id TEXT,
        cost INTEGER NOT NULL,
        state TEXT NOT NULL,
        done_at TEXT,
        event_seq INTEGER,
        PRIMARY KEY (run_id, step_no)
    )""",
    "CREATE INDEX IF NOT EXISTS idx_writes_source ON writes(source_id)",
    "CREATE INDEX IF NOT EXISTS idx_receipts_source ON receipts(source_id)",
    "CREATE INDEX IF NOT EXISTS idx_events_type ON events(event_type)",
]


class Ledger:
    """coldledger 持久化句柄，一个文件对应一个审阅工位台账。"""

    def __init__(self, path, create=True):
        self.path = path
        if not create and not os.path.exists(path):
            raise LedgerError(
                CODE_NOT_FOUND, f"台账文件不存在: {path}"
            )
        parent = os.path.dirname(os.path.abspath(path))
        os.makedirs(parent, exist_ok=True)
        # isolation_level=None：自动提交模式，事务完全由显式 BEGIN/COMMIT 控制
        self._conn = sqlite3.connect(
            path, isolation_level=None, timeout=30.0
        )
        self._conn.row_factory = sqlite3.Row
        self._configure()
        self._init_schema()

    # ------------------------------------------------------------------
    # 连接与事务
    # ------------------------------------------------------------------
    def _configure(self):
        cur = self._conn.execute("PRAGMA journal_mode=WAL")
        mode = cur.fetchone()[0]
        if mode.lower() != "wal":
            raise LedgerError(
                CODE_CORRUPT, f"无法启用 WAL 模式，实际模式: {mode}"
            )
        self._conn.execute("PRAGMA synchronous=FULL")
        self._conn.execute("PRAGMA foreign_keys=ON")
        self._conn.execute("PRAGMA temp_store=MEMORY")

    def _init_schema(self):
        with self._tx() as conn:
            for stmt in _DDL:
                conn.execute(stmt)
            self._set_meta(conn, "schema_version", SCHEMA_VERSION)
            self._ensure_meta(conn, "recovering", "0")

    def close(self):
        self._conn.close()

    @contextmanager
    def _tx(self):
        conn = self._conn
        conn.execute("BEGIN IMMEDIATE")
        try:
            yield conn
            conn.execute("COMMIT")
        except Exception:
            conn.execute("ROLLBACK")
            raise

    # ------------------------------------------------------------------
    # meta 小工具
    # ------------------------------------------------------------------
    @staticmethod
    def _set_meta(conn, key, value):
        conn.execute(
            "INSERT INTO meta(k, v) VALUES(?, ?) "
            "ON CONFLICT(k) DO UPDATE SET v=excluded.v",
            (key, str(value)),
        )

    @staticmethod
    def _ensure_meta(conn, key, value):
        conn.execute(
            "INSERT OR IGNORE INTO meta(k, v) VALUES(?, ?)", (key, value)
        )

    def get_meta(self, key, default=None):
        row = self._conn.execute(
            "SELECT v FROM meta WHERE k=?", (key,)
        ).fetchone()
        return row["v"] if row else default

    def is_recovering(self):
        return self.get_meta("recovering", "0") == "1"

    def _require_not_recovering(self):
        if self.is_recovering():
            raise LedgerError(
                CODE_RECOVERING,
                "台账处于恢复中，绑定类操作暂时不可用；旧有效阶段的"
                "稳定读（回执/摘要）仍可访问",
            )

    def _append_event(self, conn, event_type, payload, boundary,
                      run_id=None):
        cur = conn.execute(
            "INSERT INTO events(event_type, occurred_at, payload_json, "
            "boundary, recovery_run_id) VALUES(?, ?, ?, ?, ?)",
            (
                event_type,
                ids.now_iso(),
                json.dumps(payload, ensure_ascii=False, sort_keys=True),
                boundary,
                run_id,
            ),
        )
        return cur.lastrowid

    # ------------------------------------------------------------------
    # 实体注册
    # ------------------------------------------------------------------
    def register_source(self, source_id, version, content_sha256,
                        content_ref=None):
        self._require_not_recovering()
        if self._get_row("sources", {"source_id": source_id}) is not None:
            raise LedgerError(
                CODE_CONFLICT, f"源对象已存在: {source_id}"
            )
        with self._tx() as conn:
            conn.execute(
                "INSERT INTO sources(source_id, version, content_sha256, "
                "content_ref, registered_at) VALUES(?, ?, ?, ?, ?)",
                (source_id, int(version), content_sha256, content_ref,
                 ids.now_iso()),
            )
            seq = self._append_event(
                conn,
                "source.registered",
                {
                    "source_id": source_id,
                    "version": int(version),
                    "content_sha256": content_sha256,
                },
                BND_SOURCE,
            )
        return {
            "source_id": source_id,
            "version": int(version),
            "content_sha256": content_sha256,
            "content_ref": content_ref,
            "revoked": False,
            "event_seq": seq,
        }

    def register_policy(self, policy_id, policy_obj):
        self._require_not_recovering()
        if self._get_row("policies", {"policy_id": policy_id}) is not None:
            raise LedgerError(
                CODE_CONFLICT, f"政策已存在: {policy_id}"
            )
        digest = ids.sha256_hex(policy_obj)
        with self._tx() as conn:
            conn.execute(
                "INSERT INTO policies(policy_id, policy_json, "
                "policy_digest, registered_at) VALUES(?, ?, ?, ?)",
                (policy_id, ids.canonical(policy_obj), digest,
                 ids.now_iso()),
            )
            seq = self._append_event(
                conn,
                "policy.registered",
                {"policy_id": policy_id, "policy_digest": digest},
                BND_SOURCE,
            )
        return {
            "policy_id": policy_id,
            "policy_digest": digest,
            "event_seq": seq,
        }

    def register_approver(self, approver_id, display_name):
        self._require_not_recovering()
        if self._get_row("approvers", {"approver_id": approver_id}):
            raise LedgerError(
                CODE_CONFLICT, f"审批人已存在: {approver_id}"
            )
        with self._tx() as conn:
            conn.execute(
                "INSERT INTO approvers(approver_id, display_name, "
                "registered_at) VALUES(?, ?, ?)",
                (approver_id, display_name, ids.now_iso()),
            )
            seq = self._append_event(
                conn,
                "approver.registered",
                {"approver_id": approver_id, "display_name": display_name},
                BND_SOURCE,
            )
        return {"approver_id": approver_id, "event_seq": seq}

    # ------------------------------------------------------------------
    # 三道持久化边界
    # ------------------------------------------------------------------
    def prepare(self, source_id, partition, round_no, approver_id,
                policy_id, digest_body, reason=None):
        """边界 1：准备摘要。"""
        self._require_not_recovering()
        source = self._require_source(source_id)
        if source["revoked"]:
            raise LedgerError(
                CODE_REVOKED,
                f"源对象 {source_id} 已撤销，不能准备新摘要",
                {"revoke_reason": source["revoke_reason"]},
            )
        self._require_approver(approver_id)
        policy = self._require_policy(policy_id)
        round_no = int(round_no)
        dg_id = ids.digest_id(source_id, partition, round_no)
        if self._get_row("writes", {"digest_id": dg_id}) is not None:
            raise LedgerError(
                CODE_CONFLICT,
                f"摘要已存在: {dg_id}",
                {"digest_id": dg_id},
            )
        write_id = ids.new_id("wr")
        with self._tx() as conn:
            conn.execute(
                "INSERT INTO writes(write_id, source_id, source_version, "
                "partition, round_no, digest_id, digest_body, policy_id, "
                "policy_digest, approver_id, state, prepared_at, reason) "
                "VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    write_id, source_id, source["version"], partition,
                    round_no, dg_id, ids.canonical(digest_body), policy_id,
                    policy["policy_digest"], approver_id, ST_PREPARED,
                    ids.now_iso(), reason,
                ),
            )
            seq = self._append_event(
                conn,
                "write.prepared",
                {
                    "write_id": write_id,
                    "digest_id": dg_id,
                    "source_id": source_id,
                    "source_version": source["version"],
                    "partition": partition,
                    "round_no": round_no,
                    "approver_id": approver_id,
                    "policy_id": policy_id,
                    "policy_digest": policy["policy_digest"],
                },
                BND_PREPARE,
            )
        return {
            "write_id": write_id,
            "digest_id": dg_id,
            "state": ST_PREPARED,
            "event_seq": seq,
        }

    def commit(self, write_id):
        """边界 2：提交对象。"""
        self._require_not_recovering()
        write = self._require_write(write_id)
        if write["state"] != ST_PREPARED:
            raise LedgerError(
                CODE_BAD_STATE,
                f"写操作 {write_id} 状态为 {write['state']}，"
                "仅 prepared 可提交",
            )
        source = self._require_source(write["source_id"])
        if source["revoked"]:
            raise LedgerError(
                CODE_REVOKED,
                f"源对象 {source['source_id']} 已撤销，提交被阻断",
            )
        with self._tx() as conn:
            conn.execute(
                "UPDATE writes SET state=?, committed_at=? "
                "WHERE write_id=?",
                (ST_COMMITTED, ids.now_iso(), write_id),
            )
            seq = self._append_event(
                conn,
                "write.committed",
                {
                    "write_id": write_id,
                    "digest_id": write["digest_id"],
                    "source_id": write["source_id"],
                },
                BND_COMMIT,
            )
        return {
            "write_id": write_id,
            "digest_id": write["digest_id"],
            "state": ST_COMMITTED,
            "event_seq": seq,
        }

    def publish(self, write_id, reason, run_id=None):
        """边界 3：发布回执。状态与回执在同一事务落盘。"""
        if run_id is None:
            self._require_not_recovering()
        write = self._require_write(write_id)
        if write["state"] != ST_COMMITTED:
            raise LedgerError(
                CODE_BAD_STATE,
                f"写操作 {write_id} 状态为 {write['state']}，"
                "仅 committed 可发布回执",
            )
        source = self._require_source(write["source_id"])
        if source["revoked"]:
            raise LedgerError(
                CODE_REVOKED,
                f"源对象 {source['source_id']} 已撤销，"
                "未完成发布被阻断",
                {"revoke_reason": source["revoke_reason"]},
            )
        existing = self._conn.execute(
            "SELECT receipt_id FROM receipts WHERE source_id=?",
            (write["source_id"],),
        ).fetchone()
        if existing is not None:
            raise LedgerError(
                CODE_CONFLICT,
                f"源 {write['source_id']} 已存在公开回执 "
                f"{existing['receipt_id']}，同一源只能产生一次公开回执",
            )
        rc_id = ids.receipt_id(write_id)
        with self._tx() as conn:
            seq = self._append_event(
                conn,
                "write.published",
                {
                    "write_id": write_id,
                    "receipt_id": rc_id,
                    "digest_id": write["digest_id"],
                    "source_id": write["source_id"],
                    "source_version": write["source_version"],
                    "partition": write["partition"],
                    "approver_id": write["approver_id"],
                    "policy_digest": write["policy_digest"],
                    "reason": reason,
                    "recovery_run_id": run_id,
                },
                BND_PUBLISH,
                run_id=run_id,
            )
            conn.execute(
                "INSERT INTO receipts(receipt_id, write_id, source_id, "
                "source_version, partition, digest_id, approver_id, "
                "policy_digest, reason, issued_at, event_seq) "
                "VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    rc_id, write_id, write["source_id"],
                    write["source_version"], write["partition"],
                    write["digest_id"], write["approver_id"],
                    write["policy_digest"], reason, ids.now_iso(), seq,
                ),
            )
            conn.execute(
                "UPDATE writes SET state=?, published_at=?, receipt_id=?, "
                "recovery_run_id=COALESCE(?, recovery_run_id) "
                "WHERE write_id=?",
                (ST_PUBLISHED, ids.now_iso(), rc_id, run_id, write_id),
            )
        return self.get_receipt(rc_id)

    # ------------------------------------------------------------------
    # 打开：绑定源对象版本 + 审批人 + 当时政策摘要
    # ------------------------------------------------------------------
    def open_digest(self, source_id, digest_id, approver_id, policy_id):
        self._require_not_recovering()
        source = self._require_source(source_id)
        approver = self._require_approver(approver_id)
        policy = self._require_policy(policy_id)
        write = self._get_row("writes", {"digest_id": digest_id})
        if write is None:
            raise LedgerError(
                CODE_NOT_FOUND, f"摘要不存在: {digest_id}"
            )
        open_id = ids.new_id("op")
        # 撤销阻断后续打开：记录拒绝事件作为稳定证据，但不允许读取
        if source["revoked"]:
            allowed = False
            reason = f"源已撤销: {source['revoke_reason']}"
            event_type = "open.denied"
        else:
            allowed = True
            reason = "granted"
            event_type = "open.granted"
        with self._tx() as conn:
            seq = self._append_event(
                conn,
                event_type,
                {
                    "open_id": open_id,
                    "source_id": source_id,
                    "source_version": source["version"],
                    "digest_id": digest_id,
                    "approver_id": approver_id,
                    "policy_id": policy_id,
                    "policy_digest": policy["policy_digest"],
                    "allowed": allowed,
                    "reason": reason,
                },
                BND_OPEN,
            )
            conn.execute(
                "INSERT INTO opens(open_id, source_id, source_version, "
                "digest_id, approver_id, policy_id, policy_digest, "
                "allowed, reason, opened_at, event_seq) "
                "VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    open_id, source_id, source["version"], digest_id,
                    approver_id, policy_id, policy["policy_digest"],
                    1 if allowed else 0, reason, ids.now_iso(), seq,
                ),
            )
        return {
            "open_id": open_id,
            "allowed": allowed,
            "source_id": source_id,
            "source_version": source["version"],
            "digest_id": digest_id,
            "approver_id": approver_id,
            "policy_id": policy_id,
            "policy_digest": policy["policy_digest"],
            "reason": reason,
            "event_seq": seq,
        }

    # ------------------------------------------------------------------
    # 独立撤销
    # ------------------------------------------------------------------
    def revoke_source(self, source_id, reason):
        """一个原子事务内：阻断未完成发布、阻断后续打开、保留旧回执理由。"""
        self._require_not_recovering()
        source = self._require_source(source_id)
        if source["revoked"]:
            raise LedgerError(
                CODE_BAD_STATE, f"源 {source_id} 已处于撤销状态"
            )
        with self._tx() as conn:
            revoke_seq = self._append_event(
                conn,
                "source.revoked",
                {"source_id": source_id, "reason": reason},
                BND_REVOKE,
            )
            conn.execute(
                "UPDATE sources SET revoked=1, revoked_at=?, "
                "revoke_reason=?, revoke_seq=? WHERE source_id=?",
                (ids.now_iso(), reason, revoke_seq, source_id),
            )
            # prepared -> aborted；committed -> sealed（未完成发布被阻断）
            conn.execute(
                "UPDATE writes SET state=?, aborted_at=?, reason=? "
                "WHERE source_id=? AND state=?",
                (ST_ABORTED, ids.now_iso(),
                 f"源撤销连带中止: {reason}", source_id, ST_PREPARED),
            )
            conn.execute(
                "UPDATE writes SET state=?, sealed_at=?, reason=? "
                "WHERE source_id=? AND state=?",
                (ST_SEALED, ids.now_iso(),
                 f"源撤销连带封存: {reason}", source_id, ST_COMMITTED),
            )
            # 已返回的回执保留原始理由，仅打保留标记
            conn.execute(
                "UPDATE receipts SET retained_after_revoke=1 "
                "WHERE source_id=?",
                (source_id,),
            )
            affected = conn.execute(
                "SELECT write_id, state FROM writes "
                "WHERE source_id=? ORDER BY write_id",
                (source_id,),
            ).fetchall()
            retained = conn.execute(
                "SELECT receipt_id FROM receipts WHERE source_id=? "
                "ORDER BY receipt_id",
                (source_id,),
            ).fetchall()
            conn.execute(
                "UPDATE events SET payload_json=? WHERE seq=?",
                (
                    json.dumps(
                        {
                            "source_id": source_id,
                            "reason": reason,
                            "blocked_writes": [
                                {"write_id": r["write_id"],
                                 "state": r["state"]}
                                for r in affected
                            ],
                            "retained_receipts": [
                                r["receipt_id"] for r in retained
                            ],
                        },
                        ensure_ascii=False,
                        sort_keys=True,
                    ),
                    revoke_seq,
                ),
            )
        return {
            "source_id": source_id,
            "revoke_seq": revoke_seq,
            "blocked_writes": [
                {"write_id": r["write_id"], "state": r["state"]}
                for r in affected
            ],
            "retained_receipts": [r["receipt_id"] for r in retained],
        }

    # ------------------------------------------------------------------
    # 崩溃恢复扫描：只认持久提交原子边界
    # ------------------------------------------------------------------
    def recovery_scan(self):
        """新进程入口：把从未越过 commit 边界的 prepared 写原子中止。

        幂等：可被任意进程重复调用。先在一个事务内置 recovering=1
        并中止悬挂写，再在第二个事务内清除标记；若中途再次崩溃，
        下一个进程会看到 recovering=1 并完成收尾。
        """
        dangling = self._conn.execute(
            "SELECT write_id, digest_id, source_id FROM writes "
            "WHERE state=? ORDER BY write_id",
            (ST_PREPARED,),
        ).fetchall()
        with self._tx() as conn:
            self._set_meta(conn, "recovering", "1")
            for row in dangling:
                conn.execute(
                    "UPDATE writes SET state=?, aborted_at=?, reason=? "
                    "WHERE write_id=? AND state=?",
                    (
                        ST_ABORTED,
                        ids.now_iso(),
                        "恢复扫描：未越过 commit 原子边界，中止",
                        row["write_id"],
                        ST_PREPARED,
                    ),
                )
                self._append_event(
                    conn,
                    "write.aborted",
                    {
                        "write_id": row["write_id"],
                        "digest_id": row["digest_id"],
                        "source_id": row["source_id"],
                        "cause": "recovery_scan_dangling_prepared",
                    },
                    BND_RECOVERY,
                )
            scan_seq = self._append_event(
                conn,
                "recovery.scan",
                {
                    "dangling_prepared": [
                        r["write_id"] for r in dangling
                    ],
                    "recovering": True,
                },
                BND_RECOVERY,
            )
        with self._tx() as conn:
            self._set_meta(conn, "recovering", "0")
            self._set_meta(conn, "last_recovery_at", ids.now_iso())
            self._set_meta(conn, "last_scan_seq", scan_seq)
        return {
            "recovering": False,
            "aborted_prepared": [r["write_id"] for r in dangling],
            "scan_event_seq": scan_seq,
        }

    # ------------------------------------------------------------------
    # 恢复动作（每步一个独立事务，崩溃后可从 next_step 续跑）
    # ------------------------------------------------------------------
    def begin_recovery_run(self, plan, crash_after=None):
        run_id = ids.new_id("run")
        with self._tx() as conn:
            conn.execute(
                "INSERT INTO recovery_runs(run_id, started_at, status, "
                "plan_json, total_cost, action_count, crash_after, "
                "next_step) VALUES(?, ?, ?, ?, ?, ?, ?, 0)",
                (
                    run_id,
                    ids.now_iso(),
                    "running",
                    ids.canonical(plan),
                    int(plan["total_cost"]),
                    len(plan["actions"]),
                    crash_after,
                ),
            )
            for step_no, action in enumerate(plan["actions"]):
                conn.execute(
                    "INSERT INTO recovery_steps(step_no, run_id, "
                    "action_id, action_type, target_write_id, cost, "
                    "state) VALUES(?, ?, ?, ?, ?, ?, 'pending')",
                    (
                        step_no,
                        run_id,
                        action["action_id"],
                        action["type"],
                        action.get("target_write_id"),
                        int(action["cost"]),
                    ),
                )
        return run_id

    def apply_recovery_step(self, run_id, step_no, action):
        """执行单个恢复步骤并在同一事务标记完成，天然可恢复。"""
        with self._tx() as conn:
            row = conn.execute(
                "SELECT state FROM recovery_steps "
                "WHERE run_id=? AND step_no=?",
                (run_id, step_no),
            ).fetchone()
            if row is None:
                raise LedgerError(
                    CODE_NOT_FOUND,
                    f"恢复步骤不存在: {run_id}#{step_no}",
                )
            if row["state"] == "done":
                return {"skipped": True, "step_no": step_no}
            atype = action["type"]
            target = action.get("target_write_id")
            if atype == "abort_prepared":
                seq = self._step_abort(conn, target, run_id)
            elif atype == "seal_committed":
                seq = self._step_seal(conn, target, run_id)
            elif atype == "republish":
                seq = self._step_republish(
                    conn, target, action["reason"], run_id
                )
            elif atype == "annotate_seal":
                seq = self._step_annotate(
                    conn, target, action["note"], run_id
                )
            else:
                raise LedgerError(
                    CODE_BAD_INPUT, f"未知恢复动作类型: {atype}"
                )
            conn.execute(
                "UPDATE recovery_steps SET state='done', done_at=?, "
                "event_seq=? WHERE run_id=? AND step_no=?",
                (ids.now_iso(), seq, run_id, step_no),
            )
            conn.execute(
                "UPDATE recovery_runs SET next_step=? WHERE run_id=?",
                (step_no + 1, run_id),
            )
        return {"skipped": False, "step_no": step_no, "event_seq": seq}

    def _step_abort(self, conn, write_id, run_id):
        write = self._require_write(write_id)
        if write["state"] != ST_PREPARED:
            raise LedgerError(
                CODE_BAD_STATE,
                f"abort_prepared 要求 prepared，实际 {write['state']}",
            )
        conn.execute(
            "UPDATE writes SET state=?, aborted_at=?, reason=?, "
            "recovery_run_id=? WHERE write_id=?",
            (
                ST_ABORTED,
                ids.now_iso(),
                "恢复动作：中止悬挂准备",
                run_id,
                write_id,
            ),
        )
        return self._append_event(
            conn,
            "write.aborted",
            {"write_id": write_id, "cause": "recover_abort_prepared",
             "recovery_run_id": run_id},
            BND_RECOVERY,
            run_id=run_id,
        )

    def _step_seal(self, conn, write_id, run_id):
        write = self._require_write(write_id)
        if write["state"] != ST_COMMITTED:
            raise LedgerError(
                CODE_BAD_STATE,
                f"seal_committed 要求 committed，实际 {write['state']}",
            )
        conn.execute(
            "UPDATE writes SET state=?, sealed_at=?, reason=?, "
            "recovery_run_id=? WHERE write_id=?",
            (
                ST_SEALED,
                ids.now_iso(),
                "恢复动作：封存已提交未发布写",
                run_id,
                write_id,
            ),
        )
        return self._append_event(
            conn,
            "write.sealed",
            {"write_id": write_id, "cause": "recover_seal_committed",
             "recovery_run_id": run_id},
            BND_RECOVERY,
            run_id=run_id,
        )

    def _step_republish(self, conn, write_id, reason, run_id):
        write = self._require_write(write_id)
        if write["state"] != ST_COMMITTED:
            raise LedgerError(
                CODE_BAD_STATE,
                f"republish 要求 committed，实际 {write['state']}",
            )
        dup = conn.execute(
            "SELECT receipt_id FROM receipts WHERE source_id=?",
            (write["source_id"],),
        ).fetchone()
        if dup is not None:
            raise LedgerError(
                CODE_CONFLICT,
                f"源 {write['source_id']} 已有公开回执 {dup['receipt_id']}",
            )
        rc_id = ids.receipt_id(write_id)
        seq = self._append_event(
            conn,
            "write.republished",
            {
                "write_id": write_id,
                "receipt_id": rc_id,
                "source_id": write["source_id"],
                "reason": reason,
                "recovery_run_id": run_id,
            },
            BND_RECOVERY,
            run_id=run_id,
        )
        conn.execute(
            "INSERT INTO receipts(receipt_id, write_id, source_id, "
            "source_version, partition, digest_id, approver_id, "
            "policy_digest, reason, issued_at, event_seq) "
            "VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                rc_id, write_id, write["source_id"],
                write["source_version"], write["partition"],
                write["digest_id"], write["approver_id"],
                write["policy_digest"], reason, ids.now_iso(), seq,
            ),
        )
        conn.execute(
            "UPDATE writes SET state=?, published_at=?, receipt_id=?, "
            "recovery_run_id=? WHERE write_id=?",
            (ST_PUBLISHED, ids.now_iso(), rc_id, run_id, write_id),
        )
        return seq

    def _step_annotate(self, conn, write_id, note, run_id):
        write = self._require_write(write_id)
        if write["state"] != ST_SEALED:
            raise LedgerError(
                CODE_BAD_STATE,
                f"annotate_seal 要求 sealed，实际 {write['state']}",
            )
        conn.execute(
            "UPDATE writes SET reason=?, recovery_run_id=? "
            "WHERE write_id=?",
            (f"恢复补注: {note}", run_id, write_id),
        )
        return self._append_event(
            conn,
            "write.seal_annotated",
            {"write_id": write_id, "note": note,
             "recovery_run_id": run_id},
            BND_RECOVERY,
            run_id=run_id,
        )

    def finish_recovery_run(self, run_id, status="done"):
        with self._tx() as conn:
            conn.execute(
                "UPDATE recovery_runs SET status=?, finished_at=? "
                "WHERE run_id=?",
                (status, ids.now_iso(), run_id),
            )

    # ------------------------------------------------------------------
    # 查询与稳定读（恢复中仍可用）
    # ------------------------------------------------------------------
    def _get_row(self, table, where):
        keys = list(where.keys())
        sql = f"SELECT * FROM {table} WHERE " + " AND ".join(
            f"{k}=?" for k in keys
        )
        return self._conn.execute(
            sql, [where[k] for k in keys]
        ).fetchone()

    def _require_source(self, source_id):
        row = self._get_row("sources", {"source_id": source_id})
        if row is None:
            raise LedgerError(
                CODE_NOT_FOUND, f"源对象不存在: {source_id}"
            )
        return row

    def _require_policy(self, policy_id):
        row = self._get_row("policies", {"policy_id": policy_id})
        if row is None:
            raise LedgerError(
                CODE_NOT_FOUND, f"政策不存在: {policy_id}"
            )
        return row

    def _require_approver(self, approver_id):
        row = self._get_row("approvers", {"approver_id": approver_id})
        if row is None:
            raise LedgerError(
                CODE_NOT_FOUND, f"审批人不存在: {approver_id}"
            )
        return row

    def _require_write(self, write_id):
        row = self._get_row("writes", {"write_id": write_id})
        if row is None:
            raise LedgerError(
                CODE_NOT_FOUND, f"写操作不存在: {write_id}"
            )
        return row

    def get_receipt(self, receipt_id):
        row = self._get_row("receipts", {"receipt_id": receipt_id})
        if row is None:
            raise LedgerError(
                CODE_NOT_FOUND, f"回执不存在: {receipt_id}"
            )
        return self._receipt_dict(row)

    def get_write(self, write_id):
        return dict(self._require_write(write_id))

    def get_digest(self, digest_id):
        """强制摘要可读：即使写被封存/中止，摘要体仍可读取。"""
        row = self._get_row("writes", {"digest_id": digest_id})
        if row is None:
            raise LedgerError(
                CODE_NOT_FOUND, f"摘要不存在: {digest_id}"
            )
        return {
            "digest_id": digest_id,
            "write_id": row["write_id"],
            "source_id": row["source_id"],
            "partition": row["partition"],
            "round_no": row["round_no"],
            "digest_body": json.loads(row["digest_body"]),
            "state": row["state"],
            "policy_digest": row["policy_digest"],
            "approver_id": row["approver_id"],
        }

    @staticmethod
    def _receipt_dict(row):
        return {
            "receipt_id": row["receipt_id"],
            "write_id": row["write_id"],
            "source_id": row["source_id"],
            "source_version": row["source_version"],
            "partition": row["partition"],
            "digest_id": row["digest_id"],
            "approver_id": row["approver_id"],
            "policy_digest": row["policy_digest"],
            "reason": row["reason"],
            "issued_at": row["issued_at"],
            "event_seq": row["event_seq"],
            "retained_after_revoke": bool(row["retained_after_revoke"]),
        }

    def list_readable(self):
        """旧有效阶段留下的稳定读：全部公开回执（含撤销后保留的）。"""
        rows = self._conn.execute(
            "SELECT * FROM receipts ORDER BY event_seq"
        ).fetchall()
        return [self._receipt_dict(r) for r in rows]

    def list_writes(self):
        rows = self._conn.execute(
            "SELECT * FROM writes ORDER BY write_id"
        ).fetchall()
        return [dict(r) for r in rows]

    def list_events(self):
        rows = self._conn.execute(
            "SELECT seq, event_type, occurred_at, payload_json, boundary, "
            "recovery_run_id FROM events ORDER BY seq"
        ).fetchall()
        return [
            {
                "seq": r["seq"],
                "event_type": r["event_type"],
                "occurred_at": r["occurred_at"],
                "payload": json.loads(r["payload_json"]),
                "boundary": r["boundary"],
                "recovery_run_id": r["recovery_run_id"],
            }
            for r in rows
        ]

    def status(self):
        counts = {}
        for state in (
            ST_PREPARED, ST_COMMITTED, ST_PUBLISHED, ST_SEALED, ST_ABORTED
        ):
            counts[state] = self._conn.execute(
                "SELECT COUNT(*) FROM writes WHERE state=?", (state,)
            ).fetchone()[0]
        sources = self._conn.execute(
            "SELECT COUNT(*) c, SUM(revoked) s FROM sources"
        ).fetchone()
        return {
            "recovering": self.is_recovering(),
            "last_recovery_at": self.get_meta("last_recovery_at"),
            "last_scan_seq": self.get_meta("last_scan_seq"),
            "counts": {
                "sources": sources["c"],
                "revoked_sources": sources["s"] or 0,
                "receipts": self._conn.execute(
                    "SELECT COUNT(*) FROM receipts"
                ).fetchone()[0],
                "opens": self._conn.execute(
                    "SELECT COUNT(*) FROM opens"
                ).fetchone()[0],
                "writes": counts,
            },
            "readable_receipts": len(self.list_readable()),
        }

    def snapshot(self):
        """供逐状态参考比对的精简确定性快照（剔除时间戳/随机 ID 噪声）。"""
        writes = self._conn.execute(
            "SELECT source_id, partition, round_no, digest_id, state, "
            "receipt_id FROM writes ORDER BY digest_id"
        ).fetchall()
        receipts = self._conn.execute(
            "SELECT receipt_id, source_id, partition, reason, "
            "retained_after_revoke FROM receipts ORDER BY receipt_id"
        ).fetchall()
        sources = self._conn.execute(
            "SELECT source_id, version, revoked FROM sources "
            "ORDER BY source_id"
        ).fetchall()
        opens = self._conn.execute(
            "SELECT source_id, digest_id, allowed FROM opens "
            "ORDER BY open_id"
        ).fetchall()
        return {
            "recovering": self.is_recovering(),
            "sources": [dict(r) for r in sources],
            "writes": [dict(r) for r in writes],
            "receipts": [dict(r) for r in receipts],
            "opens": [dict(r) for r in opens],
        }

    # ------------------------------------------------------------------
    # 导出 CASE LOG（全部带确认；测试可删除部分 ack 模拟确认缺失）
    # ------------------------------------------------------------------
    def export_case_log(self):
        entries = []
        for ev in self.list_events():
            p = ev["payload"]
            t = ev["event_type"]
            entry = {
                "seq": ev["seq"],
                "timestamp": ev["occurred_at"],
                "evidence": {
                    "source": "sqlite_events",
                    "event_seq": ev["seq"],
                    "boundary": ev["boundary"],
                },
            }
            if t == "source.registered":
                entry.update(
                    {"op": "register_source",
                     "ack": "source",
                     "source_id": p["source_id"],
                     "version": p["version"],
                     "content_sha256": p["content_sha256"]}
                )
            elif t == "policy.registered":
                entry.update(
                    {"op": "register_policy", "ack": "source",
                     "policy_id": p["policy_id"],
                     "policy_digest": p["policy_digest"]}
                )
            elif t == "approver.registered":
                entry.update(
                    {"op": "register_approver", "ack": "source",
                     "approver_id": p["approver_id"]}
                )
            elif t == "write.prepared":
                entry.update(
                    {"op": "prepare", "ack": "prepare",
                     "write_id": p["write_id"],
                     "digest_id": p["digest_id"],
                     "source_id": p["source_id"],
                     "partition": p["partition"],
                     "round_no": p["round_no"],
                     "approver_id": p["approver_id"],
                     "policy_id": p["policy_id"]}
                )
            elif t == "write.committed":
                entry.update(
                    {"op": "commit", "ack": "commit",
                     "write_id": p["write_id"],
                     "digest_id": p["digest_id"],
                     "source_id": p["source_id"]}
                )
            elif t in ("write.published", "write.republished"):
                entry.update(
                    {"op": "publish", "ack": "publish",
                     "write_id": p["write_id"],
                     "receipt_id": p["receipt_id"],
                     "source_id": p["source_id"],
                     "digest_id": p["digest_id"],
                     "reason": p["reason"]}
                )
            elif t == "source.revoked":
                entry.update(
                    {"op": "revoke", "ack": "revoke",
                     "source_id": p["source_id"],
                     "reason": p["reason"]}
                )
            elif t in ("open.granted", "open.denied"):
                entry.update(
                    {"op": "open", "ack": "open",
                     "source_id": p["source_id"],
                     "source_version": p["source_version"],
                     "digest_id": p["digest_id"],
                     "approver_id": p["approver_id"],
                     "policy_id": p["policy_id"],
                     "allowed": p["allowed"],
                     "reason": p["reason"]}
                )
            elif t == "write.aborted":
                entry.update(
                    {"op": "abort_prepared", "ack": "recovery",
                     "write_id": p["write_id"],
                     "digest_id": p.get("digest_id"),
                     "source_id": p.get("source_id"),
                     "cause": p["cause"]}
                )
            elif t == "write.sealed":
                entry.update(
                    {"op": "seal_committed", "ack": "recovery",
                     "write_id": p["write_id"],
                     "cause": p["cause"]}
                )
            elif t == "write.seal_annotated":
                entry.update(
                    {"op": "annotate_seal", "ack": "recovery",
                     "write_id": p["write_id"], "note": p["note"]}
                )
            elif t in ("recovery.scan",):
                continue
            else:
                continue
            entries.append(entry)
        return {"case_id": ids.short_hash(
            [e.get("seq") for e in entries]
        ), "entries": entries}
