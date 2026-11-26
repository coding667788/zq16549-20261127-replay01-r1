"""CASE LOG 回放判定。

输入只依赖本地记录：一份按时间顺序排列的条目 JSON，每条目可带
ack（确认落到了哪一道持久化边界），也允许 ack 缺失（部分确认缺失）。

三档结论：
  safe            能确认安全：所有条目都被后续稳定证据确认且无违规
  unconfirmable   不可确认：存在确认缺失，且没有后续证据能补齐
  violation       确实违规：状态机检出明确违约或与持久台账交叉核验不符

输出逐前缀判定，并给出首次不安全前缀（第一个结论不是 safe 的前缀）
以及稳定证据（持久边界名、事件序号、事件类型、摘要等）。
"""

from .ids import sha256_hex

# 三档结论
V_SAFE = "safe"
V_UNCONFIRMABLE = "unconfirmable"
V_VIOLATION = "violation"

# 违规码
V_OPEN_AFTER_REVOKE = "open_after_revoke"
V_DOUBLE_PUBLISH = "double_publish"
V_PUBLISH_WITHOUT_COMMIT = "publish_without_commit"
V_COMMIT_WITHOUT_PREPARE = "commit_without_prepare"
V_UNKNOWN_REFERENCE = "unknown_reference"
V_LEDGER_MISMATCH = "ledger_mismatch"

# 确认档位 -> 对应持久边界
ACK_BOUNDARY = {
    "source": "source",
    "prepare": "prepare",
    "commit": "commit",
    "publish": "publish",
    "revoke": "revoke",
    "open": "open",
    "recovery": "recovery",
}


class _RState:
    """纯内存参考状态，不触碰任何外部系统。"""

    def __init__(self):
        self.sources = {}          # source_id -> {version, revoked}
        self.policies = set()
        self.approvers = set()
        self.writes = {}           # write_id -> {state, digest_id, source_id}
        self.digest_index = {}     # digest_id -> write_id
        self.published_source = {}  # source_id -> receipt_id
        self.confirmed = {}        # write_id -> 已确认的最高边界
        self.pending = {}          # 未确认条目在 entries 中的下标集合

    def clone(self):
        s = _RState()
        s.sources = {k: dict(v) for k, v in self.sources.items()}
        s.policies = set(self.policies)
        s.approvers = set(self.approvers)
        s.writes = {k: dict(v) for k, v in self.writes.items()}
        s.digest_index = dict(self.digest_index)
        s.published_source = dict(self.published_source)
        s.confirmed = dict(self.confirmed)
        s.pending = {k: list(v) for k, v in self.pending.items()}
        return s


def replay_case(case, ledger=None):
    """回放一份 CASE LOG。

    case: {"case_id": ..., "entries": [...]}
    ledger: 可选，打开 Ledger 做交叉核验；为 None 时纯记录模式。
    返回逐前缀判定、首次不安全前缀和稳定证据。
    """
    entries = list(case.get("entries", []))
    state = _RState()
    prefixes = []
    first_unsafe = None

    for index, entry in enumerate(entries):
        verdict, evidence = _apply_entry(state, entry, index, ledger)
        prefix = {
            "prefix_length": index + 1,
            "entry_seq": entry.get("seq", index + 1),
            "op": entry.get("op"),
            "verdict": verdict,
            "evidence": evidence,
        }
        # 该条目自身缺确认时先登记为悬挂，后续同 ID 的高边界确认可补齐
        if evidence.get("resolvable"):
            state.pending.setdefault(evidence["ref_key"], []).append(index)
        if evidence.get("resolved_indexes"):
            prefix["resolved_missing_acks"] = evidence[
                "resolved_indexes"
            ]
        prefixes.append(prefix)
        if verdict != V_SAFE and first_unsafe is None:
            first_unsafe = dict(prefix)

    overall = _overall_verdict(prefixes, state)
    return {
        "case_id": case.get(
            "case_id", sha256_hex(entries)[:16]
        ),
        "entry_count": len(entries),
        "overall_verdict": overall,
        "first_unsafe_prefix": first_unsafe,
        "prefixes": prefixes,
        "final_state": _final_state_summary(state),
    }


def _overall_verdict(prefixes, state):
    """总判定。

    违规优先；其次看最终是否还悬挂未确认引用——若中途的不可确认
    前缀都已被后续高边界确认补齐（pending 为空），整体仍可确认安全。
    """
    if not prefixes:
        return V_SAFE
    if any(p["verdict"] == V_VIOLATION for p in prefixes):
        return V_VIOLATION
    if any(p["verdict"] == V_UNCONFIRMABLE for p in prefixes) and (
        state.pending
    ):
        return V_UNCONFIRMABLE
    return V_SAFE


def _apply_entry(state, entry, index, ledger):
    op = entry.get("op")
    ack = entry.get("ack")
    acked = ack in ACK_BOUNDARY
    base_ev = {
        "entry_index": index,
        "entry_seq": entry.get("seq"),
        "op": op,
        "ack": ack,
        "boundary": ACK_BOUNDARY.get(ack),
    }
    handler = _HANDLERS.get(op)
    if handler is None:
        base_ev.update(
            violation_code="unknown_reference",
            detail=f"未知操作类型: {op!r}",
        )
        return V_VIOLATION, base_ev

    # 与持久台账交叉核验（仅对声称已确认的条目）
    if acked and ledger is not None:
        mismatch = _cross_check(ledger, entry)
        if mismatch is not None:
            base_ev.update(violation_code=V_LEDGER_MISMATCH, detail=mismatch)
            return V_VIOLATION, base_ev

    return handler(state, entry, acked, base_ev)


# ----------------------------------------------------------------------
# 各操作的状态机规则；返回 (verdict, evidence)
# ----------------------------------------------------------------------
def _h_register_source(state, e, acked, ev):
    sid = e.get("source_id")
    if not sid:
        ev.update(violation_code=V_UNKNOWN_REFERENCE,
                  detail="缺少 source_id")
        return V_VIOLATION, ev
    if not acked:
        ev.update(resolvable=True, ref_key=f"source:{sid}",
                  detail="source 注册确认缺失")
        return V_UNCONFIRMABLE, ev
    state.sources[sid] = {
        "version": e.get("version"), "revoked": False
    }
    ev["resolved_indexes"] = _resolve(state, f"source:{sid}")
    ev["detail"] = "源注册已确认"
    return V_SAFE, ev


def _h_register_policy(state, e, acked, ev):
    pid = e.get("policy_id")
    if not pid:
        ev.update(violation_code=V_UNKNOWN_REFERENCE,
                  detail="缺少 policy_id")
        return V_VIOLATION, ev
    if not acked:
        ev.update(resolvable=True, ref_key=f"policy:{pid}",
                  detail="政策注册确认缺失")
        return V_UNCONFIRMABLE, ev
    state.policies.add(pid)
    ev["resolved_indexes"] = _resolve(state, f"policy:{pid}")
    return V_SAFE, ev


def _h_register_approver(state, e, acked, ev):
    aid = e.get("approver_id")
    if not aid:
        ev.update(violation_code=V_UNKNOWN_REFERENCE,
                  detail="缺少 approver_id")
        return V_VIOLATION, ev
    if not acked:
        ev.update(resolvable=True, ref_key=f"approver:{aid}",
                  detail="审批人注册确认缺失")
        return V_UNCONFIRMABLE, ev
    state.approvers.add(aid)
    ev["resolved_indexes"] = _resolve(state, f"approver:{aid}")
    return V_SAFE, ev


def _h_prepare(state, e, acked, ev):
    wid, sid, dg = e.get("write_id"), e.get("source_id"), e.get("digest_id")
    if not wid or not sid or not dg:
        ev.update(violation_code=V_UNKNOWN_REFERENCE,
                  detail="prepare 缺少 write_id/source_id/digest_id")
        return V_VIOLATION, ev
    if not acked:
        # 影子登记：引用已出现但边界未确认，后续同 write_id 的
        # 高边界确认可将其转正；此时结论仍是不可确认
        state.writes.setdefault(wid, {
            "state": "shadow", "digest_id": dg, "source_id": sid
        })
        state.digest_index.setdefault(dg, wid)
        ev.update(resolvable=True, ref_key=f"write:{wid}",
                  detail="prepare 边界确认缺失")
        return V_UNCONFIRMABLE, ev
    state.writes[wid] = {
        "state": "prepared", "digest_id": dg, "source_id": sid
    }
    state.digest_index[dg] = wid
    state.confirmed[wid] = "prepare"
    ev["resolved_indexes"] = _resolve(state, f"write:{wid}")
    return V_SAFE, ev


def _h_commit(state, e, acked, ev):
    wid = e.get("write_id")
    if not wid:
        ev.update(violation_code=V_UNKNOWN_REFERENCE,
                  detail="commit 缺少 write_id")
        return V_VIOLATION, ev
    if not acked:
        ev.update(resolvable=True, ref_key=f"write:{wid}",
                  detail="commit 边界确认缺失")
        return V_UNCONFIRMABLE, ev
    write = state.writes.get(wid)
    if write is None:
        # 已确认的 commit 却没有任何（哪怕影子的）prepare：确实违规
        ev.update(violation_code=V_COMMIT_WITHOUT_PREPARE,
                  detail=f"write {wid} 无已确认 prepare 即提交")
        return V_VIOLATION, ev
    # commit 边界在 prepare 之后：确认 commit 隐含确认影子 prepare
    write["state"] = "committed"
    state.confirmed[wid] = "commit"
    ev["resolved_indexes"] = _resolve(state, f"write:{wid}")
    return V_SAFE, ev

def _h_publish(state, e, acked, ev):
    wid, sid = e.get("write_id"), e.get("source_id")
    if not wid:
        ev.update(violation_code=V_UNKNOWN_REFERENCE,
                  detail="publish 缺少 write_id")
        return V_VIOLATION, ev
    if not acked:
        ev.update(resolvable=True, ref_key=f"write:{wid}",
                  detail="publish 边界确认缺失")
        return V_UNCONFIRMABLE, ev
    write = state.writes.get(wid)
    if write is None:
        ev.update(violation_code=V_PUBLISH_WITHOUT_COMMIT,
                  detail=f"write {wid} 无已确认 commit 即发布")
        return V_VIOLATION, ev
    # publish 是最高边界：确认 publish 隐含确认此前的影子
    # prepare/commit（缺失确认被该稳定证据补齐）
    sid = sid or write["source_id"]
    if sid in state.published_source:
        ev.update(
            violation_code=V_DOUBLE_PUBLISH,
            detail=(
                f"源 {sid} 第二次公开回执，已有 "
                f"{state.published_source[sid]}"
            ),
            existing_receipt=state.published_source[sid],
        )
        return V_VIOLATION, ev
    write["state"] = "published"
    state.confirmed[wid] = "publish"
    state.published_source[sid] = e.get("receipt_id")
    ev["resolved_indexes"] = _resolve(state, f"write:{wid}")
    return V_SAFE, ev


def _h_revoke(state, e, acked, ev):
    sid = e.get("source_id")
    if not sid:
        ev.update(violation_code=V_UNKNOWN_REFERENCE,
                  detail="revoke 缺少 source_id")
        return V_VIOLATION, ev
    if not acked:
        ev.update(resolvable=True, ref_key=f"source:{sid}",
                  detail="revoke 边界确认缺失")
        return V_UNCONFIRMABLE, ev
    src = state.sources.get(sid)
    if src is None:
        ev.update(violation_code=V_UNKNOWN_REFERENCE,
                  detail=f"撤销了未知源 {sid}")
        return V_VIOLATION, ev
    src["revoked"] = True
    # 连带：悬挂 prepared 视为中止，committed 视为封存
    for write in state.writes.values():
        if write["source_id"] == sid and write["state"] in (
            "prepared", "committed"
        ):
            write["state"] = (
                "aborted" if write["state"] == "prepared" else "sealed"
            )
    ev["resolved_indexes"] = _resolve(state, f"source:{sid}")
    return V_SAFE, ev


def _h_open(state, e, acked, ev):
    sid, dg = e.get("source_id"), e.get("digest_id")
    if not sid or not dg:
        ev.update(violation_code=V_UNKNOWN_REFERENCE,
                  detail="open 缺少 source_id/digest_id")
        return V_VIOLATION, ev
    if not acked:
        ev.update(resolvable=True, ref_key=f"open:{sid}:{dg}",
                  detail="open 记录确认缺失")
        return V_UNCONFIRMABLE, ev
    src = state.sources.get(sid)
    allowed = bool(e.get("allowed"))
    if src is not None and src["revoked"]:
        if allowed:
            ev.update(
                violation_code=V_OPEN_AFTER_REVOKE,
                detail=f"源 {sid} 撤销后仍出现 allowed=true 的打开",
            )
            return V_VIOLATION, ev
        ev["detail"] = "撤销后打开被强制执行拒绝（enforced_denial）"
        ev["enforced_denial"] = True
        return V_SAFE, ev
    if src is None:
        ev.update(violation_code=V_UNKNOWN_REFERENCE,
                  detail=f"打开了未知源 {sid}")
        return V_VIOLATION, ev
    ev["detail"] = "打开记录已确认且源仍有效"
    return V_SAFE, ev


def _h_abort_prepared(state, e, acked, ev):
    wid = e.get("write_id")
    if not wid:
        ev.update(violation_code=V_UNKNOWN_REFERENCE,
                  detail="abort_prepared 缺少 write_id")
        return V_VIOLATION, ev
    if not acked:
        ev.update(resolvable=True, ref_key=f"write:{wid}",
                  detail="恢复中止确认缺失")
        return V_UNCONFIRMABLE, ev
    write = state.writes.get(wid)
    if write is not None:
        write["state"] = "aborted"
    state.confirmed[wid] = "recovery"
    ev["resolved_indexes"] = _resolve(state, f"write:{wid}")
    return V_SAFE, ev


def _h_seal_committed(state, e, acked, ev):
    wid = e.get("write_id")
    if not wid:
        ev.update(violation_code=V_UNKNOWN_REFERENCE,
                  detail="seal_committed 缺少 write_id")
        return V_VIOLATION, ev
    if not acked:
        ev.update(resolvable=True, ref_key=f"write:{wid}",
                  detail="恢复封存确认缺失")
        return V_UNCONFIRMABLE, ev
    write = state.writes.get(wid)
    if write is not None:
        write["state"] = "sealed"
    state.confirmed[wid] = "recovery"
    ev["resolved_indexes"] = _resolve(state, f"write:{wid}")
    return V_SAFE, ev


def _h_annotate_seal(state, e, acked, ev):
    wid = e.get("write_id")
    if not wid:
        ev.update(violation_code=V_UNKNOWN_REFERENCE,
                  detail="annotate_seal 缺少 write_id")
        return V_VIOLATION, ev
    if not acked:
        ev.update(resolvable=True, ref_key=f"write:{wid}",
                  detail="封存补注确认缺失")
        return V_UNCONFIRMABLE, ev
    state.confirmed[wid] = "recovery"
    ev["resolved_indexes"] = _resolve(state, f"write:{wid}")
    return V_SAFE, ev


_HANDLERS = {
    "register_source": _h_register_source,
    "register_policy": _h_register_policy,
    "register_approver": _h_register_approver,
    "prepare": _h_prepare,
    "commit": _h_commit,
    "publish": _h_publish,
    "revoke": _h_revoke,
    "open": _h_open,
    "abort_prepared": _h_abort_prepared,
    "seal_committed": _h_seal_committed,
    "annotate_seal": _h_annotate_seal,
}


def _resolve(state, ref_key):
    """高边界确认补齐此前同引用的缺失确认，返回被补齐的条目下标。"""
    indexes = state.pending.pop(ref_key, [])
    return sorted(indexes)


# ----------------------------------------------------------------------
# 与 SQLite 持久台账交叉核验
# ----------------------------------------------------------------------
def _cross_check(ledger, entry):
    """返回 None 表示一致；否则返回人类可读的不符说明。"""
    op, ack = entry["op"], entry["ack"]
    try:
        if op == "prepare":
            w = ledger.get_write(entry["write_id"])
            if w["digest_id"] != entry["digest_id"]:
                return f"digest_id 不符: 台账 {w['digest_id']}"
        elif op == "commit":
            w = ledger.get_write(entry["write_id"])
            # committed 之后的合法终态（published/sealed/aborted）
            # 都说明 commit 边界当时确实落过盘
            if w["state"] not in (
                "committed", "published", "sealed", "aborted"
            ):
                return f"台账状态 {w['state']} 不支持 commit 确认"
        elif op == "publish":
            w = ledger.get_write(entry["write_id"])
            if w["state"] != "published":
                return f"台账状态 {w['state']}，未发布"
            if entry.get("receipt_id") and w["receipt_id"] != entry[
                "receipt_id"
            ]:
                return (
                    f"receipt_id 不符: 台账 {w['receipt_id']} vs 记录 "
                    f"{entry['receipt_id']}"
                )
        elif op == "revoke":
            row = ledger._get_row(
                "sources", {"source_id": entry["source_id"]}
            )
            if row is None or not row["revoked"]:
                return "台账中该源未撤销"
        elif op == "open":
            # 同一 (源, 摘要) 可能有多次打开（先放行、撤销后拒绝），
            # 按事件序号逐行对齐，而不是只比最后一条
            rows = ledger._conn.execute(
                "SELECT allowed, event_seq FROM opens "
                "WHERE source_id=? AND digest_id=? ORDER BY event_seq",
                (entry["source_id"], entry["digest_id"]),
            ).fetchall()
            if not rows:
                return "台账无对应 open 记录"
            seq = entry.get("evidence", {}).get("event_seq")
            matched = None
            for r in rows:
                if seq is not None and r["event_seq"] == seq:
                    matched = r
                    break
            if matched is None:
                matched = rows[-1]
            if bool(matched["allowed"]) != bool(entry.get("allowed")):
                return "open.allowed 与台账对应记录不符"
        elif op == "register_source":
            row = ledger._get_row(
                "sources", {"source_id": entry["source_id"]}
            )
            if row is None:
                return "台账无该源"
        elif op in ("abort_prepared", "seal_committed",
                    "annotate_seal"):
            w = ledger.get_write(entry["write_id"])
            expect = {
                "abort_prepared": "aborted",
                "seal_committed": "sealed",
                "annotate_seal": "sealed",
            }[op]
            if w["state"] != expect:
                return f"台账状态 {w['state']}，期望 {expect}"
    except Exception as exc:  # 台账缺行等一律视为不符证据
        return f"交叉核验异常: {exc}"
    return None


def _final_state_summary(state):
    return {
        "sources": sorted(state.sources.keys()),
        "revoked_sources": sorted(
            sid for sid, v in state.sources.items() if v["revoked"]
        ),
        "writes": {
            wid: {"state": w["state"], "digest_id": w["digest_id"],
                  "source_id": w["source_id"]}
            for wid, w in sorted(state.writes.items())
        },
        "published_sources": dict(sorted(state.published_source.items())),
        "unresolved_missing": {
            k: sorted(v) for k, v in sorted(state.pending.items())
        },
    }
