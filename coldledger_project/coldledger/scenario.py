"""确定性场景执行引擎。

把 fixtures 中的步骤序列（register/prepare/commit/publish/revoke/
open_expect_denied/recover）解释为真实 Ledger 操作，并支持在命名
持久点真正硬退出（os._exit），用于跨进程崩溃恢复测试。
"""

import os

from . import fixtures
from .recover import apply_plan, build_plan


class ScenarioError(Exception):
    pass


def _ensure_entities(ledger):
    from .fixtures import synthetic_approver, synthetic_policy

    if ledger._get_row("policies", {"policy_id": "pol_std"}) is None:
        ledger.register_policy(
            "pol_std", synthetic_policy("std", 2)["policy_obj"]
        )
    if ledger._get_row("approvers", {"approver_id": "ap_01"}) is None:
        ledger.register_approver(
            "ap_01", synthetic_approver(1)["display_name"]
        )
    if ledger._get_row("approvers", {"approver_id": "ap_02"}) is None:
        ledger.register_approver(
            "ap_02", synthetic_approver(2)["display_name"]
        )


def run_steps(ledger, steps, crash_at_boundary=None,
              hard_exit=True):
    """执行步骤序列。

    步骤形如 ["register", "src_1"]、["prepare", "src_1", "p1"]、
    ["commit"]、["publish", "理由"]、["revoke", "src_1", "理由"]、
    ["open_expect_denied", "src_1"]、["recover", crash_after_int]。

    维护 last_write_id 游标，简化顺序脚本。
    返回执行轨迹（每个持久边界一条，含事件序号）。
    """
    _ensure_entities(ledger)
    trace = []
    last_write = None
    round_counter = {}
    source_serial = {}

    def crash_here(boundary):
        if crash_at_boundary != boundary:
            return
        trace.append({"boundary": boundary, "hard_exit": True})
        if hard_exit:
            # 先 flush 轨迹到调用方已持久化的台账；os._exit 不跑清理器
            os._exit(fixtures.CRASH_EXIT_CODE)
        raise _SoftCrash(boundary)

    for step in steps:
        if step == "CRASH_MARKER":
            # 字符串标记：实际崩溃点由前序命名边界步骤触发，
            # 走到这里说明没有配置对应的 crash_at_boundary
            continue
        kind = step[0]
        if kind == "register":
            source_id = step[1]
            # 合成源序号只在场景内部递增，不依赖 ID 字符串格式
            serial = source_serial.get(source_id)
            if serial is None:
                serial = len(source_serial) + 1
                source_serial[source_id] = serial
            src = fixtures.synthetic_source(serial)
            out = ledger.register_source(
                source_id, src["version"], src["content_sha256"]
            )
            trace.append({"op": "register", "source_id": source_id,
                          "event_seq": out["event_seq"]})
        elif kind == "prepare":
            _, source_id, partition = step
            round_counter[(source_id, partition)] = (
                round_counter.get((source_id, partition), 0) + 1
            )
            round_no = round_counter[(source_id, partition)]
            out = ledger.prepare(
                source_id, partition, round_no, "ap_01", "pol_std",
                fixtures.digest_body_for(
                    source_id, partition, round_no
                ),
                reason=f"场景准备 {partition}",
            )
            last_write = out["write_id"]
            trace.append({
                "op": "prepare", "write_id": last_write,
                "digest_id": out["digest_id"],
                "event_seq": out["event_seq"],
            })
            crash_here("prepare")
        elif kind == "commit":
            out = ledger.commit(last_write)
            trace.append({"op": "commit", "write_id": last_write,
                          "event_seq": out["event_seq"]})
            crash_here("commit")
        elif kind == "publish":
            reason = step[1] if len(step) > 1 else "场景发布理由"
            out = ledger.publish(last_write, reason)
            trace.append({"op": "publish", "write_id": last_write,
                          "receipt_id": out["receipt_id"],
                          "event_seq": out["event_seq"]})
            crash_here("publish")
        elif kind == "revoke":
            _, source_id, reason = step
            out = ledger.revoke_source(source_id, reason)
            trace.append({"op": "revoke", "source_id": source_id,
                          "event_seq": out["revoke_seq"],
                          "blocked": out["blocked_writes"],
                          "retained": out["retained_receipts"]})
            crash_here("revoke")
        elif kind == "open_expect_denied":
            _, source_id = step
            # 找到该源最近一个摘要做打开尝试
            row = ledger._conn.execute(
                "SELECT digest_id FROM writes WHERE source_id=? "
                "ORDER BY rowid DESC LIMIT 1",
                (source_id,),
            ).fetchone()
            if row is None:
                raise ScenarioError(f"源 {source_id} 无摘要可打开")
            out = ledger.open_digest(
                source_id, row["digest_id"], "ap_02", "pol_std"
            )
            if out["allowed"]:
                raise ScenarioError(
                    f"期望撤销后打开被拒绝，实际放行: {out}"
                )
            trace.append({"op": "open_denied",
                          "source_id": source_id,
                          "event_seq": out["event_seq"]})
        elif kind == "recover":
            crash_after = int(step[1]) if len(step) > 1 else None
            plan = build_plan(ledger)
            if not plan["feasible"]:
                raise ScenarioError(
                    f"恢复计划不可行: {plan.get('reason')}"
                )
            out = apply_plan(ledger, plan, crash_after=crash_after)
            trace.append({"op": "recover", **out})
            if out.get("crashed"):
                crash_here(f"recovery_step_{crash_after}")
        else:
            raise ScenarioError(f"未知场景步骤: {step!r}")
    return trace


class _SoftCrash(Exception):
    """测试用软崩溃：不真正退出进程，只模拟崩溃返回。"""

    def __init__(self, boundary):
        self.boundary = boundary
        super().__init__(f"soft crash at {boundary}")


def run_named_crash_scenario(ledger, scenario_name):
    scenario = fixtures.CRASH_SCENARIOS[scenario_name]
    return run_steps(
        ledger,
        scenario["steps"],
        crash_at_boundary=scenario["crash_after_boundary"],
    )


def run_shared_source_scenario(ledger):
    return run_steps(
        ledger, fixtures.SHARED_SOURCE_SCENARIO["steps"]
    )
