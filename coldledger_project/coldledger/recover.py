"""recover —— 模拟修复至多 14 个已允许动作。

候选动作（代价为合成的固定数值，仅用于方案比较）：
  abort_prepared  中止只到 prepare 边界的悬挂写     代价 1
  seal_committed  封存 committed 但未发布的写        代价 2
  annotate_seal   给已封存写补注明确理由             代价 1
  republish       把可安全发布的 committed 写补发回执 代价 4

硬约束：
  1. 强制摘要可读：任何修复都不删除 writes/digest 行，只改状态；
  2. 同一源只能产生一次公开回执：方案里每个源至多一个 republish，
     且台账中该源没有任何回执；
  3. 所有步骤可恢复：执行侧每步独立事务并登记 recovery_steps，
     崩溃后凭 next_step 幂等续跑。

方案比较次序（全序，保证确定性）：总恢复代价 -> 动作次数 ->
动作 ID 列表字典序。
"""

from itertools import product

from .errors import CODE_CONFLICT, CODE_LIMIT, LedgerError
from .ids import new_id

MAX_ACTIONS = 14

COST_ABORT = 1
COST_SEAL = 2
COST_ANNOTATE = 1
COST_REPUBLISH = 4

ACTION_TYPES = (
    "abort_prepared",
    "seal_committed",
    "annotate_seal",
    "republish",
)


# ----------------------------------------------------------------------
# 候选生成与规划（纯函数，便于 unittest 直接断言）
# ----------------------------------------------------------------------
def build_candidates(ledger):
    """扫描台账，给出每个待修复写操作的候选动作集合。"""
    candidates = []
    rows = ledger._conn.execute(
        "SELECT * FROM writes ORDER BY write_id"
    ).fetchall()
    for row in rows:
        state = row["state"]
        source = ledger._get_row(
            "sources", {"source_id": row["source_id"]}
        )
        if state == "prepared":
            candidates.append(
                [_action("abort_prepared", row, COST_ABORT)]
            )
        elif state == "committed":
            opts = [_action("seal_committed", row, COST_SEAL)]
            has_receipt = ledger._conn.execute(
                "SELECT 1 FROM receipts WHERE source_id=?",
                (row["source_id"],),
            ).fetchone()
            if not source["revoked"] and not has_receipt:
                opts.append(
                    _action(
                        "republish",
                        row,
                        COST_REPUBLISH,
                        reason="恢复补发：原发布流程在边界前中断",
                    )
                )
            candidates.append(opts)
        elif state == "sealed" and not row["reason"]:
            candidates.append(
                [_action(
                    "annotate_seal",
                    row,
                    COST_ANNOTATE,
                    note="封存理由经恢复流程补全",
                )]
            )
        # published / 已带理由的 sealed / aborted 均无需修复
    return candidates


def _action(atype, row, cost, reason=None, note=None):
    action_id = "act_" + new_id("tmp")[4:]
    # 上面的 id 含随机熵，规划比较前会在 _assign_deterministic_ids 重排
    base = {
        "action_id": action_id,
        "type": atype,
        "target_write_id": row["write_id"],
        "digest_id": row["digest_id"],
        "source_id": row["source_id"],
        "cost": cost,
    }
    if reason is not None:
        base["reason"] = reason
    if note is not None:
        base["note"] = note
    return base


def build_plan(ledger):
    """枚举满足全部硬约束的修复组合并选出最优计划。"""
    candidate_groups = build_candidates(ledger)
    needed = len(candidate_groups)
    if needed > MAX_ACTIONS:
        return {
            "feasible": False,
            "reason": (
                f"待修复动作 {needed} 个，超过单次恢复上限 "
                f"{MAX_ACTIONS}"
            ),
            "repair_needed": needed,
            "max_actions": MAX_ACTIONS,
            "actions": [],
            "total_cost": None,
            "action_count": needed,
        }

    valid_plans = []
    for combo in product(*candidate_groups):
        actions = list(combo)
        if _satisfies_constraints(ledger, actions):
            valid_plans.append(actions)

    if not valid_plans:
        return {
            "feasible": False,
            "reason": "不存在同时满足三条硬约束的修复组合",
            "repair_needed": needed,
            "max_actions": MAX_ACTIONS,
            "actions": [],
            "total_cost": None,
            "action_count": needed,
        }

    def score(actions):
        ordered = _assign_deterministic_ids(actions)
        return (
            sum(a["cost"] for a in ordered),
            len(ordered),
            [a["action_id"] for a in ordered],
        )

    best = min(valid_plans, key=score)
    ordered = _assign_deterministic_ids(best)
    # 执行顺序按动作类型固定优先级，ID 保持字典序与执行序一致
    type_order = {
        "abort_prepared": 0,
        "seal_committed": 1,
        "annotate_seal": 2,
        "republish": 3,
    }
    ordered.sort(key=lambda a: (type_order[a["type"]], a["action_id"]))
    # 重排序后重发确定性 ID，保证 action_id 字典序 == 执行序
    ordered = _assign_deterministic_ids(ordered, resequence=True)
    return {
        "feasible": True,
        "repair_needed": needed,
        "max_actions": MAX_ACTIONS,
        "actions": ordered,
        "total_cost": sum(a["cost"] for a in ordered),
        "action_count": len(ordered),
        "alternatives_considered": len(valid_plans),
    }


def _satisfies_constraints(ledger, actions):
    # 约束 2：同一源至多一个 republish，且该源在台账中没有回执
    republish_sources = set()
    for a in actions:
        if a["type"] != "republish":
            continue
        if a["source_id"] in republish_sources:
            return False
        republish_sources.add(a["source_id"])
        exists = ledger._conn.execute(
            "SELECT 1 FROM receipts WHERE source_id=?",
            (a["source_id"],),
        ).fetchone()
        if exists:
            return False
        source = ledger._get_row(
            "sources", {"source_id": a["source_id"]}
        )
        if source["revoked"]:
            return False
    # 约束 1：动作集合中不允许出现删除类操作（四类动作均只改状态）
    if any(a["type"] not in ACTION_TYPES for a in actions):
        return False
    # 同一写操作至多一个动作（候选分组已保证，复核一次）
    targets = [a["target_write_id"] for a in actions]
    if len(set(targets)) != len(targets):
        return False
    return True


def _assign_deterministic_ids(actions, resequence=False):
    """用 (类型, 目标写 ID) 生成确定性动作 ID，消除随机熵。"""
    type_rank = {
        "abort_prepared": 1,
        "seal_committed": 2,
        "annotate_seal": 3,
        "republish": 4,
    }
    ordered = sorted(
        actions,
        key=lambda a: (type_rank[a["type"]], a["target_write_id"]),
    )
    out = []
    for idx, a in enumerate(ordered):
        b = dict(a)
        b["action_id"] = f"act_{idx + 1:02d}_{a['type']}"
        out.append(b)
    return out


# ----------------------------------------------------------------------
# 执行：所有步骤可恢复
# ----------------------------------------------------------------------
def apply_plan(ledger, plan, crash_after=None):
    """登记并执行恢复计划。

    crash_after: 模拟在完成第 N 步后立即硬退出（由 CLI 层真正 os._exit）。
    返回执行摘要；重复调用会通过 recovery_runs.next_step 续跑。
    """
    if not plan.get("feasible"):
        raise LedgerError(
            CODE_CONFLICT, "计划不可行，无法执行",
            {"reason": plan.get("reason")},
        )
    actions = plan["actions"]
    if len(actions) > MAX_ACTIONS:
        raise LedgerError(
            CODE_LIMIT,
            f"动作数 {len(actions)} 超过上限 {MAX_ACTIONS}",
        )
    run_id = ledger.begin_recovery_run(plan, crash_after=crash_after)
    executed = []
    for step_no, action in enumerate(actions):
        result = ledger.apply_recovery_step(run_id, step_no, action)
        if not result.get("skipped"):
            executed.append(
                {
                    "step_no": step_no,
                    "action_id": action["action_id"],
                    "type": action["type"],
                    "target_write_id": action["target_write_id"],
                    "cost": action["cost"],
                    "event_seq": result["event_seq"],
                }
            )
        if crash_after is not None and step_no + 1 == crash_after:
            return {
                "run_id": run_id,
                "crashed": True,
                "crash_after": crash_after,
                "executed_steps": executed,
                "next_step": step_no + 1,
            }
    ledger.finish_recovery_run(run_id)
    return {
        "run_id": run_id,
        "crashed": False,
        "executed_steps": executed,
        "total_cost": plan["total_cost"],
        "action_count": plan["action_count"],
    }


def resume_run(ledger, run_id):
    """新进程续跑：读取未完成 run，跳过已 done 步骤继续执行。"""
    row = ledger._get_row("recovery_runs", {"run_id": run_id})
    if row is None:
        raise LedgerError(
            CODE_CONFLICT, f"恢复 run 不存在: {run_id}"
        )
    import json

    plan = json.loads(row["plan_json"])
    steps = ledger._conn.execute(
        "SELECT * FROM recovery_steps WHERE run_id=? ORDER BY step_no",
        (run_id,),
    ).fetchall()
    executed = []
    for step_no, action in enumerate(plan["actions"]):
        result = ledger.apply_recovery_step(run_id, step_no, action)
        if not result.get("skipped"):
            executed.append(
                {
                    "step_no": step_no,
                    "action_id": action["action_id"],
                    "type": action["type"],
                    "target_write_id": action["target_write_id"],
                    "cost": action["cost"],
                    "event_seq": result["event_seq"],
                }
            )
    ledger.finish_recovery_run(run_id)
    return {
        "run_id": run_id,
        "resumed": True,
        "already_done": [
            s["step_no"] for s in steps if s["state"] == "done"
        ],
        "executed_steps": executed,
        "total_cost": plan["total_cost"],
        "action_count": plan["action_count"],
    }
