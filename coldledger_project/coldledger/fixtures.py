"""合成夹具与场景定义。

全部数据本地合成、可重复生成：
  build_sample_ledger   构造一份含多分区派生摘要、撤销、悬挂写的台账
  build_case_logs       构造三类 CASE LOG（安全/不可确认/违规）
  CRASH_SCENARIOS       供子进程在可控持久点硬退出的崩溃场景
  SHARED_SOURCE_SCENARIO 共享源撤销 + 另一摘要已提交未发回执的次序场景
"""

import json
import os

from . import ids
from .storage import Ledger

FIXTURE_VERSION = "1"


# ----------------------------------------------------------------------
# 合成内容
# ----------------------------------------------------------------------
def synthetic_source(index):
    body = {
        "kind": "synthetic_review_material",
        "index": index,
        "title": f"合成审阅材料 {index}",
        "paragraphs": [
            f"第 {p} 段：coldledger 合成内容 #{index}-{p}" for p in range(3)
        ],
    }
    return {
        "source_id": f"src_{index:03d}",
        "version": 1,
        "content": body,
        "content_sha256": ids.sha256_hex(body),
    }


def synthetic_policy(label, level):
    return {
        "policy_id": f"pol_{label}",
        "policy_obj": {
            "kind": "review_policy",
            "label": label,
            "clearance_level": level,
            "rules": [
                "打开必须绑定源对象版本",
                "打开必须绑定审批人实体",
                "打开必须绑定当时政策摘要",
            ],
        },
    }


def synthetic_approver(index):
    return {
        "approver_id": f"ap_{index:02d}",
        "display_name": f"合成审批人 {index:02d}",
    }


def digest_body_for(source_id, partition, round_no):
    return {
        "derived_from": source_id,
        "partition": partition,
        "round": round_no,
        "highlights": [
            f"{source_id}/{partition} 要点 {k}" for k in range(2)
        ],
        "synthetic": True,
    }


# ----------------------------------------------------------------------
# 场景台账
# ----------------------------------------------------------------------
def build_sample_ledger(path):
    """构造一份覆盖多分区、撤销、悬挂 prepared/committed 的台账。"""
    if os.path.exists(path):
        os.remove(path)
    ledger = Ledger(path)

    ledger.register_policy(
        "pol_std", synthetic_policy("std", 2)["policy_obj"]
    )
    ledger.register_approver("ap_01", synthetic_approver(1)["display_name"])
    ledger.register_approver("ap_02", synthetic_approver(2)["display_name"])

    # src_001：两个分区各走完整三道边界，产生两个分区摘要，
    # 但同一源只允许一张公开回执 -> 只发布其中一个
    s1 = synthetic_source(1)
    ledger.register_source(
        s1["source_id"], s1["version"], s1["content_sha256"]
    )
    w1a = ledger.prepare(
        s1["source_id"], "partition_alpha", 1, "ap_01", "pol_std",
        digest_body_for(s1["source_id"], "partition_alpha", 1),
        reason="常规审阅 alpha",
    )
    ledger.commit(w1a["write_id"])
    ledger.publish(w1a["write_id"], "alpha 分区审阅通过，准予公开")

    w1b = ledger.prepare(
        s1["source_id"], "partition_beta", 1, "ap_02", "pol_std",
        digest_body_for(s1["source_id"], "partition_beta", 1),
        reason="常规审阅 beta",
    )
    ledger.commit(w1b["write_id"])
    # 故意不发布：committed 未发回执，供 recover 处理

    # src_002：完整流程后独立撤销，旧回执保留
    s2 = synthetic_source(2)
    ledger.register_source(
        s2["source_id"], s2["version"], s2["content_sha256"]
    )
    w2 = ledger.prepare(
        s2["source_id"], "partition_main", 1, "ap_01", "pol_std",
        digest_body_for(s2["source_id"], "partition_main", 1),
        reason="撤销前审阅",
    )
    ledger.commit(w2["write_id"])
    ledger.publish(w2["write_id"], "撤销前的原始通过理由")
    ledger.revoke_source(s2["source_id"], "合成撤销：材料密级调整")

    # src_003：只到 prepare 边界，模拟进程中断的悬挂写
    s3 = synthetic_source(3)
    ledger.register_source(
        s3["source_id"], s3["version"], s3["content_sha256"]
    )
    w3 = ledger.prepare(
        s3["source_id"], "partition_main", 1, "ap_01", "pol_std",
        digest_body_for(s3["source_id"], "partition_main", 1),
        reason="中断前准备",
    )

    # 一次有效打开（src_001 已发布摘要）
    ledger.open_digest(
        s1["source_id"], w1a["digest_id"], "ap_01", "pol_std"
    )
    # 一次撤销后的打开尝试（应被拒绝并留证）
    ledger.open_digest(
        s2["source_id"], w2["digest_id"], "ap_02", "pol_std"
    )

    ledger.close()
    return {
        "path": path,
        "ids": {
            "src_001": s1["source_id"],
            "src_002": s2["source_id"],
            "src_003": s3["source_id"],
            "w_published": w1a["write_id"],
            "w_committed_no_receipt": w1b["write_id"],
            "w_revoked_published": w2["write_id"],
            "w_dangling_prepared": w3["write_id"],
            "digest_published": w1a["digest_id"],
            "digest_committed": w1b["digest_id"],
            "digest_revoked": w2["digest_id"],
        },
    }


# ----------------------------------------------------------------------
# CASE LOG 夹具
# ----------------------------------------------------------------------
def build_case_logs():
    """返回三类手写合成 CASE LOG。"""
    safe = {
        "case_id": "case_safe_01",
        "entries": [
            {"seq": 1, "op": "register_source", "ack": "source",
             "source_id": "src_x1", "version": 1,
             "content_sha256": "aa"},
            {"seq": 2, "op": "register_approver", "ack": "source",
             "approver_id": "ap_x1"},
            {"seq": 3, "op": "register_policy", "ack": "source",
             "policy_id": "pol_x1", "policy_digest": "pd1"},
            {"seq": 4, "op": "prepare", "ack": "prepare",
             "write_id": "wr_x1", "digest_id": "dg_x1",
             "source_id": "src_x1", "partition": "p1", "round_no": 1,
             "approver_id": "ap_x1", "policy_id": "pol_x1"},
            {"seq": 5, "op": "commit", "ack": "commit",
             "write_id": "wr_x1", "digest_id": "dg_x1",
             "source_id": "src_x1"},
            {"seq": 6, "op": "publish", "ack": "publish",
             "write_id": "wr_x1", "receipt_id": "rc_x1",
             "source_id": "src_x1", "digest_id": "dg_x1",
             "reason": "全部确认，安全"},
        ],
    }

    unconfirmable = {
        "case_id": "case_unconfirmable_01",
        "entries": [
            {"seq": 1, "op": "register_source",
             "source_id": "src_u1", "version": 1,
             "content_sha256": "bb"},  # 无 ack
            {"seq": 2, "op": "prepare", "ack": "prepare",
             "write_id": "wr_u1", "digest_id": "dg_u1",
             "source_id": "src_u1", "partition": "p1", "round_no": 1,
             "approver_id": "ap_u1", "policy_id": "pol_u1"},
            {"seq": 3, "op": "commit",
             "write_id": "wr_u1"},  # 无 ack，且之后无发布可补齐
        ],
    }

    # 缺确认被后续高边界补齐：前两条无 ack，第三条 publish 确认后
    # prepare/commit 同 write_id 被追溯确认。逐前缀看：前 3 个前缀
    # 处于 unconfirmable，publish 落定后整体转为 safe。
    resolved = {
        "case_id": "case_resolved_01",
        "entries": [
            {"seq": 1, "op": "register_source", "ack": "source",
             "source_id": "src_r1", "version": 1,
             "content_sha256": "cc"},
            {"seq": 2, "op": "prepare",
             "write_id": "wr_r1", "digest_id": "dg_r1",
             "source_id": "src_r1", "partition": "p1", "round_no": 1},
            {"seq": 3, "op": "commit", "write_id": "wr_r1"},
            {"seq": 4, "op": "publish", "ack": "publish",
             "write_id": "wr_r1", "receipt_id": "rc_r1",
             "source_id": "src_r1", "digest_id": "dg_r1",
             "reason": "高边界确认补齐前序缺失"},
        ],
    }

    violation_double = {
        "case_id": "case_violation_double_01",
        "entries": [
            {"seq": 1, "op": "register_source", "ack": "source",
             "source_id": "src_v1", "version": 1,
             "content_sha256": "dd"},
            {"seq": 2, "op": "prepare", "ack": "prepare",
             "write_id": "wr_v1", "digest_id": "dg_v1",
             "source_id": "src_v1", "partition": "p1", "round_no": 1},
            {"seq": 3, "op": "commit", "ack": "commit",
             "write_id": "wr_v1"},
            {"seq": 4, "op": "publish", "ack": "publish",
             "write_id": "wr_v1", "receipt_id": "rc_v1",
             "source_id": "src_v1", "digest_id": "dg_v1",
             "reason": "第一次发布"},
            {"seq": 5, "op": "prepare", "ack": "prepare",
             "write_id": "wr_v2", "digest_id": "dg_v2",
             "source_id": "src_v1", "partition": "p2", "round_no": 1},
            {"seq": 6, "op": "commit", "ack": "commit",
             "write_id": "wr_v2"},
            {"seq": 7, "op": "publish", "ack": "publish",
             "write_id": "wr_v2", "receipt_id": "rc_v2",
             "source_id": "src_v1", "digest_id": "dg_v2",
             "reason": "同源第二次发布，违规"},
        ],
    }

    violation_open = {
        "case_id": "case_violation_open_01",
        "entries": [
            {"seq": 1, "op": "register_source", "ack": "source",
             "source_id": "src_v3", "version": 1,
             "content_sha256": "ee"},
            {"seq": 2, "op": "prepare", "ack": "prepare",
             "write_id": "wr_v3", "digest_id": "dg_v3",
             "source_id": "src_v3", "partition": "p1", "round_no": 1},
            {"seq": 3, "op": "commit", "ack": "commit",
             "write_id": "wr_v3"},
            {"seq": 4, "op": "publish", "ack": "publish",
             "write_id": "wr_v3", "receipt_id": "rc_v3",
             "source_id": "src_v3", "digest_id": "dg_v3",
             "reason": "先发布"},
            {"seq": 5, "op": "revoke", "ack": "revoke",
             "source_id": "src_v3", "reason": "撤销"},
            {"seq": 6, "op": "open", "ack": "open",
             "source_id": "src_v3", "digest_id": "dg_v3",
             "approver_id": "ap_v3", "policy_id": "pol_v3",
             "allowed": True, "reason": "撤销后仍放行，违规"},
        ],
    }

    return {
        "safe": safe,
        "unconfirmable": unconfirmable,
        "resolved_missing": resolved,
        "violation_double_publish": violation_double,
        "violation_open_after_revoke": violation_open,
    }


# ----------------------------------------------------------------------
# 子进程崩溃场景：在命名持久点硬退出
# ----------------------------------------------------------------------
# 每个场景给出步骤序列与命名崩溃点；CLI crash-run 执行到该点、
# 对应事务 COMMIT 之后调用 os._exit(CRASH_EXIT_CODE)
CRASH_EXIT_CODE = 87

CRASH_SCENARIOS = {
    # 崩溃在 prepare 之后：新进程恢复扫描应中止该 prepared 写
    "crash_after_prepare": {
        "description": "prepare 边界落盘后立即硬退出",
        "crash_after_boundary": "prepare",
        "steps": [
            ["register", "src_c1"],
            ["prepare", "src_c1", "partition_main"],
            "CRASH_MARKER",
        ],
    },
    # 崩溃在 commit 之后、publish 之前：committed 写保持稳定，
    # 恢复扫描不中止它，交由 recover 选择 seal/republish
    "crash_after_commit": {
        "description": "commit 边界落盘后、publish 之前硬退出",
        "crash_after_boundary": "commit",
        "steps": [
            ["register", "src_c2"],
            ["prepare", "src_c2", "partition_main"],
            ["commit"],
            "CRASH_MARKER",
        ],
    },
    # 崩溃在恢复计划执行到第 1 步之后：续跑应跳过已完成步骤
    "crash_during_recovery": {
        "description": "恢复执行 1 步后硬退出，换进程续跑",
        "crash_after_boundary": "recovery_step_1",
        "steps": [
            ["register", "src_c3"],
            ["prepare", "src_c3", "partition_main"],
            ["commit"],
            ["register", "src_c4"],
            ["prepare", "src_c4", "partition_main"],
            ["recover", 1],
            "CRASH_MARKER",
        ],
    },
}


# ----------------------------------------------------------------------
# 重点次序场景：共享源撤销 与 另一摘要已提交未发回执
# ----------------------------------------------------------------------
SHARED_SOURCE_SCENARIO = {
    "scenario_id": "shared_source_revoke_ordering",
    "description": (
        "一个共享源被独立撤销时，另一个分区摘要恰好处于 "
        "committed 但未发回执状态；撤销必须在同一原子事务内封存它，"
        "而撤销前已发布分区的回执保留原始理由"
    ),
    "steps": [
        ["register", "src_shared"],
        ["prepare", "src_shared", "partition_alpha"],
        ["commit"],
        ["publish", "alpha 分区原始通过理由"],
        ["prepare", "src_shared", "partition_beta"],
        ["commit"],
        # beta 此刻 committed 且无回执
        ["revoke", "src_shared", "共享源密级变更，独立撤销"],
        # 撤销后：beta 应 sealed；alpha 回执保留；后续打开被阻断
        ["open_expect_denied", "src_shared"],
    ],
}


def write_fixture_files(fixture_dir):
    """把合成夹具落盘为 UTF-8 JSON 文件，供 CLI 与审阅使用。"""
    os.makedirs(fixture_dir, exist_ok=True)
    cases = build_case_logs()
    written = []
    for name, case in cases.items():
        p = os.path.join(fixture_dir, f"case_{name}.json")
        with open(p, "w", encoding="utf-8") as fh:
            json.dump(case, fh, ensure_ascii=False, indent=2)
        written.append(p)
    meta = {
        "fixture_version": FIXTURE_VERSION,
        "cases": list(cases.keys()),
        "crash_scenarios": list(CRASH_SCENARIOS.keys()),
        "shared_source_scenario": SHARED_SOURCE_SCENARIO["scenario_id"],
    }
    p = os.path.join(fixture_dir, "fixtures_manifest.json")
    with open(p, "w", encoding="utf-8") as fh:
        json.dump(meta, fh, ensure_ascii=False, indent=2)
    written.append(p)
    return written
