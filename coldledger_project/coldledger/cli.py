"""coldledger UTF-8 JSON 命令行。

统一约定：
  stdout  成功时打印单个 UTF-8 JSON 对象（ensure_ascii=False, 缩进 2）
  stderr  失败时打印 {"ok": false, "error": {...}}
  退出码  成功 0；业务错误 2；场景硬退出 87；参数/IO 错误 3

通用参数：
  --db PATH        SQLite 台账路径（多数子命令必需）
  --input PATH     从 UTF-8 JSON 文件读请求体；与内联字段二选一
  --out PATH       把响应 JSON 同时写入文件
所有内容均为本地合成数据，全程不访问网络。
"""

import argparse
import json
import os
import sys

from . import fixtures
from .errors import LedgerError
from .recover import MAX_ACTIONS, apply_plan, build_plan, resume_run
from .replay import replay_case
from .scenario import run_named_crash_scenario, run_shared_source_scenario
from .storage import Ledger

EXIT_OK = 0
EXIT_BUSINESS = 2
EXIT_USAGE = 3


# ----------------------------------------------------------------------
# 输出工具
# ----------------------------------------------------------------------
def _emit(obj, out_path=None, ok=True):
    payload = obj if ok else obj
    text = json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=False)
    sys.stdout.buffer.write(text.encode("utf-8"))
    sys.stdout.buffer.write(b"\n")
    if out_path:
        os.makedirs(os.path.dirname(os.path.abspath(out_path)),
                    exist_ok=True)
        with open(out_path, "w", encoding="utf-8") as fh:
            fh.write(text + "\n")
    return EXIT_OK if ok else EXIT_BUSINESS


def _load_body(args):
    if getattr(args, "input", None):
        with open(args.input, "r", encoding="utf-8") as fh:
            return json.load(fh)
    return {}


def _need(body, key):
    if key not in body:
        raise LedgerError(
            "BAD_INPUT", f"请求体缺少必需字段: {key}"
        )
    return body[key]


def _open_ledger(args, create=True):
    if not args.db:
        raise LedgerError("BAD_INPUT", "该子命令需要 --db PATH")
    return Ledger(args.db, create=create)


# ----------------------------------------------------------------------
# 子命令实现
# ----------------------------------------------------------------------
def cmd_init(args):
    body = _load_body(args)
    ledger = _open_ledger(args, create=True)
    out = {
        "ok": True,
        "db": os.path.abspath(ledger.path),
        "status": ledger.status(),
        "schema_version": ledger.get_meta("schema_version"),
        "note": body.get("note"),
    }
    ledger.close()
    return _emit(out, args.out)


def cmd_register_source(args):
    body = _load_body(args)
    ledger = _open_ledger(args)
    out = ledger.register_source(
        _need(body, "source_id"),
        int(body.get("version", 1)),
        _need(body, "content_sha256"),
        body.get("content_ref"),
    )
    ledger.close()
    return _emit({"ok": True, "source": out}, args.out)


def cmd_register_policy(args):
    body = _load_body(args)
    ledger = _open_ledger(args)
    out = ledger.register_policy(
        _need(body, "policy_id"), _need(body, "policy")
    )
    ledger.close()
    return _emit({"ok": True, "policy": out}, args.out)


def cmd_register_approver(args):
    body = _load_body(args)
    ledger = _open_ledger(args)
    out = ledger.register_approver(
        _need(body, "approver_id"), _need(body, "display_name")
    )
    ledger.close()
    return _emit({"ok": True, "approver": out}, args.out)


def cmd_prepare(args):
    body = _load_body(args)
    ledger = _open_ledger(args)
    out = ledger.prepare(
        _need(body, "source_id"),
        _need(body, "partition"),
        int(body.get("round_no", 1)),
        _need(body, "approver_id"),
        _need(body, "policy_id"),
        body.get("digest_body") or {
            "derived_from": body["source_id"],
            "partition": body["partition"],
            "round": int(body.get("round_no", 1)),
            "synthetic": True,
        },
        body.get("reason"),
    )
    ledger.close()
    return _emit({"ok": True, "boundary": "prepare", **out}, args.out)


def cmd_commit(args):
    body = _load_body(args)
    ledger = _open_ledger(args)
    out = ledger.commit(_need(body, "write_id"))
    ledger.close()
    return _emit({"ok": True, "boundary": "commit", **out}, args.out)


def cmd_publish(args):
    body = _load_body(args)
    ledger = _open_ledger(args)
    out = ledger.publish(
        _need(body, "write_id"), _need(body, "reason")
    )
    ledger.close()
    return _emit({"ok": True, "boundary": "publish", "receipt": out},
                 args.out)


def cmd_open(args):
    body = _load_body(args)
    ledger = _open_ledger(args)
    # 恢复中：返回明确恢复中状态而不是执行绑定
    if ledger.is_recovering():
        out = {
            "ok": True,
            "recovering": True,
            "stable_reads": ledger.list_readable(),
            "message": "台账恢复中，新的打开绑定暂不可用，"
                       "旧有效阶段回执仍可稳定读取",
        }
        ledger.close()
        return _emit(out, args.out)
    out = ledger.open_digest(
        _need(body, "source_id"),
        _need(body, "digest_id"),
        _need(body, "approver_id"),
        _need(body, "policy_id"),
    )
    ledger.close()
    return _emit({"ok": True, "open": out}, args.out)


def cmd_revoke(args):
    body = _load_body(args)
    ledger = _open_ledger(args)
    out = ledger.revoke_source(
        _need(body, "source_id"), _need(body, "reason")
    )
    ledger.close()
    return _emit({"ok": True, "revocation": out}, args.out)


def cmd_status(args):
    ledger = _open_ledger(args, create=False)
    out = {"ok": True, "db": os.path.abspath(ledger.path),
           "status": ledger.status()}
    ledger.close()
    return _emit(out, args.out)


def cmd_get_receipt(args):
    body = _load_body(args)
    ledger = _open_ledger(args, create=False)
    out = ledger.get_receipt(_need(body, "receipt_id"))
    ledger.close()
    return _emit({"ok": True, "receipt": out}, args.out)


def cmd_get_digest(args):
    body = _load_body(args)
    ledger = _open_ledger(args, create=False)
    out = ledger.get_digest(_need(body, "digest_id"))
    ledger.close()
    return _emit({"ok": True, "digest": out}, args.out)


def cmd_readable(args):
    ledger = _open_ledger(args, create=False)
    out = {"ok": True, "receipts": ledger.list_readable()}
    ledger.close()
    return _emit(out, args.out)


def cmd_events(args):
    ledger = _open_ledger(args, create=False)
    out = {"ok": True, "events": ledger.list_events()}
    ledger.close()
    return _emit(out, args.out)


def cmd_snapshot(args):
    ledger = _open_ledger(args, create=False)
    out = {"ok": True, "snapshot": ledger.snapshot()}
    ledger.close()
    return _emit(out, args.out)


def cmd_recovery_scan(args):
    ledger = _open_ledger(args, create=False)
    before = ledger.status()
    out = ledger.recovery_scan()
    after = ledger.status()
    ledger.close()
    return _emit(
        {"ok": True, "recovery_scan": out,
         "before": before, "after": after}, args.out
    )


def cmd_export_case_log(args):
    ledger = _open_ledger(args, create=False)
    case = ledger.export_case_log()
    ledger.close()
    return _emit({"ok": True, "case_log": case}, args.out)


def cmd_replay(args):
    body = _load_body(args)
    with open(_need(body, "case_path"), "r", encoding="utf-8") as fh:
        case = json.load(fh)
    ledger = None
    if body.get("db_path"):
        ledger = Ledger(body["db_path"], create=False)
    result = replay_case(case, ledger=ledger)
    if ledger is not None:
        ledger.close()
    return _emit({"ok": True, "replay": result}, args.out)


def cmd_recover_plan(args):
    ledger = _open_ledger(args, create=False)
    plan = build_plan(ledger)
    ledger.close()
    return _emit(
        {"ok": True, "max_actions": MAX_ACTIONS, "plan": plan},
        args.out,
    )


def cmd_recover_apply(args):
    body = _load_body(args)
    ledger = _open_ledger(args, create=False)
    # 先做一次恢复扫描，清掉悬挂 prepared，保证后续计划可执行
    scan = ledger.recovery_scan()
    plan = build_plan(ledger)
    crash_after = body.get("crash_after")
    if not plan["feasible"]:
        ledger.close()
        return _emit(
            {"ok": False, "recovery_scan": scan, "plan": plan},
            args.out, ok=False,
        )
    result = apply_plan(
        ledger, plan,
        crash_after=int(crash_after) if crash_after is not None else None,
    )
    after = ledger.status()
    ledger.close()
    return _emit(
        {"ok": True, "recovery_scan": scan, "plan": plan,
         "execution": result, "after": after}, args.out
    )


def cmd_recover_resume(args):
    body = _load_body(args)
    ledger = _open_ledger(args, create=False)
    scan = ledger.recovery_scan()
    run_id = _need(body, "run_id")
    result = resume_run(ledger, run_id)
    after = ledger.status()
    ledger.close()
    return _emit(
        {"ok": True, "recovery_scan": scan, "resume": result,
         "after": after}, args.out
    )


def cmd_make_fixtures(args):
    body = _load_body(args)
    target = body.get("out_dir") or (
        os.path.join(os.getcwd(), "fixtures_out")
    )
    written = fixtures.write_fixture_files(target)
    if body.get("with_sample_db"):
        db_path = os.path.join(target, "sample_ledger.sqlite3")
        info = fixtures.build_sample_ledger(db_path)
        written.append(db_path)
        return _emit(
            {"ok": True, "fixture_dir": target, "files": written,
             "sample_ledger": info}, args.out
        )
    return _emit(
        {"ok": True, "fixture_dir": target, "files": written}, args.out
    )


def cmd_crash_run(args):
    body = _load_body(args)
    name = _need(body, "scenario")
    if name not in fixtures.CRASH_SCENARIOS:
        raise LedgerError(
            "BAD_INPUT",
            f"未知崩溃场景: {name}",
            {"available": list(fixtures.CRASH_SCENARIOS)},
        )
    ledger = _open_ledger(args)
    # 硬退出由 scenario.run_steps 内部 os._exit 完成，
    # 退出码 fixtures.CRASH_EXIT_CODE；先打印一行进度到 stderr
    sys.stderr.write(
        f"[crash-run] scenario={name} db={ledger.path}\n"
    )
    sys.stderr.flush()
    trace = run_named_crash_scenario(ledger, name)
    ledger.close()
    # 未配置实际崩溃点（理论上不会发生）时正常返回
    return _emit({"ok": True, "trace": trace}, args.out)


def cmd_shared_scenario(args):
    ledger = _open_ledger(args)
    trace = run_shared_source_scenario(ledger)
    snapshot = ledger.snapshot()
    ledger.close()
    return _emit(
        {"ok": True,
         "scenario_id": fixtures.SHARED_SOURCE_SCENARIO["scenario_id"],
         "trace": trace, "snapshot": snapshot}, args.out
    )


# ----------------------------------------------------------------------
# 参数解析
# ----------------------------------------------------------------------
def build_parser():
    parser = argparse.ArgumentParser(
        prog="coldledger",
        description="本地审阅工位可撤销文件凭证模拟（离线、合成数据）",
    )
    # 通用参数同时挂在主解析器和每个子解析器上：
    # 既支持 `run.py --db X init`，也支持 `run.py init --db X`
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--db", help="SQLite 台账文件路径")
    common.add_argument("--input", help="UTF-8 JSON 请求体文件")
    common.add_argument("--out", help="响应 JSON 输出文件")
    sub = parser.add_subparsers(dest="cmd", required=True)

    handlers = {
        "init": cmd_init,
        "register-source": cmd_register_source,
        "register-policy": cmd_register_policy,
        "register-approver": cmd_register_approver,
        "prepare": cmd_prepare,
        "commit": cmd_commit,
        "publish": cmd_publish,
        "open": cmd_open,
        "revoke": cmd_revoke,
        "status": cmd_status,
        "get-receipt": cmd_get_receipt,
        "get-digest": cmd_get_digest,
        "readable": cmd_readable,
        "events": cmd_events,
        "snapshot": cmd_snapshot,
        "recovery-scan": cmd_recovery_scan,
        "export-case-log": cmd_export_case_log,
        "replay": cmd_replay,
        "recover-plan": cmd_recover_plan,
        "recover-apply": cmd_recover_apply,
        "recover-resume": cmd_recover_resume,
        "make-fixtures": cmd_make_fixtures,
        "crash-run": cmd_crash_run,
        "shared-scenario": cmd_shared_scenario,
    }
    for name in handlers:
        sub.add_parser(name, parents=[common])
    return parser, handlers


def main(argv=None):
    parser, handlers = build_parser()
    try:
        args = parser.parse_args(argv)
    except SystemExit as exc:
        return EXIT_USAGE if exc.code else EXIT_OK
    try:
        return handlers[args.cmd](args)
    except LedgerError as exc:
        sys.stdout.buffer.write(
            json.dumps(exc.to_dict(), ensure_ascii=False,
                       indent=2).encode("utf-8")
        )
        sys.stdout.buffer.write(b"\n")
        return EXIT_BUSINESS
    except (FileNotFoundError, json.JSONDecodeError) as exc:
        err = {"ok": False, "error": {
            "code": "IO_ERROR", "message": str(exc)}}
        sys.stdout.buffer.write(
            json.dumps(err, ensure_ascii=False, indent=2).encode("utf-8")
        )
        sys.stdout.buffer.write(b"\n")
        return EXIT_USAGE


if __name__ == "__main__":
    sys.exit(main())
