"""标识、摘要与规范化 JSON。

设计要点：
- 派生摘要 ID、回执 ID 是确定性的：同样的输入永远得到同样的 ID，
  便于跨进程核对与 unittest 逐状态比对。
- 写操作 ID、打开记录 ID 带时间前缀并含随机熵，保证进程内/进程间唯一。
- 所有哈希走同一套规范化 JSON，字段顺序差异不会改变摘要。
"""

import hashlib
import json
import secrets
from datetime import datetime, timezone


def canonical(obj):
    """规范化 JSON 字符串：排序键、紧凑分隔、ASCII 安全转义。"""
    return json.dumps(
        obj, sort_keys=True, separators=(",", ":"), ensure_ascii=True
    )


def sha256_hex(obj):
    """对任意可 JSON 化对象计算 SHA-256 十六进制摘要。"""
    return hashlib.sha256(canonical(obj).encode("utf-8")).hexdigest()


def short_hash(obj, length=16):
    """取 SHA-256 前 length 个十六进制字符，用作确定性短标识。"""
    return sha256_hex(obj)[:length]


def now_iso():
    """UTC 微秒级 ISO-8601 时间戳。"""
    return datetime.now(timezone.utc).isoformat(timespec="microseconds")


def digest_id(source_id, partition, round_no):
    """派生摘要 ID：由源 ID、分区、轮次确定性派生。"""
    return "dg_" + short_hash(
        ["digest", source_id, partition, int(round_no)]
    )


def receipt_id(write_id):
    """回执 ID：由写操作 ID 确定性派生，同一写操作回执 ID 恒定。"""
    return "rc_" + short_hash(["receipt", write_id])


def new_id(prefix):
    """生成带 UTC 时间前缀的唯一 ID（可粗略按时间排序）。"""
    stamp = datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S%f")
    return f"{prefix}_{stamp}_{secrets.token_hex(3)}"


def hash_text(text):
    """对文本内容计算 SHA-256。"""
    return hashlib.sha256(text.encode("utf-8")).hexdigest()
