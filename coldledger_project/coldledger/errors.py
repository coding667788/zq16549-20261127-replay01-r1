"""统一错误类型与错误码，CLI 据此输出结构化 JSON 错误。"""


class LedgerError(Exception):
    """所有可预期业务错误的基类，携带稳定错误码。"""

    def __init__(self, code, message, details=None):
        super().__init__(message)
        self.code = code
        self.message = message
        self.details = details or {}

    def to_dict(self):
        return {
            "ok": False,
            "error": {
                "code": self.code,
                "message": self.message,
                "details": self.details,
            },
        }


# 错误码常量，避免在各处散落字符串
CODE_NOT_FOUND = "NOT_FOUND"
CODE_CONFLICT = "CONFLICT"
CODE_BAD_STATE = "BAD_STATE"
CODE_BAD_INPUT = "BAD_INPUT"
CODE_REVOKED = "SOURCE_REVOKED"
CODE_RECOVERING = "RECOVERING"
CODE_LIMIT = "LIMIT_EXCEEDED"
CODE_CORRUPT = "LEDGER_CORRUPT"
