"""错误类型与统一错误载荷。"""


class ApiError(Exception):
    """可预期的接口错误：会被转换成 JSON 响应，不会让事务半途提交。"""

    def __init__(self, status, code, message, details=None, extra=None):
        super().__init__(message)
        self.status = status
        self.code = code
        self.message = message
        self.details = details
        self.extra = extra or {}

    def to_payload(self):
        payload = {"error": self.code, "message": self.message}
        if self.details is not None:
            payload["details"] = self.details
        payload.update(self.extra)
        return payload
