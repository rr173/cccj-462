"""HTTP 服务：JSON 收付、统一错误、请求串行化。"""

import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, unquote, urlsplit

from .errors import ApiError


class App:
    """一个进程一个 App：一个服务面 + 一把锁。

    服务本身持有一个 SQLite 连接；HTTP 线程池并发进来时，由这把锁把请求
    串行化，避免同一连接被多线程同时使用，也让“办结动作”天然原子。
    """

    def __init__(self, service, name):
        self.service = service
        self.name = name
        self.lock = threading.RLock()

    def dispatch(self, method, path, query, body):
        handler = getattr(self.service, "handle", None)
        if handler is None:
            raise ApiError(404, "not_found", "无此服务")
        return handler(method, path, query, body)


def make_handler(app, logger=None, access_log=True):
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"
        server_version = "LevelingHTTP/1.0"

        def log_message(self, fmt, *args):
            if logger:
                logger(f"[{app.name}] {self.address_string()} {fmt % args}")

        def _send(self, status, payload):
            data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            try:
                self.send_response(status)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Content-Length", str(len(data)))
                self.send_header("Cache-Control", "no-store")
                self.end_headers()
                self.wfile.write(data)
            except (BrokenPipeError, ConnectionResetError):
                # 对端已经放弃等待（例如失联探测）；安静收尾
                self.close_connection = True

        def _read_body(self):
            try:
                length = int(self.headers.get("Content-Length") or 0)
            except ValueError:
                raise ApiError(400, "invalid_length", "Content-Length 不是整数")
            if length <= 0:
                return {}
            raw = self.rfile.read(length)
            try:
                parsed = json.loads(raw.decode("utf-8"))
            except (ValueError, UnicodeDecodeError):
                raise ApiError(400, "invalid_json", "请求体不是合法的 JSON")
            if not isinstance(parsed, dict):
                raise ApiError(400, "invalid_body", "请求体必须是 JSON 对象")
            return parsed

        def _query(self):
            parts = urlsplit(self.path)
            return {k: (v[0] if v else "") for k, v in parse_qs(parts.query).items()}

        def _handle(self, method):
            parts = urlsplit(self.path)
            path = unquote(parts.path)
            try:
                body = self._read_body() if method in ("POST", "PUT", "PATCH") else {}
                query = self._query()
                with app.lock:
                    status, payload = app.dispatch(method, path, query, body)
                self._send(status or 200, payload)
            except ApiError as exc:
                self._send(exc.status, exc.to_payload())
            except Exception as exc:  # pragma: no cover - 兜底，避免连接悬挂
                if access_log and logger:
                    logger(f"[{app.name}] internal error on {self.path}: {exc!r}")
                self._send(500, {"error": "internal_error", "message": str(exc)})

        def do_GET(self):
            self._handle("GET")

        def do_POST(self):
            self._handle("POST")

    return Handler


def serve(app, host, port, logger=None):
    httpd = ThreadingHTTPServer((host, port), make_handler(app, logger))
    httpd.daemon_threads = True
    return httpd


def run_forever(httpd):
    httpd.serve_forever()
