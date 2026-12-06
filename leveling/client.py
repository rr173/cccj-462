"""测试与演示用的最小 HTTP 客户端（只用标准库）。"""

import json
import urllib.error
import urllib.request


class Response:
    def __init__(self, status, payload):
        self.status = status
        self.payload = payload

    @property
    def ok(self):
        return 200 <= self.status < 300

    def __getitem__(self, key):
        return self.payload[key]

    def get(self, key, default=None):
        return self.payload.get(key, default)

    def __repr__(self):
        return f"Response({self.status}, {self.payload!r})"


def call(base, method, path, body=None, timeout=10.0):
    url = base.rstrip("/") + path
    data = None
    headers = {"Accept": "application/json"}
    if body is not None:
        data = json.dumps(body, ensure_ascii=False).encode()
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, method=method, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read()
            return Response(resp.status, json.loads(raw.decode()) if raw else {})
    except urllib.error.HTTPError as exc:
        raw = exc.read()
        try:
            payload = json.loads(raw.decode()) if raw else {}
        except ValueError:
            payload = {"error": "bad_response", "message": raw.decode(errors="replace")}
        return Response(exc.code, payload)


def get(base, path, **kw):
    return call(base, "GET", path, **kw)


def post(base, path, body, **kw):
    return call(base, "POST", path, body, **kw)
