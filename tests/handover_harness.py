"""控制权交接测试夹具：两台调度台（各用自己的 SQLite 库）+ 共用的现场站。

现场站沿用各自的进程与数据库，交接过程中不重新登记、不 reinit；
``FaultRelay`` 可以在两台调度台之间的 HTTP 链路上丢请求/丢响应，
用来确定性地制造“交接确认丢失”和取消/提交竞争。
"""

import json
import os
import shutil
import socket
import tempfile
import threading
import time
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit

from leveling import cli, client
from leveling.web import serve


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def wait_until(predicate, tries=200, delay=0.02):
    last = None
    for _ in range(tries):
        last = predicate()
        if last:
            return last
        time.sleep(delay)
    return last


class FaultRelay:
    """把收到的请求转发给 target；hook 可返回 drop_request/drop_response。"""

    def __init__(self, target, hook=None):
        self.target = target.rstrip("/")
        self.hook = hook or (lambda method, path, body: "forward")
        self.httpd = ThreadingHTTPServer(("127.0.0.1", 0), self._handler_factory())
        self.httpd.daemon_threads = True
        self.url = f"http://127.0.0.1:{self.httpd.server_address[1]}"
        self.thread = threading.Thread(target=self.httpd.serve_forever, daemon=True)
        self.thread.start()

    def _handler_factory(self):
        relay = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *args):
                pass

            def _proxy(self, method):
                length = int(self.headers.get("Content-Length") or 0)
                body = self.rfile.read(length) if length else b""
                try:
                    action = relay.hook(method, self.path, body)
                except Exception:
                    action = "forward"
                if action == "drop_request":
                    payload = json.dumps({"error": "relay_drop_request"}).encode()
                    self.send_response(503)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(payload)))
                    self.end_headers()
                    self.wfile.write(payload)
                    return
                parts = urlsplit(relay.target)
                conn = http_client_connection(parts)
                headers = {k: v for k, v in self.headers.items()
                           if k.lower() not in ("host", "content-length", "connection")}
                conn.request(method, self.path, body=body if body else None, headers=headers)
                resp = conn.getresponse()
                data = resp.read()
                if action == "drop_response":
                    # 上游已处理，但把响应在回程上丢掉：客户端只看到连接结束。
                    self.close_connection = True
                    conn.close()
                    return
                self.send_response(resp.status)
                for key, value in resp.getheaders():
                    if key.lower() in ("transfer-encoding", "connection", "content-length"):
                        continue
                    self.send_header(key, value)
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)
                conn.close()

            def do_POST(self):
                self._proxy("POST")

            def do_GET(self):
                self._proxy("GET")

        return Handler

    def close(self):
        try:
            self.httpd.shutdown()
            self.httpd.server_close()
        except Exception:
            pass


def http_client_connection(parts):
    import http.client
    if parts.scheme == "https":
        return http.client.HTTPSConnection(parts.hostname, parts.port or 443, timeout=10)
    return http.client.HTTPConnection(parts.hostname, parts.port or 80, timeout=10)


class HandoverLab:
    def __init__(self, codes=("A", "B"), desk_ids=None):
        self.root = tempfile.mkdtemp(prefix="handover-lab-")
        self.codes = list(codes)
        self.dispatches = {}
        self.stations = {}
        self.relays = []
        ids = desk_ids or {"d1": "DESK-WAREHOUSE", "d2": "DESK-LOADING"}
        self._start_dispatch("d1", ids.get("d1", "DESK-WAREHOUSE"), "库房调度台")
        self._start_dispatch("d2", ids.get("d2", "DESK-LOADING"), "装车区调度台")
        for code in self.codes:
            self._add_station(code)

    # ---- 进程内服务（各自独立 SQLite 文件与 HTTP 端口） ----

    def _start_dispatch(self, key, desk_id, desk_name):
        ddir = os.path.join(self.root, key)
        os.makedirs(ddir, exist_ok=True)
        db = os.path.join(ddir, "dispatch.sqlite3")
        port = free_port()
        app = cli.dispatch_app(db, desk_id=desk_id, desk_name=desk_name)
        httpd = cli.start_server(app, "127.0.0.1", port, verbose=False)
        url = f"http://127.0.0.1:{httpd.server_address[1]}"
        app.service.public_url = url
        self.dispatches[key] = {"app": app, "httpd": httpd, "url": url, "db": db,
                                "desk_id": desk_id, "desk_name": desk_name, "port": port}
        return url

    def _add_station(self, code):
        base = os.path.join(self.root, "stations", code)
        os.makedirs(base, exist_ok=True)
        db = os.path.join(base, f"{code}.sqlite3")
        port = free_port()
        app = cli.station_app(db, f"http://127.0.0.1:{port}")
        httpd = cli.start_server(app, "127.0.0.1", port, verbose=False)
        url = f"http://127.0.0.1:{httpd.server_address[1]}"
        app.service.public_url = url
        self.stations[code] = {"app": app, "httpd": httpd, "url": url, "db": db}
        return url

    def stop_dispatch(self, key):
        info = self.dispatches[key]
        info["httpd"].shutdown()
        info["httpd"].server_close()
        info["stopped"] = True

    def restart_dispatch(self, key):
        """用同一个库、同一个端口重新起调度台（模拟重启后查询/重试收敛）。"""
        info = self.dispatches[key]
        try:
            info["httpd"].shutdown()
            info["httpd"].server_close()
        except Exception:
            pass
        app = cli.dispatch_app(info["db"], desk_id=info["desk_id"],
                               desk_name=info["desk_name"], public_url=info["url"])
        httpd = serve(app, "127.0.0.1", info["port"])
        httpd.daemon_threads = True
        threading.Thread(target=httpd.serve_forever, daemon=True).start()
        info["app"] = app
        info["httpd"] = httpd
        info["stopped"] = False
        app.service.public_url = info["url"]
        return info["url"]

    def stop_station(self, code):
        info = self.stations[code]
        info["httpd"].shutdown()
        info["httpd"].server_close()

    def restart_station(self, code):
        info = self.stations[code]
        try:
            info["httpd"].shutdown()
            info["httpd"].server_close()
        except Exception:
            pass
        app = cli.station_app(info["db"], info["url"])
        httpd = serve(app, "127.0.0.1", urlsplit(info["url"]).port)
        httpd.daemon_threads = True
        threading.Thread(target=httpd.serve_forever, daemon=True).start()
        info["app"] = app
        info["httpd"] = httpd
        app.service.public_url = info["url"]

    def add_relay(self, target_key_or_url, hook=None):
        target = (self.dispatches[target_key_or_url]["url"]
                  if target_key_or_url in self.dispatches else target_key_or_url)
        relay = FaultRelay(target, hook)
        self.relays.append(relay)
        return relay

    def set_dispatch_public_url(self, key, url):
        self.dispatches[key]["app"].service.public_url = url

    # ---- HTTP 便捷调用 ----

    def d(self, key, method, path, body=None, timeout=10.0):
        return client.call(self.dispatches[key]["url"], method, path, body, timeout=timeout)

    def dget(self, key, path):
        return self.d(key, "GET", path)

    def dpost(self, key, path, body):
        return self.d(key, "POST", path, body)

    def st(self, code, method, path, body=None):
        return client.call(self.stations[code]["url"], method, path, body)

    def sget(self, code, path):
        return self.st(code, "GET", path)

    def spost(self, code, path, body):
        return self.st(code, "POST", path, body)

    def station_height(self, code):
        return self.stations[code]["app"].service.height()

    def station_control(self, code):
        return self.stations[code]["app"].service.control_info()

    # ---- 业务编排 ----

    def register(self, specs=None, constraints=None, giver="d1", op_id="init", h_default=10):
        specs = specs or {code: {"machine_lo": 0, "machine_hi": 20, "initial_h": h_default}
                          for code in self.codes}
        body = {"op_id": op_id, "constraints": constraints or [], "supports": []}
        for code, spec in specs.items():
            body["supports"].append(dict(spec, code=code, url=self.stations[code]["url"]))
        r = self.dpost(giver, "/supports", body)
        assert r.ok, r.payload
        for code, spec in specs.items():
            h = spec.get("initial_h", h_default)
            rr = self.spost(code, "/station/reinit",
                            {"support": code, "dispatch_url": self.dispatches[giver]["url"], "h": h})
            assert rr.ok, rr.payload
        return r

    def create_handover(self, giver, receiver, op_id, receiver_url=None, cradle_id="default"):
        body = {"op_id": op_id, "cradle_id": cradle_id,
                "receiver_url": receiver_url or self.dispatches[receiver]["url"],
                "receiver_id": self.dispatches[receiver]["desk_id"],
                "receiver_name": self.dispatches[receiver]["desk_name"]}
        r = self.dpost(giver, "/handovers", body)
        assert r.status == 202, r.payload
        return r.payload["handover"]["handover_id"]

    def handover_view(self, key, hid):
        return self.dget(key, f"/handovers/{hid}").payload["handover"]

    def wait_handover(self, key, hid, states, tries=200, delay=0.02):
        if isinstance(states, str):
            states = (states,)
        return wait_until(
            lambda: (lambda v: v if v["state"] in states else None)(
                self.handover_view(key, hid)),
            tries=tries, delay=delay)

    def settle_license(self, giver, permit_no, end_op, code=None):
        """签发后领取/（可选）移动并结束许可，等调度台确认办结。"""
        r = self.dpost(giver, f"/licenses/{permit_no}", {"op_id": end_op, "mode": "end"})
        assert r.status == 202, r.payload
        for _ in range(100):
            op = self.dget(giver, f"/ops/{end_op}").payload
            if op["status"] != "pending":
                return op
            self.dpost(giver, "/messages", {})
            time.sleep(0.02)
        return self.dget(giver, f"/ops/{end_op}").payload

    def close(self):
        for relay in self.relays:
            relay.close()
        for key, info in self.dispatches.items():
            try:
                info["httpd"].shutdown()
                info["httpd"].server_close()
            except Exception:
                pass
        for info in self.stations.values():
            try:
                info["httpd"].shutdown()
                info["httpd"].server_close()
            except Exception:
                pass
        shutil.rmtree(self.root, ignore_errors=True)


def raw_post(base_url, path, body, timeout=5.0):
    """测试脚本直接向某台协议端点发原始信封（模拟延迟/乱序到达的消息）。"""
    return client.call(base_url, "POST", path, body, timeout=timeout)
