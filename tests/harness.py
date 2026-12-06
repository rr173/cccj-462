"""进程内集成测试夹具：一个调度台 + 若干现场站，每个服务各用一个 SQLite 文件。"""

import os
import shutil
import tempfile

from leveling import cli, client


class Ignored(Exception):
    def __init__(self, response):
        self.response = response


def must_ok(response):
    if not response.ok:
        raise AssertionError(f"期望成功，实际 {response.status}: {response.payload}")
    return response


def dead_url(code, n):
    return f"http://127.0.0.1:1/{code}-{n}"


def start_dispatch_only(verbose=False):
    """只要一个调度台：现场站完全由测试自行模拟（含消息投递）。"""
    root = tempfile.mkdtemp(prefix="leveling-dispatch-")
    ddir = os.path.join(root, "dispatch")
    os.makedirs(ddir)
    db = os.path.join(ddir, "dispatch.sqlite3")
    app = cli.dispatch_app(db)
    httpd = cli.start_server(app, "127.0.0.1", 0, verbose)
    cluster = Cluster(root, f"http://127.0.0.1:{httpd.server_address[1]}", httpd)
    cluster.dispatch_info = {"db": db, "httpd": httpd}
    return cluster


def start_cluster(stations, dispatch_port=0, verbose=False):
    """stations: {code: {"machine_lo":.., "machine_hi":.., "initial_h":..}}"""
    root = tempfile.mkdtemp(prefix="leveling-test-")
    ddir = os.path.join(root, "dispatch")
    os.makedirs(ddir)
    dispatch = cli.dispatch_app(os.path.join(ddir, "dispatch.sqlite3"))
    dhttpd = cli.start_server(dispatch, "127.0.0.1", dispatch_port, verbose)
    dispatch_url = f"http://127.0.0.1:{dhttpd.server_address[1]}"

    cluster = Cluster(root, dispatch_url, dhttpd)
    cluster.dispatch_info = {"db": os.path.join(ddir, "dispatch.sqlite3"), "httpd": dhttpd}
    for code in stations:
        cluster.add_station(code)
    return cluster


class Cluster:
    def __init__(self, root, dispatch_url, dispatch_httpd):
        self.root = root
        self.dispatch_url = dispatch_url
        self.dispatch_httpd = dispatch_httpd
        self.stations = {}
        self.base_urls = {}
        self.updates = {}
        self.dispatch_info = None

    def add_station(self, code):
        base = os.path.join(self.root, "stations", code)
        os.makedirs(base, exist_ok=True)
        db = os.path.join(base, f"{code}.sqlite3")
        probe = cli.station_app(db, "http://127.0.0.1:1")
        httpd = cli.start_server(probe, "127.0.0.1", 0)
        url = f"http://127.0.0.1:{httpd.server_address[1]}"
        # 让现场站知道自己的对外地址，回报调度台时带上
        probe.service.public_url = url
        self.stations[code] = {"app": probe, "httpd": httpd, "url": url, "db": db}
        self.base_urls[code] = url
        self.updates[code] = 0
        return self.stations[code]

    def rewrite_url(self, code, url):
        info = self.stations[code]
        info["app"].service.public_url = url
        # 站端回报用的调度台地址保持不变；变的是它在调度台眼里的可达地址
        self.updates[code] = self.updates.get(code, 0) + 1
        self.dpost("/redirect", {"op_id": f"redirect-{code}-{self.updates[code]}",
                                 "station": code, "url": url})
        info["url"] = url

    # -------- 便捷调用 --------

    def d(self, method, path, body=None):
        return client.call(self.dispatch_url, method, path, body)

    def dget(self, path):
        return client.get(self.dispatch_url, path)

    def dpost(self, path, body):
        return client.post(self.dispatch_url, path, body)

    def st(self, code, method, path, body=None):
        return client.call(self.stations[code]["url"], method, path, body)

    def url(self, code):
        return self.stations[code]["url"]

    def register(self, op_id="init", supports=None, constraints=None, configure=True):
        supports = supports or {}
        body = {"op_id": op_id, "constraints": constraints or [], "supports": []}
        for code, spec in supports.items():
            body["supports"].append(dict(spec, code=code, url=self.url(code)))
        r = self.dpost("/supports", body)
        must_ok(r)
        if configure:
            for code, spec in supports.items():
                self.configure_station(code, spec["initial_h"])
        return r

    def configure_station(self, code, h):
        r = self.st(code, "POST", "/station/reinit",
                    {"support": code, "dispatch_url": self.dispatch_url, "h": h})
        return must_ok(r)

    def blackhole(self, code, *peers):
        """让调度台暂时找不到 code（及可选的 peer），站端本机仍在线，可继续本地微调。"""
        self.rewrite_url(code, dead_url(code, self.updates.get(code, 0) + 1))
        for peer in peers:
            self.rewrite_url(peer, dead_url(peer, self.updates.get(peer, 0) + 1))

    def unblackhole(self, *ignored):
        for code, url in self.base_urls.items():
            self.rewrite_url(code, url)

    def redeliver(self):
        """把队列里的消息全部重发（等价于调度台周期重发）。"""
        r = self.dpost("/messages", {})
        must_ok(r)
        return r.payload

    def stop_station(self, code):
        self.stations[code]["httpd"].shutdown()
        self.stations[code]["httpd"].server_close()

    def start_station(self, code):
        info = self.stations[code]
        app = info["app"]
        from leveling.web import serve
        httpd = serve(app, "127.0.0.1", 0)
        info["httpd"] = httpd
        import threading
        threading.Thread(target=httpd.serve_forever, daemon=True).start()
        new_url = f"http://127.0.0.1:{httpd.server_address[1]}"
        app.service.public_url = new_url
        self.base_urls[code] = new_url
        # 调度台需要知道恢复后的新地址才能继续投递
        self.rewrite_url(code, new_url)
        return info["url"]

    def stop_dispatch(self):
        self.dispatch_httpd.shutdown()
        self.dispatch_httpd.server_close()

    def restart_dispatch(self):
        info = self.dispatch_info
        from leveling.web import serve
        import threading
        app = cli.dispatch_app(info["db"])
        httpd = serve(app, "127.0.0.1", 0)
        info["httpd"] = httpd
        threading.Thread(target=httpd.serve_forever, daemon=True).start()
        self.dispatch_url = f"http://127.0.0.1:{httpd.server_address[1]}"
        self.dispatch_httpd = httpd
        # 现场站要重新指向新的调度台地址
        for code in self.stations:
            self.stations[code]["app"].service.dispatch_url = lambda: self.dispatch_url
        return self.dispatch_url

    def close(self):
        try:
            self.dispatch_httpd.shutdown()
            self.dispatch_httpd.server_close()
        except Exception:
            pass
        for info in self.stations.values():
            try:
                info["httpd"].shutdown()
                info["httpd"].server_close()
            except Exception:
                pass
        shutil.rmtree(self.root, ignore_errors=True)
