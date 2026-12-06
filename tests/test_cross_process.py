"""跨进程测试：用 ``python -m leveling.cli`` 真起数据库与 HTTP 服务，模拟调度台重启。"""

import json
import os
import socket
import subprocess
import sys
import tempfile
import time
import unittest
import urllib.error
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def wait_http(url, timeout=10.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with urllib.request.urlopen(url + "/", timeout=0.5) as resp:
                if resp.status == 200:
                    return True
        except (urllib.error.URLError, OSError):
            time.sleep(0.05)
    return False


def request(base, method, path, body=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(base + path, data=data, method=method,
                                 headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            return resp.status, json.loads(resp.read().decode())
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read().decode())


class Process:
    def __init__(self, args, cwd=ROOT):
        self.proc = subprocess.Popen(
            [sys.executable, "-m", "leveling.cli", *args],
            cwd=cwd, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            env=dict(os.environ, PYTHONPATH=ROOT),
        )

    def stop(self):
        if self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.proc.kill()
        for stream in (self.proc.stdout, self.proc.stderr):
            if stream is not None:
                stream.close()
        return self.proc.poll()


class CrossProcessTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="leveling-proc-")
        self.procs = []
        self.dport = free_port()
        self.sport = free_port()
        self.dbase = f"http://127.0.0.1:{self.dport}"
        self.sbase = f"http://127.0.0.1:{self.sport}"
        self.start_dispatch()
        self.start_station(10)

    def start_dispatch(self):
        self.dproc = Process(["dispatch", "--database", os.path.join(self.tmp, "dispatch", "d.sqlite3"),
                              "--port", str(self.dport)])
        self.procs.append(self.dproc)
        self.assertTrue(wait_http(self.dbase), "调度台未启动")

    def start_station(self, height):
        db = os.path.join(self.tmp, "station", "A.sqlite3")
        self.sproc = Process(["station", "--database", db, "--port", str(self.sport),
                              "--public-url", self.sbase])
        self.procs.append(self.sproc)
        self.assertTrue(wait_http(self.sbase), "现场站未启动")
        status, payload = request(self.sbase, "POST", "/station/reinit", {
            "support": "A", "dispatch_url": self.dbase, "h": height})
        self.assertEqual(status, 200, payload)

    def tearDown(self):
        for proc in self.procs:
            proc.stop()

    def test_cli_restart_keeps_license_and_reports(self):
        status, reg = request(self.dbase, "POST", "/supports", {
            "op_id": "init",
            "supports": [{"code": "A", "machine_lo": 0, "machine_hi": 20,
                          "initial_h": 10, "url": self.sbase}],
            "constraints": []})
        self.assertEqual(status, 200, reg)
        status, lic = request(self.dbase, "POST", "/licenses", {
            "op_id": "L1", "support": "A", "lo": 9, "hi": 11})
        self.assertEqual(status, 200, lic)
        permit = lic["license"]["permit_no"]
        status, claimed = request(self.sbase, "POST", "/station/claim",
                                  {"op_id": "c1", "permit_no": permit})
        self.assertEqual(status, 200, claimed)
        status, moved = request(self.sbase, "POST", "/station/move",
                                {"op_id": "m1", "permit_no": permit, "target_h": 11})
        self.assertEqual(status, 200, moved)
        # 让调度台从磁盘重新打开同一个库
        self.dproc.stop()
        self.start_dispatch()
        status, state = request(self.dbase, "GET", "/state")
        self.assertEqual(status, 200)
        support = state["supports"][0]
        self.assertEqual(support["last_verified_h"], 11)
        self.assertEqual(support["license_occupancy"], [9, 11])
        self.assertEqual(support["license"]["status"], "active")
        # 现场站也重启（沿用同一个库，不再 reinit），仍然记得本地高度和许可
        self.sproc.stop()
        self.sproc = Process(["station", "--database", os.path.join(self.tmp, "station", "A.sqlite3"),
                              "--port", str(self.sport), "--public-url", self.sbase])
        self.procs.append(self.sproc)
        self.assertTrue(wait_http(self.sbase), "现场站未重新启动")
        status, st = request(self.sbase, "GET", "/station")
        self.assertEqual(status, 200)
        self.assertEqual(st["height"], 11)
        self.assertEqual(st["permits"][0]["status"], "active")
        self.assertEqual(len(st["permits"]), 1)

    def test_offline_station_keeps_moving_and_reports_on_reconnect(self):
        status, reg = request(self.dbase, "POST", "/supports", {
            "op_id": "init",
            "supports": [{"code": "A", "machine_lo": 0, "machine_hi": 20,
                          "initial_h": 10, "url": self.sbase}],
            "constraints": []})
        self.assertEqual(status, 200, reg)
        status, lic = request(self.dbase, "POST", "/licenses", {
            "op_id": "L1", "support": "A", "lo": 5, "hi": 15})
        permit = lic["license"]["permit_no"]
        request(self.sbase, "POST", "/station/claim", {"op_id": "c1", "permit_no": permit})
        # 现场站整进程退出：调度台随后签出的动作只能排队
        self.sproc.stop()
        status, moved_dispatch = request(self.dbase, "POST", "/licenses", {
            "op_id": "L2", "support": "A", "lo": 5, "hi": 15})
        self.assertEqual(status, 409)  # 同一支点仍有未结束的许可
        # 站端离线时，它的本地库仍可被现场面板继续微调（另起进程操作同一库）
        script = (
            "from leveling.station import StationService;"
            "from leveling.store import open_database;"
            f"c=open_database({os.path.join(self.tmp, 'station', 'A.sqlite3')!r});"
            "s=StationService(c);"
            f"print(s.move({{'op_id':'local-1','target_h':9,'permit_no':{permit!r}}})[1]['height'])"
        )
        out = subprocess.run([sys.executable, "-c", script], cwd=ROOT,
                             env=dict(os.environ, PYTHONPATH=ROOT),
                             capture_output=True, text=True, timeout=20)
        self.assertEqual(out.returncode, 0, out.stderr)
        self.assertEqual(out.stdout.strip().splitlines()[-1], "9")
        # 站端重新上线：未回报的事件自动补推给调度台
        self.sproc = Process(["station", "--database", os.path.join(self.tmp, "station", "A.sqlite3"),
                              "--port", str(self.sport), "--public-url", self.sbase])
        self.procs.append(self.sproc)
        self.assertTrue(wait_http(self.sbase))
        request(self.sbase, "POST", "/station/sync", {})
        deadline = time.time() + 3
        while time.time() < deadline:
            status, state = request(self.dbase, "GET", "/state")
            support = state["supports"][0]
            if support["last_verified_h"] == 9:
                break
            time.sleep(0.05)
        self.assertEqual(support["last_verified_h"], 9)
        self.assertEqual(support["license_occupancy"], [5, 15])

    def test_each_service_has_its_own_database_file(self):
        dispatch_db = os.path.join(self.tmp, "dispatch", "d.sqlite3")
        station_db = os.path.join(self.tmp, "station", "A.sqlite3")
        self.assertTrue(os.path.exists(dispatch_db))
        self.assertTrue(os.path.exists(station_db))
        self.assertNotEqual(os.path.abspath(dispatch_db), os.path.abspath(station_db))


if __name__ == "__main__":
    unittest.main()
