"""跨进程交接测试：真起两台调度台与两个现场站进程，各用各的 SQLite 库。

演示题目要求的端到端主线：
1. 库房调度台 d1 把整台托台交给装车区调度台 d2（接收台确认、提交、收敛）；
2. 旧台 d1 进程真正退出（关机）后，d2 仍经 HTTP 指挥原现场站：
   签发普通行程许可、站端移动、确认回报，再跑一张调姿单真实升降；
3. d1 用同一库、同一端口重启后可查询旧交接进度与旧操作；
4. d2 再办一次交接把托台交回 d1（另办一张单），现场站切回 d1；
5. 交回后迟到的旧代次回报/指令被隔离，d1 继续指挥现场站。

故障（确认丢失、取消竞争）的确定性注入在 tests/test_handover.py 中覆盖。
"""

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


def request(base, method, path, body=None, timeout=5.0):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        base + path, data=data, method=method,
        headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, json.loads(resp.read().decode())
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read().decode())


def poll(predicate, timeout=15.0, interval=0.1):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        last = predicate()
        if last:
            return last
        time.sleep(interval)
    return last


class Process:
    def __init__(self, args):
        self.proc = subprocess.Popen(
            [sys.executable, "-m", "leveling.cli", *args],
            cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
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


class HandoverCrossProcessTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="handover-proc-")
        self.procs = []
        self.d1port = free_port()
        self.d2port = free_port()
        self.sAport = free_port()
        self.sBport = free_port()
        self.d1 = f"http://127.0.0.1:{self.d1port}"
        self.d2 = f"http://127.0.0.1:{self.d2port}"
        self.sA = f"http://127.0.0.1:{self.sAport}"
        self.sB = f"http://127.0.0.1:{self.sBport}"
        self.d1db = os.path.join(self.tmp, "d1", "dispatch.sqlite3")
        self.d2db = os.path.join(self.tmp, "d2", "dispatch.sqlite3")
        self.sAdb = os.path.join(self.tmp, "stations", "A.sqlite3")
        self.sBdb = os.path.join(self.tmp, "stations", "B.sqlite3")
        self._start_d1()
        self._start_d2()
        self._start_station("A", self.sAdb, self.sAport, self.sA, 10)
        self._start_station("B", self.sBdb, self.sBport, self.sB, 10)
        # d1 登记整套托台（A、B 两个支点 + 差高约束），站端对到初始高度
        status, reg = request(self.d1, "POST", "/supports", {
            "op_id": "init",
            "supports": [
                {"code": "A", "machine_lo": 0, "machine_hi": 20, "initial_h": 10, "url": self.sA},
                {"code": "B", "machine_lo": 0, "machine_hi": 20, "initial_h": 10, "url": self.sB},
            ],
            "constraints": [{"a": "A", "b": "B", "max_diff": 6}],
        })
        self.assertEqual(status, 200, reg)

    def _start_d1(self):
        self.d1proc = Process([
            "dispatch", "--database", self.d1db, "--port", str(self.d1port),
            "--desk-id", "DESK-WAREHOUSE", "--desk-name", "库房调度台",
            "--public-url", self.d1])
        self.procs.append(self.d1proc)
        self.assertTrue(wait_http(self.d1), "d1 未启动")

    def _start_d2(self):
        self.d2proc = Process([
            "dispatch", "--database", self.d2db, "--port", str(self.d2port),
            "--desk-id", "DESK-LOADING", "--desk-name", "装车区调度台",
            "--public-url", self.d2])
        self.procs.append(self.d2proc)
        self.assertTrue(wait_http(self.d2), "d2 未启动")

    def _start_station(self, code, db, port, url, h):
        proc = Process(["station", "--database", db, "--port", str(port),
                        "--public-url", url])
        self.procs.append(proc)
        self.assertTrue(wait_http(url), f"站 {code} 未启动")
        status, payload = request(url, "POST", "/station/reinit",
                                  {"support": code, "dispatch_url": self.d1, "h": h})
        self.assertEqual(status, 200, payload)
        return proc

    def tearDown(self):
        for proc in self.procs:
            try:
                proc.stop()
            except Exception:
                pass

    def _handover(self, giver_base, receiver_base, op_id):
        status, created = request(giver_base, "POST", "/handovers", {
            "op_id": op_id, "receiver_url": receiver_base,
            "receiver_id": "DESK-LOADING" if giver_base == self.d1 else "DESK-WAREHOUSE",
            "receiver_name": "接收台",
        })
        self.assertEqual(status, 202, created)
        hid = created["handover"]["handover_id"]
        # 接收台看到要约并确认接收
        seen = poll(lambda: (lambda r: r[1]["handover"]
                             if r[0] == 200 and r[1]["handover"]["state"] == "offered"
                             else None)(request(receiver_base, "GET", f"/handovers/{hid}")))
        self.assertIsNotNone(seen, "接收台未收到要约")
        status, acc = request(receiver_base, "POST", f"/handovers/{hid}/accept",
                              {"op_id": f"accept-{op_id}"})
        self.assertEqual(status, 200, acc)
        poll(lambda: (lambda v: v if v["handover"]["state"] == "accepted" else None)(
            request(giver_base, "GET", f"/handovers/{hid}")[1]))
        status, com = request(giver_base, "POST", f"/handovers/{hid}/commit",
                              {"op_id": f"commit-{op_id}"})
        self.assertIn(status, (200, 202), com)
        for base in (giver_base, receiver_base):
            final = poll(lambda: (lambda v: v if v["handover"]["state"] == "committed" else None)(
                request(base, "GET", f"/handovers/{hid}")[1]))
            self.assertIsNotNone(final, f"{base} 未收敛 committed")
        return hid

    def test_old_desk_poweroff_new_desk_commands_stations_then_handback_and_late_messages(self):
        # ---------- 第一次交接：d1 -> d2 ----------
        hid1 = self._handover(self.d1, self.d2, "ho-to-loading")
        st, station = request(self.sA, "GET", "/station")
        self.assertEqual(st, 200)
        self.assertEqual(station["control"]["control_epoch"], 2)
        self.assertEqual(station["dispatch_url"], self.d2)
        # d1 已不是控制者
        st, desk = request(self.d1, "GET", "/desk")
        self.assertEqual(desk["cradles"][0]["i_control"], 0)
        self.assertEqual(desk["cradles"][0]["epoch"], 2)

        # ---------- 旧台关机（终止进程） ----------
        self.assertEqual(self.d1proc.stop(), -15)  # SIGTERM 退出
        self.procs.remove(self.d1proc)
        deadline = time.time() + 5
        while time.time() < deadline:
            try:
                urllib.request.urlopen(self.d1 + "/", timeout=0.5)
                time.sleep(0.1)
            except (urllib.error.URLError, OSError):
                break
        else:
            self.fail("旧台 d1 关机后仍可访问")

        # ---------- 新台 d2 实际指挥 A 站：普通行程许可 ----------
        st, lic = request(self.d2, "POST", "/licenses", {
            "op_id": "load-L1", "support": "A", "lo": 10, "hi": 12})
        self.assertEqual(st, 200, lic)
        permit = lic["license"]["permit_no"]
        st, claimed = request(self.sA, "POST", "/station/claim",
                             {"op_id": "claim-load", "permit_no": permit})
        self.assertEqual(st, 200, claimed)
        st, moved = request(self.sA, "POST", "/station/move",
                            {"op_id": "move-load", "target_h": 12, "permit_no": permit})
        self.assertEqual(st, 200, moved)
        self.assertEqual(moved["height"], 12)
        verified = poll(lambda: (lambda s: s if s["last_verified_h"] == 12 else None)(
            next(x for x in request(self.d2, "GET", "/state")[1]["supports"]
                 if x["support"] == "A")))
        self.assertIsNotNone(verified, "d2 未收到 A 站回报的 12")
        # 办结普通许可（交接前不要求，但调姿参与点不能有未结束许可）
        st, end = request(self.d2, "POST", f"/licenses/{permit}",
                          {"op_id": "end-load", "mode": "end"})
        self.assertEqual(st, 202, end)
        poll(lambda: (lambda op: op if op["status"] != "pending" else None)(
            request(self.d2, "GET", "/ops/end-load")[1]))

        # ---------- 新台跑调姿作业，真实驱动 A 站 12 -> 13 ----------
        st, adj = request(self.d2, "POST", "/adjustments", {
            "op_id": "adj-loading", "max_step": 1,
            "points": [{"support": "A", "target_h": 13}]})
        self.assertEqual(st, 202, adj)
        job_id = adj["result"]["job"]["job_id"]
        job = poll(lambda: (lambda j: j if j["status"] in
                            ("completed", "aborted", "failed") else None)(
            request(self.d2, "GET", f"/adjustments/{job_id}")[1]), timeout=20)
        self.assertEqual(job["status"], "completed", job)
        st, sa = request(self.sA, "GET", "/station")
        self.assertEqual(sa["height"], 13)

        # ---------- 旧台用同一库、同一端口重启，查询进度与旧操作 ----------
        self._start_d1()
        st, ho = request(self.d1, "GET", f"/handovers/{hid1}")
        self.assertEqual(st, 200)
        self.assertEqual(ho["handover"]["state"], "committed")
        st, op = request(self.d1, "GET", "/ops/init")
        self.assertEqual(st, 200)
        self.assertEqual(op["op_id"], "init")
        st, op_ho = request(self.d1, "GET", f"/ops/ho-to-loading")
        self.assertEqual(st, 200)
        self.assertEqual(op_ho["status"], "accepted")

        # ---------- 另办一次交接交回原台 d1 ----------
        hid2 = self._handover(self.d2, self.d1, "ho-back")
        st, station = request(self.sA, "GET", "/station")
        self.assertEqual(station["control"]["control_epoch"], 3)
        self.assertEqual(station["dispatch_url"], self.d1)
        st, d1desk = request(self.d1, "GET", "/desk")
        self.assertEqual((d1desk["cradles"][0]["epoch"], d1desk["cradles"][0]["i_control"]),
                         (3, 1))
        st, sup = request(self.d1, "GET", "/supports")
        a = next(s for s in sup["supports"] if s["support"] == "A")
        self.assertEqual(a["last_verified_h"], 13)  # 交接清单携带 d2 结束时高度

        # ---------- 交回后迟到的 d2 期间消息 ----------
        st, rep = request(self.d1, "POST", "/reports", {"station": "A", "events": [
            {"event_id": 7001, "action": "move", "permit_no": "P-D2-LATE",
             "from_h": 13, "to_h": 1, "epoch": 2}]})
        self.assertEqual(st, 200, rep)
        self.assertEqual(rep["acknowledged"][0]["status"], "attributed_past_period")
        st, sup = request(self.d1, "GET", "/supports")
        a = next(s for s in sup["supports"] if s["support"] == "A")
        self.assertEqual(a["last_verified_h"], 13)
        # 迟到的旧代次指令到站被代次闸门拒绝，支点不动
        st, stale = request(self.sA, "POST", "/messages", {
            "op_id": "late-e2-after-return", "kind": "issue", "send_seq": 50,
            "epoch": 2, "permit_no": "P-LATE-RETURN", "support": "A",
            "lo": 0, "hi": 20, "base_h": 13})
        self.assertEqual(st, 200, stale)
        self.assertEqual(stale["outcome"], "stale_epoch")
        st, sa = request(self.sA, "GET", "/station")
        self.assertEqual(sa["height"], 13)
        self.assertNotIn("P-LATE-RETURN", [p["permit_no"] for p in sa["permits"]])

        # ---------- 原台重新实际指挥现场站：新代次许可 + 移动 + 回报 ----------
        st, lic = request(self.d1, "POST", "/licenses", {
            "op_id": "back-L1", "support": "A", "lo": 13, "hi": 14})
        self.assertEqual(st, 200, lic)
        permit_back = lic["license"]["permit_no"]
        request(self.sA, "POST", "/station/claim",
                {"op_id": "claim-back", "permit_no": permit_back})
        st, moved = request(self.sA, "POST", "/station/move",
                            {"op_id": "move-back", "target_h": 14, "permit_no": permit_back})
        self.assertEqual(moved["height"], 14)
        verified = poll(lambda: (lambda s: s if s["last_verified_h"] == 14 else None)(
            next(x for x in request(self.d1, "GET", "/state")[1]["supports"]
                 if x["support"] == "A")))
        self.assertIsNotNone(verified)
        st, sa = request(self.sA, "GET", "/station")
        self.assertEqual(sa["height"], 14)


if __name__ == "__main__":
    unittest.main()
