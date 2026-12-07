"""备用供电演练的真进程测试：CLI 起调度台 + 现场站，各自独立 SQLite 文件。

验证：
- 演练轮次/拨款/核算在调度台进程重启后从同一库完整恢复；
- 交还确认在新调度台进程上收敛，且站端整进程重启后本地额度/交还台账仍在，
  已交还份额不能再花、不会重复返还；
- 全部结清后可以结束演练。
"""

import os
import tempfile
import time
import unittest

from tests.test_cross_process import Process, free_port, request, wait_http

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


class PowerCrossProcessTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="leveling-power-proc-")
        self.dport = free_port()
        self.sport = free_port()
        self.dbase = f"http://127.0.0.1:{self.dport}"
        self.sbase = f"http://127.0.0.1:{self.sport}"
        self.procs = []
        self.dproc = self._start_dispatch()
        self.sproc = self._start_station()
        status, payload = request(self.sbase, "POST", "/station/reinit", {
            "support": "A", "dispatch_url": self.dbase, "h": 10})
        self.assertEqual(status, 200, payload)

    def _start_dispatch(self):
        proc = Process(["dispatch", "--database", os.path.join(self.tmp, "dispatch", "d.sqlite3"),
                        "--port", str(self.dport), "--desk-id", "DESK-POWER"])
        self.procs.append(proc)
        self.assertTrue(wait_http(self.dbase), "调度台未启动")
        return proc

    def _start_station(self):
        proc = Process(["station", "--database", os.path.join(self.tmp, "station", "A.sqlite3"),
                        "--port", str(self.sport), "--public-url", self.sbase])
        self.procs.append(proc)
        self.assertTrue(wait_http(self.sbase), "现场站未启动")
        return proc

    def tearDown(self):
        for proc in self.procs:
            proc.stop()

    def _wait_drill(self, **fields):
        deadline = time.time() + 10
        last = None
        while time.time() < deadline:
            status, payload = request(self.dbase, "GET", "/power-drill")
            last = payload.get("drill") if status == 200 else None
            if last and all(last.get(k) == v for k, v in fields.items()):
                return last
            time.sleep(0.1)
        return last

    def test_drill_ledger_survives_both_sides_restart(self):
        # 登记托台
        status, reg = request(self.dbase, "POST", "/supports", {
            "op_id": "init",
            "supports": [{"code": "A", "machine_lo": 0, "machine_hi": 20,
                          "initial_h": 10, "url": self.sbase}],
            "constraints": []})
        self.assertEqual(status, 200, reg)

        # 开一轮总电量 10
        status, started = request(self.dbase, "POST", "/power-drill/start",
                                  {"op_id": "drill-1", "total": 10})
        self.assertEqual(status, 200, started)
        rid = started["drill"]["round_id"]

        # 普通许可 + 领取 + 拨款 10 + 实际升降 10 -> 12（耗 2）
        status, lic = request(self.dbase, "POST", "/licenses",
                              {"op_id": "L1", "support": "A", "lo": 0, "hi": 20})
        self.assertEqual(status, 200, lic)
        permit = lic["license"]["permit_no"]
        status, claimed = request(self.sbase, "POST", "/station/claim",
                                 {"op_id": "c1", "permit_no": permit})
        self.assertEqual(status, 200, claimed)
        status, granted = request(self.dbase, "POST", "/power-drill/grants",
                                 {"op_id": "g1", "station": "A", "amount": 10})
        self.assertEqual(status, 200, granted)
        status, moved = request(self.sbase, "POST", "/station/move",
                                {"op_id": "m1", "target_h": 12, "permit_no": permit})
        self.assertEqual(status, 200, moved)
        self.assertEqual(moved["power"]["energy_cost"], 2)
        view = self._wait_drill()
        self.assertEqual(view["accounting"]["confirmed_consumed"], 2)
        self.assertEqual(view["accounting"]["station_held"], {"A": 8})

        # 调度台整进程重启（同一库、同一端口）
        self.dproc.stop()
        self.dproc = self._start_dispatch()
        view = self._wait_drill(status="active")
        self.assertIsNotNone(view)
        self.assertEqual(view["round_id"], rid)
        self.assertEqual(view["total"], 10)
        self.assertEqual(len(view["grants"]), 1)
        self.assertEqual(view["accounting"]["consumed_normal"], 2)

        # 要求 A 交还全部未用（应为 8）；确认在新调度台进程上收敛
        status, ret = request(self.dbase, "POST", "/power-drill/returns",
                              {"op_id": "ret1", "station": "A"})
        self.assertEqual(status, 202, ret)
        deadline = time.time() + 10
        accepted = None
        while time.time() < deadline:
            status, payload = request(self.dbase, "GET", f"/power-drill/rounds/{rid}")
            if status == 200 and payload["drill"]["returns"][0]["status"] == "accepted":
                accepted = payload["drill"]
                break
            time.sleep(0.1)
        self.assertIsNotNone(accepted, "交还确认未收敛")
        self.assertEqual(accepted["returns"][0]["accepted_amount"], 8)
        self.assertEqual(accepted["accounting"]["allocatable"], 8)
        self.assertTrue(accepted["accounting"]["conservation_ok"])

        # 现场站整进程重启（同一库、同一端口）：本地电量账与交还记录仍在
        self.sproc.stop()
        self.sproc = self._start_station()
        status, power = request(self.sbase, "GET", "/station/power")
        self.assertEqual(status, 200, power)
        account = power["rounds"][0]
        self.assertEqual(account["round_id"], rid)
        self.assertEqual(account["returned"], 8)
        self.assertEqual(account["consumed"], 2)
        self.assertEqual(account["balance"], 0)
        self.assertEqual(len(account["returns"]), 1)
        status, station_state = request(self.sbase, "GET", "/station")
        self.assertEqual(station_state["height"], 12)

        # 已交还的 8 份额不能再花：再升 1 被本地电量闸门拒绝，高度不变
        status, after = request(self.sbase, "POST", "/station/move",
                                {"op_id": "m-after-return", "target_h": 13,
                                 "permit_no": permit})
        self.assertEqual(status, 409)
        self.assertEqual(after["error"], "power_exhausted")
        status, station_state = request(self.sbase, "GET", "/station")
        self.assertEqual(station_state["height"], 12)

        # 交还操作重试：幂等回放，不产生第二份返还
        status, replay = request(self.dbase, "POST", "/power-drill/returns",
                                 {"op_id": "ret1", "station": "A"})
        self.assertEqual(status, 202)
        self.assertTrue(replay.get("replayed"))
        status, power = request(self.sbase, "GET", "/station/power")
        self.assertEqual(len(power["rounds"][0]["returns"]), 1)

        # 结清普通许可后结束演练
        status, end_lic = request(self.dbase, "POST", f"/licenses/{permit}",
                                  {"op_id": "end1", "mode": "end"})
        self.assertEqual(status, 202, end_lic)
        deadline = time.time() + 10
        op = None
        while time.time() < deadline:
            status, op = request(self.dbase, "GET", "/ops/end1")
            if op["status"] != "pending":
                break
            request(self.dbase, "POST", "/messages", {})
            time.sleep(0.1)
        self.assertEqual(op["status"], "accepted", op)

        status, ended = request(self.dbase, "POST", "/power-drill/end",
                                {"op_id": "end-drill"})
        self.assertEqual(status, 200, ended)
        self.assertEqual(ended["drill"]["status"], "ended")
        # 结束广播送达重启后的站端，本地演练上下文清除
        deadline = time.time() + 5
        active = "pending"
        while time.time() < deadline:
            status, power = request(self.sbase, "GET", "/station/power")
            active = power.get("active_round")
            if active is None:
                break
            time.sleep(0.1)
        self.assertIsNone(active)


if __name__ == "__main__":
    unittest.main()
