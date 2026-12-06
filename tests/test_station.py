"""现场站：本地合法性、断线微调、收回确认、乱序重送、重启。"""

import time
import unittest

from tests import harness


class StationTest(unittest.TestCase):
    def setUp(self):
        self.cluster = harness.start_cluster({"A": {}, "B": {}, "C": {}})
        self.cluster.register(
            supports={
                "A": {"machine_lo": 0, "machine_hi": 20, "initial_h": 10},
                "B": {"machine_lo": 0, "machine_hi": 20, "initial_h": 10},
                "C": {"machine_lo": 0, "machine_hi": 20, "initial_h": 10},
            },
            constraints=[{"a": "A", "b": "B", "max_diff": 6}],
        )

    def tearDown(self):
        self.cluster.close()

    def issue(self, op_id, support, lo, hi):
        return self.cluster.dpost("/licenses", {"op_id": op_id, "support": support,
                                                "lo": lo, "hi": hi})

    def permit(self, support, lo=8, hi=12, op_id=None):
        r = self.issue(op_id or f"issue-{support}-{lo}-{hi}", support, lo, hi)
        self.assertTrue(r.ok, r.payload)
        return r["license"]["permit_no"]

    def test_move_requires_claim_and_rejects_out_of_bounds(self):
        p = self.permit("A", 8, 12)
        # 未领取前发放却未领取：站端可以领取
        r = self.cluster.st("A", "POST", "/station/claim", {"op_id": "claim-1", "permit_no": p})
        self.assertTrue(r.ok, r.payload)
        self.assertEqual(r["height"], 10)
        bad = self.cluster.st("A", "POST", "/station/move",
                              {"op_id": "m-out", "target_h": 13, "permit_no": p})
        self.assertEqual(bad.status, 409)
        self.assertEqual(bad["error"], "outside_license")
        self.assertEqual(bad["details"]["bounds"], [8, 12])
        self.assertEqual(self.cluster.st("A", "GET", "/station").payload["height"], 10)
        good = self.cluster.st("A", "POST", "/station/move",
                               {"op_id": "m-in", "target_h": 8, "permit_no": p})
        self.assertEqual(good["height"], 8)
        # 同一操作号重送拿到相同结果，而不是再动一次
        replay = self.cluster.st("A", "POST", "/station/move",
                                 {"op_id": "m-in", "target_h": 8, "permit_no": p})
        self.assertTrue(replay["replayed"])
        self.assertEqual(replay["event_id"], good["event_id"])
        changed = self.cluster.st("A", "POST", "/station/move",
                                  {"op_id": "m-in", "target_h": 9, "permit_no": p})
        self.assertEqual(changed.status, 409)
        self.assertEqual(changed["error"], "op_id_conflict")

    def test_disconnected_station_keeps_micoadjusting_then_catches_up(self):
        p = self.permit("A", 5, 15)
        self.cluster.stop_station("A")
        # 站失联时调度台签出的许可既然可能被用，就要占用行程
        state = self.cluster.dget("/state").payload
        a = [s for s in state["supports"] if s["support"] == "A"][0]
        self.assertEqual(a["license_occupancy"], [5, 15])
        # 邻站 B 因此只能签发与 [5,15] 保持 <=6 的区间（B 在 10）
        w = self.issue("b-wide", "B", 7, 13)
        self.assertEqual(w.status, 409)
        self.assertEqual(w["error"], "constraint_conflict")
        w = self.issue("b-still-wide", "B", 8, 12)
        self.assertEqual(w.status, 409)
        self.assertTrue(self.issue("b-ok", "B", 9, 11).ok)

        # 先恢复连接领取许可，再断开，模拟现场断线
        self.cluster.start_station("A")
        info = self.cluster.stations["A"]
        claimed = self.cluster.st("A", "POST", "/station/claim", {"op_id": "c-a", "permit_no": p})
        self.assertTrue(claimed.ok, claimed.payload)
        self.cluster.stop_station("A")
        # 断线后本地仍可按许可区间反复微调
        from tests import localstation
        h = localstation.move_local(info["db"], "A", 6, op_id="local-1")
        self.assertEqual(h, 6)
        h = localstation.move_local(info["db"], "A", 7, op_id="local-2")
        self.assertEqual(h, 7)
        # 重新上线，回报把真实动作补上
        self.cluster.start_station("A")
        info = self.cluster.stations["A"]
        r = self.cluster.st("A", "POST", "/station/sync", {})
        self.assertTrue(r.ok)
        time.sleep(0.1)
        state = self.cluster.dget("/state").payload
        a = [s for s in state["supports"] if s["support"] == "A"][0]
        self.assertEqual(a["last_verified_h"], 7)
        self.assertEqual(a["license_occupancy"], [5, 15])
        moves = [e["to_h"] for e in state["events"]
                 if e["support"] == "A" and e["kind"] == "move"]
        self.assertEqual(moves, [6, 7])

    def test_end_license_is_confirmed_by_station_and_frees_travel(self):
        p = self.permit("A", 9, 11)
        self.cluster.st("A", "POST", "/station/claim", {"op_id": "c1", "permit_no": p})
        self.cluster.st("A", "POST", "/station/move", {"op_id": "mv1", "target_h": 11})
        # 站端此刻在线：收回请求会即时送达，但仍须等站端确认才释放行程。
        # 先让站端暂时不可达，观察“申请已发出、确认未归”的窗口。
        self.cluster.blackhole("A", "B")
        r = self.cluster.dpost(f"/licenses/{p}", {"op_id": "end-1", "mode": "end"})
        self.assertEqual(r.status, 202)
        self.assertEqual(r["status"], "pending")
        # 未确认前，许可仍可能被用到，行程保持占用
        state = self.cluster.dget("/state").payload
        a = [s for s in state["supports"] if s["support"] == "A"][0]
        self.assertEqual(a["license_occupancy"], [9, 11])
        self.assertEqual(len(a["outstanding_recalls"]), 1)
        self.cluster.unblackhole()
        self.cluster.redeliver()
        time.sleep(0.1)
        op = self.cluster.dget("/ops/end-1").payload
        self.assertEqual(op["status"], "accepted")
        self.assertEqual(op["result"]["end_h"], 11)
        state = self.cluster.dget("/state").payload
        a = [s for s in state["supports"] if s["support"] == "A"][0]
        self.assertEqual(a["last_verified_h"], 11)
        self.assertEqual(a["license_occupancy"], [11, 11])
        # 收回后可把行程给别的支点
        self.assertTrue(self.issue("b-after-end", "B", 10, 12).ok)

    def test_shorten_refused_when_height_not_in_keep_interval(self):
        p = self.permit("A", 5, 15)
        self.cluster.st("A", "POST", "/station/claim", {"op_id": "c1", "permit_no": p})
        self.cluster.st("A", "POST", "/station/move", {"op_id": "mv1", "target_h": 5})
        r = self.cluster.dpost(f"/licenses/{p}", {"op_id": "sh-1", "mode": "shorten",
                                                   "keep_lo": 10, "keep_hi": 15})
        self.assertEqual(r.status, 202)
        time.sleep(0.1)
        op = self.cluster.dget("/ops/sh-1").payload
        self.assertEqual(op["status"], "rejected")
        lic = self.cluster.dget(f"/licenses/{p}/status").payload["license"]
        self.assertEqual(lic["status"], "active")
        self.assertEqual([lic["lo"], lic["hi"]], [5, 15])
        # 原来的区间仍可继续使用
        self.assertTrue(self.cluster.st("A", "POST", "/station/move",
                                        {"op_id": "mv2", "target_h": 14}).ok)

    def test_shorten_accepted_and_travel_immediately_reusable(self):
        p = self.permit("A", 5, 15)
        self.cluster.st("A", "POST", "/station/claim", {"op_id": "c1", "permit_no": p})
        self.cluster.st("A", "POST", "/station/move", {"op_id": "mv1", "target_h": 8})
        self.cluster.blackhole("A", "B")
        r = self.cluster.dpost(f"/licenses/{p}", {"op_id": "sh-1", "mode": "shorten",
                                                   "keep_lo": 8, "keep_hi": 10})
        self.assertEqual(r.status, 202)
        lic = self.cluster.dget(f"/licenses/{p}/status").payload["license"]
        self.assertEqual(lic["status"], "active")  # 确认未归，旧区间仍按原边界占用
        self.assertEqual(lic["keep"], None)
        self.cluster.unblackhole()
        self.cluster.redeliver()
        time.sleep(0.1)
        lic = self.cluster.dget(f"/licenses/{p}/status").payload["license"]
        self.assertEqual(lic["status"], "shortened")
        self.assertEqual(lic["keep"], [8, 10])
        # 8..10 之外的新升降在站端被拒
        bad = self.cluster.st("A", "POST", "/station/move", {"op_id": "mv2", "target_h": 11})
        self.assertEqual(bad["error"], "outside_license")
        # B 在 10，A 剩余 [8,10]，限值 6：B 可签发 [10,12]（含 B 的确认高度）
        self.assertTrue(self.issue("b-now", "B", 10, 12).ok)

    def test_station_restart_keeps_license_and_height(self):
        p = self.permit("A", 8, 12)
        self.cluster.st("A", "POST", "/station/claim", {"op_id": "c1", "permit_no": p})
        self.cluster.st("A", "POST", "/station/move", {"op_id": "mv1", "target_h": 9})
        self.cluster.stop_station("A")
        time.sleep(0.05)
        self.cluster.start_station("A")
        state = self.cluster.st("A", "GET", "/station").payload
        self.assertEqual(state["height"], 9)
        self.assertEqual(state["permits"][0]["status"], "active")
        # 重启后同操作号仍可查回原结果
        again = self.cluster.st("A", "POST", "/station/move", {"op_id": "mv1", "target_h": 9})
        self.assertTrue(again["replayed"])

    def test_late_reports_do_not_roll_back_height(self):
        p = self.permit("A", 5, 15)
        self.cluster.st("A", "POST", "/station/claim", {"op_id": "c1", "permit_no": p})
        self.cluster.st("A", "POST", "/station/move", {"op_id": "mv1", "target_h": 9})
        self.cluster.st("A", "POST", "/station/move", {"op_id": "mv2", "target_h": 12})
        # 人为重放一条更早的事件（事件号小于已生效的）
        stale = {"station": "A", "events": [
            {"event_id": 2, "action": "move", "permit_no": p, "from_h": 10, "to_h": 9},
        ]}
        r = self.cluster.dpost("/reports", stale)
        self.assertTrue(r.ok)
        state = self.cluster.dget("/state").payload
        a = [s for s in state["supports"] if s["support"] == "A"][0]
        self.assertEqual(a["last_verified_h"], 12)
        # 迟到动作仍在如实入档
        events = [e for e in state["events"] if e["support"] == "A" and e["kind"] == "move"]
        self.assertEqual(sorted(e["to_h"] for e in events), [9, 12])


if __name__ == "__main__":
    unittest.main()
