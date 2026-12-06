"""调度员视角：可用行程与剩余行程。"""

import unittest

from tests import harness


class StateViewTest(unittest.TestCase):
    def setUp(self):
        self.cluster = harness.start_cluster({"A": {}, "B": {}})
        self.cluster.register(
            supports={
                "A": {"machine_lo": 0, "machine_hi": 20, "initial_h": 10},
                "B": {"machine_lo": 0, "machine_hi": 20, "initial_h": 10},
            },
            constraints=[{"a": "A", "b": "B", "max_diff": 6}],
        )

    def tearDown(self):
        self.cluster.close()

    def test_remaining_travel_narrows_with_neighbor(self):
        r = self.cluster.dpost("/licenses", {"op_id": "L", "support": "A", "lo": 5, "hi": 15})
        self.assertTrue(r.ok, r.payload)
        state = self.cluster.dget("/state").payload
        b = [s for s in state["supports"] if s["support"] == "B"][0]
        # B 没有许可：可新签发的区间必须含确认高度 10，且受 A 的 [5,15]
        # 与限值 6 约束（B 的任意值离 [5,15] 最远不超过 6 -> [9,11]）
        self.assertEqual(b["available_interval"], [9, 11])
        self.assertEqual(b["remaining_travel"], [10, 10])
        a = [s for s in state["supports"] if s["support"] == "A"][0]
        self.assertEqual(a["remaining_travel"], [5, 15])

    def test_unreported_height_report_keeps_last_verified(self):
        self.cluster.blackhole("A")
        r = self.cluster.dpost("/licenses", {"op_id": "L", "support": "A", "lo": 9, "hi": 11})
        p = r["license"]["permit_no"]
        # 现场站自己动了，但还没回报：先停站，再直接操作它的本地库
        from tests import localstation
        info = self.cluster.stations["A"]
        # 许可已由调度台签出（占用中），站端重启后由调度台补送这条签发
        self.cluster.stop_station("A")
        self.cluster.start_station("A")
        self.cluster.redeliver()
        self.cluster.stop_station("A")
        # 站端回报链路也断开：改指向打不通的调度台地址后离线微调
        from tests.localstation import set_dispatch_url_local
        set_dispatch_url_local(info["db"], "http://127.0.0.1:1/nowhere")
        localstation.move_local(info["db"], "A", 11, op_id="local-1", permit_no=p)
        state = self.cluster.dget("/state").payload
        a = [s for s in state["supports"] if s["support"] == "A"][0]
        # 未收到回报：最后核实高度仍是登记时的 10，而不是本地已经到的 11
        self.assertEqual(a["last_verified_h"], 10)
        self.assertEqual(a["license_occupancy"], [9, 11])
        # 站端也从没发过领取回执，所以调度台只看到“已签发、占用中”
        self.assertEqual(a["license"]["status"], "issued")
        self.cluster.start_station("A")
        self.cluster.st("A", "POST", "/station/config", {"dispatch_url": self.cluster.dispatch_url})
        self.cluster.st("A", "POST", "/station/sync", {})
        deadline = __import__("time").time() + 2
        while __import__("time").time() < deadline:
            state = self.cluster.dget("/state").payload
            a = [s for s in state["supports"] if s["support"] == "A"][0]
            if a["last_verified_h"] == 11:
                break
            __import__("time").sleep(0.05)
        self.assertEqual(a["last_verified_h"], 11)
        self.assertEqual([e["to_h"] for e in a["recent_events"]], [11])
        self.assertEqual(self.cluster.st("A", "GET", "/station").payload["height"], 11)


if __name__ == "__main__":
    unittest.main()
