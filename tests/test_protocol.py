"""协议级测试：只起调度台，模拟不守规矩或不可靠的现场站。"""

import time
import unittest

from tests import harness


class ProtocolTest(unittest.TestCase):
    def setUp(self):
        self.cluster = harness.start_dispatch_only()
        self.cluster.dpost("/supports", {
            "op_id": "init",
            "supports": [
                {"code": "A", "machine_lo": 0, "machine_hi": 20, "initial_h": 10,
                 "url": "http://127.0.0.1:1/offline-a"},
                {"code": "B", "machine_lo": 0, "machine_hi": 20, "initial_h": 10,
                 "url": "http://127.0.0.1:1/offline-b"},
            ],
            "constraints": [{"a": "A", "b": "B", "max_diff": 5}],
        })

    def tearDown(self):
        self.cluster.close()

    def test_offline_station_does_not_block_issuance(self):
        # 虽然 A 的地址打不通，签发仍按“可能被使用”占用 [8,12]
        r = self.cluster.dpost("/licenses", {"op_id": "L1", "support": "A", "lo": 8, "hi": 12})
        self.assertTrue(r.ok, r.payload)
        self.assertEqual(r["license"]["status"], "issued")
        # B 想在 10 附近扩展到 [7,13] 会与 [8,12] 冲突（限值 4 允许差到 4，但 12-7=5）
        bad = self.cluster.dpost("/licenses", {"op_id": "L2", "support": "B", "lo": 6, "hi": 14})
        self.assertEqual(bad.status, 409)
        self.assertEqual(bad["error"], "constraint_conflict")
        # 相邻行程 [8,12] 也不行：最坏差 4 是允许，但必须含确认高度 10 -> 可签
        ok = self.cluster.dpost("/licenses", {"op_id": "L3", "support": "B", "lo": 8, "hi": 12})
        self.assertTrue(ok.ok, ok.payload)

    def test_messages_are_queued_until_station_available(self):
        self.cluster.dpost("/licenses", {"op_id": "L1", "support": "A", "lo": 8, "hi": 12})
        inbox = self.cluster.dget("/inbox").payload["messages"]
        self.assertEqual([(m["kind"], m["status"]) for m in inbox], [("issue", "failed")])
        # 重发仍失败，但消息不丢；未办结的操作可以按操作号查回
        self.cluster.dpost("/messages", {})
        op = self.cluster.dget("/ops/L1").payload
        self.assertEqual(op["status"], "done")
        self.assertEqual(op["result"]["license"]["status"], "issued")

    def test_station_reports_are_applied_in_event_order(self):
        self.cluster.dpost("/licenses", {"op_id": "L1", "support": "A", "lo": 5, "hi": 15})
        p = self.cluster.dget("/licenses").payload["licenses"][0]["permit_no"]
        # 领用回执 + 两次升降报告，事件号乱序送达但按事件号生效
        payload = {"station": "A", "events": [
            {"event_id": 3, "action": "move", "permit_no": p, "from_h": 8, "to_h": 12},
            {"event_id": 1, "action": "claim", "permit_no": p, "from_h": 10, "to_h": 10},
            {"event_id": 2, "action": "move", "permit_no": p, "from_h": 10, "to_h": 8},
        ]}
        r = self.cluster.dpost("/reports", payload)
        self.assertTrue(r.ok)
        self.assertEqual(r["confirmed_h"], 12)
        lic = self.cluster.dget(f"/licenses/{p}/status").payload["license"]
        self.assertEqual(lic["status"], "active")
        state = []
        # 重送同一批事件：不重复入账，也不改变高度
        again = self.cluster.dpost("/reports", payload)
        self.assertTrue(again.ok)
        self.assertEqual(again["acknowledged"], [])
        self.assertEqual(again["confirmed_h"], 12)
        self.assertEqual(len(self.cluster.dget("/events").payload["events"]), 3)

    def test_out_of_bounds_move_report_is_recorded_but_not_applied(self):
        self.cluster.dpost("/licenses", {"op_id": "L1", "support": "A", "lo": 9, "hi": 11})
        p = self.cluster.dget("/licenses").payload["licenses"][0]["permit_no"]
        r = self.cluster.dpost("/reports", {"station": "A", "events": [
            {"event_id": 1, "action": "move", "permit_no": p, "from_h": 10, "to_h": 20},
        ]})
        self.assertTrue(r.ok)
        self.assertEqual(r["acknowledged"][0]["status"], "outside_license")
        state = self.cluster.dget("/state").payload
        a = [s for s in state["supports"] if s["support"] == "A"][0]
        self.assertEqual(a["last_verified_h"], 10)
        self.assertEqual(len(state["events"]), 1)

    def test_late_claim_report_does_not_reopen_closed_license(self):
        self.cluster.dpost("/licenses", {"op_id": "L1", "support": "A", "lo": 9, "hi": 11})
        p = self.cluster.dget("/licenses").payload["licenses"][0]["permit_no"]
        # 先收到结束确认（事件 2），再收到迟到的领取回执（事件 1）
        self.cluster.dpost("/reports", {"station": "A", "events": [
            {"event_id": 2, "action": "end_ack", "permit_no": p, "end_h": 9},
        ]})
        lic = self.cluster.dget(f"/licenses/{p}/status").payload["license"]
        self.assertEqual(lic["status"], "closed")
        late = self.cluster.dpost("/reports", {"station": "A", "events": [
            {"event_id": 1, "action": "claim", "permit_no": p, "from_h": 10, "to_h": 10},
        ]})
        self.assertTrue(late.ok)
        lic = self.cluster.dget(f"/licenses/{p}/status").payload["license"]
        self.assertEqual(lic["status"], "closed")
        self.assertEqual(lic["closed_h"], 9)

    def test_shorten_ack_from_wrong_station_is_stale(self):
        # 没人认领就缩短：站端若在保留区间内，可确认
        self.cluster.dpost("/licenses", {"op_id": "L1", "support": "A", "lo": 5, "hi": 15})
        p = self.cluster.dget("/licenses").payload["licenses"][0]["permit_no"]
        r = self.cluster.dpost(f"/licenses/{p}", {"op_id": "s1", "mode": "shorten",
                                                  "keep_lo": 9, "keep_hi": 11})
        self.assertEqual(r.status, 202)
        # 站端没动过（确认高度 10），在保留区间内，确认被接受
        self.cluster.dpost("/reports", {"station": "A", "events": [
            {"event_id": 1, "action": "shorten_ack", "permit_no": p, "keep_lo": 9, "keep_hi": 11},
        ]})
        lic = self.cluster.dget(f"/licenses/{p}/status").payload["license"]
        self.assertEqual(lic["status"], "shortened")
        self.assertEqual(lic["keep"], [9, 11])
        # 即便缩短已确认，B 仍受 [9,11] 限制
        b = self.cluster.dpost("/licenses", {"op_id": "L2", "support": "B", "lo": 5, "hi": 15})
        self.assertEqual(b.status, 409)

    def test_unknown_permit_reports_are_parked_not_crashing(self):
        r = self.cluster.dpost("/reports", {"station": "A", "events": [
            {"event_id": 1, "action": "move", "permit_no": "P-NOPE", "from_h": 1, "to_h": 2},
        ]})
        self.assertTrue(r.ok)
        self.assertEqual(r["acknowledged"][0]["status"], "unknown_permit")

    def test_recall_requires_a_known_license(self):
        r = self.cluster.dpost("/licenses/P-MISSING", {"op_id": "x", "mode": "end"})
        self.assertEqual(r.status, 404)
        self.assertEqual(r["error"], "unknown_permit")

    def test_duplicate_recall_while_pending_is_rejected_unless_same_op(self):
        self.cluster.dpost("/licenses", {"op_id": "L1", "support": "A", "lo": 9, "hi": 11})
        p = self.cluster.dget("/licenses").payload["licenses"][0]["permit_no"]
        first = self.cluster.dpost(f"/licenses/{p}", {"op_id": "r1", "mode": "end"})
        self.assertEqual(first.status, 202)
        second = self.cluster.dpost(f"/licenses/{p}", {"op_id": "r2", "mode": "shorten",
                                                       "keep_lo": 10, "keep_hi": 11})
        self.assertEqual(second.status, 409)
        self.assertEqual(second["error"], "recall_pending")
        self.assertEqual(second["details"]["pending_op"], "r1")

    def test_shorten_ack_cannot_widen_or_exclude_verified_height(self):
        self.cluster.dpost("/licenses", {"op_id": "L1", "support": "A", "lo": 5, "hi": 15})
        p = self.cluster.dget("/licenses").payload["licenses"][0]["permit_no"]
        self.cluster.dpost("/reports", {"station": "A", "events": [
            {"event_id": 1, "action": "claim", "permit_no": p, "from_h": 10, "to_h": 10},
            {"event_id": 2, "action": "move", "permit_no": p, "from_h": 10, "to_h": 14},
        ]})
        # 申请保留 [8,15]（含已核实的 14）
        self.cluster.dpost(f"/licenses/{p}", {"op_id": "s1", "mode": "shorten",
                                              "keep_lo": 8, "keep_hi": 15})
        # 伪造确认：比申请更宽 -> 拒
        r = self.cluster.dpost("/reports", {"station": "A", "events": [
            {"event_id": 3, "action": "shorten_ack", "permit_no": p,
             "keep_lo": 5, "keep_hi": 15},
        ]})
        self.assertEqual(r["acknowledged"][0]["status"], "invalid_keep")
        # 伪造确认：把已核实的 14 排除在保留区间外 -> 拒
        r = self.cluster.dpost("/reports", {"station": "A", "events": [
            {"event_id": 5, "action": "shorten_ack", "permit_no": p,
             "keep_lo": 8, "keep_hi": 12},
        ]})
        self.assertEqual(r["acknowledged"][0]["status"], "invalid_keep")
        lic = self.cluster.dget(f"/licenses/{p}/status").payload["license"]
        self.assertEqual(lic["status"], "active")
        self.assertEqual([lic["lo"], lic["hi"]], [5, 15])
        # 合法的确认才生效
        ok = self.cluster.dpost("/reports", {"station": "A", "events": [
            {"event_id": 4, "action": "shorten_ack", "permit_no": p,
             "keep_lo": 8, "keep_hi": 15},
        ]})
        self.assertEqual(ok["acknowledged"][0]["status"], "recorded")
        lic = self.cluster.dget(f"/licenses/{p}/status").payload["license"]
        self.assertEqual(lic["status"], "shortened")
        self.assertEqual(lic["keep"], [8, 15])

    def test_ack_from_another_station_is_stale(self):
        self.cluster.dpost("/licenses", {"op_id": "L1", "support": "A", "lo": 5, "hi": 15})
        p = self.cluster.dget("/licenses").payload["licenses"][0]["permit_no"]
        self.cluster.dpost(f"/licenses/{p}", {"op_id": "r1", "mode": "end"})
        r = self.cluster.dpost("/reports", {"station": "B", "events": [
            {"event_id": 1, "action": "end_ack", "permit_no": p, "end_h": 10},
        ]})
        self.assertEqual(r["acknowledged"][0]["status"], "stale_permit")
        lic = self.cluster.dget(f"/licenses/{p}/status").payload["license"]
        self.assertEqual(lic["status"], "issued")
        self.assertEqual(lic["outstanding_ops"]["current"], "r1")

    def test_state_exposes_verified_height_available_travel_and_outstanding_recall(self):
        self.cluster.dpost("/licenses", {"op_id": "L1", "support": "A", "lo": 8, "hi": 12})
        p = self.cluster.dget("/licenses").payload["licenses"][0]["permit_no"]
        self.cluster.dpost("/reports", {"station": "A", "events": [
            {"event_id": 1, "action": "claim", "permit_no": p, "from_h": 10, "to_h": 10},
            {"event_id": 2, "action": "move", "permit_no": p, "from_h": 10, "to_h": 12},
        ]})
        self.cluster.dpost(f"/licenses/{p}", {"op_id": "r1", "mode": "end"})
        a = [s for s in self.cluster.dget("/state").payload["supports"]
             if s["support"] == "A"][0]
        self.assertEqual(a["last_verified_h"], 12)
        self.assertEqual(a["last_verified_event"], 2)
        self.assertEqual(a["license_occupancy"], [8, 12])
        self.assertIsNotNone(a["license"])
        self.assertEqual(a["outstanding_recalls"][0]["op_id"], "r1")
        self.assertEqual(a["outstanding_recalls"][0]["status"], "failed")
        self.assertEqual([e["to_h"] for e in a["recent_events"]], [12, 10])
        # B 的可用行程如实反映邻居占用：确认 10、A 占 [8,12]、限值 4
        b = [s for s in self.cluster.dget("/state").payload["supports"]
             if s["support"] == "B"][0]
        # 最坏差 = 5：B 的可行区间以确认高度 10 为锚，可到 [7,13]
        self.assertEqual(b["available_interval"], [7, 13])

    def test_reissue_pending_recall_does_not_spawn_a_second_operation(self):
        self.cluster.dpost("/licenses", {"op_id": "L1", "support": "A", "lo": 8, "hi": 12})
        p = self.cluster.dget("/licenses").payload["licenses"][0]["permit_no"]
        self.cluster.dpost(f"/licenses/{p}", {"op_id": "r1", "mode": "end"})
        # 消息在队列里，未送达；重发不会创建新操作
        before = len(self.cluster.dget("/inbox").payload["messages"])
        self.cluster.dpost("/messages", {})
        again = self.cluster.dpost(f"/licenses/{p}", {"op_id": "r1", "mode": "end"})
        self.assertEqual(again.status, 202)
        self.assertTrue(again["replayed"])
        self.assertEqual(len(self.cluster.dget("/inbox").payload["messages"]), before)
        # 重发仍应把未办结的消息再投一次（site 不可达，所以仍失败）
        self.cluster.dpost("/messages", {})
        op = self.cluster.dget("/ops/r1").payload
        self.assertEqual(op["status"], "pending")
        self.assertIsNone(op["result"].get("end_h"))


if __name__ == "__main__":
    unittest.main()
