"""收回确认的持久语义、重发幂等、重启与入侵防护。"""

import time
import unittest

from tests import harness


class RecallTest(unittest.TestCase):
    def setUp(self):
        self.cluster = harness.start_cluster({"A": {}, "B": {}, "C": {}})
        self.cluster.register(
            supports={
                "A": {"machine_lo": 0, "machine_hi": 20, "initial_h": 10},
                "B": {"machine_lo": 0, "machine_hi": 20, "initial_h": 10},
                "C": {"machine_lo": 0, "machine_hi": 20, "initial_h": 10},
            },
            constraints=[{"a": "A", "b": "B", "max_diff": 6},
                         {"a": "B", "b": "C", "max_diff": 4}],
        )

    def tearDown(self):
        self.cluster.close()

    def issue(self, op_id, support, lo, hi):
        return self.cluster.dpost("/licenses", {"op_id": op_id, "support": support,
                                                "lo": lo, "hi": hi})

    def setup_license(self, support="A", lo=9, hi=11, claim=True, height=None):
        r = self.issue(f"issue-{support}-{lo}-{hi}", support, lo, hi)
        self.assertTrue(r.ok, r.payload)
        p = r["license"]["permit_no"]
        if claim:
            c = self.cluster.st(support, "POST", "/station/claim",
                                {"op_id": f"claim-{support}-{lo}-{hi}", "permit_no": p})
            self.assertTrue(c.ok, c.payload)
            if height is not None:
                m = self.cluster.st(support, "POST", "/station/move",
                                    {"op_id": f"move-{support}-{height}", "target_h": height,
                                     "permit_no": p})
                self.assertTrue(m.ok, m.payload)
        return p

    def test_unconfirmed_recall_keeps_full_occupancy_and_blocks_intrusion(self):
        p = self.setup_license("A", 9, 11, height=9)
        self.cluster.blackhole("A")
        r = self.cluster.dpost(f"/licenses/{p}", {"op_id": "end-1", "mode": "end"})
        self.assertEqual(r.status, 202)
        # 确认未归：A 仍按 [9,11] 占用，B 若侵入会直接冲突
        state = self.cluster.dget("/state").payload
        a = [s for s in state["supports"] if s["support"] == "A"][0]
        self.assertEqual(a["license_occupancy"], [9, 11])
        self.assertEqual(a["outstanding_recalls"][0]["op_id"], "end-1")
        # 就算 A 一直不回话，也可以把消息重发出去，但没确认就不能占它的行程
        b = self.issue("b-before-confirm", "B", 3, 15)
        self.assertEqual(b.status, 409)
        self.assertEqual(b["error"], "constraint_conflict")
        self.cluster.unblackhole()
        # 重发未办结的结束申请，结果查回同一个操作号
        resend = self.cluster.dpost(f"/licenses/{p}", {"op_id": "end-1", "mode": "end"})
        self.assertEqual(resend.status, 202)
        self.assertEqual(resend["status"], "pending")
        for _ in range(8):
            self.cluster.redeliver()
            time.sleep(0.05)
            if self.cluster.dget("/ops/end-1").payload["status"] != "pending":
                break
        # 站确认到位后，行程才释放
        op = self.cluster.dget("/ops/end-1").payload
        self.assertEqual(op["status"], "accepted")
        state = self.cluster.dget("/state").payload
        a = [s for s in state["supports"] if s["support"] == "A"][0]
        self.assertEqual(a["license_occupancy"], [9, 9])
        # A 停在 9，限值 6，B 确认高度 10：许可 [6,10] 的最坏差为 3，可签
        # （B-C 限值 4，C 停在 10，也一并满足）
        b = self.issue("b-after", "B", 6, 10)
        self.assertTrue(b.ok, b.payload)
        self.assertEqual(self.cluster.dget("/state").payload["supports"][0]["license_occupancy"],
                         [9, 9])

    def test_duplicate_recall_op_id_replays_original_result(self):
        p = self.setup_license("A", 9, 11, height=10)
        first = self.cluster.dpost(f"/licenses/{p}", {"op_id": "s1", "mode": "shorten",
                                                      "keep_lo": 10, "keep_hi": 11})
        self.assertEqual(first.status, 202)
        time.sleep(0.1)
        replay = self.cluster.dpost(f"/licenses/{p}", {"op_id": "s1", "mode": "shorten",
                                                       "keep_lo": 10, "keep_hi": 11})
        self.assertEqual(replay.status, 202)
        self.assertTrue(replay["replayed"])
        self.assertEqual(replay["version"], 2)
        self.assertEqual(replay["result"]["keep"], [10, 11])
        # 改变内容必须拒绝
        changed = self.cluster.dpost(f"/licenses/{p}", {"op_id": "s1", "mode": "shorten",
                                                        "keep_lo": 9, "keep_hi": 11})
        self.assertEqual(changed.status, 409)
        self.assertEqual(changed["error"], "op_id_conflict")
        # 同一许可上已有未办结/已办结的收回：第二个（换个操作号）不能重复叠加
        lic = self.cluster.dget(f"/licenses/{p}/status").payload["license"]
        self.assertEqual(lic["status"], "shortened")
        self.assertEqual(lic["keep"], [10, 11])

    def test_recall_before_claim_still_acts_on_station(self):
        p = self.setup_license("A", 9, 11, claim=False)
        r = self.cluster.dpost(f"/licenses/{p}", {"op_id": "end-unclaimed", "mode": "end"})
        self.assertEqual(r.status, 202)
        time.sleep(0.1)
        self.assertEqual(self.cluster.dget("/ops/end-unclaimed").payload["status"], "accepted")
        state = self.cluster.dget("/state").payload
        a = [s for s in state["supports"] if s["support"] == "A"][0]
        self.assertEqual(a["last_verified_h"], 10)
        self.assertEqual(a["license_occupancy"], [10, 10])

    def test_station_restart_after_recall_then_release(self):
        p = self.setup_license("A", 9, 11, height=11)
        self.cluster.blackhole("A")
        r = self.cluster.dpost(f"/licenses/{p}", {"op_id": "end-2", "mode": "end"})
        self.assertEqual(r.status, 202)
        # 站端重启（保留本地库），恢复后补收这条结束申请并确认
        self.cluster.stop_station("A")
        time.sleep(0.05)
        self.cluster.start_station("A")
        self.cluster.unblackhole()
        self.cluster.redeliver()
        time.sleep(0.1)
        op = self.cluster.dget("/ops/end-2").payload
        self.assertEqual(op["status"], "accepted")
        self.assertEqual(op["result"]["end_h"], 11)
        st = self.cluster.st("A", "GET", "/station").payload
        self.assertEqual(st["height"], 11)
        self.assertEqual(st["permits"][0]["status"], "stopped")

    def test_dispatch_restart_keeps_pending_recall_and_occupancy(self):
        p = self.setup_license("A", 9, 11, height=9)
        self.cluster.blackhole("A")
        self.cluster.dpost(f"/licenses/{p}", {"op_id": "end-3", "mode": "end"})
        self.cluster.stop_dispatch()
        # 调度台重启后仍是同一份库
        self.cluster.restart_dispatch()
        op = self.cluster.dget("/ops/end-3").payload
        self.assertEqual(op["status"], "pending")
        state = self.cluster.dget("/state").payload
        a = [s for s in state["supports"] if s["support"] == "A"][0]
        self.assertEqual(a["license_occupancy"], [9, 11])
        self.assertEqual(a["outstanding_recalls"][0]["status"], "failed")
        self.cluster.unblackhole()
        self.cluster.redeliver()
        time.sleep(0.1)
        self.assertEqual(self.cluster.dget("/ops/end-3").payload["status"], "accepted")

    def test_station_ignores_stale_issue_with_lower_send_seq(self):
        p1 = self.setup_license("A", 9, 11, claim=False)
        self.cluster.dpost(f"/licenses/{p1}", {"op_id": "end-p1", "mode": "end"})
        time.sleep(0.1)
        r2 = self.issue("issue-a2", "A", 9, 10)
        self.assertTrue(r2.ok, r2.payload)
        p2 = r2["license"]["permit_no"]
        st = self.cluster.st("A", "GET", "/station").payload
        seqs = {x["permit_no"]: x["send_seq"] for x in st["permits"]}
        self.assertEqual(seqs[p1], 1)
        self.assertGreater(seqs[p2], 2)
        # 一条更早的签发迟到：站端已有更晚仍有效的许可，必须拒绝它顶掉新许可
        stale = self.cluster.st("A", "POST", "/messages", {
            "op_id": "issue:an-old-one", "kind": "issue", "send_seq": 1,
            "permit_no": "P-STALE", "support": "A", "lo": 9, "hi": 11, "base_h": 10,
        })
        self.assertEqual(stale["outcome"], "stale")
        permit_nos = [x["permit_no"] for x in
                      self.cluster.st("A", "GET", "/station").payload["permits"]]
        self.assertNotIn("P-STALE", permit_nos)
        self.assertIn(p2, permit_nos)

    def test_station_rejects_message_with_lower_send_seq_than_current_recall(self):
        p = self.setup_license("A", 9, 11, height=9)
        # 站端已确认结束
        self.cluster.dpost(f"/licenses/{p}", {"op_id": "end-4", "mode": "end"})
        time.sleep(0.1)
        # 一条更早的缩短申请迟到，不得“复活”已收回的行程
        late = self.cluster.st("A", "POST", "/messages", {
            "op_id": "shorten:late", "kind": "release", "send_seq": 1,
            "permit_no": p, "keep_lo": 8, "keep_hi": 12,
        })
        self.assertEqual(late["outcome"], "stale")
        st = self.cluster.st("A", "GET", "/station").payload
        permit = [x for x in st["permits"] if x["permit_no"] == p][0]
        self.assertEqual(permit["status"], "stopped")
        bad = self.cluster.st("A", "POST", "/station/move", {"op_id": "mv-after-end", "target_h": 9})
        self.assertEqual(bad.status, 409)
        self.assertEqual(bad["error"], "no_license")


if __name__ == "__main__":
    unittest.main()
