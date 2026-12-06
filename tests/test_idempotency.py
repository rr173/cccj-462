"""站端幂等与本地受理顺序。"""

import time
import unittest

from tests import harness


class IdempotencyTest(unittest.TestCase):
    def setUp(self):
        self.cluster = harness.start_cluster({"A": {}})
        self.cluster.register(
            supports={"A": {"machine_lo": 0, "machine_hi": 30, "initial_h": 10}},
        )

    def tearDown(self):
        self.cluster.close()

    def issue(self, op_id, lo, hi):
        r = self.cluster.dpost("/licenses", {"op_id": op_id, "support": "A",
                                             "lo": lo, "hi": hi})
        self.assertTrue(r.ok, r.payload)
        return r["license"]["permit_no"]

    def test_same_message_redelivered_is_applied_once(self):
        self.cluster.blackhole("A")
        p = self.issue("i1", 9, 11)
        body = {"op_id": "i1", "kind": "issue", "send_seq": 1, "permit_no": p,
                "support": "A", "lo": 9, "hi": 11, "base_h": 10}
        first = harness.client.call(self.cluster.base_urls["A"], "POST", "/messages", body)
        self.assertEqual(first["outcome"], "applied")
        again = harness.client.call(self.cluster.base_urls["A"], "POST", "/messages", body)
        self.assertTrue(again["replayed"])
        self.assertEqual(again["outcome"], "applied")
        permits = harness.client.get(self.cluster.base_urls["A"], "/station").payload["permits"]
        self.assertEqual(len(permits), 1)

        # 同一消息号换了内容：拒绝覆盖（直接对站端注入，链路只是调度台侧断开）
        changed = dict(body, lo=9, hi=10)
        r = harness.client.call(self.cluster.base_urls["A"], "POST", "/messages", changed)
        self.assertEqual(r.status, 409)
        self.assertEqual(r["error"], "op_id_conflict")

    def test_move_then_end_message_uses_move_as_effective_order(self):
        p = self.issue("i1", 5, 15)
        self.cluster.st("A", "POST", "/station/claim", {"op_id": "c1", "permit_no": p})
        mv = self.cluster.st("A", "POST", "/station/move",
                             {"op_id": "m1", "target_h": 14, "permit_no": p})
        self.assertEqual(mv["height"], 14)
        # 结束申请在本地晚于这次升降被受理：停在 14，而不是更早的 10
        end = self.cluster.st("A", "POST", "/messages", {
            "op_id": "end:r1", "kind": "end", "send_seq": 2, "permit_no": p,
        })
        self.assertEqual(end["outcome"], "stopped")
        st = self.cluster.st("A", "GET", "/station").payload
        self.assertEqual(st["height"], 14)
        self.assertEqual(st["permits"][0]["stop_h"], 14)
        later = self.cluster.st("A", "POST", "/station/move",
                                {"op_id": "m2", "target_h": 9, "permit_no": p})
        self.assertEqual(later.status, 409)
        self.assertEqual(later["error"], "no_license")

    def test_end_message_then_move_is_rejected(self):
        p = self.issue("i1", 5, 15)
        self.cluster.st("A", "POST", "/station/claim", {"op_id": "c1", "permit_no": p})
        self.cluster.st("A", "POST", "/station/move", {"op_id": "m1", "target_h": 6})
        self.cluster.st("A", "POST", "/messages", {
            "op_id": "end:r1", "kind": "end", "send_seq": 2, "permit_no": p,
        })
        r = self.cluster.st("A", "POST", "/station/move",
                            {"op_id": "m2", "target_h": 7, "permit_no": p})
        self.assertEqual(r.status, 409)
        self.assertEqual(r["error"], "no_license")
        self.assertEqual(self.cluster.st("A", "GET", "/station").payload["height"], 6)

    def test_old_recall_message_after_newer_one_is_stale(self):
        p = self.issue("i1", 5, 15)
        self.cluster.st("A", "POST", "/station/claim", {"op_id": "c1", "permit_no": p})
        first = self.cluster.st("A", "POST", "/messages", {
            "op_id": "short:r1", "kind": "release", "send_seq": 2,
            "permit_no": p, "keep_lo": 8, "keep_hi": 10,
        })
        self.assertEqual(first["outcome"], "shortened")
        # 一条 send_seq 更小的旧收回迟到：不得扩回行程
        late = self.cluster.st("A", "POST", "/messages", {
            "op_id": "short:old", "kind": "release", "send_seq": 1,
            "permit_no": p, "keep_lo": 5, "keep_hi": 15,
        })
        self.assertEqual(late["outcome"], "stale")
        st = self.cluster.st("A", "GET", "/station").payload
        self.assertEqual(st["permits"][0]["bounds"], [8, 10])

    def test_station_ops_endpoint_replays_original_result(self):
        self.issue("i1", 9, 11)
        p = self.cluster.st("A", "GET", "/station").payload["permits"][0]["permit_no"]
        self.cluster.st("A", "POST", "/station/claim", {"op_id": "c1", "permit_no": p})
        replay = self.cluster.st("A", "POST", "/station/claim", {"op_id": "c1", "permit_no": p})
        self.assertTrue(replay["replayed"])
        op = self.cluster.st("A", "GET", "/ops/c1")
        self.assertEqual(op.status, 200)
        self.assertEqual(op.payload["result"]["event_id"], replay["event_id"])
        changed = self.cluster.st("A", "POST", "/station/claim", {"op_id": "c1", "permit_no": "P-X"})
        self.assertEqual(changed.status, 409)

    def test_local_events_are_kept_until_reported(self):
        p = self.issue("i1", 5, 15)
        self.cluster.st("A", "POST", "/station/claim", {"op_id": "c1", "permit_no": p})
        self.cluster.st("A", "POST", "/station/move", {"op_id": "m1", "target_h": 8})
        st = self.cluster.st("A", "GET", "/station").payload
        self.assertEqual(st["height"], 8)
        self.assertEqual([e["to_h"] for e in st["recent_events"]], [8, 10])
        self.assertEqual([e["to_h"] for e in st["unreported_events"]], [])


if __name__ == "__main__":
    unittest.main()
