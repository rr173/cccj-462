"""签发许可的判定：机械限位、确认高度、区间式高度差安全。"""

import unittest

from tests import harness


class IssuanceTest(unittest.TestCase):
    def setUp(self):
        self.cluster = harness.start_cluster({"P1": {}, "P2": {}, "P3": {}})
        self.cluster.register(
            supports={
                "P1": {"machine_lo": 0, "machine_hi": 20, "initial_h": 10},
                "P2": {"machine_lo": 0, "machine_hi": 20, "initial_h": 10},
                "P3": {"machine_lo": 5, "machine_hi": 15, "initial_h": 10},
            },
            constraints=[{"a": "P1", "b": "P2", "max_diff": 2}],
        )

    def tearDown(self):
        self.cluster.close()

    def issue(self, op_id, support, lo, hi):
        return self.cluster.dpost("/licenses", {"op_id": op_id, "support": support,
                                                "lo": lo, "hi": hi})

    def test_machine_range_is_enforced(self):
        r = self.issue("a", "P1", -1, 5)
        self.assertEqual(r.status, 409)
        self.assertEqual(r["error"], "outside_machine_range")
        r = self.issue("b", "P3", 4, 11)
        self.assertEqual(r.status, 409)
        self.assertEqual(r["error"], "outside_machine_range")

    def test_license_must_contain_confirmed_height(self):
        r = self.issue("b", "P3", 11, 12)
        self.assertEqual(r.status, 409)
        self.assertEqual(r["error"], "confirmed_outside_license")

    def test_constraint_uses_worst_case_not_current_height(self):
        # P1 区间 [8,12]，P2 仍在 10：任意顺序最大差 = 2，可签
        self.assertTrue(self.issue("ok", "P1", 8, 12).ok)
        r = self.issue("bad", "P2", 8, 12)
        self.assertEqual(r.status, 409)
        self.assertEqual(r["error"], "constraint_conflict")
        conflict = r["details"]["conflicts"][0]
        self.assertEqual(conflict["supports"], ["P1", "P2"])
        self.assertEqual(conflict["max_diff"], 2)
        self.assertEqual(conflict["worst_possible_diff"], 4)

    def test_unrelated_station_does_not_block(self):
        self.assertTrue(self.issue("p2", "P2", 9, 11).ok)
        self.assertTrue(self.issue("p3", "P3", 9, 11).ok)

    def test_only_one_license_per_support(self):
        r = self.issue("first", "P1", 9, 11)
        self.assertTrue(r.ok)
        again = self.issue("second", "P1", 9, 11)
        self.assertEqual(again.status, 409)
        self.assertEqual(again["error"], "license_open")

    def test_rejected_license_leaves_no_occupancy(self):
        self.issue("bad", "P2", 6, 14)
        state = self.cluster.dget("/state").payload
        p2 = [s for s in state["supports"] if s["support"] == "P2"][0]
        self.assertIsNone(p2["license"])
        self.assertEqual(p2["license_occupancy"], [10, 10])

    def test_available_travel_reflects_neighbor_occupancy(self):
        self.issue("p1", "P1", 9, 11)
        state = self.cluster.dget("/state").payload
        p2 = [s for s in state["supports"] if s["support"] == "P2"][0]
        # 邻站占 [9,11]、限值 2、P2 已在 10：本点可签发 [9,11]
        self.assertEqual(p2["available_interval"], [9, 11])
        self.assertTrue(self.issue("p2", "P2", 9, 11).ok)

    def test_duplicate_op_id_replays_without_double_spending(self):
        first = self.issue("same", "P1", 9, 11)
        self.assertTrue(first.ok)
        replay = self.issue("same", "P1", 9, 11)
        self.assertTrue(replay.ok)
        self.assertTrue(replay["replayed"])
        self.assertEqual(replay["license"]["permit_no"], first["license"]["permit_no"])
        changed = self.issue("same", "P1", 9, 10)
        self.assertEqual(changed.status, 409)
        self.assertEqual(changed["error"], "op_id_conflict")


if __name__ == "__main__":
    unittest.main()
