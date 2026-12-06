"""调姿规划器（纯函数）：最短动作数、交错移动、未参与点区间安全、无解说明。"""

import unittest

from leveling.planner import NoSafePath, combination_count, plan_actions


def machines(codes, lo=0, hi=20):
    return {c: (lo, hi) for c in codes}


class PlannerTest(unittest.TestCase):
    def test_single_support_uses_shortest_steps_and_respects_cap(self):
        # 10 -> 15，上限 2：最少 3 个动作（2+2+1），且每步不超限
        actions = plan_actions(["A"], machines("A"), (10,), (15,),
                               {"A": 2}, {}, [])
        self.assertEqual(len(actions), 3)
        h = 10
        for a in actions:
            self.assertEqual(a["support"], "A")
            self.assertGreaterEqual(abs(a["delta"]), 1)
            self.assertLessEqual(abs(a["delta"]), 2)
            h += a["delta"]
        self.assertEqual(h, 15)
        # 零步长不会出现
        self.assertTrue(all(a["delta"] != 0 for a in actions))

    def test_interleaved_motion_required_under_tight_diff_limit(self):
        # A、B 限值 1，从 (10,10) 到 (13,13)，步长 1：必须严格交错，
        # 任何中间姿态差高都不超过 1。
        actions = plan_actions(["A", "B"], machines("AB"), (10, 10), (13, 13),
                               {"A": 1, "B": 1}, {}, [("A", "B", 1)])
        self.assertEqual(len(actions), 6)  # 最短动作数 = 总位移 6
        h = {"A": 10, "B": 10}
        supports = []
        for a in actions:
            self.assertLessEqual(abs(a["delta"]), 1)
            h[a["support"]] = a["to_h"]
            self.assertLessEqual(abs(h["A"] - h["B"]), 1)
            supports.append(a["support"])
        self.assertEqual(h, {"A": 13, "B": 13})
        # 必须交错：相邻动作不能一直压在同一个点上，否则另一个点会被甩开
        self.assertIn("A", supports)
        self.assertIn("B", supports)

    def test_plan_keeps_every_intermediate_state_safe(self):
        # 限值 2：逐姿态校验全部满足约束与机械限位
        actions = plan_actions(["A", "B"], machines("AB"), (10, 10), (12, 12),
                               {"A": 1, "B": 1}, {}, [("A", "B", 2)])
        h = {"A": 10, "B": 10}
        for a in actions:
            h[a["support"]] = a["to_h"]
            self.assertLessEqual(abs(h["A"] - h["B"]), 2)
            for v in h.values():
                self.assertTrue(0 <= v <= 20)

    def test_other_support_interval_is_checked_at_every_state(self):
        # 未参与点 B 可能在 [9,11] 任意高度；A 走到 12 时最坏差 3 > 限值 2 -> 无解
        with self.assertRaises(NoSafePath) as ctx:
            plan_actions(["A"], machines("A"), (10,), (12,), {"A": 1},
                         {"B": (9, 11)}, [("A", "B", 2)])
        self.assertEqual(ctx.exception.reason, "target_not_safe")
        self.assertEqual(ctx.exception.details["kind"], "participant_other")
        # 目标 11：A=11 对 B 的 [9,11] 最坏差 2，可行
        actions = plan_actions(["A"], machines("A"), (10,), (11,), {"A": 1},
                               {"B": (9, 11)}, [("A", "B", 2)])
        self.assertEqual(len(actions), 1)

    def test_no_path_is_reported_without_partial_answer(self):
        # 1D 整数格上安全可达域是连通区间，不可达即落不到安全目标：
        # B 钉在 10，限值 1，A 想从 10 到 13（目标处差 3）无安全路径。
        with self.assertRaises(NoSafePath) as ctx:
            plan_actions(["A", "B"],
                         {"A": (0, 20), "B": (10, 10)}, (10, 10), (13, 10),
                         {"A": 1, "B": 1}, {}, [("A", "B", 1)])
        self.assertEqual(ctx.exception.reason, "target_not_safe")
        # 机械越界同样以明确原因拒绝，不产生任何动作
        with self.assertRaises(NoSafePath) as ctx:
            plan_actions(["A"], {"A": (0, 5)}, (5,), (6,), {"A": 1}, {}, [])
        self.assertEqual(ctx.exception.reason, "outside_machine_range")

    def test_same_start_and_goal_is_empty_plan(self):
        actions = plan_actions(["A"], machines("A"), (10,), (10,),
                               {"A": 1}, {}, [])
        self.assertEqual(actions, [])

    def test_combination_count(self):
        self.assertEqual(combination_count(["A", "B"],
                                           {"A": (0, 2), "B": (10, 12)}),
                         3 * 3)


if __name__ == "__main__":
    unittest.main()
