"""领域数学单元测试：不必起服务。"""

import unittest

from leveling.model import worst_distance, canonical_pair
from leveling.errors import ApiError


class WorstDistanceTest(unittest.TestCase):
    def test_max_absolute_difference_over_closed_intervals(self):
        self.assertEqual(worst_distance((3, 7), (4, 6)), 3)
        self.assertEqual(worst_distance((5, 5), (5, 5)), 0)
        self.assertEqual(worst_distance((-3, 2), (0, 0)), 3)
        self.assertEqual(worst_distance((1, 2), (9, 10)), 9)

    def test_canonical_pair(self):
        self.assertEqual(canonical_pair("B", "A"), ("A", "B"))

    def test_interval_with_zero_width(self):
        self.assertEqual(worst_distance((4, 4), (4, 4)), 0)

    def test_require_interval_rejects_bool(self):
        from leveling.model import require_interval
        with self.assertRaises(ApiError):
            require_interval(True, 2)


if __name__ == "__main__":
    unittest.main()
