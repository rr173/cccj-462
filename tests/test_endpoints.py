"""README 中的接口真的存在吗？用一次快速的冒烟测试兜底。"""

import unittest

from tests import harness


class EndpointSmokeTest(unittest.TestCase):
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

    def test_documented_endpoints_answer(self):
        for path in ("/", "/supports", "/supports/A", "/licenses", "/state",
                     "/inbox", "/events", "/adjustments"):
            self.assertTrue(self.cluster.dget(path).ok, path)
        r = self.cluster.dpost("/licenses", {"op_id": "L", "support": "A", "lo": 9, "hi": 11})
        p = r["license"]["permit_no"]
        for path in (f"/licenses/{p}/status", "/ops/L"):
            self.assertTrue(self.cluster.dget(path).ok, path)
        self.assertTrue(self.cluster.st("A", "GET", "/station").ok)
        self.assertTrue(self.cluster.st("A", "GET", "/messages").ok)
        self.assertTrue(self.cluster.st("A", "GET", "/events").ok)
        self.assertTrue(self.cluster.st("A", "POST", "/station/config",
                                        {"public_url": self.cluster.url("A")}).ok)
        self.assertTrue(self.cluster.dpost("/messages", {}).ok)
        self.assertTrue(self.cluster.dpost("/reports",
                                           {"station": "A", "events": []}).ok)
        self.assertTrue(self.cluster.dpost("/redirect", {
            "op_id": "rd", "station": "A", "url": self.cluster.url("A")}).ok)
        # 站端领取后本地记录可查
        self.assertTrue(self.cluster.st("A", "POST", "/station/claim",
                                        {"op_id": "c", "permit_no": p}).ok)
        self.assertTrue(self.cluster.st("A", "GET", "/ops/c").ok)


if __name__ == "__main__":
    unittest.main()
