"""调姿作业端到端：开工规划、串行执行、冻结、中止回退、失联重试、重启与幂等。

调度台与每个现场站各用自己的 SQLite 文件，全程只走 HTTP。
"""

import time
import unittest

from leveling import client
from tests import harness


class AdjustmentTest(unittest.TestCase):
    def setUp(self):
        self.cluster = harness.start_cluster({"A": {}, "B": {}, "C": {}})
        self.cluster.register(
            supports={
                "A": {"machine_lo": 0, "machine_hi": 20, "initial_h": 10},
                "B": {"machine_lo": 0, "machine_hi": 20, "initial_h": 10},
                "C": {"machine_lo": 0, "machine_hi": 20, "initial_h": 10},
            },
            constraints=[{"a": "A", "b": "B", "max_diff": 2}],
        )

    def tearDown(self):
        self.cluster.close()

    def dget(self, path):
        return self.cluster.dget(path)

    def dpost(self, path, body):
        return self.cluster.dpost(path, body)

    def station(self, code):
        return self.cluster.stations[code]

    def start_job(self, op_id, points, max_step=1):
        r = self.dpost("/adjustments", {"op_id": op_id, "max_step": max_step,
                                        "points": points})
        self.assertEqual(r.status, 202, r.payload)
        return r.payload["result"]["job"]["job_id"]

    def wait_terminal(self, job_id, rounds=60):
        last = None
        for _ in range(rounds):
            v = self.dget(f"/adjustments/{job_id}").payload
            last = v
            if v["status"] in ("completed", "aborted", "failed"):
                return v
            self.dpost("/messages", {})
            time.sleep(0.05)
        return last

    def isolate(self, *codes):
        """双向失联：调度台找不到站，站端回报也到不了调度台（站进程本机仍运行）。"""
        self.cluster.blackhole(*codes)
        for code in codes:
            dead = harness.dead_url(code, self.cluster.updates.get(code, 0))
            # 站本机仍可达（base_urls 不变），只把它回报用的调度台地址指向死地址
            client.post(self.cluster.base_urls[code], "/station/config",
                        {"dispatch_url": dead})

    def reconnect(self):
        self.cluster.unblackhole()
        for code in self.cluster.stations:
            client.post(self.cluster.base_urls[code], "/station/config",
                        {"dispatch_url": self.cluster.dispatch_url})

    def test_interleaved_job_runs_to_target_and_advances_one_action_at_a_time(self):
        # A、B 限值 2，同步抬到 12，步长 1：需要交错移动
        job_id = self.start_job("adj-interleave", [
            {"support": "A", "target_h": 12},
            {"support": "B", "target_h": 12},
        ])
        # 作业刚启动时存在“计划 / 在途 / 已确认”三种动作状态之一的组合：
        # 在线站确认很快，这里只保证至多一个动作在途、且有明确的计划步骤。
        view = self.dget(f"/adjustments/{job_id}").payload
        self.assertLessEqual(view["counts"]["inflight"], 1)
        total = sum(view["counts"].values())
        self.assertGreater(total, 1)
        final = self.wait_terminal(job_id)
        self.assertEqual(final["status"], "completed")
        self.assertEqual(final["confirmed_heights"], {"A": 12, "B": 12})
        self.assertFalse(final["back_at_start"])
        # 每个动作只改一个点、步长非零且不超限，并逐姿态守住差高
        h = {"A": 10, "B": 10}
        for s in final["steps"]:
            self.assertEqual(s["state"], "confirmed")
            self.assertNotEqual(s["delta"], 0)
            self.assertLessEqual(abs(s["delta"]), s["max_step"])
            h[s["support"]] = s["to_h"]
            self.assertLessEqual(abs(h["A"] - h["B"]), 2)
        # 站端真实高度到位
        self.assertEqual(self.station("A")["app"].service.height(), 12)
        self.assertEqual(self.station("B")["app"].service.height(), 12)
        # 完工后按最后确认高度办理普通许可
        ok = self.dpost("/licenses", {"op_id": "L-after", "support": "A",
                                      "lo": 12, "hi": 13})
        self.assertTrue(ok.ok, ok.payload)

    def test_progress_distinguishes_plan_inflight_confirmed_and_back_at_start(self):
        self.isolate("A", "B")
        job_id = self.start_job("adj-progress", [
            {"support": "A", "target_h": 12}, {"support": "B", "target_h": 12}])
        view = self.dget(f"/adjustments/{job_id}").payload
        self.assertEqual(view["status"], "executing")
        self.assertGreaterEqual(view["counts"]["planned"], 2)
        # 直接让 A 站持久执行第一条（消息送达、确认回程丢失）
        first = view["steps"][0]
        resp = client.post(self.cluster.base_urls["A"], "/messages", {
            "op_id": first["msg_op_id"], "kind": "adj_move",
            "send_seq": first["send_seq"], "job_id": job_id,
            "cmd_seq": first["step_no"], "support": "A",
            "from_h": first["from_h"], "to_h": first["to_h"],
            "delta": first["delta"], "max_step": first["max_step"],
            "machine_lo": 0, "machine_hi": 20,
        })
        self.assertTrue(resp.ok, resp.payload)
        # 调度台仍不知道结果：已确认数不增加，也不会推进别的动作
        view = self.dget(f"/adjustments/{job_id}").payload
        self.assertEqual(view["counts"]["confirmed"], 0)
        self.assertGreaterEqual(view["counts"]["planned"], 2)
        self.reconnect()
        final = self.wait_terminal(job_id)
        self.assertEqual(final["status"], "completed")
        self.assertEqual(final["counts"]["confirmed"], len(final["steps"]))
        self.assertEqual(final["counts"]["inflight"], 0)

    def test_no_safe_path_moves_nothing_and_replays_same_verdict(self):
        before = self.dget("/state").payload
        r = self.dpost("/adjustments", {"op_id": "adj-bad", "max_step": 5,
                                        "points": [{"support": "A", "target_h": 15}]})
        self.assertEqual(r.status, 409)
        self.assertEqual(r.payload["error"], "no_safe_path")
        self.assertEqual(r.payload["reason"], "target_not_safe")
        # 没有任何支点被移动、没有残留作业占用
        after = self.dget("/state").payload
        self.assertEqual([s["last_verified_h"] for s in after["supports"]],
                         [s["last_verified_h"] for s in before["supports"]])
        self.assertIsNone(after["active_adjustment"])
        # 同操作号重放给出同样结论
        again = self.dpost("/adjustments", {"op_id": "adj-bad", "max_step": 5,
                                            "points": [{"support": "A", "target_h": 15}]})
        self.assertEqual(again.status, 409)
        self.assertEqual(again.payload["reason"], "target_not_safe")

    def test_participant_with_open_license_is_rejected(self):
        self.dpost("/licenses", {"op_id": "L1", "support": "A", "lo": 9, "hi": 11})
        r = self.dpost("/adjustments", {"op_id": "adj-x", "max_step": 1,
                                        "points": [{"support": "A", "target_h": 11}]})
        self.assertEqual(r.status, 409)
        self.assertEqual(r.payload["error"], "license_open")

    def test_only_one_job_runs_and_freeze_blocks_new_licenses(self):
        self.isolate("A")
        job_id = self.start_job("adj-held", [{"support": "A", "target_h": 12}])
        # 参与点 A、直接差高邻居 B 不能新签普通许可
        for code in ("A", "B"):
            r = self.dpost("/licenses", {"op_id": f"L-{code}", "support": code,
                                         "lo": 9, "hi": 11})
            self.assertEqual(r.status, 409)
            self.assertEqual(r.payload["error"], "adjustment_frozen")
        # 与参与点没有直接差高限制的 C 照常使用原接口
        self.assertTrue(self.dpost("/licenses", {
            "op_id": "L-C", "support": "C", "lo": 5, "hi": 15}).ok)
        # 差高限制冻结
        rc = self.dpost("/supports", {"op_id": "chg",
                                      "constraints": [{"a": "A", "b": "B",
                                                       "max_diff": 9}]})
        self.assertEqual(rc.status, 409)
        self.assertEqual(rc.payload["error"], "adjustment_frozen")
        # 同时间不能再开第二张调姿单
        second = self.dpost("/adjustments", {"op_id": "adj-2", "max_step": 1,
                                             "points": [{"support": "C",
                                                         "target_h": 11}]})
        self.assertEqual(second.status, 409)
        self.assertEqual(second.payload["error"], "adjustment_active")
        self.reconnect()
        self.assertEqual(self.wait_terminal(job_id)["status"], "completed")
        # 作业结束后冻结解除
        self.assertTrue(self.dpost("/licenses", {
            "op_id": "L-B-after", "support": "B", "lo": 10, "hi": 12}).ok)

    def test_non_participant_keeps_moving_within_its_license(self):
        # B 先拿到窄许可 [9,11]；A 在 [9,11] 内调姿对 B 的整个占用区间都安全
        p = self.dpost("/licenses", {"op_id": "Lb", "support": "B",
                                     "lo": 9, "hi": 11})["license"]["permit_no"]
        self.cluster.st("B", "POST", "/station/claim",
                        {"op_id": "cb", "permit_no": p})
        job_id = self.start_job("adj-a", [{"support": "A", "target_h": 11}])
        # 未参与的 B 在自己原许可内自行升降，调度台不阻拦
        self.assertEqual(self.cluster.st("B", "POST", "/station/move", {
            "op_id": "b1", "target_h": 9, "permit_no": p})["height"], 9)
        self.assertEqual(self.cluster.st("B", "POST", "/station/move", {
            "op_id": "b2", "target_h": 11, "permit_no": p})["height"], 11)
        self.assertEqual(self.wait_terminal(job_id)["status"], "completed")

    def test_abort_with_lost_confirmation_returns_safely_to_start(self):
        # 关键场景：站端已移动，但调度台没收到确认时值班员中止
        self.isolate("A")
        job_id = self.start_job("adj-abort", [
            {"support": "A", "target_h": 12}, {"support": "B", "target_h": 12}])
        view = self.dget(f"/adjustments/{job_id}").payload
        first = view["steps"][0]
        # 第一条动作直接送达 A 站并持久执行，但确认在回程丢失
        moved = client.post(self.cluster.base_urls["A"], "/messages", {
            "op_id": first["msg_op_id"], "kind": "adj_move",
            "send_seq": first["send_seq"], "job_id": job_id,
            "cmd_seq": first["step_no"], "support": "A",
            "from_h": first["from_h"], "to_h": first["to_h"],
            "delta": first["delta"], "max_step": first["max_step"],
            "machine_lo": 0, "machine_hi": 20,
        })
        self.assertEqual(moved.payload["outcome"], "moved")
        self.assertEqual(self.station("A")["app"].service.height(), 11)
        # 调度台视角没有任何已确认动作（确认在回程丢失），且不会推进别的动作
        self.assertEqual(self.dget(f"/adjustments/{job_id}").payload
                         ["counts"]["confirmed"], 0)
        self.assertEqual(self.dget(f"/adjustments/{job_id}").payload
                         ["counts"]["inflight"], 1)
        # 中止受理
        ab = self.dpost(f"/adjustments/{job_id}/abort", {"op_id": "abort-1"})
        self.assertEqual(ab.status, 202)
        # 受理后不出现新的前进动作
        before = [s["step_no"] for s in
                  self.dget(f"/adjustments/{job_id}").payload["steps"]
                  if s["phase"] == "forward"]
        self.reconnect()
        final = self.wait_terminal(job_id)
        after = [s["step_no"] for s in final["steps"] if s["phase"] == "forward"]
        self.assertEqual(before, after)  # 没有复活/新增前进动作
        self.assertEqual(final["status"], "aborted")
        self.assertTrue(final["back_at_start"])
        self.assertEqual(final["confirmed_heights"], {"A": 10, "B": 10})
        # 站端真实高度也回到开工姿态
        self.assertEqual(self.station("A")["app"].service.height(), 10)
        self.assertEqual(self.station("B")["app"].service.height(), 10)
        # 回退步骤与前进同样守步长与边界，且全部确认后才结束
        rollback = [s for s in final["steps"] if s["phase"] == "rollback"]
        self.assertTrue(rollback)
        self.assertTrue(all(s["state"] == "confirmed" for s in rollback))
        # 占用解除：按开工高度签发普通许可
        ok = self.dpost("/licenses", {"op_id": "L-resume", "support": "A",
                                      "lo": 10, "hi": 11})
        self.assertTrue(ok.ok, ok.payload)
        # 中止幂等：同一操作号重放不改变结论
        again = self.dpost(f"/adjustments/{job_id}/abort", {"op_id": "abort-1"})
        self.assertTrue(again.payload.get("replayed"))

    def test_abort_before_any_confirmation_finishes_at_start(self):
        self.isolate("A", "B")
        job_id = self.start_job("adj-abort2", [{"support": "A", "target_h": 12}])
        self.dpost(f"/adjustments/{job_id}/abort", {"op_id": "ab-2"})
        self.reconnect()
        final = self.wait_terminal(job_id)
        self.assertEqual(final["status"], "aborted")
        self.assertTrue(final["back_at_start"])
        self.assertEqual(final["confirmed_heights"], {"A": 10})
        self.assertEqual(self.station("A")["app"].service.height(), 10)

    def test_station_rejection_fails_job_and_abort_releases_it(self):
        self.isolate("A")
        # 合法目标 12（步长 2 时两步到达），但站端拒绝第一条越界动作
        job_id = self.start_job("adj-fail", [{"support": "A", "target_h": 12}],
                                max_step=2)
        first = self.dget(f"/adjustments/{job_id}").payload["steps"][0]
        # 伪造一条越界的站端拒绝事件（步长超上限）
        bad = client.post(self.cluster.base_urls["A"], "/messages", {
            "op_id": first["msg_op_id"], "kind": "adj_move",
            "send_seq": first["send_seq"], "job_id": job_id,
            "cmd_seq": first["step_no"], "support": "A",
            "from_h": 10, "to_h": 14, "delta": 4, "max_step": 2,
            "machine_lo": 0, "machine_hi": 20,
        })
        self.assertEqual(bad.payload["outcome"], "bad_step")
        self.reconnect()
        # 拒绝事件回报后作业失败并保持冻结
        for _ in range(40):
            time.sleep(0.05)
            self.dpost("/messages", {})
            v = self.dget(f"/adjustments/{job_id}").payload
            if v["status"] == "failed":
                break
        self.assertEqual(v["status"], "failed")
        self.assertIsNotNone(v["fail_reason"])
        locked = self.dpost("/licenses", {"op_id": "Lx", "support": "A",
                                          "lo": 10, "hi": 11})
        self.assertEqual(locked.payload["error"], "adjustment_frozen")
        # 失败后值班员中止以解除占用（无已确认移动，原地即开工姿态）
        self.dpost(f"/adjustments/{job_id}/abort", {"op_id": "ab-fail"})
        final = self.wait_terminal(job_id)
        self.assertEqual(final["status"], "aborted")
        self.assertTrue(final["back_at_start"])

    def test_restart_both_sides_then_retry_resumes_job(self):
        self.isolate("A", "B")
        job_id = self.start_job("adj-restart", [
            {"support": "A", "target_h": 12}, {"support": "B", "target_h": 12}])
        # 调度台带着同一个库重启
        self.cluster.stop_dispatch()
        self.cluster.restart_dispatch()
        view = self.dget(f"/adjustments/{job_id}").payload
        self.assertEqual(view["status"], "executing")
        # 现场站也重启（沿用本地库）
        self.cluster.stop_station("A")
        self.cluster.start_station("A")
        self.reconnect()
        # 显式重试接续，不靠超时猜测
        final = None
        for _ in range(50):
            time.sleep(0.05)
            self.dpost(f"/adjustments/{job_id}/retry", {})
            final = self.dget(f"/adjustments/{job_id}").payload
            if final["status"] in ("completed", "aborted", "failed"):
                break
        self.assertEqual(final["status"], "completed")
        self.assertEqual(final["confirmed_heights"], {"A": 12, "B": 12})
        # 旧指令重送：站端回放原结果，不重复升降
        s1 = next(s for s in final["steps"] if s["step_no"] == 1)
        replay = self.cluster.st("A", "POST", "/messages", {
            "op_id": s1["msg_op_id"], "kind": "adj_move",
            "send_seq": s1["send_seq"], "job_id": job_id,
            "cmd_seq": s1["step_no"], "support": "A",
            "from_h": s1["from_h"], "to_h": s1["to_h"],
            "delta": s1["delta"], "max_step": s1["max_step"],
            "machine_lo": 0, "machine_hi": 20,
        })
        self.assertTrue(replay.payload.get("replayed"))
        self.assertEqual(self.station("A")["app"].service.height(), 12)

    def test_retry_while_unreachable_does_not_guess_outcome(self):
        self.isolate("A")
        job_id = self.start_job("adj-retry", [{"support": "A", "target_h": 12}])
        # 站不可达：反复重试，作业始终停在同一条在途动作上，不会跳到下一步
        for _ in range(3):
            r = self.dpost(f"/adjustments/{job_id}/retry", {})
            self.assertEqual(r.status, 200)
            view = self.dget(f"/adjustments/{job_id}").payload
            self.assertEqual(view["counts"]["inflight"], 1)
            self.assertEqual(view["counts"]["confirmed"], 0)
        self.reconnect()
        final = self.wait_terminal(job_id)
        self.assertEqual(final["status"], "completed")
        self.assertEqual(final["confirmed_heights"], {"A": 12})


if __name__ == "__main__":
    unittest.main()
