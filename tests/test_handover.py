"""控制权交接端到端测试。

覆盖题目要求的全部关键性质：
- 交接前许可全部结束、调姿作业完成/复位，否则不受理；
- 交接期间两台暂停新签发/调姿/配置变更；接收台必须确认接收；
- 成功后只有接收台能操作；旧台关闭后新台经 HTTP 实际指挥现场站
  （签发普通许可 + 调姿动作真实移动支点）；
- 交接确认丢失后查询/重试收敛到同一终局；
- 取消与交接竞争只有一个终局（提交先终局 / 取消先终局两个方向）；
- 交回原台后，旧控制期间的迟到回报与指令按代次隔离，不改当前状态；
- 各台操作号可以相同；旧台已办操作仍能在原台按操作号查回；
- 调度台/现场站重启后凭各自库续跑、幂等收敛。
"""

import json
import time
import unittest
import urllib.error
import urllib.request

from leveling import client
from tests.handover_harness import HandoverLab, wait_until


class HandoverTestBase(unittest.TestCase):
    def setUp(self):
        self.lab = HandoverLab(codes=("A", "B"))
        self.lab.register(constraints=[{"a": "A", "b": "B", "max_diff": 6}])

    def tearDown(self):
        self.lab.close()

    def full_handover(self, giver="d1", receiver="d2", op="ho-1",
                      accept_op="acc-1", commit_op="commit-1", receiver_url=None):
        hid = self.lab.create_handover(giver, receiver, op, receiver_url=receiver_url)
        acc = self.lab.dpost(receiver, f"/handovers/{hid}/accept", {"op_id": accept_op})
        self.assertTrue(acc.ok, acc.payload)
        self.assertIsNotNone(self.lab.wait_handover(giver, hid, "accepted"))
        com = self.lab.dpost(giver, f"/handovers/{hid}/commit", {"op_id": commit_op})
        self.assertIn(com.status, (200, 202), com.payload)
        self.assertIsNotNone(self.lab.wait_handover(giver, hid, "committed"))
        self.assertIsNotNone(self.lab.wait_handover(receiver, hid, "committed"))
        return hid

    def wait_d2_height(self, code, h, tries=100):
        def ok():
            st = self.lab.dget("d2", "/state").payload
            s = next(x for x in st["supports"] if x["support"] == code)
            return s if s["last_verified_h"] == h else None
        return wait_until(ok, tries=tries, delay=0.03)

    def wait_height(self, key, code, h, tries=100):
        def ok():
            st = self.lab.dget(key, "/state").payload
            s = next(x for x in st["supports"] if x["support"] == code)
            return s if s["last_verified_h"] == h else None
        return wait_until(ok, tries=tries, delay=0.03)

    def wait_job(self, key, job_id, terminal=("completed", "aborted", "failed")):
        def done():
            j = self.lab.dget(key, f"/adjustments/{job_id}").payload
            return j if j["status"] in terminal else None
        return wait_until(done, tries=200, delay=0.03)


class PreconditionAndSuspensionTest(HandoverTestBase):
    def test_open_license_blocks_acceptance_until_closed(self):
        r = self.lab.dpost("d1", "/licenses", {"op_id": "L-open", "support": "A",
                                               "lo": 9, "hi": 11})
        self.assertTrue(r.ok, r.payload)
        p = r["license"]["permit_no"]
        blocked = self.lab.dpost("d1", "/handovers", {
            "op_id": "ho-blocked", "receiver_url": self.lab.dispatches["d2"]["url"]})
        self.assertEqual(blocked.status, 409)
        self.assertEqual(blocked.payload["error"], "handover_not_settled")
        self.assertEqual(blocked.payload["details"]["open_licenses"][0]["permit_no"], p)
        # 交接单没有落库（被前置条件拒绝），d2 也看不到任何交接
        self.assertEqual(self.lab.dget("d2", "/handovers").payload["handovers"], [])
        # 办结许可后即可发起
        self.lab.settle_license("d1", p, "end-open")
        hid = self.lab.create_handover("d1", "d2", "ho-ok")
        self.assertEqual(self.lab.handover_view("d1", hid)["state"], "requested")

    def test_running_adjustment_blocks_handover_and_completed_one_does_not(self):
        # 让 d1 到 A 站的链路断掉：调姿第一条动作只能排队/失败，作业停在 executing
        dead = "http://127.0.0.1:1/blackhole-adj"
        self.lab.dpost("d1", "/redirect", {"op_id": "rd-a", "station": "A", "url": dead})
        self.lab.spost("A", "/station/config", {"dispatch_url": dead})
        adj = self.lab.dpost("d1", "/adjustments", {
            "op_id": "adj-running", "max_step": 1,
            "points": [{"support": "A", "target_h": 12}]})
        self.assertEqual(adj.status, 202, adj.payload)
        jid = adj.payload["result"]["job"]["job_id"]
        time.sleep(0.1)
        job = self.lab.dget("d1", f"/adjustments/{jid}").payload
        self.assertEqual(job["status"], "executing")
        blocked = self.lab.dpost("d1", "/handovers", {
            "op_id": "ho-job", "receiver_url": self.lab.dispatches["d2"]["url"]})
        self.assertEqual(blocked.status, 409)
        self.assertEqual(blocked.payload["error"], "handover_not_settled")
        self.assertTrue(blocked.payload["details"]["open_adjustments"])
        # 恢复链路，重试把作业推进到完成（A 从 10 到 12，两步）
        self.lab.dpost("d1", "/redirect", {"op_id": "rd-a-back", "station": "A",
                                           "url": self.lab.stations["A"]["url"]})
        self.lab.spost("A", "/station/config",
                        {"dispatch_url": self.lab.dispatches["d1"]["url"]})
        final = None
        for _ in range(150):
            self.lab.dpost("d1", f"/adjustments/{jid}/retry", {})
            final = self.lab.dget("d1", f"/adjustments/{jid}").payload
            if final["status"] in ("completed", "aborted", "failed"):
                break
            time.sleep(0.03)
        self.assertEqual(final["status"], "completed", final)
        # 已完成的作业不再阻挡交接
        hid = self.lab.create_handover("d1", "d2", "ho-after-job")
        self.assertTrue(hid)

    def test_operations_suspended_while_handover_pending(self):
        hid = self.lab.create_handover("d1", "d2", "ho-pending")
        cases = [
            ("d1", "POST", "/licenses",
             {"op_id": "L-during", "support": "A", "lo": 10, "hi": 11}, "handover_in_progress"),
            ("d1", "POST", "/supports",
             {"op_id": "chg-during", "constraints": [{"a": "A", "b": "B", "max_diff": 9}]},
             "handover_in_progress"),
            ("d1", "POST", "/redirect",
             {"op_id": "rd-during", "station": "A", "url": "http://127.0.0.1:1/x"},
             "handover_in_progress"),
        ]
        for key, method, path, body, code in cases:
            r = self.lab.d(key, method, path, body)
            self.assertEqual(r.status, 409, (path, r.payload))
            self.assertEqual(r.payload["error"], code, (path, r.payload))
        # 接收台在确认前也不能对该托台做配置变更（它尚无配置，登记即被交接闸门拦）
        r = self.lab.dpost("d2", "/supports", {"op_id": "init-d2", "supports": [],
                                                "constraints": []})
        # 空登记在闸门之后才校验内容；default 托台已有 pending 交接记录
        self.assertIn(r.payload.get("error"), ("handover_in_progress",))


class AcceptanceGateTest(HandoverTestBase):
    def test_commit_before_receiver_accept_is_rejected_and_accept_then_commit_works(self):
        hid = self.lab.create_handover("d1", "d2", "ho-needs-accept")
        # 接收台只收到要约（offered），值班员尚未确认：交侧提交被拒
        self.assertEqual(self.lab.handover_view("d2", hid)["state"], "offered")
        early = self.lab.dpost("d1", f"/handovers/{hid}/commit", {"op_id": "commit-early"})
        self.assertEqual(early.status, 409)
        self.assertEqual(early.payload["error"], "receiver_not_accepted")
        # 接收台确认后即可提交收敛
        acc = self.lab.dpost("d2", f"/handovers/{hid}/accept", {"op_id": "acc"})
        self.assertTrue(acc.ok, acc.payload)
        self.assertIsNotNone(self.lab.wait_handover("d1", hid, "accepted"))
        com = self.lab.dpost("d1", f"/handovers/{hid}/commit", {"op_id": "commit"})
        self.assertTrue(com.ok, com.payload)
        self.assertIsNotNone(self.lab.wait_handover("d1", hid, "committed"))
        self.assertIsNotNone(self.lab.wait_handover("d2", hid, "committed"))


class HappyCutoverTest(HandoverTestBase):
    def test_full_cutover_old_desk_shutdown_new_desk_commands_stations(self):
        # 旧控制期间：d1 用操作号 L1 办过一张许可并办结，留下可查历史
        r = self.lab.dpost("d1", "/licenses", {"op_id": "L1", "support": "A",
                                               "lo": 9, "hi": 11})
        self.assertTrue(r.ok, r.payload)
        old_permit = r["license"]["permit_no"]
        self.lab.spost("A", "/station/claim", {"op_id": "claim-old", "permit_no": old_permit})
        mv = self.lab.spost("A", "/station/move",
                            {"op_id": "move-old", "target_h": 11, "permit_no": old_permit})
        self.assertEqual(mv["height"], 11)
        op = self.lab.settle_license("d1", old_permit, "end-old")
        self.assertEqual(op["status"], "accepted")
        self.assertEqual(self.lab.dget("d1", "/ops/L1").payload["status"], "done")

        hid = self.full_handover()

        # 代次与控制归属
        d1_cradle = self.lab.dget("d1", "/desk").payload["cradles"][0]
        d2_cradle = self.lab.dget("d2", "/desk").payload["cradles"][0]
        self.assertEqual((d1_cradle["epoch"], d1_cradle["i_control"]), (2, 0))
        self.assertEqual((d2_cradle["epoch"], d2_cradle["i_control"]), (2, 1))
        # 现场站已被交接收尾切到新台、代次 2，进程与库原样沿用
        ctrl = self.lab.station_control("A")
        self.assertEqual(ctrl["control_epoch"], 2)
        self.assertEqual(ctrl["controller_desk_id"], "DESK-LOADING")
        self.assertEqual(self.lab.sget("A", "/station").payload["dispatch_url"],
                         self.lab.dispatches["d2"]["url"])
        # 新台凭清单拿到支点高度/限位/差高约束
        sup = {s["support"]: s for s in self.lab.dget("d2", "/supports").payload["supports"]}
        self.assertEqual(sup["A"]["last_verified_h"], 11)
        self.assertEqual(sup["A"]["machine"], [0, 20])
        self.assertEqual(sup["B"]["last_verified_h"], 10)
        self.assertIn({"a": "A", "b": "B", "max_diff": 6},
                      self.lab.dget("d2", "/supports").payload["constraints"])

        # 成功后只有接收台能继续：旧台所有变更被拒
        for path, body in (
            ("/licenses", {"op_id": "L-after", "support": "A", "lo": 11, "hi": 12}),
            ("/adjustments", {"op_id": "adj-after", "max_step": 1,
                              "points": [{"support": "A", "target_h": 12}]}),
        ):
            rr = self.lab.dpost("d1", path, body)
            self.assertEqual(rr.status, 409, (path, rr.payload))
            self.assertEqual(rr.payload["error"], "control_not_held")

        # 旧台关机（HTTP 进程关闭；真实跨进程演示见 test_handover_cross_process）
        self.lab.stop_dispatch("d1")
        with self.assertRaises(Exception):
            urllib.request.urlopen(self.lab.dispatches["d1"]["url"] + "/", timeout=1)

        # 新台用【相同操作号 L1、相同区间】签发：两库各自独立，站端按代次重建许可
        r2 = self.lab.dpost("d2", "/licenses", {"op_id": "L1", "support": "A",
                                                 "lo": 9, "hi": 11})
        self.assertTrue(r2.ok, r2.payload)
        new_permit = r2["license"]["permit_no"]
        self.assertEqual(new_permit, old_permit)  # 同内容同操作号 -> 同许可号，但代次不同
        self.lab.spost("A", "/station/claim", {"op_id": "claim-new", "permit_no": new_permit})
        mv2 = self.lab.spost("A", "/station/move",
                              {"op_id": "move-new", "target_h": 11, "permit_no": new_permit})
        self.assertEqual(mv2["height"], 11)
        self.assertIsNotNone(self.wait_d2_height("A", 11))
        # 新台办结这张许可，再用调姿作业实际指挥 A 站 11 -> 12
        self.lab.settle_license("d2", new_permit, "end-new")
        adj = self.lab.dpost("d2", "/adjustments", {
            "op_id": "adj-loading", "max_step": 1,
            "points": [{"support": "A", "target_h": 12}]})
        self.assertEqual(adj.status, 202, adj.payload)
        job = self.wait_job("d2", adj.payload["result"]["job"]["job_id"])
        self.assertEqual(job["status"], "completed", job)
        self.assertEqual(job["confirmed_heights"], {"A": 12})
        self.assertEqual(self.lab.station_height("A"), 12)
        # 站端台账里新期间指令带 epoch=2
        st = self.lab.sget("A", "/station").payload
        self.assertTrue(any(e.get("epoch") == 2 and e["action"] == "adj_move"
                            for e in st["recent_events"]))
        # 旧台库里的旧操作仍在原库可查（它只是关机，库文件未动）
        # （重启查询在交回测试中覆盖）


class ConfirmationLossAndRaceTest(HandoverTestBase):
    def test_lost_acceptance_notice_retry_converges(self):
        relay = self.lab.add_relay("d1", hook=lambda m, p, b:
                                   "drop_request" if p.endswith("/handovers/peer/accepted")
                                   else "forward")
        self.lab.set_dispatch_public_url("d1", relay.url)
        hid = self.lab.create_handover("d1", "d2", "ho-lost-accept")
        acc = self.lab.dpost("d2", f"/handovers/{hid}/accept", {"op_id": "acc"})
        self.assertFalse(acc.payload["notify"]["ok"])  # 确认回调被丢
        time.sleep(0.1)
        self.assertEqual(self.lab.handover_view("d1", hid)["state"], "requested")
        self.assertEqual(self.lab.handover_view("d2", hid)["state"], "accepted")
        # 交出台重试：重发 offer，接收台回放 accepted，交侧收敛
        r = self.lab.dpost("d1", f"/handovers/{hid}/retry", {})
        self.assertTrue(r.ok, r.payload)
        self.assertIsNotNone(self.lab.wait_handover("d1", hid, "accepted"))
        relay.hook = lambda m, p, b: "forward"
        com = self.lab.dpost("d1", f"/handovers/{hid}/commit", {"op_id": "commit"})
        self.assertTrue(com.ok, com.payload)
        self.assertIsNotNone(self.lab.wait_handover("d1", hid, "committed"))
        self.assertIsNotNone(self.lab.wait_handover("d2", hid, "committed"))
        self.assertEqual(self.lab.station_control("A")["control_epoch"], 2)

    def test_lost_commit_ack_then_cancel_race_commit_is_single_terminal(self):
        budget = {"drop": 1}

        def hook(method, path, body):
            if path.endswith("/handovers/peer/commit") and budget["drop"] > 0:
                budget["drop"] -= 1
                return "drop_response"  # 接收台已提交，回程确认丢失
            return "forward"

        relay = self.lab.add_relay("d2", hook=hook)
        hid = self.lab.create_handover("d1", "d2", "ho-race-commit",
                                       receiver_url=relay.url)
        self.lab.dpost("d2", f"/handovers/{hid}/accept", {"op_id": "acc"})
        self.assertIsNotNone(self.lab.wait_handover("d1", hid, "accepted"))
        com = self.lab.dpost("d1", f"/handovers/{hid}/commit", {"op_id": "commit-1"})
        self.assertEqual(com.status, 202)
        self.assertEqual(com.payload["handover"]["state"], "committing")  # 结果未知
        # 接收台实际已终局并切换了站
        self.assertEqual(self.lab.handover_view("d2", hid)["state"], "committed")
        self.assertIsNotNone(self.lab.handover_view("d2", hid)["activation"])
        # 值班员取消：与未知结果的交接竞争，接收台仲裁为 committed
        cancel = self.lab.dpost("d1", f"/handovers/{hid}/cancel",
                                {"op_id": "cancel-1", "reason": "race"})
        self.assertEqual(cancel.status, 200, cancel.payload)
        self.assertEqual(cancel.payload["cancel_outcome"], "lost_commit")
        self.assertEqual(self.lab.handover_view("d1", hid)["state"], "committed")
        # 反复重试/重放都收敛到同一终局，不产生第二结果
        for _ in range(3):
            self.lab.dpost("d1", f"/handovers/{hid}/retry", {})
            self.lab.dpost("d1", f"/handovers/{hid}/cancel", {"op_id": "cancel-1"})
        self.assertEqual(self.lab.handover_view("d1", hid)["state"], "committed")
        self.assertEqual(self.lab.handover_view("d2", hid)["state"], "committed")
        self.assertEqual(self.lab.dpost("d1", "/licenses",
                                        {"op_id": "z", "support": "A", "lo": 10, "hi": 11}
                         ).payload["error"], "control_not_held")
        self.assertTrue(self.lab.dpost("d2", "/licenses",
                                        {"op_id": "L-d2-alive", "support": "A",
                                         "lo": 9, "hi": 11}).ok)

    def test_cancel_first_makes_late_commit_lose_and_giver_keeps_control(self):
        hid = self.lab.create_handover("d1", "d2", "ho-race-cancel")
        self.lab.dpost("d2", f"/handovers/{hid}/accept", {"op_id": "acc"})
        self.assertIsNotNone(self.lab.wait_handover("d1", hid, "accepted"))
        cancel = self.lab.dpost("d1", f"/handovers/{hid}/cancel",
                                {"op_id": "cancel-2", "reason": "不交接了"})
        self.assertEqual(cancel.payload["cancel_outcome"], "canceled")
        self.assertIsNotNone(self.lab.wait_handover("d2", hid, "canceled"))
        # 一封迟到的 commit 信封（可能在取消前已发出、乱序后到）
        v = self.lab.handover_view("d1", hid)
        env = {"protocol": "cradle-handover/1", "msg_id": f"{hid}:commit-late",
               "kind": "commit", "handover_id": hid, "cradle_id": v["cradle_id"],
               "epoch": v["epoch"], "giver": v["giver"], "receiver": v["receiver"],
               "manifest": v["manifest"], "manifest_hash": v["manifest_hash"]}
        late = self.lab.d("d2", "POST", f"/handovers/peer/commit", env)
        self.assertEqual(late.status, 200)
        self.assertEqual(late.payload["state"], "canceled")
        self.assertFalse(late.payload["commit_accepted"])
        # 取消成功：交出台继续，可立即签发
        ok = self.lab.dpost("d1", "/licenses",
                             {"op_id": "L-after-cancel", "support": "A", "lo": 9, "hi": 11})
        self.assertTrue(ok.ok, ok.payload)
        # 已取消的单子不能再提交；重复取消幂等
        self.assertEqual(self.lab.dpost("d1", f"/handovers/{hid}/commit",
                                        {"op_id": "late"}).status, 409)
        again = self.lab.dpost("d1", f"/handovers/{hid}/cancel", {"op_id": "cancel-2"})
        self.assertTrue(again.ok)
        self.assertEqual(again.payload["outcome"], "canceled")


class HandbackAndLateMessageTest(HandoverTestBase):
    def _run_d2_period(self):
        """d2 接管后把 A 从 10 指挥到 12，并留下 d2 期间的许可/作业与消息。"""
        r = self.lab.dpost("d2", "/licenses", {"op_id": "L-d2", "support": "A",
                                               "lo": 9, "hi": 12})
        self.assertTrue(r.ok, r.payload)
        p = r["license"]["permit_no"]
        self.lab.spost("A", "/station/claim", {"op_id": "c-d2", "permit_no": p})
        self.lab.spost("A", "/station/move", {"op_id": "m-d2", "target_h": 11, "permit_no": p})
        self.lab.settle_license("d2", p, "end-d2")
        adj = self.lab.dpost("d2", "/adjustments", {
            "op_id": "adj-d2", "max_step": 1,
            "points": [{"support": "A", "target_h": 12}]})
        self.assertEqual(adj.status, 202, adj.payload)
        job = self.wait_job("d2", adj.payload["result"]["job"]["job_id"])
        self.assertEqual(job["status"], "completed", job)
        return job

    def test_handback_then_late_messages_are_attributed_and_ignored(self):
        hid1 = self.full_handover(op="ho-to-loading")
        job = self._run_d2_period()
        self.assertEqual(self.lab.station_height("A"), 12)

        # 双方调度台各自重启（同库同端口），查询旧交接进度仍在
        self.lab.restart_dispatch("d1")
        self.assertEqual(self.lab.handover_view("d1", hid1)["state"], "committed")
        self.lab.restart_dispatch("d2")
        self.assertEqual(self.lab.handover_view("d2", hid1)["state"], "committed")
        # 现场站也重启，本地高度/代次/台账保留
        self.lab.restart_station("A")
        st = self.lab.sget("A", "/station").payload
        self.assertEqual(st["height"], 12)
        self.assertEqual(st["control"]["control_epoch"], 2)

        # 另办一次交接把托台交回原台（不能在已完成的单子上直接交回）
        hid_back = self.lab.create_handover("d2", "d1", "ho-back")
        self.lab.dpost("d1", f"/handovers/{hid_back}/accept", {"op_id": "acc-back"})
        self.assertIsNotNone(self.lab.wait_handover("d2", hid_back, "accepted"))
        cb = self.lab.dpost("d2", f"/handovers/{hid_back}/commit", {"op_id": "commit-back"})
        self.assertTrue(cb.ok, cb.payload)
        self.assertIsNotNone(self.lab.wait_handover("d1", hid_back, "committed"))
        self.assertIsNotNone(self.lab.wait_handover("d2", hid_back, "committed"))
        self.assertEqual(self.lab.dget("d1", "/desk").payload["cradles"][0]["epoch"], 3)
        self.assertEqual(self.lab.dget("d1", "/desk").payload["cradles"][0]["i_control"], 1)
        self.assertEqual(self.lab.station_control("A")["control_epoch"], 3)
        # 原台凭交接清单恢复 d2 结束时的真实姿态 12
        sup_a = next(s for s in self.lab.dget("d1", "/supports").payload["supports"]
                     if s["support"] == "A")
        self.assertEqual(sup_a["last_verified_h"], 12)
        # d2 失去控制
        self.assertEqual(self.lab.dpost("d2", "/licenses",
                                         {"op_id": "L-d2-after", "support": "A",
                                          "lo": 12, "hi": 13}
                                         ).payload["error"], "control_not_held")

        # 1) 迟到的 d2 期间回报（epoch=2）送到原台 d1：只归档，不改高度/许可/作业
        late_report = self.lab.dpost("d1", "/reports", {"station": "A", "events": [
            {"event_id": 9001, "action": "move", "permit_no": "P-D2-OLD",
             "from_h": 12, "to_h": 5, "epoch": 2},
            {"event_id": 9002, "action": "adj_move", "job_id": job["job_id"],
             "cmd_seq": 99, "to_h": 9, "epoch": 2}]})
        self.assertTrue(late_report.ok)
        statuses = {a["event_id"]: a["status"] for a in late_report.payload["acknowledged"]}
        self.assertEqual(statuses[9001], "attributed_past_period")
        self.assertEqual(statuses[9002], "attributed_past_period")
        sup_a = next(s for s in self.lab.dget("d1", "/supports").payload["supports"]
                     if s["support"] == "A")
        self.assertEqual(sup_a["last_verified_h"], 12)
        archived = [e for e in self.lab.dget("d1", "/events").payload["events"]
                    if e["event_id"] in (9001, 9002)]
        self.assertEqual({e["control_epoch"] for e in archived}, {2})
        # d1 的作业列表里没有被迟到事件唤起的新状态
        self.assertIsNone(self.lab.dget("d1", "/state").payload["active_adjustment"])

        # 2) 迟到的 d2 期间指令（真实 adj 步骤重放 + 伪造旧签发）到站：代次闸门拦截
        first_step = next(s for s in job["steps"] if s["phase"] == "forward" and s["state"] == "confirmed")
        replay = self.lab.spost("A", "/messages", {
            "op_id": first_step["msg_op_id"], "kind": "adj_move",
            "send_seq": first_step["send_seq"], "job_id": job["job_id"],
            "cmd_seq": first_step["step_no"], "support": "A",
            "from_h": first_step["from_h"], "to_h": first_step["to_h"],
            "delta": first_step["delta"], "max_step": first_step["max_step"],
            "machine_lo": 0, "machine_hi": 20, "epoch": 2})
        self.assertEqual(replay.payload.get("outcome"), "stale_epoch")
        old_issue = self.lab.spost("A", "/messages", {
            "op_id": "late-e2-issue-after-back", "kind": "issue", "send_seq": 99,
            "epoch": 2, "permit_no": "P-LATE-E2", "support": "A",
            "lo": 0, "hi": 20, "base_h": 12})
        self.assertEqual(old_issue.payload["outcome"], "stale_epoch")
        self.assertEqual(self.lab.station_height("A"), 12)
        permits = [p["permit_no"] for p in self.lab.sget("A", "/station").payload["permits"]]
        self.assertNotIn("P-LATE-E2", permits)

        # 3) 原台旧操作仍可在原台按操作号查回（新台的同名操作在另一库，互不影响）
        op_init = self.lab.dget("d1", "/ops/init")
        self.assertEqual(op_init.status, 200)
        self.assertEqual(op_init.payload["op_id"], "init")
        op_ho = self.lab.dget("d1", "/ops/ho-to-loading")
        self.assertEqual(op_ho.status, 200)
        self.assertEqual(op_ho.payload["status"], "accepted")  # 交接创建留痕随终局办结
        # 原台重新指挥现场站：新代次 3 的许可与移动
        r = self.lab.dpost("d1", "/licenses", {"op_id": "L-back-home", "support": "A",
                                                 "lo": 12, "hi": 13})
        self.assertTrue(r.ok, r.payload)
        p_back = r["license"]["permit_no"]
        self.lab.spost("A", "/station/claim", {"op_id": "c-back", "permit_no": p_back})
        mv = self.lab.spost("A", "/station/move",
                            {"op_id": "m-back", "target_h": 13, "permit_no": p_back})
        self.assertEqual(mv["height"], 13)
        self.assertIsNotNone(self.wait_height("d1", "A", 13))
        self.assertEqual(self.lab.station_height("A"), 13)


class RestartConvergenceTest(HandoverTestBase):
    def test_restart_giver_while_commit_unknown_then_retry_converges(self):
        budget = {"drop": 1}

        def hook(method, path, body):
            if path.endswith("/handovers/peer/commit") and budget["drop"] > 0:
                budget["drop"] -= 1
                return "drop_response"
            return "forward"

        relay = self.lab.add_relay("d2", hook=hook)
        hid = self.lab.create_handover("d1", "d2", "ho-restart", receiver_url=relay.url)
        self.lab.dpost("d2", f"/handovers/{hid}/accept", {"op_id": "acc"})
        self.assertIsNotNone(self.lab.wait_handover("d1", hid, "accepted"))
        com = self.lab.dpost("d1", f"/handovers/{hid}/commit", {"op_id": "commit"})
        self.assertEqual(com.payload["handover"]["state"], "committing")
        # 交出台与现场站各自重启（沿用库；接收台不重启）
        self.lab.restart_dispatch("d1")
        self.lab.restart_station("A")
        self.assertEqual(self.lab.handover_view("d1", hid)["state"], "committing")
        # 重启后查询进度，再 retry：中继故障已耗尽，重投 commit 被接收台幂等回放
        progress = self.lab.dget("d1", f"/handovers/{hid}").payload["handover"]
        self.assertEqual(progress["epoch"], 2)
        r = self.lab.dpost("d1", f"/handovers/{hid}/retry", {})
        self.assertTrue(r.ok, r.payload)
        self.assertIsNotNone(self.lab.wait_handover("d1", hid, "committed"))
        self.assertIsNotNone(self.lab.wait_handover("d2", hid, "committed"))
        self.assertEqual(self.lab.station_control("A")["control_epoch"], 2)
        # 重启后的新台（d2 一直在线）与重启后的站仍能完成一次许可往返
        ok = self.lab.dpost("d2", "/licenses", {"op_id": "L-post-restart", "support": "A",
                                                 "lo": 10, "hi": 12})
        self.assertTrue(ok.ok, ok.payload)


if __name__ == "__main__":
    unittest.main()
