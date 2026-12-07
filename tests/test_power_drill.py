"""备用供电演练端到端测试。

覆盖：
- 开轮前置结清、总电量登记、幂等与一轮一单；
- 站端按本地额度约束普通升降（离线微调、原地不耗电、反向照常耗）；
- 旗舰场景一：某站交还确认丢失时，调度台不释放电量，其他站拿不到同一笔电；
  确认补到后同一笔电才可拨给邻站；
- 旗舰场景二：调姿动作已执行但回报未到时，作业预留电量足以完成中止逆序回退；
  余额不足不开工、完工释放余量；
- 多站额度互相独立、演练期间可查原业务、交接必须等演练结束；
- 调度台重启后台账与幂等重放不重复扣费/返还，轮次之间不串账。

调度台与每个现场站各用自己的 SQLite 文件，全程只走 HTTP（与既有测试同一夹具）。
"""

import time
import unittest

from leveling import client
from tests import harness
from tests.handover_harness import FaultRelay


def wait_until(predicate, tries=120, delay=0.05):
    last = None
    for _ in range(tries):
        last = predicate()
        if last:
            return last
        time.sleep(delay)
    return last


class DropReturnAck:
    """故障中继钩子：武装期间丢弃所有携带 power_return_ack 的 /reports 请求。

    用 ``drop_request``（不上游）制造“站端已受理交还、确认永远没到调度台”。
    解除武装后显式 /station/sync 即可让确认收敛。
    """

    def __init__(self):
        self.armed = True
        self.dropped_batches = 0

    def hook(self, method, path, body):
        if self.armed and path == "/reports" and isinstance(body, bytes) \
                and b"power_return_ack" in body:
            self.dropped_batches += 1
            return "drop_request"
        return "forward"


class PowerDrillTest(unittest.TestCase):
    def setUp(self):
        self.cluster = harness.start_cluster({"A": {}, "B": {}, "C": {}})
        self.cluster.register(
            supports={
                "A": {"machine_lo": 0, "machine_hi": 20, "initial_h": 10},
                "B": {"machine_lo": 0, "machine_hi": 20, "initial_h": 10},
                "C": {"machine_lo": 0, "machine_hi": 20, "initial_h": 10},
            },
            constraints=[],
        )
        self.relays = []

    def tearDown(self):
        for relay in self.relays:
            relay.close()
        self.cluster.close()

    # ---------- 便捷封装 ----------

    def dget(self, path):
        return self.cluster.dget(path)

    def dpost(self, path, body):
        return self.cluster.dpost(path, body)

    def station_get(self, code, path):
        return client.get(self.cluster.base_urls[code], path)

    def station_post_direct(self, code, path, body):
        return client.post(self.cluster.base_urls[code], path, body)

    def start_drill(self, op_id="drill-1", total=20):
        r = self.dpost("/power-drill/start", {"op_id": op_id, "total": total})
        self.assertEqual(r.status, 200, r.payload)
        return r.payload["drill"]["round_id"]

    def drill(self):
        return self.dget("/power-drill").payload["drill"]

    def wait_accounting(self, **expected):
        def pred():
            acc = self.drill()["accounting"]
            return acc if all(acc.get(k) == v for k, v in expected.items()) else None
        return wait_until(pred)

    def isolate(self, *codes):
        """双向失联：调度台找不到站，站端回报也到不了调度台（站进程本机仍运行）。"""
        self.cluster.blackhole(*codes)
        for code in codes:
            dead = harness.dead_url(code, self.cluster.updates.get(code, 0))
            self.station_post_direct(code, "/station/config", {"dispatch_url": dead})

    def reconnect(self):
        self.cluster.unblackhole()
        for code in self.cluster.stations:
            self.station_post_direct(
                code, "/station/config", {"dispatch_url": self.cluster.dispatch_url})

    def issue_and_claim(self, code, op_lic, op_claim, lo=0, hi=20):
        r = self.dpost("/licenses", {"op_id": op_lic, "support": code, "lo": lo, "hi": hi})
        self.assertTrue(r.ok, r.payload)
        permit = r.payload["license"]["permit_no"]
        c = self.cluster.st(code, "POST", "/station/claim",
                             {"op_id": op_claim, "permit_no": permit})
        self.assertTrue(c.ok, c.payload)
        return permit

    def settle_license(self, permit_no, end_op):
        r = self.dpost(f"/licenses/{permit_no}", {"op_id": end_op, "mode": "end"})
        self.assertEqual(r.status, 202, r.payload)
        op = wait_until(lambda: (lambda o: o if o["status"] != "pending" else None)(
            self.dget(f"/ops/{end_op}").payload), tries=80, delay=0.05)
        self.assertIsNotNone(op, "结束许可操作未办结")
        return op

    def wait_job_terminal(self, job_id, tries=120):
        final = None
        for _ in range(tries):
            self.dpost("/messages", {})
            for code in self.cluster.stations:
                self.station_post_direct(code, "/station/sync", {})
            time.sleep(0.05)
            v = self.dget(f"/adjustments/{job_id}").payload
            final = v
            if v["status"] in ("completed", "aborted", "failed"):
                return v
        return final

    # ---------- 开轮与结清前置 ----------

    def test_start_requires_settled_business_and_is_idempotent(self):
        # 已有未结束普通许可：不能开轮
        self.issue_and_claim("A", "L-open", "claim-open", lo=9, hi=11)
        r = self.dpost("/power-drill/start", {"op_id": "drill-bad", "total": 20})
        self.assertEqual(r.status, 409)
        self.assertEqual(r.payload["error"], "drill_not_settled")
        self.assertTrue(r.payload["details"]["open_licenses"])

        # 非法总电量
        bad_total = self.dpost("/power-drill/start", {"op_id": "drill-zero", "total": 0})
        self.assertEqual(bad_total.status, 400)
        self.assertEqual(bad_total.payload["error"], "invalid_total")

        # 结清许可后开轮成功，登记总电量且守恒
        op = self.settle_license(
            self.dget("/licenses").payload["licenses"][-1]["permit_no"], "end-open")
        self.assertEqual(op["status"], "accepted")
        rid = self.start_drill("drill-1", 20)
        view = self.drill()
        self.assertEqual(view["round_id"], rid)
        self.assertEqual(view["status"], "active")
        self.assertEqual(view["total"], 20)
        acc = view["accounting"]
        self.assertEqual(acc["allocatable"], 20)
        self.assertEqual(acc["confirmed_consumed"], 0)
        self.assertTrue(acc["conservation_ok"])

        # 同一操作号重送：原轮次回放，不产生第二轮
        again = self.dpost("/power-drill/start", {"op_id": "drill-1", "total": 20})
        self.assertTrue(again.payload.get("replayed"))
        self.assertEqual(again.payload["drill"]["round_id"], rid)
        self.assertEqual(len(self.dget("/power-drill/rounds").payload["rounds"]), 1)

        # 一轮进行中不能再开
        second = self.dpost("/power-drill/start", {"op_id": "drill-2", "total": 5})
        self.assertEqual(second.status, 409)
        self.assertEqual(second.payload["error"], "power_drill_active")

        # 无任何占用即可结束；结束后可开新一轮且不串账
        end = self.dpost("/power-drill/end", {"op_id": "end-1"})
        self.assertEqual(end.status, 200, end.payload)
        self.assertEqual(end.payload["drill"]["status"], "ended")
        rid2 = self.start_drill("drill-2", 5)
        self.assertNotEqual(rid2, rid)
        acc2 = self.drill()["accounting"]
        self.assertEqual(acc2["total"], 5)
        self.assertEqual(acc2["allocatable"], 5)
        self.assertEqual(acc2["confirmed_consumed"], 0)
        self.assertEqual(self.dpost("/power-drill/end", {"op_id": "end-2"}).status, 200)

    # ---------- 站端电量闸门 ----------

    def test_station_quota_constrains_offline_moves_and_inplace_is_free(self):
        self.start_drill("drill-quota", 10)
        permit = self.issue_and_claim("A", "L-A", "c-A")
        g = self.dpost("/power-drill/grants",
                       {"op_id": "g-A", "station": "A", "amount": 6})
        self.assertEqual(g.status, 200, g.payload)
        self.assertEqual(self.drill()["accounting"]["allocatable"], 4)

        # 在线第一次升降 10 -> 13，耗 3，站端立即扣账并补报
        m1 = self.cluster.st("A", "POST", "/station/move",
                            {"op_id": "m-1", "target_h": 13, "permit_no": permit})
        self.assertEqual(m1.status, 200, m1.payload)
        self.assertEqual(m1.payload["power"]["energy_cost"], 3)
        self.assertEqual(m1.payload["power"]["power_balance_after"], 3)
        wait_until(lambda: self.drill()["accounting"]["consumed_normal"] == 3)

        # 断线：站本机继续按本地额度微调
        self.isolate("A")
        m2 = self.station_post_direct("A", "/station/move",
                                     {"op_id": "m-2", "target_h": 15, "permit_no": permit})
        self.assertTrue(m2.ok, m2.payload)
        self.assertEqual(m2.payload["power"]["energy_cost"], 2)
        self.assertEqual(m2.payload["power"]["power_balance_after"], 1)

        # 再要升 3 个单位而余额只有 1：拒绝且高度不变
        m3 = self.station_post_direct("A", "/station/move",
                                     {"op_id": "m-3", "target_h": 18, "permit_no": permit})
        self.assertEqual(m3.status, 409)
        self.assertEqual(m3.payload["error"], "power_exhausted")
        self.assertEqual(m3.payload["details"]["balance"], 1)
        self.assertEqual(m3.payload["details"]["energy_cost"], 3)
        self.assertEqual(self.station_get("A", "/station").payload["height"], 15)

        # 原地操作变化为 0，不耗电，即使余额为 1 也受理
        stay = self.station_post_direct("A", "/station/move",
                                        {"op_id": "m-stay", "target_h": 15, "permit_no": permit})
        self.assertTrue(stay.ok, stay.payload)
        self.assertEqual(stay.payload["power"]["energy_cost"], 0)

        # 恢复后补报：调度台确认实耗 5，A 站占用收敛为 1，守恒始终成立
        self.reconnect()
        self.station_post_direct("A", "/station/sync", {})
        view = wait_until(lambda: (lambda d: d if d["accounting"]["consumed_normal"] == 5 else None)(
            self.drill()))
        self.assertIsNotNone(view)
        acc = view["accounting"]
        self.assertEqual(acc["station_held"]["A"], 1)
        self.assertEqual(acc["allocatable"], 4)  # 10 - 5 实耗 - 1 在站
        self.assertTrue(acc["conservation_ok"])
        a_state = self.dget("/supports/A").payload
        self.assertEqual(a_state["last_verified_h"], 15)
        self.assertEqual(a_state["power"]["held"], 1)

        # 反向（下降）升降同样按高度变化绝对值耗电：15 -> 14 花掉最后 1 额度
        down = self.cluster.st("A", "POST", "/station/move",
                               {"op_id": "m-down", "target_h": 14, "permit_no": permit})
        self.assertTrue(down.ok, down.payload)
        self.assertEqual(down.payload["power"]["energy_cost"], 1)
        self.assertEqual(down.payload["power"]["power_balance_after"], 0)
        view2 = wait_until(lambda: (lambda d: d if d["accounting"]["consumed_normal"] == 6
                                    else None)(self.drill()))
        self.assertEqual(view2["accounting"]["station_held"]["A"], 0)
        self.assertTrue(view2["accounting"]["conservation_ok"])
        self.assertEqual(self.dget("/supports/A").payload["last_verified_h"], 14)

    def test_stations_have_independent_quotas(self):
        self.start_drill("drill-independent", 6)
        pA = self.issue_and_claim("A", "L-A", "c-A")
        pB = self.issue_and_claim("B", "L-B", "c-B")
        self.assertTrue(self.dpost("/power-drill/grants",
                                   {"op_id": "g-A", "station": "A", "amount": 2}).ok)
        self.assertTrue(self.dpost("/power-drill/grants",
                                   {"op_id": "g-B", "station": "B", "amount": 2}).ok)
        self.assertEqual(self.drill()["accounting"]["allocatable"], 2)

        mA = self.cluster.st("A", "POST", "/station/move",
                             {"op_id": "mA", "target_h": 12, "permit_no": pA})
        self.assertTrue(mA.ok, mA.payload)  # 恰好花完 A 的 2
        mB1 = self.cluster.st("B", "POST", "/station/move",
                              {"op_id": "mB1", "target_h": 11, "permit_no": pB})
        self.assertTrue(mB1.ok, mB1.payload)  # B 花 1，余 1
        mB2 = self.cluster.st("B", "POST", "/station/move",
                              {"op_id": "mB2", "target_h": 14, "permit_no": pB})
        self.assertEqual(mB2.status, 409)
        self.assertEqual(mB2.payload["error"], "power_exhausted")
        # A 不受 B 额度耗尽影响，仍停在 12；B 停在 11
        self.assertEqual(self.cluster.st("A", "GET", "/station").payload["height"], 12)
        self.assertEqual(self.cluster.st("B", "GET", "/station").payload["height"], 11)
        acc = wait_until(lambda: (lambda d: d if d["accounting"]["confirmed_consumed"] == 3
                                  else None)(self.drill()))["accounting"]
        self.assertEqual(acc["station_held"], {"A": 0, "B": 1})
        self.assertEqual(acc["allocatable"], 2)
        self.assertTrue(acc["conservation_ok"])

    def test_partial_return_keeps_remaining_quota_and_permit_usable(self):
        self.start_drill("drill-partial-return", 10)
        permit = self.issue_and_claim("A", "L-A", "c-A")
        self.assertTrue(self.dpost("/power-drill/grants",
                                   {"op_id": "g-A", "station": "A", "amount": 10}).ok)
        m1 = self.cluster.st("A", "POST", "/station/move",
                             {"op_id": "m-1", "target_h": 12, "permit_no": permit})
        self.assertTrue(m1.ok, m1.payload)  # 耗 2，余 8
        wait_until(lambda: self.drill()["accounting"]["consumed_normal"] == 2)

        # 只要求交还 3：站端按请求上限受理（实际未用 8 >= 3），交还后本地余 5
        ret = self.dpost("/power-drill/returns",
                         {"op_id": "ret-partial", "station": "A", "amount": 3})
        self.assertEqual(ret.status, 202, ret.payload)
        view = wait_until(lambda: (lambda d: d if d["returns"][0]["status"] == "accepted"
                                   else None)(self.drill()))
        self.assertEqual(view["returns"][0]["accepted_amount"], 3)
        self.assertEqual(self.station_get("A", "/station/power").payload["rounds"][0]["balance"], 5)
        acc = view["accounting"]
        self.assertEqual(acc["station_held"]["A"], 5)  # 10 - 3 交还 - 2 实耗
        self.assertEqual(acc["allocatable"], 3)        # 交还的 3 回到可分配

        # 原行程许可继续有效，剩余 5 额度可继续微调：12 -> 15 耗 3
        m2 = self.cluster.st("A", "POST", "/station/move",
                             {"op_id": "m-2", "target_h": 15, "permit_no": permit})
        self.assertTrue(m2.ok, m2.payload)
        self.assertEqual(m2.payload["power"]["power_balance_after"], 2)
        # 再升 3 超过余 2：拒绝
        m3 = self.cluster.st("A", "POST", "/station/move",
                             {"op_id": "m-3", "target_h": 18, "permit_no": permit})
        self.assertEqual(m3.status, 409)
        self.assertEqual(m3.payload["error"], "power_exhausted")
        self.assertEqual(self.cluster.st("A", "GET", "/station").payload["height"], 15)
        view = wait_until(lambda: (lambda d: d if d["accounting"]["consumed_normal"] == 5
                                   else None)(self.drill()))
        self.assertEqual(view["accounting"]["station_held"]["A"], 2)
        self.assertTrue(view["accounting"]["conservation_ok"])

    # ---------- 旗舰场景一：交还确认丢失，其他站不能花同一笔电 ----------

    def test_lost_return_ack_keeps_energy_locked_until_confirmation(self):
        self.start_drill("drill-return-loss", 10)
        permit_a = self.issue_and_claim("A", "L-A", "c-A")
        self.assertTrue(self.dpost("/power-drill/grants",
                                   {"op_id": "g-A", "station": "A", "amount": 10}).ok)
        moved = self.cluster.st("A", "POST", "/station/move",
                                {"op_id": "m-A", "target_h": 12, "permit_no": permit_a})
        self.assertTrue(moved.ok, moved.payload)  # 耗 2，A 实际未用 8
        wait_until(lambda: self.drill()["accounting"]["confirmed_consumed"] == 2)

        # 故障中继挡在 A 站 -> 调度台的回报链路上，丢弃交还确认报告
        dropper = DropReturnAck()
        relay = FaultRelay(self.cluster.dispatch_url, hook=dropper.hook)
        self.relays.append(relay)
        self.station_post_direct("A", "/station/config", {"dispatch_url": relay.url})

        ret = self.dpost("/power-drill/returns",
                         {"op_id": "ret-A", "station": "A"})
        self.assertEqual(ret.status, 202, ret.payload)
        self.assertEqual(ret.payload["result"]["return"]["status"], "pending")

        # 站端已按实际未用 8 受理交还，本地份额立即不能再花
        station_power = wait_until(lambda: (lambda p: p if p["rounds"] and
                                   p["rounds"][0]["returns"] else None)(
            self.station_get("A", "/station/power").payload))
        account_a = station_power["rounds"][0]
        self.assertEqual(account_a["returned"], 8)
        self.assertEqual(account_a["balance"], 0)
        self.assertEqual(dropper.dropped_batches, 1)

        # 调度台没拿到生效确认：交还仍 pending，8 电量仍占在 A，可分配为 0
        view = self.drill()
        self.assertEqual(len(view["pending"]["returns"]), 1)
        self.assertEqual(view["returns"][0]["status"], "pending")
        acc = view["accounting"]
        self.assertEqual(acc["allocatable"], 0)
        self.assertEqual(acc["occupied_at_stations"], 8)
        self.assertEqual(acc["station_held"]["A"], 8)
        self.assertTrue(acc["conservation_ok"])

        # 同一笔（A 交还的 8）拨给 B 被拒；被拒操作不落拨款
        blocked = self.dpost("/power-drill/grants",
                              {"op_id": "g-B-blocked", "station": "B", "amount": 8})
        self.assertEqual(blocked.status, 409)
        self.assertEqual(blocked.payload["error"], "power_insufficient")
        self.assertEqual(blocked.payload["details"]["allocatable"], 0)
        self.assertEqual(len(self.drill()["grants"]), 1)

        # 重送同一交还操作：幂等回放，不产生第二份交还，确认仍未入库
        replay = self.dpost("/power-drill/returns",
                            {"op_id": "ret-A", "station": "A"})
        self.assertTrue(replay.payload.get("replayed"))
        time.sleep(0.2)
        self.assertEqual(self.drill()["returns"][0]["status"], "pending")
        self.assertEqual(len(self.station_get("A", "/station/power").payload["rounds"][0]["returns"]), 1)

        # 链路恢复并补推确认：调度台持久确认交还生效，8 电量回到可分配
        dropper.armed = False
        sync = self.station_post_direct("A", "/station/sync", {})
        self.assertTrue(sync.ok, sync.payload)
        view = wait_until(lambda: (lambda d: d if d["returns"][0]["status"] == "accepted" else None)(
            self.drill()))
        self.assertEqual(view["returns"][0]["accepted_amount"], 8)
        acc = view["accounting"]
        self.assertEqual(acc["allocatable"], 8)
        self.assertEqual(acc["occupied_at_stations"], 0)
        self.assertEqual(acc["station_held"]["A"], 0)
        self.assertTrue(acc["conservation_ok"])

        # 现在 B 才能拿到这 8 并凭自己的额度升降（10 -> 18，恰好耗 8）
        permit_b = self.issue_and_claim("B", "L-B", "c-B")
        grant_b = self.dpost("/power-drill/grants",
                             {"op_id": "g-B", "station": "B", "amount": 8})
        self.assertEqual(grant_b.status, 200, grant_b.payload)
        mb = self.cluster.st("B", "POST", "/station/move",
                             {"op_id": "m-B", "target_h": 18, "permit_no": permit_b})
        self.assertTrue(mb.ok, mb.payload)
        final = wait_until(lambda: (lambda d: d if d["accounting"]["confirmed_consumed"] == 10
                                    else None)(self.drill()))
        acc = final["accounting"]
        self.assertEqual(acc["consumed_normal"], 10)
        self.assertEqual(acc["allocatable"], 0)
        self.assertTrue(acc["conservation_ok"])
        self.assertEqual(self.cluster.st("B", "GET", "/station").payload["height"], 18)
        # 交还重试始终只有一份
        again = self.dpost("/power-drill/returns", {"op_id": "ret-A", "station": "A"})
        self.assertTrue(again.payload.get("replayed"))
        self.assertEqual(len(self.drill()["returns"]), 1)

    # ---------- 旗舰场景二：回报未到，预留电量完成中止回退 ----------

    def test_adjustment_abort_with_lost_report_uses_reserved_energy(self):
        self.start_drill("drill-adj-loss", 6)
        # 断线后再开工：第一条 adj_move 只能由测试直接投递到 A 站
        self.isolate("A")
        start = self.dpost("/adjustments", {
            "op_id": "adj-power", "max_step": 1,
            "points": [{"support": "A", "target_h": 12}]})
        self.assertEqual(start.status, 202, start.payload)
        job_id = start.payload["result"]["job"]["job_id"]
        view = self.dget(f"/adjustments/{job_id}").payload
        first = view["steps"][0]
        self.assertEqual(first["state"], "inflight")
        # 方案 10->11->12：正向外耗 F=2，开工预留 2F=4
        drill = self.drill()
        self.assertEqual(drill["jobs"][0]["forward_cost"], 2)
        self.assertEqual(drill["jobs"][0]["reserved"], 4)
        self.assertEqual(drill["accounting"]["allocatable"], 2)
        self.assertEqual(drill["accounting"]["occupied_by_jobs"], 4)

        # 动作在站端持久执行（10->11，耗 1），但确认回报在断线中丢失
        delivered = self.station_post_direct("A", "/messages", {
            "op_id": first["msg_op_id"], "kind": "adj_move",
            "send_seq": first["send_seq"], "job_id": job_id,
            "cmd_seq": first["step_no"], "support": "A",
            "from_h": first["from_h"], "to_h": first["to_h"],
            "delta": first["delta"], "max_step": first["max_step"],
            "machine_lo": 0, "machine_hi": 20})
        self.assertEqual(delivered.payload["outcome"], "moved")
        self.assertEqual(self.station_get("A", "/station").payload["height"], 11)
        # 调度台仍不知结果：未扣费、未推进；预留完整
        time.sleep(0.2)
        drill = self.drill()
        self.assertEqual(drill["jobs"][0]["consumed"], 0)
        self.assertEqual(drill["jobs"][0]["remaining_hold"], 4)
        self.assertEqual(self.dget(f"/adjustments/{job_id}").payload["counts"]["confirmed"], 0)

        # 值班员中止：在途动作仍按实际结清，随后逆序回退
        ab = self.dpost(f"/adjustments/{job_id}/abort", {"op_id": "abort-power"})
        self.assertEqual(ab.status, 202, ab.payload)

        # 恢复网络并持续重试/补报，直到作业终局
        self.reconnect()
        final = self.wait_job_terminal(job_id)
        self.assertEqual(final["status"], "aborted", final)
        self.assertTrue(final["back_at_start"])
        self.assertEqual(final["confirmed_heights"], {"A": 10})
        self.assertEqual(self.station_get("A", "/station").payload["height"], 10)
        # 一条前进（10->11）+ 一条逆序回退（11->10）各耗 1
        drill = self.drill()
        job_energy = drill["jobs"][0]
        self.assertTrue(job_energy["released"])
        self.assertEqual(job_energy["consumed"], 2)
        self.assertEqual(drill["accounting"]["consumed_by_jobs"], 2)
        self.assertEqual(drill["accounting"]["occupied_by_jobs"], 0)
        self.assertEqual(drill["accounting"]["allocatable"], 4)  # 6 - 2
        self.assertTrue(drill["accounting"]["conservation_ok"])
        rollback = [s for s in final["steps"] if s["phase"] == "rollback"]
        self.assertEqual(len(rollback), 1)
        self.assertEqual(rollback[0]["state"], "confirmed")

        # 余额（4）不足以再开 F=10、预留 20 的方案：不开工、不留作业
        big = self.dpost("/adjustments", {
            "op_id": "adj-too-big", "max_step": 1,
            "points": [{"support": "A", "target_h": 20}]})
        self.assertEqual(big.status, 409)
        self.assertEqual(big.payload["error"], "power_insufficient")
        self.assertEqual(big.payload["details"]["required"], 20)
        self.assertEqual(big.payload["details"]["allocatable"], 4)
        jobs = self.dget("/adjustments").payload["jobs"]
        self.assertEqual(len(jobs), 1)

    def test_completed_job_records_consumption_and_releases_surplus(self):
        self.start_drill("drill-job-done", 10)
        start = self.dpost("/adjustments", {
            "op_id": "adj-done", "max_step": 1,
            "points": [{"support": "A", "target_h": 12}]})
        self.assertEqual(start.status, 202, start.payload)
        job_id = start.payload["result"]["job"]["job_id"]
        final = self.wait_job_terminal(job_id)
        self.assertEqual(final["status"], "completed", final)
        drill = self.drill()
        je = drill["jobs"][0]
        self.assertEqual(je["forward_cost"], 2)
        self.assertEqual(je["reserved"], 4)
        self.assertEqual(je["consumed"], 2)
        self.assertTrue(je["released"])
        acc = drill["accounting"]
        self.assertEqual(acc["consumed_by_jobs"], 2)
        self.assertEqual(acc["occupied_by_jobs"], 0)
        self.assertEqual(acc["allocatable"], 8)  # 10 - 2 实耗；预留余量 2 已释放
        # 释放的余量连同原余额可拨给 B
        g = self.dpost("/power-drill/grants",
                       {"op_id": "g-B-after-job", "station": "B", "amount": 8})
        self.assertEqual(g.status, 200, g.payload)

    # ---------- 结束演练与交接闸门 ----------

    def test_drill_blocks_handover_until_settled_and_ended(self):
        self.start_drill("drill-handover", 12)
        permit = self.issue_and_claim("A", "L-A", "c-A")
        self.assertTrue(self.dpost("/power-drill/grants",
                                   {"op_id": "g-A", "station": "A", "amount": 5}).ok)
        m = self.cluster.st("A", "POST", "/station/move",
                            {"op_id": "m-A", "target_h": 12, "permit_no": permit})
        self.assertTrue(m.ok, m.payload)  # 耗 2，余 3
        ret = self.dpost("/power-drill/returns", {"op_id": "ret-A", "station": "A"})
        self.assertEqual(ret.status, 202)
        wait_until(lambda: self.drill()["returns"][0]["status"] == "accepted")

        # 演练中可照常查询原有业务状态
        self.assertTrue(self.dget("/state").ok)
        self.assertTrue(self.dget("/adjustments").ok)
        self.assertTrue(self.dget("/licenses").ok)

        # 许可未结清时交接先被前置结清闸门拦下
        ho0 = self.dpost("/handovers",
                         {"op_id": "ho-0", "receiver_url": "http://127.0.0.1:1/dead"})
        self.assertEqual(ho0.status, 409)
        self.assertEqual(ho0.payload["error"], "handover_not_settled")

        # 结清普通许可后，演练仍在进行：交接被演练闸门拒绝
        op = self.settle_license(permit, "end-A")
        self.assertEqual(op["status"], "accepted")
        ho = self.dpost("/handovers",
                        {"op_id": "ho-during-drill", "receiver_url": "http://127.0.0.1:1/dead"})
        self.assertEqual(ho.status, 409)
        self.assertEqual(ho.payload["error"], "power_drill_active")
        self.assertEqual(ho.payload["details"]["round_id"], self.drill()["round_id"])

        # 结束演练（电量已全部结清：A 拨 5 = 实耗 2 + 交还 3）
        end = self.dpost("/power-drill/end", {"op_id": "end-drill"})
        self.assertEqual(end.status, 200, end.payload)
        self.assertEqual(self.station_get("A", "/station/power").payload["active_round"], None)

        # 演练结束后恢复原接口用法：交接可以发起（接收台不可达只影响投递，不影响落单）
        ho2 = self.dpost("/handovers",
                         {"op_id": "ho-after-drill", "receiver_url": "http://127.0.0.1:1/dead"})
        self.assertEqual(ho2.status, 202, ho2.payload)
        self.assertEqual(ho2.payload["handover"]["state"], "requested")

    def test_end_drill_reports_unsettled_station_energy(self):
        self.start_drill("drill-end-block", 10)
        self.assertTrue(self.dpost("/power-drill/grants",
                                   {"op_id": "g-A", "station": "A", "amount": 4}).ok)
        # A 站从未交还、也没有实耗回报：4 电量仍占在站，不能结束
        end = self.dpost("/power-drill/end", {"op_id": "end-early"})
        self.assertEqual(end.status, 409)
        self.assertEqual(end.payload["error"], "drill_not_settled")
        kinds = [p["kind"] for p in end.payload["details"]["problems"]]
        self.assertIn("station_energy_unsettled", kinds)
        # 要求交还并等确认后即可结束
        self.assertEqual(self.dpost("/power-drill/returns",
                                    {"op_id": "ret-A", "station": "A"}).status, 202)
        wait_until(lambda: self.drill()["returns"][0]["status"] == "accepted")
        self.assertEqual(self.dpost("/power-drill/end", {"op_id": "end-ok"}).status, 200)

    # ---------- 重启与幂等 ----------

    def test_dispatch_restart_preserves_round_and_replay_does_not_double_count(self):
        self.start_drill("drill-restart", 20)
        permit = self.issue_and_claim("A", "L-A", "c-A")
        g = self.dpost("/power-drill/grants",
                       {"op_id": "g-A", "station": "A", "amount": 7})
        self.assertEqual(g.status, 200)
        m = self.cluster.st("A", "POST", "/station/move",
                            {"op_id": "m-A", "target_h": 11, "permit_no": permit})
        self.assertTrue(m.ok, m.payload)  # 耗 1
        wait_until(lambda: self.drill()["accounting"]["consumed_normal"] == 1)
        rid = self.drill()["round_id"]

        # 调度台带着同一个库重启（旧 HTTP 端口关闭，新端口）
        self.cluster.stop_dispatch()
        new_url = self.cluster.restart_dispatch()
        self.assertTrue(new_url.startswith("http://127.0.0.1:"))

        view = self.drill()
        self.assertEqual(view["round_id"], rid)
        self.assertEqual(view["total"], 20)
        self.assertEqual(len(view["grants"]), 1)
        self.assertEqual(view["grants"][0]["amount"], 7)
        self.assertEqual(view["accounting"]["consumed_normal"], 1)

        # 同一拨款操作重放：不产生第二笔拨款
        replay_g = self.dpost("/power-drill/grants",
                              {"op_id": "g-A", "station": "A", "amount": 7})
        self.assertTrue(replay_g.payload.get("replayed"))
        self.assertEqual(len(self.drill()["grants"]), 1)

        # 交还全部未用（本地余 6）；重启后的调度台仍能收敛确认
        ret = self.dpost("/power-drill/returns", {"op_id": "ret-A", "station": "A"})
        self.assertEqual(ret.status, 202, ret.payload)
        view = wait_until(lambda: (lambda d: d if d["returns"][0]["status"] == "accepted" else None)(
            self.drill()))
        self.assertEqual(view["returns"][0]["accepted_amount"], 6)
        acc = view["accounting"]
        self.assertEqual(acc["station_held"]["A"], 0)
        self.assertEqual(acc["confirmed_consumed"], 1)
        self.assertEqual(acc["allocatable"], 19)
        self.assertTrue(acc["conservation_ok"])

        # 交还重放不重复返还；站端台账只有一份交还、余额为 0
        self.assertTrue(self.dpost("/power-drill/returns",
                                   {"op_id": "ret-A", "station": "A"}).payload.get("replayed"))
        power = self.station_get("A", "/station/power").payload
        self.assertEqual(len(power["rounds"][0]["returns"]), 1)
        self.assertEqual(power["rounds"][0]["balance"], 0)

        # retry 端点幂等可调用并返回最新核算
        retry = self.dpost("/power-drill/retry", {"round_id": rid})
        self.assertEqual(retry.status, 200, retry.payload)
        self.assertEqual(retry.payload["drill"]["round_id"], rid)


if __name__ == "__main__":
    unittest.main()
