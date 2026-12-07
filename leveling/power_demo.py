"""备用供电演练一键演示：有限电量分配/交还 + 断线微调 + 调姿预留回退。

    python3 -m leveling.power_demo

演示与 tests/test_power_drill.py、tests/test_power_cross_process.py 对应：

1. 开一轮演练登记总电量 10；给 A 站拨 10，A 在线升到 12（实耗 2，余 8）。
2. 故障中继丢弃 A 的“交还确认”报告：A 已本地交还 8，但调度台仍把这 8 计在 A
   名下，B 申请同一笔 8 被 ``power_insufficient`` 拒绝；确认补到后 B 才能拿到
   这 8 并升到 18（恰好耗完）。
3. 结清普通许可并结束第一轮；第二轮总电量 6 中开 A 的调姿单（10→12，步长 1，
   正向耗 2，按“走到终点 + 任意时刻中止逆序回退”预留 4）。第一条动作已在 A 站
   执行（10→11）但回报丢失；值班员中止，恢复链路后凭预留电量完成逆序回退，
   A 确认回到开工姿态 10，作业实耗 2、余量 4 重新可分配。
4. 演练进行中发起交接被 ``power_drill_active`` 拒绝；全部结清结束演练后，
   交接可以照常发起，恢复原接口用法。

所有服务都在本进程内以真实 HTTP 端口 + 各自 SQLite 文件运行，结束后清理临时目录。
"""

import json
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from leveling import client  # noqa: E402
from tests import harness  # noqa: E402
from tests.handover_harness import FaultRelay, wait_until  # noqa: E402


def say(title):
    print("\n" + "=" * 78)
    print(title)
    print("=" * 78)


def curl(method, url, body=None):
    text = f"  $ curl -s -X {method} {url}"
    if body is not None:
        text += " -H 'Content-Type: application/json' -d '" + json.dumps(
            body, ensure_ascii=False) + "'"
    print(text)


def check(cond, msg):
    if not cond:
        raise AssertionError("演示断言失败: " + msg)
    print(f"  ✓ {msg}")


class PowerDemo:
    def __init__(self):
        self.cluster = harness.start_cluster({"A": {}, "B": {}})
        self.relay = None
        self.durl = self.cluster.dispatch_url

    def close(self):
        if self.relay is not None:
            self.relay.close()
        self.cluster.close()

    # ---- HTTP 便捷封装（带命令行回显） ----

    def dpost(self, path, body, echo=True):
        if echo:
            curl("POST", f"{self.durl}{path}", body)
        r = self.cluster.dpost(path, body)
        print(f"    -> HTTP {r.status} "
              + (json.dumps(r.payload, ensure_ascii=False)[:220] if not r.ok else "ok"))
        return r

    def dget(self, path, echo=True):
        if echo:
            curl("GET", f"{self.durl}{path}")
        return self.cluster.dget(path)

    def spost_direct(self, code, path, body):
        return client.post(self.cluster.base_urls[code], path, body)

    def drill(self):
        return self.dget("/power-drill", echo=False).payload["drill"]

    def wait_drill(self, predicate, tries=120):
        def probe():
            d = self.drill()
            return d if predicate(d) else None
        return wait_until(probe, tries=tries, delay=0.05)

    def isolate(self, code):
        self.cluster.blackhole(code)
        dead = harness.dead_url(code, self.cluster.updates.get(code, 0))
        self.spost_direct(code, "/station/config", {"dispatch_url": dead})

    def reconnect(self, code):
        self.cluster.unblackhole()
        self.spost_direct(code, "/station/config", {"dispatch_url": self.durl})

    def settle_license(self, permit, op):
        self.dpost(f"/licenses/{permit}", {"op_id": op, "mode": "end"})
        wait_until(lambda: (lambda o: o if o["status"] != "pending" else None)(
            self.cluster.dget(f"/ops/{op}").payload), tries=100, delay=0.05)

    # ---- 场景一 ----

    def scenario_lost_return(self):
        say("场景一：A 的交还确认丢失时，B 不能花同一笔电")
        self.cluster.register(
            supports={
                "A": {"machine_lo": 0, "machine_hi": 20, "initial_h": 10},
                "B": {"machine_lo": 0, "machine_hi": 20, "initial_h": 10},
            }, constraints=[])
        print("  登记 A/B：初始高度 10、机械限位 [0,20]，无差高约束；两站各自独立库")

        r = self.dpost("/power-drill/start", {"op_id": "demo-drill-1", "total": 10})
        rid = r.payload["drill"]["round_id"]
        print(f"  开启演练轮次 {rid}，登记总电量 10；可立即分配 = "
              f"{r.payload['drill']['accounting']['allocatable']}")
        check(r.status == 200 and rid.startswith("PD-"), "演练轮次已开启并登记总电量")

        r = self.dpost("/licenses", {"op_id": "demo-L-A", "support": "A",
                                      "lo": 0, "hi": 20})
        pa = r.payload["license"]["permit_no"]
        self.cluster.st("A", "POST", "/station/claim",
                        {"op_id": "demo-claim-A", "permit_no": pa})
        print(f"  给 A 签普通行程许可 {pa} 并领取（原行程许可在演练中继续有效）")

        r = self.dpost("/power-drill/grants",
                       {"op_id": "demo-g-A", "station": "A", "amount": 10})
        check(r.status == 200, "调度台向 A 拨出 10 电量，拨出即计入 A 占用")

        m = self.cluster.st("A", "POST", "/station/move",
                            {"op_id": "demo-m-A1", "target_h": 12, "permit_no": pa})
        print(f"  A 在线微调 10 -> 12：实际耗电 {m.payload['power']['energy_cost']}"
              f"（= 高度变化绝对值），站端余额 {m.payload['power']['power_balance_after']}")
        self.wait_drill(lambda d: d["accounting"]["confirmed_consumed"] == 2)
        acc = self.drill()["accounting"]
        print(f"  调度台核算：可分配 {acc['allocatable']}，已确认实耗 "
              f"{acc['confirmed_consumed']}，A 站占用 {acc['station_held']['A']}")
        check(acc["allocatable"] == 0 and acc["station_held"]["A"] == 8,
              "A 的 10 额度 = 已实耗 2 + 在站未用 8，可分配余额为 0")

        # 故障中继：丢弃 A 的交还确认报告
        drop = {"armed": True, "n": 0}

        def hook(method, path, body):
            if drop["armed"] and path == "/reports" and isinstance(body, bytes) \
                    and b"power_return_ack" in body:
                drop["n"] += 1
                return "drop_request"
            return "forward"

        self.relay = FaultRelay(self.durl, hook=hook)
        self.spost_direct("A", "/station/config", {"dispatch_url": self.relay.url})
        print(f"  故障中继已串到 A 的回报链路 {self.relay.url}（下一份交还确认将被丢弃）")

        r = self.dpost("/power-drill/returns",
                       {"op_id": "demo-ret-A", "station": "A"})
        check(r.status == 202 and r.payload["result"]["return"]["status"] == "pending",
              "调度台要求 A 交还全部未用电量，交还单 pending")
        ap = wait_until(lambda: (lambda p: p if p["rounds"] and p["rounds"][0]["returns"]
                                 else None)(
            client.get(self.cluster.base_urls["A"], "/station/power").payload))
        ra = ap["rounds"][0]["returns"][0]
        print(f"  A 站受理交还：以受理时实际未用为准，交还 {ra['returned_amount']}；"
              f"本地余额 {ap['rounds'][0]['balance']}，随后不能再花已交还份额")
        check(ra["returned_amount"] == 8 and ap["rounds"][0]["balance"] == 0,
              "A 本地按实际未用 8 完成交还")
        time.sleep(0.3)
        d = self.drill()
        print(f"  调度台仍未收到交还生效确认：return={d['returns'][0]['status']}，"
              f"可分配={d['accounting']['allocatable']}，A 占用={d['accounting']['station_held']['A']}")
        check(d["returns"][0]["status"] == "pending"
              and d["accounting"]["allocatable"] == 0
              and d["accounting"]["station_held"]["A"] == 8,
              "确认丢失期间 8 电量不恢复可分配")

        blocked = self.dpost("/power-drill/grants",
                             {"op_id": "demo-g-B-blocked", "station": "B", "amount": 8})
        print(f"  尝试把 A 交还的同一笔 8 拨给 B -> HTTP {blocked.status} "
              f"{blocked.payload.get('error')}（可分配仅 "
              f"{blocked.payload.get('details', {}).get('allocatable')}）")
        check(blocked.status == 409 and blocked.payload["error"] == "power_insufficient",
              "其他站 B 不能花 A 交还但尚未确认的同一笔电")

        # 确认丢失后的重试：同操作号重放幂等
        replay = self.dpost("/power-drill/returns",
                            {"op_id": "demo-ret-A", "station": "A"}, echo=False)
        check(replay.payload.get("replayed") is True, "同一交还操作重试只回放，不重复返还")

        # 恢复链路并补推确认
        drop["armed"] = False
        self.spost_direct("A", "/station/sync", {})
        d = self.wait_drill(lambda d: d["returns"][0]["status"] == "accepted")
        print(f"  A 补推交还确认到达：accepted_amount={d['returns'][0]['accepted_amount']}；"
              f"调度台核算可分配={d['accounting']['allocatable']}")
        check(d["returns"][0]["accepted_amount"] == 8
              and d["accounting"]["allocatable"] == 8,
              "交还生效确认入库后，8 电量才回到可立即分配余额")

        pb = self.cluster.dpost("/licenses", {"op_id": "demo-L-B", "support": "B",
                                              "lo": 0, "hi": 20})
        pbb = pb.payload["license"]["permit_no"]
        self.cluster.st("B", "POST", "/station/claim",
                        {"op_id": "demo-claim-B", "permit_no": pbb})
        r = self.dpost("/power-drill/grants",
                       {"op_id": "demo-g-B", "station": "B", "amount": 8})
        check(r.status == 200, "B 凭自己的拨款额度拿到这 8 电量")
        mb = self.cluster.st("B", "POST", "/station/move",
                             {"op_id": "demo-m-B1", "target_h": 18, "permit_no": pbb})
        print(f"  B 凭 8 额度 10 -> 18：耗电 {mb.payload['power']['energy_cost']}")
        d = self.wait_drill(lambda d: d["accounting"]["confirmed_consumed"] == 10)
        print(f"  本轮最终核算：{json.dumps(d['accounting'], ensure_ascii=False)}")
        check(d["accounting"]["confirmed_consumed"] == 10
              and d["accounting"]["allocatable"] == 0
              and d["accounting"]["conservation_ok"],
              "总电量 10 全部为已确认实耗，守恒式成立")

        # 结清第一轮的普通许可与电量，结束第一轮。
        # 交还确认已收敛，先拆掉故障中继并让 A 的回报直连调度台，避免中继串扰。
        self.relay.close()
        self.relay = None
        self.spost_direct("A", "/station/config", {"dispatch_url": self.durl})
        self.settle_license(pa, "demo-end-A")
        self.settle_license(pbb, "demo-end-B")
        end = self.dpost("/power-drill/end", {"op_id": "demo-end-drill-1"})
        check(end.status == 200 and end.payload["drill"]["status"] == "ended",
              "普通许可与站端电量结清，第一轮演练结束，站端恢复原接口用法")
        return rid

    # ---- 场景二 ----

    def scenario_adjustment_rollback(self):
        say("场景二：调姿动作已执行但回报未到，预留电量保证中止回退")
        r = self.dpost("/power-drill/start", {"op_id": "demo-drill-2", "total": 6})
        rid2 = r.payload["drill"]["round_id"]
        print(f"  第二轮 {rid2} 登记总电量 6")

        self.isolate("A")
        print("  再次拔掉 A 的网络（站本机仍在线、库仍在；A 此刻停在场景一的 12）")
        start = self.dpost("/adjustments", {
            "op_id": "demo-adj", "max_step": 1,
            "points": [{"support": "A", "target_h": 14}]})
        check(start.status == 202, "调姿单按原安全/最少动作规则规划并受理")
        job_id = start.payload["result"]["job"]["job_id"]
        view = self.cluster.dget(f"/adjustments/{job_id}").payload
        first = view["steps"][0]
        d = self.drill()
        je = d["jobs"][0]
        print(f"  方案 {len(view['plan'])} 个动作（{first['from_h']}->{first['to_h']} 起）："
              f"正向总耗 {je['forward_cost']}；开工预留 = 正向 {je['forward_cost']} + "
              f"全量逆序回退最坏 {je['forward_cost']} = {je['reserved']}")
        print(f"  开工后核算：可分配 {d['accounting']['allocatable']}，"
              f"作业预留占用 {d['accounting']['occupied_by_jobs']}")
        check(je["reserved"] == 4 and d["accounting"]["allocatable"] == 2,
              "预留只来自调度台可分配余额，不挪用 A/B 普通额度")

        # 第一条动作直接投递到站端并持久执行，确认在回程丢失
        delivered = self.spost_direct("A", "/messages", {
            "op_id": first["msg_op_id"], "kind": "adj_move",
            "send_seq": first["send_seq"], "job_id": job_id,
            "cmd_seq": first["step_no"], "support": "A",
            "from_h": first["from_h"], "to_h": first["to_h"],
            "delta": first["delta"], "max_step": first["max_step"],
            "machine_lo": 0, "machine_hi": 20})
        check(delivered.payload["outcome"] == "moved",
              f"第一条调姿动作已在 A 站持久执行 {first['from_h']}->{first['to_h']}")
        print("  但 adj_move 确认回报未到调度台：调度台仍显示该动作 inflight、confirmed=0，"
              "预留电量分文未扣")
        time.sleep(0.2)
        d = self.drill()
        check(d["jobs"][0]["consumed"] == 0 and d["jobs"][0]["remaining_hold"] == 4,
              "报告未到时作业预留仍完整保留")

        ab = self.dpost(f"/adjustments/{job_id}/abort", {"op_id": "demo-abort"})
        check(ab.status == 202, "值班员中止调姿单")

        self.reconnect("A")
        print("  链路恢复：循环重发在途指令并催促站端补报，直到作业终局")
        final = None
        for _ in range(100):
            self.cluster.dpost("/messages", {})
            self.spost_direct("A", "/station/sync", {})
            time.sleep(0.05)
            v = self.cluster.dget(f"/adjustments/{job_id}").payload
            if v["status"] in ("completed", "aborted", "failed"):
                final = v
                break
        check(final is not None and final["status"] == "aborted"
              and final["back_at_start"] and final["confirmed_heights"] == {"A": 12},
              "结清在途动作后，已执行动作逆序回退，A 确认回到开工姿态 12")
        print(f"  作业步骤计数：{final['counts']}（1 条前进确认 + 1 条回退确认 + "
              f"1 条未开始前进取消）；A 站真实高度 = "
              f"{client.get(self.cluster.base_urls['A'], '/station').payload['height']}")
        d = self.drill()
        print(f"  本轮核算：{json.dumps(d['accounting'], ensure_ascii=False)}")
        print(f"  作业电量账：预留 {d['jobs'][0]['reserved']}，实耗 "
              f"{d['jobs'][0]['consumed']}（前进 1 + 回退 1），"
              f"剩余已释放={d['jobs'][0]['released']}")
        check(d["accounting"]["consumed_by_jobs"] == 2
              and d["accounting"]["allocatable"] == 4
              and d["jobs"][0]["released"],
              "回退消耗 2 后作业剩余预留回到可分配余额，实耗仍记本轮")

        big = self.dpost("/adjustments", {
            "op_id": "demo-adj-too-big", "max_step": 1,
            "points": [{"support": "A", "target_h": 20}]})
        print(f"  再开 12->20 的方案（需预留 {big.payload.get('details', {}).get('required')}）："
              f"HTTP {big.status} {big.payload.get('error')}"
              f"（可分配 {big.payload.get('details', {}).get('allocatable')}）")
        check(big.status == 409 and big.payload["error"] == "power_insufficient",
              "余额不足不开工，且不产生新作业")
        return rid2

    # ---- 场景三：交接闸门与收尾 ----

    def scenario_handover_gate_and_end(self, rid2):
        say("场景三：演练期间交接等待；结清结束后恢复原接口并可办交接")
        ho = self.dpost("/handovers",
                        {"op_id": "demo-ho-during",
                         "receiver_url": "http://127.0.0.1:1/demo-receiver"})
        check(ho.status == 409 and ho.payload["error"] == "power_drill_active",
              "演练进行中发起整台托台交接被拒绝（交接须等演练结束）")
        state = self.dget("/state", echo=False).payload
        check(state["power_drill"]["round_id"] == rid2
              and state["active_adjustment"] is None,
              "演练中原有业务状态（/state）仍可查询，作业已终局")

        end = self.dpost("/power-drill/end", {"op_id": "demo-end-drill-2"})
        check(end.status == 200 and end.payload["drill"]["status"] == "ended",
              "调姿已复位、无未结许可/交还，第二轮演练结束")
        active = client.get(self.cluster.base_urls["A"], "/station/power").payload.get("active_round")
        check(active is None, "站端演练上下文清除，普通升降恢复只受行程许可约束")

        ho2 = self.dpost("/handovers",
                         {"op_id": "demo-ho-after",
                          "receiver_url": "http://127.0.0.1:1/demo-receiver"})
        check(ho2.status == 202 and ho2.payload["handover"]["state"] == "requested",
              "演练结束后交接可照常发起（接收台不可达只使 offer 投递留在队列，可 retry 收敛）")

        rounds = self.dget("/power-drill/rounds", echo=False).payload["rounds"]
        print(f"  本轮次历史：{[(r['round_id'][:12], r['status'], r['total']) for r in rounds]}")
        check(len(rounds) == 2 and all(r["status"] == "ended" for r in rounds),
              "两轮演练均留痕且终态为 ended，扣费按轮次隔离")


def main():
    demo = PowerDemo()
    try:
        print(f"备用供电演练演示  调度台 {demo.durl}")
        print(f"  A 站 {demo.cluster.url('A')}  库 {demo.cluster.stations['A']['db']}")
        print(f"  B 站 {demo.cluster.url('B')}  库 {demo.cluster.stations['B']['db']}")
        demo.scenario_lost_return()
        rid2 = demo.scenario_adjustment_rollback()
        demo.scenario_handover_gate_and_end(rid2)
        print("\n全部演示步骤通过。")
    finally:
        demo.close()


if __name__ == "__main__":
    main()
