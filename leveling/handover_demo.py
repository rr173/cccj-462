"""控制权交接一键演示：两台调度台 + 两个现场站，全程只走 HTTP。

    python3 -m leveling.handover_demo

演示路线（与 tests/test_handover.py、tests/test_handover_cross_process.py 对应）：
1. 库房调度台 d1 登记整套托台（A/B 支点、机械限位、差高约束），并结清一张旧许可；
2. d1 指定装车区调度台 d2 交接，d2 值班员确认接收；
3. 故意让提交确认在中继上丢失：d1 只见“结果未知”，重试后双方收敛同一终局；
4. d1 关机后，d2 凭交接清单直接指挥原现场站：普通许可 + 调姿作业真实升降；
5. d1 用同一库重启，查询交接进度与旧操作；d2 再办一次交接把托台交回 d1；
6. 交回后迟到的旧代次回报/指令被隔离；
7. 取消与交接竞争：提交确认丢失后值班员取消，接收台按事务仲裁，终局唯一。

所有服务都在本进程内以真实 HTTP 端口 + 各自 SQLite 文件运行（与
tests/handover_harness.HandoverLab 同一套夹具），结束后清理临时目录。
"""

import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from leveling import client  # noqa: E402
from tests.handover_harness import HandoverLab, wait_until  # noqa: E402


def say(title):
    print("\n" + "=" * 72)
    print(title)
    print("=" * 72)


def curl(method, url, body=None):
    text = f"curl -s -X {method} {url}"
    if body is not None:
        import json
        text += " -H 'Content-Type: application/json' -d '" + json.dumps(body, ensure_ascii=False) + "'"
    print("  $ " + text)


def show(resp, keys=("error",)):
    if resp.ok:
        return resp.payload
    print(f"  !! HTTP {resp.status} {resp.payload}")
    return resp.payload


def wait_height(lab, key, code, h, tries=120):
    return wait_until(
        lambda: (lambda s: s if s["last_verified_h"] == h else None)(
            next(s for s in lab.dget(key, "/state").payload["supports"] if s["support"] == code)),
        tries=tries, delay=0.05)


def wait_job(lab, key, job_id):
    return wait_until(
        lambda: (lambda j: j if j["status"] in ("completed", "aborted", "failed") else None)(
            lab.dget(key, f"/adjustments/{job_id}").payload),
        tries=200, delay=0.05)


def main():
    lab = HandoverLab(codes=("A", "B"))
    d1, d2 = lab.dispatches["d1"]["url"], lab.dispatches["d2"]["url"]
    try:
        say("0. 拓扑：两台调度台各用自己的 SQLite 库，A/B 现场站沿用原进程与库")
        print(f"  库房调度台 d1 (DESK-WAREHOUSE): {d1}\n    库 {lab.dispatches['d1']['db']}")
        print(f"  装车区调度台 d2 (DESK-LOADING): {d2}\n    库 {lab.dispatches['d2']['db']}")
        for code in ("A", "B"):
            print(f"  现场站 {code}: {lab.stations[code]['url']}  库 {lab.stations[code]['db']}")

        say("1. d1 登记托台：A/B 初始高度 10、机械限位 [0,20]、A-B 差高限值 6")
        curl("POST", f"{d1}/supports", {"op_id": "init", "supports": [
            {"code": "A", "machine_lo": 0, "machine_hi": 20, "initial_h": 10,
             "url": lab.stations["A"]["url"]},
            {"code": "B", "machine_lo": 0, "machine_hi": 20, "initial_h": 10,
             "url": lab.stations["B"]["url"]}],
            "constraints": [{"a": "A", "b": "B", "max_diff": 6}]})
        lab.register(constraints=[{"a": "A", "b": "B", "max_diff": 6}])
        print("  登记完成，A/B 站已 reinit 到高度 10（仅演练初始化；正式交接不 reinit 站端）")

        say("2. 交接前置：d1 给 A 签一张普通许可并办结（所有许可必须确认结束）")
        r = lab.dpost("d1", "/licenses", {"op_id": "L-warehouse", "support": "A",
                                           "lo": 9, "hi": 11})
        p_old = r["license"]["permit_no"]
        print(f"  签发 {p_old} -> 站端领取 -> 本地升到 11 -> 结束确认")
        lab.spost("A", "/station/claim", {"op_id": "c-old", "permit_no": p_old})
        lab.spost("A", "/station/move", {"op_id": "m-old", "target_h": 11, "permit_no": p_old})
        op = lab.settle_license("d1", p_old, "end-warehouse")
        print(f"  收回操作 end-warehouse -> {op['status']}，A 停在 {op['result'].get('end_h')}")

        say("3. 发起交接：d1 指定 d2 为接收台（提交确认经故障中继，首次响应被丢弃）")
        drop = {"n": 1}

        def hook_commit_loss(method, path, body):
            if path.endswith("/handovers/peer/commit") and drop["n"] > 0:
                drop["n"] -= 1
                return "drop_response"  # d2 已提交，但回程确认丢失
            return "forward"

        relay = lab.add_relay("d2", hook=hook_commit_loss)
        curl("POST", f"{d1}/handovers", {"op_id": "ho-1", "receiver_url": relay.url})
        hid = lab.create_handover("d1", "d2", "ho-1", receiver_url=relay.url)
        print(f"  交接单 {hid}：d1=requested，offer 已到 d2")
        print("  交接期间 d1 新签发被闸门拒绝：")
        blocked = lab.dpost("d1", "/licenses", {"op_id": "during", "support": "A",
                                                  "lo": 10, "hi": 11})
        print(f"    POST /licenses -> {blocked.status} {blocked.payload['error']}")

        say("4. 接收台 d2 值班员确认接收（接收台须确认接收）")
        curl("POST", f"{d2}/handovers/{hid}/accept", {"op_id": "accept-1"})
        acc = lab.dpost("d2", f"/handovers/{hid}/accept", {"op_id": "accept-1"})
        print(f"  d2 state={acc.payload['handover']['state']}；回调 d1 notify={acc.payload['notify']['ok']}")
        lab.wait_handover("d1", hid, "accepted")
        print("  d1 收到确认回调 -> accepted")

        say("5. d1 提交交接；提交确认丢失，d1 只见结果未知；retry 幂等收敛")
        curl("POST", f"{d1}/handovers/{hid}/commit", {"op_id": "commit-1"})
        com = lab.dpost("d1", f"/handovers/{hid}/commit", {"op_id": "commit-1"})
        print(f"  首次提交响应：HTTP {com.status}，d1 state={com.payload['handover']['state']}"
              f"（outcome={com.payload.get('outcome')}，超时/丢响应只表示结果未知）")
        v2 = lab.handover_view("d2", hid)
        print(f"  实际上 d2 已 committed，已把 A/B 站切到 d2、代次 epoch={v2['epoch']}")
        print("  调用 POST /handovers/<id>/retry 重投 commit（接收台按交接号幂等回放）")
        lab.dpost("d1", f"/handovers/{hid}/retry", {})
        v1 = lab.wait_handover("d1", hid, "committed")
        v2 = lab.wait_handover("d2", hid, "committed")
        print(f"  收敛：d1={v1['state']}（i_control={v1['control']['i_control']}），"
              f"d2={v2['state']}（i_control={v2['control']['i_control']}）")
        print(f"  A 站控制信息：{lab.station_control('A')}")

        say("6. 旧台 d1 关机；新台 d2 凭交接清单实际指挥现场站")
        lab.stop_dispatch("d1")
        try:
            client.get(d1, "/")
            d1_alive = True
        except Exception:
            d1_alive = False
        print(f"  d1 进程已停止，HTTP 不可达 = {not d1_alive}（模拟旧台关机）")
        r = lab.dpost("d2", "/licenses", {"op_id": "L-loading", "support": "A",
                                           "lo": 10, "hi": 12})
        p_new = r["license"]["permit_no"]
        print(f"  d2 签发普通行程许可 {p_new}（清单高度 11、限位 [0,20]、约束照旧）")
        lab.spost("A", "/station/claim", {"op_id": "c-load", "permit_no": p_new})
        lab.spost("A", "/station/move", {"op_id": "m-load", "target_h": 12, "permit_no": p_new})
        h = wait_height(lab, "d2", "A", 12)
        print(f"  A 站本地升到 12 并补报，d2 核实高度 = {h['last_verified_h']}")
        lab.settle_license("d2", p_new, "end-loading")
        adj = lab.dpost("d2", "/adjustments", {"op_id": "adj-loading", "max_step": 1,
                                                 "points": [{"support": "A", "target_h": 13}]})
        jid = adj.payload["result"]["job"]["job_id"]
        job = wait_job(lab, "d2", jid)
        print(f"  d2 运行调姿单 {jid} -> {job['status']}，确认姿态 {job['confirmed_heights']}，"
              f"A 站真实高度 = {lab.station_height('A')}")

        say("7. 旧台 d1 用同一库、同一端口重启：查询交接进度与原操作")
        lab.restart_dispatch("d1")
        ho = lab.dget("d1", f"/handovers/{hid}").payload["handover"]
        op_init = lab.dget("d1", "/ops/init").payload
        op_old = lab.dget("d1", "/ops/L-warehouse").payload
        print(f"  d1 重启后查到交接 {hid} state={ho['state']} epoch={ho['epoch']}")
        print(f"  原台操作号仍可查：/ops/init -> {op_init['op_id']}；"
              f"/ops/L-warehouse -> status={op_old['status']}（旧操作归原台库）")

        say("8. 另办一次交接把托台交回原台 d1（已完成的交接不能直接逆转）")
        hid_back = lab.create_handover("d2", "d1", "ho-back")
        lab.dpost("d1", f"/handovers/{hid_back}/accept", {"op_id": "acc-back"})
        lab.wait_handover("d2", hid_back, "accepted")
        lab.dpost("d2", f"/handovers/{hid_back}/commit", {"op_id": "commit-back"})
        lab.wait_handover("d1", hid_back, "committed")
        lab.wait_handover("d2", hid_back, "committed")
        print(f"  交回完成：d1 epoch={lab.dget('d1','/desk').payload['cradles'][0]['epoch']} "
              f"i_control=1；A 站控制 {lab.station_control('A')}")
        a = next(s for s in lab.dget("d1", "/supports").payload["supports"] if s["support"] == "A")
        print(f"  d1 凭交回清单恢复 d2 结束时姿态：A 核实高度 {a['last_verified_h']}")

        say("9. 交回后迟到的旧期间消息：只归档归属，无权改变当前状态")
        late = lab.dpost("d1", "/reports", {"station": "A", "events": [
            {"event_id": 9001, "action": "move", "permit_no": "P-D2-OLD",
             "from_h": 13, "to_h": 1, "epoch": 2}]})
        print(f"  迟到的 epoch=2 回报 -> {late.payload['acknowledged'][0]['status']}")
        stale = lab.spost("A", "/messages", {"op_id": "late-e2", "kind": "issue", "send_seq": 99,
                                              "epoch": 2, "permit_no": "P-LATE", "support": "A",
                                              "lo": 0, "hi": 20, "base_h": 13})
        print(f"  迟到的 epoch=2 签发到站 -> outcome={stale.payload['outcome']}")
        a = next(s for s in lab.dget("d1", "/supports").payload["supports"] if s["support"] == "A")
        print(f"  A 当前高度仍为 {a['last_verified_h']}，站端高度 {lab.station_height('A')}，"
              f"伪造许可未入册 = {'P-LATE' not in [p['permit_no'] for p in lab.sget('A','/station').payload['permits']]}")

        say("10. 取消与交接竞争（再次交接 d1->d2，提交确认丢失后值班员取消）")
        race_budget = {"drop_commit": 1}

        def race_hook(method, path, body):
            if path.endswith("/handovers/peer/commit") and race_budget["drop_commit"] > 0:
                race_budget["drop_commit"] -= 1
                return "drop_response"
            return "forward"

        relay2 = lab.add_relay("d2", hook=race_hook)
        hid_race = lab.create_handover("d1", "d2", "ho-race", receiver_url=relay2.url)
        lab.dpost("d2", f"/handovers/{hid_race}/accept", {"op_id": "acc-race"})
        lab.wait_handover("d1", hid_race, "accepted")
        com2 = lab.dpost("d1", f"/handovers/{hid_race}/commit", {"op_id": "commit-race"})
        print(f"  提交确认丢失：d1={com2.payload['handover']['state']}（结果未知），"
              f"d2 实际={lab.handover_view('d2', hid_race)['state']}")
        can = lab.dpost("d1", f"/handovers/{hid_race}/cancel",
                        {"op_id": "cancel-race", "reason": "值班员申请取消"})
        print(f"  取消仲裁：cancel_outcome={can.payload.get('cancel_outcome')}，"
              f"唯一终局 d1={lab.handover_view('d1', hid_race)['state']} / "
              f"d2={lab.handover_view('d2', hid_race)['state']}")
        assert lab.handover_view("d1", hid_race)["state"] == "committed"
        assert lab.handover_view("d2", hid_race)["state"] == "committed"

        say("演示完成：交接收敛、旧台关机后新台指挥、确认丢失重试、取消竞争、交回与迟到消息隔离均已验证")
        print("自动化测试：python3 -m unittest discover -s tests  "
              "（重点 tests/test_handover.py、tests/test_handover_cross_process.py）")
    finally:
        lab.close()


if __name__ == "__main__":
    main()
