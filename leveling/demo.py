"""一键演示：三条现场演练场景，全程只用 HTTP 请求。

    python -m leveling.demo

场景一：一个现场站与调度台失联后继续本地微调；恢复后补报真实高度。
场景二：收回确认未到之前，邻站不能获准侵入那部分行程。
场景三：确认到达后，行程被安全释放并立即签给邻站。

演示在同一个进程里起 1 个调度台和 3 个现场站，每个服务各自打开自己的 SQLite 文件。
"""

import os
import shutil
import tempfile
import time

from . import cli, client
from .web import serve


class Demo:
    def __init__(self):
        self.root = tempfile.mkdtemp(prefix="leveling-demo-")
        self.dispatch_httpd = None
        self.stations = {}
        self.base_urls = {}
        self.dead = 0

    # ---- 基础 ----

    def start(self):
        dispatch_dir = os.path.join(self.root, "dispatch")
        os.makedirs(dispatch_dir)
        db = os.path.join(dispatch_dir, "dispatch.sqlite3")
        app = cli.dispatch_app(db)
        self.dispatch_httpd = cli.start_server(app, "127.0.0.1", 0)
        self.dispatch_url = f"http://127.0.0.1:{self.dispatch_httpd.server_address[1]}"
        for code in ("A", "B", "C"):
            self.add_station(code)
        print(f"调度台 {self.dispatch_url}")
        for code, info in self.stations.items():
            print(f"现场站 {code} {info['url']}  数据库 {info['db']}")

    def add_station(self, code):
        base = os.path.join(self.root, "stations", code)
        os.makedirs(base, exist_ok=True)
        db = os.path.join(base, f"{code}.sqlite3")
        app = cli.station_app(db, "http://127.0.0.1:1")
        httpd = cli.start_server(app, "127.0.0.1", 0)
        url = f"http://127.0.0.1:{httpd.server_address[1]}"
        app.service.public_url = url
        self.stations[code] = {"app": app, "httpd": httpd, "url": url, "db": db}
        self.base_urls[code] = url

    def close(self):
        for info in self.stations.values():
            try:
                info["httpd"].shutdown()
                info["httpd"].server_close()
            except Exception:
                pass
        try:
            self.dispatch_httpd.shutdown()
            self.dispatch_httpd.server_close()
        except Exception:
            pass
        shutil.rmtree(self.root, ignore_errors=True)

    # ---- HTTP ----

    def dpost(self, path, body):
        r = client.post(self.dispatch_url, path, body)
        if not r.ok:
            raise RuntimeError(f"{path} -> {r.status} {r.payload}")
        return r

    def dget(self, path):
        r = client.get(self.dispatch_url, path)
        if not r.ok:
            raise RuntimeError(f"{path} -> {r.status} {r.payload}")
        return r

    def spost(self, code, path, body):
        r = client.post(self.stations[code]["url"], path, body)
        if not r.ok:
            raise RuntimeError(f"{code} {path} -> {r.status} {r.payload}")
        return r

    def sget(self, code, path):
        return client.get(self.stations[code]["url"], path)

    def redirect(self, code, url):
        self.dead += 1
        self.dpost("/redirect", {"op_id": f"redirect-{code}-{self.dead}",
                                 "station": code, "url": url})
        self.stations[code]["app"].service.public_url = url

    def unplug(self, code):
        """调度台与站端互相不可达；站端进程仍在本机运行，本地微调照常。"""
        dead = f"http://127.0.0.1:1/unplugged-{code}-{self.dead}"
        self.redirect(code, dead)
        self.spost(code, "/station/config",
                   {"dispatch_url": dead, "public_url": dead})

    def plug(self, code):
        self.redirect(code, self.base_urls[code])
        self.spost(code, "/station/config",
                   {"dispatch_url": self.dispatch_url, "public_url": self.base_urls[code]})

    def redeliver(self):
        return self.dpost("/messages", {})

    def sync(self, code):
        return self.spost(code, "/station/sync", {})

    def settle(self, op_id, tries=10, delay=0.05):
        for _ in range(tries):
            op = self.dget(f"/ops/{op_id}")
            if op["status"] != "pending":
                return op
            self.redeliver()
            time.sleep(delay)
        return self.dget(f"/ops/{op_id}")

    # ---- 场景 ----

    def bootstrap(self):
        print("\n== 登记支点 ==")
        supports = [
            {"code": "A", "machine_lo": 0, "machine_hi": 20, "initial_h": 10,
             "url": self.stations["A"]["url"]},
            {"code": "B", "machine_lo": 0, "machine_hi": 20, "initial_h": 10,
             "url": self.stations["B"]["url"]},
            {"code": "C", "machine_lo": 0, "machine_hi": 20, "initial_h": 10,
             "url": self.stations["C"]["url"]},
        ]
        self.dpost("/supports", {
            "op_id": "init", "supports": supports, "constraints": [],
        })
        self.dpost("/supports", {
            "op_id": "init-constraints",
            "constraints": [{"a": "A", "b": "B", "max_diff": 6},
                            {"a": "B", "b": "C", "max_diff": 4}],
        })
        for code in ("A", "B", "C"):
            self.spost(code, "/station/reinit", {
                "support": code, "dispatch_url": self.dispatch_url, "h": 10,
            })
        print("A、B、C 初始高度均为 10，机械限位 [0,20]；A-B 限值 6，B-C 限值 4")

    def scenario_offline(self):
        print("\n== 场景一：现场站失联后继续微调，恢复后补报 ==")
        r = self.dpost("/licenses", {"op_id": "lic-a", "support": "A", "lo": 5, "hi": 15})
        p = r["license"]["permit_no"]
        print(f"给 A 签发闭区间 [5,15]：{p}")
        self.spost("A", "/station/claim", {"op_id": "claim-a", "permit_no": p})
        print("A 领取许可（此刻 A 实际高度 10）")

        self.unplug("A")
        print("拔掉调度台到 A 的链路（A 本机仍在运行）")
        for i, target in enumerate((8, 6, 12), start=1):
            h = self.spost("A", "/station/move", {
                "op_id": f"local-move-{i}", "target_h": target, "permit_no": p,
            })["height"]
            print(f"  本地第 {i} 次微调 -> {h}（无需调度台参与）")
        dstate = self.dget("/state")["supports"]
        a = [s for s in dstate if s["support"] == "A"][0]
        print(f"调度台视角：A 最后核实高度仍是 {a['last_verified_h']}，"
              f"占用区间 {a['license_occupancy']}（失联期间照常占用）")
        bad = client.post(self.dispatch_url, "/licenses", {
            "op_id": "lic-b-wide", "support": "B", "lo": 4, "hi": 16,
        })
        print(f"B 申请 [4,16]：被拒（{bad['error']}），因为它会侵入 A 可能用到的行程")
        self.plug("A")
        self.sync("A")
        print("链路恢复，A 主动补报未送达的升降记录")
        a = [s for s in self.dget("/state")["supports"] if s["support"] == "A"][0]
        print(f"调度台视角：A 最后核实高度更新为 {a['last_verified_h']}，"
              f"升降记录 {[e['to_h'] for e in reversed(a['recent_events'])]}")
        assert a["last_verified_h"] == 12, a
        return p

    def scenario_unconfirmed_recall(self, permit_no):
        print("\n== 场景二：收回确认未到，邻站不能获准侵入 ==")
        self.unplug("A")
        r = self.dpost(f"/licenses/{permit_no}", {"op_id": "end-a", "mode": "end"})
        print(f"A 再次失联时，调度员要求结束许可：操作 {r['op_id']} 状态 {r['status']}"
              f"（旧许可仍可能被用到原边界）")
        a = [s for s in self.dget("/state")["supports"] if s["support"] == "A"][0]
        print(f"调度台：A 占用区间仍是 {a['license_occupancy']}，"
              f"未办结收回 = {a['outstanding_recalls'][0]['op_id']}")
        wide = client.post(self.dispatch_url, "/licenses", {
            "op_id": "lic-b-intrude", "support": "B", "lo": 5, "hi": 16,
        })
        print(f"B 趁 A 未回话申请 [5,16]：{wide.status} {wide.payload.get('error')}")
        assert wide.status == 409
        inside = client.post(self.dispatch_url, "/licenses", {
            "op_id": "lic-b-safe", "support": "B", "lo": 9, "hi": 11,
        })
        print(f"B 改申请不越界的 [9,11]：{inside.status}（安全，可立即办成）")
        assert inside.ok
        return wide, inside["license"]["permit_no"]

    def scenario_confirmed_release(self, permit_no, b_permit):
        print("\n== 场景三：确认到达，行程安全释放并转给邻站 ==")
        # B 在线，先把它在场景二里拿到的 [9,11] 收回，腾出位置
        self.spost("B", "/station/claim", {"op_id": "claim-b", "permit_no": b_permit})
        r = self.dpost(f"/licenses/{b_permit}", {"op_id": "end-b", "mode": "end"})
        end_b = self.settle("end-b")
        print(f"B 结束自己 [9,11] 的许可 -> {end_b['status']}，停在 {end_b['result'].get('end_h')}")
        self.plug("A")
        op = self.settle("end-a")
        print(f"A 恢复后确认结束：操作 {op['op_id']} -> {op['status']}，"
              f"停住高度 {op['result'].get('end_h')}")
        a = [s for s in self.dget("/state")["supports"] if s["support"] == "A"][0]
        print(f"调度台：A 已确认停在 {a['last_verified_h']}，占用区间 {a['license_occupancy']}")
        assert op["status"] == "accepted"
        assert a["license_occupancy"] == [a["last_verified_h"]] * 2
        print("A 的行程已释放，无需暂停其余现场站；B 原先被拒的申请现在可以重新提交：")
        r = client.post(self.dispatch_url, "/licenses", {
            "op_id": "lic-b-after", "support": "B", "lo": 6, "hi": 10,
        })
        print(f"  B [6,10] -> {r.status}，许可 {r.payload.get('license', {}).get('permit_no')}")
        assert r.ok
        state = self.dget("/state")["supports"]
        print("调度台汇总：")
        for s in state:
                print(f"  {s['support']}: 核实高度 {s['last_verified_h']}，"
                  f"可新签发 {s['available_interval']}，"
                  f"许可剩余 {s['remaining_travel']}，"
                  f"未办结收回 {[x['op_id'] for x in s['outstanding_recalls']]}")


def main():
    demo = Demo()
    try:
        demo.start()
        demo.bootstrap()
        permit = demo.scenario_offline()
        wide, b_permit = demo.scenario_unconfirmed_recall(permit)
        demo.scenario_confirmed_release(permit, b_permit)
        print("\n全部演示步骤通过。")
    finally:
        demo.close()


if __name__ == "__main__":
    main()
