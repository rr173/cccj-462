"""整台托台控制权交接：两台调度台之间的可靠协议与代次隔离。

协议概览（每条消息都幂等、可乱序/延迟/重复，结果未知时只重试不猜定）：

1. 交出台 ``POST /handovers`` 指定接收台；落库一张 giver 侧交接单
   （``requested``），把含支点高度/机械限位/差高约束/站址的清单推给接收台
   ``POST /handovers/peer/offer``，接收台落 ``offered``。
2. 接收台值班员 ``POST /handovers/{id}/accept`` 确认接收 -> ``accepted``，
   并回调交出台 ``/handovers/peer/accepted``（丢失可由交出台 retry 重放
   offer 时从响应里收敛）。
3. 交出台 ``POST /handovers/{id}/commit`` -> ``committing``，把最终清单与
   新代次 ``epoch`` 发给接收台 ``/handovers/peer/commit``。接收台在同一事务
   里把托台配置装入自己的库、置自己为控制者（``committed``），随后把各现场站
   的回报地址与控制代次切到本台。
4. 交出台按 commit 响应（或 retry 重投）收敛到 ``committed``：本台转为
   非控制者，所有对该托台的签发/调姿/配置变更被拒。
5. 任一方可在终局前 ``POST /handovers/{id}/cancel``；取消与提交在接收台
   上按事务先后仲裁，只有一个终局：先 committed 则取消失败、交接成功；
   先 canceled 则提交失败、交出台继续控制。已 committed/canceled 的单子
   不能再改，交回必须用新操作号另办一张。

代次（epoch）是单调的控制期间编号：每次成功交接 +1，并随调度台->现场站的
每条消息、现场站回报的每个事件流动。任何 epoch 小于本台当前代次的旧期间
事件/指令只入档归属，绝不改动当前高度、许可或作业状态。
"""

import hashlib
import json
import sqlite3
import urllib.error
import urllib.request

from .errors import ApiError
from .handover_store import (
    DEFAULT_CRADLE,
    DEFAULT_CRADLE_NAME,
    OCCUPYING_JOB_STATUSES,
    PENDING_STATES,
    TERMINAL_STATES,
    active_handover,
    canonical_manifest,
    ensure_cradle,
    ensure_desk_identity,
    get_meta,
    handover_by_id,
    init_handover_schema,
    manifest_hash,
    now,
    occupying_jobs_for_cradle,
    open_licenses_for_cradle,
    set_meta,
)
from .model import require_int, require_str
from .store import Context


def _digest(text):
    return hashlib.sha256(text.encode("utf-8")).hexdigest()[:12]


def wire_op_id(epoch, kind, op_id):
    """跨控制期间的站端消息身份：即使两台用了相同操作号也不会在站台账里撞键。"""
    return f"e{int(epoch)}:{kind}:{op_id}"


def operator_op_from_wire(wire):
    """从站端消息身份还原值班员使用的操作号。

    新格式 ``e<epoch>:<kind>:<op_id>``；兼容旧格式 ``<kind>:<op_id>``
    以及测试直接注入的任意消息号。
    """
    if not isinstance(wire, str):
        return wire
    parts = wire.split(":")
    if len(parts) >= 3 and parts[0].startswith("e") and parts[0][1:].isdigit():
        return ":".join(parts[2:])
    if len(parts) >= 2 and parts[0] in ("issue", "end", "shorten", "release", "adj"):
        return ":".join(parts[1:])
    return wire


class HandoverController:
    def __init__(self, service, desk_id=None, desk_name=None):
        self.service = service
        self.conn = service.conn
        init_handover_schema(self.conn)
        did, dname, _ = ensure_desk_identity(
            self.conn, desk_id=desk_id, desk_name=desk_name,
            public_url=getattr(service, "public_url", None),
        )
        self.desk_id = did
        self.desk_name = dname
        ensure_cradle(self.conn, DEFAULT_CRADLE, DEFAULT_CRADLE_NAME, desk_id=self.desk_id)

    # ---------- 身份与路由 ----------

    def desk_url(self):
        return get_meta(self.conn, "public_url") or getattr(self.service, "public_url", None)

    def desk_view(self):
        cradles = [dict(r) for r in self.conn.execute(
            "SELECT * FROM cradles ORDER BY created_at, cradle_id")]
        return {"desk_id": self.desk_id, "name": self.desk_name,
                "url": self.desk_url(), "cradles": cradles}

    def route(self, method, parts, body):
        head = parts[0]
        if head == "desk":
            if len(parts) == 1 and method == "GET":
                return 200, self.desk_view()
            raise ApiError(404, "not_found", "无此接口")
        if head != "handovers":
            raise ApiError(404, "not_found", f"无此接口：{'/'.join(parts)}")
        if len(parts) == 1:
            if method == "POST":
                return self.create_handover(body)
            if method == "GET":
                return 200, {"handovers": [self.view(r) for r in self.list_rows()]}
            raise ApiError(404, "not_found", "无此接口")
        if len(parts) == 2:
            hid = parts[1]
            if method == "GET":
                return 200, {"handover": self.get_view(hid)}
            raise ApiError(404, "not_found", "无此接口")
        if len(parts) == 3 and parts[1] == "peer":
            kind = parts[2]
            if method != "POST":
                raise ApiError(404, "not_found", "无此接口")
            if kind == "offer":
                return 200, self.peer_offer(body)
            if kind == "accepted":
                return 200, self.peer_accepted(body)
            if kind == "commit":
                return 200, self.peer_commit(body)
            if kind == "cancel":
                return 200, self.peer_cancel(body)
            raise ApiError(404, "not_found", f"无此交接协议消息：{kind}")
        if len(parts) == 4 and parts[1] == "peer" and parts[2] == "status":
            if method == "GET":
                return 200, self.peer_status(parts[3])
            raise ApiError(404, "not_found", "无此接口")
        if len(parts) == 3:
            hid, action = parts[1], parts[2]
            if method != "POST":
                raise ApiError(404, "not_found", "无此接口")
            if action == "accept":
                return self.receiver_accept(hid, body)
            if action == "commit":
                return self.giver_commit(hid, body)
            if action == "cancel":
                return self.giver_cancel(hid, body)
            if action == "retry":
                return self.retry(hid, body)
            raise ApiError(404, "not_found", f"无此交接动作：{action}")
        raise ApiError(404, "not_found", f"无此接口：{'/'.join(parts)}")

    # ---------- 视图 ----------

    def list_rows(self):
        return self.conn.execute(
            "SELECT * FROM handovers ORDER BY created_at, handover_id").fetchall()

    def get_row(self, hid):
        row = handover_by_id(self.conn, hid)
        if row is None:
            raise ApiError(404, "unknown_handover", f"交接单 {hid} 不存在")
        return row

    def view(self, row):
        def loads(value, default):
            if not value:
                return default
            try:
                return json.loads(value)
            except ValueError:
                return default
        cradle = self.conn.execute(
            "SELECT * FROM cradles WHERE cradle_id=?", (row["cradle_id"],)).fetchone()
        return {
            "handover_id": row["handover_id"],
            "cradle_id": row["cradle_id"],
            "op_id": row["op_id"],
            "role": row["role"],
            "state": row["state"],
            "epoch": row["epoch"],
            "giver": {"desk_id": row["giver_desk_id"], "name": row["giver_name"],
                      "url": row["giver_url"]},
            "receiver": {"desk_id": row["receiver_desk_id"], "name": row["receiver_name"],
                         "url": row["receiver_url"]},
            "manifest_hash": row["manifest_hash"],
            "manifest": loads(row["manifest"], {}),
            "activation": loads(row["activation"], None),
            "commit_op_id": row["commit_op_id"],
            "cancel_op_id": row["cancel_op_id"],
            "cancel_reason": row["cancel_reason"],
            "last_error": row["last_error"],
            "control": dict(cradle) if cradle is not None else None,
            "created_at": row["created_at"], "updated_at": row["updated_at"],
        }

    def get_view(self, hid):
        return self.view(self.get_row(hid))

    # ---------- 控制权闸门与回报代次判定（供 DispatchService 调用） ----------

    def require_control(self, cradle_id, action="operation"):
        """本台必须是该托台当前控制者且没有未终局交接，否则拒绝操作。"""
        row = self.conn.execute(
            "SELECT * FROM cradles WHERE cradle_id=?", (cradle_id,)).fetchone()
        if row is None:
            row = ensure_cradle(self.conn, cradle_id, desk_id=self.desk_id)
        active = active_handover(self.conn, cradle_id)
        if active is not None:
            raise ApiError(
                409, "handover_in_progress",
                f"托台 {cradle_id} 正在办理交接（{active['state']}），"
                "期间暂停两台对它的新签发、调姿和配置变更",
                details={"cradle_id": cradle_id,
                         "handover_id": active["handover_id"],
                         "state": active["state"], "role": active["role"],
                         "action": action})
        if row["i_control"] != 1:
            raise ApiError(
                409, "control_not_held",
                f"本台不是托台 {cradle_id} 的当前控制台"
                f"（当前代次 epoch={row['epoch']}，控制台 {row['controller_desk_id']}）",
                details={"cradle_id": cradle_id, "epoch": row["epoch"],
                         "controller_desk_id": row["controller_desk_id"],
                         "controller_name": row["controller_name"],
                         "controller_url": row["controller_url"],
                         "handover_id": row["handover_id"], "action": action})
        return row

    def cradle_of_station(self, station):
        row = self.conn.execute(
            "SELECT cradle_id FROM equipment WHERE code=?", (station,)).fetchone()
        return row["cradle_id"] if row is not None and row["cradle_id"] else DEFAULT_CRADLE

    def station_delivery_allowed(self, station):
        """消息重发队列用：该站所属托台此刻是否允许本台向它下发。"""
        cid = self.cradle_of_station(station)
        if active_handover(self.conn, cid) is not None:
            return False
        row = self.conn.execute("SELECT i_control FROM cradles WHERE cradle_id=?", (cid,)).fetchone()
        return row is None or row["i_control"] == 1

    def report_context(self, station):
        cid = self.cradle_of_station(station)
        row = self.conn.execute("SELECT * FROM cradles WHERE cradle_id=?", (cid,)).fetchone()
        return {"cradle_id": cid,
                "epoch": row["epoch"] if row is not None else 1,
                "i_control": row["i_control"] if row is not None else 1}

    @staticmethod
    def event_epoch(ev):
        epoch = ev.get("epoch") if isinstance(ev, dict) else None
        if isinstance(epoch, bool) or not isinstance(epoch, int):
            return None
        return epoch

    def _cradle_has_handover_history(self, cradle_id):
        return self.conn.execute(
            "SELECT 1 FROM handovers WHERE cradle_id=? AND state='committed' LIMIT 1",
            (cradle_id,)).fetchone() is not None

    def should_apply_report(self, ctx, ev):
        """旧控制期间的回报只归档不改状态；返回 (是否应用, 归属代次)。

        epoch=0 表示旧版/手工合成、未带代次的消息：在一台从未办过交接的
        调度台上，它就是原始控制期间的事件，照常应用；一旦该托台办过交接，
        epoch=0 也归入最老的历史期间。
        """
        ev_epoch = self.event_epoch(ev)
        if ctx["i_control"] == 1:
            if ev_epoch is None or ev_epoch == ctx["epoch"]:
                return True, ev_epoch if ev_epoch is not None else ctx["epoch"]
            if ev_epoch == 0 and not self._cradle_has_handover_history(ctx["cradle_id"]):
                return True, ctx["epoch"]
        return False, ev_epoch if ev_epoch is not None else ctx["epoch"]

    # ---------- 清单 ----------

    def _party(self):
        return {"desk_id": self.desk_id, "name": self.desk_name, "url": self.desk_url()}

    def _build_manifest(self, cid, hid, epoch, receiver):
        cradle = self.conn.execute(
            "SELECT * FROM cradles WHERE cradle_id=?", (cid,)).fetchone()
        supports = []
        for eq in self.conn.execute(
                "SELECT * FROM equipment WHERE cradle_id=? ORDER BY code", (cid,)).fetchall():
            boundary = self.conn.execute(
                "SELECT COALESCE(MAX(event_id),0) AS m FROM station_logs WHERE station=?",
                (eq["code"],)).fetchone()["m"]
            supports.append({
                "code": eq["code"], "name": eq["name"], "url": eq["url"],
                "machine_lo": eq["machine_lo"], "machine_hi": eq["machine_hi"],
                "h": eq["confirmed_h"], "confirmed_event": eq["confirmed_event"],
                "boundary_event": boundary,
            })
        constraints = [
            {"a": c["a"], "b": c["b"], "max_diff": c["max_diff"]}
            for c in self.conn.execute(
                "SELECT a,b,max_diff FROM constraints WHERE cradle_id=? ORDER BY a,b",
                (cid,)).fetchall()
        ]
        return {
            "protocol": "cradle-handover/1",
            "handover_id": hid,
            "cradle_id": cid,
            "cradle_name": cradle["name"] if cradle is not None else DEFAULT_CRADLE_NAME,
            "epoch": epoch,
            "built_at": now(),
            "giver": self._party(),
            "receiver": receiver,
            "supports": supports,
            "constraints": constraints,
        }

    def _install_manifest(self, manifest, hid, epoch):
        """接收台把交接清单装入自己的库：支点高度/机械限位/差高约束以此为准。

        旧许可/旧作业/旧台账留在本库作为历史（终态），新期间的判定只看新装入的
        配置与新代次；所有开放许可与占用作业在交接前已结清。
        """
        cid = manifest["cradle_id"]
        receiver = manifest.get("receiver") or self._party()
        ts = now()
        self.conn.execute(
            "INSERT INTO cradles(cradle_id,name,epoch,controller_desk_id,controller_name,"
            "controller_url,i_control,status,handover_id,created_at,updated_at)"
            " VALUES (?,?,?,?,?,?,1,'controlled',?,?,?)"
            " ON CONFLICT(cradle_id) DO UPDATE SET name=excluded.name, epoch=excluded.epoch,"
            " controller_desk_id=excluded.controller_desk_id,"
            " controller_name=excluded.controller_name, controller_url=excluded.controller_url,"
            " i_control=1, status='controlled', handover_id=excluded.handover_id,"
            " updated_at=excluded.updated_at",
            (cid, manifest.get("cradle_name") or DEFAULT_CRADLE_NAME, epoch,
             self.desk_id, receiver.get("name") or self.desk_name, self.desk_url(),
             hid, ts, ts),
        )
        for s in manifest["supports"]:
            code = require_str(s.get("code"), "manifest.support.code")
            lo = require_int(s.get("machine_lo"), "manifest.machine_lo")
            hi = require_int(s.get("machine_hi"), "manifest.machine_hi")
            h = require_int(s.get("h"), "manifest.h")
            if not (lo <= h <= hi) or lo > hi:
                raise ApiError(409, "manifest_invalid",
                               f"清单中支点 {code} 的高度/限位不一致",
                               details={"support": code, "machine": [lo, hi], "h": h})
            self.conn.execute(
                "INSERT INTO equipment(code,name,url,machine_lo,machine_hi,confirmed_h,"
                "confirmed_event,confirmed_at,cradle_id,control_epoch,updated_at)"
                " VALUES (?,?,?,?,?,?,?,?,?,?,?)"
                " ON CONFLICT(code) DO UPDATE SET name=COALESCE(excluded.name, equipment.name),"
                " url=excluded.url, machine_lo=excluded.machine_lo, machine_hi=excluded.machine_hi,"
                " confirmed_h=excluded.confirmed_h, confirmed_event=excluded.confirmed_event,"
                " confirmed_at=excluded.confirmed_at, cradle_id=excluded.cradle_id,"
                " control_epoch=excluded.control_epoch, updated_at=excluded.updated_at",
                (code, s.get("name"), s.get("url"), lo, hi, h,
                 s.get("confirmed_event"), ts, cid, epoch, ts),
            )
            if s.get("url"):
                self.conn.execute(
                    "INSERT INTO station_runtime(station,url,next_seq) VALUES (?,?,1)"
                    " ON CONFLICT(station) DO UPDATE SET url=excluded.url",
                    (code, s["url"]),
                )
        kept_pairs = set()
        for c in manifest["constraints"]:
            a = require_str(c.get("a"), "manifest.constraint.a")
            b = require_str(c.get("b"), "manifest.constraint.b")
            limit = require_int(c.get("max_diff"), "manifest.max_diff")
            if a == b or limit < 0:
                raise ApiError(409, "manifest_invalid", "清单中的差高约束非法")
            if a > b:
                a, b = b, a
            kept_pairs.add((a, b))
            self.conn.execute(
                "INSERT INTO constraints(a,b,max_diff,cradle_id) VALUES (?,?,?,?)"
                " ON CONFLICT(a,b) DO UPDATE SET max_diff=excluded.max_diff,"
                " cradle_id=excluded.cradle_id",
                (a, b, limit, cid),
            )
        # 清单是整套托台的完整约束：删掉本托台已不在清单里的旧约束。
        old = self.conn.execute(
            "SELECT a,b FROM constraints WHERE cradle_id=?", (cid,)).fetchall()
        for r in old:
            if (r["a"], r["b"]) not in kept_pairs:
                self.conn.execute(
                    "DELETE FROM constraints WHERE a=? AND b=? AND cradle_id=?",
                    (r["a"], r["b"], cid))

    def _activate_stations(self, manifest):
        """交接确定后把各现场站的回报地址/控制代次切到本台；逐站尽力，失败可重试。"""
        epoch = manifest["epoch"]
        cid = manifest["cradle_id"]
        my_url = self.desk_url()
        results = []
        for s in manifest["supports"]:
            code, url = s["code"], s.get("url")
            item = {"support": code, "url": url, "config": None, "sync": None, "error": None}
            if not url:
                item["error"] = "station_url_missing"
                results.append(item)
                continue
            cfg_body = {"dispatch_url": my_url, "public_url": url,
                         "control_epoch": epoch, "controller_desk_id": self.desk_id,
                         "cradle_id": cid}
            ok, status, parsed = self._post_json(url.rstrip("/") + "/station/config",
                                                  cfg_body, timeout=3.0)
            item["config"] = {"ok": ok, "http": status,
                              "outcome": parsed.get("configured") if isinstance(parsed, dict) else None,
                              "error": parsed.get("message") if isinstance(parsed, dict) else None}
            if ok:
                ok2, status2, parsed2 = self._post_json(
                    url.rstrip("/") + "/station/sync", {}, timeout=3.0)
                item["sync"] = {"ok": ok2, "http": status2,
                                "unreported": len(parsed2.get("unreported", []))
                                if isinstance(parsed2, dict) else None}
            else:
                item["error"] = "config_unreachable"
            results.append(item)
        return results

    # ---------- 协议传输 ----------

    def _post_json(self, url, payload, timeout=None):
        data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        req = urllib.request.Request(
            url, data=data, method="POST",
            headers={"Content-Type": "application/json", "Accept": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=timeout or self.service.http_timeout) as resp:
                raw = resp.read()
                parsed = json.loads(raw.decode("utf-8") or "{}") if raw else {}
                return True, resp.status, parsed
        except urllib.error.HTTPError as exc:
            raw = exc.read()
            try:
                parsed = json.loads(raw.decode("utf-8") or "{}")
            except (ValueError, UnicodeDecodeError):
                parsed = {"error": "bad_response", "message": raw.decode(errors="replace")}
            return False, exc.code, parsed
        except Exception as exc:  # 掉线/丢响应/连接重置：结果未知，留给重试
            return False, None, {"error": "transport_error", "message": f"{type(exc).__name__}: {exc}"}

    def _log_msg(self, msg_id, hid, kind, direction, payload, response=None):
        try:
            self.conn.execute(
                "INSERT INTO handover_msgs(msg_id,handover_id,kind,direction,payload,response,at)"
                " VALUES (?,?,?,?,?,?,?)"
                " ON CONFLICT(msg_id) DO UPDATE SET response=excluded.response, at=excluded.at",
                (msg_id, hid, kind, direction,
                 canonical_manifest(payload) if isinstance(payload, dict) else str(payload),
                 json.dumps(response, ensure_ascii=False) if response is not None else None, now()),
            )
        except sqlite3.Error:
            pass

    def _envelope(self, body, kind, hid, ho, manifest=None):
        env = {
            "protocol": "cradle-handover/1",
            "msg_id": f"{hid}:{kind}",
            "kind": kind,
            "handover_id": hid,
            "cradle_id": ho["cradle_id"],
            "epoch": ho["epoch"],
            "giver": {"desk_id": ho["giver_desk_id"], "name": ho["giver_name"],
                      "url": ho["giver_url"]},
            "receiver": {"desk_id": ho["receiver_desk_id"], "name": ho["receiver_name"],
                         "url": ho["receiver_url"]},
        }
        if manifest is not None:
            env["manifest"] = manifest
            env["manifest_hash"] = manifest_hash(manifest)
        return env

    # ---------- 交出台：发起 ----------

    def create_handover(self, body):
        op_id = require_str(body.get("op_id"), "op_id")
        cid = body.get("cradle_id") or DEFAULT_CRADLE
        receiver_url = require_str(body.get("receiver_url"), "receiver_url").rstrip("/")
        receiver_id = body.get("receiver_id") or None
        receiver_name = body.get("receiver_name") or None

        def do():
            ctx = Context(self.conn)
            with ctx.tx():
                cradle = ensure_cradle(self.conn, cid, desk_id=self.desk_id)
                if cradle["i_control"] != 1:
                    raise ApiError(
                        409, "control_not_held",
                        "本台当前不掌握该托台控制权，不能作为交出台发起交接",
                        details={"cradle_id": cid, "epoch": cradle["epoch"],
                                 "controller_desk_id": cradle["controller_desk_id"]})
                active = active_handover(self.conn, cid)
                if active is not None:
                    raise ApiError(409, "handover_in_progress",
                                   "该托台已有未办结的交接",
                                   details={"handover_id": active["handover_id"],
                                            "state": active["state"]})
                open_lic = open_licenses_for_cradle(self.conn, cid)
                open_jobs = occupying_jobs_for_cradle(self.conn, cid)
                if open_lic or open_jobs:
                    raise ApiError(
                        409, "handover_not_settled",
                        "交接受理前，托台所有已签出许可必须确认结束，"
                        "调姿作业必须完成或确认复位",
                        details={"cradle_id": cid,
                                "open_licenses": [dict(r) for r in open_lic],
                                "open_adjustments": [dict(r) for r in open_jobs]})
                drill = self.service.power.active_round(cid) if hasattr(
                    self.service, "power") else None
                if drill is not None:
                    raise ApiError(
                        409, "power_drill_active",
                        "备用供电演练正在进行；普通许可、调姿与站端电量全部结清并"
                        "结束演练后才能办理交接",
                        details={"cradle_id": cid, "round_id": drill["round_id"],
                                 "total": drill["total"], "status": drill["status"]})
                epoch = cradle["epoch"] + 1
                hid = "HO-" + _digest(f"{self.desk_id}|{cid}|{op_id}")
                if handover_by_id(self.conn, hid) is not None:
                    raise ApiError(409, "handover_op_conflict",
                                   "该操作号已生成另一张交接单，请换操作号")
                receiver = {"desk_id": receiver_id or "", "name": receiver_name or "",
                            "url": receiver_url}
                manifest = self._build_manifest(cid, hid, epoch, receiver)
                ts = now()
                self.conn.execute(
                    "INSERT INTO handovers(handover_id,cradle_id,op_id,role,giver_desk_id,"
                    "giver_name,giver_url,receiver_desk_id,receiver_name,receiver_url,"
                    "epoch,state,manifest,manifest_hash,created_at,updated_at)"
                    " VALUES (?,?,?,'giver',?,?,?,?,?,?,?,?,?,?,?,?)",
                    (hid, cid, op_id, self.desk_id, self.desk_name, self.desk_url(),
                     receiver_id or "", receiver_name or "", receiver_url, epoch,
                     "requested", json.dumps(manifest, ensure_ascii=False, sort_keys=True),
                     manifest_hash(manifest), ts, ts),
                )
                self.conn.execute(
                    "UPDATE cradles SET status='pending', handover_id=?, updated_at=? "
                    "WHERE cradle_id=?", (hid, ts, cid))
                return "pending", {"handover": self.view(handover_by_id(self.conn, hid))}

        status, entry = self.service.ops.record(op_id, "create_handover", body, do)
        hid = entry["result"]["handover"]["handover_id"]
        drive = self._drive_offer(hid)
        ho = handover_by_id(self.conn, hid)
        return 202, dict(entry, handover=self.view(ho), drive=drive)

    # ---------- 交出台：协议驱动 ----------

    def _send_offer(self, ho):
        manifest = json.loads(ho["manifest"])
        env = self._envelope(body=None, kind="offer", hid=ho["handover_id"], ho=ho,
                             manifest=manifest)
        url = ho["receiver_url"].rstrip("/") + "/handovers/peer/offer"
        ok, http, parsed = self._post_json(url, env)
        self._log_msg(env["msg_id"], ho["handover_id"], "offer", "out", env,
                      {"ok": ok, "http": http, "response": parsed})
        result = {"ok": ok, "http": http, "state": parsed.get("state") if isinstance(parsed, dict) else None,
                  "error": parsed.get("message") if isinstance(parsed, dict) and not ok else None}
        with Context(self.conn).tx():
            self.conn.execute(
                "UPDATE handovers SET last_error=?, updated_at=? WHERE handover_id=?",
                (None if ok else json.dumps(result, ensure_ascii=False), now(), ho["handover_id"]))
            if ok and isinstance(parsed, dict):
                rstate = parsed.get("state")
                if rstate == "accepted" and ho["state"] == "requested":
                    self.conn.execute(
                        "UPDATE handovers SET state='accepted', updated_at=? WHERE handover_id=?",
                        (now(), ho["handover_id"]))
                elif rstate == "committed":
                    self._finalize_giver_committed_locked(ho["handover_id"])
                elif rstate == "canceled":
                    self._finalize_giver_canceled_locked(ho["handover_id"])
        return result

    def _drive_offer(self, hid):
        ho = self.get_row(hid)
        if ho["role"] != "giver":
            return {"drove": "offer", "skipped": "not_giver"}
        if ho["state"] not in ("requested", "accepted"):
            return {"drove": "offer", "skipped": ho["state"]}
        return self._send_offer(ho)

    def _send_accept_notice(self, ho):
        env = {
            "protocol": "cradle-handover/1",
            "msg_id": f"{ho['handover_id']}:accept-notice",
            "kind": "accept_notice",
            "handover_id": ho["handover_id"],
            "cradle_id": ho["cradle_id"],
            "epoch": ho["epoch"],
            "receiver": {"desk_id": self.desk_id, "name": self.desk_name, "url": self.desk_url()},
        }
        url = ho["giver_url"].rstrip("/") + "/handovers/peer/accepted"
        ok, http, parsed = self._post_json(url, env)
        self._log_msg(env["msg_id"], ho["handover_id"], "accept_notice", "out", env,
                      {"ok": ok, "http": http})
        with Context(self.conn).tx():
            self.conn.execute(
                "UPDATE handovers SET last_error=?, updated_at=? WHERE handover_id=?",
                (None if ok else f"accept_notice http={http}", now(), ho["handover_id"]))
        return {"ok": ok, "http": http}

    def _drive_commit(self, hid):
        ho = self.get_row(hid)
        manifest = json.loads(ho["manifest"])
        env = self._envelope(None, "commit", hid, ho, manifest=manifest)
        url = ho["receiver_url"].rstrip("/") + "/handovers/peer/commit"
        ok, http, parsed = self._post_json(url, env)
        self._log_msg(env["msg_id"], hid, "commit", "out", env,
                      {"ok": ok, "http": http, "response": parsed})
        outcome = {"ok": ok, "http": http, "peer_state": parsed.get("state") if isinstance(parsed, dict) else None}
        with Context(self.conn).tx():
            self.conn.execute(
                "UPDATE handovers SET last_error=?, updated_at=? WHERE handover_id=?",
                (None if ok else json.dumps(outcome, ensure_ascii=False), now(), hid))
            if ok and isinstance(parsed, dict):
                if parsed.get("state") == "committed":
                    self._finalize_giver_committed_locked(hid)
                    outcome["final"] = "committed"
                elif parsed.get("state") == "canceled":
                    self._finalize_giver_canceled_locked(hid)
                    outcome["final"] = "canceled"
        return outcome

    def _drive_cancel(self, hid, reason=None, cancel_op_id=None):
        ho = self.get_row(hid)
        manifest = json.loads(ho["manifest"])
        env = self._envelope(None, "cancel", hid, ho, manifest=manifest)
        if reason is not None:
            env["reason"] = reason
        if cancel_op_id is not None:
            env["cancel_op_id"] = cancel_op_id
        url = ho["receiver_url"].rstrip("/") + "/handovers/peer/cancel"
        ok, http, parsed = self._post_json(url, env)
        self._log_msg(env["msg_id"], hid, "cancel", "out", env,
                      {"ok": ok, "http": http, "response": parsed})
        outcome = {"ok": ok, "http": http, "peer_state": parsed.get("state") if isinstance(parsed, dict) else None}
        with Context(self.conn).tx():
            self.conn.execute(
                "UPDATE handovers SET last_error=?, updated_at=? WHERE handover_id=?",
                (None if ok else json.dumps(outcome, ensure_ascii=False), now(), hid))
            if ok and isinstance(parsed, dict):
                if parsed.get("state") == "committed":
                    self._finalize_giver_committed_locked(hid)
                    outcome["final"] = "committed"
                else:
                    self._finalize_giver_canceled_locked(hid)
                    outcome["final"] = "canceled"
        return outcome

    # ---------- 终局收敛（交侧） ----------

    def _finalize_giver_committed_locked(self, hid):
        """调用方须已在事务中。"""
        ho = handover_by_id(self.conn, hid)
        if ho is None or ho["state"] == "committed":
            return
        self.conn.execute(
            "UPDATE handovers SET state='committed', last_error=NULL, updated_at=? "
            "WHERE handover_id=?", (now(), hid))
        self.conn.execute(
            "UPDATE cradles SET epoch=?, controller_desk_id=?, controller_name=?,"
            " controller_url=?, i_control=0, status='handed_over', handover_id=?,"
            " updated_at=? WHERE cradle_id=?",
            (ho["epoch"], ho["receiver_desk_id"], ho["receiver_name"], ho["receiver_url"],
             hid, now(), ho["cradle_id"]))
        if ho["op_id"]:
            self.service._finish_op(ho["op_id"], "accepted",
                                     {"handover_id": hid, "state": "committed",
                                      "epoch": ho["epoch"],
                                      "controller_desk_id": ho["receiver_desk_id"]})

    def _finalize_giver_canceled_locked(self, hid):
        ho = handover_by_id(self.conn, hid)
        if ho is None or ho["state"] == "canceled":
            return
        self.conn.execute(
            "UPDATE handovers SET state='canceled', updated_at=? WHERE handover_id=?",
            (now(), hid))
        # 取消成功：交出台继续控制，代次保持交接前的旧值。
        self.conn.execute(
            "UPDATE cradles SET i_control=1, status='controlled', handover_id=?,"
            " updated_at=? WHERE cradle_id=?",
            (hid, now(), ho["cradle_id"]))
        if ho["op_id"]:
            self.service._finish_op(ho["op_id"], "canceled",
                                     {"handover_id": hid, "state": "canceled"})

    # ---------- 交出台：值班员动作 ----------

    def giver_commit(self, hid, body):
        ho = self.get_row(hid)
        if ho["role"] != "giver":
            raise ApiError(409, "wrong_role", "只有交出台可以提交交接")
        if ho["state"] == "committed":
            return 200, {"handover": self.get_view(hid), "replayed": True, "outcome": "committed"}
        if ho["state"] == "canceled":
            raise ApiError(409, "handover_terminal",
                           "交接已取消，控制权仍在本台；如需交接请用新操作号另办一次",
                           details={"handover_id": hid})
        if ho["state"] == "requested":
            raise ApiError(409, "receiver_not_accepted",
                           "接收台尚未确认接收，不能提交交接",
                           details={"handover_id": hid, "state": ho["state"]})
        if ho["state"] == "canceling":
            raise ApiError(409, "handover_cancel_pending",
                           "取消请求正在与交接竞争，等待双方仲裁结果；可用 retry 收敛",
                           details={"handover_id": hid, "state": "canceling"})
        if ho["state"] == "accepted":
            with Context(self.conn).tx():
                self.conn.execute(
                    "UPDATE handovers SET state='committing', commit_op_id=?,"
                    " last_error=NULL, updated_at=? WHERE handover_id=? AND state='accepted'",
                    (body.get("op_id"), now(), hid))
        drive = self._drive_commit(hid)
        view = self.get_view(hid)
        if view["state"] == "committed":
            return 200, {"handover": view, "outcome": "committed", "drive": drive}
        if view["state"] == "canceled":
            return 200, {"handover": view, "outcome": "canceled", "drive": drive}
        return 202, {"handover": view, "outcome": "unknown", "drive": drive,
                     "note": "提交结果未知（可能确认丢失）；调用 retry 可幂等收敛，不猜结果"}

    def giver_cancel(self, hid, body):
        reason = body.get("reason")
        op_id = body.get("op_id")
        ho = self.get_row(hid)
        if ho["role"] != "giver":
            raise ApiError(409, "wrong_role", "只有交出台可以申请取消交接")
        if ho["state"] in TERMINAL_STATES:
            return 200, {"handover": self.get_view(hid), "replayed": True,
                         "outcome": ho["state"],
                         "note": "交接已终局；已完成的交接须另办一次才能交回"}
        if ho["state"] not in ("canceling",):
            with Context(self.conn).tx():
                cur = self.get_row(hid)
                if cur["state"] in TERMINAL_STATES:
                    return 200, {"handover": self.get_view(hid), "replayed": True,
                                 "outcome": cur["state"]}
                self.conn.execute(
                    "UPDATE handovers SET state='canceling', cancel_op_id=?,"
                    " cancel_reason=?, updated_at=? WHERE handover_id=?",
                    (op_id, reason, now(), hid))
        drive = self._drive_cancel(hid, reason=reason, cancel_op_id=op_id)
        view = self.get_view(hid)
        if view["state"] == "canceled":
            return 200, {"handover": view, "cancel_outcome": "canceled", "drive": drive,
                         "note": "取消成功，仍由交出台继续操作"}
        if view["state"] == "committed":
            return 200, {"handover": view, "cancel_outcome": "lost_commit", "drive": drive,
                         "note": "交接已在接收台提交终局，取消不能逆转；需交回请另办一次"}
        return 202, {"handover": view, "cancel_outcome": "unknown", "drive": drive,
                     "note": "取消消息结果未知；调用 retry 与交接竞争收敛到唯一终局"}

    def retry(self, hid, body=None):
        ho = self.get_row(hid)
        drove = []
        if ho["role"] == "giver":
            if ho["state"] == "requested":
                drove.append(self._drive_offer(hid))
            elif ho["state"] == "accepted":
                drove.append(self._drive_offer(hid))
            elif ho["state"] == "committing":
                drove.append(self._drive_commit(hid))
            elif ho["state"] == "canceling":
                drove.append(self._drive_cancel(hid))
            elif ho["state"] in TERMINAL_STATES:
                status = self._query_peer_status(ho)
                drove.append(status)
        else:
            if ho["state"] == "accepted":
                drove.append(self._send_accept_notice(ho))
            elif ho["state"] == "committed":
                manifest = json.loads(ho["manifest"])
                activation = self._activate_stations(manifest)
                with Context(self.conn).tx():
                    self.conn.execute(
                        "UPDATE handovers SET activation=?, updated_at=? WHERE handover_id=?",
                        (json.dumps(activation, ensure_ascii=False), now(), hid))
                drove.append({"activation": activation})
            # offered / canceled：等待接收台值班员确认或已终局，无协议可驱动
        return 200, {"handover": self.get_view(hid), "drove": drove}

    def _query_peer_status(self, ho):
        url = f"{ho['receiver_url'].rstrip('/')}/handovers/peer/status/{ho['handover_id']}"
        try:
            with urllib.request.urlopen(url, timeout=self.service.http_timeout) as resp:
                parsed = json.loads(resp.read().decode() or "{}")
            ok, http = True, resp.status
        except urllib.error.HTTPError as exc:
            ok, http, parsed = False, exc.code, {}
        except Exception as exc:
            return {"ok": False, "error": f"{type(exc).__name__}: {exc}"}
        with Context(self.conn).tx():
            if ok and isinstance(parsed, dict):
                pstate = parsed.get("state")
                if pstate == "committed":
                    self._finalize_giver_committed_locked(ho["handover_id"])
                elif pstate == "canceled":
                    self._finalize_giver_canceled_locked(ho["handover_id"])
        return {"ok": ok, "http": http, "peer_state": parsed.get("state") if isinstance(parsed, dict) else None}

    # ---------- 接收台：值班员确认 ----------

    def receiver_accept(self, hid, body):
        ho = self.get_row(hid)
        if ho["role"] != "receiver":
            raise ApiError(409, "wrong_role", "只有接收台可以确认接收")
        drill = self.service.power.active_round(ho["cradle_id"])
        if drill is not None:
            raise ApiError(
                409, "power_drill_active",
                "接收台正在进行备用供电演练，演练结清结束前不能确认交接",
                details={"handover_id": hid, "round_id": drill["round_id"]})
        notified = None
        if ho["state"] == "offered":
            with Context(self.conn).tx():
                self.conn.execute(
                    "UPDATE handovers SET state='accepted', updated_at=?"
                    " WHERE handover_id=? AND state='offered'", (now(), hid))
            ho = self.get_row(hid)
        if ho["state"] == "accepted":
            notified = self._send_accept_notice(ho)
        return 200, {"handover": self.get_view(hid), "notify": notified,
                     "note": "接收台已确认接收；交出台随后可提交交接"}

    # ---------- 接收台：协议入口 ----------

    def _validate_envelope(self, body, kind):
        if not isinstance(body, dict):
            raise ApiError(400, "invalid_body", "协议体必须是 JSON 对象")
        hid = require_str(body.get("handover_id"), "handover_id")
        epoch = require_int(body.get("epoch"), "epoch")
        if body.get("kind") != kind:
            raise ApiError(400, "protocol_kind_mismatch",
                           f"期望协议消息 {kind}", details={"got": body.get("kind")})
        return hid, epoch

    def peer_offer(self, body):
        hid, epoch = self._validate_envelope(body, "offer")
        manifest = body.get("manifest")
        if not isinstance(manifest, dict):
            raise ApiError(400, "invalid_manifest", "offer 缺少 manifest")
        if manifest_hash(manifest) != body.get("manifest_hash"):
            raise ApiError(409, "manifest_hash_mismatch", "交接清单哈希不一致")
        giver = body.get("giver") or {}
        receiver = body.get("receiver") or {}
        ts = now()
        with Context(self.conn).tx():
            ho = handover_by_id(self.conn, hid)
            if ho is None:
                self.conn.execute(
                    "INSERT INTO handovers(handover_id,cradle_id,op_id,role,giver_desk_id,"
                    "giver_name,giver_url,receiver_desk_id,receiver_name,receiver_url,"
                    "epoch,state,manifest,manifest_hash,created_at,updated_at)"
                    " VALUES (?,?,NULL,'receiver',?,?,?,?,?,?,?,'offered',?,?,?,?)",
                    (hid, manifest.get("cradle_id") or DEFAULT_CRADLE,
                     giver.get("desk_id") or "DESK-UNKNOWN", giver.get("name"), giver.get("url"),
                     self.desk_id, receiver.get("name") or self.desk_name, self.desk_url(),
                     epoch, json.dumps(manifest, ensure_ascii=False, sort_keys=True),
                     body.get("manifest_hash"), ts, ts),
                )
                state = "offered"
            else:
                if ho["manifest_hash"] != body.get("manifest_hash"):
                    raise ApiError(409, "handover_conflict",
                                   "同一交接号携带了不同清单", details={"handover_id": hid})
                state = ho["state"]
        self._log_msg(body.get("msg_id") or f"{hid}:offer", hid, "offer", "in", body,
                      {"state": state})
        return {"handover_id": hid, "role": "receiver", "state": state, "epoch": epoch,
                "manifest_hash": body.get("manifest_hash")}

    def peer_accepted(self, body):
        hid, epoch = self._validate_envelope(body, "accept_notice")
        with Context(self.conn).tx():
            ho = handover_by_id(self.conn, hid)
            if ho is None or ho["role"] != "giver":
                raise ApiError(404, "unknown_handover", f"交出台没有交接单 {hid}")
            if ho["state"] == "requested":
                self.conn.execute(
                    "UPDATE handovers SET state='accepted', updated_at=? WHERE handover_id=?",
                    (now(), hid))
            state = handover_by_id(self.conn, hid)["state"]
        self._log_msg(body.get("msg_id") or f"{hid}:accept-notice", hid,
                      "accept_notice", "in", body, {"state": state})
        return {"handover_id": hid, "role": "giver", "state": state, "epoch": epoch}

    def peer_commit(self, body):
        hid, epoch = self._validate_envelope(body, "commit")
        manifest = body.get("manifest")
        if not isinstance(manifest, dict) or manifest_hash(manifest) != body.get("manifest_hash"):
            raise ApiError(409, "manifest_hash_mismatch", "提交清单缺失或哈希不一致")
        activation = None
        with Context(self.conn).tx():
            ho = handover_by_id(self.conn, hid)
            if ho is None:
                raise ApiError(409, "handover_not_offered",
                               "尚未收到该交接的要约，不能提交", details={"handover_id": hid})
            if ho["manifest_hash"] != body.get("manifest_hash"):
                raise ApiError(409, "handover_conflict", "同一交接号携带了不同清单")
            if ho["state"] == "committed":
                state = "committed"  # 幂等重放：重复提交不重复安装
            elif ho["state"] == "canceled":
                state = "canceled"  # 取消已先终局：提交失败，不安装
            elif ho["state"] != "accepted":
                raise ApiError(409, "receiver_not_accepted",
                               "接收台值班员尚未确认接收，不能提交",
                               details={"handover_id": hid, "state": ho["state"]})
            else:
                cid = manifest.get("cradle_id") or DEFAULT_CRADLE
                drill = self.service.power.active_round(cid)
                if drill is not None:
                    raise ApiError(
                        409, "power_drill_active",
                        "接收台正在进行备用供电演练，演练结束前不能提交交接 cutover",
                        details={"handover_id": hid, "round_id": drill["round_id"]})
                self._install_manifest(manifest, hid, epoch)
                self.conn.execute(
                    "UPDATE handovers SET state='committed', last_error=NULL, updated_at=? "
                    "WHERE handover_id=?", (now(), hid))
                state = "committed"
        if state == "committed":
            # 控制权已确定并落库；站端切换是“让各站按结果工作”的收尾，失败可重试。
            stored = handover_by_id(self.conn, hid)
            if stored["activation"] is None:
                activation = self._activate_stations(manifest)
                with Context(self.conn).tx():
                    self.conn.execute(
                        "UPDATE handovers SET activation=?, updated_at=? WHERE handover_id=?",
                        (json.dumps(activation, ensure_ascii=False), now(), hid))
        self._log_msg(body.get("msg_id") or f"{hid}:commit", hid, "commit", "in", body,
                      {"state": state})
        ho = handover_by_id(self.conn, hid)
        return {"handover_id": hid, "role": "receiver", "state": state, "epoch": epoch,
                "commit_accepted": state == "committed",
                "activation": json.loads(ho["activation"]) if ho["activation"] else activation,
                "handover": self.view(ho)}

    def peer_cancel(self, body):
        hid, epoch = self._validate_envelope(body, "cancel")
        manifest = body.get("manifest") if isinstance(body.get("manifest"), dict) else None
        ts = now()
        with Context(self.conn).tx():
            ho = handover_by_id(self.conn, hid)
            if ho is None:
                # 取消可能比要约先到（消息乱序）：落一张取消墓碑，收敛到同一终局。
                giver = body.get("giver") or {}
                self.conn.execute(
                    "INSERT INTO handovers(handover_id,cradle_id,op_id,role,giver_desk_id,"
                    "giver_name,giver_url,receiver_desk_id,receiver_name,receiver_url,"
                    "epoch,state,cancel_op_id,cancel_reason,manifest,manifest_hash,"
                    "created_at,updated_at)"
                    " VALUES (?,?,NULL,'receiver',?,?,?,?,?,?,?,'canceled',?,?,?,?,?,?)",
                    (hid, (manifest or {}).get("cradle_id") or DEFAULT_CRADLE,
                     giver.get("desk_id") or "DESK-UNKNOWN", giver.get("name"), giver.get("url"),
                     self.desk_id, self.desk_name, self.desk_url(), epoch,
                     body.get("cancel_op_id"), body.get("reason"),
                     json.dumps(manifest or {}, ensure_ascii=False, sort_keys=True),
                     body.get("manifest_hash") or (manifest_hash(manifest) if manifest else ""),
                     ts, ts),
                )
                state = "canceled"
            elif ho["state"] == "committed":
                state = "committed"  # 竞争失败：交接已终局，取消不能逆转
            else:
                self.conn.execute(
                    "UPDATE handovers SET state='canceled', cancel_op_id=COALESCE(?, cancel_op_id),"
                    " cancel_reason=COALESCE(?, cancel_reason), updated_at=? WHERE handover_id=?",
                    (body.get("cancel_op_id"), body.get("reason"), ts, hid))
                state = "canceled"
        self._log_msg(body.get("msg_id") or f"{hid}:cancel", hid, "cancel", "in", body,
                      {"state": state})
        return {"handover_id": hid, "role": "receiver", "state": state, "epoch": epoch,
                "cancel_accepted": state == "canceled"}

    def peer_status(self, hid):
        ho = self.get_row(hid)
        return {"handover_id": hid, "role": ho["role"], "state": ho["state"],
                "epoch": ho["epoch"], "manifest_hash": ho["manifest_hash"],
                "updated_at": ho["updated_at"]}
