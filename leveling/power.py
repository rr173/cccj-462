"""备用供电演练的调度台控制器。

与 :class:`~leveling.handover.HandoverController` 同样的组织方式：持有调度台
服务与同一个 SQLite 连接，所有状态变更在调用方事务内完成；HTTP 路由由
``DispatchService`` 转发到这里。

接口前缀 ``/power-drill``（``/power`` 为同义别名）：

- ``POST /power-drill/start``   普通许可与调姿单全部结清后开一轮，登记总电量
- ``GET  /power-drill``         当前进行中轮次的四桶核算与待结算清单
- ``GET  /power-drill/rounds`` / ``GET /power-drill/rounds/{id}``
- ``POST /power-drill/grants`` 给某站追加/拨出一笔电量（拨出即占）
- ``POST /power-drill/returns`` 要求某站交还未用电量（确认入库才释放）
- ``POST /power-drill/end``    全部结清后结束本轮，恢复原接口用法
- ``POST /power-drill/retry``  重投演练消息并催促站端补报、推进作业
"""

import hashlib
import json
import urllib.error
import urllib.request

from .dispatch_store import (
    OCCUPYING_JOB_STATUSES,
    enqueue_message,
    job_by_id,
    now,
    occupying_job,
)
from .errors import ApiError
from .handover import wire_op_id
from .handover_store import occupying_jobs_for_cradle, open_licenses_for_cradle
from .model import require_int, require_str
from .power_store import (
    compute_accounting,
    forward_energy_cost,
    init_dispatch_power_schema,
)
from .store import Context


def _digest(text):
    return hashlib.sha256(text.encode("utf-8")).hexdigest()[:12]


POWER_MESSAGE_KINDS = (
    "power_round_begin", "power_grant", "power_return", "power_round_end",
)


class PowerDrillController:
    def __init__(self, service):
        self.service = service
        self.conn = service.conn
        init_dispatch_power_schema(self.conn)

    # ---------- 路由 ----------

    def route(self, method, parts, body):
        rest = parts[1:] if parts and parts[0] in ("power-drill", "power") else parts
        if not rest:
            if method == "GET":
                return 200, {"drill": self.current_summary(),
                             "rounds": [self.round_brief(r) for r in
                                         self.conn.execute(
                                             "SELECT * FROM power_rounds ORDER BY started_at DESC")]}
            if method == "POST":
                return self.start_round(body)
            raise ApiError(404, "not_found", "无此接口")
        head = rest[0]
        if head == "start" and len(rest) == 1 and method == "POST":
            return self.start_round(body)
        if head == "grants" and len(rest) == 1 and method == "POST":
            return self.create_grant(body)
        if head == "returns" and len(rest) == 1 and method == "POST":
            return self.create_return(body)
        if head == "end" and len(rest) == 1 and method == "POST":
            return self.end_round(body)
        if head == "retry" and len(rest) == 1 and method == "POST":
            return self.retry(body)
        if head == "rounds" and len(rest) == 1 and method == "GET":
            rows = self.conn.execute(
                "SELECT * FROM power_rounds ORDER BY started_at DESC").fetchall()
            return 200, {"rounds": [self.round_view(r) for r in rows]}
        if head == "rounds" and len(rest) == 2 and method == "GET":
            return 200, {"drill": self.round_view(self._round(rest[1]))}
        if head == "rounds" and len(rest) == 3 and rest[2] == "retry" and method == "POST":
            body = dict(body or {})
            body["round_id"] = rest[1]
            return self.retry(body)
        raise ApiError(404, "not_found", f"无此演练接口：{'/'.join(parts)}")

    # ---------- 轮次解析 ----------

    def _round(self, round_id):
        row = self.conn.execute(
            "SELECT * FROM power_rounds WHERE round_id=?", (round_id,)).fetchone()
        if row is None:
            raise ApiError(404, "unknown_power_round", f"演练轮次 {round_id} 不存在")
        return row

    def active_round(self, cradle_id="default"):
        return self.conn.execute(
            "SELECT * FROM power_rounds WHERE cradle_id=? AND status='active'"
            " ORDER BY started_at DESC LIMIT 1", (cradle_id,)).fetchone()

    def _resolve_active(self, body, cradle_id="default"):
        rid = body.get("round_id") if isinstance(body, dict) else None
        if rid:
            row = self._round(require_str(rid, "round_id"))
            if row["status"] != "active":
                raise ApiError(409, "power_round_ended",
                               f"演练轮次 {row['round_id']} 已结束，不能再拨款/交还",
                               details={"round_id": row["round_id"], "status": row["status"]})
            return row
        row = self.active_round(cradle_id)
        if row is None:
            raise ApiError(409, "no_active_drill",
                           "当前托台没有进行中的备用供电演练，请先 POST /power-drill/start",
                           details={"cradle_id": cradle_id})
        return row

    def current_summary(self, cradle_id="default"):
        row = self.active_round(cradle_id)
        return self.round_view(row) if row is not None else None

    def station_brief(self, station):
        """供 /supports/{code} 与 /state 使用的本站当前轮电量摘要。"""
        eq = self.conn.execute("SELECT cradle_id FROM equipment WHERE code=?", (station,)).fetchone()
        cid = eq["cradle_id"] if eq is not None else "default"
        row = self.active_round(cid)
        if row is None:
            return None
        acc = compute_accounting(self.conn, row)
        consumed = self.conn.execute(
            "SELECT COALESCE(SUM(cost),0) AS s FROM power_energy_charges"
            " WHERE round_id=? AND station=? AND source='normal'",
            (row["round_id"], station)).fetchone()["s"]
        return {
            "round_id": row["round_id"],
            "granted": sum(g["amount"] for g in self.conn.execute(
                "SELECT amount FROM power_grants WHERE round_id=? AND station=?",
                (row["round_id"], station)).fetchall()),
            "returned_confirmed": sum(r["accepted_amount"] or 0 for r in self.conn.execute(
                "SELECT accepted_amount FROM power_returns WHERE round_id=? AND station=?"
                " AND status='accepted'", (row["round_id"], station)).fetchall()),
            "consumed_confirmed": int(consumed),
            "held": acc["station_held"].get(station, 0),
            "allocatable_round": acc["allocatable"],
        }

    # ---------- 视图 ----------

    def _message_info(self, wire_op):
        m = self.conn.execute(
            "SELECT status, attempts, last_http, last_error FROM messages WHERE op_id=?",
            (wire_op,)).fetchone()
        return dict(m) if m is not None else None

    def grant_view(self, row):
        return {
            "grant_id": row["grant_id"], "round_id": row["round_id"], "station": row["station"],
            "op_id": row["op_id"], "wire_op_id": row["wire_op_id"], "amount": row["amount"],
            "message_id": row["message_id"], "created_at": row["created_at"],
            "message": self._message_info(row["wire_op_id"]),
        }

    def return_view(self, row):
        return {
            "return_id": row["return_id"], "round_id": row["round_id"], "station": row["station"],
            "op_id": row["op_id"], "wire_op_id": row["wire_op_id"],
            "requested_amount": row["requested_amount"],
            "accepted_amount": row["accepted_amount"],
            "status": row["status"], "ack_event_id": row["ack_event_id"],
            "created_at": row["created_at"], "accepted_at": row["accepted_at"],
            "message": self._message_info(row["wire_op_id"]),
        }

    def round_brief(self, row):
        return {
            "round_id": row["round_id"], "op_id": row["op_id"], "cradle_id": row["cradle_id"],
            "epoch": row["epoch"], "total": row["total"], "status": row["status"],
            "started_at": row["started_at"], "ended_at": row["ended_at"],
            "end_op_id": row["end_op_id"],
        }

    def round_view(self, row):
        if row is None:
            return None
        rid = row["round_id"]
        acc = compute_accounting(self.conn, row)
        grants = [self.grant_view(g) for g in self.conn.execute(
            "SELECT * FROM power_grants WHERE round_id=? ORDER BY created_at, rowid", (rid,)).fetchall()]
        returns = [self.return_view(r) for r in self.conn.execute(
            "SELECT * FROM power_returns WHERE round_id=? ORDER BY created_at, rowid", (rid,)).fetchall()]
        job_views = []
        for res in self.conn.execute(
                "SELECT * FROM power_job_reserves WHERE round_id=? ORDER BY created_at, job_id",
                (rid,)).fetchall():
            job = job_by_id(self.conn, res["job_id"])
            consumed = self.conn.execute(
                "SELECT COALESCE(SUM(cost),0) AS s FROM power_energy_charges"
                " WHERE round_id=? AND source='adjustment' AND job_id=?",
                (rid, res["job_id"])).fetchone()["s"]
            job_views.append({
                "job_id": res["job_id"],
                "job_status": job["status"] if job is not None else "unknown",
                "supports": json.loads(job["supports"]) if job is not None else [],
                "forward_cost": res["forward_cost"],
                "reserved": res["required"],
                "consumed": int(consumed),
                "remaining_hold": int(res["required"]) - int(consumed)
                if res["released_at"] is None else 0,
                "released": res["released_at"] is not None,
                "released_at": res["released_at"],
            })
        codes = sorted({g["station"] for g in grants} | {r["station"] for r in returns})
        stations = []
        for code in codes:
            gsum = sum(g["amount"] for g in grants if g["station"] == code)
            rsum = sum(r["accepted_amount"] or 0 for r in returns
                       if r["station"] == code and r["status"] == "accepted")
            cnormal = self.conn.execute(
                "SELECT COALESCE(SUM(cost),0) AS s FROM power_energy_charges"
                " WHERE round_id=? AND station=? AND source='normal'",
                (rid, code)).fetchone()["s"]
            stations.append({
                "station": code,
                "granted": gsum,
                "returned_confirmed": rsum,
                "consumed_confirmed": int(cnormal),
                "held": acc["station_held"].get(code, 0),
                "grants": [g for g in grants if g["station"] == code],
                "returns": [r for r in returns if r["station"] == code],
            })
        pending_grants = [g for g in grants
                          if (g["message"] or {}).get("status") not in
                          ("delivered", "delivered_stale")]
        pending_returns = [r for r in returns if r["status"] == "pending"]
        pending_jobs = [j for j in job_views if j["job_status"] in OCCUPYING_JOB_STATUSES]
        return {
            **self.round_brief(row),
            "accounting": acc,
            "grants": grants,
            "returns": returns,
            "stations": stations,
            "jobs": job_views,
            "pending": {
                "grants": pending_grants,
                "returns": pending_returns,
                "jobs": pending_jobs,
                "summary": {
                    "pending_grants": len(pending_grants),
                    "pending_returns": len(pending_returns),
                    "open_jobs": len(pending_jobs),
                },
            },
        }

    # ---------- 开轮 ----------

    def start_round(self, body):
        op_id = require_str(body.get("op_id"), "op_id")
        total = require_int(body.get("total"), "total")
        if total <= 0:
            raise ApiError(400, "invalid_total", "演练总电量必须是正整数")
        cid = body.get("cradle_id") or "default"
        desk_id = self.service.handovers.desk_id

        def do():
            with Context(self.conn).tx():
                cradle = self.service.handovers.require_control(cid, "start_power_drill")
                if self.active_round(cid) is not None:
                    raise ApiError(409, "power_drill_active",
                                   "该托台已有一轮进行中的备用供电演练，结束后才能再开新一轮",
                                   details={"cradle_id": cid,
                                            "round_id": self.active_round(cid)["round_id"]})
                open_lic = open_licenses_for_cradle(self.conn, cid)
                open_jobs = occupying_jobs_for_cradle(self.conn, cid)
                if open_lic or open_jobs:
                    raise ApiError(
                        409, "drill_not_settled",
                        "开启演练前，普通许可与调姿单必须全部结清（无未结束许可、无在途/失败作业）",
                        details={"cradle_id": cid,
                                 "open_licenses": [dict(r) for r in open_lic],
                                 "open_adjustments": [dict(r) for r in open_jobs]})
                rid = "PD-" + _digest(f"{desk_id}|{cid}|{op_id}")
                ts = now()
                self.conn.execute(
                    "INSERT INTO power_rounds(round_id, op_id, cradle_id, epoch, total,"
                    " status, started_at) VALUES (?,?,?,?,?,'active',?)",
                    (rid, op_id, cid, cradle["epoch"], total, ts))
                messages = []
                for eq in self.conn.execute(
                        "SELECT code FROM equipment WHERE cradle_id=? ORDER BY code", (cid,)):
                    code = eq["code"]
                    wire = wire_op_id(cradle["epoch"], "power-begin", f"{rid}:{code}")
                    payload = {
                        "op_id": wire, "kind": "power_round_begin", "round_id": rid,
                        "total": total, "epoch": cradle["epoch"], "cradle_id": cid,
                        "controller_desk_id": desk_id,
                    }
                    mid, _seq = enqueue_message(
                        self.conn, code, "power_round_begin", op_id, wire, None, payload)
                    messages.append({"message_id": mid, "station": code})
                row = self._round(rid)
                return "done", {"round_id": rid, "round": self.round_view(row),
                                "messages": messages}

        _status, entry = self.service.ops.record(op_id, "power_drill_start", body, do)
        for m in entry["result"].get("messages", []):
            self._deliver(m["message_id"], m["station"])
        return 200, dict(entry, drill=self.current_summary(cid))

    # ---------- 拨款 ----------

    def create_grant(self, body):
        op_id = require_str(body.get("op_id"), "op_id")
        station = require_str(body.get("station"), "station")
        amount = require_int(body.get("amount"), "amount")
        if amount <= 0:
            raise ApiError(400, "invalid_amount", "拨款电量必须是正整数")
        cid = body.get("cradle_id") or "default"
        desk_id = self.service.handovers.desk_id

        def do():
            with Context(self.conn).tx():
                round_row = self._resolve_active(body, cid)
                rid = round_row["round_id"]
                eq = self.conn.execute(
                    "SELECT * FROM equipment WHERE code=?", (station,)).fetchone()
                if eq is None:
                    raise ApiError(404, "unknown_support", f"支点 {station} 尚未登记")
                self.service.handovers.require_control(eq["cradle_id"], "power_grant")
                acc = compute_accounting(self.conn, round_row)
                if amount > acc["allocatable"]:
                    raise ApiError(
                        409, "power_insufficient",
                        f"本轮可立即分配电量只有 {acc['allocatable']}，"
                        f"无法给 {station} 拨款 {amount}（拨出/作业预留/在站占用均已锁定）",
                        details={"round_id": rid, "station": station, "requested": amount,
                                 "allocatable": acc["allocatable"],
                                 "accounting": acc})
                gid = "PG-" + _digest(f"{rid}|{station}|{op_id}")
                wire = wire_op_id(round_row["epoch"], "power-grant", op_id)
                ts = now()
                self.conn.execute(
                    "INSERT INTO power_grants(grant_id, round_id, station, op_id, wire_op_id,"
                    " amount, created_at) VALUES (?,?,?,?,?,?,?)",
                    (gid, rid, station, op_id, wire, amount, ts))
                payload = {
                    "op_id": wire, "kind": "power_grant", "round_id": rid,
                    "station": station, "amount": amount, "total": round_row["total"],
                    "epoch": round_row["epoch"], "cradle_id": round_row["cradle_id"],
                    "controller_desk_id": desk_id,
                }
                mid, _seq = enqueue_message(
                    self.conn, station, "power_grant", op_id, wire, None, payload)
                self.conn.execute("UPDATE power_grants SET message_id=? WHERE grant_id=?",
                                  (mid, gid))
                row = self.conn.execute(
                    "SELECT * FROM power_grants WHERE grant_id=?", (gid,)).fetchone()
                return "done", {"grant": self.grant_view(row), "round_id": rid,
                                "message_id": mid, "station": station}

        _status, entry = self.service.ops.record(op_id, "power_grant", body, do)
        result = entry["result"]
        self._deliver(result.get("message_id"), result.get("station"))
        return 200, dict(entry, drill=self.round_view(self._round(result["round_id"])))

    # ---------- 交还 ----------

    def create_return(self, body):
        op_id = require_str(body.get("op_id"), "op_id")
        station = require_str(body.get("station"), "station")
        amount = body.get("amount")
        if amount is not None:
            amount = require_int(amount, "amount")
            if amount <= 0:
                raise ApiError(400, "invalid_amount", "交还电量必须是正整数；省略表示交还全部未用")
        cid = body.get("cradle_id") or "default"
        desk_id = self.service.handovers.desk_id

        def do():
            with Context(self.conn).tx():
                round_row = self._resolve_active(body, cid)
                rid = round_row["round_id"]
                eq = self.conn.execute(
                    "SELECT * FROM equipment WHERE code=?", (station,)).fetchone()
                if eq is None:
                    raise ApiError(404, "unknown_support", f"支点 {station} 尚未登记")
                self.service.handovers.require_control(eq["cradle_id"], "power_return")
                ret_id = "PR-" + _digest(f"{rid}|{station}|{op_id}")
                wire = wire_op_id(round_row["epoch"], "power-return", op_id)
                ts = now()
                self.conn.execute(
                    "INSERT INTO power_returns(return_id, round_id, station, op_id, wire_op_id,"
                    " requested_amount, status, created_at) VALUES (?,?,?,?,?,?, 'pending',?)",
                    (ret_id, rid, station, op_id, wire, amount, ts))
                payload = {
                    "op_id": wire, "kind": "power_return", "round_id": rid,
                    "station": station, "amount": amount,
                    "return_op_id": op_id,
                    "epoch": round_row["epoch"], "cradle_id": round_row["cradle_id"],
                    "controller_desk_id": desk_id,
                }
                mid, _seq = enqueue_message(
                    self.conn, station, "power_return", op_id, wire, None, payload)
                self.conn.execute("UPDATE power_returns SET message_id=? WHERE return_id=?",
                                  (mid, ret_id))
                row = self.conn.execute(
                    "SELECT * FROM power_returns WHERE return_id=?", (ret_id,)).fetchone()
                return "pending", {"return": self.return_view(row), "round_id": rid,
                                   "message_id": mid, "station": station,
                                   "note": "交还以站端受理时实际未用电量为准；"
                                           "return_ack 持久入库前电量仍占在该站"}

        _status, entry = self.service.ops.record(op_id, "power_return", body, do)
        result = entry["result"]
        self._deliver(result.get("message_id"), result.get("station"))
        return 202, dict(entry, drill=self.round_view(self._round(result["round_id"])))

    # ---------- 结束 ----------

    def end_round(self, body):
        op_id = require_str(body.get("op_id"), "op_id")
        cid = body.get("cradle_id") or "default"
        desk_id = self.service.handovers.desk_id

        def do():
            with Context(self.conn).tx():
                round_row = self._resolve_active(body, cid)
                rid = round_row["round_id"]
                self.service.handovers.require_control(round_row["cradle_id"], "end_power_drill")
                if round_row["status"] == "ended":
                    return "done", {"round_id": rid, "already_ended": True, "messages": []}
                open_lic = open_licenses_for_cradle(self.conn, round_row["cradle_id"])
                open_jobs = occupying_jobs_for_cradle(self.conn, round_row["cradle_id"])
                pending_returns = self.conn.execute(
                    "SELECT * FROM power_returns WHERE round_id=? AND status='pending'",
                    (rid,)).fetchall()
                acc = compute_accounting(self.conn, round_row)
                problems = []
                if open_lic:
                    problems.append({"kind": "open_licenses",
                                     "open_licenses": [dict(r) for r in open_lic]})
                if open_jobs:
                    problems.append({"kind": "open_adjustments",
                                     "open_adjustments": [dict(r) for r in open_jobs]})
                if pending_returns:
                    problems.append({"kind": "pending_returns",
                                     "returns": [self.return_view(r) for r in pending_returns]})
                if acc["occupied_at_stations"] != 0:
                    problems.append({"kind": "station_energy_unsettled",
                                     "station_held": acc["station_held"],
                                     "note": "尚有拨款未确认交还，或站端实耗回报未到"})
                if problems:
                    raise ApiError(
                        409, "drill_not_settled",
                        "普通许可、调姿、站端电量与交还确认全部结清后才能结束演练",
                        details={"round_id": rid, "problems": problems, "accounting": acc})
                ts = now()
                self.conn.execute(
                    "UPDATE power_rounds SET status='ended', end_op_id=?, ended_at=? "
                    "WHERE round_id=?", (op_id, ts, rid))
                messages = []
                for eq in self.conn.execute(
                        "SELECT code FROM equipment WHERE cradle_id=? ORDER BY code",
                        (round_row["cradle_id"],)):
                    code = eq["code"]
                    wire = wire_op_id(round_row["epoch"], "power-end", f"{rid}:{code}")
                    payload = {
                        "op_id": wire, "kind": "power_round_end", "round_id": rid,
                        "epoch": round_row["epoch"], "cradle_id": round_row["cradle_id"],
                        "controller_desk_id": desk_id,
                    }
                    mid, _seq = enqueue_message(
                        self.conn, code, "power_round_end", op_id, wire, None, payload)
                    messages.append({"message_id": mid, "station": code})
                return "done", {"round_id": rid, "messages": messages}

        _status, entry = self.service.ops.record(op_id, "power_drill_end", body, do)
        for m in entry["result"].get("messages", []):
            self._deliver(m["message_id"], m["station"])
        row = self._round(entry["result"]["round_id"])
        return 200, dict(entry, drill=self.round_view(row))

    # ---------- 重试 / 收敛 ----------

    def retry(self, body=None):
        body = body or {}
        rid = body.get("round_id")
        if rid:
            row = self._round(rid)
        else:
            row = self.active_round(body.get("cradle_id") or "default")
            if row is None:
                raise ApiError(409, "no_active_drill", "没有进行中的演练轮次可重试")
        rid = row["round_id"]
        redelivered = []
        for m in self.conn.execute(
                "SELECT id, station, op_id, kind, payload, status FROM messages"
                " WHERE kind IN ('power_round_begin','power_grant','power_return',"
                " 'power_round_end') AND status IN ('queued','inflight','failed')"
                " ORDER BY id").fetchall():
            try:
                payload = json.loads(m["payload"])
            except ValueError:
                continue
            if payload.get("round_id") != rid:
                continue
            ok = self.service._deliver_message(m["id"], m["station"])
            redelivered.append({"message_id": m["id"], "station": m["station"],
                                "kind": m["kind"], "op_id": m["op_id"], "delivered": ok})
        synced = []
        codes = [r["station"] for r in self.conn.execute(
            "SELECT DISTINCT station FROM power_grants WHERE round_id=? "
            "UNION SELECT DISTINCT station FROM power_returns WHERE round_id=?", (rid, rid))]
        for code in codes:
            synced.append({"station": code, "sync": self._post_station_sync(code)})
        adj = None
        job = occupying_job(self.conn)
        if job is not None:
            adj = self.service._pump_adjustment(job["job_id"])
        return 200, {"round_id": rid, "redelivered": redelivered, "synced": synced,
                     "adjustment": adj, "drill": self.round_view(self._round(rid))}

    def _post_station_sync(self, station):
        url = self.service._station_url(station)
        if not url:
            return {"ok": False, "error": "station_url_missing"}
        data = json.dumps({}, ensure_ascii=False).encode()
        req = urllib.request.Request(url.rstrip("/") + "/station/sync", data=data,
                                     method="POST",
                                     headers={"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=self.service.http_timeout) as resp:
                resp.read()
            return {"ok": True, "http": 200}
        except urllib.error.HTTPError as exc:
            return {"ok": False, "http": exc.code}
        except Exception as exc:  # 站断线：留给下一次重试
            return {"ok": False, "error": f"{type(exc).__name__}: {exc}"}

    def _deliver(self, message_id, station):
        if not message_id:
            return
        try:
            self.service._deliver_message(message_id, station)
        except Exception:
            pass

    # ---------- 供调度台状态机调用的钩子 ----------

    def reserve_job_for_adjustment(self, cradle_id, job_id, actions):
        """调姿开工前的电量闸门：只可动用本轮尚可分配余额，不碰各站普通额度。

        预留量 = 正向方案总耗 F + 已执行动作逆序回退的最坏总耗 F = 2F：
        任意时刻中止，结清在途动作后，已确认前进动作的逆序回退总耗不超过 F，
        加上已执行前进本身的耗量，分支峰值不超过 2F。
        """
        round_row = self.active_round(cradle_id)
        if round_row is None:
            return None  # 未开演练：保持原有接口行为，不做电量约束
        rid = round_row["round_id"]
        forward_cost = forward_energy_cost(actions)
        required = forward_cost * 2
        acc = compute_accounting(self.conn, round_row)
        if required > acc["allocatable"]:
            return {"ok": False, "round_id": rid, "forward_cost": forward_cost,
                    "required": required, "allocatable": acc["allocatable"],
                    "accounting": acc}
        self.conn.execute(
            "INSERT INTO power_job_reserves(job_id, round_id, forward_cost, required,"
            " created_at) VALUES (?,?,?,?,?)",
            (job_id, rid, forward_cost, required, now()))
        return {"ok": True, "round_id": rid, "forward_cost": forward_cost,
                "required": required}

    def release_job_reserve(self, job):
        """作业终局（完工或确认复位）后释放预留余量；实耗已在 charges 里记本轮。"""
        self.conn.execute(
            "UPDATE power_job_reserves SET released_at=? WHERE job_id=?"
            " AND released_at IS NULL", (now(), job["job_id"]))

    def charge_normal_event(self, station, ev):
        """普通升降回报入账时扣费；调用方已保证该 event_id 是首次入档。"""
        rid = ev.get("round_id")
        if not isinstance(rid, str) or not rid:
            return None
        event_id = ev.get("event_id")
        from_h, to_h = ev.get("from_h"), ev.get("to_h")
        if not isinstance(event_id, int) or isinstance(event_id, bool):
            return None
        if not isinstance(from_h, int) or isinstance(from_h, bool) \
                or not isinstance(to_h, int) or isinstance(to_h, bool):
            return None
        cost = abs(to_h - from_h)
        return self._insert_charge(rid, station, event_id, "normal", cost, from_h, to_h)

    def charge_adjustment_step(self, job, step, event_id):
        """调姿动作持久确认后，从该作业的本轮预留里扣费（同一事件只扣一次）。"""
        res = self.conn.execute(
            "SELECT * FROM power_job_reserves WHERE job_id=?", (job["job_id"],)).fetchone()
        if res is None:
            return None
        cost = abs(int(step["delta"]))
        return self._insert_charge(res["round_id"], step["support"], int(event_id),
                                   "adjustment", cost, step["from_h"], step["to_h"],
                                   job_id=job["job_id"])

    def _insert_charge(self, rid, station, event_id, source, cost, from_h, to_h, job_id=None):
        cur = self.conn.execute(
            "INSERT OR IGNORE INTO power_energy_charges(round_id, station, event_id,"
            " source, job_id, cost, from_h, to_h, created_at)"
            " VALUES (?,?,?,?,?,?,?,?,?)",
            (rid, station, event_id, source, job_id, cost, from_h, to_h, now()))
        return {"round_id": rid, "station": station, "event_id": event_id,
                "source": source, "cost": cost, "charged": cur.rowcount == 1}

    def apply_return_ack(self, station, ev):
        """站端 power_return_ack 回报：把交还单从 pending 收敛为 accepted。"""
        event_id = int(ev["event_id"])
        returned = ev.get("returned_amount")
        if not isinstance(returned, int) or isinstance(returned, bool):
            return {"event_id": event_id, "action": "power_return_ack",
                    "status": "malformed"}
        ret = None
        wire = ev.get("wire_op_id")
        if isinstance(wire, str) and wire:
            ret = self.conn.execute(
                "SELECT * FROM power_returns WHERE wire_op_id=?", (wire,)).fetchone()
        if ret is None and ev.get("return_op_id"):
            ret = self.conn.execute(
                "SELECT * FROM power_returns WHERE op_id=?",
                (str(ev["return_op_id"]),)).fetchone()
        if ret is None and isinstance(ev.get("round_id"), str):
            ret = self.conn.execute(
                "SELECT * FROM power_returns WHERE round_id=? AND station=? AND status='pending'"
                " ORDER BY created_at DESC LIMIT 1",
                (ev["round_id"], station)).fetchone()
        if ret is None:
            return {"event_id": event_id, "action": "power_return_ack",
                    "status": "unknown_power_return", "round_id": ev.get("round_id")}
        if ret["status"] == "accepted":
            return {"event_id": event_id, "action": "power_return_ack",
                    "status": "duplicate", "return_id": ret["return_id"]}
        self.conn.execute(
            "UPDATE power_returns SET status='accepted', accepted_amount=?, ack_event_id=?,"
            " accepted_at=? WHERE return_id=? AND status='pending'",
            (returned, event_id, now(), ret["return_id"]))
        self.service._finish_op(ret["op_id"], "accepted", {
            "return_id": ret["return_id"], "station": station,
            "round_id": ret["round_id"], "accepted_amount": returned,
            "confirmed_by_event": event_id})
        return {"event_id": event_id, "action": "power_return_ack", "status": "recorded",
                "return_id": ret["return_id"], "round_id": ret["round_id"],
                "returned_amount": returned, "op_done": True}
