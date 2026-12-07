"""调度台服务：签发/收回许可，投递消息，汇总各站回报。"""

import hashlib
import json
import time
import urllib.error
import urllib.request

from .dispatch_store import (
    active_job,
    all_intervals,
    available_interval,
    blocked_supports,
    effective_license,
    enqueue_message,
    init_schema,
    job_by_id,
    job_steps,
    latest_license,
    license_occupancy,
    next_adj_seq,
    now,
    occupying_job,
    remaining_travel,
    support_interval,
)
from .errors import ApiError
from .handover import operator_op_from_wire, wire_op_id
from .model import canonical_pair, intervals_summary, require_int, require_interval, require_str, worst_distance
from .ops import OpLog, canonical_fingerprint
from .planner import NoSafePath, combination_count, plan_actions
from .power import PowerDrillController
from .store import Context


def _permit_no(support, lo, hi, op_id):
    digest = hashlib.sha256(f"{support}|{lo}|{hi}|{op_id}".encode()).hexdigest()[:12]
    return f"P-{support}-{digest}"


def license_view(row):
    if row is None:
        return None
    return {
        "permit_no": row["permit_no"],
        "support": row["support"],
        "lo": row["lo"],
        "hi": row["hi"],
        "base_h": row["base_h"],
        "status": row["status"],
        "claimed_at": row["claimed_at"],
        "keep": [row["keep_lo"], row["keep_hi"]] if row["keep_lo"] is not None else None,
        "closed_h": row["closed_h"],
        "closed_event": row["closed_event"],
        "send_seq": row["send_seq"],
        "last_effect_seq": row["last_effect_seq"],
        "outstanding_ops": {
            "current": row["current_op"],
        },
    }


class DispatchService:
    """调度台。对外只读写自己的库，通过 HTTP 推送到现场站。"""

    def __init__(self, conn, http_timeout=5.0, desk_id=None, desk_name=None,
                 public_url=None):
        self.conn = conn
        self.ops = OpLog(conn, "dispatch")
        self.http_timeout = http_timeout
        self.public_url = public_url
        init_schema(conn)
        from .handover import HandoverController
        self.handovers = HandoverController(
            self, desk_id=desk_id, desk_name=desk_name)
        self.power = PowerDrillController(self)

    # ---------- 路由 ----------

    def handle(self, method, path, query, body):
        parts = [p for p in path.split("/") if p]
        if parts[:1] == ["dispatch"]:
            parts = parts[1:]
        try:
            return self._route(method, parts, body)
        finally:
            pass

    def _route(self, method, parts, body):
        if not parts:
            if method == "GET":
                return 200, {"service": "dispatch"}
            raise ApiError(404, "not_found", "无此接口")
        head = parts[0]
        if head == "supports" and len(parts) == 1 and method == "POST":
            return self.register_supports(body)
        if head == "supports" and len(parts) == 1 and method == "GET":
            return 200, self.supports_state()
        if head == "supports" and len(parts) == 2 and method == "GET":
            return 200, self.support_state(parts[1])
        if head == "licenses" and len(parts) == 1 and method == "POST":
            return self.issue_license(body)
        if head == "licenses" and len(parts) == 1 and method == "GET":
            return 200, {"licenses": self.list_licenses()}
        if head == "licenses" and len(parts) == 3 and method == "GET":
            if parts[2] != "status":
                raise ApiError(404, "not_found", "无此接口")
            return 200, self.license_status(parts[1])
        if head == "licenses" and len(parts) == 2 and method == "POST":
            return self.recall_license(parts[1], body)
        if head == "reports" and len(parts) == 1 and method == "POST":
            return self.receive_reports(body)
        if head == "messages" and len(parts) == 1 and method == "POST":
            return self.pump_messages(body)
        if head == "adjustments" and len(parts) == 1 and method == "POST":
            return self.start_adjustment(body)
        if head == "adjustments" and len(parts) == 1 and method == "GET":
            return 200, {"jobs": self.list_adjustments()}
        if head == "adjustments" and len(parts) == 2 and method == "GET":
            return 200, self.adjustment_view(parts[1])
        if head == "adjustments" and len(parts) == 3 and method == "POST":
            if parts[2] == "abort":
                return self.abort_adjustment(parts[1], body)
            if parts[2] == "retry":
                return self.retry_adjustment(parts[1], body)
            raise ApiError(404, "not_found", "无此接口")
        if head == "redirect" and len(parts) == 1 and method == "POST":
            return self.redirect_message(body)
        if head == "inbox" and len(parts) == 1 and method == "GET":
            return 200, {"messages": self.list_messages()}
        if head == "events" and len(parts) == 1 and method == "GET":
            return 200, {"events": self.list_events()}
        if head == "state" and len(parts) == 1 and method == "GET":
            return 200, self.full_state()
        if head == "ops" and len(parts) == 2 and method == "GET":
            return 200, self.op_status(parts[1])
        if head in ("power-drill", "power"):
            return self.power.route(method, parts, body)
        if head in ("desk", "handovers"):
            return self.handovers.route(method, parts, body)
        raise ApiError(404, "not_found", f"无此接口：{'/'.join(parts)}")

    # ---------- 登记与查询 ----------

    def register_supports(self, body):
        op_id = require_str(body.get("op_id"), "op_id")

        def do():
            ctx = Context(self.conn)
            with ctx.tx():
                cradle_id = body.get("cradle_id") or "default"
                self.handovers.require_control(cradle_id, "register_supports")
                changed = []
                for item in body.get("supports", []):
                    code = require_str(item.get("code"), "support.code")
                    item_url = require_str(item["url"], "support.url") if item.get("url") else None
                    lo = require_int(item.get("machine_lo"), "machine_lo")
                    hi = require_int(item.get("machine_hi"), "machine_hi")
                    h = require_int(item.get("initial_h"), "initial_h")
                    if lo > hi:
                        raise ApiError(400, "invalid_range", f"支点 {code} 的机械上下限颠倒")
                    if not (lo <= h <= hi):
                        raise ApiError(409, "outside_machine_range", f"初始高度 {h} 超出支点 {code} 的机械限位",
                                      details={"support": code, "limit": [lo, hi]})
                    existing = self.conn.execute("SELECT * FROM equipment WHERE code=?", (code,)).fetchone()
                    if existing is not None and existing["machine_lo"] != lo:
                        raise ApiError(409, "already_registered", f"支点 {code} 已登记，不能改变机械下限",
                                      details={"support": code})
                    if effective_license(self.conn, code) is not None:
                        raise ApiError(409, "license_open", f"支点 {code} 仍有未结束的许可，不能重新登记")
                    if existing is None:
                        self.conn.execute(
                            "INSERT INTO equipment(code, name, url, machine_lo, machine_hi, confirmed_h, confirmed_event, confirmed_at, cradle_id, control_epoch, updated_at)"
                            " VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                            (code, item.get("name"), item_url, lo, hi, h, None, now(),
                             cradle_id, self.handovers.report_context(code)["epoch"], now()),
                        )
                        changed.append(code)
                    else:
                        self.conn.execute(
                            "UPDATE equipment SET url=COALESCE(?, url), name=COALESCE(?, name),"
                            " cradle_id=?, updated_at=? WHERE code=?",
                            (item_url, item.get("name"), cradle_id, now(), code),
                        )
                for pair in body.get("constraints", []):
                    a = require_str(pair.get("a"), "constraint.a")
                    b = require_str(pair.get("b"), "constraint.b")
                    if a == b:
                        raise ApiError(400, "invalid_constraint", "高度差约束的两个支点不能相同")
                    limit = require_int(pair.get("max_diff"), "max_diff")
                    if limit < 0:
                        raise ApiError(400, "invalid_constraint", "高度差限值不能为负")
                    ca, cb = canonical_pair(a, b)
                    for code in (ca, cb):
                        if self.conn.execute("SELECT 1 FROM equipment WHERE code=?", (code,)).fetchone() is None:
                            raise ApiError(404, "unknown_support", f"约束引用了未登记的支点 {code}")
                    job = occupying_job(self.conn)
                    if job is not None:
                        existing_c = self.conn.execute(
                            "SELECT * FROM constraints WHERE a=? AND b=?", (ca, cb)
                        ).fetchone()
                        if existing_c is None or existing_c["max_diff"] != limit:
                            raise ApiError(409, "adjustment_frozen",
                                           "调姿作业期间机械限位与差高限制冻结，不能新增或修改约束",
                                           details={"job_id": job["job_id"], "pair": [ca, cb]})
                    self.conn.execute(
                        "INSERT INTO constraints(a,b,max_diff,cradle_id) VALUES (?,?,?,?) "
                        "ON CONFLICT(a,b) DO UPDATE SET max_diff=excluded.max_diff,"
                        " cradle_id=excluded.cradle_id",
                        (ca, cb, limit, cradle_id),
                    )
                equipment = {
                    row["code"]: dict(row)
                    for row in self.conn.execute("SELECT * FROM equipment ORDER BY code")
                }
                result = {"supports": equipment, "constraints": self.constraints()}
            return "done", result

        status, entry = self.ops.record(op_id, "register_supports", body, do)
        return 200, {"supports": entry["result"]["supports"], "constraints": entry["result"]["constraints"],
                     "idempotency": entry}

    def constraints(self):
        return [
            {"a": r["a"], "b": r["b"], "max_diff": r["max_diff"]}
            for r in self.conn.execute("SELECT * FROM constraints ORDER BY a, b")
        ]

    def supports_state(self):
        return {
            "supports": [self.support_state(code) for code in
                         [r["code"] for r in self.conn.execute("SELECT code FROM equipment ORDER BY code")]],
            "constraints": self.constraints(),
        }

    def support_state(self, code):
        row = self.conn.execute("SELECT * FROM equipment WHERE code=?", (code,)).fetchone()
        if row is None:
            raise ApiError(404, "unknown_support", f"支点 {code} 尚未登记")
        lic = latest_license(self.conn, code)
        avail = available_interval(self.conn, code)
        runtime = self.conn.execute("SELECT * FROM station_runtime WHERE station=?", (code,)).fetchone()
        events = self.conn.execute(
            "SELECT * FROM station_logs WHERE station=? ORDER BY event_id DESC LIMIT 20", (code,)
        ).fetchall()
        pending = self.conn.execute(
            "SELECT * FROM messages WHERE station=? AND status IN ('queued','inflight','failed') ORDER BY id",
            (code,),
        ).fetchall()
        return {
            "support": code,
            "last_verified_h": row["confirmed_h"],
            "last_verified_event": row["confirmed_event"],
            "last_verified_at": row["confirmed_at"],
            "machine": [row["machine_lo"], row["machine_hi"]],
            "available_interval": list(avail),
            "remaining_travel": list(remaining_travel(self.conn, code)),
            "license": license_view(lic),
            "license_occupancy": list(license_occupancy(self.conn, code)),
            "outstanding_recalls": [
                {
                    "op_id": operator_op_from_wire(m["op_id"]),
                    "wire_op_id": m["op_id"],
                    "kind": m["kind"],
                    "permit_no": m["permit_no"],
                    "payload": json.loads(m["payload"]),
                    "status": m["status"],
                }
                for m in pending if m["kind"] in ("release", "end")
            ],
            "last_contact": runtime["last_contact"] if runtime else None,
            "unreported": (
                self._station_unreported(code) if runtime else None
            ),
            "last_error": runtime["last_error"] if runtime else None,
            "power": self.power.station_brief(code),
            "recent_events": [self.event_view(e) for e in events],
        }

    def _station_unreported(self, code):
        """调度台侧的粗略指标：该站本地还有多少事件没到（需站端在线回报后才准）。"""
        pending = self.conn.execute(
            "SELECT COUNT(*) FROM messages WHERE station=? AND status='failed'", (code,)
        ).fetchone()[0]
        return {"undelivered_messages": pending}

    @staticmethod
    def event_view(row):
        return {
            "event_id": row["event_id"],
            "support": row["support"],
            "kind": row["kind"],
            "from_h": row["from_h"],
            "to_h": row["to_h"],
            "permit_no": row["permit_no"],
            "control_epoch": row["control_epoch"] if "control_epoch" in row.keys() else 1,
            "at": row["at"],
        }

    # ---------- 许可判定 ----------

    def _conflicts(self, support, interval):
        """返回所有阻止签发冲突的 (pair, limit, worst, intervals)。"""
        items = all_intervals(self.conn, override=(support, interval))
        overview = intervals_summary(items)
        conflicts = []
        for c in self.conn.execute("SELECT * FROM constraints ORDER BY a, b"):
            worst = worst_distance(items[c["a"]], items[c["b"]])
            if worst > c["max_diff"]:
                conflicts.append({
                    "supports": [c["a"], c["b"]],
                    "max_diff": c["max_diff"],
                    "worst_possible_diff": worst,
                    "intervals": {
                        c["a"]: overview[c["a"]],
                        c["b"]: overview[c["b"]],
                    },
                })
        return conflicts

    def issue_license(self, body):
        op_id = require_str(body.get("op_id"), "op_id")
        support = require_str(body.get("support"), "support")
        lo, hi = require_interval(body.get("lo"), body.get("hi"), "license")

        def do():
            ctx = Context(self.conn)
            with ctx.tx():
                eq = self.conn.execute("SELECT * FROM equipment WHERE code=?", (support,)).fetchone()
                if eq is None:
                    raise ApiError(404, "unknown_support", f"支点 {support} 尚未登记")
                cradle = self.handovers.require_control(eq["cradle_id"], "issue_license")
                period_epoch = cradle["epoch"]
                job = occupying_job(self.conn)
                if job is not None and support in blocked_supports(self.conn, job):
                    raise ApiError(409, "adjustment_frozen",
                                  "调姿作业期间该支点被冻结，不能签发新的普通许可",
                                  details={"support": support, "job_id": job["job_id"],
                                           "job_status": job["status"]})
                if not (eq["machine_lo"] <= lo and hi <= eq["machine_hi"]):
                    raise ApiError(409, "outside_machine_range", f"许可区间超出支点 {support} 的机械限位",
                                  details={"support": support, "machine": [eq["machine_lo"], eq["machine_hi"]],
                                           "requested": [lo, hi]})
                if not (lo <= eq["confirmed_h"] <= hi):
                    raise ApiError(409, "confirmed_outside_license",
                                  "许可区间必须包含该支点的确认高度",
                                  details={"support": support, "confirmed_h": eq["confirmed_h"],
                                           "requested": [lo, hi]})
                open_lic = effective_license(self.conn, support)
                if open_lic is not None:
                    raise ApiError(409, "license_open", f"支点 {support} 已有未结束的许可",
                                  details={"support": support, "permit_no": open_lic["permit_no"],
                                           "license": license_view(open_lic),
                                           "hint": "先办结收回，或把行程签给其他支点"})
                conflicts = self._conflicts(support, (lo, hi))
                if conflicts:
                    raise ApiError(409, "constraint_conflict",
                                  "该许可无法保证所有顺序下都满足高度差与机械限位",
                                  details={"support": support, "requested": [lo, hi],
                                           "conflicts": conflicts})
                permit_no = _permit_no(support, lo, hi, op_id)
                existing = self.conn.execute(
                    "SELECT * FROM licenses WHERE permit_no=?", (permit_no,)
                ).fetchone()
                if existing is not None and existing["status"] not in ("issued", "active"):
                    raise ApiError(409, "permit_no_reused", "许可号冲突，请换一个操作号")
                if existing is not None:
                    # 同一操作号重放已在 ops.record 处理，不会走到这里
                    raise ApiError(409, "license_open", "许可已存在")
                ts = now()
                wire_op = wire_op_id(period_epoch, "issue", op_id)
                cur = self.conn.execute(
                    "INSERT INTO licenses(support, lo, hi, base_h, permit_no, status, send_seq,"
                    " last_effect_seq, last_effect_event, current_op, cradle_id, epoch,"
                    " created_at, updated_at)"
                    " VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (support, lo, hi, eq["confirmed_h"], permit_no, "issued", None,
                     0, 0, None, eq["cradle_id"], period_epoch, ts, ts),
                )
                msg_id, seq = enqueue_message(
                    self.conn, support, "issue", op_id, wire_op, permit_no,
                    {"op_id": wire_op, "kind": "issue", "permit_no": permit_no,
                     "support": support,
                     "lo": lo, "hi": hi, "base_h": eq["confirmed_h"],
                     "epoch": period_epoch, "cradle_id": eq["cradle_id"],
                     "controller_desk_id": self.handovers.desk_id},
                )
                self.conn.execute(
                    "UPDATE licenses SET send_seq=?, updated_at=? WHERE id=?",
                    (seq, now(), cur.lastrowid),
                )
                row = self.conn.execute("SELECT * FROM licenses WHERE id=?", (cur.lastrowid,)).fetchone()
                result = {
                    "license": license_view(row),
                    "message": {"op_id": op_id, "send_seq": seq, "kind": "issue"},
                    "occupancy": intervals_summary(all_intervals(self.conn)),
                }
            try:
                self._deliver_message(msg_id, support)
            except Exception:
                pass
            return "done", result

        status, entry = self.ops.record(op_id, "issue_license", body, do)
        current = self._current_license_view(entry["result"]["license"]["permit_no"])
        return 200, dict(entry, license=current,
                         message=entry["result"]["message"], occupancy=entry["result"]["occupancy"])

    def recall_license(self, permit_no, body):
        op_id = require_str(body.get("op_id"), "op_id")
        mode = require_str(body.get("mode"), "mode")
        if mode not in ("shorten", "end"):
            raise ApiError(400, "invalid_mode", "mode 只能是 shorten 或 end")
        keep = None
        if mode == "shorten":
            keep = require_interval(body.get("keep_lo"), body.get("keep_hi"), "keep")

        def do():
            ctx = Context(self.conn)
            with ctx.tx():
                lic = self.conn.execute(
                    "SELECT * FROM licenses WHERE permit_no=? ORDER BY id DESC LIMIT 1", (permit_no,)
                ).fetchone()
                if lic is None:
                    raise ApiError(404, "unknown_permit", f"许可 {permit_no} 不存在")
                self.handovers.require_control(lic["cradle_id"], "recall_license")
                period_epoch = lic["epoch"] if "epoch" in lic.keys() else 1
                if lic["status"] in ("closed", "released"):
                    raise ApiError(409, "license_closed", "该许可已结束，无法再收回",
                                  details={"permit_no": permit_no, "closed_h": lic["closed_h"]})
                if lic["current_op"]:
                    raise ApiError(409, "recall_pending", "该许可已有一项收回申请未办结",
                                  details={"permit_no": permit_no, "pending_op": lic["current_op"]})
                if keep is not None:
                    klo, khi = keep
                    if not (lic["lo"] <= klo and khi <= lic["hi"]):
                        raise ApiError(409, "keep_outside_license", "保留区间必须落在现有许可内",
                                      details={"permit_no": permit_no, "license": [lic["lo"], lic["hi"]],
                                               "requested": [klo, khi]})
                    if klo > khi:
                        raise ApiError(400, "invalid_interval", "保留区间颠倒")
                op_key = op_id
                payload = {"op_id": op_key, "kind": "release" if mode == "shorten" else "end",
                           "permit_no": permit_no, "support": lic["support"], "mode": mode,
                           "base_lo": lic["lo"], "base_hi": lic["hi"],
                           "epoch": period_epoch, "cradle_id": lic["cradle_id"],
                           "controller_desk_id": self.handovers.desk_id}
                if keep is not None:
                    payload["keep_lo"], payload["keep_hi"] = keep
                msg_op = wire_op_id(period_epoch, mode, op_id)
                payload["op_id"] = msg_op
                msg_id, seq = enqueue_message(self.conn, lic["support"],
                                              "release" if mode == "shorten" else "end",
                                              op_key, msg_op, permit_no, payload)
                self.conn.execute(
                    "UPDATE licenses SET current_op=?, updated_at=? WHERE id=?",
                    (op_key, now(), lic["id"]),
                )
                result = {
                    "permit_no": permit_no,
                    "support": lic["support"],
                    "mode": mode,
                    "keep": list(keep) if keep else None,
                    "message": {"op_id": op_key, "send_seq": seq, "kind": "release" if mode == "shorten" else "end"},
                    "license_status": lic["status"],
                    "note": "旧许可在办结前仍按原边界可能被使用",
                }
            try:
                self._deliver_message(msg_id, lic["support"])
            except Exception:
                pass
            return "pending", result

        status, entry = self.ops.record(op_id, "recall_license", body, do)
        current = self._current_license_view(entry["result"]["permit_no"])
        if current is not None:
            entry = dict(entry, result=dict(entry["result"], license=current,
                                            license_status=current["status"]))
        return 202, entry

    def _current_license_view(self, permit_no):
        row = self.conn.execute(
            "SELECT * FROM licenses WHERE permit_no=?", (permit_no,)
        ).fetchone()
        return license_view(row) if row is not None else None

    # ---------- 回报处理 ----------

    def receive_reports(self, body):
        station = require_str(body.get("station"), "station")
        events = body.get("events") or []
        if not isinstance(events, list):
            raise ApiError(400, "invalid_events", "events 必须是数组")
        ctx = Context(self.conn)
        applied = []
        report_ctx = self.handovers.report_context(station)
        with ctx.tx():
            runtime = self.conn.execute("SELECT * FROM station_runtime WHERE station=?", (station,)).fetchone()
            if runtime is None:
                self.conn.execute("INSERT INTO station_runtime(station) VALUES (?)", (station,))
                runtime = self.conn.execute("SELECT * FROM station_runtime WHERE station=?", (station,)).fetchone()
            self.conn.execute(
                "UPDATE station_runtime SET last_contact=?, last_error=NULL, url=COALESCE(?, url) WHERE station=?",
                (now(), body.get("url"), station),
            )
            for ev in sorted(events, key=lambda e: e.get("event_id", 0)):
                if not isinstance(ev, dict) or not isinstance(ev.get("event_id"), int) \
                        or isinstance(ev.get("event_id"), bool):
                    continue
                apply_now, period_epoch = self.handovers.should_apply_report(report_ctx, ev)
                if not apply_now:
                    # 旧控制期间（或本台已不掌握该托台）的迟到回报：如实入档并归属
                    # 原代次，但绝不改动当前高度、许可或作业状态。
                    fresh = self._insert_log(station, ev, period_epoch)
                    if fresh:
                        applied.append({"event_id": ev["event_id"],
                                        "action": ev.get("action"),
                                        "status": "attributed_past_period",
                                        "cradle_id": report_ctx["cradle_id"],
                                        "control_epoch": period_epoch,
                                        "current_epoch": report_ctx["epoch"]})
                    continue
                outcome = self._apply_event(station, ev, period_epoch)
                if outcome is not None:
                    applied.append(outcome)
        # 持久确认落库后再推进：下一步入队与推送都在锁外按“无在途才发”判定，
        # 因此任何时刻至多一个作业动作在途。失败待中止的作业也需要 pump 回退。
        job = occupying_job(self.conn)
        if job is not None:
            try:
                self._pump_adjustment(job["job_id"])
            except Exception:
                pass
        return 200, {"acknowledged": applied, "confirmed_h": self._confirmed_h(station)}

    def _confirmed_h(self, station):
        row = self.conn.execute("SELECT confirmed_h FROM equipment WHERE code=?", (station,)).fetchone()
        return row["confirmed_h"] if row else None

    def _insert_log(self, station, ev, control_epoch=1):
        existing = self.conn.execute(
            "SELECT 1 FROM station_logs WHERE station=? AND event_id=?", (station, ev["event_id"])
        ).fetchone()
        if existing:
            return False
        self.conn.execute(
            "INSERT INTO station_logs(station, event_id, support, from_h, to_h, permit_no, kind,"
            " control_epoch, round_id, at)"
            " VALUES (?,?,?,?,?,?,?,?,?,?)",
            (station, ev["event_id"], station, ev.get("from_h"), ev.get("to_h"),
             ev.get("permit_no"), ev.get("action", "move"), control_epoch,
             ev.get("round_id") if isinstance(ev.get("round_id"), str) else None,
             ev.get("at")),
        )
        return True

    def _apply_event(self, station, ev, period_epoch=1):
        if not isinstance(ev, dict) or "event_id" not in ev:
            raise ApiError(400, "invalid_event", "事件缺少 event_id")
        event_id = int(ev["event_id"])
        action = ev.get("action")
        # 调姿动作不属于普通许可体系，走独立的作业状态机分支
        if action in ("adj_move", "adj_reject"):
            fresh = self._insert_log(station, ev, period_epoch)
            if not fresh:
                return None
            return self._apply_adjustment_event(station, ev)
        # 备用供电交还确认：把交还单收敛为 accepted，电量此刻才回到可分配余额
        if action == "power_return_ack":
            fresh = self._insert_log(station, ev, period_epoch)
            if not fresh:
                return None
            return self.power.apply_return_ack(station, ev)
        permit_no = ev.get("permit_no")
        fresh = self._insert_log(station, ev, period_epoch)
        if not fresh:
            return None
        lic = None
        if permit_no:
            lic = self.conn.execute(
                "SELECT * FROM licenses WHERE permit_no=?", (permit_no,)
            ).fetchone()
        else:
            active = self.conn.execute(
                "SELECT * FROM licenses WHERE support=? AND current_op IS NOT NULL"
                " ORDER BY id DESC LIMIT 1", (station,)
            ).fetchone()
            lic = active
        if action in ("move", "verify", "claim"):
            if lic is None:
                return {"event_id": event_id, "action": action, "status": "unknown_permit"}
            if action == "claim":
                if lic["status"] == "issued":
                    self.conn.execute(
                        "UPDATE licenses SET status='active', claimed_at=?, updated_at=? WHERE id=?",
                        (ev.get("at") or now(), now(), lic["id"]),
                    )
                return {"event_id": event_id, "action": action, "permit_no": permit_no,
                        "status": "recorded", "license_status": "active"}
            return self._apply_position_event(station, event_id, action, lic, ev)
        if action in ("shorten_ack", "shorten_refuse", "end_ack", "end_refuse"):
            return self._apply_recall_event(station, event_id, action, lic, ev)
        return {"event_id": event_id, "action": action, "status": "ignored"}

    def _apply_position_event(self, station, event_id, action, lic, ev):
        eq = self.conn.execute("SELECT * FROM equipment WHERE code=?", (station,)).fetchone()
        to_h = ev.get("to_h")
        if not isinstance(to_h, int) or isinstance(to_h, bool):
            return {"event_id": event_id, "action": action, "status": "malformed"}
        bounds = self._license_bounds(lic)
        if bounds is None or lic["support"] != station:
            return {"event_id": event_id, "action": action, "permit_no": lic["permit_no"],
                    "status": "stale_permit"}
        if action == "move" and not (bounds[0] <= to_h <= bounds[1]):
            return {"event_id": event_id, "action": action, "permit_no": lic["permit_no"],
                    "status": "outside_license", "license_bounds": list(bounds)}
        # 演练轮次中的普通升降：按 |高度变化| 对本轮扣费；event_id 已在入档处去重，
        # 重复回报/重发不会第二次扣费。迟到事件同样计费（真实升降已经发生）。
        if action == "move":
            self.power.charge_normal_event(station, ev)
        # 迟到的事件仍然入档，但确认高度只前进不后退，且只被较新的事件覆盖。
        if event_id > (lic["last_effect_event"] or 0):
            self.conn.execute(
                "UPDATE equipment SET confirmed_h=?, confirmed_event=?, confirmed_at=?, updated_at=?"
                " WHERE code=?",
                (to_h, event_id, ev.get("at") or now(), now(), station),
            )
            self.conn.execute(
                "UPDATE licenses SET last_effect_event=?, last_effect_seq=COALESCE(?, last_effect_seq),"
                " updated_at=? WHERE id=?",
                (event_id, ev.get("send_seq"), now(), lic["id"]),
            )
        return {"event_id": event_id, "action": action, "permit_no": lic["permit_no"],
                "status": "recorded", "confirmed_h": self._confirmed_h(station)}

    def _license_bounds(self, lic):
        from .dispatch_store import license_bounds
        return license_bounds(lic)

    def _pending_keep(self, lic):
        """本次未办结的缩短申请要求保留的区间；没有则返回 None。"""
        if not lic["current_op"]:
            return None
        row = self.conn.execute(
            "SELECT payload FROM messages WHERE permit_no=? AND kind='release'"
            " ORDER BY id DESC LIMIT 1",
            (lic["permit_no"],),
        ).fetchone()
        if row is None:
            return None
        payload = json.loads(row["payload"])
        if "keep_lo" not in payload or "keep_hi" not in payload:
            return None
        return (payload["keep_lo"], payload["keep_hi"])

    def _apply_recall_event(self, station, event_id, action, lic, ev):
        if lic is None:
            return {"event_id": event_id, "action": action, "status": "unknown_permit"}
        base_ok = (event_id > (lic["last_effect_event"] or 0))
        if action == "shorten_ack":
            if lic["support"] != station or self._license_bounds(lic) is None:
                return {"event_id": event_id, "action": action, "permit_no": lic["permit_no"],
                        "status": "stale_permit"}
            keep_lo, keep_hi = ev.get("keep_lo"), ev.get("keep_hi")
            if not isinstance(keep_lo, int) or not isinstance(keep_hi, int):
                return {"event_id": event_id, "action": action, "status": "malformed"}
            blo, bhi = self._license_bounds(lic)
            requested = self._pending_keep(lic)
            # 确认必须落在本次申请的保留区间内，不得借确认把行程改大，
            # 也不得把已核实高度排除在外（否则“停住”的位置无法对账）。
            if requested is not None and (keep_lo < requested[0] or keep_hi > requested[1]):
                return {"event_id": event_id, "action": action, "permit_no": lic["permit_no"],
                        "status": "invalid_keep", "requested_keep": list(requested),
                        "keep": [keep_lo, keep_hi]}
            if keep_lo < blo or keep_hi > bhi or keep_lo > keep_hi or not (
                    keep_lo <= self._confirmed_h(station) <= keep_hi):
                return {"event_id": event_id, "action": action, "permit_no": lic["permit_no"],
                        "status": "invalid_keep", "license_bounds": [blo, bhi],
                        "keep": [keep_lo, keep_hi]}
            op = lic["current_op"]
            self.conn.execute(
                "UPDATE licenses SET status='shortened', keep_lo=?, keep_hi=?, current_op=NULL,"
                " last_effect_event=MAX(last_effect_event, ?), updated_at=? WHERE id=?",
                (keep_lo, keep_hi, event_id, now(), lic["id"]),
            )
            self._finish_op(op, "accepted", {
                "permit_no": lic["permit_no"], "keep": [keep_lo, keep_hi],
                "confirmed_h": self._confirmed_h(station), "released": "行程收敛为保留区间",
            })
            return {"event_id": event_id, "action": action, "permit_no": lic["permit_no"],
                    "status": "recorded", "keep": [keep_lo, keep_hi], "op_done": True}
        if action == "shorten_refuse":
            if lic["support"] != station or self._license_bounds(lic) is None:
                return {"event_id": event_id, "action": action, "permit_no": lic["permit_no"],
                        "status": "stale_permit"}
            op = lic["current_op"]
            kept = lic["status"] if lic["status"] != "closing" else "active"
            self.conn.execute(
                "UPDATE licenses SET status=?, current_op=NULL,"
                " last_effect_event=MAX(last_effect_event, ?), updated_at=? WHERE id=?",
                (kept, event_id, now(), lic["id"]),
            )
            self._finish_op(op, "rejected",
                            {"permit_no": lic["permit_no"], "reason": ev.get("reason"),
                             "confirmed_h": self._confirmed_h(station), "old_license_kept": True})
            return {"event_id": event_id, "action": action, "permit_no": lic["permit_no"],
                    "status": "recorded", "op_done": True, "reason": ev.get("reason")}
        if action == "end_ack":
            if lic["support"] != station or self._license_bounds(lic) is None:
                return {"event_id": event_id, "action": action, "permit_no": lic["permit_no"],
                        "status": "stale_permit"}
            end_h = ev.get("end_h")
            if not isinstance(end_h, int) or isinstance(end_h, bool):
                return {"event_id": event_id, "action": action, "status": "malformed"}
            op = lic["current_op"]
            self.conn.execute(
                "UPDATE licenses SET status='closed', closed_h=?, closed_event=?, current_op=NULL,"
                " last_effect_event=MAX(last_effect_event, ?), updated_at=? WHERE id=?",
                (end_h, event_id, event_id, now(), lic["id"]),
            )
            row = self.conn.execute(
                "SELECT * FROM equipment WHERE code=?", (station,)
            ).fetchone()
            confirmed_event = row["confirmed_event"] or 0
            if event_id > confirmed_event and not (
                    end_h < row["machine_lo"] or end_h > row["machine_hi"]):
                self.conn.execute(
                    "UPDATE equipment SET confirmed_h=?, confirmed_event=?, confirmed_at=?, updated_at=? WHERE code=?",
                    (end_h, event_id, ev.get("at") or now(), now(), station),
                )
            self._finish_op(op, "accepted",
                            {"permit_no": lic["permit_no"], "end_h": end_h,
                             "freed": "支点固定在结束高度，行程全部释放"})
            return {"event_id": event_id, "action": action, "permit_no": lic["permit_no"],
                    "status": "recorded", "end_h": end_h, "op_done": True}
        if action == "end_refuse":
            if lic["support"] != station or self._license_bounds(lic) is None:
                return {"event_id": event_id, "action": action, "permit_no": lic["permit_no"],
                        "status": "stale_permit"}
            op = lic["current_op"]
            kept = lic["status"] if lic["status"] != "closing" else "active"
            self.conn.execute(
                "UPDATE licenses SET status=?, current_op=NULL,"
                " last_effect_event=MAX(last_effect_event, ?), updated_at=? WHERE id=?",
                (kept, event_id, now(), lic["id"]),
            )
            self._finish_op(op, "rejected",
                            {"permit_no": lic["permit_no"], "reason": ev.get("reason"),
                             "old_license_kept": True})
            return {"event_id": event_id, "action": action, "permit_no": lic["permit_no"],
                    "status": "recorded", "op_done": True}
        return {"event_id": event_id, "action": action, "status": "ignored"}

    def _finish_op(self, op_id, status, result):
        if not op_id:
            return
        row = self.conn.execute("SELECT * FROM op_log WHERE app='dispatch' AND op_id=?", (op_id,)).fetchone()
        if row is None:
            return
        merged = json.loads(row["result"]) if row["result"] else {}
        merged.update(result)
        self.conn.execute(
            "UPDATE op_log SET status=?, result=?, updated_at=?"
            " WHERE app='dispatch' AND op_id=?",
            (status, json.dumps(merged, ensure_ascii=False), now(), op_id),
        )

    # ---------- 调姿作业 ----------

    def _adj_job_id(self, op_id, epoch=1):
        digest = hashlib.sha256(f"adj|{op_id}".encode()).hexdigest()[:12]
        # 代次入号：同一操作号在不同控制期间（含交回原台后）生成不同作业单，
        # 现场站的作业指令台账也按 (job_id, epoch) 隔离。
        return f"A-e{int(epoch)}-{digest}"

    def _adj_msg_op(self, job_id, step_no):
        return f"adj:{job_id}:{step_no}"

    def _freeze_snapshot(self, order):
        """开工时刻的安全快照：机械限位、约束、未参与点占用、直接邻居。"""
        equipment = {
            r["code"]: {"machine": [r["machine_lo"], r["machine_hi"]],
                        "confirmed_h": r["confirmed_h"]}
            for r in self.conn.execute("SELECT * FROM equipment")
        }
        constraints = [[c["a"], c["b"], c["max_diff"]]
                       for c in self.conn.execute("SELECT * FROM constraints ORDER BY a, b")]
        intervals = all_intervals(self.conn)
        participants = set(order)
        others = {code: list(bounds) for code, bounds in intervals.items()
                  if code not in participants}
        neighbors = set()
        for a, b, _ in constraints:
            if a in participants and b not in participants:
                neighbors.add(b)
            if b in participants and a not in participants:
                neighbors.add(a)
        return {"equipment": equipment, "constraints": constraints,
                "others": others, "neighbors": sorted(neighbors)}

    def start_adjustment(self, body):
        op_id = require_str(body.get("op_id"), "op_id")
        points = body.get("points")
        if not isinstance(points, list) or not points:
            raise ApiError(400, "invalid_points", "points 必须是非空数组")
        default_step = body.get("max_step")
        order, targets, max_steps = [], {}, {}
        seen = set()
        for item in points:
            if not isinstance(item, dict):
                raise ApiError(400, "invalid_points", "points 元素必须是对象")
            code = require_str(item.get("support"), "support")
            if code in seen:
                raise ApiError(400, "duplicate_participants", f"支点 {code} 重复参与")
            seen.add(code)
            order.append(code)
            targets[code] = require_int(item.get("target_h"), "target_h")
            step = item.get("max_step", default_step)
            if step is None:
                raise ApiError(400, "missing_max_step",
                               f"支点 {code} 缺少单次最大变化量", details={"support": code})
            max_steps[code] = require_int(step, "max_step")
            if max_steps[code] <= 0:
                raise ApiError(400, "invalid_max_step",
                               "单次最大变化量必须是正整数", details={"support": code})

        def do():
            ctx = Context(self.conn)
            with ctx.tx():
                if active_job(self.conn) is not None:
                    raise ApiError(409, "adjustment_active",
                                   "同一时间只允许一张调姿单运行",
                                   details={"job_id": active_job(self.conn)["job_id"]})
                if occupying_job(self.conn) is not None:
                    stale = occupying_job(self.conn)
                    raise ApiError(409, "adjustment_failed_open",
                                   "上一张调姿单失败后尚未中止回退，不能开新单",
                                   details={"job_id": stale["job_id"],
                                            "status": stale["status"]})
                first_row = self.conn.execute(
                    "SELECT cradle_id FROM equipment WHERE code=?", (order[0],)).fetchone()
                cradle_id = first_row["cradle_id"] if first_row is not None else "default"
                cradle = self.handovers.require_control(cradle_id, "start_adjustment")
                period_epoch = cradle["epoch"]
                machines, start = {}, {}
                for code in order:
                    eq = self.conn.execute(
                        "SELECT * FROM equipment WHERE code=?", (code,)
                    ).fetchone()
                    if eq is None:
                        raise ApiError(404, "unknown_support", f"支点 {code} 尚未登记")
                    if effective_license(self.conn, code) is not None:
                        raise ApiError(409, "license_open",
                                       f"参与点 {code} 仍有未结束的普通许可，不能开工",
                                       details={"support": code})
                    machines[code] = (eq["machine_lo"], eq["machine_hi"])
                    start[code] = eq["confirmed_h"]
                    if not (eq["machine_lo"] <= targets[code] <= eq["machine_hi"]):
                        raise ApiError(409, "outside_machine_range",
                                       f"目标高度超出支点 {code} 的机械限位",
                                       details={"support": code,
                                                "machine": [eq["machine_lo"], eq["machine_hi"]],
                                                "target_h": targets[code]})
                combos = combination_count(order, machines)
                if combos > 100000:
                    raise ApiError(409, "state_space_too_large",
                                   "参与点机械区间内整数高度组合数超过十万，不予规划",
                                   details={"combinations": combos, "limit": 100000})
                frozen = self._freeze_snapshot(order)
                machines_t = {c: machines[c] for c in order}
                start_t = tuple(start[c] for c in order)
                goal_t = tuple(targets[c] for c in order)
                try:
                    actions = plan_actions(
                        order, machines_t, start_t, goal_t, max_steps,
                        {c: tuple(v) for c, v in frozen["others"].items()},
                        [tuple(x) for x in frozen["constraints"]],
                    )
                except NoSafePath as exc:
                    return ("rejected", {"reason": exc.reason, "message": exc.message,
                                         "details": exc.details})
                job_id = self._adj_job_id(op_id, period_epoch)
                # 备用供电演练中：作业电量只可来自本轮尚可分配余额，不挪用各站
                # 普通拨款；预留须覆盖走到终点与任意时刻中止后的逆序回退。
                energy = self.power.reserve_job_for_adjustment(
                    cradle_id, job_id, actions)
                if energy is not None and not energy["ok"]:
                    return ("rejected", {
                        "error": "power_insufficient",
                        "reason": "power_insufficient",
                        "message": "本轮可分配电量不足以预留调姿作业的前进与中止回退用量，未开工",
                        "details": {k: v for k, v in energy.items() if k != "accounting"},
                        "accounting": energy["accounting"],
                    })
                ts = now()
                self.conn.execute(
                    "INSERT INTO adjustment_jobs(job_id, op_id, status, supports, targets, max_steps,"
                    " start_heights, frozen, plan, abort_requested, cradle_id, epoch,"
                    " created_at, updated_at)"
                    " VALUES (?,?,?,?,?,?,?,?,?,0,?,?,?,?)",
                    (job_id, op_id, "executing", json.dumps(order, ensure_ascii=False),
                     json.dumps(targets, ensure_ascii=False), json.dumps(max_steps, ensure_ascii=False),
                     json.dumps(start, ensure_ascii=False),
                     json.dumps(frozen, ensure_ascii=False, sort_keys=True),
                     json.dumps(actions, ensure_ascii=False),
                     cradle_id, period_epoch, ts, ts),
                )
                self._insert_forward_steps(job_id, actions)
            # 事务提交后再推送，失败只影响消息状态，不影响作业落库
            self._pump_adjustment(job_id)
            final_row = job_by_id(self.conn, job_id)
            final_view = self._job_view(final_row)
            # 空计划会在 pump 中立即办结；其余情况返回 pending 由确认推进
            done_status = "done" if final_row["status"] in ("completed", "aborted") else "pending"
            return done_status, {"job": final_view, "plan": final_view["plan"],
                                 "actions": len(actions)}

        status, entry = self.ops.record(op_id, "start_adjustment", body, do)
        if entry["status"] == "rejected":
            # 规划失败或电量不足：操作留痕，但不移动任何支点、不占用任何资源
            result = entry["result"] or {}
            code = result.get("error") or "no_safe_path"
            if code == "power_insufficient":
                raise ApiError(409, "power_insufficient",
                               result.get("message", "备用电量不足，调姿单未开工"),
                               details=result.get("details"),
                               extra={"reason": result.get("reason", "power_insufficient"),
                                      "accounting": result.get("accounting")})
            raise ApiError(409, "no_safe_path",
                           result.get("message", "没有安全路径"),
                           details=result.get("details"),
                           extra={"reason": result.get("reason")})
        # 空计划在受理时即办结返回 200；需要现场动作的作业返回 202 异步推进
        http_status = 200 if entry["status"] == "done" else 202
        return http_status, entry

    def _insert_forward_steps(self, job_id, actions):
        for i, action in enumerate(actions, start=1):
            self.conn.execute(
                "INSERT INTO adjustment_steps(job_id, step_no, phase, support, from_h, to_h,"
                " delta, max_step, state, updated_at)"
                " VALUES (?,?,?,?,?,?,?,?,'planned',?)",
                (job_id, i, "forward", action["support"], action["from_h"], action["to_h"],
                 action["delta"], action["max_step"], now()),
            )

    def _step_view(self, row):
        return {
            "step_no": row["step_no"], "phase": row["phase"], "support": row["support"],
            "from_h": row["from_h"], "to_h": row["to_h"], "delta": row["delta"],
            "max_step": row["max_step"], "state": row["state"],
            "msg_op_id": row["msg_op_id"], "send_seq": row["send_seq"],
            "event_id": row["event_id"], "note": row["note"],
        }

    def _job_view(self, row):
        steps = [self._step_view(s) for s in job_steps(self.conn, row["job_id"])]
        confirmed = [s for s in steps if s["state"] == "confirmed"]
        inflight = [s for s in steps if s["state"] == "inflight"]
        planned = [s for s in steps if s["state"] == "planned"]
        canceled = [s for s in steps if s["state"] == "canceled"]
        rejected = [s for s in steps if s["state"] == "rejected"]
        start_heights = json.loads(row["start_heights"])
        targets = json.loads(row["targets"])
        current_confirmed = dict(start_heights)
        for s in confirmed:
            current_confirmed[s["support"]] = s["to_h"]
        back_at_start = all(current_confirmed[c] == h for c, h in start_heights.items())
        return {
            "job_id": row["job_id"], "op_id": row["op_id"], "status": row["status"],
            "supports": json.loads(row["supports"]),
            "targets": targets,
            "max_steps": json.loads(row["max_steps"]),
            "start_heights": start_heights,
            "abort_requested": bool(row["abort_requested"]),
            "abort_op_id": row["abort_op_id"],
            "fail_reason": json.loads(row["fail_reason"]) if row["fail_reason"] else None,
            "plan": json.loads(row["plan"]) if row["plan"] else [],
            "steps": steps,
            "counts": {"planned": len(planned), "confirmed": len(confirmed),
                       "inflight": len(inflight), "canceled": len(canceled),
                       "rejected": len(rejected)},
            "confirmed_heights": current_confirmed,
            "back_at_start": back_at_start,
            "created_at": row["created_at"], "updated_at": row["updated_at"],
        }

    def adjustment_view(self, job_id):
        row = job_by_id(self.conn, job_id)
        if row is None:
            raise ApiError(404, "unknown_adjustment", f"调姿单 {job_id} 不存在")
        return self._job_view(row)

    def list_adjustments(self):
        rows = self.conn.execute("SELECT * FROM adjustment_jobs ORDER BY id").fetchall()
        return [self._job_view(r) for r in rows]

    def _enqueue_adj_message(self, job, step):
        """把一个作业动作作为站端消息入队，返回消息行 id。"""
        frozen = json.loads(job["frozen"])
        eq = frozen["equipment"][step["support"]]
        # step_no 在步骤落库时已按作业内全局单调分配，直接作为指令序号
        msg_op = self._adj_msg_op(job["job_id"], step["step_no"])
        payload = {
            "op_id": msg_op, "kind": "adj_move", "job_id": job["job_id"],
            "cmd_seq": step["step_no"], "support": step["support"],
            "from_h": step["from_h"], "to_h": step["to_h"],
            "delta": step["delta"], "max_step": step["max_step"],
            "machine_lo": eq["machine"][0], "machine_hi": eq["machine"][1],
            "epoch": job["epoch"] if "epoch" in job.keys() else 1,
            "cradle_id": job["cradle_id"] if "cradle_id" in job.keys() else "default",
            "controller_desk_id": self.handovers.desk_id,
        }
        msg_id, send_seq = enqueue_message(
            self.conn, step["support"], "adj_move", msg_op, msg_op, None, payload,
        )
        self.conn.execute(
            "UPDATE adjustment_steps SET msg_op_id=?, send_seq=?, state='inflight', updated_at=?"
            " WHERE id=?",
            (msg_op, send_seq, now(), step["id"]),
        )
        return msg_id

    def _pump_adjustment(self, job_id):
        """推进一张调姿单：至多一个动作在途；中止时安排回退；到终态则释放占用。

        状态判定、下一步入队全部在一个事务里完成并返回待投递消息；HTTP 推送放到
        事务提交后。这样任何时刻只有一个作业动作可能在途，且每条消息都会真正投递。
        """
        ctx = Context(self.conn)
        with ctx.tx():
            deliveries = self._pump_adjustment_locked(job_id)
        for msg_id, station in deliveries:
            try:
                self._deliver_message(msg_id, station)
            except Exception:
                pass
        job = job_by_id(self.conn, job_id)
        return {"job_id": job_id, "delivered": len(deliveries),
                "terminal": job is None or job["status"] in ("completed", "aborted", "failed")}

    def _create_rollback(self, job):
        """从结清后的实际姿态安全回到开工姿态：逆序回放已确认的前进动作。"""
        job_id = job["job_id"]
        start_heights = json.loads(job["start_heights"])
        confirmed = [s for s in job_steps(self.conn, job_id)
                     if s["phase"] == "forward" and s["state"] == "confirmed"]
        base_seq = next_adj_seq(self.conn, job_id)
        rollback_rows = []
        for k, s in enumerate(reversed(confirmed)):
            rollback_rows.append((
                job_id, base_seq + k, "rollback", s["support"],
                s["to_h"], s["from_h"], s["from_h"] - s["to_h"],
                s["max_step"], now(),
            ))
        self.conn.executemany(
            "INSERT INTO adjustment_steps(job_id, step_no, phase, support, from_h, to_h,"
            " delta, max_step, updated_at)"
            " VALUES (?,?,?,?,?,?,?,?,?)",
            rollback_rows,
        )
        self.conn.execute(
            "UPDATE adjustment_jobs SET status='rolling_back', updated_at=? WHERE job_id=?",
            (now(), job_id),
        )
        # 没有任何已确认动作（中止在第一条动作结清前到达）：原地即开工姿态
        if not rollback_rows:
            view_job = job_by_id(self.conn, job_id)
            self._finish_adjustment(view_job)

    def _finish_adjustment(self, job):
        """根据阶段把作业推进到 completed / aborted，并核对终态高度。"""
        job_id = job["job_id"]
        start_heights = json.loads(job["start_heights"])
        targets = json.loads(job["targets"])
        steps = job_steps(self.conn, job_id)
        current = dict(start_heights)
        for s in steps:
            if s["state"] == "confirmed":
                current[s["support"]] = s["to_h"]
        if job["status"] == "rolling_back":
            assert all(current[c] == h for c, h in start_heights.items())
            new_status = "aborted"
        else:
            assert all(current[c] == targets[c] for c in targets)
            new_status = "completed"
        self.conn.execute(
            "UPDATE adjustment_jobs SET status=?, updated_at=? WHERE job_id=?",
            (new_status, now(), job_id),
        )
        # 作业到终局：释放预留中尚未实耗的电量，使其回到本轮可分配余额；
        # 已确认动作的实耗已记入 power_energy_charges，仍归属本轮。
        self.power.release_job_reserve(job)
        if job["op_id"]:
            self._finish_op(job["op_id"], "accepted" if new_status == "completed" else "aborted",
                            {"job_id": job_id, "final_heights": current})

    def abort_adjustment(self, job_id, body):
        op_id = require_str(body.get("op_id"), "op_id")

        def do():
            ctx = Context(self.conn)
            with ctx.tx():
                job = job_by_id(self.conn, job_id)
                if job is None:
                    raise ApiError(404, "unknown_adjustment", f"调姿单 {job_id} 不存在")
                if job["status"] in ("completed", "aborted"):
                    return "done", {"job": self._job_view(job), "note": "作业已结束，中止幂等返回"}
                # 终态失败单的中止回退也属于作业办结；非终态作业必须仍由本台控制
                if job["status"] not in ("failed",):
                    self.handovers.require_control(
                        job["cradle_id"] if "cradle_id" in job.keys() else "default",
                        "abort_adjustment")
                self.conn.execute(
                    "UPDATE adjustment_jobs SET abort_requested=1, abort_op_id=?,"
                    " status='aborting', updated_at=? WHERE job_id=?",
                    (op_id, now(), job_id),
                )
                job = job_by_id(self.conn, job_id)
                view = self._job_view(job)
            self._pump_adjustment(job_id)
            return "pending", {"job": view}

        status, entry = self.ops.record(op_id, "abort_adjustment",
                                        {"job_id": job_id}, do)
        return 202 if status == "pending" else 200, entry

    def retry_adjustment(self, job_id, body=None):
        """重发在途/失败投递，或在重启后接着推进作业；不改变作业语义，天然幂等。"""
        ctx = Context(self.conn)
        with ctx.tx():
            job = job_by_id(self.conn, job_id)
            if job is None:
                raise ApiError(404, "unknown_adjustment", f"调姿单 {job_id} 不存在")
            if job["status"] not in ("completed", "aborted", "failed"):
                self.handovers.require_control(
                    job["cradle_id"] if "cradle_id" in job.keys() else "default",
                    "retry_adjustment")
        result = self._pump_adjustment(job_id)
        return 200, dict(result, job=self.adjustment_view(job_id))

    # ---------- 调姿回报 ----------

    def _apply_adjustment_event(self, station, ev):
        """处理站端持久化后回报的 adj_move / adj_reject 事件。"""
        job_id = ev.get("job_id")
        cmd_seq = ev.get("cmd_seq")
        event_id = int(ev["event_id"])
        job = job_by_id(self.conn, job_id) if job_id else None
        if job is None:
            return {"event_id": event_id, "action": ev.get("action"),
                    "status": "unknown_adjustment"}
        step = self.conn.execute(
            "SELECT * FROM adjustment_steps WHERE job_id=? AND step_no=?", (job_id, cmd_seq)
        ).fetchone()
        if step is None:
            return {"event_id": event_id, "action": ev.get("action"),
                    "status": "unknown_step", "job_id": job_id, "cmd_seq": cmd_seq}
        if step["state"] == "confirmed":
            return {"event_id": event_id, "action": ev.get("action"),
                    "status": "duplicate", "job_id": job_id, "cmd_seq": cmd_seq}
        action = ev.get("action")
        to_h = ev.get("to_h")
        if action == "adj_move":
            if step["support"] != station or not isinstance(to_h, int) or isinstance(to_h, bool):
                return {"event_id": event_id, "action": action, "status": "malformed"}
            if to_h != step["to_h"]:
                self._fail_adjustment(job, step, "unexpected_height",
                                      {"expected": step["to_h"], "reported": to_h})
                return {"event_id": event_id, "action": action, "status": "rejected",
                        "job_id": job_id, "job_status": "failed"}
            self.conn.execute(
                "UPDATE adjustment_steps SET state='confirmed', event_id=?, note=?, updated_at=?"
                " WHERE id=?",
                (event_id, None, now(), step["id"]),
            )
            self.conn.execute(
                "UPDATE equipment SET confirmed_h=?, confirmed_event=?, confirmed_at=?, updated_at=?"
                " WHERE code=?",
                (to_h, event_id, ev.get("at") or now(), now(), station),
            )
            # 演练轮次的调姿动作：按 |delta| 从该作业预留中扣费，同一事件只扣一次
            self.power.charge_adjustment_step(job, step, event_id)
            outcome = {"event_id": event_id, "action": action, "status": "confirmed",
                       "job_id": job_id, "cmd_seq": cmd_seq, "confirmed_h": to_h}
        elif action == "adj_reject":
            reason = ev.get("reason", "rejected")
            self._fail_adjustment(job, step, reason, {
                "expected_h": ev.get("expected_h"), "actual_h": ev.get("actual_h"),
                "target_h": to_h,
            })
            outcome = {"event_id": event_id, "action": action, "status": "rejected",
                       "job_id": job_id, "cmd_seq": cmd_seq, "reason": reason,
                       "job_status": "failed"}
        else:
            return {"event_id": event_id, "action": action, "status": "ignored"}
        # 事件已在锁内持久办结：顺势推进状态机（仍在同一事务里）
        self._pump_adjustment_locked(job_id)
        return outcome

    def _fail_adjustment(self, job, step, reason, details):
        self.conn.execute(
            "UPDATE adjustment_steps SET state='rejected', note=?, updated_at=? WHERE id=?",
            (reason, now(), step["id"]),
        )
        self.conn.execute(
            "UPDATE adjustment_jobs SET status='failed', fail_reason=?, updated_at=? WHERE job_id=?",
            (json.dumps({"reason": reason, "details": details}, ensure_ascii=False),
             now(), job["job_id"]),
        )

    def _pump_adjustment_locked(self, job_id):
        """事务内推进作业，返回本次需要投递的 (message_id, station) 列表。

        - 有在途动作：结果未知，绝不推进别的动作；只把这条在途消息再投一次
          （站端按指令号幂等，重送不会重复升降）；
        - 无在途且中止中：取消未开始的前进动作，生成回退路，转入回退阶段；
        - 否则把下一个 planned 动作入队；全部确认则办结。
        """
        job = job_by_id(self.conn, job_id)
        if job is None or job["status"] in ("completed", "aborted", "failed"):
            return []
        steps = job_steps(self.conn, job_id)
        inflight = next((s for s in steps if s["state"] == "inflight"), None)
        if inflight is not None:
            msg = self.conn.execute(
                "SELECT id, station FROM messages WHERE op_id=?",
                (inflight["msg_op_id"],),
            ).fetchone()
            return [(msg["id"], msg["station"])] if msg is not None else []
        if job["status"] == "aborting":
            # 中止受理后，所有还没开始的前进动作一律取消，不再发出
            self.conn.execute(
                "UPDATE adjustment_steps SET state='canceled', note='aborted before start',"
                " updated_at=? WHERE job_id=? AND phase='forward' AND state='planned'",
                (now(), job_id),
            )
            self._create_rollback(job)
            job = job_by_id(self.conn, job_id)
            if job["status"] in ("completed", "aborted", "failed"):
                return []
        nxt = next((s for s in job_steps(self.conn, job_id)
                    if s["state"] == "planned"), None)
        if nxt is None:
            self._finish_adjustment(job)
            return []
        # 中止后只允许回退动作，任何前进动作都不得再发
        if job["abort_requested"] and nxt["phase"] == "forward":
            return []
        msg_id = self._enqueue_adj_message(job, nxt)
        return [(msg_id, nxt["support"])]

    # ---------- 消息投递 ----------

    def _station_url(self, station):
        runtime = self.conn.execute(
            "SELECT url FROM station_runtime WHERE station=?", (station,)
        ).fetchone()
        if runtime is not None and runtime["url"]:
            return runtime["url"]
        row = self.conn.execute("SELECT url FROM equipment WHERE code=?", (station,)).fetchone()
        return row["url"] if row is not None else None

    def _deliver_message(self, message_id, station, url=None):
        """尽最大努力推送一次；失败不影响本地事务，消息留在队列里可重发。"""
        row = self.conn.execute("SELECT * FROM messages WHERE id=?", (message_id,)).fetchone()
        if row is None:
            return False
        if row["status"] in ("delivered", "delivered_stale"):
            return True
        url = url or self._station_url(station)
        if url is None:
            return False
        body = json.dumps(json.loads(row["payload"]), ensure_ascii=False).encode()
        target = url.rstrip("/") + "/messages"
        try:
            req = urllib.request.Request(target, data=body, method="POST",
                                         headers={"Content-Type": "application/json"})
            with urllib.request.urlopen(req, timeout=self.http_timeout) as resp:
                raw = resp.read()
                code = resp.status
            parsed = json.loads(raw.decode()) if raw else {}
            outcome = parsed.get("outcome", "delivered")
            status = "delivered_stale" if outcome == "stale" else "delivered"
            self.conn.execute(
                "UPDATE messages SET status=?, attempts=attempts+1, last_http=?, last_error=NULL,"
                " result=?, updated_at=? WHERE id=?",
                (status, code, json.dumps(parsed, ensure_ascii=False), now(), message_id),
            )
            return True
        except urllib.error.HTTPError as exc:
            self.conn.execute(
                "UPDATE messages SET status='failed', attempts=attempts+1, last_http=?, last_error=?,"
                " next_attempt=?, updated_at=? WHERE id=?",
                (exc.code, f"HTTP {exc.code}", now(), now(), message_id),
            )
            return False
        except Exception as exc:  # 连接失败：站失联
            self.conn.execute(
                "UPDATE messages SET status='failed', attempts=attempts+1, last_http=NULL,"
                " last_error=?, next_attempt=?, updated_at=? WHERE id=?",
                (str(exc), now() + 1.0, now(), message_id),
            )
            return False

    def pump_messages(self, body):
        only = body.get("station")
        rows = self.conn.execute(
            "SELECT * FROM messages WHERE status IN ('queued','inflight','failed')"
            " AND (? IS NULL OR station=?) ORDER BY id",
            (only, only),
        ).fetchall()
        delivered, failed, fenced = [], [], []
        urls = {}
        for row in rows:
            if not self.handovers.station_delivery_allowed(row["station"]):
                # 交接期间或本台已失去控制权：旧队列消息不再由本台下发，
                # 它们归在原控制期间；新控制台凭自己的代次消息指挥站端。
                fenced.append(row["op_id"])
                continue
            url = urls.get(row["station"])
            if row["station"] not in urls:
                url = self._station_url(row["station"])
                urls[row["station"]] = url
            ok = self._deliver_message(row["id"], row["station"], url)
            (delivered if ok else failed).append(row["op_id"])
        # 重发后顺手推进调姿状态机（在途消息可能借这次重发拿到持久确认）
        job = occupying_job(self.conn)
        adj = None
        if job is not None and (only is None or only in json.loads(job["supports"])):
            adj = self._pump_adjustment(job["job_id"])
        return 200, {"attempted": len(rows), "delivered": delivered, "failed": failed,
                     "fenced": fenced,
                     "pending": len(self.list_messages(status="pending")),
                     "adjustment": adj}

    def redirect_message(self, body):
        """允许测试或运维把某站的消息改投到别的地址（如恢复后的新端口）。"""
        op_id = require_str(body.get("op_id"), "op_id")
        station = require_str(body.get("station"), "station")
        url = require_str(body.get("url"), "url")
        ctx = Context(self.conn)
        with ctx.tx():
            eq = self.conn.execute("SELECT cradle_id FROM equipment WHERE code=?", (station,)).fetchone()
            cid = eq["cradle_id"] if eq is not None else "default"
            self.handovers.require_control(cid, "redirect")
            self.conn.execute("UPDATE equipment SET url=?, updated_at=? WHERE code=?", (url, now(), station))
            self.conn.execute(
                "INSERT INTO station_runtime(station, url) VALUES (?,?)"
                " ON CONFLICT(station) DO UPDATE SET url=excluded.url",
                (station, url),
            )
        return 200, {"station": station, "url": url}

    def list_messages(self, status=None):
        rows = self.conn.execute("SELECT * FROM messages ORDER BY id").fetchall()
        views = []
        for r in rows:
            if status and status != "pending":
                continue
            if status == "pending" and r["status"] in ("delivered", "delivered_stale"):
                continue
            views.append({
                "id": r["id"], "station": r["station"], "kind": r["kind"], "op_id": r["op_id"],
                "send_seq": r["send_seq"], "permit_no": r["permit_no"], "status": r["status"],
                "attempts": r["attempts"], "last_http": r["last_http"], "last_error": r["last_error"],
                "result": json.loads(r["result"]) if r["result"] else None,
            })
        return views

    def list_events(self):
        rows = self.conn.execute("SELECT * FROM station_logs ORDER BY id").fetchall()
        return [dict(self.event_view(r), id=r["id"], station=r["station"]) for r in rows]

    # ---------- 汇总 ----------

    def list_licenses(self):
        rows = self.conn.execute("SELECT * FROM licenses ORDER BY id").fetchall()
        return [license_view(r) for r in rows]

    def license_status(self, permit_no):
        row = self.conn.execute("SELECT * FROM licenses WHERE permit_no=?", (permit_no,)).fetchone()
        if row is None:
            raise ApiError(404, "unknown_permit", f"许可 {permit_no} 不存在")
        op = self.op_status(row["current_op"]) if row["current_op"] else None
        return {"license": license_view(row), "op": op}

    def op_status(self, op_id):
        row = self.conn.execute(
            "SELECT * FROM op_log WHERE app='dispatch' AND op_id=?", (op_id,)
        ).fetchone()
        if row is None:
            raise ApiError(404, "unknown_op", f"操作号 {op_id} 不存在")
        result = json.loads(row["result"]) if row["result"] else None
        if row["title"] == "issue_license" and result and result.get("license"):
            lic = self.conn.execute(
                "SELECT * FROM licenses WHERE permit_no=?", (result["license"]["permit_no"],)
            ).fetchone()
            if lic is not None:
                result = dict(result, license=license_view(lic))
        if row["title"] == "recall_license" and result and result.get("permit_no"):
            lic = self.conn.execute(
                "SELECT * FROM licenses WHERE permit_no=?", (result["permit_no"],)
            ).fetchone()
            if lic is not None:
                result = dict(result, license=license_view(lic), license_status=lic["status"])
                if row["status"] in ("accepted", "rejected") and lic["status"] in ("shortened", "closed"):
                    result["effective"] = "accepted"
        if row["title"] == "start_adjustment" and result and result.get("job", {}).get("job_id"):
            job = job_by_id(self.conn, result["job"]["job_id"])
            if job is not None:
                result = dict(result, job=self._job_view(job))
        return {"op_id": op_id, "status": row["status"], "version": row["version"],
                "result": result}

    def full_state(self):
        supports = []
        for code in [r["code"] for r in self.conn.execute("SELECT code FROM equipment ORDER BY code")]:
            supports.append(self.support_state(code))
        job = occupying_job(self.conn)
        return {"desk": self.handovers.desk_view(),
                "supports": supports, "constraints": self.constraints(),
                "licenses": self.list_licenses(), "messages": self.list_messages(),
                "events": self.list_events(),
                "power_drill": self.power.current_summary(),
                "active_adjustment": self._job_view(job) if job is not None else None,
                "adjustments": self.list_adjustments(),
                "handovers": [self.handovers.view(r) for r in self.handovers.list_rows()]}
