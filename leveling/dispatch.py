"""调度台服务：签发/收回许可，投递消息，汇总各站回报。"""

import hashlib
import json
import time
import urllib.error
import urllib.request

from .dispatch_store import (
    all_intervals,
    available_interval,
    effective_license,
    enqueue_message,
    init_schema,
    latest_license,
    license_occupancy,
    now,
    remaining_travel,
    support_interval,
)
from .errors import ApiError
from .model import canonical_pair, intervals_summary, require_int, require_interval, require_str, worst_distance
from .ops import OpLog, canonical_fingerprint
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

    def __init__(self, conn, http_timeout=5.0):
        self.conn = conn
        self.ops = OpLog(conn, "dispatch")
        self.http_timeout = http_timeout
        init_schema(conn)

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
        raise ApiError(404, "not_found", f"无此接口：{'/'.join(parts)}")

    # ---------- 登记与查询 ----------

    def register_supports(self, body):
        op_id = require_str(body.get("op_id"), "op_id")

        def do():
            ctx = Context(self.conn)
            with ctx.tx():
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
                            "INSERT INTO equipment(code, name, url, machine_lo, machine_hi, confirmed_h, confirmed_event, confirmed_at, updated_at)"
                            " VALUES (?,?,?,?,?,?,?,?,?)",
                            (code, item.get("name"), item_url, lo, hi, h, None, now(), now()),
                        )
                        changed.append(code)
                    else:
                        self.conn.execute(
                            "UPDATE equipment SET url=COALESCE(?, url), name=COALESCE(?, name), updated_at=? WHERE code=?",
                            (item_url, item.get("name"), now(), code),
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
                    self.conn.execute(
                        "INSERT INTO constraints(a,b,max_diff) VALUES (?,?,?) "
                        "ON CONFLICT(a,b) DO UPDATE SET max_diff=excluded.max_diff",
                        (ca, cb, limit),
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
                    "op_id": m["op_id"].split(":", 1)[-1],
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
                cur = self.conn.execute(
                    "INSERT INTO licenses(support, lo, hi, base_h, permit_no, status, send_seq,"
                    " last_effect_seq, last_effect_event, current_op, created_at, updated_at)"
                    " VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                    (support, lo, hi, eq["confirmed_h"], permit_no, "issued", None,
                     0, 0, None, ts, ts),
                )
                msg_id, seq = enqueue_message(
                    self.conn, support, "issue", op_id, f"issue:{op_id}", permit_no,
                    {"op_id": f"issue:{op_id}", "kind": "issue", "permit_no": permit_no,
                     "support": support,
                     "lo": lo, "hi": hi, "base_h": eq["confirmed_h"]},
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
                           "base_lo": lic["lo"], "base_hi": lic["hi"]}
                if keep is not None:
                    payload["keep_lo"], payload["keep_hi"] = keep
                msg_op = f"{mode}:{op_id}"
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
                outcome = self._apply_event(station, ev)
                if outcome is not None:
                    applied.append(outcome)
        return 200, {"acknowledged": applied, "confirmed_h": self._confirmed_h(station)}

    def _confirmed_h(self, station):
        row = self.conn.execute("SELECT confirmed_h FROM equipment WHERE code=?", (station,)).fetchone()
        return row["confirmed_h"] if row else None

    def _insert_log(self, station, ev):
        existing = self.conn.execute(
            "SELECT 1 FROM station_logs WHERE station=? AND event_id=?", (station, ev["event_id"])
        ).fetchone()
        if existing:
            return False
        self.conn.execute(
            "INSERT INTO station_logs(station, event_id, support, from_h, to_h, permit_no, kind, at)"
            " VALUES (?,?,?,?,?,?,?,?)",
            (station, ev["event_id"], station, ev.get("from_h"), ev.get("to_h"),
             ev.get("permit_no"), ev.get("action", "move"), ev.get("at")),
        )
        return True

    def _apply_event(self, station, ev):
        if not isinstance(ev, dict) or "event_id" not in ev:
            raise ApiError(400, "invalid_event", "事件缺少 event_id")
        event_id = int(ev["event_id"])
        action = ev.get("action")
        permit_no = ev.get("permit_no")
        fresh = self._insert_log(station, ev)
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
            "SELECT * FROM messages WHERE op_id=? OR op_id=?"
            " ORDER BY id DESC LIMIT 1",
            (lic["current_op"], f"shorten:{lic['current_op']}"),
        ).fetchone()
        if row is None or row["kind"] not in ("release",):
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
        delivered, failed = [], []
        urls = {}
        for row in rows:
            url = urls.get(row["station"])
            if row["station"] not in urls:
                url = self._station_url(row["station"])
                urls[row["station"]] = url
            ok = self._deliver_message(row["id"], row["station"], url)
            (delivered if ok else failed).append(row["op_id"])
        return 200, {"attempted": len(rows), "delivered": delivered, "failed": failed,
                     "pending": len(self.list_messages(status="pending"))}

    def redirect_message(self, body):
        """允许测试或运维把某站的消息改投到别的地址（如恢复后的新端口）。"""
        op_id = require_str(body.get("op_id"), "op_id")
        station = require_str(body.get("station"), "station")
        url = require_str(body.get("url"), "url")
        ctx = Context(self.conn)
        with ctx.tx():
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
        return {"op_id": op_id, "status": row["status"], "version": row["version"],
                "result": result}

    def full_state(self):
        supports = []
        for code in [r["code"] for r in self.conn.execute("SELECT code FROM equipment ORDER BY code")]:
            supports.append(self.support_state(code))
        return {"supports": supports, "constraints": self.constraints(),
                "licenses": self.list_licenses(), "messages": self.list_messages(),
                "events": self.list_events()}
