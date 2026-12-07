"""现场站服务。

现场站只凭本地记录判断一次升降是否合法，绝不回头向调度台求证。
所有动作在本地串行受理并分配单调事件号，因此“执行缩短/结束 与 本地升降同时发生”
时，以站端实际受理的先后为准：先受理的动作先改变许可状态或高度。
每条事件都写入本地台账，向调度台回报时按事件号去重，迟到不会覆盖较新状态。
"""

import json
import threading
import time
import urllib.error
import urllib.request

from .errors import ApiError
from .model import require_int, require_interval, require_str
from .ops import OpLog
from .power_store import init_station_power_schema, station_round_balance
from .station_store import get_conf, init_schema, set_conf
from .store import Context


def now():
    return time.time()


def permit_bounds(row):
    """站端视角下该许可此刻允许的闭区间；不可用则 None。"""
    if row is None:
        return None
    if row["status"] in ("pending", "active"):
        return (row["lo"], row["hi"])
    if row["status"] == "shortened":
        return (row["keep_lo"], row["keep_hi"])
    return None


# 交接代次等控制面元数据不参与“同一指令内容”的判定：
# 同一指令的重放可能来自完整队列载荷，也可能来自测试/对账用的重建报文。
_CONTROL_METADATA_KEYS = ("epoch", "cradle_id", "controller_desk_id")


def command_fingerprint(body):
    """指令语义内容的稳定指纹；忽略跨控制期间的路由元数据。"""
    if isinstance(body, dict):
        slim = {k: v for k, v in body.items() if k not in _CONTROL_METADATA_KEYS}
        return json.dumps(slim, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return json.dumps(body, ensure_ascii=False, sort_keys=True)


def permit_view(row):
    bounds = permit_bounds(row)
    return {
        "permit_no": row["permit_no"],
        "support": row["support"],
        "lo": row["lo"],
        "hi": row["hi"],
        "base_h": row["base_h"],
        "status": row["status"],
        "bounds": list(bounds) if bounds else None,
        "keep": [row["keep_lo"], row["keep_hi"]] if row["keep_lo"] is not None else None,
        "send_seq": row["send_seq"],
        "last_seq": row["last_seq"],
        "claimed_at": row["claimed_at"],
        "closed_h": row["closed_h"],
        "stop_h": row["stop_h"],
        "recall_op": row["recall_op"],
        "epoch": row["epoch"] if "epoch" in row.keys() else 0,
    }


class StationService:
    def __init__(self, conn, http_timeout=3.0, public_url=None):
        self.conn = conn
        self.http_timeout = http_timeout
        self.public_url = public_url
        self._sync_lock = threading.RLock()
        init_schema(conn)
        init_station_power_schema(conn)
        self.ops = OpLog(conn, "station")

    # ---------- 路由 ----------

    def handle(self, method, path, query, body):
        parts = [p for p in path.split("/") if p]
        if not parts:
            if method == "GET":
                return 200, {"service": "station", "support": self.support()}
            raise ApiError(404, "not_found", "无此接口")
        head, tail = parts[0], parts[1:]
        routes = {
            ("station", ()): {"GET": self.state},
            ("station", ("reinit",)): {"POST": self.reinit},
            ("station", ("claim",)): {"POST": self.claim},
            ("station", ("move",)): {"POST": self.move},
            ("station", ("sync",)): {"POST": self.sync},
            ("station", ("power",)): {"GET": self.power_state},
            ("station", ("config",)): {"POST": self.configure},
            ("messages", ()): {"POST": self.receive_message, "GET": self.messages_get},
            ("events", ()): {"GET": self.events_get},
        }
        if head == "ops" and len(tail) == 1 and method == "GET":
            return self.op_status(tail[0])
        handler = routes.get((head, tuple(tail)), {}).get(method)
        if handler is None:
            raise ApiError(404, "not_found", f"无此接口：{'/'.join(parts)}")
        return handler(body)

    # ---------- 配置 ----------

    def support(self):
        return get_conf(self.conn, "support")

    def dispatch_url(self):
        return get_conf(self.conn, "dispatch_url")

    def control_epoch(self):
        value = get_conf(self.conn, "control_epoch", "0")
        try:
            return int(value)
        except (TypeError, ValueError):
            return 0

    def control_info(self):
        return {"control_epoch": self.control_epoch(),
                "controller_desk_id": get_conf(self.conn, "controller_desk_id"),
                "cradle_id": get_conf(self.conn, "cradle_id")}

    def height(self):
        value = get_conf(self.conn, "height")
        return int(value) if value is not None else None

    def require_configured(self):
        if not self.support() or not self.dispatch_url():
            raise ApiError(409, "not_configured", "现场站尚未配置支点或调度台地址")

    def configure(self, body):
        """运行中修改调度台地址/自身对外地址/控制权代次（换网、交接切换时使用）。"""
        changed = {}
        ctx = Context(self.conn)
        with ctx.tx():
            url = body.get("dispatch_url")
            if url is not None:
                url = require_str(url, "dispatch_url")
                set_conf(self.conn, "dispatch_url", url)
                changed["dispatch_url"] = url
            public = body.get("public_url")
            if public is not None:
                public = require_str(public, "public_url")
                self.public_url = public
                changed["public_url"] = public
            epoch = body.get("control_epoch")
            if epoch is not None:
                epoch = require_int(epoch, "control_epoch")
                if epoch < 0:
                    raise ApiError(400, "invalid_epoch", "control_epoch 不能为负")
                set_conf(self.conn, "control_epoch", epoch)
                changed["control_epoch"] = epoch
            for key, conf_key in (("controller_desk_id", "controller_desk_id"),
                                  ("cradle_id", "cradle_id")):
                value = body.get(key)
                if value is not None:
                    value = require_str(value, key)
                    set_conf(self.conn, conf_key, value)
                    changed[key] = value
        if "dispatch_url" in changed:
            self._try_sync()
        return 200, {"configured": changed, "dispatch_url": self.dispatch_url(),
                     "public_url": self.public_url, "control": self.control_info()}

    def reinit(self, body):
        """测试/换库用：本地库清空后从给定的核实高度重新开始。"""
        support = require_str(body.get("support"), "support")
        dispatch_url = require_str(body.get("dispatch_url"), "dispatch_url")
        h = require_int(body.get("h"), "h")
        ctx = Context(self.conn)
        with ctx.tx():
            for table in ("permits", "messages", "events", "op_log", "receipts",
                          "adj_commands", "power_rounds", "power_grants", "power_returns"):
                self.conn.execute(f"DELETE FROM {table}")
            for key in ("control_epoch", "controller_desk_id", "cradle_id",
                        "power_active_round"):
                self.conn.execute("DELETE FROM config WHERE key=?", (key,))
            set_conf(self.conn, "support", support)
            set_conf(self.conn, "dispatch_url", dispatch_url)
            set_conf(self.conn, "height", h)
        return 200, self.state()

    # ---------- 查询 ----------

    def state(self, body=None):
        permits = self.conn.execute("SELECT * FROM permits ORDER BY send_seq DESC").fetchall()
        return 200, {
            "station": self.support(),
            "height": self.height(),
            "dispatch_url": self.dispatch_url(),
            "control": self.control_info(),
            "power": self.power_state_payload(),
            "permits": [permit_view(p) for p in permits],
            "adjustments": self.list_adjustments(),
            "recent_events": self.list_events(limit=50),
            "unreported_events": self.unreported_events(),
        }

    # ---------- 备用供电电量（站端本地账） ----------

    def active_power_round(self):
        value = get_conf(self.conn, "power_active_round")
        return value or None

    def power_state(self, body=None):
        return 200, self.power_state_payload()

    def power_state_payload(self):
        rounds = self.conn.execute(
            "SELECT * FROM power_rounds ORDER BY created_at, round_id").fetchall()
        accounts = []
        for r in rounds:
            balance = station_round_balance(self.conn, r["round_id"])
            grants = [
                {"wire_op_id": g["wire_op_id"], "round_id": g["round_id"],
                 "amount": g["amount"], "created_at": g["created_at"]}
                for g in self.conn.execute(
                    "SELECT * FROM power_grants WHERE round_id=? ORDER BY created_at",
                    (r["round_id"],)).fetchall()
            ]
            returns = [
                {"wire_op_id": x["wire_op_id"], "round_id": x["round_id"],
                 "requested_amount": x["requested_amount"],
                 "returned_amount": x["returned_amount"], "event_id": x["event_id"],
                 "created_at": x["created_at"]}
                for x in self.conn.execute(
                    "SELECT * FROM power_returns WHERE round_id=? ORDER BY created_at",
                    (r["round_id"],)).fetchall()
            ]
            accounts.append({
                "round_id": r["round_id"], "total": r["total"], "status": r["status"],
                "granted": balance["granted"], "returned": balance["returned"],
                "consumed": balance["consumed"], "balance": balance["balance"],
                "moves": balance["moves"], "grants": grants, "returns": returns,
            })
        return {"active_round": self.active_power_round(), "rounds": accounts}

    def events_get(self, body=None):
        return 200, {"events": self.list_events(), "unreported": self.unreported_events()}

    def messages_get(self, body=None):
        return 200, {"messages": self.list_messages(), "unreported": self.unreported_events()}

    def list_events(self, limit=200):
        rows = self.conn.execute(
            "SELECT * FROM events ORDER BY id DESC LIMIT ?", (limit,)
        ).fetchall()
        return [self._event_view(r) for r in rows]

    def list_messages(self):
        rows = self.conn.execute("SELECT * FROM messages ORDER BY send_seq, op_id").fetchall()
        return [
            {
                "op_id": r["op_id"], "send_seq": r["send_seq"], "kind": r["kind"],
                "permit_no": r["permit_no"], "outcome": r["outcome"],
                "event_id": r["event_id"], "applied_at": r["applied_at"],
            }
            for r in rows
        ]

    def list_adjustments(self):
        """本机已受理的调姿动作（按作业内序号排列），供查询与重启后对账。"""
        rows = self.conn.execute(
            "SELECT * FROM adj_commands ORDER BY job_id, cmd_seq"
        ).fetchall()
        return [
            {
                "op_id": r["op_id"], "job_id": r["job_id"], "cmd_seq": r["cmd_seq"],
                "outcome": r["outcome"], "event_id": r["event_id"],
                "applied_at": r["applied_at"],
                "payload": json.loads(r["payload"]),
            }
            for r in rows
        ]

    def _event_view(self, row):
        extra = json.loads(row["extra"]) if row["extra"] else {}
        return {
            "event_id": row["id"], "action": row["action"], "permit_no": row["permit_no"],
            "from_h": row["from_h"], "to_h": row["to_h"], "at": row["at"],
            "epoch": row["epoch"] if "epoch" in row.keys() else 0,
            "reported": bool(row["reported"]), **extra,
        }

    def unreported_events(self):
        rows = self.conn.execute(
            "SELECT * FROM events WHERE reported=0 ORDER BY id"
        ).fetchall()
        return [self._event_view(r) for r in rows]

    def _new_event(self, action, permit_no, from_h, to_h, op_id=None, extra=None, epoch=0):
        cur = self.conn.execute(
            "INSERT INTO events(op_id, action, permit_no, from_h, to_h, extra, epoch, at)"
            " VALUES (?,?,?,?,?,?,?,?)",
            (op_id, action, permit_no, from_h, to_h,
             json.dumps(extra, ensure_ascii=False, sort_keys=True) if extra else None,
             int(epoch or 0), now()),
        )
        return cur.lastrowid

    # ---------- 领取 ----------

    def claim(self, body):
        self.require_configured()
        op_id = require_str(body.get("op_id"), "op_id")
        permit_no = require_str(body.get("permit_no"), "permit_no")

        def do():
            ctx = Context(self.conn)
            with ctx.tx():
                p = self.conn.execute("SELECT * FROM permits WHERE permit_no=?", (permit_no,)).fetchone()
                if p is None:
                    raise ApiError(409, "unknown_permit", "本地没有这份许可，无法领取",
                                   details={"permit_no": permit_no})
                if p["status"] in ("stopped", "stale"):
                    raise ApiError(409, "license_closed", "该许可已停用或过期",
                                   details={"permit_no": permit_no, "status": p["status"]})
                if p["status"] == "pending":
                    self.conn.execute(
                        "UPDATE permits SET status='active', claimed_at=?, updated_at=? WHERE permit_no=?",
                        (now(), now(), permit_no),
                    )
                event_id = self._new_event("claim", permit_no, self.height(), self.height(), op_id,
                                           epoch=p["epoch"] if "epoch" in p.keys() else 0)
                result = {"op_id": op_id, "permit_no": permit_no, "status": "claimed",
                          "event_id": event_id, "height": self.height()}
            return "done", result

        status, entry = self.ops.record(op_id, "claim", {"permit_no": permit_no}, do)
        self._try_sync()
        return 200, dict(entry["result"], replayed=entry["replayed"])

    # ---------- 升降 ----------

    def move(self, body):
        self.require_configured()
        op_id = require_str(body.get("op_id"), "op_id")
        target = require_int(body.get("target_h"), "target_h")
        payload = {"target_h": target}
        if body.get("permit_no") is not None:
            payload["permit_no"] = require_str(body["permit_no"], "permit_no")
        round_id_arg = body.get("round_id")
        if round_id_arg is not None:
            round_id_arg = require_str(round_id_arg, "round_id")
            payload["round_id"] = round_id_arg

        def do():
            ctx = Context(self.conn)
            with ctx.tx():
                permit_no = payload.get("permit_no")
                if permit_no is not None:
                    p = self.conn.execute("SELECT * FROM permits WHERE permit_no=?", (permit_no,)).fetchone()
                    if p is None:
                        raise ApiError(409, "unknown_permit", "本地没有该许可")
                else:
                    p = self.conn.execute(
                        "SELECT * FROM permits WHERE status IN ('active','shortened')"
                        " ORDER BY send_seq DESC LIMIT 1"
                    ).fetchone()
                bounds = permit_bounds(p)
                if bounds is None:
                    raise ApiError(409, "no_license", "当前没有可用的许可，不能升降")
                receipt = self.conn.execute(
                    "SELECT 1 FROM receipts WHERE permit_no=?", (p["permit_no"],)
                ).fetchone()
                if p["status"] == "pending" and receipt is None:
                    raise ApiError(409, "no_license", "当前没有可用的已领取许可，不能升降")
                if not (bounds[0] <= target <= bounds[1]):
                    raise ApiError(
                        409, "outside_license",
                        f"目标高度 {target} 不在许可区间内，拒绝升降",
                        details={"support": self.support(), "permit_no": p["permit_no"],
                                 "bounds": list(bounds), "target_h": target},
                    )
                current = self.height()
                # 备用供电演练：普通升降除行程许可外，还受本站已收到电量约束。
                # 电量按 |目标-当前| 整数计费；原地（变化 0）不耗电，反向照常耗。
                round_id = round_id_arg or self.active_power_round()
                energy_info = None
                energy_cost = abs(target - current)
                if round_id:
                    balance = station_round_balance(self.conn, round_id)
                    if energy_cost > balance["balance"]:
                        raise ApiError(
                            409, "power_exhausted",
                            f"本轮本站可用电量 {balance['balance']} 不足，"
                            f"本次升降需要 {energy_cost}（高度变化绝对值），拒绝动作",
                            details={"support": self.support(), "round_id": round_id,
                                     "balance": balance["balance"], "energy_cost": energy_cost,
                                     "from_h": current, "target_h": target})
                    energy_info = {"round_id": round_id, "energy_cost": energy_cost,
                                   "power_balance_after": balance["balance"] - energy_cost}
                set_conf(self.conn, "height", target)
                extra = {"round_id": round_id, "energy_cost": energy_cost} if round_id else None
                event_id = self._new_event("move", p["permit_no"], current, target, op_id,
                                           extra=extra,
                                           epoch=p["epoch"] if "epoch" in p.keys() else 0)
                result = {"op_id": op_id, "permit_no": p["permit_no"], "status": "moved",
                          "height": target, "from_h": current, "to_h": target, "event_id": event_id}
                if energy_info is not None:
                    result["power"] = energy_info
            return "done", result

        status, entry = self.ops.record(op_id, "move", payload, do)
        self._try_sync()
        return 200, dict(entry["result"], replayed=entry["replayed"])

    # ---------- 接收调度台消息 ----------

    @staticmethod
    def _message_epoch(body):
        epoch = body.get("epoch") if isinstance(body, dict) else None
        if isinstance(epoch, bool) or not isinstance(epoch, int):
            return None
        return epoch

    def _observe_epoch(self, epoch, body):
        """消息携带的代次也是控制切换的证据：见到更高代次就前进本地闸门。"""
        cur = self.control_epoch()
        if epoch is not None and epoch > cur:
            set_conf(self.conn, "control_epoch", epoch)
            cur = epoch
        if isinstance(body, dict):
            if body.get("controller_desk_id"):
                set_conf(self.conn, "controller_desk_id", str(body["controller_desk_id"]))
            if body.get("cradle_id"):
                set_conf(self.conn, "cradle_id", str(body["cradle_id"]))
        return cur

    def receive_message(self, body):
        self.require_configured()
        op_id = require_str(body.get("op_id"), "op_id")
        kind = require_str(body.get("kind"), "kind")
        send_seq = require_int(body.get("send_seq"), "send_seq")
        permit_no = body.get("permit_no")
        if permit_no is not None:
            permit_no = require_str(permit_no, "permit_no")
        msg_epoch = self._message_epoch(body)
        cur_epoch = self.control_epoch()
        if msg_epoch is not None and cur_epoch > 0 and msg_epoch < cur_epoch:
            # 旧控制期间的迟到指令：代次闸门直接判 stale，不碰许可/高度/作业台账。
            return 200, {"op_id": op_id, "kind": kind, "outcome": "stale_epoch",
                          "replayed": False, "stale": True,
                          "msg_epoch": msg_epoch, "control_epoch": cur_epoch}
        if msg_epoch is not None:
            self._observe_epoch(msg_epoch, body)
        if kind == "adj_move":
            # 调姿动作走独立台账：同一指令号重送必须回放原结果、绝不重复升降。
            # 本地落库在事务内完成，HTTP 回报放到事务提交之后。
            ctx = Context(self.conn)
            with ctx.tx():
                existing = self.conn.execute(
                    "SELECT * FROM adj_commands WHERE op_id=?", (op_id,)
                ).fetchone()
                if existing is not None:
                    stored = json.loads(existing["payload"])
                    if command_fingerprint(stored) != command_fingerprint(body):
                        raise ApiError(409, "op_id_conflict",
                                       "同一调姿指令号被用于不同内容，已拒绝",
                                       details={"op_id": op_id})
                    response = {"op_id": op_id, "kind": kind,
                                "outcome": existing["outcome"],
                                "event_id": existing["event_id"], "replayed": True}
                else:
                    outcome, event_id = self._apply_adj_move(body)
                    self.conn.execute(
                        "INSERT INTO adj_commands(op_id, job_id, cmd_seq, payload, outcome,"
                        " event_id, epoch, applied_at)"
                        " VALUES (?,?,?,?,?,?,?,?)",
                        (op_id, require_str(body.get("job_id"), "job_id"),
                         require_int(body.get("cmd_seq"), "cmd_seq"),
                         json.dumps(body, ensure_ascii=False, sort_keys=True),
                         outcome, event_id,
                         msg_epoch if msg_epoch is not None else 0, now()),
                    )
                    response = {"op_id": op_id, "kind": kind, "outcome": outcome,
                                "event_id": event_id, "replayed": False}
            self._try_sync()
            return 200, response
        ctx = Context(self.conn)
        with ctx.tx():
            existing = self.conn.execute("SELECT * FROM messages WHERE op_id=?", (op_id,)).fetchone()
            if existing is not None:
                stored = json.loads(existing["payload"])
                if command_fingerprint(stored) != command_fingerprint(body):
                    raise ApiError(409, "op_id_conflict",
                                   "同一消息号被用于不同内容，已拒绝",
                                   details={"op_id": op_id})
                return 200, {"op_id": op_id, "outcome": existing["outcome"],
                             "event_id": existing["event_id"], "kind": existing["kind"],
                             "replayed": True}
            if kind == "issue":
                outcome, event_id = self._apply_issue(send_seq, body)
            elif kind in ("release", "end"):
                outcome, event_id = self._apply_recall(op_id, kind, send_seq, permit_no, body)
            elif kind == "power_round_begin":
                outcome, event_id = self._apply_power_begin(body)
            elif kind == "power_grant":
                outcome, event_id = self._apply_power_grant(op_id, body)
            elif kind == "power_return":
                outcome, event_id = self._apply_power_return(op_id, body)
            elif kind == "power_round_end":
                outcome, event_id = self._apply_power_round_end(body)
            else:
                raise ApiError(400, "unknown_kind", f"未知消息类型 {kind}")
            self.conn.execute(
                "INSERT INTO messages(op_id, send_seq, kind, permit_no, payload, outcome, event_id, applied_at)"
                " VALUES (?,?,?,?,?,?,?,?)",
                (op_id, send_seq, kind, permit_no,
                 json.dumps(body, ensure_ascii=False, sort_keys=True), outcome, event_id, now()),
            )
            response = {"op_id": op_id, "kind": kind, "outcome": outcome,
                        "event_id": event_id, "replayed": False}
        self._try_sync()
        return 200, response

    def _apply_adj_move(self, body):
        """本地串行、持久地执行一次调姿动作；任何拒绝都不改变高度。"""
        support = require_str(body.get("support"), "support")
        if support != self.support():
            return "wrong_station", None
        job_id = require_str(body.get("job_id"), "job_id")
        cmd_seq = require_int(body.get("cmd_seq"), "cmd_seq")
        target = require_int(body.get("to_h"), "to_h")
        expected = body.get("from_h")
        max_step = require_int(body.get("max_step"), "max_step")
        if max_step <= 0:
            raise ApiError(400, "invalid_max_step", "单次最大变化量必须为正整数")
        epoch = self._message_epoch(body) or 0
        current = self.height()
        # 同一作业同一控制代次里更晚的动作已经受理：迟到的旧动作不得再动支点。
        # 跨代次的同号作业（两台用了相同调姿操作号）按 epoch 隔离，互不判定为旧动作。
        newer = self.conn.execute(
            "SELECT 1 FROM adj_commands WHERE job_id=? AND epoch=? AND cmd_seq > ?",
            (job_id, epoch, cmd_seq),
        ).fetchone()
        if newer is not None:
            return "stale", None
        eq_lo, eq_hi = body.get("machine_lo"), body.get("machine_hi")
        if eq_lo is not None and eq_hi is not None:
            if not (int(eq_lo) <= target <= int(eq_hi)):
                event_id = self._new_event(
                    "adj_reject", None, current, current,
                    extra={"job_id": job_id, "cmd_seq": cmd_seq, "reason": "outside_machine_range",
                           "target_h": target}, epoch=epoch,
                )
                return "outside_machine_range", event_id
        if expected is not None and int(expected) != current:
            # 开工高度对不上：拒绝并保持原地，由调度台对账，不能凭指令硬扳
            event_id = self._new_event(
                "adj_reject", None, current, current,
                extra={"job_id": job_id, "cmd_seq": cmd_seq, "reason": "height_mismatch",
                       "expected_h": int(expected), "actual_h": current, "target_h": target},
                epoch=epoch,
            )
            return "height_mismatch", event_id
        delta = target - current
        if delta == 0 or abs(delta) > max_step:
            event_id = self._new_event(
                "adj_reject", None, current, current,
                extra={"job_id": job_id, "cmd_seq": cmd_seq, "reason": "bad_step",
                       "delta": delta, "max_step": max_step, "target_h": target},
                epoch=epoch,
            )
            return "bad_step", event_id
        set_conf(self.conn, "height", target)
        event_id = self._new_event(
            "adj_move", None, current, target,
            extra={"job_id": job_id, "cmd_seq": cmd_seq, "op_id": body.get("op_id")},
            epoch=epoch,
        )
        return "moved", event_id

    def _apply_issue(self, send_seq, body):
        permit_no = require_str(body.get("permit_no"), "permit_no")
        support = require_str(body.get("support"), "support")
        if support != self.support():
            return "wrong_station", None
        epoch = self._message_epoch(body) or 0
        lo, hi = require_interval(body.get("lo"), body.get("hi"), "license")
        base_h = int(body.get("base_h"))
        existing = self.conn.execute(
            "SELECT * FROM permits WHERE permit_no=?", (permit_no,)).fetchone()
        if existing is not None:
            old_epoch = existing["epoch"] if "epoch" in existing.keys() else 0
            if epoch and old_epoch and epoch < old_epoch:
                return "stale_epoch", None
            if epoch and old_epoch and epoch > old_epoch:
                # 新控制期间、两台用了相同操作号与区间 -> 许可号相同：
                # 按新期间重建这份许可副本；旧期间的升降/收回台账仍在 events/messages 里。
                self.conn.execute(
                    "UPDATE permits SET support=?, lo=?, hi=?, base_h=?, status='pending',"
                    " keep_lo=NULL, keep_hi=NULL, send_seq=?, last_seq=0, claimed_at=NULL,"
                    " closed_h=NULL, stop_h=NULL, recall_op=NULL, epoch=?, updated_at=?"
                    " WHERE permit_no=?",
                    (support, lo, hi, base_h, send_seq, epoch, now(), permit_no),
                )
                self.conn.execute(
                    "INSERT OR IGNORE INTO receipts(permit_no, at) VALUES (?,?)",
                    (permit_no, now()))
                return "applied", None
            return "duplicate", None
        newer = self.conn.execute(
            "SELECT 1 FROM permits WHERE support=? AND send_seq > ?"
            " AND status NOT IN ('stopped', 'stale_refused')",
            (support, send_seq),
        ).fetchone()
        if newer is not None:
            # 更晚签发的许可已经生效，迟到的旧签发不得把它顶掉
            return "stale", None
        self.conn.execute(
            "INSERT INTO permits(permit_no, support, lo, hi, base_h, status, send_seq, last_seq,"
            " epoch, updated_at) VALUES (?,?,?,?,?, 'pending', ?, 0, ?, ?)",
            (permit_no, support, lo, hi, base_h, send_seq, epoch, now()),
        )
        # 签发消息本身就是站端关于许可的证据：它已到达。领取只是把状态推到 active；
        # 若调度台先收到升降回执再收到领取回执，两份回家也都会各自对账。
        self.conn.execute(
            "INSERT OR IGNORE INTO receipts(permit_no, at) VALUES (?,?)", (permit_no, now())
        )
        return "applied", None

    def _apply_recall(self, op_id, kind, send_seq, permit_no, body):
        p = self.conn.execute("SELECT * FROM permits WHERE permit_no=?", (permit_no,)).fetchone()
        if p is None:
            return "unknown_permit", None
        p_epoch = p["epoch"] if "epoch" in p.keys() else 0
        msg_epoch = self._message_epoch(body) or 0
        if msg_epoch and p_epoch and msg_epoch < p_epoch:
            return "stale_epoch", None
        if p["status"] in ("stopped", "stale"):
            return "stale", None
        if send_seq <= p["last_seq"]:
            return "stale", None
        current = self.height()
        if kind == "release":
            keep_lo, keep_hi = require_interval(body.get("keep_lo"), body.get("keep_hi"), "keep")
            if not (keep_lo <= current <= keep_hi):
                # 实际高度不在要保留的区间：拒绝，原许可原样保留
                event_id = self._new_event(
                    "shorten_refuse", permit_no, current, current,
                    extra={"keep": [keep_lo, keep_hi], "actual_h": current,
                           "dispatch_seq": send_seq, "op_id": op_id}, epoch=p_epoch,
                )
                self.conn.execute(
                    "UPDATE permits SET last_seq=?, recall_op=?, updated_at=? WHERE permit_no=?",
                    (send_seq, op_id, now(), permit_no),
                )
                return "shorten_refuse", event_id
            self.conn.execute(
                "UPDATE permits SET status='shortened', keep_lo=?, keep_hi=?, last_seq=?, recall_op=?,"
                " claimed_at=COALESCE(claimed_at, ?), updated_at=? WHERE permit_no=?",
                (keep_lo, keep_hi, send_seq, op_id, now(), now(), permit_no),
            )
            event_id = self._new_event(
                "shorten_ack", permit_no, current, current,
                extra={"keep_lo": keep_lo, "keep_hi": keep_hi, "actual_h": current,
                       "dispatch_seq": send_seq, "op_id": op_id}, epoch=p_epoch,
            )
            return "shortened", event_id
        # 结束许可：就地停住，之后的升降会在本地被拒
        self.conn.execute(
            "UPDATE permits SET status='stopped', stop_h=?, last_seq=?, recall_op=?, updated_at=? WHERE permit_no=?",
            (current, send_seq, op_id, now(), permit_no),
        )
        event_id = self._new_event(
            "end_ack", permit_no, current, current,
            extra={"end_h": current, "dispatch_seq": send_seq, "op_id": op_id}, epoch=p_epoch,
        )
        return "stopped", event_id

    # ---------- 备用供电演练消息 ----------

    def _upsert_power_round(self, round_id, total=None, status="active"):
        ts = now()
        self.conn.execute(
            "INSERT INTO power_rounds(round_id, total, status, created_at, updated_at)"
            " VALUES (?,?,?,?,?)"
            " ON CONFLICT(round_id) DO UPDATE SET status=excluded.status,"
            " total=COALESCE(excluded.total, power_rounds.total), updated_at=excluded.updated_at",
            (round_id, total, status, ts, ts),
        )

    def _apply_power_begin(self, body):
        round_id = require_str(body.get("round_id"), "round_id")
        total = body.get("total")
        if total is not None:
            total = require_int(total, "total")
            if total <= 0:
                raise ApiError(400, "invalid_total", "演练总电量必须是正整数")
        self._upsert_power_round(round_id, total=total, status="active")
        set_conf(self.conn, "power_active_round", round_id)
        return "begun", None

    def _apply_power_grant(self, wire_op_id, body):
        round_id = require_str(body.get("round_id"), "round_id")
        amount = require_int(body.get("amount"), "amount")
        if amount <= 0:
            raise ApiError(400, "invalid_amount", "拨款电量必须是正整数")
        self._upsert_power_round(round_id, total=body.get("total"), status="active")
        # 同一站端消息号重送在 receive_message 上层已回放；这里再用主键兜底。
        self.conn.execute(
            "INSERT OR IGNORE INTO power_grants(wire_op_id, round_id, amount, created_at)"
            " VALUES (?,?,?,?)",
            (wire_op_id, round_id, amount, now()),
        )
        set_conf(self.conn, "power_active_round", round_id)
        return "granted", None

    def _apply_power_return(self, wire_op_id, body):
        """受理交还：以受理瞬间本地实际未用电量为准，随后该份额不能再花。"""
        round_id = require_str(body.get("round_id"), "round_id")
        requested = body.get("amount")
        if requested is not None:
            requested = require_int(requested, "amount")
            if requested <= 0:
                raise ApiError(400, "invalid_amount", "交还电量必须是正整数或省略")
        self._upsert_power_round(round_id, status="active")
        balance = station_round_balance(self.conn, round_id)
        unused = balance["balance"]
        wanted = requested if requested is not None else unused
        returned = min(wanted, unused) if wanted > 0 else 0
        epoch = self._message_epoch(body) or 0
        self.conn.execute(
            "INSERT INTO power_returns(wire_op_id, round_id, requested_amount,"
            " returned_amount, event_id, created_at) VALUES (?,?,?,?,NULL,?)",
            (wire_op_id, round_id, requested, returned, now()),
        )
        event_id = self._new_event(
            "power_return_ack", None, self.height(), self.height(),
            op_id=wire_op_id,
            extra={"round_id": round_id,
                   "return_op_id": body.get("return_op_id"),
                   "wire_op_id": wire_op_id,
                   "requested_amount": requested,
                   "returned_amount": returned,
                   "unused_before": unused},
            epoch=epoch,
        )
        self.conn.execute(
            "UPDATE power_returns SET event_id=? WHERE wire_op_id=?",
            (event_id, wire_op_id),
        )
        # 交还是否把本轮额度清零都不改变“当前演练轮”的指向；剩余额度仍可继续微调。
        set_conf(self.conn, "power_active_round", round_id)
        return "returned", event_id

    def _apply_power_round_end(self, body):
        round_id = require_str(body.get("round_id"), "round_id")
        self._upsert_power_round(round_id, status="ended")
        if self.active_power_round() == round_id:
            set_conf(self.conn, "power_active_round", "")
        return "ended", None

    # ---------- 回报调度台 ----------

    def _try_sync(self):
        """把本地台账里未回报的事件推给调度台；失败就留着，下次再试。

        同步期间持锁，避免并发请求在读取了旧台账之后又把新事件标成“已回报”。
        """
        with self._sync_lock:
            self._sync_locked()

    def _sync_locked(self):
        rows = self.conn.execute("SELECT * FROM events WHERE reported=0 ORDER BY id").fetchall()
        if not rows:
            return
        events = []
        for r in rows:
            extra = json.loads(r["extra"]) if r["extra"] else {}
            event = {"event_id": r["id"], "action": r["action"], "permit_no": r["permit_no"],
                     "from_h": r["from_h"], "to_h": r["to_h"], "at": r["at"],
                     "epoch": r["epoch"] if "epoch" in r.keys() else 0}
            for key in ("end_h", "keep_lo", "keep_hi", "reason",
                        "job_id", "cmd_seq", "expected_h", "actual_h",
                        "round_id", "returned_amount", "requested_amount",
                        "return_op_id", "wire_op_id", "energy_cost"):
                if key in extra:
                    event[key] = extra[key]
            events.append(event)
        url = self.dispatch_url().rstrip("/") + "/reports"
        body = json.dumps({"station": self.support(), "url": self.public_url, "events": events},
                          ensure_ascii=False).encode()
        try:
            req = urllib.request.Request(url, data=body, method="POST",
                                         headers={"Content-Type": "application/json"})
            with urllib.request.urlopen(req, timeout=self.http_timeout) as resp:
                result = json.loads(resp.read().decode() or "{}")
        except (urllib.error.URLError, OSError, ValueError):
            return
        acked = {a["event_id"] for a in (result.get("acknowledged") or [])}
        ctx = Context(self.conn)
        with ctx.tx():
            for event_id in acked:
                self.conn.execute("UPDATE events SET reported=1 WHERE id=?", (event_id,))

    def op_status(self, op_id):
        row = self.conn.execute(
            "SELECT * FROM op_log WHERE app='station' AND op_id=?", (op_id,)
        ).fetchone()
        if row is None:
            raise ApiError(404, "unknown_op", f"操作号 {op_id} 不存在")
        return 200, {"op_id": op_id, "status": row["status"], "version": row["version"],
                     "result": json.loads(row["result"]) if row["result"] else None}

    def sync(self, body):
        """调度台主动索取时，站端再推一次未回报事件。"""
        self._try_sync()
        return 200, {"unreported": self.unreported_events(), "height": self.height()}
