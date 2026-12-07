"""备用供电演练：双方数据库的电量台账结构与守恒计算。

演练是**按轮次（round）隔离**的：调度台登记一轮总电量 ``total``，每轮有自己的
拨款（grant）、交还（return）与实际扣费（charge）台账；现场站也按 ``round_id``
保存收到的额度、已确认交还量与本地实耗。任何重试/重启/乱序都凭幂等键与
``(station, event_id)`` 去重，绝不会把上一轮的扣费带进新一轮。

电量守恒（调度台视角，任一时刻）::

    total = 可立即分配 allocatable
          + 已确认实耗 confirmed_consumed（普通升降 + 调姿动作）
          + 仍在站端占用 station_held（拨款 - 已确认交还 - 已确认普通实耗）
          + 作业预留占用 job_hold（预留 - 作业已确认实耗，未释放部分）

“交还已生效”只以调度台持久写入的 ``power_return_ack`` 为准：交还请求已投递、
站端已本地受理、甚至 HTTP 响应已回来，只要确认回报没入库，对应电量仍计在
``station_held``，不会回到 ``allocatable``。
"""

import json

from .handover_store import add_column

# ---------- 调度台库 ----------

DISPATCH_POWER_SCHEMA = """
CREATE TABLE IF NOT EXISTS power_rounds (
  round_id TEXT PRIMARY KEY,
  op_id TEXT NOT NULL UNIQUE,
  cradle_id TEXT NOT NULL DEFAULT 'default',
  epoch INTEGER NOT NULL DEFAULT 1,
  total INTEGER NOT NULL,
  status TEXT NOT NULL,              -- active / ended
  end_op_id TEXT,
  started_at REAL NOT NULL,
  ended_at REAL
);
CREATE TABLE IF NOT EXISTS power_grants (
  grant_id TEXT PRIMARY KEY,
  round_id TEXT NOT NULL,
  station TEXT NOT NULL,
  op_id TEXT NOT NULL UNIQUE,        -- 值班员操作号（dispatch op_log 同键）
  wire_op_id TEXT NOT NULL UNIQUE,   -- 带代次/类型前缀的站端消息身份
  amount INTEGER NOT NULL,
  message_id INTEGER,
  created_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS power_grants_round_station
  ON power_grants(round_id, station);
CREATE TABLE IF NOT EXISTS power_returns (
  return_id TEXT PRIMARY KEY,
  round_id TEXT NOT NULL,
  station TEXT NOT NULL,
  op_id TEXT NOT NULL UNIQUE,
  wire_op_id TEXT NOT NULL UNIQUE,
  requested_amount INTEGER,          -- NULL/0 表示交还当时全部未用
  accepted_amount INTEGER,           -- 站端受理时按实际未用确定的交还量
  status TEXT NOT NULL,              -- pending / accepted
  ack_event_id INTEGER,
  message_id INTEGER,
  created_at REAL NOT NULL,
  accepted_at REAL
);
CREATE INDEX IF NOT EXISTS power_returns_round_station
  ON power_returns(round_id, station);
-- 每次实际升降一条扣费，UNIQUE(station, event_id) 保证同一动作只扣一次。
CREATE TABLE IF NOT EXISTS power_energy_charges (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  round_id TEXT NOT NULL,
  station TEXT NOT NULL,
  event_id INTEGER NOT NULL,
  source TEXT NOT NULL,              -- normal（普通升降）/ adjustment（调姿动作）
  job_id TEXT,
  cost INTEGER NOT NULL,             -- = |to_h - from_h|
  from_h INTEGER,
  to_h INTEGER,
  created_at REAL NOT NULL,
  UNIQUE (station, event_id)
);
CREATE INDEX IF NOT EXISTS power_charges_round ON power_energy_charges(round_id);
CREATE TABLE IF NOT EXISTS power_job_reserves (
  job_id TEXT PRIMARY KEY,
  round_id TEXT NOT NULL,
  forward_cost INTEGER NOT NULL,     -- 所选方案走到终点的正向外耗之和
  required INTEGER NOT NULL,         -- 开工预留 = forward_cost + 全量逆序回退最坏值
  released_at REAL,
  release_op_id TEXT,
  created_at REAL NOT NULL
);
"""

# ---------- 现场站库 ----------

STATION_POWER_SCHEMA = """
CREATE TABLE IF NOT EXISTS power_rounds (
  round_id TEXT PRIMARY KEY,
  total INTEGER,
  status TEXT NOT NULL DEFAULT 'active',  -- active / ended（站端视角）
  created_at REAL NOT NULL,
  updated_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS power_grants (
  wire_op_id TEXT PRIMARY KEY,       -- 站端 messages.op_id，重送回放不重复入账
  round_id TEXT NOT NULL,
  amount INTEGER NOT NULL,
  created_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS power_returns (
  wire_op_id TEXT PRIMARY KEY,
  round_id TEXT NOT NULL,
  requested_amount INTEGER,
  returned_amount INTEGER NOT NULL,  -- 受理当时实际未用电量
  event_id INTEGER,                  -- 本地 power_return_ack 事件号
  created_at REAL NOT NULL
);
"""


def init_dispatch_power_schema(conn):
    conn.executescript(DISPATCH_POWER_SCHEMA)
    # 回报台账补上轮次列：普通升降事件据此归属本轮并扣费。
    add_column(conn, "station_logs", "round_id", "TEXT")


def init_station_power_schema(conn):
    conn.executescript(STATION_POWER_SCHEMA)


# ---------- 现场站本地额度 ----------

def _drill_move_costs(conn, round_id):
    """该轮本地普通升降台账的实耗明细与总量（只统计带 round_id 的 move 事件）。"""
    total = 0
    rows = []
    for r in conn.execute(
        "SELECT id, from_h, to_h, extra FROM events WHERE action='move' ORDER BY id"
    ).fetchall():
        try:
            extra = json.loads(r["extra"]) if r["extra"] else {}
        except ValueError:
            extra = {}
        if extra.get("round_id") != round_id:
            continue
        cost = abs(int(r["to_h"]) - int(r["from_h"]))
        total += cost
        rows.append({"event_id": r["id"], "from_h": r["from_h"],
                     "to_h": r["to_h"], "cost": cost})
    return total, rows


def station_round_balance(conn, round_id):
    """站端视角某轮当前未用电量 = 已拨 - 已交还 - 已实际升降消耗。

    全部来自本地持久台账，进程重启后不变；同一操作号重放走 OpLog 回放，
    不会第二次插入 move 事件，因此余额不会被重复扣减。
    """
    granted = conn.execute(
        "SELECT COALESCE(SUM(amount),0) AS s FROM power_grants WHERE round_id=?",
        (round_id,),
    ).fetchone()["s"]
    returned = conn.execute(
        "SELECT COALESCE(SUM(returned_amount),0) AS s FROM power_returns WHERE round_id=?",
        (round_id,),
    ).fetchone()["s"]
    spent, moves = _drill_move_costs(conn, round_id)
    return {
        "round_id": round_id,
        "granted": int(granted),
        "returned": int(returned),
        "consumed": int(spent),
        "balance": int(granted - returned - spent),
        "moves": moves,
    }


# ---------- 调度台守恒核算 ----------

def _sum(conn, sql, args=()):
    row = conn.execute(sql, args).fetchone()
    return int(row["s"] or 0)


def compute_accounting(conn, round_row):
    """计算一轮演练的四个电量桶与分站占用；调用方须已持有连接/事务。"""
    rid = round_row["round_id"]
    total = int(round_row["total"])

    consumed_normal = _sum(
        conn,
        "SELECT COALESCE(SUM(cost),0) AS s FROM power_energy_charges"
        " WHERE round_id=? AND source='normal'", (rid,))
    consumed_jobs = _sum(
        conn,
        "SELECT COALESCE(SUM(cost),0) AS s FROM power_energy_charges"
        " WHERE round_id=? AND source='adjustment'", (rid,))
    consumed_confirmed = consumed_normal + consumed_jobs

    granted_by = {
        r["station"]: int(r["s"] or 0)
        for r in conn.execute(
            "SELECT station, COALESCE(SUM(amount),0) AS s FROM power_grants"
            " WHERE round_id=? GROUP BY station", (rid,)).fetchall()
    }
    returned_by = {
        r["station"]: int(r["s"] or 0)
        for r in conn.execute(
            "SELECT station, COALESCE(SUM(accepted_amount),0) AS s FROM power_returns"
            " WHERE round_id=? AND status='accepted' GROUP BY station", (rid,)).fetchall()
    }
    normal_charged_by = {
        r["station"]: int(r["s"] or 0)
        for r in conn.execute(
            "SELECT station, COALESCE(SUM(cost),0) AS s FROM power_energy_charges"
            " WHERE round_id=? AND source='normal' GROUP BY station", (rid,)).fetchall()
    }
    stations = sorted(set(granted_by) | set(returned_by) | set(normal_charged_by))
    station_held_by = {}
    for code in stations:
        held = granted_by.get(code, 0) - returned_by.get(code, 0) - normal_charged_by.get(code, 0)
        station_held_by[code] = held
    occupied_at_stations = sum(station_held_by.values())

    job_hold_by = {}
    occupied_by_jobs = 0
    for res in conn.execute(
        "SELECT * FROM power_job_reserves WHERE round_id=? ORDER BY created_at", (rid,)
    ).fetchall():
        if res["released_at"] is not None:
            continue
        consumed_job = _sum(
            conn,
            "SELECT COALESCE(SUM(cost),0) AS s FROM power_energy_charges"
            " WHERE round_id=? AND source='adjustment' AND job_id=?",
            (rid, res["job_id"]))
        hold = int(res["required"]) - consumed_job
        job_hold_by[res["job_id"]] = hold
        occupied_by_jobs += hold

    allocatable = total - consumed_confirmed - occupied_at_stations - occupied_by_jobs
    return {
        "total": total,
        "allocatable": allocatable,
        "confirmed_consumed": consumed_confirmed,
        "consumed_normal": consumed_normal,
        "consumed_by_jobs": consumed_jobs,
        "occupied_at_stations": occupied_at_stations,
        "occupied_by_jobs": occupied_by_jobs,
        "station_held": station_held_by,
        "job_hold": job_hold_by,
        "conservation_ok": allocatable + consumed_confirmed
        + occupied_at_stations + occupied_by_jobs == total,
    }


def forward_energy_cost(actions):
    """正向方案总耗：每个动作按高度变化绝对值计费（升降都耗，含反向）。"""
    return sum(abs(int(a["delta"])) for a in actions)
