"""调度台数据库：设备、约束、许可（行程占用）、出站消息、现场站回报。"""

import json
import time

from .errors import ApiError

SCHEMA = """
CREATE TABLE IF NOT EXISTS equipment (
  code TEXT PRIMARY KEY,
  name TEXT,
  url TEXT,
  machine_lo INTEGER NOT NULL,
  machine_hi INTEGER NOT NULL,
  confirmed_h INTEGER NOT NULL,
  confirmed_event INTEGER,
  confirmed_at REAL,
  cradle_id TEXT NOT NULL DEFAULT 'default',
  control_epoch INTEGER NOT NULL DEFAULT 1,
  updated_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS constraints (
  a TEXT NOT NULL,
  b TEXT NOT NULL,
  max_diff INTEGER NOT NULL,
  cradle_id TEXT NOT NULL DEFAULT 'default',
  PRIMARY KEY (a, b)
);
CREATE TABLE IF NOT EXISTS licenses (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  support TEXT NOT NULL,
  lo INTEGER NOT NULL,
  hi INTEGER NOT NULL,
  base_h INTEGER NOT NULL,
  permit_no TEXT NOT NULL UNIQUE,
  status TEXT NOT NULL,
  send_seq INTEGER,
  last_effect_seq INTEGER NOT NULL DEFAULT 0,
  last_effect_event INTEGER NOT NULL DEFAULT 0,
  current_op TEXT,
  keep_lo INTEGER,
  keep_hi INTEGER,
  claimed_at REAL,
  closed_h INTEGER,
  closed_event INTEGER,
  note TEXT,
  cradle_id TEXT NOT NULL DEFAULT 'default',
  epoch INTEGER NOT NULL DEFAULT 1,
  created_at REAL NOT NULL,
  updated_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS licenses_support ON licenses(support, id);
CREATE TABLE IF NOT EXISTS messages (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  station TEXT NOT NULL,
  kind TEXT NOT NULL,
  op_id TEXT NOT NULL UNIQUE,
  send_seq INTEGER NOT NULL,
  permit_no TEXT,
  payload TEXT NOT NULL,
  status TEXT NOT NULL,
  attempts INTEGER NOT NULL DEFAULT 0,
  next_attempt REAL NOT NULL DEFAULT 0,
  last_http INTEGER,
  last_error TEXT,
  result TEXT,
  created_at REAL NOT NULL,
  updated_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS messages_station ON messages(station, id);
CREATE TABLE IF NOT EXISTS station_logs (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  station TEXT NOT NULL,
  event_id INTEGER NOT NULL,
  support TEXT NOT NULL,
  from_h INTEGER,
  to_h INTEGER,
  permit_no TEXT,
  kind TEXT NOT NULL DEFAULT 'move',
  control_epoch INTEGER NOT NULL DEFAULT 1,
  at REAL,
  UNIQUE (station, event_id)
);
CREATE TABLE IF NOT EXISTS station_runtime (
  station TEXT PRIMARY KEY,
  url TEXT,
  last_contact REAL,
  last_error TEXT,
  next_seq INTEGER NOT NULL DEFAULT 1,
  last_event INTEGER NOT NULL DEFAULT 0,
  reflected_at REAL
);
CREATE TABLE IF NOT EXISTS adjustment_jobs (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  job_id TEXT NOT NULL UNIQUE,
  op_id TEXT NOT NULL UNIQUE,
  status TEXT NOT NULL,            -- executing/aborting/rolling_back/failed/completed/aborted
  supports TEXT NOT NULL,          -- JSON：参与支点顺序
  targets TEXT NOT NULL,           -- JSON：{support: target_h}
  max_steps TEXT NOT NULL,         -- JSON：{support: max_step}
  start_heights TEXT NOT NULL,     -- JSON：{support: confirmed_h at start}
  frozen TEXT NOT NULL,            -- JSON：开工快照（机械限位/约束/未参与占用/邻居）
  plan TEXT,                       -- JSON：规划动作序列
  abort_requested INTEGER NOT NULL DEFAULT 0,
  abort_op_id TEXT,
  fail_reason TEXT,
  cradle_id TEXT NOT NULL DEFAULT 'default',
  epoch INTEGER NOT NULL DEFAULT 1,
  created_at REAL NOT NULL,
  updated_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS adjustment_steps (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  job_id TEXT NOT NULL,
  step_no INTEGER NOT NULL,        -- 作业内全局单调序号（前进与回退统一编号）
  phase TEXT NOT NULL,             -- forward / rollback
  support TEXT NOT NULL,
  from_h INTEGER NOT NULL,
  to_h INTEGER NOT NULL,
  delta INTEGER NOT NULL,
  max_step INTEGER NOT NULL,
  msg_op_id TEXT,
  send_seq INTEGER,
  state TEXT NOT NULL DEFAULT 'planned',  -- planned/inflight/confirmed/rejected
  event_id INTEGER,
  note TEXT,
  updated_at REAL NOT NULL,
  UNIQUE (job_id, step_no)
);
CREATE INDEX IF NOT EXISTS adj_steps_job ON adjustment_steps(job_id, step_no);
"""


ACTIVE_JOB_STATUSES = ("executing", "aborting", "rolling_back")
# 失败的作业仍占着参与点（实际姿态待对账），要等值班员中止并回退后才释放
OCCUPYING_JOB_STATUSES = ("executing", "aborting", "rolling_back", "failed")
TERMINAL_JOB_STATUSES = ("failed", "completed", "aborted")


def init_schema(conn):
    conn.executescript(SCHEMA)


def now():
    return time.time()


def enqueue_message(conn, station, kind, op_id, msg_op_id, permit_no, payload):
    """为某站分配单调发送序号并入队；返回消息行 id 与序号。"""
    runtime = conn.execute(
        "SELECT * FROM station_runtime WHERE station=?", (station,)
    ).fetchone()
    seq = (runtime["next_seq"] if runtime else 1)
    conn.execute(
        "INSERT INTO station_runtime(station, next_seq) VALUES (?,?) "
        "ON CONFLICT(station) DO UPDATE SET next_seq=excluded.next_seq",
        (station, seq + 1),
    )
    ts = now()
    final_payload = dict(payload, send_seq=seq)
    cur = conn.execute(
        "INSERT INTO messages(station, kind, op_id, send_seq, permit_no, payload, status, attempts, next_attempt, created_at, updated_at)"
        " VALUES (?,?,?,?,?,?,?,?,?,?,?)",
        (station, kind, msg_op_id, seq, permit_no,
         json.dumps(final_payload, ensure_ascii=False, sort_keys=True),
         "queued", 0, 0.0, ts, ts),
    )
    return cur.lastrowid, seq


def parse_payload(row):
    return json.loads(row["payload"])


def latest_license(conn, support):
    return conn.execute(
        "SELECT * FROM licenses WHERE support=? ORDER BY id DESC LIMIT 1", (support,)
    ).fetchone()


def license_bounds(row):
    """许可在某时刻真正允许的高度范围；已结束则返回 None。"""
    if row is None:
        return None
    if row["status"] in ("issued", "active", "closing"):
        return (row["lo"], row["hi"])
    if row["status"] == "shortened":
        return (row["keep_lo"], row["keep_hi"])
    return None


def effective_license(conn, support):
    """仍然占着行程的许可。

    缩短后许可依旧有效，但站端已确认只会用到保留区间，因此占用随之收敛；
    只有已结束（closed）的许可才彻底释放行程。
    """
    row = latest_license(conn, support)
    if row is not None and license_bounds(row) is not None:
        return row
    return None


def license_occupancy(conn, code):
    """该支点此刻可能被用到的闭区间（用于安全性判定）。

    - 无许可：停在确认高度；
    - 已签发/已领取/收回未确认：全区间，收回请求可能还没到站端；
    - 已缩短且站端已确认：只剩保留区间。
    """
    row = conn.execute("SELECT confirmed_h FROM equipment WHERE code=?", (code,)).fetchone()
    if row is None:
        raise ApiError(404, "unknown_support", f"支点 {code} 尚未登记")
    lic = latest_license(conn, code)
    if lic is None:
        return (row["confirmed_h"], row["confirmed_h"])
    if lic["status"] in ("issued", "active", "closing"):
        return (lic["lo"], lic["hi"])
    if lic["status"] == "shortened":
        return (lic["keep_lo"], lic["keep_hi"])
    return (row["confirmed_h"], row["confirmed_h"])


support_interval = license_occupancy


def feasible_interval(conn, code, occupancy=None, override=None):
    """在不破坏任何约束的前提下，支点 code 此刻本可获得的极限行程区间。

    邻居若在区间 [ol, oh] 内，code 的区间 [lo, hi] 要保证
    max(|lo-oh|, |ol-hi|) <= L，等价于 lo ∈ [oh-L, oh+L] 且 hi ∈ [ol-L, ol+L]，
    即 lo >= oh-L、hi <= ol+L（另外两个方向由本点自身区间宽度决定）。
    所有约束取下界取最大、上界取最小；再与机械限位、许可剩余行程求交。
    """
    row = conn.execute(
        "SELECT confirmed_h, machine_lo, machine_hi FROM equipment WHERE code=?", (code,)
    ).fetchone()
    if row is None:
        raise ApiError(404, "unknown_support", f"支点 {code} 尚未登记")
    occupied = occupancy if occupancy is not None else all_intervals(conn)
    if override is not None:
        occupied = dict(occupied)
        occupied[code] = override
    lo, hi = row["machine_lo"], row["machine_hi"]
    for c in conn.execute("SELECT * FROM constraints WHERE a=? OR b=?", (code, code)):
        other = c["b"] if c["a"] == code else c["a"]
        ol, oh = occupied.get(other, (row["confirmed_h"], row["confirmed_h"]))
        # 最坏高度差要求：邻站上界 oh 限制本点下界，邻站下界 ol 限制本点上界
        lo = max(lo, oh - c["max_diff"])
        hi = min(hi, ol + c["max_diff"])
    if lo > hi:
        return (row["confirmed_h"], row["confirmed_h"])
    # 许可必须包含确认高度，因此可签发的必包含 confirmed_h
    lo = min(lo, row["confirmed_h"])
    hi = max(hi, row["confirmed_h"])
    lic = effective_license(conn, code)
    if lic is not None:
        blo, bhi = license_bounds(lic)
        lo = max(lo, blo)
        hi = min(hi, bhi)
    return (lo, hi) if lo <= hi else (row["confirmed_h"], row["confirmed_h"])


def available_interval(conn, code):
    """此刻还能给该支点新签发的最大区间（已含“必须包含确认高度”这一要求）。"""
    return feasible_interval(conn, code)


def remaining_travel(conn, code):
    """该支点现有许可里、在不破坏约束的前提下仍可使用的行程。

    与 feasible_interval 的区别：这里不要求区间包含确认高度，
    因为许可已经包含它；给出的是“许可 ∩ 约束允许范围”。
    """
    row = conn.execute(
        "SELECT confirmed_h, machine_lo, machine_hi FROM equipment WHERE code=?", (code,)
    ).fetchone()
    if row is None:
        raise ApiError(404, "unknown_support", f"支点 {code} 尚未登记")
    lic = effective_license(conn, code)
    if lic is None:
        return (row["confirmed_h"], row["confirmed_h"])
    blo, bhi = license_bounds(lic)
    occupied = all_intervals(conn)
    lo, hi = max(blo, row["machine_lo"]), min(bhi, row["machine_hi"])
    for c in conn.execute("SELECT * FROM constraints WHERE a=? OR b=?", (code, code)):
        other = c["b"] if c["a"] == code else c["a"]
        ol, oh = occupied.get(other, (row["confirmed_h"], row["confirmed_h"]))
        lo = max(lo, oh - c["max_diff"])
        hi = min(hi, ol + c["max_diff"])
    return (lo, hi) if lo <= hi else (lo, lo)


def all_intervals(conn, override=None):
    """所有支点的占用区间；override 用于试探性签发。"""
    intervals = {}
    for row in conn.execute("SELECT code, confirmed_h FROM equipment ORDER BY code"):
        intervals[row["code"]] = support_interval(conn, row["code"])
    if override:
        intervals[override[0]] = override[1]
    return intervals


# ---------- 调姿作业 ----------

def active_job(conn):
    """当前仍在推进、未到终态的调姿单；没有则 None。"""
    return conn.execute(
        "SELECT * FROM adjustment_jobs WHERE status IN ('executing','aborting','rolling_back')"
        " ORDER BY id LIMIT 1"
    ).fetchone()


def occupying_job(conn):
    """仍占用支点、冻结普通许可的调姿单（含失败待中止）；没有则 None。"""
    return conn.execute(
        "SELECT * FROM adjustment_jobs WHERE status IN"
        " ('executing','aborting','rolling_back','failed') ORDER BY id LIMIT 1"
    ).fetchone()


def job_by_id(conn, job_id):
    return conn.execute(
        "SELECT * FROM adjustment_jobs WHERE job_id=?", (job_id,)
    ).fetchone()


def job_by_op(conn, op_id):
    return conn.execute(
        "SELECT * FROM adjustment_jobs WHERE op_id=?", (op_id,)
    ).fetchone()


def job_steps(conn, job_id):
    return conn.execute(
        "SELECT * FROM adjustment_steps WHERE job_id=? ORDER BY step_no", (job_id,)
    ).fetchall()


def blocked_supports(conn, job=None):
    """作业期间不能新签普通许可的支点：参与点 + 与参与点有直接差高限制的点。"""
    job = job if job is not None else active_job(conn)
    if job is None:
        return set()
    participants = set(json.loads(job["supports"]))
    locked = set(participants)
    for c in conn.execute("SELECT a, b FROM constraints"):
        if c["a"] in participants:
            locked.add(c["b"])
        if c["b"] in participants:
            locked.add(c["a"])
    return locked


def next_adj_seq(conn, job_id):
    """作业内下一条动作消息的全局单调序号。"""
    row = conn.execute(
        "SELECT COALESCE(MAX(step_no), 0) AS m FROM adjustment_steps WHERE job_id=?", (job_id,)
    ).fetchone()
    return row["m"] + 1
