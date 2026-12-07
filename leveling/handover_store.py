"""控制权交接的数据库结构与迁移。

两台调度台各自打开自己的库；交接协议消息在两库之间通过 HTTP 交换，
没有任何跨库直接读写。每个托台用 ``cradle_id`` 标识，每次成功交接把
``cradles.epoch``（控制代次）加一；代次随所有下发给现场站的消息和回报
一起流动，使旧控制期间的迟到消息永远无法改动新控制期间的状态。
"""

import json
import time

from .errors import ApiError

DEFAULT_CRADLE = "default"
DEFAULT_CRADLE_NAME = "整台托台"

# 交接单在任一库上处于“未终局”的状态（接收侧 offered/accepted，
# 交侧 requested/accepted/canceling/committing）。
PENDING_STATES = (
    "requested", "offered", "accepted", "canceling", "committing",
)
TERMINAL_STATES = ("committed", "canceled")

# 许可仍占着行程、交接前必须先确认结束的状态。
OPEN_LICENSE_STATUSES = ("issued", "active", "closing", "shortened")
# 仍占用支点、交接前必须完成或确认复位的调姿单状态。
OCCUPYING_JOB_STATUSES = ("executing", "aborting", "rolling_back", "failed")

SCHEMA = """
CREATE TABLE IF NOT EXISTS desk_meta (
  key TEXT PRIMARY KEY,
  value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS cradles (
  cradle_id TEXT PRIMARY KEY,
  name TEXT NOT NULL DEFAULT '整台托台',
  epoch INTEGER NOT NULL DEFAULT 1,
  controller_desk_id TEXT NOT NULL,
  controller_name TEXT,
  controller_url TEXT,
  i_control INTEGER NOT NULL DEFAULT 1,
  status TEXT NOT NULL DEFAULT 'controlled',
  handover_id TEXT,
  created_at REAL NOT NULL,
  updated_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS handovers (
  handover_id TEXT PRIMARY KEY,
  cradle_id TEXT NOT NULL,
  op_id TEXT,
  role TEXT NOT NULL,
  giver_desk_id TEXT NOT NULL,
  giver_name TEXT,
  giver_url TEXT,
  receiver_desk_id TEXT NOT NULL,
  receiver_name TEXT,
  receiver_url TEXT,
  epoch INTEGER NOT NULL,
  state TEXT NOT NULL,
  commit_op_id TEXT,
  cancel_op_id TEXT,
  cancel_reason TEXT,
  manifest TEXT NOT NULL,
  manifest_hash TEXT NOT NULL,
  activation TEXT,
  last_error TEXT,
  created_at REAL NOT NULL,
  updated_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS handovers_cradle_idx ON handovers(cradle_id, created_at);
CREATE TABLE IF NOT EXISTS handover_msgs (
  msg_id TEXT PRIMARY KEY,
  handover_id TEXT NOT NULL,
  kind TEXT NOT NULL,
  direction TEXT NOT NULL,
  payload TEXT NOT NULL,
  response TEXT,
  at REAL NOT NULL
);
"""


def now():
    return time.time()


def _columns(conn, table):
    return {r["name"] for r in conn.execute(f"PRAGMA table_info({table})").fetchall()}


def add_column(conn, table, column, declaration):
    """幂等加列（SQLite 不支持 IF NOT EXISTS 的 ADD COLUMN）。"""
    if column not in _columns(conn, table):
        conn.execute(f"ALTER TABLE {table} ADD COLUMN {column} {declaration}")


def migrate_dispatch_tables(conn):
    """给既有调度台表补托台/代次列；新库的建表语句里已含这些列。"""
    add_column(conn, "equipment", "cradle_id", "TEXT NOT NULL DEFAULT 'default'")
    add_column(conn, "equipment", "control_epoch", "INTEGER NOT NULL DEFAULT 1")
    add_column(conn, "constraints", "cradle_id", "TEXT NOT NULL DEFAULT 'default'")
    add_column(conn, "licenses", "cradle_id", "TEXT NOT NULL DEFAULT 'default'")
    add_column(conn, "licenses", "epoch", "INTEGER NOT NULL DEFAULT 1")
    add_column(conn, "adjustment_jobs", "cradle_id", "TEXT NOT NULL DEFAULT 'default'")
    add_column(conn, "adjustment_jobs", "epoch", "INTEGER NOT NULL DEFAULT 1")
    add_column(conn, "station_logs", "control_epoch", "INTEGER NOT NULL DEFAULT 1")


def init_handover_schema(conn):
    conn.executescript(SCHEMA)
    migrate_dispatch_tables(conn)


def get_meta(conn, key, default=None):
    row = conn.execute("SELECT value FROM desk_meta WHERE key=?", (key,)).fetchone()
    return row["value"] if row else default


def set_meta(conn, key, value):
    conn.execute(
        "INSERT INTO desk_meta(key, value) VALUES (?,?) "
        "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
        (key, str(value)),
    )


def ensure_desk_identity(conn, desk_id=None, desk_name=None, public_url=None):
    """返回 (desk_id, desk_name, public_url)；首次初始化生成稳定的本机台号。"""
    existing_id = get_meta(conn, "desk_id")
    if desk_id:
        set_meta(conn, "desk_id", desk_id)
        existing_id = desk_id
    elif not existing_id:
        import uuid
        existing_id = "DESK-" + uuid.uuid4().hex[:12]
        set_meta(conn, "desk_id", existing_id)
    if desk_name:
        set_meta(conn, "desk_name", desk_name)
    if public_url:
        set_meta(conn, "public_url", public_url)
    return (
        existing_id,
        get_meta(conn, "desk_name") or desk_name or existing_id,
        get_meta(conn, "public_url") or public_url,
    )


def ensure_cradle(conn, cradle_id=DEFAULT_CRADLE, name=DEFAULT_CRADLE_NAME,
                  desk_id=None):
    row = conn.execute("SELECT * FROM cradles WHERE cradle_id=?", (cradle_id,)).fetchone()
    ts = now()
    if row is None:
        conn.execute(
            "INSERT INTO cradles(cradle_id, name, epoch, controller_desk_id,"
            " controller_name, controller_url, i_control, status, created_at, updated_at)"
            " VALUES (?,?,1,?,?,?,1,'controlled',?,?)",
            (cradle_id, name, desk_id or "DESK-UNKNOWN", None, None, ts, ts),
        )
        row = conn.execute("SELECT * FROM cradles WHERE cradle_id=?", (cradle_id,)).fetchone()
    return row


def active_handover(conn, cradle_id):
    """该托台在本库上仍未终局的交接单（最多一张）。"""
    placeholders = ",".join("?" for _ in PENDING_STATES)
    return conn.execute(
        f"SELECT * FROM handovers WHERE cradle_id=? AND state IN ({placeholders})"
        " ORDER BY updated_at DESC LIMIT 1",
        (cradle_id, *PENDING_STATES),
    ).fetchone()


def handover_by_id(conn, handover_id):
    return conn.execute(
        "SELECT * FROM handovers WHERE handover_id=?", (handover_id,)
    ).fetchone()


def open_licenses_for_cradle(conn, cradle_id):
    placeholders = ",".join("?" for _ in OPEN_LICENSE_STATUSES)
    return conn.execute(
        f"SELECT permit_no, support, status, current_op FROM licenses"
        f" WHERE cradle_id=? AND status IN ({placeholders}) ORDER BY id",
        (cradle_id, *OPEN_LICENSE_STATUSES),
    ).fetchall()


def occupying_jobs_for_cradle(conn, cradle_id):
    placeholders = ",".join("?" for _ in OCCUPYING_JOB_STATUSES)
    return conn.execute(
        f"SELECT job_id, op_id, status FROM adjustment_jobs"
        f" WHERE cradle_id=? AND status IN ({placeholders}) ORDER BY id",
        (cradle_id, *OCCUPYING_JOB_STATUSES),
    ).fetchall()


def canonical_manifest(manifest):
    return json.dumps(manifest, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def manifest_hash(manifest):
    import hashlib
    return hashlib.sha256(canonical_manifest(manifest).encode("utf-8")).hexdigest()
