"""现场站数据库：配置、许可副本、入站消息去重、本地事件台账。"""

SCHEMA = """
CREATE TABLE IF NOT EXISTS config (
  key TEXT PRIMARY KEY,
  value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS receipts (
  permit_no TEXT PRIMARY KEY,
  at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS permits (
  permit_no TEXT PRIMARY KEY,
  support TEXT NOT NULL,
  lo INTEGER NOT NULL,
  hi INTEGER NOT NULL,
  base_h INTEGER NOT NULL,
  status TEXT NOT NULL,          -- pending / active / shortened / stopped / stale
  keep_lo INTEGER,
  keep_hi INTEGER,
  send_seq INTEGER NOT NULL,
  last_seq INTEGER NOT NULL DEFAULT 0,
  claimed_at REAL,
  closed_h INTEGER,
  stop_h INTEGER,
  recall_op TEXT,
  epoch INTEGER NOT NULL DEFAULT 0,
  updated_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS messages (
  op_id TEXT PRIMARY KEY,
  send_seq INTEGER NOT NULL,
  kind TEXT NOT NULL,
  permit_no TEXT,
  payload TEXT NOT NULL,
  outcome TEXT NOT NULL,
  event_id INTEGER,
  applied_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS events (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  op_id TEXT,
  action TEXT NOT NULL,
  permit_no TEXT,
  from_h INTEGER,
  to_h INTEGER,
  extra TEXT,
  epoch INTEGER NOT NULL DEFAULT 0,
  at REAL NOT NULL,
  reported INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS adj_commands (
  op_id TEXT PRIMARY KEY,
  job_id TEXT NOT NULL,
  cmd_seq INTEGER NOT NULL,
  payload TEXT NOT NULL,
  outcome TEXT NOT NULL,
  event_id INTEGER,
  epoch INTEGER NOT NULL DEFAULT 0,
  applied_at REAL NOT NULL
);
"""


def init_schema(conn):
    conn.executescript(SCHEMA)
    # 旧库平滑补列（新库建表语句已含）。
    from .handover_store import add_column
    add_column(conn, "permits", "epoch", "INTEGER NOT NULL DEFAULT 0")
    add_column(conn, "events", "epoch", "INTEGER NOT NULL DEFAULT 0")
    add_column(conn, "adj_commands", "epoch", "INTEGER NOT NULL DEFAULT 0")


def get_conf(conn, key, default=None):
    row = conn.execute("SELECT value FROM config WHERE key=?", (key,)).fetchone()
    return row["value"] if row else default


def set_conf(conn, key, value):
    conn.execute(
        "INSERT INTO config(key, value) VALUES (?,?) "
        "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
        (key, str(value)),
    )
