"""SQLite 连接与事务封装。

每个进程只打开自己的数据库文件；两库之间没有任何直接读写。
"""

import sqlite3
from contextlib import contextmanager

SCHEMA_VERSION = "1"


def open_database(path):
    conn = sqlite3.connect(path, timeout=10, isolation_level=None, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys = ON")
    conn.execute("PRAGMA busy_timeout = 10000")
    conn.execute(f"PRAGMA user_version = {SCHEMA_VERSION}")
    return conn


def table_of(conn, name):
    return conn.execute(f"SELECT COUNT(*) FROM {name}").fetchone()[0]


class Context:
    """在 autocommit 连接上显式开启事务，出错时整体回滚。"""

    def __init__(self, conn):
        self.conn = conn

    @contextmanager
    def tx(self):
        # 可重入：外层已持事务时只让出，由最外层统一提交/回滚。
        if self.conn.in_transaction:
            yield self.conn
            return
        self.conn.execute("BEGIN IMMEDIATE")
        try:
            yield self.conn
        except Exception:
            self.conn.execute("ROLLBACK")
            raise
        else:
            self.conn.execute("COMMIT")
