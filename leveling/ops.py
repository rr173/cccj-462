"""操作号幂等簿。

同一操作号 + 同一操作类别在同一个库里只能对应一次操作：
- 已办结：原样回放第一次的结果；
- 未办结：回放当前的挂起状态（不重复执行）；
- 内容指纹不同：拒绝，绝不覆盖。
"""

import json
import time

from .errors import ApiError
from .store import Context


def canonical_fingerprint(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


SCHEMA = """
CREATE TABLE IF NOT EXISTS op_log (
  app TEXT NOT NULL,
  op_id TEXT NOT NULL,
  title TEXT NOT NULL,
  fingerprint TEXT NOT NULL,
  status TEXT NOT NULL,
  version INTEGER NOT NULL,
  result TEXT,
  created_at REAL NOT NULL,
  updated_at REAL NOT NULL,
  PRIMARY KEY (app, op_id)
)
"""


class OpLog:
    def __init__(self, conn, app):
        self.conn = conn
        self.app = app
        conn.execute(SCHEMA)

    def record(self, op_id, title, payload, fn):
        """执行或回放一次操作。

        ``fn`` 在首次执行时调用，必须返回 ``(status, result_dict)``。
        返回的字典会连同版本号一起持久化；回放时附带 ``replayed`` 标记。
        """
        fp = canonical_fingerprint({"op": op_id, "title": title, "payload": payload})
        ctx = Context(self.conn)
        with ctx.tx():
            row = self.conn.execute(
                "SELECT * FROM op_log WHERE app=? AND op_id=?", (self.app, op_id)
            ).fetchone()
            if row is None:
                now = time.time()
                self.conn.execute(
                    "INSERT INTO op_log(app, op_id, title, fingerprint, status, version, result, created_at, updated_at)"
                    " VALUES (?,?,?,?,?,?,?,?,?)",
                    (self.app, op_id, title, fp, "pending", 1, None, now, now),
                )
                status, result = fn()
                stored = json.loads(json.dumps(result, ensure_ascii=False))
                self.conn.execute(
                    "UPDATE op_log SET status=?, result=?, updated_at=? WHERE app=? AND op_id=?",
                    (status, json.dumps(stored, ensure_ascii=False), time.time(), self.app, op_id),
                )
                entry = {
                    "op_id": op_id,
                    "status": status,
                    "version": 1,
                    "result": stored,
                    "replayed": False,
                }
                return status, entry
            if row["fingerprint"] != fp or row["title"] != title:
                raise ApiError(
                    409,
                    "op_id_conflict",
                    "同一操作号被用于不同内容，已拒绝",
                    details={"op_id": op_id, "original_title": row["title"]},
                )
            version = row["version"] + 1
            stored = json.loads(row["result"]) if row["result"] else None
            self.conn.execute(
                "UPDATE op_log SET version=?, updated_at=? WHERE app=? AND op_id=?",
                (version, time.time(), self.app, op_id),
            )
            entry = {
                "op_id": op_id,
                "status": row["status"],
                "version": version,
                "result": stored,
                "replayed": True,
            }
            return row["status"], entry
