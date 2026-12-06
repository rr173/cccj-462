"""测试辅助：绕过 HTTP、直接操作现场站自己的数据库（模拟断线时的人工面板）。"""

from leveling.station import StationService
from leveling.station_store import get_conf
from leveling.store import open_database


def move_local(db_path, support, target, op_id=None, permit_no=None):
    conn = open_database(db_path)
    try:
        svc = StationService(conn)
        assert svc.support() == support, (svc.support(), support)
        body = {"op_id": op_id or f"local-{target}", "target_h": target}
        if permit_no:
            body["permit_no"] = permit_no
        status, payload = svc.move(body)
        return payload["height"]
    finally:
        conn.close()


def set_dispatch_url_local(db_path, url):
    conn = open_database(db_path)
    try:
        from leveling.station_store import set_conf
        set_conf(conn, "dispatch_url", url)
    finally:
        conn.close()


def height_local(db_path):
    conn = open_database(db_path)
    try:
        value = get_conf(conn, "height")
        return int(value) if value is not None else None
    finally:
        conn.close()
