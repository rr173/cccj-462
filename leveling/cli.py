"""本地启动入口。

通常不需要手动起三个进程：``python -m leveling.demo`` 会在进程内起一个调度台和
若干现场站（每个服务各自打开自己的 SQLite 文件），并在同一个进程里演示完整场景。
"""

import argparse
import json
import logging
import os
import sys
import threading

from .dispatch import DispatchService
from .station import StationService
from .store import open_database
from .web import App, serve, run_forever


def _logger(verbose):
    logging.basicConfig(level=logging.INFO if verbose else logging.WARNING,
                        format="%(asctime)s %(levelname)s %(message)s")
    log = logging.getLogger("leveling")

    def emit(msg):
        log.info(msg)
    return emit


def dispatch_app(database, timeout=5.0):
    conn = open_database(database)
    return App(DispatchService(conn, http_timeout=timeout), "dispatch")


def station_app(database, public_url, timeout=3.0):
    conn = open_database(database)
    return App(StationService(conn, http_timeout=timeout, public_url=public_url), "station")


def start_server(app, host, port, verbose=False):
    httpd = serve(app, host, port, _logger(verbose))
    thread = threading.Thread(target=run_forever, args=(httpd,), daemon=True)
    thread.start()
    return httpd


def main(argv=None):
    parser = argparse.ArgumentParser(description="文物运输找平演练后端")
    parser.add_argument("role", choices=["dispatch", "station"])
    parser.add_argument("--database", required=True)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--public-url", default=None, help="现场站对外地址；默认按 host:port 生成")
    parser.add_argument("--verbose", action="store_true")
    args = parser.parse_args(argv)
    data_dir = os.path.dirname(os.path.abspath(args.database))
    if data_dir:
        os.makedirs(data_dir, exist_ok=True)
    if args.role == "dispatch":
        app = dispatch_app(args.database)
    else:
        url = args.public_url or f"http://{args.host}:{args.port}"
        app = station_app(args.database, url)
    httpd = start_server(app, args.host, args.port, args.verbose)
    print(json.dumps({"role": args.role, "database": args.database,
                      "url": f"http://{args.host}:{args.port}"}, ensure_ascii=False))
    sys.stdout.flush()
    try:
        run_forever(httpd)
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
