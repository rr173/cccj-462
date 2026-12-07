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


def dispatch_app(database, timeout=5.0, desk_id=None, desk_name=None, public_url=None):
    conn = open_database(database)
    return App(DispatchService(conn, http_timeout=timeout, desk_id=desk_id,
                               desk_name=desk_name, public_url=public_url), "dispatch")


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
    parser.add_argument("--desk-id", default=None, help="调度台稳定台号（交接身份）；缺省首次生成并入库")
    parser.add_argument("--desk-name", default=None, help="调度台名称，如 库房调度台/装车区调度台")
    parser.add_argument("--verbose", action="store_true")
    args = parser.parse_args(argv)
    data_dir = os.path.dirname(os.path.abspath(args.database))
    if data_dir:
        os.makedirs(data_dir, exist_ok=True)
    if args.role == "dispatch":
        public_url = args.public_url or f"http://{args.host}:{args.port}"
        app = dispatch_app(args.database, desk_id=args.desk_id,
                           desk_name=args.desk_name, public_url=public_url)
    else:
        url = args.public_url or f"http://{args.host}:{args.port}"
        app = station_app(args.database, url)
    httpd = start_server(app, args.host, args.port, args.verbose)
    identity = {}
    if args.role == "dispatch":
        identity = {"desk_id": app.service.handovers.desk_id,
                    "desk_name": app.service.handovers.desk_name}
    print(json.dumps({"role": args.role, "database": args.database,
                      "url": f"http://{args.host}:{args.port}", **identity},
                     ensure_ascii=False))
    sys.stdout.flush()
    try:
        run_forever(httpd)
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
