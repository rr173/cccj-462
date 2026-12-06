"""只起一个调度台，用文件里的 JSON 批次反复重发未送达的消息。

示例：

    python -m leveling.repump --url http://127.0.0.1:18080 --once
"""

import argparse
import json
import time

from . import client


def main(argv=None):
    parser = argparse.ArgumentParser(description="重发调度台队列里的消息")
    parser.add_argument("--url", default="http://127.0.0.1:18080")
    parser.add_argument("--station", default=None, help="只重发某个现场站")
    parser.add_argument("--once", action="store_true")
    parser.add_argument("--interval", type=float, default=1.0)
    args = parser.parse_args(argv)
    while True:
        body = {"station": args.station} if args.station else {}
        r = client.post(args.url, "/messages", body)
        print(json.dumps(r.payload, ensure_ascii=False))
        if args.once or not r.ok:
            break
        time.sleep(args.interval)


if __name__ == "__main__":
    main()
