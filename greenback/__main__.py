from __future__ import annotations

import argparse
import os
from pathlib import Path

from .httpapi import build_server
from .runtime import start_recovery
from .service import Service


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="省间绿电交易、改约与交割承诺后端")
    parser.add_argument("--host", default=os.environ.get("HOST", "127.0.0.1"))
    parser.add_argument("--port", type=int, default=int(os.environ.get("PORT", os.environ.get("GREENBACK_PORT", "8000"))))
    parser.add_argument("--db", default=os.environ.get("GREENBACK_DB", str(Path.cwd() / "greenback.sqlite3")))
    parser.add_argument("--channel-base", default=os.environ.get("GREENBACK_CHANNEL_BASE", "http://127.0.0.1:8412"))
    parser.add_argument("--data-dir", default=os.environ.get("GREENBACK_DATA_DIR"))
    parser.add_argument("--no-seed", action="store_true", help="Do not import data/*.json on startup")
    parser.add_argument("--recover-interval", type=float, default=None)
    args = parser.parse_args(argv)

    service = Service(args.db, channel_base=args.channel_base, data_dir=args.data_dir)
    if not args.no_seed:
        with service._lock:
            count = service.db.execute("SELECT COUNT(*) c FROM buyers").fetchone()["c"]
        if count == 0:
            service.seed_demo()
    start_recovery(service, args.recover_interval)
    httpd = build_server(args.host, args.port, service=service)
    print(f"greenback listening on http://{args.host}:{httpd.server_address[1]}", flush=True)
    print("GREENBACK_READY", flush=True)
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        httpd.server_close()
        service.close()


if __name__ == "__main__":
    main()
