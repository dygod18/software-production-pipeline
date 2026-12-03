"""Run the release controller, verify connections or inspect local data."""

from __future__ import annotations

import argparse
import json
import logging
import sys
import threading
from pathlib import Path

from .config import load
from .pipeline import build_service


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="spp")
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("serve", "doctor", "tick", "runs", "report"):
        sub = commands.add_parser(name)
        sub.add_argument("--config", type=Path, default=Path("config.local.json"))
        sub.add_argument("--data-dir", type=Path, default=Path(".spp"))
        if name == "serve":
            sub.add_argument("--host", default="127.0.0.1")
            sub.add_argument("--port", type=int, default=8080)
        if name == "report":
            sub.add_argument("run_id")
            sub.add_argument("--format", choices=("json", "md"), default="json")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO)
    try:
        service = build_service(load(args.config), args.data_dir)
    except (ValueError, OSError) as exc:
        parser.error(str(exc))
    try:
        if args.command == "serve":
            from .web import serve

            stop = threading.Event()
            worker = threading.Thread(target=service.worker, args=(stop,), daemon=True)
            worker.start()
            try:
                serve(service, host=args.host, port=args.port)
            finally:
                stop.set()
                worker.join()
        elif args.command == "report":
            sys.stdout.write(service.report(args.run_id, args.format))
        else:
            result = {"doctor": service.preflight, "tick": service.tick, "runs": service.list_runs}[args.command]()
            print(json.dumps(result, indent=2, ensure_ascii=False))
            return int(isinstance(result, dict) and result.get("ok") is False)
    except KeyboardInterrupt:
        return 130
    except (KeyError, ValueError, RuntimeError, OSError) as exc:
        print(str(exc), file=sys.stderr)
        return 1
    finally:
        service.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
