"""Command-line interface for FluxDB.

Usage:
    fluxdb put     --db PATH KEY VALUE
    fluxdb get     --db PATH KEY
    fluxdb del     --db PATH KEY
    fluxdb scan    --db PATH [--start KEY] [--end KEY] [--limit N]
    fluxdb stats   --db PATH
    fluxdb compact --db PATH [--force]

``--db`` may also appear before the subcommand
(``fluxdb --db PATH get KEY``).

Exit codes:
    0  success
    2  key not found (``get``) or usage error
    1  any other error (including the engine not being installed)

Keys and values on the command line are text; they are stored as UTF-8
bytes. ``get`` and ``scan`` decode stored bytes as UTF-8 with
``errors="replace"``, so binary values print lossily rather than crash.

Run as ``python -m fluxdb.cli ...`` or via the ``bin/fluxdb`` wrapper.
"""

from __future__ import annotations

import argparse
import json
import sys

from . import FluxDB

__all__ = ["main", "build_parser"]


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="fluxdb",
        description="FluxDB — log-structured storage with flux compaction "
        "and a learned index.",
    )
    parser.add_argument(
        "--db",
        default=None,
        metavar="PATH",
        help="database directory (may also be given after the subcommand)",
    )
    sub = parser.add_subparsers(dest="command", metavar="COMMAND")

    def add(name: str, help_text: str) -> argparse.ArgumentParser:
        p = sub.add_parser(name, help=help_text)
        # SUPPRESS default so a --db given before the subcommand is not
        # overwritten by the subparser's default.
        p.add_argument(
            "--db",
            default=argparse.SUPPRESS,
            metavar="PATH",
            help="database directory",
        )
        return p

    p = add("put", "store VALUE under KEY")
    p.add_argument("key")
    p.add_argument("value")

    p = add("get", "print the value stored under KEY (exit 2 if missing)")
    p.add_argument("key")

    p = add("del", "delete KEY (writes a tombstone)")
    p.add_argument("key")

    p = add("scan", "print key=value lines in key order")
    p.add_argument("--start", default=None, metavar="KEY",
                   help="first key to include (inclusive)")
    p.add_argument("--end", default=None, metavar="KEY",
                   help="key to stop before (exclusive)")
    p.add_argument("--limit", type=int, default=None, metavar="N",
                   help="print at most N entries")

    add("stats", "print database statistics as JSON")

    p = add("compact", "run flux compaction and print the report as JSON")
    p.add_argument("--force", action="store_true",
                   help="merge all segments regardless of temperature")

    return parser


def _decode(data) -> str:
    if isinstance(data, str):
        return data
    return bytes(data).decode("utf-8", errors="replace")


def main(argv=None, db_factory=None) -> int:
    """Run the CLI. Returns an exit code (see module docstring).

    ``db_factory`` is an optional callable taking the database path and
    returning a FluxDB-like object; tests inject a fake through it. When
    omitted, the real :class:`fluxdb.FluxDB` is used.
    """
    parser = build_parser()
    try:
        args = parser.parse_args(argv)
    except SystemExit as exc:  # argparse usage error (2) or --help (0)
        return int(exc.code or 0)

    if not getattr(args, "command", None):
        parser.print_usage(sys.stderr)
        print("fluxdb: error: a subcommand is required "
              "(put|get|del|scan|stats|compact)", file=sys.stderr)
        return 2
    if not getattr(args, "db", None):
        parser.print_usage(sys.stderr)
        print("fluxdb: error: --db PATH is required", file=sys.stderr)
        return 2
    if args.command == "scan" and args.limit is not None and args.limit < 0:
        print("fluxdb: error: --limit must be >= 0", file=sys.stderr)
        return 2

    if db_factory is None:
        if FluxDB is None:
            print("fluxdb: error: the FluxDB engine is not available "
                  "(fluxdb.engine has not landed yet)", file=sys.stderr)
            return 1
        db_factory = FluxDB

    db = None
    try:
        db = db_factory(args.db)
        return _run(args, db)
    except Exception as exc:  # engine / IO errors: report, exit 1
        print(f"fluxdb: error: {exc}", file=sys.stderr)
        return 1
    finally:
        if db is not None:
            close = getattr(db, "close", None)
            if callable(close):
                try:
                    close()
                except Exception:
                    pass


def _run(args, db) -> int:
    command = args.command
    if command == "put":
        db.put(args.key, args.value)
        return 0
    if command == "get":
        value = db.get(args.key)
        if value is None:
            print(f"fluxdb: key not found: {args.key}", file=sys.stderr)
            return 2
        print(_decode(value))
        return 0
    if command == "del":
        db.delete(args.key)
        return 0
    if command == "scan":
        count = 0
        for key, value in db.scan(start=args.start, end=args.end):
            if args.limit is not None and count >= args.limit:
                break
            print(f"{_decode(key)}={_decode(value)}")
            count += 1
        return 0
    if command == "stats":
        print(json.dumps(db.stats(), indent=2, sort_keys=True))
        return 0
    if command == "compact":
        report = db.compact(force=args.force)
        print(json.dumps(report, indent=2, sort_keys=True))
        return 0
    # Unreachable: argparse restricts subcommands. Kept for safety.
    print(f"fluxdb: error: unknown command: {command}", file=sys.stderr)
    return 2


if __name__ == "__main__":
    sys.exit(main())
