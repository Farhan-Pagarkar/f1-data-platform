"""CLI entrypoint for PostgreSQL database initialization (`f1-db`)."""

from __future__ import annotations

import argparse
import logging
from collections.abc import Sequence

from telemetry_platform.storage.postgres import init_database, load_postgres_config


def _configure_logging(verbose: bool = False) -> None:
    level = logging.DEBUG if verbose else logging.INFO
    logging.basicConfig(
        level=level,
        format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
    )


def build_db_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="f1-db",
        description="Manage PostgreSQL storage for processed telemetry.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    init_cmd = sub.add_parser("init", help="Create PostgreSQL tables and indexes if missing.")
    init_cmd.add_argument("--host", type=str, help="PostgreSQL host")
    init_cmd.add_argument("--port", type=int, help="PostgreSQL port")
    init_cmd.add_argument("--dbname", type=str, help="PostgreSQL database name")
    init_cmd.add_argument("--user", type=str, help="PostgreSQL username")
    init_cmd.add_argument("--connect-timeout", type=int, help="Connection timeout in seconds")
    init_cmd.add_argument("--verbose", action="store_true", help="Enable debug logging")
    return parser


def db_main(argv: Sequence[str] | None = None) -> int:
    parser = build_db_parser()
    args = parser.parse_args(argv)
    _configure_logging(verbose=args.verbose)

    config = load_postgres_config(
        host=args.host,
        port=args.port,
        dbname=args.dbname,
        user=args.user,
        connect_timeout=args.connect_timeout,
    )
    init_database(config)
    print(f"Initialized database schema on {config.host}:{config.port}/{config.dbname}")
    return 0


if __name__ == "__main__":
    raise SystemExit(db_main())
