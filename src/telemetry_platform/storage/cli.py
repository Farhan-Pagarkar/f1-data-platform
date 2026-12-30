"""CLI entrypoint for PostgreSQL schema init and metadata loading (`f1-db`)."""

from __future__ import annotations

import argparse
import logging
from collections.abc import Sequence
from pathlib import Path

from telemetry_platform.storage.postgres import (
    init_database,
    load_metadata_from_parquet,
    load_postgres_config,
)


def _configure_logging(verbose: bool = False) -> None:
    level = logging.DEBUG if verbose else logging.INFO
    logging.basicConfig(
        level=level,
        format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
    )


def _add_connection_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--host", type=str, help="PostgreSQL host")
    parser.add_argument("--port", type=int, help="PostgreSQL port")
    parser.add_argument("--dbname", type=str, help="PostgreSQL database name")
    parser.add_argument("--user", type=str, help="PostgreSQL username")
    parser.add_argument("--connect-timeout", type=int, help="Connection timeout in seconds")
    parser.add_argument("--verbose", action="store_true", help="Enable debug logging")


def build_db_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="f1-db",
        description="Manage PostgreSQL storage for processed telemetry.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    init_cmd = sub.add_parser("init", help="Create PostgreSQL tables and indexes if missing.")
    _add_connection_args(init_cmd)

    meta_cmd = sub.add_parser(
        "load-metadata",
        help="Load session and driver metadata from processed Parquet files into PostgreSQL.",
    )
    meta_cmd.add_argument(
        "--telemetry-file",
        type=Path,
        required=True,
        help="Path to processed telemetry Parquet file",
    )
    meta_cmd.add_argument(
        "--drivers-file",
        type=Path,
        required=True,
        help="Path to processed drivers Parquet file",
    )
    _add_connection_args(meta_cmd)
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

    if args.command == "init":
        init_database(config)
        print(f"Initialized database schema on {config.host}:{config.port}/{config.dbname}")
        return 0

    result = load_metadata_from_parquet(args.telemetry_file, args.drivers_file, config)
    print(
        f"Loaded metadata for session {result['session_key']} "
        f"({result['drivers_loaded']} drivers)"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(db_main())
