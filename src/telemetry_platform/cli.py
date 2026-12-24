"""CLI entrypoint for Milestone 1 telemetry ingestion and profiling."""

from __future__ import annotations

import argparse
import logging
from pathlib import Path
from typing import Sequence

from telemetry_platform.config import load_session_config
from telemetry_platform.ingestion import (
    extract_driver_telemetry,
    extract_openf1_driver_telemetry,
    get_available_drivers,
    get_openf1_available_drivers,
    load_openf1_session,
    load_session,
)
from telemetry_platform.processing import format_profiling_report, profile_telemetry
from telemetry_platform.storage import save_raw_telemetry

logger = logging.getLogger(__name__)


def _configure_logging(verbose: bool = False) -> None:
    level = logging.DEBUG if verbose else logging.INFO
    logging.basicConfig(
        level=level,
        format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="f1-ingest",
        description="Fetch raw Formula 1 driver telemetry (OpenF1 or FastF1), save Parquet, and generate a profiling report.",
    )
    parser.add_argument(
        "--source",
        choices=("openf1", "fastf1"),
        help="Data provider to use (default: openf1; fastf1 requires an F1 TV account)",
    )
    parser.add_argument("--season", type=int, help="F1 season year (e.g., 2024)")
    parser.add_argument("--event", type=str, help="Grand Prix name (e.g., 'Bahrain Grand Prix')")
    parser.add_argument("--session", dest="session_type", type=str, help="Session code (e.g., R, Q, FP1)")
    parser.add_argument("--driver", type=str, help="Driver abbreviation (e.g., VER, LEC, HAM)")
    parser.add_argument("--cache-dir", type=Path, help="Directory for local API cache")
    parser.add_argument("--raw-dir", type=Path, help="Directory for raw Parquet outputs")
    parser.add_argument(
        "--report-path",
        type=Path,
        default=None,
        help="Optional path to write the Markdown profiling report",
    )
    parser.add_argument("--verbose", action="store_true", help="Enable debug logging")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    _configure_logging(verbose=args.verbose)

    config = load_session_config(
        season=args.season,
        event=args.event,
        session_type=args.session_type,
        driver=args.driver,
        source=args.source,
        cache_dir=args.cache_dir,
        raw_dir=args.raw_dir,
    )

    if config.source == "openf1":
        session = load_openf1_session(config)
        drivers = get_openf1_available_drivers(session)
        logger.info("Available drivers (%d): %s", len(drivers), ", ".join(drivers))
        telemetry_df = extract_openf1_driver_telemetry(session, config.driver)
    else:
        session = load_session(config)
        drivers = get_available_drivers(session)
        logger.info("Available drivers (%d): %s", len(drivers), ", ".join(drivers))
        telemetry_df = extract_driver_telemetry(session, config.driver)

    metadata = config.to_metadata()
    if telemetry_df.empty:
        logger.warning("No telemetry rows retrieved for %s; skipping Parquet write.", metadata)
        return 1

    parquet_path = save_raw_telemetry(telemetry_df, config.raw_dir, metadata)
    profile = profile_telemetry(telemetry_df, metadata={**metadata, "parquet_path": str(parquet_path)})
    report = format_profiling_report(profile)

    if args.report_path is not None:
        args.report_path.parent.mkdir(parents=True, exist_ok=True)
        args.report_path.write_text(report, encoding="utf-8")
        logger.info("Wrote profiling report to %s", args.report_path)
    else:
        print(report)

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
