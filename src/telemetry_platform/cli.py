"""CLI entrypoint for telemetry ingestion, normalization, and profiling."""

from __future__ import annotations

import argparse
import json
import logging
from pathlib import Path
from typing import Sequence

import pandas as pd

from telemetry_platform.config import SessionConfig, load_session_config
from telemetry_platform.ingestion import (
    extract_driver_telemetry,
    extract_openf1_driver_telemetry,
    extract_openf1_session_telemetry,
    get_available_drivers,
    get_openf1_available_drivers,
    load_openf1_session,
    load_session,
)
from telemetry_platform.processing import (
    SCHEMA_VERSION,
    format_profiling_report,
    format_quality_report,
    normalize_driver_metadata,
    normalize_openf1_telemetry,
    profile_telemetry,
    validate_canonical_telemetry,
)
from telemetry_platform.storage import (
    build_session_artifact_prefix,
    save_drivers_metadata,
    save_processed_telemetry,
    save_raw_telemetry,
)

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
        description=(
            "Fetch raw Formula 1 driver telemetry (OpenF1 or FastF1), "
            "save Parquet outputs, and generate profiling or quality reports."
        ),
    )
    parser.add_argument(
        "--source",
        choices=("openf1", "fastf1"),
        help="Data provider to use (default: openf1; fastf1 requires an F1 TV account)",
    )
    parser.add_argument("--season", type=int, help="F1 season year (e.g., 2024)")
    parser.add_argument("--event", type=str, help="Grand Prix name (e.g., 'Bahrain Grand Prix')")
    parser.add_argument("--session", dest="session_type", type=str, help="Session code (e.g., R, Q, FP1)")

    driver_group = parser.add_mutually_exclusive_group()
    driver_group.add_argument("--driver", type=str, help="Driver abbreviation (e.g., VER, LEC, HAM)")
    driver_group.add_argument(
        "--all-drivers",
        action="store_true",
        help="Ingest every participating driver and write normalized session outputs to data/processed/",
    )

    parser.add_argument("--cache-dir", type=Path, help="Directory for local API cache")
    parser.add_argument("--raw-dir", type=Path, help="Directory for raw Parquet outputs")
    parser.add_argument("--processed-dir", type=Path, help="Directory for processed Parquet outputs")
    parser.add_argument(
        "--report-path",
        type=Path,
        default=None,
        help="Optional path to write the Markdown profiling or quality report",
    )
    parser.add_argument("--verbose", action="store_true", help="Enable debug logging")
    return parser


def _run_single_driver(config: SessionConfig, report_path: Path | None) -> int:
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

    if report_path is not None:
        report_path.parent.mkdir(parents=True, exist_ok=True)
        report_path.write_text(report, encoding="utf-8")
        logger.info("Wrote profiling report to %s", report_path)
    else:
        print(report)

    return 0


def _run_all_drivers(config: SessionConfig, report_path: Path | None) -> int:
    if config.source != "openf1":
        logger.error("--all-drivers is currently supported only with --source openf1.")
        return 2

    session_bundle = load_openf1_session(config)
    session_info = session_bundle["session"]
    session_key = int(session_info["session_key"])
    meeting_key = int(session_bundle["meeting"]["meeting_key"])

    extraction = extract_openf1_session_telemetry(session_bundle)
    drivers_df = normalize_driver_metadata(
        extraction.drivers,
        session_key=session_key,
        meeting_key=meeting_key,
    )

    normalized_frames: list[pd.DataFrame] = []
    for driver_num in sorted(extraction.telemetry_by_driver):
        raw_df = extraction.telemetry_by_driver[driver_num]
        normalized_frames.append(
            normalize_openf1_telemetry(
                raw_df,
                session_key=session_key,
                meeting_key=meeting_key,
                driver_number=driver_num,
            )
        )

    session_meta = {
        "season": str(config.season),
        "event": config.event,
        "session": config.session_type,
        "source": config.source,
        "session_key": str(session_key),
        "meeting_key": str(meeting_key),
        "driver_count": str(len(drivers_df)),
        "schema_version": SCHEMA_VERSION,
    }

    prefix = build_session_artifact_prefix(config.season, config.event, config.session_type)
    config.processed_dir.mkdir(parents=True, exist_ok=True)

    if not drivers_df.empty:
        save_drivers_metadata(drivers_df, config.processed_dir, session_meta)

    if normalized_frames:
        combined_df = pd.concat(normalized_frames, ignore_index=True)
        processed_path = save_processed_telemetry(combined_df, config.processed_dir, session_meta)
        session_meta["telemetry_parquet_path"] = str(processed_path)
    else:
        combined_df = normalize_openf1_telemetry(pd.DataFrame())
        logger.warning("No telemetry rows retrieved for any driver in session_key=%d", session_key)

    extraction_dicts = [res.to_dict() for res in extraction.results]
    quality_report = validate_canonical_telemetry(
        combined_df,
        metadata=session_meta,
        extraction_results=extraction_dicts,
    )
    report_md = format_quality_report(quality_report)

    json_report_path = config.processed_dir / f"{prefix}_quality_report.json"
    md_report_path = config.processed_dir / f"{prefix}_quality_report.md"
    json_report_path.write_text(json.dumps(quality_report, indent=2), encoding="utf-8")
    md_report_path.write_text(report_md, encoding="utf-8")
    logger.info("Wrote quality reports to %s and %s", json_report_path, md_report_path)

    if report_path is not None:
        report_path.parent.mkdir(parents=True, exist_ok=True)
        report_path.write_text(report_md, encoding="utf-8")
        logger.info("Wrote quality report copy to %s", report_path)
    else:
        print(report_md)

    if extraction.has_failures or not normalized_frames:
        return 1
    return 0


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
        processed_dir=args.processed_dir,
    )

    if args.all_drivers:
        return _run_all_drivers(config, args.report_path)
    return _run_single_driver(config, args.report_path)


if __name__ == "__main__":
    raise SystemExit(main())
