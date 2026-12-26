"""Reusable OpenF1 client for retrieving historical telemetry without F1 TV login."""

from __future__ import annotations

import json
import logging
import time
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pandas as pd
import requests

from telemetry_platform.config import SessionConfig
from telemetry_platform.ingestion.fastf1_client import TelemetryIngestionError

logger = logging.getLogger(__name__)

OPENF1_BASE_URL = "https://api.openf1.org/v1"

# Map standard F1 session codes (used by FastF1/CLI) to OpenF1 session_name values.
SESSION_CODE_TO_OPENF1_NAME: dict[str, str] = {
    "R": "Race",
    "Q": "Qualifying",
    "S": "Sprint",
    "SS": "Sprint Shootout",
    "SQ": "Sprint Qualifying",
    "FP1": "Practice 1",
    "FP2": "Practice 2",
    "FP3": "Practice 3",
}


def _cache_dir_for_openf1(cache_dir: Path | str) -> Path:
    resolved = Path(cache_dir).expanduser() / "openf1"
    resolved.mkdir(parents=True, exist_ok=True)
    return resolved


def _normalize_session_name(session_type: str) -> str:
    cleaned = session_type.strip()
    return SESSION_CODE_TO_OPENF1_NAME.get(cleaned.upper(), cleaned)


def _get_json(
    http: requests.Session,
    endpoint: str,
    params: dict[str, Any] | None = None,
    raw_query: str | None = None,
    *,
    timeout: float = 30.0,
    max_retries: int = 5,
    empty_on_404: bool = False,
) -> list[dict[str, Any]]:
    """Fetch a JSON list from OpenF1 with retry/backoff for transient errors and 429 limits."""
    url = f"{OPENF1_BASE_URL}/{endpoint}"
    if raw_query:
        url = f"{url}?{raw_query}"

    last_exc: Exception | None = None
    for attempt in range(1, max_retries + 1):
        try:
            response = http.get(url, params=params if not raw_query else None, timeout=timeout)
            # OpenF1 returns 404 instead of an empty list when a time window has no rows.
            if response.status_code == 404 and empty_on_404:
                logger.info("OpenF1 returned 404 (no rows in window) for %s", endpoint)
                return []
            if response.status_code == 429 and attempt < max_retries:
                retry_after = getattr(response, "headers", {}).get("Retry-After")
                if retry_after and str(retry_after).isdigit():
                    wait_s = min(float(retry_after), 60.0)
                else:
                    wait_s = min(5.0 * (2 ** (attempt - 1)), 30.0)
                logger.warning("OpenF1 rate limit (429) on %s; retrying in %.1fs", endpoint, wait_s)
                time.sleep(wait_s)
                continue
            response.raise_for_status()
            payload = response.json()
            if not isinstance(payload, list):
                raise TelemetryIngestionError(
                    f"Unexpected OpenF1 response format for '{endpoint}': {type(payload).__name__}"
                )
            return payload
        except (requests.RequestException, ValueError) as exc:
            last_exc = exc
            if attempt < max_retries:
                wait_s = 1.5 * attempt
                logger.warning(
                    "OpenF1 request error on %s (attempt %d/%d): %s; retrying in %.1fs",
                    endpoint,
                    attempt,
                    max_retries,
                    exc,
                    wait_s,
                )
                time.sleep(wait_s)
                continue

    raise TelemetryIngestionError(f"OpenF1 request failed for '{endpoint}': {last_exc}") from last_exc


def _read_cache(cache_file: Path) -> list[dict[str, Any]] | None:
    if not cache_file.exists():
        return None
    try:
        return json.loads(cache_file.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        logger.warning("Ignoring unreadable OpenF1 cache file %s: %s", cache_file, exc)
        return None


def _write_cache(cache_file: Path, payload: list[dict[str, Any]]) -> None:
    cache_file.parent.mkdir(parents=True, exist_ok=True)
    cache_file.write_text(json.dumps(payload), encoding="utf-8")


def _resolve_meeting(
    http: requests.Session,
    season: int,
    event: str,
    cache_dir: Path,
) -> dict[str, Any]:
    cache_file = cache_dir / f"meetings_{season}.json"
    meetings = _read_cache(cache_file)
    if meetings is None:
        meetings = _get_json(http, "meetings", params={"year": season})
        _write_cache(cache_file, meetings)

    target = event.strip().lower()
    # Exact match on meeting_name, official name, country_name, or location first.
    for meeting in meetings:
        candidates = (
            str(meeting.get("meeting_name", "")).lower(),
            str(meeting.get("meeting_official_name", "")).lower(),
            str(meeting.get("country_name", "")).lower(),
            str(meeting.get("location", "")).lower(),
        )
        if target in candidates:
            return meeting

    # Fallback substring match (e.g., "Bahrain" matching "Bahrain Grand Prix").
    for meeting in meetings:
        haystack = " ".join(
            [
                str(meeting.get("meeting_name", "")).lower(),
                str(meeting.get("meeting_official_name", "")).lower(),
                str(meeting.get("country_name", "")).lower(),
                str(meeting.get("location", "")).lower(),
            ]
        )
        if target in haystack:
            return meeting

    available = [str(m.get("meeting_name", "")) for m in meetings]
    raise TelemetryIngestionError(
        f"Event '{event}' not found in OpenF1 {season} meetings. Available: {available}"
    )


def load_openf1_session(
    config: SessionConfig,
    *,
    http: requests.Session | None = None,
) -> dict[str, Any]:
    """Resolve OpenF1 meeting, session metadata, and driver list for the requested config."""
    session_http = http or requests.Session()
    cache_dir = _cache_dir_for_openf1(config.cache_dir)

    meeting = _resolve_meeting(session_http, config.season, config.event, cache_dir)
    meeting_key = int(meeting["meeting_key"])

    sessions_cache = cache_dir / f"sessions_{meeting_key}.json"
    sessions = _read_cache(sessions_cache)
    if sessions is None:
        sessions = _get_json(session_http, "sessions", params={"meeting_key": meeting_key})
        _write_cache(sessions_cache, sessions)

    target_name = _normalize_session_name(config.session_type).lower()
    matched_session = next(
        (
            s
            for s in sessions
            if str(s.get("session_name", "")).lower() == target_name
            or str(s.get("session_type", "")).lower() == target_name
        ),
        None,
    )
    if matched_session is None:
        available = [str(s.get("session_name", "")) for s in sessions]
        raise TelemetryIngestionError(
            f"Session '{config.session_type}' not found for {config.season} {config.event}. "
            f"Available: {available}"
        )

    session_key = int(matched_session["session_key"])
    drivers_cache = cache_dir / f"drivers_{session_key}.json"
    drivers = _read_cache(drivers_cache)
    if drivers is None:
        drivers = _get_json(session_http, "drivers", params={"session_key": session_key})
        _write_cache(drivers_cache, drivers)

    logger.info(
        "Loaded OpenF1 session: key=%d (%s - %s), %d drivers",
        session_key,
        meeting.get("meeting_name"),
        matched_session.get("session_name"),
        len(drivers),
    )

    return {
        "source": "openf1",
        "meeting": meeting,
        "session": matched_session,
        "drivers": drivers,
        "cache_dir": str(cache_dir),
    }


def get_openf1_available_drivers(session_bundle: dict[str, Any]) -> list[str]:
    """Return sorted unique driver abbreviations from an OpenF1 session bundle."""
    drivers = session_bundle.get("drivers", [])
    acronyms = {
        str(d.get("name_acronym", "")).strip().upper()
        for d in drivers
        if d.get("name_acronym")
    }
    if acronyms:
        return sorted(acronyms)
    return sorted(
        str(d.get("driver_number", "")).strip()
        for d in drivers
        if d.get("driver_number") is not None
    )


def _find_driver_number(session_bundle: dict[str, Any], driver: str) -> int:
    target = driver.strip().upper()
    if not target:
        raise ValueError("driver must be a non-empty string")

    for entry in session_bundle.get("drivers", []):
        acronym = str(entry.get("name_acronym", "")).strip().upper()
        number = entry.get("driver_number")
        if acronym == target or str(number) == target:
            return int(number)

    available = get_openf1_available_drivers(session_bundle)
    raise TelemetryIngestionError(
        f"Driver '{target}' not found in OpenF1 session. Available drivers: {available}"
    )


def _parse_iso_utc(value: str) -> datetime:
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


@dataclass(frozen=True)
class DriverExtractionResult:
    """Extraction outcome for a single participating driver."""

    driver_number: int
    name_acronym: str | None
    full_name: str | None
    status: str  # "ok", "empty", or "failed"
    row_count: int
    error: str | None = None
    from_cache: bool = False

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class MultiDriverExtraction:
    """Collected telemetry and per-driver outcomes for an OpenF1 session."""

    session_bundle: dict[str, Any]
    drivers: list[dict[str, Any]]
    telemetry_by_driver: dict[int, pd.DataFrame]
    results: list[DriverExtractionResult]

    @property
    def has_failures(self) -> bool:
        return any(r.status == "failed" for r in self.results)

    @property
    def has_empty(self) -> bool:
        return any(r.status == "empty" for r in self.results)


def _deduplicate_drivers(drivers: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Deduplicate participating drivers by driver_number in ascending order."""
    by_number: dict[int, dict[str, Any]] = {}
    for entry in drivers:
        raw_number = entry.get("driver_number")
        if raw_number is None:
            continue
        driver_number = int(raw_number)
        if driver_number not in by_number:
            by_number[driver_number] = entry
    return [by_number[num] for num in sorted(by_number)]


def extract_openf1_session_telemetry(
    session_bundle: dict[str, Any],
    *,
    chunk_minutes: int = 30,
    request_interval_s: float = 0.5,
    http: requests.Session | None = None,
) -> MultiDriverExtraction:
    """Fetch raw car_data sequentially for every participating driver in a session.

    Per-driver failures are recorded and logged rather than silently treated as complete.
    """
    session_info = session_bundle["session"]
    session_key = int(session_info["session_key"])
    cache_dir = Path(session_bundle["cache_dir"])
    unique_drivers = _deduplicate_drivers(session_bundle.get("drivers", []))

    if not unique_drivers:
        raise TelemetryIngestionError(
            f"No participating drivers found for OpenF1 session_key={session_key}."
        )

    session_http = http or requests.Session()
    telemetry_by_driver: dict[int, pd.DataFrame] = {}
    results: list[DriverExtractionResult] = []

    logger.info(
        "Starting multi-driver OpenF1 extraction for session_key=%d (%d drivers)",
        session_key,
        len(unique_drivers),
    )

    for entry in unique_drivers:
        driver_number = int(entry["driver_number"])
        acronym = str(entry["name_acronym"]).strip().upper() if entry.get("name_acronym") else None
        full_name = str(entry["full_name"]).strip() if entry.get("full_name") else None
        cache_file = cache_dir / f"car_data_{session_key}_{driver_number}.json"
        was_cached = cache_file.exists()

        try:
            # Lookup by driver number so entries missing name_acronym still work.
            df = extract_openf1_driver_telemetry(
                session_bundle,
                str(driver_number),
                chunk_minutes=chunk_minutes,
                request_interval_s=request_interval_s,
                http=session_http,
            )
        except TelemetryIngestionError as exc:
            logger.error(
                "Failed extracting OpenF1 telemetry for driver #%d (%s): %s",
                driver_number,
                acronym or "unknown",
                exc,
            )
            results.append(
                DriverExtractionResult(
                    driver_number=driver_number,
                    name_acronym=acronym,
                    full_name=full_name,
                    status="failed",
                    row_count=0,
                    error=str(exc),
                    from_cache=False,
                )
            )
            continue

        if df.empty:
            results.append(
                DriverExtractionResult(
                    driver_number=driver_number,
                    name_acronym=acronym,
                    full_name=full_name,
                    status="empty",
                    row_count=0,
                    from_cache=was_cached,
                )
            )
            continue

        telemetry_by_driver[driver_number] = df
        results.append(
            DriverExtractionResult(
                driver_number=driver_number,
                name_acronym=acronym,
                full_name=full_name,
                status="ok",
                row_count=int(len(df)),
                from_cache=was_cached,
            )
        )

    ok_count = sum(1 for r in results if r.status == "ok")
    empty_count = sum(1 for r in results if r.status == "empty")
    failed_count = sum(1 for r in results if r.status == "failed")
    logger.info(
        "Completed multi-driver extraction for session_key=%d: ok=%d, empty=%d, failed=%d",
        session_key,
        ok_count,
        empty_count,
        failed_count,
    )

    return MultiDriverExtraction(
        session_bundle=session_bundle,
        drivers=unique_drivers,
        telemetry_by_driver=telemetry_by_driver,
        results=results,
    )


def extract_openf1_driver_telemetry(
    session_bundle: dict[str, Any],
    driver: str,
    *,
    chunk_minutes: int = 30,
    request_interval_s: float = 0.5,
    http: requests.Session | None = None,
) -> pd.DataFrame:
    """Fetch raw car_data telemetry for one driver across the full session in UTC chunks.

    Raw OpenF1 column names and values are preserved as returned by the API.
    """
    if chunk_minutes <= 0:
        raise ValueError("chunk_minutes must be positive")

    session_info = session_bundle["session"]
    session_key = int(session_info["session_key"])
    driver_number = _find_driver_number(session_bundle, driver)
    cache_dir = Path(session_bundle["cache_dir"])

    cache_file = cache_dir / f"car_data_{session_key}_{driver_number}.json"
    cached_rows = _read_cache(cache_file)
    if cached_rows is not None:
        logger.info(
            "Loaded %d cached OpenF1 telemetry rows for driver %s (#%d)",
            len(cached_rows),
            driver.upper(),
            driver_number,
        )
        return pd.DataFrame(cached_rows)

    start_dt = _parse_iso_utc(session_info["date_start"])
    end_dt = _parse_iso_utc(session_info["date_end"])
    step = timedelta(minutes=chunk_minutes)

    session_http = http or requests.Session()
    all_rows: list[dict[str, Any]] = []
    window_start = start_dt

    while window_start < end_dt:
        window_end = min(window_start + step, end_dt)
        start_iso = window_start.strftime("%Y-%m-%dT%H:%M:%S+00:00")
        end_iso = window_end.strftime("%Y-%m-%dT%H:%M:%S+00:00")
        raw_query = (
            f"session_key={session_key}&driver_number={driver_number}"
            f"&date>={start_iso}&date<{end_iso}"
        )
        logger.info(
            "Fetching OpenF1 car_data: session=%d driver=%s (#%d) [%s, %s)",
            session_key,
            driver.upper(),
            driver_number,
            start_iso,
            end_iso,
        )
        chunk = _get_json(session_http, "car_data", raw_query=raw_query, empty_on_404=True)
        all_rows.extend(chunk)
        window_start = window_end
        if window_start < end_dt and request_interval_s > 0:
            time.sleep(request_interval_s)

    if not all_rows:
        logger.warning(
            "No OpenF1 car_data rows returned for session=%d driver=%s (#%d)",
            session_key,
            driver.upper(),
            driver_number,
        )
        return pd.DataFrame()

    _write_cache(cache_file, all_rows)
    logger.info(
        "Retrieved %d raw OpenF1 telemetry rows for driver %s (#%d)",
        len(all_rows),
        driver.upper(),
        driver_number,
    )
    return pd.DataFrame(all_rows)
