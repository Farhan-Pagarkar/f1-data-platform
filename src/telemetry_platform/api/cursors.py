"""Opaque cursor encoding for keyset pagination on (timestamp, row_id)."""

from __future__ import annotations

import base64
import json
from datetime import datetime, timezone


def encode_cursor(timestamp: datetime, row_id: str) -> str:
    """Encode a UTC timestamp and tie-breaking row ID into a URL-safe cursor string."""
    if timestamp.tzinfo is None:
        raise ValueError("Cursor timestamp must be timezone-aware.")
    payload = {
        "ts": timestamp.astimezone(timezone.utc).isoformat(),
        "id": str(row_id),
    }
    raw = json.dumps(payload, separators=(",", ":")).encode("utf-8")
    return base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=")


def decode_cursor(cursor: str) -> tuple[datetime, str]:
    """Decode and validate a pagination cursor back to (timestamp_utc, row_id)."""
    if not cursor or not cursor.strip():
        raise ValueError("Cursor must be non-empty.")

    padded = cursor + "=" * ((4 - len(cursor) % 4) % 4)
    try:
        decoded = base64.urlsafe_b64decode(padded.encode("ascii"))
        payload = json.loads(decoded.decode("utf-8"))
    except Exception as exc:
        raise ValueError("Invalid pagination cursor.") from exc

    if not isinstance(payload, dict) or "ts" not in payload or "id" not in payload:
        raise ValueError("Invalid pagination cursor structure.")

    ts_raw = payload["ts"]
    row_id = payload["id"]
    if not isinstance(ts_raw, str) or not isinstance(row_id, str) or not row_id.strip():
        raise ValueError("Invalid pagination cursor values.")

    try:
        ts = datetime.fromisoformat(ts_raw.replace("Z", "+00:00"))
    except ValueError as exc:
        raise ValueError("Invalid pagination cursor timestamp.") from exc
    if ts.tzinfo is None:
        raise ValueError("Pagination cursor timestamp must include timezone.")

    return ts.astimezone(timezone.utc), row_id
