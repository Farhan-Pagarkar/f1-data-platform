"""Optional API + PostgreSQL integration test; skipped when PostgreSQL is unavailable."""

from __future__ import annotations

import os
import socket
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from telemetry_platform.api import ApiConfig, create_app
from telemetry_platform.storage import (
    init_database,
    load_metadata_from_parquet,
    load_postgres_config,
)


def _pg_reachable() -> bool:
    host = os.getenv("POSTGRES_HOST", "localhost")
    port = int(os.getenv("POSTGRES_PORT", "5432"))
    try:
        with socket.create_connection((host, port), timeout=1.0):
            return True
    except OSError:
        return False


@pytest.mark.skipif(not _pg_reachable(), reason="PostgreSQL is not reachable")
def test_api_sessions_and_metadata_against_postgres() -> None:
    t_path = Path("data/processed/2024_bahrain-grand-prix_r_telemetry.parquet")
    d_path = Path("data/processed/2024_bahrain-grand-prix_r_drivers.parquet")
    if not t_path.exists() or not d_path.exists():
        pytest.skip("Processed 2024 Bahrain GP Parquet datasets not found locally.")

    pg_cfg = load_postgres_config()
    init_database(pg_cfg)
    load_metadata_from_parquet(t_path, d_path, pg_cfg)

    cfg = ApiConfig(postgres=pg_cfg, enable_websocket_kafka=False)
    app = create_app(cfg)
    with TestClient(app) as client:
        assert client.get("/health/ready").status_code == 200
        resp = client.get("/api/v1/sessions/9472")
        assert resp.status_code == 200
        assert resp.json()["driver_count"] == 20
        assert len(client.get("/api/v1/sessions/9472/drivers").json()["items"]) == 20
