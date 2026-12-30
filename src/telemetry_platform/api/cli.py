"""CLI entrypoint for serving the FastAPI telemetry backend (`f1-api`)."""

from __future__ import annotations

import argparse
import logging
from collections.abc import Sequence

from telemetry_platform.api.app import create_app
from telemetry_platform.api.config import load_api_config


def _configure_logging(verbose: bool = False) -> None:
    level = logging.DEBUG if verbose else logging.INFO
    logging.basicConfig(
        level=level,
        format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
    )


def build_api_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="f1-api",
        description="Run the F1 Telemetry FastAPI backend server.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    serve_cmd = sub.add_parser("serve", help="Start the FastAPI server with one Uvicorn worker.")
    serve_cmd.add_argument("--host", type=str, help="Bind host (default: 127.0.0.1)")
    serve_cmd.add_argument("--port", type=int, help="Bind port (default: 8000)")
    serve_cmd.add_argument("--reload", action="store_true", help="Enable dev auto-reload")
    serve_cmd.add_argument("--verbose", action="store_true", help="Enable debug logging")
    return parser


def api_main(argv: Sequence[str] | None = None) -> int:
    parser = build_api_parser()
    args = parser.parse_args(argv)
    _configure_logging(verbose=args.verbose)

    config = load_api_config(host=args.host, port=args.port)
    import uvicorn

    if args.reload:
        uvicorn.run(
            "telemetry_platform.api.app:create_app",
            factory=True,
            host=config.host,
            port=config.port,
            reload=True,
            workers=1,
        )
    else:
        app = create_app(config)
        uvicorn.run(app, host=config.host, port=config.port, workers=1)
    return 0


if __name__ == "__main__":
    raise SystemExit(api_main())
