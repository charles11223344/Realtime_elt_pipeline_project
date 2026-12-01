"""Portable one-worker entry point for the FastAPI container."""

from __future__ import annotations

import os
from pathlib import Path
import sys

import uvicorn

# Running this file by path puts scripts/ first on sys.path instead of the
# project root, so uvicorn could not import "api.app". Make the project root
# importable no matter which directory the launcher starts from.
PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

DEFAULT_PORT = 8000
MIN_PORT = 1
MAX_PORT = 65_535
_PORT_ERROR = "PORT must be a decimal integer from 1 through 65535"


def parse_port(value: str | None) -> int:
    """Return the configured TCP port, or the local default when it is absent."""
    if value is None:
        return DEFAULT_PORT
    if not value.isascii() or not value.isdecimal():
        raise ValueError(_PORT_ERROR)

    port = int(value, 10)
    if not MIN_PORT <= port <= MAX_PORT:
        raise ValueError(_PORT_ERROR)
    return port


def main() -> None:
    """Start the API on all interfaces with one process worker."""
    try:
        port = parse_port(os.environ.get("PORT"))
    except ValueError as error:
        raise SystemExit(str(error)) from None

    uvicorn.run(
        "api.app:app",
        host="0.0.0.0",
        port=port,
        workers=1,
    )


if __name__ == "__main__":
    main()
