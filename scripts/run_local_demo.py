"""One-command zero-AWS local launcher for the real-time ELT pipeline & dashboard.

Usage:
    python scripts/run_local_demo.py
    python scripts/run_local_demo.py --port 8000 --seed
"""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))


def main() -> None:
    parser = argparse.ArgumentParser(description="Run the Realtime ELT Pipeline locally (no AWS needed).")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument("--seed", action="store_true", help="Send an initial sample burst for demo-user-1 on startup")
    args = parser.parse_args()

    os.environ["LOCAL_MODE"] = "true"
    os.environ["ENABLE_DEMO_ENDPOINTS"] = "true"
    if args.seed:
        os.environ["LOCAL_SEED_DEMO"] = "true"

    print("=" * 68)
    print("  Realtime ELT Feature & Inference Pipeline — LOCAL DEMO MODE")
    print("=" * 68)
    print(f"  Dashboard : http://{args.host}:{args.port}/dashboard")
    print(f"  API Docs  : http://{args.host}:{args.port}/docs")
    print(f"  Health    : http://{args.host}:{args.port}/health")
    print("  Press Ctrl+C to stop.")
    print("=" * 68)

    import uvicorn

    uvicorn.run("api.app:app", host=args.host, port=args.port, reload=False)


if __name__ == "__main__":
    main()
