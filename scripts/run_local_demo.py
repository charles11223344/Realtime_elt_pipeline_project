"""Run the inference API locally with the in-process Kinesis/DynamoDB/SQS backend.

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
    parser = argparse.ArgumentParser(description="Run the pipeline API locally without AWS.")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument("--seed", action="store_true", help="Seed initial events for demo-user-1 on startup")
    args = parser.parse_args()

    os.environ["LOCAL_MODE"] = "true"
    os.environ["ENABLE_DEMO_ENDPOINTS"] = "true"
    if args.seed:
        os.environ["LOCAL_SEED_DEMO"] = "true"

    print(f"Dashboard : http://{args.host}:{args.port}/dashboard")
    print(f"API docs  : http://{args.host}:{args.port}/docs")
    print(f"Health    : http://{args.host}:{args.port}/health")

    import uvicorn

    uvicorn.run("api.app:app", host=args.host, port=args.port, reload=False)


if __name__ == "__main__":
    main()
