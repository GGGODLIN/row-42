#!/usr/bin/env python3
"""CLI trigger for scheduled Sprites 2 cron automations and owner runs."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from row42.keeper_server import KeeperApp, load_keeper_config


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run Row 42 backup restore drill via CLI")
    parser.add_argument("--config", type=Path, required=True, help="Path to keeper deploy config JSON")
    parser.add_argument("--trigger", choices=("cron", "owner"), required=True, help="Trigger source")
    parser.add_argument("--fixture", default=None, help="Single fixture_id to run (omit to run all)")
    args = parser.parse_args(argv)

    cfg = load_keeper_config(args.config)
    app = KeeperApp(cfg, reconcile_on_startup=False)
    try:
        targets = [args.fixture] if args.fixture else list(app.fixtures.keys())
        if not targets:
            print("Error: no fixtures configured or selected to run.", file=sys.stderr)
            return 2
        results = [app.run_drill_sync(fid, args.trigger) for fid in targets]
    finally:
        app.close()

    print(json.dumps(results, indent=2, sort_keys=True))
    return 0 if all(r.get("lifecycle_status") == "completed" for r in results) else 1


if __name__ == "__main__":
    raise SystemExit(main())
