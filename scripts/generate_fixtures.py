#!/usr/bin/env python3
"""Generate the 3 canonical Row 42 synthetic SQLite backup fixtures."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from row42.fixtures import generate_fixtures


def main() -> int:
    parser = argparse.ArgumentParser(description="Generate Row 42 synthetic SQLite backup fixtures")
    parser.add_argument(
        "--out-dir",
        type=Path,
        default=REPO_ROOT / "fixtures",
        help="Output directory for synthetic fixtures and manifest.json",
    )
    args = parser.parse_args()
    manifest = generate_fixtures(args.out_dir)
    print(json.dumps(manifest, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
