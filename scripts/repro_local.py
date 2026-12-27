#!/usr/bin/env python3
"""Zero-dependency one-command local reproduction of Row 42 (SQLite WAL silent loss + isolated drill)."""

from __future__ import annotations

import json
import sys
import tempfile
import threading
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from row42.drill_client import DrillClient
from row42.drill_server import DrillServerConfig, create_drill_server
from row42.fixtures import generate_fixtures
from row42.verdict import FreshnessReference, compute_verdict


def main() -> int:
    with tempfile.TemporaryDirectory(prefix="row42-repro-") as tmp:
        tmp_path = Path(tmp)
        fixtures_dir = tmp_path / "fixtures"
        manifest = generate_fixtures(fixtures_dir)

        drill_work = tmp_path / "drill-work"
        drill_work.mkdir()
        drill_server = create_drill_server(
            DrillServerConfig(
                host="127.0.0.1",
                port=0,
                work_root=drill_work,
                timeout_seconds=10.0,
                egress_probe_host="nonexistent.row42.invalid",
            )
        )
        threading.Thread(target=drill_server.serve_forever, daemon=True).start()
        host, port = drill_server.server_address
        client = DrillClient(f"http://{host}:{port}", timeout_seconds=10.0)

        results: list[dict[str, object]] = []
        try:
            for fid in ("ghost_wal_cp", "healthy_backup", "corrupt_truncated"):
                meta = manifest["fixtures"][fid]
                ref_raw = meta["freshness_reference"]
                ref = FreshnessReference(
                    expected_row_count=int(ref_raw["expected_row_count"]),
                    expected_max_id=int(ref_raw["expected_max_id"]),
                    expected_newest_date=str(ref_raw["expected_newest_date"]),
                )
                payload = (fixtures_dir / meta["filename"]).read_bytes()
                call = client.execute_drill(f"local_{fid}", payload)
                verdict = compute_verdict(call.observations, ref)
                results.append(
                    {
                        "fixture_id": fid,
                        "size_bytes": len(payload),
                        "integrity_ok": call.observations.integrity_ok,
                        "row_count": call.observations.row_count,
                        "newest_row_date": call.observations.newest_row_date,
                        "missing_rows": verdict.missing_rows,
                        "lag_days": verdict.lag_days,
                        "verdict": verdict.verdict,
                        "egress_blocked": call.observations.egress_blocked,
                    }
                )
        finally:
            drill_server.shutdown()
            drill_server.server_close()

    print("=== Row 42 Local SQLite WAL Restore Reproduction ===")
    for row in results:
        print(
            f"- {row['fixture_id']:18s} | {row['size_bytes']:5d} B "
            f"| integrity_ok={str(row['integrity_ok']):5s} "
            f"| rows={str(row['row_count']):>4s}/42 "
            f"| newest={str(row['newest_row_date']):>10s} "
            f"| lag_days={str(row['lag_days']):>4s} "
            f"| verdict={row['verdict']}"
        )
    print(json.dumps({"schema_version": 1, "results": results}, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
