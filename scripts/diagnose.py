#!/usr/bin/env python3
"""3-minute operator diagnostic CLI for Row 42 keeper (<60s, zero secret output)."""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from row42.ledger import RunsLedger
from row42.sanitizer import to_public_receipt, to_public_status


def _next_check_hint(receipt: dict[str, object]) -> str:
    status = receipt.get("lifecycle_status")
    stage = receipt.get("error_stage")
    gw = receipt.get("gateway_summary") or {}
    reach = receipt.get("drill_reachability") or {}
    if status == "completed":
        return "none (run completed cleanly)"
    if status == "completed_upload_failed":
        return "check Box Connector upload path, receipts folder permissions, and retry owner upload"
    if stage == "downloading":
        if isinstance(gw, dict) and gw.get("attribution") == "gateway_policy":
            return "verify Box Connector sprite_labels=['keeper'] and endpoint policy via gateway/list"
        return "verify Box fixture file_id and Box API status via read-only gateway probe"
    if stage == "drilling":
        if isinstance(reach, dict) and reach.get("dns_ok") is False:
            return "check Sprites internal service grant (keeper -> drill-api) and sprite-env discover"
        if isinstance(reach, dict) and reach.get("tcp_ok") is False:
            return "verify drill-api service is registered and listening on port 8081"
        if isinstance(reach, dict) and reach.get("health_ok") is False:
            return "inspect drill service logs (fly sprites logs -s row42-drill)"
        return "inspect drill restore timeout or contract version mismatch"
    if status == "interrupted":
        return "keeper restarted mid-run; inspect pending upload reconciliations and trigger a fresh run"
    return "inspect latest stage telemetry and re-run a single fixture probe"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Row 42 keeper 3 AM diagnostic CLI")
    parser.add_argument("--latest", action="store_true", help="Inspect the latest recorded run")
    parser.add_argument("--db", type=Path, required=True, help="Path to keeper SQLite ledger")
    parser.add_argument("--next-run-at", default=None, help="Optional scheduled next_run_at ISO timestamp")
    args = parser.parse_args(argv)

    ledger = RunsLedger(args.db)
    try:
        latest = ledger.get_latest_run()
        latest_uploaded = ledger.get_latest_uploaded_box_run()
        schedule = ledger.get_schedule_summary(next_run_at=args.next_run_at)
        pending_reconcile = ledger.list_pending_upload_reconciliations()
    finally:
        ledger.close()

    pub_status = to_public_status(
        service_status="ok",
        latest_run=latest,
        latest_uploaded_box_run=latest_uploaded,
        box_receipts_folder_url=None,
        schedule=schedule,
    )
    sched = pub_status["schedule"]
    print("=== Row 42 Keeper Diagnostics ===")
    print(
        f"schedule: next_run_at={sched['next_run_at']} "
        f"last_attempt_at={sched['last_attempt_at']} "
        f"last_success_at={sched['last_success_at']}"
    )
    print(f"pending_upload_reconciliations: {len(pending_reconcile)}")

    if latest is None:
        print("latest_run: none (no runs recorded yet)")
        return 0

    rec = to_public_receipt(latest)
    timings = rec["stage_timings_ms"]
    gw = rec["gateway_summary"]
    reach = rec["drill_reachability"]
    print(f"run_id: {rec['run_id']}")
    print(
        f"state: lifecycle={rec['lifecycle_status']} trigger={rec['trigger_source']} "
        f"fixture={rec['fixture_id']} verdict={rec['verdict']} "
        f"upload_status={rec['upload_status']} error_stage={rec['error_stage']}"
    )
    print(
        f"timings_ms: download={timings['download_ms']} drill={timings['drill_ms']} "
        f"upload={timings['upload_ms']} total={timings['total_ms']}"
    )
    print(f"gateway: http_status={gw['http_status']} attribution={gw['attribution']}")
    print(
        f"drill_reachability: dns_ok={reach['dns_ok']} tcp_ok={reach['tcp_ok']} "
        f"health_ok={reach['health_ok']} connect_ms={reach['connect_ms']}"
    )
    print(f"next_check: {_next_check_hint(rec)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
