"""Acceptance, Conditional PBT (P1/P2/P3), and Finite Exhaustive (P5) tests for Ticket 03."""

from __future__ import annotations

import datetime as dt
import json
import random
import tempfile
import unittest
from pathlib import Path

from row42.drill_contract import DrillContractError, DrillObservations, parse_drill_response
from row42.ledger import (
    ACTIVE_STATUSES,
    TERMINAL_STATUSES,
    InvalidTransitionError,
    RunsLedger,
    receipt_filename_for,
)
from row42.sanitizer import (
    PUBLIC_RECEIPT_KEYS,
    PUBLIC_STATUS_KEYS,
    to_public_receipt,
    to_public_status,
)
from row42.verdict import FreshnessReference, VerdictResult, compute_verdict


def _obs(
    *,
    run_id: str = "run_001",
    integrity_ok: bool = True,
    integrity_detail: str = "ok",
    row_count: int | None = 42,
    max_id: int | None = 42,
    newest_row_date: str | None = "2026-12-26",
) -> DrillObservations:
    return DrillObservations(
        schema_version=1,
        run_id=run_id,
        integrity_ok=integrity_ok,
        integrity_detail=integrity_detail,
        row_count=row_count,
        max_id=max_id,
        newest_row_date=newest_row_date,
        egress_blocked=True,
        egress_probe_error="gaierror: Could not resolve host",
        policy_immutable_403=True,
        duration_ms=145,
    )


class Ticket03ConcreteCapabilityTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self.tmp.name) / "keeper.db"
        self.ref = FreshnessReference(
            expected_row_count=42,
            expected_max_id=42,
            expected_newest_date="2026-12-26",
        )

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_ac1_verdict_engine_concrete_examples(self) -> None:
        # Healthy backup -> PASS
        res_ok = compute_verdict(_obs(row_count=42, max_id=42, newest_row_date="2026-12-26"), self.ref)
        self.assertEqual(res_ok.verdict, "PASS")
        self.assertEqual(res_ok.missing_rows, 0)
        self.assertEqual(res_ok.lag_days, 0)

        # Ghost WAL cp -> STALE_DATA_LOSS with exact missing_rows=1 and lag_days=89
        res_ghost = compute_verdict(_obs(row_count=41, max_id=41, newest_row_date="2026-09-28"), self.ref)
        self.assertEqual(res_ghost.verdict, "STALE_DATA_LOSS")
        self.assertEqual(res_ghost.missing_rows, 1)
        self.assertEqual(res_ghost.lag_days, 89)

        # Corrupt truncated -> CORRUPT
        res_corrupt = compute_verdict(
            _obs(integrity_ok=False, integrity_detail="malformed", row_count=None, max_id=None, newest_row_date=None),
            self.ref,
        )
        self.assertEqual(res_corrupt.verdict, "CORRUPT")
        self.assertIsNone(res_corrupt.missing_rows)
        self.assertIsNone(res_corrupt.lag_days)

        # Missing freshness reference -> INCONCLUSIVE
        res_inc = compute_verdict(_obs(row_count=42, max_id=42, newest_row_date="2026-12-26"), None)
        self.assertEqual(res_inc.verdict, "INCONCLUSIVE")
        self.assertIsNone(res_inc.missing_rows)
        self.assertIsNone(res_inc.lag_days)

    def test_ac2_allowlist_serializers_strip_sensitive_fields(self) -> None:
        secrets = [
            "conn_box_9911secret",
            "org-slug-private-xyz",
            "private.owner@example.com",
            "Bearer sk-synthetic-token-12345",
            "/".join(["", "Users", "synthetic-dev", "secrets", "box.key"]),
            "http://sprite.internal/v1/gateway/box/conn_box_9911secret/2.0/files/1",
        ]
        dirty_record = {
            "schema_version": 1,
            "run_id": "run_clean_42",
            "lifecycle_status": "completed",
            "fixture_id": "ghost_wal_cp",
            "trigger_source": "owner",
            "execution_mode": "LIVE_BOX_RECEIPT_UPLOADED",
            "captured_at": "2026-12-27T02:00:00Z",
            "integrity_ok": True,
            "row_count": 41,
            "expected_row_count": 42,
            "newest_row_date": "2026-09-28",
            "expected_newest_date": "2026-12-26",
            "missing_rows": 1,
            "lag_days": 89,
            "verdict": "STALE_DATA_LOSS",
            "upload_status": "uploaded",
            "receipt_filename": "receipt-run_clean_42.json",
            "egress_blocked": True,
            "policy_immutable_403": True,
            "delete_protection_status": "PROTECTED",
            "keyless_env_token_count": 0,
            "stage_timings_ms": {"download_ms": 180, "drill_ms": 120, "upload_ms": 95, "total_ms": 395, "secret": secrets[0]},
            "gateway_summary": {"http_status": 201, "attribution": "box_upstream", "raw_url": secrets[5]},
            "drill_reachability": {"dns_ok": True, "tcp_ok": True, "health_ok": True, "connect_ms": 40, "host": secrets[1]},
            "error_stage": None,
            "error_detail": f"{secrets[2]} {secrets[3]} {secrets[4]}",
            "box_gateway_url": secrets[5],
            "box_file_id": "123456",
        }
        # Positive control: raw input actually contains all synthetic secrets
        raw_input_json = json.dumps(dirty_record)
        for s in secrets:
            self.assertTrue(s in raw_input_json, "positive control: secret missing from raw input")

        public_receipt = to_public_receipt(dirty_record)
        self.assertEqual(set(public_receipt.keys()), PUBLIC_RECEIPT_KEYS)
        self.assertEqual(public_receipt["stage_timings_ms"]["download_ms"], 180)
        self.assertEqual(public_receipt["drill_reachability"]["connect_ms"], 40)

        public_status = to_public_status(
            service_status="ok",
            latest_run=dirty_record,
            latest_uploaded_box_run=dirty_record,
            box_receipts_folder_url="https://app.box.com/s/abcdef1234567890",
            schedule={
                "next_run_at": "2027-01-03T08:00:00Z",
                "last_attempt_at": "2026-12-27T02:00:00Z",
                "last_success_at": "2026-12-27T02:00:00Z",
                "extra_leak": secrets[2],
            },
        )
        self.assertEqual(set(public_status.keys()), PUBLIC_STATUS_KEYS)
        out_json = json.dumps({"receipt": public_receipt, "status": public_status})
        for s in secrets:
            self.assertFalse(s in out_json, "synthetic sensitive string leaked into public serializer output")

        # Bad gateway URL in box_receipts_folder_url must be scrubbed to None
        bad_status = to_public_status(
            service_status="ok",
            latest_run=None,
            latest_uploaded_box_run=None,
            box_receipts_folder_url=secrets[5],
            schedule=None,
        )
        self.assertIsNone(bad_status["box_receipts_folder_url"])

        # Regression test (blind verifier counterexamples): conn_*/org-* injected into run_id or receipt_filename
        for sensitive_id in ("conn_fake123", "org-fake123"):
            rec_s = to_public_receipt(
                {
                    "run_id": sensitive_id,
                    "upload_status": "uploaded",
                    "receipt_filename": f"receipt-{sensitive_id}.json",
                }
            )
            st_s = to_public_status(
                service_status="ok",
                latest_run={"run_id": sensitive_id},
                latest_uploaded_box_run=None,
                box_receipts_folder_url=None,
                schedule=None,
            )
            self.assertIsNone(rec_s["run_id"])
            self.assertIsNone(rec_s["receipt_filename"])
            self.assertFalse(sensitive_id in json.dumps(rec_s))
            self.assertFalse(sensitive_id in json.dumps(st_s))
        # Normal control run_id still preserved
        self.assertEqual(to_public_receipt({"run_id": "run-01"})["run_id"], "run-01")

    def test_ac3_ledger_lifecycle_monotonic_and_upload_failure_isolation(self) -> None:
        ledger = RunsLedger(self.db_path)
        try:
            # 1. Anonymous run cannot transition to uploading
            r_anon = ledger.create_run("run_anon_1", "anonymous_demo", "ghost_wal_cp", "box_f1")
            self.assertEqual(r_anon["lifecycle_status"], "created")
            self.assertEqual(r_anon["upload_status"], "skipped_by_policy")
            ledger.mark_downloading("run_anon_1")
            ledger.mark_drilling("run_anon_1", download_ms=50)
            obs = _obs(run_id="run_anon_1", row_count=41, max_id=41, newest_row_date="2026-09-28")
            ledger.mark_verdict_computed("run_anon_1", obs, compute_verdict(obs, self.ref), drill_ms=60)
            with self.assertRaises(InvalidTransitionError):
                ledger.mark_uploading("run_anon_1")
            done_anon = ledger.complete_readonly_run("run_anon_1", total_ms=110)
            self.assertEqual(done_anon["lifecycle_status"], "completed")
            self.assertEqual(done_anon["upload_status"], "skipped_by_policy")
            self.assertIsNone(done_anon["receipt_filename"])
            # Monotonic terminal state cannot revert
            with self.assertRaises(InvalidTransitionError):
                ledger.mark_failed("run_anon_1", error_detail="late error")

            # 2. Owner run with successful Box upload
            ledger.create_run("run_owner_ok", "owner", "healthy_backup", "box_f2")
            ledger.mark_downloading("run_owner_ok")
            ledger.mark_drilling("run_owner_ok", download_ms=40)
            obs2 = _obs(run_id="run_owner_ok", row_count=42, max_id=42, newest_row_date="2026-12-26")
            ledger.mark_verdict_computed("run_owner_ok", obs2, compute_verdict(obs2, self.ref), drill_ms=55)
            ledger.mark_uploading("run_owner_ok")
            done_ok = ledger.complete_upload("run_owner_ok", box_receipt_file_id="box_r_1", upload_ms=30, total_ms=125)
            self.assertEqual(done_ok["lifecycle_status"], "completed")
            self.assertEqual(done_ok["upload_status"], "uploaded")
            self.assertEqual(done_ok["execution_mode"], "LIVE_BOX_RECEIPT_UPLOADED")
            self.assertEqual(done_ok["receipt_filename"], receipt_filename_for("run_owner_ok"))
            self.assertEqual(done_ok["receipt_filename"], "receipt-run_owner_ok.json")

            # 3. Owner run with Box upload failure -> completed_upload_failed preserving verdict, receipt_filename=None
            ledger.create_run("run_owner_upfail", "owner", "ghost_wal_cp", "box_f1")
            ledger.mark_downloading("run_owner_upfail")
            ledger.mark_drilling("run_owner_upfail", download_ms=45)
            obs3 = _obs(run_id="run_owner_upfail", row_count=41, max_id=41, newest_row_date="2026-09-28")
            ledger.mark_verdict_computed("run_owner_upfail", obs3, compute_verdict(obs3, self.ref), drill_ms=70)
            ledger.mark_uploading("run_owner_upfail")
            upfail = ledger.fail_upload("run_owner_upfail", error_detail="HTTP 401", upload_ms=25, total_ms=140)
            self.assertEqual(upfail["lifecycle_status"], "completed_upload_failed")
            self.assertEqual(upfail["upload_status"], "failed")
            self.assertEqual(upfail["verdict"], "STALE_DATA_LOSS")
            self.assertIsNone(upfail["receipt_filename"])
            self.assertEqual(upfail["error_stage"], "uploading")

            # Latest uploaded Box run must still point to run_owner_ok, NOT run_owner_upfail
            snap = ledger.get_status_snapshot(include_pending=True)
            self.assertEqual(snap["latest_run"]["run_id"], "run_owner_upfail")
            self.assertEqual(snap["latest_uploaded_box_run"]["run_id"], "run_owner_ok")
        finally:
            ledger.close()

    def test_ac4_startup_reconciliation_marks_orphans_interrupted(self) -> None:
        ledger = RunsLedger(self.db_path)
        try:
            ledger.create_run("orphan_created", "owner", "ghost_wal_cp", "f1")
            ledger.create_run("orphan_uploading", "cron", "healthy_backup", "f2")
            ledger.mark_downloading("orphan_uploading")
            ledger.mark_drilling("orphan_uploading")
            obs = _obs(run_id="orphan_uploading")
            ledger.mark_verdict_computed("orphan_uploading", obs, compute_verdict(obs, self.ref))
            ledger.mark_uploading("orphan_uploading")
        finally:
            ledger.close()

        # Simulate keeper restart
        restarted = RunsLedger(self.db_path)
        try:
            interrupted_ids = restarted.reconcile_orphans_on_startup()
            self.assertEqual(set(interrupted_ids), {"orphan_created", "orphan_uploading"})

            r1 = restarted.get_run("orphan_created")
            self.assertEqual(r1["lifecycle_status"], "interrupted")
            self.assertEqual(r1["error_stage"], "created")

            r2 = restarted.get_run("orphan_uploading")
            self.assertEqual(r2["lifecycle_status"], "interrupted")
            self.assertEqual(r2["error_stage"], "uploading")
            self.assertEqual(r2["upload_status"], "pending")

            pending = restarted.get_status_snapshot(include_pending=True)["pending_upload_reconciliations"]
            self.assertEqual([row["run_id"] for row in pending], ["orphan_uploading"])
        finally:
            restarted.close()

    def test_ac5_drill_contract_v1_rejects_invalid_and_null_required_fields(self) -> None:
        valid_payload = {
            "schema_version": 1,
            "run_id": "run_p5_1",
            "integrity_ok": True,
            "integrity_detail": "ok",
            "row_count": 41,
            "max_id": 41,
            "newest_row_date": "2026-09-28",
            "egress_blocked": True,
            "egress_probe_error": "Could not resolve host",
            "policy_immutable_403": True,
            "duration_ms": 102,
        }
        parsed = parse_drill_response(json.dumps(valid_payload), expected_run_id="run_p5_1")
        self.assertEqual(parsed.row_count, 41)
        self.assertEqual(parsed.max_id, 41)

        # Reject wrong schema_version, bool-as-int, missing field, null row_count, null max_id, malformed JSON
        bad_cases = [
            json.dumps({**valid_payload, "schema_version": 2}),
            json.dumps({**valid_payload, "schema_version": True}),
            json.dumps({k: v for k, v in valid_payload.items() if k != "integrity_ok"}),
            json.dumps({**valid_payload, "row_count": None}),
            json.dumps({**valid_payload, "max_id": None}),
            "{not-json",
        ]
        for bad in bad_cases:
            with self.assertRaises(DrillContractError) as ctx:
                parse_drill_response(bad, expected_run_id="run_p5_1")
            self.assertEqual(ctx.exception.code, "DRILL_CONTRACT_ERROR")


def _p1_oracle(obs: DrillObservations, ref: FreshnessReference | None, res: VerdictResult) -> dict[str, bool]:
    """Independent oracle for P1 (Freshness & Verdict Soundness)."""
    if not obs.integrity_ok:
        return {
            "verdict_match": res.verdict == "CORRUPT",
            "missing_rows_match": res.missing_rows is None,
            "lag_days_match": res.lag_days is None,
        }
    if ref is None:
        return {
            "verdict_match": res.verdict == "INCONCLUSIVE",
            "missing_rows_match": res.missing_rows is None,
            "lag_days_match": res.lag_days is None,
        }
    expected_date = dt.date.fromisoformat(ref.expected_newest_date)
    actual_date = dt.date.fromisoformat(obs.newest_row_date) if obs.newest_row_date is not None else None
    assert obs.row_count is not None
    expected_missing = max(0, ref.expected_row_count - obs.row_count)
    expected_lag = max(0, (expected_date - actual_date).days) if actual_date is not None else None
    is_pass = (
        obs.row_count >= ref.expected_row_count
        and obs.max_id is not None
        and obs.max_id >= ref.expected_max_id
        and actual_date is not None
        and actual_date >= expected_date
    )
    return {
        "verdict_match": res.verdict == ("PASS" if is_pass else "STALE_DATA_LOSS"),
        "missing_rows_match": res.missing_rows == expected_missing,
        "lag_days_match": res.lag_days == expected_lag,
    }


EXPECTED_PUBLIC_RECEIPT_KEYS = frozenset(
    {
        "schema_version",
        "run_id",
        "lifecycle_status",
        "fixture_id",
        "trigger_source",
        "execution_mode",
        "captured_at",
        "integrity_ok",
        "row_count",
        "expected_row_count",
        "newest_row_date",
        "expected_newest_date",
        "missing_rows",
        "lag_days",
        "verdict",
        "upload_status",
        "receipt_filename",
        "egress_blocked",
        "policy_immutable_403",
        "delete_protection_status",
        "keyless_env_token_count",
        "stage_timings_ms",
        "gateway_summary",
        "drill_reachability",
        "error_stage",
    }
)
EXPECTED_PUBLIC_STATUS_KEYS = frozenset(
    {
        "schema_version",
        "service_status",
        "latest_run",
        "latest_uploaded_box_run",
        "box_receipts_folder_url",
        "schedule",
    }
)


def _p2_oracle(
    public_receipt: dict[str, object],
    public_status: dict[str, object],
    forbidden_substrings: list[str],
) -> dict[str, bool]:
    """Independent oracle for P2 (Public Receipt & Status PII/Secret Allowlist)."""
    serialized = json.dumps({"r": public_receipt, "s": public_status})
    timings = public_receipt.get("stage_timings_ms")
    gw = public_receipt.get("gateway_summary")
    reach = public_receipt.get("drill_reachability")
    sched = public_status.get("schedule")
    nested_keys_allowed = (
        isinstance(timings, dict)
        and set(timings.keys()).issubset({"download_ms", "drill_ms", "upload_ms", "total_ms"})
        and isinstance(gw, dict)
        and set(gw.keys()).issubset({"http_status", "attribution"})
        and isinstance(reach, dict)
        and set(reach.keys()).issubset({"dns_ok", "tcp_ok", "health_ok", "connect_ms"})
        and isinstance(sched, dict)
        and set(sched.keys()).issubset({"next_run_at", "last_attempt_at", "last_success_at"})
    )
    return {
        "receipt_keys_allowed": set(public_receipt.keys()).issubset(EXPECTED_PUBLIC_RECEIPT_KEYS),
        "status_keys_allowed": set(public_status.keys()).issubset(EXPECTED_PUBLIC_STATUS_KEYS),
        "nested_keys_allowed": nested_keys_allowed,
        "zero_leaks": all(sub not in serialized for sub in forbidden_substrings),
    }


def _p3_action_allowed(cur_status: str, act: str, trigger: str) -> bool:
    """Independent legal transition table for P3 state machine."""
    if act == "restart":
        return True
    allowed_sources: dict[str, set[str]] = {
        "download": {"created"},
        "drill": {"downloading"},
        "verdict": {"drilling"},
        "complete_readonly": {"verdict_computed"} if trigger == "anonymous_demo" else set(),
        "start_upload": {"verdict_computed"} if trigger != "anonymous_demo" else set(),
        "upload_ok": {"uploading"} if trigger != "anonymous_demo" else set(),
        "upload_409_reconcile": {"uploading"} if trigger != "anonymous_demo" else set(),
        "upload_fail": {"uploading"},
        "fail": {"created", "downloading", "drilling"},
    }
    return cur_status in allowed_sources.get(act, set())


def _p3_step_oracle(
    run_row: dict[str, object] | None,
    prev_terminal: str | None,
    trigger_source: str,
    expected_verdict: str | None = None,
) -> dict[str, bool]:
    """Independent per-step oracle for P3 (Lifecycle & Idempotent Upload State Machine)."""
    row_exists = run_row is not None
    if not row_exists:
        return {
            "row_exists": False,
            "terminal_monotonic": False,
            "anonymous_zero_uploads": False,
            "receipt_filename_valid": False,
            "upload_fail_preserves_verdict": False,
        }
    status = str(run_row["lifecycle_status"])
    upload_status = str(run_row["upload_status"])
    filename = run_row["receipt_filename"]
    run_id = str(run_row["run_id"])

    terminal_monotonic = prev_terminal is None or status == prev_terminal
    anonymous_zero_uploads = (
        trigger_source != "anonymous_demo"
        or (
            status != "uploading"
            and upload_status == "skipped_by_policy"
            and filename is None
        )
    )
    if filename is not None:
        receipt_filename_valid = (
            filename == f"receipt-{run_id}.json"
            and upload_status in ("uploaded", "reconciled_existing")
        )
    else:
        receipt_filename_valid = upload_status not in ("uploaded", "reconciled_existing")

    upload_fail_preserves_verdict = (
        status != "completed_upload_failed"
        or (
            run_row["verdict"] is not None
            and (expected_verdict is None or run_row["verdict"] == expected_verdict)
            and filename is None
            and upload_status == "failed"
        )
    )
    return {
        "row_exists": True,
        "terminal_monotonic": terminal_monotonic,
        "anonymous_zero_uploads": anonymous_zero_uploads,
        "receipt_filename_valid": receipt_filename_valid,
        "upload_fail_preserves_verdict": upload_fail_preserves_verdict,
    }


class Ticket03PropertyAndCalibrationTests(unittest.TestCase):
    def test_p1_shape2_property_and_oracle_calibration(self) -> None:
        rng = random.Random(4201)
        base_date = dt.date(2026, 1, 1)
        counts = {"PASS": 0, "STALE_DATA_LOSS": 0, "CORRUPT": 0, "INCONCLUSIVE": 0}

        for i in range(250):
            integrity_ok = rng.random() > 0.2
            if integrity_ok:
                row_count = rng.randint(0, 60)
                if row_count == 0:
                    max_id = None
                    newest_date = None
                else:
                    max_id = rng.randint(1, 70)
                    newest_date = (base_date + dt.timedelta(days=rng.randint(0, 364))).isoformat()
            else:
                row_count, max_id, newest_date = None, None, None

            obs = _obs(
                run_id=f"p1_{i}",
                integrity_ok=integrity_ok,
                integrity_detail="ok" if integrity_ok else "malformed",
                row_count=row_count,
                max_id=max_id,
                newest_row_date=newest_date,
            )
            if rng.random() < 0.2:
                ref = None
            else:
                ref = FreshnessReference(
                    expected_row_count=rng.randint(1, 50),
                    expected_max_id=rng.randint(1, 50),
                    expected_newest_date=(base_date + dt.timedelta(days=rng.randint(0, 364))).isoformat(),
                )
            res = compute_verdict(obs, ref)
            checks = _p1_oracle(obs, ref, res)
            self.assertTrue(all(checks.values()), f"P1 failed on case {i}: obs={obs}, ref={ref}, res={res}, checks={checks}")
            counts[res.verdict] += 1

        # Aggregate reachability witnesses across the 250-case batch
        for state, cnt in counts.items():
            self.assertGreater(cnt, 0, f"P1 reachability witness missing for {state}")

        # Role 3: Individual oracle calibration against synthetic bad verdicts
        sample_obs = _obs(row_count=41, max_id=41, newest_row_date="2026-09-28")
        sample_ref = FreshnessReference(42, 42, "2026-12-26")
        bad_verdict = VerdictResult("PASS", 1, 89, 42, 42, "2026-12-26")
        self.assertFalse(_p1_oracle(sample_obs, sample_ref, bad_verdict)["verdict_match"])
        bad_missing = VerdictResult("STALE_DATA_LOSS", 0, 89, 42, 42, "2026-12-26")
        self.assertFalse(_p1_oracle(sample_obs, sample_ref, bad_missing)["missing_rows_match"])
        bad_lag = VerdictResult("STALE_DATA_LOSS", 1, 0, 42, 42, "2026-12-26")
        self.assertFalse(_p1_oracle(sample_obs, sample_ref, bad_lag)["lag_days_match"])

    def test_p2_shape3_allowlist_property_and_oracle_calibration(self) -> None:
        rng = random.Random(4202)
        for i in range(150):
            token = f"tok_{rng.randint(100000, 999999)}"
            secrets = [
                f"conn_box_{token}",
                f"fly-org-{token}",
                f"user-{token}@example.org",
                f"Bearer sk-{token}",
                "/".join(["", "Users", f"dev-{token}", "repo"]),
                f"http://sprite.internal/v1/gateway/box/conn_{token}/2.0/files/9",
            ]
            dirty = {
                "run_id": f"run_p2_{i}" if rng.random() > 0.1 else f"../{secrets[0]}",
                "lifecycle_status": rng.choice(["completed", "completed_upload_failed", "failed", secrets[1]]),
                "fixture_id": rng.choice(["healthy_backup", "ghost_wal_cp", "corrupt_truncated", secrets[2]]),
                "trigger_source": rng.choice(["anonymous_demo", "owner", "cron", secrets[3]]),
                "execution_mode": rng.choice(["LIVE_BOX_RECEIPT_UPLOADED", "LIVE_DEMO_READONLY", "SEEDED_REPLAY", secrets[4]]),
                "captured_at": "2026-12-27T02:00:00Z" if rng.random() > 0.1 else secrets[5],
                "integrity_ok": rng.choice([True, False, secrets[0]]),
                "row_count": rng.choice([41, 42, None, secrets[1]]),
                "expected_row_count": 42,
                "newest_row_date": rng.choice(["2026-09-28", "2026-12-26", None, secrets[2]]),
                "expected_newest_date": "2026-12-26",
                "missing_rows": rng.choice([0, 1, None]),
                "lag_days": rng.choice([0, 89, None]),
                "verdict": rng.choice(["PASS", "STALE_DATA_LOSS", "CORRUPT", "INCONCLUSIVE", secrets[3]]),
                "upload_status": rng.choice(["skipped_by_policy", "uploaded", "reconciled_existing", "failed"]),
                "receipt_filename": f"receipt-run_p2_{i}.json" if rng.random() > 0.2 else secrets[4],
                "egress_blocked": True,
                "policy_immutable_403": True,
                "delete_protection_status": rng.choice(["PROTECTED", "UNVERIFIED", None, secrets[5]]),
                "keyless_env_token_count": 0,
                "stage_timings_ms": {"download_ms": 12, "drill_ms": 34, "upload_ms": None, "total_ms": 46, "leak": secrets[0]},
                "gateway_summary": {"http_status": 200, "attribution": rng.choice(["gateway_policy", "box_upstream", secrets[1]])},
                "drill_reachability": {"dns_ok": True, "tcp_ok": True, "health_ok": True, "connect_ms": 5, "leak": secrets[2]},
                "error_stage": rng.choice([None, "downloading", "drilling", "uploading", secrets[3]]),
                "error_detail": " ".join(secrets),
                "raw_gateway_url": secrets[5],
            }
            raw_json = json.dumps(dirty)
            # Positive control: every synthetic secret is genuinely present in dirty input
            self.assertTrue(all(s in raw_json for s in secrets))

            rec = to_public_receipt(dirty)
            st = to_public_status(
                service_status=rng.choice(["ok", "degraded", secrets[0]]),
                latest_run=dirty,
                latest_uploaded_box_run=dirty if rng.random() > 0.3 else None,
                box_receipts_folder_url=rng.choice(["https://app.box.com/s/abcd1234efgh", secrets[5], None]),
                schedule={"next_run_at": "2027-01-03T08:00:00Z", "last_attempt_at": secrets[2], "last_success_at": None},
            )
            checks = _p2_oracle(rec, st, secrets)
            self.assertTrue(all(checks.values()), f"P2 failed on case {i}: {checks}")

        # Role 3: Individual oracle calibration for P2
        clean_rec = to_public_receipt({"run_id": "r1"})
        clean_st = to_public_status(
            service_status="ok",
            latest_run=None,
            latest_uploaded_box_run=None,
            box_receipts_folder_url=None,
            schedule=None,
        )
        self.assertFalse(_p2_oracle({**clean_rec, "unexpected_key": 1}, clean_st, ["tok"])["receipt_keys_allowed"])
        self.assertFalse(_p2_oracle(clean_rec, {**clean_st, "extra_status": 1}, ["tok"])["status_keys_allowed"])
        self.assertFalse(
            _p2_oracle({**clean_rec, "gateway_summary": {"http_status": 200, "raw_url": "x"}}, clean_st, ["tok"])[
                "nested_keys_allowed"
            ]
        )
        self.assertFalse(_p2_oracle({**clean_rec, "run_id": "leak_tok_99"}, clean_st, ["leak_tok_99"])["zero_leaks"])

    def test_p3_shape1_state_machine_pbt_bounded_v1_and_replay(self) -> None:
        rng = random.Random(4203)
        ref = FreshnessReference(42, 42, "2026-12-26")
        witnesses = {
            "completed": 0,
            "completed_upload_failed": 0,
            "failed": 0,
            "interrupted": 0,
            "blocked_transitions": 0,
            "reconciled_existing": 0,
        }

        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "p3.db"
            ledger = RunsLedger(db_path)
            try:
                actions = [
                    "download",
                    "drill",
                    "verdict",
                    "complete_readonly",
                    "start_upload",
                    "upload_ok",
                    "upload_409_reconcile",
                    "upload_fail",
                    "fail",
                    "restart",
                ]
                for seq_idx in range(120):
                    run_id = f"p3_seq_{seq_idx}"
                    trigger = rng.choice(["anonymous_demo", "owner", "cron"])
                    ledger.create_run(run_id, trigger, "ghost_wal_cp", "box_f1")
                    prev_terminal: str | None = None

                    # Check immediately after create (before any network call)
                    row = ledger.get_run(run_id)
                    checks = _p3_step_oracle(row, prev_terminal, trigger)
                    self.assertTrue(all(checks.values()), f"P3 create check failed: {checks}")

                    obs = _obs(run_id=run_id, row_count=41, max_id=41, newest_row_date="2026-09-28")
                    vres = compute_verdict(obs, ref)

                    for _step in range(rng.randint(5, 12)):
                        cur = str(ledger.get_run(run_id)["lifecycle_status"])
                        # Mix valid forward progress (65%) with adversarial random jumps/failures (35%)
                        # so deep states (uploading, completed, upload_fail, reconciled) are genuinely reached.
                        if rng.random() < 0.65:
                            if cur == "created":
                                act = "download"
                            elif cur == "downloading":
                                act = "drill"
                            elif cur == "drilling":
                                act = "verdict"
                            elif cur == "verdict_computed":
                                act = (
                                    "complete_readonly"
                                    if trigger == "anonymous_demo"
                                    else "start_upload"
                                )
                            elif cur == "uploading":
                                act = rng.choice(["upload_ok", "upload_409_reconcile", "upload_fail"])
                            else:
                                act = rng.choice(actions)
                        else:
                            act = rng.choice(actions)
                        expected_allowed = _p3_action_allowed(cur, act, trigger)
                        raised = False
                        try:
                            if act == "download":
                                ledger.mark_downloading(run_id)
                            elif act == "drill":
                                ledger.mark_drilling(run_id, download_ms=20)
                            elif act == "verdict":
                                ledger.mark_verdict_computed(run_id, obs, vres, drill_ms=30)
                            elif act == "complete_readonly":
                                ledger.complete_readonly_run(run_id, total_ms=50)
                            elif act == "start_upload":
                                ledger.mark_uploading(run_id)
                            elif act == "upload_ok":
                                ledger.complete_upload(run_id, box_receipt_file_id=f"bf_{seq_idx}", reconciled=False)
                            elif act == "upload_409_reconcile":
                                ledger.complete_upload(run_id, box_receipt_file_id=f"bf_{seq_idx}", reconciled=True)
                            elif act == "upload_fail":
                                ledger.fail_upload(run_id, error_detail="HTTP 503")
                            elif act == "fail":
                                ledger.mark_failed(run_id, error_detail="timeout")
                            elif act == "restart":
                                ledger.reconcile_orphans_on_startup()
                        except InvalidTransitionError:
                            raised = True
                            witnesses["blocked_transitions"] += 1
                        self.assertEqual(
                            not raised,
                            expected_allowed,
                            f"P3 transition table mismatch: cur={cur} act={act} trigger={trigger} raised={raised}",
                        )

                        row = ledger.get_run(run_id)
                        checks = _p3_step_oracle(row, prev_terminal, trigger, expected_verdict=vres.verdict)
                        self.assertTrue(
                            all(checks.values()),
                            f"P3 failed seq={seq_idx} trigger={trigger} act={act}: row={row} checks={checks}",
                        )
                        assert row is not None
                        if row["lifecycle_status"] in TERMINAL_STATUSES and prev_terminal is None:
                            prev_terminal = str(row["lifecycle_status"])
                            witnesses[prev_terminal] += 1
                            if row["upload_status"] == "reconciled_existing":
                                witnesses["reconciled_existing"] += 1
            finally:
                ledger.close()

        # Reachability witnesses across the full 120-sequence batch
        self.assertGreater(witnesses["completed"], 0)
        self.assertGreater(witnesses["completed_upload_failed"], 0)
        self.assertGreater(witnesses["failed"], 0)
        self.assertGreater(witnesses["interrupted"], 0)
        self.assertGreater(witnesses["blocked_transitions"], 0)
        self.assertGreater(witnesses["reconciled_existing"], 0)

        # Bounded V1 State Inspection: every active state has a direct terminal exit (zero deadlocks)
        with tempfile.TemporaryDirectory() as tmp:
            v1_ledger = RunsLedger(Path(tmp) / "v1.db")
            try:
                for state in sorted(ACTIVE_STATUSES):
                    rid = f"v1_{state}"
                    v1_ledger.create_run(rid, "owner", "healthy_backup", "f1")
                    if state in ("downloading", "drilling", "verdict_computed", "uploading"):
                        v1_ledger.mark_downloading(rid)
                    if state in ("drilling", "verdict_computed", "uploading"):
                        v1_ledger.mark_drilling(rid)
                    if state in ("verdict_computed", "uploading"):
                        obs = _obs(run_id=rid)
                        v1_ledger.mark_verdict_computed(rid, obs, compute_verdict(obs, ref))
                    if state == "uploading":
                        v1_ledger.mark_uploading(rid)
                    self.assertEqual(v1_ledger.get_run(rid)["lifecycle_status"], state)
                    v1_ledger.reconcile_orphans_on_startup()
                    self.assertIn(v1_ledger.get_run(rid)["lifecycle_status"], TERMINAL_STATUSES)
            finally:
                v1_ledger.close()

        # Role 3: Individual oracle calibration for P3
        self.assertFalse(_p3_step_oracle(None, None, "owner")["row_exists"])
        reverted = {"run_id": "r1", "lifecycle_status": "downloading", "upload_status": "pending", "receipt_filename": None, "verdict": None}
        self.assertFalse(_p3_step_oracle(reverted, "completed", "owner")["terminal_monotonic"])
        anon_uploaded = {"run_id": "r1", "lifecycle_status": "completed", "upload_status": "uploaded", "receipt_filename": "receipt-r1.json", "verdict": "PASS"}
        self.assertFalse(_p3_step_oracle(anon_uploaded, None, "anonymous_demo")["anonymous_zero_uploads"])
        bad_name = {"run_id": "r1", "lifecycle_status": "completed", "upload_status": "uploaded", "receipt_filename": "wrong.json", "verdict": "PASS"}
        self.assertFalse(_p3_step_oracle(bad_name, None, "owner")["receipt_filename_valid"])
        lost_verdict = {"run_id": "r1", "lifecycle_status": "completed_upload_failed", "upload_status": "failed", "receipt_filename": None, "verdict": None}
        self.assertFalse(_p3_step_oracle(lost_verdict, None, "owner", expected_verdict="STALE_DATA_LOSS")["upload_fail_preserves_verdict"])
        mutated_verdict = {"run_id": "r1", "lifecycle_status": "completed_upload_failed", "upload_status": "failed", "receipt_filename": None, "verdict": "PASS"}
        self.assertFalse(_p3_step_oracle(mutated_verdict, None, "owner", expected_verdict="STALE_DATA_LOSS")["upload_fail_preserves_verdict"])

        # Role 3: Pinned concrete counterexample replay (anonymous upload + post-terminal fail)
        with tempfile.TemporaryDirectory() as tmp:
            replay_ledger = RunsLedger(Path(tmp) / "replay.db")
            try:
                replay_ledger.create_run("replay_anon", "anonymous_demo", "ghost_wal_cp", "f1")
                replay_ledger.mark_downloading("replay_anon")
                replay_ledger.mark_drilling("replay_anon")
                obs = _obs(run_id="replay_anon", row_count=41, max_id=41, newest_row_date="2026-09-28")
                replay_ledger.mark_verdict_computed("replay_anon", obs, compute_verdict(obs, ref))
                with self.assertRaises(InvalidTransitionError):
                    replay_ledger.mark_uploading("replay_anon")
                replay_ledger.complete_readonly_run("replay_anon")
                with self.assertRaises(InvalidTransitionError):
                    replay_ledger.mark_failed("replay_anon", error_detail="late")
                final = replay_ledger.get_run("replay_anon")
                self.assertEqual(final["lifecycle_status"], "completed")
                self.assertEqual(final["upload_status"], "skipped_by_policy")
            finally:
                replay_ledger.close()

    def test_p5_finite_exhaustive_drill_contract_matrix(self) -> None:
        base = {
            "schema_version": 1,
            "run_id": "run_exhaustive",
            "integrity_ok": True,
            "integrity_detail": "ok",
            "row_count": 42,
            "max_id": 42,
            "newest_row_date": "2026-12-26",
            "egress_blocked": True,
            "egress_probe_error": "Could not resolve host",
            "policy_immutable_403": True,
            "duration_ms": 80,
        }
        # Valid edge: empty table (row_count=0, max_id=None, newest_row_date=None)
        empty_ok = parse_drill_response(
            json.dumps({**base, "row_count": 0, "max_id": None, "newest_row_date": None}),
            expected_run_id="run_exhaustive",
        )
        self.assertEqual(empty_ok.row_count, 0)
        self.assertIsNone(empty_ok.max_id)

        # Valid edge: corrupt file with nulls
        corrupt_ok = parse_drill_response(
            json.dumps({**base, "integrity_ok": False, "integrity_detail": "malformed", "row_count": None, "max_id": None, "newest_row_date": None}),
            expected_run_id="run_exhaustive",
        )
        self.assertFalse(corrupt_ok.integrity_ok)
        self.assertIsNone(corrupt_ok.row_count)

        # Exhaustive invalid cases
        invalid_bodies: list[bytes | str] = [
            b"[" + b"1," * 10 + b"1]",
            "{broken",
            b"\xff\xfe",
            json.dumps({**base, "schema_version": 0}),
            json.dumps({**base, "schema_version": 2}),
            json.dumps({**base, "schema_version": "1"}),
            json.dumps({**base, "schema_version": True}),
            json.dumps({**base, "run_id": "wrong_id"}),
            json.dumps({**base, "run_id": "../bad"}),
            json.dumps({**base, "row_count": None}),
            json.dumps({**base, "row_count": -1}),
            json.dumps({**base, "row_count": True}),
            json.dumps({**base, "max_id": None}),
            json.dumps({**base, "max_id": False}),
            json.dumps({**base, "newest_row_date": None}),
            json.dumps({**base, "newest_row_date": "12/26/2026"}),
            json.dumps({**base, "newest_row_date": "20261226"}),
            json.dumps({**base, "row_count": 0, "max_id": 1, "newest_row_date": None}),
            json.dumps({**base, "duration_ms": -5}),
            json.dumps({**base, "duration_ms": False}),
            json.dumps({**base, "egress_blocked": "true"}),
            json.dumps({**base, "policy_immutable_403": 1}),
            "x" * 70000,
        ]
        for key in list(base.keys()):
            invalid_bodies.append(json.dumps({k: v for k, v in base.items() if k != key}))

        for payload in invalid_bodies:
            with self.assertRaises(DrillContractError) as ctx:
                parse_drill_response(payload, expected_run_id="run_exhaustive")
            self.assertEqual(ctx.exception.code, "DRILL_CONTRACT_ERROR")

    def test_review_regressions_cross_conn_atomicity_dates_filename_and_readonly_ledger(self) -> None:
        # PY-10 / PY-15: Invalid FreshnessReference dates rejected at construction
        for bad_date in ("2026-02-30", "20261226", "not-a-date"):
            with self.assertRaises(ValueError):
                FreshnessReference(42, 42, bad_date)

        # PY-15: Mismatched receipt_filename for run_id scrubbed to None
        mismatched = to_public_receipt(
            {"run_id": "runA", "upload_status": "uploaded", "receipt_filename": "receipt-runB.json"}
        )
        self.assertIsNone(mismatched["receipt_filename"])

        # PY-14: Read-only ledger rejects missing DB without creating file
        with tempfile.TemporaryDirectory() as tmp:
            missing = Path(tmp) / "does-not-exist.db"
            with self.assertRaises(FileNotFoundError):
                RunsLedger(missing, read_only=True)
            self.assertFalse(missing.exists())

            # PY-02 / PY-11 / PY-12 / PY-14: Cross-connection atomicity + verdict_computed->failed blocked + stale next_run_at
            db_path = Path(tmp) / "atomic.db"
            ledger_a = RunsLedger(db_path)
            ledger_b = RunsLedger(db_path)
            try:
                ledger_a.create_run("race_run", "owner", "ghost_wal_cp", "f1", captured_at="2027-01-10T08:00:00Z")
                ledger_a.mark_downloading("race_run")
                # Simulate another connection reconciling mid-flight before A writes drilling
                ledger_b.reconcile_orphans_on_startup()
                self.assertEqual(ledger_b.get_run("race_run")["lifecycle_status"], "interrupted")
                with self.assertRaises(InvalidTransitionError):
                    ledger_a.mark_drilling("race_run")
                self.assertEqual(ledger_a.get_run("race_run")["lifecycle_status"], "interrupted")

                # PY-11: verdict_computed -> failed is strictly rejected
                ledger_a.create_run("vc_run", "cron", "healthy_backup", "f2", captured_at="2027-01-10T09:00:00Z")
                ledger_a.mark_downloading("vc_run")
                ledger_a.mark_drilling("vc_run")
                obs = _obs(run_id="vc_run")
                ledger_a.mark_verdict_computed("vc_run", obs, compute_verdict(obs, FreshnessReference(42, 42, "2026-12-26")))
                with self.assertRaises(InvalidTransitionError):
                    ledger_a.mark_failed("vc_run", error_detail="illegal")
                ledger_a.mark_uploading("vc_run")
                ledger_a.complete_upload("vc_run", box_receipt_file_id="bf_vc")

                # PY-12 & PY-14 & C6: Snapshot consistency and weekly schedule advancement past last_attempt_at
                snap = ledger_a.get_status_snapshot(next_run_at="2027-01-03T08:00:00Z")
                self.assertEqual(snap["latest_run"]["run_id"], "vc_run")
                self.assertEqual(snap["latest_uploaded_box_run"]["run_id"], "vc_run")
                self.assertEqual(snap["schedule"]["next_run_at"], "2027-01-17T08:00:00Z")
                self.assertEqual(snap["schedule"]["last_attempt_at"], "2027-01-10T09:00:00Z")
                # Invalid next_run_at degrades cleanly to None
                snap_bad = ledger_a.get_status_snapshot(next_run_at="not-a-timestamp")
                self.assertIsNone(snap_bad["schedule"]["next_run_at"])
                # DST transition (2027-03-07 09:00 PST=17:00Z -> 2027-03-14 09:00 PDT=16:00Z)
                from row42.ledger import _advance_weekly_next_run
                self.assertEqual(
                    _advance_weekly_next_run(
                        "2027-03-07T17:00:00Z",
                        last_attempt_at="2027-03-07T17:01:00Z",
                        now_utc=dt.datetime(2027, 3, 7, 17, 2, tzinfo=dt.timezone.utc),
                    ),
                    "2027-03-14T16:00:00Z",
                )

                # C8: Kernel-enforced flock run lock protects active runs from startup orphan reconciliation
                with ledger_a.hold_run_lock("locked_active_run"):
                    ledger_a.create_run("locked_active_run", "owner", "ghost_wal_cp", "f1")
                    ledger_a.mark_downloading("locked_active_run")
                    reconciled_while_locked = ledger_b.reconcile_orphans_on_startup()
                    self.assertNotIn("locked_active_run", reconciled_while_locked)
                    self.assertEqual(ledger_b.get_run("locked_active_run")["lifecycle_status"], "downloading")
                # Once lock is released (or holder crashes), orphan reconciliation immediately marks interrupted
                reconciled_after_release = ledger_b.reconcile_orphans_on_startup()
                self.assertIn("locked_active_run", reconciled_after_release)
                self.assertEqual(ledger_b.get_run("locked_active_run")["lifecycle_status"], "interrupted")
            finally:
                ledger_a.close()
                ledger_b.close()


if __name__ == "__main__":
    unittest.main()
