"""Single-authority SQLite runs ledger and lifecycle state machine (P3)."""

from __future__ import annotations

import contextlib
import datetime as dt
import fcntl
import json
import os
import re
import sqlite3
import threading
from collections.abc import Iterator
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from row42.drill_contract import DrillObservations
from row42.verdict import VerdictResult

SCHEMA_VERSION = 1
RUN_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")
VALID_TRIGGER_SOURCES = frozenset({"anonymous_demo", "owner", "cron"})
TERMINAL_STATUSES = frozenset({"completed", "completed_upload_failed", "failed", "interrupted"})
ACTIVE_STATUSES = frozenset({"created", "downloading", "drilling", "verdict_computed", "uploading"})


class InvalidTransitionError(ValueError):
    pass


def _utc_now_iso() -> str:
    return dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def receipt_filename_for(run_id: str) -> str:
    if not RUN_ID_RE.fullmatch(run_id):
        raise ValueError(f"invalid run_id: {run_id!r}")
    return f"receipt-{run_id}.json"


def _advance_weekly_next_run(
    next_run_at: str | None,
    *,
    last_attempt_at: str | None,
    now_utc: dt.datetime | None = None,
    tz_name: str = "America/Los_Angeles",
) -> str | None:
    """Advance a weekly schedule anchor in tz_name until strictly after max(now, last_attempt_at)."""
    if not next_run_at:
        return None
    try:
        anchor_utc = dt.datetime.fromisoformat(next_run_at.replace("Z", "+00:00"))
    except ValueError:
        return None
    if anchor_utc.tzinfo is None:
        anchor_utc = anchor_utc.replace(tzinfo=dt.timezone.utc)
    else:
        anchor_utc = anchor_utc.astimezone(dt.timezone.utc)

    floor_utc = now_utc if now_utc is not None else dt.datetime.now(dt.timezone.utc)
    if last_attempt_at:
        try:
            last_dt = dt.datetime.fromisoformat(last_attempt_at.replace("Z", "+00:00"))
            if last_dt.tzinfo is None:
                last_dt = last_dt.replace(tzinfo=dt.timezone.utc)
            else:
                last_dt = last_dt.astimezone(dt.timezone.utc)
            if last_dt > floor_utc:
                floor_utc = last_dt
        except ValueError:
            pass

    if anchor_utc > floor_utc:
        return anchor_utc.strftime("%Y-%m-%dT%H:%M:%SZ")

    tz = ZoneInfo(tz_name)
    anchor_local = anchor_utc.astimezone(tz)
    wall_time = anchor_local.timetz().replace(tzinfo=None)
    days_behind = max(0, (floor_utc - anchor_utc).days)
    weeks = days_behind // 7
    for step in range(weeks, weeks + 5):
        cand_date = anchor_local.date() + dt.timedelta(days=7 * step)
        cand_utc = dt.datetime.combine(cand_date, wall_time, tzinfo=tz).astimezone(dt.timezone.utc)
        if cand_utc > floor_utc:
            return cand_utc.strftime("%Y-%m-%dT%H:%M:%SZ")
    return None


def _merge_gateway_summary(
    existing: dict[str, Any],
    incoming: dict[str, Any] | None,
    stage: str | None = None,
) -> dict[str, Any]:
    if incoming is None:
        return existing
    merged = dict(existing)
    for key in ("http_status", "request_id", "attribution"):
        if key in incoming:
            merged[key] = incoming[key]
    for sub in ("download", "upload"):
        if isinstance(incoming.get(sub), dict):
            merged[sub] = dict(incoming[sub])
    if stage in ("download", "upload") and stage not in incoming:
        merged[stage] = {
            "http_status": incoming.get("http_status"),
            "request_id": incoming.get("request_id"),
            "attribution": incoming.get("attribution"),
        }
    return merged


class RunsLedger:
    """Thread-safe single-table SQLite ledger enforcing monotonic run lifecycle transitions."""

    def __init__(self, db_path: Path, *, read_only: bool = False) -> None:
        self._db_path = Path(db_path)
        self._locks_dir = self._db_path.parent / f".{self._db_path.name}.locks"
        self._read_only = read_only
        self._lock = threading.RLock()
        if read_only:
            if not self._db_path.is_file():
                raise FileNotFoundError(f"ledger database not found: {self._db_path}")
            self._conn = sqlite3.connect(
                f"file:{self._db_path}?mode=ro",
                uri=True,
                check_same_thread=False,
                isolation_level=None,
            )
            self._conn.row_factory = sqlite3.Row
            with self._lock:
                self._conn.execute("PRAGMA busy_timeout = 5000")
            return

        self._db_path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(
            self._db_path,
            check_same_thread=False,
            isolation_level=None,
        )
        self._conn.row_factory = sqlite3.Row
        with self._lock:
            self._conn.execute("PRAGMA journal_mode = WAL")
            self._conn.execute("PRAGMA busy_timeout = 5000")
            with self._write_tx():
                self._conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS runs (
                        seq INTEGER PRIMARY KEY AUTOINCREMENT,
                        run_id TEXT UNIQUE NOT NULL,
                        lifecycle_status TEXT NOT NULL,
                        trigger_source TEXT NOT NULL,
                        execution_mode TEXT NOT NULL,
                        fixture_id TEXT NOT NULL,
                        box_file_id TEXT NOT NULL,
                        box_file_version_id TEXT,
                        box_file_sha1 TEXT,
                        captured_at TEXT NOT NULL,
                        updated_at TEXT NOT NULL,
                        stage_timings_json TEXT NOT NULL,
                        gateway_summary_json TEXT NOT NULL,
                        drill_reachability_json TEXT NOT NULL,
                        drill_observations_json TEXT,
                        verdict TEXT,
                        expected_row_count INTEGER,
                        expected_max_id INTEGER,
                        expected_newest_date TEXT,
                        missing_rows INTEGER,
                        lag_days INTEGER,
                        upload_status TEXT NOT NULL,
                        receipt_filename TEXT,
                        box_receipt_file_id TEXT,
                        delete_protection_status TEXT,
                        keyless_env_token_count INTEGER,
                        error_stage TEXT,
                        error_detail TEXT
                    )
                    """
                )
                self._conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS delete_checks (
                        seq INTEGER PRIMARY KEY AUTOINCREMENT,
                        run_id TEXT,
                        op TEXT,
                        method TEXT,
                        path_template TEXT,
                        fixture_id TEXT NOT NULL,
                        box_file_id TEXT NOT NULL,
                        status TEXT NOT NULL,
                        http_status INTEGER,
                        request_id TEXT,
                        attribution TEXT,
                        checked_at TEXT NOT NULL
                    )
                    """
                )
                del_cols = {
                    row["name"]
                    for row in self._conn.execute("PRAGMA table_info(delete_checks)").fetchall()
                }
                for col in ("run_id", "op", "method", "path_template"):
                    if col not in del_cols:
                        self._conn.execute(f"ALTER TABLE delete_checks ADD COLUMN {col} TEXT")

    @contextlib.contextmanager
    def _write_tx(self) -> Iterator[None]:
        if self._read_only:
            raise sqlite3.OperationalError("cannot write to read-only ledger")
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            yield
            self._conn.execute("COMMIT")
        except BaseException:
            if self._conn.in_transaction:
                self._conn.execute("ROLLBACK")
            raise

    @contextlib.contextmanager
    def _read_tx(self) -> Iterator[None]:
        self._conn.execute("BEGIN")
        try:
            yield
        finally:
            if self._conn.in_transaction:
                self._conn.execute("ROLLBACK")

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def _row_to_dict(self, row: sqlite3.Row | None) -> dict[str, Any] | None:
        if row is None:
            return None
        obs = json.loads(row["drill_observations_json"]) if row["drill_observations_json"] else None
        return {
            "schema_version": SCHEMA_VERSION,
            "seq": row["seq"],
            "run_id": row["run_id"],
            "lifecycle_status": row["lifecycle_status"],
            "trigger_source": row["trigger_source"],
            "execution_mode": row["execution_mode"],
            "fixture_id": row["fixture_id"],
            "box_file_id": row["box_file_id"],
            "box_file_version_id": row["box_file_version_id"],
            "box_file_sha1": row["box_file_sha1"],
            "captured_at": row["captured_at"],
            "updated_at": row["updated_at"],
            "stage_timings_ms": json.loads(row["stage_timings_json"]),
            "gateway_summary": json.loads(row["gateway_summary_json"]),
            "drill_reachability": json.loads(row["drill_reachability_json"]),
            "drill_observations": obs,
            "integrity_ok": obs["integrity_ok"] if obs else None,
            "row_count": obs["row_count"] if obs else None,
            "max_id": obs["max_id"] if obs else None,
            "newest_row_date": obs["newest_row_date"] if obs else None,
            "egress_blocked": obs["egress_blocked"] if obs else None,
            "policy_immutable_403": obs["policy_immutable_403"] if obs else None,
            "verdict": row["verdict"],
            "expected_row_count": row["expected_row_count"],
            "expected_max_id": row["expected_max_id"],
            "expected_newest_date": row["expected_newest_date"],
            "missing_rows": row["missing_rows"],
            "lag_days": row["lag_days"],
            "upload_status": row["upload_status"],
            "receipt_filename": row["receipt_filename"],
            "box_receipt_file_id": row["box_receipt_file_id"],
            "delete_protection_status": row["delete_protection_status"],
            "keyless_env_token_count": row["keyless_env_token_count"],
            "error_stage": row["error_stage"],
            "error_detail": row["error_detail"],
        }

    def _require_row(self, run_id: str) -> sqlite3.Row:
        row = self._conn.execute("SELECT * FROM runs WHERE run_id = ?", (run_id,)).fetchone()
        if row is None:
            raise InvalidTransitionError(f"unknown run_id: {run_id!r}")
        return row

    def create_run(
        self,
        run_id: str,
        trigger_source: str,
        fixture_id: str,
        box_file_id: str,
        *,
        captured_at: str | None = None,
        execution_mode: str | None = None,
    ) -> dict[str, Any]:
        if not RUN_ID_RE.fullmatch(run_id):
            raise ValueError(f"invalid run_id: {run_id!r}")
        if trigger_source not in VALID_TRIGGER_SOURCES:
            raise ValueError(f"invalid trigger_source: {trigger_source!r}")

        now = captured_at or _utc_now_iso()
        if execution_mode is None:
            execution_mode = "LIVE_DEMO_READONLY"
        upload_status = "skipped_by_policy" if trigger_source == "anonymous_demo" else "pending"
        empty_timings = {"download_ms": None, "drill_ms": None, "upload_ms": None, "total_ms": None}
        empty_gw = {"http_status": None, "attribution": None}
        empty_reach = {"dns_ok": None, "tcp_ok": None, "health_ok": None, "connect_ms": None}

        with self._lock, self._write_tx():
            self._conn.execute(
                """
                INSERT INTO runs (
                    run_id, lifecycle_status, trigger_source, execution_mode, fixture_id,
                    box_file_id, captured_at, updated_at, stage_timings_json,
                    gateway_summary_json, drill_reachability_json, upload_status
                ) VALUES (?, 'created', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    run_id,
                    trigger_source,
                    execution_mode,
                    fixture_id,
                    box_file_id,
                    now,
                    now,
                    json.dumps(empty_timings),
                    json.dumps(empty_gw),
                    json.dumps(empty_reach),
                    upload_status,
                ),
            )
            return self._row_to_dict(self._require_row(run_id))  # type: ignore[return-value]

    def mark_downloading(self, run_id: str) -> dict[str, Any]:
        with self._lock, self._write_tx():
            row = self._require_row(run_id)
            if row["lifecycle_status"] != "created":
                raise InvalidTransitionError(
                    f"cannot transition {run_id} from {row['lifecycle_status']} to downloading"
                )
            cur = self._conn.execute(
                "UPDATE runs SET lifecycle_status = 'downloading', updated_at = ? WHERE run_id = ? AND lifecycle_status = 'created'",
                (_utc_now_iso(), run_id),
            )
            if cur.rowcount != 1:
                raise InvalidTransitionError(f"concurrent transition rejected for {run_id} -> downloading")
            return self._row_to_dict(self._require_row(run_id))  # type: ignore[return-value]

    def mark_drilling(
        self,
        run_id: str,
        *,
        box_file_version_id: str | None = None,
        box_file_sha1: str | None = None,
        download_ms: int | None = None,
        gateway_summary: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        with self._lock, self._write_tx():
            row = self._require_row(run_id)
            if row["lifecycle_status"] != "downloading":
                raise InvalidTransitionError(
                    f"cannot transition {run_id} from {row['lifecycle_status']} to drilling"
                )
            timings = json.loads(row["stage_timings_json"])
            if download_ms is not None:
                timings["download_ms"] = download_ms
            gw = _merge_gateway_summary(
                json.loads(row["gateway_summary_json"]), gateway_summary, stage="download"
            )
            cur = self._conn.execute(
                """
                UPDATE runs
                SET lifecycle_status = 'drilling',
                    box_file_version_id = COALESCE(?, box_file_version_id),
                    box_file_sha1 = COALESCE(?, box_file_sha1),
                    stage_timings_json = ?,
                    gateway_summary_json = ?,
                    updated_at = ?
                WHERE run_id = ? AND lifecycle_status = 'downloading'
                """,
                (
                    box_file_version_id,
                    box_file_sha1,
                    json.dumps(timings),
                    json.dumps(gw),
                    _utc_now_iso(),
                    run_id,
                ),
            )
            if cur.rowcount != 1:
                raise InvalidTransitionError(f"concurrent transition rejected for {run_id} -> drilling")
            return self._row_to_dict(self._require_row(run_id))  # type: ignore[return-value]

    def record_drill_health_ok(self, run_id: str, drill_reachability: dict[str, Any]) -> None:
        """Persist confirmed /health reachability while run remains in drilling stage."""
        with self._lock, self._write_tx():
            self._conn.execute(
                """
                UPDATE runs
                SET drill_reachability_json = ?, updated_at = ?
                WHERE run_id = ? AND lifecycle_status = 'drilling'
                """,
                (json.dumps(drill_reachability), _utc_now_iso(), run_id),
            )

    def mark_verdict_computed(
        self,
        run_id: str,
        observations: DrillObservations,
        verdict_result: VerdictResult,
        *,
        drill_ms: int | None = None,
        drill_reachability: dict[str, Any] | None = None,
        keyless_env_token_count: int | None = None,
        delete_protection_status: str | None = None,
    ) -> dict[str, Any]:
        with self._lock, self._write_tx():
            row = self._require_row(run_id)
            if row["lifecycle_status"] != "drilling":
                raise InvalidTransitionError(
                    f"cannot transition {run_id} from {row['lifecycle_status']} to verdict_computed"
                )
            timings = json.loads(row["stage_timings_json"])
            if drill_ms is not None:
                timings["drill_ms"] = drill_ms
            reach = (
                drill_reachability
                if drill_reachability is not None
                else json.loads(row["drill_reachability_json"])
            )
            cur = self._conn.execute(
                """
                UPDATE runs
                SET lifecycle_status = 'verdict_computed',
                    stage_timings_json = ?,
                    drill_reachability_json = ?,
                    drill_observations_json = ?,
                    verdict = ?,
                    expected_row_count = ?,
                    expected_max_id = ?,
                    expected_newest_date = ?,
                    missing_rows = ?,
                    lag_days = ?,
                    keyless_env_token_count = COALESCE(?, keyless_env_token_count),
                    delete_protection_status = COALESCE(?, delete_protection_status),
                    updated_at = ?
                WHERE run_id = ? AND lifecycle_status = 'drilling'
                """,
                (
                    json.dumps(timings),
                    json.dumps(reach),
                    json.dumps(observations.to_dict()),
                    verdict_result.verdict,
                    verdict_result.expected_row_count,
                    verdict_result.expected_max_id,
                    verdict_result.expected_newest_date,
                    verdict_result.missing_rows,
                    verdict_result.lag_days,
                    keyless_env_token_count,
                    delete_protection_status,
                    _utc_now_iso(),
                    run_id,
                ),
            )
            if cur.rowcount != 1:
                raise InvalidTransitionError(f"concurrent transition rejected for {run_id} -> verdict_computed")
            return self._row_to_dict(self._require_row(run_id))  # type: ignore[return-value]

    def complete_readonly_run(
        self,
        run_id: str,
        *,
        total_ms: int | None = None,
    ) -> dict[str, Any]:
        with self._lock, self._write_tx():
            row = self._require_row(run_id)
            if row["lifecycle_status"] != "verdict_computed":
                raise InvalidTransitionError(
                    f"cannot complete readonly {run_id} from {row['lifecycle_status']}"
                )
            if row["trigger_source"] != "anonymous_demo":
                raise InvalidTransitionError("only anonymous_demo runs complete without upload")
            timings = json.loads(row["stage_timings_json"])
            if total_ms is not None:
                timings["total_ms"] = total_ms
            cur = self._conn.execute(
                """
                UPDATE runs
                SET lifecycle_status = 'completed',
                    upload_status = 'skipped_by_policy',
                    receipt_filename = NULL,
                    stage_timings_json = ?,
                    updated_at = ?
                WHERE run_id = ? AND lifecycle_status = 'verdict_computed' AND trigger_source = 'anonymous_demo'
                """,
                (json.dumps(timings), _utc_now_iso(), run_id),
            )
            if cur.rowcount != 1:
                raise InvalidTransitionError(f"concurrent transition rejected for {run_id} -> completed")
            return self._row_to_dict(self._require_row(run_id))  # type: ignore[return-value]

    def mark_uploading(self, run_id: str) -> dict[str, Any]:
        with self._lock, self._write_tx():
            row = self._require_row(run_id)
            if row["lifecycle_status"] != "verdict_computed":
                raise InvalidTransitionError(
                    f"cannot transition {run_id} from {row['lifecycle_status']} to uploading"
                )
            if row["trigger_source"] == "anonymous_demo":
                raise InvalidTransitionError("anonymous_demo runs are forbidden from Box upload")
            cur = self._conn.execute(
                """
                UPDATE runs
                SET lifecycle_status = 'uploading',
                    upload_status = 'pending',
                    updated_at = ?
                WHERE run_id = ? AND lifecycle_status = 'verdict_computed' AND trigger_source != 'anonymous_demo'
                """,
                (_utc_now_iso(), run_id),
            )
            if cur.rowcount != 1:
                raise InvalidTransitionError(f"concurrent transition rejected for {run_id} -> uploading")
            return self._row_to_dict(self._require_row(run_id))  # type: ignore[return-value]

    def complete_upload(
        self,
        run_id: str,
        *,
        box_receipt_file_id: str,
        reconciled: bool = False,
        upload_ms: int | None = None,
        total_ms: int | None = None,
        gateway_summary: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        with self._lock, self._write_tx():
            row = self._require_row(run_id)
            if row["lifecycle_status"] != "uploading":
                raise InvalidTransitionError(
                    f"cannot complete upload for {run_id} from {row['lifecycle_status']}"
                )
            if row["trigger_source"] == "anonymous_demo":
                raise InvalidTransitionError("anonymous_demo runs cannot complete Box upload")
            timings = json.loads(row["stage_timings_json"])
            if upload_ms is not None:
                timings["upload_ms"] = upload_ms
            if total_ms is not None:
                timings["total_ms"] = total_ms
            gw = _merge_gateway_summary(
                json.loads(row["gateway_summary_json"]), gateway_summary, stage="upload"
            )
            status_val = "reconciled_existing" if reconciled else "uploaded"
            filename = receipt_filename_for(run_id)
            cur = self._conn.execute(
                """
                UPDATE runs
                SET lifecycle_status = 'completed',
                    execution_mode = 'LIVE_BOX_RECEIPT_UPLOADED',
                    upload_status = ?,
                    receipt_filename = ?,
                    box_receipt_file_id = ?,
                    stage_timings_json = ?,
                    gateway_summary_json = ?,
                    updated_at = ?
                WHERE run_id = ? AND lifecycle_status = 'uploading' AND trigger_source != 'anonymous_demo'
                """,
                (
                    status_val,
                    filename,
                    box_receipt_file_id,
                    json.dumps(timings),
                    json.dumps(gw),
                    _utc_now_iso(),
                    run_id,
                ),
            )
            if cur.rowcount != 1:
                raise InvalidTransitionError(f"concurrent transition rejected for {run_id} -> completed")
            return self._row_to_dict(self._require_row(run_id))  # type: ignore[return-value]

    def fail_upload(
        self,
        run_id: str,
        *,
        error_detail: str = "",
        upload_ms: int | None = None,
        total_ms: int | None = None,
        gateway_summary: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        with self._lock, self._write_tx():
            row = self._require_row(run_id)
            if row["lifecycle_status"] != "uploading":
                raise InvalidTransitionError(
                    f"cannot fail upload for {run_id} from {row['lifecycle_status']}"
                )
            timings = json.loads(row["stage_timings_json"])
            if upload_ms is not None:
                timings["upload_ms"] = upload_ms
            if total_ms is not None:
                timings["total_ms"] = total_ms
            gw = _merge_gateway_summary(
                json.loads(row["gateway_summary_json"]), gateway_summary, stage="upload"
            )
            cur = self._conn.execute(
                """
                UPDATE runs
                SET lifecycle_status = 'completed_upload_failed',
                    upload_status = 'failed',
                    receipt_filename = NULL,
                    error_stage = 'uploading',
                    error_detail = ?,
                    stage_timings_json = ?,
                    gateway_summary_json = ?,
                    updated_at = ?
                WHERE run_id = ? AND lifecycle_status = 'uploading'
                """,
                (
                    error_detail[:500],
                    json.dumps(timings),
                    json.dumps(gw),
                    _utc_now_iso(),
                    run_id,
                ),
            )
            if cur.rowcount != 1:
                raise InvalidTransitionError(f"concurrent transition rejected for {run_id} -> completed_upload_failed")
            return self._row_to_dict(self._require_row(run_id))  # type: ignore[return-value]

    def mark_failed(
        self,
        run_id: str,
        *,
        error_detail: str = "",
        gateway_summary: dict[str, Any] | None = None,
        drill_reachability: dict[str, Any] | None = None,
        total_ms: int | None = None,
    ) -> dict[str, Any]:
        with self._lock, self._write_tx():
            row = self._require_row(run_id)
            current = row["lifecycle_status"]
            if current not in ("created", "downloading", "drilling"):
                raise InvalidTransitionError(
                    f"cannot mark_failed run {run_id} from {current}"
                )
            timings = json.loads(row["stage_timings_json"])
            if total_ms is not None:
                timings["total_ms"] = total_ms
            gw = _merge_gateway_summary(
                json.loads(row["gateway_summary_json"]),
                gateway_summary,
                stage="download" if current == "downloading" else None,
            )
            reach = (
                drill_reachability
                if drill_reachability is not None
                else json.loads(row["drill_reachability_json"])
            )
            upload_status = row["upload_status"]
            if upload_status == "pending":
                upload_status = "failed"
            cur = self._conn.execute(
                """
                UPDATE runs
                SET lifecycle_status = 'failed',
                    upload_status = ?,
                    receipt_filename = NULL,
                    error_stage = ?,
                    error_detail = ?,
                    stage_timings_json = ?,
                    gateway_summary_json = ?,
                    drill_reachability_json = ?,
                    updated_at = ?
                WHERE run_id = ? AND lifecycle_status = ?
                """,
                (
                    upload_status,
                    current,
                    error_detail[:500],
                    json.dumps(timings),
                    json.dumps(gw),
                    json.dumps(reach),
                    _utc_now_iso(),
                    run_id,
                    current,
                ),
            )
            if cur.rowcount != 1:
                raise InvalidTransitionError(f"concurrent transition rejected for {run_id} -> failed")
            return self._row_to_dict(self._require_row(run_id))  # type: ignore[return-value]

    def _run_lock_path(self, run_id: str) -> Path:
        if not RUN_ID_RE.fullmatch(run_id):
            raise ValueError(f"invalid run_id: {run_id!r}")
        return self._locks_dir / f"{run_id}.lock"

    def acquire_run_lock(self, run_id: str) -> tuple[int, Path]:
        """Acquire a kernel-enforced exclusive flock for an active run (released atomically on crash)."""
        if self._read_only:
            raise sqlite3.OperationalError("cannot acquire run lock on read-only ledger")
        self._locks_dir.mkdir(parents=True, exist_ok=True)
        lock_path = self._run_lock_path(run_id)
        fd = os.open(str(lock_path), os.O_CREAT | os.O_RDWR, 0o600)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except Exception:
            os.close(fd)
            raise
        return fd, lock_path

    def release_run_lock(self, handle: tuple[int, Path] | None) -> None:
        if handle is None:
            return
        fd, lock_path = handle
        try:
            try:
                lock_path.unlink(missing_ok=True)
            except OSError:
                pass
            try:
                fcntl.flock(fd, fcntl.LOCK_UN)
            except OSError:
                pass
        finally:
            os.close(fd)

    @contextlib.contextmanager
    def hold_run_lock(self, run_id: str) -> Iterator[None]:
        handle = self.acquire_run_lock(run_id)
        try:
            yield
        finally:
            self.release_run_lock(handle)

    def _is_run_lock_held(self, run_id: str) -> bool:
        lock_path = self._run_lock_path(run_id)
        if not lock_path.exists():
            return False
        try:
            fd = os.open(str(lock_path), os.O_RDWR)
        except FileNotFoundError:
            return False
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return True
        else:
            try:
                fcntl.flock(fd, fcntl.LOCK_UN)
            except OSError:
                pass
            return False
        finally:
            os.close(fd)

    def reconcile_orphans_on_startup(self) -> list[str]:
        with self._lock, self._write_tx():
            rows = self._conn.execute(
                """
                SELECT run_id, lifecycle_status FROM runs
                WHERE lifecycle_status IN ('created', 'downloading', 'drilling', 'verdict_computed', 'uploading')
                ORDER BY seq ASC
                """
            ).fetchall()
            interrupted: list[str] = []
            now = _utc_now_iso()
            for row in rows:
                rid = row["run_id"]
                if self._is_run_lock_held(rid):
                    continue
                stage = row["lifecycle_status"]
                error_stage = stage if stage in ("created", "downloading", "drilling", "uploading") else "drilling"
                cur = self._conn.execute(
                    """
                    UPDATE runs
                    SET lifecycle_status = 'interrupted',
                        error_stage = ?,
                        error_detail = 'process_restarted_during_active_run',
                        updated_at = ?
                    WHERE run_id = ? AND lifecycle_status = ?
                    """,
                    (error_stage, now, rid, stage),
                )
                if cur.rowcount == 1:
                    interrupted.append(rid)
                    try:
                        self._run_lock_path(rid).unlink(missing_ok=True)
                    except OSError:
                        pass
            return interrupted

    def record_delete_check(
        self,
        *,
        run_id: str,
        op: str,
        method: str,
        path_template: str,
        fixture_id: str,
        box_file_id: str,
        status: str,
        http_status: int | None,
        request_id: str | None,
        attribution: str | None,
    ) -> dict[str, Any]:
        now = _utc_now_iso()
        with self._lock, self._write_tx():
            self._conn.execute(
                """
                INSERT INTO delete_checks (
                    run_id, op, method, path_template, fixture_id, box_file_id,
                    status, http_status, request_id, attribution, checked_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    run_id,
                    op,
                    method,
                    path_template,
                    fixture_id,
                    box_file_id,
                    status,
                    http_status,
                    request_id,
                    attribution,
                    now,
                ),
            )
        return {
            "run_id": run_id,
            "op": op,
            "method": method,
            "path_template": path_template,
            "fixture_id": fixture_id,
            "box_file_id": box_file_id,
            "status": status,
            "http_status": http_status,
            "request_id": request_id,
            "attribution": attribution,
            "checked_at": now,
        }

    def get_latest_delete_check(
        self, *, fixture_id: str | None = None, box_file_id: str | None = None
    ) -> dict[str, Any] | None:
        with self._lock:
            try:
                if fixture_id is not None and box_file_id is not None:
                    row = self._conn.execute(
                        """
                        SELECT run_id, op, method, path_template, fixture_id, box_file_id,
                               status, http_status, request_id, attribution, checked_at
                        FROM delete_checks
                        WHERE fixture_id = ? AND box_file_id = ?
                        ORDER BY seq DESC LIMIT 1
                        """,
                        (fixture_id, box_file_id),
                    ).fetchone()
                else:
                    row = self._conn.execute(
                        """
                        SELECT run_id, op, method, path_template, fixture_id, box_file_id,
                               status, http_status, request_id, attribution, checked_at
                        FROM delete_checks
                        ORDER BY seq DESC LIMIT 1
                        """
                    ).fetchone()
            except sqlite3.OperationalError:
                return None
            return dict(row) if row is not None else None

    def get_run(self, run_id: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute("SELECT * FROM runs WHERE run_id = ?", (run_id,)).fetchone()
            return self._row_to_dict(row)

    def get_latest_run(self) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute("SELECT * FROM runs ORDER BY seq DESC LIMIT 1").fetchone()
            return self._row_to_dict(row)

    def _query_schedule_summary(self, *, next_run_at: str | None = None) -> dict[str, str | None]:
        last_attempt = self._conn.execute(
            "SELECT captured_at FROM runs WHERE trigger_source = 'cron' ORDER BY seq DESC LIMIT 1"
        ).fetchone()
        last_success = self._conn.execute(
            """
            SELECT captured_at FROM runs
            WHERE trigger_source = 'cron' AND lifecycle_status = 'completed'
            ORDER BY seq DESC LIMIT 1
            """
        ).fetchone()
        last_attempt_val = last_attempt["captured_at"] if last_attempt else None
        last_success_val = last_success["captured_at"] if last_success else None
        effective_next = _advance_weekly_next_run(
            next_run_at,
            last_attempt_at=last_attempt_val,
        )
        return {
            "next_run_at": effective_next,
            "last_attempt_at": last_attempt_val,
            "last_success_at": last_success_val,
        }

    def get_status_snapshot(
        self, *, next_run_at: str | None = None, include_pending: bool = False
    ) -> dict[str, Any]:
        """Read latest_run, latest_uploaded_box_run, schedule, and optional pending reconciliations in one snapshot."""
        with self._lock, self._read_tx():
            latest = self._row_to_dict(
                self._conn.execute("SELECT * FROM runs ORDER BY seq DESC LIMIT 1").fetchone()
            )
            latest_uploaded = self._row_to_dict(
                self._conn.execute(
                    """
                    SELECT * FROM runs
                    WHERE upload_status IN ('uploaded', 'reconciled_existing')
                      AND receipt_filename IS NOT NULL
                    ORDER BY seq DESC
                    LIMIT 1
                    """
                ).fetchone()
            )
            schedule = self._query_schedule_summary(next_run_at=next_run_at)
            pending: list[dict[str, Any]] = []
            if include_pending:
                pending_rows = self._conn.execute(
                    """
                    SELECT * FROM runs
                    WHERE lifecycle_status = 'interrupted'
                      AND error_stage = 'uploading'
                      AND upload_status = 'pending'
                    ORDER BY seq ASC
                    """
                ).fetchall()
                pending = [self._row_to_dict(r) for r in pending_rows if r is not None]
            return {
                "latest_run": latest,
                "latest_uploaded_box_run": latest_uploaded,
                "schedule": schedule,
                "pending_upload_reconciliations": pending,
            }
