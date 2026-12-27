"""Strict allowlist public receipt and status serializers (P2)."""

from __future__ import annotations

import datetime as dt
import re
from typing import Any

SCHEMA_VERSION = 1

PUBLIC_RECEIPT_KEYS = frozenset(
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

PUBLIC_STATUS_KEYS = frozenset(
    {
        "schema_version",
        "service_status",
        "latest_run",
        "latest_uploaded_box_run",
        "box_receipts_folder_url",
        "schedule",
    }
)

ALLOWED_LIFECYCLE_STATUSES = frozenset(
    {"created", "downloading", "drilling", "verdict_computed", "uploading", "completed", "completed_upload_failed", "failed", "interrupted"}
)
ALLOWED_FIXTURE_IDS = frozenset({"healthy_backup", "ghost_wal_cp", "corrupt_truncated"})
ALLOWED_TRIGGER_SOURCES = frozenset({"anonymous_demo", "owner", "cron"})
ALLOWED_EXECUTION_MODES = frozenset({"LIVE_BOX_RECEIPT_UPLOADED", "LIVE_DEMO_READONLY", "SEEDED_REPLAY"})
ALLOWED_VERDICTS = frozenset({"PASS", "STALE_DATA_LOSS", "CORRUPT", "INCONCLUSIVE"})
ALLOWED_UPLOAD_STATUSES = frozenset({"skipped_by_policy", "pending", "uploaded", "reconciled_existing", "failed"})
ALLOWED_DELETE_STATUSES = frozenset({"PROTECTED", "UNVERIFIED"})
ALLOWED_ATTRIBUTIONS = frozenset({"gateway_policy", "box_upstream", "unknown"})
ALLOWED_ERROR_STAGES = frozenset({"created", "downloading", "drilling", "uploading"})
ALLOWED_SERVICE_STATUSES = frozenset({"ok", "degraded"})

RUN_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")
FORBIDDEN_ID_PREFIX_RE = re.compile(
    r"(?i)(?:^|[_-])(?:conn|org|sk|secret|token|bearer|apikey)(?:[_-]|$)"
)
RECEIPT_FILE_RE = re.compile(r"^receipt-[A-Za-z0-9_-]{1,64}\.json$")
ISO_TIMESTAMP_RE = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:Z|[+-]\d{2}:\d{2})$")
BOX_SHARED_LINK_RE = re.compile(r"^https://(?:[a-z0-9-]+\.)?app\.box\.com/s/[A-Za-z0-9]{8,64}$")


def _clean_int(value: Any) -> int | None:
    if isinstance(value, int) and not isinstance(value, bool):
        return value
    return None


def _clean_bool(value: Any) -> bool | None:
    return value if isinstance(value, bool) else None


def _clean_enum(value: Any, allowed: frozenset[str]) -> str | None:
    return value if isinstance(value, str) and value in allowed else None


def _clean_iso_date(value: Any) -> str | None:
    if not isinstance(value, str) or len(value) != 10:
        return None
    try:
        dt.date.fromisoformat(value)
        return value
    except ValueError:
        return None


def _clean_iso_timestamp(value: Any) -> str | None:
    if isinstance(value, str) and ISO_TIMESTAMP_RE.fullmatch(value):
        return value
    return None


def _clean_stage_timings(raw: Any) -> dict[str, int | None]:
    src = raw if isinstance(raw, dict) else {}
    return {
        "download_ms": _clean_int(src.get("download_ms")),
        "drill_ms": _clean_int(src.get("drill_ms")),
        "upload_ms": _clean_int(src.get("upload_ms")),
        "total_ms": _clean_int(src.get("total_ms")),
    }


def _clean_gateway_summary(raw: Any) -> dict[str, Any]:
    src = raw if isinstance(raw, dict) else {}
    return {
        "http_status": _clean_int(src.get("http_status")),
        "attribution": _clean_enum(src.get("attribution"), ALLOWED_ATTRIBUTIONS),
    }


def _clean_drill_reachability(raw: Any) -> dict[str, Any]:
    src = raw if isinstance(raw, dict) else {}
    return {
        "dns_ok": _clean_bool(src.get("dns_ok")),
        "tcp_ok": _clean_bool(src.get("tcp_ok")),
        "health_ok": _clean_bool(src.get("health_ok")),
        "connect_ms": _clean_int(src.get("connect_ms")),
    }


def _clean_run_id(value: Any) -> str | None:
    if not isinstance(value, str) or not RUN_ID_RE.fullmatch(value):
        return None
    if FORBIDDEN_ID_PREFIX_RE.search(value):
        return None
    return value


def to_public_receipt(run_record: dict[str, Any]) -> dict[str, Any]:
    """Project an internal run record into the strict PII-free public receipt schema."""
    run_id = _clean_run_id(run_record.get("run_id"))

    upload_status = _clean_enum(run_record.get("upload_status"), ALLOWED_UPLOAD_STATUSES)
    raw_filename = run_record.get("receipt_filename")
    expected_filename = f"receipt-{run_id}.json" if run_id is not None else None
    receipt_filename = (
        raw_filename
        if expected_filename is not None
        and upload_status in ("uploaded", "reconciled_existing")
        and isinstance(raw_filename, str)
        and raw_filename == expected_filename
        and RECEIPT_FILE_RE.fullmatch(raw_filename)
        else None
    )

    return {
        "schema_version": SCHEMA_VERSION,
        "run_id": run_id,
        "lifecycle_status": _clean_enum(run_record.get("lifecycle_status"), ALLOWED_LIFECYCLE_STATUSES),
        "fixture_id": _clean_enum(run_record.get("fixture_id"), ALLOWED_FIXTURE_IDS),
        "trigger_source": _clean_enum(run_record.get("trigger_source"), ALLOWED_TRIGGER_SOURCES),
        "execution_mode": _clean_enum(run_record.get("execution_mode"), ALLOWED_EXECUTION_MODES),
        "captured_at": _clean_iso_timestamp(run_record.get("captured_at")),
        "integrity_ok": _clean_bool(run_record.get("integrity_ok")),
        "row_count": _clean_int(run_record.get("row_count")),
        "expected_row_count": _clean_int(run_record.get("expected_row_count")),
        "newest_row_date": _clean_iso_date(run_record.get("newest_row_date")),
        "expected_newest_date": _clean_iso_date(run_record.get("expected_newest_date")),
        "missing_rows": _clean_int(run_record.get("missing_rows")),
        "lag_days": _clean_int(run_record.get("lag_days")),
        "verdict": _clean_enum(run_record.get("verdict"), ALLOWED_VERDICTS),
        "upload_status": upload_status,
        "receipt_filename": receipt_filename,
        "egress_blocked": _clean_bool(run_record.get("egress_blocked")),
        "policy_immutable_403": _clean_bool(run_record.get("policy_immutable_403")),
        "delete_protection_status": _clean_enum(
            run_record.get("delete_protection_status"), ALLOWED_DELETE_STATUSES
        ),
        "keyless_env_token_count": _clean_int(run_record.get("keyless_env_token_count")),
        "stage_timings_ms": _clean_stage_timings(run_record.get("stage_timings_ms")),
        "gateway_summary": _clean_gateway_summary(run_record.get("gateway_summary")),
        "drill_reachability": _clean_drill_reachability(run_record.get("drill_reachability")),
        "error_stage": _clean_enum(run_record.get("error_stage"), ALLOWED_ERROR_STAGES),
    }


def to_public_status(
    *,
    service_status: str,
    latest_run: dict[str, Any] | None,
    latest_uploaded_box_run: dict[str, Any] | None,
    box_receipts_folder_url: str | None,
    schedule: dict[str, Any] | None,
) -> dict[str, Any]:
    """Project keeper status into the strict scrubbed /status.json schema."""
    clean_url = (
        box_receipts_folder_url
        if isinstance(box_receipts_folder_url, str)
        and BOX_SHARED_LINK_RE.fullmatch(box_receipts_folder_url)
        else None
    )
    sched = schedule if isinstance(schedule, dict) else {}
    return {
        "schema_version": SCHEMA_VERSION,
        "service_status": _clean_enum(service_status, ALLOWED_SERVICE_STATUSES) or "degraded",
        "latest_run": to_public_receipt(latest_run) if isinstance(latest_run, dict) else None,
        "latest_uploaded_box_run": (
            to_public_receipt(latest_uploaded_box_run)
            if isinstance(latest_uploaded_box_run, dict)
            else None
        ),
        "box_receipts_folder_url": clean_url,
        "schedule": {
            "next_run_at": _clean_iso_timestamp(sched.get("next_run_at")),
            "last_attempt_at": _clean_iso_timestamp(sched.get("last_attempt_at")),
            "last_success_at": _clean_iso_timestamp(sched.get("last_success_at")),
        },
    }
