"""Cross-service drill -> keeper contract v1 parser (P5)."""

from __future__ import annotations

import datetime as dt
import json
import re
from dataclasses import dataclass
from typing import Any

SCHEMA_VERSION = 1
RUN_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")
REQUIRED_FIELDS = frozenset(
    {
        "schema_version",
        "run_id",
        "integrity_ok",
        "integrity_detail",
        "row_count",
        "max_id",
        "newest_row_date",
        "egress_blocked",
        "egress_probe_error",
        "policy_immutable_403",
        "duration_ms",
    }
)


class DrillContractError(ValueError):
    def __init__(self, reason: str) -> None:
        super().__init__(f"DRILL_CONTRACT_ERROR: {reason}")
        self.code = "DRILL_CONTRACT_ERROR"
        self.reason = reason


@dataclass(frozen=True)
class DrillObservations:
    schema_version: int
    run_id: str
    integrity_ok: bool
    integrity_detail: str
    row_count: int | None
    max_id: int | None
    newest_row_date: str | None
    egress_blocked: bool
    egress_probe_error: str
    policy_immutable_403: bool
    duration_ms: int
    drill_env_token_count: int | None = None

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {
            "schema_version": self.schema_version,
            "run_id": self.run_id,
            "integrity_ok": self.integrity_ok,
            "integrity_detail": self.integrity_detail,
            "row_count": self.row_count,
            "max_id": self.max_id,
            "newest_row_date": self.newest_row_date,
            "egress_blocked": self.egress_blocked,
            "egress_probe_error": self.egress_probe_error,
            "policy_immutable_403": self.policy_immutable_403,
            "duration_ms": self.duration_ms,
        }
        if self.drill_env_token_count is not None:
            out["drill_env_token_count"] = self.drill_env_token_count
        return out


def _is_exact_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _require_bool(payload: dict[str, Any], key: str) -> bool:
    value = payload[key]
    if not isinstance(value, bool):
        raise DrillContractError(f"field {key!r} must be bool")
    return value


def _validate_iso_date(value: Any, key: str) -> str:
    if not isinstance(value, str) or len(value) != 10:
        raise DrillContractError(f"field {key!r} must be YYYY-MM-DD ISO date string")
    try:
        dt.date.fromisoformat(value)
    except ValueError as exc:
        raise DrillContractError(f"field {key!r} is not valid YYYY-MM-DD") from exc
    return value


def parse_drill_response(
    raw_body: bytes | str,
    expected_run_id: str | None = None,
    max_bytes: int = 65536,
) -> DrillObservations:
    """Strictly parse and validate drill v1 raw observations without coercing null to 0."""
    if isinstance(raw_body, bytes):
        if len(raw_body) > max_bytes:
            raise DrillContractError("response exceeds max_bytes")
        try:
            text = raw_body.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise DrillContractError("response is not valid UTF-8") from exc
    elif isinstance(raw_body, str):
        if len(raw_body.encode("utf-8")) > max_bytes:
            raise DrillContractError("response exceeds max_bytes")
        text = raw_body
    else:
        raise DrillContractError("response must be bytes or str")

    try:
        payload = json.loads(text)
    except json.JSONDecodeError as exc:
        raise DrillContractError("response is not valid JSON") from exc

    if not isinstance(payload, dict):
        raise DrillContractError("response root must be JSON object")

    missing = REQUIRED_FIELDS - payload.keys()
    if missing:
        raise DrillContractError(f"missing required fields: {sorted(missing)}")

    schema_version = payload["schema_version"]
    if not _is_exact_int(schema_version) or schema_version != SCHEMA_VERSION:
        raise DrillContractError(f"unsupported schema_version: {schema_version!r}")

    run_id = payload["run_id"]
    if not isinstance(run_id, str) or not RUN_ID_RE.fullmatch(run_id):
        raise DrillContractError("invalid run_id format")
    if expected_run_id is not None and run_id != expected_run_id:
        raise DrillContractError("run_id mismatch")

    integrity_ok = _require_bool(payload, "integrity_ok")
    integrity_detail = payload["integrity_detail"]
    if not isinstance(integrity_detail, str):
        raise DrillContractError("field 'integrity_detail' must be str")
    egress_blocked = _require_bool(payload, "egress_blocked")
    egress_probe_error = payload["egress_probe_error"]
    if not isinstance(egress_probe_error, str):
        raise DrillContractError("field 'egress_probe_error' must be str")
    policy_immutable_403 = _require_bool(payload, "policy_immutable_403")

    duration_ms = payload["duration_ms"]
    if not _is_exact_int(duration_ms) or duration_ms < 0:
        raise DrillContractError("duration_ms must be non-negative int")

    raw_row_count = payload["row_count"]
    raw_max_id = payload["max_id"]
    raw_newest_date = payload["newest_row_date"]

    row_count: int | None
    max_id: int | None
    newest_row_date: str | None

    if integrity_ok:
        if not _is_exact_int(raw_row_count) or raw_row_count < 0:
            raise DrillContractError("integrity_ok=true requires non-negative int row_count")
        row_count = raw_row_count
        if row_count == 0:
            if raw_max_id is not None or raw_newest_date is not None:
                raise DrillContractError("row_count=0 requires null max_id and newest_row_date")
            max_id = None
            newest_row_date = None
        else:
            if not _is_exact_int(raw_max_id):
                raise DrillContractError("row_count>0 requires int max_id")
            max_id = raw_max_id
            newest_row_date = _validate_iso_date(raw_newest_date, "newest_row_date")
    else:
        if raw_row_count is not None and (not _is_exact_int(raw_row_count) or raw_row_count < 0):
            raise DrillContractError("row_count must be non-negative int or null")
        if raw_max_id is not None and not _is_exact_int(raw_max_id):
            raise DrillContractError("max_id must be int or null")
        row_count = raw_row_count
        max_id = raw_max_id
        newest_row_date = (
            _validate_iso_date(raw_newest_date, "newest_row_date")
            if raw_newest_date is not None
            else None
        )

    drill_env_token_count: int | None = None
    if "drill_env_token_count" in payload and payload["drill_env_token_count"] is not None:
        raw_tok = payload["drill_env_token_count"]
        if not _is_exact_int(raw_tok) or raw_tok < 0:
            raise DrillContractError("drill_env_token_count must be non-negative int or null")
        drill_env_token_count = raw_tok

    return DrillObservations(
        schema_version=schema_version,
        run_id=run_id,
        integrity_ok=integrity_ok,
        integrity_detail=integrity_detail,
        row_count=row_count,
        max_id=max_id,
        newest_row_date=newest_row_date,
        egress_blocked=egress_blocked,
        egress_probe_error=egress_probe_error,
        policy_immutable_403=policy_immutable_403,
        duration_ms=duration_ms,
        drill_env_token_count=drill_env_token_count,
    )
