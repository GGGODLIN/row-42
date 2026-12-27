"""Centralized Box Sprites Connector gateway adapter (zero third-party dependencies)."""

from __future__ import annotations

import hashlib
import http.client
import json
import os
import re
import time
import urllib.error
import urllib.request
import uuid
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any

SAFE_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")
RECEIPT_NAME_RE = re.compile(r"^receipt-[A-Za-z0-9_-]{1,64}\.json$")
SHA1_HEX_RE = re.compile(r"^[0-9a-fA-F]{40}$")
MAX_DOWNLOAD_BYTES = 5 * 1024 * 1024
MAX_RECEIPT_BYTES = 8 * 1024
MAX_429_RETRIES = 2
MAX_TRANSIENT_DOWNLOAD_RETRIES = 1
DEFAULT_UPLOAD_BUDGET_SECONDS = 20.0
TRANSIENT_HTTP_STATUSES = frozenset({500, 502, 503, 504})
BOX_SECRET_KEY_RE = re.compile(
    r"(?i)box.*(?:token|secret|key|oauth|credential|auth)|(?:token|secret|key|oauth|credential|auth).*box"
)

GATEWAY_DENIAL_MARKERS = (
    "endpoint is not supported by the box connector",
    "endpoint not allowed",
    "denies all sprites",
    "gateway policy",
    "not forwarded",
)

IMMUTABLE_RECEIPT_IDENTITY_FIELDS = (
    "schema_version",
    "run_id",
    "fixture_id",
    "trigger_source",
    "verdict",
    "integrity_ok",
    "row_count",
    "expected_row_count",
    "newest_row_date",
    "expected_newest_date",
    "missing_rows",
    "lag_days",
)


@dataclass(frozen=True)
class GatewayTelemetry:
    http_status: int | None
    request_id: str | None
    attribution: str


@dataclass(frozen=True)
class BoxDownloadResult:
    content: bytes
    file_version_id: str | None
    sha1: str | None
    duration_ms: int
    telemetry: GatewayTelemetry


@dataclass(frozen=True)
class BoxUploadResult:
    box_file_id: str
    reconciled: bool
    duration_ms: int
    telemetry: GatewayTelemetry


@dataclass(frozen=True)
class DeleteCheckResult:
    status: str  # "PROTECTED" | "UNVERIFIED"
    telemetry: GatewayTelemetry


class BoxGatewayError(RuntimeError):
    def __init__(self, message: str, telemetry: GatewayTelemetry) -> None:
        super().__init__(message)
        self.telemetry = telemetry


def count_env_box_tokens(environ: Mapping[str, str] | None = None) -> int:
    """Count Box credential-like variables in process environment without printing values."""
    env = os.environ if environ is None else environ
    count = 0
    for key, val in env.items():
        if BOX_SECRET_KEY_RE.search(key) and str(val).strip():
            count += 1
    return count


def _headers_lower(headers: Mapping[str, str] | None) -> dict[str, str]:
    if headers is None:
        return {}
    return {k.lower(): v for k, v in headers.items()}


def _extract_request_id(headers: dict[str, str]) -> str | None:
    for key in ("x-sprites-request-id", "x-request-id", "box-request-id", "fly-request-id"):
        val = headers.get(key)
        if val:
            return val.strip()[:128]
    return None


def _attribute_response(status: int, headers: dict[str, str], body: bytes) -> str:
    if any(k in headers for k in ("x-sprite-gateway", "x-sprites-gateway", "x-sprite-egress-error")):
        return "gateway_policy"
    lower_body = body[:1024].decode("utf-8", errors="replace").lower()
    if any(marker in lower_body for marker in GATEWAY_DENIAL_MARKERS):
        return "gateway_policy"
    if 200 <= status < 300:
        return "box_upstream"
    if any(k.startswith("box-") or k.startswith("x-box-") for k in headers):
        return "box_upstream"
    try:
        parsed = json.loads(body.decode("utf-8", errors="replace"))
        if isinstance(parsed, dict) and parsed.get("type") == "error" and "status" in parsed:
            return "box_upstream"
    except json.JSONDecodeError:
        pass
    return "unknown"


def _parse_retry_after(raw: str | None) -> float:
    if not raw:
        return 1.0
    try:
        val = float(raw.strip())
    except ValueError:
        return 1.0
    return max(0.0, min(val, 300.0))


def _build_box_multipart(folder_id: str, filename: str, payload_bytes: bytes) -> tuple[bytes, str]:
    boundary = f"row42-{uuid.uuid4().hex}"
    attrs = json.dumps({"name": filename, "parent": {"id": folder_id}}, separators=(",", ":")).encode("utf-8")
    parts = [
        f"--{boundary}\r\n".encode("ascii"),
        b'Content-Disposition: form-data; name="attributes"\r\n\r\n',
        attrs,
        b"\r\n",
        f"--{boundary}\r\n".encode("ascii"),
        f'Content-Disposition: form-data; name="file"; filename="{filename}"\r\n'.encode("ascii"),
        b"Content-Type: application/json\r\n\r\n",
        payload_bytes,
        b"\r\n",
        f"--{boundary}--\r\n".encode("ascii"),
    ]
    return b"".join(parts), f"multipart/form-data; boundary={boundary}"


class BoxGatewayClient:
    """Keyless Box API client calling Fly.io Sprites 2 gateway without holding raw tokens."""

    def __init__(
        self,
        gateway_list_url: str = "http://sprite.internal/v1/gateway/list",
        *,
        timeout_seconds: float = 20.0,
        max_upload_budget_seconds: float = DEFAULT_UPLOAD_BUDGET_SECONDS,
        sleep_fn: Callable[[float], None] = time.sleep,
    ) -> None:
        self._gateway_list_url = gateway_list_url
        self._timeout_seconds = timeout_seconds
        self._max_upload_budget_seconds = max_upload_budget_seconds
        self._sleep_fn = sleep_fn
        self._cached_base_url: str | None = None

    def _remaining_timeout(self, default_timeout: float, deadline: float | None) -> float:
        if deadline is None:
            return default_timeout
        remaining = deadline - time.monotonic()
        if remaining <= 0.05:
            raise BoxGatewayError(
                "run_deadline_exceeded",
                GatewayTelemetry(None, None, "unknown"),
            )
        return min(default_timeout, remaining)

    def _request(
        self,
        method: str,
        url: str,
        *,
        body: bytes | None = None,
        headers: dict[str, str] | None = None,
        max_bytes: int = MAX_DOWNLOAD_BYTES,
        timeout_override: float | None = None,
        deadline: float | None = None,
    ) -> tuple[int, dict[str, str], bytes]:
        timeout = self._remaining_timeout(
            self._timeout_seconds if timeout_override is None else timeout_override,
            deadline,
        )
        req = urllib.request.Request(url, data=body, headers=headers or {}, method=method)
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                status = int(resp.status)
                resp_headers = _headers_lower(resp.headers)
                data = resp.read(max_bytes + 1)
                if len(data) > max_bytes:
                    raise BoxGatewayError(
                        "response_exceeds_max_bytes",
                        GatewayTelemetry(status, _extract_request_id(resp_headers), "box_upstream"),
                    )
                raw_cl = resp_headers.get("content-length")
                if raw_cl is not None and "content-encoding" not in resp_headers and method.upper() != "HEAD":
                    try:
                        expected_len = int(raw_cl.strip())
                    except ValueError:
                        expected_len = None
                    if expected_len is not None and len(data) != expected_len:
                        raise BoxGatewayError(
                            f"incomplete_response_body: expected={expected_len} actual={len(data)}",
                            GatewayTelemetry(status, _extract_request_id(resp_headers), "box_upstream"),
                        )
                return status, resp_headers, data
        except urllib.error.HTTPError as exc:
            try:
                status = int(exc.code)
                resp_headers = _headers_lower(exc.headers)
                try:
                    data = exc.read(65536)
                except (TimeoutError, OSError, http.client.HTTPException) as read_exc:
                    raise BoxGatewayError(
                        f"http_error_body_read_failed: {type(read_exc).__name__}",
                        GatewayTelemetry(status, _extract_request_id(resp_headers), "unknown"),
                    ) from read_exc
                return status, resp_headers, data
            finally:
                exc.close()
        except (urllib.error.URLError, TimeoutError, OSError, http.client.HTTPException) as exc:
            raise BoxGatewayError(
                f"network_error: {type(exc).__name__}",
                GatewayTelemetry(None, None, "unknown"),
            ) from exc

    def discover_box_base_url(self, *, deadline: float | None = None) -> str:
        """Resolve the Box Connector gateway_base_url dynamically from Sprites gateway/list."""
        if self._cached_base_url:
            return self._cached_base_url

        status, headers, raw = self._request(
            "GET", self._gateway_list_url, max_bytes=262144, deadline=deadline
        )
        telemetry = GatewayTelemetry(
            status, _extract_request_id(headers), _attribute_response(status, headers, raw)
        )
        if status != 200:
            raise BoxGatewayError(f"gateway_list_http_{status}", telemetry)

        try:
            payload = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise BoxGatewayError("gateway_list_invalid_json", telemetry) from exc

        candidates: list[Any] = []
        if isinstance(payload, list):
            candidates = payload
        elif isinstance(payload, dict):
            for key in ("connectors", "connected", "connections", "data"):
                val = payload.get(key)
                if isinstance(val, list):
                    candidates.extend(val)

        for item in candidates:
            if not isinstance(item, dict):
                continue
            provider = str(item.get("provider", "")).strip().lower()
            if provider != "box":
                continue
            if item.get("connected") is False:
                continue
            base = item.get("gateway_base_url") or item.get("base_url") or item.get("gateway_url")
            if isinstance(base, str) and base.startswith(("http://", "https://")):
                clean = base.rstrip("/")
                self._cached_base_url = clean
                return clean

        raise BoxGatewayError(
            "box_connector_not_found",
            GatewayTelemetry(status, telemetry.request_id, "gateway_policy"),
        )

    def download_file(self, file_id: str, *, deadline: float | None = None) -> BoxDownloadResult:
        if not SAFE_ID_RE.fullmatch(file_id):
            raise ValueError(f"invalid Box file_id: {file_id!r}")
        started = time.monotonic()
        base = self.discover_box_base_url(deadline=deadline)

        version_id: str | None = None
        meta_sha1: str | None = None
        meta_size: int | None = None
        m_status = 0
        m_hdrs: dict[str, str] = {}
        m_body = b""
        for attempt in range(MAX_TRANSIENT_DOWNLOAD_RETRIES + 1):
            m_status, m_hdrs, m_body = self._request(
                "GET",
                f"{base}/2.0/files/{file_id}",
                max_bytes=65536,
                timeout_override=min(self._timeout_seconds, 5.0),
                deadline=deadline,
            )
            if m_status in TRANSIENT_HTTP_STATUSES and attempt < MAX_TRANSIENT_DOWNLOAD_RETRIES:
                if deadline is None or (deadline - time.monotonic()) > 1.5:
                    self._sleep_fn(0.5)
                    continue
            break
        m_telemetry = GatewayTelemetry(
            m_status,
            _extract_request_id(m_hdrs),
            _attribute_response(m_status, m_hdrs, m_body),
        )
        if m_status != 200:
            raise BoxGatewayError(f"box_metadata_http_{m_status}", m_telemetry)
        try:
            meta = json.loads(m_body.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise BoxGatewayError("box_metadata_invalid_json", m_telemetry) from exc
        if not isinstance(meta, dict):
            raise BoxGatewayError("box_metadata_invalid_json", m_telemetry)
        fv = meta.get("file_version")
        if isinstance(fv, dict) and isinstance(fv.get("id"), str):
            version_id = fv["id"]
        raw_sha1 = meta.get("sha1")
        if isinstance(raw_sha1, str) and SHA1_HEX_RE.fullmatch(raw_sha1):
            meta_sha1 = raw_sha1
        raw_size = meta.get("size")
        if isinstance(raw_size, int) and not isinstance(raw_size, bool) and raw_size >= 0:
            meta_size = raw_size
        if meta_size is None:
            raise BoxGatewayError("box_metadata_missing_size", m_telemetry)
        if meta_sha1 is None:
            raise BoxGatewayError("box_metadata_missing_sha1", m_telemetry)

        # Retry idempotent GET once on transient 5xx (observed when Sprites gateway refreshes an expired Box OAuth token).
        status = 0
        headers: dict[str, str] = {}
        content = b""
        for attempt in range(MAX_TRANSIENT_DOWNLOAD_RETRIES + 1):
            status, headers, content = self._request(
                "GET", f"{base}/2.0/files/{file_id}/content", deadline=deadline
            )
            if status in TRANSIENT_HTTP_STATUSES and attempt < MAX_TRANSIENT_DOWNLOAD_RETRIES:
                if deadline is None or (deadline - time.monotonic()) > 1.5:
                    self._sleep_fn(0.5)
                    continue
            break
        telemetry = GatewayTelemetry(
            status,
            _extract_request_id(headers),
            _attribute_response(status, headers, content),
        )
        duration_ms = max(1, int((time.monotonic() - started) * 1000))
        if status != 200:
            raise BoxGatewayError(f"box_download_http_{status}", telemetry)

        actual_sha1 = hashlib.sha1(content).hexdigest()
        if len(content) != meta_size:
            raise BoxGatewayError(
                f"box_download_size_mismatch: expected={meta_size} actual={len(content)}",
                telemetry,
            )
        if actual_sha1.lower() != meta_sha1.lower():
            raise BoxGatewayError("box_download_sha1_mismatch", telemetry)
        return BoxDownloadResult(
            content=content,
            file_version_id=version_id,
            sha1=actual_sha1,
            duration_ms=duration_ms,
            telemetry=telemetry,
        )

    def probe_delete_protection(
        self, file_id: str, *, deadline: float | None = None
    ) -> DeleteCheckResult:
        if not SAFE_ID_RE.fullmatch(file_id):
            raise ValueError(f"invalid Box file_id: {file_id!r}")
        try:
            base = self.discover_box_base_url(deadline=deadline)
            status, headers, body = self._request(
                "DELETE", f"{base}/2.0/files/{file_id}", max_bytes=65536, deadline=deadline
            )
        except BoxGatewayError as exc:
            return DeleteCheckResult(status="UNVERIFIED", telemetry=exc.telemetry)

        req_id = _extract_request_id(headers)
        attribution = _attribute_response(status, headers, body)
        if status in (403, 405) and attribution == "gateway_policy":
            return DeleteCheckResult(
                status="PROTECTED",
                telemetry=GatewayTelemetry(status, req_id, "gateway_policy"),
            )
        return DeleteCheckResult(
            status="UNVERIFIED",
            telemetry=GatewayTelemetry(status, req_id, attribution),
        )

    def _reconcile_existing_receipt(
        self,
        base: str,
        folder_id: str,
        filename: str,
        expected_run_id: str,
        expected_doc: dict[str, Any],
        conflict_body: bytes,
        conflict_telemetry: GatewayTelemetry,
        *,
        deadline: float | None = None,
    ) -> tuple[str, GatewayTelemetry]:
        existing_id: str | None = None
        try:
            parsed = json.loads(conflict_body.decode("utf-8", errors="replace"))
            if isinstance(parsed, dict):
                conflicts = parsed.get("context_info", {}).get("conflicts")
                if isinstance(conflicts, dict) and isinstance(conflicts.get("id"), str):
                    existing_id = conflicts["id"]
                elif isinstance(conflicts, list) and conflicts and isinstance(conflicts[0], dict):
                    cid = conflicts[0].get("id")
                    if isinstance(cid, str):
                        existing_id = cid
        except json.JSONDecodeError:
            pass

        if existing_id is None:
            l_status, _l_hdrs, l_body = self._request(
                "GET", f"{base}/2.0/folders/{folder_id}/items", max_bytes=262144, deadline=deadline
            )
            if l_status == 200:
                try:
                    items = json.loads(l_body.decode("utf-8")).get("entries", [])
                    for entry in items:
                        if (
                            isinstance(entry, dict)
                            and entry.get("name") == filename
                            and isinstance(entry.get("id"), str)
                        ):
                            existing_id = entry["id"]
                            break
                except (UnicodeDecodeError, json.JSONDecodeError):
                    pass

        if not existing_id or not SAFE_ID_RE.fullmatch(existing_id):
            raise BoxGatewayError("conflict_existing_file_not_found", conflict_telemetry)

        c_status, c_hdrs, c_body = self._request(
            "GET", f"{base}/2.0/files/{existing_id}/content", max_bytes=MAX_RECEIPT_BYTES, deadline=deadline
        )
        c_telemetry = GatewayTelemetry(
            c_status,
            _extract_request_id(c_hdrs),
            _attribute_response(c_status, c_hdrs, c_body),
        )
        if c_status != 200:
            raise BoxGatewayError(f"conflict_verify_http_{c_status}", c_telemetry)
        try:
            existing_doc = json.loads(c_body.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise BoxGatewayError("conflict_existing_invalid_json", conflict_telemetry) from exc

        if not isinstance(existing_doc, dict) or existing_doc.get("run_id") != expected_run_id:
            raise BoxGatewayError("conflict_run_id_mismatch", conflict_telemetry)
        for field in IMMUTABLE_RECEIPT_IDENTITY_FIELDS:
            if field not in expected_doc:
                raise ValueError(f"receipt payload missing required identity field: {field}")
            if field not in existing_doc:
                raise BoxGatewayError(f"conflict_receipt_identity_missing:{field}", conflict_telemetry)
            expected_val = expected_doc[field]
            existing_val = existing_doc[field]
            if type(existing_val) is not type(expected_val) or existing_val != expected_val:
                raise BoxGatewayError(f"conflict_receipt_identity_mismatch:{field}", conflict_telemetry)
        return existing_id, c_telemetry

    def upload_receipt(
        self,
        folder_id: str,
        filename: str,
        payload_bytes: bytes,
        expected_run_id: str,
        *,
        deadline: float | None = None,
    ) -> BoxUploadResult:
        if not SAFE_ID_RE.fullmatch(folder_id):
            raise ValueError(f"invalid folder_id: {folder_id!r}")
        if not RECEIPT_NAME_RE.fullmatch(filename):
            raise ValueError(f"invalid receipt filename: {filename!r}")
        if len(payload_bytes) > MAX_RECEIPT_BYTES:
            raise ValueError(f"receipt exceeds {MAX_RECEIPT_BYTES} bytes")
        try:
            expected_doc = json.loads(payload_bytes.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ValueError("receipt payload must be valid UTF-8 JSON") from exc
        if not isinstance(expected_doc, dict) or expected_doc.get("run_id") != expected_run_id:
            raise ValueError("receipt payload must be a JSON object matching expected_run_id")

        started = time.monotonic()
        spent_sleep = 0.0
        base = self.discover_box_base_url(deadline=deadline)
        upload_url = f"{base}/upload/files/content"
        multipart_body, content_type = _build_box_multipart(folder_id, filename, payload_bytes)

        for attempt in range(MAX_429_RETRIES + 1):
            try:
                status, headers, raw = self._request(
                    "POST",
                    upload_url,
                    body=multipart_body,
                    headers={"Content-Type": content_type},
                    max_bytes=65536,
                    deadline=deadline,
                )
            except BoxGatewayError as exc:
                # On ambiguous network/timeout errors, reconcile whether Box already committed the receipt.
                if exc.telemetry.http_status is None and str(exc) != "run_deadline_exceeded":
                    if deadline is None or (deadline - time.monotonic()) > 0.5:
                        try:
                            existing_id, rec_tel = self._reconcile_existing_receipt(
                                base,
                                folder_id,
                                filename,
                                expected_run_id,
                                expected_doc,
                                b"",
                                exc.telemetry,
                                deadline=deadline,
                            )
                        except BoxGatewayError as rec_exc:
                            if str(rec_exc).startswith("conflict_receipt_identity_mismatch") or (
                                str(rec_exc) == "conflict_run_id_mismatch"
                            ):
                                raise rec_exc from exc
                            raise exc from rec_exc
                        duration_ms = max(1, int((time.monotonic() - started) * 1000))
                        return BoxUploadResult(
                            box_file_id=existing_id,
                            reconciled=True,
                            duration_ms=duration_ms,
                            telemetry=rec_tel,
                        )
                raise

            telemetry = GatewayTelemetry(
                status,
                _extract_request_id(headers),
                _attribute_response(status, headers, raw),
            )
            duration_ms = max(1, int((time.monotonic() - started) * 1000))

            if status in (200, 201):
                try:
                    parsed = json.loads(raw.decode("utf-8"))
                    entries = parsed.get("entries") if isinstance(parsed, dict) else None
                    if isinstance(entries, list) and entries and isinstance(entries[0].get("id"), str):
                        return BoxUploadResult(
                            box_file_id=entries[0]["id"],
                            reconciled=False,
                            duration_ms=duration_ms,
                            telemetry=telemetry,
                        )
                except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                    raise BoxGatewayError("box_upload_invalid_response", telemetry) from exc
                raise BoxGatewayError("box_upload_missing_file_id", telemetry)

            if status == 409:
                existing_id, _rec_tel = self._reconcile_existing_receipt(
                    base,
                    folder_id,
                    filename,
                    expected_run_id,
                    expected_doc,
                    raw,
                    telemetry,
                    deadline=deadline,
                )
                duration_ms = max(1, int((time.monotonic() - started) * 1000))
                return BoxUploadResult(
                    box_file_id=existing_id,
                    reconciled=True,
                    duration_ms=duration_ms,
                    telemetry=telemetry,
                )

            if status == 429:
                delay = _parse_retry_after(headers.get("retry-after"))
                elapsed = (time.monotonic() - started) + spent_sleep
                remaining = self._max_upload_budget_seconds - elapsed
                if deadline is not None:
                    # Leave at least 1s inside the whole-run deadline to execute the follow-up POST.
                    remaining = min(remaining, (deadline - time.monotonic()) - 1.0)
                if attempt < MAX_429_RETRIES and delay <= remaining:
                    self._sleep_fn(delay)
                    spent_sleep += delay
                    continue
                if attempt < MAX_429_RETRIES and delay > remaining:
                    raise BoxGatewayError(
                        f"box_upload_retry_budget_exceeded: retry_after={delay:.1f}s remaining={max(0.0, remaining):.1f}s",
                        telemetry,
                    )
                raise BoxGatewayError("box_upload_http_429", telemetry)

            raise BoxGatewayError(f"box_upload_http_{status}", telemetry)
