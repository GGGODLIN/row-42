"""Keeper async HTTP server, single-flight orchestration, auth, and rate limiting."""

from __future__ import annotations

import argparse
import hmac
import json
import math
import mimetypes
import os
import re
import threading
import time
import uuid
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

from row42.box_gateway import BoxGatewayClient, BoxGatewayError, count_env_box_tokens
from row42.drill_client import DrillCallError, DrillClient
from row42.ledger import RunsLedger, receipt_filename_for
from row42.sanitizer import to_public_receipt, to_public_status
from row42.verdict import FreshnessReference, compute_verdict

RUN_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")
MAX_JSON_REQUEST_BYTES = 8192

FALLBACK_INDEX_HTML = (
    "<!doctype html><html lang='en'><head><meta charset='utf-8'>"
    "<title>Row 42 — Ghost of Backups Past</title></head>"
    "<body><main><h1>Row 42 — Ghost of Backups Past</h1>"
    "<p>Status available at <a href='/status.json'>/status.json</a>.</p>"
    "</main></body></html>\n"
)


@dataclass(frozen=True)
class FixtureConfig:
    fixture_id: str
    box_file_id: str
    freshness_reference: FreshnessReference


@dataclass(frozen=True)
class KeeperConfig:
    host: str = "0.0.0.0"
    port: int = 8080
    db_path: Path = Path("keeper.db")
    fixtures: dict[str, FixtureConfig] | None = None
    box_receipts_folder_id: str = "0"
    box_receipts_folder_url: str | None = None
    drill_url: str = "http://drill-api--row42-drill.sprite.internal"
    gateway_list_url: str = "http://sprite.internal/v1/gateway/list"
    owner_token: str = ""
    rate_limit_per_min: int = 6
    run_budget_seconds: float = 55.0
    next_run_at: str | None = None
    static_dir: Path | None = None
    box_client_override: BoxGatewayClient | None = None
    drill_client_override: DrillClient | None = None
    clock_fn: Callable[[], float] = time.monotonic


def load_keeper_config(config_path: Path) -> KeeperConfig:
    """Load declarative deployment config JSON shared across keeper_server and run_drill CLIs."""
    raw = json.loads(Path(config_path).read_text(encoding="utf-8"))
    fixtures: dict[str, FixtureConfig] = {}
    for fid, entry in (raw.get("fixtures") or {}).items():
        ref_raw = entry["freshness_reference"]
        fixtures[fid] = FixtureConfig(
            fixture_id=fid,
            box_file_id=str(entry["box_file_id"]),
            freshness_reference=FreshnessReference(
                expected_row_count=int(ref_raw["expected_row_count"]),
                expected_max_id=int(ref_raw["expected_max_id"]),
                expected_newest_date=str(ref_raw["expected_newest_date"]),
            ),
        )
    static_raw = raw.get("static_dir")
    static_dir = Path(static_raw) if static_raw else (Path(__file__).resolve().parents[1] / "web")
    return KeeperConfig(
        host=str(raw.get("host", os.environ.get("ROW42_KEEPER_HOST", "0.0.0.0"))),
        port=int(raw.get("port", os.environ.get("ROW42_KEEPER_PORT", "8080"))),
        db_path=Path(raw.get("db_path", os.environ.get("ROW42_DB_PATH", "keeper.db"))),
        fixtures=fixtures,
        box_receipts_folder_id=str(raw.get("box_receipts_folder_id", "0")),
        box_receipts_folder_url=raw.get("box_receipts_folder_url"),
        drill_url=str(
            raw.get(
                "drill_url",
                os.environ.get("ROW42_DRILL_URL", "http://drill-api--row42-drill.sprite.internal"),
            )
        ),
        gateway_list_url=str(
            raw.get(
                "gateway_list_url",
                os.environ.get("ROW42_GATEWAY_LIST_URL", "http://sprite.internal/v1/gateway/list"),
            )
        ),
        owner_token=str(os.environ.get("ROW42_OWNER_TOKEN", raw.get("owner_token", ""))),
        rate_limit_per_min=int(raw.get("rate_limit_per_min", 6)),
        run_budget_seconds=min(55.0, max(1.0, float(raw.get("run_budget_seconds", 55.0)))),
        next_run_at=raw.get("next_run_at"),
        static_dir=static_dir if static_dir.is_dir() else None,
    )


class _SlidingWindowLimiter:
    def __init__(self, limit: int, window_seconds: float, clock_fn: Callable[[], float]) -> None:
        self._limit = max(1, limit)
        self._window = window_seconds
        self._clock = clock_fn
        self._events: deque[float] = deque()
        self._lock = threading.Lock()

    def allow(self) -> tuple[bool, int]:
        with self._lock:
            now = self._clock()
            cutoff = now - self._window
            while self._events and self._events[0] <= cutoff:
                self._events.popleft()
            if len(self._events) >= self._limit:
                retry_after = max(1, math.ceil(self._window - (now - self._events[0])))
                return False, retry_after
            self._events.append(now)
            return True, 0


class KeeperApp:
    """Stateful coordinator owning the SQLite runs ledger, single-flight table, and adapters."""

    def __init__(self, config: KeeperConfig, *, reconcile_on_startup: bool = True) -> None:
        self.config = config
        self.fixtures: dict[str, FixtureConfig] = dict(config.fixtures or {})
        self.ledger = RunsLedger(config.db_path)
        if reconcile_on_startup:
            self.ledger.reconcile_orphans_on_startup()
        self.box = config.box_client_override or BoxGatewayClient(config.gateway_list_url)
        self.drill = config.drill_client_override or DrillClient(config.drill_url)
        self._drill_limiter = _SlidingWindowLimiter(config.rate_limit_per_min, 60.0, config.clock_fn)
        self._delete_limiter = _SlidingWindowLimiter(config.rate_limit_per_min, 60.0, config.clock_fn)
        self._lock = threading.Lock()
        self._ops_cond = threading.Condition(self._lock)
        self._closing = False
        self._close_ledger_when_idle = False
        self._ledger_closed = False
        self._active_ops = 0
        self._in_flight: dict[str, str] = {}
        self._workers: list[threading.Thread] = []
        self._delete_protection_by_fixture: dict[tuple[str, str], str] = {}

    def _leave_op(self) -> None:
        should_close_ledger = False
        with self._lock:
            self._active_ops = max(0, self._active_ops - 1)
            if self._active_ops == 0:
                self._ops_cond.notify_all()
                if self._close_ledger_when_idle and not self._ledger_closed:
                    self._ledger_closed = True
                    should_close_ledger = True
        if should_close_ledger:
            self.ledger.close()

    def close(self, *, drain_timeout: float = 60.0) -> None:
        deadline = time.monotonic() + max(0.05, drain_timeout)
        with self._lock:
            self._closing = True
            while self._active_ops > 0:
                remaining = deadline - time.monotonic()
                if remaining <= 0.0:
                    break
                self._ops_cond.wait(timeout=remaining)
            workers = [t for t in self._workers if t.ident is not None]
        for t in workers:
            remaining = max(0.0, deadline - time.monotonic())
            if remaining <= 0.0:
                break
            t.join(timeout=remaining)
        should_close_now = False
        with self._lock:
            if self._active_ops == 0 and not self._ledger_closed:
                self._ledger_closed = True
                should_close_now = True
            elif not self._ledger_closed:
                # Defer ledger close until the last active writer exits instead of closing under it.
                self._close_ledger_when_idle = True
        if should_close_now:
            self.ledger.close()

    def _new_run_id(self) -> str:
        return f"run_{uuid.uuid4().hex[:12]}"

    def get_public_status(self) -> dict[str, Any]:
        snap = self.ledger.get_status_snapshot(next_run_at=self.config.next_run_at)
        return to_public_status(
            service_status="ok",
            latest_run=snap["latest_run"],
            latest_uploaded_box_run=snap["latest_uploaded_box_run"],
            box_receipts_folder_url=self.config.box_receipts_folder_url,
            schedule=snap["schedule"],
        )

    def get_public_run(self, run_id: str) -> dict[str, Any] | None:
        if not RUN_ID_RE.fullmatch(run_id):
            return None
        row = self.ledger.get_run(run_id)
        return to_public_receipt(row) if row is not None else None

    def verify_owner_auth(self, auth_header: str | None) -> tuple[bool, int]:
        if not auth_header or not auth_header.startswith("Bearer "):
            return False, 401
        if not self.config.owner_token:
            return False, 403
        provided = auth_header[len("Bearer ") :].strip()
        if not provided or not hmac.compare_digest(provided, self.config.owner_token):
            return False, 403
        return True, 200

    def trigger_anonymous_drill(self, fixture_id: str) -> tuple[int, dict[str, str], dict[str, Any]]:
        fixture = self.fixtures.get(fixture_id)
        if fixture is None:
            return 400, {}, {"error": "INVALID_FIXTURE_ID"}

        with self._lock:
            if self._closing:
                return 503, {}, {"error": "SERVICE_SHUTTING_DOWN"}
            existing_id = self._in_flight.get(fixture_id)
            if existing_id is not None:
                existing = self.ledger.get_run(existing_id)
                status = existing["lifecycle_status"] if existing else "downloading"
                return 202, {}, {"run_id": existing_id, "coalesced": True, "lifecycle_status": status}

            allowed, retry_after = self._drill_limiter.allow()
            if not allowed:
                latest = self.ledger.get_latest_run()
                return (
                    429,
                    {"Retry-After": str(retry_after)},
                    {
                        "error": "RATE_LIMITED",
                        "retry_after_seconds": retry_after,
                        "latest_run": to_public_receipt(latest) if latest else None,
                    },
                )

            run_id = self._new_run_id()
            lock_handle = self.ledger.acquire_run_lock(run_id)
            try:
                self.ledger.create_run(run_id, "anonymous_demo", fixture_id, fixture.box_file_id)
            except Exception:
                self.ledger.release_run_lock(lock_handle)
                raise
            self._in_flight[fixture_id] = run_id
            self._active_ops += 1

            worker = threading.Thread(
                target=self._run_async_worker,
                args=(run_id, fixture, "anonymous_demo", lock_handle),
                daemon=True,
            )
            self._workers = [t for t in self._workers if t.is_alive()]
            try:
                worker.start()
            except Exception as exc:  # noqa: BLE001
                self._in_flight.pop(fixture_id, None)
                try:
                    self.ledger.mark_failed(
                        run_id,
                        error_detail=f"worker_start_failed: {type(exc).__name__}: {exc}",
                    )
                finally:
                    self.ledger.release_run_lock(lock_handle)
                    self._active_ops = max(0, self._active_ops - 1)
                    if self._active_ops == 0:
                        self._ops_cond.notify_all()
                return 503, {}, {"error": "WORKER_START_FAILED"}
            self._workers.append(worker)

        return 202, {}, {"run_id": run_id, "coalesced": False, "lifecycle_status": "created"}

    def _run_async_worker(
        self,
        run_id: str,
        fixture: FixtureConfig,
        trigger_source: str,
        lock_handle: tuple[int, Path] | None,
    ) -> None:
        try:
            self._execute_run(run_id, fixture, trigger_source)
        finally:
            try:
                self.ledger.release_run_lock(lock_handle)
            finally:
                with self._lock:
                    if self._in_flight.get(fixture.fixture_id) == run_id:
                        self._in_flight.pop(fixture.fixture_id, None)
                self._leave_op()

    def run_drill_sync(self, fixture_id: str, trigger_source: str) -> dict[str, Any]:
        fixture = self.fixtures.get(fixture_id)
        if fixture is None:
            raise ValueError(f"unknown fixture_id: {fixture_id!r}")
        with self._lock:
            if self._closing:
                raise RuntimeError("service_shutting_down")
            self._active_ops += 1
        try:
            run_id = self._new_run_id()
            with self.ledger.hold_run_lock(run_id):
                self.ledger.create_run(run_id, trigger_source, fixture_id, fixture.box_file_id)
                final_row = self._execute_run(run_id, fixture, trigger_source)
            return to_public_receipt(final_row)
        finally:
            self._leave_op()

    def run_delete_check(self, fixture_id: str) -> tuple[int, dict[str, str], dict[str, Any]]:
        fixture = self.fixtures.get(fixture_id)
        if fixture is None:
            return 400, {}, {"error": "INVALID_FIXTURE_ID"}
        with self._lock:
            if self._closing:
                return 503, {}, {"error": "SERVICE_SHUTTING_DOWN"}
            allowed, retry_after = self._delete_limiter.allow()
            if not allowed:
                return (
                    429,
                    {"Retry-After": str(retry_after)},
                    {"error": "RATE_LIMITED", "retry_after_seconds": retry_after},
                )
            self._active_ops += 1
        try:
            probe_run_id = f"del_{uuid.uuid4().hex[:12]}"
            deadline = time.monotonic() + min(15.0, self.config.run_budget_seconds)
            result = self.box.probe_delete_protection(fixture.box_file_id, deadline=deadline)
            self.ledger.record_delete_check(
                run_id=probe_run_id,
                op="delete_protection_probe",
                method="DELETE",
                path_template="/2.0/files/{file_id}",
                fixture_id=fixture_id,
                box_file_id=fixture.box_file_id,
                status=result.status,
                http_status=result.telemetry.http_status,
                request_id=result.telemetry.request_id,
                attribution=result.telemetry.attribution,
            )
            with self._lock:
                self._delete_protection_by_fixture[(fixture_id, fixture.box_file_id)] = result.status
            return (
                200,
                {},
                {
                    "fixture_id": fixture_id,
                    "status": result.status,
                    "http_status": result.telemetry.http_status,
                    "attribution": result.telemetry.attribution,
                },
            )
        finally:
            self._leave_op()

    def _execute_run(self, run_id: str, fixture: FixtureConfig, trigger_source: str) -> dict[str, Any]:
        started = time.monotonic()
        deadline = started + self.config.run_budget_seconds

        # 1. Keyless Box download
        self.ledger.mark_downloading(run_id)
        try:
            dl = self.box.download_file(fixture.box_file_id, deadline=deadline)
        except BoxGatewayError as exc:
            total_ms = max(1, int((time.monotonic() - started) * 1000))
            return self.ledger.mark_failed(
                run_id,
                error_detail=str(exc),
                gateway_summary={
                    "http_status": exc.telemetry.http_status,
                    "request_id": exc.telemetry.request_id,
                    "attribution": exc.telemetry.attribution,
                },
                total_ms=total_ms,
            )
        except Exception as exc:  # noqa: BLE001
            total_ms = max(1, int((time.monotonic() - started) * 1000))
            return self.ledger.mark_failed(
                run_id, error_detail=f"{type(exc).__name__}: {exc}", total_ms=total_ms
            )

        # 2. Isolated no-net drill restore
        self.ledger.mark_drilling(
            run_id,
            box_file_version_id=dl.file_version_id,
            box_file_sha1=dl.sha1,
            download_ms=dl.duration_ms,
            gateway_summary={
                "http_status": dl.telemetry.http_status,
                "request_id": dl.telemetry.request_id,
                "attribution": dl.telemetry.attribution,
            },
        )
        try:
            drill_res = self.drill.execute_drill(
                run_id,
                dl.content,
                deadline=deadline,
                on_health_ok=lambda r: self.ledger.record_drill_health_ok(run_id, r),
            )
        except DrillCallError as exc:
            total_ms = max(1, int((time.monotonic() - started) * 1000))
            return self.ledger.mark_failed(
                run_id,
                error_detail=str(exc),
                drill_reachability=exc.reachability,
                total_ms=total_ms,
            )
        except Exception as exc:  # noqa: BLE001
            total_ms = max(1, int((time.monotonic() - started) * 1000))
            return self.ledger.mark_failed(
                run_id, error_detail=f"{type(exc).__name__}: {exc}", total_ms=total_ms
            )

        # 3. Deterministic verdict calculation + keyless env audit across BOTH keeper and drill
        try:
            verdict_res = compute_verdict(drill_res.observations, fixture.freshness_reference)
        except Exception as exc:  # noqa: BLE001
            total_ms = max(1, int((time.monotonic() - started) * 1000))
            return self.ledger.mark_failed(
                run_id,
                error_detail=f"verdict_error: {type(exc).__name__}: {exc}",
                drill_reachability=drill_res.reachability,
                total_ms=total_ms,
            )
        drill_tokens = drill_res.observations.drill_env_token_count
        keyless_count = (
            count_env_box_tokens() + drill_tokens if drill_tokens is not None else None
        )
        with self._lock:
            del_status = self._delete_protection_by_fixture.get((fixture.fixture_id, fixture.box_file_id))
        verdict_row = self.ledger.mark_verdict_computed(
            run_id,
            drill_res.observations,
            verdict_res,
            drill_ms=drill_res.duration_ms,
            drill_reachability=drill_res.reachability,
            keyless_env_token_count=keyless_count,
            delete_protection_status=del_status,
        )

        # 4. Branch by trigger_source: anonymous_demo NEVER writes to Box
        if trigger_source == "anonymous_demo":
            total_ms = max(1, int((time.monotonic() - started) * 1000))
            return self.ledger.complete_readonly_run(run_id, total_ms=total_ms)

        # Owner / cron path: idempotent Box receipt upload
        self.ledger.mark_uploading(run_id)
        filename = receipt_filename_for(run_id)
        receipt_doc = to_public_receipt(
            {
                **verdict_row,
                "lifecycle_status": "completed",
                "execution_mode": "LIVE_BOX_RECEIPT_UPLOADED",
                "upload_status": "uploaded",
                "receipt_filename": filename,
            }
        )
        receipt_bytes = (json.dumps(receipt_doc, indent=2, sort_keys=True) + "\n").encode("utf-8")

        upload_started = time.monotonic()
        try:
            up = self.box.upload_receipt(
                self.config.box_receipts_folder_id,
                filename,
                receipt_bytes,
                expected_run_id=run_id,
                deadline=deadline,
            )
        except BoxGatewayError as exc:
            upload_ms = max(1, int((time.monotonic() - upload_started) * 1000))
            total_ms = max(1, int((time.monotonic() - started) * 1000))
            return self.ledger.fail_upload(
                run_id,
                error_detail=str(exc),
                upload_ms=upload_ms,
                total_ms=total_ms,
                gateway_summary={
                    "http_status": exc.telemetry.http_status,
                    "request_id": exc.telemetry.request_id,
                    "attribution": exc.telemetry.attribution,
                },
            )
        except Exception as exc:  # noqa: BLE001
            upload_ms = max(1, int((time.monotonic() - upload_started) * 1000))
            total_ms = max(1, int((time.monotonic() - started) * 1000))
            return self.ledger.fail_upload(
                run_id,
                error_detail=f"{type(exc).__name__}: {exc}",
                upload_ms=upload_ms,
                total_ms=total_ms,
            )

        total_ms = max(1, int((time.monotonic() - started) * 1000))
        return self.ledger.complete_upload(
            run_id,
            box_receipt_file_id=up.box_file_id,
            reconciled=up.reconciled,
            upload_ms=up.duration_ms,
            total_ms=total_ms,
            gateway_summary={
                "http_status": up.telemetry.http_status,
                "request_id": up.telemetry.request_id,
                "attribution": up.telemetry.attribution,
            },
        )


def create_keeper_server(config: KeeperConfig) -> tuple[ThreadingHTTPServer, KeeperApp]:
    """Create the public keeper HTTP server and its stateful KeeperApp coordinator."""
    app = KeeperApp(config)

    class KeeperHandler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: object) -> None:  # noqa: A002
            return

        def _send_bytes(
            self,
            status: int,
            body: bytes,
            content_type: str,
            extra_headers: dict[str, str] | None = None,
        ) -> None:
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            for k, v in (extra_headers or {}).items():
                self.send_header(k, v)
            self.end_headers()
            self.wfile.write(body)

        def _send_json(
            self,
            status: int,
            payload: Any,
            extra_headers: dict[str, str] | None = None,
        ) -> None:
            self._send_bytes(
                status,
                json.dumps(payload).encode("utf-8"),
                "application/json; charset=utf-8",
                extra_headers=extra_headers,
            )

        def _read_json_body(self) -> tuple[dict[str, Any] | None, int | None]:
            raw_len = self.headers.get("Content-Length")
            try:
                length = int(raw_len) if raw_len is not None else 0
            except ValueError:
                return None, 400
            if length < 0:
                return None, 400
            if length > MAX_JSON_REQUEST_BYTES:
                return None, 413
            raw = self.rfile.read(length) if length > 0 else b"{}"
            try:
                parsed = json.loads(raw.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError):
                return None, 400
            if not isinstance(parsed, dict):
                return None, 400
            return parsed, None

        def _serve_static(self, rel_path: str) -> bool:
            if app.config.static_dir is None:
                return False
            root = app.config.static_dir.resolve()
            target = (root / rel_path).resolve()
            if root not in target.parents and target != root:
                return False
            if not target.is_file():
                return False
            ctype, _enc = mimetypes.guess_type(str(target))
            self._send_bytes(200, target.read_bytes(), ctype or "application/octet-stream")
            return True

        def do_GET(self) -> None:  # noqa: N802
            path = urlparse(self.path).path
            if path == "/":
                if not self._serve_static("index.html"):
                    self._send_bytes(
                        200, FALLBACK_INDEX_HTML.encode("utf-8"), "text/html; charset=utf-8"
                    )
                return
            if path.startswith("/static/"):
                rel = path[len("/static/") :]
                if not self._serve_static(rel):
                    self._send_json(404, {"error": "NOT_FOUND"})
                return
            if path == "/status.json":
                self._send_json(200, app.get_public_status())
                return
            if path.startswith("/api/runs/"):
                run_id = path[len("/api/runs/") :]
                run = app.get_public_run(run_id)
                if run is None:
                    self._send_json(404, {"error": "RUN_NOT_FOUND"})
                    return
                self._send_json(200, run)
                return
            self._send_json(404, {"error": "NOT_FOUND"})

        def do_POST(self) -> None:  # noqa: N802
            path = urlparse(self.path).path
            if path not in ("/api/drills", "/api/delete-check", "/api/owner/run"):
                self._send_json(404, {"error": "NOT_FOUND"})
                return

            if path == "/api/owner/run":
                ok, err_status = app.verify_owner_auth(self.headers.get("Authorization"))
                if not ok:
                    self._send_json(err_status, {"error": "UNAUTHORIZED"})
                    return

            body, err = self._read_json_body()
            if err is not None or body is None:
                self._send_json(err or 400, {"error": "INVALID_JSON"})
                return

            raw_fid = body.get("fixture_id")
            if not isinstance(raw_fid, str) or raw_fid not in app.fixtures:
                self._send_json(400, {"error": "INVALID_FIXTURE_ID"})
                return

            if path == "/api/drills":
                status, extra_hdrs, resp_body = app.trigger_anonymous_drill(raw_fid)
                self._send_json(status, resp_body, extra_headers=extra_hdrs)
                return
            if path == "/api/delete-check":
                status, extra_hdrs, resp_body = app.run_delete_check(raw_fid)
                self._send_json(status, resp_body, extra_headers=extra_hdrs)
                return
            if path == "/api/owner/run":
                receipt = app.run_drill_sync(raw_fid, "owner")
                self._send_json(200, receipt)
                return

    server = ThreadingHTTPServer((config.host, config.port), KeeperHandler)
    return server, app


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Row 42 keeper HTTP server")
    parser.add_argument("--config", type=Path, required=True, help="Path to deploy config JSON")
    args = parser.parse_args(argv)
    cfg = load_keeper_config(args.config)
    server, app = create_keeper_server(cfg)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
        app.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
