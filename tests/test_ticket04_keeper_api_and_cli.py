"""Acceptance & Finite Exhaustive P4 tests for Ticket 04: Box adapter, keeper HTTP API, and CLIs."""

from __future__ import annotations

import hashlib
import http.client
import itertools
import json
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from unittest import mock
from urllib.parse import urlparse

from row42.box_gateway import BoxGatewayClient, BoxGatewayError, count_env_box_tokens
from row42.drill_client import DrillCallError, DrillClient
from row42.drill_server import DrillServerConfig, create_drill_server
from row42.fixtures import generate_fixtures
from row42.keeper_server import FixtureConfig, KeeperConfig, create_keeper_server
from row42.verdict import FreshnessReference


class _ProgrammableBoxGateway:
    """Loopback HTTP stub simulating Sprites 2 gateway/list + Box Connector endpoints.

    Source: Fly.io Sprites 2 docs (docs_concepts_connectors.md, ecosystem.md) and Box Content API docs.
    """

    def __init__(self, fixture_bytes: dict[str, bytes]) -> None:
        self.fixture_bytes = fixture_bytes
        self.delete_mode = "gateway_403"
        self.upload_mode = "ok"
        self.upload_429_remaining = 0
        self.upload_retry_after = "0.01"
        self.download_500_remaining = 0
        self.download_delay_s = 0.0
        self.download_gate: threading.Event | None = None
        self.download_started: threading.Event | None = None
        self.truncate_download_to: int | None = None
        self.override_meta_sha1: str | None = None
        self.meta_mode = "ok"
        self.uploaded_files: dict[str, tuple[str, bytes]] = {}
        self.preseeded_conflict_doc: dict[str, Any] | None = None
        self.calls: list[tuple[str, str]] = []
        self._lock = threading.Lock()
        self.server = self._build_server()
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        host, port = self.server.server_address
        self.base = f"http://{host}:{port}"

    def close(self) -> None:
        self.server.shutdown()
        self.server.server_close()

    def _build_server(self) -> ThreadingHTTPServer:
        parent = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: object) -> None:  # noqa: A002
                return

            def _send(self, status: int, body: bytes, content_type: str = "application/json", extra_headers: dict[str, str] | None = None, *, declared_length: int | None = None) -> None:
                self.send_response(status)
                self.send_header("Content-Type", content_type)
                self.send_header("Content-Length", str(len(body) if declared_length is None else declared_length))
                for k, v in (extra_headers or {}).items():
                    self.send_header(k, v)
                self.end_headers()
                try:
                    self.wfile.write(body)
                except (BrokenPipeError, ConnectionResetError):
                    return

            def do_GET(self) -> None:  # noqa: N802
                parsed = urlparse(self.path)
                with parent._lock:
                    parent.calls.append(("GET", parsed.path))
                if parsed.path == "/v1/gateway/list":
                    body = json.dumps(
                        {
                            "connections": [
                                {
                                    "provider": "box",
                                    "connection_type": "oauth",
                                    "gateway_base_url": f"{parent.base}/v1/gateway/box/conn_box_synth999",
                                }
                            ],
                            "restricted": [],
                            "available": [],
                        }
                    ).encode("utf-8")
                    self._send(200, body)
                    return

                prefix = "/v1/gateway/box/conn_box_synth999"
                if not parsed.path.startswith(prefix):
                    self._send(404, b'{"error":"not_found"}')
                    return
                sub = parsed.path[len(prefix) :]
                if sub.startswith("/2.0/files/") and sub.endswith("/content"):
                    fid = sub[len("/2.0/files/") : -len("/content")]
                    if parent.download_started is not None:
                        parent.download_started.set()
                    if parent.download_gate is not None:
                        parent.download_gate.wait(timeout=10.0)
                    if parent.download_delay_s > 0:
                        time.sleep(parent.download_delay_s)
                    with parent._lock:
                        if parent.download_500_remaining > 0:
                            parent.download_500_remaining -= 1
                            self._send(500, b'{"error":"transient_token_refresh"}', extra_headers={"X-Request-Id": "req_dl_500"})
                            return
                        trunc = parent.truncate_download_to
                    if fid in parent.fixture_bytes:
                        full = parent.fixture_bytes[fid]
                        if trunc is not None:
                            self._send(
                                200,
                                full[:trunc],
                                content_type="application/octet-stream",
                                extra_headers={"X-Request-Id": "req_dl_trunc"},
                                declared_length=len(full),
                            )
                            self.close_connection = True
                            return
                        self._send(200, full, content_type="application/octet-stream", extra_headers={"X-Request-Id": "req_dl_1"})
                        return
                    for _fname, (rfid, rbytes) in parent.uploaded_files.items():
                        if rfid == fid:
                            self._send(200, rbytes, content_type="application/octet-stream")
                            return
                    self._send(404, b'{"type":"error","status":404}', extra_headers={"X-Request-Id": "req_404"})
                    return
                if sub.startswith("/2.0/files/"):
                    fid = sub[len("/2.0/files/") :]
                    if fid in parent.fixture_bytes:
                        if parent.meta_mode == "http_503":
                            self._send(503, b'{"error":"metadata_unavailable"}', extra_headers={"X-Request-Id": "req_meta_503"})
                            return
                        raw_bytes = parent.fixture_bytes[fid]
                        sha1 = parent.override_meta_sha1 or hashlib.sha1(raw_bytes).hexdigest()
                        meta: dict[str, Any] = {
                            "id": fid,
                            "name": f"{fid}.db",
                            "size": len(raw_bytes),
                            "sha1": sha1,
                            "file_version": {"id": "ver_1"},
                        }
                        if parent.meta_mode == "missing_size":
                            meta.pop("size", None)
                        elif parent.meta_mode == "missing_sha1":
                            meta.pop("sha1", None)
                        self._send(200, json.dumps(meta).encode("utf-8"), extra_headers={"X-Request-Id": "req_meta_1"})
                        return
                    self._send(404, b'{"type":"error","status":404}')
                    return
                if sub.startswith("/2.0/folders/") and sub.endswith("/items"):
                    entries = [
                        {"type": "file", "id": fid, "name": fname}
                        for fname, (fid, _b) in parent.uploaded_files.items()
                    ]
                    self._send(200, json.dumps({"entries": entries}).encode("utf-8"))
                    return
                self._send(404, b'{"error":"unknown_path"}')

            def do_DELETE(self) -> None:  # noqa: N802
                parsed = urlparse(self.path)
                with parent._lock:
                    parent.calls.append(("DELETE", parsed.path))
                    mode = parent.delete_mode
                if mode == "gateway_403":
                    self._send(
                        403,
                        b'{"error":"endpoint is not supported by the Box connector"}',
                        extra_headers={"X-Sprites-Request-Id": "req_del_403", "X-Request-Id": "req_del_403"},
                    )
                elif mode == "gateway_405":
                    self._send(
                        405,
                        b'{"error":"Deletion is not forwarded by Box connector"}',
                        extra_headers={"X-Sprite-Gateway": "not_forwarded", "X-Request-Id": "req_del_405"},
                    )
                elif mode == "generic_403":
                    self._send(
                        403,
                        b'{"error":"Box connector unavailable"}',
                        extra_headers={"X-Request-Id": "req_del_generic403"},
                    )
                elif mode == "error_500":
                    self._send(500, b'{"error":"upstream internal error"}', extra_headers={"X-Request-Id": "req_del_500"})
                elif mode == "error_500_body_timeout":
                    self.send_response(500)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", "64")
                    self.send_header("X-Request-Id", "req_del_500_stall")
                    self.end_headers()
                    time.sleep(1.5)
                    try:
                        self.wfile.write(b"{}" + b" " * 62)
                    except (BrokenPipeError, ConnectionResetError):
                        return
                elif mode == "timeout":
                    time.sleep(1.5)
                    self._send(200, b"{}")
                else:
                    self._send(204, b"")

            def do_POST(self) -> None:  # noqa: N802
                parsed = urlparse(self.path)
                length = int(self.headers.get("Content-Length") or "0")
                raw = self.rfile.read(length) if length > 0 else b""
                with parent._lock:
                    parent.calls.append(("POST", parsed.path))
                    if parent.upload_429_remaining > 0:
                        parent.upload_429_remaining -= 1
                        self._send(
                            429,
                            b'{"error":"rate_limit"}',
                            extra_headers={"Retry-After": parent.upload_retry_after, "X-Request-Id": "req_429"},
                        )
                        return
                    mode = parent.upload_mode

                if parsed.path != "/v1/gateway/box/conn_box_synth999/upload/files/content":
                    self._send(
                        403,
                        b'{"error":"endpoint is not supported by the Box connector"}',
                        extra_headers={"X-Sprites-Request-Id": "req_up_403"},
                    )
                    return

                if mode == "fail_500":
                    self._send(500, b'{"error":"box_upload_down"}', extra_headers={"X-Request-Id": "req_up_500"})
                    return

                # Extract filename and JSON payload from multipart body
                text = raw.decode("utf-8", errors="replace")
                attrs_marker = 'name="attributes"\r\n\r\n'
                file_marker = 'name="file";'
                attrs_start = text.find(attrs_marker)
                attrs_json = text[attrs_start + len(attrs_marker) :].split("\r\n--", 1)[0]
                attrs = json.loads(attrs_json)
                filename = attrs["name"]
                f_idx = text.find(file_marker)
                f_body_start = text.find("\r\n\r\n", f_idx) + 4
                f_body = text[f_body_start:].split("\r\n--", 1)[0].encode("utf-8")

                with parent._lock:
                    if mode == "timeout_after_commit":
                        new_id = f"box_committed_{len(parent.uploaded_files) + 1}"
                        parent.uploaded_files[filename] = (new_id, f_body)
                        self.close_connection = True
                        time.sleep(1.5)
                        self._send(201, json.dumps({"entries": [{"id": new_id, "name": filename}]}).encode("utf-8"))
                        return
                    if mode == "conflict_409":
                        if filename in parent.uploaded_files:
                            existing_id = parent.uploaded_files[filename][0]
                        elif parent.preseeded_conflict_doc is not None:
                            existing_id = f"box_existing_{len(parent.uploaded_files) + 1}"
                            doc = dict(parent.preseeded_conflict_doc)
                            if doc.get("run_id") == "<match_incoming>":
                                incoming = json.loads(f_body.decode("utf-8"))
                                doc["run_id"] = incoming["run_id"]
                            parent.uploaded_files[filename] = (
                                existing_id,
                                json.dumps(doc).encode("utf-8"),
                            )
                        else:
                            existing_id = f"box_existing_{len(parent.uploaded_files) + 1}"
                            parent.uploaded_files[filename] = (existing_id, f_body)
                        conflict_body = json.dumps(
                            {
                                "type": "error",
                                "status": 409,
                                "code": "item_name_in_use",
                                "context_info": {"conflicts": {"id": existing_id, "name": filename}},
                            }
                        ).encode("utf-8")
                        self._send(409, conflict_body, extra_headers={"X-Request-Id": "req_409"})
                        return
                    new_id = f"box_new_{len(parent.uploaded_files) + 1}"
                    parent.uploaded_files[filename] = (new_id, f_body)
                    self._send(201, json.dumps({"entries": [{"id": new_id, "name": filename}]}).encode("utf-8"), extra_headers={"X-Request-Id": "req_201"})

        return ThreadingHTTPServer(("127.0.0.1", 0), Handler)


def _http_json(
    host: str,
    port: int,
    method: str,
    path: str,
    body: dict[str, Any] | None = None,
    headers: dict[str, str] | None = None,
) -> tuple[int, dict[str, str], Any]:
    conn = http.client.HTTPConnection(host, port, timeout=15)
    try:
        hdrs = dict(headers or {})
        raw = None
        if body is not None:
            raw = json.dumps(body).encode("utf-8")
            hdrs["Content-Type"] = "application/json"
        conn.request(method, path, body=raw, headers=hdrs)
        resp = conn.getresponse()
        data = resp.read()
        resp_headers = {k.lower(): v for k, v in resp.getheaders()}
        parsed: Any = json.loads(data.decode("utf-8")) if "json" in resp_headers.get("content-type", "") else data.decode("utf-8")
        return resp.status, resp_headers, parsed
    finally:
        conn.close()


class Ticket04KeeperApiAndCliTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.tmp_path = Path(self.tmp.name)
        self.fixtures_dir = self.tmp_path / "fixtures"
        generate_fixtures(self.fixtures_dir)
        self.fixture_bytes = {
            "f_healthy": (self.fixtures_dir / "healthy_backup.db").read_bytes(),
            "f_ghost": (self.fixtures_dir / "ghost_wal_cp.db").read_bytes(),
            "f_corrupt": (self.fixtures_dir / "corrupt_truncated.db").read_bytes(),
        }
        self.box = _ProgrammableBoxGateway(self.fixture_bytes)

        self.drill_work = self.tmp_path / "drill-work"
        self.drill_work.mkdir()
        self.drill_server = create_drill_server(
            DrillServerConfig(
                host="127.0.0.1",
                port=0,
                work_root=self.drill_work,
                timeout_seconds=10.0,
                egress_probe_host="nonexistent.row42.invalid",
            )
        )
        self.drill_thread = threading.Thread(target=self.drill_server.serve_forever, daemon=True)
        self.drill_thread.start()
        dhost, dport = self.drill_server.server_address
        self.drill_url = f"http://{dhost}:{dport}"

        ref = FreshnessReference(42, 42, "2026-12-26")
        self.fixtures_cfg = {
            "healthy_backup": FixtureConfig("healthy_backup", "f_healthy", ref),
            "ghost_wal_cp": FixtureConfig("ghost_wal_cp", "f_ghost", ref),
            "corrupt_truncated": FixtureConfig("corrupt_truncated", "f_corrupt", ref),
        }
        self.sleep_calls: list[float] = []
        self.owner_token = "owner-synthetic-secret-token"
        self.db_path = self.tmp_path / "keeper.db"
        self.keeper_cfg = KeeperConfig(
            host="127.0.0.1",
            port=0,
            db_path=self.db_path,
            fixtures=self.fixtures_cfg,
            box_receipts_folder_id="folder_receipts_1",
            box_receipts_folder_url="https://app.box.com/s/validshare123456",
            drill_url=self.drill_url,
            gateway_list_url=f"{self.box.base}/v1/gateway/list",
            owner_token=self.owner_token,
            rate_limit_per_min=6,
            next_run_at="2027-01-03T08:00:00Z",
            box_client_override=BoxGatewayClient(
                f"{self.box.base}/v1/gateway/list",
                timeout_seconds=0.8,
                sleep_fn=lambda s: self.sleep_calls.append(s),
            ),
        )
        self.keeper_server, self.keeper_app = create_keeper_server(self.keeper_cfg)
        self.drill_calls = 0
        orig_execute_drill = self.keeper_app.drill.execute_drill

        def _counting_drill(run_id: str, payload: bytes, **kwargs: Any) -> Any:
            self.drill_calls += 1
            return orig_execute_drill(run_id, payload, **kwargs)

        self.keeper_app.drill.execute_drill = _counting_drill  # type: ignore[method-assign]
        self.keeper_thread = threading.Thread(target=self.keeper_server.serve_forever, daemon=True)
        self.keeper_thread.start()
        self.khost, self.kport = self.keeper_server.server_address

    def tearDown(self) -> None:
        self.keeper_server.shutdown()
        self.keeper_server.server_close()
        self.keeper_app.close()
        self.drill_server.shutdown()
        self.drill_server.server_close()
        self.box.close()
        self.tmp.cleanup()

    def _wait_run(self, run_id: str, timeout: float = 10.0) -> dict[str, Any]:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            st, _h, data = _http_json(self.khost, self.kport, "GET", f"/api/runs/{run_id}")
            if st == 200 and data["lifecycle_status"] in ("completed", "completed_upload_failed", "failed", "interrupted"):
                return data
            time.sleep(0.05)
        self.fail(f"run {run_id} did not reach terminal state within {timeout}s")

    def test_ac1_dynamic_discovery_telemetry_and_keyless_env_audit(self) -> None:
        client = BoxGatewayClient(f"{self.box.base}/v1/gateway/list", timeout_seconds=2.0)
        url = client.discover_box_base_url()
        self.assertTrue(url.endswith("/v1/gateway/box/conn_box_synth999"))
        dl = client.download_file("f_ghost")
        self.assertEqual(len(dl.content), 8192)
        self.assertEqual(dl.telemetry.http_status, 200)
        self.assertEqual(dl.telemetry.request_id, "req_dl_1")

        # Single transient 500 on idempotent GET download (e.g., Box OAuth refresh) recovers via bounded retry
        retry_sleeps: list[float] = []
        retry_client = BoxGatewayClient(
            f"{self.box.base}/v1/gateway/list", timeout_seconds=2.0, sleep_fn=retry_sleeps.append
        )
        self.box.download_500_remaining = 1
        dl_recovered = retry_client.download_file("f_ghost")
        self.assertEqual(len(dl_recovered.content), 8192)
        self.assertEqual(dl_recovered.telemetry.http_status, 200)
        self.assertEqual(len(retry_sleeps), 1)

        self.assertEqual(count_env_box_tokens({"PATH": "/usr/bin", "HOME": "/root"}), 0)
        self.assertEqual(count_env_box_tokens({"BOX_ACCESS_TOKEN": "fake", "BOX_CLIENT_SECRET": "fake2"}), 2)

    def test_ac2_p4_finite_exhaustive_auth_allowlist_and_delete_honesty_matrix(self) -> None:
        # 1. Unknown/injected fixture_id rejected with 400 and 0 Box calls across all endpoints
        before_calls = len(self.box.calls)
        for ep, headers in [
            ("/api/drills", {}),
            ("/api/delete-check", {}),
            ("/api/owner/run", {"Authorization": f"Bearer {self.owner_token}"}),
        ]:
            for bad_fid in ("../etc/passwd", "unknown_fixture", "", None):
                st, _h, data = _http_json(self.khost, self.kport, "POST", ep, {"fixture_id": bad_fid}, headers=headers)
                self.assertEqual(st, 400, f"expected 400 for {ep} fixture={bad_fid!r}, got {st}: {data}")
        self.assertEqual(len(self.box.calls), before_calls, "invalid fixture must trigger 0 Box calls")

        # 2. Owner endpoint rejects anonymous and invalid tokens with 401/403 and 0 Box writes
        before_uploads = len(self.box.uploaded_files)
        for role_headers in [{}, {"Authorization": "Bearer wrong-token"}, {"Authorization": "Basic abc"}]:
            st, _h, _d = _http_json(self.khost, self.kport, "POST", "/api/owner/run", {"fixture_id": "ghost_wal_cp"}, headers=role_headers)
            self.assertIn(st, (401, 403))
        self.assertEqual(len(self.box.uploaded_files), before_uploads)

        # 3. Delete protection honesty across gateway_403, gateway_405, error_500, timeout
        for mode, expected_status in [
            ("gateway_403", "PROTECTED"),
            ("gateway_405", "PROTECTED"),
            ("error_500", "UNVERIFIED"),
            ("timeout", "UNVERIFIED"),
        ]:
            self.box.delete_mode = mode
            st, _h, data = _http_json(self.khost, self.kport, "POST", "/api/delete-check", {"fixture_id": "ghost_wal_cp"})
            self.assertEqual(st, 200)
            self.assertEqual(data["status"], expected_status, f"mode={mode} returned {data}")
            self.assertFalse("conn_box_synth999" in json.dumps(data))
        self.assertEqual(len(self.box.uploaded_files), 0, "delete-check must produce 0 Box writes")

        # 4. Valid owner run DOES upload canonical receipt to Box
        self.box.delete_mode = "gateway_403"
        st, _h, owner_data = _http_json(
            self.khost,
            self.kport,
            "POST",
            "/api/owner/run",
            {"fixture_id": "healthy_backup"},
            headers={"Authorization": f"Bearer {self.owner_token}"},
        )
        self.assertEqual(st, 200)
        self.assertEqual(owner_data["verdict"], "PASS")
        self.assertEqual(owner_data["upload_status"], "uploaded")
        self.assertEqual(len(self.box.uploaded_files), 1)
        self.assertFalse("conn_box_synth999" in json.dumps(owner_data))

    def test_ac3_passive_gets_wake_nothing_single_flight_and_rate_limit(self) -> None:
        # Passive GET / and GET /status.json trigger 0 Box and 0 drill calls
        self.box.calls.clear()
        self.drill_calls = 0
        st_root, _h, _body = _http_json(self.khost, self.kport, "GET", "/")
        st_stat, _h2, status_data = _http_json(self.khost, self.kport, "GET", "/status.json")
        self.assertEqual(st_root, 200)
        self.assertEqual(st_stat, 200)
        self.assertEqual(status_data["service_status"], "ok")
        self.assertEqual(len(self.box.calls), 0, "passive GETs must make 0 Box calls")
        self.assertEqual(self.drill_calls, 0, "passive GETs must make 0 drill calls")

        # Single-flight coalescing: two concurrent anonymous requests for same fixture return the SAME run_id
        # and trigger only ONE Box content download and ONE drill call (PY-16)
        self.box.calls.clear()
        self.drill_calls = 0
        self.box.download_delay_s = 0.35
        results: list[tuple[int, dict[str, Any]]] = []

        def _fire() -> None:
            st, _h, data = _http_json(self.khost, self.kport, "POST", "/api/drills", {"fixture_id": "ghost_wal_cp"})
            results.append((st, data))

        t1 = threading.Thread(target=_fire)
        t2 = threading.Thread(target=_fire)
        t1.start()
        time.sleep(0.05)
        t2.start()
        t1.join()
        t2.join()
        self.box.download_delay_s = 0.0

        self.assertEqual([r[0] for r in results], [202, 202])
        self.assertEqual(results[0][1]["run_id"], results[1][1]["run_id"])
        final = self._wait_run(results[0][1]["run_id"])
        content_gets = [c for c in self.box.calls if c[0] == "GET" and c[1].endswith("/content")]
        self.assertEqual(len(content_gets), 1, f"single-flight must download once, saw {content_gets}")
        self.assertEqual(self.drill_calls, 1, f"single-flight must invoke drill once, saw {self.drill_calls}")
        self.assertEqual(final["verdict"], "STALE_DATA_LOSS")
        self.assertEqual(final["missing_rows"], 1)
        self.assertEqual(final["lag_days"], 89)
        self.assertEqual(final["upload_status"], "skipped_by_policy")
        self.assertEqual(len(self.box.uploaded_files), 0, "anonymous drill must execute 0 Box writes")

        # Rate limit: 6 new anonymous drills allowed per minute (1 already used above -> 5 more ok, 7th -> 429)
        for idx in range(5):
            fid = ("healthy_backup", "corrupt_truncated", "ghost_wal_cp")[idx % 3]
            st, _h, d = _http_json(self.khost, self.kport, "POST", "/api/drills", {"fixture_id": fid})
            self.assertEqual(st, 202)
            self._wait_run(d["run_id"])

        st_rl, h_rl, d_rl = _http_json(self.khost, self.kport, "POST", "/api/drills", {"fixture_id": "ghost_wal_cp"})
        self.assertEqual(st_rl, 429)
        self.assertIn("retry-after", h_rl)
        self.assertEqual(d_rl["error"], "RATE_LIMITED")

    def test_ac4_owner_upload_409_reconcile_429_backoff_and_upload_failure_isolation(self) -> None:
        # 1. 429 Retry-After backoff (2 retries then 201)
        self.box.upload_429_remaining = 2
        self.box.upload_mode = "ok"
        r_ok = self.keeper_app.run_drill_sync("healthy_backup", "owner")
        self.assertEqual(r_ok["lifecycle_status"], "completed")
        self.assertEqual(r_ok["upload_status"], "uploaded")
        self.assertEqual(len(self.sleep_calls), 2)

        # 2. 409 name conflict reconciliation -> reconciled_existing without duplicate files
        self.box.upload_mode = "conflict_409"
        r_409 = self.keeper_app.run_drill_sync("ghost_wal_cp", "cron")
        self.assertEqual(r_409["lifecycle_status"], "completed")
        self.assertEqual(r_409["upload_status"], "reconciled_existing")
        self.assertEqual(r_409["receipt_filename"], f"receipt-{r_409['run_id']}.json")

        # 3. Persistent upload failure -> completed_upload_failed preserving verdict; latest_uploaded_box_run stays r_409
        self.box.upload_mode = "fail_500"
        r_fail = self.keeper_app.run_drill_sync("corrupt_truncated", "owner")
        self.assertEqual(r_fail["lifecycle_status"], "completed_upload_failed")
        self.assertEqual(r_fail["upload_status"], "failed")
        self.assertEqual(r_fail["verdict"], "CORRUPT")
        self.assertIsNone(r_fail["receipt_filename"])

        st, _h, status_data = _http_json(self.khost, self.kport, "GET", "/status.json")
        self.assertEqual(st, 200)
        self.assertEqual(status_data["latest_run"]["run_id"], r_fail["run_id"])
        self.assertEqual(status_data["latest_uploaded_box_run"]["run_id"], r_409["run_id"])

    def test_ac5_stepwise_drill_reachability_and_diagnose_cli_under_60s(self) -> None:
        r = self.keeper_app.run_drill_sync("ghost_wal_cp", "cron")
        self.assertTrue(r["drill_reachability"]["dns_ok"])
        self.assertTrue(r["drill_reachability"]["tcp_ok"])
        self.assertTrue(r["drill_reachability"]["health_ok"])
        self.assertIsInstance(r["drill_reachability"]["connect_ms"], int)

        repo_root = Path(__file__).resolve().parents[1]
        started = time.monotonic()
        proc = subprocess.run(
            [
                sys.executable,
                str(repo_root / "scripts" / "diagnose.py"),
                "--latest",
                "--db",
                str(self.db_path),
                "--next-run-at",
                "2027-01-03T08:00:00Z",
            ],
            capture_output=True,
            text=True,
            timeout=60,
            check=False,
        )
        elapsed = time.monotonic() - started
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertLess(elapsed, 60.0)
        out = proc.stdout
        self.assertIn(r["run_id"], out)
        self.assertIn("STALE_DATA_LOSS", out)
        self.assertIn("dns_ok=True", out)
        self.assertFalse("conn_box_synth999" in out)
        self.assertFalse(self.owner_token in out)

        # Also exercise scripts/run_drill.py subprocess CLI end-to-end against loopback Box + drill
        cfg_file = self.tmp_path / "deploy.json"
        cfg_file.write_text(
            json.dumps(
                {
                    "db_path": str(self.db_path),
                    "box_receipts_folder_id": "folder_receipts_1",
                    "drill_url": self.drill_url,
                    "gateway_list_url": f"{self.box.base}/v1/gateway/list",
                    "fixtures": {
                        "ghost_wal_cp": {
                            "box_file_id": "f_ghost",
                            "freshness_reference": {
                                "expected_row_count": 42,
                                "expected_max_id": 42,
                                "expected_newest_date": "2026-12-26",
                            },
                        }
                    },
                }
            ),
            encoding="utf-8",
        )
        self.box.upload_mode = "ok"
        run_proc = subprocess.run(
            [
                sys.executable,
                str(repo_root / "scripts" / "run_drill.py"),
                "--config",
                str(cfg_file),
                "--trigger",
                "cron",
                "--fixture",
                "ghost_wal_cp",
            ],
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )
        self.assertEqual(run_proc.returncode, 0, run_proc.stderr)
        cli_results = json.loads(run_proc.stdout)
        self.assertEqual(len(cli_results), 1)
        self.assertEqual(cli_results[0]["verdict"], "STALE_DATA_LOSS")
        self.assertEqual(cli_results[0]["upload_status"], "uploaded")

    def test_review_regressions_cron_race_integrity_reconcile_budget_telemetry_and_matrix(self) -> None:
        repo_root = Path(__file__).resolve().parents[1]

        # PY-01: Concurrent cron CLI startup must NOT interrupt an in-flight HTTP drill on the same SQLite DB
        gate = threading.Event()
        started_ev = threading.Event()
        self.box.download_gate = gate
        self.box.download_started = started_ev
        st_http, _h, http_resp = _http_json(self.khost, self.kport, "POST", "/api/drills", {"fixture_id": "ghost_wal_cp"})
        self.assertEqual(st_http, 202)
        self.assertTrue(started_ev.wait(timeout=5.0), "HTTP worker did not enter download stage")
        cfg_file = self.tmp_path / "cron_concurrent.json"
        cfg_file.write_text(
            json.dumps(
                {
                    "db_path": str(self.db_path),
                    "box_receipts_folder_id": "folder_receipts_1",
                    "drill_url": self.drill_url,
                    "gateway_list_url": f"{self.box.base}/v1/gateway/list",
                    "fixtures": {
                        "healthy_backup": {
                            "box_file_id": "f_healthy",
                            "freshness_reference": {
                                "expected_row_count": 42,
                                "expected_max_id": 42,
                                "expected_newest_date": "2026-12-26",
                            },
                        }
                    },
                }
            ),
            encoding="utf-8",
        )
        # Release download gate just after cron subprocess spawns
        cron_proc = subprocess.Popen(
            [
                sys.executable,
                str(repo_root / "scripts" / "run_drill.py"),
                "--config",
                str(cfg_file),
                "--trigger",
                "cron",
                "--fixture",
                "healthy_backup",
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        time.sleep(0.25)
        gate.set()
        out_cron, err_cron = cron_proc.communicate(timeout=30)
        self.box.download_gate = None
        self.box.download_started = None
        self.assertEqual(cron_proc.returncode, 0, err_cron)
        self.assertEqual(json.loads(out_cron)[0]["lifecycle_status"], "completed")
        http_final = self._wait_run(http_resp["run_id"])
        self.assertEqual(http_final["lifecycle_status"], "completed")
        self.assertEqual(http_final["verdict"], "STALE_DATA_LOSS")

        # PY-03: Truncated download & SHA-1 mismatch fail in downloading stage (never false CORRUPT)
        self.box.truncate_download_to = 4096
        r_trunc = self.keeper_app.run_drill_sync("healthy_backup", "owner")
        self.box.truncate_download_to = None
        self.assertEqual(r_trunc["lifecycle_status"], "failed")
        self.assertEqual(r_trunc["error_stage"], "downloading")
        self.assertIsNone(r_trunc["verdict"])

        self.box.override_meta_sha1 = "0" * 40
        r_sha = self.keeper_app.run_drill_sync("healthy_backup", "owner")
        self.box.override_meta_sha1 = None
        self.assertEqual(r_sha["lifecycle_status"], "failed")
        self.assertEqual(r_sha["error_stage"], "downloading")
        self.assertIsNone(r_sha["verdict"])

        # PY-05: 409 reconciliation rejects conflicting receipt content (same run_id, different fixture/verdict)
        self.box.upload_mode = "conflict_409"
        self.box.preseeded_conflict_doc = {
            "schema_version": 1,
            "run_id": "<match_incoming>",
            "fixture_id": "ghost_wal_cp",
            "trigger_source": "owner",
            "verdict": "STALE_DATA_LOSS",
            "integrity_ok": True,
            "row_count": 41,
            "expected_row_count": 42,
            "newest_row_date": "2026-09-28",
            "expected_newest_date": "2026-12-26",
            "missing_rows": 1,
            "lag_days": 89,
        }
        r_mismatch = self.keeper_app.run_drill_sync("healthy_backup", "owner")
        self.box.preseeded_conflict_doc = None
        self.assertEqual(r_mismatch["lifecycle_status"], "completed_upload_failed")
        self.assertEqual(r_mismatch["verdict"], "PASS")
        self.assertIsNone(r_mismatch["receipt_filename"])

        # PY-06: Upload timeout reconciles already-committed Box receipt AND 429 budget caps Retry-After wait
        self.box.upload_mode = "timeout_after_commit"
        r_to_rec = self.keeper_app.run_drill_sync("healthy_backup", "owner")
        self.assertEqual(r_to_rec["lifecycle_status"], "completed")
        self.assertEqual(r_to_rec["upload_status"], "reconciled_existing")

        self.sleep_calls.clear()
        self.box.upload_mode = "ok"
        self.box.upload_429_remaining = 3
        self.box.upload_retry_after = "45"
        r_budget = self.keeper_app.run_drill_sync("healthy_backup", "owner")
        self.assertEqual(r_budget["lifecycle_status"], "completed_upload_failed")
        self.assertEqual(self.sleep_calls, [], "45s Retry-After exceeding 20s budget must not sleep")

        self.sleep_calls.clear()
        self.box.upload_429_remaining = 3
        self.box.upload_retry_after = "0.02"
        r_3x429 = self.keeper_app.run_drill_sync("healthy_backup", "owner")
        self.assertEqual(r_3x429["lifecycle_status"], "completed_upload_failed")
        self.assertEqual(self.sleep_calls, [0.02, 0.02])
        self.box.upload_429_remaining = 0
        self.box.upload_retry_after = "0.01"

        # PY-07 & PY-08: Generic 403 -> UNVERIFIED; HTTP 500 body stall -> UNVERIFIED; delete-check scoped per fixture
        self.box.delete_mode = "generic_403"
        st_g403, _h, d_g403 = _http_json(self.khost, self.kport, "POST", "/api/delete-check", {"fixture_id": "ghost_wal_cp"})
        self.assertEqual(st_g403, 200)
        self.assertEqual(d_g403["status"], "UNVERIFIED")

        self.box.delete_mode = "error_500_body_timeout"
        st_stall, _h, d_stall = _http_json(self.khost, self.kport, "POST", "/api/delete-check", {"fixture_id": "ghost_wal_cp"})
        self.assertEqual(st_stall, 200)
        self.assertEqual(d_stall["status"], "UNVERIFIED")

        self.box.delete_mode = "gateway_403"
        st_ok, _h, d_ok = _http_json(self.khost, self.kport, "POST", "/api/delete-check", {"fixture_id": "ghost_wal_cp"})
        self.assertEqual(st_ok, 200)
        self.assertEqual(d_ok["status"], "PROTECTED")
        # Healthy run has NOT been delete-checked -> must NOT inherit ghost's PROTECTED status
        self.box.upload_mode = "ok"
        r_healthy_no_del = self.keeper_app.run_drill_sync("healthy_backup", "owner")
        self.assertIsNone(r_healthy_no_del["delete_protection_status"])

        # PY-13: Private ledger retains download & upload request_ids, drill step timings, and delete_checks audit
        priv = self.keeper_app.ledger.get_run(r_healthy_no_del["run_id"])
        assert priv is not None
        self.assertEqual(priv["gateway_summary"]["download"]["request_id"], "req_dl_1")
        self.assertEqual(priv["gateway_summary"]["upload"]["request_id"], "req_201")
        self.assertEqual(priv["drill_reachability"]["health_http_status"], 200)
        self.assertEqual(priv["drill_reachability"]["drill_http_status"], 200)
        self.assertIsInstance(priv["drill_reachability"]["dns_ms"], int)
        self.assertIsInstance(priv["drill_reachability"]["drill_ms"], int)
        del_audit = self.keeper_app.ledger.get_latest_delete_check(fixture_id="ghost_wal_cp", box_file_id="f_ghost")
        assert del_audit is not None
        self.assertEqual(del_audit["status"], "PROTECTED")
        self.assertEqual(del_audit["request_id"], "req_del_403")
        # S7: delete_checks logs all 7 spec-required fields (run_id, op, method, path_template, http_status, request_id, attribution)
        self.assertTrue(str(del_audit["run_id"]).startswith("del_"))
        self.assertEqual(del_audit["op"], "delete_protection_probe")
        self.assertEqual(del_audit["method"], "DELETE")
        self.assertEqual(del_audit["path_template"], "/2.0/files/{file_id}")
        self.assertEqual(del_audit["http_status"], 403)
        self.assertEqual(del_audit["attribution"], "gateway_policy")
        # S3: keyless_env_token_count sums both keeper and drill env checks
        self.assertEqual(r_healthy_no_del["keyless_env_token_count"], 0)
        self.assertEqual(priv["drill_observations"]["drill_env_token_count"], 0)

        # PY-09: worker.start() failure clears _in_flight, marks run failed, and returns 503
        with mock.patch.object(threading.Thread, "start", side_effect=RuntimeError("thread limit")):
            st_ws, _h, d_ws = self.keeper_app.trigger_anonymous_drill("corrupt_truncated")
        self.assertEqual(st_ws, 503)
        self.assertEqual(d_ws["error"], "WORKER_START_FAILED")
        self.assertNotIn("corrupt_truncated", self.keeper_app._in_flight)

        # PY-10: Empty fixtures config fails run_drill.py non-zero
        empty_cfg = self.tmp_path / "empty.json"
        empty_cfg.write_text(json.dumps({"db_path": str(self.db_path), "fixtures": {}}), encoding="utf-8")
        empty_proc = subprocess.run(
            [sys.executable, str(repo_root / "scripts" / "run_drill.py"), "--config", str(empty_cfg), "--trigger", "cron"],
            capture_output=True,
            text=True,
            timeout=15,
            check=False,
        )
        self.assertNotEqual(empty_proc.returncode, 0)

        # PY-14: diagnose.py rejects missing DB without creating file
        missing_db = self.tmp_path / "missing_diag.db"
        diag_missing = subprocess.run(
            [sys.executable, str(repo_root / "scripts" / "diagnose.py"), "--latest", "--db", str(missing_db)],
            capture_output=True,
            text=True,
            timeout=15,
            check=False,
        )
        self.assertNotEqual(diag_missing.returncode, 0)
        self.assertFalse(missing_db.exists())

        # PY-16 (P5 HTTP boundary): DrillClient rejects invalid JSON schema returned over real HTTP
        class _BadDrillHandler(BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: object) -> None:  # noqa: A002
                return
            def do_GET(self) -> None:  # noqa: N802
                body = b'{"status":"ok"}'
                self.send_response(200)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            def do_POST(self) -> None:  # noqa: N802
                length = int(self.headers.get("Content-Length") or "0")
                _ = self.rfile.read(length)
                body = b'{"schema_version":2,"run_id":"bad"}'
                self.send_response(200)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        bad_srv = ThreadingHTTPServer(("127.0.0.1", 0), _BadDrillHandler)
        threading.Thread(target=bad_srv.serve_forever, daemon=True).start()
        try:
            bh, bp = bad_srv.server_address
            dc = DrillClient(f"http://{bh}:{bp}", timeout_seconds=5.0)
            with self.assertRaises(DrillCallError) as ctx:
                dc.execute_drill("run_p5_http", b"SQLite")
            self.assertEqual(ctx.exception.stage, "drill_contract")
            self.assertEqual(ctx.exception.reachability["drill_http_status"], 200)
        finally:
            bad_srv.shutdown()
            bad_srv.server_close()

    def test_strict_box_metadata_and_12_field_reconciliation(self) -> None:
        """Fail closed on missing Box metadata (503 / missing size / missing sha1) and strict 12-field key/type reconciliation."""
        for bad_mode in ("http_503", "missing_size", "missing_sha1"):
            self.box.meta_mode = bad_mode
            res = self.keeper_app.run_drill_sync("healthy_backup", "owner")
            self.box.meta_mode = "ok"
            self.assertEqual(res["lifecycle_status"], "failed", f"expected fail-closed for meta_mode={bad_mode}")
            self.assertEqual(res["error_stage"], "downloading")

        corrupt_base = {
            "schema_version": 1,
            "run_id": "<match_incoming>",
            "fixture_id": "corrupt_truncated",
            "trigger_source": "owner",
            "verdict": "CORRUPT",
            "integrity_ok": False,
            "row_count": None,
            "expected_row_count": 42,
            "newest_row_date": None,
            "expected_newest_date": "2026-12-26",
            "missing_rows": None,
            "lag_days": None,
        }
        self.box.upload_mode = "conflict_409"
        for missing_key in ("row_count", "newest_row_date", "missing_rows", "lag_days"):
            doc = dict(corrupt_base)
            doc.pop(missing_key)
            self.box.preseeded_conflict_doc = doc
            r = self.keeper_app.run_drill_sync("corrupt_truncated", "owner")
            self.assertEqual(r["lifecycle_status"], "completed_upload_failed", f"missing {missing_key} must reject 409 reconcile")

        bool_doc = dict(corrupt_base)
        bool_doc["schema_version"] = True
        self.box.preseeded_conflict_doc = bool_doc
        r_bool = self.keeper_app.run_drill_sync("corrupt_truncated", "owner")
        self.assertEqual(r_bool["lifecycle_status"], "completed_upload_failed", "bool True must not equal int 1")

        self.box.preseeded_conflict_doc = dict(corrupt_base)
        r_exact = self.keeper_app.run_drill_sync("corrupt_truncated", "owner")
        self.box.preseeded_conflict_doc = None
        self.box.upload_mode = "ok"
        self.assertEqual(r_exact["lifecycle_status"], "completed")
        self.assertEqual(r_exact["upload_status"], "reconciled_existing")


        # C6: Non-spec /api/fixtures endpoint is not exposed (returns 404)
        st_fix, _h, _d = _http_json(self.khost, self.kport, "GET", "/api/fixtures")
        self.assertEqual(st_fix, 404)

        # C7: Whole-run monotonic deadline bounds stage calls and stops before exceeding budget
        tight_cfg = KeeperConfig(
            host="127.0.0.1",
            port=0,
            db_path=self.tmp_path / "tight.db",
            fixtures=self.fixtures_cfg,
            box_receipts_folder_id="folder_receipts_1",
            drill_url=self.drill_url,
            gateway_list_url=f"{self.box.base}/v1/gateway/list",
            owner_token=self.owner_token,
            run_budget_seconds=0.3,
            box_client_override=BoxGatewayClient(f"{self.box.base}/v1/gateway/list", timeout_seconds=5.0, sleep_fn=lambda _s: None),
        )
        tight_srv, tight_app = create_keeper_server(tight_cfg)
        try:
            self.box.download_delay_s = 0.6
            t_start = time.monotonic()
            r_dl_to = tight_app.run_drill_sync("ghost_wal_cp", "cron")
            t_elapsed = time.monotonic() - t_start
            self.box.download_delay_s = 0.0
            self.assertEqual(r_dl_to["lifecycle_status"], "failed")
            self.assertEqual(r_dl_to["error_stage"], "downloading")
            self.assertLess(t_elapsed, 1.5)
        finally:
            tight_srv.server_close()
            tight_app.close()

        # C8: Delete-check enforces rate_limit_per_min (no doubled allowance) AND close() defers DB close while active writer runs
        lim_cfg = KeeperConfig(
            host="127.0.0.1",
            port=0,
            db_path=self.tmp_path / "lim.db",
            fixtures=self.fixtures_cfg,
            box_receipts_folder_id="folder_receipts_1",
            drill_url=self.drill_url,
            gateway_list_url=f"{self.box.base}/v1/gateway/list",
            owner_token=self.owner_token,
            rate_limit_per_min=2,
            box_client_override=BoxGatewayClient(f"{self.box.base}/v1/gateway/list", timeout_seconds=2.0, sleep_fn=lambda _s: None),
        )
        lim_srv, lim_app = create_keeper_server(lim_cfg)
        try:
            self.box.delete_mode = "gateway_403"
            self.assertEqual(lim_app.run_delete_check("ghost_wal_cp")[0], 200)
            self.assertEqual(lim_app.run_delete_check("ghost_wal_cp")[0], 200)
            st_429, hdr_429, body_429 = lim_app.run_delete_check("ghost_wal_cp")
            self.assertEqual(st_429, 429)
            self.assertIn("Retry-After", hdr_429)
            self.assertEqual(body_429["error"], "RATE_LIMITED")

            # Active writer survives short close(drain_timeout=0.05) without closed-DB error
            drain_gate = threading.Event()
            drain_started = threading.Event()
            self.box.download_gate = drain_gate
            self.box.download_started = drain_started
            st_dr, _h, dr_body = lim_app.trigger_anonymous_drill("ghost_wal_cp")
            self.assertEqual(st_dr, 202)
            self.assertTrue(drain_started.wait(timeout=5.0))
            lim_app.close(drain_timeout=0.05)
            # Subsequent requests rejected cleanly while shutting down
            self.assertEqual(lim_app.trigger_anonymous_drill("healthy_backup")[0], 503)
            drain_gate.set()
            for w in list(lim_app._workers):
                w.join(timeout=5.0)
            self.box.download_gate = None
            self.box.download_started = None
            # Reopen read-only to confirm worker committed terminal completed row cleanly
            from row42.ledger import RunsLedger
            ro = RunsLedger(self.tmp_path / "lim.db", read_only=True)
            try:
                row_done = ro.get_run(dr_body["run_id"])
                assert row_done is not None
                self.assertEqual(row_done["lifecycle_status"], "completed")
                self.assertEqual(row_done["verdict"], "STALE_DATA_LOSS")
            finally:
                ro.close()
        finally:
            lim_srv.server_close()
            if not lim_app._ledger_closed:
                lim_app.close()

    def test_p4_exhaustive_3x5x4x4_auth_and_allowlist_matrix(self) -> None:
        # Full 3 actors x 5 endpoints x 4 fixture inputs x 4 gateway modes (240 cases, zero leaks / zero unauthorized writes)
        actors = [
            ("anonymous", {}),
            ("invalid_bearer", {"Authorization": "Bearer wrong-token"}),
            ("owner", {"Authorization": f"Bearer {self.owner_token}"}),
        ]
        endpoints = [
            ("GET", "/"),
            ("GET", "/status.json"),
            ("POST", "/api/drills"),
            ("POST", "/api/delete-check"),
            ("POST", "/api/owner/run"),
        ]
        fixture_inputs = ["ghost_wal_cp", "unknown_fixture", "../etc/passwd", ""]
        gateway_modes = ["gateway_403", "gateway_405", "error_500", "generic_403"]

        self.box.upload_mode = "ok"
        # Use high rate limit isolated keeper for full 240-case matrix
        matrix_db = self.tmp_path / "matrix.db"
        matrix_cfg = KeeperConfig(
            host="127.0.0.1",
            port=0,
            db_path=matrix_db,
            fixtures=self.fixtures_cfg,
            box_receipts_folder_id="folder_receipts_1",
            box_receipts_folder_url="https://app.box.com/s/validshare123456",
            drill_url=self.drill_url,
            gateway_list_url=f"{self.box.base}/v1/gateway/list",
            owner_token=self.owner_token,
            rate_limit_per_min=500,
            box_client_override=BoxGatewayClient(f"{self.box.base}/v1/gateway/list", timeout_seconds=2.0, sleep_fn=lambda _s: None),
        )
        msrv, mapp = create_keeper_server(matrix_cfg)
        threading.Thread(target=msrv.serve_forever, daemon=True).start()
        try:
            mh, mp = msrv.server_address
            checked = 0
            for actor_name, hdrs in actors:
                for method, ep in endpoints:
                    for fid in fixture_inputs:
                        for gmode in gateway_modes:
                            self.box.delete_mode = gmode
                            before_uploads = len(self.box.uploaded_files)
                            st, _rh, data = _http_json(
                                mh, mp, method, ep, body={"fixture_id": fid} if method == "POST" else None, headers=hdrs
                            )
                            checked += 1
                            if method == "GET":
                                self.assertEqual(st, 200)
                                self.assertEqual(len(self.box.uploaded_files), before_uploads)
                            elif ep == "/api/owner/run" and actor_name != "owner":
                                self.assertIn(st, (401, 403))
                                self.assertEqual(len(self.box.uploaded_files), before_uploads)
                            elif fid != "ghost_wal_cp":
                                self.assertEqual(st, 400)
                                self.assertEqual(len(self.box.uploaded_files), before_uploads)
                            elif ep == "/api/delete-check":
                                self.assertEqual(st, 200)
                                expected_del = "PROTECTED" if gmode in ("gateway_403", "gateway_405") else "UNVERIFIED"
                                self.assertEqual(data["status"], expected_del)
                                self.assertEqual(len(self.box.uploaded_files), before_uploads)
                            elif ep == "/api/drills":
                                self.assertEqual(st, 202)
                                self.assertEqual(len(self.box.uploaded_files), before_uploads)
                            elif ep == "/api/owner/run" and actor_name == "owner":
                                self.assertEqual(st, 200)
                                self.assertEqual(data["upload_status"], "uploaded")
                                self.assertEqual(len(self.box.uploaded_files), before_uploads + 1)
            self.assertEqual(checked, 3 * 5 * 4 * 4)
        finally:
            msrv.shutdown()
            msrv.server_close()
            mapp.close()


if __name__ == "__main__":
    unittest.main()
