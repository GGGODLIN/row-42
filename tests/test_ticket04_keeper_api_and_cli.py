"""Acceptance & Finite Exhaustive P4 tests for Ticket 04: Box adapter, keeper HTTP API, and CLIs."""

from __future__ import annotations

import http.client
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
from urllib.parse import urlparse

from row42.box_gateway import BoxGatewayClient, count_env_box_tokens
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
        self.download_500_remaining = 0
        self.download_delay_s = 0.0
        self.uploaded_files: dict[str, tuple[str, bytes]] = {}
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

            def _send(self, status: int, body: bytes, content_type: str = "application/json", extra_headers: dict[str, str] | None = None) -> None:
                self.send_response(status)
                self.send_header("Content-Type", content_type)
                self.send_header("Content-Length", str(len(body)))
                for k, v in (extra_headers or {}).items():
                    self.send_header(k, v)
                self.end_headers()
                self.wfile.write(body)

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
                    if parent.download_delay_s > 0:
                        time.sleep(parent.download_delay_s)
                    with parent._lock:
                        if parent.download_500_remaining > 0:
                            parent.download_500_remaining -= 1
                            self._send(500, b'{"error":"transient_token_refresh"}', extra_headers={"X-Request-Id": "req_dl_500"})
                            return
                    if fid in parent.fixture_bytes:
                        self._send(200, parent.fixture_bytes[fid], content_type="application/octet-stream", extra_headers={"X-Request-Id": "req_dl_1"})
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
                        meta = {"id": fid, "name": f"{fid}.db", "sha1": "abc123", "file_version": {"id": "ver_1"}}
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
                elif mode == "error_500":
                    self._send(500, b'{"error":"upstream internal error"}', extra_headers={"X-Request-Id": "req_del_500"})
                elif mode == "timeout":
                    time.sleep(2.5)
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
                        self._send(429, b'{"error":"rate_limit"}', extra_headers={"Retry-After": "0.01", "X-Request-Id": "req_429"})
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
                    if mode == "conflict_409":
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
        st_root, _h, _body = _http_json(self.khost, self.kport, "GET", "/")
        st_stat, _h2, status_data = _http_json(self.khost, self.kport, "GET", "/status.json")
        self.assertEqual(st_root, 200)
        self.assertEqual(st_stat, 200)
        self.assertEqual(status_data["service_status"], "ok")
        self.assertEqual(len(self.box.calls), 0, "passive GETs must make 0 Box calls")

        # Single-flight coalescing: two concurrent anonymous requests for same fixture return the SAME run_id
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


if __name__ == "__main__":
    unittest.main()
