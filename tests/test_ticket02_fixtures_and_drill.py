"""Acceptance tests for Ticket 02: SQLite WAL fixtures and isolated no-net drill service."""

from __future__ import annotations

import ast
import contextlib
import http.client
import json
import os
import sqlite3
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path

from row42.drill_server import (
    DrillServerConfig,
    _probe_egress,
    _probe_policy_immutability,
    create_drill_server,
)
from row42.fixtures import generate_fixtures


def _http_request(
    host: str,
    port: int,
    method: str,
    path: str,
    body: bytes | None = None,
    headers: dict[str, str] | None = None,
) -> tuple[int, dict[str, object]]:
    conn = http.client.HTTPConnection(host, port, timeout=10)
    try:
        conn.request(method, path, body=body, headers=headers or {})
        resp = conn.getresponse()
        raw = resp.read()
        return resp.status, json.loads(raw.decode("utf-8"))
    finally:
        conn.close()


class Ticket02FixturesAndDrillTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.tmp_path = Path(self.tmp.name)
        self.work_root = self.tmp_path / "drill-work"
        self.work_root.mkdir()

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_ac1_fixture_generator_reproduces_wal_silent_loss_and_manifest(self) -> None:
        out_dir = self.tmp_path / "fixtures"
        manifest = generate_fixtures(out_dir)

        healthy_path = out_dir / "healthy_backup.db"
        ghost_path = out_dir / "ghost_wal_cp.db"
        corrupt_path = out_dir / "corrupt_truncated.db"

        self.assertTrue(healthy_path.is_file())
        self.assertTrue(ghost_path.is_file())
        self.assertTrue(corrupt_path.is_file())
        self.assertTrue((out_dir / "manifest.json").is_file())

        # Both healthy and ghost_wal_cp have identical file size (8192B) and integrity_check=ok
        self.assertEqual(healthy_path.stat().st_size, 8192)
        self.assertEqual(ghost_path.stat().st_size, 8192)

        with contextlib.closing(sqlite3.connect(healthy_path)) as conn:
            self.assertEqual(conn.execute("PRAGMA integrity_check").fetchone()[0], "ok")
            count, max_id, max_date = conn.execute(
                "SELECT COUNT(*), MAX(id), MAX(recorded_at) FROM entries"
            ).fetchone()
            self.assertEqual((count, max_id, max_date), (42, 42, "2026-12-26"))

        with contextlib.closing(sqlite3.connect(ghost_path)) as conn:
            self.assertEqual(conn.execute("PRAGMA integrity_check").fetchone()[0], "ok")
            count, max_id, max_date = conn.execute(
                "SELECT COUNT(*), MAX(id), MAX(recorded_at) FROM entries"
            ).fetchone()
            self.assertEqual((count, max_id, max_date), (41, 41, "2026-09-28"))

        # Corrupt fixture fails integrity_check or open
        corrupt_failed = False
        try:
            with contextlib.closing(sqlite3.connect(corrupt_path)) as conn:
                res = conn.execute("PRAGMA integrity_check").fetchone()[0]
                if res != "ok":
                    corrupt_failed = True
        except sqlite3.DatabaseError:
            corrupt_failed = True
        self.assertTrue(corrupt_failed, "corrupt_truncated.db must fail SQLite integrity check")

        # Single canonical manifest defines freshness expectations
        self.assertEqual(manifest["schema_version"], 1)
        self.assertEqual(set(manifest["fixtures"].keys()), {
            "healthy_backup",
            "ghost_wal_cp",
            "corrupt_truncated",
        })
        for key in ("healthy_backup", "ghost_wal_cp", "corrupt_truncated"):
            ref = manifest["fixtures"][key]["freshness_reference"]
            self.assertEqual(ref["expected_row_count"], 42)
            self.assertEqual(ref["expected_max_id"], 42)
            self.assertEqual(ref["expected_newest_date"], "2026-12-26")

    def test_ac2_drill_health_and_raw_observations_without_verdict(self) -> None:
        fixtures_dir = self.tmp_path / "fixtures"
        generate_fixtures(fixtures_dir)

        cfg = DrillServerConfig(
            host="127.0.0.1",
            port=0,
            work_root=self.work_root,
            timeout_seconds=10.0,
            egress_probe_host="nonexistent.row42.invalid",
            egress_probe_port=443,
            policy_probe_cmd=None,
        )
        server = create_drill_server(cfg)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            host, port = server.server_address
            status, health = _http_request(host, port, "GET", "/health")
            self.assertEqual(status, 200)
            self.assertEqual(health["status"], "ok")
            self.assertEqual(health["service"], "drill-api")
            self.assertEqual(health["schema_version"], 1)

            # Inspect ghost_wal_cp
            ghost_bytes = (fixtures_dir / "ghost_wal_cp.db").read_bytes()
            status, obs = _http_request(
                host,
                port,
                "POST",
                "/drill",
                body=ghost_bytes,
                headers={"X-Row42-Run-Id": "run_ghost_001"},
            )
            self.assertEqual(status, 200)
            self.assertEqual(obs["schema_version"], 1)
            self.assertEqual(obs["run_id"], "run_ghost_001")
            self.assertTrue(obs["integrity_ok"])
            self.assertEqual(obs["integrity_detail"], "ok")
            self.assertEqual(obs["row_count"], 41)
            self.assertEqual(obs["max_id"], 41)
            self.assertEqual(obs["newest_row_date"], "2026-09-28")
            self.assertTrue(obs["egress_blocked"])
            self.assertIsInstance(obs["egress_probe_error"], str)
            self.assertTrue(len(obs["egress_probe_error"]) > 0)
            self.assertIsInstance(obs["policy_immutable_403"], bool)
            self.assertIsInstance(obs["duration_ms"], int)
            self.assertNotIn("verdict", obs)

            # Inspect healthy_backup
            healthy_bytes = (fixtures_dir / "healthy_backup.db").read_bytes()
            status, obs_ok = _http_request(
                host,
                port,
                "POST",
                "/drill",
                body=healthy_bytes,
                headers={"X-Row42-Run-Id": "run_healthy_001"},
            )
            self.assertEqual(status, 200)
            self.assertTrue(obs_ok["integrity_ok"])
            self.assertEqual(obs_ok["row_count"], 42)
            self.assertEqual(obs_ok["max_id"], 42)
            self.assertEqual(obs_ok["newest_row_date"], "2026-12-26")

            # Inspect corrupt_truncated
            corrupt_bytes = (fixtures_dir / "corrupt_truncated.db").read_bytes()
            status, obs_bad = _http_request(
                host,
                port,
                "POST",
                "/drill",
                body=corrupt_bytes,
                headers={"X-Row42-Run-Id": "run_corrupt_001"},
            )
            self.assertEqual(status, 200)
            self.assertFalse(obs_bad["integrity_ok"])
            self.assertIsNone(obs_bad["row_count"])
            self.assertIsNone(obs_bad["max_id"])
            self.assertIsNone(obs_bad["newest_row_date"])

            # Temp directories cleaned up after every run
            self.assertEqual(list(self.work_root.iterdir()), [])

            # Leading-dash run_id must be passed safely as --run-id=<val> (PY-15)
            status, obs_dash = _http_request(
                host,
                port,
                "POST",
                "/drill",
                body=healthy_bytes,
                headers={"X-Row42-Run-Id": "-trial"},
            )
            self.assertEqual(status, 200)
            self.assertEqual(obs_dash["run_id"], "-trial")
            self.assertEqual(obs_dash["row_count"], 42)
        finally:
            server.shutdown()
            server.server_close()

    def test_concurrent_same_run_id_isolated_and_connection_refused_not_egress_blocked(self) -> None:
        fixtures_dir = self.tmp_path / "fixtures"
        generate_fixtures(fixtures_dir)
        healthy_bytes = (fixtures_dir / "healthy_backup.db").read_bytes()
        ghost_bytes = (fixtures_dir / "ghost_wal_cp.db").read_bytes()

        # PY-04: Concurrent requests carrying identical run_id must never delete or corrupt each other's work dir.
        cfg = DrillServerConfig(
            host="127.0.0.1",
            port=0,
            work_root=self.work_root,
            timeout_seconds=10.0,
            egress_probe_host="nonexistent.row42.invalid",
            egress_probe_port=443,
            policy_probe_cmd=None,
        )
        server = create_drill_server(cfg)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            host, port = server.server_address
            results: dict[str, tuple[int, dict[str, object]]] = {}
            barrier = threading.Barrier(2)

            def _call(name: str, payload: bytes) -> None:
                barrier.wait()
                results[name] = _http_request(
                    host,
                    port,
                    "POST",
                    "/drill",
                    body=payload,
                    headers={"X-Row42-Run-Id": "shared_run_id_01"},
                )

            t1 = threading.Thread(target=_call, args=("healthy", healthy_bytes))
            t2 = threading.Thread(target=_call, args=("ghost", ghost_bytes))
            t1.start()
            t2.start()
            t1.join()
            t2.join()

            self.assertEqual(results["healthy"][0], 200, results["healthy"])
            self.assertEqual(results["ghost"][0], 200, results["ghost"])
            self.assertEqual(results["healthy"][1]["row_count"], 42)
            self.assertEqual(results["ghost"][1]["row_count"], 41)
            self.assertEqual(list(self.work_root.iterdir()), [])
        finally:
            server.shutdown()
            server.server_close()

        # PY-07: TCP RST (ConnectionRefusedError) means host was reachable and must NOT report egress_blocked=True.
        import socket as _socket

        with _socket.socket(_socket.AF_INET, _socket.SOCK_STREAM) as probe_sock:
            probe_sock.bind(("127.0.0.1", 0))
            unused_port = probe_sock.getsockname()[1]
        blocked, detail = _probe_egress("127.0.0.1", unused_port)
        self.assertFalse(blocked, f"ConnectionRefusedError must not report egress_blocked=True: {detail}")
        self.assertIn("refused", detail.lower())

        # S3: _probe_policy_immutability requires BOTH 403 and network_policy_read_only
        self.assertFalse(
            _probe_policy_immutability([sys.executable, "-c", "import sys; print('403 forbidden'); sys.exit(1)"])
        )
        self.assertFalse(
            _probe_policy_immutability([sys.executable, "-c", "import sys; print('network_policy_read_only'); sys.exit(1)"])
        )
        self.assertTrue(
            _probe_policy_immutability([sys.executable, "-c", "import sys; print('403 network_policy_read_only'); sys.exit(1)"])
        )

    def test_ac3_rejects_empty_bad_run_id_traversal_and_oversized_payload(self) -> None:
        cfg = DrillServerConfig(
            host="127.0.0.1",
            port=0,
            work_root=self.work_root,
            max_payload_bytes=2 * 1024 * 1024,
        )
        server = create_drill_server(cfg)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            host, port = server.server_address

            # Missing run_id
            status, body = _http_request(host, port, "POST", "/drill", body=b"abc")
            self.assertEqual(status, 400)
            self.assertEqual(body["error"], "INVALID_RUN_ID")

            # Path traversal run_id
            status, body = _http_request(
                host, port, "POST", "/drill", body=b"abc", headers={"X-Row42-Run-Id": "../escape"}
            )
            self.assertEqual(status, 400)
            self.assertEqual(body["error"], "INVALID_RUN_ID")
            self.assertFalse((self.tmp_path / "escape").exists())

            # Empty body
            status, body = _http_request(
                host, port, "POST", "/drill", body=b"", headers={"X-Row42-Run-Id": "run_empty_01"}
            )
            self.assertEqual(status, 400)
            self.assertEqual(body["error"], "EMPTY_PAYLOAD")

            # Oversized body (> 2 MiB)
            big = b"0" * (2 * 1024 * 1024 + 1)
            status, body = _http_request(
                host, port, "POST", "/drill", body=big, headers={"X-Row42-Run-Id": "run_big_01"}
            )
            self.assertEqual(status, 413)
            self.assertEqual(body["error"], "PAYLOAD_TOO_LARGE")
            self.assertEqual(list(self.work_root.iterdir()), [])
        finally:
            server.shutdown()
            server.server_close()

    def test_ac4_timeout_kills_entire_child_process_group_and_cleans_tempdir(self) -> None:
        pid_file = self.tmp_path / "grandchild.pid"
        # Custom test worker script that spawns a grandchild sleeping 30s and sleeps 30s itself
        sleeper = self.tmp_path / "slow_worker.py"
        sleeper.write_text(
            "import subprocess, sys, time\n"
            f"p = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(30)'])\n"
            f"open({str(pid_file)!r}, 'w').write(str(p.pid))\n"
            "time.sleep(30)\n",
            encoding="utf-8",
        )
        cfg = DrillServerConfig(
            host="127.0.0.1",
            port=0,
            work_root=self.work_root,
            timeout_seconds=0.4,
            worker_cmd_override=[sys.executable, str(sleeper)],
        )
        server = create_drill_server(cfg)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            host, port = server.server_address
            status, body = _http_request(
                host,
                port,
                "POST",
                "/drill",
                body=b"SQLite format 3\x00",
                headers={"X-Row42-Run-Id": "run_timeout_01"},
            )
            self.assertEqual(status, 504)
            self.assertEqual(body["error"], "DRILL_TIMEOUT")
            self.assertEqual(body["run_id"], "run_timeout_01")

            # Workspace must be removed after child process group exits
            self.assertEqual(list(self.work_root.iterdir()), [])

            # Grandchild PID must be dead (not leaked as an orphan)
            self.assertTrue(pid_file.is_file(), "test worker must have spawned grandchild")
            grandchild_pid = int(pid_file.read_text(encoding="utf-8").strip())
            # Give kernel a brief moment to reap killed grandchild
            dead = False
            for _ in range(20):
                try:
                    os.kill(grandchild_pid, 0)
                    time.sleep(0.05)
                except ProcessLookupError:
                    dead = True
                    break
            self.assertTrue(dead, f"grandchild PID {grandchild_pid} survived timeout kill")
        finally:
            server.shutdown()
            server.server_close()

    def test_ac5_stdlib_only_imports(self) -> None:
        repo_root = Path(__file__).resolve().parents[1]
        for rel in ("row42/fixtures.py", "row42/drill_server.py"):
            source = (repo_root / rel).read_text(encoding="utf-8")
            tree = ast.parse(source)
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    for alias in node.names:
                        top = alias.name.split(".")[0]
                        self.assertIn(
                            top,
                            sys.stdlib_module_names | {"row42"},
                            f"non-stdlib import {top!r} in {rel}",
                        )
                elif isinstance(node, ast.ImportFrom) and node.module:
                    top = node.module.split(".")[0]
                    self.assertIn(
                        top,
                        sys.stdlib_module_names | {"row42"},
                        f"non-stdlib import {top!r} in {rel}",
                    )


if __name__ == "__main__":
    unittest.main()
