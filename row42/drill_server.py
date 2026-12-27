"""Isolated no-network drill HTTP service (zero third-party dependencies)."""

from __future__ import annotations

import argparse
import errno
import json
import os
import re
import shutil
import signal
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

SCHEMA_VERSION = 1
MAX_TIMEOUT_SECONDS = 15.0
MAX_ALLOWED_PAYLOAD_BYTES = 2 * 1024 * 1024
RUN_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")
BOX_SECRET_KEY_RE = re.compile(
    r"(?i)box.*(?:token|secret|key|oauth|credential|auth)|(?:token|secret|key|oauth|credential|auth).*box"
)


def _count_env_box_tokens() -> int:
    return sum(
        1 for k, v in os.environ.items() if BOX_SECRET_KEY_RE.search(k) and str(v).strip()
    )


@dataclass(frozen=True)
class DrillServerConfig:
    host: str = "0.0.0.0"
    port: int = 8081
    work_root: Path = Path("/tmp/row42-drill")
    timeout_seconds: float = MAX_TIMEOUT_SECONDS
    max_payload_bytes: int = MAX_ALLOWED_PAYLOAD_BYTES
    egress_probe_host: str = "example.com"
    egress_probe_port: int = 443
    policy_probe_cmd: list[str] | None = None
    worker_cmd_override: list[str] | None = None

    def __post_init__(self) -> None:
        if not (0 < self.timeout_seconds <= MAX_TIMEOUT_SECONDS):
            raise ValueError(f"timeout_seconds must be in (0, {MAX_TIMEOUT_SECONDS}]")
        if not (0 < self.max_payload_bytes <= MAX_ALLOWED_PAYLOAD_BYTES):
            raise ValueError(f"max_payload_bytes must be in (0, {MAX_ALLOWED_PAYLOAD_BYTES}]")


def _inspect_sqlite_file(db_path: Path) -> dict[str, Any]:
    try:
        conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
    except sqlite3.DatabaseError as exc:
        return {
            "integrity_ok": False,
            "integrity_detail": f"open_failed: {exc}",
            "row_count": None,
            "max_id": None,
            "newest_row_date": None,
        }

    try:
        row = conn.execute("PRAGMA integrity_check").fetchone()
        detail = str(row[0]) if row else "empty_integrity_check"
        if detail != "ok":
            return {
                "integrity_ok": False,
                "integrity_detail": detail,
                "row_count": None,
                "max_id": None,
                "newest_row_date": None,
            }
        count, max_id, newest_date = conn.execute(
            "SELECT COUNT(*), MAX(id), MAX(recorded_at) FROM entries"
        ).fetchone()
        return {
            "integrity_ok": True,
            "integrity_detail": "ok",
            "row_count": int(count) if count is not None else 0,
            "max_id": int(max_id) if max_id is not None else None,
            "newest_row_date": str(newest_date) if newest_date is not None else None,
        }
    except sqlite3.DatabaseError as exc:
        return {
            "integrity_ok": False,
            "integrity_detail": str(exc),
            "row_count": None,
            "max_id": None,
            "newest_row_date": None,
        }
    finally:
        conn.close()


def _probe_egress(host: str, port: int) -> tuple[bool, str]:
    try:
        with socket.create_connection((host, port), timeout=2.0):
            return False, "unexpected_outbound_connection_succeeded"
    except ConnectionRefusedError as exc:
        # Receiving TCP RST means traffic reached a host instead of being blocked by deny-all egress.
        return False, f"unexpected_host_reachable_refused: {exc}"
    except (socket.gaierror, PermissionError, TimeoutError) as exc:
        return True, f"{type(exc).__name__}: {exc}"
    except OSError as exc:
        blocked_errnos = {
            errno.EACCES,
            errno.EPERM,
            errno.ENETUNREACH,
            errno.EHOSTUNREACH,
            errno.ENETDOWN,
            errno.EHOSTDOWN,
            errno.ETIMEDOUT,
        }
        if exc.errno in blocked_errnos:
            return True, f"{type(exc).__name__}: {exc}"
        return False, f"unverified_os_error: {type(exc).__name__}: {exc}"


def _probe_policy_immutability(cmd: list[str] | None) -> bool:
    if not cmd:
        return False
    try:
        completed = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            timeout=3.0,
            check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return False
    combined = f"{completed.stdout}\n{completed.stderr}".lower()
    return (
        completed.returncode != 0
        and "403" in combined
        and "network_policy_read_only" in combined
    )


def _run_worker_cli(args: argparse.Namespace) -> int:
    started = time.monotonic()
    db_path = Path(args.db_path)
    sqlite_obs = _inspect_sqlite_file(db_path)
    egress_blocked, egress_error = _probe_egress(args.egress_host, args.egress_port)
    policy_cmd = json.loads(args.policy_probe_json) if args.policy_probe_json else None
    policy_immutable = _probe_policy_immutability(policy_cmd)
    duration_ms = max(1, int((time.monotonic() - started) * 1000))

    result = {
        "schema_version": SCHEMA_VERSION,
        "run_id": args.run_id,
        "integrity_ok": sqlite_obs["integrity_ok"],
        "integrity_detail": sqlite_obs["integrity_detail"],
        "row_count": sqlite_obs["row_count"],
        "max_id": sqlite_obs["max_id"],
        "newest_row_date": sqlite_obs["newest_row_date"],
        "egress_blocked": egress_blocked,
        "egress_probe_error": egress_error,
        "policy_immutable_403": policy_immutable,
        "drill_env_token_count": _count_env_box_tokens(),
        "duration_ms": duration_ms,
    }
    sys.stdout.write(json.dumps(result))
    sys.stdout.flush()
    return 0


def _terminate_process_group(proc: subprocess.Popen[bytes]) -> None:
    try:
        os.killpg(proc.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    try:
        proc.wait(timeout=5.0)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=2.0)
    finally:
        if proc.stdout is not None:
            proc.stdout.close()
        if proc.stderr is not None:
            proc.stderr.close()


def _execute_isolated_drill(
    config: DrillServerConfig,
    run_id: str,
    payload: bytes,
) -> tuple[int, dict[str, Any]]:
    work_root = Path(config.work_root).resolve()
    work_root.mkdir(parents=True, exist_ok=True)
    if not RUN_ID_RE.fullmatch(run_id):
        return 400, {"error": "INVALID_RUN_ID", "run_id": run_id}

    # Allocate a unique per-request directory atomically so concurrent calls with the same run_id never collide.
    run_dir = Path(tempfile.mkdtemp(prefix=f"{run_id}-", dir=str(work_root))).resolve()
    if run_dir.parent != work_root:
        shutil.rmtree(run_dir, ignore_errors=True)
        return 400, {"error": "INVALID_RUN_ID", "run_id": run_id}

    proc: subprocess.Popen[bytes] | None = None
    try:
        db_path = run_dir / "backup.db"
        db_path.write_bytes(payload)

        if config.worker_cmd_override is not None:
            cmd = list(config.worker_cmd_override)
        else:
            cmd = [
                sys.executable,
                "-m",
                "row42.drill_server",
                "--inspect-worker",
                f"--run-id={run_id}",
                f"--db-path={db_path}",
                f"--egress-host={config.egress_probe_host}",
                f"--egress-port={config.egress_probe_port}",
            ]
            if config.policy_probe_cmd is not None:
                cmd.append(f"--policy-probe-json={json.dumps(config.policy_probe_cmd)}")

        env = os.environ.copy()
        repo_root = str(Path(__file__).resolve().parents[1])
        existing_pythonpath = env.get("PYTHONPATH", "")
        env["PYTHONPATH"] = (
            f"{repo_root}{os.pathsep}{existing_pythonpath}"
            if existing_pythonpath
            else repo_root
        )

        # Launch worker in its own process group so timeouts reap child + grandchild processes atomically.
        proc = subprocess.Popen(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            start_new_session=True,
            env=env,
        )
        try:
            stdout_bytes, stderr_bytes = proc.communicate(timeout=config.timeout_seconds)
        except subprocess.TimeoutExpired:
            return 504, {
                "error": "DRILL_TIMEOUT",
                "run_id": run_id,
                "timeout_seconds": config.timeout_seconds,
            }

        if proc.returncode != 0:
            return 500, {
                "error": "DRILL_WORKER_FAILED",
                "run_id": run_id,
                "returncode": proc.returncode,
                "detail": stderr_bytes.decode("utf-8", errors="replace").strip()[:300],
            }

        try:
            observations = json.loads(stdout_bytes.decode("utf-8"))
        except json.JSONDecodeError:
            return 500, {"error": "DRILL_INVALID_OUTPUT", "run_id": run_id}

        return 200, observations
    finally:
        if proc is not None:
            # Always reap the entire process group even if the leader exited while a grandchild lingered.
            _terminate_process_group(proc)
        shutil.rmtree(run_dir, ignore_errors=True)


def create_drill_server(config: DrillServerConfig) -> ThreadingHTTPServer:
    """Create a configured ThreadingHTTPServer for the isolated drill Sprite."""

    class DrillHandler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: object) -> None:  # noqa: A002
            return

        def _send_json(self, status: int, body: dict[str, Any]) -> None:
            encoded = json.dumps(body).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(encoded)))
            self.end_headers()
            self.wfile.write(encoded)

        def do_GET(self) -> None:  # noqa: N802
            parsed = urlparse(self.path)
            if parsed.path == "/health":
                self._send_json(
                    200,
                    {
                        "status": "ok",
                        "service": "drill-api",
                        "schema_version": SCHEMA_VERSION,
                    },
                )
                return
            self._send_json(404, {"error": "NOT_FOUND"})

        def do_POST(self) -> None:  # noqa: N802
            parsed = urlparse(self.path)
            if parsed.path != "/drill":
                self._send_json(404, {"error": "NOT_FOUND"})
                return

            run_id = (self.headers.get("X-Row42-Run-Id") or "").strip()
            if not RUN_ID_RE.fullmatch(run_id):
                self._send_json(400, {"error": "INVALID_RUN_ID"})
                return

            raw_len = self.headers.get("Content-Length")
            try:
                content_length = int(raw_len) if raw_len is not None else 0
            except ValueError:
                self._send_json(400, {"error": "INVALID_CONTENT_LENGTH"})
                return

            if content_length <= 0:
                self._send_json(400, {"error": "EMPTY_PAYLOAD", "run_id": run_id})
                return

            if content_length > config.max_payload_bytes:
                # Drain bounded excess body so HTTP clients receive 413 cleanly instead of TCP RST.
                remaining = min(content_length, config.max_payload_bytes + 4 * 1024 * 1024)
                while remaining > 0:
                    chunk = self.rfile.read(min(remaining, 65536))
                    if not chunk:
                        break
                    remaining -= len(chunk)
                self.close_connection = True
                self._send_json(
                    413,
                    {
                        "error": "PAYLOAD_TOO_LARGE",
                        "run_id": run_id,
                        "max_payload_bytes": config.max_payload_bytes,
                    },
                )
                return

            payload = self.rfile.read(content_length)
            if not payload:
                self._send_json(400, {"error": "EMPTY_PAYLOAD", "run_id": run_id})
                return

            status, body = _execute_isolated_drill(config, run_id, payload)
            self._send_json(status, body)

    server = ThreadingHTTPServer((config.host, config.port), DrillHandler)
    return server


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Row 42 isolated drill HTTP server")
    parser.add_argument("--inspect-worker", action="store_true")
    parser.add_argument("--run-id", default="")
    parser.add_argument("--db-path", default="")
    parser.add_argument("--egress-host", default=os.environ.get("ROW42_EGRESS_PROBE_HOST", "example.com"))
    parser.add_argument("--egress-port", type=int, default=int(os.environ.get("ROW42_EGRESS_PROBE_PORT", "443")))
    parser.add_argument("--policy-probe-json", default="")
    parser.add_argument("--host", default=os.environ.get("ROW42_DRILL_HOST", "0.0.0.0"))
    parser.add_argument("--port", type=int, default=int(os.environ.get("ROW42_DRILL_PORT", "8081")))
    parser.add_argument("--work-root", default=os.environ.get("ROW42_DRILL_WORK_ROOT", "/tmp/row42-drill"))
    parser.add_argument("--timeout", type=float, default=float(os.environ.get("ROW42_DRILL_TIMEOUT", "15.0")))
    args = parser.parse_args(argv)

    if args.inspect_worker:
        return _run_worker_cli(args)

    policy_cmd = (
        ["sprite-env", "policy", "network", "delete"]
        if shutil.which("sprite-env")
        else None
    )
    cfg = DrillServerConfig(
        host=args.host,
        port=args.port,
        work_root=Path(args.work_root),
        timeout_seconds=args.timeout,
        egress_probe_host=args.egress_host,
        egress_probe_port=args.egress_port,
        policy_probe_cmd=policy_cmd,
    )
    server = create_drill_server(cfg)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
