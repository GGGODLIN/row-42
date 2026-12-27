"""Stepwise keeper -> drill HTTP client with DNS/TCP/health/drill diagnostics."""

from __future__ import annotations

import http.client
import json
import socket
import time
from dataclasses import dataclass
from typing import Any
from urllib.parse import urlparse

from row42.drill_contract import DrillContractError, DrillObservations, parse_drill_response


@dataclass(frozen=True)
class DrillCallResult:
    observations: DrillObservations
    reachability: dict[str, Any]
    duration_ms: int


class DrillCallError(RuntimeError):
    def __init__(self, stage: str, detail: str, reachability: dict[str, Any]) -> None:
        super().__init__(f"{stage}: {detail}")
        self.stage = stage
        self.detail = detail
        self.reachability = reachability


class DrillClient:
    """Measures DNS, TCP, /health, and /drill sequentially with shared run_id."""

    def __init__(self, drill_url: str, *, timeout_seconds: float = 25.0) -> None:
        parsed = urlparse(drill_url)
        if parsed.scheme not in ("http", "https") or not parsed.hostname:
            raise ValueError(f"invalid drill_url: {drill_url!r}")
        self._scheme = parsed.scheme
        self._host = parsed.hostname
        self._port = parsed.port or (443 if parsed.scheme == "https" else 80)
        self._base_path = parsed.path.rstrip("/")
        self._timeout_seconds = timeout_seconds

    def _open_conn(self, timeout: float) -> http.client.HTTPConnection:
        if self._scheme == "https":
            return http.client.HTTPSConnection(self._host, self._port, timeout=timeout)
        return http.client.HTTPConnection(self._host, self._port, timeout=timeout)

    def execute_drill(self, run_id: str, payload: bytes) -> DrillCallResult:
        reachability: dict[str, Any] = {
            "dns_ok": False,
            "tcp_ok": False,
            "health_ok": False,
            "connect_ms": None,
        }
        started = time.monotonic()

        # 1. DNS probe
        try:
            socket.getaddrinfo(self._host, self._port, type=socket.SOCK_STREAM)
            reachability["dns_ok"] = True
        except OSError as exc:
            raise DrillCallError("dns", f"{type(exc).__name__}: {exc}", reachability) from exc

        # 2. TCP connect probe
        tcp_started = time.monotonic()
        try:
            with socket.create_connection(
                (self._host, self._port), timeout=min(10.0, self._timeout_seconds)
            ):
                reachability["tcp_ok"] = True
                reachability["connect_ms"] = max(0, int((time.monotonic() - tcp_started) * 1000))
        except OSError as exc:
            raise DrillCallError("tcp", f"{type(exc).__name__}: {exc}", reachability) from exc

        # 3. Read-only /health probe (allow up to 20s so a suspended drill Sprite finishes cold wake)
        conn = self._open_conn(timeout=min(20.0, self._timeout_seconds))
        try:
            conn.request("GET", f"{self._base_path}/health", headers={"X-Row42-Run-Id": run_id})
            resp = conn.getresponse()
            raw_health = resp.read(16384)
            if resp.status != 200:
                raise DrillCallError("health", f"http_{resp.status}", reachability)
            health_doc = json.loads(raw_health.decode("utf-8"))
            if not isinstance(health_doc, dict) or health_doc.get("status") != "ok":
                raise DrillCallError("health", "unhealthy_payload", reachability)
            reachability["health_ok"] = True
        except DrillCallError:
            raise
        except (OSError, http.client.HTTPException, UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise DrillCallError("health", f"{type(exc).__name__}: {exc}", reachability) from exc
        finally:
            conn.close()

        # 4. POST /drill with shared run_id
        conn = self._open_conn(timeout=self._timeout_seconds)
        try:
            conn.request(
                "POST",
                f"{self._base_path}/drill",
                body=payload,
                headers={
                    "Content-Type": "application/octet-stream",
                    "X-Row42-Run-Id": run_id,
                },
            )
            resp = conn.getresponse()
            raw_body = resp.read(65537)
            status = int(resp.status)
        except (OSError, http.client.HTTPException) as exc:
            raise DrillCallError("drill_http", f"{type(exc).__name__}: {exc}", reachability) from exc
        finally:
            conn.close()

        if status != 200:
            raise DrillCallError("drill_http", f"http_{status}", reachability)

        try:
            observations = parse_drill_response(raw_body, expected_run_id=run_id)
        except DrillContractError as exc:
            raise DrillCallError("drill_contract", str(exc), reachability) from exc

        duration_ms = max(1, int((time.monotonic() - started) * 1000))
        return DrillCallResult(
            observations=observations,
            reachability=reachability,
            duration_ms=duration_ms,
        )
