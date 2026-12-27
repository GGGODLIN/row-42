"""Stepwise keeper -> drill HTTP client with DNS/TCP/health/drill diagnostics."""

from __future__ import annotations

import http.client
import json
import socket
import time
from collections.abc import Callable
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

    def _remaining_timeout(
        self,
        cap: float,
        deadline: float | None,
        stage: str,
        reachability: dict[str, Any],
    ) -> float:
        if deadline is None:
            return cap
        remaining = deadline - time.monotonic()
        if remaining <= 0.05:
            raise DrillCallError(stage, "run_deadline_exceeded", reachability)
        return min(cap, remaining)

    def execute_drill(
        self,
        run_id: str,
        payload: bytes,
        *,
        deadline: float | None = None,
        on_health_ok: Callable[[dict[str, Any]], None] | None = None,
    ) -> DrillCallResult:
        reachability: dict[str, Any] = {
            "dns_ok": False,
            "tcp_ok": False,
            "health_ok": False,
            "connect_ms": None,
            "dns_ms": None,
            "health_ms": None,
            "health_http_status": None,
            "drill_ms": None,
            "drill_http_status": None,
        }
        started = time.monotonic()

        # 1. DNS probe
        self._remaining_timeout(self._timeout_seconds, deadline, "dns", reachability)
        dns_started = time.monotonic()
        try:
            socket.getaddrinfo(self._host, self._port, type=socket.SOCK_STREAM)
            reachability["dns_ok"] = True
            reachability["dns_ms"] = max(0, int((time.monotonic() - dns_started) * 1000))
        except OSError as exc:
            reachability["dns_ms"] = max(0, int((time.monotonic() - dns_started) * 1000))
            raise DrillCallError("dns", f"{type(exc).__name__}: {exc}", reachability) from exc

        # 2. TCP connect probe
        tcp_timeout = self._remaining_timeout(
            min(10.0, self._timeout_seconds), deadline, "tcp", reachability
        )
        tcp_started = time.monotonic()
        try:
            with socket.create_connection((self._host, self._port), timeout=tcp_timeout):
                reachability["tcp_ok"] = True
                reachability["connect_ms"] = max(0, int((time.monotonic() - tcp_started) * 1000))
        except OSError as exc:
            reachability["connect_ms"] = max(0, int((time.monotonic() - tcp_started) * 1000))
            raise DrillCallError("tcp", f"{type(exc).__name__}: {exc}", reachability) from exc

        # 3. Read-only /health probe (allow up to 20s within remaining run budget for cold wake)
        health_timeout = self._remaining_timeout(
            min(20.0, self._timeout_seconds), deadline, "health", reachability
        )
        health_started = time.monotonic()
        conn = self._open_conn(timeout=health_timeout)
        try:
            conn.request("GET", f"{self._base_path}/health", headers={"X-Row42-Run-Id": run_id})
            resp = conn.getresponse()
            reachability["health_http_status"] = int(resp.status)
            raw_health = resp.read(16384)
            reachability["health_ms"] = max(0, int((time.monotonic() - health_started) * 1000))
            if resp.status != 200:
                raise DrillCallError("health", f"http_{resp.status}", reachability)
            health_doc = json.loads(raw_health.decode("utf-8"))
            if not isinstance(health_doc, dict) or health_doc.get("status") != "ok":
                raise DrillCallError("health", "unhealthy_payload", reachability)
            reachability["health_ok"] = True
            if on_health_ok is not None:
                on_health_ok(dict(reachability))
        except DrillCallError:
            raise
        except (OSError, http.client.HTTPException, UnicodeDecodeError, json.JSONDecodeError) as exc:
            reachability["health_ms"] = max(0, int((time.monotonic() - health_started) * 1000))
            raise DrillCallError("health", f"{type(exc).__name__}: {exc}", reachability) from exc
        finally:
            conn.close()

        # 4. POST /drill with shared run_id bounded by remaining run budget
        drill_timeout = self._remaining_timeout(
            self._timeout_seconds, deadline, "drill_http", reachability
        )
        drill_started = time.monotonic()
        conn = self._open_conn(timeout=drill_timeout)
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
            status = int(resp.status)
            reachability["drill_http_status"] = status
            raw_body = resp.read(65537)
            reachability["drill_ms"] = max(0, int((time.monotonic() - drill_started) * 1000))
        except (OSError, http.client.HTTPException) as exc:
            reachability["drill_ms"] = max(0, int((time.monotonic() - drill_started) * 1000))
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
