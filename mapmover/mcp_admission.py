"""Early, process-local admission control for the public MCP surface.

This middleware deliberately runs before authentication, anonymous-session
creation, JSON parsing, and MCP tool dispatch.  Caller-scoped limits remain
useful for fairness, but they cannot protect a shared runtime from a retry
storm spread across identities or facade paths.  These limits protect the
process itself and therefore have no trusted-token bypass.
"""

from __future__ import annotations

import asyncio
import math
import json
import os
import re
import threading
import time
from collections import deque
from dataclasses import dataclass
from typing import Callable, Deque

from contracts.mcp_retry import retry_advice, wait_message
from mapmover.runtime_config import env_int
from mapmover.mcp_hourly import hourly, METHODS
from mapmover.mcp_fairness import FairQueue, classify
from starlette.requests import Request
from mapmover.security import SlidingWindowRateLimiter, get_client_ip, is_loopback_host, local_install_runtime


def _env_truthy(name: str, default: bool = False) -> bool:
    raw = str(os.getenv(name, "") or "").strip().lower()
    if not raw:
        return default
    return raw in {"1", "true", "yes", "on"}


def _public_mode() -> str:
    value = str(os.getenv("MCP_PUBLIC_MODE", "open") or "open").strip().lower()
    return value if value in {"open", "discovery_only", "disabled"} else "open"


def _is_mcp_path(path: str) -> bool:
    return path == "/mcp" or path.startswith("/mcp/")


def _is_loopback_scope(scope: dict) -> bool:
    client = scope.get("client") or ("", 0)
    host = str(client[0] or "").strip().lower()
    return host == "testclient" or is_loopback_host(host)


@dataclass(frozen=True)
class AdmissionDecision:
    allowed: bool
    status_code: int = 200
    error_code: str | None = None
    message: str | None = None
    retry_after: int = 0
    limit: int | None = None
    active: int | None = None


class MCPAdmissionController:
    """Atomic global rate and concurrency accounting for one app process."""

    def __init__(
        self,
        *,
        burst_limit: int,
        burst_window_seconds: int,
        minute_limit: int,
        max_concurrency: int,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.burst_limit = max(1, int(burst_limit))
        self.burst_window_seconds = max(1, int(burst_window_seconds))
        self.minute_limit = max(1, int(minute_limit))
        self.max_concurrency = max(1, int(max_concurrency))
        self._clock = clock
        self._burst_events: Deque[float] = deque()
        self._minute_events: Deque[float] = deque()
        self._active = 0
        self.max_waiters = max(1, min(self.max_concurrency, 8))
        self._waiters = 0
        self._lock = threading.Lock()

    @staticmethod
    def _prune(events: Deque[float], cutoff: float) -> None:
        while events and events[0] <= cutoff:
            events.popleft()

    @staticmethod
    def _retry_after(events: Deque[float], window_seconds: int, now: float) -> int:
        if not events:
            return 1
        return max(1, math.ceil(events[0] + window_seconds - now))

    def try_enter(self, *, count_rate: bool = True) -> AdmissionDecision:
        now = self._clock()
        with self._lock:
            self._prune(self._burst_events, now - self.burst_window_seconds)
            self._prune(self._minute_events, now - 60)

            if count_rate:
                burst_wait = (self._retry_after(self._burst_events, self.burst_window_seconds, now)
                              if len(self._burst_events) >= self.burst_limit else 0)
                minute_wait = (self._retry_after(self._minute_events, 60, now)
                               if len(self._minute_events) >= self.minute_limit else 0)
                if burst_wait or minute_wait:
                    # A retry must clear both sliding windows, even when they fill together.
                    burst = burst_wait >= minute_wait
                    delay = max(burst_wait, minute_wait)
                    return AdmissionDecision(
                        allowed=False, status_code=429,
                        error_code="mcp_global_burst_limit" if burst else "mcp_global_minute_limit",
                        message=(f"The shared MCP request limit has been reached. {wait_message(delay)} "
                                 "Send requests one at a time."),
                        retry_after=delay,
                        limit=self.burst_limit if burst else self.minute_limit,
                    )
            if self._active >= self.max_concurrency:
                return AdmissionDecision(
                    allowed=False,
                    status_code=503,
                    error_code="mcp_capacity_exceeded",
                    message="The MCP service is at capacity. Retry shortly with exponential backoff.",
                    retry_after=2,
                    limit=self.max_concurrency,
                    active=self._active,
                )

            if count_rate:
                self._burst_events.append(now)
                self._minute_events.append(now)
            self._active += 1
            return AdmissionDecision(allowed=True, active=self._active)

    def leave(self) -> None:
        with self._lock:
            self._active = max(0, self._active - 1)

    def try_join_waiters(self) -> bool:
        """Reserve one of the small number of slots allowed to wait for capacity."""
        with self._lock:
            if self._waiters >= self.max_waiters:
                return False
            self._waiters += 1
            return True

    def leave_waiters(self) -> None:
        with self._lock:
            self._waiters = max(0, self._waiters - 1)

    @property
    def active(self) -> int:
        with self._lock:
            return self._active


def controller_from_env() -> MCPAdmissionController:
    return MCPAdmissionController(
        burst_limit=env_int("MCP_ADMISSION_BURST_REQUESTS", 120),
        burst_window_seconds=env_int("MCP_ADMISSION_BURST_WINDOW_SECONDS", 10),
        minute_limit=env_int("MCP_ADMISSION_REQUESTS_PER_MINUTE", 300),
        max_concurrency=env_int("MCP_ADMISSION_MAX_CONCURRENCY", 8),
    )


class MCPAdmissionMiddleware:
    """Pure ASGI middleware so rejected floods never enter FastAPI middleware."""

    def __init__(
        self,
        app,
        controller: MCPAdmissionController | None = None,
        *,
        log_rejections: bool = True,
    ) -> None:
        self.app = app
        self.controller = controller or controller_from_env()
        self.fair = FairQueue(self.controller, self._fair_rejection)
        self.readers = threading.BoundedSemaphore(env_int("MCP_MAX_BODY_READERS", 128))
        self.metadata = MCPAdmissionController(
            burst_limit=env_int("MCP_METADATA_BURST_REQUESTS", 100),
            burst_window_seconds=10,
            minute_limit=env_int("MCP_METADATA_REQUESTS_PER_MINUTE", 600),
            max_concurrency=env_int("MCP_METADATA_MAX_CONCURRENCY", 4),
        )
        self.metadata_clients = SlidingWindowRateLimiter()
        self.metadata_log_budget = SlidingWindowRateLimiter()
        self.reject_codex_stream_get = _env_truthy("MCP_REJECT_CODEX_STREAM_GET", True)
        self.metadata_per_minute = env_int("MCP_METADATA_PER_IP_PER_MINUTE", 120)
        self.enabled = _env_truthy("MCP_ADMISSION_ENABLED", True)
        self.max_body_bytes = env_int("MCP_MAX_REQUEST_BODY_BYTES", 262_144)
        self.body_read_timeout_seconds = env_int("MCP_REQUEST_BODY_READ_TIMEOUT_SECONDS", 10)
        self.bypass_loopback = _env_truthy("MCP_ADMISSION_BYPASS_LOOPBACK", True)
        self.log_rejections = log_rejections

    async def __call__(self, scope, receive, send) -> None:
        if scope.get("type") != "http" or not self.enabled:
            await self.app(scope, receive, send)
            return

        path = str(scope.get("path") or "")
        method = str(scope.get("method") or "GET").upper()
        if (
            not _is_mcp_path(path)
            or method == "OPTIONS"
            or (self.bypass_loopback and local_install_runtime() and _is_loopback_scope(scope))
        ):
            await self.app(scope, receive, send)
            return

        if hourly.active:
            original_send = send

            async def send(message):
                if message["type"] == "http.response.start":
                    hourly.record(scope, scope.get("mcp_counter_method", method), message["status"])
                await original_send(message)

        public_mode = _public_mode()
        if public_mode == "disabled" or (public_mode == "discovery_only" and method not in {"GET", "HEAD"}):
            await self._reject(
                scope,
                receive,
                send,
                AdmissionDecision(
                    allowed=False,
                    status_code=503,
                    error_code="mcp_public_disabled" if public_mode == "disabled" else "mcp_execution_paused",
                    message=(
                        "The public MCP service is temporarily disabled."
                        if public_mode == "disabled"
                        else "MCP discovery remains available, but public execution is temporarily paused."
                    ),
                    retry_after=300,
                ),
            )
            return

        headers = {key.lower(): value for key, value in scope.get("headers") or []}
        content_length = headers.get(b"content-length", b"").decode("ascii", errors="ignore").strip()
        if content_length:
            try:
                if int(content_length) > self.max_body_bytes:
                    await self._reject(
                        scope,
                        receive,
                        send,
                        AdmissionDecision(
                            allowed=False,
                            status_code=413,
                            error_code="mcp_request_body_too_large",
                            message="MCP request body exceeds the hosted limit.",
                            limit=self.max_body_bytes,
                        ),
                    )
                    return
            except ValueError:
                await self._reject(
                    scope,
                    receive,
                    send,
                    AdmissionDecision(
                        allowed=False,
                        status_code=400,
                        error_code="invalid_content_length",
                        message="Invalid Content-Length header.",
                    ),
                )
                return

        if method in {"GET", "HEAD"}:
            await self._serve_metadata(scope, receive, send)
            return

        call = None
        setup = None
        admitted_receive = receive
        if method in {"POST", "PUT", "PATCH"}:
            # Bound both memory and wall time before reading the scheduling hints.
            if not self.readers.acquire(blocking=False):
                await self._reject(scope, receive, send, AdmissionDecision(
                    False, 503, "mcp_ingress_capacity", "Request readers busy.", retry_after=2))
                return
            try:
                messages, error = await self._buffer_request_body(receive)
            finally:
                self.readers.release()
            if error:
                await self._reject(scope, receive, send, error)
                return
            if messages[-1].get("type") == "http.disconnect":
                return
            body = messages[0]["body"]
            try:
                rpc = json.loads(body)
            except (ValueError, RecursionError):
                rpc = None
            if method == "POST" and isinstance(rpc, dict):
                name = str(rpc.get("method") or "").strip()
                if name in METHODS:
                    scope["mcp_counter_method"] = name
                if rpc.get("jsonrpc") == "2.0" and name in ("initialize", "notifications/initialized", "tools/list"):
                    setup = name
                elif name == "tools/call" and isinstance(rpc.get("params"), dict):
                    call = classify(scope, rpc["params"])
            del rpc
            buffered = deque(messages)

            async def replay_receive():
                if buffered:
                    return buffered.popleft()
                return await receive()

            admitted_receive = replay_receive

        if call:
            started = time.monotonic()
            decision = await self.fair.acquire(call)
            scope["state"]["analytics_metadata"]["mcp_queue_ms"] = round((time.monotonic() - started) * 1000)
        else:
            decision = self.controller.try_enter(count_rate=setup is None)
            if method == "POST" and decision.error_code == "mcp_capacity_exceeded":
                decision = await self._wait_for_post_capacity(count_rate=setup is None)
        if not decision.allowed:
            await self._reject(scope, receive, send, decision)
            return
        try:
            if setup:
                scope["mcp_setup_method"] = setup
            await self.app(scope, admitted_receive, send)
        finally:
            if call:
                self.fair.release(call)
            else:
                self.controller.leave()
                self.fair.dispatch()

    @staticmethod
    def _fair_rejection(code, limit, delay):
        capacity = code in {"mcp_queue_full", "mcp_queue_timeout"}
        message = {
            "mcp_user_concurrency": "Too many outstanding requests for this caller.",
            "mcp_conversation_concurrency": "Too many outstanding requests in this conversation.",
            "mcp_user_rate_limit": "Caller request rate reached.",
        }.get(code, "The shared tool queue is busy.")
        return AdmissionDecision(False, 503 if capacity else 429, code, message,
                                 retry_after=delay, limit=limit)

    async def _serve_metadata(self, scope, receive, send):
        # Streamable HTTP clients use GET for a server notification stream.
        # We have no SSE stream. A JSON 200 here can trigger immediate retries.
        request = Request(scope)
        accepts = set()
        for value in request.headers.getlist("accept"):
            for part in value.lower().split(","):
                media, _, params = part.partition(";")
                if not re.search(r"(?:^|;)\s*q\s*=\s*0(?:\.0*)?\s*(?:;|$)", params):
                    accepts.add(media.strip())
        # Codex advertises JSON as well as SSE when opening its notification
        # stream. Reject only that transport on the two observed endpoints.
        codex_stream = (
            self.reject_codex_stream_get
            and scope["path"] in {"/mcp", "/mcp/free"}
            and request.headers.get("user-agent", "").lower().startswith("codex-mcp-client/")
        )
        if (scope["method"] == "GET" and "text/event-stream" in accepts
                and ("application/json" not in accepts or codex_stream)):
            await send({"type": "http.response.start", "status": 405, "headers": [
                (b"allow", b"POST"), (b"vary", b"Accept, User-Agent"), (b"cache-control", b"no-store"),
                (b"content-length", b"0")]})
            await send({"type": "http.response.body", "body": b""})
            return

        allowed, delay = self.metadata_clients.check(get_client_ip(request), self.metadata_per_minute, 60)
        if not allowed:
            await self._reject(scope, receive, send, AdmissionDecision(
                False, 429, "mcp_metadata_rate_limit", "Too many metadata requests.",
                retry_after=delay, limit=self.metadata_per_minute))
            return
        decision = self.metadata.try_enter()
        if not decision.allowed:
            await self._reject(scope, receive, send, decision)
            return
        try:
            scope["mcp_setup_method"] = "metadata"
            await self.app(scope, receive, send)
        finally:
            self.metadata.leave()

    async def _wait_for_post_capacity(self, *, count_rate=True) -> AdmissionDecision:
        """Wait briefly for transient saturation, with a strict waiter cap."""
        if not self.controller.try_join_waiters():
            return AdmissionDecision(
                allowed=False, status_code=503, error_code="mcp_capacity_exceeded",
                message="The MCP service is at capacity. Retry shortly with exponential backoff.",
                retry_after=1, limit=self.controller.max_concurrency,
            )
        try:
            # Let short bursts drain without adding workers or relaxing caller limits.
            wait_ms = max(0, min(5000, env_int("MCP_CAPACITY_WAIT_MS", 1500, minimum=0)))
            deadline = asyncio.get_running_loop().time() + wait_ms / 1000
            while True:
                decision = self.controller.try_enter(count_rate=count_rate)
                if decision.allowed or decision.error_code != "mcp_capacity_exceeded":
                    return decision
                remaining = deadline - asyncio.get_running_loop().time()
                if remaining <= 0:
                    return decision
                await asyncio.sleep(min(0.01, remaining))
        finally:
            self.controller.leave_waiters()

    async def _buffer_request_body(self, receive) -> tuple[list[dict], AdmissionDecision | None]:
        messages = []
        body = bytearray()
        deadline = time.monotonic() + self.body_read_timeout_seconds
        while True:
            try:
                message = await asyncio.wait_for(receive(), timeout=deadline - time.monotonic())
            except asyncio.TimeoutError:
                return messages, AdmissionDecision(
                    allowed=False,
                    status_code=408,
                    error_code="mcp_request_body_timeout",
                    message="MCP request body was not received within the hosted timeout.",
                    retry_after=1,
                )
            if message.get("type") == "http.disconnect":
                return [message], None
            chunk = message.get("body") or b""
            if len(body) + len(chunk) > self.max_body_bytes:
                return messages, AdmissionDecision(
                    allowed=False,
                    status_code=413,
                    error_code="mcp_request_body_too_large",
                    message="MCP request body exceeds the hosted limit.",
                    limit=self.max_body_bytes,
                )
            body.extend(chunk)
            if not message.get("more_body", False):
                return [{"type": "http.request", "body": bytes(body), "more_body": False}], None

    async def _reject(self, scope, receive, send, decision: AdmissionDecision) -> None:
        payload = {
            "error": decision.message or "MCP request rejected.",
            "error_code": decision.error_code,
            "surface": "agent_api_mcp",
        }
        if decision.retry_after:
            payload["retry_after"] = decision.retry_after
            delay = decision.retry_after
            if decision.status_code == 429:
                metadata = scope.get("method") in {"GET", "HEAD"}
                payload["limit_scope"] = ("metadata_client" if decision.error_code == "mcp_metadata_rate_limit"
                                          else "metadata_shared" if metadata else "shared_admission")
                payload["window_seconds"] = ((self.metadata if metadata else self.controller).burst_window_seconds
                                             if decision.error_code == "mcp_global_burst_limit" else 60)
                if decision.error_code in {"mcp_user_concurrency", "mcp_conversation_concurrency", "mcp_user_rate_limit"}:
                    payload["limit_scope"] = "conversation" if decision.error_code == "mcp_conversation_concurrency" else "caller"
                    if decision.error_code.endswith("_concurrency"):
                        payload.pop("window_seconds", None)
                if decision.error_code in {"mcp_global_burst_limit", "mcp_global_minute_limit"}:
                    payload["error"] += " If limited again, stop and try later."
                else:
                    payload["error"] += " " + retry_advice(delay, busy=decision.error_code.endswith("_concurrency"))
            elif decision.error_code in {"mcp_capacity_exceeded", "mcp_ingress_capacity",
                                          "mcp_queue_full", "mcp_queue_timeout"}:
                payload["error"] = "The service is busy. " + retry_advice(delay, busy=True)
            else:
                payload["error"] += " " + wait_message(delay)
        elif decision.error_code == "mcp_request_body_too_large":
            payload["error"] += f" Send fewer items or remove optional fields to stay within {decision.limit} bytes."
        if decision.limit is not None:
            payload["limit"] = decision.limit

        body = json.dumps(payload, separators=(",", ":")).encode("utf-8")
        response_headers = [
            (b"content-type", b"application/json"),
            (b"content-length", str(len(body)).encode("ascii")),
            (b"cache-control", b"no-store"),
            (b"x-daedal-surface", b"agent_api_mcp"),
            (b"x-daedal-mcp-admission", str(decision.error_code or "rejected").encode("ascii")),
        ]
        if decision.retry_after:
            response_headers.append((b"retry-after", str(decision.retry_after).encode("ascii")))

        await send({"type": "http.response.start", "status": decision.status_code, "headers": response_headers})
        await send({"type": "http.response.body", "body": b"" if scope.get("method") == "HEAD" else body})
        if self.log_rejections:
            # Keep samples without mirroring a metadata retry storm to the control plane.
            if (scope.get("method") not in {"GET", "HEAD"}
                    or self.metadata_log_budget.check(decision.error_code or "metadata", 5, 60)[0]):
                self._log_rejection(scope, decision, len(body))

    @staticmethod
    def _log_rejection(scope: dict, decision: AdmissionDecision, response_size: int) -> None:
        """Best-effort telemetry; hosted writes already run on a background pool."""
        try:
            from starlette.requests import Request

            from mapmover.logging_analytics import hash_ip_for_analytics, log_route_request_event
            from mapmover.security import get_client_ip

            request = Request(scope)
            ip_hash = hash_ip_for_analytics(get_client_ip(request))
            raw_headers = {key.lower(): value for key, value in scope.get("headers") or []}
            user_agent = raw_headers.get(b"user-agent", b"").decode("utf-8", errors="replace")[:300] or None
            log_route_request_event(
                method=str(scope.get("method") or "GET"),
                path=str(scope.get("path") or ""),
                surface="agent_api_mcp",
                status_code=decision.status_code,
                execution_latency_ms=0,
                ip_hash=ip_hash,
                user_agent=user_agent,
                response_size_bytes=response_size,
                rate_limited=decision.status_code == 429,
                retry_after_seconds=decision.retry_after or None,
                concurrency_rejected=decision.error_code == "mcp_capacity_exceeded",
                error_code=decision.error_code,
                metadata={
                    **scope.get("state", {}).get("analytics_metadata", {}),
                    "admission_layer": "pre_auth",
                    "admission_limit": decision.limit,
                    "admission_active": decision.active,
                    "railway_replica_id": str(os.getenv("RAILWAY_REPLICA_ID", "") or "").strip() or None,
                    "railway_replica_region": str(os.getenv("RAILWAY_REPLICA_REGION", "") or "").strip() or None,
                },
            )
        except Exception:
            # Admission must remain fail-fast even when telemetry is unavailable.
            return
