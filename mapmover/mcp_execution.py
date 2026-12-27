"""Bounded worker isolation for synchronous MCP tool work.

Most geography helpers are intentionally synchronous because they are also used
by the REST and local runtimes.  Calling them directly from an ``async`` MCP
route blocks the ASGI event loop while DuckDB, pandas, or object storage is
working.  This module provides one small, shared boundary for those calls.

The worker semaphore is retained until the underlying future actually finishes,
including after the HTTP-facing timeout.  Python cannot safely kill an
arbitrary thread, so this prevents timed-out work from turning into an
unbounded background pile while keeping health and unrelated app routes alive.
"""

from __future__ import annotations

import asyncio
import hashlib
import logging
import threading
import time
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import contextmanager
from contextvars import ContextVar
from functools import partial
from typing import Any, Callable, TypeVar

from mapmover.runtime_config import env_float, env_int
from mapmover.mcp_fairness import DISCOVERY


T = TypeVar("T")


_USAGE_SINK = ContextVar("mcp_worker_usage", default=None)


@contextmanager
def worker_usage(sink: Callable[[dict[str, int]], None]):
    """Publish bounded counters on the request loop before usage settlement."""
    totals = {}
    token = _USAGE_SINK.set((sink, totals))
    try:
        yield
    finally:
        _USAGE_SINK.reset(token)


def _report_worker(trace: _ExecutionTrace) -> None:
    target = _USAGE_SINK.get()
    if target is None:
        return
    sink, totals = target
    with trace.lock:
        counters = {key: trace.io[key] for key in (
            "cache_hits", "cache_misses", "hydrated_bytes", "cache_errors", "remote_uris"
        ) if key in trace.io}
    counters.update(worker_calls=1, capacity_wait_ms=trace.capacity_wait_ms)
    for key, count in counters.items():
        field = "mcp_" + key
        totals[field] = totals.get(field, 0) + count
    sink(dict(totals))


class MCPExecutionCapacityError(RuntimeError):
    """Raised when every isolated MCP worker is still occupied."""


class MCPExecutionTimeoutError(TimeoutError):
    """Raised when a tool exceeds its hosted response budget."""

    def __init__(self, message: str, *, timeout_seconds: float | None = None) -> None:
        super().__init__(message)
        self.timeout_seconds = timeout_seconds
        self.diagnostics: dict[str, Any] = {}


_MAX_WORKERS = env_int("MCP_EXECUTION_MAX_WORKERS", 2)
# A slow object-store read must produce a tool error before interactive clients
# abandon the request. Timed-out work still holds its slot until it exits.
_DEFAULT_TIMEOUT_SECONDS = env_int("MCP_EXECUTION_TIMEOUT_SECONDS", 30)
_JOB_TIMEOUT_SECONDS = env_int("MCP_EXECUTION_JOB_TIMEOUT_SECONDS", 120)
_LONG_JOB_TOOLS = frozenset({"create_geometry_export", "create_conversion_job"})
_CAPACITY_WAIT_SECONDS = env_float("MCP_EXECUTION_CAPACITY_WAIT_SECONDS", 5.0, minimum=0.0)
_EXECUTOR = ThreadPoolExecutor(max_workers=_MAX_WORKERS, thread_name_prefix="mcp-tool")
_CAPACITY = threading.BoundedSemaphore(_MAX_WORKERS)
_DISCOVERY_WORKERS = env_int("MCP_DISCOVERY_WORKERS", 2)
_DISCOVERY_POOL = ThreadPoolExecutor(max_workers=_DISCOVERY_WORKERS, thread_name_prefix="mcp-discovery")
_DISCOVERY_CAPACITY = threading.BoundedSemaphore(_DISCOVERY_WORKERS)
_STATE_LOCK = threading.Lock()
_ACTIVE_TRACES: set[_ExecutionTrace] = set()
_TRACE_LOCAL = threading.local()
_LOGGER = logging.getLogger(__name__)


class _ExecutionTrace:
    def __init__(self, tool_name: str, work_name: str, capacity_wait_ms: int, diagnostic_id: str | None) -> None:
        self.tool_name = tool_name
        self.work_name = work_name
        self.capacity_wait_ms = capacity_wait_ms
        self.request_tag = hashlib.sha256(str(diagnostic_id).encode("utf-8")).hexdigest()[:12] if diagnostic_id else None
        self.started = time.monotonic()
        self.stage = "executor_queue"
        self.stage_started = self.started
        self.stage_durations_ms: dict[str, int] = {}
        self.files: set[str] = set()
        self.io: dict[str, int] = {}
        self.last_artifact_error: str | None = None
        self.abandoned: str | None = None
        self.query_connection: Any | None = None
        self.lock = threading.Lock()

    def snapshot(self) -> dict[str, Any]:
        with self.lock:
            now = time.monotonic()
            stage_ms = round((now - self.stage_started) * 1000)
            durations = dict(self.stage_durations_ms)
            durations[self.stage] = durations.get(self.stage, 0) + stage_ms
            return {
                "tool": self.tool_name,
                "work": self.work_name,
                "request_tag": self.request_tag,
                "capacity_wait_ms": self.capacity_wait_ms,
                "stage": self.stage,
                "stage_ms": stage_ms,
                "stage_durations_ms": durations,
                "worker_ms": round((now - self.started) * 1000),
                "selected_files": len(self.files),
                "artifact_io": dict(self.io),
                "last_artifact_error": self.last_artifact_error,
            }


def mark_mcp_stage(stage: str) -> None:
    """Record a bounded, non-sensitive worker stage for timeout diagnostics."""
    trace = getattr(_TRACE_LOCAL, "trace", None)
    if trace is not None:
        with trace.lock:
            now = time.monotonic()
            trace.stage_durations_ms[trace.stage] = trace.stage_durations_ms.get(trace.stage, 0) + round(
                (now - trace.stage_started) * 1000
            )
            trace.stage = stage
            trace.stage_started = now


def record_mcp_file(path: Any) -> None:
    """Count unique files selected by the current MCP worker, without logging paths."""
    trace = getattr(_TRACE_LOCAL, "trace", None)
    if trace is not None:
        with trace.lock:
            trace.files.add(str(path))


def record_mcp_artifact_io(kind: str, amount: int = 1) -> None:
    trace = getattr(_TRACE_LOCAL, "trace", None)
    if trace is not None:
        with trace.lock:
            trace.io[kind] = trace.io.get(kind, 0) + amount


def record_mcp_artifact_error(error: BaseException) -> None:
    trace = getattr(_TRACE_LOCAL, "trace", None)
    if trace is not None:
        error_name = type(error).__name__
        if error_name == "ClientError":
            response = getattr(error, "response", None)
            if isinstance(response, dict):
                error_details = response.get("Error") or {}
                code = str(error_details.get("Code") or "") if isinstance(error_details, dict) else ""
                if code.isalnum() and len(code) <= 40:
                    error_name = f"ClientError:{code}"
        with trace.lock:
            trace.last_artifact_error = error_name


@contextmanager
def mcp_duckdb_query(connection: Any):
    """Register the worker's active DuckDB query for timeout interruption."""
    trace = getattr(_TRACE_LOCAL, "trace", None)
    if trace is None:
        yield
        return
    with trace.lock:
        if trace.abandoned:
            raise MCPExecutionTimeoutError("MCP worker was cancelled")
        previous_connection = trace.query_connection
        trace.query_connection = connection
    try:
        yield
    finally:
        with trace.lock:
            if trace.query_connection is connection:
                trace.query_connection = previous_connection


@contextmanager
def mcp_stage(stage: str):
    trace = getattr(_TRACE_LOCAL, "trace", None)
    if trace is None:
        yield
        return
    with trace.lock:
        previous = trace.stage
    mark_mcp_stage(stage)
    try:
        yield
    finally:
        mark_mcp_stage(previous)


def _execute_traced(trace: _ExecutionTrace, function: Callable[..., T], *args: Any, **kwargs: Any) -> T:
    _TRACE_LOCAL.trace = trace
    try:
        with trace.lock:
            if trace.abandoned:
                raise MCPExecutionTimeoutError("MCP worker was cancelled before starting")
        mark_mcp_stage("worker_started")
        return function(*args, **kwargs)
    finally:
        snapshot = trace.snapshot()
        if trace.abandoned:
            _LOGGER.warning("MCP worker finished after %s: %s", trace.abandoned, snapshot)
        elif snapshot["worker_ms"] >= 5000:
            _LOGGER.warning("MCP slow worker finished: %s", snapshot)
        _TRACE_LOCAL.trace = None


def _release_capacity(capacity, trace: _ExecutionTrace, _future: Future[Any] | None) -> None:
    with _STATE_LOCK:
        _ACTIVE_TRACES.remove(trace)
        capacity.release()


def _abandon_worker(
    trace: _ExecutionTrace,
    future: Future[Any],
    wrapped: asyncio.Future[Any],
    cancellation_event: threading.Event | None,
    reason: str,
) -> dict[str, Any]:
    # Cancel executor work before it can leave the queue. Running threads
    # keep their slot until the concurrent future invokes _release_capacity.
    cancelled_before_start = future.cancel()
    if cancellation_event is not None:
        cancellation_event.set()
    if not wrapped.cancel() and not wrapped.cancelled():
        wrapped.exception()  # Drain an exception racing caller cancellation.
    with trace.lock:
        trace.abandoned = reason
        if trace.query_connection is not None:
            try:
                trace.query_connection.interrupt()
            except Exception as interrupt_error:
                _LOGGER.warning("MCP query interrupt failed: %s", type(interrupt_error).__name__)
    snapshot = trace.snapshot()
    snapshot["cancelled_before_start"] = cancelled_before_start
    _LOGGER.warning("MCP worker %s: %s", reason, snapshot)
    return snapshot


async def run_mcp_blocking(
    tool_name: str,
    function: Callable[..., T],
    /,
    *args: Any,
    timeout_seconds: float | None = None,
    capacity_wait_seconds: float | None = None,
    cancellation_event: threading.Event | None = None,
    diagnostic_id: str | None = None,
    **kwargs: Any,
) -> T:
    """Run synchronous tool work off-loop with fail-fast bounded capacity.

    The timeout bounds the caller's wait, not the underlying thread.  Capacity
    remains charged until that thread exits so retries cannot multiply work
    that the first caller abandoned.
    """

    default_budget = (
        _JOB_TIMEOUT_SECONDS if tool_name in _LONG_JOB_TOOLS else _DEFAULT_TIMEOUT_SECONDS
    )
    budget = max(0.001, float(timeout_seconds if timeout_seconds is not None else default_budget))
    wait_budget = max(
        0.0,
        float(_CAPACITY_WAIT_SECONDS if capacity_wait_seconds is None else capacity_wait_seconds),
    )
    wait_started = asyncio.get_running_loop().time()
    deadline = wait_started + wait_budget
    executor, capacity = ((_DISCOVERY_POOL, _DISCOVERY_CAPACITY) if tool_name in DISCOVERY
                          else (_EXECUTOR, _CAPACITY))
    while not capacity.acquire(blocking=False):
        remaining = deadline - asyncio.get_running_loop().time()
        if remaining <= 0:
            raise MCPExecutionCapacityError(
                f"MCP execution capacity is busy; retry {tool_name} shortly"
            )
        await asyncio.sleep(min(0.025, remaining))
    try:
        trace = _ExecutionTrace(
            tool_name, getattr(function, "__name__", type(function).__name__),
            round((asyncio.get_running_loop().time() - wait_started) * 1000),
            diagnostic_id,
        )
    except BaseException:
        capacity.release()
        raise
    with _STATE_LOCK:
        _ACTIVE_TRACES.add(trace)
    try:
        future = executor.submit(partial(_execute_traced, trace, function, *args, **kwargs))
    except BaseException:
        _release_capacity(capacity, trace, None)
        raise
    future.add_done_callback(partial(_release_capacity, capacity, trace))

    wrapped = asyncio.wrap_future(future)
    try:
        done, _ = await asyncio.wait((wrapped,), timeout=budget)
    except asyncio.CancelledError:
        _abandon_worker(trace, future, wrapped, cancellation_event, "caller cancellation")
        raise
    _report_worker(trace)
    if done:
        # A dependency's TimeoutError is distinct from this worker deadline.
        return wrapped.result()
    snapshot = _abandon_worker(trace, future, wrapped, cancellation_event, "timeout")
    timeout = MCPExecutionTimeoutError(
        f"{tool_name} exceeded the hosted execution budget of {budget:g} seconds",
        timeout_seconds=budget,
    )
    timeout.diagnostics = {
        f"execution_{key}": snapshot[key]
        for key in ("stage", "stage_ms", "worker_ms", "selected_files", "capacity_wait_ms",
                    "cancelled_before_start")
    }
    raise timeout


def execution_status() -> dict[str, int]:
    """Return non-sensitive configuration for diagnostics and readiness logs."""

    with _STATE_LOCK:
        active_workers = len(_ACTIVE_TRACES)
        active_discovery = sum(t.tool_name in DISCOVERY for t in _ACTIVE_TRACES)
        abandoned = sum(t.abandoned is not None for t in _ACTIVE_TRACES)
    return {
        "max_workers": _MAX_WORKERS + _DISCOVERY_WORKERS,
        "discovery_workers": _DISCOVERY_WORKERS,
        "active_workers": active_workers,
        "active_discovery_workers": active_discovery,
        "active_tool_workers": active_workers - active_discovery,
        "abandoned_active_workers": abandoned,
        "default_timeout_seconds": _DEFAULT_TIMEOUT_SECONDS,
    }
