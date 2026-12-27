"""Exercise executor recovery without any artifact reads or hosted requests."""
import asyncio
from concurrent.futures import ThreadPoolExecutor
import threading

import pytest

from mapmover import mcp_execution as execution


@pytest.fixture
def single_worker(monkeypatch):
    with ThreadPoolExecutor(max_workers=1) as pool:
        monkeypatch.setattr(execution, "_EXECUTOR", pool)
        monkeypatch.setattr(execution, "_CAPACITY", threading.BoundedSemaphore(1))
        yield pool


@pytest.mark.parametrize("cancel_caller", [False, True])
def test_abandoned_queued_call_never_starts(single_worker, cancel_caller):
    release = threading.Event()
    called = threading.Event()
    blocker = single_worker.submit(release.wait, 3)

    async def exercise():
        task = asyncio.create_task(execution.run_mcp_blocking(
            "convert_reference", called.set, timeout_seconds=0.05,
        ))
        await asyncio.sleep(0)  # Submit behind the executor blocker.
        if cancel_caller:
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
        else:
            with pytest.raises(execution.MCPExecutionTimeoutError) as caught:
                await task
            assert caught.value.diagnostics["execution_cancelled_before_start"]
        release.set()
        assert await execution.run_mcp_blocking(
            "convert_reference", lambda: 42, capacity_wait_seconds=0,
        ) == 42
        assert not called.is_set()

    try:
        asyncio.run(exercise())
    finally:
        release.set()
        blocker.result()


@pytest.mark.parametrize("cancel_caller", [False, True])
def test_abandoned_running_call_holds_slot_until_exit(single_worker, cancel_caller):
    release = threading.Event()
    interrupted = threading.Event()
    cancelled = threading.Event()

    class Connection:
        interrupt = interrupted.set

    async def exercise():
        loop = asyncio.get_running_loop()
        started = asyncio.Event()

        def worker():
            with execution.mcp_duckdb_query(Connection()):
                loop.call_soon_threadsafe(started.set)
                release.wait(3)
                raise RuntimeError("late failure")

        task = asyncio.create_task(execution.run_mcp_blocking(
            "convert_reference", worker, cancellation_event=cancelled, timeout_seconds=0.2,
        ))
        await asyncio.wait_for(started.wait(), timeout=1)
        if cancel_caller:
            task.cancel()
        with pytest.raises(asyncio.CancelledError if cancel_caller else execution.MCPExecutionTimeoutError):
            await task
        assert interrupted.is_set() and cancelled.is_set()
        status = execution.execution_status()
        assert status["active_tool_workers"] == status["abandoned_active_workers"] == 1
        with pytest.raises(execution.MCPExecutionCapacityError):
            await execution.run_mcp_blocking("convert_reference", int, capacity_wait_seconds=0)
        assert await execution.run_mcp_blocking("get_catalog", int, capacity_wait_seconds=0) == 0
        release.set()
        await execution.run_mcp_blocking("convert_reference", int, capacity_wait_seconds=1)
        assert execution.execution_status()["abandoned_active_workers"] == 0

    try:
        asyncio.run(exercise())
    finally:
        release.set()


def test_dependency_timeout_is_not_a_worker_deadline(single_worker):
    error = TimeoutError("dependency timeout")

    def worker():
        raise error

    with pytest.raises(TimeoutError) as caught:
        asyncio.run(execution.run_mcp_blocking("convert_reference", worker))
    assert type(caught.value) is TimeoutError
    assert str(caught.value) == str(error)


def test_request_cache_usage_is_bounded_and_isolated(single_worker):
    def read():
        execution.record_mcp_artifact_io("cache_hits")
        execution.record_mcp_artifact_io("hydrated_bytes", 123)
        execution.record_mcp_artifact_io("unlisted_sensitive_dimension")

    async def exercise():
        first, second = [], []
        for output, count in [(first, 2), (second, 1)]:
            with execution.worker_usage(output.append):
                for _ in range(count):
                    await execution.run_mcp_blocking("get_data", read)
        await execution.run_mcp_blocking("get_data", read)
        assert len(first) == 2 and len(second) == 1
        assert first[-1]["mcp_cache_hits"] == 2 and second[0]["mcp_cache_hits"] == 1
        assert first[-1]["mcp_hydrated_bytes"] == 246
        assert "mcp_unlisted_sensitive_dimension" not in first[-1]

    asyncio.run(exercise())
