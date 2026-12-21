"""Map and MCP pressure must leave the health route available."""
import asyncio
import threading

import httpx
import pytest

from mapmover import map_workers
from mapmover.msgpack_transport import msgpack_response
from mapmover.security import SlidingWindowRateLimiter


def test_cancelled_request_keeps_worker_until_the_read_finishes():
    async def check():
        pool = map_workers.MapWorkers(1, 0)
        entered, release = threading.Event(), threading.Event()

        def slow():
            entered.set()
            release.wait(4)

        try:
            task = asyncio.create_task(pool.run(slow))
            assert await asyncio.to_thread(entered.wait, 1)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            busy = await pool.run(slow)
            assert busy.status_code == 503 and busy.headers["retry-after"] == "3"
        finally:
            release.set()
            pool.pool.shutdown()
        assert pool.slots.acquire(blocking=False)

    asyncio.run(check())


def test_real_map_routes_leave_health_responsive_and_bound_caller(monkeypatch):
    import app
    from mapmover.routes.disasters import earthquakes

    entered, release = threading.Event(), threading.Event()
    def read(**kwargs):
        entered.set()
        release.wait(5)
        return None

    monkeypatch.setattr(app, "is_local_loopback_request", lambda request: False)
    monkeypatch.setattr(app, "rate_limiter", SlidingWindowRateLimiter())
    monkeypatch.setattr(app, "log_route_request_event", lambda **kwargs: None)
    monkeypatch.setattr(map_workers, "local_install_runtime", lambda: False)
    pool = map_workers.MapWorkers(1, 0)
    monkeypatch.setattr(map_workers, "_workers", pool)
    monkeypatch.setattr(earthquakes, "parquet_available", lambda path: True)
    monkeypatch.setattr(earthquakes, "_earthquake_events_path", lambda: "fixture")
    monkeypatch.setattr(earthquakes, "_load_earthquakes_duckdb", read)
    monkeypatch.setattr(earthquakes, "build_geojson_features", lambda *args: [])
    monkeypatch.setenv("MAP_UNFILTERED_BURST", "2")
    monkeypatch.setenv("MAP_READ_ANON_PER_MINUTE", "4")

    async def check():
        transport = httpx.ASGITransport(app=app.app, client=("203.0.113.41", 8000))
        async with httpx.AsyncClient(transport=transport, base_url="https://testserver") as client:
            first = asyncio.create_task(client.get("/api/earthquakes/geojson"))
            try:
                assert await asyncio.to_thread(entered.wait, 2)
                health = await asyncio.wait_for(client.get("/health"), 1)
                assert health.status_code == 200 and not first.done()
                assert (await client.get("/api/floods/geojson")).status_code == 503
                client.cookies.clear()
                blocked = await client.get("/api/storms/tracks/geojson?unrelated=1")
                assert blocked.status_code == 429 and "retry-after" in blocked.headers
                assert (await client.get("/api/floods/geojson?year=2020")).status_code == 503
                assert (await client.get("/api/floods/geojson?year=2021")).status_code == 429
            finally:
                release.set()
                result = await first
            assert result.status_code == 200
            assert result.content == msgpack_response({"type": "FeatureCollection", "features": []}).body

    try:
        asyncio.run(check())
    finally:
        pool.pool.shutdown()


def test_slow_bridge_call_does_not_block_health_or_discovery(monkeypatch):
    import app
    from mapmover.runtime import bridge_mcp
    from mapmover.routes import mcp

    entered, release = threading.Event(), threading.Event()

    def query(**kwargs):
        entered.set()
        release.wait(5)
        return {"ok": True, "edges": []}

    monkeypatch.setattr(bridge_mcp, "query_bridge", query)
    monkeypatch.setattr(app, "log_route_request_event", lambda **kwargs: None)
    monkeypatch.setattr(mcp, "_log_mcp_tool_usage_event", lambda *args, **kwargs: None)
    monkeypatch.setattr(app, "rate_limiter", SlidingWindowRateLimiter())

    async def check():
        transport = httpx.ASGITransport(app=app.app, client=("203.0.113.42", 8000))
        async with httpx.AsyncClient(transport=transport, base_url="https://testserver") as client:
            first = asyncio.create_task(client.post("/mcp/bridges", json={
                "jsonrpc": "2.0", "id": 1, "method": "tools/call",
                "params": {"name": "query_bridge", "arguments": {
                    "system": "wikidata", "country_scope": "ARG", "loc_id": "ARG-14"}},
            }))
            try:
                assert await asyncio.to_thread(entered.wait, 2)
                health, metadata, stream = await asyncio.wait_for(asyncio.gather(
                    client.get("/health"), client.get("/mcp/free"),
                    client.get("/mcp", headers={"Accept": "text/event-stream"}),
                ), 1)
                assert health.status_code == metadata.status_code == 200
                assert "tools" in metadata.json()
                assert stream.status_code == 405 and not first.done()
            finally:
                release.set()
                response = await first
            assert response.json()["result"]["structuredContent"]["ok"]

    asyncio.run(check())
