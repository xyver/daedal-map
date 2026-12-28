"""Hosted shared-egress and cancellation checks. No live traffic."""
import asyncio
from collections import Counter
import threading

import httpx
import pytest

from mapmover.mcp_admission import MCPAdmissionController, MCPAdmissionMiddleware
from mapmover.mcp_fairness import Call, classify
from mapmover.security import SlidingWindowRateLimiter


def rpc(subject, session, name="get_tool_help"):
    return {"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {
        "_meta": {"openai/subject": subject, "openai/session": session},
        "name": name, "arguments": {}}}


def test_subjects_share_ip_without_sharing_their_tool_allowance(monkeypatch):
    import app
    from mapmover.routes import mcp

    events = []
    monkeypatch.setattr(app, "rate_limiter", SlidingWindowRateLimiter())
    monkeypatch.setattr(mcp, "rate_limiter", SlidingWindowRateLimiter())
    monkeypatch.setattr(app, "log_route_request_event", lambda **kw: None)
    monkeypatch.setattr(mcp, "log_api_query_event", lambda **kw: events.append(kw))
    monkeypatch.setattr(app, "is_local_loopback_request", lambda req: False)
    monkeypatch.setattr(app, "_rate_limit_config_for_surface", lambda *a, **kw: (1, 60))
    monkeypatch.setattr(mcp, "_tool_rate_limit_for_tier", lambda *a: (1, 60))

    async def check():
        transport = httpx.ASGITransport(app=app.app, client=("203.0.113.20", 8000))
        async with httpx.AsyncClient(transport=transport, base_url="https://testserver") as client:
            calls = [client.post("/mcp/free", json=rpc(f"person-{i}", f"chat-{i}")) for i in range(100)]
            responses = await asyncio.gather(*calls)
            assert Counter(r.status_code for r in responses) == {200: 100}
            assert all("result" in r.json() and not r.json()["result"].get("isError") for r in responses)
            client.cookies.clear()
            assert (await client.post("/mcp", json=rpc("person-0", "different"))).status_code == 429
        assert len({r["metadata"]["mcp_openai_subject_hash"] for r in events}) == 100
        assert len({r["metadata"]["mcp_openai_session_hash"] for r in events}) == 100
        assert all("person-" not in str(r) and "chat-" not in str(r) for r in events)

    asyncio.run(check())


@pytest.mark.parametrize("identity,expected", [("subject", 4), ("chat", 2), ("anonymous", 4)])
def test_same_user_burst_has_bounded_outstanding_requests(identity, expected):
    # Without vendor hints, all three paths must share the anonymous caller budget.
    paths = ("/mcp/free/research?registry=claude&entry=directory",
             "/mcp/geometry?registry=claude&entry=directory", "/mcp/free")

    async def check():
        release = asyncio.Event()
        entered = asyncio.Event()
        rejected = asyncio.Event()
        errors = []
        count = 0

        async def inner(scope, receive, send):
            nonlocal count
            count += 1
            entered.set()
            await release.wait()
            await send({"type": "http.response.start", "status": 200, "headers": []})
            await send({"type": "http.response.body", "body": b"ok"})

        gate = MCPAdmissionMiddleware(inner, log_rejections=False)
        transport = httpx.ASGITransport(app=gate, client=("203.0.113.40", 8000))
        async with httpx.AsyncClient(transport=transport, base_url="https://testserver") as client:
            async def call(i):
                if identity == "anonymous":
                    body = rpc(None, None, "convert_reference")
                    del body["params"]["_meta"]
                    path = paths[i % len(paths)]
                else:
                    body = rpc("one", "same" if identity == "chat" else str(i), "get_data")
                    path = "/mcp"
                response = await client.post(path, json=body)
                if response.status_code == 429:
                    rejection = response.json()
                    assert "Let active requests finish" in rejection["error"]
                    assert "stop" in rejection["error"]
                    assert int(response.headers["Retry-After"]) == rejection["retry_after"]
                    errors.append(rejection["limit_scope"])
                    if len(errors) == 100 - expected:
                        rejected.set()
                return response
            jobs = [asyncio.create_task(call(i)) for i in range(100)]
            try:
                await asyncio.wait_for(entered.wait(), 2)
                await asyncio.wait_for(rejected.wait(), 2)
                assert count == expected
            finally:
                release.set()
                replies = await asyncio.gather(*jobs)
            assert Counter(x.status_code for x in replies) == {200: expected, 429: 100 - expected}
            assert set(errors) == {"conversation" if identity == "chat" else "caller"}
            assert gate.controller.active == gate.fair.waiting == 0
            assert not gate.fair.users and not gate.fair.chats
    asyncio.run(check())


def test_queue_rotation_deadlines_and_cancelled_tickets():
    async def check():
        controller = MCPAdmissionController(burst_limit=100, burst_window_seconds=10,
                                            minute_limit=300, max_concurrency=1)
        gate = MCPAdmissionMiddleware(None, controller=controller, log_rejections=False)
        queue = gate.fair
        a, b = Call("a", None, False), Call("b", None, False)
        assert (await queue.acquire(a)).allowed
        tasks = [asyncio.create_task(queue.acquire(c)) for c in (a, a, b, b)]
        await asyncio.sleep(0)
        tasks[-1].cancel()
        with pytest.raises(asyncio.CancelledError):
            await tasks[-1]
        queue.release(a)
        assert (await tasks[0]).allowed
        queue.release(a)
        assert (await asyncio.wait_for(tasks[2], 1)).allowed
        assert not tasks[1].done()
        queue.release(b)
        assert (await tasks[1]).allowed
        queue.wait = .01
        assert (await queue.acquire(b)).error_code == "mcp_queue_timeout"
        queue.release(a)
        assert not queue.pending and not queue.users and not controller.active
    asyncio.run(check())


def test_hints_are_optional_namespaced_and_never_override_a_key():
    def parse(subject, session, headers=()):
        scope = {"type": "http", "headers": headers, "client": ("203.0.113.12", 123)}
        call = classify(scope, rpc(subject, session)["params"])
        return call, scope["state"]["analytics_metadata"]
    a, tags = parse("same", "same")
    assert tags["mcp_openai_subject_hash"] != tags["mcp_openai_session_hash"]
    assert a.user == parse("same", "new")[0].user
    assert parse({}, "s")[0].user == parse("x"*257, None)[0].user
    assert parse(None, None)[1] == {"mcp_fairness_source": "ip"}
    headers = [(b"x-api-key", b"test-fixture")]
    assert parse("a", "1", headers)[0].user == parse("b", "2", headers)[0].user


def test_discovery_can_run_while_all_heavy_workers_are_busy():
    from mapmover import mcp_execution as execution

    async def check():
        stop = threading.Event()
        tasks = [asyncio.create_task(execution.run_mcp_blocking("get_data", stop.wait, 3))
                 for _ in range(execution._MAX_WORKERS)]
        try:
            await asyncio.sleep(.05)
            with pytest.raises(execution.MCPExecutionCapacityError):
                await execution.run_mcp_blocking("get_data", bool, capacity_wait_seconds=0)
            assert await execution.run_mcp_blocking("get_catalog", bool, True, capacity_wait_seconds=0)
        finally:
            stop.set()
            await asyncio.gather(*tasks)

    asyncio.run(check())


def test_subject_minute_budget_is_shared_across_conversations_and_tools():
    async def check():
        gate = MCPAdmissionMiddleware(None, log_rejections=False)
        gate.fair.per_minute = 2
        a = Call("subject", ("subject", "a"), True)
        b = Call("subject", ("subject", "b"), False)
        for call in (a, b):
            assert (await gate.fair.acquire(call)).allowed
            gate.fair.release(call)
        limited = await gate.fair.acquire(a)
        assert limited.status_code == 429 and limited.error_code == "mcp_user_rate_limit"
        assert 0 < limited.retry_after <= 60
        other = Call("other", None, True)
        assert (await gate.fair.acquire(other)).allowed
        gate.fair.release(other)
    asyncio.run(check())


def test_rotating_subjects_cannot_bypass_hard_ip_ceiling(monkeypatch):
    import app
    from mapmover.routes import mcp
    monkeypatch.setenv("DAEDALMAP_HARD_GATED_REQUESTS_PER_MINUTE", "2")
    monkeypatch.setattr(app, "rate_limiter", SlidingWindowRateLimiter())
    monkeypatch.setattr(app, "is_local_loopback_request", lambda request: False)
    monkeypatch.setattr(app, "log_route_request_event", lambda **kw: None)
    monkeypatch.setattr(mcp, "log_api_query_event", lambda **kw: None)
    async def check():
        transport = httpx.ASGITransport(app=app.app, client=("203.0.113.90", 8000))
        async with httpx.AsyncClient(transport=transport, base_url="https://testserver") as client:
            for i in range(3):
                client.cookies.clear()
                r = await client.post("/mcp/free", json=rpc(str(i), str(i)))
                assert r.status_code == (200 if i < 2 else 429)
            assert r.json()["error_code"] == "server_safety_limit"
    asyncio.run(check())
