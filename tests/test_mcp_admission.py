from __future__ import annotations

import asyncio
import json
import os
import unittest
from unittest import mock

from mapmover.mcp_admission import AdmissionDecision, MCPAdmissionController, MCPAdmissionMiddleware


class _Clock:
    def __init__(self) -> None:
        self.value = 100.0

    def __call__(self) -> float:
        return self.value


class MCPAdmissionControllerTests(unittest.TestCase):
    def test_global_burst_limit_is_not_caller_scoped(self):
        clock = _Clock()
        controller = MCPAdmissionController(
            burst_limit=2,
            burst_window_seconds=10,
            minute_limit=20,
            max_concurrency=10,
            clock=clock,
        )

        first = controller.try_enter()
        controller.leave()
        second = controller.try_enter()
        controller.leave()
        rejected = controller.try_enter()

        self.assertTrue(first.allowed)
        self.assertTrue(second.allowed)
        self.assertFalse(rejected.allowed)
        self.assertEqual(rejected.status_code, 429)
        self.assertEqual(rejected.error_code, "mcp_global_burst_limit")

        clock.value += 11
        self.assertTrue(controller.try_enter().allowed)
        controller.leave()

    def test_concurrency_is_released(self):
        controller = MCPAdmissionController(
            burst_limit=20,
            burst_window_seconds=10,
            minute_limit=20,
            max_concurrency=1,
        )
        self.assertTrue(controller.try_enter().allowed)
        rejected = controller.try_enter()
        self.assertEqual(rejected.status_code, 503)
        self.assertEqual(rejected.error_code, "mcp_capacity_exceeded")
        controller.leave()
        self.assertTrue(controller.try_enter().allowed)
        controller.leave()


class MCPAdmissionMiddlewareTests(unittest.IsolatedAsyncioTestCase):
    async def test_transport_counts_setup_and_rejections_without_tool_calls(self):
        from mapmover.mcp_hourly import Hourly
        counters = Hourly()
        counters.active = True

        async def app(scope, receive, send):
            await send({"type": "http.response.start", "status": 200})
            await send({"type": "http.response.body", "body": b""})

        with mock.patch("mapmover.mcp_admission.hourly", counters):
            middleware = MCPAdmissionMiddleware(app)
            middleware.enabled = True
            headers = [(b"user-agent", b"codex-mcp-client/secret"),
                       (b"accept", b"application/json, text/event-stream")]
            await self._request(middleware, method="GET", headers=headers)
            await self._request(middleware, method="GET", headers=[(b"accept", b"text/event-stream")])
            for method in ("initialize", "tools/list", "ping", "tools/call", "server/discover", "resources/templates/list"):
                await self._request(middleware, body=json.dumps(
                    {"jsonrpc": "2.0", "method": method, "params": {}}).encode())
        total = sum((sum(v.values()) for v in counters.hours.values()))
        self.assertEqual(total, 7)
        self.assertIn("codex|root|GET|405|mixed", str(counters.hours))
        self.assertIn("GET|405|sse", str(counters.hours))
        self.assertNotIn("secret", str(counters.hours))
        self.assertNotIn("tools/call", str(counters.hours))

    async def test_codex_mixed_stream_is_rejected_without_consuming_discovery_quota(self):
        async def app(scope, receive, send):
            await send({"type": "http.response.start", "status": 200})
            await send({"type": "http.response.body", "body": b"ok"})

        middleware = MCPAdmissionMiddleware(app, log_rejections=False)
        middleware.enabled = True
        middleware.metadata_per_minute = 1
        agent = (b"user-agent", b"codex-mcp-client/0.0.0")
        accept = (b"accept", b"application/json, text/event-stream")
        for path in ("/mcp", "/mcp/free"):
            result = await self._request(middleware, path=path, method="GET", headers=[agent, accept])
            self.assertEqual(result[0]["status"], 405)
            self.assertEqual(dict(result[0]["headers"])[b"allow"], b"POST")
            self.assertEqual(result[1]["body"], b"")
        self.assertEqual((await self._request(middleware, method="GET", headers=[
            agent, (b"accept", b"application/json")]))[0]["status"], 200)
        middleware.metadata_per_minute = 120
        for path, method, headers in [
            ("/mcp", "POST", [agent, accept]), ("/mcp", "HEAD", [agent, accept]),
            ("/mcp", "GET", [accept]), ("/mcp/server.json", "GET", [agent, accept]),
            ("/mcp", "GET", [agent, (b"accept", b"application/json, text/event-stream;q=0")]),
        ]:
            result = await self._request(middleware, path=path, method=method, headers=headers)
            self.assertEqual(result[0]["status"], 200)
        with mock.patch.dict(os.environ, {"MCP_REJECT_CODEX_STREAM_GET": "0"}):
            fallback = MCPAdmissionMiddleware(app, log_rejections=False)
            self.assertEqual((await self._request(fallback, method="GET", headers=[agent, accept]))[0]["status"], 200)

    def test_only_routine_transport_skips_security_storage(self):
        from mapmover.logging_analytics import _should_mirror_route_event_to_control_plane as mirror
        with mock.patch("mapmover.mcp_hourly.hourly.active", True), mock.patch.dict(
                os.environ, {"MCP_ADMISSION_ENABLED": "true"}):
            for method in ("server/discover", "resources/templates/list"):
                meta = {"mcp_method": method}
                self.assertFalse(mirror("/mcp/free", "POST", 200, meta))
                self.assertTrue(mirror("/mcp/free", "POST", 400, meta))
                self.assertTrue(mirror("/mcp/free", "POST", 200, meta, error_code="denied"))
            self.assertTrue(mirror("/mcp", "POST", 200, {"mcp_method": "tools/call"}))
            self.assertFalse(mirror("/mcp", "DELETE", 405))
            self.assertTrue(mirror("/mcp", "DELETE", 429, rate_limited=True))
        with mock.patch("mapmover.mcp_hourly.hourly.active", False):
            self.assertTrue(mirror("/mcp", "DELETE", 405))

    async def test_snapshots_retry_and_rotate(self):
        from datetime import datetime, timezone, timedelta
        from mapmover.mcp_hourly import Hourly
        hourly = Hourly()
        hourly.active = True
        now = datetime(2026, 12, 21, 12, tzinfo=timezone.utc)
        with mock.patch("mapmover.mcp_hourly.persist_runtime_event", side_effect=[False, True, True]) as post:
            for _ in range(1000):
                hourly.record({}, "GET", 200, now)
            await hourly.flush(now)
            await hourly.flush(now)
            await hourly.flush(now)
            self.assertEqual(post.call_count, 2)
            self.assertEqual(post.call_args_list[0], post.call_args_list[1])
            hourly.record({}, "GET", 429, now)
            await hourly.flush(now + timedelta(hours=1))
            self.assertEqual(post.call_args.args[1]["occurrences"], 1001)
            self.assertFalse(hourly.hours)

    async def _request(self, middleware, *, path="/mcp", method="POST", headers=None, client_host="203.0.113.10", body=b""):
        sent = []

        async def receive():
            return {"type": "http.request", "body": body, "more_body": False}

        async def send(message):
            sent.append(message)

        scope = {
            "type": "http",
            "http_version": "1.1",
            "scheme": "https",
            "method": method,
            "path": path,
            "raw_path": path.encode(),
            "query_string": b"",
            "headers": headers or [],
            "client": (client_host, 1234),
            "server": ("testserver", 443),
        }
        await middleware(scope, receive, send)
        return sent

    async def test_metadata_has_separate_capacity_and_ip_budget_across_facades(self):
        async def inner(scope, receive, send):
            await send({"type": "http.response.start", "status": 200})
            await send({"type": "http.response.body", "body": b"ok"})
        middleware = MCPAdmissionMiddleware(inner, log_rejections=False)
        middleware.metadata_per_minute = 1
        middleware.controller.max_concurrency = 1
        self.assertTrue(middleware.controller.try_enter().allowed)
        stream = await self._request(middleware, method="GET", headers=[(b"accept", b"text/event-stream")])
        self.assertEqual(stream[0]["status"], 405)
        self.assertEqual(dict(stream[0]["headers"])[b"allow"], b"POST")
        self.assertEqual((await self._request(middleware, method="GET"))[0]["status"], 200)
        rejected = await self._request(middleware, method="GET", path="/mcp/free")
        self.assertEqual(rejected[0]["status"], 429)
        self.assertEqual(json.loads(rejected[1]["body"])["limit_scope"], "metadata_client")
        self.assertEqual((await self._request(middleware, method="GET", client_host="203.0.113.11"))[0]["status"], 200)
        middleware.controller.leave()
        self.assertEqual((await self._request(middleware, body=b'{"method":"tools/call"}'))[0]["status"], 200)
        self.assertEqual(middleware.metadata.active, 0)

    async def test_shared_limits_name_the_actual_wait_and_preserve_capacity_status(self):
        for burst, minute, expected, code in [
            (1, 2, 10, "mcp_global_burst_limit"), (2, 1, 60, "mcp_global_minute_limit"),
            (1, 1, 60, "mcp_global_minute_limit"),
        ]:
            clock = _Clock()
            controller = MCPAdmissionController(burst_limit=burst, burst_window_seconds=10,
                                                minute_limit=minute, max_concurrency=1, clock=clock)
            middleware = MCPAdmissionMiddleware(None, controller=controller, log_rejections=False)
            middleware.bypass_loopback = False
            self.assertTrue(controller.try_enter().allowed)
            middleware.metadata.max_concurrency = 1
            self.assertTrue(middleware.metadata.try_enter().allowed)
            busy = await self._request(middleware, path="/mcp/free", method="GET")
            middleware.metadata.leave()
            self.assertEqual(busy[0]["status"], 503)
            self.assertIn("Wait 2 seconds", json.loads(busy[1]["body"])["error"])
            controller.leave()
            clock.value += 0.4
            rejected = await self._request(middleware, path="/mcp/free/data", body=b'{"method":"tools/call"}')
            payload = json.loads(rejected[1]["body"])
            self.assertEqual(rejected[0]["status"], 429)
            self.assertEqual(dict(rejected[0]["headers"])[b"retry-after"], str(expected).encode())
            self.assertEqual(payload["error_code"], code)
            self.assertEqual(payload["retry_after"], expected)
            self.assertEqual(payload["limit_scope"], "shared_admission")
            self.assertIn(f"Wait {expected} seconds", payload["error"])
            clock.value += expected
            self.assertTrue(controller.try_enter().allowed)
            controller.leave()

    async def _chunked_request(self, middleware, chunks: list[bytes]):
        sent = []
        messages = [
            {"type": "http.request", "body": chunk, "more_body": index < len(chunks) - 1}
            for index, chunk in enumerate(chunks)
        ]

        async def receive():
            return messages.pop(0)

        async def send(message):
            sent.append(message)

        scope = {
            "type": "http",
            "http_version": "1.1",
            "scheme": "https",
            "method": "POST",
            "path": "/mcp",
            "raw_path": b"/mcp",
            "query_string": b"",
            "headers": [],
            "client": ("203.0.113.10", 1234),
            "server": ("testserver", 443),
        }
        await middleware(scope, receive, send)
        return sent

    async def test_rejects_oversized_mcp_before_inner_app(self):
        called = False

        async def inner(scope, receive, send):
            nonlocal called
            called = True

        middleware = MCPAdmissionMiddleware(
            inner,
            controller=MCPAdmissionController(
                burst_limit=10,
                burst_window_seconds=10,
                minute_limit=10,
                max_concurrency=2,
            ),
            log_rejections=False,
        )
        middleware.bypass_loopback = False
        middleware.max_body_bytes = 8
        sent = await self._request(middleware, headers=[(b"content-length", b"9")])

        self.assertFalse(called)
        self.assertEqual(sent[0]["status"], 413)
        payload = json.loads(sent[1]["body"])
        self.assertEqual(payload["error_code"], "mcp_request_body_too_large")
        self.assertIn("8 bytes", payload["error"])
        self.assertNotIn("retry_after", payload)

    async def test_rejects_chunked_body_without_content_length(self):
        called = False

        async def inner(scope, receive, send):
            nonlocal called
            called = True

        middleware = MCPAdmissionMiddleware(
            inner,
            controller=MCPAdmissionController(
                burst_limit=10,
                burst_window_seconds=10,
                minute_limit=10,
                max_concurrency=2,
            ),
            log_rejections=False,
        )
        middleware.bypass_loopback = False
        middleware.max_body_bytes = 8
        sent = await self._chunked_request(middleware, [b"12345", b"6789"])

        self.assertFalse(called)
        self.assertEqual(sent[0]["status"], 413)
        self.assertEqual(middleware.controller.active, 0)

    async def test_non_mcp_path_bypasses_admission(self):
        called = asyncio.Event()

        async def inner(scope, receive, send):
            called.set()
            await send({"type": "http.response.start", "status": 204, "headers": []})
            await send({"type": "http.response.body", "body": b""})

        middleware = MCPAdmissionMiddleware(
            inner,
            controller=MCPAdmissionController(
                burst_limit=1,
                burst_window_seconds=10,
                minute_limit=1,
                max_concurrency=1,
            ),
            log_rejections=False,
        )
        middleware.bypass_loopback = False
        sent = await self._request(middleware, path="/ops", method="GET")
        self.assertTrue(called.is_set())
        self.assertEqual(sent[0]["status"], 204)

    async def test_discovery_only_keeps_get_and_pauses_post(self):
        calls = []

        async def inner(scope, receive, send):
            calls.append(scope["method"])
            await send({"type": "http.response.start", "status": 200, "headers": []})
            await send({"type": "http.response.body", "body": b"ok"})

        middleware = MCPAdmissionMiddleware(
            inner,
            controller=MCPAdmissionController(
                burst_limit=10,
                burst_window_seconds=10,
                minute_limit=10,
                max_concurrency=2,
            ),
            log_rejections=False,
        )
        middleware.bypass_loopback = False
        with mock.patch.dict(os.environ, {"MCP_PUBLIC_MODE": "discovery_only"}):
            get_sent = await self._request(middleware, method="GET")
            post_sent = await self._request(middleware, method="POST")

        self.assertEqual(get_sent[0]["status"], 200)
        self.assertEqual(post_sent[0]["status"], 503)
        self.assertEqual(json.loads(post_sent[1]["body"])["error_code"], "mcp_execution_paused")
        self.assertEqual(calls, ["GET"])

    async def test_connector_setup_survives_saturated_request_budget(self):
        calls = []

        async def inner(scope, receive, send):
            calls.append(scope.get("mcp_setup_method"))
            await send({"type": "http.response.start", "status": 200, "headers": []})
            await send({"type": "http.response.body", "body": b"ok"})

        controller = MCPAdmissionController(
            burst_limit=1, burst_window_seconds=10, minute_limit=1, max_concurrency=2,
        )
        middleware = MCPAdmissionMiddleware(inner, controller=controller, log_rejections=False)
        middleware.bypass_loopback = False
        tool = json.dumps({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {}}).encode()
        initialize = json.dumps({"jsonrpc": "2.0", "id": 2, "method": "initialize", "params": {}}).encode()
        listing = json.dumps({"jsonrpc": "2.0", "id": 3, "method": "tools/list", "params": {}}).encode()
        self.assertEqual((await self._request(middleware, body=tool))[0]["status"], 200)
        self.assertEqual((await self._request(middleware, body=tool))[0]["status"], 429)
        self.assertEqual((await self._request(middleware, body=initialize))[0]["status"], 200)
        self.assertEqual((await self._request(middleware, body=listing))[0]["status"], 200)
        self.assertEqual((await self._request(middleware, method="GET"))[0]["status"], 200)
        self.assertEqual((await self._request(middleware, body=tool))[0]["status"], 429)
        self.assertEqual(calls, [None, "initialize", "tools/list", "metadata"])
        self.assertEqual(controller.active, 0)

    async def test_post_waits_briefly_for_transient_concurrency(self):
        entered = asyncio.Event()
        release = asyncio.Event()

        async def inner(scope, receive, send):
            entered.set()
            await release.wait()
            await send({"type": "http.response.start", "status": 200, "headers": []})
            await send({"type": "http.response.body", "body": b"ok"})

        controller = MCPAdmissionController(
            burst_limit=10, burst_window_seconds=10, minute_limit=10, max_concurrency=1,
        )
        middleware = MCPAdmissionMiddleware(inner, controller=controller, log_rejections=False)
        middleware.bypass_loopback = False
        first = asyncio.create_task(self._request(middleware))
        await entered.wait()
        second = asyncio.create_task(self._request(middleware))
        await asyncio.sleep(0.03)
        release.set()
        self.assertEqual((await first)[0]["status"], 200)
        self.assertEqual((await second)[0]["status"], 200)
        self.assertEqual(controller.active, 0)

    async def test_post_capacity_waiters_are_bounded_and_cancellation_cleans_up(self):
        controller = MCPAdmissionController(
            burst_limit=10, burst_window_seconds=10, minute_limit=10, max_concurrency=1,
        )
        controller.max_waiters = 1
        middleware = MCPAdmissionMiddleware(
            lambda scope, receive, send: None, controller=controller, log_rejections=False,
        )
        middleware.bypass_loopback = False
        self.assertTrue(controller.try_enter().allowed)
        waiting = asyncio.create_task(self._request(middleware))
        await asyncio.sleep(0)
        self.assertEqual(controller._waiters, 1)
        rejected = await self._request(middleware)
        self.assertEqual(rejected[0]["status"], 503)
        self.assertEqual(json.loads(rejected[1]["body"])["error_code"], "mcp_capacity_exceeded")
        waiting.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await waiting
        self.assertEqual(controller._waiters, 0)
        controller.leave()

    async def test_setup_requests_do_not_consume_tool_budget(self):
        async def inner(scope, receive, send):
            await send({"type": "http.response.start", "status": 200, "headers": []})
            await send({"type": "http.response.body", "body": b"ok"})

        controller = MCPAdmissionController(
            burst_limit=1, burst_window_seconds=10, minute_limit=1, max_concurrency=2,
        )
        middleware = MCPAdmissionMiddleware(inner, controller=controller, log_rejections=False)
        middleware.bypass_loopback = False
        setup = json.dumps({"jsonrpc": "2.0", "id": 1, "method": "initialize"}).encode()
        tool = json.dumps({"jsonrpc": "2.0", "id": 2, "method": "tools/call"}).encode()
        self.assertEqual((await self._request(middleware, body=setup))[0]["status"], 200)
        self.assertEqual((await self._request(middleware, body=tool))[0]["status"], 200)
        self.assertEqual((await self._request(middleware, body=tool))[0]["status"], 429)

    async def test_hosted_deployment_cannot_use_loopback_admission_bypass(self):
        async def inner(scope, receive, send):
            await send({"type": "http.response.start", "status": 200, "headers": []})
            await send({"type": "http.response.body", "body": b"ok"})

        middleware = MCPAdmissionMiddleware(
            inner,
            controller=MCPAdmissionController(
                burst_limit=1,
                burst_window_seconds=10,
                minute_limit=10,
                max_concurrency=2,
            ),
            log_rejections=False,
        )
        middleware.bypass_loopback = True
        with mock.patch.dict(os.environ, {"DEPLOYMENT": "production"}, clear=False):
            first = await self._request(middleware, client_host="127.0.0.1")
            second = await self._request(middleware, client_host="127.0.0.1")
        self.assertEqual(first[0]["status"], 200)
        self.assertEqual(second[0]["status"], 429)


if __name__ == "__main__":
    unittest.main()
