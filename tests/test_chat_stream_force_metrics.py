"""The streaming Explore route must honor an approved metric warning."""

import asyncio
import msgpack
from types import SimpleNamespace

from starlette.requests import Request

from mapmover.routes import chat as chat_route


def test_body_limit_allows_stream_to_finish(monkeypatch):
    from fastapi import FastAPI
    from starlette.responses import StreamingResponse
    from starlette.testclient import TestClient
    from mapmover.msgpack_transport import encode_stream_frame
    from mapmover.request_body_limit import RequestBodyLimitMiddleware

    monkeypatch.setenv("LOCAL_MAX_REQUEST_BODY_BYTES", "1024")
    app = FastAPI()

    @app.middleware("http")
    async def downstream(request, call_next):
        return await call_next(request)

    @app.post("/chat/stream")
    async def stream(request: Request):
        assert msgpack.unpackb(await request.body(), raw=False) == {"query": "earthquakes"}

        async def frames():
            yield encode_stream_frame({"stage": "starting"})
            await asyncio.sleep(0)
            yield encode_stream_frame({"stage": "complete", "result": {"type": "order"}})

        return StreamingResponse(frames(), media_type="application/msgpack")

    app.add_middleware(RequestBodyLimitMiddleware)
    response = TestClient(app).post("/chat/stream", content=msgpack.packb({"query": "earthquakes"}))
    assert response.status_code == 200
    assert response.content.endswith(encode_stream_frame({"stage": "complete", "result": {"type": "order"}}))


def test_stream_passes_force_metrics_to_finalizer(monkeypatch):
    observed = {}
    body = {"query": "all", "force_metrics": True}
    context = SimpleNamespace(
        trace_id="test-trace", session_id="test-session", frontend_session_id="test-session",
        caller_ctx={}, auth_user=None, catalog_surface="published", qa_suite_metadata={},
        client_ip="127.0.0.1",
    )

    async def decode(_req):
        return body

    async def prepare_context(*_args, **_kwargs):
        return context, None

    async def interpret(**_kwargs):
        class EmptyBus:
            async def drain_until(self, *_args, **_kwargs):
                if False:
                    yield None

        task = asyncio.create_task(asyncio.sleep(0, result={"type": "order", "order": {"items": []}}))
        return EmptyBus(), task

    def finalize(**kwargs):
        observed["force_metrics"] = kwargs["force_metrics"]
        return "order", {"type": "order", "order": {"items": []}}, None

    monkeypatch.setattr(chat_route, "decode_request_body", decode)
    monkeypatch.setattr(chat_route, "prepare_explore_chat_route_context", prepare_context)
    monkeypatch.setattr(chat_route, "prepare_explore_request", lambda **_kwargs: {
        "request_context": {"tutorial_mode": False}, "query": "all",
        "chat_history": [], "hints": {}, "shortcut_payload": None,
    })
    monkeypatch.setattr(chat_route, "anonymous_turn_limit_rejection_payload", lambda **_kwargs: (None, None, None))
    monkeypatch.setattr(chat_route, "anonymous_budget_rejection_payload", lambda *_args: (None, None, None))
    monkeypatch.setattr(chat_route, "register_anonymous_chat_turn", lambda **_kwargs: None)
    monkeypatch.setattr(chat_route, "build_usage_recorder", lambda **_kwargs: SimpleNamespace(flush=lambda: None))
    monkeypatch.setattr(chat_route.explore_orchestrator, "interpret_with_progress", interpret)
    monkeypatch.setattr(chat_route, "build_explore_final_result", finalize)

    async def run():
        request = Request({"type": "http", "method": "POST", "path": "/chat/stream", "headers": []})
        response = await chat_route.chat_stream_endpoint(request)
        return [msgpack.unpackb(chunk[4:], raw=False) for chunk in [
            item async for item in response.body_iterator
        ]]

    events = asyncio.run(run())
    assert observed["force_metrics"] is True
    assert events[-1]["stage"] == "complete"
    assert events[-1]["result"]["type"] == "order"
