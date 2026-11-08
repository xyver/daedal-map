"""The app's chat stream returns framed MessagePack through its real route."""

import msgpack
from fastapi import FastAPI
from fastapi.testclient import TestClient

from mapmover.routes.chat import router as chat_router
from mapmover.routes.ops import router as ops_router
import pytest


@pytest.mark.parametrize("path", ["/chat/stream", "/chat/ops/stream"])
def test_chat_stream_uses_msgpack_for_request_and_completion(path):
    app = FastAPI()
    app.include_router(chat_router)
    app.include_router(ops_router)
    with TestClient(app) as client:
        response = client.post(
            path,
            content=msgpack.packb({"query": ""}, use_bin_type=True),
            headers={"Content-Type": "application/msgpack", "Accept": "application/msgpack"},
        )
    assert response.status_code == 200
    assert response.headers["content-type"].startswith("application/msgpack")
    body = response.content
    size = int.from_bytes(body[:4], "big")
    assert size == len(body) - 4
    event = msgpack.unpackb(body[4:], raw=False)
    assert event == {"stage": "complete", "result": {"type": "error", "message": "No query provided"}}
