"""MessagePack transport for Network's internal browser APIs."""

from __future__ import annotations

import json

import msgpack
from fastapi import Request
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from starlette.exceptions import HTTPException as StarletteHTTPException
from starlette.responses import Response


class MsgpackResponse(Response):
    media_type = "application/msgpack"

    def render(self, content) -> bytes:
        return msgpack.packb(jsonable_encoder(content), use_bin_type=True)


class MsgpackRequestBodies:
    """Decode internal MessagePack bodies before FastAPI validates models."""

    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http" or not scope.get("path", "").startswith("/api/"):
            return await self.app(scope, receive, send)
        headers = dict(scope.get("headers", ()))
        if not headers.get(b"content-type", b"").lower().startswith(b"application/msgpack"):
            return await self.app(scope, receive, send)
        chunks = []
        while True:
            message = await receive()
            if message["type"] != "http.request":
                return await self.app(scope, receive, send)
            chunks.append(message.get("body", b""))
            if not message.get("more_body", False):
                break
        try:
            body = json.dumps(msgpack.unpackb(b"".join(chunks), raw=False)).encode("utf-8")
        except (ValueError, TypeError, msgpack.UnpackException):
            response = MsgpackResponse({"detail": "Invalid MessagePack request body"}, status_code=400)
            return await response(scope, receive, send)
        scope = dict(scope)
        scope["headers"] = [(name, value) for name, value in scope["headers"]
                            if name.lower() not in {b"content-type", b"content-length"}] + [
            (b"content-type", b"application/json"), (b"content-length", str(len(body)).encode("ascii"))]
        delivered = False

        async def decoded_receive():
            nonlocal delivered
            if not delivered:
                delivered = True
                return {"type": "http.request", "body": body, "more_body": False}
            return {"type": "http.request", "body": b"", "more_body": False}

        return await self.app(scope, decoded_receive, send)


async def _http_error(_request: Request, exc: StarletteHTTPException) -> MsgpackResponse:
    return MsgpackResponse({"detail": exc.detail}, status_code=exc.status_code, headers=exc.headers)


async def _validation_error(_request: Request, exc: RequestValidationError) -> MsgpackResponse:
    return MsgpackResponse({"detail": exc.errors()}, status_code=422)


def install_network_transport(app) -> None:
    app.add_middleware(MsgpackRequestBodies)
    app.add_exception_handler(StarletteHTTPException, _http_error)
    app.add_exception_handler(RequestValidationError, _validation_error)
