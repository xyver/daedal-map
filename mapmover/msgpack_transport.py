"""MessagePack transport for internal Mapping HTTP APIs."""

from __future__ import annotations

from typing import Any

import msgpack
from fastapi import Response


MEDIA_TYPE = "application/msgpack"
STREAM_HEADERS = {"Cache-Control": "no-cache", "X-Accel-Buffering": "no"}


def encode_payload(data: Any) -> bytes:
    return msgpack.packb(data, use_bin_type=True)


def msgpack_response(data: Any, status_code: int = 200, headers: dict | None = None) -> Response:
    return Response(encode_payload(data), media_type=MEDIA_TYPE,
                    status_code=status_code, headers=headers)


def msgpack_error(message: str, status_code: int = 500) -> Response:
    return msgpack_response({"error": message}, status_code)


async def decode_request_body(request) -> Any:
    return msgpack.unpackb(await request.body(), raw=False)


def encode_stream_frame(payload: dict) -> bytes:
    """A big-endian uint32 length followed by exactly one MessagePack object."""
    packed = encode_payload(payload)
    return len(packed).to_bytes(4, "big") + packed


def stage_payload(stage: str, *, message: str | None = None,
                  result: dict | None = None, text: str | None = None,
                  extra: dict | None = None) -> dict:
    payload = {"stage": stage}
    if message is not None:
        payload["message"] = message
    if result is not None:
        payload["result"] = result
    if text is not None:
        payload["text"] = text
    if extra:
        payload["extra"] = extra
        if isinstance(extra.get("map_payload"), dict):
            payload["map_payload"] = extra["map_payload"]
    return payload


def progress_payload(event) -> dict:
    return stage_payload(event.stage, message=event.message,
                         extra=event.extra if event.extra else None)
