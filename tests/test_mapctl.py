"""The Mapping CLI must produce URLs accepted by the shared Explore router."""

import base64
import importlib.util
import json
from pathlib import Path

import pytest


MODULE_PATH = Path(__file__).resolve().parents[1] / "tools" / "mapping" / "mapctl.py"
SPEC = importlib.util.spec_from_file_location("mapctl", MODULE_PATH)
mapctl = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(mapctl)


def test_pack_default_uses_existing_route():
    assert mapctl.build_view_url("http://127.0.0.1:7000", pack_id="earthquakes") == (
        "http://127.0.0.1:7000/?pack=earthquakes"
    )


def test_metric_view_uses_shared_share_state():
    url = mapctl.build_view_url(
        "http://127.0.0.1:7000", pack_id="factbook", source_id="world_factbook",
        metric="population", geo_level="admin_0", year_start=1990, year_end=2025,
    )
    encoded = url.split("?state=", 1)[1]
    state = json.loads(base64.urlsafe_b64decode(encoded + "=" * (-len(encoded) % 4)))
    assert state == {
        "v": 1, "lane": "explore", "overlays": [],
        "loads": [{
            "kind": "source", "source_id": "world_factbook", "pack_id": "factbook",
            "mode": "metrics", "metric": "population", "geo_level": "admin_0",
            "year_start": 1990, "year_end": 2025,
        }],
    }


def test_metric_requires_source_id():
    with pytest.raises(ValueError, match="source-id"):
        mapctl.build_view_url("http://127.0.0.1:7000", pack_id="factbook", metric="population")


def _response(payload, media_type="application/msgpack"):
    from email.message import Message
    from io import BytesIO

    response = BytesIO(payload)
    response.headers = Message()
    response.headers["Content-Type"] = media_type
    return response


def test_status_requires_mapping_catalog(monkeypatch):
    import msgpack

    responses = iter([_response(b"<html>", "text/html"), _response(msgpack.packb({"packs": []}))])
    monkeypatch.setattr(mapctl.urllib.request, "urlopen", lambda *a, **kw: next(responses))
    assert mapctl.main(["status"]) == 1
    assert mapctl.main(["status"]) == 0


def test_ask_uses_browser_transport(monkeypatch):
    from mapmover.msgpack_transport import encode_stream_frame
    import msgpack

    def respond(request, timeout):
        assert request.get_header("Content-type") == "application/msgpack"
        assert msgpack.unpackb(request.data)["query"] == "test"
        return _response(encode_stream_frame({"stage": "loading"}) +
                         encode_stream_frame({"stage": "complete", "result": {"type": "data"}}))

    monkeypatch.setattr(mapctl.urllib.request, "urlopen", respond)
    assert mapctl.ask("http://localhost", "test") == {"type": "data"}


@pytest.mark.parametrize("payload", [b"abc", (8).to_bytes(4, "big") + b"abc"])
def test_reject_truncated_chat_stream(payload):
    with pytest.raises(ValueError, match="Truncated"):
        list(mapctl.stream_events(_response(payload)))
