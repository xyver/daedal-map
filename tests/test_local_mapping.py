"""Desktop viewer registration, MCP dispatch and origin boundary."""
import asyncio
import json

import pytest
from fastapi import HTTPException
from starlette.requests import Request

from mapmover.routes import local_mapping as mapping


def test_local_origin_and_runtime(monkeypatch):
    monkeypatch.setenv("DAEDALMAP_ACCESS_MODE", "local_wrapper")
    monkeypatch.setattr("mapmover.security.local_install_runtime", lambda: True)

    def request(host="127.0.0.1:7000", origin="http://127.0.0.1:7000", peer="127.0.0.1"):
        return Request({"type": "http", "scheme": "http", "client": (peer, 5000),
                        "path": "/mcp/mapping", "method": "POST", "query_string": b"",
                        "headers": [(b"host", host.encode()), (b"origin", origin.encode()),
                                    (b"content-type", b"application/json")]})

    mapping.require_local(request())
    for req in (request(host="example.com"), request(origin="https://example.com"),
                request(peer="192.0.2.1")):
        with pytest.raises(HTTPException):
            mapping.require_local(req)
    monkeypatch.setenv("DAEDALMAP_ACCESS_MODE", "hosted")
    with pytest.raises(HTTPException):
        mapping.require_local(request())


def test_mapping_protocol_and_validation():
    def send(method, **params):
        return asyncio.run(mapping.mapping_mcp({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}))

    assert send("initialize", protocolVersion="2025-06-18")["result"]["protocolVersion"] == "2025-06-18"
    assert len(send("tools/list")["result"]["tools"]) == 6
    for name, args in (("set_map_view", {"longitude": 999, "latitude": 0, "zoom": 1}),
                       ("set_map_time", {"start": "2020-01-01"}), ("get_map_state", {"script": "x"}),
                       ("show_map_data", {"source_id": "https://example.com"})):
        assert send("tools/call", name=name, arguments=args)["error"]["code"] == -32602
    assert send("tools/call", name="get_map_state")["result"]["isError"]


def test_focused_viewer_receives_once_and_must_acknowledge(monkeypatch):
    monkeypatch.setattr(mapping, "viewers", {})

    async def run():
        for key in ("one", "two", "one"):
            await mapping.exchange({"viewer": key, "action": "focus"})
        pending = asyncio.create_task(mapping.mapping_mcp({
            "jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": {"name": "get_map_state"}}))
        command = await asyncio.wait_for(mapping.exchange({"viewer": "one", "action": "poll"}), 1)
        assert not mapping.viewers["two"].ready.is_set()
        assert not mapping.viewers["one"].ready.is_set()
        assert (await mapping.status())["busy"]
        assert "error" in await mapping.dispatch("get_map_state", {})
        reply = {"action": "reply", "id": command["id"], "result": {"zoom": 5}}
        await mapping.exchange({"viewer": "two", **reply})
        assert not pending.done()
        await mapping.exchange({"viewer": "one", **reply})
        result = (await pending)["result"]
        assert json.loads(result["content"][0]["text"]) == {"zoom": 5}
        assert not result["isError"]
        await mapping.exchange({"viewer": "one", "action": "close"})
        assert (await mapping.status())["viewers"] == 1

    asyncio.run(run())
