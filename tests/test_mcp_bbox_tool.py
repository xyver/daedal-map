"""The public MCP viewport contract routes one rectangle to the shared runtime."""
from __future__ import annotations

from unittest import mock

from fastapi import FastAPI
from fastapi.testclient import TestClient

from mapmover.routes.mcp import router


def _call(client, arguments):
    return client.post("/mcp/geography", json={
        "jsonrpc": "2.0", "id": "bbox-test", "method": "tools/call",
        "params": {"name": "resolve_bbox", "arguments": arguments},
    }).json()


def test_bbox_mcp_validates_then_dispatches_one_rectangle():
    app = FastAPI()
    app.include_router(router)
    client = TestClient(app)
    corners = [{"lat": 0, "lon": 0}, {"lat": 0, "lon": 1},
               {"lat": 1, "lon": 0}, {"lat": 1, "lon": 1}]
    with mock.patch("mapmover.routes.mcp._live_tool_rate_limit_response", return_value=None), \
            mock.patch("mapmover.routes.mcp.run_mcp_blocking", new_callable=mock.AsyncMock) as run:
        run.return_value = {"bbox": {"west": 0, "south": 0, "east": 1, "north": 1},
                            "best_match": None, "matches_by_admin_level": {"0": [], "1": [], "2": []}}
        success = _call(client, {"corners": corners})
        assert success["result"]["structuredContent"]["bbox"]["east"] == 1
        assert success["result"]["structuredContent"]["request_id"].startswith("mcp-resolve_bbox-")
        assert run.await_count == 1
        failure = _call(client, {"corners": corners[:2]})
        assert failure["result"]["structuredContent"]["error"]["code"] == "invalid_bbox"
        assert run.await_count == 1
        deep = _call(client, {"corners": corners, "shallow_loc_id": "CAN-NT"})
        assert deep["result"]["structuredContent"]["error"]["code"] == "bbox_contract_violation"
        deep = client.post("/mcp/geography", json={"jsonrpc": "2.0", "id": "bbox-deep",
                                                 "method": "tools/call", "params": {
                                                     "name": "resolve_deep_bbox",
                                                     "arguments": {"corners": corners, "shallow_loc_id": "CAN-NT"}}}).json()
        assert deep["result"]["structuredContent"]["bbox"]["east"] == 1
        assert run.await_count == 2


def test_point_request_ids_are_server_opaque_not_jsonrpc_ids():
    app = FastAPI()
    app.include_router(router)
    client = TestClient(app)

    def call(tool_name, rpc_id):
        return client.post("/mcp/geography", json={
            "jsonrpc": "2.0", "id": rpc_id, "method": "tools/call",
            "params": {"name": tool_name, "arguments": {"lat": 1, "lon": 2}},
        }).json()["result"]["structuredContent"]

    with mock.patch("mapmover.routes.mcp._live_tool_rate_limit_response", return_value=None):
        shallow = call("resolve_point", "caller-visible-rpc-id")
        deep = call("resolve_deep_point", "another-rpc-id")

    assert shallow["error"]["code"] == "point_scope_required"
    assert shallow["request_id"].startswith("mcp-resolve_point-")
    assert shallow["request_id"] != "caller-visible-rpc-id"
    assert deep["error"]["code"] == "invalid_shallow_loc_id"
    assert deep["request_id"].startswith("mcp-resolve_deep_point-")
    assert deep["request_id"] != "another-rpc-id"


def test_bbox_country_scope_routes_directly_to_country_bank_and_help_lists_scopes():
    app = FastAPI()
    app.include_router(router)
    client = TestClient(app)
    corners = [{"lat": 0, "lon": 0}, {"lat": 0, "lon": 1},
               {"lat": 1, "lon": 0}, {"lat": 1, "lon": 1}]
    with mock.patch("mapmover.routes.mcp._live_tool_rate_limit_response", return_value=None), \
            mock.patch("mapmover.routes.mcp._published_country_scopes", return_value=["CAN", "USA"]), \
            mock.patch("mapmover.routes.mcp.run_mcp_blocking", new_callable=mock.AsyncMock) as run:
        run.return_value = {"scope_id": "CAN", "best_match": {"loc_id": "CAN-NT-6101"}}
        result = _call(client, {"corners": corners, "scope_id": "CAN"})
        assert result["result"]["structuredContent"]["best_match"]["loc_id"] == "CAN-NT-6101"
        assert run.await_args.args[1].__name__ == "resolve_country_shallow_bbox"
        assert run.await_args.args[3] == "CAN"
        rejected = _call(client, {"corners": corners, "scope_id": "MEX"})
        assert rejected["result"]["structuredContent"]["error"]["code"] == "invalid_bbox_scope"
        for tool_name in ("resolve_point", "resolve_bbox"):
            help_result = client.post("/mcp/geography", json={
                "jsonrpc": "2.0", "id": tool_name, "method": "tools/call",
                "params": {"name": "get_tool_help", "arguments": {"tool_name": tool_name}},
            }).json()
            assert help_result["result"]["structuredContent"]["country_scopes"] == ["CAN", "USA"]


def test_dated_bbox_routes_to_temporal_country_and_rejects_global_date():
    app = FastAPI()
    app.include_router(router)
    client = TestClient(app)
    corners = [{"lat": 0, "lon": 0}, {"lat": 0, "lon": 1},
               {"lat": 1, "lon": 0}, {"lat": 1, "lon": 1}]
    with (mock.patch("mapmover.routes.mcp._live_tool_rate_limit_response", return_value=None),
          mock.patch("mapmover.routes.mcp._published_country_scopes", return_value=["CAN"]),
          mock.patch("mapmover.runtime.temporal_admin_point_query._catalog_index", return_value=("index/manifest.json", "sha")),
          mock.patch("mapmover.routes.mcp.run_mcp_blocking", new_callable=mock.AsyncMock) as run):
        run.return_value = {"scope_id": "CAN", "as_of": "2021-06-01", "best_match": None}
        result = _call(client, {"corners": corners, "scope_id": "CAN", "as_of": "2021-06-01"})
        assert result["result"]["structuredContent"]["as_of"] == "2021-06-01"
        assert run.await_args.kwargs["as_of"] == "2021-06-01"
        assert run.await_args.args[1].__name__ == "resolve_bbox"
        rejected = _call(client, {"corners": corners, "as_of": "2021-06-01"})
        assert rejected["result"]["structuredContent"]["error"]["code"] == "temporal_bbox_scope_unavailable"
        assert run.await_count == 1


def test_dated_deep_bbox_routes_to_temporal_owner():
    app = FastAPI()
    app.include_router(router)
    client = TestClient(app)
    corners = [{"lat": 0, "lon": 0}, {"lat": 0, "lon": 1},
               {"lat": 1, "lon": 0}, {"lat": 1, "lon": 1}]
    with (mock.patch("mapmover.routes.mcp._live_tool_rate_limit_response", return_value=None),
          mock.patch("mapmover.runtime.family_point_resolution.shallow_scope", return_value=("CAN", "CAN-BC", None)),
          mock.patch("mapmover.runtime.temporal_admin_deep_query._catalog_deep_index", return_value=("index/manifest.json", "sha")),
          mock.patch("mapmover.routes.mcp.run_mcp_blocking", new_callable=mock.AsyncMock) as run):
        run.return_value = {"shallow_loc_id": "CAN-BC", "as_of": "2021-06-01", "best_match": None}
        result = client.post("/mcp/geography", json={"jsonrpc": "2.0", "id": "deep-date",
            "method": "tools/call", "params": {"name": "resolve_deep_bbox",
            "arguments": {"corners": corners, "shallow_loc_id": "CAN-BC", "as_of": "2021-06-01"}}}).json()
        assert result["result"]["structuredContent"]["as_of"] == "2021-06-01"
        assert run.await_args.args[2:4] == ("CAN", "CAN-BC")
        assert run.await_args.kwargs["as_of"] == "2021-06-01"
