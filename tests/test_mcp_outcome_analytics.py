"""Compare the emitted envelope and the usage event without external calls."""
from unittest.mock import AsyncMock, patch

from fastapi import FastAPI
from fastapi.testclient import TestClient
import pytest

from mapmover.routes import mcp
from mapmover.mcp_execution import MCPExecutionCapacityError


@pytest.fixture
def calls():
    app = FastAPI()
    app.include_router(mcp.router)
    with (TestClient(app) as client,
          patch.object(mcp, "_live_tool_rate_limit_response", return_value=None),
          patch.object(mcp, "log_api_query_event") as ledger):
        def call(tool, arguments, path="/mcp/free"):
            ledger.reset_mock()
            response = client.post(path, json={"jsonrpc": "2.0", "method": "tools/call", "id": 1,
                                               "params": {"name": tool, "arguments": arguments}})
            assert response.status_code == 200
            ledger.assert_called_once()
            event = ledger.call_args.kwargs
            assert event["source_id"] == tool
            return response.json(), event
        yield call


@pytest.mark.parametrize("path", ["/mcp/free", "/mcp/free/research", "/mcp/geometry"])
def test_help_envelope(calls, path):
    body, event = calls("get_tool_help", {}, path)
    assert body["result"]["structuredContent"]
    assert event["metadata"]["mcp_help_mode"] == "overview"
    assert event["metadata"]["mcp_envelope"] == "result"
    assert event["metadata"]["mcp_rpc_bytes"] > 0
    body, event = calls("get_tool_help", {"tool_name": "private-example-name"}, path)
    assert body["result"]["isError"] and event["error_code"] == "tool_not_found"
    assert event["metadata"]["mcp_envelope"] == "tool_error"
    assert "private-example-name" not in str(event["metadata"])
    body, event = calls("get_tool_help", {"tool_name": "get_catalog", "topic": "overview"}, path)
    assert body["error"]["code"] == -32602 and event["error_code"] == "jsonrpc_-32602"
    assert event["metadata"]["mcp_help_conflict"] and event["decision"] == "deny"
    assert event["metadata"]["mcp_envelope"] == "protocol_error"


@pytest.mark.parametrize("tool", ["resolve_bbox", "resolve_deep_bbox"])
def test_bbox_envelope_and_no_duplicate_on_capacity(calls, tool):
    args = {"corners": [{"lat": lat, "lon": lon} for lat in (0, 1) for lon in (0, 1)]}
    if tool == "resolve_deep_bbox":
        args["shallow_loc_id"] = "CAN-NT"
    with patch.object(mcp, "run_mcp_blocking", new_callable=AsyncMock) as run:
        run.return_value = {"best_match": None, "matches_by_admin_level": {"0": []}}
        body, event = calls(tool, args, "/mcp/geometry")
        assert not body["result"].get("isError") and event["metadata"]["mcp_envelope"] == "result"
        assert event["pack_id"] == mcp.ANALYTICS_PACK_GEOGRAPHY
        assert event["metadata"]["mcp_empty_bbox"] and event["row_count"] == 0
        assert "CAN-NT" not in str(event["metadata"])
        body, event = calls(tool, {"corners": []}, "/mcp/geometry")
        assert body["result"]["isError"] and event["error_code"] == "invalid_bbox"
        assert event["row_count"] == 0
        run.side_effect = MCPExecutionCapacityError("busy")
        body, event = calls(tool, args, "/mcp/geometry")
        assert event["error_code"] == "mcp_execution_capacity"


@pytest.mark.parametrize("path", ["/mcp/free", "/mcp/geometry"])
def test_discovery_distinguishes_baseline_country_from_unknown_scope(calls, path):
    from mapmover.runtime import reference_exchange as rx

    catalog = {"schema_version": 1, "global_admin_baseline": [
        {"country_code": "TST", "geometry_status": "available", "max_admin_level": 2,
         "feature_counts_by_level": {"0": 1, "1": 3}},
        {"country_code": "OFF", "geometry_status": "missing"}]}
    index = {"administrative": {"countries": [], "scopes": ["GLOBAL"]},
             "weather_zone": {"countries": [{"country_code": "ZZZ"}], "scopes": []}}
    with (patch.object(rx, "load_geometry_catalog", return_value=catalog),
          patch.object(rx, "_published_geometry_family_index", return_value=index)):
        def discover(**args):
            body, event = calls("get_geography", args, path)
            assert body["result"]["isError"]
            result = body["result"]["structuredContent"]
            assert event["metadata"]["mcp_geography_recovery"] == result["next_step"]["action"]
            return result

        result = discover(scope_id="tst", year=2011)
        assert result["error"]["details"]["global_baseline"]["max_admin_level"] == 2
        assert result["next_step"]["arguments"] == {"scope_id": "GLOBAL", "family_id": "administrative", "year": 2011}
        for args in [{"scope_id": "OFF"}, {"scope_id": "FAKE"}, {"family_id": "missing"},
                     {"scope_id": "TST", "family_id": "weather_zone"}]:
            result = discover(**args)
            assert "global_baseline" not in result["error"]["details"]
            assert result["next_step"]["arguments"] == {"catalog": "geometry"}
        result = discover(scope_id="GLOBAL", family_id="weather_zone", year=2011)
        assert result["error"]["code"] == "family_not_available_in_scope"
        assert result["next_step"]["arguments"] == {"scope_id": "GLOBAL", "year": 2011}


@pytest.mark.parametrize("code,category", [
    ("mcp_user_concurrency", "caller_concurrency"), ("mcp_conversation_concurrency", "caller_concurrency"),
    ("mcp_queue_full", "server_capacity"), ("mcp_tool_rate_limit", "rate_limit"),
    ("mcp_execution_timeout", "execution_timeout"), ("remote_api_down", "provider_failure"),
])
def test_route_outcome_reaches_existing_hosted_sink(code, category):
    from mapmover import logging_analytics as events
    with (patch.object(events, "_runtime_analytics_disabled", return_value=False),
          patch.object(events, "_append_jsonl"), patch.object(events, "get_hosted_event_sink"),
          patch.object(events, "_submit_background") as submit):
        events.log_route_request_event(method="POST", path="/mcp/free/research", status_code=429,
                                       error_code=code, metadata={"mcp_entry": "directory"})
    event = submit.call_args.kwargs["metadata"]
    assert event["metadata"] == {"mcp_entry": "directory", "mcp_outcome": category}
    assert event["security"]["error_code"] == code


@pytest.mark.parametrize("payload,status,outcome", [
    ({"rows": []}, 200, "empty_result"),
    ({"rows": [], "query_mode": "remote_handoff", "total_items": 1}, 200, None),
    ({"rows": [], "query_mode": "remote_handoff", "total_items": 0}, 200, "empty_result"),
    ({"rows": [{"value": 0}]}, 200, None),
    ({"rows": [{"event_count": 0}], "warnings": [{"code": "no_rows_matched"}]}, 200, "empty_result"),
    ({"error": {"code": "remote_api_down"}}, 503, "provider_failure"),
    ({"error": {"code": "remote_query_unavailable"}, "availability_status": "execution_capacity"}, 503, "server_capacity"),
    ({"error": {"code": "query_timeout"}}, 504, "execution_timeout"),
    ({"error": {"code": "rate_limited", "details": {"scope": "caller"}}}, 429, "caller_concurrency"),
])
def test_dataset_outcome_survives_http_200(payload, status, outcome):
    import asyncio
    from types import SimpleNamespace
    from starlette.responses import JSONResponse
    request = SimpleNamespace(state=SimpleNamespace(analytics_metadata={}))
    args = {"pack_id": "test", "metrics": ["value"], "filters": {"region_ids": ["CAN"]}}
    with patch.object(mcp, "execute_query_dataset_payload", return_value=JSONResponse(payload, status)) as query:
        response = asyncio.run(mcp._execute_paid_tool(request, "get_data", args, 1))
    query.assert_awaited_once()
    assert response.status_code == 200
    assert request.state.analytics_metadata.get("mcp_outcome") == outcome
