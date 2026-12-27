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
