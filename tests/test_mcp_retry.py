"""Check retry advice against the active windows without sending hosted traffic."""
import json
from types import SimpleNamespace
from unittest.mock import patch

import pytest
from starlette.requests import Request

from mapmover.routes import mcp
from mapmover.security import SlidingWindowRateLimiter


@pytest.mark.parametrize("limit,window,interval", [(10, 60, 6), (60, 60, 1), (4, 15, 4), (120, 60, 1)])
def test_tool_rate_advice_tracks_policy(monkeypatch, limit, window, interval):
    req = Request({"type": "http", "headers": [], "client": ("203.0.113.1", 1)})
    monkeypatch.setattr(mcp, "_trusted_artifact_access", lambda _: (None, None))
    monkeypatch.setattr(mcp, "is_local_loopback_request", lambda _: False)
    monkeypatch.setattr(mcp, "_resolve_caller_rate_tier", lambda _: "free")
    monkeypatch.setattr(mcp, "request_caller_identity", lambda *a, **kw: SimpleNamespace(binding="sample"))
    monkeypatch.setattr(mcp, "_tool_rate_limit_for_tier", lambda *args: (limit, window))
    with patch.object(mcp.rate_limiter, "check", return_value=(False, 7)):
        response = mcp._live_tool_rate_limit_response(req, "resolve_point", 42)
    body = json.loads(response.body)
    assert response.status_code == 429 and body["id"] == 42
    error = body["error"]
    assert error["data"]["suggested_interval_seconds"] == interval
    assert error["data"]["limit_scope"] == req.state.analytics_metadata["limit_scope"] == "caller_tool"
    assert "one request at a time" in error["message"]
    assert error["data"]["retry_after"] == int(response.headers["Retry-After"]) == 7
    assert "Wait 7 seconds" in error["message"]
    assert error["data"]["limit"] == limit and error["data"]["window_seconds"] == window


def test_caller_delay_rounds_up_without_changing_window():
    limiter = SlidingWindowRateLimiter()
    with patch("mapmover.security.time.time", side_effect=[100, 101.4, 109.99, 110]):
        assert limiter.check("a", 1, 10) == (True, 0)
        assert limiter.check("a", 1, 10) == (False, 9)
        assert limiter.check("a", 1, 10) == (False, 1)
        assert limiter.check("a", 1, 10) == (True, 0)


@pytest.mark.parametrize("surface,path", [("agent_api_mcp", "/mcp/free/geography"), ("server_safety", "/mcp")])
def test_surface_limit_uses_effective_policy(surface, path):
    from app import _rate_limit_response
    response = _rate_limit_response(surface, 1, path, policy=(30, 60))
    body = json.loads(response.body)
    assert response.status_code == 429 and response.headers["Retry-After"] == "1"
    assert "Wait 1 second before retrying" in body["error"]
    assert body["suggested_interval_seconds"] == 2
    assert body["limit_scope"] == "request_window"


@pytest.mark.parametrize("code,details,reason", [
    ("query_capacity_busy", {}, "server_busy"),
    ("rate_limited", {"scope": "caller"}, "server_busy"),
    ("rate_limited", {"retry_after": 9}, "rate_limited"),
])
def test_tool_errors_do_not_ask_for_argument_corrections(code, details, reason):
    result = mcp.normalize_data_tool_error("get_data", {"error": {
        "code": code, "details": details, "retry_hint": "Wait before trying again.",
    }}, status_code=429)
    data = mcp._tool_result(result, is_error=True)["structuredContent"]
    assert data["guidance"]["action"] == "wait_then_retry"
    assert data["clarification"]["reason"] == reason
    if reason == "server_busy":
        assert data["limit_scope"].endswith("_concurrency")
        assert data["next_step"]["action"] == "wait_for_capacity"
        assert "retry_after_seconds" not in data["next_step"]
    if "retry_after" in details:
        assert "Wait 9 seconds" in data["guidance"]["message"]
        assert data["next_step"]["retry_after_seconds"] == 9


@pytest.mark.parametrize("code,status,action,reason", [
    ("result_too_large", 400, "reduce_query_scope", "request_too_large"),
    ("query_timeout", 504, "reduce_query_scope", "server_timeout"),
    ("internal_error", 500, "report_failure", "service_failure"),
    ("remote_provider_busy", 503, "wait_then_retry", "server_busy"),
])
def test_failed_queries_have_specific_recovery(code, status, action, reason):
    error = {"code": code, "message": "Query failed."}
    if code == "remote_provider_busy":
        error["details"] = {"retry_after": 17}
    result = mcp.normalize_data_tool_error("get_data", {"error": error}, status_code=status)
    body = mcp._tool_result(result, is_error=True)
    assert body["isError"]
    data = body["structuredContent"]
    assert data["guidance"]["action"] == action
    assert data["clarification"]["reason"] == reason
    if code == "remote_provider_busy":
        assert data["next_step"]["retry_after_seconds"] == 17
        assert "Wait 17 seconds" in data["guidance"]["message"]
    else:
        assert data["next_step"]["action"] == action
        assert "retry_after" not in data


@pytest.mark.parametrize("timeout", [True, False])
def test_catalog_failure_distinguishes_busy_from_timeout(timeout):
    exc = (mcp.MCPExecutionTimeoutError("timeout", timeout_seconds=30) if timeout
           else mcp.MCPExecutionCapacityError("busy"))
    request = SimpleNamespace(state=SimpleNamespace())
    error = json.loads(mcp._catalog_execution_error(7, exc, request=request).body)["error"]
    assert request.state.analytics_metadata["mcp_outcome"] == ("execution_timeout" if timeout else "server_capacity")
    assert error["code"] == -32000
    assert ("timed out" if timeout else "busy") in error["message"]
    assert "stop" in error["message"]
    assert error["data"]["retry_after"] == (5 if timeout else 2)


def test_unexpected_failure_does_not_invite_argument_changes():
    data = mcp._tool_result({"error": {"code": "resolve_failed", "message": "Lookup failed."}},
                            is_error=True)["structuredContent"]
    assert data["guidance"]["action"] == "report_failure"
    assert data["clarification"]["reason"] == "service_failure"
    assert "retry_after" not in data


@pytest.mark.parametrize("first,second", [("geography", "geometry"), ("geometry", "geography")])
def test_free_geometry_paths_share_tool_budget(monkeypatch, first, second):
    monkeypatch.setattr(mcp, "rate_limiter", SlidingWindowRateLimiter())
    monkeypatch.setattr(mcp, "_tool_rate_limit_for_tier", lambda *args: (1, 60))
    monkeypatch.setattr(mcp, "_trusted_artifact_access", lambda _: (None, None))

    def check(scope):
        req = Request({"type": "http", "path": "/mcp/free/" + scope,
                       "headers": [], "client": ("203.0.113.1", 1)})
        req.state.mcp_facade_pack_id = "free/" + scope
        return mcp._live_tool_rate_limit_response(req, "resolve_point", 1)

    assert check(first) is None
    assert check(second).status_code == 429


@pytest.mark.parametrize("code", ["reference_route_unavailable", "shape_provenance_unavailable", "shape_unavailable"])
def test_missing_server_artifact_is_not_bad_input(code):
    data = mcp._tool_result({"error": {"code": code}}, is_error=True)["structuredContent"]
    assert data["guidance"]["action"] == "report_failure"
    assert data["clarification"]["reason"] == "service_failure"
