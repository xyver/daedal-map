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
