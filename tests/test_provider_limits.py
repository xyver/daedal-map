"""Provider budgets apply across users, including independent small queries."""
import asyncio
from datetime import datetime, timezone
from email.utils import format_datetime
import json
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
import requests

from contracts.mcp_data_contract import normalize_data_tool_error
from mapmover.dataset_query_service import execute_query_dataset_payload
from mapmover.runtime import gdex, nasa_power, provider_limits as limits


def test_interval_and_independent_provider_queues(monkeypatch):
    fake = SimpleNamespace(monotonic=lambda: 100, sleep=Mock())
    monkeypatch.setattr(limits, "time", fake)
    first = limits.ProviderGate(1)
    other = limits.ProviderGate(2.5)
    with first.slot():
        pass
    with first.slot():
        first.cooldown("60")
    fake.sleep.assert_called_once_with(1)
    with pytest.raises(limits.ProviderBusy) as error:
        with first.slot():
            pytest.fail("cooldown bypassed")
    assert error.value.seconds == 60
    with other.slot():
        pass
    assert limits.retry_seconds("invalid") == 60


def test_http_date_retry_after(monkeypatch):
    monkeypatch.setattr(limits, "time", SimpleNamespace(time=lambda: 100))
    assert limits.retry_seconds(format_datetime(datetime.fromtimestamp(190, timezone.utc))) == 90


def test_busy_provider_does_not_start_second_download():
    gate = limits.ProviderGate(0)
    with gate.slot(), pytest.raises(limits.ProviderBusy):
        with gate.slot():
            pytest.fail("concurrent call")


@pytest.mark.parametrize("provider", [gdex, nasa_power])
def test_429_stops_following_requests_across_different_urls(provider, monkeypatch):
    monkeypatch.setattr(provider, "_GATE", limits.ProviderGate(0))
    response = requests.Response()
    response.status_code = 429
    response.headers["Retry-After"] = "120"
    response._content_consumed = True
    get = Mock(return_value=response)
    monkeypatch.setattr(requests, "get", get)
    for url in ("a", "b"):
        if provider == gdex:
            with pytest.raises(limits.ProviderBusy) as exc:
                gdex.fetch(url)
            assert exc.value.seconds == 120
        else:
            with pytest.raises(nasa_power.PowerUnavailable) as exc:
                nasa_power._fetch({"url": url}, None, set())
            assert exc.value.retry_after == 120
    assert get.call_count == 1


def test_gdex_http_failure_retains_diagnostics_and_action(monkeypatch):
    async def fail(*args, **kwargs):
        raise gdex.ProviderFailure("upstream_http", 503)
    monkeypatch.setattr("mapmover.dataset_query_service.run_mcp_blocking", fail)
    response = asyncio.run(execute_query_dataset_payload(SimpleNamespace(), {"pack_id": gdex.PACK}))
    assert response.status_code == 503
    payload = normalize_data_tool_error("get_data", json.loads(response.body), status_code=503)
    assert payload["error"]["details"] == {"stage": "upstream_http", "upstream_status": 503}
    assert payload["next_step"]["action"] == "retry_source_query"
    assert "rows" not in payload


def test_gdex_verified_host_for_downloads_and_handoff():
    fields = [field for _, group in gdex.FAMILIES.values() for field in group.values()]
    assert len(fields) == 17
    assert all(field.url(2020).startswith("https://tds.k8s.ucar.edu/thredds/dodsC/files/d633001/")
               for field in fields)
    assert gdex.BASE.format(y=2020) == gdex.FAMILIES[gdex.SOURCE][1][gdex.METRIC].url(2020)


@pytest.mark.parametrize("pack", ["currency_fx", "cmip6", "global_building_atlas"])
@pytest.mark.parametrize("failure,expected,action,outcome", [
    ("busy", "query_capacity_busy", "wait_then_retry", "server_capacity"),
    ("timeout", "query_timeout", "wait_then_retry", "execution_timeout"),
    ("failure", "remote_unavailable", "report_failure", "provider_failure"),
])
def test_index_lookup_recovery_is_consistent(monkeypatch, pack, failure, expected, action, outcome):
    from mapmover import dataset_query_service as service
    from mapmover.logging_analytics import mcp_outcome

    async def fail(*args, **kwargs):
        if failure == "busy":
            raise service.MCPExecutionCapacityError("busy")
        if failure == "timeout":
            raise service.MCPExecutionTimeoutError("timeout")
        raise RuntimeError("internal details")

    monkeypatch.setattr(service, "run_mcp_blocking", fail)
    response = asyncio.run(execute_query_dataset_payload(SimpleNamespace(), {"pack_id": pack}))
    body = json.loads(response.body)
    data = normalize_data_tool_error("get_data", body, status_code=response.status_code)
    assert data["error"]["code"] == expected
    assert mcp_outcome(expected, body) == outcome
    assert data["guidance"]["action"] == action
    assert "internal details" not in str(data)
    if failure == "failure":
        assert "retry" not in str(data).lower()
    else:
        assert "stop here" not in str(data).lower()
        assert "retry" in str(data).lower()
