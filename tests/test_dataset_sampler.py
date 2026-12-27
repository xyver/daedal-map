"""Offline checks for the hosted get_data sample boundary."""
import json

from mapmover import dataset_query_service as service
from mapmover.resource_policy import request_resources
from test_typed_dataset_query import query  # noqa: F401 - installed SQL fixture


def test_sample_stops_at_last_permitted_page(query, monkeypatch):
    monkeypatch.setattr(service, "_HOSTED_MAX_OFFSET", 1)
    first = query({}, limit=1)
    assert first["next_offset"] == first["next_step"]["offset"] == 1
    assert first["next_step"]["action"] == "continue_sample"
    assert "account or paid" in first["next_step"]["message"]
    last = query({}, limit=1, offset=1)
    assert last["truncated"] and last["next_offset"] is None
    step = last["next_step"]
    assert step["sample_limit_reached"] and step["action"] == "review_access_options"
    assert "offset" not in step and "tool" not in step
    assert "Stop paging" in step["message"] and "local tools" in step["message"]
    assert any(w["message"] == step["message"] for w in last["warnings"])
    with request_resources(local=True):
        local = query({}, limit=1, offset=1)
        assert local["next_offset"] == 2 and "next_step" not in local
        end = query({}, limit=1, offset=2)
        assert not end["truncated"] and "next_step" not in end


def test_hosted_offset_guard_is_inclusive(query):
    assert query({}, limit=1, offset=10000)["next_offset"] is None
    rejected = query({}, limit=1, offset=10001)
    assert rejected.status_code == 400
    error = json.loads(rejected.body)["error"]
    assert error["code"] == "invalid_offset"
    assert error["details"]["max_offset"] == 10000
    assert "Stop paging" in error["retry_hint"]
