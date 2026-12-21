"""Research MCP advertises tract comparison and preserves backend evidence."""

import asyncio
import json
import sys
from pathlib import Path
from types import ModuleType

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
sys.path.insert(0, str(Path(__file__).resolve().parent))

import research_bundle


def rpc(method, **params):
    response = asyncio.run(research_bundle.handle_jsonrpc_dict(
        {"jsonrpc": "2.0", "id": 1, "method": method, "params": params},
    ))
    assert response.status_code == 200
    return json.loads(response.body)["result"]


def test_compare_tracts_discovery():
    definition = next(tool for tool in rpc("tools/list")["tools"] if tool["name"] == "compare_tracts")
    assert definition["annotations"]["readOnlyHint"] is True
    schema = definition["inputSchema"]
    assert schema["required"] == ["loc_id", "from_year", "to_year"]
    assert schema["properties"]["from_year"]["enum"] == [2000, 2010, 2020]
    assert schema["properties"]["min_share"]["default"] == 0
    help_result = rpc("tools/call", name="get_tool_help", arguments={"tool_name": "compare_tracts"})
    assert help_result["structuredContent"]["input_schema"] == schema
    assert help_result["structuredContent"]["examples"][0] == {
        "loc_id": "USA-CO-013", "from_year": 2000, "to_year": 2020,
    }


@pytest.mark.parametrize("result", [
    {"ok": True, "groups": [{"from_loc_ids": ["USA-CO-013-000100"]}], "next_offset": 3,
     "sources": [{"title": "Census tract relationship file"}]},
    {"ok": False, "error": {"code": "tract_relationships_unavailable",
                            "message": "Install the USA tract relationship tables."}},
])
def test_compare_tracts_dispatch_returns_unchanged_backend_payload(monkeypatch, result):
    arguments = {"loc_id": "USA-CO-013-000100", "from_year": 2000, "to_year": 2020,
                 "min_share": .1, "offset": 2, "limit": 1}

    def compare_tracts(loc_id, from_year, to_year, **options):
        assert dict(loc_id=loc_id, from_year=from_year, to_year=to_year, **options) == arguments
        return result

    backend = ModuleType("mapmover.runtime.tract_comparisons")
    backend.compare_tracts = compare_tracts
    monkeypatch.setitem(sys.modules, backend.__name__, backend)
    response = rpc("tools/call", name="compare_tracts", arguments=arguments)
    assert response["structuredContent"] == result
    assert response.get("isError", False) is (not result["ok"])
