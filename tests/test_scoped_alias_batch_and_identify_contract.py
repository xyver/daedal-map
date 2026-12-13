"""Batched country-scoped alias conversion and the identification output contract."""
from __future__ import annotations

import jsonschema

from contracts.mcp_geometry_contract import geometry_tool_output_schema
from mapmover.runtime import reference_exchange
from mapmover.runtime.reference_identification import identify_reference_system


def test_scoped_alias_batching_requires_route_and_no_relationship_artifact(monkeypatch):
    from mapmover.runtime import reference_graph as graph

    monkeypatch.setattr(graph, "exact_alias_system_route_available", lambda system, iso3: system != "unrouted")
    monkeypatch.setattr(reference_exchange, "_catalog_crosswalks", lambda country_scope: [
        {"execution_strategy": "direct_relationship_artifact", "source_system": "related", "target_system": "x"},
    ])
    cache = {}
    assert reference_exchange._scoped_alias_batchable("usa.census.2023.aiannhce", "USA", cache) is True
    assert reference_exchange._scoped_alias_batchable("unrouted", "USA", cache) is False
    assert reference_exchange._scoped_alias_batchable("related", "USA", cache) is False


def test_scoped_alias_values_resolve_in_one_batched_read(monkeypatch):
    from mapmover.runtime import reference_graph as graph

    calls = []
    monkeypatch.setattr(reference_exchange, "_scoped_alias_batchable", lambda system, iso3, cache: True)
    monkeypatch.setattr(reference_exchange, "_first_crosswalk_artifact", lambda **kwargs: None)
    monkeypatch.setattr(reference_exchange, "resolve_reference",
                        lambda **kwargs: (_ for _ in ()).throw(AssertionError("per-item path used")))

    def aliases(values, *, iso3, reference_system, limit, as_of=None):
        calls.append((tuple(values), iso3, reference_system))
        return [{"external_id": v, "reference_system": reference_system, "loc_id": f"USA-X-{v}"}
                for v in values if v != "9999"]

    monkeypatch.setattr(graph, "identify_aliases", aliases)
    monkeypatch.setattr(graph, "identities", lambda ids: [{"loc_id": i, "family": "f"} for i in ids])
    requests = [{"from_system": "sys.code", "value": v, "iso3": "USA"} for v in ("0010", "0020", "9999")]
    results = reference_exchange.resolve_references_batch(requests)

    assert calls == [(("0010", "0020", "9999"), "USA", "sys.code")]
    assert [r["ok"] for r in results] == [True, True, False]
    assert results[0]["resolved_loc_id"] == "USA-X-0010"
    assert results[2]["error"]["code"] == "reference_alias_not_found"


def test_unambiguous_identification_matches_the_published_output_schema():
    result = identify_reference_system(["01001020100", "06037101110"], expected={"system": "us_census_geoid"})
    assert result["status"] == "matched"
    assert "guidance" not in result and "clarification" not in result
    jsonschema.validate({"request_id": "r", "limit": 100, **result},
                        geometry_tool_output_schema("identify_reference_system"))
