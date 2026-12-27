"""Typed field discovery and complete-row pagination on downloaded sources."""
import json
import sys
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
sys.path.insert(0, str(Path(__file__).resolve().parent))
import research_mcp_module as research


TEXT = "<b>untrusted</b> " + "a" * 10117


@pytest.fixture
def installed(tmp_path, monkeypatch):
    monkeypatch.setattr("mapmover.storage_mode.get_runtime_mode", lambda: "local")
    directory = tmp_path / "profiles"
    directory.mkdir()
    counts = dict(numeric=1, text=2, date=0, other=0)
    entry = dict(source_id="profiles", pack_id="demo", path="profiles", field_counts=counts,
                 metric_ids=["value", "share", "partner"])
    (tmp_path / "catalog.json").write_text(json.dumps({"sources": [entry]}))
    metadata = dict(
        **entry, data_type="metrics", location_field="loc_id", runtime_primary_file="table.parquet",
        temporal_coverage={"kind": "static"}, row_key=["edition", "native", "ordinal"],
        filterable_fields=["field", "native", "edition", "partner"],
        profile_fields=[{"field": "Land use", "editions": [2026]}],
        metrics={"value": dict(value_type="string", role="narrative"),
                 "partner": dict(value_type="string", role="short_text"),
                 "share": dict(value_type="number", role="measure")},
        dimensions={key: dict(return_in_rows=True, value_type=kind)
                    for key, kind in (("partner", "string"), ("field", "string"), ("note", "string"),
                                      ("edition", "integer"), ("native", "string"), ("ordinal", "integer"))},
    )
    (directory / "metadata.json").write_text(json.dumps(metadata))
    rows = [dict(loc_id=loc, ordinal=i, field="Land use", native=native, edition=2026,
                 value=value, note="source note", partner="FRA", share=share)
            for loc, native, i, value, share in [("CAN", "CA", 2, "A", 4.5), ("CAN", "CA", 1, TEXT, None),
                                                 (None, "XX", 1, "Unbound", None)]]
    pq.write_table(pa.Table.from_pylist(rows), directory / "table.parquet")
    research.set_local_data_source(tmp_path)
    try:
        yield
    finally:
        research.set_local_data_source(None)


def query(metrics=None, **kwargs):
    return research.query_research_source_data(
        source_ids=["profiles"], query=dict(source_id="profiles", metrics=metrics or ["value"], **kwargs))


def test_profile_discovery(installed):
    assert research.get_research_catalog("data")["packs"][0]["field_counts"]["text"] == 2
    match = research.get_research_pack("demo", search="land 2026")
    assert match["profile_matches"] == [
        dict(field="Land use", editions=[2026], metric_id="value", source_id="profiles")]
    source = research.get_research_pack("demo")["pack"]["sources"][0]
    assert "profile_fields" not in source
    assert source["metrics"]["value"]["role"] == "narrative"
    assert "compare" not in source["metrics"]["value"]["supported_operations"]


def test_profile_pages_and_provenance(installed):
    filters = dict(region_ids=["CAN"], equals={"field": ["Land use"], "edition": 2026})
    first = query(filters=filters, limit=1)
    assert first["rows"][0]["value"] == TEXT
    assert first["rows"][0]["row_dimensions"]["note"] == "source note"
    assert first["has_more"] and first["next_offset"] == 1
    second = query(filters=filters, limit=1, offset=first["next_offset"])
    assert second["rows"][0]["row_dimensions"]["ordinal"] == 2
    assert second["next_offset"] is None and not second["truncated"]
    assert first["request_fingerprint"] != second["request_fingerprint"]
    assert query(filters=filters, offset=2)["zero_result_boundary"] is None
    native = query(filters={"equals": {"native": "XX"}})["rows"][0]
    assert native["loc_id"] is None and native["value"] == "Unbound"


def test_typed_validation_and_mixed_query(installed):
    assert query(offset=-1)["error"]["code"] == "invalid_offset"
    assert query(filters={"equals": {"field": "invented"}})["error"]["code"] == "invalid_profile_field"
    compare = {"compare": [{"field": "value", "op": ">", "value": 3}]}
    assert query(filters=compare)["error"]["code"] == "field_not_filterable"
    mixed = query(["share", "partner"], filters={"region_ids": ["CAN"]})["rows"]
    assert len(mixed) == 2 and mixed[0]["share"] is None and mixed[0]["partner"] == "FRA"
    assert "partner" not in mixed[0]["row_dimensions"]
    assert query(["share"])["rows"][0]["share"] == 4.5


def test_direct_research_query_with_optional_corpus(installed):
    args = dict(pack_id="demo", source_id="profiles", metrics=["value"], limit=1,
                filters={"equals": {"native": "XX"}})
    direct = research.call_tool("get_data", args)
    assert direct["rows"][0]["value"] == "Unbound"
    scoped = research.call_tool("get_data", dict(args, allowed_source_ids=["profiles", "other"]))
    assert scoped["rows"] == direct["rows"]
    for changes, code in [
        ({"allowed_source_ids": []}, "invalid_source_boundary"),
        ({"allowed_source_ids": ["other"]}, "source_outside_boundary"),
        ({"source_id": "other"}, "source_outside_pack"),
        ({"pack_id": "other"}, "unknown_pack"),
    ]:
        result = research.call_tool("get_data", {**args, **changes})
        assert result["error"]["code"] == code and not result.get("rows")
    assert research.call_tool("get_data", args)["rows"] == direct["rows"]


def test_installed_research_workflows_share_discovery_and_evidence(installed):
    import asyncio

    def call(name, **args):
        return asyncio.run(research.call_tool_async(name, args))

    pack = call("get_catalog", catalog="data")["packs"][0]["pack_id"]
    assert call("search_research_sources", query="profiles")["matches"][0]["pack_id"] == pack
    source = call("get_research_pack", pack_id=pack)["pack"]["sources"][0]["source_id"]
    pair = {"pack_id": pack, "source_id": source}
    selection = call("prepare_research_corpus", sources=[pair])
    assert selection["sources"] == [pair]
    study = call("ask_research_sources", source_ids=[source], question="What is recorded for Canada?")
    assert selection["allowed_source_ids"] == study["source_ids"] == [source]
    query = dict(source_id=source, metrics=["value"], filters={"region_ids": ["CAN"]}, limit=1)
    direct = call("get_data", pack_id=pack, **query)
    restricted = call("get_data", pack_id=pack, allowed_source_ids=selection["allowed_source_ids"], **query)
    evidence = call("query_research_source_data", source_ids=study["source_ids"], query=query)
    assert direct["rows"] == restricted["rows"] == evidence["rows"]
    assert direct["rows"][0]["value"] == TEXT
    for extra, code in [(dict(pair, source_id="unknown"), "source_not_verified"),
                        (dict(pair, source_id="other", pack_id="absent"), "unknown_pack"),
                        (pair, "duplicate_source")]:
        failed = call("prepare_research_corpus", sources=[pair, extra])
        assert failed["error"]["code"] == code and "allowed_source_ids" not in failed
    assert call("get_data", pack_id=pack, **query)["rows"] == direct["rows"]


def test_research_pack_cannot_widen_an_explicit_source_list(installed):
    query = dict(source_id="profiles", metrics=["value"], limit=1)
    for ids in [[], ["unrelated"]]:
        result = research.query_research_source_data(source_ids=ids, pack_ids=["demo"], query=query)
        assert result["error"]["code"] == "mixed_source_boundary" and not result.get("rows")
    assert research.query_research_source_data(pack_ids=["demo"], query=query)["rows"]


def test_installed_corpus_and_queries_exceed_hosted_limits(installed, monkeypatch):
    import research_bundle
    from contracts.research import MAX_BOUNDARY, boundary_error, prepare_corpus, source_boundary_schema

    ids = ["profiles"] + [f"src{i}" for i in range(MAX_BOUNDARY + 8)]
    catalog = {"packs": [{"pack_id": "demo", "source_ids": ids}]}
    pairs = {"sources": [{"pack_id": "demo", "source_id": sid} for sid in ids]}
    with monkeypatch.context() as context:
        context.setattr(research, "_load_catalog", lambda: catalog)
        prepared = research.call_tool("prepare_research_corpus", pairs)
        assert prepared["allowed_source_ids"] == ids
        assert "error" in research.call_tool("prepare_research_corpus", dict(pairs, local_files=True))

    args = dict(pack_id="demo", source_id="profiles", metrics=["value"], limit=1000000,
                allowed_source_ids=ids, filters={"region_ids": ["CAN"]})
    assert len(research.call_tool("get_data", args)["rows"]) == 2
    assert boundary_error("profiles", ids)["code"] == "invalid_source_boundary"
    assert prepare_corpus(pairs, catalog, lambda row: {"get_data": "free"})["error"]["code"] == "invalid_corpus"
    assert source_boundary_schema()["maxItems"] == MAX_BOUNDARY
    for invalid in [[], ["profiles", "profiles"], ["profiles", "bad id"]]:
        assert boundary_error("profiles", invalid, installed=True)["code"] == "invalid_source_boundary"

    schemas = {tool["name"]: tool["inputSchema"]["properties"] for tool in research_bundle._research_tool_definitions()}
    for name in ["search_research_sources", "resolve_research_corpus_intent", "compare_tracts"]:
        assert "maximum" not in schemas[name]["limit"]
    assert schemas["compare_tracts"]["min_share"]["maximum"] == 1
    assert "maxItems" not in schemas["prepare_research_corpus"]["sources"]
    assert "maxItems" not in schemas["get_data"]["allowed_source_ids"]
