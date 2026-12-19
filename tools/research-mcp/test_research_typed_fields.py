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
