import duckdb
import pytest

from contracts.disaster_estimates import declare_estimates, summarize
from contracts.disaster_results import validate_source, DISASTER_PACKS
from contracts.mcp_discovery import source_metric_records
from mapmover.runtime import event_payload_service as detail
from mapmover import api_query_runtime as api


def estimate(*items):
    return summarize("loss", items, primary_source="a", event_id="e", scope="direct", unit="people")


A = dict(event_id="e", source="a", scope="direct", unit="people", value=0,
         state="reported", citation="catalog A", approved=True)
B = dict(A, source="b", value=25, citation="catalog B", approximate=True)


def test_estimate_boundaries():
    assert estimate(A, B)["loss"] == 0
    assert estimate(A, dict(B, value=0))["loss_status"] == "agreed"
    assert estimate(A)["loss_status"] == "single"
    for state in ("unknown", "missing"):
        absent = dict(A, value=None, state=state)
        assert estimate(absent)["loss_min"] is None
        assert estimate(absent, B)["loss"] is None
        assert estimate(absent, B)["loss_min"] == 25
        assert estimate(absent, B)["loss_source_count"] == 1
    for change in (dict(scope="combined"), dict(unit="USD"), dict(event_id="other"),
                   dict(source="a"), dict(approved=False), dict(value=float("nan"))):
        with pytest.raises(ValueError):
            estimate(A, dict(B, **change))


@pytest.mark.parametrize("pack", sorted(DISASTER_PACKS))
def test_estimates_are_optional_and_numeric(pack, tmp_path, monkeypatch):
    source = "future_events"
    row = dict(event_id="e", **estimate(A, B))
    rules = dict(version=1, source_id=source, scopes={}, codes={}, evidence={})
    meta = declare_estimates(dict(source_id=source, source_role="events",
                                 metrics={"loss": dict(unit="people", value_type="integer")}, disaster_results=rules),
                             "loss", scope="direct", primary_policy="Use catalog A")
    metrics, rules = meta["metrics"], meta["disaster_results"]
    assert "loss_status" in meta["filterable_fields"] and "loss_max" in meta["sortable_fields"]
    validate_source(meta, set(row))
    assert source_metric_records(meta, meta)["loss"]["estimate_fields"]["max"] == "loss_max"
    path = tmp_path / "events.parquet"
    with duckdb.connect() as db:
        db.sql("SELECT " + ", ".join(f"? AS {k}" for k in row), params=list(row.values())).write_parquet(str(path))
    monkeypatch.setattr(api, "get_source_parquet_path", lambda _: path)
    spec = api.ApiSourceSpec(source, pack, path.name, "single_source_events", "loc_id",
                             None, None, {}, set(metrics), set(metrics), disaster_results=rules)
    for field, count in (("loss_max", 1), ("loss_min", 0)):
        assert len(api.execute_dataset_query(spec, select_columns=["loss"], compare_filters=[(field, ">", 10)])) == count
    candidate = dict(pack_id=pack, source_id=source)
    monkeypatch.setattr(detail, "_get_exact_event_candidates", lambda *a, **kw: [candidate])
    monkeypatch.setattr(detail, "_resolve_exact_event_parquet_for_candidate", lambda _: (path, meta))
    for include in ([], ["estimates"]):
        result = detail.get_event_payload("e", pack_id=pack, source_id=source, include=include)
        event = result["event"]
        assert event["loss_status"] == "conflicting" and event["loss_min"] == 0 and event["loss_max"] == 25
        assert "loss_estimates_json" not in event
        assert ("estimates" in result) == bool(include)
        if include:
            assert result["estimates"]["loss"]["observations"][1]["approximate"] is True
