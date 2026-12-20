from datetime import date
from hashlib import sha256

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from mapmover.runtime import detail_temporal_mcp, geometry_catalog, loc_id_graph_info, reference_exchange, reference_graph


def _artifact(root, name, rows, **metadata):
    path = root / name
    pq.write_table(pa.Table.from_pylist(rows), path)
    return {"file": name, "sha256": sha256(path.read_bytes()).hexdigest(), **metadata}


def _event(source, target, relationship_type, date_kind, *, succession=False):
    return {
        "source_loc_id": source, "target_loc_id": target,
        "source_name": source, "target_name": target, "relationship_type": relationship_type,
        "relationship_subtype": "test_transition", "valid_from": "2020-06-01",
        "authority": "Fixture authority", "source_release": "https://example.com/notice",
        "source_sha256": "a" * 64, "event_id": f"{source}:{target}",
        "date_kind": date_kind, "succession": succession,
    }


def _route_artifacts(monkeypatch, root, history=None, events=()):
    records = [*events, *([history] if history else [])]
    manifest = {"lifecycle": events, "identity_history": history,
                "output_hashes": {row["file"]: row["sha256"] for row in records}}
    monkeypatch.setattr(reference_graph, "graph_roots_for_loc_id", lambda _: [root])
    monkeypatch.setattr(reference_graph, "_graph_json", lambda _: manifest)
    return manifest


def test_reused_code_reads_only_the_selected_observed_period(tmp_path, monkeypatch):
    loc, target = "CAN-BC-5933-804", "CAN-BC-5933-008"
    history = _artifact(tmp_path, "periods.parquet", [
        dict(loc_id=loc, admin_level=3, observed_years=str(y), first_observed=y, last_observed=y,
             active_from=None, active_to="2010-01-02" if y==2009 else None, geometry_versions=1,
             changed_years="", gaps="", period_names='{"2009":"Hamilton Creek 7"}' if y==2009 else '{"2026":"Antko 21"}')
        for y in (2009,2026)],
        observed_periods={loc:[[2009,2009],[2026,2026]]})
    events = _artifact(tmp_path, "period_edges.parquet", [
        dict(_event(loc,target,"superseded_by","legal",succession=True),
             valid_from="2010-01-02",source_period_start="2009",target_period_start="")],
        semantic_type="administrative_lifecycle_evidence",succession=True)
    _route_artifacts(monkeypatch,tmp_path,history,[events])
    assert not reference_graph.lifecycle_successors(loc)
    assert reference_graph.lifecycle_info(loc)["identity_history"]["observed_name"]=="Antko 21"
    assert reference_graph.lifecycle_info(loc,as_of=date(2009,1,1))["identity_history"]["observed_name"]=="Hamilton Creek 7"
    assert not reference_graph.lifecycle_info(loc)["identity_history"]["code_active_to_exclusive"]
    assert not reference_graph.lifecycle_info(loc,as_of=date(2020,1,1))
    assert reference_graph.lifecycle_successors(loc,as_of=date(2009,1,1))[0]["loc_id"]==target
    assert reference_graph.lifecycle_info(target)["direct_predecessors"][0]["observed_period_start"]==2009
    monkeypatch.setattr(geometry_catalog,"load_geometry_catalog",lambda: {})
    monkeypatch.setattr(loc_id_graph_info,"indexed_public_alias_candidates",lambda _: {})
    monkeypatch.setattr(loc_id_graph_info,"identities",lambda ids,**_: [
        dict(loc_id=loc,name="Antko 21",geography_family="admin_3",admin_level=3)])
    monkeypatch.setattr(detail_temporal_mcp,"coverage",lambda *a,**kw: None)
    monkeypatch.setattr(detail_temporal_mcp,"confirmed_historical_start",lambda *a,**kw: None)
    monkeypatch.setattr(loc_id_graph_info,"relationships_for_loc_id",lambda *a,**kw: [])
    def info(y):
        return loc_id_graph_info.graph_info_items([loc],connection_group="parent",as_of=date(y,1,1))[0]
    assert info(2009)["name"]=="Hamilton Creek 7"
    assert info(2020)["error"]["code"]=="not_found"
    assert info(2026)["name"]=="Antko 21"


def test_public_info_exposes_lifecycle_without_replacing_the_requested_identity(tmp_path, monkeypatch):
    old, current, donor, tract = "USA-AA-001", "USA-AA-002", "USA-AA-003", "USA-AA-001-000100"
    history = _artifact(tmp_path, "history.parquet", [{
        "loc_id": old, "admin_level": 2, "observed_years": "2017,2019",
        "first_observed": 2017, "last_observed": 2019, "active_from": None,
        "active_to": "2020-06-01", "geometry_versions": 2, "changed_years": "2019", "gaps": "2018",
    }])
    events = _artifact(tmp_path, "events.parquet", [
        _event(old, current, "superseded_by", "legal", succession=True),
        _event(donor, current, "contributed_to", "legal"),
        _event(tract, "USA-AA-002-000200", "statistical_crosswalk", "statistical"),
    ], semantic_type="administrative_lifecycle_evidence")
    _route_artifacts(monkeypatch, tmp_path, history, [events])
    monkeypatch.setattr(geometry_catalog, "load_geometry_catalog", lambda: {})
    monkeypatch.setattr(loc_id_graph_info, "indexed_public_alias_candidates", lambda _: {})
    monkeypatch.setattr(loc_id_graph_info, "identities", lambda ids, **_: [
        {"loc_id": loc_id, "name": loc_id, "geography_family": "admin_2", "admin_level": 2}
        for loc_id in ids
    ])
    monkeypatch.setattr(detail_temporal_mcp, "coverage", lambda *args, **kwargs: None)
    monkeypatch.setattr(detail_temporal_mcp, "confirmed_historical_start", lambda *args, **kwargs: None)
    monkeypatch.setattr(loc_id_graph_info, "relationships_for_loc_id", lambda *args, **kwargs: [])

    retired, successor, donor_info, tract_info = loc_id_graph_info.graph_info_items(
        [old, current, donor, tract], connection_group="parent", as_of=date(2019, 1, 1),
    )
    assert retired["loc_id"] == old and "resolved_from_public_alias" not in retired
    assert retired["identity_history"]["observed_years"] == [2017, 2019]
    assert retired["identity_history"]["unobserved_years"] == [2018]
    assert retired["identity_history"]["code_active_from"] is None
    assert retired["identity_history"]["code_active_to_exclusive"] == "2020-06-01"
    assert [row["loc_id"] for row in retired["direct_successors"]] == [current]
    assert [row["loc_id"] for row in successor["direct_predecessors"]] == [old]
    assert retired["direct_successors"][0]["date_kind"] == "legal"
    assert donor_info["lifecycle_transitions"][0]["relationship_type"] == "contributed_to"
    assert "direct_successors" not in donor_info
    assert tract_info["statistical_crosswalks"][0]["source_date"] == "2020-06-01"
    assert "effective_from" not in tract_info["statistical_crosswalks"][0]
    assert "direct_successors" not in tract_info
    assert all(not info["connections"] for info in (retired, successor, donor_info, tract_info))

    monkeypatch.setattr(reference_graph, "relationships_for_loc_id", lambda *args, **kwargs: [])
    notice = reference_exchange.geometry_supersession_notice(old, {"valid_to": "2020-06-01"})
    assert notice["requested_loc_id"] == old
    assert notice["successor_loc_ids"] == [current]
    assert notice["successor_included"] is False and notice["requires_explicit_selection"] is True
    assert notice["relationship_evidence"] == [f"{old}:{current}"]
    assert reference_exchange.geometry_supersession_notice(donor, {"lifecycle_status": "historical"}) is None
    assert reference_exchange.geometry_supersession_notice(tract, {"lifecycle_status": "historical"}) is None


def test_canadian_annexation_successor_shape_is_preserved(tmp_path, monkeypatch):
    source, target = "CAN-QC-001", "CAN-QC-002"
    events = _artifact(tmp_path, "annexations.parquet", [{
        "source_loc_id": source, "target_loc_id": target, "target_name": "Successor",
        "relationship_subtype": "complete_annexation", "valid_from": "2020-06-01",
        "authority": "Fixture authority", "source_release": "Fixture edition",
    }], semantic_type="administrative_lifecycle_evidence")
    _route_artifacts(monkeypatch, tmp_path, events=[events])
    assert reference_graph.lifecycle_successors(source) == [{
        "loc_id": target, "name": "Successor", "relationship_type": "complete_annexation",
        "effective_from": "2020-06-01", "authority": "Fixture authority", "source_release": "Fixture edition",
    }]


def test_lifecycle_mismatched_pin_fails_closed(tmp_path, monkeypatch):
    event = _artifact(tmp_path, "events.parquet", [
        _event("USA-AA-001", "USA-AA-002", "superseded_by", "legal", succession=True),
    ], semantic_type="administrative_lifecycle_evidence")
    manifest = _route_artifacts(monkeypatch, tmp_path, events=[event])
    manifest["output_hashes"][event["file"]] = "b" * 64

    with pytest.raises(reference_graph.ReferenceRouteUnavailable, match="not pinned"):
        reference_graph.lifecycle_info("USA-AA-001")


def test_lifecycle_cloud_route_checks_selected_release_member(tmp_path, monkeypatch):
    event = _artifact(tmp_path, "events.parquet", [
        _event("USA-AA-001", "USA-AA-002", "superseded_by", "code", succession=True),
    ], semantic_type="administrative_lifecycle_evidence")
    _route_artifacts(monkeypatch, tmp_path, events=[event])
    monkeypatch.setattr(reference_graph, "is_cloud_mode", lambda: True)
    monkeypatch.setattr(reference_graph, "DATA_ROOT", tmp_path.parent)

    def selected_member(root, source, digest):
        assert root == tmp_path
        assert source == f"{tmp_path.name}/events.parquet"
        assert digest == event["sha256"]
        return tmp_path / "events.parquet"

    monkeypatch.setattr(reference_graph, "_published_partition_path", selected_member)
    successor, = reference_graph.lifecycle_successors("USA-AA-001")
    assert successor["date_kind"] == "code"


def test_lifecycle_index_entries_stay_out_of_general_relationship_routes(tmp_path, monkeypatch):
    index = tmp_path / reference_graph.PARTITION_INDEXES["relationships"]
    pq.write_table(pa.Table.from_pylist([
        {"path": "events.parquet", "semantic_type": "administrative_lifecycle_evidence",
         "source_family": "admin_2", "evidence_class": "source_temporal_evidence", "strict_parent": False},
        {"path": "parents.parquet", "semantic_type": "strict_parent",
         "source_family": "admin_2", "evidence_class": "admin_spine_parent_column", "strict_parent": True},
    ]), index)
    monkeypatch.setattr(reference_graph, "_partition_source_map", lambda *_: {
        "events.parquet": tmp_path / "events.parquet", "parents.parquet": tmp_path / "parents.parquet",
    })
    routes = reference_graph._relationship_route_records(tmp_path, "admin_2", "source_family")

    assert [row["resolved_path"] for row in routes] == [tmp_path / "parents.parquet"]
