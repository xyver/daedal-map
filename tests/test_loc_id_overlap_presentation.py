from datetime import date

from mapmover.runtime import detail_temporal_mcp, geography_relationships, geometry_catalog, loc_id_graph_info
from mapmover.runtime.relationship_selection import EDITION_SCOPED_OVERLAP, select_measured_edges


PLACE = "USA-IL-PLACE-72000"
COUNTY = "USA-IL-167"
SCHOOL = "USA-IL-UNSD-37080"


def test_effective_electoral_connections_use_selected_identity_dates(monkeypatch):
    old, current, place = "ABC-ELEC-OLD", "ABC-ELEC-NEW", "ABC-01"
    nodes = [{"loc_id": old, "geography_family": "electoral_district", "valid_to": "2025-03-23"},
             {"loc_id": current, "geography_family": "electoral_district", "valid_from": "2025-03-23"}]
    monkeypatch.setattr(loc_id_graph_info, "identities", lambda ids, **_: [n for n in nodes if n["loc_id"] in ids])
    edges = [{"source_loc_id": loc_id, "target_loc_id": place, "source_family": "provider_riding"}
             for loc_id in (old, current)]
    families = {"provider_riding": "electoral_district"}
    select = loc_id_graph_info._select_connection_editions
    historical, = select(edges, place, {"loc_id": place}, families, date(2025, 3, 22))
    assert historical["source_loc_id"] == old and historical["valid_to"] == "2025-03-23"
    active, = select(edges, place, {"loc_id": place}, families, date(2025, 3, 23))
    assert active["source_loc_id"] == current and active["valid_from"] == "2025-03-23"
    assert active["validity_basis"] == "declared_electoral_identity_window"
    assert select([edges[0]], old, nodes[0], families, None) == [historical]


def test_exact_overlap_replaces_undated_legacy_pair_and_uses_shared_containment_tolerance():
    legacy = {"source_loc_id": SCHOOL, "target_loc_id": COUNTY, "relationship_type": "spatial_overlap",
              "intersection_area": 10, "source_area_share": 0.4, "target_area_share": 0.1}
    exact = {**legacy, "source_loc_id": COUNTY, "target_loc_id": SCHOOL,
             "source_area_share": 0.1, "target_area_share": 0.9995,
             "method": "exact_polygon_area_overlap", "relationship_vintage": "county_edition@school_edition"}
    past = {**legacy, "valid_to": "2020-01-01"}
    assert select_measured_edges([legacy, exact, past]) == [exact, past]
    result = geography_relationships._direct_graph_relationship(SCHOOL, COUNTY, [exact])
    assert result["spatial_relation"] == "within"


def test_legacy_measured_edge_has_the_same_id_in_lookup_and_comparison():
    edge = {"source_loc_id": SCHOOL, "target_loc_id": COUNTY, "source_family": "school_district",
            "target_family": "admin_2", "relationship_type": "spatial_overlap",
            "relationship_vintage": "approved_older_edition", "intersection_area": 15.5,
            "source_area_share": 0.5, "target_area_share": 0.1}
    link = loc_id_graph_info._connection(edge, COUNTY)
    comparison = geography_relationships._direct_graph_relationship(SCHOOL, COUNTY, [edge])
    assert link["relationship_id"].startswith("legacy-edge-")
    assert link["relationship_id"] == comparison["graph_evidence"][0]["relationship_id"]
    assert link["relationship_id_basis"] == "selected_graph_measurement"
    assert loc_id_graph_info._connection({**edge, "relationship_type": None}, COUNTY)["relationship_id"] == link["relationship_id"]
    legacy_comparison = geography_relationships._direct_graph_relationship(
        SCHOOL, COUNTY, [{**edge, "relationship_type": None}],
    )
    assert legacy_comparison["spatial_relation"] == "overlaps"
    assert legacy_comparison["graph_evidence"][0]["relationship_id"] == link["relationship_id"]
    assert loc_id_graph_info._connection({**edge, "relationship_id": "authority-edge"}, COUNTY)["relationship_id"] == "authority-edge"
    assert loc_id_graph_info._connection({**edge, "relationship_vintage": None}, COUNTY)["relationship_id"] is None


def test_dated_overlap_prefers_the_exact_requested_admin_edition():
    legacy = {"source_loc_id": SCHOOL, "target_loc_id": COUNTY, "relationship_type": "spatial_overlap",
              "intersection_area": 5, "relationship_vintage": "previous_measurement"}
    exact = {**legacy, "valid_from": "2015-01-01", "valid_to": "2016-01-01",
             "relationship_subtype": EDITION_SCOPED_OVERLAP, "method": "exact_polygon_area_overlap",
             "relationship_vintage": "school_order@county_2015"}
    assert select_measured_edges([legacy, exact], as_of=date(2015, 10, 19)) == [exact]
    assert select_measured_edges([legacy, exact]) == [legacy, exact]


def test_comparison_uses_declared_admin_level_without_inventing_native_id():
    presented = geography_relationships._present_identity(
        {"loc_id": "ABC-01", "family": "admin_1", "admin_level": 1, "native_id": None}, "ABC-01", "ABC-01",
    )
    assert presented["family"] == "administrative"
    assert presented["geography_family"] == "admin_1"
    assert presented["native_id"] is None
    assert presented["native_id_status"] == "not_recorded"


def test_direct_reference_reuses_graph_identity_confirmation(monkeypatch):
    from mapmover.runtime import reference_exchange

    probes = []
    monkeypatch.setattr(reference_exchange, "verify_loc_ids", lambda ids: probes.extend(ids) or set())
    monkeypatch.setattr(reference_exchange, "resolve_loc_id_input", lambda loc_id: {
        "ok": True, "status": "canonical" if loc_id == PLACE else "unchanged", "loc_id": loc_id,
    })

    assert reference_exchange.resolve_reference(from_system="loc_id", value=PLACE)["resolved_loc_id"] == PLACE
    assert probes == []
    unknown = "USA-UNKNOWN"
    assert reference_exchange.resolve_reference(from_system="loc_id", value=unknown)["error"]["code"] == "loc_id_not_found"
    assert probes == [unknown]


def test_admin_parent_group_skips_unrelated_relationship_routes(monkeypatch):
    county = "USA-CT-001"
    captured = {}
    monkeypatch.setattr(geometry_catalog, "load_geometry_catalog", lambda: {})
    monkeypatch.setattr(detail_temporal_mcp, "coverage", lambda *_, **__: None)
    monkeypatch.setattr(loc_id_graph_info, "indexed_public_alias_candidates", lambda _: {})
    monkeypatch.setattr(loc_id_graph_info, "identities", lambda *_args, **_kwargs: [{
        "loc_id": county, "name": "Fairfield County", "geography_family": "admin_2",
        "parent_loc_id": "USA-CT",
    }])

    def read_relationships(loc_id, **kwargs):
        captured.update(kwargs)
        return [{"source_loc_id": county, "target_loc_id": "USA-CT",
                 "source_family": "admin_2", "target_family": "admin_1",
                 "relationship_type": "strict_parent"}]

    monkeypatch.setattr(loc_id_graph_info, "relationships_for_loc_id", read_relationships)
    result = loc_id_graph_info.graph_info_items([county], connection_group="parent")[0]
    assert captured["direction"] == "outgoing" and captured["strict_parent_only"] is True
    assert result["parent_id"] == "USA-CT"
    assert [row["loc_id"] for row in result["connections"]] == ["USA-CT"]


def test_historical_county_parent_uses_selected_identity(monkeypatch):
    county = "USA-CT-001"
    monkeypatch.setattr(geometry_catalog, "load_geometry_catalog", lambda: {})
    monkeypatch.setattr(detail_temporal_mcp, "coverage", lambda *_, **__: None)
    monkeypatch.setattr(loc_id_graph_info, "indexed_public_alias_candidates", lambda _: {})
    monkeypatch.setattr(loc_id_graph_info, "identities", lambda *_args, **_kwargs: [{
        "loc_id": county, "geography_family": "admin_2", "parent_loc_id": "USA-CT",
        "valid_to": "2022-01-01",
    }])
    monkeypatch.setattr(loc_id_graph_info, "relationships_for_loc_id", lambda *_args, **_kwargs: [])

    result = loc_id_graph_info.graph_info_items([county], connection_group="parent", connection_family="admin_1")[0]
    assert result["parent_id"] == "USA-CT"
    parent, = result["connections"]
    assert (parent["loc_id"], parent["relationship_type"], parent["authority"], parent["valid_to"]) == (
        "USA-CT", "strict_parent", "selected_graph_identity", "2022-01-01",
    )
    assert not loc_id_graph_info.graph_info_items([county], connection_group="overlaps")[0]["connections"]
    assert not loc_id_graph_info.graph_info_items([county], connection_group="parent",
                                                 connection_family="admin_2")[0]["connections"]


def test_same_edition_county_partition_reports_no_area_intersection():
    county = {"geography_family": "admin_2", "source_system": "source_series", "source_vintage": "census_2026"}
    result = geography_relationships._admin_spine_relationship("USA-CO-031", "USA-TX-201", county, county)
    assert result["spatial_relation"] == "no_overlap"
    assert result["intersects"] is False
    assert result["intersection_basis"] == "positive_area"


def test_admin_comparison_accepts_the_shared_family_vocabulary():
    global_row = {"geography_family": "administrative", "admin_level": 0}
    country_row = {"family": "admin_0", "admin_level": 0}
    result = geography_relationships._admin_spine_relationship("PER", "FRA", global_row, country_row)
    assert result["hierarchy_relation"] == "separate_admin_trees"
    assert result["decisive"] is False


def test_selected_admin_geometry_can_prove_disjointness_without_a_graph_edge(monkeypatch):
    from pandas import DataFrame
    from shapely.geometry import Polygon, box

    from mapmover.runtime import admin_spine_query

    left = "TST-01"
    right = "TST-02"
    shapes = {
        left: Polygon([(0, 0), (2, 0), (0, 2)]),
        right: Polygon([(2, 2), (2, 0), (0, 2)]),
    }

    def read_rows(_country, ids, columns):
        bounds = ("bbox_min_lon", "bbox_min_lat", "bbox_max_lon", "bbox_max_lat")
        return DataFrame([
            {"loc_id": loc_id, **dict(zip(bounds, shapes[loc_id].bounds)), "geometry": shapes[loc_id].wkb}
            for loc_id in ids
        ])[["loc_id", *columns]]

    monkeypatch.setattr(admin_spine_query, "layout_available", lambda _: True)
    monkeypatch.setattr(admin_spine_query, "load_rows_by_loc_ids", read_rows)
    assert geography_relationships._selected_admin_shape_relationship(left, right) == {
        "relationship_basis": "selected_admin_geometry",
        "geometry_loaded": True,
        "spatial_relation": "no_overlap",
        "intersection_basis": "positive_area",
        "intersects": False,
        "left_inside_right": False,
        "right_inside_left": False,
    }
    shapes[right] = box(1, 1, 2, 2)
    assert geography_relationships._selected_admin_shape_relationship(left, right)["spatial_relation"] == "no_overlap"
    shapes[right] = box(0.5, 0.5, 2, 2)
    assert geography_relationships._selected_admin_shape_relationship(left, right) is None
    shapes[right] = box(3, 3, 4, 4)
    assert geography_relationships._selected_admin_shape_relationship(left, right)["geometry_loaded"] is False


def edge(target, family, vintage="2026", area=25.0, share=0.25, target_share=0.25):
    return {
        "source_loc_id": PLACE,
        "target_loc_id": target,
        "source_family": "place_or_municipality",
        "target_family": family,
        "relationship_type": "spatial_overlap",
        "relationship_id": f"{target}-{vintage}",
        "relationship_vintage": vintage,
        "intersection_area": area,
        "source_area_share": share,
        "target_area_share": target_share,
    }


def test_connection_exposes_source_and_target_release_evidence():
    connection = loc_id_graph_info._connection({
        **edge(COUNTY, "admin_2"),
        "source_release": "place_source_edition", "target_release": "county_source_edition",
    }, PLACE)
    assert connection["source_edition"] == "place_source_edition"
    assert connection["target_edition"] == "county_source_edition"


def test_place_paging_groups_editions_and_preserves_measured_county(monkeypatch):
    edges = [edge(f"USA-TRACT-{i:02}", "admin_3", share=0.7) for i in range(52)]
    county = edge(COUNTY, "admin_2", share=0.999999999999993)
    edges.extend([
        county,
        edge(SCHOOL, "school_district", "places@school_2025", target_share=0.686697918037976),
        edge(SCHOOL, "school_district", "places@school_2026", target_share=0.6866979180379761),
    ])
    monkeypatch.setattr(geometry_catalog, "load_geometry_catalog", lambda: {})
    monkeypatch.setattr(detail_temporal_mcp, "coverage", lambda *_, **__: None)
    monkeypatch.setattr(loc_id_graph_info, "indexed_public_alias_candidates", lambda _: {})
    monkeypatch.setattr(loc_id_graph_info, "identities", lambda *_args, **_kwargs: [{
        "loc_id": PLACE, "name": "Springfield", "geography_family": "place_or_municipality",
    }])
    monkeypatch.setattr(loc_id_graph_info, "relationships_for_loc_id", lambda _, limit, **kw: edges[:limit])

    first = loc_id_graph_info.graph_info_items([PLACE])[0]
    second = loc_id_graph_info.graph_info_items([PLACE], connection_offset=50)[0]
    assert first["parent_id"] is None
    assert first["contained_in"] == second["contained_in"] == [{
        "loc_id": COUNTY, "family": "admin_2", "basis": "measured_overlap",
        "share_of_queried_place": county["source_area_share"],
    }]
    assert first["next_connection_offset"] == 50
    assert not second["has_more"]
    combined = first["connections"] + second["connections"]
    assert len({row["loc_id"] for row in combined}) == len(combined) == 54
    assert [row["loc_id"] for row in combined[:2]] == [COUNTY, SCHOOL]
    assert combined[1]["relationship_id"] is None
    assert [row["relationship_vintage"] for row in combined[1]["overlap_editions"]] == [
        "places@school_2025", "places@school_2026",
    ]
    assert combined[1]["overlap_editions"][0]["source_edition"] == "places"
    assert combined[1]["overlap_editions"][0]["target_edition"] == "school_2025"
    filtered = loc_id_graph_info.graph_info_items([PLACE], connection_family="school_district")[0]
    assert filtered["connection_family"] == "school_district"
    assert [row["loc_id"] for row in filtered["connections"]] == [SCHOOL]
    assert not filtered["has_more"]


def test_overlap_editions_preserve_changed_measurements_and_reverse_containment():
    old = edge(SCHOOL, "school_district", "2025", share=0.25)
    new = edge(SCHOOL, "school_district", "2026", share=0.3)
    assert loc_id_graph_info._collapse_matching_overlap_editions([old, new]) == [old, new]
    incoming = {
        **edge(PLACE, "place_or_municipality", target_share=1.0),
        "source_loc_id": COUNTY,
        "source_family": "admin_2",
    }
    assert loc_id_graph_info._measured_admin_containment([incoming], PLACE, {})[0]["loc_id"] == COUNTY
    assert not loc_id_graph_info._measured_admin_containment(
        [{**incoming, "target_area_share": 0.99}], PLACE, {},
    )
    subdivision = {**incoming, "source_family": "source_csd", "target_area_share": 0.9995}
    assert loc_id_graph_info._measured_admin_containment([subdivision], PLACE, {"source_csd": "admin_3"}) == [{
        "loc_id": COUNTY, "family": "admin_3", "basis": "measured_overlap",
        "share_of_queried_place": 0.9995,
    }]


def test_public_connection_normalization_keeps_raw_family_and_directional_share():
    outgoing = edge("CAN-FSA-M5V", "can_fsa", share=0.2, target_share=0.7)
    outgoing["method"] = "equal_area_intersection"
    mapping = {"can_fsa": "postal_area", "census_subdivision": "administrative"}
    presented = loc_id_graph_info._connection(outgoing, PLACE, mapping)
    assert presented["family"] == "postal_area"
    assert presented["source_family"] == "can_fsa"
    assert presented["share_of_queried_place"] == 0.2
    assert presented["relationship_method"] == "equal_area_intersection"

    incoming = {**outgoing, "source_loc_id": "CAN-FSA-M5V", "target_loc_id": PLACE,
                "source_family": "can_fsa", "target_family": "place_or_municipality"}
    assert loc_id_graph_info._connection(incoming, PLACE)["share_of_queried_place"] == 0.7

    canadian_admin = {**outgoing, "target_loc_id": "CAN-ON-3519", "target_family": "census_subdivision"}
    usa_admin = {**outgoing, "target_loc_id": COUNTY, "target_family": "admin_2"}
    assert loc_id_graph_info._connection(canadian_admin, PLACE, mapping)["family"] == "administrative"
    assert loc_id_graph_info._connection(canadian_admin, PLACE)["source_family"] == "census_subdivision"
    assert loc_id_graph_info._connection(usa_admin, PLACE)["family"] == "administrative"


def test_canonical_postal_family_filter_routes_canadian_raw_label(monkeypatch):
    captured = {}
    place = "CAN-ON-3519-001"
    monkeypatch.setattr(geometry_catalog, "load_geometry_catalog", lambda: {"geometry_banks": [{
        "scope": "CAN", "implementation_family": "can_fsa", "family_id": "postal_area",
    }]})
    monkeypatch.setattr(detail_temporal_mcp, "coverage", lambda *_, **__: None)
    monkeypatch.setattr(loc_id_graph_info, "indexed_public_alias_candidates", lambda _: {})
    monkeypatch.setattr(loc_id_graph_info, "identities", lambda *_args, **_kwargs: [{
        "loc_id": place, "geography_family": "place_or_municipality",
    }])
    raw = edge("CAN-FSA-M5V", "can_fsa")
    raw["source_loc_id"] = place

    def relationships(*_args, **kwargs):
        captured.update(kwargs)
        return [raw]

    monkeypatch.setattr(loc_id_graph_info, "relationships_for_loc_id", relationships)
    result = loc_id_graph_info.graph_info_items([place], connection_family="postal_area")[0]
    assert "can_fsa" in captured["counterpart_families"]
    assert [item["loc_id"] for item in result["connections"]] == ["CAN-FSA-M5V"]


def test_direct_graph_relationship_preserves_published_provenance_and_directional_share():
    reverse = {
        "source_loc_id": COUNTY, "target_loc_id": PLACE,
        "relationship_id": "county-place-2026", "relationship_type": "spatial_overlap",
        "method": "equal_area_intersection", "intersection_area": 12.0,
        "source_area_share": 0.1, "target_area_share": 0.8,
    }
    result = geography_relationships._direct_graph_relationship(PLACE, COUNTY, [reverse])
    evidence, = result["graph_evidence"]
    assert result["spatial_relation"] == "overlaps"
    assert evidence["relationship_id"] == "county-place-2026"
    assert evidence["relationship_type"] == "spatial_overlap"
    assert evidence["relationship_method"] == "equal_area_intersection"
    assert evidence["share_of_queried_place"] == 0.8


def test_separate_admin_trees_do_not_imply_no_overlap():
    left = {"geography_family": "admin_2", "source_system": "source_series", "source_vintage": "2026"}
    right = {"geography_family": "admin_2", "source_system": "other_series", "source_vintage": "2026"}
    result = geography_relationships._admin_spine_relationship("USA-CA-001", "CAN-ON-001", left, right)
    assert result["decisive"] is False
    assert "spatial_relation" not in result


def test_compare_geographies_normalizes_canadian_admin_family_and_preserves_source_family():
    identities = {
        "CAN-NS-1209": {"loc_id": "CAN-NS-1209", "geography_family": "census_subdivision",
                        "admin_level": 3, "lifecycle_status": "reference_graph_versioned",
                        "graph_scope": "global", "reference_route": "global_fallback"},
        "CAN-AB": {"loc_id": "CAN-AB", "geography_family": "census_division",
                   "admin_level": 1, "lifecycle_status": "reference_graph_versioned"},
    }
    result = geography_relationships.compare_geographies(
        "CAN-NS-1209", "CAN-AB",
        resolution_fetcher=lambda loc_id: {"ok": True, "loc_id": loc_id},
        identity_fetcher=lambda loc_id, _when: identities[loc_id],
        graph_fetcher=lambda *_: [],
    )
    assert result["left"]["family"] == result["right"]["family"] == "administrative"
    assert result["left"]["source_family"] == "census_subdivision"
    assert result["right"]["source_family"] == "census_division"
    assert result["left"]["graph_scope"] == "global"
    assert result["left"]["reference_route"] == "global_fallback"
    assert result["spatial_relation"] == "unknown"


def test_compare_geographies_requires_direct_evidence_for_no_overlap():
    identities = {
        "CAN-NS-1209": {"loc_id": "CAN-NS-1209", "geography_family": "census_subdivision",
                        "admin_level": 3, "lifecycle_status": "reference_graph_versioned"},
        "CAN-AB": {"loc_id": "CAN-AB", "geography_family": "census_division",
                   "admin_level": 1, "lifecycle_status": "reference_graph_versioned"},
        "CAN-NS": {"loc_id": "CAN-NS", "geography_family": "census_division",
                   "admin_level": 1, "lifecycle_status": "reference_graph_versioned"},
        "CAN-NB": {"loc_id": "CAN-NB", "geography_family": "census_division",
                   "admin_level": 1, "lifecycle_status": "reference_graph_versioned"},
        "USA-ME": {"loc_id": "USA-ME", "geography_family": "admin_1",
                   "admin_level": 1, "lifecycle_status": "reference_graph_versioned"},
    }
    resolve = lambda loc_id: {"ok": True, "loc_id": loc_id}
    fetch_identity = lambda loc_id, _when: identities[loc_id]
    halifax_alberta = geography_relationships.compare_geographies(
        "CAN-NS-1209", "CAN-AB", resolution_fetcher=resolve,
        identity_fetcher=fetch_identity, graph_fetcher=lambda *_: [],
    )
    ns_nb = geography_relationships.compare_geographies(
        "CAN-NS", "CAN-NB", resolution_fetcher=resolve,
        identity_fetcher=fetch_identity, graph_fetcher=lambda *_: [],
    )
    across_trees = geography_relationships.compare_geographies(
        "CAN-NS", "USA-ME", resolution_fetcher=resolve,
        identity_fetcher=fetch_identity, graph_fetcher=lambda *_: [],
    )
    assert (halifax_alberta["spatial_relation"] == ns_nb["spatial_relation"]
            == across_trees["spatial_relation"] == "unknown")

    proved = geography_relationships.compare_geographies(
        "CAN-NS-1209", "CAN-AB", resolution_fetcher=resolve,
        identity_fetcher=fetch_identity,
        graph_fetcher=lambda *_: [{"source_loc_id": "CAN-NS-1209", "target_loc_id": "CAN-AB",
                                   "relationship_id": "selected-disjoint-pair",
                                   "relationship_type": "no_overlap", "method": "selected_partition"}],
    )
    assert proved["spatial_relation"] == "no_overlap"
    assert proved["intersects"] is False
