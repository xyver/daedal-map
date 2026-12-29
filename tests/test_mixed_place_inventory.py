"""Country-independent regressions for mixed place sources and selected graphs."""
import pandas as pd
from shapely.geometry import Point, box

from mapmover.runtime import selected_family_query as query
from mapmover.runtime import selected_discovery as discovery
from mapmover.runtime import admin_spine_query, reference_exchange, reference_graph
from mapmover.runtime.loc_id_graph_info import _official_anchors


def test_place_polygons_survive_later_point_feed_but_moved_ids_do_not(monkeypatch, tmp_path):
    p = tmp_path / "shapes.parquet"
    pd.DataFrame([dict(loc_id=k, source_release=s, geometry=g.wkb, name=k,
                       **dict(zip(("bbox_min_lon", "bbox_min_lat", "bbox_max_lon", "bbox_max_lat"), g.bounds)))
                  for k, s, g in [
                      ("area", "boundaries", box(0, 0, 2, 2)),
                      ("moved", "boundaries", box(0, 0, 2, 2)),
                      ("moved", "names", Point(7, 7)),
                      ("town", "names", Point(1, 1)),
                  ]]).to_parquet(p)
    editions = {("bank", s): dict(edition_year=y, authority="Agency", source_product=s)
                for s, y in [("boundaries", 2022), ("names", 2026)]}
    route = query.SelectedFamilyPointRoute(p, {"bank": (p, "source_release")}, False, "a"*64,
                                           {"bank": {}}, editions, "names")
    result = query.resolve_routed_family_points(route, "place_or_municipality", [
        dict(lon=.5, lat=.5), dict(lon=1, lat=1), dict(lon=7, lat=7), dict(lon=10, lat=10)])
    assert [[m["loc_id"] for m in row["matches"]] for row in result] == [
        ["area"], ["area", "town"], ["moved"], []]
    assert result[0]["matches"][0]["source_edition"] == "boundaries"
    assert result[0]["matches"][0]["source_product"] == "boundaries"
    assert result[-1]["status"] == "no_point_overlap"


def test_national_only_layout_and_reviewed_notices(monkeypatch):
    profile = dict(country_code="AAA", release_status="published", admin_level_counts={"0": 1, "3": 5})
    monkeypatch.setattr(admin_spine_query, "load_geometry_catalog", lambda: {"country_profiles": [profile]})
    assert not admin_spine_query._may_have_deep_banks("AAA")
    profile["admin_level_counts"]["4"] = 10
    assert admin_spine_query._may_have_deep_banks("AAA")
    cfg = {"point_notices": [dict(loc_id="AAA-1", code="review", bounds=[0, 0, 2, 2], message="Check")]}
    assert discovery.point_notices(cfg, dict(lon=1, lat=1), [{"loc_id": "AAA-1"}])
    assert not discovery.point_notices(cfg, dict(lon=3, lat=1), [{"loc_id": "AAA-1"}])
    assert not discovery.point_notices(cfg, dict(lon=1, lat=1), [{"loc_id": "AAA-2"}])


def test_only_pinned_native_routes_replace_missing_examples(monkeypatch, tmp_path):
    profile = dict(country_code="AAA", release_status="published", reference_graph_manifest_sha256="c"*64)
    monkeypatch.setattr(reference_exchange, "load_geometry_catalog", lambda: {"country_profiles": [profile]})
    monkeypatch.setattr(reference_graph, "_graph_json", lambda *a: None)
    monkeypatch.setattr(reference_graph, "reference_graph_roots", lambda: {"AAA": tmp_path})
    monkeypatch.setattr(reference_graph, "_alias_system_index_rows",
                        lambda *a: [("admin.native_id", "a"), ("place.name", "b")])
    monkeypatch.setattr(reference_graph, "_selected_alias_paths", lambda *a, **kw: [tmp_path / "a"])
    def listing():
        return reference_exchange.list_reference_systems(country_scope="AAA", lite_scope_only=True)
    assert [r["system"] for r in listing()["systems"]] == ["admin.native_id"]
    monkeypatch.setattr(reference_graph, "_selected_alias_paths", lambda *a, **kw: [])
    assert not listing()["ok"]


def test_official_membership_uses_reviewed_source_only(monkeypatch, tmp_path):
    p = tmp_path / "anchors.parquet"
    pd.DataFrame([dict(loc_id="AAA-R-1", source_release="current", anchor_loc_id="AAA-1-2-3")]).to_parquet(p)
    rows = [dict(loc_id="AAA-R-1", family="statistical_area")]
    rule = dict(level=3, source_release="current")
    monkeypatch.setattr(discovery, "selected_discovery", lambda *a: {"official_anchors": {"statistical_area": rule}})
    monkeypatch.setattr(query, "selected_family_point_route", lambda *a:
                        query.SelectedFamilyPointRoute(p, {}, False, "", {}, {}, "current"))
    assert _official_anchors({}, rows)["AAA-R-1"][0] == "AAA-1-2-3"
    rule["source_release"] = "older"
    assert not _official_anchors({}, rows)


def test_no_overlap_is_not_a_successful_point():
    from mapmover.routes.mcp import _point_item_resolved
    assert not _point_item_resolved({"family_result": {"status": "no_point_overlap", "matches": []}})
    assert not _point_item_resolved({"error": {"code": "resolve_failed"}})
    assert _point_item_resolved({"family_result": {"status": "matched"}})


def test_qualified_name_requires_unique_child_across_all_parents(monkeypatch):
    from mapmover.runtime import loc_id_resolution as resolver

    names = {"Buenos Aires": "ARG-06", "Ciudad Aut\u00f3noma de Buenos Aires": "ARG-02"}
    parents = {"ARG-06"}
    def lookup(country, name, **kwargs):
        scope = kwargs.get("parent_loc_id")
        if name in names:
            return dict(status="matched", match=dict(loc_id=names[name], name=name, admin_level=1))
        if name == "La Plata" and scope in parents:
            return dict(status="matched", match=dict(loc_id=scope+"-441", name=name, admin_level=2))
        return dict(status="not_found")
    monkeypatch.setattr(resolver, "spine_candidates", lookup)
    monkeypatch.setattr(resolver, "place_candidates", lambda *a, **kw: {})
    def resolve():
        return resolver.resolve_admin_text_to_loc_id("La Plata, Buenos Aires", country_hint="ARG")
    assert resolve()["deepest_resolved_loc_id"] == "ARG-06-441"
    parents.add("ARG-02")
    assert not resolve().get("deepest_resolved_loc_id")

def test_radio_comparison_checks_membership_and_both_polygons(monkeypatch, tmp_path):
    from shapely.geometry import box
    from mapmover.runtime import geography_relationships as gr, geometry_catalog, admin_spine_query
    path = tmp_path / "radio.parquet"
    child, parent = "ARG-RAD-020070903", "ARG-02-007-09"
    pd.DataFrame([dict(loc_id=child, anchor_loc_id=parent, source_release="radio_2022",
                       geometry=box(0, 0, 1, 1).wkb)]).to_parquet(path)
    monkeypatch.setattr(geometry_catalog, "load_geometry_catalog", lambda: {})
    monkeypatch.setattr(discovery, "selected_discovery", lambda *a: {"official_anchors": {
        "statistical_area": dict(level=3, source_release="radio_2022")}})
    monkeypatch.setattr(query, "selected_family_point_route", lambda *a:
                        query.SelectedFamilyPointRoute(path, {}, False, "", {}, {}, "radio_2022"))
    region = box(-1, -1, 2, 2)
    monkeypatch.setattr(admin_spine_query, "load_rows_by_loc_ids", lambda *a, **kw:
                        pd.DataFrame([dict(loc_id=parent, geometry=region.wkb)]))
    def compare(a, b, **kwargs):
        return gr.compare_geographies(a, b, resolution_fetcher=lambda k: dict(ok=True, loc_id=k),
            graph_fetcher=lambda *a: [], identity_fetcher=lambda k, when: dict(
            loc_id=k, admin_level=3 if k==parent else None, lifecycle_status="reference_graph_versioned",
            family="admin_3" if k==parent else "statistical_area",
            geography_family=None if k==parent else "statistical_area"), **kwargs)
    assert compare(child, parent)["spatial_relation"] == "within"
    assert compare(parent, child)["spatial_relation"] == "contains"
    assert compare(child, parent, as_of="2010-01-01")["spatial_relation"] == "unknown"
    region = box(0, 0, .5, .5)
    assert compare(child, parent)["spatial_relation"] == "unknown"


def test_argentine_province_qualified_name(monkeypatch):
    from mapmover.runtime import loc_id_resolution as resolver
    def lookup(country, name, **kwargs):
        if name == "Buenos Aires":
            return dict(status="matched", match=dict(loc_id="ARG-06", name=name, admin_level=1))
        if name == "Quilmes" and kwargs.get("parent_loc_id") == "ARG-06":
            return dict(status="matched", match=dict(loc_id="ARG-06-658", name=name, admin_level=2))
        return dict(status="not_found")
    monkeypatch.setattr(resolver, "spine_candidates", lookup)
    monkeypatch.setattr(resolver, "place_candidates", lambda *a, **kw: {})
    result = resolver.resolve_admin_text_to_loc_id("Quilmes, Provincia de Buenos Aires", country_hint="ARG")
    assert result["deepest_resolved_loc_id"] == "ARG-06-658"

def test_aggregate_handoff_is_coordinate_only(monkeypatch):
    import asyncio
    from mapmover.routes import mcp
    from mapmover.runtime import geometry_catalog, admin_spine_query, external_reference_adapters
    monkeypatch.setattr(geometry_catalog, "load_geometry_catalog", lambda: {})
    monkeypatch.setattr(discovery, "selected_discovery", lambda *a: dict(global_point_handoff=True, release_id="current"))
    monkeypatch.setattr(external_reference_adapters, "display_country_ids", lambda ids: {})
    item = dict(point=dict(lon=-86.85, lat=21.16), stack=[], matched=dict(loc_id="MEX-G1-G2"),
                join_guidance={"next_call": {"arguments": {"scope_id": "MEX"}}})
    def resolve(*args, **kw):
        return [dict(country="MEX", stack=[dict(loc_id="MEX-23", admin_level=1, identity_only=True),
                                         dict(loc_id="MEX-23-005", admin_level=2)])]
    monkeypatch.setattr(admin_spine_query, "resolve_points", resolve)
    asyncio.run(mcp._add_point_country_ids([item]))
    assert "country_loc_id" not in item["join_guidance"]
    assert [row["loc_id"] for row in item["country_point"]["stack"]] == ["MEX-23-005"]

def test_coastal_bounds_are_hints_only(monkeypatch):
    import pandas as pd
    from shapely.geometry import box
    from mapmover.runtime import global_admin_shallow_query as query
    monkeypatch.setattr(query, "_selected_layout", lambda: {"bbox_index": "index", "admin_2": "two", "release":"1"})
    monkeypatch.setattr(query, "record_mcp_file", lambda *_: None)
    monkeypatch.setattr(query, "load_geometry_catalog", lambda: {})
    monkeypatch.setattr(discovery, "selected_discovery", lambda *a: {"global_point_handoff": True})
    monkeypatch.setattr(query, "admitted_admin_match", lambda *a: True)
    monkeypatch.setattr(query, "read_bbox_candidates_for_points", lambda *a, **kw: pd.DataFrame([
        dict(point_position=0, loc_id="SGP-G1-G2", admin_level=2)]))
    monkeypatch.setattr(query, "read_rows_by_ids", lambda *a, **kw: pd.DataFrame([
        dict(loc_id="SGP-G1-G2", admin_level=2, geometry_wkb=box(1, 1, 2, 2).wkb)]))
    hit, = query.resolve_global_admin_shallow_points([dict(lat=0, lon=0)])
    assert hit["error"]["code"] == "no_point_overlap"
    assert hit["detail_scope_hint"] == "SGP" and not hit.get("matched")


def test_aggregate_parent_and_boundary_disagreement_keep_national_point_separate(monkeypatch):
    import asyncio
    from mapmover.routes import mcp
    from mapmover.runtime import geometry_catalog, admin_spine_query, external_reference_adapters
    monkeypatch.setattr(geometry_catalog, "load_geometry_catalog", lambda: {})
    monkeypatch.setattr(discovery, "selected_discovery", lambda *a: dict(global_point_handoff=True, release_id="current"))
    monkeypatch.setattr(external_reference_adapters, "display_country_ids",
                        lambda ids: {"ARG-G1-G2": "ARG-06-441", "ARG-G3": "ARG-62"})
    def item(ids):
        rows = [dict(loc_id=k, admin_level=k.count("-")) for k in ids]
        return dict(point=dict(lon=-58, lat=-35), stack=rows, matched=rows[-1],
                    deepest_resolved_loc_id=ids[-1], join_guidance={"next_call": {"arguments": {"scope_id": "ARG"}}})
    a, b = item(["ARG-G1", "ARG-G1-G2"]), item(["ARG-G3"])
    monkeypatch.setattr(admin_spine_query, "resolve_points", lambda *args, **kw: [
        dict(country="ARG", stack=[dict(loc_id=k, admin_level=k.count("-")) for k in ids])
        for ids in [["ARG-06", "ARG-06-441"], ["ARG-58", "ARG-58-035"]]])
    asyncio.run(mcp._add_point_country_ids([a, b]))
    assert "country_loc_id" not in a["stack"][0]
    assert a["join_guidance"]["country_loc_id"] == "ARG-06-441"
    assert a["country_point"]["stack"][0]["loc_id"] == "ARG-06"
    assert "boundary_disagreement" not in a["country_point"]
    assert b["matched"]["country_loc_id"] == "ARG-62"
    assert b["country_point"]["boundary_disagreement"] == [
        {"global_country_loc_id": "ARG-62", "point_loc_id": "ARG-58"}]


def test_south_pole_uses_available_global_identity_without_moving_points(monkeypatch):
    import pandas as pd
    from mapmover.runtime import global_admin0_query as global_query, global_admin_shallow_query as shallow
    from mapmover.routes.mcp import _shape_resolve_point_payload
    catalog = {"global_admin_baseline": [{"country_code": "ATA", "geometry_status": "available"}]}
    monkeypatch.setattr("mapmover.runtime.geometry_catalog.load_geometry_catalog", lambda: catalog)
    monkeypatch.setattr(global_query, "load_geometry_catalog", lambda: catalog)
    monkeypatch.setattr(global_query, "resolve_global_admin0_query_points", lambda points: [None] * len(points))
    monkeypatch.setattr(shallow, "record_mcp_file", lambda *_: None)
    monkeypatch.setattr(shallow, "read_bbox_candidates_for_points", lambda *a, **kw: pd.DataFrame())
    points = [dict(lat=-90, lon=x) for x in (-180, 0, 123, 180)] + [dict(lat=-89.999, lon=0)]
    for layout in (None, {"bbox_index": "index", "release": "selected"}):
        monkeypatch.setattr(shallow, "_selected_layout", lambda: layout)
        rows = global_query.resolve_global_scope_points(points)
        assert [r["point"] for r in rows] == points
        for row in rows[:-1]:
            assert row["matched"]["loc_id"] == "ATA" and len(row["stack"]) == 1
            shaped = _shape_resolve_point_payload(row, "test")
            assert shaped["matched"]["match_method"] == "geographic_south_pole"
            assert shaped["deepest_resolved_admin_level"] == 0
            assert "South Pole" in shaped["matched"]["scope_note"]
        assert rows[-1]["error"]["code"] == "no_point_overlap"
    catalog.clear()
    missing, = global_query.resolve_global_scope_points(points[:1])
    assert "matched" not in missing and "MARINE" not in missing["error"]["message"]
