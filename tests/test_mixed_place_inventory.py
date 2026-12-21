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
