"""Release-owned temporal material, embedded family bounds and inventory counts."""

from unittest.mock import patch

import pandas as pd
import pytest
from shapely.geometry import box

from mapmover.runtime import detail_temporal_mcp as temporal
from mapmover.runtime import selected_family_query as query
from mapmover.runtime.geometry_catalog import selected_family_inventory_bank


@pytest.fixture
def catalog():
    path = "geometry/units/AAA/releases/r/selected/files/park/shapes.parquet"
    item = dict(family="park", path=path, sha256="a" * 64, row_count=2)
    profile = dict(country_code="AAA", release_status="published", release_id="r",
                   available_family_ids=["park"], family_inventory={"family:park": item},
                   sources_by_bank={path: {"park": ["old", "new"]}})
    bank = dict(scope="AAA", bank_id="b", family_id="park", bank_role="selected_source_editions_detail",
                geometry_sha256=item["sha256"], geometry_path=path, row_count=2,
                source_release_ids=["old", "new"])
    editions = [dict(scope_id="AAA", family_id="park", bank_id="b", source_release_id=s,
                     edition_year=y, authority="Agency", publication_status="published")
                for s, y in [("new", 2025), ("old", 2019)]]
    return dict(country_profiles=[profile], geometry_banks=[bank], family_edition_index=editions)


def test_inventory_bounds_admit_only_latest_exact_geometry(catalog, monkeypatch):
    monkeypatch.setattr(query, "load_geometry_catalog", lambda: catalog)
    monkeypatch.setattr(query, "material_access_facts", lambda b: {
        "publication_cleared": True, "surface_access": {"hosted_results": True}})
    assert query.selected_country_family_routes() == {"AAA": ["park"]}
    route = query.selected_family_point_route("AAA", "park")
    assert route.embedded_current_source == "new" and not route.supports_as_of
    monkeypatch.setattr(query, "parquet_available", lambda p: True)
    candidates = pd.DataFrame([dict(point_position=i, loc_id="AAA-P", name="Park", source_release=s)
                               for i in (0, 1) for s in ("old", "new")])
    monkeypatch.setattr(query, "read_bbox_candidates_for_points", lambda *a, **kw: candidates)
    monkeypatch.setattr(query, "run_rows", lambda *a, **kw: [("AAA-P", "new", box(0, 0, 1, 1).wkb)])
    result = query.resolve_routed_family_points(route, "park", [dict(lon=.5, lat=.5), dict(lon=2, lat=2)])
    assert [m["source_edition"] for m in result[0]["matches"]] == ["new"]
    assert not result[1]["matches"]
    with pytest.raises(ValueError):
        query.resolve_routed_family_points(route, "park", [], as_of="2019-01-01")
    catalog["runtime_query_layouts"] = {"family_bounds": {"AAA": {"park": {}}}}
    assert query.selected_family_point_route("AAA", "park") is None


def test_inventory_rejects_drift_and_ambiguous_editions(catalog):
    profile, banks = catalog["country_profiles"][0], catalog["geometry_banks"]
    assert selected_family_inventory_bank(profile, "park", banks)["row_count"] == 2
    catalog["family_edition_index"][1]["edition_year"] = 2025
    assert query._inventory_point_route(catalog, "AAA", "park") is None
    banks[0]["geometry_sha256"] = "b" * 64
    assert selected_family_inventory_bank(profile, "park", banks) is None


def test_temporal_material_requires_selected_source_level_year_and_scope(catalog):
    profile, bank = catalog["country_profiles"][0], catalog["geometry_banks"][0]
    spec = dict(access_kind="owner_partitioned_temporal_routes", bank_ids_by_source_edition={"3:2019": "b"})
    profile.update(detail_temporal_release=spec, sources_by_bank={bank["geometry_path"]: {"3": ["old"]}})
    bank.update(family_id="administrative", bank_role="selected_admin_spine")
    edition = catalog["family_edition_index"][1]
    edition.update(family_id="administrative", admin_level=3)
    row = dict(source_release="old", source_edition={"source_release_id": "r"}, source_package_manifest="m",
               source_package_manifest_sha256="hash", source_owner=None, admin_level=3, source_year=2019)
    with patch.object(temporal, "load_geometry_catalog", return_value=catalog), patch.object(
            temporal, "_read", return_value=(row, spec)):
        assert temporal.access_rows(["AAA-X"])[0]["bank_id"] == "b"
        assert temporal.access_rows(["BBB-X"])[0]["bank_id"] is None
        for change in (dict(source_release="new"), dict(admin_level=2), dict(source_year=2025),
                       dict(source_edition={"source_release_id": "stale"})):
            with patch.dict(row, change):
                assert temporal.access_rows(["AAA-X"])[0]["bank_id"] is None
        edition["source_package_manifest_sha256"] = "different"
        assert temporal.access_rows(["AAA-X"])[0]["bank_id"] is None
