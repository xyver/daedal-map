from pathlib import Path
from unittest.mock import patch

from mapmover.geometry_handlers import _direct_family_bank_path
from mapmover.runtime import reference_geometry_bank

ROOT = "geometry/units/TST/releases/tst_release/selected/"


def _catalog():
    return {
        "country_profiles": [{
            "country_code": "TST",
            "release_id": "tst_release",
            "release_profile": "detail_primary",
            "reference_graph_manifest": ROOT + "reference_graph/manifest.json",
        }],
        "geometry_banks": [{
            "scope": "TST",
            "family_id": "postal_area",
            "bank_role": "selected_source_editions_detail",
            "geometry_path": ROOT + "family_banks/families/postal_area/shapes.parquet",
        }],
    }


def test_selected_country_family_bank_replaces_legacy_shape_route():
    catalog = _catalog()
    with (
        patch.object(reference_geometry_bank, "is_cloud_mode", return_value=True),
        patch.object(reference_geometry_bank, "load_geometry_catalog", return_value=catalog),
    ):
        assert reference_geometry_bank._selected_release_bank({
            "namespace_release": "tst_release", "family": "postal_area",
        }) == ROOT + "family_banks/families/postal_area/shapes.parquet"
    with (
        patch("mapmover.geometry_handlers.is_cloud_mode", return_value=True),
        patch("mapmover.runtime.geometry_catalog.load_geometry_catalog", return_value=catalog),
    ):
        assert _direct_family_bank_path("overlay_zcta", "TST") is None


def test_selected_family_bank_cannot_escape_release():
    catalog = _catalog()
    catalog["geometry_banks"][0]["geometry_path"] = "geometry/countries/TST/zcta/TST.parquet"
    with (
        patch.object(reference_geometry_bank, "is_cloud_mode", return_value=True),
        patch.object(reference_geometry_bank, "load_geometry_catalog", return_value=catalog),
    ):
        try:
            reference_geometry_bank._selected_release_bank({
                "namespace_release": "tst_release", "family": "postal_area",
            })
        except ValueError as exc:
            assert "path differs" in str(exc)
        else:
            raise AssertionError("unselected bank path was admitted")


def test_shape_attributes_keep_stored_centroid_without_reading_polygon(tmp_path):
    import pandas as pd
    from mapmover.queries.geometry import read_shape_attributes

    loc_id = "TST-POSTAL-1"
    path = tmp_path / "shapes.parquet"
    pd.DataFrame([{"loc_id": loc_id, "geometry": b"unused", "centroid_lon": -60.5,
                   "centroid_lat": 45.25, "bbox_min_lon": -61.0}]).to_parquet(path, index=False)
    row, = read_shape_attributes(path, [loc_id]).to_dict("records")
    item = reference_geometry_bank._metadata_row(row, {"loc_id": loc_id})
    assert "geometry" not in row
    assert (item["centroid_lon"], item["centroid_lat"], item["bbox_min_lon"]) == (-60.5, 45.25, -61.0)


def test_metadata_bounds_match_selected_bank_and_exact_edition(tmp_path, monkeypatch):
    import pandas as pd
    from mapmover.runtime import selected_family_query

    path = tmp_path / "shapes.parquet"
    index = tmp_path / "bounds.parquet"
    pd.DataFrame([{"loc_id": "TST-1", "source_edition": "current", "bbox_min_lon": -60.0},
                  {"loc_id": "TST-1", "source_edition": "old", "bbox_min_lon": -65.0},
                  {"loc_id": "TST-2", "source_edition": "old", "bbox_min_lon": -70.0}]).to_parquet(index)
    rows = pd.DataFrame([{"loc_id": loc_id, "source_edition": "current"} for loc_id in ("TST-1", "TST-2")])
    monkeypatch.setattr(reference_geometry_bank, "DATA_ROOT", tmp_path)
    monkeypatch.setattr(reference_geometry_bank, "load_geometry_catalog", lambda: {
        "runtime_query_layouts": {"family_bounds": {"TST": {"postal_area": {"shape_path": path.name}}}}
    })
    monkeypatch.setattr(selected_family_query, "selected_family_paths", lambda *_: (index, path))
    enriched = reference_geometry_bank._add_selected_family_bounds(path, ["TST-1", "TST-2"], rows)
    assert enriched.loc[0, "bbox_min_lon"] == -60.0
    assert pd.isna(enriched.loc[1, "bbox_min_lon"])
    assert "centroid_lon" not in enriched


def test_exact_family_point_shapes_can_reuse_a_selected_source_release_bank(tmp_path, monkeypatch):
    import pandas as pd
    from shapely.geometry import box
    from mapmover.runtime import selected_family_query as query

    shapes = tmp_path / "source.parquet"
    pd.DataFrame([{"loc_id": "TST-POSTAL-1", "source_release": "2021", "geometry": box(0, 0, 1, 1).wkb},
                  {"loc_id": "TST-POSTAL-1", "source_release": "2020", "geometry": box(0, 0, 2, 2).wkb}]).to_parquet(shapes)
    monkeypatch.setattr(query, "DATA_ROOT", tmp_path)
    monkeypatch.setattr(query, "load_geometry_catalog", lambda: {"runtime_query_layouts": {"family_bounds": {
        "TST": {"postal_area": {"shape_path": shapes.name, "shape_edition_column": "source_release"}},
    }}})

    rows = query._exact_shapes(shapes, [{"loc_id": "TST-POSTAL-1", "source_edition": "2021"}])

    assert set(rows) == {("TST-POSTAL-1", "2021")}
    assert rows[("TST-POSTAL-1", "2021")].bounds == (0, 0, 1, 1)


def test_selected_point_route_uses_the_public_family_of_a_source_bank(monkeypatch):
    from mapmover.runtime import selected_family_query as query

    catalog = _catalog()
    profile = catalog["country_profiles"][0]
    profile.update(release_status="published", available_family_ids=["reference_grid"])
    bank = catalog["geometry_banks"][0]
    bank.update(bank_id="source-grid", family="map_grid", geometry_path="geometry/grid.parquet")
    catalog["runtime_query_layouts"] = {"family_bounds": {"TST": {"reference_grid": {
        "bank_id": "source-grid", "source_release_id": profile["release_id"],
        "index_path": "geometry/bounds.parquet", "shape_path": bank["geometry_path"],
        "index_sha256": "a" * 64, "shape_sha256": "b" * 64,
    }}}}
    monkeypatch.setattr(query, "load_geometry_catalog", lambda: catalog)
    monkeypatch.setattr(query, "material_access_facts", lambda _: {
        "publication_cleared": True, "surface_access": {"hosted_results": True},
    })

    assert query.selected_family_paths("TST", "reference_grid") == (
        query.DATA_ROOT / "geometry/bounds.parquet", query.DATA_ROOT / "geometry/grid.parquet",
    )
    assert query.selected_family_paths("TST", "map_grid") is None


def test_multibank_point_route_selects_editions_by_authority(tmp_path, monkeypatch):
    import pandas as pd
    from shapely.geometry import box
    from mapmover.runtime import selected_family_query as query

    catalog = _catalog()
    catalog["country_profiles"][0].update(
        release_status="published", available_family_ids=["electoral_district"],
    )
    (tmp_path / "geometry").mkdir()
    banks, index = {}, []
    fixtures = [
        ("federal", "TST-FED-OLD", "2013", False, True, "2015-10-19", "2025-03-23"),
        ("federal", "TST-FED-NOW", "2023", True, True, "2025-03-23", None),
        ("province", "TST-PRO-1", "2019", True, True, "2019-03-19", None),
        ("territory", "TST-TER-1", "2023", True, False, None, None),
    ]
    for bank, loc_id, edition, current, dated, start, end in fixtures:
        shape_path = f"geometry/{bank}.parquet"
        banks[bank] = {"bank_id": bank, "shape_path": shape_path, "shape_sha256": "b" * 64}
        index.append({
            "loc_id": loc_id, "name": loc_id, "source_edition": edition, "shape_route": bank,
            "source_authority": bank, "subtype": "district", "valid_from": start, "valid_to": end,
            "is_current": current, "supports_as_of": dated,
            "bbox_min_lon": 0, "bbox_min_lat": 0, "bbox_max_lon": 2, "bbox_max_lat": 2,
        })
    for bank, descriptor in banks.items():
        pd.DataFrame([{"loc_id": row["loc_id"], "source_edition": row["source_edition"],
                       "geometry": box(0, 0, 1, 1).wkb} for row in index
                      if row["shape_route"] == bank]).to_parquet(tmp_path / descriptor["shape_path"])
    pd.DataFrame(index).to_parquet(tmp_path / "geometry/bounds.parquet")
    catalog["geometry_banks"] = [
        {"bank_id": bank, "family": "electoral_district", "scope": "TST", "geometry_path": row["shape_path"]}
        for bank, row in banks.items()
    ]
    catalog["geometry_banks"][0]["source_reference_url"] = "https://example.test/electoral-history"
    catalog["runtime_query_layouts"] = {"family_bounds": {"TST": {"electoral_district": {
        "source_release_id": "tst_release", "index_path": "geometry/bounds.parquet", "index_sha256": "a" * 64,
        "shape_routes": banks, "supports_as_of": True,
    }}}}
    monkeypatch.setattr(query, "DATA_ROOT", tmp_path)
    monkeypatch.setattr(query, "load_geometry_catalog", lambda: catalog)
    monkeypatch.setattr(query, "material_access_facts", lambda _: {
        "publication_cleared": True, "surface_access": {"hosted_results": True},
    })
    route = query.selected_family_point_route("TST", "electoral_district")
    assert route is not None and route.supports_as_of
    points = [{"lon": 0.5, "lat": 0.5}, {"lon": 1.5, "lat": 1.5}]
    current, outside_shape = query.resolve_routed_family_points(route, "electoral_district", points)
    assert [row["loc_id"] for row in current["matches"]] == ["TST-FED-NOW", "TST-PRO-1", "TST-TER-1"]
    assert outside_shape["matches"] == []
    historical, _ = query.resolve_routed_family_points(route, "electoral_district", points, as_of="2025-03-22")
    assert [row["loc_id"] for row in historical["matches"]] == ["TST-FED-OLD", "TST-PRO-1"]
    assert historical["as_of"] == "2025-03-22"
    assert historical["selection_basis"] == "source_edition_effective_interval"
    assert historical["matches"][0]["source_evidence_url"] == "https://example.test/electoral-history"
    assert historical["matches"][0]["bank_id"] == "federal"
    windows = query.dated_family_coverage(route)
    assert [(row["source_edition"], row["selection_end_exclusive"]) for row in windows
            if row["bank_id"] == "federal"] == [("2013", "2025-03-23"), ("2023", None)]
    transition, _ = query.resolve_routed_family_points(route, "electoral_district", points, as_of="2025-03-23")
    assert [row["loc_id"] for row in transition["matches"]] == ["TST-FED-NOW", "TST-PRO-1"]
    predates_admission, _ = query.resolve_routed_family_points(route, "electoral_district", points, as_of="2014-01-01")
    assert predates_admission["matches"] == []
    catalog["geometry_banks"].pop()
    assert query.selected_family_point_route("TST", "electoral_district") is None


def test_weather_viewport_groups_the_measured_editions(monkeypatch):
    import pandas as pd
    from shapely.geometry import box
    from mapmover.runtime import selected_family_query as query

    zone = "USA-NWSZ-MEZ024"
    older, newer = "nws_public_zones_2025_03_18", "nws_public_zones_2026_04_16"
    candidates = pd.DataFrame([{"loc_id": zone, "name": "Coastal Cumberland", "source_edition": key}
                               for key in (older, newer)])
    monkeypatch.setattr(query, "run_df", lambda *_: candidates)
    monkeypatch.setattr(query, "_exact_shapes", lambda *_: {
        (zone, older): box(-71, 43, -70, 44), (zone, newer): box(-70.35, 43, -70, 44),
    })
    corners = [{"lon": lon, "lat": lat} for lon in (-70.4, -70.25) for lat in (43.6, 43.72)]
    result = query.resolve_selected_family_bbox((Path("bounds"), Path("shapes")), "USA", "weather_zone", corners)
    match, = result["matches"]
    assert match["source_edition"] == newer
    assert [row["source_edition"] for row in match["overlap_editions"]] == [newer, older]
    assert match["overlap_editions"][1]["view_coverage_pct"] > match["view_coverage_pct"]


def test_exact_shapes_uses_sparse_loc_id_equality_reads(monkeypatch):
    from shapely.geometry import box
    from mapmover.runtime import selected_family_query as query

    shape = box(-71, 43, -70, 44).wkb
    calls = []

    def read(sql, parameters, **kwargs):
        calls.append((sql, parameters, kwargs))
        return [
            ("USA-HUC-0101000201", "huc12_2026", shape),
            ("USA-HUC-1810010001", "huc12_2026", shape),
            # The selected index did not choose this edition, so it must not
            # become an exact candidate merely because its loc_id was read.
            ("USA-HUC-1810010001", "huc12_2025", shape),
        ]

    monkeypatch.setattr(query, "run_rows", read)
    exact = query._exact_shapes(Path("watershed.parquet"), [
        {"loc_id": "USA-HUC-0101000201", "source_edition": "huc12_2026"},
        {"loc_id": "USA-HUC-1810010001", "source_edition": "huc12_2026"},
    ])
    assert set(exact) == {
        ("USA-HUC-0101000201", "huc12_2026"),
        ("USA-HUC-1810010001", "huc12_2026"),
    }
    sql, parameters, kwargs = calls.pop()
    assert "BETWEEN" not in sql
    assert sql.count("loc_id = ?") == 2
    assert parameters == ["watershed.parquet", "USA-HUC-0101000201", "huc12_2026",
                          "watershed.parquet", "USA-HUC-1810010001", "huc12_2026"]
    assert kwargs == {"raw_geoparquet": True, "max_threads": 1}


def test_bounded_family_shape_read_returns_only_requested_ids(tmp_path):
    import pyarrow as pa
    import pyarrow.parquet as pq

    from mapmover.queries.points import read_bounded_family_shape_rows

    bank = tmp_path / "family.parquet"
    pq.write_table(pa.table({
        "loc_id": ["TST-A", "TST-B", "TST-B", "TST-D"],
        "source_edition": ["first", "first", "second", "second"],
        "geometry": [b"a", b"b", b"c", b"d"],
    }), bank, row_group_size=2)

    assert read_bounded_family_shape_rows(bank, ["TST-B", "TST-C"]) == [
        ("TST-B", "first", b"b"),
        ("TST-B", "second", b"c"),
    ]
    assert read_bounded_family_shape_rows(bank, ["TST-B"], max_decoded_bytes=1) is None
