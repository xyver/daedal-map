from __future__ import annotations

from unittest import mock

import pandas as pd
from shapely.geometry import Polygon

from mapmover.runtime.temporal_admin_point_query import _presented_name, resolve_points


def test_temporal_point_uses_selected_year_and_exact_polygon():
    rows = []
    for year in (2021, 2024):
        for level in range(4):
            rows.append({"loc_id": f"CAN-{level}-{year}", "admin_level": level,
                         "source_year": year, "geometry_hash": f"hash-{level}-{year}",
                         "bbox_min_lon": 0.0, "bbox_max_lon": 1.0,
                         "bbox_min_lat": 0.0, "bbox_max_lat": 1.0})
    rows.append({"loc_id": "CAN-TRIANGLE-2024", "admin_level": 3,
                 "source_year": 2024, "geometry_hash": "false-positive",
                 "bbox_min_lon": 0.0, "bbox_max_lon": 1.0,
                 "bbox_min_lat": 0.0, "bbox_max_lat": 1.0})
    frame = pd.DataFrame(rows)
    square = Polygon([(0, 0), (1, 0), (1, 1), (0, 1)]).wkb
    triangle = Polygon([(0, 0), (1, 0), (0, 1)]).wkb

    def selected_edition(_release, level, *, as_of):
        return {"source_year": int(as_of[:4]), "admin_level": level}

    def shape(_release, level, loc_id, *, as_of):
        year = int(as_of[:4])
        assert str(year) in loc_id
        return {"loc_id": loc_id, "admin_level": level, "name": loc_id,
                "parent_loc_id": "CAN", "source_year": year,
                "source_edition": {"source_year": year},
                "geometry_hash": loc_id, "geometry": triangle if "TRIANGLE" in loc_id else square}

    with (mock.patch("mapmover.runtime.temporal_admin_point_query.selected",
                     return_value=({}, {"sha256": "source-hash"})),
          mock.patch("mapmover.runtime.temporal_admin_point_query._catalog_index",
                     return_value=("point/manifest.json", "manifest-hash")),
          mock.patch("mapmover.runtime.temporal_admin_point_query._open_index", return_value=frame),
          mock.patch("mapmover.runtime.temporal_admin_point_query.select_edition", side_effect=selected_edition),
          mock.patch("mapmover.runtime.temporal_admin_point_query.read_shape", side_effect=shape)):
        old = resolve_points("CAN", [{"lon": 0.75, "lat": 0.75}], as_of="2021-06-01")[0]
        new = resolve_points("CAN", [{"lon": 0.75, "lat": 0.75}], as_of="2024-06-01")[0]
    assert old["matched"]["loc_id"] == "CAN-3-2021"
    assert new["matched"]["loc_id"] == "CAN-3-2024"
    assert len(new["stack"]) == 4
    assert new["resolution_mode"] == "selected_source_edition_exact"
    assert new["query_layout"] == "country_admin_spine_temporal_shallow"


def test_historical_canadian_province_name_keeps_source_label():
    row = _presented_name({"admin_level": 1, "name": "Nova Scotia / Nouvelle-?cosse"}, "CAN")
    assert row == {"name": "Nova Scotia", "source_name": "Nova Scotia / Nouvelle-?cosse"}
    assert _presented_name({"admin_level": 1, "name": "Nova Scotia"}, "CAN") == {"name": "Nova Scotia"}
