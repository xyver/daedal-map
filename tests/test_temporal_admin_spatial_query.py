from __future__ import annotations
from unittest import mock

import pandas as pd
from shapely.geometry import Polygon

from mapmover.runtime.temporal_admin_point_query import resolve_bbox
from mapmover.runtime.temporal_admin_deep_query import resolve_points as resolve_deep_points


def test_historical_bbox_selects_source_year_and_requires_exact_overlap():
    frame = pd.DataFrame([
        {"loc_id": f"CAN-BC-{year}", "admin_level": 3, "source_year": year,
         "bbox_min_lon": 0., "bbox_min_lat": 0., "bbox_max_lon": 1., "bbox_max_lat": 1.}
        for year in (2021, 2024)
    ])
    square = Polygon([(0, 0), (1, 0), (1, 1), (0, 1)]).wkb
    corners = [{"lon": 0.6, "lat": 0.6}, {"lon": 0.8, "lat": 0.6},
               {"lon": 0.6, "lat": 0.8}, {"lon": 0.8, "lat": 0.8}]
    def edition(_release, level, *, as_of):
        return {"source_year": int(as_of[:4])}
    def shape(_release, level, loc_id, *, as_of):
        return {"loc_id": loc_id, "name": loc_id, "admin_level": level,
                "parent_loc_id": "CAN-BC", "source_year": int(as_of[:4]),
                "source_edition": edition(None, level, as_of=as_of), "geometry_hash": loc_id,
                "geometry": square}
    with (mock.patch("mapmover.runtime.temporal_admin_point_query.selected", return_value=({}, {"sha256": "source"})),
          mock.patch("mapmover.runtime.temporal_admin_point_query._catalog_index", return_value=("idx/manifest.json", "pin")),
          mock.patch("mapmover.runtime.temporal_admin_point_query._open_index", return_value=frame),
          mock.patch("mapmover.runtime.temporal_admin_point_query.select_edition", side_effect=edition),
          mock.patch("mapmover.runtime.temporal_admin_point_query.read_shape", side_effect=shape)):
        result = resolve_bbox("CAN", corners, as_of="2021-06-01")
    assert result["best_match"]["loc_id"] == "CAN-BC-2021"
    assert result["selected_source_years"]["3"] == 2021


def test_historical_deep_point_keeps_mixed_source_years_and_owner():
    frame = pd.DataFrame([{"loc_id": "CAN-BC-DEEP", "admin_level": 5, "source_year": 2021,
                           "bbox_min_lon": 0., "bbox_min_lat": 0., "bbox_max_lon": 1., "bbox_max_lat": 1.}])
    square = Polygon([(0, 0), (1, 0), (1, 1), (0, 1)]).wkb
    shallow = {"stack": [{"loc_id": "CAN-BC", "admin_level": 1, "source_year": 2025}],
               "deep_scope_loc_id": "CAN-BC"}
    with (mock.patch("mapmover.runtime.temporal_admin_deep_query._context", return_value=({}, frame)),
          mock.patch("mapmover.runtime.temporal_admin_deep_query.resolve_shallow_points", return_value=[shallow]),
          mock.patch("mapmover.runtime.temporal_admin_deep_query.select_edition", side_effect=lambda _r, level, *, as_of: {"source_year": 2021}),
          mock.patch("mapmover.runtime.temporal_admin_deep_query.read_shape", return_value={
              "loc_id": "CAN-BC-DEEP", "name": "Deep", "parent_loc_id": "CAN-BC",
              "source_year": 2021, "source_edition": {"source_year": 2021},
              "geometry_hash": "hash", "geometry": square})):
        result = resolve_deep_points("CAN", "CAN-BC", [{"lon": 0.5, "lat": 0.5}], as_of="2025-06-01")[0]
    assert result["matched"]["source_year"] == 2021
    assert result["stack"][0]["source_year"] == 2025
    assert result["deep_scope_loc_id"] == "CAN-BC"
