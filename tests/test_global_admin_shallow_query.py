import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import pandas as pd
from shapely.geometry import box

from mapmover.runtime.global_admin_shallow_query import resolve_global_admin_shallow_points


class GlobalAdminShallowQueryTests(unittest.TestCase):
    def test_one_global_pack_resolves_bulk_points_without_country_translation(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            boxes = [
                ("USA", 0, None, "United States", box(0, 0, 10, 10)),
                ("USA-GTX", 1, "USA", "Texas", box(0, 0, 10, 10)),
                ("USA-GTX-GHARRIS", 2, "USA-GTX", "Harris", box(1, 1, 3, 3)),
                ("USA-GTX-GOTHER", 2, "USA-GTX", "Global-only area", box(4, 4, 6, 6)),
            ]
            pd.DataFrame([
                {"loc_id": loc_id, "admin_level": level,
                 "bbox_min_lon": shape.bounds[0], "bbox_min_lat": shape.bounds[1],
                 "bbox_max_lon": shape.bounds[2], "bbox_max_lat": shape.bounds[3]}
                for loc_id, level, _parent, _name, shape in boxes
            ]).to_parquet(root / "bbox.parquet", index=False)
            for level in range(3):
                pd.DataFrame([
                    {"loc_id": loc_id, "admin_level": level, "parent_id": parent,
                     "name": name, "geometry_wkb": shape.wkb}
                    for loc_id, row_level, parent, name, shape in boxes if row_level == level
                ]).to_parquet(root / f"admin_{level}.parquet", index=False)
            layout = {"bbox_index": root / "bbox.parquet",
                      "release": "1.1.1",
                      **{f"admin_{level}": root / f"admin_{level}.parquet" for level in range(3)}}
            with patch("mapmover.runtime.global_admin_shallow_query._selected_layout", return_value=layout):
                results = resolve_global_admin_shallow_points([
                    {"lon": 2, "lat": 2}, {"lon": 5, "lat": 5}, {"lon": 20, "lat": 20},
                ])
        self.assertEqual(results[0]["deepest_resolved_loc_id"], "USA-GTX-GHARRIS")
        self.assertNotIn("deep_scope_loc_id", results[0])
        self.assertEqual([row["loc_id"] for row in results[0]["stack"]],
                         ["USA", "USA-GTX", "USA-GTX-GHARRIS"])
        self.assertEqual(results[0]["matched"]["baseline_loc_id"], "USA-GTX-GHARRIS")
        self.assertNotIn("id_translation", results[0]["matched"])
        self.assertEqual(results[0]["admin2_systems"]["geometry_source"], "GeoBoundaries Admin 2")
        self.assertIn("different areas", results[0]["admin2_systems"]["relationship"])
        self.assertEqual(results[1]["deepest_resolved_loc_id"], "USA-GTX-GOTHER")
        self.assertNotIn("deep_scope_loc_id", results[1])
        self.assertEqual(results[1]["admin2_systems"], results[0]["admin2_systems"])
        self.assertEqual(results[2]["error"]["code"], "no_point_overlap")
        self.assertIn("family=water_body", results[2]["error"]["message"])

    def test_unselected_layout_keeps_existing_admin0_path_available(self):
        with patch("mapmover.runtime.global_admin_shallow_query._selected_layout", return_value=None):
            self.assertIsNone(resolve_global_admin_shallow_points([{"lon": 0, "lat": 0}]))

    def test_canada_economic_region_is_not_reported_as_census_division(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            rows = [("CAN", 0, "", "Canada"),
                    ("CAN-GNT", 1, "CAN", "Northwest Territories"),
                    ("CAN-GNT-GER", 2, "CAN-GNT", "Northwest Territories")]
            polygon = box(0, 0, 2, 2)
            pd.DataFrame([{"loc_id": loc_id, "admin_level": level,
                           "bbox_min_lon": 0, "bbox_min_lat": 0,
                           "bbox_max_lon": 2, "bbox_max_lat": 2}
                          for loc_id, level, _parent, _name in rows]).to_parquet(root / "bbox.parquet")
            for level in range(3):
                pd.DataFrame([{"loc_id": loc_id, "admin_level": level,
                               "parent_id": parent, "name": name,
                               "geometry_wkb": polygon.wkb}
                              for loc_id, row_level, parent, name in rows if row_level == level]
                             ).to_parquet(root / f"admin_{level}.parquet")
            layout = {"bbox_index": root / "bbox.parquet",
                      "release": "1.1.1", **{f"admin_{level}": root / f"admin_{level}.parquet"
                                          for level in range(3)}}
            with patch("mapmover.runtime.global_admin_shallow_query._selected_layout", return_value=layout):
                result = resolve_global_admin_shallow_points([{"lon": 1, "lat": 1}])[0]
        self.assertEqual(result["deepest_resolved_loc_id"], "CAN-GNT")
        self.assertEqual(result["deepest_resolved_admin_level"], 1)


if __name__ == "__main__":
    unittest.main()
