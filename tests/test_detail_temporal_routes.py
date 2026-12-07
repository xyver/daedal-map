"""Country-neutral temporal route contract and bounded shape read."""
import hashlib
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import pyarrow as pa
import pyarrow.parquet as pq
from shapely.geometry import box
from shapely.wkb import dumps

from mapmover.runtime import detail_temporal_routes as routes
from mapmover.runtime.detail_temporal_mcp import coverage
from mapmover.runtime.detail_temporal_release import (
    load_release, read_identity_metadata, read_shape, select_edition,
)


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


class CountryRouteTests(unittest.TestCase):
    def test_coverage_uses_exact_identity_membership(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            selected = {"route_based": True, "root": root, "records": {2: []}, "routes": {}}
            for year, loc_id, end in ((2021, "USA-CT-001", "2022-01-01"),
                                      (2022, "USA-CT-120", None)):
                identity = root / f"identity_{year}.parquet"
                pq.write_table(pa.table({"loc_id": [loc_id]}), identity)
                selected["routes"][2, year, ""] = {"identity": identity.name,
                                                      "identity_sha256": sha(identity)}
                selected["records"][2].append({"source_year": year,
                    "selection_start": f"{year}-01-01", "selection_end_exclusive": end})
            with patch("mapmover.runtime.detail_temporal_mcp.selected", return_value=(selected, {})):
                self.assertEqual(coverage("USA-CT-120", 2)["source_years"], [2022])
                historical = coverage("USA-CT-001", 2)
                self.assertEqual(historical["source_years"], [2021])
                self.assertFalse(historical["latest_held_edition"])
                self.assertIsNone(coverage("USA-CT-999", 2))

    def test_selected_owner_year_and_member_pins(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            release_dir = root / "geometry/units/TST/releases/test/candidate/temporal_access"
            release_dir.mkdir(parents=True)
            selected = []
            geometry = dumps(box(0, 0, 1, 1))
            for level in range(6):
                owner = "TST-AA" if level >= 4 else ""
                loc_id = "TST-AA-DEEP" if level >= 4 else f"TST-{level}"
                folder = root / f"geometry/units/TST/releases/test/source/admin_{level}"
                folder.mkdir(parents=True)
                identity = folder / "identity_versions.parquet"
                shape = folder / "geometry_index.parquet"
                pq.write_table(pa.Table.from_pylist([{"loc_id": loc_id,
                    "parent_loc_id": None if level == 0 else "TST",
                    "name": "Selected", "source_id": "source"}]), identity)
                pq.write_table(pa.Table.from_pylist([{"loc_id": loc_id,
                    "geometry_hash": hashlib.sha256(geometry).hexdigest(),
                    "geometry": geometry, "bbox_min_lon": 0.0, "bbox_min_lat": 0.0,
                    "bbox_max_lon": 1.0, "bbox_max_lat": 1.0}]), shape)
                identity_rel, shape_rel = (p.relative_to(root).as_posix()
                                           for p in (identity, shape))
                manifest = folder / "manifest.json"
                manifest.write_text(json.dumps({"status": "PASS",
                    "admin_level": level, "source_year": 2024, "owner": owner,
                    "release_id": "test", "output_hashes": {
                        identity_rel: sha(identity), shape_rel: sha(shape)}}))
                selected.append({"admin_level": level, "source_year": 2024,
                    "owner": owner, "source_package_manifest": manifest.relative_to(root).as_posix(),
                    "source_package_manifest_sha256": sha(manifest),
                    "identity": identity_rel, "identity_sha256": sha(identity),
                    "geometry_index": shape_rel, "geometry_index_sha256": sha(shape)})
            release = {"contract": "geometry_redo_detail_temporal_release_v1",
                "profile": "country_temporal_detail", "unit": "TST",
                "release_id": "test", "route_count": len(selected),
                "years_by_level": {str(level): [2024] for level in range(6)},
                "routes": selected}
            (release_dir / "manifest.json").write_text(json.dumps(release))
            with patch.object(routes, "DATA_ROOT", root):
                loaded = load_release(release_dir, manifest_name="manifest.json")
                loc_id = "TST-AA-DEEP"
                row = read_shape(loaded, 5, loc_id, as_of="2024-06-01")
                self.assertEqual(row["geometry_hash"], hashlib.sha256(geometry).hexdigest())
                self.assertEqual(row["parent_loc_id"], "TST")
                self.assertEqual(read_identity_metadata(
                    loaded, 5, loc_id, as_of="2024-06-01")["name"], "Selected")
                with self.assertRaises(KeyError):
                    read_shape(loaded, 5, "TST-BB-DEEP", as_of="2024-06-01")
                with self.assertRaisesRegex(ValueError, "source edition unavailable"):
                    select_edition(loaded, 5, as_of="2023-01-01")
                stale = dict(release)
                stale["routes"] = [dict(row) for row in selected]
                stale["routes"][-1]["source_package_manifest_sha256"] = "0" * 64
                (release_dir / "release_manifest_stale.json").write_text(json.dumps(stale))
                bad = load_release(release_dir, manifest_name="release_manifest_stale.json")
                with self.assertRaisesRegex(ValueError, "manifest drift"):
                    read_shape(bad, 5, loc_id, as_of="2024-06-01")


if __name__ == "__main__":
    unittest.main()
