"""A catalog selects an immutable temporal manifest by hash and safe key."""
import hashlib
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from mapmover.runtime import detail_temporal_mcp as mcp


class ManifestSelectionTests(unittest.TestCase):
    def test_owner_partitioned_shape_keeps_date_selection_when_opening_exact_source_bytes(self):
        from mapmover.runtime.detail_temporal_release import read_shape, read_shape_metadata

        selected = {"route_based": True, "records": {2: [{
            "source_year": 2022, "selection_start": "2022-01-01", "selection_end_exclusive": None,
        }]}}
        with patch("mapmover.runtime.detail_temporal_routes.read") as read:
            for lookup in (read_shape, read_shape_metadata):
                lookup(selected, 2, "TST-COUNTY", as_of="2022-05-01")
                edition = read.call_args.args[2]
                self.assertEqual(edition["as_of"], "2022-05-01")
                self.assertEqual(edition["selection_basis"], "as_of_source_edition")

    def test_owner_partition_uses_only_the_bank_for_the_exact_route_pin(self):
        metadata = {"admin_level": 4, "source_year": 2026, "source_owner": "TST-01",
                    "source_package_manifest": "geometry/selected/manifest.json",
                    "source_package_manifest_sha256": "a" * 64}
        spec = {"access_kind": "owner_partitioned_temporal_routes"}
        fixture = {"geometry_banks": [
            {"bank_id": name, "scope": "TST", "family_id": "administrative", "owner": "TST-01"}
            for name in ("current", "other")
        ], "family_edition_index": [
            {"bank_id": "current", "scope_id": "TST", "family_id": "administrative", "owner": "TST-01",
             "source_release_id": metadata["source_package_manifest"], "source_package_manifest_sha256": "a" * 64,
             "admin_level": 4, "edition_year": 2026},
            {"bank_id": "other", "scope_id": "TST", "family_id": "administrative", "owner": "TST-01",
             "source_release_id": metadata["source_package_manifest"], "source_package_manifest_sha256": "b" * 64,
             "admin_level": 4, "edition_year": 2026},
        ]}
        with (patch.object(mcp, "_read", return_value=(metadata, spec)),
              patch.object(mcp, "load_geometry_catalog", return_value=fixture)):
            row, = mcp.access_rows(["TST-01-TRACT"])
            self.assertEqual(row["bank_id"], "current")
            fixture["family_edition_index"][1]["source_package_manifest_sha256"] = "a" * 64
            row, = mcp.access_rows(["TST-01-TRACT"])
            self.assertIsNone(row["bank_id"])

    def test_point_before_coverage_returns_available_editions_without_opening_shapes(self):
        from mapmover.routes.mcp import _shape_resolve_point_payload, _tool_result
        from mapmover.runtime import temporal_admin_point_query as point

        release = {"records": {0: [{"source_year": 2006, "selection_start": "2006-01-01"},
                                   {"source_year": 2008, "selection_start": "2008-01-01"}]}}
        with (patch.object(point, "selected", return_value=(release, {})),
              patch.object(point, "_catalog_index", return_value=("index", "pin")),
              patch.object(point, "_open_index") as loaded):
            raw, = point.resolve_points("CAN", [{"lon": 0, "lat": 0}], as_of="2003-01-01")
        loaded.assert_not_called()
        shaped = _shape_resolve_point_payload(raw, "case")
        result = _tool_result(shaped, is_error=True)["structuredContent"]
        self.assertEqual(result["error"]["code"], "as_of_before_coverage")
        self.assertEqual(result["error"]["earliest_available_date"], "2006-01-01")
        self.assertEqual(result["error"]["available_source_years"], [2006, 2008])
        self.assertEqual(result["guidance"]["action"], "choose_available_source_date")

    def test_selects_versioned_manifest_and_rejects_wrong_hash(self):
        with tempfile.TemporaryDirectory() as temp:
            base = Path(temp)
            root = base / "geometry/units/CAN/releases/can_geometry_1_3_7"
            root.mkdir(parents=True)
            payload = b"pinned temporal revision"
            (root / "release_manifest_v10.json").write_bytes(payload)
            spec = {"path": root.relative_to(base).as_posix(),
                    "manifest_name": "release_manifest_v10.json",
                    "sha256": hashlib.sha256(payload).hexdigest()}
            with (patch.object(mcp, "DATA_ROOT", base),
                  patch.object(mcp, "load_geometry_catalog", return_value={
                      "country_profiles": [{"country_code": "CAN", "detail_temporal_release": spec}]}),
                  patch.object(mcp, "load_release", return_value={"release": {"unit": "CAN"}}) as load):
                mcp._open.cache_clear()
                self.assertIsNotNone(mcp.selected("CAN-BC"))
                load.assert_called_once_with(root, manifest_name="release_manifest_v10.json", manifest_bytes=payload)
                spec["sha256"] = "0" * 64
                mcp._open.cache_clear()
                with self.assertRaisesRegex(ValueError, "manifest drift"):
                    mcp.selected("CAN-BC")
                spec["sha256"] = hashlib.sha256(payload).hexdigest()
                spec["manifest_name"] = "../release_manifest.json"
                with self.assertRaisesRegex(ValueError, "unsafe Detail release manifest"):
                    mcp.selected("CAN-BC")
            mcp._open.cache_clear()

    def test_shape_batch_keeps_other_selected_items_when_one_item_fails(self):
        spec = {"bank_ids_by_source_edition": {"1:2024": "admin_1", "2:2024": "admin_2"}}
        metadata = {
            "source_year_coverage": {"start": 2024}, "name": "Selected",
            "parent_loc_id": "TST", "centroid_lon": 0.5, "centroid_lat": 0.5,
            "bbox": [0, 0, 1, 1], "source_year": 2024,
            "source_edition": "2024", "geometry_hash": "hash",
        }
        rows = [
            {**metadata, "loc_id": "TST-GOOD", "admin_level": 1},
            {**metadata, "loc_id": "TST-BAD", "admin_level": 2},
        ]
        with (patch.object(mcp, "declaration", return_value=spec),
              patch.object(mcp, "_bank", side_effect=lambda _spec, level, _year:
                           "admin_1" if level == 1 else (_ for _ in ()).throw(ValueError("bad bank path")))):
            result = mcp.references(["TST-GOOD", "TST-BAD"], preselected_rows=rows)
        self.assertEqual(result["available"], 1)
        self.assertTrue(result["results"][0]["ok"])
        self.assertFalse(result["results"][1]["ok"])
        self.assertEqual(result["results"][1]["error"]["code"], "shape_unavailable")

    def test_absent_source_edition_is_reported_per_shape(self):
        with (patch.object(mcp, "declaration", return_value={"unit": "TST"}),
              patch.object(mcp, "_read", side_effect=ValueError("source edition unavailable"))):
            selected = mcp.access_rows(["TST-PROVINCE"], source_year=2007)
            result = mcp.references(["TST-PROVINCE"], source_year=2007, preselected_rows=selected)
        item, = result["results"]
        self.assertFalse(item["has_shape"])
        self.assertEqual(item["error"]["code"], "source_edition_unavailable")


class RevisionRouteTests(unittest.TestCase):
    def test_additive_identity_revision_overrides_prior_bundle_route(self):
        from mapmover.runtime.detail_temporal_release import _selected_package_routes
        old = "geometry/CAN/old/manifest.json"
        new = "geometry/CAN/names_v13/manifest.json"
        bundle = {"packages": [{"level": 1, "year": 2016,
                                "manifest": old, "sha256": "a" * 64}]}
        release = {"files": [{"path": new, "sha256": "b" * 64}],
                   "routes": [{"admin_level": 1, "source_year": 2016,
                               "source_package_manifest": new,
                               "source_package_manifest_sha256": "b" * 64}]}
        self.assertEqual(_selected_package_routes(release, bundle), [
            {"level": 1, "year": 2016, "manifest": new, "sha256": "b" * 64}])
        release["routes"][0]["source_package_manifest_sha256"] = "c" * 64
        with self.assertRaisesRegex(ValueError, "not pinned"):
            _selected_package_routes(release, bundle)


class RevisedCompactBankTests(unittest.TestCase):
    def test_bbox_reads_compact_candidates_in_one_batch(self):
        import pandas as pd
        from mapmover.runtime import detail_temporal_release as temporal

        ids = ["TST-01-01", "TST-01-02"]
        geometry = b"geometry"
        digest = hashlib.sha256(geometry).hexdigest()
        shapes = pd.DataFrame({"loc_id": ids, "geometry": geometry, "geometry_hash": digest})
        identities = pd.DataFrame({"loc_id": ids, "name": ["First", "Second"],
                                   "parent_loc_id": "TST-01", "has_shape": True, "valid_to": ""})
        package = {"compact_history_manifest": {"path": "history"},
                   "output_hashes": {"edition/identity_versions.parquet": "a" * 64}}
        selected = {
            "root": Path("."),
            "records": {2: [{"source_year": 2025, "selection_start": "2025-01-01",
                            "selection_end_exclusive": None}]},
            "packages": {(2, 2025): package},
            "index": {},
        }
        with (patch.object(temporal, "_selected", side_effect=lambda root, path: root / path),
              patch.object(temporal, "_member_pin", return_value=True),
              patch.object(temporal, "_compact_shapes", return_value=shapes) as compact,
              patch.object(temporal, "select_rows", return_value=identities)):
            result = temporal.read_bbox_shapes(selected, 2, ids, as_of="2025-03-01")
        compact.assert_called_once_with(selected, package, ids)
        self.assertEqual([row["loc_id"] for row in result], ids)
        self.assertTrue(all(row["parent_loc_id"] == "TST-01" for row in result))

    def test_absent_identity_does_not_open_shape_member(self):
        from mapmover.runtime import detail_temporal_release as temporal

        package = {"compact_history_manifest": {"path": "history"}}
        selected = {
            "root": Path("."),
            "records": {1: [{"source_year": 2025, "selection_start": "2025-01-01",
                            "selection_end_exclusive": None}]},
            "packages": {(1, 2025): package},
            "index": {},
        }
        with patch.object(temporal, "_single", side_effect=KeyError("identity unavailable")) as read:
            with self.assertRaisesRegex(KeyError, "identity unavailable"):
                temporal.read_shape_metadata(selected, 1, "TST-MISSING")
        read.assert_called_once()
        self.assertEqual(read.call_args.args[2], "/identity_versions.parquet")

    def test_name_revision_keeps_original_pinned_shape_bank(self):
        import pandas as pd
        from unittest.mock import patch
        from mapmover.runtime import detail_temporal_release as temporal
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            original = root / "geometry/CAN/original"
            revised = root / "geometry/CAN/names_v13"
            (original / "shapes").mkdir(parents=True)
            revised.mkdir(parents=True)
            (original / "manifest.json").write_bytes(b"original manifest")
            (original / "shapes/edition_index.parquet").write_bytes(b"original index")
            (revised / "manifest.json").write_bytes(b"revised manifest")
            geometry = b"exact shape"
            package = {"compact_history_manifest": {"path": "history"},
                       "output_hashes": {"geometry/CAN/original/shapes/edition_index.parquet": "a" * 64},
                       "release_id": "revised"}
            selected = {"root": root, "records": {1: [{"source_year": 2020,
                        "selection_start": "2020-01-01", "selection_end_exclusive": None}]},
                        "packages": {(1, 2020): package},
                        "index": {"packages": [{"level": 1, "year": 2020,
                                  "manifest": "geometry/CAN/names_v13/manifest.json"}]},
                        "member_hashes": {"geometry/CAN/original/manifest.json": "b" * 64}}
            shape_row = {"geometry": geometry, "geometry_hash": hashlib.sha256(geometry).hexdigest(),
                         "source_id": "source"}
            identity = {"has_shape": True, "parent_loc_id": "CAN", "name": "Corrected"}
            with (patch.object(temporal, "_member_pin", return_value=True),
                  patch.object(temporal, "read_compact_edition_history_rows",
                               return_value=pd.DataFrame([shape_row])) as compact,
                  patch.object(temporal, "_single", return_value=identity) as identity_reader,
                  patch.object(temporal, "_spatial_row") as spatial_reader):
                result = temporal.read_shape(selected, 1, "CAN-BC", source_year=2020,
                                             include_spatial_metadata=False)
            compact.assert_called_once_with(original, ["CAN-BC"], include_geometry_hash=True)
            self.assertEqual(identity_reader.call_count, 1)
            spatial_reader.assert_not_called()
            self.assertNotIn("bbox", result)
            self.assertEqual(result["name"], "Corrected")


if __name__ == "__main__":
    unittest.main()
