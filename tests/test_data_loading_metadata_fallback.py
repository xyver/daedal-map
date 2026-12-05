import unittest
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from mapmover import data_loading


class SourceMetadataFallbackTests(unittest.TestCase):
    def setUp(self):
        data_loading.clear_metadata_cache()

    def tearDown(self):
        data_loading.clear_metadata_cache()

    def test_cloud_source_path_prefers_published_catalog_over_stale_wip_cache(self):
        with TemporaryDirectory() as temp, patch(
            "mapmover.data_loading.DATA_ROOT", Path(temp)
        ), patch("mapmover.data_loading.get_data_plane_mode", return_value="cloud"), patch(
            "mapmover.data_loading._requested_catalog_surface", return_value="published"
        ), patch("mapmover.data_loading._catalog_cache", {
            "sources": [{"source_id": "new_mine", "path": "sources/new_mine"}]
        }), patch("mapmover.data_loading._full_catalog_cache", {"sources": []}):
            self.assertEqual(data_loading.get_source_path("new_mine"),
                             Path(temp) / "sources" / "new_mine")

    def test_cloud_source_path_cold_cache_reads_published_catalog_without_recursion(self):
        with TemporaryDirectory() as temp, patch(
            "mapmover.data_loading.DATA_ROOT", Path(temp)
        ), patch("mapmover.data_loading.get_data_plane_mode", return_value="cloud"), patch(
            "mapmover.data_loading._requested_catalog_surface", return_value="published"
        ), patch("mapmover.data_loading._catalog_cache", None), patch(
            "mapmover.data_loading._full_catalog_cache", {"sources": []}
        ), patch("mapmover.data_loading.load_catalog", side_effect=AssertionError("recursive catalog load")), patch(
            "mapmover.data_loading._fetch_json_from_s3", return_value={
                "sources": [{"source_id": "new_mine", "path": "sources/new_mine"}]
            }
        ) as fetch_json:
            self.assertEqual(data_loading.get_source_path("new_mine"),
                             Path(temp) / "sources" / "new_mine")
            fetch_json.assert_called_once_with("catalog.json")

    def test_cloud_source_path_rejects_missing_published_source(self):
        with patch("mapmover.data_loading.get_data_plane_mode", return_value="cloud"), patch(
            "mapmover.data_loading._requested_catalog_surface", return_value="published"
        ), patch("mapmover.data_loading._catalog_cache", {"sources": []}), patch(
            "mapmover.data_loading._full_catalog_cache", {
                "sources": [{"source_id": "new_mine", "path": "global/new_mine"}]
        }):
            with self.assertRaises(KeyError):
                data_loading.get_source_path("new_mine")

    def test_cloud_reference_uses_published_source_path(self):
        with patch("mapmover.data_loading.get_data_plane_mode", return_value="cloud"), patch(
            "mapmover.data_loading._requested_catalog_surface", return_value="published"
        ), patch("mapmover.data_loading._catalog_cache", {
            "sources": [{"source_id": "new_mine", "path": "sources/new_mine"}]
        }), patch("mapmover.data_loading.load_full_catalog", side_effect=AssertionError("WIP catalog used")), patch(
            "mapmover.data_loading._fetch_json_from_s3", return_value={"source_id": "new_mine"}
        ) as fetch_json:
            self.assertEqual(data_loading.load_source_reference("new_mine"), {"source_id": "new_mine"})
            fetch_json.assert_called_once_with("sources/new_mine/reference.json")

    def test_local_catalog_only_loads_overlay_metadata_without_recursing(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            source_dir = root / "global" / "sample"
            source_dir.mkdir(parents=True)
            (source_dir / "metadata.json").write_text(
                json.dumps({"source_id": "sample", "data_version": "1.0"}), encoding="utf-8"
            )
            catalog_path = root / "catalog.json"
            catalog_path.write_text(
                json.dumps({"sources": [{"source_id": "sample", "pack_id": "sample_pack",
                                       "path": "global/sample", "overlay": "Tests/Sample"}],
                            "packs": [{"pack_id": "sample_pack"}]}),
                encoding="utf-8",
            )
            with patch("mapmover.data_loading.DATA_ROOT", root), patch(
                "mapmover.data_loading.get_data_plane_mode", return_value="local"
            ), patch("mapmover.data_loading._use_wip_catalog_for_local_runtime", return_value=False), patch(
                "mapmover.data_loading.get_catalog_path", return_value=catalog_path
            ), patch("mapmover.data_loading._catalog_cache", None), patch(
                "mapmover.data_loading._full_catalog_cache", None
            ), patch("mapmover.data_loading._metadata_cache", {}), patch(
                "mapmover.data_loading.load_full_catalog", side_effect=AssertionError("recursive full catalog load")
            ), patch("mapmover.pack_state.load_pack_state", return_value={
                "catalog_mode": "unmanaged_data_root", "installed_packs": []
            }):
                catalog = data_loading.load_catalog(force_refresh=True)
            self.assertEqual(catalog["total_sources"], 1)
            self.assertIn("Tests", catalog["overlay_tree"])

    def test_cloud_metadata_path_uses_active_catalog_before_wip_catalog(self):
        source_contract = {
            "source_id": "example_monthly_source",
            "path": "global/climate/example_monthly_source",
        }

        with patch("mapmover.data_loading.get_data_plane_mode", return_value="cloud"), patch(
            "mapmover.data_loading._catalog_cache", {"sources": [source_contract]}
        ), patch(
            "mapmover.data_loading.load_catalog", side_effect=AssertionError("metadata lookup must not build active catalog")
        ), patch("mapmover.data_loading.load_full_catalog") as load_full_catalog, patch(
            "mapmover.data_loading._fetch_json_from_s3", return_value={"source_id": "example_monthly_source"}
        ) as fetch_json:
            result = data_loading.load_source_metadata("example_monthly_source")

        self.assertEqual(result["source_id"], "example_monthly_source")
        fetch_json.assert_called_once_with("global/climate/example_monthly_source/metadata.json")
        load_full_catalog.assert_not_called()

    def test_cloud_metadata_failure_uses_embedded_catalog_contract(self):
        source_contract = {
            "source_id": "example_monthly_source",
            "path": "global/climate/example_monthly_source",
            "metrics": {"temperature_c": {"name": "Temperature"}},
            "routing_hints": {"query_aliases": ["example temperature"]},
        }

        with patch("mapmover.data_loading.get_data_plane_mode", return_value="cloud"), patch(
            "mapmover.data_loading._catalog_cache", {"sources": [source_contract]}
        ), patch(
            "mapmover.data_loading.load_full_catalog", return_value={"sources": []}
        ), patch(
            "mapmover.data_loading._fetch_json_from_s3", side_effect=OSError("temporary R2 failure")
        ), patch("mapmover.data_loading.get_source_path"), patch(
            "mapmover.data_loading._allow_local_source_fallback", return_value=False
        ):
            result = data_loading.load_source_metadata("example_monthly_source")

        self.assertEqual(result["source_id"], "example_monthly_source")
        self.assertEqual(result["metrics"]["temperature_c"]["name"], "Temperature")
        self.assertEqual(result["routing_hints"]["query_aliases"], ["example temperature"])


class SourceCatalogIsolationTests(unittest.TestCase):
    def setUp(self):
        data_loading.clear_catalog_cache()

    def tearDown(self):
        data_loading.clear_catalog_cache()

    def test_surface_and_transport_switches_select_the_matching_contract(self):
        from mapmover.catalog_surface import catalog_surface_scope
        with TemporaryDirectory() as temp:
            root = Path(temp)
            catalogs = {}
            for surface in ("published", "wip"):
                folder = root / surface
                folder.mkdir()
                for filename in ("metadata.json", "reference.json"):
                    (folder / filename).write_text(json.dumps({"edition": surface, "transport": "local"}), encoding="utf-8")
                catalogs[surface] = {"sources": [{"source_id": "shared", "path": surface}]}
            mode = ["local"]
            with patch.object(data_loading, "DATA_ROOT", root), patch.object(
                data_loading, "get_data_plane_mode", side_effect=lambda: mode[0]
            ), patch.object(data_loading, "_catalog_cache", catalogs["published"]), patch.object(
                data_loading, "load_full_catalog", return_value=catalogs["wip"]
            ), patch.object(data_loading, "_full_catalog_cache", catalogs["wip"]), patch.object(
                data_loading, "_fetch_json_from_s3",
                side_effect=lambda path: {"edition": path.split("/")[0], "transport": "cloud"}
            ):
                for transport in ("local", "cloud", "local"):
                    mode[0] = transport
                    for surface in ("wip", "published", "wip"):
                        with self.subTest(transport=transport, surface=surface), catalog_surface_scope(surface):
                            self.assertEqual(data_loading.get_source_path("shared"), root / surface)
                            expected = {"edition": surface, "transport": transport}
                            metadata = data_loading.load_source_metadata("shared")
                            self.assertEqual(metadata, expected)
                            self.assertEqual(data_loading.load_source_reference("shared"), expected)
                            metadata["edition"] = "caller mutation"
                            self.assertEqual(data_loading.load_source_metadata("shared"), expected)

    def test_catalog_refresh_invalidates_metadata_at_unchanged_path(self):
        from mapmover.catalog_surface import catalog_surface_scope
        selected = {"sources": [{"source_id": "shared", "path": "selected"}]}
        edition = ["old"]
        def fetch(path):
            return selected if path == "catalog.json" else {"edition": edition[0]}
        with patch.object(data_loading, "get_data_plane_mode", return_value="cloud"), patch.object(
            data_loading, "_fetch_json_from_s3", side_effect=fetch
        ), patch.object(data_loading, "build_active_catalog", side_effect=lambda raw, **kw: raw), catalog_surface_scope("published"):
            data_loading.load_catalog(force_refresh=True)
            self.assertEqual(data_loading.load_source_metadata("shared"), {"edition": "old"})
            edition[0] = "new"
            data_loading.load_catalog(force_refresh=True)
            self.assertEqual(data_loading.load_source_metadata("shared"), {"edition": "new"})
            selected["sources"] = [{"source_id": "other", "path": "other"}]
            data_loading.load_catalog(force_refresh=True)
            self.assertIsNone(data_loading.load_source_metadata("shared"))

    def test_cloud_metadata_fallback_does_not_poison_recovery(self):
        from mapmover.catalog_surface import catalog_surface_scope
        selected = {"sources": [{"source_id": "shared", "path": "selected", "edition": "embedded"}]}
        with patch.object(data_loading, "get_data_plane_mode", return_value="cloud"), patch.object(
            data_loading, "_catalog_cache", selected
        ), patch.object(data_loading, "_allow_local_source_fallback", return_value=False), patch.object(
            data_loading, "_fetch_json_from_s3", side_effect=[OSError("offline"), {"edition": "recovered"}]
        ), catalog_surface_scope("published"):
            self.assertEqual(data_loading.load_source_metadata("shared")["edition"], "embedded")
            self.assertEqual(data_loading.load_source_metadata("shared"), {"edition": "recovered"})

    def test_cached_missing_wip_catalog_does_not_recurse(self):
        import time
        from mapmover.catalog_surface import catalog_surface_scope
        with patch.object(data_loading, "get_data_plane_mode", return_value="cloud"), patch.object(
            data_loading, "_full_catalog_missing_time", time.time()
        ), patch.object(data_loading, "_catalog_cache", {"sources": []}), patch.object(
            data_loading, "_catalog_cache_time", time.time()
        ), patch.object(data_loading, "build_active_catalog", side_effect=lambda raw, **kw: raw), catalog_surface_scope("wip"):
            self.assertEqual(data_loading.load_full_catalog(), {"sources": []})


if __name__ == "__main__":
    unittest.main()
