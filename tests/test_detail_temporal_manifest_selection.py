"""A catalog selects an immutable temporal manifest by hash and safe key."""
import hashlib
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from mapmover.runtime import detail_temporal_mcp as mcp


class ManifestSelectionTests(unittest.TestCase):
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
                load.assert_called_once_with(root, manifest_name="release_manifest_v10.json")
                spec["sha256"] = "0" * 64
                mcp._open.cache_clear()
                with self.assertRaisesRegex(ValueError, "manifest drift"):
                    mcp.selected("CAN-BC")
                spec["sha256"] = hashlib.sha256(payload).hexdigest()
                spec["manifest_name"] = "../release_manifest.json"
                with self.assertRaisesRegex(ValueError, "unsafe Detail release manifest"):
                    mcp.selected("CAN-BC")
            mcp._open.cache_clear()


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


if __name__ == "__main__":
    unittest.main()
