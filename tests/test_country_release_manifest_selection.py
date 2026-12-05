"""The active catalog selects one safe contained country manifest."""

import pytest

from mapmover.runtime.geometry_storage_layout import country_release_manifest_relative


def test_selected_canada_v14_manifest():
    profile = {
        "release_version": "1.3.7",
        "release_manifest_path": "geometry/countries/CAN/releases/1.3.7/control_v14/contained_manifest.json",
    }
    assert country_release_manifest_relative("CAN", profile) == profile["release_manifest_path"]


def test_legacy_release_uses_version_manifest():
    assert country_release_manifest_relative("GBR", {"release_version": "1.2.6"}) == (
        "geometry/countries/GBR/releases/1.2.6/manifest.json"
    )


@pytest.mark.parametrize("path", [
    "geometry/countries/USA/releases/1.3.7/control_v14/contained_manifest.json",
    "geometry/countries/CAN/releases/1.3.6/control_v14/contained_manifest.json",
    "geometry/countries/CAN/releases/1.3.7/../manifest.json",
    "geometry/countries/CAN/releases/1.3.7/control_v14/other.json",
])
def test_selected_manifest_cannot_escape_active_country_release(path):
    with pytest.raises(ValueError, match="unsafe release_manifest_path"):
        country_release_manifest_relative("CAN", {"release_version": "1.3.7", "release_manifest_path": path})
