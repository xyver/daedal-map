from contracts.mcp_discovery import mcp_full_pack_detail
from contracts.pack_registry import free_pack_ids, paid_pack_ids, pack_profile

DISASTER_PACKS = frozenset({
    "earthquakes", "floods", "hurricanes", "tornadoes",
    "tsunamis", "volcanoes", "wildfires",
})


def test_disaster_packs_use_authored_free_lane():
    assert DISASTER_PACKS <= set(free_pack_ids())
    assert not DISASTER_PACKS & set(paid_pack_ids())
    assert all(pack_profile(pack_id)["pricing"] == "free" for pack_id in DISASTER_PACKS)


def test_get_pack_surfaces_build_identity_and_source_citation():
    pack = {
        "pack_id": "hurricanes", "pack_version": "1.2.0", "build_id": "example-build",
        "build_changes": ["Updated event data"], "paid_data_calls": False,
        "material_policy": {
            "citation": {"text": "NOAA IBTrACS source citation"},
            "attribution": {"text": "NOAA IBTrACS attribution"},
        },
    }
    detail = mcp_full_pack_detail(pack, catalog="data")
    assert detail["build_id"] == "example-build"
    assert detail["build_changes"] == ["Updated event data"]
    assert detail["citation"] == "NOAA IBTrACS source citation"
    assert detail["attribution_text"] == "NOAA IBTrACS attribution"
    assert "pricing" not in detail
