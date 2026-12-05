"""The Mapping CLI must produce URLs accepted by the shared Explore router."""

import base64
import importlib.util
import json
from pathlib import Path

import pytest


MODULE_PATH = Path(__file__).resolve().parents[1] / "tools" / "mapping" / "mapctl.py"
SPEC = importlib.util.spec_from_file_location("mapctl", MODULE_PATH)
mapctl = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(mapctl)


def test_pack_default_uses_existing_route():
    assert mapctl.build_view_url("http://127.0.0.1:7000", pack_id="earthquakes") == (
        "http://127.0.0.1:7000/?pack=earthquakes"
    )


def test_metric_view_uses_shared_share_state():
    url = mapctl.build_view_url(
        "http://127.0.0.1:7000", pack_id="factbook", source_id="world_factbook",
        metric="population", geo_level="admin_0", year_start=1990, year_end=2025,
    )
    encoded = url.split("?state=", 1)[1]
    state = json.loads(base64.urlsafe_b64decode(encoded + "=" * (-len(encoded) % 4)))
    assert state == {
        "v": 1, "lane": "explore", "overlays": [],
        "loads": [{
            "kind": "source", "source_id": "world_factbook", "pack_id": "factbook",
            "mode": "metrics", "metric": "population", "geo_level": "admin_0",
            "year_start": 1990, "year_end": 2025,
        }],
    }


def test_metric_requires_source_id():
    with pytest.raises(ValueError, match="source-id"):
        mapctl.build_view_url("http://127.0.0.1:7000", pack_id="factbook", metric="population")
