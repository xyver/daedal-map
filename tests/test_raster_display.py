"""Local bundle discovery and the independent Ops snapshot path."""
import asyncio
import json

from starlette.requests import Request

from mapmover.resource_policy import request_resources
from mapmover.routes import raster


def test_local_scene_discovery_is_file_and_request_scoped(tmp_path, monkeypatch):
    monkeypatch.setattr(raster, "GLOBAL_DIR", tmp_path)
    monkeypatch.setattr(raster, "is_cloud_mode", lambda: False)
    monkeypatch.setattr(raster, "get_source_path", lambda sid: None)
    monkeypatch.setenv("DAEDALMAP_ACCESS_MODE", "local_wrapper")
    monkeypatch.setenv("S3_BUCKET", "configured")
    ocean = tmp_path / "climate/ocean_sst"
    clips = ocean / "rasters/clip_bundles"
    clips.mkdir(parents=True)
    (ocean / "metadata.json").write_text(json.dumps({
        "source_id": "ocean_sst", "raster_products": {"scene_rasters": {
            "scenes": [{"period": "OCEAN"}, {"period": "OCEAN_LATEST"}, {"period": "../other"}]}}}))
    (clips / "OCEAN.msgpack").write_bytes(b"history")
    (clips / "OCEAN_LATEST.msgpack").touch()
    assert not raster.installed_raster_periods()
    with request_resources(local=True):
        assert not raster._prefer_published_raster_reads()
        assert raster.installed_raster_periods() == {"ocean_sst": ["OCEAN"]}
        catalog = raster._load_scene_catalog("ocean_sst")
        assert raster._load_clip_bundle_bytes("ocean_sst", catalog, "OCEAN") == b"history"
        monkeypatch.setattr(raster, "get_source_path", lambda sid: tmp_path / "chosen")
        monkeypatch.setattr(raster, "load_source_metadata", lambda sid: None)
        assert "ocean_sst" not in raster.installed_raster_periods()


def test_ops_snapshot_without_historical_pack(monkeypatch):
    monkeypatch.setattr(raster, "is_cloud_mode", lambda: True)
    monkeypatch.setattr(raster, "load_source_metadata", lambda sid: None)
    calls = []
    def fetch(path, *, published):
        calls.append((path, published))
        return b"snapshot"
    monkeypatch.setattr(raster, "_cloud_object_bytes", fetch)
    def get(period):
        request = Request({"type": "http", "headers": []})
        return asyncio.run(raster.get_raster_clip_bundle("ocean_sst", period, request))
    assert get("OCEAN_LATEST").body == b"snapshot"
    assert get("OCEAN").status_code == 404
    assert calls == [("global/climate/ocean_sst/rasters/clip_bundles/OCEAN_LATEST.msgpack", True)]
