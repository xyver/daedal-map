"""Selected source bytes must not depend on cache warm-up order or transport."""
import json
from copy import deepcopy

import pytest

from mapmover import data_loading as loader
from mapmover.catalog_surface import catalog_surface_scope


def test_catalog_download_uses_api_selection_and_keeps_sources_aligned(catalogs, monkeypatch):
    import asyncio
    from mapmover.routes.system import download_v1_catalog
    from mapmover.runtime import gdex, nasa_power

    _, _, _, _, put = catalogs
    ids = ["un_sdg", "global_resources", "nws_alerts", gdex.ARCHIVE, "explore_only"]
    packs = [dict(pack_id=k, release_state="draft" if k == "nws_alerts" else "published",
                  catalog_surfaces=["explore"] if k == "explore_only" else ["api"]) for k in ids]
    sources = [dict(p, source_id=p["pack_id"] + "_source") for p in packs]
    put("catalog.json", dict(packs=packs, sources=sources))
    monkeypatch.setenv("GDEX_INDEX_ROOT", "fixture")
    monkeypatch.setattr(nasa_power, "add_remote_catalog", lambda c: c)
    monkeypatch.setattr(gdex, "active", lambda: ([2020], {}, []))
    with catalog_surface_scope("wip"):
        response = asyncio.run(download_v1_catalog())
    exported = json.loads(response.body)
    expected = {"un_sdg", "global_resources", gdex.PACK}
    assert {p["pack_id"] for p in exported["packs"]} == expected
    assert {s["pack_id"] for s in exported["sources"]} == expected
    assert exported["total_packs"] == 3
    assert exported["total_sources"] == 2 + len(gdex.FAMILIES)
    assert {s["source_id"] for s in exported["sources"] if s["pack_id"] == gdex.PACK} == set(gdex.FAMILIES)
    assert exported["runtime_pack_state"]["active_pack_ids"] == sorted(expected)
    assert "attachment" in response.headers["content-disposition"]
    assert len(loader._load_agent_api_catalog()["packs"]) == 5


@pytest.fixture(params=["local", "cloud"])
def catalogs(request, tmp_path, monkeypatch):
    loader.clear_catalog_cache()
    remote, reads = {}, []
    monkeypatch.setattr(loader, "DATA_ROOT", tmp_path)
    monkeypatch.setattr(loader, "get_catalog_path", lambda: tmp_path / "catalog.json")
    monkeypatch.setattr(loader, "get_wip_catalog_path", lambda: tmp_path / "wip_catalog.json")
    monkeypatch.setattr(loader, "get_data_plane_mode", lambda: request.param)
    monkeypatch.setattr(loader, "_use_wip_catalog_for_local_runtime", lambda: False)

    def fetch(path):
        reads.append(path)
        if path not in remote:
            raise FileNotFoundError(path)
        return deepcopy(remote[path])

    def put(path, payload):
        remote[path] = deepcopy(payload)
        destination = tmp_path / path
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.write_text(json.dumps(payload), encoding="utf-8")

    monkeypatch.setattr(loader, "_fetch_json_from_s3", fetch)
    for surface, filename in [("published", "catalog.json"), ("wip", "wip_catalog.json")]:
        source = {"source_id": "shared", "pack_id": "sample", "path": f"{surface}/metric",
                  "catalog_surfaces": ["api", "explore"], "edition": surface}
        put(filename, {"sources": [source], "packs": []})
        put(f"{surface}/metric/metadata.json", {"source_id": "shared", "edition": surface})
        put(f"{surface}/metric/reference.json", {"edition": surface})
    yield request.param, tmp_path, remote, reads, put
    loader.clear_catalog_cache()


@pytest.mark.parametrize("first", ["published", "wip"])
def test_surface_switch_selects_paths_metadata_and_reference(catalogs, first):
    _mode, root, _remote, _reads, _put = catalogs
    second = "wip" if first == "published" else "published"
    for surface in (first, second, first):
        with catalog_surface_scope(surface):
            assert loader.get_source_path("shared") == root / surface / "metric"
            metadata = loader.load_source_metadata("shared")
            assert metadata["edition"] == surface
            assert loader.load_source_reference("shared") == {"edition": surface}
            metadata["edition"] = "caller mutation"
            assert loader.load_source_metadata("shared")["edition"] == surface


def test_unknown_source_does_not_guess_legacy_path(catalogs):
    _mode, _root, _remote, reads, put = catalogs
    put("global/ghost/metadata.json", {"edition": "unselected"})
    put("wip_catalog.json", {"sources": [{"source_id": "ghost", "path": "global/ghost"}]})
    with catalog_surface_scope("published"):
        assert loader.get_source_path("ghost") is None
        assert loader.load_source_metadata("ghost") is None
        assert loader.load_source_reference("ghost") is None
    assert reads == [] or set(reads) == {"catalog.json"}


def test_missing_wip_does_not_reenter_or_substitute_published(catalogs):
    _mode, root, remote, reads, _put = catalogs
    del remote["wip_catalog.json"]
    (root / "wip_catalog.json").unlink()
    with catalog_surface_scope("wip"):
        assert loader.load_catalog()["sources"] == []
        assert loader.load_catalog()["sources"] == []
        assert loader.get_source_path("shared") is None
    assert "catalog.json" not in reads
    with pytest.raises(RuntimeError, match="wip catalog refresh failed"):
        loader.load_full_catalog(force_refresh=True)


def test_catalog_refresh_replaces_cached_source_contract(catalogs):
    _mode, _root, _remote, _reads, put = catalogs
    with catalog_surface_scope("published"):
        assert loader.load_source_metadata("shared")["edition"] == "published"
        put("catalog.json", {"sources": [{"source_id": "shared", "path": "replacement"}]})
        put("replacement/metadata.json", {"edition": "replacement"})
        loader.load_catalog(force_refresh=True)
        assert loader.load_source_metadata("shared") == {"edition": "replacement"}
        put("catalog.json", {"sources": [], "packs": []})
        loader.load_catalog(force_refresh=True)
        assert loader.load_source_metadata("shared") is None


def test_catalog_ttl_refreshes_metadata_even_when_path_is_unchanged(catalogs, monkeypatch):
    _mode, _root, _remote, _reads, put = catalogs
    clock = [1000.0]
    monkeypatch.setattr(loader.time, "time", lambda: clock[0])
    with catalog_surface_scope("published"):
        assert loader.load_source_metadata("shared")["edition"] == "published"
        put("published/metric/metadata.json", {"edition": "new contract"})
        clock[0] += loader._CATALOG_TTL_SECONDS + 1
        assert loader.load_source_metadata("shared") == {"edition": "new contract"}


def test_cold_overlay_projection_reads_selected_metadata_without_recursion(catalogs, monkeypatch):
    def project(raw, **_kwargs):
        assert loader.load_source_metadata("shared")["edition"] == "published"
        return raw
    monkeypatch.setattr(loader, "build_active_catalog", project)
    with catalog_surface_scope("explore"):
        assert loader.load_catalog()["sources"][0]["source_id"] == "shared"


@pytest.mark.parametrize("path", [None, "", "../escape", "/absolute", "C:/escape", "C:relative", "\\server/share"])
def test_invalid_selected_path_is_rejected(catalogs, path):
    _mode, _root, _remote, _reads, put = catalogs
    put("catalog.json", {"sources": [{"source_id": "shared", "path": path}]})
    with catalog_surface_scope("published"), pytest.raises(ValueError, match="safe catalog path"):
        loader.get_source_path("shared")


@pytest.mark.parametrize("catalogs", ["cloud"], indirect=True)
def test_cloud_miss_never_reads_local_or_wip_and_metadata_fallback_recovers(catalogs):
    mode, _root, remote, reads, _put = catalogs
    del remote["published/metric/metadata.json"]
    del remote["published/metric/reference.json"]
    with catalog_surface_scope("published"):
        assert loader.load_source_metadata("shared")["edition"] == "published"
        assert loader.load_source_reference("shared") is None
        remote["published/metric/metadata.json"] = {"edition": "recovered"}
        assert loader.load_source_metadata("shared") == {"edition": "recovered"}
        del remote["catalog.json"]
        loader.clear_catalog_cache()
        assert loader.get_source_path("shared") is None
    assert "wip_catalog.json" not in reads
