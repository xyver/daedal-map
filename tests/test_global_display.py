"""Selected-release geometry contracts for app and MCP consumers."""
import hashlib
import json
from pathlib import Path

import duckdb
import pandas as pd
import pytest
from shapely.geometry import box

from mapmover import duckdb_helpers
from mapmover.runtime import global_admin0_display as runtime


def record(path, root):
    return {"path": path.relative_to(root).as_posix(), "sha256": hashlib.sha256(path.read_bytes()).hexdigest()}


@pytest.fixture
def selected(tmp_path, monkeypatch):
    root = tmp_path
    full = root / "geometry/full"
    display = root / "geometry/display"
    full.mkdir(parents=True)
    display.mkdir(parents=True)
    pd.DataFrame({"loc_id": ["FRA", "JPN"], "name": ["France", "Japan"],
                  "parent_id": ["WORLD", "WORLD"], "admin_level": [0, 0],
                  "has_polygon": [True, True]}).to_parquet(full / "names.parquet")
    pd.DataFrame({"loc_id": ["FRA", "JPN"], "admin_level": [0, 0],
                  "geometry_wkb": [box(0, 0, 1, 1).wkb, box(2, 2, 3, 3).wkb]}).to_parquet(display / "shapes.parquet")
    pd.DataFrame({"loc_id": ["FRA", "JPN"], "bbox_min_lon": [0, 2], "bbox_min_lat": [0, 2],
                  "bbox_max_lon": [1, 3], "bbox_max_lat": [1, 3]}).to_parquet(full / "bounds.parquet")
    def manifest(folder, **extra):
        artifacts = [record(p, folder) for p in folder.glob("*.parquet")]
        p = folder / "manifest.json"
        p.write_text(json.dumps({"release_unit": "GLOBAL", "version": "test", "artifacts": artifacts, **extra}))
        r = record(p, root)
        return {"manifest_path": r["path"], "manifest_sha256": r["sha256"]}
    full_release = manifest(full)
    layout = {"layout_id": "global_admin0_display_v1", "full_release": full_release,
              "display_release": manifest(display, full_manifest_sha256=full_release["manifest_sha256"]),
              "display_member": "shapes.parquet", "identity_member": "names.parquet", "bounds_member": "bounds.parquet"}
    monkeypatch.setattr(runtime, "DATA_ROOT", root)
    monkeypatch.setattr(runtime, "load_geometry_catalog", lambda: {"runtime_query_layouts": {"global_admin0_display": layout}})
    monkeypatch.setattr(runtime, "is_cloud_mode", lambda: False)
    monkeypatch.setattr(duckdb_helpers, "is_cloud_mode", lambda: False)
    with duckdb.connect() as connection:
        monkeypatch.setattr(duckdb_helpers, "_get_thread_connection", lambda: connection)
        yield root, layout


def test_app_and_mcp_share_names_and_selected_shapes(selected):
    from mapmover.runtime.global_admin0_query import load_global_admin0_identities
    from mapmover.runtime.order_executor_runtime import _load_global_country_display_rows
    raw = runtime.load_global_display_rows(["FRA"])
    assert raw["name"].tolist() == ["France"]
    assert isinstance(raw.iloc[0]["geometry"], (bytes, bytearray, memoryview))
    app = _load_global_country_display_rows(["FRA"])
    assert app.iloc[0]["geometry"]["type"] == "Polygon"
    assert app.iloc[0]["name"] == load_global_admin0_identities(["FRA"])["FRA"]["name"]


def test_metadata_reuses_selected_release_index(selected, monkeypatch):
    original = runtime.read_admin0_source
    calls = []
    def read(*args, **kwargs):
        calls.append(kwargs)
        return original(*args, **kwargs)
    monkeypatch.setattr(runtime, "read_admin0_source", read)
    rows = runtime.load_global_display_rows(include_geometry=False)
    assert len(rows) == 2 and "geometry" not in rows and "geometry_wkb" not in rows
    assert rows["bbox_max_lon"].tolist() == [1, 3]
    assert len(calls) == 2
    runtime.load_global_display_rows(["FRA"], include_geometry=False)
    assert len(calls) == 2


@pytest.mark.parametrize("ids", [[], ["UNKNOWN"]])
def test_empty_selection_never_loads_every_country(selected, ids):
    assert runtime.load_global_display_rows(ids).empty


def test_no_catalog_selection_has_no_legacy_fallback(selected, monkeypatch):
    monkeypatch.setattr(runtime, "load_geometry_catalog", lambda: {})
    with pytest.raises(ValueError, match="No Global"):
        runtime.load_global_display_rows()


def test_different_releases_rejected(selected):
    root, layout = selected
    path = root / layout["display_release"]["manifest_path"]
    data = json.loads(path.read_text())
    data["full_manifest_sha256"] = "0" * 64
    path.write_text(json.dumps(data))
    layout["display_release"]["manifest_sha256"] = record(path, root)["sha256"]
    with pytest.raises(ValueError, match="different releases"):
        runtime.load_global_display_rows()


@pytest.mark.parametrize("member", ["../names.parquet", "/names.parquet", "missing.parquet"])
def test_invalid_member_rejected(selected, member):
    selected[1]["identity_member"] = member
    with pytest.raises(ValueError, match="member"):
        runtime.load_global_display_rows()


def test_changed_bytes_rejected(selected):
    path = selected[0] / "geometry/display/shapes.parquet"
    runtime.load_global_display_rows()
    path.write_bytes(path.read_bytes() + b"changed")
    with pytest.raises(ValueError, match="hash mismatch"):
        runtime.load_global_display_rows()


@pytest.mark.parametrize("names", [["FRA", "FRA"], ["JPN", "XXX"]])
def test_duplicate_or_missing_names_rejected(selected, monkeypatch, names):
    original = runtime.read_admin0_source
    def read(source, **kwargs):
        if kwargs.get("only") and "name" in kwargs["only"]:
            return pd.DataFrame({"loc_id": names, "name": ["One", "Two"],
                                 "parent_id": ["WORLD", "WORLD"], "admin_level": [0, 0],
                                 "has_polygon": [True, True]})
        return original(source, **kwargs)
    monkeypatch.setattr(runtime, "read_admin0_source", read)
    with pytest.raises(ValueError, match="unique|missing identity|missing bounds"):
        runtime.load_global_display_rows()


def test_controlled_cloud_uses_same_selection(selected, monkeypatch):
    root, _ = selected
    expected = runtime.load_global_display_rows(["JPN"])
    calls = []
    def transport(path, *, lane):
        calls.append((path, lane))
        return (root / path).read_bytes()
    monkeypatch.setattr(runtime, "is_cloud_mode", lambda: True)
    monkeypatch.setattr(runtime, "read_artifact_bytes", transport)
    actual = runtime.load_global_display_rows(["JPN"])
    assert actual.to_dict("records") == expected.to_dict("records")
    assert len(calls) == 5 and all(lane == "active" for _, lane in calls)


def test_cloud_corrupt_manifest_rejected(selected, monkeypatch):
    monkeypatch.setattr(runtime, "is_cloud_mode", lambda: True)
    monkeypatch.setattr(runtime, "read_artifact_bytes", lambda *a, **k: b"{}")
    with pytest.raises(ValueError, match="hash mismatch"):
        runtime.load_global_display_rows()


def test_viewport_uses_selected_display_bounds(selected):
    from mapmover.geometry_handlers import get_countries_in_bbox, load_country_bounds
    assert set(load_country_bounds()) == {"FRA", "JPN"}
    assert get_countries_in_bbox(0.2, 0.2, 0.8, 0.8) == ["FRA"]
    assert get_countries_in_bbox(20, 20, 21, 21) == []


def test_caller_cannot_mutate_shared_cache(selected):
    rows = runtime.load_global_display_rows()
    rows.loc[0, "name"] = "Changed"
    assert runtime.load_global_display_rows(["FRA"]).iloc[0]["name"] == "France"


def test_mcp_names_do_not_require_display_shape_file(selected):
    from mapmover.runtime.global_admin0_query import load_global_admin0_identities
    (selected[0] / "geometry/display/shapes.parquet").unlink()
    result = load_global_admin0_identities(["FRA"])
    assert result["FRA"]["name"] == "France"
    assert result["FRA"]["admin_level"] == 0


@pytest.mark.parametrize("missing", [False, True])
def test_bounds_are_read_from_release_index(selected, monkeypatch, missing):
    original = runtime.read_admin0_source
    def read(source, **kwargs):
        result = original(source, **kwargs)
        if kwargs.get("only") and "bbox_min_lon" in kwargs["only"]:
            if missing:
                return result[result.loc_id != "FRA"]
            result.loc[result.loc_id == "FRA", "bbox_min_lon"] = -10
        return result
    monkeypatch.setattr(runtime, "read_admin0_source", read)
    if missing:
        with pytest.raises(ValueError, match="missing bounds"):
            runtime.load_global_display_rows()
    else:
        assert runtime.load_global_display_rows(["FRA"]).iloc[0]["bbox_min_lon"] == -10


@pytest.mark.parametrize("cloud", [False, True])
def test_metadata_and_viewport_never_open_display_shapes(selected, monkeypatch, cloud):
    from mapmover.geometry_handlers import get_countries_in_bbox
    root, _ = selected
    (root / "geometry/display/shapes.parquet").unlink()
    calls = []
    def transport(path, *, lane):
        calls.append(path)
        return (root / path).read_bytes()
    monkeypatch.setattr(runtime, "is_cloud_mode", lambda: cloud)
    monkeypatch.setattr(runtime, "read_artifact_bytes", transport)
    rows = runtime.load_global_display_rows(include_geometry=False)
    assert rows["name"].tolist() == ["France", "Japan"]
    assert get_countries_in_bbox(0.2, 0.2, 0.8, 0.8) == ["FRA"]
    assert "geometry" not in rows
    assert not any(path.endswith("shapes.parquet") for path in calls)
    with pytest.raises(FileNotFoundError):
        runtime.load_global_display_rows(["FRA"])


def test_admin0_metadata_excludes_subdivisions_and_identity_only_rows(selected, monkeypatch):
    original = runtime.read_admin0_source
    def read(source, **kwargs):
        result = original(source, **kwargs)
        if kwargs.get("only") and "name" in kwargs["only"]:
            return pd.concat([result, pd.DataFrame([
                {"loc_id": "FRA-X", "name": "Subdivision", "parent_id": "FRA", "admin_level": 1, "has_polygon": True},
                {"loc_id": "ZZZ", "name": "Identity only", "parent_id": "WORLD", "admin_level": 0, "has_polygon": False},
            ])], ignore_index=True)
        return result
    monkeypatch.setattr(runtime, "read_admin0_source", read)
    assert runtime.load_global_display_rows(include_geometry=False)["loc_id"].tolist() == ["FRA", "JPN"]


def test_local_global_index_and_shape_follow_the_same_release(selected, monkeypatch):
    from mapmover.runtime import family_display
    root, layout = selected
    full = root / "geometry/full"
    ref = layout["full_release"]
    manifest = json.loads((full / "manifest.json").read_bytes())
    ids = ["FRA-G1A", "FRA-G1A-G2B"]
    identity = full / "reference_graph/partitions/administrative/identities.parquet"
    bounds = full / "predicate/bbox_index.parquet"
    shapes = full / "families/administrative/shapes.parquet"
    for path in (identity, bounds, shapes):
        path.parent.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(dict(loc_id=ids, admin_level=[1, 2], parent_loc_id=["FRA", ids[0]],
                      name=["Parent", "Child"], has_shape=[True, True])).to_parquet(identity)
    pd.DataFrame(dict(loc_id=ids, family=["administrative"] * 2, bbox_min_lon=[0, 0],
                      bbox_min_lat=[0, 0], bbox_max_lon=[2, 1], bbox_max_lat=[2, 1])).to_parquet(bounds)
    pd.DataFrame(dict(loc_id=ids, geometry=[box(0, 0, size, size).wkb for size in (2, 1)])).to_parquet(shapes)
    manifest["artifacts"].extend(record(path, full) for path in (identity, bounds, shapes))
    src = record(shapes, root)
    manifest["display_selection"] = dict(contract="domain_display_selection_v1", families=[
        dict(family="administrative", source=src["path"], source_sha256=src["sha256"],
             representation="exact", identity=["loc_id"])])
    (full / "manifest.json").write_text(json.dumps(manifest))
    ref["manifest_sha256"] = record(full / "manifest.json", root)["sha256"]
    display_path = root / layout["display_release"]["manifest_path"]
    display = json.loads(display_path.read_bytes())
    display["full_manifest_sha256"] = ref["manifest_sha256"]
    display_path.write_text(json.dumps(display))
    layout["display_release"]["manifest_sha256"] = record(display_path, root)["sha256"]
    monkeypatch.setattr(family_display, "apply_family_display", lambda unit, frame: frame)
    read = runtime.local_global_admin_rows
    assert read("FRA", level=2, bbox=(1.5, 1.5, 2, 2)).empty
    assert read("FRA", level=2, parents=[ids[0]]).loc_id.tolist() == ids[1:]
    assert read("FRA", ids=[ids[1]], shapes=True).geometry.iloc[0] == box(0, 0, 1, 1).wkb
    shapes.write_bytes(b"bad")
    assert read("FRA", level=1).loc_id.tolist() == ids[:1]
    with pytest.raises(ValueError, match="hash mismatch"):
        read("FRA", ids=ids, shapes=True)
    monkeypatch.setattr(runtime, "is_cloud_mode", lambda: True)
    assert read("FRA", level=1).empty
