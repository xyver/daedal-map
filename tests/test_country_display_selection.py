"""Verify catalog-selected country Display without relying on the old country index."""
import hashlib
import json

import pytest

from mapmover.runtime import geometry_loader as loader


@pytest.fixture
def current(tmp_path, monkeypatch):
    monkeypatch.setattr(loader, "GEOMETRY_DIR", tmp_path / "geometry")
    monkeypatch.setattr(loader, "prefer_local_geometry_reads", lambda: True)
    ref = "geometry/countries/CAN/releases/1.4.0/manifest.json"
    profile = dict(country_code="CAN", release_id="can_display", release_version="1.4.0",
                   release_manifest_path=ref)
    monkeypatch.setattr(loader, "load_geometry_catalog", lambda: {"country_profiles": [profile]})
    national = "admin_0_3.parquet"
    deep = "deep/CAN-ON.parquet"
    rows, objects = [], []
    for owner in [national, deep]:
        source = "geometry/countries/CAN/admin_spine/exact/old/" + owner
        path = source if owner == national else "geometry/countries/CAN/admin_spine/serving/display/can_display/" + owner
        rows.append(dict(owner=owner, path=path, source=source, source_sha256="a"*64,
                         representation="exact" if path == source else "display", sha256="b"*64,
                         levels={"2": 1} if owner == national else {"5": 1}))
        objects.append(dict(sha256="a"*64, size_bytes=12, source_paths=[source]))
        if path != source:
            objects.append(dict(sha256="b"*64, size_bytes=10, source_paths=[path]))
    doc = dict(release_id="can_display", release_unit="CAN", version="1.4.0", objects=objects,
               runtime=dict(display_selection=dict(contract="country_display_selection_v1", admin=rows,
                                                    expected_owners=[national, deep])))
    dest = tmp_path / ref
    dest.parent.mkdir(parents=True)

    def save():
        dest.write_bytes(json.dumps(doc).encode())
        profile["release_manifest_sha256"] = hashlib.sha256(dest.read_bytes()).hexdigest()

    save()
    loader.resolve_country_display_release.cache_clear()
    yield profile, doc, save
    loader.resolve_country_display_release.cache_clear()


def test_owner_partitioned_detail_requires_matching_layout_and_owner(current):
    profile, doc, save = current
    directory = "geometry/units/CAN/releases/detail_a/selected/serving_layout/"
    layout = directory + "manifest.json"
    profile.update(detail_release_id="detail_a", query_layout_manifest=layout)
    doc["detail_release_id"] = "detail_a"
    doc["runtime"]["spatial_query_layout"] = layout
    doc["objects"].append(dict(sha256="c"*64, size_bytes=80, source_paths=[layout]))
    for row in doc["runtime"]["display_selection"]["admin"]:
        obj, = [o for o in doc["objects"] if row["source"] in o["source_paths"]]
        row["source"] = directory + row["owner"]
        obj["source_paths"] = [row["source"]]
        if row["representation"] == "exact":
            row["path"] = row["source"]
    save()
    assert loader.resolve_country_display_release("CAN")
    profile["detail_release_id"] = "different"
    assert loader.resolve_country_display_release("CAN") is None
    profile["detail_release_id"] = "detail_a"
    profile["query_layout_manifest"] = layout.replace("CAN", "USA")
    assert loader.resolve_country_display_release("CAN") is None
    profile["query_layout_manifest"] = layout
    doc["objects"].pop()
    save()
    assert loader.resolve_country_display_release("CAN") is None


def test_selected_and_catalog_refresh(current):
    profile, doc, save = current
    assert "exact" in loader.resolve_country_display_geometry_sources("CAN", admin_level=2)[0].parts
    assert "display" in loader.resolve_country_display_geometry_sources("CAN", admin_level=5)[0].parts
    profile["release_manifest_sha256"] = "c"*64
    assert loader.resolve_country_display_release("CAN") is None
    doc["runtime"]["display_selection"]["admin"][1]["source_sha256"] = "d"*64
    save()
    assert loader.resolve_country_display_release("CAN") is None


def test_missing_owner_or_wrong_edition(current):
    profile, doc, save = current
    doc["runtime"]["display_selection"]["admin"].pop()
    save()
    assert loader.resolve_country_display_release("CAN") is None
    profile["release_version"] = "1.3.9"
    assert loader.resolve_country_display_release("CAN") is None


def test_legacy_only_before_opt_in(current, monkeypatch):
    profile, _, _ = current
    old = {"release_id": "legacy"}
    monkeypatch.setattr(loader, "_legacy_display", lambda country: old)
    del profile["release_manifest_sha256"]
    assert loader.resolve_country_display_release("CAN") is old
    profile["release_profile"] = "selected_display"
    assert loader.resolve_country_display_release("CAN") is None


def test_selected_cloud_retries(current, monkeypatch):
    profile, _, _ = current
    path = loader.GEOMETRY_DIR.parent / profile["release_manifest_path"]
    body = path.read_bytes()
    path.rename(path.with_suffix(".unavailable"))
    monkeypatch.setattr(loader, "is_cloud_mode", lambda: True)
    monkeypatch.setattr(loader, "prefer_local_geometry_reads", lambda: False)
    attempts = []

    def read(ref, *, lane):
        attempts.append((ref, lane))
        if len(attempts) == 1:
            raise RuntimeError("unavailable")
        return body

    monkeypatch.setattr(loader, "read_artifact_bytes", read)
    assert loader.resolve_country_display_release("CAN") is None
    assert loader.resolve_country_display_release("CAN")["release_id"] == "can_display"
    assert attempts == [(profile["release_manifest_path"], "active")] * 2


@pytest.mark.parametrize("levels", [{"5": 1}, {"2": 0}, {}, {"2": True}])
def test_invalid_national_levels(current, levels):
    _, doc, save = current
    doc["runtime"]["display_selection"]["admin"][0]["levels"] = levels
    save()
    assert loader.resolve_country_display_release("CAN") is None


def test_selected_display_reuses_pinned_detail_owner(tmp_path):
    from mapmover.runtime.geometry_storage_layout import country_admin_spine_root

    parent = "geometry/countries/CAN/admin_spine/exact/"
    profile = dict(release_id="new", release_profile="selected_display",
                   release_manifest_sha256="a"*64, detail_release_id="old",
                   query_layout_manifest=parent+"old/manifest.json")
    assert country_admin_spine_root(tmp_path, "CAN", profile) == tmp_path / parent / "old"
    for change in ({"release_profile": "detail_primary"}, {"detail_release_id": "other"},
                   {"release_manifest_sha256": ""}, {"detail_release_id": "../old"},
                   {"query_layout_manifest": parent+"other/manifest.json"}):
        assert country_admin_spine_root(tmp_path, "CAN", {**profile, **change}) == tmp_path / parent / "new"


def test_selected_display_uses_inherited_layout_owner_but_keeps_detail_owner(tmp_path, monkeypatch):
    from mapmover.runtime.geometry_storage_layout import selected_layout_owner

    profile = dict(country_code="BRA", release_id="successor", release_version="1.4.0",
                   release_profile="selected_display", release_manifest_sha256="a"*64,
                   detail_release_id="successor", query_layout_manifest=(
                       "geometry/units/BRA/releases/predecessor/selected/serving_layout/manifest.json"),
                   query_layout_manifest_sha256="b"*64,
                   inherited_admin={"predecessor": "predecessor", "release_id": "successor",
                                    "baseline_sha256": "c"*64, "gate2_sha256": "d"*64})
    assert selected_layout_owner("BRA", profile) == "predecessor"

    monkeypatch.setattr(loader, "GEOMETRY_DIR", tmp_path / "geometry")
    monkeypatch.setattr(loader, "prefer_local_geometry_reads", lambda: True)
    ref = "geometry/countries/BRA/releases/1.4.0/manifest.json"
    profile.update(release_manifest_path=ref)
    national = "admin_0_3.parquet"
    directory = "geometry/units/BRA/releases/predecessor/selected/serving_layout/"
    rows, objects = [], []
    for owner in (national,):
        source = directory + owner
        rows.append(dict(owner=owner, path=source, source=source, source_sha256="e"*64,
                         representation="exact", sha256="e"*64, levels={"2": 1}))
        objects.append(dict(sha256="e"*64, size_bytes=12, source_paths=[source]))
    objects.append(dict(sha256="b"*64, size_bytes=80,
                        source_paths=[profile["query_layout_manifest"]]))
    doc = dict(release_id="successor", release_unit="BRA", version="1.4.0",
               detail_release_id="successor", objects=objects,
               runtime={"spatial_query_layout": profile["query_layout_manifest"],
                        "display_selection": {"contract": "country_display_selection_v1",
                                              "admin": rows, "expected_owners": [national]}})
    path = tmp_path / ref
    path.parent.mkdir(parents=True)
    path.write_text(json.dumps(doc), encoding="utf-8")
    profile["release_manifest_sha256"] = hashlib.sha256(path.read_bytes()).hexdigest()
    monkeypatch.setattr(loader, "load_geometry_catalog", lambda: {"country_profiles": [profile]})
    loader.resolve_country_display_release.cache_clear()
    resolved = loader.resolve_country_display_release("BRA")
    assert resolved and resolved["manifest"]["detail_release_id"] == "successor"
    assert resolved["artifacts"][0]["relative_path"] == directory + national
    profile["query_layout_manifest_sha256"] = "f" * 64
    assert loader.resolve_country_display_release("BRA") is None
    profile.pop("query_layout_manifest_sha256")
    assert loader.resolve_country_display_release("BRA") is None
