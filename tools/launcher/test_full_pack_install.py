"""Full data bundles use published file identities, not a legacy ZIP manifest."""
import hashlib
import json
from pathlib import Path
import sys
import zipfile

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from full_pack_install import install_full_pack, matches_full_zip


def fixture(tmp_path, pack="first", build="a" * 16, split=False):
    sid = pack + "_source"
    prefix = f"data/sources/{sid}/"
    items = {"metadata.json": json.dumps({"source_id": sid, "pack_id": pack}).encode(),
             "reference.json": b"{}", "one.parquet": build.encode(), "two.parquet": b"two"}
    release = {"version": "1.1.0", "build_id": build,
               "pack": {"pack_id": pack, "pack_version": "1.1.0", "source_ids": [sid], "build_id": build},
               "sources": [{"source_id": sid, "pack_id": pack, "runtime_primary_file": "one.parquet"}],
               "files": [{"archive_path": prefix + k, "bytes": len(v), "sha256": hashlib.sha256(v).hexdigest()}
                         for k, v in items.items()], "bundles": []}
    paths = {}
    for i in range(2 if split else 1):
        url = f"https://downloads.daedalmap.com/{pack}/{build}/{i}.zip"
        path = tmp_path / f"{pack}-{build}-{i}.zip"
        paths[url] = path
        group = {"url": url, "id": str(i), "members": []}
        with zipfile.ZipFile(path, "w") as z:
            for key, body in items.items():
                if split and key == ("one.parquet" if i else "two.parquet"):
                    continue
                name = key if split else prefix + key
                z.writestr(name, body)
                group["members"].append({"name": name, "archive_path": prefix + key})
        release["bundles"].append(group)
    return release, paths


def direct_files(paths, calls):
    def download(url, target):
        assert "/downloadable/full/" in url and "/bundle/" not in url
        calls.append(url)
        for path in paths.values():
            with zipfile.ZipFile(path) as archive:
                if target.name in archive.namelist():
                    target.write_bytes(archive.read(target.name))
                    return
        raise AssertionError(url)
    return download


def test_multiple_packs_same_version_update_flattened_and_overlapping_members(tmp_path):
    root = tmp_path / "runtime"
    first, paths = fixture(tmp_path)
    archive = next(iter(paths.values()))
    assert matches_full_zip(archive, first)
    install_full_pack(root, pack_id="first", release=first, archive_path=archive)
    other, paths = fixture(tmp_path, "second", split=True)
    assert not matches_full_zip(next(iter(paths.values())), other)
    calls = []
    other.pop("bundles")
    install_full_pack(root, pack_id="second", release=other, download=direct_files(paths, calls))
    assert len(set(calls)) == len(calls) == 4
    newer, paths = fixture(tmp_path, build="b" * 16)
    install_full_pack(root, pack_id="first", release=newer, archive_path=next(iter(paths.values())))
    catalog = json.loads((root / "data/catalog.json").read_bytes())
    state = json.loads((root / "state/pack_state.json").read_bytes())
    assert state["active_pack_ids"] == ["first", "second"]
    assert {e["pack_id"]: e["build_id"] for e in state["installed_packs"]} == {"first": "b" * 16, "second": "a" * 16}
    assert catalog["total_sources"] == catalog["total_packs"] == 2
    for row in catalog["sources"]:
        path = root / "data" / row["path"]
        assert (path / "two.parquet").read_bytes() == b"two"
        assert (path / "one.parquet").read_bytes() == (b"b" if row["pack_id"] == "first" else b"a") * 16


def test_corrupt_later_bundle_leaves_existing_library_unchanged(tmp_path):
    root = tmp_path / "runtime"
    first, paths = fixture(tmp_path)
    install_full_pack(root, pack_id="first", release=first, archive_path=next(iter(paths.values())))
    state = root / "state/pack_state.json"
    catalog = root / "data/catalog.json"
    before = state.read_bytes(), catalog.read_bytes()
    bad, paths = fixture(tmp_path, build="b" * 16, split=True)
    later = list(paths.values())[1]
    with zipfile.ZipFile(later) as z:
        contents = {name: z.read(name) for name in z.namelist()}
    with zipfile.ZipFile(later, "w") as z:
        for name, data in contents.items():
            z.writestr(name, b"{x" if name == "reference.json" else data)
    with pytest.raises(ValueError, match="SHA-256"):
        install_full_pack(root, pack_id="first", release=bad,
                          download=direct_files({later: later, **paths}, []))
    assert (state.read_bytes(), catalog.read_bytes()) == before


@pytest.mark.parametrize("bad", ["../escape", "data/../escape", "data/escaped:ads", "data/con.txt", "data/X."])
def test_bad_catalog_paths_rejected_before_install(tmp_path, bad):
    release, paths = fixture(tmp_path)
    release["files"][0]["archive_path"] = bad
    release["bundles"][0]["members"][0]["archive_path"] = bad
    archive = next(iter(paths.values()))
    assert not matches_full_zip(archive, release)
    with pytest.raises(ValueError):
        install_full_pack(tmp_path / "runtime", pack_id="first", release=release, archive_path=archive)
    assert not (tmp_path / "runtime").exists()


def test_full_metadata_can_supply_an_offline_only_source(tmp_path):
    release, paths = fixture(tmp_path, split=True)
    release["sources"] = []
    result = install_full_pack(tmp_path / "runtime", pack_id="first", release=release,
                               download=direct_files(paths, []))
    assert result["source_count"] == 1


def test_unlisted_member_is_rejected(tmp_path):
    release, paths = fixture(tmp_path)
    archive = next(iter(paths.values()))
    with zipfile.ZipFile(archive, "a") as z:
        z.writestr("extra.txt", "unexpected")
    assert not matches_full_zip(archive, release)
    with pytest.raises(ValueError, match="inventory"):
        install_full_pack(tmp_path / "runtime", pack_id="first", release=release, archive_path=archive)
