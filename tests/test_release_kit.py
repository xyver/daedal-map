"""Release kit: the format, the program contract, build, and verify.

The Launcher trusts a release only through these checks, so they lock the
format: a rebuild gives the same bytes, a released version cannot change,
and every tampered pointer, manifest, artifact, or program.json is caught.
"""

from __future__ import annotations

import json
import zipfile
from pathlib import Path

import pytest

from release_kit import build, format as release_format, notes, program, verify
from release_kit.archive_members import validated_zip_files


def program_doc(**changes):
    doc = {
        "schema_version": "1.0.0", "product": "example-mcp", "title": "Example MCP", "version": "1.0.0",
        "kind": "mcp_service",
        "start": {"command": ["{python}", "server.py", "--port", "{port}"], "port": 8123},
        "runtime": {"type": "shared_python", "requirements": "requirements.txt"},
        "uses": {"geometry": True},
    }
    doc.update(changes)
    return doc


CHANGELOG = b"""# Example MCP changelog

## 1.0.0 - released (2026-11-05)

### Added

- Serves geometry tools
  over local MCP.

### Fixed

- Port conflicts are reported.

## 0.9.0

- First trial.
"""


def program_files(doc=None):
    return {
        "program.json": json.dumps(doc or program_doc()).encode("utf-8"),
        "server.py": b"print('serving')\n",
        "requirements.txt": b"mcp==1.0\n",
        "CHANGELOG.md": CHANGELOG,
    }


def test_valid_program_has_no_issues():
    assert program.program_issues(program_doc(), program_files()) == []


@pytest.mark.parametrize("changes, expected", [
    ({"kind": "plugin"}, "kind must be one of"),
    ({"start": None}, "needs start.command"),
    ({"start": {"command": ["{python}", "server.py", "{token}"]}}, "unknown placeholder {token}"),
    ({"start": {"command": ["{python}", "server.py", "--port", "{port}"]}}, "start.port is required"),
    ({"start": {"command": ["{python}", "missing.py"]}}, "does not contain"),
    ({"runtime": {"type": "shared_python"}}, "needs runtime.requirements"),
    ({"kind": "map_extension", "start": None}, "declares extends.product"),
    ({"kind": "map_extension", "extends": {"product": "daedalmap-mapping"}}, "declares extends.product"),
    ({"extends": {"product": "daedalmap-mapping", "interface": 1}}, "only a map_extension has extends"),
    ({"uses": {"network": True}}, "uses may only set"),
    ({"product": "../escape"}, "invalid product"),
])
def test_program_contract_rejects(changes, expected):
    issues = program.program_issues(program_doc(**changes), program_files())
    assert any(expected in issue for issue in issues), issues


def test_map_extension_may_start_its_own_tool():
    doc = program_doc(kind="map_extension", extends={"product": "daedalmap-mapping", "interface": 1})
    assert program.program_issues(doc, program_files()) == []


def test_manifest_records_its_source(tmp_path):
    source = {"repository": "https://example.org/repo", "commit": "a" * 40, "clean": True}
    build.write_release(program_files(), tmp_path, package_id="example-mcp", profile="program",
                        version="1.0.0", source=source)
    assert verify.read_release(tmp_path).manifest["source"] == source
    with pytest.raises(release_format.ReleaseFormatError, match="40-character"):
        build.write_release(program_files(), tmp_path / "b", package_id="example-mcp", profile="program",
                            version="1.0.0", source=dict(source, commit="abc"))


def test_cli_tool_needs_no_start_or_python():
    doc = program_doc(kind="cli_tool", start=None, runtime={"type": "none"})
    assert program.program_issues(doc, ["program.json"]) == []


def test_build_is_deterministic_and_verifies(tmp_path):
    first = build.write_release(program_files(), tmp_path / "a", package_id="example-mcp", profile="program",
                                version="1.0.0", published_at="2026-11-05T00:00:00Z")
    second = build.write_release(program_files(), tmp_path / "b", package_id="example-mcp", profile="program",
                                 version="1.0.0", published_at="2026-11-05T00:00:00Z")
    assert first["artifact"].read_bytes() == second["artifact"].read_bytes()
    assert first["manifest"].read_bytes() == second["manifest"].read_bytes()
    release = verify.read_release(tmp_path / "a")
    assert (release.package_id, release.profile, release.version) == ("example-mcp", "program", "1.0.0")
    assert release.program["kind"] == "mcp_service"
    assert [item["path"] for item in release.manifest["files"]] == [
        "CHANGELOG.md", "program.json", "requirements.txt", "server.py"]
    assert release.manifest["notes"] == {
        "label": "released (2026-11-05)",
        "sections": {"Added": ["Serves geometry tools over local MCP."], "Fixed": ["Port conflicts are reported."]}}


def test_collect_skips_caches(tmp_path):
    (tmp_path / "pkg" / "__pycache__").mkdir(parents=True)
    (tmp_path / "pkg" / "__pycache__" / "x.pyc").write_bytes(b"cache")
    (tmp_path / "pkg" / "a.py").write_bytes(b"a")
    assert list(build.collect(tmp_path / "pkg")) == ["a.py"]


def test_released_version_cannot_change(tmp_path):
    build.write_release(program_files(), tmp_path, package_id="example-mcp", profile="program", version="1.0.0")
    changed = program_files()
    changed["server.py"] = b"print('changed')\n"
    with pytest.raises(release_format.ReleaseFormatError, match="already released"):
        build.write_release(changed, tmp_path, package_id="example-mcp", profile="program", version="1.0.0")


def test_program_release_must_match_its_program_json(tmp_path):
    with pytest.raises(release_format.ReleaseFormatError, match="version"):
        build.write_release(program_files(), tmp_path, package_id="example-mcp", profile="program", version="2.0.0")
    with pytest.raises(release_format.ReleaseFormatError, match="needs program.json"):
        build.write_release({"a.txt": b"a"}, tmp_path, package_id="example-mcp", profile="program", version="1.0.0")


def test_data_release_needs_no_program_json(tmp_path):
    build.write_release({"data/table.parquet": b"PAR1"}, tmp_path, package_id="example-pack", profile="data",
                        version="1.0.0")
    assert verify.read_release(tmp_path).program is None


def _released(tmp_path):
    paths = build.write_release(program_files(), tmp_path, package_id="example-mcp", profile="program",
                                version="1.0.0", published_at="2026-11-05T00:00:00Z")
    return paths


def test_verify_catches_an_edited_manifest(tmp_path):
    paths = _released(tmp_path)
    manifest = json.loads(paths["manifest"].read_bytes())
    manifest["published_at"] = "2027-01-01T00:00:00Z"
    paths["manifest"].write_bytes(build.canonical_json(manifest))
    with pytest.raises(verify.ReleaseCheckError, match="manifest_sha256"):
        verify.read_release(tmp_path)


def test_verify_catches_a_replaced_artifact(tmp_path):
    paths = _released(tmp_path)
    paths["artifact"].write_bytes(build.deterministic_zip({"program.json": b"{}"}))
    with pytest.raises(verify.ReleaseCheckError, match="size and sha256"):
        verify.read_release(tmp_path)


def test_verify_reports_inventory_drift(tmp_path):
    files = program_files()
    paths = build.write_release(files, tmp_path, package_id="example-mcp", profile="program", version="1.0.0",
                                published_at="2026-11-05T00:00:00Z")
    manifest = json.loads(paths["manifest"].read_bytes())
    tampered = dict(files, **{"extra.py": b"x"})
    artifact = build.deterministic_zip(tampered)
    paths["artifact"].write_bytes(artifact)
    manifest["artifact"].update(size_bytes=len(artifact), sha256=build.sha256_bytes(artifact))
    manifest_bytes = build.canonical_json(manifest)
    paths["manifest"].write_bytes(manifest_bytes)
    pointer = json.loads(paths["pointer"].read_bytes())
    pointer["manifest_sha256"] = build.sha256_bytes(manifest_bytes)
    paths["pointer"].write_bytes(build.canonical_json(pointer))
    with pytest.raises(verify.ReleaseCheckError) as caught:
        verify.read_release(tmp_path)
    assert caught.value.issues == ["artifact holds extra.py, which the manifest does not list"]


def test_pointer_must_agree_with_manifest():
    manifest = release_format.build_manifest(
        package_id="a", profile="data", version="1.0.0", channel="stable", published_at="t",
        artifact={"filename": "a-1.0.0.zip", "size_bytes": 1, "sha256": "0" * 64},
        files=[{"path": "x", "size_bytes": 1, "sha256": "0" * 64}])
    pointer = release_format.build_pointer(package_id="b", profile="data", channel="stable", version="1.0.0",
                                           manifest_sha256="0" * 64, updated_at="t")
    assert "pointer package_id does not match the manifest package_id" in release_format.pointer_issues(pointer, manifest)


def test_inventory_rejects_escapes_and_duplicates():
    good = {"size_bytes": 1, "sha256": "0" * 64}
    with pytest.raises(release_format.ReleaseFormatError, match="relative file path"):
        release_format.normalize_inventory([dict(good, path="../x")])
    with pytest.raises(release_format.ReleaseFormatError, match="twice"):
        release_format.normalize_inventory([dict(good, path="x"), dict(good, path="x")])


def test_changelog_entries_parse_with_sections_summaries_and_continuations():
    entries = notes.parse_changelog(CHANGELOG.decode() + "\n## Geometry 1.2.6\n\nCompacted storage.\n\n### Changed\n\n- Storage.\n")
    assert [entry["version"] for entry in entries] == ["1.0.0", "0.9.0", "1.2.6"]
    assert entries[1]["sections"] == {"Changes": ["First trial."]}
    assert entries[2]["summary"] == "Compacted storage."


def test_program_release_needs_a_changelog_entry(tmp_path):
    files = program_files()
    files["CHANGELOG.md"] = b"# Example\n\n## 0.9.0\n\n- First trial.\n"
    with pytest.raises(release_format.ReleaseFormatError, match="no entry for 1.0.0"):
        build.write_release(files, tmp_path, package_id="example-mcp", profile="program", version="1.0.0")
    del files["CHANGELOG.md"]
    with pytest.raises(release_format.ReleaseFormatError, match="needs CHANGELOG.md"):
        build.write_release(files, tmp_path, package_id="example-mcp", profile="program", version="1.0.0")
    files["CHANGELOG.md"] = b"# Example\n\n## 1.0.0\n\n### Added\n"
    with pytest.raises(release_format.ReleaseFormatError, match="at least one change"):
        build.write_release(files, tmp_path, package_id="example-mcp", profile="program", version="1.0.0")


def test_verify_catches_a_changelog_that_no_longer_matches(tmp_path):
    paths = _released(tmp_path)
    files = program_files()
    files["CHANGELOG.md"] = CHANGELOG.replace(b"Port conflicts are reported.", b"Something else.")
    artifact = build.deterministic_zip(files)
    manifest = json.loads(paths["manifest"].read_bytes())
    manifest["artifact"].update(size_bytes=len(artifact), sha256=build.sha256_bytes(artifact))
    for item in manifest["files"]:
        if item["path"] == "CHANGELOG.md":
            item.update(size_bytes=len(files["CHANGELOG.md"]), sha256=build.sha256_bytes(files["CHANGELOG.md"]))
    paths["artifact"].write_bytes(artifact)
    manifest_bytes = build.canonical_json(manifest)
    paths["manifest"].write_bytes(manifest_bytes)
    pointer = json.loads(paths["pointer"].read_bytes())
    pointer["manifest_sha256"] = build.sha256_bytes(manifest_bytes)
    paths["pointer"].write_bytes(build.canonical_json(pointer))
    with pytest.raises(verify.ReleaseCheckError, match="manifest notes differ"):
        verify.read_release(tmp_path)


def test_every_program_in_the_repo_meets_the_contract_and_has_its_patch_notes():
    root = Path(__file__).resolve().parents[1] / "tools"
    found = sorted(root.glob("*/program.json"))
    assert len(found) == 6
    for path in found:
        doc = json.loads(path.read_text(encoding="utf-8"))
        assert program.program_issues(doc) == [], path
        changelog = path.with_name("CHANGELOG.md").read_text(encoding="utf-8")
        assert notes.notes_for(changelog, doc["version"])["sections"], path


def test_zip_entries_are_fixed(tmp_path):
    data = build.deterministic_zip({"b.txt": b"b", "a.txt": b"a"})
    path = tmp_path / "x.zip"
    path.write_bytes(data)
    with zipfile.ZipFile(path) as archive:
        infos = archive.infolist()
    assert [info.filename for info in infos] == ["a.txt", "b.txt"]
    assert {info.date_time for info in infos} == {build.FIXED_TIMESTAMP}
    assert {info.external_attr >> 16 for info in infos} == {0o100644}


@pytest.mark.parametrize("member", ["../escape.txt", "/absolute.txt", "C:/drive.txt", "safe/../escape.txt", r"safe\..\escape.txt"])
def test_archive_member_validator_rejects_traversal(tmp_path, member):
    archive_path = tmp_path / "unsafe.zip"
    with zipfile.ZipFile(archive_path, "w") as archive:
        archive.writestr(member, b"unsafe")
    with zipfile.ZipFile(archive_path) as archive, pytest.raises(ValueError):
        validated_zip_files(archive, tmp_path / "extract")


def test_archive_member_validator_rejects_case_collisions(tmp_path):
    archive_path = tmp_path / "collision.zip"
    with zipfile.ZipFile(archive_path, "w") as archive:
        archive.writestr("Data/Rows.parquet", b"one")
        archive.writestr("data/rows.parquet", b"two")
    with zipfile.ZipFile(archive_path) as archive, pytest.raises(ValueError):
        validated_zip_files(archive, tmp_path / "extract")
