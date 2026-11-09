"""Check a local release tree from the pointer down to every file in the artifact.

The pointer must pin the manifest's exact bytes, the manifest must match the
artifact's size and sha256, the artifact must hold exactly the files the
manifest lists with their sizes and hashes, and a program's ``program.json``
must meet the contract and agree with the release. Every problem is reported
together.

    python -m release_kit.verify <package root> [--channel stable]
"""

from __future__ import annotations

import argparse
import json
import zipfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from import_kit.hashing import sha256_bytes, sha256_file
from release_kit.format import POINTER_FILE, manifest_issues, pointer_issues, token
from release_kit.format import ReleaseFormatError
from release_kit.notes import CHANGELOG_FILE, notes_for
from release_kit.program import PROGRAM_FILE, program_issues


class ReleaseCheckError(ValueError):
    """A release tree fails one or more checks; ``issues`` lists them all."""

    def __init__(self, issues: list[str]):
        super().__init__("; ".join(issues))
        self.issues = issues


@dataclass(frozen=True)
class Release:
    package_id: str
    profile: str
    channel: str
    version: str
    pointer_path: Path
    manifest_path: Path
    artifact_path: Path
    manifest: dict[str, Any]
    program: dict[str, Any] | None


def _read_json(path: Path, label: str, issues: list[str]) -> tuple[Any, bytes]:
    try:
        data = path.read_bytes()
        return json.loads(data), data
    except (OSError, ValueError) as exc:
        issues.append(f"cannot read the {label} {path}: {exc}")
        return None, b""


def _artifact_issues(artifact_path: Path, manifest: dict[str, Any]) -> tuple[list[str], dict[str, Any] | None]:
    issues = []
    artifact = manifest["artifact"]
    if not artifact_path.is_file():
        return [f"artifact {artifact_path.name} is missing"], None
    if artifact_path.stat().st_size != artifact["size_bytes"] or sha256_file(artifact_path) != artifact["sha256"]:
        return [f"artifact {artifact_path.name} does not match the manifest size and sha256"], None
    expected = {item["path"]: item for item in manifest["files"]}
    program = changelog = None
    with zipfile.ZipFile(artifact_path) as archive:
        names = [info.filename for info in archive.infolist() if not info.is_dir()]
        if len(names) != len(set(names)) or len(names) != len({name.casefold() for name in names}):
            issues.append("artifact has duplicate or case-colliding file paths")
        for name in sorted(set(names) - set(expected)):
            issues.append(f"artifact holds {name}, which the manifest does not list")
        for name in sorted(set(expected) - set(names)):
            issues.append(f"manifest lists {name}, which the artifact does not hold")
        for name in sorted(set(names) & set(expected)):
            data = archive.read(name)
            if len(data) != expected[name]["size_bytes"] or sha256_bytes(data) != expected[name]["sha256"]:
                issues.append(f"{name} does not match its manifest size and sha256")
            if name == PROGRAM_FILE:
                try:
                    program = json.loads(data)
                except ValueError as exc:
                    issues.append(f"{PROGRAM_FILE} is not JSON: {exc}")
            elif name == CHANGELOG_FILE:
                changelog = data.decode("utf-8", errors="replace")
        if changelog is not None:
            try:
                if notes_for(changelog, manifest["version"]) != manifest.get("notes"):
                    issues.append(f"the manifest notes differ from the {CHANGELOG_FILE} entry for {manifest['version']}")
            except ReleaseFormatError as exc:
                issues.append(str(exc))
        if manifest["profile"] == "program":
            if changelog is None:
                issues.append(f"a program release needs {CHANGELOG_FILE} at its root")
            if program is None:
                issues.append(f"a program release needs {PROGRAM_FILE} at its root")
            else:
                issues += [f"{PROGRAM_FILE}: {issue}" for issue in program_issues(program, names)]
                if program.get("product") != manifest["package_id"]:
                    issues.append(f"{PROGRAM_FILE} product does not match the package_id")
                if program.get("version") != manifest["version"]:
                    issues.append(f"{PROGRAM_FILE} version does not match the release version")
    return issues, program


def verify_release_metadata(pointer_bytes: bytes, manifest_bytes: bytes) -> tuple[dict[str, Any], dict[str, Any]]:
    """Verify the exact pointer and manifest bytes before downloading an artifact."""
    issues: list[str] = []
    try:
        pointer = json.loads(pointer_bytes)
    except ValueError as exc:
        raise ReleaseCheckError([f"pointer is not JSON: {exc}"]) from exc
    issues += pointer_issues(pointer)
    try:
        manifest = json.loads(manifest_bytes)
    except ValueError as exc:
        raise ReleaseCheckError([f"manifest is not JSON: {exc}"]) from exc
    issues += manifest_issues(manifest) + pointer_issues(pointer, manifest)
    if not issues and sha256_bytes(manifest_bytes) != pointer["manifest_sha256"]:
        issues.append("the manifest's bytes do not match the pointer's manifest_sha256")
    if issues:
        raise ReleaseCheckError(issues)
    return pointer, manifest


def verify_release_payload(pointer_bytes: bytes, manifest_bytes: bytes, artifact_path: Path) -> tuple[dict[str, Any], dict[str, Any] | None]:
    """Verify one downloaded release through its pointer, manifest, and ZIP.

    The caller owns transport and URL origin checks. Local and Launcher reads
    use this same content gate.
    """
    _, manifest = verify_release_metadata(pointer_bytes, manifest_bytes)
    more, program = _artifact_issues(artifact_path, manifest)
    if more:
        raise ReleaseCheckError(more)
    return manifest, program


def read_release(package_root: Path, channel: str = "stable") -> Release:
    """The channel's current release, checked end to end; raises ReleaseCheckError."""
    channel_dir = Path(package_root) / token(channel, "channel")
    issues: list[str] = []
    pointer, _ = _read_json(channel_dir / POINTER_FILE, "pointer", issues)
    if issues:
        raise ReleaseCheckError(issues)
    issues += pointer_issues(pointer)
    if issues:
        raise ReleaseCheckError(issues)
    manifest_path = channel_dir / pointer["manifest"]
    manifest, manifest_bytes = _read_json(manifest_path, "manifest", issues)
    if issues:
        raise ReleaseCheckError(issues)
    if sha256_bytes(manifest_bytes) != pointer["manifest_sha256"]:
        issues.append("the manifest's bytes do not match the pointer's manifest_sha256")
    issues += manifest_issues(manifest) + pointer_issues(pointer, manifest)
    if issues:
        raise ReleaseCheckError(issues)
    artifact_path = manifest_path.parent / manifest["artifact"]["filename"]
    more, program = _artifact_issues(artifact_path, manifest)
    if more:
        raise ReleaseCheckError(more)
    return Release(manifest["package_id"], manifest["profile"], manifest["channel"], manifest["version"],
                   channel_dir / POINTER_FILE, manifest_path, artifact_path, manifest, program)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("package_root", type=Path)
    parser.add_argument("--channel", default="stable")
    args = parser.parse_args()
    try:
        release = read_release(args.package_root, args.channel)
    except ReleaseCheckError as exc:
        print(json.dumps({"status": "FAIL", "issues": exc.issues}, indent=2))
        return 1
    print(json.dumps({"status": "PASS", "package_id": release.package_id, "profile": release.profile,
                      "version": release.version, "files": len(release.manifest["files"])}, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
