"""The release format every DaedalMap download uses: programs, data, geometry.

A package root holds one folder per channel:

    <package root>/<channel>/current.json              the pointer
    <package root>/<channel>/<version>/manifest.json   immutable manifest
    <package root>/<channel>/<version>/<artifact>.zip  the download

The pointer names the current version and pins its manifest by sha256. The
manifest records the artifact's filename, size, and sha256, the path, size,
and sha256 of every file inside it, the release's patch notes, and
optionally the repository and commit it was built from. Paths in both are
relative, so a
release tree can be served from any base URL.
"""

from __future__ import annotations

import re
from pathlib import PurePosixPath
from typing import Any, Iterable

from import_kit.hashing import is_sha256

SCHEMA_VERSION = "1.0.0"
MANIFEST_TYPE = "release_manifest"
POINTER_TYPE = "release_pointer"
PROFILES = frozenset({"data", "geometry", "program"})
POINTER_FILE = "current.json"
MANIFEST_FILE = "manifest.json"
_TOKEN = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]*")


class ReleaseFormatError(ValueError):
    """A manifest, pointer, or inventory breaks the release format."""


def token(value: Any, label: str) -> str:
    """A package ID, channel, version, or filename: one safe path component."""
    text = str(value or "").strip()
    if not _TOKEN.fullmatch(text) or text in {".", ".."}:
        raise ReleaseFormatError(f"invalid {label}: {text!r}")
    return text


def profile_of(value: Any) -> str:
    profile = str(value or "").strip().lower()
    if profile not in PROFILES:
        raise ReleaseFormatError(f"unsupported profile: {profile!r}")
    return profile


def manifest_relative_path(version: str) -> str:
    """The manifest's path relative to the channel folder."""
    return f"{token(version, 'version')}/{MANIFEST_FILE}"


def normalize_inventory(files: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
    """Every file inside the artifact as path, size_bytes, sha256, sorted by path."""
    normalized: dict[str, dict[str, Any]] = {}
    folded: set[str] = set()
    for item in files:
        if not isinstance(item, dict):
            raise ReleaseFormatError("inventory entries must be objects")
        path = str(item.get("path") or "").strip().replace("\\", "/")
        parts = PurePosixPath(path)
        if not path or parts.is_absolute() or ".." in parts.parts or path.endswith("/"):
            raise ReleaseFormatError(f"inventory path must be a relative file path: {path!r}")
        if path in normalized:
            raise ReleaseFormatError(f"inventory lists {path} twice")
        if path.casefold() in folded:
            raise ReleaseFormatError(f"inventory has a case-insensitive path collision: {path}")
        folded.add(path.casefold())
        sha256 = str(item.get("sha256") or "").lower()
        size = item.get("size_bytes")
        if not is_sha256(sha256):
            raise ReleaseFormatError(f"inventory {path}: sha256 must be 64 lowercase hex characters")
        if not isinstance(size, int) or isinstance(size, bool) or size < 0:
            raise ReleaseFormatError(f"inventory {path}: size_bytes must be a non-negative integer")
        normalized[path] = {"path": path, "size_bytes": size, "sha256": sha256}
    if not normalized:
        raise ReleaseFormatError("a release needs at least one file")
    return [normalized[path] for path in sorted(normalized)]


def _artifact(artifact: dict[str, Any]) -> dict[str, Any]:
    filename = token(artifact.get("filename"), "artifact filename")
    if not filename.endswith(".zip"):
        raise ReleaseFormatError(f"artifact must be a ZIP: {filename}")
    sha256 = str(artifact.get("sha256") or "").lower()
    size = artifact.get("size_bytes")
    if not is_sha256(sha256):
        raise ReleaseFormatError("artifact sha256 must be 64 lowercase hex characters")
    if not isinstance(size, int) or isinstance(size, bool) or size < 0:
        raise ReleaseFormatError("artifact size_bytes must be a non-negative integer")
    return {"filename": filename, "size_bytes": size, "sha256": sha256}


def _source(source: dict[str, Any]) -> dict[str, Any]:
    """Where the release was built from: repository, commit, and a clean tree."""
    repository = str(source.get("repository") or "").strip()
    commit = str(source.get("commit") or "").strip().lower()
    if not repository:
        raise ReleaseFormatError("source repository is required")
    if not re.fullmatch(r"[0-9a-f]{40}", commit):
        raise ReleaseFormatError("source commit must be a full 40-character commit hash")
    if not isinstance(source.get("clean"), bool):
        raise ReleaseFormatError("source clean must be true or false")
    return {"repository": repository, "commit": commit, "clean": source["clean"]}


def _merge(payload: dict[str, Any], extra: dict[str, Any] | None) -> dict[str, Any]:
    for key, value in (extra or {}).items():
        if key in payload:
            raise ReleaseFormatError(f"extra field would replace a format field: {key}")
        payload[key] = value
    return payload


def build_manifest(*, package_id: str, profile: str, version: str, channel: str, published_at: str,
                   artifact: dict[str, Any], files: Iterable[dict[str, Any]],
                   source: dict[str, Any] | None = None, notes: dict[str, Any] | None = None,
                   extra: dict[str, Any] | None = None) -> dict[str, Any]:
    from release_kit.notes import notes_issues

    if not str(published_at or "").strip():
        raise ReleaseFormatError("published_at is required")
    payload = {
        "schema_version": SCHEMA_VERSION,
        "artifact_type": MANIFEST_TYPE,
        "package_id": token(package_id, "package_id"),
        "profile": profile_of(profile),
        "version": token(version, "version"),
        "channel": token(channel, "channel"),
        "published_at": str(published_at).strip(),
        "artifact": _artifact(artifact),
        "files": normalize_inventory(files),
    }
    if source is not None:
        payload["source"] = _source(source)
    if notes is not None:
        issues = notes_issues(notes)
        if issues:
            raise ReleaseFormatError("; ".join(issues))
        payload["notes"] = notes
    return _merge(payload, extra)


def build_pointer(*, package_id: str, profile: str, channel: str, version: str, manifest_sha256: str,
                  updated_at: str, extra: dict[str, Any] | None = None) -> dict[str, Any]:
    if not is_sha256(str(manifest_sha256 or "").lower()):
        raise ReleaseFormatError("manifest_sha256 must be 64 lowercase hex characters")
    if not str(updated_at or "").strip():
        raise ReleaseFormatError("updated_at is required")
    return _merge({
        "schema_version": SCHEMA_VERSION,
        "artifact_type": POINTER_TYPE,
        "package_id": token(package_id, "package_id"),
        "profile": profile_of(profile),
        "channel": token(channel, "channel"),
        "current_version": token(version, "version"),
        "manifest": manifest_relative_path(version),
        "manifest_sha256": str(manifest_sha256).lower(),
        "updated_at": str(updated_at).strip(),
    }, extra)


def manifest_issues(manifest: Any) -> list[str]:
    """Every way a manifest breaks the format, without reading the artifact."""
    if not isinstance(manifest, dict):
        return ["manifest is not a JSON object"]
    issues = []
    if manifest.get("schema_version") != SCHEMA_VERSION:
        issues.append(f"manifest schema_version must be {SCHEMA_VERSION}")
    if manifest.get("artifact_type") != MANIFEST_TYPE:
        issues.append(f"manifest artifact_type must be {MANIFEST_TYPE}")
    try:
        build_manifest(**{key: manifest.get(key) for key in (
            "package_id", "profile", "version", "channel", "published_at", "artifact", "source", "notes")},
            files=manifest.get("files") or [])
    except (ReleaseFormatError, AttributeError, TypeError) as exc:
        issues.append(str(exc))
    return issues


def pointer_issues(pointer: Any, manifest: dict[str, Any] | None = None) -> list[str]:
    """Every way a pointer breaks the format, and disagrees with its manifest."""
    if not isinstance(pointer, dict):
        return ["pointer is not a JSON object"]
    issues = []
    if pointer.get("schema_version") != SCHEMA_VERSION:
        issues.append(f"pointer schema_version must be {SCHEMA_VERSION}")
    if pointer.get("artifact_type") != POINTER_TYPE:
        issues.append(f"pointer artifact_type must be {POINTER_TYPE}")
    try:
        expected = build_pointer(package_id=pointer.get("package_id"), profile=pointer.get("profile"),
                                 channel=pointer.get("channel"), version=pointer.get("current_version"),
                                 manifest_sha256=pointer.get("manifest_sha256"), updated_at=pointer.get("updated_at"))
        if pointer.get("manifest") != expected["manifest"]:
            issues.append(f"pointer manifest must be {expected['manifest']}")
    except ReleaseFormatError as exc:
        issues.append(str(exc))
    if isinstance(manifest, dict):
        for field, pointer_field in (("package_id", "package_id"), ("profile", "profile"),
                                     ("channel", "channel"), ("version", "current_version")):
            if manifest.get(field) != pointer.get(pointer_field):
                issues.append(f"pointer {pointer_field} does not match the manifest {field}")
    return issues
