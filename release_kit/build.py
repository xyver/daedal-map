"""Turn a folder into a release: a deterministic ZIP, its manifest, and the pointer.

The same input always gives the same ZIP bytes (sorted names, fixed
timestamps, fixed file modes), so a rebuild can be checked against a
published release by hash. A version folder is written once: building the
same version again with different content fails instead of replacing it.
A program needs ``CHANGELOG.md`` with an entry for the version; any
release that carries one gets that entry as its manifest ``notes``.

    python -m release_kit.build <folder> <package root> --package-id ID \
        --profile program --version 1.0.0
"""

from __future__ import annotations

import argparse
import io
import json
import zipfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from import_kit.atomic_io import write_bytes_atomic
from import_kit.hashing import sha256_bytes
from release_kit.format import (
    MANIFEST_FILE, POINTER_FILE, ReleaseFormatError, build_manifest, build_pointer, token,
)
from release_kit.notes import CHANGELOG_FILE, notes_for
from release_kit.program import PROGRAM_FILE, program_issues

FIXED_TIMESTAMP = (1980, 1, 1, 0, 0, 0)
SKIPPED_PARTS = frozenset({"__pycache__", ".git", ".pytest_cache", ".mypy_cache"})
SKIPPED_SUFFIXES = (".pyc", ".pyo")


def collect(folder: Path) -> dict[str, bytes]:
    """Every file under ``folder`` by its relative POSIX path, less caches."""
    folder = Path(folder)
    if not folder.is_dir():
        raise ReleaseFormatError(f"not a folder: {folder}")
    files = {}
    for path in sorted(folder.rglob("*")):
        relative = path.relative_to(folder)
        if path.is_file() and not SKIPPED_PARTS & set(relative.parts) and not path.name.endswith(SKIPPED_SUFFIXES):
            files[relative.as_posix()] = path.read_bytes()
    return files


def deterministic_zip(files: dict[str, bytes]) -> bytes:
    output = io.BytesIO()
    with zipfile.ZipFile(output, "w", zipfile.ZIP_DEFLATED, compresslevel=9) as archive:
        for name in sorted(files):
            info = zipfile.ZipInfo(name, FIXED_TIMESTAMP)
            info.compress_type = zipfile.ZIP_DEFLATED
            info.external_attr = 0o100644 << 16
            archive.writestr(info, files[name], compresslevel=9)
    return output.getvalue()


def canonical_json(value: Any) -> bytes:
    return (json.dumps(value, indent=2, sort_keys=True, ensure_ascii=True) + "\n").encode("ascii")


def _now() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def write_release(content: dict[str, bytes] | Path, package_root: Path, *, package_id: str, profile: str,
                  version: str, channel: str = "stable", published_at: str | None = None,
                  source: dict[str, Any] | None = None, extra: dict[str, Any] | None = None,
                  set_current: bool = True, artifact_filename: str | None = None,
                  download_url: str | None = None) -> dict[str, Path]:
    """Write the artifact and manifest for one version, then point the channel at it."""
    files = collect(content) if isinstance(content, Path) else dict(content)
    package_id, version, channel = token(package_id, "package_id"), token(version, "version"), token(channel, "channel")
    if profile == "program":
        if PROGRAM_FILE not in files:
            raise ReleaseFormatError(f"a program release needs {PROGRAM_FILE} at its root")
        program = json.loads(files[PROGRAM_FILE])
        issues = program_issues(program, files)
        if program.get("product") != package_id:
            issues.append(f"program.json product {program.get('product')!r} is not {package_id!r}")
        if program.get("version") != version:
            issues.append(f"program.json version {program.get('version')!r} is not {version!r}")
        if issues:
            raise ReleaseFormatError("program.json: " + "; ".join(issues))
        if CHANGELOG_FILE not in files:
            raise ReleaseFormatError(f"a program release needs {CHANGELOG_FILE} with an entry for {version}")
    notes = notes_for(files[CHANGELOG_FILE].decode("utf-8"), version) if CHANGELOG_FILE in files else None
    artifact_bytes = deterministic_zip(files)
    artifact_name = token(artifact_filename or f"{package_id}-{version}.zip", "artifact filename")
    manifest = build_manifest(
        package_id=package_id, profile=profile, version=version, channel=channel,
        published_at=published_at or _now(),
        artifact={"filename": artifact_name, "size_bytes": len(artifact_bytes), "sha256": sha256_bytes(artifact_bytes)},
        files=[{"path": name, "size_bytes": len(data), "sha256": sha256_bytes(data)} for name, data in files.items()],
        source=source, notes=notes, extra=extra)
    # Older desktop updaters require an absolute URL in addition to the filename.
    if download_url is not None:
        if not download_url.endswith("/" + artifact_name):
            raise ReleaseFormatError("download URL must end with the artifact filename")
        manifest["artifact"]["download_url"] = download_url
    version_dir = Path(package_root) / channel / version
    manifest_path, artifact_path = version_dir / MANIFEST_FILE, version_dir / artifact_name
    if manifest_path.exists():
        existing = json.loads(manifest_path.read_bytes())
        if existing.get("artifact", {}).get("sha256") != manifest["artifact"]["sha256"]:
            raise ReleaseFormatError(f"{package_id} {version} is already released with different content")
        if existing.get("artifact") != manifest["artifact"]:
            raise ReleaseFormatError(f"{package_id} {version} already has different artifact metadata")
        manifest_bytes = manifest_path.read_bytes()
    else:
        write_bytes_atomic(artifact_path, artifact_bytes)
        manifest_bytes = canonical_json(manifest)
        write_bytes_atomic(manifest_path, manifest_bytes)
    paths = {"artifact": artifact_path, "manifest": manifest_path}
    if set_current:
        pointer = build_pointer(package_id=package_id, profile=profile, channel=channel, version=version,
                                manifest_sha256=sha256_bytes(manifest_bytes), updated_at=_now())
        paths["pointer"] = Path(package_root) / channel / POINTER_FILE
        write_bytes_atomic(paths["pointer"], canonical_json(pointer))
    return paths


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("folder", type=Path)
    parser.add_argument("package_root", type=Path)
    parser.add_argument("--package-id", required=True)
    parser.add_argument("--profile", required=True, choices=["data", "geometry", "program"])
    parser.add_argument("--version", required=True)
    parser.add_argument("--channel", default="stable")
    parser.add_argument("--no-current", action="store_true", help="write the version without moving the pointer")
    args = parser.parse_args()
    paths = write_release(args.folder, args.package_root, package_id=args.package_id, profile=args.profile,
                          version=args.version, channel=args.channel, set_current=not args.no_current)
    print(json.dumps({key: str(value) for key, value in paths.items()}, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
