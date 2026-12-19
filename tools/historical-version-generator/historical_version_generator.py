"""Offline historical geometry generator. Python standard library only.

Usage: python historical_version_generator.py manifest.json output.zip
       --edition detail --object-root PATH [--check] [--force]
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import tempfile
import zipfile
from pathlib import Path, PurePosixPath

SHA256 = re.compile(r"^[0-9a-f]{64}$")
GENERATED = {"geometry.json", "README.md", "LICENSES.txt", "QUALITY_NOTES.json"}


def is_generated_archive_member(path: str) -> bool:
    """Match metadata members written by the converter before source files."""
    return (
        path in GENERATED
        or path == "CHANGELOG.md"
        or (path.startswith("releases/") and path.endswith("/manifest.json"))
    )


def object_store_relative(release_unit: dict) -> str:
    """Return the country/domain/bridge-owned SHA-256 object-store path.

    The returned path is relative to the data root and includes the ``sha256``
    directory.  Keep this helper dependency-free: builders and the standalone
    export use it as the canonical owner-scoping contract.
    """
    if not isinstance(release_unit, dict):
        raise ValueError("release_unit must be an object")
    kind = str(release_unit.get("kind") or "").strip()
    raw_id = str(release_unit.get("id") or "").strip()
    unit_id = raw_id.upper()
    if kind == "country":
        if not re.fullmatch(r"[A-Z]{3}", unit_id):
            raise ValueError("Country release unit id must be a three-letter ISO code")
        owner = f"countries/{unit_id}"
    elif kind == "global_domain":
        if unit_id not in {"GLOBAL", "MARINE"}:
            raise ValueError("Global domain release unit id must be GLOBAL or MARINE")
        owner = unit_id.lower()
    elif kind == "external_reference_bridge":
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]*", raw_id):
            raise ValueError("Bridge release unit id is unsafe")
        # Bridge owner folders use their canonical lowercase safe id (for
        # example, the retained GERS owner is ``geometry/bridges/gers``).
        owner = f"bridges/{raw_id.lower()}"
    else:
        raise ValueError(f"Unsupported release unit kind: {kind or '<missing>'}")
    return f"geometry/{owner}/_objects/sha256"


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for chunk in iter(lambda: source.read(4 * 1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def safe_path(value: str) -> str:
    value = str(value).replace("\\", "/")
    parsed = PurePosixPath(value)
    if not value or parsed.is_absolute() or ".." in parsed.parts or ":" in value or "\x00" in value or str(parsed) == ".":
        raise ValueError(f"Unsafe archive path: {value!r}")
    return str(parsed)


def select_download_edition(manifest: dict, edition_name: str) -> dict:
    if manifest.get("schema_version") != "2.0.0" or manifest.get("manifest_kind") != "geometry_release_unit":
        raise ValueError("Expected a unified geometry release manifest")
    unit = manifest.get("release_unit") or {}
    kind = unit.get("kind")
    unit_id = str(unit.get("id") or "")
    if kind == "country":
        if not re.fullmatch(r"[A-Z]{3}", unit_id):
            raise ValueError("Country release unit id must be a three-letter ISO code")
    elif kind == "global_domain":
        if unit_id not in {"GLOBAL", "MARINE"}:
            raise ValueError("Global domain release unit id must be GLOBAL or MARINE")
    else:
        raise ValueError("Expected a country or global-domain release unit")
    if manifest.get("immutability") != "locked":
        raise ValueError("Release manifest must be locked")
    if not re.fullmatch(r"\d+\.\d+\.\d+(?:-[A-Za-z0-9.-]+)?", str(manifest.get("version") or "")):
        raise ValueError("Release version must be SemVer")
    status = manifest.get("provenance_status")
    if status not in {"strict_hash_pinned", "reconstructed_baseline"}:
        raise ValueError("Release provenance is invalid")
    if status == "reconstructed_baseline" and (manifest.get("reconstruction") or {}).get("original_artifact_identity_claimed") is not False:
        raise ValueError("Reconstructed baseline cannot claim original artifact identity")
    if edition_name not in {"lite", "display_download", "detail"}:
        raise ValueError("Select lite, display_download, or detail")
    inventory = {}
    for item in manifest.get("objects") or []:
        digest, size = item.get("sha256"), item.get("size_bytes")
        if not SHA256.fullmatch(str(digest or "")) or not isinstance(size, int) or isinstance(size, bool) or size < 0:
            raise ValueError("Invalid content object hash or size")
        if digest in inventory:
            raise ValueError(f"Duplicate content object: {digest}")
        inventory[digest] = size
    edition = (manifest.get("editions") or {}).get(edition_name) or {}
    if edition.get("delivery") != "download":
        raise ValueError("Selected edition is not downloadable")
    files, paths = [], set()
    for item in edition.get("files") or []:
        path, digest = safe_path(item["path"]), item["object_sha256"]
        if path.casefold() in paths:
            raise ValueError(f"Duplicate archive path: {path}")
        paths.add(path.casefold())
        if digest not in inventory:
            raise ValueError(f"Edition references unknown content object: {digest}")
        files.append({"path": path, "sha256": digest, "size_bytes": inventory[digest]})
    if not files:
        raise ValueError("Selected edition has an empty file closure")
    artifact = dict(edition.get("artifact") or {})
    if artifact.get("sha256"):
        if not SHA256.fullmatch(str(artifact["sha256"])):
            raise ValueError("Invalid archive SHA-256")
    elif status != "reconstructed_baseline":
        raise ValueError("Strict release edition must pin its archive SHA-256")
    elif artifact.get("recipe_version") != "reconstructed_baseline_projection_v1":
        raise ValueError("Unknown reconstructed baseline archive recipe")
    if "sha256" not in artifact:
        artifact["sha256"] = None
    return {"package_id": f"{unit['id'].lower()}-{edition_name}", "version": manifest["version"],
            "release_unit": dict(unit),
            "package_profile": "geometry", "provenance_status": status, "artifact": artifact, "files": files}


def object_path(root: Path, digest: str) -> Path:
    if not SHA256.fullmatch(digest):
        raise ValueError(f"Invalid SHA-256: {digest}")
    # Canonical full-digest keys, plus the retained pre-cutover local layout.
    for candidate in (root / digest[:2] / digest, root / digest[:2] / digest[2:]):
        if candidate.is_file():
            if not candidate.resolve().is_relative_to(root.resolve()):
                raise ValueError("Content object escapes object root")
            return candidate
    raise FileNotFoundError(f"Missing content object: {digest}")


def verify_objects(manifest: dict, root: Path) -> dict[str, Path]:
    sources = {}
    for item in manifest["files"]:
        digest = item["sha256"]
        source = object_path(root, digest)
        if source.stat().st_size != item["size_bytes"]:
            raise ValueError(f"Content object byte count mismatch for {item['path']}")
        if digest not in sources and sha256_file(source) != digest:
            raise ValueError(f"Content object SHA-256 mismatch for {item['path']}")
        sources[digest] = source
    return sources


def reconstruct_archive(manifest: dict, object_root: Path, output: Path, *,
                        allow_unpinned_archive: bool = False, force: bool = False) -> str:
    expected = str((manifest.get("artifact") or {}).get("sha256") or "")
    if not expected and not allow_unpinned_archive:
        raise ValueError("Archive identity is absent")
    paths = [safe_path(item["path"]) for item in manifest["files"]]
    if len(set(path.casefold() for path in paths)) != len(paths):
        raise ValueError("Duplicate archive paths")
    output = output.resolve()
    if output.is_relative_to(object_root.resolve()):
        raise ValueError("Output cannot be inside the content object store")
    sources = verify_objects(manifest, object_root)
    if output in {source.resolve() for source in sources.values()}:
        raise ValueError("Output cannot replace a content object")
    output.parent.mkdir(parents=True, exist_ok=True)
    descriptor, name = tempfile.mkstemp(prefix=f".{output.name}.", suffix=".building", dir=output.parent)
    os.close(descriptor)
    temporary = Path(name)
    def write_archive(*, legacy=False):
        # The 1.0.3 download sorted all payloads and streamed changelog and
        # release metadata. Only retry this layout for a strict archive pin.
        def generated(path):
            return path in GENERATED if legacy else is_generated_archive_member(path)

        def order(item):
            path = item["path"]
            return (not generated(path), path if legacy or generated(path) else "")

        with zipfile.ZipFile(temporary, "w", allowZip64=True) as archive:
            for item in sorted(manifest["files"], key=order):
                path = safe_path(item["path"])
                info = zipfile.ZipInfo(path, (1980, 1, 1, 0, 0, 0))
                info.compress_type = zipfile.ZIP_STORED if path.lower().endswith(".parquet") else zipfile.ZIP_DEFLATED
                info.external_attr = 0o644 << 16
                source = sources[item["sha256"]]
                if generated(path):
                    payload = source.read_bytes()
                    if len(payload) != item["size_bytes"] or hashlib.sha256(payload).hexdigest() != item["sha256"]:
                        raise ValueError(f"Content object changed during reconstruction: {path}")
                    archive.writestr(info, payload)
                else:
                    digest, size = hashlib.sha256(), 0
                    with source.open("rb") as handle, archive.open(info, "w", force_zip64=True) as target:
                        for chunk in iter(lambda: handle.read(4 * 1024 * 1024), b""):
                            digest.update(chunk)
                            size += len(chunk)
                            target.write(chunk)
                    if size != item["size_bytes"] or digest.hexdigest() != item["sha256"]:
                        raise ValueError(f"Content object changed during reconstruction: {path}")
        return sha256_file(temporary)

    try:
        actual = write_archive()
        if expected and actual != expected:
            actual = write_archive(legacy=True)
        if expected and actual != expected:
            raise ValueError(f"Deterministic reconstruction differs from original archive: expected={expected} actual={actual}")
        artifact_size = (manifest.get("artifact") or {}).get("size_bytes")
        if artifact_size is not None and temporary.stat().st_size != artifact_size:
            raise ValueError("Reconstructed archive byte count mismatch")
        if output.exists():
            if sha256_file(output) == actual:
                return actual
            if not force:
                raise FileExistsError("Conflicting output exists; use --force to replace it")
        temporary.replace(output)
        return actual
    finally:
        temporary.unlink(missing_ok=True)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("manifest", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--edition", required=True, choices=("lite", "display_download", "detail"))
    parser.add_argument("--data-root", type=Path, default=Path(__file__).resolve().parents[3] / "county-map-data")
    parser.add_argument("--object-root", type=Path)
    parser.add_argument("--manifest-sha256")
    parser.add_argument("--check", action="store_true", help="Verify every selected object without creating output")
    parser.add_argument("--force", action="store_true")
    args = parser.parse_args(argv)
    payload = args.manifest.read_bytes()
    if args.manifest_sha256 and hashlib.sha256(payload).hexdigest() != args.manifest_sha256.lower():
        raise ValueError("Release manifest hash mismatch")
    selected = select_download_edition(json.loads(payload), args.edition)
    root = args.object_root or args.data_root / object_store_relative(selected["release_unit"])
    existed = args.output.exists()
    previous = sha256_file(args.output) if existed else None
    if args.output.resolve() == args.manifest.resolve():
        raise ValueError("Output cannot replace the release manifest")
    if args.check:
        verify_objects(selected, root)
        result = {"status": "PASS", "mode": "checked", "files": len(selected["files"])}
    else:
        digest = reconstruct_archive(selected, root, args.output,
                                     allow_unpinned_archive=selected["provenance_status"] == "reconstructed_baseline",
                                     force=args.force)
        result = {"status": "PASS", "mode": "reused" if previous == digest else "reconstructed",
                  "files": len(selected["files"]), "sha256": digest, "output": str(args.output.resolve())}
    print(json.dumps(result, indent=2))
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (ValueError, OSError, zipfile.BadZipFile) as exc:
        import sys
        print(f"ERROR: {exc}", file=sys.stderr)
        raise SystemExit(2)
