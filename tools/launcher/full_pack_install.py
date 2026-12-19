"""Install a complete set of catalog-pinned Full bundles into the shared library."""

from __future__ import annotations

import base64
import hashlib
from pathlib import Path, PureWindowsPath
import re
import stat
import tempfile
from urllib.parse import quote
import zipfile

from local_data_store import TOKEN, _activate_pack, _check_store, _json, _relative, _write_json
from release_kit.archive_members import validated_zip_files


def _safe_path(name: str) -> Path:
    path = _relative(name)
    if not path.parts or any(part.rstrip(". ") != part or PureWindowsPath(part).is_reserved()
                             or re.search(r'[\x00-\x1f<>:"|?*]', part) for part in path.parts):
        raise ValueError(f"Unsafe Full pack member: {name}")
    return path


def _inventory(release: dict) -> dict:
    files = {}
    folded = set()
    for row in release["files"]:
        name = row["archive_path"]
        path = _safe_path(name)
        if (path.parts[0] != "data" or len(path.parts) < 2 or path.parts[1] == "evidence"
                or name.casefold() in folded or type(row["bytes"]) is not int or row["bytes"] < 0
                or not re.fullmatch(r"[0-9a-f]{64}", row["sha256"])):
            raise ValueError(f"Invalid Full inventory entry: {name}")
        files[name] = row
        folded.add(name.casefold())
    if not files:
        raise ValueError("Full release has no downloadable members")
    return files


def _members(bundle, files):
    # Split downloads can flatten member names. The catalog determines the
    # destination and hash, never the archive's local headers.
    members = {}
    for item in bundle["members"]:
        name = item["name"]
        _safe_path(name)
        key = item["archive_path"]
        if name in members or key not in files:
            raise ValueError("Unknown or duplicate Full bundle member")
        members[name] = files[key]
    for item in bundle.get("companions") or []:
        name = item["name"]
        if name in members or name not in {"metadata.json", "reference.json"}:
            raise ValueError("Unexpected bundle companion")
        # Per-component download notes are not source metadata.
        body = base64.b64decode(item["base64"], validate=True)
        if hashlib.sha256(body).hexdigest() != item["sha256"]:
            raise ValueError("Invalid bundle companion hash")
        members[name] = {"bytes": len(body), "sha256": item["sha256"]}
    if not members:
        raise ValueError("Empty Full bundle")
    return members


def _verify_zip(path, members, root, written):
    with zipfile.ZipFile(path) as archive:
        if validated_zip_files(archive, root or Path(path).parent) != set(members):
            raise ValueError("Full ZIP differs from its catalog inventory")
        for info in archive.infolist():
            if info.is_dir():
                continue
            row = members.get(info.filename)
            if (row is None or stat.S_IFMT(info.external_attr >> 16) not in (0, stat.S_IFREG)
                    or info.file_size != row["bytes"] or info.flag_bits & 1):
                raise ValueError(f"Invalid Full ZIP member: {info.filename}")
            key = row.get("archive_path")
            output = None
            if key and key not in written and root is not None:
                target = root / _safe_path(key)
                target.parent.mkdir(parents=True, exist_ok=True)
                output = target.open("xb")
            sha = hashlib.sha256()
            try:
                with archive.open(info) as source:
                    for chunk in iter(lambda: source.read(1024 * 1024), b""):
                        sha.update(chunk)
                        if output:
                            output.write(chunk)
            finally:
                if output:
                    output.close()
            if sha.hexdigest() != row["sha256"]:
                raise ValueError(f"Full ZIP member SHA-256 mismatch: {info.filename}")
            if key:
                written.add(key)


def matches_full_zip(archive_path: Path, release: dict) -> bool:
    """Identify a complete imported ZIP, including every published byte hash."""
    try:
        files = _inventory(release)
        if len(release["bundles"]) != 1:
            return False
        written = set()
        _verify_zip(archive_path, _members(release["bundles"][0], files), None, written)
        return written == set(files)
    except (ValueError, KeyError, TypeError, OSError, zipfile.BadZipFile, RuntimeError):
        return False


def _fragment(data, base, release, pack_id):
    pack = dict(release["pack"])
    sources = []
    seen = set()
    # Some downloadable sources have no hosted query surface. Their verified
    # metadata still belongs to the installed pack.
    by_id = {s["source_id"]: s for s in release["sources"]}
    if len(by_id) != len(release["sources"]) or not set(by_id).issubset(pack["source_ids"]):
        raise ValueError("Unexpected source in the install catalog")
    for source_id in pack["source_ids"]:
        item = by_id.get(source_id, {"source_id": source_id, "pack_id": pack_id})
        sid = item["source_id"]
        if (not TOKEN.fullmatch(sid) or sid.casefold() in seen or item["pack_id"] != pack_id):
            raise ValueError(f"Invalid Full source identity: {sid}")
        seen.add(sid.casefold())
        directory = base / "data/sources" / _safe_path(sid)
        metadata = _json(directory / "metadata.json")
        if metadata.get("source_id") != sid or metadata.get("pack_id", pack_id) != pack_id:
            raise ValueError(f"Full source metadata mismatch: {sid}")
        source = {**metadata, **item, "path": directory.relative_to(data).as_posix()}
        primary = source.get("runtime_primary_file")
        if primary and not (directory / _safe_path(primary)).is_file():
            raise ValueError(f"Missing Full source data file: {sid}/{primary}")
        if not primary and not any(directory.rglob("*.parquet")):
            raise ValueError(f"Missing Full source data: {sid}")
        sources.append(source)
    ids = sorted(row["source_id"] for row in sources)
    if not ids or ids != sorted(pack["source_ids"]) or pack.get("source_count", len(ids)) != len(ids):
        raise ValueError("Full source inventory differs from catalog")
    fragment = {"packs": [pack], "sources": sources, "total_sources": len(ids), "total_packs": 1}
    _write_json(data / "catalog.json", fragment)
    _write_json(data / "index.json", {"pack_id": pack_id, "source_ids": ids})
    _write_json(data / "package_manifest.json", {"pack_id": pack_id, "pack_version": release["version"],
                "build_id": release["build_id"], "source_ids": ids, "files": release["files"]})
    return fragment


def install_full_pack(storage_root: Path, *, pack_id: str, release: dict, download=None,
                      archive_path: Path | None = None, log=lambda _: None, on_download_complete=None) -> dict:
    """Stage each approved Full file once, then activate the verified catalog."""
    version, build, pack = release["version"], release["build_id"], release["pack"]
    if (not TOKEN.fullmatch(pack_id) or not re.fullmatch(r"\d+(?:\.\d+)+", version)
            or not re.fullmatch(r"[a-f0-9]{16}", build) or pack.get("pack_id") != pack_id
            or pack.get("pack_version") != version or pack.get("build_id") != build):
        raise ValueError("Full pack identity differs from its catalog record")
    _safe_path(pack_id)
    files = _inventory(release)
    bundles = release.get("bundles") or []
    if archive_path is not None and len(bundles) != 1:
        raise ValueError("This pack has multiple parts. Install it from the catalog to retrieve every bundle.")
    storage_root = Path(storage_root)
    _check_store(storage_root)
    with tempfile.TemporaryDirectory(dir=storage_root / "cache", prefix="full-") as tmp:
        work = Path(tmp)
        prepared = work / "prepared"
        data = prepared / "data"
        base = data / "data/releases" / pack_id / version
        written = set()
        if archive_path is not None:
            _verify_zip(Path(archive_path), _members(bundles[0], files), base, written)
        else:
            prefix = f"https://downloads.daedalmap.com/downloadable/full/{pack_id}/{build}/"
            for index, (key, row) in enumerate(files.items(), 1):
                target = base / _safe_path(key)
                target.parent.mkdir(parents=True, exist_ok=True)
                log(f"Downloading {pack_id} {version} ({index}/{len(files)}) {key}")
                download(prefix + quote(key, safe="/"), target)
                if target.stat().st_size != row["bytes"]:
                    raise ValueError(f"Full file size mismatch: {key}")
                with target.open("rb") as stream:
                    if hashlib.file_digest(stream, "sha256").hexdigest() != row["sha256"]:
                        raise ValueError(f"Full file SHA-256 mismatch: {key}")
                written.add(key)
        if written != set(files):
            raise ValueError("Incomplete Full file inventory")
        if on_download_complete:
            on_download_complete()
        fragment = _fragment(data, base, release, pack_id)
        _check_store(storage_root)
        result = _activate_pack(storage_root, prepared, fragment, pack_id, version, log=log, build_id=build)
        return {**result, "build_id": build, "source_count": len(fragment["sources"])}
