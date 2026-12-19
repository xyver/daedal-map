"""Project downloadable Full releases from the public data catalog and current controls."""
from concurrent.futures import ThreadPoolExecutor
from functools import lru_cache
import re


def project(catalog, read_control):
    from mapmover.data_loading import _apply_download_control

    def select(pack):
        key = pack.get("pack_id", "")
        if not re.fullmatch(r"[a-z0-9_-]+", key) or not pack.get("build_id"):
            return None
        if (pack.get("material_policy", {}).get("surface_access") or {}).get("download") is not True:
            return None
        control = read_control(f"packs/{key}/download.json") or {}
        row = dict(pack)
        _apply_download_control(row, control)
        if not row.get("download_available"):
            return None
        release = control["direct_release"]
        if row["download"]["bundle_count"] != len(release["bundles"]):
            return None
        files = [{k: f[k] for k in ("archive_path", "bytes", "sha256")} for f in release["files"]]
        bundles = [{"id": b["id"], "members": [
            {k: m[k] for k in ("name", "archive_path", "crc32")} for m in b["members"]
        ]} for b in release["bundles"]]
        if {m["archive_path"] for b in bundles for m in b["members"]} != {f["archive_path"] for f in files}:
            return None
        sources = [s for s in catalog["sources"] if s.get("pack_id") == key]
        if not sources:
            return None
        return dict(pack_id=key, pack_name=row.get("pack_name") or key, version=release["version"],
                    build_id=release["build_id"], pack=row, sources=sources, files=files, bundles=bundles)

    with ThreadPoolExecutor(max_workers=5) as pool:
        releases = [r for r in pool.map(select, catalog["packs"]) if r]
    return {"schema_version": 1, "releases": releases}


@lru_cache(maxsize=1)
def current(epoch):
    from mapmover.data_loading import load_download_catalog, _load_json_from_runtime_or_s3
    return project(load_download_catalog(), _load_json_from_runtime_or_s3)
