"""Project downloadable Full releases from the public data catalog and current controls."""
from concurrent.futures import ThreadPoolExecutor
from functools import lru_cache
import re


def project(catalog, read_control):
    def select(pack):
        key = pack.get("pack_id", "")
        if not re.fullmatch(r"[a-z0-9_-]+", key) or not pack.get("build_id"):
            return None
        policy = pack.get("material_policy") or {}
        if (policy.get("resolution_status") != "resolved" or
                (policy.get("surface_access") or {}).get("download") is not True):
            return None
        control = read_control(f"packs/{key}/download.json") or {}
        release = control.get("direct_release") or {}
        if (release.get("build_id") != pack["build_id"] or release.get("version") != pack.get("pack_version")
                or not release.get("files")):
            return None
        row = dict(pack, download_available=True, downloadable_available=True,
                   download={"available": True, "delivery": "full_files"})
        files = [{k: f[k] for k in ("archive_path", "bytes", "sha256")} for f in release["files"]]
        paths = {f["archive_path"] for f in files}
        if (len(paths) != len(files) or any(
                not path.startswith("data/") or path.startswith("data/evidence/")
                or any(part in {"", ".", ".."} for part in path.split("/")) for path in paths)
                or any(not re.fullmatch("[a-f0-9]{64}", f["sha256"]) or f["bytes"] <= 0 for f in files)):
            return None
        # Optional compatibility for manually imported single ZIPs only.
        bundles = []
        offers = release.get("bundles") or []
        if len(offers) == 1 and {m["archive_path"] for m in offers[0]["members"]} == paths:
            bundles.append({"id": offers[0]["id"], "members": [
                {k: m[k] for k in ("name", "archive_path")} for m in offers[0]["members"]
            ]})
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
