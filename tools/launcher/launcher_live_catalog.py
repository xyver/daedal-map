"""Bind desktop data cards to the public Full release selected by the live catalog."""
import re

INSTALL_URL = "https://app.daedalmap.com/api/v1/catalog/install"


def releases(payload):
    if payload.get("schema_version") != 1 or not isinstance(payload.get("releases"), list):
        raise ValueError("Unsupported desktop data catalog")
    seen = set()
    for item in payload["releases"]:
        key, build, version = item["pack_id"], item["build_id"], item["version"]
        pack = item["pack"]
        if (key in seen or not re.fullmatch(r"[a-z0-9_-]+", key)
                or not re.fullmatch(r"[a-zA-Z0-9_-]+", build)
                or (key, build, version) != (pack["pack_id"], pack["build_id"], pack["pack_version"])
                or pack.get("download_available") is not True or not item["sources"]
                or any(s["pack_id"] != key for s in item["sources"])):
            raise ValueError(f"Inconsistent desktop release for {key}")
        seen.add(key)
        files = {f["archive_path"]: f["bytes"] for f in item["files"]}
        if not files or len(files) != len(item["files"]):
            raise ValueError(f"Incomplete desktop release for {key}")
        yield dict(item, transfer_bytes=sum(files.values()))
