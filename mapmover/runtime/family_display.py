"""Apply optional Display WKB only to rows already selected by the exact resolver."""
import hashlib
import json
import logging
import re

from ..queries import geometry
from . import geometry_loader as loader

log = logging.getLogger(__name__)


def apply_family_display(country, frame):
    if frame.empty or not {"loc_id", "geometry"} <= set(frame.columns):
        return frame
    release = loader.resolve_country_display_release(country)
    if not release:
        return frame
    manifest = release["manifest"]
    selection = manifest.get("runtime", {}).get("display_selection") or {}
    banks = selection.get("families") or []
    if not banks:
        return frame
    objects = {p: obj["sha256"] for obj in manifest["objects"] for p in obj["source_paths"]}
    prefix = f"geometry/countries/{release['country']}/releases/{manifest['version']}/display/"
    candidates = {}
    for row in banks:
        if row.get("representation") != "display":
            continue
        digest = row.get("sha256")
        if (not isinstance(digest, str) or not re.fullmatch("[a-f0-9]{64}", digest)
                or row.get("path") != prefix + digest + ".parquet"
                or objects.get(row["path"]) != digest or row.get("source") not in objects
                or row.get("source_sha256") != objects[row["source"]]
                or row.get("identity") not in (["loc_id", "source_release"], ["loc_id", "source_edition"])):
            return frame
        edition = row["identity"][1]
        if edition not in frame.columns:
            continue
        allowed = row.get("editions") or []
        requested = {}
        for i, (loc, value, wkb) in enumerate(zip(frame.loc_id, frame[edition], frame.geometry)):
            if str(value) not in allowed or not isinstance(wkb, (bytes, memoryview, bytearray)):
                continue
            identity = json.dumps([loc, value], default=str, ensure_ascii=False, separators=(",", ":"))
            requested.setdefault((identity, hashlib.sha256(wkb).hexdigest()), []).append(i)
        if not requested:
            continue
        try:
            matches = geometry.select_bank(
                loader.GEOMETRY_DIR.parent / row["path"],
                ["identity", "exact_geometry_hash", "display_geometry_hash", "geometry"],
                in_filters={"identity": sorted({ident for ident, _ in requested})},
            )
        except Exception:
            log.warning("Family Display unavailable for %s, retaining exact shapes", country, exc_info=True)
            continue
        for match in matches.itertuples(index=False):
            positions = requested.get((match.identity, match.exact_geometry_hash), ())
            if not positions or not isinstance(match.geometry, (bytes, bytearray, memoryview)):
                continue
            if hashlib.sha256(match.geometry).hexdigest() != match.display_geometry_hash:
                continue
            for position in positions:
                candidates[position] = None if position in candidates else bytes(match.geometry)
    if not candidates:
        return frame
    result = frame.copy()
    column = result.columns.get_loc("geometry")
    for position, value in candidates.items():
        if value is not None:
            result.iat[position, column] = value
    return result
