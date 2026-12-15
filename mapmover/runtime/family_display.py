"""Apply optional Display WKB only to rows already selected by the exact resolver."""
import hashlib
import json
import logging
import re

from ..queries import geometry
from . import geometry_loader as loader

log = logging.getLogger(__name__)


def _domain_display(unit):
    """Require the selected revision and the active Detail bank pins to agree."""
    try:
        profile, = [p for p in loader.load_geometry_catalog()["domain_profiles"]
                    if p["release_unit_id"] == unit]
        if profile.get("release_profile") != "selected_display":
            return None
        active = profile["active_release"]
        version, release = profile["release_version"], profile["release_id"]
        if ((version, release) != (active["release_version"], active["release_id"])
                or not re.fullmatch(r"\d+\.\d+\.\d+", version)):
            return None
        prefix = f"geometry/{unit.lower()}/releases/{version}/"
        ref = active["manifest"]
        path = ref["path"]
        if not re.fullmatch(re.escape(prefix)+r"revisions/[A-Za-z0-9_-]+/manifest\.json", path):
            return None
        local = loader.GEOMETRY_DIR.parent / path
        if local.is_file():
            body = local.read_bytes()
        elif loader.is_cloud_mode() and not loader.prefer_local_geometry_reads():
            body = loader.read_artifact_bytes(path, lane="active")
        else:
            return None
        if hashlib.sha256(body).hexdigest() != ref["sha256"]:
            return None
        manifest = json.loads(body)
        if (manifest["contract"], manifest["unit"], manifest["release_unit"]["id"],
                manifest["version"], manifest["release_version"], manifest["release_id"]) != (
                "geometry_domain_release_v2", unit, unit, version, version, release):
            return None
        selection = manifest["runtime"]["display_selection"]
        banks = selection["families"]
        exact = active["runtime_artifacts"]["family_shape_banks"]
        if (selection["contract"] != "domain_display_selection_v1"
                or set(exact) != set(profile["family_ids"]) or len(banks) != len(exact)
                or {b["family"] for b in banks} != set(exact)):
            return None
        objects = {}
        for item in manifest["objects"]:
            for name in item["source_paths"]:
                if name in objects:
                    return None
                objects[name] = item["sha256"]
        for bank in banks:
            family = bank["family"]
            source = exact[family]
            if (not re.fullmatch(r"[a-z0-9_]+", family)
                    or source["path"] != prefix + f"full/families/{family}/shapes.parquet"
                    or not re.fullmatch("[0-9a-f]{64}", source["sha256"])
                    or not isinstance(bank.get("prefixes", []), list)
                    or any(not isinstance(p, str) or not p for p in bank.get("prefixes", []))):
                return None
            if (bank["identity"] != ["loc_id"] or bank["source"] != source["path"]
                    or bank["source_sha256"] != source["sha256"]
                    or objects[source["path"]] != source["sha256"]
                    or manifest["family_shape_banks"][family]["sha256"] != source["sha256"]
                    or manifest["family_shape_banks"][family]["path"] != source["path"]
                    or bank["representation"] not in ("display", "exact")):
                return None
        return dict(manifest=manifest, prefix=prefix+"full/display/")
    except Exception:
        log.warning("Domain Display unavailable for %s, retaining Detail", unit, exc_info=True)
        return None


def apply_family_display(country, frame):
    if frame.empty or not {"loc_id", "geometry"} <= set(frame.columns):
        return frame
    domain = country in {"GLOBAL", "MARINE"}
    release = _domain_display(country) if domain else loader.resolve_country_display_release(country)
    if not release:
        return frame
    manifest = release["manifest"]
    selection = manifest.get("runtime", {}).get("display_selection") or {}
    banks = selection.get("families") or []
    if not banks:
        return frame
    objects = {p: obj["sha256"] for obj in manifest["objects"] for p in obj["source_paths"]}
    prefix = release["prefix"] if domain else f"geometry/countries/{release['country']}/releases/{manifest['version']}/display/"
    candidates = {}
    for row in banks:
        if row.get("representation") != "display":
            continue
        digest = row.get("sha256")
        if (not isinstance(digest, str) or not re.fullmatch("[a-f0-9]{64}", digest)
                or row.get("path") != prefix + digest + ".parquet"
                or objects.get(row["path"]) != digest or row.get("source") not in objects
                or row.get("source_sha256") != objects[row["source"]]
                or (not domain and row.get("identity") not in (["loc_id", "source_release"], ["loc_id", "source_edition"]))):
            return frame
        edition = None if domain else row["identity"][1]
        if not domain and edition not in frame.columns:
            continue
        allowed = row.get("editions") or []
        requested = {}
        for i, (loc, value, wkb) in enumerate(zip(frame.loc_id, [None]*len(frame) if domain else frame[edition], frame.geometry)):
            if domain and row.get("prefixes"):
                # A SeaVoX root (MARINE-XON) owns both itself and MARINE-XON-*.
                if not any(str(loc) == p.rstrip("-") or str(loc).startswith(p) for p in row["prefixes"]):
                    continue
            if (not domain and str(value) not in allowed) or not isinstance(wkb, (bytes, memoryview, bytearray)):
                continue
            identity = json.dumps([loc] if domain else [loc, value], default=str, ensure_ascii=False, separators=(",", ":"))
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
