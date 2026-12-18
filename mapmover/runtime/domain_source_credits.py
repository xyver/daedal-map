"""Join selected domain identities to public fields of verified source contracts."""
from functools import lru_cache
import hashlib
import json
import re

from contracts.material_policy import public_source_license
from .published_artifacts import read_artifact_bytes

# Frozen publications predate the inline route field. Only exact content matches qualify.
@lru_cache(maxsize=1)
def previous_routes():
    from pathlib import Path
    path = Path(__file__).resolve().parents[2] / "contracts/domain_routes.json"
    return json.loads(path.read_bytes()) if path.is_file() else {}


def selected_routes(artifacts):
    pin = (artifacts.get("source_contract") or {}).get("sha256")
    routes = artifacts.get("citation_routes")
    if routes is None:
        routes = previous_routes().get(pin, {})
    banks = {k: v.get("sha256") for k, v in (artifacts.get("family_shape_banks") or {}).items()}
    if (not pin or not banks or not all(banks.values()) or routes.get("schema") != 1
            or routes.get("contract") != pin or routes.get("banks") != banks):
        return {}
    return routes


def _source_key(routes, loc_id, level, family):
    """Use only on identities resolved by the selected graph or exact bank."""
    key = routes.get("exact", {}).get(loc_id)
    if not key:
        key = routes.get("prefixes", {}).get(re.split("[0-9]", loc_id, 1)[0])
    if key:
        if family and family != "administrative" and key not in routes.get("families", {}).get(family, []):
            return None
        return key
    if (type(level) is int and level >= 0 and "administrative" in routes.get("banks", {})
            and loc_id.count("-") == level
            and not loc_id.split("-")[-1].startswith("NULL")):
        return loc_id.split("-", 1)[0], level


def project_edition(unit, artifacts, family, source):
    routes = selected_routes(artifacts)
    if not routes:
        return
    upstream = routes.get("upstream") or {}
    if family == "administrative" and upstream:
        source["internal_snapshot_version"] = source.get("source_edition")
        source.update({k: upstream[k] for k in ("source_edition", "source_edition_basis",
                      "source_edition_label", "citation_url", "acquisition_checkout_known")})
        source["source_edition_kind"] = "verified_content_revision"
    elif not source.get("source_edition"):
        keys = routes.get("families", {}).get(family, [])
        if len(keys) == 1:
            ref = artifacts["source_contract"]
            try:
                item = _load(unit, ref["path"], ref["sha256"])[keys[0]]
            except Exception:
                return
            if item.get("source_vintage"):
                source.update(source_edition=item["source_vintage"], source_edition_basis="selected_source_contract",
                              citation_url=item.get("citation_url") or item.get("source_url"))


@lru_cache(maxsize=4)
def _load(unit, path, pin):
    from ..duckdb_helpers import is_cloud_mode
    from ..paths import DATA_ROOT
    from .geometry_storage_layout import catalog_artifact_path
    if is_cloud_mode():
        raw = read_artifact_bytes(path, lane="active")
    else:
        selected = catalog_artifact_path(DATA_ROOT, {"path": path, "sha256": pin})
        if selected is None or not selected.resolve().is_relative_to(DATA_ROOT.resolve()):
            raise ValueError("Source contract outside the selected data root")
        raw = selected.read_bytes()
    if hashlib.sha256(raw).hexdigest() != pin:
        raise ValueError("Source contract digest mismatch")
    data = json.loads(raw)
    if data["release_unit"] != unit:
        raise ValueError("Source contract scope mismatch")
    return index_sources(data)


def index_sources(data):
    """Use explicit source partitions and reject ambiguous keys."""
    records = {}
    for source in data["source_licenses"]:
        scope = source.get("scope") or {}
        key = source.get("source_id") or scope.get("component")
        if scope.get("partition") and type(scope.get("admin_level")) is int:
            key = (scope["partition"], scope["admin_level"])
        if not key or key in records:
            raise ValueError("Missing or ambiguous source contract key")
        records[key] = source
    return records


def domain_citations(catalog, identities):
    """Group credits by source and list the exact returned IDs each applies to."""
    rows = []
    for profile in catalog.get("domain_profiles") or []:
        unit = profile.get("release_unit_id")
        if unit not in identities:
            continue
        active = profile.get("active_release") or {}
        artifacts = active.get("runtime_artifacts") or {}
        contract = artifacts.get("source_contract") or {}
        routes = selected_routes(artifacts)
        if not routes:
            continue
        try:
            sources = _load(unit, contract["path"], contract["sha256"])
        except Exception:
            # Keep the independently declared release summary, never guess a license.
            continue
        groups = {}
        for loc_id, level, family in identities[unit]:
            key = _source_key(routes, loc_id, level, family)
            if key in sources:
                groups.setdefault(key, set()).add(loc_id)
        for key, ids in groups.items():
            source = sources[key]
            record = public_source_license(source)
            title = record.pop("source_product", None) or record.get("source_id", "").replace("_", " ")
            record.update(scope_id=unit, title=title, loc_ids=sorted(ids),
                          citation_scope="selected_admin_partition" if isinstance(key, tuple) else "selected_feature_source",
                          source_contract_sha256=contract["sha256"])
            record["source_system"] = record.get("source_system") or record.get("source_id") or title
            if source.get("changes") and [key] in routes.get("families", {}).values():
                record["changes"] = source["changes"]
            if record.get("source_url"):
                record["url"] = record.pop("source_url")
            if source.get("lineage_relationship"):
                record["lineage_relationship"] = source["lineage_relationship"]
            if source.get("boundary_id"):
                record["boundary_id"] = source["boundary_id"]
            upstream = routes.get("upstream") or {}
            if isinstance(key, tuple) and upstream:
                record["verified_upstream_commit"] = upstream["source_edition"]
                record["composite_url"] = upstream["citation_url"]
                record["composite_edition_basis"] = upstream["source_edition_basis"]
            license_name = record.get("license", "").upper()
            if "ODBL" in license_name:
                record["share_alike_basis"] = "ODbL database terms"
            elif re.search(r"BY[ -]SA", license_name):
                record["share_alike_basis"] = "CC BY-SA adaptation terms"
            rows.append(record)
    return sorted(rows, key=lambda row: (row["scope_id"], row["loc_ids"][0]))


def annotate_domain_licenses(catalog, coverage):
    """Attach only the relevant product credits to full geography discovery."""
    for profile in catalog.get("domain_profiles") or []:
        unit = profile.get("release_unit_id")
        selected = [row for row in coverage if row.get("scope_id") == unit]
        if not selected:
            continue
        artifacts = (profile.get("active_release") or {}).get("runtime_artifacts") or {}
        contract = artifacts.get("source_contract") or {}
        routes = selected_routes(artifacts)
        if not routes:
            continue
        try:
            records = _load(unit, contract["path"], contract["sha256"])
        except Exception:
            continue
        for row in selected:
            family = row.get("family_id")
            if family == "administrative":
                row["license_scope"] = "country_and_admin_level"
                row["license_guidance"] = (
                    "Use resolve_point or get_loc_id_info and match the returned loc_id to source_citations[].loc_ids. "
                    "The release summary includes licenses from other countries and layers.")
                continue
            credits = [public_source_license(records[key]) for key in routes.get("families", {}).get(family, [])
                       if key in records]
            if credits:
                row["license_scope"] = "selected_family_sources"
                row["source_licenses"] = credits
