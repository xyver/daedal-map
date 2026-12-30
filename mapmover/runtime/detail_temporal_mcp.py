"""Selected Detail temporal release access for MCP candidates."""
from __future__ import annotations

import hashlib
from functools import lru_cache
from pathlib import Path

from shapely.geometry import mapping
from shapely.wkb import loads as load_wkb

from ..paths import DATA_ROOT
from ..duckdb_helpers import is_cloud_mode
from .published_artifacts import read_artifact_bytes, relative_data_path
from .detail_temporal_release import edition_coverage, load_release, read_shape, read_shape_metadata
from .geometry_catalog import load_geometry_catalog


def declaration(loc_id: str) -> dict | None:
    country = str(loc_id).strip().upper().split("-", 1)[0]
    for profile in load_geometry_catalog().get("country_profiles") or []:
        if str(profile.get("country_code") or "").upper() == country:
            return profile.get("detail_temporal_release")
    return None


@lru_cache(maxsize=8)
def _open(root: str, sha256: str, manifest_name: str = "release_manifest.json") -> dict:
    path = Path(root)
    if not (manifest_name == "manifest.json"
            or (manifest_name.startswith("release_manifest") and manifest_name.endswith(".json")
                and Path(manifest_name).name == manifest_name)):
        raise ValueError("unsafe Detail release manifest name")
    manifest = path / manifest_name
    payload = (read_artifact_bytes(relative_data_path(manifest, data_root=DATA_ROOT), lane="active")
               if is_cloud_mode() else manifest.read_bytes())
    if hashlib.sha256(payload).hexdigest() != sha256:
        raise ValueError("selected Detail manifest drift")
    return load_release(path, manifest_name=manifest_name, manifest_bytes=payload)


def selected(loc_id: str) -> tuple[dict, dict] | None:
    spec = declaration(loc_id)
    if not spec:
        return None
    relative, digest = spec.get("path"), spec.get("sha256")
    if not isinstance(relative, str) or not relative or not isinstance(digest, str):
        raise ValueError("selected Detail catalog entry incomplete")
    base = DATA_ROOT.resolve(strict=not is_cloud_mode())
    path = (base / relative).resolve(strict=not is_cloud_mode())
    if not path.is_relative_to(base):
        raise ValueError("selected Detail path escapes data root")
    release = _open(str(path), digest, spec.get("manifest_name", "release_manifest.json"))
    if release["release"]["unit"] != str(loc_id).strip().upper().split("-", 1)[0]:
        raise ValueError("selected Detail country mismatch")
    return release, spec


def _level(value, family=None) -> int | None:
    if value is not None:
        try:
            return int(value)
        except (TypeError, ValueError):
            pass
    text = str(family or value or "").lower()
    if text.startswith("admin_") and text[6:].isdigit():
        return int(text[6:])
    return None


def coverage(loc_id: str, level: int | str | None, *, valid_to: str | None = None) -> dict | None:
    match = selected(loc_id)
    number = _level(level)
    if match is None or number is None:
        return None
    if match[0].get("route_based") and (number in (0, 1, 2) or (
            number == 3 and match[0].get("release", {}).get("gate_control") == "edition_run_readback")):
        from .detail_temporal_routes import identity_coverage
        return identity_coverage(match[0], number, loc_id)
    if valid_to:
        # Deep coverage is level-wide. Exclude editions starting after the
        # known identity ended, without treating level coverage as membership.
        rows = [row for row in match[0]["records"].get(number, [])
                if row["selection_start"] < str(valid_to)]
        return edition_coverage({"records": {number: rows}}).get(number) if rows else None
    return edition_coverage(match[0]).get(number)


def confirmed_historical_start(loc_id: str, level: int | str | None, *,
                               valid_from: str | None, valid_to: str | None,
                               source_coverage: dict | None) -> str | None:
    """Check an inferred legacy Connecticut start against earlier source membership."""
    year = (source_coverage or {}).get("earliest_source_year")
    number = _level(level)
    if (not loc_id.startswith("USA-CT-") or number not in (2, 3)
            or not valid_from or not valid_to or not year or str(year) >= str(valid_from)[:4]):
        return valid_from
    match = selected(loc_id)
    if match is None:
        return valid_from
    from .detail_temporal_release import read_identity_metadata

    for edition in match[0]["records"].get(number, []):
        when = edition["selection_start"]
        if when >= str(valid_from):
            break
        try:
            witness = read_identity_metadata(match[0], number, loc_id, as_of=when)
        except (KeyError, ValueError):
            continue
        # The selection date proves the ID was already present. The source
        # may leave the legal effective date unspecified.
        return witness.get("valid_from")
    return valid_from


def _read(loc_id: str, source_year: int | None, as_of: str | None) -> tuple[dict, dict] | None:
    match = selected(loc_id)
    if match is None:
        return None
    release, spec = match
    matches = []
    available_editions = 0
    for level in release["records"]:
        try:
            from .detail_temporal_release import select_edition
            select_edition(release, level, source_year=source_year, as_of=as_of)
            available_editions += 1
            matches.append(read_shape_metadata(release, level, loc_id, source_year=source_year, as_of=as_of))
        except KeyError:
            continue
        except ValueError as exc:
            if str(exc) != "source edition unavailable":
                raise
    if not available_editions:
        raise ValueError("source edition unavailable")
    if not matches and source_year is not None:
        from .loc_id_graph_info import graph_info_items
        identity = graph_info_items([loc_id])[0]
        level = _level(identity.get("admin_level"), identity.get("family"))
        if level is not None and source_year not in {
            row["source_year"] for row in release["records"].get(level, [])
        }:
            raise ValueError("source edition unavailable")
    if len(matches) > 1:
        raise ValueError("Detail identity spans multiple Admin levels")
    # The temporal component owns Admin only. A carried non-Admin family may
    # share the country prefix; let the selected family geometry banks answer
    # current-time requests instead of treating it as a missing Admin shape.
    if not matches and source_year is None and as_of is None:
        return None
    return (matches[0] if matches else {}, spec)


def _bank(spec: dict, level: int, year: int) -> str | None:
    value = (spec.get("bank_ids_by_source_edition") or {}).get(f"{level}:{year}")
    if isinstance(value, str) and value:
        return value
    if spec.get("access_kind") == "owner_partitioned_temporal_routes":
        return None
    raise ValueError("selected Detail catalog lacks material bank")


def _route_banks(catalog: dict) -> dict[tuple, str]:
    """Index unique catalog material banks for exact selected source-route pins."""
    banks = {row["bank_id"]: row for row in catalog.get("geometry_banks") or []
             if row.get("bank_id") and row.get("family_id") == "administrative"}
    matches: dict[tuple, set[str]] = {}
    for row in catalog.get("family_edition_index") or []:
        bank_id = row.get("bank_id")
        bank = banks.get(bank_id)
        if (row.get("family_id") != "administrative" or not row.get("source_release_id")
                or not row.get("source_package_manifest_sha256") or not bank
                or bank.get("scope") != row.get("scope_id") or bank.get("owner") != row.get("owner")):
            continue
        key = (row["source_release_id"], row["source_package_manifest_sha256"], row.get("admin_level"),
               row.get("edition_year"), row.get("geometry_owner", row.get("owner")))
        matches.setdefault(key, set()).add(bank_id)
    return {key: next(iter(ids)) for key, ids in matches.items() if len(ids) == 1}


def _selected_spine_bank(catalog: dict, loc_id: str, spec: dict, metadata: dict, bank_id: str | None) -> str | None:
    """Bind a release-owned temporal package to its selected spine by source ID."""
    scope = loc_id.split("-", 1)[0].upper()
    profile = next((p for p in catalog.get("country_profiles", []) if p.get("country_code") == scope), {})
    source = metadata.get("source_release")
    level, year = metadata["admin_level"], metadata["source_year"]
    if (not source or profile.get("detail_temporal_release") != spec
            or profile.get("release_status") not in {"published", "approved_for_publication"}
            or not profile.get("release_id")
            or (metadata.get("source_edition") or {}).get("source_release_id") != profile["release_id"]):
        return None
    owner = metadata.get("source_owner")
    owner_path = None
    if not bank_id:
        # Multi-bank releases may omit the level/year shortcut. Match the
        # selected shared shallow file or the exact deep owner before policy.
        prefix = f"geometry/units/{scope}/releases/{profile['release_id']}/selected/"
        if (spec.get("path") != prefix + "temporal"
                or not metadata.get("source_package_manifest_sha256")
                or not str(metadata.get("source_package_manifest") or "").startswith(prefix + "temporal/")):
            return None
        if owner:
            if (not loc_id.startswith(owner + "-") or not owner.startswith(scope + "-")
                    or not all(part.isalnum() for part in owner.split("-"))):
                return None
            owner_path = prefix + f"serving_layout/deep/{owner}.parquet"
        elif level in (0, 1, 2, 3):
            owner_path = prefix + "serving_layout/admin_0_3.parquet"
        else:
            return None
        owner_banks = [b for b in catalog["geometry_banks"] if b.get("geometry_path") == owner_path
                       and b.get("publication_status") in {"published", "approved_for_publication"}
                       and b.get("geometry_sha256") and b.get("bank_id")]
        if len(owner_banks) != 1:
            return None
        bank_id = owner_banks[0]["bank_id"]
    matches = [b for b in catalog["geometry_banks"] if b.get("bank_id") == bank_id]
    if len(matches) != 1:
        return None
    bank = matches[0]
    sources = (profile.get("sources_by_bank") or {}).get(bank.get("geometry_path"), {})
    if (bank.get("scope") != scope or bank.get("bank_role") != "selected_admin_spine"
            or bank.get("family_id") != "administrative" or source not in sources.get(str(level), [])
            or source not in (bank.get("source_release_ids") or [])):
        return None
    editions = [e for e in catalog.get("family_edition_index", [])
                if e.get("scope_id") == scope and e.get("family_id") == "administrative"
                and e.get("admin_level") == level and e.get("edition_year") == year
                and e.get("source_release_id") == source
                and (not owner_path or e.get("bank_id") == bank_id)]
    if (len(editions) != 1 or editions[0].get("bank_id") != bank_id
            or editions[0].get("source_package_manifest_sha256")
            or editions[0].get("publication_status") not in {"published", "approved_for_publication"}):
        return None
    return bank_id


def access_rows(loc_ids: list[str], *, source_year=None, as_of=None, legacy_reader=None) -> list[dict]:
    rows, legacy = [], []
    route_banks = None
    for loc_id in loc_ids:
        try:
            found = _read(loc_id, source_year, as_of)
            if found is None:
                if source_year is not None or as_of is not None:
                    rows.append({"loc_id": loc_id, "shape_access_error": True,
                                 "shape_access_error_code": "source_edition_unavailable"})
                else:
                    legacy.append(loc_id)
            elif found[0]:
                metadata, spec = found
                level, year = metadata["admin_level"], metadata["source_year"]
                bank_id = _bank(spec, level, year)
                if spec.get("access_kind") == "owner_partitioned_temporal_routes":
                    if route_banks is None:
                        route_banks = _route_banks(load_geometry_catalog())
                    key = (metadata["source_package_manifest"], metadata["source_package_manifest_sha256"],
                           level, year, metadata["source_owner"])
                    pinned = route_banks.get(key)
                    if pinned:
                        bank_id = pinned if bank_id in (None, pinned) else None
                    else:
                        bank_id = _selected_spine_bank(load_geometry_catalog(), loc_id, spec, metadata, bank_id)
                rows.append({**metadata, "bank_id": bank_id})
        except Exception as exc:
            # Preserve an item-level failure through authorization preflight so
            # the fetch phase can report it beside successful batch members.
            code = ("source_edition_unavailable"
                    if isinstance(exc, ValueError) and str(exc) == "source edition unavailable"
                    else "shape_unavailable")
            rows.append({"loc_id": loc_id, "shape_access_error": True, "shape_access_error_code": code})
    if legacy:
        try:
            rows.extend(legacy_reader(legacy))
        except Exception:
            for loc_id in legacy:
                try:
                    rows.extend(legacy_reader([loc_id]))
                except Exception:
                    rows.append({"loc_id": loc_id, "shape_access_error": True})
    return rows


def references(loc_ids: list[str], *, source_year=None, as_of=None,
               include_polygon=False, legacy_reader=None, preselected_rows=None) -> dict:
    rows, legacy = {}, []
    preselected = {str(row.get("loc_id") or "").upper(): row for row in preselected_rows or []}
    for loc_id in loc_ids:
        spec = declaration(loc_id)
        selected_row = preselected.get(loc_id.upper(), {})
        found = (selected_row, spec) if spec or selected_row.get("shape_access_error") else None
        if found is None:
            legacy.append(loc_id)
            continue
        metadata, spec = found
        if metadata.get("shape_access_error"):
            missing_edition = metadata.get("shape_access_error_code") == "source_edition_unavailable"
            rows[loc_id] = {
                "ok": False, "loc_id": loc_id, "has_shape": False,
                "error": {"code": "source_edition_unavailable", "message": "The requested source edition is unavailable."}
                if missing_edition else {"code": "shape_unavailable", "message": "The selected shape is unavailable."},
            }
            continue
        if not metadata or "source_year_coverage" not in metadata:
            if source_year is None and as_of is None:
                legacy.append(loc_id)
                continue
            rows[loc_id] = {"ok": False, "loc_id": loc_id, "has_shape": False,
                            "error": "no shape in selected source edition"}
            continue
        try:
            level = metadata["admin_level"]
            bank_id = metadata.get("bank_id")
            if spec.get("access_kind") != "owner_partitioned_temporal_routes":
                bank_id = _bank(spec, level, metadata["source_year"])
            item = {"ok": True, "has_shape": True, "loc_id": loc_id,
                    "name": metadata["name"], "family": f"admin_{level}", "admin_level": level,
                    "parent_id": metadata["parent_loc_id"],
                    "centroid": {"lon": metadata["centroid_lon"], "lat": metadata["centroid_lat"]},
                    "bbox": metadata["bbox"], "bank_id": bank_id,
                    "source_year": metadata["source_year"], "source_edition": metadata["source_edition"],
                    "source_year_coverage": metadata["source_year_coverage"],
                    "geometry_hash": metadata["geometry_hash"]}
            if include_polygon:
                from ..mcp_execution import mark_mcp_stage

                mark_mcp_stage("temporal_exact_geometry")
                release, _ = selected(loc_id)
                exact = read_shape(release, level, loc_id, source_year=source_year, as_of=as_of,
                                   include_spatial_metadata=False)
                if len(exact["geometry"]) > 16 * 1024 * 1024:
                    raise ValueError("exact geometry too large for inline MCP response")
                mark_mcp_stage("temporal_exact_geometry_encoding")
                geometry = load_wkb(exact["geometry"])
                item["geometry"] = mapping(geometry)
                if geometry.geom_type in {"Polygon", "MultiPolygon"} and not geometry.is_empty:
                    from shapely.geometry import Point
                    center = item["centroid"]
                    label = geometry.representative_point()
                    if geometry.contains(label):
                        item["interior_label_point"] = {"lon": label.x, "lat": label.y}
                    if center["lon"] is not None and center["lat"] is not None:
                        item["centroid_inside"] = geometry.covers(Point(center["lon"], center["lat"]))
                        if not item["centroid_inside"]:
                            item["centroid_note"] = "The centroid falls outside this polygon."
            else:
                item["centroid_note"] = "A centroid may fall outside the boundary or over water."
            rows[loc_id] = item
        except Exception:
            # A malformed or unavailable selected row must not discard other
            # exact IDs in this bounded request, nor disclose local storage
            # details through the exception message.
            rows[loc_id] = {
                "ok": False, "loc_id": loc_id, "has_shape": False,
                "error": {"code": "shape_unavailable", "message": "The selected shape is unavailable."},
            }
    if legacy:
        if source_year is not None or as_of is not None:
            raise ValueError("time selection unavailable for selected legacy release")
        try:
            old = legacy_reader(legacy, include_polygon=include_polygon, include_info=False)
            rows.update({row["loc_id"]: row for row in old.get("results") or old.get("items") or []})
        except Exception:
            # Legacy readers predate the batch contract. Retry each ID so one
            # bad bank/read does not turn a partial-success batch into a
            # transport error.
            for loc_id in legacy:
                try:
                    old = legacy_reader([loc_id], include_polygon=include_polygon, include_info=False)
                    item = next(iter(old.get("results") or old.get("items") or []), None)
                    if isinstance(item, dict):
                        rows[loc_id] = item
                    else:
                        rows[loc_id] = {"ok": False, "loc_id": loc_id, "has_shape": False}
                except Exception:
                    rows[loc_id] = {
                        "ok": False, "loc_id": loc_id, "has_shape": False,
                        "error": {"code": "shape_unavailable", "message": "The selected shape is unavailable."},
                    }
    ordered = [rows.get(loc_id, {"ok": False, "loc_id": loc_id, "has_shape": False}) for loc_id in loc_ids]
    available = sum(bool(row.get("has_shape")) for row in ordered)
    return {"ok": available > 0, "requested": len(ordered), "available": available,
            "missing": len(ordered) - available, "results": ordered}
