"""Bounded two-stage point lookup for published country admin-spine layouts."""

from __future__ import annotations

from pathlib import Path
from hashlib import sha256
import os
from typing import Any
from functools import lru_cache
import threading
import time

from shapely import from_wkb
from shapely.geometry import Point
import pandas as pd

from ..duckdb_helpers import is_cloud_mode, lease_query_connection
from ..paths import COUNTRY_GEOMETRY_DIR, DATA_ROOT
from ..queries import points as point_queries
from .selected_country_hashes import selected_country_hash
from .geometry_catalog import load_geometry_catalog
from .geometry_storage_layout import country_admin_spine_root, selected_layout_owner
from .published_artifacts import read_artifact_json
from .geometry_spine import geometry_spine_index_for_frame


META_COLUMN_NAMES = list(point_queries.SPINE_META_COLUMNS)
ROUTE_INDEX_NAME = "loc_id_routes.parquet"
_SHALLOW_IDENTITY_CACHE: dict[tuple[str, int], pd.DataFrame] = {}
_SHALLOW_IDENTITY_CACHE_LOCK = threading.Lock()


def _may_have_deep_banks(country: str) -> bool:
    """A complete national Admin 0-3 layout has no per-owner files."""
    profiles = [p for p in load_geometry_catalog().get("country_profiles", [])
                if p.get("country_code") == country and p.get("release_status")
                in {"published", "approved_for_publication"}]
    counts = profiles[0].get("admin_level_counts") if len(profiles) == 1 else None
    return not counts or any(not str(level).isdigit() or int(level) > 3 for level in counts)


def layout_root(iso3: str) -> Path:
    country = str(iso3 or "").strip().upper()
    profiles = [
        profile for profile in load_geometry_catalog().get("country_profiles") or []
        if isinstance(profile, dict) and str(profile.get("country_code") or "").upper() == country
        and str(profile.get("release_status") or "") in {"approved_for_publication", "published"}
    ]
    if len(profiles) == 1:
        try:
            clean_root = country_admin_spine_root(Path(DATA_ROOT), country, profiles[0])
            if is_cloud_mode() or all(
                (clean_root / name).is_file()
                for name in ("manifest.json", "admin_0_3.parquet", ROUTE_INDEX_NAME)
            ):
                return clean_root
        except ValueError:
            pass
        # Local authoring trees may retain a builder output outside the
        # Published namespace. Cloud activation always uses the canonical path.
        relative = str(profiles[0].get("query_layout_manifest") or "").replace("\\", "/")
        if relative.endswith("/runtime/admin_spine/manifest.json"):
            return Path(DATA_ROOT) / Path(relative).parent
        if not is_cloud_mode():
            from .geometry_storage_layout import catalog_artifact_path
            manifest = catalog_artifact_path(Path(DATA_ROOT), {"path": relative})
            parts = Path(relative).parts
            release_id = str(profiles[0].get("release_id") or "")
            if (len(parts) >= 7 and parts[:5] ==
                    ("geometry", "units", country, "releases", release_id)
                    and manifest is not None and manifest.name == "manifest.json"
                    and manifest.is_file() and manifest.parent.joinpath("admin_0_3.parquet").is_file()
                    and manifest.parent.joinpath(ROUTE_INDEX_NAME).is_file()):
                return manifest.parent
    if not is_cloud_mode() and os.getenv("GEOGRAPHY_GEOMETRY_CATALOG_CANDIDATE"):
        candidates = [
            profile for profile in load_geometry_catalog().get("country_profiles") or []
            if isinstance(profile, dict) and str(profile.get("country_code") or "").upper() == country
            and str(profile.get("release_status") or "") == "unpublished_local_candidate"
        ]
        if len(candidates) == 1:
            from .geometry_storage_layout import catalog_artifact_path
            manifest = catalog_artifact_path(Path(DATA_ROOT), {"path": candidates[0].get("query_layout_manifest")})
            if (manifest is not None and manifest.name == "manifest.json"
                    and manifest.is_file() and manifest.parent.joinpath("admin_0_3.parquet").is_file()
                    and manifest.parent.joinpath(ROUTE_INDEX_NAME).is_file()):
                return manifest.parent
    if is_cloud_mode():
        return Path(DATA_ROOT) / "__catalog_has_no_admitted_country_layout__" / country
    return Path(COUNTRY_GEOMETRY_DIR) / country / "admin_spine"


def layout_available(iso3: str) -> bool:
    root = layout_root(iso3)
    if not is_cloud_mode():
        return (root / "manifest.json").is_file() and (root / "admin_0_3.parquet").is_file()
    try:
        relative_root = root.relative_to(Path(DATA_ROOT)).as_posix()
    except ValueError:
        return False
    country = str(iso3).upper()
    profiles = [
        p for p in load_geometry_catalog().get("country_profiles") or []
        if isinstance(p, dict) and str(p.get("country_code") or "").upper() == country
        and str(p.get("release_status") or "") in {"approved_for_publication", "published"}
    ]
    selected_root = (
        f"geometry/units/{country}/releases/{selected_layout_owner(country, profiles[0]) or profiles[0].get('release_id')}/selected/"
        if len(profiles) == 1 else ""
    )
    if not (
        relative_root == f"geometry/countries/{country}/admin_spine/serving/exact"
        or relative_root.startswith(f"geometry/countries/{country}/admin_spine/exact/")
        or (selected_root and relative_root.startswith(selected_root))
    ):
        return False
    expected = relative_root + "/manifest.json"
    return _published_layout_manifest_available(str(iso3).upper(), expected)


def clear_admin_spine_query_cache() -> None:
    _published_layout_manifest_available.cache_clear()
    _layout_manifest_at_root.cache_clear()
    with _SHALLOW_IDENTITY_CACHE_LOCK:
        _SHALLOW_IDENTITY_CACHE.clear()


def prewarm_shallow_identity_index(iso3: str, maximum_level: int = 2) -> int:
    """Cache a country's bounded Admin0..N identity rows without geometry.

    This is intentionally separate from Display geometry prewarm. Dataset
    conversion needs only stable loc_ids and levels, so retaining polygon WKB
    here would waste both Railway memory and object-store bandwidth.
    """
    country = str(iso3 or "").strip().upper()
    level = max(0, min(3, int(maximum_level)))
    if not layout_available(country):
        return 0
    connection = lease_query_connection()
    try:
        frame = point_queries.read_spine_identity_slice(
            connection, layout_root(country) / "admin_0_3.parquet", level,
        )
    finally:
        connection.close()
    if frame.empty:
        return 0
    with _SHALLOW_IDENTITY_CACHE_LOCK:
        _SHALLOW_IDENTITY_CACHE[(country, level)] = frame
    return len(frame)


def cached_shallow_identity_rows(
    iso3: str,
    loc_ids: list[str],
    *,
    maximum_level: int,
    columns: list[str] | None = None,
) -> pd.DataFrame | None:
    """Return rows from a complete warm identity slice, or ``None`` if cold."""
    country = str(iso3 or "").strip().upper()
    requested = list(dict.fromkeys(str(value).strip() for value in loc_ids if str(value).strip()))
    with _SHALLOW_IDENTITY_CACHE_LOCK:
        eligible = [
            (level, frame) for (cached_country, level), frame in _SHALLOW_IDENTITY_CACHE.items()
            if cached_country == country and level >= int(maximum_level)
        ]
        if not eligible:
            return None
        frame = min(eligible, key=lambda item: item[0])[1]
        selected = frame[frame["loc_id"].isin(requested)].copy()
    projection = list(dict.fromkeys(["loc_id", *(columns or [])]))
    if columns is not None:
        selected = selected[[name for name in projection if name in selected.columns]]
    order = {loc_id: index for index, loc_id in enumerate(requested)}
    if selected.empty:
        return selected.reset_index(drop=True)
    selected["_requested_order"] = selected["loc_id"].map(order)
    return selected.sort_values("_requested_order").drop(columns=["_requested_order"]).reset_index(drop=True)


def _layout_manifest(iso3: str) -> dict[str, Any]:
    root = layout_root(iso3)
    return _layout_manifest_at_root(str(root), is_cloud_mode())


@lru_cache(maxsize=128)
def _layout_manifest_at_root(root_text: str, cloud_mode: bool) -> dict[str, Any]:
    root = Path(root_text)
    if not cloud_mode:
        path = root / "manifest.json"
        if not path.is_file():
            return {}
        try:
            import json
            return json.loads(path.read_text(encoding="utf-8"))
        except Exception:
            return {}
    try:
        relative = root.relative_to(Path(DATA_ROOT)).as_posix()
        return read_artifact_json(f"{relative}/manifest.json", lane="active")
    except Exception:
        return {}


def _has_deep_partitions(iso3: str) -> bool:
    """Use the selected layout's declared owner count before opening deep files."""
    count = _layout_manifest(iso3).get("deep_owner_count")
    return count is None or int(count) > 0


@lru_cache(maxsize=64)
def _published_layout_manifest_available(iso3: str, relative_path: str) -> bool:
    try:
        # Follow the runtime's selected immutable lane. Hosted production sets
        # active=published; release smoke may deliberately set active=staging.
        payload = read_artifact_json(relative_path, lane="active")
    except Exception:
        return False
    return bool(
        isinstance(payload, dict)
        and payload.get("status") == "PASS"
        and str(payload.get("country") or "").upper() == iso3
        and payload.get("layout_policy") == "national_admin_0_3_plus_admin_1_owned_deep"
    )


def _candidates_for_points(
    connection,
    path: Path,
    points: list[dict[str, Any]],
    *,
    maximum_level: int | None = None,
    minimum_level: int = 0,
    admin3: str = "",
    stage_timing_ms: dict[str, int] | None = None,
) -> pd.DataFrame:
    """Read point candidates in two passes, never scanning WKB for metadata.

    One coordinate is a single read with constant bbox bounds, which push
    down into the Parquet row-group scan. A batch first reads only the
    metadata and bbox columns, matching each point to the shapes whose bbox
    contains it with a join plus ``DISTINCT`` (a correlated ``EXISTS`` is
    several times slower on DuckDB 2.0), then fetches WKB for those
    candidates with one ``IN``. The batch envelope is added as constant bounds
    so row groups outside it are skipped. No other geometry file is opened.
    """
    if not points:
        return pd.DataFrame(columns=[*META_COLUMN_NAMES, "geometry"])
    unique_points = list(dict.fromkeys(
        (float(point["lon"]), float(point["lat"])) for point in points
    ))
    multiple = len(unique_points) > 1
    started = time.perf_counter()
    if multiple:
        metadata = point_queries.read_spine_candidates_for_points(
            connection, path, unique_points,
            maximum_level=maximum_level, minimum_level=minimum_level, admin3=admin3,
        )
    else:
        lon, lat = unique_points[0]
        metadata = point_queries.read_spine_candidates_for_point(
            connection, path, lon, lat,
            maximum_level=maximum_level, minimum_level=minimum_level, admin3=admin3,
        )
    if stage_timing_ms is not None:
        timing_key = "bbox_metadata_ms" if multiple else "direct_point_bank_ms"
        stage_timing_ms[timing_key] = stage_timing_ms.get(timing_key, 0) + int((time.perf_counter() - started) * 1000)
        stage_timing_ms["bbox_candidate_count"] = stage_timing_ms.get("bbox_candidate_count", 0) + len(metadata)
    if not multiple:
        return metadata
    if metadata.empty:
        metadata["geometry"] = pd.Series(dtype="object")
        return metadata
    ids = list(dict.fromkeys(str(value) for value in metadata["loc_id"]))
    started = time.perf_counter()
    shapes = point_queries.read_spine_geometry_by_ids(connection, path, ids)
    if stage_timing_ms is not None:
        stage_timing_ms["candidate_wkb_ms"] = stage_timing_ms.get("candidate_wkb_ms", 0) + int((time.perf_counter() - started) * 1000)
    if len(shapes) != len(ids) or shapes["loc_id"].duplicated().any():
        raise ValueError(f"{path} candidate geometry lookup did not return one shape per loc_id")
    return metadata.merge(shapes, on="loc_id", how="left", validate="many_to_one", sort=False)


def _identity_rows(connection, path: Path, loc_ids: list[str]) -> list[dict[str, Any]]:
    """Read known identity rows without applying a spatial predicate.

    Explicit virtual ``NULL<n>`` ancestors have no bounding box or geometry,
    so they cannot participate in point containment.  Once a shaped
    descendant has identified one through its ancestry columns, this exact
    lookup recovers its stored metadata from the admitted layout bank.
    """
    requested = list(dict.fromkeys(str(value).strip() for value in loc_ids if str(value).strip()))
    if not requested:
        return []
    rows = point_queries.read_spine_identity_rows(connection, path, requested)
    return [_row_dict(row) for row in rows]


def _exact_candidate_rows(rows: list[tuple], lon: float, lat: float) -> list[tuple[tuple, bytes, float]]:
    """Apply the exact point-in-polygon check to shape-bearing candidates."""
    point = Point(lon, lat)
    matches = []
    for candidate in rows:
        if not candidate:
            continue
        row = tuple(candidate[:-1])
        geometry_wkb = candidate[-1]
        if geometry_wkb is None:
            continue
        geometry = from_wkb(bytes(geometry_wkb))
        if geometry.covers(point):
            matches.append((row, bytes(geometry_wkb), float(geometry.area)))
    return matches


def _row_dict(row: tuple) -> dict[str, Any]:
    return dict(zip(META_COLUMN_NAMES, row))


def _row_without_geometry(row, shape_hashes: dict[str, str]) -> dict[str, Any]:
    """Return a matched row as metadata only; WKB is needed to match, not to return."""
    loc_id = row["loc_id"]
    if loc_id not in shape_hashes:
        shape_hashes[loc_id] = sha256(bytes(row["geometry"])).hexdigest()
    return {**row.drop(labels="geometry").to_dict(), "geometry_hash": shape_hashes[loc_id]}


def point_review(conflicts, issues):
    """Use one public notice for overlapping boundaries and inconsistent nesting."""
    if not conflicts and not issues:
        return None
    return {
        "geometry_review_required": True,
        "geometry_review_notice": "Double-check boundary",
        "reason": ("multiple_admin_matches_same_level" if conflicts else issues[0]["reason"]),
        "conflicts": conflicts,
        **({"issues": issues} if issues else {}),
    }


def _geometry_review(rows_by_level, rows=(), issues=()):
    """Compare exact hits before any identity-only ancestors are added."""
    covering = {int(level): set(ids) for level, ids in rows_by_level.items()}
    findings = list(issues)
    for issue in issues:
        if issue["reason"] == "multiple_exact_matches":
            covering.setdefault(issue["admin_level"], set()).update(issue["loc_ids"])
    conflicts = [
        {"admin_level": f"admin_{level}", "candidate_loc_ids": sorted(ids)}
        for level, ids in sorted(covering.items()) if len(ids) > 1
    ]
    for row in rows:
        level = int(row["admin_level"])
        parent = row.get("parent_id")
        if not level or not parent or "-NULL" in parent or row.get("identity_only"):
            continue
        hits = covering.get(level - 1, set())
        if parent not in hits:
            finding = {"reason": "source_parent_not_covering_point", "admin_level": level,
                       "loc_id": row["loc_id"], "parent_loc_id": parent,
                       "covering_parent_loc_ids": sorted(hits)}
            if finding not in findings:
                findings.append(finding)
    return point_review(conflicts, findings)


def temporal_point_review(stack, issues):
    return _geometry_review({row["admin_level"]: [row["loc_id"]] for row in stack}, stack, issues)


def resolve_point(
    iso3: str, lon: float, lat: float, *, target_admin_level: int | None = None,
    country_already_resolved: bool = False,
) -> dict[str, Any] | None:
    """Resolve one point through the national Admin0-3 file and one owner file.

    ``target_admin_level`` bounds the work, it does not just filter the answer.
    The national ``admin_0_3.parquet`` already covers Admin 0-3, so a request
    that stops at or above Admin 3 never opens the deep per-Admin1 partition -
    the expensive read in this path. Callers asking for country, state, or
    county geography are the common case, and they now skip it entirely.
    """
    iso3 = str(iso3 or "").strip().upper()
    if not layout_available(iso3):
        return None
    root = layout_root(iso3)
    connection = lease_query_connection()
    try:
        shallow_candidates = point_queries.read_spine_candidates_at_point(
            connection, root / "admin_0_3.parquet", lon, lat,
            minimum_level=1 if country_already_resolved else 0,
        )
        shallow = _exact_candidate_rows(shallow_candidates, lon, lat)
        if country_already_resolved:
            country_rows = _identity_rows(connection, root / "admin_0_3.parquet", [iso3])
            if len(country_rows) != 1:
                raise ValueError(f"{iso3} query layout lacks its Admin0 identity row")
            shallow.insert(0, (
                tuple(country_rows[0].get(name) for name in META_COLUMN_NAMES), None, 0.0,
            ))
        if not shallow:
            return None
        shallow.sort(key=lambda item: (int(item[0][2]), -item[2], str(item[0][0])))
        shallow_by_level: dict[int, tuple[tuple, bytes, float]] = {}
        for item in shallow:
            shallow_by_level[int(item[0][2])] = item
        anchor = shallow[-1][0]
        admin1, admin3 = str(anchor[5] or ""), str(anchor[7] or "")
        deep: list[tuple[tuple, bytes, float]] = []
        deep_path = root / "deep" / f"{admin1}.parquet"
        needs_deep = target_admin_level is None or int(target_admin_level) > 3
        if needs_deep and admin1 and _may_have_deep_banks(iso3) and (is_cloud_mode() or deep_path.is_file()):
            deep_candidates = point_queries.read_spine_candidates_at_point(
                connection, deep_path, lon, lat, admin3=admin3 if admin3 else "",
            )
            deep = _exact_candidate_rows(deep_candidates, lon, lat)
            deep.sort(key=lambda item: (int(item[0][2]), -item[2], str(item[0][0])))
        covering_by_level: dict[int, list[str]] = {}
        for item in [*shallow, *deep]:
            covering_by_level.setdefault(int(item[0][2]), []).append(str(item[0][0]))
        geometry_review = _geometry_review(covering_by_level, (_row_dict(item[0]) for item in [*shallow, *deep]))
        all_matches = [shallow_by_level[level] for level in sorted(shallow_by_level)] + deep
        by_level: dict[int, tuple[tuple, bytes, float]] = {}
        for item in all_matches:
            by_level[int(item[0][2])] = item
        ordered = [by_level[level] for level in sorted(by_level)]
        deepest_metadata = _row_dict(ordered[-1][0])
        missing_identity_ids = []
        for level in range(int(deepest_metadata.get("admin_level", 0)) + 1):
            loc_id = str(deepest_metadata.get(f"admin_{level}_loc_id") or "").strip()
            if not loc_id:
                continue
            if not any(str(item[0][0] or "").strip() == loc_id for item in ordered):
                missing_identity_ids.append(loc_id)
        if missing_identity_ids:
            identities_by_id: dict[str, dict[str, Any]] = {}
            for row in _identity_rows(connection, root / "admin_0_3.parquet", missing_identity_ids):
                identities_by_id[str(row.get("loc_id") or "").strip()] = row
            if admin1 and (is_cloud_mode() or deep_path.is_file()):
                remaining = [loc_id for loc_id in missing_identity_ids if loc_id not in identities_by_id]
                for row in _identity_rows(connection, deep_path, remaining):
                    identities_by_id[str(row.get("loc_id") or "").strip()] = row
            for loc_id in missing_identity_ids:
                row = identities_by_id.get(loc_id)
                if row is None:
                    raise ValueError(
                        f"admitted admin spine ancestry {loc_id!r} is absent from "
                        f"the {iso3} query-layout banks"
                    )
                row["identity_only"] = True
                ordered.append((tuple(row.get(name) for name in META_COLUMN_NAMES), None, 0.0))
            ordered.sort(key=lambda item: int(item[0][2]))
        final = ordered[-1]
        country_hash = selected_country_hash(iso3, _layout_manifest(iso3))
        identity_ids = {
            loc_id for loc_id in missing_identity_ids if "-NULL" in loc_id
        }
        return {
            "country": iso3,
            "stack": [
                dict(_row_dict(item[0]), geometry_hash=sha256(item[1]).hexdigest() if item[1] else (
                         country_hash if item[0][0] == iso3 else None),
                     **({"identity_only": True} if str(item[0][0] or "").strip() in identity_ids else {}))
                for item in ordered
            ],
            "matched": _row_dict(final[0]),
            "shallow_candidate_count": len(shallow_candidates),
            "deep_candidate_count": len(deep) if deep else 0,
            "query_layout": True,
            "selected_source_years": _layout_manifest(iso3).get("source_years_by_level") or {},
            **({"geometry_review": geometry_review} if geometry_review else {}),
        }
    finally:
        connection.close()


def resolve_points(
    iso3: str,
    points: list[dict[str, Any]],
    *,
    target_admin_level: int | None = None,
    admin_1_scope: str | None = None,
    stage_timing_ms: dict[str, int] | None = None,
    country_already_resolved: bool = False,
) -> list[dict[str, Any]] | None:
    """Resolve a point batch using one physical bank per scope.

    ``None`` means the country has no admitted layout and callers may use a
    compatibility reader.  Once a layout is admitted, individual misses are
    authoritative empty stacks and must not trigger a second broad scan.
    """
    country = str(iso3 or "").strip().upper()
    point_items = list(points or [])
    if not layout_available(country):
        return None
    if not point_items:
        return []

    root = layout_root(country)
    target = None if target_admin_level is None else max(0, int(target_admin_level))
    shallow_maximum = 3 if target is None else min(3, target)
    connection = lease_query_connection()
    try:
        shape_hashes = {}
        matches: list[dict[int, dict[str, Any]]] = [dict() for _ in point_items]
        shallow_path = root / "admin_0_3.parquet"
        shallow = _candidates_for_points(
            connection, shallow_path, point_items,
            maximum_level=shallow_maximum,
            minimum_level=1 if country_already_resolved else 0,
            stage_timing_ms=stage_timing_ms,
        )
        if not shallow.empty:
            for level in sorted(int(value) for value in shallow["admin_level"].dropna().unique()):
                level_frame = shallow[shallow["admin_level"] == level].reset_index(drop=True)
                index = geometry_spine_index_for_frame(level_frame)
                level_matches = index.match_points(point_items) if index is not None else [None] * len(point_items)
                for position, match in enumerate(level_matches):
                    if match is not None:
                        row = _row_without_geometry(match.row, shape_hashes)
                        if len(match.candidate_loc_ids) > 1:
                            row["__covering_loc_ids"] = list(match.candidate_loc_ids)
                        matches[position][level] = row

        if country_already_resolved:
            country_rows = _identity_rows(connection, shallow_path, [country])
            if len(country_rows) != 1:
                raise ValueError(f"{country} query layout lacks its Admin0 identity row")
            for levels in matches:
                levels[0] = dict(country_rows[0])

        needs_deep = target is None or target > 3
        if needs_deep:
            by_owner: dict[str, list[tuple[int, dict[str, Any]]]] = {}
            missing_owner = False
            for position, point in enumerate(point_items):
                anchor = matches[position].get(3) or matches[position].get(2) or matches[position].get(1)
                owner = str((anchor or {}).get("admin_1_loc_id") or "")
                if owner:
                    by_owner.setdefault(owner, []).append((position, point))
                else:
                    missing_owner = True
            expected_owner = str(admin_1_scope or "").strip()
            observed_owners = sorted(by_owner)
            if expected_owner and (missing_owner or observed_owners != [expected_owner]):
                error = {
                    "code": "deep_admin_1_scope_mismatch",
                    "message": (
                        "Every point in an Admin 4+ request must resolve inside the "
                        "single declared admin_1_scope. Split the input by Admin 1."
                    ),
                    "admin_1_scope": expected_owner,
                    "observed_admin_1_scopes": observed_owners,
                }
                return [
                    {
                        "country": country,
                        "stack": [levels[level] for level in sorted(levels)],
                        "matched": levels[max(levels)] if levels else None,
                        "query_layout": True,
                        "error": error,
                    }
                    for levels in matches
                ]
            for owner, owned in (by_owner.items() if _may_have_deep_banks(country) else ()):
                deep_path = root / "deep" / f"{owner}.parquet"
                if not is_cloud_mode() and not deep_path.is_file():
                    continue
                owned_points = [point for _, point in owned]
                deep = _candidates_for_points(
                    connection, deep_path, owned_points,
                    maximum_level=target, stage_timing_ms=stage_timing_ms,
                )
                if deep.empty:
                    continue
                for level in sorted(int(value) for value in deep["admin_level"].dropna().unique()):
                    level_frame = deep[deep["admin_level"] == level].reset_index(drop=True)
                    index = geometry_spine_index_for_frame(level_frame)
                    level_matches = index.match_points(owned_points) if index is not None else [None] * len(owned_points)
                    for owned_position, match in enumerate(level_matches):
                        if match is not None:
                            original_position = owned[owned_position][0]
                            row = _row_without_geometry(match.row, shape_hashes)
                            if len(match.candidate_loc_ids) > 1:
                                row["__covering_loc_ids"] = list(match.candidate_loc_ids)
                            matches[original_position][level] = row

        layout = _layout_manifest(country)
        country_hash = selected_country_hash(country, layout)
        selected_source_years = layout.get("source_years_by_level") or {}
        from .snapshot_shape_counts import SNAPSHOTS
        snapshot = SNAPSHOTS.get(layout.get("representation_fingerprint"), {})
        if snapshot.get("scope") != country:
            snapshot = {}
        outputs: list[dict[str, Any]] = []
        missing_identity_ids: set[str] = set()
        for levels in matches:
            if not levels:
                continue
            deepest = levels[max(levels)]
            for level in range(int(deepest.get("admin_level", 0)) + 1):
                loc_id = str(deepest.get(f"admin_{level}_loc_id") or "").strip()
                if loc_id and not any(str(row.get("loc_id") or "") == loc_id for row in levels.values()):
                    missing_identity_ids.add(loc_id)

        identities: dict[str, dict[str, Any]] = {}
        if missing_identity_ids:
            for row in _identity_rows(connection, root / "admin_0_3.parquet", sorted(missing_identity_ids)):
                identities[str(row.get("loc_id") or "")] = row
            remaining = missing_identity_ids - set(identities)
            by_owner_ids: dict[str, list[str]] = {}
            for loc_id in remaining:
                parts = loc_id.split("-")
                if len(parts) >= 2:
                    by_owner_ids.setdefault("-".join(parts[:2]), []).append(loc_id)
            for owner, loc_ids in by_owner_ids.items():
                path = root / "deep" / f"{owner}.parquet"
                if is_cloud_mode() or path.is_file():
                    for row in _identity_rows(connection, path, loc_ids):
                        identities[str(row.get("loc_id") or "")] = row

        for levels in matches:
            geometry_review = _geometry_review({
                level: row.get("__covering_loc_ids", [str(row.get("loc_id") or "")])
                for level, row in levels.items()
            }, levels.values())
            for row in levels.values():
                row.pop("__covering_loc_ids", None)
            ordered = [levels[level] for level in sorted(levels)]
            if ordered:
                deepest = ordered[-1]
                for level in range(int(deepest.get("admin_level", 0)) + 1):
                    loc_id = str(deepest.get(f"admin_{level}_loc_id") or "").strip()
                    if loc_id and not any(str(row.get("loc_id") or "") == loc_id for row in ordered):
                        identity = identities.get(loc_id)
                        if identity is not None:
                            ordered.append(dict(identity, identity_only=True))
                ordered.sort(key=lambda row: int(row.get("admin_level", 0)))
            if country_hash and ordered and ordered[0].get("loc_id") == country and not ordered[0].get("geometry_hash"):
                ordered[0]["geometry_hash"] = country_hash
            if snapshot:
                for row in ordered:
                    level = int(row["admin_level"])
                    if level == 0 and row["loc_id"] == country and not row.get("geometry_hash"):
                        row["geometry_hash"] = snapshot["country_hash"]
                    if not row.get("identity_only") and snapshot["vintages"][level]:
                        row["source_vintage"] = snapshot["vintages"][level]
            outputs.append({
                "country": country,
                "snapshot_levels": [i for i, count in enumerate(snapshot.get("counts", ())) if i >= 4 and count],
                "stack": ordered,
                "matched": ordered[-1] if ordered else None,
                "query_layout": True,
                "selected_source_years": selected_source_years,
                **({"geometry_review": geometry_review} if geometry_review else {}),
            })
        return outputs
    finally:
        connection.close()


def load_rows_by_loc_ids(iso3: str, loc_ids: list[str], columns: list[str] | None = None) -> pd.DataFrame:
    """Load exact rows from an admitted country query layout.

    This is the shape-fetch counterpart to :func:`resolve_point`.  Keeping it
    on the same layout seam lets ``get_geometry`` retrieve the loc_id returned
    by point resolution without falling back to a legacy country bank.
    """
    iso3 = str(iso3 or "").strip().upper()
    requested = list(dict.fromkeys(str(value).strip() for value in loc_ids if str(value).strip()))
    if not requested or not layout_available(iso3):
        return pd.DataFrame()
    projection = list(dict.fromkeys(["loc_id", *(columns or [])]))
    # columns=None takes the Arrow full-row path below, so no SQL projection.
    root = layout_root(iso3)
    manifest = _layout_manifest(iso3)
    route_spec = manifest.get("route_index") or {}
    route_index_required = bool(route_spec.get("path") == ROUTE_INDEX_NAME)
    route_rows: dict[str, tuple[int, str]] = {}
    route_path = root / ROUTE_INDEX_NAME
    if route_index_required or route_path.is_file():
        route_connection = lease_query_connection()
        try:
            rows = point_queries.read_route_rows(route_connection, route_path, requested)
            route_rows = {
                str(loc_id): (int(admin_level), "" if pd.isna(owner) else str(owner))
                for loc_id, admin_level, owner in zip(
                    rows["loc_id"], rows["admin_level"], rows["admin_1_loc_id"],
                )
            }
        except Exception:
            if route_index_required:
                return pd.DataFrame()
            route_rows = {}
        finally:
            route_connection.close()
    requests_by_path: dict[Path, dict[int, list[str]]] = {}
    for loc_id in requested:
        route = route_rows.get(loc_id)
        if route is not None:
            admin_level, owner_loc_id = route
        elif route_index_required:
            # A modern layout's explicit routing table is authoritative. An
            # unknown ID must not be guessed from punctuation.
            continue
        else:
            parts = loc_id.split("-")
            admin_level = len(parts) - 1
            owner_loc_id = "-".join(parts[:2])
        if admin_level <= 3:
            path = root / "admin_0_3.parquet"
        else:
            path = root / "deep" / f"{owner_loc_id}.parquet"
        requests_by_path.setdefault(path, {}).setdefault(admin_level, []).append(loc_id)
    connection = lease_query_connection()
    try:
        frames = []
        for path, requests_by_level in requests_by_path.items():
            if not path.is_file() and not is_cloud_mode():
                continue
            for admin_level, path_loc_ids in sorted(requests_by_level.items()):
                if columns is None:
                    # Full-fidelity Admin0 may be a single >256 MB WKB value, so
                    # the Arrow reader serves it. The full row is the response:
                    # get_selection_geometries ->
                    # df_to_geojson sends every property to /geometry/selection.
                    frame = point_queries.read_exact_shape_rows_arrow(path, admin_level, path_loc_ids)
                else:
                    frame = point_queries.read_spine_rows(
                        connection, path, admin_level, path_loc_ids, projection,
                    )
                    # A republished shard can retain its original source path.
                    # Authorize metadata against the selected file actually read.
                    if ("geometry_bank" in projection and not frame.empty
                            and path.is_relative_to(DATA_ROOT)):
                        relative = path.relative_to(DATA_ROOT)
                        if relative.parts[:4] == ("geometry", "units", iso3, "releases"):
                            frame["geometry_bank"] = relative.as_posix()
                if not frame.empty:
                    frames.append(frame)
        if not frames:
            return pd.DataFrame()
        result = pd.concat(frames, ignore_index=True).drop_duplicates(subset=["loc_id"], keep="first")
        order = {loc_id: index for index, loc_id in enumerate(requested)}
        result["_requested_order"] = result["loc_id"].map(order)
        return result.sort_values("_requested_order").drop(columns=["_requested_order"]).reset_index(drop=True)
    finally:
        connection.close()


def admin0_inline_geometry_bytes(iso3: str) -> int:
    """Estimate the largest Admin0 WKB row group before constructing GeoJSON."""
    return point_queries.read_admin0_inline_geometry_bytes(
        layout_root(iso3) / "admin_0_3.parquet"
    )


def load_route_rows_by_loc_ids(iso3: str, loc_ids: list[str]) -> pd.DataFrame:
    """Resolve admin identities from the compact country route index only.

    Identification and joins need existence, level, and deep-shard ownership;
    they do not need to reopen polygon banks.  The route index is part of the
    admitted query-layout closure and is authoritative for modern layouts.
    """
    country = str(iso3 or "").strip().upper()
    requested = list(dict.fromkeys(
        str(value).strip() for value in loc_ids if str(value).strip()
    ))
    if not requested or not layout_available(country):
        return pd.DataFrame(columns=["loc_id", "admin_level", "admin_1_loc_id"])
    route_path = layout_root(country) / ROUTE_INDEX_NAME
    manifest = _layout_manifest(country)
    route_required = bool((manifest.get("route_index") or {}).get("path") == ROUTE_INDEX_NAME)
    if not route_required and not route_path.is_file() and not is_cloud_mode():
        return pd.DataFrame(columns=["loc_id", "admin_level", "admin_1_loc_id"])
    connection = lease_query_connection()
    try:
        frame = point_queries.read_route_rows(connection, route_path, requested)
        if frame.empty:
            return frame
        order = {loc_id: index for index, loc_id in enumerate(requested)}
        frame["_requested_order"] = frame["loc_id"].map(order)
        return frame.sort_values("_requested_order").drop(
            columns=["_requested_order"]
        ).reset_index(drop=True)
    except Exception:
        return pd.DataFrame(columns=["loc_id", "admin_level", "admin_1_loc_id"])
    finally:
        connection.close()


def query_descendant_scope(
    iso3: str,
    parent_loc_id: str,
    target_admin_level: int,
    *,
    bbox: tuple[float, float, float, float] | None = None,
    limit: int | None = 100,
    offset: int = 0,
    count_only: bool = False,
) -> dict[str, Any] | None:
    """Page descendants with one scan of the authoritative geometry bank.

    The route index identifies the parent's level and Admin1 owner. The actual
    result query then touches exactly one geometry Parquet: the national
    Admin0-3 bank, or one Admin1-owned deep bank. Country-wide deep requests
    deliberately return ``None`` because they span multiple physical banks.
    """
    country = str(iso3 or "").strip().upper()
    parent = str(parent_loc_id or "").strip()
    target = int(target_admin_level)
    if not parent or not layout_available(country):
        return None

    root = layout_root(country)
    route_path = root / ROUTE_INDEX_NAME
    connection = lease_query_connection()
    try:
        route = point_queries.read_route_rows(connection, route_path, [parent])
        if route.empty:
            return {"rows": [], "total_count": 0, "single_bank": True}
        parent_level = int(route["admin_level"].iloc[0])
        owner_value = route["admin_1_loc_id"].iloc[0]
        owner = "" if pd.isna(owner_value) else str(owner_value).strip()
        if target <= parent_level:
            return {"rows": [], "total_count": 0, "single_bank": True}
        if target <= 3:
            bank_path = root / "admin_0_3.parquet"
        elif parent_level >= 1 and owner:
            bank_path = root / "deep" / f"{owner}.parquet"
        else:
            return None
        if not is_cloud_mode() and not bank_path.is_file():
            return {"rows": [], "total_count": 0, "single_bank": True}

        ancestry_column = f"admin_{parent_level}_loc_id"
        page_limit = None if limit is None else max(0, int(limit))
        if count_only or page_limit == 0:
            total = point_queries.count_descendants(
                connection, bank_path, ancestry_column, target, parent, bbox,
            )
            return {"rows": [], "total_count": total, "single_bank": True}

        page_offset = max(0, int(offset))
        frame = point_queries.read_descendant_page(
            connection, bank_path, ancestry_column, target, parent,
            bbox=bbox, limit=page_limit, offset=page_offset,
        )
        if frame.empty:
            # OFFSET beyond the final row loses the window count; use one small
            # count query only for that uncommon pagination edge case.
            total = 0
            if page_offset:
                total = point_queries.count_descendants(
                    connection, bank_path, ancestry_column, target, parent, bbox,
                )
            return {"rows": [], "total_count": total, "single_bank": True}
        total = int(frame["__total_count"].iloc[0])
        rows = frame.drop(columns=["__total_count"]).to_dict("records")
        return {"rows": rows, "total_count": total, "single_bank": True}
    finally:
        connection.close()
