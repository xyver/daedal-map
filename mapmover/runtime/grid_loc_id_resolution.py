from __future__ import annotations

import json
import math
from typing import Any

import pandas as pd
from shapely.geometry import Point, box, shape
from shapely.geometry.base import BaseGeometry
from shapely.strtree import STRtree

from ..foundation_helpers import load_reference_json
from .admin_hierarchy import infer_admin_level_from_loc_id
from .geography_reference import classify_loc_id_family, derive_eurostat_geo_level

_WATER_BODY_CODES_CACHE: dict[str, str] | None = None


def load_water_body_codes() -> dict[str, str]:
    """Load shared X-prefix water body loc_id codes."""
    global _WATER_BODY_CODES_CACHE
    if _WATER_BODY_CODES_CACHE is not None:
        return _WATER_BODY_CODES_CACHE
    payload = load_reference_json("water_body_codes.json")
    codes = {}
    if isinstance(payload, dict):
        all_codes = payload.get("all_codes")
        if isinstance(all_codes, dict):
            for key, value in all_codes.items():
                code = str(key or "").strip().upper()
                label = str(value or "").strip()
                if code:
                    codes[code] = label or code
    _WATER_BODY_CODES_CACHE = codes
    return codes

def classify_grid_target_loc_id(loc_id: str | None) -> str | None:
    value = str(loc_id or "").strip()
    if not value:
        return None
    family = classify_loc_id_family(value)
    if family == "water_body":
        return "water_body"
    if family == "marine_eez":
        return "marine_eez"
    if family == "regional_base":
        return derive_eurostat_geo_level(value)
    admin_level = infer_admin_level_from_loc_id(value)
    if admin_level is not None:
        return f"admin_{admin_level}"
    return None


def _coerce_geometry(value: Any) -> BaseGeometry | None:
    if value is None:
        return None
    if isinstance(value, BaseGeometry):
        return value
    if isinstance(value, (list, tuple)) and len(value) == 4:
        west, south, east, north = value
        return box(float(west), float(south), float(east), float(north))
    if isinstance(value, dict):
        geom_type = str(value.get("type") or "").strip()
        if geom_type:
            return shape(value)
        bbox_value = value.get("bbox")
        if isinstance(bbox_value, (list, tuple)) and len(bbox_value) == 4:
            return _coerce_geometry(bbox_value)
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        if text.startswith("{"):
            try:
                return _coerce_geometry(json.loads(text))
            except Exception:
                return None
    return None


def _row_geometry(row: dict[str, Any]) -> BaseGeometry | None:
    geometry = _coerce_geometry(row.get("geometry"))
    if geometry is not None:
        return geometry
    bbox_value = row.get("bbox")
    geometry = _coerce_geometry(bbox_value)
    if geometry is not None:
        return geometry
    west = row.get("west", row.get("min_lon", row.get("bbox_min_lon")))
    south = row.get("south", row.get("min_lat", row.get("bbox_min_lat")))
    east = row.get("east", row.get("max_lon", row.get("bbox_max_lon")))
    north = row.get("north", row.get("max_lat", row.get("bbox_max_lat")))
    if None not in {west, south, east, north}:
        return box(float(west), float(south), float(east), float(north))
    return None


def _normalize_feature_rows(
    rows: list[dict[str, Any]],
    *,
    id_field: str,
    loc_id_field: str | None = None,
    validate_loc_ids: bool = False,
    require_unique_ids: bool = False,
) -> list[dict[str, Any]]:
    normalized: list[dict[str, Any]] = []
    seen_ids: set[str] = set()
    for row in rows:
        if not isinstance(row, dict):
            continue
        feature_id = str(row.get(id_field) or "").strip()
        if not feature_id:
            continue
        if require_unique_ids and feature_id in seen_ids:
            raise ValueError(f"Duplicate {id_field}: {feature_id}")
        geometry = _row_geometry(row)
        if geometry is None or geometry.is_empty:
            continue
        if not geometry.is_valid:
            raise ValueError(f"Invalid geometry for {id_field}: {feature_id}")
        record = dict(row)
        record[id_field] = feature_id
        record["_geometry"] = geometry
        record["_geometry_area"] = float(geometry.area)
        if loc_id_field:
            loc_id = str(row.get(loc_id_field) or "").strip()
            if not loc_id:
                continue
            record[loc_id_field] = loc_id
            if validate_loc_ids and classify_grid_target_loc_id(loc_id) is None:
                raise ValueError(f"Unsupported target loc_id: {loc_id}")
        normalized.append(record)
        seen_ids.add(feature_id)
    return normalized


def build_grid_target_overlaps(
    cell_rows: list[dict[str, Any]],
    target_rows: list[dict[str, Any]],
    *,
    cell_id_field: str = "cell_id",
    target_loc_id_field: str = "loc_id",
    area_method: str = "planar",
) -> pd.DataFrame:
    """
    Compute cell-to-target overlap weights from supplied geometries or bboxes.

    Cells and targets may use:
    - `geometry`: shapely geometry, GeoJSON dict, or GeoJSON string
    - `bbox`: [west, south, east, north]
    - explicit bounds fields such as `west/south/east/north`
    """
    area_method = str(area_method or "planar").strip().lower()
    if area_method not in {"planar", "geodesic"}:
        raise ValueError("area_method must be 'planar' or 'geodesic'")
    geod = None
    if area_method == "geodesic":
        try:
            from pyproj import Geod
        except ImportError as exc:
            raise RuntimeError("pyproj is required for geodesic overlap areas") from exc
        geod = Geod(ellps="WGS84")

    def measured_area(geometry: BaseGeometry) -> float:
        if geod is None:
            return float(geometry.area)
        area, _ = geod.geometry_area_perimeter(geometry)
        return abs(float(area))

    cells = _normalize_feature_rows(
        cell_rows,
        id_field=cell_id_field,
        require_unique_ids=True,
    )
    targets = _normalize_feature_rows(
        target_rows,
        id_field=target_loc_id_field,
        loc_id_field=target_loc_id_field,
        validate_loc_ids=True,
    )
    if not cells or not targets:
        return pd.DataFrame(
            columns=[
                cell_id_field,
                target_loc_id_field,
                "target_kind",
                "overlap_area",
                "cell_fraction",
                "target_fraction",
            ]
        )

    target_geometries = [row["_geometry"] for row in targets]
    tree = STRtree(target_geometries)
    records: list[dict[str, Any]] = []

    for cell in cells:
        cell_geom = cell["_geometry"]
        cell_area = measured_area(cell_geom)
        if cell_area <= 0.0:
            continue
        for match in tree.query(cell_geom):
            if isinstance(match, (int, pd.api.extensions.ExtensionArray)) or hasattr(match, "__index__"):
                target = targets[int(match)]
                candidate = target["_geometry"]
            else:
                candidate = match
                target = next((row for row in targets if row["_geometry"].equals(candidate)), None)
                if target is None:
                    continue
            if not cell_geom.intersects(candidate):
                continue
            intersection = cell_geom.intersection(candidate)
            if intersection.is_empty:
                continue
            overlap_area = measured_area(intersection)
            if overlap_area <= 0.0:
                continue
            target_area = measured_area(candidate)
            records.append(
                {
                    cell_id_field: cell[cell_id_field],
                    target_loc_id_field: target[target_loc_id_field],
                    "target_kind": classify_grid_target_loc_id(target[target_loc_id_field]),
                    "overlap_area": overlap_area,
                    "cell_fraction": overlap_area / cell_area if cell_area > 0 else None,
                    "target_fraction": overlap_area / target_area if target_area > 0 else None,
                }
            )

    return pd.DataFrame.from_records(records)


def _resolve_metric_aggregation(metric: str, aggregation_method: str, metric_aggregations: dict[str, str] | None) -> str:
    if metric_aggregations and metric in metric_aggregations:
        return str(metric_aggregations[metric]).strip().lower()
    return str(aggregation_method or "area_weighted_mean").strip().lower()


def _weighted_quantile(values: pd.Series, weights: pd.Series, quantile: float) -> float | None:
    if values.empty or weights.empty:
        return None
    q = float(quantile)
    if math.isnan(q):
        return None
    q = max(0.0, min(1.0, q))
    ordered = pd.DataFrame({"value": values.astype(float), "weight": weights.astype(float)})
    ordered = ordered.replace([float("inf"), float("-inf")], pd.NA).dropna()
    ordered = ordered.loc[ordered["weight"] > 0].sort_values("value").reset_index(drop=True)
    if ordered.empty:
        return None
    cumulative = ordered["weight"].cumsum()
    threshold = q * float(ordered["weight"].sum())
    match = ordered.loc[cumulative >= threshold, "value"]
    if match.empty:
        return float(ordered["value"].iloc[-1])
    return float(match.iloc[0])


def aggregate_grid_to_loc_ids(
    cell_rows: list[dict[str, Any]],
    overlap_rows: pd.DataFrame | list[dict[str, Any]],
    *,
    metric_columns: list[str],
    time_columns: list[str] | None = None,
    cell_id_field: str = "cell_id",
    target_loc_id_field: str = "loc_id",
    aggregation_method: str = "area_weighted_mean",
    metric_aggregations: dict[str, str] | None = None,
    metric_stats: dict[str, list[str]] | None = None,
    nodata_policy: str = "exclude",
) -> pd.DataFrame:
    """
    Aggregate cell metrics to loc_ids using overlap-derived cell fractions.

    Mean-like metrics are weighted by `cell_fraction`.
    Count/sum metrics should be pre-expressed at the cell level and use the
    same weighting so partial cell overlap contributes proportionally.
    """
    nodata_policy = str(nodata_policy or "exclude").strip().lower()
    if nodata_policy not in {"exclude", "propagate"}:
        raise ValueError("nodata_policy must be 'exclude' or 'propagate'")
    time_columns = list(time_columns or [])
    cells_df = pd.DataFrame(cell_rows).copy()
    if cells_df.empty:
        columns = [target_loc_id_field, *time_columns, *metric_columns]
        return pd.DataFrame(columns=columns)
    overlaps_df = pd.DataFrame(overlap_rows).copy()
    if overlaps_df.empty:
        columns = [target_loc_id_field, *time_columns, *metric_columns]
        return pd.DataFrame(columns=columns)

    fractions = pd.to_numeric(overlaps_df["cell_fraction"], errors="coerce")
    if fractions.isna().any() or (~fractions.map(math.isfinite)).any():
        raise ValueError("cell_fraction must contain finite numbers")
    if (fractions < 0).any():
        raise ValueError("cell_fraction must not contain negative values")
    overlaps_df["cell_fraction"] = fractions

    merged = overlaps_df.merge(cells_df, on=cell_id_field, how="inner")
    if merged.empty:
        columns = [target_loc_id_field, *time_columns, *metric_columns]
        return pd.DataFrame(columns=columns)

    group_cols = [target_loc_id_field, *time_columns]
    out_rows: list[dict[str, Any]] = []
    for group_key, group in merged.groupby(group_cols, dropna=False):
        if not isinstance(group_key, tuple):
            group_key = (group_key,)
        row = {col: group_key[idx] for idx, col in enumerate(group_cols)}
        weight_sum = pd.to_numeric(group["cell_fraction"], errors="coerce").fillna(0.0).sum()
        row["weight_sum"] = float(weight_sum)
        row["source_cell_count"] = int(group[cell_id_field].nunique())
        for metric in metric_columns:
            weights = pd.to_numeric(group["cell_fraction"], errors="coerce").fillna(0.0)
            mode = _resolve_metric_aggregation(metric, aggregation_method, metric_aggregations)
            categorical = mode in {"majority", "weighted_mode", "categorical_majority"}
            raw_values = group[metric]
            values = raw_values if categorical else pd.to_numeric(raw_values, errors="coerce")
            valid = values.notna() & (weights > 0)
            valid_weight_sum = float(weights[valid].sum())
            positive_weight_sum = float(weights[weights > 0].sum())
            row[f"{metric}__valid_weight_sum"] = valid_weight_sum
            row[f"{metric}__coverage_fraction"] = (
                valid_weight_sum / positive_weight_sum if positive_weight_sum > 0 else 0.0
            )
            if not valid.any():
                row[metric] = None
                continue
            if nodata_policy == "propagate" and valid_weight_sum < positive_weight_sum:
                row[metric] = None
                continue
            valid_values = values[valid]
            valid_weights = weights[valid]
            if mode in {"area_weighted_mean", "weighted_mean", "mean"}:
                weighted_total = float((valid_values * valid_weights).sum())
                denom = float(valid_weights.sum())
                row[metric] = weighted_total / denom if denom > 0 else None
            elif mode in {"weighted_sum", "sum"}:
                row[metric] = float((valid_values * valid_weights).sum())
            elif mode == "max":
                row[metric] = float(valid_values.max())
            elif mode == "min":
                row[metric] = float(valid_values.min())
            elif categorical:
                totals: dict[str, float] = {}
                originals: dict[str, Any] = {}
                for value, weight in zip(valid_values.tolist(), valid_weights.tolist()):
                    key = str(value)
                    totals[key] = totals.get(key, 0.0) + float(weight)
                    originals.setdefault(key, value)
                winner = sorted(totals, key=lambda key: (-totals[key], key))[0]
                row[metric] = originals[winner]
            else:
                raise ValueError(f"Unsupported aggregation mode for {metric}: {mode}")
            requested_stats = [str(stat or "").strip().lower() for stat in (metric_stats or {}).get(metric, []) if str(stat or "").strip()]
            for stat_name in requested_stats:
                stat_col = f"{metric}__{stat_name}"
                if stat_name == "min":
                    row[stat_col] = float(valid_values.min())
                elif stat_name == "max":
                    row[stat_col] = float(valid_values.max())
                elif stat_name in {"p05", "p5", "q05", "q5"}:
                    row[stat_col] = _weighted_quantile(valid_values, valid_weights, 0.05)
                elif stat_name in {"p50", "median", "q50"}:
                    row[stat_col] = _weighted_quantile(valid_values, valid_weights, 0.5)
                elif stat_name in {"p95", "q95"}:
                    row[stat_col] = _weighted_quantile(valid_values, valid_weights, 0.95)
                else:
                    raise ValueError(f"Unsupported metric stat for {metric}: {stat_name}")
        out_rows.append(row)
    return pd.DataFrame(out_rows)


