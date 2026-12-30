"""Fast structural selection of geography columns in a dataset profile.

This module does not open identity, reference, graph, or geometry artifacts.
The selected identifier column is verified separately by
``identify_reference_system`` in a declared country scope.
"""

from __future__ import annotations

import re
from typing import Any, Callable


_IDENTIFIER_HEADERS = {
    "loc_id", "locid", "daedalmap_loc_id", "geoid", "geoid10", "geoid20",
    "cod_mun", "code_insee", "code_postal",
    "fips", "state_fips", "county_fips", "county_code", "zip", "zip_code", "zipcode",
    "zcta", "zcta5", "postal_code", "postcode", "country_code", "iso3",
    "iso_3", "location_code", "municipality_code", "place_code",
    "admin_code", "admin_id", "region_code", "region_id", "district_code",
    "district_id", "watershed_code", "watershed_id", "huc", "huc8",
    "huc10", "huc12", "aiannhce", "reference_id", "geography_id",
}
_AXIS_TOKENS = {"latitude", "lat", "longitude", "lon", "lng", "long"}
_GEOGRAPHIC_NAME_HEADERS = {"commune", "country_name", "state_name", "province_name", "county_name",
                            "municipality_name", "city_name", "place_name", "district_name"}


def _header(name: Any) -> str:
    split = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", str(name or ""))
    return re.sub(r"[^a-z0-9]+", "_", split.lower()).strip("_")


# These are format checks only. They do not assert an identity or an edition.
_OFFICIAL_FORMATS = {
    "ags": ("DEU", r"[0-9]{8}"), "ars": ("DEU", r"[0-9]{12}"),
    "plz": ("DEU", r"[0-9]{5}"), "csduid": ("CAN", r"[0-9]{7}"),
    "cduid": ("CAN", r"[0-9]{4}"), "pruid": ("CAN", r"[0-9]{2}"),
    "dauid": ("CAN", r"[0-9]{8}"), "codeinsee": ("FRA", r"(?:[0-9]{2}|2[AB])[0-9]{3}"),
    "codepostal": ("FRA", r"[0-9]{5}"), "codmun": ("BRA", r"[0-9]{6,7}"),
}


def _sample_format(header, country):
    compact = header.replace("_", "")
    if re.fullmatch(r"(?:lad|cty|wd|msoa|lsoa|oa|rgn|ctry)(?:[0-9]{2})?cd", compact):
        return "GBR", r"[A-Z][0-9]{8}"
    if compact in _OFFICIAL_FORMATS:
        return _OFFICIAL_FORMATS[compact]
    if compact in {"zip", "zipcode", "zcta", "zcta5"} or (country == "USA" and compact in {"postcode", "postalcode"}):
        return "USA", r"[0-9]{5}(?:-[0-9]{4})?"
    if compact in {"iso3", "countrycode"}:
        return "", r"[A-Z]{3}" if compact == "iso3" else r"[A-Z]{2,3}|[0-9]{3}"
    if compact in {"geoid", "geoid10", "geoid20", "fips", "statefips", "countyfips"}:
        return "USA", r"[0-9]{2,15}"
    return None


def _axis(name: str) -> tuple[str, str] | None:
    parts = _header(name).split("_")
    if parts == ["y"]:
        return "lat", ""
    if parts == ["x"]:
        return "lon", ""
    lat = [part for part in parts if part in {"latitude", "lat"}]
    lon = [part for part in parts if part in {"longitude", "lon", "lng", "long"}]
    if len(lat) + len(lon) != 1:
        return None
    stem = "_".join(part for part in parts if part not in _AXIS_TOKENS)
    return ("lat" if lat else "lon"), stem


def identify_dataset_geography(
    columns: list[dict[str, Any]], *, dataset_context: dict[str, Any] | None = None,
    country_scope: str | None = None, cancelled: Callable[[], bool] | None = None,
) -> dict[str, Any]:
    """Select recognized columns without interpreting their identifier values."""
    del dataset_context
    if not isinstance(columns, list) or not columns:
        return {"ok": False, "status": "invalid_request", "error": {
            "code": "dataset_columns_required", "message": "Supply sampled named columns."}}
    if len(columns) > 64:
        return {"ok": False, "status": "invalid_request", "error": {
            "code": "too_many_columns", "message": "Supply at most 64 columns."}}
    country = str(country_scope or "").strip().upper()
    if country and not re.fullmatch(r"[A-Z]{3}", country):
        return {"ok": False, "status": "invalid_request", "error": {
            "code": "invalid_country_scope", "message": "country_scope must be one ISO3 country."}}
    clean = []
    for raw in columns:
        if not isinstance(raw, dict) or not str(raw.get("name") or "").strip():
            continue
        # Preserve empty rows so axis samples from different records never get paired.
        values = [str(value).strip() if isinstance(value, (str, int, float)) else ""
                  for value in (raw.get("values") or [])[:32]]
        clean.append({"name": str(raw["name"]).strip(), "values": values,
                      "nonempty_count": raw.get("nonempty_count")})
    candidates: list[dict[str, Any]] = []
    warnings = []
    axes: dict[tuple[str, str], dict[str, Any]] = {}
    for column in clean:
        axis = _axis(column["name"])
        if axis:
            axes[axis] = column
    for (kind, stem), latitude in axes.items():
        if kind != "lat" or ("lon", stem) not in axes:
            continue
        longitude = axes[("lon", stem)]
        pairs = []
        reversed_count = 0
        invalid_count = 0
        for raw_lat, raw_lon in zip(latitude["values"], longitude["values"]):
            try:
                lat, lon = float(raw_lat), float(raw_lon)
            except ValueError:
                if raw_lat and raw_lon:
                    invalid_count += 1
                continue
            if -90 <= lat <= 90 and -180 <= lon <= 180:
                pairs.append(f"{lat},{lon}")
            elif -90 <= lon <= 90 and -180 <= lat <= 180:
                reversed_count += 1
            else:
                invalid_count += 1
        if reversed_count or invalid_count:
            warnings.append({
                "code": "possible_swapped_coordinates" if reversed_count else "invalid_coordinate_range",
                "columns": [latitude["name"], longitude["name"]],
                "message": (f"{reversed_count} sample pairs fit only with latitude and longitude reversed. "
                            f"{invalid_count} fit neither order. Check the axes and units before resolving points."),
            })
            continue
        if pairs:
            if all(abs(float(pair.split(",")[1])) <= 90 for pair in pairs):
                warnings.append({"code": "coordinate_order_unverified",
                                 "columns": [latitude["name"], longitude["name"]],
                                 "message": "Both axis orders fit the sampled ranges. Verify the column labels."})
            candidates.append({"id": f"dataset-coordinates-{stem or 'default'}",
                "kind": "coordinates", "header": f"{latitude['name']} + {longitude['name']}",
                "columns": [latitude["name"], longitude["name"]], "sampleValues": pairs,
                "nonempty": len(pairs), "formatMatchRate": round(len(pairs) / max(1, len(latitude["values"])), 6),
                "countryScope": country, "catalog": {"ok": True, "status": "matched",
                    "recommended_binding": {"mode": "coordinates", "columns": [latitude["name"], longitude["name"]]}}})
    for column in clean:
        header = _header(column["name"])
        rule = _sample_format(header, country)
        values = [v for v in column["values"] if v]
        if not values or (not rule and header not in _IDENTIFIER_HEADERS | _GEOGRAPHIC_NAME_HEADERS):
            continue
        is_name = header in _GEOGRAPHIC_NAME_HEADERS
        rate = 0.0
        if rule:
            scope, pattern = rule
            rate = round(sum(bool(re.fullmatch(pattern, v, re.I)) for v in values) / len(values), 6)
            if scope and country and scope != country:
                warnings.append({"code": "header_scope_mismatch", "column": column["name"],
                                 "message": f"This header usually identifies {scope} codes. Confirm the country."})
                continue
            if rate < 1:
                warnings.append({"code": "identifier_format_mismatch", "column": column["name"],
                                 "message": "Some samples do not fit this code format. Check the column and leading zeros."})
                if not rate:
                    continue
        if header in {"country_code", "country_name"} and any(v.upper() == "NA" for v in values):
            warnings.append({"code": "ambiguous_missing_value", "column": column["name"],
                             "message": "NA may mean Namibia or a missing value. Confirm the spreadsheet convention."})
        candidates.append({"id": f"dataset-column-{len(candidates) + 1}",
            "kind": "reference", "header": column["name"], "columns": [column["name"]],
            "sampleValues": list(dict.fromkeys(value for value in column["values"] if value)),
            "nonempty": int(column["nonempty_count"] or len(column["values"])),
            "formatMatchRate": rate, "localConfidence": "", "serverHinted": True,
            "confidenceScore": 0.0, "expectedSystem": "admin_boundary" if is_name else "",
            "expectedLevel": "admin_2" if header == "county_name" else "",
            "countryScope": country, "catalog": {"ok": True, "status": "not_checked",
                "recommended_binding": None}})
    candidates.sort(key=lambda item: (item["kind"] != "coordinates", item["header"].lower()))
    uncertain = any(w.get("column") == candidates[0]["header"] for w in warnings) if candidates else False
    status = "matched" if len(candidates) == 1 and not uncertain else "ambiguous" if candidates else "unmatched"
    return {"ok": True, "status": status, "column_count": len(clean),
        "sample_value_count": sum(len(item["values"]) for item in clean),
        "candidates": candidates,
        "recommended_candidate_id": candidates[0]["id"] if status == "matched" else None,
        "warnings": (warnings if warnings or candidates else [{"code": "geography_column_not_found",
            "message": "Choose the geography column; its header is not recognized."}]),
        "clarification": {"required": status != "matched",
            "reason": "select_geography_column" if status != "matched" else None}}
