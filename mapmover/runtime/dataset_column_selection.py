"""Fast structural selection of geography columns in a dataset profile.

This module does not open identity, reference, graph, or geometry artifacts.
The selected identifier column is verified separately by
``identify_reference_system`` in a declared country scope.
"""

from __future__ import annotations

import re
import unicodedata
from typing import Any, Callable


_AXIS_TOKENS = {"latitude", "lat", "longitude", "lon", "lng", "long"}
_UNITS = ("country", "state", "province", "county", "municipality", "municipio", "commune", "city",
          "district", "region", "place", "locality", "ward", "borough", "parish", "tract",
          "township", "suburb", "watershed", "territory", "department", "canton", "municipal",
          "location", "geography", "admin", "censusblock", "blockgroup", "censustract")
# A modifier must describe the role of a field, never a statistic or a file.
_ROLE = r"(?:home|work|workplace|residence|origin|destination|birth|mailing|shipping|billing|primary|secondary|source|target|current|previous|customer|office|site|school|facility|registered)"
_VINTAGE = r"(?:19|20)[0-9]{2}"


def _header(name: Any) -> str:
    text = unicodedata.normalize("NFKD", str(name or ""))
    text = "".join(c for c in text if not unicodedata.combining(c))
    text = re.sub(r"([A-Z]+)([A-Z][a-z])", r"\1_\2", text)
    text = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", text)
    return re.sub(r"[^a-z0-9]+", "_", text.lower()).strip("_")


def geography_header(name: Any) -> str:
    """Canonical field stem shared with reference-system scoring."""
    token = _header(name).replace("_", "")
    token = re.sub(rf"^(?:{_ROLE}|{_VINTAGE}){{1,3}}", "", token)
    token = re.sub(rf"(?:{_ROLE}|{_VINTAGE}){{1,3}}$", "", token)
    token = re.sub(r"(fips|geoid)(?:code|id)$", r"\1", token)
    token = re.sub(r"^(?:codigo|cod)(?=ibge|municipio|estado)", "code", token)
    # Normalize field roles independently of the geographic unit.
    for local, canonical in (("departement", "department"), ("region", "region"),
                             ("commune", "commune"), ("arrondissement", "district"),
                             ("canton", "canton")):
        for prefix, kind in (("nom", "name"), ("libelle", "name"), ("num", "code"),
                             ("numero", "code"), ("code", "code")):
            if token in {prefix + local, local + prefix}:
                return canonical + "_" + kind
    if token in _UNITS:
        return token + "_name"
    # Keep numbered code families intact (ISO3, HUC12, SA2, etc.).
    for unit in _UNITS:
        for kind in ("code", "id", "name", "fips", "geoid"):
            if token in (unit + kind, kind + unit):
                return f"{unit}_{kind}"
    return {"postalcode": "postal_code", "codepostal": "code_postal",
            "zipcode": "zip_code", "locid": "loc_id", "referenceid": "reference_id",
            "daedalmaplocid": "loc_id", "commune": "commune_name"}.get(token, token)


# These are format checks only. They do not assert an identity or an edition.
_OFFICIAL_FORMATS = {
    "ags": ("DEU", r"[0-9]{8}"), "ars": ("DEU", r"[0-9]{12}"),
    "plz": ("DEU", r"[0-9]{5}"), "csduid": ("CAN", r"[0-9]{7}"),
    "cduid": ("CAN", r"[0-9]{4}"), "pruid": ("CAN", r"[0-9]{2}"),
    "dauid": ("CAN", r"[0-9]{8}"), "codeinsee": ("FRA", r"(?:[0-9]{2}|2[AB])[0-9]{3}"),
    "codeibge": ("BRA", r"[0-9]{7}"), "ibgecode": ("BRA", r"[0-9]{7}"),
    "codepostal": ("FRA", r"[0-9]{5}"), "codmun": ("BRA", r"[0-9]{6,7}"),
}


def postal_format_only(header, country):
    return header == "plz" or (country == "DEU" and header in {"postcode", "postal_code"})


def _sample_format(header, country):
    compact = header.replace("_", "")
    # ONS field names carry a geography, optional year and CD suffix.
    # Accept an unfamiliar year-qualified family only with UK scope and
    # corroborating GSS-shaped values. Never infer a country from "CD".
    if (re.fullmatch(r"(?:lad|cty|wd|msoa|lsoa|oa|rgn|ctry)(?:[0-9]{2})?cd", compact)
            or (country == "GBR" and re.fullmatch(r"[a-z]{2,8}(?:[0-9]{2}|20[0-9]{2})cd", compact))):
        return "GBR", r"[A-Z][0-9]{8}"
    if country == "CAN" and re.fullmatch(r"(?:cma|ca|ct|er|ccs|fed|popctr|ada|db|dpl)uid", compact):
        return "CAN", r"[0-9]{2,11}"
    aus = re.fullmatch(r"(sa[1-4]|lga|poa|gccsa|ste|mb)(?:code|maincode|cod)", compact)
    if aus:
        formats = {"sa1": r"(?:[0-9]{7}|[0-9]{11})", "sa2": r"[0-9]{9}",
                   "sa3": r"[0-9]{5}", "sa4": r"[0-9]{3}", "lga": r"[0-9]{5}",
                   "poa": r"[0-9]{4}", "gccsa": r"[0-9][A-Z0-9]{4}",
                   "ste": r"[0-9]", "mb": r"[0-9]{11}"}
        return "AUS", formats[aus[1]]
    if compact in {"postcode", "postalcode"}:
        if country == "CAN":
            return "CAN", r"[ABCEGHJ-NPRSTVXY][0-9][ABCEGHJ-NPRSTVWXYZ][ -]?[0-9][ABCEGHJ-NPRSTVWXYZ][0-9]"
        if country == "GBR":
            return "GBR", r"[A-Z]{1,2}[0-9][A-Z0-9]? ?[0-9][A-Z]{2}"
        if country in {"FRA", "DEU", "ITA", "MEX"}:
            return country, r"[0-9]{5}"
        if country != "USA":
            return "", r"(?=.*[0-9])[A-Z0-9][A-Z0-9 -]{1,11}"
    if compact in {"iso2", "isoalpha2", "iso31661alpha2"}:
        return "", r"[A-Z]{2}"
    if compact in {"isoalpha3", "iso31661alpha3"}:
        return "", r"[A-Z]{3}"
    if compact == "locid":
        return "", r"(?:[A-Z]{3}|GLOBAL|MARINE)(?:-[A-Z0-9]+)*"
    if re.fullmatch(r"huc(?:2|4|6|8|10|12)?", compact):
        width = compact[3:]
        return "USA", (rf"[0-9]{{{width}}}" if width else r"(?:[0-9]{2}){1,6}")
    if re.fullmatch(r"(?:state|county|tract|block|place|blkgrp|zcta5)(?:fp|ce)?[0-9]{2}", compact) or compact in {"statefp", "countyfp", "tractce", "blockce", "placefp", "blkgrpce", "aiannhce"}:
        return "USA", r"[0-9]{1,6}"
    if compact in {"codeofficielgeographique", "cog"}:
        return "FRA", r"(?:[0-9]{2,3}|2[AB]|(?:[0-9]{2}|2[AB])[0-9]{3})"
    if country == "FRA" and header in {"department_code", "commune_code", "region_code"}:
        return "FRA", {"department_code": r"(?:[0-9]{2,3}|2[AB])",
                       "commune_code": _OFFICIAL_FORMATS["codeinsee"][1],
                       "region_code": r"[0-9]{2}"}[header]
    if header == "state_code":
        return country, (r"(?:[A-Z]{2}|[0-9]{2})" if country == "USA" else r"[A-Z0-9][A-Z0-9_-]{1,15}")
    if compact in _OFFICIAL_FORMATS:
        return _OFFICIAL_FORMATS[compact]
    if compact in {"zip", "zipcode", "zcta", "zcta5"} or (country == "USA" and compact in {"postcode", "postalcode"}):
        return "USA", r"[0-9]{5}(?:-[0-9]{4})?"
    if compact in {"iso3", "countrycode"}:
        return "", r"[A-Z]{3}" if compact == "iso3" else r"[A-Z]{2,3}|[0-9]{3}"
    if header.endswith("_fips") or compact == "fips":
        return "USA", {"state_fips": r"[0-9]{2}", "county_fips": r"(?:[0-9]{3}|[0-9]{5})"}.get(
            header, r"(?:[0-9]{2,3}|[0-9]{5})")
    if header.endswith("_geoid") or re.fullmatch(r"geoid(?:[0-9]{2})?", compact):
        return "USA", r"(?:[0-9]{2}|[0-9]{5}|[0-9]{11,12}|[0-9]{15})"
    if header.endswith(("_code", "_id")):
        return "", r"[A-Z0-9][A-Z0-9_-]{1,63}"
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
    """Profile sampled formats without asserting catalog matches."""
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
    axes: dict[tuple[str, str], dict[str, Any] | None] = {}
    for column in clean:
        axis = _axis(column["name"])
        if axis:
            if axis in axes:
                axes[axis] = None
                warnings.append({"code": "ambiguous_coordinate_axis", "column": column["name"],
                                 "message": "Multiple columns describe the same axis. Select the pair explicitly."})
            else:
                axes[axis] = column
    for (kind, stem), latitude in axes.items():
        if kind != "lat" or not latitude or not axes.get(("lon", stem)):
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
        header = geography_header(column["name"])
        rule = _sample_format(header, country)
        values = [v for v in column["values"] if v]
        is_name = header.endswith("_name") and header[:-5] in _UNITS
        if not values:
            continue
        # Offer distinctive values under neutral headers for confirmation.
        # Numeric IDs alone cannot distinguish ZIPs, FIPS, years or amounts.
        if not rule and not is_name:
            if header not in {"id", "key", "code", "area", "geo", "identifier", "geocode"}:
                continue
            if len(set(values)) < 2:
                continue
            if country == "GBR" and all(re.fullmatch(r"[A-Z][0-9]{8}", v, re.I) for v in values):
                rule = ("GBR", r"[A-Z][0-9]{8}")
            elif all(re.fullmatch(r"[A-Z]{3}(?:-[A-Z0-9]+)+", v, re.I) for v in values):
                rule = ("", r"[A-Z]{3}(?:-[A-Z0-9]+)+")
            elif country in {"CAN", "GBR"} and all(re.fullmatch(_sample_format("postal_code", country)[1], v, re.I) for v in values):
                rule = _sample_format("postal_code", country)
            else:
                continue
            warnings.append({"code": "confirm_geographic_column", "column": column["name"],
                             "message": "Values resemble geographic codes. Confirm the column before conversion."})
        rate = 0.0
        if is_name:
            rule = ("", r"(?=.*[^\W\d_])(?!.*(?:://|[.](?:zip|csv|xlsx?|pdf)$)).+")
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
        if postal_format_only(header, country):
            warnings.append({"code": "postal_conversion_unavailable", "header": column["name"],
                             "message": "German postcode format recognized. No PLZ conversion is available. "
                                        "Do not use a matching administrative code. Supply coordinates or a municipality name."})
        if header in {"country_code", "country_name", "iso2", "isoalpha2", "iso31661alpha2"} and any(v.upper() == "NA" for v in values):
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
