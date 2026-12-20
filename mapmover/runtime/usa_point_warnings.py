"""Census tract and surveyed boundary context for USA point results."""

import re

from pyproj import Geod


_TRACT_ID = re.compile(r"USA-[A-Z]{2}-[0-9]{3}-([0-9]{4})[0-9]{2}")
_TRACT_CRITERIA = "https://www.govinfo.gov/content/pkg/FR-2018-11-13/html/2018-24567.htm"
_TRACT_CRITERIA_2010 = "https://www.govinfo.gov/content/pkg/FR-2008-03-14/html/E8-5076.htm"
_FOUR_CORNERS_SOURCE = "https://www.ngs.noaa.gov/INFO/fourcorners.shtml"
# Approximate WGS84 position of NGS station AD9256, in longitude/latitude order.
_FOUR_CORNERS = (-109.04517, 36.99897)
_FOUR_CORNERS_PROXIMITY_M = 100
_GEOD = Geod(ellps="WGS84")


def usa_point_warnings(point: dict, stack: list[dict], matched: dict) -> list[dict]:
    warnings = []
    seen = set()
    for row in [*stack, matched]:
        if str(row.get("admin_level")) not in {"3", "admin_3"}:
            continue
        loc_id = row.get("loc_id")
        match = _TRACT_ID.fullmatch(str(loc_id or ""))
        if not match or loc_id in seen:
            continue
        seen.add(loc_id)
        tract_number = int(match[1])
        source_year = row.get("source_year")
        source_url = _TRACT_CRITERIA_2010 if isinstance(source_year, int) and source_year < 2020 else _TRACT_CRITERIA
        if 9950 <= tract_number <= 9989:
            warnings.append({
                "code": "water_only_census_tract",
                "loc_id": loc_id,
                "message": "The Census Bureau reserves this tract number range for coverage of large water bodies. "
                           "Treat the match as a statistical water-area assignment.",
                "source_url": source_url,
            })
        elif 9900 <= tract_number <= 9999:
            warnings.append({
                "code": "possible_water_only_census_tract",
                "loc_id": loc_id,
                "message": "Check this 99xx tract's land and water area in the selected Census edition "
                           "before treating it as a residential tract.",
                "source_url": source_url,
            })
        elif 9800 <= tract_number <= 9899:
            warnings.append({
                "code": "possible_special_use_census_tract",
                "loc_id": loc_id,
                "message": "This 98xx tract may be a special-use tract with little or no residential population. "
                           "Check its designation in the selected Census edition.",
                "source_url": source_url,
            })
    if point.get("lon") is not None and point.get("lat") is not None:
        _, _, distance = _GEOD.inv(*_FOUR_CORNERS, point["lon"], point["lat"])
        if distance <= _FOUR_CORNERS_PROXIMITY_M:
            warnings.append({
                "code": "near_four_corners_monument",
                "message": "This point is within about 100 meters of the surveyed Four Corners Monument, "
                           "the legal meeting point of Arizona, Colorado, New Mexico, and Utah. "
                           "The returned state reflects the selected boundary polygons.",
                "source_url": _FOUR_CORNERS_SOURCE,
            })
    return warnings
