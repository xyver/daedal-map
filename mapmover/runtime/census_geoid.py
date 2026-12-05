"""Pure conversion of US Census GEOIDs to maintained loc_id forms."""

from __future__ import annotations

from typing import Any


US_STATE_FIPS_TO_ABBR = {
    "01": "AL", "02": "AK", "04": "AZ", "05": "AR", "06": "CA",
    "08": "CO", "09": "CT", "10": "DE", "11": "DC", "12": "FL",
    "13": "GA", "15": "HI", "16": "ID", "17": "IL", "18": "IN",
    "19": "IA", "20": "KS", "21": "KY", "22": "LA", "23": "ME",
    "24": "MD", "25": "MA", "26": "MI", "27": "MN", "28": "MS",
    "29": "MO", "30": "MT", "31": "NE", "32": "NV", "33": "NH",
    "34": "NJ", "35": "NM", "36": "NY", "37": "NC", "38": "ND",
    "39": "OH", "40": "OK", "41": "OR", "42": "PA", "44": "RI",
    "45": "SC", "46": "SD", "47": "TN", "48": "TX", "49": "UT",
    "50": "VT", "51": "VA", "53": "WA", "54": "WV", "55": "WI",
    "56": "WY", "60": "AS", "66": "GU", "69": "MP", "72": "PR",
    "78": "VI",
}


def census_geoid_level(value: Any) -> str | None:
    text = str(value or "").strip()
    if not text.isdigit() or text[:2] not in US_STATE_FIPS_TO_ABBR:
        return None
    return {2: "admin_1", 5: "admin_2", 11: "admin_3", 12: "admin_4", 15: "admin_5"}.get(len(text))


def census_geoid_to_loc_id(value: Any) -> str | None:
    text = str(value or "").strip()
    level = census_geoid_level(text)
    if not level:
        return None
    state = US_STATE_FIPS_TO_ABBR[text[:2]]
    if level == "admin_1":
        return f"USA-{state}"
    county = text[2:5]
    if level == "admin_2":
        return f"USA-{state}-{county}"
    tract = text[5:11]
    if level == "admin_3":
        return f"USA-{state}-{county}-{tract}"
    block_group = text[11]
    if level == "admin_4":
        return f"USA-{state}-{county}-{tract}-{block_group}"
    return f"USA-{state}-{county}-{tract}-{block_group}-{text[11:15]}"
