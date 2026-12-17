"""Read the Admin 0 WKB digest from the selected shallow output."""
import re

from contracts.geometry_facts import legacy_fact


def selected_country_hash(country, layout):
    rows = [row for row in layout.get("outputs") or [] if row.get("path") == "admin_0_3.parquet"]
    if len(rows) != 1 or layout.get("country_code", country) != country:
        return None
    row = rows[0]
    pin = row.get("sha256")
    if not re.fullmatch("[a-f0-9]{64}", pin or "") or row.get("country_loc_id", country) != country:
        return None
    value = row.get("country_hash", legacy_fact("country_hashes", pin))
    return value if re.fullmatch("[a-f0-9]{64}", value or "") else None
