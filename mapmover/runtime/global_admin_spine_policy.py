"""Admission rules for administrative results from the Global fallback."""

import re


# Scope holds to the actual source product encoded in Global IDs.
# Do not suppress national Detail layers or unrelated future editions.
DISTRICT_HOLDS = {
    "COG-ADM2-1427508": "District names in this source disagree with their locations. "
                        "Only country and region matches are available.",
}


def district_product(loc_id):
    match = re.fullmatch(r"([A-Z]{3})-G1[0-9]+B[0-9]+-G2([0-9]+)B[0-9]+", loc_id)
    return f"{match[1]}-ADM2-{match[2]}" if match else None


def district_sources(catalog):
    return {row["source_product"]: row.get("source_vintage")
            for bank in catalog.get("geometry_banks") or [] if bank.get("bank_id") == "global_admin2"
            for row in bank.get("source_licenses") or [] if row.get("source_product")}


def district_metadata(loc_id, sources):
    product = district_product(loc_id)
    if not product:
        return {}
    vintage = str(sources.get(product) or "")
    return {**({"source_product": product} if product in sources else {}),
            **({"source_year": int(vintage)} if re.fullmatch(r"[0-9]{4}", vintage) else {}),
            "source_note": ("District source year unavailable. " if not re.fullmatch(r"[0-9]{4}", vintage) else "")
                           + "Boundary quality varies by source. Check the edition before joining data."}


def admitted_admin_match(baseline_loc_id: str, admin_level: int) -> bool:
    """Exclude confirmed nonadministrative Global levels from admin results."""
    # All 76 Global Canada ADM2 shapes are economic regions. Even seven
    # translated IDs are not evidence of census-division containment.
    return admin_level != 2 or (not baseline_loc_id.startswith("CAN-")
                                and district_product(baseline_loc_id) not in DISTRICT_HOLDS)


# Global results retain their source IDs; country scopes use country IDs.
GLOBAL_ADMIN2_SYSTEMS = {
    "geometry_source": "GeoBoundaries Admin 2",
    "country_source": "country-pack Admin 2",
    "relationship": "The two Admin 2 systems can define different areas. A shared Admin 2 label does not make their boundaries interchangeable.",
}


def global_admin_display_name(value: object) -> str:
    """Repair a reversible UTF-8 misdecode in a published Global label."""
    name = str(value)
    if not any(marker in name for marker in ("Ã", "Â", "â")):
        return name
    for encoding in ("cp1252", "latin1"):
        try:
            repaired = name.encode(encoding).decode("utf-8")
        except UnicodeError:
            continue
        if repaired.isprintable() and "\ufffd" not in repaired:
            return repaired
    return name
