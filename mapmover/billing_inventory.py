"""Admin editor inputs from the same catalogs and tools used by hosted calls."""
from contracts.catalog_products import is_paid
from contracts.mcp_surface import build_tool_definitions
from contracts.tool_access import tool_pricing, tool_is_paid_bulk


def billing_inventory(data, geometry, tools=None):
    packs = []
    for row in data.get("packs", []):
        pid = row.get("pack_id")
        if not pid:
            continue
        material = row.get("material_policy") or {}
        hosted = material.get("hosted_access") or {}
        permission = material.get("permission") or hosted.get("maximum_lane")
        try:
            paid = is_paid(row)
            locked = ("Unverified policy" if row.get("product_policy_unverified") else
                      "Hosting restricted" if not hosted.get("publication_ready") else
                      "Free only" if permission != "paid" else "")
        except (ValueError, TypeError):
            paid, locked = False, "Unverified policy"
        packs.append(dict(id=pid, label=row.get("pack_name") or row.get("title") or pid,
                          paid=paid, locked=locked))
    profiles = geometry.get("country_profiles") or []
    if isinstance(profiles, dict):
        profiles = profiles.values()
    countries = {r["country_code"].lower(): r.get("label") or r["country_code"]
                 for r in profiles if r.get("country_code")}
    banks = geometry.get("geometry_banks") or []
    if isinstance(banks, dict):
        banks = banks.values()
    for bank in banks:
        if bank.get("scope"):
            countries.setdefault(bank["scope"].lower(), bank["scope"])
    items = []
    for tool in build_tool_definitions() if tools is None else tools:
        name = tool["name"]
        price = tool_pricing(name)
        bulk = tool_is_paid_bulk(name)
        locked = ("Set by data pack" if price == "by_pack" else
                  "" if bulk or price == "by_material" else "No payment flow")
        items.append(dict(id=name, label=name, paid=bulk or price == "by_material",
                          locked=locked, bulk=bulk))
    return {"packs": sorted(packs, key=lambda r: r["label"].lower()),
            "geometry": [dict(id=k, label=v) for k, v in sorted(countries.items())],
            "tools": sorted(items, key=lambda r: r["id"])}


def current_inventory():
    from mapmover.data_loading import load_api_catalog
    from mapmover.runtime.geometry_catalog import load_geometry_catalog
    return billing_inventory(load_api_catalog(), load_geometry_catalog())
