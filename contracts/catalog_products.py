"""Data product behavior derived solely from an admitted catalog row.

A product price is an operator decision. Material policy can restrict it
further. Never infer a price from a license's maximum permitted lane.
"""
from __future__ import annotations

STANDARD_TOOLS = frozenset({"get_tool_help", "get_catalog", "get_pack", "get_data"})


def product_policy(pack: dict, *, require_explicit: bool = False) -> dict:
    """Validate authored policy. Legacy agent rows expose paid_data_calls."""
    if "product_policy" not in pack and not require_explicit:
        kinds = pack.get("data_types") or ()
        event = "events" in kinds or pack.get("data_type") == "events"
        paid = pack.get("paid_data_calls")
        if type(paid) is not bool:
            raise ValueError("Expected a boolean paid_data_calls")
        return {"pricing": "paid" if paid else "free",
                "query_profile": "event_data" if event else "standard_data"}
    policy = pack.get("product_policy")
    if not isinstance(policy, dict) or policy.get("pricing") not in ("free", "paid"):
        raise ValueError(f"Missing or invalid product pricing for {pack.get('pack_id')}")
    if policy.get("query_profile") not in ("standard_data", "event_data"):
        raise ValueError(f"Unknown query profile for {pack.get('pack_id')}")
    prompts = policy.get("prompts", [])
    if not isinstance(prompts, list) or (prompts and policy["query_profile"] != "event_data"):
        raise ValueError("Invalid event prompt policy")
    seen = set()
    for spec in prompts:
        if not isinstance(spec, dict) or spec.get("operation") not in ("count_events", "top_metric"):
            raise ValueError("Invalid catalog prompt operation")
        fields = {"name", "operation"}
        if spec["operation"] == "top_metric":
            fields.update(("metric", "source_id"))
        if set(spec) != fields or any(not isinstance(v, str) or not v.isascii() or not v.isidentifier()
                                      for v in spec.values()) or spec["name"] in seen:
            raise ValueError("Invalid or duplicate catalog prompt")
        seen.add(spec["name"])
    if set(policy) - {"pricing", "query_profile", "prompts", "mcp_name", "registry_search_alias"}:
        raise ValueError("Unknown product policy field")
    for key in ("registry_search_alias", "mcp_name"):
        if key in policy and (not isinstance(policy[key], str) or not policy[key].strip()):
            raise ValueError("Invalid discovery metadata")
    return dict(policy)


def is_paid(pack: dict) -> bool:
    return product_policy(pack)["pricing"] == "paid"


def tool_names(pack: dict) -> set[str]:
    tools = set(STANDARD_TOOLS)
    if product_policy(pack)["query_profile"] == "event_data":
        tools.add("get_event")
    return tools


def prompt_names(pack: dict) -> set[str]:
    return {p["name"] for p in product_policy(pack).get("prompts", ())}


def routing_hints(pack: dict) -> dict[str, str]:
    return {"preferred_tool": "get_data"}


def server_profile(pack: dict) -> dict:
    policy = product_policy(pack)
    pid = pack["pack_id"]
    title = pack.get("pack_name") or pack.get("title") or pid.replace("_", " ").title()
    description = pack.get("description") or pack.get("short_description") or title
    return {
        "name": policy.get("mcp_name") or f"com.daedalmap/{pid}",
        "title": title,
        "description": description,
        "version": pack.get("pack_version"),
        "pricing": policy["pricing"],
        "registry_meta": {
            "categories": pack.get("categories") or [pack.get("category") or "data"],
            "highlights": pack.get("highlights") or [description],
        },
    }


def supports_mcp(pack: dict, *, require_published: bool = False) -> bool:
    """Raw catalogs require explicit publication. API rows are already admitted."""
    if not isinstance(pack, dict) or not str(pack.get("pack_id") or "").strip():
        return False
    if pack.get("product_policy_unverified") or pack.get("release_state", None if require_published else "published") != "published":
        return False
    surfaces = pack.get("catalog_surfaces", () if require_published else ("mcp",))
    if isinstance(surfaces, str):
        surfaces = [surfaces]
    if not isinstance(surfaces, (list, tuple, set)) or "mcp" not in {
        str(surface).strip().lower() for surface in surfaces
    }:
        return False
    try:
        product_policy(pack, require_explicit=require_published)
    except (TypeError, ValueError):
        return False
    return True
