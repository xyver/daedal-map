import json
from types import SimpleNamespace

from contracts.access_policy import bulk_payment_waived, resolve_effective_access
from mapmover.billing_inventory import billing_inventory
from mapmover.mcp_facade_catalog import hosted_pack_is_paid
from mapmover.routes import mcp


def product(permission="paid"):
    return {"pack_id": "sample", "product_policy": {"pricing": "paid", "query_profile": "standard_data"},
            "material_policy": {"permission": permission, "hosted_access": {"publication_ready": True}}}


def test_inventory_uses_catalog_scopes_and_existing_payment_flows():
    inventory = billing_inventory(
        {"packs": [product("free")]},
        {"country_profiles": [{"country_code": "USA", "label": "United States"}],
         "geometry_banks": [{"scope": "USA"}, {"scope": "USA"}, {"scope": "CAN"}]},
        [{"name": name} for name in ["get_data", "get_shape", "resolve_point", "get_tool_help"]],
    )
    assert inventory["packs"][0]["locked"] == "Free only"
    assert inventory["geometry"] == [{"id": "can", "label": "CAN"}, {"id": "usa", "label": "United States"}]
    assert {r["id"] for r in inventory["tools"] if not r["locked"]} == {"get_shape", "resolve_point"}


def test_hosted_discovery_follows_free_launch_and_individual_changes(monkeypatch):
    for mode, override, expected in [("launch_free", "metered", False), ("enforce", "free", False),
                                     ("enforce", "metered", True)]:
        monkeypatch.setenv("DAEDALMAP_ACCESS_POLICY_JSON", json.dumps({
            "mode": mode, "packs": {"sample": {"billing": override}}}))
        assert hosted_pack_is_paid(product()) is expected
        assert not hosted_pack_is_paid(product("free"))


def test_bulk_waiver_respects_publication_and_disabled_access():
    for mode, billing, cleared, waived in [
        ("launch_free", "metered", True, True), ("enforce", "free", True, True),
        ("enforce", "metered", True, False), ("launch_free", "disabled", True, False),
        ("launch_free", "free", False, False),
    ]:
        decision = resolve_effective_access(
            resource_kind="tool", resource_id="resolve_point:usa", authored_pricing="paid",
            publication_cleared=cleared, license_permissions={"paid"},
            policy={"mode": mode, "tools": {"resolve_point:usa": {"billing": billing}}})
        assert bulk_payment_waived(decision) is waived


def test_shapes_use_catalog_bank_scope_and_do_not_charge_mixed_requests(monkeypatch):
    from mapmover.runtime import geometry_catalog

    def facts(*, bank_ids, matched_scopes, **kwargs):
        matched_scopes.update({"a": "USA", "b": "CAN"}[key] for key in bank_ids)
        return {"paid"}, True

    monkeypatch.setattr(geometry_catalog, "geometry_bank_access_facts", facts)
    monkeypatch.setattr(mcp, "_material_caller_context", lambda _: (
        SimpleNamespace(auth_user_id=None, can_use_included_bulk=False), False, False))
    monkeypatch.setenv("DAEDALMAP_ACCESS_POLICY_JSON", json.dumps({
        "mode": "enforce", "tools": {"get_shape:usa": {"billing": "free"}}}))

    def access(*banks):
        return mcp._geometry_material_effective_access(
            SimpleNamespace(state=SimpleNamespace()), bank_ids=set(banks), include_polygon=False)

    assert access("a")["access_lane"] == "free"
    assert access("b")["settlement_required"]
    mixed = access("a", "b")
    assert not mixed["allow"] and not mixed["settlement_required"]
    assert mixed["reason_codes"] == ["split_geometry_request_by_billing"]
