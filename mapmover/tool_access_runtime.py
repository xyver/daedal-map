"""Shared HTTP/MCP tool access and commercial verifier decisions."""

from __future__ import annotations

import hashlib
import json
from typing import Any

from fastapi import Request

from contracts.access_policy import resolve_effective_access
from contracts.tool_access import FAMILY_GEOGRAPHY, tool_family as _tool_family, tool_is_paid_bulk, tool_profile, tool_quote
from mapmover.caller_identity import request_caller_identity
from mapmover.api_query_commercial import get_trusted_artifact_token
from contracts.tool_access import tool_effective_item_limit
from mapmover.logging_analytics import hash_ip_for_analytics, logger
from mapmover.security import get_client_ip


def access_lane(trusted_token: str | None, *, paid: bool = False) -> str:
    """Canonical access lane for analytics. Trusted-artifact traffic is QA and
    must stay separable from real free/paid usage."""
    if trusted_token is not None:
        return "trusted_artifact"
    return "paid" if paid else "free"


def apply_mcp_payment_mode(request: Request, payload: dict[str, Any]) -> dict[str, Any]:
    """Apply smart/account intent to any paid MCP path, including datasets."""
    mode = str(getattr(request.state, "mcp_access_mode", "smart") or "smart")
    routed = dict(payload or {})
    if mode == "smart":
        routed["payment_choice_required"] = True
        routed["message"] = "This MCP call is paid. Retry on /mcp/account with an X-API-Key to spend account credit."
    elif mode == "account":
        routed.pop("challenge", None)
        routed["account_credit_required"] = True
        routed["message"] = "This account cannot cover the quoted MCP call. Add account credit and retry."
    return routed


def tool_effective_access(tool_name: str, *, country_scope: str | None = None) -> dict[str, Any]:
    """Resolve the operator and legal decision for one geography tool."""
    if not tool_is_paid_bulk(tool_name) or _tool_family(tool_name) != FAMILY_GEOGRAPHY:
        return resolve_effective_access(
            resource_kind="tool",
            resource_id=tool_name,
            authored_pricing=tool_profile(tool_name).get("pricing") or "free",
            license_permissions={"paid"},
        )
    if tool_name == "create_conversion_job":
        # This tool meters identity-processing work and does not return source
        # geometry. Geometry-bank redistribution permissions therefore do not
        # determine whether the conversion service can settle its own quote.
        return resolve_effective_access(
            resource_kind="tool",
            resource_id=tool_name,
            authored_pricing=tool_profile(tool_name).get("pricing") or "free",
            license_permissions={"paid"},
            publication_cleared=True,
        )
    try:
        from mapmover.runtime.geometry_catalog import geometry_bank_access_facts

        scopes = {str(country_scope).strip().upper()} if country_scope else None
        point_tools = {"resolve_point", "resolve_deep_point"}
        families = {"admin_boundary"} if tool_name in point_tools else None
        permissions, publication_cleared = geometry_bank_access_facts(
            scopes=scopes,
            families=families,
        )
    except Exception as exc:
        logger.warning("geometry access-policy facts failed for %s: %s", tool_name, exc)
        permissions, publication_cleared = set(), False
    return resolve_effective_access(
        resource_kind="tool",
        resource_id=f"{tool_name}:{country_scope}" if country_scope else tool_name,
        authored_pricing=tool_profile(tool_name).get("pricing") or "free",
        license_permissions=permissions,
        publication_cleared=publication_cleared,
    )


async def commercial_access_decision(
    request: Request,
    *,
    tool_name: str,
    capability_id: str,
    units: int,
    include_polygon: bool = False,
    pricing_quote: dict[str, Any] | None = None,
    request_id: str,
    resource_path: str = "/mcp",
    credit_authorized: bool | None = None,
    credit_user_id: str | None = None,
    required_permission: str,
) -> tuple[str, dict[str, Any]]:
    """Ask the shared commercial verifier whether this bulk call may execute.

    Same rail the dataset lane uses, so geometry throughput settles through one
    ledger rather than a parallel path. Returns ``(status, payload)`` where
    status is ``allow``, ``challenge``, or ``unavailable``.

    Fails closed: if the verifier cannot be reached we do NOT execute a paid
    request for free, we report unavailable and the caller retries.
    """
    import asyncio
    import hashlib as _hashlib

    from mapmover.api_query_commercial import (
        COMMERCIAL_ACCESS_CHECK_PATH,
        forwarded_commercial_headers,
        post_commercial_access,
    )

    ip_hash = hash_ip_for_analytics(get_client_ip(request))
    caller_identity = request_caller_identity(request, ip_hash=ip_hash)
    authorized_credit_user_id = str(credit_user_id or "").strip() or None
    auth_user_id = authorized_credit_user_id or caller_identity.auth_user_id
    caller_binding = f"account:{auth_user_id}" if authorized_credit_user_id else caller_identity.binding
    # MCP requires its purpose-issued authority bit. First-party REST may pass
    # its already-verified spend authority explicitly; neither path trusts JSON.
    if credit_authorized is None:
        spend_authorized = bool(getattr(request.state, "mcp_credit_authorized", False)) and caller_identity.can_spend_credits
    else:
        spend_authorized = bool(credit_authorized) and (
            bool(authorized_credit_user_id) or caller_identity.can_spend_credits
        )
    authoritative_quote = pricing_quote or tool_quote(tool_name, units)
    fingerprint_source = json.dumps(
        {
            "tool_name": tool_name,
            "capability_id": capability_id,
            "units": int(units),
            "include_polygon": bool(include_polygon),
            "caller_binding": caller_binding,
            "pricing_quote": authoritative_quote,
        },
        sort_keys=True,
        separators=(",", ":"),
        default=str,
    )
    request_fingerprint = _hashlib.sha256(fingerprint_source.encode("utf-8")).hexdigest()

    try:
        _status, payload = await asyncio.to_thread(
            post_commercial_access,
            COMMERCIAL_ACCESS_CHECK_PATH,
            {
                "request_id": request_id,
                "capability_id": capability_id,
                "resource": {"method": "POST", "path": resource_path},
                "forwarded_headers": forwarded_commercial_headers(request),
                "subject": {"auth_present": bool(auth_user_id), "user_id": auth_user_id},
                "request_context": {
                    "mcp_tool_name": tool_name,
                    "units": int(units),
                    "include_polygon": bool(include_polygon),
                    "pricing_quote": authoritative_quote,
                    "request_fingerprint": request_fingerprint,
                    "required_permission": required_permission,
                },
                "caller": {
                    "auth_user_id": auth_user_id if spend_authorized else None,
                    "ip_hash": ip_hash,
                    "caller_binding": caller_binding,
                    "caller_kind": "account" if authorized_credit_user_id else caller_identity.kind,
                    "caller_confidence": "verified" if authorized_credit_user_id else caller_identity.confidence if spend_authorized else "weak",
                    "can_spend_credits": bool(spend_authorized),
                    "credential_id": str(getattr(request.state, "api_key_id", "") or "") or None,
                },
            },
        )
    except Exception as exc:
        logger.warning("commercial verifier unavailable for %s: %s", tool_name, exc)
        return "unavailable", {"error": {"code": "commercial_access_unavailable", "message": str(exc)}}

    status_name = str((payload or {}).get("status") or "").strip().lower()
    if status_name not in {"allow", "challenge"}:
        return "unavailable", payload or {}
    if status_name == "challenge":
        payload = apply_mcp_payment_mode(request, payload or {})
    return status_name, payload or {}


def paid_batch_limit(tool_name: str, free_limit: int) -> int:
    """Return the authored paid ceiling, never below the free ceiling."""
    value = tool_effective_item_limit(tool_name, lane="paid", default=free_limit)
    return max(free_limit, int(value or free_limit))


def caller_included_item_limit(tool_name: str, caller_identity, *, free_limit: int, paid_limit: int) -> int:
    """Clamp a caller's included allowance to the free and paid ceilings."""
    lane = caller_identity.included_item_lane
    if lane == "paid":
        return paid_limit
    resolved = tool_effective_item_limit(tool_name, lane=lane, default=free_limit)
    return max(free_limit, min(int(resolved or free_limit), paid_limit))


def trusted_artifact_access(request: Request) -> tuple[str | None, str | None]:
    """Identify trusted artifact traffic for all HTTP tool analytics paths."""
    token = get_trusted_artifact_token(request)
    if token is None:
        return None, None
    token_id = hashlib.sha256(token.encode("utf-8")).hexdigest()[:8]
    request.state.trusted_artifact_token_id = token_id
    return token, token_id
