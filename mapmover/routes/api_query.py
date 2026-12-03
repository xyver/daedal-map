from __future__ import annotations

import asyncio
from contextlib import AsyncExitStack
from datetime import date, datetime, timezone
import hashlib
import json
import os
import time
from typing import Any

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse, Response

from mapmover.caller_identity import resolve_caller_identity
from mapmover.api_query_commercial import (
    COMMERCIAL_ACCESS_CHECK_PATH,
    commercial_access_enabled,
    commercial_access_internal_token,
    commercial_access_response,
    forwarded_commercial_headers,
    get_trusted_artifact_token,
    pack_effective_access,
    pack_requires_commercial_access,
    post_commercial_access,
    pricing_amount_usdc_base_units,
    settle_commercial_access,
    settlement_headers,
)
from mapmover.api_query_limits import QueryConcurrencyLimitError, acquire_query_slot
from mapmover.mcp_execution import (
    MCPExecutionCapacityError,
    MCPExecutionTimeoutError,
    run_mcp_blocking,
)
from mapmover.api_query_scope import (
    build_query_scope,
    format_query_time_value,
    normalize_region_ids,
    parse_time_filter,
    query_scope_is_count_probe_eligible,
    query_scope_rejection,
    validate_metrics,
)
from mapmover.api_query_shared import (
    build_api_error_response,
    build_request_fingerprint_payload,
    get_api_analytics_metadata,
    json_safe_value,
    normalize_api_request_id,
    request_fingerprint as build_request_fingerprint_hash,
)
from mapmover.auth_context import get_authenticated_user
from mapmover.api_query_runtime import (
    api_source_ready,
    execute_dataset_query,
    get_api_source_columns,
    get_api_source_spec,
    get_api_source_time_bounds,
    get_source_parquet_path,
    is_temporal_time_field,
    normalize_time_granularity,
    resolve_effective_time_spec,
    resolve_pack_source_for_query,
)
from mapmover.geography import get_country_names_from_codes
from mapmover.logging_analytics import hash_ip_for_analytics, log_api_query_event
from mapmover.runtime.filter_primitives import resolve_exact_id_filter_field
from mapmover.runtime.geography_reference import classify_loc_id_family
from mapmover.runtime.source_response_semantics import (
    collect_metric_response_contract,
    collect_sparse_metric_warnings,
)
from mapmover.data_loading import load_catalog, load_source_metadata
from mapmover.security import get_client_ip, is_local_loopback_request, rate_limiter


router = APIRouter()

EXACT_ID_ALIAS_FIELDS = {"event_id", "storm_id", "fire_id", "id"}


def _source_access_facts(metadata: dict[str, Any]) -> tuple[set[str], bool]:
    """Read the same generated material-policy contract used by geometry."""
    from material_policy_shared import material_access_facts

    facts = material_access_facts(metadata)
    permission = str(facts.get("permission") or "").strip().lower()
    return ({permission} if permission else set()), bool(facts.get("publication_cleared"))


def _source_material_record(source_id: str) -> dict[str, Any]:
    """Read the generated catalog contract or fail closed.

    Source ``metadata.json`` owns query shape. The generated catalog owns the
    resolved material policy, so hosted access must not independently rebuild a
    legal decision from the source file during each request.
    """
    from mapmover.catalog_surface import catalog_surface_scope

    with catalog_surface_scope("api"):
        for source in (load_catalog() or {}).get("sources", []):
            if isinstance(source, dict) and str(source.get("source_id") or "").strip() == source_id:
                return source
    return {}


def _pack_material_record(pack_id: str) -> dict[str, Any]:
    """Read one pack's generated catalog record (name, version) for citations."""
    from mapmover.catalog_surface import catalog_surface_scope

    if not pack_id:
        return {}
    with catalog_surface_scope("api"):
        for pack in (load_catalog() or {}).get("packs", []):
            if isinstance(pack, dict) and str(pack.get("pack_id") or "").strip() == pack_id:
                return pack
    return {}


EVENT_LABEL_FIELD_LIMIT = 6
_TEXT_COLUMN_TYPES = {"VARCHAR", "STRING", "TEXT"}
COUNTRY_ATTRIBUTION_SCAN_LIMIT = 5000


def _text_column_types(spec) -> dict[str, str]:
    from mapmover.duckdb_helpers import parquet_column_types

    try:
        return parquet_column_types(get_source_parquet_path(spec))
    except Exception:
        return {}


def _event_label_fields(spec, *, exclude: set[str]) -> list[str]:
    """Descriptive text fields returned on every event row.

    Taken from the source's own published filterable fields, so no per-pack
    list exists: a filterable text column that is not a location, time,
    identity, or metric column is a label (for example volcano_name, country,
    region). Name-like fields sort first.
    """
    if spec.query_mode != "single_source_events":
        return []
    column_types = _text_column_types(spec)
    if not column_types:
        return []
    skip = {
        spec.location_field,
        spec.time_field,
        "event_id",
        "source_event_id",
        *spec.hierarchical_filter_fields,
        *spec.delimited_hierarchical_filter_fields,
        *exclude,
    }
    candidates = [
        column for column in spec.filterable_fields
        if column
        and column not in skip
        and "loc_id" not in column.lower()
        and str(column_types.get(column) or "").upper() in _TEXT_COLUMN_TYPES
    ]
    candidates.sort(key=lambda column: (0 if column.lower().endswith("name") else 1, column))
    return candidates[:EVENT_LABEL_FIELD_LIMIT]


def _loc_id_within(loc_id: Any, prefixes: list[str]) -> bool:
    value = str(loc_id or "").strip().upper()
    return any(value == prefix or value.startswith(f"{prefix}-") for prefix in prefixes)


async def _country_events_outside_regions(
    spec,
    *,
    region_ids: list[str],
    exact_filters: dict[str, Any],
    in_filters: dict[str, list[Any]],
    compare_filters: list[tuple[str, str, Any]],
) -> dict[str, Any] | None:
    """Count events a source attributes to a requested country but locates elsewhere.

    Offshore events (a volcano island, a submarine earthquake) can carry a
    marine loc_id while the source's own country field names the country, so
    a country region_ids filter silently drops them. This reports them; it
    does not change what region_ids matches.
    """
    if spec.query_mode != "single_source_events" or spec.location_filter_mode != "hierarchical_loc_id":
        return None
    country_codes = [value for value in region_ids if classify_loc_id_family(value) == "admin_0"]
    if not country_codes:
        return None
    country_field = spec.location_lookup_field or "country"
    if str(_text_column_types(spec).get(country_field) or "").upper() not in _TEXT_COLUMN_TYPES:
        return None
    country_names = [str(name).strip().upper() for name in get_country_names_from_codes(country_codes)]
    country_names = [name for name in country_names if name]
    if not country_names:
        return None
    try:
        rows = await run_mcp_blocking(
            "get_data",
            execute_dataset_query,
            spec,
            select_columns=[spec.location_field],
            exact_filters=exact_filters or None,
            in_filters={**in_filters, country_field: country_names},
            compare_filters=compare_filters or None,
            limit=COUNTRY_ATTRIBUTION_SCAN_LIMIT,
        )
    except Exception:
        return None
    prefixes = [str(value).strip().upper() for value in region_ids if str(value).strip()]
    outside: dict[str, int] = {}
    for row in rows:
        loc_id = str(row.get(spec.location_field) or "").strip()
        if loc_id and not _loc_id_within(loc_id, prefixes):
            outside[loc_id] = outside.get(loc_id, 0) + 1
    if not outside:
        return None
    total = sum(outside.values())
    top = sorted(outside.items(), key=lambda item: (-item[1], item[0]))[:10]
    return {
        "code": "country_events_outside_region_ids",
        "message": (
            f"{total} events that this source's {country_field} field attributes to "
            f"{', '.join(country_codes)} are located outside the requested region_ids "
            "(for example in a marine area) and were not included. Add the listed loc_ids "
            "to region_ids to include them."
        ),
        "count": total,
        "attribution_field": country_field,
        "loc_ids": [{"loc_id": loc_id, "events": count} for loc_id, count in top],
        "scan_limited": len(rows) >= COUNTRY_ATTRIBUTION_SCAN_LIMIT,
    }


def _get_request_ip(request: Request) -> str | None:
    return get_client_ip(request)


def _coerce_temporal_bound_value(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, date):
        parsed = datetime(value.year, value.month, value.day)
    else:
        text = str(value or "").strip()
        if not text:
            return None
        normalized = text[:-1] + "+00:00" if text.endswith("Z") else text
        try:
            parsed = datetime.fromisoformat(normalized)
        except ValueError:
            return None
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _resolve_api_filter_field_alias(
    spec,
    field_name: str,
    *,
    available_columns: set[str],
) -> str:
    field = str(field_name or "").strip()
    if not field:
        return field
    metric = spec.metrics.get(field)
    if metric is not None and metric.column in available_columns:
        return metric.column
    if field in spec.filterable_fields:
        return field
    if field not in EXACT_ID_ALIAS_FIELDS:
        return field
    return resolve_exact_id_filter_field(
        field,
        available_columns,
        metadata={},
        event_type=str(spec.pack_id or spec.source_id or ""),
    )


def _available_api_filter_fields(spec) -> list[str]:
    """Show both native filter columns and their public metric aliases."""
    aliases = {metric_id for metric_id, metric in spec.metrics.items()
               if metric.column in spec.filterable_fields}
    return sorted(spec.filterable_fields | aliases)


async def execute_query_dataset_payload(req: Request, payload: dict[str, Any]) -> Response:
    started_at = time.perf_counter()
    auth_user = get_authenticated_user(req)
    auth_user_id = str((auth_user or {}).get("id") or "").strip() or None
    ip_hash = hash_ip_for_analytics(_get_request_ip(req))
    caller_identity = resolve_caller_identity(req, auth_user=auth_user, ip_hash=ip_hash)
    caller_key = caller_identity.binding
    user_agent = req.headers.get("user-agent", "").strip() or None
    payment_rail: str | None = None
    artifact_token_id: str | None = None
    artifact_token = get_trusted_artifact_token(req)
    request_fingerprint: str | None = None
    query_scope: dict[str, Any] | None = None
    effective_access_lane: str | None = None

    if artifact_token is not None:
        payment_rail = "trusted_artifact"
        artifact_token_id = hashlib.sha256(artifact_token.encode()).hexdigest()[:8]
        existing_meta = getattr(req.state, "analytics_metadata", {})
        if not isinstance(existing_meta, dict):
            existing_meta = {}
        existing_meta["artifact_token_id"] = artifact_token_id
        req.state.analytics_metadata = existing_meta

    def current_access_lane(*, pack_id_hint: str | None = None) -> str:
        if payment_rail == "trusted_artifact":
            return "trusted_artifact"
        if payment_rail == "local_installed":
            return "local_installed"
        if payment_rail:
            return "paid"
        if effective_access_lane:
            return effective_access_lane
        if pack_id_hint and pack_requires_commercial_access(pack_id_hint):
            return "paid"
        return "free"

    def error_response(
        request_id: str | None,
        code: str,
        message: str,
        status_code: int,
        *,
        details: dict[str, Any] | None = None,
        retry_hint: str | None = None,
        pack_id: str | None = None,
        source_id: str | None = None,
    ) -> JSONResponse:
        req.state.analytics_error_code = code
        req.state.analytics_concurrency_rejected = code == "rate_limited"
        response = build_api_error_response(
            request_id,
            code,
            message,
            status_code,
            details=details,
            retry_hint=retry_hint,
        )
        if request_id and source_id:
            payload_size_bytes = len(response.body or b"")
            log_api_query_event(
                request_id=request_id,
                capability_id="dataset_query",
                pack_id=pack_id or "unknown",
                source_id=source_id,
                decision="deny",
                payment_rail=payment_rail,
                artifact_token_id=artifact_token_id,
                auth_user_id=auth_user_id,
                ip_hash=ip_hash,
                user_agent=user_agent,
                execution_latency_ms=int((time.perf_counter() - started_at) * 1000),
                row_count=0,
                response_size_bytes=payload_size_bytes,
                status_code=status_code,
                warnings_count=0,
                error_code=code,
                metadata=get_api_analytics_metadata(
                    req,
                    request_fingerprint=request_fingerprint,
                    query_scope=query_scope,
                    access_lane=current_access_lane(pack_id_hint=pack_id),
                ),
            )
        return response

    request_id = normalize_api_request_id(payload)
    req.state.analytics_request_id = request_id

    source_id = str(payload.get("source_id") or "").strip()
    pack_id = str(payload.get("pack_id") or "").strip()
    req.state.analytics_source_id = source_id or None
    req.state.analytics_pack_id = pack_id or None

    if source_id and pack_id:
        return error_response(
            request_id,
            "invalid_request",
            "Provide either source_id or pack_id, not both.",
            400,
            retry_hint="Choose a direct source_id or a pack_id-based query, but not both.",
            pack_id=pack_id,
            source_id=source_id,
        )

    if not source_id and not pack_id:
        return error_response(
            request_id,
            "unknown_source",
            "source_id or pack_id is required.",
            404,
            retry_hint="Choose a published source_id from the catalog, or a pack_id with supported metrics.",
            source_id="unknown",
        )

    requested_metrics_raw = payload.get("metrics")
    requested_metrics = [str(metric).strip() for metric in (requested_metrics_raw or []) if str(metric).strip()]
    time_filter = payload.get("filters", {}).get("time") if isinstance(payload.get("filters"), dict) else None
    raw_routing_region_ids = payload.get("filters", {}).get("region_ids") if isinstance(payload.get("filters"), dict) else None
    routing_region_ids = (
        [str(item) for item in raw_routing_region_ids if str(item).strip()]
        if isinstance(raw_routing_region_ids, list)
        else []
    )
    requested_granularity = None
    if isinstance(time_filter, dict):
        requested_granularity = time_filter.get("granularity")
    normalized_requested_granularity = normalize_time_granularity(requested_granularity)

    if source_id and not pack_id and get_api_source_spec(source_id) is None:
        source_as_pack = resolve_pack_source_for_query(
            source_id,
            requested_metrics,
            requested_granularity=requested_granularity,
            region_ids=routing_region_ids,
        )
        if str(source_as_pack.get("resolution") or "").strip() in {"default_source", "single_source"}:
            pack_id = source_id
            source_id = ""
            req.state.analytics_source_id = None
            req.state.analytics_pack_id = pack_id

    resolved_from_pack = False
    if not source_id and pack_id:
        pack_resolution = resolve_pack_source_for_query(
            pack_id,
            requested_metrics,
            requested_granularity=requested_granularity,
            region_ids=routing_region_ids,
        )
        resolution = str(pack_resolution.get("resolution") or "")
        if resolution == "unknown_metrics":
            return error_response(
                request_id,
                "metric_not_available",
                "One or more metrics are not available in this pack.",
                400,
                details={"unknown_metrics": pack_resolution.get("unknown_metrics") or []},
                retry_hint="Choose metrics listed for this pack in the catalog.",
                pack_id=pack_id,
                source_id="unknown",
            )
        if resolution == "multi_source_required":
            return error_response(
                request_id,
                "multi_source_not_supported",
                "This pack requires multiple sources for the requested metrics.",
                400,
                details={"required_sources": pack_resolution.get("required_sources") or []},
                retry_hint="Choose metrics from one source in this pack. Query other sources in separate calls.",
                pack_id=pack_id,
                source_id="unknown",
            )
        if resolution == "unsupported_granularity":
            return error_response(
                request_id,
                "invalid_time_range",
                f"Requested granularity '{requested_granularity}' is not supported for pack '{pack_id}'.",
                400,
                details={"supported_granularities": pack_resolution.get("supported_granularities") or []},
                retry_hint="Choose one of the supported granularities for this pack.",
                pack_id=pack_id,
                source_id="unknown",
            )
        if resolution == "unknown_pack_sources":
            return error_response(
                request_id,
                "unknown_source",
                f"Pack '{pack_id}' does not have a published API-ready execution source.",
                404,
                retry_hint="Choose a different published pack, or query a published source_id directly.",
                pack_id=pack_id,
                source_id="unknown",
            )
        if resolution == "ambiguous_default_source":
            return error_response(
                request_id,
                "multi_source_not_supported",
                f"Pack '{pack_id}' needs metrics to choose the right execution source.",
                400,
                details={"required_sources": pack_resolution.get("required_sources") or []},
                retry_hint="Provide metric ids listed for one source in this pack.",
                pack_id=pack_id,
                source_id="unknown",
            )
        source_id = str(pack_resolution.get("selected_source_id") or "").strip()
        if not source_id:
            return error_response(
                request_id,
                "unknown_source",
                f"Pack '{pack_id}' could not be resolved to a published source.",
                404,
                retry_hint="Choose published metric ids from this pack's catalog entry.",
                pack_id=pack_id,
                source_id="unknown",
            )
        req.state.analytics_source_id = source_id
        resolved_from_pack = True

    spec = get_api_source_spec(source_id)
    if spec is None:
        retry_hint = (
            "Choose a published source_id from the catalog."
            if not pack_id
            else "Choose a published source within this pack from the catalog."
        )
        return error_response(
            request_id,
            "unknown_source",
            f"Source '{source_id}' is not available on the API lane.",
            404,
            retry_hint=retry_hint,
            pack_id=pack_id or None,
            source_id=source_id or "unknown",
        )

    if not api_source_ready(spec):
        return error_response(
            request_id,
            "source_not_api_ready",
            f"Source '{source_id}' is not available in this runtime.",
            503,
            retry_hint="Try again in a runtime with the published source data installed.",
            pack_id=spec.pack_id,
            source_id=source_id,
        )
    req.state.analytics_pack_id = spec.pack_id
    if resolved_from_pack:
        req.state.analytics_pack_id = pack_id or spec.pack_id
    local_installed_access = is_local_loopback_request(req)
    metadata_source_id = spec.metadata_source_id or spec.source_id
    source_material_record = _source_material_record(metadata_source_id)
    source_permissions, publication_cleared = _source_access_facts(source_material_record)
    effective_access = pack_effective_access(
        spec.pack_id,
        license_permissions=source_permissions or None,
        publication_cleared=publication_cleared,
        caller_authenticated=bool(auth_user_id),
        caller_entitled=caller_identity.can_use_included_bulk,
        local_installed=local_installed_access,
        trusted_artifact=artifact_token is not None,
    )
    effective_access_lane = str(effective_access.get("access_lane") or "") or None
    existing_meta = getattr(req.state, "analytics_metadata", {})
    existing_meta = existing_meta if isinstance(existing_meta, dict) else {}
    req.state.analytics_metadata = {
        **existing_meta,
        "access_policy_revision": effective_access.get("policy_revision"),
        "access_policy_fingerprint": effective_access.get("policy_fingerprint"),
        "effective_access_lane": effective_access_lane,
    }
    if not effective_access.get("allow"):
        return error_response(
            request_id,
            "source_access_blocked",
            "This source is not cleared for the requested hosted access lane.",
            503,
            details={"reason_codes": effective_access.get("reason_codes") or []},
            retry_hint="Use a published source or contact the operator about source clearance.",
            pack_id=spec.pack_id,
            source_id=source_id,
        )
    commercial_verifier_required = bool(effective_access.get("settlement_required"))
    if effective_access_lane == "local_installed":
        payment_rail = "local_installed"

    available_columns = get_api_source_columns(spec)

    # Capture the source's own (pre-mixed-temporal) granularity before
    # resolve_effective_time_spec can rewrite it to "timestamp" for query
    # purposes. The bounds check below needs to know whether rows are
    # genuinely yearly-stamped (year-start), which resolve_effective_time_spec's
    # "timestamp" override does not change.
    source_time_granularity = spec.time_granularity

    spec = resolve_effective_time_spec(spec, time_filter if isinstance(time_filter, dict) else None)

    if normalized_requested_granularity:
        source_granularity = normalize_time_granularity(spec.time_granularity)
        if source_granularity and normalized_requested_granularity != source_granularity:
            return error_response(
                request_id,
                "invalid_time_range",
                f"Requested granularity '{requested_granularity}' does not match source '{spec.source_id}'.",
                400,
                details={
                    "requested_granularity": normalized_requested_granularity,
                    "source_granularity": source_granularity,
                },
                retry_hint="Choose a source or pack query that matches the requested granularity.",
                pack_id=pack_id or spec.pack_id,
                source_id=source_id,
            )

    metrics, metrics_error = validate_metrics(spec, payload.get("metrics"), request_id=request_id)
    if metrics_error:
        payload_size_bytes = len(metrics_error.body or b"")
        log_api_query_event(
            request_id=request_id,
            capability_id="dataset_query",
            pack_id=spec.pack_id,
            source_id=spec.source_id,
            decision="deny",
            payment_rail=payment_rail,
            artifact_token_id=artifact_token_id,
            auth_user_id=auth_user_id,
            ip_hash=ip_hash,
            user_agent=user_agent,
            execution_latency_ms=int((time.perf_counter() - started_at) * 1000),
            row_count=0,
            response_size_bytes=payload_size_bytes,
            status_code=metrics_error.status_code,
            warnings_count=0,
            error_code="metric_not_available",
            metadata=get_api_analytics_metadata(
                req,
                request_fingerprint=request_fingerprint,
                query_scope=query_scope,
                access_lane=current_access_lane(pack_id_hint=spec.pack_id),
            ),
        )
        return metrics_error
    metric_error_contract = collect_metric_response_contract(
        spec.source_id,
        metrics,
        normalized_time=None,
        load_source_metadata_func=load_source_metadata,
    )
    metric_error_details = {
        "metric_availability": metric_error_contract["metric_availability"],
        "response_obligations": metric_error_contract["response_obligations"],
    }

    filters = payload.get("filters") or {}
    if not isinstance(filters, dict):
        return error_response(
            request_id,
            "invalid_request",
            "filters must be an object.",
            400,
            retry_hint="Send filters as a JSON object.",
            pack_id=spec.pack_id,
            source_id=source_id,
        )

    region_ids = filters.get("region_ids") or []
    if region_ids and (not isinstance(region_ids, list) or any(not str(value).strip() for value in region_ids)):
        return error_response(
            request_id,
            "location_not_supported",
            "region_ids must be a non-empty list of ids.",
            400,
            retry_hint="Pass region_ids as a list of ISO/admin loc_ids.",
            pack_id=spec.pack_id,
            source_id=source_id,
        )
    normalized_region_ids: list[str] = []
    unrecognized_region_ids: list[str] = []
    for region_id in region_ids:
        expanded_ids, region_error = normalize_region_ids([region_id])
        if region_error:
            unrecognized_region_ids.append(str(region_id).strip())
        else:
            normalized_region_ids.extend(expanded_ids or [])
    normalized_region_ids = list(dict.fromkeys(normalized_region_ids))
    if unrecognized_region_ids and not normalized_region_ids:
        source_geographic_level = str(
            (load_source_metadata(spec.metadata_source_id or spec.source_id) or {}).get("geographic_level") or ""
        ).strip().lower()
        retry_hint = (
            "Use country loc_ids from this source's catalog such as JPN or CAN."
            if source_geographic_level in {"country", "admin_0", "0"}
            else "Use valid loc_ids from the catalog such as JPN or USA-CA-001."
        )
        return error_response(
            request_id,
            "location_not_supported",
            f"Region ids are not recognized: {', '.join(unrecognized_region_ids)}.",
            400,
            retry_hint=retry_hint,
            pack_id=spec.pack_id,
            source_id=source_id,
        )

    time_filter = filters.get("time") or {}
    if time_filter and not isinstance(time_filter, dict):
        return error_response(
            request_id,
            "invalid_time_range",
            "time must be an object.",
            400,
            retry_hint="Pass time as {value} or {start, end}.",
            pack_id=spec.pack_id,
            source_id=source_id,
        )
    if spec.time_field is None and time_filter:
        return error_response(
            request_id,
            "invalid_time_range",
            f"Source '{spec.source_id}' does not support time filters.",
            400,
            retry_hint="Remove time filters for static sources.",
            pack_id=spec.pack_id,
            source_id=source_id,
        )
    if spec.time_field is not None and not time_filter:
        return error_response(
            request_id,
            "invalid_time_range",
            "time is required for this source.",
            400,
            details=metric_error_details,
            retry_hint="Pass time as {value} or {start, end}.",
            pack_id=spec.pack_id,
            source_id=source_id,
        )

    exact_filters: dict[str, Any] = {}
    in_filters: dict[str, list[Any]] = {}
    hierarchical_prefix_filters: dict[str, list[str]] = {}
    compare_filters: list[tuple[str, str, Any]] = []
    normalized_time: dict[str, Any] = {}

    if normalized_region_ids:
        if spec.location_filter_mode == "country_name_or_hierarchical_loc_id":
            geometry_region_ids = [
                value for value in normalized_region_ids
                if classify_loc_id_family(value) in {"water_body", "marine_eez"}
            ]
            country_region_ids = [value for value in normalized_region_ids if value not in geometry_region_ids]
            if geometry_region_ids:
                hierarchical_prefix_filters[spec.location_field] = geometry_region_ids
            if country_region_ids:
                country_names = [str(name).strip().upper() for name in get_country_names_from_codes(country_region_ids)]
                country_names = [name for name in country_names if name]
                lookup_field = spec.location_lookup_field or "country"
                if country_names:
                    in_filters[lookup_field] = country_names
        else:
            hierarchical_prefix_filters[spec.location_field] = normalized_region_ids

    try:
        parsed_time, parsed_exact_filters, parsed_compare_filters = parse_time_filter(spec, time_filter)
        normalized_time.update(parsed_time)
        requested_granularity = time_filter.get("granularity") if isinstance(time_filter, dict) else None
        normalized_granularity = normalize_time_granularity(requested_granularity)
        if normalized_granularity:
            normalized_time["granularity"] = normalized_granularity
        exact_filters.update(parsed_exact_filters)
        compare_filters.extend(parsed_compare_filters)
    except ValueError as exc:
        message = str(exc)
        if message == "start_after_end":
            return error_response(
                request_id,
                "invalid_time_range",
                "time.start cannot be greater than time.end.",
                400,
                details=metric_error_details,
                retry_hint="Use a time range where start is less than or equal to end.",
                pack_id=spec.pack_id,
                source_id=source_id,
            )
        retry_hint = (
            "Use ISO 8601 values for this source's time field."
            if is_temporal_time_field(spec)
            else "Use integer values for this source's time field."
        )
        return error_response(
            request_id,
            "invalid_time_range",
            "time filters are invalid for this source.",
            400,
            details=metric_error_details,
            retry_hint=retry_hint,
            pack_id=spec.pack_id,
            source_id=source_id,
        )

    # Exact filters on descriptive fields narrow the scan for the scope gate.
    field_filter_fields: set[str] = set()
    reserved_filter_keys = {"region_ids", "time", "equals", "compare"}
    direct_filter_fields = {
        key: value
        for key, value in filters.items()
        if str(key).strip() and str(key).strip() not in reserved_filter_keys
    }
    if direct_filter_fields:
        for field, value in direct_filter_fields.items():
            field_name = str(field).strip()
            resolved_field_name = _resolve_api_filter_field_alias(
                spec,
                field_name,
                available_columns=available_columns,
            )
            if resolved_field_name not in spec.filterable_fields:
                available = _available_api_filter_fields(spec)
                return error_response(
                    request_id,
                    "field_not_filterable",
                    f"Field '{field_name}' is not filterable for source '{spec.source_id}'. Filterable fields are: {', '.join(available)}.",
                    400,
                    retry_hint=f"Use one of the filterable fields: {', '.join(available)}.",
                    pack_id=spec.pack_id,
                    source_id=source_id,
                )
            if isinstance(value, dict):
                return error_response(
                    request_id,
                    "field_not_filterable",
                    f"Direct filter field '{field_name}' must be a scalar or list value.",
                    400,
                    retry_hint="Use scalar values directly, or use compare/time for structured filters.",
                    pack_id=spec.pack_id,
                    source_id=source_id,
                )
            if isinstance(value, list):
                if any(not str(item).strip() for item in value):
                    return error_response(
                        request_id,
                        "field_not_filterable",
                        f"Direct filter field '{field_name}' contains an empty list value.",
                        400,
                        retry_hint="Use a list of non-empty values for direct filter lists.",
                        pack_id=spec.pack_id,
                        source_id=source_id,
                    )
                if value:
                    in_filters[resolved_field_name] = value
                    if resolved_field_name not in {spec.location_field, spec.time_field}:
                        field_filter_fields.add(resolved_field_name)
                continue
            exact_filters[resolved_field_name] = value
            if value is not None and resolved_field_name not in {spec.location_field, spec.time_field}:
                field_filter_fields.add(resolved_field_name)

    equals_filters = filters.get("equals") or {}
    if equals_filters:
        if not isinstance(equals_filters, dict):
            return error_response(
                request_id,
                "field_not_filterable",
                "equals filters must be an object.",
                400,
                retry_hint="Send equals as a JSON object of field/value pairs.",
                pack_id=spec.pack_id,
                source_id=source_id,
            )
        for field, value in equals_filters.items():
            field_name = str(field).strip()
            resolved_field_name = _resolve_api_filter_field_alias(
                spec,
                field_name,
                available_columns=available_columns,
            )
            if resolved_field_name not in spec.filterable_fields:
                available = _available_api_filter_fields(spec)
                return error_response(
                    request_id,
                    "field_not_filterable",
                    f"Field '{field_name}' is not filterable for source '{spec.source_id}'. Filterable fields are: {', '.join(available)}.",
                    400,
                    retry_hint=f"Use one of the filterable fields: {', '.join(available)}.",
                    pack_id=spec.pack_id,
                    source_id=source_id,
                )
            exact_filters[resolved_field_name] = value
            if value is not None and resolved_field_name not in {spec.location_field, spec.time_field}:
                field_filter_fields.add(resolved_field_name)

    raw_compare_filters = filters.get("compare") or []
    if raw_compare_filters:
        if not isinstance(raw_compare_filters, list):
            return error_response(
                request_id,
                "field_not_filterable",
                "compare filters must be a list.",
                400,
                retry_hint="Send compare as a list of {field, op, value} objects.",
                pack_id=spec.pack_id,
                source_id=source_id,
            )
        available_compare_fields = spec.filterable_fields | {spec.metrics[metric].column for metric in metrics}
        for entry in raw_compare_filters:
            if not isinstance(entry, dict):
                return error_response(
                    request_id,
                    "field_not_filterable",
                    "Each compare filter must be an object.",
                    400,
                    retry_hint="Send compare as a list of {field, op, value} objects.",
                    pack_id=spec.pack_id,
                    source_id=source_id,
                )
            field_name = str(entry.get("field") or "").strip()
            op = str(entry.get("op") or "").strip()
            value = entry.get("value")
            resolved_field_name = _resolve_api_filter_field_alias(
                spec,
                field_name,
                available_columns=available_columns,
            )
            if resolved_field_name not in available_compare_fields:
                available = sorted(available_compare_fields)
                return error_response(
                    request_id,
                    "field_not_filterable",
                    f"Field '{field_name}' is not filterable for source '{spec.source_id}'. Filterable or selected metric fields are: {', '.join(available)}.",
                    400,
                    retry_hint=f"Use one of the filterable or selected metric fields: {', '.join(available)}.",
                    pack_id=spec.pack_id,
                    source_id=source_id,
                )
            if op not in {"=", "!=", ">", ">=", "<", "<="}:
                return error_response(
                    request_id,
                    "field_not_filterable",
                    f"Operator '{op}' is not supported.",
                    400,
                    retry_hint="Use one of =, !=, >, >=, <, <=.",
                    pack_id=spec.pack_id,
                    source_id=source_id,
                )
            compare_filters.append((resolved_field_name, op, value))

    aggregation = payload.get("aggregation") or {}
    if aggregation and not isinstance(aggregation, dict):
        return error_response(
            request_id, "invalid_aggregation", "aggregation must be an object.", 400,
            retry_hint="Use {dimensions: [...], include_labels: [...]} only when the source publishes analysis dimensions.",
            pack_id=spec.pack_id, source_id=source_id,
        )
    raw_dimension_ids = aggregation.get("dimensions") or []
    if isinstance(raw_dimension_ids, str):
        raw_dimension_ids = [raw_dimension_ids]
    if not isinstance(raw_dimension_ids, list):
        return error_response(request_id, "invalid_aggregation", "aggregation.dimensions must be a list.", 400, pack_id=spec.pack_id, source_id=source_id)
    dimension_ids = [str(value or "").strip() for value in raw_dimension_ids if str(value or "").strip()]
    if aggregation and not dimension_ids:
        return error_response(request_id, "invalid_aggregation", "aggregation.dimensions must contain one published dimension.", 400, pack_id=spec.pack_id, source_id=source_id)
    if len(dimension_ids) > 2:
        return error_response(request_id, "invalid_aggregation", "At most two aggregation dimensions are supported.", 400, pack_id=spec.pack_id, source_id=source_id)
    unknown_dimensions = [value for value in dimension_ids if value not in spec.analysis_dimensions]
    if unknown_dimensions:
        return error_response(
            request_id, "dimension_not_groupable", "One or more aggregation dimensions are not published for this source.", 400,
            details={"unknown_dimensions": unknown_dimensions, "groupable_dimensions": sorted(spec.analysis_dimensions)},
            retry_hint="Use only analysis dimensions published with the source contract.",
            pack_id=spec.pack_id, source_id=source_id,
        )
    if aggregation and metrics != ["event_count"]:
        return error_response(
            request_id, "aggregation_not_supported", "Aggregation v1 supports event_count only. Use a normal rows query for metric rankings.", 400,
            pack_id=spec.pack_id, source_id=source_id,
        )
    selected_dimensions = [spec.analysis_dimensions[value] for value in dimension_ids]
    if any(dimension.requires_time_filter for dimension in selected_dimensions) and not time_filter:
        return error_response(request_id, "time_required", "This aggregation requires filters.time to bound the event scan.", 400, pack_id=spec.pack_id, source_id=source_id)
    raw_labels = aggregation.get("include_labels") or []
    if isinstance(raw_labels, str):
        raw_labels = [raw_labels]
    if not isinstance(raw_labels, list):
        return error_response(request_id, "invalid_aggregation", "aggregation.include_labels must be a list.", 400, pack_id=spec.pack_id, source_id=source_id)
    label_columns = [str(value or "").strip() for value in raw_labels if str(value or "").strip()]
    allowed_labels = {label for dimension in selected_dimensions for label in dimension.label_fields}
    invalid_labels = [value for value in label_columns if value not in allowed_labels]
    if invalid_labels:
        return error_response(
            request_id, "label_not_available", "Requested label fields are not approved for the selected aggregation dimensions.", 400,
            details={"invalid_labels": invalid_labels, "allowed_label_fields": sorted(allowed_labels)},
            pack_id=spec.pack_id, source_id=source_id,
        )

    requested_limit = payload.get("limit", spec.default_limit)
    try:
        limit = int(requested_limit)
    except (TypeError, ValueError):
        return error_response(
            request_id,
            "invalid_limit",
            "limit must be an integer.",
            400,
            retry_hint="Use an integer limit within the published source ceiling.",
            pack_id=spec.pack_id,
            source_id=source_id,
        )

    if limit <= 0:
        return error_response(
            request_id,
            "invalid_limit",
            "limit must be greater than zero.",
            400,
            retry_hint="Use a positive integer limit.",
            pack_id=spec.pack_id,
            source_id=source_id,
        )

    if limit > spec.max_limit:
        return error_response(
            request_id,
            "result_too_large",
            f"limit {limit} exceeds the maximum of {spec.max_limit}.",
            400,
            retry_hint=f"Reduce limit to {spec.max_limit} or less.",
            pack_id=spec.pack_id,
            source_id=source_id,
        )
    requested_offset = payload.get("offset", 0)
    if type(requested_offset) is not int or not 0 <= requested_offset <= 10000:
        return error_response(request_id, "invalid_offset", "offset must be an integer from 0 to 10000.",
                              400, retry_hint="Use next_offset from the previous response.",
                              pack_id=spec.pack_id, source_id=source_id)
    offset = requested_offset
    if selected_dimensions:
        max_groups = min(dimension.max_groups for dimension in selected_dimensions)
        if limit > max_groups:
            return error_response(
                request_id, "result_too_large", f"aggregation limit {limit} exceeds the approved maximum of {max_groups} groups.", 400,
                details={"max_groups": max_groups}, retry_hint=f"Reduce limit to {max_groups} or less.",
                pack_id=spec.pack_id, source_id=source_id,
            )

    raw_sort = payload.get("sort") or []
    if raw_sort and isinstance(raw_sort, dict):
        sort = [raw_sort]
    else:
        sort = raw_sort
    if sort and not isinstance(sort, list):
        return error_response(
            request_id,
            "invalid_sort_field",
            "sort must be a list.",
            400,
            retry_hint="Send sort as a list of {field, direction} objects.",
            pack_id=spec.pack_id,
            source_id=source_id,
        )

    requested_sort_count = len(sort) if isinstance(sort, list) else 0
    metric_columns = [spec.metrics[metric].column for metric in metrics]
    # Event rows default to time order: a metric-ascending default surfaced
    # the smallest events first and read as "these are all the events".
    event_time_default = bool(
        spec.query_mode == "single_source_events"
        and spec.time_field
        # A mixed-temporal source can swap its effective time field (for
        # example year to timestamp); that column is still the row time.
        and (spec.time_field in spec.sortable_fields or spec.time_field in available_columns)
        and not selected_dimensions
        and metrics != ["event_count"]
    )
    # Event rows stay in time order. Country tables default to geography order,
    # which does not imply that the smallest metric is a headline observation.
    default_sort_field = (
        spec.time_field if event_time_default
        else spec.location_field if spec.location_field in available_columns
        else spec.time_field if spec.time_field in available_columns
        else metric_columns[0] if metric_columns else spec.time_field
    )
    sort_defaulted = not sort
    sort_entries = sort or [{"field": default_sort_field, "direction": "asc"}]
    if (sort_defaulted and default_sort_field == spec.location_field and spec.time_field
            and spec.time_field != spec.location_field and spec.time_field in available_columns):
        sort_entries.append({"field": spec.time_field, "direction": "asc"})
    normalized_sort: list[dict[str, str]] = []
    sort_items: list[tuple[str, str]] = []
    for entry in sort_entries:
        if not isinstance(entry, dict):
            return error_response(
                request_id,
                "invalid_sort_field",
                "Each sort item must be an object.",
                400,
                retry_hint="Send sort as a list of {field, direction} objects.",
                pack_id=spec.pack_id,
                source_id=source_id,
            )
        sort_field = str(entry.get("field") or "").strip()
        sort_direction = str(entry.get("direction") or "asc").strip().lower()
        if not sort_field:
            return error_response(
                request_id,
                "invalid_sort_field",
                "Each sort item must include a field.",
                400,
                retry_hint="Send sort as a list of {field, direction} objects.",
                pack_id=spec.pack_id,
                source_id=source_id,
            )
        if sort_direction not in {"asc", "desc"}:
            return error_response(
                request_id,
                "invalid_sort_field",
                "sort.direction must be 'asc' or 'desc'.",
                400,
                retry_hint="Use sort.direction of 'asc' or 'desc'.",
                pack_id=spec.pack_id,
                source_id=source_id,
            )
        actual_sort_field = metric_columns[0] if sort_field == "value" and len(metric_columns) == 1 else sort_field
        default_spine_sort = sort_defaulted and actual_sort_field in {spec.time_field, spec.location_field}
        if actual_sort_field not in spec.sortable_fields and not default_spine_sort:
            return error_response(
                request_id,
                "invalid_sort_field",
                f"Field '{sort_field}' is not sortable for source '{spec.source_id}'.",
                400,
                retry_hint="Choose a published sortable field for this source.",
                pack_id=spec.pack_id,
                source_id=source_id,
            )
        normalized_sort.append({"field": sort_field, "direction": sort_direction})
        sort_items.append((actual_sort_field, sort_direction))

    available_start = None
    available_end = None
    available_columns = get_api_source_columns(spec)
    if spec.time_field in available_columns:
        available_start, available_end = get_api_source_time_bounds(spec)
        if available_start is not None and available_end is not None:
            requested_start = normalized_time.get("value", normalized_time.get("start"))
            requested_end = normalized_time.get("value", normalized_time.get("end"))
            requested_start_cmp = _coerce_temporal_bound_value(requested_start)
            requested_end_cmp = _coerce_temporal_bound_value(requested_end)
            available_start_cmp = _coerce_temporal_bound_value(available_start)
            available_end_cmp = _coerce_temporal_bound_value(available_end)
            # Yearly-granularity sources are stamped at year-start (e.g. 2024-01-01),
            # but a bare numeric year like `end: 2024` is expanded upstream to
            # 2024-12-31T23:59:59 (see format_year_end in api_query_scope.py). Comparing
            # those full timestamps against a year-start available_end would reject the
            # source's own final published year. Fall back to a year-granular comparison
            # for yearly sources only; timestamp/daily/weekly/monthly sources are unaffected.
            # Use the source's original granularity (source_time_granularity), not the
            # "effective" spec, since resolve_effective_time_spec may have already
            # rewritten yearly sources to "timestamp" for mixed-temporal query handling
            # without changing the fact that rows are still stamped at year-start.
            if normalize_time_granularity(source_time_granularity) == "yearly":
                if requested_start_cmp is not None and available_start_cmp is not None:
                    requested_start_cmp = datetime(requested_start_cmp.year, 1, 1, tzinfo=timezone.utc)
                    available_start_cmp = datetime(available_start_cmp.year, 1, 1, tzinfo=timezone.utc)
                if requested_end_cmp is not None and available_end_cmp is not None:
                    requested_end_cmp = datetime(requested_end_cmp.year, 1, 1, tzinfo=timezone.utc)
                    available_end_cmp = datetime(available_end_cmp.year, 1, 1, tzinfo=timezone.utc)
            if requested_start is not None and (
                (requested_start_cmp is not None and available_start_cmp is not None and requested_start_cmp < available_start_cmp)
                or (requested_start_cmp is None or available_start_cmp is None) and requested_start < available_start
            ):
                return error_response(
                    request_id,
                    "time_range_out_of_bounds",
                    f"This source does not contain data for {requested_start}.",
                    400,
                    details={
                        "available_start": available_start,
                        "available_end": available_end,
                        "requested_start": requested_start,
                        "requested_end": requested_end,
                    },
                    retry_hint="Request a time range within the published coverage for this source.",
                    pack_id=spec.pack_id,
                    source_id=source_id,
                )
            if requested_end is not None and (
                (requested_end_cmp is not None and available_end_cmp is not None and requested_end_cmp > available_end_cmp)
                or (requested_end_cmp is None or available_end_cmp is None) and requested_end > available_end
            ):
                return error_response(
                    request_id,
                    "time_range_out_of_bounds",
                    f"This source does not contain data for {requested_end}.",
                    400,
                    details={
                        "available_start": available_start,
                        "available_end": available_end,
                        "requested_start": requested_start,
                        "requested_end": requested_end,
                    },
                    retry_hint="Request a time range within the published coverage for this source.",
                    pack_id=spec.pack_id,
                    source_id=source_id,
                )

    output = payload.get("output") or {}
    if output and not isinstance(output, dict):
        return error_response(
            request_id,
            "invalid_request",
            "output must be an object.",
            400,
            retry_hint="Send output as a JSON object.",
            pack_id=spec.pack_id,
            source_id=source_id,
        )
    output_format = str(output.get("format") or "rows").strip().lower()
    if output_format != "rows":
        return error_response(
            request_id,
            "invalid_request",
            "Only output.format='rows' is supported in v1.",
            400,
            retry_hint="Use output.format='rows'.",
            pack_id=spec.pack_id,
            source_id=source_id,
        )
    include_provenance = bool(output.get("include_provenance", False))
    query_scope = build_query_scope(
        spec,
        normalized_region_ids=normalized_region_ids,
        normalized_time=normalized_time,
        raw_compare_filters=raw_compare_filters,
        normalized_sort=normalized_sort,
        requested_sort_count=requested_sort_count,
        metrics=metrics,
        limit=limit,
        output_format=output_format,
        available_start=available_start,
        available_end=available_end,
        field_filter_count=len(field_filter_fields),
    )
    get_api_analytics_metadata(
        req,
        query_scope=query_scope,
        access_lane=current_access_lane(pack_id_hint=spec.pack_id),
    )
    # Corpus-bound Research invokes this executor in-process with the same
    # explicit source/query contract used by Research MCP. Its source boundary
    # and tool limits are the safeguard; the public anti-scan gate would make
    # the two supported Research surfaces disagree on the same query.
    scope_rejection = None if getattr(req.state, "research_source_contract", False) else query_scope_rejection(query_scope)
    if (
        scope_rejection
        and query_scope_is_count_probe_eligible(scope_rejection)
        and str(os.getenv("QUERY_SCOPE_ROW_COUNT_ENABLED", "1")).strip() != "0"
    ):
        # The score only estimates scan size. Count the matching rows and
        # admit the request when they fit the requested limit, so a narrow
        # but long query (one volcano across a century) is not refused.
        matching_rows: int | None = None
        try:
            count_rows = await run_mcp_blocking(
                "get_data",
                execute_dataset_query,
                spec,
                select_columns=[],
                exact_filters=exact_filters or None,
                in_filters=in_filters or None,
                hierarchical_prefix_filters=hierarchical_prefix_filters or None,
                compare_filters=compare_filters or None,
                count_only=True,
            )
            matching_rows = int((count_rows or [{}])[0].get("row_count"))
        except Exception:
            matching_rows = None
        if matching_rows is not None:
            query_scope["matching_rows"] = matching_rows
            if matching_rows <= limit:
                query_scope["admitted_by_row_count"] = True
                scope_rejection = None
            else:
                scope_rejection = query_scope_rejection(query_scope, matching_rows=matching_rows)
    if scope_rejection:
        return error_response(
            request_id,
            str(scope_rejection["code"]),
            str(scope_rejection["message"]),
            400,
            details=scope_rejection.get("details") if isinstance(scope_rejection.get("details"), dict) else None,
            retry_hint=str(scope_rejection.get("retry_hint") or ""),
            pack_id=spec.pack_id,
            source_id=source_id,
        )

    request_fingerprint_payload = build_request_fingerprint_payload(
        source_id=spec.source_id,
        pack_id=spec.pack_id,
        query_mode=spec.query_mode,
        metrics=metrics,
        normalized_region_ids=normalized_region_ids,
        normalized_time=normalized_time,
        equals_filters=equals_filters,
        compare_filters=compare_filters,
        normalized_sort=normalized_sort,
        limit=limit,
        output_format=output_format,
    )
    request_fingerprint = build_request_fingerprint_hash(request_fingerprint_payload)
    # Namespaced identity, so an account id can never collide with an IP hash
    # and unidentified callers never share one "anonymous" bucket.
    caller_binding = caller_identity.binding

    settlement_id: str | None = None
    verifier_payload: dict[str, Any] | None = None
    amount_charged_usdc_base_units: int | None = None
    if artifact_token is not None:
        token_limit = int(os.getenv("ARTIFACT_TOKEN_RATE_LIMIT", "20"))
        token_window = int(os.getenv("ARTIFACT_TOKEN_RATE_WINDOW_SECONDS", "60"))
        allowed, retry_after = rate_limiter.check(
            f"artifact_token:{artifact_token}",
            limit=token_limit,
            window_seconds=token_window,
        )
        if not allowed:
            return error_response(
                request_id,
                "rate_limited",
                "Too many requests for this access token. Please slow down and try again shortly.",
                429,
                retry_hint=f"Retry after {retry_after} seconds.",
                pack_id=spec.pack_id,
                source_id=source_id,
            )
        get_api_analytics_metadata(
            req,
            query_scope=query_scope,
            access_lane=current_access_lane(pack_id_hint=spec.pack_id),
        )
        existing_meta = getattr(req.state, "analytics_metadata", {})
        existing_meta["artifact_token_id"] = artifact_token_id
        req.state.analytics_metadata = existing_meta
    elif commercial_verifier_required:
        if not commercial_access_enabled():
            return error_response(
                request_id,
                "commercial_access_unavailable",
                "This paid endpoint requires a hosted commercial-access verifier.",
                503,
                retry_hint="Use the free discovery endpoints or retry against a runtime with commercial access enabled.",
                pack_id=spec.pack_id,
                source_id=source_id,
            )
        if not commercial_access_internal_token():
            return error_response(
                request_id,
                "commercial_access_unavailable",
                "Commercial access verifier is not configured for this runtime.",
                503,
                retry_hint="Retry on the hosted runtime after verifier configuration is complete.",
                pack_id=spec.pack_id,
                source_id=source_id,
            )
        try:
            verifier_status, verifier_payload = await asyncio.to_thread(
                post_commercial_access,
                COMMERCIAL_ACCESS_CHECK_PATH,
                {
                    "request_id": request_id,
                    "capability_id": "dataset_query",
                    "resource": {
                        "method": "POST",
                        "path": "/api/v1/query/dataset",
                    },
                    "forwarded_headers": forwarded_commercial_headers(req),
                    "subject": {
                        "auth_present": bool(auth_user_id),
                        "user_id": auth_user_id,
                    },
                    "request_context": {
                        "pack_id": spec.pack_id,
                        "source_id": spec.source_id,
                        "request_fingerprint": request_fingerprint,
                        "limit": limit,
                        "query_mode": spec.query_mode,
                        "output_format": output_format,
                        "time_granularity": str(normalized_time.get("granularity") or "") or None,
                        "scope": query_scope,
                    },
                    "caller": {
                        "auth_user_id": caller_identity.auth_user_id,
                        "ip_hash": ip_hash,
                        "caller_binding": caller_binding,
                        # The verifier spends credits only on a verified
                        # identity; a weak one is a throttle key, not authority.
                        "caller_kind": caller_identity.kind,
                        "caller_confidence": caller_identity.confidence,
                        # Explicit spend authority. A verified API key still
                        # cannot move money without the credits:spend scope, so
                        # the verifier must not re-derive this from confidence.
                        "can_spend_credits": caller_identity.can_spend_credits,
                    },
                },
            )
        except Exception as exc:
            return error_response(
                request_id,
                "commercial_access_unavailable",
                f"Commercial access verifier failed: {exc}",
                503,
                retry_hint="Retry after the hosted verifier is available.",
                pack_id=spec.pack_id,
                source_id=source_id,
            )

        verifier_status_name = str((verifier_payload or {}).get("status") or "").strip().lower()
        payment_rail = str((verifier_payload or {}).get("rail") or "").strip() or None
        amount_charged_usdc_base_units = pricing_amount_usdc_base_units(verifier_payload)
        if verifier_status_name == "challenge":
            response = commercial_access_response(
                request_id,
                verifier_payload,
                pack_id=spec.pack_id,
                source_id=source_id,
            )
            req.state.analytics_error_code = str((verifier_payload or {}).get("code") or "commercial_access_required")
            payload_size_bytes = len(getattr(response, "body", b"") or b"")
            log_api_query_event(
                request_id=request_id,
                capability_id="dataset_query",
                pack_id=spec.pack_id,
                source_id=spec.source_id,
                decision="challenge",
                payment_rail=payment_rail,
                artifact_token_id=artifact_token_id,
                auth_user_id=auth_user_id,
                ip_hash=ip_hash,
                user_agent=user_agent,
                execution_latency_ms=int((time.perf_counter() - started_at) * 1000),
                row_count=0,
                response_size_bytes=payload_size_bytes,
                status_code=response.status_code,
                warnings_count=0,
                error_code=str((verifier_payload or {}).get("code") or "commercial_access_required"),
                query_granularity=str(normalized_time.get("granularity") or "") or None,
                amount_charged_usdc_base_units=amount_charged_usdc_base_units,
                revenue_attributed_usdc_base_units=None,
                metadata=get_api_analytics_metadata(
                    req,
                    request_fingerprint=request_fingerprint,
                    query_scope=query_scope,
                    access_lane=current_access_lane(pack_id_hint=spec.pack_id),
                ),
            )
            return response
        if verifier_status_name != "allow":
            verifier_context = (verifier_payload or {}).get("context") or {}
            verifier_details = verifier_context if isinstance(verifier_context, dict) and verifier_context else None
            verifier_retry_hint = str((verifier_payload or {}).get("retry_hint") or "").strip() or None
            return error_response(
                request_id,
                str((verifier_payload or {}).get("code") or "commercial_access_denied"),
                str((verifier_payload or {}).get("message") or "Commercial access denied."),
                int((verifier_payload or {}).get("http_status") or verifier_status or 403),
                details=verifier_details,
                retry_hint=verifier_retry_hint or "Retry after satisfying the requested commercial-access challenge.",
                pack_id=spec.pack_id,
                source_id=source_id,
            )
        settlement = (verifier_payload or {}).get("settlement") or {}
        settlement_id = str(settlement.get("settlement_id") or "").strip() or None

    selected_source_metadata = load_source_metadata(spec.metadata_source_id or spec.source_id) or {}
    declared_row_dimensions = selected_source_metadata.get("dimensions") or {}
    metric_dimension_sets = [
        set((selected_source_metadata.get("metrics") or {}).get(metric, {}).get("applicable_dimensions") or [])
        for metric in metrics
    ]
    applicable_dimensions = set().union(*metric_dimension_sets) if any(metric_dimension_sets) else None
    row_dimension_columns = [
        column for column, definition in declared_row_dimensions.items()
        if isinstance(definition, dict) and definition.get("return_in_rows") is True
        and (applicable_dimensions is None or column in applicable_dimensions)
        and column in available_columns and column in spec.filterable_fields
    ] if isinstance(declared_row_dimensions, dict) and not selected_dimensions else []
    select_columns = [] if selected_dimensions else [spec.location_field]
    select_columns += metric_columns
    for dimension_column in row_dimension_columns:
        if dimension_column not in select_columns:
            select_columns.append(dimension_column)
    if spec.time_field and not selected_dimensions:
        select_columns.insert(1, spec.time_field)
    event_identity_columns: list[str] = []
    if spec.query_mode == "single_source_events" and not selected_dimensions:
        event_identity_columns = [
            column for column in ("event_id", "source_event_id")
            if column in available_columns
        ]
        for identity_column in reversed(event_identity_columns):
            if identity_column not in select_columns:
                select_columns.insert(0, identity_column)
    event_label_fields: list[str] = []
    if spec.query_mode == "single_source_events" and not selected_dimensions:
        event_label_fields = [
            column for column in _event_label_fields(spec, exclude=set(metric_columns))
            if column in available_columns
        ]
        for label_field in event_label_fields:
            if label_field not in select_columns:
                select_columns.append(label_field)
    for sort_field, _sort_direction in sort_items:
        if sort_field not in select_columns:
            select_columns.append(sort_field)

    try:
        concurrency_keys = [caller_key]
        if caller_identity.is_anonymous and ip_hash:
            concurrency_keys.append(f"ip:{ip_hash}")
        async with AsyncExitStack() as concurrency_stack:
            for concurrency_key in dict.fromkeys(concurrency_keys):
                await concurrency_stack.enter_async_context(acquire_query_slot(concurrency_key))
            rows = await run_mcp_blocking(
                "get_data",
                execute_dataset_query,
                spec,
                select_columns=select_columns,
                exact_filters=exact_filters or None,
                in_filters=in_filters or None,
                hierarchical_prefix_filters=hierarchical_prefix_filters or None,
                compare_filters=compare_filters or None,
                sort_items=sort_items,
                limit=limit + 1,
                offset=offset,
                aggregate_dimension_columns=[dimension.column for dimension in selected_dimensions] if selected_dimensions else None,
                aggregate_label_columns=label_columns or None,
                require_any_non_null_columns=metric_columns if not selected_dimensions else None,
            )
    except QueryConcurrencyLimitError as exc:
        return error_response(
            request_id,
            exc.code,
            exc.message,
            429,
            details=exc.details,
            retry_hint="Retry after in-flight requests complete or reduce caller concurrency.",
            pack_id=spec.pack_id,
            source_id=source_id,
        )
    except MCPExecutionCapacityError as exc:
        return error_response(
            request_id,
            "query_capacity_busy",
            str(exc),
            429,
            retry_hint="Retry after another data or geometry request finishes.",
            pack_id=spec.pack_id,
            source_id=source_id,
        )
    except MCPExecutionTimeoutError as exc:
        return error_response(
            request_id,
            "query_timeout",
            str(exc),
            504,
            retry_hint="Reduce the requested scope, time range, metrics, or row limit.",
            pack_id=spec.pack_id,
            source_id=source_id,
        )

    metric_units = {
        metric: (selected_source_metadata.get("metrics") or {}).get(metric, {}).get("unit")
        for metric in metrics
    }
    row_annotations = selected_source_metadata.get("row_annotations") or {}
    if not isinstance(row_annotations, dict):
        row_annotations = {}
    response_rows: list[dict[str, Any]] = []
    null_only_rows_omitted = 0
    for row in rows:
        shaped: dict[str, Any] = {}
        if selected_dimensions:
            shaped["dimensions"] = {
                dimension.dimension_id: json_safe_value(row.get(dimension.column))
                for dimension in selected_dimensions
            }
            if label_columns:
                shaped["labels"] = {column: json_safe_value(row.get(column)) for column in label_columns}
        else:
            shaped["loc_id"] = json_safe_value(row.get(spec.location_field))
            for identity_column in event_identity_columns:
                shaped[identity_column] = json_safe_value(row.get(identity_column))
            for label_field in event_label_fields:
                shaped[label_field] = json_safe_value(row.get(label_field))
        if spec.time_field and not selected_dimensions:
            shaped[spec.time_field] = json_safe_value(format_query_time_value(row.get(spec.time_field)))
        if row_dimension_columns:
            shaped["row_dimensions"] = {}
            for column in row_dimension_columns:
                if row.get(column) is None:
                    continue
                value = json_safe_value(row.get(column))
                definition = declared_row_dimensions.get(column) or {}
                if definition.get("value_type") == "integer" and isinstance(value, float) and value.is_integer():
                    value = int(value)
                shaped["row_dimensions"][column] = value
        if row_annotations:
            shaped["row_annotations"] = dict(row_annotations)
        non_null_metric_count = 0
        for metric in metrics:
            metric_column = spec.metrics[metric].column
            metric_value = json_safe_value(row.get(metric_column))
            shaped[metric] = metric_value
            if metric_value is not None:
                non_null_metric_count += 1
        if non_null_metric_count == 0:
            null_only_rows_omitted += 1
            continue
        stated_units = {metric: unit for metric, unit in metric_units.items() if unit}
        if stated_units:
            shaped["metric_units"] = stated_units
        response_rows.append(shaped)

    filters_applied: dict[str, Any] = {}
    if normalized_region_ids:
        filters_applied["region_ids"] = normalized_region_ids
    if normalized_time:
        filters_applied["time"] = normalized_time
    if equals_filters:
        filters_applied["equals"] = equals_filters
    if raw_compare_filters:
        filters_applied["compare"] = raw_compare_filters

    truncated = len(response_rows) > limit
    response_rows = response_rows[:limit]
    next_offset = offset + len(response_rows) if truncated and offset + len(response_rows) <= 10000 else None
    warnings: list[dict[str, Any]] = []
    if unrecognized_region_ids:
        warnings.append({
            "code": "unrecognized_region_ids",
            "message": "Some requested region ids were not recognized and were omitted; check the catalog for valid loc_ids.",
            "region_ids": unrecognized_region_ids,
        })
    if not response_rows:
        warnings.append({"code": "no_rows_matched",
                         "message": "No rows matched these metrics and filters; this does not mean the measured value is zero. Inspect get_pack coverage and the requested geography level.",
                         **({"region_ids": normalized_region_ids} if normalized_region_ids else {})})
    if truncated:
        warnings.append({"code": "result_limit_reached",
                         "message": ("More rows match. Pass next_offset with the same filters and sort to continue."
                                     if next_offset is not None else
                                     "More rows match beyond the paging ceiling; narrow the filters to continue."),
                         "next_offset": next_offset})
    if (normalized_region_ids and not selected_dimensions and len(response_rows) < limit
            and selected_source_metadata.get("geographic_level") in {"country", "admin_0", 0}):
        returned_region_ids = {str(row.get("loc_id")) for row in response_rows}
        missing_region_ids = sorted(set(normalized_region_ids) - returned_region_ids)
        if missing_region_ids:
            warnings.append({
                "code": "requested_regions_without_rows",
                "message": "Some requested regions have no rows for this metric and filter; absence does not mean zero.",
                "region_ids": missing_region_ids,
                "outside_admin0_scope": [region for region in missing_region_ids if "-" in region]
                if selected_source_metadata.get("geographic_level") in {"country", "admin_0", 0} else [],
            })
    if null_only_rows_omitted:
        warnings.append(
            {
                "code": "null_only_rows_omitted",
                "message": "Rows where all requested metrics were null were omitted.",
                "count": null_only_rows_omitted,
            }
        )
    metric_response_contract = collect_metric_response_contract(
        spec.source_id,
        metrics,
        normalized_time=normalized_time,
        load_source_metadata_func=load_source_metadata,
    )
    warnings.extend(metric_response_contract["warnings"])
    column_to_metric = {spec.metrics[metric].column: metric for metric in metrics}
    metric_uses: dict[str, list[str]] = {}
    for sort_field, _direction in sort_items:
        if sort_field in column_to_metric:
            metric_uses.setdefault(column_to_metric[sort_field], []).append("sort")
    for compare_field, _op, _value in compare_filters:
        if compare_field in column_to_metric:
            metric_uses.setdefault(column_to_metric[compare_field], []).append("compare")
    if len(metrics) == 1 and metrics[0] != "event_count":
        metric_uses.setdefault(metrics[0], []).append("only_metric")
    warnings.extend(
        collect_sparse_metric_warnings(
            metric_response_contract["metric_availability"],
            metric_uses=metric_uses,
        )
    )
    if normalized_region_ids and not selected_dimensions:
        outside_warning = await _country_events_outside_regions(
            spec,
            region_ids=normalized_region_ids,
            exact_filters={
                key: value for key, value in exact_filters.items() if key != spec.location_field
            },
            in_filters={
                key: value for key, value in in_filters.items() if key != spec.location_field
            },
            compare_filters=compare_filters,
        )
        if outside_warning:
            warnings.append(outside_warning)

    payload_out: dict[str, Any] = {
        "request_id": request_id,
        "capability_id": "dataset_query",
        "source_id": spec.source_id,
        "metrics": metrics,
        "query_mode": spec.query_mode,
        "filters_applied": filters_applied,
        "sort": normalized_sort,
        "sort_defaulted": sort_defaulted,
        "aggregation": {"dimensions": dimension_ids, "include_labels": label_columns} if selected_dimensions else None,
        "row_count": len(response_rows),
        "offset": offset,
        "truncated": truncated,
        "next_offset": next_offset,
        "rows": response_rows,
        "metric_units": metric_units,
        "warnings": warnings,
        "metric_availability": metric_response_contract["metric_availability"],
        "response_obligations": metric_response_contract["response_obligations"],
    }
    if event_label_fields:
        payload_out["label_fields"] = event_label_fields
    if query_scope.get("admitted_by_row_count"):
        payload_out["scope_note"] = (
            f"Admitted after a row count: {query_scope.get('matching_rows')} rows matched, "
            f"within the requested limit of {limit}."
        )
    from material_policy_shared import query_result_citation

    result_citation = query_result_citation(
        source_material_record,
        _pack_material_record(str(spec.pack_id or "")),
        accessed=datetime.now(timezone.utc).date().isoformat(),
    )
    if result_citation:
        payload_out["citation"] = result_citation
    if include_provenance:
        payload_out["provenance"] = {
            "pack_id": spec.pack_id,
            "source_ids": [spec.source_id],
        }

    if settlement_id:
        try:
            settled, settlement_payload = await asyncio.to_thread(
                settle_commercial_access,
                request_id,
                settlement_id,
                success=True,
                request_fingerprint=request_fingerprint,
                caller_binding=caller_binding,
            )
        except Exception as exc:
            req.state.analytics_settlement_failed = True
            return error_response(
                request_id,
                "commercial_access_verifier_error",
                f"Commercial settlement failed: {exc}",
                502,
                retry_hint="Retry the paid request after verifier settlement is healthy.",
                pack_id=spec.pack_id,
                source_id=source_id,
            )
        if not settled:
            req.state.analytics_settlement_failed = True
            return error_response(
                request_id,
                str((settlement_payload or {}).get("code") or "commercial_access_verifier_error"),
                str((settlement_payload or {}).get("message") or "Commercial settlement failed."),
                int((settlement_payload or {}).get("http_status") or 502),
                retry_hint="Retry the paid request after verifier settlement is healthy.",
                pack_id=spec.pack_id,
                source_id=source_id,
            )

    response = JSONResponse(payload_out)
    if settlement_id:
        for key, value in settlement_headers(settlement_payload).items():
            response.headers[key] = value
    response_size_bytes = len(json.dumps(payload_out, ensure_ascii=False).encode("utf-8"))
    log_api_query_event(
        request_id=request_id,
        capability_id="dataset_query",
        pack_id=spec.pack_id,
        source_id=spec.source_id,
        decision="allow",
        payment_rail=payment_rail,
        artifact_token_id=artifact_token_id,
        auth_user_id=auth_user_id,
        ip_hash=ip_hash,
        user_agent=user_agent,
        execution_latency_ms=int((time.perf_counter() - started_at) * 1000),
        row_count=len(response_rows),
        response_size_bytes=response_size_bytes,
        status_code=200,
        warnings_count=len(warnings),
        error_code=None,
        query_granularity=str(normalized_time.get("granularity") or "") or None,
        settlement_id=settlement_id,
        amount_charged_usdc_base_units=amount_charged_usdc_base_units,
        revenue_attributed_usdc_base_units=amount_charged_usdc_base_units,
        metadata=get_api_analytics_metadata(
            req,
            request_fingerprint=request_fingerprint,
            query_scope=query_scope,
            access_lane=current_access_lane(pack_id_hint=spec.pack_id),
        ),
    )
    return response


@router.post("/api/v1/query/dataset")
async def query_dataset(req: Request):
    try:
        payload = await req.json()
    except Exception:
        return build_api_error_response(
            None,
            "invalid_request",
            "Request body must be valid JSON.",
            400,
            retry_hint="Send a JSON body matching the query_dataset contract.",
        )
    if not isinstance(payload, dict):
        return build_api_error_response(
            None,
            "invalid_request",
            "Request body must be a JSON object.",
            400,
            retry_hint="Send a JSON object matching the query_dataset contract.",
        )
    return await execute_query_dataset_payload(req, payload)



