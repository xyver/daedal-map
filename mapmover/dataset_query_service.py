"""Shared dataset query execution for HTTP, MCP and installed research tools."""

from __future__ import annotations

import asyncio
from contextlib import AsyncExitStack
from dataclasses import replace
from datetime import date, datetime, timezone
import hashlib
import json
import logging
import os
import re
import math
import time
from typing import Any

from fastapi import Request
from fastapi.responses import JSONResponse, Response

from contracts.disaster_results import DISASTER_PACKS, annotate_disaster_rows, result_contract, supporting_columns
from contracts.metric_scope import DAMAGE_SCOPES, add_metric_scopes
from contracts.hurricane_impacts import IMPACT_SCOPE_CODEBOOKS, STORM_LABEL_COLUMNS
from contracts.metric_availability import DFO_EVENT_IMPACT_SCOPE, is_dfo_v090
from mapmover.caller_identity import resolve_caller_identity
from mapmover.runtime_config import cloud_internal_api_token
from mapmover.api_query_commercial import (
    COMMERCIAL_ACCESS_CHECK_PATH,
    commercial_access_enabled,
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
from mapmover.resource_policy import current_policy
from mapmover.runtime_config import mcp_text_inline_limit_bytes
from mapmover.api_query_limits import QueryConcurrencyLimitError, acquire_query_slot
from mapmover.mcp_execution import (
    MCPExecutionCapacityError,
    MCPExecutionTimeoutError,
    run_mcp_blocking,
)
from mapmover.api_query_runtime import format_query_time_value
from mapmover.api_query_scope import (
    build_query_scope,
    normalize_region_ids,
    parse_time_filter,
    query_scope_rejection,
    validate_metrics,
)
from mapmover.api_query_shared import (
    build_api_error_response,
    build_request_fingerprint_payload,
    get_api_analytics_metadata,
    json_safe,
    normalize_api_request_id,
    request_fingerprint as build_request_fingerprint_hash,
)
from mapmover.auth_context import get_authenticated_user
from mapmover.api_query_runtime import (
    invalid_profile_fields,
    stable_row_sort,
    text_query_fields,
    api_source_ready,
    execute_dataset_query,
    get_api_source_columns,
    get_api_source_spec,
    get_api_source_time_bounds,
    is_temporal_time_field,
    normalize_time_granularity,
    resolve_effective_time_spec,
    resolve_pack_source_for_query,
)
from mapmover.geography import get_country_names_from_codes
from mapmover.logging_analytics import hash_ip_for_analytics, log_api_query_event
from mapmover.runtime.admin_hierarchy import infer_admin_level_from_loc_id
from mapmover.runtime.filter_primitives import resolve_exact_id_filter_field
from mapmover.runtime.geography_reference import classify_loc_id_family
from mapmover.runtime.source_response_semantics import (
    collect_metric_response_contract,
)
from mapmover.data_loading import (
    load_source_metadata, source_material_record as _source_material_record,
    pack_material_record as _pack_material_record,
)
from mapmover.security import get_client_ip, is_local_loopback_request, rate_limiter


EXACT_ID_ALIAS_FIELDS = {"event_id", "storm_id", "fire_id", "id"}
EVENT_LABEL_FIELDS = {
    "floods": ("end_timestamp",),
    "noaa_storm_events_floods": ("end_timestamp",),
    "hurricanes": ("name", "event_anchor_method", "max_wind_source", "end_timestamp"),
    "tsunamis_events": ("source_country",),
    "volcanoes_events": ("volcano_name", "end_timestamp", "end_year"),
    "tornadoes": ("origin_county_basis",),
    "usgs_postfire_impacts": ("fire_name", "flow_window_start", "flow_window_end", "location_basis"),
    "wildfires_events": ("reported_fire_name", "time_precision"),
    "wildfire_reviewed_events": ("reported_fire_name", "time_precision", "reviewed_alias_event_id"),
}
DISASTER_ADMIN_AGGREGATES = {"earthquake_aggregates", "hurricane_aggregates", "noaa_flood_aggregates", "volcano_aggregates"}
EVENT_METRIC_VALUE_SCOPES = {
    **{source: {name: entry[0] for name, entry in fields.items()} for source, fields in DAMAGE_SCOPES.items()},
    "hurricanes": {"nhc_reported_us_damage_usd": "us_storm_total"},
    "tornadoes": {"reported_property_damage_usd": "source_segment", "reported_crop_damage_usd": "source_segment"},
}


_HOSTED_MAX_OFFSET = 10_000
_HOSTED_SAMPLE_OPTIONS = (
    "Check account or paid access where available for this pack. "
    "For bulk analysis, use local tools with an eligible installed data pack."
)


def _text_page_length(rows: list[dict], limit: int, budget: int) -> int:
    """Keep whole records. Even a single oversized record survives in structuredContent."""
    used = 2
    for index, row in enumerate(rows[:limit]):
        used += len(json.dumps(row, ensure_ascii=False).encode("utf-8")) + (2 if index else 0)
        if used > budget:
            return max(1, index)
    return min(limit, len(rows))


def _source_access_facts(metadata: dict[str, Any]) -> tuple[set[str], bool]:
    """Read the same generated material-policy contract used by geometry."""
    from contracts.material_policy import material_access_facts

    facts = material_access_facts(metadata)
    permission = str(facts.get("permission") or "").strip().lower()
    return ({permission} if permission else set()), bool(facts.get("publication_cleared"))


def acs_count_guidance(metrics):
    if "housing_units" in metrics:
        return "The decennial PL population count cannot answer a housing-unit query. Use the ACS housing estimate."
    if "population" in metrics:
        return "For an official population count select the matching decennial PL source and metric value."
    return ""


def _get_request_ip(request: Request) -> str | None:
    return get_client_ip(request)


def _query_metadata(source_id):
    metadata = load_source_metadata(source_id)
    if not metadata or not source_id.startswith("usa_census_2000_"):
        return metadata
    from contracts.census_discovery import SF2000

    metrics = metadata.get("metrics") or {}
    if source_id in SF2000 and "value" in metrics and "population" not in metrics:
        return {**metadata, "metrics": {**metrics, "population": metrics["value"]}}
    return metadata


def _coerce_temporal_bound_value(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, date):
        parsed = datetime(value.year, value.month, value.day)
    else:
        text = str(value or "").strip()
        if not text:
            return None
        if re.fullmatch(r"[0-9]{4}", text):
            text += "-01-01"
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


_COMPARE_OPERATORS = {"=", "!=", ">", ">=", "<", "<="}


class _DatasetQueryRun:
    """State and stages of one POST /api/v1/query/dataset execution.

    Each stage returns a Response when it rejects the request and None when
    the request may continue. Stages run in the order listed in ``execute``.
    """

    archive_plan: dict[str, Any] | None = None
    event_total = False

    def __init__(self, req: Request, payload: dict[str, Any]) -> None:
        self.req = req
        self.payload = payload
        self.started_at = time.perf_counter()
        auth_user = get_authenticated_user(req)
        self.auth_user_id = str((auth_user or {}).get("id") or "").strip() or None
        self.ip_hash = hash_ip_for_analytics(_get_request_ip(req))
        self.caller_identity = resolve_caller_identity(req, auth_user=auth_user, ip_hash=self.ip_hash)
        # Namespaced identity, so an account id can never collide with an IP
        # hash and unidentified callers never share one "anonymous" bucket.
        self.caller_key = self.caller_identity.binding
        self.user_agent = req.headers.get("user-agent", "").strip() or None
        self.payment_rail: str | None = None
        self.artifact_token_id: str | None = None
        self.artifact_token = get_trusted_artifact_token(req)
        self.request_fingerprint: str | None = None
        self.query_scope: dict[str, Any] | None = None
        self.selective_scope_rejection: dict[str, Any] | None = None
        self.rank_probe = None
        self.effective_access_lane: str | None = None

        self.request_id: str | None = None
        self.source_id = ""
        self.pack_id = ""
        self.resolved_from_pack = False
        self.raw_time_filter: Any = None
        self.requested_granularity: Any = None
        self.normalized_requested_granularity: Any = None
        self.spec: Any = None
        self.commercial_verifier_required = False
        self.available_columns: set[str] = set()
        self.source_time_granularity: Any = None
        self.metrics: list[str] = []
        self.metric_error_details: dict[str, Any] = {}
        self.filters: dict[str, Any] = {}
        self.normalized_region_ids: list[str] = []
        self.unrecognized_region_ids: list[str] = []
        self.time_filter: Any = None
        self.exact_filters: dict[str, Any] = {}
        self.in_filters: dict[str, list[Any]] = {}
        self.hierarchical_prefix_filters: dict[str, list[str]] = {}
        self.compare_filters: list[tuple[str, str, Any]] = []
        self.normalized_time: dict[str, Any] = {}
        self.equals_filters: Any = {}
        self.raw_compare_filters: Any = []
        self.dimension_ids: list[str] = []
        self.selected_dimensions: list[Any] = []
        self.label_columns: list[str] = []
        self.limit = 0
        self.offset = 0
        self.truncated = False
        self.next_offset: int | None = None
        self.sort_defaulted = False
        self.requested_sort_count = 0
        self.metric_columns: list[str] = []
        self.normalized_sort: list[dict[str, str]] = []
        self.sort_items: list[tuple[str, str]] = []
        self.available_start: Any = None
        self.available_end: Any = None
        self.output_format = "rows"
        self.include_provenance = False
        self.exact_region_selection = False
        self.climate_aliases: dict[str, str] | None = {}
        self.settlement_id: str | None = None
        self.settlement_payload: Any = None
        self.amount_charged_usdc_base_units: int | None = None
        self.select_columns: list[str] = []
        self.event_identity_columns: list[str] = []
        self.event_label_columns: list[str] = []
        self.row_dimension_columns: list[str] = []
        self.default_admin_level: int | None = None

        if self.artifact_token is not None:
            self.payment_rail = "trusted_artifact"
            self.artifact_token_id = hashlib.sha256(self.artifact_token.encode()).hexdigest()[:8]
            existing_meta = getattr(req.state, "analytics_metadata", {})
            if not isinstance(existing_meta, dict):
                existing_meta = {}
            existing_meta["artifact_token_id"] = self.artifact_token_id
            req.state.analytics_metadata = existing_meta

    # ------------------------------------------------------------------
    # Shared helpers: access lane, error responses, usage logging
    # ------------------------------------------------------------------

    def current_access_lane(self, *, pack_id_hint: str | None = None) -> str:
        if self.payment_rail == "trusted_artifact":
            return "trusted_artifact"
        if self.payment_rail == "local_installed":
            return "local_installed"
        if self.payment_rail:
            return "paid"
        if self.effective_access_lane:
            return self.effective_access_lane
        if pack_id_hint and pack_requires_commercial_access(pack_id_hint):
            return "paid"
        return "free"

    def log_event(
        self,
        *,
        pack_id: str,
        source_id: str,
        decision: str,
        row_count: int,
        response_size_bytes: int,
        status_code: int,
        warnings_count: int,
        error_code: str | None,
        lane_hint: str | None,
        **extra: Any,
    ) -> None:
        log_api_query_event(
            request_id=self.request_id,
            capability_id="dataset_query",
            pack_id=pack_id,
            source_id=source_id,
            decision=decision,
            payment_rail=self.payment_rail,
            artifact_token_id=self.artifact_token_id,
            auth_user_id=self.auth_user_id,
            ip_hash=self.ip_hash,
            user_agent=self.user_agent,
            execution_latency_ms=int((time.perf_counter() - self.started_at) * 1000),
            row_count=row_count,
            response_size_bytes=response_size_bytes,
            status_code=status_code,
            warnings_count=warnings_count,
            error_code=error_code,
            **extra,
            metadata=get_api_analytics_metadata(
                self.req,
                request_fingerprint=self.request_fingerprint,
                query_scope=self.query_scope,
                access_lane=self.current_access_lane(pack_id_hint=lane_hint),
            ),
        )

    def error(
        self,
        code: str,
        message: str,
        status_code: int,
        *,
        details: dict[str, Any] | None = None,
        retry_hint: str | None = None,
        pack_id: str | None = None,
        source_id: str | None = None,
    ) -> JSONResponse:
        self.req.state.analytics_error_code = code
        self.req.state.analytics_concurrency_rejected = status_code == 429
        if status_code == 429:
            details = {"retry_after": 2, **(details or {})}
            retry_hint = "Wait %s seconds, then retry one request at a time." % details["retry_after"]
        response = build_api_error_response(
            self.request_id,
            code,
            message,
            status_code,
            details=details,
            retry_hint=retry_hint,
        )
        if status_code == 429:
            response.headers["Retry-After"] = str(details["retry_after"])
        if self.request_id and source_id:
            self.log_event(
                pack_id=pack_id or "unknown",
                source_id=source_id,
                decision="deny",
                row_count=0,
                response_size_bytes=len(response.body or b""),
                status_code=status_code,
                warnings_count=0,
                error_code=code,
                lane_hint=pack_id,
            )
        return response

    def spec_error(
        self,
        code: str,
        message: str,
        status_code: int,
        *,
        details: dict[str, Any] | None = None,
        retry_hint: str | None = None,
    ) -> JSONResponse:
        """Error for a request whose source is already resolved."""
        return self.error(
            code,
            message,
            status_code,
            details=details,
            retry_hint=retry_hint,
            pack_id=self.spec.pack_id,
            source_id=self.source_id,
        )

    # ------------------------------------------------------------------
    # Stage: request parsing, pack/source resolution
    # ------------------------------------------------------------------

    def _pack_resolution_error(self, pack_id: str, pack_resolution: dict[str, Any]) -> JSONResponse | None:
        resolution = str(pack_resolution.get("resolution") or "")
        if resolution == "no_compatible_source":
            return self.error("no_compatible_source", "No table covers this geography and time selection.",
                              400, details={"source_ids": pack_resolution["required_sources"]},
                              retry_hint="Check source coverage and select a compatible source_id or a shorter range.")
        if resolution == "unknown_metrics":
            return self.error(
                "metric_not_available",
                "One or more metrics are not available in this pack.",
                400,
                details={"unknown_metrics": pack_resolution.get("unknown_metrics") or []},
                retry_hint="Choose metrics listed for this pack in the catalog.",
                pack_id=pack_id,
                source_id="unknown",
            )
        if resolution == "multi_source_required":
            return self.error(
                "multi_source_not_supported",
                "This pack requires multiple sources for the requested metrics.",
                400,
                details={"required_sources": pack_resolution.get("required_sources") or []},
                retry_hint="Choose metrics that can be satisfied by one source, or query a specific source_id.",
                pack_id=pack_id,
                source_id="unknown",
            )
        if resolution == "unsupported_granularity":
            return self.error(
                "invalid_time_range",
                f"Requested granularity '{self.requested_granularity}' is not supported for pack '{pack_id}'.",
                400,
                details={"supported_granularities": pack_resolution.get("supported_granularities") or []},
                retry_hint="Choose one of the supported granularities for this pack.",
                pack_id=pack_id,
                source_id="unknown",
            )
        if resolution == "unknown_pack_sources":
            return self.error(
                "unknown_source",
                f"Pack '{pack_id}' does not have a published API-ready execution source.",
                404,
                retry_hint="Choose a different published pack, or query a published source_id directly.",
                pack_id=pack_id,
                source_id="unknown",
            )
        if resolution == "ambiguous_default_source":
            return self.error(
                "multi_source_not_supported",
                f"Pack '{pack_id}' needs metrics or a specific source_id to choose the right execution source.",
                400,
                details={"required_sources": pack_resolution.get("required_sources") or []},
                retry_hint="Provide metrics, or query a specific source_id from this pack.",
                pack_id=pack_id,
                source_id="unknown",
            )
        return None

    def resolve_source(self) -> JSONResponse | None:
        """Parse source_id/pack_id/metrics/granularity and resolve one source id."""
        req = self.req
        payload = self.payload
        self.request_id = normalize_api_request_id(payload)
        req.state.analytics_request_id = self.request_id

        source_id = str(payload.get("source_id") or "").strip()
        pack_id = str(payload.get("pack_id") or "").strip()
        req.state.analytics_source_id = source_id or None
        req.state.analytics_pack_id = pack_id or None

        if not source_id and not pack_id:
            return self.error(
                "unknown_source",
                "source_id or pack_id is required.",
                404,
                retry_hint="Choose a published source_id from the catalog, or a pack_id with supported metrics.",
                source_id="unknown",
            )

        requested_metrics = [
            str(metric).strip() for metric in (payload.get("metrics") or []) if str(metric).strip()
        ]
        time_filter = payload.get("filters", {}).get("time") if isinstance(payload.get("filters"), dict) else None
        requested_granularity = None
        if isinstance(time_filter, dict):
            requested_granularity = time_filter.get("granularity")
        self.raw_time_filter = time_filter
        self.requested_granularity = requested_granularity
        self.normalized_requested_granularity = normalize_time_granularity(requested_granularity)

        if source_id == "usa_census" and not pack_id:
            pack_id, source_id = source_id, ""
        if pack_id == "usa_census" and not source_id and requested_metrics:
            from .runtime.census_comparisons import SUMMARY_METRICS, summary_route
            from .data_loading import load_api_pack_detail
            if requested_metrics == ["value"]:
                from .runtime.census_comparisons import count_route
                directory = load_api_pack_detail(pack_id, hydrate_source_metadata=False) or {}
                filters = payload.get("filters")
                source_id = count_route(filters if isinstance(filters, dict) else {}, directory.get("sources") or [])
                if not source_id:
                    return self.error("census_source_required", "The field value occurs in multiple Census products.",
                                      400, retry_hint="Select source_id or request one decennial count year. "
                                      "Use population for ACS estimates.")
                req.state.analytics_source_id = source_id
                self.resolved_from_pack = True
            elif {key.removesuffix("_moe") for key in requested_metrics} <= SUMMARY_METRICS:
                directory = load_api_pack_detail(pack_id, hydrate_source_metadata=False) or {}
                filters = payload.get("filters")
                choices = summary_route(requested_metrics, filters if isinstance(filters, dict) else {},
                                        directory.get("sources") or [])
                if not choices:
                    return self.error("census_source_required", "No single ACS summary covers this request.",
                                      400, retry_hint="Choose a source_id by year and geography. " + acs_count_guidance(requested_metrics))
                source_id = choices[0]
                self.usa_summary_choice = choices
                req.state.analytics_source_id = source_id
                self.resolved_from_pack = True
        if source_id == "can_census" and not pack_id:
            pack_id, source_id = source_id, ""
        if pack_id == "can_census" and not source_id and requested_metrics:
            from .data_loading import load_api_pack_detail
            from .runtime.statcan import choose_source
            directory = load_api_pack_detail(pack_id, hydrate_source_metadata=False) or {}
            if not directory.get("sources"):
                return self.error("census_directory_unavailable", "Cannot verify the requested geography.",
                                  503, retry_hint="Retry or pass an explicit Census source_id.")
            filters = payload.get("filters")
            source_id, choices = choose_source(directory.get("sources", []), requested_metrics,
                                               filters if isinstance(filters, dict) else {})
            if source_id:
                req.state.analytics_source_id = source_id
                self.resolved_from_pack = True
            if not source_id and choices:
                return self.error("ambiguous_census_source", "Choose a table for the requested geography and years.",
                                  400, details={"source_ids": choices},
                                  retry_hint="Pass source_id from the matching geography and reference period.")
        if source_id and not pack_id and get_api_source_spec(source_id) is None:
            source_as_pack = resolve_pack_source_for_query(
                source_id,
                requested_metrics,
                requested_granularity=requested_granularity,
            )
            if str(source_as_pack.get("resolution") or "").strip() in {"default_source", "single_source"}:
                pack_id = source_id
                source_id = ""
                req.state.analytics_source_id = None
                req.state.analytics_pack_id = pack_id

        if not source_id and pack_id:
            pack_resolution = resolve_pack_source_for_query(
                pack_id,
                requested_metrics,
                filters=payload.get("filters") if isinstance(payload.get("filters"), dict) else None,
                requested_granularity=requested_granularity,
            )
            rejection = self._pack_resolution_error(pack_id, pack_resolution)
            if rejection is not None:
                return rejection
            source_id = str(pack_resolution.get("selected_source_id") or "").strip()
            if not source_id:
                return self.error(
                    "unknown_source",
                    f"Pack '{pack_id}' could not be resolved to a published source.",
                    404,
                    retry_hint="Choose a published source_id from the catalog, or retry with a more specific pack request.",
                    pack_id=pack_id,
                    source_id="unknown",
                )
            req.state.analytics_source_id = source_id
            self.resolved_from_pack = True

        # An explicit source is essential for packs whose event and aggregate
        # sources both publish event_count.  Keep pack_id as the public
        # boundary, but verify that the selected source belongs to it before
        # execution rather than silently routing by metric density.
        if source_id and pack_id:
            explicit_spec = get_api_source_spec(source_id)
            if explicit_spec is None or explicit_spec.pack_id != pack_id:
                return self.error(
                    "source_not_in_pack",
                    f"Source '{source_id}' is not published by pack '{pack_id}'.",
                    400,
                    details={"pack_id": pack_id, "source_id": source_id},
                    retry_hint="Use a source_id returned by get_pack for this exact pack_id.",
                    pack_id=pack_id,
                    source_id=source_id,
                )

        self.source_id = source_id
        self.pack_id = pack_id
        return None

    # ------------------------------------------------------------------
    # Stage: source readiness and hosted access policy
    # ------------------------------------------------------------------

    def check_source_access(self) -> JSONResponse | None:
        req = self.req
        source_id = self.source_id
        pack_id = self.pack_id
        spec = get_api_source_spec(source_id)
        if spec is None:
            retry_hint = (
                "Choose a published source_id from the catalog."
                if not pack_id
                else "Choose a published source within this pack from the catalog."
            )
            return self.error(
                "unknown_source",
                f"Source '{source_id}' is not available on the API lane.",
                404,
                retry_hint=retry_hint,
                pack_id=pack_id or None,
                source_id=source_id or "unknown",
            )
        self.spec = spec

        if not api_source_ready(spec):
            return self.spec_error(
                "source_not_api_ready",
                f"Source '{source_id}' is not available in this runtime.",
                503,
                retry_hint="Try again in a runtime with the published source data installed.",
            )
        req.state.analytics_pack_id = spec.pack_id
        if self.resolved_from_pack:
            req.state.analytics_pack_id = pack_id or spec.pack_id
        local_installed_access = is_local_loopback_request(req)
        metadata_source_id = spec.metadata_source_id or spec.source_id
        source_material_record = _source_material_record(metadata_source_id)
        source_permissions, publication_cleared = _source_access_facts(source_material_record)
        effective_access = pack_effective_access(
            spec.pack_id,
            license_permissions=source_permissions or None,
            publication_cleared=publication_cleared,
            caller_authenticated=bool(self.auth_user_id),
            caller_entitled=self.caller_identity.can_use_included_bulk,
            local_installed=local_installed_access,
            trusted_artifact=self.artifact_token is not None,
        )
        self.effective_access_lane = str(effective_access.get("access_lane") or "") or None
        existing_meta = getattr(req.state, "analytics_metadata", {})
        existing_meta = existing_meta if isinstance(existing_meta, dict) else {}
        req.state.analytics_metadata = {
            **existing_meta,
            "access_policy_revision": effective_access.get("policy_revision"),
            "access_policy_fingerprint": effective_access.get("policy_fingerprint"),
            "effective_access_lane": self.effective_access_lane,
        }
        if not effective_access.get("allow"):
            return self.spec_error(
                "source_access_blocked",
                "This source is not cleared for the requested hosted access lane.",
                503,
                details={"reason_codes": effective_access.get("reason_codes") or []},
                retry_hint="Use a published source or contact the operator about source clearance.",
            )
        from contracts.access_policy import FREE_MCP_FACADES
        if getattr(req.state, "mcp_facade_pack_id", None) in FREE_MCP_FACADES and (
            not effective_access.get("publication_cleared") or effective_access.get("settlement_required")
        ):
            return self.spec_error(
                "free_material_required",
                "This source is not cleared for free hosted retrieval.",
                403,
                retry_hint="Use a source eligible for free access under the active policy.",
            )
        self.commercial_verifier_required = bool(effective_access.get("settlement_required"))
        if self.effective_access_lane == "local_installed":
            self.payment_rail = "local_installed"
        self.available_columns = get_api_source_columns(spec)
        return None

    # ------------------------------------------------------------------
    # Stage: time granularity and metric validation
    # ------------------------------------------------------------------

    def validate_granularity_and_metrics(self) -> JSONResponse | None:
        spec = self.spec
        # Capture the source's own (pre-mixed-temporal) granularity before
        # resolve_effective_time_spec can rewrite it to "timestamp" for query
        # purposes. The bounds check needs to know whether rows are genuinely
        # yearly-stamped (year-start), which the "timestamp" override does not
        # change.
        self.source_time_granularity = spec.time_granularity
        spec = resolve_effective_time_spec(
            spec,
            self.raw_time_filter if isinstance(self.raw_time_filter, dict) else None,
        )
        if (spec.query_mode == "single_source_events" and spec.pack_id in DISASTER_PACKS
                and spec.time_field == "year" and "timestamp" in self.available_columns
                and isinstance(self.raw_time_filter, dict)
                and any(re.match(r"^\d{4}-", str(self.raw_time_filter.get(k, "")).strip())
                        for k in ("start", "end", "value"))):
            # A historic day must never broaden to a full year when timestamps are sparse.
            spec = replace(spec, time_field="timestamp", time_granularity="timestamp")
        self.interval_capable = (
            spec.query_mode == "single_source_events" and spec.pack_id in DISASTER_PACKS
            and spec.time_field in {"year", "timestamp"}
            and {"timestamp", "end_timestamp"}.issubset(self.available_columns)
        )
        if isinstance(self.raw_time_filter, dict) and "match" in self.raw_time_filter:
            if not self.interval_capable or self.raw_time_filter["match"] not in ("start", "overlap"):
                return self.spec_error("invalid_time_range", "Use match='start' or 'overlap' on events with start and end timestamps.", 400)
        self.spec = spec

        normalized_requested = self.normalized_requested_granularity
        if normalized_requested:
            source_granularity = normalize_time_granularity(spec.time_granularity)
            if source_granularity and normalized_requested != source_granularity:
                return self.error(
                    "invalid_time_range",
                    f"Requested granularity '{self.requested_granularity}' does not match source '{spec.source_id}'.",
                    400,
                    details={
                        "requested_granularity": normalized_requested,
                        "source_granularity": source_granularity,
                    },
                    retry_hint="Choose a source or pack query that matches the requested granularity.",
                    pack_id=self.pack_id or spec.pack_id,
                    source_id=self.source_id,
                )

        requested = self.payload.get("metrics")
        if not requested and spec.source_id == "nws_alerts_historical" and "alerts" in spec.metrics:
            requested = ["alerts"]
        metrics, metrics_error = validate_metrics(spec, requested, request_id=self.request_id)
        if metrics_error:
            self.log_event(
                pack_id=spec.pack_id,
                source_id=spec.source_id,
                decision="deny",
                row_count=0,
                response_size_bytes=len(metrics_error.body or b""),
                status_code=metrics_error.status_code,
                warnings_count=0,
                error_code="metric_not_available",
                lane_hint=spec.pack_id,
            )
            return metrics_error
        self.metrics = metrics
        self.metric_columns = [spec.metrics[metric].column for metric in metrics]
        metric_error_contract = collect_metric_response_contract(
            spec.source_id,
            metrics,
            normalized_time=None,
            load_source_metadata_func=_query_metadata,
        )
        self.metric_error_details = {
            "metric_availability": metric_error_contract["metric_availability"],
            "response_obligations": metric_error_contract["response_obligations"],
        }
        return None

    # ------------------------------------------------------------------
    # Stage: filters (region, time, direct, equals, compare)
    # ------------------------------------------------------------------

    def _validate_region_and_time_shape(self) -> JSONResponse | None:
        spec = self.spec
        filters = self.payload.get("filters") or {}
        if not isinstance(filters, dict):
            return self.spec_error(
                "invalid_request",
                "filters must be an object.",
                400,
                retry_hint="Send filters as a JSON object.",
            )
        if (spec.time_field == "year" and "year" in filters and "time" not in filters
                and not isinstance(filters["year"], (dict, list, bool)) and filters["year"] is not None):
            filters = dict(filters)
            filters["time"] = {"year": filters.pop("year")}
        self.filters = filters

        region_ids = filters.get("region_ids") or []
        if region_ids and (not isinstance(region_ids, list) or any(not str(value).strip() for value in region_ids)):
            return self.spec_error(
                "location_not_supported",
                "region_ids must be a non-empty list of ids.",
                400,
                retry_hint="Pass region_ids as a list of ISO/admin loc_ids.",
            )
        normalized_region_ids: list[str] = []
        for region_id in region_ids:
            expanded_ids, region_error = normalize_region_ids([region_id])
            if region_error:
                self.unrecognized_region_ids.append(str(region_id).strip())
            else:
                normalized_region_ids.extend(expanded_ids or [])
        normalized_region_ids = list(dict.fromkeys(normalized_region_ids))
        if any(value.startswith("USA-CBSA-") or (value.startswith("USA-") and "-PLACE-" in value)
               for value in normalized_region_ids):
            metadata = load_source_metadata(spec.metadata_source_id or spec.source_id) or {}
            geography = str(metadata.get("geographic_level") or "").strip().lower()
            if geography in {"county", "state", "country", "0", "1", "2"} or geography.startswith("admin_"):
                return self.spec_error(
                    "location_not_supported", "This source requires administrative region IDs for its region filter.",
                    400, retry_hint="Use get_loc_id_info with connection_family=admin_2 to find county IDs for the requested region.",
                )
        if self.unrecognized_region_ids and not normalized_region_ids:
            source_geographic_level = str(
                (load_source_metadata(self.spec.metadata_source_id or self.spec.source_id) or {}).get("geographic_level") or ""
            ).strip().lower()
            retry_hint = (
                "Use country loc_ids from this source's catalog such as JPN or CAN."
                if source_geographic_level in {"country", "admin_0", "0"}
                else "Use valid loc_ids from the catalog such as JPN or USA-CA-001."
            )
            return self.spec_error(
                "location_not_supported",
                f"Region ids are not recognized: {', '.join(self.unrecognized_region_ids)}.",
                400,
                retry_hint=retry_hint,
            )
        self.normalized_region_ids = normalized_region_ids

        time_filter = filters.get("time") or {}
        equals = filters.get("equals")
        years = equals.get("year") if isinstance(equals, dict) else None
        if spec.time_field == "year" and not time_filter and years is not None and not isinstance(years, list):
            years = [years]
        if spec.time_field == "year" and isinstance(years, list) and not is_temporal_time_field(spec):
            if not years or any(type(y) not in (int, str) or len(str(y)) != 4
                                or not str(y).isascii() or not str(y).isdigit() for y in years):
                return self.spec_error("invalid_time_range", "Use four-digit years in filters.equals.year.", 400,
                                       retry_hint="For example, use filters.equals.year = [1990, 2000, 2010].")
            # The range supplies bounds for coverage and scope checks. The IN
            # predicate still selects only the requested years within it.
            if "time" not in filters:
                time_filter = {"start": min(map(int, years)), "end": max(map(int, years))}
        if isinstance(time_filter, dict) and "years" in time_filter:
            return self.spec_error("invalid_time_range", "filters.time.years is unsupported.", 400,
                                   retry_hint="For annual sources with a year field, use filters.equals.year.")
        self.time_filter = time_filter
        if time_filter and not isinstance(time_filter, dict):
            return self.spec_error(
                "invalid_time_range",
                "time must be an object.",
                400,
                retry_hint="Pass time as {value} or {start, end}.",
            )
        if spec.time_field is None and time_filter:
            return self.spec_error(
                "invalid_time_range",
                f"Source '{spec.source_id}' does not support time filters.",
                400,
                retry_hint="Remove time filters for static sources.",
            )
        if spec.time_field is not None and not time_filter:
            return self.spec_error(
                "invalid_time_range",
                "time is required for this source.",
                400,
                details=self.metric_error_details,
                retry_hint="Pass time as {value} or {start, end}.",
            )
        return None

    def _apply_region_filters(self) -> None:
        spec = self.spec
        normalized_region_ids = self.normalized_region_ids
        if not normalized_region_ids:
            return
        if spec.location_filter_mode == "country_name_or_hierarchical_loc_id":
            geometry_region_ids = [
                value for value in normalized_region_ids
                if classify_loc_id_family(value) in {"water_body", "marine_eez"}
            ]
            country_region_ids = [value for value in normalized_region_ids if value not in geometry_region_ids]
            if geometry_region_ids:
                self.hierarchical_prefix_filters[spec.location_field] = geometry_region_ids
            if country_region_ids:
                country_names = [str(name).strip().upper() for name in get_country_names_from_codes(country_region_ids)]
                country_names = [name for name in country_names if name]
                lookup_field = spec.location_lookup_field or "country"
                if country_names:
                    self.in_filters[lookup_field] = country_names
        else:
            self.hierarchical_prefix_filters[spec.location_field] = normalized_region_ids

    def _apply_time_filter(self) -> JSONResponse | None:
        spec = self.spec
        time_filter = self.time_filter
        from contracts.observation_semantics import validate_max_age
        try:
            validate_max_age(time_filter)
        except ValueError as exc:
            return self.spec_error("invalid_time_range", str(exc), 400)
        if "fallback" in time_filter and (time_filter["fallback"] not in ("exact", "previous")
                                          or "value" not in time_filter or "start" in time_filter or "end" in time_filter):
            return self.spec_error("invalid_time_range", "Use previous or exact with one time.value.", 400)
        try:
            parsed_time, parsed_exact_filters, parsed_compare_filters = parse_time_filter(spec, time_filter)
            # Explicit equality on the stored year remains a start-year predicate.
            if (getattr(self, "interval_capable", False) and parsed_time
                    and not (isinstance(self.filters.get("equals"), dict) and "year" in self.filters["equals"])):
                mode = time_filter.get("match", "overlap")
                if mode == "overlap":
                    lower = parsed_time.get("start", parsed_time.get("value"))
                    upper = parsed_time.get("end", parsed_time.get("value"))
                    parsed_exact_filters.pop(spec.time_field, None)
                    parsed_compare_filters = []
                    if upper is not None:
                        parsed_compare_filters.append((spec.time_field, "<=", upper))
                    if lower is not None:
                        parsed_compare_filters.append((spec.time_field, "event_end_gte", lower))
                parsed_time["match"] = mode
            self.normalized_time.update(parsed_time)
            normalized_granularity = normalize_time_granularity(time_filter.get("granularity"))
            if normalized_granularity:
                self.normalized_time["granularity"] = normalized_granularity
            self.exact_filters.update(parsed_exact_filters)
            self.compare_filters.extend(parsed_compare_filters)
        except ValueError as exc:
            if str(exc) == "invalid_calendar_date":
                return self.spec_error("invalid_time_range", "That date does not exist in the calendar.", 400,
                                       retry_hint="Check the month, day and leap year. Use YYYY-MM-DD.")
            if str(exc) == "start_after_end":
                return self.spec_error(
                    "invalid_time_range",
                    "time.start cannot be greater than time.end.",
                    400,
                    details=self.metric_error_details,
                    retry_hint="Use a time range where start is less than or equal to end.",
                )
            retry_hint = (
                "Use ISO 8601 values for this source's time field."
                if is_temporal_time_field(spec)
                else "Use integer values for this source's time field."
            )
            return self.spec_error(
                "invalid_time_range",
                "time filters are invalid for this source.",
                400,
                details=self.metric_error_details,
                retry_hint=retry_hint,
            )
        return None

    def _not_filterable_error(self, field_name: str, fields: set[str], *, qualifier: str, label: str) -> JSONResponse:
        available = sorted(fields)
        return self.spec_error(
            "field_not_filterable",
            f"Field '{field_name}' is not filterable for source '{self.spec.source_id}'. {qualifier} are: {', '.join(available)}.",
            400,
            retry_hint=f"Use one of the {label}: {', '.join(available)}.",
        )

    def _apply_direct_filters(self) -> JSONResponse | None:
        spec = self.spec
        reserved_filter_keys = {"region_ids", "time", "equals", "compare"}
        direct_filter_fields = {
            key: value
            for key, value in self.filters.items()
            if str(key).strip() and str(key).strip() not in reserved_filter_keys
        }
        for field, value in direct_filter_fields.items():
            field_name = str(field).strip()
            resolved_field_name = _resolve_api_filter_field_alias(
                spec,
                field_name,
                available_columns=self.available_columns,
            )
            if resolved_field_name not in spec.filterable_fields:
                return self._not_filterable_error(
                    field_name, spec.filterable_fields,
                    qualifier="Filterable fields", label="filterable fields",
                )
            if isinstance(value, dict):
                return self.spec_error(
                    "field_not_filterable",
                    f"Direct filter field '{field_name}' must be a scalar or list value.",
                    400,
                    retry_hint="Use scalar values directly, or use compare/time for structured filters.",
                )
            if isinstance(value, list):
                if any(not str(item).strip() for item in value):
                    return self.spec_error(
                        "field_not_filterable",
                        f"Direct filter field '{field_name}' contains an empty list value.",
                        400,
                        retry_hint="Use a list of non-empty values for direct filter lists.",
                    )
                if value:
                    self.in_filters[resolved_field_name] = value
                continue
            self.exact_filters[resolved_field_name] = value
        return None

    def _apply_equals_filters(self) -> JSONResponse | None:
        spec = self.spec
        self.equals_filters = self.filters.get("equals") or {}
        if not self.equals_filters:
            return None
        if not isinstance(self.equals_filters, dict):
            return self.spec_error(
                "field_not_filterable",
                "equals filters must be an object.",
                400,
                retry_hint="Send equals as a JSON object of field/value pairs.",
            )
        for field, value in self.equals_filters.items():
            field_name = str(field).strip()
            resolved_field_name = _resolve_api_filter_field_alias(
                spec,
                field_name,
                available_columns=self.available_columns,
            )
            if resolved_field_name not in spec.filterable_fields:
                return self._not_filterable_error(
                    field_name, spec.filterable_fields,
                    qualifier="Filterable fields", label="filterable fields",
                )
            rejection = self._invalid_numeric_filter(resolved_field_name, value)
            if rejection is not None:
                return rejection
            if isinstance(value, list):
                if not value or any(type(item) not in (str, bool, int, float) or not str(item).strip() for item in value):
                    return self.spec_error(
                        "field_not_filterable", f"Filter '{field_name}' requires a nonempty list of scalar values.", 400,
                        retry_hint="Send one value or a nonempty list in filters.equals.",
                    )
                self.in_filters[resolved_field_name] = value
            else:
                self.exact_filters[resolved_field_name] = value
        return None

    def _invalid_numeric_filter(self, column, value):
        if column in text_query_fields(self.spec) or self.spec.measures.get(column, {}).get("order"):
            return None
        if not any(m.column == column and getattr(m, "value_type", "number") in
                   {"number", "integer", "float", "double", "numeric"} for m in self.spec.metrics.values()):
            return None
        for item in value if isinstance(value, list) else [value]:
            try:
                if type(item) in (int, float, str) and math.isfinite(float(item)) and "_" not in str(item):
                    continue
            except (ValueError, OverflowError):
                pass
            return self.spec_error("invalid_filter_value", f"Field '{column}' requires a finite number.", 400,
                                   retry_hint="Use a number such as 7, without units or words.")
        return None

    def _apply_compare_filters(self) -> JSONResponse | None:
        spec = self.spec
        self.raw_compare_filters = self.filters.get("compare") or []
        if not self.raw_compare_filters:
            return None
        if not isinstance(self.raw_compare_filters, list):
            return self.spec_error(
                "field_not_filterable",
                "compare filters must be a list.",
                400,
                retry_hint="Send compare as a list of {field, op, value} objects.",
            )
        comparable_metrics = {
            metric_id: metric.column for metric_id, metric in spec.metrics.items()
            if metric.column in self.available_columns or metric_id in self.metrics
        }
        available_compare_fields = spec.filterable_fields | set(comparable_metrics.values())
        for entry in self.raw_compare_filters:
            if not isinstance(entry, dict):
                return self.spec_error(
                    "field_not_filterable",
                    "Each compare filter must be an object.",
                    400,
                    retry_hint="Send compare as a list of {field, op, value} objects.",
                )
            field_name = str(entry.get("field") or "").strip()
            op = str(entry.get("op") or "").strip()
            value = entry.get("value")
            resolved_field_name = _resolve_api_filter_field_alias(
                spec,
                field_name,
                available_columns=self.available_columns,
            )
            resolved_field_name = comparable_metrics.get(resolved_field_name, resolved_field_name)
            labels = spec.measures.get(resolved_field_name, {}).get("order")
            if not labels and resolved_field_name in text_query_fields(spec):
                return self.spec_error(
                    "field_not_filterable", f"Comparison is unavailable for text field '{field_name}'.", 400,
                    retry_hint=("Use filters.equals with an exact value." if resolved_field_name in spec.filterable_fields
                                else "Select the text in metrics and filter by a published identifier."),
                )
            if resolved_field_name not in available_compare_fields:
                return self._not_filterable_error(
                    field_name, available_compare_fields,
                    qualifier="Filterable fields or published metrics",
                    label="filterable fields or published metrics",
                )
            if op not in _COMPARE_OPERATORS:
                return self.spec_error(
                    "field_not_filterable",
                    f"Operator '{op}' is not supported.",
                    400,
                    retry_hint="Use one of =, !=, >, >=, <, <=.",
                )
            if labels and value not in labels:
                return self.spec_error("invalid_filter_value", "Expected one of " + ", ".join(labels), 400,
                                       retry_hint="Use a label from the published order.")
            if type(value) not in (int, float, str, bool):
                return self.spec_error("invalid_filter_value", "Each comparison requires one scalar value.", 400)
            rejection = self._invalid_numeric_filter(resolved_field_name, value)
            if rejection is not None:
                return rejection
            self.compare_filters.append((resolved_field_name, op, value))
        return None

    def parse_filters(self) -> JSONResponse | None:
        if self.spec.source_id == "nws_alerts_historical" and "bulletin_text" in self.spec.metrics:
            return self._prepare_nws()
        filters = self.payload.get("filters")
        if isinstance(filters, dict) and {"time_mode", "spatial_mode", "point", "bulletin_offset"}.intersection(filters):
            return self.spec_error("invalid_filter", "These filters require the NWS archive.", 400)
        rejection = self._validate_region_and_time_shape()
        if rejection is not None:
            return rejection
        self._apply_region_filters()
        for stage in (
            self._apply_time_filter,
            self._apply_direct_filters,
            self._apply_equals_filters,
            self._apply_compare_filters,
        ):
            rejection = stage()
            if rejection is not None:
                return rejection
        if "field" in self.exact_filters or "field" in self.in_filters:
            unknown = invalid_profile_fields(
                load_source_metadata(self.spec.metadata_source_id or self.spec.source_id) or {},
                {**self.exact_filters, **self.in_filters},
            )
            if unknown:
                return self.spec_error(
                    "invalid_profile_field", f"Unknown profile heading: {unknown[0]}.", 400,
                    retry_hint="Search get_pack for the heading and use its exact spelling in filters.equals.field.",
                )
        self._apply_disaster_admin_grain()
        return None

    def _prepare_nws(self):
        from .runtime import nws_archive

        metadata = load_source_metadata(self.spec.source_id) or {}
        if metadata.get("archive_query_version") != 1:
            return self.spec_error("source_not_api_ready", "Missing archive query contract.", 503)
        if not is_local_loopback_request(self.req):
            # The immutable source metadata predates promotion. Only the active
            # catalog selector can admit the matching edition to hosted queries.
            from .api_query_runtime import _catalog_api_source
            active = _catalog_api_source(self.spec.source_id) or {}
            if (active.get("release_state") != "published" or active.get("archive_query_version") != 1
                    or not active.get("pack_version") or active["pack_version"] != metadata.get("pack_version")):
                return self.spec_error("source_access_blocked", "Draft archive requires local access.", 403)
        self.filters = self.payload.get("filters", {})
        try:
            if len(self.metrics) != 1 or self.payload.get("sort") or self.payload.get("aggregation"):
                raise ValueError("Choose one archive metric. Results have a fixed chronological order.")
            plan = nws_archive.prepare(self.metrics[0], self.filters, metadata["temporal_coverage"])
            if plan["metric"] == "bulletin_text":
                if self.payload.get("offset") or self.payload.get("limit", len(plan["ids"])) != len(plan["ids"]):
                    raise ValueError("Omit limit and offset. Use filters.bulletin_offset for continued text.")
                self.spec = replace(self.spec, query_mode="bulletin_lookup", time_field=None,
                                    default_limit=len(plan["ids"]), max_limit=5)
            else:
                self.normalized_region_ids = plan["regions"]
                self.normalized_time = {"start": plan["lo"].isoformat(), "end": plan["hi"].isoformat()}
                if plan["metric"] == "event_count" and self.payload.get("offset"):
                    raise ValueError("A warning count has one row.")
            self.equals_filters = self.filters.get("equals", {})
            self.archive_plan = plan
        except (ValueError, OverflowError) as exc:
            return self.spec_error("invalid_archive_query", str(exc), 400)
        return None

    def _apply_disaster_admin_grain(self) -> None:
        if (
            self.spec.source_id not in DISASTER_ADMIN_AGGREGATES
            or "admin_level" not in self.available_columns
            or not self.normalized_region_ids
            or "admin_level" in self.exact_filters
            or "admin_level" in self.in_filters
            or self.spec.location_field in self.exact_filters
            or self.spec.location_field in self.in_filters
            or any(column == "admin_level" for column, _, _ in self.compare_filters)
        ):
            return
        if any(classify_loc_id_family(loc_id) not in {"admin_0", "admin_local", "admin_geometry"}
               for loc_id in self.normalized_region_ids):
            return
        levels = {infer_admin_level_from_loc_id(loc_id) for loc_id in self.normalized_region_ids}
        if len(levels) == 1 and (level := next(iter(levels))) in {0, 1, 2}:
            self.default_admin_level = level
            self.exact_filters["admin_level"] = level

    # ------------------------------------------------------------------
    # Stage: aggregation, limit, sort
    # ------------------------------------------------------------------

    def parse_aggregation(self) -> JSONResponse | None:
        spec = self.spec
        aggregation = self.payload.get("aggregation") or {}
        if aggregation and not isinstance(aggregation, dict):
            return self.spec_error(
                "invalid_aggregation", "aggregation must be an object.", 400,
                retry_hint="Use {dimensions: [...], include_labels: [...]} only when the source publishes analysis dimensions.",
            )
        raw_dimension_ids = aggregation.get("dimensions") or []
        if isinstance(raw_dimension_ids, str):
            raw_dimension_ids = [raw_dimension_ids]
        if not isinstance(raw_dimension_ids, list):
            return self.spec_error("invalid_aggregation", "aggregation.dimensions must be a list.", 400)
        dimension_ids = [str(value or "").strip() for value in raw_dimension_ids if str(value or "").strip()]
        if aggregation and not dimension_ids:
            return self.spec_error(
                "invalid_aggregation", "aggregation.dimensions must contain one published dimension.", 400,
            )
        if len(dimension_ids) > 2:
            return self.spec_error("invalid_aggregation", "At most two aggregation dimensions are supported.", 400)
        unknown_dimensions = [value for value in dimension_ids if value not in spec.analysis_dimensions]
        if unknown_dimensions:
            return self.spec_error(
                "dimension_not_groupable", "One or more aggregation dimensions are not published for this source.", 400,
                details={"unknown_dimensions": unknown_dimensions, "groupable_dimensions": sorted(spec.analysis_dimensions)},
                retry_hint="Use only analysis dimensions published with the source contract.",
            )
        if aggregation and self.metrics != ["event_count"]:
            return self.spec_error(
                "aggregation_not_supported",
                "Aggregation v1 supports event_count only. Use a normal rows query for metric rankings.",
                400,
            )
        selected_dimensions = [spec.analysis_dimensions[value] for value in dimension_ids]
        if any(dimension.requires_time_filter for dimension in selected_dimensions) and not self.time_filter:
            return self.spec_error("time_required", "This aggregation requires filters.time to bound the event scan.", 400)
        raw_labels = aggregation.get("include_labels") or []
        if isinstance(raw_labels, str):
            raw_labels = [raw_labels]
        if not isinstance(raw_labels, list):
            return self.spec_error("invalid_aggregation", "aggregation.include_labels must be a list.", 400)
        label_columns = [str(value or "").strip() for value in raw_labels if str(value or "").strip()]
        allowed_labels = {label for dimension in selected_dimensions for label in dimension.label_fields}
        invalid_labels = [value for value in label_columns if value not in allowed_labels]
        if invalid_labels:
            return self.spec_error(
                "label_not_available",
                "Requested label fields are not approved for the selected aggregation dimensions.",
                400,
                details={"invalid_labels": invalid_labels, "allowed_label_fields": sorted(allowed_labels)},
            )
        self.dimension_ids = dimension_ids
        self.selected_dimensions = selected_dimensions
        self.label_columns = label_columns
        # MCP totals count matching events before pagination. Preserve the raw
        # HTTP row contract and exact event lookups with their match evidence.
        self.event_total = (
            hasattr(self.req.state, "mcp_facade_pack_id")
            and not self.archive_plan and not selected_dimensions and not self.exact_filters.get("event_id")
            and spec.query_mode == "single_source_events" and self.metrics == ["event_count"]
            and self.metric_columns == ["event_count"] and "event_count" not in self.available_columns
        )
        return None

    def parse_limit(self) -> JSONResponse | None:
        spec = self.spec
        requested_limit = self.payload.get("limit", spec.default_limit)
        try:
            limit = int(requested_limit)
        except (TypeError, ValueError):
            return self.spec_error(
                "invalid_limit",
                "limit must be an integer.",
                400,
                retry_hint="Use an integer limit within the published source ceiling.",
            )
        if limit <= 0:
            return self.spec_error(
                "invalid_limit",
                "limit must be greater than zero.",
                400,
                retry_hint="Use a positive integer limit.",
            )
        if current_policy().hosted and limit > spec.max_limit:
            return self.spec_error(
                "result_too_large",
                f"limit {limit} exceeds the maximum of {spec.max_limit}.",
                400,
                retry_hint=f"Reduce limit to {spec.max_limit} or less.",
            )
        requested_offset = self.payload.get("offset", 0)
        if type(requested_offset) is not int or requested_offset < 0:
            return self.spec_error(
                "invalid_offset", "offset must be a nonnegative integer.", 400,
                retry_hint="Use next_offset from the previous response.",
            )
        if current_policy().hosted and requested_offset > _HOSTED_MAX_OFFSET:
            return self.spec_error(
                "invalid_offset", f"The maximum hosted sample offset is {_HOSTED_MAX_OFFSET}.", 400,
                details={"max_offset": _HOSTED_MAX_OFFSET, "sample_limit_reached": True},
                retry_hint="Stop paging. " + _HOSTED_SAMPLE_OPTIONS,
            )
        if requested_offset and getattr(self, "event_total", False):
            return self.spec_error("invalid_offset", "An event count returns one total and cannot be paged.", 400)
        self.offset = requested_offset
        if self.selected_dimensions:
            max_groups = min(dimension.max_groups for dimension in self.selected_dimensions)
            if current_policy().hosted and limit > max_groups:
                return self.spec_error(
                    "result_too_large", f"aggregation limit {limit} exceeds the approved maximum of {max_groups} groups.", 400,
                    details={"max_groups": max_groups}, retry_hint=f"Reduce limit to {max_groups} or less.",
                )
        self.limit = limit
        return None

    def parse_sort(self) -> JSONResponse | None:
        if self.archive_plan:
            return None
        spec = self.spec
        raw_sort = self.payload.get("sort") or []
        if self.event_total and not raw_sort:
            return None
        if raw_sort and isinstance(raw_sort, dict):
            sort = [raw_sort]
        else:
            sort = raw_sort
        if sort and not isinstance(sort, list):
            return self.spec_error(
                "invalid_sort_field",
                "sort must be a list.",
                400,
                retry_hint="Send sort as a list of {field, direction} objects.",
            )

        self.requested_sort_count = len(sort) if isinstance(sort, list) else 0
        metric_columns = self.metric_columns
        default_sort_field = (
            "event_count" if self.selected_dimensions else
            spec.time_field if spec.query_mode == "single_source_events" else
            spec.location_field if spec.location_field in spec.sortable_fields else
            spec.time_field if spec.time_field in spec.sortable_fields else
            metric_columns[0] if metric_columns else spec.time_field
        )
        self.sort_defaulted = not sort
        sort_entries = sort or [{"field": default_sort_field, "direction": "asc"}]
        if (self.sort_defaulted and default_sort_field == spec.location_field and spec.time_field
                and spec.time_field != spec.location_field and spec.time_field in self.available_columns):
            sort_entries.append({"field": spec.time_field, "direction": "asc"})
        for entry in sort_entries:
            if not isinstance(entry, dict):
                return self.spec_error(
                    "invalid_sort_field",
                    "Each sort item must be an object.",
                    400,
                    retry_hint="Send sort as a list of {field, direction} objects.",
                )
            sort_field = str(entry.get("field") or "").strip()
            sort_direction = str(entry.get("direction") or "asc").strip().lower()
            if not sort_field:
                return self.spec_error(
                    "invalid_sort_field",
                    "Each sort item must include a field.",
                    400,
                    retry_hint="Send sort as a list of {field, direction} objects.",
                )
            if sort_direction not in {"asc", "desc"}:
                return self.spec_error(
                    "invalid_sort_field",
                    "sort.direction must be 'asc' or 'desc'.",
                    400,
                    retry_hint="Use sort.direction of 'asc' or 'desc'.",
                )
            actual_sort_field = metric_columns[0] if sort_field == "value" and len(metric_columns) == 1 else sort_field
            if (self.event_total or self.selected_dimensions) and actual_sort_field not in {
                "event_count", *(dimension.column for dimension in self.selected_dimensions)
            }:
                return self.spec_error("invalid_sort_field", "Sort counts by event_count or a grouped field.", 400)
            default_spine_sort = self.sort_defaulted and actual_sort_field in {spec.time_field, spec.location_field}
            if actual_sort_field not in spec.sortable_fields and not default_spine_sort:
                return self.spec_error(
                    "invalid_sort_field",
                    f"Field '{sort_field}' is not sortable for source '{spec.source_id}'.",
                    400,
                    retry_hint="Choose a published sortable field for this source.",
                )
            self.normalized_sort.append({"field": sort_field, "direction": sort_direction})
            self.sort_items.append((actual_sort_field, sort_direction))
        if (
            spec.query_mode == "single_source_events" and self.metrics != ["event_count"]
            and not self.selected_dimensions and "event_id" in self.available_columns
            and all(field != "event_id" for field, _ in self.sort_items)
        ):
            self.sort_items.append(("event_id", "asc"))
            self.normalized_sort.append({"field": "event_id", "direction": "asc"})
        if not self.selected_dimensions and not self.event_total and getattr(spec, "row_key", ()):
            ordered = stable_row_sort(spec, self.sort_items)
            for column, direction in ordered[len(self.sort_items):]:
                if column not in self.available_columns:
                    return self.spec_error("source_not_api_ready", "A published row key is unavailable.", 503)
                self.normalized_sort.append({"field": column, "direction": direction})
            self.sort_items = ordered
        return None

    # ------------------------------------------------------------------
    # Stage: published time coverage
    # ------------------------------------------------------------------

    def _out_of_bounds_error(self, bound: Any, requested_start: Any, requested_end: Any) -> JSONResponse:
        return self.spec_error(
            "time_range_out_of_bounds",
            f"Requested range extends beyond {self.spec.source_id} coverage "
            f"({self.available_start} to {self.available_end}). No dates were changed.",
            400,
            details={
                "pack_id": self.spec.pack_id,
                "source_id": self.spec.source_id,
                "available_start": self.available_start,
                "available_end": self.available_end,
                "requested_start": requested_start,
                "requested_end": requested_end,
            },
            retry_hint="Choose dates inside this source's coverage or inspect other sources in get_pack.",
        )

    def _previous_period(self):
        """Select one observation period per place only for comparable time series."""
        spec = self.spec
        time = self.time_filter or {}
        if (time.get("fallback") == "exact" or "value" not in time or "start" in time or "end" in time
                or spec.query_mode != "single_source" or spec.pack_id in DISASTER_PACKS
                or not self.normalized_region_ids or len(self.metrics) != 1 or self.selected_dimensions
                or self.raw_compare_filters or self.requested_sort_count or self.event_total
                or self.in_filters.get(spec.time_field) or spec.time_field in self.equals_filters
                or "year" in self.equals_filters or not spec.time_field):
            return None
        token = str(time["value"])
        grain = normalize_time_granularity(self.source_time_granularity)
        pattern = {"yearly": r"[0-9]{4}", "monthly": r"[0-9]{4}-[0-9]{2}",
                   "daily": r"[0-9]{4}-[0-9]{2}-[0-9]{2}"}.get(grain)
        if pattern and re.fullmatch(pattern, token) and (spec.time_field != "year" or grain == "yearly"):
            return token
        return None

    def check_time_bounds(self) -> JSONResponse | None:
        if self.archive_plan:
            return None  # Clipped against the observation cutoff in prepare(), including partial years.
        spec = self.spec
        self.available_columns = get_api_source_columns(spec)
        if spec.time_field not in self.available_columns:
            return None
        if self.normalized_time.get("match") == "overlap":
            available_start, available_end = get_api_source_time_bounds(spec, overlap=True)
        else:
            available_start, available_end = get_api_source_time_bounds(spec)
        self.available_start = available_start
        self.available_end = available_end
        if available_start is None or available_end is None:
            return None
        normalized_time = self.normalized_time
        requested_start = normalized_time.get("value", normalized_time.get("start"))
        requested_end = normalized_time.get("value", normalized_time.get("end"))
        requested_start_cmp = _coerce_temporal_bound_value(requested_start)
        requested_end_cmp = _coerce_temporal_bound_value(requested_end)
        available_start_cmp = _coerce_temporal_bound_value(available_start)
        available_end_cmp = _coerce_temporal_bound_value(available_end)
        # Compare whole calendar years at quarter precision. The last
        # observation in a complete year is dated October 1. Keep explicit
        # date predicates and the actual scan interval unchanged.
        if normalize_time_granularity(self.source_time_granularity) == "quarterly":
            raw = self.raw_time_filter if isinstance(self.raw_time_filter, dict) else {}
            def quarter_start(value):
                return value.replace(month=1 + 3 * ((value.month - 1) // 3), day=1,
                                     hour=0, minute=0, second=0, microsecond=0)
            if (requested_start_cmp and available_start_cmp
                    and re.fullmatch(r"\d{4}", str(raw.get("value", raw.get("start", ""))))):
                requested_start_cmp = quarter_start(requested_start_cmp)
                available_start_cmp = quarter_start(available_start_cmp)
            if (requested_end_cmp and available_end_cmp
                    and re.fullmatch(r"\d{4}", str(raw.get("value", raw.get("end", ""))))):
                requested_end_cmp = quarter_start(requested_end_cmp)
                available_end_cmp = quarter_start(available_end_cmp)
        # Month/year tokens expand to calendar edges, while a monthly row
        # may be stamped on any day. Preserve exact date/timestamp filters.
        if normalize_time_granularity(self.source_time_granularity) == "monthly":
            raw = self.raw_time_filter if isinstance(self.raw_time_filter, dict) else {}
            def calendar_bound(key):
                return re.fullmatch(r"\d{4}(?:-\d{2})?", str(raw.get("value", raw.get(key, ""))).strip())

            if calendar_bound("start") and requested_start_cmp and available_start_cmp:
                requested_start_cmp = requested_start_cmp.date().replace(day=1)
                available_start_cmp = available_start_cmp.date().replace(day=1)
            if calendar_bound("end") and requested_end_cmp and available_end_cmp:
                requested_end_cmp = requested_end_cmp.date().replace(day=1)
                available_end_cmp = available_end_cmp.date().replace(day=1)
        # Yearly-granularity sources are stamped at year-start (e.g. 2024-01-01),
        # but a bare numeric year like `end: 2024` is expanded upstream to
        # 2024-12-31T23:59:59 (see format_year_end in api_query_scope.py). Comparing
        # those full timestamps against a year-start available_end would reject the
        # source's own final published year. Fall back to a year-granular comparison
        # for yearly sources only.
        # Use the source's original granularity (source_time_granularity), not the
        # "effective" spec, since resolve_effective_time_spec may have already
        # rewritten yearly sources to "timestamp" for mixed-temporal query handling
        # without changing the fact that rows are still stamped at year-start.
        if normalize_time_granularity(self.source_time_granularity) == "yearly":
            if requested_start_cmp is not None and available_start_cmp is not None:
                requested_start_cmp = datetime(requested_start_cmp.year, 1, 1, tzinfo=timezone.utc)
                available_start_cmp = datetime(available_start_cmp.year, 1, 1, tzinfo=timezone.utc)
            if requested_end_cmp is not None and available_end_cmp is not None:
                requested_end_cmp = datetime(requested_end_cmp.year, 1, 1, tzinfo=timezone.utc)
                available_end_cmp = datetime(available_end_cmp.year, 1, 1, tzinfo=timezone.utc)
        # Keep the original predicates. The scan naturally intersects them with
        # coverage, and scope and billing still see the entire requested range.
        if (normalize_time_granularity(self.source_time_granularity) in {"yearly", "quarterly"}
                and not getattr(self, "in_filters", {}).get(spec.time_field) and "value" not in normalized_time
                and requested_start_cmp and requested_end_cmp and available_start_cmp and available_end_cmp
                and requested_start_cmp <= available_end_cmp and requested_end_cmp >= available_start_cmp
                and (requested_start_cmp < available_start_cmp or requested_end_cmp > available_end_cmp)):
            self.partial_coverage = {
                "code": "partial_time_coverage",
                "message": "Only the overlap with published coverage can be returned. Missing dates are not zero.",
                "available_start": json_safe(available_start), "available_end": json_safe(available_end),
                "requested_start": json_safe(requested_start), "requested_end": json_safe(requested_end),
            }
            return None
        if requested_start is not None and (
            (requested_start_cmp is not None and available_start_cmp is not None and requested_start_cmp < available_start_cmp)
            or (requested_start_cmp is None or available_start_cmp is None) and requested_start < available_start
        ):
            return self._out_of_bounds_error(requested_start, requested_start, requested_end)
        if getattr(self, "previous_period", None):
            return None
        if requested_end is not None and (
            (requested_end_cmp is not None and available_end_cmp is not None and requested_end_cmp > available_end_cmp)
            or (requested_end_cmp is None or available_end_cmp is None) and requested_end > available_end
        ):
            return self._out_of_bounds_error(requested_end, requested_start, requested_end)
        return None

    # ------------------------------------------------------------------
    # Stage: output options, query scope, request fingerprint
    # ------------------------------------------------------------------

    def check_scope_and_time(self) -> JSONResponse | None:
        self.previous_period = self._previous_period() if not self.archive_plan else None
        if "max_age" in (self.time_filter or {}) and not self.previous_period:
            return self.spec_error("invalid_time_range", "Use max_age with one place-based metric and a single native period.", 400)
        # A fully specified window does not depend on the source min/max.
        # Keep open-ended requests on the bounds-first path for scope accounting.
        early = (current_policy().hosted and self.spec.query_mode == "single_source_events"
                 and all(self.normalized_time.get(k) is not None for k in ("start", "end")))
        first, second = ((self.build_scope, self.check_time_bounds) if early else
                         (self.check_time_bounds, self.build_scope))
        rejection = first()
        return second() if rejection is None else rejection

    def build_scope(self) -> JSONResponse | None:
        spec = self.spec
        self.rank_probe = None
        self.selective_scope_rejection = None
        output = self.payload.get("output") or {}
        if output and not isinstance(output, dict):
            return self.spec_error(
                "invalid_request",
                "output must be an object.",
                400,
                retry_hint="Send output as a JSON object.",
            )
        output_format = str(output.get("format") or "rows").strip().lower()
        if output_format != "rows":
            return self.spec_error(
                "invalid_request",
                "Only output.format='rows' is supported in v1.",
                400,
                retry_hint="Use output.format='rows'.",
            )
        self.output_format = output_format
        self.include_provenance = bool(output.get("include_provenance", False))
        scope_time = self.normalized_time
        if getattr(self, "previous_period", None):
            # Charge scope against the full search interval before access is authorized.
            field = spec.time_field
            upper = self.normalized_time.get("end", self.normalized_time.get("value"))
            self.exact_filters.pop(field, None)
            self.compare_filters = [entry for entry in self.compare_filters if entry[0] != field]
            self.compare_filters.append((field, "<=", upper))
            self.normalized_time["fallback"] = "previous"
            scope_time = {"end": upper}
            if "max_age" in self.time_filter:
                from contracts.observation_semantics import earliest_period
                age = self.time_filter["max_age"]
                floor = earliest_period(self.previous_period, age)
                lower = parse_time_filter(spec, {"start": floor})[0]["start"]
                self.compare_filters.append((field, ">=", lower))
                scope_time["start"] = lower
                self.normalized_time["max_age"] = age
        self.query_scope = build_query_scope(
            spec,
            normalized_region_ids=self.normalized_region_ids,
            normalized_time=scope_time,
            selected_years=self.in_filters.get("year") if spec.time_field == "year" else None,
            raw_compare_filters=self.raw_compare_filters,
            normalized_sort=self.normalized_sort,
            requested_sort_count=self.requested_sort_count,
            metrics=self.metrics,
            limit=self.limit,
            output_format=output_format,
            available_start=self.available_start,
            available_end=self.available_end,
        )
        get_api_analytics_metadata(
            self.req,
            query_scope=self.query_scope,
            access_lane=self.current_access_lane(pack_id_hint=spec.pack_id),
        )
        scope_rejection = query_scope_rejection(self.query_scope) if current_policy().hosted else None
        if scope_rejection and self.limit <= 100:
            excluded_fields = {spec.time_field, spec.location_field, "year"}
            has_lookup_filter = any(
                column not in excluded_fields and value is not None
                for column, value in self.exact_filters.items()
            ) or any(
                column not in excluded_fields and 1 <= len(values) <= 25
                for column, values in self.in_filters.items()
            )
            has_metric_threshold = any(
                column in (set(self.metric_columns) | {metric.column for metric in spec.metrics.values()})
                and op in {"=", ">", ">=", "<", "<="}
                and type(value) in (float, int)
                for column, op, value in self.compare_filters
            )
            rank_field = self.sort_items[0][0] if self.sort_items else None
            # Project just one measure and the stable ID before fetching wide event rows.
            # A region join or arbitrary filter could make the projection unbounded.
            narrow_rank = (
                spec.query_mode == "single_source_events" and spec.pack_id in DISASTER_PACKS
                and self.normalized_time and not self.normalized_region_ids and not self.selected_dimensions
                and self.requested_sort_count == 1 and 1 <= self.limit <= 10 and self.offset <= 100
                and self.metric_columns == [rank_field] and rank_field != "event_count"
                and self.sort_items[1:] == [("event_id", "asc")]
                and not self.hierarchical_prefix_filters and not has_lookup_filter
                and all(col in {spec.time_field, "year"} for col, _, _ in self.compare_filters)
                and set(self.exact_filters).union(self.in_filters) <= {spec.time_field, "year"}
                and any(m.column == rank_field and m.role == "measure"
                        and (m.value_type in {"number", "integer", "float"} or "order" in spec.measures.get(rank_field, {}))
                        for m in spec.metrics.values())
            )
            can_probe = (
                spec.query_mode == "single_source_events" and spec.pack_id in DISASTER_PACKS
                and self.metrics != ["event_count"] and (has_lookup_filter or has_metric_threshold)
                and query_scope_rejection(self.query_scope, allow_count_probe=True) is None
            )
            # A footer cannot help if even a zero-row source would fail this window.
            can_check_small_source = query_scope_rejection(self.query_scope, source_rows=0) is None
            if narrow_rank or can_probe or can_check_small_source:
                from duckdb import Error as DuckDBError
                from mapmover.api_query_runtime import get_source_parquet_path
                from mapmover.queries.geometry import parquet_row_count

                try:
                    source_rows = parquet_row_count(get_source_parquet_path(spec))
                except (DuckDBError, OSError, RuntimeError, ValueError, IndexError):
                    source_rows = None
                scope_rejection = query_scope_rejection(self.query_scope, source_rows=source_rows)
                if scope_rejection and narrow_rank and source_rows is not None and 0 <= source_rows <= 25_000_000:
                    self.rank_probe = (rank_field, scope_rejection)
                    scope_rejection = None
                elif scope_rejection and can_probe and source_rows is not None and 0 <= source_rows <= 2_000_000:
                    self.selective_scope_rejection = scope_rejection
                    scope_rejection = None
        if scope_rejection:
            return self.reject_scope(scope_rejection)

        request_fingerprint_payload = build_request_fingerprint_payload(
            source_id=spec.source_id,
            pack_id=spec.pack_id,
            query_mode=spec.query_mode,
            metrics=self.metrics,
            normalized_region_ids=self.normalized_region_ids,
            normalized_time=self.normalized_time,
            equals_filters=self.equals_filters,
            compare_filters=self.compare_filters,
            normalized_sort=self.normalized_sort,
            limit=self.limit,
            output_format=output_format,
        )
        if self.archive_plan or self.offset:
            request_fingerprint_payload.update(archive_filters=self.filters, offset=self.offset)
        self.request_fingerprint = build_request_fingerprint_hash(request_fingerprint_payload)
        return None

    def reject_scope(self, rejection: dict[str, Any]) -> JSONResponse:
        return self.spec_error(
            rejection["code"], rejection["message"], 400,
            details=rejection["details"], retry_hint=rejection["retry_hint"],
        )

    # ------------------------------------------------------------------
    # Stage: access gate (trusted artifact rate limit or commercial quote)
    # ------------------------------------------------------------------

    def _check_artifact_rate_limit(self) -> JSONResponse | None:
        spec = self.spec
        req = self.req
        token_limit = int(os.getenv("ARTIFACT_TOKEN_RATE_LIMIT", "20"))
        token_window = int(os.getenv("ARTIFACT_TOKEN_RATE_WINDOW_SECONDS", "60"))
        allowed, retry_after = rate_limiter.check(
            f"artifact_token:{self.artifact_token}",
            limit=token_limit,
            window_seconds=token_window,
        )
        if not allowed:
            from contracts.mcp_retry import wait_message

            response = self.spec_error(
                "rate_limited",
                f"Too many requests for this access token. {wait_message(retry_after)}",
                429,
                details={"retry_after": retry_after, "limit": token_limit, "window_seconds": token_window},
                retry_hint=wait_message(retry_after),
            )
            response.headers["Retry-After"] = str(retry_after)
            return response
        get_api_analytics_metadata(
            req,
            query_scope=self.query_scope,
            access_lane=self.current_access_lane(pack_id_hint=spec.pack_id),
        )
        existing_meta = getattr(req.state, "analytics_metadata", {})
        existing_meta["artifact_token_id"] = self.artifact_token_id
        req.state.analytics_metadata = existing_meta
        return None

    def _commercial_check_request(self) -> dict[str, Any]:
        spec = self.spec
        caller_identity = self.caller_identity
        return {
            "request_id": self.request_id,
            "capability_id": "dataset_query",
            "resource": {
                "method": "POST",
                "path": "/api/v1/query/dataset",
            },
            "forwarded_headers": forwarded_commercial_headers(self.req),
            "subject": {
                "auth_present": bool(self.auth_user_id),
                "user_id": self.auth_user_id,
            },
            "request_context": {
                "pack_id": spec.pack_id,
                "source_id": spec.source_id,
                "request_fingerprint": self.request_fingerprint,
                "limit": self.limit,
                "query_mode": spec.query_mode,
                "output_format": self.output_format,
                "time_granularity": str(self.normalized_time.get("granularity") or "") or None,
                "scope": self.query_scope,
            },
            "caller": {
                "auth_user_id": caller_identity.auth_user_id,
                "ip_hash": self.ip_hash,
                "caller_binding": self.caller_key,
                # The verifier spends credits only on a verified
                # identity; a weak one is a throttle key, not authority.
                "caller_kind": caller_identity.kind,
                "caller_confidence": caller_identity.confidence,
                # Explicit spend authority. A verified API key still
                # cannot move money without the credits:spend scope, so
                # the verifier must not re-derive this from confidence.
                "can_spend_credits": caller_identity.can_spend_credits,
            },
        }

    async def _request_commercial_access(self) -> JSONResponse | None:
        spec = self.spec
        if not commercial_access_enabled():
            return self.spec_error(
                "commercial_access_unavailable",
                "This paid endpoint requires a hosted commercial-access verifier.",
                503,
                retry_hint="Use the free discovery endpoints or retry against a runtime with commercial access enabled.",
            )
        if not cloud_internal_api_token():
            return self.spec_error(
                "commercial_access_unavailable",
                "Commercial access verifier is not configured for this runtime.",
                503,
                retry_hint="Retry on the hosted runtime after verifier configuration is complete.",
            )
        try:
            verifier_status, verifier_payload = await asyncio.to_thread(
                post_commercial_access,
                COMMERCIAL_ACCESS_CHECK_PATH,
                self._commercial_check_request(),
            )
        except Exception as exc:
            return self.spec_error(
                "commercial_access_unavailable",
                f"Commercial access verifier failed: {exc}",
                503,
                retry_hint="Retry after the hosted verifier is available.",
            )

        verifier_status_name = str((verifier_payload or {}).get("status") or "").strip().lower()
        self.payment_rail = str((verifier_payload or {}).get("rail") or "").strip() or None
        self.amount_charged_usdc_base_units = pricing_amount_usdc_base_units(verifier_payload)
        if verifier_status_name == "challenge":
            response = commercial_access_response(
                self.request_id,
                verifier_payload,
                pack_id=spec.pack_id,
                source_id=self.source_id,
            )
            challenge_code = str((verifier_payload or {}).get("code") or "commercial_access_required")
            self.req.state.analytics_error_code = challenge_code
            self.log_event(
                pack_id=spec.pack_id,
                source_id=spec.source_id,
                decision="challenge",
                row_count=0,
                response_size_bytes=len(getattr(response, "body", b"") or b""),
                status_code=response.status_code,
                warnings_count=0,
                error_code=challenge_code,
                lane_hint=spec.pack_id,
                query_granularity=str(self.normalized_time.get("granularity") or "") or None,
                amount_charged_usdc_base_units=self.amount_charged_usdc_base_units,
                revenue_attributed_usdc_base_units=None,
            )
            return response
        if verifier_status_name != "allow":
            verifier_context = (verifier_payload or {}).get("context") or {}
            verifier_details = verifier_context if isinstance(verifier_context, dict) and verifier_context else None
            verifier_retry_hint = str((verifier_payload or {}).get("retry_hint") or "").strip() or None
            return self.spec_error(
                str((verifier_payload or {}).get("code") or "commercial_access_denied"),
                str((verifier_payload or {}).get("message") or "Commercial access denied."),
                int((verifier_payload or {}).get("http_status") or verifier_status or 403),
                details=verifier_details,
                retry_hint=verifier_retry_hint or "Retry after satisfying the requested commercial-access challenge.",
            )
        settlement = (verifier_payload or {}).get("settlement") or {}
        self.settlement_id = str(settlement.get("settlement_id") or "").strip() or None
        return None

    async def authorize_access(self) -> JSONResponse | None:
        if self.artifact_token is not None:
            return self._check_artifact_rate_limit()
        if self.commercial_verifier_required:
            return await self._request_commercial_access()
        return None

    # ------------------------------------------------------------------
    # Stage: query execution
    # ------------------------------------------------------------------

    def plan_select_columns(self) -> None:
        spec = self.spec
        if self.event_total:
            self.select_columns = ["event_count"]
            return
        selected_dimensions = self.selected_dimensions
        select_columns = [] if selected_dimensions else [spec.location_field]
        select_columns += self.metric_columns
        if spec.time_field and not selected_dimensions:
            select_columns.insert(1, spec.time_field)
        event_identity_columns: list[str] = []
        event_label_columns: list[str] = []
        metadata = (load_source_metadata(spec.metadata_source_id or spec.source_id) or {}) if not selected_dimensions else {}
        hurricane_impact_source = spec.source_id in IMPACT_SCOPE_CODEBOOKS
        if not selected_dimensions and (spec.query_mode == "single_source_events" or hurricane_impact_source):
            event_identity_columns = [
                column for column in ("event_id", "source_event_id")
                if column in self.available_columns
            ]
            for identity_column in reversed(event_identity_columns):
                if identity_column not in select_columns:
                    select_columns.insert(0, identity_column)
            label_fields = STORM_LABEL_COLUMNS if hurricane_impact_source else EVENT_LABEL_FIELDS.get(spec.source_id, ())
            if spec.pack_id in DISASTER_PACKS and spec.query_mode == "single_source_events":
                label_fields = tuple(dict.fromkeys((*label_fields, "time_precision", "time_status",
                                                     *(("timestamp",) if spec.time_field != "timestamp" else ()))))
            event_label_columns = [column for column in label_fields
                                   if column in self.available_columns]
            rules = result_contract(spec.source_id, metadata if spec.pack_id in DISASTER_PACKS else None)
            extras = [field for field in rules["codes"] if field not in spec.metrics]
            for evidence in extras + supporting_columns(rules, self.metrics):
                if evidence in self.available_columns and evidence not in self.metrics:
                    event_label_columns.append(evidence)
            select_columns.extend(column for column in event_label_columns if column not in select_columns)
        row_dimension_columns: list[str] = []
        if not selected_dimensions:
            declared = metadata.get("dimensions") or {}
            metric_dimension_sets = [
                set((metadata.get("metrics") or {}).get(metric, {}).get("applicable_dimensions") or [])
                for metric in self.metrics
            ]
            applicable_dimensions = set().union(*metric_dimension_sets) if any(metric_dimension_sets) else None
            if isinstance(declared, dict):
                row_dimension_columns = [
                    column for column, definition in declared.items()
                    if isinstance(definition, dict) and definition.get("return_in_rows") is True
                    and (applicable_dimensions is None or column in applicable_dimensions)
                    and column in self.available_columns and column not in self.metric_columns
                ]
            if getattr(spec, "pack_id", None) == "un_sdg":
                for column in ("series_code", "source_observation_id", "source_lower_bound", "source_upper_bound"):
                    if column in self.available_columns and column not in row_dimension_columns:
                        row_dimension_columns.append(column)
            for column in row_dimension_columns:
                if column not in select_columns:
                    select_columns.append(column)
        for sort_field, _sort_direction in self.sort_items:
            if sort_field not in select_columns:
                select_columns.append(sort_field)
        if spec.source_id == "era5_climate_archive":
            for column in self.metric_columns:
                valid = "valid_" + column
                if valid in self.available_columns and valid not in select_columns:
                    select_columns.append(valid)
        self.symbol_columns = {
            metric: spec.metrics[metric].column + "__symbol" for metric in self.metrics
            if not selected_dimensions and spec.metrics[metric].column + "__symbol" in self.available_columns
        }
        select_columns.extend(col for col in self.symbol_columns.values() if col not in select_columns)
        from contracts.observation_semantics import measure_plan
        self.measure_plan = None if selected_dimensions else measure_plan(
            spec.source_id, metadata, self.metrics, self.available_columns)
        if self.measure_plan:
            key, _, fields = self.measure_plan
            extra = [key, *(rule["symbol"] for rule in fields.values())]
            if spec.pack_id == "usa_census" and "moe_sentinel_code" in self.available_columns:
                extra.append("moe_sentinel_code")
            select_columns.extend(k for k in dict.fromkeys(extra) if k not in select_columns)
        self.select_columns = select_columns
        self.event_identity_columns = event_identity_columns
        self.event_label_columns = event_label_columns
        self.row_dimension_columns = row_dimension_columns

    def _requested_basins(self) -> set[str]:
        if self.spec.source_id != "hurricanes":
            return set()
        basin_values = self.in_filters.get("basin") or [self.exact_filters.get("basin")]
        return {str(value).strip().upper() for value in basin_values if value}

    def _retain_null_event_rows(self) -> bool:
        if self.selected_dimensions or self.spec.query_mode != "single_source_events":
            return False
        if self.spec.source_id != "hurricanes":
            return True
        contract = collect_metric_response_contract(
            self.spec.source_id, self.metrics, normalized_time=self.normalized_time,
            load_source_metadata_func=_query_metadata, requested_basins=self._requested_basins(),
        )
        outside_coverage = {
            metric["metric"] for warning in contract["warnings"] if warning["code"] == "metric_not_covered"
            for metric in warning["metrics"]
        }
        return not set(self.metrics).issubset(outside_coverage)

    def required_observation_columns(self):
        """Allow a publisher symbol to carry an observation even without a numeric value."""
        if self.selected_dimensions or self._retain_null_event_rows():
            return None
        if getattr(self, "measure_plan", None):
            # Native metric filtering limits the page to the requested measures.
            return None
        return [*self.metric_columns, *getattr(self, "symbol_columns", {}).values()]

    async def run_query(self) -> list[dict[str, Any]] | JSONResponse:
        spec = self.spec
        selected_dimensions = self.selected_dimensions
        try:
            concurrency_keys = [self.caller_key]
            if self.caller_identity.is_anonymous and self.ip_hash:
                concurrency_keys.append(f"ip:{self.ip_hash}")
            async with AsyncExitStack() as concurrency_stack:
                for concurrency_key in (dict.fromkeys(concurrency_keys) if current_policy().hosted else ()):
                    await concurrency_stack.enter_async_context(acquire_query_slot(concurrency_key))
                if self.archive_plan:
                    from duckdb import Error as DuckDBError
                    from .api_query_runtime import get_source_parquet_path
                    from .runtime import nws_archive
                    try:
                        return await run_mcp_blocking(
                            "get_data", nws_archive.execute, get_source_parquet_path(spec).parent,
                            self.archive_plan, self.limit, self.offset)
                    except ValueError as exc:
                        return self.spec_error("invalid_archive_query", str(exc), 400)
                    except (OSError, DuckDBError):
                        return self.spec_error("archive_unavailable", "Archive index or data unavailable.", 503)
                row_filters = self.in_filters
                if getattr(self, "measure_plan", None):
                    key, keys, _ = self.measure_plan
                    if key in self.exact_filters:
                        if self.exact_filters[key] not in keys:
                            return []
                    else:
                        if key in row_filters:
                            keys = [item for item in keys if item in row_filters[key]]
                            if not keys:
                                return []
                        row_filters = {**row_filters, key: keys}
                if self.rank_probe:
                    rank_field, rejection = self.rank_probe
                    ranked = await run_mcp_blocking(
                        "get_data", execute_dataset_query, spec,
                        select_columns=["event_id", rank_field],
                        exact_filters=self.exact_filters or None, in_filters=self.in_filters or None,
                        compare_filters=self.compare_filters or None, sort_items=self.sort_items,
                        require_any_non_null_columns=self.required_observation_columns(),
                        limit=self.offset + self.limit + 1,
                    )
                    if not ranked:
                        return []
                    ids = [row.get("event_id") for row in ranked]
                    if not all(ids) or len(set(ids)) != len(ids):
                        return self.reject_scope(rejection)
                    row_filters = {**self.in_filters, "event_id": ids}
                if self.selective_scope_rejection:
                    candidates = await run_mcp_blocking(
                        "get_data", execute_dataset_query, spec,
                        select_columns=[], exact_filters=self.exact_filters or None,
                        in_filters=self.in_filters or None,
                        hierarchical_prefix_filters=self.hierarchical_prefix_filters or None,
                        compare_filters=self.compare_filters,
                        count_only=True,
                    )
                    if candidates[0]["row_count"] > 50_000:
                        return self.reject_scope(self.selective_scope_rejection)
                rows = await run_mcp_blocking(
                    "get_data",
                    execute_dataset_query,
                    spec,
                    select_columns=self.select_columns,
                    exact_filters=self.exact_filters or None,
                    in_filters=row_filters or None,
                    hierarchical_prefix_filters=self.hierarchical_prefix_filters or None,
                    compare_filters=self.compare_filters or None,
                    sort_items=self.sort_items,
                    limit=self.limit + 1,
                    offset=self.offset,
                    aggregate_dimension_columns=[dimension.column for dimension in selected_dimensions] if selected_dimensions else None,
                    aggregate_label_columns=self.label_columns or None,
                    require_any_non_null_columns=self.required_observation_columns(),
                    latest_by_place=bool(getattr(self, "previous_period", None)),
                    include_match_reason=not selected_dimensions and not self.event_total,
                    include_matched_region_ids=not selected_dimensions and not self.event_total and spec.pack_id in DISASTER_PACKS,
                )
                if spec.pack_id == "usa_census" and spec.source_id.endswith("_summary"):
                    from .runtime.census_comparisons import missing_estimates
                    self.census_notes = missing_estimates(self, rows)
                if spec.source_id == "wildfire_reviewed_annual" and self.normalized_region_ids:
                    from .runtime.observation_coverage import wildfire_bounds
                    self.regional_bounds = await run_mcp_blocking("get_data", wildfire_bounds, spec,
                                                                  self.normalized_region_ids)
                return rows
        except QueryConcurrencyLimitError as exc:
            return self.spec_error(
                exc.code,
                exc.message,
                429,
                details=exc.details,
                retry_hint="Retry after in-flight requests complete or reduce caller concurrency.",
            )
        except MCPExecutionCapacityError as exc:
            return self.spec_error(
                "query_capacity_busy",
                str(exc),
                429,
                retry_hint="Retry after another data or geometry request finishes.",
            )
        except MCPExecutionTimeoutError as exc:
            return self.spec_error(
                "query_timeout",
                str(exc),
                504,
                retry_hint="Reduce the requested scope, time range, metrics, or row limit.",
            )

    # ------------------------------------------------------------------
    # Stage: response shaping
    # ------------------------------------------------------------------

    def shape_rows(self, rows: list[dict[str, Any]]) -> tuple[list[dict[str, Any]], int]:
        if self.event_total:
            return [{"event_count": int(row["event_count"])} for row in rows], 0
        spec = self.spec
        selected_dimensions = self.selected_dimensions
        source_metadata = _query_metadata(spec.metadata_source_id or spec.source_id) or {}
        declared_row_dimensions = source_metadata.get("dimensions") or {}
        row_annotations = source_metadata.get("row_annotations") or {}
        dfo_events = (is_dfo_v090(source_metadata) and spec.query_mode == "single_source_events"
                      and not selected_dimensions)
        if dfo_events:
            row_annotations = {**row_annotations, "impact_scope": DFO_EVENT_IMPACT_SCOPE}
        is_annotated = isinstance(row_annotations, dict) and bool(row_annotations)
        metric_units = {
            metric: (source_metadata.get("metrics") or {}).get(metric, {}).get("unit")
            for metric in self.metrics
        }
        source_value_scopes = EVENT_METRIC_VALUE_SCOPES.get(spec.source_id, {})
        metric_value_scopes = {metric: source_value_scopes.get(metric, "whole_event") for metric in self.metrics}
        has_specific_value_scopes = any(scope != "whole_event" for scope in metric_value_scopes.values())
        response_rows: list[dict[str, Any]] = []
        null_only_rows_omitted = 0
        retain_nulls = self._retain_null_event_rows()
        origin_country_codes = {}
        if spec.source_id == "tsunamis_events" and any(
            row.get("source_country") and not row.get(spec.location_field) for row in rows
        ):
            from .runtime.geography_reference import tsunami_source_country_codes

            origin_country_codes = tsunami_source_country_codes()
        label_aliases = STORM_LABEL_COLUMNS if spec.source_id in IMPACT_SCOPE_CODEBOOKS else {}
        for row in rows:
            shaped: dict[str, Any] = {}
            if selected_dimensions:
                shaped["dimensions"] = {
                    dimension.dimension_id: json_safe(row.get(dimension.column))
                    for dimension in selected_dimensions
                }
                if self.label_columns:
                    shaped["labels"] = {column: json_safe(row.get(column)) for column in self.label_columns}
            else:
                shaped["loc_id"] = json_safe(row.get(spec.location_field))
                for identity_column in self.event_identity_columns:
                    shaped[identity_column] = json_safe(row.get(identity_column))
                for label_column in self.event_label_columns:
                    if row.get(label_column) is not None:
                        value = row[label_column]
                        if label_column == "timestamp":
                            value = format_query_time_value(value)
                        shaped[label_aliases.get(label_column, label_column)] = json_safe(value)
                if not shaped["loc_id"] and "source_country" in shaped:
                    source_region = origin_country_codes.get(str(shaped["source_country"]).strip().upper())
                    if source_region:
                        shaped["source_origin_country_id"] = source_region
                if "matched_region_ids" in row:
                    shaped["matched_region_ids"] = [str(region) for region in row["matched_region_ids"]]
                if row.get("matched_via"):
                    shaped["matched_via"] = row["matched_via"]
                    if (row["matched_via"] == "affected_area" and spec.pack_id in DISASTER_PACKS
                            and spec.query_mode == "single_source_events" and self.event_identity_columns):
                        if has_specific_value_scopes:
                            shaped["metric_values_scope"] = metric_value_scopes
                        else:
                            shaped["values_scope"] = "whole_event"
            if spec.time_field and not selected_dimensions:
                shaped[spec.time_field] = json_safe(format_query_time_value(row.get(spec.time_field)))
            if spec.source_id.startswith("can_census_") and "july_population_estimate" in self.metrics:
                from .runtime.statcan import row_year
                if year := row_year(shaped):
                    shaped["estimate_date"] = f"{year}-07-01"
            if self.row_dimension_columns:
                shaped["row_dimensions"] = {}
                for column in self.row_dimension_columns:
                    if row.get(column) is None:
                        continue
                    value = json_safe(row.get(column))
                    definition = declared_row_dimensions.get(column) or {}
                    if definition.get("value_type") == "integer" and isinstance(value, float) and value.is_integer():
                        value = int(value)
                    shaped["row_dimensions"][column] = value
            if dfo_events:
                shaped.setdefault("impact_scope", "single_flood_event")
            if is_annotated:
                annotations = {name: value for name, value in row_annotations.items()
                               if name != "eez_attribution" or row.get("matched_via") == "eez"}
                if annotations:
                    shaped["row_annotations"] = annotations
            non_null_metric_count = 0
            for metric in self.metrics:
                metric_column = spec.metrics[metric].column
                metric_value = json_safe(row.get(metric_column))
                shaped[metric] = metric_value
                if metric_value is not None:
                    non_null_metric_count += 1
            symbols = {metric: str(row[column]).strip()
                       for metric, column in getattr(self, "symbol_columns", {}).items()
                       if row.get(column) is not None and str(row[column]).strip()}
            if getattr(self, "measure_plan", None):
                from contracts.observation_semantics import measure_symbols
                symbols.update(measure_symbols(self.measure_plan, row, shaped))
            if symbols:
                shaped["metric_symbols"] = symbols
            if non_null_metric_count == 0 and not retain_nulls and not symbols:
                null_only_rows_omitted += 1
                continue
            stated_units = {metric: unit for metric, unit in metric_units.items() if unit}
            if stated_units:
                shaped["metric_units"] = stated_units
            if spec.source_id == "era5_climate_archive":
                shaped["valid_area_fraction"] = {
                    metric: json_safe(row.get("valid_" + spec.metrics[metric].column))
                    for metric in self.metrics
                }
            response_rows.append(shaped)
        return response_rows, null_only_rows_omitted

    def build_response_payload(
        self,
        response_rows: list[dict[str, Any]],
        null_only_rows_omitted: int,
    ) -> tuple[dict[str, Any], list[dict[str, Any]]]:
        spec = self.spec
        filters_applied: dict[str, Any] = {}
        if self.normalized_region_ids:
            filters_applied["region_ids"] = self.normalized_region_ids
        if self.normalized_time:
            filters_applied["time"] = self.normalized_time
        if self.equals_filters:
            filters_applied["equals"] = self.equals_filters
        if spec.source_id in DISASTER_ADMIN_AGGREGATES and self.default_admin_level is not None:
            filters_applied["equals"] = {**self.equals_filters, "admin_level": self.default_admin_level}
        if self.raw_compare_filters:
            filters_applied["compare"] = self.raw_compare_filters

        warnings: list[dict[str, Any]] = []
        requested = getattr(self, "previous_period", None)
        if requested:
            from contracts.observation_semantics import previous_observation
            reported = set()
            for row in response_rows:
                actual = str(row[spec.time_field])[:len(requested)]
                if actual != requested:
                    row["requested_time"] = requested
                    note = previous_observation(requested, actual, row["loc_id"])
                    row.update(fallback_age=note["age"], fallback_age_unit=note["age_unit"])
                    key = (row["loc_id"], actual)
                    if key not in reported:
                        warnings.append(note)
                        reported.add(key)
        source_metadata = _query_metadata(spec.metadata_source_id or spec.source_id) or {}
        from contracts.observation_semantics import annotate_bounds, period_warnings
        if not self.selected_dimensions:
            records = source_metadata.get("metrics") or {}
            if not isinstance(records, dict):
                records = {}
            declared = [name for name in self.metrics if isinstance(records.get(name), dict)
                        and records[name].get("top_code")]
            warnings.extend(annotate_bounds(spec.source_id, response_rows, declared, records))
            comparison = source_metadata.get("comparison_contract") or {}
            if comparison:
                warnings.extend(period_warnings(response_rows, comparison.get("period_years"),
                                                comparison.get("reference_year_dollars") or []))
        if spec.pack_id in DISASTER_PACKS or source_metadata.get("disaster_results"):
            annotate_disaster_rows(spec.source_id, response_rows, warnings,
                                   aggregate=spec.query_mode == "single_source",
                                   metrics=self.metrics, ranked=bool(self.requested_sort_count), metadata=source_metadata)
        if getattr(self, "partial_coverage", None):
            warnings.append(self.partial_coverage)
        if self.unrecognized_region_ids:
            warnings.append({
                "code": "unrecognized_region_ids",
                "message": "Some requested region ids were not recognized and were omitted; check the catalog for valid loc_ids.",
                "region_ids": self.unrecognized_region_ids,
            })
        event_total = getattr(self, "event_total", False)
        if not response_rows or (event_total and response_rows[0]["event_count"] == 0):
            warnings.append({"code": "no_rows_matched",
                             "message": "No rows matched. This does not mean the measured value is zero. Check dates and geography in get_pack before changing filters. Do not retry unchanged.",
                             **({"region_ids": self.normalized_region_ids} if self.normalized_region_ids else {})})
            if spec.query_mode == "single_source_events":
                from .api_query_runtime import (
                    _is_subnational_region_for_translation, _preferred_global_aliases_for_region_id,
                )

                unbound = [region for region in self.normalized_region_ids
                           if _is_subnational_region_for_translation(region)
                           and not _preferred_global_aliases_for_region_id(region)]
                if unbound:
                    warnings.append({
                        "code": "region_correspondence_unavailable",
                        "message": "These region IDs had no published correspondence to Global geography. "
                                   "This query could match them only through the source's existing direct or declared crosswalk filters.",
                        "region_ids": unbound,
                    })
            if (spec.source_id == "floods" and self.resolved_from_pack
                    and any(region == "USA" or region.startswith("USA-") for region in self.normalized_region_ids)):
                warnings.append({
                    "code": "alternate_flood_source",
                    "message": "The DFO source returned no matching rows. For U.S. Storm Events flood reports, try source_id=noaa_storm_events_floods.",
                    "source_id": "noaa_storm_events_floods",
                })
        if self.truncated:
            page_message = "More rows match. Pass next_offset as offset with the same filters and sort."
            if current_policy().hosted:
                page_message = (
                    "Hosted pages are bounded samples. " + page_message
                    if self.next_offset is not None else
                    "More rows match beyond the hosted sample. Stop paging."
                ) + " " + _HOSTED_SAMPLE_OPTIONS
            warnings.append({"code": "result_limit_reached", "message": page_message,
                             "next_offset": self.next_offset})
        from .runtime.observation_coverage import exact_region_warning, observation_notes
        complete = not (self.truncated or self.offset or self.selected_dimensions or event_total)
        if getattr(self, "exact_region_selection", False):
            warnings.extend(exact_region_warning(self.normalized_region_ids, response_rows,
                                                 self.climate_aliases, complete=complete))
        elif source_metadata.get("geographic_level") in {"country", "admin_0", 0}:
            for note in exact_region_warning(self.normalized_region_ids, response_rows, {}, complete=complete):
                note["outside_admin0_scope"] = [loc for loc in note["region_ids"] if "-" in loc]
                warnings.append(note)
        if requested and "max_age" in self.time_filter and complete:
            from contracts.observation_semantics import earliest_period
            first = earliest_period(requested, self.time_filter["max_age"])
            for note in warnings:
                if note.get("code") == "requested_regions_without_rows":
                    note["message"] += f" Only {first} through {requested} was searched."
            if not response_rows:
                warnings.append(dict(code="no_observation_in_window",
                    message=f"No matching observation from {first} through {requested}. Older values were excluded."))
        if spec.query_mode != "single_source_events" and not self.selected_dimensions:
            if (complete and spec.time_field == "year" and self.in_filters.get("year")
                    and not self.raw_compare_filters):
                from .runtime.observation_coverage import selected_year_notes
                direct = (getattr(self, "exact_region_selection", False) and not self.climate_aliases
                          or source_metadata.get("geographic_level") in {"country", "admin_0", 0})
                warnings.extend(selected_year_notes(response_rows, self.metrics, self.in_filters["year"],
                    self.normalized_time, self.normalized_region_ids if direct else ()))
            if getattr(spec, "pack_id", None) == "un_sdg" and "ind_3_1_1" in self.metrics and any(
                    row.get("ind_3_1_1") is not None and any((row.get("row_dimensions") or {}).get(k) is None
                    for k in ("source_lower_bound", "source_upper_bound")) for row in response_rows):
                warnings.append(dict(code="incomplete_publisher_bounds", metric="ind_3_1_1",
                    message="Some UN SDG 3.1.1 rows lack one or both uncertainty bounds here. "
                            "Check the UN release for bounds before quoting a range."))
            warnings.extend(observation_notes(
                {**source_metadata, "pack_id": getattr(spec, "pack_id", None) or source_metadata.get("pack_id")},
                response_rows, self.metrics,
                ranked=bool(getattr(self, "requested_sort_count", 0) and self.sort_items
                            and self.sort_items[0][0] in self.metric_columns),
                annual=(getattr(spec, "time_granularity", None) == "yearly" and not self.in_filters.get("year")
                        and not self.raw_compare_filters), complete=complete,
            ))
        from .runtime.observation_coverage import coverage_warnings
        warnings.extend(coverage_warnings(
            {**source_metadata, "source_id": spec.source_id}, response_rows, self.normalized_region_ids,
            metrics=self.metrics, time=self.normalized_time,
            complete=not (self.truncated or self.offset or self.selected_dimensions or event_total),
        ))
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
            self.metrics,
            normalized_time=self.normalized_time,
            load_source_metadata_func=_query_metadata,
            requested_basins=self._requested_basins() if spec.source_id == "hurricanes" else None,
        )
        warnings.extend(metric_response_contract["warnings"])

        payload_out: dict[str, Any] = {
            "request_id": self.request_id,
            "capability_id": "dataset_query",
            "source_id": spec.source_id,
            "metrics": self.metrics,
            "query_mode": spec.query_mode,
            "filters_applied": filters_applied,
            "sort": self.normalized_sort,
            "aggregation": (
                {"dimensions": self.dimension_ids, "include_labels": self.label_columns}
                if self.selected_dimensions or event_total
                else None
            ),
            "row_count": len(response_rows),
            "offset": self.offset,
            "truncated": self.truncated,
            "next_offset": self.next_offset,
            "sort_defaulted": self.sort_defaulted,
            "rows": response_rows,
            "metric_units": {
                metric: (source_metadata.get("metrics") or {}).get(metric, {}).get("unit")
                for metric in self.metrics
            },
            "warnings": warnings,
            "metric_availability": metric_response_contract["metric_availability"],
            "response_obligations": metric_response_contract["response_obligations"],
        }
        if self.truncated:
            payload_out["page_notice"] = "Partial page. row_count is the number of rows on this page, not a total."
            if current_policy().hosted:
                payload_out["next_step"] = {
                    "action": "continue_sample" if self.next_offset is not None else "review_access_options",
                    "message": page_message,
                    "max_offset": _HOSTED_MAX_OFFSET,
                    "sample_limit_reached": self.next_offset is None,
                }
                if self.next_offset is not None:
                    payload_out["next_step"].update(tool="get_data", offset=self.next_offset)
        if getattr(self, "available_end", None) is not None and spec.time_field:
            payload_out["source_time_bounds"] = {
                "field": spec.time_field, "start": json_safe(self.available_start),
                "end": json_safe(self.available_end),
                "basis": "event_interval" if self.normalized_time.get("match") == "overlap" else "source_column",
                "scope": "Whole source. Coverage can vary by place and metric and may contain gaps.",
            }
        if spec.query_mode == "single_source_events" and spec.pack_id in DISASTER_PACKS:
            payload_out["time_note"] = ("Timestamps and date filters use UTC. Check time_precision before "
                                        "interpreting midnight. Time searches omit events without timestamps.")
            if self.normalized_time and self.normalized_time.get("match") == "overlap":
                payload_out["time_note"] = (
                    "Events overlap the requested UTC window, including those already underway. "
                    "Missing ends match only at the recorded start. Regional matches do not date a local impact. "
                    "Use filters.time.match='start' for events starting in the window. "
                    "Do not sum overlapping annual event counts."
                )
            elif getattr(self, "interval_capable", False):
                payload_out["time_note"] += " Filtering on the event start only."
            if spec.time_field == "timestamp":
                payload_out["time_note"] += (" Year-only and month-only dates use sorting anchors and can fall outside a narrower search.")
            if any(str(row.get("year", "")).startswith("-") or str(row.get("timestamp", "")).startswith("-")
                   for row in response_rows):
                payload_out["time_note"] += " Signed year -480 means 480 BCE. Its astronomical timestamp year is -479 because 1 BCE is year 0."
        if spec.time_field == "year" and any("-" in str((getattr(self, "time_filter", None) or {}).get(k, ""))[1:]
                                             for k in ("start", "end", "value")):
            warnings.append({"code":"annual_time_resolution",
                             "message":"The source was filtered by whole years. Day and time limits were not applied."})
        if any(w.get("code") == "region_correspondence_unavailable" for w in warnings if isinstance(w, dict)):
            payload_out["coverage_status"] = "region_correspondence_unavailable"
            payload_out["coverage_note"] = (
                "No verified GLOBAL link for one or more requested IDs. Empty matches cannot establish "
                "zero events. Inspect boundary relationships before choosing another ID."
            )
        if event_total:
            if any(isinstance(w, dict) and w.get("code") in {
                "region_correspondence_unavailable", "unrecognized_region_ids"
            } for w in warnings):
                payload_out["aggregation"]["coverage_warning"] = (
                    "Geography matching is incomplete. Do not interpret this count as a confirmed regional total."
                )
            payload_out["aggregation"]["count_basis"] = "matching_event_rows"
            if self.normalized_region_ids and spec.affected_area_path is not None:
                payload_out["aggregation"]["region_match"] = (
                    "The filter checks event locations and recorded affected areas. Each matching event row "
                    "counts once. A total does not show which match types occurred."
                )
        if getattr(self, "regional_bounds", None):
            payload_out["regional_coverage"] = self.regional_bounds
            warnings.append({"code": "last_year_completeness_unverified",
                             "message": "Latest observed years vary by area. The last year may be partial. "
                                        "Missing annual rows do not establish zero fires."})
        add_metric_scopes(payload_out, spec.source_id, self.metrics, source_metadata)
        if spec.source_id == "earthquakes_events" and self.normalized_region_ids:
            payload_out["location_basis"] = (
                "Regional matches are recorded geographic links, not a complete history of shaking or damage. "
                "Felt reports linked only to a wider region do not establish impact in each district."
            )
            if not event_total and response_rows:
                reasons = {}
                for row in response_rows:
                    reason = row.get("matched_via") or "unspecified"
                    reasons[reason] = reasons.get(reason, 0) + 1
                payload_out["page_match_counts"] = reasons
                if set(reasons) == {"origin"}:
                    payload_out["location_basis"] = "This page matched only epicentres. " + payload_out["location_basis"]
        if spec.source_id == "hurricanes" and self.event_identity_columns:
            from .runtime.disaster_presentation import annotate_hurricane_matches

            annotate_hurricane_matches(payload_out)
        from contracts.material_policy import query_result_citation, source_citation_inputs

        source_material = _source_material_record(spec.metadata_source_id or spec.source_id)
        eez = source_metadata.get("eez_geography_derivation") or {}
        if any(row.get("matched_via") == "eez" for row in response_rows) and eez.get("license") and eez.get("source_url"):
            attribution = (source_metadata.get("row_annotations") or {}).get("eez_attribution")
            lines, citation = source_citation_inputs(source_material)
            entries = citation.get("entries") or ([{"text": citation["text"]}] if citation.get("text") else [])
            source_material = {
                **source_material,
                "attribution_lines": [*lines, *([attribution] if attribution else [])],
                "citation": {**citation, "entries": [*entries, {
                    "role": "reference",
                    "parts": {"agency": "Flanders Marine Institute", "title": "World EEZ v12",
                              "license": eez["license"], "url": eez["source_url"], "vintage": "2023"},
                }]},
            }
        result_citation = query_result_citation(
            source_material,
            _pack_material_record(str(spec.pack_id or "")),
            accessed=datetime.now(timezone.utc).date().isoformat(),
        )
        if result_citation:
            payload_out["citation"] = result_citation
        if spec.source_id in EVENT_LABEL_FIELDS and self.event_label_columns:
            payload_out["label_fields"] = self.event_label_columns
        if self.include_provenance or spec.source_id == "era5_climate_archive":
            payload_out["provenance"] = {
                "pack_id": spec.pack_id,
                "source_ids": [spec.source_id],
                "licenses": (result_citation or {}).get("licenses", []),
            }
        if spec.source_id == "era5_climate_archive":
            provenance = payload_out["provenance"]
            provenance.update({key: source_metadata[key] for key in (
                "geometry_release", "grid_resolution", "native_resolution_deg", "source_release",
                "spatial_aggregation", "temporal_aggregation", "anomaly_reference_period", "valid_area_fraction"
            ) if key in source_metadata})
            provenance["geometry_scope"] = "GLOBAL"
            returned = {row.get("loc_id") for row in response_rows}
            if self.climate_aliases is None:
                provenance["alias_status"] = "unavailable"
            elif self.climate_aliases:
                provenance["alias_bindings"] = [
                    {"requested_loc_id": loc, "resolved_loc_id": target,
                     "method": "global_to_preferred_lookup"}
                    for loc, target in self.climate_aliases.items() if target in returned
                ]
        return payload_out, warnings

    # ------------------------------------------------------------------
    # Stage: settlement and success logging
    # ------------------------------------------------------------------

    async def settle(self) -> JSONResponse | None:
        if not self.settlement_id:
            return None
        try:
            settled, settlement_payload = await asyncio.to_thread(
                settle_commercial_access,
                self.request_id,
                self.settlement_id,
                success=True,
                request_fingerprint=self.request_fingerprint,
                caller_binding=self.caller_key,
            )
        except Exception as exc:
            self.req.state.analytics_settlement_failed = True
            return self.spec_error(
                "commercial_access_verifier_error",
                f"Commercial settlement failed: {exc}",
                502,
                retry_hint="Retry the paid request after verifier settlement is healthy.",
            )
        self.settlement_payload = settlement_payload
        if not settled:
            self.req.state.analytics_settlement_failed = True
            return self.spec_error(
                str((settlement_payload or {}).get("code") or "commercial_access_verifier_error"),
                str((settlement_payload or {}).get("message") or "Commercial settlement failed."),
                int((settlement_payload or {}).get("http_status") or 502),
                retry_hint="Retry the paid request after verifier settlement is healthy.",
            )
        return None

    def finish(
        self,
        payload_out: dict[str, Any],
        response_rows: list[dict[str, Any]],
        warnings: list[dict[str, Any]],
    ) -> JSONResponse:
        spec = self.spec
        response = JSONResponse(payload_out)
        if self.settlement_id:
            for key, value in settlement_headers(self.settlement_payload).items():
                response.headers[key] = value
        response_size_bytes = len(json.dumps(payload_out, ensure_ascii=False).encode("utf-8"))
        self.log_event(
            pack_id=spec.pack_id,
            source_id=spec.source_id,
            decision="allow",
            row_count=len(response_rows),
            response_size_bytes=response_size_bytes,
            status_code=200,
            warnings_count=len(warnings),
            error_code=None,
            lane_hint=spec.pack_id,
            query_granularity=str(self.normalized_time.get("granularity") or "") or None,
            settlement_id=self.settlement_id,
            amount_charged_usdc_base_units=self.amount_charged_usdc_base_units,
            revenue_attributed_usdc_base_units=self.amount_charged_usdc_base_units,
        )
        return response

    async def bind_climate_aliases(self) -> None:
        """Translate only reviewed one-to-one aliases. Keep requested filters in the response."""
        from .runtime.external_reference_adapters import administrative_loc_id_aliases, ExternalReferenceUnavailable
        import re

        exact = self.exact_filters.get("loc_id")
        listed = self.in_filters.get("loc_id") or []
        ids = [*self.normalized_region_ids, exact, *listed]
        requested = sorted({loc for loc in ids if isinstance(loc, str) and "-" in loc
                            and not re.match(r"^[A-Z]{3}-G[12][0-9]", loc)})
        self.exact_region_selection = True
        self.climate_aliases = {}
        if not requested:
            self._exact_climate_regions()
            return
        try:
            pairs = await asyncio.to_thread(administrative_loc_id_aliases, requested)
        except ExternalReferenceUnavailable:
            self.climate_aliases = None
            self._exact_climate_regions()
            return
        self.climate_aliases = {loc: value for loc, value in pairs.items()
                                if loc in requested and re.match(r"^[A-Z]{3}-G[12][0-9]", value)}
        if isinstance(exact, str) and exact in self.climate_aliases:
            self.exact_filters["loc_id"] = self.climate_aliases[exact]
        if listed:
            self.in_filters["loc_id"] = [self.climate_aliases.get(loc, loc) for loc in listed]

        _DatasetQueryRun._exact_climate_regions(self)

    def _exact_climate_regions(self):
        # Apply exact archive geography before SQL pagination, even for GLOBAL IDs.
        prefixes = getattr(self, "hierarchical_prefix_filters", {})
        regions = prefixes.get("loc_id")
        if not regions or "loc_id" in self.exact_filters or "loc_id" in self.in_filters:
            return
        aliases = self.climate_aliases or {}
        self.in_filters["loc_id"] = list(dict.fromkeys(aliases.get(loc, loc) for loc in regions))
        del prefixes["loc_id"]

    async def check_us_area(self):
        if self.spec.pack_id not in {"usa_census", "cejst"}:
            return None
        from .runtime.usa_query_context import non_admin_areas, county_alternatives

        filters = self.payload.get("filters")
        if not isinstance(filters, dict) or not isinstance(filters.get("region_ids", []), list):
            return None
        equals = filters.get("equals")
        exact = equals.get("loc_id", []) if isinstance(equals, dict) else []
        ids = [*filters.get("region_ids", []), *(exact if isinstance(exact, list) else [exact])]
        areas = non_admin_areas(str(loc).strip().upper() for loc in ids)
        if not areas:
            return None
        detail = await asyncio.to_thread(county_alternatives, areas[0])
        level = "tract" if self.spec.pack_id == "cejst" or "_tract" in self.spec.source_id else "county"
        return self.spec_error("location_not_supported",
            f"This source reports {level} observations. It has no direct observations for {areas[0]}.",
            400, details={**detail, "unsupported_ids": areas[:10], "observation_level": level},
            retry_hint=detail["message"] + (" A county filter selects its tracts." if level == "tract" else ""))

    async def execute(self) -> Response:
        for stage in (
            self.resolve_source,
            self.check_source_access,
            self.validate_granularity_and_metrics,
            self.parse_filters,
            self.parse_aggregation,
            self.parse_limit,
            self.parse_sort,
            self.check_scope_and_time,
        ):
            if stage == self.parse_filters:
                rejection = await self.check_us_area()
                if rejection is not None:
                    return rejection
            if current_policy().hosted and stage in (self.resolve_source, self.check_scope_and_time):
                # Catalog and Parquet reads must not block the hosted event loop.
                from contextvars import copy_context
                try:
                    rejection = await run_mcp_blocking("get_data", copy_context().run, stage)
                except MCPExecutionCapacityError:
                    return self.error("query_capacity_busy", "Query workers are busy.", 429)
                except MCPExecutionTimeoutError:
                    return self.error("query_timeout", "Query preparation timed out.", 504,
                                      retry_hint="Select one source_id, one region and a shorter time range.")
            else:
                rejection = stage()
            if rejection is not None:
                return rejection
        rejection = await self.authorize_access()
        if rejection is not None:
            return rejection
        if self.spec.source_id == "era5_climate_archive":
            await self.bind_climate_aliases()
        if not self.archive_plan:
            self.plan_select_columns()
        rows = await self.run_query()
        if isinstance(rows, Response):
            return rows
        response_rows, null_only_rows_omitted = (rows, 0) if self.archive_plan else self.shape_rows(rows)
        page_length = self.limit
        if current_policy().hosted and not self.archive_plan and text_query_fields(self.spec).intersection(self.metrics):
            page_length = _text_page_length(response_rows, self.limit, mcp_text_inline_limit_bytes())
        self.truncated = len(response_rows) > page_length
        response_rows = response_rows[:page_length]
        self.next_offset = (
            self.offset + len(response_rows)
            if self.truncated and (not current_policy().hosted or self.offset + len(response_rows) <= _HOSTED_MAX_OFFSET) else None
        )
        if response_rows and "geometry_source_year" in getattr(self, "row_dimension_columns", ()):
            from .runtime.disaster_presentation import annotate_edition_names
            await asyncio.to_thread(annotate_edition_names, response_rows, source_id=self.spec.source_id)
        elif self.spec.source_id == "era5_climate_archive":
            from .runtime.disaster_presentation import annotate_place_rows
            await asyncio.to_thread(annotate_place_rows, response_rows)
            country_ids = {stored: native for native, stored in (self.climate_aliases or {}).items()}
            for row in response_rows:
                if row.get("loc_id") in country_ids:
                    row.setdefault("country_loc_id", country_ids[row["loc_id"]])
        elif (self.spec.pack_id in DISASTER_PACKS or self.spec.pack_id == "usa_cbp"
                or (self.spec.pack_id == "usa_census" and "_county" in self.spec.source_id)):
            from .runtime.disaster_presentation import annotate_place_rows

            bounds = getattr(self, "regional_bounds", None)
            await asyncio.to_thread(annotate_place_rows, response_rows + bounds if bounds else response_rows)
        payload_out, warnings = self.build_response_payload(response_rows, null_only_rows_omitted)
        if self.spec.pack_id == "cejst":
            from .runtime.usa_query_context import cejst_warning
            note = cejst_warning(self.spec.source_id)
            if note:
                warnings.append(note)
        if self.spec.query_mode == "single_source_events" and any(
                w.get("code") == "no_rows_matched" for w in warnings):
            from .runtime.usa_query_context import non_admin_areas, county_alternatives
            areas = non_admin_areas(self.normalized_region_ids)
            if areas:
                alternative = await asyncio.to_thread(county_alternatives, areas[0])
                warnings.append({"code": "inspect_county_overlap", **alternative})
                payload_out["next_step"] = alternative["next_step"]
        if self.spec.pack_id == "usa_census":
            from .runtime.census_comparisons import comparison_warnings

            exact = self.equals_filters.get("loc_id") or []
            ids = [*self.normalized_region_ids, *(exact if isinstance(exact, list) else [exact])]
            if getattr(self, "usa_summary_choice", None):
                warnings.append(dict(code="acs_summary_selected", source_id=self.spec.source_id,
                                     candidates=self.usa_summary_choice,
                                     message="Selected an ACS survey estimate. Five-year summaries are preferred "
                                             "when both products cover the request. " + acs_count_guidance(self.metrics)))
            warnings.extend(getattr(self, "census_notes", []))
            payload_out["metric_availability_scope"] = "source, varies by geography"
            warnings.extend(await asyncio.to_thread(
                comparison_warnings, self.spec.source_id, response_rows, self.normalized_time or {}, ids,
            ))
        if (self.spec.pack_id != "usa_census" and self.spec.query_mode != "single_source_events"
                and (self.spec.pack_id == "usa_cbp" or (
                    "geometry_source_year" in self.row_dimension_columns
                    and any(re.fullmatch(r"USA-[A-Z]{2}-\d{3}", row.get("loc_id") or "") for row in response_rows)))):
            from .runtime.census_comparisons import county_warnings
            warnings.extend(await asyncio.to_thread(
                county_warnings, self.spec.source_id, response_rows, self.normalized_time or {}, self.normalized_region_ids,
            ))
        if self.archive_plan:
            from .runtime.nws_archive import annotate
            annotate(payload_out, self.archive_plan, self.filters)
        rejection = await self.settle()
        if rejection is not None:
            return rejection
        return self.finish(payload_out, response_rows, warnings)


async def execute_query_dataset_payload(req: Request, payload: dict[str, Any]) -> Response:
    """Run the paid/agent dataset query; also called in-process by MCP get_data."""
    pack_id = payload.get("pack_id") if isinstance(payload, dict) else None
    if isinstance(pack_id, str) and pack_id in ("currency_fx", "global_building_atlas", "cmip6"):
        from mapmover.runtime import place_indexes
        request_id = normalize_api_request_id(payload)
        try:
            result = await run_mcp_blocking("get_data", place_indexes.query,
                                            {**payload, "request_id": request_id}, timeout_seconds=20)
        except MCPExecutionCapacityError:
            return build_api_error_response(request_id, "query_capacity_busy",
                                            "Query workers are busy. This lookup did not start.", 429,
                                            retry_hint="Wait for active requests to finish, then retry this lookup once.")
        except MCPExecutionTimeoutError:
            return build_api_error_response(request_id, "query_timeout",
                                            "The lookup timed out. No result was confirmed.", 504,
                                            details={"single_lookup": True},
                                            retry_hint="Let the current work finish before trying this lookup once more.")
        except place_indexes.IndexQueryError as exc:
            return build_api_error_response(request_id, exc.code, str(exc), 400, details=exc.details)
        except place_indexes.ProviderBusy as exc:
            return build_api_error_response(request_id, "remote_provider_busy",
                                            f"The provider is busy. Retry in {exc.seconds} seconds.", 503,
                                            details={"retry_after": exc.seconds})
        except ValueError as exc:
            return build_api_error_response(request_id, "invalid_remote_query", str(exc), 400)
        except Exception:
            logging.getLogger(__name__).exception("Index query failed for %s", pack_id)
            return build_api_error_response(request_id, "remote_unavailable",
                                            "The index or provider failed to return a result. Keep the request ID for support.", 503)
        return JSONResponse(result)
    if isinstance(pack_id, str) and pack_id.strip().lower() == "gdex_era5_monthly":
        from mapmover.runtime import gdex

        request_id = normalize_api_request_id(payload)
        try:
            result = await run_mcp_blocking("get_data", gdex.query, {**payload, "request_id": request_id},
                                            timeout_seconds=45)
        except gdex.ProviderBusy as exc:
            limited = isinstance(exc, gdex.RateLimited)
            reason = "GDEX requested a pause." if limited else "DaedalMap's GDEX request slot is busy or cooling down."
            message = f"{reason} You can retry in {exc.seconds} seconds."
            return JSONResponse({
                "request_id": request_id, "pack_id": gdex.PACK, "provider": "NSF NCAR GDEX",
                "access_mode": "remote", "api_status": "api_rate_limited" if limited else "provider_busy",
                "error": {"code": "remote_rate_limited" if limited else "remote_provider_busy", "message": message},
                "next_step": {"action": "retry_source_query", "retry_after_seconds": exc.seconds},
                "guidance": {"action": "retry_source_query", "message": message},
                "clarification": {"required": False, "reason": "provider_failure", "questions": []},
            }, status_code=503, headers={"Retry-After": str(exc.seconds)})
        except ValueError as exc:
            return build_api_error_response(request_id, "invalid_remote_query", str(exc), 400)
        except Exception as exc:
            status = None
            if isinstance(exc, gdex.ProviderFailure):
                reason, status = exc.reason, exc.status
            elif isinstance(exc, MCPExecutionTimeoutError):
                reason = "execution_timeout"
            elif isinstance(exc, MCPExecutionCapacityError):
                reason = "execution_capacity"
            elif isinstance(exc, gdex.Unavailable):
                reason = "grid_index_unavailable"
            else:
                reason = "runtime_error"
            logging.getLogger(__name__).warning("ERA5 failure reason=%s http=%s exception=%s",
                                                 reason, status, type(exc).__name__)
            messages = {
                "upstream_http": f"GDEX returned HTTP {status}.",
                "upstream_timeout": "GDEX did not respond in time.",
                "upstream_tls": "The secure connection to GDEX failed.",
                "upstream_connection": "DaedalMap could not connect to GDEX.",
                "invalid_response": "GDEX returned data that failed grid or value checks.",
                "response_too_large": "The GDEX response exceeded the download limit.",
                "query_deadline": "The ERA5 query reached its time limit.",
                "execution_timeout": "The hosted ERA5 query timed out.",
                "execution_capacity": "All hosted workers are busy.",
                "grid_index_unavailable": "The ERA5 grid index could not be verified.",
                "runtime_error": "DaedalMap could not process the ERA5 query.",
            }
            message = messages[reason]
            return JSONResponse({
                "request_id": request_id, "pack_id": gdex.PACK, "provider": "NSF NCAR GDEX",
                "availability_status": reason, "access_mode": "remote",
                "error": {"code": "remote_unavailable", "message": message,
                          "details": {"stage": reason, "upstream_status": status}},
                "next_step": {"action": "retry_source_query"},
                "guidance": {"action": "retry_source_query", "message": "You can retry later."},
                "clarification": {"required": False, "reason": reason, "questions": []},
            }, status_code=503)
        return JSONResponse(result)
    if isinstance(pack_id, str) and (pack_id.strip().lower() == "nasa_power" or pack_id.strip().lower().startswith("nasa_power_")):
        from duckdb import Error as CrosswalkError
        from mapmover.runtime.external_reference_adapters import ExternalReferenceUnavailable
        from mapmover.runtime.global_country_crosswalk import CONNECTION_FAMILY
        from mapmover.runtime.nasa_power import ACCESS_LABEL, PowerUnavailable, UnindexedPowerRegions, configured_pack, query_remote

        pack_id = pack_id.strip().lower()
        requested_pack = pack_id
        if pack_id == "nasa_power":
            from mapmover.runtime.nasa_power import source_pack
            try:
                pack_id = source_pack(payload.get("source_id"), payload.get("metrics"))
            except ValueError as exc:
                return build_api_error_response(normalize_api_request_id(payload), "invalid_remote_query", str(exc), 400)
        remote = configured_pack(pack_id)
        if remote is None and requested_pack == "nasa_power":
            return build_api_error_response(normalize_api_request_id(payload), "remote_query_unavailable",
                                            "The selected NASA grid is unavailable.", 503)
        if remote is not None:
            request_id = normalize_api_request_id(payload)
            try:
                result = await run_mcp_blocking("get_data", query_remote, pack_id, remote, {**payload, "request_id": request_id}, timeout_seconds=45)
            except PowerUnavailable as exc:
                message = {
                    "api_down": "NASA POWER API is unavailable for this request.",
                    "provider_busy": "DaedalMap's NASA POWER request slot is busy or cooling down.",
                    "query_deadline": "The NASA POWER query reached its time limit.",
                    "api_rate_limited": "NASA POWER is limiting requests. Try again later.",
                    "api_rejected_query": "NASA POWER rejected the generated query. No observations were returned.",
                    "invalid_api_response": "NASA POWER returned an unexpected response.",
                }[exc.status]
                action = "inspect_provider_query" if exc.status == "api_rejected_query" else "retry_source_query"
                return JSONResponse({
                    "request_id": request_id, "pack_id": pack_id, "provider": "NASA POWER", "api_status": exc.status,
                    "access_mode": "remote", "access_label": ACCESS_LABEL,
                    "error": {"code": "remote_" + exc.status, "message": message,
                              "details": {"upstream_status": exc.upstream_status}},
                    "next_step": {"action": action, "url": exc.url,
                                  **({"retry_after_seconds": exc.retry_after} if exc.retry_after else {})},
                    "guidance": {"action": action,
                                 "message": ("Check the NASA request URL and upstream status before resubmitting."
                                             if action == "inspect_provider_query" else
                                             f"You can retry in {exc.retry_after} seconds." if exc.retry_after
                                             else "You can retry later. The NASA URL is in next_step.")},
                    "clarification": {"required": False, "reason": "provider_failure", "questions": []},
                }, status_code=503 if exc.status in {"api_down", "api_rate_limited", "provider_busy", "query_deadline"} else 502,
                    headers={"Retry-After": str(exc.retry_after)} if exc.retry_after else None)
            except (CrosswalkError, ExternalReferenceUnavailable, MCPExecutionCapacityError, MCPExecutionTimeoutError) as exc:
                if isinstance(exc, MCPExecutionCapacityError):
                    availability, message = "execution_capacity", "DaedalMap is busy processing remote queries."
                elif isinstance(exc, MCPExecutionTimeoutError):
                    availability, message = "execution_timeout", "DaedalMap's remote query timed out."
                elif isinstance(exc, ExternalReferenceUnavailable):
                    availability, message = "identity_lookup_unavailable", str(exc)
                else:
                    availability, message = "crosswalk_unavailable", "DaedalMap could not read the remote pack's grid crosswalk."
                return JSONResponse({
                    "request_id": request_id, "pack_id": pack_id, "provider": "NASA POWER",
                    "access_mode": "remote", "access_label": ACCESS_LABEL, "availability_status": availability,
                    "error": {"code": "remote_query_unavailable", "message": message},
                    "next_step": {"action": "wait_then_retry", "tool": "get_data"},
                    "guidance": {"action": "wait_then_retry", "message": "Wait briefly, then retry the same get_data call."},
                    "clarification": {"required": False, "reason": availability, "questions": []},
                }, status_code=503)
            except UnindexedPowerRegions as exc:
                from .runtime.usa_query_context import non_admin_areas, county_alternatives
                areas = non_admin_areas(exc.loc_ids)
                if areas:
                    alternative = await asyncio.to_thread(county_alternatives, areas[0])
                    return JSONResponse({
                        "request_id": request_id, "pack_id": requested_pack, "access_mode": "remote",
                        "access_label": ACCESS_LABEL,
                        "error": {"code": "invalid_remote_query",
                                  "message": f"No direct climate binding for {areas[0]}. " + alternative["message"],
                                  "details": {"reason": "no_indexed_region_binding", "loc_ids": exc.loc_ids,
                                              **alternative}},
                        "next_step": alternative["next_step"],
                        "guidance": {"action": "inspect_boundary_relationships", "message": alternative["message"]},
                        "clarification": {"required": False, "reason": "no_indexed_region_binding", "questions": []},
                    }, status_code=400)
                facade = getattr(getattr(req, "state", None), "mcp_facade_pack_id", None)
                admin2 = next((loc_id for loc_id in exc.loc_ids if infer_admin_level_from_loc_id(loc_id) == 2), None)
                arguments = {"loc_id": admin2 or exc.loc_ids[0]}
                if admin2:
                    arguments.update(connection_group="overlaps", connection_family=CONNECTION_FAMILY)
                return JSONResponse({
                    "request_id": request_id, "pack_id": pack_id, "access_mode": "remote", "access_label": ACCESS_LABEL,
                    "error": {"code": "invalid_remote_query", "message": str(exc),
                              "details": {"reason": "no_indexed_region_binding", "loc_ids": exc.loc_ids}},
                    "next_step": {"action": "inspect_boundary_relationships", "tool": "get_loc_id_info",
                                  "endpoint": {
                                      "free/data": "/mcp/free/geometry",
                                      "free/research": "/mcp/free/research",
                                      "research": "/mcp/research",
                                      "free": "/mcp/free",
                                  }.get(facade, "/mcp/geography"), "arguments": arguments},
                    "guidance": {"action": "inspect_boundary_relationships",
                                 "message": "Follow next_step to inspect the requested geography. Confirm any alternative boundary before querying it."},
                    "clarification": {"required": False, "reason": "no_indexed_region_binding", "questions": []},
                }, status_code=400)
            except (ValueError, OverflowError) as exc:
                return build_api_error_response(request_id, "invalid_remote_query", str(exc), 400)
            result["pack_id"] = requested_pack
            return JSONResponse(result)
    if isinstance(payload, dict) and isinstance(payload.get("filters"), dict) and "boundary_year" in payload["filters"]:
        return build_api_error_response(normalize_api_request_id(payload), "invalid_filter",
                                        "filters.boundary_year requires a pack with indexed boundary years.", 400)
    return await _DatasetQueryRun(req, payload).execute()
