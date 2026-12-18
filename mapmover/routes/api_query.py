"""Dataset query HTTP adapter."""

from __future__ import annotations

from fastapi import APIRouter, Query, Request
from fastapi.responses import JSONResponse

from mapmover.api_query_shared import build_api_error_response
from mapmover.dataset_query_service import execute_query_dataset_payload


router = APIRouter()


@router.get("/api/v1/packs/{pack_id}/crosswalk")
async def remote_crosswalk(pack_id: str, loc_id: str = Query(min_length=1, max_length=150),
                           offset: int = Query(0, ge=0), limit: int = Query(1000, ge=1, le=5000),
                           boundary_year: int | None = None, source_id: str | None = None):
    from duckdb import Error as CrosswalkError
    from mapmover.mcp_execution import MCPExecutionCapacityError, MCPExecutionTimeoutError, run_mcp_blocking
    from mapmover.runtime.external_reference_adapters import ExternalReferenceUnavailable
    from mapmover.runtime.nasa_power import configured_pack, crosswalk_page

    normalized = pack_id.strip().lower()
    if normalized == "nasa_power":
        from mapmover.runtime.nasa_power import source_pack
        try:
            normalized = source_pack(source_id)
        except ValueError as exc:
            return build_api_error_response(None, "invalid_remote_query", str(exc), 400)
    if normalized == "gdex_era5_monthly":
        from mapmover.runtime.gdex import crosswalk

        try:
            page = await run_mcp_blocking("get_data", crosswalk, loc_id, boundary_year, offset, limit)
        except ValueError as exc:
            return build_api_error_response(None, "invalid_remote_query", str(exc), 400)
        except Exception:
            return build_api_error_response(None, "remote_crosswalk_unavailable", "ERA5 index unavailable.", 503)
        return JSONResponse(page)
    config = configured_pack(normalized)
    if config is None:
        return build_api_error_response(None, "remote_crosswalk_not_found", "This pack has no published remote crosswalk.", 404)
    try:
        result = await run_mcp_blocking("get_data", crosswalk_page, normalized, config, loc_id, offset, limit, boundary_year)
    except ValueError as exc:
        return build_api_error_response(None, "invalid_remote_query", str(exc), 400)
    except ExternalReferenceUnavailable:
        return build_api_error_response(None, "identity_lookup_unavailable", "The published Global-to-country identity lookup is temporarily unavailable.", 503)
    except (CrosswalkError, MCPExecutionCapacityError, MCPExecutionTimeoutError):
        return build_api_error_response(None, "remote_crosswalk_unavailable", "The remote crosswalk is temporarily unavailable.", 503)
    if not result["cells"] and offset == 0:
        return build_api_error_response(None, "loc_id_not_indexed", "This loc_id has no cells in the pack crosswalk. See get_pack for indexed spines.", 404)
    return JSONResponse(result)


@router.get("/api/v1/packs/{pack_id}/admin1")
async def remote_admin1(pack_id: str, country: str = Query(pattern=r"^[A-Z]{3}$"),
                        offset: int = Query(0, ge=0), limit: int = Query(100, ge=1, le=300)):
    from duckdb import Error as CrosswalkError
    from mapmover.mcp_execution import MCPExecutionCapacityError, MCPExecutionTimeoutError, run_mcp_blocking
    from mapmover.runtime.nasa_power import configured_pack, indexed_admin1_page

    normalized = pack_id.strip().lower()
    config = configured_pack(normalized)
    if config is None:
        return build_api_error_response(None, "remote_crosswalk_not_found", "This pack has no published remote crosswalk.", 404)
    try:
        result = await run_mcp_blocking("get_data", indexed_admin1_page, normalized, config, country, offset, limit)
    except (CrosswalkError, MCPExecutionCapacityError, MCPExecutionTimeoutError):
        return build_api_error_response(None, "remote_crosswalk_unavailable", "The remote crosswalk is temporarily unavailable.", 503)
    return JSONResponse(result)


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
