"""Dataset query HTTP adapter."""

from __future__ import annotations

from fastapi import APIRouter, Request

from mapmover.api_query_shared import build_api_error_response
from mapmover.dataset_query_service import execute_query_dataset_payload


router = APIRouter()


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
