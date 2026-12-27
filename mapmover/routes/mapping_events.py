"""Mapping app access to the shared exact-event reader."""

from fastapi import APIRouter, Query

from mapmover.msgpack_transport import msgpack_error, msgpack_response
from mapmover.runtime.event_payload_service import EventRequestError, get_event_payload

router = APIRouter()
_COMPANIONS = {"relationships", "affected_places", "observations", "geometry", "estimates"}


@router.get("/api/mapping/events/{event_id:path}")
async def mapping_get_event(
    event_id: str,
    pack_id: str = Query(..., min_length=1),
    source_id: str | None = Query(default=None),
    include: list[str] = Query(default=[]),
):
    """Resolve a map selection using the same event payload as get_event."""
    requested = [value.strip().lower() for value in include]
    if any(value not in _COMPANIONS for value in requested):
        return msgpack_error("Unknown event companion section", 400)
    try:
        payload = get_event_payload(
            event_id,
            pack_id=pack_id,
            source_id=source_id,
            include=requested,
        )
    except EventRequestError as exc:
        return msgpack_error(str(exc), 400)
    except Exception:
        return msgpack_error("Event details are temporarily unavailable", 503)
    if payload is None:
        return msgpack_error("Event not found", 404)
    return msgpack_response(payload)
