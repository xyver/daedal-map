"""Stateless Streamable HTTP MCP inside the single-process desktop mapper."""
import asyncio
import json
import os
import time
from dataclasses import dataclass, field
from datetime import datetime
from uuid import uuid4

from fastapi import APIRouter, Depends, HTTPException, Request, Response
from pydantic import BaseModel, ConfigDict, Field, ValidationError

from mapmover.security import is_local_loopback_request


def require_local(request: Request):
    if (os.getenv("DAEDALMAP_ACCESS_MODE") != "local_wrapper"
            or not is_local_loopback_request(request)
            or request.url.hostname not in {"127.0.0.1", "localhost", "::1"}):
        raise HTTPException(404)
    origin = request.headers.get("origin")
    if ((origin is not None and origin != str(request.base_url).rstrip("/"))
            or request.headers.get("sec-fetch-site") not in (None, "same-origin", "none")):
        raise HTTPException(403)
    if request.method == "POST" and request.headers.get("content-type", "").split(";")[0] != "application/json":
        raise HTTPException(415)


router = APIRouter(dependencies=[Depends(require_local)], include_in_schema=False)


class Args(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, allow_inf_nan=False)


class View(Args):
    longitude: float = Field(ge=-180, le=180)
    latitude: float = Field(ge=-90, le=90)
    zoom: float = Field(ge=0, le=24)


class Timeline(Args):
    at: str | None = None
    start: str | None = None
    end: str | None = None
    playing: bool | None = None


class Data(Args):
    source_id: str = Field(pattern=r"^[a-zA-Z0-9_.:-]+$")
    metric: str | None = Field(default=None, pattern=r"^[a-zA-Z0-9_.:-]+$")
    geo_level: str | None = Field(default=None, pattern=r"^[a-zA-Z0-9_]+$")
    year: int | None = None


class Overlay(Args):
    overlay_id: str
    active: bool


class Disasters(Args):
    dense: bool = False


TOOLS = {
    "get_map_state": (Args, "Inspect the last focused local Explore map, layers, timeline and available overlay IDs."),
    "set_map_view": (View, "Move the open map to decimal degrees and a MapLibre zoom level."),
    "set_map_time": (Timeline, "Set UTC ISO dates or playback on an existing timeline. Supply start and end together."),
    "show_map_data": (Data, "Load an installed source on the map. Use a metric ID for regional data."),
    "set_map_overlay": (Overlay, "Show or hide an overlay using an available ID from get_map_state."),
    "load_disasters": (Disasters, "Load the local ten-year disaster preset. Dense uses lower thresholds."),
}


@dataclass
class Viewer:
    seen: float = field(default_factory=time.monotonic)
    focused: float = 0
    ready: asyncio.Event = field(default_factory=asyncio.Event)
    command: dict | None = None
    reply: asyncio.Future | None = None


viewers: dict[str, Viewer] = {}


def active_viewer():
    for key, viewer in list(viewers.items()):
        if time.monotonic() - viewer.seen > 35 and viewer.reply is None:
            del viewers[key]
    return max(viewers.values(), key=lambda v: v.focused, default=None)


@router.get("/api/local/mapping/status")
async def status():
    viewer = active_viewer()
    return {"service": "mapping", "viewers": len(viewers), "busy": bool(viewer and viewer.reply)}


@router.post("/api/local/mapping/viewer")
async def exchange(body: dict):
    """One outstanding long poll per tab. Commands are never replayed on reconnect."""
    key = body.get("viewer")
    if not isinstance(key, str) or not 1 <= len(key) <= 64:
        raise HTTPException(400)
    active_viewer()
    if body.get("action") == "close":
        old = viewers.pop(key, None)
        if old and old.reply and not old.reply.done():
            old.reply.set_result({"error": "Map closed. Check the map before retrying."})
        return {}
    viewer = viewers.setdefault(key, Viewer())
    viewer.seen = time.monotonic()
    if body.get("action") == "focus":
        viewer.focused = viewer.seen
        return {}
    if body.get("action") == "reply":
        if (viewer.reply and not viewer.reply.done() and viewer.command
                and body.get("id") == viewer.command["id"]):
            viewer.reply.set_result(body.get("result"))
        return {}
    try:
        await asyncio.wait_for(viewer.ready.wait(), 15)
    except asyncio.TimeoutError:
        return {}
    if not viewer.ready.is_set():
        return {}
    viewer.ready.clear()
    return viewer.command or {}


async def dispatch(name, params):
    viewer = active_viewer()
    if not viewer:
        return {"error": "Open Explore in local Mapping and wait for the map to finish starting."}
    if viewer.reply:
        return {"error": "Map busy. Wait for the current action to finish."}
    viewer.reply = asyncio.get_running_loop().create_future()
    viewer.command = {"id": uuid4().hex, "tool": name, "args": params}
    viewer.ready.set()
    try:
        return await asyncio.wait_for(viewer.reply, 120)
    except asyncio.TimeoutError:
        return {"error": "Map acknowledgement timed out. Inspect get_map_state before retrying."}
    finally:
        viewer.command = viewer.reply = None
        viewer.ready.clear()


@router.post("/mcp/mapping")
async def mapping_mcp(body: dict):
    envelope = {"jsonrpc": "2.0", "id": body.get("id")}

    def error(code, message):
        return {**envelope, "error": {"code": code, "message": message}}

    method = body.get("method")
    if body.get("jsonrpc") != "2.0" or not isinstance(method, str):
        return error(-32600, "Invalid request")
    if "id" not in body:
        return Response(status_code=202)
    params = body.get("params", {})
    if not isinstance(params, dict):
        return error(-32602, "Expected parameters object")
    if method == "initialize":
        version = params.get("protocolVersion")
        result = {"protocolVersion": version if version in ("2025-03-26", "2025-06-18", "2025-11-25") else "2025-11-25",
                  "capabilities": {"tools": {}}, "serverInfo": {"name": "daedalmap-mapping", "version": "1.0.0"}}
    elif method == "ping":
        result = {}
    elif method == "tools/list":
        result = {"tools": [{"name": key, "description": description, "inputSchema": model.model_json_schema(),
                             "annotations": {"readOnlyHint": key == "get_map_state", "destructiveHint": False,
                                             "openWorldHint": False}}
                            for key, (model, description) in TOOLS.items()]}
    elif method == "tools/call":
        name = params.get("name")
        if not isinstance(name, str) or name not in TOOLS:
            return error(-32602, "Unknown Mapping tool")
        try:
            args = TOOLS[name][0].model_validate(params.get("arguments", {})).model_dump(exclude_none=True)
            if name == "set_map_time":
                if not args or ("start" in args) != ("end" in args):
                    raise ValueError("Provide at, playing or both start and end")
                for key in ("start", "end", "at"):
                    if key in args:
                        datetime.fromisoformat(args[key])
        except (ValidationError, ValueError) as exc:
            return error(-32602, str(exc)[:500])
        reply = await dispatch(name, args)
        result = {"content": [{"type": "text", "text": json.dumps(reply)}],
                  "isError": isinstance(reply, dict) and bool(reply.get("error"))}
    else:
        return error(-32601, "Method not found")
    return {**envelope, "result": result}
