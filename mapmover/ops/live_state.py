"""Ops live state."""

from __future__ import annotations

import gzip
import hashlib
import json
import os
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import urlparse
from mapmover.runtime_config import cloud_internal_api_token, get_runtime_config
from mapmover.paths import DATA_ROOT
try:
    import boto3
except ImportError:
    boto3 = None
try:
    import msgpack
except ImportError:
    msgpack = None
try:
    from botocore.config import Config as BotocoreConfig
except ImportError:
    BotocoreConfig = None
try:
    import requests
except ImportError:
    requests = None
from mapmover.ops.config import (
    DEFAULT_OPS_HISTORY_DISPLAY_HOURS,
    DEFAULT_OPS_HISTORY_RETENTION_HOURS,
    DEFAULT_OPS_LIVE_STATE_BASE_URL,
    HURRICANE_LIVE_FEED,
    HURRICANE_OPS_COLLECTORS,
    HURRICANE_SOURCE_PRIORITY,
    LIVE_STATE_HISTORY_TTL_SECONDS,
    LIVE_STATE_SNAPSHOT_TTL_SECONDS,
    PRIVATE_ROOT,
    WILDFIRE_COLLECTOR_ISO3,
    WILDFIRE_LIVE_FEED,
    WILDFIRE_OPS_COLLECTORS,
)
from mapmover.ops.feeds import _normalize_ops_feed_id
from mapmover.ops.hurricane import (
    _compose_hurricane_candidates,
    _hurricane_logical_identity,
    _hurricane_name_year_key,
    _normalize_hurricane_source_identity,
)


_LIVE_STATE_CACHE: dict[tuple[str, str], tuple[float, object]] = {}


_LIVE_STATE_CACHE_LOCK = threading.Lock()


_LIVE_STATE_STATUS: dict[tuple[str, str], str] = {}


_LIVE_STATE_STATUS_LOCK = threading.Lock()


def _object_store_bucket() -> str:
    cloud_cfg = get_runtime_config().get("cloud", {}) or {}
    return str(os.environ.get("S3_BUCKET", "") or str(cloud_cfg.get("bucket", "")) or "").strip()


def _live_state_prefix() -> str:
    configured = str(os.environ.get("S3_LIVE_STATE_PREFIX", "") or "").strip().strip("/")
    if configured:
        return configured
    published_prefix = (
        str(os.environ.get("S3_PUBLISHED_PREFIX", "") or "").strip()
        or str(os.environ.get("S3_PREFIX", "") or "").strip()
        or str((get_runtime_config().get("cloud", {}) or {}).get("prefix", "") or "").strip()
        or "published"
    )
    published_prefix = published_prefix.strip("/")
    return f"{published_prefix}/live_state/collectors" if published_prefix else "live_state/collectors"


def _build_object_store_client():
    if boto3 is None or not _object_store_bucket():
        return None
    cloud_cfg = get_runtime_config().get("cloud", {}) or {}
    endpoint_url = (
        str(os.environ.get("S3_ENDPOINT_URL", "") or "").strip()
        or str(cloud_cfg.get("endpoint_url", "") or "").strip()
        or None
    )
    region = (
        str(os.environ.get("AWS_DEFAULT_REGION", "") or "").strip()
        or str(os.environ.get("AWS_REGION", "") or "").strip()
        or "auto"
    )
    # Live-state reads happen on the interactive request path.  Bound failed
    # cloud attempts so a missing network route cannot turn one unavailable
    # feed into a long serial page load.
    client_kwargs = {
        "endpoint_url": endpoint_url,
        "region_name": region,
    }
    if BotocoreConfig is not None:
        client_kwargs["config"] = BotocoreConfig(
            connect_timeout=3,
            read_timeout=5,
            retries={"max_attempts": 1, "mode": "standard"},
        )
    return boto3.client("s3", **client_kwargs)


def _read_json_object(relative_key: str) -> dict | None:
    client = _build_object_store_client()
    if client is None:
        return None
    key = f"{_live_state_prefix()}/{relative_key}".strip("/")
    try:
        response = client.get_object(Bucket=_object_store_bucket(), Key=key)
        payload = json.loads(response["Body"].read().decode("utf-8"))
        return payload if isinstance(payload, dict) else None
    except Exception:
        return None


def _read_local_live_state_snapshot(collector: str) -> dict | None:
    """Read an unpublished local collector artifact only in explicit offline mode.

    Ops is a cloud-backed operational surface in every runtime, including a
    developer's localhost session.  A local data mirror can be stale or partial,
    so it must never silently decide what an operator sees.  The fallback exists
    solely for deliberate offline collector development:
    ``OPS_ALLOW_LOCAL_LIVE_STATE_FALLBACK=1``.
    """
    runtime_mode = str(get_runtime_config().get("runtime_mode", "local")).strip().lower()
    allow_local_fallback = str(
        os.environ.get("OPS_ALLOW_LOCAL_LIVE_STATE_FALLBACK", "")
    ).strip().lower() in {"1", "true", "yes"}
    if (
        runtime_mode != "local"
        or not allow_local_fallback
        or not re.fullmatch(r"[A-Za-z0-9_-]+", collector)
    ):
        return None
    paths = (
        DATA_ROOT / "live_state" / "collectors" / collector / "snapshot.json",
        PRIVATE_ROOT / "live" / "state" / collector / "snapshot.json",
    )
    for path in paths:
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            continue
        if isinstance(payload, dict):
            return payload
    return None


def _is_live_state_snapshot(payload: object) -> bool:
    """Reject empty relay/object responses before they mask a usable fallback."""
    return (
        isinstance(payload, dict)
        and bool(payload.get("collector"))
        and isinstance(payload.get("payload_summary"), dict)
    )


def _read_jsonl_object(relative_key: str) -> list[dict]:
    client = _build_object_store_client()
    if client is None:
        return []
    key = f"{_live_state_prefix()}/{relative_key}".strip("/")
    try:
        response = client.get_object(Bucket=_object_store_bucket(), Key=key)
        raw = response["Body"].read().decode("utf-8")
    except Exception:
        return []
    entries: list[dict] = []
    for line in raw.splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            entry = json.loads(line)
        except Exception:
            continue
        if isinstance(entry, dict):
            entries.append(entry)
    return entries


def _is_local_live_state_base_url(value: str) -> bool:
    try:
        parsed = urlparse(value)
    except Exception:
        return True
    host = str(parsed.hostname or "").strip().lower()
    if not parsed.scheme or not host:
        return True
    return host in {"localhost", "127.0.0.1", "0.0.0.0", "::1"} or host.endswith(".local")


def _site_live_state_base_url() -> str:
    explicit = (
        str(os.environ.get("OPS_LIVE_STATE_BASE_URL", "") or "").strip()
        or str(os.environ.get("OPS_CONTROL_PLANE_URL", "") or "").strip()
    ).rstrip("/")
    if explicit:
        return explicit

    app_cfg = get_runtime_config().get("app", {}) or {}
    candidates = [
        os.environ.get("CLOUD_URL", ""),
        os.environ.get("SITE_URL", ""),
        app_cfg.get("site_url", ""),
        DEFAULT_OPS_LIVE_STATE_BASE_URL,
    ]
    for candidate in candidates:
        value = str(candidate or "").strip().rstrip("/")
        if value and not _is_local_live_state_base_url(value):
            return value
    return DEFAULT_OPS_LIVE_STATE_BASE_URL


def _live_state_site_headers() -> dict[str, str]:
    headers = {"Accept": "application/json"}
    token = (
        cloud_internal_api_token()
        or str(os.environ.get("CLOUD_TOKEN", "") or "").strip()
    )
    if token:
        headers["x-internal-api-key"] = token
    return headers


def _live_state_cache_ttl(kind: str) -> float:
    if kind == "history":
        return LIVE_STATE_HISTORY_TTL_SECONDS
    return LIVE_STATE_SNAPSHOT_TTL_SECONDS


def _get_live_state_cache(collector: str, kind: str) -> object | None:
    key = (collector, kind)
    now = time.monotonic()
    with _LIVE_STATE_CACHE_LOCK:
        record = _LIVE_STATE_CACHE.get(key)
        if not record:
            return None
        cached_at, payload = record
        if now - cached_at > _live_state_cache_ttl(kind):
            _LIVE_STATE_CACHE.pop(key, None)
            return None
        return payload


def _set_live_state_cache(collector: str, kind: str, payload: object) -> None:
    key = (collector, kind)
    with _LIVE_STATE_CACHE_LOCK:
        _LIVE_STATE_CACHE[key] = (time.monotonic(), payload)


def _set_live_state_status(collector: str, kind: str, status: str) -> None:
    key = (collector, kind)
    with _LIVE_STATE_STATUS_LOCK:
        _LIVE_STATE_STATUS[key] = status


def _get_live_state_status(collector: str, kind: str) -> str:
    key = (collector, kind)
    with _LIVE_STATE_STATUS_LOCK:
        return str(_LIVE_STATE_STATUS.get(key) or "").strip()


def _cloud_live_state_expected() -> bool:
    return bool(_object_store_bucket())


def _fetch_live_state_via_site(
    collector_name: str,
    kind: str,
    *,
    frame_hash: str | None = None,
) -> dict | list | None:
    if requests is None:
        return None
    base_url = _site_live_state_base_url()
    collector = str(collector_name or "").strip()
    if not base_url or not collector or kind not in {"snapshot", "history", "timeline-index", "frame"}:
        return None
    suffix = f"/{frame_hash}" if kind == "frame" and frame_hash else ""
    try:
        response = requests.get(
            f"{base_url}/api/internal/live-state/{collector}/{kind}{suffix}",
            headers=_live_state_site_headers(),
            timeout=4,
        )
        if response.status_code >= 300:
            return None
        payload = response.json()
    except Exception:
        return None
    if kind in {"snapshot", "timeline-index", "frame"}:
        return payload if isinstance(payload, dict) else None
    if isinstance(payload, list):
        return [item for item in payload if isinstance(item, dict)]
    return None


def _load_snapshot_child_safely(collector_name: str) -> dict | None:
    """A composite feed must survive one physical upstream/source failing."""
    try:
        return load_current_state_snapshot(collector_name)
    except Exception:
        return None


def _load_history_child_safely(collector_name: str) -> list[dict]:
    """A composite feed's retained view must also survive one child failure."""
    try:
        entries = load_current_state_history(collector_name)
        return entries if isinstance(entries, list) else []
    except Exception:
        return []


def _wildfire_event_with_geography(event: dict, collector_name: str) -> dict:
    """Attach the collector's stable geography to a wildfire event.

    New collector snapshots publish these fields themselves. The fallback is
    kept here so previously published snapshots and retained history can also
    be filtered correctly.
    """
    result = dict(event)
    iso3 = str(result.get("iso3") or WILDFIRE_COLLECTOR_ISO3.get(collector_name) or "").upper()
    if iso3:
        result["iso3"] = iso3
        state = str(result.get("state") or "").strip().upper()
        result.setdefault("loc_id", f"{iso3}-{state}" if iso3 == "USA" and state else iso3)
    return result


def load_current_state_snapshot(
    collector_name: str,
    _composed_children: list[dict] | None = None,
) -> dict | None:
    collector = _normalize_ops_feed_id(collector_name)
    if not collector:
        return None
    if collector == HURRICANE_LIVE_FEED:
        # Each authority is an independent runtime read. Loading them together
        # avoids turning four site-fallback timeouts into a serial startup cost.
        if _composed_children is None:
            with ThreadPoolExecutor(max_workers=len(HURRICANE_OPS_COLLECTORS)) as executor:
                children = list(executor.map(_load_snapshot_child_safely, HURRICANE_OPS_COLLECTORS))
        else:
            children = _composed_children
        children = [item for item in children if isinstance(item, dict)]
        if not children:
            return None
        storms_by_key: dict[str, dict] = {}
        name_year_index: dict[str, str] = {}
        for child in children:
            summary = child.get("payload_summary") if isinstance(child.get("payload_summary"), dict) else {}
            for raw_item in summary.get("storms") or []:
                if not isinstance(raw_item, dict):
                    continue
                item = _normalize_hurricane_source_identity(raw_item)
                name_year_key = _hurricane_name_year_key(item)
                identity = item.get("identity") if isinstance(item.get("identity"), dict) else {}
                canonical_id = str(identity.get("canonical_id") or "").strip()
                key = (
                    name_year_index.get(name_year_key)
                    or canonical_id
                    or name_year_key
                    or str(item.get("storm_id") or "")
                )
                if name_year_key:
                    name_year_index[name_year_key] = key
                existing = storms_by_key.get(key)
                source = str(item.get("source") or "").upper()
                if existing is None:
                    normalized = dict(item)
                    normalized["contributing_sources"] = [source] if source else []
                    normalized["source_identities"] = {
                        source: identity
                    } if source and identity else {}
                    normalized["source_candidates"] = {source: dict(item)} if source else {}
                    if source == "GDACS":
                        normalized["gdacs_alert"] = {
                            field: item.get(field)
                            for field in (
                                "alert_level", "alert_score", "countries", "iso3",
                                "population_affected", "vulnerability", "description",
                                "source_url",
                            )
                        }
                    storms_by_key[key] = normalized
                    continue
                existing_source = str(existing.get("source") or "").upper()
                if source == "GDACS":
                    existing["gdacs_alert"] = {
                        key: item.get(key)
                        for key in (
                            "alert_level", "alert_score", "countries", "iso3",
                            "population_affected", "vulnerability", "description",
                            "source_url",
                        )
                    }
                if source and source not in existing.get("contributing_sources", []):
                    existing.setdefault("contributing_sources", []).append(source)
                if source and identity:
                    existing.setdefault("source_identities", {})[source] = identity
                if source:
                    existing.setdefault("source_candidates", {})[source] = dict(item)
                if HURRICANE_SOURCE_PRIORITY.get(source, 0) > HURRICANE_SOURCE_PRIORITY.get(existing_source, 0):
                    replacement = dict(item)
                    replacement["contributing_sources"] = existing.get("contributing_sources", [])
                    replacement["source_identities"] = existing.get("source_identities", {})
                    replacement["source_candidates"] = existing.get("source_candidates", {})
                    if existing.get("gdacs_alert"):
                        replacement["gdacs_alert"] = existing["gdacs_alert"]
                    storms_by_key[key] = replacement
        storms = []
        for group_key, grouped in storms_by_key.items():
            logical_id, logical_identity = _hurricane_logical_identity(grouped, group_key)
            composed = _compose_hurricane_candidates(grouped)
            selected_source_id = str(composed.get("storm_id") or "").strip()
            if selected_source_id and selected_source_id != logical_id:
                composed["source_storm_id"] = selected_source_id
            composed["storm_id"] = logical_id
            composed["identity"] = logical_identity
            composed["source_identities"] = grouped.get("source_identities", {})
            if grouped.get("gdacs_alert"):
                composed["gdacs_alert"] = grouped["gdacs_alert"]
            storms.append(composed)
        hashes = [str(item.get("payload_hash") or "") for item in children]
        latest_checked = max(str(item.get("last_checked_at") or "") for item in children)
        latest_changed = max(str(item.get("last_changed_at") or "") for item in children)
        retention_hours = DEFAULT_OPS_HISTORY_RETENTION_HOURS
        child_retention_hours = []
        for child in children:
            try:
                hours = int(child.get("ops_history_retention_hours"))
                if hours > 0:
                    child_retention_hours.append(hours)
            except Exception:
                pass
        if child_retention_hours:
            retention_hours = max(child_retention_hours)
        # Keep the collector archive retention long enough for investigation,
        # but the default Ops map/replay surface is intentionally the recent
        # operational window. Otherwise the page first paints the retained
        # 336h collector view and then immediately collapses to the 72h scrubber.
        display_hours = min(DEFAULT_OPS_HISTORY_DISPLAY_HOURS, retention_hours)
        payload_summary = {
            "logical_feed": HURRICANE_LIVE_FEED,
            "storm_count": len(storms),
            "source_count": len(children),
            "sources": [str(item.get("collector") or "") for item in children],
            "storms": storms,
        }
        return {
            "collector": HURRICANE_LIVE_FEED,
            "fetched_at": latest_checked,
            "last_checked_at": latest_checked,
            "last_changed_at": latest_changed,
            "collector_status": "ok" if storms else "quiet",
            "payload_summary": payload_summary,
            "payload_hash": hashlib.sha256("|".join(hashes).encode("utf-8")).hexdigest(),
            "schema_version": 1,
            "feed_type": "forecast",
            "ops_history_enabled": True,
            "ops_history_retention_hours": retention_hours,
            "ops_history_display_hours": min(display_hours, retention_hours),
            "ops_default_load": "history",
        }
    if collector == WILDFIRE_LIVE_FEED:
        if _composed_children is None:
            with ThreadPoolExecutor(max_workers=len(WILDFIRE_OPS_COLLECTORS)) as executor:
                children = list(executor.map(_load_snapshot_child_safely, WILDFIRE_OPS_COLLECTORS))
        else:
            children = _composed_children
        children = [item for item in children if isinstance(item, dict)]
        if not children:
            return None
        events = []
        for child in children:
            summary = child.get("payload_summary") if isinstance(child.get("payload_summary"), dict) else {}
            child_collector = str(child.get("collector") or "")
            events.extend(
                _wildfire_event_with_geography(item, child_collector)
                for item in (summary.get("events") or [])
                if isinstance(item, dict)
            )
        area_values = []
        for event in events:
            try:
                area_values.append(float(event.get("area_km2")))
            except (TypeError, ValueError):
                continue
        checked = max(str(item.get("last_checked_at") or "") for item in children)
        changed = max(str(item.get("last_changed_at") or "") for item in children)
        return {"collector": WILDFIRE_LIVE_FEED, "fetched_at": checked, "last_checked_at": checked,
                "last_changed_at": changed, "collector_status": "ok" if events else "quiet",
                "payload_summary": {"logical_feed": WILDFIRE_LIVE_FEED, "event_count": len(events), "active_count": len(events), "source_count": len(children), "max_area_km2": max(area_values) if area_values else None, "events": events},
                "payload_hash": hashlib.sha256("|".join(str(item.get("payload_hash") or "") for item in children).encode("utf-8")).hexdigest(),
                "schema_version": 1, "feed_type": "live_only", "ops_history_enabled": True,
                "ops_history_retention_hours": DEFAULT_OPS_HISTORY_RETENTION_HOURS,
                "ops_history_display_hours": DEFAULT_OPS_HISTORY_DISPLAY_HOURS, "ops_default_load": "snapshot"}
    cached = _get_live_state_cache(collector, "snapshot")
    if _is_live_state_snapshot(cached):
        _set_live_state_status(collector, "snapshot", "cache")
        return cached
    snapshot = (
        _fetch_live_state_via_site(collector, "snapshot")
        if collector == "usa_nws_alerts"
        else _read_json_object(f"{collector}/snapshot.json")
    )
    if _is_live_state_snapshot(snapshot):
        _set_live_state_cache(collector, "snapshot", snapshot)
        _set_live_state_status(
            collector,
            "snapshot",
            "railway_hot" if collector == "usa_nws_alerts" else "cloud",
        )
        return snapshot
    snapshot = (
        _read_json_object(f"{collector}/snapshot.json")
        if collector == "usa_nws_alerts"
        else _fetch_live_state_via_site(collector, "snapshot")
    )
    if _is_live_state_snapshot(snapshot):
        _set_live_state_cache(collector, "snapshot", snapshot)
        _set_live_state_status(collector, "snapshot", "site_fallback")
        return snapshot
    snapshot = _read_local_live_state_snapshot(collector)
    if _is_live_state_snapshot(snapshot):
        _set_live_state_cache(collector, "snapshot", snapshot)
        _set_live_state_status(collector, "snapshot", "local_fallback")
        return snapshot
    _set_live_state_status(
        collector,
        "snapshot",
        "cloud_unavailable" if _cloud_live_state_expected() else "cloud_not_configured",
    )
    return None


def _compose_logical_history(
    logical_feed: str,
    physical_collectors: tuple[str, ...],
    child_histories: list[list[dict]],
) -> list[dict]:
    """Reconstruct complete logical frames at each physical-child change.

    A raw union of child histories is not a valid map replay: it makes one
    child look like the entire wildfire/hurricane feed. Carry forward each
    healthy child's latest known snapshot, then run the same composition used
    for the current logical state.
    """
    changes: list[tuple[str, str, dict]] = []
    for collector, entries in zip(physical_collectors, child_histories):
        for entry in entries:
            if not isinstance(entry, dict):
                continue
            observed_at = str(
                entry.get("published_at")
                or entry.get("last_changed_at")
                or entry.get("upstream_issued_at")
                or ""
            ).strip()
            if observed_at:
                changes.append((observed_at, collector, entry))
    changes.sort(key=lambda item: item[0])

    latest_by_collector: dict[str, dict] = {}
    composed_entries: list[dict] = []
    previous_hash = ""
    for observed_at, collector, entry in changes:
        latest_by_collector[collector] = {
            **entry,
            # History entries are snapshots in compact form; retain their
            # physical identity so the normal logical composer can attribute
            # geography and authority correctly.
            "collector": str(entry.get("collector") or collector),
        }
        logical_snapshot = load_current_state_snapshot(
            logical_feed,
            _composed_children=list(latest_by_collector.values()),
        )
        if not isinstance(logical_snapshot, dict):
            continue
        payload_hash = str(logical_snapshot.get("payload_hash") or "")
        if payload_hash and payload_hash == previous_hash:
            continue
        previous_hash = payload_hash
        composed_entries.append({
            "collector": logical_feed,
            "published_at": observed_at,
            "last_changed_at": observed_at,
            "upstream_issued_at": logical_snapshot.get("upstream_issued_at"),
            "collector_status": logical_snapshot.get("collector_status"),
            "payload_hash": payload_hash,
            "payload_summary": logical_snapshot.get("payload_summary"),
            "schema_version": logical_snapshot.get("schema_version"),
            "feed_type": logical_snapshot.get("feed_type"),
            "ops_default_load": logical_snapshot.get("ops_default_load"),
        })
    return composed_entries


def load_current_state_history(collector_name: str, limit: int | None = None) -> list[dict]:
    collector = _normalize_ops_feed_id(collector_name)
    if not collector:
        return []
    if collector == HURRICANE_LIVE_FEED:
        # Fetch independently, then retain one authority-prioritized logical
        # storm state for each child change.
        with ThreadPoolExecutor(max_workers=len(HURRICANE_OPS_COLLECTORS)) as executor:
            child_histories = list(executor.map(_load_history_child_safely, HURRICANE_OPS_COLLECTORS))
        entries = _compose_logical_history(HURRICANE_LIVE_FEED, HURRICANE_OPS_COLLECTORS, child_histories)
        return entries[-limit:] if limit is not None and limit >= 0 else entries
    if collector == WILDFIRE_LIVE_FEED:
        with ThreadPoolExecutor(max_workers=len(WILDFIRE_OPS_COLLECTORS)) as executor:
            child_histories = list(executor.map(_load_history_child_safely, WILDFIRE_OPS_COLLECTORS))
        entries = _compose_logical_history(WILDFIRE_LIVE_FEED, WILDFIRE_OPS_COLLECTORS, child_histories)
        return entries[-limit:] if limit is not None and limit >= 0 else entries
    cached = _get_live_state_cache(collector, "history")
    if isinstance(cached, list):
        _set_live_state_status(collector, "history", "cache")
        entries = cached
    else:
        entries = (
            _fetch_live_state_via_site(collector, "history")
            if collector == "usa_nws_alerts"
            else _read_jsonl_object(f"{collector}/history.jsonl")
        )
        if isinstance(entries, list) and entries:
            _set_live_state_status(
                collector,
                "history",
                "railway_hot" if collector == "usa_nws_alerts" else "cloud",
            )
        else:
            entries = (
                _read_jsonl_object(f"{collector}/history.jsonl")
                if collector == "usa_nws_alerts"
                else _fetch_live_state_via_site(collector, "history")
            )
            if isinstance(entries, list) and entries:
                _set_live_state_status(collector, "history", "site_fallback")
    if not isinstance(entries, list):
        entries = []
    if isinstance(entries, list) and entries:
        _set_live_state_cache(collector, "history", entries)
    else:
        _set_live_state_status(
            collector,
            "history",
            "cloud_unavailable" if _cloud_live_state_expected() else "cloud_not_configured",
        )
    if limit is not None and limit >= 0:
        return entries[-limit:]
    return entries


def load_current_state_timeline_index(collector_name: str) -> dict | None:
    """Read compact cursor metadata without touching a retained raw archive."""
    collector = _normalize_ops_feed_id(collector_name)
    if not collector or not re.fullmatch(r"[A-Za-z0-9_-]+", collector):
        return None
    payload = (
        _fetch_live_state_via_site(collector, "timeline-index")
        if collector == "usa_nws_alerts"
        else _read_json_object(f"{collector}/timeline_index.json")
    )
    if collector == "usa_nws_alerts" and not isinstance(payload, dict):
        payload = _read_json_object(f"{collector}/timeline_index.json")
    if not isinstance(payload, dict) or not isinstance(payload.get("frames"), list):
        return None
    return payload


def load_current_state_timeline_frame(collector_name: str, frame_key: object) -> dict | None:
    """Read one independently published retained snapshot for an Ops cursor."""
    collector = _normalize_ops_feed_id(collector_name)
    key = str(frame_key or "").strip().replace("\\", "/")
    if (
        not collector
        or not re.fullmatch(r"[A-Za-z0-9_-]+", collector)
        or not re.fullmatch(r"timeline_frames/[a-f0-9]{64}\.json", key)
    ):
        return None
    if collector == "usa_nws_alerts":
        payload_hash = key.removeprefix("timeline_frames/").removesuffix(".json")
        payload = _fetch_live_state_via_site(collector, "frame", frame_hash=payload_hash)
        if isinstance(payload, dict):
            return payload
    return _read_json_object(f"{collector}/{key}")


def load_nws_recent_timeline_bundle() -> dict | None:
    """Load the VPS-compacted, bounded NWS playback projection."""
    cached = _get_live_state_cache("usa_nws_alerts", "timeline_bundle")
    if isinstance(cached, dict):
        return cached
    client = _build_object_store_client()
    if client is None or msgpack is None:
        return None
    try:
        key = f"{_live_state_prefix()}/usa_nws_alerts/recent_72h.msgpack.gz"
        raw = client.get_object(Bucket=_object_store_bucket(), Key=key)["Body"].read()
        payload = msgpack.unpackb(gzip.decompress(raw), raw=False)
    except Exception:
        return None
    if not isinstance(payload, dict) or not isinstance(payload.get("intervals"), list):
        return None
    _set_live_state_cache("usa_nws_alerts", "timeline_bundle", payload)
    return payload


def load_aurora_frame_bundle() -> dict:
    """Load compact retained Aurora frames for the overlay's real-history loop."""
    cached = _get_live_state_cache("noaa_aurora", "frames")
    if isinstance(cached, dict):
        return cached
    raw = None
    client = _build_object_store_client()
    if client is not None:
        try:
            key = f"{_live_state_prefix()}/noaa_aurora/frames.json.gz"
            raw = client.get_object(Bucket=_object_store_bucket(), Key=key)["Body"].read()
        except Exception:
            raw = None
    if raw is None and str(get_runtime_config().get("runtime_mode", "local")).strip().lower() == "local":
        try:
            raw = (PRIVATE_ROOT / "live" / "state" / "noaa_aurora" / "frames.json.gz").read_bytes()
        except OSError:
            raw = None
    try:
        payload = json.loads(gzip.decompress(raw).decode("utf-8")) if raw else {}
    except (OSError, ValueError, TypeError):
        payload = {}
    result = payload if isinstance(payload, dict) else {}
    _set_live_state_cache("noaa_aurora", "frames", result)
    return result
