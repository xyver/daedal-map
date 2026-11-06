"""Ops timeline."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from mapmover.ops_feed_registry import ops_feed_record
from mapmover.ops.config import (
    DEFAULT_OPS_HISTORY_DISPLAY_HOURS,
    DEFAULT_OPS_HISTORY_RETENTION_HOURS,
)
from mapmover.ops.display import _build_snapshot_display_payload
from mapmover.ops.feeds import _is_hurricane_live_feed
from mapmover.ops.hurricane import _build_hurricane_replay_payload, _hurricane_replay_cursor_times
from mapmover.ops.live_state import load_current_state_history, load_current_state_snapshot
from mapmover.ops.times import _ops_timeline_display_hours_for_snapshot, _parse_iso_datetime


def _ops_timeline_entry_time(entry: dict) -> datetime | None:
    """Return the authoritative capture time for one retained Ops frame."""
    if not isinstance(entry, dict):
        return None
    for key in ("published_at", "fetched_at", "last_checked_at"):
        parsed = _parse_iso_datetime(entry.get(key))
        if parsed is not None:
            return parsed
    return None


def _ops_timeline_entries(feed: str, snapshot: dict | None, history_entries: list[dict]) -> list[dict]:
    """Return unique changed snapshots, ordered for a short Ops scrubber."""
    by_identity: dict[tuple[str, str], dict] = {}
    for entry in [*(history_entries or []), snapshot]:
        if not isinstance(entry, dict):
            continue
        observed_at = _ops_timeline_entry_time(entry)
        if observed_at is None:
            continue
        identity = (observed_at.isoformat(), str(entry.get("payload_hash") or ""))
        by_identity[identity] = entry
    return sorted(by_identity.values(), key=lambda entry: _ops_timeline_entry_time(entry) or datetime.min.replace(tzinfo=timezone.utc))


def ops_timeline_preload_history_contract(feed: str) -> dict | None:
    """Return the canonical feed-owned retained-history preload declaration."""
    record = ops_feed_record(feed)
    contract = record.get("timeline") if isinstance(record, dict) else None
    if isinstance(contract, dict):
        return dict(contract)
    return None


def build_ops_timeline_payload(*, effective_feeds: list[str], history_hours: int = DEFAULT_OPS_HISTORY_RETENTION_HOURS) -> dict:
    """Build one retained-history payload for the shared Ops scrubber.

    This deliberately returns the already-retained frames together.  Once the
    local browser receives this payload, dragging the cursor is a client-side
    render change, not a sequence of network requests.
    """
    now = datetime.now(timezone.utc).replace(microsecond=0)
    snapshots = {
        feed: load_current_state_snapshot(feed)
        for feed in effective_feeds
    }
    # Retained source history can be longer (NWS and hurricane child archives
    # deliberately are), but the shared Ops replay is a bounded 72-hour
    # operational cursor. Keep the transport bounded server-side as well as
    # in the browser.
    # ``max(base, *values)`` turns into ``max(base)`` when this request only
    # has external providers (Aurora/raster) and therefore no collector feed.
    # In that one-argument form Python expects an iterable. Build one explicit
    # collection so a timeline with only external frames remains valid.
    requested_hours = min(DEFAULT_OPS_HISTORY_DISPLAY_HOURS, max([
        max(1, int(history_hours)),
        *(_ops_timeline_display_hours_for_snapshot(snapshot) for snapshot in snapshots.values()),
    ]))
    range_start = now - timedelta(hours=requested_hours)
    feeds: dict[str, list[dict]] = {}
    hurricane_replay: dict[str, dict] = {}
    for feed in effective_feeds:
        snapshot = snapshots.get(feed)
        # NWS has a compact Railway-backed timeline index which the route layer
        # installs below. Avoid downloading its much longer retained archive
        # merely to construct entries that will immediately be replaced.
        history_entries = [] if feed == "usa_nws_alerts" else load_current_state_history(feed)
        entries = _ops_timeline_entries(feed, snapshot, history_entries)
        frames: list[dict] = []
        if _is_hurricane_live_feed(feed):
            in_window = [
                item for item in entries
                if (_ops_timeline_entry_time(item) or datetime.min.replace(tzinfo=timezone.utc)) >= range_start
            ]
            replay_payload = _build_hurricane_replay_payload(
                snapshot,
                in_window,
                as_of=now,
                history_hours=requested_hours,
            )
            if replay_payload is not None:
                hurricane_replay[feed] = replay_payload
                cursor_times = _hurricane_replay_cursor_times(
                    replay_payload,
                    range_start=range_start,
                    now=now,
                )
                frames = [
                    {
                        "start_at": cursor_time.isoformat(),
                        "end_at": cursor_times[index + 1].isoformat() if index + 1 < len(cursor_times) else None,
                        "payload_hash": snapshot.get("payload_hash") if isinstance(snapshot, dict) else None,
                        "timeline_provider": "hurricane_replay",
                    }
                    for index, cursor_time in enumerate(cursor_times)
                ]
                if frames:
                    feeds[feed] = frames
                continue
        for index, entry in enumerate(entries):
            start = _ops_timeline_entry_time(entry)
            if start is None:
                continue
            next_start = _ops_timeline_entry_time(entries[index + 1]) if index + 1 < len(entries) else None
            # A current state remains authoritative until a newer retained
            # state replaces it. Do not expire the latest event frame merely
            # because a collector is late relative to its expected cadence:
            # that made a live hurricane count coexist with an empty map.
            end = next_start
            if end is not None and end < range_start:
                continue
            display_snapshot = entry
            if _is_hurricane_live_feed(feed):
                continue
            display_payload = _build_snapshot_display_payload(feed, display_snapshot, as_of=start)
            if display_payload is None:
                continue
            display_payload["ops_default_view"] = "snapshot"
            frames.append({
                "start_at": start.isoformat(),
                "end_at": end.isoformat() if end is not None else None,
                "payload_hash": entry.get("payload_hash"),
                "display_payload": display_payload,
            })
        if frames:
            feeds[feed] = frames
    forecast_end_candidates = [
        parsed
        for frames in feeds.values()
        for frame in frames
        if isinstance(frame, dict)
        and isinstance(frame.get("display_payload"), dict)
        and (parsed := _parse_iso_datetime(frame["display_payload"].get("forecast_end_at"))) is not None
    ]
    forecast_end_candidates.extend(
        parsed
        for replay in hurricane_replay.values()
        for storm in (replay.get("storms") or [])
        if isinstance(storm, dict)
        for point in (storm.get("forecast_points") or [])
        if isinstance(point, dict)
        and (parsed := (
            _parse_iso_datetime(point.get("valid_at"))
            or _parse_iso_datetime(point.get("timestamp"))
            or _parse_iso_datetime(point.get("time"))
            or _parse_iso_datetime(point.get("issued_at"))
        )) is not None
    )
    forecast_end = max(forecast_end_candidates, default=None)
    payload = {
        "range_start": range_start.isoformat(),
        "range_end": now.isoformat(),
        "history_hours": requested_hours,
        # Forecast is a separate source-timed extension of the shared cursor.
        # Its display remains bounded by the advisory's own valid points.
        "forecast_end": forecast_end.isoformat() if forecast_end is not None else None,
        "cursor_step_seconds": 300,
        "feeds": feeds,
        # Transport this declarative switch with the frame index.  The client
        # only maps known providers to known endpoints; this is a per-feed
        # policy, never arbitrary client-directed fetching.
        "preload_history": {
            feed: contract
            for feed in feeds
            if not _is_hurricane_live_feed(feed)
            if (contract := ops_timeline_preload_history_contract(feed)) is not None
        },
    }
    if hurricane_replay:
        payload["hurricane_replay"] = hurricane_replay
    return payload
