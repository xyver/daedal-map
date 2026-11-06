"""Ops times."""

from __future__ import annotations

from datetime import datetime, timezone
from mapmover.ops.config import (
    DEFAULT_OPS_HISTORY_DISPLAY_HOURS,
    DEFAULT_OPS_HISTORY_RETENTION_HOURS,
)


def _parse_iso_datetime(value: object) -> datetime | None:
    text = str(value or "").strip()
    if not text:
        return None
    normalized = text.replace("Z", "+00:00")
    try:
        parsed = datetime.fromisoformat(normalized)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _history_observed_at(entry: dict | None) -> datetime | None:
    if not isinstance(entry, dict):
        return None
    for key in ("published_at", "last_changed_at", "fetched_at", "last_checked_at", "upstream_issued_at"):
        parsed = _parse_iso_datetime(entry.get(key))
        if parsed is not None:
            return parsed
    return None


def _ops_history_retention_hours_for_snapshot(snapshot: dict | None) -> int:
    if isinstance(snapshot, dict):
        raw = snapshot.get("ops_history_retention_hours")
        try:
            hours = int(raw)
            if hours > 0:
                return hours
        except Exception:
            pass
    return DEFAULT_OPS_HISTORY_RETENTION_HOURS


def _ops_history_display_hours_for_snapshot(snapshot: dict | None) -> int:
    if isinstance(snapshot, dict):
        raw = snapshot.get("ops_history_display_hours")
        try:
            hours = int(raw)
            if hours > 0:
                retention_hours = _ops_history_retention_hours_for_snapshot(snapshot)
                return min(hours, retention_hours)
        except Exception:
            pass
    return min(DEFAULT_OPS_HISTORY_DISPLAY_HOURS, _ops_history_retention_hours_for_snapshot(snapshot))


def _ops_timeline_display_hours_for_snapshot(snapshot: dict | None) -> int:
    """Return the short interactive cursor window without reducing retention."""
    history_hours = _ops_history_display_hours_for_snapshot(snapshot)
    if isinstance(snapshot, dict):
        try:
            hours = int(snapshot.get("ops_timeline_display_hours") or history_hours)
            if hours > 0:
                return min(hours, history_hours)
        except (TypeError, ValueError):
            pass
    return history_hours


def _format_ops_timestamp(value: object) -> str | None:
    text = str(value or "").strip()
    if not text:
        return None
    normalized = text.replace("Z", "+00:00") if text.endswith("Z") else text
    try:
        parsed = datetime.fromisoformat(normalized)
    except ValueError:
        return text
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    else:
        parsed = parsed.astimezone(timezone.utc)
    return parsed.strftime("%b %d, %Y %H:%M UTC")
