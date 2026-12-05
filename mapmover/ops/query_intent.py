"""Ops query intent."""

from __future__ import annotations

import re
from datetime import datetime, timedelta, timezone
from mapmover.foundation_helpers import REFERENCE_DIR, load_reference_dict
from mapmover.preprocessor_locations import detect_location_candidates
from mapmover.runtime.event_catalog_search import _classify_exact_event_identifier
from mapmover.runtime.preprocess_user_intents import normalize_query_for_location_matching
from mapmover.ops.config import (
    AREA_IMPACT_PATTERNS,
    COUNT_QUERY_PATTERNS,
    DEEP_HISTORY_PATTERNS,
    FEED_ALIASES,
    FEED_HISTORY_METRIC_ALIASES,
    MAP_FOCUS_PATTERNS,
    SINGULAR_FOCUS_PATTERNS,
    SUPERLATIVE_PATTERNS,
)


def _query_requests_broad_recent_changes(query: str) -> bool:
    text = str(query or "").strip().lower()
    if not text:
        return False
    if "what changed" in text or "what's changed" in text or "whats changed" in text:
        return True
    if "changed recently" in text or "recent changes" in text:
        return True
    if "recently changed" in text:
        return True
    return False


def _query_requests_deep_history(query: str, hints: dict | None = None) -> bool:
    text = str(query or "").strip().lower()
    if not text:
        return False
    if any(re.search(pattern, text) for pattern in DEEP_HISTORY_PATTERNS):
        return True
    time_hints = (hints or {}).get("time") if isinstance(hints, dict) else {}
    if isinstance(time_hints, dict) and any(time_hints.get(key) for key in ("specific_year", "start_year", "end_year")):
        return True
    return False


def _extract_history_window(query: str, hints: dict | None = None) -> tuple[datetime | None, str | None]:
    text = str(query or "").strip().lower()
    if not text:
        return None, None
    now = datetime.now(timezone.utc)

    hours_match = re.search(r"\b(?:last|past)\s+(\d{1,3})\s+hours?\b", text)
    if hours_match:
        hours = max(1, int(hours_match.group(1)))
        return now.replace(microsecond=0) - timedelta(hours=hours), f"the last {hours} hour{'s' if hours != 1 else ''}"

    days_match = re.search(r"\b(?:last|past)\s+(\d{1,3})\s+days?\b", text)
    if days_match:
        days = max(1, int(days_match.group(1)))
        return now.replace(microsecond=0) - timedelta(days=days), f"the last {days} day{'s' if days != 1 else ''}"

    if re.search(r"\btoday\b", text):
        cutoff = now.replace(hour=0, minute=0, second=0, microsecond=0)
        return cutoff, "today"

    if re.search(r"\byesterday\b", text):
        cutoff = now.replace(hour=0, minute=0, second=0, microsecond=0) - timedelta(days=1)
        return cutoff, "yesterday and today"

    time_hints = (hints or {}).get("time") if isinstance(hints, dict) else {}
    start_year = time_hints.get("start_year") if isinstance(time_hints, dict) else None
    end_year = time_hints.get("end_year") if isinstance(time_hints, dict) else None
    if isinstance(start_year, int):
        start_dt = datetime(start_year, 1, 1, tzinfo=timezone.utc)
        label = f"since {start_year}"
        if isinstance(end_year, int) and end_year >= start_year:
            start_dt = datetime(start_year, 1, 1, tzinfo=timezone.utc)
            label = f"{start_year}-{end_year}"
        return start_dt, label

    return None, None


def _requested_history_window_hours(query: str, hints: dict | None = None) -> int | None:
    text = str(query or "").strip().lower()
    if not text:
        return None

    hours_match = re.search(r"\b(?:last|past)\s+(\d{1,3})\s+hours?\b", text)
    if hours_match:
        return max(1, int(hours_match.group(1)))

    days_match = re.search(r"\b(?:last|past)\s+(\d{1,3})\s+days?\b", text)
    if days_match:
        return max(1, int(days_match.group(1))) * 24

    if re.search(r"\btoday\b", text):
        return 24

    if re.search(r"\byesterday\b", text):
        return 48

    time_hints = (hints or {}).get("time") if isinstance(hints, dict) else {}
    start_year = time_hints.get("start_year") if isinstance(time_hints, dict) else None
    if isinstance(start_year, int):
        now = datetime.now(timezone.utc)
        start_dt = datetime(start_year, 1, 1, tzinfo=timezone.utc)
        return max(1, int((now - start_dt).total_seconds() // 3600))

    return None


def _mentioned_feeds(query: str, effective_feeds: list[str]) -> list[str]:
    text = str(query or "").strip().lower()
    matched: list[str] = []
    for feed in effective_feeds:
        aliases = FEED_ALIASES.get(feed, ()) + (feed.replace("_", " "), feed)
        for alias in aliases:
            alias_text = str(alias or "").strip().lower()
            if alias_text and alias_text in text:
                matched.append(feed)
                break
    return matched


def _query_requests_map_focus(query: str) -> bool:
    text = str(query or "").strip().lower()
    if not text:
        return False
    return any(re.search(pattern, text) for pattern in MAP_FOCUS_PATTERNS)


def _query_requests_singular_focus(query: str) -> bool:
    text = str(query or "").strip().lower()
    if not text:
        return False
    return any(re.search(pattern, text) for pattern in SINGULAR_FOCUS_PATTERNS)


def _query_requests_superlative(query: str) -> bool:
    text = str(query or "").strip().lower()
    if not text:
        return False
    return any(re.search(pattern, text) for pattern in SUPERLATIVE_PATTERNS)


def _superlative_picks(query: str) -> list[str]:
    text = str(query or "").strip().lower()
    if not text:
        return []
    picks: list[str] = []
    if any(token in text for token in ("biggest", "largest", "strongest", "worst", "highest", "most severe")):
        picks.append("max")
    if any(token in text for token in ("smallest", "lowest", "least severe")):
        picks.append("min")
    return picks


def _extract_identifier_reference(query: str) -> tuple[str | None, str | None]:
    text = str(query or "").strip()
    if not text:
        return None, None
    lowered = text.lower()
    patterns = (
        (r"\bevent[_\s]?id\s*[:=]?\s*([A-Za-z0-9._:-]+)", "event_id"),
        (r"\bstorm[_\s]?id\s*[:=]?\s*([A-Za-z0-9._:-]+)", "storm_id"),
        (r"\bincident[_\s]?id\s*[:=]?\s*([A-Za-z0-9._:-]+)", "incident_id"),
    )
    for pattern, key in patterns:
        match = re.search(pattern, lowered, flags=re.IGNORECASE)
        if match:
            value = str(match.group(1) or "").strip()
            if value:
                return key, value

    token_candidates = re.findall(r"[A-Za-z0-9._:-]{4,}", text)
    for candidate in token_candidates:
        hinted_packs, strict = _classify_exact_event_identifier(candidate)
        if strict and hinted_packs:
            return "event_id", str(candidate).strip()
    return None, None


def _extract_query_point(query: str) -> tuple[float, float] | None:
    text = str(query or "").strip()
    if not text:
        return None
    match = re.search(
        r"(-?\d{1,3}(?:\.\d+)?)\s*,\s*(-?\d{1,3}(?:\.\d+)?)",
        text,
    )
    if not match:
        return None
    try:
        first = float(match.group(1))
        second = float(match.group(2))
    except (TypeError, ValueError):
        return None
    if abs(first) <= 90 and abs(second) <= 180:
        return second, first
    if abs(first) <= 180 and abs(second) <= 90:
        return first, second
    return None


def _location_candidate_from_query(query: str) -> dict | None:
    detected = detect_location_candidates(
        query,
        normalize_query_for_location_matching=normalize_query_for_location_matching,
        reference_dir=REFERENCE_DIR,
        load_reference_file=load_reference_dict,
    )
    candidate = detected.get("best") if isinstance(detected, dict) else None
    return candidate if isinstance(candidate, dict) else None


def _query_requests_area_impact(query: str) -> bool:
    text = str(query or "").strip().lower()
    if not text:
        return False
    if _extract_query_point(text) is not None:
        return True
    return any(re.search(pattern, text) for pattern in AREA_IMPACT_PATTERNS)


def _superlative_word(pick: str) -> str:
    return "smallest" if pick == "min" else "largest"


def _is_count_query(query: str) -> bool:
    text = str(query or "").strip().lower()
    if not text:
        return False
    return any(re.search(pattern, text) for pattern in COUNT_QUERY_PATTERNS)


def _query_explicitly_requests_current_snapshot(query: str) -> bool:
    text = str(query or "").strip().lower()
    if not text:
        return False
    current_patterns = (
        r"\bcurrent\b",
        r"\bright now\b",
        r"\bactive now\b",
        r"\bcurrently\b",
        r"\bcurrent watch\b",
        r"\bcurrent snapshot\b",
        r"\bnow\b",
    )
    return any(re.search(pattern, text) for pattern in current_patterns)


def _extract_history_metric_filter(query: str, feed: str) -> tuple[tuple[str, ...], str, float, str] | None:
    spec = FEED_HISTORY_METRIC_ALIASES.get(feed)
    if not spec:
        return None
    text = str(query or "").strip().lower()
    if not text:
        return None
    alias_pattern = "|".join(re.escape(alias) for alias in spec["aliases"])
    patterns = (
        (rf"\b(?:over|above|greater than|more than)\s+(?:{alias_pattern})\s+(\d+(?:\.\d+)?)\b", ">"),
        (rf"\b(?:under|below|less than)\s+(?:{alias_pattern})\s+(\d+(?:\.\d+)?)\b", "<"),
        (rf"\b(?:{alias_pattern})\s+(?:over|above|greater than|more than)\s+(\d+(?:\.\d+)?)\b", ">"),
        (rf"\b(?:{alias_pattern})\s+(?:under|below|less than)\s+(\d+(?:\.\d+)?)\b", "<"),
        (rf"\b(?:{alias_pattern})\s+(?:at least|>=)\s*(\d+(?:\.\d+)?)\b", ">="),
        (rf"\b(?:{alias_pattern})\s+(?:at most|<=)\s*(\d+(?:\.\d+)?)\b", "<="),
        (rf"\b(?:{alias_pattern})\s+(\d+(?:\.\d+)?)\+?\b", ">="),
    )
    for pattern, operator in patterns:
        match = re.search(pattern, text)
        if not match:
            continue
        try:
            threshold = float(match.group(1))
        except (TypeError, ValueError):
            continue
        return spec["metric_keys"], operator, threshold, str(spec["label"])
    return None


def _wildfire_area_request(query: str, *, wildfire_context: bool = False) -> tuple[str, float, str] | None:
    """Parse a current-fire size request into the shared km² display unit."""
    text = str(query or "").strip().lower()
    if not text or (not wildfire_context and not any(token in text for token in ("fire", "wildfire"))):
        return None
    operator = ">="
    if re.search(r"\b(?:under|below|less than)\b", text):
        operator = "<"
    elif re.search(r"\b(?:and|or)\s+above\b|\bat\s+least\b", text):
        operator = ">="
    elif re.search(r"\b(?:over|above|greater than|more than)\b", text):
        operator = ">"
    # In this wildfire-only parser, a bare `km` means square kilometres.
    # Accept common operational shorthand and normalize every input unit before
    # applying the one shared area_km2 filter.
    match = re.search(
        r"\b(?P<value>\d+(?:\.\d+)?)\s*"
        r"(?P<unit>acres?|hectares?|ha|km2|square\s*(?:kilometers?|kilometres?)|sq\.?\s*km|km)\b",
        text,
    )
    if match:
        unit = re.sub(r"\s+", "", match.group("unit").lower())
        value = float(match.group("value"))
        if unit in {"acre", "acres"}:
            value_km2 = value * 0.00404686
        elif unit in {"ha", "hectare", "hectares"}:
            value_km2 = value * 0.01
        else:
            value_km2 = value
        return operator, value_km2, f"{value_km2:.2f} km\u00b2"
    match = re.search(r"\b(\d+(?:\.\d+)?)\s*(?:acres?|acre)\b", text)
    if match:
        value_km2 = float(match.group(1)) * 0.00404686
        return operator, value_km2, f"{value_km2:.2f} km²"
    match = re.search(r"\b(\d+(?:\.\d+)?)\s*(?:km²|km2|square\s*kilometers?)\b", text)
    if match:
        value_km2 = float(match.group(1))
        return operator, value_km2, f"{value_km2:.2f} km²"
    if re.search(r"\b(?:show|list)\s+all\s+(?:wild)?fires?\b", text):
        return ">=", 0.0, "all sizes"
    return None


def _wildfire_country_request(query: str, *, wildfire_context: bool = False) -> str | None:
    """Return an ISO3 scope for explicit USA/Canada wildfire commands."""
    text = str(query or "").strip().lower()
    if not text or not wildfire_context:
        return None
    mentions_usa = bool(re.search(r"\b(?:usa|u\.?s\.?a\.?|united states|america)\b", text))
    mentions_canada = bool(re.search(r"\bcanada\b", text))
    excluding = bool(re.search(r"\b(?:hide|exclude|without|except|remove)\b", text))
    if mentions_canada and excluding and not mentions_usa:
        return "USA"
    if mentions_usa and excluding and not mentions_canada:
        return "CAN"
    if mentions_usa and not mentions_canada:
        return "USA"
    if mentions_canada and not mentions_usa:
        return "CAN"
    return None


def _query_requests_nws_severity_increase(query: str) -> bool:
    text = str(query or "").strip().lower()
    if not text:
        return False
    if not re.search(r"\b(severity|severe|warning|warnings|alert|alerts)\b", text):
        return False
    increase_terms = (
        r"\bincreased?\b",
        r"\bescalat",
        r"\bworsen",
        r"\bmore severe\b",
        r"\bhigher severity\b",
        r"\bupgraded?\b",
    )
    return any(re.search(pattern, text) for pattern in increase_terms)
