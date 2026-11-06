"""Ops focus results."""

from __future__ import annotations

import re
from mapmover.ops.config import FEED_FOCUS_SPECS, WILDFIRE_LIVE_FEED
from mapmover.ops.display import _build_ops_payload_for_feed
from mapmover.ops.focus import (
    _build_focus_map_result,
    _build_multi_focus_chat_message,
    _build_ranked_focus_map_result,
    _feature_numeric_value,
    _find_feature_by_identifier,
    _focus_feature_name,
    _focus_feed_from_query,
    _infer_followup_feed,
    _payload_features,
    _resolve_cached_focus_target,
    _resolve_cached_history_payload,
    _select_focus_candidate,
    _select_focus_candidate_from_payload,
    _store_ops_focus_target,
)
from mapmover.ops.history import (
    _build_exact_event_explore_handoff,
    _load_exact_history_feature,
    _load_history_focus_payload,
)
from mapmover.ops.query_intent import (
    _extract_identifier_reference,
    _query_requests_deep_history,
    _query_requests_map_focus,
    _query_requests_singular_focus,
    _query_requests_superlative,
    _superlative_picks,
)
from mapmover.ops.report import _report_display_payload_by_feed


def _try_focus_result(
    *,
    query: str,
    report: dict,
    watch: dict,
    effective_feeds: list[str],
    chat_history: list | None,
    cache,
    hints: dict | None = None,
) -> dict | None:
    lower = str(query or "").strip().lower()
    if not lower:
        return None

    show_only = _query_requests_map_focus(lower) and not _query_requests_superlative(lower)
    if show_only:
        singular_focus = _query_requests_singular_focus(lower)
        cached_feed, cached_payload, cached_feature = _resolve_cached_focus_target(
            cache=cache,
            report=report,
            effective_feeds=effective_feeds,
        )
        if singular_focus and cached_feed and cached_payload and cached_feature:
            return _build_focus_map_result(
                feed=cached_feed,
                payload=cached_payload,
                feature=cached_feature,
                watch=watch,
                effective_feeds=effective_feeds,
                message=f"Showing {_focus_feature_name(cached_feed, cached_feature.get('properties') or {})}.",
            )
        history_feed, history_payload = _resolve_cached_history_payload(
            cache=cache,
            effective_feeds=effective_feeds,
        )
        history_features = (history_payload.get("geojson") or {}).get("features") if isinstance((history_payload or {}).get("geojson"), dict) else []
        if history_feed and isinstance(history_features, list) and history_features:
            payload = dict(history_payload)
            payload["fit"] = True
            return payload
        if cached_feed and cached_payload and cached_feature:
            return _build_focus_map_result(
                feed=cached_feed,
                payload=cached_payload,
                feature=cached_feature,
                watch=watch,
                effective_feeds=effective_feeds,
                message=f"Showing {_focus_feature_name(cached_feed, cached_feature.get('properties') or {})}.",
            )

    if not _query_requests_superlative(lower):
        return None

    picks = _superlative_picks(lower)
    if not picks:
        return None

    feed = _focus_feed_from_query(
        query=lower,
        chat_history=chat_history,
        effective_feeds=effective_feeds,
        cache=cache,
    )
    if not feed:
        return None

    ranked_match = re.search(r"\b(\d{1,2})\s+(?:biggest|largest)\b", lower)
    if feed == WILDFIRE_LIVE_FEED and ranked_match:
        requested_count = max(1, min(int(ranked_match.group(1)), 50))
        payload = _report_display_payload_by_feed(report).get(feed)
        spec = FEED_FOCUS_SPECS[feed]
        ranked_features = sorted(
            (
                feature for feature in _payload_features(payload)
                if _feature_numeric_value(feature, spec["metric_keys"]) is not None
            ),
            key=lambda feature: _feature_numeric_value(feature, spec["metric_keys"]) or 0,
            reverse=True,
        )[:requested_count]
        if ranked_features:
            _store_ops_focus_target(cache, feed=feed, payload=payload, feature=ranked_features[0])
            return _build_ranked_focus_map_result(
                feed=feed,
                payload=payload,
                features=ranked_features,
                watch=watch,
                effective_feeds=effective_feeds,
            )

    history_feed, history_payload = _resolve_cached_history_payload(
        cache=cache,
        effective_feeds=effective_feeds,
    )
    if history_feed == feed:
        features_by_pick: dict[str, dict] = {}
        stored_feature = None
        payload = history_payload if isinstance(history_payload, dict) else None
        for pick in picks:
            candidate_payload, feature, _score = _select_focus_candidate_from_payload(feed=feed, payload=history_payload, pick=pick)
            if candidate_payload and feature:
                payload = candidate_payload
                features_by_pick[pick] = feature
                if stored_feature is None:
                    stored_feature = feature
        if payload and stored_feature and features_by_pick:
            _store_ops_focus_target(cache, feed=feed, payload=payload, feature=stored_feature)
            focus_message = _build_multi_focus_chat_message(feed=feed, picks=picks, features_by_pick=features_by_pick, retained=True)
            if not focus_message:
                return None
            if _query_requests_map_focus(lower):
                return _build_focus_map_result(
                    feed=feed,
                    payload=payload,
                    feature=stored_feature,
                    watch=watch,
                    effective_feeds=effective_feeds,
                    message=focus_message,
                )
            return {
                "type": "chat",
                "message": focus_message,
            }

    if _query_requests_deep_history(lower, hints=hints):
        history_payload = _load_history_focus_payload(
            feed=feed,
            query=query,
            hints=hints,
            cache=cache,
        )
        features_by_pick = {}
        stored_feature = None
        payload = history_payload if isinstance(history_payload, dict) else None
        for pick in picks:
            candidate_payload, feature, _score = _select_focus_candidate_from_payload(feed=feed, payload=history_payload, pick=pick)
            if candidate_payload and feature:
                payload = candidate_payload
                features_by_pick[pick] = feature
                if stored_feature is None:
                    stored_feature = feature
        if payload and stored_feature and features_by_pick:
            _store_ops_focus_target(cache, feed=feed, payload=payload, feature=stored_feature)
            focus_message = _build_multi_focus_chat_message(feed=feed, picks=picks, features_by_pick=features_by_pick, retained=True)
            if not focus_message:
                return None
            if _query_requests_map_focus(lower):
                return _build_focus_map_result(
                    feed=feed,
                    payload=payload,
                    feature=stored_feature,
                    watch=watch,
                    effective_feeds=effective_feeds,
                    message=focus_message,
                )
            return {
                "type": "chat",
                "message": focus_message,
            }

    payload = None
    stored_feature = None
    features_by_pick = {}
    for pick in picks:
        candidate_payload, feature, _score = _select_focus_candidate(feed=feed, report=report, pick=pick)
        if candidate_payload and feature:
            payload = candidate_payload
            features_by_pick[pick] = feature
            if stored_feature is None:
                stored_feature = feature
    if not payload or not stored_feature or not features_by_pick:
        return None

    _store_ops_focus_target(cache, feed=feed, payload=payload, feature=stored_feature)
    focus_message = _build_multi_focus_chat_message(feed=feed, picks=picks, features_by_pick=features_by_pick, retained=False)
    if not focus_message:
        return None

    if _query_requests_map_focus(lower):
        return _build_focus_map_result(
            feed=feed,
            payload=payload,
            feature=stored_feature,
            watch=watch,
            effective_feeds=effective_feeds,
            message=focus_message,
        )

    return {
        "type": "chat",
        "message": focus_message,
    }


def _try_exact_event_result(
    *,
    query: str,
    report: dict,
    watch: dict,
    effective_feeds: list[str],
    chat_history: list | None,
    cache,
) -> dict | None:
    identifier_key, identifier_value = _extract_identifier_reference(query)
    if not identifier_value:
        return None
    feed = _infer_followup_feed(
        query=query,
        chat_history=chat_history,
        effective_feeds=effective_feeds,
        cache=cache,
        report=report,
    )
    if not feed:
        return None

    payload = _report_display_payload_by_feed(report).get(feed) or _build_ops_payload_for_feed(feed)
    matched_payload, matched_feature = _find_feature_by_identifier(
        feed=feed,
        payload=payload,
        identifier_key=identifier_key,
        identifier_value=identifier_value,
    )
    if matched_payload and matched_feature:
        _store_ops_focus_target(cache, feed=feed, payload=matched_payload, feature=matched_feature)
        return _build_focus_map_result(
            feed=feed,
            payload=matched_payload,
            feature=matched_feature,
            watch=watch,
            effective_feeds=effective_feeds,
            message=f"Showing {_focus_feature_name(feed, matched_feature.get('properties') or {})}.",
        )

    history_feed, history_payload = _resolve_cached_history_payload(cache=cache, effective_feeds=effective_feeds)
    if history_feed == feed:
        matched_payload, matched_feature = _find_feature_by_identifier(
            feed=feed,
            payload=history_payload,
            identifier_key=identifier_key,
            identifier_value=identifier_value,
        )
        if matched_payload and matched_feature:
            _store_ops_focus_target(cache, feed=feed, payload=matched_payload, feature=matched_feature)
            return _build_focus_map_result(
                feed=feed,
                payload=matched_payload,
                feature=matched_feature,
                watch=watch,
                effective_feeds=effective_feeds,
                message=f"Showing {_focus_feature_name(feed, matched_feature.get('properties') or {})}.",
            )

    matched_payload, matched_feature = _load_exact_history_feature(
        feed=feed,
        identifier_key=identifier_key,
        identifier_value=identifier_value,
        cache=cache,
    )
    if matched_payload and matched_feature:
        _store_ops_focus_target(cache, feed=feed, payload=matched_payload, feature=matched_feature)
        return _build_focus_map_result(
            feed=feed,
            payload=matched_payload,
            feature=matched_feature,
            watch=watch,
            effective_feeds=effective_feeds,
            message=f"Showing {_focus_feature_name(feed, matched_feature.get('properties') or {})}.",
        )
    return {
        "type": "chat",
        "message": _build_exact_event_explore_handoff(feed, identifier_value),
    }
