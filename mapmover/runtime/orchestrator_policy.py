"""Shared orchestrator policy objects and helpers."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class HeartbeatPolicy:
    stage: str
    messages: tuple[str, ...]


@dataclass(frozen=True)
class OpsRefreshRetryPolicy:
    max_refresh_attempts: int
    backoff_seconds: tuple[int, ...]
    degrade_to_cached: bool = True


@dataclass(frozen=True)
class ExploreComplexityPolicy:
    max_distinct_sources: int
    handoff_message: str


EXPLORE_HEARTBEAT_POLICY = HeartbeatPolicy(
    stage="thinking",
    messages=(
        "Still working through your request...",
        "Cross-checking the catalog...",
        "Putting your order together...",
    ),
)


OPS_HEARTBEAT_POLICY = HeartbeatPolicy(
    stage="thinking",
    messages=(
        "Reviewing the watch scope...",
        "Checking live operational context...",
        "Building the status picture...",
    ),
)


DEFAULT_OPS_RETRY_POLICY = OpsRefreshRetryPolicy(
    max_refresh_attempts=2,
    backoff_seconds=(3, 10),
    degrade_to_cached=True,
)


DEFAULT_EXPLORE_COMPLEXITY_POLICY = ExploreComplexityPolicy(
    max_distinct_sources=2,
    handoff_message=(
        "Try simplifying the question so Explore can stay focused on one source or a "
        "straightforward two-source overlay."
    ),
)


def build_heartbeat_event(*, idle_count: int, policy: HeartbeatPolicy, progress_event_cls):
    message = policy.messages[idle_count % len(policy.messages)]
    return progress_event_cls(stage=policy.stage, message=message, extra={"heartbeat": True})
