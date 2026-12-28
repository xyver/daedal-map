"""Retry wording for hosted MCP responses. All timings come from the rejecting limiter."""

from math import ceil


FAILURE_ADVICE = "The service failed to return a result. Stop here and report the request ID if available."


def wait_message(seconds: int) -> str:
    return f"Wait {seconds} second{'s' if seconds != 1 else ''} before retrying."


def retry_advice(seconds: int | None = None, *, busy: bool = False) -> str:
    """Give clients a bounded recovery step without scheduling any work."""
    wait = wait_message(seconds) if seconds else "Pause before retrying."
    if busy:
        wait = "Let active requests finish. " + wait
    return f"{wait} Retry one request at a time. If blocked again, stop and try later."


def rate_limit_fields(limit: int, window_seconds: int, retry_after: int, *, tool: str = "") -> dict:
    """Suggest steady pacing without promising that shared capacity will be available."""
    interval = max(1, ceil(window_seconds / limit))
    subject = f"{tool} rate limit reached." if tool else "MCP request limit reached."
    unit = "call" if limit == 1 else "calls"
    window = "second" if window_seconds == 1 else f"{window_seconds} seconds"
    pace = "second" if interval == 1 else f"{interval} seconds"
    return {
        "message": (f"{subject} The limit is {limit} {unit} per {window}. "
                    f"{wait_message(retry_after)} Send one request at a time, about one call every {pace}. "
                    "If limited again, stop and try later."),
        "limit_scope": "caller_tool" if tool else "request_window",
        "limit": limit,
        "window_seconds": window_seconds,
        "retry_after": retry_after,
        "suggested_interval_seconds": interval,
    }
