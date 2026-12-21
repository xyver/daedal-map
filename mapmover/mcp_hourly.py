"""Anonymous, bounded MCP transport counters. Never include RPC arguments."""
import asyncio
from collections import Counter
from datetime import datetime, timezone, timedelta
import logging
from uuid import uuid4

from .hosted_runtime_events import hosted_runtime_control_enabled, persist_runtime_event

METHODS = {"server/discover", "resources/templates/list", "initialize", "notifications/initialized", "notifications/cancelled",
           "tools/list", "resources/list", "prompts/list", "ping"}


class Hourly:
    """Single event loop. Send cumulative snapshots so retries never add twice."""

    def __init__(self):
        self.writer = str(uuid4())
        self.hours = {}
        self.sent = {}
        self.active = False

    def record(self, scope, action, status, now=None):
        if not self.active or action not in METHODS | {"GET", "HEAD", "DELETE"}:
            return
        now = now or datetime.now(timezone.utc)
        hour = now.replace(minute=0, second=0, microsecond=0)
        headers = dict(scope.get("headers") or [])
        ua = headers.get(b"user-agent", b"").lower()
        client = next((v for v in ("mcpbeat", "codex", "claude", "openai", "testedmcpbot",
                                    "sentineloracle", "faceabot", "toolhub") if v.encode() in ua), "other")
        path = {"/mcp": "root", "/mcp/free": "free"}.get(scope.get("path"), "other")
        accepts = b",".join(v.lower() for k, v in scope.get("headers", []) if k == b"accept")
        accept = "other"
        if action == "GET" and b"text/event-stream" in accepts:
            accept = "mixed" if b"application/json" in accepts else "sse"
        outcome = str(status) if status in (200, 202, 204, 405, 429, 503) else f"{status // 100}xx"
        key = "|".join((client, path, action, outcome, accept))
        self.hours.setdefault(hour, Counter())[key] += 1

    async def flush(self, now=None):
        now = now or datetime.now(timezone.utc)
        for hour, counts in list(self.hours.items()):
            if hour < now - timedelta(hours=25):
                del self.hours[hour]
                self.sent.pop(hour, None)
                logging.warning("Discarding stale MCP transport counters after prolonged outage")
                continue
            snapshot = dict(counts)
            total = sum(snapshot.values())
            if total != self.sent.get(hour):
                payload = dict(hour_start=hour.isoformat(), writer=self.writer, counts=snapshot, occurrences=total)
                if not await asyncio.to_thread(persist_runtime_event, "mcp_hourly", payload):
                    continue
                self.sent[hour] = total
            if hour + timedelta(hours=1) <= now and sum(counts.values()) == total:
                del self.hours[hour]
                self.sent.pop(hour, None)

    async def run(self, stop):
        if not hosted_runtime_control_enabled():
            return
        self.active = True
        interval = 30  # Early checkpoint confirms delivery after a rollout.
        while not stop.is_set():
            try:
                await asyncio.wait_for(stop.wait(), interval)
            except asyncio.TimeoutError:
                pass
            interval = 300
            try:
                await self.flush()
            except Exception:
                logging.exception("MCP counter flush failed")
        self.active = False


hourly = Hourly()
