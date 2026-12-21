"""Caller hints for scheduling only. Never use them for authorization or billing."""
from __future__ import annotations

import asyncio
import hashlib
import hmac
import os
from collections import Counter, OrderedDict, deque
from dataclasses import dataclass

from starlette.requests import Request

from .caller_identity import ANON_SESSION_COOKIE, _anon_session_secret, verify_anon_session
from .runtime_config import env_int
from .security import SlidingWindowRateLimiter, get_client_ip

DISCOVERY = frozenset({"get_tool_help", "get_catalog", "get_pack", "get_geography",
                       "list_bridges", "get_bridge"})


def _digest(namespace, value):
    secret = os.getenv("MCP_FAIRNESS_SECRET") or _anon_session_secret()
    return hmac.new(secret.encode(), f"mcp-fairness-v1:{namespace}:{value}".encode(),
                    hashlib.sha256).hexdigest()[:32]


def _hint(meta, name):
    value = meta.get("openai/" + name)
    if not isinstance(value, str) or not 1 <= len(value) <= 256 or not value.strip() or not value.isprintable():
        return None
    return _digest(name, value)


@dataclass(frozen=True)
class Call:
    user: str
    conversation: tuple[str, str] | None
    discovery: bool


def classify(scope, params):
    request = Request(scope)
    meta = params.get("_meta")
    meta = meta if isinstance(meta, dict) else {}
    subject = _hint(meta, "subject")
    session = _hint(meta, "session")
    key = request.headers.get("x-api-key", "").strip()
    cookie = verify_anon_session(request.cookies.get(ANON_SESSION_COOKIE))
    # Credentials are still verified downstream. Rotating provider hints must
    # never let one credential claim multiple places in the queue.
    if key:
        user = "key:" + _digest("credential", key)
    elif subject:
        user = "openai:" + subject
        scope["mcp_subject_bucket"] = user
    elif cookie:
        user = "cookie:" + _digest("cookie", cookie)
    else:
        user = "ip:" + _digest("ip", get_client_ip(request))
    tags = {"mcp_fairness_source": user.partition(":")[0]}
    if subject:
        tags["mcp_openai_subject_hash"] = subject
    if session:
        tags["mcp_openai_session_hash"] = session
    scope.setdefault("state", {}).setdefault("analytics_metadata", {}).update(tags)
    name = params.get("name")
    return Call(user, (user, session) if session else None, isinstance(name, str) and name in DISCOVERY)


class FairQueue:
    """Single ASGI loop. Round robin by caller, FIFO within each caller.

    Count queued and running calls against the same per-caller caps. A full
    caller queue cannot consume another caller's admission budget.
    """
    def __init__(self, controller, reject):
        self.controller = controller
        self.reject = reject
        self.per_user = env_int("MCP_USER_CONCURRENCY", 4)
        self.per_chat = env_int("MCP_CONVERSATION_CONCURRENCY", 2)
        self.per_minute = env_int("MCP_USER_PER_MINUTE", 60)
        self.max_pending = env_int("MCP_FAIR_QUEUE_SIZE", 128)
        self.wait = env_int("MCP_FAIR_WAIT_MS", 15000) / 1000
        self.rate = SlidingWindowRateLimiter()
        self.users = Counter()
        self.chats = Counter()
        self.pending = OrderedDict()
        self.waiting = 0
        self.running = Counter()
        self.lanes = {True: env_int("MCP_DISCOVERY_CONCURRENCY", 2),
                      False: max(1, controller.max_concurrency - 2)}

    def dispatch(self):
        while self.pending and self.controller.active < self.controller.max_concurrency:
            for user, queue in self.pending.items():
                call, ticket = queue[0]
                if self.running[call.discovery] < self.lanes[call.discovery]:
                    break
            else:
                return
            decision = self.controller.try_enter()
            if not decision.allowed and decision.error_code == "mcp_capacity_exceeded":
                return
            queue.popleft()
            self.waiting -= 1
            if queue:
                self.pending.move_to_end(user)
            else:
                del self.pending[user]
            if decision.allowed:
                self.running[call.discovery] += 1
            ticket.set_result(decision)

    async def acquire(self, call):
        if self.users[call.user] >= self.per_user:
            return self.reject("mcp_user_concurrency", self.per_user, 2)
        if call.conversation and self.chats[call.conversation] >= self.per_chat:
            return self.reject("mcp_conversation_concurrency", self.per_chat, 2)
        if self.waiting >= self.max_pending:
            return self.reject("mcp_queue_full", self.max_pending, 2)
        ok, retry = self.rate.check(call.user, self.per_minute, 60)
        if not ok:
            return self.reject("mcp_user_rate_limit", self.per_minute, retry)
        self.users[call.user] += 1
        if call.conversation:
            self.chats[call.conversation] += 1
        ticket = asyncio.get_running_loop().create_future()
        queue = self.pending.setdefault(call.user, deque())
        queue.append((call, ticket))
        self.waiting += 1
        self.dispatch()
        admitted = False
        try:
            if not ticket.done():
                done, _ = await asyncio.wait([ticket], timeout=self.wait)
                if not done and not ticket.done():
                    return self.reject("mcp_queue_timeout", self.max_pending, 2)
            result = ticket.result()
            admitted = result.allowed
            return result
        finally:
            if not admitted:
                if not ticket.done():
                    queue.remove((call, ticket))
                    self.waiting -= 1
                    if not queue:
                        del self.pending[call.user]
                self.release(call, running=ticket.done() and ticket.result().allowed)

    def release(self, call, *, running=True):
        if running:
            self.controller.leave()
            self.running[call.discovery] -= 1
        for counts, key in ((self.users, call.user), (self.chats, call.conversation)):
            if key:
                counts[key] -= 1
                if not counts[key]:
                    del counts[key]
        self.dispatch()
