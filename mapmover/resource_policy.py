"""Resource ceilings for hosted requests versus user-owned data on disk.

Only the server selects the policy. Never derive it from query parameters,
Host, or forwarded headers. Provider budgets and access checks stay separate.
"""
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass


@dataclass(frozen=True)
class ResourcePolicy:
    hosted: bool

    def display_limit(self, requested, default, maximum):
        try:
            value = int(requested or 0)
        except (ValueError, TypeError):
            value = 0
        if self.hosted:
            return min(value if value > 0 else default, maximum)
        return value if value > 0 else None

    def ceiling(self, hosted_max):
        return hosted_max if self.hosted else None


HOSTED = ResourcePolicy(hosted=True)
INSTALLED = ResourcePolicy(hosted=False)
_active = ContextVar("resource_policy", default=HOSTED)


def current_policy():
    return _active.get()


@contextmanager
def request_resources(*, local: bool):
    token = _active.set(INSTALLED if local else HOSTED)
    try:
        yield
    finally:
        _active.reset(token)
