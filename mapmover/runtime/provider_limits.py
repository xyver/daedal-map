"""Process-wide pacing for interactive grid reads, independent per provider."""
from contextlib import contextmanager
from email.utils import parsedate_to_datetime
from math import ceil
from threading import Lock
import time


class ProviderBusy(RuntimeError):
    def __init__(self, seconds):
        self.seconds = max(1, ceil(seconds))
        super().__init__("Provider request window is busy")


def retry_seconds(header):
    value = str(header or "").strip()
    if value.isascii() and value.isdigit() and len(value) <= 10:
        return max(1, int(value))
    try:
        return max(1, ceil(parsedate_to_datetime(value).timestamp() - time.time()))
    except (ValueError, TypeError, OverflowError, OSError):
        return 60


class ProviderGate:
    """One in-flight read, bounded queue wait, no automatic retries.

    Call cooldown while holding the slot so no new request slips past a 429.
    Each API process has its own gate. Coordinate externally before scaling out.
    """
    def __init__(self, interval):
        self.interval = interval
        self.lock = Lock()
        self.next_start = 0.0
        self.blocked_until = 0.0

    @contextmanager
    def slot(self):
        if not self.lock.acquire(timeout=self.interval):
            raise ProviderBusy(self.interval)
        try:
            now = time.monotonic()
            if self.blocked_until > now:
                raise ProviderBusy(self.blocked_until - now)
            if self.next_start > now:
                time.sleep(self.next_start - now)
            self.next_start = time.monotonic() + self.interval
            yield
        finally:
            self.lock.release()

    def cooldown(self, header):
        seconds = retry_seconds(header)
        self.blocked_until = max(self.blocked_until, time.monotonic() + seconds)
        return seconds
