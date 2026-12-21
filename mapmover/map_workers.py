"""Bound synchronous map reads and encoding independently of MCP tool work."""
from __future__ import annotations

import asyncio
import contextvars
import threading
from concurrent.futures import ThreadPoolExecutor
from functools import wraps

from mapmover.msgpack_transport import msgpack_response
from mapmover.runtime_config import env_int
from mapmover.security import local_install_runtime


class MapWorkers:
    def __init__(self, workers, pending):
        self.pool = ThreadPoolExecutor(max_workers=workers, thread_name_prefix="map-read")
        self.slots = threading.BoundedSemaphore(workers + pending)

    async def run(self, fn, *args, **kwargs):
        if not self.slots.acquire(blocking=False):
            return msgpack_response(
                {"error": "Map requests are busy. Retry shortly.", "retry_after": 3},
                status_code=503, headers={"Retry-After": "3", "Cache-Control": "no-store"},
            )
        try:
            future = self.pool.submit(contextvars.copy_context().run, fn, *args, **kwargs)
        except BaseException:
            self.slots.release()
            raise
        # A disconnected client cannot release capacity while its read is running.
        future.add_done_callback(lambda _: self.slots.release())
        return await asyncio.wrap_future(future)


_workers = MapWorkers(env_int("MAP_READ_WORKERS", 2), env_int("MAP_READ_PENDING", 4, minimum=0))


def map_read(fn):
    """Keep the route signature and direct async callers intact."""
    @wraps(fn)
    async def wrapped(*args, **kwargs):
        if local_install_runtime():
            return await asyncio.to_thread(fn, *args, **kwargs)
        return await _workers.run(fn, *args, **kwargs)

    return wrapped
