"""In-process pub/sub feeding the SSE live-tracking gateway.

Each tracked order has a set of asyncio queues (one per connected
customer). Status changes, rider assignment and location pings
publish a JSON-serialisable event; the SSE endpoint streams them.
Publishers run in FastAPI's threadpool (sync DB endpoints), so
delivery hops back onto the event loop thread-safely.
For multi-instance deployment this is the seam where Redis Pub/Sub
would replace the in-process bus (documented in the README).
"""
from __future__ import annotations

import asyncio
import threading
from collections import defaultdict


class EventBus:
    def __init__(self) -> None:
        self._subscribers: dict[str, set[asyncio.Queue]] = defaultdict(set)
        self._loop: asyncio.AbstractEventLoop | None = None
        self._loop_thread: int | None = None

    def set_loop(self, loop: asyncio.AbstractEventLoop) -> None:
        self._loop = loop
        self._loop_thread = threading.get_ident()

    def has_subscribers(self, order_id: str) -> bool:
        return bool(self._subscribers.get(order_id))

    def subscribe(self, order_id: str) -> asyncio.Queue:
        queue: asyncio.Queue = asyncio.Queue(maxsize=200)
        self._subscribers[order_id].add(queue)
        return queue

    def unsubscribe(self, order_id: str, queue: asyncio.Queue) -> None:
        subscribers = self._subscribers.get(order_id)
        if subscribers is not None:
            subscribers.discard(queue)
            if not subscribers:
                del self._subscribers[order_id]

    def publish(self, order_id: str, event: dict) -> None:
        if not self.has_subscribers(order_id):
            return
        if self._loop is not None and threading.get_ident() != self._loop_thread:
            try:
                self._loop.call_soon_threadsafe(self._deliver, order_id, event)
                return
            except RuntimeError:
                return  # loop closing during shutdown
        self._deliver(order_id, event)

    def _deliver(self, order_id: str, event: dict) -> None:
        for queue in list(self._subscribers.get(order_id, ())):
            try:
                queue.put_nowait(event)
            except asyncio.QueueFull:
                # Slow consumer: drop the oldest event, keep the newest
                # state — tracking cares about "where now", not history.
                try:
                    queue.get_nowait()
                    queue.put_nowait(event)
                except (asyncio.QueueEmpty, asyncio.QueueFull):
                    pass


bus = EventBus()
