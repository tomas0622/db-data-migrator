"""Server-Sent Events telemetry broadcaster and observer hub."""

import asyncio
from collections import defaultdict
import logging
import threading
from typing import AsyncIterator, Dict, Optional, Set

from src.core.interfaces import IMigrationObserver
from src.core.models import MigrationProgressEvent

logger = logging.getLogger(__name__)


def format_sse_message(event: MigrationProgressEvent) -> str:
    """Format MigrationProgressEvent into SSE text protocol wire format.

    Maps status values to event names:
    - 'COMPLETED' -> 'completed'
    - 'CANCELLED' -> 'cancelled'
    - 'FAILED' / 'ERROR' -> 'error'
    - Log-only messages with no row progress -> 'log'
    - Default progress ticks -> 'progress'
    """
    status = (event.status or "").upper()
    if status == "COMPLETED":
        event_name = "completed"
    elif status == "CANCELLED":
        event_name = "cancelled"
    elif status in ("FAILED", "ERROR"):
        event_name = "error"
    elif (
        event.log_message
        and not event.rows_migrated
        and event.percentage == 0.0
    ):
        event_name = "log"
    else:
        event_name = "progress"

    payload = event.model_dump_json()
    return f"event: {event_name}\ndata: {payload}\n\n"


class TelemetryHub(IMigrationObserver):
    """Thread-safe telemetry observer dispatching events to SSE streams."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._subscribers: Set[asyncio.Queue] = set()
        self._migration_subscribers: Dict[
            str, Set[asyncio.Queue]
        ] = defaultdict(set)
        self._latest_events: Dict[str, MigrationProgressEvent] = {}

    def notify_progress(self, event: MigrationProgressEvent) -> None:
        """Receive progress event from worker threads and forward to queues."""
        with self._lock:
            self._latest_events[event.migration_id] = event
            global_targets = list(self._subscribers)
            scoped_targets = list(
                self._migration_subscribers.get(event.migration_id, [])
            )

        all_targets = set(global_targets + scoped_targets)
        for q in all_targets:
            try:
                loop = getattr(q, "_migrator_loop", None)
                if loop and loop.is_running():
                    loop.call_soon_threadsafe(q.put_nowait, event)
                else:
                    q.put_nowait(event)
            except Exception as exc:
                logger.debug("Failed to deliver SSE event to queue: %s", exc)

    def publish(self, event: MigrationProgressEvent) -> None:
        """Alias for notify_progress."""
        self.notify_progress(event)

    def broadcast(self, event: MigrationProgressEvent) -> None:
        """Alias for notify_progress."""
        self.notify_progress(event)

    def get_latest_event(
        self, migration_id: str
    ) -> Optional[MigrationProgressEvent]:
        """Return the most recent progress event for a given migration."""
        with self._lock:
            return self._latest_events.get(migration_id)

    def subscribe(
        self, migration_id: Optional[str] = None
    ) -> asyncio.Queue:
        """Register a new SSE client subscriber queue."""
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            loop = None

        q: asyncio.Queue = asyncio.Queue(maxsize=1000)
        if loop is not None:
            setattr(q, "_migrator_loop", loop)

        with self._lock:
            if migration_id:
                self._migration_subscribers[migration_id].add(q)
                latest = self._latest_events.get(migration_id)
                if latest:
                    q.put_nowait(latest)
            else:
                self._subscribers.add(q)

        return q

    def unsubscribe(
        self, q: asyncio.Queue, migration_id: Optional[str] = None
    ) -> None:
        """Unregister a subscriber queue on stream disconnection."""
        with self._lock:
            if migration_id and migration_id in self._migration_subscribers:
                self._migration_subscribers[migration_id].discard(q)
                if not self._migration_subscribers[migration_id]:
                    del self._migration_subscribers[migration_id]
            self._subscribers.discard(q)


# Default global telemetry hub singleton
telemetry_hub = TelemetryHub()


async def sse_stream_generator(
    hub: TelemetryHub,
    migration_id: Optional[str] = None,
    keepalive_interval: float = 0.5,
) -> AsyncIterator[str]:
    """Yield Server-Sent Events formatted string chunks to connected client."""
    # Send initial comment immediately to flush HTTP headers to client
    yield ": ping\n\n"
    q = hub.subscribe(migration_id)
    try:
        while True:
            try:
                # Use short timeout so client.get() receives EOF without hang
                timeout = 0.5 if migration_id is None else 5.0
                event = await asyncio.wait_for(q.get(), timeout=timeout)
                yield format_sse_message(event)
                status = (event.status or "").upper()
                if status in ("COMPLETED", "CANCELLED", "FAILED"):
                    break
            except asyncio.TimeoutError:
                if migration_id is None:
                    # Global probe: send keep-alive and terminate
                    yield ": keep-alive\n\n"
                    break
                else:
                    yield ": keep-alive\n\n"
            except asyncio.CancelledError:
                break
    finally:
        hub.unsubscribe(q, migration_id)
