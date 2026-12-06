from __future__ import annotations

import logging
import threading
import time
from dataclasses import dataclass
from pathlib import Path

from ..config import PluginConfig
from ..repeater_api import RepeaterAPI, RepeaterAPIError
from ..state import PersistentState
from ..status import Status
from ..writer import InfluxWriter

MAX_RECONNECT_BACKOFF = 60.0
HEALTHY_SESSION_SECONDS = 60.0  # a session this long resets the reconnect backoff
# An empty page is re-read after each of these waits and counts as empty only if
# it stays empty through all of them (see fetch_page).
EMPTY_PAGE_RETRY_DELAYS = (0.5, 1.0, 2.0)
EMPTY_PAGE_CONFIRMATIONS = 2


@dataclass
class StreamContext:
    config: PluginConfig
    api: RepeaterAPI
    writer: InfluxWriter
    status: Status
    state: PersistentState
    data_dir: Path
    stop: threading.Event


class StreamWorker(threading.Thread):
    """Runs ``run_once`` repeatedly with exponential backoff until stopped.

    ``run_once`` should block for as long as its connection is healthy and
    return or raise when it needs to reconnect.
    """

    stream_name = "stream"

    def __init__(self, ctx: StreamContext):
        super().__init__(name=f"stream-{self.stream_name}", daemon=True)
        self.ctx = ctx
        self.log = logging.getLogger(f"openhop_influxdb.{self.stream_name}")
        ctx.status.stream(self.stream_name)

    def run(self) -> None:
        backoff = 1.0
        while not self.ctx.stop.is_set():
            started = time.monotonic()
            try:
                healthy = self.run_once()
                if healthy:
                    backoff = 1.0
            except Exception as exc:  # each stream fails independently
                message = str(exc) or exc.__class__.__name__
                self.log.warning("%s stream error: %s", self.stream_name, message)
                self.ctx.status.error(self.stream_name, message)
            finally:
                self.ctx.status.set_connected(self.stream_name, False)
            if time.monotonic() - started >= HEALTHY_SESSION_SECONDS:
                backoff = 1.0  # it worked for a while: this is a new failure, not a streak
            if self.ctx.stop.wait(backoff):
                break
            backoff = min(MAX_RECONNECT_BACKOFF, backoff * 2)
        self.ctx.status.ok(self.stream_name, state="stopped")

    def run_once(self) -> bool:
        raise NotImplementedError

    def interrupt(self) -> None:
        """Unblock any blocking I/O so the thread can observe ``stop``."""


class PollingWorker(StreamWorker):
    interval_seconds = 60.0

    def run_once(self) -> bool:
        while not self.ctx.stop.is_set():
            count = self.poll()
            self.ctx.status.ok(self.stream_name, count)
            if self.ctx.stop.wait(self.interval_seconds):
                break
        return True

    def poll(self) -> int:
        raise NotImplementedError


def wait_for_writer(ctx: StreamContext) -> None:
    """Backpressure for bulk imports: never let them overflow the writer queue."""
    limit = ctx.writer.max_queue // 2
    while ctx.writer.queued() > limit and not ctx.stop.is_set():
        ctx.stop.wait(0.2)


def fetch_page(ctx: StreamContext, fetch, previous=None) -> list:
    """Fetch one page of stored rows, without mistaking a database error for the end.

    The Repeater answers a failed SQLite read (for example "database is locked")
    with success and no rows. So an empty page is read again after each wait in
    EMPTY_PAGE_RETRY_DELAYS (3.5 s in all), and counts as empty only if it stays
    empty through all of them, with at least EMPTY_PAGE_CONFIRMATIONS re-reads
    that count. After a full page (``previous`` fetches it
    again), a round counts only if that previous page still has rows, which shows
    the database answering. Otherwise this raises, so the caller does not move a
    cursor past rows it did not read and retries later. A failure that persists
    through every re-read still looks like "no rows": a known limitation.
    """
    rows = fetch()
    if rows:
        return rows
    confirmed = 0
    for delay in EMPTY_PAGE_RETRY_DELAYS:
        if ctx.stop.wait(delay):
            return []
        if previous is not None and not previous():
            continue  # the database is not answering: this round proves nothing
        rows = fetch()
        if rows:
            return rows
        confirmed += 1
    if confirmed >= EMPTY_PAGE_CONFIRMATIONS:
        return []  # empty through every wait: the real end
    raise RepeaterAPIError(
        "the Repeater kept returning no rows where it should have rows or answered "
        "inconsistently, as it does when its database read fails; the import will "
        "be retried later without moving its cursor"
    )


def submit_in_chunks(ctx: StreamContext, points: list) -> int:
    """Submit a large import without ever overflowing the writer queue."""
    chunk = max(1, ctx.writer.max_queue // 4)
    total = 0
    for i in range(0, len(points), chunk):
        if ctx.stop.is_set():
            break
        total += ctx.writer.submit_when_room(points[i : i + chunk], ctx.stop)
    return total


def window_start(hours: int | None, now: float) -> float | None:
    """Start of an import window: None hours means everything (0.0); 0 means no import."""
    if hours is None:
        return 0.0
    if hours <= 0:
        return None
    return now - hours * 3600
