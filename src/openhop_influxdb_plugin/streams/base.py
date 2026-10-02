from __future__ import annotations

import logging
import threading
from dataclasses import dataclass
from pathlib import Path

from ..config import PluginConfig
from ..repeater_api import RepeaterAPI
from ..state import PersistentState
from ..status import Status
from ..writer import InfluxWriter

MAX_RECONNECT_BACKOFF = 60.0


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
