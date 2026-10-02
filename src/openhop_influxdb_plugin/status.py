from __future__ import annotations

import json
import os
import threading
import time
from pathlib import Path
from typing import Any


class StreamStatus:
    def __init__(self, name: str):
        self.name = name
        self.state = "starting"
        self.connected = False
        self.items = 0
        self.errors = 0
        self.last_ok: float | None = None
        self.last_error: str | None = None
        self.last_error_at: float | None = None

    def as_dict(self) -> dict[str, Any]:
        return dict(vars(self))


class Status:
    """Thread-safe status shared by streams and the writer; mirrored to runtime.json."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.started_at = time.time()
        self.message = "starting"
        self.repeater_tag = ""
        self.streams: dict[str, StreamStatus] = {}

    def stream(self, name: str) -> StreamStatus:
        with self._lock:
            if name not in self.streams:
                self.streams[name] = StreamStatus(name)
            return self.streams[name]

    def ok(self, name: str, items: int = 0, *, state: str = "running") -> None:
        with self._lock:
            s = self.streams.setdefault(name, StreamStatus(name))
            s.state = state
            s.items += items
            s.last_ok = time.time()

    def error(self, name: str, message: str, *, state: str = "retrying") -> None:
        with self._lock:
            s = self.streams.setdefault(name, StreamStatus(name))
            s.state = state
            s.errors += 1
            s.last_error = message[:500]
            s.last_error_at = time.time()

    def set_connected(self, name: str, connected: bool) -> None:
        with self._lock:
            self.streams.setdefault(name, StreamStatus(name)).connected = connected

    def snapshot(self, extra: dict[str, Any] | None = None) -> dict[str, Any]:
        with self._lock:
            data = {
                "updated_at": time.time(),
                "started_at": self.started_at,
                "message": self.message,
                "repeater_tag": self.repeater_tag,
                "streams": {name: s.as_dict() for name, s in self.streams.items()},
            }
        if extra:
            data.update(extra)
        return data


def write_runtime_json(data_dir: Path, payload: dict[str, Any]) -> None:
    """Atomically write runtime.json, exposed via GET /api/plugins/runtime."""
    path = data_dir / "runtime.json"
    tmp = data_dir / "runtime.json.tmp"
    tmp.write_text(json.dumps(payload, indent=2, default=str), encoding="utf-8")
    os.replace(tmp, path)
