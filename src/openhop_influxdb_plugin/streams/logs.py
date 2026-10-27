from __future__ import annotations

import json
from collections.abc import Iterator
from datetime import datetime
from typing import Any

from ..config import LOG_LEVELS
from ..lineprotocol import Point, now_ns
from .base import StreamContext, StreamWorker

SSE_READ_TIMEOUT = 45.0  # the Repeater sends a keepalive event every 15 s


def iter_sse(lines: Iterator[str]) -> Iterator[tuple[str, str | None, str]]:
    """Yield (event, id, data) tuples from a text/event-stream line iterator."""
    event, event_id, data = "message", None, []
    for raw in lines:
        line = raw.rstrip("\r")
        if not line:
            if data:
                yield event, event_id, "\n".join(data)
            event, event_id, data = "message", None, []
            continue
        if line.startswith(":"):
            continue
        name, _, value = line.partition(":")
        value = value[1:] if value.startswith(" ") else value
        if name == "event":
            event = value
        elif name == "id":
            event_id = value
        elif name == "data":
            data.append(value)


def log_time_ns(entry: dict[str, Any]) -> int:
    """Timestamp in ns; the entry id fills sub-microsecond digits to keep lines unique."""
    raw = entry.get("timestamp")
    base = None
    if isinstance(raw, (int, float)):
        base = int(round(float(raw) * 1_000_000)) * 1000
    elif isinstance(raw, str):
        try:
            parsed = datetime.fromisoformat(raw)
            if parsed.tzinfo is None:
                parsed = parsed.astimezone()  # Repeater logs naive local time
            base = int(round(parsed.timestamp() * 1_000_000)) * 1000
        except ValueError:
            base = None
    if base is None:
        base = now_ns() // 1000 * 1000
    entry_id = entry.get("id")
    if isinstance(entry_id, int):
        base += entry_id % 1000
    return base


def log_to_point(entry: dict[str, Any], min_levelno: int) -> Point | None:
    level = str(entry.get("level") or "INFO").upper()
    if LOG_LEVELS.get(level, 20) < min_levelno:
        return None
    message = entry.get("message")
    if not isinstance(message, str) or not message:
        return None
    fields: dict[str, Any] = {"message": message}
    if isinstance(entry.get("id"), int):
        fields["log_id"] = float(entry["id"])
    return Point(
        measurement="openhop_log",
        tags={"level": level, "logger": str(entry.get("logger") or "")[:64]},
        fields=fields,
        time_ns=log_time_ns(entry),
    )


class LogStream(StreamWorker):
    """Repeater log lines from the /api/logs_stream SSE feed."""

    stream_name = "logs"

    def __init__(self, ctx: StreamContext):
        super().__init__(ctx)
        self.cursor: int | None = None
        self._response = None

    def interrupt(self) -> None:
        response = self._response
        if response is not None:
            try:
                response.close()
            except Exception:
                pass

    def run_once(self) -> bool:
        headers = {}
        if self.cursor is not None:
            headers["Last-Event-ID"] = str(self.cursor)
        response = self.ctx.api.stream(
            "/api/logs_stream", headers=headers, read_timeout=SSE_READ_TIMEOUT
        )
        self._response = response
        received = 0
        try:
            self.ctx.status.set_connected(self.stream_name, True)
            lines = response.iter_lines(decode_unicode=True)
            for event, _event_id, data in iter_sse(lines):
                if self.ctx.stop.is_set():
                    break
                try:
                    payload = json.loads(data)
                except ValueError:
                    continue
                if event == "connected":
                    latest = payload.get("latest_id")
                    if isinstance(latest, int) and self.cursor is not None and latest < self.cursor:
                        # Log ids restart with the Repeater. This connection was opened
                        # with the old Last-Event-ID, which the server keeps filtering
                        # against, so reconnect without one to get the new buffer.
                        self.log.info("Repeater log ids reset; reconnecting from the start")
                        self.cursor = None
                        return True
                    continue
                if event == "error":
                    raise RuntimeError(f"log stream error: {payload.get('error')}")
                if event != "log":
                    continue
                entry = payload.get("entry")
                if not isinstance(entry, dict):
                    continue
                if isinstance(entry.get("id"), int):
                    self.cursor = entry["id"]
                point = log_to_point(entry, self.ctx.config.log_min_levelno)
                if point is not None:
                    received += self.ctx.writer.submit([point])
                    self.ctx.status.ok(self.stream_name, 1)
        except Exception:
            if self.ctx.stop.is_set():
                return received > 0
            raise
        finally:
            self._response = None
            response.close()
        if not self.ctx.stop.is_set():
            raise RuntimeError("log stream ended; reconnecting")
        return received > 0
