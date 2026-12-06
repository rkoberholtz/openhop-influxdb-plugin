from __future__ import annotations

import json
import logging
import threading
from collections.abc import Callable
from pathlib import Path
from typing import Any

from .fsutil import atomic_write

logger = logging.getLogger(__name__)


class PersistentState:
    """Small JSON key/value store in $OPENHOP_PLUGIN_DATA/state-influxdb.json.

    Holds resume cursors (e.g. the newest packet timestamp shipped) so a plugin
    or Repeater restart backfills the gap instead of losing data.

    A value set with ``after=<writer ticket>`` is used in memory straight away but
    only written to disk once ``durable()`` reaches that ticket, i.e. once every
    point submitted before the cursor moved is delivered or spooled. A crash then
    resumes from a cursor whose data is safe, and re-fetches the rest.
    """

    def __init__(self, path: Path, *, readonly: bool = False):
        self.path = path
        # Dry runs ship nothing, so they must not advance persisted resume cursors.
        self.readonly = readonly
        self.durable: Callable[[], int] | None = None
        self._lock = threading.Lock()
        self._save_lock = threading.Lock()
        self._data: dict[str, Any] = {}
        self._committed: dict[str, Any] = {}
        self._pending: dict[str, list[tuple[int, Any]]] = {}
        if path.exists():
            try:
                loaded = json.loads(path.read_text(encoding="utf-8"))
                if isinstance(loaded, dict):
                    self._data = loaded
                    self._committed = dict(loaded)
            except (OSError, json.JSONDecodeError) as exc:
                logger.warning("Ignoring unreadable state file %s: %s", path, exc)

    def get(self, key: str, default: Any = None) -> Any:
        with self._lock:
            return self._data.get(key, default)

    def set(self, key: str, value: Any, *, after: int | None = None) -> None:
        with self._lock:
            self._data[key] = value
            if after is None or self.durable is None:
                self._committed[key] = value
                self._pending.pop(key, None)
            else:
                self._pending.setdefault(key, []).append((after, value))

    def _promote(self) -> None:
        durable = self.durable() if self.durable is not None else None
        for key, queue in list(self._pending.items()):
            while queue and (durable is None or queue[0][0] <= durable):
                self._committed[key] = queue.pop(0)[1]
            if not queue:
                del self._pending[key]

    def save(self) -> bool:
        """Write committed cursors to disk. False (and logged) if that failed.

        A failed save is safe either way. The file then holds the older cursors, or
        (if only the final directory sync failed) the new ones, possibly not yet on
        disk. Both only ever point at data that is delivered or spooled.
        """
        if self.readonly:
            return True
        # One save at a time: saves share the temporary file, and a later save must
        # not be overtaken by an earlier one's older payload.
        with self._save_lock:
            with self._lock:
                self._promote()
                payload = json.dumps(self._committed, indent=2)
            try:
                atomic_write(self.path, payload.encode("utf-8"), self.path.with_suffix(".tmp"))
            except OSError as exc:
                logger.error("Could not save %s (it may not be on disk): %s", self.path, exc)
                return False
        return True
