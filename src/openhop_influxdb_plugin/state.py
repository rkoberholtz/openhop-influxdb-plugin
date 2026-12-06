from __future__ import annotations

import json
import logging
import threading
import time
from collections import deque
from collections.abc import Callable
from pathlib import Path
from typing import Any

from .fsutil import atomic_write

logger = logging.getLogger(__name__)

READ_ATTEMPTS = 3
READ_RETRY_DELAY = 0.5
MAX_PENDING_PER_KEY = 64  # pending values kept per cursor while waiting on durable()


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
        self._pending: dict[str, deque[tuple[int, Any]]] = {}
        self.load_problem: str | None = None  # shown in the runtime status
        if path.exists():
            self._load()

    def _load(self) -> None:
        """Read the saved cursors. A read error is retried; a file that stays
        unreadable or is corrupt is kept aside (never overwritten) and reported,
        and the plugin starts from no cursors, which only means importing again."""
        path = self.path
        problem: Exception | None = None
        for attempt in range(READ_ATTEMPTS):
            try:
                loaded = json.loads(path.read_text(encoding="utf-8"))
            except OSError as exc:  # possibly passing: try again
                problem = exc
                if attempt + 1 < READ_ATTEMPTS:
                    time.sleep(READ_RETRY_DELAY * (attempt + 1))
                continue
            except ValueError as exc:  # corrupt JSON or not UTF-8: will not improve
                problem = exc
                break
            if isinstance(loaded, dict):
                self._data = loaded
                self._committed = dict(loaded)
                return
            problem = ValueError("not a JSON object")
            break
        stamp = time.strftime("%Y%m%d-%H%M%S")
        aside = path.with_name(f"{path.name}.unreadable-{stamp}")
        n = 1
        while aside.exists():  # never replace an earlier copy
            n += 1
            aside = path.with_name(f"{path.name}.unreadable-{stamp}-{n}")
        if self.readonly:
            kept = "left in place (this run only reads it)"
        else:
            try:
                path.rename(aside)
                kept = f"kept as {aside.name}"
            except OSError:
                kept = "could not be moved aside"
        if self.readonly:
            self.load_problem = f"{path.name} could not be read ({problem}); {kept}"
        else:
            self.load_problem = (
                f"{path.name} could not be read ({problem}); {kept}. Starting without saved "
                "cursors, so stored history is imported again (this rewrites, never duplicates)"
            )
        logger.error("%s", self.load_problem)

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
                queue = self._pending.setdefault(key, deque())
                if len(queue) >= MAX_PENDING_PER_KEY:
                    # Bounded memory while durable() stands still: replace the newest
                    # pending value. That only delays when it commits (to a later
                    # ticket), so a saved cursor still never passes unsafe data.
                    queue[-1] = (max(after, queue[-1][0]), value)
                else:
                    queue.append((after, value))

    def _promote(self) -> None:
        durable = self.durable() if self.durable is not None else None
        for key, queue in list(self._pending.items()):
            while queue and (durable is None or queue[0][0] <= durable):
                self._committed[key] = queue.popleft()[1]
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
