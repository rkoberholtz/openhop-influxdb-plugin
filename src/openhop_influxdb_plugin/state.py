from __future__ import annotations

import json
import logging
import os
import threading
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)


class PersistentState:
    """Small JSON key/value store in $OPENHOP_PLUGIN_DATA/state-influxdb.json.

    Holds resume cursors (e.g. the newest packet timestamp shipped) so a plugin
    or Repeater restart backfills the gap instead of losing data.
    """

    def __init__(self, path: Path, *, readonly: bool = False):
        self.path = path
        # Dry runs ship nothing, so they must not advance persisted resume cursors.
        self.readonly = readonly
        self._lock = threading.Lock()
        self._data: dict[str, Any] = {}
        if path.exists():
            try:
                loaded = json.loads(path.read_text(encoding="utf-8"))
                if isinstance(loaded, dict):
                    self._data = loaded
            except (OSError, json.JSONDecodeError) as exc:
                logger.warning("Ignoring unreadable state file %s: %s", path, exc)

    def get(self, key: str, default: Any = None) -> Any:
        with self._lock:
            return self._data.get(key, default)

    def set(self, key: str, value: Any) -> None:
        with self._lock:
            self._data[key] = value

    def save(self) -> None:
        if self.readonly:
            return
        with self._lock:
            payload = json.dumps(self._data, indent=2)
        tmp = self.path.with_suffix(".tmp")
        tmp.write_text(payload, encoding="utf-8")
        os.replace(tmp, self.path)
