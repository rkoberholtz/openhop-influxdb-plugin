from __future__ import annotations

import gzip
import logging
import os
import threading
import time
from pathlib import Path

logger = logging.getLogger(__name__)


class Spool:
    """Bounded on-disk FIFO of gzipped line-protocol batches.

    Batches that cannot be delivered are written here and replayed oldest first.
    When the size cap is exceeded the oldest batches are discarded.
    """

    def __init__(self, directory: str | Path, max_bytes: int):
        self.directory = Path(directory)
        self.max_bytes = max_bytes
        self._lock = threading.Lock()
        self._seq = 0
        self.dropped_batches = 0
        if self.enabled:
            self.directory.mkdir(parents=True, exist_ok=True)

    @property
    def enabled(self) -> bool:
        return self.max_bytes > 0

    def _files(self) -> list[Path]:
        if not self.directory.exists():
            return []
        return sorted(self.directory.glob("*.lp.gz"))

    def put(self, body: bytes) -> bool:
        if not self.enabled:
            self.dropped_batches += 1
            return False
        with self._lock:
            self._seq += 1
            name = f"{time.time_ns():020d}-{self._seq:06d}.lp.gz"
            tmp = self.directory / (name + ".tmp")
            tmp.write_bytes(gzip.compress(body))
            os.replace(tmp, self.directory / name)
            self._enforce_cap()
        return True

    def _enforce_cap(self) -> None:
        files = self._files()
        total = sum(f.stat().st_size for f in files)
        while files and total > self.max_bytes:
            oldest = files.pop(0)
            total -= oldest.stat().st_size
            oldest.unlink(missing_ok=True)
            self.dropped_batches += 1
            logger.warning(
                "Spool over %d bytes; discarded oldest batch %s", self.max_bytes, oldest.name
            )

    def oldest(self) -> tuple[Path, bytes] | None:
        with self._lock:
            for path in self._files():
                try:
                    return path, gzip.decompress(path.read_bytes())
                except (OSError, EOFError) as exc:
                    logger.warning("Discarding unreadable spool file %s: %s", path.name, exc)
                    path.unlink(missing_ok=True)
            return None

    def remove(self, path: Path) -> None:
        path.unlink(missing_ok=True)

    def stats(self) -> tuple[int, int]:
        files = self._files()
        return len(files), sum(f.stat().st_size for f in files)
