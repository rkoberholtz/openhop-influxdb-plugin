from __future__ import annotations

import bisect
import gzip
import logging
import threading
import time
from pathlib import Path

from .fsutil import atomic_write

logger = logging.getLogger(__name__)


class Spool:
    """Bounded on-disk FIFO of gzipped line-protocol batches.

    Batches that cannot be delivered are written here and replayed oldest first.
    When the size cap is exceeded the oldest batches are discarded.

    The directory is scanned once, at startup; after that the file names and sizes
    are tracked in memory, so a large backlog costs nothing to drain or measure.
    """

    def __init__(self, directory: str | Path, max_bytes: int):
        self.directory = Path(directory)
        self.max_bytes = max_bytes
        self._lock = threading.Lock()
        self._seq = 0
        self.dropped_batches = 0
        self._names: list[str] = []  # sorted, so oldest first
        self._sizes: dict[str, int] = {}
        self._total = 0
        if self.enabled:
            self.directory.mkdir(parents=True, exist_ok=True)
            self._load()

    @property
    def enabled(self) -> bool:
        return self.max_bytes > 0

    def _load(self) -> None:
        for stale in self.directory.glob("*.lp.gz.tmp"):  # a write cut short by a crash
            stale.unlink(missing_ok=True)
        for path in self.directory.glob("*.lp.gz"):
            try:
                size = path.stat().st_size
            except OSError:
                continue
            self._sizes[path.name] = size
            self._total += size
        self._names = sorted(self._sizes)

    def _forget(self, name: str) -> None:
        size = self._sizes.pop(name, None)
        if size is None:
            return
        self._total -= size
        i = bisect.bisect_left(self._names, name)
        if i < len(self._names) and self._names[i] == name:
            del self._names[i]

    def _discard(self, name: str) -> None:
        self._forget(name)
        (self.directory / name).unlink(missing_ok=True)

    def put(self, body: bytes) -> None:
        """Store a batch durably; raises OSError if it could not be written."""
        if not self.enabled:
            raise OSError("spooling is disabled (spool_max_mb is 0)")
        with self._lock:
            self._seq += 1
            name = f"{time.time_ns():020d}-{self._seq:06d}.lp.gz"
            data = gzip.compress(body)
            atomic_write(self.directory / name, data)
            self._sizes[name] = len(data)
            self._total += len(data)
            bisect.insort(self._names, name)
            self._enforce_cap()

    def _enforce_cap(self) -> None:
        while self._names and self._total > self.max_bytes:
            oldest = self._names[0]
            self._discard(oldest)
            self.dropped_batches += 1
            logger.error(
                "Spool over %d bytes; discarded oldest batch %s. Its data is lost; raise "
                "spool_max_mb to ride out longer InfluxDB outages",
                self.max_bytes,
                oldest,
            )

    def oldest(self) -> tuple[Path, bytes] | None:
        with self._lock:
            while self._names:
                name = self._names[0]
                path = self.directory / name
                try:
                    return path, gzip.decompress(path.read_bytes())
                except (OSError, EOFError) as exc:
                    logger.warning("Discarding unreadable spool file %s: %s", name, exc)
                    self._discard(name)
            return None

    def remove(self, path: Path) -> None:
        with self._lock:
            self._discard(path.name)

    def stats(self) -> tuple[int, int]:
        with self._lock:
            return len(self._names), self._total
