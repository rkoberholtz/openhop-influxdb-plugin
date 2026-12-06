from __future__ import annotations

import errno
import gzip
import logging
import threading
import time
import zlib
from pathlib import Path

from .fsutil import atomic_write

logger = logging.getLogger(__name__)

# A spool file that cannot be read for one of these reasons never will be.
_PERMANENT_READ_ERRORS = {errno.EACCES, errno.EPERM, errno.EISDIR, errno.ENOTDIR}
MAX_READ_ATTEMPTS = 3  # read failures before a file is set aside
READ_RETRY_SPACING = 30.0  # a failed file is not read again for this long
SUFFIX = ".lp.gz"
SET_ASIDE = ".unreadable"


class SpoolTooSmall(OSError):
    """The batch alone is bigger than the spool cap."""


class SpoolBusy(OSError):
    """The spool lock could not be taken in time (another write is stuck)."""


def _order(name: str) -> tuple[int, str]:
    """Write order. Names start with a 20-digit number: a counter that continues
    across restarts (or, for files from before 0.2.4, the write time in ns)."""
    try:
        return int(name[:20]), name
    except ValueError:
        return 0, name


class Spool:
    """Bounded on-disk FIFO of gzipped line-protocol batches.

    Batches that cannot be delivered are written here and replayed oldest first.
    When the size cap is exceeded the oldest batches are discarded (and counted in
    ``dropped_batches``). Files are named by a counter, not the clock, so name order
    is write order even if the clock jumps.

    A file that cannot be read is skipped, so it never holds up the files behind
    it, and read again after READ_RETRY_SPACING. After a permanent error or
    MAX_READ_ATTEMPTS failures it is set aside as ``*.unreadable`` for the rest of
    the run; every start takes set-aside files back and tries them again, so a
    passing disk problem never loses them.

    The directory is scanned once, at startup; after that names and sizes are kept
    in memory, so a large backlog costs nothing to drain or measure.
    """

    def __init__(
        self, directory: str | Path, max_bytes: int, disabled_reason: str = "spool_max_mb is 0"
    ):
        self.directory = Path(directory)
        self.max_bytes = max_bytes
        self.disabled_reason = disabled_reason
        self._lock = threading.Lock()
        self._next = 1
        self.dropped_batches = 0  # lost: evicted at the cap, or corrupt
        self.set_aside_batches = 0  # unreadable now; tried again at the next start
        self._files: dict[str, int] = {}  # name -> size, oldest first
        self._total = 0
        self._read_failures: dict[str, tuple[int, float]] = {}  # name -> (count, last try)
        self._replaying: str | None = None  # handed out by oldest(), not yet removed
        if self.enabled:
            self.directory.mkdir(parents=True, exist_ok=True)
            self._load()

    @property
    def enabled(self) -> bool:
        return self.max_bytes > 0

    def _load(self) -> None:
        for stale in self.directory.glob(f"*{SUFFIX}.tmp"):  # a write cut short by a crash
            try:
                stale.unlink(missing_ok=True)
            except OSError as exc:
                logger.warning("Could not delete leftover %s: %s", stale.name, exc)
        # Continue after every name in use, including set-aside files and files that
        # cannot be read, so a new batch never reuses a name still on disk.
        numbers = [_order(p.name)[0] for p in self.directory.glob(f"*{SUFFIX}*")]
        self._next = max(numbers, default=0) + 1
        for aside in sorted(self.directory.glob(f"*{SUFFIX}{SET_ASIDE}")):
            # Give it another chance: the problem may have passed. Never rename over
            # an existing file; take a fresh name if its old one is in use.
            try:
                target = aside.with_name(aside.name[: -len(SET_ASIDE)])
                if target.exists():
                    target = self._new_path()
                aside.rename(target)
            except OSError as exc:
                logger.warning("Could not take back %s yet: %s", aside.name, exc)
        for path in sorted(self.directory.glob(f"*{SUFFIX}"), key=lambda p: _order(p.name)):
            try:
                size = path.stat().st_size
            except OSError:
                continue
            self._files[path.name] = size
            self._total += size

    def _new_path(self) -> Path:
        """A name never used in this directory, in write order."""
        while True:
            path = self.directory / f"{self._next:020d}{SUFFIX}"
            self._next += 1
            if not path.exists() and not path.with_name(path.name + SET_ASIDE).exists():
                return path

    def _forget(self, name: str) -> None:
        self._read_failures.pop(name, None)
        size = self._files.pop(name, None)
        if size is not None:
            self._total -= size

    def _discard(self, name: str) -> None:
        self._forget(name)
        try:
            (self.directory / name).unlink(missing_ok=True)
        except OSError as exc:
            # Already forgotten here; if it is still on disk, the next start replays
            # it again, which only rewrites the same points.
            logger.warning("Could not delete spool file %s: %s", name, exc)

    def put(self, body: bytes, timeout: float | None = None) -> None:
        """Store a batch durably; raises OSError if it is not known to be on disk.

        ``timeout`` bounds the wait for the lock (None waits as long as it takes).
        """
        if not self.enabled:
            raise OSError(f"spooling is disabled ({self.disabled_reason})")
        data = gzip.compress(body)
        if len(data) > self.max_bytes:
            # Storing it would evict it straight away: it is not spooled.
            raise SpoolTooSmall(f"batch of {len(data)} bytes is larger than the spool cap")
        if not self._lock.acquire(timeout=-1 if timeout is None else max(0.0, timeout)):
            raise SpoolBusy("spool is busy (another write is stuck)")
        try:
            path = self._new_path()
            name = path.name
            try:
                atomic_write(path, data)
            except OSError:
                # Possibly renamed but not known to be on disk: not spooled. Remove it
                # so a retry does not leave a second copy behind.
                try:
                    path.unlink(missing_ok=True)
                except OSError:
                    pass
                raise
            self._files[name] = len(data)
            self._total += len(data)
            self._enforce_cap(keep=name)
        finally:
            self._lock.release()

    def _enforce_cap(self, keep: str) -> None:
        """Discard the oldest batches until under the cap, never the one just added."""
        while self._total > self.max_bytes:
            # Never the batch just added, nor the one being replayed right now.
            oldest = next((n for n in self._files if n not in (keep, self._replaying)), None)
            if oldest is None:
                break
            self._discard(oldest)
            self.dropped_batches += 1
            logger.error(
                "Spool over %d bytes; discarded oldest batch %s. Its data is lost; raise "
                "spool_max_mb to ride out longer InfluxDB outages",
                self.max_bytes,
                oldest,
            )

    def oldest(self) -> tuple[Path, bytes] | None:
        """The oldest readable batch, or None if there is none right now."""
        with self._lock:
            self._replaying = None
            now = time.monotonic()
            gone: list[str] = []
            corrupt: list[tuple[str, Exception]] = []
            aside: list[tuple[str, OSError]] = []
            found = None
            failed_read = False
            for name in self._files:
                failure = self._read_failures.get(name)
                if failure and now - failure[1] < READ_RETRY_SPACING:
                    continue  # failed recently: do not hammer it, try the next file
                path = self.directory / name
                try:
                    raw = path.read_bytes()
                except FileNotFoundError:
                    gone.append(name)  # removed from outside; nothing to replay
                    continue
                except OSError as exc:
                    count = (failure[0] if failure else 0) + 1
                    self._read_failures[name] = (count, now)
                    if exc.errno in _PERMANENT_READ_ERRORS or count >= MAX_READ_ATTEMPTS:
                        aside.append((name, exc))
                    else:
                        logger.warning("Cannot read spool file %s yet: %s", name, exc)
                    # At most one failed read per call: on a failing disk, do not try
                    # every file while holding the lock. Past one, keep looking.
                    if failed_read:
                        break
                    failed_read = True
                    continue
                try:
                    body = gzip.decompress(raw)
                except (EOFError, gzip.BadGzipFile, zlib.error) as exc:
                    corrupt.append((name, exc))
                    continue
                self._read_failures.pop(name, None)
                self._replaying = name
                found = (path, body)
                break
            for name in gone:
                self._forget(name)
            for name, exc in corrupt:
                logger.error("Discarding corrupt spool file %s: %s", name, exc)
                self._discard(name)
                self.dropped_batches += 1
            for name, exc in aside:
                self._set_aside(name, exc)
            return found

    def _set_aside(self, name: str, exc: OSError) -> None:
        self._forget(name)
        self.set_aside_batches += 1
        try:
            target = self.directory / (name + SET_ASIDE)
            if target.exists():  # never replace another set-aside file
                fresh = self._new_path()
                target = fresh.with_name(fresh.name + SET_ASIDE)
            (self.directory / name).rename(target)
        except OSError:
            pass  # stays as it is; the next start reads it again either way
        logger.error(
            "Spool file %s cannot be read (%s); set aside until the next start, when it "
            "is tried again",
            name,
            exc,
        )

    def replay_failed(self, path: Path) -> None:
        """The batch from oldest() was not delivered: the cap may evict it again."""
        with self._lock:
            if self._replaying == path.name:
                self._replaying = None

    def remove(self, path: Path) -> None:
        with self._lock:
            if self._replaying == path.name:
                self._replaying = None
            self._discard(path.name)

    def stats(self) -> tuple[int, int]:
        # Without the lock: a write stuck on a hung disk holds it, and status
        # reporting and shutdown must not wait for that. Both values are plain
        # reads; at worst they are one write apart.
        return len(self._files), self._total
