from __future__ import annotations

import gzip
import logging
import sys
import threading
import time
from collections import deque
from collections.abc import Iterable
from enum import Enum
from typing import IO

import requests

from . import __version__
from .config import PluginConfig
from .lineprotocol import Point, encode
from .spool import Spool

logger = logging.getLogger(__name__)

MAX_BACKOFF_SECONDS = 120.0


class Outcome(Enum):
    OK = "ok"
    DROP = "drop"  # permanently rejected (bad line protocol); retrying cannot help
    RETRY = "retry"


class InfluxWriter:
    """Batches line protocol in memory and posts it to InfluxDB from one thread.

    Every submitted line gets a sequence number. ``durable()`` is the highest one up
    to which every line has been delivered, rejected, or written to the spool, so
    resume cursors can be persisted only once the data behind them is safe.

    A batch that could neither be delivered nor spooled (the spool write failed, or
    spooling is disabled) stays in flight and is retried before anything new is
    taken, so ``durable()`` cannot pass it. Lines dropped because the queue
    overflowed are never safe: ``durable()`` stays below the first of them for the
    rest of the process, so the cursors on disk keep pointing before the loss and
    the next start fetches that data again.
    """

    def __init__(
        self,
        config: PluginConfig,
        spool: Spool,
        *,
        dry_run: bool = False,
        out: IO[str] | None = None,
    ):
        self.config = config
        self.spool = spool
        self.dry_run = dry_run
        self.out = out or sys.stdout
        self.default_tags: dict[str, str] = {}
        self.batch_size = config.batch_size
        self.flush_interval = config.flush_interval_seconds
        self.max_queue = max(config.batch_size * 20, 10000)

        self._queue: deque[str] = deque()
        self._submitted = 0  # sequence number of the newest line submitted
        self._taken = 0  # sequence number of the newest line taken off the queue
        self._batch_ids = 0
        self._inflight: dict[int, tuple[int, bytes]] = {}  # batch -> (first seq, body)
        self._held: deque[int] = deque()  # in-flight batches whose spool write failed
        self._lost_from: int | None = None  # first sequence number dropped on overflow
        self._cond = threading.Condition()
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._session = requests.Session()
        self._backoff = 0.0
        self._backoff_until = 0.0
        self._database_create_attempted = False

        self.lines_written = 0
        self.batches_written = 0
        self.write_errors = 0
        self.lines_rejected = 0
        self.lines_dropped_queue = 0
        self.last_error: str | None = None
        self.last_success: float | None = None

    # -- producer side -------------------------------------------------------

    def submit(self, points: Iterable[Point]) -> int:
        lines = [line for p in points if (line := encode(p, self.default_tags)) is not None]
        if not lines:
            return 0
        with self._cond:
            self._queue.extend(lines)
            self._submitted += len(lines)
            overflow = len(self._queue) - self.max_queue
            for _ in range(max(0, overflow)):
                self._queue.popleft()
            if overflow > 0:
                if self._lost_from is None:
                    self._lost_from = self._taken + 1
                    logger.error(
                        "Writer queue full; dropping the oldest lines. Resume cursors stay "
                        "where they are until restart, which fetches that data again"
                    )
                self._taken += overflow  # lost: durable() never passes them
                self.lines_dropped_queue += overflow
            if len(self._queue) >= self.batch_size:
                self._cond.notify()
        return len(lines)

    def queued(self) -> int:
        with self._cond:
            return len(self._queue)

    def ticket(self) -> int:
        """Sequence number of the newest line submitted so far."""
        with self._cond:
            return self._submitted

    def durable(self) -> int:
        """Every line up to this sequence number is delivered, rejected or spooled."""
        with self._cond:
            done = self._taken
            if self._inflight:
                done = min(first for first, _ in self._inflight.values()) - 1
            if self._lost_from is not None:
                done = min(done, self._lost_from - 1)
            return done

    # -- lifecycle -----------------------------------------------------------

    def start(self) -> None:
        self._thread = threading.Thread(target=self._run, name="influx-writer", daemon=True)
        self._thread.start()

    def close(self, timeout: float = 3.0) -> None:
        """Stop the thread and flush what is queued, spooling anything undelivered."""
        deadline = time.monotonic() + timeout
        self._stop.set()
        with self._cond:
            self._cond.notify_all()
        if self._thread:
            self._thread.join(timeout=max(0.1, timeout / 2))
        stuck = self._thread is not None and self._thread.is_alive()
        if stuck:
            # The writer thread is blocked in a write. Spool a copy of its batch so it
            # survives the process exiting; if the write lands after all, replaying
            # the copy rewrites the same points, which is harmless.
            with self._cond:
                inflight = [(i, body) for i, (_, body) in self._inflight.items()]
                self._held.clear()  # covered by the copies below
            for batch_id, body in inflight:
                if self._spool_put(body):
                    self._finish_batch(batch_id)
        while True:
            batch_id, body = self._next_batch()
            if not body:
                break
            left = deadline - time.monotonic()
            # Only one thread may use the HTTP session, so spool if it is still busy.
            if not stuck and left > 0.2 and time.monotonic() >= self._backoff_until:
                if self._deliver(body, _line_count(body), timeout=left) is not Outcome.RETRY:
                    self._finish_batch(batch_id)
                    continue
            if self._spool_put(body):
                self._finish_batch(batch_id)
            # Otherwise it stays in flight, so durable() never passes it and the
            # resume cursors saved after close() leave it to be fetched again.
        if not stuck:
            self._session.close()

    # -- writer thread -------------------------------------------------------

    def _take_batch(self) -> tuple[int, list[str]]:
        """Take the next batch and mark it in flight until ``_finish_batch``."""
        with self._cond:
            n = min(self.batch_size, len(self._queue))
            batch = [self._queue.popleft() for _ in range(n)]
            if not batch:
                return 0, batch
            self._batch_ids += 1
            self._inflight[self._batch_ids] = (self._taken + 1, "\n".join(batch).encode())
            self._taken += n
            return self._batch_ids, batch

    def _next_batch(self) -> tuple[int, bytes]:
        """A held batch (spool write failed earlier) if any, else the next queued one."""
        with self._cond:
            if self._held:
                batch_id = self._held.popleft()
                return batch_id, self._inflight[batch_id][1]
        batch_id, batch = self._take_batch()
        return batch_id, "\n".join(batch).encode()

    def _hold(self, batch_id: int) -> None:
        """Keep a batch in flight for retry; it is retried before anything newer."""
        with self._cond:
            self._held.appendleft(batch_id)

    def _finish_batch(self, batch_id: int) -> None:
        with self._cond:
            self._inflight.pop(batch_id, None)

    def _spool_put(self, body: bytes) -> bool:
        """Spool a batch. False means the write failed and the batch is not safe."""
        if self.dry_run:
            return True  # dry runs never touch the real spool
        try:
            self.spool.put(body)
        except OSError as exc:
            message = f"Could not write to the spool: {exc}"
            if message != self.last_error:
                logger.error("%s; keeping the batch in memory to retry", message)
            self.last_error = message
            return False
        return True

    def _run(self) -> None:
        last_flush = time.monotonic()
        while not self._stop.is_set():
            with self._cond:
                remaining = self.flush_interval - (time.monotonic() - last_flush)
                if len(self._queue) < self.batch_size and remaining > 0:
                    self._cond.wait(timeout=remaining)
            if self._stop.is_set():
                break
            last_flush = time.monotonic()
            try:
                self._cycle()
            except Exception:  # never let the writer thread die
                logger.exception("Unexpected writer error")

    def _cycle(self) -> None:
        in_backoff = time.monotonic() < self._backoff_until
        if not in_backoff:
            self._drain_spool()
            in_backoff = time.monotonic() < self._backoff_until
        while not self._stop.is_set():  # once stopping, close() takes over the queue
            batch_id, body = self._next_batch()
            if not body:
                return
            # While Influx is down, spool to keep ordering roughly FIFO and memory bounded.
            if not in_backoff and not self._spool_pending():
                if self._deliver(body, _line_count(body)) is not Outcome.RETRY:
                    self._finish_batch(batch_id)
                    continue
                in_backoff = True
            if not self._spool_put(body):
                # Neither delivered nor spooled: keep it unresolved and stop taking
                # more until a later cycle gets it to Influx or the spool.
                self._hold(batch_id)
                return
            self._finish_batch(batch_id)

    def _spool_pending(self) -> bool:
        return not self.dry_run and self.spool.enabled and self.spool.stats()[0] > 0

    def _drain_spool(self) -> None:
        if self.dry_run or not self.spool.enabled:
            return  # a dry run must leave spooled batches for the real service
        while not self._stop.is_set():
            item = self.spool.oldest()
            if item is None:
                return
            path, body = item
            outcome = self._deliver(body, _line_count(body))
            if outcome is Outcome.RETRY:
                return
            self.spool.remove(path)

    # -- HTTP ----------------------------------------------------------------

    def _auth(self) -> tuple[dict[str, str], tuple[str, str] | None]:
        cfg = self.config
        headers: dict[str, str] = {}
        auth = None
        if cfg.influx_version == "v1" and cfg.influx_username:
            auth = (cfg.influx_username, cfg.influx_password)
        elif cfg.influx_token:
            # v2/v3 API token, or "username:password" for InfluxDB 1.8+ token auth.
            headers["Authorization"] = f"Token {cfg.influx_token}"
        return headers, auth

    def _create_database(self) -> bool:
        """InfluxDB 1.x does not create databases on write; do it like Telegraf does."""
        cfg = self.config
        self._database_create_attempted = True
        name = cfg.influx_database.replace("\\", "\\\\").replace('"', '\\"')
        headers, auth = self._auth()
        try:
            response = self._session.post(
                f"{cfg.influx_url}/query",
                data={"q": f'CREATE DATABASE "{name}"'},
                headers=headers,
                auth=auth,
                timeout=self.config.request_timeout_seconds,
                verify=cfg.influx_verify_tls,
            )
        except requests.RequestException as exc:
            self._database_create_attempted = False  # transient; try again next time
            logger.warning("Could not create InfluxDB database %r: %s", cfg.influx_database, exc)
            return False
        error = None
        if response.status_code == 200:
            try:
                results = response.json().get("results") or [{}]
                error = results[0].get("error") or response.json().get("error")
            except ValueError:
                error = "unexpected response"
        else:
            error = f"HTTP {response.status_code}: {response.text[:200].strip()}"
        if error:
            logger.error(
                "Could not create InfluxDB database %r (%s). The user needs admin rights, "
                'or create it yourself: CREATE DATABASE "%s"',
                cfg.influx_database,
                error,
                cfg.influx_database,
            )
            return False
        logger.info("Created InfluxDB database %r", cfg.influx_database)
        return True

    def _endpoint(self) -> tuple[str, dict[str, str], dict[str, str], tuple[str, str] | None]:
        cfg = self.config
        auth_headers, auth = self._auth()
        headers = {
            "Content-Type": "text/plain; charset=utf-8",
            "Content-Encoding": "gzip",
            "User-Agent": f"openhop-influxdb/{__version__}",
            **auth_headers,
        }
        if cfg.influx_version == "v1":
            url = f"{cfg.influx_url}/write"
            params = {"db": cfg.influx_database, "precision": "ns"}
            if cfg.influx_retention_policy:
                params["rp"] = cfg.influx_retention_policy
        else:
            url = f"{cfg.influx_url}/api/v2/write"
            params = {"bucket": cfg.influx_bucket, "precision": "ns"}
            if cfg.influx_org:
                params["org"] = cfg.influx_org
        return url, params, headers, auth

    def _deliver(self, body: bytes, line_count: int, timeout: float | None = None) -> Outcome:
        if self.dry_run:
            self.out.write(body.decode() + "\n")
            self.out.flush()
            self._record_success(line_count)
            return Outcome.OK

        url, params, headers, auth = self._endpoint()
        try:
            response = self._session.post(
                url,
                params=params,
                headers=headers,
                data=gzip.compress(body),
                auth=auth,
                timeout=min(timeout or 1e9, self.config.request_timeout_seconds),
                verify=self.config.influx_verify_tls,
            )
        except requests.RequestException as exc:
            return self._record_retry(f"InfluxDB write failed: {exc}")

        status = response.status_code
        if status in (200, 204):
            self._record_success(line_count)
            return Outcome.OK
        detail = response.text[:300].strip()
        if status == 413 and line_count > 1:
            lines = body.split(b"\n")
            mid = len(lines) // 2
            first = self._deliver(b"\n".join(lines[:mid]), mid)
            if first is Outcome.RETRY:
                return Outcome.RETRY
            return self._deliver(b"\n".join(lines[mid:]), len(lines) - mid)
        if status in (400, 413, 422):
            self.write_errors += 1
            self.lines_rejected += line_count
            self.last_error = f"InfluxDB rejected batch (HTTP {status}): {detail}"
            logger.error("%s; dropping %d lines", self.last_error, line_count)
            return Outcome.DROP
        retry_after = response.headers.get("Retry-After")
        hint = f"InfluxDB write returned HTTP {status}: {detail}"
        if status in (401, 403):
            hint += " (check influx_token / credentials)"
        if "database not found" in detail:
            can_create = self.config.influx_version == "v1" and self.config.influx_create_database
            if can_create and not self._database_create_attempted and self._create_database():
                return self._deliver(body, line_count, timeout)
            if can_create:
                hint += " (automatic creation failed; create the database as an admin)"
            else:
                hint += ' (create it with CREATE DATABASE, or set "influx_create_database": true)'
        elif "retention policy not found" in detail:
            # InfluxDB 1.8 reports this as HTTP 500, not 404.
            hint += " (check influx_retention_policy, or leave it empty for the default)"
        elif status == 404:
            hint += " (check influx_url, bucket/org or database)"
        return self._record_retry(hint, retry_after)

    def _record_success(self, line_count: int) -> None:
        self.lines_written += line_count
        self.batches_written += 1
        self.last_success = time.time()
        self._backoff = 0.0
        self._backoff_until = 0.0

    def _record_retry(self, message: str, retry_after: str | None = None) -> Outcome:
        self.write_errors += 1
        if message != self.last_error:
            logger.warning("%s; spooling and retrying", message)
        self.last_error = message
        self._backoff = min(MAX_BACKOFF_SECONDS, max(1.0, self._backoff * 2))
        delay = self._backoff
        if retry_after:
            try:
                delay = min(MAX_BACKOFF_SECONDS * 5, max(delay, float(retry_after)))
            except ValueError:
                pass
        self._backoff_until = time.monotonic() + delay
        return Outcome.RETRY

    def stats(self) -> dict:
        files, size = self.spool.stats()
        return {
            "lines_written": self.lines_written,
            "batches_written": self.batches_written,
            "write_errors": self.write_errors,
            "lines_rejected": self.lines_rejected,
            "lines_dropped_queue": self.lines_dropped_queue,
            "spool_batches_dropped": self.spool.dropped_batches,
            "queued_lines": self.queued(),
            "spool_files": files,
            "spool_bytes": size,
            "last_error": self.last_error,
            "last_success": self.last_success,
        }


def _line_count(body: bytes) -> int:
    return body.count(b"\n") + 1
