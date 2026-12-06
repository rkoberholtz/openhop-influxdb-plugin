from __future__ import annotations

import gzip
import logging
import sys
import threading
import time
from collections import deque
from collections.abc import Iterable
from dataclasses import dataclass
from enum import Enum
from typing import IO

import requests

from . import __version__
from .config import PluginConfig
from .lineprotocol import Point, encode
from .spool import Spool, SpoolTooSmall

logger = logging.getLogger(__name__)

MAX_BACKOFF_SECONDS = 120.0
MAX_HELD_RETRY_SECONDS = 60.0
DRAIN_SLICE_SECONDS = 1.0


class Outcome(Enum):
    OK = "ok"
    DROP = "drop"  # permanently rejected (bad line protocol); retrying cannot help
    RETRY = "retry"


WORKER = "worker"
CLOSE = "close"


@dataclass(eq=False)
class Batch:
    """Lines taken off the queue together. Exactly one owner works on it at a time."""

    id: int
    first: int  # sequence number of its first line
    body: bytes
    owner: str | None  # WORKER or CLOSE while being worked on; None while held

    @property
    def line_count(self) -> int:
        return self.body.count(b"\n") + 1


class InfluxWriter:
    """Batches line protocol in memory and posts it to InfluxDB from one thread.

    Guarantees (each covered by tests/test_writer_faults.py):

    1. Every submitted line gets a sequence number, and ``durable()`` never passes a
       line that is not delivered, rejected by InfluxDB, or durably spooled, so a
       resume cursor saved with ``after=ticket()`` never skips unsafe data.
    2. A batch taken off the queue stays in ``_inflight`` until it is resolved, and
       has exactly one owner at a time: the writer thread or ``close()`` while one
       of them works on it, or nobody while it is held for retry. Ownership only
       changes under the lock, and only the current owner can resolve or hold it,
       so a late result from a former owner is ignored.
    3. A batch that could be neither delivered nor spooled is held and retried
       before anything newer (held batches stay in sequence order), after a delay
       of 1 s doubling to MAX_HELD_RETRY_SECONDS (or ``max_retry_delay`` if that is
       lower, as under ``--backfill``). The writer thread waits out that
       delay even when the queue is full, and ``close()`` interrupts the wait.
       The writer thread never spins: it skips its wait only for work that can
       run now, which is a full queue, a held batch whose delay is over, or a
       spool backlog outside the InfluxDB backoff (replay never runs during the
       backoff, so a backlog then waits for the backoff to end).
    4. Lines dropped because the queue overflowed are never safe: ``durable()``
       stays below the first of them for the rest of the process.
    5. ``close()`` returns within its timeout plus at most one request or spool
       write (it starts nothing new once the timeout has passed, except with
       ``keep_everything``), never raises (an unexpected error is logged and that batch left
       unresolved), and leaves anything it could not save unresolved so cursors
       saved afterwards stay behind it.
    6. The spool (see ``Spool``) counts a batch as stored only once the file and
       its directory entry are synced, never overwrites or reuses a file name,
       loses data only at its size cap or to corrupt gzip data (both counted in
       ``spool_batches_dropped``), and never lets an unreadable file hold up the
       files behind it; such a file is set aside and tried again at every start.
    7. Stream cursors (packets, history) move only past a window read completely,
       and live packets move the packet cursor only after that window's import
       has finished. The Repeater answers a failed database read with an empty
       success, so every empty answer (a page, the single CRC read, the list of
       advert contact types) is read again after each wait in
       ``streams.base.EMPTY_PAGE_RETRY_DELAYS`` (3.5 s in all) and counts as
       empty only if it stays empty through all of them, with at least
       ``EMPTY_PAGE_CONFIRMATIONS`` re-reads that count (after a full page, a
       re-read counts only when that previous page still reads back).
       Otherwise the import fails and its cursor stays put. A resumed packet
       import also reads the part of its window that is newer than where the
       interrupted attempt started. Liveness: if the live packet stream's import
       of one window fails ``MAX_WINDOW_FAILURES`` times in a row, the stream
       stops waiting for it, reports the skipped window (error log and runtime
       status) and lets live packets flow again. Imports wait for room in the
       writer queue in the same step as they submit, so imports running at the
       same time never overflow it. Known limitation: a database failure that
       lasts through every re-read looks exactly like "no rows".
       Pending cursor values kept in memory while waiting for ``durable()`` are
       bounded per key.
    8. Manual imports (``backfill_request_id``, ``--backfill``) finish. A source
       the Repeater does not have (HTTP 404) is skipped, not retried. A failing
       source is tried again on its own, from its start, for at most
       ``BackfillRequestWorker.MAX_ATTEMPTS`` attempts in all, and an unexpected
       error fails only that source. The live packet stream's import, interrupted part-way,
       resumes where it stopped (same window), at most ``MAX_RESUMES`` times in a
       row before starting the window again. ``--backfill`` never writes to the
       service's spool (it may run alongside the service): it waits for what it
       queued to be delivered, retrying at least every ``BACKFILL_MAX_RETRY_DELAY``
       seconds, gives up only after InfluxDB has accepted nothing for
       ``BACKFILL_GIVE_UP_SECONDS``, and exits non-zero if any line was not written
       or was rejected by InfluxDB. ``--once`` and ``--backfill`` exit non-zero when
       stopped before finishing, and ``--once`` when any source failed. The
       service waits for the data-directory lock rather than
       sharing the spool and cursors with another process.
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
        # Longest wait between retries of a failed send or a held batch. --backfill
        # lowers it so it keeps trying within its give-up window.
        self.max_retry_delay = MAX_BACKOFF_SECONDS
        if spool.enabled and not dry_run:
            # A batch must fit in the spool, or an outage would hold it forever. Allow
            # 1 KiB per line before compression, which leaves room for several batches.
            fits = max(1, spool.max_bytes // 1024)
            if self.batch_size > fits:
                logger.warning(
                    "batch_size %d cannot be spooled within spool_max_mb; using %d",
                    self.batch_size,
                    fits,
                )
                self.batch_size = fits
        self.flush_interval = config.flush_interval_seconds
        self.max_queue = max(config.batch_size * 20, 10000)

        self._queue: deque[str] = deque()
        self._submitted = 0  # sequence number of the newest line submitted
        self._taken = 0  # sequence number of the newest line taken off the queue
        self._batch_ids = 0
        self._inflight: dict[int, Batch] = {}  # every unresolved batch, by id
        self._held: deque[Batch] = deque()  # unresolved and waiting for a retry
        self._lost_from: int | None = None  # first sequence number dropped on overflow
        self._room_waiters = 0  # imports blocked in submit_when_room
        self._held_delay = 0.0  # grows while held batches keep failing
        self._retry_held_at = 0.0  # monotonic time before which _run() leaves them alone
        self._backlog = False  # the spool still had batches when the last drain ended
        self._stalled_since: float | None = None  # first hold since the last success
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
        self._last_spool_error: str | None = None
        self.last_success: float | None = None

    # -- producer side -------------------------------------------------------

    def submit(self, points: Iterable[Point]) -> int:
        lines = [line for p in points if (line := encode(p, self.default_tags)) is not None]
        if not lines:
            return 0
        with self._cond:
            self._enqueue(lines)
        return len(lines)

    def submit_when_room(self, points: Iterable[Point], stop: threading.Event) -> int:
        """Submit once the queue has room for these lines with half of it to spare
        (for live data), waiting if needed. The check and the submit are one step
        under the lock, so imports running at the same time never overflow it.
        Returns 0 without submitting if ``stop`` is set while waiting."""
        lines = [line for p in points if (line := encode(p, self.default_tags)) is not None]
        if not lines:
            return 0
        room = max(len(lines), self.max_queue // 2)
        with self._cond:
            while len(self._queue) + len(lines) > room:
                if stop.is_set():
                    return 0
                self._room_waiters += 1
                try:
                    self._cond.wait(timeout=0.2)
                finally:
                    self._room_waiters -= 1
            self._enqueue(lines)
        return len(lines)

    def _enqueue(self, lines: list[str]) -> None:
        """Add lines to the queue (caller holds the lock), dropping the oldest on
        overflow, which then counts as lost (guarantee 4)."""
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

    def queued(self) -> int:
        with self._cond:
            return len(self._queue)

    def ticket(self) -> int:
        """Sequence number of the newest line submitted so far."""
        with self._cond:
            return self._submitted

    def unwritten_lines(self) -> int:
        """Lines neither delivered, rejected nor spooled: still queued or unresolved
        in a batch, plus any dropped on overflow."""
        with self._cond:
            in_batches = sum(b.line_count for b in self._inflight.values())
            return len(self._queue) + in_batches + self.lines_dropped_queue

    def stalled_for(self) -> float:
        """Seconds since a batch could last be neither delivered nor spooled without
        anything succeeding since (0 when nothing is stuck)."""
        with self._cond:
            if self._stalled_since is None:
                return 0.0
            return time.monotonic() - self._stalled_since

    def durable(self) -> int:
        """Every line up to this sequence number is delivered, rejected or spooled."""
        with self._cond:
            done = self._taken
            if self._inflight:
                done = min(b.first for b in self._inflight.values()) - 1
            if self._lost_from is not None:
                done = min(done, self._lost_from - 1)
            return done

    # -- lifecycle -----------------------------------------------------------

    def start(self) -> None:
        self._thread = threading.Thread(target=self._run, name="influx-writer", daemon=True)
        self._thread.start()

    def close(self, timeout: float = 3.0, *, keep_everything: bool = False) -> None:
        """Stop the thread and flush what is queued, spooling anything undelivered.

        Whatever can be neither delivered nor spooled stays unresolved, so cursors
        saved afterwards stay behind it and the next start fetches it again. Once
        the timeout has passed nothing new is started, unless ``keep_everything``
        (for a caller with no cursors to fall back on): then the rest is still
        spooled, however long that takes.
        """
        deadline = time.monotonic() + timeout
        spool_deadline = float("inf") if keep_everything else deadline
        self._stop.set()
        with self._cond:
            self._cond.notify_all()
        if self._thread:
            self._thread.join(timeout=max(0.1, timeout / 2))
        stuck = self._thread is not None and self._thread.is_alive()
        if stuck:
            # The writer thread is blocked in a write. Take its batch over and spool a
            # copy so it survives the process exiting. If the write lands after all,
            # replaying the copy rewrites the same points, which is harmless; the
            # thread's own result for the batch is ignored once it is not the owner.
            with self._cond:
                taken = [b for b in self._inflight.values() if b.owner == WORKER]
                for batch in taken:
                    batch.owner = CLOSE
            for batch in taken:
                self._settle_on_close(batch, deliver=False, deadline=spool_deadline)
        while keep_everything or time.monotonic() < deadline:
            # Out of time, what is left stays queued: not safe, so fetched again.
            batch = self._claim(CLOSE)
            if batch is None:
                break
            left = deadline - time.monotonic()
            # Only one thread may use the HTTP session, so spool if it is still busy.
            deliver = not stuck and left > 0.2 and time.monotonic() >= self._backoff_until
            self._settle_on_close(
                batch, deliver=deliver, deadline=deadline if deliver else spool_deadline
            )
        if not stuck:
            self._session.close()

    def _settle_on_close(self, batch: Batch, *, deliver: bool, deadline: float) -> None:
        if time.monotonic() >= deadline:
            self._release(batch, CLOSE, resolved=False, retry=False)  # out of time
            return
        try:
            self._settle(batch, CLOSE, deliver=deliver, retry=False, deadline=deadline)
        except Exception:  # close() must finish; the batch stays unresolved
            logger.exception("Could not save a batch at shutdown; it will be fetched again")

    # -- batch ownership -----------------------------------------------------

    def _claim(self, owner: str) -> Batch | None:
        """Give ``owner`` the oldest held batch, else a new one from the queue."""
        with self._cond:
            if self._held:
                batch = self._held.popleft()
                batch.owner = owner
                return batch
            n = min(self.batch_size, len(self._queue))
            if not n:
                return None
            lines = [self._queue.popleft() for _ in range(n)]
            if self._room_waiters:
                self._cond.notify_all()  # imports waiting for room in the queue
            self._batch_ids += 1
            batch = Batch(self._batch_ids, self._taken + 1, "\n".join(lines).encode(), owner)
            self._inflight[batch.id] = batch
            self._taken += n
            return batch

    def _owns(self, batch: Batch, owner: str) -> bool:
        with self._cond:
            return batch.owner == owner

    def _release(self, batch: Batch, owner: str, *, resolved: bool, retry: bool) -> None:
        """End ``owner``'s work on a batch: resolved, held for retry, or left as is.

        Does nothing if ``owner`` no longer owns it (close() took it over).
        """
        with self._cond:
            if batch.owner != owner:
                return
            if resolved:
                batch.owner = None
                self._inflight.pop(batch.id, None)
                self._stalled_since = None
                if not self._held:
                    self._held_delay = 0.0
            elif retry:
                batch.owner = None
                if self._stalled_since is None:
                    self._stalled_since = time.monotonic()
                at = len(self._held)
                while at and self._held[at - 1].first > batch.first:
                    at -= 1
                self._held.insert(at, batch)  # oldest first, so nothing overtakes it
                # Not tied to the InfluxDB backoff (Retry-After can be 10 minutes): a
                # retry also tries the spool, which may work again much sooner.
                self._held_delay = min(
                    MAX_HELD_RETRY_SECONDS, self.max_retry_delay, max(1.0, self._held_delay * 2)
                )
                self._retry_held_at = time.monotonic() + self._held_delay
            # else: close() gives up on it; it stays in _inflight, unresolved.

    def _settle(
        self,
        batch: Batch,
        owner: str,
        *,
        deliver: bool,
        retry: bool,
        deadline: float | None = None,
    ) -> bool:
        """Deliver (if allowed) or spool a batch, then release it. True if resolved.

        Any exception still releases the batch, as unresolved.
        """
        resolved = False
        try:
            if deliver:
                outcome = self._try_deliver(batch.body, batch.line_count, deadline)
                resolved = outcome is not Outcome.RETRY
            if not resolved and self._owns(batch, owner):
                resolved = self._spool_put(batch.body, deadline)
        finally:
            self._release(batch, owner, resolved=resolved, retry=retry)
        return resolved

    def _spool_put(self, body: bytes, deadline: float | None = None) -> bool:
        """Spool a batch. False means it is not known to be on disk, so not safe."""
        if self.dry_run:
            return True  # dry runs never touch the real spool
        if not self.spool.enabled and self.spool.disabled_reason is None:
            return False  # no spool on purpose (--backfill): nothing to report
        try:
            # close() must not wait past its deadline behind a write stuck in the spool.
            timeout = None  # wait as long as it takes (no deadline, or keep_everything)
            if deadline is not None and deadline != float("inf"):
                timeout = deadline - time.monotonic()
            self.spool.put(body, timeout=timeout)
        except SpoolTooSmall as exc:
            self._note_spool_error(f"{exc}; raise spool_max_mb or lower batch_size")
            return False
        except OSError as exc:
            self._note_spool_error(str(exc))
            return False
        self._last_spool_error = None  # it works again: log the next problem anew
        return True

    def _retry_action(self) -> str:
        if self.spool.enabled and not self.dry_run:
            return "spooling and retrying"
        return "retrying"

    def _note_spool_error(self, detail: str) -> None:
        message = f"Could not write to the spool: {detail}"
        # Logged once per distinct problem: it alternates with the InfluxDB error
        # in last_error, so that cannot be what decides.
        if message != self._last_spool_error:
            logger.error("%s; keeping the batch in memory to retry", message)
        self._last_spool_error = message
        self.last_error = message

    # -- writer thread -------------------------------------------------------

    def _run(self) -> None:
        last_flush = time.monotonic()
        while not self._stop.is_set():
            with self._cond:
                now = time.monotonic()
                if self._held and now < self._retry_held_at:
                    # A batch is waiting to be retried and nothing newer may go first,
                    # so wait out its delay even if the queue is full. close() wakes us.
                    self._cond.wait(timeout=self._retry_held_at - now)
                    continue
                remaining = self.flush_interval - (now - last_flush)
                in_backoff = now < self._backoff_until
                # Work that can run now: a held batch whose delay is over, or more
                # spool backlog, but only outside the InfluxDB backoff: _cycle() does
                # not replay during it, so the backlog would never clear (a spin).
                busy = bool(self._held) or (self._backlog and not in_backoff)
                if not busy and len(self._queue) < self.batch_size and remaining > 0:
                    wait = remaining
                    if self._backlog:  # resume the replay as soon as the backoff ends
                        wait = min(wait, max(0.01, self._backoff_until - now))
                    self._cond.wait(timeout=wait)
                    if len(self._queue) < self.batch_size:
                        if time.monotonic() - last_flush < self.flush_interval:
                            continue  # woken early (close, or a submit below a batch)
            if self._stop.is_set():
                break
            last_flush = time.monotonic()
            try:
                self._cycle()
            except Exception:  # never let the writer thread die
                logger.exception("Unexpected writer error")

    def _cycle(self) -> None:
        if time.monotonic() >= self._backoff_until:
            self._drain_spool()
        while not self._stop.is_set():  # once stopping, close() takes over the queue
            batch = self._claim(WORKER)
            if batch is None:
                return
            # While Influx is down, spool. Otherwise send straight away, even with a
            # spool backlog: order does not matter, since every point carries its own
            # timestamp and rewriting a point is harmless.
            # Checked per batch: one failed send starts the backoff, and every batch
            # after it in this cycle goes to the spool without trying InfluxDB again.
            deliver = time.monotonic() >= self._backoff_until
            if self._settle(batch, WORKER, deliver=deliver, retry=True):
                continue
            # Held for retry: nothing newer goes first. _run() waits out the delay.
            return

    def _try_deliver(self, body: bytes, line_count: int, deadline: float | None) -> Outcome:
        """_deliver, with any unexpected error treated as a failed send (RETRY plus
        backoff), so the batch still goes to the spool and cannot block newer data."""
        try:
            return self._deliver(body, line_count, deadline)
        except Exception as exc:
            logger.exception("Unexpected error sending to InfluxDB")
            return self._record_retry(f"Unexpected error sending to InfluxDB: {exc!r}")

    def _drain_spool(self) -> None:
        """Replay the spool, for at most DRAIN_SLICE_SECONDS per cycle so new data
        keeps moving (and the queue never overflows) while a big backlog drains."""
        self._backlog = False
        if self.dry_run or not self.spool.enabled:
            return  # a dry run must leave spooled batches for the real service
        until = time.monotonic() + DRAIN_SLICE_SECONDS
        while not self._stop.is_set():
            if time.monotonic() >= until:
                self._backlog = True  # more next cycle, without waiting for a flush
                return
            item = self.spool.oldest()
            if item is None:
                return
            path, body = item
            if self._try_deliver(body, _line_count(body), None) is Outcome.RETRY:
                self.spool.replay_failed(path)
                return
            self.spool.remove(path)  # never raises: an undeletable file is logged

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

    def _create_database(self, deadline: float | None = None) -> bool:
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
                timeout=self._request_timeout(deadline),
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

    def _request_timeout(self, deadline: float | None) -> float:
        timeout = self.config.request_timeout_seconds
        if deadline is not None:
            timeout = min(timeout, max(0.1, deadline - time.monotonic()))
        return timeout

    def _deliver(self, body: bytes, line_count: int, deadline: float | None = None) -> Outcome:
        if deadline is not None and time.monotonic() >= deadline:
            return Outcome.RETRY  # out of time (close()): the caller spools it instead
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
                timeout=self._request_timeout(deadline),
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
            first = self._deliver(b"\n".join(lines[:mid]), mid, deadline)
            if first is Outcome.RETRY:
                return Outcome.RETRY
            return self._deliver(b"\n".join(lines[mid:]), len(lines) - mid, deadline)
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
            if (
                can_create
                and not self._database_create_attempted
                and self._create_database(deadline)
            ):
                return self._deliver(body, line_count, deadline)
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
        self._last_spool_error = None  # recovered: a later spool problem is logged anew
        self.lines_written += line_count
        self.batches_written += 1
        self.last_success = time.time()
        self._backoff = 0.0
        self._backoff_until = 0.0

    def _record_retry(self, message: str, retry_after: str | None = None) -> Outcome:
        self.write_errors += 1
        if message != self.last_error:
            logger.warning("%s; %s", message, self._retry_action())
        self.last_error = message
        self._backoff = min(MAX_BACKOFF_SECONDS, self.max_retry_delay, max(1.0, self._backoff * 2))
        delay = self._backoff
        if retry_after:
            try:
                # Retry-After is honoured up to 10 min, except under a lowered retry
                # ceiling: --backfill retries at least every max_retry_delay, even
                # if InfluxDB asks it to wait longer (documented).
                ceiling = (
                    self.max_retry_delay
                    if self.max_retry_delay < MAX_BACKOFF_SECONDS
                    else MAX_BACKOFF_SECONDS * 5
                )
                delay = min(ceiling, max(delay, float(retry_after)))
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
            "spool_batches_set_aside": self.spool.set_aside_batches,
            "queued_lines": self.queued(),
            "spool_files": files,
            "spool_bytes": size,
            "last_error": self.last_error,
            "last_success": self.last_success,
        }


def _line_count(body: bytes) -> int:
    return body.count(b"\n") + 1
