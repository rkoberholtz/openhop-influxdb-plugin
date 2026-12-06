"""Import the Repeater's stored history, then keep those series flowing.

The Repeater keeps, in SQLite (pruned after ``storage.retention.sqlite_cleanup_days``,
31 by default): every packet, every advert received, noise-floor samples and CRC
error events. Its RRD file keeps aggregated traffic for up to a year (1-minute
steps for 7 days, 5-minute for 30 days, hourly for 365 days).

Every importer is idempotent: points carry the original timestamps and stable
tags, so re-importing overwrites rather than duplicates.
"""

from __future__ import annotations

import math
import threading
import time
from collections.abc import Callable
from typing import Any

from ..lineprotocol import Point, seconds_to_ns
from ..repeater_api import RepeaterAPIError
from .base import (
    MAX_RECONNECT_BACKOFF,
    PollingWorker,
    StreamContext,
    fetch_page,
    submit_in_chunks,
    wait_for_writer,
    window_start,
)
from .packets import PacketStream

ADVERT_PAGE = 1000
NOISE_PAGE = 10000
CRC_LIMIT = 1_000_000
ALL_HOURS = 24 * 3650

# Repeater RRD archives: 1-minute steps for 7 days, 5-minute for 30, hourly for 365.
# rrdtool answers a fetch from the finest archive covering the whole range, and an
# archive's coverage is measured from its last update, so each tier starts an hour
# inside its archive (tiers overlap by that hour; rewriting a point is harmless).
RRD_MARGIN = 3600
RRD_TIERS = (  # (seconds back where the tier starts, seconds back where it ends)
    (7 * 86400 - RRD_MARGIN, 0),
    (30 * 86400 - RRD_MARGIN, 7 * 86400 - 2 * RRD_MARGIN),
    (365 * 86400 - RRD_MARGIN, 30 * 86400 - 2 * RRD_MARGIN),
)
RRD_LABELS = {60: "1m", 300: "5m", 3600: "1h"}
RRD_COUNTERS = {"rx_count", "tx_count", "drop_count"}


def _hours_since(since: float, now: float) -> int:
    """The Repeater's history endpoints take an ``hours`` window ending now."""
    if since <= 0:
        return ALL_HOURS
    return max(1, min(ALL_HOURS, math.ceil((now - since) / 3600) + 1))


def _num(value: Any) -> float | None:
    if isinstance(value, bool):
        return 1.0 if value else 0.0
    if isinstance(value, (int, float)) and math.isfinite(float(value)):
        return float(value)
    return None


def _ts(row: dict[str, Any]) -> float | None:
    return _num(row.get("timestamp"))


# -- adverts --------------------------------------------------------------------


def advert_received_point(row: dict[str, Any], *, include_locations: bool) -> Point | None:
    ts = _ts(row)
    pubkey = row.get("pubkey")
    if ts is None or not pubkey:
        return None
    fields: dict[str, Any] = {}
    for key in ("rssi", "snr", "route_type", "advert_count", "first_seen", "last_seen"):
        number = _num(row.get(key))
        if number is not None:
            fields[key] = number
    if include_locations:
        lat, lon = _num(row.get("latitude")), _num(row.get("longitude"))
        if lat is not None and lon is not None and not (lat == 0.0 and lon == 0.0):
            fields["latitude"], fields["longitude"] = lat, lon
    if isinstance(row.get("node_name"), str) and row["node_name"]:
        fields["node_name"] = row["node_name"]
    if not fields:
        fields["received"] = 1.0
    tags = {
        "pubkey": str(pubkey),
        "contact_type": str(row.get("contact_type") or "unknown"),
        "is_repeater": "true" if row.get("is_repeater") else "false",
        "zero_hop": "true" if row.get("zero_hop") else "false",
        "new_neighbor": "true" if row.get("is_new_neighbor") else "false",
    }
    return Point("openhop_advert_received", fields, tags, seconds_to_ns(ts))


def _contact_types(ctx: StreamContext) -> list[str]:
    """Advert history is queried per contact type; take the types the Repeater knows.

    The list comes from the Repeater's neighbor table, which is empty when that
    database read fails, so an empty list is checked like an empty page.
    """

    def fetch() -> list[str]:
        stats = ctx.api.get_raw("/api/stats")
        neighbors = stats.get("neighbors") if isinstance(stats, dict) else None
        types = {
            str(info["contact_type"])
            for info in (neighbors or {}).values()
            if isinstance(info, dict) and info.get("contact_type")
        }
        return sorted(types)

    return fetch_page(ctx, fetch)


def import_adverts(ctx: StreamContext, since: float) -> tuple[int, float]:
    now = time.time()
    hours = _hours_since(since, now)
    total, newest = 0, 0.0
    for contact_type in _contact_types(ctx):
        offset = 0
        previous = None  # fetches the previous page again, if it was full
        while not ctx.stop.is_set():
            wait_for_writer(ctx)

            def fetch(contact_type=contact_type, offset=offset) -> list:
                rows = ctx.api.get(
                    "/api/adverts_by_contact_type",
                    {
                        "contact_type": contact_type,
                        "hours": hours,
                        "limit": ADVERT_PAGE,
                        "offset": offset,
                    },
                )
                return rows if isinstance(rows, list) else []

            rows = [r for r in fetch_page(ctx, fetch, previous) if isinstance(r, dict)]
            points = []
            for row in rows:
                ts = _ts(row)
                if ts is None or ts < since:
                    continue
                point = advert_received_point(row, include_locations=ctx.config.include_locations)
                if point:
                    points.append(point)
                    newest = max(newest, ts)
            total += submit_in_chunks(ctx, points)
            oldest = min((_ts(r) or 0.0 for r in rows), default=0.0)
            if len(rows) < ADVERT_PAGE or oldest < since:
                break
            offset += ADVERT_PAGE
            previous = fetch
    return total, newest


# -- noise floor & CRC ---------------------------------------------------------------


def _radio_tag(row: dict[str, Any]) -> dict[str, str]:
    """Rows carry ``radio_id`` on a Repeater with two or more radios. As a tag it keeps
    radios apart, so samples taken at the same instant do not overwrite each other."""
    radio_id = row.get("radio_id")
    return {"radio_id": str(radio_id)} if radio_id not in (None, "") else {}


def import_noise_floor(ctx: StreamContext, since: float) -> tuple[int, float]:
    hours = _hours_since(since, time.time())
    total, newest, offset = 0, 0.0, 0
    previous = None  # fetches the previous page again, if it was full
    while not ctx.stop.is_set():
        wait_for_writer(ctx)

        def fetch(offset=offset) -> list:
            data = ctx.api.get(
                "/api/noise_floor_history", {"hours": hours, "limit": NOISE_PAGE, "offset": offset}
            )
            rows = data.get("history") if isinstance(data, dict) else None
            return rows if isinstance(rows, list) else []

        rows = [r for r in fetch_page(ctx, fetch, previous) if isinstance(r, dict)]
        points = []
        for row in rows:
            ts, value = _ts(row), _num(row.get("noise_floor_dbm"))
            if ts is None or value is None or ts < since:
                continue
            points.append(
                Point(
                    "openhop_noise_floor",
                    {"noise_floor_dbm": value},
                    _radio_tag(row),
                    seconds_to_ns(ts),
                )
            )
            newest = max(newest, ts)
        total += submit_in_chunks(ctx, points)
        if len(rows) < NOISE_PAGE:
            break
        offset += NOISE_PAGE
        previous = fetch
    return total, newest


def import_crc_errors(ctx: StreamContext, since: float) -> tuple[int, float]:
    hours = _hours_since(since, time.time())

    def fetch() -> list:
        data = ctx.api.get("/api/crc_error_history", {"hours": hours, "limit": CRC_LIMIT})
        rows = data.get("history") if isinstance(data, dict) else None
        return rows if isinstance(rows, list) else []

    points, newest = [], 0.0
    for row in fetch_page(ctx, fetch):
        ts = _ts(row) if isinstance(row, dict) else None
        if ts is None or ts < since:
            continue
        count = _num(row.get("count"))
        points.append(
            Point(
                "openhop_crc_error",
                {"count": 1.0 if count is None else count},
                _radio_tag(row),
                seconds_to_ns(ts),
            )
        )
        newest = max(newest, ts)
    return submit_in_chunks(ctx, points), newest


# -- RRD -------------------------------------------------------------------------------


def rrd_resolution(data: dict[str, Any]) -> str:
    """Label from the step the Repeater actually returned, not the one requested."""
    step = _num(data.get("step"))
    if step is None:
        return "unknown"
    return RRD_LABELS.get(int(step), f"{int(step)}s")


def rrd_points(data: dict[str, Any], since: float) -> list[Point]:
    resolution = rrd_resolution(data)
    timestamps = data.get("timestamps")
    if not isinstance(timestamps, list):
        return []
    series: dict[str, list[Any]] = {}
    for name, values in (data.get("metrics") or {}).items():
        if isinstance(values, list):
            series[f"{name}_per_second" if name in RRD_COUNTERS else name] = values
    for name, values in (data.get("packet_types") or {}).items():
        if isinstance(values, list):
            series[f"{name}_per_second"] = values  # RRD COUNTERs are fetched as rates
    points = []
    for i, ts in enumerate(timestamps):
        ts_num = _num(ts)
        if ts_num is None or ts_num < since:
            continue
        fields = {}
        for name, values in series.items():
            value = _num(values[i]) if i < len(values) else None
            if value is not None:
                fields[name] = value
        if fields:
            points.append(
                Point("openhop_rrd", fields, {"resolution": resolution}, int(ts_num) * 10**9)
            )
    return points


def import_rrd(ctx: StreamContext, since: float) -> int:
    """Import RRD aggregates, each tier at its native resolution."""
    now = int(time.time())
    total = 0
    for back_start, back_end in RRD_TIERS:
        start, end = now - back_start, now - back_end
        if end <= since or ctx.stop.is_set():
            continue
        start = max(start, int(since))
        wait_for_writer(ctx)
        data = ctx.api.get(
            "/api/rrd_data", {"start_time": start, "end_time": end, "resolution": "average"}
        )
        if not isinstance(data, dict):
            continue
        if data.get("data_source", "rrd") != "rrd":
            # No RRD on this Repeater; its SQLite fallback duplicates the packet import.
            ctx.status.error(
                "history", "RRD not available on this Repeater; skipped", state="running"
            )
            return total
        total += submit_in_chunks(ctx, rrd_points(data, since))
    return total


# -- orchestration -----------------------------------------------------------------

Importer = Callable[[StreamContext, float], "tuple[int, float]"]
INCREMENTAL: tuple[tuple[str, Importer], ...] = (
    ("adverts", import_adverts),
    ("noise_floor", import_noise_floor),
    ("crc_errors", import_crc_errors),
)
RRD_STATE_KEY = "history_rrd_imported"


def cursor_key(name: str) -> str:
    return f"history_{name}_last_timestamp"


def run_backfill(
    ctx: StreamContext, hours: int | None, log, only: set[str] | None = None
) -> dict[str, int]:
    """Manual re-import of everything stored in the last ``hours`` (None = all).

    Returns rows imported per source, or -1 for a source that failed (and is worth
    retrying). A source this Repeater does not have (HTTP 404) counts 0, not a
    failure. ``only`` limits the run to those sources. Resume cursors are left
    untouched; the running streams keep their own.
    """
    since = window_start(hours, time.time())
    counts: dict[str, int] = {}
    if since is None:
        return counts
    log.info("Importing Repeater history (%s)", "all" if hours is None else f"{hours} h")
    steps: list[tuple[str, Callable[[], int]]] = [
        ("packets", lambda: PacketStream(ctx).backfill(since=since)),
        *[(name, (lambda fn=fn: fn(ctx, since)[0])) for name, fn in INCREMENTAL],
        ("rrd", lambda: import_rrd(ctx, since)),
    ]
    for name, step in steps:
        if ctx.stop.is_set():
            break
        if only is not None and name not in only:
            continue
        try:
            counts[name] = step()
        except RepeaterAPIError as exc:
            if exc.status == 404:
                log.info("History import of %s skipped: not available on this Repeater", name)
                counts[name] = 0
            else:
                log.warning("History import of %s failed: %s", name, exc)
                counts[name] = -1
        except Exception:  # unexpected data from the Repeater: fail this source only
            log.exception("History import of %s failed", name)
            counts[name] = -1
    log.info("History import finished: %s", ", ".join(f"{k}={v}" for k, v in counts.items()))
    return counts


class HistoryStream(PollingWorker):
    """Imports stored adverts, noise floor and CRC history on first start (and the
    RRD archive once), then fetches new rows every ``snapshot_interval_seconds``."""

    stream_name = "history"

    def __init__(self, ctx: StreamContext):
        super().__init__(ctx)
        self.interval_seconds = ctx.config.snapshot_interval_seconds

    def poll(self) -> int:
        ctx, total = self.ctx, 0
        self.failed_sources: list[str] = []
        initial = window_start(ctx.config.initial_backfill_hours, time.time())
        for name, importer in INCREMENTAL:
            if ctx.stop.is_set():
                break
            key = cursor_key(name)
            since = ctx.state.get(key)
            first = since is None
            if first:
                if initial is None:
                    ctx.state.set(key, time.time())  # history import disabled
                    continue
                since = initial
            try:
                count, newest = importer(ctx, since)
            except RepeaterAPIError as exc:
                # Keep the other sources going. A missing endpoint (older Repeaters)
                # is expected; anything else is a real failure, retried next poll.
                if exc.status == 404:
                    self.log.debug("history %s skipped: %s", name, exc)
                else:
                    self.log.warning("history %s failed, will retry: %s", name, exc)
                    self.failed_sources.append(name)
                    ctx.status.error(self.stream_name, f"{name}: {exc}", state="running")
                continue
            if ctx.stop.is_set():
                break
            # Advance only after the whole window shipped; inclusive next time. On
            # disk it moves once the writer has delivered or spooled those points.
            ctx.state.set(key, max(newest, since), after=ctx.writer.ticket())
            total += count
            if first and count:
                self.log.info("Imported %d stored %s rows", count, name)

        if initial is not None and not ctx.state.get(RRD_STATE_KEY) and not ctx.stop.is_set():
            try:
                count = import_rrd(ctx, initial)
            except RepeaterAPIError as exc:
                if exc.status != 404:
                    # Transient (or server-side) failure: try again next poll.
                    self.log.warning("RRD history import failed, will retry: %s", exc)
                    self.failed_sources.append("rrd")
                    ctx.state.save()
                    return total
                self.log.info("RRD history not available on this Repeater: %s", exc)
                count = 0
            if not ctx.stop.is_set():
                ctx.state.set(RRD_STATE_KEY, True, after=ctx.writer.ticket())
                total += count
                if count:
                    self.log.info("Imported %d RRD history points", count)
        ctx.state.save()
        return total


class BackfillRequestWorker(threading.Thread):
    """Runs a manual history import when ``backfill_request_id`` changes.

    Lets users without shell access trigger a re-import from the Repeater's
    plugin Settings dialog: set a new id and save with restart.
    """

    stream_name = "backfill"
    STATE_KEY = "backfill_request_done"

    def __init__(self, ctx: StreamContext, log):
        super().__init__(name="stream-backfill", daemon=True)
        self.ctx = ctx
        self.log = log
        ctx.status.stream(self.stream_name)

    @classmethod
    def pending(cls, ctx: StreamContext) -> bool:
        request = ctx.config.backfill_request_id
        return bool(request) and ctx.state.get(cls.STATE_KEY) != request

    def interrupt(self) -> None:
        pass

    MAX_ATTEMPTS = 5
    RETRY_BACKOFF = 5.0

    def run(self) -> None:
        backoff = self.RETRY_BACKOFF
        status = self.ctx.status
        totals: dict[str, int] = {}
        failed: set[str] | None = None  # None: every source
        for attempt in range(1, self.MAX_ATTEMPTS + 1):
            status.ok(self.stream_name, state="importing")
            counts = run_backfill(self.ctx, self.ctx.config.backfill_hours, self.log, failed)
            if self.ctx.stop.is_set():
                return
            totals.update({k: v for k, v in counts.items() if v >= 0})
            failed = {name for name, count in counts.items() if count < 0}
            if not failed:
                break
            if attempt == self.MAX_ATTEMPTS:
                break
            # Retry only what failed: a source that worked is not imported again.
            status.error(self.stream_name, f"failed: {', '.join(sorted(failed))}; retrying those")
            if self.ctx.stop.wait(backoff):
                return
            backoff = min(MAX_RECONNECT_BACKOFF * 5, backoff * 2)
        # Done, even if a source kept failing: retrying a whole import forever loads
        # the Repeater and InfluxDB. A new backfill_request_id runs it again.
        self.ctx.state.set(
            self.STATE_KEY,
            self.ctx.config.backfill_request_id,
            after=self.ctx.writer.ticket(),
        )
        save_backoff = 5.0
        while not self.ctx.state.save():
            # The import ran; only the "done" mark is not on disk yet. Retry, and
            # if the process stops first, the next start imports again: harmless.
            status.error(self.stream_name, "imported, but could not save state; retrying")
            if self.ctx.stop.wait(save_backoff):
                return
            save_backoff = min(MAX_RECONNECT_BACKOFF, save_backoff * 2)
        if failed:
            message = (
                f"gave up on {', '.join(sorted(failed))} after {self.MAX_ATTEMPTS} attempts; "
                "set a new backfill_request_id to try again"
            )
            self.log.error("History import %s", message)
            status.error(self.stream_name, message, state="done")
        else:
            status.ok(self.stream_name, sum(totals.values()), state="done")
