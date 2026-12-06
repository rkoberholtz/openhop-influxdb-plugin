from __future__ import annotations

import argparse
import contextlib
import errno
import json
import logging
import os
import signal
import sys
import threading
import time
from pathlib import Path

from . import __version__
from .config import ConfigError, PluginConfig, load_config, parse_hours, redact_url
from .lineprotocol import Point, now_ns
from .repeater_api import RepeaterAPI, RepeaterAPIError, resolve_repeater_tag
from .spool import Spool
from .state import PersistentState
from .status import Status, write_runtime_json
from .streams.base import StreamContext, StreamWorker
from .streams.history import BackfillRequestWorker, HistoryStream, run_backfill
from .streams.logs import LogStream
from .streams.metrics import MetricsStream
from .streams.packets import PacketStream
from .streams.snapshots import SnapshotStream
from .writer import InfluxWriter

logger = logging.getLogger("openhop_influxdb")

STATUS_INTERVAL = 15.0
SHUTDOWN_BUDGET = 4.0  # the plugin manager sends SIGKILL after ~5 s
TAG_PROBE_TIMEOUT = 3.0  # the first startup probe is short, so an early SIGTERM is prompt
CLI_REPEATER_WAIT_SECONDS = 60.0  # --once/--backfill give up on the Repeater after this
BACKFILL_GIVE_UP_SECONDS = 60.0  # --backfill stops when nothing can be saved this long
BACKFILL_MAX_RETRY_DELAY = 5.0  # ...and retries at least this often meanwhile


LOCK_RETRY_SECONDS = 2.0


def lock_data_dir(data_dir: Path):
    """Take the data directory (spool and state) for this process alone.

    Returns (open lock file to keep for the life of the process, None), or
    (None, why not) if another process holds it or the lock file cannot be opened.
    """
    try:
        import fcntl
    except ImportError:  # not POSIX: no locking
        return contextlib.nullcontext(), None
    path = data_dir / ".lock"
    try:
        # Writable where possible (NFS needs it for an exclusive lock); read-only
        # still works locally, for example on a lock file another user made.
        fd = os.open(path, os.O_RDWR | os.O_CREAT, 0o644)
    except PermissionError:
        try:
            fd = os.open(path, os.O_RDONLY)
        except OSError as exc:
            return None, f"cannot open {path} ({exc}); check its owner and mode"
    except OSError as exc:
        return None, f"cannot open {path} ({exc}); check its owner and mode"
    try:
        handle = os.fdopen(fd, "rb")  # fails if the path is a directory
    except OSError as exc:
        os.close(fd)
        return None, f"cannot open {path} ({exc}); check its owner and mode"
    try:
        fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError as exc:
        if exc.errno in (errno.EWOULDBLOCK, errno.EAGAIN, errno.EACCES):
            handle.close()
            return None, (
                "another openhop-influxdb process is using this data directory "
                "(--backfill can run alongside the service)"
            )
        # Locking is not supported here (some network, FUSE and container
        # mounts): run without it, as before the lock existed.
        logger.warning("Cannot lock %s (%s); running without the lock", path, exc)
    return handle, None


def wait_for_lock(data_dir: Path, stop: threading.Event):
    """The service waits for the data directory (for example while the previous
    process is still shutting down) instead of giving up. Returns the lock, or
    None if stopped first. runtime.json is left to whoever holds the lock."""
    reported = None
    while not stop.is_set():
        lock, problem = lock_data_dir(data_dir)
        if lock is not None:
            if reported:
                logger.info("Data directory is free now; starting")
            return lock
        if problem != reported:
            logger.error("Waiting to start: %s", problem)
            reported = problem
            if problem.startswith("cannot open"):  # no other owner: report it ourselves
                try:
                    write_runtime_json(
                        data_dir,
                        {"updated_at": time.time(), "message": problem, "streams": {}},
                    )
                except OSError:
                    pass
        stop.wait(LOCK_RETRY_SECONDS)
    return None


def data_dir_from_env(override: str | None) -> Path:
    raw = override or os.environ.get("OPENHOP_PLUGIN_DATA") or "./devdata"
    path = Path(raw).expanduser()
    path.mkdir(parents=True, exist_ok=True)
    return path


def parse_args(argv: list[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="openhop-influxdb",
        description="Push openHop Repeater telemetry to InfluxDB.",
    )
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    parser.add_argument("--data-dir", help="plugin data directory (default: $OPENHOP_PLUGIN_DATA)")
    parser.add_argument("--check-config", action="store_true", help="validate config and exit")
    parser.add_argument(
        "--once",
        action="store_true",
        help="collect metrics + snapshots once (and backfill packets), flush, and exit",
    )
    parser.add_argument(
        "--backfill",
        nargs="?",
        const="all",
        metavar="HOURS|all",
        help="import all stored Repeater history (or the last HOURS), flush, and exit",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="print line protocol to stdout instead of writing to InfluxDB",
    )
    parser.add_argument("--verbose", "-v", action="store_true", help="debug logging")
    return parser.parse_args(argv)


def idle_until_stopped(stop: threading.Event, data_dir: Path, message: str) -> int:
    """Stay alive (so the manager does not crash-loop) while reporting the problem."""
    logger.error(message)
    payload = {"updated_at": time.time(), "message": message, "streams": {}}
    while not stop.is_set():
        try:
            write_runtime_json(data_dir, payload)
        except OSError:
            pass
        stop.wait(60)
    return 0


def wait_for_repeater_tag(
    api: RepeaterAPI,
    config: PluginConfig,
    stop: threading.Event,
    give_up_after: float | None = None,
) -> str | None:
    """The repeater tag, once /api/stats answers. None if ``give_up_after`` seconds
    pass first (CLI runs), or if stopped."""
    if config.repeater_tag:
        return config.repeater_tag
    started = time.monotonic()
    backoff = 2.0
    timeout = min(api.timeout, TAG_PROBE_TIMEOUT)  # first try short: SIGTERM stays prompt
    while not stop.is_set():
        try:
            stats = api.get_raw("/api/stats", timeout=timeout)
            if isinstance(stats, dict):
                return resolve_repeater_tag(stats)
        except RepeaterAPIError as exc:
            logger.warning("Waiting for Repeater API: %s", exc)
        timeout = api.timeout  # a slow Repeater gets the configured time after that
        wait = backoff
        if give_up_after is not None:
            left = give_up_after - (time.monotonic() - started)
            if left <= 0:
                return None
            wait = min(wait, left)
            timeout = max(0.1, min(timeout, left))  # never probe past the deadline
        stop.wait(wait)
        backoff = min(60.0, backoff * 2)
    return None


def exporter_points(writer: InfluxWriter, status: Status) -> list[Point]:
    ts = now_ns()
    stats = writer.stats()
    points = [
        Point(
            "openhop_exporter",
            {
                key: float(stats[key])
                for key in (
                    "lines_written",
                    "batches_written",
                    "write_errors",
                    "lines_rejected",
                    "lines_dropped_queue",
                    "queued_lines",
                    "spool_files",
                    "spool_bytes",
                )
            },
            {"stream": "writer"},
            ts,
        )
    ]
    for name, s in status.snapshot()["streams"].items():
        points.append(
            Point(
                "openhop_exporter",
                {
                    "items": float(s["items"]),
                    "errors": float(s["errors"]),
                    "connected": bool(s["connected"]),
                },
                {"stream": name},
                ts,
            )
        )
    return points


def build_streams(ctx: StreamContext, *, once: bool) -> list[StreamWorker]:
    cfg = ctx.config
    streams: list[StreamWorker] = []
    if cfg.stream_metrics:
        streams.append(MetricsStream(ctx))
    if cfg.stream_snapshots:
        streams.append(SnapshotStream(ctx))
    if cfg.stream_history:
        streams.append(HistoryStream(ctx))
    if not once:
        if cfg.stream_packets:
            streams.append(PacketStream(ctx))
        if cfg.stream_logs:
            streams.append(LogStream(ctx))
    return streams


def run_once(ctx: StreamContext) -> int:
    cfg = ctx.config
    total = 0
    failures = 0
    if cfg.stream_metrics:
        try:
            total += MetricsStream(ctx).poll()
        except Exception as exc:
            failures += 1
            logger.error("metrics: %s", exc)
    if cfg.stream_snapshots:
        try:
            total += SnapshotStream(ctx).poll()
        except Exception as exc:
            failures += 1
            logger.error("snapshots: %s", exc)
    if cfg.stream_history:
        try:
            history = HistoryStream(ctx)
            total += history.poll()
            failures += len(history.failed_sources)  # each logged as it failed
        except Exception as exc:
            failures += 1
            logger.error("history: %s", exc)
    if cfg.stream_packets:
        try:
            total += PacketStream(ctx).backfill()
        except Exception as exc:
            failures += 1
            logger.error("packets backfill: %s", exc)
    logger.info("Collected %d points", total)
    return 1 if failures else 0


def run_backfill_cli(ctx: StreamContext, hours: int | None) -> int:
    """--backfill: import, deliver, exit. No spool and no cursors: what cannot be
    delivered is reported (exit 1) for the user to run again."""
    writer, stop = ctx.writer, ctx.stop
    # Retry often enough that a short InfluxDB outage is outlasted, not given up on.
    writer.max_retry_delay = BACKFILL_MAX_RETRY_DELAY
    rejected_before = writer.lines_rejected
    result: dict[str, dict[str, int]] = {}

    def run() -> None:
        try:
            result["counts"] = run_backfill(ctx, hours, logger)
        except Exception:  # reported as a failed run (no counts): exit 1
            logger.exception("History import failed")

    importer = threading.Thread(target=run, name="backfill", daemon=True)
    writer.start()
    importer.start()
    gave_up = False
    while importer.is_alive():
        importer.join(1.0)
        if not gave_up and writer.stalled_for() > BACKFILL_GIVE_UP_SECONDS:
            gave_up = True
            logger.error(
                "InfluxDB has accepted nothing for %.0f s; stopping the import",
                BACKFILL_GIVE_UP_SECONDS,
            )
            stop.set()  # the import loops and the writer's waits all watch this
    # Let the writer deliver what is queued (retrying through brief InfluxDB
    # errors) before closing; give up only on the same rule as during the import.
    while writer.durable() < writer.ticket() and not stop.is_set():
        if writer.stalled_for() > BACKFILL_GIVE_UP_SECONDS:
            logger.error(
                "InfluxDB has accepted nothing for %.0f s; giving up", BACKFILL_GIVE_UP_SECONDS
            )
            break
        stop.wait(0.2)
    writer.close(timeout=ctx.config.request_timeout_seconds + 30)
    counts = result.get("counts")
    failed = counts is None or any(count < 0 for count in counts.values())
    lost = writer.unwritten_lines()
    if lost:
        logger.error("%d imported lines were not written to InfluxDB; run --backfill again", lost)
    rejected = writer.lines_rejected - rejected_before
    if rejected:
        logger.error("InfluxDB rejected %d imported lines (see the errors above)", rejected)
    return 1 if failed or lost or rejected or stop.is_set() else 0


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        stream=sys.stderr if args.dry_run else sys.stdout,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    data_dir = data_dir_from_env(args.data_dir)

    stop = threading.Event()

    def handle_signal(signum, _frame):
        logger.info("Received signal %s; shutting down", signum)
        stop.set()

    signal.signal(signal.SIGTERM, handle_signal)
    signal.signal(signal.SIGINT, handle_signal)

    cli = args.once or args.backfill is not None  # a run that ends, not the service
    hours = None
    if args.backfill is not None:
        try:
            hours = parse_hours(args.backfill, "--backfill")
        except ConfigError as exc:
            print(exc, file=sys.stderr)
            return 2

    try:
        config = load_config(data_dir)
    except ConfigError as exc:
        if args.check_config or cli or args.dry_run:
            print(f"config error: {exc}", file=sys.stderr)
            return 2
        return idle_until_stopped(stop, data_dir, f"Invalid config.json: {exc}")

    if args.check_config:
        print(json.dumps(config.redacted(), indent=2))
        if not config.influx_configured:
            print("warning: influx_url is empty; nothing will be written", file=sys.stderr)
        return 0

    if not config.influx_configured and not args.dry_run:
        message = (
            "influx_url is not set; open Plugins → InfluxDB Exporter → Settings to configure it"
        )
        if cli:
            print(message, file=sys.stderr)
            return 2
        return idle_until_stopped(stop, data_dir, message)

    # The service and --once own the spool and state; one process at a time.
    # --backfill and --dry-run touch neither, so they may run alongside.
    owns_data = not args.dry_run and args.backfill is None
    lock = contextlib.nullcontext()
    if owns_data and cli:  # --once: report and exit
        lock, problem = lock_data_dir(data_dir)
        if lock is None:
            print(problem, file=sys.stderr)
            return 2
    elif owns_data:  # the service: wait for the directory to be free
        lock = wait_for_lock(data_dir, stop)
        if lock is None:
            return 0

    logger.info("openhop-influxdb %s starting (data dir %s)", __version__, data_dir)
    status = Status()
    api = RepeaterAPI(config)
    # --backfill and --dry-run never use the service's spool (spool size 0: disabled).
    spool = Spool(
        data_dir / "spool",
        config.spool_max_mb * 1024 * 1024 if owns_data else 0,
        disabled_reason="spool_max_mb is 0" if owns_data else None,  # None: off on purpose
    )
    writer = InfluxWriter(config, spool, dry_run=args.dry_run)
    # Dry runs ship nothing and manual backfills leave cursors to the service.
    state = PersistentState(
        data_dir / "state-influxdb.json", readonly=args.dry_run or args.backfill is not None
    )
    state.durable = writer.durable
    ctx = StreamContext(config, api, writer, status, state, data_dir, stop)

    status.message = "waiting for Repeater API"
    tag = wait_for_repeater_tag(
        api, config, stop, give_up_after=CLI_REPEATER_WAIT_SECONDS if cli else None
    )
    if stop.is_set():  # stopped during startup: start nothing
        return 1 if cli else 0  # a CLI run that did not finish is not a success
    if tag is None:  # only CLI runs give up
        logger.error(
            "The Repeater API at %s did not answer within %.0f s",
            redact_url(config.repeater_url),
            CLI_REPEATER_WAIT_SECONDS,
        )
        return 1
    writer.default_tags = {"repeater": tag}
    status.repeater_tag = tag
    logger.info("Tagging all points with repeater=%s", tag)

    if args.backfill is not None:
        return run_backfill_cli(ctx, hours)

    if args.once:
        writer.start()
        code = run_once(ctx)
        writer.close(timeout=config.request_timeout_seconds + 5)
        if not state.save():
            return 1  # the cursors did not reach the disk; the next run repeats work
        return 1 if stop.is_set() else code  # interrupted: not a complete run

    writer.start()
    streams = build_streams(ctx, once=False)
    if BackfillRequestWorker.pending(ctx):
        logger.info("backfill_request_id %r is new; importing history", config.backfill_request_id)
        streams.append(BackfillRequestWorker(ctx, logger))
    for stream in streams:
        stream.start()
    status.message = "running"
    logger.info("Streams started: %s", ", ".join(s.stream_name for s in streams) or "none")

    while not stop.is_set():
        try:
            writer.submit(exporter_points(writer, status))
            if owns_data:  # a dry run leaves runtime.json to the real service
                write_runtime_json(
                    data_dir,
                    status.snapshot(
                        {"writer": writer.stats(), "state_problem": state.load_problem}
                    ),
                )
        except Exception:
            logger.exception("Failed to update runtime status")
        stop.wait(STATUS_INTERVAL)

    deadline = time.monotonic() + SHUTDOWN_BUDGET
    for stream in streams:
        stream.interrupt()
    for stream in streams:
        stream.join(timeout=max(0.05, (deadline - time.monotonic()) / 2))
    writer.close(timeout=max(0.5, deadline - time.monotonic()))
    saved = state.save()
    status.message = "stopped"
    try:
        if owns_data:
            write_runtime_json(
                data_dir,
                status.snapshot({"writer": writer.stats(), "state_problem": state.load_problem}),
            )
    except OSError:
        pass
    api.close()
    logger.info("Stopped")
    return 0 if saved else 1


if __name__ == "__main__":
    sys.exit(main())
