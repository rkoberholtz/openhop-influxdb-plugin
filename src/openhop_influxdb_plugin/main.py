from __future__ import annotations

import argparse
import json
import logging
import os
import signal
import sys
import threading
import time
from pathlib import Path

from . import __version__
from .config import ConfigError, PluginConfig, load_config, parse_hours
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


def wait_for_repeater_tag(api: RepeaterAPI, config: PluginConfig, stop: threading.Event) -> str:
    if config.repeater_tag:
        return config.repeater_tag
    backoff = 2.0
    while not stop.is_set():
        try:
            stats = api.get_raw("/api/stats")
            if isinstance(stats, dict):
                return resolve_repeater_tag(stats)
        except RepeaterAPIError as exc:
            logger.warning("Waiting for Repeater API: %s", exc)
        stop.wait(backoff)
        backoff = min(60.0, backoff * 2)
    return "repeater"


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
            total += HistoryStream(ctx).poll()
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

    try:
        config = load_config(data_dir)
    except ConfigError as exc:
        if args.check_config:
            print(f"config error: {exc}", file=sys.stderr)
            return 2
        return idle_until_stopped(stop, data_dir, f"Invalid config.json: {exc}")

    if args.check_config:
        print(json.dumps(config.redacted(), indent=2))
        if not config.influx_configured:
            print("warning: influx_url is empty; nothing will be written", file=sys.stderr)
        return 0

    if not config.influx_configured and not args.dry_run:
        return idle_until_stopped(
            stop,
            data_dir,
            "influx_url is not set; open Plugins → InfluxDB Exporter → Settings to configure it",
        )

    logger.info("openhop-influxdb %s starting (data dir %s)", __version__, data_dir)
    status = Status()
    api = RepeaterAPI(config)
    spool = Spool(data_dir / "spool", config.spool_max_mb * 1024 * 1024)
    writer = InfluxWriter(config, spool, dry_run=args.dry_run)
    # Dry runs ship nothing and manual backfills leave cursors to the service.
    state = PersistentState(
        data_dir / "state-influxdb.json", readonly=args.dry_run or args.backfill is not None
    )
    state.durable = writer.durable
    ctx = StreamContext(config, api, writer, status, state, data_dir, stop)

    status.message = "waiting for Repeater API"
    tag = wait_for_repeater_tag(api, config, stop)
    writer.default_tags = {"repeater": tag}
    status.repeater_tag = tag
    logger.info("Tagging all points with repeater=%s", tag)

    if args.backfill is not None:
        try:
            hours = parse_hours(args.backfill, "--backfill")
        except ConfigError as exc:
            print(exc, file=sys.stderr)
            return 2
        writer.start()
        counts = run_backfill(ctx, hours, logger)
        # No cursors to fall back on here: keep (spool) everything, however long.
        writer.close(timeout=config.request_timeout_seconds + 30, keep_everything=True)
        failed = [name for name, count in counts.items() if count < 0]
        if writer.stats()["spool_files"]:
            logger.warning("Some data could not be written yet and is spooled for the service")
        lost = writer.ticket() - writer.durable()
        if lost:
            logger.error(
                "%d imported lines could be neither written nor spooled; run --backfill again",
                lost,
            )
        return 1 if failed or lost or stop.is_set() else 0

    if args.once:
        writer.start()
        code = run_once(ctx)
        writer.close(timeout=config.request_timeout_seconds + 5)
        if not state.save():
            return 1  # the cursors did not reach the disk; the next run repeats work
        return code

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
            write_runtime_json(data_dir, status.snapshot({"writer": writer.stats()}))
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
        write_runtime_json(data_dir, status.snapshot({"writer": writer.stats()}))
    except OSError:
        pass
    api.close()
    logger.info("Stopped")
    return 0 if saved else 1


if __name__ == "__main__":
    sys.exit(main())
