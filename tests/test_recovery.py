"""Crash/restart recovery: resume cursors only reach disk once their data is safe."""

import json
import os
import subprocess
import sys
import threading

from openhop_influxdb_plugin.repeater_api import RepeaterAPI
from openhop_influxdb_plugin.spool import Spool
from openhop_influxdb_plugin.state import PersistentState
from openhop_influxdb_plugin.status import Status
from openhop_influxdb_plugin.streams.base import StreamContext
from openhop_influxdb_plugin.streams.history import HistoryStream, cursor_key, import_crc_errors
from openhop_influxdb_plugin.streams.packets import STATE_KEY, PacketStream
from openhop_influxdb_plugin.writer import InfluxWriter

from .conftest import PACKETS, unwritable_spool


def _process(make_config, repeater, influx, tmp_path):
    """One plugin process: real writer, spool and state file, as main() wires them."""
    cfg = make_config(repeater_url=repeater.url, influx_url=influx.url)
    writer = InfluxWriter(cfg, Spool(tmp_path / "spool", 10 * 1024 * 1024))
    state = PersistentState(tmp_path / "state-influxdb.json")
    state.durable = writer.durable
    return StreamContext(
        cfg, RepeaterAPI(cfg), writer, Status(), state, tmp_path, threading.Event()
    )


def _on_disk(tmp_path) -> dict:
    path = tmp_path / "state-influxdb.json"
    return json.loads(path.read_text()) if path.exists() else {}


def test_packet_cursor_not_persisted_before_delivery(make_config, repeater, influx, tmp_path):
    first = _process(make_config, repeater, influx, tmp_path)
    assert PacketStream(first).backfill() == len(PACKETS)
    first.state.save()
    # The points are only in the writer's memory queue; a crash now loses them...
    assert STATE_KEY not in _on_disk(tmp_path)

    # ...so the restarted process imports them again rather than skipping them.
    second = _process(make_config, repeater, influx, tmp_path)
    stream = PacketStream(second)
    assert stream.last_ts is None
    assert stream.backfill() == len(PACKETS)
    second.writer._cycle()
    second.state.save()
    assert _on_disk(tmp_path)[STATE_KEY] == max(p["timestamp"] for p in PACKETS)
    assert len([line for line in influx.lines if line.startswith("openhop_packet,")]) == len(
        PACKETS
    )


def test_spooled_points_count_as_safe(make_config, repeater, influx, tmp_path):
    ctx = _process(make_config, repeater, influx, tmp_path)
    influx.responses = [503]
    PacketStream(ctx).backfill()
    ctx.writer._cycle()  # InfluxDB is down: the batch goes to the on-disk spool
    assert ctx.writer.spool.stats()[0] == 1
    ctx.state.save()
    assert STATE_KEY in _on_disk(tmp_path)


def test_history_cursors_wait_for_delivery(make_config, repeater, influx, tmp_path):
    first = _process(make_config, repeater, influx, tmp_path)
    assert HistoryStream(first).poll() > 0  # saves state at the end of each poll
    assert not any(k.startswith("history_") for k in _on_disk(tmp_path))

    second = _process(make_config, repeater, influx, tmp_path)
    assert second.state.get(cursor_key("noise_floor")) is None
    HistoryStream(second).poll()
    second.writer._cycle()
    second.state.save()
    saved = _on_disk(tmp_path)
    assert cursor_key("noise_floor") in saved and cursor_key("crc_errors") in saved


def test_live_cursor_commits_up_to_what_was_delivered(make_config, repeater, influx, tmp_path):
    ctx = _process(make_config, repeater, influx, tmp_path)
    stream = PacketStream(ctx)
    older, newer = sorted(PACKETS, key=lambda p: p["timestamp"])[-2:]
    stream._emit([older])
    ctx.writer._cycle()  # delivered
    stream._emit([newer])  # still queued
    ctx.state.save()
    assert _on_disk(tmp_path)[STATE_KEY] == older["timestamp"]


# A second plugin process: same wiring as _process(), sharing only the files on disk.
_RESTART = """
import json, sys, threading
from pathlib import Path
from openhop_influxdb_plugin.config import parse_config
from openhop_influxdb_plugin.repeater_api import RepeaterAPI
from openhop_influxdb_plugin.spool import Spool
from openhop_influxdb_plugin.state import PersistentState
from openhop_influxdb_plugin.status import Status
from openhop_influxdb_plugin.streams.base import StreamContext
from openhop_influxdb_plugin.streams.packets import PacketStream
from openhop_influxdb_plugin.writer import InfluxWriter

repeater_url, influx_url, home = sys.argv[1], sys.argv[2], Path(sys.argv[3])
cfg = parse_config({"repeater_url": repeater_url, "influx_url": influx_url,
                    "influx_org": "org", "influx_token": "itok",
                    "repeater_api_token": "secret-token"})
writer = InfluxWriter(cfg, Spool(home / "spool", 10 * 1024 * 1024))
state = PersistentState(home / "state-influxdb.json")
state.durable = writer.durable
ctx = StreamContext(cfg, RepeaterAPI(cfg), writer, Status(), state, home, threading.Event())
fetched = PacketStream(ctx).backfill()
writer.close()
state.save()
print(json.dumps({"fetched": fetched, "durable": writer.durable(), "ticket": writer.ticket()}))
"""


def test_failed_spool_write_does_not_advance_cursor(make_config, repeater, influx, tmp_path):
    """InfluxDB down and the spool unwritable: nothing is safe, so nothing is skipped."""
    first = _process(make_config, repeater, influx, tmp_path)
    spool_dir = tmp_path / "spool"
    influx.responses = [503] * 10
    assert PacketStream(first).backfill() == len(PACKETS)
    with unwritable_spool(spool_dir):  # spool writes now raise OSError
        first.writer._cycle()  # Influx 503, then the spool write fails
        assert first.writer.durable() == 0 < first.writer.ticket()
        first.writer.close(timeout=0.5)  # shutdown retries the spool and fails again
        assert first.writer.durable() == 0
        assert first.writer.spool.stats()[0] == 0
        assert "spool" in first.writer.last_error
        first.state.save()
        assert STATE_KEY not in _on_disk(tmp_path)
    assert not list(spool_dir.iterdir())  # no stray .tmp files

    # Restart in a separate process: every undelivered packet is fetched again.
    influx.responses = []
    env = {**os.environ, "PYTHONPATH": os.pathsep.join(sys.path)}
    out = subprocess.run(
        [sys.executable, "-c", _RESTART, repeater.url, influx.url, str(tmp_path)],
        capture_output=True,
        text=True,
        timeout=60,
        env=env,
        check=True,
    )
    result = json.loads(out.stdout.strip().splitlines()[-1])
    assert result["fetched"] == len(PACKETS)
    assert result["durable"] == result["ticket"]
    packets = [line for line in influx.lines if line.startswith("openhop_packet,")]
    assert len(packets) == len(PACKETS)
    assert _on_disk(tmp_path)[STATE_KEY] == max(p["timestamp"] for p in PACKETS)


def test_large_crc_import_is_not_dropped(make_config, repeater, influx, tmp_path, monkeypatch):
    """One CRC request can return more rows than the writer queue holds."""
    from . import conftest

    rows = [{"timestamp": conftest.NOW - 3600 + i * 0.01, "count": 1} for i in range(25_000)]
    monkeypatch.setattr(conftest, "CRC", rows)
    cfg = make_config(
        repeater_url=repeater.url, influx_url=influx.url, batch_size=500, flush_interval_seconds=0.5
    )
    writer = InfluxWriter(cfg, Spool(tmp_path / "spool", 10 * 1024 * 1024))
    assert writer.max_queue < len(rows)
    state = PersistentState(tmp_path / "state-influxdb.json")
    state.durable = writer.durable
    ctx = StreamContext(cfg, RepeaterAPI(cfg), writer, Status(), state, tmp_path, threading.Event())
    writer.start()
    count, _ = import_crc_errors(ctx, 0.0)
    writer.close(timeout=10)
    assert count == len(rows)
    assert writer.lines_dropped_queue == 0
    assert len([line for line in influx.lines if line.startswith("openhop_crc_error")]) == len(rows)
