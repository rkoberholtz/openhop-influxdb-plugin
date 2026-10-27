"""Crash/restart recovery: resume cursors only reach disk once their data is safe."""

import json
import threading

from openhop_influxdb_plugin.repeater_api import RepeaterAPI
from openhop_influxdb_plugin.spool import Spool
from openhop_influxdb_plugin.state import PersistentState
from openhop_influxdb_plugin.status import Status
from openhop_influxdb_plugin.streams.base import StreamContext
from openhop_influxdb_plugin.streams.history import HistoryStream, cursor_key
from openhop_influxdb_plugin.streams.packets import STATE_KEY, PacketStream
from openhop_influxdb_plugin.writer import InfluxWriter

from .conftest import PACKETS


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
