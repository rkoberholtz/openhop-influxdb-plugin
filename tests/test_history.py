import json
import logging
import threading

import pytest

from openhop_influxdb_plugin.config import ConfigError, parse_config, parse_hours
from openhop_influxdb_plugin.lineprotocol import encode
from openhop_influxdb_plugin.main import main
from openhop_influxdb_plugin.repeater_api import RepeaterAPI
from openhop_influxdb_plugin.state import PersistentState
from openhop_influxdb_plugin.status import Status
from openhop_influxdb_plugin.streams import packets as packets_mod
from openhop_influxdb_plugin.streams.base import StreamContext
from openhop_influxdb_plugin.streams.history import (
    RRD_STATE_KEY,
    BackfillRequestWorker,
    HistoryStream,
    cursor_key,
    import_crc_errors,
    import_noise_floor,
    rrd_points,
    run_backfill,
)
from openhop_influxdb_plugin.streams.packets import PacketStream

from .conftest import ADVERTS, CRC, DAY, NOISE, NOW, rrd_payload
from .test_streams import CaptureWriter

log = logging.getLogger("test")


@pytest.fixture
def ctx(make_config, repeater, tmp_path):
    def factory(**overrides):
        cfg = make_config(repeater_url=repeater.url, **overrides)
        return StreamContext(
            cfg,
            RepeaterAPI(cfg),
            CaptureWriter(cfg),
            Status(),
            PersistentState(tmp_path / "state.json"),
            tmp_path,
            threading.Event(),
        )

    return factory


def _by(points, measurement):
    return [p for p in points if p.measurement == measurement]


@pytest.mark.parametrize(
    "value, expected", [("all", None), ("ALL ", None), (48, 48), ("48", 48), (0, 0)]
)
def test_parse_hours(value, expected):
    assert parse_hours(value) == expected


@pytest.mark.parametrize("value", [-1, "forever", True, 24 * 3650 + 1])
def test_parse_hours_rejects(value):
    with pytest.raises(ConfigError, match='or "all"'):
        parse_hours(value)


def test_defaults_import_everything():
    cfg = parse_config({})
    assert cfg.initial_backfill_hours is None and cfg.backfill_hours is None
    assert cfg.stream_history is True


def test_packet_import_all_reaches_old_rows_and_pages_by_timestamp(ctx, repeater, monkeypatch):
    # 250 old packets, 120 of which share one timestamp (more than a page), plus the
    # fixtures. With a page of 50 this forces both keyset paging and the offset fallback.
    monkeypatch.setattr(packets_mod, "BACKFILL_PAGE", 50)
    old = [
        dict(repeater.packets[1], packet_hash=f"old{i}", timestamp=NOW - 40 * DAY + i)
        for i in range(130)
    ]
    same = [
        dict(repeater.packets[1], packet_hash=f"same{i}", timestamp=NOW - 35 * DAY)
        for i in range(120)
    ]
    repeater.packets += old + same
    c = ctx()  # initial_backfill_hours defaults to "all"
    stream = PacketStream(c)
    stream.backfill()
    hashes = {p.fields["packet_hash"] for p in c.writer.points}
    assert len(hashes) == len(repeater.packets) == 252
    calls = [q for path, q, _ in repeater.requests if path == "/api/bulk_packets"]
    assert any("end_timestamp" in q for q in calls)
    assert any(int(q["offset"]) > 0 for q in calls)
    assert stream.last_ts == max(p["timestamp"] for p in repeater.packets)


def test_manual_packet_import_leaves_cursor(ctx):
    c = ctx()
    stream = PacketStream(c)
    stream.last_ts = 123.0
    assert stream.backfill(since=0.0) == 2
    assert stream.last_ts == 123.0


def test_history_stream_imports_all_then_resumes(ctx, repeater):
    c = ctx()
    stream = HistoryStream(c)
    stream.poll()
    adverts = _by(c.writer.points, "openhop_advert_received")
    assert len(adverts) == len(ADVERTS)  # includes the 20-day-old advert
    assert adverts[0].tags["pubkey"] == "ab12cd34"
    assert {a.tags["new_neighbor"] for a in adverts} == {"true", "false"}
    assert len(_by(c.writer.points, "openhop_noise_floor")) == len(NOISE)
    assert len(_by(c.writer.points, "openhop_crc_error")) == len(CRC)
    assert _by(c.writer.points, "openhop_rrd")
    assert c.state.get(RRD_STATE_KEY) is True
    assert c.state.get(cursor_key("noise_floor")) == pytest.approx(NOW)
    saved = json.loads((c.data_dir / "state.json").read_text())
    assert saved[cursor_key("adverts")] == pytest.approx(NOW - 2 * DAY)

    c.writer.points.clear()
    stream.poll()
    # Only the inclusive boundary rows come again; RRD is imported once only.
    assert len(_by(c.writer.points, "openhop_noise_floor")) == 1
    assert len(_by(c.writer.points, "openhop_advert_received")) == 1
    assert not _by(c.writer.points, "openhop_rrd")


def test_history_window_limits_import(ctx):
    c = ctx(initial_backfill_hours=24)
    HistoryStream(c).poll()
    assert not _by(c.writer.points, "openhop_advert_received")
    # Hourly samples at 0..599 h old: 0..23 h are inside a 24 h window.
    assert len(_by(c.writer.points, "openhop_noise_floor")) == 24
    assert len(_by(c.writer.points, "openhop_crc_error")) == 1
    assert {p.tags["resolution"] for p in _by(c.writer.points, "openhop_rrd")} == {"1m"}


def test_history_import_disabled_starts_from_now(ctx):
    c = ctx(initial_backfill_hours=0)
    HistoryStream(c).poll()
    assert c.writer.points == []
    assert c.state.get(cursor_key("adverts")) >= NOW


def test_locations_respected_in_advert_history(ctx):
    c = ctx(include_locations=False)
    HistoryStream(c).poll()
    assert all("latitude" not in p.fields for p in _by(c.writer.points, "openhop_advert_received"))


def test_rrd_points_rename_counters_and_skip_nulls():
    start = int(NOW - DAY)
    points = rrd_points(rrd_payload(start, start + 300), since=0)
    assert points[0].tags == {"resolution": "1m"}
    assert points[0].fields == {
        "rx_count_per_second": 0.5,
        "avg_rssi": -95.0,
        "type_4_per_second": 0.1,
    }
    assert "avg_rssi" not in points[-1].fields


def test_rrd_resolution_comes_from_returned_step():
    from openhop_influxdb_plugin.streams.history import rrd_resolution

    assert [rrd_resolution({"step": s}) for s in (60, 300, 3600, 120)] == ["1m", "5m", "1h", "120s"]


def test_rrd_tier_requests_stay_inside_each_archive(ctx, repeater):
    c = ctx()
    HistoryStream(c).poll()
    calls = [q for path, q, _ in repeater.requests if path == "/api/rrd_data"]
    ages = sorted(int(NOW) - int(q["start_time"]) for q in calls)
    assert len(ages) == 3
    for age, limit in zip(ages, (7 * DAY, 30 * DAY, 365 * DAY), strict=True):
        assert limit - 2 * 3600 < age < limit


def test_rrd_tiers_cover_a_year(ctx):
    c = ctx()
    HistoryStream(c).poll()
    tiers = {p.tags["resolution"] for p in _by(c.writer.points, "openhop_rrd")}
    assert tiers == {"1m", "5m", "1h"}


def test_rrd_skipped_without_rrdtool(ctx, repeater):
    repeater.rrd_source = "sqlite"
    c = ctx()
    HistoryStream(c).poll()
    assert not _by(c.writer.points, "openhop_rrd")
    assert "RRD not available" in c.status.streams["history"].last_error


def test_run_backfill_reimports_without_touching_cursors(ctx):
    c = ctx()
    c.state.set(cursor_key("adverts"), NOW)
    counts = run_backfill(c, None, log)
    assert counts["packets"] == 2 and counts["adverts"] == 2
    assert counts["noise_floor"] == len(NOISE) and counts["rrd"] > 0
    assert c.state.get(cursor_key("adverts")) == NOW
    assert run_backfill(c, 0, log) == {}


def test_backfill_request_worker_runs_once(ctx):
    c = ctx(backfill_request_id="r1", backfill_hours=49)
    assert BackfillRequestWorker.pending(c)
    worker = BackfillRequestWorker(c, log)
    worker.run()
    assert c.state.get(BackfillRequestWorker.STATE_KEY) == "r1"
    assert not BackfillRequestWorker.pending(c)
    assert c.status.streams["backfill"].state == "done"
    assert len(_by(c.writer.points, "openhop_advert_received")) == 1  # 2-day-old one only


def test_backfill_cli(tmp_path, repeater, influx):
    (tmp_path / "config.json").write_text(
        json.dumps(
            {
                "repeater_url": repeater.url,
                "repeater_api_token": "secret-token",
                "influx_url": influx.url,
                "influx_org": "o",
            }
        )
    )
    assert main(["--data-dir", str(tmp_path), "--backfill"]) == 0
    lines = influx.lines
    assert sum(line.startswith("openhop_packet,") for line in lines) == 2
    assert sum(line.startswith("openhop_advert_received,") for line in lines) == 2
    assert sum(line.startswith("openhop_noise_floor,") for line in lines) == len(NOISE)
    assert any(line.startswith("openhop_rrd,") for line in lines)
    assert not (tmp_path / "state-influxdb.json").exists()  # cursors belong to the service
    assert main(["--data-dir", str(tmp_path), "--backfill", "nonsense"]) == 2


def test_rrd_failure_is_retried_but_missing_endpoint_is_not(ctx, repeater, monkeypatch):
    from openhop_influxdb_plugin.repeater_api import RepeaterAPIError
    from openhop_influxdb_plugin.streams import history as history_mod

    c = ctx()
    stream = HistoryStream(c)
    errors = [RepeaterAPIError("boom", 500)]

    def flaky(ctx_, since):
        if errors:
            raise errors.pop(0)
        return 7

    monkeypatch.setattr(history_mod, "import_rrd", flaky)
    stream.poll()
    assert not c.state.get(RRD_STATE_KEY)  # 500: not marked, retried next poll
    stream.poll()
    assert c.state.get(RRD_STATE_KEY) is True

    c2 = ctx()
    errors.append(RepeaterAPIError("missing", 404))
    HistoryStream(c2).poll()
    assert c2.state.get(RRD_STATE_KEY) is True  # 404: endpoint absent, stop asking


def test_noise_floor_and_crc_keep_radio_id(ctx, monkeypatch):
    c = ctx()
    rows = [
        {"timestamp": NOW - 60, "noise_floor_dbm": -110.0, "radio_id": "SP0.0", "count": 1},
        {"timestamp": NOW - 60, "noise_floor_dbm": -104.0, "radio_id": "SP0.1", "count": 2},
    ]
    monkeypatch.setattr(c.api, "get", lambda path, params=None: {"history": rows})
    for importer, measurement in (
        (import_noise_floor, "openhop_noise_floor"),
        (import_crc_errors, "openhop_crc_error"),
    ):
        c.writer.points.clear()
        importer(c, 0.0)
        points = _by(c.writer.points, measurement)
        assert [p.tags for p in points] == [{"radio_id": "SP0.0"}, {"radio_id": "SP0.1"}]
        # Same timestamp, different radios: two series, so neither overwrites the other.
        assert len({encode(p, {}).rsplit(" ", 2)[0] for p in points}) == 2
