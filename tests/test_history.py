import json
import logging
import threading

import pytest

from openhop_influxdb_plugin.config import ConfigError, parse_config, parse_hours
from openhop_influxdb_plugin.lineprotocol import encode
from openhop_influxdb_plugin.main import main
from openhop_influxdb_plugin.repeater_api import RepeaterAPI, RepeaterAPIError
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


# -- database errors on the Repeater ----------------------------------------------------
# The Repeater answers a failed SQLite read with success and no rows. An empty page
# right after a full one must not end an import, or the cursor skips the rest.


def _old_packets(repeater, n):
    return [
        dict(repeater.packets[1], packet_hash=f"old{i}", timestamp=NOW - 40 * DAY + i)
        for i in range(n)
    ]


def test_packet_import_survives_a_transient_database_error(ctx, repeater, monkeypatch):
    monkeypatch.setattr(packets_mod, "BACKFILL_PAGE", 50)
    repeater.packets += _old_packets(repeater, 130)
    repeater.db_errors["/api/bulk_packets"] = {2}  # the second page fails once
    c = ctx()
    stream = PacketStream(c)
    stream.backfill()
    hashes = {p.fields["packet_hash"] for p in c.writer.points}
    assert len(hashes) == len(repeater.packets)  # nothing skipped
    assert stream.last_ts == max(p["timestamp"] for p in repeater.packets)


def test_packet_import_with_a_lasting_database_error_keeps_the_cursor(ctx, repeater, monkeypatch):
    monkeypatch.setattr(packets_mod, "BACKFILL_PAGE", 50)
    repeater.packets += _old_packets(repeater, 130)
    repeater.db_errors["/api/bulk_packets"] = set(range(2, 100))  # keeps failing
    c = ctx()
    c.state.set(packets_mod.STATE_KEY, NOW - 50 * DAY)
    stream = PacketStream(c)
    with pytest.raises(RepeaterAPIError):
        stream.backfill()
    assert stream.last_ts == NOW - 50 * DAY  # not moved past the unread rows


def test_noise_floor_import_survives_a_transient_database_error(ctx, repeater, monkeypatch):
    from openhop_influxdb_plugin.streams import history as history_mod

    monkeypatch.setattr(history_mod, "NOISE_PAGE", 1)
    repeater.db_errors["/api/noise_floor_history"] = {2}
    c = ctx()
    count, _ = history_mod.import_noise_floor(c, 0.0)
    assert count == len(NOISE)


def test_advert_import_survives_a_transient_database_error(ctx, repeater, monkeypatch):
    from openhop_influxdb_plugin.streams import history as history_mod

    monkeypatch.setattr(history_mod, "ADVERT_PAGE", 1)
    repeater.db_errors["/api/adverts_by_contact_type"] = {2}
    c = ctx()
    count, _ = history_mod.import_adverts(c, 0.0)
    assert count == len(ADVERTS)


def test_window_that_is_an_exact_multiple_of_the_page_ends_normally(ctx, repeater, monkeypatch):
    import time

    from openhop_influxdb_plugin.streams import base as base_mod

    monkeypatch.setattr(packets_mod, "BACKFILL_PAGE", 1)  # every end follows a full page
    monkeypatch.setattr(base_mod, "EMPTY_PAGE_RETRY_DELAYS", (0.5, 1.0, 2.0))  # production
    c = ctx()
    started = time.monotonic()
    PacketStream(c).backfill()
    # The end is confirmed after two re-reads (0.5 s + 1.0 s), not after every wait.
    assert time.monotonic() - started < 4
    assert {p.fields["packet_hash"] for p in c.writer.points} == {
        p["packet_hash"] for p in repeater.packets
    }


# -- manual imports: missing endpoints, failures, unexpected data ------------------------


def _bulk_requests(repeater):
    return sum(1 for path, _, _ in repeater.requests if path == "/api/bulk_packets")


def _run_worker(c, monkeypatch, **attrs):
    for k, v in attrs.items():
        monkeypatch.setattr(BackfillRequestWorker, k, v)
    worker = BackfillRequestWorker(c, log)
    worker.start()
    worker.join(10)
    assert not worker.is_alive()
    return c.status.snapshot()["streams"]["backfill"]


def test_missing_endpoint_does_not_make_a_manual_import_repeat(ctx, repeater, monkeypatch):
    repeater.http_errors["/api/rrd_data"] = (404, None)  # as on some Repeater builds
    c = ctx(backfill_request_id="r1")
    status = _run_worker(c, monkeypatch, RETRY_BACKOFF=0.01)
    assert status["state"] == "done" and status["errors"] == 0
    assert _bulk_requests(repeater) == 1  # packets imported once, not again and again
    assert c.state.get(BackfillRequestWorker.STATE_KEY) == "r1"


def test_manual_import_retries_only_what_failed(ctx, repeater, monkeypatch):
    repeater.http_errors["/api/noise_floor_history"] = (500, {1})  # fails once
    c = ctx(backfill_request_id="r1")
    status = _run_worker(c, monkeypatch, RETRY_BACKOFF=0.01)
    assert status["state"] == "done" and not status["last_error"].startswith("gave up")
    assert _bulk_requests(repeater) == 1  # packets were not imported a second time
    noise = sum(1 for path, _, _ in repeater.requests if path == "/api/noise_floor_history")
    assert noise == 2


def test_manual_import_gives_up_after_bounded_attempts(ctx, repeater, monkeypatch):
    repeater.http_errors["/api/crc_error_history"] = (500, None)  # always fails
    c = ctx(backfill_request_id="r1")
    status = _run_worker(c, monkeypatch, RETRY_BACKOFF=0.01, MAX_ATTEMPTS=3)
    assert status["state"] == "done" and "gave up on crc_errors" in status["last_error"]
    crc = sum(1 for path, _, _ in repeater.requests if path == "/api/crc_error_history")
    assert crc == 3
    assert c.state.get(BackfillRequestWorker.STATE_KEY) == "r1"  # not repeated each start


def test_unexpected_data_fails_one_source_not_the_import(ctx, monkeypatch):
    from openhop_influxdb_plugin.streams import history as history_mod

    def broken(ctx, since):
        raise AttributeError("'list' object has no attribute 'items'")

    monkeypatch.setattr(history_mod, "import_rrd", broken)
    counts = run_backfill(ctx(), None, log)
    assert counts["rrd"] == -1
    assert counts["packets"] > 0 and counts["noise_floor"] > 0  # the rest still ran


def _cli_config(tmp_path, repeater_url, influx_url, **extra):
    (tmp_path / "config.json").write_text(
        json.dumps(
            {
                "repeater_url": repeater_url,
                "repeater_api_token": "secret-token",
                "influx_url": influx_url,
                "influx_org": "o",
                **extra,
            }
        )
    )


def test_backfill_cli_delivers_what_it_queued_even_if_the_import_crashes(
    tmp_path, repeater, influx, monkeypatch
):
    from openhop_influxdb_plugin import main as main_mod
    from openhop_influxdb_plugin.lineprotocol import Point

    _cli_config(tmp_path, repeater.url, influx.url)

    def crash(ctx, hours, log):
        ctx.writer.submit([Point("m", {"v": 1.0}, {}, 1)])
        raise RuntimeError("unexpected")

    monkeypatch.setattr(main_mod, "run_backfill", crash)
    assert main(["--data-dir", str(tmp_path), "--backfill", "1"]) == 1
    assert any(line.startswith("m,") and line.endswith(" v=1.0 1") for line in influx.lines)


def test_backfill_cli_gives_up_when_influx_accepts_nothing(tmp_path, repeater, monkeypatch):
    import time

    from openhop_influxdb_plugin import main as main_mod

    monkeypatch.setattr(main_mod, "BACKFILL_GIVE_UP_SECONDS", 1.0)
    _cli_config(tmp_path, repeater.url, "http://127.0.0.1:9", request_timeout_seconds=1)
    started = time.monotonic()
    assert main(["--data-dir", str(tmp_path), "--backfill", "all"]) == 1
    assert time.monotonic() - started < 40  # gave up, did not hang
    assert not (tmp_path / "spool").exists()  # and never wrote to the service's spool


def test_backfill_cli_runs_alongside_the_service(tmp_path, repeater, influx):
    from openhop_influxdb_plugin.main import lock_data_dir

    _cli_config(tmp_path, repeater.url, influx.url)
    service_lock, _ = lock_data_dir(tmp_path)  # as the running service holds it
    assert service_lock is not None
    try:
        assert main(["--data-dir", str(tmp_path), "--backfill", "all"]) == 0
        assert any(line.startswith("openhop_packet,") for line in influx.lines)
    finally:
        service_lock.close()


def test_second_owner_of_the_data_directory_is_refused(tmp_path, repeater, influx):
    from openhop_influxdb_plugin.main import lock_data_dir

    _cli_config(tmp_path, repeater.url, influx.url)
    service_lock, _ = lock_data_dir(tmp_path)
    try:
        assert lock_data_dir(tmp_path)[0] is None
        assert main(["--data-dir", str(tmp_path), "--once"]) == 2  # would share spool/state
    finally:
        service_lock.close()
    assert main(["--data-dir", str(tmp_path), "--once"]) == 0  # free again


@pytest.mark.parametrize("args", [["--once"], ["--backfill", "1"]])
def test_cli_runs_fail_fast_on_bad_config(tmp_path, args):
    (tmp_path / "config.json").write_text("{not json")
    assert main(["--data-dir", str(tmp_path), *args]) == 2
    (tmp_path / "config.json").write_text(json.dumps({"influx_url": ""}))
    assert main(["--data-dir", str(tmp_path), *args]) == 2


def test_backfill_hours_are_checked_before_anything_else(tmp_path):
    import time

    _cli_config(tmp_path, "http://127.0.0.1:9", "http://127.0.0.1:9")
    started = time.monotonic()
    assert main(["--data-dir", str(tmp_path), "--backfill", "abc"]) == 2
    assert time.monotonic() - started < 1  # did not wait for the Repeater first


def test_dry_run_does_not_touch_the_spool_directory(tmp_path, repeater):
    import gzip

    _cli_config(tmp_path, repeater.url, "")
    spool = tmp_path / "spool"
    spool.mkdir()
    aside = spool / f"{5:020d}.lp.gz.unreadable"
    aside.write_bytes(gzip.compress(b"m v=1 1"))
    stale = spool / f"{6:020d}.lp.gz.tmp"
    stale.write_bytes(b"x")
    assert main(["--data-dir", str(tmp_path), "--once", "--dry-run"]) == 0
    assert aside.exists() and stale.exists()  # left exactly as it was


def test_startup_probe_uses_a_short_timeout(make_config, monkeypatch):
    from openhop_influxdb_plugin import main as main_mod

    cfg = make_config(request_timeout_seconds=60)
    api = RepeaterAPI(cfg)
    seen = []

    def get_raw(path, params=None, timeout=None):
        seen.append(timeout)
        return {"config": {"node_name": "x"}}

    monkeypatch.setattr(api, "get_raw", get_raw)
    assert main_mod.wait_for_repeater_tag(api, cfg, threading.Event()) == "x"
    assert seen == [main_mod.TAG_PROBE_TIMEOUT]


# -- bulk imports never overflow the writer queue, whatever batch_size is ----------------


def _real_writer_ctx(make_config, repeater, influx, tmp_path, latency=0.0, **overrides):
    import time

    from openhop_influxdb_plugin.spool import Spool
    from openhop_influxdb_plugin.writer import InfluxWriter

    cfg = make_config(repeater_url=repeater.url, influx_url=influx.url, **overrides)
    writer = InfluxWriter(cfg, Spool(tmp_path / "spool", 10 * 1024 * 1024))
    real_post = writer._session.post

    def slow_post(*a, **k):  # a slow InfluxDB: the queue drains slower than pages arrive
        time.sleep(latency)
        return real_post(*a, **k)

    writer._session.post = slow_post
    state = PersistentState(tmp_path / "state.json")
    state.durable = writer.durable
    return StreamContext(
        cfg, RepeaterAPI(cfg), writer, Status(), state, tmp_path, threading.Event()
    )


def test_noise_floor_page_with_small_batch_size_loses_nothing(
    make_config, repeater, influx, tmp_path, monkeypatch
):
    from openhop_influxdb_plugin.streams import history as history_mod

    from . import conftest

    rows = [{"timestamp": NOW - 3000 + i * 0.1, "noise_floor_dbm": -110.0} for i in range(25_000)]
    monkeypatch.setattr(conftest, "NOISE", rows)
    c = _real_writer_ctx(make_config, repeater, influx, tmp_path, latency=0.02, batch_size=200)
    assert c.writer.max_queue == 10_000 < history_mod.NOISE_PAGE + c.writer.max_queue // 2
    c.writer.start()
    count, _ = history_mod.import_noise_floor(c, 0.0)
    c.writer.close(timeout=10)
    assert c.writer.lines_dropped_queue == 0 and count == len(rows)


def test_packet_page_with_small_batch_size_loses_nothing(make_config, repeater, influx, tmp_path):
    sent = dict(repeater.packets[0], transmitted=True, tx_radio_id="r0")
    repeater.packets = [
        dict(sent, packet_hash=f"p{i}", timestamp=NOW - 3600 + i * 0.01) for i in range(15_000)
    ]
    c = _real_writer_ctx(make_config, repeater, influx, tmp_path, latency=0.02, batch_size=200)
    c.writer.start()
    PacketStream(c).backfill(since=0.0)  # pages of 5000 packets, 2 lines each
    c.writer.close(timeout=10)
    assert c.writer.lines_dropped_queue == 0


def test_pending_cursor_values_stay_bounded(tmp_path):
    from openhop_influxdb_plugin import state as state_mod

    s = PersistentState(tmp_path / "state.json")
    durable = 0
    s.durable = lambda: durable
    for i in range(1, 100_001):  # a cursor per packet while nothing becomes durable
        s.set("k", i, after=i)
    assert len(s._pending["k"]) <= state_mod.MAX_PENDING_PER_KEY
    s.save()
    assert "k" not in json.loads((tmp_path / "state.json").read_text())
    durable = 100_000  # everything delivered: the newest value is committed
    s.save()
    assert json.loads((tmp_path / "state.json").read_text())["k"] == 100_000


def test_pending_cursor_never_commits_past_durable(tmp_path):
    s = PersistentState(tmp_path / "state.json")
    durable = 0
    s.durable = lambda: durable
    for i in range(1, 1001):
        s.set("k", i, after=i)
    for d in (1, 10, 500, 999):
        durable = d
        s.save()
        saved = json.loads((tmp_path / "state.json").read_text()).get("k", 0)
        assert saved <= d  # never a value whose data is not yet safe


# -- an interrupted packet import resumes where it stopped -------------------------------


def test_interrupted_packet_import_resumes_where_it_stopped(ctx, repeater, monkeypatch):
    monkeypatch.setattr(packets_mod, "BACKFILL_PAGE", 50)
    repeater.packets += _old_packets(repeater, 230)  # five pages
    repeater.http_errors["/api/bulk_packets"] = (500, {4})  # the 4th page fails once
    c = ctx()
    c.state.set(packets_mod.STATE_KEY, NOW - 50 * DAY)
    stream = PacketStream(c)
    with pytest.raises(RepeaterAPIError):
        stream.backfill()
    assert stream.last_ts == NOW - 50 * DAY  # not moved: the window is incomplete
    before = len([q for path, q, _ in repeater.requests if path == "/api/bulk_packets"])
    stream.backfill()  # the next attempt (as after a reconnect)
    calls = [q for path, q, _ in repeater.requests if path == "/api/bulk_packets"][before:]
    assert "end_timestamp" in calls[0]  # picked up at page 4, not page 1 again
    assert len(calls) <= 3
    assert {p.fields["packet_hash"] for p in c.writer.points} >= {
        p["packet_hash"] for p in repeater.packets
    }
    assert stream.last_ts == max(p["timestamp"] for p in repeater.packets)


def test_resume_is_dropped_when_the_window_changes(ctx, repeater, monkeypatch):
    monkeypatch.setattr(packets_mod, "BACKFILL_PAGE", 50)
    repeater.packets += _old_packets(repeater, 230)
    repeater.http_errors["/api/bulk_packets"] = (500, {3})
    c = ctx()
    stream = PacketStream(c)
    with pytest.raises(RepeaterAPIError):
        stream.backfill(since=0.0)  # a manual import: its own window
    before = len([q for path, q, _ in repeater.requests if path == "/api/bulk_packets"])
    stream.backfill(since=NOW - 45 * DAY)  # a different window starts from the top
    first = [q for path, q, _ in repeater.requests if path == "/api/bulk_packets"][before]
    assert "end_timestamp" not in first


def test_resumed_import_still_checks_for_database_errors(ctx, repeater, monkeypatch):
    monkeypatch.setattr(packets_mod, "BACKFILL_PAGE", 50)
    repeater.packets += _old_packets(repeater, 230)
    repeater.http_errors["/api/bulk_packets"] = (500, {3})
    c = ctx()
    stream = PacketStream(c)
    with pytest.raises(RepeaterAPIError):
        stream.backfill()
    n = repeater._calls["/api/bulk_packets"]
    repeater.db_errors["/api/bulk_packets"] = {n + 1}  # the first resumed page reads empty
    stream.backfill()
    assert {p.fields["packet_hash"] for p in c.writer.points} >= {
        p["packet_hash"] for p in repeater.packets
    }


# -- an unreadable state file is not a fresh install --------------------------------------


def test_corrupt_state_file_is_kept_aside_and_reported(tmp_path, caplog):
    path = tmp_path / "state.json"
    path.write_bytes(b'{"packets_last_timestamp": 17')  # truncated
    s = PersistentState(path)
    assert s.get("packets_last_timestamp") is None  # starts again (re-import is safe)
    kept = list(tmp_path.glob("state.json.unreadable*"))
    assert len(kept) == 1 and kept[0].read_bytes() == b'{"packets_last_timestamp": 17'
    assert s.load_problem and "state.json" in s.load_problem
    assert any(r.levelname == "ERROR" for r in caplog.records)
    s.set("k", 1)
    assert s.save()
    assert kept[0].exists()  # the old file was not overwritten away


def test_state_file_read_error_is_retried(tmp_path, monkeypatch):
    from pathlib import Path

    path = tmp_path / "state.json"
    path.write_text(json.dumps({"k": 5}))
    real = Path.read_text
    fails = {"n": 2}

    def flaky(self, *a, **k):
        if self == path and fails["n"]:
            fails["n"] -= 1
            raise OSError(5, "EIO")
        return real(self, *a, **k)

    monkeypatch.setattr(Path, "read_text", flaky)
    monkeypatch.setattr("openhop_influxdb_plugin.state.READ_RETRY_DELAY", 0.0)
    assert PersistentState(path).get("k") == 5  # a passing read error loses nothing


@pytest.mark.parametrize("code, visible", [(500, True), (404, False)])
def test_history_poll_failures_are_visible_but_missing_endpoints_are_not(
    ctx, repeater, caplog, code, visible
):
    repeater.http_errors["/api/noise_floor_history"] = (code, None)
    c = ctx()
    with caplog.at_level(logging.DEBUG):
        HistoryStream(c).poll()
    warned = any(
        r.levelname == "WARNING" and "noise_floor" in r.getMessage() for r in caplog.records
    )
    assert warned is visible
    assert (c.status.snapshot()["streams"]["history"]["errors"] > 0) is visible
    assert c.state.get(cursor_key("noise_floor")) is None  # never advanced on failure


def test_backfill_cli_gives_up_even_while_the_import_waits_for_room(
    tmp_path, repeater, monkeypatch
):
    """InfluxDB down, and enough history that the import blocks waiting for room in
    the writer queue: only the give-up rule can end the run."""
    from openhop_influxdb_plugin import main as main_mod

    monkeypatch.setattr(main_mod, "BACKFILL_GIVE_UP_SECONDS", 1.0)
    # main() runs in a thread here (to detect a hang), where signals cannot be set.
    monkeypatch.setattr(main_mod.signal, "signal", lambda *a: None)
    repeater.packets = [
        dict(repeater.packets[0], packet_hash=f"p{i}", timestamp=NOW - 3600 + i * 0.01)
        for i in range(15_000)
    ]
    _cli_config(
        tmp_path, repeater.url, "http://127.0.0.1:9", request_timeout_seconds=1, batch_size=200
    )
    result = {}
    run = threading.Thread(
        target=lambda: result.update(code=main(["--data-dir", str(tmp_path), "--backfill", "all"])),
        daemon=True,
    )
    run.start()
    run.join(60)
    assert not run.is_alive(), "--backfill hung with InfluxDB down"
    assert result["code"] == 1


# -- empty first pages and a second failure during the check -----------------------------


def test_database_error_on_the_first_page_does_not_skip_the_gap(ctx, repeater):
    repeater.db_errors["/api/bulk_packets"] = {1}  # the very first page reads empty once
    c = ctx()
    c.state.set(packets_mod.STATE_KEY, NOW - 50 * DAY)
    stream = PacketStream(c)
    assert stream.backfill() > 0
    assert {p.fields["packet_hash"] for p in c.writer.points} >= {
        p["packet_hash"] for p in repeater.packets
    }


def test_lasting_database_error_on_the_first_page_keeps_the_cursor(ctx, repeater):
    repeater.db_errors["/api/bulk_packets"] = set(range(1, 100))
    c = ctx()
    c.state.set(packets_mod.STATE_KEY, NOW - 50 * DAY)
    stream = PacketStream(c)
    # Every re-read is empty too: that looks like "no rows" (the documented limit),
    # but nothing was read, so nothing may have moved past unread data.
    stream.backfill()
    assert c.writer.points == []
    assert stream.last_ts == NOW - 50 * DAY


def test_second_database_error_during_the_check_is_not_taken_as_the_end(ctx, repeater, monkeypatch):
    monkeypatch.setattr(packets_mod, "BACKFILL_PAGE", 50)
    repeater.packets += _old_packets(repeater, 130)
    # page 2 fails; then the check's own re-read fails once more
    repeater.db_errors["/api/bulk_packets"] = {2, 4}
    c = ctx()
    stream = PacketStream(c)
    stream.backfill()
    assert {p.fields["packet_hash"] for p in c.writer.points} == {
        p["packet_hash"] for p in repeater.packets
    }


def test_database_error_on_the_first_history_page_is_retried(ctx, repeater):
    from openhop_influxdb_plugin.streams import history as history_mod

    repeater.db_errors["/api/noise_floor_history"] = {1}
    count, _ = history_mod.import_noise_floor(ctx(), 0.0)
    assert count == len(NOISE)


# -- --backfill delivers through a brief InfluxDB error; the service waits for the lock --


def test_backfill_cli_delivers_through_a_brief_influx_error(tmp_path, repeater, influx):
    _cli_config(tmp_path, repeater.url, influx.url)
    influx.responses = [503, 503]  # InfluxDB hiccups during the import
    assert main(["--data-dir", str(tmp_path), "--backfill", "all"]) == 0
    hashes = {line for line in influx.lines if line.startswith("openhop_packet,")}
    assert len(hashes) >= len(repeater.packets)


def test_service_waits_for_the_data_directory_then_starts(tmp_path, repeater, influx, monkeypatch):
    import time

    from openhop_influxdb_plugin import main as main_mod

    monkeypatch.setattr(main_mod, "LOCK_RETRY_SECONDS", 0.05)
    held, _ = main_mod.lock_data_dir(tmp_path)  # the old process, still shutting down
    stop = threading.Event()
    got = {}
    t = threading.Thread(target=lambda: got.update(lock=main_mod.wait_for_lock(tmp_path, stop)))
    t.start()
    time.sleep(0.3)
    assert t.is_alive() and not (tmp_path / "runtime.json").exists()  # waits, quietly
    held.close()  # the old process exits
    t.join(5)
    assert got["lock"] is not None  # and then it starts
    got["lock"].close()


def test_service_waiting_for_the_lock_stops_on_request(tmp_path):
    from openhop_influxdb_plugin import main as main_mod

    held, _ = main_mod.lock_data_dir(tmp_path)
    stop = threading.Event()
    stop.set()
    try:
        assert main_mod.wait_for_lock(tmp_path, stop) is None
    finally:
        held.close()


def test_unopenable_lock_file_is_reported_not_a_crash(tmp_path, repeater, influx):
    from openhop_influxdb_plugin import main as main_mod

    _cli_config(tmp_path, repeater.url, influx.url)
    (tmp_path / ".lock").mkdir()  # cannot be opened as a file (like a root-owned 0644 one)
    lock, problem = main_mod.lock_data_dir(tmp_path)
    assert lock is None and "cannot open" in problem
    assert main(["--data-dir", str(tmp_path), "--once"]) == 2


# -- resume: same window on a first start; bounded retries at one spot -------------------


def test_first_start_import_resumes_in_the_same_window(
    make_config, repeater, monkeypatch, tmp_path
):
    monkeypatch.setattr(packets_mod, "BACKFILL_PAGE", 50)
    repeater.packets += [
        dict(repeater.packets[1], packet_hash=f"new{i}", timestamp=NOW - 3600 + i)
        for i in range(230)
    ]
    repeater.http_errors["/api/bulk_packets"] = (500, {4})
    cfg = make_config(repeater_url=repeater.url, initial_backfill_hours=24)
    c = StreamContext(
        cfg,
        RepeaterAPI(cfg),
        CaptureWriter(cfg),
        Status(),
        PersistentState(tmp_path / "s.json"),
        tmp_path,
        threading.Event(),
    )
    stream = PacketStream(c)
    with pytest.raises(RepeaterAPIError):
        stream.backfill()
    before = repeater._calls["/api/bulk_packets"]
    stream.backfill()  # a moment later: the window must not be recomputed
    calls = [q for path, q, _ in repeater.requests if path == "/api/bulk_packets"][before:]
    assert "end_timestamp" in calls[0]


def test_resume_gives_up_on_a_spot_that_keeps_failing(ctx, repeater, monkeypatch):
    monkeypatch.setattr(packets_mod, "BACKFILL_PAGE", 50)
    repeater.packets += _old_packets(repeater, 230)
    c = ctx()
    stream = PacketStream(c)
    repeater.http_errors["/api/bulk_packets"] = (500, {3})
    with pytest.raises(RepeaterAPIError):
        stream.backfill()
    starts = []
    for _ in range(packets_mod.MAX_RESUMES + 1):
        n = repeater._calls["/api/bulk_packets"]
        repeater.http_errors["/api/bulk_packets"] = (500, {n + 1})  # the resumed page fails
        with pytest.raises(RepeaterAPIError):
            stream.backfill()
        first = [q for path, q, _ in repeater.requests if path == "/api/bulk_packets"][n]
        starts.append("end_timestamp" in first)
    assert starts == [True] * packets_mod.MAX_RESUMES + [False]  # then from the top


# -- read-only runs never move the state file ---------------------------------------------


def test_read_only_run_leaves_an_unreadable_state_file_in_place(tmp_path):
    path = tmp_path / "state.json"
    path.write_text("{broken")
    s = PersistentState(path, readonly=True)
    assert path.exists() and not list(tmp_path.glob("state.json.unreadable*"))
    assert "left in place" in s.load_problem


def test_backfill_cli_logs_no_spool_errors(tmp_path, repeater, influx, caplog):
    _cli_config(tmp_path, repeater.url, influx.url)
    influx.responses = [503]
    assert main(["--data-dir", str(tmp_path), "--backfill", "all"]) == 0
    assert not [r for r in caplog.records if "spool" in r.getMessage().lower()]


# -- review of 0.2.6, round 3 -----------------------------------------------------------


def test_resumed_import_also_reads_what_arrived_since_the_failed_attempt(
    ctx, repeater, monkeypatch
):
    monkeypatch.setattr(packets_mod, "BACKFILL_PAGE", 50)
    repeater.packets += _old_packets(repeater, 230)
    repeater.http_errors["/api/bulk_packets"] = (500, {3})
    c = ctx()
    c.state.set(packets_mod.STATE_KEY, NOW - 50 * DAY)
    stream = PacketStream(c)
    with pytest.raises(RepeaterAPIError):
        stream.backfill()
    newest = max(p["timestamp"] for p in repeater.packets)
    # stored during the reconnect backoff, after the attempt read its first page
    repeater.packets.append(dict(repeater.packets[1], packet_hash="GAP", timestamp=newest + 5))
    stream.backfill()
    assert "GAP" in {p.fields["packet_hash"] for p in c.writer.points}
    assert stream.last_ts == newest + 5


def test_empty_page_is_reread_through_every_wait(ctx, repeater):
    repeater.db_errors["/api/bulk_packets"] = {1, 2, 3}  # empty for the first 1.5 s
    c = ctx()
    c.state.set(packets_mod.STATE_KEY, NOW - 50 * DAY)
    assert PacketStream(c).backfill() > 0  # the read after the last wait has rows


def test_crc_read_is_checked_for_a_database_error(ctx, repeater):
    from openhop_influxdb_plugin.streams import history as history_mod

    repeater.db_errors["/api/crc_error_history"] = {1}
    count, _ = history_mod.import_crc_errors(ctx(), 0.0)
    assert count == len(CRC)


def test_advert_contact_types_are_checked_for_a_database_error(ctx, repeater):
    from openhop_influxdb_plugin.streams import history as history_mod

    repeater.db_errors["/api/stats"] = {1}  # neighbors read failed: {} once
    count, _ = history_mod.import_adverts(ctx(), 0.0)
    assert count == len(ADVERTS)


def test_backfill_cli_retries_often_enough_to_outlast_a_short_outage(
    tmp_path, repeater, influx, monkeypatch
):
    from openhop_influxdb_plugin import main as main_mod

    # Scaled down: give up after 3 s; InfluxDB fails 5 times in a row first. With
    # the writer's normal backoff (1, 2, 4 s...) the 3rd retry would come too late.
    monkeypatch.setattr(main_mod, "BACKFILL_GIVE_UP_SECONDS", 3.0)
    monkeypatch.setattr(main_mod, "BACKFILL_MAX_RETRY_DELAY", 0.3)
    _cli_config(tmp_path, repeater.url, influx.url)
    influx.responses = [503] * 5
    assert main(["--data-dir", str(tmp_path), "--backfill", "all"]) == 0


def test_backfill_cli_fails_when_influx_rejects_lines(tmp_path, repeater, influx):
    _cli_config(tmp_path, repeater.url, influx.url)
    influx.responses = [400]  # e.g. a field type conflict
    assert main(["--data-dir", str(tmp_path), "--backfill", "all"]) == 1


def test_dry_run_service_leaves_runtime_json_to_the_real_service(tmp_path, repeater):
    import os
    import signal

    _cli_config(tmp_path, repeater.url, "", stream_packets=False, stream_logs=False)
    handlers = signal.getsignal(signal.SIGTERM), signal.getsignal(signal.SIGINT)
    timer = threading.Timer(1.0, os.kill, (os.getpid(), signal.SIGTERM))
    timer.start()
    try:
        main(["--data-dir", str(tmp_path), "--dry-run"])
    finally:
        timer.cancel()
        signal.signal(signal.SIGTERM, handlers[0])
        signal.signal(signal.SIGINT, handlers[1])
    assert not (tmp_path / "runtime.json").exists()


def test_empty_page_needs_enough_rereads_that_count(ctx, repeater, monkeypatch):
    """After a full page, a re-read counts only while that page still reads back.
    If it fails to read back in most rounds, too few re-reads counted: not the end.
    (Offset paging, as for noise floor, can end on a truly empty page.)"""
    from openhop_influxdb_plugin.streams import history as history_mod

    from . import conftest

    rows = [{"timestamp": NOW - 600 + i, "noise_floor_dbm": -110.0} for i in range(2)]
    monkeypatch.setattr(conftest, "NOISE", rows)
    monkeypatch.setattr(history_mod, "NOISE_PAGE", 1)  # pages 1, 2 full; page 3 empty
    # page 3 (request 3) is empty; page 2 fails to read back in rounds 1 and 2
    # (requests 4, 5); round 3 reads it back (6) and page 3 again (7): one count.
    repeater.db_errors["/api/noise_floor_history"] = {4, 5}
    with pytest.raises(RepeaterAPIError):
        history_mod.import_noise_floor(ctx(), 0.0)


def test_backfill_retry_after_is_capped_to_the_backfill_retry_delay(make_config, influx, tmp_path):
    from openhop_influxdb_plugin.spool import Spool
    from openhop_influxdb_plugin.writer import InfluxWriter

    w = InfluxWriter(make_config(influx_url=influx.url), Spool(tmp_path / "s", 0, None))
    w.max_retry_delay = 5.0  # as --backfill sets it
    import time

    before = time.monotonic()
    w._record_retry("HTTP 503", retry_after="60")
    assert w._backoff_until - before <= 5.0 + 0.5


def test_unopenable_lock_file_is_reported_in_the_runtime_status(tmp_path, monkeypatch):
    from openhop_influxdb_plugin import main as main_mod

    (tmp_path / ".lock").mkdir()  # cannot be opened (like a root-owned file)
    stop = threading.Event()
    calls = []

    def wait(timeout=None):
        calls.append(timeout)
        return True  # stop after the first wait

    stop.wait = wait
    stop.is_set = lambda: bool(calls)
    assert main_mod.wait_for_lock(tmp_path, stop) is None
    runtime = json.loads((tmp_path / "runtime.json").read_text())
    assert "cannot open" in runtime["message"]


def test_read_only_run_does_not_claim_a_reimport(tmp_path):
    path = tmp_path / "state.json"
    path.write_text("{broken")
    s = PersistentState(path, readonly=True)
    assert "imported again" not in s.load_problem


# -- review round 5 ---------------------------------------------------------------------


@pytest.mark.parametrize("code", ["ENOLCK", "EOPNOTSUPP", "ENOSYS"])
def test_filesystem_without_locking_does_not_block_the_service(tmp_path, monkeypatch, code):
    import errno
    import fcntl

    from openhop_influxdb_plugin import main as main_mod

    def unsupported(fd, op):
        raise OSError(getattr(errno, code), code)

    monkeypatch.setattr(fcntl, "flock", unsupported)
    lock, problem = main_mod.lock_data_dir(tmp_path)
    assert lock is not None and problem is None  # runs without the lock, as 0.2.5 did


def test_read_only_lock_file_can_still_be_locked(tmp_path):
    from openhop_influxdb_plugin import main as main_mod

    (tmp_path / ".lock").write_text("")
    (tmp_path / ".lock").chmod(0o444)  # left by a root run; we may only read it
    try:
        lock, problem = main_mod.lock_data_dir(tmp_path)
        assert lock is not None and problem is None
        lock.close()
    finally:
        (tmp_path / ".lock").chmod(0o644)


def test_dry_run_with_a_bad_config_exits_instead_of_writing_runtime_json(tmp_path):
    (tmp_path / "config.json").write_text("{broken")
    assert main(["--data-dir", str(tmp_path), "--dry-run"]) == 2
    assert not (tmp_path / "runtime.json").exists()


def test_recurring_spool_error_is_logged_again(make_config, influx, tmp_path, caplog):
    from openhop_influxdb_plugin.lineprotocol import Point
    from openhop_influxdb_plugin.spool import Spool
    from openhop_influxdb_plugin.writer import InfluxWriter

    w = InfluxWriter(make_config(influx_url=influx.url), Spool(tmp_path / "s", 0, "off"))
    for _ in range(2):  # an outage, a recovery, then the same outage again
        influx.responses = [503]
        w.submit([Point("m", {"v": 1.0}, {}, 1)])
        w._backoff_until = 0
        w._cycle()  # 503, spool off: held
        w._backoff_until = 0
        w._retry_held_at = 0
        w._cycle()  # delivered
    errors = [r for r in caplog.records if "Could not write to the spool" in r.getMessage()]
    assert len(errors) == 2


@pytest.mark.parametrize("args", [["--once"], ["--backfill", "1"]])
def test_cli_runs_give_up_on_an_unreachable_repeater(tmp_path, influx, monkeypatch, args):
    import time

    from openhop_influxdb_plugin import main as main_mod

    monkeypatch.setattr(main_mod, "CLI_REPEATER_WAIT_SECONDS", 1.0)
    _cli_config(tmp_path, "http://127.0.0.1:9", influx.url, request_timeout_seconds=1)
    started = time.monotonic()
    assert main(["--data-dir", str(tmp_path), *args]) == 1
    assert time.monotonic() - started < 15


def test_stop_during_startup_starts_no_streams(tmp_path, repeater, influx, monkeypatch):
    from openhop_influxdb_plugin import main as main_mod

    _cli_config(tmp_path, repeater.url, influx.url)
    started = []
    monkeypatch.setattr(main_mod, "build_streams", lambda *a, **k: started.append(1) or [])

    def stopped_while_probing(api, config, stop, give_up_after=None):
        stop.set()  # SIGTERM arrived while the probe was blocked
        return "x"

    monkeypatch.setattr(main_mod, "wait_for_repeater_tag", stopped_while_probing)
    monkeypatch.setattr(main_mod.signal, "signal", lambda *a: None)
    assert main(["--data-dir", str(tmp_path)]) == 0
    assert started == []


# -- review round 6 ---------------------------------------------------------------------


@pytest.mark.parametrize("args", [["--once"], ["--backfill", "1"]])
def test_cli_run_stopped_during_startup_exits_non_zero(
    tmp_path, repeater, influx, monkeypatch, args
):
    from openhop_influxdb_plugin import main as main_mod

    _cli_config(tmp_path, repeater.url, influx.url)

    def stopped_while_probing(api, config, stop, give_up_after=None):
        stop.set()  # Ctrl-C while waiting for the Repeater
        return None

    monkeypatch.setattr(main_mod, "wait_for_repeater_tag", stopped_while_probing)
    monkeypatch.setattr(main_mod.signal, "signal", lambda *a: None)
    assert main(["--data-dir", str(tmp_path), *args]) != 0


def test_concurrent_imports_never_overflow_the_writer_queue(make_config, influx, tmp_path):
    import time

    from openhop_influxdb_plugin.lineprotocol import Point
    from openhop_influxdb_plugin.spool import Spool
    from openhop_influxdb_plugin.streams.base import submit_in_chunks
    from openhop_influxdb_plugin.writer import InfluxWriter

    cfg = make_config(influx_url=influx.url, batch_size=1)
    w = InfluxWriter(cfg, Spool(tmp_path / "s", 10 * 1024 * 1024))
    real_post = w._session.post
    w._session.post = lambda *a, **k: (time.sleep(0.001), real_post(*a, **k))[1]
    c = StreamContext(cfg, None, w, Status(), None, tmp_path, threading.Event())
    w.start()
    importers = [
        threading.Thread(
            target=submit_in_chunks,
            args=(c, [Point("m", {"v": float(i)}, {"t": str(k)}, i) for i in range(20_000)]),
        )
        for k in range(3)
    ]
    for t in importers:
        t.start()
    time.sleep(1.0)
    c.stop.set()  # enough to show whether they overflowed; no need to deliver it all
    for t in importers:
        t.join(10)
    w.close(timeout=1)
    assert w.lines_dropped_queue == 0


def test_window_that_keeps_failing_stops_blocking_live_packets(ctx, monkeypatch):
    """However the import fails (here: every attempt raises), after
    MAX_WINDOW_FAILURES attempts the live stream stops waiting for it."""

    def always_fails(ctx, since, start=None):
        raise RepeaterAPIError("the Repeater kept returning no rows ...")
        yield  # pragma: no cover

    monkeypatch.setattr(packets_mod, "iter_packet_pages", always_fails)
    c = ctx()
    c.state.set(packets_mod.STATE_KEY, NOW - 50 * DAY)
    stream = PacketStream(c)
    for _ in range(packets_mod.MAX_WINDOW_FAILURES - 1):
        with pytest.raises(RepeaterAPIError):
            stream.backfill()
    assert stream.backfill() == 0  # the last allowed failure: give up, do not raise
    status = c.status.snapshot()["streams"]["packets"]
    assert "skipped" in status["last_error"]
    assert stream.last_ts == NOW - 50 * DAY  # the import itself moved nothing
    with pytest.raises(RepeaterAPIError):  # a later window starts counting again
        stream.backfill()


def test_once_exits_non_zero_when_a_history_source_fails(tmp_path, repeater, influx):
    _cli_config(tmp_path, repeater.url, influx.url, initial_backfill_hours=1)
    repeater.http_errors["/api/noise_floor_history"] = (500, None)
    assert main(["--data-dir", str(tmp_path), "--once"]) == 1


# -- review round 7 ---------------------------------------------------------------------


def test_first_start_window_failures_are_counted_in_one_window(
    make_config, repeater, tmp_path, monkeypatch
):
    import time

    def always_fails(ctx, since, start=None):
        raise RepeaterAPIError("timeout")
        yield  # pragma: no cover

    monkeypatch.setattr(packets_mod, "iter_packet_pages", always_fails)
    cfg = make_config(repeater_url=repeater.url, initial_backfill_hours=24)
    c = StreamContext(
        cfg,
        RepeaterAPI(cfg),
        CaptureWriter(cfg),
        Status(),
        PersistentState(tmp_path / "s.json"),
        tmp_path,
        threading.Event(),
    )
    stream = PacketStream(c)  # first start: no cursor yet
    for _ in range(packets_mod.MAX_WINDOW_FAILURES - 1):
        with pytest.raises(RepeaterAPIError):
            stream.backfill()
        time.sleep(0.01)  # time moves on between reconnects
    assert stream.backfill() == 0  # still the same window: given up, live packets flow


def test_once_stopped_part_way_exits_non_zero(tmp_path, repeater, influx, monkeypatch):
    from openhop_influxdb_plugin import main as main_mod

    _cli_config(tmp_path, repeater.url, influx.url)
    real = main_mod.run_once

    def interrupted(ctx):
        ctx.stop.set()  # Ctrl-C during collection
        return real(ctx)

    monkeypatch.setattr(main_mod, "run_once", interrupted)
    monkeypatch.setattr(main_mod.signal, "signal", lambda *a: None)
    assert main(["--data-dir", str(tmp_path), "--once"]) == 1


def test_once_exits_non_zero_when_the_rrd_import_fails(tmp_path, repeater, influx):
    _cli_config(tmp_path, repeater.url, influx.url, initial_backfill_hours=1)
    repeater.http_errors["/api/rrd_data"] = (500, None)
    assert main(["--data-dir", str(tmp_path), "--once"]) == 1


def test_cli_wait_for_the_repeater_ends_on_time(make_config, monkeypatch):
    import time

    from openhop_influxdb_plugin import main as main_mod

    cfg = make_config(request_timeout_seconds=30)
    api = RepeaterAPI(cfg)
    timeouts = []

    def slow_fail(path, params=None, timeout=None):
        timeouts.append(timeout)
        raise RepeaterAPIError("down")

    monkeypatch.setattr(api, "get_raw", slow_fail)
    started = time.monotonic()
    assert main_mod.wait_for_repeater_tag(api, cfg, threading.Event(), give_up_after=1.0) is None
    assert time.monotonic() - started < 2.5
    assert all(t <= 1.0 + 1e-6 for t in timeouts[1:])  # never longer than the time left


def test_set_aside_state_copies_never_replace_each_other(tmp_path):
    path = tmp_path / "state.json"
    for _ in range(3):  # three corrupt starts within one second
        path.write_text("{broken")
        PersistentState(path)
    assert len(list(tmp_path.glob("state.json.unreadable*"))) == 3
