import json
import threading
from pathlib import Path

import pytest

from openhop_influxdb_plugin.lineprotocol import encode
from openhop_influxdb_plugin.repeater_api import RepeaterAPI
from openhop_influxdb_plugin.spool import Spool
from openhop_influxdb_plugin.state import PersistentState
from openhop_influxdb_plugin.status import Status
from openhop_influxdb_plugin.streams import packets as packets_mod
from openhop_influxdb_plugin.streams.base import StreamContext
from openhop_influxdb_plugin.streams.logs import LogStream, iter_sse, log_to_point
from openhop_influxdb_plugin.streams.metrics import MetricsStream
from openhop_influxdb_plugin.streams.packets import (
    PacketStream,
    packet_to_point,
    packet_tx_points,
)
from openhop_influxdb_plugin.streams.snapshots import (
    SnapshotStream,
    advert_points,
    flatten_numeric,
    generic_points,
    radio_points,
)
from openhop_influxdb_plugin.writer import InfluxWriter

from .conftest import PACKETS, STATS


class CaptureWriter(InfluxWriter):
    def __init__(self, config):
        super().__init__(config, Spool(Path("/nonexistent"), 0))
        self.points = []

    def submit(self, points):
        points = list(points)
        self.points.extend(points)
        return len(points)

    def submit_when_room(self, points, stop):
        return self.submit(points)  # captures instantly: there is always room

    def measurements(self):
        return {p.measurement for p in self.points}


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


def test_metrics_stream_maps_collector_samples(ctx, repeater):
    c = ctx()
    assert MetricsStream(c).poll() > 0
    names = c.writer.measurements()
    assert "openhop_repeater_up" in names
    assert "openhop_repeater_neighbors" in names
    up = next(p for p in c.writer.points if p.measurement == "openhop_repeater_up")
    assert up.fields == {"value": 1.0}
    assert all(h.get("X-API-Key") == "secret-token" for _, _, h in repeater.requests)


def test_metrics_stream_reports_failure_with_up_zero(ctx, repeater):
    repeater.token = "other"
    c = ctx()
    with pytest.raises(RuntimeError, match="401"):
        MetricsStream(c).poll()
    up = next(p for p in c.writer.points if p.measurement == "openhop_repeater_up")
    assert up.fields == {"value": 0.0}


def test_packet_to_point_from_db_row():
    point = packet_to_point(PACKETS[0], include_payload=False, include_raw=False)
    assert point.measurement == "openhop_packet"
    assert point.tags == {
        "type": "4",
        "type_name": "ADVERT",
        "route": "1",
        "route_name": "FLOOD",
        "transmitted": "true",
        "is_duplicate": "false",
        "dropped": "false",
    }
    assert point.fields["rssi"] == -95.0 and point.fields["hop_count"] == 2.0
    assert point.fields["original_path"] == "aa,bb"
    assert "payload" not in point.fields
    assert (
        packet_to_point(PACKETS[0], include_payload=True, include_raw=False).fields["payload"]
        == "00ff"
    )


def test_advert_packet_tags_advertiser_pubkey():
    pubkey = "AB" * 32
    advert = dict(PACKETS[0], payload=pubkey + "00ff" * 40)
    point = packet_to_point(advert, include_payload=False, include_raw=False)
    assert point.tags["src_pubkey"] == pubkey.lower()
    assert "payload" not in point.fields
    for record in (PACKETS[0], dict(advert, payload="zz" * 40), dict(advert, type=2)):
        tags = packet_to_point(record, include_payload=False, include_raw=False).tags
        assert "src_pubkey" not in tags


def test_packet_ws_record_and_db_row_share_series_and_time():
    ws_record = dict(PACKETS[1], transmitted=False, is_duplicate=True, airtime_ms=12.5)
    ws_record.pop("id")
    a = packet_to_point(ws_record, include_payload=False, include_raw=False)
    b = packet_to_point(PACKETS[1], include_payload=False, include_raw=False)
    assert a.tags == b.tags and a.time_ns == b.time_ns
    assert a.tags["drop_reason"] == "duplicate"


def test_packet_backfill_uses_initial_window_then_cursor(ctx, repeater):
    c = ctx(initial_backfill_hours=1)
    stream = PacketStream(c)
    assert stream.backfill() == 2
    assert {p.fields["packet_hash"] for p in c.writer.points} == {"cafef00d", "deadbeef"}
    assert stream.last_ts == PACKETS[0]["timestamp"]
    c.writer.points.clear()
    assert stream.backfill() == 1  # only rows >= cursor (the newest is re-sent idempotently)


def test_interrupted_backfill_does_not_advance_cursor(ctx, monkeypatch):
    c = ctx(initial_backfill_hours=1)
    stream = PacketStream(c)
    monkeypatch.setattr(packets_mod, "BACKFILL_PAGE", 1)
    calls = []
    real_get = c.api.get

    def flaky_get(path, params=None):
        calls.append(params["offset"])
        if len(calls) == 2:
            raise RuntimeError("connection reset")
        return real_get(path, params)

    monkeypatch.setattr(c.api, "get", flaky_get)
    with pytest.raises(RuntimeError):
        stream.backfill()
    assert stream.last_ts is None
    assert c.state.get("packets_last_timestamp") is None


def test_backfill_waits_for_writer_queue(ctx, monkeypatch):
    c = ctx(initial_backfill_hours=1)
    stream = PacketStream(c)
    queued = [c.writer.max_queue, c.writer.max_queue, 0]
    monkeypatch.setattr(c.writer, "queued", lambda: queued.pop(0) if queued else 0)
    assert stream.backfill() == 2
    assert queued == []


def test_immediate_websocket_close_hints_at_token(ctx, monkeypatch):
    c = ctx(initial_backfill_hours=0)
    fake = FakeWS([], threading.Event())
    monkeypatch.setattr(packets_mod.websocket, "create_connection", lambda *a, **k: fake)
    with pytest.raises(RuntimeError, match="check repeater_api_token"):
        PacketStream(c).run_once()


class FakeWS:
    def __init__(self, messages, stop):
        self.messages = list(messages)
        self.sent = []
        self.stop = stop
        self.sock = None

    def settimeout(self, _):
        pass

    def recv(self):
        if not self.messages:
            self.stop.set()
            raise packets_mod.websocket.WebSocketConnectionClosedException()
        return self.messages.pop(0)

    def send(self, data):
        self.sent.append(data)

    def close(self):
        pass


def test_packet_stream_websocket(ctx, monkeypatch):
    c = ctx(initial_backfill_hours=0)
    live = dict(PACKETS[0], id=None, timestamp=PACKETS[0]["timestamp"] + 100)
    msgs = [
        json.dumps({"type": "ping"}),
        json.dumps({"type": "stats", "data": {}}),
        json.dumps({"type": "packet", "data": live}),
    ]
    fake = FakeWS(msgs, c.stop)
    seen = {}

    def create_connection(url, header, timeout, sslopt, redirect_limit):
        seen.update(url=url, header=header, redirect_limit=redirect_limit)
        return fake

    monkeypatch.setattr(packets_mod.websocket, "create_connection", create_connection)
    stream = PacketStream(c)
    stream.run_once()
    assert seen["url"].startswith("ws://127.0.0.1:") and seen["url"].endswith("/ws/packets")
    assert seen["header"] == ["X-API-Key: secret-token"]
    assert seen["redirect_limit"] == 0  # the API key never follows a redirect
    assert fake.sent == ['{"type": "pong"}']
    assert len(c.writer.points) == 1
    assert c.state.get("packets_last_timestamp") == live["timestamp"]


def test_iter_sse_parsing():
    lines = [
        "event: connected",
        'data: {"latest_id": 5}',
        "",
        ": comment",
        "event: log",
        "id: 6",
        'data: {"a":',
        "data: 1}",
        "",
    ]
    assert list(iter_sse(iter(lines))) == [
        ("connected", None, '{"latest_id": 5}'),
        ("log", "6", '{"a":\n1}'),
    ]


def test_log_to_point_levels_and_unique_time():
    entry = {
        "id": 1001,
        "timestamp": "2026-10-02T10:00:00.000001",
        "level": "INFO",
        "logger": "Engine",
        "message": "hello",
    }
    p = log_to_point(entry, 20)
    assert p.tags == {"level": "INFO", "logger": "Engine"}
    assert p.fields["message"] == "hello"
    assert p.time_ns % 1000 == 1
    assert log_to_point(dict(entry, level="DEBUG"), 20) is None


class FakeSSE:
    def __init__(self, lines):
        self.lines = lines

    def iter_lines(self, decode_unicode):
        return iter(self.lines)

    def close(self):
        pass


def test_log_stream_resets_cursor_after_repeater_restart(ctx, monkeypatch):
    c = ctx()
    stream = LogStream(c)
    stream.cursor = 500
    entry = {
        "id": 3,
        "timestamp": "2026-10-02T10:00:00",
        "level": "WARNING",
        "logger": "x",
        "message": "m",
    }
    lines = [
        "event: connected",
        'data: {"latest_id": 3}',
        "",
        "event: log",
        "id: 3",
        "data: " + json.dumps({"type": "log", "entry": entry}),
        "",
    ]
    requests = []

    def stream_fn(path, headers, read_timeout):
        requests.append(dict(headers))
        return FakeSSE(lines)

    monkeypatch.setattr(c.api, "stream", stream_fn)
    # The server filters this connection against the stale id, so drop it at once...
    assert stream.run_once() is True
    assert requests == [{"Last-Event-ID": "500"}]
    assert stream.cursor is None and c.writer.points == []
    # ...and reconnect without Last-Event-ID to receive the new buffer.
    with pytest.raises(RuntimeError, match="ended"):
        stream.run_once()
    assert requests[1] == {}
    assert stream.cursor == 3
    assert [p.fields["message"] for p in c.writer.points] == ["m"]


def test_snapshot_stream(ctx):
    c = ctx()
    assert SnapshotStream(c).poll() > 0
    names = c.writer.measurements()
    assert {"openhop_advert", "openhop_radio", "openhop_gps", "openhop_db"} <= names
    gps = next(p for p in c.writer.points if p.measurement == "openhop_gps")
    assert gps.fields["latitude"] == 40.0 and gps.fields["fix_valid"] == 1.0
    db = next(p for p in c.writer.points if p.measurement == "openhop_db")
    assert db.fields == {"packets": 2.0, "size_bytes": 4096.0}


def test_locations_can_be_disabled():
    points = advert_points(STATS["neighbors"], 1, include_locations=False)
    assert "latitude" not in points[0].fields
    assert points[0].tags["pubkey"] == "ab12cd34"
    assert points[0].fields["node_name"] == "Alice"


def test_flatten_and_generic_list():
    assert flatten_numeric({"a": 1, "b": {"c": True, "s": "x"}, "l": [1, 2]}) == {
        "a": 1.0,
        "b_c": 1.0,
        "l_count": 2.0,
    }
    points = generic_points("rooms", [{"name": "General", "clients": 3}, "junk"], 7)
    assert [(p.tags, p.fields) for p in points] == [
        ({"item": "General"}, {"clients": 3.0}),
        ({"item": "_all"}, {"items": 2.0}),
    ]
    assert encode(points[0]) == "openhop_rooms,item=General clients=3.0 7"


def test_radio_points_multi_radio_inherits_top_level_settings():
    stats = {
        "radio_type": "sx1262",
        "radio_stack": {"mode": "multi", "radio_ids": ["SP0.0", "SP0.1"], "default_radio": "SP0.0"},
        "radios": [
            {"id": "SP0.0", "sx1262": {"bus_id": 0}},
            {
                "id": "SP0.1",
                "radio_type": "sx1262_ch341",
                "radio": {"frequency": 864200000, "spreading_factor": 11},
                "modem_tcp": {"token": "secret"},
            },
        ],
        "config": {"radio": {"frequency": 869618000, "tx_power": 14, "bandwidth": 62500}},
    }
    points = {p.tags["radio_id"]: p for p in radio_points(stats, 5)}
    assert points["SP0.0"].tags == {"radio_id": "SP0.0", "radio_type": "sx1262", "default": "true"}
    assert points["SP0.0"].fields == {
        "configured": 1.0,
        "frequency_hz": 869618000.0,
        "tx_power_dbm": 14.0,
        "bandwidth_hz": 62500.0,
    }
    assert points["SP0.1"].tags["radio_type"] == "sx1262_ch341"
    assert points["SP0.1"].tags["default"] == "false"
    assert points["SP0.1"].fields == {
        "configured": 1.0,
        "frequency_hz": 864200000.0,
        "spreading_factor": 11.0,
    }
    assert "secret" not in "".join(encode(p) or "" for p in points.values())


def test_radio_points_single_radio_uses_stack_id():
    stats = {
        "radio_type": "sx1262",
        "radio_stack": {"mode": "single", "radio_ids": ["radio0"], "default_radio": "radio0"},
        "radios": [],
        "config": {"radio": {"frequency": 869618000}},
    }
    [point] = radio_points(stats, 5)
    assert point.tags == {"radio_id": "radio0", "radio_type": "sx1262", "default": "true"}
    assert point.fields["frequency_hz"] == 869618000.0
    assert radio_points({}, 5)[0].tags["radio_id"] == "radio0"
    assert radio_points(None, 5) == []


def _forwarded(**extra):
    return {"timestamp": 100.0, "type": 5, "transmitted": 1, "airtime_ms": 50, **extra}


def test_tx_fanout_gives_one_point_per_egress_radio():
    for ids in (["SP0.0", "SP0.1"], '["SP0.0", "SP0.1"]'):
        record = _forwarded(tx_radio_id="SP0.0", tx_radio_ids=ids)
        points = packet_tx_points(record)
        assert [p.tags["radio_id"] for p in points] == ["SP0.0", "SP0.1"]
        assert all(p.measurement == "openhop_packet_tx" for p in points)
        assert len({encode(p, {}) for p in points}) == 2  # distinct series, no overwrite
        packet = packet_to_point(record, include_payload=False, include_raw=False)
        assert packet.fields["tx_radio_ids"] == "SP0.0,SP0.1"
        assert packet.fields["tx_radio_count"] == 2.0


def test_tx_fanout_falls_back_to_primary_radio():
    assert [p.tags["radio_id"] for p in packet_tx_points(_forwarded(tx_radio_id="SP0.1"))] == [
        "SP0.1"
    ]
    assert packet_tx_points(_forwarded(transmitted=0, tx_radio_ids=["SP0.0"])) == []
    assert packet_tx_points(_forwarded()) == []  # single radio: no ids at all


def test_radio_points_prefer_effective_profiles():
    stats = {
        "config": {"radio": {"frequency": 1, "spreading_factor": 1}},
        "radio_stack": {"radio_ids": ["SP0.0", "SP0.1"], "default_radio": "SP0.1"},
        "radios": [{"id": "SP0.0", "radio": {"frequency": 869525000}}, {"id": "SP0.1"}],
        "radio_profiles": [
            {
                "radio_id": "SP0.0",
                "radio_type": "sx1262",
                "frequency_hz": 869525000,
                "bandwidth_hz": 62500,
                "spreading_factor": 8,
                "coding_rate": 8,
                "preamble_length": 17,
                "tx_power": 22,
            },
            {
                "radio_id": "SP0.1",
                "radio_type": "sx1262",
                "frequency_hz": 869618000,
                "bandwidth_hz": 62500,
                "spreading_factor": 8,
                "coding_rate": 8,
                "preamble_length": 17,
                "tx_power": None,
            },
        ],
    }
    points = {p.tags["radio_id"]: p for p in radio_points(stats, 5)}
    # SP0.0 overrides only its frequency; the inherited settings come from the profile.
    assert points["SP0.0"].fields["spreading_factor"] == 8.0
    assert points["SP0.0"].fields["bandwidth_hz"] == 62500.0
    assert points["SP0.0"].fields["tx_power_dbm"] == 22.0
    assert "tx_power_dbm" not in points["SP0.1"].fields
    assert points["SP0.1"].tags["default"] == "true"


# -- hardening: redirects, secrets in URLs, reconnect backoff ---------------------------


def test_api_key_never_follows_a_redirect(make_config):
    import threading as _t
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

    from openhop_influxdb_plugin.repeater_api import RepeaterAPI, RepeaterAPIError

    seen = []

    class Elsewhere(BaseHTTPRequestHandler):
        def log_message(self, *a):
            pass

        def do_GET(self):
            seen.append(self.headers.get("X-API-Key"))
            self.send_response(200)
            self.send_header("Content-Length", "2")
            self.end_headers()
            self.wfile.write(b"{}")

    other = ThreadingHTTPServer(("127.0.0.1", 0), Elsewhere)
    _t.Thread(target=other.serve_forever, args=(0.05,), daemon=True).start()
    target = f"http://127.0.0.1:{other.server_address[1]}/"

    class Redirect(BaseHTTPRequestHandler):
        def log_message(self, *a):
            pass

        def do_GET(self):
            self.send_response(302)
            self.send_header("Location", target)
            self.send_header("Content-Length", "0")
            self.end_headers()

    origin = ThreadingHTTPServer(("127.0.0.1", 0), Redirect)
    _t.Thread(target=origin.serve_forever, args=(0.05,), daemon=True).start()
    try:
        api = RepeaterAPI(make_config(repeater_url=f"http://127.0.0.1:{origin.server_address[1]}"))
        with pytest.raises(RepeaterAPIError, match="redirected"):
            api.get_raw("/api/stats")
        with pytest.raises(RepeaterAPIError):
            api.stream("/api/logs_stream")
        assert seen == []  # the key never reached the other host
    finally:
        origin.shutdown()
        other.shutdown()


def test_credentials_in_urls_are_masked(make_config):
    from openhop_influxdb_plugin.config import redact_url

    cfg = make_config(influx_url="https://user:secret@influx.example:8086")
    shown = json.dumps(cfg.redacted())
    assert "secret" not in shown and "influx.example:8086" in shown
    assert redact_url("ws://a:b@host/ws/packets") == "ws://***@host/ws/packets"
    assert redact_url("http://host:8000") == "http://host:8000"


@pytest.mark.parametrize("content", [b"\xff\xfe{}", None])
def test_unreadable_config_is_reported_not_a_crash(tmp_path, content):
    from openhop_influxdb_plugin.config import ConfigError, load_config

    path = tmp_path / "config.json"
    if content is None:
        path.mkdir()  # cannot be read as a file
    else:
        path.write_bytes(content)
    with pytest.raises(ConfigError, match="cannot be read"):
        load_config(tmp_path)


def test_reconnect_backoff_resets_after_a_healthy_session(make_config, tmp_path, monkeypatch):
    from openhop_influxdb_plugin.streams import base as base_mod

    waits = []
    stop = threading.Event()

    class Flaky(base_mod.StreamWorker):
        stream_name = "flaky"
        runs = 0

        def run_once(self):
            Flaky.runs += 1
            if Flaky.runs == 5:
                clock["now"] += 120  # this session ran for two minutes, then dropped
            raise RuntimeError("disconnected")

    clock = {"now": 0.0}
    monkeypatch.setattr(base_mod.time, "monotonic", lambda: clock["now"])

    def wait(timeout=None):
        waits.append(timeout)
        return len(waits) >= 6

    stop.wait = wait
    cfg = make_config()
    ctx = StreamContext(cfg, None, None, Status(), None, tmp_path, stop)
    Flaky(ctx).run()
    assert waits == [1.0, 2.0, 4.0, 8.0, 1.0, 2.0]  # reset after the long session


# -- review round 4 ---------------------------------------------------------------------


def _redirecting_pair():
    import threading as _t
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

    seen = []

    class Elsewhere(BaseHTTPRequestHandler):
        def log_message(self, *a):
            pass

        def do_GET(self):
            seen.append(self.headers.get("X-API-Key"))
            body = b"{}"
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    other = ThreadingHTTPServer(("127.0.0.1", 0), Elsewhere)
    _t.Thread(target=other.serve_forever, args=(0.05,), daemon=True).start()
    target = f"http://localhost:{other.server_address[1]}"

    class Redirect(BaseHTTPRequestHandler):
        def log_message(self, *a):
            pass

        def do_GET(self):
            self.send_response(302)
            self.send_header("Location", target + self.path)
            self.send_header("Content-Length", "0")
            self.end_headers()

    origin = ThreadingHTTPServer(("127.0.0.1", 0), Redirect)
    _t.Thread(target=origin.serve_forever, args=(0.05,), daemon=True).start()
    return origin, other, seen


def test_metrics_collector_never_follows_a_redirect_with_the_key(make_config, tmp_path):
    origin, other, seen = _redirecting_pair()
    try:
        cfg = make_config(repeater_url=f"http://127.0.0.1:{origin.server_address[1]}")
        stream = MetricsStream(
            StreamContext(cfg, None, None, Status(), None, tmp_path, threading.Event())
        )
        stream.collector.collect_safe()
        assert seen == []  # the key never reached the other host
    finally:
        origin.shutdown()
        other.shutdown()


def test_startup_probe_falls_back_to_the_configured_timeout(make_config, monkeypatch):
    from openhop_influxdb_plugin import main as main_mod
    from openhop_influxdb_plugin.repeater_api import RepeaterAPIError

    cfg = make_config(request_timeout_seconds=30)
    api = RepeaterAPI(cfg)
    seen = []

    def get_raw(path, params=None, timeout=None):
        seen.append(timeout)
        if len(seen) < 3:
            raise RepeaterAPIError("read timed out")  # a slow Repeater
        return {"config": {"node_name": "x"}}

    monkeypatch.setattr(api, "get_raw", get_raw)
    stop = threading.Event()
    stop.wait = lambda timeout=None: False
    assert main_mod.wait_for_repeater_tag(api, cfg, stop) == "x"
    assert seen[0] == main_mod.TAG_PROBE_TIMEOUT and seen[1:] == [30, 30]


def test_websocket_redirect_is_refused_on_any_library_version(ctx, monkeypatch):
    class RedirectedWS:
        def getstatus(self):
            return 302

        def settimeout(self, t):
            pass

        def close(self):
            pass

    monkeypatch.setattr(packets_mod.websocket, "create_connection", lambda *a, **k: RedirectedWS())
    with pytest.raises(RuntimeError, match="redirect"):
        PacketStream(ctx()).run_once()


def test_ipv6_credentials_are_masked_into_a_valid_url():
    from openhop_influxdb_plugin.config import redact_url

    assert redact_url("http://u:p@[::1]:8086") == "http://***@[::1]:8086"


def test_metrics_collector_optional_endpoints_never_follow_a_redirect(make_config, tmp_path):
    import threading as _t
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

    origin, other, seen = _redirecting_pair()
    target = f"http://localhost:{other.server_address[1]}"

    class StatsOnly(BaseHTTPRequestHandler):
        """/api/stats answers; every other endpoint redirects to another host."""

        def log_message(self, *a):
            pass

        def do_GET(self):
            if self.path.startswith("/api/stats"):
                body = json.dumps(STATS).encode()
                self.send_response(200)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return
            self.send_response(302)
            self.send_header("Location", target + self.path)
            self.send_header("Content-Length", "0")
            self.end_headers()

    mixed = ThreadingHTTPServer(("127.0.0.1", 0), StatsOnly)
    _t.Thread(target=mixed.serve_forever, args=(0.05,), daemon=True).start()
    try:
        cfg = make_config(repeater_url=f"http://127.0.0.1:{mixed.server_address[1]}")
        stream = MetricsStream(
            StreamContext(cfg, None, None, Status(), None, tmp_path, threading.Event())
        )
        stream.collector.collect_safe()
        assert seen == []
    finally:
        for s in (mixed, origin, other):
            s.shutdown()
