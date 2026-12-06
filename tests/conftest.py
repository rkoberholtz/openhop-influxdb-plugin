from __future__ import annotations

import contextlib
import gzip
import json
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import pytest

from openhop_influxdb_plugin.config import parse_config

NOW = time.time()

STATS = {
    "rx_count": 120,
    "forwarded_count": 80,
    "dropped_count": 3,
    "uptime_seconds": 3600,
    "noise_floor_dbm": -112.5,
    "site_name": "Hilltop",
    "version": "0.3.1",
    "config": {"node_name": "hilltop-rpt"},
    "neighbors": {
        "ab12cd34": {
            "node_name": "Alice",
            "is_repeater": False,
            "route_type": 1,
            "contact_type": "Chat Node",
            "latitude": 40.1,
            "longitude": -75.2,
            "first_seen": NOW - 7200,
            "last_seen": NOW - 60,
            "rssi": -90,
            "snr": 7.5,
            "advert_count": 4,
            "zero_hop": True,
        }
    },
}

PACKETS = [
    {
        "id": 2,
        "timestamp": NOW - 10,
        "type": 4,
        "route": 1,
        "length": 100,
        "rssi": -95,
        "snr": 6.25,
        "score": 0.8,
        "transmitted": 1,
        "is_duplicate": 0,
        "drop_reason": None,
        "packet_hash": "deadbeef",
        "original_path": '["aa", "bb"]',
        "forwarded_path": '["aa", "bb", "cc"]',
        "payload": "00ff",
    },
    {
        "id": 1,
        "timestamp": NOW - 20,
        "type": 2,
        "route": 2,
        "length": 40,
        "rssi": -101,
        "snr": -3,
        "transmitted": 0,
        "is_duplicate": 1,
        "drop_reason": "duplicate",
        "packet_hash": "cafef00d",
    },
]


DAY = 86400

# History older than the 24 h default window, to prove "all" reaches it.
ADVERTS = [
    {
        "timestamp": NOW - 20 * DAY,
        "pubkey": "ab12cd34",
        "node_name": "Alice",
        "is_repeater": 0,
        "route_type": 1,
        "contact_type": "Chat Node",
        "latitude": 40.1,
        "longitude": -75.2,
        "first_seen": NOW - 20 * DAY,
        "last_seen": NOW - 20 * DAY,
        "rssi": -91,
        "snr": 6.0,
        "advert_count": 1,
        "is_new_neighbor": 1,
        "zero_hop": 1,
    },
    {
        "timestamp": NOW - 2 * DAY,
        "pubkey": "ab12cd34",
        "node_name": "Alice",
        "is_repeater": 0,
        "route_type": 1,
        "contact_type": "Chat Node",
        "latitude": 40.1,
        "longitude": -75.2,
        "first_seen": NOW - 20 * DAY,
        "last_seen": NOW - 2 * DAY,
        "rssi": -88,
        "snr": 7.0,
        "advert_count": 2,
        "is_new_neighbor": 0,
        "zero_hop": 1,
    },
]
NOISE = [{"timestamp": NOW - h * 3600, "noise_floor_dbm": -110.0 - h % 3} for h in range(0, 600)]
CRC = [{"timestamp": NOW - 10 * DAY, "count": 1}, {"timestamp": NOW - 60, "count": 2}]


def rrd_payload(start: int, end: int) -> dict:
    """Mimic rrdtool fetch: the finest archive that covers [start, end]."""
    age = NOW - start
    step = 60 if age <= 7 * DAY + 60 else 300 if age <= 30 * DAY + 300 else 3600
    stamps = list(range(start - start % step + step, end, step))[:50]
    return {
        "start_time": start,
        "end_time": end,
        "step": step,
        "timestamps": stamps,
        "metrics": {
            "rx_count": [0.5] * len(stamps),
            "avg_rssi": [-95.0] * (len(stamps) - 1) + [None],
        },
        "packet_types": {"type_4": [0.1] * len(stamps)},
        "data_source": "rrd",
    }


class FakeRepeater:
    def __init__(self):
        self.requests: list[tuple[str, dict, dict]] = []
        self.token = "secret-token"
        self.packets = list(PACKETS)
        self.rrd_source = "rrd"
        # path -> 1-based request numbers (per path) answered like the Repeater does
        # when its database read fails: success, with no rows.
        self.db_errors: dict[str, set[int]] = {}
        # path -> (HTTP status, request numbers or None for every request)
        self.http_errors: dict[str, tuple[int, set[int] | None]] = {}
        self._calls: dict[str, int] = {}
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_GET(self):
                parts = urlsplit(self.path)
                query = {k: v[0] for k, v in parse_qs(parts.query).items()}
                outer.requests.append((parts.path, query, dict(self.headers)))
                if self.headers.get("X-API-Key") != outer.token:
                    return self._json(401, {"error": "unauthorized"})
                n = outer._calls[parts.path] = outer._calls.get(parts.path, 0) + 1
                code, which = outer.http_errors.get(parts.path, (0, set()))
                if code and (which is None or n in which):
                    return self._json(code, {"error": "injected"})
                if n in outer.db_errors.get(parts.path, ()) and parts.path == "/api/stats":
                    # get_neighbors() failing inside /api/stats: no neighbors
                    return self._json(200, dict(STATS, neighbors={}))
                if n in outer.db_errors.get(parts.path, ()):
                    empty = (
                        []
                        if parts.path
                        not in (
                            "/api/noise_floor_history",
                            "/api/crc_error_history",
                        )
                        else {"history": []}
                    )
                    return self._json(200, {"success": True, "data": empty})
                if parts.path == "/api/stats":
                    return self._json(200, STATS)
                if parts.path == "/api/gps":
                    return self._json(
                        200,
                        {
                            "success": True,
                            "data": {
                                "enabled": True,
                                "status": {"state": "fix", "fix_valid": True},
                                "position": {"latitude": 40.0, "longitude": -75.0},
                                "satellites": {"used_count": 7},
                            },
                        },
                    )
                if parts.path == "/api/bulk_packets":
                    start = float(query.get("start_timestamp", 0))
                    end = float(query.get("end_timestamp", 1e12))
                    rows = sorted(
                        (p for p in outer.packets if start <= p["timestamp"] <= end),
                        key=lambda p: p["timestamp"],
                        reverse=True,
                    )
                    offset, limit = int(query.get("offset", 0)), int(query.get("limit", 1000))
                    return self._json(200, {"success": True, "data": rows[offset : offset + limit]})
                if parts.path == "/api/adverts_by_contact_type":
                    cutoff = NOW - int(query["hours"]) * 3600
                    rows = [
                        a
                        for a in ADVERTS
                        if a["contact_type"] == query["contact_type"] and a["timestamp"] > cutoff
                    ][::-1]
                    offset, limit = int(query["offset"]), int(query["limit"])
                    return self._json(200, {"success": True, "data": rows[offset : offset + limit]})
                if parts.path == "/api/noise_floor_history":
                    cutoff = NOW - int(query["hours"]) * 3600
                    rows = [n for n in NOISE if n["timestamp"] > cutoff]
                    offset, limit = int(query["offset"]), int(query["limit"])
                    page = rows[offset : offset + limit][::-1]
                    return self._json(200, {"success": True, "data": {"history": page}})
                if parts.path == "/api/crc_error_history":
                    cutoff = NOW - int(query["hours"]) * 3600
                    rows = [c for c in CRC if c["timestamp"] > cutoff]
                    return self._json(200, {"success": True, "data": {"history": rows}})
                if parts.path == "/api/rrd_data":
                    data = rrd_payload(int(query["start_time"]), int(query["end_time"]))
                    data["data_source"] = outer.rrd_source
                    return self._json(200, {"success": True, "data": data})
                if parts.path == "/api/db_stats":
                    return self._json(
                        200, {"success": True, "data": {"packets": 2, "size": {"bytes": 4096}}}
                    )
                return self._json(404, {"error": "not found"})

            def _json(self, code, body):
                raw = json.dumps(body).encode()
                self.send_response(code)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"
        threading.Thread(target=self.server.serve_forever, args=(0.05,), daemon=True).start()

    def close(self):
        self.server.shutdown()


class FakeInflux:
    def __init__(self):
        self.writes: list[tuple[str, dict, dict, str]] = []
        self.responses: list[int] = []  # queued status codes; default 204
        # InfluxDB 1.x mode: when not None, /write needs ?db= to be in this set and
        # POST /query can CREATE DATABASE (only if v1_admin).
        self.v1_databases: set[str] | None = None
        self.v1_admin = True
        self.queries: list[str] = []
        # When set, each write blocks until ``release`` is set (``arrived`` marks it).
        self.hold = False
        self.arrived = threading.Event()
        self.release = threading.Event()
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def _reply(self, code, payload=None):
                raw = json.dumps(payload).encode() if payload is not None else b""
                self.send_response(code)
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

            def do_POST(self):
                parts = urlsplit(self.path)
                length = int(self.headers.get("Content-Length", 0))
                body = self.rfile.read(length)
                if parts.path == "/query":
                    q = parse_qs(body.decode())["q"][0]
                    outer.queries.append(q)
                    if not outer.v1_admin:
                        return self._reply(403, {"error": "requires admin privilege"})
                    outer.v1_databases.add(q.split('"')[1])
                    return self._reply(200, {"results": [{"statement_id": 0}]})
                if outer.v1_databases is not None:
                    db = parse_qs(parts.query).get("db", [""])[0]
                    if db not in outer.v1_databases:
                        return self._reply(404, {"error": f'database not found: "{db}"'})
                if self.headers.get("Content-Encoding") == "gzip":
                    body = gzip.decompress(body)
                if outer.hold:
                    outer.arrived.set()
                    outer.release.wait(10)
                code = outer.responses.pop(0) if outer.responses else 204
                if code == 204:
                    query = {k: v[0] for k, v in parse_qs(parts.query).items()}
                    outer.writes.append((parts.path, query, dict(self.headers), body.decode()))
                self.send_response(code)
                self.send_header("Content-Length", "0")
                self.end_headers()

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"
        threading.Thread(target=self.server.serve_forever, args=(0.05,), daemon=True).start()

    @property
    def lines(self) -> list[str]:
        return [line for w in self.writes for line in w[3].splitlines() if line]

    def close(self):
        self.release.set()
        self.server.shutdown()


@pytest.fixture(autouse=True)
def fast_empty_page_checks(monkeypatch):
    """Empty pages are re-read a few seconds apart in production; tests that check
    that timing set the delays themselves."""
    monkeypatch.setattr(
        "openhop_influxdb_plugin.streams.base.EMPTY_PAGE_RETRY_DELAYS", (0.01, 0.01, 0.01)
    )


@pytest.fixture
def repeater():
    server = FakeRepeater()
    yield server
    server.close()


@pytest.fixture
def influx():
    server = FakeInflux()
    yield server
    server.close()


@pytest.fixture
def make_config():
    def factory(**overrides):
        raw = {
            "influx_url": "http://127.0.0.1:1",
            "influx_org": "org",
            "influx_token": "itok",
            "repeater_api_token": "secret-token",
        }
        raw.update(overrides)
        return parse_config(raw)

    return factory


@contextlib.contextmanager
def unwritable_spool(directory):
    """Make writes into a spool directory fail, even for root (CI containers run as
    root, which ignores permission bits): a plain file takes the directory's place."""
    directory = Path(directory)
    aside = directory.with_name(directory.name + ".aside")
    directory.rename(aside)
    directory.write_text("")
    try:
        yield
    finally:
        directory.unlink()
        aside.rename(directory)
