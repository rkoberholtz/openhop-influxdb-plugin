from __future__ import annotations

import gzip
import json
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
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


class FakeRepeater:
    def __init__(self):
        self.requests: list[tuple[str, dict, dict]] = []
        self.token = "secret-token"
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
                    rows = [p for p in PACKETS if p["timestamp"] >= start]
                    offset = int(query.get("offset", 0))
                    return self._json(200, {"success": True, "data": rows[offset:]})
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
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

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
                code = outer.responses.pop(0) if outer.responses else 204
                if code == 204:
                    query = {k: v[0] for k, v in parse_qs(parts.query).items()}
                    outer.writes.append((parts.path, query, dict(self.headers), body.decode()))
                self.send_response(code)
                self.send_header("Content-Length", "0")
                self.end_headers()

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    @property
    def lines(self) -> list[str]:
        return [line for w in self.writes for line in w[3].splitlines() if line]

    def close(self):
        self.server.shutdown()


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
