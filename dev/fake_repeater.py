"""A fake openHop Repeater for local end-to-end testing (dev only).

Serves the REST endpoints, the /ws/packets WebSocket and the /api/logs_stream
SSE feed with live, changing data shaped like Repeater @ 13eb8b2.

  .venv/bin/pip install aiohttp
  .venv/bin/python dev/fake_repeater.py --port 8765 --token dev-token
"""

from __future__ import annotations

import argparse
import asyncio
import json
import random
import time
from datetime import datetime

from aiohttp import WSMsgType, web

PACKET_TYPES = [0, 1, 2, 3, 4, 5, 8, 9]
NODES = {
    f"{i:02x}" + "a1b2c3d4e5f6" * 5 + "07": {
        "node_name": name,
        "is_repeater": rep,
        "contact_type": ctype,
        "latitude": lat,
        "longitude": lon,
    }
    for i, (name, rep, ctype, lat, lon) in enumerate(
        [
            ("Hilltop-RPT", True, "Repeater", 40.0420, -75.3790),
            ("Alice", False, "Chat Node", 40.0510, -75.3650),
            ("Bob's T-Deck", False, "Chat Node", 40.0302, -75.4011),
            ("Valley-RPT", True, "Repeater", 39.9980, -75.3320),
            ("Weather-01", False, "Sensor", 40.0700, -75.4200),
            ("General Room", False, "Room Server", None, None),
        ]
    )
}


class FakeRepeater:
    def __init__(self, token: str, radios: int = 1):
        self.token = token
        # Multi-radio stacks use ids like the SPI-bus ones a real Repeater reports.
        self.radio_ids = [f"SP0.{i}" for i in range(radios)] if radios > 1 else ["radio0"]
        self.started = time.time()
        self.counters = dict.fromkeys(
            [
                "rx_count",
                "forwarded_count",
                "dropped_count",
                "recv_flood_count",
                "recv_direct_count",
                "sent_flood_count",
                "sent_direct_count",
                "flood_dup_count",
                "direct_dup_count",
                "crc_error_count",
            ],
            0,
        )
        self.airtime_ms = 0.0
        self.packets: list[dict] = []
        self.logs: list[dict] = []
        self.ws_clients: set[web.WebSocketResponse] = set()
        self.log_waiters: list[asyncio.Queue] = []
        self.packet_id = 0
        self.log_id = 0
        self.max_packets = 50_000
        self.advert_rows: list[dict] = []
        self.noise_rows: list[dict] = []
        self.crc_rows: list[dict] = []

    # -- auth ------------------------------------------------------------------

    def authorized(self, request: web.Request) -> bool:
        return (
            request.headers.get("X-API-Key") == self.token
            or request.query.get("token") == self.token
        )

    @web.middleware
    async def auth_middleware(self, request, handler):
        if request.path.startswith("/api/") and not self.authorized(request):
            return web.json_response({"error": "Unauthorized"}, status=401)
        return await handler(request)

    # -- generators -------------------------------------------------------------

    def make_packet(self) -> dict:
        self.packet_id += 1
        ptype = random.choice(PACKET_TYPES)
        route = random.choice([1, 1, 1, 2])
        duplicate = random.random() < 0.15
        dropped = duplicate or random.random() < 0.05
        transmitted = not dropped and random.random() < 0.7
        rx_radio = random.choice(self.radio_ids)
        rx_index = self.radio_ids.index(rx_radio)
        # Bridge mode: TX on the other radio of a pair.
        tx_radio = self.radio_ids[(rx_index + 1) % len(self.radio_ids)]
        rssi = round(random.gauss(-98 - 8 * rx_index, 8))
        snr = round(random.gauss(4, 4), 2)
        hops = [f"{random.randrange(256):02x}" for _ in range(random.randint(0, 4))]
        # An ADVERT payload starts with the advertiser's 32-byte public key.
        advertiser = random.choice(list(NODES)) if ptype == 4 else None
        c = self.counters
        c["rx_count"] += 1
        c["recv_flood_count" if route == 1 else "recv_direct_count"] += 1
        if duplicate:
            c["flood_dup_count" if route == 1 else "direct_dup_count"] += 1
        if dropped:
            c["dropped_count"] += 1
        if transmitted:
            c["forwarded_count"] += 1
            c["sent_flood_count" if route == 1 else "sent_direct_count"] += 1
            self.airtime_ms += random.uniform(80, 400)
        if random.random() < 0.02:
            c["crc_error_count"] += 1
        packet = {
            "id": self.packet_id,
            "timestamp": time.time(),
            "header": f"0x{(ptype << 2) | route:02X}",
            "type": ptype,
            "route": route,
            "length": random.randint(20, 180),
            "payload_length": random.randint(10, 160),
            "rssi": rssi,
            "snr": snr,
            "score": round(random.random(), 3),
            "tx_delay_ms": round(random.uniform(0, 600), 1) if transmitted else 0,
            "airtime_ms": round(random.uniform(80, 400), 1) if transmitted else None,
            "rx_radio_id": rx_radio,
            "tx_radio_id": tx_radio if transmitted else None,
            "transmitted": transmitted,
            "is_duplicate": duplicate,
            "drop_reason": "duplicate" if duplicate else ("policy" if dropped else None),
            "packet_hash": f"{random.getrandbits(64):016x}",
            "src_hash": advertiser[:2] if advertiser else f"{random.randrange(256):02x}",
            "dst_hash": f"{random.randrange(256):02x}",
            "path_hash": f"{random.randrange(256):02x}",
            "original_path": hops or None,
            "forwarded_path": [*hops, "e7"] if transmitted else None,
            "path_hash_size": 1,
            "payload": (advertiser or "")
            + "".join(f"{random.randrange(256):02x}" for _ in range(8)),
            "raw_packet": "ab" * 12,
            "lbt_attempts": random.choice([1, 1, 1, 2, 3]) if transmitted else 0,
            "lbt_channel_busy": random.random() < 0.1,
        }
        self.packets.append(packet)
        if ptype == 4 and self.advert_rows:
            prev = next(a for a in reversed(self.advert_rows) if a["pubkey"] == advertiser)
            self.advert_rows.append(
                dict(
                    prev,
                    id=len(self.advert_rows) + 1,
                    timestamp=packet["timestamp"],
                    last_seen=packet["timestamp"],
                    rssi=rssi,
                    snr=snr,
                    advert_count=prev["advert_count"] + 1,
                    is_new_neighbor=False,
                )
            )
        if self.noise_rows and random.random() < 0.2:
            self.noise_rows.append(
                {
                    "timestamp": packet["timestamp"],
                    "noise_floor_dbm": round(random.gauss(-112, 1.5), 1),
                }
            )
        del self.packets[: -self.max_packets]
        return packet

    def make_log(self, message: str | None = None, level: str | None = None) -> dict:
        self.log_id += 1
        entry = {
            "id": self.log_id,
            "timestamp": datetime.now().isoformat(),
            "level": level or random.choice(["INFO"] * 6 + ["DEBUG", "WARNING", "ERROR"]),
            "logger": random.choice(["Engine", "PacketRouter", "HTTPServer", "Radio"]),
            "message": message
            or random.choice(
                [
                    "Forwarded flood packet",
                    "Duplicate packet suppressed",
                    "Advert received from Alice",
                    'Noise floor sample: -112.4 dBm, "quiet" channel',
                    "LBT: channel busy, backing off 120 ms",
                ]
            ),
        }
        self.logs.append(entry)
        del self.logs[:-1000]
        return entry

    def seed_history(self, packets: int = 20_000, days: int = 35) -> None:
        """Stored history like a Repeater that has been running for a while."""
        now = time.time()
        for _ in range(packets):
            packet = self.make_packet()
            packet["timestamp"] = now - random.uniform(60, days * 86400)
            packet["payload"] = packet["raw_packet"] = None  # keep memory small
        self.packets.sort(key=lambda p: p["timestamp"])
        for i in range(len(self.packets)):
            self.packets[i]["id"] = i + 1
        for pubkey, node in NODES.items():
            first = now - 30 * 86400
            ts, count = first, 0
            while ts < now:
                count += 1
                self.advert_rows.append(
                    {
                        "id": len(self.advert_rows) + 1,
                        "timestamp": ts,
                        "pubkey": pubkey,
                        **node,
                        "route_type": 1,
                        "first_seen": first,
                        "last_seen": ts,
                        "rssi": round(random.gauss(-95, 6)),
                        "snr": round(random.gauss(5, 3), 2),
                        "advert_count": count,
                        "is_new_neighbor": count == 1,
                        "zero_hop": node["is_repeater"],
                    }
                )
                ts += random.uniform(1, 3) * 3600
        ts = now - 31 * 86400
        while ts < now:
            self.noise_rows.append(
                {"timestamp": ts, "noise_floor_dbm": round(random.gauss(-112, 1.5), 1)}
            )
            ts += 300
        self.crc_rows = sorted(
            ({"timestamp": now - random.uniform(0, 31 * 86400), "count": 1} for _ in range(60)),
            key=lambda c: c["timestamp"],
        )

    async def producer(self) -> None:
        while True:
            await asyncio.sleep(random.uniform(0.3, 1.5))
            packet = self.make_packet()
            message = json.dumps({"type": "packet", "data": packet})
            for ws in list(self.ws_clients):
                try:
                    await ws.send_str(message)
                except ConnectionError:
                    self.ws_clients.discard(ws)
            if random.random() < 0.5:
                entry = self.make_log()
                for q in list(self.log_waiters):
                    q.put_nowait(entry)

    async def heartbeat(self) -> None:
        while True:
            await asyncio.sleep(30)
            for ws in list(self.ws_clients):
                try:
                    await ws.send_str(json.dumps({"type": "ping"}))
                except ConnectionError:
                    self.ws_clients.discard(ws)

    # -- handlers ----------------------------------------------------------------

    @staticmethod
    def ok(data, **extra):
        return web.json_response({"success": True, "data": data, **extra})

    async def stats(self, request):
        now = time.time()
        recent = self.packets[-50:]
        neighbors = {}
        for pubkey, node in NODES.items():
            neighbors[pubkey] = {
                **node,
                "route_type": 1,
                "first_seen": self.started - 86400,
                "last_seen": now - random.uniform(5, 900),
                "rssi": round(random.gauss(-95, 6)),
                "snr": round(random.gauss(5, 3), 2),
                "advert_count": random.randint(5, 80),
                "zero_hop": node["is_repeater"],
            }
        return web.json_response(
            {
                **self.counters,
                "uptime_seconds": now - self.started,
                "rx_per_hour": self.counters["rx_count"] * 3600 / max(1, now - self.started),
                "forwarded_per_hour": self.counters["forwarded_count"]
                * 3600
                / max(1, now - self.started),
                "noise_floor_dbm": round(random.gauss(-112, 1.5), 1),
                "utilization_percent": round(random.uniform(2, 18), 2),
                "total_airtime_ms": self.airtime_ms,
                "total_rx_airtime_ms": self.airtime_ms * 2.4,
                "current_airtime_ms": random.uniform(1000, 9000),
                "max_airtime_ms": 36000,
                "duplicate_cache_size": random.randint(50, 400),
                "cache_ttl": 300,
                "recent_packets": recent,
                "neighbors": neighbors,
                "local_hash": "e7",
                "site_name": "Dev Hill",
                "version": "0.3.1-dev",
                "core_version": "1.4.0",
                "radio_type": "sx1262",
                "radio_status": "ok",
                "radio_stack": {
                    "mode": "multi" if len(self.radio_ids) > 1 else "single",
                    "radio_ids": self.radio_ids,
                    "default_radio": self.radio_ids[0],
                    "tx_mode": "bridge" if len(self.radio_ids) > 1 else "default",
                    "fabric": len(self.radio_ids) > 1,
                },
                "radios": [
                    {"id": rid, "radio": {"frequency": 869618000 - 5_000_000 * i}}
                    if i
                    else {"id": rid}
                    for i, rid in enumerate(self.radio_ids)
                ]
                if len(self.radio_ids) > 1
                else [],
                "config": {
                    "node_name": "dev-fake-rpt",
                    "radio": {
                        "frequency": 869618000,
                        "tx_power": 14,
                        "bandwidth": 62500,
                        "spreading_factor": 8,
                        "coding_rate": 8,
                        "preamble_length": 32,
                    },
                },
                "gps": {
                    "enabled": True,
                    "status": {"fix_valid": True},
                    "satellites": {"used_count": 8, "in_view_count": 12},
                },
                "sensors": {
                    "enabled": True,
                    "running": True,
                    "configured": 1,
                    "loaded": 1,
                    "poll_interval_seconds": 30,
                    "readings": [
                        {
                            "type": "hardware_stats",
                            "data": {
                                "cpu": {
                                    "usage_percent": round(random.uniform(5, 40), 1),
                                    "count": 4,
                                    "frequency": 1500,
                                    "load_avg": {"1min": 0.4, "5min": 0.3, "15min": 0.2},
                                },
                                "memory": {
                                    "total": 2 * 1024**3,
                                    "available": 1.2 * 1024**3,
                                    "used": 0.8 * 1024**3,
                                    "usage_percent": round(random.uniform(35, 45), 1),
                                },
                                "disk": {
                                    "total": 32 * 1024**3,
                                    "used": 9 * 1024**3,
                                    "free": 23 * 1024**3,
                                    "usage_percent": 28.1,
                                },
                                "network": {
                                    "bytes_sent": int(now - self.started) * 900,
                                    "bytes_recv": int(now - self.started) * 1500,
                                },
                                "system": {
                                    "uptime": now - self.started + 5000,
                                    "boot_time": self.started - 5000,
                                    "os": "Linux",
                                    "kernel": "6.6.31",
                                    "arch": "aarch64",
                                },
                                "temperatures": {"cpu_thermal": round(random.gauss(48, 2), 1)},
                            },
                        }
                    ],
                },
            }
        )

    async def gps(self, request):
        return self.ok(
            {
                "enabled": True,
                "running": True,
                "status": {"state": "fix", "fix_valid": True, "stale": False, "age_seconds": 1},
                "fix": {"valid": True, "quality": 1, "gsa_fix_type": 3},
                "position": {"latitude": 40.0418, "longitude": -75.3781, "altitude_m": 142.0},
                "motion": {"speed_kmh": 0.0, "course_degrees": None},
                "accuracy": {"hdop": 0.9, "pdop": 1.6, "vdop": 1.3},
                "satellites": {
                    "used_count": 8,
                    "in_view_count": 12,
                    "snr": {"min": 18, "max": 41, "avg": 31.5},
                },
            }
        )

    async def bulk_packets(self, request):
        q = request.query
        limit = min(int(q.get("limit", 1000)), 10000)
        offset = int(q.get("offset", 0))
        start = float(q.get("start_timestamp") or 0)
        end = float(q.get("end_timestamp") or 1e12)
        rows = [p for p in reversed(self.packets) if start <= p["timestamp"] <= end]
        out = [
            {k: v for k, v in p.items() if k not in {"raw_packet", "airtime_ms"}}
            for p in rows[offset : offset + limit]
        ]
        for row in out:  # the DB returns sqlite ints and JSON-encoded paths
            row["transmitted"] = int(row["transmitted"])
            row["is_duplicate"] = int(row["is_duplicate"])
            for key in ("original_path", "forwarded_path"):
                if row[key] is not None:
                    row[key] = json.dumps(row[key])
        return web.json_response(
            {"success": True, "data": out, "count": len(out), "offset": offset, "limit": limit}
        )

    async def packet_stats(self, request):
        recent = self.packets[-500:]
        by_type: dict[str, int] = {}
        for p in recent:
            by_type[str(p["type"])] = by_type.get(str(p["type"]), 0) + 1
        return self.ok(
            {
                "total_packets": len(recent),
                "transmitted_packets": sum(p["transmitted"] for p in recent),
                "dropped_packets": sum(bool(p["drop_reason"]) for p in recent),
                "avg_rssi": sum(p["rssi"] for p in recent) / max(1, len(recent)),
                "avg_snr": sum(p["snr"] for p in recent) / max(1, len(recent)),
                "avg_score": 0.5,
                "avg_payload_length": 64,
                "avg_tx_delay": 210,
                "packet_types": [{"type": int(t), "count": c} for t, c in by_type.items()],
                "drop_reasons": [{"reason": "duplicate", "count": 7}],
            }
        )

    async def lbt(self, request):
        return self.ok(
            {
                "has_lbt_data": True,
                "summary": {
                    "total_transmissions": 400,
                    "total_attempts": 470,
                    "retry_packets": 52,
                    "retry_rate_pct": round(random.uniform(8, 16), 2),
                    "avg_attempts": 1.18,
                    "median_attempts": 1,
                    "max_attempts": 4,
                    "busy_channel_events": 61,
                    "failed_transmissions": 2,
                    "first_attempt_success": 348,
                    "first_attempt_success_rate_pct": 87.0,
                },
            }
        )

    async def noise(self, request):
        return self.ok(
            {
                "avg_noise_floor": -111.8,
                "min_noise_floor": -115.0,
                "max_noise_floor": -104.2,
                "measurement_count": 2880,
            }
        )

    async def neighbor_links(self, request):
        links = [
            {
                "peer_hash": pubkey[:2],
                "path_hash_size": 1,
                "active": True,
                "sample_count": random.randint(10, 300),
                "duplicate_sample_count": random.randint(0, 20),
                "ewma_rssi": round(random.gauss(-96, 5), 1),
                "ewma_snr": round(random.gauss(5, 2.5), 2),
                "ewma_score": round(random.random(), 3),
                "last_rssi": -97,
                "last_snr": 4.5,
                "last_score": 0.6,
                "best_score": 0.9,
                "worst_score": 0.2,
                "age_seconds": random.uniform(1, 80),
            }
            for pubkey, node in NODES.items()
            if node["is_repeater"]
        ]
        return self.ok({"links": links, "active_within_seconds": 90})

    async def generic(self, request):
        name = request.match_info["name"]
        data = {
            "identities": [
                {"name": "dev-fake-rpt", "type": "repeater", "clients": 3, "private_key": "SECRET"},
                {"name": "General Room", "type": "room_server", "clients": 5},
            ],
            "acl_stats": {"total_clients": 8, "admins": 1, "guests": 7},
            "room_stats": [{"room_name": "General", "messages": 42, "clients": 5}],
            "db_stats": {"packets": len(self.packets), "adverts": 812, "size_bytes": 7340032},
            "mqtt_status": {"enabled": True, "brokers": [{"connected": True}], "published": 1200},
            "crc_error_count": {"crc_error_count": self.counters["crc_error_count"], "hours": 24},
            "advert_rate_limit_stats": {"tier": 1, "dropped": 3, "allowed": 120},
        }.get(name)
        if data is None:
            return web.json_response({"error": "not found"}, status=404)
        return self.ok(data)

    @staticmethod
    def _cutoff(request) -> float:
        return time.time() - int(request.query.get("hours", 24)) * 3600

    async def adverts_by_contact_type(self, request):
        q = request.query
        if not q.get("contact_type"):
            return web.json_response(
                {"success": False, "error": "contact_type parameter is required"}
            )
        cutoff = self._cutoff(request)
        rows = [
            a
            for a in reversed(self.advert_rows)
            if a["contact_type"] == q["contact_type"] and a["timestamp"] > cutoff
        ]
        offset, limit = int(q.get("offset", 0)), int(q.get("limit", 500))
        return self.ok(rows[offset : offset + limit], count=len(rows))

    async def noise_floor_history(self, request):
        q = request.query
        cutoff = self._cutoff(request)
        rows = [n for n in reversed(self.noise_rows) if n["timestamp"] > cutoff]
        offset, limit = int(q.get("offset", 0)), int(q.get("limit", 2000))
        page = rows[offset : offset + limit][::-1]
        return self.ok({"history": page, "count": len(page), "offset": offset, "limit": limit})

    async def crc_error_history(self, request):
        cutoff = self._cutoff(request)
        limit = int(request.query.get("limit") or 1000)
        rows = [c for c in self.crc_rows if c["timestamp"] > cutoff][-limit:]
        return self.ok({"history": rows, "count": len(rows)})

    async def rrd_data(self, request):
        """rrdtool fetch semantics: the finest archive covering the requested range."""
        now = int(time.time())
        start = int(request.query.get("start_time") or now - 86400)
        end = int(request.query.get("end_time") or now)
        age = now - start
        step = 60 if age <= 7 * 86400 else 300 if age <= 30 * 86400 else 3600
        stamps = list(range(start - start % step + step, end + 1, step))
        rx = [round(random.uniform(0.05, 0.4), 4) for _ in stamps]
        metrics = {
            "rx_count": rx,
            "tx_count": [round(v * 0.6, 4) for v in rx],
            "drop_count": [round(v * 0.1, 4) for v in rx],
            "avg_rssi": [round(random.gauss(-97, 3), 2) for _ in stamps],
            "avg_snr": [round(random.gauss(4, 2), 2) for _ in stamps],
            "avg_length": [round(random.uniform(40, 120), 1) for _ in stamps],
            "avg_score": [round(random.random(), 3) for _ in stamps],
            "neighbor_count": [6.0 for _ in stamps],
        }
        types = {f"type_{t}": [round(v / 8, 4) for v in rx] for t in PACKET_TYPES}
        if stamps:
            for values in [*metrics.values(), *types.values()]:
                values[-1] = None  # the newest RRD row is usually still unknown
        return self.ok(
            {
                "start_time": start,
                "end_time": end,
                "step": step,
                "timestamps": stamps,
                "metrics": metrics,
                "packet_types": types,
                "data_source": "rrd",
            }
        )

    async def ws_packets(self, request):
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        if not self.authorized(request):
            await ws.close(code=1008, message=b"unauthorized")
            return ws
        self.ws_clients.add(ws)
        try:
            async for msg in ws:
                if msg.type == WSMsgType.TEXT and json.loads(msg.data).get("type") == "ping":
                    await ws.send_str(json.dumps({"type": "pong"}))
        finally:
            self.ws_clients.discard(ws)
        return ws

    async def logs_stream(self, request):
        since = request.query.get("since_id") or request.headers.get("Last-Event-ID")
        cursor = int(since) if since and since.isdigit() else None
        resp = web.StreamResponse(headers={"Content-Type": "text/event-stream"})
        await resp.prepare(request)
        queue: asyncio.Queue = asyncio.Queue()
        self.log_waiters.append(queue)

        async def send(event, payload, event_id=None):
            lines = [f"event: {event}"]
            if event_id is not None:
                lines.append(f"id: {event_id}")
            lines.append(f"data: {json.dumps(payload)}")
            await resp.write(("\n".join(lines) + "\n\n").encode())

        try:
            latest = self.logs[-1]["id"] if self.logs else 0
            await send("connected", {"type": "connected", "latest_id": latest})
            for entry in self.logs:
                if cursor is None or entry["id"] > cursor:
                    await send("log", {"type": "log", "entry": entry}, entry["id"])
            while True:
                try:
                    entry = await asyncio.wait_for(queue.get(), timeout=15)
                except asyncio.TimeoutError:
                    await send("keepalive", {"type": "keepalive"})
                    continue
                await send("log", {"type": "log", "entry": entry}, entry["id"])
        except (ConnectionResetError, asyncio.CancelledError):
            pass
        finally:
            self.log_waiters.remove(queue)
        return resp


async def main(port: int, token: str, radios: int) -> None:
    fake = FakeRepeater(token, radios)
    fake.seed_history()
    for _ in range(40):
        fake.make_log()
    app = web.Application(middlewares=[fake.auth_middleware])
    app.add_routes(
        [
            web.get("/api/stats", fake.stats),
            web.get("/api/gps", fake.gps),
            web.get("/api/bulk_packets", fake.bulk_packets),
            web.get("/api/packet_stats", fake.packet_stats),
            web.get("/api/lbt_diagnostics", fake.lbt),
            web.get("/api/noise_floor_stats", fake.noise),
            web.get("/api/neighbor_links", fake.neighbor_links),
            web.get("/api/logs_stream", fake.logs_stream),
            web.get("/api/adverts_by_contact_type", fake.adverts_by_contact_type),
            web.get("/api/noise_floor_history", fake.noise_floor_history),
            web.get("/api/crc_error_history", fake.crc_error_history),
            web.get("/api/rrd_data", fake.rrd_data),
            web.get("/api/{name}", fake.generic),
            web.get("/ws/packets", fake.ws_packets),
        ]
    )
    runner = web.AppRunner(app)
    await runner.setup()
    await web.TCPSite(runner, "127.0.0.1", port).start()
    print(f"fake repeater on http://127.0.0.1:{port} (token {token})", flush=True)
    await asyncio.gather(fake.producer(), fake.heartbeat())


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=8765)
    parser.add_argument("--token", default="dev-token")
    parser.add_argument("--radios", type=int, default=1, help="radios in the stack (2 = bridge)")
    args = parser.parse_args()
    asyncio.run(main(args.port, args.token, args.radios))
