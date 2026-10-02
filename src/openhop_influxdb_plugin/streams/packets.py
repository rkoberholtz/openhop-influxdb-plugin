from __future__ import annotations

import json
import socket
import time
from typing import Any

import websocket

from ..lineprotocol import Point, seconds_to_ns
from .base import StreamContext, StreamWorker

# MeshCore payload / route type names (openhop_core.protocol constants).
PAYLOAD_TYPES = {
    0: "REQ",
    1: "RESPONSE",
    2: "TXT_MSG",
    3: "ACK",
    4: "ADVERT",
    5: "GRP_TXT",
    6: "GRP_DATA",
    7: "ANON_REQ",
    8: "PATH",
    9: "TRACE",
    10: "MULTIPART",
    11: "CONTROL",
    15: "RAW_CUSTOM",
}
ROUTE_TYPES = {0: "TRANSPORT_FLOOD", 1: "FLOOD", 2: "DIRECT", 3: "TRANSPORT_DIRECT"}

NUMERIC_FIELDS = (
    "rssi",
    "snr",
    "score",
    "length",
    "payload_length",
    "tx_delay_ms",
    "airtime_ms",
    "lbt_attempts",
    "path_hash_size",
    "upstream_hash_size",
)
STRING_FIELDS = (
    "packet_hash",
    "src_hash",
    "dst_hash",
    "path_hash",
    "upstream_hash",
    "header",
    "transport_codes",
)

BACKFILL_PAGE = 5000
BACKFILL_MAX_ROWS = 200_000
RECV_TIMEOUT = 75.0  # server pings every ~30 s; silence beyond this means a dead link
STATE_KEY = "packets_last_timestamp"


def _flag(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, str):
        return "true" if value.strip().lower() in {"1", "true", "yes"} else "false"
    return "true" if bool(value) else "false"


def _path_list(value: Any) -> list[str]:
    if value is None:
        return []
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except ValueError:
            return [value] if value else []
    if isinstance(value, list):
        return [str(v) for v in value]
    return [str(value)]


def _type_tag(value: Any, names: dict[int, str]) -> tuple[str | None, str | None]:
    if value is None:
        return None, None
    try:
        number = int(value)
    except (TypeError, ValueError):
        return str(value), None
    return str(number), names.get(number, f"UNKNOWN_{number}")


def packet_to_point(
    record: dict[str, Any], *, include_payload: bool, include_raw: bool
) -> Point | None:
    ts = record.get("timestamp")
    if not isinstance(ts, (int, float)):
        return None

    type_id, type_name = _type_tag(record.get("type"), PAYLOAD_TYPES)
    route_id, route_name = _type_tag(record.get("route"), ROUTE_TYPES)
    drop_reason = record.get("drop_reason")
    tags = {
        "type": type_id,
        "type_name": type_name,
        "route": route_id,
        "route_name": route_name,
        "transmitted": _flag(record.get("transmitted")),
        "is_duplicate": _flag(record.get("is_duplicate")),
        "dropped": "true" if drop_reason else "false",
        "drop_reason": str(drop_reason)[:64] if drop_reason else None,
        "rx_radio_id": str(record["rx_radio_id"]) if record.get("rx_radio_id") else None,
        "tx_radio_id": str(record["tx_radio_id"]) if record.get("tx_radio_id") else None,
    }

    fields: dict[str, Any] = {}
    for key in NUMERIC_FIELDS:
        value = record.get(key)
        if isinstance(value, (int, float)) and not isinstance(value, bool):
            fields[key] = float(value)
    for key in STRING_FIELDS:
        value = record.get(key)
        if value not in (None, ""):
            fields[key] = str(value)
    if record.get("lbt_channel_busy") is not None:
        fields["lbt_channel_busy"] = bool(record["lbt_channel_busy"])
    if isinstance(record.get("id"), int):
        fields["packet_id"] = float(record["id"])

    original = _path_list(record.get("original_path"))
    forwarded = _path_list(record.get("forwarded_path"))
    fields["hop_count"] = float(len(original))
    if original:
        fields["original_path"] = ",".join(original)
    if forwarded:
        fields["forwarded_path"] = ",".join(forwarded)
    if include_payload and record.get("payload"):
        fields["payload"] = str(record["payload"])
    if include_raw and record.get("raw_packet"):
        fields["raw_packet"] = str(record["raw_packet"])

    return Point(
        measurement="openhop_packet",
        tags={k: v for k, v in tags.items() if v},
        fields=fields,
        time_ns=seconds_to_ns(ts),
    )


class PacketStream(StreamWorker):
    """Live packets from /ws/packets, with REST backfill of any gap on (re)connect."""

    stream_name = "packets"

    def __init__(self, ctx: StreamContext):
        super().__init__(ctx)
        self._ws: websocket.WebSocket | None = None
        self.last_ts: float | None = ctx.state.get(STATE_KEY)
        self._last_saved = time.monotonic()

    def interrupt(self) -> None:
        ws = self._ws
        if ws is not None:
            try:
                ws.sock and ws.sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

    def _emit(self, records: list[dict[str, Any]], *, advance: bool = True) -> tuple[int, float]:
        """Submit packets; returns (lines submitted, newest timestamp seen)."""
        cfg = self.ctx.config
        points = []
        newest = 0.0
        for record in records:
            point = packet_to_point(
                record, include_payload=cfg.include_payload, include_raw=cfg.include_raw_packet
            )
            if point is None:
                continue
            points.append(point)
            newest = max(newest, float(record["timestamp"]))
        count = self.ctx.writer.submit(points)
        if advance and points:
            self._advance(newest)
        return count, newest

    def _advance(self, ts: float) -> None:
        if self.last_ts is None or ts > self.last_ts:
            self.last_ts = ts
            self.ctx.state.set(STATE_KEY, ts)
        if time.monotonic() - self._last_saved > 30:
            self.ctx.state.save()
            self._last_saved = time.monotonic()

    def _wait_for_writer(self) -> None:
        """Backpressure: never let a large backfill overflow the writer queue."""
        limit = self.ctx.writer.max_queue // 2
        while self.ctx.writer.queued() > limit and not self.ctx.stop.is_set():
            self.ctx.stop.wait(0.2)

    def backfill(self) -> int:
        """Fetch packets newer than the last one shipped (or the initial window)."""
        if self.last_ts is not None:
            start = self.last_ts
        elif self.ctx.config.initial_backfill_hours > 0:
            start = time.time() - self.ctx.config.initial_backfill_hours * 3600
        else:
            return 0
        total = 0
        offset = 0
        newest = 0.0
        # Pages arrive newest-first. Write order does not matter to InfluxDB, so
        # stream each page straight through; only advance the resume cursor once
        # the whole window is shipped, so an interrupted backfill is redone.
        while offset < BACKFILL_MAX_ROWS and not self.ctx.stop.is_set():
            self._wait_for_writer()
            page = self.ctx.api.get(
                "/api/bulk_packets",
                {"limit": BACKFILL_PAGE, "offset": offset, "start_timestamp": start},
            )
            if not isinstance(page, list) or not page:
                break
            count, page_newest = self._emit([r for r in page if isinstance(r, dict)], advance=False)
            total += count
            newest = max(newest, page_newest)
            if len(page) < BACKFILL_PAGE:
                break
            offset += BACKFILL_PAGE
        if self.ctx.stop.is_set():
            return total
        if newest:
            self._advance(newest)
        if total:
            self.log.info("Backfilled %d packets since %.3f", total, start)
            self.ctx.status.ok(self.stream_name, total)
        return total

    def run_once(self) -> bool:
        api = self.ctx.api
        header = [f"{k}: {v}" for k, v in api.headers().items() if k == "X-API-Key"]
        url = api.ws_url("/ws/packets")
        ws = websocket.create_connection(
            url,
            header=header,
            timeout=api.timeout,
            sslopt=None if api.verify else {"cert_reqs": 0},
        )
        self._ws = ws
        try:
            ws.settimeout(RECV_TIMEOUT)
            self.ctx.status.set_connected(self.stream_name, True)
            self.log.info("Connected to %s", url)
            self.backfill()
            received = 0
            messages = 0
            while not self.ctx.stop.is_set():
                try:
                    message = ws.recv()
                    messages += 1
                except websocket.WebSocketTimeoutException as exc:
                    raise RuntimeError(
                        "no data or heartbeat from /ws/packets; reconnecting"
                    ) from exc
                except websocket.WebSocketConnectionClosedException as exc:
                    if self.ctx.stop.is_set():
                        break
                    hint = ""
                    if messages == 0:
                        # The Repeater accepts the handshake, then closes (1008) on bad auth.
                        hint = " before sending anything; check repeater_api_token"
                    raise RuntimeError(f"packet WebSocket closed by Repeater{hint}") from exc
                if not message:
                    continue
                try:
                    data = json.loads(message)
                except ValueError:
                    continue
                kind = data.get("type") if isinstance(data, dict) else None
                if kind == "ping":
                    ws.send(json.dumps({"type": "pong"}))
                elif kind == "packet" and isinstance(data.get("data"), dict):
                    received += self._emit([data["data"]])[0]
                    self.ctx.status.ok(self.stream_name, 1)
            return received > 0
        finally:
            self._ws = None
            try:
                ws.close()
            except Exception:
                pass
            self.ctx.state.save()
