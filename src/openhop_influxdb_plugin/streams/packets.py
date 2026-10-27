from __future__ import annotations

import json
import socket
import time
from collections.abc import Iterator
from typing import Any

import websocket

from ..lineprotocol import Point, seconds_to_ns
from .base import StreamContext, StreamWorker, wait_for_writer, window_start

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


def _advert_pubkey(type_id: str | None, payload: Any) -> str | None:
    """The advertiser's public key: the first 32 bytes of an ADVERT payload.

    Shipped as a tag even when the payload itself is not, so nodes can be split
    by the radio that heard them (the Repeater's adverts table has no radio).
    """
    if type_id != "4" or not isinstance(payload, str) or len(payload) < 64:
        return None
    key = payload[:64].lower()
    try:
        bytes.fromhex(key)
    except ValueError:
        return None
    return key


def tx_radio_ids(record: dict[str, Any]) -> list[str]:
    """Every radio a forwarded packet went out on.

    A Repeater with several radios can send one packet on more than one of them;
    ``tx_radio_ids`` lists them all (a list, or JSON text from the database) and
    ``tx_radio_id`` is only the primary one. Rows from before fan-out have just the
    scalar.
    """
    if _flag(record.get("transmitted")) != "true":
        return []
    ids = record.get("tx_radio_ids")
    if isinstance(ids, str):
        try:
            ids = json.loads(ids)
        except ValueError:
            ids = None
    if isinstance(ids, list):
        found = list(dict.fromkeys(str(i) for i in ids if i not in (None, "")))
        if found:
            return found
    return [str(record["tx_radio_id"])] if record.get("tx_radio_id") else []


def packet_tx_points(record: dict[str, Any]) -> list[Point]:
    """One ``openhop_packet_tx`` point per radio the packet was transmitted on."""
    ts = record.get("timestamp")
    if not isinstance(ts, (int, float)):
        return []
    type_id, type_name = _type_tag(record.get("type"), PAYLOAD_TYPES)
    fields: dict[str, Any] = {"sent": 1.0}
    for key in ("airtime_ms", "tx_delay_ms", "length"):
        value = record.get(key)
        if isinstance(value, (int, float)) and not isinstance(value, bool):
            fields[key] = float(value)
    if record.get("packet_hash"):
        fields["packet_hash"] = str(record["packet_hash"])
    tags = {"type": type_id, "type_name": type_name}
    return [
        Point(
            measurement="openhop_packet_tx",
            tags={k: v for k, v in {**tags, "radio_id": rid}.items() if v},
            fields=fields,
            time_ns=seconds_to_ns(ts),
        )
        for rid in tx_radio_ids(record)
    ]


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
        "src_pubkey": _advert_pubkey(type_id, record.get("payload")),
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
    egress = tx_radio_ids(record)
    if egress:
        fields["tx_radio_ids"] = ",".join(egress)
        fields["tx_radio_count"] = float(len(egress))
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


def _fmt_ts(ts: float) -> str:
    return "the beginning" if ts <= 0 else time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(ts))


def iter_packet_pages(ctx: StreamContext, since: float) -> Iterator[list[dict[str, Any]]]:
    """Yield pages of stored packets with timestamp >= since, newest first.

    Pages are keyed on timestamp (end_timestamp = oldest row of the previous
    page) rather than a growing OFFSET, which stays fast on large tables thanks
    to the Repeater's packets.timestamp index. Boundary rows can repeat; that is
    harmless because rewriting a packet point is idempotent.
    """
    end: float | None = None
    offset = 0
    while not ctx.stop.is_set():
        wait_for_writer(ctx)
        params: dict[str, Any] = {
            "limit": BACKFILL_PAGE,
            "offset": offset,
            "start_timestamp": since,
        }
        if end is not None:
            params["end_timestamp"] = end
        page = ctx.api.get("/api/bulk_packets", params)
        rows = [r for r in page if isinstance(r, dict)] if isinstance(page, list) else []
        if not rows:
            return
        yield rows
        if len(page) < BACKFILL_PAGE:
            return
        oldest = min(float(r.get("timestamp") or 0) for r in rows)
        if end is not None and oldest >= end:
            offset += BACKFILL_PAGE  # a whole page shares one timestamp; step past it
        else:
            end, offset = oldest, 0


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
            points.extend(packet_tx_points(record))
            newest = max(newest, float(record["timestamp"]))
        count = self.ctx.writer.submit(points)
        if advance and points:
            self._advance(newest)
        return count, newest

    def _advance(self, ts: float) -> None:
        if self.last_ts is None or ts > self.last_ts:
            self.last_ts = ts
            # Persisted only once everything submitted so far is delivered or spooled.
            self.ctx.state.set(STATE_KEY, ts, after=self.ctx.writer.ticket())
        if time.monotonic() - self._last_saved > 30:
            self.ctx.state.save()
            self._last_saved = time.monotonic()

    def backfill(self, since: float | None = None) -> int:
        """Import stored packets from /api/bulk_packets.

        With ``since`` None this resumes from the persisted cursor (or, on first
        start, from ``initial_backfill_hours``) and advances the cursor once the
        whole window has shipped, so an interrupted import is redone. An explicit
        ``since`` is a manual re-import and leaves the cursor alone.
        """
        manual = since is not None
        if not manual:
            since = (
                self.last_ts
                if self.last_ts is not None
                else window_start(self.ctx.config.initial_backfill_hours, time.time())
            )
            if since is None:
                return 0
        total = 0
        newest = 0.0
        for page in iter_packet_pages(self.ctx, since):
            count, page_newest = self._emit(page, advance=False)
            total += count
            newest = max(newest, page_newest)
            if total and total % 50_000 < len(page):
                self.log.info("Packet import: %d packets so far", total)
        if self.ctx.stop.is_set():
            return total
        if newest and not manual:
            self._advance(newest)
        if total:
            self.log.info("Imported %d stored packets since %s", total, _fmt_ts(since))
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
