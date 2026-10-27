from __future__ import annotations

import time
from typing import Any

from ..lineprotocol import Point, now_ns
from ..repeater_api import RepeaterAPIError
from .base import PollingWorker, StreamContext

# (measurement suffix, path, params). Numeric leaves are flattened generically so
# shape changes in the Repeater never break the plugin; string values are skipped,
# which also keeps any secrets in these payloads out of InfluxDB.
GENERIC_ENDPOINTS: tuple[tuple[str, str, dict[str, Any] | None], ...] = (
    ("identities", "/api/identities", None),
    ("acl", "/api/acl_stats", None),
    ("rooms", "/api/room_stats", None),
    ("db", "/api/db_stats", None),
    ("mqtt", "/api/mqtt_status", None),
    ("crc_errors", "/api/crc_error_count", {"hours": 24}),
    ("advert_rate_limit", "/api/advert_rate_limit_stats", None),
)

MAX_FIELDS = 300
MAX_DEPTH = 5
ITEM_NAME_KEYS = ("name", "room_name", "identity_name", "node_name", "id", "hash")


def flatten_numeric(value: Any, prefix: str = "", depth: int = 0) -> dict[str, float]:
    out: dict[str, float] = {}
    if depth > MAX_DEPTH:
        return out
    if isinstance(value, bool):
        out[prefix or "value"] = 1.0 if value else 0.0
    elif isinstance(value, (int, float)):
        out[prefix or "value"] = float(value)
    elif isinstance(value, dict):
        for key, child in value.items():
            name = f"{prefix}_{key}" if prefix else str(key)
            out.update(flatten_numeric(child, name, depth + 1))
            if len(out) >= MAX_FIELDS:
                break
    elif isinstance(value, list):
        out[f"{prefix}_count" if prefix else "count"] = float(len(value))
    return dict(list(out.items())[:MAX_FIELDS])


def _item_name(item: dict[str, Any], index: int) -> str:
    for key in ITEM_NAME_KEYS:
        value = item.get(key)
        if isinstance(value, (str, int)) and str(value).strip():
            return str(value).strip()
    return str(index)


def generic_points(suffix: str, data: Any, ts: int) -> list[Point]:
    measurement = f"openhop_{suffix}"
    if isinstance(data, list):
        points = []
        for index, item in enumerate(data):
            if isinstance(item, dict):
                fields = flatten_numeric(item)
                if fields:
                    points.append(Point(measurement, fields, {"item": _item_name(item, index)}, ts))
        points.append(Point(measurement, {"items": float(len(data))}, {"item": "_all"}, ts))
        return points
    fields = flatten_numeric(data)
    return [Point(measurement, fields, {}, ts)] if fields else []


def _num(value: Any) -> float | None:
    if isinstance(value, bool):
        return 1.0 if value else 0.0
    if isinstance(value, (int, float)):
        return float(value)
    return None


def advert_points(neighbors: Any, ts: int, *, include_locations: bool) -> list[Point]:
    """Latest advert per node, from /api/stats ``neighbors`` (keyed by pubkey)."""
    if not isinstance(neighbors, dict):
        return []
    now = time.time()
    points = []
    for pubkey, info in neighbors.items():
        if not isinstance(info, dict):
            continue
        fields: dict[str, Any] = {}
        for key in ("route_type", "first_seen", "last_seen", "rssi", "snr", "advert_count"):
            number = _num(info.get(key))
            if number is not None:
                fields[key] = number
        if "last_seen" in fields:
            fields["last_seen_age_seconds"] = max(0.0, now - fields["last_seen"])
        if include_locations:
            lat, lon = _num(info.get("latitude")), _num(info.get("longitude"))
            if lat is not None and lon is not None and not (lat == 0.0 and lon == 0.0):
                fields["latitude"] = lat
                fields["longitude"] = lon
        if isinstance(info.get("node_name"), str) and info["node_name"]:
            fields["node_name"] = info["node_name"]
        tags = {
            "pubkey": str(pubkey),
            "contact_type": str(info.get("contact_type") or "unknown"),
            "is_repeater": "true" if info.get("is_repeater") else "false",
            "zero_hop": "true" if info.get("zero_hop") else "false",
        }
        points.append(Point("openhop_advert", fields, tags, ts))
    return points


def gps_point(gps: Any, ts: int, *, include_locations: bool) -> Point | None:
    if not isinstance(gps, dict):
        return None

    def section(name: str) -> dict[str, Any]:
        value = gps.get(name)
        return value if isinstance(value, dict) else {}

    status, fix, position = section("status"), section("fix"), section("position")
    motion, accuracy, satellites = section("motion"), section("accuracy"), section("satellites")
    snr = satellites.get("snr") if isinstance(satellites.get("snr"), dict) else {}
    candidates = {
        "enabled": gps.get("enabled"),
        "running": gps.get("running"),
        "fix_valid": status.get("fix_valid") if "fix_valid" in status else fix.get("valid"),
        "stale": status.get("stale"),
        "age_seconds": status.get("age_seconds"),
        "fix_quality": fix.get("quality"),
        "fix_type": fix.get("gsa_fix_type"),
        "speed_kmh": motion.get("speed_kmh"),
        "course_degrees": motion.get("course_degrees"),
        "hdop": accuracy.get("hdop"),
        "pdop": accuracy.get("pdop"),
        "vdop": accuracy.get("vdop"),
        "satellites_used": satellites.get("used_count"),
        "satellites_in_view": satellites.get("in_view_count"),
        "satellite_snr_avg": snr.get("avg"),
        "satellite_snr_max": snr.get("max"),
    }
    if include_locations:
        candidates.update(
            latitude=position.get("latitude"),
            longitude=position.get("longitude"),
            altitude_m=position.get("altitude_m"),
        )
    fields = {k: n for k, v in candidates.items() if (n := _num(v)) is not None}
    if not fields:
        return None
    tags = {"state": str(status.get("state") or "unknown")}
    return Point("openhop_gps", fields, tags, ts)


# radio: settings key -> field name. Only air settings; hardware sections (pins,
# USB addresses, modem tokens) are deliberately left out.
RADIO_FIELDS = {
    "frequency": "frequency_hz",
    "tx_power": "tx_power_dbm",
    "bandwidth": "bandwidth_hz",
    "spreading_factor": "spreading_factor",
    "coding_rate": "coding_rate",
    "preamble_length": "preamble_length",
}


# radio_profiles key -> field name. The Repeater has already resolved these.
PROFILE_FIELDS = {
    "frequency_hz": "frequency_hz",
    "tx_power": "tx_power_dbm",
    "bandwidth_hz": "bandwidth_hz",
    "spreading_factor": "spreading_factor",
    "coding_rate": "coding_rate",
    "preamble_length": "preamble_length",
}


def _profile_points(profiles: list[Any], default: str | None, ts: int) -> list[Point]:
    points = []
    for profile in profiles:
        if not isinstance(profile, dict) or not profile.get("radio_id"):
            continue
        rid = str(profile["radio_id"])
        fields: dict[str, Any] = {"configured": 1.0}
        for key, name in PROFILE_FIELDS.items():
            number = _num(profile.get(key))
            if number is not None:
                fields[name] = number
        tags = {
            "radio_id": rid,
            "radio_type": str(profile.get("radio_type") or "unknown"),
            "default": "true" if rid == default else "false",
        }
        points.append(Point("openhop_radio", fields, tags, ts))
    return points


def radio_points(stats: Any, ts: int) -> list[Point]:
    """One point per radio in the Repeater's radio stack, from /api/stats.

    Newer Repeaters report ``radio_profiles``: each radio's effective air settings,
    with defaults and inheritance already applied, so those are used as they are.
    Otherwise this falls back to the raw config: a ``radios:`` entry inherits the
    top-level ``radio_type`` and ``radio`` air settings unless it sets its own. A
    single-radio Repeater has no ``radios:`` list; it gets one point for the id the
    radio stack reports.
    """
    if not isinstance(stats, dict):
        return []
    config = stats.get("config") if isinstance(stats.get("config"), dict) else {}
    stack = stats.get("radio_stack") if isinstance(stats.get("radio_stack"), dict) else {}
    profiles = stats.get("radio_profiles")
    if isinstance(profiles, list):
        points = _profile_points(profiles, stack.get("default_radio"), ts)
        if points:
            return points
    base_radio = config.get("radio") if isinstance(config.get("radio"), dict) else {}
    base_type = stats.get("radio_type") or config.get("radio_type")

    entries: dict[str, dict[str, Any]] = {}
    radios = stats.get("radios") or config.get("radios")
    if isinstance(radios, list):
        for entry in radios:
            if isinstance(entry, dict) and (entry.get("id") or entry.get("radio_id")):
                entries[str(entry.get("id") or entry.get("radio_id"))] = entry
    stack_ids = stack.get("radio_ids") if isinstance(stack.get("radio_ids"), list) else []
    for rid in stack_ids:
        entries.setdefault(str(rid), {})
    if not entries:
        entries[str(stack.get("default_radio") or "radio0")] = {}

    default = str(stack.get("default_radio") or next(iter(entries)))
    points = []
    for rid, entry in entries.items():
        air = entry.get("radio") if isinstance(entry.get("radio"), dict) else base_radio
        fields: dict[str, Any] = {"configured": 1.0}
        for key, name in RADIO_FIELDS.items():
            number = _num(air.get(key))
            if number is not None:
                fields[name] = number
        tags = {
            "radio_id": rid,
            "radio_type": str(entry.get("radio_type") or base_type or "unknown"),
            "default": "true" if rid == default else "false",
        }
        points.append(Point("openhop_radio", fields, tags, ts))
    return points


class SnapshotStream(PollingWorker):
    """Periodic inventory: node adverts, radios, GPS and assorted status endpoints."""

    stream_name = "snapshots"

    def __init__(self, ctx: StreamContext):
        super().__init__(ctx)
        self.interval_seconds = ctx.config.snapshot_interval_seconds

    def poll(self) -> int:
        api, cfg = self.ctx.api, self.ctx.config
        ts = now_ns()
        points: list[Point] = []
        errors: list[str] = []

        try:
            stats = api.get_raw("/api/stats")
            if isinstance(stats, dict):
                points.extend(
                    advert_points(
                        stats.get("neighbors"), ts, include_locations=cfg.include_locations
                    )
                )
                points.extend(radio_points(stats, ts))
        except RepeaterAPIError as exc:
            errors.append(str(exc))

        try:
            point = gps_point(api.get("/api/gps"), ts, include_locations=cfg.include_locations)
            if point:
                points.append(point)
        except RepeaterAPIError as exc:
            errors.append(str(exc))

        for suffix, path, params in GENERIC_ENDPOINTS:
            try:
                points.extend(generic_points(suffix, api.get(path, params), ts))
            except RepeaterAPIError as exc:
                # Optional endpoints vary by Repeater version/config; log quietly.
                self.log.debug("snapshot %s skipped: %s", path, exc)

        count = self.ctx.writer.submit(points)
        if errors and not points:
            raise RuntimeError("; ".join(errors))
        for message in errors:
            self.log.warning("snapshot: %s", message)
        return count
