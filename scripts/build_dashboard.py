"""Generate dashboards/openhop-overview.json (Grafana, InfluxQL).

Run: python scripts/build_dashboard.py
"""

from __future__ import annotations

import json
from pathlib import Path

OUT = Path(__file__).resolve().parents[1] / "dashboards" / "openhop-overview.json"
DS = {"type": "influxdb", "uid": "${datasource}"}
R = "\"repeater\" =~ /^$repeater$/"

_panels: list[dict] = []
_id = 0
_y = 0


def _next_id() -> int:
    global _id
    _id += 1
    return _id


def target(query: str, ref: str = "A", fmt: str = "time_series", alias: str = "") -> dict:
    t = {"datasource": DS, "query": query, "rawQuery": True, "refId": ref, "resultFormat": fmt}
    if alias:
        t["alias"] = alias
    return t


def row(title: str) -> None:
    global _y
    _panels.append(
        {
            "type": "row",
            "title": title,
            "id": _next_id(),
            "collapsed": False,
            "gridPos": {"h": 1, "w": 24, "x": 0, "y": _y},
            "panels": [],
        }
    )
    _y += 1


def panel(kind, title, targets, x, w, h=8, unit=None, extra=None, options=None, newline=False):
    global _y
    p = {
        "type": kind,
        "title": title,
        "id": _next_id(),
        "datasource": DS,
        "gridPos": {"h": h, "w": w, "x": x, "y": _y},
        "targets": targets,
        "fieldConfig": {"defaults": {}, "overrides": []},
        "options": options or {},
    }
    if unit:
        p["fieldConfig"]["defaults"]["unit"] = unit
    if extra:
        p.update(extra)
    _panels.append(p)
    if newline or x + w >= 24:
        _y += h


def last_value(measurement: str) -> str:
    return f'SELECT last("value") FROM "{measurement}" WHERE {R} AND $timeFilter'


def mean_series(measurement: str, by: str = "") -> str:
    group = f', "{by}"' if by else ""
    return (
        f'SELECT mean("value") FROM "{measurement}" WHERE {R} AND $timeFilter '
        f"GROUP BY time($__interval){group} fill(none)"
    )


def rate(measurement: str) -> str:
    return (
        f'SELECT non_negative_derivative(last("value"), 1m) FROM "{measurement}" '
        f"WHERE {R} AND $timeFilter GROUP BY time($__interval) fill(none)"
    )


stat_opts = {"reduceOptions": {"calcs": ["lastNotNull"]}, "colorMode": "value", "graphMode": "area"}

# -- Overview ------------------------------------------------------------------
row("Overview")
panel("stat", "Repeater API up", [target(last_value("openhop_repeater_up"))], 0, 4, 4,
      extra={"fieldConfig": {"defaults": {"mappings": [{"type": "value", "options": {
          "0": {"text": "DOWN", "color": "red"}, "1": {"text": "UP", "color": "green"}}}]},
          "overrides": []}}, options=stat_opts)
panel("stat", "Uptime", [target(last_value("openhop_repeater_uptime_seconds"))], 4, 4, 4,
      unit="s", options=stat_opts)
panel("stat", "Neighbours", [target(last_value("openhop_repeater_neighbors"))], 8, 4, 4,
      options=stat_opts)
panel("stat", "Noise floor", [target(last_value("openhop_repeater_noise_floor_dbm"))], 12, 4, 4,
      unit="dBm", options=stat_opts)
panel("stat", "Airtime utilisation", [target(last_value("openhop_repeater_utilization_percent"))],
      16, 4, 4, unit="percent", options=stat_opts)
panel("stat", "RX / hour", [target(last_value("openhop_repeater_rx_per_hour"))], 20, 4, 4,
      options=stat_opts)

# -- Traffic -------------------------------------------------------------------
row("Traffic")
panel("timeseries", "Packet rate (per minute)", [
    target(rate("openhop_repeater_rx_packets_total"), "A", alias="received"),
    target(rate("openhop_repeater_forwarded_packets_total"), "B", alias="forwarded"),
    target(rate("openhop_repeater_dropped_packets_total"), "C", alias="dropped"),
    target(rate("openhop_repeater_crc_errors_total"), "D", alias="CRC errors"),
], 0, 12)
panel("timeseries", "Packets by type", [target(
    f'SELECT count("rssi") FROM "openhop_packet" WHERE {R} AND $timeFilter '
    'GROUP BY time($__interval), "type_name" fill(0)', alias="$tag_type_name")],
    12, 12, extra={"fieldConfig": {"defaults": {"custom": {
        "drawStyle": "bars", "stacking": {"mode": "normal"}, "fillOpacity": 80}},
        "overrides": []}})
panel("timeseries", "Packets by route", [target(
    f'SELECT count("rssi") FROM "openhop_packet" WHERE {R} AND $timeFilter '
    'GROUP BY time($__interval), "route_name" fill(0)', alias="$tag_route_name")],
    0, 12, extra={"fieldConfig": {"defaults": {"custom": {
        "drawStyle": "bars", "stacking": {"mode": "normal"}, "fillOpacity": 80}},
        "overrides": []}})
panel("timeseries", "Drops by reason", [target(
    f'SELECT count("rssi") FROM "openhop_packet" WHERE {R} AND "dropped" = \'true\' '
    'AND $timeFilter GROUP BY time($__interval), "drop_reason" fill(0)',
    alias="$tag_drop_reason")], 12, 12, extra={"fieldConfig": {"defaults": {"custom": {
        "drawStyle": "bars", "stacking": {"mode": "normal"}, "fillOpacity": 80}},
        "overrides": []}})

# -- RF ------------------------------------------------------------------------
row("RF")
panel("timeseries", "Packet RSSI", [target(
    f'SELECT mean("rssi") AS "mean", min("rssi") AS "min", max("rssi") AS "max" '
    f'FROM "openhop_packet" WHERE {R} AND "transmitted" = \'false\' AND $timeFilter '
    "GROUP BY time($__interval) fill(none)")], 0, 8, unit="dBm")
panel("timeseries", "Packet SNR", [target(
    f'SELECT mean("snr") AS "mean", min("snr") AS "min", max("snr") AS "max" '
    f'FROM "openhop_packet" WHERE {R} AND "transmitted" = \'false\' AND $timeFilter '
    "GROUP BY time($__interval) fill(none)")], 8, 8, unit="dB")
panel("timeseries", "Noise floor", [target(mean_series("openhop_repeater_noise_floor_dbm"),
                                           alias="noise floor")], 16, 8, unit="dBm")
panel("timeseries", "Airtime utilisation", [target(
    mean_series("openhop_repeater_utilization_percent"), alias="utilisation")], 0, 8,
    unit="percent")
panel("timeseries", "LBT retry rate", [target(
    mean_series("openhop_repeater_lbt_retry_rate_percent"), alias="retry rate")], 8, 8,
    unit="percent")
panel("timeseries", "Hops per received packet", [target(
    f'SELECT mean("hop_count") FROM "openhop_packet" WHERE {R} AND $timeFilter '
    "GROUP BY time($__interval) fill(none)", alias="mean hops")], 16, 8)

# -- Neighbours ----------------------------------------------------------------
row("Neighbours")
panel("table", "Heard nodes (latest advert)", [target(
    'SELECT last("node_name") AS "name", last("rssi") AS "rssi", last("snr") AS "snr", '
    'last("advert_count") AS "adverts", last("last_seen_age_seconds") AS "last seen (s ago)" '
    f'FROM "openhop_advert" WHERE {R} AND $timeFilter GROUP BY "pubkey", "contact_type", '
    '"zero_hop"', fmt="table")], 0, 12, 10,
    extra={"transformations": [{"id": "merge", "options": {}}]})
panel("geomap", "Node map", [target(
    'SELECT last("latitude") AS "latitude", last("longitude") AS "longitude", '
    'last("node_name") AS "name", last("rssi") AS "rssi" '
    f'FROM "openhop_advert" WHERE {R} AND $timeFilter GROUP BY "pubkey"', fmt="table")],
    12, 12, 10, extra={"transformations": [{"id": "merge", "options": {}}]},
    options={"view": {"id": "fit", "lat": 0, "lon": 0, "zoom": 2},
             "layers": [{"type": "markers", "name": "nodes", "config": {
                 "showLegend": False, "style": {"size": {"fixed": 6}}}}]})
panel("timeseries", "Neighbour link quality (EWMA SNR)", [target(
    mean_series("openhop_repeater_neighbor_link_ewma_snr_db", "peer_hash"),
    alias="$tag_peer_hash")], 0, 24, 8, unit="dB")

# -- System --------------------------------------------------------------------
row("System")
panel("timeseries", "CPU / memory / disk", [
    target(mean_series("openhop_system_cpu_usage_percent"), "A", alias="CPU"),
    target(mean_series("openhop_system_memory_usage_percent"), "B", alias="memory"),
    target(mean_series("openhop_system_disk_usage_percent"), "C", alias="disk"),
], 0, 12, unit="percent")
panel("timeseries", "Temperature", [target(
    mean_series("openhop_system_temperature_celsius", "sensor"), alias="$tag_sensor")],
    12, 12, unit="celsius")

# -- Packets & logs ------------------------------------------------------------
row("Packets & logs")
panel("table", "Recent packets", [target(
    'SELECT "type_name", "route_name", "rssi", "snr", "hop_count", "transmitted", '
    '"drop_reason", "packet_hash" '
    f'FROM "openhop_packet" WHERE {R} AND $timeFilter ORDER BY time DESC LIMIT 200',
    fmt="table")], 0, 24, 10)
panel("table", "Repeater log", [target(
    'SELECT "level", "logger", "message" FROM "openhop_log" '
    f'WHERE {R} AND "level" =~ /^$log_level$/ AND $timeFilter ORDER BY time DESC LIMIT 500',
    fmt="table")], 0, 24, 12)

# -- Exporter ------------------------------------------------------------------
row("History (imported from the Repeater, continued live)")
panel("timeseries", "Long-term traffic (RRD, packets/min)", [target(
    'SELECT mean("rx_count_per_second") * 60 AS "received", '
    'mean("tx_count_per_second") * 60 AS "transmitted", '
    'mean("drop_count_per_second") * 60 AS "dropped" '
    f'FROM "openhop_rrd" WHERE {R} AND $timeFilter GROUP BY time($__interval) fill(none)')],
    0, 12)
panel("timeseries", "Long-term RF (RRD)", [target(
    'SELECT mean("avg_rssi") AS "avg RSSI (dBm)", mean("avg_snr") AS "avg SNR (dB)" '
    f'FROM "openhop_rrd" WHERE {R} AND $timeFilter GROUP BY time($__interval) fill(none)')],
    12, 12)
panel("timeseries", "Noise floor samples", [target(
    'SELECT mean("noise_floor_dbm") AS "noise floor" FROM "openhop_noise_floor" '
    f"WHERE {R} AND $timeFilter GROUP BY time($__interval) fill(none)")], 0, 8, unit="dBm")
panel("timeseries", "Adverts received by contact type", [target(
    f'SELECT count("last_seen") FROM "openhop_advert_received" WHERE {R} AND $timeFilter '
    'GROUP BY time($__interval), "contact_type" fill(0)', alias="$tag_contact_type")],
    8, 8, extra={"fieldConfig": {"defaults": {"custom": {
        "drawStyle": "bars", "stacking": {"mode": "normal"}, "fillOpacity": 80}},
        "overrides": []}})
panel("timeseries", "CRC errors", [target(
    f'SELECT sum("count") FROM "openhop_crc_error" WHERE {R} AND $timeFilter '
    "GROUP BY time($__interval) fill(0)", alias="CRC errors")], 16, 8,
    extra={"fieldConfig": {"defaults": {"custom": {"drawStyle": "bars", "fillOpacity": 80}},
                           "overrides": []}})

row("Exporter health")
panel("timeseries", "Lines written per minute", [target(
    'SELECT non_negative_derivative(last("lines_written"), 1m) FROM "openhop_exporter" '
    f'WHERE {R} AND "stream" = \'writer\' AND $timeFilter GROUP BY time($__interval) fill(none)',
    alias="lines/min")], 0, 8)
panel("timeseries", "Spool backlog", [target(
    'SELECT last("spool_bytes") FROM "openhop_exporter" '
    f'WHERE {R} AND "stream" = \'writer\' AND $timeFilter GROUP BY time($__interval) fill(none)',
    alias="spool")], 8, 8, unit="bytes")
panel("timeseries", "Stream connections", [target(
    'SELECT last("connected") FROM "openhop_exporter" '
    f'WHERE {R} AND "stream" <> \'writer\' AND $timeFilter '
    'GROUP BY time($__interval), "stream" fill(previous)', alias="$tag_stream")], 16, 8)

dashboard = {
    "title": "openHop Repeater",
    "uid": "openhop-repeater-influx",
    "tags": ["openhop", "meshcore", "influxdb"],
    "timezone": "browser",
    "schemaVersion": 39,
    "version": 1,
    "refresh": "30s",
    "time": {"from": "now-6h", "to": "now"},
    "templating": {
        "list": [
            {
                "name": "datasource",
                "label": "InfluxDB",
                "type": "datasource",
                "query": "influxdb",
                "current": {},
            },
            {
                "name": "repeater",
                "label": "Repeater",
                "type": "query",
                "datasource": DS,
                "query": 'SHOW TAG VALUES FROM "openhop_repeater_up" WITH KEY = "repeater"',
                "refresh": 2,
                "multi": True,
                "includeAll": True,
                "current": {"text": "All", "value": "$__all"},
            },
            {
                "name": "log_level",
                "label": "Log level",
                "type": "custom",
                "query": "DEBUG,INFO,WARNING,ERROR,CRITICAL",
                "multi": True,
                "includeAll": True,
                "current": {"text": "All", "value": "$__all"},
            },
        ]
    },
    "panels": _panels,
}

OUT.parent.mkdir(exist_ok=True)
OUT.write_text(json.dumps(dashboard, indent=2) + "\n")
print(f"wrote {OUT} ({len(_panels)} panels)")
