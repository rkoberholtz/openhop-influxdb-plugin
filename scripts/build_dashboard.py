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


def last_field(measurement: str, field: str) -> str:
    return f'SELECT last("{field}") FROM "{measurement}" WHERE {R} AND $timeFilter'


def info_table(measurement: str, tags: list[str]) -> dict:
    by = ", ".join(f'"{t}"' for t in tags)
    return target(
        f'SELECT last("value") FROM "{measurement}" WHERE {R} AND $timeFilter GROUP BY {by}',
        fmt="table",
    )


def link_metric(measurement: str, name: str, ref: str) -> dict:
    return target(
        f'SELECT last("value") AS "{name}" FROM "{measurement}" WHERE {R} AND $timeFilter '
        'GROUP BY "peer_hash"',
        ref,
        fmt="table",
    )


def bars(stacked: bool = True) -> dict:
    custom = {"drawStyle": "bars", "fillOpacity": 80}
    if stacked:
        custom["stacking"] = {"mode": "normal"}
    return {"fieldConfig": {"defaults": {"custom": custom}, "overrides": []}}


hide_info_cols = {"id": "organize", "options": {"excludeByName": {"Time": True, "last": True}}}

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
panel("stat", "Radio", [target(last_value("openhop_repeater_radio_up"))], 0, 4, 4,
      extra={"fieldConfig": {"defaults": {"mappings": [{"type": "value", "options": {
          "0": {"text": "DOWN", "color": "red"}, "1": {"text": "UP", "color": "green"}}}]},
          "overrides": []}}, options=stat_opts)
panel("stat", "Last packet heard", [target(
    f'SELECT last("value") * 1000 FROM "openhop_repeater_last_packet_timestamp_seconds" '
    f"WHERE {R} AND $timeFilter")], 4, 4, 4, unit="dateTimeFromNow",
    options={**stat_opts, "graphMode": "none"})
panel("stat", "Last packet RSSI", [target(last_value("openhop_repeater_last_packet_rssi_dbm"))],
      8, 4, 4, unit="dBm", options=stat_opts)
panel("stat", "Last packet SNR", [target(last_value("openhop_repeater_last_packet_snr_db"))],
      12, 4, 4, unit="dB", options=stat_opts)
panel("stat", "Forwarded / hour", [target(last_value("openhop_repeater_forwarded_per_hour"))],
      16, 4, 4, options=stat_opts)
panel("stat", "Zero-hop neighbours", [target(last_value("openhop_repeater_zero_hop_neighbors"))],
      20, 4, 4, options=stat_opts)

# -- Identity ------------------------------------------------------------------
row("Identity")
panel("table", "Repeater", [info_table("openhop_repeater_info", [
    "node_name", "site_name", "local_hash", "version", "core_version", "radio_type"])],
    0, 10, 5, extra={"transformations": [hide_info_cols]})
panel("table", "Radio stack", [info_table("openhop_repeater_radio_info", [
    "mode", "tx_mode", "default_radio", "status"])],
    10, 8, 5, extra={"transformations": [hide_info_cols]})
panel("table", "Host", [info_table("openhop_system_info", ["os", "kernel", "arch"])],
      18, 6, 5, extra={"transformations": [hide_info_cols]})
panel("table", "Radios", [target(
    'SELECT last("frequency_hz") / 1000000 AS "frequency (MHz)", '
    'last("bandwidth_hz") / 1000 AS "bandwidth (kHz)", last("spreading_factor") AS "SF", '
    'last("coding_rate") AS "CR", last("tx_power_dbm") AS "TX power (dBm)" '
    f'FROM "openhop_radio" WHERE {R} AND $timeFilter '
    'GROUP BY "radio_id", "radio_type", "default"', fmt="table")],
    0, 24, 5, extra={"transformations": [
        {"id": "organize", "options": {"excludeByName": {"Time": True}}},
        {"id": "sortBy", "options": {"sort": [{"field": "radio_id"}]}},
    ], "fieldConfig": {"defaults": {}, "overrides": [
        {"matcher": {"id": "byName", "options": "frequency (MHz)"},
         "properties": [{"id": "decimals", "value": 3}]}]}})

# -- Per radio -----------------------------------------------------------------
# Packet records carry the receiving and transmitting radio, so these panels split
# traffic by radio. The Repeater's counters, noise floor and LBT stats are totals
# for the whole stack and cannot be split this way.
# A forwarded packet can go out on several radios; openhop_packet_tx has one point
# per radio it was sent on, so TX counts include every egress, not just the primary.
RX = f'{R} AND "rx_radio_id" =~ /^$radio$/'
TX = f'{R} AND "radio_id" =~ /^$radio$/'
row("Per radio")
panel("table", "Radio summary", [
    target(f'SELECT count("rssi") AS "received", mean("rssi") AS "mean RSSI (dBm)", '
           f'mean("snr") AS "mean SNR (dB)" FROM "openhop_packet" WHERE {RX} AND $timeFilter '
           'GROUP BY "rx_radio_id"', "A", fmt="table"),
    target(f'SELECT count("rssi") AS "dropped" FROM "openhop_packet" WHERE {RX} '
           'AND "dropped" = \'true\' AND $timeFilter GROUP BY "rx_radio_id"', "B", fmt="table"),
    target(f'SELECT count("rssi") AS "duplicates" FROM "openhop_packet" WHERE {RX} '
           'AND "is_duplicate" = \'true\' AND $timeFilter GROUP BY "rx_radio_id"', "C",
           fmt="table"),
], 0, 12, 6, extra={"transformations": [
    {"id": "merge", "options": {}},
    {"id": "organize", "options": {"excludeByName": {"Time": True},
                                   "renameByName": {"rx_radio_id": "radio"}}},
], "fieldConfig": {"defaults": {"decimals": 1}, "overrides": [
    {"matcher": {"id": "byRegexp", "options": "received|dropped|duplicates"},
     "properties": [{"id": "decimals", "value": 0}]}]}})
panel("table", "Packet types by radio", [target(
    f'SELECT count("rssi") FROM "openhop_packet" WHERE {RX} AND $timeFilter '
    'GROUP BY "rx_radio_id", "type_name"', fmt="table")], 12, 12, 6,
    extra={"transformations": [
        {"id": "merge", "options": {}},
        {"id": "groupingToMatrix", "options": {
            "columnField": "rx_radio_id", "rowField": "type_name", "valueField": "count",
            "emptyValue": "zero"}},
        {"id": "organize", "options": {"renameByName": {"type_name\\rx_radio_id": "type"}}},
    ], "fieldConfig": {"defaults": {"displayName": "${__field.name}"}, "overrides": []}})
panel("timeseries", "Received by radio", [target(
    f'SELECT count("rssi") FROM "openhop_packet" WHERE {RX} AND $timeFilter '
    'GROUP BY time($__interval), "rx_radio_id" fill(0)', alias="$tag_rx_radio_id")],
    0, 12, extra=bars())
panel("timeseries", "Transmitted by radio", [target(
    f'SELECT count("sent") FROM "openhop_packet_tx" WHERE {TX} '
    'AND $timeFilter GROUP BY time($__interval), "radio_id" fill(0)',
    alias="$tag_radio_id")], 12, 12, extra=bars())
panel("timeseries", "RSSI by radio", [target(
    f'SELECT mean("rssi") FROM "openhop_packet" WHERE {RX} AND $timeFilter '
    'GROUP BY time($__interval), "rx_radio_id" fill(none)', alias="$tag_rx_radio_id")],
    0, 8, unit="dBm")
panel("timeseries", "SNR by radio", [target(
    f'SELECT mean("snr") FROM "openhop_packet" WHERE {RX} AND $timeFilter '
    'GROUP BY time($__interval), "rx_radio_id" fill(none)', alias="$tag_rx_radio_id")],
    8, 8, unit="dB")
panel("timeseries", "Drops by radio", [target(
    f'SELECT count("rssi") FROM "openhop_packet" WHERE {RX} AND "dropped" = \'true\' '
    'AND $timeFilter GROUP BY time($__interval), "rx_radio_id" fill(0)',
    alias="$tag_rx_radio_id")], 16, 8, extra=bars())
# ADVERT packets carry the advertiser's pubkey (src_pubkey), so they show which
# radio heard which node. A counts adverts; B's selector time is the last one
# heard; C looks up names from the latest neighbour snapshot (any time).
# Only the first copy of each advert counts: the Repeater dedups across all its
# radios, so later copies (another repeater re-flooding what we forwarded, or an
# echo of our own transmission) are is_duplicate and say nothing about which
# radio first heard the node. Adverts are flooded, so $max_hops can also narrow
# them to ones heard straight from the node (0 hops) rather than through a relay.
# Adverts without an rx_radio_id would form an unnamed radio column, so drop them.
ADV_ALL = (f'{R} AND "type_name" = \'ADVERT\' AND "src_pubkey" != \'\' '
           'AND "rx_radio_id" != \'\' AND "is_duplicate" = \'false\' '
           'AND "hop_count" <= $max_hops AND $timeFilter')
ADV = f'{ADV_ALL} AND "rx_radio_id" =~ /^$radio$/'
NAMES = target(f'SELECT last("node_name") AS "name" FROM "openhop_advert" WHERE {R} '
               'GROUP BY "pubkey", "contact_type"', "C", fmt="table")
panel("table", "Nodes heard by radio", [
    target(f'SELECT count("rssi") AS "adverts" FROM "openhop_packet" WHERE {ADV} '
           'GROUP BY "rx_radio_id", "src_pubkey"', "A", fmt="table"),
    target(f'SELECT last("rssi") AS "last RSSI (dBm)", "snr" AS "last SNR (dB)" '
           f'FROM "openhop_packet" WHERE {ADV} GROUP BY "rx_radio_id", "src_pubkey"', "B",
           fmt="table"),
    NAMES,
], 0, 24, 10, extra={"transformations": [
    {"id": "organize", "filter": {"id": "byRefId", "options": "A"},
     "options": {"excludeByName": {"Time": True}}},
    {"id": "merge", "filter": {"id": "byRefId", "options": "/^[AB]$/"}, "options": {}},
    {"id": "organize", "filter": {"id": "byRefId", "options": "C"},
     "options": {"excludeByName": {"Time": True}, "renameByName": {"pubkey": "src_pubkey"}}},
    {"id": "joinByField", "options": {"byField": "src_pubkey", "mode": "outerTabular"}},
    {"id": "organize", "options": {
        "indexByName": {"rx_radio_id": 0, "name": 1, "contact_type": 2, "src_pubkey": 3,
                        "adverts": 4, "last RSSI (dBm)": 5, "last SNR (dB)": 6, "Time": 7},
        "renameByName": {"rx_radio_id": "radio", "contact_type": "type",
                         "src_pubkey": "pubkey", "Time": "last heard"}}},
    {"id": "filterByValue", "options": {"type": "exclude", "match": "any", "filters": [
        {"fieldName": "radio", "config": {"id": "isNull", "options": {}}}]}},
    {"id": "sortBy", "options": {"sort": [{"field": "adverts", "desc": True}]}},
], "fieldConfig": {"defaults": {}, "overrides": [
    {"matcher": {"id": "byName", "options": "last heard"},
     "properties": [{"id": "unit", "value": "dateTimeFromNow"}]},
    {"matcher": {"id": "byName", "options": "pubkey"},
     "properties": [{"id": "custom.width", "value": 160}]},
]}})
# One row per node, one column of advert counts per radio (blank = never heard on
# it). B counts the radios that heard the node, so single-radio nodes sort to the
# top. It ignores $radio: whether a node is unique to a radio needs all of them.
panel("table", "Node coverage by radio", [
    target(f'SELECT count("rssi") AS "adverts" FROM "openhop_packet" WHERE {ADV_ALL} '
           'GROUP BY "rx_radio_id", "src_pubkey"', "A", fmt="table"),
    target('SELECT count("adverts") AS "radios" FROM (SELECT count("rssi") AS "adverts" '
           f'FROM "openhop_packet" WHERE {ADV_ALL} GROUP BY "rx_radio_id", "src_pubkey") '
           'GROUP BY "src_pubkey"', "B", fmt="table"),
    NAMES,
], 0, 24, 10, extra={"transformations": [
    {"id": "groupingToMatrix", "filter": {"id": "byRefId", "options": "A"}, "options": {
        "columnField": "rx_radio_id", "rowField": "src_pubkey", "valueField": "adverts",
        "emptyValue": "null"}},
    # The matrix frame loses its refId, so this rename cannot be filtered.
    {"id": "organize", "options": {"renameByName": {"src_pubkey\\rx_radio_id": "src_pubkey"}}},
    {"id": "organize", "filter": {"id": "byRefId", "options": "/^[BC]$/"},
     "options": {"excludeByName": {"Time": True}, "renameByName": {"pubkey": "src_pubkey"}}},
    # Join names onto B first: a single three-frame outerTabular join leaves
    # unmatched rows behind.
    {"id": "joinByField", "filter": {"id": "byRefId", "options": "/^[BC]$/"},
     "options": {"byField": "src_pubkey", "mode": "outerTabular"}},
    {"id": "joinByField", "options": {"byField": "src_pubkey", "mode": "outerTabular"}},
    {"id": "filterByValue", "options": {"type": "exclude", "match": "any", "filters": [
        {"fieldName": "radios", "config": {"id": "isNull", "options": {}}}]}},
    {"id": "organize", "options": {
        "indexByName": {"name": 0, "contact_type": 1, "src_pubkey": 2, "radios": 3},
        "renameByName": {"contact_type": "type", "src_pubkey": "pubkey"}}},
    {"id": "sortBy", "options": {"sort": [{"field": "radios"}]}},
], "fieldConfig": {"defaults": {"displayName": "${__field.name}"}, "overrides": [
    {"matcher": {"id": "byName", "options": "radios"},
     "properties": [
         {"id": "custom.cellOptions", "value": {"type": "color-background"}},
         {"id": "thresholds", "value": {"mode": "absolute", "steps": [
             {"color": "orange", "value": None}, {"color": "transparent", "value": 2}]}}]},
    {"matcher": {"id": "byName", "options": "pubkey"},
     "properties": [{"id": "custom.width", "value": 160}]},
]}})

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
panel("timeseries", "Flood vs direct (per minute)", [
    target(rate("openhop_repeater_received_flood_packets_total"), "A", alias="received flood"),
    target(rate("openhop_repeater_received_direct_packets_total"), "B", alias="received direct"),
    target(rate("openhop_repeater_sent_flood_packets_total"), "C", alias="sent flood"),
    target(rate("openhop_repeater_sent_direct_packets_total"), "D", alias="sent direct"),
], 0, 12)
panel("timeseries", "Duplicates suppressed (per minute)", [
    target(rate("openhop_repeater_flood_duplicates_total"), "A", alias="flood"),
    target(rate("openhop_repeater_direct_duplicates_total"), "B", alias="direct"),
], 12, 12, extra=bars())

# -- Airtime & LBT -------------------------------------------------------------
row("Airtime & listen-before-talk")
panel("timeseries", "Airtime used (seconds per minute)", [
    target(rate("openhop_repeater_airtime_seconds_total"), "A", alias="TX"),
    target(rate("openhop_repeater_rx_airtime_seconds_total"), "B", alias="RX"),
], 0, 8, unit="s")
panel("timeseries", "Duty-cycle budget", [
    target(mean_series("openhop_repeater_current_airtime_seconds"), "A", alias="used"),
    target(mean_series("openhop_repeater_max_airtime_seconds"), "B", alias="limit"),
], 8, 8, unit="s", extra={"fieldConfig": {"defaults": {}, "overrides": [{
    "matcher": {"id": "byName", "options": "limit"},
    "properties": [{"id": "custom.lineStyle", "value": {"fill": "dash", "dash": [10, 10]}},
                   {"id": "color", "value": {"mode": "fixed", "fixedColor": "red"}}]}]}})
panel("timeseries", "LBT first-attempt success", [target(
    mean_series("openhop_repeater_lbt_first_attempt_success_rate_percent"), alias="success")],
    16, 8, unit="percent", extra={"fieldConfig": {"defaults": {"min": 0, "max": 100},
                                                  "overrides": []}})
panel("timeseries", "LBT attempts per transmission", [
    target(mean_series("openhop_repeater_lbt_avg_attempts"), "A", alias="avg"),
    target(mean_series("openhop_repeater_lbt_median_attempts"), "B", alias="median"),
    target(mean_series("openhop_repeater_lbt_max_attempts"), "C", alias="max"),
], 0, 12)
panel("timeseries", "LBT busy channel / failed TX", [
    target(mean_series("openhop_repeater_lbt_busy_channel_events"), "A",
           alias="busy channel events"),
    target(mean_series("openhop_repeater_lbt_failed_transmissions"), "B",
           alias="failed transmissions"),
    target(mean_series("openhop_repeater_lbt_retry_packets"), "C", alias="retried packets"),
], 12, 12)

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
    alias="$tag_peer_hash")], 0, 12, 8, unit="dB")
panel("timeseries", "Neighbour link score (EWMA)", [target(
    mean_series("openhop_repeater_neighbor_link_ewma_score", "peer_hash"),
    alias="$tag_peer_hash")], 12, 12, 8, extra={"fieldConfig": {"defaults": {"min": 0, "max": 1},
                                                              "overrides": []}})
panel("table", "Neighbour links", [
    link_metric("openhop_repeater_neighbor_link_active", "active", "A"),
    link_metric("openhop_repeater_neighbor_link_ewma_score", "EWMA score", "B"),
    link_metric("openhop_repeater_neighbor_link_ewma_snr_db", "EWMA SNR (dB)", "C"),
    link_metric("openhop_repeater_neighbor_link_ewma_rssi_dbm", "EWMA RSSI (dBm)", "D"),
    link_metric("openhop_repeater_neighbor_link_last_snr_db", "last SNR (dB)", "E"),
    link_metric("openhop_repeater_neighbor_link_last_rssi_dbm", "last RSSI (dBm)", "F"),
    link_metric("openhop_repeater_neighbor_link_sample_count", "samples", "G"),
    link_metric("openhop_repeater_neighbor_link_age_seconds", "age (s)", "H"),
], 0, 24, 8, extra={
    "transformations": [
        {"id": "merge", "options": {}},
        {"id": "organize", "options": {"excludeByName": {"Time": True}}},
        {"id": "sortBy", "options": {"sort": [{"field": "EWMA score", "desc": True}]}},
    ],
    "fieldConfig": {"defaults": {}, "overrides": [
        {"matcher": {"id": "byName", "options": "active"}, "properties": [
            {"id": "mappings", "value": [{"type": "value", "options": {
                "0": {"text": "no", "color": "text"}, "1": {"text": "yes", "color": "green"}}}]},
            {"id": "custom.cellOptions", "value": {"type": "color-text"}}]},
        {"matcher": {"id": "byName", "options": "EWMA score"}, "properties": [
            {"id": "custom.cellOptions", "value": {"type": "gauge", "mode": "basic"}},
            {"id": "min", "value": 0}, {"id": "max", "value": 1}]},
    ]},
})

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
panel("timeseries", "Load average", [
    target(mean_series("openhop_system_load1"), "A", alias="1m"),
    target(mean_series("openhop_system_load5"), "B", alias="5m"),
    target(mean_series("openhop_system_load15"), "C", alias="15m"),
], 0, 8)
panel("timeseries", "Network throughput", [
    target('SELECT non_negative_derivative(last("value"), 1s) FROM '
           f'"openhop_system_network_receive_bytes_total" WHERE {R} AND $timeFilter '
           "GROUP BY time($__interval) fill(none)", "A", alias="receive"),
    target('SELECT non_negative_derivative(last("value"), 1s) * -1 FROM '
           f'"openhop_system_network_transmit_bytes_total" WHERE {R} AND $timeFilter '
           "GROUP BY time($__interval) fill(none)", "B", alias="transmit"),
], 8, 8, unit="Bps")
panel("timeseries", "Memory", [
    target(mean_series("openhop_system_memory_used_bytes"), "A", alias="used"),
    target(mean_series("openhop_system_memory_available_bytes"), "B", alias="available"),
    target(mean_series("openhop_system_memory_total_bytes"), "C", alias="total"),
], 16, 8, unit="bytes")

# -- GPS -----------------------------------------------------------------------
row("GPS")
panel("stat", "Fix", [target(last_field("openhop_gps", "fix_valid"))], 0, 4, 4,
      extra={"fieldConfig": {"defaults": {"mappings": [{"type": "value", "options": {
          "0": {"text": "NO FIX", "color": "red"}, "1": {"text": "FIX", "color": "green"}}}]},
          "overrides": []}}, options={**stat_opts, "graphMode": "none"})
panel("stat", "Satellites used", [target(last_field("openhop_gps", "satellites_used"))],
      4, 4, 4, options=stat_opts)
panel("stat", "HDOP", [target(last_field("openhop_gps", "hdop"))], 8, 4, 4,
      extra={"fieldConfig": {"defaults": {"decimals": 1, "thresholds": {"mode": "absolute",
          "steps": [{"color": "green", "value": None}, {"color": "yellow", "value": 2},
                    {"color": "red", "value": 5}]}}, "overrides": []}}, options=stat_opts)
panel("stat", "Altitude", [target(last_field("openhop_gps", "altitude_m"))], 12, 4, 4,
      unit="lengthm", options=stat_opts)
panel("stat", "Fix age", [target(last_field("openhop_gps", "age_seconds"))], 16, 4, 4,
      unit="s", options=stat_opts)
panel("stat", "Satellite SNR (avg)", [target(last_field("openhop_gps", "satellite_snr_avg"))],
      20, 4, 4, unit="dB", options=stat_opts)
panel("timeseries", "Satellites", [target(
    'SELECT mean("satellites_used") AS "used", mean("satellites_in_view") AS "in view" '
    f'FROM "openhop_gps" WHERE {R} AND $timeFilter GROUP BY time($__interval) fill(none)')],
    0, 12)
panel("timeseries", "Dilution of precision", [target(
    'SELECT mean("hdop") AS "HDOP", mean("vdop") AS "VDOP", mean("pdop") AS "PDOP" '
    f'FROM "openhop_gps" WHERE {R} AND $timeFilter GROUP BY time($__interval) fill(none)')],
    12, 12)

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
# Noise-floor and CRC history carry radio_id on a Repeater with two or more radios.
panel("timeseries", "Noise floor samples", [target(
    'SELECT mean("noise_floor_dbm") FROM "openhop_noise_floor" '
    f'WHERE {R} AND $timeFilter GROUP BY time($__interval), "radio_id" fill(none)',
    alias="noise floor $tag_radio_id")], 0, 8, unit="dBm")
panel("timeseries", "Adverts received by contact type", [target(
    f'SELECT count("last_seen") FROM "openhop_advert_received" WHERE {R} AND $timeFilter '
    'GROUP BY time($__interval), "contact_type" fill(0)', alias="$tag_contact_type")],
    8, 8, extra={"fieldConfig": {"defaults": {"custom": {
        "drawStyle": "bars", "stacking": {"mode": "normal"}, "fillOpacity": 80}},
        "overrides": []}})
panel("timeseries", "CRC errors", [target(
    f'SELECT sum("count") FROM "openhop_crc_error" WHERE {R} AND $timeFilter '
    'GROUP BY time($__interval), "radio_id" fill(0)', alias="CRC errors $tag_radio_id")], 16, 8,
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
panel("state-timeline", "Repeater API endpoints", [target(
    f'SELECT last("value") FROM "openhop_repeater_api_endpoint_up" WHERE {R} AND $timeFilter '
    'GROUP BY time($__interval), "endpoint" fill(previous)', alias="$tag_endpoint")], 0, 16, 10,
    extra={"fieldConfig": {"defaults": {"mappings": [{"type": "value", "options": {
        "0": {"text": "down", "color": "red"}, "1": {"text": "up", "color": "green"}}}]},
        "overrides": []}},
    options={"showValue": "never", "mergeValues": True, "rowHeight": 0.8})
panel("timeseries", "API response size", [target(
    mean_series("openhop_repeater_api_response_bytes"), alias="total")], 16, 8, 10,
    unit="bytes")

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
                "name": "radio",
                "label": "Radio",
                "type": "query",
                "datasource": DS,
                "query": 'SHOW TAG VALUES FROM "openhop_packet" WITH KEY = "rx_radio_id" '
                'WHERE "repeater" =~ /^$repeater$/',
                "refresh": 2,
                "multi": True,
                "includeAll": True,
                "current": {"text": "All", "value": "$__all"},
            },
            {
                "name": "max_hops",
                "label": "Advert hops",
                "type": "custom",
                "query": "Any : 255,Direct only : 0",
                "current": {"text": "Any", "value": "255"},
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
