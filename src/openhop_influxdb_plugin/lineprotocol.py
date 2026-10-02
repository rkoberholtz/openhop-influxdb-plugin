"""Minimal InfluxDB line protocol encoder.

Numeric fields are always written as floats (bools stay booleans) so a value
that is sometimes an int and sometimes a float in Repeater JSON never causes a
field type conflict, which InfluxDB rejects for the whole batch.
"""

from __future__ import annotations

import math
import time
from collections.abc import Mapping
from dataclasses import dataclass, field

FieldValue = float | int | bool | str

_MAX_STRING_FIELD = 64 * 1024
_MAX_TAG_VALUE = 256


@dataclass(slots=True)
class Point:
    measurement: str
    fields: dict[str, FieldValue]
    tags: dict[str, str] = field(default_factory=dict)
    time_ns: int | None = None


def now_ns() -> int:
    return time.time_ns()


def seconds_to_ns(ts: float) -> int:
    # Round through microseconds so the same float (e.g. a packet timestamp seen
    # over the WebSocket and again from the database) always maps to the same
    # nanosecond value; InfluxDB then overwrites rather than duplicates it.
    return int(round(float(ts) * 1_000_000)) * 1000


def _escape_measurement(value: str) -> str:
    return value.replace("\\", "\\\\").replace(",", r"\,").replace(" ", r"\ ")


def _escape_key(value: str) -> str:
    return value.replace("\\", "\\\\").replace(",", r"\,").replace("=", r"\=").replace(" ", r"\ ")


def _clean_tag_value(value: str) -> str:
    return " ".join(value.split())[:_MAX_TAG_VALUE]


def _format_field(value: FieldValue) -> str | None:
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (int, float)):
        number = float(value)
        if not math.isfinite(number):
            return None
        return repr(number)
    if isinstance(value, str):
        text = value[:_MAX_STRING_FIELD]
        text = text.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")
        return f'"{text}"'
    return None


def encode(point: Point, default_tags: Mapping[str, str] | None = None) -> str | None:
    """Encode a point; returns None when it has no valid fields."""
    if not point.measurement:
        return None
    field_parts = []
    for key in sorted(point.fields):
        if not key:
            continue
        formatted = _format_field(point.fields[key])
        if formatted is not None:
            field_parts.append(f"{_escape_key(key)}={formatted}")
    if not field_parts:
        return None

    tags: dict[str, str] = {}
    if default_tags:
        tags.update(default_tags)
    tags.update(point.tags)
    tag_parts = []
    for key in sorted(tags):
        value = tags[key]
        if value is None or not key:
            continue
        cleaned = _clean_tag_value(str(value))
        if cleaned:
            tag_parts.append(f"{_escape_key(key)}={_escape_key(cleaned)}")

    head = _escape_measurement(point.measurement)
    if tag_parts:
        head += "," + ",".join(tag_parts)
    ts = point.time_ns if point.time_ns is not None else now_ns()
    return f"{head} {','.join(field_parts)} {ts}"
