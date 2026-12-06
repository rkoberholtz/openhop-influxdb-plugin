from __future__ import annotations

import json
from dataclasses import dataclass, fields
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit, urlunsplit

DEFAULT_CONFIG: dict[str, Any] = {
    "repeater_url": "http://127.0.0.1:8000",
    "repeater_api_token": "",
    "repeater_verify_tls": True,
    "repeater_tag": "",
    "influx_url": "",
    "influx_version": "v2",
    "influx_token": "",
    "influx_org": "",
    "influx_bucket": "openhop",
    "influx_database": "openhop",
    "influx_retention_policy": "",
    "influx_username": "",
    "influx_password": "",
    "influx_create_database": True,
    "influx_verify_tls": True,
    "stream_metrics": True,
    "stream_packets": True,
    "stream_logs": True,
    "stream_snapshots": True,
    "stream_history": True,
    "metrics_interval_seconds": 30,
    "snapshot_interval_seconds": 300,
    "request_timeout_seconds": 10,
    "initial_backfill_hours": "all",
    "backfill_hours": "all",
    "backfill_request_id": "",
    "log_min_level": "INFO",
    "include_payload": False,
    "include_raw_packet": False,
    "include_locations": True,
    "batch_size": 5000,
    "flush_interval_seconds": 5,
    "spool_max_mb": 50,
}

SECRET_KEYS = frozenset({"repeater_api_token", "influx_token", "influx_password"})
LOG_LEVELS = {"DEBUG": 10, "INFO": 20, "WARNING": 30, "ERROR": 40, "CRITICAL": 50}
INFLUX_VERSIONS = {"v1", "v2", "v3"}


class ConfigError(ValueError):
    pass


@dataclass(frozen=True, slots=True)
class PluginConfig:
    repeater_url: str
    repeater_api_token: str
    repeater_verify_tls: bool
    repeater_tag: str

    influx_url: str
    influx_version: str
    influx_token: str
    influx_org: str
    influx_bucket: str
    influx_database: str
    influx_retention_policy: str
    influx_username: str
    influx_password: str
    influx_create_database: bool
    influx_verify_tls: bool

    stream_metrics: bool
    stream_packets: bool
    stream_logs: bool
    stream_snapshots: bool
    stream_history: bool

    metrics_interval_seconds: int
    snapshot_interval_seconds: int
    request_timeout_seconds: float
    initial_backfill_hours: int | None  # None = everything the Repeater still has
    backfill_hours: int | None
    backfill_request_id: str
    log_min_level: str

    include_payload: bool
    include_raw_packet: bool
    include_locations: bool

    batch_size: int
    flush_interval_seconds: float
    spool_max_mb: int

    @property
    def influx_configured(self) -> bool:
        return bool(self.influx_url)

    @property
    def log_min_levelno(self) -> int:
        return LOG_LEVELS[self.log_min_level]

    def redacted(self) -> dict[str, Any]:
        out = {}
        for f in fields(self):
            value = getattr(self, f.name)
            if f.name in SECRET_KEYS and value:
                value = "***"
            elif f.name.endswith("_url"):
                value = redact_url(value)
            out[f.name] = value
        return out


def redact_url(url: str) -> str:
    """The URL with any user:password replaced by ***, for logs and displays."""
    parts = urlsplit(url)
    if "@" not in parts.netloc:
        return url
    host = parts.netloc.rsplit("@", 1)[1]  # keeps the port and any IPv6 brackets
    return urlunsplit(parts._replace(netloc=f"***@{host}"))


def _url(value: Any, name: str, *, required: bool) -> str:
    raw = str(value or "").strip().rstrip("/")
    if not raw:
        if required:
            raise ConfigError(f"{name} is required")
        return ""
    parts = urlsplit(raw)
    if parts.scheme not in {"http", "https"} or not parts.netloc:
        raise ConfigError(f"{name} must be an http:// or https:// URL")
    if parts.query or parts.fragment:
        raise ConfigError(f"{name} must not contain a query string or fragment")
    return raw


def _bool(value: Any, name: str) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, str) and value.strip().lower() in {"true", "false"}:
        return value.strip().lower() == "true"
    raise ConfigError(f"{name} must be true or false")


def _int(value: Any, name: str, low: int, high: int) -> int:
    try:
        number = int(value)
    except (TypeError, ValueError) as exc:
        raise ConfigError(f"{name} must be an integer") from exc
    if not low <= number <= high:
        raise ConfigError(f"{name} must be between {low} and {high}")
    return number


def _float(value: Any, name: str, low: float, high: float) -> float:
    try:
        number = float(value)
    except (TypeError, ValueError) as exc:
        raise ConfigError(f"{name} must be a number") from exc
    if not low <= number <= high:
        raise ConfigError(f"{name} must be between {low} and {high}")
    return number


MAX_BACKFILL_HOURS = 24 * 3650


def parse_hours(value: Any, name: str = "hours") -> int | None:
    """Hours of history to import: an integer, or "all" (returned as None)."""
    if isinstance(value, str) and value.strip().lower() == "all":
        return None
    if isinstance(value, bool):
        raise ConfigError(f'{name} must be a number of hours or "all"')
    try:
        return _int(value, name, 0, MAX_BACKFILL_HOURS)
    except ConfigError as exc:
        raise ConfigError(f'{name} must be 0-{MAX_BACKFILL_HOURS} hours or "all"') from exc


def _str(value: Any) -> str:
    return str(value if value is not None else "").strip()


def parse_config(raw: dict[str, Any]) -> PluginConfig:
    if not isinstance(raw, dict):
        raise ConfigError("config.json must contain a JSON object")
    cfg = dict(DEFAULT_CONFIG)
    cfg.update({k: v for k, v in raw.items() if k in DEFAULT_CONFIG})

    token = _str(cfg["repeater_api_token"])
    if token.lower().startswith("bearer "):
        token = token[7:].strip()

    version = _str(cfg["influx_version"]).lower()
    if version not in INFLUX_VERSIONS:
        raise ConfigError("influx_version must be v1, v2 or v3")

    level = _str(cfg["log_min_level"]).upper()
    if level not in LOG_LEVELS:
        raise ConfigError(f"log_min_level must be one of {', '.join(LOG_LEVELS)}")

    config = PluginConfig(
        repeater_url=_url(cfg["repeater_url"], "repeater_url", required=True),
        repeater_api_token=token,
        repeater_verify_tls=_bool(cfg["repeater_verify_tls"], "repeater_verify_tls"),
        repeater_tag=_str(cfg["repeater_tag"]),
        influx_url=_url(cfg["influx_url"], "influx_url", required=False),
        influx_version=version,
        influx_token=_str(cfg["influx_token"]),
        influx_org=_str(cfg["influx_org"]),
        influx_bucket=_str(cfg["influx_bucket"]),
        influx_database=_str(cfg["influx_database"]),
        influx_retention_policy=_str(cfg["influx_retention_policy"]),
        influx_username=_str(cfg["influx_username"]),
        influx_password=_str(cfg["influx_password"]),
        influx_create_database=_bool(cfg["influx_create_database"], "influx_create_database"),
        influx_verify_tls=_bool(cfg["influx_verify_tls"], "influx_verify_tls"),
        stream_metrics=_bool(cfg["stream_metrics"], "stream_metrics"),
        stream_packets=_bool(cfg["stream_packets"], "stream_packets"),
        stream_logs=_bool(cfg["stream_logs"], "stream_logs"),
        stream_snapshots=_bool(cfg["stream_snapshots"], "stream_snapshots"),
        stream_history=_bool(cfg["stream_history"], "stream_history"),
        metrics_interval_seconds=_int(
            cfg["metrics_interval_seconds"], "metrics_interval_seconds", 5, 3600
        ),
        snapshot_interval_seconds=_int(
            cfg["snapshot_interval_seconds"], "snapshot_interval_seconds", 30, 86400
        ),
        request_timeout_seconds=_float(
            cfg["request_timeout_seconds"], "request_timeout_seconds", 1, 120
        ),
        initial_backfill_hours=parse_hours(cfg["initial_backfill_hours"], "initial_backfill_hours"),
        backfill_hours=parse_hours(cfg["backfill_hours"], "backfill_hours"),
        backfill_request_id=_str(cfg["backfill_request_id"]),
        log_min_level=level,
        include_payload=_bool(cfg["include_payload"], "include_payload"),
        include_raw_packet=_bool(cfg["include_raw_packet"], "include_raw_packet"),
        include_locations=_bool(cfg["include_locations"], "include_locations"),
        batch_size=_int(cfg["batch_size"], "batch_size", 1, 50000),
        flush_interval_seconds=_float(
            cfg["flush_interval_seconds"], "flush_interval_seconds", 0.5, 300
        ),
        spool_max_mb=_int(cfg["spool_max_mb"], "spool_max_mb", 0, 4096),
    )

    if config.influx_configured:
        if version == "v1" and not config.influx_database:
            raise ConfigError("influx_database is required for influx_version v1")
        if version in {"v2", "v3"} and not config.influx_bucket:
            raise ConfigError("influx_bucket is required for influx_version v2/v3")
        if version == "v2" and not config.influx_org:
            raise ConfigError("influx_org is required for influx_version v2")
    return config


def load_config(data_dir: str | Path) -> PluginConfig:
    path = Path(data_dir) / "config.json"
    raw: Any = {}
    if path.exists():
        try:
            raw = json.loads(path.read_text(encoding="utf-8"))
        except json.JSONDecodeError as exc:
            raise ConfigError(f"config.json is not valid JSON: {exc}") from exc
        except (OSError, UnicodeDecodeError) as exc:
            raise ConfigError(f"config.json cannot be read: {exc}") from exc
    return parse_config(raw)
