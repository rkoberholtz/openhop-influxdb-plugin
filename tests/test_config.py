import json

import pytest

from openhop_influxdb_plugin.config import ConfigError, load_config, parse_config


def test_defaults_parse_without_influx():
    cfg = parse_config({})
    assert cfg.repeater_url == "http://127.0.0.1:8000"
    assert not cfg.influx_configured


def test_default_file_matches_code_defaults():
    from pathlib import Path

    from openhop_influxdb_plugin.config import DEFAULT_CONFIG

    root = Path(__file__).resolve().parents[1]
    assert json.loads((root / "config.default.json").read_text()) == DEFAULT_CONFIG
    manifest = json.loads((root / "openhop-plugin.json").read_text())
    assert manifest["config"]["defaults"] == DEFAULT_CONFIG


def test_bearer_prefix_stripped_and_redacted():
    cfg = parse_config({"repeater_api_token": "Bearer abc", "influx_token": "t"})
    assert cfg.repeater_api_token == "abc"
    red = cfg.redacted()
    assert red["repeater_api_token"] == "***" and red["influx_token"] == "***"
    assert red["influx_password"] == ""


@pytest.mark.parametrize(
    "raw, message",
    [
        ({"influx_version": "v9"}, "influx_version"),
        ({"influx_url": "ftp://x"}, "influx_url"),
        ({"influx_url": "http://x", "influx_org": ""}, "influx_org"),
        ({"influx_url": "http://x", "influx_version": "v1", "influx_database": ""}, "database"),
        ({"metrics_interval_seconds": 1}, "metrics_interval_seconds"),
        ({"stream_logs": "maybe"}, "stream_logs"),
        ({"log_min_level": "LOUD"}, "log_min_level"),
    ],
)
def test_invalid(raw, message):
    with pytest.raises(ConfigError, match=message):
        parse_config(raw)


def test_v3_needs_no_org():
    cfg = parse_config({"influx_url": "http://x:8181/", "influx_version": "v3"})
    assert cfg.influx_url == "http://x:8181"


def test_load_config_bad_json(tmp_path):
    (tmp_path / "config.json").write_text("{nope")
    with pytest.raises(ConfigError, match="not valid JSON"):
        load_config(tmp_path)


def test_unknown_keys_ignored(tmp_path):
    (tmp_path / "config.json").write_text(json.dumps({"bogus": 1, "batch_size": 10}))
    assert load_config(tmp_path).batch_size == 10
