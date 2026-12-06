import json
import os
import signal
import subprocess
import sys
import time

from openhop_influxdb_plugin.main import main


def _write_config(tmp_path, **cfg):
    (tmp_path / "config.json").write_text(json.dumps(cfg))


def test_check_config_redacts(tmp_path, capsys):
    _write_config(tmp_path, repeater_api_token="abc", influx_url="http://i", influx_org="o")
    assert main(["--data-dir", str(tmp_path), "--check-config"]) == 0
    out = json.loads(capsys.readouterr().out)
    assert out["repeater_api_token"] == "***"


def test_check_config_invalid(tmp_path):
    _write_config(tmp_path, influx_version="nope")
    assert main(["--data-dir", str(tmp_path), "--check-config"]) == 2


def test_once_dry_run(tmp_path, repeater, capsys):
    _write_config(
        tmp_path,
        repeater_url=repeater.url,
        repeater_api_token="secret-token",
        initial_backfill_hours=1,
    )
    assert main(["--data-dir", str(tmp_path), "--once", "--dry-run"]) == 0
    lines = capsys.readouterr().out.splitlines()
    assert any(line.startswith("openhop_repeater_up,repeater=hilltop-rpt ") for line in lines)
    assert sum(line.startswith("openhop_packet,") for line in lines) == 2
    assert any(line.startswith("openhop_advert,") for line in lines)
    # A dry run ships nothing, so it must not move the packet resume cursor.
    assert not (tmp_path / "state-influxdb.json").exists()


def test_once_persists_packet_cursor(tmp_path, repeater, influx):
    _write_config(
        tmp_path,
        repeater_url=repeater.url,
        repeater_api_token="secret-token",
        influx_url=influx.url,
        influx_org="o",
        initial_backfill_hours=1,
    )
    assert main(["--data-dir", str(tmp_path), "--once"]) == 0
    state = json.loads((tmp_path / "state-influxdb.json").read_text())
    assert state["packets_last_timestamp"] > 0
    assert sum(line.startswith("openhop_packet,") for line in influx.lines) == 2


def _spawn(tmp_path):
    env = dict(
        os.environ, OPENHOP_PLUGIN_DATA=str(tmp_path), OPENHOP_PLUGIN_ID="rickelobe.influxdb"
    )
    return subprocess.Popen(
        [sys.executable, "-m", "openhop_influxdb_plugin.main"],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )


def test_service_runs_writes_and_stops_within_budget(tmp_path, repeater, influx):
    _write_config(
        tmp_path,
        repeater_url=repeater.url,
        repeater_api_token="secret-token",
        influx_url=influx.url,
        influx_org="o",
        flush_interval_seconds=0.5,
        initial_backfill_hours=0,
    )
    proc = _spawn(tmp_path)
    try:
        deadline = time.time() + 10
        while time.time() < deadline and not any(
            line.startswith("openhop_repeater_up,") for line in influx.lines
        ):
            time.sleep(0.1)
        runtime = json.loads((tmp_path / "runtime.json").read_text())
        assert runtime["repeater_tag"] == "hilltop-rpt"
        assert set(runtime["streams"]) == {"metrics", "snapshots", "history", "packets", "logs"}
    finally:
        started = time.time()
        proc.send_signal(signal.SIGTERM)
        output = proc.communicate(timeout=10)[0]
    assert proc.returncode == 0, output
    assert time.time() - started < 5, "must stop before the manager's SIGKILL"
    assert any(line.startswith("openhop_repeater_up,repeater=hilltop-rpt") for line in influx.lines)
    assert "secret-token" not in output and "itok" not in output


def test_unconfigured_influx_idles_instead_of_crashing(tmp_path):
    _write_config(tmp_path)
    proc = _spawn(tmp_path)
    time.sleep(1.5)
    assert proc.poll() is None
    runtime = json.loads((tmp_path / "runtime.json").read_text())
    assert "influx_url is not set" in runtime["message"]
    proc.send_signal(signal.SIGTERM)
    proc.communicate(timeout=5)
    assert proc.returncode == 0


def test_once_fails_when_the_cursors_cannot_be_saved(tmp_path, repeater, influx, monkeypatch):
    from openhop_influxdb_plugin.state import PersistentState

    _write_config(
        tmp_path,
        repeater_url=repeater.url,
        repeater_api_token="secret-token",
        influx_url=influx.url,
        influx_org="o",
        initial_backfill_hours=1,
    )
    monkeypatch.setattr(PersistentState, "save", lambda self: False)
    assert main(["--data-dir", str(tmp_path), "--once"]) == 1


def test_service_exits_non_zero_when_the_final_save_fails(tmp_path, repeater, influx, monkeypatch):
    import signal
    import threading

    from openhop_influxdb_plugin.state import PersistentState

    _write_config(
        tmp_path,
        repeater_url=repeater.url,
        repeater_api_token="secret-token",
        influx_url=influx.url,
        influx_org="o",
        initial_backfill_hours=0,
        stream_packets=False,
        stream_logs=False,
    )
    monkeypatch.setattr(PersistentState, "save", lambda self: False)
    handlers = signal.getsignal(signal.SIGTERM), signal.getsignal(signal.SIGINT)
    timer = threading.Timer(1.0, os.kill, (os.getpid(), signal.SIGTERM))
    timer.start()
    try:
        assert main(["--data-dir", str(tmp_path)]) == 1
    finally:
        timer.cancel()
        signal.signal(signal.SIGTERM, handlers[0])
        signal.signal(signal.SIGINT, handlers[1])


def test_unreadable_state_is_reported_in_the_runtime_status(tmp_path, repeater, influx):
    _write_config(
        tmp_path,
        repeater_url=repeater.url,
        repeater_api_token="secret-token",
        influx_url=influx.url,
        influx_org="o",
        initial_backfill_hours=0,
        stream_packets=False,
        stream_logs=False,
    )
    (tmp_path / "state-influxdb.json").write_text("{broken")
    import signal
    import threading

    handlers = signal.getsignal(signal.SIGTERM), signal.getsignal(signal.SIGINT)
    timer = threading.Timer(1.0, os.kill, (os.getpid(), signal.SIGTERM))
    timer.start()
    try:
        main(["--data-dir", str(tmp_path)])
    finally:
        timer.cancel()
        signal.signal(signal.SIGTERM, handlers[0])
        signal.signal(signal.SIGINT, handlers[1])
    runtime = json.loads((tmp_path / "runtime.json").read_text())
    assert "could not be read" in runtime["state_problem"]
    assert list(tmp_path.glob("state-influxdb.json.unreadable-*"))
