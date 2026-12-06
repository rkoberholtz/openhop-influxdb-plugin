import io
import time

from openhop_influxdb_plugin.lineprotocol import Point
from openhop_influxdb_plugin.spool import Spool
from openhop_influxdb_plugin.writer import InfluxWriter, Outcome

from .conftest import unwritable_spool


def _writer(make_config, influx, tmp_path, **overrides):
    cfg = make_config(influx_url=influx.url, **overrides)
    return InfluxWriter(cfg, Spool(tmp_path / "spool", 10 * 1024 * 1024))


def test_v2_write_endpoint_auth_and_gzip(make_config, influx, tmp_path):
    w = _writer(make_config, influx, tmp_path, influx_bucket="b1")
    w.default_tags = {"repeater": "r1"}
    w.submit([Point("m", {"v": 1}, {}, 5)])
    w.close()
    path, query, headers, body = influx.writes[0]
    assert path == "/api/v2/write"
    assert query == {"bucket": "b1", "org": "org", "precision": "ns"}
    assert headers["Authorization"] == "Token itok"
    assert body == "m,repeater=r1 v=1.0 5"
    assert w.lines_written == 1


def test_v1_endpoint_basic_auth(make_config, influx, tmp_path):
    w = _writer(
        make_config,
        influx,
        tmp_path,
        influx_version="v1",
        influx_database="db",
        influx_retention_policy="rp",
        influx_username="u",
        influx_password="p",
    )
    w.submit([Point("m", {"v": 1}, {}, 5)])
    w.close()
    path, query, headers, _ = influx.writes[0]
    assert path == "/write"
    assert query == {"db": "db", "rp": "rp", "precision": "ns"}
    assert headers["Authorization"].startswith("Basic ")


def test_server_error_spools_then_replays(make_config, influx, tmp_path):
    w = _writer(make_config, influx, tmp_path)
    influx.responses = [503]
    w.submit([Point("m", {"v": 1}, {}, 1)])
    w._cycle()
    assert influx.writes == []
    assert w.spool.stats()[0] == 1
    assert w.last_error and "503" in w.last_error

    # New data while in backoff goes behind the spooled batch. Pin the backoff so a
    # slow runner cannot let it expire between the two cycles.
    w._backoff_until = time.monotonic() + 60
    w.submit([Point("m", {"v": 2}, {}, 2)])
    w._cycle()
    assert w.spool.stats()[0] == 2

    w._backoff_until = 0
    w._cycle()
    assert w.spool.stats()[0] == 0
    assert influx.lines == ["m v=1.0 1", "m v=2.0 2"]


def test_bad_request_is_dropped_not_retried(make_config, influx, tmp_path):
    w = _writer(make_config, influx, tmp_path)
    influx.responses = [400]
    assert w._deliver(b"bad line", 1) is Outcome.DROP
    assert w.lines_rejected == 1 and w.spool.stats()[0] == 0


def test_payload_too_large_is_split(make_config, influx, tmp_path):
    w = _writer(make_config, influx, tmp_path)
    influx.responses = [413]
    assert w._deliver(b"m v=1 1\nm v=2 2\nm v=3 3", 3) is Outcome.OK
    assert influx.lines == ["m v=1 1", "m v=2 2", "m v=3 3"]


def test_unreachable_influx_spools_on_close(make_config, tmp_path):
    cfg = make_config(influx_url="http://127.0.0.1:9", request_timeout_seconds=1)
    w = InfluxWriter(cfg, Spool(tmp_path / "spool", 1024 * 1024))
    w.submit([Point("m", {"v": 1}, {}, 1)])
    w.close(timeout=2)
    assert w.spool.stats()[0] == 1


def test_queue_is_bounded(make_config, tmp_path):
    cfg = make_config(batch_size=1)
    w = InfluxWriter(cfg, Spool(tmp_path / "spool", 0))
    w.submit(Point("m", {"v": i}, {}, i) for i in range(w.max_queue + 5))
    assert w.queued() == w.max_queue
    assert w.lines_dropped_queue == 5


def test_spool_cap_discards_oldest(tmp_path):
    spool = Spool(tmp_path, max_bytes=200)
    for i in range(20):
        spool.put(f"m v={i} {i}".encode() * 10)
    files, size = spool.stats()
    assert size <= 200 and spool.dropped_batches > 0
    path, body = spool.oldest()
    assert body.startswith(b"m v=")


def test_dry_run_prints(make_config, tmp_path):
    out = io.StringIO()
    w = InfluxWriter(make_config(), Spool(tmp_path, 0), dry_run=True, out=out)
    w.submit([Point("m", {"v": 1}, {}, 1)])
    w.start()
    time.sleep(0.05)
    w.close()
    assert out.getvalue() == "m v=1.0 1\n"


def _v1_writer(make_config, influx, tmp_path, **overrides):
    return _writer(
        make_config,
        influx,
        tmp_path,
        influx_version="v1",
        influx_database="openhop",
        influx_username="u",
        influx_password="p",
        **overrides,
    )


def test_v1_creates_missing_database_then_writes(make_config, influx, tmp_path):
    influx.v1_databases = set()
    w = _v1_writer(make_config, influx, tmp_path)
    assert w._deliver(b"m v=1 1", 1) is Outcome.OK
    assert influx.queries == ['CREATE DATABASE "openhop"']
    assert influx.lines == ["m v=1 1"]


def test_v1_create_database_without_admin_retries_once_with_hint(make_config, influx, tmp_path):
    influx.v1_databases = set()
    influx.v1_admin = False
    w = _v1_writer(make_config, influx, tmp_path)
    assert w._deliver(b"m v=1 1", 1) is Outcome.RETRY
    assert "automatic creation failed" in w.last_error
    assert w._deliver(b"m v=1 1", 1) is Outcome.RETRY
    assert len(influx.queries) == 1  # not re-attempted on every batch


def test_v1_create_database_can_be_disabled(make_config, influx, tmp_path):
    influx.v1_databases = set()
    w = _v1_writer(make_config, influx, tmp_path, influx_create_database=False)
    assert w._deliver(b"m v=1 1", 1) is Outcome.RETRY
    assert influx.queries == []
    assert '"influx_create_database": true' in w.last_error


def test_v1_token_auth_header(make_config, influx, tmp_path):
    w = _writer(make_config, influx, tmp_path, influx_version="v1", influx_token="user:pass")
    assert w._deliver(b"m v=1 1", 1) is Outcome.OK
    assert influx.writes[0][2]["Authorization"] == "Token user:pass"


def test_dry_run_leaves_existing_spool_alone(make_config, tmp_path):
    spool = Spool(tmp_path / "spool", 1024 * 1024)
    spool.put(b"spooled v=1 1")
    out = io.StringIO()
    w = InfluxWriter(make_config(), spool, dry_run=True, out=out)
    w.submit([Point("m", {"v": 1}, {}, 1)])
    w._cycle()
    w.submit([Point("m", {"v": 2}, {}, 2)])
    w.close()
    assert out.getvalue() == "m v=1.0 1\nm v=2.0 2\n"
    # The real service still has the spooled batch to deliver, and nothing was added.
    reopened = Spool(tmp_path / "spool", 1024 * 1024)
    assert reopened.stats()[0] == 1
    assert reopened.oldest()[1] == b"spooled v=1 1"


def test_durable_waits_for_delivery_or_spool(make_config, influx, tmp_path):
    w = _writer(make_config, influx, tmp_path)
    w.submit([Point("m", {"v": i}, {}, i) for i in range(3)])
    assert (w.ticket(), w.durable()) == (3, 0)
    w._claim("worker")  # in flight: taken off the queue but not yet safe
    assert w.durable() == 0

    w = _writer(make_config, influx, tmp_path)
    influx.responses = [503]
    w.submit([Point("m", {"v": 1}, {}, 1)])
    w._cycle()
    assert w.spool.stats()[0] == 1 and w.durable() == w.ticket() == 1


def test_close_spools_batch_stuck_in_flight(make_config, influx, tmp_path):
    w = _writer(make_config, influx, tmp_path, batch_size=1)  # write at once
    influx.hold = True
    w.submit([Point("m", {"v": 1}, {}, 1)])
    w.start()
    assert influx.arrived.wait(5)
    w.close(timeout=0.4)  # the write is still blocked inside InfluxDB
    assert w.spool.stats()[0] == 1
    assert w.durable() == w.ticket() == 1

    # The next process replays the spooled copy.
    influx.hold = False
    influx.release.set()
    w2 = _writer(make_config, influx, tmp_path)
    w2._cycle()
    assert w2.spool.stats()[0] == 0
    assert "m v=1.0 1" in influx.lines


def test_failed_spool_write_keeps_batch_for_retry(make_config, influx, tmp_path):
    w = _writer(make_config, influx, tmp_path)
    influx.responses = [503]
    w.submit([Point("m", {"v": 1}, {}, 1)])
    with unwritable_spool(tmp_path / "spool"):
        w._cycle()  # not delivered and not spooled
        assert w.durable() == 0 and w.ticket() == 1
        w.submit([Point("m", {"v": 2}, {}, 2)])
        w._cycle()  # still in backoff, spool still failing: nothing new is taken
        assert w.durable() == 0 and w.queued() == 1

    w._cycle()  # spool works again: the held batch goes first, then the queue
    assert w.spool.stats()[0] == 2 and w.durable() == w.ticket() == 2
    w._backoff_until = 0
    w._cycle()
    assert influx.lines == ["m v=1.0 1", "m v=2.0 2"]


def test_queue_overflow_never_counts_as_safe(make_config, influx, tmp_path):
    w = _writer(make_config, influx, tmp_path, batch_size=5000)
    w.submit(Point("m", {"v": i}, {}, i) for i in range(w.max_queue + 5))
    assert w.lines_dropped_queue == 5
    w._cycle()  # everything still queued is delivered...
    assert w.queued() == 0 and len(influx.lines) == w.max_queue
    # ...but the 5 dropped lines were never delivered, so nothing after them is safe.
    assert w.durable() == 0
    w.submit([Point("m", {"v": 1}, {}, 1)])
    w._cycle()
    assert w.durable() == 0


def test_disabled_spool_keeps_undelivered_batch(make_config, influx, tmp_path):
    cfg = make_config(influx_url=influx.url)
    w = InfluxWriter(cfg, Spool(tmp_path / "spool", 0))
    influx.responses = [503]
    w.submit([Point("m", {"v": 1}, {}, 1)])
    w._cycle()  # Influx down and nowhere to spool: the batch waits in memory
    assert w.durable() == 0 and w.ticket() == 1
    w.close(timeout=0.5)  # still in backoff at shutdown: stays unresolved
    assert w.durable() == 0

    w = InfluxWriter(cfg, Spool(tmp_path / "spool", 0))
    influx.responses = [503]
    w.submit([Point("m", {"v": 1}, {}, 1)])
    w._cycle()
    w._backoff_until = 0
    w._cycle()  # Influx is back: the held batch is delivered
    assert w.durable() == w.ticket() == 1
    assert influx.lines == ["m v=1.0 1"]
