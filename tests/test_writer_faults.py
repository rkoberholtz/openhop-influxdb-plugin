"""Fault injection for the writer's durability guarantees (see InfluxWriter's docstring).

Every I/O point is failed in every phase, and after each run the same check is
made: every line up to ``durable()`` is in InfluxDB or in a spool file on disk.
A restart test then replays the spool from disk and checks that nothing up to the
saved cursor is missing.
"""

from __future__ import annotations

import dataclasses
import errno
import gzip
import os
import random
import stat
import subprocess
import sys
import threading
import time
from pathlib import Path

import pytest

from openhop_influxdb_plugin import fsutil
from openhop_influxdb_plugin.lineprotocol import Point
from openhop_influxdb_plugin.spool import Spool
from openhop_influxdb_plugin.state import PersistentState
from openhop_influxdb_plugin.writer import WORKER, InfluxWriter

CURSOR = "cursor"

# A restarted plugin process: same files on disk, nothing else shared. Prints the
# saved cursor and how many spool files are left after replaying.
_REPLAY = """
import sys
from pathlib import Path
from openhop_influxdb_plugin.config import parse_config
from openhop_influxdb_plugin.spool import Spool
from openhop_influxdb_plugin.state import PersistentState
from openhop_influxdb_plugin.writer import InfluxWriter

url, home = sys.argv[1], Path(sys.argv[2])
cfg = parse_config({"influx_url": url, "influx_org": "org", "influx_token": "itok"})
saved = PersistentState(home / "state.json").get("cursor") or 0
writer = InfluxWriter(cfg, Spool(home / "spool", 10 * 1024 * 1024))
for _ in range(200):  # replay runs in slices: cycle until the spool is empty
    writer._cycle()
    if not writer.spool.stats()[0]:
        break
print(saved, writer.spool.stats()[0])
"""


# -- helpers ---------------------------------------------------------------------------


def point(i: int) -> Point:
    return Point("m", {"v": float(i)}, {}, i)


def values(lines) -> set[int]:
    """Line values from "m v=5.0 5" lines."""
    return {int(line.rsplit(" ", 1)[1]) for line in lines if line.startswith("m ")}


def spooled(spool_dir: Path) -> set[int]:
    found: set[int] = set()
    if spool_dir.is_dir():
        for path in spool_dir.glob("*.lp.gz"):
            found |= values(gzip.decompress(path.read_bytes()).decode().splitlines())
    return found


def assert_safe(w: InfluxWriter, influx, spool_dir: Path, rejected: set[int] = frozenset()):
    """Guarantee 1: every line up to durable() is delivered, rejected or on disk."""
    delivered = values(influx.lines) if influx is not None else set()
    safe = delivered | spooled(spool_dir) | set(rejected)
    missing = [i for i in range(1, w.durable() + 1) if i not in safe]
    assert not missing, f"durable()={w.durable()} but {missing[:5]} are not safe"


def make_writer(make_config, url, tmp_path, *, spool_mb=10, **overrides) -> InfluxWriter:
    cfg = make_config(influx_url=url, request_timeout_seconds=1, **overrides)
    return InfluxWriter(cfg, Spool(tmp_path / "spool", spool_mb * 1024 * 1024))


class SpoolFault:
    """Fails one step of a spool write: the file write, the rename, the file fsync,
    the directory fsync (EIO, or EINVAL which means unsupported), or the cap."""

    KINDS = ("none", "disabled", "write", "rename", "fsync_file", "fsync_dir", "dir_unsupported")

    def __init__(self, monkeypatch, spool_dir: Path):
        self.monkeypatch = monkeypatch
        self.spool_dir = spool_dir.resolve()
        self.active = False

    def _in_spool(self, path) -> bool:
        return Path(path).resolve().parent == self.spool_dir

    def apply(self, kind: str) -> None:
        mp, real_open, real_replace, real_fsync = self.monkeypatch, open, os.replace, os.fsync

        def fail(code=errno.EIO):
            raise OSError(code, os.strerror(code))

        if kind == "write":

            def fake_open(path, *args, **kwargs):
                if self.active and self._in_spool(path):
                    fail(errno.ENOSPC)
                return real_open(path, *args, **kwargs)

            mp.setattr(fsutil, "open", fake_open, raising=False)
        elif kind == "rename":

            def fake_replace(src, dst):
                if self.active and self._in_spool(dst):
                    fail()
                return real_replace(src, dst)

            mp.setattr(fsutil.os, "replace", fake_replace)
        elif kind in ("fsync_file", "fsync_dir", "dir_unsupported"):
            want_dir = kind != "fsync_file"
            code = errno.EINVAL if kind == "dir_unsupported" else errno.EIO

            def fake_fsync(fd):
                if self.active and stat.S_ISDIR(os.fstat(fd).st_mode) == want_dir:
                    fail(code)
                return real_fsync(fd)

            mp.setattr(fsutil.os, "fsync", fake_fsync)
        self.active = True


def spool_is_safe(kind: str) -> bool:
    return kind in ("none", "dir_unsupported")


# -- every spool fault x every Influx outcome x every phase -------------------------------


@pytest.mark.parametrize("http", ["ok", "503", "refused", "400"])
@pytest.mark.parametrize("fault", SpoolFault.KINDS)
@pytest.mark.parametrize("phase", ["cycle", "close"])
def test_fault_matrix(make_config, influx, tmp_path, monkeypatch, http, fault, phase):
    url = "http://127.0.0.1:9" if http == "refused" else influx.url
    w = make_writer(
        make_config, url, tmp_path, batch_size=2, spool_mb=0 if fault == "disabled" else 10
    )
    SpoolFault(monkeypatch, tmp_path / "spool").apply(fault)
    if http in ("503", "400"):
        influx.responses = [int(http)] * 50
    w.submit(point(i) for i in range(1, 6))  # three batches: 2 + 2 + 1

    if phase == "cycle":
        w._cycle()
    else:
        w.close(timeout=2)

    rejected = set(range(1, 6)) if http == "400" else set()
    assert_safe(w, influx, tmp_path / "spool", rejected)
    if http in ("ok", "400"):
        assert w.durable() == 5  # delivered or rejected: the spool is never needed
    elif spool_is_safe(fault):
        assert w.durable() == 5 and spooled(tmp_path / "spool") == set(range(1, 6))
    else:
        assert w.durable() == 0  # nothing reached Influx or the disk
        assert not list((tmp_path / "spool").glob("*")) if (tmp_path / "spool").is_dir() else True


@pytest.mark.parametrize("fault", ["write", "rename", "fsync_file", "fsync_dir"])
def test_failed_spool_writes_leave_no_files(make_config, influx, tmp_path, monkeypatch, fault):
    w = make_writer(make_config, influx.url, tmp_path)
    SpoolFault(monkeypatch, tmp_path / "spool").apply(fault)
    influx.responses = [503]
    w.submit([point(1)])
    w._cycle()
    assert w.durable() == 0
    assert list((tmp_path / "spool").iterdir()) == []
    assert w.spool.stats() == (0, 0)


def test_batch_larger_than_spool_cap_is_not_spooled(make_config, influx, tmp_path):
    w = make_writer(make_config, influx.url, tmp_path, batch_size=5000)
    w.spool.max_bytes = 50  # smaller than one compressed batch
    influx.responses = [503]
    w.submit(point(i) for i in range(1, 200))
    w._cycle()
    assert w.durable() == 0 and w.spool.stats() == (0, 0)
    assert "raise spool_max_mb" in w.last_error


def test_batch_size_is_capped_to_what_the_spool_holds(make_config, tmp_path):
    cfg = make_config(batch_size=50000, spool_max_mb=1)
    assert InfluxWriter(cfg, Spool(tmp_path / "spool", 1024 * 1024)).batch_size == 1024
    assert InfluxWriter(cfg, Spool(tmp_path / "s0", 0)).batch_size == 50000  # no spool


def test_spool_names_follow_write_order_not_the_clock(tmp_path, monkeypatch):
    # Files from before 0.2.4 are named by write time; new ones continue after them.
    (tmp_path / "spool").mkdir()
    legacy = tmp_path / "spool" / "01796000000000000000-000001.lp.gz"
    legacy.write_bytes(gzip.compress(b"m v=1 1"))
    monkeypatch.setattr("time.time_ns", lambda: 1)  # the clock jumped far back
    spool = Spool(tmp_path / "spool", 1024 * 1024)
    spool.put(b"m v=2 2")
    spool.put(b"m v=3 3")
    restarted = Spool(tmp_path / "spool", 1024 * 1024)
    restarted.put(b"m v=4 4")
    replayed = []
    while (item := restarted.oldest()) is not None:
        replayed.append(values(item[1].decode().splitlines()).pop())
        restarted.remove(item[0])
    assert replayed == [1, 2, 3, 4]


def test_spool_cap_evicts_oldest_first(tmp_path):
    spool = Spool(tmp_path / "spool", 1024 * 1024)
    for i in range(1, 4):
        spool.put(f"m v={i} {i}".encode())
    spool.max_bytes = spool.stats()[1] // 3 * 3 + 5  # room for three
    spool.put(b"m v=4 4")
    spool.put(b"m v=5 5")
    assert spooled(tmp_path / "spool") == {3, 4, 5}


def test_spool_cap_never_evicts_the_batch_just_written(tmp_path):
    spool = Spool(tmp_path / "spool", 1024 * 1024)
    spool.put(b"m v=1 1")
    spool.max_bytes = spool.stats()[1] + 10  # room for the first only
    spool.put(b"m v=2 2")
    assert spooled(tmp_path / "spool") == {2}  # the older one went, not the new one


class Clock:
    def __init__(self):
        self.now = 1000.0

    def __call__(self):
        return self.now


def flaky_reads(monkeypatch, failing):
    real = Path.read_bytes
    reads: list[Path] = []

    def read(self):
        reads.append(self)
        if failing(self):
            raise OSError(errno.EIO, "EIO")
        return real(self)

    monkeypatch.setattr(Path, "read_bytes", read)
    return reads


def test_unreadable_spool_file_never_holds_up_the_rest(tmp_path, monkeypatch):
    clock = Clock()
    monkeypatch.setattr("openhop_influxdb_plugin.spool.time.monotonic", clock)
    spool = Spool(tmp_path / "spool", 1024 * 1024)
    for i in range(1, 6):
        spool.put(f"m v={i} {i}".encode())
    first = sorted((tmp_path / "spool").glob("*.lp.gz"))[0]
    reads = flaky_reads(monkeypatch, lambda path: path == first)
    served = []
    while (item := spool.oldest()) is not None:  # it is skipped, the rest served
        served.append(item[1])
        spool.remove(item[0])
    assert len(served) == 4  # everything behind it was replayed
    assert reads.count(first) == 1  # and the bad file was not re-read meanwhile
    assert first.exists()


def test_unreadable_spool_file_is_set_aside_then_retried_at_start(tmp_path, monkeypatch):
    clock = Clock()
    monkeypatch.setattr("openhop_influxdb_plugin.spool.time.monotonic", clock)
    spool = Spool(tmp_path / "spool", 1024 * 1024)
    spool.put(b"m v=1 1")  # the only file: it is set aside all the same
    only = next((tmp_path / "spool").glob("*.lp.gz"))
    flaky_reads(monkeypatch, lambda path: True)
    for _ in range(3):
        assert spool.oldest() is None
        clock.now += 31
    assert spool.stats() == (0, 0) and not only.exists()
    assert only.with_name(only.name + ".unreadable").exists()
    monkeypatch.undo()  # the disk recovered; the plugin restarts
    restarted = Spool(tmp_path / "spool", 1024 * 1024)
    assert restarted.oldest()[1] == b"m v=1 1"


def test_permanently_unreadable_spool_file_is_set_aside_at_once(tmp_path, monkeypatch):
    spool = Spool(tmp_path / "spool", 1024 * 1024)
    spool.put(b"m v=1 1")

    def denied(self):
        raise PermissionError(errno.EACCES, "EACCES")

    monkeypatch.setattr(Path, "read_bytes", denied)
    assert spool.oldest() is None
    assert spool.stats() == (0, 0)
    assert len(list((tmp_path / "spool").glob("*.unreadable"))) == 1


def test_directory_that_cannot_be_opened_is_not_a_write_failure(tmp_path, monkeypatch):
    real_open = os.open

    def no_dirs(path, flags, *a):
        if Path(path).is_dir():
            raise PermissionError(errno.EACCES, "EACCES")
        return real_open(path, flags, *a)

    monkeypatch.setattr(fsutil.os, "open", no_dirs)
    fsutil.atomic_write(tmp_path / "f", b"x")
    assert (tmp_path / "f").read_bytes() == b"x"


def test_state_save_failure_keeps_the_old_file(tmp_path, monkeypatch):
    state = PersistentState(tmp_path / "state.json")
    state.set(CURSOR, 1)
    assert state.save()
    state.set(CURSOR, 2)
    SpoolFault(monkeypatch, tmp_path).apply("fsync_file")
    assert state.save() is False  # logged, not raised
    assert '"cursor": 1' in (tmp_path / "state.json").read_text()


def test_unsupported_directory_sync_is_not_an_error(tmp_path, monkeypatch):
    SpoolFault(monkeypatch, tmp_path).apply("dir_unsupported")
    fsutil.atomic_write(tmp_path / "f", b"x")
    assert (tmp_path / "f").read_bytes() == b"x"


# -- held batches: no busy loop, and close() interrupts the wait ----------------------


@pytest.mark.parametrize("fault", ["disabled", "write"])
def test_held_batch_waits_even_with_a_full_queue(make_config, influx, tmp_path, monkeypatch, fault):
    w = make_writer(
        make_config, influx.url, tmp_path, batch_size=2, spool_mb=0 if fault == "disabled" else 10
    )
    SpoolFault(monkeypatch, tmp_path / "spool").apply(fault)
    influx.responses = [503] * 100
    cycles = 0
    real_cycle = w._cycle

    def counting_cycle():
        nonlocal cycles
        cycles += 1
        real_cycle()

    w._cycle = counting_cycle
    w.submit(point(i) for i in range(1, 11))  # five full batches waiting behind the first
    w.start()
    time.sleep(0.5)
    assert cycles <= 2, f"{cycles} writer cycles in 0.5 s"
    with w._cond:
        w._retry_held_at = time.monotonic() + 30  # a long wait that close() must cut short
    started = time.monotonic()
    w.close(timeout=10)  # joins for up to 5 s if the thread does not wake up
    assert not w._thread.is_alive()
    assert time.monotonic() - started < 2.5
    assert w.durable() == 0
    assert_safe(w, influx, tmp_path / "spool")


def test_held_batch_is_retried_after_the_delay(make_config, influx, tmp_path, monkeypatch):
    w = make_writer(make_config, influx.url, tmp_path, batch_size=2, flush_interval_seconds=0.5)
    SpoolFault(monkeypatch, tmp_path / "spool").apply("write")
    influx.responses = [503]  # one failure, then InfluxDB is back
    w.submit(point(i) for i in range(1, 6))
    w.start()
    deadline = time.monotonic() + 6
    while w.durable() < 5 and time.monotonic() < deadline:
        time.sleep(0.05)
    w.close(timeout=1)
    assert w.durable() == 5
    assert values(influx.lines) == set(range(1, 6))
    assert sorted(values(influx.lines)) == [int(v) for v in sorted(values(influx.lines))]


# -- shutdown while the writer thread is blocked in a write ---------------------------


class Interleave:
    """Runs a scenario where close() takes over a batch blocked in an HTTP write and
    the write then completes with ``late_status``, in the order given."""

    def __init__(self, make_config, influx, tmp_path, monkeypatch):
        self.influx = influx
        self.w = make_writer(make_config, influx.url, tmp_path, batch_size=1)
        # The blocked write must outlast close()'s join, or there is no takeover.
        self.w.config = dataclasses.replace(self.w.config, request_timeout_seconds=30)
        self.spool_dir = tmp_path / "spool"
        self.real_put = self.w.spool.put
        self.calls: list[str] = []
        monkeypatch.setattr(self.w.spool, "put", self.put)
        self.fail_close_copy = False
        self.fail_worker = False
        self.late_status = 204

    def put(self, body: bytes, timeout=None) -> None:
        who = "worker" if threading.current_thread() is self.w._thread else "close"
        self.calls.append(who)
        if who == "worker":
            if self.fail_worker:
                raise OSError(errno.EIO, "injected")
            return self.real_put(body)
        if self.calls.count("close") == 1:
            # close() is spooling its copy of the blocked batch: let the blocked
            # write finish now and wait until the writer thread is done with it.
            try:
                if self.fail_close_copy:
                    raise OSError(errno.EIO, "injected")
                return self.real_put(body)
            finally:
                self.influx.responses = [self.late_status]
                self.influx.release.set()
                self.w._thread.join(5)
        return self.real_put(body)

    def run(self) -> None:
        self.influx.hold = True
        self.w.submit([point(1)])
        self.w.start()
        assert self.influx.arrived.wait(5)
        self.w.submit(point(i) for i in range(2, 5))  # queued behind the blocked one
        started = time.monotonic()
        # The join (half the timeout) must expire while the write is blocked. These
        # tests are about ownership, not the deadline (tested on its own), so keep
        # everything: a slow runner's fsyncs must not decide what gets spooled.
        self.w.close(timeout=4, keep_everything=True)  # must not raise
        assert time.monotonic() - started < 8
        assert not self.w._thread.is_alive()


@pytest.mark.parametrize("late_status", [204, 503])
@pytest.mark.parametrize("fail_worker", [False, True])
def test_late_write_result_after_takeover(
    make_config, influx, tmp_path, monkeypatch, late_status, fail_worker
):
    s = Interleave(make_config, influx, tmp_path, monkeypatch)
    s.late_status, s.fail_worker = late_status, fail_worker
    s.run()
    # close() owned the batch from the takeover on; the thread's late result is
    # ignored and never spools a second copy or holds a stale id.
    assert "worker" not in s.calls
    assert s.w.durable() == s.w.ticket() == 4
    assert spooled(s.spool_dir) == {1, 2, 3, 4}
    assert_safe(s.w, influx, s.spool_dir)


@pytest.mark.parametrize("late_status", [204, 503])
def test_takeover_copy_fails(make_config, influx, tmp_path, monkeypatch, late_status):
    s = Interleave(make_config, influx, tmp_path, monkeypatch)
    s.late_status, s.fail_close_copy = late_status, True
    s.run()
    # The copy failed, so batch 1 stays unresolved even if the late write landed:
    # close() owned it, and the thread's result is not trusted after a takeover.
    assert s.w.durable() == 0
    assert spooled(s.spool_dir) == {2, 3, 4}  # the rest of the queue still went
    assert_safe(s.w, influx, s.spool_dir)


def test_unexpected_error_while_sending_falls_back_to_the_spool(
    make_config, influx, tmp_path, monkeypatch
):
    w = make_writer(make_config, influx.url, tmp_path, batch_size=1)
    w.submit(point(i) for i in range(1, 4))
    monkeypatch.setattr(w, "_deliver", lambda *a, **k: 1 / 0)
    w._cycle()  # must not raise or hold anything
    assert not w._held and w.durable() == 3
    assert spooled(tmp_path / "spool") == {1, 2, 3}
    assert w._backoff_until > time.monotonic()  # treated as a failed send


def test_claim_hands_out_each_batch_once(make_config, influx, tmp_path):
    w = make_writer(make_config, influx.url, tmp_path, batch_size=1)
    w.submit(point(i) for i in range(1, 4))
    claimed = [w._claim(WORKER) for _ in range(4)]
    assert [b.first for b in claimed[:3]] == [1, 2, 3] and claimed[3] is None


# -- randomized: real thread, random faults, random shutdown, then a restart ----------


@pytest.mark.parametrize("seed", range(25))
def test_random_faults_then_restart(make_config, influx, tmp_path, monkeypatch, seed):
    rng = random.Random(seed)
    spool_dir = tmp_path / "spool"
    w = make_writer(
        make_config,
        influx.url,
        tmp_path,
        batch_size=rng.choice([1, 3, 10]),
        flush_interval_seconds=0.5,
    )
    state = PersistentState(tmp_path / "state.json")
    state.durable = w.durable
    influx.responses = [rng.choice([204, 204, 503, 500, 429]) for _ in range(500)]
    # A spool backlog from "before", replayed in tiny slices so replay, outage and
    # new data interleave.
    from openhop_influxdb_plugin import writer as writer_mod

    monkeypatch.setattr(writer_mod, "DRAIN_SLICE_SECONDS", rng.choice([0.01, 1.0]))
    for j in range(rng.randint(0, 6)):
        w.spool.put(f"m v={10_000 + j} {10_000 + j}".encode())

    real_put = w.spool.put
    fail_rate = rng.choice([0.0, 0.3, 1.0])

    def flaky_put(body, timeout=None):
        if rng.random() < fail_rate:
            raise OSError(errno.EIO, "injected")
        return real_put(body)

    monkeypatch.setattr(w.spool, "put", flaky_put)
    errors: list[BaseException] = []
    monkeypatch.setattr(threading, "excepthook", lambda args: errors.append(args.exc_value))

    cycles = 0
    real_cycle = w._cycle

    def counting_cycle():
        nonlocal cycles
        cycles += 1
        real_cycle()

    w._cycle = counting_cycle
    run_started = time.monotonic()
    w.start()
    n = 0
    for _ in range(rng.randint(1, 8)):
        burst = rng.randint(1, 25)
        w.submit(point(i) for i in range(n + 1, n + burst + 1))
        n += burst
        state.set(CURSOR, n, after=w.ticket())
        time.sleep(rng.choice([0, 0.01, 0.1]))
        state.save()
    # Busy-loop tripwire: real work needs a handful of cycles per burst; a spin
    # runs tens of thousands per second.
    elapsed = time.monotonic() - run_started
    assert cycles < 50 + 100 * elapsed, f"{cycles} writer cycles in {elapsed:.2f} s"
    started = time.monotonic()
    w.close(timeout=rng.choice([0.3, 1.0]))
    assert time.monotonic() - started < 1.0 + 1 + 3  # timeout + one request + slack
    assert state.save()
    assert not errors
    assert_safe(w, influx, spool_dir)

    # Restart in a separate process: it reads the cursor and replays the spool
    # from disk, with InfluxDB healthy.
    influx.responses = []
    out = subprocess.run(
        [sys.executable, "-c", _REPLAY, influx.url, str(tmp_path)],
        capture_output=True,
        text=True,
        timeout=60,
        env={**os.environ, "PYTHONPATH": os.pathsep.join(sys.path)},
        check=True,
    )
    saved, left = (int(x) for x in out.stdout.split()[-2:])
    assert left == 0
    missing = set(range(1, saved + 1)) - values(influx.lines)
    assert not missing, f"cursor {saved} on disk but {sorted(missing)[:5]} never arrived"


def test_close_survives_an_unexpected_error(make_config, influx, tmp_path, monkeypatch):
    w = make_writer(make_config, influx.url, tmp_path, batch_size=1)
    w.submit(point(i) for i in range(1, 4))
    monkeypatch.setattr(w, "_deliver", lambda *a, **k: 1 / 0)
    monkeypatch.setattr(w.spool, "put", lambda *a, **k: 1 / 0)  # and the spool too
    w.close(timeout=2)  # must not raise
    assert w.durable() == 0  # nothing safe, so nothing counted safe


def test_split_on_413_respects_the_close_deadline(make_config, influx, tmp_path, monkeypatch):
    w = make_writer(make_config, influx.url, tmp_path, batch_size=4)
    w.config = dataclasses.replace(w.config, request_timeout_seconds=30)
    timeouts: list[float] = []

    class Response:
        def __init__(self, status):
            self.status_code, self.text, self.headers = status, "", {}

    def post(url, **kwargs):
        timeouts.append(kwargs["timeout"])
        return Response(413 if len(timeouts) == 1 else 204)

    monkeypatch.setattr(w._session, "post", post)
    w.submit(point(i) for i in range(1, 5))
    w.close(timeout=0.6)
    assert len(timeouts) == 3  # the batch, then its two halves
    assert all(t <= 0.6 for t in timeouts), timeouts  # never the 30 s request timeout


def test_held_batches_stay_in_sequence_order(make_config, influx, tmp_path):
    w = make_writer(make_config, influx.url, tmp_path, batch_size=1)
    w.submit(point(i) for i in range(1, 4))
    a, b, c = (w._claim(WORKER) for _ in range(3))
    for batch in (c, a, b):  # released out of order
        w._release(batch, WORKER, resolved=False, retry=True)
    assert [h.first for h in w._held] == [1, 2, 3]


def test_held_retry_is_not_delayed_by_the_flush_interval(
    make_config, influx, tmp_path, monkeypatch
):
    w = make_writer(make_config, influx.url, tmp_path, flush_interval_seconds=30)
    SpoolFault(monkeypatch, tmp_path / "spool").apply("write")
    influx.responses = [503]
    w.submit([point(1)])  # far below a batch: only the flush interval would send it
    w._cycle()  # held, retry due in 1 s
    w.start()
    deadline = time.monotonic() + 5
    while w.durable() < 1 and time.monotonic() < deadline:
        time.sleep(0.05)
    reached = w.durable()  # before close(), which would deliver it anyway
    w.close(timeout=1)
    assert reached == 1  # retried after ~1 s, not after 30


def test_413_split_stops_at_the_close_deadline(make_config, influx, tmp_path, monkeypatch):
    w = make_writer(make_config, influx.url, tmp_path, batch_size=64)
    calls = 0

    class Response:
        status_code, text, headers = 413, "", {}

    def post(url, **kwargs):
        nonlocal calls
        calls += 1
        time.sleep(0.05)
        return Response()

    monkeypatch.setattr(w._session, "post", post)
    w.submit(point(i) for i in range(1, 65))
    started = time.monotonic()
    w.close(timeout=0.5)
    assert time.monotonic() - started < 0.5 + 2.0  # plus one (possibly slow) spool write
    assert calls < 20  # stopped splitting at the deadline (a full split is 127 posts)
    assert spooled(tmp_path / "spool") == set(range(1, 65))  # and spooled the batch


def test_concurrent_state_saves_never_corrupt_the_file(tmp_path):
    import json

    state = PersistentState(tmp_path / "state.json")
    errors = []

    def saver(k):
        for i in range(50):
            state.set(f"k{k}", i)
            if not state.save():
                errors.append(i)

    threads = [threading.Thread(target=saver, args=(k,)) for k in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert not errors
    assert json.loads((tmp_path / "state.json").read_text()) == {f"k{k}": 49 for k in range(4)}


def test_unreadable_spool_file_does_not_stop_direct_delivery(
    make_config, influx, tmp_path, monkeypatch
):
    w = make_writer(make_config, influx.url, tmp_path)
    w.spool.put(b"m v=1 1")
    stuck = next((tmp_path / "spool").glob("*.lp.gz"))
    flaky_reads(monkeypatch, lambda path: path == stuck)
    SpoolFault(monkeypatch, tmp_path / "spool").apply("write")  # and spooling fails
    w.submit([point(2)])
    w._cycle()  # InfluxDB is up: new data goes straight there
    assert values(influx.lines) == {2}
    assert w.durable() == w.ticket() == 1


def test_close_does_not_wait_behind_a_stuck_spool_write(make_config, influx, tmp_path):
    w = make_writer(make_config, "http://127.0.0.1:9", tmp_path)
    w.submit([point(1)])
    w.spool._lock.acquire()  # a write stuck in fsync on a hung disk
    try:
        started = time.monotonic()
        w.close(timeout=0.5)
        assert time.monotonic() - started < 1.5
        assert w.durable() == 0  # not spooled, so not safe
    finally:
        w.spool._lock.release()


def test_one_failed_read_per_call_on_a_failing_disk(tmp_path, monkeypatch):
    spool = Spool(tmp_path / "spool", 1024 * 1024)
    for i in range(1, 6):
        spool.put(f"m v={i} {i}".encode())
    reads = flaky_reads(monkeypatch, lambda path: True)
    assert spool.oldest() is None
    assert len(reads) == 2  # one failure is skipped past; the second ends the call


def test_outage_tries_influx_once_per_cycle(make_config, influx, tmp_path, monkeypatch):
    import requests

    w = make_writer(make_config, influx.url, tmp_path, batch_size=1)
    posts = 0

    def refused(url, **kwargs):
        nonlocal posts
        posts += 1
        raise requests.ConnectionError("refused")

    monkeypatch.setattr(w._session, "post", refused)
    w._backoff = 60  # the next backoff outlasts the cycle, even with slow spool writes
    w.submit(point(i) for i in range(1, 6))
    w._cycle()
    assert posts == 1  # the other four went straight to the spool
    assert spooled(tmp_path / "spool") == set(range(1, 6)) and w.durable() == 5


def test_new_spool_names_never_reuse_one_on_disk(tmp_path, monkeypatch):
    d = tmp_path / "spool"
    d.mkdir()
    aside = d / f"{7:020d}.lp.gz.unreadable"
    aside.write_bytes(gzip.compress(b"m v=7 7"))
    real_rename = Path.rename

    def no_rename(self, target):  # the rename back fails this time
        raise OSError(errno.EIO, "EIO")

    monkeypatch.setattr(Path, "rename", no_rename)
    spool = Spool(d, 1024 * 1024)
    monkeypatch.setattr(Path, "rename", real_rename)
    for i in range(1, 10):
        spool.put(f"m v={i} {i}".encode())
    assert aside.exists() and not (d / f"{7:020d}.lp.gz").exists()  # 7 was skipped
    restarted = Spool(d, 1024 * 1024)  # now the rename back works
    assert spooled(d) == set(range(1, 10)) | {7} and restarted.stats()[0] == 10


def test_set_aside_back_at_start_never_overwrites(tmp_path):
    d = tmp_path / "spool"
    d.mkdir()
    (d / f"{3:020d}.lp.gz").write_bytes(gzip.compress(b"m v=1 1"))
    (d / f"{3:020d}.lp.gz.unreadable").write_bytes(gzip.compress(b"m v=2 2"))
    Spool(d, 1024 * 1024)
    assert spooled(d) == {1, 2}  # both kept, the set-aside one under a new name


def test_set_aside_is_not_counted_as_lost(tmp_path, monkeypatch):
    spool = Spool(tmp_path / "spool", 1024 * 1024)
    spool.put(b"m v=1 1")

    def denied(self):
        raise PermissionError(errno.EACCES, "EACCES")

    monkeypatch.setattr(Path, "read_bytes", denied)
    spool.oldest()
    assert (spool.set_aside_batches, spool.dropped_batches) == (1, 0)


def test_close_stops_spooling_at_its_deadline(make_config, tmp_path, monkeypatch):
    w = make_writer(make_config, "http://127.0.0.1:9", tmp_path, batch_size=1)
    w._backoff_until = time.monotonic() + 60  # InfluxDB is down: everything spools
    real_put = w.spool.put

    def slow_put(body, timeout=None):  # a slow SD card
        time.sleep(0.2)
        return real_put(body, timeout=timeout)

    monkeypatch.setattr(w.spool, "put", slow_put)
    w.submit(point(i) for i in range(1, 21))
    started = time.monotonic()
    w.close(timeout=0.5)
    assert time.monotonic() - started < 0.5 + 0.2 + 0.3  # plus one spool write
    assert 0 < w.durable() < 20  # the rest was left for the next start
    assert_safe(w, None, tmp_path / "spool")


def test_set_aside_never_replaces_another_set_aside_file(tmp_path, monkeypatch):
    d = tmp_path / "spool"
    spool = Spool(d, 1024 * 1024)
    spool.put(b"m v=1 1")
    name = next(d.glob("*.lp.gz")).name
    (d / (name + ".unreadable")).write_bytes(gzip.compress(b"m v=2 2"))  # left by a start

    def denied(self):
        raise PermissionError(errno.EACCES, "EACCES")

    monkeypatch.setattr(Path, "read_bytes", denied)
    spool.oldest()
    monkeypatch.undo()
    assert len(list(d.glob("*.unreadable"))) == 2
    assert spooled_all(d) == {1, 2}


def spooled_all(d: Path) -> set[int]:
    found: set[int] = set()
    for path in d.iterdir():
        found |= values(gzip.decompress(path.read_bytes()).decode().splitlines())
    return found


def test_stats_do_not_wait_for_a_stuck_spool_write(tmp_path):
    spool = Spool(tmp_path / "spool", 1024 * 1024)
    spool.put(b"m v=1 1")
    spool._lock.acquire()
    try:
        assert spool.stats()[0] == 1  # returns at once
    finally:
        spool._lock.release()


def test_undeletable_spool_file_does_not_stop_the_cycle(make_config, influx, tmp_path, monkeypatch):
    w = make_writer(make_config, influx.url, tmp_path)
    w.spool.put(b"m v=1 1")
    w.spool.put(b"m v=2 2")

    def read_only(self, missing_ok=False):
        raise OSError(errno.EROFS, "EROFS")

    monkeypatch.setattr(Path, "unlink", read_only)
    w.submit([point(3)])
    w._cycle()
    assert values(influx.lines) == {1, 2, 3}  # the whole spool, then the queue
    assert w.spool.stats()[0] == 0


def test_cap_never_evicts_the_file_being_replayed(tmp_path):
    spool = Spool(tmp_path / "spool", 1024 * 1024)
    spool.put(b"m v=1 1")
    spool.put(b"m v=2 2")
    spool.max_bytes = spool.stats()[1] + 5  # full
    path, _body = spool.oldest()  # 1 is being sent...
    spool.put(b"m v=3 3")  # ...when a new batch forces an eviction
    assert path.exists() and spooled(tmp_path / "spool") == {1, 3}
    spool.remove(path)


@pytest.mark.parametrize("code", [errno.ENOSYS, errno.ENOTTY, errno.EROFS, errno.EINVAL])
def test_directory_sync_unsupported_codes_are_not_failures(tmp_path, monkeypatch, code):
    real = os.fsync

    def fsync(fd):
        if stat.S_ISDIR(os.fstat(fd).st_mode):
            raise OSError(code, os.strerror(code))
        return real(fd)

    monkeypatch.setattr(fsutil.os, "fsync", fsync)
    fsutil.atomic_write(tmp_path / "f", b"x")


@pytest.mark.parametrize("code", [errno.EIO, errno.ENOSPC, errno.EDQUOT])
def test_directory_sync_io_failures_are_raised(tmp_path, monkeypatch, code):
    real = os.fsync

    def fsync(fd):
        if stat.S_ISDIR(os.fstat(fd).st_mode):
            raise OSError(code, os.strerror(code))
        return real(fd)

    monkeypatch.setattr(fsutil.os, "fsync", fsync)
    with pytest.raises(OSError):
        fsutil.atomic_write(tmp_path / "f", b"x")


def test_failing_disk_checks_never_raise_out_of_the_spool(tmp_path, monkeypatch):
    d = tmp_path / "spool"
    spool = Spool(d, 1024 * 1024)
    spool.put(b"m v=1 1")
    (d / f"{50:020d}.lp.gz.unreadable").write_bytes(b"x")
    (d / f"{60:020d}.lp.gz.tmp").write_bytes(b"x")

    def eio(*a, **k):
        raise OSError(errno.EIO, "EIO")

    monkeypatch.setattr(Path, "exists", eio)  # Python 3.10/3.11 raise from exists()
    monkeypatch.setattr(
        Path, "read_bytes", lambda self: (_ for _ in ()).throw(PermissionError(errno.EACCES, "x"))
    )
    assert spool.oldest() is None  # set aside without raising
    monkeypatch.setattr(Path, "unlink", eio)
    Spool(d, 1024 * 1024)  # and a start on the failing disk does not raise either


def test_failed_replay_can_be_evicted_again(tmp_path):
    spool = Spool(tmp_path / "spool", 1024 * 1024)
    spool.put(b"m v=1 1")
    spool.put(b"m v=2 2")
    path, _ = spool.oldest()
    spool.replay_failed(path)  # InfluxDB went down mid-replay
    spool.max_bytes = spool.stats()[1] + 5
    spool.put(b"m v=3 3")
    assert spooled(tmp_path / "spool") == {2, 3}  # oldest first, as documented


def test_backlog_drain_lets_new_data_through(make_config, influx, tmp_path, monkeypatch):
    from openhop_influxdb_plugin import writer as writer_mod

    monkeypatch.setattr(writer_mod, "DRAIN_SLICE_SECONDS", 0.05)
    w = make_writer(make_config, influx.url, tmp_path)
    for i in range(100, 140):
        w.spool.put(f"m v={i} {i}".encode())
    real = w._deliver

    def slow(*a, **k):
        time.sleep(0.01)
        return real(*a, **k)

    monkeypatch.setattr(w, "_deliver", slow)
    w.submit([point(1)])
    w._cycle()
    assert 1 in values(influx.lines)  # sent in the same cycle...
    assert w.spool.stats()[0] > 0 and w._backlog  # ...before the backlog finished


def test_keep_everything_spools_past_the_deadline(make_config, tmp_path, monkeypatch):
    w = make_writer(make_config, "http://127.0.0.1:9", tmp_path, batch_size=1)
    w._backoff_until = time.monotonic() + 60
    real_put = w.spool.put

    def slow_put(body, timeout=None):
        time.sleep(0.05)
        return real_put(body, timeout=timeout)

    monkeypatch.setattr(w.spool, "put", slow_put)
    w.submit(point(i) for i in range(1, 21))
    w.close(timeout=0.2, keep_everything=True)
    assert w.durable() == w.ticket() == 20
    assert spooled(tmp_path / "spool") == set(range(1, 21))


def test_writer_marks_a_failed_replay(make_config, influx, tmp_path):
    w = make_writer(make_config, influx.url, tmp_path)
    w.spool.put(b"m v=1 1")
    w.spool.put(b"m v=2 2")
    influx.responses = [503]
    w._cycle()  # replay of 1 fails: InfluxDB is down
    w.spool.max_bytes = w.spool.stats()[1] + 5
    w.spool.put(b"m v=3 3")
    assert spooled(tmp_path / "spool") == {2, 3}  # 1 (the oldest) went, as documented


@pytest.mark.parametrize(
    "case", ["working_spool", "unwritable_spool", "replay_fails", "queue_fills"]
)
def test_backlog_does_not_spin_during_an_http_backoff(
    make_config, influx, tmp_path, monkeypatch, case
):
    """The reviewer's sequence (working_spool): a replay slice ends with backlog
    left, then a fresh batch gets 503 and is spooled. Around it: the spool cannot
    take the fresh batch (it is held), the replay itself is what fails, and more
    data arrives during the backoff. In every case the writer must wait, not spin,
    then deliver everything once InfluxDB is back."""
    from openhop_influxdb_plugin import writer as writer_mod

    monkeypatch.setattr(writer_mod, "DRAIN_SLICE_SECONDS", 0.05)
    # A failed replay leaves no backlog flag, so the spool is picked up again at
    # the next regular flush: keep that short there. Elsewhere 30 s, so only the
    # backlog/held paths can explain prompt delivery after the backoff.
    flush = 2 if case == "replay_fails" else 30
    w = make_writer(make_config, influx.url, tmp_path, batch_size=2, flush_interval_seconds=flush)
    backlog = {100, 101, 102}
    for i in sorted(backlog):
        w.spool.put(f"m v={i} {i}".encode())
    real_post = w._session.post
    posts = 0

    def post(url, **kwargs):
        nonlocal posts
        posts += 1
        if posts == 1:
            time.sleep(0.1)  # the first replay outlasts the slice: backlog left
        return real_post(url, **kwargs)

    monkeypatch.setattr(w._session, "post", post)
    # replay_fails: the first replay gets 503. Otherwise it works and the fresh
    # batch gets 503.
    influx.responses = [503] if case == "replay_fails" else [204, 503]
    fault = SpoolFault(monkeypatch, tmp_path / "spool")
    cycles = 0
    real_cycle = w._cycle

    def counting_cycle():
        nonlocal cycles
        cycles += 1
        real_cycle()

    w._cycle = counting_cycle
    fresh = {1, 2}
    w.submit(point(i) for i in sorted(fresh))
    if case == "unwritable_spool":
        fault.apply("write")  # the fresh batch cannot be spooled: it is held
    real_cycle()
    assert w._backoff_until > time.monotonic()  # InfluxDB is in backoff now
    if case == "unwritable_spool":
        assert w._held
    w.start()
    if case == "queue_fills":
        more = set(range(10, 20))  # five full batches arrive during the backoff
        w.submit(point(i) for i in sorted(more))
        fresh |= more
        time.sleep(0.1)  # let the writer spool them
    before = cycles
    time.sleep(0.3)
    assert cycles - before <= 2, f"{cycles - before} cycles in 0.3 s during the backoff"
    if case == "unwritable_spool":
        fault.active = False  # the disk recovers
    # Once the backoff ends, everything goes through without waiting for the
    # 30 s flush.
    deadline = time.monotonic() + 8
    while (w.spool.stats()[0] or w.durable() < w.ticket()) and time.monotonic() < deadline:
        time.sleep(0.05)
    started = time.monotonic()
    w.close(timeout=1)
    assert time.monotonic() - started < 1.5
    assert backlog | fresh <= values(influx.lines)
    assert w.spool.stats()[0] == 0 and w.durable() == w.ticket()


def test_spool_error_is_logged_once_while_it_alternates_with_influx_errors(
    make_config, influx, tmp_path, caplog
):
    w = InfluxWriter(make_config(influx_url=influx.url), Spool(tmp_path / "s", 0, "test reason"))
    influx.responses = [503] * 20
    w.submit([point(1)])
    for _ in range(5):  # retries: InfluxDB error, then spool error, each time
        w._backoff_until = 0
        w._cycle()
    spool_errors = [r for r in caplog.records if "Could not write to the spool" in r.getMessage()]
    assert len(spool_errors) == 1 and "test reason" in spool_errors[0].getMessage()
