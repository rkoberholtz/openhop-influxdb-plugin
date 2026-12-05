from pathlib import Path

import pytest

from openhop_influxdb_plugin.spool import Spool


def _drain(spool):
    bodies = []
    while (item := spool.oldest()) is not None:
        path, body = item
        bodies.append(body)
        spool.remove(path)
    return bodies


def test_drains_oldest_first(tmp_path):
    spool = Spool(tmp_path, max_bytes=1024 * 1024)
    for i in range(5):
        spool.put(f"m v={i}".encode())
    assert _drain(spool) == [f"m v={i}".encode() for i in range(5)]
    assert spool.stats() == (0, 0)
    assert list(tmp_path.glob("*.lp.gz")) == []


def test_reloads_backlog_left_by_previous_run(tmp_path):
    first = Spool(tmp_path, max_bytes=1024 * 1024)
    for i in range(3):
        first.put(f"m v={i}".encode())
    files, size = first.stats()

    second = Spool(tmp_path, max_bytes=1024 * 1024)
    assert second.stats() == (files, size)
    second.put(b"m v=3")
    assert _drain(second) == [f"m v={i}".encode() for i in range(4)]


def test_stats_track_puts_and_removes(tmp_path):
    spool = Spool(tmp_path, max_bytes=1024 * 1024)
    for i in range(4):
        spool.put(f"m v={i}".encode())
    on_disk = sum(p.stat().st_size for p in tmp_path.glob("*.lp.gz"))
    assert spool.stats() == (4, on_disk)
    path, _ = spool.oldest()
    spool.remove(path)
    on_disk = sum(p.stat().st_size for p in tmp_path.glob("*.lp.gz"))
    assert spool.stats() == (3, on_disk)


def test_skips_unreadable_and_vanished_files(tmp_path):
    spool = Spool(tmp_path, max_bytes=1024 * 1024)
    for i in range(3):
        spool.put(f"m v={i}".encode())
    names = sorted(p.name for p in tmp_path.glob("*.lp.gz"))
    (tmp_path / names[0]).write_bytes(b"not gzip")
    (tmp_path / names[1]).unlink()
    path, body = spool.oldest()
    assert body == b"m v=2"
    assert spool.stats()[0] == 1
    assert not (tmp_path / names[0]).exists()


def test_large_backlog_is_not_rescanned(tmp_path, monkeypatch):
    spool = Spool(tmp_path, max_bytes=100 * 1024 * 1024)
    for i in range(500):
        spool.put(f"m v={i}".encode())

    def no_scan(*args, **kwargs):
        raise AssertionError("spool directory rescanned")

    monkeypatch.setattr(Path, "glob", no_scan)
    monkeypatch.setattr(Path, "iterdir", no_scan)
    spool.put(b"m v=500")
    assert spool.stats()[0] == 501
    assert len(_drain(spool)) == 501


def test_failed_put_raises_and_leaves_no_temp_file(tmp_path, monkeypatch):
    spool = Spool(tmp_path / "spool", 1024 * 1024)

    def fail(*_args):
        raise OSError("disk full")

    monkeypatch.setattr("openhop_influxdb_plugin.fsutil.os.replace", fail)
    with pytest.raises(OSError):
        spool.put(b"m v=1 1")
    assert list((tmp_path / "spool").iterdir()) == []
    assert spool.stats() == (0, 0)


def test_put_and_state_save_reach_the_disk(tmp_path, monkeypatch):
    import openhop_influxdb_plugin.fsutil as fsutil
    from openhop_influxdb_plugin.state import PersistentState

    synced = []
    real = fsutil.os.fsync
    monkeypatch.setattr(fsutil.os, "fsync", lambda fd: synced.append(fd) or real(fd))
    Spool(tmp_path / "spool", 1024 * 1024).put(b"m v=1 1")
    assert len(synced) == 2  # the file, then its directory
    PersistentState(tmp_path / "state.json").save()
    assert len(synced) == 4


def test_stale_temp_files_are_removed_at_start(tmp_path):
    (tmp_path / "spool").mkdir()
    (tmp_path / "spool" / "00000000000000000001-000001.lp.gz.tmp").write_bytes(b"x")
    spool = Spool(tmp_path / "spool", 1024 * 1024)
    assert list((tmp_path / "spool").iterdir()) == [] and spool.stats() == (0, 0)
