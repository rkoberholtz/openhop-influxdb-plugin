from pathlib import Path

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
