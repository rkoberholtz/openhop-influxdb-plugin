# Changelog

Every release has a section here. The release workflow refuses to publish a tag
without one and uses the section as the GitHub release notes. Editing an entry
on `main` updates the notes of the matching GitHub release as well.

Add entries under `## [Unreleased]` as you work. When you bump the version,
rename that heading to `## [X.Y.Z] - YYYY-MM-DD` and start a new empty
`## [Unreleased]` above it.

## [Unreleased]

## [0.2.5] - 2026-12-06

### Fixed
- When a spool replay slice ended with files left and a new batch then hit an
  InfluxDB error, the writer thread spun at full CPU until the backoff ended
  (replay does not run during a backoff, so the pending backlog never cleared).
  A pending backlog now only skips the wait once replay is allowed again; until
  then the thread sleeps until the backoff ends or the next flush, whichever is
  first.

### Tests
- `test_backlog_does_not_spin_during_an_http_backoff` covers the reported
  sequence and the states around it (spool unwritable, replay failing, queue
  filling during the backoff) with a writer-cycle count.
- The randomized fault tests start with a spool backlog, count writer cycles as
  a general busy-loop tripwire, and restart in a separate process.

## [0.2.4] - 2026-12-05

### Fixed
- A batch held for retry (InfluxDB down and the spool disabled or unwritable) was
  retried in a tight loop whenever more data was queued behind it. It now waits
  1 s, doubling up to 60 s, even with a full queue; shutdown interrupts the wait.
- Shutdown could fail with `KeyError` when a write that was blocked at shutdown
  finished after shutdown had already spooled a copy, skipping the rest of the
  queue and the final state save. Each batch now has exactly one owner at a time,
  and a result from a former owner is ignored.
- An I/O error while syncing the spool directory was ignored, so the batch counted
  as spooled. Now an I/O failure (EIO, ENOSPC, EDQUOT) leaves the batch unspooled
  and the cursors behind it. Any other error means the filesystem cannot sync
  directories (Windows, many network, FUSE and container mounts, whatever code
  they use) and is not a failure of the write.
- A batch larger than the whole spool cap was written and then evicted at once,
  yet counted as spooled. It is now refused, and `batch_size` is lowered at start
  (with a warning) when `spool_max_mb` is too small to hold a batch.
- Spool files were named by the clock, so on a Pi without a real-time clock a
  backwards jump broke the spool cap and replay order. They are now named by a
  counter that continues across restarts (after any files from older versions),
  so name order is always write order.
- A spool file that could not be read (for example EIO) was deleted as corrupt.
  It is now skipped, so it never holds up the files behind it, and read again
  every 30 s. After a permanent error (such as EACCES) or three failures it is set
  aside as `*.unreadable` until the next start, which tries it again; nothing is
  deleted, and set-aside files are counted in the new `spool_batches_set_aside`
  status field rather than as lost. Only corrupt gzip data is discarded.
- With InfluxDB reachable, new data is now sent straight away even while a spool
  backlog drains (every point carries its own timestamp, so order does not
  matter). A spool file that cannot be read can no longer force every new batch
  through the spool.
- An unexpected error while sending a batch left it stuck unresolved until
  restart. It now counts as a failed send: the batch goes to the spool and the
  usual backoff applies. At shutdown any error is logged and the rest of the
  queue is still saved.
- A spool file that could not be deleted after delivery (read-only disk) ended
  the writer cycle early. It is now logged and the cycle carries on; the file is
  replayed again at the next start, which only rewrites the same points.
- The spool cap could evict the batch being replayed at that moment, reporting a
  delivered batch as lost. It now skips it.
- Status reporting and shutdown no longer wait behind a spool write stuck on a
  hung disk.
- The service exits non-zero when its final `state-influxdb.json` save fails, and
  a backfill request retries saving its "done" mark instead of reporting an error
  for the rest of the run.
- Shutdown could run far past its budget when InfluxDB answered 413 (each half of
  the split batch, and the database-creation retry, used the full request
  timeout, and splitting went on past the deadline). Every request at shutdown now
  fits in what is left of the budget, and a batch still unsent then is spooled.
  Shutdown also no longer waits behind a spool write stuck on a hung disk, and
  once its time is up it starts no further spool writes: what is left stays
  unsaved and is fetched again on the next start.
- `--once` exits non-zero when it cannot save `state-influxdb.json`.
- `--backfill` has no cursors to fall back on, so at the end it now spools
  everything still unsent however long that takes, and exits non-zero (with the
  number of lines) if any could be neither written nor spooled.
- Replaying a large spool backlog could hold up new data for minutes and overflow
  the queue. Replay now runs in slices of about a second, with new data sent in
  between, until the backlog is gone.
- A failed `state-influxdb.json` save is logged instead of interrupting a stream
  or shutdown. Saves from different streams no longer run at the same time, which
  could truncate the file through their shared temporary file.

### Added
- `tests/test_writer_faults.py`: every write step failed in every phase, the
  shutdown interleavings, busy-loop detection and randomized fault runs followed
  by a restart from disk.

## [0.2.3] - 2026-12-05

### Fixed
- Lines dropped because the writer queue overflowed no longer count as
  delivered. Resume cursors stop advancing until the next start, which fetches
  that data again.
- The CRC error history import could submit more rows than the writer queue
  holds and silently lose the oldest. It and the RRD import now submit in chunks
  with backpressure.
- With spooling disabled (`spool_max_mb: 0`), batches InfluxDB could not take
  were thrown away as if spooled. They now wait in memory and are retried, and
  cursors stay behind them.
- Spool files and `state-influxdb.json` are flushed to disk (`fsync`) before they
  replace anything, so a power cut cannot keep a cursor whose spooled data never
  reached the disk. Leftover temporary files from a crash are removed at start.

### Changed
- Discarding a batch at the spool cap is logged as an error, and the README
  explains that this data is lost.

## [0.2.2] - 2026-12-05

### Fixed
- A batch that InfluxDB refused and the spool could not store (for example a
  permission error) was still counted as safe, so the saved cursor could skip
  data that never reached InfluxDB or the spool. It now stays in memory, is
  retried before anything newer, and holds the cursors back; shutdown follows
  the same rule.
- A failed spool write no longer leaves a partial `.tmp` file behind.

## [0.2.1] - 2026-10-27

### Fixed
- Packet and history cursors were saved while their points were still only in
  memory, so a crash skipped data. Cursors now reach disk only once the data
  behind them is delivered or spooled.
- `--dry-run` no longer drains or deletes the real spool.
- Shutdown no longer loses a batch whose write is still blocked; it is spooled.
- After a Repeater restart the log stream reconnects without the stale
  `Last-Event-ID`.
- Noise-floor and CRC history keep `radio_id` as a tag, so two radios' samples
  at the same instant no longer overwrite each other.
- Per-radio TX counts every radio a packet went out on, not only the primary.
- Effective radio profiles (`radio_profiles`) are respected.

## [0.2.0] - 2026-10-26

### Changed
- The plugin id is now `rickelobe.influxdb` (was `community.influxdb`). The
  Repeater treats it as a new plugin; see the README for moving an install across.
- Releases are published on GitHub, as the openHop plugin catalogue requires.

## [0.1.6] - 2026-10-22

### Fixed
- The spool keeps its file list in memory instead of rescanning the directory
  for every operation, so draining a large backlog after an outage no longer
  pins the CPU.

## [0.1.5] - 2026-10-07

### Fixed
- The node tables leave out adverts with no receiving radio, which showed up as
  a phantom "adverts" column and inflated the radio count.

## [0.1.4] - 2026-10-06

### Fixed
- The node tables count only the first copy of each advert, on the radio that
  heard it first, so rebroadcasts no longer look like receptions on both radios.

## [0.1.3] - 2026-10-06

### Added
- Dashboard: "Node coverage by radio" table and an "Advert hops" filter.

## [0.1.2] - 2026-10-04

### Added
- ADVERT packets carry a `src_pubkey` tag, and the dashboard lists the nodes
  each radio heard.

## [0.1.1] - 2026-10-02

### Added
- `openhop_radio` measurement and a per-radio dashboard row for multi-radio
  Repeaters.

## [0.1.0] - 2026-10-02

### Added
- First release: metrics, packets, logs, snapshots and stored history pushed
  to InfluxDB 1.x, 2.x or 3.x, with a disk spool and a Grafana dashboard.
