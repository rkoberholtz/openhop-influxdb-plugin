# Changelog

Every release has a section here. The release workflow refuses to publish a tag
without one and uses the section as the GitHub release notes. Editing an entry
on `main` updates the notes of the matching GitHub release as well.

Add entries under `## [Unreleased]` as you work. When you bump the version,
rename that heading to `## [X.Y.Z] - YYYY-MM-DD` and start a new empty
`## [Unreleased]` above it.

## [Unreleased]

### Added

- `scripts/acceptance.sh` runs the openHop catalogue's acceptance checks for
  this plugin against a local or released wheel on Python 3.10 and 3.11.

## [0.2.6] - 2026-12-06

### Fixed
- When the Repeater's database read failed (for example "database is locked"),
  it answered with an empty page. On the first page of an import this skipped
  the whole gap since the last run (live packets then moved the cursor past
  it); on a later page it ended the import early and moved its cursor past rows
  never read; the single CRC read and the list of advert contact types had the
  same problem. Every empty answer is now read again after 0.5, 1 and 2 s and is
  trusted only if it stays empty through all three (after a full page, a re-read
  counts only if that page still reads back, and at least two must count);
  otherwise the import stops without moving its cursor and is retried later. A failure that lasts through every re-read still
  looks like "no rows" (see the known limitations in the README).
- A manual import (`backfill_request_id`) re-imported all history every few
  minutes, forever, when the Repeater lacked one endpoint (for example
  `/api/rrd_data`). A missing endpoint is now skipped; a failing source is tried
  again on its own, 5 attempts in all, and then reported.
- An unexpected error from Repeater data stopped a manual import for good (its
  status stayed "importing"). It now fails only that source.
- `--backfill` shared the service's spool, so running it alongside the service
  could evict spooled batches the service had already counted as safe. It now
  uses no spool: it delivers straight to InfluxDB, retrying at least every 5 s
  through short outages, and only if InfluxDB accepts nothing for 60 s does it
  stop and exit 1 saying what was not written. It also exits 1 when InfluxDB
  rejected any imported lines.
- A packet import that failed part-way started again from the newest page, so a
  large import with an occasional slow page might never finish. The live
  stream's import now resumes where it stopped (in the same window, also on a
  first start, and also reading what arrived meanwhile), and reads the window
  again from the top if one spot fails after two resumes. If one window fails
  five imports in a row, the stream stops holding live packets back for it: the
  skipped window is reported in the log and runtime status (re-import it with
  `backfill_request_id`). Manual imports retry a failed source from its start.
- With a small `batch_size`, history pages overflowed the writer queue; the
  cursors then stopped advancing, and every restart overflowed again. Imports
  now wait for room in the queue, in the same step as they submit, so imports
  running at the same time cannot overflow it either.
- Cursor values waiting to be saved could grow without limit while InfluxDB was
  unavailable. They are now capped per cursor.
- An unreadable `state-influxdb.json` was silently replaced, starting the plugin
  as if freshly installed. A read error is now retried; a file that stays
  unreadable is kept aside and reported in the runtime status (`state_problem`).
- `--once` and `--backfill` waited forever on a bad or incomplete config, and
  `--backfill abc` waited for the Repeater before rejecting its argument. They
  now exit 2 at once (so does `--dry-run` with an invalid config). They also
  stop waiting for an unreachable Repeater after 60 s and exit 1, exit 1 when
  stopped before finishing (also part-way through collection), and `--once`
  exits 1 when a history source failed (RRD included). The 60 s wait for an
  unreachable Repeater ends on time.
- A `config.json` that could not be read or decoded crash-looped the plugin. It
  is now reported like any invalid config.
- After a few disconnects, streams always waited 60 s before reconnecting. The
  wait now resets after a session that ran for a minute.
- History sources that kept failing were only logged at debug level. Failures
  other than a missing endpoint are now warnings and show in the runtime status.
- A shutdown requested while the plugin was still waiting for the Repeater at
  startup always waited out a full request timeout. The first probe now gives
  up after 3 s, and a stop during startup starts no streams. (Later probes use
  `request_timeout_seconds`, so a slow Repeater is still reached.)
- With spooling off, the spool error was logged again on every retry during an
  InfluxDB outage. It is now logged once per occurrence (again if it comes back
  after a recovery), and says why the spool is off; `--backfill`, which never
  spools, logs plain "retrying" instead.

### Changed
- The service and `--once` now lock the data directory. A second service waits
  for the directory to be free (for example while the previous one is still
  shutting down); `--once` exits 2. A lock file that cannot be opened is
  reported instead of crashing; one left read-only by another user still
  works (NFS gets the writable descriptor it needs); on a filesystem without file
  locking the plugin runs without the lock, as before. `--backfill` and `--dry-run` may still run alongside the service.
- `--dry-run` no longer touches the spool directory, the state file or
  `runtime.json`.

### Security
- Requests to the Repeater (including the metrics collector and the packet
  WebSocket) no longer follow redirects, so the API key is never sent to another
  host.
- A `user:password` inside `repeater_url` or `influx_url` is masked in the log
  and in `--check-config`.

## [0.2.5] - 2026-12-06

### Fixed
- When a spool replay slice ended with files left and a new batch then hit an
  InfluxDB error, the writer thread spun at full CPU until the backoff ended
  (replay does not run during a backoff, so the pending backlog never cleared).
  A pending backlog now only skips the wait once replay is allowed again; until
  then the thread sleeps until the backoff ends or the next flush, whichever is
  first.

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
