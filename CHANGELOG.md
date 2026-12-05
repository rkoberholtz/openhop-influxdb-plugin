# Changelog

Every release has a section here. The release workflow refuses to publish a tag
without one and uses the section as the GitHub release notes. Editing an entry
on `main` updates the notes of the matching GitHub release as well.

Add entries under `## [Unreleased]` as you work. When you bump the version,
rename that heading to `## [X.Y.Z] - YYYY-MM-DD` and start a new empty
`## [Unreleased]` above it.

## [Unreleased]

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
