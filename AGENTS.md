# openhop-repeater-influxdb-plugin

The maintainer keeps general development rules outside this repo. This file
adds the plugin-specific detail and wins where the two conflict.

Guidance for agents working in this repo. The plugin is listed in the openhop
plugin catalogue. Catalogue review tests the published wheel with fault
injection, so a bug that slips past here costs a full release-and-review round.
Most of the rules below exist because of the review on
openhop-dev/openhop-plugin-catalogue#53: it took 4 rounds and releases
0.2.0–0.2.4, and two of those rounds were regressions introduced by the
previous fix.

## Guarantees come first

- The writer's contract is the numbered **Guarantees** list in the
  `InfluxWriter` docstring (`src/openhop_influxdb_plugin/writer.py`). Treat it
  as the spec. Every change to the writer, spool, state or streams must keep
  every guarantee there.
- Changing behaviour means updating that list first and then the tests that
  cover it. Don't add a retry, wait, fallback or ownership path the list
  doesn't describe.
- A guarantee has two halves, and both need tests:
  - **Safety:** a saved cursor never passes data that isn't delivered, rejected
    by InfluxDB, or durably spooled.
  - **Liveness:** the writer never spins, always waits in an interruptible way,
    and `close()` stays inside its time limit.

## Every fix: test the class of bug, not only the report

When fixing a bug, especially one a reviewer reported:

1. Reproduce the reported sequence as a test and confirm it fails before the fix.
2. List the states next to it: what happens just before and just after the
   failing step. Examples are a late result after `close()` takes over, a fresh
   write failure after a replay slice, a spool failure after a delivery failure,
   and the same failure with the spool disabled. Add tests for those too.
3. Add any new failure point (a write step, sync or HTTP outcome) to the
   `test_fault_matrix` parameters in `tests/test_writer_faults.py`. Don't leave
   it as a standalone test.
4. **Busy-loop tripwire:** any new retry, backoff, held, backlog or replay
   state needs a writer-cycle-count assertion. When nothing can run yet, the
   writer should make only a handful of cycles in 0.2–0.5 s. Use the existing
   cycle-counting tests in `test_writer_faults.py` as the pattern. A new loop
   condition such as `_backlog` or `_held` that skips the wait must be checked
   against `_backoff_until` and the retry delay.
5. Prove the tests catch the bug: put the old code back one fix at a time and
   check that a test fails each time. Say so in the PR reply.

## Keep review rounds small

- A review-fix release contains the requested fixes, their tests and the
  liveness check. Nothing else.
- Hardening found while fixing (a self-audit) goes in its own release, or is
  listed separately and clearly in the reply. Each extra concurrent path is new
  code the reviewer has to audit again.
- Don't rewrite a subsystem in a review round unless the reviewer asks for it.
  If a rewrite is unavoidable, run the whole fault and liveness suite and the
  round's reproductions against the old *and* new code. List every behaviour
  that changed.

## Test the way the reviewer does, before tagging

The reviewer installs the **published wheel** and runs it against real loopback
HTTP, real spool and state files, injected latency and faults, and restarts in
a separate process. Before any release:

```sh
./build_wheel.sh
.venv/bin/pip install --force-reinstall dist/*.whl   # test the wheel, not the editable source
ruff check src tests scripts
pytest -q -rs                                         # full suite, incl. test_writer_faults.py and test_recovery.py
PYTHONPATH=repeater-source python scripts/validate_wheel.py dist/*.whl   # see script docstring
scripts/acceptance.sh                                 # reviewer's acceptance checks, Python 3.10 + 3.11
python scripts/changelog.py check vX.Y.Z
```

- `scripts/acceptance.sh` runs the reviewer's acceptance checks (42 tests:
  writer, lifecycle, runtime, streams) from the catalogue's
  `docs/plugin-testing.md` against the wheel in `dist/`, on Python 3.10 and
  3.11. After publishing, run it again with the version (`scripts/acceptance.sh
  X.Y.Z`) to test the downloaded asset. Every check must pass with no skips. If
  a check fails because a fixture no longer fits a changed internal interface,
  sort that out before calling it a plugin bug, and never weaken an assertion
  to get a pass. Quote the counts, catalogue revision and SHA-256 it prints in
  the reply; receipts contain local paths, so redact before posting.
- To prove a check catches a bug, run the section against the release that had
  it, e.g. `SECTIONS=writer scripts/acceptance.sh 0.2.4` must fail
  `test_backlog_retry_does_not_spin_after_new_batch_fails`.
- Run the suite on Python 3.10 and on the newest version CI covers.
- Run it once with injected latency, for example slowed fsync or slow loopback
  responses. Timing-dependent bugs only show up under load.
- Any test that restarts must use a separate process, not a new object in the
  same process.

## Releases and the catalogue PR

- Never replace a published release asset. Every change is a new patch
  version: update `pyproject.toml`, `openhop-plugin.json`, `__init__.py` and
  `CHANGELOG.md`. CI rejects a tag that doesn't match all of them or lacks a
  changelog entry.
- After the release is published, download the wheel and hash it again. Then
  update the catalogue PR entry with the version, source revision, wheel URL
  and SHA-256.
- If `catalogue.json` conflicts with the catalogue's `main`, merge `main` and
  keep every existing entry. This plugin's entry must be the only difference.

## Replying to a review

Structure the reply so the reviewer can check each point quickly:

- One section per finding. Give the cause in one line, the fix, and the test
  names that cover it.
- A separate section for anything changed that the reviewer didn't ask for.
- The release URL, source revision and SHA-256 of the re-downloaded asset.
- The test count, the Python versions run, a confirmation that the new tests
  fail on the previous release, and production status.
- After the first round of a substantial review, ask the reviewer whether they
  can share their acceptance checks, and run them locally each round after that.
