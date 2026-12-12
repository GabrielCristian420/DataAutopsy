# DataAutopsy verification

## v1.1: first audit

## What the audit reproduced and fixed

- A dummy non-PR JSON record could mark a source hour present. Every record now needs a valid event envelope, and malformed, overflowing, or oversized inputs fail with context and leave no partial ingestion.
- A truncated gzip could enter the download cache when its header and advertised length looked valid. The complete compressed stream is checked before caching.
- A typo in the database path could make a read command silently create a new empty warehouse. Report, snapshot lookup and diff now open the database read-only.
- Report output could look complete after a partial copy. Artifacts are staged together before publication. The independent verification also compares every hourly bucket, not just the grand total.

## Ten final runs from clean copies

Each run used a new working directory and Python hash seed, executed the 27-test suite, and replayed three genuine [GH Archive](https://www.gharchive.org/) inputs in fresh databases. Each produced the expected 477 → 718 result and the exact missing-hour delta, with a matching independent hourly scan, full rebuild, immutable previous snapshot, no-op second load, and readable Parquet.

| Run | Tests passed | Real-data smoke |
| --- | ---: | --- |
| 01 | 27 | Pass |
| 02 | 27 | Pass |
| 03 | 27 | Pass |
| 04 | 27 | Pass |
| 05 | 27 | Pass |
| 06 | 27 | Pass |
| 07 | 27 | Pass |
| 08 | 27 | Pass |
| 09 | 27 | Pass |
| 10 | 27 | Pass |

Separate verification: fresh download over HTTPS, and Chrome desktop/mobile render of its report. The tests cover the single-node release; they do not prove an absence of defects in every environment or a production rollout.

## v1.2: second audit

The second pass reproduced interrupted imports and snapshots leaving the connection in an open transaction. Both now roll back on Ctrl+C; a separate abrupt-process-exit test confirms recovery leaves no partial receipt. Cache publication no longer overwrites a competing file, simultaneous report publishers preserve one complete result, and the independent scan rejects changed archive bytes even if aggregate counts are identical.

Ten new clean-copy reruns used different Python hash seeds. Every run used the same checked code and test files and repeated the real 33,407-record replay, including independent hourly counts, identical full rebuild, historical snapshot, and Parquet checks. A separate clean fetch produced three valid cache entries and the report rendered in Chrome at desktop and mobile widths.

| Run | Tests passed | Real-data smoke |
| --- | ---: | --- |
| 01 | 33 | Pass |
| 02 | 33 | Pass |
| 03 | 33 | Pass |
| 04 | 33 | Pass |
| 05 | 33 | Pass |
| 06 | 33 | Pass |
| 07 | 33 | Pass |
| 08 | 33 | Pass |
| 09 | 33 | Pass |
| 10 | 33 | Pass |

Verification was performed on the cloud executor; the Windows files were verified after transfer. This tests the local release, not every possible production workload.

## v1.3: case-driven audit

- **Cache and network:** a structurally valid gzip with invalid records no longer enters the cache. Interrupted HTTP reads, bad content lengths, truncated streams, limits, and competing publishers leave only valid published files from this process. A fresh HTTPS download of the three official files was verified.
- **Input boundaries:** malformed Unicode now identifies the bad record instead of throwing a DuckDB binding traceback. The ingestion batch is bounded by bytes as well as row count. The independent scanner preserves four-digit years. Tests cover exact size limits, concatenated gzip, malformed fields, UTC offsets, year boundaries, and missing versus valid zero-activity inputs.
- **Correctness and recovery:** fault injection after permanent event and aggregate writes but before receipt publication rolled everything back and allowed a successful retry. A separate small exhaustive matrix covered all 54 combinations of duplicate placement and ingestion order for two sources and three events, including an out-of-window event. Recovered files were tested both when counts stay unchanged and when they update a different metric hour.
- **Output and CLI:** tested all public commands, including reverse diff and ordinary error exits. Injected mismatched rebuild counts, historical snapshot changes, and independent scan mismatches; none published a report. Chrome rendered the default report at desktop and mobile widths; Parquet matched the published before/after counts.
- **Coverage signal:** branch-enabled coverage of the suite, including Python child processes, was 92% combined for application and showcase code (99% for `autopsy.py` and 86% for `showcase.py`). This is not a guarantee of every edge case. The separate end-to-end runs also exercised the public showcase CLI.

Ten consecutive clean copies each passed **46 tests** and independently replayed the same 33,407 real source records (477 → 718, +241 in the withheld hour), with readable Parquet. The same 46 tests also passed separately on Python 3.10.22 and 3.13.5; the ten clean-copy runs used Python 3.12.16. The 48-hour reference run matched the complete rebuild in all three trials (554,617 raw records, 12,195 unique opened-PR events). These runs were on Linux. Native Windows and macOS execution, a full physical disk, and multiwriter or production deployments were not verified.

## v1.4: storage and crash recovery

- A named pipe with a valid archive filename could hang ingestion while waiting for a writer. Non-regular inputs are now rejected before opening them. The CLI regression test uses a real named pipe and has a time limit.
- An OS-enforced file-size limit rejected a temporary ingest write. The command exited cleanly, left the warehouse and frozen snapshot unchanged, and a normal retry loaded all 1,200 events without duplication. The same file-size limit interrupted report publication without exposing a partial report; a later retry published the complete report.
- When the writer exited abruptly *after* committing, the next read-only CLI invocation returned the committed snapshot directly from the surviving database and write-ahead log. The earlier abrupt-exit test still verifies the opposite case: an uncommitted ingest must not appear.

Three fresh copies each passed 49 tests and replayed the same 33,407 real records. A separate 48-hour replay rechecked all 554,617 source records and matched the full rebuild at 12,195 unique opened-PR events. The reference benchmark numbers remain the three paired v1.3 trials rather than this single correctness rerun. The write-limit test simulates an OS rejection, not a physically full disk. Native Windows execution remains unverified.

## v1.5: input and publication integrity

- Blank event types and pull request actions are rejected instead of silently turning unclassifiable records into a received zero-count hour. On POSIX, the archive open also cannot block on a FIFO swapped in after the initial file check.
- Report publication now happens *after* successful cleanup of its working databases. A cleanup error does not leave a report at the final path; a normal retry can publish. Regression tests also force rebuild, historical-snapshot, and independent-scan mismatches and verify that none publishes output.
- Verified the public showcase at its 168-hour maximum with duplicates, out-of-window events and a missing leap-day hour; verified the 744-hour report and snapshot limits separately. The 48-hour replay rechecked 554,617 raw records and matched the full rebuild at 12,195 unique events.

Three fresh Linux copies each passed 52 tests plus the real 33,407-record replay with exact Parquet totals. Branch-enabled coverage of the suite and public showcase replay, including child processes, was 96% combined for the two application files. The test pass does not model physical power loss or every operating system.

## v1.6: source integrity, concurrent writers, and hard stops

- The old parser silently chose the last value when a JSON object repeated a field. Ingest and download validation now reject duplicate fields and nonstandard numeric constants. An existing archive modified in place while it is being copied is rejected when its file size or modification metadata changes. This is a local consistency check, not publisher authentication or protection against arbitrary storage tampering.
- A CLI ingest process was stopped immediately before its database commit. A second writer could not acquire the database lock and exited cleanly; after killing the first writer, the old snapshot and counts were unchanged, and retry inserted the source exactly once. Cooperative Ctrl+C rolls back and returns exit code 130.
- Existing report destinations remained protected in supported application workflows. Killing a separate process before atomic report publication exposed no report; killing it after publication exposed the complete artifact set. A hard kill before publication can leave hidden staging files. This is process-crash testing, not physical power-loss durability.
- Across 32 additional randomized models, late arrival, duplicate events, leap-day boundaries, out-of-window events and distinct UTC offsets all matched independently predicted counts and preserved the historical snapshot.

The separate 48-hour reference comparison loaded 554,617 real source records and matched all 12,195 opened-PR events in all three rebuild comparisons. The Parquet bytes matched the previous reference; only the timing evidence changed.

Three fresh Linux copies each passed 57 tests, followed by a real 33,407-record replay with exact Parquet totals. No full-size benchmark was run on the Windows laptop.

## v1.7: interrupted archive downloads

Archive fetching now retries qualifying transient failures up to three attempts, opens a fresh transfer each time, and publishes only fully validated bytes. Long or dated server backoffs are not retried early. Missing archives, malformed records and size violations still fail without publication. Unit tests cover retry exhaustion, 404, server wait limits, resets and partial bodies.

The real public CLI entry point also passed a localhost HTTP fixture: all three archives got a 503, then an incomplete body, then valid bytes. It produced the exact three-event report without retaining any partial cache files. The complete Linux suite passed 61 tests.
Fresh HTTPS downloads from 2025-01-01 hours 04–06 UTC exercised a different, larger input: 441,453 raw records. The repaired report matched the independent scan and full rebuild, 10,861 → 15,550.

## v1.8: reject HTTP partial responses

A range response can contain an entire, correctly checksummed gzip member while omitting later members of the archive. The old downloader cached that member as a complete hour. The download now requires HTTP 200 without a Content-Range header. It rejects a syntactically valid partial response without retrying it as a transient outage or publishing an incomplete report.

A localhost HTTP fixture reproduced the original bug and verified that the updated CLI refused to publish, then repaired correctly when the server resumed full responses. The complete Linux suite passed 62 tests.
A separate uncached HTTPS run against the public archive still replayed 33,407 records exactly, recovering the expected 241 events (477 → 718) with a matching full rebuild and Parquet output.

## v1.9: bound the independent verifier's working memory

The independent scan no longer accumulates one Python dictionary entry per unique event. It streams batches of at most 4,096 IDs into temporary SQLite storage and returns only hourly aggregate counts. The verifier still reads the original bytes and stays independent of DuckDB's warehouse tables.

On a synthetic archive containing one million distinct PR events, the old and new processes produced exactly 500,000 events in each of two UTC buckets. Linux peak process RSS dropped from 216.6 MiB to 66.6 MiB (about 69% lower). The isolated verifier took 8.1 seconds instead of 6.7 seconds in this run; the tradeoff is temporary storage and some runtime for lower RAM. These figures are for the verifier, not the entire application or a hard process-memory cap. Verification remains outside the repair/rebuild timing.
All 63 Linux tests passed, including duplicates across batches. On a separate 441,453-source-record archive workload, the updated verifier still matched the full rebuild and all 15,550 unique opened-PR events.

## v1.10: protect other databases from a mistaken path

Pointing an ingest or snapshot at an unrelated DuckDB file previously created DataAutopsy tables and wrote results into that file. The CLI now checks that an existing warehouse contains its expected tables before using it. It refuses to initialize inside a nonempty file belonging to another project, and creates the initial schema atomically for new databases. Previously initialized warehouses remain compatible without a migration.

A regression test reproduced the old CLI modifying a separate database, then verified that fixed ingest, snapshot, and report commands left its table, view, and data intact. All 65 tests passed. A fresh HTTPS replay still recovered exactly 241 opened PRs across the 33,407-record input and matched the full rebuild.

## v1.11: refuse databases with only non-table objects

A database with a user schema, sequence, macro or enum but no tables looked empty to v1.10. The regression test reproduces this through the snapshot CLI in four separate databases. v1.11 rejects all four and leaves the original files byte-for-byte unchanged. The full 66-test Linux suite and the synthetic CLI demo passed. Existing DataAutopsy warehouses still open without a migration.
