# DataAutopsy v1.12

A local data warehouse that distinguishes a missing input file from a quiet hour. It repairs an incomplete report without recounting unaffected hour buckets, and it can still show the report exactly as previously published.

## Quick start

From this folder, with Python 3.10+:

```powershell
python -m pip install -r requirements.txt
python autopsy.py demo
python -m unittest -v
```

The self-contained demo uses **synthetic events**, not fabricated production numbers. It shows a report with a missing hour, repairs it, and loads the same file again to prove the total does not change twice. Nothing is downloaded by the demo and no persistent database is created.

For a visual demo you can run in an interview without internet (once dependencies are installed):

```powershell
python showcase.py --synthetic --out sample-out
```

Open `sample-out/report.html`. The two complete reports after repair and full rebuild match, and the historical snapshot stays at **2 opened PRs**. The late file brings the total to **3**, but its new event changes the *previous* hour; its duplicate isn't counted. Another hour is complete with zero opened PRs. The HTML, JSON and Parquet outputs all come from the same pipeline as the real-data demo. The sample is synthetic and its small timing figures aren't a performance claim.

For the real-data demo, open `out/report.html` after running:

```powershell
python showcase.py --fetch
```

The command downloads only the three required [GH Archive](https://www.gharchive.org/) files into `archives/` (about 11 MB compressed for the default run). A download enters the cache only after a complete HTTP 200 response, a valid gzip stream, and valid records. Temporary HTTP failures or interrupted transfers get up to three total attempts, each from byte zero; missing sources and invalid bodies do not silently become cached hours. For manual ingestion, use a regular archive file, not a pipe or device. It writes an offline HTML report, full machine-readable `report.json`, and queryable `hourly.parquet` in a newly published output folder. After filling the cache, omit `--fetch` to run offline and use `--out another-folder` for a new run. If a previously cached file is corrupt, move just that file out of `archives/` and rerun with `--fetch`; existing cache files are never silently overwritten.

## Explain which file changed a metric

In the HTML report, **Trace the correction to its source** shows the recovered
archive's SHA-256, how many records were new versus duplicates, and each
affected event hour. The timestamp of an event and the hour of its source
file can differ. The report marks contributions outside its requested window.

For any existing warehouse, you can get the same evidence for one archive
without re-reading the original file or modifying the database:

```powershell
python autopsy.py --db example.duckdb explain-source 2015-01-01T15:00Z
```

If identical events appeared in several files, this attributes the event to
the first archive loaded by that warehouse, not necessarily the earliest
source timestamp. A rebuild in a different ingestion order can attribute
duplicates to a different source while producing the same metric totals.

## Benchmark

```powershell
python showcase.py --fetch --start 2015-01-01T00:00Z --hours 48 --skip 15 --repeat 3 --out benchmark-out
```

This two-day run downloads about 197 MB compressed. The benchmark compares repairing one missing raw input in an existing database against rebuilding the same complete window from all raw inputs. Both cases run in fresh worker processes and every pair must produce identical reports. It records wall time, files/records processed and, where supported, peak process RSS. File caches may be warm; download, seed preparation, database copying and independent verification are excluded. The DuckDB setting is an engine memory limit, not a cap on total process RSS. See [the verified reference run](REFERENCE.md).

## Manual real-data walkthrough

This PowerShell example uses three small historical [GH Archive](https://www.gharchive.org/) inputs. It deliberately omits hour 15 until after the first snapshot.

```powershell
foreach ($h in 14,15,16) {
  curl.exe -fL "https://data.gharchive.org/2015-01-01-$h.json.gz" -o "2015-01-01-$h.json.gz"
  if ($LASTEXITCODE -ne 0) { throw "Download failed for $h" }
}
python autopsy.py --db example.duckdb ingest 2015-01-01T14:00Z 2015-01-01-14.json.gz
python autopsy.py --db example.duckdb ingest 2015-01-01T16:00Z 2015-01-01-16.json.gz
python autopsy.py --db example.duckdb snapshot before 2015-01-01T14:00Z 2015-01-01T17:00Z
python autopsy.py --db example.duckdb ingest 2015-01-01T15:00Z 2015-01-01-15.json.gz
python autopsy.py --db example.duckdb snapshot after 2015-01-01T14:00Z 2015-01-01T17:00Z
python autopsy.py --db example.duckdb diff before after
python autopsy.py --db example.duckdb show before
```

Use a new database filename if you want to repeat the whole demo; named snapshots are deliberately immutable. Commands refuse to initialize inside a nonempty DuckDB file that does not contain the DataAutopsy tables, even if it contains only a schema, sequence, macro or type.

Verified against the three files above: **33,407 source records**, with the report changing from **477 to 718** distinct opened-PR events when hour 15 was restored. An independent scan of the gzip files confirmed the final count. Re-ingesting hour 15 inserted no new events, and the original snapshot stayed unchanged.

## What this version proves

- **Coverage and event time are separate.** A valid received hour with zero matching records is not missing. Every record must have an event type, ID and timezone-aware timestamp. Duplicate JSON fields and nonstandard numeric values such as NaN are rejected rather than silently interpreted. The metric counts unique public `PullRequestEvent` records with action `opened` by UTC event time, not all activity on GitHub. Completeness means every *expected archive file* was recorded, not that GitHub observed all events. The CLI trusts the source hour encoded in the archive filename; it stores a hash, not a trusted signature.
- **Safe retry and limited work.** Exact-byte receipt retry does nothing. Duplicate event IDs with matching metric data are deduplicated; conflicting IDs or revised source bytes are refused, not silently merged. A malformed or truncated input or Ctrl+C aborts the transaction. Competing downloads cannot overwrite an existing cache entry. Only hours affected by new event IDs receive updates.
- **Reproducible investigation.** A snapshot freezes source coverage, checksums and hourly counts. The independent verification rechecks those checksums on the exact input bytes it parses, and uses temporary SQLite storage for distinct IDs rather than retaining them all in RAM. The diff shows recovered source hours separately from metric changes. It does not infer economic causes or assign causal credit to individual input files if multiple inputs changed.
- **Bounded first release.** A local DuckDB database, one metric, one writer, 256 MiB compressed and 2 GiB expanded per archive, and up to 31 days per report. Report, snapshot lookup and diff do not create a missing database. The showcase exports the hourly evidence as Parquet. It is not a distributed benchmark or a claim of product adoption.

Next product step: test the workflow with a team that has a real broken ingest, before adding more metrics or a distributed deployment.
